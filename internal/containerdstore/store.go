package containerdstore

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/url"
	"path/filepath"
	"sync"
	"time"

	leasesapi "github.com/containerd/containerd/api/services/leases/v1"
	"github.com/containerd/containerd/v2/core/content"
	contentproxy "github.com/containerd/containerd/v2/core/content/proxy"
	"github.com/containerd/containerd/v2/core/leases"
	leasesproxy "github.com/containerd/containerd/v2/core/leases/proxy"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/containerd/errdefs"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Store reads and commits blobs in a local containerd namespace.
type Store struct {
	conn      *grpc.ClientConn
	content   content.Store
	leases    leases.Manager
	namespace string
	mu        sync.Mutex
	flights   map[fetchKey]*flight
	workers   sync.WaitGroup
	closing   bool
}

// Open creates a client for the containerd content and lease APIs over a Unix socket.
func Open(socket, namespace string) (*Store, error) {
	if socket == "" || namespace == "" {
		return nil, errors.New("containerd socket and namespace are required")
	}
	path, err := filepath.Abs(socket)
	if err != nil {
		return nil, fmt.Errorf("resolve containerd socket: %w", err)
	}
	endpoint := url.URL{Scheme: "unix", Path: path}
	conn, err := grpc.NewClient(endpoint.String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("open containerd client: %w", err)
	}
	return &Store{
		conn:      conn,
		content:   contentproxy.NewContentStore(conn),
		leases:    leasesproxy.NewLeaseManager(leasesapi.NewLeasesClient(conn)),
		namespace: namespace,
		flights:   make(map[fetchKey]*flight),
	}, nil
}

// Close stops pending acquisitions before closing the containerd connection.
func (s *Store) Close() error {
	s.mu.Lock()
	s.closing = true
	for _, f := range s.flights {
		f.cancel()
	}
	s.mu.Unlock()
	s.workers.Wait()
	return s.conn.Close()
}

// Has checks the committed digest and size in the configured namespace.
func (s *Store) Has(ctx context.Context, sum [sha256.Size]byte, size int64) (bool, error) {
	dgst := digest.NewDigestFromBytes(digest.SHA256, sum[:])
	return s.has(ctx, dgst, size)
}

func (s *Store) has(ctx context.Context, dgst digest.Digest, size int64) (bool, error) {
	ctx = namespaces.WithNamespace(ctx, s.namespace)
	if id, ok := leases.FromContext(ctx); ok {
		// Pin before checking availability so GC cannot remove a hit afterwards.
		resource := leases.Resource{Type: "content", ID: dgst.String()}
		if err := s.leases.AddResource(ctx, leases.Lease{ID: id}, resource); err != nil {
			return false, fmt.Errorf("lease containerd blob %s: %w", dgst, err)
		}
	}
	info, err := s.content.Info(ctx, dgst)
	if errdefs.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect containerd blob %s: %w", dgst, err)
	}
	if info.Size != size {
		return false, fmt.Errorf("containerd blob %s has size %d, want %d", dgst, info.Size, size)
	}
	return true, nil
}

// Put commits the expected blob under the active lease or a 24-hour lease.
func (s *Store) Put(ctx context.Context, sum [sha256.Size]byte, size int64, src io.Reader) error {
	ctx = namespaces.WithNamespace(ctx, s.namespace)
	dgst := digest.NewDigestFromBytes(digest.SHA256, sum[:])
	desc := ocispec.Descriptor{Digest: dgst, Size: size}
	if id, ok := leases.FromContext(ctx); ok {
		return s.writeBlob(ctx, desc, "couch-"+id+"-"+dgst.Encoded(), src)
	}
	lease, err := s.leases.Create(ctx, leases.WithRandomID(), leases.WithExpiration(24*time.Hour))
	if err != nil {
		return fmt.Errorf("create containerd lease: %w", err)
	}
	ctx = leases.WithLease(ctx, lease.ID)
	if err := s.writeBlob(ctx, desc, "couch-"+lease.ID, src); err != nil {
		return errors.Join(err, s.release(ctx, lease))
	}
	return nil
}

func (s *Store) writeBlob(ctx context.Context, desc ocispec.Descriptor, ref string, src io.Reader) error {
	err := content.WriteBlob(ctx, s.content, ref, src, desc)
	if err == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	abortErr := s.content.Abort(ctx, ref)
	if errdefs.IsNotFound(abortErr) {
		abortErr = nil
	}
	return errors.Join(fmt.Errorf("write containerd blob %s: %w", desc.Digest, err), abortErr)
}

// Lease creates a lease for an entire image operation.
func (s *Store) Lease(ctx context.Context) (context.Context, func() error, error) {
	ctx = namespaces.WithNamespace(ctx, s.namespace)
	lease, err := s.leases.Create(ctx, leases.WithRandomID(), leases.WithExpiration(24*time.Hour))
	if err != nil {
		return nil, nil, fmt.Errorf("create containerd image lease: %w", err)
	}
	return leases.WithLease(ctx, lease.ID), func() error { return s.release(ctx, lease) }, nil
}

func (s *Store) release(ctx context.Context, lease leases.Lease) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	return s.leases.Delete(ctx, lease)
}

// OpenBlob reads a committed blob from the configured namespace.
func (s *Store) OpenBlob(ctx context.Context, sum [sha256.Size]byte, size int64) (content.ReaderAt, error) {
	dgst := digest.NewDigestFromBytes(digest.SHA256, sum[:])
	ra, err := s.content.ReaderAt(namespaces.WithNamespace(ctx, s.namespace), ocispec.Descriptor{Digest: dgst, Size: size})
	if err != nil {
		return nil, fmt.Errorf("open containerd blob %s: %w", dgst, err)
	}
	if ra.Size() != size {
		_ = ra.Close()
		return nil, fmt.Errorf("containerd blob %s has size %d, want %d", dgst, ra.Size(), size)
	}
	return ra, nil
}
