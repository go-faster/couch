package containerdstore

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/url"
	"path/filepath"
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
	}, nil
}

// Close closes the containerd connection.
func (s *Store) Close() error {
	return s.conn.Close()
}

// Has checks the committed digest and size in the configured namespace.
func (s *Store) Has(ctx context.Context, sum [sha256.Size]byte, size int64) (bool, error) {
	dgst := digest.NewDigestFromBytes(digest.SHA256, sum[:])
	info, err := s.content.Info(namespaces.WithNamespace(ctx, s.namespace), dgst)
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

// Put commits the expected blob under a 24-hour lease.
func (s *Store) Put(ctx context.Context, sum [sha256.Size]byte, size int64, src io.Reader) error {
	ctx = namespaces.WithNamespace(ctx, s.namespace)
	lease, err := s.leases.Create(ctx, leases.WithRandomID(), leases.WithExpiration(24*time.Hour))
	if err != nil {
		return fmt.Errorf("create containerd lease: %w", err)
	}
	ctx = leases.WithLease(ctx, lease.ID)
	ref := "couch-" + lease.ID
	desc := ocispec.Descriptor{
		Digest: digest.NewDigestFromBytes(digest.SHA256, sum[:]),
		Size:   size,
	}
	if err := content.WriteBlob(ctx, s.content, ref, src, desc); err != nil {
		return errors.Join(fmt.Errorf("write containerd blob %s: %w", desc.Digest, err), s.cleanup(ctx, lease, ref))
	}
	return nil
}

func (s *Store) cleanup(ctx context.Context, lease leases.Lease, ref string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	abortErr := s.content.Abort(ctx, ref)
	if errdefs.IsNotFound(abortErr) {
		abortErr = nil
	}
	return errors.Join(abortErr, s.leases.Delete(ctx, lease))
}
