package containerdstore

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// Keep origin and credential identity local. A Store already fixes the
// containerd namespace and the local acquisition context.
type registryAccess struct {
	repository string
	httpHost   string
	user       string
	password   string
}

type fetchKey struct {
	access    registryAccess
	scope     string
	digest    digest.Digest
	size      int64
	mediaType string
}

type flight struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	bytes   atomic.Uint64
	err     error
}

func (i *RegistryImage) acquire(ctx context.Context, scope string, desc ocispec.Descriptor) error {
	s := i.store
	// Each caller pins the digest before joining, even on a miss. Its
	// lease will protect the committed copy when the worker lease ends.
	present, err := s.has(ctx, desc.Digest, desc.Size)
	if err != nil || present {
		return err
	}
	key := fetchKey{access: i.access, scope: scope, digest: desc.Digest, size: desc.Size, mediaType: desc.MediaType}
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return errors.New("containerd store is closing")
	}
	f := s.flights[key]
	if f == nil {
		worker, cancel := context.WithCancel(context.WithoutCancel(ctx))
		f = &flight{done: make(chan struct{}), cancel: cancel}
		s.flights[key] = f
		s.workers.Go(func() {
			i.download(worker, key, desc, f)
		})
	}
	f.waiters++
	s.mu.Unlock()

	select {
	case <-f.done:
		err = f.err
	case <-ctx.Done():
		err = ctx.Err()
	}
	s.mu.Lock()
	f.waiters--
	if f.waiters == 0 && s.flights[key] == f {
		delete(s.flights, key)
		f.cancel()
	}
	s.mu.Unlock()
	// Attribute each byte once, on a caller's goroutine. A canceled
	// caller's callback must never run after its operation returns.
	if i.count != nil {
		i.count(f.bytes.Swap(0))
	}
	if err != nil {
		return err
	}
	return s.requireBlob(ctx, desc)
}

func (i *RegistryImage) download(ctx context.Context, key fetchKey, desc ocispec.Descriptor, f *flight) {
	s := i.store
	defer f.cancel()
	defer i.transport.CloseIdleConnections()
	// The first caller can cancel or release its lease independently.
	worker, release, err := s.Lease(ctx)
	if err == nil {
		worker = context.WithValue(worker, counterKey{}, counter{func(n uint64) { f.bytes.Add(n) }})
		err = errors.Join(i.load(worker, desc), release())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.flights[key] == f {
		delete(s.flights, key)
	}
	f.err = err
	close(f.done)
}
