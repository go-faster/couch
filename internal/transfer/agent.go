package transfer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/go-faster/couch/internal/protocol"
)

// Datagrams reads one datagram per call and supports interrupting reads with a deadline.
type Datagrams interface {
	io.Reader
	SetReadDeadline(time.Time) error
}

// Receiver assembles and verifies blobs. Its zero value receives only multicast.
type Receiver struct {
	Fallback   Fallback
	Protection *protocol.Protection
	// MulticastIdle limits the wait for a new chunk when fallback is enabled.
	MulticastIdle time.Duration
	// StagingDir holds temporary files for content store receivers.
	StagingDir string
}

// Receive publishes a verified blob without replacing an existing file.
// A nil source skips multicast and uses the configured fallback.
func (r Receiver) Receive(ctx context.Context, manifest protocol.Manifest, path string, src Datagrams) error {
	f, err := r.stage(ctx, manifest, filepath.Dir(path), src)
	if err != nil {
		return err
	}
	defer discardStaging(f)
	if err := f.Sync(); err != nil {
		return fmt.Errorf("sync staging file: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close staging file: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Link(f.Name(), path); err != nil {
		return fmt.Errorf("publish verified blob: %w", err)
	}
	return nil
}

func (r Receiver) stage(ctx context.Context, m protocol.Manifest, dir string, src Datagrams) (_ *os.File, retErr error) {
	f, err := os.CreateTemp(dir, ".couch-*")
	if err != nil {
		return nil, fmt.Errorf("create staging file: %w", err)
	}
	defer func() {
		if retErr != nil {
			discardStaging(f)
		}
	}()

	blob := partialBlob{manifest: m, dst: f}
	if err := r.receive(ctx, src, &blob); err != nil {
		return nil, err
	}
	if err := r.verify(ctx, &blob); err != nil {
		return nil, err
	}
	return f, nil
}

func discardStaging(f *os.File) {
	_ = f.Close()
	_ = os.Remove(f.Name())
}

func (r Receiver) receive(ctx context.Context, src Datagrams, blob *partialBlob) error {
	if blob.manifest.Encrypted != (r.Protection != nil) || r.Protection != nil && !r.Protection.Matches(blob.manifest) {
		return errors.New("multicast protection does not match the manifest")
	}
	total := blob.manifest.ChunkCount()
	if total == 0 {
		return nil
	}
	if src == nil {
		return r.finish(ctx, blob, errors.New("multicast unavailable"))
	}
	defer context.AfterFunc(ctx, func() { _ = src.SetReadDeadline(time.Now()) })()

	if err := r.resetDeadline(src); err != nil {
		return r.finish(ctx, blob, err)
	}
	var parity *parityReceiver
	if blob.manifest.FECBlockCount() > 0 {
		var err error
		parity, err = newParityReceiver(blob.manifest.ChunkSize())
		if err != nil {
			return err
		}
	}
	blob.seen = make([]uint64, (uint64(total)+63)/64)
	// Read even oversized UDP datagrams in full so they can be ignored without a socket error.
	var datagram [1 << 16]byte
	for blob.received < total {
		n, err := readDatagram(ctx, src, datagram[:])
		if err != nil {
			return r.finish(ctx, blob, err)
		}
		var p protocol.Packet
		if r.Protection == nil {
			p, err = protocol.ParsePacket(datagram[:n])
		} else {
			p, err = r.Protection.Open(datagram[:n])
		}
		if err != nil {
			continue
		}
		accepted, err := acceptPacket(blob, parity, p)
		if err != nil {
			return err
		}
		if accepted && blob.received < total {
			if err := r.resetDeadline(src); err != nil {
				return r.finish(ctx, blob, err)
			}
		}
	}
	return nil
}

func acceptPacket(blob *partialBlob, parity *parityReceiver, p protocol.Packet) (bool, error) {
	if p.Parity {
		if parity == nil {
			return false, nil
		}
		return parity.accept(blob, p)
	}
	accepted, err := blob.accept(p)
	if err != nil || !accepted || parity == nil {
		return accepted, err
	}
	return true, parity.onData(blob, p.Sequence)
}

func (r Receiver) resetDeadline(src Datagrams) error {
	var deadline time.Time
	if r.Protection != nil {
		deadline = r.Protection.Expires()
	}
	if r.Fallback == nil || r.MulticastIdle <= 0 {
		if deadline.IsZero() {
			return nil
		}
	} else if idle := time.Now().Add(r.MulticastIdle); deadline.IsZero() || idle.Before(deadline) {
		deadline = idle
	}
	if err := src.SetReadDeadline(deadline); err != nil {
		return fmt.Errorf("set multicast idle deadline: %w", err)
	}
	return nil
}

func (r Receiver) verify(ctx context.Context, blob *partialBlob) error {
	m := blob.manifest
	digest, err := Hash(ctx, io.NewSectionReader(blob.dst, 0, m.Size))
	if err != nil {
		return fmt.Errorf("hash staging file: %w", err)
	}
	if digest == m.Digest || r.Fallback == nil || blob.received == 0 {
		return verifyDigest(m, digest)
	}
	// With only a whole-blob digest, any multicast chunk could be corrupt.
	if err := r.fetch(ctx, blob, 0, m.Size); err != nil {
		return fmt.Errorf("full fallback after %w: %w", verifyDigest(m, digest), err)
	}
	digest, err = Hash(ctx, io.NewSectionReader(blob.dst, 0, m.Size))
	if err != nil {
		return fmt.Errorf("hash staging file after fallback: %w", err)
	}
	return verifyDigest(m, digest)
}

func readDatagram(ctx context.Context, src io.Reader, buf []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	n, err := src.Read(buf)
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	return n, err
}
