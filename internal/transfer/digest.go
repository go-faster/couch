package transfer

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"

	"github.com/go-faster/couch/internal/protocol"
)

// Hash computes SHA-256 over src.
func Hash(ctx context.Context, src io.Reader) ([sha256.Size]byte, error) {
	hash := sha256.New()
	if _, err := io.Copy(hash, contextReader{ctx: ctx, src: src}); err != nil {
		return [sha256.Size]byte{}, err
	}
	return [sha256.Size]byte(hash.Sum(nil)), nil
}

func verifyDigest(manifest protocol.Manifest, digest [sha256.Size]byte) error {
	if digest != manifest.Digest {
		return fmt.Errorf("SHA-256 mismatch: got %x, want %x", digest, manifest.Digest)
	}
	return nil
}

type contextReader struct {
	ctx context.Context
	src io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.src.Read(p)
}
