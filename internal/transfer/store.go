package transfer

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"

	"github.com/go-faster/couch/internal/protocol"
)

// ContentStore holds verified blobs by digest.
type ContentStore interface {
	Has(ctx context.Context, digest [sha256.Size]byte, size int64) (bool, error)
	Put(ctx context.Context, digest [sha256.Size]byte, size int64, src io.Reader) error
}

// ReceiveToStore commits a blob after verifying its complete digest.
func (r Receiver) ReceiveToStore(ctx context.Context, m protocol.Manifest, src Datagrams, store ContentStore) error {
	f, err := r.stage(ctx, m, r.StagingDir, src)
	if err != nil {
		return err
	}
	defer discardStaging(f)
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := store.Put(ctx, m.Digest, m.Size, io.NewSectionReader(f, 0, m.Size)); err != nil {
		return fmt.Errorf("commit verified blob: %w", err)
	}
	return nil
}
