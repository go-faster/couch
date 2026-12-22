package transfer

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"

	"github.com/go-faster/couch/internal/protocol"
)

// RangeRequest identifies a byte range of a blob. Size is the complete blob size.
type RangeRequest struct {
	Digest [sha256.Size]byte
	Size   int64
	Offset int64
	Length int64
}

// Fallback retrieves data from an alternate source when multicast cannot supply it.
type Fallback interface {
	// Fetch returns exactly req.Length bytes starting at req.Offset. The caller
	// closes the response. The context applies through the end of the read.
	Fetch(ctx context.Context, req RangeRequest) (io.ReadCloser, error)
}

func (r Receiver) finish(ctx context.Context, blob *partialBlob, cause error) error {
	total := blob.manifest.ChunkCount()
	canceled := ctx.Err()
	if canceled != nil {
		cause = canceled
	}
	incomplete := fmt.Errorf("incomplete transfer: %d of %d chunks missing: %w", total-blob.received, total, cause)
	if r.Fallback == nil || canceled != nil {
		return incomplete
	}
	if err := r.repair(ctx, blob); err != nil {
		return fmt.Errorf("fallback after %w: %w", incomplete, err)
	}
	return nil
}

func (r Receiver) repair(ctx context.Context, blob *partialBlob) error {
	m := blob.manifest
	if blob.received == 0 {
		return r.fetch(ctx, blob, 0, m.Size)
	}

	total := m.ChunkCount()
	var sequence uint32
	for sequence < total {
		if blob.contains(sequence) {
			sequence++
			continue
		}
		first := sequence
		for sequence < total && !blob.contains(sequence) {
			sequence++
		}
		offset := int64(first) * protocol.ChunkSize
		end := min(m.Size, int64(sequence)*protocol.ChunkSize)
		if err := r.fetch(ctx, blob, offset, end-offset); err != nil {
			return err
		}
	}
	return nil
}

func (r Receiver) fetch(ctx context.Context, blob *partialBlob, offset, length int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	req := RangeRequest{Digest: blob.manifest.Digest, Size: blob.manifest.Size, Offset: offset, Length: length}
	if err := copyRange(ctx, r.Fallback, req, blob.dst); err != nil {
		return fmt.Errorf("fetch bytes %d-%d: %w", offset, offset+length-1, err)
	}
	return nil
}

func copyRange(ctx context.Context, fallback Fallback, req RangeRequest, dst io.WriterAt) error {
	body, err := fallback.Fetch(ctx, req)
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()

	src := contextReader{ctx: ctx, src: body}
	if _, err := io.CopyN(io.NewOffsetWriter(dst, req.Offset), src, req.Length); err != nil {
		return err
	}
	var excess [1]byte
	_, err = io.ReadFull(src, excess[:])
	switch err {
	case io.EOF:
		return nil
	case nil:
		return errors.New("fallback response exceeds requested length")
	default:
		return err
	}
}
