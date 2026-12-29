package transfer

import (
	"fmt"
	"os"

	"github.com/go-faster/couch/internal/protocol"
)

type partialBlob struct {
	manifest protocol.Manifest
	dst      *os.File
	seen     []uint64
	received uint32
}

func (b *partialBlob) contains(sequence uint32) bool {
	return b.seen[sequence/64]&chunkBit(sequence) != 0
}

func (b *partialBlob) accept(p protocol.Packet) (bool, error) {
	if p.TransferID != b.manifest.TransferID || len(p.Payload) != b.manifest.ChunkLen(p.Sequence) {
		return false, nil
	}
	if b.contains(p.Sequence) {
		return false, nil
	}
	if err := b.writeChunk(p.Sequence, p.Payload); err != nil {
		return false, err
	}
	return true, nil
}

func (b *partialBlob) writeChunk(sequence uint32, payload []byte) error {
	if _, err := b.dst.WriteAt(payload, int64(sequence)*int64(b.manifest.ChunkSize())); err != nil {
		return fmt.Errorf("write chunk %d: %w", sequence, err)
	}
	b.seen[sequence/64] |= chunkBit(sequence)
	b.received++
	return nil
}

func chunkBit(sequence uint32) uint64 {
	return uint64(1) << (sequence % 64)
}
