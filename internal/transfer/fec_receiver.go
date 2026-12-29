package transfer

import (
	"fmt"
	"math/bits"

	"github.com/klauspost/reedsolomon"

	"github.com/go-faster/couch/internal/protocol"
)

// Keep parity for a bounded set of incomplete blocks. Data is already on disk.
const paritySlots = 64

type parityBlock struct {
	number  uint32
	present uint8
	shards  [parityShards][protocol.ChunkSize]byte
}

type parityReceiver struct {
	codec  reedsolomon.Encoder
	data   [][]byte
	blocks [paritySlots]parityBlock
}

func newParityReceiver(size int) (*parityReceiver, error) {
	codec, err := newFECCodec()
	if err != nil {
		return nil, err
	}
	return &parityReceiver{
		codec: codec,
		data:  reedsolomon.AllocAligned(dataShards, size),
	}, nil
}

func (r *parityReceiver) accept(blob *partialBlob, p protocol.Packet) (bool, error) {
	number := p.Sequence / parityShards
	if p.TransferID != blob.manifest.TransferID || number >= blob.manifest.FECBlockCount() {
		return false, nil
	}
	block := &r.blocks[number%paritySlots]
	if block.present != 0 && block.number > number {
		return false, nil
	}
	missing := missingInBlock(blob, number)
	if missing == 0 {
		return false, nil
	}
	if block.number != number {
		block.number = number
		block.present = 0
	}
	index := p.Sequence % parityShards
	bit := uint8(1) << index
	if block.present&bit != 0 {
		return false, nil
	}
	copy(block.shards[index][:], p.Payload)
	block.present |= bit
	return r.reconstruct(blob, block, missing)
}

func (r *parityReceiver) onData(blob *partialBlob, sequence uint32) error {
	number := sequence / dataShards
	block := &r.blocks[number%paritySlots]
	if block.present == 0 || block.number != number {
		return nil
	}
	_, err := r.reconstruct(blob, block, missingInBlock(blob, number))
	return err
}

func missingInBlock(blob *partialBlob, number uint32) uint32 {
	first := number * dataShards
	count := min(dataShards, blob.manifest.ChunkCount()-first)
	var missing uint32
	for index := range count {
		if !blob.contains(first + index) {
			missing |= uint32(1) << index
		}
	}
	return missing
}

func (r *parityReceiver) reconstruct(blob *partialBlob, block *parityBlock, missing uint32) (bool, error) {
	if missing == 0 {
		block.present = 0
		return false, nil
	}
	if bits.OnesCount32(missing) > bits.OnesCount8(block.present) {
		return false, nil
	}

	var shards [shardCount][]byte
	first := block.number * dataShards
	if err := r.loadData(blob, first, missing, shards[:dataShards]); err != nil {
		return false, err
	}
	for i := range parityShards {
		if block.present&(uint8(1)<<i) != 0 {
			shards[dataShards+i] = block.shards[i][:blob.manifest.ChunkSize()]
		}
	}
	if err := r.codec.ReconstructData(shards[:]); err != nil {
		return false, fmt.Errorf("reconstruct FEC block %d: %w", block.number, err)
	}
	for missing != 0 {
		index := bits.TrailingZeros32(missing)
		sequence := first + uint32(index)
		if err := blob.writeChunk(sequence, shards[index][:blob.manifest.ChunkLen(sequence)]); err != nil {
			return false, err
		}
		missing &= missing - 1
	}
	block.present = 0
	return true, nil
}

func (r *parityReceiver) loadData(blob *partialBlob, first, missing uint32, dst [][]byte) error {
	for i, data := range r.data {
		if missing&(uint32(1)<<i) != 0 {
			dst[i] = data[:0]
			continue
		}
		sequence := first + uint32(i)
		length := blob.manifest.ChunkLen(sequence)
		if length > 0 {
			offset := int64(sequence) * int64(blob.manifest.ChunkSize())
			if _, err := blob.dst.ReadAt(data[:length], offset); err != nil {
				return fmt.Errorf("read chunk %d for FEC: %w", sequence, err)
			}
		}
		// The final fragment and unused positions in the final block are zero-padded.
		clear(data[length:])
		dst[i] = data
	}
	return nil
}
