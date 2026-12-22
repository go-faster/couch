package transfer

import (
	"fmt"

	"github.com/klauspost/reedsolomon"

	"github.com/go-faster/couch/internal/protocol"
)

type paritySender struct {
	codec  reedsolomon.Encoder
	shards [][]byte
}

func newParitySender() (*paritySender, error) {
	codec, err := newFECCodec()
	if err != nil {
		return nil, err
	}
	return &paritySender{
		codec:  codec,
		shards: reedsolomon.AllocAligned(shardCount, protocol.ChunkSize),
	}, nil
}

func (s *paritySender) add(p protocol.Packet, last bool, emit func(protocol.Packet) error) error {
	index := p.Sequence % dataShards
	shard := s.shards[index]
	n := copy(shard, p.Payload)
	clear(shard[n:])
	if index != dataShards-1 && !last {
		return nil
	}
	for _, unused := range s.shards[index+1 : dataShards] {
		clear(unused)
	}

	block := p.Sequence / dataShards
	if err := s.codec.Encode(s.shards); err != nil {
		return fmt.Errorf("encode parity for block %d: %w", block, err)
	}
	for i, parity := range s.shards[dataShards:] {
		sequence := block*parityShards + uint32(i)
		if err := emit(protocol.Packet{
			TransferID: p.TransferID,
			Sequence:   sequence,
			Payload:    parity,
			Parity:     true,
		}); err != nil {
			return fmt.Errorf("send parity packet %d: %w", sequence, err)
		}
	}
	return nil
}
