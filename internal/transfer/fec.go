package transfer

import (
	"fmt"

	"github.com/klauspost/reedsolomon"

	"github.com/go-faster/couch/internal/protocol"
)

const (
	dataShards   = protocol.FECDataShards
	parityShards = protocol.FECParityShards
	shardCount   = dataShards + parityShards
)

func newFECCodec() (reedsolomon.Encoder, error) {
	codec, err := reedsolomon.New(dataShards, parityShards, reedsolomon.WithInversionCache(false))
	if err != nil {
		return nil, fmt.Errorf("initialize Reed–Solomon: %w", err)
	}
	return codec, nil
}
