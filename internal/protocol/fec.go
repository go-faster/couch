package protocol

const (
	ReedSolomon     = "rs32-4"
	FECDataShards   = 32
	FECParityShards = 4
)

// FECBlockCount returns the number of FEC blocks, or zero when FEC is disabled.
func (m Manifest) FECBlockCount() uint32 {
	if m.FEC != ReedSolomon {
		return 0
	}
	return uint32((uint64(m.ChunkCount()) + FECDataShards - 1) / FECDataShards)
}
