package protocol

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

type probeCase struct {
	name string
	data []byte
	ok   bool
}

func probeCases() []probeCase {
	data := []byte{3}
	data = append(data, 0x11)
	data = append(data, make([]byte, transferIDSize-1)...)
	data = append(data, 0, 0, 0, 2)
	data = append(data, bytes.Repeat([]byte{0xab}, 16)...)
	other := bytes.Clone(data)
	other[0] = Version
	return []probeCase{
		{name: "probe", data: data, ok: true},
		{name: "empty", data: []byte{}},
		{name: "truncated", data: data[:len(data)-1]},
		{name: "oversized", data: append(bytes.Clone(data), 0)},
		{name: "data marker", data: other},
	}
}

func TestParseProbe(t *testing.T) {
	t.Parallel()

	for _, tt := range probeCases() {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseProbe(tt.data)
			if !tt.ok {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, TransferID{0x11}, got.TransferID)
			require.Equal(t, uint32(2), got.Sequence)
			require.Equal(t, bytes.Repeat([]byte{0xab}, 16), got.Challenge[:])
			require.Equal(t, tt.data, got.AppendTo(nil))
			_, err = ParsePacket(tt.data)
			require.Error(t, err)
		})
	}
}

func FuzzParseProbe(f *testing.F) {
	for _, tt := range probeCases() {
		f.Add(tt.data)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		p, err := ParseProbe(data)
		if err == nil {
			require.Equal(t, data, p.AppendTo(nil))
		}
	})
}
