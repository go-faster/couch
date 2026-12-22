package protocol

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
)

func packetCases() []struct {
	name     string
	datagram []byte
	valid    bool
	parity   bool
} {
	sample, err := hex.DecodeString("01000102030405060708090a0b0c0d0e0f01020304616263")
	if err != nil {
		panic(err)
	}
	parity := append([]byte{parityMarker}, sample[1:]...)
	parity = append(parity, make([]byte, MaxDatagramSize-len(parity))...)
	return []struct {
		name     string
		datagram []byte
		valid    bool
		parity   bool
	}{
		{name: "example", datagram: sample, valid: true},
		{name: "maximum", datagram: append(sample, make([]byte, MaxDatagramSize-len(sample))...), valid: true},
		{name: "parity", datagram: parity, valid: true, parity: true},
		{name: "short parity", datagram: parity[:len(parity)-1]},
		{name: "empty", datagram: []byte{}},
		{name: "short header", datagram: sample[:headerSize-1]},
		{name: "no payload", datagram: sample[:headerSize]},
		{name: "oversized", datagram: append(sample, make([]byte, MaxDatagramSize)...)},
		{name: "unknown marker", datagram: append([]byte{0xff}, parity[1:]...)},
	}
}

func TestPacket(t *testing.T) {
	t.Parallel()

	for _, tt := range packetCases() {
		t.Run(tt.name, func(t *testing.T) {
			p, err := ParsePacket(tt.datagram)
			if !tt.valid {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, TransferID{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}, p.TransferID)
			require.Equal(t, uint32(0x01020304), p.Sequence)
			require.Equal(t, tt.parity, p.Parity)
			require.True(t, bytes.HasPrefix(p.Payload, []byte("abc")))
			require.Equal(t, tt.datagram, p.AppendTo(nil))
		})
	}
}

func FuzzPacket(f *testing.F) {
	for _, tt := range packetCases() {
		f.Add(tt.datagram)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		p, err := ParsePacket(data)
		if err != nil {
			return
		}
		require.Equal(t, data, p.AppendTo(nil))
	})
}
