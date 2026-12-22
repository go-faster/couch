package transfer

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/protocol"
)

func TestFECTransfer(t *testing.T) {
	t.Parallel()

	const chunk = protocol.ChunkSize
	blob := make([]byte, (dataShards+3)*chunk+37)
	for i := range blob {
		blob[i] = byte(i % 251)
	}
	manifest := newManifest(t, blob)
	manifest.FEC = protocol.ReedSolomon
	datagrams := distribute(t, manifest, blob)
	data, parity := splitFECDatagrams(t, datagrams)
	require.Len(t, parity, 2*parityShards)

	badParity := slices.Clone(parity[0])
	badParity[len(badParity)/2] ^= 0xff
	invalidSequence := protocol.Packet{
		TransferID: manifest.TransferID,
		Sequence:   1<<32 - 1,
		Payload:    make([]byte, chunk),
		Parity:     true,
	}.AppendTo(nil)

	for _, tt := range []struct {
		name        string
		dataLoss    []uint32
		parityLoss  []uint32
		parityFirst bool
		corrupt     bool
		legacy      bool
		wantHTTP    []RangeRequest
	}{
		{name: "all data present"},
		{
			name:        "four erasures per block with parity arriving first",
			dataLoss:    []uint32{1, 4, 11, 30, 32, 33, 34, 35},
			parityFirst: true,
		},
		{
			name:       "loss shared by data and parity",
			dataLoss:   []uint32{0, 7},
			parityLoss: []uint32{0, 2},
		},
		{
			name:     "repair only the block above the budget",
			dataLoss: []uint32{7, 8, 9, 10, 11, 35},
			wantHTTP: []RangeRequest{{
				Digest: manifest.Digest,
				Size:   manifest.Size,
				Offset: 7 * chunk,
				Length: 5 * chunk,
			}},
		},
		{
			name:     "corrupt parity triggers whole blob verification fallback",
			dataLoss: []uint32{0},
			corrupt:  true,
			wantHTTP: []RangeRequest{{
				Digest: manifest.Digest,
				Size:   manifest.Size,
				Length: manifest.Size,
			}},
		},
		{name: "plain manifest ignores parity", legacy: true, parityFirst: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d := withoutSequences(data, tt.dataLoss)
			p := withoutSequences(parity, tt.parityLoss)
			if tt.corrupt {
				p[0] = badParity
			}
			m := manifest
			if tt.legacy {
				m.FEC = ""
			}
			datagrams := [][]byte{invalidSequence}
			if tt.parityFirst {
				datagrams = append(datagrams, p[0])
				datagrams = append(datagrams, p...)
				datagrams = append(datagrams, d...)
			} else {
				datagrams = append(datagrams, d...)
				datagrams = append(datagrams, p...)
			}
			gotHTTP := []RangeRequest{}
			r := Receiver{Fallback: fallbackFunc(func(_ context.Context, req RangeRequest) (io.ReadCloser, error) {
				gotHTTP = append(gotHTTP, req)
				return io.NopCloser(bytes.NewReader(blob[req.Offset : req.Offset+req.Length])), nil
			})}
			path := filepath.Join(t.TempDir(), "blob")
			src := packetReader{packets: datagrams}
			require.NoError(t, r.Receive(t.Context(), m, path, &src))
			require.True(t, slices.Equal(tt.wantHTTP, gotHTTP), "fallback ranges: got %v, want %v", gotHTTP, tt.wantHTTP)
			got, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, blob, got)
		})
	}
}

func TestFECTransferWithoutFallback(t *testing.T) {
	t.Parallel()

	const chunk = protocol.ChunkSize
	for _, tt := range []struct {
		name string
		blob []byte
		drop int
	}{
		{name: "empty blob", blob: []byte{}},
		{name: "single short shard from parity alone", blob: []byte("Couch"), drop: 1},
		{
			name: "full block exactly",
			blob: bytes.Repeat([]byte{0x3f}, dataShards*chunk),
			drop: parityShards,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := newManifest(t, tt.blob)
			m.FEC = protocol.ReedSolomon
			packets := distribute(t, m, tt.blob)
			require.Len(t, packets, int(m.ChunkCount()+m.FECBlockCount()*parityShards))
			out := filepath.Join(t.TempDir(), "blob")
			require.NoError(t, (Receiver{}).Receive(t.Context(), m, out, &packetReader{packets: packets[tt.drop:]}))
			got, err := os.ReadFile(out)
			require.NoError(t, err)
			require.Equal(t, tt.blob, got)
		})
	}
}

func splitFECDatagrams(t *testing.T, packets [][]byte) (data, parity [][]byte) {
	t.Helper()
	data, parity = [][]byte{}, [][]byte{}
	for _, datagram := range packets {
		p, err := protocol.ParsePacket(datagram)
		require.NoError(t, err)
		if p.Parity {
			require.Len(t, datagram, protocol.MaxDatagramSize)
			require.Equal(t, uint32(len(parity)), p.Sequence)
			parity = append(parity, datagram)
			continue
		}
		require.Equal(t, uint32(len(data)), p.Sequence)
		data = append(data, datagram)
	}
	return data, parity
}

func withoutSequences(packets [][]byte, missing []uint32) [][]byte {
	out := make([][]byte, 0, len(packets))
	for i, packet := range packets {
		if !slices.Contains(missing, uint32(i)) {
			out = append(out, packet)
		}
	}
	return out
}
