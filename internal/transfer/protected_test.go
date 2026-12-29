package transfer

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/protocol"
)

func TestProtectedTransfer(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		fec      string
		lost     []int
		repaired int64
	}{
		{name: "all data"},
		{name: "single missing range", lost: []int{1, 2}, repaired: 2 * (protocol.ChunkSize - 28)},
		{name: "reconstruct", fec: protocol.ReedSolomon, lost: []int{0, 3, 5, 6}},
		{name: "reconstruct short final block", fec: protocol.ReedSolomon, lost: []int{36, 37, 38}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			blob := bytes.Repeat([]byte("Couch "), 6600)
			m := newManifest(t, blob)
			m.Encrypted, m.FEC = true, tt.fec
			public, private, err := ed25519.GenerateKey(rand.Reader)
			require.NoError(t, err)
			sender, wire, err := protocol.NewGrant(m, time.Now().Add(time.Minute), private)
			require.NoError(t, err)
			receiver, err := protocol.ReadGrant(bytes.NewReader(wire), m, &x509.Certificate{PublicKey: public})
			require.NoError(t, err)
			var packets [][]byte
			var sent uint64
			err = SendProtected(t.Context(), m, sender, bytes.NewReader(blob), func(data []byte) error {
				require.LessOrEqual(t, len(data), protocol.MaxDatagramSize)
				require.False(t, bytes.Contains(data, blob[:100]))
				packets = append(packets, slices.Clone(data))
				return nil
			}, func(size uint64, _ bool) { sent += size })
			require.NoError(t, err)
			require.Len(t, packets, int(m.ChunkCount()+m.FECBlockCount()*protocol.FECParityShards))
			require.Equal(t, uint64(len(blob))+uint64(m.ChunkCount())*49+uint64(m.FECBlockCount()*protocol.FECParityShards)*protocol.MaxDatagramSize, sent)
			for _, i := range tt.lost {
				packets[i][len(packets[i])-1] ^= 1
			}
			var repaired int64
			r := Receiver{
				Protection: receiver,
				Fallback: fallbackFunc(func(_ context.Context, req RangeRequest) (io.ReadCloser, error) {
					require.Equal(t, m.Digest, req.Digest)
					require.Equal(t, m.Size, req.Size)
					repaired += req.Length
					return io.NopCloser(bytes.NewReader(blob[req.Offset : req.Offset+req.Length])), nil
				}),
			}
			path := filepath.Join(t.TempDir(), "blob")
			require.NoError(t, r.Receive(t.Context(), m, path, &packetReader{packets: packets}))
			require.Equal(t, tt.repaired, repaired)
			got, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, blob, got)
		})
	}
}

func TestProtectedTransferRejectsDowngrade(t *testing.T) {
	t.Parallel()

	blob := []byte("private")
	m := newManifest(t, blob)
	plain := distribute(t, m, blob)
	m.Encrypted = true
	err := Send(t.Context(), m, bytes.NewReader(blob), func([]byte) error {
		t.Fatal("sent a plaintext packet")
		return nil
	})
	require.Error(t, err)
	path := filepath.Join(t.TempDir(), "blob")
	require.Error(t, (Receiver{}).Receive(t.Context(), m, path, &packetReader{packets: plain}))
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	protection, _, err := protocol.NewGrant(m, time.Now().Add(time.Minute), key)
	require.NoError(t, err)
	r := Receiver{Protection: protection}
	require.Error(t, r.Receive(t.Context(), m, path, &packetReader{packets: plain}))
	require.NoFileExists(t, path)
}
