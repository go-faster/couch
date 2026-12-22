package transfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/protocol"
)

func TestTransfer(t *testing.T) {
	t.Parallel()

	blob := bytes.Repeat([]byte("Couch"), 3*protocol.ChunkSize/5-1)
	m := newManifest(t, blob)
	packets := distribute(t, m, blob)
	require.Len(t, packets, 3)

	wrongID, err := protocol.ParsePacket(packets[2])
	require.NoError(t, err)
	wrongID.TransferID[0] ^= 0xff
	wrongLength := slices.Clone(packets[2][:len(packets[2])-1])
	oversized := append(slices.Clone(packets[2]), make([]byte, protocol.MaxDatagramSize)...)
	corrupt := slices.Clone(packets[1])
	corrupt[len(corrupt)-1] ^= 0xff

	for _, tt := range []struct {
		name    string
		packets [][]byte
		errText string
	}{
		{name: "in order", packets: packets},
		{
			name:    "reorder and duplicates",
			packets: [][]byte{packets[1], corrupt, packets[2], packets[0]},
		},
		{
			name: "ignore malformed or unrelated datagrams",
			packets: [][]byte{
				wrongID.AppendTo(nil), wrongLength, oversized, {},
				packets[0], packets[1], packets[2],
			},
		},
		{
			name:    "packet loss",
			packets: [][]byte{packets[0], packets[0], packets[2]},
			errText: "1 of 3 chunks missing",
		},
		{
			name:    "total loss",
			packets: [][]byte{},
			errText: "3 of 3 chunks missing",
		},
		{
			name:    "corruption",
			packets: [][]byte{packets[0], corrupt, packets[2]},
			errText: "SHA-256 mismatch",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			output := filepath.Join(dir, "blob")
			src := packetReader{packets: tt.packets}
			err := (Receiver{}).Receive(t.Context(), m, output, &src)
			files, listErr := os.ReadDir(dir)
			require.NoError(t, listErr)
			if tt.errText != "" {
				require.ErrorContains(t, err, tt.errText)
				require.Empty(t, files)
				return
			}
			require.NoError(t, err)
			require.Len(t, files, 1)
			got, err := os.ReadFile(output)
			require.NoError(t, err)
			require.Equal(t, blob, got)
		})
	}
}

func TestReceiveEmpty(t *testing.T) {
	t.Parallel()

	m := newManifest(t, nil)
	require.Empty(t, distribute(t, m, nil))
	output := filepath.Join(t.TempDir(), "blob")
	require.NoError(t, (Receiver{}).Receive(t.Context(), m, output, &packetReader{}))
	got, err := os.ReadFile(output)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestReceiveCanceled(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	dir := t.TempDir()
	m := newManifest(t, []byte("blob"))
	src := &packetReader{}
	err := (Receiver{}).Receive(ctx, m, filepath.Join(dir, "blob"), src)
	require.ErrorIs(t, err, context.Canceled)
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, files)
}

func TestReceiveExistingDestination(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "existing")
	original := []byte("existing")
	require.NoError(t, os.WriteFile(path, original, 0o600))
	blob := []byte("new blob")
	m := newManifest(t, blob)
	src := &packetReader{packets: distribute(t, m, blob)}
	require.ErrorIs(t, (Receiver{}).Receive(t.Context(), m, path, src), os.ErrExist)

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, original, got)
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, files, 1)
}

func TestSendSourceMismatch(t *testing.T) {
	t.Parallel()

	m := newManifest(t, []byte("abc"))
	for _, tt := range []struct {
		name    string
		source  string
		errText string
	}{
		{name: "short", source: "ab", errText: "unexpected EOF"},
		{name: "long", source: "abcd", errText: "source exceeds manifest size"},
		{name: "same size", source: "def", errText: "SHA-256 mismatch"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := Send(t.Context(), m, bytes.NewBufferString(tt.source), func([]byte) error { return nil })
			require.ErrorContains(t, err, tt.errText)
		})
	}
}

func newManifest(t *testing.T, blob []byte) protocol.Manifest {
	t.Helper()
	m, err := protocol.NewManifest(
		netip.MustParseAddrPort("239.255.42.99:5000"),
		int64(len(blob)),
		sha256.Sum256(blob),
	)
	require.NoError(t, err)
	return m
}

func distribute(t *testing.T, m protocol.Manifest, blob []byte) [][]byte {
	t.Helper()
	packets := make([][]byte, 0, m.ChunkCount())
	err := Send(t.Context(), m, bytes.NewReader(blob), func(datagram []byte) error {
		packets = append(packets, slices.Clone(datagram))
		return nil
	})
	require.NoError(t, err)
	return packets
}

type packetReader struct {
	packets   [][]byte
	deadlines int
}

func (r *packetReader) SetReadDeadline(time.Time) error {
	r.deadlines++
	return nil
}

func (r *packetReader) Read(p []byte) (int, error) {
	if len(r.packets) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.packets[0])
	r.packets = r.packets[1:]
	return n, nil
}
