package transfer

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/protocol"
)

func TestReceiveFallback(t *testing.T) {
	t.Parallel()

	const chunk = protocol.ChunkSize
	blob := bytes.Repeat([]byte{0xab}, 4*chunk+27)
	m := newManifest(t, blob)
	packets := distribute(t, m, blob)
	corrupt := slices.Clone(packets[2])
	corrupt[len(corrupt)-1] ^= 0xff

	type byteRange struct{ offset, length int64 }
	for _, tt := range []struct {
		name      string
		packets   [][]byte
		ranges    []byteRange
		deadlines int
	}{
		{name: "multicast complete", packets: packets, deadlines: 5},
		{
			name:      "coalesce adjacent missing chunks and clip tail",
			packets:   [][]byte{packets[3], packets[0], packets[0], {}},
			ranges:    []byteRange{{offset: chunk, length: 2 * chunk}, {offset: 4 * chunk, length: 27}},
			deadlines: 3,
		},
		{
			name:      "all multicast lost",
			packets:   [][]byte{},
			ranges:    []byteRange{{length: int64(len(blob))}},
			deadlines: 1,
		},
		{
			name:   "no multicast source",
			ranges: []byteRange{{length: int64(len(blob))}},
		},
		{
			name:      "corrupt multicast is replaced",
			packets:   [][]byte{packets[0], packets[1], corrupt, packets[3], packets[4]},
			ranges:    []byteRange{{length: int64(len(blob))}},
			deadlines: 5,
		},
		{
			name:      "partial repair followed by full repair after corruption",
			packets:   [][]byte{packets[0], corrupt, packets[3], packets[4]},
			ranges:    []byteRange{{offset: chunk, length: chunk}, {length: int64(len(blob))}},
			deadlines: 5,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := []byteRange{}
			r := Receiver{
				Fallback: fallbackFunc(func(_ context.Context, req RangeRequest) (io.ReadCloser, error) {
					require.Equal(t, m.Digest, req.Digest)
					require.Equal(t, m.Size, req.Size)
					got = append(got, byteRange{offset: req.Offset, length: req.Length})
					return io.NopCloser(bytes.NewReader(blob[req.Offset : req.Offset+req.Length])), nil
				}),
				MulticastIdle: time.Second,
			}
			var source Datagrams
			reader := packetReader{packets: tt.packets}
			if tt.packets != nil {
				source = &reader
			}
			path := filepath.Join(t.TempDir(), "blob")
			require.NoError(t, r.Receive(t.Context(), m, path, source))
			require.Equal(t, tt.deadlines, reader.deadlines)
			require.True(t, slices.Equal(tt.ranges, got), "fallback ranges: got %v, want %v", got, tt.ranges)
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, blob, data)
		})
	}
}

func TestReceiveFallbackFailure(t *testing.T) {
	t.Parallel()

	m := newManifest(t, []byte("abc"))
	for _, tt := range []struct {
		name    string
		content string
		err     error
		want    string
	}{
		{name: "short", content: "a", want: "EOF"},
		{name: "oversized", content: "abcd", want: "exceeds requested length"},
		{name: "incorrect digest", content: "def", want: "SHA-256 mismatch"},
		{name: "unavailable", err: errors.New("unavailable"), want: "unavailable"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			requests := 0
			r := Receiver{
				Fallback: fallbackFunc(func(context.Context, RangeRequest) (io.ReadCloser, error) {
					requests++
					if tt.err != nil {
						return nil, tt.err
					}
					return io.NopCloser(bytes.NewBufferString(tt.content)), nil
				}),
			}
			dir := t.TempDir()
			err := r.Receive(t.Context(), m, filepath.Join(dir, "blob"), nil)
			require.ErrorContains(t, err, tt.want)
			require.Equal(t, 1, requests)
			files, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Empty(t, files)
		})
	}
}

func TestCanceledMulticastReadSkipsFallback(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		source := blockingDatagrams{reading: make(chan struct{}), interrupted: make(chan struct{})}
		go func() {
			<-source.reading
			cancel()
		}()
		r := Receiver{
			Fallback: fallbackFunc(func(context.Context, RangeRequest) (io.ReadCloser, error) {
				t.Fatal("unexpected fallback request")
				return nil, nil
			}),
		}
		m := newManifest(t, []byte("blob"))
		err := r.Receive(ctx, m, filepath.Join(t.TempDir(), "blob"), source)
		require.ErrorIs(t, err, context.Canceled)
	})
}

type blockingDatagrams struct {
	reading     chan struct{}
	interrupted chan struct{}
}

func (d blockingDatagrams) Read([]byte) (int, error) {
	close(d.reading)
	<-d.interrupted
	return 0, os.ErrDeadlineExceeded
}

func (d blockingDatagrams) SetReadDeadline(time.Time) error {
	close(d.interrupted)
	return nil
}

type fallbackFunc func(context.Context, RangeRequest) (io.ReadCloser, error)

func (f fallbackFunc) Fetch(ctx context.Context, req RangeRequest) (io.ReadCloser, error) {
	return f(ctx, req)
}
