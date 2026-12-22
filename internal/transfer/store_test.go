package transfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReceiveToStore(t *testing.T) {
	t.Parallel()

	blob := []byte("verified content")
	m := newManifest(t, blob)
	for _, tt := range []struct {
		name        string
		data        []byte
		putErr      error
		wantErr     string
		wantCommits int
	}{
		{name: "verified", data: blob, wantCommits: 1},
		{name: "bad digest", data: []byte("corrupted bytes!"), wantErr: "SHA-256 mismatch"},
		{
			name:        "store failure",
			data:        blob,
			putErr:      errors.New("storage unavailable"),
			wantErr:     "commit verified blob: storage unavailable",
			wantCommits: 1,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			commits := 0
			store := putStore(func(_ context.Context, sum [sha256.Size]byte, size int64, src io.Reader) error {
				commits++
				require.Equal(t, m.Digest, sum)
				require.Equal(t, m.Size, size)
				got, err := io.ReadAll(src)
				require.NoError(t, err)
				require.Equal(t, blob, got)
				return tt.putErr
			})
			dir := t.TempDir()
			receiver := Receiver{
				StagingDir: dir,
				Fallback: fallbackFunc(func(context.Context, RangeRequest) (io.ReadCloser, error) {
					return io.NopCloser(bytes.NewReader(tt.data)), nil
				}),
			}
			err := receiver.ReceiveToStore(t.Context(), m, nil, store)
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}
			require.Equal(t, tt.wantCommits, commits)
			files, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Empty(t, files)
		})
	}
}

type putStore func(context.Context, [sha256.Size]byte, int64, io.Reader) error

func (s putStore) Has(context.Context, [sha256.Size]byte, int64) (bool, error) {
	return false, nil
}

func (s putStore) Put(ctx context.Context, sum [sha256.Size]byte, size int64, src io.Reader) error {
	return s(ctx, sum, size, src)
}
