package repairhttp

import (
	"bytes"
	"crypto/sha256"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/protocol"
	"github.com/go-faster/couch/internal/transfer"
)

func TestHTTPRange(t *testing.T) {
	t.Parallel()

	blob := []byte("0123456789")
	manifest, err := protocol.NewManifest(
		netip.MustParseAddrPort("239.255.42.99:5000"),
		int64(len(blob)),
		sha256.Sum256(blob),
	)
	require.NoError(t, err)
	handler := http.StripPrefix("/fallback", Handler(manifest, bytes.NewReader(blob)))
	client, err := NewClient("http://origin.test/fallback/", httpClient(handler))
	require.NoError(t, err)

	for _, tt := range []struct {
		name   string
		offset int64
		length int64
	}{
		{name: "whole blob", length: int64(len(blob))},
		{name: "partial", offset: 2, length: 4},
		{name: "tail", offset: int64(len(blob) - 1), length: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			body, err := client.Fetch(t.Context(), transfer.RangeRequest{
				Digest: manifest.Digest,
				Size:   manifest.Size,
				Offset: tt.offset,
				Length: tt.length,
			})
			require.NoError(t, err)
			defer func() { _ = body.Close() }()
			got, err := io.ReadAll(body)
			require.NoError(t, err)
			require.Equal(t, blob[tt.offset:tt.offset+tt.length], got)
		})
	}

	_, err = client.Fetch(t.Context(), transfer.RangeRequest{Size: manifest.Size, Length: 1})
	require.ErrorContains(t, err, "status 404")
}

func TestHTTPRejectsInvalidResponses(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name          string
		status        int
		contentRange  string
		contentLength string
		encoding      string
		want          string
	}{
		{name: "server ignored range", status: http.StatusOK, want: "status 200"},
		{name: "missing range header", status: http.StatusPartialContent, want: "Content-Range"},
		{name: "wrong offset", status: http.StatusPartialContent, contentRange: "bytes 0-1/4", want: "Content-Range"},
		{name: "wrong size", status: http.StatusPartialContent, contentRange: "bytes 1-2/5", want: "Content-Range"},
		{
			name:          "wrong length",
			status:        http.StatusPartialContent,
			contentRange:  "bytes 1-2/4",
			contentLength: "1",
			want:          "Content-Length",
		},
		{
			name:         "encoded content",
			status:       http.StatusPartialContent,
			contentRange: "bytes 1-2/4",
			encoding:     "gzip",
			want:         "content encoding",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				require.Equal(t, "bytes=1-2", r.Header.Get("Range"))
				require.Equal(t, "identity", r.Header.Get("Accept-Encoding"))
				w.Header().Set("Content-Range", tt.contentRange)
				w.Header().Set("Content-Length", tt.contentLength)
				w.Header().Set("Content-Encoding", tt.encoding)
				w.WriteHeader(tt.status)
			})
			client, err := NewClient("http://origin.test", httpClient(handler))
			require.NoError(t, err)
			body, err := client.Fetch(t.Context(), transfer.RangeRequest{Size: 4, Offset: 1, Length: 2})
			require.ErrorContains(t, err, tt.want)
			require.Nil(t, body)
		})
	}
}

type handlerTransport struct{ handler http.Handler }

func (t handlerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	recorder := httptest.NewRecorder()
	t.handler.ServeHTTP(recorder, req)
	return recorder.Result(), nil
}

func httpClient(handler http.Handler) *http.Client {
	return &http.Client{Transport: handlerTransport{handler: handler}}
}
