//go:build integration

package e2e

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"testing"

	"github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
)

// publishIndex pairs the runnable native manifest with a valid empty image
// for a different platform. The foreign image must never be selected.
func (l *lab) publishIndex(t *testing.T, image sharedFixture) string {
	t.Helper()
	base := "http://" + l.endpoint + "/v2/sample/"
	encode := func(value any) []byte {
		data, err := json.Marshal(value)
		require.NoError(t, err)
		return data
	}
	send := func(method, address, mediaType string, data []byte, want int) *http.Response {
		req, err := http.NewRequestWithContext(t.Context(), method, address, bytes.NewReader(data))
		require.NoError(t, err)
		req.Header.Set("Content-Type", mediaType)
		req.Header.Set("Accept", mediaType)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		t.Cleanup(func() { _ = resp.Body.Close() })
		require.Equal(t, want, resp.StatusCode, "%s %s", method, address)
		return resp
	}
	_, key, _ := strings.Cut(image.image, "@")
	native := send(http.MethodGet, base+"manifests/"+key, image.manifest.MediaType, nil, http.StatusOK)
	raw, err := io.ReadAll(native.Body)
	require.NoError(t, err)
	require.Equal(t, key, digest.FromBytes(raw).String())
	selected := ocispec.Descriptor{
		MediaType: image.manifest.MediaType, Size: int64(len(raw)), Digest: digest.Digest(key),
		Platform: &ocispec.Platform{OS: "linux", Architecture: runtime.GOARCH},
	}
	arch := "arm64"
	if runtime.GOARCH == arch {
		arch = "amd64"
	}
	foreign := ocispec.Platform{OS: "linux", Architecture: arch}
	config := encode(ocispec.Image{Platform: foreign, RootFS: ocispec.RootFS{Type: "layers", DiffIDs: []digest.Digest{}}})
	cfg := ocispec.Descriptor{MediaType: ocispec.MediaTypeImageConfig, Digest: digest.FromBytes(config), Size: int64(len(config))}
	upload := send(http.MethodPost, base+"blobs/uploads/", "application/octet-stream", nil, http.StatusAccepted)
	location, err := upload.Location()
	require.NoError(t, err)
	require.Equal(t, l.endpoint, location.Host)
	query := location.Query()
	query.Set("digest", cfg.Digest.String())
	location.RawQuery = query.Encode()
	send(http.MethodPut, location.String(), "application/octet-stream", config, http.StatusCreated)
	version := specs.Versioned{SchemaVersion: 2}
	manifest := encode(ocispec.Manifest{
		Versioned: version, MediaType: ocispec.MediaTypeImageManifest, Config: cfg, Layers: []ocispec.Descriptor{},
	})
	other := ocispec.Descriptor{
		MediaType: ocispec.MediaTypeImageManifest, Size: int64(len(manifest)), Digest: digest.FromBytes(manifest), Platform: &foreign,
	}
	send(http.MethodPut, base+"manifests/"+url.PathEscape(other.Digest.String()), other.MediaType, manifest, http.StatusCreated)
	index := encode(ocispec.Index{
		Versioned: version, MediaType: ocispec.MediaTypeImageIndex, Manifests: []ocispec.Descriptor{other, selected},
	})
	send(http.MethodPut, base+"manifests/multi", ocispec.MediaTypeImageIndex, index, http.StatusCreated)
	return l.origin + "/sample@" + digest.FromBytes(index).String()
}
