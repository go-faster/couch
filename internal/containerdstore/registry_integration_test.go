//go:build integration

package containerdstore

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/specs-go"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
)

func TestRegistryImage(t *testing.T) {
	socket := startContainerd(t)
	store, err := Open(socket, "registry-test")
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	server, manifest, config, layer, requests := testRepository(t, nil)
	host := server.Listener.Addr().String()
	registry := Registry{Hosts: []string{host}, HTTPHost: host}
	platform := ocispec.Platform{OS: "linux", Architecture: "amd64"}
	ctx, release, err := store.Lease(t.Context())
	require.NoError(t, err)
	defer func() { _ = release() }()
	var read uint64
	count := func(n uint64) { read += n }
	stop := errors.New("journal unavailable")
	registry.OnResolve = func(name string) error {
		require.Equal(t, host+"/sample@"+manifest.Digest.String(), name)
		return stop
	}
	_, _, err = store.FetchImage(ctx, registry, host+"/sample:latest", platform, count)
	require.ErrorIs(t, err, stop)
	require.Zero(t, requests.layerGets.Load())
	registry.OnResolve = nil
	name, blobs, err := store.FetchImage(ctx, registry, host+"/sample:latest", platform, count)
	require.NoError(t, err)
	require.Equal(t, host+"/sample@"+manifest.Digest.String(), name)
	require.Len(t, blobs, 3)
	require.Equal(t, &platform, blobs[2].Platform)
	blobs[2].Platform = nil
	require.Equal(t, []ocispec.Descriptor{config, layer, manifest}, blobs)
	require.EqualValues(t, 1, requests.layerGets.Load())
	coldBytes := requests.bytes.Load()
	require.Positive(t, coldBytes)
	require.Equal(t, coldBytes, read)

	require.NoError(t, release())
	ctx, release, err = store.Lease(t.Context())
	require.NoError(t, err)
	resolved, err := store.ResolveImage(ctx, name, platform)
	require.NoError(t, err)
	require.Equal(t, blobs, resolved)

	_, repeated, err := store.FetchImage(ctx, registry, name, platform, count)
	require.NoError(t, err)
	require.Equal(t, blobs, repeated)
	require.EqualValues(t, 1, requests.layerGets.Load())
	require.Equal(t, coldBytes, read)

	_, _, err = store.FetchImage(ctx, Registry{}, host+"/sample:latest", platform, count)
	require.ErrorContains(t, err, "is not configured")
}

func startContainerd(t *testing.T) string {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("requires a Linux containerd process")
	}
	executable, err := exec.LookPath("containerd")
	if err != nil {
		t.Skip("containerd is required for the registry integration test")
	}
	// containerd also creates a .ttrpc socket. Long subtest names can
	// exceed the Unix socket path limit when included in t.TempDir.
	dir, err := os.MkdirTemp("", "couch-ctr-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	socket := filepath.Join(dir, "ctr.sock")
	config := filepath.Join(dir, "config.toml")
	require.NoError(t, os.WriteFile(config, []byte(`version = 3
disabled_plugins = [
  "io.containerd.internal.v1.opt",
  "io.containerd.cri.v1.images",
  "io.containerd.cri.v1.runtime",
  "io.containerd.grpc.v1.cri",
  "io.containerd.monitor.task.v1.cgroups",
  "io.containerd.monitor.container.v1.restart",
]
`), 0o600))
	log, err := os.Create(filepath.Join(dir, "containerd.log"))
	require.NoError(t, err)
	t.Cleanup(func() {
		if t.Failed() {
			data, _ := os.ReadFile(log.Name())
			t.Log(string(data))
		}
		_ = log.Close()
	})
	cmd := exec.CommandContext(t.Context(), executable, "--config", config, "--address", socket,
		"--root", filepath.Join(dir, "root"), "--state", filepath.Join(dir, "state"))
	cmd.Stdout, cmd.Stderr = log, log
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	require.Eventually(t, func() bool {
		conn, err := net.DialTimeout("unix", socket, time.Second)
		if err != nil {
			return false
		}
		_ = conn.Close()
		return true
	}, 10*time.Second, 20*time.Millisecond)
	return socket
}

type fixtureBlob struct {
	desc ocispec.Descriptor
	data []byte
}

type registryRequests struct {
	layerGets atomic.Int64
	bytes     atomic.Uint64
	root      ocispec.Descriptor
}

func testRepository(t *testing.T, onLayer func(http.ResponseWriter, *http.Request, int64, int64) bool) (server *httptest.Server, manifest, config, layer ocispec.Descriptor, requests *registryRequests) {
	t.Helper()
	content := make(map[string]fixtureBlob)
	add := func(mediaType string, data []byte) ocispec.Descriptor {
		d := ocispec.Descriptor{MediaType: mediaType, Size: int64(len(data)), Digest: digest.FromBytes(data)}
		content[d.Digest.String()] = fixtureBlob{desc: d, data: data}
		return d
	}
	encode := func(value any) []byte {
		data, err := json.Marshal(value)
		require.NoError(t, err)
		return data
	}
	version := specs.Versioned{SchemaVersion: 2}
	makeManifest := func(arch string) (ocispec.Descriptor, ocispec.Descriptor, ocispec.Descriptor) {
		p := ocispec.Platform{OS: "linux", Architecture: arch}
		raw := []byte("layer-" + arch)
		var compressed bytes.Buffer
		gz := gzip.NewWriter(&compressed)
		_, err := gz.Write(raw)
		require.NoError(t, err)
		require.NoError(t, gz.Close())
		layer := add(ocispec.MediaTypeImageLayerGzip, compressed.Bytes())
		cfg := add(ocispec.MediaTypeImageConfig, encode(ocispec.Image{
			Platform: p, RootFS: ocispec.RootFS{Type: "layers", DiffIDs: []digest.Digest{digest.FromBytes(raw)}},
		}))
		manifest := add(ocispec.MediaTypeImageManifest, encode(ocispec.Manifest{
			Versioned: version, MediaType: ocispec.MediaTypeImageManifest, Config: cfg, Layers: []ocispec.Descriptor{layer},
		}))
		manifest.Platform = &p
		return manifest, cfg, layer
	}
	amd64, config, layer := makeManifest("amd64")
	arm64, _, armLayer := makeManifest("arm64")
	index := add(ocispec.MediaTypeImageIndex, encode(ocispec.Index{
		Versioned: version, MediaType: ocispec.MediaTypeImageIndex, Manifests: []ocispec.Descriptor{arm64, amd64},
	}))
	content["latest"] = content[index.Digest.String()]
	other := add(ocispec.MediaTypeImageManifest, encode(ocispec.Manifest{
		Versioned: version, MediaType: ocispec.MediaTypeImageManifest, Config: config,
		Layers: []ocispec.Descriptor{layer}, Annotations: map[string]string{"version": "other"},
	}))
	content["other"] = content[other.Digest.String()]
	requests = &registryRequests{root: index}
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := path.Base(r.URL.Path)
		object, ok := content[key]
		if !ok || key == armLayer.Digest.String() {
			http.NotFound(w, r)
			return
		}
		if r.Method == http.MethodGet && key == layer.Digest.String() {
			n := requests.layerGets.Add(1)
			if onLayer != nil && onLayer(w, r, n, object.desc.Size) {
				return
			}
		}
		w.Header().Set("Content-Type", object.desc.MediaType)
		w.Header().Set("Content-Length", fmt.Sprint(object.desc.Size))
		w.Header().Set("Docker-Content-Digest", object.desc.Digest.String())
		if r.Method == http.MethodGet {
			requests.bytes.Add(uint64(len(object.data)))
			_, _ = io.Copy(w, bytes.NewReader(object.data))
		}
	}))
	t.Cleanup(server.Close)
	amd64.Platform = nil
	return server, amd64, config, layer, requests
}
