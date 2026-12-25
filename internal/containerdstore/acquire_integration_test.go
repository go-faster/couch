//go:build integration

package containerdstore

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/containerd/containerd/v2/core/leases"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	store, err := Open(startContainerd(t), "registry-test")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

func TestResolveRegistryGraph(t *testing.T) {
	store := testStore(t)
	server, manifest, config, layer, requests := testRepository(t, nil)
	host := server.Listener.Addr().String()
	registry := Registry{Hosts: []string{host}, HTTPHost: host, Password: "local-secret"}
	platform := ocispec.Platform{OS: "linux", Architecture: "amd64"}
	ctx, release, err := store.Lease(t.Context())
	require.NoError(t, err)
	defer func() { require.NoError(t, release()) }()
	name := host + "/sample:latest"
	image, err := store.ResolveRegistryImage(ctx, registry, name, platform, nil)
	require.NoError(t, err)
	g := image.Graph()
	require.Equal(t, name, g.Requested)
	require.Equal(t, host+"/sample@"+manifest.Digest.String(), g.Pinned)
	require.Equal(t, requests.root, g.Root)
	require.Equal(t, platform, g.Platform)
	require.Equal(t, &platform, g.Manifest.Platform)
	require.Equal(t, config, g.Config)
	require.Equal(t, []ocispec.Descriptor{layer}, g.Layers)
	require.Zero(t, requests.layerGets.Load())
	raw, err := json.Marshal(g)
	require.NoError(t, err)
	require.NotContains(t, string(raw), registry.Password)
	var saved ImageGraph
	require.NoError(t, json.Unmarshal(raw, &saved))
	require.Equal(t, g, saved)
	require.Error(t, store.RegisterImage(ctx, g.Pinned, g.Manifest))
	require.Error(t, image.FetchBlob(t.Context(), "scope", layer))
	require.Error(t, image.FetchBlob(ctx, "", layer))
	g.Layers[0].Digest = digest.FromString("unrelated")
	g.Manifest.Platform.Architecture = "arm64"
	require.Error(t, image.FetchBlob(ctx, "scope", g.Layers[0]))
	require.Equal(t, saved, image.Graph())
	forged := layer
	forged.Size++
	require.Error(t, image.FetchBlob(ctx, "scope", forged))
	forged = layer
	forged.MediaType = ocispec.MediaTypeImageLayer
	require.Error(t, image.FetchBlob(ctx, "scope", forged))
	require.Zero(t, requests.layerGets.Load())
	require.NoError(t, image.FetchBlob(ctx, "scope", saved.Layers[0]))
	require.NoError(t, store.RegisterImage(ctx, saved.Pinned, saved.Manifest))
	require.NoError(t, image.FetchBlob(ctx, "scope", layer))
	require.EqualValues(t, 1, requests.layerGets.Load())
	_, err = store.ResolveRegistryImage(ctx, registry, name, ocispec.Platform{OS: "linux", Architecture: "s390x"}, nil)
	require.ErrorContains(t, err, "no manifest")
}

func TestSharedRegistryLayer(t *testing.T) {
	for _, mode := range []string{"shared", "cancel first", "different scope"} {
		t.Run(mode, func(t *testing.T) {
			store := testStore(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			started := make(chan struct{}, 2)
			unblock := make(chan struct{})
			server, _, _, layer, requests := testRepository(t, func(_ http.ResponseWriter, r *http.Request, _, _ int64) bool {
				started <- struct{}{}
				select {
				case <-unblock:
					return false
				case <-r.Context().Done():
					return true
				}
			})
			defer cancel()
			host := server.Listener.Addr().String()
			registry := Registry{Hosts: []string{host}, HTTPHost: host}
			platform := ocispec.Platform{OS: "linux", Architecture: "amd64"}
			var counted atomic.Uint64
			count := func(n uint64) { counted.Add(n) }
			firstCtx, firstRelease, err := store.Lease(ctx)
			require.NoError(t, err)
			secondCtx, secondRelease, err := store.Lease(ctx)
			require.NoError(t, err)
			defer func() { require.NoError(t, secondRelease()) }()
			first, err := store.ResolveRegistryImage(firstCtx, registry, host+"/sample:latest", platform, count)
			require.NoError(t, err)
			second, err := store.ResolveRegistryImage(secondCtx, registry, host+"/sample:other", platform, count)
			require.NoError(t, err)
			require.Equal(t, second.Graph().Manifest.Digest, second.Graph().Root.Digest)
			require.NotEqual(t, first.Graph().Manifest.Digest, second.Graph().Manifest.Digest)
			require.Zero(t, requests.layerGets.Load())
			firstCtx, stopFirst := context.WithCancel(firstCtx)
			defer stopFirst()
			firstResult, secondResult := make(chan error, 1), make(chan error, 1)
			go func() { firstResult <- first.FetchBlob(firstCtx, "scope", layer) }()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("first layer request did not reach registry")
			}
			scope := "scope"
			if mode == "different scope" {
				scope = "other"
			}
			go func() { secondResult <- second.FetchBlob(secondCtx, scope, layer) }()
			require.Eventually(t, func() bool {
				store.mu.Lock()
				defer store.mu.Unlock()
				var waiters int
				for _, f := range store.flights {
					waiters += f.waiters
				}
				return waiters == 2
			}, time.Second, time.Millisecond)
			wantGets := int64(1)
			if mode == "different scope" {
				select {
				case <-started:
					wantGets++
				case <-ctx.Done():
					t.Fatal("second scope joined the first acquisition")
				}
			}
			if mode == "cancel first" {
				stopFirst()
				require.ErrorIs(t, <-firstResult, context.Canceled)
				require.NoError(t, firstRelease())
			}
			close(unblock)
			require.NoError(t, <-secondResult)
			if mode != "cancel first" {
				require.NoError(t, <-firstResult)
				require.NoError(t, firstRelease())
			}
			require.Equal(t, wantGets, requests.layerGets.Load())
			require.Equal(t, requests.bytes.Load(), counted.Load())
			lease, ok := leases.FromContext(secondCtx)
			require.True(t, ok)
			resources, err := store.leases.ListResources(namespaces.WithNamespace(ctx, store.namespace), leases.Lease{ID: lease})
			require.NoError(t, err)
			require.Contains(t, resources, leases.Resource{Type: "content", ID: layer.Digest.String()})
			require.NoError(t, store.RegisterImage(secondCtx, second.Graph().Pinned, second.Graph().Manifest))
		})
	}
}

func TestRegistryLayerRetry(t *testing.T) {
	store := testStore(t)
	server, _, _, layer, requests := testRepository(t, func(w http.ResponseWriter, _ *http.Request, n, layerSize int64) bool {
		if n != 1 {
			return false
		}
		_, _ = w.Write([]byte(strings.Repeat("x", int(layerSize))))
		return true
	})
	host := server.Listener.Addr().String()
	ctx, release, err := store.Lease(t.Context())
	require.NoError(t, err)
	defer func() { require.NoError(t, release()) }()
	image, err := store.ResolveRegistryImage(ctx, Registry{Hosts: []string{host}, HTTPHost: host}, host+"/sample:latest",
		ocispec.Platform{OS: "linux", Architecture: "amd64"}, nil)
	require.NoError(t, err)
	require.Error(t, image.FetchBlob(ctx, "scope", layer))
	present, err := store.has(ctx, layer.Digest, layer.Size)
	require.NoError(t, err)
	require.False(t, present)
	require.NoError(t, image.FetchBlob(ctx, "scope", layer))
	require.EqualValues(t, 2, requests.layerGets.Load())
}
