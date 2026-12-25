//go:build integration

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
)

type sharedFixture struct {
	name     string
	image    string
	manifest ocispec.Manifest
	targets  []receiver
}

func (l *lab) sharedImages(t *testing.T) []sharedFixture {
	t.Helper()
	// The existing fixture contains Alpine and one reproducible payload
	// layer. Derive three images from that exact two-layer parent.
	base := l.endpoint + "/sample:latest"
	var images []sharedFixture
	for i, name := range []string{"a", "b", "c"} {
		container := mustCommand(t, "docker", "create", base)
		cleanupCommand(t, "docker", "rm", "-f", container)
		payload := filepath.Join(l.dir, "unique-"+name)
		require.NoError(t, os.WriteFile(payload, []byte(name), 0o600))
		mustCommand(t, "docker", "cp", payload, container+":/couch-unique")
		tag := l.endpoint + "/sample:" + name
		run := fmt.Sprintf(`CMD ["/bin/sh", "-ec", "test -s /couch-test-data && test $(cat /couch-unique) = %s && echo couch-%s"]`, name, name)
		mustCommand(t, "docker", "commit", "--change", run, container, tag)
		cleanupCommand(t, "docker", "image", "rm", tag)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		pushed, err := command(ctx, "docker", "push", "--platform", l.platform, tag)
		cancel()
		require.NoError(t, err)
		match := digestPattern.FindStringSubmatch(pushed)
		require.Len(t, match, 2)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+l.endpoint+"/v2/sample/manifests/"+match[1], http.NoBody)
		require.NoError(t, err)
		req.Header.Set("Accept", ocispec.MediaTypeImageManifest+", application/vnd.docker.distribution.manifest.v2+json")
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		var manifest ocispec.Manifest
		err = json.NewDecoder(resp.Body).Decode(&manifest)
		require.NoError(t, resp.Body.Close())
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Len(t, manifest.Layers, 3)
		targets := l.receivers[i : i+1]
		if i == 0 {
			targets = l.receivers[:2]
		}
		images = append(images, sharedFixture{
			name: name, image: l.origin + "/sample@" + match[1], manifest: manifest, targets: targets,
		})
	}
	for _, image := range images[1:] {
		require.Equal(t, images[0].manifest.Layers[:2], image.manifest.Layers[:2])
	}
	return images
}
