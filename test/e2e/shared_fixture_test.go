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
	"golang.org/x/sync/errgroup"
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
		targets := l.receivers[i : i+1]
		if i == 0 {
			targets = l.receivers[:2]
		}
		image := l.pushFixture(t, tag, name, targets)
		require.Len(t, image.manifest.Layers, 3)
		images = append(images, image)
	}
	for _, image := range images[1:] {
		require.Equal(t, images[0].manifest.Layers[:2], image.manifest.Layers[:2])
	}
	return images
}

func (l *lab) pushFixture(t *testing.T, tag, name string, targets []receiver) sharedFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	pushed, err := command(ctx, "docker", "push", "--platform", l.platform, tag)
	require.NoError(t, err)
	match := digestPattern.FindStringSubmatch(pushed)
	require.Len(t, match, 2)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+l.endpoint+"/v2/sample/manifests/"+match[1], http.NoBody)
	require.NoError(t, err)
	req.Header.Set("Accept", ocispec.MediaTypeImageManifest+", application/vnd.docker.distribution.manifest.v2+json")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var manifest ocispec.Manifest
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&manifest))
	return sharedFixture{name: name, image: l.origin + "/sample@" + match[1], manifest: manifest, targets: targets}
}

func (l *lab) unrelatedImage(t *testing.T) sharedFixture {
	t.Helper()
	container := mustCommand(t, "docker", "create", envDefault("COUCH_E2E_FIXTURE_IMAGE", "alpine:3.22"))
	cleanupCommand(t, "docker", "rm", "-f", container)
	rootfs := filepath.Join(l.dir, "unrelated.tar")
	mustCommand(t, "docker", "export", "-o", rootfs, container)
	tag := l.endpoint + "/sample:d"
	mustCommand(t, "docker", "import", "--platform", l.platform, "--change", `CMD ["/bin/sh", "-ec", "echo couch-d"]`, rootfs, tag)
	cleanupCommand(t, "docker", "image", "rm", tag)
	image := l.pushFixture(t, tag, "d", l.receivers[2:3])
	require.Len(t, image.manifest.Layers, 1)
	return image
}

func (s *scenario) submitFixture(image sharedFixture) string {
	s.t.Helper()
	var ids []string
	for _, receiver := range image.targets {
		ids = append(ids, receiver.id)
	}
	return s.submitImage(image.image, ids, true)
}

// Each cold store pulls one image. This baseline measures savings across
// the three source requests, independently of receiver fanout.
func independentPulls(t *testing.T, lab *lab, images []sharedFixture) uint64 {
	t.Helper()
	s := newScenario(t, lab, "independent")
	s.startContainerd(false)
	before := lab.registryReads(t)
	start := time.Now()
	group, ctx := errgroup.WithContext(t.Context())
	for i, image := range images {
		node := lab.receivers[i].node
		group.Go(func() error {
			_, err := s.ctr(ctx, node, "images", "pull", "--local", "--plain-http",
				"--snapshotter", "native", "--platform", lab.platform, image.image)
			if err != nil {
				return err
			}
			out, err := s.ctr(ctx, node, "run", "--rm", "--snapshotter", "native", image.image, "couch-"+image.name)
			if err != nil {
				return err
			}
			if out != "couch-"+image.name {
				return fmt.Errorf("unexpected output %q on %s", out, node)
			}
			t.Logf("%s independently runnable after %s", image.name, time.Since(start))
			return nil
		})
	}
	require.NoError(t, group.Wait())
	after := lab.registryReads(t)
	var bytes uint64
	var gets int
	for digest, read := range after {
		bytes += read.Bytes - before[digest].Bytes
		gets += read.Gets - before[digest].Gets
	}
	require.Equal(t, 15, gets)
	for _, layer := range images[0].manifest.Layers[:2] {
		key := layer.Digest.String()
		require.Equal(t, 3, after[key].Gets-before[key].Gets)
	}
	t.Logf("independent registry GETs=%d bytes=%d", gets, bytes)
	return bytes
}
