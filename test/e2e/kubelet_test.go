//go:build integration

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/jobs"
)

const criSocket = "/run/containerd/containerd.sock"

func TestKubeletImageDelivery(t *testing.T) {
	lab := newLab(t, 3)
	images := lab.sharedImages(t)
	s := newScenario(t, lab, "kubelet")
	s.startStores(lab.sender)
	for _, worker := range lab.receivers {
		s.configureRegistry(worker)
	}
	worker := lab.receivers[0]
	s.startAgent(worker, criSocket, "k8s.io")
	s.startDaemon("daemon", "4s", "24", "60s", false)

	a := images[0]
	s.prewarm(worker, a.image, a)
	s.checkGC(worker, a)
	s.requireLocalPod(worker, "pinned", a.image, "IfNotPresent", a)
	s.requireLocalPod(worker, "never", a.image, "Never", a)
	always := s.podRequests(worker, "always", a.image, "Always", a)
	require.Positive(t, always.requests)
	require.Zero(t, always.layerBytes(a))

	// A tag is a separate CRI reference even when its manifest is present.
	tag := lab.origin + "/sample:a"
	missing := s.podRequests(worker, "tag-miss", tag, "IfNotPresent", a)
	require.Positive(t, missing.requests)
	require.Zero(t, missing.layerBytes(a))

	// Replace the registry tag, then prewarm the new platform manifest.
	// The CRI tag still points at the previous image until a pull refreshes it.
	b := images[1]
	s.moveTag("b", "a")
	warm := s.prewarm(worker, tag, b)
	require.Zero(t, warm.bytesFor(b.manifest.Layers[0].Digest.String()))
	require.Zero(t, warm.bytesFor(b.manifest.Layers[1].Digest.String()))
	require.EqualValues(t, b.manifest.Layers[2].Size, warm.bytesFor(b.manifest.Layers[2].Digest.String()))
	s.requireLocalPod(worker, "old-tag", tag, "IfNotPresent", a)
	s.requireLocalPod(worker, "new-manifest", b.image, "IfNotPresent", b)
	refresh := s.podRequests(worker, "refresh-tag", tag, "Always", b)
	require.Positive(t, refresh.requests)
	require.Zero(t, refresh.layerBytes(b))
	s.requireLocalPod(worker, "new-tag", tag, "IfNotPresent", b)

	index := lab.publishIndex(t, a)
	indexWarm := s.prewarm(worker, index, a)
	require.Zero(t, indexWarm.layerBytes(a))
	s.requireLocalPod(worker, "selected", a.image, "IfNotPresent", a)
	indexPull := s.podRequests(worker, "index", index, "IfNotPresent", a)
	require.Positive(t, indexPull.requests)
	require.Zero(t, indexPull.layerBytes(a))

	c := images[2]
	cold := s.podRequests(lab.receivers[1], "cold", c.image, "IfNotPresent", c)
	require.Positive(t, cold.requests)
	for _, layer := range c.manifest.Layers {
		require.EqualValues(t, layer.Size, cold.bytesFor(layer.Digest.String()))
	}
	s.requireLocalPod(lab.receivers[1], "cold-repeat", c.image, "IfNotPresent", c)
}

func (s *scenario) prewarm(worker receiver, ref string, expected sharedFixture) registryTraffic {
	s.t.Helper()
	before := len(s.lab.registryLog(s.t))
	status := s.awaitStatus(s.submitImage(ref, []string{worker.id}, true))
	require.Equal(s.t, jobs.Complete, status.Phase, "%+v", status)
	require.Equal(s.t, expected.image, status.ResolvedImage)
	traffic := s.traffic(before, "prewarm "+ref)
	require.Equal(s.t, status.Attempts[0].OriginBytes, traffic.bytes)
	s.waitForCRI(worker, expected)
	return traffic
}

func (s *scenario) moveTag(from, to string) {
	s.t.Helper()
	prefix := s.lab.endpoint + "/sample:"
	mustCommand(s.t, "docker", "tag", prefix+from, prefix+to)
	mustCommand(s.t, "docker", "push", "--platform", s.lab.platform, prefix+to)
}

func (s *scenario) configureRegistry(worker receiver) {
	s.t.Helper()
	dir := "/etc/containerd/certs.d/" + s.lab.origin
	mustNode(s.t, worker.node, "mkdir", "-p", dir)
	hosts := fmt.Sprintf("server = \"http://%s\"\n", s.lab.origin)
	mustNode(s.t, worker.node, "sh", "-ec", `printf '%s' "$1" > "$2/hosts.toml"`, "hosts", hosts, dir)
}

type registryTraffic struct {
	requests  int
	bytes     uint64
	downloads map[string]uint64
}

func (r registryTraffic) bytesFor(digest string) uint64 {
	return r.downloads[digest]
}

func (r registryTraffic) layerBytes(image sharedFixture) uint64 {
	var bytes uint64
	for _, layer := range image.manifest.Layers {
		bytes += r.bytesFor(layer.Digest.String())
	}
	return bytes
}

func (s *scenario) traffic(before int, stage string) registryTraffic {
	s.t.Helper()
	entries := s.lab.registryLog(s.t)
	require.GreaterOrEqual(s.t, len(entries), before)
	r := registryTraffic{downloads: make(map[string]uint64)}
	var gets, heads int
	for _, entry := range entries[before:] {
		r.requests++
		switch entry.Method {
		case http.MethodHead:
			heads++
		case http.MethodGet:
			gets++
			if entry.Status == 200 || entry.Status == 206 {
				path, _, _ := strings.Cut(entry.URI, "?")
				key := path[strings.LastIndexByte(path, '/')+1:]
				r.bytes += entry.Written
				r.downloads[key] += entry.Written
			}
		}
	}
	s.t.Logf("%s registry requests=%d HEADs=%d GETs=%d bytes=%d", stage, r.requests, heads, gets, r.bytes)
	return r
}

func (s *scenario) podRequests(worker receiver, name, reference, policy string, image sharedFixture) registryTraffic {
	s.t.Helper()
	before := len(s.lab.registryLog(s.t))
	s.runPod(worker, name, reference, policy, image)
	return s.traffic(before, name)
}

func (s *scenario) requireLocalPod(worker receiver, name, reference, policy string, image sharedFixture) {
	s.t.Helper()
	traffic := s.podRequests(worker, name, reference, policy, image)
	require.Zero(s.t, traffic.requests)
	require.Zero(s.t, traffic.bytes)
}

func (s *scenario) waitForCRI(worker receiver, image sharedFixture) {
	s.t.Helper()
	s.requireCRIReference(worker, image.image, image)
}

func (s *scenario) requireCRIReference(worker receiver, ref string, image sharedFixture) {
	s.t.Helper()
	waitFor(s.t, 15*time.Second, "CRI visibility of "+ref, func(ctx context.Context) (bool, error) {
		text, err := nodeCommand(ctx, worker.node, "crictl", "inspecti", ref)
		if err != nil {
			return false, err
		}
		var info struct {
			Status struct {
				ID          string   `json:"id"`
				RepoDigests []string `json:"repoDigests"`
			} `json:"status"`
		}
		if err := json.Unmarshal([]byte(text), &info); err != nil {
			return false, err
		}
		require.Equal(s.t, image.manifest.Config.Digest.String(), info.Status.ID)
		if strings.Contains(ref, "@sha256:") {
			require.Contains(s.t, info.Status.RepoDigests, ref)
		}
		return true, nil
	})
}

func (s *scenario) checkGC(worker receiver, image sharedFixture) {
	s.t.Helper()
	// Removing a temporary alias with --sync triggers a synchronous GC.
	alias := s.lab.origin + "/sample:gc-check"
	mustNode(s.t, worker.node, "ctr", "-n", "k8s.io", "images", "tag", image.image, alias)
	mustNode(s.t, worker.node, "ctr", "-n", "k8s.io", "images", "rm", "--sync", alias)
	for _, layer := range image.manifest.Layers {
		list := mustNode(s.t, worker.node, "ctr", "-n", "k8s.io", "content", "ls", "digest=="+layer.Digest.String())
		require.Contains(s.t, list, layer.Digest.String())
	}
	s.waitForCRI(worker, image)
}

func (s *scenario) runPod(worker receiver, name, reference, policy string, image sharedFixture) {
	s.t.Helper()
	kubeconfig := filepath.Join(s.lab.dir, "kubeconfig")
	pod := fmt.Sprintf(`apiVersion: v1
kind: Pod
metadata:
  name: %s
spec:
  nodeName: %s
  restartPolicy: Never
  containers:
  - name: workload
    image: %s
    imagePullPolicy: %s
`, name, worker.node, reference, policy)
	path := filepath.Join(s.lab.dir, name+".yaml")
	require.NoError(s.t, os.WriteFile(path, []byte(pod), 0o600))
	mustCommand(s.t, "kubectl", "--kubeconfig", kubeconfig, "create", "-f", path)
	cleanupCommand(s.t, "kubectl", "--kubeconfig", kubeconfig, "delete", "pod", name, "--wait=false")
	var snapshot struct {
		Status struct {
			Phase      string `json:"phase"`
			Containers []struct {
				ImageID string `json:"imageID"`
			} `json:"containerStatuses"`
		} `json:"status"`
	}
	waitFor(s.t, 45*time.Second, "pod "+name, func(ctx context.Context) (bool, error) {
		text, err := command(ctx, "kubectl", "--kubeconfig", kubeconfig, "get", "pod", name, "-o", "json")
		if err != nil {
			return false, err
		}
		if err := json.Unmarshal([]byte(text), &snapshot); err != nil {
			return false, err
		}
		if snapshot.Status.Phase == "Failed" {
			s.t.Fatalf("pod %s failed: %s", name, text)
		}
		return snapshot.Status.Phase == "Succeeded", nil
	})
	require.Len(s.t, snapshot.Status.Containers, 1)
	id := snapshot.Status.Containers[0].ImageID
	s.t.Logf("pod %s image=%s imageID=%s", name, reference, id)
	// CRI can return any repo digest for the same config, including the
	// selected manifest or its index. Check the actual config below.
	matchesIndex := strings.Contains(reference, "@sha256:") && strings.HasSuffix(id, reference)
	require.True(s.t, matchesIndex || strings.HasSuffix(id, image.image) ||
		strings.HasSuffix(id, image.manifest.Config.Digest.String()), "unexpected image ID %s", id)
	s.requireCRIReference(worker, reference, image)
	require.Equal(s.t, "couch-"+image.name, mustCommand(s.t, "kubectl", "--kubeconfig", kubeconfig, "logs", name))
}
