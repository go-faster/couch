//go:build integration

package e2e

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestHelmOperator(t *testing.T) {
	if os.Getenv("COUCH_E2E") != "1" {
		t.Skip("set COUCH_E2E=1 to run the disposable image delivery lab")
	}
	_, err := exec.LookPath("helm")
	require.NoError(t, err, "helm is required")
	s := newKindScenario(t)
	s.createOperatorSecret()
	s.installChart("install", s.lab.name)
	s.checkDashboard()
	s.checkOperatorPermissions("prewarm")
	s.verifyPrewarm()
	original := s.waitForPrewarm("example", "Complete")

	// Use a second local OCI build with a distinct version and image ID.
	next := s.lab.name + "-v2"
	image := "ghcr.io/go-faster/couch:" + next
	build := filepath.Join(s.lab.dir, "build")
	mustCommand(t, "docker", "build", "--file", "../../release.Dockerfile",
		"--build-arg", "TARGETPLATFORM="+s.lab.platform, "--label", "org.opencontainers.image.version="+next,
		"--tag", image, build)
	cleanupCommand(t, "docker", "image", "rm", image)
	cmd := exec.CommandContext(t.Context(), "kind", "load", "docker-image", "--name", s.lab.name, image)
	cmd.Env = append(os.Environ(), "KIND_EXPERIMENTAL_DOCKER_NETWORK="+s.lab.name)
	_, err = result(cmd)
	require.NoError(t, err)
	s.installChart("upgrade", next)
	s.checkDashboard()
	require.Equal(t, original, s.waitForPrewarm("example", "Complete"))
	s.requestPrewarm("after-upgrade", original.ResolvedImage)
	updated := s.waitForPrewarm("after-upgrade", "Complete")
	require.NotEqual(t, original.JobID, updated.JobID)
	require.Equal(t, original.ResolvedImage, updated.ResolvedImage)

	s.helm("uninstall", "prewarm", "--wait", "--timeout=90s")
	for _, resource := range []string{"deployment/prewarm", "serviceaccount/prewarm", "role/prewarm", "configmap/prewarm-dashboard",
		"rolebinding/prewarm", "clusterrole/couch-system-prewarm-nodes", "clusterrolebinding/couch-system-prewarm-nodes"} {
		require.Empty(t, mustCommand(t, s.kubeCommand("get", resource, "--ignore-not-found", "-o", "name")...))
	}
	s.kubectl("get", "crd/imageprewarms.couch.go-faster.org")
	s.kubectl("get", "secret/prewarm-tls")
	s.kubectl("get", "configmap/couch-jobs")
	require.Equal(t, original, s.waitForPrewarm("example", "Complete"))
}

func (s *scenario) helm(args ...string) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(s.t.Context(), 2*time.Minute)
	defer cancel()
	base := []string{"--kubeconfig", filepath.Join(s.lab.dir, "kubeconfig"), "--namespace", couchNamespace}
	_, err := result(exec.CommandContext(ctx, "helm", append(base, args...)...))
	require.NoError(s.t, err)
}

func (s *scenario) installChart(action, tag string) {
	s.t.Helper()
	s.helm(action, "prewarm", "../../deploy/helm/couch-operator", "--wait", "--timeout=90s",
		"--set-string", "image.tag="+tag, "--set-string", "image.pullPolicy=Never",
		"--set-string", "coordinator.url="+s.lab.address, "--set-string", "tls.secretName=prewarm-tls",
		"--set", "grafanaDashboard.enabled=true",
		"--set-string", "extraEnv[0].name=KUBERNETES_SERVICE_HOST", "--set-string", "extraEnv[0].value="+s.lab.ip,
		"--set-string", "extraEnv[1].name=KUBERNETES_SERVICE_PORT", "--set-string", "extraEnv[1].value=6443")
	s.waitForRollout("deployment/prewarm")
	actual := mustCommand(s.t, s.kubeCommand("get", "pod", "-l", "app.kubernetes.io/instance=prewarm",
		"-o", "jsonpath={.items[0].spec.containers[0].image}")...)
	require.Equal(s.t, "ghcr.io/go-faster/couch:"+tag, actual)
}

func (s *scenario) checkDashboard() {
	s.t.Helper()
	text := mustCommand(s.t, s.kubeCommand("get", "configmap/prewarm-dashboard", "-o", "json")...)
	var cm struct {
		Metadata struct {
			Labels map[string]string `json:"labels"`
		} `json:"metadata"`
		Data map[string]string `json:"data"`
	}
	require.NoError(s.t, json.Unmarshal([]byte(text), &cm))
	require.Equal(s.t, "1", cm.Metadata.Labels["grafana_dashboard"])
	expected, err := os.ReadFile("../../deploy/helm/couch-operator/dashboards/couch.json")
	require.NoError(s.t, err)
	require.JSONEq(s.t, string(expected), cm.Data["couch.json"])
}
