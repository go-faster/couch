//go:build integration

package e2e

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/internal/jobskube"
)

const couchNamespace = "couch-system"

func TestKindInstall(t *testing.T) {
	s := newKindScenario(t)
	lab := s.lab
	image := lab.pushFixture(t, lab.endpoint+"/sample:latest", "e2e-ok", lab.receivers)
	before := len(lab.registryLog(t))
	job := s.submitFixture(image)
	status := s.awaitStatus(job)
	require.Equal(t, jobs.Complete, status.Phase, "%+v", status)
	require.Equal(t, image.image, status.ResolvedImage)
	require.Len(t, status.Attempts, 1)
	require.Positive(t, status.Attempts[0].OriginBytes)
	require.Equal(t, status.Attempts[0].OriginBytes, s.traffic(before, "cold").bytes)
	require.NotNil(t, status.ChannelProbe)
	require.Len(t, status.ChannelProbe.Agents, len(lab.receivers))
	for _, agent := range status.ChannelProbe.Agents {
		require.True(t, agent.ProbeReceived, "%+v", agent)
	}
	require.Positive(t, countDelivery(status).MulticastBytes)
	require.Zero(t, countDelivery(status).FallbackBytes)
	for _, transfer := range status.Transfers {
		require.True(t, transfer.Encrypted)
	}
	for _, worker := range lab.receivers {
		s.requireLocalPod(worker, "cold-"+worker.node, status.ResolvedImage, "IfNotPresent", image)
	}

	// The journal retains the terminal job and its accounting across a rollout.
	record := s.journalRecord(job)
	require.Equal(t, jobs.Complete, record.Status.Phase)
	s.kubectl("rollout", "restart", "deployment/couch-coordinator")
	s.waitForRollout("deployment/couch-coordinator")
	recovered, err := s.status(t.Context(), job)
	require.NoError(t, err)
	require.Equal(t, record.Status, recovered)

	warm := s.awaitStatus(s.submitFixture(image))
	require.Equal(t, jobs.Complete, warm.Phase, "%+v", warm)
	require.Len(t, warm.Attempts, 1)
	require.Zero(t, warm.Attempts[0].OriginBytes)
	require.Zero(t, countDelivery(warm))

	s.verifyMixedInstall()
}

func newKindScenario(t *testing.T) *scenario {
	t.Helper()
	s := prepareKindScenario(t)
	s.installCouch()
	return s
}

func prepareKindScenario(t *testing.T) *scenario {
	t.Helper()
	lab := newLab(t, 2)
	// Use a registry address reachable by host-network pods and kubelet.
	ip := mustCommand(t, "docker", "inspect", lab.registry, "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}")
	require.NotNil(t, net.ParseIP(ip))
	lab.origin = net.JoinHostPort(ip, "5000")
	for i := range lab.receivers {
		lab.receivers[i].id = lab.receivers[i].node
	}
	s := newScenario(t, lab, "install")
	for _, worker := range lab.receivers {
		s.configureRegistry(worker)
	}
	return s
}

func (s *scenario) verifyMixedInstall() {
	s.t.Helper()
	// A new layer ensures both workers need content after the restart.
	lab := s.lab
	container := mustCommand(s.t, "docker", "create", lab.endpoint+"/sample:latest")
	cleanupCommand(s.t, "docker", "rm", "-f", container)
	mustCommand(s.t, "docker", "cp", filepath.Join(lab.dir, "payload"), container+":/mixed")
	tag := lab.endpoint + "/sample:mixed"
	mustCommand(s.t, "docker", "commit", "--change", `CMD ["/bin/sh", "-ec", "test -s /mixed && echo couch-mixed"]`, container, tag)
	cleanupCommand(s.t, "docker", "image", "rm", tag)
	image := lab.pushFixture(s.t, tag, "mixed", lab.receivers)

	s.blockMulticast()
	status := s.awaitStatus(s.submitFixture(image))
	require.Equal(s.t, jobs.Complete, status.Phase, "%+v", status)
	require.Equal(s.t, image.image, status.ResolvedImage)
	require.NotNil(s.t, status.ChannelProbe)
	require.Len(s.t, status.ChannelProbe.Agents, 2)
	require.True(s.t, status.ChannelProbe.Agents[0].ProbeReceived)
	require.False(s.t, status.ChannelProbe.Agents[1].ProbeReceived)
	require.Positive(s.t, countDelivery(status).MulticastBytes)
	require.Positive(s.t, countDelivery(status).FallbackBytes)
	for _, transfer := range status.Transfers {
		require.True(s.t, transfer.Encrypted)
	}
	for _, worker := range lab.receivers {
		s.requireLocalPod(worker, "mixed-"+worker.node, status.ResolvedImage, "IfNotPresent", image)
	}
}

func (s *scenario) kubectl(args ...string) {
	s.t.Helper()
	mustCommand(s.t, s.kubeCommand(args...)...)
}

func (s *scenario) kubeCommand(args ...string) []string {
	base := []string{"kubectl", "--kubeconfig", filepath.Join(s.lab.dir, "kubeconfig"), "-n", couchNamespace}
	return append(base, args...)
}

func (s *scenario) waitForRollout(workload string) {
	s.t.Helper()
	_, err := command(s.t.Context(), s.kubeCommand("rollout", "status", workload, "--timeout=35s")...)
	if err != nil {
		for _, args := range [][]string{
			{"get", "pods", "-o", "wide"},
			{"describe", "pods"},
			{"logs", "-l", "app.kubernetes.io/name=couch", "--prefix", "--tail=30"},
		} {
			out, logErr := command(s.t.Context(), s.kubeCommand(args...)...)
			s.t.Logf("%v: %s %v", args, out, logErr)
		}
	}
	require.NoError(s.t, err)
}

func (s *scenario) installCouch() {
	s.t.Helper()
	lab := s.lab
	s.kubectl("create", "namespace", couchNamespace)
	s.kubectl("label", "node", lab.sender, "couch.go-faster.org/coordinator=true")
	// On kind's private bridge, host-network pods can reach the API directly
	// even when the cluster Service IP is unavailable.
	s.kubectl("create", "configmap", "couch-config",
		"--from-literal=KUBERNETES_SERVICE_HOST="+lab.ip, "--from-literal=KUBERNETES_SERVICE_PORT=6443",
		"--from-literal=COORDINATOR="+lab.address, "--from-literal=INTERFACE=eth0",
		"--from-literal=REGISTRY_HOSTS="+lab.origin, "--from-literal=REGISTRY_HTTP_HOST="+lab.origin)
	s.installIdentities()
	s.kubectl("apply", "-k", s.installOverlay())
	s.waitForRollout("deployment/couch-coordinator")
	s.waitForRollout("daemonset/couch-agent")

	var err error
	lab.journal, err = jobskube.Open(filepath.Join(lab.dir, "kubeconfig"), couchNamespace, "couch-jobs")
	require.NoError(s.t, err)
}

func (s *scenario) installIdentities() {
	s.t.Helper()
	lab := s.lab
	// Regenerate the lab identities with the node names used by the DaemonSet.
	caKey := lab.issueCertificates(s.t)
	for _, name := range []string{"ca.pem", "operator.pem", "operator.key"} {
		lab.copyFile(s.t, lab.sender, name)
	}
	if s.certManager {
		s.installIssuer(caKey)
	} else {
		s.kubectl("create", "secret", "generic", "couch-coordinator-tls",
			"--from-file=tls.crt="+filepath.Join(lab.dir, "daemon.pem"),
			"--from-file=tls.key="+filepath.Join(lab.dir, "daemon.key"),
			"--from-file=ca.crt="+filepath.Join(lab.dir, "ca.pem"))
	}

	const dir = "/etc/couch/agent"
	for _, worker := range lab.receivers {
		mustNode(s.t, worker.node, "install", "-d", "-m", "0700", "-o", "65532", "-g", "65532", dir)
		for src, dest := range map[string]string{"ca.pem": "ca.crt", worker.id + ".pem": "tls.crt", worker.id + ".key": "tls.key"} {
			lab.copyFile(s.t, worker.node, src)
			mustNode(s.t, worker.node, "install", "-m", "0400", "-o", "65532", "-g", "65532", nodeDir+"/"+src, dir+"/"+dest)
		}
		s.kubectl("label", "node", worker.node, "couch.go-faster.org/agent=true")
	}
}

func (s *scenario) installOverlay() string {
	s.t.Helper()
	lab := s.lab
	ctx, cancel := context.WithTimeout(s.t.Context(), 3*time.Minute)
	defer cancel()
	// Keep the build context separate from the lab credentials.
	build := filepath.Join(lab.dir, "build")
	platform := filepath.Join(build, lab.platform)
	require.NoError(s.t, os.MkdirAll(platform, 0o700))
	require.NoError(s.t, os.Link(filepath.Join(lab.dir, "couch"), filepath.Join(platform, "couch")))
	lab.buildBinary(s.t, "couch-operator", platform)
	image := "ghcr.io/go-faster/couch:" + lab.name
	cmd := exec.CommandContext(ctx, "docker", "build", "--file", "../../release.Dockerfile",
		"--build-arg", "TARGETPLATFORM="+lab.platform, "--tag", image, build)
	_, err := result(cmd)
	require.NoError(s.t, err)
	cleanupCommand(s.t, "docker", "image", "rm", image)
	cmd = exec.CommandContext(ctx, "kind", "load", "docker-image", "--name", lab.name, image)
	cmd.Env = append(os.Environ(), "KIND_EXPERIMENTAL_DOCKER_NETWORK="+lab.name)
	_, err = result(cmd)
	require.NoError(s.t, err)

	overlay := filepath.Join(lab.dir, "install")
	require.NoError(s.t, os.CopyFS(filepath.Join(overlay, "kubernetes"), os.DirFS("../../deploy/kubernetes")))
	base := "kubernetes"
	if s.certManager {
		base = "kubernetes-cert-manager"
		require.NoError(s.t, os.CopyFS(filepath.Join(overlay, base), os.DirFS("../../deploy/kubernetes-cert-manager")))
	}
	config := fmt.Sprintf(`apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
- %s
images:
- name: ghcr.io/go-faster/couch
  newTag: %s
`, base, lab.name)
	if s.certManager {
		config += fmt.Sprintf(`patches:
  - target:
      kind: Certificate
      name: couch-coordinator
    patch: |-
      - op: add
        path: /spec/ipAddresses
        value: ["%s"]
`, lab.ip)
	}
	require.NoError(s.t, os.WriteFile(filepath.Join(overlay, "kustomization.yaml"), []byte(config), 0o600))
	return overlay
}
