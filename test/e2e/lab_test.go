//go:build integration

package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	randv2 "math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/jobskube"
)

const (
	nodeDir     = "/var/lib/couch-e2e"
	couchBinary = nodeDir + "/couch"
	group       = "239.255.42.99"
	port        = "5000"
	journalName = "couch-e2e"
)

const containerdConfig = `version = 3
disabled_plugins = [
  "io.containerd.internal.v1.opt",
  "io.containerd.cri.v1.images",
  "io.containerd.cri.v1.runtime",
  "io.containerd.grpc.v1.cri",
  "io.containerd.monitor.task.v1.cgroups",
  "io.containerd.monitor.container.v1.restart",
]
`

type receiver struct {
	id   string
	node string
}

type lab struct {
	dir       string
	name      string
	sender    string
	ip        string
	receivers []receiver
	registry  string
	endpoint  string
	origin    string
	address   string
	image     string
	platform  string
	journal   *jobskube.Journal
}

func newLab(t *testing.T, receivers int) *lab {
	t.Helper()
	if os.Getenv("COUCH_E2E") != "1" {
		t.Skip("set COUCH_E2E=1 to run the disposable image delivery lab")
	}
	if runtime.GOOS != "linux" {
		t.Skip("the image delivery lab requires Linux")
	}
	for _, tool := range []string{"go", "docker", "kind", "kubectl"} {
		_, err := exec.LookPath(tool)
		require.NoError(t, err, "%s is required", tool)
	}

	dir, err := os.MkdirTemp(os.Getenv("COUCH_E2E_TMPDIR"), "couch-e2e-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	t.Cleanup(func() { logFailure(t, dir) })
	name := "couch-e2e-" + strings.ToLower(rand.Text()[:8])
	l := &lab{dir: dir, name: name, sender: name + "-control-plane", registry: name + "-registry"}
	l.origin = l.registry + ":5000"
	for i := 1; i <= receivers; i++ {
		node := name + "-worker"
		if i > 1 {
			node = fmt.Sprintf("%s%d", node, i)
		}
		l.receivers = append(l.receivers, receiver{id: fmt.Sprintf("receiver-%02d", i), node: node})
	}

	mustCommand(t, "docker", "network", "create", name)
	cleanupCommand(t, "docker", "network", "rm", name)
	registryEndpoint := l.startRegistry(t)
	l.endpoint = registryEndpoint
	l.startCluster(t)
	l.image, l.platform = l.publishImage(t, registryEndpoint)
	l.install(t)
	return l
}

func (l *lab) startRegistry(t *testing.T) string {
	t.Helper()
	for attempt := 1; attempt <= 3; attempt++ {
		socket, err := net.Listen("tcp4", "127.0.0.1:0")
		require.NoError(t, err)
		endpoint := socket.Addr().String()
		require.NoError(t, socket.Close())
		container := mustCommand(t, "docker", "create", "--name", l.registry, "--network", l.name,
			"--env", "REGISTRY_LOG_FORMATTER=json", "--publish", endpoint+":5000", "registry:2")
		_, err = command(t.Context(), "docker", "start", container)
		if err == nil {
			cleanupCommand(t, "docker", "rm", "-f", container)
			return endpoint
		}
		mustCommand(t, "docker", "rm", "-f", container)
		if attempt == 3 || !strings.Contains(err.Error(), "address already in use") {
			require.NoError(t, err)
		}
	}
	t.Fatal("registry port allocation retry exhausted")
	return ""
}

func (l *lab) startCluster(t *testing.T) {
	t.Helper()
	config := "kind: Cluster\napiVersion: kind.x-k8s.io/v1alpha4\nnodes:\n- role: control-plane\n"
	config += strings.Repeat("- role: worker\n", len(l.receivers))
	configPath := filepath.Join(l.dir, "kind.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(config), 0o600))
	kubeconfig := filepath.Join(l.dir, "kubeconfig")
	env := append(os.Environ(), "KIND_EXPERIMENTAL_DOCKER_NETWORK="+l.name)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, "kind", "delete", "cluster", "--name", l.name, "--kubeconfig", kubeconfig)
		cmd.Env = env
		_, err := result(cmd)
		require.NoError(t, err)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "kind", "create", "cluster", "--name", l.name, "--config", configPath,
		"--image", envDefault("COUCH_E2E_NODE_IMAGE", "kindest/node:v1.35.0"), "--kubeconfig", kubeconfig, "--wait", "180s")
	cmd.Env = env
	_, err := result(cmd)
	require.NoError(t, err)

	l.ip = mustCommand(t, "docker", "inspect", l.sender, "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}")
	require.NotNil(t, net.ParseIP(l.ip))
	l.address = "https://" + net.JoinHostPort(l.ip, "8443")
	mustCommand(t, "kubectl", "--kubeconfig", kubeconfig, "create", "configmap", journalName)
	l.journal, err = jobskube.Open(kubeconfig, "default", journalName)
	require.NoError(t, err)
}

var digestPattern = regexp.MustCompile(`digest: (sha256:[a-f0-9]{64})`)

func (l *lab) publishImage(t *testing.T, endpoint string) (reference, platform string) {
	t.Helper()
	base := envDefault("COUCH_E2E_FIXTURE_IMAGE", "alpine:3.22")
	if _, err := command(t.Context(), "docker", "image", "inspect", base); err != nil {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		_, err := command(ctx, "docker", "pull", base)
		require.NoError(t, err)
	}
	arch := mustCommand(t, "docker", "image", "inspect", base, "--format", "{{.Architecture}}")
	require.Equal(t, runtime.GOARCH, arch, "the image and native Docker lab must have the same architecture")
	platform = "linux/" + arch
	tag := endpoint + "/sample:latest"
	payload := filepath.Join(l.dir, "payload")
	data := make([]byte, 8<<20)
	// Use a reproducible incompressible layer and the same digest in both modes.
	seed := [32]byte{15}
	rnd := randv2.NewChaCha8(seed)
	_, err := rnd.Read(data)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(payload, data, 0o600))

	fixture := mustCommand(t, "docker", "create", base)
	cleanupCommand(t, "docker", "rm", "-f", fixture)
	mustCommand(t, "docker", "cp", payload, fixture+":/couch-test-data")
	run := `CMD ["/bin/sh", "-ec", "test -s /couch-test-data && echo couch-e2e-ok"]`
	mustCommand(t, "docker", "commit", "--change", run, fixture, tag)
	cleanupCommand(t, "docker", "image", "rm", tag)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	pushed, err := command(ctx, "docker", "push", "--platform", platform, tag)
	require.NoError(t, err)
	match := digestPattern.FindStringSubmatch(pushed)
	require.Len(t, match, 2, "registry push did not return a digest: %s", pushed)
	return l.origin + "/sample@" + match[1], platform
}

func (l *lab) install(t *testing.T) {
	t.Helper()
	l.issueCertificates(t)
	l.buildBinary(t, "couch", l.dir)
	require.NoError(t, os.WriteFile(filepath.Join(l.dir, "containerd.toml"), []byte(containerdConfig), 0o600))

	l.installNode(t, l.sender, "daemon", "operator")
	for _, r := range l.receivers {
		l.installNode(t, r.node, r.id)
	}
}

func (l *lab) buildBinary(t *testing.T, name, dir string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "build", "-o", filepath.Join(dir, name), "./cmd/"+name)
	cmd.Dir = "../.."
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOTMPDIR="+l.dir)
	_, err := result(cmd)
	require.NoError(t, err)
}

func (l *lab) installNode(t *testing.T, node string, identities ...string) {
	t.Helper()
	mustNode(t, node, "mkdir", "-p", nodeDir)
	files := []string{"couch", "ca.pem", "containerd.toml"}
	for _, name := range identities {
		files = append(files, name+".pem", name+".key")
	}
	for _, name := range files {
		l.copyFile(t, node, name)
	}
	mustNode(t, node, "chmod", "0700", couchBinary)
}

func (l *lab) copyFile(t *testing.T, node, name string) {
	t.Helper()
	input, err := os.Open(filepath.Join(l.dir, name))
	require.NoError(t, err)
	defer func() { _ = input.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "exec", "-i", node, "sh", "-ec",
		`umask 077; cat > "$1"`, "couch-e2e", nodeDir+"/"+name)
	cmd.Stdin = input
	_, err = result(cmd)
	require.NoError(t, err)
}

func (l *lab) registryBytes(t *testing.T) uint64 {
	var count uint64
	for _, report := range l.registryReads(t) {
		count += report.Bytes
	}
	return count
}

type registryRead struct {
	Gets  int    `json:"gets"`
	Bytes uint64 `json:"bytes"`
}

type registryEntry struct {
	Method  string `json:"http.request.method"`
	URI     string `json:"http.request.uri"`
	Status  int    `json:"http.response.status"`
	Written uint64 `json:"http.response.written"`
}

func (l *lab) registryLog(t *testing.T) []registryEntry {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	logs, err := exec.CommandContext(ctx, "docker", "logs", l.registry).CombinedOutput()
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(l.dir, "registry.log"), logs, 0o600))
	var entries []registryEntry
	for line := range bytes.SplitSeq(logs, []byte("\n")) {
		var entry registryEntry
		if json.Unmarshal(line, &entry) == nil && strings.HasPrefix(entry.URI, "/v2/") {
			entries = append(entries, entry)
		}
	}
	return entries
}

func (l *lab) registryReads(t *testing.T) map[string]registryRead {
	t.Helper()
	reads := make(map[string]registryRead)
	for _, entry := range l.registryLog(t) {
		if entry.Method != "GET" || !strings.HasPrefix(entry.URI, "/v2/sample/") ||
			(entry.Status != 200 && entry.Status != 206) {
			continue
		}
		digest := entry.URI[strings.LastIndexByte(entry.URI, '/')+1:]
		read := reads[digest]
		read.Gets++
		read.Bytes += entry.Written
		reads[digest] = read
	}
	return reads
}
