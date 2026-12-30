//go:build integration

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/jobs"
)

type scenario struct {
	t           *testing.T
	lab         *lab
	dir         string
	socket      string
	collector   string
	window      string
	etcd        string
	certManager bool
	origin      string
}

func newScenario(t *testing.T, lab *lab, name string) *scenario {
	dir := nodeDir + "/" + name
	return &scenario{t: t, lab: lab, dir: dir, socket: dir + "/containerd.sock", origin: lab.origin}
}

func (s *scenario) startContainerd(includeSender bool) {
	s.t.Helper()
	var nodes []string
	for _, r := range s.lab.receivers {
		nodes = append(nodes, r.node)
	}
	if includeSender {
		nodes = append(nodes, s.lab.sender)
	}
	s.startStores(nodes...)
}

func (s *scenario) startStores(nodes ...string) {
	s.t.Helper()
	for _, node := range nodes {
		mustNode(s.t, node, "mkdir", "-p", s.dir)
		startNodeProcess(s.t, s.lab.dir, node, s.dir, "containerd", "containerd",
			"--config", nodeDir+"/containerd.toml", "--address", s.socket, "--root", s.dir+"/root", "--state", s.dir+"/state")
	}
	for _, node := range nodes {
		waitFor(s.t, 30*time.Second, "containerd on "+node, func(ctx context.Context) (bool, error) {
			_, err := s.ctr(ctx, node, "version")
			return err == nil, err
		})
	}
}

func (s *scenario) ctr(ctx context.Context, node string, args ...string) (string, error) {
	options := []string{"ctr", "--address", s.socket, "--namespace", "couch", "--timeout", "30s"}
	return nodeCommand(ctx, node, append(options, args...)...)
}

func (s *scenario) pull(ctx context.Context, node string) error {
	_, err := s.ctr(ctx, node, "images", "pull", "--local", "--plain-http",
		"--snapshotter", "native", "--platform", s.lab.platform, s.lab.image)
	return err
}

func (s *scenario) startAgents() {
	s.t.Helper()
	for _, r := range s.lab.receivers {
		s.startAgent(r, s.socket, "couch")
	}
}

func (s *scenario) startAgent(r receiver, socket, namespace string) {
	s.t.Helper()
	mustNode(s.t, r.node, "mkdir", "-p", s.dir)
	args := []string{couchBinary, "agent", "-follow", "-coordinator", s.lab.address, "-id", r.id,
		"-interface", "eth0", "-containerd-socket", socket, "-containerd-namespace", namespace,
		"-staging-dir", s.dir, "-multicast-idle", "2s"}
	if s.window != "" {
		args = append(args, "-require-encryption")
	}
	s.startCouch(r.node, "agent", append(args, tlsFlags(r.id)...)...)
}

func (s *scenario) startDaemon(name, ready, rate, deadline string, capFallback bool) *nodeProcess {
	s.t.Helper()
	p := s.launchDaemon(name, ready, rate, deadline, capFallback)
	s.waitDaemon()
	return p
}

func (s *scenario) launchDaemon(name, ready, rate, deadline string, capFallback bool) *nodeProcess {
	s.t.Helper()
	args := []string{couchBinary, "daemon", "-listen", "0.0.0.0:8443", "-interface", "eth0", "-fec",
		"-containerd-socket", s.socket, "-containerd-namespace", "couch", "-ready-timeout", ready,
		"-rate", rate, "-job-timeout", deadline, "-registry-hosts", s.origin, "-registry-http-host", s.origin}
	if capFallback {
		args = append(args, "-limit-fallback")
	}
	switch {
	case s.window != "":
		args = append(args, "-coalesce-window", s.window, "-encrypt-multicast")
	case s.etcd != "":
		args = append(args, "-etcd-endpoints", s.etcd, "-etcd-prefix", s.dir, "-etcd-ttl", "3", "-encrypt-multicast")
	default:
		args = append(args, "-kube-journal", journalName, "-kube-namespace", "default", "-kubeconfig", "/etc/kubernetes/admin.conf")
	}
	return s.startCouch(s.lab.sender, name, append(args, tlsFlags("daemon")...)...)
}

func (s *scenario) waitDaemon() {
	s.t.Helper()
	waitFor(s.t, 30*time.Second, "Couch mTLS control endpoint", func(ctx context.Context) (bool, error) {
		_, err := s.status(ctx, s.lab.address+"/v1/jobs/e2e-readiness")
		if err != nil && strings.Contains(err.Error(), "HTTP 404") {
			return true, nil
		}
		return false, err
	})
}

func (s *scenario) startCouch(node, name string, args ...string) *nodeProcess {
	s.t.Helper()
	if s.collector != "" {
		args = append([]string{"env", "OTEL_EXPORTER_OTLP_ENDPOINT=" + s.collector,
			"OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf", "OTEL_METRIC_EXPORT_INTERVAL=1000"}, args...)
	}
	return startNodeProcess(s.t, s.lab.dir, node, s.dir, name, args...)
}

func (s *scenario) submit(fromRegistry bool) string {
	s.t.Helper()
	ids := make([]string, 0, len(s.lab.receivers))
	for _, r := range s.lab.receivers {
		ids = append(ids, r.id)
	}
	return s.submitImage(s.lab.image, ids, fromRegistry)
}

func (s *scenario) submitImage(image string, ids []string, fromRegistry bool) string {
	s.t.Helper()
	args := []string{couchBinary, "submit", "-coordinator", s.lab.address, "-image", image,
		"-platform", s.lab.platform, "-agents", strings.Join(ids, ",")}
	if fromRegistry {
		args = append(args, "-registry")
	}
	return mustNode(s.t, s.lab.sender, append(args, tlsFlags("operator")...)...)
}

func (s *scenario) status(ctx context.Context, job string) (jobs.Status, error) {
	args := []string{couchBinary, "status", "-job", job}
	text, err := nodeCommand(ctx, s.lab.sender, append(args, tlsFlags("operator")...)...)
	if err != nil {
		return jobs.Status{}, err
	}
	var status jobs.Status
	err = json.Unmarshal([]byte(text), &status)
	return status, err
}

func (s *scenario) complete(job string) jobs.Status {
	s.t.Helper()
	status := s.awaitStatus(job)
	require.Equal(s.t, jobs.Complete, status.Phase, "%+v", status)
	require.Equal(s.t, s.lab.image, status.ResolvedImage)
	require.NotEmpty(s.t, status.Transfers)
	return status
}

func (s *scenario) awaitStatus(job string) jobs.Status {
	s.t.Helper()
	var status jobs.Status
	waitFor(s.t, 75*time.Second, "image job completion", func(ctx context.Context) (bool, error) {
		var err error
		status, err = s.status(ctx, job)
		return status.Phase == jobs.Complete || status.Phase == jobs.Failed || status.Phase == jobs.Canceled, err
	})
	return status
}

func (s *scenario) runImage() {
	s.t.Helper()
	s.runImageRef(s.lab.image)
}

func (s *scenario) runImageRef(image string) {
	s.t.Helper()
	require.NoError(s.t, s.onReceivers(func(ctx context.Context, node string) error {
		out, err := s.ctr(ctx, node, "run", "--rm", "--snapshotter", "native", image, "couch-e2e")
		if err != nil {
			return err
		}
		if out != "couch-e2e-ok" {
			return fmt.Errorf("%s: unexpected container output %q", node, out)
		}
		return nil
	}))
}

func (s *scenario) onReceivers(run func(context.Context, string) error) error {
	group, ctx := errgroup.WithContext(s.t.Context())
	for _, r := range s.lab.receivers {
		group.Go(func() error { return run(ctx, r.node) })
	}
	return group.Wait()
}

type deliveryMode string

const (
	httpOnly  deliveryMode = "http"
	multicast deliveryMode = "multicast"
	mixed     deliveryMode = "mixed"
	warm      deliveryMode = "warm"
)

func (s *scenario) verifyDelivery(mode deliveryMode, fromRegistry bool) jobs.Status {
	s.t.Helper()
	status := s.complete(s.submit(fromRegistry))
	probe := status.ChannelProbe
	require.NotNil(s.t, probe)
	require.Len(s.t, probe.Agents, len(s.lab.receivers))
	if mode == httpOnly || mode == warm {
		require.Zero(s.t, probe.ProbesSent)
	} else {
		require.Positive(s.t, probe.ProbesSent)
		require.LessOrEqual(s.t, probe.ProbesSent, uint32(3))
	}
	require.Equal(s.t, mode == httpOnly, probe.FallbackOnly)
	for _, transfer := range status.Transfers {
		require.Len(s.t, transfer.Agents, len(s.lab.receivers), "%+v", transfer)
		require.Zero(s.t, transfer.ProbesSent)
		require.Zero(s.t, transfer.Timing.Readiness)
		var attributed uint64
		for i, r := range s.lab.receivers {
			agent := transfer.Agents[i]
			require.Equal(s.t, r.id, agent.ID)
			require.Equal(s.t, coordinator.Complete, agent.Result, "%+v", transfer)
			wantProbe := mode == multicast || (mode == mixed && i != len(s.lab.receivers)-1)
			require.Equal(s.t, r.id, probe.Agents[i].ID)
			require.Equal(s.t, wantProbe, probe.Agents[i].ProbeReceived, "%+v", probe)
			attributed += agent.FallbackBytes
			if mode == httpOnly || (mode == mixed && !wantProbe) {
				require.Positive(s.t, agent.FallbackBytes, "%+v", transfer)
			}
		}
		require.Equal(s.t, transfer.FallbackBytes, attributed)
		require.Equal(s.t, transfer.MulticastBytes, transfer.DataBytes+transfer.ParityBytes)
		require.Equal(s.t, mode == httpOnly, transfer.FallbackOnly, "%+v", transfer)
	}
	bytes := countDelivery(status)
	if mode == multicast || mode == mixed {
		require.Positive(s.t, bytes.MulticastBytes)
		require.Positive(s.t, status.Attempts[0].ParityBytes)
	} else {
		require.Zero(s.t, bytes.MulticastBytes)
	}
	if mode == httpOnly || mode == mixed {
		require.Positive(s.t, bytes.FallbackBytes)
	}
	if mode == warm {
		require.Zero(s.t, bytes.FallbackBytes)
	}
	s.runImage()
	return status
}

func (s *scenario) blockMulticast() {
	s.t.Helper()
	node := s.lab.receivers[len(s.lab.receivers)-1].node
	rule := []string{"INPUT", "-p", "udp", "-d", group, "--dport", port, "-j", "DROP"}
	mustNode(s.t, node, append([]string{"iptables", "-w", "-I"}, rule...)...)
	cleanupCommand(s.t, append([]string{"docker", "exec", node, "iptables", "-w", "-D"}, rule...)...)
}

func (s *scenario) journalRecord(job string) jobs.Record {
	s.t.Helper()
	var checkpoint jobs.Checkpoint
	if s.etcd != "" {
		raw := s.etcdGet(s.t.Context(), s.dir+"/checkpoint", "--print-value-only")
		require.NoError(s.t, json.Unmarshal([]byte(raw), &checkpoint))
	} else {
		var err error
		checkpoint, err = s.lab.journal.Load(s.t.Context())
		require.NoError(s.t, err)
	}
	id := job[strings.LastIndexByte(job, '/')+1:]
	i := slices.IndexFunc(checkpoint.Jobs, func(r jobs.Record) bool { return r.Status.ID == id })
	require.GreaterOrEqual(s.t, i, 0, "job %s is missing from the journal", id)
	return checkpoint.Jobs[i]
}

func (s *scenario) restart() jobs.Status {
	s.t.Helper()
	daemon := s.startDaemon("daemon", "4s", "1", "16s", false)
	job := s.submit(true)
	waitFor(s.t, 15*time.Second, "multicast cast to interrupt", func(ctx context.Context) (bool, error) {
		status, err := s.status(ctx, job)
		return len(status.Transfers) > 1 && status.Transfers[0].Phase == coordinator.Finished &&
			slices.ContainsFunc(status.Transfers[1:], func(r coordinator.StatusReport) bool {
				return r.Phase == coordinator.Casting
			}), err
	})
	waitFor(s.t, 5*time.Second, "durable multicast counters", func(context.Context) (bool, error) {
		return slices.ContainsFunc(s.journalRecord(job).Status.Attempts, func(attempt jobs.AttemptReport) bool {
			return attempt.DataBytes > 0
		}), nil
	})
	previous := s.journalRecord(job).Attempt
	require.NotNil(s.t, previous)
	s.startStandby("64")
	require.NoError(s.t, daemon.stop("KILL"))
	s.waitRecovery("64")
	require.True(s.t, time.Now().Before(previous.ExpiresAt), "daemon restarted after the original reservation expired")
	recovered, err := s.status(s.t.Context(), job)
	require.NoError(s.t, err)
	require.Equal(s.t, jobs.Running, recovered.Phase)
	require.Empty(s.t, recovered.Transfers, "job dispatched before the original reservation expired")
	worker := s.lab.receivers[0]
	old, err := (jobs.Offer{ID: recovered.ID, Attempt: previous.ID}).JobURL(s.lab.address)
	require.NoError(s.t, err)
	endpoint, err := jobs.DeliveryURL(old)
	require.NoError(s.t, err)
	code := mustNode(s.t, worker.node, "curl", "--silent", "--output", "/dev/null", "--write-out", "%{http_code}",
		"--cacert", nodeDir+"/ca.pem", "--cert", nodeDir+"/"+worker.id+".pem", "--key", nodeDir+"/"+worker.id+".key",
		endpoint+"/v1/image")
	require.Equal(s.t, "410", code, "an old offer must be fenced during recovery")
	status := s.complete(job)
	for _, transfer := range status.Transfers {
		require.False(s.t, slices.ContainsFunc(previous.Blobs, func(blob jobs.Blob) bool {
			return blob.TransferID == transfer.TransferID
		}), "retry reused transfer ID %s", transfer.TransferID)
	}
	finished := s.journalRecord(job)
	require.Equal(s.t, 2, finished.Runs)
	require.Equal(s.t, status.Attempts, finished.Status.Attempts)
	require.Len(s.t, status.Attempts, 2)
	require.Equal(s.t, previous.ID, status.Attempts[0].ID)
	require.Equal(s.t, jobs.Interrupted, status.Attempts[0].Phase)
	require.Positive(s.t, status.Attempts[0].OriginBytes)
	require.Positive(s.t, status.Attempts[0].DataBytes)
	require.Zero(s.t, status.Attempts[1].OriginBytes)
	require.NotEqual(s.t, previous.ID, status.Attempts[1].ID)
	require.Equal(s.t, jobs.Complete, status.Attempts[1].Phase)
	for _, report := range status.Transfers {
		require.Len(s.t, report.Agents, len(s.lab.receivers))
		for _, agent := range report.Agents {
			require.Equal(s.t, coordinator.Complete, agent.Result)
		}
	}
	s.runImage()
	return status
}
