//go:build integration

package e2e

import (
	"context"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTelemetry(t *testing.T) {
	image := os.Getenv("COUCH_E2E_COLLECTOR_IMAGE")
	if image == "" {
		t.Skip("set COUCH_E2E_COLLECTOR_IMAGE to a local OpenTelemetry Collector image")
	}
	lab := newLab(t, 2)
	collector := lab.name + "-collector"
	mustCommand(t, "docker", "create", "--pull=never", "--network", lab.name, "--name", collector,
		"--env", "COUCH_OTLP_LISTEN=0.0.0.0:4318", image, "--config=/etc/couch.yaml")
	cleanupCommand(t, "docker", "rm", "-f", collector)
	mustCommand(t, "docker", "cp", "../../examples/otel-collector.yaml", collector+":/etc/couch.yaml")
	mustCommand(t, "docker", "start", collector)

	s := newScenario(t, lab, "telemetry")
	s.collector = "http://" + collector + ":4318"
	s.startContainerd(true)
	s.blockMulticast()
	s.startAgents()
	s.startDaemon("daemon", "2s", "24", "45s", false)
	status := s.verifyDelivery(mixed, true)

	var logs string
	waitFor(t, 30*time.Second, "exported delivery metrics, traces and logs", func(ctx context.Context) (bool, error) {
		data, err := exec.CommandContext(ctx, "docker", "logs", collector).CombinedOutput()
		if err != nil {
			return false, err
		}
		logs = string(data)
		for _, want := range []string{"couch_delivery_bytes", "couch_phase_duration", "couch_queue_depth",
			"couch_agent_jobs", "couch.job", "couch.agent.receive", "Image job finished", "Image registered"} {
			if !strings.Contains(logs, want) {
				return false, nil
			}
		}
		return true, nil
	})
	require.NotContains(t, logs, status.ResolvedImage)
	require.NotContains(t, logs, "process.command_args")
	for _, r := range lab.receivers {
		require.NotContains(t, logs, r.id)
	}
	traceIDs := regexp.MustCompile(`Trace ID\s*:\s*([a-f0-9]{32})`).FindAllStringSubmatch(logs, -1)
	require.NotEmpty(t, traceIDs)
	for _, match := range traceIDs {
		require.Equal(t, traceIDs[0][1], match[1], "the job and receivers should share a trace")
	}
}
