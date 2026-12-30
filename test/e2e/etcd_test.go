//go:build integration

package e2e

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestEtcdImageDelivery(t *testing.T) {
	bin := os.Getenv("COUCH_TEST_ETCD_BIN")
	if bin == "" {
		t.Skip("set COUCH_TEST_ETCD_BIN to a Linux etcd binary with etcdctl alongside it")
	}
	lab := newLab(t, 2)
	for _, file := range []string{bin, filepath.Join(filepath.Dir(bin), "etcdctl")} {
		mustCommand(t, "docker", "cp", file, lab.sender+":"+nodeDir+"/"+filepath.Base(file))
	}
	const endpoint = "http://127.0.0.1:23790"
	startNodeProcess(t, lab.dir, lab.sender, nodeDir, "etcd", nodeDir+"/etcd",
		"--data-dir", nodeDir+"/etcd-data", "--listen-client-urls", endpoint, "--advertise-client-urls", endpoint,
		"--listen-peer-urls", "http://127.0.0.1:23791", "--initial-advertise-peer-urls", "http://127.0.0.1:23791",
		"--initial-cluster", "default=http://127.0.0.1:23791")
	waitFor(t, 30*time.Second, "independent etcd", func(ctx context.Context) (bool, error) {
		_, err := nodeCommand(ctx, lab.sender, nodeDir+"/etcdctl", "--endpoints", endpoint, "endpoint", "health")
		return err == nil, err
	})
	for _, stage := range []string{"cast", "acquisition"} {
		t.Run(stage, func(t *testing.T) {
			s := newScenario(t, lab, stage)
			s.etcd = endpoint
			s.startContainerd(true)
			s.startAgents()
			if stage == "cast" {
				s.restart()
			} else {
				s.restartPreparation()
			}
		})
	}
}

func (s *scenario) etcdGet(ctx context.Context, key string, flags ...string) string {
	s.t.Helper()
	args := []string{nodeDir + "/etcdctl", "--endpoints", s.etcd, "get", key}
	out, err := nodeCommand(ctx, s.lab.sender, append(args, flags...)...)
	require.NoError(s.t, err)
	return out
}

func (s *scenario) startStandby(rate string) {
	s.t.Helper()
	if s.etcd == "" {
		return
	}
	s.launchDaemon("standby", "4s", rate, "45s", false)
	waitFor(s.t, 10*time.Second, "standby campaign", func(ctx context.Context) (bool, error) {
		keys := s.etcdGet(ctx, s.dir+"/election/", "--prefix", "--keys-only")
		return len(strings.Fields(keys)) == 2, nil
	})
}

func (s *scenario) waitRecovery(rate string) {
	s.t.Helper()
	if s.etcd == "" {
		s.startDaemon("recovered", "4s", rate, "45s", false)
		return
	}
	s.waitDaemon()
}
