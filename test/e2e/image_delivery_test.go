//go:build integration

package e2e

import (
	"encoding/json"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/jobs"
)

func TestImageDeliveryLab(t *testing.T) {
	lab := newLab(t, 2)
	t.Run("direct-registry", func(t *testing.T) {
		s := newScenario(t, lab, "direct")
		s.startContainerd(false)
		measure(t, lab, measurement{Scenario: "direct-registry"}, true, func() jobs.Status {
			require.NoError(t, s.onReceivers(s.pull))
			s.runImage()
			return jobs.Status{}
		})
	})
	for _, tt := range []struct {
		mode  deliveryMode
		ready string
	}{
		{mode: httpOnly, ready: "0s"},
		{mode: multicast, ready: "4s"},
		{mode: mixed, ready: "4s"},
	} {
		t.Run(string(tt.mode), func(t *testing.T) {
			s := newScenario(t, lab, string(tt.mode))
			s.startContainerd(true)
			if tt.mode == mixed {
				s.blockMulticast()
			}
			s.startAgents()
			s.startDaemon("daemon", tt.ready, "24", "45s", false)
			measure(t, lab, measurement{Scenario: string(tt.mode)}, true, func() jobs.Status {
				return s.verifyDelivery(tt.mode, true)
			})
			if tt.mode == multicast {
				measure(t, lab, measurement{Scenario: "warm"}, false, func() jobs.Status {
					return s.verifyDelivery(warm, true)
				})
			}
		})
	}
	t.Run("restart", func(t *testing.T) {
		s := newScenario(t, lab, "restart")
		s.startContainerd(true)
		s.startAgents()
		measure(t, lab, measurement{Scenario: "restart"}, true, s.restart)
	})
	t.Run("restart-preparation", func(t *testing.T) {
		s := newScenario(t, lab, "restart-preparation")
		s.startContainerd(true)
		s.startAgents()
		s.restartPreparation()
	})
}

func TestPrefetchedDelivery(t *testing.T) {
	const receivers, rateMiB, trials = 10, 24, 3
	lab := newLab(t, receivers)
	for trial := 1; trial <= trials; trial++ {
		modes := []deliveryMode{httpOnly, multicast}
		if trial%2 == 0 {
			modes[0], modes[1] = modes[1], modes[0]
		}
		for _, mode := range modes {
			name := fmt.Sprintf("trial-%d-%s", trial, mode)
			t.Run(name, func(t *testing.T) {
				s := newScenario(t, lab, name)
				s.startContainerd(true)
				require.NoError(t, s.pull(t.Context(), lab.sender))
				s.startAgents()
				ready := "4s"
				if mode == httpOnly {
					ready = "0s"
				}
				s.startDaemon("daemon", ready, strconv.Itoa(rateMiB), "60s", true)
				got := measure(t, lab, measurement{
					Scenario: "prefetched-" + string(mode), Trial: trial, RateMiB: rateMiB,
				}, false, func() jobs.Status {
					return s.verifyDelivery(mode, false)
				})
				// The sender can spend its opening burst immediately. The tolerance
				// covers that burst and rounding of the logged duration.
				minSeconds := float64(got.MulticastBytes+got.FallbackBytes) / (rateMiB << 20)
				require.GreaterOrEqual(t, got.Seconds, minSeconds-0.01)
			})
		}
	}
}

type deliveryBytes struct {
	MulticastBytes uint64 `json:"multicast_bytes"`
	FallbackBytes  uint64 `json:"fallback_bytes"`
}

func countDelivery(status jobs.Status) deliveryBytes {
	var bytes deliveryBytes
	for _, transfer := range status.Transfers {
		bytes.MulticastBytes += transfer.MulticastBytes
		bytes.FallbackBytes += transfer.FallbackBytes
	}
	return bytes
}

type measurement struct {
	Scenario      string               `json:"scenario"`
	Trial         int                  `json:"trial,omitempty"`
	Receivers     int                  `json:"receivers"`
	RateMiB       int                  `json:"rate_mib_per_second,omitempty"`
	Seconds       float64              `json:"seconds"`
	RegistryBytes uint64               `json:"registry_bytes"`
	JobID         string               `json:"job_id,omitempty"`
	Attempts      []jobs.AttemptReport `json:"attempts,omitempty"`
	deliveryBytes
}

func measure(t *testing.T, lab *lab, sample measurement, expectRegistry bool, run func() jobs.Status) measurement {
	t.Helper()
	before := lab.registryBytes(t)
	start := time.Now()
	status := run()
	sample.Seconds = time.Since(start).Seconds()
	sample.Receivers = len(lab.receivers)
	after := lab.registryBytes(t)
	require.GreaterOrEqual(t, after, before)
	sample.RegistryBytes = after - before
	sample.deliveryBytes = countDelivery(status)
	sample.JobID = status.ID
	sample.Attempts = status.Attempts
	require.Equal(t, expectRegistry, sample.RegistryBytes > 0, "%+v", sample)
	if status.ID != "" {
		require.NotEmpty(t, sample.Attempts)
		var originBytes uint64
		for _, attempt := range sample.Attempts {
			originBytes += attempt.OriginBytes
		}
		require.Equal(t, sample.RegistryBytes, originBytes, "registry log and Couch origin accounting diverged")
		last := sample.Attempts[len(sample.Attempts)-1]
		require.Equal(t, jobs.Complete, last.Phase)
		require.Positive(t, last.Preparation)
		require.Positive(t, last.Timing.Readiness)
		require.Equal(t, sample.MulticastBytes, last.DataBytes+last.ParityBytes)
		require.Equal(t, sample.FallbackBytes, last.FallbackBytes)
	}
	data, err := json.Marshal(sample)
	require.NoError(t, err)
	t.Log(string(data))
	return sample
}
