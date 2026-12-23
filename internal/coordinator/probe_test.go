package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/protocol"
)

func TestProbeReadiness(t *testing.T) {
	t.Parallel()

	const readiness = time.Second
	for _, tt := range []struct {
		name        string
		prepared    int
		confirm     int
		wantSent    uint32
		wantElapsed time.Duration
		sendErr     error
		complete    bool
		skipProbes  bool
	}{
		{name: "all confirmed", prepared: 2, confirm: 2, wantSent: 1},
		{name: "one path blocked", prepared: 2, confirm: 1, wantSent: probeCount, wantElapsed: readiness},
		{name: "zero confirmations", prepared: 2, wantSent: probeCount, wantElapsed: readiness},
		{name: "zero joined", wantElapsed: readiness},
		{name: "probe send fails", prepared: 2, wantElapsed: readiness, sendErr: errors.New("no route")},
		{name: "only confirmed receiver finishes before dispatch", prepared: 2, confirm: 1, wantSent: probeCount, wantElapsed: readiness, complete: true},
		{name: "zero readiness timeout", prepared: 2, skipProbes: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := newTestSession(t)
				for index := range tt.prepared {
					s.markReady(index)
				}
				start := time.Now()
				sent := uint32(0)
				wait := Deadlines{Ready: readiness, Completion: time.Minute}
				if tt.skipProbes {
					wait.Ready = 0
				}
				done := make(chan error, 1)
				cast := make(chan time.Duration, 1)
				go func() {
					done <- s.RunWithProbes(t.Context(), wait, func(_ context.Context, p protocol.Probe) error {
						assert.Equal(t, sent, p.Sequence)
						sent++
						stale := p.Challenge
						stale[0] ^= 0xff
						assert.False(t, s.markProbe(0, p.Sequence, stale))
						assert.False(t, s.markProbe(0, probeCount, p.Challenge))
						for index := range tt.confirm {
							assert.True(t, s.markProbe(index, p.Sequence, p.Challenge))
							assert.True(t, s.markProbe(index, p.Sequence, p.Challenge))
						}
						if tt.complete {
							assert.True(t, s.markResult(0, Complete))
						}
						return tt.sendErr
					}, func(context.Context) error {
						cast <- time.Since(start)
						return nil
					})
				}()
				if tt.wantElapsed > 0 {
					time.Sleep(tt.wantElapsed - time.Nanosecond)
					synctest.Wait()
					require.Equal(t, Preparing, s.StatusReport().Phase)
				}
				<-s.dispatched
				require.Equal(t, tt.wantElapsed, time.Since(start))
				synctest.Wait()
				report := s.StatusReport()
				require.Equal(t, Collecting, report.Phase)
				require.Equal(t, tt.wantSent, report.ProbesSent)
				require.Equal(t, tt.confirm == 0 || tt.complete, report.FallbackOnly)
				client, err := NewClient("http://coordinator.test", "alice", &http.Client{Transport: inProcessTransport{handler: s.Handler(nil)}})
				require.NoError(t, err)
				fallback, err := client.Ready(t.Context(), s.id)
				require.NoError(t, err)
				require.Equal(t, report.FallbackOnly, fallback)
				if report.FallbackOnly {
					require.Empty(t, cast)
				} else {
					require.Equal(t, tt.wantElapsed, <-cast)
				}
				if tt.sendErr != nil {
					require.Equal(t, tt.sendErr.Error(), report.ProbeError)
				}
				for index, agent := range report.Agents {
					require.Equal(t, index < tt.prepared, agent.Prepared)
					require.Equal(t, index < tt.confirm, agent.ProbeReceived)
					require.True(t, s.markResult(index, Complete))
				}
				require.NoError(t, <-done)
				require.Equal(t, Finished, s.StatusReport().Phase)
			})
		})
	}
}

func TestHTTPProbeReport(t *testing.T) {
	t.Parallel()

	m := newTestManifest(t)
	s, err := NewSession(m, []string{"alice"})
	require.NoError(t, err)
	s.markReady(0)
	transport := inProcessTransport{handler: s.Handler(nil)}
	client, err := NewClient("http://coordinator.test", "alice", &http.Client{Transport: transport})
	require.NoError(t, err)

	wait := Deadlines{Ready: time.Second, Completion: time.Second}
	err = s.RunWithProbes(t.Context(), wait, func(ctx context.Context, p protocol.Probe) error {
		wrong := p
		wrong.Challenge[0] ^= 0xff
		require.ErrorContains(t, client.ReportProbe(ctx, wrong), "409")
		require.NoError(t, client.ReportProbe(ctx, p))
		return nil
	}, func(ctx context.Context) error {
		return client.Report(ctx, m.TransferID, Complete)
	})
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodGet, "/v1/status", http.NoBody)
	rec := httptest.NewRecorder()
	transport.handler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	var report StatusReport
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &report))
	require.Equal(t, s.StatusReport(), report)
	require.Equal(t, []AgentStatus{{ID: "alice", Prepared: true, ProbeReceived: true, Result: Complete}}, report.Agents)
}
