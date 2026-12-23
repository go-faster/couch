package coordinator

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/netip"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/protocol"
)

func TestReadinessDeadline(t *testing.T) {
	t.Parallel()

	const readiness = 10 * time.Second
	for _, tt := range []struct {
		name        string
		announced   []int
		wantDelay   time.Duration
		wantAtStart []bool
	}{
		{name: "all ready", announced: []int{1, 0}, wantAtStart: []bool{true, true}},
		{
			name:        "partial with duplicate",
			announced:   []int{0, 0},
			wantDelay:   readiness,
			wantAtStart: []bool{true, false},
		},
		{name: "none ready", wantDelay: readiness, wantAtStart: []bool{false, false}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := newTestSession(t)
				wait := Deadlines{Ready: readiness, Completion: time.Minute}
				start := time.Now()
				casting := make(chan time.Time, 1)
				done := make(chan error, 1)
				go func() {
					done <- s.Run(t.Context(), wait, func(context.Context) error {
						casting <- time.Now()
						return nil
					})
				}()
				for _, index := range tt.announced {
					s.markReady(index)
				}
				synctest.Wait()
				if tt.wantDelay > 0 {
					time.Sleep(tt.wantDelay - time.Nanosecond)
					synctest.Wait()
					require.Empty(t, casting)
					time.Sleep(time.Nanosecond)
				}
				require.Equal(t, tt.wantDelay, (<-casting).Sub(start))
				s.markReady(1)
				for i, agent := range s.Status() {
					require.Equal(t, tt.wantAtStart[i], agent.Prepared)
				}
				require.True(t, s.markResult(0, Complete))
				require.True(t, s.markResult(1, Complete))
				require.NoError(t, <-done)
				require.ErrorContains(t, s.Run(t.Context(), wait, func(context.Context) error {
					return errors.New("unexpected second cast")
				}), "already started")
			})
		})
	}
}

func TestCompletion(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name     string
		result   Result
		wantTime time.Duration
		is       error
		contains string
	}{
		{name: "both complete", result: Complete},
		{name: "agent failure", result: Failed, contains: "failed on 1 of 2 targets"},
		{name: "missing report", wantTime: time.Minute, is: context.DeadlineExceeded},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := newTestSession(t)
				start := time.Now()
				err := s.Run(t.Context(), Deadlines{Completion: time.Minute}, func(context.Context) error {
					require.True(t, s.markResult(0, Complete))
					require.True(t, s.markResult(0, Complete))
					require.False(t, s.markResult(0, Failed))
					if tt.result != "" {
						require.True(t, s.markResult(1, tt.result))
					}
					return nil
				})
				require.Equal(t, tt.wantTime, time.Since(start))
				if tt.contains != "" {
					require.ErrorContains(t, err, tt.contains)
					return
				}
				require.ErrorIs(t, err, tt.is)
			})
		})
	}
}

func TestCachedTargets(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		cast bool
	}{
		{name: "all cached"},
		{name: "one cached and one ready", cast: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := newTestSession(t)
				require.True(t, s.markResult(0, Complete))
				if tt.cast {
					s.markReady(1)
				} else {
					require.True(t, s.markResult(1, Complete))
				}
				start := time.Now()
				cast := false
				err := s.Run(t.Context(), Deadlines{Ready: time.Minute, Completion: time.Minute}, func(context.Context) error {
					cast = true
					require.True(t, s.markResult(1, Complete))
					return nil
				})
				require.NoError(t, err)
				require.Equal(t, tt.cast, cast)
				require.Zero(t, time.Since(start))
			})
		})
	}
}

func TestCancellationBeforeCasting(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		s := newTestSession(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var wg sync.WaitGroup
		wg.Go(func() {
			err := s.Run(ctx, Deadlines{Ready: time.Minute, Completion: time.Minute}, func(context.Context) error {
				return errors.New("unexpected cast after cancellation")
			})
			if !errors.Is(err, context.Canceled) {
				t.Errorf("Run returned %v, want context cancellation", err)
			}
		})
		synctest.Wait()
		cancel()
		wg.Wait()
	})
}

func newTestManifest(t *testing.T) protocol.Manifest {
	t.Helper()
	data := []byte("couch")
	m, err := protocol.NewManifest(netip.MustParseAddrPort("239.255.42.99:5000"), int64(len(data)), sha256.Sum256(data))
	require.NoError(t, err)
	return m
}

func newTestSession(t *testing.T) *Session {
	t.Helper()
	s, err := NewSession(newTestManifest(t), []string{"alice", "bob"})
	require.NoError(t, err)
	return s
}
