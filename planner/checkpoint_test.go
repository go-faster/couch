package planner_test

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/planner"
)

func restore(t *testing.T, s *planner.Scheduler) *planner.Scheduler {
	t.Helper()
	raw, err := json.Marshal(s.Checkpoint())
	require.NoError(t, err)
	var state planner.Checkpoint
	require.NoError(t, json.Unmarshal(raw, &state))
	p, err := planner.RestoreScheduler(state)
	require.NoError(t, err)
	require.Equal(t, state, p.Checkpoint())
	return p
}

func TestCheckpointReservations(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.CoalesceWindow = 0
	cfg.MaxFetches = 2
	s := newScheduler(t, cfg)
	x, y, z := descriptor("x"), descriptor("y"), descriptor("z")
	d := domain()
	require.NoError(t, s.Subscribe(now, subscription("A", nodes[:1], x)))
	require.NoError(t, s.Subscribe(now, subscription("B", nodes[1:2], y)))
	require.NoError(t, s.Subscribe(now, subscription("C", nodes[2:3], z)))
	batch := schedule(t, s, now, d, x, y, z)
	require.Len(t, batch.Fetches, 2)
	first, second := batch.Fetches[0], batch.Fetches[1]
	s = restore(t, s)
	require.Empty(t, schedule(t, s, now, d, x, y, z).Fetches)
	require.NoError(t, s.Complete(now, first, nil))
	cache(d, "sender", x)
	s = restore(t, s)
	cast := prepareOne(t, schedule(t, s, now, d, x, y, z), "vm01")
	s = restore(t, s)
	started, err := s.Start(now, cast)
	require.ErrorIs(t, err, planner.ErrUnverifiedDelivery)
	require.False(t, started)
	started, err = s.StartVerified(now, cast, d.Nodes["sender"].Cached)
	require.NoError(t, err)
	require.True(t, started)
	s = restore(t, s)
	started, err = s.Start(now, cast)
	require.NoError(t, err)
	require.False(t, started)
	require.NoError(t, s.Complete(now, second, errors.New("source failed")))
	s = restore(t, s)
	batch = schedule(t, s, now, d, x, y, z)
	next := oneFetch(t, batch.Batch, z)
	require.Greater(t, next.ID, cast.Generation)
	require.Empty(t, batch.Preparing)
	require.ErrorIs(t, s.Complete(now, second, nil), planner.ErrStaleFetch)
	require.NoError(t, s.Finish(now, cast))
	cache(d, "vm01", x)
	require.NoError(t, s.MarkRegistered("A", "vm01"))
	s = restore(t, s)
	status, ok := s.Status("A", d.Nodes)
	require.True(t, ok)
	require.True(t, status.Complete)
}

func TestCheckpointUnverifiedSource(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.CoalesceWindow = 0
	s := newScheduler(t, cfg)
	d := domain()
	x := descriptor("x")
	require.NoError(t, s.Subscribe(now, subscription("A", nodes[:1], x)))
	fetch := oneFetch(t, schedule(t, s, now, d, x).Batch, x)
	require.NoError(t, s.Complete(now, fetch, nil))
	recovered := restore(t, s)
	batch := schedule(t, recovered, now, d, x)
	require.Empty(t, batch.Preparing)
	oneFetch(t, batch.Batch, x)

	cast := prepareOne(t, schedule(t, s, now, d, x), "vm01")
	recovered = restore(t, s)
	_, err := recovered.Schedule(now, d, map[planner.Blob]uint64{x.Blob: 1})
	require.ErrorIs(t, err, planner.ErrUnverifiedDelivery)
	require.Equal(t, cast, recovered.Checkpoint().Deliveries[0].Delivery)
	cache(d, "sender", x)
	require.Empty(t, schedule(t, recovered, now, d, x).Preparing)
}

func TestCheckpointQueueAndRetry(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	s := newScheduler(t, cfg)
	d := domain()
	x := descriptor("x")
	require.NoError(t, s.Subscribe(now, subscription("A", nodes[:1], x)))
	at := now.Add(cfg.CoalesceWindow)
	s = restore(t, s)
	require.Equal(t, at, schedule(t, s, now, d, x).WakeAt)
	fetch := oneFetch(t, schedule(t, s, at, d, x).Batch, x)
	require.NoError(t, s.Complete(at, fetch, errors.New("temporary")))
	s = restore(t, s)
	at = at.Add(cfg.RetryDelay)
	retry := oneFetch(t, schedule(t, s, at, d, x).Batch, x)
	require.NoError(t, s.Complete(at, retry, errors.New("exhausted")))
	s = restore(t, s)
	batch := schedule(t, s, at, d, x)
	require.Len(t, batch.Failed, 1)
	require.EqualError(t, batch.Failed[0].Err, "exhausted")
	require.Empty(t, batch.Fetches)
}

func TestCheckpointValidation(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.CoalesceWindow = 0
	s := newScheduler(t, cfg)
	d := domain()
	x, y := descriptor("x"), descriptor("y")
	cache(d, "sender", x)
	require.NoError(t, s.Subscribe(now, subscription("A", nodes[:1], x, y)))
	batch := schedule(t, s, now, d, x, y)
	require.Len(t, batch.Preparing, 1)
	require.Len(t, batch.Fetches, 1)
	for _, tc := range []struct {
		name   string
		change func(*planner.Checkpoint)
	}{
		{"duplicate job", func(c *planner.Checkpoint) { c.Jobs = append(c.Jobs, c.Jobs[0]) }},
		{"missing blob", func(c *planner.Checkpoint) { c.Blobs = c.Blobs[:1] }},
		{"missing generation", func(c *planner.Checkpoint) { c.Sequence = 0 }},
		{"wrong owner", func(c *planner.Checkpoint) { c.Source.Owner = "other" }},
		{"storage exhausted", func(c *planner.Checkpoint) { c.Config.MaxBytes = 0 }},
		{"invalid registration", func(c *planner.Checkpoint) { c.Jobs[0].Registered = []string{"other"} }},
		{"duplicate receiver", func(c *planner.Checkpoint) { c.Deliveries[0].Delivery.Receivers = []string{"vm01", "vm01"} }},
		{"unknown target", func(c *planner.Checkpoint) { c.Deliveries[0].Delivery.Receivers[0] = "vm02" }},
		{"duplicate generation", func(c *planner.Checkpoint) { c.Deliveries[0].Delivery.Generation = batch.Fetches[0].ID }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := s.Checkpoint()
			tc.change(&state)
			_, err := planner.RestoreScheduler(state)
			require.Error(t, err)
		})
	}
	restore(t, s)
}
