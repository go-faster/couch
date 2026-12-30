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
	require.True(t, s.Checkpoint().AuthorizesFetch(now, first))
	require.False(t, s.Checkpoint().AuthorizesFetch(first.ExpiresAt, first))
	changed := first
	changed.Source.Locality = "another"
	require.False(t, s.Checkpoint().AuthorizesFetch(now, changed))
	require.Empty(t, schedule(t, s, now, d, x, y, z).Fetches)
	require.NoError(t, s.Complete(now, first, nil))
	cache(d, "sender", x)
	s = restore(t, s)
	cast := prepareOne(t, schedule(t, s, now, d, x, y, z), "vm01")
	s = restore(t, s)
	require.False(t, s.Checkpoint().AuthorizesCast(now, cast))
	started, err := s.Start(now, cast)
	require.ErrorIs(t, err, planner.ErrUnverifiedDelivery)
	require.False(t, started)
	started, err = s.StartVerified(now, cast, d.Nodes["sender"].Cached)
	require.NoError(t, err)
	require.True(t, started)
	s = restore(t, s)
	require.True(t, s.Checkpoint().AuthorizesCast(now, cast))
	require.False(t, s.Checkpoint().AuthorizesCast(cast.ExpiresAt, cast))
	require.False(t, s.Checkpoint().AuthorizesFetch(now, first))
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

func TestCheckpointStopReservation(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"acknowledged", "expired"} {
		t.Run(mode, func(t *testing.T) {
			s := newScheduler(t, queueConfig())
			d := domain()
			x := descriptor("x")
			cache(d, "sender", x)
			a, b := subscription("A", nodes[:1], x), subscription("B", nodes[1:2], x)
			a.Deadline = now.Add(source().Lease)
			require.NoError(t, s.Subscribe(now, a))
			require.NoError(t, s.Subscribe(now, b))
			first := prepareOne(t, schedule(t, s, now, d, x), nodes[:2]...)
			started, err := s.Start(now, first)
			require.NoError(t, err)
			require.True(t, started)
			_, stopped := s.Cancel(now, "A")
			require.Equal(t, []planner.Delivery{first}, stopped)
			// Crash before the stop reaches the sender.
			s = restore(t, s)
			require.True(t, s.Checkpoint().Deliveries[0].Stopping)
			delete(d.Nodes, "vm01")
			d.Channels["lan"] = planner.Channel{Distributor: "sender", Reachable: paths("vm02")}
			batch := schedule(t, s, now, d, x)
			require.Equal(t, []planner.Delivery{first}, batch.Stopped)
			require.Empty(t, batch.Preparing)
			require.Equal(t, first.ExpiresAt, batch.WakeAt)
			_, err = s.Start(now, first)
			require.ErrorIs(t, err, planner.ErrStaleDelivery)
			at := now
			if mode == "acknowledged" {
				require.NoError(t, s.Finish(at, first))
			} else {
				at = first.ExpiresAt
			}
			second := prepareOne(t, schedule(t, s, at, d, x), "vm02")
			require.Greater(t, second.Generation, first.Generation)
			require.ErrorIs(t, s.Finish(at, first), planner.ErrStaleDelivery)
		})
	}
}

func TestCheckpointCanceledFetch(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.CoalesceWindow = 0
	s := newScheduler(t, cfg)
	x := descriptor("x")
	d := domain()
	require.NoError(t, s.Subscribe(now, subscription("A", nodes[:1], x)))
	first := oneFetch(t, schedule(t, s, now, d, x).Batch, x)
	release, _ := s.Cancel(now, "A")
	require.Equal(t, []planner.Fetch{first}, release.Canceled)
	s = restore(t, s)
	require.NoError(t, s.Subscribe(now, subscription("B", nodes[1:2], x)))
	batch := schedule(t, s, now, d, x)
	require.Equal(t, []planner.Fetch{first}, batch.Canceled)
	require.Empty(t, batch.Fetches)
	require.Equal(t, first.ExpiresAt, batch.WakeAt)
	s.AcknowledgeStop(first)
	retry := oneFetch(t, schedule(t, s, now, d, x).Batch, x)
	require.Greater(t, retry.ID, first.ID)
	s.AcknowledgeStop(first)
	require.Empty(t, schedule(t, s, now, d, x).Fetches)
}

func TestCheckpointReattachVerifiedCopy(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.CoalesceWindow = 0
	s := newScheduler(t, cfg)
	x := descriptor("x")
	d := domain()
	require.NoError(t, s.Subscribe(now, subscription("A", nodes[:1], x)))
	fetch := oneFetch(t, schedule(t, s, now, d, x).Batch, x)
	require.NoError(t, s.Complete(now, fetch, nil))
	s.Cancel(now, "A")
	s = restore(t, s)
	at := now.Add(cfg.Retention)
	require.NoError(t, s.Subscribe(at, subscription("B", nodes[1:2], x)))
	cache(d, "sender", x)
	batch := schedule(t, s, at, d, x)
	prepareOne(t, batch, "vm02")
	require.Empty(t, batch.Evicted)
	claims := s.Checkpoint()
	require.True(t, claims.Blobs[0].Staged)
	require.Zero(t, claims.Blobs[0].RetainUntil)
}
