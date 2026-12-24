//go:build integration

package jobskube_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/internal/jobskube"
	"github.com/go-faster/couch/planner"
)

func sharedScheduler(t *testing.T, journal jobs.Journal) *jobskube.Scheduler {
	t.Helper()
	cfg := planner.QueueConfig{
		MaxTasks: 4, MaxSubscribers: 4, MaxFetches: 2, MaxBytes: 2 << 20,
		MaxWait: time.Second, MaxRetries: 1, Retention: time.Minute,
	}
	source := planner.Source{Owner: "sender", Locality: "lan", Origin: "registry", Rate: 100_000_000, Lease: time.Minute}
	s, err := jobskube.OpenScheduler(t.Context(), journal, cfg, source, planner.Budget{BitsPerSecond: source.Rate, Slots: 1})
	require.NoError(t, err)
	return s
}

func sharedJob(now time.Time, id string, receivers ...string) planner.Subscription {
	return planner.Subscription{
		ID: id, Receivers: receivers, Deadline: now.Add(time.Hour), RequireRegistration: true,
		Blobs: []planner.Descriptor{{
			Blob: planner.Blob{Scope: "test", Digest: digest.FromString("shared").String()},
			Size: 1 << 20, MediaType: "application/octet-stream",
		}},
	}
}

func observation(now time.Time, key planner.Blob) jobskube.Observation {
	budget := planner.Budget{BitsPerSecond: 100_000_000, Slots: 1}
	return jobskube.Observation{
		Domain: planner.Snapshot{
			Rate: budget.BitsPerSecond,
			Nodes: map[string]planner.Node{
				"sender": {Egress: budget, Origin: []planner.Blob{key}},
				"a":      {Ingress: budget},
				"b":      {Ingress: budget},
			},
			Channels: map[string]planner.Channel{
				"lan": {Distributor: "sender", Reachable: map[string]time.Time{
					"a": now.Add(time.Hour), "b": now.Add(time.Hour),
				}},
			},
		},
		WireBytes: map[planner.Blob]uint64{key: 1<<20 + 1024},
	}
}

func reconcile(t *testing.T, s *jobskube.Scheduler, now time.Time, obs jobskube.Observation) planner.ScheduleBatch {
	t.Helper()
	batch, err := s.Reconcile(t.Context(), now, obs)
	require.NoError(t, err)
	return batch
}

func TestKubernetesSharedRecovery(t *testing.T) {
	j, _ := testJournal(t)
	ctx := t.Context()
	now := time.Now().UTC()
	a, b := sharedJob(now, "A", "a"), sharedJob(now, "B", "a", "b")
	key := a.Blobs[0].Blob
	obs := observation(now, key)
	s := sharedScheduler(t, j)
	require.NoError(t, s.Subscribe(ctx, now, a))
	require.NoError(t, s.Subscribe(ctx, now, b))
	batch := reconcile(t, s, now, obs)
	require.Len(t, batch.Fetches, 1)
	require.Empty(t, batch.Preparing)
	fetch := batch.Fetches[0]
	state, err := j.Load(ctx)
	require.NoError(t, err)
	require.Len(t, state.Shared.Jobs, 2)
	require.Len(t, state.Shared.Blobs, 1)
	require.Equal(t, fetch, *state.Shared.Blobs[0].Fetch)

	previous := s
	s = sharedScheduler(t, j)
	require.Error(t, previous.Subscribe(ctx, now, a))
	require.NoError(t, s.Subscribe(ctx, now, a))
	release, stopped, err := s.Cancel(ctx, now, "A")
	require.NoError(t, err)
	require.Empty(t, release)
	require.Empty(t, stopped)
	batch = reconcile(t, s, now, obs)
	require.Empty(t, batch.Fetches)
	require.Equal(t, fetch.ExpiresAt, batch.WakeAt)
	obs.Fetched = []jobskube.FetchResult{{Fetch: fetch}}
	_, err = s.Reconcile(ctx, now, obs)
	require.ErrorContains(t, err, "verified source inventory")
	obs.Domain.Nodes["sender"] = planner.Node{Egress: obs.Domain.Nodes["sender"].Egress, Cached: []planner.Blob{key}}
	batch = reconcile(t, s, now, obs)
	require.Len(t, batch.Preparing, 1)
	delivery := batch.Preparing[0]
	require.Equal(t, []string{"a", "b"}, delivery.Receivers)
	require.Greater(t, delivery.Generation, fetch.ID)

	s = sharedScheduler(t, j)
	batch = reconcile(t, s, now, obs)
	require.Empty(t, batch.Preparing)
	require.Empty(t, batch.Fetches)
	started, err := s.Start(ctx, now, delivery, []planner.Blob{key})
	require.NoError(t, err)
	require.True(t, started)
	s = sharedScheduler(t, j)
	started, err = s.Start(ctx, now, delivery, []planner.Blob{key})
	require.NoError(t, err)
	require.False(t, started)
	missing := observation(now, key)
	_, err = s.Reconcile(ctx, now, missing)
	require.ErrorIs(t, err, planner.ErrUnverifiedDelivery)
	state, err = j.Load(ctx)
	require.NoError(t, err)
	require.Len(t, state.Shared.Deliveries, 1)
	require.True(t, state.Shared.Deliveries[0].Running)
	require.Equal(t, delivery, state.Shared.Deliveries[0].Delivery)
	require.Len(t, state.Shared.Jobs, 1)
	require.Equal(t, "B", state.Shared.Jobs[0].Subscription.ID)

	node := obs.Domain.Nodes["a"]
	node.Cached = []planner.Blob{key}
	obs.Domain.Nodes["a"] = node
	obs.Finished = []planner.Delivery{delivery}
	batch = reconcile(t, s, now, obs)
	require.Empty(t, batch.Fetches)
	require.Len(t, batch.Preparing, 1)
	retry := batch.Preparing[0]
	require.Equal(t, []string{"b"}, retry.Receivers)
	require.Greater(t, retry.Generation, delivery.Generation)
	batch = reconcile(t, s, now, obs)
	require.Empty(t, batch.Preparing)
	require.NoError(t, s.MarkRegistered(ctx, "B", "a"))
	s = sharedScheduler(t, j)
	claims, err := s.Checkpoint(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, claims.Jobs[0].Registered)
	require.Equal(t, retry, claims.Deliveries[0].Delivery)
	_, err = jobs.NewDurable(ctx, time.Minute, nil, j)
	require.Error(t, err)
}

func TestKubernetesSharedCancellationRecovery(t *testing.T) {
	j, _ := testJournal(t)
	ctx := t.Context()
	now := time.Now().UTC()
	s := sharedScheduler(t, j)
	a, b := sharedJob(now, "A", "a"), sharedJob(now, "B", "b")
	key := a.Blobs[0].Blob
	obs := observation(now, key)
	sender := obs.Domain.Nodes["sender"]
	sender.Cached = []planner.Blob{key}
	obs.Domain.Nodes["sender"] = sender
	require.NoError(t, s.Subscribe(ctx, now, a))
	require.NoError(t, s.Subscribe(ctx, now, b))
	batch := reconcile(t, s, now, obs)
	require.Len(t, batch.Preparing, 1)
	first := batch.Preparing[0]
	started, err := s.Start(ctx, now, first, sender.Cached)
	require.NoError(t, err)
	require.True(t, started)
	_, stopped, err := s.Cancel(ctx, now, "A")
	require.NoError(t, err)
	require.Equal(t, []planner.Delivery{first}, stopped)

	// Lose the stop response and restart before the node sees the command.
	s = sharedScheduler(t, j)
	batch = reconcile(t, s, now, obs)
	require.Equal(t, []planner.Delivery{first}, batch.Stopped)
	require.Empty(t, batch.Preparing)
	obs.Finished = []planner.Delivery{first}
	batch = reconcile(t, s, now, obs)
	require.Len(t, batch.Preparing, 1)
	require.Equal(t, []string{"b"}, batch.Preparing[0].Receivers)
	require.Greater(t, batch.Preparing[0].Generation, first.Generation)
	require.Empty(t, reconcile(t, s, now, obs).Preparing)
}

// Inject a competing resource-version update and then lose the successful
// response. Both writes use the real API server and the same ConfigMap.
type interruptedJournal struct {
	jobs.Journal
	conflict        bool
	conflicted      bool
	loseReply       bool
	outage          bool
	outageAfterSave bool
}

func (j *interruptedJournal) Save(ctx context.Context, state jobs.Checkpoint) error {
	if j.conflict {
		j.conflict = false
		original, err := j.Journal.Load(ctx)
		if err != nil {
			return err
		}
		// Force a new resource version without changing the scheduler.
		original.Jobs = []jobs.Record{}
		if err := j.Journal.Save(ctx, original); err != nil {
			return err
		}
	}
	if err := j.Journal.Save(ctx, state); err != nil {
		j.conflicted = errors.Is(err, jobs.ErrConflict)
		return err
	}
	if j.outageAfterSave {
		j.outage = true
		return context.DeadlineExceeded
	}
	if j.loseReply {
		j.loseReply = false
		return context.DeadlineExceeded
	}
	return nil
}

func (j *interruptedJournal) Load(ctx context.Context) (jobs.Checkpoint, error) {
	if j.outage {
		return jobs.Checkpoint{}, errors.New("API unavailable")
	}
	return j.Journal.Load(ctx)
}

func TestKubernetesSharedConflicts(t *testing.T) {
	j, _ := testJournal(t)
	ctx := t.Context()
	fault := &interruptedJournal{Journal: j}
	s := sharedScheduler(t, fault)
	now := time.Now().UTC()
	job := sharedJob(now, "A", "a")
	require.NoError(t, s.Subscribe(ctx, now, job))
	obs := observation(now, job.Blobs[0].Blob)
	fault.conflict, fault.loseReply = true, true
	batch := reconcile(t, s, now, obs)
	require.False(t, fault.conflict)
	require.True(t, fault.conflicted)
	require.False(t, fault.loseReply)
	require.Len(t, batch.Fetches, 1)
	fetch := batch.Fetches[0]
	fault.outage = true
	batch, err := s.Reconcile(ctx, fetch.ExpiresAt, obs)
	require.ErrorContains(t, err, "API unavailable")
	require.Empty(t, batch)
	fault.outage = false
	s = sharedScheduler(t, j)
	batch = reconcile(t, s, now, obs)
	require.Empty(t, batch.Fetches)
	batch = reconcile(t, s, fetch.ExpiresAt, obs)
	require.Equal(t, []planner.Fetch{fetch}, batch.Canceled)
	require.Len(t, batch.Fetches, 1)
	require.Greater(t, batch.Fetches[0].ID, fetch.ID)
}

type testDriver struct {
	obs      jobskube.Observation
	dispatch func(planner.ScheduleBatch) error
}

func (d testDriver) Observe(context.Context, planner.Checkpoint) (jobskube.Observation, error) {
	return d.obs, nil
}

func (d testDriver) Dispatch(_ context.Context, batch planner.ScheduleBatch) error {
	return d.dispatch(batch)
}

func TestKubernetesSharedLostDispatch(t *testing.T) {
	j, _ := testJournal(t)
	ctx := t.Context()
	now := time.Now().UTC()
	job := sharedJob(now, "A", "a")
	s := sharedScheduler(t, j)
	require.NoError(t, s.Subscribe(ctx, now, job))
	driver := testDriver{obs: observation(now, job.Blobs[0].Blob)}
	lost := errors.New("lost dispatch reply")
	driver.dispatch = func(batch planner.ScheduleBatch) error {
		require.Len(t, batch.Fetches, 1)
		state, err := j.Load(ctx)
		require.NoError(t, err)
		require.Equal(t, batch.Fetches[0].ID, state.Shared.Blobs[0].Fetch.ID)
		return lost
	}
	require.ErrorIs(t, s.Run(ctx, driver), lost)
	s = sharedScheduler(t, j)
	driver.dispatch = func(batch planner.ScheduleBatch) error {
		require.Empty(t, batch.Fetches)
		require.Empty(t, batch.Preparing)
		return context.Canceled
	}
	require.ErrorIs(t, s.Run(ctx, driver), context.Canceled)
}

func TestKubernetesSharedUnconfirmedCommit(t *testing.T) {
	j, _ := testJournal(t)
	fault := &interruptedJournal{Journal: j}
	s := sharedScheduler(t, fault)
	now := time.Now().UTC()
	job := sharedJob(now, "A", "a")
	require.NoError(t, s.Subscribe(t.Context(), now, job))
	fault.outageAfterSave = true
	driver := testDriver{obs: observation(now, job.Blobs[0].Blob)}
	driver.dispatch = func(planner.ScheduleBatch) error {
		t.Fatal("dispatched before confirming ownership")
		return nil
	}
	require.ErrorIs(t, s.Run(t.Context(), driver), context.DeadlineExceeded)
	fault.outage = false
	_, err := s.Checkpoint(t.Context())
	require.Error(t, err)
	s = sharedScheduler(t, j)
	state, err := s.Checkpoint(t.Context())
	require.NoError(t, err)
	require.NotNil(t, state.Blobs[0].Fetch)
	batch := reconcile(t, s, now, driver.obs)
	require.Empty(t, batch.Fetches)
	require.Equal(t, state.Blobs[0].Fetch.ExpiresAt, batch.WakeAt)
}

func TestKubernetesSharedSizeLimit(t *testing.T) {
	j, _ := testJournal(t)
	s := sharedScheduler(t, j)
	now := time.Now().UTC()
	job := sharedJob(now, strings.Repeat("x", 1<<20), "a")
	require.ErrorContains(t, s.Subscribe(t.Context(), now, job), "ConfigMap data limit")
	claims, err := s.Checkpoint(t.Context())
	require.NoError(t, err)
	require.Empty(t, claims.Jobs)
}

func TestKubernetesSharedWakeOnAdmission(t *testing.T) {
	j, _ := testJournal(t)
	s := sharedScheduler(t, j)
	now := time.Now().UTC()
	job := sharedJob(now, "A", "a")
	driver := testDriver{obs: observation(now, job.Blobs[0].Blob)}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	passes := 0
	driver.dispatch = func(batch planner.ScheduleBatch) error {
		passes++
		if passes == 1 {
			require.Empty(t, batch.Fetches)
			require.Zero(t, batch.WakeAt)
			return s.Subscribe(ctx, now, job)
		}
		require.Len(t, batch.Fetches, 1)
		return context.Canceled
	}
	require.ErrorIs(t, s.Run(ctx, driver), context.Canceled)
	require.Equal(t, 2, passes)
}
