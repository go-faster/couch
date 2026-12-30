package jobscheduler

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/opencontainers/go-digest"
	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/planner"
)

type memoryJournal struct {
	state jobs.Checkpoint
	delay time.Duration
}

func (j *memoryJournal) Load(context.Context) (jobs.Checkpoint, error) {
	return j.state, nil
}

func (j *memoryJournal) Save(_ context.Context, state jobs.Checkpoint) error {
	j.state = state
	if j.delay != 0 {
		time.Sleep(j.delay)
		j.delay = 0
	}
	return nil
}

type driverFuncs struct {
	observe  func(planner.Checkpoint) Observation
	dispatch func(planner.ScheduleBatch) error
}

func (d driverFuncs) Observe(_ context.Context, claims planner.Checkpoint) (Observation, error) {
	return d.observe(claims), nil
}

func (d driverFuncs) Dispatch(_ context.Context, batch planner.ScheduleBatch) error {
	return d.dispatch(batch)
}

func schedulerFixture(t *testing.T, journal *memoryJournal) (*Scheduler, planner.Subscription, Observation) {
	t.Helper()
	cfg := planner.QueueConfig{MaxTasks: 2, MaxSubscribers: 2, MaxFetches: 1, MaxBytes: 1024, MaxWait: time.Second}
	source := planner.Source{Owner: "sender", Locality: "lan", Origin: "origin", Rate: 100_000, Lease: time.Second}
	budget := planner.Budget{BitsPerSecond: source.Rate, Slots: 1}
	s, err := OpenScheduler(t.Context(), journal, cfg, source, budget)
	require.NoError(t, err)
	key := planner.Blob{Scope: "test", Digest: digest.FromString("shared").String()}
	job := planner.Subscription{
		ID: "A", Receivers: []string{"a"}, Deadline: time.Now().Add(time.Minute),
		Blobs: []planner.Descriptor{{Blob: key, Size: 100, MediaType: "application/octet-stream"}},
	}
	obs := Observation{
		Domain: planner.Snapshot{
			Rate: source.Rate,
			Nodes: map[string]planner.Node{
				"sender": {Egress: budget},
				"a":      {Ingress: budget},
			},
			Channels: map[string]planner.Channel{
				"lan": {Distributor: "sender", Reachable: map[string]time.Time{"a": job.Deadline}},
			},
		},
		WireBytes: map[planner.Blob]uint64{key: 128},
	}
	return s, job, obs
}

func TestSchedulerOwnership(t *testing.T) {
	t.Parallel()
	journal := &memoryJournal{}
	s, job, _ := schedulerFixture(t, journal)
	ctx := t.Context()
	cfg, source, ingress := journal.state.Shared.Config, journal.state.Shared.Source, journal.state.Shared.Ingress
	_, err := OpenScheduler(ctx, journal, planner.QueueConfig{}, source, ingress)
	require.Error(t, err)
	_, err = OpenScheduler(ctx, &memoryJournal{state: jobs.Checkpoint{Jobs: []jobs.Record{{}}}}, cfg, source, ingress)
	require.ErrorContains(t, err, "serial jobs")
	cfg.MaxSubscribers++
	_, err = OpenScheduler(ctx, journal, cfg, source, ingress)
	require.ErrorContains(t, err, "configuration changed")
	cfg.MaxSubscribers--
	_, err = OpenScheduler(ctx, journal, cfg, source, ingress)
	require.NoError(t, err)
	_, err = s.Checkpoint(ctx)
	require.ErrorContains(t, err, "outside this authority")
	require.ErrorContains(t, s.Subscribe(ctx, time.Now(), job), "outside this authority")
	_, _, err = s.Cancel(ctx, time.Now(), job.ID)
	require.ErrorContains(t, err, "outside this authority")
	journal.state.Shared.Sequence = 0
	journal.state.Shared.Jobs = []planner.JobCheckpoint{{}}
	_, err = OpenScheduler(ctx, journal, cfg, source, ingress)
	require.ErrorContains(t, err, "restore scheduler")
}

func TestLeaseExpiresDuringCommit(t *testing.T) {
	t.Parallel()

	for _, stage := range []string{"fetch", "prepare", "start"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				journal := &memoryJournal{}
				s, job, obs := schedulerFixture(t, journal)
				if stage != "fetch" {
					job.Deadline = time.Now().Add(time.Second)
					node := obs.Domain.Nodes["sender"]
					node.Cached = []planner.Blob{job.Blobs[0].Blob}
					obs.Domain.Nodes["sender"] = node
				}
				require.NoError(t, s.Subscribe(t.Context(), time.Now(), job))
				if stage == "start" {
					batch, err := s.Reconcile(t.Context(), time.Now(), obs)
					require.NoError(t, err)
					require.Len(t, batch.Preparing, 1)
					journal.delay = time.Second
					started, err := s.Start(t.Context(), time.Now(), batch.Preparing[0], obs.Domain.Nodes["sender"].Cached)
					require.ErrorIs(t, err, planner.ErrStaleDelivery)
					require.False(t, started)
					return
				}
				journal.delay = time.Second
				stop := errors.New("stop after one pass")
				driver := driverFuncs{
					observe: func(planner.Checkpoint) Observation { return obs },
					dispatch: func(batch planner.ScheduleBatch) error {
						require.Empty(t, batch.Fetches)
						require.Empty(t, batch.Preparing)
						require.True(t, time.Now().Equal(batch.WakeAt))
						return stop
					},
				}
				require.ErrorIs(t, s.Run(t.Context(), driver), stop)
			})
		})
	}
}

func TestObserveDuringAdmission(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		s, job, obs := schedulerFixture(t, &memoryJournal{})
		require.NoError(t, s.Subscribe(t.Context(), time.Now(), job))
		calls := 0
		stop := errors.New("stop after dispatch")
		driver := driverFuncs{
			observe: func(claims planner.Checkpoint) Observation {
				calls++
				if calls == 1 {
					require.Len(t, claims.Jobs, 1)
					second := job
					second.ID = "B"
					second.Receivers = []string{"b"}
					require.NoError(t, s.Subscribe(t.Context(), time.Now(), second))
				} else {
					require.Len(t, claims.Jobs, 2)
					obs.Domain.Nodes["b"] = obs.Domain.Nodes["a"]
				}
				return obs
			},
			dispatch: func(batch planner.ScheduleBatch) error {
				require.Len(t, batch.Fetches, 1)
				return stop
			},
		}
		require.ErrorIs(t, s.Run(t.Context(), driver), stop)
		require.Equal(t, 2, calls)
	})
}
