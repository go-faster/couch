//go:build integration

package jobsetcd

import (
	"context"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/internal/jobscheduler"
	"github.com/go-faster/couch/planner"
)

func openShared(t *testing.T, ctx context.Context, journal jobs.Journal) *jobscheduler.Scheduler {
	t.Helper()
	budget := planner.Budget{BitsPerSecond: 100_000_000, Slots: 1}
	source := planner.Source{Owner: "sender", Locality: "lan", Origin: "registry", Rate: budget.BitsPerSecond, Lease: time.Minute}
	cfg := planner.QueueConfig{
		MaxTasks: 4, MaxSubscribers: 4, MaxFetches: 1, MaxBytes: 2 << 20,
		MaxWait: time.Second, MaxRetries: 1, Retention: time.Minute,
	}
	s, err := jobscheduler.OpenScheduler(ctx, journal, cfg, source, budget)
	require.NoError(t, err)
	return s
}

func sharedWork(now time.Time) (planner.Subscription, jobscheduler.Observation) {
	budget := planner.Budget{BitsPerSecond: 100_000_000, Slots: 1}
	key := planner.Blob{Scope: "test", Digest: digest.FromString("shared").String()}
	job := planner.Subscription{
		ID: "A", Receivers: []string{"a"}, Deadline: now.Add(time.Hour), RequireRegistration: true,
		Blobs: []planner.Descriptor{{Blob: key, Size: 1 << 20, MediaType: "application/octet-stream"}},
	}
	obs := jobscheduler.Observation{
		Domain: planner.Snapshot{
			Rate: budget.BitsPerSecond,
			Nodes: map[string]planner.Node{
				"sender": {Egress: budget, Origin: []planner.Blob{key}},
				"a":      {Ingress: budget}, "b": {Ingress: budget},
			},
			Channels: map[string]planner.Channel{
				"lan": {Distributor: "sender", Reachable: map[string]time.Time{"a": now.Add(3 * time.Hour), "b": now.Add(3 * time.Hour)}},
			},
		},
		WireBytes: map[planner.Blob]uint64{key: 1<<20 + 1024},
	}
	return job, obs
}

func TestEtcdSharedRecovery(t *testing.T) {
	c := testCluster(t)
	now := time.Now().UTC()
	job, obs := sharedWork(now)
	key := job.Blobs[0].Blob
	budget := obs.Domain.Nodes["sender"].Egress
	first := c.leader(t, c.campaign(t))
	s := openShared(t, c.ctx, first.Journal)
	require.NoError(t, s.Subscribe(c.ctx, now, job))
	job.ID, job.Receivers = "B", []string{"a", "b"}
	job.Deadline = now.Add(2 * time.Hour)
	require.NoError(t, s.Subscribe(c.ctx, now, job))
	batch, err := s.Reconcile(c.ctx, now, obs)
	require.NoError(t, err)
	require.Len(t, batch.Fetches, 1)
	fetch := batch.Fetches[0]
	require.NoError(t, first.CheckFetch(c.ctx, first.Epoch(), fetch))

	second := c.replace(t, first)
	require.ErrorIs(t, first.CheckFetch(c.ctx, first.Epoch(), fetch), ErrLeadershipLost)
	require.ErrorIs(t, second.CheckFetch(c.ctx, first.Epoch(), fetch), ErrLeadershipLost)
	require.ErrorIs(t, s.Subscribe(c.ctx, now, job), ErrLeadershipLost)
	s = openShared(t, c.ctx, second.Journal)
	batch, err = s.Reconcile(c.ctx, now, obs)
	require.NoError(t, err)
	require.Empty(t, batch.Fetches)
	require.Equal(t, fetch.ExpiresAt, batch.WakeAt)
	claims, err := s.Checkpoint(c.ctx)
	require.NoError(t, err)
	require.Len(t, claims.Jobs, 2)
	require.Len(t, claims.Blobs, 1)
	require.Equal(t, fetch, *claims.Blobs[0].Fetch)

	// A reconnect can report a surviving fetch. Only verified inventory
	// permits the delivery, and the original generation cannot be reused.
	obs.Fetched = []jobscheduler.FetchResult{{Fetch: fetch}}
	_, err = s.Reconcile(c.ctx, now, obs)
	require.ErrorContains(t, err, "verified source inventory")
	obs.Domain.Nodes["sender"] = planner.Node{Egress: budget, Cached: []planner.Blob{key}}
	batch, err = s.Reconcile(c.ctx, now, obs)
	require.NoError(t, err)
	require.Len(t, batch.Preparing, 1)
	delivery := batch.Preparing[0]
	require.Greater(t, delivery.Generation, fetch.ID)
	require.Equal(t, []string{"a", "b"}, delivery.Receivers)
	require.ErrorIs(t, second.CheckFetch(c.ctx, second.Epoch(), fetch), planner.ErrStaleFetch)
	require.ErrorIs(t, second.CheckCast(c.ctx, second.Epoch(), delivery), planner.ErrStaleDelivery)
	type result struct {
		started bool
		err     error
	}
	starts := make(chan result, 2)
	for range 2 {
		go func() {
			started, err := s.Start(c.ctx, now, delivery, []planner.Blob{key})
			starts <- result{started, err}
		}()
	}
	require.ElementsMatch(t, []result{{started: true}, {started: false}}, []result{<-starts, <-starts})
	require.NoError(t, second.CheckCast(c.ctx, second.Epoch(), delivery))
	altered := delivery
	altered.Receivers = []string{"a"}
	require.ErrorIs(t, second.CheckCast(c.ctx, second.Epoch(), altered), planner.ErrStaleDelivery)

	third := c.replace(t, second)
	require.ErrorIs(t, third.CheckCast(c.ctx, second.Epoch(), delivery), ErrLeadershipLost)
	obs.Finished = []planner.Delivery{delivery}
	_, err = s.Reconcile(c.ctx, now, obs)
	require.ErrorIs(t, err, ErrLeadershipLost)
	s = openShared(t, c.ctx, third.Journal)
	started, err := s.Start(c.ctx, now, delivery, []planner.Blob{key})
	require.NoError(t, err)
	require.False(t, started)
	obs.Finished = nil
	batch, err = s.Reconcile(c.ctx, now, obs)
	require.NoError(t, err)
	require.Empty(t, batch.Preparing)
	require.Equal(t, delivery.ExpiresAt, batch.WakeAt)
	batch, err = s.Reconcile(c.ctx, delivery.ExpiresAt, obs)
	require.NoError(t, err)
	require.Len(t, batch.Preparing, 1)
	retry := batch.Preparing[0]
	require.Greater(t, retry.Generation, delivery.Generation)
	obs.Finished = []planner.Delivery{delivery}
	batch, err = s.Reconcile(c.ctx, delivery.ExpiresAt, obs)
	require.NoError(t, err)
	require.Empty(t, batch.Preparing)
	claims, err = s.Checkpoint(c.ctx)
	require.NoError(t, err)
	require.Len(t, claims.Deliveries, 1)
	require.Equal(t, retry, claims.Deliveries[0].Delivery)
	require.Len(t, claims.Jobs, 1)
	require.Equal(t, "B", claims.Jobs[0].Subscription.ID)
	require.NoError(t, s.MarkRegistered(c.ctx, "B", "a"))
	claims, err = s.Checkpoint(c.ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, claims.Jobs[0].Registered)
	_, stopped, err := s.Cancel(c.ctx, delivery.ExpiresAt, "B")
	require.NoError(t, err)
	require.Equal(t, []planner.Delivery{retry}, stopped)
	claims, err = s.Checkpoint(c.ctx)
	require.NoError(t, err)
	require.Empty(t, claims.Jobs)
	require.Empty(t, claims.Deliveries)
}
