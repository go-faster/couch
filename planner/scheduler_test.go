package planner_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/planner"
)

func source() planner.Source {
	return planner.Source{
		Owner: "sender", Locality: "lan", Origin: "registry",
		Rate: 100_000_000, Lease: 5 * time.Second,
	}
}

func newScheduler(t *testing.T, cfg planner.QueueConfig) *planner.Scheduler {
	t.Helper()
	s, err := planner.NewScheduler(cfg, source(), planner.Budget{BitsPerSecond: 1_000_000_000, Slots: 4})
	require.NoError(t, err)
	return s
}

func domain() planner.Snapshot {
	budget := planner.Budget{BitsPerSecond: 2 * streamRate, Slots: 2}
	d := planner.Snapshot{
		Rate: streamRate,
		Nodes: map[string]planner.Node{
			"sender": {Egress: budget},
		},
		Channels: map[string]planner.Channel{
			"lan": {Distributor: "sender", Reachable: paths(nodes[:]...)},
		},
	}
	for _, id := range nodes {
		d.Nodes[id] = planner.Node{Ingress: budget}
	}
	return d
}

func schedule(t *testing.T, s *planner.Scheduler, at time.Time, d planner.Snapshot, blobs ...planner.Descriptor) planner.ScheduleBatch {
	t.Helper()
	wire := make(map[planner.Blob]uint64)
	for _, x := range blobs {
		wire[x.Blob] = uint64(x.Size) + 1024
	}
	batch, err := s.Schedule(at, d, wire)
	require.NoError(t, err)
	return batch
}

func prepareOne(t *testing.T, batch planner.ScheduleBatch, receivers ...string) planner.Delivery {
	t.Helper()
	require.Empty(t, batch.Fetches)
	require.Len(t, batch.Preparing, 1)
	d := batch.Preparing[0]
	require.Equal(t, receivers, d.Receivers)
	return d
}

func cache(d planner.Snapshot, id string, x planner.Descriptor) {
	node := d.Nodes[id]
	node.Cached = append(node.Cached, x.Blob)
	d.Nodes[id] = node
}

func TestSchedulerSharedLifecycle(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	s := newScheduler(t, cfg)
	d := domain()
	x := descriptor("shared")
	sender := d.Nodes["sender"]
	sender.Origin = []planner.Blob{x.Blob}
	d.Nodes["sender"] = sender
	subscribe := func(at time.Time, id string, targets ...string) {
		t.Helper()
		require.NoError(t, s.Subscribe(at, subscription(id, targets, x)))
	}

	subscribe(now, "A", "vm01")
	subscribe(now, "B", "vm01", "vm02")
	batch := schedule(t, s, now, d, x)
	require.Empty(t, batch.Fetches)
	require.Empty(t, batch.Preparing)
	at := now.Add(cfg.CoalesceWindow)
	batch = schedule(t, s, at, d, x)
	fetch := oneFetch(t, batch.Batch, x)
	require.Equal(t, source(), fetch.Source)
	require.Equal(t, at.Add(source().Lease), fetch.ExpiresAt)
	require.Equal(t, fetch.ExpiresAt, batch.WakeAt)
	require.Empty(t, batch.Preparing)

	subscribe(at, "C", "vm03")
	batch = schedule(t, s, at, d, x)
	require.Empty(t, batch.Fetches)
	require.Empty(t, batch.Preparing)
	release, stopped := s.Cancel(at, "A")
	require.Empty(t, release)
	require.Empty(t, stopped)
	require.NoError(t, s.Complete(at, fetch, nil))
	first := prepareOne(t, schedule(t, s, at, d, x), nodes[:3]...)
	require.Equal(t, x.Blob, first.Blob)
	require.Equal(t, source().Owner, first.Distributor)
	require.Greater(t, first.Generation, fetch.ID)

	subscribe(at, "D", "vm03", "vm04")
	batch = schedule(t, s, at, d, x)
	require.Empty(t, batch.Preparing)
	require.Empty(t, batch.Fetches)
	require.Equal(t, planner.InFlight, batch.Decisions[2].Disposition)
	require.Equal(t, planner.Deferred, batch.Decisions[3].Disposition)
	started, err := s.Start(at, first)
	require.NoError(t, err)
	require.True(t, started)
	started, err = s.Start(at, first)
	require.NoError(t, err)
	require.False(t, started)
	subscribe(at, "E", "vm05")
	batch = schedule(t, s, at, d, x)
	require.Empty(t, batch.Preparing)
	require.Equal(t, nodes[:3], first.Receivers)

	for _, id := range first.Receivers {
		cache(d, id, x)
	}
	require.NoError(t, s.Finish(at, first))
	second := prepareOne(t, schedule(t, s, at, d, x), "vm04", "vm05")
	require.NoError(t, s.MarkRegistered("C", "vm03"))
	status, ok := s.Status("C", d.Nodes)
	require.True(t, ok)
	require.True(t, status.Complete)
	status, _ = s.Status("D", d.Nodes)
	require.False(t, status.Complete)
	for _, id := range second.Receivers {
		cache(d, id, x)
	}
	require.NoError(t, s.Finish(at, second))
	batch = schedule(t, s, at, d, x)
	require.Empty(t, batch.Preparing)
	require.Empty(t, batch.Fetches)
	for _, id := range []string{"B", "C", "D", "E"} {
		release, stopped := s.Cancel(at, id)
		require.Empty(t, release)
		require.Empty(t, stopped)
	}
	subscribe(at.Add(cfg.Retention/2), "F", "vm06")
	prepareOne(t, schedule(t, s, at.Add(cfg.Retention/2), d, x), "vm06")
}

func TestSchedulerConcurrentOwners(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.CoalesceWindow = 0
	cfg.MaxSubscribers = 32
	s := newScheduler(t, cfg)
	x := descriptor("shared")
	d := domain()
	wire := map[planner.Blob]uint64{x.Blob: uint64(x.Size)}
	var wg sync.WaitGroup
	var batches [32]planner.ScheduleBatch
	var errs [32]error
	for i := range batches {
		wg.Go(func() {
			job := subscription(fmt.Sprint(i), nodes[i%len(nodes):i%len(nodes)+1], x)
			if err := s.Subscribe(now, job); err != nil {
				errs[i] = err
				return
			}
			batches[i], errs[i] = s.Schedule(now, d, wire)
		})
	}
	wg.Wait()
	var fetches []planner.Fetch
	for i, batch := range batches {
		require.NoError(t, errs[i])
		require.Empty(t, batch.Preparing)
		fetches = append(fetches, batch.Fetches...)
	}
	require.Len(t, fetches, 1)
	require.NoError(t, s.Complete(now, fetches[0], nil))
	for i := range batches {
		wg.Go(func() {
			batches[i], errs[i] = s.Schedule(now, d, wire)
		})
	}
	wg.Wait()
	var casts []planner.Delivery
	for i, batch := range batches {
		require.NoError(t, errs[i])
		require.Empty(t, batch.Fetches)
		casts = append(casts, batch.Preparing...)
	}
	require.Len(t, casts, 1)
	require.Equal(t, nodes[:], casts[0].Receivers)
}

func TestSchedulerAcquisitionFailure(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.CoalesceWindow = 0
	s := newScheduler(t, cfg)
	d := domain()
	x := descriptor("x")
	require.NoError(t, s.Subscribe(now, subscription("A", nodes[:1], x)))
	fetch := oneFetch(t, schedule(t, s, now, d, x).Batch, x)
	forged := fetch
	forged.Source.Locality = "another"
	require.ErrorIs(t, s.Complete(now, forged, nil), planner.ErrStaleFetch)
	require.NoError(t, s.Complete(now, fetch, errors.New("verification failed")))
	batch := schedule(t, s, now, d, x)
	require.Empty(t, batch.Ready)
	require.Empty(t, batch.Preparing)
	require.Empty(t, batch.Fetches)
	at := now.Add(cfg.RetryDelay)
	require.Equal(t, at, batch.WakeAt)
	retry := oneFetch(t, schedule(t, s, at, d, x).Batch, x)
	require.Greater(t, retry.ID, fetch.ID)
	require.ErrorIs(t, s.Complete(at, fetch, nil), planner.ErrStaleFetch)
	require.ErrorIs(t, s.Complete(retry.ExpiresAt, retry, nil), planner.ErrStaleFetch)
	batch = schedule(t, s, retry.ExpiresAt, d, x)
	require.Equal(t, []planner.Fetch{retry}, batch.Canceled)
	require.Len(t, batch.Failed, 1)
	require.Empty(t, batch.Preparing)
	require.Empty(t, batch.Ready)
	cache(d, "sender", x)
	prepareOne(t, schedule(t, s, retry.ExpiresAt, d, x), "vm01")
}

func TestSchedulerAcquisitionLimits(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		ingress planner.Budget
	}{
		{"bandwidth", planner.Budget{BitsPerSecond: 199_999_999, Slots: 2}},
		{"slots", planner.Budget{BitsPerSecond: 1_000_000_000, Slots: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := queueConfig()
			cfg.CoalesceWindow = 0
			cfg.MaxFetches = 2
			s, err := planner.NewScheduler(cfg, source(), tc.ingress)
			require.NoError(t, err)
			d := domain()
			x, y := descriptor("x"), descriptor("y")
			y.Blob = x.Blob
			y.Blob.Scope = "other"
			require.NoError(t, s.Subscribe(now, subscription("A", nodes[:1], x)))
			require.NoError(t, s.Subscribe(now, subscription("B", nodes[:1], y)))
			fetch := oneFetch(t, schedule(t, s, now, d, x, y).Batch, x)
			require.NoError(t, s.Complete(now, fetch, nil))
			batch := schedule(t, s, now, d, x, y)
			oneFetch(t, batch.Batch, y)
			require.Len(t, batch.Preparing, 1)
			require.Equal(t, x.Blob, batch.Preparing[0].Blob)
			release, stopped := s.Cancel(now, "B")
			require.Equal(t, batch.Fetches, release.Canceled)
			require.Empty(t, stopped)
			require.ErrorIs(t, s.Complete(now, batch.Fetches[0], nil), planner.ErrStaleFetch)
		})
	}
}

func TestSchedulerDeliveryRetry(t *testing.T) {
	t.Parallel()

	s := newScheduler(t, queueConfig())
	d := domain()
	x := descriptor("x")
	require.NoError(t, s.Subscribe(now, subscription("A", nodes[:2], x)))
	at := now.Add(queueConfig().CoalesceWindow)
	fetch := oneFetch(t, schedule(t, s, at, d, x).Batch, x)
	require.NoError(t, s.Complete(at, fetch, nil))
	first := prepareOne(t, schedule(t, s, at, d, x), nodes[:2]...)
	forged := first
	forged.Receivers = []string{"vm01", "vm03"}
	_, err := s.Start(at, forged)
	require.ErrorIs(t, err, planner.ErrStaleDelivery)
	started, err := s.Start(at, first)
	require.NoError(t, err)
	require.True(t, started)
	cache(d, "vm01", x)
	require.NoError(t, s.Finish(at, first))
	retry := prepareOne(t, schedule(t, s, at, d, x), "vm02")
	require.Greater(t, retry.Generation, first.Generation)
	require.ErrorIs(t, s.Finish(at, first), planner.ErrStaleDelivery)
	_, err = s.Start(at, first)
	require.ErrorIs(t, err, planner.ErrStaleDelivery)
	require.Empty(t, schedule(t, s, at, d, x).Preparing)
	cache(d, "vm02", x)
	batch := schedule(t, s, at, d, x)
	require.Equal(t, []planner.Delivery{retry}, batch.Stopped)
	require.Empty(t, batch.Preparing)
	_, err = s.Start(at, retry)
	require.ErrorIs(t, err, planner.ErrStaleDelivery)
}

func TestSchedulerDisjointWaves(t *testing.T) {
	t.Parallel()

	s := newScheduler(t, queueConfig())
	d := domain()
	d.Channels["second"] = d.Channels["lan"]
	x := descriptor("x")
	cache(d, "sender", x)
	require.NoError(t, s.Subscribe(now, subscription("A", nodes[:2], x)))
	first := prepareOne(t, schedule(t, s, now, d, x), nodes[:2]...)
	started, err := s.Start(now, first)
	require.NoError(t, err)
	require.True(t, started)
	require.NoError(t, s.Subscribe(now, subscription("B", nodes[1:3], x)))
	second := prepareOne(t, schedule(t, s, now, d, x), "vm03")
	require.NotEqual(t, first.Channel, second.Channel)
	require.NoError(t, s.Finish(now, first))
	cache(d, "vm01", x)
	retry := prepareOne(t, schedule(t, s, now, d, x), "vm02")
	require.Equal(t, first.Channel, retry.Channel)
	require.ErrorIs(t, s.Finish(now, first), planner.ErrStaleDelivery)
	require.NoError(t, s.Finish(now, second))
}

func TestSchedulerSourceLoss(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.CoalesceWindow = 0
	s := newScheduler(t, cfg)
	d := domain()
	x := descriptor("x")
	cache(d, "sender", x)
	require.NoError(t, s.Subscribe(now, subscription("A", nodes[:1], x)))
	first := prepareOne(t, schedule(t, s, now, d, x), "vm01")
	sender := d.Nodes["sender"]
	sender.Cached = nil
	d.Nodes["sender"] = sender
	batch := schedule(t, s, now, d, x)
	require.Equal(t, []planner.Delivery{first}, batch.Stopped)
	require.Empty(t, batch.Preparing)
	oneFetch(t, batch.Batch, x)
	_, err := s.Start(now, first)
	require.ErrorIs(t, err, planner.ErrStaleDelivery)
}

func TestSchedulerExpiredSubscriber(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.CoalesceWindow = 0
	s := newScheduler(t, cfg)
	d := domain()
	x := descriptor("x")
	a := subscription("A", nodes[:1], x)
	a.Deadline = now.Add(time.Second)
	require.NoError(t, s.Subscribe(now, a))
	fetch := oneFetch(t, schedule(t, s, now, d, x).Batch, x)
	require.ErrorIs(t, s.Complete(a.Deadline, fetch, nil), planner.ErrStaleFetch)
	batch := schedule(t, s, a.Deadline, d, x)
	require.Equal(t, []planner.Fetch{fetch}, batch.Canceled)
	require.Empty(t, batch.Preparing)
}

func TestSchedulerDeliveryExpiry(t *testing.T) {
	t.Parallel()

	s := newScheduler(t, queueConfig())
	d := domain()
	x := descriptor("x")
	cache(d, "sender", x)
	a := subscription("A", nodes[:1], x)
	a.Deadline = now.Add(time.Second)
	require.NoError(t, s.Subscribe(now, a))
	require.NoError(t, s.Subscribe(now, subscription("B", nodes[:2], x)))
	first := prepareOne(t, schedule(t, s, now, d, x), nodes[:2]...)
	require.Equal(t, a.Deadline, first.ExpiresAt)
	_, err := s.Start(a.Deadline, first)
	require.ErrorIs(t, err, planner.ErrStaleDelivery)
	batch := schedule(t, s, a.Deadline, d, x)
	require.Equal(t, []string{"A"}, batch.Expired)
	require.Equal(t, []planner.Delivery{first}, batch.Stopped)
	retry := prepareOne(t, batch, nodes[:2]...)
	require.Greater(t, retry.Generation, first.Generation)
	require.ErrorIs(t, s.Finish(a.Deadline, first), planner.ErrStaleDelivery)
}

func TestSchedulerDeliveryCancellation(t *testing.T) {
	t.Parallel()

	s := newScheduler(t, queueConfig())
	d := domain()
	x := descriptor("x")
	cache(d, "sender", x)
	require.NoError(t, s.Subscribe(now, subscription("A", nodes[:2], x)))
	require.NoError(t, s.Subscribe(now, subscription("B", nodes[:1], x)))
	require.NoError(t, s.Subscribe(now, subscription("C", nodes[1:2], x)))
	first := prepareOne(t, schedule(t, s, now, d, x), nodes[:2]...)
	_, stopped := s.Cancel(now, "A")
	require.Empty(t, stopped)
	_, stopped = s.Cancel(now, "C")
	require.Equal(t, []planner.Delivery{first}, stopped)
	_, err := s.Start(now, first)
	require.ErrorIs(t, err, planner.ErrStaleDelivery)
	retry := prepareOne(t, schedule(t, s, now, d, x), "vm01")
	_, stopped = s.Cancel(now, "B")
	require.Equal(t, []planner.Delivery{retry}, stopped)
	require.Empty(t, schedule(t, s, now, d, x).Preparing)
}

func TestSchedulerInvalidInput(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.CoalesceWindow = 0
	_, err := planner.NewScheduler(cfg, planner.Source{}, planner.Budget{})
	require.Error(t, err)
	_, err = planner.NewScheduler(cfg, source(), planner.Budget{Slots: 1, BitsPerSecond: 1})
	require.Error(t, err)
	s := newScheduler(t, cfg)
	x := descriptor("x")
	require.NoError(t, s.Subscribe(now, subscription("A", nodes[:1], x)))
	d := domain()
	d.Rate = 0
	_, err = s.Schedule(now, d, nil)
	require.Error(t, err)
	d = domain()
	fetch := oneFetch(t, schedule(t, s, now, d, x).Batch, x)
	require.NoError(t, s.Complete(now, fetch, nil))
	_, err = s.Schedule(now, d, nil)
	require.Error(t, err)
	prepareOne(t, schedule(t, s, now, d, x), "vm01")
}
