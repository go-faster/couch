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

func queueConfig() planner.QueueConfig {
	return planner.QueueConfig{
		MaxTasks: 8, MaxSubscribers: 4, MaxFetches: 1, MaxBytes: 2 << 20,
		CoalesceWindow: 500 * time.Millisecond, MaxWait: 2 * time.Second,
		Retention: time.Second, MaxRetries: 1, RetryDelay: time.Second,
	}
}

func newQueue(t *testing.T, cfg planner.QueueConfig) *planner.Queue {
	t.Helper()
	q, err := planner.NewQueue(cfg)
	require.NoError(t, err)
	return q
}

func oneFetch(t *testing.T, batch planner.Batch, want planner.Descriptor) planner.Fetch {
	t.Helper()
	require.Len(t, batch.Fetches, 1)
	require.Equal(t, want, batch.Fetches[0].Descriptor)
	return batch.Fetches[0]
}

func TestQueueConfig(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		set  func(*planner.QueueConfig)
	}{
		{"tasks", func(c *planner.QueueConfig) { c.MaxTasks = 0 }},
		{"subscribers", func(c *planner.QueueConfig) { c.MaxSubscribers = 0 }},
		{"fetches", func(c *planner.QueueConfig) { c.MaxFetches = 0 }},
		{"bytes", func(c *planner.QueueConfig) { c.MaxBytes = -1 }},
		{"coalescing", func(c *planner.QueueConfig) { c.CoalesceWindow = -1 }},
		{"aging", func(c *planner.QueueConfig) { c.MaxWait = 0 }},
		{"retention", func(c *planner.QueueConfig) { c.Retention = -1 }},
		{"retries", func(c *planner.QueueConfig) { c.MaxRetries = -1 }},
		{"backoff", func(c *planner.QueueConfig) { c.RetryDelay = -1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := queueConfig()
			tc.set(&cfg)
			_, err := planner.NewQueue(cfg)
			require.Error(t, err)
		})
	}
}

func TestQueueCoalescing(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	q := newQueue(t, cfg)
	x := descriptor("shared")
	a := subscription("A", nodes[:2], x)
	b := subscription("B", nodes[1:3], x)
	require.NoError(t, q.Subscribe(now, a))
	require.NoError(t, q.Subscribe(now.Add(200*time.Millisecond), b))
	at := now.Add(cfg.CoalesceWindow)
	batch := q.Schedule(at.Add(-time.Millisecond), nil, nil)
	require.Empty(t, batch.Fetches)
	require.Equal(t, at, batch.WakeAt)
	fetch := oneFetch(t, q.Schedule(at, nil, nil), x)

	c := subscription("C", nodes[2:4], x)
	c.Urgent = true
	require.NoError(t, q.Subscribe(at, c))
	require.Empty(t, q.Schedule(at, nil, nil).Fetches)
	require.Empty(t, q.Cancel(at, "A"))
	require.NoError(t, q.Complete(at, fetch, nil))
	inventory := map[string]planner.Node{"vm02": {Cached: []planner.Blob{x.Blob}}}
	batch = q.Schedule(at, inventory, nil)
	require.Len(t, batch.Ready, 1)
	require.Equal(t, []string{"B", "C"}, batch.Ready[0].Subscribers)
	require.Equal(t, nodes[2:4], receivers(batch.Ready[0]))
	require.True(t, batch.Ready[0].Urgent)
	require.Empty(t, q.Cancel(at, "C"))
	batch = q.Schedule(at, inventory, nil)
	require.Equal(t, nodes[2:3], receivers(batch.Ready[0]))
	require.False(t, batch.Ready[0].Urgent)
	inventory["vm03"] = inventory["vm02"]
	require.Empty(t, q.Schedule(at, inventory, nil).Ready)
	require.NoError(t, q.MarkRegistered("B", "vm02"))
	status, ok := q.Status("B", inventory)
	require.True(t, ok)
	require.False(t, status.Complete)
	require.NoError(t, q.MarkRegistered("B", "vm03"))
	status, _ = q.Status("B", inventory)
	require.True(t, status.Complete)
	require.Equal(t, []planner.Blob{x.Blob}, q.Schedule(at.Add(cfg.Retention), inventory, nil).Evicted)
}

func TestQueueBypass(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		urgent   bool
		deadline time.Duration
	}{
		{name: "urgent", urgent: true, deadline: time.Minute},
		{name: "deadline", deadline: 500 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := newQueue(t, queueConfig())
			x := descriptor("shared")
			require.NoError(t, q.Subscribe(now, subscription("A", nodes[:1], x)))
			b := subscription("B", nodes[1:2], x)
			b.Urgent = tc.urgent
			b.Deadline = now.Add(tc.deadline)
			at := now.Add(100 * time.Millisecond)
			require.NoError(t, q.Subscribe(at, b))
			oneFetch(t, q.Schedule(at, nil, nil), x)
		})
	}
}

func TestQueueOrdering(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.CoalesceWindow = 0
	cfg.MaxFetches = 5
	cfg.MaxBytes = 5 << 20
	q := newQueue(t, cfg)
	for _, id := range []string{"first", "second", "early", "high", "urgent"} {
		job := subscription(id, nodes[:1], descriptor(id))
		switch id {
		case "early":
			job.Deadline = now.Add(10 * time.Second)
		case "high":
			job.Priority = 1
		case "urgent":
			job.Urgent = true
		}
		require.NoError(t, q.Subscribe(now, job))
	}
	batch := q.Schedule(now, nil, nil)
	require.Len(t, batch.Fetches, 5)
	for i, id := range []string{"urgent", "high", "early", "first", "second"} {
		require.Equal(t, descriptor(id), batch.Fetches[i].Descriptor)
	}
}

func TestQueueAging(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.CoalesceWindow = 0
	cfg.MaxWait = 3 * time.Second
	cfg.Retention = 0
	q := newQueue(t, cfg)
	rare, base := descriptor("rare"), descriptor("base")
	rare.Size = cfg.MaxBytes
	require.NoError(t, q.Subscribe(now, subscription("rare", nodes[:1], rare)))
	for i := range 3 {
		at := now.Add(time.Duration(i) * time.Second)
		job := subscription(fmt.Sprint(i), nodes[:1], base)
		job.Urgent = true
		require.NoError(t, q.Subscribe(at, job))
		fetch := oneFetch(t, q.Schedule(at, nil, nil), base)
		require.NoError(t, q.Complete(at, fetch, nil))
		q.Cancel(at, job.ID)
	}
	at := now.Add(cfg.MaxWait)
	job := subscription("next", nodes[:1], base)
	job.Urgent = true
	require.NoError(t, q.Subscribe(at, job))
	oneFetch(t, q.Schedule(at, nil, nil), rare)
}

func TestQueueBytePressure(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.CoalesceWindow = 0
	cfg.MaxFetches = 2
	q := newQueue(t, cfg)
	large, small := descriptor("large"), descriptor("small")
	large.Size = cfg.MaxBytes
	require.NoError(t, q.Subscribe(now, subscription("active", nodes[:1], small)))
	fetch := oneFetch(t, q.Schedule(now, nil, nil), small)
	require.NoError(t, q.Subscribe(now, subscription("large", nodes[:1], large)))
	at := now.Add(cfg.MaxWait)
	require.NoError(t, q.Subscribe(at, subscription("new", nodes[:1], descriptor("new"))))
	// The spare slot must stay idle so the aged large layer can fit next.
	require.Empty(t, q.Schedule(at, nil, nil).Fetches)
	require.NoError(t, q.Complete(at, fetch, nil))
	require.Empty(t, q.Schedule(at, nil, nil).Fetches)
	inventory := map[string]planner.Node{"vm01": {Cached: []planner.Blob{small.Blob}}}
	batch := q.Schedule(at, inventory, nil)
	require.Equal(t, []planner.Blob{small.Blob}, batch.Evicted)
	oneFetch(t, batch, large)
}

func TestQueueFetchLimit(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.CoalesceWindow = 0
	q := newQueue(t, cfg)
	x, y := descriptor("x"), descriptor("y")
	require.NoError(t, q.Subscribe(now, subscription("A", nodes[:1], x)))
	require.NoError(t, q.Subscribe(now, subscription("B", nodes[:1], y)))
	fetch := oneFetch(t, q.Schedule(now, nil, nil), x)
	require.Empty(t, q.Schedule(now, nil, nil).Fetches)
	batch := q.Schedule(now, nil, []planner.Blob{x.Blob})
	require.Equal(t, []planner.Fetch{fetch}, batch.Canceled)
	require.Len(t, batch.Ready, 1)
	oneFetch(t, batch, y)
	require.ErrorIs(t, q.Complete(now, fetch, nil), planner.ErrStaleFetch)
}

func TestQueueAdmission(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.MaxTasks = 2
	cfg.MaxSubscribers = 1
	q := newQueue(t, cfg)
	x, y, z := descriptor("x"), descriptor("y"), descriptor("z")
	a := subscription("A", nodes[:1], x)
	require.NoError(t, q.Subscribe(now, a))
	require.NoError(t, q.Subscribe(now, a))
	require.ErrorIs(t, q.Subscribe(now, subscription("B", nodes[:1], y, x)), planner.ErrQueueFull)
	require.ErrorIs(t, q.Subscribe(now, subscription("B", nodes[:1], y, z)), planner.ErrQueueFull)
	_, ok := q.Status("B", nil)
	require.False(t, ok)
	require.NoError(t, q.Subscribe(now, subscription("B", nodes[:1], z)))
	a.Urgent = true
	require.Error(t, q.Subscribe(now, a))
}

func TestQueueExpiryAndCancellation(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.MaxFetches = 2
	cfg.CoalesceWindow = 0
	q := newQueue(t, cfg)
	x, y := descriptor("x"), descriptor("y")
	a := subscription("A", nodes[:1], x, y)
	a.Deadline = now.Add(time.Second)
	require.NoError(t, q.Subscribe(now, a))
	batch := q.Schedule(now, nil, nil)
	require.Len(t, batch.Fetches, 2)
	require.Equal(t, a.Deadline, batch.WakeAt)
	require.NoError(t, q.Subscribe(now, subscription("B", nodes[1:2], x)))
	batch = q.Schedule(a.Deadline, nil, nil)
	require.Equal(t, []string{"A"}, batch.Expired)
	require.Empty(t, batch.Fetches)
	require.Len(t, batch.Canceled, 1)
	old := batch.Canceled[0]
	require.Equal(t, y, old.Descriptor)
	require.NoError(t, q.Subscribe(a.Deadline, subscription("C", nodes[:1], y)))
	fresh := oneFetch(t, q.Schedule(a.Deadline, nil, nil), y)
	require.ErrorIs(t, q.Complete(a.Deadline, old, nil), planner.ErrStaleFetch)
	require.Equal(t, []planner.Fetch{fresh}, q.Cancel(a.Deadline, "C").Canceled)
	require.ErrorIs(t, q.Complete(a.Deadline, fresh, nil), planner.ErrStaleFetch)
	release := q.Cancel(a.Deadline, "B")
	require.Len(t, release.Canceled, 1)
	require.Equal(t, x, release.Canceled[0].Descriptor)
	require.Zero(t, q.Schedule(a.Deadline, nil, nil).WakeAt)
}

func TestQueueRetries(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.CoalesceWindow = 0
	q := newQueue(t, cfg)
	x := descriptor("x")
	job := subscription("A", nodes[:1], x)
	require.NoError(t, q.Subscribe(now, job))
	fetch := oneFetch(t, q.Schedule(now, nil, nil), x)
	failure := errors.New("source unavailable")
	require.NoError(t, q.Complete(now, fetch, failure))
	at := now.Add(cfg.RetryDelay)
	b := subscription("B", nodes[1:2], x)
	b.Urgent = true
	require.NoError(t, q.Subscribe(now, b))
	batch := q.Schedule(at.Add(-time.Millisecond), nil, nil)
	require.Empty(t, batch.Fetches)
	require.Equal(t, at, batch.WakeAt)
	retry := oneFetch(t, q.Schedule(at, nil, nil), x)
	require.ErrorIs(t, q.Complete(at, fetch, nil), planner.ErrStaleFetch)
	require.NoError(t, q.Complete(at, retry, failure))
	require.NoError(t, q.Subscribe(at, job))
	batch = q.Schedule(at.Add(10*time.Second), nil, nil)
	require.Empty(t, batch.Fetches)
	require.Len(t, batch.Failed, 1)
	require.ErrorIs(t, batch.Failed[0].Err, failure)
	require.Equal(t, nodes[:2], receivers(batch.Failed[0].Task))
	at = at.Add(10 * time.Second)
	require.NoError(t, q.Subscribe(at, subscription("C", nodes[2:3], x)))
	oneFetch(t, q.Schedule(at, nil, nil), x)
}

func TestQueueRetainedSource(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.MaxTasks = 1
	cfg.CoalesceWindow = 0
	q := newQueue(t, cfg)
	x := descriptor("x")
	require.NoError(t, q.Subscribe(now, subscription("A", nodes[:1], x)))
	fetch := oneFetch(t, q.Schedule(now, nil, nil), x)
	require.NoError(t, q.Complete(now, fetch, nil))
	require.Empty(t, q.Cancel(now, "A"))
	at := now.Add(cfg.Retention / 2)
	require.NoError(t, q.Subscribe(at, subscription("B", nodes[1:2], x)))
	batch := q.Schedule(at, nil, nil)
	require.Empty(t, batch.Fetches)
	require.Len(t, batch.Ready, 1)
	require.Equal(t, nodes[1:2], receivers(batch.Ready[0]))
	require.Empty(t, q.Cancel(at, "B"))
	require.Equal(t, at.Add(cfg.Retention), q.Schedule(at, nil, nil).WakeAt)
	at = at.Add(cfg.Retention)
	require.NoError(t, q.Subscribe(at, subscription("C", nodes[:1], x)))
	batch = q.Schedule(at, nil, nil)
	require.Equal(t, []planner.Blob{x.Blob}, batch.Evicted)
	oneFetch(t, batch, x)
}

func TestQueueRetentionLimit(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.MaxTasks = 1
	cfg.CoalesceWindow = 0
	q := newQueue(t, cfg)
	x, y := descriptor("x"), descriptor("y")
	require.NoError(t, q.Subscribe(now, subscription("A", nodes[:1], x)))
	fetch := oneFetch(t, q.Schedule(now, nil, nil), x)
	require.NoError(t, q.Complete(now, fetch, nil))
	q.Cancel(now, "A")
	require.NoError(t, q.Subscribe(now, subscription("B", nodes[:1], y)))
	fetch = oneFetch(t, q.Schedule(now, nil, nil), y)
	require.NoError(t, q.Complete(now, fetch, nil))
	require.Equal(t, []planner.Blob{x.Blob}, q.Cancel(now, "B").Evicted)
}

func TestQueueVerifiedSource(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	q := newQueue(t, cfg)
	x := descriptor("x")
	x.Size = cfg.MaxBytes + 1
	require.NoError(t, q.Subscribe(now, subscription("A", nodes[:1], x)))
	other := x.Blob
	other.Scope = "other"
	batch := q.Schedule(now, nil, []planner.Blob{other})
	require.Empty(t, batch.Ready)
	require.Len(t, batch.Failed, 1)
	batch = q.Schedule(now, nil, []planner.Blob{x.Blob})
	require.Empty(t, batch.Failed)
	require.Empty(t, batch.Fetches)
	require.Len(t, batch.Ready, 1)
}

func TestQueueConcurrentScheduling(t *testing.T) {
	t.Parallel()

	cfg := queueConfig()
	cfg.CoalesceWindow = 0
	cfg.MaxFetches = 2
	q := newQueue(t, cfg)
	x := descriptor("x")
	require.NoError(t, q.Subscribe(now, subscription("A", nodes[:1], x)))
	var wg sync.WaitGroup
	var batches [8]planner.Batch
	for i := range batches {
		wg.Go(func() {
			batches[i] = q.Schedule(now, nil, nil)
		})
	}
	wg.Wait()
	var fetches []planner.Fetch
	for _, batch := range batches {
		fetches = append(fetches, batch.Fetches...)
	}
	require.Len(t, fetches, 1)
	require.Equal(t, x, fetches[0].Descriptor)
}
