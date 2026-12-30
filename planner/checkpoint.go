package planner

import (
	"cmp"
	"maps"
	"slices"
	"time"
)

// Checkpoint contains durable inputs and reservations. The receiver union,
// capacity counters and lookup indexes are derived.
type Checkpoint struct {
	Config          QueueConfig
	Source          Source
	Ingress         Budget
	Sequence        uint64
	Jobs            []JobCheckpoint
	Blobs           []BlobCheckpoint
	Deliveries      []DeliveryCheckpoint
	StoppingFetches []Fetch `json:",omitempty"`
}

// JobCheckpoint preserves a job's independent registration progress.
type JobCheckpoint struct {
	Subscription Subscription
	Submitted    time.Time
	Registered   []string
}

// BlobCheckpoint records the queue position, retry budget and storage claim.
type BlobCheckpoint struct {
	Descriptor  Descriptor
	FirstSeen   time.Time
	Order       uint64
	Fetch       *Fetch `json:",omitempty"`
	Attempts    int
	RetryAt     time.Time
	Failure     string `json:",omitempty"`
	Staged      bool
	RetainUntil time.Time
}

// DeliveryCheckpoint preserves the immutable target set and dispatch phase.
type DeliveryCheckpoint struct {
	Delivery Delivery
	Running  bool
	Stopping bool `json:",omitempty"`
}

// AuthorizesFetch checks the full acquisition claim, including its expiry.
func (c Checkpoint) AuthorizesFetch(now time.Time, fetch Fetch) bool {
	return now.Before(fetch.ExpiresAt) && slices.ContainsFunc(c.Blobs, func(b BlobCheckpoint) bool {
		return b.Fetch != nil && b.Fetch.matches(fetch)
	})
}

// AuthorizesCast checks that this exact delivery has committed its start.
func (c Checkpoint) AuthorizesCast(now time.Time, delivery Delivery) bool {
	return now.Before(delivery.ExpiresAt) && slices.ContainsFunc(c.Deliveries, func(d DeliveryCheckpoint) bool {
		return d.Running && !d.Stopping && d.Delivery.matches(delivery)
	})
}

// Checkpoint returns a detached, deterministic copy of the scheduler state.
func (s *Scheduler) Checkpoint() Checkpoint {
	q := s.queue
	q.subs.mu.RLock()
	defer q.subs.mu.RUnlock()
	state := Checkpoint{Config: q.config, Source: q.source, Ingress: s.ingress, Sequence: q.sequence}
	state.StoppingFetches = q.pendingStops()
	for _, id := range slices.Sorted(maps.Keys(q.subs.jobs)) {
		sub := q.subs.jobs[id]
		job := sub.job
		job.Receivers = slices.Clone(job.Receivers)
		job.Blobs = slices.Clone(job.Blobs)
		state.Jobs = append(state.Jobs, JobCheckpoint{Subscription: job, Submitted: sub.submitted, Registered: slices.Sorted(maps.Keys(sub.registered))})
	}
	for key, work := range q.work {
		blob := BlobCheckpoint{
			Descriptor: work.desc, Order: work.order, Attempts: work.attempts,
			RetryAt: work.retryAt, Staged: work.staged, RetainUntil: work.retainUntil,
		}
		if task := q.subs.tasks[key]; task != nil {
			blob.FirstSeen = task.firstSeen
		}
		if work.fetch.ID != 0 {
			fetch := work.fetch
			blob.Fetch = &fetch
		}
		if work.failed != nil {
			blob.Failure = work.failed.Error()
			if blob.Failure == "" {
				blob.Failure = "acquisition failed"
			}
		}
		state.Blobs = append(state.Blobs, blob)
	}
	slices.SortFunc(state.Blobs, func(a, b BlobCheckpoint) int { return cmp.Compare(a.Order, b.Order) })
	for _, id := range slices.Sorted(maps.Keys(s.active)) {
		d := s.active[id]
		state.Deliveries = append(state.Deliveries, DeliveryCheckpoint{
			Delivery: d.delivery.clone(), Running: d.running, Stopping: d.stopping,
		})
	}
	return state
}

func (q *Queue) pendingStops() []Fetch {
	stops := slices.Collect(maps.Values(q.stopping))
	slices.SortFunc(stops, func(a, b Fetch) int { return cmp.Compare(a.ID, b.ID) })
	return stops
}
