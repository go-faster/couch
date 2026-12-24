package planner

import (
	"cmp"
	"errors"
	"maps"
	"slices"
	"time"
)

// Schedule reconciles the queue at now. Nodes supply verified receiver caches.
// Sources are already verified, authorized source copies outside the staging
// budget. Apply releases before starting the returned fetches. Ready and Failed
// are snapshots. Only Fetches, Expired and Release report changes.
func (q *Queue) Schedule(now time.Time, nodes map[string]Node, sources []Blob) Batch {
	q.subs.mu.Lock()
	defer q.subs.mu.Unlock()
	tasks := q.subs.tasksAt(now, nodes)
	return q.schedule(now, tasks, q.verified(now, tasks, sources), nil)
}

// Use the same availability snapshot for placement and acquisition. A retained
// copy can be reattached only before its retention deadline.
func (q *Queue) verified(now time.Time, tasks []BlobTask, sources []Blob) map[Blob]bool {
	available := make(map[Blob]bool, len(sources))
	for _, key := range sources {
		available[key] = true
	}
	for _, task := range tasks {
		key := task.Descriptor.Blob
		work := q.work[key]
		if work.staged && !work.recovered && (work.retainUntil.IsZero() || now.Before(work.retainUntil)) {
			available[key] = true
		}
	}
	return available
}

func (q *Queue) schedule(now time.Time, tasks []BlobTask, verified, blocked map[Blob]bool) Batch {
	var batch Batch
	for _, pending := range q.pendingStops() {
		if !now.Before(pending.ExpiresAt) {
			q.releaseStop(pending.Descriptor.Blob)
			continue
		}
		batch.Canceled = append(batch.Canceled, pending)
		batch.wake(pending.ExpiresAt)
	}
	// A persisted storage reservation is a hint until the owner confirms
	// the bytes. Release missing copies before dispatching more work.
	for key, work := range q.work {
		if work.recovered {
			work.recovered = false
			if !verified[key] {
				q.bytes -= work.desc.Size
				work.staged = false
				work.retainUntil = time.Time{}
				if q.subs.tasks[key] == nil {
					delete(q.work, key)
				}
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(q.subs.jobs)) {
		deadline := q.subs.jobs[id].job.Deadline
		if !now.Before(deadline) {
			batch.Expired = append(batch.Expired, id)
			q.remove(now, id, &batch.Release)
		} else {
			batch.wake(deadline)
		}
	}

	var pending []candidate
	for _, task := range tasks {
		key := task.Descriptor.Blob
		work := q.work[key]
		if len(task.Missing) == 0 {
			q.stop(now, work, &batch.Release)
			work.resetRetry()
			if work.staged {
				q.retain(now, work, &batch.Release)
			}
			continue
		}
		if !work.retainUntil.IsZero() {
			if !now.Before(work.retainUntil) && !verified[key] {
				q.evict(work, &batch.Release)
			} else {
				work.retainUntil = time.Time{}
			}
		}
		if verified[key] {
			q.stop(now, work, &batch.Release)
			work.resetRetry()
			batch.Ready = append(batch.Ready, task)
			continue
		}
		if blocked[key] || q.stopping[key].ID != 0 {
			continue
		}
		if work.fetch.ID != 0 {
			expiry := work.fetch.ExpiresAt
			if expiry.IsZero() || now.Before(expiry) {
				batch.wake(expiry)
				continue
			}
			batch.Canceled = append(batch.Canceled, work.fetch)
			q.fail(expiry, work, errFetchExpired)
		}
		if work.desc.Size > q.config.MaxBytes {
			batch.Failed = append(batch.Failed, FetchFailure{Task: task, Err: errBlobTooLarge})
			continue
		}
		if work.failed != nil {
			batch.Failed = append(batch.Failed, FetchFailure{Task: task, Err: work.failed})
			continue
		}
		c := q.candidate(now, task, work)
		if now.Before(c.eligibleAt) {
			batch.wake(c.eligibleAt)
			continue
		}
		pending = append(pending, c)
	}
	q.dispatch(now, pending, &batch)
	return batch
}

var (
	errBlobTooLarge = errors.New("blob exceeds the staging byte budget")
	errFetchExpired = errors.New("acquisition lease expired")
)

func (work *queuedBlob) resetRetry() {
	work.attempts = 0
	work.failed = nil
	work.retryAt = time.Time{}
}

func (b *Batch) wake(at time.Time) {
	if !at.IsZero() && (b.WakeAt.IsZero() || at.Before(b.WakeAt)) {
		b.WakeAt = at
	}
}

type candidate struct {
	work       *queuedBlob
	priority   int
	deadline   time.Time
	urgent     bool
	aged       bool
	ageAt      time.Time
	eligibleAt time.Time
}

func (q *Queue) candidate(now time.Time, task BlobTask, work *queuedBlob) candidate {
	ageAt := task.FirstSeen.Add(q.config.MaxWait)
	c := candidate{
		work: work, priority: task.Missing[0].Priority, deadline: task.Missing[0].Deadline,
		urgent: task.Urgent, aged: !now.Before(ageAt), ageAt: ageAt,
	}
	for _, need := range task.Missing[1:] {
		c.priority = max(c.priority, need.Priority)
		if need.Deadline.Before(c.deadline) {
			c.deadline = need.Deadline
		}
	}
	c.eligibleAt = task.FirstSeen.Add(min(q.config.CoalesceWindow, q.config.MaxWait))
	if c.urgent || !c.eligibleAt.Before(c.deadline) {
		c.eligibleAt = task.FirstSeen
	}
	if work.retryAt.After(c.eligibleAt) {
		c.eligibleAt = work.retryAt
	}
	return c
}

func compareCandidate(a, b candidate) int {
	// Once aged, FIFO takes precedence over newly arriving high-priority work.
	if a.aged != b.aged {
		if a.aged {
			return -1
		}
		return 1
	}
	if a.aged {
		return cmp.Compare(a.work.order, b.work.order)
	}
	if a.urgent != b.urgent {
		if a.urgent {
			return -1
		}
		return 1
	}
	return cmp.Or(cmp.Compare(b.priority, a.priority), a.deadline.Compare(b.deadline), cmp.Compare(a.work.order, b.work.order))
}

func (q *Queue) retained(detachedOnly bool) []*queuedBlob {
	var retained []*queuedBlob
	for key, work := range q.work {
		if !work.retainUntil.IsZero() && (!detachedOnly || q.subs.tasks[key] == nil) {
			retained = append(retained, work)
		}
	}
	slices.SortFunc(retained, func(a, b *queuedBlob) int {
		return cmp.Or(a.retainUntil.Compare(b.retainUntil), cmp.Compare(a.order, b.order))
	})
	return retained
}

func (q *Queue) dispatch(now time.Time, pending []candidate, batch *Batch) {
	slices.SortFunc(pending, compareCandidate)
	retained := q.retained(false)
	for len(retained) > 0 && !now.Before(retained[0].retainUntil) {
		q.evict(retained[0], &batch.Release)
		retained = retained[1:]
	}
	// Count reclaimable bytes before evicting any retained blobs.
	available := q.config.MaxBytes - q.bytes
	for _, work := range retained {
		available += work.desc.Size
	}
	for _, c := range pending {
		if q.fetches == q.config.MaxFetches {
			// A full fetch pool cannot dispatch until a slot is freed.
			break
		}
		size := c.work.desc.Size
		if size > available {
			// Leave room for an aged large blob as current work finishes.
			if c.aged {
				break
			}
			batch.wake(c.ageAt)
			continue
		}
		for size > q.config.MaxBytes-q.bytes {
			q.evict(retained[0], &batch.Release)
			retained = retained[1:]
		}
		available -= size
		q.sequence++
		fetch := Fetch{ID: q.sequence, Descriptor: c.work.desc, Source: q.source}
		if q.source.Lease > 0 {
			fetch.ExpiresAt = now.Add(q.source.Lease)
			batch.wake(fetch.ExpiresAt)
		}
		c.work.fetch = fetch
		c.work.attempts++
		q.fetches++
		q.bytes += size
		batch.Fetches = append(batch.Fetches, fetch)
	}
	if len(retained) > 0 {
		batch.wake(retained[0].retainUntil)
	}
}
