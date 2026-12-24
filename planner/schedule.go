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
	var batch Batch
	for _, id := range slices.Sorted(maps.Keys(q.subs.jobs)) {
		deadline := q.subs.jobs[id].job.Deadline
		if !now.Before(deadline) {
			batch.Expired = append(batch.Expired, id)
			q.remove(now, id, &batch.Release)
		} else {
			batch.wake(deadline)
		}
	}

	available := make(map[Blob]bool, len(sources))
	for _, key := range sources {
		available[key] = true
	}
	var pending []candidate
	for _, task := range q.subs.tasksAt(now, nodes) {
		key := task.Descriptor.Blob
		work := q.work[key]
		if len(task.Missing) == 0 {
			q.stop(work, &batch.Release)
			work.resetRetry()
			if work.staged {
				q.retain(now, work, &batch.Release)
			}
			continue
		}
		if !work.retainUntil.IsZero() {
			if !now.Before(work.retainUntil) {
				q.evict(work, &batch.Release)
			} else {
				work.retainUntil = time.Time{}
			}
		}
		if work.staged || available[key] {
			q.stop(work, &batch.Release)
			work.resetRetry()
			batch.Ready = append(batch.Ready, task)
			continue
		}
		if work.fetchID != 0 {
			continue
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
		if !c.aged {
			batch.wake(task.FirstSeen.Add(q.config.MaxWait))
		}
		pending = append(pending, c)
	}
	q.dispatch(now, pending, &batch)
	return batch
}

var errBlobTooLarge = errors.New("blob exceeds the staging byte budget")

func (work *queuedBlob) resetRetry() {
	work.attempts = 0
	work.failed = nil
	work.retryAt = time.Time{}
}

func (b *Batch) wake(at time.Time) {
	if b.WakeAt.IsZero() || at.Before(b.WakeAt) {
		b.WakeAt = at
	}
}

type candidate struct {
	work       *queuedBlob
	priority   int
	deadline   time.Time
	urgent     bool
	aged       bool
	eligibleAt time.Time
}

func (q *Queue) candidate(now time.Time, task BlobTask, work *queuedBlob) candidate {
	ageAt := task.FirstSeen.Add(q.config.MaxWait)
	c := candidate{
		work: work, priority: task.Missing[0].Priority, deadline: task.Missing[0].Deadline,
		urgent: task.Urgent, aged: !now.Before(ageAt),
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
			break
		}
		size := c.work.desc.Size
		if size > available {
			// Leave room for an aged large blob as current work finishes.
			if c.aged {
				break
			}
			continue
		}
		for size > q.config.MaxBytes-q.bytes {
			q.evict(retained[0], &batch.Release)
			retained = retained[1:]
		}
		available -= size
		q.sequence++
		c.work.fetchID = q.sequence
		c.work.attempts++
		q.fetches++
		q.bytes += size
		batch.Fetches = append(batch.Fetches, Fetch{ID: q.sequence, Descriptor: c.work.desc})
	}
	if len(retained) > 0 {
		batch.wake(retained[0].retainUntil)
	}
}
