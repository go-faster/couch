package planner

import (
	"errors"
	"fmt"
	"time"
)

// QueueConfig sets admission and staging limits for one source.
type QueueConfig struct {
	MaxTasks       int   // Live blobs, plus up to this many detached retained blobs.
	MaxSubscribers int   // Jobs per blob.
	MaxFetches     int   // Concurrent acquisitions.
	MaxBytes       int64 // Reserved and staged bytes combined.
	CoalesceWindow time.Duration
	MaxWait        time.Duration // Age at which FIFO overrides priority.
	Retention      time.Duration // Time to keep unused staged bytes.
	MaxRetries     int           // Additional attempts after the first fetch.
	RetryDelay     time.Duration
}

// ErrQueueFull indicates that admitting a job would exceed a queue limit.
var ErrQueueFull = errors.New("shared blob queue is full")

// ErrStaleFetch indicates a completion for a canceled or superseded fetch.
var ErrStaleFetch = errors.New("fetch is no longer active")

// Fetch identifies a staging reservation. ID is its generation. The scheduler
// also assigns a source, ingress rate and lease. A standalone queue leaves
// these fields zero.
type Fetch struct {
	ID         uint64
	Descriptor Descriptor
	Source     Source
	ExpiresAt  time.Time
}

// Release reports work the caller can stop or evict.
type Release struct {
	Canceled []Fetch
	Evicted  []Blob
}

// Batch describes the next fetches and current delivery candidates.
// WakeAt is the next time-driven change. A zero value means no timer is needed.
type Batch struct {
	Fetches []Fetch
	Ready   []BlobTask
	Failed  []FetchFailure
	Expired []string
	Release
	WakeAt time.Time
}

// FetchFailure reports an exhausted retry budget or a blob too large to stage.
type FetchFailure struct {
	Task BlobTask
	Err  error
}

type queuedBlob struct {
	desc        Descriptor
	order       uint64
	fetch       Fetch
	attempts    int
	retryAt     time.Time
	failed      error
	staged      bool
	recovered   bool
	retainUntil time.Time
}

// Queue coalesces subscriptions and bounds local acquisition. The caller
// drives time in nondecreasing order, supplies verified inventory, and
// executes the returned work. Schedule at each WakeAt to process timers.
type Queue struct {
	config   QueueConfig
	source   Source
	subs     Subscriptions // Its mutex protects the entire queue.
	work     map[Blob]*queuedBlob
	stopping map[Blob]Fetch
	sequence uint64
	fetches  int
	bytes    int64
}

// NewQueue constructs an empty staging queue.
func NewQueue(config QueueConfig) (*Queue, error) {
	if config.MaxTasks <= 0 || config.MaxSubscribers <= 0 || config.MaxFetches <= 0 || config.MaxBytes < 0 {
		return nil, errors.New("queue limits require positive task, subscriber and fetch counts and a nonnegative byte budget")
	}
	if config.CoalesceWindow < 0 || config.MaxWait <= 0 || config.Retention < 0 || config.MaxRetries < 0 || config.RetryDelay < 0 {
		return nil, errors.New("invalid queue timing or retry policy")
	}
	return &Queue{config: config, work: make(map[Blob]*queuedBlob)}, nil
}

// Subscribe admits a whole job or leaves the queue unchanged. A replay of
// an identical subscription consumes no additional capacity. A new job
// joining a failed blob starts a fresh retry budget for that blob.
func (q *Queue) Subscribe(now time.Time, job Subscription) error {
	job, err := normalize(job)
	if err != nil {
		return err
	}
	q.subs.mu.Lock()
	defer q.subs.mu.Unlock()
	if q.subs.jobs[job.ID] != nil {
		return q.subs.subscribe(now, job)
	}
	added := 0
	for _, desc := range job.Blobs {
		if work := q.work[desc.Blob]; work != nil && work.desc != desc {
			return fmt.Errorf("conflicting descriptor for blob %v", desc.Blob)
		}
		if task := q.subs.tasks[desc.Blob]; task == nil {
			added++
		} else if len(task.jobs) >= q.config.MaxSubscribers {
			return fmt.Errorf("%w: subscriber limit for %v", ErrQueueFull, desc.Blob)
		}
	}
	if added > q.config.MaxTasks-len(q.subs.tasks) {
		return fmt.Errorf("%w: task limit", ErrQueueFull)
	}
	if err := q.subs.subscribe(now, job); err != nil {
		return err
	}
	for _, desc := range job.Blobs {
		work := q.work[desc.Blob]
		if work == nil {
			work = &queuedBlob{desc: desc}
			q.work[desc.Blob] = work
		}
		if len(q.subs.tasks[desc.Blob].jobs) == 1 {
			q.sequence++
			work.order = q.sequence
		}
		if work.failed != nil {
			work.resetRetry()
		}
	}
	return nil
}

// Status evaluates the independent completion policy of one subscribed job.
func (q *Queue) Status(id string, nodes map[string]Node) (JobStatus, bool) {
	return q.subs.Status(id, nodes)
}

// MarkRegistered records a verified runtime registration for a job target.
func (q *Queue) MarkRegistered(id, receiver string) error {
	return q.subs.MarkRegistered(id, receiver)
}

// Cancel removes one subscriber. Only orphaned fetches are canceled.
func (q *Queue) Cancel(now time.Time, id string) Release {
	q.subs.mu.Lock()
	defer q.subs.mu.Unlock()
	var release Release
	q.remove(now, id, &release)
	return release
}

func (q *Queue) remove(now time.Time, id string, release *Release) {
	for _, key := range q.subs.cancel(id) {
		work := q.work[key]
		q.stop(now, work, release)
		if work.staged {
			q.retain(now, work, release)
		} else {
			delete(q.work, key)
		}
	}
	// Bound detached metadata even for zero-byte blobs.
	if excess := len(q.work) - len(q.subs.tasks) - q.config.MaxTasks; excess > 0 {
		for _, work := range q.retained(true)[:excess] {
			q.evict(work, release)
		}
	}
}

// Complete releases the fetch slot. A nil error certifies that the caller
// verified the descriptor and committed the bytes to the staging store.
func (q *Queue) Complete(now time.Time, fetch Fetch, err error) error {
	q.subs.mu.Lock()
	defer q.subs.mu.Unlock()
	work := q.work[fetch.Descriptor.Blob]
	if work == nil || work.fetch.ID == 0 || !work.fetch.matches(fetch) ||
		(!fetch.ExpiresAt.IsZero() && !now.Before(fetch.ExpiresAt)) {
		return ErrStaleFetch
	}
	task := q.subs.tasks[fetch.Descriptor.Blob]
	if !q.subs.live(now, task) {
		return ErrStaleFetch
	}
	if err == nil {
		q.releaseFetch(work)
		work.staged = true
		work.resetRetry()
	} else {
		q.fail(now, work, err)
	}
	return nil
}

func (f Fetch) matches(other Fetch) bool {
	return f.ID == other.ID && f.Source == other.Source && f.Descriptor == other.Descriptor &&
		f.ExpiresAt.Equal(other.ExpiresAt)
}

func (q *Queue) fail(now time.Time, work *queuedBlob, err error) {
	q.releaseFetch(work)
	q.bytes -= work.desc.Size
	if work.attempts > q.config.MaxRetries {
		work.failed = err
	} else {
		work.retryAt = now.Add(q.config.RetryDelay)
	}
}

func (q *Queue) stop(now time.Time, work *queuedBlob, release *Release) {
	if work.fetch.ID == 0 {
		return
	}
	release.Canceled = append(release.Canceled, work.fetch)
	if now.Before(work.fetch.ExpiresAt) {
		// A dispatched acquisition may still be writing. Keep its slot
		// and space until the owner acknowledges the stop or the lease ends.
		q.stopping[work.desc.Blob] = work.fetch
		work.fetch = Fetch{}
	} else {
		q.releaseFetch(work)
		q.bytes -= work.desc.Size
	}
	work.resetRetry()
}

func (q *Queue) releaseStop(key Blob) {
	q.fetches--
	q.bytes -= q.stopping[key].Descriptor.Size
	delete(q.stopping, key)
}

func (q *Queue) releaseFetch(work *queuedBlob) {
	q.fetches--
	work.fetch = Fetch{}
}

func (q *Queue) retain(now time.Time, work *queuedBlob, release *Release) {
	if work.retainUntil.IsZero() {
		work.retainUntil = now.Add(q.config.Retention)
	}
	if !now.Before(work.retainUntil) {
		q.evict(work, release)
	}
}

func (q *Queue) evict(work *queuedBlob, release *Release) {
	key := work.desc.Blob
	release.Evicted = append(release.Evicted, key)
	q.bytes -= work.desc.Size
	work.staged = false
	work.retainUntil = time.Time{}
	if q.subs.tasks[key] == nil {
		delete(q.work, key)
	}
}
