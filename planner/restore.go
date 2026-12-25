package planner

import (
	"errors"
	"fmt"
	"time"
)

// RestoreScheduler rebuilds the indexes and reservations. The first pass
// must supply fresh verified inventory for previously staged copies.
func RestoreScheduler(state Checkpoint) (*Scheduler, error) {
	s, err := NewScheduler(state.Config, state.Source, state.Ingress)
	if err != nil {
		return nil, err
	}
	q := s.queue
	for _, job := range state.Jobs {
		id := job.Subscription.ID
		if q.subs.jobs[id] != nil {
			return nil, fmt.Errorf("duplicate subscription %q", id)
		}
		if err := s.Subscribe(job.Submitted, job.Subscription); err != nil {
			return nil, fmt.Errorf("restore subscription %q: %w", id, err)
		}
		for _, receiver := range job.Registered {
			if err := s.MarkRegistered(id, receiver); err != nil {
				return nil, err
			}
		}
	}
	q.sequence = state.Sequence
	used := make(map[uint64]bool)
	claim := func(id uint64) bool {
		if id == 0 || id > state.Sequence || used[id] {
			return false
		}
		used[id] = true
		return true
	}
	q.work = make(map[Blob]*queuedBlob)
	for _, blob := range state.Blobs {
		if !claim(blob.Order) || (blob.Fetch != nil && !claim(blob.Fetch.ID)) {
			return nil, errors.New("invalid or duplicate acquisition generation")
		}
		if err := q.restoreBlob(blob); err != nil {
			return nil, fmt.Errorf("restore blob %v: %w", blob.Descriptor.Blob, err)
		}
	}
	if len(q.work)-len(q.subs.tasks) > q.config.MaxTasks {
		return nil, errors.New("too many retained blobs")
	}
	for key := range q.subs.tasks {
		if q.work[key] == nil {
			return nil, fmt.Errorf("missing queued blob %v", key)
		}
	}
	for _, fetch := range state.StoppingFetches {
		key := fetch.Descriptor.Blob
		if !claim(fetch.ID) || fetch.Source != q.source || fetch.ExpiresAt.IsZero() ||
			fetch.Descriptor.validate() != nil || q.stopping[key].ID != 0 ||
			q.fetches >= q.config.MaxFetches || fetch.Descriptor.Size > q.config.MaxBytes-q.bytes {
			return nil, errors.New("invalid stopping acquisition")
		}
		if work := q.work[key]; work != nil && (work.fetch.ID != 0 || work.staged || work.desc != fetch.Descriptor) {
			return nil, errors.New("conflicting stopping acquisition")
		}
		q.stopping[key] = fetch
		q.fetches++
		q.bytes += fetch.Descriptor.Size
	}
	channels := make(map[string]bool)
	receivers := make(map[demandKey]bool)
	for _, item := range state.Deliveries {
		d := item.Delivery
		if !claim(d.Generation) || d.Channel == "" || channels[d.Channel] ||
			d.Distributor != q.source.Owner || d.BitsPerSecond == 0 ||
			len(d.Receivers) == 0 || !d.Blob.valid() || d.ExpiresAt.IsZero() ||
			(item.Stopping && !item.Running) || (!item.Stopping && !s.authorized(time.Time{}, d)) {
			return nil, fmt.Errorf("invalid delivery generation %d", d.Generation)
		}
		if work := q.work[d.Blob]; work != nil && work.fetch.ID != 0 {
			return nil, errors.New("delivery overlaps acquisition")
		}
		channels[d.Channel] = true
		for _, id := range d.Receivers {
			key := demandKey{blob: d.Blob, receiver: id}
			if id == "" || id == d.Distributor || receivers[key] {
				return nil, fmt.Errorf("invalid or duplicate receiver claim %q", id)
			}
			receivers[key] = true
		}
		s.active[d.Generation] = deliveryState{
			delivery: d.clone(), running: item.Running, stopping: item.Stopping, recovered: true,
		}
	}
	return s, nil
}

func (q *Queue) restoreBlob(blob BlobCheckpoint) error {
	desc := blob.Descriptor
	key := desc.Blob
	if err := desc.validate(); err != nil {
		return err
	}
	if q.work[key] != nil || blob.Attempts < 0 || blob.Attempts > 0 && blob.Attempts-1 > q.config.MaxRetries {
		return errors.New("duplicate blob or invalid retry count")
	}
	if task := q.subs.tasks[key]; task != nil {
		if task.descriptor != desc || blob.FirstSeen.IsZero() {
			return errors.New("inconsistent descriptor or queue time")
		}
		task.firstSeen = blob.FirstSeen
	} else if !blob.Staged || blob.RetainUntil.IsZero() || !blob.FirstSeen.IsZero() {
		return errors.New("orphaned reservation")
	}
	work := &queuedBlob{
		desc: desc, order: blob.Order, attempts: blob.Attempts, retryAt: blob.RetryAt,
		staged: blob.Staged, recovered: blob.Staged, retainUntil: blob.RetainUntil,
	}
	if blob.Fetch != nil {
		f := *blob.Fetch
		if f.Source != q.source || f.Descriptor != desc || f.ExpiresAt.IsZero() ||
			blob.Staged || blob.Attempts == 0 || blob.Failure != "" || q.fetches >= q.config.MaxFetches {
			return errors.New("invalid acquisition")
		}
		work.fetch = f
		q.fetches++
	}
	if blob.Failure != "" {
		if blob.Staged || blob.Attempts <= q.config.MaxRetries {
			return errors.New("invalid terminal acquisition")
		}
		work.failed = errors.New(blob.Failure)
	}
	if !blob.Staged && !blob.RetainUntil.IsZero() {
		return errors.New("retention without staged bytes")
	}
	if blob.Staged || blob.Fetch != nil {
		if desc.Size > q.config.MaxBytes-q.bytes {
			return errors.New("staging budget exceeded")
		}
		q.bytes += desc.Size
	}
	q.work[key] = work
	return nil
}
