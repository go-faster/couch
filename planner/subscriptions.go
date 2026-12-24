package planner

import (
	"cmp"
	_ "crypto/sha256" // Register the v1 digest algorithm with go-digest.
	"errors"
	"fmt"
	"mime"
	"slices"
	"sync"
	"time"

	"github.com/opencontainers/go-digest"
)

// Descriptor describes the exact bytes of a scoped blob by canonical digest.
type Descriptor struct {
	Blob      Blob
	Size      int64
	MediaType string
}

// Subscription binds a job to its authorized receiver set and immutable blobs.
// MinComplete defaults to all receivers. RequireRegistration separates image
// registration from verified content availability.
type Subscription struct {
	ID                  string
	Receivers           []string
	Blobs               []Descriptor
	Priority            int
	Urgent              bool
	Deadline            time.Time
	MinComplete         int
	RequireRegistration bool
}

type subscriber struct {
	job        Subscription
	submitted  time.Time
	registered map[string]bool
}

type task struct {
	descriptor Descriptor
	firstSeen  time.Time
	jobs       map[string]struct{}
}

// Subscriptions indexes shared work without taking ownership of cached bytes.
// The zero value is usable. Callers supply authorized jobs and verified inventory.
// Job IDs must be unique across the lifetime of the coordinator.
type Subscriptions struct {
	mu    sync.RWMutex
	jobs  map[string]*subscriber
	tasks map[Blob]*task
}

func (s *Subscriptions) live(now time.Time, task *task) bool {
	for id := range task.jobs {
		if now.Before(s.jobs[id].job.Deadline) {
			return true
		}
	}
	return false
}

// Subscribe admits a job atomically. Replaying the same job preserves progress.
func (s *Subscriptions) Subscribe(now time.Time, job Subscription) error {
	job, err := normalize(job)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.subscribe(now, job)
}

func (s *Subscriptions) subscribe(now time.Time, job Subscription) error {
	if old := s.jobs[job.ID]; old != nil {
		if sameSubscription(old.job, job) {
			return nil
		}
		return fmt.Errorf("job %q already has a different subscription", job.ID)
	}
	if now.IsZero() || !now.Before(job.Deadline) {
		return errors.New("subscription requires a planning time before its deadline")
	}
	for _, desc := range job.Blobs {
		if existing := s.tasks[desc.Blob]; existing != nil && existing.descriptor != desc {
			return fmt.Errorf("conflicting descriptor for blob %v", desc.Blob)
		}
	}
	if s.jobs == nil {
		s.jobs = make(map[string]*subscriber)
		s.tasks = make(map[Blob]*task)
	}
	s.jobs[job.ID] = &subscriber{job: job, submitted: now.UTC(), registered: make(map[string]bool)}
	for _, desc := range job.Blobs {
		work := s.tasks[desc.Blob]
		if work == nil {
			work = &task{descriptor: desc, firstSeen: now.UTC(), jobs: make(map[string]struct{})}
			s.tasks[desc.Blob] = work
		}
		work.jobs[job.ID] = struct{}{}
	}
	return nil
}

func normalize(job Subscription) (Subscription, error) {
	if job.ID == "" || len(job.Receivers) == 0 || len(job.Blobs) == 0 || job.Deadline.IsZero() {
		return Subscription{}, errors.New("subscription requires a job ID, receivers, blobs and deadline")
	}
	if job.MinComplete < 0 || job.MinComplete > len(job.Receivers) {
		return Subscription{}, errors.New("minimum completion exceeds receiver count or is negative")
	}
	if job.MinComplete == 0 {
		job.MinComplete = len(job.Receivers)
	}
	job.Deadline = job.Deadline.UTC()
	job.Receivers = slices.Clone(job.Receivers)
	slices.Sort(job.Receivers)
	for i, receiver := range job.Receivers {
		if receiver == "" || (i > 0 && receiver == job.Receivers[i-1]) {
			return Subscription{}, fmt.Errorf("empty or duplicate receiver %q", receiver)
		}
	}
	job.Blobs = slices.Clone(job.Blobs)
	slices.SortFunc(job.Blobs, func(a, b Descriptor) int {
		return cmp.Compare(a.Blob.Digest, b.Blob.Digest)
	})
	for i, desc := range job.Blobs {
		if desc.Blob.Scope != job.Blobs[0].Blob.Scope {
			return Subscription{}, fmt.Errorf("invalid or out-of-scope descriptor for blob %v", desc.Blob)
		}
		if err := desc.validate(); err != nil {
			return Subscription{}, err
		}
		if i > 0 && desc.Blob == job.Blobs[i-1].Blob && desc != job.Blobs[i-1] {
			return Subscription{}, fmt.Errorf("conflicting descriptor for blob %v", desc.Blob)
		}
	}
	job.Blobs = slices.Compact(job.Blobs)
	return job, nil
}

func (desc Descriptor) validate() error {
	if !desc.Blob.valid() || desc.Size < 0 {
		return fmt.Errorf("invalid descriptor for blob %v", desc.Blob)
	}
	if err := digest.Digest(desc.Blob.Digest).Validate(); err != nil {
		return fmt.Errorf("invalid blob digest %q: %w", desc.Blob.Digest, err)
	}
	if _, _, err := mime.ParseMediaType(desc.MediaType); err != nil {
		return fmt.Errorf("invalid media type for blob %v: %w", desc.Blob, err)
	}
	return nil
}

func sameSubscription(a, b Subscription) bool {
	return a.Priority == b.Priority && a.Urgent == b.Urgent && a.Deadline.Equal(b.Deadline) &&
		a.MinComplete == b.MinComplete && a.RequireRegistration == b.RequireRegistration &&
		slices.Equal(a.Receivers, b.Receivers) && slices.Equal(a.Blobs, b.Blobs)
}

// Cancel removes one subscriber and returns blobs with no remaining subscribers.
// The caller can release orphaned work according to its retention policy.
func (s *Subscriptions) Cancel(id string) []Blob {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cancel(id)
}

func (s *Subscriptions) cancel(id string) []Blob {
	sub := s.jobs[id]
	if sub == nil {
		return nil
	}
	delete(s.jobs, id)
	var orphaned []Blob
	for _, desc := range sub.job.Blobs {
		work := s.tasks[desc.Blob]
		delete(work.jobs, id)
		if len(work.jobs) == 0 {
			delete(s.tasks, desc.Blob)
			orphaned = append(orphaned, desc.Blob)
		}
	}
	return orphaned
}

// MarkRegistered records a verified runtime registration for this job only.
func (s *Subscriptions) MarkRegistered(id, receiver string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub := s.jobs[id]
	if sub == nil {
		return fmt.Errorf("unknown job %q", id)
	}
	if _, ok := slices.BinarySearch(sub.job.Receivers, receiver); !ok {
		return fmt.Errorf("receiver %q is not a target of job %q", receiver, id)
	}
	sub.registered[receiver] = true
	return nil
}
