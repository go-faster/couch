package jobs

import (
	"context"
	"crypto/rand"
	"errors"
	"regexp"
	"slices"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/go-faster/couch/internal/mtls"
)

var (
	validKey       = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,128}$`)
	errInvalidKey  = errors.New("expected one idempotency key of 1 to 128 letters, digits, dots, underscores or hyphens")
	errKeyConflict = errors.New("idempotency key already used for a different request")
	errReplay      = errors.New("submission already admitted")
)

func submissionKey(ctx context.Context, values []string) (string, error) {
	if len(values) == 0 {
		return "", nil
	}
	if len(values) != 1 || !validKey.MatchString(values[0]) {
		return "", errInvalidKey
	}
	return mtls.OperatorID(ctx) + ":" + values[0], nil
}

func sameRequest(a, b Request) bool {
	return a.Image == b.Image && a.Platform == b.Platform && a.Registry == b.Registry &&
		slices.Equal(a.Agents, b.Agents)
}

func (s *Service) enqueue(ctx context.Context, req Request, key string) (string, error) {
	s.journalMu.Lock()
	defer s.journalMu.Unlock()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := s.reconcileAdmission(ctx); err != nil {
		return "", err
	}
	if key != "" {
		s.mu.Lock()
		for _, entry := range s.jobs {
			if entry.key == key {
				s.mu.Unlock()
				if !sameRequest(entry.status.Request, req) {
					return "", errKeyConflict
				}
				return entry.status.ID, nil
			}
		}
		s.mu.Unlock()
	}
	if len(s.queue) >= queueCapacity {
		return "", errQueueFull
	}
	record := Record{Key: key, Status: Status{ID: rand.Text(), Phase: Queued, Request: req}}
	entry := &job{key: key, status: record.Status, record: record,
		prepared: make(chan struct{}), parent: trace.SpanContextFromContext(ctx)}
	if s.journal != nil {
		// Once admission starts, finish reconciling the write even if the
		// submitting client disconnects. UpdateJournal bounds this work.
		var submitted bool
		err := UpdateJournal(context.WithoutCancel(ctx), s.journal, func(state *Checkpoint) error {
			if state.Shared != nil {
				return errors.New("journal belongs to a shared scheduler")
			}
			queued := 0
			for _, persisted := range state.Jobs {
				if key != "" && persisted.Key == key {
					if !sameRequest(persisted.Status.Request, req) {
						return errKeyConflict
					}
					record = persisted
					return errReplay
				}
				if persisted.Status.Phase == Queued {
					queued++
				}
			}
			if queued >= queueCapacity {
				return errQueueFull
			}
			state.Jobs = append(state.Jobs, record)
			submitted = true
			return nil
		})
		if err != nil && !errors.Is(err, errReplay) {
			if submitted {
				s.pending = entry
				select {
				case s.recover <- struct{}{}:
				default:
				}
			}
			return "", err
		}
		if record.Status.Phase != Queued {
			return record.Status.ID, nil
		}
		entry.status, entry.record = record.Status, record
	}
	s.publish(entry)
	return record.Status.ID, nil
}

func (s *Service) publish(entry *job) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs[entry.status.ID] = entry
	entry.enqueued = time.Now()
	s.queue <- entry
}

// reconcileAdmission runs with journalMu held, before any later admission.
// If the record is absent, a versioned write fences a delayed original save.
func (s *Service) reconcileAdmission(ctx context.Context) error {
	entry := s.pending
	if entry == nil {
		return nil
	}
	err := UpdateJournal(ctx, s.journal, func(state *Checkpoint) error {
		for _, record := range state.Jobs {
			if record.Status.ID == entry.status.ID {
				if record.Status.Phase != Queued || record.Key != entry.key || !sameRequest(record.Status.Request, entry.status.Request) {
					return errors.New("pending admission changed in journal")
				}
				return errReplay
			}
		}
		return nil
	})
	if errors.Is(err, errReplay) {
		s.publish(entry)
	} else if err != nil {
		return err
	}
	s.pending = nil
	return nil
}

// An idle worker must recover a committed job even if no client resubmits it.
func (s *Service) retryAdmission(ctx context.Context) {
	for ctx.Err() == nil {
		s.journalMu.Lock()
		err := s.reconcileAdmission(ctx)
		s.journalMu.Unlock()
		if err == nil {
			return
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
