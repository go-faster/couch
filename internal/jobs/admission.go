package jobs

import (
	"context"
	"crypto/rand"
	"errors"
	"regexp"
	"slices"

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
	s.mu.Lock()
	defer s.mu.Unlock()
	if key != "" {
		for _, entry := range s.jobs {
			if entry.key == key {
				if !sameRequest(entry.status.Request, req) {
					return "", errKeyConflict
				}
				return entry.status.ID, nil
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	record := Record{Key: key, Status: Status{ID: rand.Text(), Phase: Queued, Request: req}}
	if s.journal != nil {
		// Once admission starts, finish reconciling the write even if the
		// submitting client disconnects. UpdateJournal bounds this work.
		s.journalMu.Lock()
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
			if queued >= queueCapacity || len(s.queue) >= queueCapacity {
				return errQueueFull
			}
			state.Jobs = append(state.Jobs, record)
			return nil
		})
		s.journalMu.Unlock()
		if err != nil && !errors.Is(err, errReplay) {
			return "", err
		}
		if record.Status.Phase != Queued {
			return record.Status.ID, nil
		}
	}
	if len(s.queue) >= queueCapacity {
		return "", errQueueFull
	}
	entry := &job{
		key: key, status: record.Status, record: record,
		prepared: make(chan struct{}), parent: trace.SpanContextFromContext(ctx),
	}
	s.queue <- entry
	s.jobs[record.Status.ID] = entry
	return record.Status.ID, nil
}
