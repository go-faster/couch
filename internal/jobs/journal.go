package jobs

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

// ErrConflict means another writer changed the journal before the save.
var ErrConflict = errors.New("job journal version conflict")

// Journal atomically replaces a versioned snapshot of the coordinator's jobs.
type Journal interface {
	Load(context.Context) (Checkpoint, error)
	Save(context.Context, Checkpoint) error
}

// Checkpoint is the durable state of one serial scheduling authority.
type Checkpoint struct {
	Version string   `json:"-"`
	Jobs    []Record `json:"jobs"`
}

// Record describes an admitted job and its current assignment, if any.
type Record struct {
	Status  Status      `json:"status"`
	Attempt *Assignment `json:"attempt,omitempty"`
	Runs    int         `json:"runs,omitempty"`
}

// Assignment reserves the serial distributor and its ordered blob sessions.
type Assignment struct {
	ID        string    `json:"id"`
	ExpiresAt time.Time `json:"expires_at"`
	RateMiB   int       `json:"rate_mib"`
	Blobs     []Blob    `json:"blobs"`
}

// Blob identifies a blob session in a durable assignment.
type Blob struct {
	Digest     string `json:"digest"`
	Size       int64  `json:"size"`
	Group      string `json:"group"`
	TransferID string `json:"transfer_id"`
}

const maxRuns = 2

// NewDurable restores the job queue and reservations before accepting work.
func NewDurable(ctx context.Context, timeout time.Duration, prepare func(context.Context, Request) (*Delivery, error), journal Journal) (*Service, error) {
	s := New(timeout, prepare)
	s.journal = journal
	state, err := journal.Load(ctx)
	if err != nil {
		return nil, fmt.Errorf("restore jobs: %w", err)
	}
	var active *job
	var pending []*job
	for _, record := range state.Jobs {
		status := record.Status
		if _, exists := s.jobs[status.ID]; exists || status.ID == "" {
			return nil, fmt.Errorf("duplicate or empty persisted job ID %q", status.ID)
		}
		if err := status.Request.validate(); err != nil {
			return nil, fmt.Errorf("invalid persisted job %s: %w", status.ID, err)
		}
		entry := &job{status: status, prepared: make(chan struct{}), record: record}
		s.jobs[status.ID] = entry
		switch status.Phase {
		case Queued:
			if record.Attempt != nil || record.Runs != 0 {
				return nil, fmt.Errorf("queued job %s has an assignment", status.ID)
			}
			pending = append(pending, entry)
		case Running:
			if active != nil || record.Attempt == nil || record.Attempt.ID == "" ||
				record.Attempt.ExpiresAt.IsZero() || len(record.Attempt.Blobs) == 0 ||
				record.Runs < 1 || record.Runs > maxRuns {
				return nil, fmt.Errorf("invalid running assignment for job %s", status.ID)
			}
			attempts := interruptedAttempt(status.Attempts, record.Attempt.ID)
			entry.status.Attempts = attempts
			entry.record.Status.Attempts = attempts
			active = entry
		case Complete, Failed:
			close(entry.prepared)
			s.history = append(s.history, status.ID)
		default:
			return nil, fmt.Errorf("unknown persisted job phase %q", status.Phase)
		}
	}
	if len(pending) > queueCapacity || len(s.history) > historyLimit {
		return nil, errors.New("persisted jobs exceed service limits")
	}
	if active != nil {
		s.queue <- active
	}
	for _, entry := range pending {
		s.queue <- entry
	}
	return s, nil
}

func updateJournal(ctx context.Context, journal Journal, mutate func(*Checkpoint) error) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for range 5 {
		state, err := journal.Load(ctx)
		if err != nil {
			return err
		}
		if err := mutate(&state); err != nil {
			return err
		}
		if err := journal.Save(ctx, state); !errors.Is(err, ErrConflict) {
			return err
		}
	}
	return ErrConflict
}

func (s *Service) admit(ctx context.Context, record Record) error {
	if s.journal == nil {
		return nil
	}
	return updateJournal(ctx, s.journal, func(state *Checkpoint) error {
		queued := 0
		for _, persisted := range state.Jobs {
			if persisted.Status.ID == record.Status.ID {
				return errors.New("job ID already exists")
			}
			if persisted.Status.Phase == Queued {
				queued++
			}
		}
		if queued >= queueCapacity {
			return errQueueFull
		}
		state.Jobs = append(state.Jobs, record)
		return nil
	})
}

func (s *Service) saveRecord(ctx context.Context, prior, next Record) error {
	if s.journal == nil {
		return nil
	}
	return updateJournal(ctx, s.journal, func(state *Checkpoint) error {
		var found bool
		for i, record := range state.Jobs {
			if record.Status.ID == prior.Status.ID {
				if record.Status.Phase != prior.Status.Phase || attemptID(record.Attempt) != attemptID(prior.Attempt) {
					return fmt.Errorf("job %s changed before assignment update", prior.Status.ID)
				}
				state.Jobs[i], found = next, true
			} else if next.Attempt != nil && record.Status.Phase == Running {
				return fmt.Errorf("job %s already owns the distributor", record.Status.ID)
			}
		}
		if !found {
			return fmt.Errorf("job %s disappeared from the journal", prior.Status.ID)
		}
		pruneHistory(state)
		return nil
	})
}

func attemptID(a *Assignment) string {
	if a == nil {
		return ""
	}
	return a.ID
}

func pruneHistory(state *Checkpoint) {
	terminal := 0
	for _, record := range state.Jobs {
		if record.Status.Phase == Complete || record.Status.Phase == Failed {
			terminal++
		}
	}
	state.Jobs = slices.DeleteFunc(state.Jobs, func(record Record) bool {
		if terminal > historyLimit && (record.Status.Phase == Complete || record.Status.Phase == Failed) {
			terminal--
			return true
		}
		return false
	})
}

func (s *Service) completeRecord(ctx context.Context, entry *job, phase Phase, attempts []AttemptReport, jobErr error) error {
	if s.journal == nil {
		return nil
	}
	next := entry.record
	next.Status.Phase = phase
	next.Status.Attempts = attempts
	if jobErr != nil {
		next.Status.Error = jobErr.Error()
		if len(next.Status.Error) > 1024 {
			next.Status.Error = next.Status.Error[:1024]
		}
	}
	next.Attempt = nil
	return s.saveRecord(ctx, entry.record, next)
}

func waitForExpiry(ctx context.Context, expires time.Time) error {
	timer := time.NewTimer(time.Until(expires))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func sameBlobs(previous, next []Blob) bool {
	return slices.EqualFunc(previous, next, func(a, b Blob) bool {
		return a.Digest == b.Digest && a.Size == b.Size
	})
}
