// Package jobscheduler commits shared scheduling decisions to a durable journal.
package jobscheduler

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/planner"
)

// Scheduler commits shared work before returning commands. Use a dedicated
// journal and one scheduling authority per source locality.
type Scheduler struct {
	journal jobs.Journal
	mu      sync.Mutex
	commit  string
	changed chan struct{}
}

// OpenScheduler initializes an empty journal or checks the existing claims
// and configuration. It never replaces a serial journal or resets generations.
func OpenScheduler(ctx context.Context, journal jobs.Journal, config planner.QueueConfig, source planner.Source, ingress planner.Budget) (*Scheduler, error) {
	initial, err := planner.NewScheduler(config, source, ingress)
	if err != nil {
		return nil, err
	}
	want := initial.Checkpoint()
	s := &Scheduler{journal: journal, changed: make(chan struct{}, 1)}
	s.commit, err = jobs.CommitJournal(ctx, journal, func(state *jobs.Checkpoint) error {
		if len(state.Jobs) != 0 {
			return errors.New("journal contains serial jobs")
		}
		if state.Shared == nil {
			state.Shared = &want
		} else {
			if state.Shared.Source != want.Source || state.Shared.Config != want.Config || state.Shared.Ingress != want.Ingress {
				return errors.New("shared scheduler configuration changed")
			}
			if _, err := planner.RestoreScheduler(*state.Shared); err != nil {
				return fmt.Errorf("restore scheduler: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Scheduler) load(state jobs.Checkpoint) (*planner.Scheduler, error) {
	if state.Shared == nil || len(state.Jobs) != 0 || state.Commit == "" || state.Commit != s.commit {
		return nil, errors.New("shared scheduler journal changed outside this authority")
	}
	return planner.RestoreScheduler(*state.Shared)
}

// Checkpoint returns current claims for matching against node reports.
func (s *Scheduler) Checkpoint(ctx context.Context) (planner.Checkpoint, error) {
	claims, _, err := s.checkpoint(ctx)
	return claims, err
}

func (s *Scheduler) checkpoint(ctx context.Context) (claims planner.Checkpoint, commit string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state, err := s.journal.Load(ctx)
	if err != nil {
		return planner.Checkpoint{}, "", err
	}
	p, err := s.load(state)
	if err != nil {
		return planner.Checkpoint{}, "", err
	}
	return p.Checkpoint(), s.commit, nil
}

// update reconstructs a private candidate on each CAS retry. The caller only
// sees its commands once the journal confirms that exact update.
func (s *Scheduler) update(ctx context.Context, apply func(*planner.Scheduler) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	commit, err := jobs.CommitJournal(ctx, s.journal, func(state *jobs.Checkpoint) error {
		p, err := s.load(*state)
		if err != nil {
			return err
		}
		if err := apply(p); err != nil {
			return err
		}
		next := p.Checkpoint()
		state.Shared = &next
		return nil
	})
	if err != nil {
		return err
	}
	s.commit = commit
	return nil
}

// Notify wakes a blocked Run after a new observation or job change. Multiple
// notifications coalesce into one reconciliation against current state.
func (s *Scheduler) Notify() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

// Subscribe admits a job, preserving an identical replay's progress.
func (s *Scheduler) Subscribe(ctx context.Context, now time.Time, job planner.Subscription) error {
	err := s.update(ctx, func(p *planner.Scheduler) error {
		return p.Subscribe(now, job)
	})
	if err == nil {
		s.Notify()
	}
	return err
}

// Cancel removes one subscriber and returns only the affected work.
func (s *Scheduler) Cancel(ctx context.Context, now time.Time, id string) (planner.Release, []planner.Delivery, error) {
	var release planner.Release
	var stopped []planner.Delivery
	err := s.update(ctx, func(p *planner.Scheduler) error {
		release, stopped = p.Cancel(now, id)
		return nil
	})
	if err != nil {
		return planner.Release{}, nil, err
	}
	s.Notify()
	return release, stopped, nil
}

// Start commits the transition to running before permitting a cast.
func (s *Scheduler) Start(ctx context.Context, now time.Time, delivery planner.Delivery, verified []planner.Blob) (bool, error) {
	var started bool
	err := s.update(ctx, func(p *planner.Scheduler) error {
		var err error
		started, err = p.StartVerified(now, delivery, verified)
		return err
	})
	if err != nil || !started {
		return false, err
	}
	if err := jobs.CheckAuthority(ctx, s.journal); err != nil {
		return false, err
	}
	if !time.Now().Before(delivery.ExpiresAt) {
		s.Notify()
		return false, planner.ErrStaleDelivery
	}
	return true, nil
}

// MarkRegistered persists independent job registration progress.
func (s *Scheduler) MarkRegistered(ctx context.Context, id, receiver string) error {
	return s.update(ctx, func(p *planner.Scheduler) error {
		return p.MarkRegistered(id, receiver)
	})
}
