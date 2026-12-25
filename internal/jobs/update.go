package jobs

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"
)

// UpdateJournal applies an optimistic update. The caller serializes writes
// within one scheduling authority. Mutate may run again on a fresh snapshot
// after a conflict and must have no external effects.
func UpdateJournal(ctx context.Context, journal Journal, mutate func(*Checkpoint) error) error {
	_, err := CommitJournal(ctx, journal, mutate)
	return err
}

// CommitJournal returns the exact confirmed commit ID to the scheduling owner.
func CommitJournal(ctx context.Context, journal Journal, mutate func(*Checkpoint) error) (string, error) {
	commit := rand.Text()
	if err := commitJournal(ctx, journal, commit, mutate); err != nil {
		return "", err
	}
	return commit, nil
}

func commitJournal(ctx context.Context, journal Journal, commit string, mutate func(*Checkpoint) error) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var (
		pending bool
		version string
		last    error
	)
	for attempt := range 5 {
		if attempt > 0 && last != nil && !errors.Is(last, ErrConflict) {
			timer := time.NewTimer(time.Duration(attempt) * 25 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return errors.Join(last, ctx.Err())
			case <-timer.C:
			}
		}
		state, err := journal.Load(ctx)
		if err != nil {
			last = errors.Join(last, err)
			continue
		}
		if state.Commit == commit {
			return nil
		}
		if pending && state.Version != version {
			return fmt.Errorf("cannot verify journal update after intervening write: %w", last)
		}
		if err := mutate(&state); err != nil {
			return err
		}
		state.Commit = commit
		writeCtx, stop := context.WithTimeout(ctx, 2*time.Second)
		last = journal.Save(writeCtx, state)
		stop()
		if last == nil {
			return nil
		}
		if !errors.Is(last, ErrConflict) {
			pending, version = true, state.Version
		}
	}
	if pending || errors.Is(last, ErrConflict) {
		state, err := journal.Load(ctx)
		if err == nil && state.Commit == commit {
			return nil
		}
		return errors.Join(last, err)
	}
	return last
}
