package jobskube

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/go-faster/couch/planner"
)

// FetchResult is the outcome of an acquisition reported by its owner.
type FetchResult struct {
	Fetch planner.Fetch
	Err   error
}

// Observation supplies current node state and terminal attempt reports.
// Domain.Nodes contains verified inventory. WireBytes includes FEC and framing.
type Observation struct {
	Domain    planner.Snapshot
	WireBytes map[planner.Blob]uint64
	Fetched   []FetchResult
	Finished  []planner.Delivery
}

// Reconcile applies reports to the current generations and commits a new plan.
// Replayed terminal reports cannot release a replacement claim. An unreported
// attempt stays reserved until expiry, including after a lost dispatch reply.
func (s *Scheduler) Reconcile(ctx context.Context, now time.Time, observed Observation) (planner.ScheduleBatch, error) {
	var batch planner.ScheduleBatch
	err := s.update(ctx, func(p *planner.Scheduler) error {
		for _, result := range observed.Fetched {
			f := result.Fetch
			if err := p.Complete(now, f, result.Err); errors.Is(err, planner.ErrStaleFetch) {
				continue
			} else if err != nil {
				return err
			}
			if result.Err == nil && !slices.Contains(observed.Domain.Nodes[f.Source.Owner].Cached, f.Descriptor.Blob) {
				return errors.New("acquisition result lacks verified source inventory")
			}
		}
		for _, d := range observed.Finished {
			if err := p.Finish(now, d); err != nil && !errors.Is(err, planner.ErrStaleDelivery) {
				return err
			}
		}
		var err error
		batch, err = p.Schedule(now, observed.Domain, observed.WireBytes)
		return err
	})
	if err != nil {
		return planner.ScheduleBatch{}, err
	}
	return batch, nil
}

// Driver obtains fresh node reports and executes committed commands. Call
// [Scheduler.Notify] when reports or inventory change.
type Driver interface {
	Observe(ctx context.Context, claims planner.Checkpoint) (Observation, error)
	Dispatch(context.Context, planner.ScheduleBatch) error
}

// Run reconciles until cancellation or a failed observation, commit or
// dispatch. On restart the driver inspects the existing claims before any
// new commands can be emitted.
func (s *Scheduler) Run(ctx context.Context, driver Driver) error {
	s.Notify()
	var timer *time.Timer
	var wake <-chan time.Time
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.changed:
		case <-wake:
		}
		claims, err := s.Checkpoint(ctx)
		if err != nil {
			return err
		}
		observation, err := driver.Observe(ctx, claims)
		if err != nil {
			return err
		}
		batch, err := s.Reconcile(ctx, time.Now(), observation)
		if err != nil {
			return err
		}
		if err := driver.Dispatch(ctx, batch); err != nil {
			return err
		}
		if timer != nil {
			timer.Stop()
			wake = nil
		}
		if !batch.WakeAt.IsZero() {
			timer = time.NewTimer(time.Until(batch.WakeAt))
			wake = timer.C
		}
	}
	return ctx.Err()
}
