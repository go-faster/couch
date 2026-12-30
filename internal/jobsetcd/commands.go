package jobsetcd

import (
	"context"
	"errors"
	"time"

	"github.com/go-faster/couch/planner"
)

// CheckFetch validates a command at the worker before starting an acquisition.
func (j *Journal) CheckFetch(ctx context.Context, epoch int64, fetch planner.Fetch) error {
	claims, err := j.claims(ctx, epoch)
	if err != nil {
		return err
	}
	if !claims.AuthorizesFetch(time.Now(), fetch) {
		return planner.ErrStaleFetch
	}
	return nil
}

// CheckCast validates a committed start at the sender before using bandwidth.
func (j *Journal) CheckCast(ctx context.Context, epoch int64, delivery planner.Delivery) error {
	claims, err := j.claims(ctx, epoch)
	if err != nil {
		return err
	}
	if !claims.AuthorizesCast(time.Now(), delivery) {
		return planner.ErrStaleDelivery
	}
	return nil
}

func (j *Journal) claims(ctx context.Context, epoch int64) (*planner.Checkpoint, error) {
	if epoch != j.epoch {
		return nil, ErrLeadershipLost
	}
	state, err := j.Load(ctx)
	if err != nil {
		return nil, err
	}
	if state.Shared == nil {
		return nil, errors.New("missing shared scheduler checkpoint")
	}
	return state.Shared, nil
}
