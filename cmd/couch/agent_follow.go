package main

import (
	"context"
	"errors"
	"time"

	"github.com/go-faster/sdk/zctx"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/go-faster/couch/internal/jobs"
)

func (o agentOptions) followJobs(ctx context.Context, address, id string, timeout time.Duration) error {
	stop, err := o.startHeartbeat(ctx, address, id)
	if err != nil {
		return err
	}
	defer stop()
	client := jobs.Client{HTTP: o.httpClient}
	var after string
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		}
		requestCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		offer, err := client.Next(requestCtx, address, id, after)
		cancel()
		switch {
		case errors.Is(err, jobs.ErrUnauthorized):
			return err
		case err != nil:
			zctx.From(ctx).Warn("Job discovery failed")
		case offer.ID != "":
			jobURL, err := jobs.JobURL(address, offer.ID)
			if err != nil {
				return err
			}
			after = offer.Attempt
			jobCtx := trace.ContextWithRemoteSpanContext(ctx, offer.Parent)
			jobCtx = zctx.With(jobCtx, zap.String("job_id", offer.ID), zap.String("attempt_id", offer.Attempt))
			jobCtx, cancel := context.WithDeadline(jobCtx, offer.ExpiresAt)
			// A failed job is reported by receiveJob. Keep polling for the next offer.
			_ = o.receiveJob(jobCtx, jobURL, id, timeout)
			cancel()
		}
		timer.Reset(500 * time.Millisecond)
	}
}
