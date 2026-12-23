package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/go-faster/couch/internal/jobs"
)

func (o agentOptions) followJobs(ctx context.Context, address, id string, timeout time.Duration) error {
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
			_, _ = fmt.Fprintf(os.Stderr, "discover image job: %v\n", err)
		case offer.ID != "":
			jobURL, err := jobs.JobURL(address, offer.ID)
			if err != nil {
				return err
			}
			after = offer.Attempt
			jobCtx, cancel := context.WithDeadline(ctx, offer.ExpiresAt)
			err = o.receiveJob(jobCtx, jobURL, id, timeout)
			cancel()
			if err != nil {
				_, _ = fmt.Fprintf(os.Stderr, "receive job %s: %v\n", offer.ID, err)
			}
		}
		timer.Reset(500 * time.Millisecond)
	}
}
