package jobskube

import (
	"context"

	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/internal/jobscheduler"
	"github.com/go-faster/couch/planner"
)

type (
	Scheduler   = jobscheduler.Scheduler
	Driver      = jobscheduler.Driver
	Observation = jobscheduler.Observation
	FetchResult = jobscheduler.FetchResult
)

// OpenScheduler restores the shared scheduler using a Kubernetes journal.
func OpenScheduler(ctx context.Context, journal jobs.Journal, config planner.QueueConfig, source planner.Source, ingress planner.Budget) (*Scheduler, error) {
	return jobscheduler.OpenScheduler(ctx, journal, config, source, ingress)
}
