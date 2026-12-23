package jobs

import (
	"context"
	"slices"
	"sync/atomic"
	"time"

	"github.com/go-faster/couch/internal/coordinator"
)

// Interrupted identifies a previous attempt with only checkpointed accounting.
const Interrupted Phase = "interrupted"

// AttemptReport accounts for one attempt. Durations use nanoseconds.
type AttemptReport struct {
	ID            string             `json:"id"`
	Phase         Phase              `json:"phase"`
	Elapsed       time.Duration      `json:"elapsed_ns,omitempty"`
	Preparation   time.Duration      `json:"source_preparation_ns,omitempty"`
	Timing        coordinator.Timing `json:"timing,omitzero"`
	OriginBytes   uint64             `json:"origin_bytes,omitempty"`
	DataBytes     uint64             `json:"multicast_data_bytes,omitempty"`
	ParityBytes   uint64             `json:"multicast_parity_bytes,omitempty"`
	FallbackBytes uint64             `json:"fallback_bytes,omitempty"`
}

type attemptAccounting struct {
	id          string
	start       time.Time
	origin      atomic.Uint64
	preparation atomic.Int64
}

type accountingKey struct{}

// RecordOriginBytes counts registry body bytes read during job preparation.
func RecordOriginBytes(ctx context.Context, size uint64) {
	if account, ok := ctx.Value(accountingKey{}).(*attemptAccounting); ok {
		account.origin.Add(size)
	}
}

func (a *attemptAccounting) report(phase Phase, transfers []coordinator.StatusReport, probe *coordinator.StatusReport) AttemptReport {
	out := AttemptReport{
		ID:          a.id,
		Phase:       phase,
		Elapsed:     time.Since(a.start),
		Preparation: time.Duration(a.preparation.Load()),
		OriginBytes: a.origin.Load(),
	}
	if phase == Preparing {
		out.Preparation = out.Elapsed
	}
	if probe != nil {
		out.Timing.Readiness = probe.Timing.Readiness
	}
	for _, report := range transfers {
		out.Timing.Readiness += report.Timing.Readiness
		out.Timing.Multicast += report.Timing.Multicast
		out.Timing.Completion += report.Timing.Completion
		out.Timing.Fallback += report.Timing.Fallback
		out.DataBytes += report.DataBytes
		out.ParityBytes += report.ParityBytes
		out.FallbackBytes += report.FallbackBytes
	}
	return out
}

func withAttempt(attempts []AttemptReport, report AttemptReport) []AttemptReport {
	attempts = slices.Clone(attempts)
	for i := range attempts {
		if attempts[i].ID == report.ID {
			attempts[i] = report
			return attempts
		}
	}
	return append(attempts, report)
}

func interruptedAttempt(attempts []AttemptReport, id string) []AttemptReport {
	for _, report := range attempts {
		if report.ID == id {
			report.Phase = Interrupted
			return withAttempt(attempts, report)
		}
	}
	return withAttempt(attempts, AttemptReport{ID: id, Phase: Interrupted})
}

func (s *Service) checkpointAccounting(ctx context.Context, record Record, account *attemptAccounting, delivery *Delivery) func() {
	if s.journal == nil {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				next := record
				report := account.report(Running, delivery.Reports(), delivery.channelProbe())
				next.Status.Attempts = withAttempt(record.Status.Attempts, report)
				// The assignment is already durable. A later sample or the final
				// save can replace this sample after a transient state-store error.
				_ = s.saveRecord(ctx, record, next)
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}
