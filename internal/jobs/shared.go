package jobs

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"time"

	"github.com/go-faster/couch/internal/mtls"
)

// Submission supplies one job's immutable requirements and cancellation.
type Submission struct {
	ID                string
	Request           Request
	Context           context.Context
	QueueAge          time.Duration
	RecordOriginBytes func(uint64)
}

// BatchDelivery has one physical execution and independent job projections.
type BatchDelivery struct {
	Jobs   map[string]*Delivery
	Failed map[string]error
	Run    func() error
	Close  func() error
	Work   func() SharedReport
}

// NewShared coalesces jobs into bounded, single-distributor delivery waves.
func NewShared(timeout, window time.Duration, prepare func(context.Context, []Submission) (*BatchDelivery, error)) *Service {
	s := New(timeout, nil)
	s.window = window
	s.shared = prepare
	return s
}

func (s *Service) cancelJob(w http.ResponseWriter, r *http.Request) {
	if !mtls.OperatorAllowed(r.Context()) {
		http.Error(w, "operator identity required", http.StatusForbidden)
		return
	}
	w.WriteHeader(s.cancelSubscription(r.PathValue("id")))
}

func (s *Service) cancelSubscription(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.jobs[id]
	if entry == nil {
		return http.StatusNotFound
	}
	switch entry.status.Phase {
	case Queued, Preparing, Running:
		entry.status.Phase = Canceled
		if entry.cancel != nil {
			entry.cancel()
		}
		if s.stopBatch != nil {
			for _, job := range s.batch {
				if job.status.Phase == Running {
					return http.StatusNoContent
				}
			}
			s.stopBatch()
		}
	case Canceled:
	default:
		return http.StatusConflict
	}
	return http.StatusNoContent
}

func (s *Service) collect(ctx context.Context, first *job) []*job {
	entries := []*job{first}
	timer := time.NewTimer(s.window)
	defer timer.Stop()
	for len(entries) < queueCapacity {
		select {
		case <-ctx.Done():
			return entries
		case <-timer.C:
			return entries
		case next := <-s.queue:
			entries = append(entries, next)
		}
	}
	return entries
}

func (s *Service) runShared(parent context.Context, first *job) {
	entries := s.collect(parent, first)
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	attempt := rand.Text()
	var requests []Submission
	s.mu.Lock()
	for _, entry := range entries {
		if entry.status.Phase == Canceled {
			continue
		}
		entry.status.Phase = Preparing
		entry.account = &attemptAccounting{id: attempt, start: time.Now()}
		jobCtx, stop := context.WithCancel(ctx)
		entry.cancel = stop
		requests = append(requests, Submission{
			ID: entry.status.ID, Request: entry.status.Request,
			QueueAge:          time.Since(entry.enqueued),
			Context:           jobCtx,
			RecordOriginBytes: entry.account.recordOriginBytes,
		})
	}
	s.mu.Unlock()
	var batch *BatchDelivery
	var prepareErr error
	if len(requests) > 0 {
		batch, prepareErr = s.shared(ctx, requests)
	}
	s.mu.Lock()
	for _, entry := range entries {
		if entry.account != nil {
			entry.account.preparation.Store(int64(time.Since(entry.account.start)))
		}
		if batch != nil && entry.status.Phase != Canceled {
			if delivery := batch.Jobs[entry.status.ID]; delivery != nil {
				entry.status.Phase = Running
				entry.status.ResolvedImage = delivery.ResolvedImage
				entry.attempt = attempt
				entry.ctx = ctx
				entry.delivery = delivery
				s.batch = append(s.batch, entry)
			}
		}
		close(entry.prepared)
	}
	active := len(s.batch) > 0
	if active {
		s.stopBatch = cancel
	}
	s.mu.Unlock()
	var runErr error
	if batch != nil {
		if active {
			runErr = batch.Run()
		}
		runErr = errors.Join(runErr, batch.Close())
		if batch.Work != nil {
			observeShared(parent, batch.Work())
		}
	}
	s.mu.Lock()
	s.batch = nil
	s.stopBatch = nil
	s.mu.Unlock()
	for _, entry := range entries {
		err := prepareErr
		if entry.delivery != nil {
			err = errors.Join(runErr, batch.Failed[entry.status.ID], entry.delivery.Outcome())
			_ = s.finish(parent, entry, entry.delivery.Reports(), err)
			continue
		}
		if batch != nil {
			err = batch.Failed[entry.status.ID]
		}
		if err == nil {
			err = errors.New("job canceled before dispatch")
		}
		_ = s.finish(parent, entry, nil, err)
	}
}
