package jobs

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/go-faster/sdk/zctx"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/telemetry"
)

const (
	queueCapacity = 16
	historyLimit  = 64
)

var errQueueFull = errors.New("job queue is full")

// Phase is the job lifecycle state.
type Phase string

const (
	Queued    Phase = "queued"
	Preparing Phase = "preparing"
	Running   Phase = "running"
	Complete  Phase = "complete"
	Failed    Phase = "failed"
	Canceled  Phase = "canceled"
)

// Status describes a job and its blob sessions.
type Status struct {
	ID            string                     `json:"id"`
	Phase         Phase                      `json:"phase"`
	Request       Request                    `json:"request"`
	ResolvedImage string                     `json:"resolved_image,omitempty"`
	Transfers     []coordinator.StatusReport `json:"transfers,omitempty"`
	ChannelProbe  *coordinator.StatusReport  `json:"channel_probe,omitempty"`
	Shared        *SharedReport              `json:"shared,omitempty"`
	Attempts      []AttemptReport            `json:"attempts,omitempty"`
	Error         string                     `json:"error,omitempty"`
}

// Delivery owns a prepared image transfer and its resources.
type Delivery struct {
	ResolvedImage string
	Blobs         []Blob
	RateMiB       int
	Handler       http.Handler
	Run           func() error
	Reports       func() []coordinator.StatusReport
	ChannelReport func() coordinator.StatusReport
	Outcome       func() error
	Shared        func() SharedReport
	Close         func() error
}

func (d *Delivery) channelProbe() *coordinator.StatusReport {
	if d == nil || d.ChannelReport == nil {
		return nil
	}
	report := d.ChannelReport()
	return &report
}

type job struct {
	key      string
	status   Status
	record   Record
	attempt  string
	prepared chan struct{}
	delivery *Delivery
	ctx      context.Context
	account  *attemptAccounting
	parent   trace.SpanContext
	cancel   context.CancelFunc
	enqueued time.Time
}

// Preparation carries one attempt's request and registry callbacks.
type Preparation struct {
	Request
	// OnResolve persists a durable job's selected manifest before layer downloads.
	OnResolve func(string) error
	// RecordOriginBytes counts registry response bodies for this attempt.
	RecordOriginBytes func(uint64)
}

// Service runs queued image jobs serially and retains recent terminal status.
type Service struct {
	prepare   func(context.Context, Preparation) (*Delivery, error)
	timeout   time.Duration
	queue     chan *job
	journal   Journal
	journalMu sync.Mutex
	pending   *job
	recover   chan struct{}
	window    time.Duration
	shared    func(context.Context, []Submission) (*BatchDelivery, error)

	mu        sync.Mutex
	started   bool
	jobs      map[string]*job
	active    *job
	batch     []*job
	stopBatch context.CancelFunc
	history   []string
}

// New constructs a service with a deadline for each active job.
func New(timeout time.Duration, prepare func(context.Context, Preparation) (*Delivery, error)) *Service {
	return &Service{
		prepare: prepare,
		timeout: timeout,
		queue:   make(chan *job, queueCapacity+1),
		recover: make(chan struct{}, 1),
		jobs:    make(map[string]*job),
		history: make([]string, 0, historyLimit),
	}
}

// Run processes jobs until ctx is canceled.
func (s *Service) Run(ctx context.Context) error {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return errors.New("job worker already started")
	}
	s.started = true
	s.mu.Unlock()
	if signals := telemetry.From(ctx); signals != nil {
		registration, err := signals.ObserveQueue(func() int { return len(s.queue) })
		if err != nil {
			return err
		}
		defer func() { _ = registration.Unregister() }()
	}
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return nil
		case <-s.recover:
			s.retryAdmission(ctx)
		case entry := <-s.queue:
			if s.shared != nil {
				s.runShared(ctx, entry)
				continue
			}
			if err := s.execute(ctx, entry); err != nil && ctx.Err() == nil {
				return err
			}
		}
	}
	return nil
}

func (s *Service) execute(parent context.Context, entry *job) (retErr error) {
	if entry.parent.IsValid() {
		parent = trace.ContextWithRemoteSpanContext(parent, entry.parent)
	}
	parent, span := telemetry.Start(parent, "couch.job")
	defer func() { telemetry.End(span, retErr) }()
	parent = zctx.With(parent, zap.String("job_id", entry.status.ID))
	request := entry.status.Request
	previous := entry.record.Attempt
	if previous != nil {
		if signals := telemetry.From(parent); signals != nil {
			signals.Recoveries.Add(parent, 1)
			zctx.From(parent).Info("Recovering interrupted assignment")
		}
		if err := waitForExpiry(parent, previous.ExpiresAt); err != nil {
			return err
		}
	}
	if request.Registry && entry.status.ResolvedImage != "" {
		request.Image = entry.status.ResolvedImage
	}
	if entry.record.Runs >= maxRuns {
		return s.finishPreparation(parent, entry, errors.New("job exhausted its restart retry budget"))
	}
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	account := &attemptAccounting{id: rand.Text(), start: time.Now()}
	parent = zctx.With(parent, zap.String("attempt_id", account.id))
	if s.journal != nil {
		// Consume a run before fetching. A crash during preparation must
		// count against the same budget as a crash during delivery.
		next := entry.record
		next.Status.Phase = Preparing
		next.Status.Attempts = withAttempt(next.Status.Attempts, account.report(Preparing, nil, nil))
		next.Runs++
		if err := s.saveRecord(ctx, entry.record, next); err != nil {
			return err
		}
		entry.record = next
	}
	s.mu.Lock()
	entry.status.Phase = Preparing
	entry.account = account
	s.mu.Unlock()

	prep := Preparation{Request: request, RecordOriginBytes: account.recordOriginBytes}
	if s.journal != nil && request.Registry {
		prep.OnResolve = func(image string) error {
			return s.pinRegistryImage(ctx, entry, image)
		}
	}
	delivery, err := s.prepare(ctx, prep)
	account.preparation.Store(int64(time.Since(account.start)))
	if parent.Err() != nil {
		if delivery != nil {
			return errors.Join(parent.Err(), delivery.Close())
		}
		return parent.Err()
	}
	if err != nil {
		return s.finishPreparation(parent, entry, err)
	}
	if request.Registry && entry.record.Status.ResolvedImage != "" && delivery.ResolvedImage != entry.record.Status.ResolvedImage {
		err := errors.Join(errors.New("registry image changed after resolution"), delivery.Close())
		return s.finishPreparation(parent, entry, err)
	}
	if previous != nil && !sameBlobs(previous.Blobs, delivery.Blobs) {
		err := errors.Join(errors.New("image content changed since the previous assignment"), delivery.Close())
		return s.finishPreparation(parent, entry, err)
	}
	attempt := account.id
	if s.journal != nil {
		if len(delivery.Blobs) == 0 || delivery.RateMiB <= 0 {
			err := errors.Join(errors.New("delivery did not provide a durable assignment"), delivery.Close())
			return s.finishPreparation(parent, entry, err)
		}
		expires, _ := ctx.Deadline()
		next := entry.record
		next.Status.Phase = Running
		next.Status.ResolvedImage = delivery.ResolvedImage
		next.Status.Attempts = withAttempt(next.Status.Attempts, account.report(Running, nil, nil))
		next.Attempt = &Assignment{ID: attempt, ExpiresAt: expires, RateMiB: delivery.RateMiB, Blobs: delivery.Blobs}
		if err := s.saveRecord(ctx, entry.record, next); err != nil {
			return errors.Join(err, delivery.Close())
		}
		entry.record = next
	}
	if err := CheckAuthority(ctx, s.journal); err != nil {
		return errors.Join(err, delivery.Close())
	}
	if err := ctx.Err(); err != nil {
		return s.finishPreparation(parent, entry, errors.Join(err, delivery.Close()))
	}
	s.mu.Lock()
	entry.status.Phase = Running
	entry.status.ResolvedImage = delivery.ResolvedImage
	entry.attempt = attempt
	entry.ctx = ctx
	entry.delivery = delivery
	s.active = entry
	close(entry.prepared)
	s.mu.Unlock()

	stopCheckpointing := s.checkpointAccounting(ctx, entry.record, account, delivery)
	jobErr := delivery.Run()
	stopCheckpointing()
	cancel()
	jobErr = errors.Join(jobErr, delivery.Close())
	if parent.Err() != nil {
		return parent.Err()
	}
	return s.finish(parent, entry, delivery.Reports(), jobErr)
}

func (s *Service) finishPreparation(ctx context.Context, entry *job, err error) error {
	if err := s.finish(ctx, entry, nil, err); err != nil {
		return err
	}
	close(entry.prepared)
	return nil
}

func (s *Service) finish(ctx context.Context, entry *job, reports []coordinator.StatusReport, jobErr error) error {
	phase := Complete
	if jobErr != nil {
		phase = Failed
	}
	s.mu.Lock()
	if entry.status.Phase == Canceled {
		phase = Canceled
		jobErr = nil
	}
	s.mu.Unlock()
	attempts := entry.record.Status.Attempts
	channel := entry.delivery.channelProbe()
	if entry.account != nil {
		attempts = withAttempt(attempts, entry.account.report(phase, reports, channel))
	}
	if err := s.completeRecord(ctx, entry, phase, attempts, jobErr); err != nil {
		return err
	}
	if entry.account != nil {
		observeAttempt(ctx, attempts[len(attempts)-1], s.shared != nil)
	} else if phase == Canceled {
		observeAttempt(ctx, AttemptReport{Phase: Canceled}, true)
	}
	var shared *SharedReport
	if entry.delivery != nil && entry.delivery.Shared != nil {
		snapshot := entry.delivery.Shared()
		shared = &snapshot
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry.delivery = nil
	entry.ctx = nil
	entry.account = nil
	entry.cancel = nil
	if s.active == entry {
		s.active = nil
	}
	entry.status.Transfers = reports
	entry.status.ChannelProbe = channel
	entry.status.Shared = shared
	entry.status.Attempts = attempts
	if entry.status.Phase != Canceled {
		entry.status.Phase = phase
	}
	if jobErr != nil {
		entry.status.Error = jobErr.Error()
	}
	if len(s.history) == historyLimit {
		delete(s.jobs, s.history[0])
		s.history = s.history[1:]
	}
	s.history = append(s.history, entry.status.ID)
	return nil
}

func (s *Service) status(id string) (Status, bool) {
	s.mu.Lock()
	entry, ok := s.jobs[id]
	if !ok {
		s.mu.Unlock()
		return Status{}, false
	}
	result := entry.status
	delivery := entry.delivery
	account := entry.account
	s.mu.Unlock()
	if delivery != nil {
		result.Transfers = delivery.Reports()
		result.ChannelProbe = delivery.channelProbe()
		if delivery.Shared != nil {
			snapshot := delivery.Shared()
			result.Shared = &snapshot
		}
	}
	if account != nil {
		result.Attempts = withAttempt(result.Attempts, account.report(result.Phase, result.Transfers, result.ChannelProbe))
	}
	return result, true
}
