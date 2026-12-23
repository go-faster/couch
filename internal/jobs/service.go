package jobs

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/go-faster/couch/internal/coordinator"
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
)

// Status describes a job and its blob sessions.
type Status struct {
	ID            string                     `json:"id"`
	Phase         Phase                      `json:"phase"`
	Request       Request                    `json:"request"`
	ResolvedImage string                     `json:"resolved_image,omitempty"`
	Transfers     []coordinator.StatusReport `json:"transfers,omitempty"`
	Error         string                     `json:"error,omitempty"`
}

// Delivery owns a prepared image transfer and its resources.
type Delivery struct {
	ResolvedImage string
	Handler       http.Handler
	Run           func() error
	Reports       func() []coordinator.StatusReport
	Close         func() error
}

type job struct {
	status   Status
	attempt  string
	prepared chan struct{}
	delivery *Delivery
	ctx      context.Context
}

// Service runs queued image jobs serially and retains recent terminal status.
type Service struct {
	prepare func(context.Context, Request) (*Delivery, error)
	timeout time.Duration
	queue   chan *job

	mu      sync.Mutex
	started bool
	jobs    map[string]*job
	active  *job
	history []string
}

// New constructs a service with a deadline for each active job.
func New(timeout time.Duration, prepare func(context.Context, Request) (*Delivery, error)) *Service {
	return &Service{
		prepare: prepare,
		timeout: timeout,
		queue:   make(chan *job, queueCapacity),
		jobs:    make(map[string]*job),
		history: make([]string, 0, historyLimit),
	}
}

func (s *Service) enqueue(req Request) (string, error) {
	id := rand.Text()
	entry := &job{
		status:   Status{ID: id, Phase: Queued, Request: req},
		prepared: make(chan struct{}),
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case s.queue <- entry:
		s.jobs[id] = entry
		return id, nil
	default:
		return "", errQueueFull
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
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return nil
		case entry := <-s.queue:
			s.execute(ctx, entry)
		}
	}
	return nil
}

func (s *Service) execute(ctx context.Context, entry *job) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	s.mu.Lock()
	entry.status.Phase = Preparing
	s.mu.Unlock()

	delivery, err := s.prepare(ctx, entry.status.Request)
	if err != nil {
		s.finish(entry, nil, err)
		close(entry.prepared)
		return
	}
	s.mu.Lock()
	entry.status.Phase = Running
	entry.status.ResolvedImage = delivery.ResolvedImage
	entry.attempt = rand.Text()
	entry.ctx = ctx
	entry.delivery = delivery
	s.active = entry
	close(entry.prepared)
	s.mu.Unlock()

	err = delivery.Run()
	cancel()
	s.finish(entry, delivery.Reports(), errors.Join(err, delivery.Close()))
}

func (s *Service) finish(entry *job, reports []coordinator.StatusReport, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry.delivery = nil
	entry.ctx = nil
	if s.active == entry {
		s.active = nil
	}
	entry.status.Transfers = reports
	entry.status.Phase = Complete
	if err != nil {
		entry.status.Phase = Failed
		entry.status.Error = err.Error()
	}
	if len(s.history) == historyLimit {
		delete(s.jobs, s.history[0])
		s.history = s.history[1:]
	}
	s.history = append(s.history, entry.status.ID)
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
	s.mu.Unlock()
	if delivery != nil {
		result.Transfers = delivery.Reports()
	}
	return result, true
}
