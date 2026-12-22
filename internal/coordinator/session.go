package coordinator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"regexp"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-faster/couch/internal/protocol"
)

var agentName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$`)

// Result is an agent's terminal transfer outcome.
type Result string

const (
	Complete Result = "complete"
	Failed   Result = "failed"
)

// AgentStatus is a snapshot of a target's progress.
type AgentStatus struct {
	ID     string
	Ready  bool
	Result Result
}

// Deadlines bounds the wait before and after the multicast pass.
type Deadlines struct {
	Ready      time.Duration
	Completion time.Duration
}

// Session coordinates one transfer to a fixed set of agents.
type Session struct {
	manifest   []byte
	transferID string
	agents     []AgentStatus
	byID       map[string]int
	running    atomic.Bool
	casting    chan struct{}
	allReady   chan struct{}
	allDone    chan struct{}

	mu       sync.Mutex
	ready    int
	finished int
}

// NewSession registers the targets and serializes the transfer manifest.
func NewSession(manifest protocol.Manifest, agents []string) (*Session, error) {
	if len(agents) == 0 {
		return nil, errors.New("expected at least one target agent")
	}
	var data bytes.Buffer
	if err := manifest.Write(&data); err != nil {
		return nil, err
	}
	s := &Session{
		manifest:   data.Bytes(),
		transferID: fmt.Sprintf("%x", manifest.TransferID),
		agents:     make([]AgentStatus, 0, len(agents)),
		byID:       make(map[string]int, len(agents)),
		casting:    make(chan struct{}),
		allReady:   make(chan struct{}),
		allDone:    make(chan struct{}),
	}
	for _, id := range agents {
		if !agentName.MatchString(id) {
			return nil, fmt.Errorf("invalid agent ID %q", id)
		}
		if _, ok := s.byID[id]; ok {
			return nil, fmt.Errorf("duplicate agent ID %q", id)
		}
		s.byID[id] = len(s.agents)
		s.agents = append(s.agents, AgentStatus{ID: id})
	}
	return s, nil
}

// Run starts casting when all agents are ready or the readiness deadline expires.
// It collects reports after casting, including when sending failed.
func (s *Session) Run(ctx context.Context, wait Deadlines, cast func(context.Context) error) error {
	if wait.Ready < 0 || wait.Completion <= 0 {
		return errors.New("readiness timeout must be nonnegative and completion timeout must be positive")
	}
	if !s.running.CompareAndSwap(false, true) {
		return errors.New("transfer session already started")
	}
	_ = waitUntil(ctx, s.allReady, wait.Ready)
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	close(s.casting)
	s.mu.Unlock()
	castErr := cast(ctx)

	if err := waitUntil(ctx, s.allDone, wait.Completion); err != nil {
		return errors.Join(castErr, fmt.Errorf("wait for completion: %w", err))
	}
	var failed int
	for _, agent := range s.Status() {
		if agent.Result == Failed {
			failed++
		}
	}
	if failed > 0 {
		return errors.Join(castErr, fmt.Errorf("transfer failed on %d of %d targets", failed, len(s.agents)))
	}
	return castErr
}

// Status returns target progress in registration order.
func (s *Session) Status() []AgentStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]AgentStatus{}, s.agents...)
}

func (s *Session) markReady(index int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.casting:
		return
	default:
	}
	agent := &s.agents[index]
	if agent.Ready {
		return
	}
	agent.Ready = true
	s.ready++
	if s.ready == len(s.agents) {
		close(s.allReady)
	}
}

func (s *Session) markResult(index int, result Result) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	agent := &s.agents[index]
	if agent.Result != "" {
		return agent.Result == result
	}
	agent.Result = result
	s.finished++
	if s.finished == len(s.agents) {
		close(s.allDone)
	}
	return true
}

func waitUntil(ctx context.Context, ready <-chan struct{}, timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		// Prefer a report that arrived by the time the deadline was observed.
		select {
		case <-ready:
			return nil
		default:
			return context.DeadlineExceeded
		}
	}
}
