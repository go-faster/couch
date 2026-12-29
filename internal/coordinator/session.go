package coordinator

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"errors"
	"fmt"
	"net/netip"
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
	ID            string `json:"id"`
	Cached        bool   `json:"cached,omitempty"`
	Prepared      bool   `json:"prepared"`
	ProbeReceived bool   `json:"probe_received"`
	Result        Result `json:"result,omitempty"`
	FallbackBytes uint64 `json:"fallback_bytes,omitempty"`
}

// Phase is the current stage of a transfer.
type Phase string

const (
	Waiting    Phase = "waiting"
	Preparing  Phase = "preparing"
	Casting    Phase = "casting"
	Collecting Phase = "collecting"
	Finished   Phase = "finished"
)

// StatusReport is a snapshot of a transfer and its target agents.
type StatusReport struct {
	TransferID     string         `json:"transfer_id"`
	Digest         string         `json:"digest,omitempty"`
	Work           *BlobWork      `json:"work,omitempty"`
	Group          netip.AddrPort `json:"group"`
	Phase          Phase          `json:"phase"`
	ProbesSent     uint32         `json:"probes_sent"`
	ProbeError     string         `json:"probe_error,omitempty"`
	FallbackOnly   bool           `json:"fallback_only,omitempty"`
	Encrypted      bool           `json:"encrypted,omitempty"`
	MulticastBytes uint64         `json:"multicast_bytes,omitempty"`
	DataBytes      uint64         `json:"multicast_data_bytes,omitempty"`
	ParityBytes    uint64         `json:"multicast_parity_bytes,omitempty"`
	FallbackBytes  uint64         `json:"fallback_bytes,omitempty"`
	Timing         Timing         `json:"timing,omitzero"`
	Agents         []AgentStatus  `json:"agents"`
}

// BlobWork is the shared source's accounting for this transfer. The same
// transfer can appear in more than one subscribed job's status.
type BlobWork struct {
	Size         uint64        `json:"size"`
	Subscribers  int           `json:"subscribers"`
	RegistryGETs int           `json:"registry_gets"`
	OriginBytes  uint64        `json:"origin_bytes"`
	RetryGETs    int           `json:"retry_gets"`
	RetryBytes   uint64        `json:"retry_bytes"`
	Wait         time.Duration `json:"acquisition_wait_ns"`
	Fetch        time.Duration `json:"fetch_ns"`
	Staged       bool          `json:"staged"`
}

// Deadlines bounds preparation and result collection.
type Deadlines struct {
	Ready      time.Duration
	Completion time.Duration
}

// Dispatch selects the transport for a prepared blob.
type Dispatch uint8

const (
	dispatchAfterProbes Dispatch = iota
	CastMulticast
	UseFallback
	AwaitCached
)

// Session coordinates one transfer to a fixed set of agents.
type Session struct {
	manifest    []byte
	encrypted   bool
	grant       []byte
	protection  *protocol.Protection
	id          protocol.TransferID
	transferID  string
	group       netip.AddrPort
	agents      []AgentStatus
	byID        map[string]int
	running     atomic.Bool
	challenge   [16]byte
	dispatched  chan struct{}
	firstJoin   chan struct{}
	allReady    chan struct{}
	allProbed   chan struct{}
	allDone     chan struct{}
	dataBytes   atomic.Uint64
	parityBytes atomic.Uint64

	mu             sync.Mutex
	phase          Phase
	phaseSince     time.Time
	timing         Timing
	probeAttempts  uint32
	probesSent     uint32
	lastProbeSent  uint32
	probeError     string
	fallbackOnly   bool
	prepared       int
	probed         int
	finished       int
	fallbackBytes  uint64
	fallbackActive int
	fallbackSince  time.Time
}

// NewSession registers the targets and serializes the transfer manifest.
func NewSession(manifest protocol.Manifest, agents []string) (*Session, error) {
	if manifest.Encrypted {
		return nil, errors.New("protected transfer requires a signing key")
	}
	return newSession(manifest, agents)
}

// NewProtectedSession creates a signed per-blob grant for authorized targets.
func NewProtectedSession(manifest protocol.Manifest, agents []string, expires time.Time, signer crypto.Signer) (*Session, error) {
	s, err := newSession(manifest, agents)
	if err != nil {
		return nil, err
	}
	s.protection, s.grant, err = protocol.NewGrant(manifest, expires, signer)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// Protection returns the sender's group cipher for the current transfer.
func (s *Session) Protection() *protocol.Protection { return s.protection }

func newSession(manifest protocol.Manifest, agents []string) (*Session, error) {
	byID, err := agentIndexes(agents)
	if err != nil {
		return nil, err
	}
	var data bytes.Buffer
	if err := manifest.Write(&data); err != nil {
		return nil, err
	}
	s := &Session{
		manifest:   data.Bytes(),
		encrypted:  manifest.Encrypted,
		id:         manifest.TransferID,
		transferID: fmt.Sprintf("%x", manifest.TransferID),
		group:      manifest.Group,
		agents:     make([]AgentStatus, 0, len(agents)),
		byID:       byID,
		dispatched: make(chan struct{}),
		firstJoin:  make(chan struct{}),
		allReady:   make(chan struct{}),
		allProbed:  make(chan struct{}),
		allDone:    make(chan struct{}),
		phase:      Waiting,
	}
	_, _ = rand.Read(s.challenge[:])
	for _, id := range agents {
		s.agents = append(s.agents, AgentStatus{ID: id})
	}
	return s, nil
}

// ValidateAgents checks that agent IDs are valid and unique.
func ValidateAgents(agents []string) error {
	_, err := agentIndexes(agents)
	return err
}

func agentIndexes(agents []string) (map[string]int, error) {
	if len(agents) == 0 {
		return nil, errors.New("expected at least one target agent")
	}
	byID := make(map[string]int, len(agents))
	for i, id := range agents {
		if !agentName.MatchString(id) {
			return nil, fmt.Errorf("invalid agent ID %q", id)
		}
		if _, ok := byID[id]; ok {
			return nil, fmt.Errorf("duplicate agent ID %q", id)
		}
		byID[id] = i
	}
	return byID, nil
}

// Run starts casting when the agents are ready or already complete, or at the deadline.
// It collects reports after casting, including when sending failed.
func (s *Session) Run(ctx context.Context, wait Deadlines, cast func(context.Context) error) error {
	return s.run(ctx, wait, nil, cast, dispatchAfterProbes)
}

// RunWithProbes casts only when a pending target confirms multicast reachability.
// The probe and cast callbacks should send through the same multicast socket.
func (s *Session) RunWithProbes(
	ctx context.Context,
	wait Deadlines,
	probe func(context.Context, protocol.Probe) error,
	cast func(context.Context) error,
) error {
	return s.run(ctx, wait, probe, cast, dispatchAfterProbes)
}

// RunPrepared dispatches using an existing channel decision and waits for blob results.
func (s *Session) RunPrepared(ctx context.Context, completion time.Duration, dispatch Dispatch, cast func(context.Context) error) error {
	if dispatch < CastMulticast || dispatch > AwaitCached {
		return errors.New("invalid blob dispatch")
	}
	return s.run(ctx, Deadlines{Completion: completion}, nil, cast, dispatch)
}

func (s *Session) run(
	ctx context.Context,
	wait Deadlines,
	probe func(context.Context, protocol.Probe) error,
	cast func(context.Context) error,
	dispatch Dispatch,
) error {
	if wait.Ready < 0 || wait.Completion <= 0 {
		return errors.New("readiness timeout must be nonnegative and completion timeout must be positive")
	}
	if !s.running.CompareAndSwap(false, true) {
		return errors.New("transfer session already started")
	}
	defer s.setPhase(Finished)
	if dispatch == dispatchAfterProbes {
		s.setPhase(Preparing)
		if probe == nil {
			_ = waitUntil(ctx, s.allReady, wait.Ready)
		} else {
			s.waitForProbes(ctx, wait.Ready, probe)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	allComplete := true
	castBlob := probe == nil
	for _, agent := range s.agents {
		allComplete = allComplete && agent.Result == Complete
		castBlob = castBlob || (agent.Result == "" && agent.ProbeReceived)
	}
	if dispatch == dispatchAfterProbes {
		if castBlob {
			dispatch = CastMulticast
		} else {
			dispatch = UseFallback
		}
	}
	if !allComplete {
		if dispatch == CastMulticast {
			s.transition(Casting, time.Now())
		} else {
			s.fallbackOnly = dispatch == UseFallback
			s.transition(Collecting, time.Now())
		}
	}
	close(s.dispatched)
	s.mu.Unlock()
	if allComplete {
		return nil
	}
	var castErr error
	if dispatch == CastMulticast {
		castErr = cast(ctx)
		s.setPhase(Collecting)
	}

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
	return s.StatusReport().Agents
}

// Drop ends a canceled receiver's participation without waiting for a report.
func (s *Session) Drop(id string) {
	if index, ok := s.byID[id]; ok {
		s.markResult(index, Failed)
	}
}

// RecordMulticastBytes adds a datagram's UDP payload bytes, including its Couch header.
func (s *Session) RecordMulticastBytes(size uint64, parity bool) {
	if parity {
		s.parityBytes.Add(size)
	} else {
		s.dataBytes.Add(size)
	}
}

func (s *Session) recordFallback(size uint64, agent string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fallbackBytes += size
	if index, ok := s.byID[agent]; ok {
		s.agents[index].FallbackBytes += size
	}
}

// StatusReport returns a copy of the current status in registration order.
func (s *Session) StatusReport() StatusReport {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, parity := s.dataBytes.Load(), s.parityBytes.Load()
	return StatusReport{
		TransferID:     s.transferID,
		Group:          s.group,
		Phase:          s.phase,
		ProbesSent:     s.probesSent,
		ProbeError:     s.probeError,
		FallbackOnly:   s.fallbackOnly,
		Encrypted:      s.encrypted,
		MulticastBytes: data + parity,
		DataBytes:      data,
		ParityBytes:    parity,
		FallbackBytes:  s.fallbackBytes,
		Timing:         s.timingAt(time.Now()),
		Agents:         append([]AgentStatus{}, s.agents...),
	}
}

func (s *Session) setPhase(phase Phase) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.transition(phase, time.Now())
	if phase == Finished {
		s.grant = nil
	}
}

func (s *Session) markReady(index int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.markReadyLocked(index)
}

func (s *Session) markReadyLocked(index int) {
	select {
	case <-s.dispatched:
		return
	default:
	}
	agent := &s.agents[index]
	if agent.Prepared || agent.Result == Complete {
		return
	}
	agent.Prepared = true
	select {
	case <-s.firstJoin:
	default:
		close(s.firstJoin)
	}
	s.markPrepared()
}

func (s *Session) markResult(index int, result Result) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	agent := &s.agents[index]
	if agent.Result != "" {
		return agent.Result == result
	}
	agent.Result = result
	if result == Complete {
		if !agent.Prepared {
			s.markPrepared()
		}
		if !agent.ProbeReceived {
			s.markProbed()
		}
	}
	s.finished++
	if s.finished == len(s.agents) {
		close(s.allDone)
	}
	return true
}

// markProbed is called once per agent while holding mu.
func (s *Session) markProbed() {
	s.probed++
	if s.probed == len(s.agents) {
		close(s.allProbed)
	}
}

// markPrepared is called once per agent while holding mu.
func (s *Session) markPrepared() {
	s.prepared++
	if s.prepared == len(s.agents) {
		close(s.allReady)
	}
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
