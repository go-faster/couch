package coordinator

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/netip"
	"slices"
	"time"

	"github.com/go-faster/couch/internal/protocol"
)

// ChannelPreparation reports cache misses in plan order and local group membership.
type ChannelPreparation struct {
	Missing     []bool `json:"missing"`
	Joined      bool   `json:"joined"`
	Interface   string `json:"interface,omitempty"`
	Network     string `json:"network,omitempty"`
	joinedAfter uint32
}

// PathResult describes a joined receiver's outcome for a sent challenge.
type PathResult struct {
	Receiver  string
	Interface string
	Network   string
	Reached   bool
}

// ChannelProbe negotiates one multicast path for an image job.
type ChannelProbe struct {
	session      *Session
	preparations []ChannelPreparation
	blobs        int
	positions    [][]int
}

// NewChannelProbe registers the fixed targets and their inventory size.
func NewChannelProbe(id protocol.TransferID, group netip.AddrPort, targets []string, blobs int) (*ChannelProbe, error) {
	return NewProjectedChannelProbe(id, group, targets, blobs, nil)
}

// NewProjectedChannelProbe maps each receiver's private transfer order into
// the shared channel inventory. An absent projection means the whole plan.
func NewProjectedChannelProbe(id protocol.TransferID, group netip.AddrPort, targets []string, blobs int, positions map[string][]int) (*ChannelProbe, error) {
	if id == (protocol.TransferID{}) || blobs <= 0 {
		return nil, errors.New("channel probe requires an ID and at least one blob")
	}
	s, err := NewSession(protocol.Manifest{TransferID: id, Group: group, Digest: sha256.Sum256(nil)}, targets)
	if err != nil {
		return nil, err
	}
	p := &ChannelProbe{
		session: s, preparations: make([]ChannelPreparation, len(targets)), blobs: blobs,
		positions: make([][]int, len(targets)),
	}
	for i, target := range targets {
		if positions == nil {
			continue
		}
		order := positions[target]
		if len(order) == 0 || !slices.IsSorted(order) || order[0] < 0 || order[len(order)-1] >= blobs {
			return nil, errors.New("invalid channel inventory projection")
		}
		for j := 1; j < len(order); j++ {
			if order[j] == order[j-1] {
				return nil, errors.New("duplicate channel inventory position")
			}
		}
		p.positions[i] = slices.Clone(order)
	}
	return p, nil
}

// Run probes once and releases receivers to their confirmed delivery paths.
func (p *ChannelProbe) Run(ctx context.Context, timeout time.Duration, send func(context.Context, protocol.Probe) error) error {
	s := p.session
	if timeout < 0 || !s.running.CompareAndSwap(false, true) {
		return errors.New("invalid or already started channel probe")
	}
	s.setPhase(Preparing)
	s.waitForProbes(ctx, timeout, send)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.transition(Finished, time.Now())
	var confirmed, pending bool
	for i, agent := range s.agents {
		confirmed = confirmed || agent.ProbeReceived
		pending = pending || p.preparations[i].Missing == nil || slices.Contains(p.preparations[i].Missing, true)
	}
	s.fallbackOnly = pending && !confirmed
	close(s.dispatched)
	return ctx.Err()
}

// StatusReport returns the readiness report for this channel.
func (p *ChannelProbe) StatusReport() StatusReport {
	return p.session.StatusReport()
}

// Cached reports a verified cache hit declared in the receiver's inventory.
func (p *ChannelProbe) Cached(blob int, agent string) bool {
	s := p.session
	s.mu.Lock()
	defer s.mu.Unlock()
	index, ok := s.byID[agent]
	if !ok || blob < 0 || blob >= len(p.preparations[index].Missing) {
		return false
	}
	if order := p.positions[index]; order != nil {
		if _, ok := slices.BinarySearch(order, blob); !ok {
			return false
		}
	}
	return !p.preparations[index].Missing[blob]
}

// PathResults includes confirmed challenges even if the readiness request
// raced the send. Only infer a miss if readiness preceded a successful send.
func (p *ChannelProbe) PathResults() []PathResult {
	s := p.session
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.phase != Finished || s.probesSent == 0 {
		return nil
	}
	var results []PathResult
	for i, prep := range p.preparations {
		agent := s.agents[i]
		if prep.Joined && (agent.ProbeReceived || prep.joinedAfter < s.lastProbeSent) {
			results = append(results, PathResult{
				Receiver: agent.ID, Interface: prep.Interface, Network: prep.Network, Reached: agent.ProbeReceived,
			})
		}
	}
	return results
}

// Dispatch selects transport for one blob after the channel probe completes.
func (p *ChannelProbe) Dispatch(blob int) Dispatch {
	return p.DispatchTo(blob, nil)
}

// DispatchTo excludes subscriptions canceled after the initial probe.
func (p *ChannelProbe) DispatchTo(blob int, eligible func(string) bool) Dispatch {
	s := p.session
	s.mu.Lock()
	defer s.mu.Unlock()
	pending := false
	for i, agent := range s.agents {
		if eligible != nil && !eligible(agent.ID) {
			continue
		}
		if p.positions[i] != nil {
			if _, ok := slices.BinarySearch(p.positions[i], blob); !ok {
				continue
			}
		}
		missing := p.preparations[i].Missing
		if blob >= 0 && blob < len(missing) && !missing[blob] {
			continue
		}
		if agent.ProbeReceived {
			return CastMulticast
		}
		pending = true
	}
	if pending {
		return UseFallback
	}
	return AwaitCached
}

// Handler accepts the inventory and the standard probe reports.
func (p *ChannelProbe) Handler() http.Handler {
	mux := http.NewServeMux()
	transfer := "PUT " + agentsPath + "{agent}/" + transfersPath + "/{transfer}/"
	mux.HandleFunc(transfer+readyPath, p.prepare)
	mux.HandleFunc(transfer+probePath+"/{sequence}/{challenge}", p.session.probeReport)
	return mux
}

func (p *ChannelProbe) prepare(w http.ResponseWriter, r *http.Request) {
	s := p.session
	index, ok := s.target(r)
	if !ok {
		http.NotFound(w, r)
		return
	}
	const limit = 64 << 10
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	var prep ChannelPreparation
	count := p.blobs
	if p.positions[index] != nil {
		count = len(p.positions[index])
	}
	if err != nil || json.Unmarshal(data, &prep) != nil || len(prep.Missing) != count ||
		(prep.Joined && !slices.Contains(prep.Missing, true)) {
		http.Error(w, "invalid channel preparation", http.StatusBadRequest)
		return
	}
	if order := p.positions[index]; order != nil {
		missing := make([]bool, p.blobs)
		for i, pos := range order {
			missing[pos] = prep.Missing[i]
		}
		prep.Missing = missing
	}
	if !p.register(index, prep) {
		http.Error(w, "agent changed channel preparation", http.StatusConflict)
		return
	}
	select {
	case <-s.dispatched:
		s.mu.Lock()
		confirmed := s.agents[index].ProbeReceived
		s.mu.Unlock()
		if !confirmed {
			w.Header().Set(deliveryHeader, deliveryFallback)
		}
		w.WriteHeader(http.StatusNoContent)
	case <-r.Context().Done():
	}
}

func (p *ChannelProbe) register(index int, prep ChannelPreparation) bool {
	s := p.session
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.dispatched:
		// A late agent can still receive the job over HTTP.
		return true
	default:
	}
	old := p.preparations[index]
	if old.Missing != nil {
		return old.Joined == prep.Joined && old.Interface == prep.Interface &&
			old.Network == prep.Network && slices.Equal(old.Missing, prep.Missing)
	}
	prep.joinedAfter = s.probeAttempts
	p.preparations[index] = prep
	if prep.Joined {
		s.markReadyLocked(index)
	} else {
		s.markPrepared()
		s.markProbed()
	}
	return true
}
