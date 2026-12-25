package fleet

import (
	"net/netip"
	"time"

	"golang.org/x/time/rate"

	"github.com/go-faster/couch/internal/coordinator"
)

type Channel struct {
	Sender    string         `json:"sender"`
	Interface string         `json:"interface"`
	Network   string         `json:"network"`
	Group     netip.AddrPort `json:"group"`
}

type pathKey struct {
	channel  Channel
	receiver string
}

// Observation is evidence for one directed path. Only positive observations
// can be used by the planner.
type Observation struct {
	Channel           Channel   `json:"channel"`
	Receiver          string    `json:"receiver"`
	ReceiverInterface string    `json:"receiver_interface"`
	Reached           bool      `json:"reached"`
	ExpiresAt         time.Time `json:"expires_at"`
	started           time.Time
}

// Probe pins the sender's current channel for one challenge.
type Probe struct {
	channel   Channel
	started   time.Time
	firstSent time.Time
}

// BeginProbe checks authorization and pins the sender's current interface.
func (r *Registry) BeginProbe(now time.Time, sender string, group netip.AddrPort) (Probe, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.expire(now)
	m := r.distributors[sender]
	if !m.node.Roles.Cast || !group.Addr().Is4() || !group.Addr().IsMulticast() || group.Port() == 0 {
		return Probe{}, false
	}
	channel := Channel{Sender: sender, Interface: m.node.Interface, Network: m.node.Network, Group: group}
	return Probe{channel: channel, started: now}, true
}

// Allow limits probe datagrams per sender across jobs, including retries.
func (r *Registry) Allow(now time.Time, probe *Probe) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	sender := probe.channel.Sender
	m := r.distributors[sender]
	if !m.node.Roles.Cast || m.changed.After(probe.started) ||
		(!m.node.ExpiresAt.IsZero() && !now.Before(m.node.ExpiresAt)) {
		return false
	}
	limiter := r.probes[sender]
	if limiter == nil {
		limiter = rate.NewLimiter(3, 3)
		r.probes[sender] = limiter
	}
	if !limiter.AllowN(now, 1) {
		return false
	}
	if probe.firstSent.IsZero() {
		probe.firstSent = now
	}
	return true
}

// Observe accepts only reports from the completed challenge. A reconnect,
// changed interface or newer observation supersedes older evidence.
func (r *Registry) Observe(now time.Time, probe Probe, results []coordinator.PathResult) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.expire(now)
	source := r.distributors[probe.channel.Sender]
	expires := probe.firstSent.Add(pathTTL)
	if !now.Before(expires) || !source.node.Roles.Cast || source.changed.After(probe.started) {
		return
	}
	for _, result := range results {
		target := r.receivers[result.Receiver]
		if !target.node.Roles.Receive || target.node.NoMulticast || target.changed.After(probe.firstSent) ||
			target.node.Interface != result.Interface || target.node.Network != result.Network ||
			result.Network != probe.channel.Network {
			continue
		}
		key := pathKey{channel: probe.channel, receiver: result.Receiver}
		if r.paths[key].started.After(probe.started) {
			continue
		}
		r.paths[key] = Observation{
			Channel: probe.channel, Receiver: result.Receiver, ReceiverInterface: result.Interface,
			Reached: result.Reached, ExpiresAt: expires, started: probe.started,
		}
	}
}
