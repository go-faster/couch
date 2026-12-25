// Package fleet tracks authenticated nodes and directed multicast observations.
package fleet

import (
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/go-faster/couch/internal/mtls"
)

// Roles are enabled independently and must be granted by the operator.
type Roles struct {
	Receive bool `json:"receive,omitempty"`
	Acquire bool `json:"acquire,omitempty"`
	Cast    bool `json:"cast,omitempty"`
	Seed    bool `json:"seed,omitempty"`
}

func (r Roles) allows(request Roles) bool {
	return (!request.Receive || r.Receive) && (!request.Acquire || r.Acquire) &&
		(!request.Cast || r.Cast) && (!request.Seed || r.Seed)
}

// Placement comes only from operator policy. It never establishes reachability.
type Placement struct {
	Host          string `json:"host,omitempty"`
	Site          string `json:"site,omitempty"`
	ResourceGroup string `json:"resource_group,omitempty"`
}

type Grant struct {
	Roles     Roles     `json:"roles"`
	Placement Placement `json:"placement"`
}

type Capacity struct {
	BitsPerSecond uint64 `json:"bits_per_second"`
	Slots         uint   `json:"slots"`
}

// Capability is a node's current report. The certificate supplies the ID.
type Capability struct {
	Roles       Roles    `json:"roles"`
	NoMulticast bool     `json:"no_multicast,omitempty"`
	Interface   string   `json:"interface"`
	Network     string   `json:"network"`
	Ingress     Capacity `json:"ingress"`
	Egress      Capacity `json:"egress"`
}

type Node struct {
	Capability
	Placement Placement `json:"placement"`
	ExpiresAt time.Time `json:"expires_at,omitzero"`
	// Receiver is present when the same node also reports distributor roles.
	Receiver *ReceiverReport `json:"receiver,omitempty"`
}

// ReceiverReport preserves the receiver's interface and independent lease.
type ReceiverReport struct {
	Interface   string    `json:"interface"`
	Network     string    `json:"network"`
	NoMulticast bool      `json:"no_multicast,omitempty"`
	Ingress     Capacity  `json:"ingress"`
	ExpiresAt   time.Time `json:"expires_at"`
}

type member struct {
	node    Node
	changed time.Time
}

const (
	nodeTTL = 20 * time.Second
	pathTTL = 30 * time.Second
)

// Registry is an in-memory view of one coordinator's fleet. The local
// distributor lives with the daemon. Remote nodes must renew their reports.
type Registry struct {
	mu           sync.Mutex
	local        string
	grants       map[string]Grant
	distributors map[string]member
	receivers    map[string]member
	paths        map[pathKey]Observation
	probes       map[string]*rate.Limiter
}

// New installs trusted policy and registers the local distributor.
func New(grants map[string]Grant, local string, source Capability) (*Registry, error) {
	for id, grant := range grants {
		if !mtls.ValidID(id) || grant.Roles == (Roles{}) {
			return nil, fmt.Errorf("invalid fleet grant for %q", id)
		}
	}
	r := &Registry{
		grants: maps.Clone(grants), local: local,
		distributors: make(map[string]member), receivers: make(map[string]member),
		paths: make(map[pathKey]Observation), probes: make(map[string]*rate.Limiter),
	}
	if source.Roles.Receive || !r.allowed(local, source) {
		return nil, errors.New("invalid or unauthorized local distributor")
	}
	r.distributors[local] = member{node: Node{Capability: source, Placement: grants[local].Placement}}
	return r, nil
}

// GrantFor returns the configured limits for a node.
func (r *Registry) GrantFor(id string) Grant {
	return r.grants[id]
}

func (r *Registry) allowed(id string, capability Capability) bool {
	return capability.Roles != (Roles{}) && r.grants[id].Roles.allows(capability.Roles) &&
		mtls.ValidID(capability.Interface) && mtls.ValidID(capability.Network)
}

func (r *Registry) report(now time.Time, id string, capability Capability) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.expire(now)
	members := r.distributors
	if capability.Roles.Receive {
		members = r.receivers
	}
	old := members[id]
	if old.node.ExpiresAt.After(now.Add(nodeTTL)) {
		return
	}
	if old.node.Capability != capability {
		r.invalidate(id, capability.Roles.Receive)
		old.changed = now
	}
	old.node = Node{Capability: capability, Placement: r.grants[id].Placement, ExpiresAt: now.Add(nodeTTL)}
	members[id] = old
}

func (r *Registry) invalidate(id string, receive bool) {
	for key := range r.paths {
		if (receive && key.receiver == id) || (!receive && key.channel.Sender == id) {
			delete(r.paths, key)
		}
	}
}

func (r *Registry) expire(now time.Time) {
	for _, members := range []map[string]member{r.distributors, r.receivers} {
		for id, m := range members {
			if !m.node.ExpiresAt.IsZero() && !now.Before(m.node.ExpiresAt) {
				delete(members, id)
			}
		}
	}
	for key, path := range r.paths {
		_, sender := r.distributors[key.channel.Sender]
		_, receiver := r.receivers[key.receiver]
		if !now.Before(path.ExpiresAt) || !sender || !receiver {
			delete(r.paths, key)
		}
	}
}
