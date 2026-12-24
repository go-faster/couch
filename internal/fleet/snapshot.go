package fleet

import (
	"cmp"
	"fmt"
	"slices"
	"time"

	"github.com/go-faster/couch/planner"
)

type Snapshot struct {
	Nodes map[string]Node `json:"nodes"`
	Paths []Observation   `json:"paths"`
}

// Snapshot returns independent copies of live nodes and path evidence.
func (r *Registry) Snapshot(now time.Time) Snapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.expire(now)
	result := Snapshot{Nodes: make(map[string]Node, len(r.distributors)+len(r.receivers)), Paths: make([]Observation, 0, len(r.paths))}
	for id, m := range r.distributors {
		result.Nodes[id] = m.node
	}
	for id, m := range r.receivers {
		node, dual := result.Nodes[id]
		if !dual {
			result.Nodes[id] = m.node
			continue
		}
		node.Roles.Receive = true
		node.Receiver = &ReceiverReport{
			Interface: m.node.Interface, Network: m.node.Network, NoMulticast: m.node.NoMulticast,
			Ingress: m.node.Ingress, ExpiresAt: m.node.ExpiresAt,
		}
		result.Nodes[id] = node
	}
	for _, path := range r.paths {
		result.Paths = append(result.Paths, path)
	}
	slices.SortFunc(result.Paths, func(a, b Observation) int {
		return cmp.Or(cmp.Compare(a.Channel.id(), b.Channel.id()), cmp.Compare(a.Receiver, b.Receiver))
	})
	return result
}

func (c Channel) id() string {
	return fmt.Sprintf("%s/%s/%s/%s", c.Sender, c.Interface, c.Network, c.Group)
}

// Planner projects positive paths into the placement model. Specify a sender
// for a single-source scheduler or leave it empty to include all distributors.
// The caller supplies scoped content inventory, demands and wire rates.
func (s Snapshot) Planner(sender string) planner.Snapshot {
	out := planner.Snapshot{
		Nodes: make(map[string]planner.Node, len(s.Nodes)), Channels: make(map[string]planner.Channel),
	}
	for id, node := range s.Nodes {
		var capacity planner.Node
		if node.Roles.Receive || node.Roles.Acquire {
			capacity.Ingress = planner.Budget(node.Ingress)
		}
		if node.Receiver != nil {
			capacity.Ingress = planner.Budget(node.Receiver.Ingress)
		}
		if node.Roles.Cast && (sender == "" || sender == id) {
			capacity.Egress = planner.Budget(node.Egress)
		}
		out.Nodes[id] = capacity
	}
	for _, path := range s.Paths {
		if !path.Reached || (sender != "" && sender != path.Channel.Sender) {
			continue
		}
		source, target := s.Nodes[path.Channel.Sender], s.Nodes[path.Receiver]
		if !source.Roles.Cast || !target.Roles.Receive || target.NoMulticast {
			continue
		}
		receiverExpiry := target.ExpiresAt
		if target.Receiver != nil {
			if target.Receiver.NoMulticast {
				continue
			}
			receiverExpiry = target.Receiver.ExpiresAt
		}
		id := path.Channel.id()
		channel, ok := out.Channels[id]
		if !ok {
			channel = planner.Channel{Distributor: path.Channel.Sender, Reachable: make(map[string]time.Time)}
			out.Channels[id] = channel
		}
		expiry := path.ExpiresAt
		for _, deadline := range []time.Time{source.ExpiresAt, receiverExpiry} {
			if !deadline.IsZero() && deadline.Before(expiry) {
				expiry = deadline
			}
		}
		channel.Reachable[path.Receiver] = expiry
	}
	return out
}
