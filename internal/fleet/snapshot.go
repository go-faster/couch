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
	result := Snapshot{Nodes: make(map[string]Node, len(r.members)), Paths: make([]Observation, 0, len(r.paths))}
	for id, m := range r.members {
		result.Nodes[id] = m.node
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
		if node.Roles.Cast && (sender == "" || sender == id) {
			capacity.Egress = planner.Budget(node.Egress)
		}
		out.Nodes[id] = capacity
	}
	for _, path := range s.Paths {
		if !path.Reached || (sender != "" && sender != path.Channel.Sender) {
			continue
		}
		id := path.Channel.id()
		channel, ok := out.Channels[id]
		if !ok {
			channel = planner.Channel{Distributor: path.Channel.Sender, Reachable: make(map[string]time.Time)}
			out.Channels[id] = channel
		}
		expiry := path.ExpiresAt
		for _, node := range []Node{s.Nodes[path.Channel.Sender], s.Nodes[path.Receiver]} {
			if !node.ExpiresAt.IsZero() && node.ExpiresAt.Before(expiry) {
				expiry = node.ExpiresAt
			}
		}
		channel.Reachable[path.Receiver] = expiry
	}
	return out
}
