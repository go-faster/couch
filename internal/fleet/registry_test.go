package fleet

import (
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/planner"
)

var (
	now   = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	group = netip.MustParseAddrPort("239.255.42.99:5000")
)

func sender() Capability {
	return Capability{
		Roles:   Roles{Acquire: true, Cast: true, Seed: true},
		Network: "lan", Interface: "eth0", Egress: Capacity{BitsPerSecond: 100, Slots: 1},
		Ingress: Capacity{BitsPerSecond: 80, Slots: 2},
	}
}

func receiver() Capability {
	return Capability{
		Roles:   Roles{Receive: true},
		Network: "lan", Interface: "eth1", Ingress: Capacity{BitsPerSecond: 100, Slots: 1},
	}
}

func registry(t *testing.T) *Registry {
	t.Helper()
	r, err := New(map[string]Grant{
		"one":   {Roles: sender().Roles},
		"two":   {Roles: sender().Roles},
		"alice": {Roles: receiver().Roles, Placement: Placement{Site: "east", Host: "host", ResourceGroup: "rack"}},
		"bob":   {Roles: receiver().Roles},
		"carol": {Roles: receiver().Roles},
	}, "one", sender())
	require.NoError(t, err)
	return r
}

func probe(t *testing.T, r *Registry, at time.Time, id string, group netip.AddrPort) Probe {
	t.Helper()
	p, ok := r.BeginProbe(at, id, group)
	require.True(t, ok)
	require.True(t, r.Allow(at, &p))
	return p
}

func result(id string, reached bool) coordinator.PathResult {
	return coordinator.PathResult{Receiver: id, Interface: "eth1", Network: "lan", Reached: reached}
}

func TestDirectedSegments(t *testing.T) {
	t.Parallel()

	r := registry(t)
	r.report(now, "two", sender())
	for _, id := range []string{"alice", "bob", "carol"} {
		r.report(now, id, receiver())
	}
	r.Observe(now, probe(t, r, now, "one", group), []coordinator.PathResult{result("alice", true), result("bob", false)})
	r.Observe(now, probe(t, r, now, "two", group), []coordinator.PathResult{result("alice", false), result("bob", true)})
	view := r.Snapshot(now)
	require.Len(t, view.Paths, 4)
	require.Equal(t, "eth1", view.Paths[0].ReceiverInterface)
	require.Equal(t, "eth0", view.Paths[0].Channel.Interface)
	require.False(t, view.Paths[1].Reached)
	require.Equal(t, Placement{Site: "east", Host: "host", ResourceGroup: "rack"}, view.Nodes["alice"].Placement)
	snapshot := view.Planner("")
	require.Len(t, snapshot.Channels, 2)
	require.Equal(t, planner.Budget{BitsPerSecond: 80, Slots: 2}, snapshot.Nodes["one"].Ingress)
	require.Equal(t, planner.Budget{BitsPerSecond: 100, Slots: 1}, snapshot.Nodes["alice"].Ingress)
	require.Equal(t, planner.Budget{}, view.Planner("one").Nodes["two"].Egress)
	require.Len(t, view.Planner("one").Channels, 1)
	blob := planner.Blob{Scope: "test", Digest: "sha256:data"}
	for _, id := range []string{"one", "two"} {
		node := snapshot.Nodes[id]
		node.Cached = []planner.Blob{blob}
		snapshot.Nodes[id] = node
	}
	snapshot.Rate = 100
	for _, receiver := range []string{"alice", "bob", "carol"} {
		snapshot.Demands = append(snapshot.Demands, planner.Demand{
			Receiver: receiver, Blob: blob, WireBytes: 1, Deadline: now.Add(time.Second),
		})
	}
	plan, err := planner.Plan(now, snapshot)
	require.NoError(t, err)
	require.Len(t, plan.Assignments, 2)
	require.Equal(t, "one", plan.Assignments[0].Distributor)
	require.Equal(t, []string{"alice"}, plan.Assignments[0].Receivers)
	require.Equal(t, "two", plan.Assignments[1].Distributor)
	require.Equal(t, []string{"bob"}, plan.Assignments[1].Receivers)
	require.Equal(t, planner.Fallback, plan.Decisions[2].Disposition)
	plan, err = planner.Plan(now.Add(nodeTTL), planner.Snapshot{
		Rate: snapshot.Rate, Nodes: snapshot.Nodes, Channels: snapshot.Channels,
		Demands: []planner.Demand{{Receiver: "alice", Blob: blob, WireBytes: 1, Deadline: now.Add(time.Minute)}},
	})
	require.NoError(t, err)
	require.Empty(t, plan.Assignments)
}

func TestPathExpiryAndReconnect(t *testing.T) {
	t.Parallel()

	r := registry(t)
	r.report(now, "alice", receiver())
	first := probe(t, r, now, "one", group)
	r.Observe(now, first, []coordinator.PathResult{result("alice", true)})
	r.report(now.Add(nodeTTL/2), "alice", receiver())
	require.Len(t, r.Snapshot(now.Add(nodeTTL)).Paths, 1)
	r.report(now.Add(nodeTTL), "alice", receiver())
	require.Empty(t, r.Snapshot(now.Add(pathTTL)).Paths)
	require.Contains(t, r.Snapshot(now.Add(pathTTL)).Nodes, "alice")
	at := now.Add(pathTTL)
	p := probe(t, r, at, "one", group)
	r.Observe(at, p, []coordinator.PathResult{result("alice", true)})
	at = now.Add(2 * nodeTTL)
	require.NotContains(t, r.Snapshot(at).Nodes, "alice")
	r.report(at, "alice", receiver())
	r.Observe(at, p, []coordinator.PathResult{result("alice", true)})
	require.Empty(t, r.Snapshot(at).Paths)
	r.Observe(at, probe(t, r, at, "one", group), []coordinator.PathResult{result("alice", true)})
	require.Len(t, r.Snapshot(at).Paths, 1)
}

func TestPathInvalidation(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		id     string
		change func(*Capability)
	}{
		{"receiver interface", "alice", func(c *Capability) { c.Interface = "eth2" }},
		{"network", "alice", func(c *Capability) { c.Network = "other" }},
		{"sender interface", "two", func(c *Capability) { c.Interface = "eth2" }},
		{"cast revoked", "two", func(c *Capability) { c.Roles.Cast = false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := registry(t)
			r.report(now, "two", sender())
			r.report(now, "alice", receiver())
			p := probe(t, r, now, "two", group)
			r.Observe(now, p, []coordinator.PathResult{result("alice", true)})
			view := r.Snapshot(now)
			require.Len(t, view.Paths, 1)
			changed := view.Nodes[tc.id].Capability
			tc.change(&changed)
			at := now.Add(time.Second)
			r.report(at, tc.id, changed)
			r.Observe(at, p, []coordinator.PathResult{result("alice", true)})
			require.Empty(t, r.Snapshot(at).Paths)
			require.Len(t, view.Paths, 1)
		})
	}
}

func TestObservationOrderingAndScope(t *testing.T) {
	t.Parallel()

	r := registry(t)
	r.report(now, "alice", receiver())
	r.report(now, "bob", receiver())
	first := probe(t, r, now, "one", group)
	at := now.Add(time.Second)
	second := probe(t, r, at, "one", group)
	r.Observe(at, second, []coordinator.PathResult{result("alice", false)})
	r.Observe(at, first, []coordinator.PathResult{result("alice", true)})
	require.Empty(t, r.Snapshot(at).Planner("").Channels)
	otherGroup := netip.MustParseAddrPort("239.255.42.99:5001")
	other := probe(t, r, at, "one", otherGroup)
	bad := result("bob", true)
	bad.Network = "other"
	r.Observe(at, other, []coordinator.PathResult{result("alice", true), bad, result("unknown", true)})
	view := r.Snapshot(at)
	require.Len(t, view.Paths, 2)
	require.False(t, view.Paths[0].Reached)
	require.Equal(t, otherGroup, view.Paths[1].Channel.Group)
	require.Len(t, view.Planner("").Channels, 1)
}

func TestIndependentRoleLeases(t *testing.T) {
	t.Parallel()

	roles := sender().Roles
	roles.Receive = true
	r, err := New(map[string]Grant{"one": {Roles: roles}, "two": {Roles: roles}}, "one", sender())
	require.NoError(t, err)
	r.report(now, "one", receiver())
	r.report(now, "two", sender())
	r.report(now, "two", receiver())
	r.Observe(now, probe(t, r, now, "one", group), []coordinator.PathResult{result("two", true)})
	r.Observe(now, probe(t, r, now, "two", group), []coordinator.PathResult{result("one", true)})
	at := now.Add(nodeTTL / 2)
	r.report(at, "one", receiver())
	r.report(at, "two", sender())
	view := r.Snapshot(at)
	require.Equal(t, roles, view.Nodes["one"].Roles)
	require.Equal(t, roles, view.Nodes["two"].Roles)
	require.Equal(t, "eth0", view.Nodes["two"].Interface)
	require.Equal(t, "eth1", view.Nodes["two"].Receiver.Interface)
	require.Len(t, view.Planner("").Channels, 2)
	require.Equal(t, planner.Budget(receiver().Ingress), view.Planner("").Nodes["two"].Ingress)
	require.Equal(t, planner.Budget(sender().Egress), view.Planner("").Nodes["two"].Egress)
	view = r.Snapshot(now.Add(nodeTTL))
	require.Equal(t, sender().Roles, view.Nodes["two"].Roles)
	require.Len(t, view.Paths, 1)
	require.Equal(t, "two", view.Paths[0].Channel.Sender)
	require.Len(t, view.Planner("two").Channels, 1)
}

func TestDisableMulticast(t *testing.T) {
	t.Parallel()

	r := registry(t)
	r.report(now, "alice", receiver())
	p := probe(t, r, now, "one", group)
	r.Observe(now, p, []coordinator.PathResult{result("alice", true)})
	require.Len(t, r.Snapshot(now).Planner("").Channels, 1)
	disabled := receiver()
	disabled.NoMulticast = true
	at := now.Add(time.Second)
	r.report(at, "alice", disabled)
	r.Observe(at, probe(t, r, at, "one", group), []coordinator.PathResult{result("alice", true)})
	require.Empty(t, r.Snapshot(at).Paths)
	r.report(at.Add(time.Second), "alice", receiver())
	require.Empty(t, r.Snapshot(at.Add(time.Second)).Paths)
}

func TestProbeRateAndAuthorization(t *testing.T) {
	t.Parallel()

	r := registry(t)
	r.report(now, "alice", receiver())
	r.report(now, "two", sender())
	for _, id := range []string{"missing", "alice"} {
		_, ok := r.BeginProbe(now, id, group)
		require.False(t, ok)
	}
	for range 3 {
		probe(t, r, now, "one", group)
	}
	p, ok := r.BeginProbe(now, "one", group)
	require.True(t, ok)
	require.False(t, r.Allow(now, &p))
	r.Observe(now, p, []coordinator.PathResult{result("alice", true)})
	require.Empty(t, r.Snapshot(now).Paths)
	probe(t, r, now, "two", group)
	require.True(t, r.Allow(now.Add(time.Second), &p))
}
