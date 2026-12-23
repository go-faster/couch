package planner_test

import (
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/planner"
)

const streamRate = 700_000_000

var (
	now   = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	layer = planner.Blob{Scope: "platform", Digest: "sha256:layer"}
	misc  = planner.Blob{Scope: "platform", Digest: "sha256:misc"}
	nodes = [...]string{"vm01", "vm02", "vm03", "vm04", "vm05", "vm06"}
)

func TestPlanAcrossHosts(t *testing.T) {
	t.Parallel()

	snap := planner.Snapshot{
		Rate: streamRate,
		Nodes: map[string]planner.Node{
			"host-a": {Egress: planner.Budget{BitsPerSecond: 1_000_000_000, Slots: 2}, Cached: []planner.Blob{layer}},
			"host-b": {Egress: planner.Budget{BitsPerSecond: 1_000_000_000, Slots: 2}, Origin: []planner.Blob{layer}},
		},
		Channels: map[string]planner.Channel{
			"a": {Distributor: "host-a", Reachable: paths(nodes[:4]...)},
			"b": {Distributor: "host-b", Reachable: paths(nodes[2:]...)},
		},
	}
	for _, id := range nodes {
		snap.Nodes[id] = planner.Node{Ingress: planner.Budget{BitsPerSecond: 1_000_000_000, Slots: 2}}
		snap.Demands = append(snap.Demands, demand(layer, id))
	}
	// A second job uses the same layer on vm03.
	snap.Demands = append(snap.Demands, snap.Demands[2])
	first, err := planner.Plan(now, snap)
	require.NoError(t, err)
	require.Len(t, first.Assignments, 2)
	require.Len(t, first.Decisions, len(nodes))
	require.Equal(t, "host-a", first.Assignments[0].Distributor)
	require.Equal(t, nodes[:4], first.Assignments[0].Receivers)
	require.Equal(t, "host-b", first.Assignments[1].Distributor)
	require.Equal(t, nodes[4:], first.Assignments[1].Receivers)

	random := rand.New(rand.NewPCG(12, 31))
	for range 50 {
		random.Shuffle(len(snap.Demands), func(i, j int) {
			snap.Demands[i], snap.Demands[j] = snap.Demands[j], snap.Demands[i]
		})
		got, err := planner.Plan(now, snap)
		require.NoError(t, err)
		require.Equal(t, first, got)
	}

	// Replaying a committed plan should never propose a competing transfer.
	snap.Active = first.Assignments
	replay, err := planner.Plan(now, snap)
	require.NoError(t, err)
	require.Empty(t, replay.Assignments)
	dispositions(t, replay, planner.InFlight)

	// Host A finishes and B loses its path mid-transfer. Until B's
	// reservation expires, even a new positive path must not cause a recast.
	for _, id := range nodes[:4] {
		node := snap.Nodes[id]
		node.Cached = []planner.Blob{layer}
		snap.Nodes[id] = node
	}
	snap.Channels["a"].Reachable[nodes[4]] = now.Add(time.Minute)
	snap.Channels["a"].Reachable[nodes[5]] = now.Add(time.Minute)
	clear(snap.Channels["b"].Reachable)
	snap.Active = slices.Clone(first.Assignments[1:])
	snap.Active[0].ExpiresAt = now.Add(5 * time.Second)
	replay, err = planner.Plan(now.Add(4*time.Second), snap)
	require.NoError(t, err)
	require.Empty(t, replay.Assignments)
	require.Equal(t, planner.InFlight, replay.Decisions[4].Disposition)

	retry, err := planner.Plan(snap.Active[0].ExpiresAt, snap)
	require.NoError(t, err)
	require.Len(t, retry.Assignments, 1)
	require.Equal(t, "host-a", retry.Assignments[0].Distributor)
	require.Equal(t, nodes[4:], retry.Assignments[0].Receivers)
	for _, d := range retry.Decisions[:4] {
		require.Equal(t, planner.Cached, d.Disposition)
	}
}

func TestPlanCapacity(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name   string
		change func(*planner.Snapshot)
		want   planner.Disposition
	}{
		{name: "both streams fit", change: func(*planner.Snapshot) {}, want: planner.Assigned},
		{name: "sender bandwidth exhausted", change: func(s *planner.Snapshot) {
			node := s.Nodes["sender"]
			node.Egress.BitsPerSecond = 1_000_000_000
			s.Nodes["sender"] = node
		}, want: planner.Deferred},
		{name: "sender slots exhausted", change: func(s *planner.Snapshot) {
			node := s.Nodes["sender"]
			node.Egress.Slots = 1
			s.Nodes["sender"] = node
		}, want: planner.Deferred},
		{name: "receiver bandwidth exhausted", change: func(s *planner.Snapshot) {
			node := s.Nodes["receiver"]
			node.Ingress.BitsPerSecond = 1_000_000_000
			s.Nodes["receiver"] = node
		}, want: planner.Deferred},
		{name: "receiver slots exhausted", change: func(s *planner.Snapshot) {
			node := s.Nodes["receiver"]
			node.Ingress.Slots = 1
			s.Nodes["receiver"] = node
		}, want: planner.Deferred},
		{name: "shared link exhausted", change: func(s *planner.Snapshot) {
			s.Links["uplink"] = 1_000_000_000
		}, want: planner.Deferred},
		{name: "multicast channel exhausted", change: func(s *planner.Snapshot) {
			delete(s.Channels, "second")
		}, want: planner.Deferred},
		{name: "wire rate never fits", change: func(s *planner.Snapshot) {
			node := s.Nodes["sender"]
			node.Egress.BitsPerSecond = 500_000_000
			s.Nodes["sender"] = node
		}, want: planner.Fallback},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			snap := twoStreams()
			tt.change(&snap)
			result, err := planner.Plan(now, snap)
			require.NoError(t, err)
			require.Equal(t, misc, result.Decisions[0].Blob)
			require.Equal(t, tt.want, result.Decisions[1].Disposition)
			count := 1
			switch tt.want {
			case planner.Assigned:
				count = 2
			case planner.Fallback:
				count = 0
			}
			require.Len(t, result.Assignments, count)
		})
	}
}

func TestPlanCoalescesLiveDemands(t *testing.T) {
	t.Parallel()

	snap := twoStreams()
	snap.Demands = snap.Demands[:1:1]
	snap.Links["uplink"] = streamRate
	urgent := snap.Demands[0]
	urgent.Priority = 3
	urgent.Deadline = now.Add(15 * time.Second)
	expired := urgent
	expired.Deadline = now
	snap.Demands = append(snap.Demands, expired, urgent)
	for range len(snap.Demands) {
		result, err := planner.Plan(now, snap)
		require.NoError(t, err)
		require.Len(t, result.Assignments, 1)
		require.Len(t, result.Decisions, 1)
		require.Equal(t, urgent.Deadline, result.Assignments[0].ExpiresAt)
		snap.Demands = append(snap.Demands[1:], snap.Demands[0])
	}
}

func TestPlanFiltersAndTieBreaks(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name   string
		change func(*planner.Snapshot)
		want   planner.Disposition
		sender string
	}{
		{name: "sender and channel tie break", change: func(*planner.Snapshot) {}, want: planner.Assigned, sender: "alt"},
		{name: "prefer cached over origin", change: func(s *planner.Snapshot) {
			s.Nodes["alt"] = planner.Node{Egress: s.Nodes["sender"].Egress, Origin: []planner.Blob{layer}}
		}, want: planner.Assigned, sender: "sender"},
		{name: "receiver cached", change: func(s *planner.Snapshot) {
			s.Nodes["receiver"] = planner.Node{Cached: []planner.Blob{layer}}
		}, want: planner.Cached},
		{name: "overdue", change: func(s *planner.Snapshot) {
			s.Demands[0].Deadline = now
		}, want: planner.Expired},
		{name: "not enough time at configured rate", change: func(s *planner.Snapshot) {
			s.Demands[0].Deadline = now.Add(time.Second)
		}, want: planner.Fallback},
		{name: "large estimate cannot overflow into a feasible plan", change: func(s *planner.Snapshot) {
			s.Demands[0].WireBytes = math.MaxUint64
		}, want: planner.Fallback},
		{name: "only stale observations", change: func(s *planner.Snapshot) {
			for _, ch := range s.Channels {
				ch.Reachable["receiver"] = now
			}
		}, want: planner.Fallback},
		{name: "same digest in a different scope", change: func(s *planner.Snapshot) {
			s.Demands[0].Blob.Scope = "tenant"
			s.Nodes["receiver"] = planner.Node{Ingress: s.Nodes["receiver"].Ingress, Cached: []planner.Blob{layer}}
		}, want: planner.Fallback},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			snap := twoStreams()
			snap.Demands = snap.Demands[:1]
			snap.Nodes["alt"] = snap.Nodes["sender"]
			snap.Channels["z"] = planner.Channel{Distributor: "alt", Reachable: paths("receiver")}
			snap.Channels["y"] = planner.Channel{Distributor: "alt", Reachable: paths("receiver")}
			tt.change(&snap)
			result, err := planner.Plan(now, snap)
			require.NoError(t, err)
			dispositions(t, result, tt.want)
			if tt.sender == "" {
				require.Empty(t, result.Assignments)
				return
			}
			require.Len(t, result.Assignments, 1)
			require.Equal(t, tt.sender, result.Assignments[0].Distributor)
			if tt.sender == "alt" {
				require.Equal(t, "y", result.Assignments[0].Channel)
			}
		})
	}
}

func TestPlanRejectsConflictingSnapshot(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name   string
		change func(*planner.Snapshot)
		want   string
	}{
		{name: "wire sizes conflict", change: func(s *planner.Snapshot) {
			duplicate := s.Demands[0]
			duplicate.WireBytes++
			s.Demands = append(s.Demands, duplicate)
		}, want: "conflicting wire sizes"},
		{name: "unknown receiver", change: func(s *planner.Snapshot) {
			s.Demands[0].Receiver = "unknown"
		}, want: "unknown receiver"},
		{name: "unknown shared link", change: func(s *planner.Snapshot) {
			delete(s.Links, "uplink")
		}, want: "unknown link"},
		{name: "duplicated active claim", change: func(s *planner.Snapshot) {
			s.Active = append(s.Active, s.Active[0])
			s.Active[1].Channel = "second"
		}, want: "duplicate active claim"},
		{name: "assignment lacks expiry", change: func(s *planner.Snapshot) {
			s.Active[0].ExpiresAt = time.Time{}
		}, want: "no expiry"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			snap := twoStreams()
			initial, err := planner.Plan(now, snap)
			require.NoError(t, err)
			snap.Active = initial.Assignments[:1:1]
			tt.change(&snap)
			result, err := planner.Plan(now, snap)
			require.ErrorContains(t, err, tt.want)
			require.Empty(t, result.Assignments)
		})
	}
}

func TestPlanLeavesSnapshotUnchanged(t *testing.T) {
	t.Parallel()
	snap := twoStreams()
	demands := slices.Clone(snap.Demands)
	links := maps.Clone(snap.Links)
	first, err := planner.Plan(now, snap)
	require.NoError(t, err)
	first.Assignments[0].Receivers[0] = "changed"
	again, err := planner.Plan(now, snap)
	require.NoError(t, err)
	require.Equal(t, []string{"receiver"}, again.Assignments[0].Receivers)
	require.Equal(t, demands, snap.Demands)
	require.Equal(t, links, snap.Links)
}

func ExamplePlan() {
	snap := twoStreams()
	snap.Links["uplink"] = 1_000_000_000
	result, err := planner.Plan(now, snap)
	if err != nil {
		panic(err)
	}
	for _, d := range result.Decisions {
		fmt.Println(d.Blob.Digest, d.Disposition)
	}
	// Output:
	// sha256:misc assigned
	// sha256:layer deferred
}

func twoStreams() planner.Snapshot {
	snap := planner.Snapshot{
		Rate: streamRate,
		Nodes: map[string]planner.Node{
			"sender":   {Egress: planner.Budget{BitsPerSecond: 2_000_000_000, Slots: 2}, Cached: []planner.Blob{layer, misc}},
			"receiver": {Ingress: planner.Budget{BitsPerSecond: 2_000_000_000, Slots: 2}},
		},
		Channels: map[string]planner.Channel{
			"first":  {Distributor: "sender", Link: "uplink", Reachable: paths("receiver")},
			"second": {Distributor: "sender", Link: "uplink", Reachable: paths("receiver")},
		},
		Links:   map[string]uint64{"uplink": 2_000_000_000},
		Demands: []planner.Demand{demand(layer, "receiver"), demand(misc, "receiver")},
	}
	snap.Demands[1].Priority = 1
	return snap
}

func demand(blob planner.Blob, receiver string) planner.Demand {
	return planner.Demand{Blob: blob, Receiver: receiver, WireBytes: 512 << 20, Deadline: now.Add(30 * time.Second)}
}

func paths(receivers ...string) map[string]time.Time {
	out := make(map[string]time.Time, len(receivers))
	for _, id := range receivers {
		out[id] = now.Add(time.Minute)
	}
	return out
}

func dispositions(t *testing.T, result planner.Result, want planner.Disposition) {
	t.Helper()
	require.NotEmpty(t, result.Decisions)
	for _, d := range result.Decisions {
		require.Equal(t, want, d.Disposition)
	}
}
