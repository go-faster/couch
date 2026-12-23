//go:build integration

package planner_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"net"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/multicast"
	"github.com/go-faster/couch/internal/protocol"
	"github.com/go-faster/couch/internal/repairhttp"
	"github.com/go-faster/couch/internal/transfer"
	"github.com/go-faster/couch/planner"
)

func TestPlannedDelivery(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("this integration test uses Linux multicast on the lo interface")
	}

	data := bytes.Repeat([]byte("Couch image layer"), 512)
	digest := sha256.Sum256(data)
	blob := planner.Blob{Scope: "platform", Digest: fmt.Sprintf("sha256:%x", digest)}
	budget := planner.Budget{BitsPerSecond: 1_000_000_000, Slots: 1}
	snapshot := planner.Snapshot{
		Rate: streamRate,
		Nodes: map[string]planner.Node{
			"sender-a": {Egress: budget, Cached: []planner.Blob{blob}},
			"sender-b": {Egress: budget, Cached: []planner.Blob{blob}},
			"vm-a":     {Ingress: budget},
			"vm-b":     {Ingress: budget},
			"vm-c":     {Ingress: budget},
			"vm-d":     {Ingress: budget},
		},
		Channels: map[string]planner.Channel{
			"a": {Distributor: "sender-a", Reachable: paths("vm-a", "vm-b")},
			"b": {Distributor: "sender-b", Reachable: paths("vm-b", "vm-c")},
		},
	}
	for _, id := range []string{"vm-a", "vm-b", "vm-c", "vm-d"} {
		d := demand(blob, id)
		d.WireBytes = uint64(len(data))
		snapshot.Demands = append(snapshot.Demands, d)
	}
	plan, err := planner.Plan(now, snapshot)
	require.NoError(t, err)
	require.Len(t, plan.Assignments, 2)
	require.Equal(t, []string{"vm-a", "vm-b"}, plan.Assignments[0].Receivers)
	require.Equal(t, []string{"vm-c"}, plan.Assignments[1].Receivers)
	require.Equal(t, planner.Fallback, plan.Decisions[3].Disposition)

	ifi, err := net.InterfaceByName("lo")
	require.NoError(t, err)
	dir := t.TempDir()
	groups := map[string]netip.Addr{
		"a": netip.MustParseAddr("239.255.42.101"),
		"b": netip.MustParseAddr("239.255.42.102"),
	}
	for _, a := range plan.Assignments {
		executeAssignment(t, ifi, groups[a.Channel], a, data, dir)
	}

	manifest, err := protocol.NewManifest(netip.AddrPortFrom(groups["a"], 5000), int64(len(data)), digest)
	require.NoError(t, err)
	server := httptest.NewServer(repairhttp.Handler(manifest, bytes.NewReader(data)))
	t.Cleanup(server.Close)
	fallback, err := repairhttp.NewClient(server.URL, server.Client())
	require.NoError(t, err)
	require.NoError(t, (transfer.Receiver{Fallback: fallback}).Receive(t.Context(), manifest, filepath.Join(dir, "vm-d"), nil))
	for _, decision := range plan.Decisions {
		got, err := os.ReadFile(filepath.Join(dir, decision.Receiver))
		require.NoError(t, err)
		require.Equal(t, data, got, decision.Receiver)
	}
}

func executeAssignment(t *testing.T, ifi *net.Interface, group netip.Addr, a planner.Assignment, data []byte, dir string) {
	t.Helper()
	address := netip.AddrPortFrom(group, 0)
	sockets := make([]*net.UDPConn, 0, len(a.Receivers))
	for range a.Receivers {
		conn, err := multicast.Listen(address, ifi)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		address = netip.AddrPortFrom(group, conn.LocalAddr().(*net.UDPAddr).AddrPort().Port())
		sockets = append(sockets, conn)
	}
	manifest, err := protocol.NewManifest(address, int64(len(data)), sha256.Sum256(data))
	require.NoError(t, err)
	sender, err := multicast.OpenSender(ifi)
	require.NoError(t, err)
	defer func() { _ = sender.Close() }()

	// All sockets are subscribed before sending a fixture that fits their queues.
	require.NoError(t, transfer.Send(t.Context(), manifest, bytes.NewReader(data), func(datagram []byte) error {
		_, err := sender.WriteToUDPAddrPort(datagram, manifest.Group)
		return err
	}))
	for i, receiver := range a.Receivers {
		conn := sockets[i]
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
		require.NoError(t, (transfer.Receiver{}).Receive(t.Context(), manifest, filepath.Join(dir, receiver), conn))
	}
}
