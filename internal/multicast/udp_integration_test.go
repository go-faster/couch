//go:build integration

package multicast_test

import (
	"bytes"
	"crypto/sha256"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/multicast"
	"github.com/go-faster/couch/internal/protocol"
	"github.com/go-faster/couch/internal/transfer"
)

func TestMulticastToTwoAgents(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("this integration test uses Linux multicast on the lo interface")
	}

	ifi, err := net.InterfaceByName("lo")
	require.NoError(t, err)
	group := netip.MustParseAddr("239.255.42.99")
	first, err := multicast.Listen(netip.AddrPortFrom(group, 0), ifi)
	require.NoError(t, err)
	t.Cleanup(func() { _ = first.Close() })

	port := first.LocalAddr().(*net.UDPAddr).AddrPort().Port()
	second, err := multicast.Listen(netip.AddrPortFrom(group, port), ifi)
	require.NoError(t, err)
	t.Cleanup(func() { _ = second.Close() })

	sender, err := multicast.OpenSender(ifi)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sender.Close() })

	dir := t.TempDir()
	blob := bytes.Repeat([]byte("Couch multicast\n"), 256)
	m, err := protocol.NewManifest(netip.AddrPortFrom(group, port), int64(len(blob)), sha256.Sum256(blob))
	require.NoError(t, err)

	// Both sockets are already subscribed. The whole fixture fits in each receive queue.
	require.NoError(t, transfer.Send(t.Context(), m, bytes.NewReader(blob), func(datagram []byte) error {
		_, err := sender.WriteToUDPAddrPort(datagram, m.Group)
		return err
	}))
	for name, conn := range map[string]*net.UDPConn{"first": first, "second": second} {
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
		path := filepath.Join(dir, name)
		require.NoError(t, (transfer.Receiver{}).Receive(t.Context(), m, path, conn))
		got, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, blob, got)
	}
}
