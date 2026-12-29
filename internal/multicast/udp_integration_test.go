//go:build integration

package multicast_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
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

	blob := bytes.Repeat([]byte("Couch multicast\n"), 256)
	m, err := protocol.NewManifest(netip.AddrPortFrom(group, port), int64(len(blob)), sha256.Sum256(blob))
	require.NoError(t, err)

	t.Run("plain", func(t *testing.T) {
		testDelivery(t, m, sender, first, second, blob)
	})
	t.Run("protected", func(t *testing.T) {
		m.Encrypted = true
		m.FEC = protocol.ReedSolomon
		testDelivery(t, m, sender, first, second, blob)
	})
}

func testDelivery(t *testing.T, m protocol.Manifest, sender, first, second *net.UDPConn, blob []byte) {
	t.Helper()
	dir := t.TempDir()
	var protection *protocol.Protection
	var grant []byte
	var peer *x509.Certificate
	if m.Encrypted {
		public, private, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		protection, grant, err = protocol.NewGrant(m, time.Now().Add(time.Minute), private)
		require.NoError(t, err)
		peer = &x509.Certificate{PublicKey: public}
	}
	// Both sockets are already subscribed. The whole fixture fits in each receive queue.
	require.NoError(t, transfer.SendProtected(t.Context(), m, protection, bytes.NewReader(blob), func(datagram []byte) error {
		_, err := sender.WriteToUDPAddrPort(datagram, m.Group)
		return err
	}, nil))
	for name, conn := range map[string]*net.UDPConn{"first": first, "second": second} {
		var receiver transfer.Receiver
		if m.Encrypted {
			var err error
			receiver.Protection, err = protocol.ReadGrant(bytes.NewReader(grant), m, peer)
			require.NoError(t, err)
		}
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
		path := filepath.Join(dir, name)
		require.NoError(t, receiver.Receive(t.Context(), m, path, conn))
		got, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, blob, got)
	}
}
