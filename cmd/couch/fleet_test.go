package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/fleet"
	"github.com/go-faster/couch/internal/mtls"
	"github.com/go-faster/couch/internal/protocol"
)

type agentTransport struct {
	handler http.Handler
	id      string
}

func (a agentTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	request := req.Clone(req.Context())
	request.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{URIs: []*url.URL{{
		Scheme: "spiffe", Host: "couch", Path: "/agent/" + a.id,
	}}}}}}
	w := httptest.NewRecorder()
	a.handler.ServeHTTP(w, request)
	return w.Result(), nil
}

func TestFleetConfiguration(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "policy.json")
	require.NoError(t, os.WriteFile(path, []byte(`{
		"sender":{"roles":{"receive":true,"cast":true,"seed":true},"placement":{"site":"east"}},
		"alice":{"roles":{"receive":true}}
	}`), 0o600))
	opts := fleetOptions{file: path, network: "lan", ingress: 100}
	sender := senderOptions{rateMiB: 10, interfaceName: "eth0"}
	_, err := opts.configure(nil, sender)
	require.Error(t, err)
	leaf := &x509.Certificate{URIs: []*url.URL{{Scheme: "spiffe", Host: "couch", Path: "/agent/sender"}}}
	cfg := &tls.Config{Certificates: []tls.Certificate{{Leaf: leaf}}}
	_, err = opts.configure(cfg, sender)
	require.Error(t, err)
	leaf.URIs[0].Path = "/distributor/sender"
	_, err = opts.configure(cfg, senderOptions{rateMiB: 10})
	require.Error(t, err)
	f, err := opts.configure(cfg, sender)
	require.NoError(t, err)
	require.NoError(t, f.authorize([]string{"alice"}, false))
	require.Error(t, f.authorize([]string{"alice"}, true))
	require.Error(t, f.authorize([]string{"unknown"}, false))
	view := f.registry.Snapshot(time.Now())
	require.Equal(t, "east", view.Nodes["sender"].Placement.Site)
	require.Equal(t, uint64(80<<20), view.Nodes["sender"].Egress.BitsPerSecond)
	require.Equal(t, uint64(100), view.Nodes["sender"].Ingress.BitsPerSecond)
	require.False(t, view.Nodes["sender"].Roles.Receive)
	require.True(t, f.registry.GrantFor("sender").Roles.Receive)
}

func TestFleetHeartbeatAndProbe(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const address = "https://daemon"
		capability := fleet.Capability{Roles: fleet.Roles{Cast: true}, Interface: "eth0", Network: "lan"}
		registry, err := fleet.New(map[string]fleet.Grant{
			"sender": {Roles: capability.Roles},
			"alice":  {Roles: fleet.Roles{Receive: true}},
			"bob":    {Roles: fleet.Roles{Receive: true}},
		}, "sender", capability)
		require.NoError(t, err)
		f := &distributorFleet{registry: registry, id: "sender", roles: capability.Roles}
		group := netip.MustParseAddrPort("239.255.42.99:5000")
		id := protocol.TransferID{1}
		channel, err := coordinator.NewChannelProbe(id, group, []string{"alice", "bob"}, 1)
		require.NoError(t, err)
		handler := mtls.Authenticate(registry.Handler(channel.Handler()))
		clients := make(map[string]*coordinator.Client)
		for _, agent := range []string{"alice", "bob"} {
			httpClient := &http.Client{Transport: agentTransport{handler: handler, id: agent}}
			o := agentOptions{httpClient: httpClient, network: "lan", interfaceName: "eth1", ingress: 100}
			stop, err := o.startHeartbeat(t.Context(), address, agent)
			require.NoError(t, err)
			t.Cleanup(stop)
			client, err := coordinator.NewClient(address, agent, httpClient)
			require.NoError(t, err)
			clients[agent] = client
		}
		// Reports continue during a transfer even when agent polling is paused.
		time.Sleep(25 * time.Second)
		synctest.Wait()
		require.Len(t, registry.Snapshot(time.Now()).Nodes, 3)
		start := make(chan error, len(clients))
		for _, client := range clients {
			go func() {
				_, err := client.PrepareChannel(t.Context(), id, coordinator.ChannelPreparation{
					Joined: true, Missing: []bool{true}, Interface: "eth1", Network: "lan",
				})
				start <- err
			}()
		}
		synctest.Wait()
		d := &imageDelivery{channel: channel, fleet: f}
		require.NoError(t, d.probe(t.Context(), time.Second, group, func(ctx context.Context, packet protocol.Probe) error {
			return clients["alice"].ReportProbe(ctx, packet)
		}))
		for range clients {
			require.NoError(t, <-start)
		}
		view := registry.Snapshot(time.Now())
		require.Len(t, view.Paths, 2)
		require.True(t, view.Paths[0].Reached)
		require.False(t, view.Paths[1].Reached)
		require.Len(t, view.Planner("sender").Channels, 1)
		require.Equal(t, coordinator.CastMulticast, channel.Dispatch(0))

		// A historical positive observation cannot authorize a fresh cast.
		d.channel, err = coordinator.NewChannelProbe(protocol.TransferID{2}, group, []string{"alice"}, 1)
		require.NoError(t, err)
		require.NoError(t, d.probe(t.Context(), time.Second, group, func(context.Context, protocol.Probe) error {
			t.Fatal("sent a probe without a joined receiver")
			return nil
		}))
		require.Equal(t, coordinator.UseFallback, d.channel.Dispatch(0))

		// An immediate restart in HTTP-only mode invalidates the old path.
		o := agentOptions{httpClient: &http.Client{Transport: agentTransport{handler: handler, id: "alice"}},
			network: "lan", interfaceName: "eth1", ingress: 100, noMulticast: true}
		stop, err := o.startHeartbeat(t.Context(), address, "alice")
		require.NoError(t, err)
		stop()
		view = registry.Snapshot(time.Now())
		require.True(t, view.Nodes["alice"].NoMulticast)
		require.Empty(t, view.Planner("sender").Channels)
	})
}
