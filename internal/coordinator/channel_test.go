package coordinator

import (
	"context"
	"net/http"
	"net/netip"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/protocol"
)

func TestProjectedInventory(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		id := protocol.TransferID{1}
		group := netip.MustParseAddrPort("239.255.42.99:5000")
		targets := []string{"alice", "bob"}
		p, err := NewProjectedChannelProbe(id, group, targets, 3, map[string][]int{
			"alice": {0, 2}, "bob": {1, 2},
		})
		require.NoError(t, err)
		client := &http.Client{Transport: inProcessTransport{handler: p.Handler()}}
		alice, err := NewClient("http://coordinator.test", "alice", client)
		require.NoError(t, err)
		bob, err := NewClient("http://coordinator.test", "bob", client)
		require.NoError(t, err)
		_, err = alice.PrepareChannel(t.Context(), id, ChannelPreparation{Missing: []bool{true, true, true}})
		require.Error(t, err)
		done := make(chan error, 2)
		go func() {
			_, err := alice.PrepareChannel(t.Context(), id, ChannelPreparation{Joined: true, Missing: []bool{true, false}})
			done <- err
		}()
		go func() {
			_, err := bob.PrepareChannel(t.Context(), id, ChannelPreparation{Missing: []bool{true, true}})
			done <- err
		}()
		synctest.Wait()
		require.NoError(t, p.Run(t.Context(), time.Second, alice.ReportProbe))
		require.NoError(t, <-done)
		require.NoError(t, <-done)
		require.Equal(t, CastMulticast, p.Dispatch(0))
		require.Equal(t, UseFallback, p.Dispatch(1))
		require.Equal(t, UseFallback, p.Dispatch(2))
		require.True(t, p.Cached(2, "alice"))
		require.False(t, p.Cached(1, "alice"))
		require.Equal(t, AwaitCached, p.DispatchTo(0, func(id string) bool { return id == "bob" }))
	})
}

func TestConfirmationAfterLastSend(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		id := protocol.TransferID{1}
		group := netip.MustParseAddrPort("239.255.42.99:5000")
		p, err := NewChannelProbe(id, group, []string{"alice", "bob", "carol"}, 1)
		require.NoError(t, err)
		prep := ChannelPreparation{Joined: true, Missing: []bool{true}}
		require.True(t, p.register(0, prep))
		client, err := NewClient("http://coordinator.test", "bob", &http.Client{Transport: inProcessTransport{handler: p.Handler()}})
		require.NoError(t, err)
		require.NoError(t, p.Run(t.Context(), time.Second, func(ctx context.Context, packet protocol.Probe) error {
			if packet.Sequence+1 != probeCount {
				return nil
			}
			// The UDP socket joined before the send, but the ready request
			// reached the coordinator after the last probe was issued.
			require.True(t, p.register(1, prep))
			require.True(t, p.register(2, prep))
			return client.ReportProbe(ctx, packet)
		}))
		require.Equal(t, CastMulticast, p.Dispatch(0))
		require.Equal(t, []PathResult{{Receiver: "alice"}, {Receiver: "bob", Reached: true}}, p.PathResults())
	})
}

func TestChannelProbe(t *testing.T) {
	t.Parallel()

	const readiness = time.Second
	for _, tt := range []struct {
		name        string
		alice       ChannelPreparation
		bob         ChannelPreparation
		lateBob     bool
		ackAlice    bool
		timeout     time.Duration
		wantSent    uint32
		wantElapsed time.Duration
		wantBlob    [2]Dispatch
	}{
		{
			name:     "overlapping caches and one blocked path",
			alice:    ChannelPreparation{Joined: true, Missing: []bool{false, true}},
			bob:      ChannelPreparation{Joined: true, Missing: []bool{true, true}},
			ackAlice: true, timeout: readiness, wantSent: probeCount, wantElapsed: readiness,
			wantBlob: [2]Dispatch{UseFallback, CastMulticast},
		},
		{
			name:     "one explicit HTTP receiver",
			alice:    ChannelPreparation{Joined: true, Missing: []bool{true, false}},
			bob:      ChannelPreparation{Missing: []bool{true, true}},
			ackAlice: true, timeout: readiness, wantSent: 1,
			wantBlob: [2]Dispatch{CastMulticast, UseFallback},
		},
		{
			name:    "unknown receiver can join after dispatch",
			alice:   ChannelPreparation{Joined: true, Missing: []bool{false, true}},
			bob:     ChannelPreparation{Joined: true, Missing: []bool{false, true}},
			lateBob: true, ackAlice: true, timeout: readiness, wantSent: probeCount, wantElapsed: readiness,
			wantBlob: [2]Dispatch{UseFallback, CastMulticast},
		},
		{
			name:    "zero path confirmations",
			alice:   ChannelPreparation{Joined: true, Missing: []bool{true, true}},
			bob:     ChannelPreparation{Joined: true, Missing: []bool{true, true}},
			timeout: readiness, wantSent: probeCount, wantElapsed: readiness,
			wantBlob: [2]Dispatch{UseFallback, UseFallback},
		},
		{
			name:    "both receivers cached",
			alice:   ChannelPreparation{Missing: []bool{false, false}},
			bob:     ChannelPreparation{Missing: []bool{false, false}},
			timeout: readiness, wantBlob: [2]Dispatch{AwaitCached, AwaitCached},
		},
		{
			name:     "HTTP-only policy",
			alice:    ChannelPreparation{Joined: true, Missing: []bool{true, true}},
			bob:      ChannelPreparation{Joined: true, Missing: []bool{true, true}},
			wantBlob: [2]Dispatch{UseFallback, UseFallback},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				id := protocol.TransferID{1}
				p, err := NewChannelProbe(id, netip.MustParseAddrPort("239.255.42.99:5000"), []string{"alice", "bob"}, 2)
				require.NoError(t, err)
				httpClient := &http.Client{Transport: inProcessTransport{handler: p.Handler()}}
				alice, err := NewClient("http://coordinator.test", "alice", httpClient)
				require.NoError(t, err)
				bob, err := NewClient("http://coordinator.test", "bob", httpClient)
				require.NoError(t, err)
				type decision struct {
					fallback bool
					err      error
				}
				prepare := func(client *Client, prep ChannelPreparation) <-chan decision {
					done := make(chan decision, 1)
					go func() {
						fallback, err := client.PrepareChannel(t.Context(), id, prep)
						done <- decision{fallback: fallback, err: err}
					}()
					return done
				}
				a := prepare(alice, tt.alice)
				var b <-chan decision
				if !tt.lateBob {
					b = prepare(bob, tt.bob)
				}
				synctest.Wait()
				start := time.Now()
				require.NoError(t, p.Run(t.Context(), tt.timeout, func(ctx context.Context, probe protocol.Probe) error {
					if tt.ackAlice {
						return alice.ReportProbe(ctx, probe)
					}
					return nil
				}))
				require.Equal(t, tt.wantElapsed, time.Since(start))
				require.Equal(t, tt.wantSent, p.StatusReport().ProbesSent)
				var wantPaths []PathResult
				if tt.wantSent != 0 {
					wantPaths = append(wantPaths, PathResult{Receiver: "alice", Reached: tt.ackAlice})
					if !tt.lateBob && tt.bob.Joined {
						wantPaths = append(wantPaths, PathResult{Receiver: "bob"})
					}
				}
				require.Equal(t, wantPaths, p.PathResults())
				require.Equal(t, decision{fallback: !tt.ackAlice}, <-a)
				if tt.lateBob {
					b = prepare(bob, tt.bob)
				}
				require.Equal(t, decision{fallback: true}, <-b)
				for i, want := range tt.wantBlob {
					require.Equal(t, want, p.Dispatch(i))
				}
			})
		})
	}
}
