package coordinator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/protocol"
	"github.com/go-faster/couch/internal/repairhttp"
	"github.com/go-faster/couch/internal/transfer"
)

func TestTransferAccounting(t *testing.T) {
	t.Parallel()

	const chunk = protocol.ChunkSize
	blob := bytes.Repeat([]byte{0x42}, 2*chunk+37)
	group := netip.MustParseAddrPort("239.255.42.99:5000")
	for _, tt := range []struct {
		name       string
		send       bool
		dropMiddle bool
		fec        string
		wantRepair uint64
	}{
		{name: "multicast data and parity", send: true, fec: protocol.ReedSolomon},
		{name: "one missing multicast chunk", send: true, dropMiddle: true, wantRepair: chunk},
		{name: "HTTP only", wantRepair: uint64(len(blob))},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m, err := protocol.NewManifest(group, int64(len(blob)), sha256.Sum256(blob))
			require.NoError(t, err)
			m.FEC = tt.fec
			session, err := NewSession(m, []string{"alice"})
			require.NoError(t, err)
			var source transfer.Datagrams
			if tt.send {
				packets := &datagramList{}
				err := transfer.SendWithAccounting(t.Context(), m, bytes.NewReader(blob), func(data []byte) error {
					packet, err := protocol.ParsePacket(data)
					if err != nil {
						return err
					}
					if !tt.dropMiddle || packet.Parity || packet.Sequence != 1 {
						packets.data = append(packets.data, slices.Clone(data))
					}
					return nil
				}, session.RecordMulticastBytes)
				require.NoError(t, err)
				source = packets
			}
			handler := session.Handler(repairhttp.Handler(m, bytes.NewReader(blob)))
			client, err := repairhttp.NewClient("http://coordinator.test", &http.Client{Transport: inProcessTransport{handler: handler}})
			require.NoError(t, err)
			receiver := transfer.Receiver{Fallback: client, MulticastIdle: time.Second}
			out := filepath.Join(t.TempDir(), "blob")
			require.NoError(t, receiver.Receive(t.Context(), m, out, source))
			got, err := os.ReadFile(out)
			require.NoError(t, err)
			require.Equal(t, blob, got)

			report := session.StatusReport()
			var dataBytes uint64
			if tt.send {
				header := protocol.MaxDatagramSize - protocol.ChunkSize
				dataBytes = uint64(len(blob) + int(m.ChunkCount())*header)
			}
			parityBytes := uint64(m.FECBlockCount()) * protocol.FECParityShards * protocol.MaxDatagramSize
			require.Equal(t, dataBytes, report.DataBytes)
			require.Equal(t, parityBytes, report.ParityBytes)
			require.Equal(t, dataBytes+parityBytes, report.MulticastBytes)
			require.Equal(t, tt.wantRepair, report.FallbackBytes)
		})
	}
}

func TestTransferTiming(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		session := newTestSession(t)
		wait := Deadlines{Ready: 2 * time.Second, Completion: time.Minute}
		err := session.Run(t.Context(), wait, func(context.Context) error {
			time.Sleep(3 * time.Second)
			go func() {
				time.Sleep(5 * time.Second)
				session.markResult(0, Complete)
				session.markResult(1, Complete)
			}()
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, Timing{
			Readiness: 2 * time.Second, Multicast: 3 * time.Second, Completion: 5 * time.Second,
		}, session.StatusReport().Timing)
	})
}

func TestFallbackTiming(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		session := newTestSession(t)
		handler := session.Handler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusPartialContent)
			time.Sleep(2 * time.Second)
			_, _ = w.Write([]byte{1})
		}))
		send := func() {
			handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/blobs/example", http.NoBody))
		}
		var wg sync.WaitGroup
		wg.Go(send)
		synctest.Wait()
		time.Sleep(time.Second)
		wg.Go(send)
		synctest.Wait()
		require.Equal(t, time.Second, session.StatusReport().Timing.Fallback)
		wg.Wait()
		report := session.StatusReport()
		require.Equal(t, 3*time.Second, report.Timing.Fallback)
		require.EqualValues(t, 2, report.FallbackBytes)
	})
}

type datagramList struct {
	data [][]byte
}

func (l *datagramList) Read(p []byte) (int, error) {
	if len(l.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, l.data[0])
	l.data = l.data[1:]
	return n, nil
}

func (l *datagramList) SetReadDeadline(time.Time) error { return nil }
