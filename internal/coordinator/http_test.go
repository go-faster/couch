package coordinator

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestClientSession(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		m := newTestManifest(t)
		s, err := NewSession(m, []string{"alice", "bob"})
		require.NoError(t, err)
		h := http.StripPrefix("/couch", s.Handler(nil))
		client := &http.Client{Transport: inProcessTransport{handler: h}}
		alice, err := NewClient("http://coordinator.test/couch/", "alice", client)
		require.NoError(t, err)
		bob, err := NewClient("http://coordinator.test/couch/", "bob", client)
		require.NoError(t, err)
		unknown, err := NewClient("http://coordinator.test/couch/", "unknown", client)
		require.NoError(t, err)

		got, err := alice.Manifest(t.Context())
		require.NoError(t, err)
		require.Equal(t, m, got)
		_, err = unknown.Manifest(t.Context())
		require.ErrorContains(t, err, "404")
		require.ErrorContains(t, unknown.Report(t.Context(), m.TransferID, Complete), "404")
		stale := m.TransferID
		stale[0] ^= 0xff
		_, err = alice.Ready(t.Context(), stale)
		require.ErrorContains(t, err, "404")

		joined := make(chan error, 1)
		go func() {
			_, err := alice.Ready(t.Context(), m.TransferID)
			joined <- err
		}()
		synctest.Wait()
		require.Empty(t, joined)
		require.True(t, s.Status()[0].Prepared)
		done := make(chan error, 1)
		go func() {
			done <- s.Run(t.Context(), Deadlines{Ready: time.Second, Completion: time.Minute},
				func(context.Context) error { return nil })
		}()
		require.NoError(t, <-joined)
		fallback, err := bob.Ready(t.Context(), m.TransferID)
		require.NoError(t, err)
		require.False(t, fallback)
		require.NoError(t, alice.Report(t.Context(), m.TransferID, Complete))
		require.NoError(t, alice.Report(t.Context(), m.TransferID, Complete))
		require.ErrorContains(t, alice.Report(t.Context(), m.TransferID, Failed), "409")
		require.NoError(t, bob.Report(t.Context(), m.TransferID, Complete))
		require.NoError(t, <-done)
		req := httptest.NewRequest(http.MethodGet, "/couch/blobs/no-such-blob", http.NoBody)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		require.Equal(t, http.StatusNotFound, rec.Code)
	})
}

type inProcessTransport struct{ handler http.Handler }

func (t inProcessTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	t.handler.ServeHTTP(rec, req)
	return rec.Result(), nil
}
