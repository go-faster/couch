package coordinator

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProtectedSessionRequiresAuthentication(t *testing.T) {
	t.Parallel()

	m := newTestManifest(t)
	m.Encrypted = true
	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	_, err = NewSession(m, []string{"alice"})
	require.Error(t, err)
	s, err := NewProtectedSession(m, []string{"alice"}, time.Now().Add(time.Minute), key)
	require.NoError(t, err)
	handler := s.Handler(http.NotFoundHandler())
	for _, path := range []string{"/v1/agents/alice/manifest", "/blobs/sha256:example"} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, http.NoBody))
		require.Equal(t, http.StatusForbidden, w.Code)
	}
	status, err := json.Marshal(s.StatusReport())
	require.NoError(t, err)
	require.Contains(t, string(status), `"encrypted":true`)
	require.NotContains(t, string(status), `"key"`)
	require.NotContains(t, string(status), `"signature"`)
}
