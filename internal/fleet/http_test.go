package fleet

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/mtls"
)

func verifiedRequest(t *testing.T, handler http.Handler, method, path, identity, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
	if identity != "" {
		uri, err := url.Parse("spiffe://couch/" + identity)
		require.NoError(t, err)
		req.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{URIs: []*url.URL{uri}}}}}
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	return w
}

func TestAuthenticatedReports(t *testing.T) {
	t.Parallel()

	r := registry(t)
	handler := mtls.Authenticate(r.Handler(http.NotFoundHandler()))
	data, err := json.Marshal(receiver())
	require.NoError(t, err)
	agent := string(data)
	data, err = json.Marshal(sender())
	require.NoError(t, err)
	distributor := string(data)
	for _, tc := range []struct {
		name     string
		id       string
		identity string
		report   string
		status   int
	}{
		{"missing cert", "alice", "", agent, http.StatusUnauthorized},
		{"operator", "alice", "operator/admin", agent, http.StatusForbidden},
		{"wrong identity", "alice", "agent/bob", agent, http.StatusForbidden},
		{"self grant", "alice", "agent/alice", distributor, http.StatusForbidden},
		{"receiver as distributor", "two", "agent/two", distributor, http.StatusForbidden},
		{"unknown node", "mallory", "agent/mallory", agent, http.StatusForbidden},
		{"replace local", "one", "distributor/one", distributor, http.StatusForbidden},
		{"placement injection", "alice", "agent/alice", `{"placement":{"host":"fake"}}`, http.StatusBadRequest},
		{"invalid JSON", "alice", "agent/alice", agent + "{}", http.StatusBadRequest},
		{"oversize", "alice", "agent/alice", strings.Repeat(" ", 4096) + agent, http.StatusBadRequest},
		{"valid agent", "alice", "agent/alice", agent, http.StatusNoContent},
		{"valid distributor", "two", "distributor/two", distributor, http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := verifiedRequest(t, handler, http.MethodPut, nodesPath+tc.id, tc.identity, tc.report)
			require.Equal(t, tc.status, w.Code)
		})
	}
	w := verifiedRequest(t, handler, http.MethodGet, "/v1/fleet", "agent/alice", "")
	require.Equal(t, http.StatusForbidden, w.Code)
	w = verifiedRequest(t, handler, http.MethodGet, "/v1/fleet", "operator/admin", "")
	require.Equal(t, http.StatusOK, w.Code)
	var snapshot Snapshot
	require.NoError(t, json.NewDecoder(w.Body).Decode(&snapshot))
	require.Len(t, snapshot.Nodes, 3)
	require.Equal(t, receiver(), snapshot.Nodes["alice"].Capability)
	require.Equal(t, "host", snapshot.Nodes["alice"].Placement.Host)
	require.Equal(t, sender(), snapshot.Nodes["two"].Capability)
	require.True(t, snapshot.Nodes["two"].ExpiresAt.After(time.Now()))
}

func TestAuthenticatedMixedRoles(t *testing.T) {
	t.Parallel()

	roles := sender().Roles
	roles.Receive = true
	r, err := New(map[string]Grant{"one": {Roles: roles}, "two": {Roles: roles}}, "one", sender())
	require.NoError(t, err)
	handler := mtls.Authenticate(r.Handler(http.NotFoundHandler()))
	for _, tc := range []struct {
		id, identity string
		report       Capability
		want         int
	}{
		{"one", "agent/one", receiver(), http.StatusNoContent},
		{"one", "distributor/one", sender(), http.StatusForbidden},
		{"two", "distributor/two", sender(), http.StatusNoContent},
		{"two", "agent/two", receiver(), http.StatusNoContent},
		{"two", "agent/two", sender(), http.StatusForbidden},
		{"two", "distributor/two", receiver(), http.StatusForbidden},
	} {
		data, err := json.Marshal(tc.report)
		require.NoError(t, err)
		w := verifiedRequest(t, handler, http.MethodPut, nodesPath+tc.id, tc.identity, string(data))
		require.Equal(t, tc.want, w.Code)
	}
	view := r.Snapshot(time.Now())
	require.Equal(t, roles, view.Nodes["one"].Roles)
	require.Equal(t, roles, view.Nodes["two"].Roles)
}

func FuzzCapability(f *testing.F) {
	for _, report := range []Capability{receiver(), sender()} {
		data, err := json.Marshal(report)
		require.NoError(f, err)
		f.Add(string(data))
	}
	f.Add(`{"placement":{"host":"fake"}}`)
	f.Add(`{}{}`)
	f.Fuzz(func(t *testing.T, data string) {
		decode := func(body string) (Capability, error) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/v1/nodes/alice", strings.NewReader(body))
			return decodeCapability(httptest.NewRecorder(), req)
		}
		report, err := decode(data)
		if err != nil {
			return
		}
		require.LessOrEqual(t, len(data), 4096)
		encoded, err := json.Marshal(report)
		require.NoError(t, err)
		var decoded Capability
		require.NoError(t, json.Unmarshal(encoded, &decoded))
		require.Equal(t, report, decoded)
	})
}

func TestFleetPolicy(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		id    string
		grant Grant
	}{
		{"unknown source", "other", Grant{Roles: sender().Roles}},
		{"invalid node ID", "one/bad", Grant{Roles: sender().Roles}},
		{"empty roles", "one", Grant{}},
		{"missing acquire", "one", Grant{Roles: Roles{Cast: true, Seed: true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(map[string]Grant{tc.id: tc.grant}, "one", sender())
			require.Error(t, err)
		})
	}
}

type transport func(*http.Request) (*http.Response, error)

func (t transport) RoundTrip(req *http.Request) (*http.Response, error) {
	return t(req)
}

func TestReport(t *testing.T) {
	t.Parallel()

	r := registry(t)
	handler := mtls.Authenticate(r.Handler(http.NotFoundHandler()))
	client := &http.Client{Transport: transport(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, http.MethodPut, req.Method)
		require.Equal(t, "application/json", req.Header.Get("Content-Type"))
		req.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{URIs: []*url.URL{{
			Scheme: "spiffe", Host: "couch", Path: "/agent/alice",
		}}}}}}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		return w.Result(), nil
	})}
	require.NoError(t, Report(t.Context(), client, "https://daemon", "alice", receiver()))
	require.ErrorIs(t, Report(t.Context(), client, "https://daemon", "bob", receiver()), ErrDenied)
	require.Error(t, Report(t.Context(), client, "https://daemon", "../bob", receiver()))
	require.Contains(t, r.Snapshot(time.Now()).Nodes, "alice")
}
