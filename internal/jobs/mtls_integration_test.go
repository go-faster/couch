//go:build integration

package jobs

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/mtls"
	"github.com/go-faster/couch/internal/protocol"
)

func TestProtectedGrant(t *testing.T) {
	t.Parallel()

	ca, key := newCA(t)
	m, err := protocol.NewManifest(netip.MustParseAddrPort("239.255.42.99:5000"), 5, sha256.Sum256([]byte("couch")))
	require.NoError(t, err)
	m.Encrypted = true
	session, err := coordinator.NewProtectedSession(m, []string{"alice"}, time.Now().Add(time.Minute))
	require.NoError(t, err)
	server := httptest.NewUnstartedServer(mtls.Authenticate(session.Handler(nil)))
	serverFiles := tlsFiles(t, ca, serverLeaf(t, ca, key))
	config, err := serverFiles.Server()
	require.NoError(t, err)
	server.Listener = mtls.Listen(server.Config, server.Listener, config)
	server.Start()
	t.Cleanup(server.Close)
	address := "https://" + server.Listener.Addr().String()

	client := func(files mtls.Files) *coordinator.Client {
		httpClient, err := files.Client()
		require.NoError(t, err)
		t.Cleanup(httpClient.CloseIdleConnections)
		c, err := coordinator.NewClient(address, "alice", httpClient)
		require.NoError(t, err)
		return c
	}
	aliceFiles := tlsFiles(t, ca, newLeaf(t, ca, key, "spiffe://couch/agent/alice"))
	alice := client(aliceFiles)
	got, err := alice.ProtectedManifest(t.Context(), m)
	require.NoError(t, err)
	require.True(t, got.Matches(m))

	// Rotate both endpoints while the same grant is active. The new
	// connection must verify the new signature and retain the group key.
	nextCA, nextKey := newCA(t)
	replaceFiles(t, serverFiles, nextCA, serverLeaf(t, nextCA, nextKey))
	replaceFiles(t, aliceFiles, nextCA, newLeaf(t, nextCA, nextKey, "spiffe://couch/agent/alice"))
	rotated, err := alice.ProtectedManifest(t.Context(), m)
	require.NoError(t, err)
	require.Equal(t, got.Expires(), rotated.Expires())
	packet := protocol.Packet{TransferID: m.TransferID, Payload: []byte("couch")}
	wire, err := got.Seal(nil, packet)
	require.NoError(t, err)
	opened, err := rotated.Open(wire)
	require.NoError(t, err)
	require.Equal(t, packet, opened)
	for _, uri := range []string{"spiffe://couch/agent/bob", "spiffe://couch/operator/admin"} {
		_, err := client(tlsFiles(t, nextCA, newLeaf(t, nextCA, nextKey, uri))).ProtectedManifest(t.Context(), m)
		require.ErrorContains(t, err, "404")
	}
	require.NoError(t, alice.Report(t.Context(), m.TransferID, coordinator.Complete))
	_, err = alice.ProtectedManifest(t.Context(), m)
	require.ErrorContains(t, err, "410")
}

func tlsFiles(t *testing.T, ca *x509.Certificate, cert tls.Certificate) mtls.Files {
	t.Helper()
	dir := t.TempDir()
	files := mtls.Files{CA: filepath.Join(dir, "ca.pem"), Cert: filepath.Join(dir, "tls.crt"), Key: filepath.Join(dir, "tls.key")}
	replaceFiles(t, files, ca, cert)
	return files
}

func replaceFiles(t *testing.T, files mtls.Files, ca *x509.Certificate, cert tls.Certificate) {
	t.Helper()
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	require.NoError(t, err)
	for path, block := range map[string]pem.Block{
		files.Cert: {Type: "CERTIFICATE", Bytes: cert.Certificate[0]},
		files.Key:  {Type: "PRIVATE KEY", Bytes: key},
		files.CA:   {Type: "CERTIFICATE", Bytes: ca.Raw},
	} {
		require.NoError(t, os.WriteFile(path+".tmp", pem.EncodeToMemory(&block), 0o600))
		require.NoError(t, os.Rename(path+".tmp", path))
	}
}

func serverLeaf(t *testing.T, ca *x509.Certificate, key ed25519.PrivateKey) tls.Certificate {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(2), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	data, err := x509.CreateCertificate(rand.Reader, leaf, ca, pub, key)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{data}, PrivateKey: priv}
}

func TestAuthenticatedOffers(t *testing.T) {
	t.Parallel()

	ca, key := newCA(t)
	started := make(chan struct{})
	service := New(time.Minute, func(ctx context.Context, _ Preparation) (*Delivery, error) {
		return &Delivery{
			Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			}),
			Run: func() error {
				close(started)
				<-ctx.Done()
				return ctx.Err()
			},
			Reports: func() []coordinator.StatusReport { return nil },
			Close:   func() error { return nil },
		}, nil
	})
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	server := httptest.NewUnstartedServer(mtls.Authenticate(service.Handler()))
	server.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots, MinVersion: tls.VersionTLS13}
	server.StartTLS()
	t.Cleanup(server.Close)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- service.Run(ctx) }()
	defer func() {
		cancel()
		require.NoError(t, <-done)
	}()

	leafClient := func(sans ...string) Client {
		transport := server.Client().Transport.(*http.Transport).Clone()
		transport.TLSClientConfig.Certificates = []tls.Certificate{newLeaf(t, ca, key, sans...)}
		t.Cleanup(transport.CloseIdleConnections)
		return Client{HTTP: &http.Client{Transport: transport}}
	}
	operator := leafClient("spiffe://couch/operator/admin")
	alice := leafClient("spiffe://couch/agent/alice")
	bob := leafClient("spiffe://couch/agent/bob")
	ambiguous := leafClient("spiffe://couch/agent/alice", "spiffe://couch/operator/admin")

	job := Request{Image: "test.local/example:latest", Platform: "linux/amd64", Agents: []string{"alice"}}
	_, err := (Client{HTTP: server.Client()}).Submit(ctx, server.URL, job)
	require.Error(t, err)
	_, err = alice.Submit(ctx, server.URL, job)
	require.ErrorContains(t, err, "403")
	_, err = ambiguous.Submit(ctx, server.URL, job)
	require.ErrorContains(t, err, "401")
	address, err := operator.SubmitWithKey(ctx, server.URL, job, "same")
	require.NoError(t, err)
	<-started
	replay, err := operator.SubmitWithKey(ctx, server.URL, job, "same")
	require.NoError(t, err)
	require.Equal(t, address, replay)
	other := leafClient("spiffe://couch/operator/other")
	otherURL, err := other.SubmitWithKey(ctx, server.URL, job, "same")
	require.NoError(t, err)
	require.NotEqual(t, address, otherURL)

	offer, err := alice.Next(ctx, server.URL, "alice", "")
	require.NoError(t, err)
	require.NotEmpty(t, offer.Attempt)
	require.NotZero(t, offer.ExpiresAt)
	offeredURL, err := JobURL(server.URL, offer.ID)
	require.NoError(t, err)
	require.Equal(t, address, offeredURL)
	id, err := operator.SubmitID(ctx, server.URL, job, "same")
	require.NoError(t, err)
	require.Equal(t, offer.ID, id)
	status, err := operator.Status(ctx, server.URL, id)
	require.NoError(t, err)
	require.Equal(t, job, status.Request)
	require.Equal(t, Running, status.Phase)
	_, err = operator.Status(ctx, server.URL, "missing")
	require.ErrorIs(t, err, ErrJobNotFound)
	_, err = alice.Status(ctx, server.URL, id)
	require.ErrorContains(t, err, "403")
	noOffer, err := alice.Next(ctx, server.URL, "alice", offer.Attempt)
	require.NoError(t, err)
	require.Empty(t, noOffer)
	noOffer, err = bob.Next(ctx, server.URL, "bob", "")
	require.NoError(t, err)
	require.Empty(t, noOffer)
	_, err = bob.Next(ctx, server.URL, "alice", "")
	require.ErrorIs(t, err, ErrUnauthorized)

	attemptURL, err := offer.JobURL(server.URL)
	require.NoError(t, err)
	endpoint, err := DeliveryURL(attemptURL)
	require.NoError(t, err)
	for _, tt := range []struct {
		name   string
		client Client
		want   int
	}{
		{name: "target agent", client: alice, want: http.StatusNoContent},
		{name: "other agent", client: bob, want: http.StatusForbidden},
		{name: "operator", client: operator, want: http.StatusForbidden},
	} {
		t.Run(tt.name, func(t *testing.T) {
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/blobs/sha256:digest", http.NoBody)
			require.NoError(t, err)
			response, err := tt.client.HTTP.Do(request)
			require.NoError(t, err)
			defer func() { _ = response.Body.Close() }()
			require.Equal(t, tt.want, response.StatusCode)
		})
	}
}

func newCA(t *testing.T) (*x509.Certificate, ed25519.PrivateKey) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	ca := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	data, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(data)
	require.NoError(t, err)
	return cert, key
}

func newLeaf(t *testing.T, ca *x509.Certificate, key ed25519.PrivateKey, sans ...string) tls.Certificate {
	t.Helper()
	pub, leafKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<60))
	require.NoError(t, err)
	leaf := &x509.Certificate{
		SerialNumber: serial,
		NotBefore:    ca.NotBefore,
		NotAfter:     ca.NotAfter,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	for _, san := range sans {
		uri, err := url.Parse(san)
		require.NoError(t, err)
		leaf.URIs = append(leaf.URIs, uri)
	}
	data, err := x509.CreateCertificate(rand.Reader, leaf, ca, pub, key)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{data}, PrivateKey: leafKey}
}
