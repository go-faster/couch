//go:build integration

package fleet

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/mtls"
)

func TestVerifiedNodeCertificate(t *testing.T) {
	t.Parallel()

	public, private, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		URIs:        []*url.URL{{Scheme: "spiffe", Host: "couch", Path: "/agent/alice"}},
	}
	data, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(data)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	r := registry(t)
	server := httptest.NewUnstartedServer(mtls.Authenticate(r.Handler(http.NotFoundHandler())))
	server.TLS = &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots, MinVersion: tls.VersionTLS13}
	server.StartTLS()
	t.Cleanup(server.Close)
	transport := server.Client().Transport.(*http.Transport).Clone()
	transport.TLSClientConfig.Certificates = []tls.Certificate{{Certificate: [][]byte{data}, PrivateKey: private}}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport}
	require.NoError(t, Report(t.Context(), client, server.URL, "alice", receiver()))
	require.ErrorIs(t, Report(t.Context(), client, server.URL, "bob", receiver()), ErrDenied)
	require.Len(t, r.Snapshot(time.Now()).Nodes, 2)
}
