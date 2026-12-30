//go:build integration

package e2e

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func (l *lab) issueCertificates(t *testing.T) ed25519.PrivateKey {
	t.Helper()
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Couch e2e CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(time.Hour),
		BasicConstraintsValid: true,
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	cert, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	require.NoError(t, err)
	writePEM(t, filepath.Join(l.dir, "ca.pem"), "CERTIFICATE", cert)

	l.issueLeaf(t, ca, key, "daemon", &x509.Certificate{
		SerialNumber: big.NewInt(2), IPAddresses: []net.IP{net.ParseIP(l.ip)},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	l.issueLeaf(t, ca, key, "operator", clientCertificate(3, "/operator/lab"))
	for i, r := range l.receivers {
		l.issueLeaf(t, ca, key, r.id, clientCertificate(int64(i)+4, "/agent/"+r.id))
	}
	return key
}

func clientCertificate(serial int64, path string) *x509.Certificate {
	return &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		URIs:         []*url.URL{{Scheme: "spiffe", Host: "couch", Path: path}},
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
}

func (l *lab) issueLeaf(t *testing.T, ca *x509.Certificate, caKey ed25519.PrivateKey, name string, leaf *x509.Certificate) {
	t.Helper()
	leaf.NotBefore = ca.NotBefore
	leaf.NotAfter = ca.NotAfter
	leaf.KeyUsage = x509.KeyUsageDigitalSignature
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	cert, err := x509.CreateCertificate(rand.Reader, leaf, ca, pub, caKey)
	require.NoError(t, err)
	encoded, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	writePEM(t, filepath.Join(l.dir, name+".pem"), "CERTIFICATE", cert)
	writePEM(t, filepath.Join(l.dir, name+".key"), "PRIVATE KEY", encoded)
}

func writePEM(t *testing.T, path, kind string, data []byte) {
	t.Helper()
	pemData := pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data})
	require.NoError(t, os.WriteFile(path, pemData, 0o600))
}

func tlsFlags(name string) []string {
	return []string{"-tls-cert", nodeDir + "/" + name + ".pem", "-tls-key", nodeDir + "/" + name + ".key", "-tls-ca", nodeDir + "/ca.pem"}
}
