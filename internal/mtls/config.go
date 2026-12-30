package mtls

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"
)

// Files points to a TLS key pair and trust bundle.
type Files struct {
	Cert string
	Key  string
	CA   string
}

// Enabled reports whether any TLS file is configured.
func (f Files) Enabled() bool {
	return f.Cert != "" || f.Key != "" || f.CA != ""
}

// Client loads a client certificate and verifies the peer with the configured CA.
func (f Files) Client() (*http.Client, error) {
	if !f.Enabled() {
		return http.DefaultClient, nil
	}
	reload, err := f.open(false)
	if err != nil {
		return nil, err
	}
	return &http.Client{
		Transport: &httpsTransport{reload: reload},
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 || req.URL.Host != via[0].URL.Host {
				return http.ErrUseLastResponse
			}
			return nil
		},
	}, nil
}

func (f Files) load(server bool) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(f.Cert, f.Key)
	if err != nil {
		return nil, fmt.Errorf("load TLS key pair: %w", err)
	}
	now := time.Now()
	if now.Before(cert.Leaf.NotBefore) || !now.Before(cert.Leaf.NotAfter) {
		return nil, errors.New("TLS certificate is outside its validity period")
	}
	pem, err := os.ReadFile(f.CA) // #nosec G304 -- Explicit operator-supplied CA bundle.
	if err != nil {
		return nil, fmt.Errorf("read TLS CA bundle: %w", err)
	}
	ca := x509.NewCertPool()
	if !ca.AppendCertsFromPEM(pem) {
		return nil, errors.New("TLS CA bundle contains no certificates")
	}
	cfg := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	if server {
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
		cfg.ClientCAs = ca
		cfg.SessionTicketsDisabled = true
	} else {
		cfg.RootCAs = ca
	}
	return cfg, nil
}

type httpsTransport struct {
	reload    *reload
	mu        sync.Mutex
	transport *http.Transport
	config    *tls.Config
}

func (t *httpsTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" {
		return nil, errors.New("mTLS requires HTTPS")
	}
	t.mu.Lock()
	config := t.reload.current()
	if t.config != config {
		if t.transport != nil {
			t.transport.CloseIdleConnections()
		}
		t.config = config
		t.transport = &http.Transport{TLSClientConfig: config.Clone(), ForceAttemptHTTP2: true}
	}
	transport := t.transport
	t.mu.Unlock()
	return transport.RoundTrip(req)
}

func (t *httpsTransport) CloseIdleConnections() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.transport != nil {
		t.transport.CloseIdleConnections()
	}
}
