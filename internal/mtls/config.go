package mtls

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"os"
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

// Server loads verified client authentication for the daemon.
func (f Files) Server() (*tls.Config, error) {
	config, roots, err := f.load()
	if err != nil {
		return nil, err
	}
	config.ClientAuth = tls.RequireAndVerifyClientCert
	config.ClientCAs = roots
	return config, nil
}

// ClientTLS loads a client certificate and the trusted server roots.
func (f Files) ClientTLS() (*tls.Config, error) {
	config, roots, err := f.load()
	if err != nil {
		return nil, err
	}
	config.RootCAs = roots
	return config, nil
}

// Client loads a client certificate and verifies the peer with the configured CA.
func (f Files) Client() (*http.Client, error) {
	if !f.Enabled() {
		return http.DefaultClient, nil
	}
	config, err := f.ClientTLS()
	if err != nil {
		return nil, err
	}
	transport := &http.Transport{TLSClientConfig: config, ForceAttemptHTTP2: true}
	return &http.Client{
		Transport: httpsTransport{transport},
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 || req.URL.Host != via[0].URL.Host {
				return http.ErrUseLastResponse
			}
			return nil
		},
	}, nil
}

func (f Files) load() (*tls.Config, *x509.CertPool, error) {
	if f.Cert == "" || f.Key == "" || f.CA == "" {
		return nil, nil, errors.New("TLS requires -tls-cert, -tls-key, and -tls-ca")
	}
	cert, err := tls.LoadX509KeyPair(f.Cert, f.Key)
	if err != nil {
		return nil, nil, fmt.Errorf("load TLS key pair: %w", err)
	}
	pem, err := os.ReadFile(f.CA) // #nosec G304 -- Explicit operator-supplied CA bundle.
	if err != nil {
		return nil, nil, fmt.Errorf("read TLS CA bundle: %w", err)
	}
	ca := x509.NewCertPool()
	if !ca.AppendCertsFromPEM(pem) {
		return nil, nil, errors.New("TLS CA bundle contains no certificates")
	}
	return &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}, ca, nil
}

type httpsTransport struct{ *http.Transport }

func (t httpsTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" {
		return nil, errors.New("mTLS requires HTTPS")
	}
	return t.Transport.RoundTrip(req)
}
