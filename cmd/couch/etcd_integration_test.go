//go:build integration

package main

import (
	"context"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-faster/sdk/zctx"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/go-faster/couch/internal/mtls"
)

func TestEtcdDaemon(t *testing.T) {
	endpoints := os.Getenv("COUCH_TEST_ETCD_ENDPOINTS")
	if endpoints == "" {
		t.Skip("set COUCH_TEST_ETCD_ENDPOINTS to a disposable etcd cluster")
	}
	// No containerd RPCs are needed to open the control listener.
	server := httptest.NewTLSServer(http.NotFoundHandler())
	defer server.Close()
	cert := server.TLS.Certificates[0]
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	require.NoError(t, err)
	dir := t.TempDir()
	write := func(name, kind string, data []byte) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0o600))
		return path
	}
	pemFile := write("cert.pem", "CERTIFICATE", cert.Certificate[0])
	keyFile := write("key.pem", "PRIVATE KEY", key)
	opts := etcdOptions{endpoints: server.URL, files: mtls.Files{CA: pemFile, Cert: pemFile, Key: keyFile}}
	cfg, err := opts.config(t.Context())
	require.NoError(t, err)
	require.NotNil(t, cfg.TLS.RootCAs)
	require.Len(t, cfg.TLS.Certificates, 1)
	opts.files.Key = ""
	_, err = opts.config(t.Context())
	require.ErrorContains(t, err, "load etcd TLS")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	listening := false
	logger := zap.New(zapcore.NewCore(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), zapcore.AddSync(os.Stderr), zap.InfoLevel),
		zap.Hooks(func(entry zapcore.Entry) error {
			if entry.Message == "Coordinator listening" {
				listening = true
				cancel()
			}
			return nil
		}))
	require.NoError(t, daemon(zctx.Base(ctx, logger), []string{
		"-listen", "127.0.0.1:0", "-containerd-socket", filepath.Join(dir, "containerd.sock"),
		"-etcd-endpoints", endpoints, "-etcd-prefix", "/couch-test/" + rand.Text(),
		"-tls-cert", pemFile, "-tls-ca", pemFile, "-tls-key", keyFile,
	}))
	require.True(t, listening)
}
