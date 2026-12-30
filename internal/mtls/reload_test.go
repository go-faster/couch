package mtls

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func testFiles(t *testing.T, dir string) Files {
	t.Helper()
	server := httptest.NewTLSServer(http.NotFoundHandler())
	defer server.Close()
	cert := server.TLS.Certificates[0]
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	require.NoError(t, err)
	files := Files{Cert: filepath.Join(dir, "tls.crt"), Key: filepath.Join(dir, "tls.key"), CA: filepath.Join(dir, "ca.crt")}
	require.NoError(t, os.MkdirAll(dir, 0o700))
	for path, block := range map[string]pem.Block{
		files.Cert: {Type: "CERTIFICATE", Bytes: cert.Certificate[0]},
		files.Key:  {Type: "PRIVATE KEY", Bytes: key},
		files.CA:   {Type: "CERTIFICATE", Bytes: cert.Certificate[0]},
	} {
		require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&block), 0o600))
	}
	return files
}

func TestReloadProjectedSecret(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	data := filepath.Join(dir, "..data")
	point := func(version string) {
		t.Helper()
		tmp := filepath.Join(dir, "..next")
		if err := os.Symlink(version, tmp); err != nil {
			t.Skipf("symlinks unavailable: %v", err)
		}
		require.NoError(t, os.Rename(tmp, data))
	}
	testFiles(t, filepath.Join(dir, "first"))
	point("first")
	files := Files{Cert: filepath.Join(data, "tls.crt"), Key: filepath.Join(data, "tls.key"), CA: filepath.Join(data, "ca.crt")}
	r, err := files.open(true)
	require.NoError(t, err)
	old := r.current()
	next := testFiles(t, filepath.Join(dir, "second"))
	require.NoError(t, os.WriteFile(next.Key, []byte("incomplete key"), 0o600))
	point("second")
	require.Same(t, old, r.current())
	require.NoError(t, os.Remove(next.Key))
	require.Same(t, old, r.current())
	testFiles(t, filepath.Join(dir, "third"))
	point("third")
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { _ = r.current() })
	}
	wg.Wait()
	current := r.current()
	require.NotSame(t, old, current)
	require.Same(t, current, r.current())
	require.NotNil(t, current.ClientCAs)
}

func TestTLSRequired(t *testing.T) {
	t.Parallel()
	files := testFiles(t, t.TempDir())
	client, err := files.Client()
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://example.test", http.NoBody)
	require.NoError(t, err)
	_, err = client.Do(req)
	require.ErrorContains(t, err, "requires HTTPS")
	files.CA = ""
	_, err = files.Server()
	require.ErrorContains(t, err, "TLS requires")
}

func TestGRPCReopensAfterRotation(t *testing.T) {
	t.Parallel()
	files := testFiles(t, t.TempDir())
	next := testFiles(t, t.TempDir())
	synctest.Test(t, func(t *testing.T) {
		creds, err := files.GRPC()
		require.NoError(t, err)
		client, server := net.Pipe()
		defer server.Close()
		cfg, err := files.load(true)
		require.NoError(t, err)
		cfg.NextProtos = []string{"h2"}
		cfg.ClientAuth = tls.NoClientCert
		ready := make(chan error, 1)
		go func() {
			ready <- tls.Server(server, cfg).HandshakeContext(t.Context())
		}()
		conn, _, err := creds.Clone().ClientHandshake(t.Context(), "127.0.0.1:2379", client)
		require.NoError(t, err)
		defer conn.Close()
		require.NoError(t, <-ready)
		// The server must see a disconnect even if all streams are idle.
		closed := make(chan error, 1)
		go func() {
			_, err := server.Read(make([]byte, 128))
			closed <- err
		}()
		require.NoError(t, os.Rename(next.Key, files.Key))
		time.Sleep(time.Second)
		synctest.Wait()
		select {
		case <-closed:
		default:
			t.Fatal("gRPC connection retained superseded credentials")
		}
	})
}
