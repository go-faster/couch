//go:build integration

package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const interruptedBytes = 1024

// TestRegistryProxy is launched as a subprocess on the disposable sender.
func TestRegistryProxy(t *testing.T) {
	target := os.Getenv("COUCH_TEST_PROXY_TARGET")
	if target == "" {
		t.Skip("registry fault injector for the shared image lab")
	}
	upstream, err := url.Parse("http://" + target)
	require.NoError(t, err)
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	digest := os.Getenv("COUCH_TEST_INTERRUPT_DIGEST")
	hold := os.Getenv("COUCH_TEST_HOLD_DIGEST")
	var interrupted, held atomic.Bool
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/held" {
			if !held.Load() {
				http.NotFound(w, r)
			}
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/v2/sample/blobs/"+hold && held.CompareAndSwap(false, true) {
			// A crash closes the first request. The retry can read the layer normally.
			<-r.Context().Done()
			return
		}
		if r.URL.Path == "/interrupted" {
			if interrupted.Load() {
				_, _ = fmt.Fprint(w, interruptedBytes)
			}
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/v2/sample/blobs/"+digest && interrupted.CompareAndSwap(false, true) {
			// A short successful response forces a failed ingest and a
			// new whole-blob acquisition, rather than a range continuation.
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", fmt.Sprint(interruptedBytes))
			_, _ = w.Write(make([]byte, interruptedBytes))
			return
		}
		proxy.ServeHTTP(w, r)
	})
	server := http.Server{Addr: "127.0.0.1:5001", Handler: handler, ReadHeaderTimeout: time.Second}
	err = server.ListenAndServe()
	if !errors.Is(err, http.ErrServerClosed) {
		require.NoError(t, err)
	}
}

func (s *scenario) interruptLayer(digest string) {
	s.t.Helper()
	s.startRegistryProxy("COUCH_TEST_INTERRUPT_DIGEST=" + digest)
}

func (s *scenario) startRegistryProxy(fault string) {
	s.t.Helper()
	const binary = "registry-proxy"
	cmd := exec.CommandContext(s.t.Context(), "go", "test", "-c", "-tags=integration", "-o", filepath.Join(s.lab.dir, binary), ".")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOTMPDIR="+s.lab.dir)
	_, err := result(cmd)
	require.NoError(s.t, err)
	s.lab.copyFile(s.t, s.lab.sender, binary)
	mustNode(s.t, s.lab.sender, "chmod", "0700", nodeDir+"/"+binary)
	s.origin = "127.0.0.1:5001"
	startNodeProcess(s.t, s.lab.dir, s.lab.sender, s.dir, "proxy", "env", "COUCH_TEST_PROXY_TARGET="+s.lab.origin,
		fault, nodeDir+"/"+binary, "-test.run=^TestRegistryProxy$")
	waitFor(s.t, 10*time.Second, "registry proxy", func(ctx context.Context) (bool, error) {
		_, err := nodeCommand(ctx, s.lab.sender, "curl", "--fail", "--silent", "http://"+s.origin+"/v2/")
		return err == nil, err
	})
}
