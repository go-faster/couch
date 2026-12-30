package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/mtls"
)

func TestCertificateIssuance(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca")
	require.NoError(t, run(t.Context(), []string{"cert", "ca", "-out", ca}))
	roots := x509.NewCertPool()
	pem, err := os.ReadFile(filepath.Join(ca, "ca.crt"))
	require.NoError(t, err)
	require.True(t, roots.AppendCertsFromPEM(pem))
	for _, tc := range []struct {
		name    string
		args    []string
		uri     string
		address string
	}{
		{"agent", []string{"-role", "agent", "-id", "worker-a"}, "spiffe://couch/agent/worker-a", ""},
		{"distributor", []string{"-role", "distributor", "-id", "store-a", "-ip", "192.0.2.10"}, "spiffe://couch/distributor/store-a", "192.0.2.10"},
		{"operator", []string{"-role", "operator", "-id", "deployer"}, "spiffe://couch/operator/deployer", ""},
		{"coordinator", []string{"-role", "coordinator", "-dns", "couch.example"}, "", "couch.example"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dest := filepath.Join(dir, tc.name)
			args := append([]string{"cert", "issue", "-ca", ca, "-out", dest}, tc.args...)
			require.NoError(t, run(t.Context(), args))
			files := mtls.Files{Cert: filepath.Join(dest, "tls.crt"), Key: filepath.Join(dest, "tls.key"), CA: filepath.Join(dest, "ca.crt")}
			pair, err := tls.LoadX509KeyPair(files.Cert, files.Key)
			require.NoError(t, err)
			require.NoFileExists(t, filepath.Join(dest, "ca.key"))
			if runtime.GOOS != "windows" {
				info, err := os.Stat(files.Key)
				require.NoError(t, err)
				require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
			}
			if tc.uri != "" {
				require.Len(t, pair.Leaf.URIs, 1)
				require.Equal(t, tc.uri, pair.Leaf.URIs[0].String())
				_, err = pair.Leaf.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
				require.NoError(t, err)
			}
			_, err = pair.Leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: tc.address})
			if tc.address == "" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			if tc.name == "distributor" {
				cfg, err := files.Server()
				require.NoError(t, err)
				id, err := mtls.DistributorID(cfg)
				require.NoError(t, err)
				require.Equal(t, "store-a", id)
			}
			require.Error(t, run(t.Context(), args))
			unchanged, err := os.ReadFile(files.Cert)
			require.NoError(t, err)
			require.Contains(t, string(unchanged), "BEGIN CERTIFICATE")
		})
	}
}

func TestCertificateRejections(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca")
	require.NoError(t, certificate([]string{"ca", "-out", ca, "-duration", "2h"}, io.Discard))
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"wrong role", []string{"-role", "root", "-id", "worker"}},
		{"invalid ID", []string{"-role", "agent", "-id", "worker/a"}},
		{"wrong SAN", []string{"-role", "agent", "-id", "worker", "-dns", "worker.example"}},
		{"invalid IP", []string{"-role", "distributor", "-id", "store", "-ip", "host.example"}},
		{"invalid DNS", []string{"-role", "distributor", "-id", "store", "-dns", "*.example"}},
		{"missing address", []string{"-role", "coordinator"}},
		{"after CA expiry", []string{"-role", "agent", "-id", "worker", "-duration", "3h"}},
		{"negative validity", []string{"-role", "agent", "-id", "worker", "-duration", "-1h"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dest := filepath.Join(dir, "leaf")
			require.Error(t, certificate(append([]string{"issue", "-ca", ca, "-out", dest}, tc.args...), io.Discard))
			require.NoDirExists(t, dest)
		})
	}
}

func TestCertificateRequest(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		role    string
		address []string
		usages  []string
	}{
		{"agent", nil, []string{"digital signature", "client auth"}},
		{"distributor", []string{"-dns", "store.example"}, []string{"digital signature", "client auth", "server auth"}},
	} {
		t.Run(tc.role, func(t *testing.T) {
			var out bytes.Buffer
			args := append([]string{"request", "-name", "store-a", "-role", tc.role, "-id", "node-a"}, tc.address...)
			require.NoError(t, certificate(args, &out))
			var obj struct {
				Kind string
				Spec struct {
					SecretName   string
					URIs, Usages []string
					IssuerRef    struct{ Name string }
				}
			}
			require.NoError(t, json.Unmarshal(out.Bytes(), &obj))
			require.Equal(t, "Certificate", obj.Kind)
			require.Equal(t, "store-a", obj.Spec.SecretName)
			require.Equal(t, "couch-issuer", obj.Spec.IssuerRef.Name)
			require.Equal(t, []string{"spiffe://couch/" + tc.role + "/node-a"}, obj.Spec.URIs)
			require.Equal(t, tc.usages, obj.Spec.Usages)
		})
	}
}
