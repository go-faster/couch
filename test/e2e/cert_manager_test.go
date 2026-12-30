//go:build integration

package e2e

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCertManager(t *testing.T) {
	manifest := os.Getenv("COUCH_TEST_CERT_MANAGER")
	if manifest == "" {
		t.Skip("set COUCH_TEST_CERT_MANAGER to a local cert-manager manifest")
	}
	s := prepareKindScenario(t)
	lab := s.lab
	s.certManager = true
	// Preload the same release as the manifest on the private kind network.
	archive := filepath.Join(lab.dir, "cert-manager.tar")
	mustCommand(t, "docker", "image", "save", "--platform", lab.platform, "-o", archive,
		"quay.io/jetstack/cert-manager-controller:v1.22.0",
		"quay.io/jetstack/cert-manager-cainjector:v1.22.0",
		"quay.io/jetstack/cert-manager-webhook:v1.22.0")
	cmd := exec.CommandContext(t.Context(), "kind", "load", "image-archive", "--name", lab.name, archive)
	cmd.Env = append(os.Environ(), "KIND_EXPERIMENTAL_DOCKER_NETWORK="+lab.name)
	_, err := result(cmd)
	require.NoError(t, err)
	kubeconfig := filepath.Join(lab.dir, "kubeconfig")
	mustCommand(t, "kubectl", "--kubeconfig", kubeconfig, "apply", "-f", manifest)
	// Match the lab's direct API address for the cert-manager controllers.
	s.kubectl("-n", "cert-manager", "set", "env", "deployment", "--all",
		"KUBERNETES_SERVICE_HOST="+lab.ip, "KUBERNETES_SERVICE_PORT=6443")
	// The API server must be able to reach the admission webhook. Keep it
	// on the control plane's network, using a port distinct from kubelet.
	s.kubectl("-n", "cert-manager", "patch", "deployment/cert-manager-webhook", "--type=json", "-p", fmt.Sprintf(`[
	  {"op":"add","path":"/spec/template/spec/hostNetwork","value":true},
	  {"op":"add","path":"/spec/template/spec/nodeName","value":%q},
	  {"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--dynamic-serving-dns-names=localhost"},
	  {"op":"replace","path":"/spec/template/spec/containers/0/args/1","value":"--secure-port=10443"},
	  {"op":"replace","path":"/spec/template/spec/containers/0/ports/0/containerPort","value":10443}
	]`, lab.sender))
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	for _, name := range []string{"cert-manager", "cert-manager-webhook", "cert-manager-cainjector"} {
		_, err := result(exec.CommandContext(ctx, "kubectl", "--kubeconfig", kubeconfig, "-n", "cert-manager", "rollout", "status", "deployment/"+name, "--timeout=90s"))
		if err != nil {
			t.Log(mustCommand(t, "kubectl", "--kubeconfig", kubeconfig, "-n", "cert-manager", "logs", "deployment/"+name, "--tail=10"))
		}
		require.NoError(t, err)
	}
	// This lab's control plane cannot reach the webhook ClusterIP. Use
	// the local TLS endpoint and retain cert-manager's injected CA bundle.
	for kind, path := range map[string]string{"validatingwebhookconfiguration": "validate", "mutatingwebhookconfiguration": "mutate"} {
		s.kubectl("patch", kind+"/cert-manager-webhook", "--type=json", "-p", fmt.Sprintf(`[
		  {"op":"remove","path":"/webhooks/0/clientConfig/service"},
		  {"op":"add","path":"/webhooks/0/clientConfig/url","value":"https://localhost:10443/%s"}
		]`, path))
	}
	s.installCouch()
	s.helm("install", "prewarm", "../../deploy/helm/couch-operator", "--wait", "--timeout=90s",
		"--set-string", "image.tag="+lab.name, "--set-string", "image.pullPolicy=Never",
		"--set-string", "coordinator.url="+lab.address, "--set-string", "tls.issuerRef.name=couch-issuer",
		"--set-string", "tls.caConfigMap=couch-ca", "--set-string", "extraEnv[0].name=KUBERNETES_SERVICE_HOST",
		"--set-string", "extraEnv[0].value="+lab.ip, "--set-string", "extraEnv[1].name=KUBERNETES_SERVICE_PORT",
		"--set-string", "extraEnv[1].value=6443")
	s.verifyPrewarm()
	ids := func() string {
		return mustCommand(t, s.kubeCommand("get", "pods", "-o", "jsonpath={.items[*].metadata.uid}")...)
	}
	before := ids()
	names := []string{"couch-coordinator", "prewarm"}
	for _, name := range names {
		s.kubectl("patch", "certificate", name, "--type=merge", "-p", `{"spec":{"privateKey":{"size":384}}}`)
	}
	for _, name := range names {
		_, err := result(exec.CommandContext(ctx, "kubectl", "--kubeconfig", kubeconfig, "-n", couchNamespace, "wait", "--for=jsonpath={.status.revision}=2", "certificate/"+name, "--timeout=90s"))
		if err != nil {
			t.Log(mustCommand(t, s.kubeCommand("describe", "certificate", name)...))
			t.Log(mustCommand(t, s.kubeCommand("-n", "cert-manager", "logs", "deployment/cert-manager", "--tail=12")...))
		}
		require.NoError(t, err)
	}
	s.waitForRenewedCoordinator()
	s.requestPrewarm("after-renewal", s.waitForPrewarm("example", "Complete").ResolvedImage)
	s.waitForPrewarm("after-renewal", "Complete")
	require.Equal(t, before, ids())
}

func (s *scenario) waitForRenewedCoordinator() {
	s.t.Helper()
	encoded := mustCommand(s.t, s.kubeCommand("get", "secret/couch-coordinator-tls", "-o", `jsonpath={.data.tls\.crt}`)...)
	data, err := base64.StdEncoding.DecodeString(encoded)
	require.NoError(s.t, err)
	block, _ := pem.Decode(data)
	require.NotNil(s.t, block)
	leaf, err := x509.ParseCertificate(block.Bytes)
	require.NoError(s.t, err)
	waitFor(s.t, 2*time.Minute, "rotated certificate on a live coordinator", func(ctx context.Context) (bool, error) {
		// The private kind network is reachable from the sender.
		out, err := nodeCommand(ctx, s.lab.sender, "openssl", "s_client", "-connect", net.JoinHostPort(s.lab.ip, "8443"),
			"-cert", nodeDir+"/operator.pem", "-key", nodeDir+"/operator.key", "-CAfile", nodeDir+"/ca.pem",
			"-verify_return_error", "-verify_ip", s.lab.ip, "-showcerts")
		if err != nil {
			return false, err
		}
		presented, _ := pem.Decode([]byte(out))
		if presented == nil {
			return false, fmt.Errorf("coordinator did not return a certificate")
		}
		peer, err := x509.ParseCertificate(presented.Bytes)
		return err == nil && peer.Equal(leaf), err
	})
}

func (s *scenario) installIssuer(caKey ed25519.PrivateKey) {
	s.t.Helper()
	encoded, err := x509.MarshalPKCS8PrivateKey(caKey)
	require.NoError(s.t, err)
	key := filepath.Join(s.lab.dir, "issuer.key")
	writePEM(s.t, key, "PRIVATE KEY", encoded)
	ca := filepath.Join(s.lab.dir, "ca.pem")
	s.kubectl("create", "secret", "tls", "couch-issuer", "--cert="+ca, "--key="+key)
	s.kubectl("create", "configmap", "couch-ca", "--from-file=ca.crt="+ca)
	s.applyOperatorManifest("issuer", `apiVersion: cert-manager.io/v1
kind: Issuer
metadata:
  name: couch-issuer
spec:
  ca:
    secretName: couch-issuer
`)
	s.kubectl("wait", "--for=condition=Ready", "issuer/couch-issuer", "--timeout=60s")
}
