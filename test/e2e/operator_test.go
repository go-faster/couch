//go:build integration

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"

	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/internal/operator"
)

func TestOperator(t *testing.T) {
	s := newKindScenario(t)
	s.createOperatorSecret()
	s.kubectl("apply", "-f", "../../deploy/helm/couch-operator/crds/imageprewarm.yaml")
	s.kubectl("wait", "--for=condition=Established", "crd/imageprewarms.couch.go-faster.org", "--timeout=30s")
	s.kubectl("create", "serviceaccount", "prewarm")
	s.kubectl("create", "role", "prewarm", "--verb=get,list,watch", "--resource=imageprewarms.couch.go-faster.org")
	s.kubectl("create", "role", "prewarm-status", "--verb=update", "--resource=imageprewarms.couch.go-faster.org/status")
	s.kubectl("create", "clusterrole", "prewarm-nodes", "--verb=list", "--resource=nodes")
	for _, role := range []string{"prewarm", "prewarm-status"} {
		s.kubectl("create", "rolebinding", role, "--role="+role, "--serviceaccount="+couchNamespace+":prewarm")
	}
	s.kubectl("create", "clusterrolebinding", "prewarm-nodes", "--clusterrole=prewarm-nodes", "--serviceaccount="+couchNamespace+":prewarm")
	s.checkOperatorPermissions("prewarm")
	s.startOperatorPod()
	s.verifyPrewarm()
}

func (s *scenario) createOperatorSecret() {
	s.t.Helper()
	s.kubectl("create", "secret", "generic", "prewarm-tls",
		"--from-file=tls.crt="+filepath.Join(s.lab.dir, "operator.pem"),
		"--from-file=tls.key="+filepath.Join(s.lab.dir, "operator.key"),
		"--from-file=ca.crt="+filepath.Join(s.lab.dir, "ca.pem"))
}

func (s *scenario) checkOperatorPermissions(account string) {
	s.t.Helper()
	identity := "--as=system:serviceaccount:" + couchNamespace + ":" + account
	for _, args := range [][]string{
		{"get", "secrets"}, {"update", "configmaps"}, {"update", "imageprewarms"},
		{"list", "imageprewarms", "-n", "default"}, {"update", "nodes"},
	} {
		out, err := command(s.t.Context(), s.kubeCommand(append([]string{"auth", "can-i", identity}, args...)...)...)
		require.Error(s.t, err, "operator should be denied %v", args)
		require.Contains(s.t, err.Error(), "no", "%s", out)
	}
}

func (s *scenario) startOperatorPod() {
	s.t.Helper()
	manifest := fmt.Sprintf(`apiVersion: v1
kind: Pod
metadata:
  name: prewarm
spec:
  serviceAccountName: prewarm
  containers:
    - name: operator
      image: ghcr.io/go-faster/couch:%s
      imagePullPolicy: Never
      command: ["/usr/local/bin/couch-operator"]
      args:
        - -namespace=%s
        - -coordinator=%s
        - -tls-cert=/tls/tls.crt
        - -tls-key=/tls/tls.key
        - -tls-ca=/tls/ca.crt
      envFrom:
        - configMapRef:
            name: couch-config
      volumeMounts:
        - name: tls
          mountPath: /tls
          readOnly: true
  volumes:
    - name: tls
      secret:
        secretName: prewarm-tls
`, s.lab.name, couchNamespace, s.lab.address)
	s.applyOperatorManifest("operator", manifest)
	s.kubectl("wait", "--for=condition=Ready", "pod/prewarm", "--timeout=45s")
}

func (s *scenario) applyOperatorManifest(name, manifest string) {
	s.t.Helper()
	path := filepath.Join(s.lab.dir, name+".yaml")
	require.NoError(s.t, os.WriteFile(path, []byte(manifest), 0o600))
	s.kubectl("apply", "-f", path)
}

func (s *scenario) requestPrewarm(name, image string) {
	s.t.Helper()
	s.applyOperatorManifest(name, fmt.Sprintf(`apiVersion: couch.go-faster.org/v1alpha1
kind: ImagePrewarm
metadata:
  name: %s
spec:
  image: %s
  platform: %s
  nodeSelector:
    pool: test
`, name, image, s.lab.platform))
}

func (s *scenario) waitForPrewarm(name, phase string) operator.Status {
	s.t.Helper()
	var status operator.Status
	waitFor(s.t, 75*time.Second, "image prewarm "+name+" "+phase, func(ctx context.Context) (bool, error) {
		text, err := command(ctx, s.kubeCommand("get", "imageprewarm", name, "-o", "json")...)
		if err != nil {
			return false, err
		}
		var obj struct {
			Status operator.Status `json:"status"`
		}
		if err := json.Unmarshal([]byte(text), &obj); err != nil {
			return false, err
		}
		status = obj.Status
		if status.Phase == "Failed" && phase != "Failed" {
			s.t.Fatalf("prewarm failed: %+v", status)
		}
		return status.Phase == phase, nil
	})
	return status
}

func (s *scenario) verifyPrewarm() {
	s.t.Helper()
	lab := s.lab
	image := lab.pushFixture(s.t, lab.endpoint+"/sample:latest", "e2e-ok", lab.receivers)
	s.requestPrewarm("pending", image.image)
	pending := s.waitForPrewarm("pending", "Pending")
	require.Empty(s.t, pending.JobID)
	s.kubectl("delete", "imageprewarm", "pending")
	// Each label update is a separate API operation. Finish both before
	// submitting a request whose first matching snapshot must include both.
	s.kubectl("label", "node", lab.receivers[0].node, lab.receivers[1].node, "pool=test")
	s.kubectl("wait", "--for=condition=Ready", "node/"+lab.receivers[0].node, "node/"+lab.receivers[1].node, "--timeout=30s")
	s.requestPrewarm("example", image.image)
	status := s.waitForPrewarm("example", "Complete")
	require.True(s.t, meta.IsStatusConditionTrue(status.Conditions, "Ready"))
	require.Equal(s.t, []string{lab.receivers[0].node, lab.receivers[1].node}, status.Nodes)
	require.Equal(s.t, image.image, status.ResolvedImage)
	checkpoint, err := lab.journal.Load(s.t.Context())
	require.NoError(s.t, err)
	require.Len(s.t, checkpoint.Jobs, 1)
	require.Equal(s.t, status.JobID, checkpoint.Jobs[0].Status.ID)
	require.Equal(s.t, jobs.Complete, checkpoint.Jobs[0].Status.Phase)
	for _, worker := range lab.receivers {
		s.requireLocalPod(worker, "prewarm-"+worker.node, status.ResolvedImage, "IfNotPresent", image)
	}

	s.requestPrewarm("denied", "unlisted.example/app:v1")
	failed := s.waitForPrewarm("denied", "Failed")
	require.True(s.t, meta.IsStatusConditionFalse(failed.Conditions, "Ready"))
	require.Equal(s.t, "DeliveryFailed", failed.Conditions[0].Reason)
}
