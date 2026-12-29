//go:build integration

package jobskube_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/internal/jobskube"
)

func TestKubernetesJournalRecovery(t *testing.T) {
	kubeconfig := os.Getenv("COUCH_TEST_KUBECONFIG")
	if kubeconfig == "" {
		t.Skip("set COUCH_TEST_KUBECONFIG to a disposable Kubernetes test cluster")
	}
	const namespace = "default"
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	name := createJournal(t, ctx, kubeconfig, namespace)
	journal, err := jobskube.Open(kubeconfig, namespace, name)
	require.NoError(t, err)

	initial, err := journal.Load(ctx)
	require.NoError(t, err)
	require.NoError(t, journal.Save(ctx, initial))
	require.ErrorIs(t, journal.Save(ctx, initial), jobs.ErrConflict)

	const pinned = "repo.example/image@sha256:selected"
	const group = "239.255.42.99:5000"
	blob := jobs.Blob{Digest: "sha256:selected", Size: 700, Group: group, TransferID: "first"}
	started := make(chan struct{})
	first, err := jobs.NewDurable(ctx, time.Minute, func(activeCtx context.Context, _ jobs.Preparation) (*jobs.Delivery, error) {
		return preparedDelivery(pinned, blob, func() error {
			close(started)
			<-activeCtx.Done()
			return activeCtx.Err()
		}), nil
	}, journal)
	require.NoError(t, err)
	server := httptest.NewServer(first.Handler())
	t.Cleanup(server.Close)
	client := jobs.Client{HTTP: server.Client()}
	request := jobs.Request{
		Image: "repo.example/image:latest", Platform: "linux/amd64", Agents: []string{"node-a"}, Registry: true,
	}
	firstURL, err := client.Submit(ctx, server.URL, request)
	require.NoError(t, err)
	request.Image = "repo.example/next:latest"
	secondURL, err := client.Submit(ctx, server.URL, request)
	require.NoError(t, err)
	require.NotEqual(t, firstURL, secondURL)

	firstCtx, stopFirst := context.WithCancel(ctx)
	defer stopFirst()
	stopped := make(chan error, 1)
	go func() { stopped <- first.Run(firstCtx) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first job did not start")
	}
	state, err := journal.Load(ctx)
	require.NoError(t, err)
	require.Len(t, state.Jobs, 2)
	require.Equal(t, jobs.Running, state.Jobs[0].Status.Phase)
	require.Equal(t, []jobs.Blob{blob}, state.Jobs[0].Attempt.Blobs)
	firstAttempt := state.Jobs[0].Attempt.ID
	require.Equal(t, jobs.Queued, state.Jobs[1].Status.Phase)
	stopFirst()
	require.NoError(t, <-stopped)

	state, err = journal.Load(ctx)
	require.NoError(t, err)
	require.Equal(t, firstAttempt, state.Jobs[0].Attempt.ID)
	// The first worker is stopped. Advance its lease to the expiry boundary.
	state.Jobs[0].Attempt.ExpiresAt = time.Now().Add(-time.Second)
	require.NoError(t, journal.Save(ctx, state))

	prepared := make(chan string, 2)
	recovered, err := jobs.NewDurable(ctx, time.Minute, func(activeCtx context.Context, req jobs.Preparation) (*jobs.Delivery, error) {
		retryBlob := blob
		retryBlob.TransferID = "retry"
		return preparedDelivery(pinned, retryBlob, func() error {
			current, err := journal.Load(activeCtx)
			if err != nil {
				return err
			}
			for _, entry := range current.Jobs {
				if entry.Status.Phase == jobs.Running && entry.Attempt.ID != firstAttempt &&
					entry.Attempt.Blobs[0].TransferID == retryBlob.TransferID {
					prepared <- req.Image
					return nil
				}
			}
			return errors.New("delivery started before the retry was durably reserved")
		}), nil
	}, journal)
	require.NoError(t, err)
	recoveryCtx, stopRecovery := context.WithCancel(ctx)
	defer stopRecovery()
	recoveryDone := make(chan error, 1)
	go func() { recoveryDone <- recovered.Run(recoveryCtx) }()
	for _, want := range []string{pinned, request.Image} {
		select {
		case got := <-prepared:
			require.Equal(t, want, got)
		case <-ctx.Done():
			t.Fatal("recovered jobs did not resume")
		}
	}
	require.Eventually(t, func() bool {
		finished, err := journal.Load(ctx)
		return err == nil && finished.Jobs[0].Status.Phase == jobs.Complete &&
			finished.Jobs[0].Runs == 2 && finished.Jobs[1].Status.Phase == jobs.Complete
	}, 5*time.Second, 20*time.Millisecond)
	stopRecovery()
	require.NoError(t, <-recoveryDone)
}

func preparedDelivery(image string, blob jobs.Blob, run func() error) *jobs.Delivery {
	return &jobs.Delivery{
		ResolvedImage: image,
		Blobs:         []jobs.Blob{blob},
		RateMiB:       10,
		Handler:       http.NotFoundHandler(),
		Run:           run,
		Reports:       func() []coordinator.StatusReport { return nil },
		Close:         func() error { return nil },
	}
}

func createJournal(t *testing.T, ctx context.Context, kubeconfig, namespace string) string {
	t.Helper()
	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	require.NoError(t, err)
	client, err := dynamic.NewForConfig(config)
	require.NoError(t, err)
	maps := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace(namespace)
	obj := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"generateName": "couch-journal-test-"},
		},
	}
	obj, err = maps.Create(ctx, obj, metav1.CreateOptions{})
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		err := maps.Delete(cleanupCtx, obj.GetName(), metav1.DeleteOptions{})
		if !apierrors.IsNotFound(err) {
			require.NoError(t, err)
		}
	})
	return obj.GetName()
}
