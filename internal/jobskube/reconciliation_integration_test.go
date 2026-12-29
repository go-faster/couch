//go:build integration

package jobskube_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/internal/jobskube"
)

func testJournal(t *testing.T) (journal *jobskube.Journal, name string) {
	t.Helper()
	config := os.Getenv("COUCH_TEST_KUBECONFIG")
	if config == "" {
		t.Skip("set COUCH_TEST_KUBECONFIG to a disposable Kubernetes test cluster")
	}
	name = createJournal(t, t.Context(), config, "default")
	j, err := jobskube.Open(config, "default", name)
	require.NoError(t, err)
	return j, name
}

func testRequest() jobs.Request {
	return jobs.Request{Image: "repo.example/image:latest", Platform: "linux/amd64", Agents: []string{"node-a"}}
}

// Lose the HTTP response after the real API server commits the job.
func TestKubernetesLostAdmission(t *testing.T) {
	j, _ := testJournal(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	s, err := jobs.NewDurable(ctx, time.Minute, nil, j)
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, r)
		if rec.Code != http.StatusAccepted {
			w.WriteHeader(rec.Code)
			return
		}
		panic(http.ErrAbortHandler)
	}))
	defer server.Close()
	client := jobs.Client{HTTP: server.Client()}
	_, err = client.SubmitWithKey(ctx, server.URL, testRequest(), "lost-response")
	require.Error(t, err)
	state, err := j.Load(ctx)
	require.NoError(t, err)
	require.Len(t, state.Jobs, 1)

	runs := 0
	recovered, err := jobs.NewDurable(ctx, time.Minute, func(context.Context, jobs.Preparation) (*jobs.Delivery, error) {
		return preparedDelivery("pinned", jobs.Blob{Digest: "sha256:example", Size: 1}, func() error {
			runs++
			return nil
		}), nil
	}, j)
	require.NoError(t, err)
	retry := httptest.NewServer(recovered.Handler())
	defer retry.Close()
	url, err := client.SubmitWithKey(ctx, retry.URL, testRequest(), "lost-response")
	require.NoError(t, err)
	require.Equal(t, retry.URL+"/v1/jobs/"+state.Jobs[0].Status.ID, url)
	done := make(chan error, 1)
	go func() { done <- recovered.Run(ctx) }()
	require.Eventually(t, func() bool {
		state, err := j.Load(ctx)
		return err == nil && len(state.Jobs) == 1 && state.Jobs[0].Status.Phase == jobs.Complete
	}, 10*time.Second, 100*time.Millisecond)
	cancel()
	require.NoError(t, <-done)
	require.Equal(t, 1, runs)
}

type completionBarrier struct {
	jobs.Journal
}

func (j completionBarrier) Save(ctx context.Context, state jobs.Checkpoint) error {
	if err := j.Journal.Save(ctx, state); err != nil {
		return err
	}
	if state.Jobs[0].Status.Phase == jobs.Complete {
		crashPoint()
	}
	return nil
}

func crashPoint() {
	fmt.Println("ready-to-kill")
	select {}
}

// TestJournalWorker runs the normal queue and journal in a separate process.
func TestJournalWorker(t *testing.T) {
	stage := os.Getenv("COUCH_TEST_CRASH_STAGE")
	if stage == "" {
		t.Skip("subprocess for TestKubernetesWorkerTermination")
	}
	j, err := jobskube.Open(os.Getenv("COUCH_TEST_KUBECONFIG"), "default", os.Getenv("COUCH_TEST_CRASH_JOURNAL"))
	require.NoError(t, err)
	var journal jobs.Journal = j
	if stage == "completion" {
		journal = completionBarrier{Journal: j}
	}
	s, err := jobs.NewDurable(t.Context(), time.Minute, func(context.Context, jobs.Preparation) (*jobs.Delivery, error) {
		if stage == "prepare" {
			crashPoint()
		}
		return preparedDelivery("pinned", jobs.Blob{Digest: "sha256:example", Size: 1}, func() error {
			if stage == "cast" {
				crashPoint()
			}
			return nil
		}), nil
	}, journal)
	require.NoError(t, err)
	server := httptest.NewServer(s.Handler())
	defer server.Close()
	_, err = (jobs.Client{HTTP: server.Client()}).SubmitWithKey(t.Context(), server.URL, testRequest(), "crash")
	require.NoError(t, err)
	require.NoError(t, s.Run(t.Context()))
}

func TestKubernetesWorkerTermination(t *testing.T) {
	for _, tc := range []struct {
		stage string
		phase jobs.Phase
	}{
		{"prepare", jobs.Preparing},
		{"cast", jobs.Running},
		{"completion", jobs.Complete},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			j, name := testJournal(t)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestJournalWorker$")
			cmd.Env = append(os.Environ(), "COUCH_TEST_CRASH_STAGE="+tc.stage, "COUCH_TEST_CRASH_JOURNAL="+name)
			output, err := cmd.StdoutPipe()
			require.NoError(t, err)
			require.NoError(t, cmd.Start())
			scanner := bufio.NewScanner(output)
			ready := scanner.Scan() && scanner.Text() == "ready-to-kill"
			killErr := cmd.Process.Kill()
			waitErr := cmd.Wait()
			require.True(t, ready, scanner.Text())
			require.NoError(t, killErr)
			var exit *exec.ExitError
			require.True(t, errors.As(waitErr, &exit))
			state, err := j.Load(ctx)
			require.NoError(t, err)
			require.Len(t, state.Jobs, 1)
			require.Equal(t, tc.phase, state.Jobs[0].Status.Phase)
			require.Equal(t, 1, state.Jobs[0].Runs)
			if tc.phase == jobs.Running {
				require.NotNil(t, state.Jobs[0].Attempt)
				require.True(t, time.Now().Before(state.Jobs[0].Attempt.ExpiresAt))
			}
			recovered, err := jobs.NewDurable(ctx, time.Minute, nil, j)
			require.NoError(t, err)
			server := httptest.NewServer(recovered.Handler())
			defer server.Close()
			url, err := (jobs.Client{HTTP: server.Client()}).SubmitWithKey(ctx, server.URL, testRequest(), "crash")
			require.NoError(t, err)
			require.Equal(t, server.URL+"/v1/jobs/"+state.Jobs[0].Status.ID, url)
		})
	}
}
