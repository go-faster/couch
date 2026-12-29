package jobs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-faster/sdk/gold"
	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/coordinator"
)

func TestMain(m *testing.M) {
	gold.Init()
	os.Exit(m.Run())
}

func TestJobsRunInOrder(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		unblock := make(chan struct{})
		var started, released []string
		service := New(time.Minute, func(ctx context.Context, req Preparation) (*Delivery, error) {
			if req.Image == "broken" {
				req.RecordOriginBytes(32)
				return nil, errors.New("source image missing")
			}
			return &Delivery{
				Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = w.Write([]byte(r.URL.Path))
				}),
				Run: func() error {
					started = append(started, req.Image)
					if req.Image == "first" {
						select {
						case <-unblock:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					return nil
				},
				Reports: func() []coordinator.StatusReport { return nil },
				Close: func() error {
					released = append(released, req.Image)
					return nil
				},
			}, nil
		})
		handler := service.Handler()
		first := submitTestJob(t, handler, "first")
		broken := submitTestJob(t, handler, "broken")
		last := submitTestJob(t, handler, "last")

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- service.Run(ctx) }()
		synctest.Wait()
		require.Equal(t, Running, getTestJob(t, handler, first).Phase)
		require.Equal(t, Queued, getTestJob(t, handler, last).Phase)

		proxy := httptest.NewRecorder()
		path := jobsPath + "/" + first + deliveryPath + "/v1/image"
		handler.ServeHTTP(proxy, httptest.NewRequest(http.MethodGet, path, http.NoBody))
		require.Equal(t, http.StatusOK, proxy.Code)
		require.Equal(t, "/v1/image", proxy.Body.String())

		close(unblock)
		synctest.Wait()
		require.Equal(t, []string{"first", "last"}, started)
		require.Equal(t, started, released)
		require.Equal(t, Complete, getTestJob(t, handler, first).Phase)
		failure := getTestJob(t, handler, broken)
		require.Equal(t, Failed, failure.Phase)
		require.Equal(t, "source image missing", failure.Error)
		require.Len(t, failure.Attempts, 1)
		require.NotEmpty(t, failure.Attempts[0].ID)
		require.Equal(t, Failed, failure.Attempts[0].Phase)
		require.EqualValues(t, 32, failure.Attempts[0].OriginBytes)
		require.Equal(t, Complete, getTestJob(t, handler, last).Phase)

		proxy = httptest.NewRecorder()
		handler.ServeHTTP(proxy, httptest.NewRequest(http.MethodGet, path, http.NoBody))
		require.Equal(t, http.StatusGone, proxy.Code)
		cancel()
		require.NoError(t, <-done)
	})
}

func TestStatusGolden(t *testing.T) {
	t.Parallel()

	const id = "test-job"
	service := New(time.Minute, nil)
	service.jobs[id] = &job{status: Status{
		ID:    id,
		Phase: Complete,
		Request: Request{
			Image:    "example.test/demo:local",
			Platform: "linux/amd64",
			Agents:   []string{"alice", "bob"},
		},
		Transfers: []coordinator.StatusReport{{
			TransferID: strings.Repeat("a", 32),
			Group:      netip.MustParseAddrPort("239.255.42.99:5000"),
			Phase:      coordinator.Finished,
			ProbesSent: 1,
			Agents: []coordinator.AgentStatus{
				{ID: "alice", Prepared: true, ProbeReceived: true, Result: coordinator.Complete},
				{ID: "bob", Prepared: true, Result: coordinator.Complete},
			},
		}},
	}}
	rec := httptest.NewRecorder()
	service.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, jobsPath+"/"+id, http.NoBody))
	require.Equal(t, http.StatusOK, rec.Code)
	var formatted bytes.Buffer
	require.NoError(t, json.Indent(&formatted, rec.Body.Bytes(), "", "  "))
	gold.Str(t, formatted.String(), "status.json")
}

func submitTestJob(t *testing.T, handler http.Handler, image string) string {
	t.Helper()
	rec := httptest.NewRecorder()
	data := strings.Replace(requestJSON, "example.test/demo:local", image, 1)
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, jobsPath, strings.NewReader(data)))
	require.Equal(t, http.StatusAccepted, rec.Code, rec.Body.String())
	var response submittedJob
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &response))
	require.Equal(t, jobsPath+"/"+response.ID, rec.Header().Get("Location"))
	return response.ID
}

func getTestJob(t *testing.T, handler http.Handler, id string) Status {
	t.Helper()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, jobsPath+"/"+id, http.NoBody))
	require.Equal(t, http.StatusOK, rec.Code)
	var status Status
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &status))
	return status
}
