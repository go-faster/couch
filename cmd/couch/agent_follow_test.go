package main

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/jobs"
)

func TestFollowRetriesUnavailablePlan(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		offer := jobs.Offer{ID: "job", Attempt: "attempt", ExpiresAt: time.Now().Add(time.Minute)}
		var polls []string
		var gets int
		mux := http.NewServeMux()
		mux.HandleFunc("GET /v1/agents/alice/job", func(w http.ResponseWriter, r *http.Request) {
			after := r.URL.Query().Get("after")
			polls = append(polls, after)
			if after == offer.Attempt {
				cancel()
				w.WriteHeader(http.StatusNoContent)
				return
			}
			require.NoError(t, json.NewEncoder(w).Encode(offer))
		})
		mux.HandleFunc("GET /v1/jobs/job/attempts/attempt/delivery/v1/image", func(w http.ResponseWriter, _ *http.Request) {
			gets++
			if gets == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusGone)
		})
		o := agentOptions{
			httpClient:          &http.Client{Transport: agentTransport{handler: mux, id: "alice"}},
			containerdSocket:    filepath.Join(t.TempDir(), "containerd.sock"),
			containerdNamespace: "couch",
		}
		require.NoError(t, o.followJobs(ctx, "https://daemon", "alice", time.Minute))
		require.Equal(t, []string{"", "", offer.Attempt}, polls)
		require.Equal(t, 2, gets)
	})
}
