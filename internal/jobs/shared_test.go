package jobs

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSharedJobs(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var waves [][]string
		unblock := make(chan struct{})
		s := NewShared(time.Minute, time.Second, func(ctx context.Context, requests []Submission) (*BatchDelivery, error) {
			b := &BatchDelivery{Jobs: make(map[string]*Delivery), Close: func() error { return nil }}
			var images []string
			for _, req := range requests {
				images = append(images, req.Request.Image)
				d := plannedDelivery("one", nil)
				d.Outcome = func() error {
					if req.Request.Image == "broken" {
						return errors.New("registration failed")
					}
					return req.Context.Err()
				}
				b.Jobs[req.ID] = d
			}
			b.Run = func() error {
				waves = append(waves, images)
				if len(waves) == 1 {
					select {
					case <-unblock:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			}
			return b, nil
		})
		handler := s.Handler()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		first := submitTestJob(t, handler, "first")
		broken := submitTestJob(t, handler, "broken")
		canceled := submitTestJob(t, handler, "canceled")
		drop := func(id string) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, jobsPath+"/"+id, http.NoBody))
			require.Equal(t, http.StatusNoContent, rec.Code)
		}
		drop(canceled)
		time.Sleep(time.Second)
		synctest.Wait()
		require.Equal(t, [][]string{{"first", "broken"}}, waves)
		require.Equal(t, Running, getTestJob(t, handler, first).Phase)
		late := submitTestJob(t, handler, "late")
		require.Equal(t, Queued, getTestJob(t, handler, late).Phase)
		close(unblock)
		synctest.Wait()
		require.Equal(t, Complete, getTestJob(t, handler, first).Phase)
		require.Equal(t, Failed, getTestJob(t, handler, broken).Phase)
		require.Equal(t, Canceled, getTestJob(t, handler, canceled).Phase)
		time.Sleep(time.Second)
		synctest.Wait()
		require.Equal(t, [][]string{{"first", "broken"}, {"late"}}, waves)
		require.Equal(t, Complete, getTestJob(t, handler, late).Phase)
		cancel()
		require.NoError(t, <-done)
	})
}
