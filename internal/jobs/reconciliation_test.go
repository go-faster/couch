package jobs

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSubmissionReplay(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		journal := &testJournal{}
		var runs int
		prepare := func(context.Context, Request) (*Delivery, error) {
			return plannedDelivery("one", func() error {
				runs++
				return nil
			}), nil
		}
		s, err := NewDurable(t.Context(), time.Minute, prepare, journal)
		require.NoError(t, err)
		submit := func(service *Service, key, payload string) *httptest.ResponseRecorder {
			r := httptest.NewRequest(http.MethodPost, jobsPath, strings.NewReader(payload))
			r.Header.Set("Idempotency-Key", key)
			rec := httptest.NewRecorder()
			service.Handler().ServeHTTP(rec, r)
			return rec
		}
		var wg sync.WaitGroup
		var responses [32]*httptest.ResponseRecorder
		for i := range responses {
			wg.Go(func() {
				responses[i] = submit(s, "retry", requestJSON)
			})
		}
		wg.Wait()
		for _, rec := range responses {
			require.Equal(t, http.StatusAccepted, rec.Code)
			require.Equal(t, responses[0].Body.String(), rec.Body.String())
		}
		require.Len(t, s.queue, 1)
		require.Len(t, journal.state.Jobs, 1)
		changed := strings.Replace(requestJSON, "example.test/demo:local", "new", 1)
		require.Equal(t, http.StatusConflict, submit(s, "retry", changed).Code)
		require.Equal(t, http.StatusBadRequest, submit(s, "invalid key", requestJSON).Code)
		s, err = NewDurable(t.Context(), time.Minute, prepare, journal)
		require.NoError(t, err)
		require.Equal(t, responses[0].Body.String(), submit(s, "retry", requestJSON).Body.String())
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		synctest.Wait()
		cancel()
		require.NoError(t, <-done)
		require.Equal(t, 1, runs)
		require.Equal(t, Complete, journal.state.Jobs[0].Status.Phase)
		s, err = NewDurable(t.Context(), time.Minute, prepare, journal)
		require.NoError(t, err)
		require.Equal(t, responses[0].Body.String(), submit(s, "retry", requestJSON).Body.String())
		require.Empty(t, s.queue)
	})
}

type faultJournal struct {
	testJournal
	failAt Phase
	outage bool
	failed bool
}

func (j *faultJournal) Save(ctx context.Context, state Checkpoint) error {
	if err := j.testJournal.Save(ctx, state); err != nil {
		return err
	}
	if !j.failed && state.Jobs[0].Status.Phase == j.failAt {
		j.failed = true
		return context.DeadlineExceeded
	}
	return nil
}

func (j *faultJournal) Load(ctx context.Context) (Checkpoint, error) {
	if j.failed && j.outage {
		return Checkpoint{}, errors.New("API unavailable")
	}
	return j.testJournal.Load(ctx)
}

func TestJournalAmbiguousWrites(t *testing.T) {
	t.Parallel()

	for _, phase := range []Phase{Queued, Running, Complete} {
		for _, outage := range []bool{false, true} {
			name := string(phase)
			if outage {
				name += "/unavailable"
			}
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					j := &faultJournal{failAt: phase, outage: outage}
					runs := 0
					s, err := NewDurable(t.Context(), time.Minute, func(context.Context, Request) (*Delivery, error) {
						return plannedDelivery("one", func() error {
							runs++
							return nil
						}), nil
					}, j)
					require.NoError(t, err)
					req := queuedRecord().Status.Request
					id, err := s.enqueue(t.Context(), req, "key")
					if outage && phase == Queued {
						require.ErrorIs(t, err, context.DeadlineExceeded)
						require.Empty(t, s.queue)
						j.outage = false
						id, err = s.enqueue(t.Context(), req, "key")
					}
					require.NoError(t, err)
					require.Equal(t, j.state.Jobs[0].Status.ID, id)
					ctx, cancel := context.WithCancel(t.Context())
					done := make(chan error, 1)
					go func() { done <- s.Run(ctx) }()
					// Advance past the bounded reconciliation backoff.
					time.Sleep(time.Second)
					synctest.Wait()
					cancel()
					err = <-done
					require.True(t, j.failed)
					require.Len(t, j.state.Jobs, 1)
					if outage && phase != Queued {
						require.ErrorIs(t, err, context.DeadlineExceeded)
					} else {
						require.NoError(t, err)
					}
					if outage && phase == Running {
						require.Zero(t, runs)
						require.Equal(t, Running, j.state.Jobs[0].Status.Phase)
					} else {
						require.Equal(t, 1, runs)
						require.Equal(t, Complete, j.state.Jobs[0].Status.Phase)
					}
				})
			})
		}
	}
}

func TestAttemptFencing(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		s := New(time.Minute, func(ctx context.Context, _ Request) (*Delivery, error) {
			d := plannedDelivery("one", func() error {
				<-ctx.Done()
				return ctx.Err()
			})
			d.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				require.Equal(t, "/v1/image", r.URL.Path)
				w.WriteHeader(http.StatusNoContent)
			})
			return d, nil
		})
		id := submitTestJob(t, s.Handler(), "demo")
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		synctest.Wait()
		current := s.active.attempt
		for _, tc := range []struct {
			attempt string
			want    int
		}{{"previous", http.StatusGone}, {current, http.StatusNoContent}} {
			url, err := (Offer{ID: id, Attempt: tc.attempt}).JobURL("http://localhost")
			require.NoError(t, err)
			endpoint, err := DeliveryURL(url)
			require.NoError(t, err)
			rec := httptest.NewRecorder()
			s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, endpoint+"/v1/image", http.NoBody))
			require.Equal(t, tc.want, rec.Code)
		}
		cancel()
		require.NoError(t, <-done)
	})
}

type conflictJournal struct {
	testJournal
	writes int
}

func (j *conflictJournal) Save(ctx context.Context, state Checkpoint) error {
	j.writes++
	if j.writes == 1 {
		// Another admission won the compare-and-swap.
		j.state.Jobs = append(j.state.Jobs, queuedRecord())
		return ErrConflict
	}
	return j.testJournal.Save(ctx, state)
}

func TestJournalConflictRebasesAdmission(t *testing.T) {
	t.Parallel()

	j := &conflictJournal{}
	s, err := NewDurable(t.Context(), time.Minute, nil, j)
	require.NoError(t, err)
	id, err := s.enqueue(t.Context(), queuedRecord().Status.Request, "key")
	require.NoError(t, err)
	require.Equal(t, 2, j.writes)
	require.Len(t, j.state.Jobs, 2)
	require.Equal(t, queuedRecord(), j.state.Jobs[0])
	require.Equal(t, id, j.state.Jobs[1].Status.ID)
}
