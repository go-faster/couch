package jobs

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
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
		prepare := func(context.Context, Preparation) (*Delivery, error) {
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
	outage atomic.Bool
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
	if j.failed && j.outage.Load() {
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
					j := &faultJournal{failAt: phase}
					j.outage.Store(outage)
					runs := 0
					s, err := NewDurable(t.Context(), time.Minute, func(context.Context, Preparation) (*Delivery, error) {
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
						j.outage.Store(false)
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
		s := New(time.Minute, func(ctx context.Context, _ Preparation) (*Delivery, error) {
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

func TestRecoverCommittedAdmission(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"idle", "next submission"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				j := &faultJournal{failAt: Queued}
				j.outage.Store(true)
				var runs []string
				s, err := NewDurable(t.Context(), time.Minute, func(_ context.Context, req Preparation) (*Delivery, error) {
					return plannedDelivery("one", func() error {
						runs = append(runs, req.Image)
						return nil
					}), nil
				}, j)
				require.NoError(t, err)
				req := queuedRecord().Status.Request
				req.Image = "first"
				_, err = s.enqueue(t.Context(), req, "first")
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Empty(t, s.queue)
				want := []string{"first"}
				if mode == "next submission" {
					req.Image = "second"
					_, err = s.enqueue(t.Context(), req, "second")
					require.Error(t, err)
					j.outage.Store(false)
					_, err = s.enqueue(t.Context(), req, "second")
					require.NoError(t, err)
					want = append(want, "second")
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- s.Run(ctx) }()
				synctest.Wait()
				if mode == "idle" {
					require.Empty(t, runs)
					j.outage.Store(false)
					time.Sleep(2 * time.Second)
					synctest.Wait()
				}
				require.Equal(t, want, runs)
				require.Equal(t, Complete, j.state.Jobs[0].Status.Phase)
				cancel()
				require.NoError(t, <-done)
			})
		})
	}
}

type blockedAdmission struct {
	testJournal
	saving  chan struct{}
	unblock chan struct{}
}

func (j *blockedAdmission) Save(ctx context.Context, state Checkpoint) error {
	if len(state.Jobs) == 2 && state.Jobs[1].Status.Phase == Queued {
		close(j.saving)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-j.unblock:
		}
	}
	return j.testJournal.Save(ctx, state)
}

func TestAdmissionDoesNotBlockDelivery(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		j := &blockedAdmission{saving: make(chan struct{}), unblock: make(chan struct{})}
		s, err := NewDurable(t.Context(), time.Minute, func(ctx context.Context, _ Preparation) (*Delivery, error) {
			d := plannedDelivery("one", func() error {
				<-ctx.Done()
				return ctx.Err()
			})
			d.Handler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusNoContent)
			})
			return d, nil
		}, j)
		require.NoError(t, err)
		first := submitTestJob(t, s.Handler(), "first")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		synctest.Wait()
		require.Equal(t, Running, getTestJob(t, s.Handler(), first).Phase)
		submitted := make(chan error, 1)
		go func() {
			_, err := s.enqueue(ctx, queuedRecord().Status.Request, "second")
			submitted <- err
		}()
		<-j.saving
		served := make(chan int, 1)
		go func() {
			rec := httptest.NewRecorder()
			path := jobsPath + "/" + first + deliveryPath + "/v1/image"
			s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, http.NoBody))
			served <- rec.Code
		}()
		synctest.Wait()
		close(j.unblock)
		require.Len(t, served, 1)
		require.Equal(t, http.StatusNoContent, <-served)
		require.NoError(t, <-submitted)
		cancel()
		require.NoError(t, <-done)
	})
}

func TestPreparationRestartBudget(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		first, next := queuedRecord(), queuedRecord()
		next.Status.ID = "next"
		next.Status.Request.Image = "next"
		j := &testJournal{state: Checkpoint{Jobs: []Record{first, next}}}
		var prepared []string
		for i := range maxRuns + 1 {
			ctx, cancel := context.WithCancel(t.Context())
			s, err := NewDurable(ctx, time.Minute, func(_ context.Context, req Preparation) (*Delivery, error) {
				prepared = append(prepared, req.Image)
				if req.Image == "next" {
					return plannedDelivery("new", func() error { return nil }), nil
				}
				cancel()
				return nil, context.Canceled
			}, j)
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() { done <- s.Run(ctx) }()
			synctest.Wait()
			cancel()
			require.NoError(t, <-done)
			if i < maxRuns {
				require.Equal(t, Preparing, j.state.Jobs[0].Status.Phase)
				require.Equal(t, i+1, j.state.Jobs[0].Runs)
			}
		}
		require.Equal(t, []string{first.Status.Request.Image, first.Status.Request.Image, "next"}, prepared)
		require.Equal(t, Failed, j.state.Jobs[0].Status.Phase)
		require.Equal(t, Complete, j.state.Jobs[1].Status.Phase)
		require.Len(t, j.state.Jobs[0].Status.Attempts, maxRuns)
		for _, attempt := range j.state.Jobs[0].Status.Attempts {
			require.Equal(t, Interrupted, attempt.Phase)
		}
	})
}
