package jobs

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/coordinator"
)

func TestJournalFailurePreventsDispatch(t *testing.T) {
	t.Parallel()

	journal := &testJournal{state: Checkpoint{Jobs: []Record{queuedRecord()}}}
	var dispatched, closed bool
	service, err := NewDurable(t.Context(), time.Minute, func(context.Context, Preparation) (*Delivery, error) {
		journal.saveErr = errors.New("Kubernetes API unavailable")
		delivery := plannedDelivery("new", func() error {
			dispatched = true
			return nil
		})
		delivery.Close = func() error {
			closed = true
			return nil
		}
		return delivery, nil
	}, journal)
	require.NoError(t, err)
	require.ErrorIs(t, service.Run(t.Context()), journal.saveErr)
	require.True(t, closed)
	require.False(t, dispatched)
	state, err := journal.Load(t.Context())
	require.NoError(t, err)
	require.Equal(t, Preparing, state.Jobs[0].Status.Phase)
}

func TestJournalWaitsForReservationExpiry(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		record := queuedRecord()
		record.Status.Phase = Running
		record.Runs = 1
		record.Attempt = &Assignment{
			ID: "previous", RateMiB: 10, ExpiresAt: time.Now().Add(time.Minute),
			Blobs: plannedDelivery("old", nil).Blobs,
		}
		record.Status.Attempts = []AttemptReport{{ID: "previous", Phase: Running, OriginBytes: 27}}
		journal := &testJournal{state: Checkpoint{Jobs: []Record{record}}}
		started := make(chan time.Time, 1)
		service, err := NewDurable(t.Context(), time.Minute, func(context.Context, Preparation) (*Delivery, error) {
			return plannedDelivery("new", func() error {
				started <- time.Now()
				return nil
			}), nil
		}, journal)
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- service.Run(ctx) }()
		time.Sleep(time.Minute - time.Nanosecond)
		synctest.Wait()
		require.Empty(t, started)
		time.Sleep(time.Nanosecond)
		require.Equal(t, record.Attempt.ExpiresAt, <-started)
		synctest.Wait()
		state, err := journal.Load(t.Context())
		require.NoError(t, err)
		require.Equal(t, Complete, state.Jobs[0].Status.Phase)
		require.Equal(t, 2, state.Jobs[0].Runs)
		require.Len(t, state.Jobs[0].Status.Attempts, 2)
		require.Equal(t, AttemptReport{ID: "previous", Phase: Interrupted, OriginBytes: 27}, state.Jobs[0].Status.Attempts[0])
		require.Equal(t, Complete, state.Jobs[0].Status.Attempts[1].Phase)
		cancel()
		require.NoError(t, <-done)
	})
}

func TestJournalRejectsChangedContentOnRecovery(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		record := queuedRecord()
		record.Status.Phase = Running
		record.Runs = 1
		record.Attempt = &Assignment{
			ID: "previous", RateMiB: 10, ExpiresAt: time.Now().Add(-time.Second),
			Blobs: []Blob{{Digest: "sha256:different", Size: 10}},
		}
		journal := &testJournal{state: Checkpoint{Jobs: []Record{record}}}
		cast := make(chan struct{}, 1)
		service, err := NewDurable(t.Context(), time.Minute, func(context.Context, Preparation) (*Delivery, error) {
			return plannedDelivery("new", func() error {
				cast <- struct{}{}
				return nil
			}), nil
		}, journal)
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- service.Run(ctx) }()
		synctest.Wait()
		state, err := journal.Load(t.Context())
		require.NoError(t, err)
		require.Equal(t, Failed, state.Jobs[0].Status.Phase)
		require.Contains(t, state.Jobs[0].Status.Error, "image content changed")
		require.Empty(t, cast)
		cancel()
		require.NoError(t, <-done)
	})
}

func queuedRecord() Record {
	return Record{Status: Status{
		ID: "example", Phase: Queued,
		Request: Request{Image: "test.local/image:latest", Platform: "linux/amd64", Agents: []string{"node-a"}},
	}}
}

func plannedDelivery(transferID string, run func() error) *Delivery {
	return &Delivery{
		ResolvedImage: "test.local/image:latest",
		Blobs:         []Blob{{Digest: "sha256:example", Size: 10, Group: "239.255.42.99:5000", TransferID: transferID}},
		RateMiB:       10,
		Handler:       http.NotFoundHandler(),
		Run:           run,
		Reports:       func() []coordinator.StatusReport { return nil },
		Close:         func() error { return nil },
	}
}

type testJournal struct {
	mu      sync.Mutex
	state   Checkpoint
	saveErr error
}

func (j *testJournal) Load(ctx context.Context) (Checkpoint, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	state := j.state
	state.Jobs = slices.Clone(state.Jobs)
	return state, ctx.Err()
}

func (j *testJournal) Save(ctx context.Context, state Checkpoint) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := errors.Join(ctx.Err(), j.saveErr); err != nil {
		return err
	}
	j.state = state
	return nil
}
