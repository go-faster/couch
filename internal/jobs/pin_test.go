package jobs

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRecoverRegistryPreparation(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const pinned = "test.local/image@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		record := queuedRecord()
		record.Key = "original"
		record.Status.Request.Registry = true
		journal := &testJournal{state: Checkpoint{Jobs: []Record{record}}}
		ctx, cancel := context.WithCancel(t.Context())
		s, err := NewDurable(ctx, time.Minute, func(ctx context.Context, req Request) (*Delivery, error) {
			require.Equal(t, record.Status.Request, req)
			require.NoError(t, PinRegistryImage(ctx, pinned))
			cancel()
			return nil, ctx.Err()
		}, journal)
		require.NoError(t, err)
		require.NoError(t, s.Run(ctx))
		saved := journal.state.Jobs[0]
		require.Equal(t, Preparing, saved.Status.Phase)
		require.Equal(t, pinned, saved.Status.ResolvedImage)
		require.Equal(t, record.Status.Request, saved.Status.Request)
		require.Nil(t, saved.Attempt)

		ctx, cancel = context.WithCancel(t.Context())
		defer cancel()
		s, err = NewDurable(ctx, time.Minute, func(ctx context.Context, req Request) (*Delivery, error) {
			require.Equal(t, pinned, req.Image)
			require.NoError(t, PinRegistryImage(ctx, pinned))
			require.ErrorContains(t, PinRegistryImage(ctx, "changed"), "changed")
			d := plannedDelivery("retry", func() error { return nil })
			d.ResolvedImage = pinned
			return d, nil
		}, journal)
		require.NoError(t, err)
		id, err := s.enqueue(ctx, record.Status.Request, record.Key)
		require.NoError(t, err)
		require.Equal(t, record.Status.ID, id)
		require.NoError(t, s.execute(ctx, <-s.queue))
		status := getTestJob(t, s.Handler(), id)
		require.Equal(t, Complete, status.Phase)
		require.Equal(t, pinned, status.ResolvedImage)
		require.Equal(t, record.Status.Request, status.Request)
		require.Len(t, status.Attempts, 2)
		require.Equal(t, Interrupted, status.Attempts[0].Phase)
		require.Equal(t, Complete, status.Attempts[1].Phase)
	})
}

func TestRegistryPinWriteFailure(t *testing.T) {
	t.Parallel()

	record := queuedRecord()
	record.Status.Request.Registry = true
	journal := &testJournal{state: Checkpoint{Jobs: []Record{record}}}
	s, err := NewDurable(t.Context(), time.Minute, func(ctx context.Context, _ Request) (*Delivery, error) {
		journal.saveErr = errors.New("journal unavailable")
		return nil, PinRegistryImage(ctx, "pinned")
	}, journal)
	require.NoError(t, err)
	require.ErrorIs(t, s.Run(t.Context()), journal.saveErr)
	require.Equal(t, Preparing, journal.state.Jobs[0].Status.Phase)
	require.Empty(t, journal.state.Jobs[0].Status.ResolvedImage)
}
