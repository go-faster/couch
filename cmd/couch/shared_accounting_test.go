package main

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace"

	"github.com/go-faster/couch/internal/containerdstore"
	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/internal/telemetry"
)

func TestSharedAccountingPressure(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		reader := metric.NewManualReader()
		ctx, err := telemetry.With(t.Context(), metric.NewMeterProvider(metric.WithReader(reader)), trace.NewTracerProvider())
		require.NoError(t, err)
		a := newSharedAccounting(ctx)
		x := ocispec.Descriptor{Digest: digest.FromString("private"), Size: 100}
		y := ocispec.Descriptor{Digest: digest.FromString("other"), Size: 40}
		a.admit(&sharedImage{job: jobs.Submission{QueueAge: time.Second}, blobs: []ocispec.Descriptor{x, x, y}})
		a.admit(&sharedImage{job: jobs.Submission{QueueAge: 2 * time.Second}, blobs: []ocispec.Descriptor{x}})
		a.queue(2)
		queued := time.Now()
		time.Sleep(time.Second)
		done := make(chan error, 2)
		unblock := make(chan struct{})
		go func() {
			done <- a.acquire(x, queued, func() error {
				<-unblock
				return nil
			})
		}()
		go func() {
			done <- a.acquire(y, queued, func() error {
				<-unblock
				return errors.New("failed")
			})
		}()
		synctest.Wait()
		gauges := func() map[string]int64 {
			var data metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(ctx, &data))
			out := make(map[string]int64)
			for _, scope := range data.ScopeMetrics {
				for _, m := range scope.Metrics {
					gauge, ok := m.Data.(metricdata.Gauge[int64])
					if !ok {
						continue
					}
					for _, point := range gauge.DataPoints {
						name := m.Name
						for _, attr := range point.Attributes.ToSlice() {
							name += "/" + attr.Value.AsString()
						}
						out[name] = point.Value
					}
				}
			}
			return out
		}
		require.EqualValues(t, 2, gauges()["couch_acquisition_slots/reserved"])
		require.EqualValues(t, 0, gauges()["couch_staging_queue_depth"])
		a.recordGET(containerdstore.RegistryGET{Digest: x.Digest, Bytes: 5})
		a.recordGET(containerdstore.RegistryGET{Digest: x.Digest, Bytes: 100})
		time.Sleep(3 * time.Second)
		close(unblock)
		require.Error(t, errors.Join(<-done, <-done))
		blob := a.blob(x.Digest)
		require.Equal(t, time.Second, blob.Wait)
		require.Equal(t, 3*time.Second, blob.Fetch)
		require.Equal(t, 2, blob.Subscribers)
		require.EqualValues(t, 100, blob.RetryBytes)
		require.True(t, blob.Staged)
		require.False(t, a.blob(y.Digest).Staged)
		require.EqualValues(t, 100, gauges()["couch_staging_bytes"])
		require.Equal(t, jobs.SharedReport{
			Jobs: 2, RequestedBytes: 240, UniqueBytes: 140, CoalescedBytes: 100,
			RegistryGETs: 2, OriginBytes: 105, RetryGETs: 1, RetryBytes: 100,
			QueueAge: 2 * time.Second, StagedBytes: 100, PeakSlots: 2, SlotCapacity: 2,
		}, a.snapshot(nil))
		a.release()
		require.Zero(t, gauges()["couch_staging_bytes"])
		require.Zero(t, gauges()["couch_acquisition_slots/reserved"])
	})
}
