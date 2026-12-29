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
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/telemetry"
)

func TestJobTelemetry(t *testing.T) {
	t.Parallel()

	synctest.Test(t, testJobTelemetry)
}

func testJobTelemetry(t *testing.T) {
	reader := metric.NewManualReader()
	meters := metric.NewMeterProvider(metric.WithReader(reader))
	spans := tracetest.NewSpanRecorder()
	tracers := trace.NewTracerProvider(trace.WithSpanProcessor(spans))
	ctx, err := telemetry.With(t.Context(), meters, tracers)
	require.NoError(t, err)
	service := New(time.Minute, func(_ context.Context, req Preparation) (*Delivery, error) {
		req.RecordOriginBytes(32)
		// Advance the virtual clock so the failed preparation has a measurable duration.
		time.Sleep(time.Millisecond)
		return nil, errors.New("private registry detail")
	})
	id, err := service.enqueue(ctx, Request{Image: "private.example/image", Agents: []string{"private-agent"}}, "")
	require.NoError(t, err)
	signals := telemetry.From(ctx)
	reg, err := signals.ObserveQueue(func() int { return len(service.queue) })
	require.NoError(t, err)
	defer func() { require.NoError(t, reg.Unregister()) }()
	collect := func() map[string]metricdata.Metrics {
		var data metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(ctx, &data))
		result := make(map[string]metricdata.Metrics)
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				result[m.Name] = m
			}
		}
		return result
	}
	require.EqualValues(t, 1, collect()["couch_queue_depth"].Data.(metricdata.Gauge[int64]).DataPoints[0].Value)
	require.NoError(t, service.execute(ctx, <-service.queue))
	handler := signals.HTTP(service.Handler())
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, jobsPath+"/"+id, http.NoBody))
	data := collect()
	require.EqualValues(t, 0, data["couch_queue_depth"].Data.(metricdata.Gauge[int64]).DataPoints[0].Value)
	require.EqualValues(t, 1, data["couch_jobs"].Data.(metricdata.Sum[int64]).DataPoints[0].Value)
	require.EqualValues(t, 32, data["couch_delivery_bytes"].Data.(metricdata.Sum[int64]).DataPoints[0].Value)
	require.Contains(t, data, "couch_phase_duration")
	httpPoints := data["couch_http_duration"].Data.(metricdata.Histogram[float64]).DataPoints
	require.Len(t, httpPoints, 1)
	require.Contains(t, httpPoints[0].Attributes.ToSlice(), attribute.String("route", "GET /v1/jobs/{id}"))
	require.Len(t, spans.Ended(), 1)
	require.Equal(t, "couch.job", spans.Ended()[0].Name())
	require.Equal(t, "delivery failed", spans.Ended()[0].Status().Description)
}

func TestSharedPhysicalCounters(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		reader := metric.NewManualReader()
		meters := metric.NewMeterProvider(metric.WithReader(reader))
		ctx, err := telemetry.With(t.Context(), meters, trace.NewTracerProvider())
		require.NoError(t, err)
		shared := SharedReport{
			Jobs: 3, RequestedBytes: 300, UniqueBytes: 100, CoalescedBytes: 200,
			RegistryGETs: 2, OriginBytes: 110, RetryGETs: 1, RetryBytes: 100,
			Casts: 1, DataBytes: 120, ParityBytes: 10, FallbackBytes: 20,
			SlotCapacity: 2, PeakSlots: 1,
		}
		s := NewShared(time.Minute, time.Second, func(_ context.Context, requests []Submission) (*BatchDelivery, error) {
			batch := &BatchDelivery{
				Jobs: make(map[string]*Delivery), Run: func() error { return nil }, Close: func() error { return nil },
				Work: func() SharedReport { return shared },
			}
			for _, req := range requests {
				d := plannedDelivery("one", nil)
				d.Outcome = func() error { return nil }
				d.Shared = batch.Work
				d.Reports = func() []coordinator.StatusReport {
					return []coordinator.StatusReport{{
						TransferID: "private-identifier", DataBytes: 120, ParityBytes: 10, FallbackBytes: 20,
					}}
				}
				batch.Jobs[req.ID] = d
			}
			return batch, nil
		})
		var ids []string
		for _, name := range []string{"first", "second", "third"} {
			ids = append(ids, submitTestJob(t, s.Handler(), name))
		}
		s.runShared(ctx, <-s.queue)
		for _, id := range ids {
			status := getTestJob(t, s.Handler(), id)
			require.Equal(t, Complete, status.Phase)
			require.Equal(t, &shared, status.Shared)
			require.EqualValues(t, 120, status.Attempts[0].DataBytes)
		}
		var data metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(ctx, &data))
		got := make(map[string]int64)
		for _, scope := range data.ScopeMetrics {
			for _, m := range scope.Metrics {
				sum, ok := m.Data.(metricdata.Sum[int64])
				if !ok {
					continue
				}
				for _, point := range sum.DataPoints {
					key := m.Name
					for _, attr := range point.Attributes.ToSlice() {
						key += "/" + attr.Value.AsString()
					}
					got[key] = point.Value
				}
			}
		}
		require.Equal(t, map[string]int64{
			"couch_jobs/complete":                   3,
			"couch_delivery_bytes/origin":           110,
			"couch_delivery_bytes/multicast_data":   120,
			"couch_delivery_bytes/multicast_parity": 10,
			"couch_delivery_bytes/http_fallback":    20,
			"couch_shared_bytes/requested":          300,
			"couch_shared_bytes/unique":             100,
			"couch_shared_bytes/coalesced":          200,
			"couch_shared_bytes/retry":              100,
			"couch_registry_gets/initial":           1,
			"couch_registry_gets/retry":             1,
			"couch_logical_casts":                   1,
		}, got)
	})
}
