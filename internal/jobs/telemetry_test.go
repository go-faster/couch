package jobs

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/go-faster/couch/internal/telemetry"
)

func TestJobTelemetry(t *testing.T) {
	t.Parallel()

	reader := metric.NewManualReader()
	meters := metric.NewMeterProvider(metric.WithReader(reader))
	spans := tracetest.NewSpanRecorder()
	tracers := trace.NewTracerProvider(trace.WithSpanProcessor(spans))
	ctx, err := telemetry.With(t.Context(), meters, tracers)
	require.NoError(t, err)
	service := New(time.Minute, func(ctx context.Context, _ Request) (*Delivery, error) {
		RecordOriginBytes(ctx, 32)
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
