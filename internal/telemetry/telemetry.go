// Package telemetry defines Couch's process-level instrumentation.
package telemetry

import (
	"context"
	"time"

	"github.com/go-faster/sdk/autometric"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

const scope = "github.com/go-faster/couch"

type instruments struct {
	SharedBytes         metric.Int64Counter     `unit:"By" description:"Shared wave demand, unique content, coalescing savings and retry payload"`
	RegistryGets        metric.Int64Counter     `description:"Registry GET responses by initial or retry request"`
	LogicalCasts        metric.Int64Counter     `description:"Multicast blob sessions with data sent"`
	QueueAge            metric.Float64Histogram `unit:"s" boundaries:"0.001,0.01,0.05,0.1,0.25,0.5,1,2,5,10,30,60,120,300,600" description:"Time from admission to shared preparation"`
	AcquisitionDuration metric.Float64Histogram `unit:"s" boundaries:"0.001,0.01,0.05,0.1,0.25,0.5,1,2,5,10,30,60,120,300,600" description:"Acquisition queue wait and worker time"`
	BlobSubscribers     metric.Int64Histogram   `boundaries:"1,2,3,4,8,16" description:"Jobs subscribed to a shared blob"`
	StagingBytes        metric.Int64Gauge       `unit:"By" description:"Verified bytes staged for the current wave"`
	StagingQueueDepth   metric.Int64Gauge       `description:"Blob tasks waiting for an acquisition slot"`
	AcquisitionSlots    metric.Int64Gauge       `description:"Reserved slots and total acquisition capacity"`
	AcquisitionPeak     metric.Int64Histogram   `boundaries:"0,1,2" description:"Peak slots reserved per wave"`
	Jobs                metric.Int64Counter     `description:"Finished distribution jobs"`
	Recoveries          metric.Int64Counter     `description:"Interrupted assignments recovered from the journal"`
	DeliveryBytes       metric.Int64Counter     `unit:"By" description:"Bytes read or sent by the distributor"`
	PhaseDuration       metric.Float64Histogram `unit:"s" boundaries:"0.001,0.01,0.05,0.1,0.25,0.5,1,2,5,10,30,60,120,300,600" description:"Time in each delivery phase"`
	AgentJobs           metric.Int64Counter     `description:"Finished image jobs on a receiver"`
	AgentBlobs          metric.Int64Counter     `description:"Blob outcomes on a receiver"`
	AgentDuration       metric.Float64Histogram `unit:"s" boundaries:"0.01,0.05,0.1,0.25,0.5,1,2,5,10,30,60,120,300,600" description:"Time to receive and register an image"`
	HTTPDuration        metric.Float64Histogram `unit:"s" boundaries:"0.001,0.01,0.05,0.1,0.5,1,2,5,10,30,60,120" description:"Coordinator request duration"`
}

// Signals holds instruments shared by one process.
type Signals struct {
	instruments
	meter  metric.Meter
	tracer trace.Tracer
}

type key struct{}

// With installs instruments for a daemon or agent and its child operations.
func With(ctx context.Context, meters metric.MeterProvider, tracers trace.TracerProvider) (context.Context, error) {
	s := &Signals{meter: meters.Meter(scope), tracer: tracers.Tracer(scope)}
	if err := autometric.Init(s.meter, &s.instruments, autometric.InitOptions{Prefix: "couch_"}); err != nil {
		return nil, err
	}
	return context.WithValue(ctx, key{}, s), nil
}

// From returns the process instruments, if configured.
func From(ctx context.Context) *Signals {
	s, _ := ctx.Value(key{}).(*Signals)
	return s
}

// Start creates a child span using a fixed operation name.
func Start(ctx context.Context, name string) (context.Context, trace.Span) {
	if s := From(ctx); s != nil {
		return s.tracer.Start(ctx, name)
	}
	return noop.Tracer{}.Start(ctx, name)
}

// End records a bounded error status without exporting raw error text.
func End(span trace.Span, err error) {
	if err != nil {
		span.SetStatus(codes.Error, "operation failed")
	}
	span.End()
}

// ObserveQueue samples the current queue length when metrics are collected.
func (s *Signals) ObserveQueue(depth func() int) (metric.Registration, error) {
	gauge, err := s.meter.Int64ObservableGauge("couch_queue_depth", metric.WithDescription("Queued image jobs"))
	if err != nil {
		return nil, err
	}
	return s.meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		observer.ObserveInt64(gauge, int64(depth()))
		return nil
	}, gauge)
}

// AgentJob records receiver completion and error outcomes.
func (s *Signals) AgentJob(ctx context.Context, elapsed time.Duration, err error) {
	if s == nil {
		return
	}
	outcome := "complete"
	if err != nil {
		outcome = "failed"
	}
	attrs := metric.WithAttributes(attribute.String("outcome", outcome))
	s.AgentJobs.Add(ctx, 1, attrs)
	s.AgentDuration.Record(ctx, elapsed.Seconds(), attrs)
}
