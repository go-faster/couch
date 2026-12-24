package jobs

import (
	"context"
	"time"

	"github.com/go-faster/sdk/zctx"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/go-faster/couch/internal/telemetry"
)

func observeAttempt(ctx context.Context, report AttemptReport) {
	signals := telemetry.From(ctx)
	if signals == nil {
		return
	}
	outcome := attribute.String("outcome", string(report.Phase))
	signals.Jobs.Add(ctx, 1, metric.WithAttributes(outcome))
	for _, path := range []struct {
		name string
		size uint64
	}{
		{"origin", report.OriginBytes},
		{"multicast_data", report.DataBytes},
		{"multicast_parity", report.ParityBytes},
		{"http_fallback", report.FallbackBytes},
	} {
		if path.size > 0 {
			signals.DeliveryBytes.Add(ctx, int64(path.size), metric.WithAttributes(attribute.String("path", path.name)))
		}
	}
	for _, phase := range []struct {
		name string
		time time.Duration
	}{
		{"total", report.Elapsed},
		{"preparation", report.Preparation},
		{"readiness", report.Timing.Readiness},
		{"multicast", report.Timing.Multicast},
		{"http_fallback", report.Timing.Fallback},
		{"completion", report.Timing.Completion},
	} {
		if phase.time > 0 {
			signals.PhaseDuration.Record(ctx, phase.time.Seconds(), metric.WithAttributes(attribute.String("phase", phase.name), outcome))
		}
	}
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(outcome)
	if report.Phase == Failed {
		span.SetStatus(codes.Error, "delivery failed")
	}
	zctx.From(ctx).Info("Image job finished",
		zap.String("outcome", string(report.Phase)),
		zap.Duration("elapsed", report.Elapsed),
		zap.Duration("readiness", report.Timing.Readiness),
		zap.Uint64("multicast_bytes", report.DataBytes+report.ParityBytes),
		zap.Uint64("fallback_bytes", report.FallbackBytes))
}
