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

func observeAttempt(ctx context.Context, report AttemptReport, shared bool) {
	signals := telemetry.From(ctx)
	if signals == nil {
		return
	}
	outcome := attribute.String("outcome", string(report.Phase))
	signals.Jobs.Add(ctx, 1, metric.WithAttributes(outcome))
	if !shared {
		observeBytes(ctx, signals, report)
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

func observeBytes(ctx context.Context, signals *telemetry.Signals, report AttemptReport) {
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
}

func observeShared(ctx context.Context, work SharedReport) {
	signals := telemetry.From(ctx)
	if signals == nil {
		return
	}
	observeBytes(ctx, signals, AttemptReport{
		OriginBytes: work.OriginBytes, DataBytes: work.DataBytes,
		ParityBytes: work.ParityBytes, FallbackBytes: work.FallbackBytes,
	})
	for _, item := range []struct {
		name string
		size uint64
	}{
		{"requested", work.RequestedBytes}, {"unique", work.UniqueBytes},
		{"coalesced", work.CoalescedBytes}, {"retry", work.RetryBytes},
	} {
		signals.SharedBytes.Add(ctx, int64(item.size), metric.WithAttributes(attribute.String("kind", item.name)))
	}
	signals.RegistryGets.Add(ctx, int64(work.RegistryGETs-work.RetryGETs), metric.WithAttributes(attribute.String("kind", "initial")))
	signals.RegistryGets.Add(ctx, int64(work.RetryGETs), metric.WithAttributes(attribute.String("kind", "retry")))
	signals.LogicalCasts.Add(ctx, int64(work.Casts))
	signals.AcquisitionPeak.Record(ctx, int64(work.PeakSlots))
}
