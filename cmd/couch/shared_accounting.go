package main

import (
	"context"
	"sync"
	"time"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/go-faster/couch/internal/containerdstore"
	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/internal/telemetry"
)

const acquisitionSlots = 2

// sharedAccounting owns one wave's physical counters. The only per-digest
// lookup exposed outside this type is for a job's own transfer projection.
type sharedAccounting struct {
	ctx      context.Context
	mu       sync.Mutex
	blobs    map[digest.Digest]coordinator.BlobWork
	total    jobs.SharedReport
	queued   int
	reserved int
}

func newSharedAccounting(ctx context.Context) *sharedAccounting {
	return &sharedAccounting{
		ctx: ctx, blobs: make(map[digest.Digest]coordinator.BlobWork),
		total: jobs.SharedReport{SlotCapacity: acquisitionSlots},
	}
}

func (a *sharedAccounting) recordGET(read containerdstore.RegistryGET) {
	a.mu.Lock()
	defer a.mu.Unlock()
	blob := a.blobs[read.Digest]
	if blob.RegistryGETs > 0 && read.Digest != "" {
		blob.RetryGETs++
		blob.RetryBytes += read.Bytes
		a.total.RetryGETs++
		a.total.RetryBytes += read.Bytes
	}
	blob.RegistryGETs++
	blob.OriginBytes += read.Bytes
	a.blobs[read.Digest] = blob
	a.total.RegistryGETs++
	a.total.OriginBytes += read.Bytes
}

func (a *sharedAccounting) admit(image *sharedImage) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.total.Jobs++
	a.total.QueueAge = max(a.total.QueueAge, image.job.QueueAge)
	seen := make(map[digest.Digest]bool)
	for _, desc := range image.blobs {
		if seen[desc.Digest] {
			continue
		}
		seen[desc.Digest] = true
		blob := a.blobs[desc.Digest]
		blob.Size = uint64(desc.Size)
		a.total.RequestedBytes += blob.Size
		if blob.Subscribers == 0 {
			a.total.UniqueBytes += blob.Size
		} else {
			a.total.CoalescedBytes += blob.Size
		}
		blob.Subscribers++
		a.blobs[desc.Digest] = blob
	}
	if signals := telemetry.From(a.ctx); signals != nil {
		signals.QueueAge.Record(a.ctx, image.job.QueueAge.Seconds())
	}
}

func (a *sharedAccounting) queue(count int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.queued = count
	if signals := telemetry.From(a.ctx); signals != nil {
		for _, blob := range a.blobs {
			if blob.Subscribers > 0 {
				signals.BlobSubscribers.Record(a.ctx, int64(blob.Subscribers))
			}
		}
	}
	a.pressure()
}

func (a *sharedAccounting) acquire(desc ocispec.Descriptor, queued time.Time, fetch func() error) error {
	started := time.Now()
	a.mu.Lock()
	a.queued--
	a.reserved++
	a.total.PeakSlots = max(a.total.PeakSlots, a.reserved)
	a.pressure()
	a.mu.Unlock()
	err := fetch()
	a.mu.Lock()
	defer a.mu.Unlock()
	a.reserved--
	blob := a.blobs[desc.Digest]
	blob.Wait = started.Sub(queued)
	blob.Fetch = time.Since(started)
	blob.Staged = err == nil
	if blob.Staged {
		a.total.StagedBytes += blob.Size
	}
	a.blobs[desc.Digest] = blob
	a.pressure()
	if signals := telemetry.From(a.ctx); signals != nil {
		signals.AcquisitionDuration.Record(a.ctx, blob.Wait.Seconds(), metric.WithAttributes(attribute.String("phase", "wait")))
		signals.AcquisitionDuration.Record(a.ctx, blob.Fetch.Seconds(), metric.WithAttributes(attribute.String("phase", "fetch")))
	}
	return err
}

// pressure runs under mu so concurrent acquisition completions cannot
// publish an older occupancy after a newer one.
func (a *sharedAccounting) pressure() {
	if signals := telemetry.From(a.ctx); signals != nil {
		signals.StagingQueueDepth.Record(a.ctx, int64(a.queued))
		signals.StagingBytes.Record(a.ctx, int64(a.total.StagedBytes))
		signals.AcquisitionSlots.Record(a.ctx, int64(a.reserved), metric.WithAttributes(attribute.String("state", "reserved")))
		signals.AcquisitionSlots.Record(a.ctx, acquisitionSlots, metric.WithAttributes(attribute.String("state", "capacity")))
	}
}

func (a *sharedAccounting) release() {
	if signals := telemetry.From(a.ctx); signals != nil {
		signals.StagingBytes.Record(a.ctx, 0)
		signals.StagingQueueDepth.Record(a.ctx, 0)
		signals.AcquisitionSlots.Record(a.ctx, 0, metric.WithAttributes(attribute.String("state", "reserved")))
	}
}

func (a *sharedAccounting) blob(key digest.Digest) *coordinator.BlobWork {
	a.mu.Lock()
	defer a.mu.Unlock()
	blob := a.blobs[key]
	return &blob
}

func (a *sharedAccounting) snapshot(reports []coordinator.StatusReport) jobs.SharedReport {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := a.total
	for _, report := range reports {
		if report.MulticastBytes > 0 {
			out.Casts++
		}
		out.DataBytes += report.DataBytes
		out.ParityBytes += report.ParityBytes
		out.FallbackBytes += report.FallbackBytes
	}
	return out
}
