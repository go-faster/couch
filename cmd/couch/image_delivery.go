package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"

	"github.com/containerd/platforms"
	"github.com/go-faster/sdk/zctx"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"go.uber.org/zap"
	"golang.org/x/time/rate"

	"github.com/go-faster/couch/internal/containerdstore"
	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/imageplan"
	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/internal/protocol"
	"github.com/go-faster/couch/internal/repairhttp"
	"github.com/go-faster/couch/internal/telemetry"
)

type imageSource struct {
	fleet         *distributorFleet
	store         *containerdstore.Store
	registry      containerdstore.Registry
	group         netip.AddrPort
	profile       string
	wait          coordinator.Deadlines
	sender        senderOptions
	limitFallback bool
}

func (s imageSource) prepare(ctx context.Context, req jobs.Request) (_ *jobs.Delivery, retErr error) {
	if err := s.fleet.authorize(req.Agents, req.Registry); err != nil {
		return nil, err
	}
	platform, err := platforms.Parse(req.Platform)
	if err != nil {
		return nil, fmt.Errorf("parse image platform: %w", err)
	}
	ctx, release, err := s.store.Lease(ctx)
	if err != nil {
		return nil, err
	}
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, release())
		}
	}()

	name := req.Image
	var blobs []ocispec.Descriptor
	sourceCtx, sourceSpan := telemetry.Start(ctx, "couch.source.prepare")
	if req.Registry {
		name, blobs, err = s.store.FetchImage(sourceCtx, s.registry, req.Image, platform, func(size uint64) {
			jobs.RecordOriginBytes(ctx, size)
		})
	} else {
		blobs, err = s.store.ResolveImage(sourceCtx, name, platform)
	}
	telemetry.End(sourceSpan, err)
	if err != nil {
		return nil, err
	}
	plan, err := imageplan.New(name, s.group, s.profile, blobs)
	if err != nil {
		return nil, err
	}
	var limiter *rate.Limiter
	if s.limitFallback {
		limiter = s.sender.newLimiter()
	}
	delivery, err := newImageDelivery(plan, req.Agents, s.store, limiter, s.fleet)
	if err != nil {
		return nil, err
	}
	assignments := make([]jobs.Blob, 0, len(plan.Transfers))
	for _, transfer := range plan.Transfers {
		assignments = append(assignments, jobs.Blob{
			Digest:     fmt.Sprintf("sha256:%x", transfer.Digest),
			Size:       transfer.Size,
			Group:      transfer.Group.String(),
			TransferID: fmt.Sprintf("%x", transfer.TransferID),
		})
	}
	return &jobs.Delivery{
		ResolvedImage: name,
		Blobs:         assignments,
		RateMiB:       s.sender.rateMiB,
		Handler:       delivery.handler,
		Run:           func() error { return delivery.run(ctx, s.wait, s.sender) },
		Reports:       delivery.reports,
		ChannelReport: delivery.channel.StatusReport,
		Close:         release,
	}, nil
}

type imageDelivery struct {
	fleet   *distributorFleet
	plan    imageplan.Plan
	store   *containerdstore.Store
	handler http.Handler
	blobs   []imageSession
	limiter *rate.Limiter
	channel *coordinator.ChannelProbe
}

type imageSession struct {
	control *coordinator.Session
	start   chan struct{}
}

func newImageDelivery(plan imageplan.Plan, targets []string, store *containerdstore.Store, limiter *rate.Limiter, fleet *distributorFleet) (*imageDelivery, error) {
	var data bytes.Buffer
	if err := plan.Write(&data); err != nil {
		return nil, err
	}
	probe, err := coordinator.NewChannelProbe(plan.ProbeID, plan.Transfers[0].Group, targets, len(plan.Transfers))
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle(imageplan.ChannelPath+"/", http.StripPrefix(imageplan.ChannelPath, probe.Handler()))
	mux.HandleFunc("GET "+imageplan.Path, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(data.Bytes())
	})
	sessions := make([]imageSession, 0, len(plan.Transfers))
	for _, m := range plan.Transfers {
		session, err := coordinator.NewSession(m, targets)
		if err != nil {
			return nil, err
		}
		path := imageplan.TransferPath(m.TransferID)
		start := make(chan struct{})
		var repair http.Handler
		if fleet == nil || fleet.roles.Seed {
			repair = imageBlobHandler(store, m, limiter)
		}
		handler := http.StripPrefix(path, session.Handler(repair))
		mux.HandleFunc(path+"/", func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-start:
				handler.ServeHTTP(w, r)
			case <-r.Context().Done():
			}
		})
		sessions = append(sessions, imageSession{control: session, start: start})
	}
	delivery := &imageDelivery{
		fleet:   fleet,
		plan:    plan,
		store:   store,
		handler: mux,
		blobs:   sessions,
		limiter: limiter,
		channel: probe,
	}
	mux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, _ *http.Request) {
		report := struct {
			Image     string                     `json:"image"`
			Transfers []coordinator.StatusReport `json:"transfers"`
		}{Image: plan.Name, Transfers: delivery.reports()}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(report)
	})
	return delivery, nil
}

func (d *imageDelivery) reports() []coordinator.StatusReport {
	reports := make([]coordinator.StatusReport, 0, len(d.blobs))
	for _, session := range d.blobs {
		reports = append(reports, session.control.StatusReport())
	}
	return reports
}

func imageBlobHandler(store *containerdstore.Store, m protocol.Manifest, limiter *rate.Limiter) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		blob, err := store.OpenBlob(r.Context(), m.Digest, m.Size)
		if err != nil {
			http.Error(w, "could not read source blob", http.StatusServiceUnavailable)
			return
		}
		defer func() { _ = blob.Close() }()
		if limiter != nil {
			w = &pacedResponse{ResponseWriter: w, ctx: r.Context(), limiter: limiter}
		}
		repairhttp.Handler(m, blob).ServeHTTP(w, r)
	})
}

func (d *imageDelivery) run(ctx context.Context, wait coordinator.Deadlines, sender senderOptions) error {
	socket := multicastSender{options: sender, group: d.plan.Transfers[0].Group}
	defer socket.close()
	probeCtx, span := telemetry.Start(ctx, "couch.channel.probe")
	err := d.probe(probeCtx, wait.Ready, socket.group, socket.probe)
	telemetry.End(span, err)
	if err != nil {
		return err
	}
	probe := d.channel.StatusReport()
	if probe.ProbeError != "" {
		zctx.From(ctx).Warn("Image channel probe failed")
	}
	zctx.From(ctx).Info("Image channel ready", zap.Uint32("probes", probe.ProbesSent),
		zap.Bool("fallback_only", probe.FallbackOnly), zap.Duration("readiness", probe.Timing.Readiness))

	var failures []error
	for i, m := range d.plan.Transfers {
		session := d.blobs[i]
		dispatch := d.channel.Dispatch(i)
		send := sessionSend{
			session:  session.control,
			manifest: m,
			limiter:  d.limiter,
			openBlob: func(ctx context.Context) (io.ReadCloser, error) {
				blob, err := d.store.OpenBlob(ctx, m.Digest, m.Size)
				if err != nil {
					return nil, err
				}
				reader := bufio.NewReaderSize(io.NewSectionReader(blob, 0, m.Size), 1<<20)
				return struct {
					io.Reader
					io.Closer
				}{Reader: reader, Closer: blob}, nil
			},
		}
		close(session.start)
		blobCtx, span := telemetry.Start(ctx, "couch.blob.deliver")
		err := session.control.RunPrepared(blobCtx, wait.Completion, dispatch, func(ctx context.Context) error {
			return socket.cast(ctx, send)
		})
		telemetry.End(span, err)
		if err != nil {
			failures = append(failures, fmt.Errorf("deliver image blob sha256:%x: %w", m.Digest, err))
			if ctx.Err() != nil {
				break
			}
			continue
		}
		if dispatch == coordinator.AwaitCached {
			zctx.From(ctx).Debug("Blob cached on all targets")
		}
	}
	if err := errors.Join(failures...); err != nil {
		return err
	}
	return nil
}
