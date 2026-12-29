package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/containerd/platforms"
	"github.com/go-faster/sdk/zctx"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"go.uber.org/zap"
	"golang.org/x/time/rate"

	"github.com/go-faster/couch/internal/containerdstore"
	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/imageplan"
	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/internal/mtls"
	"github.com/go-faster/couch/internal/protocol"
	"github.com/go-faster/couch/internal/repairhttp"
	"github.com/go-faster/couch/internal/telemetry"
)

type imageSource struct {
	signer        crypto.Signer
	fleet         *distributorFleet
	store         *containerdstore.Store
	registry      containerdstore.Registry
	group         netip.AddrPort
	profile       string
	wait          coordinator.Deadlines
	sender        senderOptions
	limitFallback bool
}

func (s imageSource) prepare(ctx context.Context, prep jobs.Preparation) (_ *jobs.Delivery, retErr error) {
	req := prep.Request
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
		s.registry.OnResolve = prep.OnResolve
		name, blobs, err = s.store.FetchImage(sourceCtx, s.registry, req.Image, platform, prep.RecordOriginBytes)
	} else {
		blobs, err = s.store.ResolveImage(sourceCtx, name, platform)
	}
	telemetry.End(sourceSpan, err)
	if err != nil {
		return nil, err
	}
	plan, err := s.newPlan(name, blobs)
	if err != nil {
		return nil, err
	}
	var limiter *rate.Limiter
	if s.limitFallback {
		limiter = s.sender.newLimiter()
	}
	delivery, err := s.buildDelivery(ctx, plan, req.Agents, limiter, nil)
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
	account *sharedAccounting
	fleet   *distributorFleet
	plan    imageplan.Plan
	store   *containerdstore.Store
	handler http.Handler
	blobs   []imageSession
	limiter *rate.Limiter
	channel *coordinator.ChannelProbe
}

type imageSession struct {
	control  *coordinator.Session
	start    chan struct{}
	stage    func(time.Time) error
	staged   chan error
	eligible func(string) bool
}

func (s imageSource) newPlan(name string, blobs []ocispec.Descriptor) (imageplan.Plan, error) {
	plan, err := imageplan.New(name, s.group, s.profile, blobs)
	if err != nil {
		return imageplan.Plan{}, err
	}
	for i := range plan.Transfers {
		plan.Transfers[i].Encrypted = s.signer != nil
	}
	return plan, nil
}

type receiverPlan struct {
	plan      imageplan.Plan
	positions []int
}

func (s imageSource) buildDelivery(ctx context.Context, plan imageplan.Plan, targets []string, limiter *rate.Limiter, views map[string]receiverPlan) (*imageDelivery, error) {
	store, fleet := s.store, s.fleet
	data := make(map[string][]byte)
	var positions map[string][]int
	if views == nil {
		views = map[string]receiverPlan{"": {plan: plan}}
	} else {
		positions = make(map[string][]int, len(views))
	}
	for id, view := range views {
		var buf bytes.Buffer
		if err := view.plan.Write(&buf); err != nil {
			return nil, err
		}
		data[id] = buf.Bytes()
		if positions != nil {
			positions[id] = view.positions
		}
	}
	probe, err := coordinator.NewProjectedChannelProbe(plan.ProbeID, plan.Transfers[0].Group, targets, len(plan.Transfers), positions)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle(imageplan.ChannelPath+"/", http.StripPrefix(imageplan.ChannelPath, probe.Handler()))
	mux.HandleFunc("GET "+imageplan.Path, func(w http.ResponseWriter, r *http.Request) {
		id := mtls.AgentID(r.Context())
		if positions == nil {
			id = ""
		}
		payload, ok := data[id]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(payload)
	})
	sessions := make([]imageSession, 0, len(plan.Transfers))
	for i, m := range plan.Transfers {
		receivers := targets
		if positions != nil {
			receivers = nil
			for _, id := range targets {
				if _, ok := slices.BinarySearch(positions[id], i); ok {
					receivers = append(receivers, id)
				}
			}
		}
		session, err := s.newSession(ctx, m, receivers)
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
			if !mtls.AgentAllowed(r.Context(), receivers...) {
				http.Error(w, "agent is not a target of this blob", http.StatusForbidden)
				return
			}
			select {
			case <-start:
				if eligible := sessions[i].eligible; eligible != nil && !eligible(mtls.AgentID(r.Context())) {
					http.Error(w, "blob subscription canceled", http.StatusGone)
					return
				}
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
	if positions != nil {
		return delivery, nil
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

func (s imageSource) newSession(ctx context.Context, m protocol.Manifest, receivers []string) (*coordinator.Session, error) {
	if !m.Encrypted {
		return coordinator.NewSession(m, receivers)
	}
	expires, ok := ctx.Deadline()
	if !ok {
		return nil, errors.New("protected multicast requires a job deadline")
	}
	return coordinator.NewProtectedSession(m, receivers, expires, s.signer)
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
	var workers sync.WaitGroup
	if d.blobs[0].stage != nil {
		d.stageLayers(ctx, &workers)
		defer workers.Wait()
	}
	for i, m := range d.plan.Transfers {
		session := &d.blobs[i]
		dispatch := d.channel.DispatchTo(i, session.eligible)
		if session.staged != nil {
			if err := <-session.staged; err != nil {
				close(session.start)
				failures = append(failures, err)
				continue
			}
		}
		if session.eligible != nil {
			for _, target := range session.control.Status() {
				if !session.eligible(target.ID) {
					session.control.Drop(target.ID)
				}
			}
		}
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
