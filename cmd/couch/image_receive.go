package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/go-faster/sdk/zctx"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/go-faster/couch/internal/containerdstore"
	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/imageplan"
	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/internal/protocol"
	"github.com/go-faster/couch/internal/telemetry"
)

func (o agentOptions) receiveJob(ctx context.Context, jobURL, id string, timeout time.Duration) (retErr error) {
	ctx, span := telemetry.Start(ctx, "couch.agent.receive")
	start := time.Now()
	defer func() {
		elapsed := time.Since(start)
		telemetry.From(ctx).AgentJob(ctx, elapsed, retErr)
		if retErr != nil {
			zctx.From(ctx).Error("Image receipt failed", zap.Duration("elapsed", elapsed))
		} else {
			zctx.From(ctx).Info("Image registered", zap.Duration("elapsed", elapsed))
		}
		telemetry.End(span, retErr)
	}()
	address, err := jobs.DeliveryURL(jobURL)
	if err != nil {
		return err
	}
	store, err := containerdstore.Open(o.containerdSocket, o.containerdNamespace)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	setupCtx, stop := context.WithTimeout(ctx, timeout)
	plan, err := imageplan.Fetch(setupCtx, address, o.httpClient)
	stop()
	if err != nil {
		return fmt.Errorf("get image plan: %w", err)
	}
	for _, m := range plan.Transfers {
		if o.requireEncryption && !m.Encrypted {
			return errors.New("image job does not require encrypted multicast")
		}
		if m.Encrypted && (!o.authenticated || o.fallbackURL != "") {
			return errors.New("protected delivery requires mTLS and coordinator repair")
		}
	}
	// Tie the lease to the command rather than the bounded setup request.
	leaseCtx, release, err := store.Lease(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = release() }()

	receive := imageReceiver{options: o, address: address, id: id, timeout: timeout}
	if plan.ProbeID != (protocol.TransferID{}) {
		setupCtx, stop := context.WithTimeout(leaseCtx, timeout)
		channel, err := o.prepareImageChannel(setupCtx, address, id, plan, store)
		stop()
		if err != nil {
			return fmt.Errorf("prepare image channel: %w", err)
		}
		defer channel.close()
		receive.channel = channel
	}
	var failures []error
	for i := range plan.Transfers {
		if err := receive.blob(leaseCtx, plan, i, store); err != nil {
			if len(plan.Registrations) == 0 || ctx.Err() != nil {
				return err
			}
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

type imageReceiver struct {
	options agentOptions
	address string
	id      string
	timeout time.Duration
	channel *imageChannel
}

func (r imageReceiver) blob(ctx context.Context, plan imageplan.Plan, i int, store *containerdstore.Store) (retErr error) {
	ctx, span := telemetry.Start(ctx, "couch.agent.blob")
	defer func() {
		if signals := telemetry.From(ctx); signals != nil {
			outcome := "complete"
			if retErr != nil {
				outcome = "failed"
			}
			signals.AgentBlobs.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
		}
		telemetry.End(span, retErr)
	}()
	m := plan.Transfers[i]
	endpoint, err := url.JoinPath(r.address, imageplan.TransferPath(m.TransferID)) // #nosec G125 -- Fixed prefix and hex-encoded transfer ID.
	if err != nil {
		return err
	}
	control, err := coordinator.NewClient(endpoint, r.id, r.options.httpClient)
	if err != nil {
		return err
	}
	// Wait for the previous sessions before spending this blob's timeout.
	protection, err := r.announcement(ctx, control, m, len(plan.Registrations) != 0)
	if err != nil {
		return fmt.Errorf("wait for image blob sha256:%x: %w", m.Digest, err)
	}
	r.options.protection = protection
	transferCtx, stop := context.WithTimeout(ctx, r.timeout)
	defer stop()

	if r.options.fallbackURL == "" {
		r.options.fallbackURL = endpoint
	}
	receiveErr := r.options.receiveBlob(transferCtx, m, control, store, r.channel)
	if receiveErr == nil {
		receiveErr = plan.Register(i, func(name string, target ocispec.Descriptor) error {
			return store.RegisterImage(transferCtx, name, target)
		})
	}
	if err := reportTransfer(ctx, control, m, receiveErr); err != nil {
		return fmt.Errorf("receive image blob sha256:%x: %w", m.Digest, err)
	}
	return nil
}
