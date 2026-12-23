package main

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"time"

	"github.com/go-faster/couch/internal/containerdstore"
	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/imageplan"
	"github.com/go-faster/couch/internal/jobs"
)

func (o agentOptions) receiveJob(ctx context.Context, jobURL, id string, timeout time.Duration) error {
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
	// Tie the lease to the command rather than the bounded setup request.
	leaseCtx, release, err := store.Lease(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = release() }()

	receive := imageReceiver{options: o, address: address, id: id, timeout: timeout}
	for i := range plan.Transfers {
		if err := receive.blob(leaseCtx, plan, i, store); err != nil {
			return err
		}
	}
	_, _ = fmt.Fprintf(os.Stderr, "registered image %s (%s)\n", plan.Name, plan.Target().Digest)
	return nil
}

type imageReceiver struct {
	options agentOptions
	address string
	id      string
	timeout time.Duration
}

func (r imageReceiver) blob(ctx context.Context, plan imageplan.Plan, i int, store *containerdstore.Store) error {
	m := plan.Transfers[i]
	endpoint, err := url.JoinPath(r.address, imageplan.TransferPath(m.TransferID))
	if err != nil {
		return err
	}
	control, err := coordinator.NewClient(endpoint, r.id, r.options.httpClient)
	if err != nil {
		return err
	}
	// Wait for the previous sessions before spending this blob's timeout.
	announced, err := control.Manifest(ctx)
	if err != nil {
		return fmt.Errorf("wait for image blob sha256:%x: %w", m.Digest, err)
	}
	if announced != m {
		return fmt.Errorf("image blob announcement changed for transfer %x", m.TransferID)
	}
	transferCtx, stop := context.WithTimeout(ctx, r.timeout)
	defer stop()

	if r.options.fallbackURL == "" {
		r.options.fallbackURL = endpoint
	}
	receiveErr := r.options.receiveBlob(transferCtx, m, control, store)
	if receiveErr == nil && i == len(plan.Transfers)-1 {
		receiveErr = store.RegisterImage(transferCtx, plan.Name, plan.Target())
	}
	if err := reportTransfer(ctx, control, m, receiveErr); err != nil {
		return fmt.Errorf("receive image blob sha256:%x: %w", m.Digest, err)
	}
	return nil
}
