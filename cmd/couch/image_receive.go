package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"time"

	"github.com/go-faster/couch/internal/containerdstore"
	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/imageplan"
)

func receiveImage(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("couch image-receive", flag.ContinueOnError)
	address := flags.String("coordinator", "", "HTTP image coordinator base URL")
	id := flags.String("id", "", "target agent ID registered with the coordinator")
	timeout := flags.Duration("timeout", 2*time.Minute, "time allowed per image blob")
	var options agentOptions
	flags.StringVar(&options.containerdSocket, "containerd-socket", "/run/containerd/containerd.sock", "destination containerd socket")
	flags.StringVar(&options.containerdNamespace, "containerd-namespace", "default", "destination containerd namespace")
	flags.StringVar(&options.stagingDir, "staging-dir", "", "temporary directory for transfers (default: system temp)")
	flags.StringVar(&options.interfaceName, "interface", "", "incoming multicast interface (default: system route)")
	flags.DurationVar(&options.multicastIdle, "multicast-idle", 5*time.Second, "time without a new chunk before fallback")
	flags.BoolVar(&options.noMulticast, "no-multicast", false, "use HTTP origin fallback immediately")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *address == "" || *id == "" || flags.NArg() != 0 {
		return errors.New("image-receive requires -coordinator and -id")
	}
	if *timeout <= 0 || options.multicastIdle <= 0 {
		return errors.New("timeout and multicast-idle must be positive")
	}
	store, err := containerdstore.Open(options.containerdSocket, options.containerdNamespace)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	setupCtx, stop := context.WithTimeout(ctx, *timeout)
	plan, err := imageplan.Fetch(setupCtx, *address)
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

	receive := imageReceiver{options: options, address: *address, id: *id, timeout: *timeout}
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
	control, err := coordinator.NewClient(endpoint, r.id, nil)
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

	r.options.fallbackURL = endpoint
	receiveErr := r.options.receiveBlob(transferCtx, m, control, store)
	if receiveErr == nil && i == len(plan.Transfers)-1 {
		receiveErr = store.RegisterImage(transferCtx, plan.Name, plan.Target())
	}
	if err := reportTransfer(ctx, control, m, receiveErr); err != nil {
		return fmt.Errorf("receive image blob sha256:%x: %w", m.Digest, err)
	}
	return nil
}
