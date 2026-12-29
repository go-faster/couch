package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/go-faster/sdk/zctx"
	"go.uber.org/zap"

	"github.com/go-faster/couch/internal/cli"
	"github.com/go-faster/couch/internal/containerdstore"
	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/mtls"
	"github.com/go-faster/couch/internal/multicast"
	"github.com/go-faster/couch/internal/protocol"
	"github.com/go-faster/couch/internal/repairhttp"
	"github.com/go-faster/couch/internal/transfer"
)

const defaultContainerdSocket = "/run/containerd/containerd.sock"

type agentOptions struct {
	output              string
	containerdSocket    string
	containerdNamespace string
	stagingDir          string
	interfaceName       string
	network             string
	ingress             uint64
	fallbackURL         string
	multicastIdle       time.Duration
	noMulticast         bool
	requireEncryption   bool
	authenticated       bool
	protection          *protocol.Protection
	httpClient          *http.Client
}

func receive(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("couch agent", flag.ContinueOnError)
	manifestPath := flags.String("manifest", "", "path to the transfer manifest")
	controlURL := flags.String("coordinator", "", "HTTP coordinator base URL")
	jobURL := flags.String("job", "", "image job URL printed by couch submit")
	follow := flags.Bool("follow", false, "receive jobs continuously from an mTLS daemon")
	id := flags.String("id", "", "target agent ID registered with the coordinator")
	timeout := flags.Duration("timeout", 2*time.Minute, "time allowed for setup, transfer, and verification")
	var options agentOptions
	var tlsFiles mtls.Files
	cli.TLSFlags(flags, &tlsFiles)
	flags.StringVar(&options.output, "output", "", "destination file (must not exist)")
	flags.StringVar(&options.containerdSocket, "containerd-socket", "", "commit the verified blob via this containerd socket")
	flags.StringVar(&options.containerdNamespace, "containerd-namespace", "default", "containerd content namespace")
	flags.StringVar(&options.stagingDir, "staging-dir", "", "temporary directory for containerd transfers (default: system temp)")
	flags.StringVar(&options.interfaceName, "interface", "", "incoming multicast interface (default: system route)")
	flags.StringVar(&options.network, "network", "default", "multicast network context for fleet probes")
	flags.Uint64Var(&options.ingress, "ingress-bps", 0, "receiver ingress capacity in bits per second")
	flags.StringVar(&options.fallbackURL, "fallback-url", "", "HTTP fallback base URL")
	flags.DurationVar(&options.multicastIdle, "multicast-idle", 5*time.Second, "time without a new chunk before fallback")
	flags.BoolVar(&options.noMulticast, "no-multicast", false, "use the fallback URL immediately")
	flags.BoolVar(&options.requireEncryption, "require-encryption", false, "reject image jobs without encrypted multicast (requires mTLS)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("agent takes no positional arguments")
	}
	if *timeout <= 0 || options.multicastIdle <= 0 {
		return errors.New("timeout and multicast-idle must be positive")
	}
	client, err := tlsFiles.Client()
	if err != nil {
		return err
	}
	options.httpClient = client
	options.authenticated = tlsFiles.Enabled()
	if options.requireEncryption && (!options.authenticated || !*follow && *jobURL == "") {
		return errors.New("require-encryption requires mTLS and an image job")
	}
	if *follow {
		addr, err := url.Parse(*controlURL)
		if err != nil || addr.Scheme != "https" || addr.Host == "" ||
			!tlsFiles.Enabled() || *id == "" || *manifestPath != "" || *jobURL != "" || options.output != "" {
			return errors.New("agent -follow requires an HTTPS -coordinator, -id, and TLS files")
		}
		if options.containerdSocket == "" {
			options.containerdSocket = defaultContainerdSocket
		}
		return options.followJobs(ctx, addr.String(), *id, *timeout)
	}
	if *jobURL != "" {
		hasBlobInput := *manifestPath != "" || *controlURL != ""
		if *id == "" || hasBlobInput || options.output != "" {
			return errors.New("image jobs require -id and use containerd as the destination")
		}
		if options.containerdSocket == "" {
			options.containerdSocket = defaultContainerdSocket
		}
		return options.receiveJob(ctx, *jobURL, *id, *timeout)
	}
	if (options.output == "") == (options.containerdSocket == "") {
		return errors.New("agent requires either -output or -containerd-socket")
	}
	if options.stagingDir != "" && options.containerdSocket == "" {
		return errors.New("staging-dir requires -containerd-socket")
	}
	if (*manifestPath == "") == (*controlURL == "") {
		return errors.New("agent requires either -manifest or -coordinator")
	}
	if (*controlURL == "") != (*id == "") {
		return errors.New("agent requires -coordinator and -id together")
	}
	transferCtx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	if *controlURL == "" {
		m, err := readManifest(*manifestPath)
		if err != nil {
			return err
		}
		return options.receive(transferCtx, m, nil)
	}
	control, err := coordinator.NewClient(*controlURL, *id, options.httpClient)
	if err != nil {
		return err
	}
	m, err := control.Manifest(transferCtx)
	if err != nil {
		return fmt.Errorf("get transfer announcement: %w", err)
	}
	if options.fallbackURL == "" {
		options.fallbackURL = *controlURL
	}
	return reportTransfer(ctx, control, m, options.receive(transferCtx, m, control))
}

func reportTransfer(ctx context.Context, control *coordinator.Client, m protocol.Manifest, receiveErr error) error {
	result := coordinator.Complete
	if receiveErr != nil {
		result = coordinator.Failed
	}
	reportCtx, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	if err := control.Report(reportCtx, m.TransferID, result); err != nil {
		return errors.Join(receiveErr, fmt.Errorf("report transfer result: %w", err))
	}
	return receiveErr
}

func (o agentOptions) receive(ctx context.Context, m protocol.Manifest, control *coordinator.Client) error {
	if o.containerdSocket == "" {
		return o.receiveBlob(ctx, m, control, nil, nil)
	}
	store, err := containerdstore.Open(o.containerdSocket, o.containerdNamespace)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	return o.receiveBlob(ctx, m, control, store, nil)
}

func (o agentOptions) receiveBlob(ctx context.Context, m protocol.Manifest, control *coordinator.Client, store transfer.ContentStore, channel *imageChannel) error {
	if store != nil {
		present, err := store.Has(ctx, m.Digest, m.Size)
		if err != nil {
			return err
		}
		if present {
			zctx.From(ctx).Debug("Blob cached")
			return nil
		}
	}
	if o.noMulticast && o.fallbackURL == "" {
		return errors.New("no-multicast requires -fallback-url for missing content")
	}

	receiver := transfer.Receiver{MulticastIdle: o.multicastIdle, StagingDir: o.stagingDir, Protection: o.protection}
	if o.fallbackURL != "" {
		client, err := repairhttp.NewClient(o.fallbackURL, o.httpClient)
		if err != nil {
			return err
		}
		receiver.Fallback = client
	}

	var src transfer.Datagrams
	switch {
	case channel != nil:
		src = channel.source
	case !o.noMulticast:
		ifi, err := interfaceByName(o.interfaceName)
		if err != nil {
			return err
		}
		conn, err := multicast.Listen(m.Group, ifi)
		switch {
		case err == nil:
			defer func() { _ = conn.Close() }()
			src = conn
			if control != nil {
				zctx.From(ctx).Info("Joined multicast group", zap.String("group", m.Group.String()))
				src = prepareMulticast(ctx, control, m.TransferID, conn)
			} else {
				zctx.From(ctx).Info("Ready for multicast", zap.String("group", m.Group.String()))
			}
		case receiver.Fallback != nil:
			zctx.From(ctx).Warn("Multicast join failed, using HTTP fallback")
		default:
			return fmt.Errorf("join %s: %w", m.Group, err)
		}
	}
	var err error
	if store != nil {
		err = receiver.ReceiveToStore(ctx, m, src, store)
	} else {
		err = receiver.Receive(ctx, m, o.output, src)
	}
	if err != nil {
		return err
	}
	zctx.From(ctx).Info("Blob received", zap.Int64("bytes", m.Size))
	return nil
}
