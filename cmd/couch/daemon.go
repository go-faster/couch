package main

import (
	"context"
	"crypto"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/netip"
	"time"

	"github.com/go-faster/sdk/zctx"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"

	"github.com/go-faster/couch/internal/cli"
	"github.com/go-faster/couch/internal/containerdstore"
	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/internal/jobsetcd"
	"github.com/go-faster/couch/internal/jobskube"
	"github.com/go-faster/couch/internal/mtls"
	"github.com/go-faster/couch/internal/protocol"
	"github.com/go-faster/couch/internal/telemetry"
)

func daemon(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("couch daemon", flag.ContinueOnError)
	listen := flags.String("listen", "127.0.0.1:8080", "job, control, and repair listen address")
	socket := flags.String("containerd-socket", defaultContainerdSocket, "source containerd socket")
	namespace := flags.String("containerd-namespace", "default", "source containerd namespace")
	groupName := flags.String("group", "239.255.42.99:5000", "IPv4 multicast address and port")
	fec := flags.Bool("fec", false, "add Reed–Solomon parity packets")
	encrypt := flags.Bool("encrypt-multicast", false, "protect image multicast with signed sessions and AES-256-GCM (requires mTLS)")
	jobTimeout := flags.Duration("job-timeout", 10*time.Minute, "maximum time for an active image job")
	window := flags.Duration("coalesce-window", 0, "group overlapping image jobs within this window (requires mTLS)")
	journalName := flags.String("kube-journal", "", "use this Kubernetes ConfigMap as the durable job journal")
	journalNamespace := flags.String("kube-namespace", "", "namespace of the Kubernetes job journal")
	kubeconfig := flags.String("kubeconfig", "", "explicit kubeconfig for the job journal (defaults to in-cluster credentials)")
	var etcd etcdOptions
	etcd.flags(flags)
	var source imageSource
	var fleetConfig fleetOptions
	fleetConfig.flags(flags)
	flags.BoolVar(&source.limitFallback, "limit-fallback", false, "share the payload rate limit across multicast and HTTP fallback")
	var tlsFiles mtls.Files
	cli.TLSFlags(flags, &tlsFiles)
	var registry registryOptions
	registry.flags(flags)
	flags.DurationVar(&source.wait.Ready, "ready-timeout", 5*time.Second, "maximum wait for multicast confirmations per image job (0 selects fallback)")
	flags.DurationVar(&source.wait.Completion, "completion-timeout", 2*time.Minute, "time to collect results after multicast or fallback starts")
	source.sender.flags(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("daemon takes no positional arguments")
	}
	validRate := source.sender.rateMiB > 0
	validTimeouts := source.wait.Ready >= 0 && source.wait.Completion > 0 && *jobTimeout > 0
	if !validRate || !validTimeouts {
		return errors.New("rate and timeouts must be positive, except ready-timeout may be zero")
	}
	if *window < 0 || *window >= *jobTimeout {
		return errors.New("coalescing window must be nonnegative and shorter than job timeout")
	}
	if *window > 0 && (!tlsFiles.Enabled() || *journalName != "" || etcd.endpoints != "") {
		return errors.New("shared delivery requires mTLS and an in-memory scheduler")
	}
	if etcd.endpoints != "" && (*journalName != "" || !tlsFiles.Enabled()) {
		return errors.New("etcd requires mTLS and a dedicated journal")
	}
	if etcd.endpoints == "" && (etcd.files.Enabled() || etcd.prefix != defaultEtcdPrefix || etcd.ttl != defaultEtcdTTL) {
		return errors.New("etcd options require etcd-endpoints")
	}
	if *journalName == "" && (*journalNamespace != "" || *kubeconfig != "") {
		return errors.New("kube-namespace and kubeconfig require kube-journal")
	}
	if *encrypt && !tlsFiles.Enabled() {
		return errors.New("encrypted multicast requires mTLS")
	}
	group, err := netip.ParseAddrPort(*groupName)
	if err != nil {
		return fmt.Errorf("parse multicast address: %w", err)
	}
	if !group.Addr().Is4() || !group.Addr().IsMulticast() || group.Port() == 0 {
		return fmt.Errorf("expected an IPv4 multicast address with a port, got %v", group)
	}
	source.group = group
	source.registry, err = registry.config()
	if err != nil {
		return err
	}
	if *fec {
		source.profile = protocol.ReedSolomon
	}
	store, err := containerdstore.Open(*socket, *namespace)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	source.store = store

	var tlsConfig *tls.Config
	if tlsFiles.Enabled() {
		tlsConfig, err = tlsFiles.Server()
		if err != nil {
			return err
		}
	}
	if *encrypt {
		_, ok := tlsConfig.Certificates[0].PrivateKey.(crypto.Signer)
		if !ok {
			return errors.New("encrypted multicast requires a signing certificate")
		}
		source.encrypted = true
	}
	source.fleet, err = fleetConfig.configure(tlsConfig, source.sender)
	if err != nil {
		return err
	}
	if etcd.endpoints != "" {
		cfg, err := etcd.config(ctx)
		if err != nil {
			return err
		}
		client, err := clientv3.New(cfg)
		if err != nil {
			return fmt.Errorf("open etcd: %w", err)
		}
		defer func() { _ = client.Close() }()
		return jobsetcd.Run(ctx, client, etcd.prefix, etcd.ttl, func(term context.Context, journal *jobsetcd.Journal) error {
			service, err := jobs.NewDurable(term, *jobTimeout, source.prepare, journal)
			if err != nil {
				return err
			}
			zctx.From(term).Info("Elected coordinator", zap.Int64("epoch", journal.Epoch()))
			return serveDaemon(term, *listen, tlsConfig, source, service, journal)
		})
	}
	service := jobs.New(*jobTimeout, source.prepare)
	if *window > 0 {
		service = jobs.NewShared(*jobTimeout, *window, source.prepareShared)
	}
	if *journalName != "" {
		journal, err := jobskube.Open(*kubeconfig, *journalNamespace, *journalName)
		if err != nil {
			return err
		}
		service, err = jobs.NewDurable(ctx, *jobTimeout, source.prepare, journal)
		if err != nil {
			return err
		}
	}
	return serveDaemon(ctx, *listen, tlsConfig, source, service, nil)
}

func serveDaemon(ctx context.Context, listen string, tlsConfig *tls.Config, source imageSource, service *jobs.Service, journal *jobsetcd.Journal) error {
	handler := service.Handler()
	if source.fleet != nil {
		handler = source.fleet.registry.Handler(handler)
	}
	if signals := telemetry.From(ctx); signals != nil {
		handler = signals.HTTP(handler)
	}
	if journal != nil {
		handler = journal.Guard(handler)
	}
	if tlsConfig != nil {
		handler = mtls.Authenticate(handler)
	}
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", listen)
	if err != nil {
		return fmt.Errorf("listen for jobs: %w", err)
	}
	server := newHTTPServer(handler)
	if tlsConfig != nil {
		listener = mtls.Listen(server, listener, tlsConfig)
	}
	zctx.From(ctx).Info("Coordinator listening", zap.String("address", listener.Addr().String()))
	return runHTTP(ctx, server, listener, service.Run)
}
