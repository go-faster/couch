package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"time"

	"github.com/containerd/platforms"

	"github.com/go-faster/couch/internal/containerdstore"
	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/imageplan"
	"github.com/go-faster/couch/internal/protocol"
	"github.com/go-faster/couch/internal/repairhttp"
)

func sendImage(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("couch image-send", flag.ContinueOnError)
	name := flags.String("image", "", "image name in the source containerd namespace")
	platformName := flags.String("platform", "", "image platform (for example linux/amd64)")
	agents := flags.String("agents", "", "comma-separated target agent IDs")
	socket := flags.String("containerd-socket", "/run/containerd/containerd.sock", "source containerd socket")
	namespace := flags.String("containerd-namespace", "default", "source containerd namespace")
	groupName := flags.String("group", "239.255.42.99:5000", "IPv4 multicast address and port")
	listen := flags.String("listen", "127.0.0.1:8080", "HTTP control and fallback listen address")
	fec := flags.Bool("fec", false, "add Reed–Solomon parity packets")
	var wait coordinator.Deadlines
	flags.DurationVar(&wait.Ready, "ready-timeout", 5*time.Second, "maximum wait before casting each blob")
	flags.DurationVar(&wait.Completion, "completion-timeout", 2*time.Minute, "time after casting each blob to collect results")
	var sender senderOptions
	sender.flags(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *name == "" || !strings.Contains(*platformName, "/") || *agents == "" || flags.NArg() != 0 {
		return errors.New("image-send requires -image, -platform (os/arch), and -agents")
	}
	if sender.rateMiB <= 0 || wait.Ready < 0 || wait.Completion <= 0 {
		return errors.New("rate and completion-timeout must be positive and ready-timeout must be nonnegative")
	}
	platform, err := platforms.Parse(*platformName)
	if err != nil {
		return fmt.Errorf("parse image platform: %w", err)
	}
	group, err := netip.ParseAddrPort(*groupName)
	if err != nil {
		return fmt.Errorf("parse multicast address: %w", err)
	}
	store, err := containerdstore.Open(*socket, *namespace)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	ctx, release, err := store.Lease(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = release() }()

	blobs, err := store.ResolveImage(ctx, *name, platform)
	if err != nil {
		return err
	}
	var profile string
	if *fec {
		profile = protocol.ReedSolomon
	}
	plan, err := imageplan.New(*name, group, profile, blobs)
	if err != nil {
		return err
	}
	delivery, err := newImageDelivery(plan, splitAgents(*agents), store)
	if err != nil {
		return err
	}
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", *listen)
	if err != nil {
		return fmt.Errorf("listen for image coordinator: %w", err)
	}
	_, _ = fmt.Fprintf(os.Stderr, "image coordinator listening on %s for %s (%s)\n", listener.Addr(), plan.Name, plan.Target().Digest)
	return runHTTP(ctx, newHTTPServer(delivery.handler), listener, func(ctx context.Context) error {
		return delivery.run(ctx, wait, sender)
	})
}

type imageDelivery struct {
	plan    imageplan.Plan
	store   *containerdstore.Store
	handler http.Handler
	blobs   []imageSession
}

type imageSession struct {
	control *coordinator.Session
	start   chan struct{}
}

func newImageDelivery(plan imageplan.Plan, targets []string, store *containerdstore.Store) (*imageDelivery, error) {
	var data bytes.Buffer
	if err := plan.Write(&data); err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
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
		handler := http.StripPrefix(path, session.Handler(imageBlobHandler(store, m)))
		mux.HandleFunc(path+"/", func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-start:
				handler.ServeHTTP(w, r)
			case <-r.Context().Done():
			}
		})
		sessions = append(sessions, imageSession{control: session, start: start})
	}
	mux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, _ *http.Request) {
		reports := make([]coordinator.StatusReport, 0, len(sessions))
		for _, session := range sessions {
			reports = append(reports, session.control.StatusReport())
		}
		report := struct {
			Image     string                     `json:"image"`
			Transfers []coordinator.StatusReport `json:"transfers"`
		}{Image: plan.Name, Transfers: reports}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(report)
	})
	return &imageDelivery{
		plan:    plan,
		store:   store,
		handler: mux,
		blobs:   sessions,
	}, nil
}

func imageBlobHandler(store *containerdstore.Store, m protocol.Manifest) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		blob, err := store.OpenBlob(r.Context(), m.Digest, m.Size)
		if err != nil {
			http.Error(w, "could not read source blob", http.StatusServiceUnavailable)
			return
		}
		defer func() { _ = blob.Close() }()
		repairhttp.Handler(m, blob).ServeHTTP(w, r)
	})
}

func (d *imageDelivery) run(ctx context.Context, wait coordinator.Deadlines, sender senderOptions) error {
	var failures []error
	for i, m := range d.plan.Transfers {
		session := d.blobs[i]
		close(session.start)
		cast := false
		err := sender.runSession(ctx, wait, sessionSend{
			session:  session.control,
			manifest: m,
			openBlob: func(ctx context.Context) (io.ReadCloser, error) {
				cast = true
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
		})
		if err != nil {
			failures = append(failures, fmt.Errorf("deliver image blob sha256:%x: %w", m.Digest, err))
			if ctx.Err() != nil {
				break
			}
			continue
		}
		if !cast {
			_, _ = fmt.Fprintf(os.Stderr, "all targets already have sha256:%x\n", m.Digest)
		}
	}
	if err := errors.Join(failures...); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(os.Stderr, "image %s complete on all targets\n", d.plan.Name)
	return nil
}
