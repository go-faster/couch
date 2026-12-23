package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/repairhttp"
)

func coordinate(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("couch coordinator", flag.ContinueOnError)
	path := flags.String("file", "", "source file")
	manifestPath := flags.String("manifest", "", "path to the transfer manifest")
	agents := flags.String("agents", "", "comma-separated target agent IDs")
	listen := flags.String("listen", "127.0.0.1:8080", "HTTP control and fallback listen address")
	readyTimeout := flags.Duration("ready-timeout", 5*time.Second, "maximum wait for multicast confirmations (0 selects fallback)")
	completionTimeout := flags.Duration("completion-timeout", 2*time.Minute, "time to collect results after multicast or fallback starts")
	var sender senderOptions
	sender.flags(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *path == "" || *manifestPath == "" || *agents == "" || flags.NArg() != 0 {
		return errors.New("coordinator requires -file, -manifest, and -agents")
	}
	if sender.rateMiB <= 0 {
		return errors.New("rate must be positive")
	}
	if *readyTimeout < 0 || *completionTimeout <= 0 {
		return errors.New("ready-timeout must be nonnegative and completion-timeout must be positive")
	}
	m, err := readManifest(*manifestPath)
	if err != nil {
		return err
	}
	targets := splitAgents(*agents)
	session, err := coordinator.NewSession(m, targets)
	if err != nil {
		return err
	}
	f, err := openVerifiedSource(ctx, *path, m)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", *listen)
	if err != nil {
		return fmt.Errorf("listen for coordinator: %w", err)
	}
	srv := newHTTPServer(session.Handler(repairhttp.Handler(m, f)))
	_, _ = fmt.Fprintf(os.Stderr, "coordinator listening on %s for %x\n", listener.Addr(), m.TransferID)
	wait := coordinator.Deadlines{Ready: *readyTimeout, Completion: *completionTimeout}
	err = runHTTP(ctx, srv, listener, func(ctx context.Context) error {
		return sender.runSession(ctx, wait, sessionSend{
			session:  session,
			manifest: m,
			openBlob: func(context.Context) (io.ReadCloser, error) { return io.NopCloser(f), nil },
		})
	})
	for _, status := range session.StatusReport().Agents {
		result := status.Result
		if result == "" {
			result = "pending"
		}
		_, _ = fmt.Fprintf(os.Stderr, "agent %s: %s (prepared=%t, probe_received=%t)\n",
			status.ID, result, status.Prepared, status.ProbeReceived)
	}
	return err
}

func splitAgents(ids string) []string {
	targets := strings.Split(ids, ",")
	for i, id := range targets {
		targets[i] = strings.TrimSpace(id)
	}
	return targets
}

func runHTTP(ctx context.Context, srv *http.Server, listener net.Listener, run func(context.Context) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	srv.BaseContext = func(net.Listener) context.Context { return ctx }
	served := make(chan error, 1)
	go func() {
		err := srv.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		if err != nil {
			cancel()
		}
		served <- err
	}()

	runErr := run(ctx)
	shutdownCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer stop()
	shutdownErr := srv.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		_ = srv.Close()
	}
	return errors.Join(runErr, shutdownErr, <-served)
}
