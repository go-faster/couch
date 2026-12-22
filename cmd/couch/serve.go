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
	"time"

	"github.com/go-faster/couch/internal/protocol"
	"github.com/go-faster/couch/internal/repairhttp"
	"github.com/go-faster/couch/internal/transfer"
)

func serve(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("couch serve", flag.ContinueOnError)
	path := flags.String("file", "", "source file")
	manifestPath := flags.String("manifest", "", "path to the transfer manifest")
	listen := flags.String("listen", "127.0.0.1:8080", "HTTP fallback listen address")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *path == "" || *manifestPath == "" || flags.NArg() != 0 {
		return errors.New("serve requires -file and -manifest")
	}
	m, err := readManifest(*manifestPath)
	if err != nil {
		return err
	}
	f, err := openVerifiedSource(ctx, *path, m)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	srv := newHTTPServer(repairhttp.Handler(m, f))
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", *listen)
	if err != nil {
		return fmt.Errorf("listen for HTTP fallback: %w", err)
	}
	defer context.AfterFunc(ctx, func() { _ = srv.Close() })()

	_, _ = fmt.Fprintf(os.Stderr, "serving sha256:%x on %s\n", m.Digest, listener.Addr())
	if err := srv.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func openVerifiedSource(ctx context.Context, path string, m protocol.Manifest) (*os.File, error) {
	f, err := openManifestSource(path, m)
	if err != nil {
		return nil, err
	}
	digest, err := transfer.Hash(ctx, f)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("hash HTTP source: %w", err)
	}
	if digest != m.Digest {
		_ = f.Close()
		return nil, fmt.Errorf("HTTP source SHA-256 mismatch: got %x, want %x", digest, m.Digest)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("rewind HTTP source: %w", err)
	}
	return f, nil
}

func newHTTPServer(handler http.Handler) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
}
