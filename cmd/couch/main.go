package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/go-faster/couch/internal/cli"
	"github.com/go-faster/couch/internal/protocol"
)

// GoReleaser sets version for tagged builds and snapshots.
var version string

func main() {
	if len(os.Args) > 1 && (os.Args[1] == "daemon" || os.Args[1] == "agent") {
		cli.RunService("couch-"+os.Args[1], func(ctx context.Context) error {
			return run(ctx, os.Args[1:])
		})
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:])
	stop()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		usage()
		return errors.New("expected a command")
	}
	switch args[0] {
	case "cert":
		return certificate(args[1:], os.Stdout)
	case "prepare":
		return prepare(ctx, args[1:])
	case "distributor":
		return distribute(ctx, args[1:])
	case "coordinator":
		return coordinate(ctx, args[1:])
	case "serve":
		return serve(ctx, args[1:])
	case "agent":
		return receive(ctx, args[1:])
	case "daemon":
		return daemon(ctx, args[1:])
	case "submit":
		return submit(ctx, args[1:])
	case "status":
		return jobStatus(ctx, args[1:])
	case "cancel":
		return cancelJob(ctx, args[1:])
	case "version", "--version":
		return cli.WriteVersion(version)
	case "help", "-h", "--help":
		usage()
		return nil
	default:
		usage()
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func usage() {
	_, _ = fmt.Fprintln(os.Stderr, "Usage: couch <daemon|submit|status|cancel|agent|prepare|distributor|coordinator|serve|cert|version> [flags]")
}

func interfaceByName(name string) (*net.Interface, error) {
	if name == "" {
		return nil, nil
	}
	ifi, err := net.InterfaceByName(name)
	if err != nil {
		return nil, fmt.Errorf("look up interface %q: %w", name, err)
	}
	return ifi, nil
}

func readManifest(path string) (protocol.Manifest, error) {
	f, err := os.Open(path) // #nosec G304 -- The operator explicitly supplies the manifest path.
	if err != nil {
		return protocol.Manifest{}, err
	}
	defer func() { _ = f.Close() }()
	m, err := protocol.ReadManifest(f)
	if err != nil {
		return protocol.Manifest{}, fmt.Errorf("read manifest %q: %w", path, err)
	}
	return m, nil
}
