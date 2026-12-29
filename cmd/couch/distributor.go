package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"

	"github.com/go-faster/sdk/zctx"
	"go.uber.org/zap"
	"golang.org/x/time/rate"

	"github.com/go-faster/couch/internal/multicast"
	"github.com/go-faster/couch/internal/protocol"
	"github.com/go-faster/couch/internal/telemetry"
	"github.com/go-faster/couch/internal/transfer"
)

type senderOptions struct {
	interfaceName string
	rateMiB       int
}

func (o *senderOptions) flags(flags *flag.FlagSet) {
	flags.StringVar(&o.interfaceName, "interface", "", "outgoing multicast interface (default: system route)")
	flags.IntVar(&o.rateMiB, "rate", 10, "maximum UDP payload rate in MiB/s")
}

func prepare(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("couch prepare", flag.ContinueOnError)
	path := flags.String("file", "", "source file")
	groupAddr := flags.String("group", "239.255.42.99:5000", "IPv4 multicast address and port")
	fec := flags.Bool("fec", false, "add four Reed–Solomon parity packets per block of 32 chunks")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *path == "" || flags.NArg() != 0 {
		return errors.New("prepare requires -file")
	}
	group, err := netip.ParseAddrPort(*groupAddr)
	if err != nil {
		return fmt.Errorf("parse multicast address: %w", err)
	}
	f, size, err := openSource(*path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	digest, err := transfer.Hash(ctx, f)
	if err != nil {
		return fmt.Errorf("hash source: %w", err)
	}
	m, err := protocol.NewManifest(group, size, digest)
	if err != nil {
		return err
	}
	if *fec {
		m.FEC = protocol.ReedSolomon
	}
	return m.Write(os.Stdout)
}

func distribute(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("couch distributor", flag.ContinueOnError)
	path := flags.String("file", "", "source file")
	manifestPath := flags.String("manifest", "", "path to the transfer manifest")
	var sender senderOptions
	sender.flags(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *path == "" || *manifestPath == "" || flags.NArg() != 0 {
		return errors.New("distributor requires -file and -manifest")
	}
	if sender.rateMiB <= 0 {
		return errors.New("rate must be positive")
	}

	m, err := readManifest(*manifestPath)
	if err != nil {
		return err
	}
	f, err := openManifestSource(*path, m)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return sender.cast(ctx, m, f)
}

func (o senderOptions) cast(ctx context.Context, m protocol.Manifest, src io.Reader) error {
	conn, err := o.open()
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	return o.send(ctx, conn, m, nil, src, o.newLimiter(), nil)
}

func (o senderOptions) open() (*net.UDPConn, error) {
	ifi, err := interfaceByName(o.interfaceName)
	if err != nil {
		return nil, err
	}
	conn, err := multicast.OpenSender(ifi)
	if err != nil {
		return nil, fmt.Errorf("open sender: %w", err)
	}
	return conn, nil
}

func (o senderOptions) newLimiter() *rate.Limiter {
	const burst = 16 * protocol.MaxDatagramSize
	return rate.NewLimiter(rate.Limit(o.rateMiB)*(1<<20), burst)
}

func (o senderOptions) send(ctx context.Context, conn *net.UDPConn, m protocol.Manifest, protection *protocol.Protection, src io.Reader,
	limiter *rate.Limiter, count func(uint64, bool),
) error {
	defer context.AfterFunc(ctx, func() { _ = conn.Close() })()

	if err := transfer.SendProtected(ctx, m, protection, src, func(datagram []byte) error {
		if err := limiter.WaitN(ctx, len(datagram)); err != nil {
			return err
		}
		_, err := conn.WriteToUDPAddrPort(datagram, m.Group)
		return err
	}, count); err != nil {
		return err
	}
	if telemetry.From(ctx) != nil {
		zctx.From(ctx).Debug("Multicast sent", zap.Uint32("chunks", m.ChunkCount()),
			zap.Uint32("parity_packets", m.FECBlockCount()*protocol.FECParityShards))
		return nil
	}
	if m.FEC != "" {
		_, _ = fmt.Fprintf(os.Stderr, "sent %d chunks and %d parity packets to %s\n",
			m.ChunkCount(), m.FECBlockCount()*protocol.FECParityShards, m.Group)
		return nil
	}
	_, _ = fmt.Fprintf(os.Stderr, "sent %d chunks to %s\n", m.ChunkCount(), m.Group)
	return nil
}

func openManifestSource(path string, m protocol.Manifest) (*os.File, error) {
	f, size, err := openSource(path)
	if err != nil {
		return nil, err
	}
	if size != m.Size {
		_ = f.Close()
		return nil, fmt.Errorf("source size %d differs from manifest size %d", size, m.Size)
	}
	return f, nil
}

func openSource(path string) (*os.File, int64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, 0, err
	}
	if !info.Mode().IsRegular() {
		return nil, 0, fmt.Errorf("source %q must be a regular file", path)
	}
	f, err := os.Open(path) // #nosec G304 -- The operator explicitly supplies the source path.
	if err != nil {
		return nil, 0, err
	}
	return f, info.Size(), nil
}
