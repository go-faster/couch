package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"time"

	"golang.org/x/time/rate"

	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/protocol"
)

type sessionSend struct {
	session  *coordinator.Session
	manifest protocol.Manifest
	openBlob func(context.Context) (io.ReadCloser, error)
	limiter  *rate.Limiter
}

func (o senderOptions) runSession(ctx context.Context, wait coordinator.Deadlines, s sessionSend) error {
	socket := multicastSender{options: o, group: s.manifest.Group}
	defer socket.close()
	err := s.session.RunWithProbes(ctx, wait, socket.probe, func(ctx context.Context) error {
		report := s.session.StatusReport()
		var prepared, reached int
		for _, agent := range report.Agents {
			if agent.Prepared {
				prepared++
			}
			if agent.ProbeReceived {
				reached++
			}
		}
		_, _ = fmt.Fprintf(os.Stderr, "starting multicast with %d of %d agents prepared, %d confirmed\n",
			prepared, len(report.Agents), reached)
		if report.ProbeError != "" {
			_, _ = fmt.Fprintf(os.Stderr, "multicast probe: %s\n", report.ProbeError)
		}
		return socket.cast(ctx, s)
	})
	if report := s.session.StatusReport(); report.FallbackOnly {
		_, _ = fmt.Fprintf(os.Stderr, "skipped multicast for %s, using HTTP fallback\n", report.TransferID)
		if report.ProbeError != "" {
			_, _ = fmt.Fprintf(os.Stderr, "multicast probe: %s\n", report.ProbeError)
		}
	}
	return err
}

type multicastSender struct {
	options senderOptions
	group   netip.AddrPort
	conn    *net.UDPConn
}

func (s *multicastSender) open() error {
	if s.conn != nil {
		return nil
	}
	var err error
	s.conn, err = s.options.open()
	return err
}

func (s *multicastSender) close() {
	if s.conn != nil {
		_ = s.conn.Close()
	}
}

func (s *multicastSender) probe(ctx context.Context, p protocol.Probe) error {
	if err := s.open(); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	if err := s.conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	_, err := s.conn.WriteToUDPAddrPort(p.AppendTo(nil), s.group)
	return err
}

func (s *multicastSender) cast(ctx context.Context, blob sessionSend) error {
	if err := s.open(); err != nil {
		return err
	}
	if err := s.conn.SetWriteDeadline(time.Time{}); err != nil {
		return err
	}
	src, err := blob.openBlob(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }()
	limiter := blob.limiter
	if limiter == nil {
		limiter = s.options.newLimiter()
	}
	return s.options.send(ctx, s.conn, blob.manifest, blob.session.Protection(), src, limiter, blob.session.RecordMulticastBytes)
}
