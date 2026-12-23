package main

import (
	"context"
	"fmt"
	"io"
	"net"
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
	var conn *net.UDPConn
	defer func() {
		if conn != nil {
			_ = conn.Close()
		}
	}()
	open := func() error {
		if conn != nil {
			return nil
		}
		var err error
		conn, err = o.open()
		return err
	}
	err := s.session.RunWithProbes(ctx, wait, func(ctx context.Context, p protocol.Probe) error {
		if err := open(); err != nil {
			return err
		}
		deadline, _ := ctx.Deadline()
		if err := conn.SetWriteDeadline(deadline); err != nil {
			return err
		}
		_, err := conn.WriteToUDPAddrPort(p.AppendTo(nil), s.manifest.Group)
		return err
	}, func(ctx context.Context) error {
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
		if err := open(); err != nil {
			return err
		}
		if err := conn.SetWriteDeadline(time.Time{}); err != nil {
			return err
		}
		src, err := s.openBlob(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = src.Close() }()
		limiter := s.limiter
		if limiter == nil {
			limiter = o.newLimiter()
		}
		sent, err := o.send(ctx, conn, s.manifest, src, limiter)
		s.session.RecordMulticastBytes(sent)
		return err
	})
	if report := s.session.StatusReport(); report.FallbackOnly {
		_, _ = fmt.Fprintf(os.Stderr, "skipped multicast for %s, using HTTP fallback\n", report.TransferID)
		if report.ProbeError != "" {
			_, _ = fmt.Fprintf(os.Stderr, "multicast probe: %s\n", report.ProbeError)
		}
	}
	return err
}
