package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"time"

	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/protocol"
	"github.com/go-faster/couch/internal/transfer"
)

func prepareMulticast(
	ctx context.Context,
	control *coordinator.Client,
	id protocol.TransferID,
	conn *net.UDPConn,
) transfer.Datagrams {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type preparation struct {
		fallbackOnly bool
		err          error
	}
	done := make(chan preparation, 1)
	go func() {
		fallbackOnly, err := control.Ready(ctx, id)
		_ = conn.SetReadDeadline(time.Now())
		done <- preparation{fallbackOnly: fallbackOnly, err: err}
	}()

	first, readErr := readPreparation(ctx, control, id, conn)
	if len(first) > 0 || readErr != nil {
		cancel()
	}
	result := <-done
	if err := result.err; err != nil && !errors.Is(err, context.Canceled) {
		_, _ = fmt.Fprintf(os.Stderr, "report preparation: %v\n", err)
	}
	if result.fallbackOnly {
		_, _ = fmt.Fprintf(os.Stderr, "using HTTP fallback for %x after multicast was skipped\n", id)
		return nil
	}
	// The receipt goroutine has finished touching the socket.
	_ = conn.SetReadDeadline(time.Time{})
	if len(first) == 0 {
		return conn
	}
	return &firstDatagram{UDPConn: conn, first: first}
}

func readPreparation(
	ctx context.Context,
	control *coordinator.Client,
	id protocol.TransferID,
	conn *net.UDPConn,
) ([]byte, error) {
	// Read even oversized datagrams in full to preserve boundaries.
	var datagram [1 << 16]byte
	for {
		n, err := conn.Read(datagram[:])
		if err != nil {
			return nil, err
		}
		data := datagram[:n]
		if p, err := protocol.ParseProbe(data); err == nil && p.TransferID == id {
			reportCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
			err := control.ReportProbe(reportCtx, p)
			cancel()
			if err != nil {
				_, _ = fmt.Fprintf(os.Stderr, "report multicast probe: %v\n", err)
				continue
			}
			return nil, nil
		}
		if p, err := protocol.ParsePacket(data); err == nil && p.TransferID == id {
			return slices.Clone(data), nil
		}
	}
}

type firstDatagram struct {
	*net.UDPConn
	first []byte
}

func (r *firstDatagram) Read(p []byte) (int, error) {
	if len(r.first) == 0 {
		return r.UDPConn.Read(p)
	}
	n := copy(p, r.first)
	r.first = nil
	return n, nil
}
