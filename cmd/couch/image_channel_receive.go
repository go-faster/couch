package main

import (
	"context"
	"errors"
	"net/url"
	"slices"
	"time"

	"github.com/go-faster/sdk/zctx"

	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/imageplan"
	"github.com/go-faster/couch/internal/multicast"
	"github.com/go-faster/couch/internal/protocol"
	"github.com/go-faster/couch/internal/transfer"
)

type imageChannel struct {
	source transfer.Datagrams
	close  func()
}

// A receiver sharing the channel may be waiting for its next manifest while
// the sender casts other agents' layers. Drain those packets so they cannot
// fill the socket before a small layer arrives. Preserve an early first packet.
func (r imageReceiver) announcement(ctx context.Context, control *coordinator.Client, m protocol.Manifest, shared bool) (*protocol.Protection, error) {
	announce := func() (*protocol.Protection, error) {
		if m.Encrypted {
			return control.ProtectedManifest(ctx, m)
		}
		announced, err := control.Manifest(ctx)
		if err != nil {
			return nil, err
		}
		if announced != m {
			return nil, errors.New("image blob announcement changed")
		}
		return nil, nil
	}
	if !shared || r.channel == nil || r.channel.source == nil {
		return announce()
	}
	src := r.channel.source
	if err := src.SetReadDeadline(time.Time{}); err != nil {
		return nil, err
	}
	done := make(chan []byte, 1)
	go func() {
		var data [1 << 16]byte
		for {
			n, err := src.Read(data[:])
			if err != nil {
				done <- nil
				return
			}
			if m.MatchesPacket(data[:n]) {
				done <- slices.Clone(data[:n])
				return
			}
		}
	}()
	protection, err := announce()
	_ = src.SetReadDeadline(time.Now())
	if first := <-done; first != nil {
		if previous, ok := src.(*firstDatagram); ok {
			src = previous.Datagrams
		}
		r.channel.source = &firstDatagram{Datagrams: src, first: first}
	}
	return protection, err
}

func (o agentOptions) prepareImageChannel(ctx context.Context, address, id string, plan imageplan.Plan, store transfer.ContentStore) (*imageChannel, error) {
	endpoint, err := url.JoinPath(address, imageplan.ChannelPath)
	if err != nil {
		return nil, err
	}
	control, err := coordinator.NewClient(endpoint, id, o.httpClient)
	if err != nil {
		return nil, err
	}
	prep := coordinator.ChannelPreparation{
		Missing: make([]bool, len(plan.Transfers)), Interface: o.interfaceName, Network: o.network,
	}
	for i, m := range plan.Transfers {
		present, err := store.Has(ctx, m.Digest, m.Size)
		if err != nil {
			return nil, err
		}
		prep.Missing[i] = !present
	}
	ready := func(ctx context.Context) (bool, error) {
		return control.PrepareChannel(ctx, plan.ProbeID, prep)
	}
	disabled := &imageChannel{close: func() {}}
	if o.noMulticast || !slices.Contains(prep.Missing, true) {
		_, err := ready(ctx)
		return disabled, err
	}

	ifi, err := interfaceByName(o.interfaceName)
	if err != nil {
		return nil, err
	}
	group := plan.Transfers[0].Group
	conn, err := multicast.Listen(group, ifi)
	if err != nil {
		zctx.From(ctx).Warn("Multicast join failed, using HTTP fallback")
		_, err := ready(ctx)
		return disabled, err
	}
	prep.Joined = true
	src, err := awaitMulticast(ctx, control, plan.ProbeID, conn, ready)
	if err != nil || src == nil {
		_ = conn.Close()
		if err == nil {
			zctx.From(ctx).Info("Using HTTP fallback for image")
		}
		return disabled, err
	}
	return &imageChannel{source: src, close: func() { _ = conn.Close() }}, nil
}
