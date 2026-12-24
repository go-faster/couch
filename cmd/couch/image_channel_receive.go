package main

import (
	"context"
	"net/url"
	"slices"

	"github.com/go-faster/sdk/zctx"

	"github.com/go-faster/couch/internal/coordinator"
	"github.com/go-faster/couch/internal/imageplan"
	"github.com/go-faster/couch/internal/multicast"
	"github.com/go-faster/couch/internal/transfer"
)

type imageChannel struct {
	source transfer.Datagrams
	close  func()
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
