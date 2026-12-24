package main

import (
	"context"
	"errors"
	"time"

	"github.com/go-faster/sdk/zctx"

	"github.com/go-faster/couch/internal/fleet"
)

// Keep the report fresh while a long-running transfer suspends job polling.
func (o agentOptions) startHeartbeat(ctx context.Context, address, id string) (func(), error) {
	capability := fleet.Capability{
		Roles: fleet.Roles{Receive: true}, Interface: o.interfaceName, Network: o.network,
		NoMulticast: o.noMulticast,
		Ingress:     fleet.Capacity{BitsPerSecond: o.ingress, Slots: 1},
	}
	if capability.Interface == "" {
		capability.Interface = "system"
	}
	report := func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return fleet.Report(ctx, o.httpClient, address, id, capability)
	}
	if err := report(ctx); errors.Is(err, fleet.ErrDenied) {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := report(ctx); err != nil && ctx.Err() == nil {
					zctx.From(ctx).Warn("Fleet report failed")
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}, nil
}
