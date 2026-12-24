package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"os"
	"time"

	"github.com/go-faster/couch/internal/fleet"
	"github.com/go-faster/couch/internal/mtls"
	"github.com/go-faster/couch/internal/protocol"
)

type fleetOptions struct {
	file    string
	network string
	ingress uint64
}

func (o *fleetOptions) flags(flags *flag.FlagSet) {
	flags.StringVar(&o.file, "fleet-policy", "", "JSON node grants and placement for an mTLS fleet")
	flags.StringVar(&o.network, "network", "default", "multicast network context for fleet probes")
	flags.Uint64Var(&o.ingress, "ingress-bps", 0, "source ingress capacity in bits per second")
}

type distributorFleet struct {
	registry *fleet.Registry
	id       string
	roles    fleet.Roles
}

func (o fleetOptions) configure(tlsConfig *tls.Config, sender senderOptions) (*distributorFleet, error) {
	if o.file == "" {
		return nil, nil
	}
	id, err := mtls.DistributorID(tlsConfig)
	if err != nil {
		return nil, err
	}
	if sender.interfaceName == "" {
		return nil, errors.New("fleet requires an explicit sender -interface")
	}
	if sender.rateMiB <= 0 || uint64(sender.rateMiB) > ^uint64(0)>>23 {
		return nil, errors.New("invalid fleet sender rate")
	}
	file, err := os.Open(o.file) // #nosec G304 -- Explicit operator-supplied policy.
	if err != nil {
		return nil, fmt.Errorf("open fleet policy: %w", err)
	}
	defer func() { _ = file.Close() }()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	var grants map[string]fleet.Grant
	if err := decoder.Decode(&grants); err != nil || decoder.Decode(new(any)) != io.EOF {
		return nil, errors.New("invalid fleet policy")
	}
	roles := grants[id].Roles
	// A receiver sharing this ID reports its own interface and capacity.
	roles.Receive = false
	source := fleet.Capability{
		Roles: roles, Network: o.network, Interface: sender.interfaceName,
		Ingress: fleet.Capacity{BitsPerSecond: o.ingress, Slots: 1},
		Egress:  fleet.Capacity{BitsPerSecond: uint64(sender.rateMiB) * 8 << 20, Slots: 1}, // #nosec G115 -- Rate is positive.
	}
	registry, err := fleet.New(grants, id, source)
	if err != nil {
		return nil, err
	}
	return &distributorFleet{registry: registry, id: id, roles: roles}, nil
}

func (d *imageDelivery) probe(ctx context.Context, timeout time.Duration, group netip.AddrPort, send func(context.Context, protocol.Probe) error) error {
	f := d.fleet
	if f == nil {
		return d.channel.Run(ctx, timeout, send)
	}
	probe, ok := f.registry.BeginProbe(time.Now(), f.id, group)
	if !ok {
		return d.channel.Run(ctx, 0, send)
	}
	err := d.channel.Run(ctx, timeout, func(ctx context.Context, packet protocol.Probe) error {
		if !f.registry.Allow(time.Now(), &probe) {
			return errors.New("fleet probe rate exceeded")
		}
		return send(ctx, packet)
	})
	if err == nil {
		f.registry.Observe(time.Now(), probe, d.channel.PathResults())
	}
	return err
}

func (f *distributorFleet) authorize(reqAgents []string, acquire bool) error {
	if f == nil {
		return nil
	}
	if acquire && !f.roles.Acquire {
		return errors.New("distributor is not authorized to acquire registry content")
	}
	for _, id := range reqAgents {
		if !f.registry.GrantFor(id).Roles.Receive {
			return fmt.Errorf("node %q is not authorized to receive", id)
		}
	}
	return nil
}
