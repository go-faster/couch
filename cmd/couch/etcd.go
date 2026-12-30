package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/netip"
	"net/url"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"

	"github.com/go-faster/couch/internal/mtls"
)

const (
	defaultEtcdPrefix = "/couch"
	defaultEtcdTTL    = 5
)

type etcdOptions struct {
	endpoints, prefix string
	ttl               int
	files             mtls.Files
}

func (o *etcdOptions) flags(f *flag.FlagSet) {
	f.StringVar(&o.endpoints, "etcd-endpoints", "", "comma-separated etcd client URLs for elected durable coordination")
	f.StringVar(&o.prefix, "etcd-prefix", defaultEtcdPrefix, "dedicated etcd key prefix for this coordinator")
	f.IntVar(&o.ttl, "etcd-ttl", defaultEtcdTTL, "etcd election lease TTL in seconds (3-60)")
	f.StringVar(&o.files.CA, "etcd-ca", "", "etcd CA bundle")
	f.StringVar(&o.files.Cert, "etcd-cert", "", "etcd client certificate")
	f.StringVar(&o.files.Key, "etcd-key", "", "etcd client key")
}

func (o etcdOptions) config(ctx context.Context) (clientv3.Config, error) {
	cfg := clientv3.Config{Context: ctx, Endpoints: strings.Split(o.endpoints, ","), DialTimeout: 5 * time.Second}
	for _, endpoint := range cfg.Endpoints {
		u, err := url.Parse(endpoint)
		if err != nil || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			return cfg, errors.New("expected an etcd client URL")
		}
		if u.Scheme == "https" && o.files.Enabled() {
			continue
		}
		ip, err := netip.ParseAddr(u.Hostname())
		if u.Scheme != "http" || o.files.Enabled() || err != nil || !ip.IsLoopback() {
			return cfg, errors.New("etcd requires HTTPS with -etcd-ca, -etcd-cert and -etcd-key, or HTTP on loopback")
		}
	}
	if o.files.Enabled() {
		creds, err := o.files.GRPC()
		if err != nil {
			return cfg, fmt.Errorf("load etcd TLS: %w", err)
		}
		cfg.DialOptions = append(cfg.DialOptions, grpc.WithTransportCredentials(creds))
	}
	return cfg, nil
}
