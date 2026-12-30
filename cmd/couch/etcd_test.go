package main

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/mtls"
)

func TestEtcdEndpoints(t *testing.T) {
	t.Parallel()
	for _, endpoint := range []string{
		"etcd:2379", "http://etcd:2379", "http://127.0.0.1:2379,https://etcd:2379",
		"http://127.0.0.1:2379/", "http://127.0.0.1:2379,", "http://user@127.0.0.1:2379",
	} {
		_, err := (etcdOptions{endpoints: endpoint}).config(t.Context())
		require.Error(t, err, endpoint)
	}
	cfg, err := (etcdOptions{endpoints: "http://127.0.0.1:2379,http://[::1]:2379"}).config(t.Context())
	require.NoError(t, err)
	require.Len(t, cfg.Endpoints, 2)
	_, err = (etcdOptions{endpoints: "http://127.0.0.1:2379", files: mtls.Files{CA: "ca.pem"}}).config(t.Context())
	require.Error(t, err)
}

func TestEtcdDaemonFlags(t *testing.T) {
	t.Parallel()
	const endpoint = "http://127.0.0.1:2379"
	for _, args := range [][]string{
		{"-etcd-prefix", "/test"},
		{"-etcd-endpoints", endpoint},
		{"-etcd-endpoints", endpoint, "-tls-ca", "ca.pem", "-kube-journal", "jobs"},
		{"-etcd-endpoints", endpoint, "-tls-ca", "ca.pem", "-coalesce-window", "1s"},
	} {
		require.ErrorContains(t, daemon(t.Context(), args), "require", args)
	}
}
