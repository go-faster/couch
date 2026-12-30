package mtls

import (
	"context"
	"crypto/tls"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc/credentials"
)

// GRPC supplies current credentials to every new etcd connection.
func (f Files) GRPC() (credentials.TransportCredentials, error) {
	r, err := f.open(false)
	if err != nil {
		return nil, err
	}
	return &clientCredentials{TransportCredentials: credentials.NewTLS(r.config), reload: r}, nil
}

type clientCredentials struct {
	credentials.TransportCredentials
	reload     *reload
	serverName string
}

func (c *clientCredentials) Clone() credentials.TransportCredentials {
	return &clientCredentials{TransportCredentials: c.TransportCredentials.Clone(), reload: c.reload, serverName: c.serverName}
}

func (c *clientCredentials) OverrideServerName(name string) error {
	c.serverName = name
	return nil
}

func (c *clientCredentials) ClientHandshake(ctx context.Context, authority string, raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	current := c.reload.current()
	cfg := current.Clone()
	cfg.ServerName = c.serverName
	conn, info, err := credentials.NewTLS(cfg).ClientHandshake(ctx, authority, raw)
	if err != nil {
		return nil, nil, err
	}
	watched := &grpcConn{Conn: conn, done: make(chan struct{})}
	go watched.watch(c.reload, current)
	return watched, info, nil
}

// etcd's watch and keepalive streams can hold a connection indefinitely.
// Closing an obsolete transport lets gRPC reconnect with the new credentials.
type grpcConn struct {
	net.Conn
	once sync.Once
	done chan struct{}
}

func (c *grpcConn) Close() error {
	c.once.Do(func() { close(c.done) })
	return c.Conn.Close()
}

func (c *grpcConn) watch(r *reload, current *tls.Config) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-ticker.C:
			if r.current() != current {
				_ = c.Close()
				return
			}
		}
	}
}
