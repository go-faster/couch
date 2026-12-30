package mtls

import (
	"context"
	"crypto"
	"crypto/tls"
	"net"
	"net/http"
	"sync/atomic"
)

// Server selects the current certificate and client roots at each handshake.
func (f Files) Server() (*tls.Config, error) {
	r, err := f.open(true)
	if err != nil {
		return nil, err
	}
	cfg := r.config.Clone()
	cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		current := r.current()
		if conn, ok := hello.Conn.(*connection); ok {
			conn.cert.Store(&current.Certificates[0])
		}
		return current, nil
	}
	return cfg, nil
}

type connection struct {
	net.Conn
	cert atomic.Pointer[tls.Certificate]
}

type listener struct{ net.Listener }

func (l listener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &connection{Conn: conn}, nil
}

type connectionKey struct{}

// Listen associates each HTTP connection with its negotiated server key.
// HTTP/2 streams on older connections continue to use their original key.
func Listen(server *http.Server, raw net.Listener, config *tls.Config) net.Listener {
	server.ConnContext = func(ctx context.Context, conn net.Conn) context.Context {
		c := conn.(*tls.Conn).NetConn().(*connection)
		return context.WithValue(ctx, connectionKey{}, c)
	}
	return tls.NewListener(listener{raw}, config)
}

// Signer returns the key used to authenticate this HTTP connection.
func Signer(ctx context.Context) crypto.Signer {
	conn, ok := ctx.Value(connectionKey{}).(*connection)
	if !ok {
		return nil
	}
	cert := conn.cert.Load()
	if cert == nil {
		return nil
	}
	signer, _ := cert.PrivateKey.(crypto.Signer)
	return signer
}
