package mtls

import (
	"crypto/tls"
	"errors"
	"fmt"
	"os"
	"sync"
)

type snapshot [3]os.FileInfo

func (f Files) stat() (snapshot, error) {
	var files snapshot
	for i, path := range [...]string{f.Cert, f.Key, f.CA} {
		info, err := os.Stat(path)
		if err != nil {
			return snapshot{}, fmt.Errorf("stat TLS file: %w", err)
		}
		files[i] = info
	}
	return files, nil
}

func (s snapshot) same(other snapshot) bool {
	for i, a := range s {
		b := other[i]
		if !os.SameFile(a, b) || a.Size() != b.Size() || !a.ModTime().Equal(b.ModTime()) {
			return false
		}
	}
	return true
}

// reload checks the targets of the paths, including Kubernetes Secret symlinks.
// Configurations are immutable once published to a transport or handshake.
type reload struct {
	files  Files
	server bool
	mu     sync.Mutex
	stamp  snapshot
	config *tls.Config
}

func (f Files) open(server bool) (*reload, error) {
	if f.Cert == "" || f.Key == "" || f.CA == "" {
		return nil, errors.New("TLS requires -tls-cert, -tls-key, and -tls-ca")
	}
	r := &reload{files: f, server: server}
	if err := r.update(); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *reload) update() error {
	before, err := r.files.stat()
	if err != nil {
		return err
	}
	if r.config != nil && r.stamp.same(before) {
		return nil
	}
	cfg, err := r.files.load(r.server)
	if err != nil {
		return err
	}
	after, err := r.files.stat()
	if err != nil {
		return err
	}
	if !before.same(after) {
		return errors.New("TLS files changed during reload")
	}
	if r.config != nil {
		// A distributor's fleet grants are bound to its original identity.
		old, err := certificateIdentity(r.config.Certificates[0].Leaf)
		if err == nil {
			id, err := certificateIdentity(cfg.Certificates[0].Leaf)
			if err != nil || id != old {
				return errors.New("TLS reload changed the Couch identity")
			}
		}
	}
	r.stamp, r.config = after, cfg
	return nil
}

func (r *reload) current() *tls.Config {
	r.mu.Lock()
	defer r.mu.Unlock()
	// A partially written key pair must not interrupt in-flight work.
	// Retry on the next request or handshake.
	_ = r.update()
	return r.config
}
