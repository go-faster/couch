package protocol

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"time"
)

const grantLimit = 12 << 10

// A grant travels only in an authenticated, authorized mTLS response.
type grant struct {
	Manifest  json.RawMessage `json:"manifest"`
	Expires   time.Time       `json:"expires"`
	Key       []byte          `json:"key"`
	Signature []byte          `json:"signature"`
}

func (g grant) signed() []byte {
	data := []byte("couch/multicast-grant/v2\x00")
	data = g.Expires.UTC().AppendFormat(data, time.RFC3339Nano)
	data = append(data, 0)
	data = append(data, g.Key...)
	return append(data, g.Manifest...)
}

func grantAlgorithm(public crypto.PublicKey) (x509.SignatureAlgorithm, error) {
	switch public.(type) {
	case ed25519.PublicKey:
		return x509.PureEd25519, nil
	case *ecdsa.PublicKey:
		return x509.ECDSAWithSHA256, nil
	case *rsa.PublicKey:
		return x509.SHA256WithRSA, nil
	default:
		return x509.UnknownSignatureAlgorithm, errors.New("unsupported multicast signing key")
	}
}

// NewGrant creates a fresh session and a signed, secret announcement for its targets.
func NewGrant(m Manifest, expires time.Time, signer crypto.Signer) (*Protection, []byte, error) {
	p, g, err := PrepareGrant(m, expires)
	if err != nil {
		return nil, nil, err
	}
	wire, err := g.Sign(signer)
	if err != nil {
		return nil, nil, err
	}
	return p, wire, nil
}

// Grant holds one transfer's secret announcement. Sign it separately for
// each TLS peer so certificate rotation never changes the group key.
type Grant struct{ payload grant }

// PrepareGrant creates the group key once, before any agents connect.
func PrepareGrant(m Manifest, expires time.Time) (*Protection, *Grant, error) {
	var manifest bytes.Buffer
	if err := m.Write(&manifest); err != nil {
		return nil, nil, err
	}
	g := grant{Manifest: bytes.TrimSpace(manifest.Bytes()), Expires: expires.UTC(), Key: make([]byte, 32)}
	_, _ = rand.Read(g.Key)
	p, err := newProtection(m, expires, g.Key)
	if err != nil {
		return nil, nil, err
	}
	return p, &Grant{payload: g}, nil
}

// Sign returns a v2 announcement bound to the serving TLS certificate.
func (a *Grant) Sign(signer crypto.Signer) ([]byte, error) {
	if signer == nil {
		return nil, errors.New("missing multicast signing key")
	}
	algorithm, err := grantAlgorithm(signer.Public())
	if err != nil {
		return nil, err
	}
	g := a.payload
	data := g.signed()
	hash := crypto.Hash(0)
	if algorithm != x509.PureEd25519 {
		hash = crypto.SHA256
		sum := sha256.Sum256(data)
		data = sum[:]
	}
	g.Signature, err = signer.Sign(rand.Reader, data, hash)
	if err != nil {
		return nil, err
	}
	wire, err := json.Marshal(g)
	if err != nil {
		return nil, err
	}
	if len(wire) > grantLimit {
		return nil, errors.New("multicast grant exceeds size limit")
	}
	return wire, nil
}

// ReadGrant authenticates the announcement against the verified TLS peer and
// the exact manifest from the image plan before installing its group key.
func ReadGrant(r io.Reader, expected Manifest, peer *x509.Certificate) (*Protection, error) {
	if peer == nil {
		return nil, errors.New("missing verified multicast sender")
	}
	data, err := io.ReadAll(io.LimitReader(r, grantLimit+1))
	if err != nil {
		return nil, err
	}
	var g grant
	if len(data) > grantLimit || json.Unmarshal(data, &g) != nil || len(g.Key) != 32 {
		return nil, errors.New("invalid multicast grant")
	}
	algorithm, err := grantAlgorithm(peer.PublicKey)
	if err != nil {
		return nil, err
	}
	if err := peer.CheckSignature(algorithm, g.signed(), g.Signature); err != nil {
		return nil, errors.New("invalid multicast grant signature")
	}
	m, err := ReadManifest(bytes.NewReader(g.Manifest))
	if err != nil || m != expected {
		return nil, errors.New("multicast grant does not match the image plan")
	}
	return newProtection(m, g.Expires, g.Key)
}
