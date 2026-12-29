package protocol

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"math"
	"net/netip"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func testManifest(t testing.TB) Manifest {
	t.Helper()
	m, err := NewManifest(netip.MustParseAddrPort("239.255.42.99:5000"), 4096, sha256.Sum256(nil))
	require.NoError(t, err)
	m.Encrypted = true
	m.FEC = ReedSolomon
	return m
}

func testGrant(t testing.TB, m Manifest) (*Protection, []byte, *x509.Certificate) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	p, data, err := NewGrant(m, time.Now().Add(time.Minute), private)
	require.NoError(t, err)
	return p, data, &x509.Certificate{PublicKey: public}
}

func TestGrant(t *testing.T) {
	t.Parallel()

	m := testManifest(t)
	_, data, peer := testGrant(t, m)
	var original grant
	require.NoError(t, json.Unmarshal(data, &original))
	for _, tt := range []struct {
		name   string
		tamper func(*grant)
	}{
		{"key", func(g *grant) { g.Key[0] ^= 1 }},
		{"signature", func(g *grant) { g.Signature[0] ^= 1 }},
		{"expiry", func(g *grant) { g.Expires = g.Expires.Add(time.Second) }},
		{"manifest", func(g *grant) { g.Manifest = bytes.Replace(g.Manifest, []byte("4096"), []byte("4097"), 1) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var edited grant
			require.NoError(t, json.Unmarshal(data, &edited))
			tt.tamper(&edited)
			wire, err := json.Marshal(edited)
			require.NoError(t, err)
			_, err = ReadGrant(bytes.NewReader(wire), m, peer)
			require.ErrorContains(t, err, "signature")
		})
	}
	_, _, other := testGrant(t, m)
	_, err := ReadGrant(bytes.NewReader(data), m, other)
	require.ErrorContains(t, err, "signature")
	_, err = ReadGrant(bytes.NewReader(data), m, nil)
	require.Error(t, err)
	for _, tt := range []struct {
		name   string
		change func(*Manifest)
	}{
		{"transfer", func(m *Manifest) { m.TransferID[0] ^= 1 }},
		{"group", func(m *Manifest) { m.Group = netip.MustParseAddrPort("239.255.42.99:5001") }},
		{"digest", func(m *Manifest) { m.Digest[0] ^= 1 }},
		{"size", func(m *Manifest) { m.Size++ }},
		{"FEC", func(m *Manifest) { m.FEC = "" }},
		{"downgrade", func(m *Manifest) { m.Encrypted = false }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			expected := m
			tt.change(&expected)
			_, err := ReadGrant(bytes.NewReader(data), expected, peer)
			require.ErrorContains(t, err, "image plan")
		})
	}
	p, err := ReadGrant(bytes.NewReader(data), m, peer)
	require.NoError(t, err)
	require.True(t, p.Expires().Equal(original.Expires))
}

func TestGrantAlgorithms(t *testing.T) {
	t.Parallel()

	ec, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	for name, signer := range map[string]crypto.Signer{"ECDSA": ec, "RSA": rsaKey} {
		t.Run(name, func(t *testing.T) {
			m := testManifest(t)
			_, data, err := NewGrant(m, time.Now().Add(time.Minute), signer)
			require.NoError(t, err)
			_, err = ReadGrant(bytes.NewReader(data), m, &x509.Certificate{PublicKey: signer.Public()})
			require.NoError(t, err)
		})
	}
}

func TestProtectedPacket(t *testing.T) {
	t.Parallel()

	m := testManifest(t)
	sender, data, peer := testGrant(t, m)
	receiver, err := ReadGrant(bytes.NewReader(data), m, peer)
	require.NoError(t, err)
	packet := Packet{TransferID: m.TransferID, Payload: bytes.Repeat([]byte{0xab}, m.ChunkSize())}
	first, err := sender.Seal(nil, packet)
	require.NoError(t, err)
	require.Len(t, first, MaxDatagramSize)
	require.False(t, bytes.Contains(first, packet.Payload))
	second, err := sender.Seal(nil, packet)
	require.NoError(t, err)
	require.NotEqual(t, first, second)
	_, err = ParsePacket(first)
	require.Error(t, err)
	_, err = receiver.Open(packet.AppendTo(nil))
	require.Error(t, err)
	for name, pos := range map[string]int{
		"marker": 0, "transfer": 1, "sequence": sequenceOffset, "nonce": headerSize,
		"ciphertext": headerSize + 12, "tag": len(first) - 1,
	} {
		t.Run(name, func(t *testing.T) {
			modified := slices.Clone(first)
			modified[pos] ^= 1
			_, err := receiver.Open(modified)
			require.Error(t, err)
		})
	}
	_, err = receiver.Open(slices.Clone(first[:len(first)-1]))
	require.Error(t, err)
	other, _, _ := testGrant(t, m)
	_, err = other.Open(slices.Clone(first))
	require.Error(t, err)
	got, err := receiver.Open(first)
	require.NoError(t, err)
	require.Equal(t, packet, got)
}

func TestProtectedExpiry(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		m := testManifest(t)
		sender, data, peer := testGrant(t, m)
		packet := Packet{TransferID: m.TransferID, Payload: make([]byte, m.ChunkSize())}
		wire, err := sender.Seal(nil, packet)
		require.NoError(t, err)
		time.Sleep(time.Minute)
		_, err = sender.Seal(nil, packet)
		require.ErrorContains(t, err, "expired")
		_, err = sender.Open(wire)
		require.ErrorContains(t, err, "expired")
		_, err = ReadGrant(bytes.NewReader(data), m, peer)
		require.ErrorContains(t, err, "expired")
	})
}

func TestProtectedPacketLimit(t *testing.T) {
	t.Parallel()

	m := testManifest(t)
	m.Size = int64(math.MaxUint32) * int64(m.ChunkSize())
	require.ErrorContains(t, m.Write(&bytes.Buffer{}), "per-key packet limit")
	m.FEC = ""
	require.NoError(t, m.Write(&bytes.Buffer{}))
	m.Size++
	require.Error(t, m.Write(&bytes.Buffer{}))
}

func FuzzProtectedPacket(f *testing.F) {
	m := testManifest(f)
	p, grant, peer := testGrant(f, m)
	packet := Packet{TransferID: m.TransferID, Payload: make([]byte, m.ChunkSize())}
	wire, err := p.Seal(nil, packet)
	require.NoError(f, err)
	f.Add(grant, wire)
	f.Add([]byte{}, []byte{})
	f.Add(grant, wire[:headerSize])
	f.Add(grant, packet.AppendTo(nil))
	f.Fuzz(func(t *testing.T, data, datagram []byte) {
		receiver, err := ReadGrant(bytes.NewReader(data), m, peer)
		if err != nil {
			return
		}
		got, err := receiver.Open(datagram)
		if err == nil {
			require.True(t, receiver.valid(got))
		}
	})
}
