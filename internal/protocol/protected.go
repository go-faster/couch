package protocol

import (
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"sync/atomic"
	"time"
)

const (
	protectedVersion   = 2
	protectedData      = 4
	protectedParity    = 5
	protectionOverhead = 12 + 16 // Random nonce and authentication tag.
	maxMessages        = 1 << 32
)

// Protection binds an ephemeral group key to one signed transfer.
type Protection struct {
	manifest Manifest
	expires  time.Time
	aead     cipher.AEAD
	messages atomic.Uint64
}

func newProtection(m Manifest, expires time.Time, key []byte) (*Protection, error) {
	if !m.Encrypted || m.TransferID == (TransferID{}) || len(key) != 32 || !time.Now().Before(expires) {
		return nil, errors.New("invalid or expired protected session")
	}
	if err := m.validate(); err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return &Protection{manifest: m, expires: expires, aead: aead}, nil
}

// Expires returns the authenticated job deadline.
func (p *Protection) Expires() time.Time { return p.expires }

// Matches checks the entire manifest before using a session for a transfer.
func (p *Protection) Matches(m Manifest) bool { return p != nil && p.manifest == m }

// Seal authenticates the header and encrypts one data or parity shard.
func (p *Protection) Seal(dst []byte, packet Packet) ([]byte, error) {
	if !time.Now().Before(p.expires) || !p.valid(packet) {
		return nil, errors.New("invalid or expired protected packet")
	}
	if p.messages.Add(1) > maxMessages {
		return nil, errors.New("protected transfer exceeds the per-key packet limit")
	}
	marker := byte(protectedData)
	if packet.Parity {
		marker = protectedParity
	}
	start := len(dst)
	dst = appendHeader(dst, marker, packet.TransferID, packet.Sequence)
	// NewGCMWithRandomNonce generates the nonce and requires an empty nonce input.
	return p.aead.Seal(dst, nil, packet.Payload, dst[start:]), nil //nolint:gosec // G407
}

// MatchesPacket checks the framing of a packet before a receiver has its key.
// The receiver must still authenticate the packet before accepting any bytes.
func (m Manifest) MatchesPacket(data []byte) bool {
	if !m.Encrypted {
		packet, err := ParsePacket(data)
		return err == nil && packet.TransferID == m.TransferID
	}
	return len(data) > headerSize+protectionOverhead && len(data) <= MaxDatagramSize &&
		(data[0] == protectedData || data[0] == protectedParity) &&
		TransferID(data[1:sequenceOffset]) == m.TransferID
}

// Open authenticates a protected packet and decrypts its payload in place.
func (p *Protection) Open(data []byte) (Packet, error) {
	if !p.manifest.MatchesPacket(data) || !time.Now().Before(p.expires) {
		return Packet{}, errors.New("invalid or expired protected packet")
	}
	ciphertext := data[headerSize:]
	payload, err := p.aead.Open(ciphertext[:0], nil, ciphertext, data[:headerSize])
	if err != nil {
		return Packet{}, err
	}
	packet := Packet{
		TransferID: p.manifest.TransferID,
		Sequence:   binary.BigEndian.Uint32(data[sequenceOffset:headerSize]),
		Payload:    payload,
		Parity:     data[0] == protectedParity,
	}
	if !p.valid(packet) {
		return Packet{}, errors.New("invalid protected shard")
	}
	return packet, nil
}

func (p *Protection) valid(packet Packet) bool {
	if packet.TransferID != p.manifest.TransferID || len(packet.Payload) == 0 {
		return false
	}
	if packet.Parity {
		return packet.Sequence/FECParityShards < p.manifest.FECBlockCount() && len(packet.Payload) == p.manifest.ChunkSize()
	}
	return len(packet.Payload) == p.manifest.ChunkLen(packet.Sequence)
}
