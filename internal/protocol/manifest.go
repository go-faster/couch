package protocol

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/netip"
)

const (
	maxManifestSize = 4 << 10
	maxBlobSize     = int64(math.MaxUint32) * ChunkSize
)

// Manifest describes a single blob and its multicast session.
type Manifest struct {
	TransferID TransferID
	Group      netip.AddrPort
	Size       int64
	Digest     [sha256.Size]byte
	FEC        string
}

type manifestJSON struct {
	Version    int            `json:"version"`
	TransferID string         `json:"transfer_id"`
	Group      netip.AddrPort `json:"group"`
	Size       *int64         `json:"size"`
	Digest     string         `json:"sha256"`
	FEC        string         `json:"fec,omitempty"`
}

// NewManifest assigns a fresh transfer ID to a blob.
func NewManifest(group netip.AddrPort, size int64, digest [sha256.Size]byte) (Manifest, error) {
	m := Manifest{Group: group, Size: size, Digest: digest}
	if err := m.validate(); err != nil {
		return Manifest{}, err
	}
	_, _ = rand.Read(m.TransferID[:])
	return m, nil
}

// Write serializes m as a JSON manifest.
func (m Manifest) Write(w io.Writer) error {
	if err := m.validate(); err != nil {
		return err
	}
	return json.NewEncoder(w).Encode(manifestJSON{
		Version:    Version,
		TransferID: hex.EncodeToString(m.TransferID[:]),
		Group:      m.Group,
		Size:       &m.Size,
		Digest:     hex.EncodeToString(m.Digest[:]),
		FEC:        m.FEC,
	})
}

// ReadManifest reads and validates a JSON manifest.
func ReadManifest(r io.Reader) (Manifest, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxManifestSize+1))
	if err != nil {
		return Manifest{}, err
	}
	if len(data) > maxManifestSize {
		return Manifest{}, errors.New("manifest exceeds size limit")
	}
	var wire manifestJSON
	if err := json.Unmarshal(data, &wire); err != nil {
		return Manifest{}, err
	}
	if wire.Version != Version {
		return Manifest{}, fmt.Errorf("unsupported manifest version %d", wire.Version)
	}
	if wire.Size == nil {
		return Manifest{}, errors.New("missing blob size")
	}

	id, err := hex.DecodeString(wire.TransferID)
	if err != nil || len(id) != transferIDSize {
		return Manifest{}, errors.New("invalid transfer ID")
	}
	digest, err := hex.DecodeString(wire.Digest)
	if err != nil || len(digest) != sha256.Size {
		return Manifest{}, errors.New("invalid SHA-256 digest")
	}
	m := Manifest{
		TransferID: TransferID(id),
		Group:      wire.Group,
		Size:       *wire.Size,
		Digest:     [sha256.Size]byte(digest),
		FEC:        wire.FEC,
	}
	if err := m.validate(); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

func (m Manifest) validate() error {
	addr := m.Group.Addr()
	if !addr.Is4() || !addr.IsMulticast() || m.Group.Port() == 0 {
		return fmt.Errorf("expected an IPv4 multicast address with a port, got %v", m.Group)
	}
	if m.Size < 0 || m.Size > maxBlobSize {
		return fmt.Errorf("blob size %d outside [0, %d]", m.Size, maxBlobSize)
	}
	if m.FEC != "" && m.FEC != ReedSolomon {
		return fmt.Errorf("unsupported FEC profile %q", m.FEC)
	}
	return nil
}

// ChunkCount returns the number of data chunks in the blob.
func (m Manifest) ChunkCount() uint32 {
	return uint32((m.Size + ChunkSize - 1) / ChunkSize)
}

// ChunkLen returns the payload length for sequence, or zero past the end.
func (m Manifest) ChunkLen(sequence uint32) int {
	remaining := m.Size - int64(sequence)*ChunkSize
	return int(max(0, min(ChunkSize, remaining)))
}
