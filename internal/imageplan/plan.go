package imageplan

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"

	"github.com/containerd/containerd/v2/core/images"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"

	"github.com/go-faster/couch/internal/protocol"
)

const (
	version     = 1
	maxPlanSize = 1 << 20
)

// Plan describes the ordered blob sessions needed to register one platform
// image. The final session carries the image manifest.
type Plan struct {
	Name      string
	MediaType string
	Transfers []protocol.Manifest
	ProbeID   protocol.TransferID
}

type wirePlan struct {
	Version   int               `json:"version"`
	Name      string            `json:"name"`
	MediaType string            `json:"media_type"`
	Transfers []json.RawMessage `json:"transfers"`
	ProbeID   string            `json:"probe_id,omitempty"`
}

// New assigns a transfer ID to each unique image blob.
func New(name string, group netip.AddrPort, fec string, blobs []ocispec.Descriptor) (Plan, error) {
	if len(blobs) < 2 {
		return Plan{}, errors.New("image requires a config and a manifest")
	}
	p := Plan{
		Name:      name,
		MediaType: blobs[len(blobs)-1].MediaType,
		Transfers: make([]protocol.Manifest, 0, len(blobs)),
	}
	_, _ = rand.Read(p.ProbeID[:])
	seen := make(map[digest.Digest]int64, len(blobs))
	for i, desc := range blobs {
		if size, ok := seen[desc.Digest]; ok {
			if size != desc.Size || i == len(blobs)-1 {
				return Plan{}, fmt.Errorf("conflicting image descriptor %s", desc.Digest)
			}
			continue
		}
		seen[desc.Digest] = desc.Size
		if err := desc.Digest.Validate(); err != nil {
			return Plan{}, fmt.Errorf("invalid image digest %q: %w", desc.Digest, err)
		}
		if desc.Digest.Algorithm() != digest.SHA256 {
			return Plan{}, fmt.Errorf("unsupported image digest %s", desc.Digest)
		}
		sum, err := hex.DecodeString(desc.Digest.Encoded())
		if err != nil {
			return Plan{}, err
		}
		m, err := protocol.NewManifest(group, desc.Size, [sha256.Size]byte(sum))
		if err != nil {
			return Plan{}, err
		}
		m.FEC = fec
		p.Transfers = append(p.Transfers, m)
	}
	if err := p.validate(); err != nil {
		return Plan{}, err
	}
	return p, nil
}

// Target identifies the selected image manifest in containerd.
func (p Plan) Target() ocispec.Descriptor {
	last := p.Transfers[len(p.Transfers)-1]
	return ocispec.Descriptor{
		Digest:    digest.NewDigestFromBytes(digest.SHA256, last.Digest[:]),
		Size:      last.Size,
		MediaType: p.MediaType,
	}
}

// Write serializes a plan using the ordinary transfer manifest format.
func (p Plan) Write(w io.Writer) error {
	if err := p.validate(); err != nil {
		return err
	}
	wire := wirePlan{
		Version:   version,
		Name:      p.Name,
		MediaType: p.MediaType,
		Transfers: make([]json.RawMessage, 0, len(p.Transfers)),
	}
	if p.ProbeID != (protocol.TransferID{}) {
		wire.ProbeID = hex.EncodeToString(p.ProbeID[:])
	}
	for _, m := range p.Transfers {
		var data bytes.Buffer
		if err := m.Write(&data); err != nil {
			return err
		}
		wire.Transfers = append(wire.Transfers, data.Bytes())
	}
	data, err := json.Marshal(wire)
	if err != nil {
		return err
	}
	if len(data) > maxPlanSize {
		return errors.New("image plan exceeds size limit")
	}
	_, err = w.Write(data)
	return err
}

// Read validates an image plan and each embedded transfer manifest.
func Read(r io.Reader) (Plan, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxPlanSize+1))
	if err != nil {
		return Plan{}, err
	}
	if len(data) > maxPlanSize {
		return Plan{}, errors.New("image plan exceeds size limit")
	}
	var wire wirePlan
	if err := json.Unmarshal(data, &wire); err != nil {
		return Plan{}, err
	}
	if wire.Version != version {
		return Plan{}, fmt.Errorf("unsupported image plan version %d", wire.Version)
	}
	p := Plan{
		Name:      wire.Name,
		MediaType: wire.MediaType,
		Transfers: make([]protocol.Manifest, 0, len(wire.Transfers)),
	}
	if wire.ProbeID != "" {
		if len(wire.ProbeID) != hex.EncodedLen(len(p.ProbeID)) {
			return Plan{}, errors.New("invalid image channel probe ID")
		}
		n, err := hex.Decode(p.ProbeID[:], []byte(wire.ProbeID))
		if err != nil || n != len(p.ProbeID) || p.ProbeID == (protocol.TransferID{}) {
			return Plan{}, errors.New("invalid image channel probe ID")
		}
	}
	for _, raw := range wire.Transfers {
		m, err := protocol.ReadManifest(bytes.NewReader(raw))
		if err != nil {
			return Plan{}, fmt.Errorf("read image blob manifest: %w", err)
		}
		p.Transfers = append(p.Transfers, m)
	}
	if err := p.validate(); err != nil {
		return Plan{}, err
	}
	return p, nil
}

func (p Plan) validate() error {
	if p.Name == "" || !images.IsManifestType(p.MediaType) || len(p.Transfers) < 2 {
		return errors.New("image plan requires a name, config, and platform manifest")
	}
	ids := make(map[protocol.TransferID]struct{}, len(p.Transfers))
	digests := make(map[[sha256.Size]byte]struct{}, len(p.Transfers))
	for _, m := range p.Transfers {
		if p.ProbeID != (protocol.TransferID{}) && (m.TransferID == p.ProbeID || m.Group != p.Transfers[0].Group) {
			return errors.New("job probe requires a distinct ID and one multicast channel")
		}
		if _, ok := ids[m.TransferID]; ok {
			return fmt.Errorf("duplicate image transfer ID %x", m.TransferID)
		}
		if _, ok := digests[m.Digest]; ok {
			return fmt.Errorf("duplicate image blob digest %x", m.Digest)
		}
		ids[m.TransferID] = struct{}{}
		digests[m.Digest] = struct{}{}
	}
	return nil
}
