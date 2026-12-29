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
	Name          string
	MediaType     string
	Transfers     []protocol.Manifest
	ProbeID       protocol.TransferID
	Registrations []Registration
}

// Registration links an image name to its manifest in a shared transfer plan.
type Registration struct {
	Name      string `json:"name"`
	MediaType string `json:"media_type"`
	Index     int    `json:"index"`
}

type wirePlan struct {
	Version       int               `json:"version"`
	Name          string            `json:"name"`
	MediaType     string            `json:"media_type"`
	Transfers     []json.RawMessage `json:"transfers"`
	ProbeID       string            `json:"probe_id,omitempty"`
	Registrations []Registration    `json:"registrations,omitempty"`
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
	return p.target(len(p.Transfers)-1, p.MediaType)
}

func (p Plan) target(index int, mediaType string) ocispec.Descriptor {
	last := p.Transfers[index]
	return ocispec.Descriptor{
		Digest:    digest.NewDigestFromBytes(digest.SHA256, last.Digest[:]),
		Size:      last.Size,
		MediaType: mediaType,
	}
}

// Register applies the registrations for one completed manifest. A v1
// single-image plan registers its final transfer.
func (p Plan) Register(index int, register func(string, ocispec.Descriptor) error) error {
	if len(p.Registrations) == 0 && index == len(p.Transfers)-1 {
		return register(p.Name, p.Target())
	}
	var result error
	for _, image := range p.Registrations {
		if image.Index == index {
			result = errors.Join(result, register(image.Name, p.target(index, image.MediaType)))
		}
	}
	return result
}

// Write serializes a plan using the ordinary transfer manifest format.
func (p Plan) Write(w io.Writer) error {
	if err := p.validate(); err != nil {
		return err
	}
	wire := wirePlan{
		Version:       version,
		Name:          p.Name,
		MediaType:     p.MediaType,
		Registrations: p.Registrations,
		Transfers:     make([]json.RawMessage, 0, len(p.Transfers)),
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
	// The encoder omits empty registrations. Use the same representation for [] and an absent field.
	if len(wire.Registrations) > 0 {
		p.Registrations = wire.Registrations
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
	seen := make(map[string]bool)
	final := len(p.Registrations) == 0
	for _, image := range p.Registrations {
		if image.Name == "" || seen[image.Name] || !images.IsManifestType(image.MediaType) ||
			image.Index <= 0 || image.Index >= len(p.Transfers) {
			return errors.New("invalid image registration")
		}
		seen[image.Name] = true
		if image.Name == p.Name && image.Index == len(p.Transfers)-1 && image.MediaType == p.MediaType {
			final = true
		}
	}
	if !final {
		return errors.New("missing final image registration")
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
