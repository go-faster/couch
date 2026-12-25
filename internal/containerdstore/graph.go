package containerdstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"slices"

	"github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/core/leases"
	"github.com/containerd/containerd/v2/core/remotes"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// ImageGraph is the serializable portion of a resolved registry image.
// Root is the resolved index or manifest. Pinned names the selected manifest.
type ImageGraph struct {
	Requested string
	Pinned    string
	Platform  ocispec.Platform
	Root      ocispec.Descriptor
	Manifest  ocispec.Descriptor
	Config    ocispec.Descriptor
	Layers    []ocispec.Descriptor
}

// Descriptors returns the config, compressed layers and manifest in delivery order.
func (g ImageGraph) Descriptors() []ocispec.Descriptor {
	out := make([]ocispec.Descriptor, 0, len(g.Layers)+2)
	out = append(out, g.Config)
	out = append(out, g.Layers...)
	return append(out, g.Manifest)
}

func (g ImageGraph) descriptorIndex() (map[digest.Digest]ocispec.Descriptor, error) {
	seen := make(map[digest.Digest]ocispec.Descriptor, len(g.Layers)+2)
	for _, desc := range g.Descriptors() {
		if err := validateDescriptor(desc); err != nil {
			return nil, err
		}
		if previous, ok := seen[desc.Digest]; ok && !matches(previous, desc) {
			return nil, fmt.Errorf("conflicting image descriptor %s", desc.Digest)
		}
		seen[desc.Digest] = desc
	}
	for _, layer := range g.Layers {
		if !images.IsLayerType(layer.MediaType) {
			return nil, fmt.Errorf("invalid layer media type %q", layer.MediaType)
		}
	}
	return seen, nil
}

func validateDescriptor(desc ocispec.Descriptor) error {
	if err := desc.Digest.Validate(); err != nil || desc.Digest.Algorithm() != digest.SHA256 || desc.Size < 0 || desc.Size == math.MaxInt64 {
		return fmt.Errorf("invalid Couch descriptor %q (size %d)", desc.Digest, desc.Size)
	}
	if desc.Size > 16<<20 && (images.IsIndexType(desc.MediaType) || images.IsManifestType(desc.MediaType) || images.IsKnownConfig(desc.MediaType)) {
		return fmt.Errorf("registry metadata %s exceeds size limit", desc.Digest)
	}
	return nil
}

func matches(a, b ocispec.Descriptor) bool {
	return a.Digest == b.Digest && a.Size == b.Size && a.MediaType == b.MediaType
}

// RegistryImage keeps registry access local to the resolving store.
type RegistryImage struct {
	graph     ImageGraph
	allowed   map[digest.Digest]ocispec.Descriptor
	store     *Store
	access    registryAccess
	fetcher   remotes.Fetcher
	transport *http.Transport
	count     func(uint64)
}

// Graph returns a detached copy suitable for a planner or journal.
func (i *RegistryImage) Graph() ImageGraph {
	g := i.graph
	g.Platform.OSFeatures = slices.Clone(g.Platform.OSFeatures)
	g.Root = cloneDescriptor(g.Root)
	g.Manifest = cloneDescriptor(g.Manifest)
	g.Config = cloneDescriptor(g.Config)
	g.Layers = slices.Clone(g.Layers)
	for n := range g.Layers {
		g.Layers[n] = cloneDescriptor(g.Layers[n])
	}
	return g
}

func cloneDescriptor(d ocispec.Descriptor) ocispec.Descriptor {
	d.Annotations = maps.Clone(d.Annotations)
	d.URLs = slices.Clone(d.URLs)
	d.Data = slices.Clone(d.Data)
	if d.Platform != nil {
		p := *d.Platform
		p.OSFeatures = slices.Clone(p.OSFeatures)
		d.Platform = &p
	}
	return d
}

// FetchBlob acquires one authorized descriptor under the caller's lease.
// Scope is the caller's authorization boundary. Only compatible acquisitions
// in this store can share an in-flight download.
func (i *RegistryImage) FetchBlob(ctx context.Context, scope string, desc ocispec.Descriptor) error {
	if scope == "" {
		return errors.New("registry fetch requires an authorization scope")
	}
	if _, ok := leases.FromContext(ctx); !ok {
		return errors.New("registry fetch requires an image lease")
	}
	allowed, ok := i.allowed[desc.Digest]
	if !ok || !matches(allowed, desc) {
		return fmt.Errorf("descriptor %s is outside the selected image", desc.Digest)
	}
	return i.acquire(ctx, scope, allowed)
}

func (i *RegistryImage) load(ctx context.Context, desc ocispec.Descriptor) error {
	if err := validateDescriptor(desc); err != nil {
		return err
	}
	present, err := i.store.has(ctx, desc.Digest, desc.Size)
	if err != nil || present {
		return err
	}
	// Never follow descriptor URLs outside the configured repository.
	desc.URLs = nil
	blob, err := i.fetcher.Fetch(ctx, desc)
	if err != nil {
		return fmt.Errorf("fetch registry blob %s: %w", desc.Digest, err)
	}
	defer func() { _ = blob.Close() }()
	lease, _ := leases.FromContext(ctx)
	src := io.LimitReader(blob, desc.Size+1)
	return i.store.writeBlob(ctx, desc, "couch-"+lease+"-"+desc.Digest.Encoded(), src)
}
