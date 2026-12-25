package containerdstore

import (
	"context"
	"errors"
	"fmt"

	imagesapi "github.com/containerd/containerd/api/services/images/v1"
	"github.com/containerd/containerd/api/types"
	"github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/containerd/errdefs"
	"github.com/containerd/errdefs/pkg/errgrpc"
	"github.com/containerd/platforms"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// ResolveImage finds one platform and returns its config and layers followed by
// the selected manifest. All descriptors must be present in the source.
func (s *Store) ResolveImage(ctx context.Context, name string, platform ocispec.Platform) ([]ocispec.Descriptor, error) {
	ctx = namespaces.WithNamespace(ctx, s.namespace)
	root, err := s.imageTarget(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("resolve source image %q: %w", name, err)
	}
	graph, err := s.selectImage(ctx, root, platform, s.requireBlob)
	if err != nil {
		return nil, err
	}
	for _, layer := range graph.Layers {
		if err := s.requireBlob(ctx, layer); err != nil {
			return nil, err
		}
	}
	return graph.Descriptors(), nil
}

// selectImage reads only the index, platform manifest and config.
func (s *Store) selectImage(
	ctx context.Context,
	root ocispec.Descriptor,
	platform ocispec.Platform,
	load func(context.Context, ocispec.Descriptor) error,
) (ImageGraph, error) {
	match := platforms.OnlyStrict(platform)
	indexChildren := images.FilterPlatforms(images.ChildrenHandler(s.content), match)
	var selected ImageGraph
	err := images.Walk(ctx, images.HandlerFunc(func(ctx context.Context, desc ocispec.Descriptor) ([]ocispec.Descriptor, error) {
		if selected.Manifest.Digest != "" {
			return nil, nil
		}
		switch {
		case images.IsIndexType(desc.MediaType):
			if err := load(ctx, desc); err != nil {
				return nil, err
			}
			return indexChildren.Handle(ctx, desc)
		case images.IsManifestType(desc.MediaType):
			if err := load(ctx, desc); err != nil {
				return nil, err
			}
			candidate, err := s.selectManifest(ctx, desc, match, load)
			if err != nil {
				return nil, err
			}
			selected = candidate
		}
		return nil, nil
	}), root)
	if err != nil {
		return ImageGraph{}, fmt.Errorf("read source image %s: %w", root.Digest, err)
	}
	if selected.Manifest.Digest == "" {
		return ImageGraph{}, fmt.Errorf("source image %s has no manifest for %s", root.Digest, platforms.Format(platform))
	}
	selected.Root = root
	return selected, nil
}

func (s *Store) selectManifest(ctx context.Context, target ocispec.Descriptor, match platforms.Matcher, load func(context.Context, ocispec.Descriptor) error) (ImageGraph, error) {
	children, err := images.Children(ctx, s.content, target)
	if err != nil {
		return ImageGraph{}, err
	}
	if len(children) == 0 || !images.IsKnownConfig(children[0].MediaType) {
		return ImageGraph{}, nil
	}
	if err := load(ctx, children[0]); err != nil {
		return ImageGraph{}, err
	}
	platform, err := images.ConfigPlatform(ctx, s.content, children[0])
	if err != nil {
		return ImageGraph{}, err
	}
	if !match.Match(platform) {
		return ImageGraph{}, nil
	}
	return ImageGraph{Platform: platform, Manifest: target, Config: children[0], Layers: children[1:]}, nil
}

// RegisterImage checks the selected manifest and its children, then registers
// the image name. A different image under an existing name is preserved.
func (s *Store) RegisterImage(ctx context.Context, name string, target ocispec.Descriptor) error {
	ctx = namespaces.WithNamespace(ctx, s.namespace)
	if !images.IsManifestType(target.MediaType) {
		return errors.New("image target must be a platform manifest")
	}
	if err := s.requireBlob(ctx, target); err != nil {
		return err
	}
	labelChildren := images.SetChildrenLabels(s.content, func(ctx context.Context, desc ocispec.Descriptor) ([]ocispec.Descriptor, error) {
		children, err := images.Children(ctx, s.content, desc)
		if err != nil {
			return nil, err
		}
		if len(children) == 0 || !images.IsKnownConfig(children[0].MediaType) {
			return nil, errors.New("image manifest is missing a container config")
		}
		for _, child := range children {
			if err := s.requireBlob(ctx, child); err != nil {
				return nil, err
			}
		}
		return children, nil
	})
	if _, err := labelChildren.Handle(ctx, target); err != nil {
		return fmt.Errorf("link image content: %w", err)
	}

	client := imagesapi.NewImagesClient(s.conn)
	apiTarget := &types.Descriptor{
		MediaType: target.MediaType,
		Digest:    target.Digest.String(),
		Size:      target.Size,
	}
	_, err := client.Create(ctx, &imagesapi.CreateImageRequest{Image: &imagesapi.Image{Name: name, Target: apiTarget}})
	if err == nil {
		return nil
	}
	if !errdefs.IsAlreadyExists(errgrpc.ToNative(err)) {
		return fmt.Errorf("register image %q: %w", name, err)
	}
	current, err := s.imageTarget(ctx, name)
	if err != nil {
		return fmt.Errorf("check existing image %q: %w", name, err)
	}
	if current.Digest != target.Digest {
		return fmt.Errorf("image %q already points to %s, expected %s", name, current.Digest, target.Digest)
	}
	return nil
}

func (s *Store) imageTarget(ctx context.Context, name string) (ocispec.Descriptor, error) {
	resp, err := imagesapi.NewImagesClient(s.conn).Get(ctx, &imagesapi.GetImageRequest{Name: name})
	if err != nil {
		return ocispec.Descriptor{}, errgrpc.ToNative(err)
	}
	if resp.Image == nil || resp.Image.Target == nil {
		return ocispec.Descriptor{}, errors.New("containerd image is missing its target")
	}
	target := resp.Image.Target
	return ocispec.Descriptor{
		MediaType:   target.MediaType,
		Digest:      digest.Digest(target.Digest),
		Size:        target.Size,
		Annotations: target.Annotations,
	}, nil
}

func (s *Store) requireBlob(ctx context.Context, desc ocispec.Descriptor) error {
	ok, err := s.has(ctx, desc.Digest, desc.Size)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("missing containerd blob %s", desc.Digest)
	}
	return nil
}
