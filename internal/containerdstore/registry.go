package containerdstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"

	"github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/core/leases"
	"github.com/containerd/containerd/v2/core/remotes/docker"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/distribution/reference"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

// Registry configures the origins a distributor may pull from.
type Registry struct {
	Hosts    []string
	HTTPHost string
	User     string
	Password string
}

// FetchImage imports a selected platform under the caller's lease. It returns
// a canonical runtime reference. The optional callback counts origin body bytes read.
func (s *Store) FetchImage(ctx context.Context, registry Registry, name string, platform ocispec.Platform, count func(uint64)) (string, []ocispec.Descriptor, error) {
	ctx = namespaces.WithNamespace(ctx, s.namespace)
	lease, ok := leases.FromContext(ctx)
	if !ok {
		return "", nil, errors.New("registry fetch requires an image lease")
	}
	named, err := reference.ParseNormalizedNamed(name)
	if err != nil {
		return "", nil, fmt.Errorf("invalid registry image reference: %w", err)
	}
	host := reference.Domain(named)
	if !slices.Contains(registry.Hosts, host) {
		return "", nil, fmt.Errorf("registry %q is not configured", host)
	}
	name = reference.TagNameOnly(named).String()
	transport := docker.DefaultHTTPTransport(nil)
	defer transport.CloseIdleConnections()
	authClient := &http.Client{Transport: registryTransport{base: transport, httpHost: registry.HTTPHost}}
	client := &http.Client{Transport: registryTransport{base: transport, httpHost: registry.HTTPHost, count: count}}
	hosts := docker.ConfigureDefaultRegistries(
		docker.WithClient(client),
		docker.WithAuthorizer(docker.NewDockerAuthorizer(
			docker.WithAuthClient(authClient),
			docker.WithAuthCreds(registry.credentials),
		)),
		docker.WithPlainHTTP(func(host string) (bool, error) {
			return host == registry.HTTPHost, nil
		}),
	)
	resolver := docker.NewResolver(docker.ResolverOptions{Hosts: hosts})
	resolved, root, err := resolver.Resolve(ctx, name)
	if err != nil {
		return "", nil, fmt.Errorf("resolve registry image: %w", err)
	}
	if pinned, ok := named.(reference.Digested); ok && pinned.Digest() != root.Digest {
		return "", nil, errors.New("registry resolution changed the requested digest")
	}
	fetcher, err := resolver.Fetcher(ctx, resolved)
	if err != nil {
		return "", nil, fmt.Errorf("open registry fetcher: %w", err)
	}
	load := func(ctx context.Context, desc ocispec.Descriptor) error {
		if err := desc.Digest.Validate(); err != nil || desc.Digest.Algorithm() != digest.SHA256 || desc.Size < 0 || desc.Size == math.MaxInt64 {
			return fmt.Errorf("invalid Couch descriptor %q (size %d)", desc.Digest, desc.Size)
		}
		if desc.Size > 16<<20 && (images.IsIndexType(desc.MediaType) || images.IsManifestType(desc.MediaType) || images.IsKnownConfig(desc.MediaType)) {
			return fmt.Errorf("registry metadata %s exceeds size limit", desc.Digest)
		}
		present, err := s.has(ctx, desc.Digest, desc.Size)
		if err != nil || present {
			return err
		}
		// Fetch all bytes from the configured repository.
		desc.URLs = nil
		blob, err := fetcher.Fetch(ctx, desc)
		if err != nil {
			return fmt.Errorf("fetch registry blob %s: %w", desc.Digest, err)
		}
		defer func() { _ = blob.Close() }()
		src := io.LimitReader(blob, desc.Size+1)
		return s.writeBlob(ctx, desc, "couch-"+lease+"-"+desc.Digest.Encoded(), src)
	}
	blobs, err := s.selectImage(ctx, root, platform, load)
	if err != nil {
		return "", nil, err
	}
	target := blobs[len(blobs)-1]
	pinned, err := reference.WithDigest(reference.TrimNamed(named), target.Digest)
	if err != nil {
		return "", nil, fmt.Errorf("pin selected manifest: %w", err)
	}
	if err := s.RegisterImage(ctx, pinned.String(), target); err != nil {
		return "", nil, fmt.Errorf("retain source image: %w", err)
	}
	return pinned.String(), blobs, nil
}

type registryTransport struct {
	base     http.RoundTripper
	httpHost string
	count    func(uint64)
}

func (t registryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" && (req.URL.Scheme != "http" || req.URL.Host != t.httpHost) {
		return nil, errors.New("registry requests require HTTPS")
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return resp, err
	}
	if t.count != nil && req.Method == http.MethodGet && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		resp.Body = &countedRegistryBody{ReadCloser: resp.Body, count: t.count}
	}
	return resp, nil
}

type countedRegistryBody struct {
	io.ReadCloser
	count func(uint64)
}

func (b *countedRegistryBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.count(uint64(n))
	return n, err
}

func (r Registry) credentials(host string) (user, password string, err error) {
	if len(r.Hosts) != 1 || r.User == "" {
		return "", "", nil
	}
	configured := r.Hosts[0]
	if configured == "docker.io" {
		configured = "registry-1.docker.io"
	}
	if host != configured {
		return "", "", nil
	}
	return r.User, r.Password, nil
}
