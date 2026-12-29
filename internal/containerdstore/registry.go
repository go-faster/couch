package containerdstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"slices"
	"sync"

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
	// OnResolve runs after selecting a platform manifest, before fetching layers.
	OnResolve func(string) error
	// OnGet observes a completed registry GET body, including short reads.
	// It may be called concurrently. Authentication exchanges are excluded.
	OnGet func(RegistryGET)
}

// RegistryGET describes one successful HTTP response, even if its body
// could only be partially read. Digest is empty for unresolved tag requests.
type RegistryGET struct {
	Digest digest.Digest
	Bytes  uint64
}

// FetchImage imports a selected platform under the caller's lease. It returns
// a canonical runtime reference. The optional callback counts origin body bytes read.
func (s *Store) FetchImage(ctx context.Context, registry Registry, name string, platform ocispec.Platform, count func(uint64)) (string, []ocispec.Descriptor, error) {
	image, err := s.ResolveRegistryImage(ctx, registry, name, platform, count)
	if err != nil {
		return "", nil, err
	}
	if registry.OnResolve != nil {
		if err := registry.OnResolve(image.graph.Pinned); err != nil {
			return "", nil, err
		}
	}
	for _, layer := range image.graph.Layers {
		if err := image.acquire(ctx, image.access.repository, layer); err != nil {
			return "", nil, err
		}
	}
	if err := s.RegisterImage(ctx, image.graph.Pinned, image.graph.Manifest); err != nil {
		return "", nil, fmt.Errorf("retain source image: %w", err)
	}
	return image.graph.Pinned, image.graph.Descriptors(), nil
}

// ResolveRegistryImage pins one platform under the caller's lease. Only
// metadata is loaded. The returned handle authorizes this graph's blobs.
func (s *Store) ResolveRegistryImage(ctx context.Context, registry Registry, name string, platform ocispec.Platform, count func(uint64)) (*RegistryImage, error) {
	ctx = namespaces.WithNamespace(ctx, s.namespace)
	if _, ok := leases.FromContext(ctx); !ok {
		return nil, errors.New("registry fetch requires an image lease")
	}
	named, err := reference.ParseNormalizedNamed(name)
	if err != nil {
		return nil, fmt.Errorf("invalid registry image reference: %w", err)
	}
	host := reference.Domain(named)
	if !slices.Contains(registry.Hosts, host) {
		return nil, fmt.Errorf("registry %q is not configured", host)
	}
	registry.Hosts = slices.Clone(registry.Hosts)
	transport := docker.DefaultHTTPTransport(nil)
	defer transport.CloseIdleConnections()
	authClient := &http.Client{Transport: registryTransport{base: transport, httpHost: registry.HTTPHost, auth: true}}
	client := &http.Client{Transport: registryTransport{base: transport, httpHost: registry.HTTPHost, onGet: registry.OnGet}}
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
	ctx = context.WithValue(ctx, counterKey{}, counter{count})
	resolved, root, err := resolver.Resolve(ctx, reference.TagNameOnly(named).String())
	if err != nil {
		return nil, fmt.Errorf("resolve registry image: %w", err)
	}
	if pinned, ok := named.(reference.Digested); ok && pinned.Digest() != root.Digest {
		return nil, errors.New("registry resolution changed the requested digest")
	}
	fetcher, err := resolver.Fetcher(ctx, resolved)
	if err != nil {
		return nil, fmt.Errorf("open registry fetcher: %w", err)
	}
	image := &RegistryImage{
		store: s, fetcher: fetcher, transport: transport, count: count,
		access: registryAccess{repository: named.Name(), httpHost: registry.HTTPHost, user: registry.User, password: registry.Password},
	}
	graph, err := s.selectImage(ctx, root, platform, image.load)
	if err != nil {
		return nil, err
	}
	pinned, err := reference.WithDigest(reference.TrimNamed(named), graph.Manifest.Digest)
	if err != nil {
		return nil, fmt.Errorf("pin selected manifest: %w", err)
	}
	graph.Requested = name
	graph.Pinned = pinned.String()
	image.allowed, err = graph.descriptorIndex()
	if err != nil {
		return nil, err
	}
	image.graph = graph
	return image, nil
}

type counterKey struct{}
type counter struct{ count func(uint64) }

type registryTransport struct {
	base     http.RoundTripper
	httpHost string
	auth     bool
	onGet    func(RegistryGET)
}

func (t registryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" && (req.URL.Scheme != "http" || req.URL.Host != t.httpHost) {
		return nil, errors.New("registry requests require HTTPS")
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return resp, err
	}
	c, _ := req.Context().Value(counterKey{}).(counter)
	if !t.auth && (c.count != nil || t.onGet != nil) && req.Method == http.MethodGet && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		dgst, err := digest.Parse(path.Base(req.URL.Path))
		if err != nil {
			dgst, _ = digest.Parse(resp.Header.Get("Docker-Content-Digest"))
		}
		resp.Body = &countedRegistryBody{ReadCloser: resp.Body, count: c.count, onGet: t.onGet, digest: dgst}
	}
	return resp, nil
}

type countedRegistryBody struct {
	io.ReadCloser
	count  func(uint64)
	onGet  func(RegistryGET)
	digest digest.Digest
	bytes  uint64
	once   sync.Once
}

func (b *countedRegistryBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.bytes += uint64(n)
	if b.count != nil {
		b.count(uint64(n))
	}
	return n, err
}

func (b *countedRegistryBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(func() {
		if b.onGet != nil {
			b.onGet(RegistryGET{Digest: b.digest, Bytes: b.bytes})
		}
	})
	return err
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
