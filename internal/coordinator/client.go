package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/go-faster/couch/internal/protocol"
)

// Client coordinates one agent with an HTTP coordinator.
type Client struct {
	agent *url.URL
	http  *http.Client
}

// NewClient creates an agent control client.
func NewClient(baseURL, agent string, client *http.Client) (*Client, error) {
	if !agentName.MatchString(agent) {
		return nil, fmt.Errorf("invalid agent ID %q", agent)
	}
	base, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("parse coordinator URL: %w", err)
	}
	if base.Scheme != "http" && base.Scheme != "https" {
		return nil, errors.New("coordinator URL must use http or https")
	}
	if base.Hostname() == "" || base.User != nil || base.ForceQuery || base.RawQuery != "" || base.Fragment != "" {
		return nil, errors.New("coordinator URL must include a host and omit credentials, query, and fragment")
	}
	if client == nil {
		client = http.DefaultClient
	}
	return &Client{
		agent: base.JoinPath(agentsPath, url.PathEscape(agent)),
		http:  client,
	}, nil
}

// Manifest retrieves the current transfer parameters.
func (c *Client) Manifest(ctx context.Context) (protocol.Manifest, error) {
	resp, err := c.request(ctx, http.MethodGet, c.agent.JoinPath(manifestPath))
	if err != nil {
		return protocol.Manifest{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return protocol.Manifest{}, fmt.Errorf("coordinator manifest: HTTP %s", resp.Status)
	}
	return protocol.ReadManifest(resp.Body)
}

// ProtectedManifest verifies the sender's signed grant on the mTLS connection.
func (c *Client) ProtectedManifest(ctx context.Context, expected protocol.Manifest) (*protocol.Protection, error) {
	if c.agent.Scheme != "https" {
		return nil, errors.New("multicast grant requires HTTPS")
	}
	resp, err := c.request(ctx, http.MethodGet, c.agent.JoinPath(manifestPath))
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("coordinator grant: HTTP %s", resp.Status)
	}
	if resp.TLS == nil || len(resp.TLS.VerifiedChains) == 0 || len(resp.TLS.VerifiedChains[0]) == 0 {
		return nil, errors.New("multicast grant requires a verified server certificate")
	}
	return protocol.ReadGrant(resp.Body, expected, resp.TLS.VerifiedChains[0][0])
}

// Ready reports local preparation and returns whether to use fallback immediately.
func (c *Client) Ready(ctx context.Context, transferID protocol.TransferID) (fallbackOnly bool, err error) {
	header, err := c.update(ctx, transferID, readyPath)
	return header.Get(deliveryHeader) == deliveryFallback, err
}

// PrepareChannel reports cache inventory and group membership for the job probe.
func (c *Client) PrepareChannel(ctx context.Context, id protocol.TransferID, prep ChannelPreparation) (fallbackOnly bool, err error) {
	data, err := json.Marshal(prep)
	if err != nil {
		return false, err
	}
	header, err := c.updateBody(ctx, bytes.NewReader(data), id, readyPath)
	return header.Get(deliveryHeader) == deliveryFallback, err
}

// ReportProbe confirms that the agent received a multicast probe.
func (c *Client) ReportProbe(ctx context.Context, p protocol.Probe) error {
	_, err := c.update(ctx, p.TransferID, probePath, strconv.FormatUint(uint64(p.Sequence), 10), fmt.Sprintf("%x", p.Challenge))
	return err
}

// Report submits the agent's terminal outcome.
func (c *Client) Report(ctx context.Context, transferID protocol.TransferID, result Result) error {
	if result != Complete && result != Failed {
		return fmt.Errorf("invalid transfer result %q", result)
	}
	_, err := c.update(ctx, transferID, string(result))
	return err
}

func (c *Client) update(ctx context.Context, transferID protocol.TransferID, event string, details ...string) (http.Header, error) {
	return c.updateBody(ctx, http.NoBody, transferID, event, details...)
}

func (c *Client) updateBody(ctx context.Context, body io.Reader, transferID protocol.TransferID, event string, details ...string) (http.Header, error) {
	path := append([]string{transfersPath, fmt.Sprintf("%x", transferID), event}, details...)
	endpoint := c.agent.JoinPath(path...) // #nosec G125 -- Only fixed event names, hex identifiers and decimal sequences.
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint.String(), body)
	if err != nil {
		return nil, err
	}
	if body != http.NoBody {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNoContent {
		return nil, fmt.Errorf("coordinator %s: HTTP %s", event, resp.Status)
	}
	return resp.Header, nil
}

func (c *Client) request(ctx context.Context, method string, endpoint *url.URL) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, endpoint.String(), http.NoBody)
	if err != nil {
		return nil, err
	}
	return c.http.Do(req)
}
