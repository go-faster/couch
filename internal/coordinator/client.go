package coordinator

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"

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
		agent: base.JoinPath(agentsPath, agent),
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

// Ready reports a joined socket and waits for casting to start.
func (c *Client) Ready(ctx context.Context, transferID protocol.TransferID) error {
	return c.update(ctx, transferID, readyPath)
}

// Report submits the agent's terminal outcome.
func (c *Client) Report(ctx context.Context, transferID protocol.TransferID, result Result) error {
	if result != Complete && result != Failed {
		return fmt.Errorf("invalid transfer result %q", result)
	}
	return c.update(ctx, transferID, string(result))
}

func (c *Client) update(ctx context.Context, transferID protocol.TransferID, event string) error {
	endpoint := c.agent.JoinPath(transfersPath, fmt.Sprintf("%x", transferID), event)
	resp, err := c.request(ctx, http.MethodPut, endpoint)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("coordinator %s: HTTP %s", event, resp.Status)
	}
	return nil
}

func (c *Client) request(ctx context.Context, method string, endpoint *url.URL) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, endpoint.String(), http.NoBody)
	if err != nil {
		return nil, err
	}
	return c.http.Do(req)
}
