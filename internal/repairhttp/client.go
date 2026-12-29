package repairhttp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"github.com/go-faster/couch/internal/transfer"
)

// Client retrieves blob ranges over HTTP.
type Client struct {
	base *url.URL
	http *http.Client
}

var _ transfer.Fallback = (*Client)(nil)

// NewClient creates a fallback client for a base URL. A nil client uses http.DefaultClient.
func NewClient(baseURL string, client *http.Client) (*Client, error) {
	base, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("parse fallback URL: %w", err)
	}
	if base.Scheme != "http" && base.Scheme != "https" {
		return nil, errors.New("fallback URL must use http or https")
	}
	if base.Hostname() == "" || base.User != nil {
		return nil, errors.New("fallback URL must include a host and omit credentials")
	}
	if base.ForceQuery || base.RawQuery != "" || base.Fragment != "" {
		return nil, errors.New("fallback base URL must omit query and fragment")
	}
	if client == nil {
		client = http.DefaultClient
	}
	return &Client{base: base, http: client}, nil
}

// Fetch requests exactly one byte range from the blob endpoint.
func (c *Client) Fetch(ctx context.Context, req transfer.RangeRequest) (io.ReadCloser, error) {
	if req.Offset < 0 || req.Offset >= req.Size || req.Length <= 0 {
		return nil, errors.New("invalid fallback range")
	}
	if req.Length > req.Size-req.Offset {
		return nil, errors.New("fallback range exceeds blob size")
	}
	end := req.Offset + req.Length - 1
	endpoint := c.base.JoinPath(blobPath(req.Digest)) // #nosec G125 -- Fixed prefix and hex-encoded SHA-256 digest.
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), http.NoBody)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", req.Offset, end))
	request.Header.Set("Accept-Encoding", "identity")
	resp, err := c.http.Do(request)
	if err != nil {
		return nil, err
	}
	if err := validateResponse(resp, req, end); err != nil {
		_ = resp.Body.Close()
		return nil, err
	}
	return resp.Body, nil
}

func validateResponse(resp *http.Response, req transfer.RangeRequest, end int64) error {
	if resp.StatusCode != http.StatusPartialContent {
		return fmt.Errorf("fallback HTTP status %d, want %d", resp.StatusCode, http.StatusPartialContent)
	}
	if encoding := resp.Header.Get("Content-Encoding"); encoding != "" && encoding != "identity" {
		return fmt.Errorf("unexpected fallback content encoding %q", encoding)
	}
	want := fmt.Sprintf("bytes %d-%d/%d", req.Offset, end, req.Size)
	if got := resp.Header.Get("Content-Range"); got != want {
		return fmt.Errorf("fallback Content-Range %q, want %q", got, want)
	}
	if resp.ContentLength >= 0 && resp.ContentLength != req.Length {
		return fmt.Errorf("fallback Content-Length %d, want %d", resp.ContentLength, req.Length)
	}
	return nil
}
