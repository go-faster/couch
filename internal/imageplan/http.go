package imageplan

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"github.com/go-faster/couch/internal/protocol"
)

// Path is the coordinator endpoint for the image plan.
const Path = "/v1/image"

// ChannelPath scopes image job preparation and probe reports.
const ChannelPath = Path + "/channel"

// ErrUnavailable signals a transient failure before receiving an image plan.
var ErrUnavailable = errors.New("image plan unavailable")

// TransferPath scopes the existing control and repair endpoints to one blob.
func TransferPath(id protocol.TransferID) string {
	return fmt.Sprintf("%s/transfers/%x", Path, id)
}

// Fetch reads the plan from an image coordinator.
func Fetch(ctx context.Context, base string, client *http.Client) (Plan, error) {
	endpoint, err := url.JoinPath(base, Path)
	if err != nil {
		return Plan{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, http.NoBody)
	if err != nil {
		return Plan{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return Plan{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode >= http.StatusInternalServerError {
			return Plan{}, fmt.Errorf("%w: HTTP %s", ErrUnavailable, resp.Status)
		}
		return Plan{}, fmt.Errorf("image plan: HTTP %s", resp.Status)
	}
	plan, err := Read(resp.Body)
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return Plan{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	return plan, err
}
