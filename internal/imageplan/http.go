package imageplan

import (
	"context"
	"fmt"
	"net/http"
	"net/url"

	"github.com/go-faster/couch/internal/protocol"
)

// Path is the coordinator endpoint for the image plan.
const Path = "/v1/image"

// ChannelPath scopes image job preparation and probe reports.
const ChannelPath = Path + "/channel"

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
		return Plan{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return Plan{}, fmt.Errorf("image plan: HTTP %s", resp.Status)
	}
	return Read(resp.Body)
}
