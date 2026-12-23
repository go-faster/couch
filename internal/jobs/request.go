package jobs

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/containerd/platforms"

	"github.com/go-faster/couch/internal/coordinator"
)

const maxRequestSize = 16 << 10

// Request identifies an image and the agents that should receive it.
type Request struct {
	Image    string   `json:"image"`
	Platform string   `json:"platform"`
	Agents   []string `json:"agents"`
	Registry bool     `json:"registry,omitempty"`
}

func readRequest(r io.Reader) (Request, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxRequestSize+1))
	if err != nil {
		return Request{}, err
	}
	if len(data) > maxRequestSize {
		return Request{}, errors.New("job request exceeds size limit")
	}
	var req Request
	if err := json.Unmarshal(data, &req); err != nil {
		return Request{}, err
	}
	if err := req.validate(); err != nil {
		return Request{}, err
	}
	return req, nil
}

func (r Request) validate() error {
	if strings.TrimSpace(r.Image) == "" || !strings.Contains(r.Platform, "/") {
		return errors.New("image and platform (os/arch) are required")
	}
	if _, err := platforms.Parse(r.Platform); err != nil {
		return fmt.Errorf("invalid platform: %w", err)
	}
	return coordinator.ValidateAgents(r.Agents)
}
