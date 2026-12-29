package jobs

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/go-faster/couch/internal/mtls"
)

// Client submits jobs and retrieves status and agent offers.
type Client struct{ HTTP *http.Client }

// ErrUnauthorized means the coordinator rejected the caller's identity.
var ErrUnauthorized = errors.New("coordinator authorization failed")

// ErrJobNotFound means the coordinator no longer has the requested job.
var ErrJobNotFound = errors.New("get job status: HTTP 404")

// Submit queues a job and returns its status URL.
func (c Client) Submit(ctx context.Context, address string, req Request) (string, error) {
	return c.SubmitWithKey(ctx, address, req, rand.Text())
}

// SubmitWithKey allows the caller to retry a lost response with the same key.
func (c Client) SubmitWithKey(ctx context.Context, address string, req Request, key string) (string, error) {
	id, err := c.SubmitID(ctx, address, req, key)
	if err != nil {
		return "", err
	}
	return JobURL(address, id)
}

// SubmitID returns the durable job ID for a keyed submission.
func (c Client) SubmitID(ctx context.Context, address string, req Request, key string) (string, error) {
	if !validKey.MatchString(key) {
		return "", errInvalidKey
	}
	if err := req.validate(); err != nil {
		return "", err
	}
	data, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	endpoint, err := url.JoinPath(address, jobsPath)
	if err != nil {
		return "", err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return "", err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", key)
	propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(request.Header))
	resp, err := c.HTTP.Do(request)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusAccepted {
		return "", responseError("submit job", resp)
	}
	var job submittedJob
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&job); err != nil {
		return "", fmt.Errorf("decode job ID: %w", err)
	}
	if job.ID == "" {
		return "", errors.New("coordinator returned an empty job ID")
	}
	if !mtls.ValidID(job.ID) {
		return "", errors.New("coordinator returned an invalid job ID")
	}
	return job.ID, nil
}

// DeliveryURL is the base URL for the agent control and repair endpoints.
func DeliveryURL(jobURL string) (string, error) {
	return url.JoinPath(jobURL, deliveryPath)
}

func (c Client) getStatus(ctx context.Context, jobURL string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, jobURL, http.NoBody)
	if err != nil {
		return nil, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode == http.StatusNotFound {
			return nil, ErrJobNotFound
		}
		return nil, responseError("get job status", resp)
	}
	return resp.Body, nil
}

// Status returns the current job state from the configured coordinator.
func (c Client) Status(ctx context.Context, address, id string) (Status, error) {
	jobURL, err := JobURL(address, id)
	if err != nil {
		return Status{}, err
	}
	body, err := c.getStatus(ctx, jobURL)
	if err != nil {
		return Status{}, err
	}
	defer func() { _ = body.Close() }()
	var status Status
	if err := json.NewDecoder(body).Decode(&status); err != nil {
		return Status{}, fmt.Errorf("decode job status: %w", err)
	}
	if status.ID != id {
		return Status{}, errors.New("coordinator returned a different job")
	}
	return status, nil
}

// WriteStatus writes the daemon's JSON job status.
func (c Client) WriteStatus(ctx context.Context, jobURL string, dst io.Writer) error {
	body, err := c.getStatus(ctx, jobURL)
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()
	_, err = io.Copy(dst, body)
	return err
}

// Cancel removes one subscriber from a shared image job.
func (c Client) Cancel(ctx context.Context, jobURL string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, jobURL, http.NoBody)
	if err != nil {
		return err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNoContent {
		return responseError("cancel job", resp)
	}
	return nil
}

// Next returns the active job for an agent, excluding the previous attempt.
func (c Client) Next(ctx context.Context, address, agent, after string) (Offer, error) {
	if !mtls.ValidID(agent) {
		return Offer{}, errors.New("invalid agent ID")
	}
	base, err := url.Parse(address)
	if err != nil {
		return Offer{}, err
	}
	endpoint := base.JoinPath(agentPath, url.PathEscape(agent), "job")
	query := endpoint.Query()
	query.Set("after", after)
	endpoint.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), http.NoBody)
	if err != nil {
		return Offer{}, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return Offer{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusNoContent:
		return Offer{}, nil
	case http.StatusUnauthorized, http.StatusForbidden:
		return Offer{}, ErrUnauthorized
	case http.StatusOK:
		var offer Offer
		if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&offer); err != nil {
			return Offer{}, fmt.Errorf("decode job offer: %w", err)
		}
		if offer.ID == "" || offer.Attempt == "" || offer.ExpiresAt.IsZero() {
			return Offer{}, errors.New("coordinator returned an incomplete job offer")
		}
		parent := propagation.TraceContext{}.Extract(ctx, propagation.HeaderCarrier(resp.Header))
		offer.Parent = trace.SpanContextFromContext(parent)
		return offer, nil
	default:
		return Offer{}, responseError("get agent job", resp)
	}
}

// JobURL returns a job's status URL for its coordinator.
func JobURL(address, id string) (string, error) {
	if !mtls.ValidID(id) {
		return "", errors.New("invalid job ID")
	}
	return url.JoinPath(address, jobsPath, url.PathEscape(id))
}

// JobURL pins every agent request to the offered attempt.
func (o Offer) JobURL(address string) (string, error) {
	job, err := JobURL(address, o.ID)
	if err != nil {
		return "", err
	}
	if !mtls.ValidID(o.Attempt) {
		return "", errors.New("invalid attempt ID")
	}
	return url.JoinPath(job, "attempts", url.PathEscape(o.Attempt))
}

func responseError(action string, resp *http.Response) error {
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	message := strings.TrimSpace(string(data))
	if message == "" {
		return fmt.Errorf("%s: HTTP %s", action, resp.Status)
	}
	return fmt.Errorf("%s: HTTP %s: %s", action, resp.Status, message)
}
