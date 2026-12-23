package jobs

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// Submit queues a job and returns its status URL.
func Submit(ctx context.Context, address string, req Request) (string, error) {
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
	resp, err := http.DefaultClient.Do(request)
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
		return "", fmt.Errorf("coordinator returned an empty job ID")
	}
	return url.JoinPath(endpoint, job.ID)
}

// DeliveryURL is the base URL for the agent control and repair endpoints.
func DeliveryURL(jobURL string) (string, error) {
	return url.JoinPath(jobURL, deliveryPath)
}

// WriteStatus writes the daemon's JSON job status.
func WriteStatus(ctx context.Context, jobURL string, dst io.Writer) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, jobURL, http.NoBody)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return responseError("get job status", resp)
	}
	_, err = io.Copy(dst, resp.Body)
	return err
}

func responseError(action string, resp *http.Response) error {
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	message := strings.TrimSpace(string(data))
	if message == "" {
		return fmt.Errorf("%s: HTTP %s", action, resp.Status)
	}
	return fmt.Errorf("%s: HTTP %s: %s", action, resp.Status, message)
}
