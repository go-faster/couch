package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/go-faster/couch/internal/mtls"
)

const nodesPath = "/v1/nodes/"

// Handler adds authenticated reports and operator snapshots to the job API.
// Place it inside mtls.Authenticate.
func (r *Registry) Handler(jobs http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT "+nodesPath+"{id}", r.handleReport)
	mux.HandleFunc("GET /v1/fleet", func(w http.ResponseWriter, req *http.Request) {
		if !mtls.VerifiedOperator(req.Context()) {
			http.Error(w, "operator identity required", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(r.Snapshot(time.Now()))
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, req *http.Request) {
		id := mtls.AgentID(req.Context())
		if !mtls.VerifiedOperator(req.Context()) && !r.grants[id].Roles.Receive {
			http.Error(w, "receiver identity required", http.StatusForbidden)
			return
		}
		jobs.ServeHTTP(w, req)
	})
	return mux
}

func (r *Registry) handleReport(w http.ResponseWriter, req *http.Request) {
	id := req.PathValue("id")
	agent := mtls.VerifiedAgent(req.Context(), id)
	if !agent && (id == r.local || !mtls.VerifiedDistributor(req.Context(), id)) {
		http.Error(w, "matching remote node identity required", http.StatusForbidden)
		return
	}
	capability, err := decodeCapability(w, req)
	if err != nil {
		http.Error(w, "invalid node report", http.StatusBadRequest)
		return
	}
	if !r.allowed(id, capability) || agent != capability.Roles.Receive || (!agent && capability.NoMulticast) ||
		(agent && capability.Roles != (Roles{Receive: true})) {
		http.Error(w, "node capability denied", http.StatusForbidden)
		return
	}
	r.report(time.Now(), id, capability)
	w.WriteHeader(http.StatusNoContent)
}

func decodeCapability(w http.ResponseWriter, req *http.Request) (Capability, error) {
	const limit = 4096
	decoder := json.NewDecoder(http.MaxBytesReader(w, req.Body, limit))
	decoder.DisallowUnknownFields()
	var capability Capability
	if err := decoder.Decode(&capability); err != nil {
		return Capability{}, err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return Capability{}, errors.New("trailing data in node report")
	}
	return capability, nil
}

// ErrDenied means the daemon rejected the node or requested roles.
var ErrDenied = errors.New("fleet report was denied")

// Report refreshes a node's capabilities. Older daemons have no fleet API.
func Report(ctx context.Context, client *http.Client, address, id string, capability Capability) error {
	if !mtls.ValidID(id) {
		return errors.New("invalid fleet node ID")
	}
	endpoint, err := url.JoinPath(address, nodesPath, url.PathEscape(id))
	if err != nil {
		return err
	}
	data, err := json.Marshal(capability)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	switch resp.StatusCode {
	case http.StatusNoContent, http.StatusNotFound:
		return nil
	case http.StatusUnauthorized, http.StatusForbidden:
		return ErrDenied
	default:
		return fmt.Errorf("report fleet capabilities: HTTP %s", resp.Status)
	}
}
