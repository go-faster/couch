package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/go-faster/couch/internal/mtls"
)

const (
	jobsPath     = "/v1/jobs"
	deliveryPath = "/delivery"
	agentPath    = "/v1/agents"
)

type submittedJob struct {
	ID string `json:"id"`
}

// Offer describes the currently active attempt for an authenticated agent.
type Offer struct {
	ID        string            `json:"id"`
	Attempt   string            `json:"attempt"`
	ExpiresAt time.Time         `json:"expires_at"`
	Parent    trace.SpanContext `json:"-"`
}

// Handler serves job submissions, status, and active image transfers.
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+jobsPath, s.submit)
	mux.HandleFunc("GET "+jobsPath+"/{id}", s.getStatus)
	if s.shared != nil {
		mux.HandleFunc("DELETE "+jobsPath+"/{id}", s.cancelJob)
	}
	mux.HandleFunc("GET "+agentPath+"/{agent}/job", s.nextJob)
	mux.HandleFunc(jobsPath+"/{id}"+deliveryPath+"/{path...}", s.serveDelivery)
	mux.HandleFunc(jobsPath+"/{id}/attempts/{attempt}"+deliveryPath+"/{path...}", s.serveDelivery)
	return mux
}

func (s *Service) submit(w http.ResponseWriter, r *http.Request) {
	if !mtls.OperatorAllowed(r.Context()) {
		http.Error(w, "operator identity required", http.StatusForbidden)
		return
	}
	req, err := readRequest(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	ctx := propagation.TraceContext{}.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
	key, err := submissionKey(ctx, r.Header.Values("Idempotency-Key"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	id, err := s.enqueue(ctx, req, key)
	if errors.Is(err, errKeyConflict) {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	if errors.Is(err, errQueueFull) {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Location", jobsPath+"/"+id)
	writeJSON(w, http.StatusAccepted, submittedJob{ID: id})
}

func (s *Service) getStatus(w http.ResponseWriter, r *http.Request) {
	if !mtls.OperatorAllowed(r.Context()) {
		http.Error(w, "operator identity required", http.StatusForbidden)
		return
	}
	result, ok := s.status(r.PathValue("id"))
	if !ok {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Service) nextJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("agent")
	if !mtls.VerifiedAgent(r.Context(), id) {
		http.Error(w, "matching agent identity required", http.StatusForbidden)
		return
	}
	after := r.URL.Query().Get("after")
	s.mu.Lock()
	entry := s.active
	for _, candidate := range s.batch {
		if candidate.status.Phase == Running && slices.Contains(candidate.status.Request.Agents, id) {
			entry = candidate
			break
		}
	}
	if entry == nil || entry.attempt == after || entry.ctx.Err() != nil ||
		!slices.Contains(entry.status.Request.Agents, id) {
		s.mu.Unlock()
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusNoContent)
		return
	}
	expires, _ := entry.ctx.Deadline()
	offer := Offer{ID: entry.status.ID, Attempt: entry.attempt, ExpiresAt: expires}
	propagation.TraceContext{}.Inject(entry.ctx, propagation.HeaderCarrier(w.Header()))
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, offer)
}

func (s *Service) serveDelivery(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	s.mu.Lock()
	entry := s.jobs[id]
	s.mu.Unlock()
	if entry == nil {
		http.NotFound(w, r)
		return
	}
	if !mtls.AgentAllowed(r.Context(), entry.status.Request.Agents...) {
		http.Error(w, "agent is not a target of this job", http.StatusForbidden)
		return
	}
	attempt := r.PathValue("attempt")
	if attempt != "" {
		s.mu.Lock()
		matches := entry.attempt == attempt
		s.mu.Unlock()
		if !matches {
			http.Error(w, "stale job attempt", http.StatusGone)
			return
		}
	}
	select {
	case <-entry.prepared:
	case <-r.Context().Done():
		return
	}

	s.mu.Lock()
	delivery, jobCtx, failure := entry.delivery, entry.ctx, entry.status.Error
	s.mu.Unlock()
	if delivery == nil || jobCtx.Err() != nil {
		if failure == "" {
			failure = "image job has ended"
		}
		http.Error(w, failure, http.StatusGone)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	defer context.AfterFunc(jobCtx, cancel)()
	prefix := jobsPath + "/" + id
	if attempt != "" {
		prefix += "/attempts/" + attempt
	}
	handler := http.StripPrefix(prefix+deliveryPath, delivery.Handler)
	handler.ServeHTTP(w, r.WithContext(ctx))
}

func writeJSON(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(value)
}
