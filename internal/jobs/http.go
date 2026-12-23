package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
)

const (
	jobsPath     = "/v1/jobs"
	deliveryPath = "/delivery"
)

type submittedJob struct {
	ID string `json:"id"`
}

// Handler serves job submissions, status, and active image transfers.
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+jobsPath, s.submit)
	mux.HandleFunc("GET "+jobsPath+"/{id}", s.getStatus)
	mux.HandleFunc(jobsPath+"/{id}"+deliveryPath+"/{path...}", s.serveDelivery)
	return mux
}

func (s *Service) submit(w http.ResponseWriter, r *http.Request) {
	req, err := readRequest(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	id, err := s.enqueue(req)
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
	result, ok := s.status(r.PathValue("id"))
	if !ok {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, http.StatusOK, result)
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
	handler := http.StripPrefix(jobsPath+"/"+id+deliveryPath, delivery.Handler)
	handler.ServeHTTP(w, r.WithContext(ctx))
}

func writeJSON(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(value)
}
