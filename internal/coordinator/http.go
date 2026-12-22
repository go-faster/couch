package coordinator

import "net/http"

const (
	agentsPath    = "/v1/agents/"
	transfersPath = "transfers"
	manifestPath  = "manifest"
	readyPath     = "ready"
)

// Handler serves control requests and delegates blob requests to repair.
func (s *Session) Handler(repair http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+agentsPath+"{agent}/"+manifestPath, s.announce)
	transfer := "PUT " + agentsPath + "{agent}/" + transfersPath + "/{transfer}/"
	mux.HandleFunc(transfer+readyPath, s.prepare)
	mux.HandleFunc(transfer+string(Complete), s.report(Complete))
	mux.HandleFunc(transfer+string(Failed), s.report(Failed))
	if repair != nil {
		mux.Handle("/blobs/", repair)
	}
	return mux
}

func (s *Session) announce(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.byID[r.PathValue("agent")]; !ok {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(s.manifest)
}

func (s *Session) prepare(w http.ResponseWriter, r *http.Request) {
	index, ok := s.target(r)
	if !ok {
		http.NotFound(w, r)
		return
	}
	s.markReady(index)
	select {
	case <-s.casting:
		w.WriteHeader(http.StatusNoContent)
	case <-r.Context().Done():
		return
	}
}

func (s *Session) report(result Result) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		index, ok := s.target(r)
		if !ok {
			http.NotFound(w, r)
			return
		}
		if !s.markResult(index, result) {
			http.Error(w, "agent already reported a different result", http.StatusConflict)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func (s *Session) target(r *http.Request) (int, bool) {
	index, ok := s.byID[r.PathValue("agent")]
	return index, ok && r.PathValue("transfer") == s.transferID
}
