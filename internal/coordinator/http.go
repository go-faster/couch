package coordinator

import (
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/go-faster/couch/internal/mtls"
	"github.com/go-faster/couch/internal/protocol"
)

const (
	agentsPath       = "/v1/agents/"
	transfersPath    = "transfers"
	manifestPath     = "manifest"
	readyPath        = "ready"
	probePath        = "probe"
	deliveryHeader   = "Couch-Delivery"
	deliveryFallback = "fallback"
)

// Handler serves control requests and delegates blob requests to repair.
func (s *Session) Handler(repair http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/status", s.status)
	mux.HandleFunc("GET "+agentsPath+"{agent}/"+manifestPath, s.announce)
	transfer := "PUT " + agentsPath + "{agent}/" + transfersPath + "/{transfer}/"
	mux.HandleFunc(transfer+readyPath, s.prepare)
	mux.HandleFunc(transfer+probePath+"/{sequence}/{challenge}", s.probeReport)
	mux.HandleFunc(transfer+string(Complete), s.report(Complete))
	mux.HandleFunc(transfer+string(Failed), s.report(Failed))
	if repair != nil {
		mux.HandleFunc("/blobs/", func(w http.ResponseWriter, r *http.Request) {
			response := &repairResponse{ResponseWriter: w, session: s, agent: mtls.AgentID(r.Context()), get: r.Method == http.MethodGet}
			defer func() {
				if response.started {
					s.endFallback()
				}
			}()
			repair.ServeHTTP(response, r)
		})
	}
	return mux
}

type repairResponse struct {
	http.ResponseWriter
	session *Session
	agent   string
	status  int
	get     bool
	started bool
}

func (w *repairResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *repairResponse) WriteHeader(status int) {
	if w.status == 0 && status >= 200 {
		w.status = status
		if status == http.StatusOK || status == http.StatusPartialContent {
			w.begin()
		}
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *repairResponse) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
		w.begin()
	}
	n, err := w.ResponseWriter.Write(p)
	if w.started {
		w.session.recordFallback(uint64(n), w.agent)
	}
	return n, err
}

func (w *repairResponse) begin() {
	if w.get {
		w.session.beginFallback()
		w.started = true
	}
}

func (s *Session) status(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(s.StatusReport())
}

func (s *Session) probeReport(w http.ResponseWriter, r *http.Request) {
	index, ok := s.target(r)
	if !ok {
		http.NotFound(w, r)
		return
	}
	seq, seqErr := strconv.ParseUint(r.PathValue("sequence"), 10, 32)
	challenge, err := hex.DecodeString(r.PathValue("challenge"))
	if seqErr != nil || err != nil || len(challenge) != len(protocol.Probe{}.Challenge) {
		http.Error(w, "invalid probe report", http.StatusBadRequest)
		return
	}
	if !s.markProbe(index, uint32(seq), [16]byte(challenge)) {
		http.Error(w, "probe report does not match an active challenge", http.StatusConflict)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Session) announce(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("agent")
	if _, ok := s.byID[id]; !ok || !mtls.AgentAllowed(r.Context(), id) {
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
	case <-s.dispatched:
		// The dispatch decision is finalized before the channel closes.
		if s.fallbackOnly {
			w.Header().Set(deliveryHeader, deliveryFallback)
		}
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
	id := r.PathValue("agent")
	index, ok := s.byID[id]
	return index, ok && r.PathValue("transfer") == s.transferID && mtls.AgentAllowed(r.Context(), id)
}
