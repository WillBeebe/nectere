package server

import (
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/impact"
)

type impactHolder struct {
	rec *impact.Recorder
	now func() time.Time
}

// SetImpactRecorder attaches or clears the live process-local Memoria impact
// recorder exposed via GET/HEAD /api/memoria/impact. Passing nil leaves the
// endpoint unavailable (HTTP 503).
func (s *Server) SetImpactRecorder(rec *impact.Recorder) {
	if s == nil {
		return
	}
	if rec == nil {
		s.impactRecorder.Store(nil)
		return
	}
	s.impactRecorder.Store(&impactHolder{rec: rec})
}

func (s *Server) setImpactRecorderWithClock(rec *impact.Recorder, now func() time.Time) {
	if s == nil {
		return
	}
	if rec == nil {
		s.impactRecorder.Store(nil)
		return
	}
	s.impactRecorder.Store(&impactHolder{rec: rec, now: now})
}

func (s *Server) handleMemoriaImpact(w http.ResponseWriter, r *http.Request) {
	if r == nil || (r.Method != http.MethodGet && r.Method != http.MethodHead) {
		w.Header().Set("Allow", "GET, HEAD")
		writeImpactError(w, r, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if s == nil {
		writeImpactError(w, r, http.StatusServiceUnavailable, "memoria impact unavailable")
		return
	}
	if status, msg := s.localMetricsOperator(r); status != 0 {
		writeImpactError(w, r, status, msg)
		return
	}
	if r.URL != nil && (r.URL.ForceQuery || r.URL.RawQuery != "") {
		writeImpactError(w, r, http.StatusBadRequest, "query parameters are not supported")
		return
	}
	h := s.impactRecorder.Load()
	if h == nil || h.rec == nil {
		writeImpactError(w, r, http.StatusServiceUnavailable, "memoria impact unavailable")
		return
	}
	now := time.Now().UTC()
	if h.now != nil {
		now = h.now().UTC()
	}
	rep := h.rec.Snapshot(now)
	body, err := json.Marshal(rep)
	if err != nil {
		writeImpactError(w, r, http.StatusInternalServerError, "memoria impact unavailable")
		return
	}
	body = append(body, '\n')
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(body)
}

func writeImpactError(w http.ResponseWriter, r *http.Request, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if r != nil && r.Method == http.MethodHead {
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
