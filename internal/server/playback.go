package server

import "net/http"

// Only expose labels, timing and status. The dashboard doesn't need pipeline
// inputs, worker output or conversation details to follow a run.
func (s *Server) handlePlayback(w http.ResponseWriter, r *http.Request) {
	m := s.cfg.Manager
	if m == nil {
		writeErr(w, http.StatusServiceUnavailable, "run history unavailable")
		return
	}
	id := r.PathValue("id")
	if id == "" {
		writeJSON(w, http.StatusOK, map[string]any{"runs": m.PlaybackRuns()})
		return
	}
	run, ok := m.PlaybackRun(id)
	if !ok {
		writeErr(w, http.StatusNotFound, "run not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"run": run})
}
