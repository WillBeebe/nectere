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
		writeJSONCompressed(w, r, http.StatusOK, map[string]any{"runs": m.PlaybackRuns()}, true)
		return
	}
	run, ok := m.PlaybackRun(id)
	if !ok {
		writeErr(w, http.StatusNotFound, "run not found")
		return
	}
	writeJSONCompressed(w, r, http.StatusOK, map[string]any{"run": run}, true)
}
