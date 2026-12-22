package server

import (
	"errors"
	"net/http"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// Use the same authenticated swarm target as other mutations. On stale or
// uncertain submissions, return the current view so clients can reconcile.
func (s *Server) handleAttention(w http.ResponseWriter, r *http.Request) {
	if _, scoped := execContextFromRequest(r); scoped {
		writeErr(w, http.StatusForbidden, "human authorization required")
		return
	}
	m, _, ok := s.swarmTarget(w, r, false)
	if !ok {
		return
	}
	id := r.PathValue("id")
	if _, exists := m.GetSwarmReadOnly(id); !exists && s.rejectIfRemoteSwarm(w, r, id) {
		return
	}
	var req swarm.AttentionDecision
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	err := m.ResolveAttentionDecision(r.Context(), id, r.PathValue("eventId"), req)
	if err != nil && !errors.Is(err, swarm.ErrAttentionConflict) {
		writeErr(w, statusForSwarmErr(err, http.StatusBadRequest), err.Error())
		return
	}
	snap, _ := m.GetSwarm(id)
	response := swarmOutcomeResponse(m, snap, r)
	response["resolved"] = err == nil
	if err != nil {
		response["error"] = err.Error()
		writeJSON(w, http.StatusConflict, response)
		return
	}
	writeJSON(w, http.StatusOK, response)
}
