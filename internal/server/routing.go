package server

import (
	"net/http"

	"github.com/WillBeebe/nectere/internal/swarm"
)

// Catalog metadata is display-only. Keep the legacy descriptor endpoint intact.
func (s *Server) handleAgentInventory(w http.ResponseWriter, r *http.Request) {
	if _, ok := execContextFromRequest(r); ok {
		writeErr(w, http.StatusForbidden, "operator view only")
		return
	}
	if s.cfg.Swarms == nil || s.cfg.Swarms.AgentRegistry() == nil {
		writeErr(w, http.StatusServiceUnavailable, "Agent inventory unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"profiles": s.cfg.Swarms.AgentRegistry().Inventory(), "version": swarm.AgentInventoryVersion()})
}

func (s *Server) handleRouting(w http.ResponseWriter, r *http.Request) {
	if _, ok := execContextFromRequest(r); ok {
		writeErr(w, http.StatusForbidden, "operator view only")
		return
	}
	m := s.cfg.Swarms
	if m == nil {
		writeErr(w, http.StatusServiceUnavailable, "Swarm service unavailable")
		return
	}
	snap, ok := m.GetSwarmReadOnly(r.PathValue("id"))
	if !ok {
		writeErr(w, http.StatusNotFound, "Swarm unavailable")
		return
	}
	if r.Method == http.MethodPost {
		var req struct {
			ID string `json:"id"`
		}
		if !s.decodeBody(w, r, &req, "Expected a routing decision ID") {
			return
		}
		if !swarm.DeclineRouting(m, snap, req.ID) {
			writeErr(w, http.StatusConflict, "This recommendation has changed. Refresh before deciding.")
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"routing": swarm.RoutingDetail(m, snap)})
}
