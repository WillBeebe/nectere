package server

import (
	"io"
	"net/http"
	"net/netip"

	"github.com/WillBeebe/nectere/v2/fides"
	"github.com/WillBeebe/nectere/v2/internal/fidesjson"
)

type fidesBindingRequest struct {
	Member      string                `json:"member"`
	PrincipalID string                `json:"principal_id"`
	Proposal    fides.IdentityBinding `json:"proposal"`
}

func (s *Server) handleFidesBinding(w http.ResponseWriter, r *http.Request) {
	if len(r.Header.Values("X-Sidecar-Token")) != 1 || !s.isSidecarHeaderAuth(r) {
		writeErr(w, http.StatusUnauthorized, "sidecar header required")
		return
	}
	peer, err := netip.ParseAddrPort(r.RemoteAddr)
	if err != nil || !peer.Addr().IsLoopback() {
		writeErr(w, http.StatusForbidden, "local operator required")
		return
	}
	if s.cfg.Swarms == nil {
		writeErr(w, http.StatusServiceUnavailable, "swarm manager unavailable")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<10))
	var req fidesBindingRequest
	if err != nil || fidesjson.Decode(body, &req) != nil {
		writeErr(w, http.StatusBadRequest, "invalid Fides binding request")
		return
	}
	binding, err := s.cfg.Swarms.AcceptFidesBinding(r.PathValue("id"), req.Member, req.PrincipalID, req.Proposal)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "Fides binding rejected")
		return
	}
	writeJSON(w, http.StatusOK, binding)
}
