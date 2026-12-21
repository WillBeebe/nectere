package server

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/latent"
)

type latentProbePostReq struct {
	Config *latent.ProbeGateConfig `json:"config,omitempty"`
	Model  *latent.ProbeModel      `json:"model,omitempty"`
	latent.ProbeEvalInput
}

func (s *Server) handleTelemetryJevLatentProbeGet(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := 0
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, "limit must be a non-negative integer")
			return
		}
		limit = n
	}
	swarmID := strings.TrimSpace(q.Get("swarm_id"))
	if s.cfg.Swarms == nil {
		writeJSON(w, http.StatusOK, (*latent.ProbeStore)(nil).Snapshot(swarmID, limit))
		return
	}
	writeJSON(w, http.StatusOK, s.cfg.Swarms.LatentProbeSnapshot(swarmID, limit))
}

func (s *Server) handleTelemetryJevLatentProbePost(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Swarms == nil {
		writeErr(w, http.StatusServiceUnavailable, "swarm manager unavailable")
		return
	}
	var req latentProbePostReq
	if err := decodeStrictJSONBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Config != nil {
		if err := s.cfg.Swarms.SetLatentProbeConfig(*req.Config); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	if req.Model != nil {
		if err := s.cfg.Swarms.SetLatentProbeModel(req.Model); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	hasReading := strings.TrimSpace(req.SwarmID) != "" || strings.TrimSpace(req.MemberName) != "" ||
		req.Scores != nil || len(req.Hidden) > 0
	if !hasReading {
		if req.Config == nil && req.Model == nil {
			writeErr(w, http.StatusBadRequest, "provide a probe reading, config, or model")
			return
		}
		writeJSON(w, http.StatusOK, s.cfg.Swarms.LatentProbeSnapshot("", 0))
		return
	}
	adv, err := s.cfg.Swarms.IngestLatentProbe(req.ProbeEvalInput)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, adv)
}

func (s *Server) handleTelemetryJevLatentTaint(w http.ResponseWriter, r *http.Request) {
	swarmID := strings.TrimSpace(r.URL.Query().Get("swarm_id"))
	if s.cfg.Swarms == nil {
		if swarmID != "" {
			writeErr(w, http.StatusServiceUnavailable, "swarm manager unavailable")
			return
		}
		snap, _ := (*latentSwarmNil)(nil).snapshot()
		writeJSON(w, http.StatusOK, snap)
		return
	}
	snap, err := s.cfg.Swarms.LatentTaintSnapshot(swarmID)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

type latentSwarmNil struct{}

func (*latentSwarmNil) snapshot() (map[string]any, error) {
	return map[string]any{
		"active_rung":    latent.ActiveRungLevel,
		"policy_sha256":  latent.PolicySourceSHA256(),
		"roadmap_sha256": latent.RoadmapSourceSHA256(),
		"roadmap":        latent.RoadmapSnapshot(),
	}, nil
}
