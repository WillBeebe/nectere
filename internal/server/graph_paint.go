package server

import (
	"math"
	"net/http"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

type graphPaintMetric struct {
	Count uint64  `json:"count"`
	Total float64 `json:"total_ms"`
	Last  float64 `json:"last_ms"`
}

// handleGraphPaint aggregates browser render proxies in memory for this server lifetime.
func (s *Server) handleGraphPaint(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		if telemetry.IsDisabled() {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		var sample struct {
			SwarmID      string   `json:"swarm_id"`
			Kind         string   `json:"kind"`
			Origin       string   `json:"origin"`
			Milliseconds *float64 `json:"milliseconds"`
		}
		if err := decodeJSON(r, &sample); err != nil || (sample.Kind != "provisional" && sample.Kind != "authoritative") || (sample.Origin != "navigation" && sample.Origin != "selection") || sample.Milliseconds == nil || math.IsNaN(*sample.Milliseconds) || math.IsInf(*sample.Milliseconds, 0) || *sample.Milliseconds < 0 || *sample.Milliseconds > 86400000 {
			writeErr(w, http.StatusBadRequest, "invalid graph paint sample")
			return
		}
		if s.cfg.Swarms != nil && sample.SwarmID != "" {
			s.cfg.Swarms.RecordGraphAck(sample.SwarmID, sample.Kind == "provisional")
		}
		s.graphPaintMu.Lock()
		if s.graphPaintCounts == nil {
			s.graphPaintCounts = make(map[string]graphPaintMetric)
		}
		key := sample.Origin + "." + sample.Kind
		metric := s.graphPaintCounts[key]
		metric.Count++
		metric.Total += *sample.Milliseconds
		metric.Last = *sample.Milliseconds
		s.graphPaintCounts[key] = metric
		s.graphPaintMu.Unlock()
		w.WriteHeader(http.StatusNoContent)
		return
	}
	s.graphPaintMu.Lock()
	metrics := make(map[string]graphPaintMetric, len(s.graphPaintCounts))
	for k, v := range s.graphPaintCounts {
		metrics[k] = v
	}
	s.graphPaintMu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{
		"unit": "ms", "measurement": "browser animation-frame render proxy",
		"lifecycle": "server process lifetime", "metrics": metrics,
		"prompt_to_graph": telemetry.Default().GraphLaunch.Snapshot(),
	})
}
