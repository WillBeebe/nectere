package server

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/codevents"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
)

type optimizerRunReq struct {
	Reason string `json:"reason"`
}

type overlayRollbackReq struct {
	Actor  string `json:"actor"`
	Reason string `json:"reason"`
	Seq    uint64 `json:"seq"`
}

func (s *Server) handleTelemetryEventsList(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Events == nil {
		if strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("format")), "fari") {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			src, _ := codevents.ExportFari(nil, "observed_signal")
			_, _ = w.Write([]byte(src))
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"events": []codevents.Envelope{}, "count": 0})
		return
	}
	q := r.URL.Query()
	f := codevents.Filter{
		Component:     strings.TrimSpace(q.Get("component")),
		CodifyTarget:  strings.TrimSpace(q.Get("target")),
		Action:        strings.TrimSpace(q.Get("action")),
		IncludeRemote: strings.EqualFold(strings.TrimSpace(q.Get("include_remote")), "true"),
		Limit:         200,
	}
	if raw := strings.TrimSpace(q.Get("since_ms")); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			writeErr(w, http.StatusBadRequest, "since_ms must be a non-negative integer")
			return
		}
		f.SinceMs = v
	}
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, "limit must be a non-negative integer")
			return
		}
		if n > 0 {
			f.Limit = min(n, maxTelemetryQueryLimit)
		}
	}
	envs, err := s.cfg.Events.List(f)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if strings.EqualFold(strings.TrimSpace(q.Get("format")), "fari") {
		src, err := codevents.ExportFari(envs, "observed_signal")
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte(src))
		return
	}
	var written, dropped uint64
	if s.cfg.EventSink != nil {
		written = s.cfg.EventSink.Written()
		dropped = s.cfg.EventSink.Dropped()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"events":  nonNilSlice(envs),
		"count":   len(envs),
		"author":  s.cfg.Events.Public().ID(),
		"written": written,
		"dropped": dropped,
	})
}

func (s *Server) handleTelemetryEventsVerify(w http.ResponseWriter, _ *http.Request) {
	if s.cfg.Events == nil {
		writeJSON(w, http.StatusOK, map[string]any{"verified": true, "count": 0})
		return
	}
	n, err := s.cfg.Events.Verify()
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"verified": false, "count": n, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"verified": true, "count": n, "author": s.cfg.Events.Public().ID()})
}

func (s *Server) handleTelemetryOptimizerStatus(w http.ResponseWriter, _ *http.Request) {
	if s.cfg.Optimizer == nil {
		writeJSON(w, http.StatusOK, map[string]any{"enabled": false})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"enabled": true, "status": s.cfg.Optimizer.Status()})
}

func (s *Server) handleTelemetryOptimizerRun(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Optimizer == nil {
		writeErr(w, http.StatusServiceUnavailable, "policy optimizer is not initialized")
		return
	}
	var req optimizerRunReq
	if err := decodeExperimentJSONBody(r, &req, true); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	res, err := s.cfg.Optimizer.RunOnce(r.Context(), strings.TrimSpace(req.Reason))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"result": res})
}

func (s *Server) taperOverlayPath() string {
	if s.cfg.Optimizer != nil {
		if p := s.cfg.Optimizer.Status().TaperOverlayPath; p != "" {
			return p
		}
	}
	return modeltaper.DefaultPath()
}

func (s *Server) guideOverlayPath() string {
	if s.cfg.Optimizer != nil {
		if p := s.cfg.Optimizer.Status().GuideOverlayPath; p != "" {
			return p
		}
	}
	return modelguide.DefaultPath()
}

func (s *Server) handleTelemetryTapersHistory(w http.ResponseWriter, _ *http.Request) {
	p := s.taperOverlayPath()
	entries, err := modeltaper.VerifyHistory(p)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"verified": false, "error": err.Error(), "entries": []modeltaper.SnapshotEntry{}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"verified": true, "count": len(entries), "entries": nonNilSlice(entries)})
}

func (s *Server) handleTelemetryTapersRollback(w http.ResponseWriter, r *http.Request) {
	var req overlayRollbackReq
	if err := decodeExperimentJSONBody(r, &req, true); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	entry, merged, err := modeltaper.RollbackOverlay(s.taperOverlayPath(), req.Seq, req.Actor, req.Reason)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	modeltaper.SetActive(merged)
	writeJSON(w, http.StatusOK, map[string]any{"entry": entry})
}

func (s *Server) handleTelemetryGuidesHistory(w http.ResponseWriter, _ *http.Request) {
	p := s.guideOverlayPath()
	entries, err := modelguide.VerifyHistory(p)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"verified": false, "error": err.Error(), "entries": []modelguide.SnapshotEntry{}})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"verified": true, "count": len(entries), "entries": nonNilSlice(entries)})
}

func (s *Server) handleTelemetryGuidesRollback(w http.ResponseWriter, r *http.Request) {
	var req overlayRollbackReq
	if err := decodeExperimentJSONBody(r, &req, true); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	entry, merged, err := modelguide.RollbackOverlay(s.guideOverlayPath(), req.Seq, req.Actor, req.Reason)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	modelguide.SetActive(merged)
	writeJSON(w, http.StatusOK, map[string]any{"entry": entry})
}
