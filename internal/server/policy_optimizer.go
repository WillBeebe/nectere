package server

import (
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/codevents"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
)

type optimizerRunReq struct {
	Reason string `json:"reason"`
}

type overlayRollbackReq struct {
	Actor  string `json:"actor"`
	Reason string `json:"reason"`
	Seq    uint64 `json:"seq"`
}

type cogitoOverlayReloadReq struct {
	ForceBuiltin *bool `json:"force_builtin,omitempty"`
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
	cogitoView := buildRedactedCogitoOverlayView()
	if s.cfg.Optimizer == nil {
		writeJSON(w, http.StatusOK, map[string]any{"enabled": false, "cogito_overlay": cogitoView})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"enabled": true, "status": s.cfg.Optimizer.Status(), "cogito_overlay": cogitoView})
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

func (s *Server) cogitoOverlayPath() string {
	return overlay.DefaultPath()
}

// CogitoOverlayView is the redacted public-safe view of the active Fari 2
// Cogito configuration knobs, trust-anchor posture, and verified weight overlay.
// Pointer-containing fields precede scalar fields.
type CogitoOverlayView struct {
	Source               string `json:"source"`
	BundleVersion        string `json:"bundle_version,omitempty"`
	KeyID                string `json:"key_id,omitempty"`
	BundleSHA256         string `json:"bundle_sha256,omitempty"`
	PayloadSHA256        string `json:"payload_sha256,omitempty"`
	PolicySHA256         string `json:"policy_sha256,omitempty"`
	FallbackReason       string `json:"fallback_reason,omitempty"`
	LastErrorRedacted    string `json:"last_error_redacted,omitempty"`
	DeliberationMode     string `json:"deliberation_mode,omitempty"`
	StarterMemoriaMode   string `json:"starter_memoria_mode,omitempty"`
	ReworkV2Mode         string `json:"rework_v2_mode,omitempty"`
	EvidenceCriticMode   string `json:"evidence_critic_mode,omitempty"`
	StarterPriorWeight   int    `json:"starter_prior_weight,omitempty"`
	ReworkV2ChecklistBps int    `json:"rework_v2_checklist_bps,omitempty"`
	ReworkV2EffortBps    int    `json:"rework_v2_effort_bps,omitempty"`
	CriticCheckBps       int    `json:"critic_check_bps,omitempty"`
	MaxDeliberationDepth int    `json:"max_deliberation_depth,omitempty"`
	LoadedAtUnix         int64  `json:"loaded_at_unix,omitempty"`
	ExpiresAtUnix        int64  `json:"expires_at_unix,omitempty"`
	HistoryEntries       int    `json:"history_entries"`
	UsingOverlay         bool   `json:"using_overlay"`
	Signed               bool   `json:"signed"`
	Verified             bool   `json:"verified"`
	HasStarterMemoria    bool   `json:"has_starter_memoria"`
	HasReworkV2          bool   `json:"has_rework_v2"`
	HasEvidenceCritic    bool   `json:"has_evidence_critic"`
	TrustKeyConfigured   bool   `json:"trust_key_configured"`
	OverlayPinConfigured bool   `json:"overlay_pin_configured"`
	ForcedBuiltin        bool   `json:"forced_builtin"`
	ConfigValid          bool   `json:"config_valid"`
}

func sanitizePublicOverlayText(raw, fallback string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	clean, _ := evidence.SanitizePublicText(trimmed, fallback)
	return clean
}

func buildRedactedCogitoOverlayView() *CogitoOverlayView {
	cfg, cfgErr := decisions.LoadCogitoConfig()
	configValid := cfgErr == nil
	if cfgErr != nil {
		cfg = decisions.CogitoConfigWithGetenv(os.Getenv)
	}
	pubkeyHex, _, pinSHA256, anchorErr := decisions.CogitoTrustAnchors()
	if anchorErr != nil {
		configValid = false
	}

	cat := overlay.Active()
	if cat == nil || ((!configValid || overlay.IsForcedBuiltin()) && cat.Status().UsingOverlay) {
		if bcat, bErr := overlay.BuiltinCatalog(); bErr == nil && bcat != nil {
			cat = bcat
		}
	}

	var st overlay.Status
	if cat != nil {
		st = cat.Status()
	}
	if st.Source == "" {
		st.Source = overlay.SourceEmbeddedPinned
	}
	forcedBuiltin := overlay.IsForcedBuiltin() || st.FallbackReason == "forced_builtin"
	fallbackReason := st.FallbackReason
	lastErr := st.LastErrorRedacted
	if !configValid {
		if fallbackReason == "" {
			fallbackReason = "invalid_trust_anchor"
		}
		if lastErr == "" {
			if cfgErr != nil {
				lastErr = cfgErr.Error()
			} else if anchorErr != nil {
				lastErr = anchorErr.Error()
			}
		}
	} else if forcedBuiltin && fallbackReason == "" {
		fallbackReason = "forced_builtin"
	}

	return &CogitoOverlayView{
		Source:               sanitizePublicOverlayText(st.Source, overlay.SourceEmbeddedPinned),
		BundleVersion:        sanitizePublicOverlayText(st.BundleVersion, ""),
		KeyID:                sanitizePublicOverlayText(st.KeyID, "redacted_key_id"),
		BundleSHA256:         st.BundleSHA256,
		PayloadSHA256:        st.PayloadSHA256,
		PolicySHA256:         st.PolicySHA256,
		FallbackReason:       sanitizePublicOverlayText(fallbackReason, "fallback"),
		LastErrorRedacted:    sanitizePublicOverlayText(lastErr, "redacted"),
		DeliberationMode:     sanitizePublicOverlayText(string(cfg.DeliberationMode), "active"),
		StarterMemoriaMode:   sanitizePublicOverlayText(string(cfg.StarterMemoriaMode), "active"),
		ReworkV2Mode:         sanitizePublicOverlayText(string(cfg.ReworkV2Mode), "active"),
		EvidenceCriticMode:   sanitizePublicOverlayText(string(cfg.EvidenceCriticMode), "active"),
		StarterPriorWeight:   cfg.StarterPriorWeight,
		ReworkV2ChecklistBps: cfg.ReworkV2ChecklistBps,
		ReworkV2EffortBps:    cfg.ReworkV2EffortBps,
		CriticCheckBps:       cfg.CriticCheckBps,
		MaxDeliberationDepth: cfg.MaxDeliberationDepth,
		LoadedAtUnix:         st.LoadedAtUnix,
		ExpiresAtUnix:        st.ExpiresAtUnix,
		HistoryEntries:       st.HistoryEntries,
		UsingOverlay:         st.UsingOverlay,
		Signed:               st.Signed,
		Verified:             st.Verified,
		HasStarterMemoria:    st.HasStarterMemoria,
		HasReworkV2:          st.HasReworkV2,
		HasEvidenceCritic:    st.HasEvidenceCritic,
		TrustKeyConfigured:   anchorErr == nil && pubkeyHex != "",
		OverlayPinConfigured: anchorErr == nil && pinSHA256 != "",
		ForcedBuiltin:        forcedBuiltin,
		ConfigValid:          configValid,
	}
}

func sanitizeCogitoSnapshotEntry(in overlay.SnapshotEntry) overlay.SnapshotEntry {
	out := in
	if out.SnapshotFile != "" {
		out.SnapshotFile = sanitizePublicOverlayText(filepath.Base(out.SnapshotFile), "snapshot")
	}
	out.Kind = sanitizePublicOverlayText(out.Kind, "entry")
	out.Actor = sanitizePublicOverlayText(out.Actor, "operator")
	out.Reason = sanitizePublicOverlayText(out.Reason, "redacted")
	if len(out.ChangedIDs) > 0 {
		clean := make([]string, len(out.ChangedIDs))
		for i, id := range out.ChangedIDs {
			clean[i] = sanitizePublicOverlayText(id, "id")
		}
		out.ChangedIDs = clean
	}
	return out
}

func (s *Server) handleCogitoOverlayStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"cogito_overlay": buildRedactedCogitoOverlayView(),
	})
}

func (s *Server) handleCogitoOverlayHistory(w http.ResponseWriter, _ *http.Request) {
	p := s.cogitoOverlayPath()
	entries, err := overlay.VerifyHistory(p)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"verified":       false,
			"error":          sanitizePublicOverlayText(err.Error(), "history_verification_failed"),
			"entries":        []overlay.SnapshotEntry{},
			"cogito_overlay": buildRedactedCogitoOverlayView(),
		})
		return
	}
	sanitized := make([]overlay.SnapshotEntry, len(entries))
	for i, e := range entries {
		sanitized[i] = sanitizeCogitoSnapshotEntry(e)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"verified":       true,
		"count":          len(sanitized),
		"entries":        nonNilSlice(sanitized),
		"cogito_overlay": buildRedactedCogitoOverlayView(),
	})
}

func (s *Server) handleCogitoOverlayReload(w http.ResponseWriter, r *http.Request) {
	var req cogitoOverlayReloadReq
	if err := decodeExperimentJSONBody(r, &req, true); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	overlayPath := s.cogitoOverlayPath()
	if _, err := modeltaper.Reload(s.taperOverlayPath()); err != nil {
		_, _ = overlay.Reload(overlayPath, overlay.WithForceBuiltin(true))
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"reloaded":       false,
			"error":          sanitizePublicOverlayText(err.Error(), "modeltaper_reload_failed"),
			"cogito_overlay": buildRedactedCogitoOverlayView(),
		})
		return
	}
	pubkeyHex, keyID, pinSHA256, anchorErr := decisions.CogitoTrustAnchors()
	if anchorErr != nil {
		_, _ = overlay.Reload(overlayPath, overlay.WithForceBuiltin(true))
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"reloaded":       false,
			"error":          sanitizePublicOverlayText(anchorErr.Error(), "invalid_trust_anchors"),
			"cogito_overlay": buildRedactedCogitoOverlayView(),
		})
		return
	}
	forceBuiltin := (req.ForceBuiltin != nil && *req.ForceBuiltin) ||
		strings.EqualFold(strings.TrimSpace(pinSHA256), "builtin")
	if forceBuiltin {
		_, _ = overlay.Reload(overlayPath, overlay.WithForceBuiltin(true))
		writeJSON(w, http.StatusOK, map[string]any{
			"reloaded":       true,
			"cogito_overlay": buildRedactedCogitoOverlayView(),
		})
		return
	}
	opts := []overlay.VerifyOption{overlay.WithForceBuiltin(false)}
	if pubkeyHex != "" {
		opts = append(opts, overlay.WithTrustedKeyHex(keyID, pubkeyHex))
	}
	if pinSHA256 != "" {
		opts = append(opts, overlay.WithPinnedDigest(pinSHA256))
	}
	if _, err := overlay.Reload(overlayPath, opts...); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"reloaded":       false,
			"error":          sanitizePublicOverlayText(err.Error(), "cogito_overlay_reload_failed"),
			"cogito_overlay": buildRedactedCogitoOverlayView(),
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"reloaded":       true,
		"cogito_overlay": buildRedactedCogitoOverlayView(),
	})
}

func (s *Server) handleCogitoOverlayRollback(w http.ResponseWriter, r *http.Request) {
	var req overlayRollbackReq
	if err := decodeExperimentJSONBody(r, &req, true); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	pubkeyHex, keyID, pinSHA256, anchorErr := decisions.CogitoTrustAnchors()
	if anchorErr != nil {
		writeErr(w, http.StatusBadRequest, sanitizePublicOverlayText(anchorErr.Error(), "invalid_trust_anchors"))
		return
	}
	if strings.EqualFold(strings.TrimSpace(pinSHA256), "builtin") {
		writeErr(w, http.StatusBadRequest, "cogito overlay rollback rejected while pin is set to builtin")
		return
	}
	opts := []overlay.VerifyOption{overlay.WithForceBuiltin(false)}
	if pubkeyHex != "" {
		opts = append(opts, overlay.WithTrustedKeyHex(keyID, pubkeyHex))
	}
	if pinSHA256 != "" {
		opts = append(opts, overlay.WithPinnedDigest(pinSHA256))
	}
	entry, merged, err := overlay.RollbackOverlay(s.cogitoOverlayPath(), req.Seq, req.Actor, req.Reason, opts...)
	if err != nil {
		writeErr(w, http.StatusBadRequest, sanitizePublicOverlayText(err.Error(), "cogito_overlay_rollback_failed"))
		return
	}
	if merged != nil {
		overlay.SetActive(merged)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"entry":          sanitizeCogitoSnapshotEntry(entry),
		"cogito_overlay": buildRedactedCogitoOverlayView(),
	})
}
