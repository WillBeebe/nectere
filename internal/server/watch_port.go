package server

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type (
	watchProbeRequest struct {
		EffectKey    string  `json:"effect_key"`
		ObligationID string  `json:"obligation_id"`
		Generation   *uint64 `json:"generation"`
		Epoch        *uint64 `json:"epoch"`
	}

	watchEscalateRequest struct {
		EffectKey     string  `json:"effect_key"`
		ReasonCode    string  `json:"reason_code"`
		ParentSwarmID string  `json:"parent_swarm_id,omitempty"`
		ObligationID  string  `json:"obligation_id,omitempty"`
		Watcher       string  `json:"watcher,omitempty"`
		Generation    *uint64 `json:"generation,omitempty"`
		Epoch         *uint64 `json:"epoch,omitempty"`
		Attempt       *uint64 `json:"attempt,omitempty"`
	}

	watchReconnectRequest struct {
		EffectKey string `json:"effect_key"`
	}
)

var watchJSONOpts = contract.StrictJSONOptions{
	MaxBytes:            maxJSONBodyBytes,
	MaxDepth:            contract.MaxNestingDepth,
	RejectFloats:        false,
	RequireSafeInt:      false,
	RejectDuplicateKeys: true,
}

func decodeWatchJSONStrict(r *http.Request, dst any) ([]byte, error) {
	if r == nil || r.Body == nil {
		return nil, errors.New("empty request body")
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxJSONBodyBytes+1))
	if err != nil {
		return nil, errors.New("read body")
	}
	if len(raw) == 0 || len(raw) > maxJSONBodyBytes {
		return nil, errors.New("invalid body size")
	}
	if err := contract.ValidateStrictJSON(raw, watchJSONOpts); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return nil, err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil, errors.New("trailing data")
	}
	return raw, nil
}

func isValidWatchSwarmToken(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == ':') {
			return false
		}
	}
	return true
}

func (s *Server) registerWatchRoutes() {
	if s == nil || s.mux == nil {
		return
	}
	handle := func(kind string, mut bool) http.HandlerFunc {
		return s.auth(func(w http.ResponseWriter, r *http.Request) {
			if _, ok := execContextFromRequest(r); ok {
				writeErr(w, http.StatusForbidden, "exec token scope forbids watch port")
				return
			}
			rc := routeClassification{
				kind:          kind,
				swarmID:       r.PathValue("id"),
				methodAllowed: true,
				isMutation:    mut,
			}
			s.serveWatchRoute(w, r, rc, false)
		})
	}
	s.mux.HandleFunc("GET /api/watch/swarms", handle("watch_swarms", false))
	s.mux.HandleFunc("GET /api/watch/swarms/{id}/obligations", handle("watch_obligations", false))
	s.mux.HandleFunc("POST /api/watch/swarms/{id}/probe", handle("watch_probe", true))
	s.mux.HandleFunc("POST /api/watch/swarms/{id}/escalate", handle("watch_escalate", true))
	s.mux.HandleFunc("POST /api/watch/bridge/reconnect", handle("watch_reconnect", true))
}

func (s *Server) serveWatchRoute(w http.ResponseWriter, r *http.Request, rc routeClassification, _ bool) {
	w.Header().Set("Cache-Control", "no-store")
	switch rc.kind {
	case "watch_swarms":
		if s.cfg.Swarms == nil {
			writeErr(w, http.StatusServiceUnavailable, "swarm manager unavailable")
			return
		}
		snap, err := s.cfg.Swarms.WatchSwarms(r.Context())
		if err != nil {
			writeErr(w, http.StatusServiceUnavailable, "watch swarms unavailable")
			return
		}
		writeJSON(w, http.StatusOK, snap)

	case "watch_obligations":
		if s.cfg.Swarms == nil {
			writeErr(w, http.StatusServiceUnavailable, "swarm manager unavailable")
			return
		}
		if !isValidWatchSwarmToken(rc.swarmID) {
			writeErr(w, http.StatusBadRequest, "invalid swarm_id")
			return
		}
		var bridgePtr *swarm.FederationLifecycleStatus
		if s.cfg.ComlinkStatus != nil {
			st := s.cfg.ComlinkStatus()
			bridgePtr = &st
		}
		snap, err := s.cfg.Swarms.WatchObligations(r.Context(), rc.swarmID, bridgePtr)
		if err != nil {
			if errors.Is(err, swarm.ErrWatchSwarmNotFound) {
				writeErr(w, http.StatusNotFound, "swarm not found")
				return
			}
			writeErr(w, http.StatusServiceUnavailable, "watch obligations unavailable")
			return
		}
		writeJSON(w, http.StatusOK, snap)

	case "watch_probe":
		s.handleWatchProbe(w, r, rc.swarmID)

	case "watch_escalate":
		s.handleWatchEscalate(w, r, rc.swarmID)

	case "watch_reconnect":
		s.handleWatchBridgeReconnect(w, r)

	default:
		writeErr(w, http.StatusForbidden, "forbidden")
	}
}

func (s *Server) handleWatchProbe(w http.ResponseWriter, r *http.Request, swarmID string) {
	if s.cfg.Swarms == nil {
		writeErr(w, http.StatusServiceUnavailable, "swarm manager unavailable")
		return
	}
	if !isValidWatchSwarmToken(swarmID) {
		writeErr(w, http.StatusBadRequest, "invalid swarm_id")
		return
	}
	var req watchProbeRequest
	if _, err := decodeWatchJSONStrict(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid probe payload")
		return
	}
	if !swarm.IsLowerHex64(req.EffectKey) || !swarm.IsLowerHex64(req.ObligationID) || req.Generation == nil || req.Epoch == nil {
		writeErr(w, http.StatusBadRequest, "invalid effect_key, obligation_id, generation, or epoch")
		return
	}
	// Generations and epochs start at one. Explicit zero is stale, not a wildcard.
	if *req.Generation == 0 || *req.Epoch == 0 {
		writeErr(w, http.StatusConflict, "stale or non-eligible obligation")
		return
	}

	canonDig, err := canonicalEffectDigest("watch_probe", swarmID, req)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid probe payload")
		return
	}
	fence, fErr := s.watchEffects.begin(r.Context(), req.EffectKey, "watch_probe", swarmID, canonDig)
	if fErr != nil {
		writeErr(w, http.StatusInternalServerError, "effect fence failure")
		return
	}
	switch fence.Decision {
	case watchDecisionConflict:
		writeErr(w, http.StatusConflict, "effect_key conflict")
		return
	case watchDecisionReplay:
		writeRawJSON(w, fence.Status, fence.Body)
		return
	case watchDecisionRateLimited:
		writeErr(w, http.StatusTooManyRequests, "rate limit exceeded")
		return
	}

	res, pErr := s.cfg.Swarms.ProbeWatchObligation(
		r.Context(), swarmID, req.ObligationID, *req.Generation, *req.Epoch, "watch-"+req.EffectKey[:16],
	)
	if pErr != nil {
		s.watchEffects.abortPending(req.EffectKey, canonDig)
		switch {
		case errors.Is(pErr, swarm.ErrWatchSwarmNotFound), errors.Is(pErr, swarm.ErrWatchObligationNotFound):
			writeErr(w, http.StatusNotFound, "obligation not found")
		case errors.Is(pErr, swarm.ErrWatchForbidden):
			writeErr(w, http.StatusForbidden, "probe forbidden")
		case errors.Is(pErr, swarm.ErrWatchConflict):
			writeErr(w, http.StatusConflict, "stale or non-eligible obligation")
		case errors.Is(pErr, swarm.ErrWatchInvalidInput):
			writeErr(w, http.StatusBadRequest, "invalid probe request")
		default:
			writeErr(w, http.StatusServiceUnavailable, "probe unavailable")
		}
		return
	}

	res.EffectKey = req.EffectKey
	body, _ := json.Marshal(res)
	s.watchEffects.commit(req.EffectKey, "watch_probe", swarmID, canonDig, http.StatusOK, body)
	writeRawJSON(w, http.StatusOK, body)
}

func (s *Server) handleWatchEscalate(w http.ResponseWriter, r *http.Request, swarmID string) {
	if s.cfg.Swarms == nil {
		writeErr(w, http.StatusServiceUnavailable, "swarm manager unavailable")
		return
	}
	if !isValidWatchSwarmToken(swarmID) {
		writeErr(w, http.StatusBadRequest, "invalid swarm_id")
		return
	}
	var req watchEscalateRequest
	if _, err := decodeWatchJSONStrict(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid escalate payload")
		return
	}
	if !swarm.IsLowerHex64(req.EffectKey) {
		writeErr(w, http.StatusBadRequest, "invalid effect_key")
		return
	}
	if req.ObligationID != "" && !swarm.IsLowerHex64(req.ObligationID) {
		writeErr(w, http.StatusBadRequest, "invalid obligation_id")
		return
	}
	if !swarm.IsValidWatchWatcher(req.Watcher) {
		writeErr(w, http.StatusBadRequest, "invalid watcher")
		return
	}
	if fRes, fErr := swarm.WatchPortEscalationReason(swarm.WatchPortEscalationReasonInput{ReasonCode: req.ReasonCode}); fErr != nil || fRes.Ruling != "grant" || fRes.Value != "allow" {
		writeErr(w, http.StatusBadRequest, "invalid reason_code")
		return
	}
	if req.ParentSwarmID != "" {
		if !isValidWatchSwarmToken(req.ParentSwarmID) {
			writeErr(w, http.StatusForbidden, "forged or invalid parent_swarm_id")
			return
		}
		if _, ok := s.cfg.Swarms.VerifySignedAncestorLineage(req.ParentSwarmID, swarmID); !ok {
			writeErr(w, http.StatusForbidden, "forged or unverified parent lineage")
			return
		}
	}

	canonDig, err := canonicalEffectDigest("watch_escalate", swarmID, req)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid escalate payload")
		return
	}
	fence, fErr := s.watchEffects.begin(r.Context(), req.EffectKey, "watch_escalate", swarmID, canonDig)
	if fErr != nil {
		writeErr(w, http.StatusInternalServerError, "effect fence failure")
		return
	}
	switch fence.Decision {
	case watchDecisionConflict:
		writeErr(w, http.StatusConflict, "effect_key conflict")
		return
	case watchDecisionReplay:
		writeRawJSON(w, fence.Status, fence.Body)
		return
	case watchDecisionRateLimited:
		writeErr(w, http.StatusTooManyRequests, "rate limit exceeded")
		return
	}

	res, eErr := s.cfg.Swarms.EscalateWatchAttentionWithMeta(r.Context(), swarmID, req.ReasonCode, req.ParentSwarmID, req.EffectKey, swarm.WatchEscalateMeta{
		ObligationID: req.ObligationID,
		Watcher:      req.Watcher,
		Generation:   req.Generation,
		Epoch:        req.Epoch,
		Attempt:      req.Attempt,
	})
	if eErr != nil {
		s.watchEffects.abortPending(req.EffectKey, canonDig)
		switch {
		case errors.Is(eErr, swarm.ErrWatchForgedLineage):
			writeErr(w, http.StatusForbidden, "forged or unverified parent lineage")
		case errors.Is(eErr, swarm.ErrWatchSwarmNotFound):
			writeErr(w, http.StatusNotFound, "swarm not found")
		case errors.Is(eErr, swarm.ErrWatchConflict):
			writeErr(w, http.StatusConflict, "swarm not active")
		default:
			writeErr(w, http.StatusBadRequest, "escalation rejected")
		}
		return
	}

	res.EffectKey = req.EffectKey
	body, _ := json.Marshal(res)
	s.watchEffects.commit(req.EffectKey, "watch_escalate", swarmID, canonDig, http.StatusOK, body)
	writeRawJSON(w, http.StatusOK, body)
}

func (s *Server) handleWatchBridgeReconnect(w http.ResponseWriter, r *http.Request) {
	var req watchReconnectRequest
	if _, err := decodeWatchJSONStrict(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid reconnect payload")
		return
	}
	if !swarm.IsLowerHex64(req.EffectKey) {
		writeErr(w, http.StatusBadRequest, "invalid effect_key")
		return
	}

	canonDig, err := canonicalEffectDigest("watch_reconnect", "", req)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid reconnect payload")
		return
	}
	fence, fErr := s.watchEffects.begin(r.Context(), req.EffectKey, "watch_reconnect", "", canonDig)
	if fErr != nil {
		writeErr(w, http.StatusInternalServerError, "effect fence failure")
		return
	}
	switch fence.Decision {
	case watchDecisionConflict:
		writeErr(w, http.StatusConflict, "effect_key conflict")
		return
	case watchDecisionReplay:
		writeRawJSON(w, fence.Status, fence.Body)
		return
	case watchDecisionRateLimited:
		writeErr(w, http.StatusTooManyRequests, "rate limit exceeded")
		return
	}

	type reconnectResp struct {
		EffectKey  string `json:"effect_key"`
		Triggered  bool   `json:"triggered"`
		Configured bool   `json:"configured"`
		State      string `json:"state"`
		Attempt    int    `json:"attempt,omitempty"`
		HasError   bool   `json:"has_error,omitempty"`
	}

	var resp reconnectResp
	resp.EffectKey = req.EffectKey
	if s.cfg.ComlinkReconnect == nil {
		resp.State = "unconfigured"
		body, _ := json.Marshal(resp)
		s.watchEffects.commit(req.EffectKey, "watch_reconnect", "", canonDig, http.StatusOK, body)
		writeRawJSON(w, http.StatusOK, body)
		return
	}
	st := s.cfg.ComlinkReconnect()
	resp.Configured = st.Configured
	resp.Triggered = st.Configured
	resp.Attempt = st.Attempt
	resp.HasError = strings.TrimSpace(st.LastError) != ""
	resp.State = swarm.SanitizeWatchBridgeState(st.Configured, st.State)
	body, _ := json.Marshal(resp)
	s.watchEffects.commit(req.EffectKey, "watch_reconnect", "", canonDig, http.StatusOK, body)
	writeRawJSON(w, http.StatusOK, body)
}

func (s *Server) serveSupervisorReviewPort(w http.ResponseWriter, r *http.Request, rc routeClassification, principal string) {
	if s.cfg.Swarms == nil {
		writeReviewPortError(w, http.StatusServiceUnavailable, contract.NewError(contract.ErrKindTransient, contract.ReasonDispatchUnknown, "swarm manager unavailable"))
		return
	}
	port := s.cfg.Swarms.ReviewPort()

	// Determine allowed swarms for eventumd-supervisor. If ReviewPortAllowedPrincipals
	// is omitted (common when Config{Supervisor: sup} is configured directly),
	// eventumd-supervisor is implicitly allowlisted across active swarms.
	authorizeSwarm := func(swarmID string) bool {
		if len(s.cfg.ReviewPortAllowedPrincipals) > 0 {
			allowed, ok := s.cfg.ReviewPortAllowedPrincipals[PrincipalEventumdSupervisor]
			if !ok {
				writeReviewPortError(w, http.StatusForbidden, contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, "principal not allowlisted"))
				return false
			}
			if swarmID != "" && !reviewPortSwarmAllowed(allowed, swarmID) {
				writeReviewPortError(w, http.StatusForbidden, contract.NewError(contract.ErrKindDenied, contract.ReasonAudienceMismatch, "principal lacks scope for swarm"))
				return false
			}
		}
		if hdrSwarm := strings.TrimSpace(r.Header.Get(evnectere.HeaderReviewSwarmID)); hdrSwarm != "" && swarmID != "" && hdrSwarm != swarmID {
			writeReviewPortError(w, http.StatusForbidden, contract.NewError(contract.ErrKindDenied, contract.ReasonAudienceMismatch, "swarm header mismatch"))
			return false
		}
		return true
	}

	switch rc.kind {
	case "review_capabilities":
		if !authorizeSwarm(strings.TrimSpace(r.URL.Query().Get("swarm_id"))) {
			return
		}
		caps := evnectere.LiveReviewCapabilities(evnectere.DefaultReviewPortVersion, !s.cfg.Supervisor.InProcess())
		writeJSON(w, http.StatusOK, caps)

	case "review_observe":
		scope := reviewScopeFromQuery(r.URL.Query(), principal)
		if !authorizeSwarm(scope.SwarmID) {
			return
		}
		resp, err := port.ObserveReviews(r.Context(), scope, evnectere.ReviewCursor(r.URL.Query().Get("after_cursor")))
		if err != nil {
			writeReviewPortError(w, reviewHTTPStatus(err), err)
			return
		}
		writeJSON(w, http.StatusOK, resp)

	case "review_snapshot":
		scope := reviewScopeFromQuery(r.URL.Query(), principal)
		if !authorizeSwarm(scope.SwarmID) {
			return
		}
		snap, err := port.SnapshotReviews(r.Context(), scope)
		if err != nil {
			writeReviewPortError(w, reviewHTTPStatus(err), err)
			return
		}
		writeJSON(w, http.StatusOK, snap)

	case "review_lookup":
		scope := reviewScopeFromQuery(r.URL.Query(), principal)
		if !authorizeSwarm(scope.SwarmID) {
			return
		}
		res, err := port.LookupRepair(r.Context(), scope, rc.effectKey, r.URL.Query().Get("expected_digest"))
		if err != nil {
			writeReviewPortError(w, reviewHTTPStatus(err), err)
			return
		}
		if !res.Found {
			writeReviewPortError(w, http.StatusNotFound, contract.NewError(contract.ErrKindPermanent, contract.ReasonNotFound, "repair effect_key not found"))
			return
		}
		writeJSON(w, http.StatusOK, res)

	case "review_repair":
		s.executeGuardedReviewRepair(w, r, principal, authorizeSwarm)

	default:
		writeErr(w, http.StatusForbidden, "forbidden")
	}
}

func (s *Server) handleGuardedAdminReviewRepair(w http.ResponseWriter, r *http.Request) bool {
	if s.cfg.Swarms == nil {
		return false
	}
	if len(s.cfg.ReviewPortAllowedPrincipals) == 0 {
		writeReviewPortError(w, http.StatusForbidden, contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, "review port principal allowlist not configured"))
		return true
	}
	principal := strings.TrimSpace(r.Header.Get(evnectere.HeaderReviewPrincipal))
	if principal == "" {
		writeReviewPortError(w, http.StatusUnauthorized, contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, "missing principal header"))
		return true
	}
	allowed, ok := s.cfg.ReviewPortAllowedPrincipals[principal]
	if !ok {
		writeReviewPortError(w, http.StatusForbidden, contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, "principal not allowlisted"))
		return true
	}
	authorizeSwarm := func(swarmID string) bool {
		if swarmID != "" && !reviewPortSwarmAllowed(allowed, swarmID) {
			writeReviewPortError(w, http.StatusForbidden, contract.NewError(contract.ErrKindDenied, contract.ReasonAudienceMismatch, "principal lacks scope for swarm"))
			return false
		}
		if hdrSwarm := strings.TrimSpace(r.Header.Get(evnectere.HeaderReviewSwarmID)); hdrSwarm != "" && swarmID != "" && hdrSwarm != swarmID {
			writeReviewPortError(w, http.StatusForbidden, contract.NewError(contract.ErrKindDenied, contract.ReasonAudienceMismatch, "swarm header mismatch"))
			return false
		}
		return true
	}
	s.executeGuardedReviewRepair(w, r, principal, authorizeSwarm)
	return true
}

func (s *Server) executeGuardedReviewRepair(w http.ResponseWriter, r *http.Request, principal string, authorizeSwarm func(string) bool) {
	hdrSwarm := strings.TrimSpace(r.Header.Get(evnectere.HeaderReviewSwarmID))
	if !authorizeSwarm(hdrSwarm) {
		return
	}
	var req evnectere.RepairPendingSlotRequest
	if _, err := decodeWatchJSONStrict(r, &req); err != nil {
		writeReviewPortError(w, http.StatusBadRequest, contract.WrapError(contract.ErrKindInvalid, contract.ReasonUnknownField, "decode repair JSON", err))
		return
	}
	if !authorizeSwarm(req.Scope.SwarmID) {
		return
	}
	req.Scope.CallerPrincipal = principal
	if req.RequestedBy == "" {
		req.RequestedBy = principal
	}
	if err := req.Validate(); err != nil {
		writeReviewPortError(w, reviewHTTPStatus(err), err)
		return
	}
	canonDig, err := req.CanonicalDigest()
	if err != nil {
		writeReviewPortError(w, http.StatusBadRequest, err)
		return
	}
	fenceKey := "rp:" + req.EffectKey
	fence, fErr := s.watchEffects.begin(r.Context(), fenceKey, "review_repair", req.Scope.SwarmID, canonDig)
	if fErr != nil {
		writeReviewPortError(w, http.StatusInternalServerError, contract.NewError(contract.ErrKindTransient, contract.ReasonDispatchUnknown, "effect fence failure"))
		return
	}
	switch fence.Decision {
	case watchDecisionConflict:
		writeReviewPortError(w, http.StatusConflict, contract.NewError(contract.ErrKindConflict, contract.ReasonReceiptMismatch, "effect_key conflict"))
		return
	case watchDecisionReplay:
		writeRawJSON(w, fence.Status, fence.Body)
		return
	case watchDecisionRateLimited:
		writeReviewPortError(w, http.StatusTooManyRequests, contract.NewError(contract.ErrKindTransient, contract.ReasonDispatchUnknown, "repair rate limit exceeded"))
		return
	}

	res, rErr := s.cfg.Swarms.ReviewPort().RepairPendingSlot(r.Context(), req)
	if rErr != nil {
		s.watchEffects.abortPending(fenceKey, canonDig)
		writeReviewPortError(w, reviewHTTPStatus(rErr), rErr)
		return
	}
	if res.Outcome == evnectere.RepairBlocked {
		// Mirror review_port_repair.go: transient blocked outcome should not lock out retries.
		s.watchEffects.abortPending(fenceKey, canonDig)
		writeJSON(w, http.StatusOK, res)
		return
	}
	body, _ := json.Marshal(res)
	s.watchEffects.commit(fenceKey, "review_repair", req.Scope.SwarmID, canonDig, http.StatusOK, body)
	writeRawJSON(w, http.StatusOK, body)
}

func reviewScopeFromQuery(q url.Values, principal string) evnectere.ReviewScope {
	return evnectere.ReviewScope{
		Namespace:       q.Get("namespace"),
		SwarmID:         q.Get("swarm_id"),
		TaskName:        q.Get("task_name"),
		GoalID:          q.Get("goal_id"),
		ProtocolID:      q.Get("protocol_id"),
		StageID:         q.Get("stage_id"),
		CallerPrincipal: principal,
	}
}

func reviewPortSwarmAllowed(allowed []string, target string) bool {
	for _, s := range allowed {
		if s == "*" || subtle.ConstantTimeCompare([]byte(s), []byte(target)) == 1 {
			return true
		}
	}
	return false
}

func reviewHTTPStatus(err error) int {
	switch contract.ErrorKindOf(err) {
	case contract.ErrKindDenied:
		return http.StatusForbidden
	case contract.ErrKindInvalid:
		return http.StatusBadRequest
	case contract.ErrKindConflict:
		return http.StatusConflict
	case contract.ErrKindUnsupported:
		return http.StatusNotImplemented
	case contract.ErrKindPermanent:
		if contract.IsReason(err, contract.ReasonNotFound) {
			return http.StatusNotFound
		}
		return http.StatusUnprocessableEntity
	case contract.ErrKindTransient:
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

func writeRawJSON(w http.ResponseWriter, status int, body json.RawMessage) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
