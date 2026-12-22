package server

import (
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type quotaBurnPostReq struct {
	BucketID         string  `json:"bucket_id"`
	Unit             string  `json:"unit,omitempty"`
	RemainingPct     float64 `json:"remaining_pct"`
	TotalDeltaPct    float64 `json:"total_delta_pct"`
	TotalDeltaWTUEst float64 `json:"total_delta_wtu_est"`
}

type quotaTelemetryHealthProvider interface {
	QuotaTelemetryHealth() swarm.QuotaTelemetryHealth
}

func (s *Server) quotaTelemetryHealth() *swarm.QuotaTelemetryHealth {
	if s == nil || s.cfg.Swarms == nil {
		return nil
	}
	if hp, ok := any(s.cfg.Swarms).(quotaTelemetryHealthProvider); ok {
		h := hp.QuotaTelemetryHealth()
		return &h
	}
	return nil
}

func parseTelemetryQueryWindow(q url.Values, defaultLimit int) (sinceNs int64, limit int, errMsg string) {
	if rawSince := strings.TrimSpace(q.Get("since_ns")); rawSince != "" {
		v, err := strconv.ParseInt(rawSince, 10, 64)
		if err != nil || v < 0 {
			return 0, 0, "since_ns must be a non-negative integer"
		}
		sinceNs = v
	}
	limit = defaultLimit
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n < 0 {
			return 0, 0, "limit must be a non-negative integer"
		}
		if n > 0 {
			limit = min(n, maxTelemetryQueryLimit)
		}
	}
	return sinceNs, limit, ""
}

func (s *Server) handleTelemetryQuotaRouting(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	sinceNs, limit, errMsg := parseTelemetryQueryWindow(q, defaultTelemetryQueryLimit)
	if errMsg != "" {
		writeErr(w, http.StatusBadRequest, errMsg)
		return
	}
	filter := decisions.RoutingEventFilter{
		BucketID:     strings.TrimSpace(q.Get("bucket_id")),
		Reason:       strings.TrimSpace(q.Get("reason")),
		ExperimentID: strings.TrimSpace(q.Get("experiment_id")),
		SwarmID:      strings.TrimSpace(q.Get("swarm_id")),
		SinceNs:      sinceNs,
		Limit:        limit,
	}
	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeExperimentStoreErr(w, "quota_routing_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"summary": decisions.RoutingEventSummary{
				ByReason: map[string]int{},
				ByBucket: map[string]int{},
				ByModel:  map[string]int{},
			},
			"events": []decisions.RoutingEvent{},
		})
		return
	}
	ctx := r.Context()
	summary, err := st.SummarizeRoutingEvents(ctx, filter)
	if err != nil {
		writeExperimentStoreErr(w, "quota_routing_summary", err)
		return
	}
	events, err := st.ListRoutingEvents(ctx, filter)
	if err != nil {
		writeExperimentStoreErr(w, "quota_routing_list", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"summary": summary,
		"events":  nonNilSlice(events),
	})
}

func (s *Server) handleTelemetryQuotaOvershoots(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	sinceNs, limit, errMsg := parseTelemetryQueryWindow(q, defaultTelemetryQueryLimit)
	if errMsg != "" {
		writeErr(w, http.StatusBadRequest, errMsg)
		return
	}
	filter := decisions.QuotaOvershootFilter{
		BucketID: strings.TrimSpace(q.Get("bucket_id")),
		Origin:   strings.TrimSpace(q.Get("origin")),
		Family:   strings.TrimSpace(q.Get("family")),
		SwarmID:  strings.TrimSpace(q.Get("swarm_id")),
		SinceNs:  sinceNs,
		Limit:    limit,
	}
	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeExperimentStoreErr(w, "quota_overshoots_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"summary": decisions.QuotaOvershootSummary{
				ByOrigin: map[string]int{},
				ByBucket: map[string]int{},
			},
			"overshoots": []decisions.QuotaOvershoot{},
		})
		return
	}
	ctx := r.Context()
	summary, err := st.SummarizeQuotaOvershoots(ctx, filter)
	if err != nil {
		writeExperimentStoreErr(w, "quota_overshoots_summary", err)
		return
	}
	overshoots, err := st.ListQuotaOvershoots(ctx, filter)
	if err != nil {
		writeExperimentStoreErr(w, "quota_overshoots_list", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"summary":    summary,
		"overshoots": nonNilSlice(overshoots),
	})
}

func (s *Server) handleTelemetryQuotaCycles(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	sinceNs, limit, errMsg := parseTelemetryQueryWindow(q, defaultTelemetryQueryLimit)
	if errMsg != "" {
		writeErr(w, http.StatusBadRequest, errMsg)
		return
	}
	filter := decisions.QuotaCycleFilter{
		BucketID:       strings.TrimSpace(q.Get("bucket_id")),
		Family:         strings.TrimSpace(q.Get("family")),
		ScopeKey:       strings.TrimSpace(q.Get("scope_key")),
		EvidenceSource: strings.TrimSpace(q.Get("evidence_source")),
		Confidence:     strings.TrimSpace(q.Get("confidence")),
		SinceNs:        sinceNs,
		Limit:          limit,
	}
	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeExperimentStoreErr(w, "quota_cycles_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		resp := map[string]any{
			"cycles": []decisions.QuotaCycleSummary{},
		}
		if h := s.quotaTelemetryHealth(); h != nil {
			resp["health"] = h
		}
		writeJSON(w, http.StatusOK, resp)
		return
	}
	cycles, err := st.ListQuotaCycleSummaries(r.Context(), filter)
	if err != nil {
		writeExperimentStoreErr(w, "quota_cycles_list", err)
		return
	}
	resp := map[string]any{
		"cycles": nonNilSlice(cycles),
	}
	if h := s.quotaTelemetryHealth(); h != nil {
		resp["health"] = h
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleTelemetryQuotaBurnList(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	sinceNs, limit, errMsg := parseTelemetryQueryWindow(q, defaultTelemetryQueryLimit)
	if errMsg != "" {
		writeErr(w, http.StatusBadRequest, errMsg)
		return
	}
	filter := decisions.QuotaBurnFilter{
		BucketID: strings.TrimSpace(q.Get("bucket_id")),
		SinceNs:  sinceNs,
		Limit:    limit,
	}
	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeExperimentStoreErr(w, "quota_burn_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		resp := map[string]any{
			"ticks": []decisions.QuotaBurnTick{},
		}
		if h := s.quotaTelemetryHealth(); h != nil {
			resp["health"] = h
		}
		writeJSON(w, http.StatusOK, resp)
		return
	}
	ticks, err := st.ListQuotaBurnTicks(r.Context(), filter)
	if err != nil {
		writeExperimentStoreErr(w, "quota_burn_list", err)
		return
	}
	resp := map[string]any{
		"ticks": nonNilSlice(ticks),
	}
	if h := s.quotaTelemetryHealth(); h != nil {
		resp["health"] = h
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleTelemetryQuotaBurnPost(w http.ResponseWriter, r *http.Request) {
	var req quotaBurnPostReq
	if err := decodeExperimentJSONBody(r, &req, false); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	bucketID := strings.TrimSpace(req.BucketID)
	if bucketID == "" {
		writeErr(w, http.StatusBadRequest, "bucket_id is required")
		return
	}
	if math.IsNaN(req.RemainingPct) || math.IsInf(req.RemainingPct, 0) ||
		math.IsNaN(req.TotalDeltaPct) || math.IsInf(req.TotalDeltaPct, 0) ||
		math.IsNaN(req.TotalDeltaWTUEst) || math.IsInf(req.TotalDeltaWTUEst, 0) {
		writeErr(w, http.StatusBadRequest, "numeric fields must be finite")
		return
	}

	if s.cfg.Swarms != nil && s.cfg.Swarms.JevRunner() != nil && s.cfg.Swarms.JevRunner().Store() != nil {
		if sampler, ok := any(s.cfg.Swarms).(quotaBurnSampler); ok {
			tick, err := sampler.SampleQuotaBurnAttribution(r.Context(), bucketID, req.RemainingPct, req.TotalDeltaPct, req.TotalDeltaWTUEst)
			if err != nil {
				writeExperimentStoreErr(w, "quota_burn_sample", err)
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"tick": tick})
			return
		}
	}

	st, owned, err := s.resolveExperimentStore(true)
	if err != nil {
		writeExperimentStoreErr(w, "quota_burn_post_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeErr(w, http.StatusServiceUnavailable, "experiment store unavailable")
		return
	}
	nowNs := time.Now().UTC().UnixNano()
	unit := strings.TrimSpace(req.Unit)
	if unit == "" {
		if strings.Contains(strings.ToLower(bucketID), "wtu") || req.TotalDeltaWTUEst != 0 {
			unit = "WTU"
		} else {
			unit = "calls"
		}
	} else if strings.EqualFold(unit, "wtu") {
		unit = "WTU"
	} else {
		unit = strings.ToLower(unit)
	}
	invalidityReason := "no_local_attribution"
	if req.TotalDeltaPct > 0 {
		invalidityReason = "reset_or_upward_delta"
	}
	signedResidual := 0.0
	if unit == "WTU" {
		signedResidual = req.TotalDeltaWTUEst
	}
	tick := decisions.QuotaBurnTick{
		BucketID:                  bucketID,
		Unit:                      unit,
		InvalidityReason:          invalidityReason,
		TsNs:                      nowNs,
		RemainingPct:              req.RemainingPct,
		TotalDeltaPct:             req.TotalDeltaPct,
		TotalDeltaWTUEst:          req.TotalDeltaWTUEst,
		KnownLocalDelta:           0,
		SignedResidual:            signedResidual,
		UnattributedExternalDelta: 0,
		CoveragePct:               0,
		CreatedAtNs:               nowNs,
	}
	if err := st.RecordQuotaBurnTick(r.Context(), tick); err != nil {
		writeExperimentStoreErr(w, "quota_burn_post", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tick": tick})
}

func (s *Server) handleTelemetryFariCandidates(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	sinceNs, limit, errMsg := parseTelemetryQueryWindow(q, defaultFariCandidateListLimit)
	if errMsg != "" {
		writeErr(w, http.StatusBadRequest, errMsg)
		return
	}
	minScore := defaultFariCandidateMinScore
	if rawMin := strings.TrimSpace(q.Get("min_score")); rawMin != "" {
		n, err := strconv.Atoi(rawMin)
		if err != nil || n < 0 || n > 100 {
			writeErr(w, http.StatusBadRequest, "min_score must be an integer in [0, 100]")
			return
		}
		minScore = n
	}
	filter := decisions.FariCandidateFilter{
		SwarmID:      strings.TrimSpace(q.Get("swarm_id")),
		TaskName:     strings.TrimSpace(q.Get("task_name")),
		FilePath:     strings.TrimSpace(q.Get("file_path")),
		ExperimentID: strings.TrimSpace(q.Get("experiment_id")),
		SinceNs:      sinceNs,
		MinScore:     minScore,
		Limit:        limit,
	}
	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeExperimentStoreErr(w, "fari_candidates_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"candidates": []decisions.FariCandidate{},
		})
		return
	}
	cands, err := st.ListFariCandidates(r.Context(), filter)
	if err != nil {
		writeExperimentStoreErr(w, "fari_candidates_list", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"candidates": nonNilSlice(cands),
	})
}
