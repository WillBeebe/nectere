package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

const (
	maxExperimentBodyBytes        = 1 << 20 // 1 MiB
	defaultExperimentTransLimit   = 50
	maxExperimentTransLimit       = 500
	defaultScheduleHistoryLimit   = 50
	defaultTelemetryQueryLimit    = 100
	maxTelemetryQueryLimit        = 1000
	defaultFariCandidateMinScore  = 60
	defaultFariCandidateListLimit = 50
	experimentAuditTimeout        = 5 * time.Second
)

// Optional interfaces satisfied by *swarm.Manager once runtime hooks are wired.
// Defined locally so internal/server compiles independently of swarm hook tasks.
type (
	experimentCacheRefresher interface {
		RefreshExperimentCache(context.Context)
	}
	experimentCacheRefresherErr interface {
		RefreshExperimentCache(context.Context) error
	}
	quotaBurnSampler interface {
		SampleQuotaBurnAttribution(ctx context.Context, bucketID string, remainingPct, totalDeltaPct, totalDeltaWTUEst float64) (decisions.QuotaBurnTick, error)
	}
)

func (s *Server) refreshSwarmExperimentCache(ctx context.Context) {
	if s == nil || s.cfg.Swarms == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	switch r := any(s.cfg.Swarms).(type) {
	case experimentCacheRefresher:
		r.RefreshExperimentCache(ctx)
	case experimentCacheRefresherErr:
		_ = r.RefreshExperimentCache(ctx)
	}
}

type experimentUpsertReq struct {
	ExperimentID      string                      `json:"experiment_id"`
	FlagKey           string                      `json:"flag_key"`
	Layer             string                      `json:"layer"`
	LayerMode         string                      `json:"layer_mode"`
	Salt              string                      `json:"salt"`
	State             string                      `json:"state"`
	Description       string                      `json:"description"`
	Owner             string                      `json:"owner"`
	PrimaryMetric     string                      `json:"primary_metric"`
	ManagedBy         string                      `json:"managed_by"`
	Creator           string                      `json:"creator"`
	PolicyRev         string                      `json:"policy_rev"`
	AllowedSourceKind string                      `json:"allowed_source_kind"`
	RolloutStage      string                      `json:"rollout_stage"`
	Config            *decisions.ExperimentConfig `json:"config"`
	BucketStart       *int                        `json:"bucket_start"`
	BucketEnd         *int                        `json:"bucket_end"`
	MaxCostUSD        float64                     `json:"max_cost_usd"`
	MaxDurationSec    int64                       `json:"max_duration_sec"`
	MaxTrials         int                         `json:"max_trials"`
	TreatmentPct      int                         `json:"treatment_pct"`
}

type experimentEpochBumpReq struct {
	Reason                string `json:"reason"`
	RuntimeVersion        string `json:"runtime_version"`
	GitSHA                string `json:"git_sha"`
	GraduatedExperimentID string `json:"graduated_experiment_id"`
	Actor                 string `json:"actor"`
}

type experimentEvaluateReq struct {
	ExperimentID string `json:"experiment_id"`
	Actor        string `json:"actor"`
	Apply        bool   `json:"apply"`
}

type experimentSetPctReq struct {
	Reason       string `json:"reason"`
	Actor        string `json:"actor"`
	TreatmentPct *int   `json:"treatment_pct"`
	BucketStart  *int   `json:"bucket_start"`
	BucketEnd    *int   `json:"bucket_end"`
}

type experimentSetStateReq struct {
	State  string `json:"state"`
	Reason string `json:"reason"`
	Actor  string `json:"actor"`
}

type experimentScheduleSyncReq struct {
	Force bool `json:"force"`
}

type experimentScheduleReplayReq struct {
	ExperimentID   string `json:"experiment_id"`
	ScheduleSHA256 string `json:"schedule_sha256"`
	NowSec         uint64 `json:"now_sec"`
}

// experimentEvaluateItem pairs an evaluation result with optional applied mutation metadata.
// Pointer-containing fields precede scalar fields.
type experimentEvaluateItem struct {
	Conflict   string                          `json:"conflict,omitempty"`
	Transition *decisions.ExperimentTransition `json:"transition,omitempty"`
	Experiment *decisions.ExperimentSpec       `json:"experiment,omitempty"`
	Evaluation decisions.ExperimentEvaluation  `json:"evaluation"`
	Applied    bool                            `json:"applied"`
}

func defaultInitialRuntimeEpoch() decisions.RuntimeEpoch {
	return decisions.RuntimeEpoch{
		Epoch:  1,
		Reason: "initial",
		Actor:  "system",
	}
}

// resolveExperimentStore prefers s.cfg.Swarms.JevRunner().Store(), then s.getJev().Store(),
// falling back to decisions.OpenStore(decisions.ResolveShadowDBPath(s.cfg.DataDir)).
// When createIfMissing is false and no DB file exists on disk yet, it returns (nil, nil, nil)
// without creating jev_shadow.db. Callers must close owned when non-nil.
func (s *Server) resolveExperimentStore(createIfMissing bool) (st, owned *decisions.Store, err error) {
	if s.cfg.Swarms != nil {
		if r := s.cfg.Swarms.JevRunner(); r != nil && r.Store() != nil {
			return r.Store(), nil, nil
		}
	}
	if r := s.getJev(); r != nil && r.Store() != nil {
		return r.Store(), nil, nil
	}
	dataDir := strings.TrimSpace(s.cfg.DataDir)
	if dataDir == "" {
		return nil, nil, nil
	}
	dbPath := decisions.ResolveShadowDBPath(dataDir)
	if !createIfMissing {
		fi, statErr := os.Stat(dbPath)
		if statErr != nil {
			if os.IsNotExist(statErr) {
				return nil, nil, nil
			}
			return nil, nil, statErr
		}
		if fi.IsDir() {
			return nil, nil, fmt.Errorf("experiment store path %q is a directory", dbPath)
		}
	}
	opened, openErr := decisions.OpenStore(dbPath)
	if openErr != nil {
		return nil, nil, openErr
	}
	return opened, opened, nil
}

func decodeExperimentJSONBody(r *http.Request, dst any, allowEmpty bool) error {
	if r == nil || r.Body == nil {
		if allowEmpty {
			return nil
		}
		return errors.New("request body is required")
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxExperimentBodyBytes+1))
	if err != nil {
		return err
	}
	if len(raw) > maxExperimentBodyBytes {
		return fmt.Errorf("request body exceeds %d bytes", maxExperimentBodyBytes)
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		if allowEmpty {
			return nil
		}
		return errors.New("request body is required")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("request body must contain a single JSON object")
	}
	return nil
}

func writeExperimentStoreErr(w http.ResponseWriter, op string, err error) {
	switch {
	case errors.Is(err, decisions.ErrInvalidExperiment):
		writeErr(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, decisions.ErrExperimentNotFound):
		writeErr(w, http.StatusNotFound, err.Error())
	case errors.Is(err, decisions.ErrExperimentBucketOverlap),
		errors.Is(err, decisions.ErrExperimentLayerModeConflict),
		errors.Is(err, decisions.ErrExperimentStateConflict):
		writeErr(w, http.StatusConflict, err.Error())
	default:
		logIfDiskError(op, err)
		writeErr(w, http.StatusInternalServerError, err.Error())
	}
}

func (s *Server) handleTelemetryExperimentsList(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	state := strings.ToLower(strings.TrimSpace(q.Get("state")))
	if state != "" && !decisions.IsValidExperimentState(state) {
		writeErr(w, http.StatusBadRequest, fmt.Sprintf("invalid state %q", state))
		return
	}
	filter := decisions.ExperimentFilter{
		State:   state,
		Layer:   strings.TrimSpace(q.Get("layer")),
		FlagKey: strings.TrimSpace(q.Get("flag_key")),
	}
	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_list_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"experiments":   []decisions.ExperimentSpec{},
			"current_epoch": defaultInitialRuntimeEpoch(),
		})
		return
	}
	exps, err := st.ListExperiments(r.Context(), filter)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_list", err)
		return
	}
	curEpoch, err := st.CurrentRuntimeEpoch(r.Context())
	if err != nil {
		writeExperimentStoreErr(w, "experiments_list_epoch", err)
		return
	}
	policies, pErr := st.ListExperimentPolicies(r.Context())
	if pErr != nil {
		policies = map[string]decisions.ExperimentManagementPolicy{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"experiments":   nonNilSlice(exps),
		"current_epoch": curEpoch,
		"policies":      policies,
	})
}

func (s *Server) handleTelemetryExperimentsUpsert(w http.ResponseWriter, r *http.Request) {
	var req experimentUpsertReq
	if err := decodeExperimentJSONBody(r, &req, false); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.EqualFold(strings.TrimSpace(req.ExperimentID), "completions") {
		writeErr(w, http.StatusBadRequest, "experiment_id \"completions\" is reserved")
		return
	}
	bucketStart, bucketEnd := 0, 100
	if req.BucketStart != nil {
		bucketStart = *req.BucketStart
	}
	if req.BucketEnd != nil {
		bucketEnd = *req.BucketEnd
	}
	spec := decisions.ExperimentSpec{
		ID:            req.ExperimentID,
		FlagKey:       req.FlagKey,
		Layer:         req.Layer,
		LayerMode:     req.LayerMode,
		Salt:          req.Salt,
		State:         req.State,
		Description:   req.Description,
		Owner:         req.Owner,
		PrimaryMetric: req.PrimaryMetric,
		BucketStart:   bucketStart,
		BucketEnd:     bucketEnd,
		TreatmentPct:  req.TreatmentPct,
	}
	if req.Config != nil {
		spec.Config = *req.Config
	}

	s.expMu.Lock()
	defer s.expMu.Unlock()

	st, owned, err := s.resolveExperimentStore(true)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_upsert_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeErr(w, http.StatusServiceUnavailable, "experiment store unavailable")
		return
	}
	var (
		saved       *decisions.ExperimentSpec
		savedPolicy *decisions.ExperimentManagementPolicy
	)
	hasPolicyMeta := strings.TrimSpace(req.ManagedBy) != "" ||
		strings.TrimSpace(req.Creator) != "" ||
		strings.TrimSpace(req.PolicyRev) != "" ||
		strings.TrimSpace(req.AllowedSourceKind) != "" ||
		strings.TrimSpace(req.RolloutStage) != "" ||
		req.MaxTrials > 0 || req.MaxCostUSD > 0 || req.MaxDurationSec > 0
	if hasPolicyMeta {
		pol := decisions.ExperimentManagementPolicy{
			ExperimentID:      spec.ID,
			ManagedBy:         req.ManagedBy,
			Creator:           req.Creator,
			PolicyRev:         req.PolicyRev,
			AllowedSourceKind: req.AllowedSourceKind,
			RolloutStage:      req.RolloutStage,
			MaxTrials:         req.MaxTrials,
			MaxCostUSD:        req.MaxCostUSD,
			MaxDurationSec:    req.MaxDurationSec,
		}
		saved, savedPolicy, err = st.UpsertManagedExperiment(r.Context(), spec, pol)
		if err == nil && strings.TrimSpace(req.RolloutStage) != "" {
			stageActor := firstNonEmpty(strings.TrimSpace(req.Creator), savedPolicy.Creator, saved.Owner)
			stageRef := firstNonEmpty(strings.TrimSpace(req.PolicyRev), savedPolicy.PolicyRev)
			savedPolicy, err = st.RecordExperimentRolloutStage(r.Context(), saved.ID, decisions.ExperimentRolloutReceipt{
				Stage:        req.RolloutStage,
				Status:       "confirmed",
				Actor:        stageActor,
				Reference:    stageRef,
				TreatmentPct: saved.TreatmentPct,
				RuntimeEpoch: saved.RuntimeEpoch,
			})
		}
	} else {
		saved, err = st.UpsertExperiment(r.Context(), spec)
	}
	if err != nil {
		writeExperimentStoreErr(w, "experiments_upsert", err)
		return
	}
	s.refreshSwarmExperimentCache(r.Context())
	resp := map[string]any{"experiment": saved}
	if savedPolicy != nil {
		resp["policy"] = savedPolicy
	}
	writeJSON(w, http.StatusCreated, resp)
}

func (s *Server) handleTelemetryExperimentEpochsList(w http.ResponseWriter, r *http.Request) {
	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_epochs_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"current_epoch": defaultInitialRuntimeEpoch(),
			"epochs":        []decisions.RuntimeEpoch{},
		})
		return
	}
	curEpoch, err := st.CurrentRuntimeEpoch(r.Context())
	if err != nil {
		writeExperimentStoreErr(w, "experiments_epochs_current", err)
		return
	}
	epochs, err := st.ListRuntimeEpochs(r.Context())
	if err != nil {
		writeExperimentStoreErr(w, "experiments_epochs_list", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"current_epoch": curEpoch,
		"epochs":        nonNilSlice(epochs),
	})
}

func (s *Server) handleTelemetryExperimentEpochsBump(w http.ResponseWriter, r *http.Request) {
	var req experimentEpochBumpReq
	if err := decodeExperimentJSONBody(r, &req, false); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.Reason) == "" {
		writeErr(w, http.StatusBadRequest, "reason is required")
		return
	}

	s.expMu.Lock()
	defer s.expMu.Unlock()

	st, owned, err := s.resolveExperimentStore(true)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_epoch_bump_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeErr(w, http.StatusServiceUnavailable, "experiment store unavailable")
		return
	}
	ep, err := st.BumpRuntimeEpoch(r.Context(), decisions.RuntimeEpoch{
		RuntimeVersion:        req.RuntimeVersion,
		GitSHA:                req.GitSHA,
		Reason:                req.Reason,
		GraduatedExperimentID: req.GraduatedExperimentID,
		Actor:                 firstNonEmpty(strings.TrimSpace(req.Actor), "http"),
	})
	if err != nil {
		writeExperimentStoreErr(w, "experiments_epoch_bump", err)
		return
	}
	s.refreshSwarmExperimentCache(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{"epoch": ep})
}

func (s *Server) handleTelemetryExperimentGet(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeErr(w, http.StatusBadRequest, "experiment id is required")
		return
	}
	if strings.EqualFold(id, "completions") {
		s.handleTelemetryExperimentsCompletions(w, r)
		return
	}
	limit := defaultExperimentTransLimit
	if rawLimit := strings.TrimSpace(r.URL.Query().Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, "limit must be a non-negative integer")
			return
		}
		if n > 0 {
			limit = min(n, maxExperimentTransLimit)
		}
	}
	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_get_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeErr(w, http.StatusNotFound, decisions.ErrExperimentNotFound.Error())
		return
	}
	ctx := r.Context()
	exp, err := st.GetExperiment(ctx, id)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_get", err)
		return
	}
	stats, err := st.AggregateExperimentStats(ctx, id, 0)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_get_stats", err)
		return
	}
	eval, err := st.EvaluateExperiment(ctx, id, time.Now().UTC())
	if err != nil {
		writeExperimentStoreErr(w, "experiments_get_eval", err)
		return
	}
	transitions, err := st.ListExperimentTransitions(ctx, id, limit)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_get_transitions", err)
		return
	}
	curEpoch, err := st.CurrentRuntimeEpoch(ctx)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_get_epoch", err)
		return
	}
	pol, _ := st.GetExperimentPolicy(ctx, id)
	_, openGaps, _ := st.HasOpenTelemetryGaps(ctx, id)
	resp := map[string]any{
		"experiment":           exp,
		"stats":                stats,
		"evaluation":           eval,
		"transitions":          nonNilSlice(transitions),
		"current_epoch":        curEpoch,
		"open_gaps":            openGaps,
		"fari_schedule_sha256": decisions.ExperimentScheduleSHA256(),
	}
	if pol != nil {
		resp["policy"] = pol
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleTelemetryExperimentsCompletions(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var (
		sinceSeq  int64
		useCursor bool
	)
	if rawSince := strings.TrimSpace(q.Get("since_seq")); rawSince != "" {
		n, err := strconv.ParseInt(rawSince, 10, 64)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, "since_seq must be a non-negative integer")
			return
		}
		sinceSeq = n
	} else if strings.TrimSpace(q.Get("cursor")) != "" {
		useCursor = true
	}

	limit := 100
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, "limit must be a non-negative integer")
			return
		}
		if n > 0 {
			limit = min(n, 1000)
		}
	}

	sourceKind := strings.TrimSpace(q.Get("source_kind"))
	if sourceKind != "" {
		norm, ok := decisions.NormalizeCompletionSourceKind(sourceKind)
		if !ok {
			writeErr(w, http.StatusBadRequest, fmt.Sprintf("invalid source_kind %q", sourceKind))
			return
		}
		sourceKind = norm
	}
	cursorName := strings.TrimSpace(q.Get("cursor"))
	if cursorName == "" {
		cursorName = "default"
	}

	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_completions_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeJSON(w, http.StatusOK, decisions.ExperimentCompletionFeedPage{
			Events:     []decisions.ExperimentCompletionEvent{},
			CursorName: cursorName,
			SourceKind: sourceKind,
			SinceSeq:   sinceSeq,
			NextSeq:    sinceSeq,
		})
		return
	}

	page, err := st.ListExperimentCompletions(r.Context(), decisions.ExperimentCompletionFilter{
		SourceKind:   sourceKind,
		ExperimentID: strings.TrimSpace(q.Get("experiment_id")),
		CursorName:   cursorName,
		SinceSeq:     sinceSeq,
		Limit:        limit,
		UseCursor:    useCursor,
	})
	if err != nil {
		writeExperimentStoreErr(w, "experiments_completions_list", err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func recordManualTransitionAudit(parentCtx context.Context, st *decisions.Store, tr decisions.ExperimentTransition) (*decisions.ExperimentTransition, error) {
	auditCtx, cancel := context.WithTimeout(context.WithoutCancel(parentCtx), experimentAuditTimeout)
	defer cancel()
	return st.RecordExperimentTransition(auditCtx, tr)
}

func (s *Server) handleTelemetryExperimentSetPct(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeErr(w, http.StatusBadRequest, "experiment id is required")
		return
	}
	var req experimentSetPctReq
	if err := decodeExperimentJSONBody(r, &req, false); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.TreatmentPct == nil {
		writeErr(w, http.StatusBadRequest, "treatment_pct is required")
		return
	}

	s.expMu.Lock()
	defer s.expMu.Unlock()

	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_pct_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		if strings.TrimSpace(s.cfg.DataDir) == "" {
			writeErr(w, http.StatusServiceUnavailable, "experiment store unavailable")
			return
		}
		writeErr(w, http.StatusNotFound, decisions.ErrExperimentNotFound.Error())
		return
	}
	ctx := r.Context()
	before, err := st.GetExperiment(ctx, id)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_pct_get", err)
		return
	}
	after, err := st.SetExperimentPercentage(ctx, id, *req.TreatmentPct, req.BucketStart, req.BucketEnd)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_pct_set", err)
		return
	}
	var tr *decisions.ExperimentTransition
	if before.TreatmentPct != after.TreatmentPct || before.BucketStart != after.BucketStart || before.BucketEnd != after.BucketEnd {
		reason := strings.TrimSpace(req.Reason)
		if before.BucketStart != after.BucketStart || before.BucketEnd != after.BucketEnd {
			sliceNote := fmt.Sprintf("buckets [%d,%d)->[%d,%d)", before.BucketStart, before.BucketEnd, after.BucketStart, after.BucketEnd)
			if reason != "" {
				reason += " (" + sliceNote + ")"
			} else {
				reason = sliceNote
			}
		}
		tr, err = recordManualTransitionAudit(ctx, st, decisions.ExperimentTransition{
			ExperimentID: after.ID,
			Action:       "manual_set_pct",
			FromState:    before.State,
			ToState:      after.State,
			FromPct:      before.TreatmentPct,
			ToPct:        after.TreatmentPct,
			Actor:        firstNonEmpty(strings.TrimSpace(req.Actor), "http"),
			Reason:       reason,
		})
		if err != nil {
			writeExperimentStoreErr(w, "experiments_pct_audit", err)
			return
		}
	}
	s.refreshSwarmExperimentCache(ctx)
	writeJSON(w, http.StatusOK, map[string]any{
		"experiment": after,
		"transition": tr,
	})
}

func (s *Server) handleTelemetryExperimentSetState(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeErr(w, http.StatusBadRequest, "experiment id is required")
		return
	}
	var req experimentSetStateReq
	if err := decodeExperimentJSONBody(r, &req, false); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	targetState := strings.ToLower(strings.TrimSpace(req.State))
	if targetState == "" {
		writeErr(w, http.StatusBadRequest, "state is required")
		return
	}
	if !decisions.IsValidExperimentState(targetState) {
		writeErr(w, http.StatusBadRequest, fmt.Sprintf("invalid state %q", req.State))
		return
	}

	s.expMu.Lock()
	defer s.expMu.Unlock()

	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_state_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		if strings.TrimSpace(s.cfg.DataDir) == "" {
			writeErr(w, http.StatusServiceUnavailable, "experiment store unavailable")
			return
		}
		writeErr(w, http.StatusNotFound, decisions.ErrExperimentNotFound.Error())
		return
	}
	ctx := r.Context()
	before, err := st.GetExperiment(ctx, id)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_state_get", err)
		return
	}
	after, err := st.SetExperimentState(ctx, id, targetState)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_state_set", err)
		return
	}
	var tr *decisions.ExperimentTransition
	if before.State != after.State {
		tr, err = recordManualTransitionAudit(ctx, st, decisions.ExperimentTransition{
			ExperimentID: after.ID,
			Action:       "manual_" + after.State,
			FromState:    before.State,
			ToState:      after.State,
			FromPct:      before.TreatmentPct,
			ToPct:        after.TreatmentPct,
			Actor:        firstNonEmpty(strings.TrimSpace(req.Actor), "http"),
			Reason:       strings.TrimSpace(req.Reason),
		})
		if err != nil {
			writeExperimentStoreErr(w, "experiments_state_audit", err)
			return
		}
	}
	s.refreshSwarmExperimentCache(ctx)
	writeJSON(w, http.StatusOK, map[string]any{
		"experiment": after,
		"transition": tr,
	})
}

func (s *Server) handleTelemetryExperimentsEvaluate(w http.ResponseWriter, r *http.Request) {
	var req experimentEvaluateReq
	if err := decodeExperimentJSONBody(r, &req, true); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	targetID := strings.TrimSpace(req.ExperimentID)
	actor := firstNonEmpty(strings.TrimSpace(req.Actor), "http")

	if req.Apply {
		s.expMu.Lock()
		defer s.expMu.Unlock()
	}

	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_eval_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		if req.Apply && strings.TrimSpace(s.cfg.DataDir) == "" {
			writeErr(w, http.StatusServiceUnavailable, "experiment store unavailable")
			return
		}
		if targetID != "" {
			writeErr(w, http.StatusNotFound, decisions.ErrExperimentNotFound.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"dry_run":       !req.Apply,
			"current_epoch": defaultInitialRuntimeEpoch(),
			"results":       []experimentEvaluateItem{},
		})
		return
	}

	ctx := r.Context()
	now := time.Now().UTC()
	var evals []decisions.ExperimentEvaluation
	if targetID != "" {
		ev, evErr := st.EvaluateExperiment(ctx, targetID, now)
		if evErr != nil {
			writeExperimentStoreErr(w, "experiments_eval", evErr)
			return
		}
		evals = []decisions.ExperimentEvaluation{ev}
	} else {
		evals, err = st.EvaluateAllExperiments(ctx, now)
		if err != nil {
			writeExperimentStoreErr(w, "experiments_eval_all", err)
			return
		}
	}

	results := make([]experimentEvaluateItem, 0, len(evals))
	for _, ev := range evals {
		item := experimentEvaluateItem{Evaluation: ev}
		if req.Apply {
			tr, updated, aErr := st.ApplyEvaluationAction(ctx, ev, actor, now)
			if aErr != nil {
				if errors.Is(aErr, decisions.ErrExperimentStateConflict) && targetID == "" {
					item.Conflict = aErr.Error()
					results = append(results, item)
					continue
				}
				writeExperimentStoreErr(w, "experiments_eval_apply", aErr)
				return
			}
			item.Transition = tr
			item.Experiment = updated
			item.Applied = tr != nil
		}
		results = append(results, item)
	}

	if req.Apply {
		s.refreshSwarmExperimentCache(ctx)
	}
	curEpoch, err := st.CurrentRuntimeEpoch(ctx)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_eval_epoch", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"dry_run":       !req.Apply,
		"current_epoch": curEpoch,
		"results":       results,
	})
}

func (s *Server) handleTelemetryExperimentScheduleGet(w http.ResponseWriter, r *http.Request) {
	now := time.Now().UTC()
	entries, err := decisions.EvaluateExperimentSchedule(now)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_schedule_get", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"schedule_sha256": decisions.ExperimentScheduleSHA256(),
		"now_utc":         now.Format(time.RFC3339),
		"experiments":     nonNilSlice(entries),
	})
}

func (s *Server) handleTelemetryExperimentScheduleSync(w http.ResponseWriter, r *http.Request) {
	var req experimentScheduleSyncReq
	if err := decodeExperimentJSONBody(r, &req, true); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}

	s.expMu.Lock()
	defer s.expMu.Unlock()

	st, owned, err := s.resolveExperimentStore(true)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_schedule_sync_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeErr(w, http.StatusServiceUnavailable, "experiment store unavailable")
		return
	}
	res, err := st.SyncExperimentScheduleFromFari(r.Context(), time.Now().UTC(), req.Force)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_schedule_sync", err)
		return
	}
	s.refreshSwarmExperimentCache(r.Context())
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleTelemetryExperimentScheduleHistory(w http.ResponseWriter, r *http.Request) {
	limit := defaultScheduleHistoryLimit
	if rawLimit := strings.TrimSpace(r.URL.Query().Get("limit")); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n < 0 {
			writeErr(w, http.StatusBadRequest, "limit must be a non-negative integer")
			return
		}
		if n > 0 {
			limit = min(n, maxExperimentTransLimit)
		}
	}
	st, owned, err := s.resolveExperimentStore(false)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_schedule_history_open", err)
		return
	}
	if owned != nil {
		defer func() { _ = owned.Close() }()
	}
	if st == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"history":  []decisions.ExperimentScheduleHistoryEntry{},
			"verified": true,
			"count":    0,
			"error":    "",
		})
		return
	}
	ctx := r.Context()
	history, err := st.ListExperimentScheduleHistory(ctx, limit)
	if err != nil {
		writeExperimentStoreErr(w, "experiments_schedule_history_list", err)
		return
	}
	verified, count, verifyErr := st.VerifyExperimentScheduleHistory(ctx)
	errStr := ""
	if verifyErr != nil {
		errStr = verifyErr.Error()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"history":  nonNilSlice(history),
		"verified": verified,
		"count":    count,
		"error":    errStr,
	})
}

func (s *Server) handleTelemetryExperimentScheduleReplay(w http.ResponseWriter, r *http.Request) {
	var req experimentScheduleReplayReq
	if err := decodeExperimentJSONBody(r, &req, false); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	expID := strings.TrimSpace(req.ExperimentID)
	if expID == "" {
		writeErr(w, http.StatusBadRequest, "experiment_id is required")
		return
	}
	status, entry, err := decisions.ReplayExperimentSchedule(expID, req.NowSec, req.ScheduleSHA256)
	resp := map[string]any{
		"status":                  status,
		"entry":                   entry,
		"current_schedule_sha256": decisions.ExperimentScheduleSHA256(),
	}
	if err != nil {
		if !errors.Is(err, decisions.ErrExperimentNotFound) {
			writeExperimentStoreErr(w, "experiments_schedule_replay", err)
			return
		}
		resp["error"] = err.Error()
	}
	writeJSON(w, http.StatusOK, resp)
}
