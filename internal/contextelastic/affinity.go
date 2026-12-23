package contextelastic

import "fmt"

// AffinityMode controls whether AffinityRanker only ranks candidates (default)
// or actively advises placement overrides.
type AffinityMode string

const (
	AffinityModeRankingOnly     AffinityMode = "ranking_only"
	AffinityModeActivePlacement AffinityMode = "active_placement"
)

// AffinityChoice names the placement transition evaluated for an eligible worker.
type AffinityChoice string

const (
	AffinityChoiceReuseDirect    AffinityChoice = "reuse_direct"
	AffinityChoiceReuseProjected AffinityChoice = "reuse_projected"
	AffinityChoiceFreshDispatch  AffinityChoice = "fresh_dispatch"
	AffinityChoiceSpawn          AffinityChoice = "spawn"
)

// ScopedArtifactRef identifies an authorized versioned artifact strictly inside one scope.
type ScopedArtifactRef struct {
	ScopeID    string `json:"scope_id"`
	ArtifactID string `json:"artifact_id"`
	Version    uint64 `json:"version"`
	Tokens     int64  `json:"tokens"`
}

// WorkerCandidate describes an existing or fresh worker candidate using only
// opaque metadata, scoped artifact/version refs, and sanitized path summaries.
type WorkerCandidate struct {
	WorkerID                string              `json:"worker_id"`
	ScopeID                 string              `json:"scope_id"`
	Role                    string              `json:"role"`
	Model                   string              `json:"model"`
	Authorized              bool                `json:"authorized"`
	PriorInvolved           bool                `json:"prior_involved"`
	AuthoredTask            bool                `json:"authored_task"`
	ActiveLeaseConflict     bool                `json:"active_lease_conflict"`
	WorktreeConflict        bool                `json:"worktree_conflict"`
	QuotaOK                 bool                `json:"quota_ok"`
	AvailableSlots          int                 `json:"available_slots"`
	LocalityOK              bool                `json:"locality_ok"`
	Idle                    bool                `json:"idle"`
	IsFresh                 bool                `json:"is_fresh"`
	CacheCompatible         bool                `json:"cache_compatible"`
	ProjectionSupported     bool                `json:"projection_supported"`
	ScopedArtifacts         []ScopedArtifactRef `json:"scoped_artifacts,omitempty"`
	PathSetSummary          []string            `json:"path_set_summary,omitempty"`
	StaleBaggageTokens      int64               `json:"stale_baggage_tokens"`
	StartupCostUnits        float64             `json:"startup_cost_units"`
	ReconstructionCostUnits float64             `json:"reconstruction_cost_units"`
	ProjectionCostUnits     float64             `json:"projection_cost_units"`
	QueueDelayUnits         float64             `json:"queue_delay_units"`
	UncertaintyUnits        float64             `json:"uncertainty_units"`
	ConsecutiveAffinityWins int                 `json:"consecutive_affinity_wins"`
}

// AffinityConfig bounds affinity influence and sets the default ranking-only mode.
type AffinityConfig struct {
	Mode                       AffinityMode
	MaxAffinityBoostUnits      float64
	StarvationWaitTurns        uint64
	MaxConsecutiveAffinityWins int
}

// DefaultAffinityConfig returns the safe ranking-only default with anti-starvation bounds.
func DefaultAffinityConfig() AffinityConfig {
	return AffinityConfig{
		Mode:                       AffinityModeRankingOnly,
		MaxAffinityBoostUnits:      5.0,
		StarvationWaitTurns:        5,
		MaxConsecutiveAffinityWins: 3,
	}
}

// AffinityRequest specifies the task's placement requirements and candidate pool.
type AffinityRequest struct {
	TaskID                string              `json:"task_id"`
	TaskScopeID           string              `json:"task_scope_id"`
	TargetRole            string              `json:"target_role"`
	RequiredModelPin      string              `json:"required_model_pin,omitempty"`
	PendingWaitTurns      uint64              `json:"pending_wait_turns"`
	EvidenceAvailable     bool                `json:"evidence_available"`
	RequiredArtifacts     []ScopedArtifactRef `json:"required_artifacts,omitempty"`
	RequiredPathSummaries []string            `json:"required_path_summaries,omitempty"`
	Candidates            []WorkerCandidate   `json:"candidates"`
}

// RankedWorker records hard-filter admissibility, choice, bounded score, and
// any cross-scope leak rejections for one WorkerCandidate.
type RankedWorker struct {
	WorkerID            string         `json:"worker_id"`
	Eligible            bool           `json:"eligible"`
	FilterReason        ReasonCode     `json:"filter_reason,omitempty"`
	Choice              AffinityChoice `json:"choice,omitempty"`
	RawNetSavingsUnits  float64        `json:"raw_net_savings_units"`
	BoundedScoreUnits   float64        `json:"bounded_score_units"`
	OverlapTokens       int64          `json:"overlap_tokens"`
	OverlapPathHits     int            `json:"overlap_path_hits"`
	CrossScopeRejected  int            `json:"cross_scope_rejected"`
	StarvationBounded   bool           `json:"starvation_bounded,omitempty"`
	OriginalPoolOrder   int            `json:"original_pool_order"`
}

// AffinityResult returns ranked workers, selected placement advice, and fallback status.
type AffinityResult struct {
	Mode              AffinityMode   `json:"mode"`
	RankingOnly       bool           `json:"ranking_only"`
	UsedFallback      bool           `json:"used_fallback"`
	StarvationGuarded bool           `json:"starvation_guarded"`
	FallbackReason    ReasonCode     `json:"fallback_reason,omitempty"`
	Recommended       *RankedWorker  `json:"recommended,omitempty"`
	Ranked            []RankedWorker `json:"ranked"`
	Filtered          []RankedWorker `json:"filtered,omitempty"`
}

// AffinityRanker filters ineligible workers first and ranks remaining workers
// by bounded expected setup savings without cross-scope content leakage.
type AffinityRanker struct {
	cfg AffinityConfig
}

// NewAffinityRanker constructs an AffinityRanker defaulting to AffinityModeRankingOnly.
func NewAffinityRanker(cfg AffinityConfig) *AffinityRanker {
	def := DefaultAffinityConfig()
	if cfg.Mode == "" {
		cfg.Mode = def.Mode
	}
	if cfg.MaxAffinityBoostUnits <= 0 {
		cfg.MaxAffinityBoostUnits = def.MaxAffinityBoostUnits
	}
	if cfg.StarvationWaitTurns == 0 {
		cfg.StarvationWaitTurns = def.StarvationWaitTurns
	}
	if cfg.MaxConsecutiveAffinityWins == 0 {
		cfg.MaxConsecutiveAffinityWins = def.MaxConsecutiveAffinityWins
	}
	return &AffinityRanker{cfg: cfg}
}

// Rank evaluates req.Candidates through hard filters first, enforces scope
// isolation, bounds affinity to prevent starvation, and preserves fallback on missing evidence.
func (r *AffinityRanker) Rank(req AffinityRequest) (AffinityResult, error) {
	if r == nil {
		return AffinityResult{}, fmt.Errorf("%w: nil AffinityRanker", ErrInvalidRecord)
	}
	if err := validateRequiredOpaqueTokens([]opaqueField{
		{"affinity.task_id", req.TaskID},
		{"affinity.task_scope_id", req.TaskScopeID},
	}); err != nil {
		return AffinityResult{}, err
	}
	if !checkRoleValid(req.TargetRole) {
		return AffinityResult{}, fmt.Errorf("%w: affinity.target_role %q invalid", ErrInvalidRecord, req.TargetRole)
	}
	for i, ref := range req.RequiredArtifacts {
		if err := validateRequiredOpaqueTokens([]opaqueField{
			{"affinity.required_artifact.scope_id", ref.ScopeID},
			{"affinity.required_artifact.artifact_id", ref.ArtifactID},
		}); err != nil {
			return AffinityResult{}, fmt.Errorf("required_artifacts[%d]: %w", i, err)
		}
		if ref.ScopeID != req.TaskScopeID {
			return AffinityResult{}, fmt.Errorf("%w: cross-scope required artifact %q != %q", ErrAuthorityDenied, ref.ScopeID, req.TaskScopeID)
		}
	}
	for i, p := range req.RequiredPathSummaries {
		if err := ValidateOpaqueToken(fmt.Sprintf("affinity.required_path[%d]", i), p, true); err != nil {
			return AffinityResult{}, err
		}
	}

	if len(req.RequiredArtifacts) > 256 || len(req.RequiredPathSummaries) > 256 || len(req.Candidates) > 256 {
		return AffinityResult{}, fmt.Errorf("%w: affinity input exceeds Fari bounds", ErrInvalidRecord)
	}
	reqArts := make([]F5ScopedArtifactIn, 0, len(req.RequiredArtifacts))
	for _, a := range req.RequiredArtifacts {
		reqArts = append(reqArts, F5ScopedArtifactIn{
			ScopeId: fariUtf8(a.ScopeID, 128), ArtifactKey: fariUtf8(fmt.Sprintf("%s#%d", a.ArtifactID, a.Version), 192), Tokens: a.Tokens,
		})
	}
	cands := make([]F5WorkerCandidateIn, 0, len(req.Candidates))
	for _, w := range req.Candidates {
		if err := ValidateOpaqueToken("worker.worker_id", w.WorkerID, true); err != nil {
			return AffinityResult{}, err
		}
		for pi, ps := range w.PathSetSummary {
			if err := ValidateOpaqueToken(fmt.Sprintf("worker.path[%d]", pi), ps, true); err != nil {
				return AffinityResult{}, err
			}
		}
		if len(w.ScopedArtifacts) > 256 || len(w.PathSetSummary) > 256 {
			return AffinityResult{}, fmt.Errorf("%w: candidate %q exceeds Fari bounds", ErrInvalidRecord, w.WorkerID)
		}
		wArts := make([]F5ScopedArtifactIn, 0, len(w.ScopedArtifacts))
		for _, wa := range w.ScopedArtifacts {
			wArts = append(wArts, F5ScopedArtifactIn{
				ScopeId: fariUtf8(wa.ScopeID, 128), ArtifactKey: fariUtf8(fmt.Sprintf("%s#%d", wa.ArtifactID, wa.Version), 192), Tokens: wa.Tokens,
			})
		}
		cands = append(cands, F5WorkerCandidateIn{
			WorkerId: fariUtf8(w.WorkerID, 128), ScopeId: fariUtf8(w.ScopeID, 128), Role: fariUtf8(w.Role, 32),
			RoleValid: checkRoleValid(w.Role), Model: fariUtf8(w.Model, 128), Authorized: w.Authorized,
			PriorInvolved: w.PriorInvolved, AuthoredTask: w.AuthoredTask, ActiveLeaseConflict: w.ActiveLeaseConflict,
			WorktreeConflict: w.WorktreeConflict, QuotaOk: w.QuotaOK, AvailableSlots: int64(w.AvailableSlots),
			LocalityOk: w.LocalityOK, Idle: w.Idle, IsFresh: w.IsFresh, CacheCompatible: w.CacheCompatible,
			ProjectionSupported: w.ProjectionSupported, ScopedArtifacts: wArts, PathSetSummary: fariUtf8Slice(w.PathSetSummary, 256, 128),
			StaleBaggageTokens: w.StaleBaggageTokens, StartupCostUnits: w.StartupCostUnits,
			ReconstructionCostUnits: w.ReconstructionCostUnits, ProjectionCostUnits: w.ProjectionCostUnits,
			QueueDelayUnits: w.QueueDelayUnits, UncertaintyUnits: w.UncertaintyUnits, ConsecutiveAffinityWins: int64(w.ConsecutiveAffinityWins),
		})
	}
	out, err := TryF5RankAffinityWorkers(F5AffinityRankInput{
		TaskScopeId: fariUtf8(req.TaskScopeID, 128), TargetRole: fariUtf8(req.TargetRole, 32),
		RequiredModelPin: fariUtf8(req.RequiredModelPin, 128), PendingWaitTurns: req.PendingWaitTurns,
		EvidenceAvailable: req.EvidenceAvailable, MaxAffinityBoostUnits: r.cfg.MaxAffinityBoostUnits,
		StarvationWaitTurns: r.cfg.StarvationWaitTurns, MaxConsecutiveAffinityWins: int64(r.cfg.MaxConsecutiveAffinityWins),
		RequiredArtifacts: reqArts, RequiredPaths: fariUtf8Slice(req.RequiredPathSummaries, 256, 128), Candidates: cands,
	})
	if err != nil {
		return AffinityResult{}, fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	conv := func(xs []F5RankedWorkerOut) []RankedWorker {
		if len(xs) == 0 {
			return nil
		}
		rs := make([]RankedWorker, len(xs))
		for i, x := range xs {
			rs[i] = RankedWorker{
				WorkerID: x.WorkerId, Eligible: x.Eligible, FilterReason: ReasonCode(x.FilterReason),
				Choice: AffinityChoice(x.PlacementChoice), RawNetSavingsUnits: x.RawNetSavingsUnits,
				BoundedScoreUnits: x.BoundedScoreUnits, OverlapTokens: x.OverlapTokens,
				OverlapPathHits: int(x.OverlapPathHits), CrossScopeRejected: int(x.CrossScopeRejected),
				StarvationBounded: x.StarvationBounded, OriginalPoolOrder: int(x.OriginalPoolOrder),
			}
		}
		return rs
	}
	res := AffinityResult{
		Mode: r.cfg.Mode, RankingOnly: r.cfg.Mode == AffinityModeRankingOnly,
		UsedFallback: out.UsedFallback, StarvationGuarded: out.StarvationGuarded,
		FallbackReason: ReasonCode(out.FallbackReason), Ranked: conv(out.Ranked), Filtered: conv(out.Filtered),
	}
	if len(res.Ranked) > 0 {
		rec := res.Ranked[0]
		res.Recommended = &rec
	}
	return res, nil
}
