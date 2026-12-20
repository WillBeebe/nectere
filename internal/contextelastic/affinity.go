package contextelastic

import (
	"fmt"
	"math"
	"slices"
	"strings"
)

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

	res := AffinityResult{
		Mode:        r.cfg.Mode,
		RankingOnly: r.cfg.Mode == AffinityModeRankingOnly,
	}

	// Build scoped lookup sets for overlap calculation.
	reqArtifacts := make(map[string]int64, len(req.RequiredArtifacts))
	for _, a := range req.RequiredArtifacts {
		key := fmt.Sprintf("%s#%d", a.ArtifactID, a.Version)
		reqArtifacts[key] = max(0, a.Tokens)
	}
	reqPaths := make(map[string]struct{}, len(req.RequiredPathSummaries))
	for _, p := range req.RequiredPathSummaries {
		reqPaths[p] = struct{}{}
	}

	starving := req.PendingWaitTurns >= r.cfg.StarvationWaitTurns
	missingEvidence := !req.EvidenceAvailable || (len(reqArtifacts) == 0 && len(reqPaths) == 0)
	if starving {
		res.StarvationGuarded = true
	}
	if missingEvidence {
		res.UsedFallback = true
		res.FallbackReason = ReasonMissingEvidence
	}

	for idx, w := range req.Candidates {
		if err := ValidateOpaqueToken("worker.worker_id", w.WorkerID, true); err != nil {
			return AffinityResult{}, err
		}
		for pi, ps := range w.PathSetSummary {
			if err := ValidateOpaqueToken(fmt.Sprintf("worker.path[%d]", pi), ps, true); err != nil {
				return AffinityResult{}, err
			}
		}

		// 1. Hard eligibility filters BEFORE any scoring.
		if reason := hardFilterWorker(req, w, r.cfg); reason != "" {
			res.Filtered = append(res.Filtered, RankedWorker{
				WorkerID:          w.WorkerID,
				Eligible:          false,
				FilterReason:      reason,
				OriginalPoolOrder: idx,
			})
			continue
		}

		// 2. Count only strictly in-scope artifact/version overlap; reject/ignore cross-scope refs.
		var overlapTok int64
		var crossScopeRejected int
		for _, wa := range w.ScopedArtifacts {
			if wa.ScopeID != req.TaskScopeID {
				crossScopeRejected++
				continue
			}
			key := fmt.Sprintf("%s#%d", wa.ArtifactID, wa.Version)
			if tok, ok := reqArtifacts[key]; ok {
				overlapTok += max(tok, wa.Tokens)
			}
		}
		pathHits := 0
		for _, wp := range w.PathSetSummary {
			if _, ok := reqPaths[wp]; ok {
				pathHits++
			}
		}

		// 3. Evaluate placement choice and bounded net savings.
		if missingEvidence {
			choice := AffinityChoiceFreshDispatch
			if !w.IsFresh {
				choice = AffinityChoiceSpawn
			}
			res.Ranked = append(res.Ranked, RankedWorker{
				WorkerID:           w.WorkerID,
				Eligible:           true,
				Choice:             choice,
				CrossScopeRejected: crossScopeRejected,
				OriginalPoolOrder:  idx,
			})
			continue
		}

		choice, rawScore := scoreWorkerPlacement(w, overlapTok, pathHits, starving, r.cfg)
		bounded := rawScore
		if bounded > r.cfg.MaxAffinityBoostUnits {
			bounded = r.cfg.MaxAffinityBoostUnits
		}
		if bounded < -r.cfg.MaxAffinityBoostUnits {
			bounded = -r.cfg.MaxAffinityBoostUnits
		}
		if starving && (choice == AffinityChoiceReuseDirect || choice == AffinityChoiceReuseProjected) {
			choice = AffinityChoiceFreshDispatch
			bounded = 0
		}

		res.Ranked = append(res.Ranked, RankedWorker{
			WorkerID:           w.WorkerID,
			Eligible:           true,
			Choice:             choice,
			RawNetSavingsUnits: rawScore,
			BoundedScoreUnits:  bounded,
			OverlapTokens:      overlapTok,
			OverlapPathHits:    pathHits,
			CrossScopeRejected: crossScopeRejected,
			StarvationBounded:  starving || rawScore != bounded,
			OriginalPoolOrder:  idx,
		})
	}

	if missingEvidence {
		// Preserve existing scheduling order on missing evidence.
		if len(res.Ranked) > 0 {
			rec := res.Ranked[0]
			res.Recommended = &rec
		}
		return res, nil
	}

	slices.SortStableFunc(res.Ranked, func(a, b RankedWorker) int {
		if starving {
			// Under anti-starvation guard, prefer fresh/spawn dispatch first.
			aFresh := a.Choice == AffinityChoiceFreshDispatch || a.Choice == AffinityChoiceSpawn
			bFresh := b.Choice == AffinityChoiceFreshDispatch || b.Choice == AffinityChoiceSpawn
			if aFresh != bFresh {
				if aFresh {
					return -1
				}
				return 1
			}
		}
		if math.Abs(a.BoundedScoreUnits-b.BoundedScoreUnits) > 1e-9 {
			if a.BoundedScoreUnits > b.BoundedScoreUnits {
				return -1
			}
			return 1
		}
		if a.OriginalPoolOrder != b.OriginalPoolOrder {
			return a.OriginalPoolOrder - b.OriginalPoolOrder
		}
		return strings.Compare(a.WorkerID, b.WorkerID)
	})

	if len(res.Ranked) > 0 {
		rec := res.Ranked[0]
		res.Recommended = &rec
	}
	return res, nil
}

func hardFilterWorker(req AffinityRequest, w WorkerCandidate, cfg AffinityConfig) ReasonCode {
	if !w.Authorized {
		return ReasonAuthorityDenied
	}
	if w.ScopeID != "" && w.ScopeID != req.TaskScopeID {
		return ReasonScopeViolation
	}
	if !checkRoleValid(w.Role) || w.Role != req.TargetRole {
		return ReasonAuthorityDenied
	}
	// Verifier independence: workers and authors cannot verify their own work.
	if req.TargetRole == "verifier" && (w.PriorInvolved || w.AuthoredTask) {
		return ReasonAuthorityDenied
	}
	if w.ActiveLeaseConflict || w.WorktreeConflict {
		return ReasonUnsafeBoundary
	}
	if req.RequiredModelPin != "" && w.Model != req.RequiredModelPin {
		return ReasonPinProtected
	}
	if !w.QuotaOK || w.AvailableSlots <= 0 {
		return ReasonQuotaExhausted
	}
	if !w.LocalityOK {
		return ReasonUnsupportedHost
	}
	if !w.IsFresh && cfg.MaxConsecutiveAffinityWins > 0 && w.ConsecutiveAffinityWins >= cfg.MaxConsecutiveAffinityWins {
		return ReasonWarmShortTail
	}
	return ""
}

func scoreWorkerPlacement(w WorkerCandidate, overlapTok int64, pathHits int, starving bool, cfg AffinityConfig) (AffinityChoice, float64) {
	if w.IsFresh || starving {
		// Fresh dispatch avoids stale baggage and reconstruction, pays startup only.
		score := -max(0, w.StartupCostUnits) - max(0, w.QueueDelayUnits) - max(0, w.UncertaintyUnits)
		if w.IsFresh {
			return AffinityChoiceFreshDispatch, score
		}
		return AffinityChoiceSpawn, score
	}

	usefulOverlap := float64(overlapTok)/1000.0 + 0.5*float64(pathHits)
	cacheBonus := 0.0
	if w.CacheCompatible {
		cacheBonus = 1.5
	}
	baggagePenalty := float64(max(0, w.StaleBaggageTokens)) / 1500.0
	startupAvoided := max(0, w.StartupCostUnits)

	directScore := usefulOverlap + cacheBonus + startupAvoided - baggagePenalty - max(0, w.ReconstructionCostUnits) - max(0, w.QueueDelayUnits) - max(0, w.UncertaintyUnits)
	if w.Idle && w.StaleBaggageTokens <= 2000 && directScore > 0 {
		return AffinityChoiceReuseDirect, directScore
	}

	if w.ProjectionSupported {
		projectedBaggage := baggagePenalty * 0.20
		projScore := usefulOverlap + 0.5*cacheBonus + startupAvoided - projectedBaggage - max(0, w.ProjectionCostUnits) - max(0, w.ReconstructionCostUnits) - max(0, w.QueueDelayUnits) - max(0, w.UncertaintyUnits)
		if projScore > 0 && projScore >= directScore {
			return AffinityChoiceReuseProjected, projScore
		}
	}

	if directScore > 0 && w.Idle {
		return AffinityChoiceReuseDirect, directScore
	}

	_ = cfg
	return AffinityChoiceFreshDispatch, -max(0, w.QueueDelayUnits) - max(0, w.UncertaintyUnits)
}
