// Package elastic implements Catena Revision 5 Package E: deterministic
// workforce elasticity (Expand, Contract, Consolidate, Yield), wake-before-spawn
// reuse honoring existing placement/pin/witness policies, bounded speculation,
// and progress-based mixed-resource contention arbitration without future holds.
//
// This package is purely a deterministic decision and arbitration library: it
// performs no direct process launches, no storage I/O, and never imports
// internal/swarm (preventing import cycles when Package I wires swarm -> elastic).
package elastic

import (
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	// PolicyVersion identifies this deterministic Package E policy line.
	PolicyVersion = "deterministic-elastic/v1"

	// GroupWorkersMain is the canonical subject group ID for swarm worker
	// elasticity actions (aligned with Package B fixtures and Package D).
	GroupWorkersMain = "workers-main"

	// GroupReviewersMain is the canonical subject group ID for independent
	// witness verification actions (aligned with Package B fixtures and Package D).
	GroupReviewersMain = "reviewers-main"

	// DefaultStarvationMultiplier is the default multiple of WaitAgingInterval
	// after which an indivisible non-fitting request is flagged with
	// ReasonStarvationRisk (default: 2 * 30s = 60s).
	DefaultStarvationMultiplier = 2
)

// Compile-time guarantee that *Arbitrator satisfies contract.WorkforceArbitrator.
var _ contract.WorkforceArbitrator = (*Arbitrator)(nil)

// PolicySourceSHA256 returns the SHA-256 digest of policy.fari compiled into
// policy_gen.go by stock faric.
func PolicySourceSHA256() string {
	return (ElasticPolicyElasticityModeResult{}).SourceSHA256()
}

// Config configures an Arbitrator instance.
type Config struct {
	// PolicyVersion overrides the default PolicyVersion string when non-empty.
	PolicyVersion string

	// StarvationThreshold overrides the continuous runnable wait duration after
	// which a non-fitting indivisible job reports ReasonStarvationRisk.
	// When <= 0, defaults to DefaultStarvationMultiplier * policy.WaitAgingInterval.
	StarvationThreshold time.Duration
}

// Arbitrator implements contract.WorkforceArbitrator plus extended Package E
// helpers for Package D batch composition, Package F/I contention arbitration,
// consolidation, bounded speculation, and concurrent-turn rebasing.
type Arbitrator struct {
	policyVersion       string
	starvationThreshold time.Duration
}

// NewArbitrator constructs a deterministic WorkforceArbitrator.
func NewArbitrator(cfg Config) *Arbitrator {
	ver := strings.TrimSpace(cfg.PolicyVersion)
	if ver == "" {
		ver = PolicyVersion
	}
	return &Arbitrator{
		policyVersion:       ver,
		starvationThreshold: cfg.StarvationThreshold,
	}
}

// PolicyVersion returns the configured policy version string.
func (a *Arbitrator) PolicyVersion() string {
	if a == nil || a.policyVersion == "" {
		return PolicyVersion
	}
	return a.policyVersion
}

// MemberState classifies a concrete member's current runtime availability.
type MemberState string

const (
	MemberStateIdle     MemberState = "idle"
	MemberStateParked   MemberState = "parked"
	MemberStateActive   MemberState = "active"
	MemberStateStarting MemberState = "starting"
	MemberStateDraining MemberState = "draining"
)

// MemberCandidate describes an existing swarm member for wake-before-spawn,
// pin protection, witness independence, cost-tier matching, and safe retirement.
type MemberCandidate struct {
	Name           string              `json:"name"`
	Role           contract.MemberRole `json:"role"`
	State          MemberState         `json:"state"`
	ModelRequested string              `json:"model_requested,omitempty"`
	ModelFamily    string              `json:"model_family,omitempty"`
	CostTier       string              `json:"cost_tier,omitempty"`
	IsAuto         bool                `json:"is_auto,omitempty"`
	StrictModelPin bool                `json:"strict_model_pin,omitempty"`
	AllowSpillover bool                `json:"allow_spillover,omitempty"`
	TaskPrefix     string              `json:"task_prefix,omitempty"`
	CapabilityTags []string            `json:"capability_tags,omitempty"`
	PriorReadOnly  bool                `json:"prior_read_only,omitempty"`
	Disabled       bool                `json:"disabled,omitempty"`
	BucketFrozen   bool                `json:"bucket_frozen,omitempty"`
	Recent429s     int                 `json:"recent_429s,omitempty"`
	Degraded       bool                `json:"degraded,omitempty"`
	AllowDegraded  bool                `json:"allow_degraded,omitempty"`
	StateAccounted bool                `json:"state_accounted,omitempty"`
}

// IsHealthy reuses placement.CandidateHealthy to filter disabled, frozen,
// 429-burst, or degraded member candidates.
func (m MemberCandidate) IsHealthy() bool {
	return placement.CandidateHealthy(placement.ModelCandidate{
		Disabled:     m.Disabled,
		BucketFrozen: m.BucketFrozen,
		Recent429s:   m.Recent429s,
		Degraded:     m.Degraded,
	}, m.AllowDegraded)
}

// IsStrictlyPinned reports whether m carries a strict model pin via explicit
// flags, placement.ShouldUseStrictPin, or the snapshot's pinned member set.
func (m MemberCandidate) IsStrictlyPinned(pinnedNames map[string]struct{}) bool {
	if m.StrictModelPin {
		return true
	}
	if _, ok := pinnedNames[m.Name]; ok {
		return true
	}
	if strings.TrimSpace(m.ModelRequested) == "" {
		return false
	}
	isAuto, _ := placement.ParseAutoRequest(m.ModelRequested, m.CostTier, m.IsAuto)
	return placement.ShouldUseStrictPin(m.ModelRequested, isAuto, m.StrictModelPin, m.AllowSpillover)
}

// EffectiveCostRank resolves the 1..4 cost-tier rank using placement policy.
func (m MemberCandidate) EffectiveCostRank() int {
	_, effTier := placement.ParseAutoRequest(m.ModelRequested, m.CostTier, m.IsAuto)
	if r := placement.CostTierRank(effTier); r > 0 {
		return r
	}
	if r := placement.CostTierRank(m.CostTier); r > 0 {
		return r
	}
	if m.Role == contract.RoleVerifier {
		return 3
	}
	return 2
}

// NormalizedFamily resolves m.ModelFamily using placement.NormalizeCrossFamily.
func (m MemberCandidate) NormalizedFamily() string {
	if norm := placement.NormalizeCrossFamily(m.ModelFamily); norm != "" {
		return norm
	}
	return strings.ToLower(strings.TrimSpace(m.ModelFamily))
}

func (m MemberCandidate) hasCapabilities(req []string) bool {
	if len(req) == 0 {
		return true
	}
	for _, r := range req {
		want := strings.ToLower(strings.TrimSpace(r))
		if want == "" {
			continue
		}
		matched := false
		for _, have := range m.CapabilityTags {
			if strings.ToLower(strings.TrimSpace(have)) == want {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

// TaskMetadata carries optional per-task dispatch hints (read-only status,
// capability tags, required model, or prefix-steal allowance) aligned with
// existing Nectere dispatch rules.
type TaskMetadata struct {
	ReadOnly         bool     `json:"read_only,omitempty"`
	CapabilityTags   []string `json:"capability_tags,omitempty"`
	RequiredModel    string   `json:"required_model,omitempty"`
	AllowPrefixSteal bool     `json:"allow_prefix_steal,omitempty"`
}

// PlanOptions supplies optional richer context to EvaluateWorkforce while
// keeping contract.WorkforceArbitrator.PlanWorkforce callable with only
// DecisionSnapshot and ContentionPolicy.
type PlanOptions struct {
	ActorRole                contract.MemberRole     `json:"actor_role,omitempty"`
	WithinScope              *bool                   `json:"within_scope,omitempty"`
	Members                  []MemberCandidate       `json:"members,omitempty"`
	TaskMeta                 map[string]TaskMetadata `json:"task_meta,omitempty"`
	ReviewAuthorFamilies     map[string]string       `json:"review_author_families,omitempty"`
	RequireStrictCrossFamily bool                    `json:"require_strict_cross_family,omitempty"`
	StalledNoProgress        bool                    `json:"stalled_no_progress,omitempty"`
	VoluntaryYieldRequested  bool                    `json:"voluntary_yield_requested,omitempty"`
	ExplicitTargetSlots      *int                    `json:"explicit_target_slots,omitempty"`
	Consolidation            *ConsolidationRequest   `json:"consolidation,omitempty"`
	Speculation              *SpeculationRequest     `json:"speculation,omitempty"`
}

// WorkforceEvaluation bundles contract.WorkforcePlan with typed dispositions,
// limiting dimension diagnostics, and guard audit trails for Package D batch
// composition.
type WorkforceEvaluation struct {
	Mode                    string                        `json:"mode"`
	Plan                    contract.WorkforcePlan        `json:"plan"`
	ReuseIdleCount          int                           `json:"reuse_idle_count"`
	WakeParkedCount         int                           `json:"wake_parked_count"`
	CancelPendingCount      int                           `json:"cancel_pending_count"`
	DrainRunningCount       int                           `json:"drain_running_count"`
	PendingStartsAccounted  int                           `json:"pending_starts_accounted"`
	LimitingDimension       string                        `json:"limiting_dimension,omitempty"`
	WorkforceDisposition    contract.DimensionDisposition `json:"workforce_disposition"`
	ResourcesDisposition    contract.DimensionDisposition `json:"resources_disposition"`
	VerificationDisposition contract.DimensionDisposition `json:"verification_disposition"`
	CooperationDisposition  contract.DimensionDisposition `json:"cooperation_disposition"`
	DispatchedTasks         []string                      `json:"dispatched_tasks,omitempty"`
	DispatchedReviews       []string                      `json:"dispatched_reviews,omitempty"`
	SkippedPinnedMembers    []string                      `json:"skipped_pinned_members,omitempty"`
	SkippedAuthorReviewers  []string                      `json:"skipped_author_reviewers,omitempty"`
	UnfitTaskCount          int                           `json:"unfit_task_count"`
	UnfitReviewCount        int                           `json:"unfit_review_count"`
	YieldedMembers          []string                      `json:"yielded_members,omitempty"`
}

// RootProgressState supplies optional per-root progress and authorized priority
// bounds for extended contention arbitration (anti-monopoly & stalled incumbent).
type RootProgressState struct {
	StalledNoProgress     bool                  `json:"stalled_no_progress,omitempty"`
	AuthorizedMaxPriority contract.PriorityBand `json:"authorized_max_priority,omitempty"`
	WaitHistoryFloorBoot  *time.Duration        `json:"wait_history_floor_boot_ns,omitempty"`
}

// ArbitrationOptions configures extended contention ranking and batch admission.
type ArbitrationOptions struct {
	// RootStates maps RootSwarmID -> trusted root progress/priority ceilings.
	RootStates map[string]RootProgressState `json:"root_states,omitempty"`

	// StarvationThreshold overrides the continuous runnable wait duration for
	// surfacing ReasonStarvationRisk on indivisible non-fitting requests.
	StarvationThreshold time.Duration `json:"starvation_threshold_ns,omitempty"`
}

// RankedCandidate pairs a fitting AdmissionCandidate with its deterministic
// arbitration tier, effective aged priority band, and expansion score.
type RankedCandidate struct {
	Candidate        contract.AdmissionCandidate `json:"candidate"`
	Tier             int                         `json:"tier"`
	BlockedOrdinal   int                         `json:"blocked_ordinal"`
	EffectiveBand    contract.PriorityBand       `json:"effective_band"`
	RunnableWait     time.Duration               `json:"runnable_wait_ns"`
	EffectiveCPUFrac float64                     `json:"effective_cpu_frac"`
	EffectiveMemFrac float64                     `json:"effective_mem_frac"`
	ExpansionScore   float64                     `json:"expansion_score"`
	CanonicalKey     string                      `json:"canonical_key"`
	RootSwarmID      string                      `json:"root_swarm_id"`
	PriorityClamped  bool                        `json:"priority_clamped,omitempty"`
	StalledIncumbent bool                        `json:"stalled_incumbent,omitempty"`
}

// UnfitCandidate explains why a ready or input-blocked candidate was NOT
// eligible to start now, including indivisible-job starvation reporting.
type UnfitCandidate struct {
	Candidate         contract.AdmissionCandidate `json:"candidate"`
	Reason            contract.ReasonCode         `json:"reason"`
	LimitingDimension string                      `json:"limiting_dimension,omitempty"`
	FitsEnvelope      bool                        `json:"fits_envelope"`
	RunnableWait      time.Duration               `json:"runnable_wait_ns"`
	StarvationRisk    bool                        `json:"starvation_risk,omitempty"`
	Recommendation    string                      `json:"recommendation,omitempty"`
}

// AdmissionSelection captures one jointly feasible admission batch selected
// with zero future withholding and dynamic root-grouped accounting.
type AdmissionSelection struct {
	Selected       []RankedCandidate       `json:"selected,omitempty"`
	DeferredFit    []RankedCandidate       `json:"deferred_fit,omitempty"`
	Unfit          []UnfitCandidate        `json:"unfit,omitempty"`
	Allocated      contract.ResourceVector `json:"allocated"`
	RemainingFree  contract.ResourceVector `json:"remaining_free"`
	StarvationRisk bool                    `json:"starvation_risk,omitempty"`
}

// ConsolidationRequest asks Package E to merge compatible pending tasks and/or
// retire accounted redundant workers without weakening checks or touching active leases.
type ConsolidationRequest struct {
	Merges           []contract.MergeSpec `json:"merges,omitempty"`
	RetireCandidates []MemberCandidate    `json:"retire_candidates,omitempty"`
	KeepTargetActive bool                 `json:"keep_target_active"`
	// WitnessTaskNames marks tasks that represent independent witness reviews
	// which must never be merged.
	WitnessTaskNames []string `json:"witness_task_names,omitempty"`
}

// ConsolidationPlan is the validated output of PlanConsolidation.
type ConsolidationPlan struct {
	TargetActive    int               `json:"target_active"`
	MergedTaskNames []string          `json:"merged_task_names,omitempty"`
	RetiredMembers  []string          `json:"retired_members,omitempty"`
	SkippedMembers  []string          `json:"skipped_members,omitempty"`
	Actions         []contract.Action `json:"actions,omitempty"`
	Explanation     string            `json:"explanation"`
}

// SpeculationBranch describes one candidate hypothesis branch in a bounded
// speculative execution group.
type SpeculationBranch struct {
	BranchID  string                  `json:"branch_id"`
	TaskName  string                  `json:"task_name"`
	ProfileID string                  `json:"profile_id,omitempty"`
	Vector    contract.ResourceVector `json:"vector"`
	Active    bool                    `json:"active,omitempty"`
}

// SpeculationRequest asks Package E to admit or resolve a bounded speculative group.
type SpeculationRequest struct {
	Spec                  contract.SpeculationSpec `json:"spec"`
	Branches              []SpeculationBranch      `json:"branches"`
	EstimatedCostUnits    uint64                   `json:"estimated_cost_units"`
	WinnerBranchID        string                   `json:"winner_branch_id,omitempty"`
	HasUnknownDisposition bool                     `json:"has_unknown_disposition,omitempty"`
	FallbackMode          bool                     `json:"fallback_mode,omitempty"`
}

// SpeculationPlan is the validated output of PlanSpeculation.
type SpeculationPlan struct {
	Ruling                   string              `json:"ruling"`
	AdmittedBranches         []string            `json:"admitted_branches,omitempty"`
	DrainBranches            []string            `json:"drain_branches,omitempty"`
	PreserveEvidenceBranchID string              `json:"preserve_evidence_branch_id,omitempty"`
	Actions                  []contract.Action   `json:"actions,omitempty"`
	Reason                   contract.ReasonCode `json:"reason"`
	Explanation              string              `json:"explanation"`
}

func exactASCII(s string) string {
	if len(s) > contract.MaxFariTextBytes {
		return "!"
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			return "!"
		}
	}
	return s
}

func sanitizeActionToken(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "snap"
	}
	var b strings.Builder
	b.Grow(min(len(s), 48))
	for i := 0; i < len(s) && b.Len() < 48; i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "snap"
	}
	return out
}

func reasonForLimitingDimension(limiting string) contract.ReasonCode {
	switch {
	case limiting == "cpu_milli":
		return contract.ReasonWaitingCPU
	case limiting == "memory_mib":
		return contract.ReasonWaitingMemory
	case limiting == "accelerator" || strings.HasPrefix(limiting, "accelerator:"):
		return contract.ReasonWaitingAccelerator
	default:
		return contract.ReasonWaitingCapacity
	}
}

func uniqueSortedStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := slices.Clone(in)
	slices.Sort(out)
	return slices.Compact(out)
}
