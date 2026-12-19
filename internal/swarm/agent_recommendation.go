package swarm

import (
	"slices"
	"strings"
)

const (
	smallSwarmTaskCap       = 6
	smallSwarmMaxArchetypes = 4
)

// AgentFacts contains bounded task evidence, never a prompt. Values describe an
// assignment, not permission grants. Pass runtime restrictions via Denied.
type AgentFacts struct {
	Role                string            `json:"role,omitempty"`
	ExplicitAgent       string            `json:"explicit_agent,omitempty"`
	RequiredAgent       string            `json:"required_agent,omitempty"`
	CapabilityTags      []string          `json:"capability_tags,omitempty"`
	Repositories        []string          `json:"repositories,omitempty"`
	ActiveArchetypes    []string          `json:"active_archetypes,omitempty"`
	DependencyEdges     int               `json:"dependency_edges,omitempty"`
	CompetingWriters    int               `json:"competing_writers,omitempty"`
	PendingReviews      int               `json:"pending_reviews,omitempty"`
	InputCount          int               `json:"input_count,omitempty"`
	InputBytes          int               `json:"input_bytes,omitempty"`
	ReadPathCount       int               `json:"read_path_count,omitempty"`
	SiblingWorkers      int               `json:"sibling_workers,omitempty"`
	DownstreamWorkers   int               `json:"downstream_workers,omitempty"`
	SwarmTaskCount      int               `json:"swarm_task_count,omitempty"`
	PlanHandoff         bool              `json:"plan_handoff,omitempty"`
	WriteConflict       bool              `json:"write_conflict,omitempty"`
	RoutineReviews      bool              `json:"routine_reviews,omitempty"`
	CriticalReview      bool              `json:"critical_review,omitempty"`
	Condense            bool              `json:"condense,omitempty"`
	DesignVote          bool              `json:"design_vote,omitempty"`
	AuditRequested      bool              `json:"audit_requested,omitempty"`
	AuditLockedRules    bool              `json:"audit_locked_rules,omitempty"`
	ExactDigest         bool              `json:"exact_digest,omitempty"`
	ExecAllowed         bool              `json:"exec_allowed,omitempty"`
	GateWitnessAllowed  bool              `json:"gate_witness_allowed,omitempty"`
	VerifyCommand       bool              `json:"verify_command,omitempty"`
	VerifyWorkerAllowed bool              `json:"verify_worker_allowed,omitempty"`
	ReadOnlyTask        bool              `json:"read_only_task,omitempty"`
	TrivialTier         bool              `json:"trivial_tier,omitempty"`
	ComplexTask         bool              `json:"complex_task,omitempty"`
	ReconShard          bool              `json:"recon_shard,omitempty"`
	SpeculativeHedge    bool              `json:"speculative_hedge,omitempty"`
	LowBudget           bool              `json:"low_budget,omitempty"`
	PrimePrefix         bool              `json:"prime_prefix,omitempty"`
	SplitVerdict        bool              `json:"split_verdict,omitempty"`
	ReworkExhausted     bool              `json:"rework_exhausted,omitempty"`
	NeedsWrite          bool              `json:"needs_write,omitempty"`
	PathScopeBlocked    bool              `json:"path_scope_blocked,omitempty"`
	MaxCostTierRank     int               `json:"max_cost_tier_rank,omitempty"`
	IndependenceBlocked bool              `json:"independence_blocked,omitempty"`
	Denied              map[string]string `json:"denied,omitempty"`
	Declined            map[string]string `json:"declined,omitempty"`
}

type AgentDecision struct {
	InventoryVersion string            `json:"inventory_version"`
	CandidateIDs     []string          `json:"candidate_ids"`
	EligibleIDs      []string          `json:"eligible_ids"`
	Excluded         map[string]string `json:"excluded"`
	SuggestedID      string            `json:"suggested_id,omitempty"`
	ReasonCode       string            `json:"reason_code"`
	Reason           string            `json:"reason"`
	Blocker          string            `json:"blocker,omitempty"`
}

// RecommendAgent evaluates every listed profile without enrolling or authorizing
// anyone. An omitted profile stays omitted when no specialist is warranted.
func (r *AgentRegistry) RecommendAgent(f AgentFacts) AgentDecision {
	profiles := r.inventoryView()
	d := AgentDecision{
		InventoryVersion: AgentInventoryVersion(),
		CandidateIDs:     make([]string, 0, len(profiles)), EligibleIDs: []string{},
		Excluded:   make(map[string]string, len(profiles)),
		ReasonCode: "ordinary", Reason: "Keep the ordinary assignment.",
	}
	explicit := normalizeAgentArchetype(f.ExplicitAgent)
	required := normalizeAgentArchetype(f.RequiredAgent)
	pin := firstNonEmptyStr(required, explicit)
	if f.AuditLockedRules && pin == "" {
		pin = "constitutional-invariant-guardian"
	}
	conflict := required != "" && explicit != "" && required != explicit
	f.Role = strings.ToLower(strings.TrimSpace(f.Role))
	f.CapabilityTags = normalizeCapabilityTags(f.CapabilityTags)
	if len(f.ActiveArchetypes) > 0 {
		normArch := make([]string, 0, len(f.ActiveArchetypes))
		for _, raw := range f.ActiveArchetypes {
			if a := normalizeAgentArchetype(raw); a != "" && !slices.Contains(normArch, a) {
				normArch = append(normArch, a)
			}
		}
		f.ActiveArchetypes = normArch
	}
	best, tied := 0, false
	for _, p := range profiles {
		d.CandidateIDs = append(d.CandidateIDs, p.ID)
		switch {
		case conflict:
			d.Excluded[p.ID] = "conflict"
		case pin != "" && pin != p.ID:
			d.Excluded[p.ID] = "pinned"
		default:
			if reason := p.exclusion(f); reason != "" {
				d.Excluded[p.ID] = reason
				continue
			}
			if pin != "" {
				d.SuggestedID = p.ID
				d.EligibleIDs = append(d.EligibleIDs, p.ID)
				d.ReasonCode, d.Reason = "required", "The task requires this profile."
				if required == "" && explicit != "" {
					d.ReasonCode, d.Reason = "explicit", "The coordinator named this profile."
				} else if required == "" {
					d.ReasonCode, d.Reason = "locked_rules", "A locked-rule audit requires an independent reviewer."
				}
				continue
			}
			match := recommendationRules[p.ID]
			if match.qualifies == nil {
				d.Excluded[p.ID] = "manual_only"
				continue
			}
			if !match.qualifies(f) {
				d.Excluded[p.ID] = "insufficient_evidence"
				continue
			}
			if f.Declined[p.ID] == match.code {
				d.Excluded[p.ID] = "declined"
				continue
			}
			d.EligibleIDs = append(d.EligibleIDs, p.ID)
			if match.weight > best {
				best, tied = match.weight, false
				d.SuggestedID, d.ReasonCode, d.Reason = p.ID, match.code, match.reason
			} else if match.weight == best {
				tied = true
			}
		}
	}
	switch {
	case conflict:
		d.ReasonCode, d.Blocker = "conflict", "The named profile conflicts with the required profile. Resolve the assignment before enrollment."
		d.Reason = d.Blocker
	case pin != "" && d.SuggestedID == "":
		code := firstNonEmptyStr(d.Excluded[pin], "missing")
		d.ReasonCode = code
		d.Blocker = "The named profile is ineligible (" + code + "). Resolve the requirement before enrollment."
		d.Reason = d.Blocker
	case tied:
		d.SuggestedID, d.ReasonCode, d.Reason = "", "ambiguous", "Several specialties fit equally well. Keep the ordinary assignment or choose one explicitly."
	}
	return d
}

func (p AgentProfile) exclusion(f AgentFacts) string {
	_, denied := f.Denied[p.ID]
	// Arbitration is a separate advisory step for the coordinator. Explicit
	// assignments, including requests for a writer, cannot take this exception.
	advisory := p.ID == "workspace-conflict-arbiter" && f.WriteConflict && f.RequiredAgent == "" && f.ExplicitAgent == "" && f.Role == ""
	switch {
	case !p.Present:
		return "missing"
	case !p.Trusted:
		return "untrusted"
	case !p.Available:
		return "unavailable"
	case denied:
		return "policy"
	case f.PathScopeBlocked:
		return "path_scope"
	case f.MaxCostTierRank > 0 && CostTierRank(quotaClassDefaultTier[p.QuotaClass]) > f.MaxCostTierRank:
		return "cost_ceiling"
	case f.Role != "" && f.Role != p.Role:
		return "role"
	case f.NeedsWrite && (p.ReadOnly || p.Role != RoleWorker) && !advisory:
		return "read_only"
	case f.IndependenceBlocked && p.Role == RoleVerifier:
		return "independence"
	case f.AuditLockedRules && p.Role != RoleVerifier:
		return "role"
	case p.Executable && !f.ExecAllowed &&
		!(p.ID == "zero-token-gate-witness" && f.ExactDigest && f.GateWitnessAllowed) &&
		!(p.ID == "brokered-verify-worker" && f.VerifyCommand && f.VerifyWorkerAllowed):
		return "exec_consent"
	case p.ID == "zero-token-gate-witness" && (!f.ExactDigest || f.AuditLockedRules):
		return "digest_only"
	case p.ID == "batch-fast-witness" && (f.CriticalReview || f.AuditLockedRules):
		return "critical_review"
	}
	for _, tag := range f.CapabilityTags {
		if !slices.Contains(p.CapabilityTags, tag) {
			return "capabilities"
		}
	}
	if f.SwarmTaskCount > 0 && f.SwarmTaskCount <= smallSwarmTaskCap && len(f.ActiveArchetypes) >= smallSwarmMaxArchetypes &&
		normalizeAgentArchetype(f.RequiredAgent) == "" && normalizeAgentArchetype(f.ExplicitAgent) == "" && !f.AuditLockedRules &&
		!slices.Contains(f.ActiveArchetypes, p.ID) {
		return "archetype_cap"
	}
	return ""
}
