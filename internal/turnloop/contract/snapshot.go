package contract

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// WorkforceCounts separates the six distinct member concurrency states required
// by Revision 5 §1.1:63. Member slots measure runtime concurrency, not CPU,
// RAM, GPU, or model quota grants.
type WorkforceCounts struct {
	Desired            int `json:"desired"`
	Admitted           int `json:"admitted"`
	Starting           int `json:"starting"`
	Active             int `json:"active"`
	Parked             int `json:"parked"`
	Draining           int `json:"draining"`
	AdditionalOpenings int `json:"additional_openings"`
	MaxMemberSlots     int `json:"max_member_slots"`
}

// Validate checks non-negative bounds and internal consistency.
func (w WorkforceCounts) Validate() error {
	if w.Desired < 0 || w.Admitted < 0 || w.Starting < 0 || w.Active < 0 ||
		w.Parked < 0 || w.Draining < 0 || w.AdditionalOpenings < 0 || w.MaxMemberSlots < 0 {
		return fmt.Errorf("%w: workforce counts must be non-negative", ErrInvalidSnapshot)
	}
	if w.MaxMemberSlots > 0 && w.Active+w.Starting > w.MaxMemberSlots {
		return fmt.Errorf("%w: active (%d) + starting (%d) exceeds max_member_slots (%d)",
			ErrInvalidSnapshot, w.Active, w.Starting, w.MaxMemberSlots)
	}
	return nil
}

// ReadyTaskView summarizes one assignable ready task in the swarm frontier.
type ReadyTaskView struct {
	TaskName            string         `json:"task_name"`
	Generation          uint64         `json:"generation"`
	RequiredRole        MemberRole     `json:"required_role"`
	ProfileID           string         `json:"profile_id,omitempty"`
	Vector              ResourceVector `json:"vector,omitempty"`
	CostTier            string         `json:"cost_tier,omitempty"`
	DependencyUnlocking bool           `json:"dependency_unlocking,omitempty"`
	CriticalPathWeight  int            `json:"critical_path_weight,omitempty"`
	OwnedPathsDigest    string         `json:"owned_paths_digest,omitempty"`
}

// EligibleReviewView summarizes one independent witness review ready to run.
type EligibleReviewView struct {
	ReviewID        string         `json:"review_id"`
	TaskName        string         `json:"task_name"`
	Generation      uint64         `json:"generation"`
	AuthorMember    string         `json:"author_member"`
	ProfileID       string         `json:"profile_id,omitempty"`
	Vector          ResourceVector `json:"vector,omitempty"`
	RequiredWitness int            `json:"required_witness"`
	ActiveWitness   int            `json:"active_witness"`
}

// BlockedTaskView records why a non-ready task cannot currently dispatch.
type BlockedTaskView struct {
	TaskName string      `json:"task_name"`
	Blocker  BlockerKind `json:"blocker"`
	Reason   ReasonCode  `json:"reason"`
}

// ActiveLeaseView summarizes a currently running task lease without granting
// permission to rewrite it in place.
type ActiveLeaseView struct {
	TaskName       string        `json:"task_name"`
	Generation     uint64        `json:"generation"`
	MemberName     string        `json:"member_name"`
	MemberRole     MemberRole    `json:"member_role"`
	ModelPinned    bool          `json:"model_pinned,omitempty"`
	SafeYieldPoint bool          `json:"safe_yield_point,omitempty"`
	Elapsed        time.Duration `json:"elapsed_ns,omitempty"`
}

// FrontierSummary captures the incrementally maintained swarm task frontier.
type FrontierSummary struct {
	ReadyTasks      []ReadyTaskView      `json:"ready_tasks,omitempty"`
	EligibleReviews []EligibleReviewView `json:"eligible_reviews,omitempty"`
	BlockedTasks    []BlockedTaskView    `json:"blocked_tasks,omitempty"`
	ActiveLeases    []ActiveLeaseView    `json:"active_leases,omitempty"`
	SplitCandidates []SplitCandidateHint `json:"split_candidates,omitempty"`
	PendingLaunches int                  `json:"pending_launches"`
	SerialFrontier  bool                 `json:"serial_frontier,omitempty"`
}

// ResourcePressure summarizes live host/pool pressure signals. Pressure may
// pause new starts, never enlarge the configured envelope (Revision 5 §3:168).
type ResourcePressure struct {
	CPUPressureHigh    bool `json:"cpu_pressure_high,omitempty"`
	MemoryPressureHigh bool `json:"memory_pressure_high,omitempty"`
	PauseStarts        bool `json:"pause_starts,omitempty"`
}

// DemandPressureSummary conveys anonymized cross-swarm waiting demand without
// exposing any other swarm's task text, prompts, or file paths.
type DemandPressureSummary struct {
	WaitingSwarmCount   int           `json:"waiting_swarm_count"`
	BlockedSwarmCount   int           `json:"blocked_swarm_count"`
	OldestEligibleWait  time.Duration `json:"oldest_eligible_wait_ns"`
	HighestWaitingBand  PriorityBand  `json:"highest_waiting_band,omitempty"`
	CoalescableWorkHint bool          `json:"coalescable_work_hint,omitempty"`
}

// PoolCapacitySnapshot captures trusted local pool capacity at one PoolRev.
type PoolCapacitySnapshot struct {
	PoolID          string                `json:"pool_id"`
	PoolIncarnation string                `json:"pool_incarnation"`
	OwnerEpoch      uint64                `json:"owner_epoch"`
	Envelope        ResourceVector        `json:"envelope"`
	Used            ResourceVector        `json:"used"`
	HeldUnsettled   ResourceVector        `json:"held_unsettled"`
	Free            ResourceVector        `json:"free"`
	Pressure        ResourcePressure      `json:"pressure"`
	Cordoned        bool                  `json:"cordoned,omitempty"`
	CordonReason    ReasonCode            `json:"cordon_reason,omitempty"`
	Contention      DemandPressureSummary `json:"contention"`
}

// Validate checks capacity vector invariants and non-negative free headroom.
func (p PoolCapacitySnapshot) Validate() error {
	if strings.TrimSpace(p.PoolID) == "" || strings.TrimSpace(p.PoolIncarnation) == "" {
		return fmt.Errorf("%w: pool snapshot requires pool_id and pool_incarnation", ErrInvalidSnapshot)
	}
	if p.OwnerEpoch == 0 {
		return fmt.Errorf("%w: pool snapshot requires owner_epoch >= 1", ErrInvalidSnapshot)
	}
	if err := p.Envelope.Validate(); err != nil {
		return fmt.Errorf("pool.envelope: %w", err)
	}
	if err := p.Used.Validate(); err != nil {
		return fmt.Errorf("pool.used: %w", err)
	}
	if err := p.HeldUnsettled.Validate(); err != nil {
		return fmt.Errorf("pool.held_unsettled: %w", err)
	}
	if err := p.Free.Validate(); err != nil {
		return fmt.Errorf("pool.free: %w", err)
	}
	if p.Cordoned && p.CordonReason != "" && !p.CordonReason.Valid() {
		return fmt.Errorf("%w: invalid cordon_reason %q", ErrInvalidSnapshot, p.CordonReason)
	}
	if p.Contention.HighestWaitingBand != "" && !p.Contention.HighestWaitingBand.Valid() {
		return fmt.Errorf("%w: invalid highest_waiting_band %q", ErrInvalidSnapshot, p.Contention.HighestWaitingBand)
	}
	return nil
}

// QuotaSnapshot captures trusted model quota, budget, and pin constraints.
type QuotaSnapshot struct {
	QuotaRev           uint64   `json:"quota_rev"`
	BudgetRemainingPct int      `json:"budget_remaining_pct"`
	QuotaRemainingPct  int      `json:"quota_remaining_pct"`
	PinnedMembers      []string `json:"pinned_members,omitempty"`
	AvailableHelpers   []string `json:"available_helpers,omitempty"`
}

// DriverCoverageStatus reports per-runtime turn hook coverage so unsupported
// boundaries are surfaced explicitly as coverage gaps (Revision 5 §8.5-8.6).
type DriverCoverageStatus struct {
	Runtime          RuntimeKind `json:"runtime"`
	MemberRole       MemberRole  `json:"member_role"`
	SupportsPreTurn  bool        `json:"supports_pre_turn"`
	SupportsPostTurn bool        `json:"supports_post_turn"`
	SupportsFailure  bool        `json:"supports_failure"`
	SupportsCancel   bool        `json:"supports_cancel"`
	CoverageGap      bool        `json:"coverage_gap,omitempty"`
	GapReason        ReasonCode  `json:"gap_reason,omitempty"`
}

// MemoriaPin pins an immutable, SHA-256 verified advisory snapshot from Memoria.
// Live scheduling and admission remain independent of Memoria; missing, stale,
// untrusted, or tied pins must abstain fail-closed (Revision 5 §8.3).
type MemoriaPin struct {
	Room          string        `json:"room"`
	VersionSHA256 string        `json:"version_sha256"`
	ObservedAt    time.Time     `json:"observed_at"`
	MaxAge        time.Duration `json:"max_age_ns"`
	Trusted       bool          `json:"trusted"`
	Tied          bool          `json:"tied,omitempty"`
}

// ShouldAbstain reports whether the optimizer must ignore this advisory pin.
func (m *MemoriaPin) ShouldAbstain(nowUTC time.Time) (bool, ReasonCode) {
	if m == nil {
		return true, ReasonMissingEvidence
	}
	if strings.TrimSpace(m.Room) == "" || !isLowerHex64(m.VersionSHA256) || !m.Trusted {
		return true, ReasonMissingEvidence
	}
	if m.ObservedAt.IsZero() || m.MaxAge <= 0 {
		return true, ReasonMissingEvidence
	}
	age := nowUTC.Sub(m.ObservedAt)
	if age < 0 || age > m.MaxAge {
		return true, ReasonStaleAuthority
	}
	if m.Tied {
		return true, ReasonNoChange
	}
	return false, ReasonOK
}

// DecisionSnapshot freezes all trusted state versions evaluated in one turn
// cycle (Revision 5 §5:258). Worker estimates alone cannot stand in for trusted
// runtime state.
type DecisionSnapshot struct {
	SchemaVersion     string                 `json:"schema_version"`
	VocabularyVersion string                 `json:"vocabulary_version"`
	VocabularyDigest  string                 `json:"vocabulary_digest"`
	SnapshotID        string                 `json:"snapshot_id"`
	TriggerEventID    string                 `json:"trigger_event_id"`
	TriggerPhase      TurnPhase              `json:"trigger_phase"`
	ObservedAt        time.Time              `json:"observed_at"`
	BootID            string                 `json:"boot_id"`
	BootElapsed       time.Duration          `json:"boot_elapsed_ns"`
	SwarmID           string                 `json:"swarm_id"`
	RootSwarmID       string                 `json:"root_swarm_id"`
	PlanHead          string                 `json:"plan_head"`
	TaskGenerations   map[string]uint64      `json:"task_generations,omitempty"`
	WorkforceRev      uint64                 `json:"workforce_rev"`
	DemandRev         uint64                 `json:"demand_rev"`
	PolicyVersion     string                 `json:"policy_version"`
	ModelVersion      string                 `json:"model_version,omitempty"`
	PoolRev           uint64                 `json:"pool_rev"`
	CapabilityRev     uint64                 `json:"capability_rev"`
	QuotaRev          uint64                 `json:"quota_rev"`
	MemoryPin         *MemoriaPin            `json:"memory_pin,omitempty"`
	Workforce         WorkforceCounts        `json:"workforce"`
	Frontier          FrontierSummary        `json:"frontier"`
	Pool              PoolCapacitySnapshot   `json:"pool"`
	Quota             QuotaSnapshot          `json:"quota"`
	DriverCoverage    []DriverCoverageStatus `json:"driver_coverage,omitempty"`
	TrustedSource     bool                   `json:"trusted_source"`
}

// Validate checks schema/vocabulary versions, required revisions, and bounds.
func (s DecisionSnapshot) Validate() error {
	if err := CheckVersionCompatibility(s.SchemaVersion, s.VocabularyVersion, s.VocabularyDigest, true); err != nil {
		return err
	}
	if strings.TrimSpace(s.SnapshotID) == "" || strings.TrimSpace(s.TriggerEventID) == "" {
		return fmt.Errorf("%w: missing snapshot_id or trigger_event_id", ErrInvalidSnapshot)
	}
	if !s.TriggerPhase.Valid() {
		return fmt.Errorf("%w: invalid trigger_phase %q", ErrInvalidSnapshot, s.TriggerPhase)
	}
	if s.ObservedAt.IsZero() || strings.TrimSpace(s.BootID) == "" || s.BootElapsed < 0 {
		return fmt.Errorf("%w: invalid timestamp or boot identity", ErrInvalidSnapshot)
	}
	if strings.TrimSpace(s.SwarmID) == "" || strings.TrimSpace(s.RootSwarmID) == "" {
		return fmt.Errorf("%w: missing swarm_id or root_swarm_id", ErrInvalidSnapshot)
	}
	if strings.TrimSpace(s.PlanHead) == "" {
		return fmt.Errorf("%w: missing plan_head", ErrInvalidSnapshot)
	}
	if strings.TrimSpace(s.PolicyVersion) == "" {
		return fmt.Errorf("%w: missing policy_version", ErrInvalidSnapshot)
	}
	if !s.TrustedSource {
		return fmt.Errorf("%w: snapshot must come from trusted runtime state", ErrInvalidSnapshot)
	}
	if err := s.Workforce.Validate(); err != nil {
		return err
	}
	if s.Frontier.PendingLaunches < 0 {
		return fmt.Errorf("%w: pending_launches cannot be negative", ErrInvalidSnapshot)
	}
	if err := s.Pool.Validate(); err != nil {
		return err
	}
	if s.Quota.BudgetRemainingPct < 0 || s.Quota.BudgetRemainingPct > 100 ||
		s.Quota.QuotaRemainingPct < 0 || s.Quota.QuotaRemainingPct > 100 {
		return fmt.Errorf("%w: quota and budget remaining percentages must be in [0,100]", ErrInvalidSnapshot)
	}
	for task, gen := range s.TaskGenerations {
		if strings.TrimSpace(task) == "" || gen == 0 {
			return fmt.Errorf("%w: invalid task generation entry (%q=%d)", ErrInvalidSnapshot, task, gen)
		}
	}
	for i, bt := range s.Frontier.BlockedTasks {
		if !bt.Blocker.Valid() || !bt.Reason.Valid() {
			return fmt.Errorf("%w: blocked_tasks[%d] has invalid blocker/reason", ErrInvalidSnapshot, i)
		}
	}
	return nil
}

// CanonicalDigest returns a deterministic SHA-256 digest of s suitable for
// snapshot coalescing and A/B replay parity verification.
func (s DecisionSnapshot) CanonicalDigest() (string, error) {
	if err := s.Validate(); err != nil {
		return "", err
	}
	return canonicalSHA256(s)
}

// Clone returns a deep copy of s so concurrent evaluators cannot alias mutable
// maps or slices.
func (s DecisionSnapshot) Clone() DecisionSnapshot {
	out := s
	if s.TaskGenerations != nil {
		out.TaskGenerations = maps.Clone(s.TaskGenerations)
	}
	if s.MemoryPin != nil {
		pin := *s.MemoryPin
		out.MemoryPin = &pin
	}
	out.Frontier.ReadyTasks = slices.Clone(s.Frontier.ReadyTasks)
	for i := range out.Frontier.ReadyTasks {
		out.Frontier.ReadyTasks[i].Vector = out.Frontier.ReadyTasks[i].Vector.Clone()
	}
	out.Frontier.EligibleReviews = slices.Clone(s.Frontier.EligibleReviews)
	for i := range out.Frontier.EligibleReviews {
		out.Frontier.EligibleReviews[i].Vector = out.Frontier.EligibleReviews[i].Vector.Clone()
	}
	out.Frontier.BlockedTasks = slices.Clone(s.Frontier.BlockedTasks)
	out.Frontier.ActiveLeases = slices.Clone(s.Frontier.ActiveLeases)
	out.Frontier.SplitCandidates = slices.Clone(s.Frontier.SplitCandidates)
	out.Pool.Envelope = s.Pool.Envelope.Clone()
	out.Pool.Used = s.Pool.Used.Clone()
	out.Pool.HeldUnsettled = s.Pool.HeldUnsettled.Clone()
	out.Pool.Free = s.Pool.Free.Clone()
	out.Quota.PinnedMembers = slices.Clone(s.Quota.PinnedMembers)
	out.Quota.AvailableHelpers = slices.Clone(s.Quota.AvailableHelpers)
	out.DriverCoverage = slices.Clone(s.DriverCoverage)
	return out
}
