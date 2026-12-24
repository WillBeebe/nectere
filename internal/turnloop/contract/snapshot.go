package contract

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract/internal/decw5"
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

// Validate checks non-negative bounds and internal consistency via Fari 5 AppValidateWorkforceCounts.
func (w WorkforceCounts) Validate() error {
	res := AppValidateWorkforceCounts(
		int64(w.Desired), int64(w.Admitted), int64(w.Starting), int64(w.Active),
		int64(w.Parked), int64(w.Draining), int64(w.AdditionalOpenings), int64(w.MaxMemberSlots),
	)
	if !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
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

// Validate checks capacity vector invariants and non-negative free headroom via Fari 5.
func (p PoolCapacitySnapshot) Validate() error {
	if res := AppValidatePoolSnapshotHeader(
		strings.TrimSpace(p.PoolID) != "", strings.TrimSpace(p.PoolIncarnation) != "", p.OwnerEpoch,
		p.Cordoned && p.CordonReason != "" && !p.CordonReason.Valid(),
		p.Contention.HighestWaitingBand != "" && !p.Contention.HighestWaitingBand.Valid(),
	); !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
	}
	for _, pair := range []struct {
		name string
		vec  ResourceVector
	}{{"pool.envelope", p.Envelope}, {"pool.used", p.Used}, {"pool.held_unsettled", p.HeldUnsettled}, {"pool.free", p.Free}} {
		if err := pair.vec.Validate(); err != nil {
			return fmt.Errorf("%s: %w", pair.name, err)
		}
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

// ShouldAbstain reports whether the optimizer must ignore this advisory pin via Fari 5.
func (m *MemoriaPin) ShouldAbstain(nowUTC time.Time) (bool, ReasonCode) {
	if m == nil {
		res := AppMemoriaShouldAbstain(true, "", "", false, true, 0, 0, false)
		return res.Abstain, ReasonCode(res.Reason)
	}
	res := AppMemoriaShouldAbstain(
		false, contractClampStr(m.Room, 256), contractClampStr(m.VersionSHA256, 128),
		m.Trusted, m.ObservedAt.IsZero(), int64(m.MaxAge), int64(nowUTC.Sub(m.ObservedAt)), m.Tied,
	)
	return res.Abstain, ReasonCode(res.Reason)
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

// Validate checks schema/vocabulary versions, required revisions, and bounds via Fari 5.
func (s DecisionSnapshot) Validate() error {
	if err := CheckVersionCompatibility(s.SchemaVersion, s.VocabularyVersion, s.VocabularyDigest, true); err != nil {
		return err
	}
	if res := AppValidateDecisionSnapshotCore(
		strings.TrimSpace(s.SnapshotID) != "" && strings.TrimSpace(s.TriggerEventID) != "",
		s.TriggerPhase.Valid(), s.ObservedAt.IsZero(), strings.TrimSpace(s.BootID) != "", int64(s.BootElapsed),
		strings.TrimSpace(s.SwarmID) != "" && strings.TrimSpace(s.RootSwarmID) != "",
		strings.TrimSpace(s.PlanHead) != "", strings.TrimSpace(s.PolicyVersion) != "", s.TrustedSource,
		int64(s.Frontier.PendingLaunches), int64(s.Quota.BudgetRemainingPct), int64(s.Quota.QuotaRemainingPct),
	); !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
	}
	if err := s.Workforce.Validate(); err != nil {
		return err
	}
	if err := s.Pool.Validate(); err != nil {
		return err
	}
	if len(s.TaskGenerations) > 0 && len(s.TaskGenerations) <= 256 {
		tasks := make([]string, 0, len(s.TaskGenerations))
		for task := range s.TaskGenerations {
			tasks = append(tasks, task)
		}
		slices.Sort(tasks)
		entries := make([]decw5.TaskGenEntryIn, len(tasks))
		for i, task := range tasks {
			entries[i] = decw5.TaskGenEntryIn{
				NonBlank: strings.TrimSpace(task) != "",
				Gen:      s.TaskGenerations[task],
			}
		}
		if res, err := decw5.TryValidateTaskGenerations(entries); err == nil {
			if !res.Ok {
				task := tasks[res.BadIndex]
				return fmt.Errorf("%w: invalid task generation entry (%q=%d)", ErrInvalidSnapshot, task, s.TaskGenerations[task])
			}
			tasks = nil
		}
		if tasks != nil {
			for task, gen := range s.TaskGenerations {
				if strings.TrimSpace(task) == "" || gen == 0 {
					return fmt.Errorf("%w: invalid task generation entry (%q=%d)", ErrInvalidSnapshot, task, gen)
				}
			}
		}
	} else {
		for task, gen := range s.TaskGenerations {
			if strings.TrimSpace(task) == "" || gen == 0 {
				return fmt.Errorf("%w: invalid task generation entry (%q=%d)", ErrInvalidSnapshot, task, gen)
			}
		}
	}
	if len(s.Frontier.BlockedTasks) > 0 && len(s.Frontier.BlockedTasks) <= 256 {
		entries := make([]decw5.BlockedTaskEntryIn, len(s.Frontier.BlockedTasks))
		for i, bt := range s.Frontier.BlockedTasks {
			entries[i] = decw5.BlockedTaskEntryIn{
				BlockerValid: bt.Blocker.Valid(),
				ReasonValid:  bt.Reason.Valid(),
			}
		}
		if res, err := decw5.TryValidateBlockedTasks(entries); err == nil {
			if !res.Ok {
				return fmt.Errorf("%w: blocked_tasks[%d] has invalid blocker/reason", ErrInvalidSnapshot, res.BadIndex)
			}
			entries = nil
		}
		if entries != nil {
			for i, bt := range s.Frontier.BlockedTasks {
				if !bt.Blocker.Valid() || !bt.Reason.Valid() {
					return fmt.Errorf("%w: blocked_tasks[%d] has invalid blocker/reason", ErrInvalidSnapshot, i)
				}
			}
		}
	} else {
		for i, bt := range s.Frontier.BlockedTasks {
			if !bt.Blocker.Valid() || !bt.Reason.Valid() {
				return fmt.Errorf("%w: blocked_tasks[%d] has invalid blocker/reason", ErrInvalidSnapshot, i)
			}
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
