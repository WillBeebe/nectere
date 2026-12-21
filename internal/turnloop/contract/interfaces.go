package contract

import (
	"context"
	"time"
)

// Clock supplies UTC wall time alongside boot-scoped monotonic elapsed time
// (including suspend) so deadlines survive wall-clock jumps and invalidate
// cleanly across host reboots (Revision 5 §6:320).
//
// Now() satisfies github.com/WillBeebe/fabrica.Clock directly.
type Clock interface {
	Now() time.Time
	NowUTC() time.Time
	BootID() string
	BootElapsed() time.Duration
}

// TurnObserver is implemented by the runtime turn-loop ingestion boundary
// (Package C -> Package I) to normalize driver, hook, exec, and wake turns.
type TurnObserver interface {
	ObserveTurn(ctx context.Context, ev TurnEvent) error
	DriverCoverage() []DriverCoverageStatus
}

// CogitoInput provides the local per-agent context evaluated by Cogito without
// making an extra billable LLM call (Package C, Revision 5 §1.3).
type CogitoInput struct {
	Event             TurnEvent              `json:"event"`
	LastCheckpointRef string                 `json:"last_checkpoint_ref,omitempty"`
	ActiveProfileID   string                 `json:"active_profile_id,omitempty"`
	ActiveVector      ResourceVector         `json:"active_vector,omitempty"`
	AvailableProfiles []string               `json:"available_profiles,omitempty"`
	ObservedPeakUsage *ObservedResourceUsage `json:"observed_peak_usage,omitempty"`
	OwnedPathsCount   int                    `json:"owned_paths_count,omitempty"`
	RecentErrorCount  int                    `json:"recent_error_count,omitempty"`
}

// CogitoEvaluator is implemented by Package C to produce compact per-agent
// evidence deltas and safe handoff/yield hints at every logical turn boundary.
type CogitoEvaluator interface {
	EvaluateLocal(ctx context.Context, input CogitoInput) (CogitoObservation, error)
}

// NativeLoopEvaluator is implemented by Package D (both deterministic Go/Fari
// control baseline and optional Cogitamus policy) behind identical inputs and
// outputs for A/B replay parity (Revision 5 §§2, 5, 8.5).
type NativeLoopEvaluator interface {
	PolicyVersion() string
	Evaluate(ctx context.Context, snap DecisionSnapshot) (DecisionBatch, error)
}

// GraphMutationValidator is implemented by Package D (d_graph) to enforce
// revision-safe task splits, joins, and merges before committing to Nexum.
type GraphMutationValidator interface {
	ValidateSplit(snap DecisionSnapshot, spec SplitSpec) error
	ValidateMerge(snap DecisionSnapshot, spec MergeSpec) error
}

// WorkforcePlan summarizes the ordered staffing actions proposed by Package E
// (reassignment and wake-before-spawn, batch expansion, contraction, or yield).
type WorkforcePlan struct {
	TargetActive           int      `json:"target_active"`
	ReuseIdleMembers       []string `json:"reuse_idle_members,omitempty"`
	WakeParkedMembers      []string `json:"wake_parked_members,omitempty"`
	SpawnMissingWorkers    int      `json:"spawn_missing_workers"`
	SpawnMissingReviewers  int      `json:"spawn_missing_reviewers"`
	DrainExcessCount       int      `json:"drain_excess_count"`
	Actions                []Action `json:"actions,omitempty"`
	UnusedSlotsExplanation string   `json:"unused_slots_explanation,omitempty"`
}

// AdmissionCandidate describes one ready, fitting request competing for an
// actual capacity opening (Package E / Package F, Revision 5 §5:279-284).
type AdmissionCandidate struct {
	Request             ExecutionRequest `json:"request"`
	SwarmBlockedCompute bool             `json:"swarm_blocked_compute"`
	InputBlocked        bool             `json:"input_blocked"`
	RootCPUUsedFrac     float64          `json:"root_cpu_used_frac"`
	RootMemUsedFrac     float64          `json:"root_mem_used_frac"`
	WaitingSinceBoot    time.Duration    `json:"waiting_since_boot_ns"`
	EnqueuedSeq         uint64           `json:"enqueued_seq"`
}

// WorkforceArbitrator is implemented by Package E (e_elastic) for workforce
// elasticity and progress-based contention ranking.
type WorkforceArbitrator interface {
	PlanWorkforce(snap DecisionSnapshot, policy ContentionPolicy) (WorkforcePlan, error)
	RankEligibleRequests(pool PoolCapacitySnapshot, candidates []AdmissionCandidate, policy ContentionPolicy, nowBoot time.Duration) []AdmissionCandidate
}

// SubmitStatus reports the immediate outcome of PoolOwner.Submit.
type SubmitStatus string

const (
	SubmitPending  SubmitStatus = "pending"
	SubmitDenied   SubmitStatus = "denied"
	SubmitExisting SubmitStatus = "existing"
)

// SubmitReceipt is returned by PoolOwner.Submit (Revision 5 §4:189).
type SubmitReceipt struct {
	Status      SubmitStatus     `json:"status"`
	TicketID    string           `json:"ticket_id,omitempty"`
	State       ExecutionState   `json:"state"`
	EventCursor uint64           `json:"event_cursor"`
	Reason      ReasonCode       `json:"reason"`
	Grant       *ComputeGrant    `json:"grant,omitempty"`
	Terminal    *TerminalReceipt `json:"terminal,omitempty"`
}

// PoolEvent is one durable outbox entry returned by PoolOwner.Watch.
type PoolEvent struct {
	Seq           uint64           `json:"seq"`
	PoolID        string           `json:"pool_id"`
	OwnerEpoch    uint64           `json:"owner_epoch"`
	Kind          string           `json:"kind"`
	ExecutionKey  string           `json:"execution_key,omitempty"`
	State         ExecutionState   `json:"state,omitempty"`
	Reason        ReasonCode       `json:"reason,omitempty"`
	OccurredAtUTC time.Time        `json:"occurred_at_utc"`
	Receipt       *TerminalReceipt `json:"receipt,omitempty"`
}

// WatchBatch resumes from sinceSeq or returns a snapshot on sequence gap.
type WatchBatch struct {
	Events      []PoolEvent         `json:"events,omitempty"`
	NextSeq     uint64              `json:"next_seq"`
	GapSnapshot *PoolStatusSnapshot `json:"gap_snapshot,omitempty"`
}

// CancelReceipt confirms idempotent cancellation against the pool owner.
type CancelReceipt struct {
	ExecutionKey string         `json:"execution_key"`
	State        ExecutionState `json:"state"`
	GateSealed   bool           `json:"gate_sealed"`
	WasStarted   bool           `json:"was_started"`
	Reason       ReasonCode     `json:"reason"`
}

// StartAuthorizationRequest is issued ONLY by the trusted supervisor after
// preparing an inactive execution scope (Revision 5 §4:209).
type StartAuthorizationRequest struct {
	Caller        CallerKind   `json:"caller"`
	Key           ExecutionKey `json:"key"`
	OwnerEpoch    uint64       `json:"owner_epoch"`
	ReservationID string       `json:"reservation_id"`
	FenceToken    uint64       `json:"fence_token"`
	ScopeName     string       `json:"scope_name"`
	BootID        string       `json:"boot_id"`
}

// StartAuthorization is the one-time, non-reusable launch permission consumed
// by the supervisor's cancellable launch gate (Revision 5 §4:212,224).
type StartAuthorization struct {
	Authorized     bool          `json:"authorized"`
	Grant          ComputeGrant  `json:"grant"`
	Nonce          string        `json:"nonce"`
	AuthorizedAt   time.Time     `json:"authorized_at"`
	AuthorizedBoot time.Duration `json:"authorized_boot_ns"`
	Reason         ReasonCode    `json:"reason"`
}

// ScopeStateUpdate reports supervisor lifecycle observations to the pool owner.
type ScopeStateUpdate struct {
	Caller         CallerKind     `json:"caller"`
	Key            ExecutionKey   `json:"key"`
	OwnerEpoch     uint64         `json:"owner_epoch"`
	ReservationID  string         `json:"reservation_id"`
	FenceToken     uint64         `json:"fence_token"`
	ScopeName      string         `json:"scope_name"`
	State          ExecutionState `json:"state"`
	Reason         ReasonCode     `json:"reason"`
	ObservedAtUTC  time.Time      `json:"observed_at_utc"`
	ObservedAtBoot time.Duration  `json:"observed_at_boot_ns"`
}

// CloseHoldRequest is submitted ONLY by the trusted supervisor once the launch
// gate is sealed and the execution scope is verified empty (or quarantined).
type CloseHoldRequest struct {
	Caller              CallerKind            `json:"caller"`
	Key                 ExecutionKey          `json:"key"`
	OwnerEpoch          uint64                `json:"owner_epoch"`
	ReservationID       string                `json:"reservation_id"`
	FenceToken          uint64                `json:"fence_token"`
	TerminationReason   TerminationReason     `json:"termination_reason"`
	Disposition         ReasonCode            `json:"disposition"`
	Usage               ObservedResourceUsage `json:"usage"`
	ScopeEvidence       *ScopeEmptyEvidence   `json:"scope_evidence,omitempty"`
	ExecutionReceiptRef string                `json:"execution_receipt_ref,omitempty"`
}

// PoolStatusSnapshot is the read-only operator view of a managed local pool
// (Revision 5 §8.5:402). Reading status never authorizes work.
type PoolStatusSnapshot struct {
	PoolID           string               `json:"pool_id"`
	PoolIncarnation  string               `json:"pool_incarnation"`
	OwnerEpoch       uint64               `json:"owner_epoch"`
	PoolRev          uint64               `json:"pool_rev"`
	Capacity         PoolCapacitySnapshot `json:"capacity"`
	QueuedCount      int                  `json:"queued_count"`
	HeldCount        int                  `json:"held_count"`
	StartingCount    int                  `json:"starting_count"`
	RunningCount     int                  `json:"running_count"`
	DrainingCount    int                  `json:"draining_count"`
	QuarantinedCount int                  `json:"quarantined_count"`
	OldestWait       time.Duration        `json:"oldest_wait_ns"`
	LastReconcileAt  time.Time            `json:"last_reconcile_at"`
}

// PoolOwner is implemented by Package F (f_owner): the single local SQLite-WAL
// pool owner serializing demand, admission, grants, and settlement alongside
// versioned Fabrica state snapshots.
type PoolOwner interface {
	Submit(ctx context.Context, req ExecutionRequest) (SubmitReceipt, error)
	PublishDemand(ctx context.Context, spec DemandSpec) (DemandRevisionOutcome, error)
	Watch(ctx context.Context, poolID string, sinceSeq uint64) (WatchBatch, error)
	Cancel(ctx context.Context, auth CallerAuthority, key ExecutionKey, reason ReasonCode) (CancelReceipt, error)
	AuthorizeStart(ctx context.Context, req StartAuthorizationRequest) (StartAuthorization, error)
	ReportScopeState(ctx context.Context, update ScopeStateUpdate) error
	CloseHold(ctx context.Context, req CloseHoldRequest) (TerminalReceipt, error)
	Status(ctx context.Context) (PoolStatusSnapshot, error)
}

// PreparedScope identifies an inactive OS execution scope whose resource limits
// have been verified before requesting one-time start authorization.
type PreparedScope struct {
	ScopeName       string          `json:"scope_name"`
	PoolID          string          `json:"pool_id"`
	PoolIncarnation string          `json:"pool_incarnation"`
	BootID          string          `json:"boot_id"`
	EnforcementMode EnforcementMode `json:"enforcement_mode"`
	VerifiedLimits  ResourceVector  `json:"verified_limits"`
	Grant           ComputeGrant    `json:"grant"`
}

// LaunchResult summarizes a supervised execution run once started.
type LaunchResult struct {
	Started             bool                  `json:"started"`
	TerminationReason   TerminationReason     `json:"termination_reason"`
	ExitCode            int                   `json:"exit_code,omitempty"`
	Usage               ObservedResourceUsage `json:"usage"`
	ExecutionReceiptRef string                `json:"execution_receipt_ref,omitempty"`
}

// ScopeInspection reports live OS process presence for startup crash recovery.
type ScopeInspection struct {
	ScopeName      string `json:"scope_name"`
	BootID         string `json:"boot_id"`
	Active         bool   `json:"active"`
	GateSealed     bool   `json:"gate_sealed"`
	RemainingProcs int    `json:"remaining_procs"`
	OwnerKnown     bool   `json:"owner_known"`
	ReservationID  string `json:"reservation_id,omitempty"`
	OwnerEpoch     uint64 `json:"owner_epoch,omitempty"`
	FenceToken     uint64 `json:"fence_token,omitempty"`
}

// LaunchGate serializes cancellation against one-time start consumption so
// either cancellation wins (zero launches) or launch wins (stop and drain).
// BuildBroker adapts a narrow equivalent via buildbroker.Config to preserve
// its zero-internal-deps rule.
type LaunchGate interface {
	TryConsumeStart(ctx context.Context, req StartAuthorizationRequest) (StartAuthorization, error)
	CancelOrSeal(ctx context.Context, key ExecutionKey, reason TerminationReason) (gateSealed bool, wasStarted bool, err error)
}

// LaunchSupervisor is implemented by Package G (g_supervisor) to own the sole
// start gate, enforce profile limits, drain descendants, and attest empty scopes.
type LaunchSupervisor interface {
	PrepareScope(ctx context.Context, grant ComputeGrant) (PreparedScope, error)
	Launch(ctx context.Context, scope PreparedScope, auth StartAuthorization) (LaunchResult, error)
	SealAndDrain(ctx context.Context, scope PreparedScope, reason TerminationReason) (ScopeEmptyEvidence, error)
	InspectScope(ctx context.Context, scopeName string) (ScopeInspection, error)
	EnumerateScopes(ctx context.Context, poolID string) ([]ScopeInspection, error)
}

// EvidenceSink is implemented by Package H (h_evidence) to project decision
// cards, missed-parallelism samples, phase latencies, and bounded Memoria exports.
type EvidenceSink interface {
	RecordDecision(ctx context.Context, snap DecisionSnapshot, batch DecisionBatch) error
	RecordActionResult(ctx context.Context, res ActionResult) error
	RecordOutcome(ctx context.Context, outcome Outcome) error
	RecordTerminalReceipt(ctx context.Context, receipt TerminalReceipt) error
	RecordMissedParallelism(ctx context.Context, sample MissedParallelismSample) error
	RecordPhaseLatency(ctx context.Context, sample PhaseLatencySample) error
}
