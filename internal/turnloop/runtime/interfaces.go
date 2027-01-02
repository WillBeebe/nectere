package runtime

import (
	"context"
	"errors"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/shadow"
)

// Sentinel errors returned by Package I runtime orchestration and recovery.
var (
	ErrInvalidConfig          = errors.New("turnloop/runtime: invalid service configuration")
	ErrServiceClosed          = errors.New("turnloop/runtime: service closed")
	ErrStorageFailure         = errors.New("turnloop/runtime: durable outbox storage failure")
	ErrStateProviderMissing   = errors.New("turnloop/runtime: state provider is required")
	ErrActuatorMissing        = errors.New("turnloop/runtime: actuator is required")
	ErrNonTurnTriggerRequired = errors.New("turnloop/runtime: non-turn trigger phase required")
	ErrLookupUnsupported      = errors.New("turnloop/runtime: actuator does not support action-id reconciliation")
	ErrSwarmInactive          = errors.New("turnloop/runtime: target swarm is not active")
	ErrRebaseLimitExceeded    = errors.New("turnloop/runtime: exceeded bounded stale-decision rebase limit")
	ErrInterruptedPreVisible  = errors.New("turnloop/runtime: interrupted before durable visibility commit")
	ErrInterruptedPostVisible = errors.New("turnloop/runtime: interrupted after durable visibility commit")
	ErrInterruptedInFlight    = errors.New("turnloop/runtime: interrupted while action dispatch was in flight")
)

// LiveSwarmState carries the trusted live state snapshot read from Nectere and
// the local pool owner at the start of one serialized turn or opportunity cycle.
// Callers MAY supply either a full Frontier snapshot (for initial seed / full
// sync) or an incremental FrontierDelta applied to FrontierIndex.
type LiveSwarmState struct {
	SwarmID         string
	RootSwarmID     string
	PlanHead        string
	WorkforceRev    uint64
	DemandRev       uint64
	PoolRev         uint64
	CapabilityRev   uint64
	QuotaRev        uint64
	Workforce       contract.WorkforceCounts
	Frontier        *contract.FrontierSummary
	FrontierDelta   *collective.FrontierDelta
	TaskGenerations map[string]uint64
	Pool            contract.PoolCapacitySnapshot
	Quota           contract.QuotaSnapshot
	MemoryPin       *contract.MemoriaPin

	// Optional graph-revision enrichments consumed by Package D (collective +
	// revision.Validator) during read-only evaluation.
	CandidateSplits []contract.SplitSpec
	CandidateMerges []contract.MergeSpec
	GraphState      *revision.GraphState

	// Optional active stream profile metadata forwarded to Package C (cogito).
	ProfileContext *cogito.StreamProfileContext

	// WithinScope controls whether delegated actions for this swarm currently
	// sit within operator-approved scope bounds. Nil defaults to true.
	WithinScope *bool
}

// SwarmTarget identifies one swarm eligible for reconsideration on a pool-wide
// non-turn opportunity event (such as capacity release or pressure relief).
type SwarmTarget struct {
	SwarmID     string
	RootSwarmID string
}

// StateProvider is the narrow read-only live-state interface wired by later
// Nectere runtime integration to supply trusted swarm, frontier, quota, and
// pool state without coupling runtime to concrete store implementations.
type StateProvider interface {
	ReadSwarmState(ctx context.Context, swarmID string) (LiveSwarmState, error)
	ReadLiveRevisions(ctx context.Context, swarmID string) (contract.LiveRevisionState, error)
}

// SwarmLister is an optional extension to StateProvider (or configured
// separately on Service) that enumerates active/parked swarms bound to a local
// pool so pool-level capacity release events can wake parked swarms between
// turns without polling or minting model turns.
type SwarmLister interface {
	ListSwarmsForPool(ctx context.Context, poolID string) ([]SwarmTarget, error)
}

// SwarmListerFunc adapts a function to SwarmLister.
type SwarmListerFunc func(ctx context.Context, poolID string) ([]SwarmTarget, error)

func (f SwarmListerFunc) ListSwarmsForPool(ctx context.Context, poolID string) ([]SwarmTarget, error) {
	return f(ctx, poolID)
}

// Actuator is the narrow authorized execution boundary invoked ONLY for
// validated, authority-checked, precondition-fresh actions persisted in the
// durable SQLite WAL outbox.
//
// Implementations MUST:
//   - honor action.AuthorityMode (proposal_only records a proposal and never
//     mutates live execution state directly),
//   - report accepted spawns immediately via ActionResult.PendingLaunchCount,
//   - reconcile ambiguous/lost replies deterministically in LookupActionResult
//     by (swarmID, decisionID, actionID) so spawns are never blindly retried.
type Actuator interface {
	ExecuteAction(ctx context.Context, swarmID, decisionID string, action contract.Action) (contract.ActionResult, error)
	LookupActionResult(ctx context.Context, swarmID, decisionID, actionID string) (contract.ActionResult, bool, error)
}

// ActionAuthorizer optionally augments the default contract.CheckActionAuthority
// gate right before an outbox action is dispatched to Actuator.
type ActionAuthorizer interface {
	AuthorizeAction(ctx context.Context, swarmID string, actorRole contract.MemberRole, snap contract.DecisionSnapshot, action contract.Action, live contract.LiveRevisionState) error
}

// ActionAuthorizerFunc adapts a function to ActionAuthorizer.
type ActionAuthorizerFunc func(ctx context.Context, swarmID string, actorRole contract.MemberRole, snap contract.DecisionSnapshot, action contract.Action, live contract.LiveRevisionState) error

func (f ActionAuthorizerFunc) AuthorizeAction(ctx context.Context, swarmID string, actorRole contract.MemberRole, snap contract.DecisionSnapshot, action contract.Action, live contract.LiveRevisionState) error {
	return f(ctx, swarmID, actorRole, snap, action, live)
}

// FaultHooks injects deterministic interruptions on BOTH sides of the durable
// visibility boundary and around action dispatch so tests can prove crash and
// lost-reply recovery converge to one consistent state.
type FaultHooks struct {
	// BeforeDecisionCommit runs inside the turn pipeline strictly BEFORE the
	// SQLite WAL transaction commits the decision and action outbox rows.
	BeforeDecisionCommit func(ctx context.Context, snap contract.DecisionSnapshot, batch contract.DecisionBatch) error

	// AfterDecisionCommit runs strictly AFTER the SQLite WAL transaction has
	// committed the decision and pending outbox rows, BEFORE evidence/actuation
	// completes or the caller receives a reply.
	AfterDecisionCommit func(ctx context.Context, rec CommittedDecision) error

	// BeforeActionDispatch runs before marking an outbox row dispatched.
	BeforeActionDispatch func(ctx context.Context, decisionID string, action contract.Action) error

	// AfterMarkDispatched runs strictly AFTER the outbox row is durably marked
	// "dispatched" in SQLite WAL, BEFORE Actuator.ExecuteAction is invoked.
	AfterMarkDispatched func(ctx context.Context, decisionID string, action contract.Action) error

	// AfterActuatorBeforePersist runs strictly AFTER Actuator.ExecuteAction
	// returns a result, BEFORE that result is persisted to the SQLite outbox.
	AfterActuatorBeforePersist func(ctx context.Context, res contract.ActionResult) error
}

// Config configures a shared Package I runtime.Service.
type Config struct {
	// DBPath is the durable SQLite WAL file path for committed turn observations,
	// decisions, idempotent action outbox entries, and pool watch cursors.
	DBPath string

	// StateProvider reads trusted live swarm state and live revision checks.
	StateProvider StateProvider

	// Actuator executes authorized, precondition-checked outbox actions.
	Actuator Actuator

	// SwarmLister optionally enumerates parked/active swarms bound to a pool for
	// pool-level non-turn events. If nil and StateProvider implements
	// SwarmLister, StateProvider is used automatically.
	SwarmLister SwarmLister

	// PoolOwner optionally binds a local contract.PoolOwner (Package F or
	// i_admit) for PollPoolOnce / pool status snapshots.
	PoolOwner contract.PoolOwner

	// Clock supplies UTC wall time and monotonic boot elapsed time.
	Clock contract.Clock

	// ActorRole sets the authority role enforced on decisions and actuation.
	// Defaults to contract.RoleCoordinator.
	ActorRole contract.MemberRole

	// ContentionPolicy sets the Package E contention policy. Defaults to
	// contract.DefaultContentionPolicy().
	ContentionPolicy *contract.ContentionPolicy

	// Optional injected Package C, D, E, H components. When nil, Service builds
	// and wires the real accepted packages directly:
	//   - Package C: cogito.NewObserver + cogito.NewEvaluator
	//   - Package D: collective.NewFrontierIndex + collective.NewCogitamusEvaluator
	//                + revision.NewValidator
	//   - Package E: elastic.NewArbitrator
	//   - Package H: evidence.NewStore
	CogitoEvaluator     contract.CogitoEvaluator
	Coverage            *cogito.CoverageRegistry
	Evaluator           contract.NativeLoopEvaluator
	EligibilityProber   contract.EligibilityProber
	WorkforceArbitrator contract.WorkforceArbitrator
	GraphValidator      contract.GraphMutationValidator
	InferenceModel      collective.InferenceModel
	Evidence            *evidence.Store
	Authorizer          ActionAuthorizer

	// Optional Pillar 2 Starter Memoria wiring forwarded to collective.CogitamusEvaluator.
	StarterBundle      *startermemoria.StarterBundle
	StarterEnv         *startermemoria.CompatEnv
	StarterBlendConfig *startermemoria.BlendConfig
	StarterLocalCounts collective.StarterLocalCountsFunc
	StarterEnabled     bool

	// PolicyVersion optionally overrides the collective evaluator policy label.
	PolicyVersion string

	// MinConfidence and InferenceTimeout tune collective.CogitamusEvaluator when
	// Evaluator is nil.
	MinConfidence    float64
	InferenceTimeout time.Duration

	// Adaptive Reasoning Depth tuning forwarded to collective.DeliberativeEvaluator
	// when Evaluator is nil (defaults: MaxDepth=2, ChallengeDeadline=3ms).
	ChallengeDeadline    time.Duration
	MaxDeliberationDepth int
	DisableDeliberation  bool
	ProbeAllWakes        bool

	// MaxRebases bounds automatic stale-decision rebases within a single turn or
	// recovery pass. Defaults to 2.
	MaxRebases int

	// DisableCoalescing disables collective snapshot coalescing when true.
	DisableCoalescing bool

	// OnGap is optionally notified whenever Package C cogito.Observer detects a
	// sequence gap or out-of-order turn event.
	OnGap func(ctx context.Context, notice cogito.GapNotice)

	// Faults injects deterministic pre/post-visibility test faults.
	Faults *FaultHooks

	// WholeTurnShadow enables the opt-in bounded, nonblocking, read-only N02
	// whole-turn Mater shadow evaluator. Nil or Enabled=false keeps shadow off
	// with zero worker goroutines and unchanged hot-path behavior.
	WholeTurnShadow *WholeTurnShadowConfig

	// Ownership configures N03 durable execution ownership, fencing, and
	// rollback drain behavior. Nil (default) keeps the legacy path authoritative
	// with no enabled candidate writer.
	Ownership *OwnershipConfig
}

// WholeTurnShadowConfig configures the opt-in, bounded, nonblocking, read-only
// N02 runtime shadow runner. Feature default is OFF (nil or Enabled=false).
type WholeTurnShadowConfig struct {
	// Enabled turns on background shadow evaluation when true (default false).
	Enabled bool

	// QueueSize sets the bounded FIFO queue capacity (defaults to 64 when <= 0).
	// When full, new shadow work is dropped immediately without blocking the
	// active writer and recorded as an explicit comparison gap.
	QueueSize int

	// OnResult optionally receives completed, dropped, or skipped comparison
	// observations asynchronously from a single dedicated background observation
	// goroutine (not started when nil) fed by a bounded FIFO buffer of capacity
	// QueueSize. It is never invoked inline on the active writer or shadow
	// evaluator goroutine, and no internal runner lock is held during the call
	// (so reading Stats is safe, and a stalled callback never blocks the active
	// writer or evaluator). If the buffer is full or the runner is closed, the
	// observation is dropped immediately without blocking, incrementing
	// DroppedObservations and forcing Promotable to false.
	//
	// Shutdown contract: Close cancels unstarted queued observations (counting
	// them in DroppedObservations) and waits on obsDone for any currently
	// executing OnResult invocation to return. OnResult MUST NOT synchronously
	// call Close or DrainWholeTurnShadow/Drain on its own Service or runner
	// (doing so will self-deadlock), and callers must release any blocked
	// callback so Close can finish without leaking the observation goroutine.
	OnResult func(WholeTurnShadowObservation)

	// MaxTrackedGapSwarms bounds the per-swarm gap-tracking map (defaults to
	// DefaultWholeTurnShadowMaxTrackedGapSwarms when <= 0). When a new distinct
	// gapped swarm exceeds this cap, the map is cleared and the runner switches
	// to a conservative sticky GlobalGapUnknown state.
	MaxTrackedGapSwarms int

	// BeforeEvaluate is an optional hook run inside the background shadow worker
	// before evaluating a dequeued job (used in tests to stall the consumer and
	// prove nonblocking queue drops and clean Close interruption).
	BeforeEvaluate func(ctx context.Context)

	// Evaluator optionally overrides the constructed shadow.WholeTurnEvaluator
	// (primarily for negative-control divergence tests). When nil, Service builds
	// one matching its configured evaluator parameters.
	Evaluator *shadow.WholeTurnEvaluator
}

// WholeTurnShadowObservation records one completed, dropped, or skipped shadow
// comparison captured at the instant it was queued. Because delivery to
// OnResult is asynchronous, an observation can be stale by the time it is
// received (for example, after a later admission, gap, overflow, or divergence)
// and NEVER authorizes promotion. Inspect WholeTurnShadowRunner.Stats /
// Service.WholeTurnShadowStats for a coherent global snapshot.
type WholeTurnShadowObservation struct {
	SwarmID    string                     `json:"swarm_id"`
	SnapshotID string                     `json:"snapshot_id"`
	DecisionID string                     `json:"decision_id"`
	State      string                     `json:"state"`
	CacheMode  string                     `json:"cache_mode,omitempty"`
	Diff       *shadow.WholeTurnFieldDiff `json:"diff,omitempty"`
	Err        error                      `json:"-"`
	// AllowPromote is a per-comparison, point-in-time snapshot computed when
	// this observation was enqueued (not a global or live readiness signal).
	// It can be stale upon asynchronous delivery and never authorizes
	// promotion; use Stats().Promotable for coherent runner-wide completeness.
	AllowPromote bool                        `json:"allow_promote"`
	HasGap       bool                        `json:"has_gap"`
	EffectSlots  int                         `json:"effect_slots"`
	Metrics      shadow.WholeTurnPassMetrics `json:"metrics"`
	Duration     time.Duration               `json:"duration_ns"`
}

// WholeTurnShadowStats reports a single coherent, mutex-guarded point-in-time
// snapshot of read-only counters for the N02 runtime shadow runner. A lost,
// unsupported, or undelivered comparison prevents Promotable from becoming
// true. Promotable reflects only runner comparison-completeness (all submitted
// turns matched with zero pending work, gaps, or effect slots), not release or
// latency promotion eligibility.
type WholeTurnShadowStats struct {
	Enabled             bool   `json:"enabled"`
	QueueCapacity       int    `json:"queue_capacity"`
	QueueDepth          int    `json:"queue_depth"`
	Pending             int    `json:"pending"`
	PendingObservations int    `json:"pending_observations"`
	Submitted           uint64 `json:"submitted"`
	Completed           uint64 `json:"completed"`
	Matched             uint64 `json:"matched"`
	Diverged            uint64 `json:"diverged"`
	Errors              uint64 `json:"errors"`
	DroppedQueueFull    uint64 `json:"dropped_queue_full"`
	DroppedClosed       uint64 `json:"dropped_closed"`
	DroppedObservations uint64 `json:"dropped_observations"`
	SkippedDeliberated  uint64 `json:"skipped_deliberated"`
	SkippedUnsupported  uint64 `json:"skipped_unsupported"`
	ComparisonGaps      uint64 `json:"comparison_gaps"`
	TrackedGapSwarms    int    `json:"tracked_gap_swarms"`
	GlobalGapUnknown    bool   `json:"global_gap_unknown"`
	ColdPasses          uint64 `json:"cold_passes"`
	IncrementalPasses   uint64 `json:"incremental_passes"`
	CoalescedPasses     uint64 `json:"coalesced_passes"`
	IdlePasses          uint64 `json:"idle_passes"`
	NodesEvaluated      uint64 `json:"nodes_evaluated"`
	CachedViewHits      uint64 `json:"cached_view_hits"`
	SourceChanges       uint64 `json:"source_changes"`
	SupportChanges      uint64 `json:"support_changes"`
	EffectSlotsSeen     uint64 `json:"effect_slots_seen"`
	TotalDurationNs     uint64 `json:"total_duration_ns"`
	Promotable          bool   `json:"promotable"`
}

// DecisionStatus tracks the durable lifecycle of one committed DecisionBatch.
type DecisionStatus string

const (
	DecisionCommitted          DecisionStatus = "committed"
	DecisionSettled            DecisionStatus = "settled"
	DecisionPartialFailure     DecisionStatus = "partial_failure"
	DecisionStalePendingRebase DecisionStatus = "stale_pending_rebase"
	DecisionStaleRebased       DecisionStatus = "stale_rebased"
	DecisionStaleExhausted     DecisionStatus = "stale_exhausted"
)

// OutboxActionStatus tracks one action inside the durable SQLite WAL outbox.
type OutboxActionStatus string

const (
	OutboxPending    OutboxActionStatus = "pending"
	OutboxDispatched OutboxActionStatus = "dispatched"
	OutboxApplied    OutboxActionStatus = "applied"
	OutboxRejected   OutboxActionStatus = "rejected"
	OutboxStale      OutboxActionStatus = "stale"
	OutboxUnknown    OutboxActionStatus = "unknown"
)

// IsTerminal reports whether s is a settled terminal outbox state.
func (s OutboxActionStatus) IsTerminal() bool {
	switch s {
	case OutboxApplied, OutboxRejected, OutboxStale, OutboxUnknown:
		return true
	default:
		return false
	}
}

// OutboxActionRecord is one persisted action entry inside action_outbox.
type OutboxActionRecord struct {
	DecisionID            string                 `json:"decision_id"`
	ActionID              string                 `json:"action_id"`
	SwarmID               string                 `json:"swarm_id"`
	SeqOrder              int                    `json:"seq_order"`
	Action                contract.Action        `json:"action"`
	Status                OutboxActionStatus     `json:"status"`
	Attempts              int                    `json:"attempts"`
	Reason                contract.ReasonCode    `json:"reason,omitempty"`
	ReceiptRef            string                 `json:"receipt_ref,omitempty"`
	PendingLaunchCount    int                    `json:"pending_launch_count,omitempty"`
	ResultingPlanHead     string                 `json:"resulting_plan_head,omitempty"`
	ResultingDemandRev    uint64                 `json:"resulting_demand_rev,omitempty"`
	ResultingWorkforceRev uint64                 `json:"resulting_workforce_rev,omitempty"`
	Result                *contract.ActionResult `json:"result,omitempty"`
	CreatedAtUTC          time.Time              `json:"created_at_utc"`
	UpdatedAtUTC          time.Time              `json:"updated_at_utc"`
}

// CommittedDecision is one durable decision record paired with its snapshot,
// batch, and outbox status.
type CommittedDecision struct {
	DecisionID     string                    `json:"decision_id"`
	SwarmID        string                    `json:"swarm_id"`
	TriggerSource  contract.EventSource      `json:"trigger_source"`
	TriggerEventID string                    `json:"trigger_event_id"`
	SnapshotID     string                    `json:"snapshot_id"`
	SnapshotDigest string                    `json:"snapshot_digest"`
	PolicyVersion  string                    `json:"policy_version"`
	Status         DecisionStatus            `json:"status"`
	RebaseCount    int                       `json:"rebase_count"`
	Snapshot       contract.DecisionSnapshot `json:"snapshot"`
	Batch          contract.DecisionBatch    `json:"batch"`
	CreatedAtUTC   time.Time                 `json:"created_at_utc"`
	UpdatedAtUTC   time.Time                 `json:"updated_at_utc"`
}

// TurnCycleResult summarizes one completed, deduplicated, recovered, or
// rebased per-turn / non-turn opportunity cycle.
type TurnCycleResult struct {
	SwarmID        string                    `json:"swarm_id"`
	TriggerEventID string                    `json:"trigger_event_id"`
	TriggerPhase   contract.TurnPhase        `json:"trigger_phase"`
	Duplicate      bool                      `json:"duplicate,omitempty"`
	Recovered      bool                      `json:"recovered,omitempty"`
	NonTurnTrigger bool                      `json:"non_turn_trigger,omitempty"`
	RebaseCount    int                       `json:"rebase_count,omitempty"`
	DecisionStatus DecisionStatus            `json:"decision_status"`
	Snapshot       contract.DecisionSnapshot `json:"snapshot"`
	Batch          contract.DecisionBatch    `json:"batch"`
	ActionResults  []contract.ActionResult   `json:"action_results,omitempty"`
	PartialFailure bool                      `json:"partial_failure,omitempty"`
	StaleDetected  bool                      `json:"stale_detected,omitempty"`
	RebasedFromID  string                    `json:"rebased_from_id,omitempty"`
}

// RecoverySummary summarizes durable SQLite WAL recovery across one or all swarms.
type RecoverySummary struct {
	TurnObservationsLoaded int      `json:"turn_observations_loaded"`
	DecisionsRehydrated    int      `json:"decisions_rehydrated"`
	DecisionsReconciled    int      `json:"decisions_reconciled"`
	ActionsReconciledByID  int      `json:"actions_reconciled_by_id"`
	ActionsDispatched      int      `json:"actions_dispatched"`
	ActionsMarkedStale     int      `json:"actions_marked_stale"`
	ActionsMarkedUnknown   int      `json:"actions_marked_unknown"`
	ActionsHeld            int      `json:"actions_held,omitempty"`
	ActionsFailed          int      `json:"actions_failed"`
	RebasedDecisions       int      `json:"rebased_decisions"`
	SwarmsRecovered        []string `json:"swarms_recovered,omitempty"`
}

// PoolPollResult summarizes one PollPoolOnce pass against contract.PoolOwner.
type PoolPollResult struct {
	PoolID           string            `json:"pool_id"`
	SinceSeq         uint64            `json:"since_seq"`
	NextSeq          uint64            `json:"next_seq"`
	EventsConsumed   int               `json:"events_consumed"`
	GapSnapshotSeen  bool              `json:"gap_snapshot_seen,omitempty"`
	ReceiptsRecorded int               `json:"receipts_recorded,omitempty"`
	TriggeredCycles  []TurnCycleResult `json:"triggered_cycles,omitempty"`
}

// ServiceStats aggregates read-only runtime, Package C cogito, and Package D
// cogitamus + adaptive deliberation counters. ExtraInferenceCalls is structurally
// invariant at 0, and DeliberationPasses is tracked strictly separately from StaleRebases.
type ServiceStats struct {
	ReceiptAdvice        ReceiptAdviceStats             `json:"receipt_advice"`
	Observer             cogito.ObserverStats           `json:"observer"`
	Collective           collective.EvaluatorMetrics    `json:"collective"`
	Deliberation         collective.DeliberationMetrics `json:"deliberation"`
	TurnsProcessed       uint64                         `json:"turns_processed"`
	NonTurnTriggers      uint64                         `json:"non_turn_triggers"`
	DuplicatesSuppressed uint64                         `json:"duplicates_suppressed"`
	DeliberationPasses   uint64                         `json:"deliberation_passes"`
	StaleRebases         uint64                         `json:"stale_rebases"`
	PartialFailures      uint64                         `json:"partial_failures"`
	OutboxRecoveries     uint64                         `json:"outbox_recoveries"`
	ExtraInferenceCalls  uint64                         `json:"extra_inference_calls"`
	WholeTurnShadow      *WholeTurnShadowStats          `json:"whole_turn_shadow,omitempty"`
}
