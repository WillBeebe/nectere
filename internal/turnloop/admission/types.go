// Package admission implements Catena Revision 5 Package I resource composition:
// a unified, strict-enforcement local admission and supervised lifecycle
// coordinator wiring real Package F (commons.Service + UDS LocalServer/Client),
// Package G (supervisor.Supervisor + OneUseLaunchGate + CoalescedBrokerAdapter),
// and Package E (elastic.Arbitrator) against accepted Package B contracts.
//
// No shadow mode, passive phase, or unmanaged fallback is permitted. BuildBroker
// consumers integrate through pure-stdlib closures (ZeroDepBrokerHooks /
// ZeroDepRunFn) so internal/buildbroker retains zero internal Nectere imports.
package admission

import (
	"context"
	"errors"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/commons"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

const (
	// DefaultDrainTimeout bounds per-scope SealAndDrain during shutdown/cancel.
	DefaultDrainTimeout = 10 * time.Second

	// DefaultRollbackDrainTimeout bounds waiting for in-flight supervised runs
	// to drain during an explicit pool rollback.
	DefaultRollbackDrainTimeout = 15 * time.Second

	// DefaultWatchPollInterval is used only when awaiting grants over a remote
	// PoolOwner transport that does not implement WaitForEvent.
	DefaultWatchPollInterval = 10 * time.Millisecond
)

// Sentinel errors returned by admission composition, cutover, and rollback.
// Where a frozen contract sentinel applies, errors wrap both sentinels so
// callers can match either with errors.Is.
var (
	ErrInvalidConfig           = errors.New("admission: invalid coordinator configuration")
	ErrCoordinatorClosed       = errors.New("admission: coordinator is closed")
	ErrNotActive               = errors.New("admission: pool gate is not active for managed work")
	ErrCutoverPreflightFailed  = errors.New("admission: legacy gate cutover preflight failed; mixed operation refused")
	ErrRollbackCleanupUnproven = errors.New("admission: rollback cleanup unproven; pool remains cordoned and legacy gate NOT restored")
	ErrGrantWaitAborted        = errors.New("admission: waiting for compute grant aborted before admission")
)

// GatePhase tracks the single-gate cutover and rollback lifecycle (Revision 5 §8.4).
// Never permits simultaneous legacy and Commons admission.
type GatePhase string

const (
	PhaseUninitialized    GatePhase = "uninitialized"
	PhaseCutoverPreflight GatePhase = "cutover_preflight"
	PhaseActive           GatePhase = "active"
	PhaseCordoned         GatePhase = "cordoned"
	PhaseRollingBack      GatePhase = "rolling_back"
	PhaseRolledBack       GatePhase = "rolled_back"
	PhaseClosed           GatePhase = "closed"
)

// LegacyGateController abstracts the previous production admission gate during
// Revision 5 §8.4 cutover and rollback so shared wiring proves zero dual-gate
// overlap without this package importing legacy runtime runners directly.
type LegacyGateController interface {
	// PauseLegacyStarts halts new admissions on the legacy gate before cutover.
	PauseLegacyStarts(ctx context.Context) error

	// DrainAndVerifyEmpty drains existing legacy work and returns nil ONLY when
	// legacy execution scopes are verified empty. Any error aborts cutover so
	// mixed operation is never entered.
	DrainAndVerifyEmpty(ctx context.Context) error

	// RestoreLegacyGate re-enables the previous production gate ONLY AFTER
	// Commons admission is cordoned, all owned holds are proven empty, and the
	// Commons owner epoch is sealed and closed.
	RestoreLegacyGate(ctx context.Context) error
}

// EventWaiter is an optional extension implemented by *commons.Service enabling
// zero-polling blocking waits on durable PoolEvent outbox entries.
type EventWaiter interface {
	WaitForEvent(ctx context.Context, poolID string, sinceSeq uint64) (contract.WatchBatch, error)
}

// Config configures a strict-enforcement unified admission Coordinator composing
// real Package F (commons), Package G (supervisor), and Package E (elastic).
type Config struct {
	// DBPath is the durable SQLite WAL path owned exclusively by commons.Service.
	DBPath string

	// SocketPath optionally binds a private 0600 local Unix-domain socket
	// (SO_PEERCRED / LOCAL_PEERCRED) for multi-runner topologies.
	SocketPath string

	// PeerAuthorizer optionally overrides SameUIDPeerAuthorizer on SocketPath.
	PeerAuthorizer commons.PeerAuthorizer

	// PoolID and PoolIncarnation identify the operator-managed resource pool.
	PoolID                   string
	PoolIncarnation          string
	AllowExistingIncarnation bool
	PolicyRevision           string

	// OperatorCaps and ParentLimits define the immutable effective resource
	// envelope via contract.DerivePoolEnvelope.
	OperatorCaps contract.ResourceVector
	ParentLimits contract.ResourceVector

	// EnforcementMode, HostOS, and AllowPGIDFallback are validated fail-closed
	// via Fari contract.CheckEnforcementAllowed.
	EnforcementMode   contract.EnforcementMode
	HostOS            string
	AllowPGIDFallback bool

	// Clock supplies UTC wall time, BootID, and suspend-inclusive BootElapsed.
	// Required (strict enforcement: never silently falls back to mismatched clocks).
	Clock contract.Clock

	// Backend implements OS-level confinement, execution, draining, and scope
	// enumeration beneath supervisor.Supervisor. Required (fail-closed if nil).
	Backend supervisor.Backend

	// Profiles optionally registers fixed operator-reviewed execution profiles.
	Profiles map[string]contract.ResourceProfile

	// ContentionPolicy configures wait aging and expansion scoring. Defaults to
	// contract.DefaultContentionPolicy().
	ContentionPolicy *contract.ContentionPolicy

	// Arbitrator optionally overrides the default real Package E
	// *elastic.Arbitrator passed into commons.Service.
	Arbitrator contract.WorkforceArbitrator

	// StarvationThreshold optionally configures the default Package E arbitrator.
	StarvationThreshold time.Duration

	// Cache backs CoalescedBrokerAdapter's zero-reservation cache hit path.
	// Defaults to supervisor.NewMemoryBuildCache().
	Cache supervisor.BuildCache

	// EvidenceSink optionally records TerminalReceipts and PhaseLatencySamples
	// into Package H without granting capacity or affecting admission authority.
	EvidenceSink contract.EvidenceSink

	// TurnObserver optionally receives normalized non-turn contract.TurnEvents
	// emitted by EventBridge on capacity release, demand change, and cancellation
	// so blocked/parked swarms re-evaluate without spending model turns.
	TurnObserver contract.TurnObserver

	// EventRuntime tags normalized TurnEvents emitted by EventBridge. Defaults
	// to contract.RuntimeLeaseWorker.
	EventRuntime contract.RuntimeKind

	// LegacyGate optionally coordinates Revision 5 §8.4 cutover preflight and
	// deliberate single-gate rollback.
	LegacyGate LegacyGateController

	// StartWindow, DrainTimeout, RollbackDrainTimeout, and WatchdogPollInterval
	// bound lifecycle and recovery timers.
	StartWindow          time.Duration
	DrainTimeout         time.Duration
	RollbackDrainTimeout time.Duration
	WatchdogPollInterval time.Duration

	// CostModel, OwnerBudgets, TotalBudget, and StorageLimits pass through to
	// commons.Service.
	CostModel     fabrica.CostModel
	OwnerBudgets  map[string]int64
	TotalBudget   int64
	StorageLimits commons.StorageLimits

	// FaultHooks, OnBeforeAuthorizeStart, and PreExecHook provide deterministic
	// visibility-boundary fault injection seams for testing (nil in production).
	FaultHooks             *commons.FaultHooks
	OnBeforeAuthorizeStart func(ctx context.Context, scope contract.PreparedScope) error
	PreExecHook            func(ctx context.Context, scope contract.PreparedScope) error
}

// CutoverReport summarizes one Revision 5 §8.4 atomic cutover sequence.
type CutoverReport struct {
	PoolID          string                  `json:"pool_id"`
	PoolIncarnation string                  `json:"pool_incarnation"`
	OwnerEpoch      uint64                  `json:"owner_epoch"`
	Phase           GatePhase               `json:"phase"`
	LegacyPaused    bool                    `json:"legacy_paused"`
	LegacyDrained   bool                    `json:"legacy_drained"`
	SocketPath      string                  `json:"socket_path,omitempty"`
	Reconcile       commons.ReconcileReport `json:"reconcile"`
}

// RecoveryReport summarizes unified F+G crash recovery and epoch alignment.
type RecoveryReport struct {
	PoolID            string                  `json:"pool_id"`
	PoolIncarnation   string                  `json:"pool_incarnation"`
	OwnerEpoch        uint64                  `json:"owner_epoch"`
	GateEpoch         uint64                  `json:"gate_epoch"`
	Phase             GatePhase               `json:"phase"`
	Reconcile         commons.ReconcileReport `json:"reconcile"`
	ClearedQuarantine int                     `json:"cleared_quarantine"`
}

// RollbackReport summarizes one Revision 5 §8.4 deliberate pool rollback.
type RollbackReport struct {
	PoolID            string                  `json:"pool_id"`
	PoolIncarnation   string                  `json:"pool_incarnation"`
	SealedOwnerEpoch  uint64                  `json:"sealed_owner_epoch"`
	Phase             GatePhase               `json:"phase"`
	CancelledQueued   int                     `json:"cancelled_queued"`
	DrainedActive     int                     `json:"drained_active"`
	RemainingHolds    int                     `json:"remaining_holds"`
	RemainingQueued   int                     `json:"remaining_queued"`
	RemainingScopes   int                     `json:"remaining_scopes"`
	Reconcile         commons.ReconcileReport `json:"reconcile"`
	LegacyRestored    bool                    `json:"legacy_restored"`
	CleanupProven     bool                    `json:"cleanup_proven"`
}

// LeaseWorkerRunRequest describes one task-leased managed worker invocation
// replacing legacy fabricaadmit.Reserve + executeLeaseWorkerWithGrant + Release.
type LeaseWorkerRunRequest struct {
	Authority           contract.CallerAuthority
	InvocationID        string
	Attempt             uint64
	Profile             contract.ResourceProfile
	Spec                leaseworker.Spec
	Workspace           string
	RecipeDigest        string
	InputSnapshotDigest string
	PermittedScope      string
	PriorityBand        contract.PriorityBand
	DependencyUnlocking bool
	StartWindow         time.Duration
	// WorkloadOverride is optional for isolated TestDoubleBackend fixtures that
	// want a CustomRun callback while STILL enforcing full leaseworker.Spec
	// non-widening validation against ComputeGrant.
	WorkloadOverride *supervisor.WorkloadPayload
}

// LeaseWorkerRunResult captures the full grant, scope, launch, drain proof,
// settlement receipt, and phase latency measurements for one attempt.
type LeaseWorkerRunResult struct {
	Grant            contract.ComputeGrant
	Scope            contract.PreparedScope
	Authorization    *contract.StartAuthorization
	Launch           contract.LaunchResult
	Output           string
	ScopeEvidence    *contract.ScopeEmptyEvidence
	TerminalReceipt  *contract.TerminalReceipt
	PendingClose     *contract.CloseHoldRequest
	SubmitLatency    time.Duration
	QueueWaitLatency time.Duration
	LaunchLatency    time.Duration
	DrainLatency     time.Duration
}

// ZeroDepRunFn is a pure-stdlib-signature closure safe to wire directly into
// internal/buildbroker.Config without importing any internal/turnloop/* package
// (preserving buildbroker's TestZeroInternalDeps invariant).
type ZeroDepRunFn func(
	ctx context.Context,
	cacheKey string,
	workDir string,
	argv []string,
	writeDirs []string,
	timeout time.Duration,
	inputSnapshotDigest string,
	profileID string,
) (fromCache bool, coalesced bool, receiptRef string, output string, exitCode int, disposition string, err error)

// ZeroDepBrokerHooks bundles pure-stdlib closures for BuildBroker launch,
// cancellation, lease/run revocation, capacity inspection, and shutdown so
// shared wiring can attach BuildBroker to Fabrica Commons with zero internal
// imports inside internal/buildbroker.
type ZeroDepBrokerHooks struct {
	// Run authenticates caller authority, serves 0-reservation cache hits,
	// single-flight coalesces same-runner misses, awaits a ComputeGrant via
	// PoolOwner, and executes strictly inside Supervisor.RunManaged.
	Run ZeroDepRunFn

	// Cancel idempotently cancels a broker invocation by invocationID+attempt
	// on both the launch gate and PoolOwner.
	Cancel func(ctx context.Context, invocationID string, attempt uint64, reason string) (gateSealed bool, wasStarted bool, err error)

	// RevokeLease immediately stops, seals, and drains any active BuildBroker
	// flight sponsored by leaseID (waking followers with ErrSponsorRevoked).
	RevokeLease func(leaseID string) int

	// RevokeLocalRun immediately stops, seals, and drains any active BuildBroker
	// flight sponsored by localRunID.
	RevokeLocalRun func(localRunID string) int

	// ReadCapacity returns live free CPU millicores, free memory MiB, and
	// cordon status for pure-stdlib HostCapacityProvider integration.
	ReadCapacity func(ctx context.Context) (cpuFreeMilli int64, memFreeMiB int64, cordoned bool, err error)

	// Close releases client resources cleanly.
	Close func(ctx context.Context) error
}

// BlockedReevalEvent is delivered to registered listeners whenever a pool event
// (capacity release, demand contraction/update, cancellation, or reconciliation)
// warrants re-evaluating blocked/parked swarms without spending model turns.
type BlockedReevalEvent struct {
	PoolEvent contract.PoolEvent
	TurnEvent contract.TurnEvent
	Status    contract.PoolStatusSnapshot
}

// BlockedReevalHandler receives non-polling blocked re-evaluation signals.
type BlockedReevalHandler func(ctx context.Context, ev BlockedReevalEvent) error

// RunnerClientConfig configures an independent runner client talking to a
// single-owner Coordinator over its private local Unix-domain socket.
type RunnerClientConfig struct {
	SocketPath string
	RunnerID   string
	Supervisor *supervisor.Supervisor
	Clock      contract.Clock
	Cache      supervisor.BuildCache
	Profiles   map[string]contract.ResourceProfile
	Evidence   contract.EvidenceSink
}
