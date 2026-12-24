// Package commons implements Catena Revision 5 Package F: the single-owner
// local Fabrica Commons resource pool service.
//
// A single operator-designated Service owns each local pool's exclusive
// lifetime lock, SQLite WAL state root, staged pinned Fabrica scheduler
// snapshot, fenced admission union, crash reconciliation, bounded storage with
// drained incarnation rotation, and optional private Unix-domain socket RPC
// endpoint for multiple independent local runners and the trusted supervisor.
package commons

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	// DefaultPolicyRevision is persisted when Config.PolicyRevision is omitted.
	DefaultPolicyRevision = "v1"

	// DefaultStartWindow bounds how long a held grant remains eligible for
	// one-time start consumption before expiring.
	DefaultStartWindow = 60 * time.Second

	// DefaultMaxQueueDepth caps pending queued execution requests per pool.
	DefaultMaxQueueDepth = 4096

	// DefaultMaxFabricaSnapshotBytes sets the default high-water mark on the
	// serialized Fabrica state snapshot; admissions pause before hitting
	// unbounded snapshot growth while closes remain allowed.
	DefaultMaxFabricaSnapshotBytes = 16 << 20

	// DefaultMaxFabricaReservations caps cumulative reservations retained in a
	// single incarnation before requiring drained rotation.
	DefaultMaxFabricaReservations = 10000

	// DefaultMaxOutboxEvents caps retained pool_events rows in SQLite. Watch
	// cursors older than the retained window receive a GapSnapshot.
	DefaultMaxOutboxEvents = 4096

	// DefaultDedupeRetentionWindow controls how long terminal execution keys
	// and receipts remain retained for idempotent replay across rotation.
	DefaultDedupeRetentionWindow = 24 * time.Hour

	poolTagDomain   = "nectere/pool-tag/v1\x00"
	scopeNameDomain = "nectere/scope/v1\x00"
	leaseUnitPrefix = "nectere-lease-"
	leaseUnitSuffix = ".service"
)

// Sentinel errors specific to the local pool owner service. Where a contract
// sentinel also applies (such as ErrOwnerUnavailable or ErrStaleAuthority),
// methods wrap both so callers may match either sentinel with errors.Is.
var (
	ErrOwnerLocked         = errors.New("commons: pool owner lock already held")
	ErrHardlinkRejected    = errors.New("commons: multiply linked pool database rejected")
	ErrPathMismatch        = errors.New("commons: pool database opened via mismatched canonical path")
	ErrOwnerClosed         = errors.New("commons: pool owner service is closed")
	ErrInvalidConfig       = errors.New("commons: invalid pool owner configuration")
	ErrPoolMismatch        = errors.New("commons: pool_id does not match persisted pool")
	ErrIncarnationMismatch = errors.New("commons: pool_incarnation does not match active incarnation")
	ErrProfileMismatch     = errors.New("commons: execution request does not match registered profile")
	ErrStorageFailure      = errors.New("commons: durable storage failure")
	ErrStorageHighWater    = errors.New("commons: storage high-water mark reached; new admissions paused pending rotation")
	ErrTerminalReplay      = errors.New("commons: terminal reservation replay cannot authorize execution")
	ErrNotDrained          = errors.New("commons: pool is not fully drained for incarnation rotation")
	ErrReconcileRequired      = errors.New("commons: startup reconciliation required before admitting new work")
	ErrPeerUnauthorized       = errors.New("commons: local peer credentials rejected")
	ErrDeviceMappingAmbiguous = errors.New("commons: accelerator physical device mapping missing or ambiguous")
	ErrDeviceMappingMismatch  = errors.New("commons: accelerator physical device mapping conflicts with persisted pool state")
	ErrFabricaBindingMismatch = errors.New("commons: fabrica reservation does not match lease binding")
)

// StorageLimits configures bounded storage, outbox retention, high-water
// admission cutoffs, and post-rotation idempotency retention.
type StorageLimits struct {
	MaxQueueDepth           int
	MaxFabricaSnapshotBytes int
	MaxFabricaReservations  int
	MaxOutboxEvents         int
	DedupeRetentionWindow   time.Duration
}

func (l StorageLimits) withDefaults() StorageLimits {
	out := l
	if out.MaxQueueDepth <= 0 {
		out.MaxQueueDepth = DefaultMaxQueueDepth
	}
	if out.MaxFabricaSnapshotBytes <= 0 {
		out.MaxFabricaSnapshotBytes = DefaultMaxFabricaSnapshotBytes
	}
	if out.MaxFabricaReservations <= 0 {
		out.MaxFabricaReservations = DefaultMaxFabricaReservations
	}
	if out.MaxOutboxEvents <= 0 {
		out.MaxOutboxEvents = DefaultMaxOutboxEvents
	}
	if out.DedupeRetentionWindow <= 0 {
		out.DedupeRetentionWindow = DefaultDedupeRetentionWindow
	}
	return out
}

// ScopeNamer computes a deterministic, unique execution scope name for one
// admitted grant attempt.
type ScopeNamer func(poolID, incarnation string, ownerEpoch uint64, canonKey, reservationID string, fenceToken uint64) string

// PoolTag computes the deterministic 8-lowercase-hex pool tag shared between
// Package F (commons) and Package G (supervisor) so OS scope enumeration can
// match scopes to poolID across restarts.
func PoolTag(poolID string) string {
	sum := sha256.Sum256([]byte(poolTagDomain + poolID))
	return hex.EncodeToString(sum[:4])
}

// ScopeNameForAttempt builds the canonical deterministic scope name
// "nectere-lease-<poolTag8><attempt24>.service" matching leaseworker.ValidateUnit
// and aligned with Package G's EnumerateScopes tag matching.
func ScopeNameForAttempt(poolID, _ string, ownerEpoch uint64, canonKey, reservationID string, fenceToken uint64) string {
	tag := PoolTag(poolID)
	payload := scopeNameDomain +
		poolID + "\x00" +
		canonKey + "\x00" +
		strconv.FormatUint(ownerEpoch, 10) + "\x00" +
		reservationID + "\x00" +
		strconv.FormatUint(fenceToken, 10)
	sum := sha256.Sum256([]byte(payload))
	return leaseUnitPrefix + tag + hex.EncodeToString(sum[:12]) + leaseUnitSuffix
}

// FaultHooks exposes deterministic fault-injection seams around the durable
// commit visibility boundary for testing interruption on both sides of commit.
// Leave nil in production.
type FaultHooks struct {
	// BeforeCommit runs inside the SQLite transaction immediately before
	// tx.Commit(). Returning a non-nil error aborts and rolls back the commit.
	BeforeCommit func(op string) error

	// AfterCommitBeforePublish runs immediately AFTER tx.Commit() succeeds and
	// BEFORE the in-memory scheduler or caller reply is published. Returning an
	// error simulates a crash or lost reply after durable commit.
	AfterCommitBeforePublish func(op string) error
}

// Config configures one local single-owner Fabrica Commons pool service.
type Config struct {
	// DBPath is the durable SQLite database file path (outside workspaces).
	DBPath string

	// PoolID is the immutable local pool identifier.
	PoolID string

	// PoolIncarnation is the initial incarnation ID when creating a new pool.
	// On reopen, if non-empty and AllowExistingIncarnation is false, it must
	// match the persisted active incarnation.
	PoolIncarnation          string
	AllowExistingIncarnation bool

	// PolicyRevision tags the operator policy revision bound to this pool.
	PolicyRevision string

	// OperatorCaps and ParentLimits define the non-overlapping resource
	// envelope via contract.DerivePoolEnvelope.
	OperatorCaps contract.ResourceVector
	ParentLimits contract.ResourceVector

	// AcceleratorDeviceMap optionally provides an explicit operator-supplied
	// mapping from each concrete accelerator model in the effective envelope to
	// host-global physical GPU ordinals (indexed by Fabrica's 0-based
	// model-local DeviceID). Ordinals must be non-negative, match each model's
	// effective count, cover every effective accelerator model when non-empty,
	// and be globally unique across all models. Commons NEVER fabricates
	// physical ordinals from model-local IDs: without AcceleratorDeviceMap,
	// Grant.VisibleDevices stays nil under EnforcementTestDouble and fails
	// closed on strict enforcement modes.
	AcceleratorDeviceMap map[string][]int64

	// EnforcementMode, HostOS, and AllowPGIDFallback are validated via Fari
	// contract.CheckEnforcementAllowed.
	EnforcementMode   contract.EnforcementMode
	HostOS            string
	AllowPGIDFallback bool

	// Clock supplies UTC wall time and suspend-inclusive boot elapsed time.
	// Defaults to SystemClock.
	Clock contract.Clock

	// Profiles optionally restricts admissions to operator-reviewed fixed
	// profiles keyed by ProfileID.
	Profiles map[string]contract.ResourceProfile

	// ContentionPolicy configures wait aging and expansion scoring. Defaults to
	// contract.DefaultContentionPolicy().
	ContentionPolicy *contract.ContentionPolicy

	// Arbitrator optionally delegates eligible request ranking to Package E.
	// When nil, Service uses its built-in deterministic Revision 5 §5 ranker.
	Arbitrator contract.WorkforceArbitrator

	// Supervisor optionally runs startup crash reconciliation during Open.
	Supervisor contract.LaunchSupervisor

	// AutoAdmit controls whether Submit, PublishDemand, CloseHold, Cancel, and
	// Reconcile immediately attempt to admit fitting queued work. Defaults to true.
	AutoAdmit *bool

	// StartWindow bounds grant start_by relative to grant creation time
	// (further tightened by request LatestStartUTC, HardStopUTC, BootDeadline).
	StartWindow time.Duration

	// ScopeNamer overrides the default ScopeNameForAttempt generator.
	ScopeNamer ScopeNamer

	// CostModel, OwnerBudgets, and TotalBudget configure optional Fabrica
	// pricing/budgets. Defaults to zero-priced local profiles per Revision 5 §6.
	CostModel    fabrica.CostModel
	OwnerBudgets map[string]int64
	TotalBudget  int64

	// StorageLimits sets queue, snapshot, outbox, and dedupe bounds.
	StorageLimits StorageLimits

	// FaultHooks injects commit-boundary faults for automated verification.
	FaultHooks *FaultHooks
}

// StorageStats reports bounded storage utilization, commit latency, and
// incarnation rotation readiness.
type StorageStats struct {
	PoolID                  string        `json:"pool_id"`
	PoolIncarnation         string        `json:"pool_incarnation"`
	OwnerEpoch              uint64        `json:"owner_epoch"`
	FabricaSnapshotBytes    int           `json:"fabrica_snapshot_bytes"`
	MaxFabricaSnapshotBytes int           `json:"max_fabrica_snapshot_bytes"`
	FabricaReservations     int           `json:"fabrica_reservations"`
	MaxFabricaReservations  int           `json:"max_fabrica_reservations"`
	QueuedExecutions        int           `json:"queued_executions"`
	ActiveExecutions        int           `json:"active_executions"`
	RetainedOutboxEvents    int           `json:"retained_outbox_events"`
	ArchiveCount            int           `json:"archive_count"`
	HighWaterReached        bool          `json:"high_water_reached"`
	LastCommitLatency       time.Duration `json:"last_commit_latency_ns"`
}

// ReconcileReport summarizes one startup or on-demand crash reconciliation pass.
type ReconcileReport struct {
	PoolID               string              `json:"pool_id"`
	PoolIncarnation      string              `json:"pool_incarnation"`
	OwnerEpoch           uint64              `json:"owner_epoch"`
	BootID               string              `json:"boot_id"`
	RebootDetected       bool                `json:"reboot_detected"`
	SealedNoStart        []string            `json:"sealed_no_start,omitempty"`
	DrainedAndClosed     []string            `json:"drained_and_closed,omitempty"`
	Quarantined          []string            `json:"quarantined,omitempty"`
	UnknownScopes        []string            `json:"unknown_scopes,omitempty"`
	AccountingMismatches []string            `json:"accounting_mismatches,omitempty"`
	PoolCordoned         bool                `json:"pool_cordoned"`
	CordonReason         contract.ReasonCode `json:"cordon_reason,omitempty"`
}

// RotationResult summarizes an incarnation rotation performed at a drained boundary.
type RotationResult struct {
	PoolID               string    `json:"pool_id"`
	OldIncarnation       string    `json:"old_incarnation"`
	NewIncarnation       string    `json:"new_incarnation"`
	NewOwnerEpoch        uint64    `json:"new_owner_epoch"`
	ArchivedStateSHA256  string    `json:"archived_state_sha256"`
	ArchivedReservations int       `json:"archived_reservations"`
	ArchivedTotalSpent   int64     `json:"archived_total_spent"`
	RetainedDedupeKeys   int       `json:"retained_dedupe_keys"`
	PrunedDedupeKeys     int       `json:"pruned_dedupe_keys"`
	RotatedAtUTC         time.Time `json:"rotated_at_utc"`
}

// ChargeRecord exposes one immutable single-charge accounting entry.
type ChargeRecord struct {
	CanonKey        string    `json:"canon_key"`
	PoolIncarnation string    `json:"pool_incarnation"`
	ReservationID   string    `json:"reservation_id"`
	RootSwarmID     string    `json:"root_swarm_id"`
	SingleFlightKey string    `json:"single_flight_key,omitempty"`
	Cost            int64     `json:"cost"`
	Refund          int64     `json:"refund"`
	FinalCost       int64     `json:"final_cost"`
	ChargeCount     int       `json:"charge_count"`
	ChargedAtUTC    time.Time `json:"charged_at_utc"`
}

// ExecutionRecord is a read-only projection of one persisted execution attempt.
type ExecutionRecord struct {
	CanonKey         string                    `json:"canon_key"`
	TicketID         string                    `json:"ticket_id"`
	PoolIncarnation  string                    `json:"pool_incarnation"`
	Key              contract.ExecutionKey     `json:"key"`
	RequestDigest    string                    `json:"request_digest"`
	State            contract.ExecutionState   `json:"state"`
	EnqueuedSeq      uint64                    `json:"enqueued_seq"`
	OwnerEpoch       uint64                    `json:"owner_epoch"`
	ReservationID    string                    `json:"reservation_id,omitempty"`
	FenceToken       uint64                    `json:"fence_token,omitempty"`
	ScopeName        string                    `json:"scope_name,omitempty"`
	GateSealed       bool                      `json:"gate_sealed"`
	StartConsumed    bool                      `json:"start_consumed"`
	SponsorCanonKey  string                    `json:"sponsor_canon_key,omitempty"`
	WaitReason             contract.ReasonCode       `json:"wait_reason,omitempty"`
	Grant                  *contract.ComputeGrant    `json:"grant,omitempty"`
	AcceleratorAssignments []AcceleratorAssignment   `json:"accelerator_assignments,omitempty"`
	TerminalReceipt        *contract.TerminalReceipt `json:"terminal_receipt,omitempty"`
	QueuedAtUTC      time.Time                 `json:"queued_at_utc"`
	QueuedAtBoot     time.Duration             `json:"queued_at_boot_ns"`
	HeldAtUTC        *time.Time                `json:"held_at_utc,omitempty"`
	StartingAtUTC    *time.Time                `json:"starting_at_utc,omitempty"`
	StartedAtUTC     *time.Time                `json:"started_at_utc,omitempty"`
	DrainingAtUTC    *time.Time                `json:"draining_at_utc,omitempty"`
	ClosedAtUTC      *time.Time                `json:"closed_at_utc,omitempty"`
	ClosedAtBoot     *time.Duration            `json:"closed_at_boot_ns,omitempty"`
}

// ComputeStoreConfig configures a compute.Store view backed by a single-owner
// Service scheduler and SQLite WAL database.
type ComputeStoreConfig struct {
	// Key is the Ed25519 private key used to sign compute.Decision snapshots
	// and tamper-evident ledger seals (must remain stable across reopens).
	Key ed25519.PrivateKey

	// Isolation declares the advertised compute isolation mode
	// (compute.Cooperative or compute.Isolated). Defaults to compute.Isolated
	// when Service enforces Linux cgroupv2/systemd scopes, else compute.Cooperative.
	Isolation string

	// Now optionally overrides wall-clock time for ComputeStore expiry and
	// quote timestamps. Defaults to Service's configured clock.
	Now func() time.Time
}

// ValidateAcceleratorDeviceMap validates an explicit operator-supplied mapping
// from concrete accelerator model -> host physical GPU ordinals against env.
// An empty map returns (nil, nil); invalid, partial, out-of-range, negative,
// or aliased mappings fail closed with ErrInvalidConfig + ErrDeviceMappingAmbiguous.
func ValidateAcceleratorDeviceMap(env contract.PoolEnvelope, raw map[string][]int64) (map[string][]int64, error) {
	return normalizeAndValidateDeviceMap(env, raw)
}

func validateIncarnationID(id string) error {
	if strings.TrimSpace(id) == "" || id != strings.TrimSpace(id) || strings.IndexByte(id, 0) >= 0 {
		return fmt.Errorf("%w: invalid pool_incarnation %q", ErrInvalidConfig, id)
	}
	return nil
}
