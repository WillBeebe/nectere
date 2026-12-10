package swarm

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/adapter"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// Canonical capability-fenced external effect destination namespaces.
	EffectNamespaceBlackboard      = "blackboard"
	EffectNamespaceAccordActuation = "accord_actuation"
	EffectNamespaceComlinkDispatch = "comlink_dispatch"
	EffectNamespaceWebhook         = "webhook"
	EffectNamespaceCI              = "ci"

	// Canonical nex_external_effect MCP actions.
	EffectActionIntend    = "intend"
	EffectActionApply     = "apply"
	EffectActionStatus    = "status"
	EffectActionList      = "list"
	EffectActionReconcile = "reconcile"

	effectManifestVersion = 1
	effectReceiptVersion  = 1
)

var (
	// ErrUnregisteredEffectNamespace is returned fail-closed whenever an external
	// effect targets a destination namespace not registered in the Manager registry.
	ErrUnregisteredEffectNamespace = errors.New("effect outbox: unregistered destination namespace")

	// ErrExternalEffectUnauthorized is returned fail-closed when a caller (such as a
	// read-only verifier or an unscoped worker) lacks authority for nex_external_effect.
	ErrExternalEffectUnauthorized = errors.New("effect outbox: caller unauthorized for external effects")

	// ErrEffectQuarantined is returned fail-closed when attempting to intend or apply
	// an effect previously quarantined due to ambiguous, fenced, or corrupt state.
	ErrEffectQuarantined = errors.New("effect outbox: effect is quarantined and requires operator intervention")
)

var effectTmpSeq atomic.Uint64

// ExternalEffectRecord is the durable, crash-safe audit and lifecycle record for
// one external effect backed by github.com/WillBeebe/nexum/v3/adapter.
type ExternalEffectRecord struct {
	EffectID           string          `json:"effect_id"`
	SwarmID            string          `json:"swarm_id"`
	Namespace          string          `json:"namespace"`
	Action             string          `json:"action,omitempty"`
	AgreementID        string          `json:"agreement_id"`
	AccordGateID       string          `json:"accord_gate_id,omitempty"`
	AccordID           string          `json:"accord_id,omitempty"`
	AccordHead         string          `json:"accord_head,omitempty"`
	WinningOptionID    string          `json:"winning_option_id,omitempty"`
	WinningCommitment  string          `json:"winning_commitment,omitempty"`
	TaskName           string          `json:"task_name,omitempty"`
	IdempotencyKey     string          `json:"idempotency_key,omitempty"`
	EffectType         string          `json:"effect_type,omitempty"`
	Target             string          `json:"target,omitempty"`
	Payload            json.RawMessage `json:"payload,omitempty"`
	PayloadSHA256      string          `json:"payload_sha256,omitempty"`
	Evidence           string          `json:"evidence,omitempty"`
	Digest             string          `json:"digest"`
	Phase              string          `json:"phase"` // intended | dispatching | confirmed | unknown | quarantined
	AdapterPhase       string          `json:"adapter_phase,omitempty"`
	PhaseHistory       []string        `json:"phase_history,omitempty"`
	Attempts           int             `json:"attempts"`
	Confirmed          bool            `json:"confirmed"`
	ConfirmEvidence    string          `json:"confirm_evidence,omitempty"`
	Reconcile          bool            `json:"reconcile"`
	QuarantineReason   string          `json:"quarantine_reason,omitempty"`
	QuarantineNotified bool            `json:"quarantine_notified,omitempty"`
	FenceGeneration    uint64          `json:"fence_generation,omitempty"`
	FenceOwner         string          `json:"fence_owner,omitempty"`
	OutboxOperationID  string          `json:"outbox_operation_id,omitempty"`
	ReceiptHash        string          `json:"receipt_hash,omitempty"`
	RequestedBy        string          `json:"requested_by,omitempty"`
	DryRun             bool            `json:"dry_run,omitempty"`
	CreatedAt          time.Time       `json:"created_at"`
	UpdatedAt          time.Time       `json:"updated_at"`
	ReconciledAt       *time.Time      `json:"reconciled_at,omitempty"`
}

func cloneExternalEffectRecord(r ExternalEffectRecord) ExternalEffectRecord {
	cp := r
	cp.Payload = slices.Clone(r.Payload)
	cp.PhaseHistory = slices.Clone(r.PhaseHistory)
	if r.ReconciledAt != nil {
		t := *r.ReconciledAt
		cp.ReconciledAt = &t
	}
	return cp
}

func appendPhaseHistory(rec *ExternalEffectRecord, phase string) {
	if rec == nil || phase == "" {
		return
	}
	if n := len(rec.PhaseHistory); n > 0 && rec.PhaseHistory[n-1] == phase {
		return
	}
	rec.PhaseHistory = append(rec.PhaseHistory, phase)
}

// EnqueueExternalEffectRequest records an effect intent in the crash-safe AEAD
// EffectAdapter vault (and optionally queues a signed OutboundItem in adapter.Outbox).
type EnqueueExternalEffectRequest struct {
	SwarmID           string                `json:"swarm_id"`
	CallerConvID      string                `json:"caller_conv_id,omitempty"`
	EffectID          string                `json:"effect_id,omitempty"`
	Namespace         string                `json:"namespace"`
	Action            string                `json:"action,omitempty"`
	AgreementID       string                `json:"agreement_id,omitempty"`
	AccordGateID      string                `json:"accord_gate_id,omitempty"`
	AccordID          string                `json:"accord_id,omitempty"`
	AccordHead        string                `json:"accord_head,omitempty"`
	WinningOptionID   string                `json:"winning_option_id,omitempty"`
	WinningCommitment string                `json:"winning_commitment,omitempty"`
	TaskName          string                `json:"task_name,omitempty"`
	IdempotencyKey    string                `json:"idempotency_key,omitempty"`
	EffectType        string                `json:"effect_type,omitempty"`
	Target            string                `json:"target,omitempty"`
	Payload           json.RawMessage       `json:"payload,omitempty"`
	Evidence          string                `json:"evidence,omitempty"`
	DryRun            bool                  `json:"dry_run,omitempty"`
	OutboxItem        *adapter.OutboundItem `json:"-"`
}

// ApplyExternalEffectRequest dispatches a previously intended effect through its
// registered capability-fenced EffectDestination under an active DurableCoordinator Fence.
type ApplyExternalEffectRequest struct {
	SwarmID      string         `json:"swarm_id"`
	CallerConvID string         `json:"caller_conv_id,omitempty"`
	EffectID     string         `json:"effect_id"`
	Namespace    string         `json:"namespace,omitempty"`
	Fence        *adapter.Fence `json:"-"`
}

// ExternalEffectReceiptRequest records a verified receipt for an external effect
// and (when OutboxResponse/OutboxSignature are provided) verifies and persists it
// into adapter.Outbox via RecordVerified.
type ExternalEffectReceiptRequest struct {
	SwarmID           string                         `json:"swarm_id"`
	CallerConvID      string                         `json:"caller_conv_id,omitempty"`
	EffectID          string                         `json:"effect_id"`
	ConfirmEvidence   string                         `json:"confirm_evidence"`
	ReceiptHash       string                         `json:"receipt_hash,omitempty"`
	OutboxOperationID string                         `json:"outbox_operation_id,omitempty"`
	OutboxResponse    *adapter.AuthenticatedResponse `json:"-"`
	OutboxAuthority   nex.Public                     `json:"-"`
	OutboxSignature   []byte                         `json:"-"`
}

// ReconcileEffectsReport summarizes crash/restart reconciliation over pending effects.
type ReconcileEffectsReport struct {
	SwarmID         string                 `json:"swarm_id"`
	FenceGeneration uint64                 `json:"fence_generation"`
	FenceOwner      string                 `json:"fence_owner"`
	Checked         int                    `json:"checked"`
	Confirmed       int                    `json:"confirmed"`
	Replayed        int                    `json:"replayed"`
	Quarantined     int                    `json:"quarantined"`
	Deferred        int                    `json:"deferred,omitempty"`
	Records         []ExternalEffectRecord `json:"records,omitempty"`
}

// AccordBindingActuationRequest describes a decided Accord whose WinningBinding
// side effect must execute idempotently under DurableCoordinator fencing.
type AccordBindingActuationRequest struct {
	SwarmID           string             `json:"swarm_id"`
	GateID            string             `json:"gate_id"`
	AccordID          string             `json:"accord_id"`
	Head              string             `json:"head"`
	WinningOptionID   string             `json:"winning_option_id"`
	WinningCommitment string             `json:"winning_commitment"`
	Binding           *nex.OptionBinding `json:"binding,omitempty"`
	Payload           json.RawMessage    `json:"payload,omitempty"`
}

// AccordBindingActuation is passed to an AccordActuationHandler inside the
// fenced EffectAdapter.Apply boundary.
type AccordBindingActuation struct {
	EffectID          string             `json:"effect_id"`
	SwarmID           string             `json:"swarm_id"`
	GateID            string             `json:"gate_id"`
	AccordID          string             `json:"accord_id"`
	Head              string             `json:"head"`
	WinningOptionID   string             `json:"winning_option_id"`
	WinningCommitment string             `json:"winning_commitment"`
	Binding           *nex.OptionBinding `json:"binding,omitempty"`
	Digest            string             `json:"digest"`
	FenceGeneration   uint64             `json:"fence_generation"`
}

// AccordActuationHandler executes domain side effects for a decided Accord's
// WinningBinding inside the fenced EffectAdapter.Apply execution boundary.
type AccordActuationHandler func(ctx context.Context, act AccordBindingActuation) error

// ComlinkEffectHandler allows an external Comlink bridge or test harness to
// execute and query durable fenced comlink_dispatch effects.
type ComlinkEffectHandler interface {
	ExecuteComlinkEffect(ctx context.Context, swarmID string, payload json.RawMessage, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error)
	QueryComlinkEffect(ctx context.Context, swarmID string, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error)
}

// FuncEffectDestination is a pluggable adapter.EffectDestination (and adapter.EpochSealer)
// suitable for registering webhook, ci, or custom namespaces on Manager.
type FuncEffectDestination struct {
	Space      string
	Idempotent bool
	ExecFn     func(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error)
	QueryFn    func(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error)
	SealFn     func(ctx context.Context, scope string, generation uint64) error

	lastSealed atomic.Uint64
}

var (
	_ adapter.EffectDestination = (*FuncEffectDestination)(nil)
	_ adapter.EpochSealer       = (*FuncEffectDestination)(nil)
)

func (d *FuncEffectDestination) Namespace() string {
	if d == nil {
		return ""
	}
	return normalizeEffectNamespace(d.Space)
}

func (d *FuncEffectDestination) DurableIdempotent() bool {
	return d != nil && d.Idempotent
}

func (d *FuncEffectDestination) SealedGeneration() uint64 {
	if d == nil {
		return 0
	}
	return d.lastSealed.Load()
}

func (d *FuncEffectDestination) SealFenceEpoch(ctx context.Context, scope string, generation uint64) error {
	if d == nil {
		return nil
	}
	if d.SealFn != nil {
		if err := d.SealFn(ctx, scope, generation); err != nil {
			return err
		}
	}
	for {
		cur := d.lastSealed.Load()
		if generation <= cur {
			return nil
		}
		if d.lastSealed.CompareAndSwap(cur, generation) {
			return nil
		}
	}
}

func (d *FuncEffectDestination) Execute(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	if d == nil {
		return adapter.OutcomeUnknown, adapter.ErrItem
	}
	if sealed := d.lastSealed.Load(); sealed > 0 && fence.Generation <= sealed {
		return adapter.OutcomeUnknown, adapter.ErrFenced
	}
	if d.ExecFn == nil {
		return adapter.OutcomeNotDispatched, errors.New("effect destination missing execute handler")
	}
	return d.ExecFn(intent, ref, fence)
}

func (d *FuncEffectDestination) Query(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	if d == nil {
		return adapter.OutcomeUnknown, adapter.ErrItem
	}
	if sealed := d.lastSealed.Load(); sealed > 0 && fence.Generation <= sealed {
		return adapter.OutcomeUnknown, adapter.ErrFenced
	}
	if d.QueryFn == nil {
		return adapter.OutcomeUnknown, nil
	}
	return d.QueryFn(ref, fence)
}

// effectManagerState holds Manager-wide NX-2 outbox registries and cached
// per-swarm SwarmEffectOutbox handles under a leaf mutex (never held across I/O
// or while acquiring Manager.mu / liveSwarm.mu).
type effectManagerState struct {
	mu               sync.Mutex
	ownerID          string
	outboxes         map[string]*SwarmEffectOutbox
	dests            map[string]adapter.EffectDestination
	extraSealer      adapter.EpochSealer
	accordActHandler AccordActuationHandler
	comlinkHandler   ComlinkEffectHandler
	inFlightActFns   map[string]AccordActuationHandler // effectID -> one-shot actuation callback
}

func newEffectManagerState(m *Manager) *effectManagerState {
	var rnd [8]byte
	_, _ = rand.Read(rnd[:])
	st := &effectManagerState{
		ownerID:        fmt.Sprintf("nectere-%d-%s", os.Getpid(), hex.EncodeToString(rnd[:])),
		outboxes:       make(map[string]*SwarmEffectOutbox),
		dests:          make(map[string]adapter.EffectDestination),
		inFlightActFns: make(map[string]AccordActuationHandler),
	}
	// Register the 3 built-in kernel destinations; external namespaces such as
	// webhook / ci are pluggable and fail closed until explicitly registered.
	st.dests[EffectNamespaceBlackboard] = &blackboardEffectDestination{mgr: m}
	st.dests[EffectNamespaceAccordActuation] = &accordActuationDestination{mgr: m}
	st.dests[EffectNamespaceComlinkDispatch] = &comlinkDispatchDestination{mgr: m}
	return st
}

// effectManifestPayload is persisted encrypted (AES-256-GCM, 0600) at
// <swarmDir>/effects_manifest.enc so effect enumeration, payload commitments,
// quarantine status, and checkpoint heads survive restarts crash-safely.
type effectManifestPayload struct {
	Version          int                             `json:"version"`
	SwarmID          string                          `json:"swarm_id"`
	CheckpointHead   string                          `json:"checkpoint_head,omitempty"`
	ActiveGeneration uint64                          `json:"active_generation,omitempty"`
	SealedEpoch      uint64                          `json:"sealed_epoch,omitempty"`
	Effects          map[string]ExternalEffectRecord `json:"effects"`
	Order            []string                        `json:"order,omitempty"`
}

// effectLockEntry ref-counts per-effect in-process serialization mutexes so
// concurrent ApplyExternalEffect and ReconcilePendingEffects calls on the same
// effectID never interleave manifest state transitions, while distinct effects
// execute concurrently and idle entries are reclaimed with zero memory leak.
type effectLockEntry struct {
	mu   sync.Mutex
	refs int
}

// SwarmEffectOutbox owns one swarm's crash-safe nexum/adapter EffectAdapter,
// AEAD Outbox, DurableCoordinator, EpochSealer, and encrypted effect manifest.
type SwarmEffectOutbox struct {
	swarmID      string
	swarmDir     string
	effectsDir   string
	outboxDir    string
	coordDir     string
	manifestPath string
	manifestAAD  []byte
	vaultKey     []byte

	mgr     *Manager
	effects *adapter.EffectAdapter
	outbox  *adapter.Outbox
	coord   *adapter.DurableCoordinator
	sealer  *swarmEpochSealer

	effectLocksMu sync.Mutex
	effectLocks   map[string]*effectLockEntry

	mu          sync.Mutex
	ownerID     string
	activeFence adapter.Fence
	manifest    effectManifestPayload
	closed      bool
}

func (eo *SwarmEffectOutbox) lockEffect(effectID string) func() {
	eo.effectLocksMu.Lock()
	if eo.effectLocks == nil {
		eo.effectLocks = make(map[string]*effectLockEntry)
	}
	entry, ok := eo.effectLocks[effectID]
	if !ok {
		entry = &effectLockEntry{}
		eo.effectLocks[effectID] = entry
	}
	entry.refs++
	eo.effectLocksMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		eo.effectLocksMu.Lock()
		entry.refs--
		if entry.refs == 0 && eo.effectLocks[effectID] == entry {
			delete(eo.effectLocks, effectID)
		}
		eo.effectLocksMu.Unlock()
	}
}

// Effects returns the underlying nexum/adapter EffectAdapter for this swarm.
func (eo *SwarmEffectOutbox) Effects() *adapter.EffectAdapter {
	if eo == nil {
		return nil
	}
	return eo.effects
}

// Outbox returns the underlying nexum/adapter AEAD Outbox for this swarm.
func (eo *SwarmEffectOutbox) Outbox() *adapter.Outbox {
	if eo == nil {
		return nil
	}
	return eo.outbox
}

// Coordinator returns the underlying nexum/adapter DurableCoordinator for this swarm.
func (eo *SwarmEffectOutbox) Coordinator() *adapter.DurableCoordinator {
	if eo == nil {
		return nil
	}
	return eo.coord
}

// ActiveFence returns a defensive copy of the swarm's current active Fence.
func (eo *SwarmEffectOutbox) ActiveFence() (adapter.Fence, error) {
	if eo == nil || eo.coord == nil {
		return adapter.Fence{}, adapter.ErrFenced
	}
	return eo.coord.Current()
}

// SealedEpoch returns the highest fenced epoch durably sealed by EpochSealer.
func (eo *SwarmEffectOutbox) SealedEpoch() uint64 {
	if eo == nil || eo.sealer == nil {
		return 0
	}
	return eo.sealer.SealedGeneration()
}

// SetEpochSealer attaches an optional per-swarm EpochSealer invoked in addition
// to outbox admission sealing and destination epoch sealers during StopAndFence.
func (eo *SwarmEffectOutbox) SetEpochSealer(sealer adapter.EpochSealer) {
	if eo == nil || eo.sealer == nil {
		return
	}
	eo.sealer.setExtra(sealer)
}

// swarmEpochSealer implements adapter.EpochSealer to seal adapter.Outbox admission,
// registered destination epoch sealers, optional custom sealers, and the durable
// manifest watermark before DurableCoordinator grants fence proof.
type swarmEpochSealer struct {
	eo     *SwarmEffectOutbox
	mu     sync.RWMutex
	extra  adapter.EpochSealer
	sealed atomic.Uint64
}

var _ adapter.EpochSealer = (*swarmEpochSealer)(nil)

func (s *swarmEpochSealer) setExtra(sealer adapter.EpochSealer) {
	s.mu.Lock()
	s.extra = sealer
	s.mu.Unlock()
}

func (s *swarmEpochSealer) SealedGeneration() uint64 {
	if s == nil {
		return 0
	}
	return s.sealed.Load()
}

func (s *swarmEpochSealer) IsGenerationSealed(gen uint64) bool {
	if s == nil || gen == 0 {
		return false
	}
	return gen <= s.sealed.Load()
}

func (s *swarmEpochSealer) bumpWatermark(gen uint64) {
	for {
		cur := s.sealed.Load()
		if gen <= cur {
			return
		}
		if s.sealed.CompareAndSwap(cur, gen) {
			return
		}
	}
}

func (s *swarmEpochSealer) SealFenceEpoch(ctx context.Context, scope string, generation uint64) error {
	if s == nil || s.eo == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// 1. Durably seal adapter.Outbox admission at generation so no zombie process
	// can enqueue outbound commands at <= generation.
	if s.eo.outbox != nil {
		if err := s.eo.outbox.SealAdmission(generation); err != nil {
			return fmt.Errorf("seal outbox admission at gen %d: %w", generation, err)
		}
	}
	// 2. Seal every registered destination that implements adapter.EpochSealer.
	if s.eo.mgr != nil && s.eo.mgr.effects != nil {
		var destSealers []adapter.EpochSealer
		var mgrExtra adapter.EpochSealer
		s.eo.mgr.effects.mu.Lock()
		for _, dest := range s.eo.mgr.effects.dests {
			if ds, ok := dest.(adapter.EpochSealer); ok && ds != nil {
				destSealers = append(destSealers, ds)
			}
		}
		mgrExtra = s.eo.mgr.effects.extraSealer
		s.eo.mgr.effects.mu.Unlock()
		for _, ds := range destSealers {
			if err := ds.SealFenceEpoch(ctx, scope, generation); err != nil {
				return fmt.Errorf("seal destination epoch gen %d: %w", generation, err)
			}
		}
		if mgrExtra != nil {
			if err := mgrExtra.SealFenceEpoch(ctx, scope, generation); err != nil {
				return fmt.Errorf("seal manager epoch sealer gen %d: %w", generation, err)
			}
		}
	}
	// 3. Invoke optional per-swarm extra EpochSealer.
	s.mu.RLock()
	extra := s.extra
	s.mu.RUnlock()
	if extra != nil {
		if err := extra.SealFenceEpoch(ctx, scope, generation); err != nil {
			return fmt.Errorf("seal swarm epoch sealer gen %d: %w", generation, err)
		}
	}
	// 4. Advance in-memory watermark and persist durable SealedEpoch.
	s.bumpWatermark(generation)
	s.eo.mu.Lock()
	if generation > s.eo.manifest.SealedEpoch {
		s.eo.manifest.SealedEpoch = generation
		_ = s.eo.persistManifestLocked()
	}
	s.eo.mu.Unlock()
	return nil
}

// fencedEffectDestination wraps any adapter.EffectDestination with atomic
// DurableCoordinator.Authorize mutation fencing and EpochSealer watermark checks.
type fencedEffectDestination struct {
	inner  adapter.EffectDestination
	coord  *adapter.DurableCoordinator
	sealer *swarmEpochSealer
}

var _ adapter.EffectDestination = (*fencedEffectDestination)(nil)

func (f *fencedEffectDestination) Namespace() string {
	return f.inner.Namespace()
}

func (f *fencedEffectDestination) DurableIdempotent() bool {
	return f.inner.DurableIdempotent()
}

func (f *fencedEffectDestination) isSameGuardMemoryDest() bool {
	md, ok := f.inner.(*adapter.MemoryDestination)
	return ok && md != nil && md.Guard == f.coord
}

func (f *fencedEffectDestination) Execute(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	if f.sealer != nil && f.sealer.IsGenerationSealed(fence.Generation) {
		return adapter.OutcomeUnknown, adapter.ErrFenced
	}
	if f.isSameGuardMemoryDest() {
		// Pre-check fence without holding coordinator lock across MemoryDestination's own Authorize
		// to prevent non-reentrant flock/mutex self-deadlock while preserving exact ErrFenced semantics.
		if err := f.coord.Authorize(fence, func() error { return nil }); err != nil {
			return adapter.OutcomeUnknown, err
		}
		return f.inner.Execute(intent, ref, fence)
	}
	var (
		outcome adapter.DestinationOutcome
		execErr error
	)
	authErr := f.coord.Authorize(fence, func() error {
		outcome, execErr = f.inner.Execute(intent, ref, fence)
		return nil
	})
	if authErr != nil {
		return adapter.OutcomeUnknown, authErr
	}
	return outcome, execErr
}

func (f *fencedEffectDestination) Query(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	if f.sealer != nil && f.sealer.IsGenerationSealed(fence.Generation) {
		return adapter.OutcomeUnknown, adapter.ErrFenced
	}
	if f.isSameGuardMemoryDest() {
		if err := f.coord.Authorize(fence, func() error { return nil }); err != nil {
			return adapter.OutcomeUnknown, err
		}
		return f.inner.Query(ref, fence)
	}
	var (
		outcome adapter.DestinationOutcome
		qErr    error
	)
	authErr := f.coord.Authorize(fence, func() error {
		outcome, qErr = f.inner.Query(ref, fence)
		return nil
	})
	if authErr != nil {
		return adapter.OutcomeUnknown, authErr
	}
	return outcome, qErr
}

// reconcileObserverDestination wraps fencedEffectDestination directly inside
// EffectAdapter.Apply so Query, the dispatching write, Execute, and persistOutcome
// ALL execute atomically under EffectAdapter's vault lock (effect.lock), eliminating
// any TOCTOU window between Query and Execute across both goroutines and OS processes.
//
// DurableIdempotent() always returns false during crash/reboot reconciliation so an
// ambiguous OutcomeUnknown from Query NEVER triggers blind re-execution; EffectAdapter
// atomically persists EffectPhaseUnknown and returns adapter.ErrEffectReexecute so
// reconcilePendingEffectsInternal transitions the effect cleanly to quarantined.
type reconcileObserverDestination struct {
	inner     *fencedEffectDestination
	queried   atomic.Bool
	executed  atomic.Bool
	mu        sync.Mutex
	lastQuery adapter.DestinationOutcome
	lastQErr  error
}

var _ adapter.EffectDestination = (*reconcileObserverDestination)(nil)

func (r *reconcileObserverDestination) Namespace() string       { return r.inner.Namespace() }
func (r *reconcileObserverDestination) DurableIdempotent() bool { return false }

func (r *reconcileObserverDestination) Execute(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	r.executed.Store(true)
	return r.inner.Execute(intent, ref, fence)
}

func (r *reconcileObserverDestination) Query(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	outcome, err := r.inner.Query(ref, fence)
	r.mu.Lock()
	r.lastQuery = outcome
	r.lastQErr = err
	r.mu.Unlock()
	r.queried.Store(true)
	return outcome, err
}

func (r *reconcileObserverDestination) observedQuery() (adapter.DestinationOutcome, error, bool) {
	if !r.queried.Load() {
		return "", nil, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastQuery, r.lastQErr, true
}

func openSwarmEffectOutbox(ctx context.Context, m *Manager, swarmID, swarmDir, ownerID string) (*SwarmEffectOutbox, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	if len(m.vaultKey) != 32 {
		return nil, adapter.ErrStorageKey
	}
	if err := validateEffectID(swarmID); err != nil {
		return nil, fmt.Errorf("invalid swarm_id for effect outbox: %w", err)
	}
	if err := os.MkdirAll(swarmDir, 0o700); err != nil {
		return nil, fmt.Errorf("mkdir swarm dir for effect outbox: %w", err)
	}

	effectsDir := filepath.Join(swarmDir, "effects")
	outboxDir := filepath.Join(swarmDir, "outbox")
	coordDir := filepath.Join(swarmDir, "coordinator")
	manifestPath := filepath.Join(swarmDir, "effects_manifest.enc")

	effects, err := adapter.OpenEffects(effectsDir, m.vaultKey)
	if err != nil {
		return nil, fmt.Errorf("adapter.OpenEffects(%s): %w", swarmID, err)
	}
	outbox, err := adapter.OpenOutbox(outboxDir, m.vaultKey)
	if err != nil {
		return nil, fmt.Errorf("adapter.OpenOutbox(%s): %w", swarmID, err)
	}
	coord, err := adapter.OpenCoordinator(coordDir, m.vaultKey)
	if err != nil {
		return nil, fmt.Errorf("adapter.OpenCoordinator(%s): %w", swarmID, err)
	}

	eo := &SwarmEffectOutbox{
		swarmID:      swarmID,
		swarmDir:     swarmDir,
		effectsDir:   effectsDir,
		outboxDir:    outboxDir,
		coordDir:     coordDir,
		manifestPath: manifestPath,
		manifestAAD:  []byte("nectere/effect-manifest/v1:" + swarmID),
		vaultKey:     append([]byte(nil), m.vaultKey...),
		mgr:          m,
		effects:      effects,
		outbox:       outbox,
		coord:        coord,
		ownerID:      ownerID,
		manifest: effectManifestPayload{
			Version: effectManifestVersion,
			SwarmID: swarmID,
			Effects: make(map[string]ExternalEffectRecord),
		},
	}
	eo.sealer = &swarmEpochSealer{eo: eo}
	if err := eo.loadManifestLocked(); err != nil {
		return nil, err
	}
	if eo.manifest.SealedEpoch > 0 {
		eo.sealer.bumpWatermark(eo.manifest.SealedEpoch)
	}
	coord.SetEpochSealer(swarmID, eo.sealer)

	if ctx == nil {
		ctx = context.Background()
	}
	if err := eo.ensureActiveFence(ctx, ownerID); err != nil {
		return nil, err
	}
	return eo, nil
}

// ensureActiveFence establishes or advances the swarm's DurableCoordinator epoch.
// On restart (whether after graceful Close or ungraceful crash), any prior owner's
// generation is fenced via StopAndFenceContext (invoking EpochSealer) before
// Activate mints generation+1 so stale pre-restart fences fail closed with ErrFenced.
func (eo *SwarmEffectOutbox) ensureActiveFence(ctx context.Context, ownerID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	cur, curErr := eo.coord.Current()
	if curErr == nil {
		if cur.Owner == ownerID {
			eo.mu.Lock()
			eo.activeFence = cloneAdapterFence(cur)
			eo.manifest.ActiveGeneration = cur.Generation
			cpHead := eo.manifest.CheckpointHead
			if cpHead == "" {
				cpHead = fmt.Sprintf("checkpoint:%s:g%d", eo.swarmID, cur.Generation)
				eo.manifest.CheckpointHead = cpHead
				_ = eo.persistManifestLocked()
			}
			eo.mu.Unlock()
			_ = eo.coord.RecordCheckpoint(cpHead)
			_ = eo.outbox.ResumeAdmission(cur.Generation)
			return nil
		}
		// Previous process crashed without graceful Close: checkpoint, fence & seal old epoch, then Activate gen+1.
		eo.mu.Lock()
		cpHead := nonEmpty(eo.manifest.CheckpointHead, fmt.Sprintf("checkpoint:%s:g%d", eo.swarmID, cur.Generation))
		eo.manifest.CheckpointHead = cpHead
		_ = eo.persistManifestLocked()
		eo.mu.Unlock()
		if err := eo.coord.RecordCheckpoint(cpHead); err != nil {
			return fmt.Errorf("record checkpoint before crash takeover: %w", err)
		}
		if _, err := eo.coord.StopAndFenceContext(ctx, cur.Owner); err != nil {
			return fmt.Errorf("stop and fence prior owner %q: %w", cur.Owner, err)
		}
		nextFence, err := eo.coord.Activate(ownerID, cpHead)
		if err != nil {
			return fmt.Errorf("activate replacement owner %q: %w", ownerID, err)
		}
		return eo.commitActivatedFence(nextFence)
	}

	// Not currently active: check if previously fenced (graceful restart) or brand-new unissued.
	hist, histErr := eo.coord.Historical()
	if histErr == nil {
		if err := eo.coord.ReadyForHandoff(); err != nil {
			// Prior shutdown may have been left in fenced_unproven; complete epoch proof first.
			if cErr := eo.coord.ConfirmFenceProofContext(ctx, hist.Owner); cErr != nil {
				return fmt.Errorf("confirm fence proof for prior owner %q: %w", hist.Owner, cErr)
			}
		}
		eo.mu.Lock()
		observedHead := nonEmpty(eo.manifest.CheckpointHead, fmt.Sprintf("checkpoint:%s:g%d", eo.swarmID, hist.Generation))
		eo.mu.Unlock()
		nextFence, err := eo.coord.Activate(ownerID, observedHead)
		if err != nil {
			return fmt.Errorf("activate owner %q after handoff: %w", ownerID, err)
		}
		return eo.commitActivatedFence(nextFence)
	}

	// Fresh unissued coordinator: mint generation 1.
	fence, err := eo.coord.Issue(ownerID)
	if err != nil {
		return fmt.Errorf("issue initial fence for %q: %w", ownerID, err)
	}
	return eo.commitActivatedFence(fence)
}

func (eo *SwarmEffectOutbox) commitActivatedFence(fence adapter.Fence) error {
	nextHead := fmt.Sprintf("checkpoint:%s:g%d", eo.swarmID, fence.Generation)
	if err := eo.coord.RecordCheckpoint(nextHead); err != nil {
		return fmt.Errorf("record checkpoint for gen %d: %w", fence.Generation, err)
	}
	if err := eo.outbox.ResumeAdmission(fence.Generation); err != nil {
		return fmt.Errorf("resume outbox admission at gen %d: %w", fence.Generation, err)
	}
	eo.mu.Lock()
	eo.ownerID = fence.Owner
	eo.activeFence = cloneAdapterFence(fence)
	eo.manifest.ActiveGeneration = fence.Generation
	eo.manifest.CheckpointHead = nextHead
	err := eo.persistManifestLocked()
	eo.mu.Unlock()
	return err
}

// RotateEpoch fences the current generation via StopAndFenceContext (invoking
// EpochSealer + Outbox.SealAdmission) and activates newOwner at generation+1.
func (eo *SwarmEffectOutbox) RotateEpoch(ctx context.Context, newOwner string) (adapter.Fence, error) {
	if eo == nil || eo.coord == nil {
		return adapter.Fence{}, adapter.ErrFenced
	}
	if ctx == nil {
		ctx = context.Background()
	}
	newOwner = strings.TrimSpace(newOwner)
	if newOwner == "" {
		var rnd [4]byte
		_, _ = rand.Read(rnd[:])
		newOwner = fmt.Sprintf("nectere-rot-%s", hex.EncodeToString(rnd[:]))
	}
	if err := validateEffectID(newOwner); err != nil {
		return adapter.Fence{}, err
	}
	cur, err := eo.coord.Current()
	if err != nil {
		return adapter.Fence{}, err
	}
	eo.mu.Lock()
	cpHead := nonEmpty(eo.manifest.CheckpointHead, fmt.Sprintf("checkpoint:%s:g%d", eo.swarmID, cur.Generation))
	eo.manifest.CheckpointHead = cpHead
	_ = eo.persistManifestLocked()
	eo.mu.Unlock()
	if err := eo.coord.RecordCheckpoint(cpHead); err != nil {
		return adapter.Fence{}, err
	}
	if _, err := eo.coord.StopAndFenceContext(ctx, cur.Owner); err != nil {
		return adapter.Fence{}, err
	}
	nextFence, err := eo.coord.Activate(newOwner, cpHead)
	if err != nil {
		return adapter.Fence{}, err
	}
	if err := eo.commitActivatedFence(nextFence); err != nil {
		return adapter.Fence{}, err
	}
	return cloneAdapterFence(nextFence), nil
}

// Close gracefully checkpoints and fences the active generation on shutdown,
// sealing outbox admission and invoking EpochSealer before releasing the handle.
func (eo *SwarmEffectOutbox) Close(ctx context.Context) error {
	if eo == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	eo.mu.Lock()
	if eo.closed {
		eo.mu.Unlock()
		return nil
	}
	eo.closed = true
	cpHead := eo.manifest.CheckpointHead
	eo.mu.Unlock()

	if eo.coord == nil {
		return nil
	}
	cur, err := eo.coord.Current()
	if err != nil {
		return nil
	}
	if cpHead == "" {
		cpHead = fmt.Sprintf("checkpoint:%s:g%d", eo.swarmID, cur.Generation)
	}
	eo.mu.Lock()
	eo.manifest.CheckpointHead = cpHead
	_ = eo.persistManifestLocked()
	eo.mu.Unlock()
	_ = eo.coord.RecordCheckpoint(cpHead)
	_, stopErr := eo.coord.StopAndFenceContext(ctx, cur.Owner)
	return stopErr
}

// --- Encrypted 0600 Manifest & Receipt Helpers ---

func encryptVaultJSON(key, aad []byte, v any) ([]byte, error) {
	if len(key) != 32 {
		return nil, adapter.ErrStorageKey
	}
	plain, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	defer clear(plain)
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return gcm.Seal(nonce, nonce, plain, aad), nil
}

func decryptVaultJSON(key, aad, raw []byte, dest any) error {
	if len(key) != 32 {
		return adapter.ErrStorageKey
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return err
	}
	if len(raw) < gcm.NonceSize()+gcm.Overhead() {
		return adapter.ErrCorrupt
	}
	nonce := raw[:gcm.NonceSize()]
	plain, err := gcm.Open(nil, nonce, raw[gcm.NonceSize():], aad)
	if err != nil {
		return fmt.Errorf("%w: %v", adapter.ErrCorrupt, err)
	}
	defer clear(plain)
	if err := json.Unmarshal(plain, dest); err != nil {
		return fmt.Errorf("%w: %v", adapter.ErrCorrupt, err)
	}
	return nil
}

func atomicWriteFile0600(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", path, os.Getpid(), effectTmpSeq.Add(1))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Chmod(tmp, 0o600); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if dirF, err := os.Open(filepath.Dir(path)); err == nil {
		_ = dirF.Sync()
		_ = dirF.Close()
	}
	return nil
}

func (eo *SwarmEffectOutbox) loadManifestLocked() error {
	raw, err := os.ReadFile(eo.manifestPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read effect manifest: %w", err)
	}
	var p effectManifestPayload
	if err := decryptVaultJSON(eo.vaultKey, eo.manifestAAD, raw, &p); err != nil {
		return fmt.Errorf("decrypt effect manifest: %w", err)
	}
	if p.Version != effectManifestVersion {
		return fmt.Errorf("%w: manifest version %d", adapter.ErrVersion, p.Version)
	}
	if p.Effects == nil {
		p.Effects = make(map[string]ExternalEffectRecord)
	}
	eo.manifest = p
	return nil
}

func (eo *SwarmEffectOutbox) persistManifestLocked() error {
	eo.manifest.Version = effectManifestVersion
	eo.manifest.SwarmID = eo.swarmID
	if eo.manifest.Effects == nil {
		eo.manifest.Effects = make(map[string]ExternalEffectRecord)
	}
	sealed, err := encryptVaultJSON(eo.vaultKey, eo.manifestAAD, eo.manifest)
	if err != nil {
		return err
	}
	return atomicWriteFile0600(eo.manifestPath, sealed)
}

// --- Manager Registry & Lifecycle Methods ---

// RegisterEffectDestination registers a capability-fenced adapter.EffectDestination
// under dest.Namespace(). Callers may register custom destinations (e.g. webhook, ci)
// or replace a destination in tests.
func (m *Manager) RegisterEffectDestination(dest adapter.EffectDestination) error {
	if m == nil || m.effects == nil {
		return errors.New("swarm manager unavailable")
	}
	if dest == nil {
		return errors.New("effect destination is nil")
	}
	ns := normalizeEffectNamespace(dest.Namespace())
	if ns == "" {
		return errors.New("effect destination namespace is required")
	}
	m.effects.mu.Lock()
	m.effects.dests[ns] = dest
	m.effects.mu.Unlock()
	return nil
}

// UnregisterEffectDestination removes namespace from the Manager's capability-fenced
// destination registry so subsequent calls fail closed with ErrUnregisteredEffectNamespace.
func (m *Manager) UnregisterEffectDestination(namespace string) {
	if m == nil || m.effects == nil {
		return
	}
	ns := normalizeEffectNamespace(namespace)
	if ns == "" {
		return
	}
	m.effects.mu.Lock()
	delete(m.effects.dests, ns)
	m.effects.mu.Unlock()
}

// RegisteredEffectNamespaces returns the sorted list of currently registered
// capability-fenced destination namespaces.
func (m *Manager) RegisteredEffectNamespaces() []string {
	if m == nil || m.effects == nil {
		return nil
	}
	m.effects.mu.Lock()
	out := make([]string, 0, len(m.effects.dests))
	for ns := range m.effects.dests {
		out = append(out, ns)
	}
	m.effects.mu.Unlock()
	sort.Strings(out)
	return out
}

func (m *Manager) lookupEffectDestination(namespace string) (adapter.EffectDestination, bool) {
	if m == nil || m.effects == nil {
		return nil, false
	}
	ns := normalizeEffectNamespace(namespace)
	if ns == "" {
		return nil, false
	}
	m.effects.mu.Lock()
	dest, ok := m.effects.dests[ns]
	m.effects.mu.Unlock()
	return dest, ok
}

// SetEffectEpochSealer attaches an optional Manager-wide adapter.EpochSealer
// invoked on every swarm's DurableCoordinator StopAndFence / ConfirmFenceProof.
func (m *Manager) SetEffectEpochSealer(sealer adapter.EpochSealer) {
	if m == nil || m.effects == nil {
		return
	}
	m.effects.mu.Lock()
	m.effects.extraSealer = sealer
	m.effects.mu.Unlock()
}

// SetAccordActuationHandler installs a Manager-wide default handler invoked inside
// ActuateAccordBindingFenced when no per-call callback is supplied.
func (m *Manager) SetAccordActuationHandler(fn AccordActuationHandler) {
	if m == nil || m.effects == nil {
		return
	}
	m.effects.mu.Lock()
	m.effects.accordActHandler = fn
	m.effects.mu.Unlock()
}

// SetComlinkEffectHandler installs an optional handler for comlink_dispatch effects.
func (m *Manager) SetComlinkEffectHandler(h ComlinkEffectHandler) {
	if m == nil || m.effects == nil {
		return
	}
	m.effects.mu.Lock()
	m.effects.comlinkHandler = h
	m.effects.mu.Unlock()
}

// SwarmEffectOutbox opens (or returns the cached) crash-safe SwarmEffectOutbox
// for swarmID.
func (m *Manager) SwarmEffectOutbox(swarmID string) (*SwarmEffectOutbox, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" {
		return nil, errors.New("swarm_id is required")
	}
	m.effects.mu.Lock()
	if existing, ok := m.effects.outboxes[swarmID]; ok && existing != nil {
		m.effects.mu.Unlock()
		return existing, nil
	}
	ownerID := m.effects.ownerID
	m.effects.mu.Unlock()

	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	eo, err := openSwarmEffectOutbox(context.Background(), m, ls.swarmID, ls.dir, ownerID)
	if err != nil {
		return nil, err
	}
	m.effects.mu.Lock()
	if existing, ok := m.effects.outboxes[ls.swarmID]; ok && existing != nil {
		m.effects.mu.Unlock()
		return existing, nil
	}
	m.effects.outboxes[ls.swarmID] = eo
	m.effects.mu.Unlock()
	return eo, nil
}

func (m *Manager) closeEffectOutbox(swarmID string) {
	if m == nil || m.effects == nil || strings.TrimSpace(swarmID) == "" {
		return
	}
	m.effects.mu.Lock()
	eo := m.effects.outboxes[swarmID]
	delete(m.effects.outboxes, swarmID)
	m.effects.mu.Unlock()
	if eo != nil {
		_ = eo.Close(context.Background())
	}
}

func (m *Manager) closeEffectOutboxes() {
	if m == nil || m.effects == nil {
		return
	}
	m.effects.mu.Lock()
	list := make([]*SwarmEffectOutbox, 0, len(m.effects.outboxes))
	for id, eo := range m.effects.outboxes {
		if eo != nil {
			list = append(list, eo)
		}
		delete(m.effects.outboxes, id)
	}
	m.effects.mu.Unlock()
	for _, eo := range list {
		_ = eo.Close(context.Background())
	}
}

// reconcilePendingEffectsOnStartup runs during NewManager after loadExistingSwarms
// so any active swarm with an on-disk effect vault advances its DurableCoordinator
// epoch (fencing pre-restart owners) and reconciles pending dispatching/unknown effects.
func (m *Manager) reconcilePendingEffectsOnStartup() {
	if m == nil || m.effects == nil {
		return
	}
	m.mu.RLock()
	var targets []*liveSwarm
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			targets = append(targets, ls)
		}
	}
	m.mu.RUnlock()

	for _, ls := range targets {
		if !swarmHasEffectVaultOnDisk(ls.dir) {
			continue
		}
		_, _ = m.reconcilePendingEffectsInternal(context.Background(), ls.swarmID, nil, "", true)
	}
}

func swarmHasEffectVaultOnDisk(swarmDir string) bool {
	for _, rel := range []string{"effects_manifest.enc", "effects", "coordinator", "outbox"} {
		if _, err := os.Stat(filepath.Join(swarmDir, rel)); err == nil {
			return true
		}
	}
	return false
}

// --- Caller Capability Authorization (Fail-Closed) ---

// AuthorizeExternalEffectCaller enforces strict capability-fenced authorization
// for nex_external_effect:
//   - Allowed: swarm @coordinator (or ancestor @coordinator), RoleActuator (scoped
//     to any explicit effect:<ns> tags if present), or explicitly capability-scoped
//     non-verifier workers holding PermitExternalEffects or capability tag
//     "external_effect" / "external_effects" / "effect:*" / "effect:<namespace>".
//   - Denied fail-closed: RoleVerifier (always), unscoped workers/sub-roles, killed
//     members, and unenrolled callers.
func (m *Manager) AuthorizeExternalEffectCaller(swarmID, callerConvID, action, namespace string) (string, error) {
	if m == nil {
		return "", errors.New("swarm manager unavailable")
	}
	callerConvID = strings.TrimSpace(callerConvID)
	if callerConvID == "" {
		return "", fmt.Errorf("%w: caller_conv_id is required", ErrExternalEffectUnauthorized)
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return "", err
	}
	ns := normalizeEffectNamespace(namespace)

	ls.mu.RLock()
	var (
		member *MemberRecord
		coord  bool
	)
	if ls.state != nil {
		if ls.state.CoordinatorConvID == callerConvID {
			coord = true
		}
		if ls.state.Lineage != nil && slices.Contains(ls.state.Lineage.LineageConvIDs, callerConvID) {
			coord = true
		}
		for _, mem := range ls.state.Members {
			if mem != nil && mem.ConversationID == callerConvID {
				member = cloneMember(mem)
				break
			}
		}
	}
	ls.mu.RUnlock()

	if coord {
		return RoleCoordinator, nil
	}
	if member == nil {
		return "", fmt.Errorf("%w: caller %q is not enrolled in swarm %q", ErrExternalEffectUnauthorized, callerConvID, swarmID)
	}
	if member.State == MemberStateKilled {
		return "", fmt.Errorf("%w: member @%s is killed", ErrExternalEffectUnauthorized, member.Name)
	}
	if member.Role == RoleVerifier {
		return "", fmt.Errorf("%w: read-only verifier @%s is forbidden from calling nex_external_effect", ErrExternalEffectUnauthorized, member.Name)
	}
	if MemberCanInvokeExternalEffect(member, ns) {
		return member.Name, nil
	}
	if ns != "" {
		return "", fmt.Errorf("%w: member @%s (role=%s) lacks external_effect capability for namespace %q", ErrExternalEffectUnauthorized, member.Name, member.Role, ns)
	}
	return "", fmt.Errorf("%w: member @%s (role=%s) lacks external_effect capability", ErrExternalEffectUnauthorized, member.Name, member.Role)
}

// --- Core External Effect Lifecycle Operations ---

// EnqueueExternalEffect durably records an effect intent in adapter.EffectAdapter
// (transitioning to phase "intended") and persists its encrypted manifest metadata.
// Unregistered destination namespaces are rejected fail-closed.
func (m *Manager) EnqueueExternalEffect(ctx context.Context, req EnqueueExternalEffectRequest) (*ExternalEffectRecord, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	ns := normalizeEffectNamespace(nonEmpty(req.Namespace, req.EffectType))
	if ns == "" {
		return nil, fmt.Errorf("%w: namespace is required", ErrUnregisteredEffectNamespace)
	}
	requestedBy := RoleCoordinator
	if strings.TrimSpace(req.CallerConvID) != "" {
		caller, err := m.AuthorizeExternalEffectCaller(req.SwarmID, req.CallerConvID, EffectActionIntend, ns)
		if err != nil {
			return nil, err
		}
		requestedBy = caller
	}
	if _, ok := m.lookupEffectDestination(ns); !ok {
		return nil, fmt.Errorf("%w: %q (registered: %v)", ErrUnregisteredEffectNamespace, ns, m.RegisteredEffectNamespaces())
	}

	ls, err := m.getLiveShallow(req.SwarmID)
	if err != nil {
		return nil, err
	}

	accordGateID := sanitizeName(req.AccordGateID)
	accordID := strings.TrimSpace(req.AccordID)
	accordHead := strings.TrimSpace(req.AccordHead)
	winningOpt := strings.TrimSpace(req.WinningOptionID)
	winningCommit := strings.TrimSpace(req.WinningCommitment)
	agreementID := strings.TrimSpace(req.AgreementID)

	// Cross-check optional Accord reference against live swarm state (fail closed on tampering).
	if accordGateID != "" || accordID != "" {
		ls.mu.RLock()
		var arec *AccordRecord
		if ls.state != nil {
			if accordGateID != "" {
				arec = ls.state.Accords[accordGateID]
			} else if accordID != "" {
				for _, cand := range ls.state.Accords {
					if cand != nil && cand.AccordID == accordID {
						arec = cand
						accordGateID = cand.GateID
						break
					}
				}
			}
		}
		if arec != nil {
			if accordID == "" {
				accordID = arec.AccordID
			} else if arec.AccordID != "" && accordID != arec.AccordID {
				ls.mu.RUnlock()
				return nil, fmt.Errorf("accord_id %q does not match gate %q (%s)", accordID, accordGateID, arec.AccordID)
			}
			if accordHead == "" {
				accordHead = arec.Head
			} else if arec.Phase != nex.AccordPhaseOpen && arec.Head != "" && accordHead != arec.Head {
				ls.mu.RUnlock()
				return nil, fmt.Errorf("accord_head mismatch for gate %q: got %s want %s", accordGateID, accordHead, arec.Head)
			}
			if arec.Outcome != nil {
				if winningOpt == "" {
					winningOpt = arec.Outcome.WinningOptionID
				} else if arec.Outcome.WinningOptionID != "" && winningOpt != arec.Outcome.WinningOptionID {
					ls.mu.RUnlock()
					return nil, fmt.Errorf("winning_option_id mismatch for gate %q: got %s want %s", accordGateID, winningOpt, arec.Outcome.WinningOptionID)
				}
				if arec.Outcome.WinningBinding != nil {
					wantCommit := nonEmpty(arec.Outcome.WinningCommitment, arec.Outcome.WinningBinding.Commitment())
					if winningCommit == "" {
						winningCommit = wantCommit
					} else if wantCommit != "" && winningCommit != wantCommit {
						ls.mu.RUnlock()
						return nil, fmt.Errorf("winning_commitment mismatch for gate %q: got %s want %s", accordGateID, winningCommit, wantCommit)
					}
				}
			}
		}
		ls.mu.RUnlock()
	}

	if agreementID == "" {
		agreementID = nonEmpty(accordID, nonEmpty(accordGateID, ls.swarmID))
	}
	if err := validateEffectID(agreementID); err != nil {
		return nil, fmt.Errorf("invalid agreement_id %q: %w", agreementID, err)
	}

	canonicalPayload, payloadSHA, err := normalizeEffectPayload(req.Payload)
	if err != nil {
		return nil, fmt.Errorf("invalid effect payload: %w", err)
	}

	effectID := strings.TrimSpace(req.EffectID)
	if effectID == "" {
		effectID = DeriveExternalEffectID(ns, agreementID, req.IdempotencyKey, req.Action, req.Target, payloadSHA)
	}
	if err := validateEffectID(effectID); err != nil {
		return nil, fmt.Errorf("invalid effect_id %q: %w", effectID, err)
	}

	evidence := buildEffectEvidenceCommitment(ns, req.Action, req.Target, accordHead, winningCommit, payloadSHA, req.Evidence)
	intent := adapter.EffectIntent{
		Tenant:      ls.swarmID,
		EffectID:    effectID,
		AgreementID: agreementID,
		Evidence:    evidence,
	}

	eo, err := m.SwarmEffectOutbox(ls.swarmID)
	if err != nil {
		return nil, err
	}

	// Check existing manifest entry for quarantine or conflicting namespace before touching EffectAdapter.
	eo.mu.Lock()
	existing, hasExisting := eo.manifest.Effects[effectID]
	eo.mu.Unlock()
	if hasExisting {
		if existing.Phase == adapter.EffectPhaseQuarantined {
			return nil, fmt.Errorf("%w: effect %q (%s)", ErrEffectQuarantined, effectID, existing.QuarantineReason)
		}
		if existing.Namespace != "" && existing.Namespace != ns {
			return nil, fmt.Errorf("%w: effect %q bound to namespace %q, got %q", adapter.ErrConflict, effectID, existing.Namespace, ns)
		}
	}

	if err := eo.effects.Intend(intent); err != nil {
		return nil, err
	}
	aRec, err := eo.effects.Get(ls.swarmID, effectID)
	if err != nil {
		return nil, err
	}

	var outboxOpID string
	if req.OutboxItem != nil {
		item := *req.OutboxItem
		if item.Version == 0 {
			item.Version = adapter.Version
		}
		if item.Tenant == "" {
			item.Tenant = ls.swarmID
		}
		if item.AgreementID == "" {
			item.AgreementID = agreementID
		}
		if item.OperationID == "" {
			item.OperationID = effectID
		}
		if item.Destination == "" {
			item.Destination = ns
		}
		if item.CreatedAt.IsZero() {
			item.CreatedAt = time.Now().UTC()
		}
		if err := eo.outbox.Enqueue(item); err != nil {
			return nil, fmt.Errorf("adapter.Outbox.Enqueue: %w", err)
		}
		outboxOpID = item.OperationID
	}

	now := time.Now().UTC()
	eo.mu.Lock()
	rec, exists := eo.manifest.Effects[effectID]
	if !exists {
		rec = ExternalEffectRecord{
			EffectID:          effectID,
			SwarmID:           ls.swarmID,
			Namespace:         ns,
			Action:            strings.TrimSpace(req.Action),
			AgreementID:       agreementID,
			AccordGateID:      accordGateID,
			AccordID:          accordID,
			AccordHead:        accordHead,
			WinningOptionID:   winningOpt,
			WinningCommitment: winningCommit,
			TaskName:          strings.TrimSpace(req.TaskName),
			IdempotencyKey:    strings.TrimSpace(req.IdempotencyKey),
			EffectType:        strings.TrimSpace(req.EffectType),
			Target:            strings.TrimSpace(req.Target),
			Payload:           canonicalPayload,
			PayloadSHA256:     payloadSHA,
			Evidence:          evidence,
			OutboxOperationID: outboxOpID,
			RequestedBy:       requestedBy,
			DryRun:            req.DryRun,
			CreatedAt:         now,
		}
		eo.manifest.Order = append(eo.manifest.Order, effectID)
	} else if outboxOpID != "" && rec.OutboxOperationID == "" {
		rec.OutboxOperationID = outboxOpID
	}
	syncManifestRecordFromAdapter(&rec, aRec, now)
	eo.manifest.Effects[effectID] = rec
	if err := eo.persistManifestLocked(); err != nil {
		eo.mu.Unlock()
		return nil, err
	}
	out := cloneExternalEffectRecord(rec)
	eo.mu.Unlock()
	return &out, nil
}

// ApplyExternalEffect dispatches a previously intended effect through its registered
// EffectDestination wrapped by DurableCoordinator.Authorize and EpochSealer checks.
func (m *Manager) ApplyExternalEffect(ctx context.Context, req ApplyExternalEffectRequest) (*ExternalEffectRecord, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	effectID := strings.TrimSpace(req.EffectID)
	if err := validateEffectID(effectID); err != nil {
		return nil, fmt.Errorf("invalid effect_id %q: %w", req.EffectID, err)
	}
	eo, err := m.SwarmEffectOutbox(req.SwarmID)
	if err != nil {
		return nil, err
	}

	eo.mu.Lock()
	rec, exists := eo.manifest.Effects[effectID]
	eo.mu.Unlock()
	if !exists {
		return nil, fmt.Errorf("%w: effect %q in swarm %q", adapter.ErrNotFound, effectID, req.SwarmID)
	}
	ns := normalizeEffectNamespace(nonEmpty(req.Namespace, rec.Namespace))
	if rec.Namespace != "" && ns != rec.Namespace {
		return nil, fmt.Errorf("%w: effect %q registered under namespace %q, got %q", adapter.ErrConflict, effectID, rec.Namespace, ns)
	}
	if strings.TrimSpace(req.CallerConvID) != "" {
		if _, err := m.AuthorizeExternalEffectCaller(req.SwarmID, req.CallerConvID, EffectActionApply, ns); err != nil {
			return nil, err
		}
	}
	if rec.Phase == adapter.EffectPhaseQuarantined {
		return nil, fmt.Errorf("%w: effect %q (%s)", ErrEffectQuarantined, effectID, rec.QuarantineReason)
	}

	dest, ok := m.lookupEffectDestination(ns)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnregisteredEffectNamespace, ns)
	}

	var fence adapter.Fence
	if req.Fence != nil {
		fence = cloneAdapterFence(*req.Fence)
	} else {
		curFence, fErr := eo.coord.Current()
		if fErr != nil {
			return nil, fErr
		}
		fence = curFence
	}

	// Serialize per-effect apply/reconcile manifest + adapter transitions in-process
	// (strictly above EffectAdapter's effect.lock -> coordinator.lock -> eo.mu).
	unlockEffect := eo.lockEffect(effectID)
	defer unlockEffect()

	// Short-circuit cleanly if adapter already durably confirmed this effect.
	if aRec, gErr := eo.effects.Get(eo.swarmID, effectID); gErr == nil {
		if aRec.Phase == adapter.EffectPhaseQuarantined {
			return nil, fmt.Errorf("%w: effect %q quarantined by adapter", ErrEffectQuarantined, effectID)
		}
		if aRec.Phase == adapter.EffectPhaseConfirmed {
			now := time.Now().UTC()
			eo.mu.Lock()
			curRec := eo.manifest.Effects[effectID]
			syncManifestRecordFromAdapter(&curRec, aRec, now)
			eo.manifest.Effects[effectID] = curRec
			_ = eo.persistManifestLocked()
			out := cloneExternalEffectRecord(curRec)
			eo.mu.Unlock()
			return &out, nil
		}
	}

	// Durably record dispatching phase in manifest BEFORE Execute so a hard crash
	// mid-Execute leaves both EffectAdapter and the manifest in dispatching.
	now := time.Now().UTC()
	eo.mu.Lock()
	curRec := eo.manifest.Effects[effectID]
	if curRec.Phase == adapter.EffectPhaseQuarantined {
		eo.mu.Unlock()
		return nil, fmt.Errorf("%w: effect %q (%s)", ErrEffectQuarantined, effectID, curRec.QuarantineReason)
	}
	if curRec.Phase == adapter.EffectPhaseConfirmed && curRec.Confirmed {
		out := cloneExternalEffectRecord(curRec)
		eo.mu.Unlock()
		return &out, nil
	}
	curRec.Phase = adapter.EffectPhaseDispatching
	curRec.Reconcile = true
	curRec.FenceGeneration = fence.Generation
	curRec.FenceOwner = fence.Owner
	curRec.DryRun = false
	curRec.UpdatedAt = now
	appendPhaseHistory(&curRec, adapter.EffectPhaseDispatching)
	eo.manifest.Effects[effectID] = curRec
	if err := eo.persistManifestLocked(); err != nil {
		eo.mu.Unlock()
		return nil, err
	}
	eo.mu.Unlock()

	fencedDest := &fencedEffectDestination{
		inner:  dest,
		coord:  eo.coord,
		sealer: eo.sealer,
	}
	applyErr := eo.effects.Apply(eo.swarmID, effectID, fencedDest, fence)

	aRec, getErr := eo.effects.Get(eo.swarmID, effectID)
	afterNow := time.Now().UTC()
	eo.mu.Lock()
	updated := eo.manifest.Effects[effectID]
	wasConfirmed := updated.Phase == adapter.EffectPhaseConfirmed && updated.Confirmed
	if getErr == nil {
		syncManifestRecordFromAdapter(&updated, aRec, afterNow)
	} else if applyErr != nil && !wasConfirmed {
		updated.Phase = adapter.EffectPhaseUnknown
		updated.Reconcile = true
		updated.UpdatedAt = afterNow
		appendPhaseHistory(&updated, adapter.EffectPhaseUnknown)
	}
	if !wasConfirmed {
		updated.FenceGeneration = fence.Generation
		updated.FenceOwner = fence.Owner
	}
	if updated.Phase == adapter.EffectPhaseConfirmed {
		updated.ReceiptHash = computeExternalEffectReceiptHash(updated)
	}
	eo.manifest.Effects[effectID] = updated
	_ = eo.persistManifestLocked()
	out := cloneExternalEffectRecord(updated)
	eo.mu.Unlock()

	if applyErr != nil {
		return &out, applyErr
	}
	// Advance coordinator checkpoint to bind confirmed effect digest.
	cpHead := fmt.Sprintf("effect:%s:%s", effectID, shortDigest(out.Digest, 16))
	if err := eo.coord.RecordCheckpoint(cpHead); err == nil {
		eo.mu.Lock()
		eo.manifest.CheckpointHead = cpHead
		_ = eo.persistManifestLocked()
		eo.mu.Unlock()
	}
	return &out, nil
}

// RecordExternalEffectReceipt records an external verification receipt onto an
// effect record and (when OutboxResponse/OutboxSignature are provided) verifies
// and persists the signed response into adapter.Outbox.RecordVerified.
func (m *Manager) RecordExternalEffectReceipt(ctx context.Context, req ExternalEffectReceiptRequest) (*ExternalEffectRecord, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	effectID := strings.TrimSpace(req.EffectID)
	if err := validateEffectID(effectID); err != nil {
		return nil, fmt.Errorf("invalid effect_id %q: %w", req.EffectID, err)
	}
	eo, err := m.SwarmEffectOutbox(req.SwarmID)
	if err != nil {
		return nil, err
	}
	eo.mu.Lock()
	rec, exists := eo.manifest.Effects[effectID]
	eo.mu.Unlock()
	if !exists {
		return nil, fmt.Errorf("%w: effect %q in swarm %q", adapter.ErrNotFound, effectID, req.SwarmID)
	}
	if strings.TrimSpace(req.CallerConvID) != "" {
		if _, err := m.AuthorizeExternalEffectCaller(req.SwarmID, req.CallerConvID, EffectActionApply, rec.Namespace); err != nil {
			return nil, err
		}
	}
	if rec.Phase == adapter.EffectPhaseQuarantined {
		return nil, fmt.Errorf("%w: effect %q (%s)", ErrEffectQuarantined, effectID, rec.QuarantineReason)
	}

	if req.OutboxResponse != nil {
		opID := nonEmpty(strings.TrimSpace(req.OutboxOperationID), nonEmpty(rec.OutboxOperationID, effectID))
		if err := eo.outbox.RecordVerified(eo.swarmID, opID, *req.OutboxResponse, req.OutboxAuthority, req.OutboxSignature); err != nil {
			return nil, fmt.Errorf("adapter.Outbox.RecordVerified: %w", err)
		}
	}

	now := time.Now().UTC()
	eo.mu.Lock()
	cur := eo.manifest.Effects[effectID]
	if ev := strings.TrimSpace(req.ConfirmEvidence); ev != "" {
		cur.ConfirmEvidence = ev
	}
	if rh := strings.TrimSpace(req.ReceiptHash); rh != "" {
		cur.ReceiptHash = rh
	} else {
		cur.ReceiptHash = computeExternalEffectReceiptHash(cur)
	}
	cur.UpdatedAt = now
	eo.manifest.Effects[effectID] = cur
	if err := eo.persistManifestLocked(); err != nil {
		eo.mu.Unlock()
		return nil, err
	}
	out := cloneExternalEffectRecord(cur)
	eo.mu.Unlock()
	return &out, nil
}

// GetExternalEffect returns the live synchronized record for one effect.
func (m *Manager) GetExternalEffect(swarmID, callerConvID, effectID string) (*ExternalEffectRecord, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	effectID = strings.TrimSpace(effectID)
	if err := validateEffectID(effectID); err != nil {
		return nil, fmt.Errorf("invalid effect_id %q: %w", effectID, err)
	}
	if strings.TrimSpace(callerConvID) != "" {
		if _, err := m.AuthorizeExternalEffectCaller(swarmID, callerConvID, EffectActionStatus, ""); err != nil {
			return nil, err
		}
	}
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return nil, err
	}
	eo.mu.Lock()
	rec, exists := eo.manifest.Effects[effectID]
	eo.mu.Unlock()
	if !exists {
		return nil, fmt.Errorf("%w: effect %q in swarm %q", adapter.ErrNotFound, effectID, swarmID)
	}
	if strings.TrimSpace(callerConvID) != "" && rec.Namespace != "" {
		if _, err := m.AuthorizeExternalEffectCaller(swarmID, callerConvID, EffectActionStatus, rec.Namespace); err != nil {
			return nil, err
		}
	}
	if aRec, gErr := eo.effects.Get(eo.swarmID, effectID); gErr == nil {
		eo.mu.Lock()
		cur := eo.manifest.Effects[effectID]
		syncManifestRecordFromAdapter(&cur, aRec, cur.UpdatedAt)
		eo.manifest.Effects[effectID] = cur
		rec = cloneExternalEffectRecord(cur)
		eo.mu.Unlock()
	} else {
		rec = cloneExternalEffectRecord(rec)
	}
	return &rec, nil
}

// ListExternalEffects enumerates all external effects for swarmID, optionally
// filtered by namespace and/or phase, synchronized against adapter.EffectAdapter.
func (m *Manager) ListExternalEffects(swarmID, callerConvID, namespace, phase string) ([]ExternalEffectRecord, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	nsFilter := normalizeEffectNamespace(namespace)
	phaseFilter := strings.ToLower(strings.TrimSpace(phase))
	if strings.TrimSpace(callerConvID) != "" {
		if _, err := m.AuthorizeExternalEffectCaller(swarmID, callerConvID, EffectActionList, nsFilter); err != nil {
			return nil, err
		}
	}
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return nil, err
	}
	eo.mu.Lock()
	order := slices.Clone(eo.manifest.Order)
	if len(order) == 0 && len(eo.manifest.Effects) > 0 {
		for id := range eo.manifest.Effects {
			order = append(order, id)
		}
		sort.Strings(order)
	}
	eo.mu.Unlock()

	var out []ExternalEffectRecord
	for _, id := range order {
		aRec, gErr := eo.effects.Get(eo.swarmID, id)
		eo.mu.Lock()
		rec, ok := eo.manifest.Effects[id]
		if !ok {
			eo.mu.Unlock()
			continue
		}
		if gErr == nil {
			syncManifestRecordFromAdapter(&rec, aRec, rec.UpdatedAt)
			eo.manifest.Effects[id] = rec
		}
		cp := cloneExternalEffectRecord(rec)
		eo.mu.Unlock()

		if nsFilter != "" && cp.Namespace != nsFilter {
			continue
		}
		if phaseFilter != "" && cp.Phase != phaseFilter {
			continue
		}
		if strings.TrimSpace(callerConvID) != "" && cp.Namespace != "" {
			if _, aErr := m.AuthorizeExternalEffectCaller(swarmID, callerConvID, EffectActionList, cp.Namespace); aErr != nil {
				continue
			}
		}
		out = append(out, cp)
	}
	return out, nil
}

// --- Crash / Reboot Reconciliation ---

// ReconcilePendingEffects inspects all effects in swarmID left in dispatching or
// unknown state, drives EffectAdapter.Apply atomically under EffectAdapter's vault
// lock (effect.lock) so Query and any single-replay Execute see the exact same
// locked record state under the active DurableCoordinator fence, and transitions
// ambiguous, fenced, corrupt, or unregistered outcomes cleanly to quarantined while
// emitting an AttentionEvent and Blackboard hazard.
func (m *Manager) ReconcilePendingEffects(ctx context.Context, swarmID string) (*ReconcileEffectsReport, error) {
	return m.reconcilePendingEffectsInternal(ctx, swarmID, nil, "", false)
}

// ReconcilePendingEffectsForNamespace runs crash/reboot reconciliation strictly
// scoped to effects belonging to namespace (empty reconciles all namespaces).
func (m *Manager) ReconcilePendingEffectsForNamespace(ctx context.Context, swarmID, namespace string) (*ReconcileEffectsReport, error) {
	return m.reconcilePendingEffectsInternal(ctx, swarmID, nil, normalizeEffectNamespace(namespace), false)
}

// ReconcilePendingEffectsWithFence runs ReconcilePendingEffects using an explicit
// Fence (useful for verifying fail-closed quarantine when reconciliation is
// attempted with a stale or fenced token).
func (m *Manager) ReconcilePendingEffectsWithFence(ctx context.Context, swarmID string, fence *adapter.Fence) (*ReconcileEffectsReport, error) {
	return m.reconcilePendingEffectsInternal(ctx, swarmID, fence, "", false)
}

func (m *Manager) reconcilePendingEffectsInternal(ctx context.Context, swarmID string, fenceOverride *adapter.Fence, namespaceFilter string, deferUnregistered bool) (*ReconcileEffectsReport, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	nsFilter := normalizeEffectNamespace(namespaceFilter)
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return nil, err
	}

	var fence adapter.Fence
	if fenceOverride != nil {
		fence = cloneAdapterFence(*fenceOverride)
	} else {
		curFence, fErr := eo.coord.Current()
		if fErr != nil {
			return nil, fErr
		}
		fence = curFence
	}

	report := &ReconcileEffectsReport{
		SwarmID:         eo.swarmID,
		FenceGeneration: fence.Generation,
		FenceOwner:      fence.Owner,
	}

	eo.mu.Lock()
	order := slices.Clone(eo.manifest.Order)
	if len(order) == 0 && len(eo.manifest.Effects) > 0 {
		for id := range eo.manifest.Effects {
			order = append(order, id)
		}
		sort.Strings(order)
	}
	eo.mu.Unlock()

	for _, id := range order {
		func(effectID string) {
			unlockEffect := eo.lockEffect(effectID)
			defer unlockEffect()

			aRec, gErr := eo.effects.Get(eo.swarmID, effectID)
			now := time.Now().UTC()

			eo.mu.Lock()
			rec, exists := eo.manifest.Effects[effectID]
			if !exists {
				eo.mu.Unlock()
				return
			}
			if nsFilter != "" && normalizeEffectNamespace(rec.Namespace) != nsFilter {
				eo.mu.Unlock()
				return
			}
			prevPhase := rec.Phase
			if gErr == nil {
				syncManifestRecordFromAdapter(&rec, aRec, now)
				eo.manifest.Effects[effectID] = rec
			}
			phase := rec.Phase
			ns := rec.Namespace
			if (prevPhase == adapter.EffectPhaseDispatching || prevPhase == adapter.EffectPhaseUnknown) && phase == adapter.EffectPhaseConfirmed {
				rec.ReconciledAt = &now
				rec.ReceiptHash = computeExternalEffectReceiptHash(rec)
				eo.manifest.Effects[effectID] = rec
				_ = eo.persistManifestLocked()
				cp := cloneExternalEffectRecord(rec)
				eo.mu.Unlock()
				report.Checked++
				report.Confirmed++
				report.Records = append(report.Records, cp)
				return
			}
			if prevPhase == adapter.EffectPhaseDispatching && phase == adapter.EffectPhaseIntended {
				_ = eo.persistManifestLocked()
				eo.mu.Unlock()
				return
			}
			eo.mu.Unlock()

			// Already quarantined by adapter corruption/contradiction -> ensure alert emitted once.
			if phase == adapter.EffectPhaseQuarantined {
				report.Checked++
				qRec := m.quarantineEffectAndAlert(ctx, eo, effectID, nonEmpty(rec.QuarantineReason, "quarantined by adapter vault normalization"))
				report.Quarantined++
				report.Records = append(report.Records, qRec)
				return
			}
			// Only reconcile records left in dispatching or unknown.
			if phase != adapter.EffectPhaseDispatching && phase != adapter.EffectPhaseUnknown {
				return
			}
			report.Checked++

			dest, ok := m.lookupEffectDestination(ns)
			if !ok {
				if deferUnregistered {
					// During automatic NewManager startup before pluggable destinations (webhook/ci)
					// are registered, keep blocked in unknown without executing.
					eo.mu.Lock()
					cur := eo.manifest.Effects[effectID]
					if cur.Phase == adapter.EffectPhaseDispatching {
						cur.Phase = adapter.EffectPhaseUnknown
						appendPhaseHistory(&cur, adapter.EffectPhaseUnknown)
					}
					cur.Reconcile = true
					cur.UpdatedAt = now
					eo.manifest.Effects[effectID] = cur
					_ = eo.persistManifestLocked()
					cp := cloneExternalEffectRecord(cur)
					eo.mu.Unlock()
					report.Deferred++
					report.Records = append(report.Records, cp)
					return
				}
				qRec := m.quarantineEffectAndAlert(ctx, eo, effectID, fmt.Sprintf("unregistered destination namespace %q during reconciliation", ns))
				report.Quarantined++
				report.Records = append(report.Records, qRec)
				return
			}

			// Execute reconciliation atomically inside EffectAdapter.Apply so effect.lock
			// spans readEffect -> Query(ref, fence) -> (markConfirmed | markIntended +
			// dispatching write + Execute + persistOutcome) with ZERO TOCTOU window.
			recDest := &reconcileObserverDestination{
				inner: &fencedEffectDestination{
					inner:  dest,
					coord:  eo.coord,
					sealer: eo.sealer,
				},
			}
			applyErr := eo.effects.Apply(eo.swarmID, effectID, recDest, fence)
			if applyErr != nil {
				qOutcome, qErr, wasQueried := recDest.observedQuery()
				var reason string
				switch {
				case wasQueried && qErr != nil:
					reason = fmt.Sprintf("reconcile query failed for %s (%s): %v", effectID, ns, qErr)
				case wasQueried && qOutcome == adapter.OutcomeUnknown:
					reason = fmt.Sprintf("ambiguous destination outcome %q during crash reconciliation for %s (%s): %v", qOutcome, effectID, ns, applyErr)
				case recDest.executed.Load():
					reason = fmt.Sprintf("reconcile replay failed for %s (%s): %v", effectID, ns, applyErr)
				default:
					reason = fmt.Sprintf("reconcile failed for %s (%s): %v", effectID, ns, applyErr)
				}
				qRec := m.quarantineEffectAndAlert(ctx, eo, effectID, reason)
				report.Quarantined++
				report.Records = append(report.Records, qRec)
				return
			}

			synced, _ := eo.effects.Get(eo.swarmID, effectID)
			reconciledAt := time.Now().UTC()
			eo.mu.Lock()
			cur := eo.manifest.Effects[effectID]
			syncManifestRecordFromAdapter(&cur, synced, reconciledAt)
			cur.FenceGeneration = fence.Generation
			cur.FenceOwner = fence.Owner
			cur.ReconciledAt = &reconciledAt
			cur.ReceiptHash = computeExternalEffectReceiptHash(cur)
			eo.manifest.Effects[effectID] = cur
			_ = eo.persistManifestLocked()
			cp := cloneExternalEffectRecord(cur)
			eo.mu.Unlock()
			if recDest.executed.Load() {
				report.Replayed++
			}
			report.Confirmed++
			report.Records = append(report.Records, cp)
		}(id)
	}

	return report, nil
}

func (m *Manager) quarantineEffectAndAlert(ctx context.Context, eo *SwarmEffectOutbox, effectID, reason string) ExternalEffectRecord {
	now := time.Now().UTC()
	eo.mu.Lock()
	rec := eo.manifest.Effects[effectID]
	alreadyNotified := rec.QuarantineNotified
	rec.Phase = adapter.EffectPhaseQuarantined
	rec.Confirmed = false
	rec.ConfirmEvidence = ""
	rec.Reconcile = true
	rec.QuarantineReason = strings.TrimSpace(reason)
	rec.QuarantineNotified = true
	rec.ReconciledAt = &now
	rec.UpdatedAt = now
	appendPhaseHistory(&rec, adapter.EffectPhaseQuarantined)
	eo.manifest.Effects[effectID] = rec
	_ = eo.persistManifestLocked()
	cp := cloneExternalEffectRecord(rec)
	eo.mu.Unlock()

	if !alreadyNotified {
		evID := fmt.Sprintf("effect-quarantined-%s-%d", sanitizeName(effectID), now.UnixNano())
		summary := fmt.Sprintf("External effect %q (%s) quarantined: %s", cp.EffectID, cp.Namespace, truncateText(cp.QuarantineReason, 160))
		detail := fmt.Sprintf("effect_id=%s namespace=%s agreement_id=%s digest=%s attempts=%d reason=%s",
			cp.EffectID, cp.Namespace, cp.AgreementID, cp.Digest, cp.Attempts, cp.QuarantineReason)
		m.recordAttention(eo.swarmID, AttentionEvent{
			ID:        evID,
			Timestamp: now,
			GateID:    cp.AccordGateID,
			TaskName:  cp.TaskName,
			Kind:      "effect_quarantined",
			Summary:   summary,
			Detail:    detail,
			Pending:   true,
		})
		if ls, err := m.getLiveShallow(eo.swarmID); err == nil && ls != nil {
			if bb, bErr := ls.getOrInitBlackboard(); bErr == nil && bb != nil {
				hazardID := "hazard-effect-quarantine-" + shortDigest(nonEmpty(cp.Digest, cp.EffectID), 24)
				_, _ = bb.Put(BlackboardEntry{
					SwarmID:     eo.swarmID,
					ID:          hazardID,
					Kind:        BlackboardKindHazard,
					Domain:      "effect_outbox",
					Title:       fmt.Sprintf("Effect quarantined: %s (%s)", cp.EffectID, cp.Namespace),
					Body:        detail,
					Status:      BlackboardStatusOpen,
					EvidenceRef: cp.Digest,
					Author:      RoleCoordinator,
					CreatedAt:   now,
				})
			}
		}
	}
	return cp
}

// --- Accord Binding Fenced Actuation ---

// AccordActuationEffectID deterministically derives the stable EffectID for an
// Accord binding actuation from (accordID, head, winningCommitment).
func AccordActuationEffectID(accordID, head, winningCommitment string) string {
	sum := sha256.Sum256([]byte("nectere/accord-actuation/v1|" + strings.TrimSpace(accordID) + "|" + strings.TrimSpace(head) + "|" + strings.TrimSpace(winningCommitment)))
	return "accord-act-" + hex.EncodeToString(sum[:16])
}

// ActuateAccordBindingFenced idempotently executes a decided Accord's WinningBinding
// side effect through adapter.EffectAdapter keyed by (accordID, head, winningCommitment)
// under the swarm's DurableCoordinator fence so duplicate restarts never double-actuate.
func (m *Manager) ActuateAccordBindingFenced(ctx context.Context, req AccordBindingActuationRequest, fn AccordActuationHandler) (*ExternalEffectRecord, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	accordID := strings.TrimSpace(req.AccordID)
	head := strings.TrimSpace(req.Head)
	winningCommit := strings.TrimSpace(req.WinningCommitment)
	if winningCommit == "" && req.Binding != nil {
		winningCommit = strings.TrimSpace(req.Binding.Commitment())
	}
	if accordID == "" || head == "" || winningCommit == "" {
		return nil, errors.New("accord actuation requires non-empty accord_id, head, and winning_commitment")
	}
	effectID := AccordActuationEffectID(accordID, head, winningCommit)
	payloadObj := struct {
		GateID            string             `json:"gate_id,omitempty"`
		AccordID          string             `json:"accord_id"`
		Head              string             `json:"head"`
		WinningOptionID   string             `json:"winning_option_id,omitempty"`
		WinningCommitment string             `json:"winning_commitment"`
		Binding           *nex.OptionBinding `json:"binding,omitempty"`
		Extra             json.RawMessage    `json:"extra,omitempty"`
	}{
		GateID:            sanitizeName(req.GateID),
		AccordID:          accordID,
		Head:              head,
		WinningOptionID:   strings.TrimSpace(req.WinningOptionID),
		WinningCommitment: winningCommit,
		Binding:           req.Binding,
		Extra:             req.Payload,
	}
	payloadRaw, err := json.Marshal(payloadObj)
	if err != nil {
		return nil, fmt.Errorf("marshal accord actuation payload: %w", err)
	}

	if fn != nil {
		m.effects.mu.Lock()
		m.effects.inFlightActFns[effectID] = fn
		m.effects.mu.Unlock()
		defer func() {
			m.effects.mu.Lock()
			delete(m.effects.inFlightActFns, effectID)
			m.effects.mu.Unlock()
		}()
	}

	intended, err := m.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID:           req.SwarmID,
		EffectID:          effectID,
		Namespace:         EffectNamespaceAccordActuation,
		Action:            "actuate_accord_binding",
		AgreementID:       accordID,
		AccordGateID:      sanitizeName(req.GateID),
		AccordID:          accordID,
		AccordHead:        head,
		WinningOptionID:   strings.TrimSpace(req.WinningOptionID),
		WinningCommitment: winningCommit,
		IdempotencyKey:    effectID,
		Payload:           payloadRaw,
		Evidence:          head + ":" + winningCommit,
	})
	if err != nil {
		return nil, err
	}
	if intended.Confirmed && intended.Phase == adapter.EffectPhaseConfirmed {
		return intended, nil
	}
	return m.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{
		SwarmID:   req.SwarmID,
		EffectID:  effectID,
		Namespace: EffectNamespaceAccordActuation,
	})
}

func (m *Manager) actuateResolvedAccordOnResolve(swarmID, gateID, accordID, head, winningOptionID, winningCommitment string, binding *nex.OptionBinding) {
	if m == nil || m.effects == nil || binding == nil || accordID == "" || head == "" {
		return
	}
	if winningCommitment == "" {
		winningCommitment = binding.Commitment()
	}
	if winningCommitment == "" {
		return
	}
	_, _ = m.ActuateAccordBindingFenced(context.Background(), AccordBindingActuationRequest{
		SwarmID:           swarmID,
		GateID:            gateID,
		AccordID:          accordID,
		Head:              head,
		WinningOptionID:   winningOptionID,
		WinningCommitment: winningCommitment,
		Binding:           binding,
	}, nil)
}

// --- Coordinator Epoch & Signed adapter.Outbox Helpers ---

// ActiveSwarmFence returns the active DurableCoordinator Fence for swarmID.
func (m *Manager) ActiveSwarmFence(swarmID string) (adapter.Fence, error) {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return adapter.Fence{}, err
	}
	return eo.ActiveFence()
}

// RotateSwarmFenceEpoch seals the current generation via EpochSealer +
// Outbox.SealAdmission and activates newOwner at generation+1.
func (m *Manager) RotateSwarmFenceEpoch(ctx context.Context, swarmID, newOwner string) (adapter.Fence, error) {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return adapter.Fence{}, err
	}
	return eo.RotateEpoch(ctx, newOwner)
}

// EnqueueSignedOutboxItem persists a signed Nexum Agreement/Protocol/Accord command
// into the swarm's AEAD-encrypted adapter.Outbox vault.
func (m *Manager) EnqueueSignedOutboxItem(ctx context.Context, swarmID string, item adapter.OutboundItem) error {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return err
	}
	if item.Version == 0 {
		item.Version = adapter.Version
	}
	if item.Tenant == "" {
		item.Tenant = eo.swarmID
	}
	if item.CreatedAt.IsZero() {
		item.CreatedAt = time.Now().UTC()
	}
	return eo.outbox.Enqueue(item)
}

// ReconcileSignedOutboxItem replays an exact persisted signed command against auth.
func (m *Manager) ReconcileSignedOutboxItem(ctx context.Context, swarmID, operationID string, auth adapter.Authority) (adapter.AuthenticatedResponse, error) {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return adapter.AuthenticatedResponse{}, err
	}
	return eo.outbox.Reconcile(eo.swarmID, operationID, auth)
}

// RecordSignedOutboxVerified verifies and persists an authority-signed response
// onto the swarm's AEAD adapter.Outbox.
func (m *Manager) RecordSignedOutboxVerified(ctx context.Context, swarmID, operationID string, resp adapter.AuthenticatedResponse, authority nex.Public, sig []byte) error {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return err
	}
	return eo.outbox.RecordVerified(eo.swarmID, operationID, resp, authority, sig)
}

// OutboxAdmissionStatus returns the persisted admission.gate state and generation
// of swarmID's adapter.Outbox.
func (m *Manager) OutboxAdmissionStatus(swarmID string) (bool, uint64, error) {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return true, 0, err
	}
	return eo.outbox.AdmissionSealed()
}

// --- Built-in Capability-Fenced Destinations ---

// 1. blackboard destination (durably idempotent via deterministic entry ID).
type blackboardEffectDestination struct {
	mgr *Manager
}

var _ adapter.EffectDestination = (*blackboardEffectDestination)(nil)

func (d *blackboardEffectDestination) Namespace() string       { return EffectNamespaceBlackboard }
func (d *blackboardEffectDestination) DurableIdempotent() bool { return true }

type blackboardEffectPayload struct {
	Kind         string   `json:"kind,omitempty"`
	Domain       string   `json:"domain,omitempty"`
	Title        string   `json:"title,omitempty"`
	Body         string   `json:"body,omitempty"`
	Files        []string `json:"files,omitempty"`
	Status       string   `json:"status,omitempty"`
	SupersedesID string   `json:"supersedes_id,omitempty"`
	EvidenceRef  string   `json:"evidence_ref,omitempty"`
	Author       string   `json:"author,omitempty"`
}

func blackboardEffectEntryID(digest string) string {
	return "eff-bb-" + shortDigest(digest, 24)
}

func (d *blackboardEffectDestination) Execute(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	ls, err := d.mgr.getLiveShallow(ref.Tenant)
	if err != nil {
		return adapter.OutcomeNotDispatched, err
	}
	bb, err := ls.getOrInitBlackboard()
	if err != nil {
		return adapter.OutcomeNotDispatched, err
	}
	entryID := blackboardEffectEntryID(ref.Digest)
	if entries, qErr := bb.Query(BlackboardQuery{}); qErr == nil {
		for _, existing := range entries {
			if existing.ID == entryID {
				return adapter.OutcomeConfirmed, nil
			}
		}
	}

	var p blackboardEffectPayload
	eo, _ := d.mgr.SwarmEffectOutbox(ref.Tenant)
	if eo != nil {
		eo.mu.Lock()
		rec := eo.manifest.Effects[ref.EffectID]
		eo.mu.Unlock()
		if len(rec.Payload) > 0 {
			_ = json.Unmarshal(rec.Payload, &p)
		}
		if p.Author == "" {
			p.Author = rec.RequestedBy
		}
	}
	kind := strings.ToLower(strings.TrimSpace(p.Kind))
	if kind == "" {
		kind = BlackboardKindFinding
	}
	if err := ValidateBlackboardKind(kind); err != nil {
		return adapter.OutcomeNotDispatched, fmt.Errorf("%w: %v", adapter.ErrEffectRejected, err)
	}
	status := strings.ToLower(strings.TrimSpace(p.Status))
	if status == "" {
		status = BlackboardStatusOpen
	}
	if err := ValidateBlackboardStatus(status); err != nil {
		return adapter.OutcomeNotDispatched, fmt.Errorf("%w: %v", adapter.ErrEffectRejected, err)
	}
	domain := nonEmpty(strings.TrimSpace(p.Domain), "external_effect")
	title := nonEmpty(strings.TrimSpace(p.Title), fmt.Sprintf("External effect %s", ref.EffectID))
	body := nonEmpty(p.Body, fmt.Sprintf("Confirmed fenced effect %s (agreement=%s, digest=%s, fence_gen=%d)", ref.EffectID, ref.AgreementID, shortDigest(ref.Digest, 16), fence.Generation))
	author := nonEmpty(strings.TrimSpace(p.Author), RoleCoordinator)
	evRef := nonEmpty(strings.TrimSpace(p.EvidenceRef), ref.Digest)

	_, err = bb.Put(BlackboardEntry{
		SwarmID:      ref.Tenant,
		ID:           entryID,
		Kind:         kind,
		Domain:       domain,
		Files:        p.Files,
		Title:        title,
		Body:         body,
		Status:       status,
		SupersedesID: strings.TrimSpace(p.SupersedesID),
		EvidenceRef:  evRef,
		Author:       author,
		CreatedAt:    time.Now().UTC(),
	})
	if errors.Is(err, ErrDuplicateBlackboardID) {
		return adapter.OutcomeConfirmed, nil
	}
	if err != nil {
		return adapter.OutcomeNotDispatched, err
	}
	return adapter.OutcomeConfirmed, nil
}

func (d *blackboardEffectDestination) Query(ref adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
	ls, err := d.mgr.getLiveShallow(ref.Tenant)
	if err != nil {
		return adapter.OutcomeUnknown, err
	}
	bb, err := ls.getOrInitBlackboard()
	if err != nil {
		return adapter.OutcomeUnknown, err
	}
	entryID := blackboardEffectEntryID(ref.Digest)
	entries, qErr := bb.Query(BlackboardQuery{})
	if qErr != nil {
		return adapter.OutcomeUnknown, qErr
	}
	for _, existing := range entries {
		if existing.ID == entryID {
			return adapter.OutcomeConfirmed, nil
		}
	}
	return adapter.OutcomeNotDispatched, nil
}

// 2. accord_actuation destination (durably idempotent via encrypted 0600 receipts file).
type accordActuationReceipt struct {
	EffectID          string    `json:"effect_id"`
	AccordID          string    `json:"accord_id"`
	Head              string    `json:"head"`
	WinningOptionID   string    `json:"winning_option_id,omitempty"`
	WinningCommitment string    `json:"winning_commitment"`
	Digest            string    `json:"digest"`
	FenceGeneration   uint64    `json:"fence_generation"`
	ConfirmedAt       time.Time `json:"confirmed_at"`
}

type accordActuationReceiptStore struct {
	Version  int                               `json:"version"`
	Receipts map[string]accordActuationReceipt `json:"receipts"` // keyed by ref.Digest
}

type accordActuationDestination struct {
	mgr *Manager
	mu  sync.Mutex
}

var _ adapter.EffectDestination = (*accordActuationDestination)(nil)

func (d *accordActuationDestination) Namespace() string       { return EffectNamespaceAccordActuation }
func (d *accordActuationDestination) DurableIdempotent() bool { return true }

func (d *accordActuationDestination) storePathAndAAD(swarmDir, swarmID string) (string, []byte) {
	return filepath.Join(swarmDir, "accord_actuations.enc"), []byte("nectere/accord-actuations/v1:" + swarmID)
}

func (d *accordActuationDestination) loadStoreLocked(swarmDir, swarmID string) (accordActuationReceiptStore, error) {
	st := accordActuationReceiptStore{
		Version:  effectReceiptVersion,
		Receipts: make(map[string]accordActuationReceipt),
	}
	path, aad := d.storePathAndAAD(swarmDir, swarmID)
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return st, nil
	}
	if err != nil {
		return st, err
	}
	if err := decryptVaultJSON(d.mgr.vaultKey, aad, raw, &st); err != nil {
		return st, err
	}
	if st.Receipts == nil {
		st.Receipts = make(map[string]accordActuationReceipt)
	}
	return st, nil
}

func (d *accordActuationDestination) saveStoreLocked(swarmDir, swarmID string, st accordActuationReceiptStore) error {
	st.Version = effectReceiptVersion
	path, aad := d.storePathAndAAD(swarmDir, swarmID)
	sealed, err := encryptVaultJSON(d.mgr.vaultKey, aad, st)
	if err != nil {
		return err
	}
	return atomicWriteFile0600(path, sealed)
}

func (d *accordActuationDestination) Execute(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	ls, err := d.mgr.getLiveShallow(ref.Tenant)
	if err != nil {
		return adapter.OutcomeNotDispatched, err
	}
	d.mu.Lock()
	st, err := d.loadStoreLocked(ls.dir, ref.Tenant)
	if err != nil {
		d.mu.Unlock()
		return adapter.OutcomeUnknown, err
	}
	if _, already := st.Receipts[ref.Digest]; already {
		d.mu.Unlock()
		return adapter.OutcomeConfirmed, nil
	}
	d.mu.Unlock()

	var act AccordBindingActuation
	act.EffectID = ref.EffectID
	act.SwarmID = ref.Tenant
	act.AccordID = ref.AgreementID
	act.Digest = ref.Digest
	act.FenceGeneration = fence.Generation

	if eo, eoErr := d.mgr.SwarmEffectOutbox(ref.Tenant); eoErr == nil && eo != nil {
		eo.mu.Lock()
		rec := eo.manifest.Effects[ref.EffectID]
		eo.mu.Unlock()
		act.GateID = rec.AccordGateID
		act.AccordID = nonEmpty(rec.AccordID, ref.AgreementID)
		act.Head = rec.AccordHead
		act.WinningOptionID = rec.WinningOptionID
		act.WinningCommitment = rec.WinningCommitment
		if len(rec.Payload) > 0 {
			var parsed struct {
				GateID            string             `json:"gate_id"`
				AccordID          string             `json:"accord_id"`
				Head              string             `json:"head"`
				WinningOptionID   string             `json:"winning_option_id"`
				WinningCommitment string             `json:"winning_commitment"`
				Binding           *nex.OptionBinding `json:"binding"`
			}
			if json.Unmarshal(rec.Payload, &parsed) == nil {
				act.GateID = nonEmpty(act.GateID, parsed.GateID)
				act.AccordID = nonEmpty(act.AccordID, parsed.AccordID)
				act.Head = nonEmpty(act.Head, parsed.Head)
				act.WinningOptionID = nonEmpty(act.WinningOptionID, parsed.WinningOptionID)
				act.WinningCommitment = nonEmpty(act.WinningCommitment, parsed.WinningCommitment)
				act.Binding = parsed.Binding
			}
		}
	}

	d.mgr.effects.mu.Lock()
	fn := d.mgr.effects.inFlightActFns[ref.EffectID]
	if fn == nil {
		fn = d.mgr.effects.accordActHandler
	}
	d.mgr.effects.mu.Unlock()

	if fn != nil {
		if err := fn(context.Background(), act); err != nil {
			if errors.Is(err, adapter.ErrEffectRejected) {
				return adapter.OutcomeNotDispatched, err
			}
			return adapter.OutcomeUnknown, err
		}
	}

	d.mu.Lock()
	st, err = d.loadStoreLocked(ls.dir, ref.Tenant)
	if err != nil {
		d.mu.Unlock()
		return adapter.OutcomeUnknown, err
	}
	st.Receipts[ref.Digest] = accordActuationReceipt{
		EffectID:          ref.EffectID,
		AccordID:          act.AccordID,
		Head:              act.Head,
		WinningOptionID:   act.WinningOptionID,
		WinningCommitment: act.WinningCommitment,
		Digest:            ref.Digest,
		FenceGeneration:   fence.Generation,
		ConfirmedAt:       time.Now().UTC(),
	}
	saveErr := d.saveStoreLocked(ls.dir, ref.Tenant, st)
	d.mu.Unlock()
	if saveErr != nil {
		return adapter.OutcomeUnknown, saveErr
	}
	return adapter.OutcomeConfirmed, nil
}

func (d *accordActuationDestination) Query(ref adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
	ls, err := d.mgr.getLiveShallow(ref.Tenant)
	if err != nil {
		return adapter.OutcomeUnknown, err
	}
	d.mu.Lock()
	st, err := d.loadStoreLocked(ls.dir, ref.Tenant)
	d.mu.Unlock()
	if err != nil {
		return adapter.OutcomeUnknown, err
	}
	if _, ok := st.Receipts[ref.Digest]; ok {
		return adapter.OutcomeConfirmed, nil
	}
	return adapter.OutcomeNotDispatched, nil
}

// 3. comlink_dispatch destination (fenced remote dispatch with encrypted receipt ledger).
type comlinkDispatchReceipt struct {
	EffectID        string    `json:"effect_id"`
	Digest          string    `json:"digest"`
	FenceGeneration uint64    `json:"fence_generation"`
	ConfirmedAt     time.Time `json:"confirmed_at"`
}

type comlinkDispatchReceiptStore struct {
	Version  int                               `json:"version"`
	Receipts map[string]comlinkDispatchReceipt `json:"receipts"`
}

type comlinkDispatchPayload struct {
	Op             string           `json:"op,omitempty"`
	Peer           string           `json:"peer,omitempty"`
	ParentSwarmID  string           `json:"parent_swarm_id,omitempty"`
	ParentTaskName string           `json:"parent_task_name,omitempty"`
	ChildSwarmID   string           `json:"child_swarm_id,omitempty"`
	MemberName     string           `json:"member_name,omitempty"`
	GateID         string           `json:"gate_id,omitempty"`
	Reason         string           `json:"reason,omitempty"`
	Entry          *BlackboardEntry `json:"entry,omitempty"`
	VotePayload    json.RawMessage  `json:"vote_payload,omitempty"`
}

type comlinkDispatchDestination struct {
	mgr *Manager
	mu  sync.Mutex
}

var _ adapter.EffectDestination = (*comlinkDispatchDestination)(nil)

func (d *comlinkDispatchDestination) Namespace() string { return EffectNamespaceComlinkDispatch }

// DurableIdempotent returns false so an unconfirmed remote Comlink dispatch whose
// transport outcome was lost is NEVER blindly double-sent; reconciliation queries
// durable receipts (or ComlinkEffectHandler.Query) and quarantines ambiguous sends.
func (d *comlinkDispatchDestination) DurableIdempotent() bool { return false }

func (d *comlinkDispatchDestination) storePathAndAAD(swarmDir, swarmID string) (string, []byte) {
	return filepath.Join(swarmDir, "comlink_dispatches.enc"), []byte("nectere/comlink-dispatches/v1:" + swarmID)
}

func (d *comlinkDispatchDestination) loadStoreLocked(swarmDir, swarmID string) (comlinkDispatchReceiptStore, error) {
	st := comlinkDispatchReceiptStore{
		Version:  effectReceiptVersion,
		Receipts: make(map[string]comlinkDispatchReceipt),
	}
	path, aad := d.storePathAndAAD(swarmDir, swarmID)
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return st, nil
	}
	if err != nil {
		return st, err
	}
	if err := decryptVaultJSON(d.mgr.vaultKey, aad, raw, &st); err != nil {
		return st, err
	}
	if st.Receipts == nil {
		st.Receipts = make(map[string]comlinkDispatchReceipt)
	}
	return st, nil
}

func (d *comlinkDispatchDestination) saveStoreLocked(swarmDir, swarmID string, st comlinkDispatchReceiptStore) error {
	st.Version = effectReceiptVersion
	path, aad := d.storePathAndAAD(swarmDir, swarmID)
	sealed, err := encryptVaultJSON(d.mgr.vaultKey, aad, st)
	if err != nil {
		return err
	}
	return atomicWriteFile0600(path, sealed)
}

func (d *comlinkDispatchDestination) Execute(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	ls, err := d.mgr.getLiveShallow(ref.Tenant)
	if err != nil {
		return adapter.OutcomeNotDispatched, err
	}
	d.mu.Lock()
	st, err := d.loadStoreLocked(ls.dir, ref.Tenant)
	if err != nil {
		d.mu.Unlock()
		return adapter.OutcomeUnknown, err
	}
	if _, already := st.Receipts[ref.Digest]; already {
		d.mu.Unlock()
		return adapter.OutcomeConfirmed, nil
	}
	d.mu.Unlock()

	var payloadRaw json.RawMessage
	if eo, eoErr := d.mgr.SwarmEffectOutbox(ref.Tenant); eoErr == nil && eo != nil {
		eo.mu.Lock()
		payloadRaw = slices.Clone(eo.manifest.Effects[ref.EffectID].Payload)
		eo.mu.Unlock()
	}

	d.mgr.effects.mu.Lock()
	handler := d.mgr.effects.comlinkHandler
	d.mgr.effects.mu.Unlock()

	if handler != nil {
		outcome, hErr := handler.ExecuteComlinkEffect(context.Background(), ref.Tenant, payloadRaw, ref, fence)
		if hErr != nil || outcome != adapter.OutcomeConfirmed {
			return outcome, hErr
		}
	} else {
		var p comlinkDispatchPayload
		if len(payloadRaw) > 0 {
			if err := json.Unmarshal(payloadRaw, &p); err != nil {
				return adapter.OutcomeNotDispatched, fmt.Errorf("%w: invalid comlink_dispatch payload: %v", adapter.ErrEffectRejected, err)
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		var dispErr error
		switch strings.ToLower(strings.TrimSpace(p.Op)) {
		case "promote_blackboard":
			if p.Entry == nil {
				return adapter.OutcomeNotDispatched, fmt.Errorf("%w: promote_blackboard requires entry", adapter.ErrEffectRejected)
			}
			dispErr = d.mgr.PromoteBlackboardToRemoteParent(ctx, p.Peer, nonEmpty(p.ParentSwarmID, ref.Tenant), *p.Entry)
		case "prune_child_swarm":
			dispErr = d.mgr.PruneRemoteChildSwarm(ctx, p.Peer, nonEmpty(p.ParentSwarmID, ref.Tenant), p.ChildSwarmID, p.Reason)
		case "return_child_rollup":
			dispErr = d.mgr.ReturnRemoteChildRollup(ctx, p.Peer, nonEmpty(p.ParentSwarmID, ref.Tenant), p.ParentTaskName, p.ChildSwarmID)
		case "request_accord_vote":
			var vp any
			if len(p.VotePayload) > 0 {
				vp = p.VotePayload
			}
			dispErr = d.mgr.RequestRemoteAccordVote(ctx, p.Peer, ref.Tenant, p.MemberName, p.GateID, vp)
		default:
			if d.mgr.getFederationRawDispatcher() == nil {
				return adapter.OutcomeNotDispatched, ErrRemoteParentUnsupported
			}
			return adapter.OutcomeNotDispatched, fmt.Errorf("%w: unsupported comlink_dispatch op %q", adapter.ErrEffectRejected, p.Op)
		}
		if dispErr != nil {
			if errors.Is(dispErr, ErrRemoteParentUnsupported) {
				return adapter.OutcomeNotDispatched, dispErr
			}
			return adapter.OutcomeUnknown, dispErr
		}
	}

	d.mu.Lock()
	st, err = d.loadStoreLocked(ls.dir, ref.Tenant)
	if err != nil {
		d.mu.Unlock()
		return adapter.OutcomeUnknown, err
	}
	st.Receipts[ref.Digest] = comlinkDispatchReceipt{
		EffectID:        ref.EffectID,
		Digest:          ref.Digest,
		FenceGeneration: fence.Generation,
		ConfirmedAt:     time.Now().UTC(),
	}
	saveErr := d.saveStoreLocked(ls.dir, ref.Tenant, st)
	d.mu.Unlock()
	if saveErr != nil {
		return adapter.OutcomeUnknown, saveErr
	}
	return adapter.OutcomeConfirmed, nil
}

func (d *comlinkDispatchDestination) Query(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	ls, err := d.mgr.getLiveShallow(ref.Tenant)
	if err != nil {
		return adapter.OutcomeUnknown, err
	}
	d.mu.Lock()
	st, err := d.loadStoreLocked(ls.dir, ref.Tenant)
	d.mu.Unlock()
	if err != nil {
		return adapter.OutcomeUnknown, err
	}
	if _, ok := st.Receipts[ref.Digest]; ok {
		return adapter.OutcomeConfirmed, nil
	}
	d.mgr.effects.mu.Lock()
	handler := d.mgr.effects.comlinkHandler
	d.mgr.effects.mu.Unlock()
	if handler != nil {
		return handler.QueryComlinkEffect(context.Background(), ref.Tenant, ref, fence)
	}
	return adapter.OutcomeUnknown, nil
}

// --- Pure Helpers ---

func normalizeEffectNamespace(ns string) string {
	return strings.ToLower(strings.TrimSpace(ns))
}

func validateEffectID(id string) error {
	if len(id) < 1 || len(id) > 128 || strings.TrimSpace(id) != id || !utf8.ValidString(id) || strings.ContainsAny(id, "/\\\x00") {
		return adapter.ErrItem
	}
	return nil
}

func normalizeEffectPayload(raw json.RawMessage) (json.RawMessage, string, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		empty := json.RawMessage("{}")
		sum := sha256.Sum256(empty)
		return empty, hex.EncodeToString(sum[:]), nil
	}
	var parsed any
	if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
		// Treat plain non-JSON string safely as JSON string if caller passed raw text.
		quoted, mErr := json.Marshal(trimmed)
		if mErr != nil {
			return nil, "", err
		}
		sum := sha256.Sum256(quoted)
		return json.RawMessage(quoted), hex.EncodeToString(sum[:]), nil
	}
	canonical, err := json.Marshal(parsed)
	if err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(canonical)
	return json.RawMessage(canonical), hex.EncodeToString(sum[:]), nil
}

// DeriveExternalEffectID deterministically derives a valid 1..128 char EffectID.
func DeriveExternalEffectID(namespace, agreementID, idempotencyKey, action, target, payloadSHA256 string) string {
	ns := normalizeEffectNamespace(namespace)
	if key := strings.TrimSpace(idempotencyKey); key != "" {
		sum := sha256.Sum256([]byte("nectere/effect-id/v1|" + ns + "|idem|" + key))
		return "eff-" + hex.EncodeToString(sum[:16])
	}
	sum := sha256.Sum256([]byte("nectere/effect-id/v1|" + ns + "|" + strings.TrimSpace(agreementID) + "|" + strings.TrimSpace(action) + "|" + strings.TrimSpace(target) + "|" + payloadSHA256))
	return "eff-" + hex.EncodeToString(sum[:16])
}

func buildEffectEvidenceCommitment(namespace, action, target, accordHead, winningCommit, payloadSHA, extraEvidence string) string {
	raw, _ := json.Marshal(struct {
		Namespace         string `json:"namespace"`
		Action            string `json:"action,omitempty"`
		Target            string `json:"target,omitempty"`
		AccordHead        string `json:"accord_head,omitempty"`
		WinningCommitment string `json:"winning_commitment,omitempty"`
		PayloadSHA256     string `json:"payload_sha256"`
		Evidence          string `json:"evidence,omitempty"`
	}{
		Namespace:         namespace,
		Action:            strings.TrimSpace(action),
		Target:            strings.TrimSpace(target),
		AccordHead:        strings.TrimSpace(accordHead),
		WinningCommitment: strings.TrimSpace(winningCommit),
		PayloadSHA256:     payloadSHA,
		Evidence:          strings.TrimSpace(extraEvidence),
	})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func computeExternalEffectReceiptHash(rec ExternalEffectRecord) string {
	raw, _ := json.Marshal(struct {
		SwarmID         string `json:"swarm_id"`
		EffectID        string `json:"effect_id"`
		Namespace       string `json:"namespace"`
		Digest          string `json:"digest"`
		Phase           string `json:"phase"`
		ConfirmEvidence string `json:"confirm_evidence"`
		FenceGeneration uint64 `json:"fence_generation"`
	}{
		SwarmID:         rec.SwarmID,
		EffectID:        rec.EffectID,
		Namespace:       rec.Namespace,
		Digest:          rec.Digest,
		Phase:           rec.Phase,
		ConfirmEvidence: rec.ConfirmEvidence,
		FenceGeneration: rec.FenceGeneration,
	})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func syncManifestRecordFromAdapter(rec *ExternalEffectRecord, aRec adapter.EffectRecord, now time.Time) {
	if rec == nil {
		return
	}
	rec.Digest = nonEmpty(aRec.Digest, rec.Digest)
	rec.AdapterPhase = aRec.Phase
	rec.Attempts = aRec.Attempts
	if rec.Namespace == "" && aRec.Namespace != "" {
		rec.Namespace = aRec.Namespace
	}
	// Preserve explicit manifest quarantine once quarantined unless adapter confirms corruption.
	if rec.Phase == adapter.EffectPhaseQuarantined {
		rec.Confirmed = false
		rec.ConfirmEvidence = ""
		rec.Reconcile = true
		return
	}
	rec.Phase = aRec.Phase
	rec.Confirmed = aRec.Confirmed && aRec.Phase == adapter.EffectPhaseConfirmed
	rec.ConfirmEvidence = aRec.ConfirmEvidence
	rec.Reconcile = aRec.Reconcile
	appendPhaseHistory(rec, rec.Phase)
	if !now.IsZero() {
		rec.UpdatedAt = now
	}
}

func cloneAdapterFence(f adapter.Fence) adapter.Fence {
	return adapter.Fence{
		Version:    f.Version,
		Generation: f.Generation,
		Owner:      f.Owner,
		Token:      slices.Clone(f.Token),
	}
}

func shortDigest(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) <= n {
		return s
	}
	return s[:n]
}
