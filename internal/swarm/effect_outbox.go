package swarm

import (
	"cmp"
	"context"
	"crypto/cipher"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/adapter"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	EffectNamespaceBlackboard      = lifecycle.EffectNamespaceBlackboard
	EffectNamespaceAccordActuation = lifecycle.EffectNamespaceAccordActuation
	EffectNamespaceComlinkDispatch = lifecycle.EffectNamespaceComlinkDispatch
	EffectNamespaceWebhook         = lifecycle.EffectNamespaceWebhook
	EffectNamespaceCI              = lifecycle.EffectNamespaceCI
	EffectNamespaceRelease         = lifecycle.EffectNamespaceRelease
	EffectNamespaceGitPush         = lifecycle.EffectNamespaceGitPush

	EffectActionIntend    = lifecycle.EffectActionIntend
	EffectActionApply     = lifecycle.EffectActionApply
	EffectActionStatus    = lifecycle.EffectActionStatus
	EffectActionList      = lifecycle.EffectActionList
	EffectActionReconcile = lifecycle.EffectActionReconcile

	effectManifestVersion = 1
	effectReceiptVersion  = 1
)

var (
	ErrUnregisteredEffectNamespace  = lifecycle.ErrUnregisteredEffectNamespace
	ErrExternalEffectUnauthorized   = lifecycle.ErrExternalEffectUnauthorized
	ErrEffectQuarantined            = lifecycle.ErrEffectQuarantined
	ErrExternalCustodianUnavailable = lifecycle.ErrExternalCustodianUnavailable
	ErrExternalCustodianPolicy      = lifecycle.ErrExternalCustodianPolicy
	ErrExternalCustodianActionCard  = lifecycle.ErrExternalCustodianActionCard
	ErrActionCardRequired           = lifecycle.ErrActionCardRequired

	effectTmpSeq      atomic.Uint64
	vaultAEADCache    sync.Map
	vaultAEADCacheLen atomic.Int64
)

type ExternalEffectRecord = lifecycle.ExternalEffectRecord

func cloneExternalEffectRecord(r ExternalEffectRecord) ExternalEffectRecord {
	return lifecycle.CloneExternalEffectRecord(r)
}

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
	SourceTasks       []string              `json:"source_tasks,omitempty"`
	IdempotencyKey    string                `json:"idempotency_key,omitempty"`
	EffectType        string                `json:"effect_type,omitempty"`
	Target            string                `json:"target,omitempty"`
	Payload           json.RawMessage       `json:"payload,omitempty"`
	Evidence          string                `json:"evidence,omitempty"`
	DryRun            bool                  `json:"dry_run,omitempty"`
	OutboxItem        *adapter.OutboundItem `json:"-"`
}

type ApplyExternalEffectRequest struct {
	SwarmID      string         `json:"swarm_id"`
	CallerConvID string         `json:"caller_conv_id,omitempty"`
	EffectID     string         `json:"effect_id"`
	Namespace    string         `json:"namespace,omitempty"`
	Fence        *adapter.Fence `json:"-"`
}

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

type AccordActuationHandler func(ctx context.Context, act AccordBindingActuation) error

type ComlinkEffectHandler interface {
	ExecuteComlinkEffect(ctx context.Context, swarmID string, payload json.RawMessage, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error)
	QueryComlinkEffect(ctx context.Context, swarmID string, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error)
}

// ExternalCustodianPeer binds an effect namespace to an out-of-process remote
// custodian peer and expected policy hash without importing internal/comlinkbridge.
type ExternalCustodianPeer lifecycle.ExternalCustodianPeer

// DefaultExternalCustodianPeer builds an ExternalCustodianPeer with fail-closed
// ActionCard enforcement strictly on EffectNamespaceRelease.
func DefaultExternalCustodianPeer(namespace, peerID, expectedPolicyHash string) ExternalCustodianPeer {
	return ExternalCustodianPeer(lifecycle.DefaultExternalCustodianPeer(namespace, peerID, expectedPolicyHash))
}

type ExternalCustodianApplyRequest = lifecycle.ExternalCustodianApplyRequest

type ExternalCustodianApplyResult = lifecycle.ExternalCustodianApplyResult

type ExternalCustodian interface {
	ApplyEffect(ctx context.Context, req ExternalCustodianApplyRequest) (ExternalCustodianApplyResult, error)
}

func atomicBumpUint64(dst *atomic.Uint64, val uint64) {
	for cur := dst.Load(); val > cur; cur = dst.Load() {
		if dst.CompareAndSwap(cur, val) {
			return
		}
	}
}

type FuncEffectDestination struct {
	Space      string
	Idempotent bool
	ExecFn     func(adapter.EffectIntent, adapter.EffectRef, adapter.Fence) (adapter.DestinationOutcome, error)
	QueryFn    func(adapter.EffectRef, adapter.Fence) (adapter.DestinationOutcome, error)
	SealFn     func(context.Context, string, uint64) error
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
func (d *FuncEffectDestination) DurableIdempotent() bool { return d != nil && d.Idempotent }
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
	atomicBumpUint64(&d.lastSealed, generation)
	return nil
}
func (d *FuncEffectDestination) guardFence(fence adapter.Fence) error {
	if d == nil {
		return adapter.ErrItem
	}
	if s := d.lastSealed.Load(); s > 0 && fence.Generation <= s {
		return adapter.ErrFenced
	}
	return nil
}
func (d *FuncEffectDestination) Execute(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	if err := d.guardFence(fence); err != nil {
		return adapter.OutcomeUnknown, err
	}
	if d.ExecFn == nil {
		return adapter.OutcomeNotDispatched, errors.New("effect destination missing execute handler")
	}
	return d.ExecFn(intent, ref, fence)
}
func (d *FuncEffectDestination) Query(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	if err := d.guardFence(fence); err != nil {
		return adapter.OutcomeUnknown, err
	}
	if d.QueryFn == nil {
		return adapter.OutcomeUnknown, nil
	}
	return d.QueryFn(ref, fence)
}

type effectManagerState struct {
	mu               sync.Mutex
	ownerID          string
	outboxes         map[string]*SwarmEffectOutbox
	dests            map[string]adapter.EffectDestination
	extraSealer      adapter.EpochSealer
	accordActHandler AccordActuationHandler
	comlinkHandler   ComlinkEffectHandler
	inFlightActFns   map[string]AccordActuationHandler
	custodian        ExternalCustodian
	custodianPeers   map[string]ExternalCustodianPeer
}

func newEffectManagerState(m *Manager) *effectManagerState {
	var rnd [8]byte
	_, _ = rand.Read(rnd[:])
	return &effectManagerState{
		ownerID:        fmt.Sprintf("nectere-%d-%s", os.Getpid(), hex.EncodeToString(rnd[:])),
		outboxes:       make(map[string]*SwarmEffectOutbox),
		inFlightActFns: make(map[string]AccordActuationHandler),
		custodianPeers: make(map[string]ExternalCustodianPeer),
		dests: map[string]adapter.EffectDestination{
			EffectNamespaceBlackboard:      &blackboardEffectDestination{mgr: m},
			EffectNamespaceAccordActuation: newAccordActuationDestination(m),
			EffectNamespaceComlinkDispatch: newComlinkDispatchDestination(m),
		},
	}
}

type effectManifestPayload struct {
	Version          int                             `json:"version"`
	SwarmID          string                          `json:"swarm_id"`
	CheckpointHead   string                          `json:"checkpoint_head,omitempty"`
	ActiveGeneration uint64                          `json:"active_generation,omitempty"`
	SealedEpoch      uint64                          `json:"sealed_epoch,omitempty"`
	Effects          map[string]ExternalEffectRecord `json:"effects"`
	Order            []string                        `json:"order,omitempty"`
}

type effectLockEntry struct {
	mu   sync.Mutex
	refs int
}

// SwarmEffectOutbox owns one swarm's crash-safe EffectAdapter, AEAD Outbox,
// DurableCoordinator, EpochSealer, and encrypted manifest.
type SwarmEffectOutbox struct {
	swarmID, swarmDir, manifestPath string
	manifestAAD, vaultKey           []byte
	manifestAEAD                    cipher.AEAD
	mgr                             *Manager
	effects                         *adapter.EffectAdapter
	outbox                          *adapter.Outbox
	coord                           *adapter.DurableCoordinator
	sealer                          *swarmEpochSealer
	effectLocksMu                   sync.Mutex
	effectLocks                     map[string]*effectLockEntry
	mu                              sync.Mutex
	ownerID                         string
	activeFence                     adapter.Fence
	manifest                        effectManifestPayload
	closed                          bool
}

func (eo *SwarmEffectOutbox) lockEffect(effectID string) func() {
	eo.effectLocksMu.Lock()
	if eo.effectLocks == nil {
		eo.effectLocks = make(map[string]*effectLockEntry)
	}
	entry := eo.effectLocks[effectID]
	if entry == nil {
		entry = &effectLockEntry{}
		eo.effectLocks[effectID] = entry
	}
	entry.refs++
	eo.effectLocksMu.Unlock()
	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		eo.effectLocksMu.Lock()
		if entry.refs--; entry.refs == 0 && eo.effectLocks[effectID] == entry {
			delete(eo.effectLocks, effectID)
		}
		eo.effectLocksMu.Unlock()
	}
}

func (eo *SwarmEffectOutbox) Effects() *adapter.EffectAdapter          { return eo.effects }
func (eo *SwarmEffectOutbox) Outbox() *adapter.Outbox                  { return eo.outbox }
func (eo *SwarmEffectOutbox) Coordinator() *adapter.DurableCoordinator { return eo.coord }
func (eo *SwarmEffectOutbox) ActiveFence() (adapter.Fence, error) {
	if eo == nil || eo.coord == nil {
		return adapter.Fence{}, adapter.ErrFenced
	}
	return eo.coord.Current()
}
func (eo *SwarmEffectOutbox) SealedEpoch() uint64 { return eo.sealer.SealedGeneration() }
func (eo *SwarmEffectOutbox) SetEpochSealer(sealer adapter.EpochSealer) {
	if eo != nil && eo.sealer != nil {
		eo.sealer.mu.Lock()
		eo.sealer.extra = sealer
		eo.sealer.mu.Unlock()
	}
}

type swarmEpochSealer struct {
	eo     *SwarmEffectOutbox
	mu     sync.RWMutex
	extra  adapter.EpochSealer
	sealed atomic.Uint64
}

var _ adapter.EpochSealer = (*swarmEpochSealer)(nil)

func (s *swarmEpochSealer) SealedGeneration() uint64 {
	if s == nil {
		return 0
	}
	return s.sealed.Load()
}
func (s *swarmEpochSealer) IsGenerationSealed(gen uint64) bool {
	return s != nil && gen > 0 && gen <= s.sealed.Load()
}

func (s *swarmEpochSealer) SealFenceEpoch(ctx context.Context, scope string, generation uint64) error {
	if s == nil || s.eo == nil {
		return nil
	}
	ctx = cmp.Or(ctx, context.Background())
	if s.eo.outbox != nil {
		if err := s.eo.outbox.SealAdmission(generation); err != nil {
			return fmt.Errorf("seal outbox admission at gen %d: %w", generation, err)
		}
	}
	var sealers []adapter.EpochSealer
	if s.eo.mgr != nil && s.eo.mgr.effects != nil {
		s.eo.mgr.effects.mu.Lock()
		for _, dest := range s.eo.mgr.effects.dests {
			if ds, ok := dest.(adapter.EpochSealer); ok && ds != nil {
				sealers = append(sealers, ds)
			}
		}
		if s.eo.mgr.effects.extraSealer != nil {
			sealers = append(sealers, s.eo.mgr.effects.extraSealer)
		}
		s.eo.mgr.effects.mu.Unlock()
	}
	s.mu.RLock()
	if s.extra != nil {
		sealers = append(sealers, s.extra)
	}
	s.mu.RUnlock()
	for _, ds := range sealers {
		if err := ds.SealFenceEpoch(ctx, scope, generation); err != nil {
			return fmt.Errorf("seal epoch gen %d: %w", generation, err)
		}
	}
	atomicBumpUint64(&s.sealed, generation)
	s.eo.mu.Lock()
	if generation > s.eo.manifest.SealedEpoch {
		s.eo.manifest.SealedEpoch = generation
		_ = s.eo.persistManifestLocked()
	}
	s.eo.mu.Unlock()
	return nil
}

type fencedEffectDestination struct {
	inner    adapter.EffectDestination
	coord    *adapter.DurableCoordinator
	sealer   *swarmEpochSealer
	observe  bool
	executed atomic.Bool
	obsMu    sync.Mutex
	queried  bool
	queryOut adapter.DestinationOutcome
	queryErr error
}

var _ adapter.EffectDestination = (*fencedEffectDestination)(nil)

func (f *fencedEffectDestination) Namespace() string       { return f.inner.Namespace() }
func (f *fencedEffectDestination) DurableIdempotent() bool { return f.inner.DurableIdempotent() }

func (f *fencedEffectDestination) runAuthorized(fence adapter.Fence, fn func() (adapter.DestinationOutcome, error)) (adapter.DestinationOutcome, error) {
	if f.sealer != nil && f.sealer.IsGenerationSealed(fence.Generation) {
		return adapter.OutcomeUnknown, adapter.ErrFenced
	}
	if md, ok := f.inner.(*adapter.MemoryDestination); ok && md != nil && md.Guard == f.coord {
		if err := f.coord.Authorize(fence, func() error { return nil }); err != nil {
			return adapter.OutcomeUnknown, err
		}
		return fn()
	}
	var outcome adapter.DestinationOutcome
	var fnErr error
	if authErr := f.coord.Authorize(fence, func() error { outcome, fnErr = fn(); return nil }); authErr != nil {
		return adapter.OutcomeUnknown, authErr
	}
	return outcome, fnErr
}

func (f *fencedEffectDestination) Execute(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	if f.observe {
		f.executed.Store(true)
	}
	return f.runAuthorized(fence, func() (adapter.DestinationOutcome, error) { return f.inner.Execute(intent, ref, fence) })
}

func (f *fencedEffectDestination) Query(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	out, err := f.runAuthorized(fence, func() (adapter.DestinationOutcome, error) { return f.inner.Query(ref, fence) })
	if f.observe {
		f.obsMu.Lock()
		f.queried, f.queryOut, f.queryErr = true, out, err
		f.obsMu.Unlock()
	}
	return out, err
}

func (f *fencedEffectDestination) observedQuery() (adapter.DestinationOutcome, error, bool) {
	f.obsMu.Lock()
	defer f.obsMu.Unlock()
	return f.queryOut, f.queryErr, f.queried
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
	effects, err := adapter.OpenEffects(filepath.Join(swarmDir, "effects"), m.vaultKey)
	if err != nil {
		return nil, fmt.Errorf("adapter.OpenEffects(%s): %w", swarmID, err)
	}
	outbox, err := adapter.OpenOutbox(filepath.Join(swarmDir, "outbox"), m.vaultKey)
	if err != nil {
		return nil, fmt.Errorf("adapter.OpenOutbox(%s): %w", swarmID, err)
	}
	coord, err := adapter.OpenCoordinator(filepath.Join(swarmDir, "coordinator"), m.vaultKey)
	if err != nil {
		return nil, fmt.Errorf("adapter.OpenCoordinator(%s): %w", swarmID, err)
	}
	eo := &SwarmEffectOutbox{
		swarmID: swarmID, swarmDir: swarmDir,
		manifestPath: filepath.Join(swarmDir, "effects_manifest.enc"),
		manifestAAD:  []byte("nectere/effect-manifest/v1:" + swarmID),
		vaultKey:     slices.Clone(m.vaultKey), mgr: m, effects: effects, outbox: outbox, coord: coord, ownerID: ownerID,
		manifest: effectManifestPayload{Version: effectManifestVersion, SwarmID: swarmID, Effects: make(map[string]ExternalEffectRecord)},
	}
	eo.sealer = &swarmEpochSealer{eo: eo}
	eo.manifestAEAD, _ = getOrNewVaultAEAD(m.vaultKey)
	if err := eo.loadManifestLocked(); err != nil {
		return nil, err
	}
	if eo.manifest.SealedEpoch > 0 {
		atomicBumpUint64(&eo.sealer.sealed, eo.manifest.SealedEpoch)
	}
	coord.SetEpochSealer(swarmID, eo.sealer)
	if err := eo.ensureActiveFence(ctx, ownerID); err != nil {
		return nil, err
	}
	return eo, nil
}

func (eo *SwarmEffectOutbox) genCheckpoint(gen uint64) string {
	return lifecycle.GenerationCheckpointHead(eo.swarmID, gen)
}

func (eo *SwarmEffectOutbox) checkpointAndFenceActive(ctx context.Context, cur adapter.Fence, persistMissing bool) (string, error) {
	ctx = cmp.Or(ctx, context.Background())
	eo.mu.Lock()
	cpHead := cmp.Or(eo.manifest.CheckpointHead, eo.genCheckpoint(cur.Generation))
	changed := eo.manifest.CheckpointHead != cpHead
	eo.manifest.CheckpointHead = cpHead
	if persistMissing || changed {
		_ = eo.persistManifestLocked()
	}
	eo.mu.Unlock()
	if err := eo.coord.RecordCheckpoint(cpHead); err != nil {
		return cpHead, err
	}
	_, err := eo.coord.StopAndFenceContext(ctx, cur.Owner)
	return cpHead, err
}

func (eo *SwarmEffectOutbox) activateAndCommitFence(ownerID, cpHead, errCtx string) (adapter.Fence, error) {
	nextFence, err := eo.coord.Activate(ownerID, cpHead)
	if err != nil {
		if errCtx != "" {
			return adapter.Fence{}, fmt.Errorf("%s: %w", errCtx, err)
		}
		return adapter.Fence{}, err
	}
	return nextFence, eo.commitActivatedFence(nextFence)
}

func (eo *SwarmEffectOutbox) ensureActiveFence(ctx context.Context, ownerID string) error {
	ctx = cmp.Or(ctx, context.Background())
	if cur, err := eo.coord.Current(); err == nil {
		if cur.Owner == ownerID {
			eo.mu.Lock()
			eo.activeFence, eo.manifest.ActiveGeneration = cur, cur.Generation
			cpHead := cmp.Or(eo.manifest.CheckpointHead, eo.genCheckpoint(cur.Generation))
			if eo.manifest.CheckpointHead == "" {
				eo.manifest.CheckpointHead = cpHead
				_ = eo.persistManifestLocked()
			}
			eo.mu.Unlock()
			_ = eo.coord.RecordCheckpoint(cpHead)
			_ = eo.outbox.ResumeAdmission(cur.Generation)
			return nil
		}
		cpHead, fErr := eo.checkpointAndFenceActive(ctx, cur, true)
		if fErr != nil {
			return fmt.Errorf("checkpoint/fence prior owner %q: %w", cur.Owner, fErr)
		}
		_, err := eo.activateAndCommitFence(ownerID, cpHead, fmt.Sprintf("activate replacement owner %q", ownerID))
		return err
	}
	if hist, err := eo.coord.Historical(); err == nil {
		if eo.coord.ReadyForHandoff() != nil {
			if cErr := eo.coord.ConfirmFenceProofContext(ctx, hist.Owner); cErr != nil {
				return fmt.Errorf("confirm fence proof for prior owner %q: %w", hist.Owner, cErr)
			}
		}
		eo.mu.Lock()
		observedHead := cmp.Or(eo.manifest.CheckpointHead, eo.genCheckpoint(hist.Generation))
		eo.mu.Unlock()
		_, err := eo.activateAndCommitFence(ownerID, observedHead, fmt.Sprintf("activate owner %q after handoff", ownerID))
		return err
	}
	fence, err := eo.coord.Issue(ownerID)
	if err != nil {
		return fmt.Errorf("issue initial fence for %q: %w", ownerID, err)
	}
	return eo.commitActivatedFence(fence)
}

func (eo *SwarmEffectOutbox) commitActivatedFence(fence adapter.Fence) error {
	nextHead := eo.genCheckpoint(fence.Generation)
	if err := eo.coord.RecordCheckpoint(nextHead); err != nil {
		return fmt.Errorf("record checkpoint for gen %d: %w", fence.Generation, err)
	}
	if err := eo.outbox.ResumeAdmission(fence.Generation); err != nil {
		return fmt.Errorf("resume outbox admission at gen %d: %w", fence.Generation, err)
	}
	eo.mu.Lock()
	eo.ownerID, eo.activeFence = fence.Owner, fence
	eo.manifest.ActiveGeneration, eo.manifest.CheckpointHead = fence.Generation, nextHead
	err := eo.persistManifestLocked()
	eo.mu.Unlock()
	return err
}

func (eo *SwarmEffectOutbox) RotateEpoch(ctx context.Context, newOwner string) (adapter.Fence, error) {
	if eo == nil || eo.coord == nil {
		return adapter.Fence{}, adapter.ErrFenced
	}
	if newOwner = strings.TrimSpace(newOwner); newOwner == "" {
		var rnd [4]byte
		_, _ = rand.Read(rnd[:])
		newOwner = "nectere-rot-" + hex.EncodeToString(rnd[:])
	}
	if err := validateEffectID(newOwner); err != nil {
		return adapter.Fence{}, err
	}
	cur, err := eo.coord.Current()
	if err != nil {
		return adapter.Fence{}, err
	}
	cpHead, err := eo.checkpointAndFenceActive(ctx, cur, true)
	if err != nil {
		return adapter.Fence{}, err
	}
	return eo.activateAndCommitFence(newOwner, cpHead, "")
}

func (eo *SwarmEffectOutbox) Close(ctx context.Context) error {
	if eo == nil {
		return nil
	}
	eo.mu.Lock()
	already := eo.closed
	eo.closed = true
	eo.mu.Unlock()
	if already || eo.coord == nil {
		return nil
	}
	if cur, err := eo.coord.Current(); err == nil {
		_, stopErr := eo.checkpointAndFenceActive(ctx, cur, false)
		return stopErr
	}
	return nil
}

// --- Deterministic Digest, Validation & Projection Helpers ---

func normalizeEffectNamespace(ns string) string { return lifecycle.NormalizeEffectNamespace(ns) }

// IsValidEffectNamespace reports whether ns names a recognized external effect namespace.
func IsValidEffectNamespace(ns string) bool { return lifecycle.IsValidEffectNamespace(ns) }

func validateEffectID(id string) error { return lifecycle.ValidateEffectID(id) }

func normalizeEffectPayload(raw json.RawMessage) (json.RawMessage, string, error) {
	return lifecycle.NormalizeEffectPayload(raw)
}

func DeriveExternalEffectID(namespace, agreementID, idempotencyKey, action, target, payloadSHA256 string) string {
	return lifecycle.DeriveExternalEffectID(namespace, agreementID, idempotencyKey, action, target, payloadSHA256)
}

func shortDigest(s string, n int) string { return lifecycle.ShortDigest(s, n) }
