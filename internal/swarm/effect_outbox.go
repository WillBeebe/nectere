package swarm

import (
	"bufio"
	"cmp"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/WillBeebe/nectere/internal/accordaction"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/adapter"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	EffectNamespaceBlackboard      = "blackboard"
	EffectNamespaceAccordActuation = "accord_actuation"
	EffectNamespaceComlinkDispatch = "comlink_dispatch"
	EffectNamespaceWebhook         = "webhook"
	EffectNamespaceCI              = "ci"
	EffectNamespaceRelease         = "release"
	EffectNamespaceGitPush         = "git_push"

	EffectActionIntend    = "intend"
	EffectActionApply     = "apply"
	EffectActionStatus    = "status"
	EffectActionList      = "list"
	EffectActionReconcile = "reconcile"

	effectManifestVersion = 1
	effectReceiptVersion  = 1
)

var (
	ErrUnregisteredEffectNamespace  = errors.New("effect outbox: unregistered destination namespace")
	ErrExternalEffectUnauthorized   = errors.New("effect outbox: caller unauthorized for external effects")
	ErrEffectQuarantined            = errors.New("effect outbox: effect is quarantined and requires operator intervention")
	ErrExternalCustodianUnavailable = errors.New("effect outbox: external custodian required but not configured")
	ErrExternalCustodianPolicy      = errors.New("effect outbox: invalid external custodian policy")
	ErrExternalCustodianActionCard  = errors.New("effect outbox: verified action card approval required for namespace")
	ErrActionCardRequired           = ErrExternalCustodianActionCard

	effectTmpSeq      atomic.Uint64
	vaultAEADCache    sync.Map
	vaultAEADCacheLen atomic.Int64
)

type ExternalEffectRecord struct {
	EffectID            string          `json:"effect_id"`
	SwarmID             string          `json:"swarm_id"`
	Namespace           string          `json:"namespace"`
	Action              string          `json:"action,omitempty"`
	AgreementID         string          `json:"agreement_id"`
	AccordGateID        string          `json:"accord_gate_id,omitempty"`
	AccordID            string          `json:"accord_id,omitempty"`
	AccordHead          string          `json:"accord_head,omitempty"`
	WinningOptionID     string          `json:"winning_option_id,omitempty"`
	WinningCommitment   string          `json:"winning_commitment,omitempty"`
	TaskName            string          `json:"task_name,omitempty"`
	IdempotencyKey      string          `json:"idempotency_key,omitempty"`
	EffectType          string          `json:"effect_type,omitempty"`
	Target              string          `json:"target,omitempty"`
	Payload             json.RawMessage `json:"payload,omitempty"`
	PayloadSHA256       string          `json:"payload_sha256,omitempty"`
	Evidence            string          `json:"evidence,omitempty"`
	Digest              string          `json:"digest"`
	Phase               string          `json:"phase"`
	AdapterPhase        string          `json:"adapter_phase,omitempty"`
	PhaseHistory        []string        `json:"phase_history,omitempty"`
	Attempts            int             `json:"attempts"`
	Confirmed           bool            `json:"confirmed"`
	ConfirmEvidence     string          `json:"confirm_evidence,omitempty"`
	Reconcile           bool            `json:"reconcile"`
	QuarantineReason    string          `json:"quarantine_reason,omitempty"`
	QuarantineNotified  bool            `json:"quarantine_notified,omitempty"`
	FenceGeneration     uint64          `json:"fence_generation,omitempty"`
	FenceOwner          string          `json:"fence_owner,omitempty"`
	OutboxOperationID   string          `json:"outbox_operation_id,omitempty"`
	ReceiptHash         string          `json:"receipt_hash,omitempty"`
	CheckpointHead      string          `json:"checkpoint_head,omitempty"`
	CustodianPeerID     string          `json:"custodian_peer_id,omitempty"`
	CustodianPolicyHash string          `json:"custodian_policy_hash,omitempty"`
	ExternalReceiptID   string          `json:"external_receipt_id,omitempty"`
	CustodianReceiptSig string          `json:"custodian_receipt_sig,omitempty"`
	ActionCardVerified  bool            `json:"action_card_verified,omitempty"`
	RequestedBy         string          `json:"requested_by,omitempty"`
	DryRun              bool            `json:"dry_run,omitempty"`
	CreatedAt           time.Time       `json:"created_at"`
	UpdatedAt           time.Time       `json:"updated_at"`
	ReconciledAt        *time.Time      `json:"reconciled_at,omitempty"`
}

func cloneExternalEffectRecord(r ExternalEffectRecord) ExternalEffectRecord {
	cp := r
	cp.Payload, cp.PhaseHistory = slices.Clone(r.Payload), slices.Clone(r.PhaseHistory)
	if r.ReconciledAt != nil {
		t := *r.ReconciledAt
		cp.ReconciledAt = &t
	}
	return cp
}

func appendPhaseHistory(rec *ExternalEffectRecord, phase string) {
	if rec != nil && phase != "" && (len(rec.PhaseHistory) == 0 || rec.PhaseHistory[len(rec.PhaseHistory)-1] != phase) {
		rec.PhaseHistory = append(rec.PhaseHistory, phase)
	}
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
type ExternalCustodianPeer struct {
	PeerID             string `json:"peer_id"`
	ExpectedPolicyHash string `json:"expected_policy_hash"`
	RequireActionCard  bool   `json:"require_action_card"`
}

// DefaultExternalCustodianPeer builds an ExternalCustodianPeer with fail-closed
// ActionCard enforcement strictly on EffectNamespaceRelease.
func DefaultExternalCustodianPeer(namespace, peerID, expectedPolicyHash string) ExternalCustodianPeer {
	ns := normalizeEffectNamespace(namespace)
	return ExternalCustodianPeer{
		PeerID:             strings.TrimSpace(peerID),
		ExpectedPolicyHash: strings.TrimSpace(expectedPolicyHash),
		RequireActionCard:  ns == EffectNamespaceRelease,
	}
}

type ExternalCustodianApplyRequest struct {
	SwarmID            string         `json:"swarm_id"`
	EffectID           string         `json:"effect_id"`
	Namespace          string         `json:"namespace"`
	IdempotencyKey     string         `json:"idempotency_key,omitempty"`
	PeerID             string         `json:"peer_id"`
	ExpectedPolicyHash string         `json:"expected_policy_hash"`
	RequireActionCard  bool           `json:"require_action_card"`
	EffectType         string         `json:"effect_type,omitempty"`
	Target             string         `json:"target,omitempty"`
	Payload            map[string]any `json:"payload,omitempty"`
	FenceGeneration    uint64         `json:"fence_generation,omitempty"`
	FenceOwner         string         `json:"fence_owner,omitempty"`
	Digest             string         `json:"digest,omitempty"`
}

type ExternalCustodianApplyResult struct {
	Confirmed          bool           `json:"confirmed"`
	CustodianPeerID    string         `json:"custodian_peer_id,omitempty"`
	PolicyHash         string         `json:"policy_hash,omitempty"`
	ExternalReceiptID  string         `json:"external_receipt_id,omitempty"`
	ReceiptSignature   string         `json:"receipt_signature,omitempty"`
	PayloadSHA256      string         `json:"payload_sha256,omitempty"`
	ActionCardVerified bool           `json:"action_card_verified,omitempty"`
	Output             map[string]any `json:"output,omitempty"`
}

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
	return fmt.Sprintf("checkpoint:%s:g%d", eo.swarmID, gen)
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

// --- Encrypted 0600 Vault, Atomic Stream Writer & Receipt Store ---

func getOrNewVaultAEAD(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, adapter.ErrStorageKey
	}
	digest := sha256.Sum256(key)
	if cached, ok := vaultAEADCache.Load(digest); ok {
		return cached.(cipher.AEAD), nil
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	if vaultAEADCacheLen.Load() >= 512 {
		vaultAEADCache.Range(func(k, _ any) bool { vaultAEADCache.Delete(k); return true })
		vaultAEADCacheLen.Store(0)
	}
	actual, loaded := vaultAEADCache.LoadOrStore(digest, gcm)
	if !loaded {
		vaultAEADCacheLen.Add(1)
	}
	return actual.(cipher.AEAD), nil
}

func readSealedVaultJSON(gcm cipher.AEAD, key, aad []byte, path string, dest any) (bool, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if gcm == nil {
		if gcm, err = getOrNewVaultAEAD(key); err != nil {
			return true, err
		}
	}
	if len(raw) < gcm.NonceSize()+gcm.Overhead() {
		return true, adapter.ErrCorrupt
	}
	plain, err := gcm.Open(nil, raw[:gcm.NonceSize()], raw[gcm.NonceSize():], aad)
	if err != nil {
		return true, fmt.Errorf("%w: %v", adapter.ErrCorrupt, err)
	}
	defer clear(plain)
	if err := json.Unmarshal(plain, dest); err != nil {
		return true, fmt.Errorf("%w: %v", adapter.ErrCorrupt, err)
	}
	return true, nil
}

func writeSealedVaultJSON(gcm cipher.AEAD, key, aad []byte, path string, src any) error {
	var err error
	if gcm == nil {
		if gcm, err = getOrNewVaultAEAD(key); err != nil {
			return err
		}
	}
	plain, err := json.Marshal(src)
	if err != nil {
		return err
	}
	defer clear(plain)
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return err
	}
	blob := gcm.Seal(nonce, nonce, plain, aad)
	return atomicWriteStream0600(path, &effectTmpSeq, func(w io.Writer) error {
		bw := bufio.NewWriterSize(w, max(4096, len(blob)))
		if _, err := bw.Write(blob); err != nil {
			return err
		}
		return bw.Flush()
	})
}

func atomicWriteStream0600(path string, seq *atomic.Uint64, writeFn func(io.Writer) error) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", path, os.Getpid(), seq.Add(1))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if err := writeFn(f); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	_ = os.Chmod(path, 0o600)
	return nil
}

func (eo *SwarmEffectOutbox) loadManifestLocked() error {
	var p effectManifestPayload
	exists, err := readSealedVaultJSON(eo.manifestAEAD, eo.vaultKey, eo.manifestAAD, eo.manifestPath, &p)
	if err != nil {
		return fmt.Errorf("load effect manifest: %w", err)
	}
	if !exists {
		return nil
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
	eo.manifest.Version, eo.manifest.SwarmID = effectManifestVersion, eo.swarmID
	if eo.manifest.Effects == nil {
		eo.manifest.Effects = make(map[string]ExternalEffectRecord)
	}
	return writeSealedVaultJSON(eo.manifestAEAD, eo.vaultKey, eo.manifestAAD, eo.manifestPath, eo.manifest)
}

func (eo *SwarmEffectOutbox) orderedEffectIDs() []string {
	eo.mu.Lock()
	defer eo.mu.Unlock()
	if len(eo.manifest.Order) > 0 {
		return slices.Clone(eo.manifest.Order)
	}
	return slices.Sorted(maps.Keys(eo.manifest.Effects))
}

func (eo *SwarmEffectOutbox) mutateRecord(effectID string, persist bool, fn func(*ExternalEffectRecord)) (ExternalEffectRecord, error) {
	eo.mu.Lock()
	defer eo.mu.Unlock()
	rec := eo.manifest.Effects[effectID]
	fn(&rec)
	eo.manifest.Effects[effectID] = rec
	if persist {
		if err := eo.persistManifestLocked(); err != nil {
			return cloneExternalEffectRecord(rec), err
		}
	}
	return cloneExternalEffectRecord(rec), nil
}

func (eo *SwarmEffectOutbox) manifestRecord(effectID string) ExternalEffectRecord {
	if eo == nil {
		return ExternalEffectRecord{}
	}
	eo.mu.Lock()
	defer eo.mu.Unlock()
	return eo.manifest.Effects[effectID]
}

func (eo *SwarmEffectOutbox) syncFromAdapterLocked(effectID string, aRec adapter.EffectRecord, now time.Time, forceReceipt bool) ExternalEffectRecord {
	cur := eo.manifest.Effects[effectID]
	syncManifestRecordFromAdapter(&cur, aRec, now)
	if cur.Confirmed {
		cur.DryRun = false
		if forceReceipt || cur.ReceiptHash == "" {
			cur.ReceiptHash = computeExternalEffectReceiptHash(cur)
		}
	}
	eo.manifest.Effects[effectID] = cur
	return cur
}

type receiptVaultPayload[T any] struct {
	Version  int          `json:"version"`
	Receipts map[string]T `json:"receipts"`
}

type encryptedReceiptStore[T any] struct {
	mgr       *Manager
	mu        sync.Mutex
	filename  string
	aadPrefix string
}

func (s *encryptedReceiptStore[T]) loadLocked(swarmDir, swarmID string) (receiptVaultPayload[T], error) {
	st := receiptVaultPayload[T]{Version: effectReceiptVersion, Receipts: make(map[string]T)}
	_, err := readSealedVaultJSON(nil, s.mgr.vaultKey, []byte(s.aadPrefix+swarmID), filepath.Join(swarmDir, s.filename), &st)
	if st.Receipts == nil {
		st.Receipts = make(map[string]T)
	}
	return st, err
}

func (s *encryptedReceiptStore[T]) has(swarmDir, swarmID, digest string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.loadLocked(swarmDir, swarmID)
	if err != nil {
		return false, err
	}
	_, ok := st.Receipts[digest]
	return ok, nil
}

func (s *encryptedReceiptStore[T]) queryOutcome(ref adapter.EffectRef) (adapter.DestinationOutcome, error) {
	ls, err := s.mgr.getLiveShallow(ref.Tenant)
	if err != nil {
		return adapter.OutcomeUnknown, err
	}
	ok, err := s.has(ls.dir, ref.Tenant, ref.Digest)
	if err != nil {
		return adapter.OutcomeUnknown, err
	}
	if ok {
		return adapter.OutcomeConfirmed, nil
	}
	return adapter.OutcomeNotDispatched, nil
}

func (s *encryptedReceiptStore[T]) executeIdempotent(ref adapter.EffectRef, run func() (adapter.DestinationOutcome, T, error)) (adapter.DestinationOutcome, error) {
	ls, err := s.mgr.getLiveShallow(ref.Tenant)
	if err != nil {
		return adapter.OutcomeNotDispatched, err
	}
	if ok, err := s.has(ls.dir, ref.Tenant, ref.Digest); err != nil {
		return adapter.OutcomeUnknown, err
	} else if ok {
		return adapter.OutcomeConfirmed, nil
	}
	outcome, rec, err := run()
	if err != nil || outcome != adapter.OutcomeConfirmed {
		return outcome, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.loadLocked(ls.dir, ref.Tenant)
	if err != nil {
		return adapter.OutcomeUnknown, err
	}
	st.Version, st.Receipts[ref.Digest] = effectReceiptVersion, rec
	if err := writeSealedVaultJSON(nil, s.mgr.vaultKey, []byte(s.aadPrefix+ref.Tenant), filepath.Join(ls.dir, s.filename), st); err != nil {
		return adapter.OutcomeUnknown, err
	}
	return adapter.OutcomeConfirmed, nil
}

// --- Manager Registry & Lifecycle Methods ---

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

func (m *Manager) UnregisterEffectDestination(namespace string) {
	if ns := normalizeEffectNamespace(namespace); ns != "" {
		m.withEffectsState(func(s *effectManagerState) { delete(s.dests, ns) })
	}
}

func (m *Manager) RegisteredEffectNamespaces() []string {
	var keys []string
	m.withEffectsState(func(s *effectManagerState) {
		seen := make(map[string]struct{}, len(s.dests)+len(s.custodianPeers))
		for k := range s.dests {
			seen[k] = struct{}{}
		}
		for k := range s.custodianPeers {
			seen[k] = struct{}{}
		}
		keys = slices.Sorted(maps.Keys(seen))
	})
	return keys
}

func (m *Manager) lookupEffectDestination(namespace string) (adapter.EffectDestination, bool) {
	ns := normalizeEffectNamespace(namespace)
	if m == nil || m.effects == nil || ns == "" {
		return nil, false
	}
	m.effects.mu.Lock()
	dest, ok := m.effects.dests[ns]
	m.effects.mu.Unlock()
	return dest, ok
}

func (m *Manager) withEffectsState(fn func(*effectManagerState)) {
	if m != nil && m.effects != nil {
		m.effects.mu.Lock()
		fn(m.effects)
		m.effects.mu.Unlock()
	}
}

func (m *Manager) SetEffectEpochSealer(sealer adapter.EpochSealer) {
	m.withEffectsState(func(s *effectManagerState) { s.extraSealer = sealer })
}
func (m *Manager) SetAccordActuationHandler(fn AccordActuationHandler) {
	m.withEffectsState(func(s *effectManagerState) { s.accordActHandler = fn })
}
func (m *Manager) SetComlinkEffectHandler(h ComlinkEffectHandler) {
	m.withEffectsState(func(s *effectManagerState) { s.comlinkHandler = h })
}

func (m *Manager) SetExternalCustodian(c ExternalCustodian) {
	m.withEffectsState(func(s *effectManagerState) { s.custodian = c })
}

func (m *Manager) externalCustodian() ExternalCustodian {
	if m == nil || m.effects == nil {
		return nil
	}
	m.effects.mu.Lock()
	c := m.effects.custodian
	m.effects.mu.Unlock()
	return c
}

func (m *Manager) SetExternalCustodianPeer(namespace string, peer ExternalCustodianPeer) error {
	if m == nil || m.effects == nil {
		return errors.New("swarm manager unavailable")
	}
	ns := normalizeEffectNamespace(namespace)
	if !IsValidEffectNamespace(ns) {
		return fmt.Errorf("%w: invalid namespace %q", ErrExternalCustodianPolicy, namespace)
	}
	peerID := strings.TrimSpace(peer.PeerID)
	if peerID == "" || len(peerID) > 256 || !utf8.ValidString(peerID) || strings.ContainsAny(peerID, "\r\n\x00") {
		return fmt.Errorf("%w: peer_id must be 1..256 valid characters", ErrExternalCustodianPolicy)
	}
	if !isValidLowerHex64(peer.ExpectedPolicyHash) {
		return fmt.Errorf("%w: expected_policy_hash must be 64-char lowercase hex", ErrExternalCustodianPolicy)
	}
	stored := ExternalCustodianPeer{
		PeerID:             peerID,
		ExpectedPolicyHash: peer.ExpectedPolicyHash,
		RequireActionCard:  peer.RequireActionCard || ns == EffectNamespaceRelease,
	}
	m.effects.mu.Lock()
	if m.effects.custodianPeers == nil {
		m.effects.custodianPeers = make(map[string]ExternalCustodianPeer)
	}
	m.effects.custodianPeers[ns] = stored
	m.effects.mu.Unlock()
	return nil
}

func (m *Manager) ClearExternalCustodianPeer(namespace string) {
	if ns := normalizeEffectNamespace(namespace); ns != "" {
		m.withEffectsState(func(s *effectManagerState) { delete(s.custodianPeers, ns) })
	}
}

func (m *Manager) GetExternalCustodianPeer(namespace string) (ExternalCustodianPeer, bool) {
	ns := normalizeEffectNamespace(namespace)
	if m == nil || m.effects == nil || ns == "" {
		return ExternalCustodianPeer{}, false
	}
	m.effects.mu.Lock()
	peer, ok := m.effects.custodianPeers[ns]
	m.effects.mu.Unlock()
	return peer, ok
}

func (m *Manager) SwarmEffectOutbox(swarmID string) (*SwarmEffectOutbox, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	if swarmID = strings.TrimSpace(swarmID); swarmID == "" {
		return nil, errors.New("swarm_id is required")
	}
	m.effects.mu.Lock()
	existing, ownerID := m.effects.outboxes[swarmID], m.effects.ownerID
	m.effects.mu.Unlock()
	if existing != nil {
		return existing, nil
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	eo, err := openSwarmEffectOutbox(context.Background(), m, ls.swarmID, ls.dir, ownerID)
	if err != nil {
		return nil, err
	}
	m.effects.mu.Lock()
	if existing = m.effects.outboxes[ls.swarmID]; existing != nil {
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
	var list []*SwarmEffectOutbox
	m.withEffectsState(func(s *effectManagerState) {
		list = slices.Collect(maps.Values(s.outboxes))
		clear(s.outboxes)
	})
	for _, eo := range list {
		if eo != nil {
			_ = eo.Close(context.Background())
		}
	}
}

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
		hasVault := slices.ContainsFunc([]string{"effects_manifest.enc", "effects", "coordinator", "outbox"}, func(rel string) bool {
			_, err := os.Stat(filepath.Join(ls.dir, rel))
			return err == nil
		})
		if hasVault {
			_, _ = m.reconcilePendingEffectsInternal(context.Background(), ls.swarmID, nil, "", true)
		}
	}
}

// --- Caller Capability Authorization & Core Effect Lifecycle ---

func (m *Manager) AuthorizeExternalEffectCaller(swarmID, callerConvID, action, namespace string) (string, error) {
	if m == nil {
		return "", errors.New("swarm manager unavailable")
	}
	if callerConvID = strings.TrimSpace(callerConvID); callerConvID == "" {
		return "", fmt.Errorf("%w: caller_conv_id is required", ErrExternalEffectUnauthorized)
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return "", err
	}
	ns := normalizeEffectNamespace(namespace)
	ls.mu.RLock()
	var member *MemberRecord
	coord := ls.aggregate.Hydrated() && (ls.aggregate.CoordinatorConvID() == callerConvID || (ls.aggregate.Lineage() != nil && slices.Contains(ls.aggregate.Lineage().LineageConvIDs, callerConvID)))
	if !coord && ls.aggregate.Hydrated() {
		for _, mem := range ls.aggregate.Members() {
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

func validateEnqueueAccordRef(ls *liveSwarm, req EnqueueExternalEffectRequest) (gateID, accordID, head, winOpt, winCommit string, err error) {
	gateID, accordID, head = sanitizeName(req.AccordGateID), strings.TrimSpace(req.AccordID), strings.TrimSpace(req.AccordHead)
	winOpt, winCommit = strings.TrimSpace(req.WinningOptionID), strings.TrimSpace(req.WinningCommitment)
	ns := normalizeEffectNamespace(cmp.Or(req.Namespace, req.EffectType))
	if gateID == "" && accordID == "" {
		if ns == EffectNamespaceAccordActuation || head != "" || winOpt != "" || winCommit != "" {
			err = errors.New("missing Accord identity")
		}
		return
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.aggregate.Hydrated() {
		err = errors.New("Accord state unavailable")
		return
	}
	arec := ls.aggregate.Accords().Record(gateID)
	if gateID == "" && accordID != "" {
		for _, cand := range ls.aggregate.Accords().Snapshot() {
			if cand != nil && cand.AccordID == accordID {
				arec, gateID = cand, cand.GateID
				break
			}
		}
	}
	if arec == nil || arec.Phase != nex.AccordPhaseDecided || arec.Outcome == nil || arec.Outcome.WinningBinding == nil {
		err = errors.New("verified decided Accord with a winning binding required")
		return
	}
	bind := func(got, want, field string, mismatch bool) (string, error) {
		if got == "" {
			return want, nil
		}
		if mismatch && want != "" && got != want {
			return "", fmt.Errorf("%s mismatch for gate %q: got %s want %s", field, gateID, got, want)
		}
		return got, nil
	}
	if accordID == "" {
		accordID = arec.AccordID
	} else if arec.AccordID != "" && accordID != arec.AccordID {
		return "", "", "", "", "", fmt.Errorf("accord_id %q does not match gate %q (%s)", accordID, gateID, arec.AccordID)
	}
	if head, err = bind(head, arec.Head, "accord_head", arec.Phase != nex.AccordPhaseOpen); err != nil {
		return "", "", "", "", "", err
	}
	if arec.Outcome != nil {
		if winOpt, err = bind(winOpt, arec.Outcome.WinningOptionID, "winning_option_id", true); err != nil {
			return "", "", "", "", "", err
		}
		if arec.Outcome.WinningBinding != nil {
			if winCommit, err = bind(winCommit, cmp.Or(arec.Outcome.WinningCommitment, arec.Outcome.WinningBinding.Commitment()), "winning_commitment", true); err != nil {
				return "", "", "", "", "", err
			}
		}
	}
	wb := arec.Outcome.WinningBinding
	if ns == EffectNamespaceAccordActuation {
		var data struct {
			GateID     string             `json:"gate_id"`
			AccordID   string             `json:"accord_id"`
			Head       string             `json:"head"`
			Option     string             `json:"winning_option_id"`
			Commitment string             `json:"winning_commitment"`
			Binding    *nex.OptionBinding `json:"binding"`
			Extra      json.RawMessage    `json:"extra"`
		}
		expectedID := AccordActuationEffectID(arec.AccordID, arec.Head, wb.Commitment())
		if json.Unmarshal(req.Payload, &data) != nil || data.Binding == nil ||
			nex.Hash(*data.Binding) != nex.Hash(*wb) || data.AccordID != arec.AccordID ||
			data.Head != arec.Head || data.Commitment != wb.Commitment() || data.Option != arec.Outcome.WinningOptionID ||
			(data.GateID != "" && data.GateID != gateID) || len(data.Extra) > 0 ||
			req.Target != "" || req.Action != "actuate_accord_binding" || req.EffectID != expectedID {
			err = errors.New("actuation payload differs from the signed winning binding")
			return
		}
	} else if err = accordaction.Verify(wb, ls.swarmID, ns, req.Action, req.Target, req.Payload); err != nil {
		return
	}

	return
}

// Historical intents are checked again immediately before any dispatch or replay.
func (m *Manager) verifyDurableAccordEffect(swarmID string, rec ExternalEffectRecord) error {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return err
	}
	_, _, _, _, _, err = validateEnqueueAccordRef(ls, EnqueueExternalEffectRequest{
		Namespace: rec.Namespace, Action: rec.Action, Target: rec.Target, Payload: rec.Payload,
		EffectID: rec.EffectID, AccordGateID: rec.AccordGateID, AccordID: rec.AccordID,
		AccordHead: rec.AccordHead, WinningCommitment: rec.WinningCommitment, WinningOptionID: rec.WinningOptionID,
	})
	return err
}

func (m *Manager) loadEffectForAction(swarmID, callerConvID, action, rawEffectID, nsOverride string, rejectQuarantined bool) (*SwarmEffectOutbox, ExternalEffectRecord, string, error) {
	if m == nil || m.effects == nil {
		return nil, ExternalEffectRecord{}, "", errors.New("swarm manager unavailable")
	}
	effectID := strings.TrimSpace(rawEffectID)
	if err := validateEffectID(effectID); err != nil {
		return nil, ExternalEffectRecord{}, "", fmt.Errorf("invalid effect_id %q: %w", rawEffectID, err)
	}
	reqNS := normalizeEffectNamespace(nsOverride)
	hasCaller := strings.TrimSpace(callerConvID) != ""
	if hasCaller {
		// Authorize caller BEFORE reading the manifest to prevent effectID existence oracles.
		if _, err := m.AuthorizeExternalEffectCaller(swarmID, callerConvID, action, reqNS); err != nil {
			return nil, ExternalEffectRecord{}, "", err
		}
	}
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return nil, ExternalEffectRecord{}, "", err
	}
	rec := eo.manifestRecord(effectID)
	if rec.EffectID == "" {
		return nil, ExternalEffectRecord{}, "", fmt.Errorf("%w: effect %q in swarm %q", adapter.ErrNotFound, effectID, swarmID)
	}
	ns := normalizeEffectNamespace(cmp.Or(reqNS, rec.Namespace))
	if reqNS != "" && rec.Namespace != "" && ns != rec.Namespace {
		return nil, ExternalEffectRecord{}, "", fmt.Errorf("%w: effect %q registered under namespace %q, got %q", adapter.ErrConflict, effectID, rec.Namespace, ns)
	}
	if hasCaller && rec.Namespace != "" && rec.Namespace != reqNS {
		if _, err := m.AuthorizeExternalEffectCaller(swarmID, callerConvID, action, rec.Namespace); err != nil {
			return nil, ExternalEffectRecord{}, "", err
		}
	}
	if rejectQuarantined && rec.Phase == adapter.EffectPhaseQuarantined {
		return nil, ExternalEffectRecord{}, "", fmt.Errorf("%w: effect %q (%s)", ErrEffectQuarantined, effectID, rec.QuarantineReason)
	}
	return eo, rec, ns, nil
}

func (m *Manager) EnqueueExternalEffect(ctx context.Context, req EnqueueExternalEffectRequest) (*ExternalEffectRecord, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	ns := normalizeEffectNamespace(cmp.Or(req.Namespace, req.EffectType))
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
	_, hasDest := m.lookupEffectDestination(ns)
	_, hasCustodian := m.GetExternalCustodianPeer(ns)
	if !hasDest && !hasCustodian {
		return nil, fmt.Errorf("%w: %q (registered: %v)", ErrUnregisteredEffectNamespace, ns, m.RegisteredEffectNamespaces())
	}
	ls, err := m.getLiveShallow(req.SwarmID)
	if err != nil {
		return nil, err
	}
	accordGateID, accordID, accordHead, winningOpt, winningCommit, err := validateEnqueueAccordRef(ls, req)
	if err != nil {
		return nil, err
	}
	agreementID := cmp.Or(strings.TrimSpace(req.AgreementID), accordID, accordGateID, ls.swarmID)
	if err := validateEffectID(agreementID); err != nil {
		return nil, fmt.Errorf("invalid agreement_id %q: %w", agreementID, err)
	}
	canonicalPayload, payloadSHA, err := normalizeEffectPayload(req.Payload)
	if err != nil {
		return nil, fmt.Errorf("invalid effect payload: %w", err)
	}
	effectID := cmp.Or(strings.TrimSpace(req.EffectID), DeriveExternalEffectID(ns, agreementID, req.IdempotencyKey, req.Action, req.Target, payloadSHA))
	if err := validateEffectID(effectID); err != nil {
		return nil, fmt.Errorf("invalid effect_id %q: %w", effectID, err)
	}
	evidence := sha256JSON(struct {
		Namespace         string `json:"namespace"`
		Action            string `json:"action,omitempty"`
		Target            string `json:"target,omitempty"`
		AccordHead        string `json:"accord_head,omitempty"`
		WinningCommitment string `json:"winning_commitment,omitempty"`
		PayloadSHA256     string `json:"payload_sha256"`
		Evidence          string `json:"evidence,omitempty"`
	}{ns, strings.TrimSpace(req.Action), strings.TrimSpace(req.Target), strings.TrimSpace(accordHead), strings.TrimSpace(winningCommit), payloadSHA, strings.TrimSpace(req.Evidence)})
	eo, err := m.SwarmEffectOutbox(ls.swarmID)
	if err != nil {
		return nil, err
	}
	if existing := eo.manifestRecord(effectID); existing.EffectID != "" {
		if existing.Phase == adapter.EffectPhaseQuarantined {
			return nil, fmt.Errorf("%w: effect %q (%s)", ErrEffectQuarantined, effectID, existing.QuarantineReason)
		}
		if existing.Namespace != "" && existing.Namespace != ns {
			return nil, fmt.Errorf("%w: effect %q bound to namespace %q, got %q", adapter.ErrConflict, effectID, existing.Namespace, ns)
		}
	}
	if err := eo.effects.Intend(adapter.EffectIntent{Tenant: ls.swarmID, EffectID: effectID, AgreementID: agreementID, Evidence: evidence}); err != nil {
		return nil, err
	}
	aRec, err := eo.effects.Get(ls.swarmID, effectID)
	if err != nil {
		return nil, err
	}
	var outboxOpID string
	if req.OutboxItem != nil {
		item := *req.OutboxItem
		item.Version, item.Tenant = cmp.Or(item.Version, adapter.Version), cmp.Or(item.Tenant, ls.swarmID)
		item.AgreementID, item.OperationID, item.Destination = cmp.Or(item.AgreementID, agreementID), cmp.Or(item.OperationID, effectID), cmp.Or(item.Destination, ns)
		if item.CreatedAt.IsZero() {
			item.CreatedAt = time.Now().UTC()
		}
		if err := eo.outbox.Enqueue(item); err != nil {
			return nil, fmt.Errorf("adapter.Outbox.Enqueue: %w", err)
		}
		outboxOpID = item.OperationID
	}
	now := time.Now().UTC()
	out, err := eo.mutateRecord(effectID, true, func(rec *ExternalEffectRecord) {
		if rec.EffectID == "" {
			*rec = ExternalEffectRecord{
				EffectID: effectID, SwarmID: ls.swarmID, Namespace: ns, Action: strings.TrimSpace(req.Action),
				AgreementID: agreementID, AccordGateID: accordGateID, AccordID: accordID, AccordHead: accordHead,
				WinningOptionID: winningOpt, WinningCommitment: winningCommit, TaskName: strings.TrimSpace(req.TaskName),
				IdempotencyKey: strings.TrimSpace(req.IdempotencyKey), EffectType: strings.TrimSpace(req.EffectType),
				Target: strings.TrimSpace(req.Target), Payload: canonicalPayload, PayloadSHA256: payloadSHA,
				Evidence: evidence, OutboxOperationID: outboxOpID, RequestedBy: requestedBy, DryRun: req.DryRun, CreatedAt: now,
			}
			eo.manifest.Order = append(eo.manifest.Order, effectID)
		} else if outboxOpID != "" && rec.OutboxOperationID == "" {
			rec.OutboxOperationID = outboxOpID
		}
		syncManifestRecordFromAdapter(rec, aRec, now)
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func resolveFenceOrCurrent(eo *SwarmEffectOutbox, override *adapter.Fence) (adapter.Fence, error) {
	if override != nil {
		return *override, nil
	}
	return eo.coord.Current()
}

type custodianEffectDestination struct {
	namespace string
	execFn    func(adapter.EffectIntent, adapter.EffectRef, adapter.Fence) (adapter.DestinationOutcome, error)
}

func (d *custodianEffectDestination) Namespace() string       { return d.namespace }
func (d *custodianEffectDestination) DurableIdempotent() bool { return true }
func (d *custodianEffectDestination) Execute(intent adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	return d.execFn(intent, ref, fence)
}
func (d *custodianEffectDestination) Query(_ adapter.EffectRef, _ adapter.Fence) (adapter.DestinationOutcome, error) {
	return adapter.OutcomeUnknown, nil
}

func buildExternalCustodianApplyRequest(swarmID, effectID, ns string, peer ExternalCustodianPeer, curRec, record ExternalEffectRecord, fence adapter.Fence) (ExternalCustodianApplyRequest, error) {
	var payloadMap map[string]any
	if len(curRec.Payload) > 0 {
		if err := json.Unmarshal(curRec.Payload, &payloadMap); err != nil {
			return ExternalCustodianApplyRequest{}, fmt.Errorf("%w: invalid custodian payload JSON object: %v", adapter.ErrEffectRejected, err)
		}
	}
	return ExternalCustodianApplyRequest{
		SwarmID:            swarmID,
		EffectID:           effectID,
		Namespace:          ns,
		IdempotencyKey:     curRec.IdempotencyKey,
		PeerID:             peer.PeerID,
		ExpectedPolicyHash: peer.ExpectedPolicyHash,
		RequireActionCard:  peer.RequireActionCard || ns == EffectNamespaceRelease,
		EffectType:         cmp.Or(curRec.EffectType, curRec.Action),
		Target:             curRec.Target,
		Payload:            payloadMap,
		FenceGeneration:    fence.Generation,
		FenceOwner:         fence.Owner,
		Digest:             cmp.Or(curRec.Digest, record.Digest),
	}, nil
}

func applyCustodianResultMetadata(rec *ExternalEffectRecord, peer ExternalCustodianPeer, res ExternalCustodianApplyResult) {
	if rec == nil {
		return
	}
	rec.CustodianPeerID = cmp.Or(strings.TrimSpace(res.CustodianPeerID), peer.PeerID)
	rec.ExternalReceiptID = strings.TrimSpace(res.ExternalReceiptID)
	rec.CustodianReceiptSig = strings.TrimSpace(res.ReceiptSignature)
	rec.ActionCardVerified = res.ActionCardVerified
	if rec.Phase == adapter.EffectPhaseConfirmed {
		rec.CustodianPolicyHash = cmp.Or(strings.TrimSpace(res.PolicyHash), peer.ExpectedPolicyHash)
		rec.ConfirmEvidence = "custodian:" + cmp.Or(rec.ExternalReceiptID, rec.CustodianPeerID, rec.Digest)
	} else {
		rec.CustodianPolicyHash = strings.TrimSpace(res.PolicyHash)
	}
}

func (m *Manager) ApplyExternalEffect(ctx context.Context, req ApplyExternalEffectRequest) (*ExternalEffectRecord, error) {
	ctx = cmp.Or(ctx, context.Background())
	eo, record, ns, err := m.loadEffectForAction(req.SwarmID, req.CallerConvID, EffectActionApply, req.EffectID, req.Namespace, true)
	if err != nil {
		return nil, err
	}
	effectID := strings.TrimSpace(req.EffectID)
	peer, hasCustodianPeer := m.GetExternalCustodianPeer(ns)
	var dest adapter.EffectDestination
	if !hasCustodianPeer {
		var ok bool
		dest, ok = m.lookupEffectDestination(ns)
		if !ok {
			return nil, fmt.Errorf("%w: %q", ErrUnregisteredEffectNamespace, ns)
		}
	}
	fence, err := resolveFenceOrCurrent(eo, req.Fence)
	if err != nil {
		return nil, err
	}
	unlock := eo.lockEffect(effectID)
	defer unlock()

	if aRec, gErr := eo.effects.Get(eo.swarmID, effectID); gErr == nil {
		if aRec.Phase == adapter.EffectPhaseQuarantined {
			return nil, fmt.Errorf("%w: effect %q quarantined by adapter", ErrEffectQuarantined, effectID)
		}
		if aRec.Phase == adapter.EffectPhaseConfirmed {
			out, _ := eo.mutateRecord(effectID, true, func(rec *ExternalEffectRecord) {
				*rec = eo.syncFromAdapterLocked(effectID, aRec, time.Now().UTC(), false)
			})
			return &out, nil
		}
	}

	if err := m.verifyDurableAccordEffect(eo.swarmID, record); err != nil {
		return nil, err
	}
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

	var (
		custodian    ExternalCustodian
		custodianReq ExternalCustodianApplyRequest
	)
	if hasCustodianPeer {
		custodian = m.externalCustodian()
		if custodian == nil {
			eo.mu.Unlock()
			return nil, ErrExternalCustodianUnavailable
		}
		var reqErr error
		custodianReq, reqErr = buildExternalCustodianApplyRequest(eo.swarmID, effectID, ns, peer, curRec, record, fence)
		if reqErr != nil {
			eo.mu.Unlock()
			return nil, reqErr
		}
	}

	curRec.Phase, curRec.Reconcile, curRec.DryRun, curRec.UpdatedAt = adapter.EffectPhaseDispatching, true, false, now
	curRec.FenceGeneration, curRec.FenceOwner = fence.Generation, fence.Owner
	if hasCustodianPeer {
		curRec.CustodianPeerID = peer.PeerID
	}
	appendPhaseHistory(&curRec, adapter.EffectPhaseDispatching)
	eo.manifest.Effects[effectID] = curRec
	eo.mu.Unlock()

	var (
		applyDest  = dest
		custRes    ExternalCustodianApplyResult
		custCalled bool
	)
	if hasCustodianPeer {
		applyDest = &custodianEffectDestination{
			namespace: ns,
			execFn: func(_ adapter.EffectIntent, _ adapter.EffectRef, f adapter.Fence) (adapter.DestinationOutcome, error) {
				custCalled = true
				reqCopy := custodianReq
				reqCopy.FenceGeneration = f.Generation
				reqCopy.FenceOwner = f.Owner
				res, cErr := custodian.ApplyEffect(ctx, reqCopy)
				custRes = res
				if cErr != nil {
					return adapter.OutcomeUnknown, cErr
				}
				if custodianReq.RequireActionCard && !res.ActionCardVerified {
					return adapter.OutcomeUnknown, ErrExternalCustodianActionCard
				}
				if res.PolicyHash != "" && res.PolicyHash != peer.ExpectedPolicyHash {
					return adapter.OutcomeUnknown, fmt.Errorf("%w: got %q want %q", ErrExternalCustodianPolicy, res.PolicyHash, peer.ExpectedPolicyHash)
				}
				if !res.Confirmed {
					return adapter.OutcomeUnknown, errors.New("effect outbox: external custodian did not confirm effect")
				}
				return adapter.OutcomeConfirmed, nil
			},
		}
	}

	applyErr := eo.effects.Apply(eo.swarmID, effectID, &fencedEffectDestination{inner: applyDest, coord: eo.coord, sealer: eo.sealer}, fence)
	aRec, getErr := eo.effects.Get(eo.swarmID, effectID)
	afterNow := time.Now().UTC()
	out, _ := eo.mutateRecord(effectID, applyErr != nil, func(updated *ExternalEffectRecord) {
		wasConfirmed := updated.Phase == adapter.EffectPhaseConfirmed && updated.Confirmed
		if getErr == nil {
			syncManifestRecordFromAdapter(updated, aRec, afterNow)
		} else if applyErr != nil && !wasConfirmed {
			updated.Phase, updated.Reconcile, updated.UpdatedAt = adapter.EffectPhaseUnknown, true, afterNow
			appendPhaseHistory(updated, adapter.EffectPhaseUnknown)
		}
		if !wasConfirmed {
			updated.FenceGeneration, updated.FenceOwner = fence.Generation, fence.Owner
		}
		if hasCustodianPeer && custCalled && !wasConfirmed {
			applyCustodianResultMetadata(updated, peer, custRes)
		}
		if updated.Phase == adapter.EffectPhaseConfirmed {
			updated.ReceiptHash = computeExternalEffectReceiptHash(*updated)
		} else {
			updated.Confirmed = false
			updated.ConfirmEvidence = ""
			updated.ReceiptHash = ""
		}
	})
	if applyErr != nil {
		return &out, applyErr
	}
	cpHead := fmt.Sprintf("effect:%s:%s", effectID, shortDigest(out.Digest, 16))
	cpErr := eo.coord.RecordCheckpoint(cpHead)
	eo.mu.Lock()
	if cpErr == nil {
		eo.manifest.CheckpointHead = cpHead
		if cur, ok := eo.manifest.Effects[effectID]; ok {
			cur.CheckpointHead = cpHead
			eo.manifest.Effects[effectID] = cur
			out = cloneExternalEffectRecord(cur)
		}
	}
	_ = eo.persistManifestLocked()
	eo.mu.Unlock()
	return &out, nil
}

func (m *Manager) RecordExternalEffectReceipt(ctx context.Context, req ExternalEffectReceiptRequest) (*ExternalEffectRecord, error) {
	eo, rec, _, err := m.loadEffectForAction(req.SwarmID, req.CallerConvID, EffectActionApply, req.EffectID, "", true)
	if err != nil {
		return nil, err
	}
	effectID := strings.TrimSpace(req.EffectID)
	if req.OutboxResponse != nil {
		opID := cmp.Or(strings.TrimSpace(req.OutboxOperationID), rec.OutboxOperationID, effectID)
		if err := eo.outbox.RecordVerified(eo.swarmID, opID, *req.OutboxResponse, req.OutboxAuthority, req.OutboxSignature); err != nil {
			return nil, fmt.Errorf("adapter.Outbox.RecordVerified: %w", err)
		}
	}
	out, err := eo.mutateRecord(effectID, true, func(cur *ExternalEffectRecord) {
		cur.ConfirmEvidence = cmp.Or(strings.TrimSpace(req.ConfirmEvidence), cur.ConfirmEvidence)
		cur.ReceiptHash, cur.UpdatedAt = cmp.Or(strings.TrimSpace(req.ReceiptHash), computeExternalEffectReceiptHash(*cur)), time.Now().UTC()
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func (m *Manager) GetExternalEffect(swarmID, callerConvID, effectID string) (*ExternalEffectRecord, error) {
	eo, rec, _, err := m.loadEffectForAction(swarmID, callerConvID, EffectActionStatus, effectID, "", false)
	if err != nil {
		return nil, err
	}
	effectID = strings.TrimSpace(effectID)
	if aRec, gErr := eo.effects.Get(eo.swarmID, effectID); gErr == nil {
		out, _ := eo.mutateRecord(effectID, false, func(cur *ExternalEffectRecord) { *cur = eo.syncFromAdapterLocked(effectID, aRec, cur.UpdatedAt, false) })
		return &out, nil
	}
	cp := cloneExternalEffectRecord(rec)
	return &cp, nil
}

func (m *Manager) ListExternalEffects(swarmID, callerConvID, namespace, phase string) ([]ExternalEffectRecord, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	nsFilter, phaseFilter := normalizeEffectNamespace(namespace), strings.ToLower(strings.TrimSpace(phase))
	if strings.TrimSpace(callerConvID) != "" {
		if _, err := m.AuthorizeExternalEffectCaller(swarmID, callerConvID, EffectActionList, nsFilter); err != nil {
			return nil, err
		}
	}
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return nil, err
	}
	var out []ExternalEffectRecord
	for _, id := range eo.orderedEffectIDs() {
		aRec, gErr := eo.effects.Get(eo.swarmID, id)
		eo.mu.Lock()
		rec, ok := eo.manifest.Effects[id]
		if ok && gErr == nil {
			rec = eo.syncFromAdapterLocked(id, aRec, rec.UpdatedAt, false)
		}
		cp := cloneExternalEffectRecord(rec)
		eo.mu.Unlock()
		if !ok || (nsFilter != "" && cp.Namespace != nsFilter) || (phaseFilter != "" && cp.Phase != phaseFilter) {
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

// --- Crash / Restart Reconciliation & Quarantine ---

func (m *Manager) ReconcilePendingEffects(ctx context.Context, swarmID string) (*ReconcileEffectsReport, error) {
	return m.reconcilePendingEffectsInternal(ctx, swarmID, nil, "", false)
}
func (m *Manager) ReconcilePendingEffectsForNamespace(ctx context.Context, swarmID, namespace string) (*ReconcileEffectsReport, error) {
	return m.reconcilePendingEffectsInternal(ctx, swarmID, nil, namespace, false)
}
func (m *Manager) ReconcilePendingEffectsWithFence(ctx context.Context, swarmID string, fence *adapter.Fence) (*ReconcileEffectsReport, error) {
	return m.reconcilePendingEffectsInternal(ctx, swarmID, fence, "", false)
}

func reconcileFailureReason(ns, effectID string, recDest *fencedEffectDestination, applyErr error) string {
	qOutcome, qErr, wasQueried := recDest.observedQuery()
	switch {
	case wasQueried && qErr != nil:
		return fmt.Sprintf("reconcile query failed for %s (%s): %v", effectID, ns, qErr)
	case wasQueried && qOutcome == adapter.OutcomeUnknown:
		return fmt.Sprintf("ambiguous destination outcome %q during crash reconciliation for %s (%s): %v", qOutcome, effectID, ns, applyErr)
	case recDest.executed.Load():
		return fmt.Sprintf("reconcile replay failed for %s (%s): %v", effectID, ns, applyErr)
	default:
		return fmt.Sprintf("reconcile failed for %s (%s): %v", effectID, ns, applyErr)
	}
}

func (m *Manager) reconcilePendingEffectsInternal(ctx context.Context, swarmID string, fenceOverride *adapter.Fence, namespaceFilter string, deferUnregistered bool) (*ReconcileEffectsReport, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	ctx, nsFilter := cmp.Or(ctx, context.Background()), normalizeEffectNamespace(namespaceFilter)
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return nil, err
	}
	fence, err := resolveFenceOrCurrent(eo, fenceOverride)
	if err != nil {
		return nil, err
	}
	report := &ReconcileEffectsReport{SwarmID: eo.swarmID, FenceGeneration: fence.Generation, FenceOwner: fence.Owner}
	for _, effectID := range eo.orderedEffectIDs() {
		unlock := eo.lockEffect(effectID)
		aRec, gErr := eo.effects.Get(eo.swarmID, effectID)
		now := time.Now().UTC()

		eo.mu.Lock()
		rec, exists := eo.manifest.Effects[effectID]
		if !exists || (nsFilter != "" && normalizeEffectNamespace(rec.Namespace) != nsFilter) {
			eo.mu.Unlock()
			unlock()
			continue
		}
		prevPhase := rec.Phase
		if gErr == nil {
			syncManifestRecordFromAdapter(&rec, aRec, now)
			eo.manifest.Effects[effectID] = rec
		}
		phase, ns := rec.Phase, rec.Namespace
		if (prevPhase == adapter.EffectPhaseIntended || prevPhase == adapter.EffectPhaseDispatching || prevPhase == adapter.EffectPhaseUnknown) && phase == adapter.EffectPhaseConfirmed {
			rec.DryRun, rec.ReconciledAt, rec.ReceiptHash = false, &now, computeExternalEffectReceiptHash(rec)
			eo.manifest.Effects[effectID] = rec
			_ = eo.persistManifestLocked()
			cp := cloneExternalEffectRecord(rec)
			eo.mu.Unlock()
			unlock()
			report.Checked++
			report.Confirmed++
			report.Records = append(report.Records, cp)
			continue
		}
		if prevPhase == adapter.EffectPhaseDispatching && phase == adapter.EffectPhaseIntended {
			_ = eo.persistManifestLocked()
			eo.mu.Unlock()
			unlock()
			continue
		}
		eo.mu.Unlock()

		if phase == adapter.EffectPhaseQuarantined {
			report.Checked++
			report.Quarantined++
			report.Records = append(report.Records, m.quarantineEffectAndAlert(eo, effectID, cmp.Or(rec.QuarantineReason, "quarantined by adapter vault normalization")))
			unlock()
			continue
		}
		if phase != adapter.EffectPhaseDispatching && phase != adapter.EffectPhaseUnknown {
			unlock()
			continue
		}
		report.Checked++

		if peer, hasPeer := m.GetExternalCustodianPeer(ns); hasPeer {
			if deferUnregistered {
				cp, _ := eo.mutateRecord(effectID, true, func(cur *ExternalEffectRecord) {
					if cur.Phase == adapter.EffectPhaseDispatching {
						cur.Phase = adapter.EffectPhaseUnknown
						appendPhaseHistory(cur, adapter.EffectPhaseUnknown)
					}
					cur.Reconcile, cur.UpdatedAt = true, now
				})
				report.Deferred++
				report.Records = append(report.Records, cp)
			} else {
				report.Quarantined++
				report.Records = append(report.Records, m.quarantineEffectAndAlert(eo, effectID, fmt.Sprintf("external custodian effect %s (%s) for peer %s requires remote custodian reconciliation", effectID, ns, peer.PeerID)))
			}
			unlock()
			continue
		}

		dest, ok := m.lookupEffectDestination(ns)
		if !ok {
			if deferUnregistered {
				cp, _ := eo.mutateRecord(effectID, true, func(cur *ExternalEffectRecord) {
					if cur.Phase == adapter.EffectPhaseDispatching {
						cur.Phase = adapter.EffectPhaseUnknown
						appendPhaseHistory(cur, adapter.EffectPhaseUnknown)
					}
					cur.Reconcile, cur.UpdatedAt = true, now
				})
				report.Deferred++
				report.Records = append(report.Records, cp)
			} else {
				report.Quarantined++
				report.Records = append(report.Records, m.quarantineEffectAndAlert(eo, effectID, fmt.Sprintf("unregistered destination namespace %q during reconciliation", ns)))
			}
			unlock()
			continue
		}

		if err := m.verifyDurableAccordEffect(eo.swarmID, rec); err != nil {
			report.Quarantined++
			report.Records = append(report.Records, m.quarantineEffectAndAlert(eo, effectID, err.Error()))
			unlock()
			continue
		}
		recDest := &fencedEffectDestination{inner: dest, coord: eo.coord, sealer: eo.sealer, observe: true}
		if applyErr := eo.effects.Apply(eo.swarmID, effectID, recDest, fence); applyErr != nil {
			report.Quarantined++
			report.Records = append(report.Records, m.quarantineEffectAndAlert(eo, effectID, reconcileFailureReason(ns, effectID, recDest, applyErr)))
			unlock()
			continue
		}
		synced, _ := eo.effects.Get(eo.swarmID, effectID)
		reconciledAt := time.Now().UTC()
		cp, _ := eo.mutateRecord(effectID, true, func(cur *ExternalEffectRecord) {
			*cur = eo.syncFromAdapterLocked(effectID, synced, reconciledAt, true)
			cur.FenceGeneration, cur.FenceOwner, cur.ReconciledAt = fence.Generation, fence.Owner, &reconciledAt
		})
		if recDest.executed.Load() {
			report.Replayed++
		}
		report.Confirmed++
		report.Records = append(report.Records, cp)
		unlock()
	}
	return report, nil
}

func (m *Manager) quarantineEffectAndAlert(eo *SwarmEffectOutbox, effectID, reason string) ExternalEffectRecord {
	now, alreadyNotified := time.Now().UTC(), false
	cp, _ := eo.mutateRecord(effectID, true, func(rec *ExternalEffectRecord) {
		alreadyNotified = rec.QuarantineNotified
		rec.Phase, rec.Confirmed, rec.ConfirmEvidence, rec.Reconcile = adapter.EffectPhaseQuarantined, false, "", true
		rec.QuarantineReason, rec.QuarantineNotified = strings.TrimSpace(reason), true
		rec.ReconciledAt, rec.UpdatedAt = &now, now
		appendPhaseHistory(rec, adapter.EffectPhaseQuarantined)
	})
	if !alreadyNotified {
		detail := fmt.Sprintf("effect_id=%s namespace=%s agreement_id=%s digest=%s attempts=%d reason=%s",
			cp.EffectID, cp.Namespace, cp.AgreementID, cp.Digest, cp.Attempts, cp.QuarantineReason)
		m.recordAttention(eo.swarmID, AttentionEvent{
			ID: fmt.Sprintf("effect-quarantined-%s-%d", sanitizeName(effectID), now.UnixNano()), Timestamp: now,
			GateID: cp.AccordGateID, TaskName: cp.TaskName, Kind: "effect_quarantined",
			Summary: fmt.Sprintf("External effect %q (%s) quarantined: %s", cp.EffectID, cp.Namespace, truncateText(cp.QuarantineReason, 160)),
			Detail:  detail, Pending: true,
		})
		if ls, err := m.getLiveShallow(eo.swarmID); err == nil && ls != nil {
			if bb, bErr := ls.getOrInitBlackboard(); bErr == nil && bb != nil {
				_, _ = bb.Put(BlackboardEntry{
					SwarmID: eo.swarmID, ID: "hazard-effect-quarantine-" + shortDigest(cmp.Or(cp.Digest, cp.EffectID), 24),
					Kind: BlackboardKindHazard, Domain: "effect_outbox",
					Title: fmt.Sprintf("Effect quarantined: %s (%s)", cp.EffectID, cp.Namespace), Body: detail,
					Status: BlackboardStatusOpen, EvidenceRef: cp.Digest, Author: RoleCoordinator, CreatedAt: now,
				})
			}
		}
	}
	return cp
}

// --- Accord Binding Actuation & Coordinator Outbox Forwarding ---

func AccordActuationEffectID(accordID, head, winningCommitment string) string {
	return "accord-act-" + shortDigest(sha256Pipe("nectere/accord-actuation/v1", accordID, head, winningCommitment), 32)
}

func (m *Manager) ActuateAccordBindingFenced(ctx context.Context, req AccordBindingActuationRequest, fn AccordActuationHandler) (*ExternalEffectRecord, error) {
	if m == nil || m.effects == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	accordID, head, winningCommit := strings.TrimSpace(req.AccordID), strings.TrimSpace(req.Head), strings.TrimSpace(req.WinningCommitment)
	if winningCommit == "" && req.Binding != nil {
		winningCommit = strings.TrimSpace(req.Binding.Commitment())
	}
	if accordID == "" || head == "" || winningCommit == "" {
		return nil, errors.New("accord actuation requires non-empty accord_id, head, and winning_commitment")
	}
	effectID := AccordActuationEffectID(accordID, head, winningCommit)
	payloadRaw, err := json.Marshal(struct {
		GateID            string             `json:"gate_id,omitempty"`
		AccordID          string             `json:"accord_id"`
		Head              string             `json:"head"`
		WinningOptionID   string             `json:"winning_option_id,omitempty"`
		WinningCommitment string             `json:"winning_commitment"`
		Binding           *nex.OptionBinding `json:"binding,omitempty"`
		Extra             json.RawMessage    `json:"extra,omitempty"`
	}{sanitizeName(req.GateID), accordID, head, strings.TrimSpace(req.WinningOptionID), winningCommit, req.Binding, req.Payload})
	if err != nil {
		return nil, fmt.Errorf("marshal accord actuation payload: %w", err)
	}
	if fn != nil {
		m.withEffectsState(func(s *effectManagerState) { s.inFlightActFns[effectID] = fn })
		defer m.withEffectsState(func(s *effectManagerState) { delete(s.inFlightActFns, effectID) })
	}
	intended, err := m.EnqueueExternalEffect(ctx, EnqueueExternalEffectRequest{
		SwarmID: req.SwarmID, EffectID: effectID, Namespace: EffectNamespaceAccordActuation, Action: "actuate_accord_binding",
		AgreementID: accordID, AccordGateID: sanitizeName(req.GateID), AccordID: accordID, AccordHead: head,
		WinningOptionID: strings.TrimSpace(req.WinningOptionID), WinningCommitment: winningCommit,
		IdempotencyKey: effectID, Payload: payloadRaw, Evidence: head + ":" + winningCommit,
	})
	if err != nil || (intended.Confirmed && intended.Phase == adapter.EffectPhaseConfirmed) {
		return intended, err
	}
	return m.ApplyExternalEffect(ctx, ApplyExternalEffectRequest{SwarmID: req.SwarmID, EffectID: effectID, Namespace: EffectNamespaceAccordActuation})
}

func (m *Manager) actuateResolvedAccordOnResolve(swarmID, gateID, accordID, head, winningOptionID, winningCommitment string, binding *nex.OptionBinding) {
	if m != nil && m.effects != nil && binding != nil && accordID != "" && head != "" {
		if wc := cmp.Or(winningCommitment, binding.Commitment()); wc != "" {
			_, _ = m.ActuateAccordBindingFenced(context.Background(), AccordBindingActuationRequest{
				SwarmID: swarmID, GateID: gateID, AccordID: accordID, Head: head,
				WinningOptionID: winningOptionID, WinningCommitment: wc, Binding: binding,
			}, nil)
		}
	}
}

func (m *Manager) ActiveSwarmFence(swarmID string) (adapter.Fence, error) {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return adapter.Fence{}, err
	}
	return eo.ActiveFence()
}

func (m *Manager) RotateSwarmFenceEpoch(ctx context.Context, swarmID, newOwner string) (adapter.Fence, error) {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return adapter.Fence{}, err
	}
	return eo.RotateEpoch(ctx, newOwner)
}

func (m *Manager) EnqueueSignedOutboxItem(ctx context.Context, swarmID string, item adapter.OutboundItem) error {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return err
	}
	item.Version, item.Tenant = cmp.Or(item.Version, adapter.Version), cmp.Or(item.Tenant, eo.swarmID)
	if item.CreatedAt.IsZero() {
		item.CreatedAt = time.Now().UTC()
	}
	return eo.outbox.Enqueue(item)
}

func (m *Manager) ReconcileSignedOutboxItem(ctx context.Context, swarmID, operationID string, auth adapter.Authority) (adapter.AuthenticatedResponse, error) {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return adapter.AuthenticatedResponse{}, err
	}
	return eo.outbox.Reconcile(eo.swarmID, operationID, auth)
}

func (m *Manager) RecordSignedOutboxVerified(ctx context.Context, swarmID, operationID string, resp adapter.AuthenticatedResponse, authority nex.Public, sig []byte) error {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return err
	}
	return eo.outbox.RecordVerified(eo.swarmID, operationID, resp, authority, sig)
}

func (m *Manager) OutboxAdmissionStatus(swarmID string) (bool, uint64, error) {
	eo, err := m.SwarmEffectOutbox(swarmID)
	if err != nil {
		return true, 0, err
	}
	return eo.outbox.AdmissionSealed()
}

// --- Built-in Capability-Fenced Destinations ---

func (m *Manager) readManifestEffectRecord(tenant, effectID string) ExternalEffectRecord {
	if eo, _ := m.SwarmEffectOutbox(tenant); eo != nil {
		return eo.manifestRecord(effectID)
	}
	return ExternalEffectRecord{}
}

type idempotentReceiptDest[T any] struct {
	ns         string
	idempotent bool
	store      encryptedReceiptStore[T]
	execFn     func(adapter.EffectRef, adapter.Fence) (adapter.DestinationOutcome, T, error)
	queryFn    func(adapter.EffectRef, adapter.Fence) (adapter.DestinationOutcome, error)
}

func (d *idempotentReceiptDest[T]) Namespace() string       { return d.ns }
func (d *idempotentReceiptDest[T]) DurableIdempotent() bool { return d.idempotent }
func (d *idempotentReceiptDest[T]) Execute(_ adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	return d.store.executeIdempotent(ref, func() (adapter.DestinationOutcome, T, error) { return d.execFn(ref, fence) })
}
func (d *idempotentReceiptDest[T]) Query(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	if out, err := d.store.queryOutcome(ref); err != nil || out == adapter.OutcomeConfirmed || d.queryFn == nil {
		return out, err
	}
	return d.queryFn(ref, fence)
}

type blackboardEffectDestination struct{ mgr *Manager }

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

func (d *blackboardEffectDestination) Namespace() string       { return EffectNamespaceBlackboard }
func (d *blackboardEffectDestination) DurableIdempotent() bool { return true }
func (d *blackboardEffectDestination) Execute(_ adapter.EffectIntent, ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
	ls, err := d.mgr.getLiveShallow(ref.Tenant)
	if err != nil {
		return adapter.OutcomeNotDispatched, err
	}
	bb, err := ls.getOrInitBlackboard()
	if err != nil {
		return adapter.OutcomeNotDispatched, err
	}
	entryID := "eff-bb-" + shortDigest(ref.Digest, 24)
	if _, exists := bb.GetByID(entryID); exists {
		return adapter.OutcomeConfirmed, nil
	}
	var p blackboardEffectPayload
	rec := d.mgr.readManifestEffectRecord(ref.Tenant, ref.EffectID)
	if len(rec.Payload) > 0 {
		_ = json.Unmarshal(rec.Payload, &p)
	}
	kind := cmp.Or(strings.ToLower(strings.TrimSpace(p.Kind)), BlackboardKindFinding)
	if err := ValidateBlackboardKind(kind); err != nil {
		return adapter.OutcomeNotDispatched, fmt.Errorf("%w: %v", adapter.ErrEffectRejected, err)
	}
	status := cmp.Or(strings.ToLower(strings.TrimSpace(p.Status)), BlackboardStatusOpen)
	if err := ValidateBlackboardStatus(status); err != nil {
		return adapter.OutcomeNotDispatched, fmt.Errorf("%w: %v", adapter.ErrEffectRejected, err)
	}
	_, err = bb.Put(BlackboardEntry{
		SwarmID: ref.Tenant, ID: entryID, Kind: kind, Domain: cmp.Or(strings.TrimSpace(p.Domain), "external_effect"), Files: p.Files,
		Title:  cmp.Or(strings.TrimSpace(p.Title), "External effect "+ref.EffectID),
		Body:   cmp.Or(p.Body, fmt.Sprintf("Confirmed fenced effect %s (agreement=%s, digest=%s, fence_gen=%d)", ref.EffectID, ref.AgreementID, shortDigest(ref.Digest, 16), fence.Generation)),
		Status: status, SupersedesID: strings.TrimSpace(p.SupersedesID), EvidenceRef: cmp.Or(strings.TrimSpace(p.EvidenceRef), ref.Digest),
		Author: cmp.Or(strings.TrimSpace(cmp.Or(p.Author, rec.RequestedBy)), RoleCoordinator), CreatedAt: time.Now().UTC(),
	})
	if err != nil && !errors.Is(err, ErrDuplicateBlackboardID) {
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
	if _, exists := bb.GetByID("eff-bb-" + shortDigest(ref.Digest, 24)); exists {
		return adapter.OutcomeConfirmed, nil
	}
	return adapter.OutcomeNotDispatched, nil
}

type accordActuationReceipt struct {
	EffectID, AccordID, Head, WinningOptionID, WinningCommitment, Digest string
	FenceGeneration                                                      uint64
	ConfirmedAt                                                          time.Time
}

func newAccordActuationDestination(m *Manager) adapter.EffectDestination {
	return &idempotentReceiptDest[accordActuationReceipt]{
		ns: EffectNamespaceAccordActuation, idempotent: true,
		store: encryptedReceiptStore[accordActuationReceipt]{mgr: m, filename: "accord_actuations.enc", aadPrefix: "nectere/accord-actuations/v1:"},
		execFn: func(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, accordActuationReceipt, error) {
			act := AccordBindingActuation{EffectID: ref.EffectID, SwarmID: ref.Tenant, AccordID: ref.AgreementID, Digest: ref.Digest, FenceGeneration: fence.Generation}
			if rec := m.readManifestEffectRecord(ref.Tenant, ref.EffectID); rec.EffectID != "" {
				act.GateID, act.AccordID = rec.AccordGateID, cmp.Or(rec.AccordID, ref.AgreementID)
				act.Head, act.WinningOptionID, act.WinningCommitment = rec.AccordHead, rec.WinningOptionID, rec.WinningCommitment
				if len(rec.Payload) > 0 {
					var p struct {
						GateID, AccordID, Head, WinningOptionID, WinningCommitment string
						Binding                                                    *nex.OptionBinding `json:"binding"`
					}
					if json.Unmarshal(rec.Payload, &p) == nil {
						act.GateID, act.AccordID = cmp.Or(act.GateID, p.GateID), cmp.Or(act.AccordID, p.AccordID)
						act.Head, act.WinningOptionID, act.WinningCommitment = cmp.Or(act.Head, p.Head), cmp.Or(act.WinningOptionID, p.WinningOptionID), cmp.Or(act.WinningCommitment, p.WinningCommitment)
						act.Binding = p.Binding
					}
				}
			}
			var fn AccordActuationHandler
			m.withEffectsState(func(s *effectManagerState) {
				if fn = s.inFlightActFns[ref.EffectID]; fn == nil {
					fn = s.accordActHandler
				}
			})
			if fn != nil {
				if err := fn(context.Background(), act); err != nil {
					if errors.Is(err, adapter.ErrEffectRejected) {
						return adapter.OutcomeNotDispatched, accordActuationReceipt{}, err
					}
					return adapter.OutcomeUnknown, accordActuationReceipt{}, err
				}
			}
			return adapter.OutcomeConfirmed, accordActuationReceipt{
				EffectID: ref.EffectID, AccordID: act.AccordID, Head: act.Head, WinningOptionID: act.WinningOptionID,
				WinningCommitment: act.WinningCommitment, Digest: ref.Digest, FenceGeneration: fence.Generation, ConfirmedAt: time.Now().UTC(),
			}, nil
		},
	}
}

type comlinkDispatchReceipt struct {
	EffectID        string    `json:"effect_id"`
	Digest          string    `json:"digest"`
	FenceGeneration uint64    `json:"fence_generation"`
	ConfirmedAt     time.Time `json:"confirmed_at"`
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

func newComlinkDispatchDestination(m *Manager) adapter.EffectDestination {
	return &idempotentReceiptDest[comlinkDispatchReceipt]{
		ns: EffectNamespaceComlinkDispatch, idempotent: false,
		store: encryptedReceiptStore[comlinkDispatchReceipt]{mgr: m, filename: "comlink_dispatches.enc", aadPrefix: "nectere/comlink-dispatches/v1:"},
		execFn: func(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, comlinkDispatchReceipt, error) {
			recOut := comlinkDispatchReceipt{EffectID: ref.EffectID, Digest: ref.Digest, FenceGeneration: fence.Generation, ConfirmedAt: time.Now().UTC()}
			payloadRaw := slices.Clone(m.readManifestEffectRecord(ref.Tenant, ref.EffectID).Payload)
			var handler ComlinkEffectHandler
			m.withEffectsState(func(s *effectManagerState) { handler = s.comlinkHandler })
			if handler != nil {
				out, err := handler.ExecuteComlinkEffect(context.Background(), ref.Tenant, payloadRaw, ref, fence)
				return out, recOut, err
			}
			var p comlinkDispatchPayload
			if len(payloadRaw) > 0 && json.Unmarshal(payloadRaw, &p) != nil {
				return adapter.OutcomeNotDispatched, recOut, fmt.Errorf("%w: invalid comlink_dispatch payload", adapter.ErrEffectRejected)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			var dispErr error
			switch strings.ToLower(strings.TrimSpace(p.Op)) {
			case "promote_blackboard":
				if p.Entry == nil {
					return adapter.OutcomeNotDispatched, recOut, fmt.Errorf("%w: promote_blackboard requires entry", adapter.ErrEffectRejected)
				}
				dispErr = m.PromoteBlackboardToRemoteParent(ctx, p.Peer, cmp.Or(p.ParentSwarmID, ref.Tenant), *p.Entry)
			case "prune_child_swarm":
				dispErr = m.PruneRemoteChildSwarm(ctx, p.Peer, cmp.Or(p.ParentSwarmID, ref.Tenant), p.ChildSwarmID, p.Reason)
			case "return_child_rollup":
				dispErr = m.ReturnRemoteChildRollup(ctx, p.Peer, cmp.Or(p.ParentSwarmID, ref.Tenant), p.ParentTaskName, p.ChildSwarmID)
			case "request_accord_vote":
				var vp any
				if len(p.VotePayload) > 0 {
					vp = p.VotePayload
				}
				dispErr = m.RequestRemoteAccordVote(ctx, p.Peer, ref.Tenant, p.MemberName, p.GateID, vp)
			default:
				if m.getFederationRawDispatcher() == nil {
					return adapter.OutcomeNotDispatched, recOut, ErrRemoteParentUnsupported
				}
				return adapter.OutcomeNotDispatched, recOut, fmt.Errorf("%w: unsupported comlink_dispatch op %q", adapter.ErrEffectRejected, p.Op)
			}
			if dispErr != nil {
				if errors.Is(dispErr, ErrRemoteParentUnsupported) {
					return adapter.OutcomeNotDispatched, recOut, dispErr
				}
				return adapter.OutcomeUnknown, recOut, dispErr
			}
			return adapter.OutcomeConfirmed, recOut, nil
		},
		queryFn: func(ref adapter.EffectRef, fence adapter.Fence) (adapter.DestinationOutcome, error) {
			var handler ComlinkEffectHandler
			m.withEffectsState(func(s *effectManagerState) { handler = s.comlinkHandler })
			if handler != nil {
				return handler.QueryComlinkEffect(context.Background(), ref.Tenant, ref, fence)
			}
			return adapter.OutcomeUnknown, nil
		},
	}
}

// --- Deterministic Digest, Validation & Projection Helpers ---

func normalizeEffectNamespace(ns string) string { return strings.ToLower(strings.TrimSpace(ns)) }

// IsValidEffectNamespace reports whether ns names a recognized external effect namespace.
func IsValidEffectNamespace(ns string) bool {
	switch normalizeEffectNamespace(ns) {
	case EffectNamespaceBlackboard,
		EffectNamespaceAccordActuation,
		EffectNamespaceComlinkDispatch,
		EffectNamespaceWebhook,
		EffectNamespaceCI,
		EffectNamespaceRelease,
		EffectNamespaceGitPush:
		return true
	default:
		return false
	}
}

func isValidLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func validateEffectID(id string) error {
	if len(id) < 1 || len(id) > 128 || strings.TrimSpace(id) != id || !utf8.ValidString(id) || strings.ContainsAny(id, "/\\\x00") {
		return adapter.ErrItem
	}
	return nil
}

func sha256JSON(v any) string {
	raw, _ := json.Marshal(v)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func sha256Pipe(parts ...string) string {
	trimmed := make([]string, len(parts))
	for i, p := range parts {
		trimmed[i] = strings.TrimSpace(p)
	}
	sum := sha256.Sum256([]byte(strings.Join(trimmed, "|")))
	return hex.EncodeToString(sum[:])
}

func normalizeEffectPayload(raw json.RawMessage) (json.RawMessage, string, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil, "", nil
	}
	var anyVal any
	if err := json.Unmarshal([]byte(trimmed), &anyVal); err != nil {
		return nil, "", err
	}
	canonical, err := json.Marshal(anyVal)
	if err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(canonical)
	return json.RawMessage(canonical), hex.EncodeToString(sum[:]), nil
}

func DeriveExternalEffectID(namespace, agreementID, idempotencyKey, action, target, payloadSHA256 string) string {
	ns := normalizeEffectNamespace(namespace)
	if key := strings.TrimSpace(idempotencyKey); key != "" {
		return "eff-" + shortDigest(sha256Pipe("nectere/effect-id/v1", ns, "idem", key), 32)
	}
	return "eff-" + shortDigest(sha256Pipe("nectere/effect-id/v1", ns, agreementID, action, target, payloadSHA256), 32)
}

func computeExternalEffectReceiptHash(rec ExternalEffectRecord) string {
	return sha256JSON(struct {
		SwarmID             string `json:"swarm_id"`
		EffectID            string `json:"effect_id"`
		Namespace           string `json:"namespace"`
		Digest              string `json:"digest"`
		Phase               string `json:"phase"`
		ConfirmEvidence     string `json:"confirm_evidence"`
		FenceGeneration     uint64 `json:"fence_generation"`
		CustodianPeerID     string `json:"custodian_peer_id,omitempty"`
		CustodianPolicyHash string `json:"custodian_policy_hash,omitempty"`
		ExternalReceiptID   string `json:"external_receipt_id,omitempty"`
		CustodianReceiptSig string `json:"custodian_receipt_sig,omitempty"`
		ActionCardVerified  bool   `json:"action_card_verified,omitempty"`
	}{
		rec.SwarmID, rec.EffectID, rec.Namespace, rec.Digest, rec.Phase, rec.ConfirmEvidence, rec.FenceGeneration,
		rec.CustodianPeerID, rec.CustodianPolicyHash, rec.ExternalReceiptID, rec.CustodianReceiptSig, rec.ActionCardVerified,
	})
}

func syncManifestRecordFromAdapter(rec *ExternalEffectRecord, aRec adapter.EffectRecord, now time.Time) {
	if rec == nil {
		return
	}
	rec.Digest, rec.AdapterPhase, rec.Attempts = cmp.Or(aRec.Digest, rec.Digest), aRec.Phase, aRec.Attempts
	rec.Namespace = cmp.Or(rec.Namespace, aRec.Namespace)
	if rec.Phase == adapter.EffectPhaseQuarantined {
		rec.Confirmed, rec.ConfirmEvidence, rec.Reconcile = false, "", true
		return
	}
	rec.Phase = aRec.Phase
	rec.Confirmed = aRec.Confirmed && aRec.Phase == adapter.EffectPhaseConfirmed
	if rec.Confirmed {
		rec.ConfirmEvidence = cmp.Or(rec.ConfirmEvidence, aRec.ConfirmEvidence)
	} else {
		rec.ConfirmEvidence = aRec.ConfirmEvidence
	}
	rec.Reconcile = aRec.Reconcile
	appendPhaseHistory(rec, rec.Phase)
	if !now.IsZero() {
		rec.UpdatedAt = now
	}
}

func shortDigest(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
