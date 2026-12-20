package custody

import (
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// OperationContext binds a protected operation to an authenticated caller,
// idempotent operation ID, and salted/domain-separated public request digest
// (never raw ballot inputs or secrets).
type OperationContext struct {
	CallerID      string
	OperationID   string
	RequestDigest string
}

// ScopeOpenRequest configures a fresh provisional custody scope.
type ScopeOpenRequest struct {
	SwarmID           string
	GateID            string
	Privacy           PrivacyMode
	LocalCustody      bool
	LocalVoterEncrypt bool
	ModulusBits       int
	Threshold         int
	Total             int
	ProviderID        string
	RuntimeMode       RuntimeMode // optional; defaults to Host runtime mode
}

// LocalThresholdOpenRequest supplies parameters for Fari-checked local threshold setup.
type LocalThresholdOpenRequest struct {
	Bits        int
	Threshold   int
	Total       int
	Authorities []string
}

// LocalThresholdOpenResult holds the verified public bundle and generation-1
// per-authority share leases returned by OpenLocalThreshold.
type LocalThresholdOpenResult struct {
	PublicBundle any
	Bundle       BundleRef
	Leases       map[string]ShareLeaseRef
	FromReceipt  bool
}

// ContributeResult reports the outcome of a generation-checked share contribution.
type ContributeResult struct {
	Partial     any
	NextLease   ShareLeaseRef
	NextRaw     NextLeaseRef
	LeaseClosed bool
	CleanError  error
	FromReceipt bool
}

// PublishedTallyResult carries the authorized public tally projection.
type PublishedTallyResult struct {
	Published   any
	FromReceipt bool
}

// MetricsSnapshot reports sanitized custody counters with zero gate, member,
// or ballot payload labels.
type MetricsSnapshot struct {
	ChecksByMode         map[RuntimeMode]uint64
	DecisionMismatches   uint64
	VerificationFailures uint64
	CleanupOpened        uint64
	CleanupClosed        uint64
	TotalLatencyNanos    uint64
}

// --- Redacted, non-serializable handle references ---

type handleRef struct {
	scopeID uint64
	slotID  uint64
	gen     uint64
	kind    custodyKind
}

// IsZero reports whether the handle reference is uninitialized.
func (r handleRef) IsZero() bool                 { return r.scopeID == 0 || r.slotID == 0 || r.gen == 0 || r.kind == 0 }
func (r handleRef) String() string               { return custodyRedactedString }
func (r handleRef) GoString() string             { return custodyRedactedString }
func (r handleRef) MarshalText() ([]byte, error) { return nil, ErrHandleNotSerializable }
func (r handleRef) MarshalJSON() ([]byte, error) { return nil, ErrHandleNotSerializable }

// ScopeRef is an opaque, redacted reference to a host custody scope.
type ScopeRef struct{ scopeID uint64 }

func (r *ScopeRef) String() string               { return custodyRedactedString }
func (r *ScopeRef) GoString() string             { return custodyRedactedString }
func (r *ScopeRef) MarshalText() ([]byte, error) { return nil, ErrHandleNotSerializable }
func (r *ScopeRef) MarshalJSON() ([]byte, error) { return nil, ErrHandleNotSerializable }

// Typed redacted handle wrappers (nominal separation; copying a value cannot
// spend a consumed generation, and no wrapper can be logged or serialized).
type (
	DealerRef     struct{ handleRef }
	ShareLeaseRef struct{ handleRef }
	NextLeaseRef  struct{ handleRef }
	TallyKeyRef   struct{ handleRef }
	BundleRef     struct{ handleRef }
	SnapshotRef   struct{ handleRef }
	ShareProofRef struct{ handleRef }
)

// --- Internal session table types ---

type slotState uint8

const (
	slotLive slotState = iota + 1
	slotReserved
	slotConsumed
	slotRevoked
	slotWiped
)

type opKind string

const (
	opBeginSetup    opKind = "begin_setup"
	opFinishSetup   opKind = "finish_setup"
	opOpenThreshold opKind = "open_threshold"
	opContribute    opKind = "contribute"
	opCombineTally  opKind = "combine_tally"
	opBeginTallyKey opKind = "begin_tally_key"
	opDecryptTally  opKind = "decrypt_tally"
	opReleaseTally  opKind = "release_tally"
)

type permitData struct {
	op          opKind
	recordOp    opKind
	callerID    string
	providerID  string
	actors      []string
	audience    string
	opCtx       OperationContext
	outLeases   map[string]ShareLeaseRef
	outBundle   any
	outPartial  any
	outNextRef  ShareLeaseRef
	outClosed   bool
	outCleanErr error
}

type nextLeaseState struct {
	leaseRef ShareLeaseRef
	closed   bool
	partial  any
	cleanErr error
}

type slotEntry struct {
	slotID          uint64
	scopeID         uint64
	kind            custodyKind
	gen             uint64
	state           slotState
	linear          bool
	transferred     bool
	actor           string
	provider        ProviderIdentity
	ballotEpoch     uint64
	aggregateDigest string
	resource        any
	wipeFn          func() // immutable once created; invoked at most once via wipeOnce
	wipeOnce        sync.Once
	inflight        int
	drained         chan struct{}
}

func (e *slotEntry) wipeOnceNow() {
	if e == nil {
		return
	}
	e.wipeOnce.Do(func() {
		if e.wipeFn != nil {
			e.wipeFn()
		}
	})
}

type operationReceipt struct {
	scopeID       uint64
	callerID      string
	operationID   string
	op            opKind
	requestDigest string
	result        any
	committedAt   time.Time
}

type gateKey struct {
	swarmID string
	gateID  string
}

type custodyScope struct {
	id              uint64
	provisional     bool
	swarmID         string
	gateID          string
	accordID        string
	privacy         PrivacyMode
	localCustody    bool
	runtimeMode     RuntimeMode
	pin             GatePin
	providerID      string
	provider        ProviderIdentity
	phase           ScopePhase
	ballotEpoch     uint64
	aggregateDigest string
	revoked         bool
	closed          bool
	closeReason     CloseReason
	inflight        int
	drained         chan struct{}
	cleanupOnce     sync.Once
	slots           map[uint64]*slotEntry
	receipts        map[string]*operationReceipt
}

type cleanFailureEntry struct {
	err      error
	category ResultCategory
}

// HostConfig configures a generation-checked Fari 4 custody Host.
type HostConfig struct {
	RuntimeMode  RuntimeMode  // optional; defaults to NECTERE_FARI_CUSTODY (or off)
	ProviderGate ProviderGate // optional; defaults to ReferenceProviderGate()
	Backend      Backend
}

// Host owns the private generation-checked custody session table and drives
// the compiled Fari 4 go_custody transition driver without ever holding locks
// across provider callbacks or exposing raw key material in generated structs.
type Host struct {
	mu           sync.Mutex
	runtimeMode  RuntimeMode
	providerGate ProviderGate
	backend      Backend
	driver       *custodyDriver
	shuttingDown bool

	nextScopeID uint64
	nextSlotID  uint64 // starts at 2 (slot 1 reserved for custodyFailureInvalidParamsSlot)
	scopes      map[uint64]*custodyScope
	activeGate  map[gateKey]uint64
	failures    map[uint64]cleanFailureEntry

	checksOff            atomic.Uint64
	checksShadow         atomic.Uint64
	checksEnforce        atomic.Uint64
	decisionMismatches   atomic.Uint64
	verificationFailures atomic.Uint64
	cleanupOpened        atomic.Uint64
	cleanupClosed        atomic.Uint64
	totalLatencyNanos    atomic.Uint64
}

func (h *Host) String() string               { return custodyRedactedString }
func (h *Host) GoString() string             { return custodyRedactedString }
func (h *Host) MarshalText() ([]byte, error) { return nil, ErrHandleNotSerializable }
func (h *Host) MarshalJSON() ([]byte, error) { return nil, ErrHandleNotSerializable }

// NewHost initializes a custody Host bound to the compiled Fari 4 go_custody driver.
func NewHost(cfg HostConfig) (*Host, error) {
	if CustodyABI != "fari.custody/1" || CustodyProfile != "go-custody-v1" || SourceSHA256 == "" {
		return nil, ErrPinMismatch
	}
	var (
		mode RuntimeMode
		err  error
	)
	if cfg.RuntimeMode == "" {
		mode, err = RuntimeModeFromEnv()
	} else {
		mode, err = ParseRuntimeMode(string(cfg.RuntimeMode))
	}
	if err != nil {
		return nil, err
	}
	gate := cfg.ProviderGate
	if gate == nil {
		gate = ReferenceProviderGate()
	}
	h := &Host{
		runtimeMode:  mode,
		providerGate: gate,
		backend:      cfg.Backend,
		nextSlotID:   custodyFailureInvalidParamsSlot + 1,
		scopes:       make(map[uint64]*custodyScope),
		activeGate:   make(map[gateKey]uint64),
		failures:     make(map[uint64]cleanFailureEntry),
	}
	drv, err := newCustodyDriver(h)
	if err != nil {
		return nil, err
	}
	h.driver = drv
	return h, nil
}

// RuntimeMode returns the host's configured NECTERE_FARI_CUSTODY mode.
func (h *Host) RuntimeMode() RuntimeMode {
	if h == nil {
		return ModeOff
	}
	return h.runtimeMode
}

// MetricsSnapshot returns sanitized telemetry counters.
func (h *Host) MetricsSnapshot() MetricsSnapshot {
	if h == nil {
		return MetricsSnapshot{ChecksByMode: map[RuntimeMode]uint64{}}
	}
	return MetricsSnapshot{
		ChecksByMode: map[RuntimeMode]uint64{
			ModeOff:     h.checksOff.Load(),
			ModeShadow:  h.checksShadow.Load(),
			ModeEnforce: h.checksEnforce.Load(),
		},
		DecisionMismatches:   h.decisionMismatches.Load(),
		VerificationFailures: h.verificationFailures.Load(),
		CleanupOpened:        h.cleanupOpened.Load(),
		CleanupClosed:        h.cleanupClosed.Load(),
		TotalLatencyNanos:    h.totalLatencyNanos.Load(),
	}
}

func (h *Host) observeModeCheck(mode RuntimeMode, dur time.Duration) {
	switch mode {
	case ModeOff:
		h.checksOff.Add(1)
	case ModeShadow:
		h.checksShadow.Add(1)
	case ModeEnforce:
		h.checksEnforce.Add(1)
	}
	if dur > 0 {
		h.totalLatencyNanos.Add(uint64(dur.Nanoseconds()))
	}
}

// ActiveScopeCount reports the number of live (non-closed) scopes currently held by h.
func (h *Host) ActiveScopeCount() int {
	if h == nil {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	count := 0
	for _, sc := range h.scopes {
		if sc != nil && !sc.closed {
			count++
		}
	}
	return count
}

// ActiveHandleCount reports the number of live or reserved handle slots across all scopes.
func (h *Host) ActiveHandleCount() int {
	if h == nil {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	count := 0
	for _, sc := range h.scopes {
		if sc == nil || sc.closed {
			continue
		}
		for _, sl := range sc.slots {
			if sl != nil && (sl.state == slotLive || sl.state == slotReserved) {
				count++
			}
		}
	}
	return count
}

func (h *Host) allocSlotIDLocked() uint64 {
	id := h.nextSlotID
	if id <= custodyFailureInvalidParamsSlot {
		id = custodyFailureInvalidParamsSlot + 1
	}
	h.nextSlotID = id + 1
	return id
}

func (h *Host) recordCleanFailure(err error) (cleanFailure, error) {
	cat := CategorizeError(err)
	if cat == CategoryVerificationFailed {
		h.verificationFailures.Add(1)
	}
	h.mu.Lock()
	slotID := h.allocSlotIDLocked()
	h.failures[slotID] = cleanFailureEntry{err: err, category: cat}
	h.mu.Unlock()
	return mintCleanFailureHandle(slotID, 1)
}

func (h *Host) takeCleanFailure(cf cleanFailure) error {
	slotID, _, ok := cf.handleMeta()
	if !ok || slotID == custodyFailureInvalidParamsSlot {
		return ErrInvalidParams
	}
	h.mu.Lock()
	entry, exists := h.failures[slotID]
	delete(h.failures, slotID)
	h.mu.Unlock()
	if !exists || entry.err == nil {
		return ErrBackendErrorFallback
	}
	return entry.err
}

func toFariCustodyMode(privacy PrivacyMode, localCustody bool) (CustodyMode, error) {
	switch privacy {
	case PrivacyPublic:
		return CustodyModePublic, nil
	case PrivacyTwoPhaseSealed:
		return CustodyModeSingleAuthority, nil
	case PrivacyThresholdPaillier:
		if localCustody {
			return CustodyModeLocalThreshold, nil
		}
		return CustodyModeExternalThreshold, nil
	default:
		return 0, ErrUnsupportedPrivacyMode
	}
}

// CheckProviderReadiness enforces the hard provider review gate. Pure public
// and external zero-secret modes succeed with zero provider dependency even in
// enforce mode; any secret-bearing operation in enforce mode requires a
// hardened_ct_reviewed, EnforceEligible provider with an empty BlockerCode.
func (h *Host) CheckProviderReadiness(providerID string, req ProviderRequirement) (ProviderReadiness, error) {
	if h == nil {
		return ProviderReadiness{}, ErrScopeNotFound
	}
	mode := h.runtimeMode
	if req.RuntimeMode != "" {
		parsed, err := ParseRuntimeMode(string(req.RuntimeMode))
		if err != nil {
			return ProviderReadiness{}, err
		}
		if modeRank(parsed) < modeRank(h.runtimeMode) {
			return ProviderReadiness{BlockerCode: BlockerUnsupportedPrivacyMode, Platform: runtime.GOOS + "/" + runtime.GOARCH}, ErrPinMismatch
		}
		mode = parsed
	}
	req.RuntimeMode = mode

	ops, err := req.RequiredSecretOps()
	if err != nil {
		return ProviderReadiness{BlockerCode: BlockerUnsupportedPrivacyMode, Platform: runtime.GOOS + "/" + runtime.GOARCH}, err
	}
	if ops == 0 {
		return ProviderReadiness{EnforceEligible: true, Platform: runtime.GOOS + "/" + runtime.GOARCH}, nil
	}
	readiness, err := h.providerGate.ValidateReadiness(providerID, req)
	if err != nil {
		return readiness, err
	}
	if mode == ModeEnforce {
		if !readiness.EnforceEligible || readiness.BlockerCode != "" ||
			!readiness.Identity.Valid() || readiness.Identity.Profile != ProviderProfileHardenedCTReviewed {
			if readiness.BlockerCode == "" {
				readiness.BlockerCode = BlockerProviderUnreviewed
			}
			return readiness, ErrProviderNotReviewed
		}
	}
	return readiness, nil
}

// EvaluateShadow runs pure Fari 4 policy decisions and parameter/provider checks
// without ever invoking secret-bearing operations or storing sensitive labels.
func (h *Host) EvaluateShadow(req ShadowEvalRequest) ShadowEvalResult {
	start := time.Now()
	defer func() { h.observeModeCheck(ModeShadow, time.Since(start)) }()

	res := ShadowEvalResult{ObservedCategory: req.ObservedCategory}
	fariMode, err := toFariCustodyMode(req.Privacy, req.LocalCustody)
	if err != nil {
		res.ExpectedCategory = CategorizeError(err)
		res.Matched = res.ExpectedCategory == req.ObservedCategory
		if !res.Matched {
			h.decisionMismatches.Add(1)
		}
		return res
	}
	res.UsesLocalSecrets, _ = h.driver.ModeUsesLocalSecrets(fariMode)
	res.IsThreshold, _ = h.driver.ModeIsThreshold(fariMode)
	res.NeedsDealer, _ = h.driver.ModeNeedsDealer(fariMode)
	res.NeedsSingleKey, _ = h.driver.ModeNeedsSingleKey(fariMode)

	if res.NeedsDealer {
		bits := req.ModulusBits
		if bits == 0 {
			bits = int(custodyMinModulusBits)
		}
		if bits < 0 || req.Threshold < 0 || req.Total < 0 {
			res.ExpectedCategory = CategoryInvalidParams
		} else if r, dErr := h.driver.ValidateThresholdParams(uint64(bits), uint64(req.Threshold), uint64(req.Total)); dErr != nil || r.isErr() {
			res.ExpectedCategory = CategoryInvalidParams
		}
	} else if res.NeedsSingleKey {
		bits := req.ModulusBits
		if bits == 0 {
			bits = int(custodyMinModulusBits)
		}
		if bits < 0 {
			res.ExpectedCategory = CategoryInvalidParams
		} else if r, dErr := h.driver.ValidateSingleModulus(uint64(bits)); dErr != nil || r.isErr() {
			res.ExpectedCategory = CategoryInvalidParams
		}
	}
	if res.ExpectedCategory == "" {
		evalMode := h.runtimeMode
		if modeRank(evalMode) < modeRank(ModeShadow) {
			evalMode = ModeShadow
		}
		readiness, pErr := h.CheckProviderReadiness(req.ProviderID, ProviderRequirement{
			Privacy:           req.Privacy,
			LocalCustody:      req.LocalCustody,
			LocalVoterEncrypt: req.LocalVoterEncrypt,
			ModulusBits:       req.ModulusBits,
			Threshold:         req.Threshold,
			Total:             req.Total,
			RuntimeMode:       evalMode,
		})
		res.BlockerCode = readiness.BlockerCode
		res.ExpectedCategory = CategorizeError(pErr)
	}
	res.Matched = res.ExpectedCategory == req.ObservedCategory
	if !res.Matched {
		h.decisionMismatches.Add(1)
	}
	return res
}

// BeginProvisionalScope allocates a fresh provisional scope before an AccordID
// exists, checking Fari policy and the hard provider gate BEFORE allocation.
// A provisional scope never touches activeGate, so competing opens cannot wipe
// an existing gate.
func (h *Host) BeginProvisionalScope(req ScopeOpenRequest) (*ScopeRef, GatePin, error) {
	if h == nil {
		return nil, GatePin{}, ErrScopeNotFound
	}
	start := time.Now()
	swarmID := strings.TrimSpace(req.SwarmID)
	gateID := strings.TrimSpace(req.GateID)
	if swarmID == "" || gateID == "" {
		return nil, GatePin{}, ErrInvalidParams
	}
	mode := h.runtimeMode
	if req.RuntimeMode != "" {
		parsed, err := ParseRuntimeMode(string(req.RuntimeMode))
		if err != nil {
			return nil, GatePin{}, err
		}
		if modeRank(parsed) < modeRank(h.runtimeMode) {
			return nil, GatePin{}, ErrPinMismatch
		}
		mode = parsed
	}
	defer func() { h.observeModeCheck(mode, time.Since(start)) }()

	fariMode, err := toFariCustodyMode(req.Privacy, req.LocalCustody)
	if err != nil {
		return nil, GatePin{}, err
	}
	needsDealer, err := h.driver.ModeNeedsDealer(fariMode)
	if err != nil {
		return nil, GatePin{}, err
	}
	needsSingle, err := h.driver.ModeNeedsSingleKey(fariMode)
	if err != nil {
		return nil, GatePin{}, err
	}
	bits := req.ModulusBits
	if bits == 0 && (needsDealer || needsSingle) {
		bits = int(custodyMinModulusBits)
	}
	if needsDealer {
		if bits < 0 || req.Threshold < 0 || req.Total < 0 {
			return nil, GatePin{}, ErrInvalidParams
		}
		if r, dErr := h.driver.ValidateThresholdParams(uint64(bits), uint64(req.Threshold), uint64(req.Total)); dErr != nil || r.isErr() {
			return nil, GatePin{}, ErrInvalidParams
		}
	} else if needsSingle {
		if bits < 0 {
			return nil, GatePin{}, ErrInvalidParams
		}
		if r, dErr := h.driver.ValidateSingleModulus(uint64(bits)); dErr != nil || r.isErr() {
			return nil, GatePin{}, ErrInvalidParams
		}
	}

	readiness, err := h.CheckProviderReadiness(req.ProviderID, ProviderRequirement{
		Privacy:           req.Privacy,
		LocalCustody:      req.LocalCustody,
		LocalVoterEncrypt: req.LocalVoterEncrypt,
		ModulusBits:       bits,
		Threshold:         req.Threshold,
		Total:             req.Total,
		RuntimeMode:       mode,
	})
	if err != nil {
		return nil, GatePin{}, err
	}

	pin := GatePin{
		RuntimeMode:    mode,
		CustodyABI:     CustodyABI,
		CustodyProfile: CustodyProfile,
		SourceSHA256:   SourceSHA256,
		Privacy:        req.Privacy,
		LocalCustody:   req.LocalCustody,
		Provider:       readiness.Identity,
	}
	if err := pin.Validate(); err != nil {
		return nil, GatePin{}, err
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.shuttingDown {
		return nil, GatePin{}, ErrHostShuttingDown
	}
	h.nextScopeID++
	resolvedProviderID := strings.TrimSpace(req.ProviderID)
	if resolvedProviderID == "" && readiness.Identity.ID != "" {
		resolvedProviderID = readiness.Identity.ID
	}
	sc := &custodyScope{
		id:           h.nextScopeID,
		provisional:  true,
		swarmID:      swarmID,
		gateID:       gateID,
		privacy:      req.Privacy,
		localCustody: req.LocalCustody,
		runtimeMode:  mode,
		pin:          pin,
		providerID:   resolvedProviderID,
		provider:     readiness.Identity,
		phase:        PhaseProvisional,
		ballotEpoch:  1,
		slots:        make(map[uint64]*slotEntry),
		receipts:     make(map[string]*operationReceipt),
	}
	h.scopes[sc.id] = sc
	h.cleanupOpened.Add(1)
	return &ScopeRef{scopeID: sc.id}, pin, nil
}

// BindScope performs the one-time provisional -> committed binding onto accordID
// and activeGate[(swarmID, gateID)]. Fails with ErrGateAlreadyExists without
// touching an existing gate if one is already active.
func (h *Host) BindScope(scope *ScopeRef, accordID string) (GatePin, error) {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return GatePin{}, ErrScopeNotFound
	}
	accordID = strings.TrimSpace(accordID)
	if accordID == "" {
		return GatePin{}, ErrInvalidParams
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	sc, err := h.lookupLiveScopeLocked(scope.scopeID)
	if err != nil {
		return GatePin{}, err
	}
	if !sc.provisional {
		return GatePin{}, ErrScopeAlreadyBound
	}
	gk := gateKey{swarmID: sc.swarmID, gateID: sc.gateID}
	if _, exists := h.activeGate[gk]; exists {
		return GatePin{}, ErrGateAlreadyExists
	}
	sc.accordID = accordID
	sc.provisional = false
	sc.phase = PhaseVoting
	h.activeGate[gk] = sc.id
	return sc.pin, nil
}

// LookupGate returns the committed ScopeRef and GatePin for (swarmID, gateID).
func (h *Host) LookupGate(swarmID, gateID string) (*ScopeRef, GatePin, error) {
	if h == nil {
		return nil, GatePin{}, ErrScopeNotFound
	}
	gk := gateKey{swarmID: strings.TrimSpace(swarmID), gateID: strings.TrimSpace(gateID)}
	h.mu.Lock()
	defer h.mu.Unlock()
	id, ok := h.activeGate[gk]
	if !ok {
		return nil, GatePin{}, ErrScopeNotFound
	}
	sc, err := h.lookupLiveScopeLocked(id)
	if err != nil {
		return nil, GatePin{}, err
	}
	return &ScopeRef{scopeID: sc.id}, sc.pin, nil
}

// VerifyGatePin verifies that expected matches the immutable pin on scope.
func (h *Host) VerifyGatePin(scope *ScopeRef, expected GatePin) error {
	if err := expected.Validate(); err != nil {
		return err
	}
	if h == nil || scope == nil || scope.scopeID == 0 {
		return ErrScopeNotFound
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	sc, ok := h.scopes[scope.scopeID]
	if !ok || sc == nil {
		return ErrScopeNotFound
	}
	if sc.pin != expected {
		return ErrPinMismatch
	}
	return nil
}

// AdvanceBallotEpoch bumps the scope's ballot epoch, invalidating prior
// snapshot handles and causing any in-flight stale-epoch work to dispose on return.
func (h *Host) AdvanceBallotEpoch(scope *ScopeRef) (uint64, error) {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return 0, ErrScopeNotFound
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	sc, err := h.lookupLiveScopeLocked(scope.scopeID)
	if err != nil {
		return 0, err
	}
	sc.ballotEpoch++
	sc.aggregateDigest = ""
	if sc.phase == PhaseSnapshotFrozen {
		sc.phase = PhaseVoting
	}
	for _, sl := range sc.slots {
		if sl != nil && (sl.kind == custodyKindCustodySnapshot || sl.kind == custodyKindShareProof) && sl.state == slotLive {
			sl.state = slotRevoked
		}
	}
	return sc.ballotEpoch, nil
}

// RegisterPublicBundle binds a validated public bundle to scope.
func (h *Host) RegisterPublicBundle(scope *ScopeRef, bundle any) (BundleRef, error) {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return BundleRef{}, ErrScopeNotFound
	}
	if bundle == nil {
		return BundleRef{}, ErrInvalidParams
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	sc, err := h.lookupLiveScopeLocked(scope.scopeID)
	if err != nil {
		return BundleRef{}, err
	}
	if sc.privacy != PrivacyTwoPhaseSealed && sc.privacy != PrivacyThresholdPaillier {
		return BundleRef{}, ErrPinMismatch
	}
	slotID := h.allocSlotIDLocked()
	sc.slots[slotID] = &slotEntry{
		slotID:   slotID,
		scopeID:  sc.id,
		kind:     custodyKindPublicBundle,
		gen:      1,
		state:    slotLive,
		provider: sc.provider,
		resource: bundle,
	}
	return BundleRef{handleRef{scopeID: sc.id, slotID: slotID, gen: 1, kind: custodyKindPublicBundle}}, nil
}

// FreezeSnapshot registers a frozen aggregate snapshot bound to scope's current
// ballot epoch and aggregateDigest.
func (h *Host) FreezeSnapshot(scope *ScopeRef, aggregateDigest string, snapData any) (SnapshotRef, error) {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return SnapshotRef{}, ErrScopeNotFound
	}
	aggregateDigest = strings.TrimSpace(aggregateDigest)
	if aggregateDigest == "" || snapData == nil {
		return SnapshotRef{}, ErrInvalidParams
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	sc, err := h.lookupLiveScopeLocked(scope.scopeID)
	if err != nil {
		return SnapshotRef{}, err
	}
	if sc.provisional {
		return SnapshotRef{}, ErrScopeNotBound
	}
	if sc.phase != PhaseVoting && sc.phase != PhaseSnapshotFrozen {
		return SnapshotRef{}, ErrPhaseMismatch
	}
	sc.phase = PhaseSnapshotFrozen
	sc.aggregateDigest = aggregateDigest
	slotID := h.allocSlotIDLocked()
	sc.slots[slotID] = &slotEntry{
		slotID:          slotID,
		scopeID:         sc.id,
		kind:            custodyKindCustodySnapshot,
		gen:             1,
		state:           slotLive,
		ballotEpoch:     sc.ballotEpoch,
		aggregateDigest: aggregateDigest,
		resource:        snapData,
	}
	return SnapshotRef{handleRef{scopeID: sc.id, slotID: slotID, gen: 1, kind: custodyKindCustodySnapshot}}, nil
}

// --- Receipt & Permit Internals ---

func validateOpContext(op OperationContext) error {
	if op.OperationID == "" {
		return nil
	}
	if strings.TrimSpace(op.CallerID) == "" || strings.TrimSpace(op.RequestDigest) == "" {
		return ErrInvalidOperationContext
	}
	return nil
}

func (h *Host) lookupReceipt(scopeID uint64, op OperationContext, kind opKind) (any, bool, error) {
	if op.OperationID == "" {
		return nil, false, nil
	}
	if err := validateOpContext(op); err != nil {
		return nil, false, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	sc, ok := h.scopes[scopeID]
	if !ok || sc == nil {
		return nil, false, ErrScopeNotFound
	}
	rec, exists := sc.receipts[op.OperationID]
	if !exists {
		if sc.revoked || sc.closed {
			return nil, false, ErrScopeRevoked
		}
		return nil, false, nil
	}
	if rec.callerID != op.CallerID {
		return nil, false, ErrUnauthorizedRetry
	}
	if rec.scopeID != scopeID || rec.op != kind || rec.requestDigest != op.RequestDigest {
		return nil, false, ErrConflictingReceipt
	}
	return rec.result, true, nil
}

func (h *Host) recordReceiptLocked(sc *custodyScope, op OperationContext, kind opKind, result any) {
	if sc == nil || op.OperationID == "" {
		return
	}
	sc.receipts[op.OperationID] = &operationReceipt{
		scopeID:       sc.id,
		callerID:      op.CallerID,
		operationID:   op.OperationID,
		op:            kind,
		requestDigest: op.RequestDigest,
		result:        result,
		committedAt:   time.Now().UTC(),
	}
}

func (h *Host) mintPermitSlot(scopeID uint64, kind custodyKind, data *permitData) (uint64, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	sc, err := h.lookupLiveScopeLocked(scopeID)
	if err != nil {
		return 0, err
	}
	slotID := h.allocSlotIDLocked()
	sc.slots[slotID] = &slotEntry{
		slotID:   slotID,
		scopeID:  sc.id,
		kind:     kind,
		gen:      1,
		state:    slotLive,
		linear:   true,
		actor:    data.callerID,
		resource: data,
	}
	return slotID, nil
}

func (h *Host) mintCommitPermit(scopeID uint64, data *permitData) (commitPermit, uint64, error) {
	slotID, err := h.mintPermitSlot(scopeID, custodyKindCommitPermit, data)
	if err != nil {
		return commitPermit{}, 0, err
	}
	p, err := mintCommitPermitHandle(scopeID, slotID, 1)
	if err != nil {
		h.revokePermitSlot(scopeID, slotID)
		return commitPermit{}, 0, err
	}
	return p, slotID, nil
}

func (h *Host) mintReleasePermit(scopeID uint64, data *permitData) (releasePermit, uint64, error) {
	slotID, err := h.mintPermitSlot(scopeID, custodyKindReleasePermit, data)
	if err != nil {
		return releasePermit{}, 0, err
	}
	p, err := mintReleasePermitHandle(scopeID, slotID, 1)
	if err != nil {
		h.revokePermitSlot(scopeID, slotID)
		return releasePermit{}, 0, err
	}
	return p, slotID, nil
}

func (h *Host) revokePermitSlot(scopeID, slotID uint64) {
	if slotID == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if sc := h.scopes[scopeID]; sc != nil {
		if sl := sc.slots[slotID]; sl != nil && sl.state == slotLive {
			sl.state = slotConsumed
			sl.resource = nil
		}
	}
}

func (h *Host) consumePermitLocked(sc *custodyScope, slotID, gen uint64, wantKind custodyKind, wantOp opKind) (*permitData, error) {
	sl := sc.slots[slotID]
	if sl == nil {
		return nil, ErrStaleHandle
	}
	if sl.kind != wantKind {
		return nil, ErrHandleKindMismatch
	}
	if sl.gen != gen || sl.state != slotLive {
		return nil, ErrStaleHandle
	}
	pd, ok := sl.resource.(*permitData)
	if !ok || pd == nil || pd.op != wantOp {
		return nil, ErrPermitMismatch
	}
	sl.state = slotConsumed
	sl.resource = nil
	return pd, nil
}

func (h *Host) releaseInflightLocked(sc *custodyScope, sl *slotEntry) {
	if sl != nil {
		sl.inflight--
		if sl.inflight == 0 && sl.drained != nil {
			close(sl.drained)
			sl.drained = nil
		}
	}
	if sc != nil {
		sc.inflight--
		if sc.inflight == 0 && sc.revoked && sc.drained != nil {
			close(sc.drained)
			sc.drained = nil
		}
	}
}

// --- Revoke -> Drain -> Wipe Once Cleanup ---

// RevokeAndCloseScope revokes all handles in scope first, drains every
// in-flight unlocked backend borrow, and then wipes each resource at most once.
// When reason == CloseReasonCompleted, zero-secret public terminal receipts
// remain queryable for authorized idempotent retries while all private handles
// and resources are wiped.
func (h *Host) RevokeAndCloseScope(scope *ScopeRef, reason CloseReason) error {
	if h == nil || scope == nil || scope.scopeID == 0 {
		return ErrScopeNotFound
	}
	return h.revokeAndCloseByID(scope.scopeID, reason)
}

// CloseGate revokes, drains, and wipes the active scope bound to (swarmID, gateID).
func (h *Host) CloseGate(swarmID, gateID string, reason CloseReason) error {
	if h == nil {
		return ErrScopeNotFound
	}
	gk := gateKey{swarmID: strings.TrimSpace(swarmID), gateID: strings.TrimSpace(gateID)}
	h.mu.Lock()
	id, ok := h.activeGate[gk]
	h.mu.Unlock()
	if !ok {
		return ErrScopeNotFound
	}
	return h.revokeAndCloseByID(id, reason)
}

// Shutdown blocks new scope admissions, then revokes, drains, and wipes every active scope.
func (h *Host) Shutdown() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.shuttingDown = true
	ids := make([]uint64, 0, len(h.scopes))
	for id, sc := range h.scopes {
		if sc != nil && !sc.closed {
			ids = append(ids, id)
		}
	}
	h.mu.Unlock()
	for _, id := range ids {
		_ = h.revokeAndCloseByID(id, CloseReasonShutdown)
	}
}

func (h *Host) revokeAndCloseByID(scopeID uint64, reason CloseReason) error {
	// Step 1: REVOKE FIRST under mutex.
	h.mu.Lock()
	sc, ok := h.scopes[scopeID]
	if !ok || sc == nil {
		h.mu.Unlock()
		return ErrScopeNotFound
	}
	sc.revoked = true
	if sc.closeReason == "" {
		sc.closeReason = reason
	}
	gk := gateKey{swarmID: sc.swarmID, gateID: sc.gateID}
	if curID, exists := h.activeGate[gk]; exists && curID == sc.id {
		delete(h.activeGate, gk)
	}
	for _, sl := range sc.slots {
		if sl != nil && sl.state == slotLive {
			sl.state = slotRevoked
		}
	}
	var drained chan struct{}
	if sc.inflight > 0 {
		if sc.drained == nil {
			sc.drained = make(chan struct{})
		}
		drained = sc.drained
	}
	h.mu.Unlock()

	// Step 2: DRAIN IN-FLIGHT BORROWS outside mutex.
	if drained != nil {
		<-drained
	}

	// Step 3: WIPE ONCE strictly after drain completes.
	sc.cleanupOnce.Do(func() {
		h.mu.Lock()
		targets := make([]*slotEntry, 0, len(sc.slots))
		for _, sl := range sc.slots {
			if sl != nil && !sl.transferred {
				targets = append(targets, sl)
			}
		}
		h.mu.Unlock()

		for _, sl := range targets {
			sl.wipeOnceNow()
		}

		h.mu.Lock()
		for _, sl := range sc.slots {
			if sl != nil {
				sl.state = slotWiped
				sl.resource = nil
			}
		}
		sc.slots = make(map[uint64]*slotEntry)
		if sc.closeReason != CloseReasonCompleted {
			sc.receipts = make(map[string]*operationReceipt)
		}
		sc.phase = PhaseClosed
		sc.closed = true
		h.mu.Unlock()

		h.cleanupClosed.Add(1)
	})
	return nil
}
