package contract

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// FakeClock is a deterministic, concurrency-safe implementation of Clock
// (and github.com/WillBeebe/fabrica.Clock via Now) supporting suspend-inclusive
// boot elapsed time, wall-clock jumps, and host reboots for fault-injection
// tests across Packages C-J.
type FakeClock struct {
	mu          sync.RWMutex
	utc         time.Time
	bootID      string
	bootElapsed time.Duration
}

// NewFakeClock constructs a FakeClock starting at startUTC with bootID and
// bootElapsed = 1s so positive boot deadlines are unambiguous.
func NewFakeClock(startUTC time.Time, bootID string) *FakeClock {
	if startUTC.IsZero() {
		startUTC = time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)
	}
	if strings.TrimSpace(bootID) == "" {
		bootID = "boot-01"
	}
	return &FakeClock{
		utc:         startUTC.UTC(),
		bootID:      bootID,
		bootElapsed: time.Second,
	}
}

// Now satisfies github.com/WillBeebe/fabrica.Clock.
func (c *FakeClock) Now() time.Time {
	return c.NowUTC()
}

// NowUTC returns the current simulated UTC timestamp.
func (c *FakeClock) NowUTC() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.utc
}

// BootID returns the current host boot identifier.
func (c *FakeClock) BootID() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.bootID
}

// BootElapsed returns monotonic elapsed duration since boot, including suspend.
func (c *FakeClock) BootElapsed() time.Duration {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.bootElapsed
}

// Advance moves both UTC and boot-scoped elapsed time forward by d (>= 0).
func (c *FakeClock) Advance(d time.Duration) time.Time {
	if d < 0 {
		panic("turnloop/contract: FakeClock.Advance requires non-negative duration")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.utc = c.utc.Add(d)
	c.bootElapsed += d
	return c.utc
}

// AdvanceSuspend simulates system suspend/resume of duration d. Per Revision 5
// §6:320, boot-scoped deadlines include suspend time, so both UTC and
// bootElapsed advance by d.
func (c *FakeClock) AdvanceSuspend(d time.Duration) time.Time {
	return c.Advance(d)
}

// JumpUTC simulates an NTP or operator wall-clock jump (positive or negative)
// while keeping monotonic bootElapsed unchanged.
func (c *FakeClock) JumpUTC(delta time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.utc = c.utc.Add(delta)
	return c.utc
}

// Reboot simulates a host reboot with a new boot identifier, resetting
// bootElapsed to 1s and invalidating all grants from prior boots.
func (c *FakeClock) Reboot(newBootID string, newUTC time.Time) {
	if strings.TrimSpace(newBootID) == "" {
		panic("turnloop/contract: FakeClock.Reboot requires non-empty boot ID")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.bootID = newBootID
	c.bootElapsed = time.Second
	if !newUTC.IsZero() {
		c.utc = newUTC.UTC()
	}
}

type fakeGateRecord struct {
	grant      ComputeGrant
	gateSealed bool
	consumed   bool
	nonce      string
	cancelWhy  TerminationReason
}

// FakeLaunchGate is an in-memory, concurrency-safe reference implementation of
// LaunchGate enforcing serialized cancel-vs-start, one-time consumption,
// owner-epoch fencing, and boot-scoped start windows (Revision 5 §§4, 6).
type FakeLaunchGate struct {
	mu         sync.Mutex
	clock      Clock
	ownerEpoch uint64
	nonceSeq   uint64
	records    map[string]*fakeGateRecord
}

// NewFakeLaunchGate creates a LaunchGate double bound to clock and initialEpoch.
func NewFakeLaunchGate(clock Clock, initialEpoch uint64) *FakeLaunchGate {
	if clock == nil {
		clock = NewFakeClock(time.Time{}, "boot-01")
	}
	if initialEpoch == 0 {
		initialEpoch = 1
	}
	return &FakeLaunchGate{
		clock:      clock,
		ownerEpoch: initialEpoch,
		records:    make(map[string]*fakeGateRecord),
	}
}

// OwnerEpoch returns the current active owner epoch.
func (g *FakeLaunchGate) OwnerEpoch() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.ownerEpoch
}

// AdvanceOwnerEpoch simulates an owner restart that invalidates all
// outstanding unstarted launch permissions from prior epochs (Revision 5 §6:318).
func (g *FakeLaunchGate) AdvanceOwnerEpoch(newEpoch uint64) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if newEpoch <= g.ownerEpoch {
		return fmt.Errorf("%w: new epoch %d must exceed current epoch %d", ErrStaleAuthority, newEpoch, g.ownerEpoch)
	}
	g.ownerEpoch = newEpoch
	for _, rec := range g.records {
		if !rec.consumed {
			rec.gateSealed = true
			rec.cancelWhy = TerminationRevoked
		}
	}
	return nil
}

// RegisterGrant registers a committed ComputeGrant awaiting one-time start.
func (g *FakeLaunchGate) RegisterGrant(grant ComputeGrant) error {
	if err := grant.Validate(); err != nil {
		return err
	}
	canonKey, err := grant.Key.CanonicalKey()
	if err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if grant.OwnerEpoch != g.ownerEpoch {
		return fmt.Errorf("%w: grant epoch %d != current owner epoch %d", ErrStaleAuthority, grant.OwnerEpoch, g.ownerEpoch)
	}
	if prev, exists := g.records[canonKey]; exists {
		if prev.grant.MatchesAuthorityTuple(grant) {
			return nil
		}
		return fmt.Errorf("%w: conflicting grant for execution key", ErrRequestConflict)
	}
	g.records[canonKey] = &fakeGateRecord{grant: grant}
	return nil
}

// TryConsumeStart serializes one-time start authorization against CancelOrSeal.
func (g *FakeLaunchGate) TryConsumeStart(_ context.Context, req StartAuthorizationRequest) (StartAuthorization, error) {
	if err := CheckCallerAuthority(req.Caller, OpConsumeStart); err != nil {
		return StartAuthorization{}, err
	}
	canonKey, err := req.Key.CanonicalKey()
	if err != nil {
		return StartAuthorization{}, err
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	rec, ok := g.records[canonKey]
	if !ok {
		return StartAuthorization{Authorized: false, Reason: ReasonStaleAuthority}, fmt.Errorf("%w: unknown grant key", ErrStaleAuthority)
	}
	if req.OwnerEpoch != g.ownerEpoch || rec.grant.OwnerEpoch != g.ownerEpoch {
		return StartAuthorization{Authorized: false, Reason: ReasonStaleAuthority}, fmt.Errorf("%w: stale owner epoch %d (live %d)", ErrStaleAuthority, req.OwnerEpoch, g.ownerEpoch)
	}
	if req.ReservationID != rec.grant.ReservationID || req.FenceToken != rec.grant.FenceToken || req.ScopeName != rec.grant.ScopeName {
		return StartAuthorization{Authorized: false, Reason: ReasonStaleAuthority}, fmt.Errorf("%w: grant tuple mismatch", ErrStaleAuthority)
	}
	if rec.gateSealed {
		return StartAuthorization{Authorized: false, Reason: ReasonSponsorRevoked}, fmt.Errorf("%w: cancelled before start", ErrLaunchGateSealed)
	}
	if rec.consumed {
		return StartAuthorization{Authorized: false, Reason: ReasonStaleAuthority}, fmt.Errorf("%w: one-time start already consumed", ErrLaunchGateSealed)
	}
	nowUTC := g.clock.NowUTC()
	bootID := g.clock.BootID()
	bootElapsed := g.clock.BootElapsed()
	if req.BootID != bootID {
		return StartAuthorization{Authorized: false, Reason: ReasonStaleAuthority}, fmt.Errorf("%w: request boot_id=%q live=%q", ErrRebootInvalidated, req.BootID, bootID)
	}
	if err := rec.grant.CheckStartWindow(nowUTC, bootID, bootElapsed); err != nil {
		return StartAuthorization{Authorized: false, Reason: ReasonDeadlineUnreachable}, err
	}

	g.nonceSeq++
	rec.consumed = true
	rec.nonce = "start-nonce-" + strconv.FormatUint(g.nonceSeq, 10)
	return StartAuthorization{
		Authorized:     true,
		Grant:          rec.grant,
		Nonce:          rec.nonce,
		AuthorizedAt:   nowUTC,
		AuthorizedBoot: bootElapsed,
		Reason:         ReasonOK,
	}, nil
}

// CancelOrSeal atomically seals the launch gate and reports whether start had
// already been consumed before cancellation won.
func (g *FakeLaunchGate) CancelOrSeal(_ context.Context, key ExecutionKey, reason TerminationReason) (bool, bool, error) {
	canonKey, err := key.CanonicalKey()
	if err != nil {
		return false, false, err
	}
	if !reason.Valid() {
		return false, false, fmt.Errorf("%w: invalid termination reason %q", ErrInvalidReceipt, reason)
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	rec, ok := g.records[canonKey]
	if !ok {
		return true, false, nil
	}
	rec.gateSealed = true
	if rec.cancelWhy == "" {
		rec.cancelWhy = reason
	}
	return true, rec.consumed, nil
}

// SupervisorFaults configures deterministic failure and race injection on
// FakeSupervisor to test both sides of the AuthorizeStart visibility boundary.
type SupervisorFaults struct {
	FailPrepare               error
	CrashBeforeLaunch         bool
	CrashAfterLaunchBeforeAck bool
	EscapeCleanupProcs        int
	ExitCode                  int
	Usage                     ObservedResourceUsage
	OnBeforeLaunch            func(scope PreparedScope)
}

type fakeScopeState struct {
	scope          PreparedScope
	active         bool
	gateSealed     bool
	started        bool
	remainingProcs int
	ownerKnown     bool
	unrecognized   bool
}

// FakeSupervisor is a deterministic, concurrency-safe LaunchSupervisor double
// usable across Packages F, G, I, and J.
type FakeSupervisor struct {
	mu           sync.Mutex
	clock        Clock
	faults       SupervisorFaults
	scopes       map[string]*fakeScopeState
	launchCounts map[string]int
	usedNonces   map[string]struct{}
}

// NewFakeSupervisor creates a LaunchSupervisor double backed by clock.
func NewFakeSupervisor(clock Clock, faults SupervisorFaults) *FakeSupervisor {
	if clock == nil {
		clock = NewFakeClock(time.Time{}, "boot-01")
	}
	return &FakeSupervisor{
		clock:        clock,
		faults:       faults,
		scopes:       make(map[string]*fakeScopeState),
		launchCounts: make(map[string]int),
		usedNonces:   make(map[string]struct{}),
	}
}

// SetFaults replaces fault-injection settings atomically for multi-step tests.
func (s *FakeSupervisor) SetFaults(faults SupervisorFaults) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faults = faults
}

// PrepareScope creates a unique inactive scope bound to grant.
func (s *FakeSupervisor) PrepareScope(_ context.Context, grant ComputeGrant) (PreparedScope, error) {
	if err := grant.Validate(); err != nil {
		return PreparedScope{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.faults.FailPrepare != nil {
		return PreparedScope{}, s.faults.FailPrepare
	}
	if grant.BootID != s.clock.BootID() {
		return PreparedScope{}, fmt.Errorf("%w: cannot prepare scope for stale boot %q", ErrRebootInvalidated, grant.BootID)
	}
	if _, exists := s.scopes[grant.ScopeName]; exists {
		return PreparedScope{}, fmt.Errorf("%w: scope %q already exists", ErrRequestConflict, grant.ScopeName)
	}
	ps := PreparedScope{
		ScopeName:       grant.ScopeName,
		PoolID:          grant.Key.Authority.PoolID,
		PoolIncarnation: grant.Key.Authority.PoolIncarnation,
		BootID:          grant.BootID,
		EnforcementMode: grant.EnforcementMode,
		VerifiedLimits:  grant.GrantedVector.Clone(),
		Grant:           grant,
	}
	s.scopes[grant.ScopeName] = &fakeScopeState{
		scope:      ps,
		ownerKnown: true,
	}
	return ps, nil
}

// Launch consumes a one-time StartAuthorization inside a prepared scope.
// It enforces at-most-once execution per attempt and serializes against SealAndDrain.
func (s *FakeSupervisor) Launch(_ context.Context, scope PreparedScope, auth StartAuthorization) (LaunchResult, error) {
	if !auth.Authorized || strings.TrimSpace(auth.Nonce) == "" {
		return LaunchResult{}, fmt.Errorf("%w: missing start authorization", ErrAuthorityDenied)
	}
	if !auth.Grant.MatchesAuthorityTuple(scope.Grant) {
		return LaunchResult{}, fmt.Errorf("%w: start authorization does not match prepared scope", ErrStaleAuthority)
	}
	canonKey, err := scope.Grant.Key.CanonicalKey()
	if err != nil {
		return LaunchResult{}, err
	}

	s.mu.Lock()
	hook := s.faults.OnBeforeLaunch
	s.mu.Unlock()
	if hook != nil {
		hook(scope)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	st, ok := s.scopes[scope.ScopeName]
	if !ok {
		return LaunchResult{}, fmt.Errorf("%w: prepared scope %q not found", ErrInvalidGrant, scope.ScopeName)
	}
	if st.gateSealed {
		return LaunchResult{}, fmt.Errorf("%w: scope %q gate sealed before launch", ErrLaunchGateSealed, scope.ScopeName)
	}
	if _, reused := s.usedNonces[auth.Nonce]; reused {
		return LaunchResult{}, fmt.Errorf("%w: start authorization nonce %q reused", ErrLaunchGateSealed, auth.Nonce)
	}
	if err := auth.Grant.CheckStartWindow(s.clock.NowUTC(), s.clock.BootID(), s.clock.BootElapsed()); err != nil {
		return LaunchResult{}, err
	}
	if st.started || s.launchCounts[canonKey] > 0 {
		return LaunchResult{}, fmt.Errorf("%w: execution attempt already launched", ErrLaunchGateSealed)
	}

	s.usedNonces[auth.Nonce] = struct{}{}
	if s.faults.CrashBeforeLaunch {
		return LaunchResult{
			Started:           false,
			TerminationReason: TerminationNoStart,
		}, fmt.Errorf("%w: simulated crash before process launch", ErrOwnerUnavailable)
	}

	st.started = true
	st.active = true
	st.remainingProcs = 1
	s.launchCounts[canonKey]++

	if s.faults.CrashAfterLaunchBeforeAck {
		return LaunchResult{
			Started:           true,
			TerminationReason: TerminationResultUnknown,
		}, fmt.Errorf("%w: simulated crash after launch before ack", ErrOwnerUnavailable)
	}

	usage := s.faults.Usage
	term := TerminationSucceeded
	if s.faults.ExitCode != 0 {
		term = TerminationFailed
	}
	return LaunchResult{
		Started:             true,
		TerminationReason:   term,
		ExitCode:            s.faults.ExitCode,
		Usage:               usage,
		ExecutionReceiptRef: "exec-receipt-" + scope.ScopeName,
	}, nil
}

// SealAndDrain seals the scope's launch gate and drains live processes,
// returning ScopeEmptyEvidence. If EscapeCleanupProcs > 0, ScopeEmpty is false
// and ProvesSafeReuse() returns false so the pool owner quarantines the hold.
func (s *FakeSupervisor) SealAndDrain(_ context.Context, scope PreparedScope, _ TerminationReason) (ScopeEmptyEvidence, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	st, ok := s.scopes[scope.ScopeName]
	if !ok {
		return ScopeEmptyEvidence{}, fmt.Errorf("%w: scope %q not found", ErrInvalidGrant, scope.ScopeName)
	}
	st.gateSealed = true
	if st.started && s.faults.EscapeCleanupProcs > 0 {
		st.remainingProcs = s.faults.EscapeCleanupProcs
		st.active = true
	} else {
		st.remainingProcs = 0
		st.active = false
	}
	method := "test_double"
	if !st.started {
		method = "never_started_gate_sealed"
	}
	ev := ScopeEmptyEvidence{
		ScopeName:          scope.ScopeName,
		BootID:             s.clock.BootID(),
		LaunchGateSealed:   st.gateSealed,
		ScopeEmpty:         st.remainingProcs == 0,
		RemainingProcs:     st.remainingProcs,
		VerifiedAtUTC:      s.clock.NowUTC(),
		VerifiedAtBoot:     s.clock.BootElapsed(),
		VerificationMethod: method,
	}
	if !ev.ProvesSafeReuse() {
		return ev, fmt.Errorf("%w: %d escaped process(es) remain in scope %q", ErrScopeNotEmpty, st.remainingProcs, scope.ScopeName)
	}
	return ev, nil
}

// InspectScope returns current live state for one scope.
func (s *FakeSupervisor) InspectScope(_ context.Context, scopeName string) (ScopeInspection, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.scopes[scopeName]
	if !ok {
		return ScopeInspection{ScopeName: scopeName, BootID: s.clock.BootID()}, nil
	}
	return ScopeInspection{
		ScopeName:      scopeName,
		BootID:         st.scope.BootID,
		Active:         st.active,
		GateSealed:     st.gateSealed,
		RemainingProcs: st.remainingProcs,
		OwnerKnown:     st.ownerKnown,
		ReservationID:  st.scope.Grant.ReservationID,
		OwnerEpoch:     st.scope.Grant.OwnerEpoch,
		FenceToken:     st.scope.Grant.FenceToken,
	}, nil
}

// EnumerateScopes returns deterministic sorted inspections of all scopes for poolID.
func (s *FakeSupervisor) EnumerateScopes(_ context.Context, poolID string) ([]ScopeInspection, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ScopeInspection, 0, len(s.scopes))
	for name, st := range s.scopes {
		if poolID != "" && !st.unrecognized && st.scope.PoolID != poolID {
			continue
		}
		out = append(out, ScopeInspection{
			ScopeName:      name,
			BootID:         st.scope.BootID,
			Active:         st.active,
			GateSealed:     st.gateSealed,
			RemainingProcs: st.remainingProcs,
			OwnerKnown:     st.ownerKnown,
			ReservationID:  st.scope.Grant.ReservationID,
			OwnerEpoch:     st.scope.Grant.OwnerEpoch,
			FenceToken:     st.scope.Grant.FenceToken,
		})
	}
	slices.SortFunc(out, func(a, b ScopeInspection) int {
		return strings.Compare(a.ScopeName, b.ScopeName)
	})
	return out, nil
}

// LaunchCount returns the exact number of physical launches performed for key.
func (s *FakeSupervisor) LaunchCount(key ExecutionKey) int {
	canonKey, err := key.CanonicalKey()
	if err != nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.launchCounts[canonKey]
}

// InjectUnrecognizedScope inserts an orphan or unknown-owner OS scope to verify
// fail-closed pool cordoning during reconciliation (Revision 5 §6:307).
func (s *FakeSupervisor) InjectUnrecognizedScope(scopeName, bootID string, procs int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.scopes[scopeName] = &fakeScopeState{
		scope: PreparedScope{
			ScopeName: scopeName,
			BootID:    bootID,
		},
		active:         procs > 0,
		remainingProcs: procs,
		ownerKnown:     false,
		unrecognized:   true,
	}
}
