package supervisor

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	defaultDrainTimeout         = 10 * time.Second
	defaultWatchdogPollInterval = 25 * time.Millisecond
	defaultCloseRetryAttempts   = 3
	defaultCloseRetryBackoff    = 20 * time.Millisecond
)

// Config configures Supervisor (Package G, Revision 5 §§3, 4, 6).
type Config struct {
	// Owner is the single local PoolOwner (Package F). Optional when invoking
	// bare contract.LaunchSupervisor methods in isolated tests; required for
	// RunManaged and owner-backed reconciliation settlement.
	Owner contract.PoolOwner

	// Gate optionally supplies a pre-configured OneUseLaunchGate. When nil,
	// NewSupervisor constructs an exclusive internal gate bound to Owner, Clock,
	// and InitialOwnerEpoch so Supervisor owns the sole start gate.
	Gate *OneUseLaunchGate

	// Backend implements OS-level confinement, draining, and inspection.
	// Required; NewSupervisor fails closed if Backend is nil.
	Backend Backend

	// Clock supplies UTC wall time, BootID, and suspend-inclusive BootElapsed.
	// Required; NewSupervisor fails closed if Clock is nil.
	Clock contract.Clock

	// InitialOwnerEpoch seeds the internal gate when Gate is nil.
	InitialOwnerEpoch uint64

	// HostOS overrides runtime.GOOS for contract.CheckEnforcementAllowed checks.
	// Defaults to Backend.HostOS() or runtime.GOOS.
	HostOS string

	// AllowPGIDFallback must be explicitly true to allow
	// EnforcementProcessGroupBounded (Revision 5 §6:303). Defaults to false.
	AllowPGIDFallback bool

	// DrainTimeout bounds SealAndDrain when the caller's context has no deadline
	// or is already cancelled. Defaults to 10s.
	DrainTimeout time.Duration

	// WatchdogPollInterval controls how frequently the independent watchdog
	// polls Clock (UTC + suspend-inclusive BootElapsed + BootID) and gate seal
	// state while a workload is running. Defaults to 25ms.
	WatchdogPollInterval time.Duration

	// CloseRetryAttempts bounds idempotent CloseHold retries on transient
	// ErrOwnerUnavailable failures (lost acknowledgement resilience). Defaults to 3.
	CloseRetryAttempts int

	// CloseRetryBackoff is the pause between CloseHold retries. Defaults to 20ms.
	CloseRetryBackoff time.Duration

	// WorkloadResolver optionally resolves the operator-approved WorkloadPayload
	// for callers using bare contract.LaunchSupervisor methods without calling
	// PrepareScopeWithWorkload or BindWorkload first.
	WorkloadResolver func(grant contract.ComputeGrant) (WorkloadPayload, error)

	// OnBeforeAuthorizeStart is an optional instrumentation/test hook invoked in
	// RunManaged immediately after PrepareScope and BEFORE TryConsumeStart.
	OnBeforeAuthorizeStart func(ctx context.Context, scope contract.PreparedScope) error

	// PreExecHook is an optional instrumentation/test hook invoked inside Launch
	// immediately AFTER StartAuthorization validation and BEFORE committing OS
	// spawn. Enables deterministic interruption tests on the post-AuthorizeStart /
	// pre-spawn boundary.
	PreExecHook func(ctx context.Context, scope contract.PreparedScope) error
}

type scopeRecord struct {
	prepared       contract.PreparedScope
	canonKey       string
	workload       *WorkloadPayload
	state          contract.ExecutionState
	gateSealed     bool
	started        bool
	inFlight       bool
	cancelRun      context.CancelFunc
	runDone        chan struct{}
	lastUsage      contract.ObservedResourceUsage
	lastTermReason contract.TerminationReason
	lastOutput     string
}

// Supervisor implements contract.LaunchSupervisor and owns the sole cancellable
// one-use launch gate, enforcement verification, independent watchdog, cleanup
// attestation, and startup crash reconciliation.
type Supervisor struct {
	owner             contract.PoolOwner
	gate              *OneUseLaunchGate
	backend           Backend
	clock             contract.Clock
	hostOS            string
	allowPGIDFallback bool
	drainTimeout      time.Duration
	watchdogPoll      time.Duration
	closeRetries      int
	closeRetryBackoff time.Duration
	workloadResolver  func(contract.ComputeGrant) (WorkloadPayload, error)
	onBeforeAuthorize func(context.Context, contract.PreparedScope) error
	preExecHook       func(context.Context, contract.PreparedScope) error

	mu           sync.Mutex
	scopes       map[string]*scopeRecord
	byKey        map[string]*scopeRecord
	boundWork    map[string]WorkloadPayload // pre-bound workload by ScopeName
	sealedScopes map[string]contract.TerminationReason
	launchCounts map[string]int
}

// Verify interface compliance at compile time.
var _ contract.LaunchSupervisor = (*Supervisor)(nil)

// NewSupervisor constructs a fail-closed Supervisor.
func NewSupervisor(cfg Config) (*Supervisor, error) {
	if cfg.Backend == nil {
		return nil, fmt.Errorf("%w: supervisor requires non-nil Backend", contract.ErrInvalidGrant)
	}
	if cfg.Clock == nil {
		return nil, fmt.Errorf("%w: supervisor requires non-nil contract.Clock", contract.ErrInvalidGrant)
	}
	hostOS := strings.TrimSpace(cfg.HostOS)
	if hostOS == "" {
		hostOS = strings.TrimSpace(cfg.Backend.HostOS())
	}
	if hostOS == "" {
		hostOS = runtime.GOOS
	}
	gate := cfg.Gate
	if gate == nil {
		var err error
		gate, err = NewOneUseLaunchGate(LaunchGateConfig{
			Owner:             cfg.Owner,
			Clock:             cfg.Clock,
			InitialOwnerEpoch: cfg.InitialOwnerEpoch,
		})
		if err != nil {
			return nil, err
		}
	}
	drainTimeout := cfg.DrainTimeout
	if drainTimeout <= 0 {
		drainTimeout = defaultDrainTimeout
	}
	watchdogPoll := cfg.WatchdogPollInterval
	if watchdogPoll <= 0 {
		watchdogPoll = defaultWatchdogPollInterval
	}
	closeRetries := cfg.CloseRetryAttempts
	if closeRetries <= 0 {
		closeRetries = defaultCloseRetryAttempts
	}
	closeBackoff := cfg.CloseRetryBackoff
	if closeBackoff <= 0 {
		closeBackoff = defaultCloseRetryBackoff
	}
	return &Supervisor{
		owner:             cfg.Owner,
		gate:              gate,
		backend:           cfg.Backend,
		clock:             cfg.Clock,
		hostOS:            hostOS,
		allowPGIDFallback: cfg.AllowPGIDFallback,
		drainTimeout:      drainTimeout,
		watchdogPoll:      watchdogPoll,
		closeRetries:      closeRetries,
		closeRetryBackoff: closeBackoff,
		workloadResolver:  cfg.WorkloadResolver,
		onBeforeAuthorize: cfg.OnBeforeAuthorizeStart,
		preExecHook:       cfg.PreExecHook,
		scopes:            make(map[string]*scopeRecord),
		byKey:             make(map[string]*scopeRecord),
		boundWork:         make(map[string]WorkloadPayload),
		sealedScopes:      make(map[string]contract.TerminationReason),
		launchCounts:      make(map[string]int),
	}, nil
}

// Gate returns the sole launch gate owned by this supervisor.
func (s *Supervisor) Gate() *OneUseLaunchGate {
	return s.gate
}

// LaunchCount returns the exact number of OS-level launches initiated for key.
func (s *Supervisor) LaunchCount(key contract.ExecutionKey) int {
	canonKey, err := key.CanonicalKey()
	if err != nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.launchCounts[canonKey]
}

// BindWorkload associates a concrete local WorkloadPayload with scopeName
// prior to PrepareScope or Launch.
func (s *Supervisor) BindWorkload(scopeName string, workload WorkloadPayload) error {
	if strings.TrimSpace(scopeName) == "" {
		return fmt.Errorf("%w: empty scope name", contract.ErrInvalidGrant)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, ok := s.scopes[scopeName]; ok {
		if err := ValidateWorkloadAgainstGrant(workload, rec.prepared.Grant); err != nil {
			return err
		}
		w := workload
		rec.workload = &w
	}
	s.boundWork[scopeName] = workload
	return nil
}

// PrepareScopeWithWorkload validates and binds workload to grant.ScopeName
// before preparing the inactive execution scope.
func (s *Supervisor) PrepareScopeWithWorkload(ctx context.Context, grant contract.ComputeGrant, workload WorkloadPayload) (contract.PreparedScope, error) {
	if err := ValidateWorkloadAgainstGrant(workload, grant); err != nil {
		return contract.PreparedScope{}, err
	}
	if err := s.BindWorkload(grant.ScopeName, workload); err != nil {
		return contract.PreparedScope{}, err
	}
	return s.PrepareScope(ctx, grant)
}

// PrepareScope creates and verifies an inactive OS execution scope for grant
// before requesting one-time start authorization (Revision 5 §4:209).
func (s *Supervisor) PrepareScope(ctx context.Context, grant contract.ComputeGrant) (contract.PreparedScope, error) {
	if err := grant.Validate(); err != nil {
		return contract.PreparedScope{}, err
	}
	if err := contract.CheckEnforcementAllowed(grant.EnforcementMode, s.hostOS, s.allowPGIDFallback); err != nil {
		return contract.PreparedScope{}, fmt.Errorf("%w: %v", ErrUnsupportedEnforcement, err)
	}
	if grant.EnforcementMode != s.backend.Mode() {
		return contract.PreparedScope{}, fmt.Errorf("%w: grant enforcement %s does not match supervisor backend %s",
			ErrUnsupportedEnforcement, grant.EnforcementMode, s.backend.Mode())
	}
	if err := ValidateScopeName(grant.EnforcementMode, grant.ScopeName); err != nil {
		return contract.PreparedScope{}, err
	}
	liveBootID := s.clock.BootID()
	if liveBootID == "" || grant.BootID != liveBootID {
		return contract.PreparedScope{}, fmt.Errorf("%w: grant boot_id=%q live=%q", contract.ErrRebootInvalidated, grant.BootID, liveBootID)
	}
	if err := grant.CheckStartWindow(s.clock.NowUTC(), liveBootID, s.clock.BootElapsed()); err != nil {
		return contract.PreparedScope{}, err
	}
	canonKey, err := grant.Key.CanonicalKey()
	if err != nil {
		return contract.PreparedScope{}, err
	}

	var workload *WorkloadPayload
	s.mu.Lock()
	if bound, ok := s.boundWork[grant.ScopeName]; ok {
		w := bound
		workload = &w
	}
	s.mu.Unlock()
	if workload == nil && s.workloadResolver != nil {
		w, err := s.workloadResolver(grant)
		if err != nil {
			return contract.PreparedScope{}, err
		}
		workload = &w
	}
	if workload != nil {
		if err := ValidateWorkloadAgainstGrant(*workload, grant); err != nil {
			return contract.PreparedScope{}, err
		}
	}

	if err := s.backend.VerifyControls(ctx, grant, workload); err != nil {
		return contract.PreparedScope{}, err
	}

	// Refuse to reuse any scope that currently has active or lingering OS processes.
	probe, err := s.backend.Inspect(ctx, grant.ScopeName)
	if err != nil {
		return contract.PreparedScope{}, fmt.Errorf("inspect scope %q before prepare: %w", grant.ScopeName, err)
	}
	if probe.Active || probe.RemainingProcs > 0 {
		return contract.PreparedScope{}, fmt.Errorf("%w: scope %q already active (%d procs)", contract.ErrScopeNotEmpty, grant.ScopeName, probe.RemainingProcs)
	}

	if err := s.gate.RegisterGrant(grant); err != nil {
		return contract.PreparedScope{}, err
	}

	ps := contract.PreparedScope{
		ScopeName:       grant.ScopeName,
		PoolID:          grant.Key.Authority.PoolID,
		PoolIncarnation: grant.Key.Authority.PoolIncarnation,
		BootID:          grant.BootID,
		EnforcementMode: grant.EnforcementMode,
		VerifiedLimits:  grant.GrantedVector.Clone(),
		Grant:           grant,
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if prev, exists := s.scopes[grant.ScopeName]; exists {
		return contract.PreparedScope{}, fmt.Errorf("%w: scope %q already prepared (existing res=%q)", contract.ErrRequestConflict, grant.ScopeName, prev.prepared.Grant.ReservationID)
	}
	if prevByKey, exists := s.byKey[canonKey]; exists {
		return contract.PreparedScope{}, fmt.Errorf("%w: execution key already prepared in scope %q", contract.ErrRequestConflict, prevByKey.prepared.ScopeName)
	}
	sealed := s.gate.IsScopeSealed(grant.ScopeName) || s.gate.IsSealed(grant.Key)
	if _, directSealed := s.sealedScopes[grant.ScopeName]; directSealed {
		sealed = true
	}
	rec := &scopeRecord{
		prepared:   ps,
		canonKey:   canonKey,
		workload:   workload,
		state:      contract.ExecHeld,
		gateSealed: sealed,
	}
	s.scopes[grant.ScopeName] = rec
	s.byKey[canonKey] = rec
	return ps, nil
}

// Launch executes the prepared workload under a one-time StartAuthorization.
// It serializes launch commit against CancelOrSeal/SealAndDrain, enforces
// at-most-once execution per canonical ExecutionKey, and runs an independent
// watchdog over UTC + suspend-inclusive boot deadlines and gate seal state.
func (s *Supervisor) Launch(ctx context.Context, scope contract.PreparedScope, auth contract.StartAuthorization) (contract.LaunchResult, error) {
	if !auth.Authorized || strings.TrimSpace(auth.Nonce) == "" {
		return contract.LaunchResult{}, fmt.Errorf("%w: missing start authorization", contract.ErrAuthorityDenied)
	}
	if err := auth.Grant.Validate(); err != nil {
		return contract.LaunchResult{}, err
	}
	if !auth.Grant.MatchesAuthorityTuple(scope.Grant) {
		return contract.LaunchResult{}, fmt.Errorf("%w: start authorization does not match prepared scope", contract.ErrStaleAuthority)
	}
	if err := contract.CheckEnforcementAllowed(scope.EnforcementMode, s.hostOS, s.allowPGIDFallback); err != nil {
		return contract.LaunchResult{}, fmt.Errorf("%w: %v", ErrUnsupportedEnforcement, err)
	}
	canonKey, err := scope.Grant.Key.CanonicalKey()
	if err != nil {
		return contract.LaunchResult{}, err
	}

	if s.preExecHook != nil {
		if hookErr := s.preExecHook(ctx, scope); hookErr != nil {
			_ = s.gate.burnLaunchNonce(auth.Nonce)
			return contract.LaunchResult{
				Started:           false,
				TerminationReason: contract.TerminationNoStart,
			}, hookErr
		}
	}

	if err := ctx.Err(); err != nil {
		_ = s.gate.burnLaunchNonce(auth.Nonce)
		return contract.LaunchResult{
			Started:           false,
			TerminationReason: contract.TerminationCancelled,
		}, err
	}

	// Resolve workload and validate scope record before committing launch.
	s.mu.Lock()
	rec, ok := s.scopes[scope.ScopeName]
	if !ok {
		s.mu.Unlock()
		return contract.LaunchResult{}, fmt.Errorf("%w: prepared scope %q not found", contract.ErrInvalidGrant, scope.ScopeName)
	}
	if !rec.prepared.Grant.MatchesAuthorityTuple(scope.Grant) {
		s.mu.Unlock()
		return contract.LaunchResult{}, fmt.Errorf("%w: scope %q grant tuple mismatch", contract.ErrStaleAuthority, scope.ScopeName)
	}
	if rec.gateSealed {
		s.mu.Unlock()
		return contract.LaunchResult{Started: false, TerminationReason: contract.TerminationNoStart},
			fmt.Errorf("%w: scope %q gate sealed before launch", contract.ErrLaunchGateSealed, scope.ScopeName)
	}
	if rec.started || s.launchCounts[canonKey] > 0 {
		s.mu.Unlock()
		return contract.LaunchResult{Started: false, TerminationReason: contract.TerminationNoStart},
			fmt.Errorf("%w: execution attempt already launched", contract.ErrLaunchGateSealed)
	}
	workloadPtr := rec.workload
	if workloadPtr == nil {
		if bound, exists := s.boundWork[scope.ScopeName]; exists {
			w := bound
			workloadPtr = &w
			rec.workload = workloadPtr
		}
	}
	s.mu.Unlock()

	var workload WorkloadPayload
	if workloadPtr != nil {
		workload = *workloadPtr
	} else if s.workloadResolver != nil {
		w, rErr := s.workloadResolver(scope.Grant)
		if rErr != nil {
			return contract.LaunchResult{}, rErr
		}
		workload = w
	} else if s.backend.Mode() == contract.EnforcementTestDouble {
		// EnforcementTestDouble allows a default no-op simulated workload when no
		// custom payload was bound so bare LaunchSupervisor interface tests work.
		workload = WorkloadPayload{}
	} else {
		return contract.LaunchResult{}, fmt.Errorf("%w: no workload bound for scope %q", contract.ErrInvalidGrant, scope.ScopeName)
	}
	if s.backend.Mode() != contract.EnforcementTestDouble || workload.LeaseWorker != nil || workload.Command != nil || workload.CustomRun != nil {
		if err := ValidateWorkloadAgainstGrant(workload, scope.Grant); err != nil {
			return contract.LaunchResult{}, err
		}
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	runDone := make(chan struct{})

	// Atomically serialize commit against CancelOrSeal / SealScope / nonce replay
	// inside the sole launch gate.
	var watchdogStopReason atomic.Value // stores contract.TerminationReason
	onGateCancel := func() {
		why := s.gate.CancelReason(scope.Grant.Key)
		if !why.Valid() {
			why = contract.TerminationCancelled
		}
		watchdogStopReason.CompareAndSwap(nil, why)
		cancelRun()
	}

	// Acquire s.mu before gate.commitForLaunch (lock order: s.mu -> gate.mu -> entry.mu).
	s.mu.Lock()
	if rec.gateSealed || rec.started || s.launchCounts[canonKey] > 0 {
		s.mu.Unlock()
		cancelRun()
		close(runDone)
		return contract.LaunchResult{Started: false, TerminationReason: contract.TerminationNoStart},
			fmt.Errorf("%w: scope %q already sealed or launched", contract.ErrLaunchGateSealed, scope.ScopeName)
	}
	if err := s.gate.commitForLaunch(scope, auth, onGateCancel); err != nil {
		s.mu.Unlock()
		cancelRun()
		close(runDone)
		return contract.LaunchResult{Started: false, TerminationReason: contract.TerminationNoStart}, err
	}
	rec.started = true
	rec.inFlight = true
	rec.cancelRun = cancelRun
	rec.runDone = runDone
	rec.state = contract.ExecStarting
	s.launchCounts[canonKey]++
	s.mu.Unlock()

	defer func() {
		cancelRun()
		s.mu.Lock()
		rec.inFlight = false
		s.mu.Unlock()
		close(runDone)
	}()

	// Independent watchdog enforcing UTC + suspend-inclusive BootElapsed + BootID
	// + gate seal state even if the coordinator disappears.
	watchdogDone := make(chan struct{})
	go s.runWatchdog(runCtx, cancelRun, scope, &watchdogStopReason, watchdogDone)
	defer func() {
		cancelRun()
		<-watchdogDone
	}()

	if s.owner != nil {
		_ = s.reportScopeState(runCtx, scope.Grant, contract.ExecRunning, contract.ReasonOK)
	}
	s.mu.Lock()
	rec.state = contract.ExecRunning
	s.mu.Unlock()

	outcome, execErr := s.backend.Execute(runCtx, scope, auth, workload)

	// If backend proves OS process never spawned (pre-launch crash), preserve the
	// burned nonce so replay still fails closed while accurately reporting
	// Started=false and LaunchCount=0.
	if errors.Is(execErr, ErrCrashBeforeLaunch) {
		s.mu.Lock()
		rec.started = false
		if s.launchCounts[canonKey] > 0 {
			s.launchCounts[canonKey]--
		}
		rec.lastTermReason = contract.TerminationNoStart
		s.mu.Unlock()
		return contract.LaunchResult{
			Started:           false,
			TerminationReason: contract.TerminationNoStart,
		}, execErr
	}

	usage := outcome.Usage
	if !usage.Known {
		if measured := s.backend.ReadUsage(context.Background(), scope.ScopeName); measured.Known {
			usage = measured
		}
	}

	termReason := classifyLaunchTermination(execErr, outcome.ExitCode, &watchdogStopReason, ctx.Err())
	s.mu.Lock()
	rec.lastUsage = usage
	rec.lastTermReason = termReason
	rec.lastOutput = outcome.Output
	s.mu.Unlock()

	return contract.LaunchResult{
		Started:             true,
		TerminationReason:   termReason,
		ExitCode:            outcome.ExitCode,
		Usage:               usage,
		ExecutionReceiptRef: outcome.ExecutionReceiptRef,
	}, execErr
}

func (s *Supervisor) runWatchdog(
	runCtx context.Context,
	cancelRun context.CancelFunc,
	scope contract.PreparedScope,
	reasonOut *atomic.Value,
	done chan<- struct{},
) {
	defer close(done)
	ticker := time.NewTicker(s.watchdogPoll)
	defer ticker.Stop()

	check := func() bool {
		if s.gate.IsSealed(scope.Grant.Key) || s.gate.IsScopeSealed(scope.ScopeName) {
			why := s.gate.CancelReason(scope.Grant.Key)
			if !why.Valid() {
				why = contract.TerminationCancelled
			}
			reasonOut.CompareAndSwap(nil, why)
			cancelRun()
			return true
		}
		bootID := s.clock.BootID()
		if bootID != scope.Grant.BootID {
			reasonOut.CompareAndSwap(nil, contract.TerminationRevoked)
			cancelRun()
			return true
		}
		nowUTC := s.clock.NowUTC()
		bootElapsed := s.clock.BootElapsed()
		if bootElapsed < 0 || !nowUTC.Before(scope.Grant.StopByUTC) || bootElapsed >= scope.Grant.StopByBoot {
			reasonOut.CompareAndSwap(nil, contract.TerminationTimeout)
			cancelRun()
			return true
		}
		return false
	}

	if check() {
		return
	}
	for {
		select {
		case <-runCtx.Done():
			return
		case <-ticker.C:
			if check() {
				return
			}
		}
	}
}

// SealAndDrain seals the launch gate FIRST so no delayed launch can ever start,
// cancels any in-flight execution, drains the OS scope until verified empty,
// and returns signed ScopeEmptyEvidence.
//
// Accepts both tracked PreparedScopes and minimal recovery PreparedScopes
// (ScopeName + optional EnforcementMode/BootID with empty Grant) so Package F
// can seal and drain orphaned or prior-epoch scopes during startup reconciliation.
func (s *Supervisor) SealAndDrain(ctx context.Context, scope contract.PreparedScope, reason contract.TerminationReason) (contract.ScopeEmptyEvidence, error) {
	if strings.TrimSpace(scope.ScopeName) == "" {
		return contract.ScopeEmptyEvidence{}, fmt.Errorf("%w: empty scope name", contract.ErrInvalidGrant)
	}
	if !reason.Valid() {
		reason = contract.TerminationCancelled
	}
	mode := scope.EnforcementMode
	if mode == "" {
		mode = s.backend.Mode()
	}
	if err := contract.CheckEnforcementAllowed(mode, s.hostOS, s.allowPGIDFallback); err != nil {
		return contract.ScopeEmptyEvidence{}, fmt.Errorf("%w: %v", ErrUnsupportedEnforcement, err)
	}
	if err := ValidateScopeName(mode, scope.ScopeName); err != nil {
		return contract.ScopeEmptyEvidence{}, err
	}

	// Step 1: SEAL FIRST (never drain while start gate remains open).
	s.mu.Lock()
	if _, exists := s.sealedScopes[scope.ScopeName]; !exists {
		s.sealedScopes[scope.ScopeName] = reason
	}
	rec := s.scopes[scope.ScopeName]
	var (
		cancelRun  context.CancelFunc
		runDone    chan struct{}
		wasStarted bool
		key        contract.ExecutionKey
		hasKey     bool
	)
	if rec != nil {
		rec.gateSealed = true
		rec.lastTermReason = reason
		cancelRun = rec.cancelRun
		runDone = rec.runDone
		wasStarted = rec.started
		key = rec.prepared.Grant.Key
		hasKey = true
	} else if scope.Grant.Key.Validate() == nil {
		key = scope.Grant.Key
		hasKey = true
	}
	s.mu.Unlock()

	if hasKey {
		_, gateStarted, _ := s.gate.CancelOrSeal(ctx, key, reason)
		wasStarted = wasStarted || gateStarted
	}
	if s.gate.SealScope(scope.ScopeName, reason) {
		wasStarted = true
	}

	// Step 2: Cancel any in-flight execution and wait bounded time for exit.
	if cancelRun != nil {
		cancelRun()
	}
	drainCtx, drainCancel := s.effectiveDrainContext(ctx)
	defer drainCancel()

	if runDone != nil {
		select {
		case <-runDone:
		case <-drainCtx.Done():
		}
	}

	// Step 3: Drain backend and conclusively verify 0 remaining processes.
	probe, drainErr := s.backend.Drain(drainCtx, scope.ScopeName)

	method := probe.Verification
	if strings.TrimSpace(method) == "" {
		method = string(mode)
	}
	if !wasStarted && drainErr == nil && !probe.Active && probe.RemainingProcs == 0 {
		method = "never_started_gate_sealed:" + method
	}

	bootID := s.clock.BootID()
	scopeEmpty := drainErr == nil && !probe.Active && probe.RemainingProcs == 0
	ev := contract.ScopeEmptyEvidence{
		ScopeName:          scope.ScopeName,
		BootID:             bootID,
		LaunchGateSealed:   true,
		ScopeEmpty:         scopeEmpty,
		RemainingProcs:     probe.RemainingProcs,
		VerifiedAtUTC:      s.clock.NowUTC(),
		VerifiedAtBoot:     s.clock.BootElapsed(),
		VerificationMethod: method,
		EvidenceDigest:     probe.EvidenceDigest,
	}

	if !ev.ProvesSafeReuse() {
		ev.ScopeEmpty = false
		s.mu.Lock()
		if rec != nil {
			rec.state = contract.ExecQuarantined
		}
		s.mu.Unlock()
		if drainErr != nil {
			return ev, fmt.Errorf("%w: %v", contract.ErrScopeNotEmpty, drainErr)
		}
		return ev, fmt.Errorf("%w: scope %q failed empty verification (active=%v procs=%d)", contract.ErrScopeNotEmpty, scope.ScopeName, probe.Active, probe.RemainingProcs)
	}

	s.mu.Lock()
	if rec != nil {
		rec.state = contract.ExecDraining
	}
	s.mu.Unlock()
	return ev, nil
}

// InspectScope reports live OS process presence and supervisor ownership state
// for scopeName.
func (s *Supervisor) InspectScope(ctx context.Context, scopeName string) (contract.ScopeInspection, error) {
	if err := ValidateScopeName(s.backend.Mode(), scopeName); err != nil {
		return contract.ScopeInspection{}, err
	}
	probe, err := s.backend.Inspect(ctx, scopeName)
	if err != nil {
		return contract.ScopeInspection{}, err
	}
	s.mu.Lock()
	rec := s.scopes[scopeName]
	_, directSealed := s.sealedScopes[scopeName]
	s.mu.Unlock()

	sealed := directSealed || s.gate.IsScopeSealed(scopeName)
	if rec == nil {
		return contract.ScopeInspection{
			ScopeName:      scopeName,
			BootID:         s.clock.BootID(),
			Active:         probe.Active,
			GateSealed:     sealed,
			RemainingProcs: probe.RemainingProcs,
			OwnerKnown:     false,
		}, nil
	}
	return contract.ScopeInspection{
		ScopeName:      scopeName,
		BootID:         rec.prepared.BootID,
		Active:         probe.Active,
		GateSealed:     sealed || rec.gateSealed,
		RemainingProcs: probe.RemainingProcs,
		OwnerKnown:     true,
		ReservationID:  rec.prepared.Grant.ReservationID,
		OwnerEpoch:     rec.prepared.Grant.OwnerEpoch,
		FenceToken:     rec.prepared.Grant.FenceToken,
	}, nil
}

// EnumerateScopes returns deterministic sorted inspections of all tracked
// scopes for poolID PLUS any unrecognized/orphan live OS scopes (with
// OwnerKnown=false) so Package F/I reconciliation cordons the pool rather than
// silently reusing unknown capacity (Revision 5 §6:307).
func (s *Supervisor) EnumerateScopes(ctx context.Context, poolID string) ([]contract.ScopeInspection, error) {
	liveProbes, err := s.backend.Enumerate(ctx)
	if err != nil {
		return nil, err
	}
	liveByName := make(map[string]ScopeProbe, len(liveProbes))
	for _, p := range liveProbes {
		liveByName[p.ScopeName] = p
	}

	s.mu.Lock()
	tracked := make([]*scopeRecord, 0, len(s.scopes))
	trackedNames := make(map[string]struct{}, len(s.scopes))
	for name, rec := range s.scopes {
		trackedNames[name] = struct{}{}
		tracked = append(tracked, rec)
	}
	sealedSnapshot := make(map[string]bool, len(s.sealedScopes))
	for name := range s.sealedScopes {
		sealedSnapshot[name] = true
	}
	s.mu.Unlock()

	var out []contract.ScopeInspection
	for _, rec := range tracked {
		if poolID != "" && rec.prepared.PoolID != poolID {
			continue
		}
		name := rec.prepared.ScopeName
		probe, ok := liveByName[name]
		if !ok {
			insp, iErr := s.backend.Inspect(ctx, name)
			if iErr == nil {
				probe = insp
			}
		}
		out = append(out, contract.ScopeInspection{
			ScopeName:      name,
			BootID:         rec.prepared.BootID,
			Active:         probe.Active,
			GateSealed:     rec.gateSealed || sealedSnapshot[name] || s.gate.IsScopeSealed(name),
			RemainingProcs: probe.RemainingProcs,
			OwnerKnown:     true,
			ReservationID:  rec.prepared.Grant.ReservationID,
			OwnerEpoch:     rec.prepared.Grant.OwnerEpoch,
			FenceToken:     rec.prepared.Grant.FenceToken,
		})
	}

	// Surface EVERY live OS scope unknown to this supervisor as OwnerKnown=false.
	liveBoot := s.clock.BootID()
	for _, p := range liveProbes {
		if _, known := trackedNames[p.ScopeName]; known {
			continue
		}
		out = append(out, contract.ScopeInspection{
			ScopeName:      p.ScopeName,
			BootID:         liveBoot,
			Active:         p.Active,
			GateSealed:     sealedSnapshot[p.ScopeName] || s.gate.IsScopeSealed(p.ScopeName),
			RemainingProcs: p.RemainingProcs,
			OwnerKnown:     false,
		})
	}

	slices.SortFunc(out, func(a, b contract.ScopeInspection) int {
		return strings.Compare(a.ScopeName, b.ScopeName)
	})
	return out, nil
}

// ManagedRunRequest executes the complete Revision 5 §4 supervised lifecycle:
// PrepareScope -> TryConsumeStart(AuthorizeStart) -> Launch -> ReportScopeState
// -> SealAndDrain -> CloseHold (with quarantine on escaped procs and idempotent
// PendingClose reporting on lost CloseHold acknowledgements).
type ManagedRunRequest struct {
	Grant    contract.ComputeGrant
	Workload WorkloadPayload
}

// ManagedRunResult summarizes the end-to-end supervised execution and settlement.
type ManagedRunResult struct {
	Scope           contract.PreparedScope
	Authorization   *contract.StartAuthorization
	Launch          contract.LaunchResult
	Output          string
	ScopeEvidence   *contract.ScopeEmptyEvidence
	TerminalReceipt *contract.TerminalReceipt
	// PendingClose is non-nil only when CloseHold failed after retries (e.g. lost
	// acknowledgement / owner temporarily unavailable). Callers replay it via
	// CompletePendingClose without ever re-launching.
	PendingClose *contract.CloseHoldRequest
}

// RunManaged orchestrates the full Revision 5 §4 lifecycle for one granted
// physical execution attempt.
func (s *Supervisor) RunManaged(ctx context.Context, req ManagedRunRequest) (ManagedRunResult, error) {
	var (
		scope contract.PreparedScope
		err   error
	)
	if req.Workload.isEmpty() {
		scope, err = s.PrepareScope(ctx, req.Grant)
	} else {
		scope, err = s.PrepareScopeWithWorkload(ctx, req.Grant, req.Workload)
	}
	if err != nil {
		return ManagedRunResult{}, err
	}
	res := ManagedRunResult{Scope: scope}

	if s.onBeforeAuthorize != nil {
		if hookErr := s.onBeforeAuthorize(ctx, scope); hookErr != nil {
			s.settleAfterPreStartFailure(&res, scope, contract.TerminationNoStart, hookErr)
			return res, hookErr
		}
	}

	authReq := contract.StartAuthorizationRequest{
		Caller:        contract.CallerSupervisor,
		Key:           req.Grant.Key,
		OwnerEpoch:    req.Grant.OwnerEpoch,
		ReservationID: req.Grant.ReservationID,
		FenceToken:    req.Grant.FenceToken,
		ScopeName:     scope.ScopeName,
		BootID:        scope.BootID,
	}
	auth, authErr := s.gate.TryConsumeStart(ctx, authReq)
	if authErr != nil {
		term := contract.TerminationNoStart
		switch {
		case s.gate.AuthAmbiguous(req.Grant.Key):
			term = contract.TerminationResultUnknown
		case errors.Is(authErr, contract.ErrStaleAuthority) || errors.Is(authErr, contract.ErrRebootInvalidated):
			term = contract.TerminationRevoked
		case errors.Is(authErr, contract.ErrLaunchGateSealed):
			if why := s.gate.CancelReason(req.Grant.Key); why.Valid() {
				term = why
			} else {
				term = contract.TerminationCancelled
			}
		}
		s.settleAfterPreStartFailure(&res, scope, term, authErr)
		return res, authErr
	}
	res.Authorization = &auth

	launchRes, launchErr := s.Launch(ctx, scope, auth)
	res.Launch = launchRes
	s.mu.Lock()
	if rec, ok := s.scopes[scope.ScopeName]; ok {
		res.Output = rec.lastOutput
	}
	s.mu.Unlock()

	drainCtx, drainCancel := context.WithTimeout(context.Background(), s.drainTimeout)
	defer drainCancel()

	// Seal the launch gate BEFORE transitioning to ExecDraining (enforcing
	// policy.fari exec_transition: entering draining requires gate_sealed=true).
	_, _, _ = s.gate.CancelOrSeal(drainCtx, req.Grant.Key, launchRes.TerminationReason)
	_ = s.gate.SealScope(scope.ScopeName, launchRes.TerminationReason)

	if s.owner != nil {
		_ = s.reportScopeState(drainCtx, req.Grant, contract.ExecDraining, dispositionForTermination(launchRes.TerminationReason))
	}

	ev, drainErr := s.SealAndDrain(drainCtx, scope, launchRes.TerminationReason)
	res.ScopeEvidence = &ev

	closeReq := s.buildCloseHoldRequest(req.Grant, launchRes, ev, drainErr)
	if s.owner != nil {
		receipt, closeErr := s.closeHoldWithRetry(drainCtx, closeReq)
		if closeErr != nil {
			pending := closeReq
			res.PendingClose = &pending
			return res, errors.Join(launchErr, drainErr, closeErr)
		}
		res.TerminalReceipt = &receipt
	}

	if drainErr != nil {
		return res, errors.Join(launchErr, drainErr)
	}
	return res, launchErr
}

// CompletePendingClose idempotently replays a previously unacknowledged
// CloseHoldRequest after owner recovery without ever re-launching.
func (s *Supervisor) CompletePendingClose(ctx context.Context, req contract.CloseHoldRequest) (contract.TerminalReceipt, error) {
	if s.owner == nil {
		return contract.TerminalReceipt{}, fmt.Errorf("%w: no PoolOwner configured", contract.ErrOwnerUnavailable)
	}
	if err := contract.CheckCallerAuthority(req.Caller, contract.OpCloseHold); err != nil {
		return contract.TerminalReceipt{}, err
	}
	return s.closeHoldWithRetry(ctx, req)
}

// ReconcileHold identifies one known unsettled hold discovered during startup
// or crash recovery.
type ReconcileHold struct {
	Grant             contract.ComputeGrant
	TerminationReason contract.TerminationReason
}

// ReconcileOptions controls Supervisor.ReconcileScopes behavior.
type ReconcileOptions struct {
	// DrainOrphans causes ReconcileScopes to seal and drain unrecognized OS
	// scopes in addition to flagging ShouldCordonPool=true.
	DrainOrphans bool
}

// ReconcileReport summarizes startup/crash scope reconciliation outcomes.
type ReconcileReport struct {
	Enumerated       []contract.ScopeInspection
	OrphanScopes     []contract.ScopeInspection
	ShouldCordonPool bool
	DrainedHolds     []contract.ScopeEmptyEvidence
	QuarantinedHolds []contract.ScopeEmptyEvidence
	Receipts         []contract.TerminalReceipt
	PendingCloses    []contract.CloseHoldRequest
}

// ReconcileScopes reconciles live OS scopes against known unsettled holds
// following owner/supervisor crash or restart (Revision 5 §6:307,318).
// Unrecognized scopes ALWAYS set ShouldCordonPool=true.
func (s *Supervisor) ReconcileScopes(ctx context.Context, poolID string, knownHolds []ReconcileHold, opts ReconcileOptions) (ReconcileReport, error) {
	enumerated, err := s.EnumerateScopes(ctx, poolID)
	if err != nil {
		return ReconcileReport{}, err
	}
	report := ReconcileReport{Enumerated: enumerated}

	knownByScope := make(map[string]ReconcileHold, len(knownHolds))
	for _, h := range knownHolds {
		knownByScope[h.Grant.ScopeName] = h
	}

	for _, insp := range enumerated {
		_, inKnown := knownByScope[insp.ScopeName]
		if !insp.OwnerKnown && !inKnown {
			report.OrphanScopes = append(report.OrphanScopes, insp)
			report.ShouldCordonPool = true
			if opts.DrainOrphans {
				_, _ = s.SealAndDrain(ctx, contract.PreparedScope{
					ScopeName:       insp.ScopeName,
					PoolID:          poolID,
					BootID:          insp.BootID,
					EnforcementMode: s.backend.Mode(),
				}, contract.TerminationRevoked)
			}
		}
	}

	for _, hold := range knownHolds {
		reason := hold.TerminationReason
		if !reason.Valid() {
			reason = contract.TerminationResultUnknown
		}
		mode := hold.Grant.EnforcementMode
		if mode == "" {
			mode = s.backend.Mode()
		}
		recoveryScope := contract.PreparedScope{
			ScopeName:       hold.Grant.ScopeName,
			PoolID:          hold.Grant.Key.Authority.PoolID,
			PoolIncarnation: hold.Grant.Key.Authority.PoolIncarnation,
			BootID:          hold.Grant.BootID,
			EnforcementMode: mode,
			VerifiedLimits:  hold.Grant.GrantedVector.Clone(),
			Grant:           hold.Grant,
		}
		ev, drainErr := s.SealAndDrain(ctx, recoveryScope, reason)
		closeReq := s.buildCloseHoldRequest(hold.Grant, contract.LaunchResult{
			TerminationReason: reason,
			Usage:             contract.ObservedResourceUsage{Known: false},
		}, ev, drainErr)

		if drainErr == nil && ev.ProvesSafeReuse() {
			report.DrainedHolds = append(report.DrainedHolds, ev)
		} else {
			report.QuarantinedHolds = append(report.QuarantinedHolds, ev)
		}

		if s.owner != nil {
			receipt, closeErr := s.closeHoldWithRetry(ctx, closeReq)
			if closeErr != nil {
				report.PendingCloses = append(report.PendingCloses, closeReq)
			} else {
				report.Receipts = append(report.Receipts, receipt)
			}
		}
	}
	return report, nil
}

func (s *Supervisor) settleAfterPreStartFailure(res *ManagedRunResult, scope contract.PreparedScope, term contract.TerminationReason, _ error) {
	drainCtx, drainCancel := context.WithTimeout(context.Background(), s.drainTimeout)
	defer drainCancel()

	ev, drainErr := s.SealAndDrain(drainCtx, scope, term)
	res.ScopeEvidence = &ev
	res.Launch = contract.LaunchResult{
		Started:           false,
		TerminationReason: term,
	}

	if s.owner != nil {
		closeReq := s.buildCloseHoldRequest(scope.Grant, res.Launch, ev, drainErr)
		receipt, closeErr := s.closeHoldWithRetry(drainCtx, closeReq)
		if closeErr != nil {
			pending := closeReq
			res.PendingClose = &pending
		} else {
			res.TerminalReceipt = &receipt
		}
	}
}

func (s *Supervisor) buildCloseHoldRequest(
	grant contract.ComputeGrant,
	launch contract.LaunchResult,
	ev contract.ScopeEmptyEvidence,
	drainErr error,
) contract.CloseHoldRequest {
	req := contract.CloseHoldRequest{
		Caller:              contract.CallerSupervisor,
		Key:                 grant.Key,
		OwnerEpoch:          grant.OwnerEpoch,
		ReservationID:       grant.ReservationID,
		FenceToken:          grant.FenceToken,
		Usage:               launch.Usage,
		ExecutionReceiptRef: launch.ExecutionReceiptRef,
	}
	if drainErr == nil && ev.ProvesSafeReuse() {
		evCopy := ev
		req.ScopeEvidence = &evCopy
		term := launch.TerminationReason
		if !term.Valid() {
			term = contract.TerminationResultUnknown
		}
		req.TerminationReason = term
		req.Disposition = dispositionForTermination(term)
	} else {
		evCopy := ev
		evCopy.ScopeEmpty = false
		req.ScopeEvidence = &evCopy
		req.TerminationReason = contract.TerminationQuarantined
		req.Disposition = contract.ReasonScopeNotEmpty
	}
	return req
}

func (s *Supervisor) closeHoldWithRetry(ctx context.Context, req contract.CloseHoldRequest) (contract.TerminalReceipt, error) {
	if err := contract.CheckCallerAuthority(req.Caller, contract.OpCloseHold); err != nil {
		return contract.TerminalReceipt{}, err
	}
	var lastErr error
	for attempt := 0; attempt < s.closeRetries; attempt++ {
		receipt, err := s.owner.CloseHold(ctx, req)
		if err == nil {
			return receipt, nil
		}
		lastErr = err
		if !errors.Is(err, contract.ErrOwnerUnavailable) && !errors.Is(err, context.DeadlineExceeded) {
			return contract.TerminalReceipt{}, err
		}
		if attempt+1 < s.closeRetries {
			timer := time.NewTimer(s.closeRetryBackoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return contract.TerminalReceipt{}, lastErr
			case <-timer.C:
			}
		}
	}
	return contract.TerminalReceipt{}, lastErr
}

func (s *Supervisor) reportScopeState(ctx context.Context, grant contract.ComputeGrant, state contract.ExecutionState, reason contract.ReasonCode) error {
	if err := contract.CheckCallerAuthority(contract.CallerSupervisor, contract.OpReportScopeState); err != nil {
		return err
	}
	return s.owner.ReportScopeState(ctx, contract.ScopeStateUpdate{
		Caller:         contract.CallerSupervisor,
		Key:            grant.Key,
		OwnerEpoch:     grant.OwnerEpoch,
		ReservationID:  grant.ReservationID,
		FenceToken:     grant.FenceToken,
		ScopeName:      grant.ScopeName,
		State:          state,
		Reason:         reason,
		ObservedAtUTC:  s.clock.NowUTC(),
		ObservedAtBoot: s.clock.BootElapsed(),
	})
}

func (s *Supervisor) effectiveDrainContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil || ctx.Err() != nil {
		return context.WithTimeout(context.Background(), s.drainTimeout)
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, s.drainTimeout)
}

func classifyLaunchTermination(execErr error, exitCode int, watchdogReason *atomic.Value, parentCtxErr error) contract.TerminationReason {
	if errors.Is(execErr, ErrCrashAfterLaunchBeforeAck) {
		return contract.TerminationResultUnknown
	}
	if v := watchdogReason.Load(); v != nil {
		if why, ok := v.(contract.TerminationReason); ok && why.Valid() {
			return why
		}
	}
	if errors.Is(parentCtxErr, context.DeadlineExceeded) || errors.Is(execErr, context.DeadlineExceeded) {
		return contract.TerminationTimeout
	}
	if errors.Is(parentCtxErr, context.Canceled) || errors.Is(execErr, context.Canceled) {
		return contract.TerminationCancelled
	}
	if execErr != nil || exitCode != 0 {
		return contract.TerminationFailed
	}
	return contract.TerminationSucceeded
}

func dispositionForTermination(term contract.TerminationReason) contract.ReasonCode {
	switch term {
	case contract.TerminationSucceeded, contract.TerminationFailed:
		return contract.ReasonOK
	case contract.TerminationTimeout:
		return contract.ReasonDeadlineUnreachable
	case contract.TerminationRevoked:
		return contract.ReasonSponsorRevoked
	case contract.TerminationCancelled, contract.TerminationNoStart:
		return contract.ReasonNoChange
	case contract.TerminationResultUnknown:
		return contract.ReasonUnknownResult
	case contract.TerminationQuarantined:
		return contract.ReasonScopeNotEmpty
	default:
		return contract.ReasonUnknownResult
	}
}
