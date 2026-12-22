package supervisor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// inMemoryPoolOwner is an isolated PoolOwner test double enforcing Package B's
// caller authority matrix, Fari execution transitions, admission union capacity
// accounting, single-use AuthorizeStart nonces, quarantine holds, and idempotent
// CloseHold settlement, plus fault injection for lost-ack testing.
type inMemoryPoolOwner struct {
	mu               sync.Mutex
	clock            contract.Clock
	poolID           string
	incarnation      string
	envelope         contract.ResourceVector
	enforcementMode  contract.EnforcementMode
	ownerEpoch       uint64
	seq              uint64
	fenceSeq         uint64
	nonceSeq         uint64
	holds            map[string]*ownerHold // canonicalKey -> hold
	submitCalls      int
	authorizeCalls   int
	closeCalls       int
	reportCalls      int
	cancelCalls      int
	lostAuthorizeAck bool
	failCloseLeft    int
	failCloseAfterOK bool
}

type ownerHold struct {
	req           contract.ExecutionRequest
	reqDigest     string
	grant         contract.ComputeGrant
	state         contract.ExecutionState
	queuedAt      time.Time
	heldAt        *time.Time
	startingAt    *time.Time
	startedAt     *time.Time
	drainingAt    *time.Time
	gateSealed    bool
	startConsumed bool
	nonce         string
	receipt       *contract.TerminalReceipt
}

func newInMemoryPoolOwner(clk contract.Clock, poolID string, envelope contract.ResourceVector, mode contract.EnforcementMode) *inMemoryPoolOwner {
	return &inMemoryPoolOwner{
		clock:           clk,
		poolID:          poolID,
		incarnation:     "inc-01",
		envelope:        envelope.Clone(),
		enforcementMode: mode,
		ownerEpoch:      1,
		holds:           make(map[string]*ownerHold),
	}
}

func (o *inMemoryPoolOwner) AdvanceEpoch(newEpoch uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.ownerEpoch = newEpoch
	for _, h := range o.holds {
		if !h.startConsumed && h.state == contract.ExecHeld {
			h.gateSealed = true
		}
	}
}

func (o *inMemoryPoolOwner) SeedHeldGrant(grant contract.ComputeGrant) error {
	canonKey, err := grant.Key.CanonicalKey()
	if err != nil {
		return err
	}
	now := o.clock.NowUTC()
	o.mu.Lock()
	defer o.mu.Unlock()
	o.holds[canonKey] = &ownerHold{
		reqDigest: grant.RequestDigest,
		grant:     grant,
		state:     contract.ExecHeld,
		queuedAt:  now,
		heldAt:    &now,
	}
	return nil
}

func (o *inMemoryPoolOwner) HoldState(key contract.ExecutionKey) (contract.ExecutionState, bool) {
	canonKey, err := key.CanonicalKey()
	if err != nil {
		return "", false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	h, ok := o.holds[canonKey]
	if !ok {
		return "", false
	}
	return h.state, true
}

func (o *inMemoryPoolOwner) Submit(_ context.Context, req contract.ExecutionRequest) (contract.SubmitReceipt, error) {
	if err := req.Validate(); err != nil {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonImpossibleProfile}, err
	}
	canonKey, err := req.Key.CanonicalKey()
	if err != nil {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonAuthorityExceeded}, err
	}
	digest, err := req.NormalizedDigest()
	if err != nil {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonImpossibleProfile}, err
	}

	o.mu.Lock()
	defer o.mu.Unlock()
	o.submitCalls++

	if existing, ok := o.holds[canonKey]; ok {
		if existing.reqDigest != digest {
			return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonRequestConflict}, contract.ErrRequestConflict
		}
		g := existing.grant
		return contract.SubmitReceipt{
			Status:   contract.SubmitExisting,
			TicketID: existing.grant.ReservationID,
			State:    existing.state,
			Reason:   contract.ReasonOK,
			Grant:    &g,
			Terminal: existing.receipt,
		}, nil
	}

	// Enforce Revision 5 §6:307 admission union including quarantined holds!
	var active []contract.HeldEntry
	for _, h := range o.holds {
		if h.state.IsPostReservation() {
			active = append(active, contract.HeldEntry{
				ReservationID:    h.grant.ReservationID,
				ScopeName:        h.grant.ScopeName,
				OwnerKnown:       true,
				ScopeRecognized:  true,
				ExecutionSettled: false,
				Vector:           h.grant.GrantedVector,
			})
		}
	}
	fits, limiting, _, err := contract.CheckAdmissionFit(o.envelope, nil, active, req.Vector)
	if err != nil {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonPoolCordoned}, err
	}
	if !fits {
		reason := contract.ReasonWaitingCapacity
		switch limiting {
		case "cpu_milli":
			reason = contract.ReasonWaitingCPU
		case "memory_mib":
			reason = contract.ReasonWaitingMemory
		}
		return contract.SubmitReceipt{Status: contract.SubmitDenied, State: contract.ExecQueued, Reason: reason}, nil
	}

	o.fenceSeq++
	o.seq++
	resID := "res-" + strconv.FormatUint(o.fenceSeq, 10)
	scopeName := ScopeNameForAttempt(o.poolID, canonKey, o.ownerEpoch, resID, o.fenceSeq)
	nowUTC := o.clock.NowUTC()
	bootElapsed := o.clock.BootElapsed()

	startByUTC := req.LatestStartUTC
	if startByUTC.IsZero() {
		startByUTC = nowUTC.Add(30 * time.Second)
	}
	startWindow := startByUTC.Sub(nowUTC)
	if startWindow <= 0 {
		startWindow = 30 * time.Second
	}
	grant := contract.ComputeGrant{
		SchemaVersion:   contract.SchemaVersion,
		Key:             req.Key,
		RequestDigest:   digest,
		OwnerEpoch:      o.ownerEpoch,
		ReservationID:   resID,
		FenceToken:      o.fenceSeq,
		GrantedVector:   req.Vector.Clone(),
		StartByUTC:      startByUTC,
		StopByUTC:       req.HardStopUTC,
		StartByBoot:     bootElapsed + startWindow,
		StopByBoot:      req.BootDeadline,
		BootID:          o.clock.BootID(),
		EnforcementMode: o.enforcementMode,
		ProfileDigest:   req.ProfileDigest,
		ScopeName:       scopeName,
	}
	if err := grant.Validate(); err != nil {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonImpossibleProfile}, err
	}
	o.holds[canonKey] = &ownerHold{
		req:       req,
		reqDigest: digest,
		grant:     grant,
		state:     contract.ExecHeld,
		queuedAt:  nowUTC,
		heldAt:    &nowUTC,
	}
	gCopy := grant
	return contract.SubmitReceipt{
		Status:      contract.SubmitPending,
		TicketID:    resID,
		State:       contract.ExecHeld,
		EventCursor: o.seq,
		Reason:      contract.ReasonOK,
		Grant:       &gCopy,
	}, nil
}

func (o *inMemoryPoolOwner) PublishDemand(_ context.Context, _ contract.DemandSpec) (contract.DemandRevisionOutcome, error) {
	return contract.DemandRevisionOutcome{}, nil
}

func (o *inMemoryPoolOwner) Watch(_ context.Context, _ string, sinceSeq uint64) (contract.WatchBatch, error) {
	return contract.WatchBatch{NextSeq: sinceSeq}, nil
}

func (o *inMemoryPoolOwner) Cancel(_ context.Context, _ contract.CallerAuthority, key contract.ExecutionKey, reason contract.ReasonCode) (contract.CancelReceipt, error) {
	canonKey, err := key.CanonicalKey()
	if err != nil {
		return contract.CancelReceipt{}, err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.cancelCalls++
	h, ok := o.holds[canonKey]
	if !ok {
		return contract.CancelReceipt{ExecutionKey: canonKey, State: contract.ExecClosed, GateSealed: true, Reason: reason}, nil
	}
	h.gateSealed = true
	return contract.CancelReceipt{
		ExecutionKey: canonKey,
		State:        h.state,
		GateSealed:   true,
		WasStarted:   h.startConsumed,
		Reason:       reason,
	}, nil
}

func (o *inMemoryPoolOwner) AuthorizeStart(_ context.Context, req contract.StartAuthorizationRequest) (contract.StartAuthorization, error) {
	if err := contract.CheckCallerAuthority(req.Caller, contract.OpConsumeStart); err != nil {
		return contract.StartAuthorization{}, err
	}
	canonKey, err := req.Key.CanonicalKey()
	if err != nil {
		return contract.StartAuthorization{}, err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.authorizeCalls++
	h, ok := o.holds[canonKey]
	if !ok {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority}, contract.ErrStaleAuthority
	}
	if req.OwnerEpoch != o.ownerEpoch || h.grant.OwnerEpoch != o.ownerEpoch {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority}, contract.ErrStaleAuthority
	}
	if req.ReservationID != h.grant.ReservationID || req.FenceToken != h.grant.FenceToken || req.ScopeName != h.grant.ScopeName {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority}, contract.ErrStaleAuthority
	}
	if h.gateSealed || h.startConsumed {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonSponsorRevoked}, contract.ErrLaunchGateSealed
	}
	if err := h.grant.CheckStartWindow(o.clock.NowUTC(), o.clock.BootID(), o.clock.BootElapsed()); err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonDeadlineUnreachable}, err
	}
	if err := contract.ValidateExecutionTransition(h.state, contract.ExecStarting, contract.TransitionEvidence{}); err != nil {
		return contract.StartAuthorization{}, err
	}

	nowUTC := o.clock.NowUTC()
	o.nonceSeq++
	h.state = contract.ExecStarting
	h.startingAt = &nowUTC
	h.startConsumed = true
	h.nonce = fmt.Sprintf("owner-nonce-%d-%d", o.ownerEpoch, o.nonceSeq)

	if o.lostAuthorizeAck {
		o.lostAuthorizeAck = false
		return contract.StartAuthorization{}, fmt.Errorf("%w: simulated lost AuthorizeStart ack", contract.ErrOwnerUnavailable)
	}

	return contract.StartAuthorization{
		Authorized:     true,
		Grant:          h.grant,
		Nonce:          h.nonce,
		AuthorizedAt:   nowUTC,
		AuthorizedBoot: o.clock.BootElapsed(),
		Reason:         contract.ReasonOK,
	}, nil
}

func (o *inMemoryPoolOwner) ReportScopeState(_ context.Context, update contract.ScopeStateUpdate) error {
	if err := contract.CheckCallerAuthority(update.Caller, contract.OpReportScopeState); err != nil {
		return err
	}
	canonKey, err := update.Key.CanonicalKey()
	if err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.reportCalls++
	h, ok := o.holds[canonKey]
	if !ok {
		return contract.ErrStaleAuthority
	}
	if h.state == update.State || h.state == contract.ExecClosed {
		return nil
	}
	ev := contract.TransitionEvidence{}
	if update.State == contract.ExecDraining {
		h.gateSealed = true
		ev.GateSealed = true
	}
	if err := contract.ValidateExecutionTransition(h.state, update.State, ev); err != nil {
		return err
	}
	now := update.ObservedAtUTC
	h.state = update.State
	if update.State == contract.ExecRunning {
		h.startedAt = &now
	} else if update.State == contract.ExecDraining {
		h.drainingAt = &now
	}
	return nil
}

func (o *inMemoryPoolOwner) CloseHold(_ context.Context, req contract.CloseHoldRequest) (contract.TerminalReceipt, error) {
	if err := contract.CheckCallerAuthority(req.Caller, contract.OpCloseHold); err != nil {
		return contract.TerminalReceipt{}, err
	}
	canonKey, err := req.Key.CanonicalKey()
	if err != nil {
		return contract.TerminalReceipt{}, err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.closeCalls++
	if o.failCloseLeft > 0 && !o.failCloseAfterOK {
		o.failCloseLeft--
		return contract.TerminalReceipt{}, fmt.Errorf("%w: transient CloseHold transport failure", contract.ErrOwnerUnavailable)
	}

	h, ok := o.holds[canonKey]
	if !ok {
		return contract.TerminalReceipt{}, contract.ErrStaleAuthority
	}
	// Match the hold's own grant tuple (prior-epoch draining scopes can still settle).
	if req.OwnerEpoch != h.grant.OwnerEpoch || req.ReservationID != h.grant.ReservationID || req.FenceToken != h.grant.FenceToken {
		return contract.TerminalReceipt{}, contract.ErrStaleAuthority
	}
	if h.state == contract.ExecClosed && h.receipt != nil {
		// Idempotent replay of CloseHold returns committed receipt.
		return *h.receipt, nil
	}

	var target contract.ExecutionState
	if req.TerminationReason != contract.TerminationQuarantined &&
		req.ScopeEvidence != nil &&
		req.ScopeEvidence.ProvesSafeReuse() &&
		req.ScopeEvidence.ScopeName == h.grant.ScopeName {
		target = contract.ExecClosed
		// Step through draining if currently starting/running.
		if h.state == contract.ExecStarting || h.state == contract.ExecRunning {
			if err := contract.ValidateExecutionTransition(h.state, contract.ExecDraining, contract.TransitionEvidence{
				GateSealed: req.ScopeEvidence.LaunchGateSealed,
			}); err != nil {
				return contract.TerminalReceipt{}, err
			}
			now := o.clock.NowUTC()
			h.state = contract.ExecDraining
			h.drainingAt = &now
		}
		if err := contract.ValidateExecutionTransition(h.state, contract.ExecClosed, contract.TransitionEvidence{
			GateSealed: req.ScopeEvidence.LaunchGateSealed,
			ScopeEmpty: req.ScopeEvidence.ScopeEmpty,
		}); err != nil {
			return contract.TerminalReceipt{}, err
		}
	} else {
		target = contract.ExecQuarantined
		if h.state != contract.ExecQuarantined {
			if err := contract.ValidateExecutionTransition(h.state, contract.ExecQuarantined, contract.TransitionEvidence{
				UnresolvedHold: true,
			}); err != nil {
				return contract.TerminalReceipt{}, err
			}
		}
	}

	h.state = target
	h.gateSealed = true
	gCopy := h.grant
	rec := contract.TerminalReceipt{
		SchemaVersion: contract.SchemaVersion,
		ReceiptID:     "rcpt-" + h.grant.ReservationID + "-" + string(target),
		Key:           h.grant.Key,
		RequestDigest: h.reqDigest,
		HadGrant:      true,
		Grant:         &gCopy,
		FinalState:    target,
		Lifecycle: contract.LifecycleTimestamps{
			QueuedAtUTC:   h.queuedAt,
			HeldAtUTC:     h.heldAt,
			StartingAtUTC: h.startingAt,
			StartedAtUTC:  h.startedAt,
			DrainingAtUTC: h.drainingAt,
			ClosedAtUTC:   o.clock.NowUTC(),
			ClosedAtBoot:  o.clock.BootElapsed(),
		},
		TerminationReason:      req.TerminationReason,
		Disposition:            req.Disposition,
		Usage:                  req.Usage,
		ScopeEvidence:          req.ScopeEvidence,
		ExecutionReceiptRef:    req.ExecutionReceiptRef,
		TaskAcceptanceSeparate: true,
	}
	if err := rec.Validate(); err != nil {
		return contract.TerminalReceipt{}, err
	}
	h.receipt = &rec

	if o.failCloseLeft > 0 && o.failCloseAfterOK {
		o.failCloseLeft--
		return contract.TerminalReceipt{}, fmt.Errorf("%w: simulated lost CloseHold reply after commit", contract.ErrOwnerUnavailable)
	}
	return rec, nil
}

func (o *inMemoryPoolOwner) Status(_ context.Context) (contract.PoolStatusSnapshot, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	snap := contract.PoolStatusSnapshot{
		PoolID:          o.poolID,
		PoolIncarnation: o.incarnation,
		OwnerEpoch:      o.ownerEpoch,
	}
	for _, h := range o.holds {
		switch h.state {
		case contract.ExecHeld:
			snap.HeldCount++
		case contract.ExecStarting:
			snap.StartingCount++
		case contract.ExecRunning:
			snap.RunningCount++
		case contract.ExecDraining:
			snap.DrainingCount++
		case contract.ExecQuarantined:
			snap.QuarantinedCount++
		}
	}
	return snap, nil
}

func fixtureGrant(t *testing.T, mode contract.EnforcementMode) (contract.ComputeGrant, *contract.FakeClock) {
	t.Helper()
	fixtures, err := contract.BuildCanonicalGoldenFixtures()
	if err != nil {
		t.Fatalf("BuildCanonicalGoldenFixtures: %v", err)
	}
	g := fixtures.RaceAndReplay.InitialGrantA
	g.EnforcementMode = mode
	baseUTC := fixtures.RaceAndReplay.RunnerARequest.HardStopUTC.Add(-5 * time.Minute)
	clk := contract.NewFakeClock(baseUTC, g.BootID)
	return g, clk
}

func TestScopeNameFormulaAndValidation(t *testing.T) {
	unit := ScopeNameForAttempt("pool-alpha", "canon-key-123", 1, "res-1", 7)
	if err := leaseworker.ValidateUnit(unit); err != nil {
		t.Fatalf("ScopeNameForAttempt produced invalid leaseworker unit %q: %v", unit, err)
	}
	if !ScopeMatchesPoolTag(unit, "pool-alpha") {
		t.Fatalf("ScopeMatchesPoolTag(%q, pool-alpha) = false", unit)
	}
	if ScopeMatchesPoolTag(unit, "pool-beta") {
		t.Fatalf("ScopeMatchesPoolTag(%q, pool-beta) = true", unit)
	}
	// Deterministic check.
	unit2 := ScopeNameForAttempt("pool-alpha", "canon-key-123", 1, "res-1", 7)
	if unit != unit2 {
		t.Fatalf("ScopeNameForAttempt not deterministic: %q vs %q", unit, unit2)
	}
	// Fail closed on invalid unit names for Linux systemd mode.
	if err := ValidateScopeName(contract.EnforcementCgroupV2SystemdBwrap, "bad-unit.service"); !errors.Is(err, contract.ErrInvalidGrant) {
		t.Fatalf("expected ErrInvalidGrant for invalid systemd unit, got %v", err)
	}
	if err := ValidateScopeName(contract.EnforcementTestDouble, "../escape"); !errors.Is(err, contract.ErrInvalidGrant) {
		t.Fatalf("expected ErrInvalidGrant for path traversal scope name, got %v", err)
	}
}

func TestHostClockConcurrentSamples(t *testing.T) {
	var ticks atomic.Int64
	clk := &HostClock{bootElapsed: func() (time.Duration, error) {
		d := time.Duration(ticks.Add(1))
		// Give a competing caller a chance to publish a newer reading.
		runtime.Gosched()
		return d, nil
	}}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			var last time.Duration
			for range 64 {
				got := clk.BootElapsed()
				if got <= last {
					t.Errorf("increasing source returned %v after %v", got, last)
					return
				}
				last = got
			}
		})
	}
	wg.Wait()
}

func TestHostClockIsolatedAndFailClosed(t *testing.T) {
	dir := t.TempDir()
	bootPath := filepath.Join(dir, "boot_id")
	if err := os.WriteFile(bootPath, []byte("b3528860-e086-4f97-b9c5-813cdbbc3fa5\n"), 0o600); err != nil {
		t.Fatalf("write boot_id: %v", err)
	}

	var curBoot time.Duration = 10 * time.Second
	clk, err := NewHostClockFromSource(bootPath, func() (time.Duration, error) {
		return curBoot, nil
	}, func() time.Time {
		return time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	})
	if err != nil {
		t.Fatalf("NewHostClockFromSource: %v", err)
	}
	if clk.BootID() != "b3528860-e086-4f97-b9c5-813cdbbc3fa5" {
		t.Fatalf("unexpected bootID %q", clk.BootID())
	}
	if got := clk.BootElapsed(); got != 10*time.Second {
		t.Fatalf("expected 10s, got %v", got)
	}

	// Simulated monotonic regression must fail closed (return -1).
	curBoot = 5 * time.Second
	if got := clk.BootElapsed(); got >= 0 {
		t.Fatalf("expected negative BootElapsed on monotonic regression, got %v", got)
	}

	// Missing or empty boot_id fails closed.
	if _, err := NewHostClockFromSource(filepath.Join(dir, "missing"), func() (time.Duration, error) { return time.Second, nil }, nil); !errors.Is(err, contract.ErrClockJumpDetected) {
		t.Fatalf("expected ErrClockJumpDetected for missing boot_id, got %v", err)
	}
	emptyPath := filepath.Join(dir, "empty_boot_id")
	_ = os.WriteFile(emptyPath, []byte("   \n"), 0o600)
	if _, err := NewHostClockFromSource(emptyPath, func() (time.Duration, error) { return time.Second, nil }, nil); !errors.Is(err, contract.ErrClockJumpDetected) {
		t.Fatalf("expected ErrClockJumpDetected for empty boot_id, got %v", err)
	}

	// On Linux hosts, verify read-only NewHostClock succeeds with real boot_id + CLOCK_BOOTTIME.
	if runtime.GOOS == "linux" {
		realClk, err := NewHostClock()
		if err != nil {
			t.Fatalf("NewHostClock on Linux: %v", err)
		}
		if realClk.BootID() == "" || realClk.BootElapsed() <= 0 || realClk.NowUTC().IsZero() {
			t.Fatalf("unexpected real Linux HostClock values: bootID=%q bootElapsed=%v utc=%v",
				realClk.BootID(), realClk.BootElapsed(), realClk.NowUTC())
		}
	}
}

func TestCancellationOrdering_RaceAndSerialization(t *testing.T) {
	ctx := context.Background()
	baseGrant, _ := fixtureGrant(t, contract.EnforcementTestDouble)

	t.Run("cancel_before_prepare_seals_gate_with_zero_launches", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementTestDouble)
		backend := NewTestDoubleBackend(TestDoubleFaults{})
		sup, err := NewSupervisor(Config{
			Backend:           backend,
			Clock:             clk,
			InitialOwnerEpoch: 1,
		})
		if err != nil {
			t.Fatalf("NewSupervisor: %v", err)
		}
		// Cancel arrives BEFORE PrepareScope/RegisterGrant.
		sealed, started, err := sup.Gate().CancelOrSeal(ctx, g.Key, contract.TerminationCancelled)
		if err != nil || !sealed || started {
			t.Fatalf("pre-register CancelOrSeal: sealed=%v started=%v err=%v", sealed, started, err)
		}
		scope, err := sup.PrepareScope(ctx, g)
		if err != nil {
			t.Fatalf("PrepareScope: %v", err)
		}
		_, authErr := sup.Gate().TryConsumeStart(ctx, contract.StartAuthorizationRequest{
			Caller: contract.CallerSupervisor, Key: g.Key, OwnerEpoch: g.OwnerEpoch,
			ReservationID: g.ReservationID, FenceToken: g.FenceToken,
			ScopeName: scope.ScopeName, BootID: scope.BootID,
		})
		if !errors.Is(authErr, contract.ErrLaunchGateSealed) {
			t.Fatalf("expected ErrLaunchGateSealed after pre-register cancel, got %v", authErr)
		}
		if backend.TotalExecCount() != 0 || sup.LaunchCount(g.Key) != 0 {
			t.Fatalf("expected 0 launches, got backend=%d sup=%d", backend.TotalExecCount(), sup.LaunchCount(g.Key))
		}
	})

	t.Run("concurrent_cancel_vs_start_64_iterations", func(t *testing.T) {
		for iter := 0; iter < 64; iter++ {
			g := baseGrant
			g.Key.Attempt = uint64(iter + 1)
			g.ReservationID = fmt.Sprintf("res-race-%03d", iter)
			g.ScopeName = fmt.Sprintf("nectere-lease-%032x.service", iter+1)
			clk := contract.NewFakeClock(g.StartByUTC.Add(-30*time.Second), g.BootID)

			barrier := make(chan struct{})
			backend := NewTestDoubleBackend(TestDoubleFaults{
				ExecuteDelay: 5 * time.Millisecond,
			})
			sup, err := NewSupervisor(Config{
				Backend:           backend,
				Clock:             clk,
				InitialOwnerEpoch: 1,
				PreExecHook: func(_ context.Context, _ contract.PreparedScope) error {
					<-barrier
					return nil
				},
			})
			if err != nil {
				t.Fatalf("iter %d NewSupervisor: %v", iter, err)
			}
			scope, err := sup.PrepareScope(ctx, g)
			if err != nil {
				t.Fatalf("iter %d PrepareScope: %v", iter, err)
			}

			var wg sync.WaitGroup
			wg.Add(2)

			var launchStarted atomic.Bool
			go func() {
				defer wg.Done()
				auth, authErr := sup.Gate().TryConsumeStart(ctx, contract.StartAuthorizationRequest{
					Caller: contract.CallerSupervisor, Key: g.Key, OwnerEpoch: 1,
					ReservationID: g.ReservationID, FenceToken: g.FenceToken,
					ScopeName: g.ScopeName, BootID: g.BootID,
				})
				if authErr != nil {
					return
				}
				res, launchErr := sup.Launch(ctx, scope, auth)
				if launchErr == nil && res.Started {
					launchStarted.Store(true)
				}
			}()

			var cancelSealed atomic.Bool
			go func() {
				defer wg.Done()
				close(barrier)
				sealed, _, cancelErr := sup.Gate().CancelOrSeal(ctx, g.Key, contract.TerminationCancelled)
				if cancelErr == nil && sealed {
					cancelSealed.Store(true)
				}
				_, _ = sup.SealAndDrain(ctx, scope, contract.TerminationCancelled)
			}()

			wg.Wait()
			if !cancelSealed.Load() {
				t.Fatalf("iter %d: CancelOrSeal did not seal gate", iter)
			}
			launches := sup.LaunchCount(g.Key)
			if launches > 1 || backend.TotalExecCount() > 1 {
				t.Fatalf("iter %d: duplicate launch sup=%d backend=%d", iter, launches, backend.TotalExecCount())
			}
			if launchStarted.Load() && launches != 1 {
				t.Fatalf("iter %d: inconsistent launch count %d when launchStarted=true", iter, launches)
			}
			// Final drain must prove safe reuse (gate sealed + 0 procs).
			ev, drainErr := sup.SealAndDrain(ctx, scope, contract.TerminationCancelled)
			if drainErr != nil || !ev.ProvesSafeReuse() {
				t.Fatalf("iter %d: post-race drain not empty: ev=%+v err=%v", iter, ev, drainErr)
			}
		}
	})
}

func TestCleanupBeforeReuse_EscapedProcsQuarantineAndRecovery(t *testing.T) {
	ctx := context.Background()
	g1, clk := fixtureGrant(t, contract.EnforcementTestDouble)
	// Pool envelope fits exactly ONE grant at a time!
	owner := newInMemoryPoolOwner(clk, g1.Key.Authority.PoolID, g1.GrantedVector, contract.EnforcementTestDouble)
	if err := owner.SeedHeldGrant(g1); err != nil {
		t.Fatalf("SeedHeldGrant: %v", err)
	}

	backend := NewTestDoubleBackend(TestDoubleFaults{EscapeCleanupProcs: 2})
	sup, err := NewSupervisor(Config{
		Owner:             owner,
		Backend:           backend,
		Clock:             clk,
		InitialOwnerEpoch: 1,
	})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}

	// Run 1 finishes with 2 escaped processes -> SealAndDrain fails with ErrScopeNotEmpty,
	// CloseHold quarantines the hold (NEVER closes it!), and capacity stays reserved.
	res1, runErr := sup.RunManaged(ctx, ManagedRunRequest{
		Grant: g1,
		Workload: WorkloadPayload{
			CustomRun: func(_ context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (ExecutionOutcome, error) {
				return ExecutionOutcome{ExitCode: 0, ExecutionReceiptRef: "rcpt-escaped"}, nil
			},
		},
	})
	if !errors.Is(runErr, contract.ErrScopeNotEmpty) {
		t.Fatalf("expected ErrScopeNotEmpty on escaped procs, got %v", runErr)
	}
	if res1.ScopeEvidence == nil || res1.ScopeEvidence.ProvesSafeReuse() {
		t.Fatalf("escaped scope evidence must NOT prove safe reuse: %+v", res1.ScopeEvidence)
	}
	if res1.TerminalReceipt == nil || res1.TerminalReceipt.FinalState != contract.ExecQuarantined {
		t.Fatalf("expected ExecQuarantined receipt, got %+v", res1.TerminalReceipt)
	}
	if st, ok := owner.HoldState(g1.Key); !ok || st != contract.ExecQuarantined {
		t.Fatalf("expected owner hold state quarantined, got %q (ok=%v)", st, ok)
	}

	// Attempt to submit Run 2 while Run 1 is quarantined MUST NOT reuse capacity!
	profile := contract.ResourceProfile{
		ProfileID:       "prof-standard",
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassTest,
		Vector:          g1.GrantedVector,
		MaxRuntime:      2 * time.Minute,
	}
	key2 := g1.Key
	key2.Attempt = 2
	req2, err := NewExecutionRequest(ExecutionRequestParams{
		Key:                 key2,
		Profile:             profile,
		RecipeDigest:        DigestDomainString("recipe", "run-2"),
		InputSnapshotDigest: DigestDomainString("input", "snap-2"),
		PermittedScope:      "/workspace/repo",
		Clock:               clk,
	})
	if err != nil {
		t.Fatalf("NewExecutionRequest: %v", err)
	}
	subDenied, err := owner.Submit(ctx, req2)
	if err != nil {
		t.Fatalf("Submit while quarantined unexpected err: %v", err)
	}
	if subDenied.Status != contract.SubmitDenied || subDenied.Grant != nil {
		t.Fatalf("expected Submit denied while Run 1 quarantined, got %+v", subDenied)
	}

	// Attempting to PrepareScope on the still-occupied scopeName MUST fail closed.
	gDupScope := g1
	gDupScope.Key.Attempt = 3
	if _, err := sup.PrepareScope(ctx, gDupScope); !errors.Is(err, contract.ErrScopeNotEmpty) {
		t.Fatalf("expected ErrScopeNotEmpty preparing occupied scope, got %v", err)
	}

	// Clear escaped processes and run reconciliation -> ExecQuarantined -> ExecClosed -> capacity freed!
	backend.ClearEscapedProcs(g1.ScopeName)
	rep, err := sup.ReconcileScopes(ctx, g1.Key.Authority.PoolID, []ReconcileHold{{
		Grant:             g1,
		TerminationReason: contract.TerminationResultUnknown,
	}}, ReconcileOptions{})
	if err != nil {
		t.Fatalf("ReconcileScopes: %v", err)
	}
	if rep.ShouldCordonPool || len(rep.DrainedHolds) != 1 || len(rep.Receipts) != 1 || rep.Receipts[0].FinalState != contract.ExecClosed {
		t.Fatalf("unexpected reconcile report: %+v", rep)
	}
	if st, ok := owner.HoldState(g1.Key); !ok || st != contract.ExecClosed {
		t.Fatalf("expected Run 1 closed after recovery, got %q", st)
	}

	// Now Run 2 can acquire the freed capacity cleanly!
	subOK, err := owner.Submit(ctx, req2)
	if err != nil || subOK.Grant == nil || subOK.State != contract.ExecHeld {
		t.Fatalf("expected Run 2 admitted after Run 1 closed, got receipt=%+v err=%v", subOK, err)
	}
}

func TestOrphanScopeDetectionAndPoolCordon(t *testing.T) {
	ctx := context.Background()
	g, clk := fixtureGrant(t, contract.EnforcementTestDouble)
	backend := NewTestDoubleBackend(TestDoubleFaults{})
	sup, err := NewSupervisor(Config{
		Backend:           backend,
		Clock:             clk,
		InitialOwnerEpoch: 1,
	})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}

	// Prepare one tracked scope in pool-A and one in pool-B.
	if _, err := sup.PrepareScope(ctx, g); err != nil {
		t.Fatalf("PrepareScope pool-A: %v", err)
	}
	gOtherPool := g
	gOtherPool.Key.Authority.PoolID = "pool-other"
	gOtherPool.Key.Attempt = 99
	gOtherPool.ReservationID = "res-other-pool"
	gOtherPool.ScopeName = "nectere-lease-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.service"
	if _, err := sup.PrepareScope(ctx, gOtherPool); err != nil {
		t.Fatalf("PrepareScope pool-other: %v", err)
	}

	// Inject unrecognized orphan OS scope.
	orphanUnit := "nectere-lease-ffffffffffffffffffffffffffffffff.service"
	backend.InjectOrphanScope(orphanUnit, 2)

	insp, err := sup.InspectScope(ctx, orphanUnit)
	if err != nil {
		t.Fatalf("InspectScope orphan: %v", err)
	}
	if insp.OwnerKnown || !insp.Active || insp.RemainingProcs != 2 {
		t.Fatalf("expected unknown active orphan with 2 procs, got %+v", insp)
	}

	// EnumerateScopes for g's pool must include g (OwnerKnown=true) and orphan
	// (OwnerKnown=false), while excluding pool-other's known scope.
	listed, err := sup.EnumerateScopes(ctx, g.Key.Authority.PoolID)
	if err != nil {
		t.Fatalf("EnumerateScopes: %v", err)
	}
	if len(listed) != 2 {
		t.Fatalf("expected 2 enumerated scopes (tracked + orphan), got %d: %+v", len(listed), listed)
	}
	var sawTracked, sawOrphan bool
	for _, s := range listed {
		switch s.ScopeName {
		case g.ScopeName:
			if !s.OwnerKnown || s.ReservationID != g.ReservationID {
				t.Fatalf("tracked scope metadata wrong: %+v", s)
			}
			sawTracked = true
		case orphanUnit:
			if s.OwnerKnown || !s.Active || s.RemainingProcs != 2 {
				t.Fatalf("orphan scope metadata wrong: %+v", s)
			}
			sawOrphan = true
		default:
			t.Fatalf("unexpected scope %q in pool %q enumeration", s.ScopeName, g.Key.Authority.PoolID)
		}
	}
	if !sawTracked || !sawOrphan {
		t.Fatalf("missing tracked=%v or orphan=%v", sawTracked, sawOrphan)
	}

	// ReconcileScopes must flag ShouldCordonPool=true even if DrainOrphans=true drains it.
	rep, err := sup.ReconcileScopes(ctx, g.Key.Authority.PoolID, nil, ReconcileOptions{DrainOrphans: true})
	if err != nil {
		t.Fatalf("ReconcileScopes: %v", err)
	}
	if !rep.ShouldCordonPool || len(rep.OrphanScopes) != 1 || rep.OrphanScopes[0].ScopeName != orphanUnit {
		t.Fatalf("expected ShouldCordonPool=true with orphan %q, got %+v", orphanUnit, rep)
	}
	// Orphan should be sealed and drained empty now.
	afterOrphan, err := sup.InspectScope(ctx, orphanUnit)
	if err != nil || afterOrphan.Active || afterOrphan.RemainingProcs != 0 || !afterOrphan.GateSealed {
		t.Fatalf("expected orphan drained and sealed, got %+v err=%v", afterOrphan, err)
	}
}

func TestLateStartInvalidationAndAuthorityMatrix(t *testing.T) {
	ctx := context.Background()

	t.Run("expired_utc_start_window", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementTestDouble)
		sup, _ := NewSupervisor(Config{Backend: NewTestDoubleBackend(TestDoubleFaults{}), Clock: clk, InitialOwnerEpoch: 1})
		scope, err := sup.PrepareScope(ctx, g)
		if err != nil {
			t.Fatalf("PrepareScope: %v", err)
		}
		clk.JumpUTC(10 * time.Minute)
		_, err = sup.Gate().TryConsumeStart(ctx, contract.StartAuthorizationRequest{
			Caller: contract.CallerSupervisor, Key: g.Key, OwnerEpoch: g.OwnerEpoch,
			ReservationID: g.ReservationID, FenceToken: g.FenceToken,
			ScopeName: scope.ScopeName, BootID: scope.BootID,
		})
		if !errors.Is(err, contract.ErrStaleAuthority) {
			t.Fatalf("expected ErrStaleAuthority on expired UTC window, got %v", err)
		}
	})

	t.Run("suspend_boot_deadline_survives_backward_utc_jump", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementTestDouble)
		sup, _ := NewSupervisor(Config{Backend: NewTestDoubleBackend(TestDoubleFaults{}), Clock: clk, InitialOwnerEpoch: 1})
		scope, err := sup.PrepareScope(ctx, g)
		if err != nil {
			t.Fatalf("PrepareScope: %v", err)
		}
		// Jump UTC backward 30m, then suspend past StartByBoot!
		clk.JumpUTC(-30 * time.Minute)
		clk.AdvanceSuspend(2 * time.Minute)
		_, err = sup.Gate().TryConsumeStart(ctx, contract.StartAuthorizationRequest{
			Caller: contract.CallerSupervisor, Key: g.Key, OwnerEpoch: g.OwnerEpoch,
			ReservationID: g.ReservationID, FenceToken: g.FenceToken,
			ScopeName: scope.ScopeName, BootID: scope.BootID,
		})
		if !errors.Is(err, contract.ErrStaleAuthority) {
			t.Fatalf("expected ErrStaleAuthority after suspend past StartByBoot despite backward UTC jump, got %v", err)
		}
	})

	t.Run("reboot_invalidates_prepare_and_start", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementTestDouble)
		sup, _ := NewSupervisor(Config{Backend: NewTestDoubleBackend(TestDoubleFaults{}), Clock: clk, InitialOwnerEpoch: 1})
		scope, err := sup.PrepareScope(ctx, g)
		if err != nil {
			t.Fatalf("PrepareScope: %v", err)
		}
		clk.Reboot("boot-02", clk.NowUTC().Add(5*time.Second))
		_, err = sup.Gate().TryConsumeStart(ctx, contract.StartAuthorizationRequest{
			Caller: contract.CallerSupervisor, Key: g.Key, OwnerEpoch: g.OwnerEpoch,
			ReservationID: g.ReservationID, FenceToken: g.FenceToken,
			ScopeName: scope.ScopeName, BootID: scope.BootID,
		})
		if !errors.Is(err, contract.ErrRebootInvalidated) {
			t.Fatalf("expected ErrRebootInvalidated after reboot, got %v", err)
		}
		// Also fails on PrepareScope for a fresh grant carrying old boot ID.
		g2 := g
		g2.Key.Attempt = 2
		g2.ScopeName = "nectere-lease-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.service"
		if _, err := sup.PrepareScope(ctx, g2); !errors.Is(err, contract.ErrRebootInvalidated) {
			t.Fatalf("expected ErrRebootInvalidated in PrepareScope, got %v", err)
		}
	})

	t.Run("stale_owner_epoch_and_replayed_nonce", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementTestDouble)
		sup, _ := NewSupervisor(Config{Backend: NewTestDoubleBackend(TestDoubleFaults{}), Clock: clk, InitialOwnerEpoch: 1})
		scope, err := sup.PrepareScope(ctx, g)
		if err != nil {
			t.Fatalf("PrepareScope: %v", err)
		}
		auth, err := sup.Gate().TryConsumeStart(ctx, contract.StartAuthorizationRequest{
			Caller: contract.CallerSupervisor, Key: g.Key, OwnerEpoch: 1,
			ReservationID: g.ReservationID, FenceToken: g.FenceToken,
			ScopeName: scope.ScopeName, BootID: scope.BootID,
		})
		if err != nil || !auth.Authorized {
			t.Fatalf("first TryConsumeStart: auth=%+v err=%v", auth, err)
		}
		// Second TryConsumeStart must fail (one-use).
		if _, err := sup.Gate().TryConsumeStart(ctx, contract.StartAuthorizationRequest{
			Caller: contract.CallerSupervisor, Key: g.Key, OwnerEpoch: 1,
			ReservationID: g.ReservationID, FenceToken: g.FenceToken,
			ScopeName: scope.ScopeName, BootID: scope.BootID,
		}); !errors.Is(err, contract.ErrLaunchGateSealed) {
			t.Fatalf("replayed TryConsumeStart must fail with ErrLaunchGateSealed, got %v", err)
		}
		// First Launch succeeds; replaying same StartAuthorization nonce fails closed.
		if _, err := sup.Launch(ctx, scope, auth); err != nil {
			t.Fatalf("first Launch: %v", err)
		}
		if _, err := sup.Launch(ctx, scope, auth); !errors.Is(err, contract.ErrLaunchGateSealed) {
			t.Fatalf("replayed Launch must fail with ErrLaunchGateSealed, got %v", err)
		}
		// Advance epoch invalidates new unstarted grant with stale epoch.
		if err := sup.Gate().AdvanceOwnerEpoch(2); err != nil {
			t.Fatalf("AdvanceOwnerEpoch: %v", err)
		}
		gStale := g
		gStale.Key.Attempt = 2
		gStale.ScopeName = "nectere-lease-cccccccccccccccccccccccccccccccc.service"
		if _, err := sup.PrepareScope(ctx, gStale); !errors.Is(err, contract.ErrStaleAuthority) {
			t.Fatalf("expected ErrStaleAuthority for stale epoch grant, got %v", err)
		}
	})

	t.Run("non_supervisor_cannot_consume_start_or_close_hold", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementTestDouble)
		owner := newInMemoryPoolOwner(clk, g.Key.Authority.PoolID, g.GrantedVector, contract.EnforcementTestDouble)
		_ = owner.SeedHeldGrant(g)
		sup, _ := NewSupervisor(Config{Owner: owner, Backend: NewTestDoubleBackend(TestDoubleFaults{}), Clock: clk, InitialOwnerEpoch: 1})
		scope, _ := sup.PrepareScope(ctx, g)

		for _, badCaller := range []contract.CallerKind{contract.CallerRunner, contract.CallerObserver, contract.CallerOptimizer, contract.CallerMemoria} {
			if _, err := sup.Gate().TryConsumeStart(ctx, contract.StartAuthorizationRequest{
				Caller: badCaller, Key: g.Key, OwnerEpoch: g.OwnerEpoch,
				ReservationID: g.ReservationID, FenceToken: g.FenceToken,
				ScopeName: scope.ScopeName, BootID: scope.BootID,
			}); !errors.Is(err, contract.ErrAuthorityDenied) {
				t.Fatalf("caller %q TryConsumeStart expected ErrAuthorityDenied, got %v", badCaller, err)
			}
			if _, err := sup.CompletePendingClose(ctx, contract.CloseHoldRequest{
				Caller: badCaller, Key: g.Key, OwnerEpoch: g.OwnerEpoch,
				ReservationID: g.ReservationID, FenceToken: g.FenceToken,
			}); !errors.Is(err, contract.ErrAuthorityDenied) {
				t.Fatalf("caller %q CompletePendingClose expected ErrAuthorityDenied, got %v", badCaller, err)
			}
		}
	})
}

func TestVisibilityBoundary_InterruptionBothSidesAndLostAck(t *testing.T) {
	ctx := context.Background()

	t.Run("interrupt_before_authorize_start_epoch_bump", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementTestDouble)
		owner := newInMemoryPoolOwner(clk, g.Key.Authority.PoolID, g.GrantedVector, contract.EnforcementTestDouble)
		_ = owner.SeedHeldGrant(g)
		backend := NewTestDoubleBackend(TestDoubleFaults{})

		var sup *Supervisor
		var err error
		sup, err = NewSupervisor(Config{
			Owner:             owner,
			Backend:           backend,
			Clock:             clk,
			InitialOwnerEpoch: 1,
			OnBeforeAuthorizeStart: func(_ context.Context, _ contract.PreparedScope) error {
				// Owner crashes & restarts at epoch 2 BEFORE AuthorizeStart!
				owner.AdvanceEpoch(2)
				return sup.Gate().AdvanceOwnerEpoch(2)
			},
		})
		if err != nil {
			t.Fatalf("NewSupervisor: %v", err)
		}
		res, runErr := sup.RunManaged(ctx, ManagedRunRequest{Grant: g})
		if !errors.Is(runErr, contract.ErrLaunchGateSealed) && !errors.Is(runErr, contract.ErrStaleAuthority) {
			t.Fatalf("expected stale/sealed error before AuthorizeStart, got %v", runErr)
		}
		if backend.TotalExecCount() != 0 || sup.LaunchCount(g.Key) != 0 {
			t.Fatalf("expected 0 physical launches, got backend=%d sup=%d", backend.TotalExecCount(), sup.LaunchCount(g.Key))
		}
		if res.TerminalReceipt == nil || res.TerminalReceipt.FinalState != contract.ExecClosed {
			t.Fatalf("expected clean closed terminal receipt after pre-start epoch bump, got %+v", res.TerminalReceipt)
		}
	})

	t.Run("lost_authorize_start_ack_no_retry_clean_recovery", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementTestDouble)
		owner := newInMemoryPoolOwner(clk, g.Key.Authority.PoolID, g.GrantedVector, contract.EnforcementTestDouble)
		_ = owner.SeedHeldGrant(g)
		owner.lostAuthorizeAck = true
		backend := NewTestDoubleBackend(TestDoubleFaults{})

		sup, err := NewSupervisor(Config{
			Owner:             owner,
			Backend:           backend,
			Clock:             clk,
			InitialOwnerEpoch: 1,
		})
		if err != nil {
			t.Fatalf("NewSupervisor: %v", err)
		}
		res, runErr := sup.RunManaged(ctx, ManagedRunRequest{Grant: g})
		if !errors.Is(runErr, contract.ErrOwnerUnavailable) {
			t.Fatalf("expected ErrOwnerUnavailable on lost AuthorizeStart ack, got %v", runErr)
		}
		if !sup.Gate().AuthAmbiguous(g.Key) {
			t.Fatalf("expected gate to mark AuthAmbiguous=true after lost AuthorizeStart ack")
		}
		if backend.TotalExecCount() != 0 || sup.LaunchCount(g.Key) != 0 {
			t.Fatalf("must NOT launch on ambiguous AuthorizeStart: backend=%d sup=%d", backend.TotalExecCount(), sup.LaunchCount(g.Key))
		}
		// Settlement still closes the owner hold cleanly (starting -> draining -> closed)!
		if res.TerminalReceipt == nil || res.TerminalReceipt.FinalState != contract.ExecClosed || res.TerminalReceipt.TerminationReason != contract.TerminationResultUnknown {
			t.Fatalf("expected closed receipt with result_unknown, got %+v", res.TerminalReceipt)
		}
		// Retrying TryConsumeStart MUST fail closed!
		if _, retryErr := sup.Gate().TryConsumeStart(ctx, contract.StartAuthorizationRequest{
			Caller: contract.CallerSupervisor, Key: g.Key, OwnerEpoch: g.OwnerEpoch,
			ReservationID: g.ReservationID, FenceToken: g.FenceToken,
			ScopeName: g.ScopeName, BootID: g.BootID,
		}); !errors.Is(retryErr, contract.ErrLaunchGateSealed) {
			t.Fatalf("retrying ambiguous start must fail with ErrLaunchGateSealed, got %v", retryErr)
		}
	})

	t.Run("crash_after_authorize_start_before_os_spawn", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementTestDouble)
		owner := newInMemoryPoolOwner(clk, g.Key.Authority.PoolID, g.GrantedVector, contract.EnforcementTestDouble)
		_ = owner.SeedHeldGrant(g)
		backend := NewTestDoubleBackend(TestDoubleFaults{CrashBeforeLaunch: true})
		sup, _ := NewSupervisor(Config{Owner: owner, Backend: backend, Clock: clk, InitialOwnerEpoch: 1})

		res, runErr := sup.RunManaged(ctx, ManagedRunRequest{Grant: g})
		if !errors.Is(runErr, ErrCrashBeforeLaunch) {
			t.Fatalf("expected ErrCrashBeforeLaunch, got %v", runErr)
		}
		if res.Launch.Started || res.Launch.TerminationReason != contract.TerminationNoStart {
			t.Fatalf("expected Started=false + TerminationNoStart, got %+v", res.Launch)
		}
		if sup.LaunchCount(g.Key) != 0 || backend.TotalExecCount() != 0 {
			t.Fatalf("expected 0 launches, got sup=%d backend=%d", sup.LaunchCount(g.Key), backend.TotalExecCount())
		}
		if res.TerminalReceipt == nil || res.TerminalReceipt.FinalState != contract.ExecClosed {
			t.Fatalf("expected closed settlement after pre-launch crash, got %+v", res.TerminalReceipt)
		}
		// Replaying the burned StartAuthorization nonce must fail closed!
		backend.SetFaults(TestDoubleFaults{})
		if _, replayErr := sup.Launch(ctx, res.Scope, *res.Authorization); !errors.Is(replayErr, contract.ErrLaunchGateSealed) {
			t.Fatalf("replaying nonce after crash before spawn must fail with ErrLaunchGateSealed, got %v", replayErr)
		}
	})

	t.Run("crash_after_os_spawn_before_ack_and_reconcile", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementTestDouble)
		owner := newInMemoryPoolOwner(clk, g.Key.Authority.PoolID, g.GrantedVector, contract.EnforcementTestDouble)
		_ = owner.SeedHeldGrant(g)
		backend := NewTestDoubleBackend(TestDoubleFaults{CrashAfterLaunchBeforeAck: true})
		sup, _ := NewSupervisor(Config{Owner: owner, Backend: backend, Clock: clk, InitialOwnerEpoch: 1})

		scope, err := sup.PrepareScope(ctx, g)
		if err != nil {
			t.Fatalf("PrepareScope: %v", err)
		}
		auth, err := sup.Gate().TryConsumeStart(ctx, contract.StartAuthorizationRequest{
			Caller: contract.CallerSupervisor, Key: g.Key, OwnerEpoch: g.OwnerEpoch,
			ReservationID: g.ReservationID, FenceToken: g.FenceToken,
			ScopeName: scope.ScopeName, BootID: scope.BootID,
		})
		if err != nil {
			t.Fatalf("TryConsumeStart: %v", err)
		}
		launchRes, launchErr := sup.Launch(ctx, scope, auth)
		if !errors.Is(launchErr, ErrCrashAfterLaunchBeforeAck) || !launchRes.Started || launchRes.TerminationReason != contract.TerminationResultUnknown {
			t.Fatalf("expected CrashAfterLaunchBeforeAck + result_unknown, got res=%+v err=%v", launchRes, launchErr)
		}
		// Live OS scope is still running!
		insp, err := sup.InspectScope(ctx, scope.ScopeName)
		if err != nil || !insp.Active || insp.RemainingProcs != 1 {
			t.Fatalf("expected live active scope after crash-before-ack, got %+v err=%v", insp, err)
		}
		// Recovery reconciles: stops/drains scope, settles once, at-most-once launch count = 1.
		rep, err := sup.ReconcileScopes(ctx, g.Key.Authority.PoolID, []ReconcileHold{{
			Grant:             g,
			TerminationReason: contract.TerminationResultUnknown,
		}}, ReconcileOptions{})
		if err != nil || len(rep.DrainedHolds) != 1 || len(rep.Receipts) != 1 || rep.Receipts[0].FinalState != contract.ExecClosed {
			t.Fatalf("recovery reconcile failed: rep=%+v err=%v", rep, err)
		}
		if sup.LaunchCount(g.Key) != 1 || backend.TotalExecCount() != 1 {
			t.Fatalf("expected at-most-once launch=1, got sup=%d backend=%d", sup.LaunchCount(g.Key), backend.TotalExecCount())
		}
	})

	t.Run("lost_close_hold_ack_idempotent_replay_without_relaunch", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementTestDouble)
		owner := newInMemoryPoolOwner(clk, g.Key.Authority.PoolID, g.GrantedVector, contract.EnforcementTestDouble)
		_ = owner.SeedHeldGrant(g)
		// Drop CloseHold reply AFTER owner commits for first 2 attempts (exceeding retry=1).
		owner.failCloseLeft = 1
		owner.failCloseAfterOK = true
		backend := NewTestDoubleBackend(TestDoubleFaults{})
		sup, _ := NewSupervisor(Config{
			Owner:              owner,
			Backend:            backend,
			Clock:              clk,
			InitialOwnerEpoch:  1,
			CloseRetryAttempts: 1,
		})

		res, runErr := sup.RunManaged(ctx, ManagedRunRequest{Grant: g})
		if !errors.Is(runErr, contract.ErrOwnerUnavailable) {
			t.Fatalf("expected ErrOwnerUnavailable on lost CloseHold reply, got %v", runErr)
		}
		if res.PendingClose == nil {
			t.Fatalf("expected PendingClose to be populated for idempotent replay")
		}
		// Replaying CompletePendingClose returns the committed TerminalReceipt with ZERO re-launch!
		rec, err := sup.CompletePendingClose(ctx, *res.PendingClose)
		if err != nil || rec.FinalState != contract.ExecClosed {
			t.Fatalf("CompletePendingClose failed: rec=%+v err=%v", rec, err)
		}
		if sup.LaunchCount(g.Key) != 1 || backend.TotalExecCount() != 1 {
			t.Fatalf("lost CloseHold replay must NEVER re-launch: sup=%d backend=%d", sup.LaunchCount(g.Key), backend.TotalExecCount())
		}
	})
}

func TestIndependentWatchdogStopsOnSuspendOrRebootWithoutCoordinatorCancel(t *testing.T) {
	ctx := context.Background() // Intentionally NO deadline / never cancelled by coordinator!

	t.Run("suspend_past_stop_by_boot_triggers_timeout", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementTestDouble)
		owner := newInMemoryPoolOwner(clk, g.Key.Authority.PoolID, g.GrantedVector, contract.EnforcementTestDouble)
		_ = owner.SeedHeldGrant(g)

		startedCh := make(chan struct{})
		backend := NewTestDoubleBackend(TestDoubleFaults{})
		sup, _ := NewSupervisor(Config{
			Owner:                owner,
			Backend:              backend,
			Clock:                clk,
			InitialOwnerEpoch:    1,
			WatchdogPollInterval: 5 * time.Millisecond,
		})

		var (
			res    ManagedRunResult
			runErr error
			wg     sync.WaitGroup
		)
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, runErr = sup.RunManaged(ctx, ManagedRunRequest{
				Grant: g,
				Workload: WorkloadPayload{
					CustomRun: func(runCtx context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (ExecutionOutcome, error) {
						close(startedCh)
						<-runCtx.Done()
						return ExecutionOutcome{ExitCode: 1}, runCtx.Err()
					},
				},
			})
		}()

		<-startedCh
		// Simulate system suspend pushing BootElapsed beyond StopByBoot while coordinator never cancels ctx!
		clk.AdvanceSuspend(15 * time.Minute)
		wg.Wait()

		if runErr == nil {
			t.Fatalf("expected watchdog cancellation error")
		}
		if res.Launch.TerminationReason != contract.TerminationTimeout {
			t.Fatalf("expected TerminationTimeout from watchdog, got %q", res.Launch.TerminationReason)
		}
		if res.ScopeEvidence == nil || !res.ScopeEvidence.ProvesSafeReuse() {
			t.Fatalf("expected drained empty scope after watchdog stop, got %+v", res.ScopeEvidence)
		}
		if res.TerminalReceipt == nil || res.TerminalReceipt.FinalState != contract.ExecClosed {
			t.Fatalf("expected closed settlement after watchdog stop, got %+v", res.TerminalReceipt)
		}
	})

	t.Run("reboot_during_run_triggers_revoked", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementTestDouble)
		startedCh := make(chan struct{})
		sup, _ := NewSupervisor(Config{
			Backend:              NewTestDoubleBackend(TestDoubleFaults{}),
			Clock:                clk,
			InitialOwnerEpoch:    1,
			WatchdogPollInterval: 5 * time.Millisecond,
		})

		var (
			res ManagedRunResult
			wg  sync.WaitGroup
		)
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, _ = sup.RunManaged(ctx, ManagedRunRequest{
				Grant: g,
				Workload: WorkloadPayload{
					CustomRun: func(runCtx context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (ExecutionOutcome, error) {
						close(startedCh)
						<-runCtx.Done()
						return ExecutionOutcome{ExitCode: 1}, runCtx.Err()
					},
				},
			})
		}()

		<-startedCh
		clk.Reboot("boot-99", clk.NowUTC().Add(time.Second))
		wg.Wait()

		if res.Launch.TerminationReason != contract.TerminationRevoked {
			t.Fatalf("expected TerminationRevoked on boot ID change, got %q", res.Launch.TerminationReason)
		}
	})
}
