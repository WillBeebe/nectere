package admission

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/commons"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// --- Regression 1: Resolved EnforcementMode / HostOS Passed Consistently to Commons & Supervisor ---

func TestDefaultEnforcementModeAndHostOSResolution(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 6, 30, 0, 0, time.UTC), "boot-def-1")
	backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})
	p1 := testProfile("p-1c-2g", 1000, 2048, 2*time.Minute)

	// Empty EnforcementMode and empty HostOS MUST resolve to backend.Mode()
	// (test_double) and backend.HostOS() BEFORE opening commons and supervisor,
	// so grants never mismatch supervisor.PrepareScope with ErrUnsupportedEnforcement.
	coord, rep, err := OpenAndCutover(ctx, Config{
		DBPath:          filepath.Join(dir, "defaults.db"),
		PoolID:          "pool-defaults",
		PoolIncarnation: "inc-1",
		OperatorCaps:    contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		ParentLimits:    contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		EnforcementMode: "", // intentionally omitted
		HostOS:          "", // intentionally omitted
		Clock:           clk,
		Backend:         backend,
		Profiles:        map[string]contract.ResourceProfile{p1.ProfileID: p1},
		StartWindow:     30 * time.Second,
	})
	if err != nil {
		t.Fatalf("OpenAndCutover with empty EnforcementMode/HostOS failed: %v", err)
	}
	defer coord.Close(ctx)

	if rep.Phase != PhaseActive {
		t.Fatalf("expected PhaseActive, got %s", rep.Phase)
	}

	auth := testLeaseAuth("pool-defaults", "inc-1", "runner-def", "swm-def", "swm-def", "t-def", "l-def")
	res, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    auth,
		InvocationID: "inv-def-1",
		Attempt:      1,
		Profile:      p1,
		Spec:         testLeaseSpec(dir, 100, 2048*1024*1024, 60),
		Workspace:    dir,
	})
	if err != nil {
		t.Fatalf("RunLeaseWorker with defaulted EnforcementMode/HostOS failed: %v", err)
	}
	if res.Grant.EnforcementMode != contract.EnforcementTestDouble || res.TerminalReceipt == nil || res.TerminalReceipt.FinalState != contract.ExecClosed {
		t.Fatalf("unexpected result with defaulted mode: grant=%s rcpt=%+v", res.Grant.EnforcementMode, res.TerminalReceipt)
	}

	// Non-Linux backend advertising cgroup_v2_systemd_bwrap with empty HostOS/EnforcementMode
	// MUST fail inside validateConfig BEFORE LegacyGate.PauseLegacyStarts is ever touched!
	badBackend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})
	badBackend.SetMode(contract.EnforcementCgroupV2SystemdBwrap)
	badBackend.SetHostOS("darwin")
	legacy := &recordingLegacyGate{}
	if _, _, err := OpenAndCutover(ctx, Config{
		DBPath:          filepath.Join(dir, "bad-darwin.db"),
		PoolID:          "pool-bad",
		PoolIncarnation: "inc-1",
		OperatorCaps:    contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		ParentLimits:    contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		EnforcementMode: "",
		HostOS:          "",
		Clock:           clk,
		Backend:         badBackend,
		LegacyGate:      legacy,
	}); err == nil {
		t.Fatal("expected darwin + cgroup_v2_systemd_bwrap with defaulted HostOS/Mode to fail closed")
	}
	if calls := legacy.snapshotCalls(); len(calls) != 0 {
		t.Fatalf("LegacyGate MUST NOT be mutated before config validation completes; calls=%v", calls)
	}
}

// --- Regression 2: EventBridge StreamKey Monotonicity, Restart Pressure IDs, Transient Errors & Ordering ---

type trackingTurnObserver struct {
	mu           sync.Mutex
	tracker      *contract.TurnSequenceTracker
	seenEventIDs map[string]int
	events       []contract.TurnEvent
	failNext     atomic.Int32
	failErr      error
	gapCount     int
	outOfOrder   int
	dupCount     int
}

func newTrackingTurnObserver() *trackingTurnObserver {
	return &trackingTurnObserver{
		tracker:      contract.NewTurnSequenceTracker(),
		seenEventIDs: make(map[string]int),
		failErr:      errors.New("transient observer failure"),
	}
}

func (o *trackingTurnObserver) ObserveTurn(_ context.Context, ev contract.TurnEvent) error {
	if err := ev.Validate(); err != nil {
		return err
	}
	if o.failNext.Load() > 0 && o.failNext.Add(-1) >= 0 {
		return o.failErr
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.seenEventIDs[ev.EventID]++
	if o.seenEventIDs[ev.EventID] > 1 {
		o.dupCount++
	}
	obs, err := o.tracker.Observe(ev)
	if err != nil {
		return err
	}
	if obs.GapDetected {
		o.gapCount++
	}
	if obs.OutOfOrder {
		o.outOfOrder++
	}
	if obs.Duplicate {
		o.dupCount++
	}
	o.events = append(o.events, ev)
	return nil
}

func (o *trackingTurnObserver) DriverCoverage() []contract.DriverCoverageStatus { return nil }

func (o *trackingTurnObserver) stats() (total, gaps, outOfOrder, dups int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.events), o.gapCount, o.outOfOrder, o.dupCount
}

func TestEventBridgeTurnSequenceTrackerRotationRestartRetryAndConcurrency(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "bridge.db")
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 6, 30, 0, 0, time.UTC), "boot-br-1")
	backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})
	p1 := testProfile("p-1c-2g", 1000, 2048, 2*time.Minute)

	// Verify "grant_issued" (which consumes capacity) is NOT mapped to PhaseCapacityRelease.
	if phase, ok := mapPoolEventToTurnPhase("grant_issued"); ok {
		t.Fatalf("grant_issued consumes capacity and must not map to %q", phase)
	}

	obs := newTrackingTurnObserver()
	baseCfg := Config{
		DBPath:          dbPath,
		PoolID:          "pool-br",
		PoolIncarnation: "inc-1",
		OperatorCaps:    contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		ParentLimits:    contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		EnforcementMode: contract.EnforcementTestDouble,
		HostOS:          "linux",
		Clock:           clk,
		Backend:         backend,
		Profiles:        map[string]contract.ResourceProfile{p1.ProfileID: p1},
		TurnObserver:    obs,
		StartWindow:     30 * time.Second,
	}

	coord1, _, err := OpenAndCutover(ctx, baseCfg)
	if err != nil {
		t.Fatalf("OpenAndCutover #1: %v", err)
	}
	coord1.EventBridge().RegisterWaitingSwarm("swm-b", "swm-b")

	// 1. Emit events on inc-1:e1 + SetPressure before restart.
	auth1 := testLeaseAuth("pool-br", "inc-1", "runner-1", "swm-a", "swm-a", "t-1", "l-1")
	if _, err := coord1.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    auth1,
		InvocationID: "inv-br-1",
		Attempt:      1,
		Profile:      p1,
		Spec:         testLeaseSpec(dir, 100, 2048*1024*1024, 60),
		Workspace:    dir,
	}); err != nil {
		t.Fatalf("RunLeaseWorker #1: %v", err)
	}
	if _, err := coord1.EventBridge().PumpOnce(ctx); err != nil {
		t.Fatalf("PumpOnce #1: %v", err)
	}
	if err := coord1.SetPressure(ctx, contract.ResourcePressure{CPUPressureHigh: true, PauseStarts: true}); err != nil {
		t.Fatalf("SetPressure pre-restart: %v", err)
	}
	if err := coord1.Close(ctx); err != nil {
		t.Fatalf("Close coord1: %v", err)
	}

	// 2. Restart coordinator on same inc-1 (epoch 1 -> 2) wired to SAME TurnObserver:
	// post-restart SetPressure #1 MUST NOT collide on EventID with pre-restart #1!
	cfg2 := baseCfg
	cfg2.AllowExistingIncarnation = true
	coord2, _, err := OpenAndCutover(ctx, cfg2)
	if err != nil {
		t.Fatalf("OpenAndCutover #2 (restart): %v", err)
	}
	defer coord2.Close(ctx)
	coord2.EventBridge().RegisterWaitingSwarm("swm-b", "swm-b")

	if err := coord2.SetPressure(ctx, contract.ResourcePressure{CPUPressureHigh: false, PauseStarts: false}); err != nil {
		t.Fatalf("SetPressure post-restart: %v", err)
	}

	// 3. Rotate incarnation inc-1:e2 -> inc-2:e3 and PumpOnce:
	// TurnStreamKey{Runtime, "inc-2:e3", "swm-b", ""} MUST reset MonotonicSeq to 1 (0 gaps!).
	if _, err := coord2.RotateIncarnation(ctx, "inc-2"); err != nil {
		t.Fatalf("RotateIncarnation: %v", err)
	}
	if _, err := coord2.EventBridge().PumpOnce(ctx); err != nil {
		t.Fatalf("PumpOnce after rotation: %v", err)
	}

	// 4. Transient TurnObserver error + transient BlockedReevalHandler error:
	// cursor MUST NOT advance until dispatch succeeds, and retry MUST NOT skip seq or duplicate ObserveTurn!
	var handlerFails atomic.Int32
	var handlerCalls atomic.Int32
	coord2.EventBridge().OnBlockedReeval(func(_ context.Context, _ BlockedReevalEvent) error {
		handlerCalls.Add(1)
		if handlerFails.Load() > 0 && handlerFails.Add(-1) >= 0 {
			return errors.New("transient handler error")
		}
		return nil
	})

	// Trigger a demand update event on inc-2:e3.
	if _, err := coord2.PublishDemand(ctx, contract.DemandSpec{
		PoolID:       "pool-br",
		RootSwarmID:  "swm-a",
		SwarmID:      "swm-a",
		DemandRev:    1,
		DesiredSlots: 2,
		PriorityBand: contract.PriorityNormal,
		UpdatedAt:    clk.NowUTC(),
	}); err != nil {
		t.Fatalf("PublishDemand: %v", err)
	}

	// Fail ObserveTurn once -> PumpOnce fails, cursor NOT advanced, retry succeeds with zero gap!
	obs.failNext.Store(1)
	if _, err := coord2.EventBridge().PumpOnce(ctx); !errors.Is(err, obs.failErr) {
		t.Fatalf("expected transient ObserveTurn error, got %v", err)
	}
	// Now fail handler once AFTER ObserveTurn succeeds -> retry must NOT re-call ObserveTurn!
	handlerFails.Store(1)
	if _, err := coord2.EventBridge().PumpOnce(ctx); err == nil {
		t.Fatal("expected transient handler error")
	}
	emitted, err := coord2.EventBridge().PumpOnce(ctx)
	if err != nil || len(emitted) != 1 || emitted[0].Phase != contract.PhaseDemandChange {
		t.Fatalf("expected clean retry delivery of PhaseDemandChange, got emitted=%+v err=%v", emitted, err)
	}

	// 5. Concurrent RunPump + SetPressure race test: strictly monotonic with 0 out-of-order / 0 gaps!
	pumpCtx, pumpCancel := context.WithCancel(ctx)
	pumpDone := make(chan error, 1)
	go func() {
		pumpDone <- coord2.EventBridge().RunPump(pumpCtx)
	}()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 8; i++ {
			_ = coord2.SetPressure(ctx, contract.ResourcePressure{CPUPressureHigh: i%2 == 0, PauseStarts: false})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 2; i <= 9; i++ {
			_, _ = coord2.PublishDemand(ctx, contract.DemandSpec{
				PoolID:       "pool-br",
				RootSwarmID:  "swm-a",
				SwarmID:      "swm-a",
				DemandRev:    uint64(i),
				DesiredSlots: 1 + (i % 2),
				PriorityBand: contract.PriorityNormal,
				UpdatedAt:    clk.NowUTC(),
			})
		}
	}()
	wg.Wait()
	time.Sleep(50 * time.Millisecond)
	pumpCancel()
	<-pumpDone

	total, gaps, outOfOrder, dups := obs.stats()
	if total == 0 || gaps != 0 || outOfOrder != 0 || dups != 0 {
		t.Fatalf("EventBridge sequence/dedupe invariant violated: total=%d gaps=%d outOfOrder=%d dups=%d", total, gaps, outOfOrder, dups)
	}
}

// --- Regression 3: Rollback Cancels Active UDS + AdaptBrokerRun + Queued Work, Serializes Concurrent Re-Entry, and Preserves Cordoned Idempotent Replay ---

func TestRollbackUDSQueuedAndConcurrent(t *testing.T) {
	ctx := context.Background()
	legacy := &recordingLegacyGate{}
	// Keep Unix socket path short (<60 bytes) regardless of test runner TMPDIR length.
	sockDir, err := os.MkdirTemp("", "adm-*")
	if err != nil {
		t.Fatalf("MkdirTemp for UDS socket: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	coord, backend, clk, dir := openTestCoordinator(t, func(c *Config) {
		// 2 slots total (2000m/4096MiB): 1 for UDS RunnerClient active, 1 for AdaptBrokerRun active,
		// so the next 2 submissions (1 direct coord.Submit + 1 UDS runner.Owner().Submit) stay ExecQueued!
		c.OperatorCaps = contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}
		c.ParentLimits = contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}
		c.SocketPath = filepath.Join(sockDir, "rb.sock")
		c.LegacyGate = legacy
	})

	sockPath := coord.SocketPath()
	supUDSOwner := commons.DialLocalClient(sockPath, contract.CallerSupervisor, "sup-uds-rb")
	defer supUDSOwner.CloseIdleConnections()
	supUDS, err := supervisor.NewSupervisor(supervisor.Config{
		Owner:             supUDSOwner,
		Backend:           backend,
		Clock:             clk,
		InitialOwnerEpoch: coord.Owner().OwnerEpoch(),
		HostOS:            "linux",
		DrainTimeout:      5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewSupervisor UDS: %v", err)
	}
	runnerUDS, err := NewRunnerClient(RunnerClientConfig{
		SocketPath: sockPath,
		RunnerID:   "runner-uds",
		Supervisor: supUDS,
		Clock:      clk,
	})
	if err != nil {
		t.Fatalf("NewRunnerClient: %v", err)
	}
	defer runnerUDS.Close()

	p1 := testProfile("p-1c-2g", 1000, 2048, 2*time.Minute)
	started := make(chan string, 2)
	backend.SetFaults(supervisor.TestDoubleFaults{
		OnExecuteStart: func(runCtx context.Context, scope contract.PreparedScope) {
			started <- scope.ScopeName
			<-runCtx.Done()
		},
	})

	// 1. Start active UDS RunnerClient LeaseWorker (slot 1).
	udsErrCh := make(chan error, 1)
	go func() {
		authUDS := testLeaseAuth("pool-local", "inc-1", "runner-uds", "swm-uds", "swm-uds", "t-uds-act", "l-uds-act")
		_, rErr := runnerUDS.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
			Authority:    authUDS,
			InvocationID: "inv-uds-act",
			Attempt:      1,
			Profile:      p1,
			Spec:         testLeaseSpec(dir, 100, 2048*1024*1024, 60),
			Workspace:    dir,
		})
		udsErrCh <- rErr
	}()

	// 2. Start active Coordinator.AdaptBrokerRun (slot 2).
	authAdapt := testBoundedAuth("pool-local", "inc-1", "runner-adapt", "swm-ad", "local-ad", clk.NowUTC().Add(5*time.Minute))
	adaptFn := coord.AdaptBrokerRun(func(_ context.Context, _ supervisor.ZeroDepBrokerRunRequest) (contract.CallerAuthority, contract.ResourceProfile, string, error) {
		return authAdapt, p1, dir, nil
	})
	adaptErrCh := make(chan error, 1)
	go func() {
		_, rErr := adaptFn(ctx, supervisor.ZeroDepBrokerRunRequest{
			CacheKey:            "ck-adapt-rb",
			WorkDir:             dir,
			Command:             []string{"/usr/bin/go", "test"},
			WriteDirs:           []string{"out"},
			Timeout:             30 * time.Second,
			InputSnapshotDigest: strings.Repeat("6", 64),
			ProfileID:           p1.ProfileID,
		})
		adaptErrCh <- rErr
	}()

	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case e := <-udsErrCh:
			t.Fatalf("UDS runner exited before Rollback: %v", e)
		case e := <-adaptErrCh:
			t.Fatalf("AdaptBrokerRun exited before Rollback: %v", e)
		}
	}

	// 3. Queue 1 direct Coordinator.Submit request AND 1 UDS RunnerClient.Owner().Submit request.
	mkQueuedReq := func(runnerID, invID string) contract.ExecutionRequest {
		auth := testLeaseAuth("pool-local", "inc-1", runnerID, "swm-q", "swm-q", "t-"+invID, "l-"+invID)
		req, rErr := supervisor.NewExecutionRequest(supervisor.ExecutionRequestParams{
			Key:                 contract.ExecutionKey{Authority: auth, InvocationID: invID, Attempt: 1},
			Profile:             p1,
			RecipeDigest:        strings.Repeat("a", 64),
			InputSnapshotDigest: strings.Repeat("b", 64),
			PermittedScope:      dir,
			PriorityBand:        contract.PriorityNormal,
			Clock:               clk,
		})
		if rErr != nil {
			t.Fatalf("NewExecutionRequest %s: %v", invID, rErr)
		}
		return req
	}
	reqDirectQ := mkQueuedReq("runner-direct", "inv-q-direct")
	if sub, err := coord.Submit(ctx, reqDirectQ); err != nil || sub.State != contract.ExecQueued {
		t.Fatalf("expected direct Submit queued, got sub=%+v err=%v", sub, err)
	}
	reqUDSQ := mkQueuedReq("runner-uds", "inv-q-uds")
	if sub, err := runnerUDS.Owner().Submit(ctx, reqUDSQ); err != nil || sub.State != contract.ExecQueued {
		t.Fatalf("expected UDS Owner().Submit queued, got sub=%+v err=%v", sub, err)
	}

	// 4. Fire TWO concurrent Coordinator.Rollback calls simultaneously!
	type rbOut struct {
		rep RollbackReport
		err error
	}
	rbCh := make(chan rbOut, 2)
	var startBarrier sync.WaitGroup
	startBarrier.Add(2)
	for i := 0; i < 2; i++ {
		go func() {
			startBarrier.Done()
			startBarrier.Wait()
			rep, rErr := coord.Rollback(ctx)
			rbCh <- rbOut{rep, rErr}
		}()
	}
	r1 := <-rbCh
	r2 := <-rbCh
	if r1.err != nil || r2.err != nil {
		t.Fatalf("concurrent Rollback failed: r1=%+v (%v) r2=%+v (%v)", r1.rep, r1.err, r2.rep, r2.err)
	}
	if !r1.rep.CleanupProven || !r2.rep.CleanupProven || !r1.rep.LegacyRestored || !r2.rep.LegacyRestored {
		t.Fatalf("expected both concurrent Rollbacks to observe proven cleanup & restore: r1=%+v r2=%+v", r1.rep, r2.rep)
	}
	if totalCancelled := r1.rep.CancelledQueued + r2.rep.CancelledQueued; totalCancelled != 2 {
		t.Fatalf("expected exact 2 queued rows cancelled across Rollback, got r1=%d r2=%d", r1.rep.CancelledQueued, r2.rep.CancelledQueued)
	}
	if legacy.restoreCount != 1 {
		t.Fatalf("RestoreLegacyGate must execute EXACTLY once under concurrent Rollback, got %d", legacy.restoreCount)
	}
	<-udsErrCh
	<-adaptErrCh

	// Reopen DB briefly to verify BOTH queued rows were genuinely transitioned to ExecClosed in SQLite!
	reopened, err := commons.Open(ctx, commons.Config{
		DBPath:                   filepath.Join(dir, "pool.db"),
		PoolID:                   "pool-local",
		PoolIncarnation:          "inc-1",
		AllowExistingIncarnation: true,
		OperatorCaps:             contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		ParentLimits:             contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		EnforcementMode:          contract.EnforcementTestDouble,
		HostOS:                   "linux",
		Clock:                    clk,
	})
	if err != nil {
		t.Fatalf("reopen DB to verify queued rows cancelled: %v", err)
	}
	defer reopened.Close()
	for _, k := range []contract.ExecutionKey{reqDirectQ.Key, reqUDSQ.Key} {
		rec, ok, gErr := reopened.GetExecution(ctx, k)
		if gErr != nil || !ok || rec.State != contract.ExecClosed {
			t.Fatalf("queued row %s was not cancelled to ExecClosed in DB: ok=%v state=%q err=%v", k.InvocationID, ok, rec.State, gErr)
		}
	}
}

func TestCoordinatorAwaitGrantAndCordonedIdempotentSubmit(t *testing.T) {
	ctx := context.Background()
	coord, _, clk, dir := openTestCoordinator(t, func(c *Config) {
		c.OperatorCaps = contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}
		c.ParentLimits = contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}
	})
	p2 := testProfile("p-2c-4g", 2000, 4096, 2*time.Minute)

	// Submit a request directly via *Coordinator -> admitted to ExecHeld.
	auth := testLeaseAuth("pool-local", "inc-1", "runner-c", "swm-c", "swm-c", "t-c1", "l-c1")
	req, err := supervisor.NewExecutionRequest(supervisor.ExecutionRequestParams{
		Key:                 contract.ExecutionKey{Authority: auth, InvocationID: "inv-c1", Attempt: 1},
		Profile:             p2,
		RecipeDigest:        strings.Repeat("a", 64),
		InputSnapshotDigest: strings.Repeat("b", 64),
		PermittedScope:      dir,
		PriorityBand:        contract.PriorityNormal,
		Clock:               clk,
	})
	if err != nil {
		t.Fatalf("NewExecutionRequest: %v", err)
	}
	sub, err := coord.Submit(ctx, req)
	if err != nil || sub.Grant == nil || sub.State != contract.ExecHeld {
		t.Fatalf("expected immediate ExecHeld grant, got sub=%+v err=%v", sub, err)
	}

	// Cordon the Coordinator (simulating concurrent cordon/rollback right after grant commit).
	if err := coord.Owner().Cordon(ctx, contract.ReasonPoolCordoned); err != nil {
		t.Fatalf("Cordon: %v", err)
	}
	coord.setPhase(PhaseCordoned)

	// 1. Idempotent replay on existing key MUST still succeed while PhaseCordoned!
	replaySub, err := coord.Submit(ctx, req)
	if err != nil || replaySub.Status != contract.SubmitExisting || replaySub.Grant == nil {
		t.Fatalf("cordoned idempotent Submit replay must succeed: sub=%+v err=%v", replaySub, err)
	}

	// 2. Conflicting terms on existing key MUST still return ErrRequestConflict while PhaseCordoned!
	conflictReq := req
	conflictReq.RecipeDigest = strings.Repeat("f", 64)
	if _, err := coord.Submit(ctx, conflictReq); !errors.Is(err, contract.ErrRequestConflict) {
		t.Fatalf("cordoned conflicting Submit must return ErrRequestConflict, got %v", err)
	}

	// 3. Brand-new key MUST still be denied with ErrPoolCordoned!
	newReq := req
	newReq.Key.InvocationID = "inv-brand-new"
	if _, err := coord.Submit(ctx, newReq); !errors.Is(err, contract.ErrPoolCordoned) {
		t.Fatalf("cordoned new Submit must return ErrPoolCordoned, got %v", err)
	}

	// 4. Passing *Coordinator directly into AwaitGrant with an already-cancelled ctx
	// while cordoned MUST look up the committed grant and settle it cleanly (0 leaked capacity)!
	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	queuedView := sub
	queuedView.Grant = nil
	queuedView.State = contract.ExecQueued
	if _, err := AwaitGrant(cancelledCtx, coord, coord.Supervisor(), req, queuedView); !errors.Is(err, ErrGrantWaitAborted) {
		t.Fatalf("expected ErrGrantWaitAborted from AwaitGrant on *Coordinator, got %v", err)
	}
	st, err := coord.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.HeldCount != 0 || st.DrainingCount != 0 || st.Capacity.Free.CPUMilli != 2000 {
		t.Fatalf("cordoned AwaitGrant cancel on *Coordinator leaked capacity: %+v", st)
	}
}

// --- Regression 4: PendingClose & closeErr Preserved on Pre-Launch RunLeaseWorker Settlement Failures ---

func TestRunLeaseWorkerPreservesPendingCloseOnPreLaunchSettlementFailure(t *testing.T) {
	ctx := context.Background()
	var failClose atomic.Bool
	closeFaultErr := errors.New("simulated close_hold storage outage")

	coord, backend, _, dir := openTestCoordinator(t, func(c *Config) {
		c.OperatorCaps = contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}
		c.ParentLimits = contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}
		c.FaultHooks = &commons.FaultHooks{
			BeforeCommit: func(op string) error {
				if op == "close_hold" && failClose.Load() {
					return closeFaultErr
				}
				return nil
			},
		}
	})
	p1 := testProfile("p-1c-2g", 1000, 2048, 2*time.Minute)

	// Path A: ValidateLeaseWorkerAgainstGrant failure (widened CPU) while CloseHold fails ->
	// MUST return BOTH ErrWorkloadLimitExceeded and ErrStorageFailure AND populate PendingClose!
	failClose.Store(true)
	auth1 := testLeaseAuth("pool-local", "inc-1", "runner-pc", "swm-pc", "swm-pc", "t-pc-1", "l-pc-1")
	res1, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    auth1,
		InvocationID: "inv-pc-wide",
		Attempt:      1,
		Profile:      p1,
		Spec:         testLeaseSpec(dir, 200, 2048*1024*1024, 60), // widened CPU > 1000m
		Workspace:    dir,
	})
	if !errors.Is(err, supervisor.ErrWorkloadLimitExceeded) || !errors.Is(err, commons.ErrStorageFailure) {
		t.Fatalf("expected joined ErrWorkloadLimitExceeded + ErrStorageFailure, got %v", err)
	}
	if res1.PendingClose == nil || res1.TerminalReceipt != nil {
		t.Fatalf("expected non-nil PendingClose and nil TerminalReceipt on failed pre-launch close: %+v", res1)
	}

	// Clear fault and recover via CompletePendingClose + Recover -> 100% capacity restored!
	failClose.Store(false)
	rcpt1, err := coord.CompletePendingClose(ctx, *res1.PendingClose)
	if err != nil || rcpt1.FinalState != contract.ExecClosed {
		t.Fatalf("CompletePendingClose for Path A failed: rcpt=%+v err=%v", rcpt1, err)
	}
	if _, err := coord.Recover(ctx); err != nil {
		t.Fatalf("Recover after storage fault: %v", err)
	}

	// Path B: PrepareScope failure (FailVerifyControls) while CloseHold fails ->
	// MUST return BOTH verifyErr and ErrStorageFailure AND populate PendingClose!
	verifyErr := fmt.Errorf("simulated cgroup control verification failure")
	backend.SetFaults(supervisor.TestDoubleFaults{FailVerifyControls: verifyErr})
	failClose.Store(true)
	auth2 := testLeaseAuth("pool-local", "inc-1", "runner-pc", "swm-pc", "swm-pc", "t-pc-2", "l-pc-2")
	res2, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    auth2,
		InvocationID: "inv-pc-prep",
		Attempt:      1,
		Profile:      p1,
		Spec:         testLeaseSpec(dir, 100, 2048*1024*1024, 60),
		Workspace:    dir,
	})
	if !errors.Is(err, verifyErr) || !errors.Is(err, commons.ErrStorageFailure) {
		t.Fatalf("expected joined verifyErr + ErrStorageFailure, got %v", err)
	}
	if res2.PendingClose == nil || res2.TerminalReceipt != nil {
		t.Fatalf("expected non-nil PendingClose and nil TerminalReceipt on failed PrepareScope close: %+v", res2)
	}

	failClose.Store(false)
	backend.SetFaults(supervisor.TestDoubleFaults{})
	rcpt2, err := coord.CompletePendingClose(ctx, *res2.PendingClose)
	if err != nil || rcpt2.FinalState != contract.ExecClosed {
		t.Fatalf("CompletePendingClose for Path B failed: rcpt=%+v err=%v", rcpt2, err)
	}
	if _, err := coord.Recover(ctx); err != nil {
		t.Fatalf("Recover after Path B: %v", err)
	}
	st, err := coord.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.HeldCount != 0 || st.Capacity.Free.CPUMilli != 1000 || st.Capacity.Free.MemoryMiB != 2048 {
		t.Fatalf("expected 100%% capacity restored after PendingClose recovery, got %+v", st)
	}
}

// --- Regression 5 (Gen 3): EventBridge Empty Targets, EvidenceSink Forwarding & Status Error Propagation ---

type rejectPoolIDTurnObserver struct {
	poolID string
	mu     sync.Mutex
	events []contract.TurnEvent
}

func (o *rejectPoolIDTurnObserver) ObserveTurn(_ context.Context, ev contract.TurnEvent) error {
	if ev.SwarmID == o.poolID || ev.RootSwarmID == o.poolID {
		return fmt.Errorf("fabricated poolID %q passed as SwarmID to TurnObserver", o.poolID)
	}
	if err := ev.Validate(); err != nil {
		return err
	}
	o.mu.Lock()
	o.events = append(o.events, ev)
	o.mu.Unlock()
	return nil
}

func (o *rejectPoolIDTurnObserver) DriverCoverage() []contract.DriverCoverageStatus { return nil }

type failingStatusOwner struct {
	contract.PoolOwner
	failStatus atomic.Bool
	statusErr  error
}

func (f *failingStatusOwner) Status(ctx context.Context) (contract.PoolStatusSnapshot, error) {
	if f.failStatus.Load() {
		return contract.PoolStatusSnapshot{}, f.statusErr
	}
	return f.PoolOwner.Status(ctx)
}

func TestEventBridgeEmptyTargetsRealEvidenceAndStatusErrorPropagation(t *testing.T) {
	ctx := context.Background()
	evStore := evidence.NewStore(evidence.Config{})
	strictObs := &rejectPoolIDTurnObserver{poolID: "pool-local"}

	coord, _, clk, dir := openTestCoordinator(t, func(c *Config) {
		c.EvidenceSink = evStore
		c.TurnObserver = strictObs
	})

	// 1. Empty waitingSwarms: PumpOnce and RunPump MUST NOT fabricate SwarmID==poolID,
	// MUST NOT fail strict TurnObserver (matching real runtime.Service), and MUST
	// forward PoolStatusSnapshot and TerminalReceipts into EvidenceSink!
	emitted, err := coord.EventBridge().PumpOnce(ctx)
	if err != nil {
		t.Fatalf("PumpOnce with empty waitingSwarms failed: %v", err)
	}
	if len(emitted) != 0 || len(strictObs.events) != 0 {
		t.Fatalf("expected 0 TurnEvents when waitingSwarms empty, got emitted=%d obs=%d", len(emitted), len(strictObs.events))
	}
	ov := evStore.Overview(0, 10)
	if ov.Pool == nil {
		t.Fatal("expected EventBridge to record PoolStatusSnapshot into evidence.Store even with empty waitingSwarms")
	}

	// RunPump with empty waitingSwarms + SetPressure + BuildBroker run MUST stay healthy
	// and record BuildBroker TerminalReceipt into evidence.Store via brokerTrackingOwner.CloseHold!
	pumpCtx, pumpCancel := context.WithCancel(ctx)
	pumpDone := make(chan error, 1)
	go func() {
		pumpDone <- coord.EventBridge().RunPump(pumpCtx)
	}()

	if err := coord.SetPressure(ctx, contract.ResourcePressure{CPUPressureHigh: true, PauseStarts: false}); err != nil {
		t.Fatalf("SetPressure with empty waitingSwarms failed: %v", err)
	}
	p1 := testProfile("p-1c-2g", 1000, 2048, 2*time.Minute)
	authB := testBoundedAuth("pool-local", "inc-1", "runner-ev", "swm-ev", "local-ev", clk.NowUTC().Add(5*time.Minute))
	hooks := coord.ZeroDepBrokerHooks(
		func(_ context.Context, _, _, _ string, _ []string) (contract.CallerAuthority, contract.ResourceProfile, string, error) {
			return authB, p1, dir, nil
		},
		func(_ context.Context, _ string, _ uint64) (contract.CallerAuthority, error) {
			return authB, nil
		},
	)
	revBefore := evStore.Overview(0, 10).Revision
	if _, _, _, _, _, _, err := hooks.Run(ctx, "ck-ev-1", dir, []string{"/usr/bin/go", "test"}, []string{"out"}, 20*time.Second, strings.Repeat("7", 64), p1.ProfileID); err != nil {
		t.Fatalf("ZeroDepBrokerHooks.Run failed: %v", err)
	}
	waitUntil(t, 2*time.Second, "BuildBroker receipt recorded in evidence.Store", func() bool {
		return evStore.Overview(0, 10).Revision > revBefore && evStore.Overview(0, 10).Metrics.Latencies.AdmissionLatency.Count >= 1
	})

	pumpCancel()
	if err := <-pumpDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("RunPump with empty waitingSwarms exited with unexpected error: %v", err)
	}
	if len(strictObs.events) != 0 {
		t.Fatalf("TurnObserver must not receive fabricated poolID events; got %+v", strictObs.events)
	}

	// 2. Owner.Status error propagation: EventBridge MUST return statusErr and
	// NEVER synthesize "inc-unknown" or advance cursor on Status failure!
	statusErr := errors.New("transient UDS status failure")
	wrappedOwner := &failingStatusOwner{PoolOwner: coord.Owner(), statusErr: statusErr}
	wrappedOwner.failStatus.Store(true)

	bridgeErrObs := newTrackingTurnObserver()
	bridge := NewEventBridge(EventBridgeConfig{
		PoolID:       "pool-local",
		Owner:        wrappedOwner,
		Clock:        clk,
		Runtime:      contract.RuntimeLeaseWorker,
		TurnObserver: bridgeErrObs,
		EvidenceSink: evStore,
	})
	bridge.RegisterWaitingSwarm("swm-real", "swm-real")

	if _, err := bridge.PumpOnce(ctx); !errors.Is(err, statusErr) {
		t.Fatalf("expected EventBridge.PumpOnce to propagate owner.Status error, got %v", err)
	}
	if total, _, _, _ := bridgeErrObs.stats(); total != 0 {
		t.Fatalf("EventBridge must not emit synthetic inc-unknown TurnEvents on Status error; got %d", total)
	}

	// Clear Status error -> retry succeeds cleanly with real incarnation and 0 gaps!
	wrappedOwner.failStatus.Store(false)
	emittedAfter, err := bridge.PumpOnce(ctx)
	if err != nil || len(emittedAfter) == 0 {
		t.Fatalf("expected clean EventBridge retry after Status recovery, got len=%d err=%v", len(emittedAfter), err)
	}
	for _, ev := range emittedAfter {
		if strings.Contains(ev.SessionIncarnation, "inc-unknown") || strings.Contains(ev.EventID, "inc-unknown") {
			t.Fatalf("unexpected inc-unknown in recovered TurnEvent: %+v", ev)
		}
	}
}

// --- Regression 6 (Gen 3): Rollback Fails Closed When Uncancelled Queued Work Remains ---

func TestRollbackFailsClosedOnUncancelledQueuedExternalOrClosedRunner(t *testing.T) {
	ctx := context.Background()
	legacy := &recordingLegacyGate{}
	sockDir, err := os.MkdirTemp("", "adm-q-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	coord, backend, clk, dir := openTestCoordinator(t, func(c *Config) {
		c.OperatorCaps = contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}
		c.ParentLimits = contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}
		c.SocketPath = filepath.Join(sockDir, "q.sock")
		c.LegacyGate = legacy
	})
	sockPath := coord.SocketPath()
	p1 := testProfile("p-1c-2g", 1000, 2048, 2*time.Minute)

	// Fill the 1-slot pool with an active LeaseWorker so the next UDS submit queues.
	aStarted := make(chan struct{}, 1)
	backend.SetFaults(supervisor.TestDoubleFaults{
		OnExecuteStart: func(runCtx context.Context, _ contract.PreparedScope) {
			select {
			case aStarted <- struct{}{}:
			default:
			}
			<-runCtx.Done()
		},
	})
	aDone := make(chan error, 1)
	go func() {
		authA := testLeaseAuth("pool-local", "inc-1", "runner-a", "swm-a", "swm-a", "t-q-a", "l-q-a")
		_, rErr := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
			Authority:    authA,
			InvocationID: "inv-q-a",
			Attempt:      1,
			Profile:      p1,
			Spec:         testLeaseSpec(dir, 100, 2048*1024*1024, 60),
			Workspace:    dir,
		})
		aDone <- rErr
	}()
	<-aStarted

	// Queue a request via a RunnerClient, then Close() the RunnerClient (detaching it
	// without cancelling the queued row — equivalent to a disconnected/raw UDS client).
	supUDSOwner := commons.DialLocalClient(sockPath, contract.CallerSupervisor, "sup-q")
	defer supUDSOwner.CloseIdleConnections()
	supUDS, err := supervisor.NewSupervisor(supervisor.Config{
		Owner:             supUDSOwner,
		Backend:           backend,
		Clock:             clk,
		InitialOwnerEpoch: coord.Owner().OwnerEpoch(),
		HostOS:            "linux",
		DrainTimeout:      5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	runnerDetached, err := NewRunnerClient(RunnerClientConfig{
		SocketPath: sockPath,
		RunnerID:   "runner-detached",
		Supervisor: supUDS,
		Clock:      clk,
	})
	if err != nil {
		t.Fatalf("NewRunnerClient: %v", err)
	}
	authQ := testLeaseAuth("pool-local", "inc-1", "runner-detached", "swm-q", "swm-q", "t-q-orphan", "l-q-orphan")
	reqQ, err := supervisor.NewExecutionRequest(supervisor.ExecutionRequestParams{
		Key:                 contract.ExecutionKey{Authority: authQ, InvocationID: "inv-q-orphan", Attempt: 1},
		Profile:             p1,
		RecipeDigest:        strings.Repeat("a", 64),
		InputSnapshotDigest: strings.Repeat("b", 64),
		PermittedScope:      dir,
		PriorityBand:        contract.PriorityNormal,
		Clock:               clk,
	})
	if err != nil {
		t.Fatalf("NewExecutionRequest: %v", err)
	}
	if sub, err := runnerDetached.Owner().Submit(ctx, reqQ); err != nil || sub.State != contract.ExecQueued {
		t.Fatalf("expected detached runner Submit queued, got sub=%+v err=%v", sub, err)
	}
	runnerDetached.Close()

	// Rollback drains active Run A, sees RemainingQueued==1 uncancelled in DB ->
	// MUST fail closed in PhaseCordoned and NEVER restore legacy gate!
	rb1, err := coord.Rollback(ctx)
	<-aDone
	if !errors.Is(err, ErrRollbackCleanupUnproven) || !errors.Is(err, contract.ErrPoolCordoned) || !errors.Is(err, contract.ErrScopeNotEmpty) {
		t.Fatalf("expected Rollback fail-closed on uncancelled queued row, got err=%v rep=%+v", err, rb1)
	}
	if rb1.RemainingQueued != 1 || rb1.CleanupProven || rb1.LegacyRestored || coord.Phase() != PhaseCordoned {
		t.Fatalf("expected RemainingQueued=1 and PhaseCordoned without restore, got rep=%+v phase=%s", rb1, coord.Phase())
	}
	if legacy.restoreCount != 0 {
		t.Fatalf("RestoreLegacyGate MUST NOT be called while queued work remains; count=%d", legacy.restoreCount)
	}

	// Cancel the orphaned queued key as pool owner, then retry Rollback -> succeeds cleanly!
	if rec, err := coord.CancelExecutionAsOwner(ctx, reqQ.Key, contract.ReasonPoolCordoned); err != nil || rec.State != contract.ExecClosed {
		t.Fatalf("CancelExecutionAsOwner failed: rec=%+v err=%v", rec, err)
	}
	rb2, err := coord.Rollback(ctx)
	if err != nil || !rb2.CleanupProven || !rb2.LegacyRestored || rb2.RemainingQueued != 0 || legacy.restoreCount != 1 {
		t.Fatalf("expected clean Rollback after cancelling queued row: rep=%+v err=%v restores=%d", rb2, err, legacy.restoreCount)
	}
}

// --- Regression 7 (Gen 3): CancelExecutionAsOwner Validates Before Sealing Gate & Untracks Closed Key ---

func TestCancelExecutionAsOwnerValidatesBeforeSealingGate(t *testing.T) {
	ctx := context.Background()
	coord, _, clk, dir := openTestCoordinator(t, func(c *Config) {
		c.OperatorCaps = contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}
		c.ParentLimits = contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}
	})
	p1 := testProfile("p-1c-2g", 1000, 2048, 2*time.Minute)

	// Submit a held grant and register it on the supervisor launch gate.
	auth := testLeaseAuth("pool-local", "inc-1", "runner-o", "swm-o", "swm-o", "t-o1", "l-o1")
	req, err := supervisor.NewExecutionRequest(supervisor.ExecutionRequestParams{
		Key:                 contract.ExecutionKey{Authority: auth, InvocationID: "inv-o1", Attempt: 1},
		Profile:             p1,
		RecipeDigest:        strings.Repeat("a", 64),
		InputSnapshotDigest: strings.Repeat("b", 64),
		PermittedScope:      dir,
		PriorityBand:        contract.PriorityNormal,
		Clock:               clk,
	})
	if err != nil {
		t.Fatalf("NewExecutionRequest: %v", err)
	}
	sub, err := coord.Submit(ctx, req)
	if err != nil || sub.Grant == nil {
		t.Fatalf("Submit: sub=%+v err=%v", sub, err)
	}
	if err := coord.Supervisor().Gate().RegisterGrant(*sub.Grant); err != nil {
		t.Fatalf("RegisterGrant: %v", err)
	}

	// Invalid reason -> MUST fail validation WITHOUT sealing the supervisor launch gate!
	if _, err := coord.CancelExecutionAsOwner(ctx, req.Key, contract.ReasonCode("bogus_invalid_reason")); err == nil {
		t.Fatal("expected error for invalid reason code")
	}
	if coord.Supervisor().Gate().IsScopeSealed(sub.Grant.ScopeName) {
		t.Fatal("CancelExecutionAsOwner MUST NOT seal launch gate when owner validation rejects the call")
	}

	// Invalid key -> rejected cleanly before touching gate.
	if _, err := coord.CancelExecutionAsOwner(ctx, contract.ExecutionKey{}, contract.ReasonSponsorRevoked); err == nil {
		t.Fatal("expected error for invalid empty ExecutionKey")
	}

	// Submit a second queued request, cancel it as owner -> transitions to ExecClosed and untracks key!
	auth2 := testLeaseAuth("pool-local", "inc-1", "runner-o", "swm-o", "swm-o", "t-o2", "l-o2")
	req2, err := supervisor.NewExecutionRequest(supervisor.ExecutionRequestParams{
		Key:                 contract.ExecutionKey{Authority: auth2, InvocationID: "inv-o2", Attempt: 1},
		Profile:             p1,
		RecipeDigest:        strings.Repeat("a", 64),
		InputSnapshotDigest: strings.Repeat("b", 64),
		PermittedScope:      dir,
		PriorityBand:        contract.PriorityNormal,
		Clock:               clk,
	})
	if err != nil {
		t.Fatalf("NewExecutionRequest 2: %v", err)
	}
	if sub2, err := coord.Submit(ctx, req2); err != nil || sub2.State != contract.ExecQueued {
		t.Fatalf("Submit 2 expected queued, got sub=%+v err=%v", sub2, err)
	}
	ck2, _ := req2.Key.CanonicalKey()
	if rec, err := coord.CancelExecutionAsOwner(ctx, req2.Key, contract.ReasonSponsorRevoked); err != nil || rec.State != contract.ExecClosed {
		t.Fatalf("CancelExecutionAsOwner queued key failed: rec=%+v err=%v", rec, err)
	}
	coord.inFlightMu.Lock()
	_, stillTracked := coord.trackedKeys[ck2]
	coord.inFlightMu.Unlock()
	if stillTracked {
		t.Fatal("CancelExecutionAsOwner must untrack closed key from trackedKeys")
	}

	// Cleanly close grant 1 so cleanup exits cleanly.
	if _, err := coord.CleanupAndClose(ctx, *sub.Grant, contract.TerminationCancelled); err != nil {
		t.Fatalf("CleanupAndClose: %v", err)
	}
}

func TestAwaitGrantDeadlineUnreachableErrorClassification(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 8, 0, 0, 0, time.UTC), "boot-dl-1")
	backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})
	p1 := testProfile("p-dl", 1000, 1024, time.Minute)

	coord, _, err := OpenAndCutover(ctx, Config{
		DBPath:          filepath.Join(dir, "deadline.db"),
		PoolID:          "pool-dl",
		PoolIncarnation: "inc-1",
		OperatorCaps:    contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024},
		ParentLimits:    contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024},
		Clock:           clk,
		Backend:         backend,
		Profiles:        map[string]contract.ResourceProfile{p1.ProfileID: p1},
		StartWindow:     10 * time.Second,
	})
	if err != nil {
		t.Fatalf("OpenAndCutover: %v", err)
	}
	defer coord.Close(ctx)

	// 1. Direct terminal receipt with ReasonDeadlineUnreachable must NOT match ErrStaleAuthority.
	for _, reason := range []contract.TerminationReason{contract.TerminationNoStart, contract.TerminationCancelled} {
		term := &contract.TerminalReceipt{
			SchemaVersion:     contract.SchemaVersion,
			ReceiptID:         "rcpt-dl-" + string(reason),
			FinalState:        contract.ExecClosed,
			TerminationReason: reason,
			Disposition:       contract.ReasonDeadlineUnreachable,
		}
		_, gotErr := AwaitGrant(ctx, coord, coord.Supervisor(), contract.ExecutionRequest{}, contract.SubmitReceipt{
			State:    contract.ExecClosed,
			Terminal: term,
		})
		if gotErr == nil {
			t.Fatalf("expected error for %s/%s", reason, contract.ReasonDeadlineUnreachable)
		}
		if errors.Is(gotErr, contract.ErrStaleAuthority) {
			t.Fatalf("ReasonDeadlineUnreachable (%s) misclassified as ErrStaleAuthority: %v", reason, gotErr)
		}
		if !errors.Is(gotErr, ErrGrantWaitAborted) || !errors.Is(gotErr, context.DeadlineExceeded) {
			t.Fatalf("expected ErrGrantWaitAborted + context.DeadlineExceeded for %s, got %v", reason, gotErr)
		}
	}

	// 2. End-to-end queued request whose StartWindow expires while waiting behind an active grant
	// must surface ErrGrantWaitAborted + context.DeadlineExceeded, NOT contract.ErrStaleAuthority.
	auth1 := testLeaseAuth("pool-dl", "inc-1", "runner-dl", "swm-dl", "swm-dl", "t-1", "l-1")
	req1, err := supervisor.NewExecutionRequest(supervisor.ExecutionRequestParams{
		Key:                 contract.ExecutionKey{Authority: auth1, InvocationID: "inv-dl-1", Attempt: 1},
		Profile:             p1,
		RecipeDigest:        strings.Repeat("a", 64),
		InputSnapshotDigest: strings.Repeat("b", 64),
		PermittedScope:      dir,
		PriorityBand:        contract.PriorityNormal,
		Clock:               clk,
	})
	if err != nil {
		t.Fatalf("NewExecutionRequest 1: %v", err)
	}
	sub1, err := coord.Submit(ctx, req1)
	if err != nil || sub1.Grant == nil {
		t.Fatalf("Submit 1: sub=%+v err=%v", sub1, err)
	}
	defer func() { _, _ = coord.CleanupAndClose(ctx, *sub1.Grant, contract.TerminationCancelled) }()

	auth2 := testLeaseAuth("pool-dl", "inc-1", "runner-dl", "swm-dl", "swm-dl", "t-2", "l-2")
	req2, err := supervisor.NewExecutionRequest(supervisor.ExecutionRequestParams{
		Key:                 contract.ExecutionKey{Authority: auth2, InvocationID: "inv-dl-2", Attempt: 1},
		Profile:             p1,
		RecipeDigest:        strings.Repeat("c", 64),
		InputSnapshotDigest: strings.Repeat("d", 64),
		PermittedScope:      dir,
		PriorityBand:        contract.PriorityNormal,
		StartWindow:         10 * time.Second,
		Clock:               clk,
	})
	if err != nil {
		t.Fatalf("NewExecutionRequest 2: %v", err)
	}
	sub2, err := coord.Submit(ctx, req2)
	if err != nil || sub2.State != contract.ExecQueued {
		t.Fatalf("Submit 2 expected queued, got sub=%+v err=%v", sub2, err)
	}

	errCh := make(chan error, 1)
	go func() {
		_, aErr := AwaitGrant(ctx, coord, coord.Supervisor(), req2, sub2)
		errCh <- aErr
	}()

	// Advance clock past StartWindow while pool capacity remains occupied by req1, then pump admission.
	clk.Advance(15 * time.Second)
	if _, err := coord.AdmitNext(ctx); err != nil {
		t.Fatalf("AdmitNext: %v", err)
	}

	gotErr := <-errCh
	if gotErr == nil {
		t.Fatal("expected AwaitGrant error when queued request exceeds deadline")
	}
	if errors.Is(gotErr, contract.ErrStaleAuthority) {
		t.Fatalf("queued deadline expiry misclassified as ErrStaleAuthority: %v", gotErr)
	}
	if !errors.Is(gotErr, ErrGrantWaitAborted) || !errors.Is(gotErr, context.DeadlineExceeded) {
		t.Fatalf("expected ErrGrantWaitAborted + context.DeadlineExceeded, got %v", gotErr)
	}
}
