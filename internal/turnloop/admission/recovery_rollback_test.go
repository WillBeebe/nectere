package admission

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/commons"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// --- 1. Visibility Boundary: Interrupt BEFORE AuthorizeStart + Owner Restart ---

func TestVisibilityBoundaryInterruptBeforeAuthorizeStartAndRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "restart-pre.db")
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC), "boot-pre-1")
	backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})
	p2 := testProfile("p-2c-4g", 2000, 4096, 2*time.Minute)

	var (
		capturedGrant contract.ComputeGrant
		coord1        *Coordinator
	)
	preAuthErr := errors.New("simulated owner crash before AuthorizeStart")

	cfg1 := Config{
		DBPath:          dbPath,
		PoolID:          "pool-pre",
		PoolIncarnation: "inc-1",
		OperatorCaps:    contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		ParentLimits:    contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		EnforcementMode: contract.EnforcementTestDouble,
		HostOS:          "linux",
		Clock:           clk,
		Backend:         backend,
		Profiles:        map[string]contract.ResourceProfile{p2.ProfileID: p2},
		StartWindow:     30 * time.Second,
		OnBeforeAuthorizeStart: func(_ context.Context, scope contract.PreparedScope) error {
			capturedGrant = scope.Grant
			// Simulate abrupt owner stop right BEFORE AuthorizeStart commits.
			_ = coord1.Close(context.Background())
			return preAuthErr
		},
	}

	var err error
	coord1, _, err = OpenAndCutover(ctx, cfg1)
	if err != nil {
		t.Fatalf("OpenAndCutover #1 failed: %v", err)
	}

	authA := testLeaseAuth("pool-pre", "inc-1", "runner-a", "swm-a", "swm-a", "t-pre-a", "l-pre-a")
	_, runErr := coord1.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    authA,
		InvocationID: "inv-pre-a",
		Attempt:      1,
		Profile:      p2,
		Spec:         testLeaseSpec(dir, 200, 4096*1024*1024, 60),
		Workspace:    dir,
	})
	if !errors.Is(runErr, preAuthErr) {
		t.Fatalf("expected simulated pre-auth error, got %v", runErr)
	}
	if backend.TotalExecCount() != 0 {
		t.Fatalf("zero OS executions may start before AuthorizeStart; got %d", backend.TotalExecCount())
	}

	// Restart fresh single-owner Coordinator on the same DBPath & Backend.
	cfg2 := cfg1
	cfg2.AllowExistingIncarnation = true
	cfg2.OnBeforeAuthorizeStart = nil
	coord2, rep2, err := OpenAndCutover(ctx, cfg2)
	if err != nil {
		t.Fatalf("OpenAndCutover #2 (restart) failed: %v", err)
	}
	defer coord2.Close(ctx)

	if rep2.OwnerEpoch != 2 || coord2.Supervisor().Gate().OwnerEpoch() != 2 {
		t.Fatalf("expected OwnerEpoch=2 and GateEpoch=2 after restart, got rep=%d gate=%d", rep2.OwnerEpoch, coord2.Supervisor().Gate().OwnerEpoch())
	}
	if rep2.Phase != PhaseActive || len(rep2.Reconcile.SealedNoStart) != 1 {
		t.Fatalf("expected startup reconciliation to seal 1 unstarted prior-epoch hold and enter PhaseActive, got %+v", rep2)
	}
	if backend.TotalExecCount() != 0 {
		t.Fatalf("reconciling pre-start crash must keep TotalExecCount == 0, got %d", backend.TotalExecCount())
	}

	// Late stale epoch-1 AuthorizeStart MUST be rejected with ErrStaleAuthority!
	if _, authErr := coord2.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
		Caller:        contract.CallerSupervisor,
		Key:           capturedGrant.Key,
		OwnerEpoch:    capturedGrant.OwnerEpoch, // stale epoch 1!
		ReservationID: capturedGrant.ReservationID,
		FenceToken:    capturedGrant.FenceToken,
		ScopeName:     capturedGrant.ScopeName,
		BootID:        capturedGrant.BootID,
	}); !errors.Is(authErr, contract.ErrStaleAuthority) {
		t.Fatalf("expected ErrStaleAuthority for stale epoch-1 start attempt, got %v", authErr)
	}

	// Fresh Run B immediately succeeds on epoch 2 with 100% recovered capacity.
	authB := testLeaseAuth("pool-pre", "inc-1", "runner-b", "swm-b", "swm-b", "t-pre-b", "l-pre-b")
	resB, err := coord2.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    authB,
		InvocationID: "inv-pre-b",
		Attempt:      1,
		Profile:      p2,
		Spec:         testLeaseSpec(dir, 200, 4096*1024*1024, 60),
		Workspace:    dir,
	})
	if err != nil || resB.Grant.OwnerEpoch != 2 || resB.TerminalReceipt.FinalState != contract.ExecClosed {
		t.Fatalf("expected clean epoch-2 run after restart recovery, got res=%+v err=%v", resB, err)
	}
}

// --- 2. Visibility Boundary: Interrupt AFTER AuthorizeStart BEFORE Child Spawn ---

func TestVisibilityBoundaryInterruptAfterAuthorizeStartBeforeLaunch(t *testing.T) {
	ctx := context.Background()
	coord, backend, _, dir := openTestCoordinator(t, func(c *Config) {
		c.OperatorCaps = contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}
		c.ParentLimits = contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}
	})

	p2 := testProfile("p-2c-4g", 2000, 4096, 2*time.Minute)
	backend.SetFaults(supervisor.TestDoubleFaults{CrashBeforeLaunch: true})

	authA := testLeaseAuth("pool-local", "inc-1", "runner-a", "swm-a", "swm-a", "t-mid-a", "l-mid-a")
	resA, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    authA,
		InvocationID: "inv-mid-a",
		Attempt:      1,
		Profile:      p2,
		Spec:         testLeaseSpec(dir, 200, 4096*1024*1024, 60),
		Workspace:    dir,
	})
	if !errors.Is(err, supervisor.ErrCrashBeforeLaunch) {
		t.Fatalf("expected ErrCrashBeforeLaunch, got %v", err)
	}
	if resA.Authorization == nil || !resA.Authorization.Authorized {
		t.Fatalf("expected AuthorizeStart to have succeeded before crash, got %+v", resA.Authorization)
	}
	if backend.TotalExecCount() != 0 {
		t.Fatalf("zero OS executions should have started on CrashBeforeLaunch, got %d", backend.TotalExecCount())
	}
	if resA.TerminalReceipt == nil || resA.TerminalReceipt.FinalState != contract.ExecClosed {
		t.Fatalf("hold after CrashBeforeLaunch must settle closed cleanly, got %+v", resA.TerminalReceipt)
	}

	// Replaying AuthorizeStart for the already-consumed one-time nonce MUST fail closed!
	if _, replayErr := coord.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
		Caller:        contract.CallerSupervisor,
		Key:           resA.Grant.Key,
		OwnerEpoch:    resA.Grant.OwnerEpoch,
		ReservationID: resA.Grant.ReservationID,
		FenceToken:    resA.Grant.FenceToken,
		ScopeName:     resA.Grant.ScopeName,
		BootID:        resA.Grant.BootID,
	}); !errors.Is(replayErr, contract.ErrLaunchGateSealed) {
		t.Fatalf("expected ErrLaunchGateSealed on start replay, got %v", replayErr)
	}

	// Capacity is 100% recovered; Run B executes cleanly.
	backend.SetFaults(supervisor.TestDoubleFaults{})
	authB := testLeaseAuth("pool-local", "inc-1", "runner-b", "swm-b", "swm-b", "t-mid-b", "l-mid-b")
	resB, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    authB,
		InvocationID: "inv-mid-b",
		Attempt:      1,
		Profile:      p2,
		Spec:         testLeaseSpec(dir, 200, 4096*1024*1024, 60),
		Workspace:    dir,
	})
	if err != nil || resB.TerminalReceipt.FinalState != contract.ExecClosed {
		t.Fatalf("expected clean Run B after pre-launch crash recovery, got res=%+v err=%v", resB, err)
	}
}

// --- 3. Visibility Boundary: Interrupt AFTER Launch Before Ack + Restart Recovery ---

func TestVisibilityBoundaryInterruptAfterLaunchBeforeAckAndRestartRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "restart-post.db")
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC), "boot-post-1")
	backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{
		CrashAfterLaunchBeforeAck: true,
		EscapeCleanupProcs:        2,
	})
	p2 := testProfile("p-2c-4g", 2000, 4096, 1*time.Minute)

	cfg := Config{
		DBPath:          dbPath,
		PoolID:          "pool-post",
		PoolIncarnation: "inc-1",
		OperatorCaps:    contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		ParentLimits:    contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		EnforcementMode: contract.EnforcementTestDouble,
		HostOS:          "linux",
		Clock:           clk,
		Backend:         backend,
		Profiles:        map[string]contract.ResourceProfile{p2.ProfileID: p2},
		StartWindow:     30 * time.Second,
	}

	coord1, _, err := OpenAndCutover(ctx, cfg)
	if err != nil {
		t.Fatalf("OpenAndCutover #1 failed: %v", err)
	}

	authA := testLeaseAuth("pool-post", "inc-1", "runner-a", "swm-a", "swm-a", "t-post-a", "l-post-a")
	resA, err := coord1.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    authA,
		InvocationID: "inv-post-a",
		Attempt:      1,
		Profile:      p2,
		Spec:         testLeaseSpec(dir, 200, 4096*1024*1024, 60),
		Workspace:    dir,
	})
	if err == nil {
		t.Fatal("expected CrashAfterLaunchBeforeAck + escaped procs error")
	}
	if resA.Scope.ScopeName == "" || backend.TotalExecCount() != 1 {
		t.Fatalf("expected 1 launched scope before crash, got scope=%q execs=%d", resA.Scope.ScopeName, backend.TotalExecCount())
	}

	// Close owner #1 and restart fresh Coordinator #2 sharing the same OS Backend
	// while the 2 escaped processes are STILL alive!
	_ = coord1.Close(ctx)

	cfg2 := cfg
	cfg2.AllowExistingIncarnation = true
	coord2, rep2, err := OpenAndCutover(ctx, cfg2)
	if err != nil {
		t.Fatalf("OpenAndCutover #2 failed: %v", err)
	}
	defer coord2.Close(ctx)

	if rep2.OwnerEpoch != 2 || rep2.Phase != PhaseCordoned || len(rep2.Reconcile.Quarantined) != 1 {
		t.Fatalf("expected restarted owner to quarantine surviving escaped scope and stay PhaseCordoned, got %+v", rep2)
	}
	// Advance past Fabrica TTL -> pool MUST remain cordoned with 0 free capacity!
	clk.Advance(3 * time.Minute)
	stCord, _ := coord2.Status(ctx)
	if stCord.QuarantinedCount != 1 || stCord.Capacity.Free.CPUMilli != 0 || !stCord.Capacity.Cordoned {
		t.Fatalf("quarantined scope after restart must retain full capacity and stay cordoned: %+v", stCord)
	}

	authB := testLeaseAuth("pool-post", "inc-1", "runner-b", "swm-b", "swm-b", "t-post-b", "l-post-b")
	if _, err := coord2.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    authB,
		InvocationID: "inv-post-b-blocked",
		Attempt:      1,
		Profile:      p2,
		Spec:         testLeaseSpec(dir, 200, 4096*1024*1024, 60),
		Workspace:    dir,
	}); !errors.Is(err, contract.ErrPoolCordoned) {
		t.Fatalf("expected ErrPoolCordoned while escaped procs survive, got %v", err)
	}

	// Clear escaped processes and run unified Recover() -> transitions
	// quarantined -> closed, re-verifies zero live unknown scopes, uncordons
	// into PhaseActive, and Run B executes cleanly!
	backend.SetFaults(supervisor.TestDoubleFaults{})
	backend.ClearEscapedProcs(resA.Scope.ScopeName)

	recRep, err := coord2.Recover(ctx)
	if err != nil {
		t.Fatalf("coord2.Recover after clearing escaped procs failed: %v (rep=%+v)", err, recRep)
	}
	if recRep.Phase != PhaseActive || recRep.ClearedQuarantine != 1 || recRep.Reconcile.PoolCordoned {
		t.Fatalf("expected PhaseActive with ClearedQuarantine=1 after Recover, got %+v", recRep)
	}

	resB, err := coord2.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    authB,
		InvocationID: "inv-post-b-ok",
		Attempt:      1,
		Profile:      p2,
		Spec:         testLeaseSpec(dir, 200, 4096*1024*1024, 60),
		Workspace:    dir,
	})
	if err != nil || resB.TerminalReceipt == nil || resB.TerminalReceipt.FinalState != contract.ExecClosed {
		t.Fatalf("expected Run B to succeed after Recover cleared quarantine, got res=%+v err=%v", resB, err)
	}
}

// --- 4. Visibility Boundary: Waiter Cancellation Racing With Concurrent Grant Commit ---

func TestCanceledSubmitSettlesCommittedTicket(t *testing.T) {
	for _, phase := range []string{"submit", "admit"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			coord, _, _, dir := openTestCoordinator(t, func(c *Config) {
				c.FaultHooks = &commons.FaultHooks{AfterCommitBeforePublish: func(op string) error {
					if op == phase {
						cancel()
					}
					return nil
				}}
			})
			key := contract.ExecutionKey{
				Authority:    testLeaseAuth("pool-local", "inc-1", "runner-a", "swm-a", "swm-a", "task", "lease"),
				InvocationID: "cancel-on-commit",
				Attempt:      1,
			}
			_, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
				Authority:    key.Authority,
				InvocationID: key.InvocationID,
				Attempt:      key.Attempt,
				Profile:      testProfile("p-2c-4g", 2000, 4096, 2*time.Minute),
				Spec:         testLeaseSpec(dir, 200, 4096*1024*1024, 60),
				Workspace:    dir,
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected worker cancellation after %s, got %v", phase, err)
			}
			rec, found, err := coord.Owner().GetExecution(t.Context(), key)
			if err != nil || !found || rec.State != contract.ExecClosed {
				t.Fatalf("abandoned ticket after %s: found=%v state=%s err=%v", phase, found, rec.State, err)
			}
			if _, err := coord.Recover(t.Context()); err != nil {
				t.Fatal(err)
			}
			st, err := coord.Status(t.Context())
			if err != nil || st.QueuedCount != 0 || st.Capacity.Free.CPUMilli != 4000 {
				t.Fatalf("capacity leaked after %s: %+v, %v", phase, st, err)
			}
		})
	}
}

func TestVisibilityBoundaryWaiterCancelRacesWithGrantCommit(t *testing.T) {
	ctx := context.Background()
	coord, _, clk, dir := openTestCoordinator(t, func(c *Config) {
		c.OperatorCaps = contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}
		c.ParentLimits = contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}
	})
	p2 := testProfile("p-2c-4g", 2000, 4096, 2*time.Minute)

	// Fill slot with Run A.
	aStarted := make(chan struct{}, 1)
	aRelease := make(chan struct{})
	aDone := make(chan error, 1)
	go func() {
		authA := testLeaseAuth("pool-local", "inc-1", "runner-a", "swm-a", "swm-a", "t-race-a", "l-race-a")
		_, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
			Authority:    authA,
			InvocationID: "inv-race-a",
			Attempt:      1,
			Profile:      p2,
			Spec:         testLeaseSpec(dir, 200, 4096*1024*1024, 60),
			Workspace:    dir,
			WorkloadOverride: &supervisor.WorkloadPayload{
				CustomRun: func(_ context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (supervisor.ExecutionOutcome, error) {
					aStarted <- struct{}{}
					<-aRelease
					return supervisor.ExecutionOutcome{}, nil
				},
			},
		})
		aDone <- err
	}()
	<-aStarted

	// Submit Run B (queued), then release Run A so B gets a committed grant in DB,
	// THEN invoke AwaitGrant with an ALREADY-CANCELLED context! This deterministically
	// exercises the exact visibility-boundary race where grant committed right as
	// the waiter cancelled -> AwaitGrant MUST seal, drain, and close the committed
	// grant so ZERO capacity leaks!
	authB := testLeaseAuth("pool-local", "inc-1", "runner-b", "swm-b", "swm-b", "t-race-b", "l-race-b")
	reqB, err := supervisor.NewExecutionRequest(supervisor.ExecutionRequestParams{
		Key: contract.ExecutionKey{
			Authority:    authB,
			InvocationID: "inv-race-b",
			Attempt:      1,
		},
		Profile:             p2,
		RecipeDigest:        strings.Repeat("a", 64),
		InputSnapshotDigest: strings.Repeat("b", 64),
		PermittedScope:      dir,
		PriorityBand:        contract.PriorityNormal,
		Clock:               clk,
	})
	if err != nil {
		t.Fatalf("NewExecutionRequest B: %v", err)
	}
	subB, err := coord.Submit(ctx, reqB)
	if err != nil || subB.State != contract.ExecQueued {
		t.Fatalf("expected Run B queued, got sub=%+v err=%v", subB, err)
	}

	// Release Run A -> B is automatically admitted to ExecHeld!
	close(aRelease)
	if err := <-aDone; err != nil {
		t.Fatalf("Run A failed: %v", err)
	}
	waitUntil(t, 2*time.Second, "Run B admitted to ExecHeld", func() bool {
		rec, ok, _ := coord.Owner().GetExecution(ctx, reqB.Key)
		return ok && rec.State == contract.ExecHeld
	})

	// Now call AwaitGrant with an already-cancelled ctx -> MUST settle B cleanly!
	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := AwaitGrant(cancelledCtx, coord.Owner(), coord.Supervisor(), reqB, subB); !errors.Is(err, ErrGrantWaitAborted) {
		t.Fatalf("expected ErrGrantWaitAborted on cancelled waiter race, got %v", err)
	}

	st, err := coord.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.HeldCount != 0 || st.DrainingCount != 0 || st.Capacity.Free.CPUMilli != 2000 {
		t.Fatalf("waiter cancel racing with grant commit leaked capacity: %+v", st)
	}
}

// --- 5. Deliberate Rollback: Unproven Cleanup Keeps Cordoned, Clean Cleanup Restores Strictly After Close ---

func TestRollbackUnprovenCleanupKeepsCordonedThenCleanRollbackRestoresLegacy(t *testing.T) {
	ctx := context.Background()
	legacy := &recordingLegacyGate{}
	coord, backend, _, dir := openTestCoordinator(t, func(c *Config) {
		c.OperatorCaps = contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}
		c.ParentLimits = contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}
		c.LegacyGate = legacy
		c.RollbackDrainTimeout = 1 * time.Second
	})

	// Verify inside RestoreLegacyGate itself that Commons owner is ALREADY closed!
	var ownerClosedBeforeRestore bool
	legacy.onRestore = func(rCtx context.Context) error {
		_, stErr := coord.Owner().Status(rCtx)
		ownerClosedBeforeRestore = errors.Is(stErr, commons.ErrOwnerClosed) || errors.Is(stErr, contract.ErrOwnerUnavailable)
		return nil
	}

	// Create a quarantined hold with 2 surviving escaped processes.
	p2 := testProfile("p-2c-4g", 2000, 4096, 2*time.Minute)
	backend.SetFaults(supervisor.TestDoubleFaults{EscapeCleanupProcs: 2})
	authA := testLeaseAuth("pool-local", "inc-1", "runner-a", "swm-a", "swm-a", "t-rb-a", "l-rb-a")
	resA, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    authA,
		InvocationID: "inv-rb-a",
		Attempt:      1,
		Profile:      p2,
		Spec:         testLeaseSpec(dir, 200, 4096*1024*1024, 60),
		Workspace:    dir,
	})
	if !errors.Is(err, contract.ErrScopeNotEmpty) {
		t.Fatalf("expected escaped procs quarantine setup, got %v", err)
	}

	// Attempt Rollback while escaped procs survive -> MUST fail closed, stay
	// PhaseCordoned, and NEVER call LegacyGate.RestoreLegacyGate!
	rb1, err := coord.Rollback(ctx)
	if !errors.Is(err, ErrRollbackCleanupUnproven) || !errors.Is(err, contract.ErrPoolCordoned) || !errors.Is(err, contract.ErrScopeNotEmpty) {
		t.Fatalf("expected ErrRollbackCleanupUnproven+ErrPoolCordoned+ErrScopeNotEmpty, got %v", err)
	}
	if rb1.CleanupProven || rb1.LegacyRestored || rb1.Phase != PhaseCordoned || coord.Phase() != PhaseCordoned {
		t.Fatalf("unproven rollback must keep pool cordoned with zero legacy restore: rep=%+v phase=%s", rb1, coord.Phase())
	}
	if rb1.RemainingHolds == 0 || rb1.RemainingScopes == 0 {
		t.Fatalf("expected non-zero remaining holds and scopes in unproven rollback report: %+v", rb1)
	}
	if calls := legacy.snapshotCalls(); strings.Join(calls, ",") != "pause,drain" {
		t.Fatalf("LegacyGate.RestoreLegacyGate MUST NOT be called on unproven cleanup; calls=%v", calls)
	}

	// New submissions MUST remain blocked while cordoned.
	authB := testLeaseAuth("pool-local", "inc-1", "runner-b", "swm-b", "swm-b", "t-rb-b", "l-rb-b")
	if _, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    authB,
		InvocationID: "inv-rb-b",
		Attempt:      1,
		Profile:      p2,
		Spec:         testLeaseSpec(dir, 200, 4096*1024*1024, 60),
		Workspace:    dir,
	}); !errors.Is(err, contract.ErrPoolCordoned) {
		t.Fatalf("expected ErrPoolCordoned while pool cordoned after failed rollback, got %v", err)
	}

	// Now clear escaped procs and retry Rollback -> MUST prove 0 holds & 0 scopes,
	// close Commons owner FIRST, and ONLY THEN restore legacy gate!
	backend.SetFaults(supervisor.TestDoubleFaults{})
	backend.ClearEscapedProcs(resA.Scope.ScopeName)

	rb2, err := coord.Rollback(ctx)
	if err != nil {
		t.Fatalf("clean Rollback after clearing escaped procs failed: %v (rep=%+v)", err, rb2)
	}
	if !rb2.CleanupProven || !rb2.LegacyRestored || rb2.RemainingHolds != 0 || rb2.RemainingScopes != 0 || rb2.Phase != PhaseRolledBack || coord.Phase() != PhaseRolledBack {
		t.Fatalf("unexpected clean rollback report: %+v phase=%s", rb2, coord.Phase())
	}
	if !ownerClosedBeforeRestore {
		t.Fatal("Commons owner MUST be closed BEFORE RestoreLegacyGate executes (zero dual-gate overlap)")
	}
	if calls := legacy.snapshotCalls(); strings.Join(calls, ",") != "pause,drain,restore" {
		t.Fatalf("expected exact legacy lifecycle pause,drain,restore; got %v", calls)
	}
}

// --- 6. Rollback Cleanly Cancels & Drains Active In-Flight LeaseWorker + BuildBroker Runs ---

func TestRollbackCancelsInFlightBrokerAndLeaseWorkerCleanly(t *testing.T) {
	ctx := context.Background()
	legacy := &recordingLegacyGate{}
	coord, backend, clk, dir := openTestCoordinator(t, func(c *Config) {
		c.OperatorCaps = contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}
		c.ParentLimits = contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}
		c.LegacyGate = legacy
	})

	p1 := testProfile("p-1c-2g", 1000, 2048, 2*time.Minute)
	started := make(chan string, 2)

	backend.SetFaults(supervisor.TestDoubleFaults{
		OnExecuteStart: func(runCtx context.Context, scope contract.PreparedScope) {
			started <- scope.ScopeName
			<-runCtx.Done()
		},
	})

	lwDone := make(chan error, 1)
	go func() {
		auth := testLeaseAuth("pool-local", "inc-1", "runner-lw", "swm-lw", "swm-lw", "t-in-lw", "l-in-lw")
		_, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
			Authority:    auth,
			InvocationID: "inv-in-lw",
			Attempt:      1,
			Profile:      p1,
			Spec:         testLeaseSpec(dir, 100, 2048*1024*1024, 60),
			Workspace:    dir,
		})
		lwDone <- err
	}()

	authBr := testBoundedAuth("pool-local", "inc-1", "runner-br", "swm-br", "local-br", clk.NowUTC().Add(5*time.Minute))
	hooks := coord.ZeroDepBrokerHooks(
		func(_ context.Context, _, _, _ string, _ []string) (contract.CallerAuthority, contract.ResourceProfile, string, error) {
			return authBr, p1, dir, nil
		},
		func(_ context.Context, _ string, _ uint64) (contract.CallerAuthority, error) {
			return authBr, nil
		},
	)
	brDone := make(chan error, 1)
	snapBR := strings.Repeat("5", 64)
	go func() {
		_, _, _, _, _, _, err := hooks.Run(ctx, "ck-in-br", dir, []string{"/usr/bin/go", "test"}, []string{"out"}, 30*time.Second, snapBR, p1.ProfileID)
		brDone <- err
	}()

	// Wait until BOTH LeaseWorker and BuildBroker are actively running.
	for startedCount := 0; startedCount < 2; {
		select {
		case <-started:
			startedCount++
		case err := <-lwDone:
			t.Fatalf("LeaseWorker exited early before Rollback: %v", err)
		case err := <-brDone:
			t.Fatalf("BuildBroker exited early before Rollback: %v", err)
		}
	}

	rb, err := coord.Rollback(ctx)
	if err != nil {
		t.Fatalf("clean in-flight Rollback failed: %v (rep=%+v)", err, rb)
	}
	if !rb.CleanupProven || !rb.LegacyRestored || rb.RemainingHolds != 0 || rb.RemainingScopes != 0 {
		t.Fatalf("unexpected clean in-flight rollback report: %+v", rb)
	}
	<-lwDone
	<-brDone
}

// --- 7. Incarnation Rotation Synchronizes Supervisor Launch Gate Epoch ---

func TestRotateIncarnationAdvancesGateEpoch(t *testing.T) {
	ctx := context.Background()
	coord, _, _, dir := openTestCoordinator(t, nil)
	p1 := testProfile("p-1c-2g", 1000, 2048, 2*time.Minute)

	// Run one execution on inc-1 and drain completely.
	auth1 := testLeaseAuth("pool-local", "inc-1", "runner-r", "swm-r", "swm-r", "t-r1", "l-r1")
	if _, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    auth1,
		InvocationID: "inv-r1",
		Attempt:      1,
		Profile:      p1,
		Spec:         testLeaseSpec(dir, 100, 2048*1024*1024, 60),
		Workspace:    dir,
	}); err != nil {
		t.Fatalf("inc-1 run failed: %v", err)
	}

	rot, err := coord.RotateIncarnation(ctx, "inc-2")
	if err != nil {
		t.Fatalf("RotateIncarnation failed: %v", err)
	}
	if rot.NewIncarnation != "inc-2" || coord.Supervisor().Gate().OwnerEpoch() != rot.NewOwnerEpoch {
		t.Fatalf("expected supervisor gate epoch %d after rotation, got %d (rot=%+v)", rot.NewOwnerEpoch, coord.Supervisor().Gate().OwnerEpoch(), rot)
	}

	// Stale inc-1 run MUST be rejected with ErrStaleAuthority.
	if _, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    auth1,
		InvocationID: "inv-r1-stale",
		Attempt:      1,
		Profile:      p1,
		Spec:         testLeaseSpec(dir, 100, 2048*1024*1024, 60),
		Workspace:    dir,
	}); !errors.Is(err, contract.ErrStaleAuthority) {
		t.Fatalf("expected ErrStaleAuthority for stale inc-1 after rotation, got %v", err)
	}

	// New inc-2 run succeeds on the rotated incarnation and bumped epoch.
	auth2 := testLeaseAuth("pool-local", "inc-2", "runner-r", "swm-r", "swm-r", "t-r2", "l-r2")
	res2, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    auth2,
		InvocationID: "inv-r2",
		Attempt:      1,
		Profile:      p1,
		Spec:         testLeaseSpec(dir, 100, 2048*1024*1024, 60),
		Workspace:    dir,
	})
	if err != nil || res2.Grant.OwnerEpoch != rot.NewOwnerEpoch || res2.TerminalReceipt.FinalState != contract.ExecClosed {
		t.Fatalf("inc-2 run failed: res=%+v err=%v", res2, err)
	}
}
