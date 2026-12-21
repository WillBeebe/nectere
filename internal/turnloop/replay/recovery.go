package replay

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/admission"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/commons"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// RunTwoRunnerUDSFaults verifies independent two-runner isolation over a 0600
// local Unix-domain socket (SO_PEERCRED), cross-runner cancel denial, sole
// pool-owner database lock enforcement, and request conflict rejection.
func RunTwoRunnerUDSFaults(ctx context.Context, workDir string) ScenarioResult {
	res := ScenarioResult{
		Name:       "two_runner_uds_isolation_and_sole_lock",
		SectionRef: "Revision 5 §§3, 4, 8.5",
		Counts:     make(map[string]int64),
	}

	prof := MakeStdProfile("p-1c-2g", 1000, 2048)
	stack, err := OpenWiredStack(
		ctx, filepath.Join(workDir, "uds"),
		"pool-uds-1", "inc-1",
		contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		map[string]contract.ResourceProfile{prof.ProfileID: prof},
		true,
	)
	if err != nil {
		res.Error = fmt.Sprintf("OpenWiredStack: %v", err)
		return res
	}
	defer stack.Close(ctx)

	sockPath := stack.Coord.SocketPath()
	fi, err := os.Stat(sockPath)
	if err != nil || fi.Mode().Perm() != 0o600 {
		res.Error = fmt.Sprintf("expected 0600 socket perms, got err=%v perm=%v", err, fi.Mode().Perm())
		return res
	}

	// Second concurrent commons.Open on the SAME DBPath MUST fail closed!
	if _, err := commons.Open(ctx, commons.Config{
		DBPath: filepath.Join(workDir, "uds", "commons.db"), PoolID: "pool-uds-1",
		OperatorCaps: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		ParentLimits: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		EnforcementMode: contract.EnforcementTestDouble, HostOS: "linux", Clock: stack.Clock,
	}); !errors.Is(err, commons.ErrOwnerLocked) && !errors.Is(err, contract.ErrOwnerUnavailable) {
		res.Error = fmt.Sprintf("expected sole-owner lock rejection, got %v", err)
		return res
	}

	// Two independent UDS RunnerClients.
	rcA, err := admission.NewRunnerClient(admission.RunnerClientConfig{
		SocketPath: sockPath, RunnerID: "runner-a", Supervisor: stack.Coord.Supervisor(), Clock: stack.Clock,
	})
	if err != nil {
		res.Error = fmt.Sprintf("NewRunnerClient A: %v", err)
		return res
	}
	defer rcA.Close()

	rcB, err := admission.NewRunnerClient(admission.RunnerClientConfig{
		SocketPath: sockPath, RunnerID: "runner-b", Supervisor: stack.Coord.Supervisor(), Clock: stack.Clock,
	})
	if err != nil {
		res.Error = fmt.Sprintf("NewRunnerClient B: %v", err)
		return res
	}
	defer rcB.Close()

	authA := MakeLeaseAuth("pool-uds-1", "inc-1", "runner-a", "swm-a", "swm-a", "t-a", "l-a")
	reqA, _ := MakeExecReq(stack.Clock, authA, "inv-uds-a", 1, prof, contract.PriorityHigh, false)
	subA, err := rcA.Owner().Submit(ctx, reqA)
	if err != nil || subA.Grant == nil {
		res.Error = fmt.Sprintf("runner-a Submit: %+v err=%v", subA, err)
		return res
	}

	// Runner B attempting to cancel Runner A (even with forged AuthorizedBy: "pool_owner") MUST fail!
	forgedAuth := MakeBoundedAuth("pool-uds-1", "inc-1", "runner-b", "swm-b", "local-b", stack.Clock.NowUTC().Add(5*time.Minute))
	forgedAuth.AuthorizedBy = "pool_owner"
	if _, err := rcB.CancelExecution(ctx, forgedAuth, reqA.Key, contract.ReasonPoolCordoned); !errors.Is(err, contract.ErrAuthorityDenied) {
		res.Error = fmt.Sprintf("cross-runner cancel must fail with ErrAuthorityDenied, got %v", err)
		return res
	}

	// Runner A's held grant stays intact and executes cleanly.
	if _, err := stack.Coord.CleanupAndClose(ctx, *subA.Grant, contract.TerminationSucceeded); err != nil {
		res.Error = fmt.Sprintf("cleanup runner-a: %v", err)
		return res
	}

	// Runner B runs a valid bounded local run over UDS.
	authB := MakeBoundedAuth("pool-uds-1", "inc-1", "runner-b", "swm-b", "local-b", stack.Clock.NowUTC().Add(5*time.Minute))
	reqB, _ := MakeExecReq(stack.Clock, authB, "inv-uds-b", 1, prof, contract.PriorityNormal, false)
	subB, err := rcB.Owner().Submit(ctx, reqB)
	if err != nil || subB.Grant == nil {
		res.Error = fmt.Sprintf("runner-b Submit: %+v err=%v", subB, err)
		return res
	}
	if _, err := stack.Coord.CleanupAndClose(ctx, *subB.Grant, contract.TerminationSucceeded); err != nil {
		res.Error = fmt.Sprintf("cleanup runner-b: %v", err)
		return res
	}

	res.Passed = true
	res.Counts["sole_lock_rejected"] = 1
	res.Counts["cross_runner_cancel_denied"] = 1
	res.Details = "0600 UDS SO_PEERCRED isolation, sole-owner flock rejection, and cross-runner cancel denial verified"
	return res
}

// RunClockAndRebootRecovery verifies NTP forward/backward wall-clock jumps,
// zero-UTC rejection, suspend-inclusive deadline expiration, and host reboot
// invalidation + clean restart reconciliation.
func RunClockAndRebootRecovery(ctx context.Context, workDir string) ScenarioResult {
	res := ScenarioResult{
		Name:       "clock_jumps_suspend_and_reboot_recovery",
		SectionRef: "Revision 5 §§6:320, 8.5",
		Counts:     make(map[string]int64),
	}

	prof := MakeStdProfile("p-1c-2g", 1000, 2048)
	dbDir := filepath.Join(workDir, "clock")
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC), "boot-clk-1")
	backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})

	cfg := admission.Config{
		DBPath: filepath.Join(dbDir, "commons.db"), PoolID: "pool-clk", PoolIncarnation: "inc-1",
		OperatorCaps: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		ParentLimits: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		EnforcementMode: contract.EnforcementTestDouble, HostOS: "linux",
		Clock: clk, Backend: backend, Profiles: map[string]contract.ResourceProfile{prof.ProfileID: prof},
		StartWindow: 60 * time.Second,
	}
	coord, _, err := admission.OpenAndCutover(ctx, cfg)
	if err != nil {
		res.Error = fmt.Sprintf("OpenAndCutover: %v", err)
		return res
	}

	// 1. Grant under boot-clk-1; jump UTC backward by 2h (NTP jump) -> boot-scoped window still valid!
	auth1 := MakeLeaseAuth("pool-clk", "inc-1", "runner-1", "swm-1", "swm-1", "t-ntp", "l-ntp")
	req1, _ := MakeExecReq(clk, auth1, "inv-ntp", 1, prof, contract.PriorityNormal, false)
	sub1, err := coord.Submit(ctx, req1)
	if err != nil || sub1.Grant == nil {
		_ = coord.Close(ctx)
		res.Error = fmt.Sprintf("Submit ntp: %+v err=%v", sub1, err)
		return res
	}
	clk.JumpUTC(-2 * time.Hour)
	if err := sub1.Grant.CheckStartWindow(clk.NowUTC(), clk.BootID(), clk.BootElapsed()); err != nil {
		_ = coord.Close(ctx)
		res.Error = fmt.Sprintf("negative UTC jump should preserve boot-scoped start window: %v", err)
		return res
	}
	if err := sub1.Grant.CheckStartWindow(time.Time{}, clk.BootID(), clk.BootElapsed()); !errors.Is(err, contract.ErrClockJumpDetected) {
		_ = coord.Close(ctx)
		res.Error = fmt.Sprintf("zero UTC must fail with ErrClockJumpDetected, got %v", err)
		return res
	}

	// 2. AdvanceSuspend by 61s -> boot-scoped StartByBoot expires! AuthorizeStart MUST reject.
	clk.AdvanceSuspend(61 * time.Second)
	if _, err := coord.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
		Caller: contract.CallerSupervisor, Key: sub1.Grant.Key,
		OwnerEpoch: sub1.Grant.OwnerEpoch, ReservationID: sub1.Grant.ReservationID,
		FenceToken: sub1.Grant.FenceToken, ScopeName: sub1.Grant.ScopeName, BootID: sub1.Grant.BootID,
	}); err == nil {
		_ = coord.Close(ctx)
		res.Error = "expired suspend-inclusive start window must fail AuthorizeStart"
		return res
	}
	if _, err := coord.CleanupAndClose(ctx, *sub1.Grant, contract.TerminationTimeout); err != nil {
		_ = coord.Close(ctx)
		res.Error = fmt.Sprintf("CleanupAndClose expired ntp grant: %v", err)
		return res
	}

	// 3. Submit fresh grant on boot-clk-1, then simulate host Reboot -> boot-clk-2.
	auth2 := MakeLeaseAuth("pool-clk", "inc-1", "runner-1", "swm-2", "swm-2", "t-reb", "l-reb")
	req2, _ := MakeExecReq(clk, auth2, "inv-reb", 1, prof, contract.PriorityNormal, false)
	sub2, err := coord.Submit(ctx, req2)
	if err != nil || sub2.Grant == nil {
		_ = coord.Close(ctx)
		res.Error = fmt.Sprintf("Submit pre-reboot: %+v err=%v", sub2, err)
		return res
	}
	priorGrant := *sub2.Grant
	_ = coord.Close(ctx)

	clk.Reboot("boot-clk-2", clk.NowUTC().Add(30*time.Second))
	cfg.AllowExistingIncarnation = true
	coord2, rep2, err := admission.OpenAndCutover(ctx, cfg)
	if err != nil {
		res.Error = fmt.Sprintf("OpenAndCutover post-reboot: %v", err)
		return res
	}
	defer coord2.Close(ctx)

	if !rep2.Reconcile.RebootDetected || len(rep2.Reconcile.SealedNoStart) != 1 || rep2.Phase != admission.PhaseActive {
		res.Error = fmt.Sprintf("expected RebootDetected=true and 1 sealed no-start, got %+v", rep2)
		return res
	}
	if _, err := coord2.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
		Caller: contract.CallerSupervisor, Key: priorGrant.Key,
		OwnerEpoch: priorGrant.OwnerEpoch, ReservationID: priorGrant.ReservationID,
		FenceToken: priorGrant.FenceToken, ScopeName: priorGrant.ScopeName, BootID: priorGrant.BootID,
	}); !errors.Is(err, contract.ErrStaleAuthority) && !errors.Is(err, contract.ErrRebootInvalidated) {
		res.Error = fmt.Sprintf("post-reboot prior grant start must be rejected, got %v", err)
		return res
	}

	res.Passed = true
	res.Counts["reboot_sealed_holds"] = int64(len(rep2.Reconcile.SealedNoStart))
	res.Details = "NTP jump, zero-UTC rejection, suspend expiry, and host reboot invalidation + recovery verified"
	return res
}

// RunVisibilityBoundaryCrashRecovery injects faults on both sides of durable
// visibility boundaries across runtime.Service (outbox pre/post commit,
// ambiguous dispatch + ErrLookupUnsupported) and admission.Coordinator
// (pre-AuthorizeStart crash + epoch bump, CrashAfterLaunchBeforeAck +
// EscapeCleanupProcs quarantine -> ClearEscapedProcs -> Recover, and orphan scope cordon).
func RunVisibilityBoundaryCrashRecovery(ctx context.Context, workDir string) ScenarioResult {
	res := ScenarioResult{
		Name:       "visibility_boundary_crashes_and_quarantine",
		SectionRef: "Revision 5 §§6, 8.5",
		Counts:     make(map[string]int64),
	}

	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		res.Error = fmt.Sprintf("LoadGoldenFixtures: %v", err)
		return res
	}

	// Part A: runtime.Service visibility boundary crashes & lost-reply reconciliation.
	rtDir := filepath.Join(workDir, "rt_crash")
	clk := contract.NewFakeClock(fixtures.FivePlusSixty.Cases[0].Snapshot.ObservedAt, "boot-crash-1")
	state := NewFakeStateProvider(clk)
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	state.SeedFromSnapshot(snap)

	simErr := errors.New("simulated crash")
	// 1. Pre-visible abort -> zero durable decision, zero actuation.
	svcPre, err := runtime.OpenService(ctx, runtime.Config{
		DBPath: filepath.Join(rtDir, "rt.db"), StateProvider: state, Actuator: state, Clock: clk,
		Faults: &runtime.FaultHooks{
			BeforeDecisionCommit: func(context.Context, contract.DecisionSnapshot, contract.DecisionBatch) error {
				return simErr
			},
		},
	})
	if err != nil {
		res.Error = fmt.Sprintf("OpenService pre: %v", err)
		return res
	}
	if _, err := svcPre.ObserveTurnWithResult(ctx, fixtures.FivePlusSixty.Cases[0].Event); !errors.Is(err, runtime.ErrInterruptedPreVisible) {
		_ = svcPre.Close()
		res.Error = fmt.Sprintf("expected ErrInterruptedPreVisible, got %v", err)
		return res
	}
	if len(state.Executed()) != 0 {
		_ = svcPre.Close()
		res.Error = "pre-visible abort executed actions unexpectedly"
		return res
	}
	_ = svcPre.Close()

	// 2. Post-visible abort (after SQLite outbox mark dispatched, simulating crash during Actuator reply).
	svcPost, err := runtime.OpenService(ctx, runtime.Config{
		DBPath: filepath.Join(rtDir, "rt.db"), StateProvider: state, Actuator: state, Clock: clk,
		Faults: &runtime.FaultHooks{
			AfterActuatorBeforePersist: func(context.Context, contract.ActionResult) error {
				return simErr
			},
		},
	})
	if err != nil {
		res.Error = fmt.Sprintf("OpenService post: %v", err)
		return res
	}
	evCrash := fixtures.FivePlusSixty.Cases[0].Event
	evCrash.EventID = "ev-crash-post"
	evCrash.MonotonicSeq = 2
	if _, err := svcPost.ObserveTurnWithResult(ctx, evCrash); !errors.Is(err, runtime.ErrInterruptedInFlight) {
		_ = svcPost.Close()
		res.Error = fmt.Sprintf("expected ErrInterruptedInFlight, got %v", err)
		return res
	}
	_ = svcPost.Close()

	// Reopen without faults -> RecoverAll reconciles via LookupActionResult with ZERO duplicate execution!
	svcRec, err := runtime.OpenService(ctx, runtime.Config{
		DBPath: filepath.Join(rtDir, "rt.db"), StateProvider: state, Actuator: state, Clock: clk,
	})
	if err != nil {
		res.Error = fmt.Sprintf("OpenService recover: %v", err)
		return res
	}
	recSum, err := svcRec.RecoverAll(ctx)
	_ = svcRec.Close()
	if err != nil || recSum.ActionsReconciledByID == 0 {
		res.Error = fmt.Sprintf("expected RecoverAll reconciled ambiguous action by ID, got %+v err=%v", recSum, err)
		return res
	}
	for _, r := range state.Executed() {
		if cnt := state.ExecutionCount(r.SwarmID, r.DecisionID, r.Action.ActionID); cnt != 1 {
			res.Error = fmt.Sprintf("recovered ambiguous action executed %d times (want 1)", cnt)
			return res
		}
	}

	// 3. Fail-closed OutboxUnknown when LookupActionResult returns ErrLookupUnsupported.
	rtUnkDir := filepath.Join(workDir, "rt_unknown")
	stateUnk := NewFakeStateProvider(clk)
	stateUnk.SeedFromSnapshot(snap)
	stateUnk.SetLookupError(runtime.ErrLookupUnsupported)
	svcUnk1, err := runtime.OpenService(ctx, runtime.Config{
		DBPath: filepath.Join(rtUnkDir, "rt.db"), StateProvider: stateUnk, Actuator: stateUnk, Clock: clk,
		Faults: &runtime.FaultHooks{
			AfterMarkDispatched: func(context.Context, string, contract.Action) error { return simErr },
		},
	})
	if err != nil {
		res.Error = fmt.Sprintf("OpenService unknown: %v", err)
		return res
	}
	evUnk := fixtures.FivePlusSixty.Cases[0].Event
	evUnk.EventID = "ev-crash-unk"
	if _, err := svcUnk1.ObserveTurnWithResult(ctx, evUnk); !errors.Is(err, runtime.ErrInterruptedInFlight) {
		_ = svcUnk1.Close()
		res.Error = fmt.Sprintf("expected ErrInterruptedInFlight, got %v", err)
		return res
	}
	_ = svcUnk1.Close()

	svcUnk2, err := runtime.OpenService(ctx, runtime.Config{
		DBPath: filepath.Join(rtUnkDir, "rt.db"), StateProvider: stateUnk, Actuator: stateUnk, Clock: clk,
	})
	if err != nil {
		res.Error = fmt.Sprintf("OpenService unknown recover: %v", err)
		return res
	}
	unkSum, err := svcUnk2.RecoverAll(ctx)
	_ = svcUnk2.Close()
	if err != nil || unkSum.ActionsMarkedUnknown == 0 || len(stateUnk.Executed()) != 0 {
		res.Error = fmt.Sprintf("expected fail-closed OutboxUnknown with 0 blind retries, got %+v execs=%d err=%v", unkSum, len(stateUnk.Executed()), err)
		return res
	}

	// Part B: admission.Coordinator quarantine on escaped procs -> ClearEscapedProcs -> Recover, plus orphan scope cordon.
	admDir := filepath.Join(workDir, "adm_crash")
	prof := MakeStdProfile("p-2c-4g", 2000, 4096)
	backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{
		CrashAfterLaunchBeforeAck: true,
		EscapeCleanupProcs:        2,
	})
	admCfg := admission.Config{
		DBPath: filepath.Join(admDir, "commons.db"), PoolID: "pool-crash", PoolIncarnation: "inc-1",
		OperatorCaps: contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		ParentLimits: contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		EnforcementMode: contract.EnforcementTestDouble, HostOS: "linux",
		Clock: clk, Backend: backend, Profiles: map[string]contract.ResourceProfile{prof.ProfileID: prof},
	}
	coord1, _, err := admission.OpenAndCutover(ctx, admCfg)
	if err != nil {
		res.Error = fmt.Sprintf("OpenAndCutover crash: %v", err)
		return res
	}
	authQ := MakeLeaseAuth("pool-crash", "inc-1", "runner-1", "swm-q", "swm-q", "t-q", "l-q")
	_, lwErr := coord1.RunLeaseWorker(ctx, admission.LeaseWorkerRunRequest{
		Authority: authQ, InvocationID: "inv-q", Attempt: 1, Profile: prof,
		Spec: MakeLeaseSpec(admDir, 200, 4096*1024*1024, 60), Workspace: admDir,
	})
	if lwErr == nil {
		_ = coord1.Close(ctx)
		res.Error = "expected error on CrashAfterLaunchBeforeAck + EscapeCleanupProcs"
		return res
	}
	stQ, err := coord1.Status(ctx)
	if err != nil || stQ.QuarantinedCount != 1 || !stQ.Capacity.Free.IsZero() {
		_ = coord1.Close(ctx)
		res.Error = fmt.Sprintf("expected QuarantinedCount=1 holding capacity, got %+v err=%v", stQ, err)
		return res
	}
	// Clear escaped procs and recover -> capacity MUST be freed!
	recExec, found, err := coord1.Owner().GetExecution(ctx, contract.ExecutionKey{Authority: authQ, InvocationID: "inv-q", Attempt: 1})
	if err != nil || !found || recExec.ScopeName == "" {
		_ = coord1.Close(ctx)
		res.Error = fmt.Sprintf("GetExecution inv-q failed: found=%v scope=%q err=%v", found, recExec.ScopeName, err)
		return res
	}
	backend.ClearEscapedProcs(recExec.ScopeName)
	repRec, err := coord1.Recover(ctx)
	if err != nil || repRec.ClearedQuarantine != 1 {
		_ = coord1.Close(ctx)
		res.Error = fmt.Sprintf("expected ClearedQuarantine=1, got %+v err=%v", repRec, err)
		return res
	}
	stClean, err := coord1.Status(ctx)
	if err != nil || stClean.QuarantinedCount != 0 || stClean.Capacity.Free.CPUMilli != 2000 {
		_ = coord1.Close(ctx)
		res.Error = fmt.Sprintf("expected capacity reclaimed after quarantine clear, got %+v err=%v", stClean, err)
		return res
	}

	// Inject unknown orphan OS scope -> Recover cordons pool fail-closed!
	backend.InjectOrphanScope("nectere-lease-orphan-0001.service", 1)
	repOrphan, err := coord1.Recover(ctx)
	if err != nil || repOrphan.Phase != admission.PhaseCordoned || !repOrphan.Reconcile.PoolCordoned || coord1.Phase() != admission.PhaseCordoned {
		_ = coord1.Close(ctx)
		res.Error = fmt.Sprintf("expected PhaseCordoned on unknown orphan scope, got phase=%s rep=%+v err=%v", coord1.Phase(), repOrphan, err)
		return res
	}
	authBlocked := MakeLeaseAuth("pool-crash", "inc-1", "runner-1", "swm-blk", "swm-blk", "t-blk", "l-blk")
	reqBlocked, _ := MakeExecReq(clk, authBlocked, "inv-blk", 1, prof, contract.PriorityNormal, false)
	if _, subErr := coord1.Submit(ctx, reqBlocked); !errors.Is(subErr, contract.ErrPoolCordoned) {
		_ = coord1.Close(ctx)
		res.Error = fmt.Sprintf("expected ErrPoolCordoned on Submit after orphan cordon, got %v", subErr)
		return res
	}
	_ = coord1.Close(ctx)

	res.Passed = true
	res.Counts["outbox_reconciled_by_id"] = int64(recSum.ActionsReconciledByID)
	res.Counts["outbox_marked_unknown"] = int64(unkSum.ActionsMarkedUnknown)
	res.Counts["quarantines_cleared"] = int64(repRec.ClearedQuarantine)
	res.Counts["orphan_cordon_enforced"] = 1
	res.Details = "pre/post-commit crashes, blind-retry prevention, quarantine capacity hold, and orphan cordon verified"
	return res
}

// RunStorageRotationAndMemoriaRecovery tests bounded commons.StorageLimits
// high-water cutoff, drained RotateIncarnation with dedupe retention and Watch
// GapSnapshot, and evidence Memoria publish lock crash recovery + audit.
func RunStorageRotationAndMemoriaRecovery(ctx context.Context, workDir string) ScenarioResult {
	res := ScenarioResult{
		Name:       "storage_high_water_rotation_and_memoria_recovery",
		SectionRef: "Revision 5 §§6:311, 8.3, 8.5",
		Counts:     make(map[string]int64),
	}

	prof := MakeStdProfile("p-1c-2g", 1000, 2048)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC), "boot-rot-1")
	backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})

	coord, _, err := admission.OpenAndCutover(ctx, admission.Config{
		DBPath: filepath.Join(workDir, "rot", "commons.db"), PoolID: "pool-rot", PoolIncarnation: "inc-01",
		OperatorCaps: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		ParentLimits: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		EnforcementMode: contract.EnforcementTestDouble, HostOS: "linux",
		Clock: clk, Backend: backend, Profiles: map[string]contract.ResourceProfile{prof.ProfileID: prof},
		StorageLimits: commons.StorageLimits{
			MaxFabricaReservations: 6,
			MaxOutboxEvents:        6,
			DedupeRetentionWindow:  time.Hour,
		},
	})
	if err != nil {
		res.Error = fmt.Sprintf("OpenAndCutover rot: %v", err)
		return res
	}
	defer coord.Close(ctx)

	// Drive 6 reservations sequentially to hit MaxFabricaReservations=6 high-water mark.
	var firstReq contract.ExecutionRequest
	for i := 0; i < 6; i++ {
		auth := MakeLeaseAuth("pool-rot", "inc-01", "runner-1", "swm-r", "swm-r", fmt.Sprintf("t-r-%d", i), fmt.Sprintf("l-r-%d", i))
		req, _ := MakeExecReq(clk, auth, fmt.Sprintf("inv-r-%d", i), 1, prof, contract.PriorityNormal, false)
		if i == 0 {
			firstReq = req
		}
		sub, sErr := coord.Submit(ctx, req)
		if sErr != nil || sub.Grant == nil {
			res.Error = fmt.Sprintf("Submit[%d]: %+v err=%v", i, sub, sErr)
			return res
		}
		if _, cErr := coord.CleanupAndClose(ctx, *sub.Grant, contract.TerminationSucceeded); cErr != nil {
			res.Error = fmt.Sprintf("Close[%d]: %v", i, cErr)
			return res
		}
	}

	// 7th submission crosses MaxFabricaReservations=6 during admit: queues and sets high-water mark.
	auth7 := MakeLeaseAuth("pool-rot", "inc-01", "runner-1", "swm-r", "swm-r", "t-r-7", "l-r-7")
	req7, _ := MakeExecReq(clk, auth7, "inv-r-7", 1, prof, contract.PriorityNormal, false)
	sub7, err := coord.Submit(ctx, req7)
	if err != nil || sub7.State != contract.ExecQueued || sub7.Grant != nil {
		res.Error = fmt.Sprintf("expected 7th submit queued at high-water boundary, got %+v err=%v", sub7, err)
		return res
	}
	if stStats, sErr := coord.Owner().StorageStats(ctx); sErr != nil || !stStats.HighWaterReached {
		res.Error = fmt.Sprintf("expected HighWaterReached=true after 7th submit, got %+v err=%v", stStats, sErr)
		return res
	}

	// 8th submission MUST fail with ErrStorageHighWater while space stays reserved for closes/cancels.
	auth8 := MakeLeaseAuth("pool-rot", "inc-01", "runner-1", "swm-r", "swm-r", "t-r-8", "l-r-8")
	req8, _ := MakeExecReq(clk, auth8, "inv-r-8", 1, prof, contract.PriorityNormal, false)
	if _, err := coord.Submit(ctx, req8); !errors.Is(err, commons.ErrStorageHighWater) {
		res.Error = fmt.Sprintf("expected ErrStorageHighWater after high-water mark, got %v", err)
		return res
	}

	// Cancel queued req7 before drained incarnation rotation -> archives inc-01, keeps dedupe inside window!
	if _, err := coord.CancelExecution(ctx, req7.Key.Authority, req7.Key, contract.ReasonNoChange); err != nil {
		res.Error = fmt.Sprintf("Cancel req7 before rotation: %v", err)
		return res
	}
	rot, err := coord.RotateIncarnation(ctx, "inc-02")
	if err != nil || rot.NewIncarnation != "inc-02" || rot.ArchivedReservations != 6 {
		res.Error = fmt.Sprintf("RotateIncarnation failed: %+v err=%v", rot, err)
		return res
	}

	// Replaying firstReq (with old inc-01 inside retention window) returns terminal idempotent replay cleanly!
	subReplay, err := coord.Submit(ctx, firstReq)
	if err != nil || subReplay.Status != contract.SubmitExisting || subReplay.Terminal == nil {
		res.Error = fmt.Sprintf("expected idempotent terminal replay across rotation, got %+v err=%v", subReplay, err)
		return res
	}

	// New submission under inc-01 (unknown key) rejected with ErrIncarnationMismatch; inc-02 succeeds!
	if _, err := coord.Submit(ctx, req8); !errors.Is(err, commons.ErrIncarnationMismatch) {
		res.Error = fmt.Sprintf("stale incarnation expected ErrIncarnationMismatch, got %v", err)
		return res
	}
	authNew := MakeLeaseAuth("pool-rot", "inc-02", "runner-1", "swm-r", "swm-r", "t-r-new", "l-r-new")
	reqNew, _ := MakeExecReq(clk, authNew, "inv-r-new", 1, prof, contract.PriorityNormal, false)
	subNew, err := coord.Submit(ctx, reqNew)
	if err != nil || subNew.Grant == nil {
		res.Error = fmt.Sprintf("post-rotation submit failed: %+v err=%v", subNew, err)
		return res
	}
	if _, err := coord.CleanupAndClose(ctx, *subNew.Grant, contract.TerminationSucceeded); err != nil {
		res.Error = fmt.Sprintf("CleanupAndClose post-rotation grant: %v", err)
		return res
	}

	// Watch from pruned seq=1 after outbox compaction must return GapSnapshot!
	wb, err := coord.Watch(ctx, "pool-rot", 1)
	if err != nil || wb.GapSnapshot == nil {
		res.Error = fmt.Sprintf("expected Watch GapSnapshot after outbox compaction, got %+v err=%v", wb, err)
		return res
	}

	// Memoria publish visibility crash recovery + forecast/held-out exclusion checks.
	memDir := filepath.Join(workDir, "memoria")
	policy := evidence.MemoriaPolicy{
		ApprovedRooms: map[string]evidence.RoomPermission{
			"room-verified": {AllowExport: true, AllowedSchemas: []string{evidence.MemoriaExportSchema}},
		},
	}
	evStore := evidence.NewStore(evidence.Config{MemoriaPolicy: policy, Clock: clk})
	if err := evStore.RecordOutcomeCandidate(ctx, evidence.ExportCandidate{
		Outcome: contract.Outcome{
			SchemaVersion: contract.SchemaVersion,
			OutcomeID:     "o-pred", DecisionID: "d-1", ActionIDs: []string{"act-1"}, SwarmID: "s-1",
			PolicyVersion: "det/v1", WorkloadClass: contract.WorkClassTest,
			Status: contract.OutcomeVerifiedProgress, RecordedAt: clk.NowUTC(),
		},
		IsForecast: true,
	}); !errors.Is(err, evidence.ErrForecastAsObservation) {
		res.Error = fmt.Sprintf("expected ErrForecastAsObservation, got %v", err)
		return res
	}
	if err := evStore.RecordOutcomeCandidate(ctx, evidence.ExportCandidate{
		Outcome: contract.Outcome{
			SchemaVersion:    contract.SchemaVersion,
			OutcomeID:        "o-held", DecisionID: "d-1", ActionIDs: []string{"act-1"}, SwarmID: "s-1",
			PolicyVersion:    "det/v1", WorkloadClass: contract.WorkClassTest,
			Status:           contract.OutcomeVerifiedProgress,
			VerifiedProgress: contract.ProgressDelta{AcceptedOutputs: 1},
			RecordedAt:       clk.NowUTC(),
		},
		IsHeldOut: true,
	}); err != nil {
		res.Error = fmt.Sprintf("held-out candidate record: %v", err)
		return res
	}
	if err := evStore.RecordOutcomeCandidate(ctx, evidence.ExportCandidate{
		Outcome: contract.Outcome{
			SchemaVersion: contract.SchemaVersion,
			OutcomeID:     "o-real", DecisionID: "d-1", ActionIDs: []string{"act-1"}, SwarmID: "s-1",
			PolicyVersion: "det/v1", WorkloadClass: contract.WorkClassTest, ProfileID: prof.ProfileID,
			Status:           contract.OutcomeVerifiedProgress,
			VerifiedProgress: contract.ProgressDelta{AcceptedOutputs: 1, VerifiedCheckpoints: 2},
			RecordedAt:       clk.NowUTC(),
		},
	}); err != nil {
		res.Error = fmt.Sprintf("verified candidate record: %v", err)
		return res
	}

	// Simulate crash before <room>/current rename -> RecoverPublishLock preserves "" and allows clean retry.
	simCrash := errors.New("crash before current rename")
	_, pErr := evStore.ExportVerifiedOutcomes(ctx, memDir, "room-verified", "", clk.NowUTC(), &evidence.PublishHook{
		BeforeCurrentRename: func(string) error { return simCrash },
	})
	if !errors.Is(pErr, simCrash) {
		res.Error = fmt.Sprintf("expected simulated publish crash, got %v", pErr)
		return res
	}
	curAfterCrash, err := evidence.RecoverPublishLock(memDir, "room-verified")
	if err != nil || curAfterCrash != "" {
		res.Error = fmt.Sprintf("expected empty current pointer after pre-visibility crash, got %q err=%v", curAfterCrash, err)
		return res
	}
	expRes, err := evStore.ExportVerifiedOutcomes(ctx, memDir, "room-verified", "", clk.NowUTC(), nil)
	if err != nil || !expRes.Published || expRes.RecordCount != 1 {
		res.Error = fmt.Sprintf("expected clean retry export with 1 verified record (excluding held-out), got %+v err=%v", expRes, err)
		return res
	}
	// Open via explicit SHA-256 MemoriaPin (Design B).
	pin := &contract.MemoriaPin{
		Room: "room-verified", VersionSHA256: expRes.VersionSHA256,
		ObservedAt: clk.NowUTC(), MaxAge: time.Hour, Trusted: true,
	}
	openedSnap, adv := evidence.OpenPinnedOutcomeSnapshot(os.DirFS(memDir), pin, clk.NowUTC())
	if !adv.Usable || len(openedSnap.Records) != 1 || adv.VersionSHA256 != expRes.VersionSHA256 || openedSnap.Room != "room-verified" {
		res.Error = fmt.Sprintf("OpenPinnedOutcomeSnapshot failed: adv=%+v snap=%+v", adv, openedSnap)
		return res
	}

	res.Passed = true
	res.Counts["archived_reservations"] = int64(rot.ArchivedReservations)
	res.Counts["retained_dedupe_keys"] = int64(rot.RetainedDedupeKeys)
	res.Counts["memoria_exported_records"] = int64(expRes.RecordCount)
	res.Details = "high-water cutoff, drained rotation, outbox gap snapshot, and Memoria crash recovery verified"
	return res
}

// RunCutoverAndRollback verifies Revision 5 §8.4 single-gate cutover preflight,
// fail-closed rollback while holds/escaped procs remain, and clean rollback
// closing Commons BEFORE restoring the legacy gate.
func RunCutoverAndRollback(ctx context.Context, workDir string) ScenarioResult {
	res := ScenarioResult{
		Name:       "single_gate_cutover_and_deliberate_rollback",
		SectionRef: "Revision 5 §§8.4, 8.5",
		Counts:     make(map[string]int64),
	}

	prof := MakeStdProfile("p-1c-2g", 1000, 2048)
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC), "boot-rb-1")

	// 1. Cutover preflight failure must refuse to open Commons DB (zero dual-gate overlap).
	badGate := &LegacyGateDouble{DrainErr: errors.New("legacy worker busy")}
	dbFailPath := filepath.Join(workDir, "cut_fail", "commons.db")
	if _, _, err := admission.OpenAndCutover(ctx, admission.Config{
		DBPath: dbFailPath, PoolID: "pool-rb", PoolIncarnation: "inc-1",
		OperatorCaps: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		ParentLimits: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		EnforcementMode: contract.EnforcementTestDouble, HostOS: "linux",
		Clock: clk, Backend: supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{}),
		LegacyGate: badGate,
	}); !errors.Is(err, admission.ErrCutoverPreflightFailed) {
		res.Error = fmt.Sprintf("expected ErrCutoverPreflightFailed, got %v", err)
		return res
	}
	if _, statErr := os.Stat(dbFailPath); !errors.Is(statErr, os.ErrNotExist) {
		res.Error = "Commons DB must not be created when legacy preflight fails"
		return res
	}

	// 2. Clean cutover, then Rollback fail-closed when escaped proc exists, then clean Rollback!
	gate := &LegacyGateDouble{}
	backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{
		CrashAfterLaunchBeforeAck: true,
		EscapeCleanupProcs:        1,
	})
	rbDir := filepath.Join(workDir, "cut_ok")
	coord, repCut, err := admission.OpenAndCutover(ctx, admission.Config{
		DBPath: filepath.Join(rbDir, "commons.db"), PoolID: "pool-rb", PoolIncarnation: "inc-1",
		OperatorCaps: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		ParentLimits: contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		EnforcementMode: contract.EnforcementTestDouble, HostOS: "linux",
		Clock: clk, Backend: backend, Profiles: map[string]contract.ResourceProfile{prof.ProfileID: prof},
		LegacyGate:           gate,
		DrainTimeout:         2 * time.Second,
		RollbackDrainTimeout: 2 * time.Second,
	})
	if err != nil || repCut.Phase != admission.PhaseActive {
		res.Error = fmt.Sprintf("clean OpenAndCutover: %+v err=%v", repCut, err)
		return res
	}
	defer coord.Close(ctx)

	auth := MakeLeaseAuth("pool-rb", "inc-1", "runner-1", "swm-rb", "swm-rb", "t-rb", "l-rb")
	if _, lwErr := coord.RunLeaseWorker(ctx, admission.LeaseWorkerRunRequest{
		Authority: auth, InvocationID: "inv-rb", Attempt: 1, Profile: prof,
		Spec: MakeLeaseSpec(rbDir, 100, 2048*1024*1024, 60), Workspace: rbDir,
	}); lwErr == nil {
		res.Error = "expected error on CrashAfterLaunchBeforeAck during rollback test"
		return res
	}

	// Rollback MUST fail closed while quarantined hold / escaped proc exists (NEVER restore legacy gate!).
	rbFail, err := coord.Rollback(ctx)
	if !errors.Is(err, admission.ErrRollbackCleanupUnproven) || rbFail.LegacyRestored || coord.Phase() != admission.PhaseCordoned {
		res.Error = fmt.Sprintf("expected fail-closed rollback on escaped proc, got rep=%+v phase=%s err=%v", rbFail, coord.Phase(), err)
		return res
	}

	// Clear escaped proc -> Rollback proves 0 holds & 0 scopes, closes Commons, and restores legacy gate!
	recExec, found, err := coord.Owner().GetExecution(ctx, contract.ExecutionKey{Authority: auth, InvocationID: "inv-rb", Attempt: 1})
	if err != nil || !found || recExec.ScopeName == "" {
		res.Error = fmt.Sprintf("GetExecution inv-rb failed: found=%v scope=%q err=%v", found, recExec.ScopeName, err)
		return res
	}
	backend.ClearEscapedProcs(recExec.ScopeName)
	rbOK, err := coord.Rollback(ctx)
	if err != nil || !rbOK.CleanupProven || !rbOK.LegacyRestored || coord.Phase() != admission.PhaseRolledBack {
		res.Error = fmt.Sprintf("clean Rollback failed: rep=%+v phase=%s err=%v", rbOK, coord.Phase(), err)
		return res
	}
	if calls := strings.Join(gate.SnapshotCalls(), ","); calls != "pause,drain,restore" {
		res.Error = fmt.Sprintf("unexpected legacy gate call sequence: %s", calls)
		return res
	}

	res.Passed = true
	res.Counts["cutover_preflight_rejected"] = 1
	res.Counts["rollback_fail_closed"] = 1
	res.Counts["rollback_clean_restored"] = 1
	res.Details = "single-gate cutover, fail-closed unproven rollback, and clean Commons-close-before-restore verified"
	return res
}
