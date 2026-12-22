package commons

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func hex64(ch byte) string {
	return strings.Repeat(string(ch), 64)
}

func testClock() *contract.FakeClock {
	return contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-test-01")
}

func newTestConfig(t *testing.T, clk contract.Clock, poolID, inc string, cpuMilli, memMiB int64) Config {
	t.Helper()
	return Config{
		DBPath:          filepath.Join(t.TempDir(), "pool.sqlite"),
		PoolID:          poolID,
		PoolIncarnation: inc,
		PolicyRevision:  "rev-1",
		OperatorCaps: contract.ResourceVector{
			CPUMilli:  cpuMilli,
			MemoryMiB: memMiB,
		},
		ParentLimits: contract.ResourceVector{
			CPUMilli:  cpuMilli,
			MemoryMiB: memMiB,
		},
		EnforcementMode: contract.EnforcementTestDouble,
		HostOS:          "linux",
		Clock:           clk,
	}
}

func makeTaskReq(clk contract.Clock, poolID, inc, runner, rootSwarm, swarm, invID string, attempt uint64, cpuMilli, memMiB int64, maxRun time.Duration) contract.ExecutionRequest {
	now := clk.NowUTC()
	nowBoot := clk.BootElapsed()
	return contract.ExecutionRequest{
		SchemaVersion: contract.SchemaVersion,
		Key: contract.ExecutionKey{
			Authority: contract.CallerAuthority{
				PoolID:            poolID,
				PoolIncarnation:   inc,
				RunnerID:          runner,
				OperatorPrincipal: "principal-local",
				RootSwarmID:       rootSwarm,
				SwarmID:           swarm,
				AuthKind:          contract.AuthTaskLease,
				TaskID:            "task-" + invID,
				LeaseID:           "lease-" + invID,
				LeaseGeneration:   1,
				ProtocolID:        "proto-1",
				WorkerID:          "worker-" + runner,
				GrantDigest:       hex64('3'),
			},
			InvocationID: invID,
			Attempt:      attempt,
		},
		RecipeDigest:         hex64('1'),
		InputSnapshotDigest:  hex64('2'),
		ProfileID:            fmt.Sprintf("prof-%dm-%d", cpuMilli, memMiB),
		ProfileRevision:      1,
		ProfileDigest:        hex64('4'),
		Vector:               contract.ResourceVector{CPUMilli: cpuMilli, MemoryMiB: memMiB},
		MaxRuntime:           maxRun,
		HardStopUTC:          now.Add(maxRun * 2),
		BootDeadline:         nowBoot + maxRun*2,
		PermittedScopeDigest: hex64('5'),
		WorkClass:            contract.WorkClassTest,
		PriorityBand:         contract.PriorityNormal,
	}
}

func makeBoundedLocalReq(clk contract.Clock, poolID, inc, runner, rootSwarm, invID string, attempt uint64, cpuMilli, memMiB int64, maxRun time.Duration) contract.ExecutionRequest {
	now := clk.NowUTC()
	nowBoot := clk.BootElapsed()
	return contract.ExecutionRequest{
		SchemaVersion: contract.SchemaVersion,
		Key: contract.ExecutionKey{
			Authority: contract.CallerAuthority{
				PoolID:            poolID,
				PoolIncarnation:   inc,
				RunnerID:          runner,
				OperatorPrincipal: "principal-local",
				RootSwarmID:       rootSwarm,
				AuthKind:          contract.AuthBoundedLocalRun,
				LocalRunID:        "run-" + invID,
				AuthorizedBy:      "operator-local",
				RunExpiresAt:      now.Add(maxRun * 2),
				ScopeDigest:       hex64('5'),
			},
			InvocationID: invID,
			Attempt:      attempt,
		},
		RecipeDigest:         hex64('1'),
		InputSnapshotDigest:  hex64('2'),
		ProfileID:            fmt.Sprintf("prof-%dm-%d", cpuMilli, memMiB),
		ProfileRevision:      1,
		ProfileDigest:        hex64('4'),
		Vector:               contract.ResourceVector{CPUMilli: cpuMilli, MemoryMiB: memMiB},
		MaxRuntime:           maxRun,
		HardStopUTC:          now.Add(maxRun * 2),
		BootDeadline:         nowBoot + maxRun*2,
		PermittedScopeDigest: hex64('5'),
		WorkClass:            contract.WorkClassBuild,
		PriorityBand:         contract.PriorityNormal,
	}
}

func TestScopeNameCompatibilityAndDeterminism(t *testing.T) {
	tag := PoolTag("pool-main")
	if len(tag) != 8 {
		t.Fatalf("expected 8-hex pool tag, got %q", tag)
	}
	name1 := ScopeNameForAttempt("pool-main", "inc-01", 1, hex64('a'), "res-1", 1)
	name2 := ScopeNameForAttempt("pool-main", "inc-01", 1, hex64('a'), "res-1", 1)
	name3 := ScopeNameForAttempt("pool-main", "inc-01", 2, hex64('a'), "res-1", 1)
	if name1 != name2 {
		t.Fatalf("ScopeNameForAttempt not deterministic: %q != %q", name1, name2)
	}
	if name1 == name3 {
		t.Fatalf("different epochs must yield distinct scope names: %q", name1)
	}
	if !strings.HasPrefix(name1, "nectere-lease-"+tag) || !strings.HasSuffix(name1, ".service") {
		t.Fatalf("scope name %q does not start with pool tag %q", name1, tag)
	}
	if err := leaseworker.ValidateUnit(name1); err != nil {
		t.Fatalf("ScopeNameForAttempt failed leaseworker.ValidateUnit: %v", err)
	}
}

func TestExclusiveLockInProcessCrossProcessAndStableIdentity(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	cfg := newTestConfig(t, clk, "pool-lock-1", "inc-01", 4000, 8192)

	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open primary owner: %v", err)
	}
	defer svc.Close()

	// Second open in the same process must fail with ErrOwnerLocked + ErrOwnerUnavailable.
	if _, err := Open(ctx, cfg); !errors.Is(err, ErrOwnerLocked) || !errors.Is(err, contract.ErrOwnerUnavailable) {
		t.Fatalf("expected ErrOwnerLocked/ErrOwnerUnavailable on duplicate in-process open, got %v", err)
	}

	// Second open from a separate OS subprocess must also fail while primary holds flock + SQLite EXCLUSIVE.
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperSubprocessOpenLock$")
	cmd.Env = append(os.Environ(),
		"COMMONS_HELPER_SUBPROCESS=1",
		"COMMONS_HELPER_DB="+cfg.DBPath,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("subprocess lock probe failed unexpectedly: %v\noutput: %s", err, string(out))
	}

	// Hardlink to the DB file must be rejected cleanly.
	hardlink := filepath.Join(filepath.Dir(cfg.DBPath), "pool-hardlink.sqlite")
	if err := os.Link(cfg.DBPath, hardlink); err != nil {
		t.Fatalf("create hardlink: %v", err)
	}
	defer os.Remove(hardlink)

	if err := svc.Close(); err != nil {
		t.Fatalf("Close primary owner: %v", err)
	}
	hlCfg := cfg
	hlCfg.DBPath = hardlink
	if _, err := Open(ctx, hlCfg); !errors.Is(err, ErrHardlinkRejected) {
		t.Fatalf("expected ErrHardlinkRejected for multiply-linked DB, got %v", err)
	}
	if err := os.Remove(hardlink); err != nil {
		t.Fatalf("remove hardlink: %v", err)
	}

	// Stable pool identity check: mismatched PoolID fails closed.
	wrongPool := cfg
	wrongPool.PoolID = "pool-other"
	if _, err := Open(ctx, wrongPool); !errors.Is(err, ErrPoolMismatch) {
		t.Fatalf("expected ErrPoolMismatch, got %v", err)
	}

	// Mismatched PoolIncarnation fails closed unless AllowExistingIncarnation is set.
	wrongInc := cfg
	wrongInc.PoolIncarnation = "inc-99"
	if _, err := Open(ctx, wrongInc); !errors.Is(err, ErrIncarnationMismatch) {
		t.Fatalf("expected ErrIncarnationMismatch, got %v", err)
	}

	// Unbounded envelope rejected.
	unbounded := newTestConfig(t, clk, "pool-unbounded", "inc-01", 0, 8192)
	if _, err := Open(ctx, unbounded); !errors.Is(err, contract.ErrUnboundedEnvelope) {
		t.Fatalf("expected ErrUnboundedEnvelope, got %v", err)
	}

	// Non-Linux fail-closed enforcement check via Fari policy.
	nonLinux := newTestConfig(t, clk, "pool-darwin", "inc-01", 4000, 8192)
	nonLinux.EnforcementMode = contract.EnforcementCgroupV2SystemdBwrap
	nonLinux.HostOS = "darwin"
	if _, err := Open(ctx, nonLinux); !errors.Is(err, contract.ErrInvalidGrant) {
		t.Fatalf("expected non-Linux cgroup_v2_systemd_bwrap fail-closed error, got %v", err)
	}
}

func TestHelperSubprocessOpenLock(t *testing.T) {
	if os.Getenv("COMMONS_HELPER_SUBPROCESS") != "1" {
		t.Skip("helper subprocess only")
	}
	dbPath := os.Getenv("COMMONS_HELPER_DB")
	cfg := Config{
		DBPath:          dbPath,
		PoolID:          "pool-lock-1",
		PoolIncarnation: "inc-01",
		OperatorCaps:    contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		ParentLimits:    contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		EnforcementMode: contract.EnforcementTestDouble,
		HostOS:          "linux",
		Clock:           testClock(),
	}
	svc, err := Open(context.Background(), cfg)
	if err == nil {
		_ = svc.Close()
		t.Fatalf("second OS process unexpectedly acquired exclusive pool lock!")
	}
	if !errors.Is(err, ErrOwnerLocked) && !errors.Is(err, contract.ErrOwnerUnavailable) {
		t.Fatalf("expected ErrOwnerLocked/ErrOwnerUnavailable in subprocess, got %v", err)
	}
}

func TestExpiryWhileDrainingAndOvercommitRejection(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	cfg := newTestConfig(t, clk, "pool-expiry-1", "inc-01", 4000, 8192)
	cfg.OperatorCaps.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 2, MinVRAMMiB: 24576}}
	cfg.ParentLimits.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 2, MinVRAMMiB: 24576}}

	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()

	// Impossible profile exceeds pool envelope and is denied immediately.
	impossible := makeTaskReq(clk, "pool-expiry-1", "inc-01", "runner-a", "root-a", "swarm-a", "inv-huge", 1, 5000, 2048, 30*time.Second)
	recImp, err := svc.Submit(ctx, impossible)
	if !errors.Is(err, contract.ErrInvalidProfile) || recImp.Status != contract.SubmitDenied || recImp.Reason != contract.ReasonImpossibleProfile {
		t.Fatalf("expected impossible_profile denial, got rec=%+v err=%v", recImp, err)
	}

	// Job 1 holds 3000m CPU, 6144 MiB RAM, 1 GPU with 30s TTL.
	req1 := makeTaskReq(clk, "pool-expiry-1", "inc-01", "runner-a", "root-a", "swarm-a", "inv-1", 1, 3000, 6144, 30*time.Second)
	req1.Vector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576}}
	r1, err := svc.Submit(ctx, req1)
	if err != nil || r1.State != contract.ExecHeld || r1.Grant == nil {
		t.Fatalf("Submit req1 failed: rec=%+v err=%v", r1, err)
	}

	sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})
	scope1, err := sup.PrepareScope(ctx, *r1.Grant)
	if err != nil {
		t.Fatalf("PrepareScope req1: %v", err)
	}
	auth1, err := svc.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
		Caller:        contract.CallerSupervisor,
		Key:           req1.Key,
		OwnerEpoch:    r1.Grant.OwnerEpoch,
		ReservationID: r1.Grant.ReservationID,
		FenceToken:    r1.Grant.FenceToken,
		ScopeName:     r1.Grant.ScopeName,
		BootID:        clk.BootID(),
	})
	if err != nil || !auth1.Authorized {
		t.Fatalf("AuthorizeStart req1: auth=%+v err=%v", auth1, err)
	}
	if _, err := sup.Launch(ctx, scope1, auth1); err != nil {
		t.Fatalf("Launch req1: %v", err)
	}
	if err := svc.ReportScopeState(ctx, contract.ScopeStateUpdate{
		Caller:        contract.CallerSupervisor,
		Key:           req1.Key,
		OwnerEpoch:    r1.Grant.OwnerEpoch,
		ReservationID: r1.Grant.ReservationID,
		FenceToken:    r1.Grant.FenceToken,
		ScopeName:     r1.Grant.ScopeName,
		State:         contract.ExecRunning,
		Reason:        contract.ReasonOK,
		ObservedAtUTC: clk.NowUTC(),
	}); err != nil {
		t.Fatalf("ReportScopeState running: %v", err)
	}

	// Advance clock past Fabrica reservation expiry (45s > 30s) while job 1 is STILL draining!
	clk.Advance(45 * time.Second)
	if err := svc.ReportScopeState(ctx, contract.ScopeStateUpdate{
		Caller:        contract.CallerSupervisor,
		Key:           req1.Key,
		OwnerEpoch:    r1.Grant.OwnerEpoch,
		ReservationID: r1.Grant.ReservationID,
		FenceToken:    r1.Grant.FenceToken,
		ScopeName:     r1.Grant.ScopeName,
		State:         contract.ExecDraining,
		Reason:        contract.ReasonWaitingCleanup,
		ObservedAtUTC: clk.NowUTC(),
	}); err != nil {
		t.Fatalf("ReportScopeState draining: %v", err)
	}

	// Status MUST show Fabrica used == 0 (expired in Fabrica), HeldUnsettled == 3000m/6144MiB, Free == 1000m/2048MiB!
	st, err := svc.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.Capacity.Used.CPUMilli != 0 || st.Capacity.HeldUnsettled.CPUMilli != 3000 || st.Capacity.Free.CPUMilli != 1000 {
		t.Fatalf("unexpected union accounting while expired+draining: used=%+v held=%+v free=%+v",
			st.Capacity.Used, st.Capacity.HeldUnsettled, st.Capacity.Free)
	}

	// Job 2 needs 2000m CPU, 4096 MiB -> MUST NOT be admitted (would overcommit 3000+2000=5000 > 4000)!
	req2 := makeTaskReq(clk, "pool-expiry-1", "inc-01", "runner-b", "root-b", "swarm-b", "inv-2", 1, 2000, 4096, 60*time.Second)
	r2, err := svc.Submit(ctx, req2)
	if err != nil {
		t.Fatalf("Submit req2: %v", err)
	}
	if r2.State != contract.ExecQueued || r2.Grant != nil {
		t.Fatalf("overcommit! req2 should stay queued while req1 drains, got state=%s grant=%+v", r2.State, r2.Grant)
	}
	if r2.Reason != contract.ReasonWaitingCleanup {
		t.Fatalf("expected waiting_cleanup reason when blocked by expired-yet-draining hold, got %q", r2.Reason)
	}

	// Job 3 needs 1000m CPU, 2048 MiB (no GPU) -> FITS alongside draining req1 (no future withholding!).
	req3 := makeTaskReq(clk, "pool-expiry-1", "inc-01", "runner-b", "root-b", "swarm-b", "inv-3", 1, 1000, 2048, 60*time.Second)
	r3, err := svc.Submit(ctx, req3)
	if err != nil || r3.State != contract.ExecHeld || r3.Grant == nil {
		t.Fatalf("smaller fitting job 3 should start immediately alongside draining job 1: rec=%+v err=%v", r3, err)
	}

	// Job 3 finishes and closes.
	scope3, err := sup.PrepareScope(ctx, *r3.Grant)
	if err != nil {
		t.Fatalf("PrepareScope req3: %v", err)
	}
	ev3, err := sup.SealAndDrain(ctx, scope3, contract.TerminationNoStart)
	if err != nil {
		t.Fatalf("SealAndDrain req3: %v", err)
	}
	if _, err := svc.CloseHold(ctx, contract.CloseHoldRequest{
		Caller:            contract.CallerSupervisor,
		Key:               req3.Key,
		OwnerEpoch:        r3.Grant.OwnerEpoch,
		ReservationID:     r3.Grant.ReservationID,
		FenceToken:        r3.Grant.FenceToken,
		TerminationReason: contract.TerminationNoStart,
		Disposition:       contract.ReasonOK,
		ScopeEvidence:     &ev3,
	}); err != nil {
		t.Fatalf("CloseHold req3: %v", err)
	}

	// Now supervisor drains expired Job 1 and calls CloseHold with valid ScopeEmptyEvidence.
	ev1, err := sup.SealAndDrain(ctx, scope1, contract.TerminationTimeout)
	if err != nil || !ev1.ProvesSafeReuse() {
		t.Fatalf("SealAndDrain req1: ev=%+v err=%v", ev1, err)
	}
	rcpt1, err := svc.CloseHold(ctx, contract.CloseHoldRequest{
		Caller:            contract.CallerSupervisor,
		Key:               req1.Key,
		OwnerEpoch:        r1.Grant.OwnerEpoch,
		ReservationID:     r1.Grant.ReservationID,
		FenceToken:        r1.Grant.FenceToken,
		TerminationReason: contract.TerminationTimeout,
		Disposition:       contract.ReasonOK,
		ScopeEvidence:     &ev1,
	})
	if err != nil || rcpt1.FinalState != contract.ExecClosed {
		t.Fatalf("CloseHold expired-while-draining req1 failed: rcpt=%+v err=%v", rcpt1, err)
	}

	// Job 2 must now be automatically admitted on capacity release!
	exec2, found, err := svc.GetExecution(ctx, req2.Key)
	if err != nil || !found || exec2.State != contract.ExecHeld || exec2.Grant == nil {
		t.Fatalf("expected req2 to be admitted immediately after req1 closed, got found=%v state=%s err=%v", found, exec2.State, err)
	}
}

func TestConcurrentAdmissionNeverOvercommits(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	cfg := newTestConfig(t, clk, "pool-conc-1", "inc-01", 4000, 8192)
	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()

	const totalJobs = 20
	var wg sync.WaitGroup
	errs := make(chan error, totalJobs)
	for i := 0; i < totalJobs; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			runner := "runner-a"
			root := "root-a"
			if idx%2 == 1 {
				runner = "runner-b"
				root = "root-b"
			}
			req := makeTaskReq(clk, "pool-conc-1", "inc-01", runner, root, root, fmt.Sprintf("conc-%02d", idx), 1, 1000, 2048, 60*time.Second)
			if _, err := svc.Submit(ctx, req); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent submit error: %v", err)
	}

	st, err := svc.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.HeldCount != 4 || st.QueuedCount != totalJobs-4 {
		t.Fatalf("expected exactly 4 held and %d queued (no overcommit), got held=%d queued=%d", totalJobs-4, st.HeldCount, st.QueuedCount)
	}
	if st.Capacity.Used.CPUMilli > 4000 || st.Capacity.Used.MemoryMiB > 8192 {
		t.Fatalf("overcommit detected: used=%+v", st.Capacity.Used)
	}
}

func TestIdempotencySingleChargeAndSingleFlight(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	cfg := newTestConfig(t, clk, "pool-charge-1", "inc-01", 4000, 8192)
	cfg.CostModel = fabrica.CostModel{
		CPUCorePerSec:   10,
		MemoryGiBPerSec: 5,
	}
	cfg.TotalBudget = 100000

	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()

	reqA := makeTaskReq(clk, "pool-charge-1", "inc-01", "runner-a", "root-a", "swarm-a", "inv-a-1", 1, 1000, 2048, 60*time.Second)
	rec1, err := svc.Submit(ctx, reqA)
	if err != nil || rec1.State != contract.ExecHeld || rec1.Grant == nil {
		t.Fatalf("initial submit failed: rec=%+v err=%v", rec1, err)
	}

	// Idempotent retries while held return identical ticket and grant with single charge.
	for i := 0; i < 3; i++ {
		replay, err := svc.Submit(ctx, reqA)
		if err != nil || replay.Status != contract.SubmitExisting || replay.TicketID != rec1.TicketID ||
			replay.Grant == nil || !replay.Grant.MatchesAuthorityTuple(*rec1.Grant) {
			t.Fatalf("retry %d did not replay identically: replay=%+v err=%v", i, replay, err)
		}
	}

	// Conflicting digest under the same ExecutionKey must return ErrRequestConflict.
	conflictReq := reqA
	conflictReq.RecipeDigest = hex64('9')
	recConf, err := svc.Submit(ctx, conflictReq)
	if !errors.Is(err, contract.ErrRequestConflict) || recConf.Status != contract.SubmitDenied || recConf.Reason != contract.ReasonRequestConflict {
		t.Fatalf("expected ErrRequestConflict, got rec=%+v err=%v", recConf, err)
	}

	charges, err := svc.ListCharges(ctx)
	if err != nil || len(charges) != 1 || charges[0].ChargeCount != 1 || charges[0].Cost != 1200 {
		// 1 core * 10 + 2 GiB * 5 = 20/sec * 60s = 1200 credits.
		t.Fatalf("expected 1 single charge of 1200, got %+v err=%v", charges, err)
	}

	// Advance 10s and close early -> verify pro-rata refund and single charge count = 1.
	clk.Advance(10 * time.Second)
	sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})
	scopeA, err := sup.PrepareScope(ctx, *rec1.Grant)
	if err != nil {
		t.Fatalf("PrepareScope: %v", err)
	}
	evA, err := sup.SealAndDrain(ctx, scopeA, contract.TerminationSucceeded)
	if err != nil {
		t.Fatalf("SealAndDrain: %v", err)
	}
	rcptA, err := svc.CloseHold(ctx, contract.CloseHoldRequest{
		Caller:            contract.CallerSupervisor,
		Key:               reqA.Key,
		OwnerEpoch:        rec1.Grant.OwnerEpoch,
		ReservationID:     rec1.Grant.ReservationID,
		FenceToken:        rec1.Grant.FenceToken,
		TerminationReason: contract.TerminationSucceeded,
		Disposition:       contract.ReasonOK,
		ScopeEvidence:     &evA,
	})
	if err != nil || rcptA.FinalState != contract.ExecClosed {
		t.Fatalf("CloseHold A: rcpt=%+v err=%v", rcptA, err)
	}
	if rcptA.ReservationCost != 200 || rcptA.ReservationRefund != 1000 {
		t.Fatalf("expected cost=200 refund=1000 after 10s of 60s, got cost=%d refund=%d", rcptA.ReservationCost, rcptA.ReservationRefund)
	}

	// Replaying CloseHold after close returns identical TerminalReceipt idempotently.
	rcptReplay, err := svc.CloseHold(ctx, contract.CloseHoldRequest{
		Caller:            contract.CallerSupervisor,
		Key:               reqA.Key,
		OwnerEpoch:        rec1.Grant.OwnerEpoch,
		ReservationID:     rec1.Grant.ReservationID,
		FenceToken:        rec1.Grant.FenceToken,
		TerminationReason: contract.TerminationSucceeded,
		Disposition:       contract.ReasonOK,
		ScopeEvidence:     &evA,
	})
	if err != nil || rcptReplay.ReceiptID != rcptA.ReceiptID {
		t.Fatalf("CloseHold replay mismatch: got %+v err=%v", rcptReplay, err)
	}

	// Terminal replay on Submit returns SubmitExisting + TerminalReceipt without re-charging or launching.
	termSub, err := svc.Submit(ctx, reqA)
	if err != nil || termSub.Status != contract.SubmitExisting || termSub.State != contract.ExecClosed || termSub.Terminal == nil || termSub.Terminal.ReceiptID != rcptA.ReceiptID {
		t.Fatalf("expected terminal SubmitExisting replay, got %+v err=%v", termSub, err)
	}

	// Single-flight coalescing within same runner (zero extra capacity/charge), NO cross-runner sharing.
	sfSponsor := makeBoundedLocalReq(clk, "pool-charge-1", "inc-01", "runner-b", "root-b", "sf-1", 1, 1000, 2048, 60*time.Second)
	sfSponsor.CacheEligible = true
	sfSponsor.SingleFlightKey = "build-pkg-x"
	recSponsor, err := svc.Submit(ctx, sfSponsor)
	if err != nil || recSponsor.State != contract.ExecHeld || recSponsor.Grant == nil {
		t.Fatalf("submit single-flight sponsor failed: %+v err=%v", recSponsor, err)
	}

	// Same-runner follower attaches with zero extra capacity and zero extra charge.
	sfFollower1 := makeBoundedLocalReq(clk, "pool-charge-1", "inc-01", "runner-b", "root-b", "sf-2", 1, 1000, 2048, 60*time.Second)
	sfFollower1.CacheEligible = true
	sfFollower1.SingleFlightKey = "build-pkg-x"
	recF1, err := svc.Submit(ctx, sfFollower1)
	if err != nil || recF1.State != contract.ExecQueued || recF1.Reason != contract.ReasonCoalescedFollower || recF1.Grant != nil {
		t.Fatalf("expected coalesced follower with zero grant, got %+v err=%v", recF1, err)
	}

	// Follower cancellation detaches ONLY the follower; sponsor remains held!
	if cRec, err := svc.Cancel(ctx, sfFollower1.Key.Authority, sfFollower1.Key, contract.ReasonOK); err != nil || cRec.State != contract.ExecClosed {
		t.Fatalf("follower cancel failed: %+v err=%v", cRec, err)
	}
	spRec, found, err := svc.GetExecution(ctx, sfSponsor.Key)
	if err != nil || !found || spRec.State != contract.ExecHeld {
		t.Fatalf("sponsor should remain held after follower cancel, got state=%s err=%v", spRec.State, err)
	}

	// Second follower attaches, then sponsor completes -> follower settles with 0 charge.
	sfFollower2 := makeBoundedLocalReq(clk, "pool-charge-1", "inc-01", "runner-b", "root-b", "sf-3", 1, 1000, 2048, 60*time.Second)
	sfFollower2.CacheEligible = true
	sfFollower2.SingleFlightKey = "build-pkg-x"
	recF2, err := svc.Submit(ctx, sfFollower2)
	if err != nil || recF2.Reason != contract.ReasonCoalescedFollower {
		t.Fatalf("expected second coalesced follower, got %+v err=%v", recF2, err)
	}

	// Different runner with same SingleFlightKey MUST NOT coalesce in v1!
	sfOtherRunner := makeBoundedLocalReq(clk, "pool-charge-1", "inc-01", "runner-c", "root-c", "sf-other", 1, 1000, 2048, 60*time.Second)
	sfOtherRunner.CacheEligible = true
	sfOtherRunner.SingleFlightKey = "build-pkg-x"
	recOther, err := svc.Submit(ctx, sfOtherRunner)
	if err != nil || recOther.State != contract.ExecHeld || recOther.Grant == nil {
		t.Fatalf("cross-runner sharing forbidden in v1; runner-c must get own grant, got %+v err=%v", recOther, err)
	}

	// Total charges must be 3 (reqA, sfSponsor, sfOtherRunner) — NEVER charging followers!
	charges, err = svc.ListCharges(ctx)
	if err != nil || len(charges) != 3 {
		t.Fatalf("expected 3 charges (zero for followers), got %d: %+v err=%v", len(charges), charges, err)
	}

	// Sponsor closes -> follower 2 settles with zero charge.
	scopeSp, err := sup.PrepareScope(ctx, *recSponsor.Grant)
	if err != nil {
		t.Fatalf("PrepareScope sponsor: %v", err)
	}
	evSp, err := sup.SealAndDrain(ctx, scopeSp, contract.TerminationSucceeded)
	if err != nil {
		t.Fatalf("SealAndDrain sponsor: %v", err)
	}
	if _, err := svc.CloseHold(ctx, contract.CloseHoldRequest{
		Caller:            contract.CallerSupervisor,
		Key:               sfSponsor.Key,
		OwnerEpoch:        recSponsor.Grant.OwnerEpoch,
		ReservationID:     recSponsor.Grant.ReservationID,
		FenceToken:        recSponsor.Grant.FenceToken,
		TerminationReason: contract.TerminationSucceeded,
		Disposition:       contract.ReasonOK,
		ScopeEvidence:     &evSp,
	}); err != nil {
		t.Fatalf("CloseHold sponsor: %v", err)
	}
	f2Rec, found, err := svc.GetExecution(ctx, sfFollower2.Key)
	if err != nil || !found || f2Rec.State != contract.ExecClosed || f2Rec.TerminalReceipt == nil ||
		f2Rec.TerminalReceipt.Disposition != contract.ReasonCoalescedFollower || f2Rec.TerminalReceipt.ReservationCost != 0 {
		t.Fatalf("expected follower 2 settled with zero cost, got %+v err=%v", f2Rec, err)
	}
}

func TestDirectFabricaTerminalReplayRejected(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	cfg := newTestConfig(t, clk, "pool-replay-1", "inc-01", 4000, 8192)
	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()

	// Pre-seed Fabrica with a terminal (released) reservation matching req's canonical key
	// to prove tryAdmitOneLocked NEVER interprets Fabrica's Replayed=true terminal
	// reservation as permission to grant or launch (Revision 5 §2:128).
	req := makeTaskReq(clk, "pool-replay-1", "inc-01", "runner-a", "root-a", "swarm-a", "inv-term-1", 1, 1000, 2048, 60*time.Second)
	canonKey, err := req.Key.CanonicalKey()
	if err != nil {
		t.Fatalf("CanonicalKey: %v", err)
	}

	svc.mu.Lock()
	staged, err := svc.stageSchedulerLocked()
	if err != nil {
		svc.mu.Unlock()
		t.Fatalf("stageSchedulerLocked: %v", err)
	}
	res, err := staged.Reserve(fabrica.ReserveRequest{
		RequestID:       canonKey,
		Owner:           req.Key.Authority.RootSwarmID,
		CPUMilli:        req.Vector.CPUMilli,
		MemoryMiB:       req.Vector.MemoryMiB,
		TTL:             60 * time.Second,
		AllowedMachines: []string{"pool-replay-1"},
	})
	if err != nil {
		svc.mu.Unlock()
		t.Fatalf("seed reserve: %v", err)
	}
	if _, err := staged.ReleaseFenced(res.ID, res.FenceToken); err != nil {
		svc.mu.Unlock()
		t.Fatalf("seed release: %v", err)
	}
	stateBytes, err := json.Marshal(staged.ExportState())
	if err != nil {
		svc.mu.Unlock()
		t.Fatalf("marshal seeded state: %v", err)
	}
	svc.sched = staged
	svc.meta.FabricaStateJSON = string(stateBytes)
	svc.mu.Unlock()

	rec, err := svc.Submit(ctx, req)
	if !errors.Is(err, ErrTerminalReplay) || !errors.Is(err, contract.ErrStaleAuthority) {
		t.Fatalf("expected ErrTerminalReplay/ErrStaleAuthority on Fabrica terminal replay, got rec=%+v err=%v", rec, err)
	}
	if rec.Grant != nil {
		t.Fatalf("terminal replay MUST NOT issue a grant: %+v", rec.Grant)
	}
}

func TestSingleFlightSponsorRevocationAndExpiredGPUDeviceOverlap(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	cfg := newTestConfig(t, clk, "pool-sf-gpu", "inc-01", 4000, 8192)
	cfg.OperatorCaps.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 2, MinVRAMMiB: 24576}}
	cfg.ParentLimits.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 2, MinVRAMMiB: 24576}}

	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()

	// 1. Sponsor revocation closes attached coalesced followers with ReasonSponsorRevoked.
	sp := makeBoundedLocalReq(clk, "pool-sf-gpu", "inc-01", "runner-b", "root-b", "sf-rev-1", 1, 1000, 2048, 30*time.Second)
	sp.CacheEligible = true
	sp.SingleFlightKey = "sf-revoke-key"
	sp.Vector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576}}
	subSp, err := svc.Submit(ctx, sp)
	if err != nil || subSp.State != contract.ExecHeld || subSp.Grant == nil {
		t.Fatalf("submit sponsor: %+v err=%v", subSp, err)
	}
	fol := makeBoundedLocalReq(clk, "pool-sf-gpu", "inc-01", "runner-b", "root-b", "sf-rev-2", 1, 1000, 2048, 30*time.Second)
	fol.CacheEligible = true
	fol.SingleFlightKey = "sf-revoke-key"
	fol.Vector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576}}
	subFol, err := svc.Submit(ctx, fol)
	if err != nil || subFol.Reason != contract.ReasonCoalescedFollower {
		t.Fatalf("submit follower: %+v err=%v", subFol, err)
	}
	if _, err := svc.Cancel(ctx, sp.Key.Authority, sp.Key, contract.ReasonSponsorRevoked); err != nil {
		t.Fatalf("cancel sponsor: %v", err)
	}
	folRec, found, err := svc.GetExecution(ctx, fol.Key)
	if err != nil || !found || folRec.State != contract.ExecClosed || folRec.TerminalReceipt == nil ||
		folRec.TerminalReceipt.Disposition != contract.ReasonSponsorRevoked {
		t.Fatalf("expected follower closed with sponsor_revoked, got %+v err=%v", folRec, err)
	}

	// 2. Sponsor is now draining with concrete assignment nvidia-l4[0] (and no
	// fabricated VisibleDevices since no AcceleratorDeviceMap is configured).
	// Advance clock past Fabrica TTL so Fabrica expires it and frees local
	// device 0 logically, while supervisor still has not called CloseHold.
	// Partial occupancy: L4[1] is clean and idle, so gpuReq MUST admit onto
	// nvidia-l4[1] without colliding with draining nvidia-l4[0].
	// Full occupancy: a 2nd 1-GPU nvidia-l4 request now has zero clean devices
	// and MUST wait with ReasonWaitingCleanup until CloseHold seals & empties L4[0].
	if len(subSp.Grant.VisibleDevices) != 0 {
		t.Fatalf("expected nil VisibleDevices without AcceleratorDeviceMap, got %v", subSp.Grant.VisibleDevices)
	}
	spRec, found, err := svc.GetExecution(ctx, sp.Key)
	if err != nil || !found || len(spRec.AcceleratorAssignments) != 1 || spRec.AcceleratorAssignments[0].Model != "nvidia-l4" || len(spRec.AcceleratorAssignments[0].DeviceIDs) != 1 || spRec.AcceleratorAssignments[0].DeviceIDs[0] != 0 {
		t.Fatalf("expected concrete nvidia-l4[0] assignment on sponsor, got %+v err=%v", spRec.AcceleratorAssignments, err)
	}
	clk.Advance(45 * time.Second)
	gpuReq := makeTaskReq(clk, "pool-sf-gpu", "inc-01", "runner-a", "root-a", "swarm-a", "inv-gpu-2", 1, 1000, 2048, 60*time.Second)
	gpuReq.Vector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576}}
	subGPU, err := svc.Submit(ctx, gpuReq)
	if err != nil {
		t.Fatalf("submit gpuReq: %v", err)
	}
	if subGPU.State != contract.ExecHeld || subGPU.Grant == nil {
		t.Fatalf("expected partial-occupancy gpuReq admitted onto clean nvidia-l4[1], got %+v", subGPU)
	}
	gpuRec1, _, _ := svc.GetExecution(ctx, gpuReq.Key)
	if !concreteAssignmentsEqual(gpuRec1.AcceleratorAssignments, []AcceleratorAssignment{
		{PoolID: "pool-sf-gpu", Model: "nvidia-l4", VRAMMiB: 24576, DeviceIDs: []int64{1}},
	}) {
		t.Fatalf("expected non-overlapping nvidia-l4[1] assignment, got %+v", gpuRec1.AcceleratorAssignments)
	}

	gpuReq2 := makeTaskReq(clk, "pool-sf-gpu", "inc-01", "runner-a", "root-a", "swarm-a", "inv-gpu-3", 1, 1000, 2048, 60*time.Second)
	gpuReq2.Vector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576}}
	subGPU2, err := svc.Submit(ctx, gpuReq2)
	if err != nil {
		t.Fatalf("submit gpuReq2: %v", err)
	}
	if subGPU2.Grant != nil || subGPU2.State != contract.ExecQueued || subGPU2.Reason != contract.ReasonWaitingCleanup {
		t.Fatalf("expected queued waiting_cleanup when L4[0] drains and L4[1] is held, got %+v", subGPU2)
	}

	closeHoldClean(t, ctx, svc, clk, *subSp.Grant)
	gpuRec2, found, err := svc.GetExecution(ctx, gpuReq2.Key)
	if err != nil || !found || gpuRec2.State != contract.ExecHeld || gpuRec2.Grant == nil ||
		!concreteAssignmentsEqual(gpuRec2.AcceleratorAssignments, []AcceleratorAssignment{
			{PoolID: "pool-sf-gpu", Model: "nvidia-l4", VRAMMiB: 24576, DeviceIDs: []int64{0}},
		}) {
		t.Fatalf("expected gpuReq2 admitted onto nvidia-l4[0] after CloseHold, found=%v rec=%+v err=%v", found, gpuRec2, err)
	}
}

type recordingArbitrator struct {
	called atomic.Int32
}

func (a *recordingArbitrator) PlanWorkforce(contract.DecisionSnapshot, contract.ContentionPolicy) (contract.WorkforcePlan, error) {
	return contract.WorkforcePlan{}, nil
}

func (a *recordingArbitrator) RankEligibleRequests(_ contract.PoolCapacitySnapshot, candidates []contract.AdmissionCandidate, policy contract.ContentionPolicy, nowBoot time.Duration) []contract.AdmissionCandidate {
	a.called.Add(1)
	return rankEligibleCandidates(candidates, policy, nowBoot)
}

func TestContentionRankingWaitAgingAndArbitratorHook(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	autoOff := false
	arb := &recordingArbitrator{}
	cfg := newTestConfig(t, clk, "pool-rank-1", "inc-01", 1000, 2048)
	cfg.AutoAdmit = &autoOff
	cfg.Arbitrator = arb

	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()

	// Enqueue low-priority job first, then age it 95s (>3 intervals -> promoted Low->Normal->High->Critical!).
	lowReq := makeTaskReq(clk, "pool-rank-1", "inc-01", "runner-a", "root-a", "swarm-a", "inv-aged", 1, 1000, 2048, 600*time.Second)
	lowReq.PriorityBand = contract.PriorityLow
	if _, err := svc.Submit(ctx, lowReq); err != nil {
		t.Fatalf("submit lowReq: %v", err)
	}

	clk.Advance(95 * time.Second)

	// Enqueue a fresh high-priority job (wait=0 -> band High, whereas lowReq aged to Critical!).
	highReq := makeTaskReq(clk, "pool-rank-1", "inc-01", "runner-b", "root-b", "swarm-b", "inv-fresh-high", 1, 1000, 2048, 600*time.Second)
	highReq.PriorityBand = contract.PriorityHigh
	if _, err := svc.Submit(ctx, highReq); err != nil {
		t.Fatalf("submit highReq: %v", err)
	}

	grants, err := svc.AdmitNext(ctx)
	if err != nil || len(grants) != 1 {
		t.Fatalf("AdmitNext expected 1 grant, got %d err=%v", len(grants), err)
	}
	if arb.called.Load() == 0 {
		t.Fatalf("expected pluggable WorkforceArbitrator hook to be invoked")
	}
	if grants[0].Key.InvocationID != "inv-aged" {
		t.Fatalf("expected wait-aged request inv-aged (promoted to Critical) to beat fresh High request, got %q", grants[0].Key.InvocationID)
	}
}
