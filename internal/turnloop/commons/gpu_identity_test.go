package commons

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	_ "modernc.org/sqlite"
)

func heteroGPUConfig(t *testing.T, clk contract.Clock, poolID, inc string, a100Count, l4Count int64, deviceMap map[string][]int64) Config {
	t.Helper()
	cfg := newTestConfig(t, clk, poolID, inc, 16000, 32768)
	accels := []contract.AcceleratorReq{
		{Model: "nvidia-a100", Count: a100Count, MinVRAMMiB: 81920},
		{Model: "nvidia-l4", Count: l4Count, MinVRAMMiB: 24576},
	}
	cfg.OperatorCaps.Accelerators = accels
	cfg.ParentLimits.Accelerators = accels
	cfg.AcceleratorDeviceMap = deviceMap
	return cfg
}

func makeGPUReq(clk contract.Clock, poolID, inc, runner, root, swarm, inv string, attempt uint64, ttl time.Duration, accels ...contract.AcceleratorReq) contract.ExecutionRequest {
	req := makeTaskReq(clk, poolID, inc, runner, root, swarm, inv, attempt, 2000, 4096, ttl)
	req.Vector.Accelerators = accels
	return req
}

func closeHoldClean(t *testing.T, ctx context.Context, svc *Service, clk contract.Clock, grant contract.ComputeGrant) contract.TerminalReceipt {
	t.Helper()
	rcpt, err := svc.CloseHold(ctx, contract.CloseHoldRequest{
		Caller:            contract.CallerSupervisor,
		Key:               grant.Key,
		OwnerEpoch:        grant.OwnerEpoch,
		ReservationID:     grant.ReservationID,
		FenceToken:        grant.FenceToken,
		TerminationReason: contract.TerminationSucceeded,
		Disposition:       contract.ReasonOK,
		Usage:             contract.ObservedResourceUsage{Known: true, PeakCPUMilli: 1000, PeakMemoryMiB: 2048},
		ScopeEvidence: &contract.ScopeEmptyEvidence{
			ScopeName:          grant.ScopeName,
			BootID:             clk.BootID(),
			LaunchGateSealed:   true,
			ScopeEmpty:         true,
			RemainingProcs:     0,
			VerifiedAtUTC:      clk.NowUTC(),
			VerifiedAtBoot:     clk.BootElapsed(),
			VerificationMethod: "test_double",
		},
	})
	if err != nil {
		t.Fatalf("CloseHold(%s): %v", grant.ReservationID, err)
	}
	return rcpt
}

func authorizeAndRun(t *testing.T, ctx context.Context, svc *Service, clk contract.Clock, grant contract.ComputeGrant) contract.StartAuthorization {
	t.Helper()
	auth, err := svc.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
		Caller:        contract.CallerSupervisor,
		Key:           grant.Key,
		OwnerEpoch:    grant.OwnerEpoch,
		ReservationID: grant.ReservationID,
		FenceToken:    grant.FenceToken,
		ScopeName:     grant.ScopeName,
		BootID:        clk.BootID(),
	})
	if err != nil || !auth.Authorized {
		t.Fatalf("AuthorizeStart(%s): auth=%+v err=%v", grant.ReservationID, auth, err)
	}
	if err := svc.ReportScopeState(ctx, contract.ScopeStateUpdate{
		Caller:        contract.CallerSupervisor,
		Key:           grant.Key,
		OwnerEpoch:    grant.OwnerEpoch,
		ReservationID: grant.ReservationID,
		FenceToken:    grant.FenceToken,
		ScopeName:     grant.ScopeName,
		State:         contract.ExecRunning,
		Reason:        contract.ReasonOK,
		ObservedAtUTC: clk.NowUTC(),
	}); err != nil {
		t.Fatalf("ReportScopeState(running, %s): %v", grant.ReservationID, err)
	}
	return auth
}

func TestHeterogeneousGPU_A100ThenL4_AndReverseOrder(t *testing.T) {
	ctx := context.Background()

	t.Run("A100_0_then_L4_0_no_false_waiting_cleanup", func(t *testing.T) {
		clk := testClock()
		svc, err := Open(ctx, heteroGPUConfig(t, clk, "pool-het-1", "inc-01", 1, 2, nil))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer svc.Close()

		reqA100 := makeGPUReq(clk, "pool-het-1", "inc-01", "runner-a", "root-a", "swarm-a", "inv-a100", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
		subA100, err := svc.Submit(ctx, reqA100)
		if err != nil || subA100.State != contract.ExecHeld || subA100.Grant == nil {
			t.Fatalf("Submit A100 failed: %+v err=%v", subA100, err)
		}
		if len(subA100.Grant.VisibleDevices) != 0 {
			t.Fatalf("unmapped test_double must not fabricate VisibleDevices, got %v", subA100.Grant.VisibleDevices)
		}
		recA100, found, err := svc.GetExecution(ctx, reqA100.Key)
		if err != nil || !found || !concreteAssignmentsEqual(recA100.AcceleratorAssignments, []AcceleratorAssignment{
			{PoolID: "pool-het-1", Model: "nvidia-a100", VRAMMiB: 81920, DeviceIDs: []int64{0}},
		}) {
			t.Fatalf("unexpected A100 concrete assignments: %+v err=%v", recA100.AcceleratorAssignments, err)
		}

		// Previously (#317) L4[0] falsely collided with A100[0] via naked VisibleDevices=[0].
		reqL4a := makeGPUReq(clk, "pool-het-1", "inc-01", "runner-b", "root-b", "swarm-b", "inv-l4-1", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		subL4a, err := svc.Submit(ctx, reqL4a)
		if err != nil || subL4a.State != contract.ExecHeld || subL4a.Grant == nil {
			t.Fatalf("L4[0] alongside A100[0] must admit immediately, got %+v err=%v", subL4a, err)
		}
		if len(subL4a.Grant.VisibleDevices) != 0 {
			t.Fatalf("unmapped L4[0] must not fabricate VisibleDevices, got %v", subL4a.Grant.VisibleDevices)
		}
		recL4a, _, _ := svc.GetExecution(ctx, reqL4a.Key)
		if !concreteAssignmentsEqual(recL4a.AcceleratorAssignments, []AcceleratorAssignment{
			{PoolID: "pool-het-1", Model: "nvidia-l4", VRAMMiB: 24576, DeviceIDs: []int64{0}},
		}) {
			t.Fatalf("unexpected L4[0] concrete assignments: %+v", recL4a.AcceleratorAssignments)
		}

		// Second L4 gets model-local L4[1].
		reqL4b := makeGPUReq(clk, "pool-het-1", "inc-01", "runner-b", "root-b", "swarm-b", "inv-l4-2", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		subL4b, err := svc.Submit(ctx, reqL4b)
		if err != nil || subL4b.State != contract.ExecHeld || subL4b.Grant == nil {
			t.Fatalf("L4[1] must admit immediately, got %+v err=%v", subL4b, err)
		}
		recL4b, _, _ := svc.GetExecution(ctx, reqL4b.Key)
		if !concreteAssignmentsEqual(recL4b.AcceleratorAssignments, []AcceleratorAssignment{
			{PoolID: "pool-het-1", Model: "nvidia-l4", VRAMMiB: 24576, DeviceIDs: []int64{1}},
		}) {
			t.Fatalf("unexpected L4[1] concrete assignments: %+v", recL4b.AcceleratorAssignments)
		}

		// Third L4 queues on genuine accelerator exhaustion (not WaitingCleanup).
		reqL4c := makeGPUReq(clk, "pool-het-1", "inc-01", "runner-b", "root-b", "swarm-b", "inv-l4-3", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		subL4c, err := svc.Submit(ctx, reqL4c)
		if err != nil || subL4c.State != contract.ExecQueued || subL4c.Reason != contract.ReasonWaitingAccelerator {
			t.Fatalf("3rd L4 expected queued/waiting_accelerator, got %+v err=%v", subL4c, err)
		}

		// Start authorizations succeed cleanly for disjoint model-local device 0 holds.
		authorizeAndRun(t, ctx, svc, clk, *subA100.Grant)
		authorizeAndRun(t, ctx, svc, clk, *subL4a.Grant)
	})

	t.Run("reverse_order_L4_0_then_A100_0", func(t *testing.T) {
		clk := testClock()
		svc, err := Open(ctx, heteroGPUConfig(t, clk, "pool-het-rev", "inc-01", 1, 2, nil))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer svc.Close()

		reqL4 := makeGPUReq(clk, "pool-het-rev", "inc-01", "runner-a", "root-a", "swarm-a", "inv-l4", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		subL4, err := svc.Submit(ctx, reqL4)
		if err != nil || subL4.State != contract.ExecHeld || subL4.Grant == nil {
			t.Fatalf("Submit L4 failed: %+v err=%v", subL4, err)
		}

		reqA100 := makeGPUReq(clk, "pool-het-rev", "inc-01", "runner-b", "root-b", "swarm-b", "inv-a100", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
		subA100, err := svc.Submit(ctx, reqA100)
		if err != nil || subA100.State != contract.ExecHeld || subA100.Grant == nil {
			t.Fatalf("A100[0] after L4[0] must admit immediately, got %+v err=%v", subA100, err)
		}

		recL4, _, _ := svc.GetExecution(ctx, reqL4.Key)
		recA100, _, _ := svc.GetExecution(ctx, reqA100.Key)
		if !concreteAssignmentsEqual(recL4.AcceleratorAssignments, []AcceleratorAssignment{
			{PoolID: "pool-het-rev", Model: "nvidia-l4", VRAMMiB: 24576, DeviceIDs: []int64{0}},
		}) || !concreteAssignmentsEqual(recA100.AcceleratorAssignments, []AcceleratorAssignment{
			{PoolID: "pool-het-rev", Model: "nvidia-a100", VRAMMiB: 81920, DeviceIDs: []int64{0}},
		}) {
			t.Fatalf("unexpected reverse-order concrete assignments: L4=%+v A100=%+v", recL4.AcceleratorAssignments, recA100.AcceleratorAssignments)
		}
	})
}

func TestHeterogeneousGPU_WildcardDemandResolutionAndExpiredCollision(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	svc, err := Open(ctx, heteroGPUConfig(t, clk, "pool-het-wc", "inc-01", 1, 2, nil))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()

	// 1. Wildcard high-VRAM (>=40GiB) resolves via pinned Fabrica to concrete nvidia-a100[0].
	reqWCHigh := makeGPUReq(clk, "pool-het-wc", "inc-01", "runner-a", "root-a", "swarm-a", "inv-wc-a100", 1, 30*time.Second,
		contract.AcceleratorReq{Model: "", Count: 1, MinVRAMMiB: 40960})
	subHigh, err := svc.Submit(ctx, reqWCHigh)
	if err != nil || subHigh.State != contract.ExecHeld || subHigh.Grant == nil {
		t.Fatalf("wildcard high-VRAM failed: %+v err=%v", subHigh, err)
	}
	recHigh, _, _ := svc.GetExecution(ctx, reqWCHigh.Key)
	if !concreteAssignmentsEqual(recHigh.AcceleratorAssignments, []AcceleratorAssignment{
		{PoolID: "pool-het-wc", Model: "nvidia-a100", VRAMMiB: 81920, DeviceIDs: []int64{0}},
	}) {
		t.Fatalf("wildcard high-VRAM must record concrete nvidia-a100[0], got %+v", recHigh.AcceleratorAssignments)
	}

	// 2. Wildcard low-VRAM (>=16GiB) resolves tightest-VRAM-first to concrete nvidia-l4[0] concurrently!
	reqWCLow := makeGPUReq(clk, "pool-het-wc", "inc-01", "runner-b", "root-b", "swarm-b", "inv-wc-l4", 1, 30*time.Second,
		contract.AcceleratorReq{Model: "", Count: 1, MinVRAMMiB: 16384})
	subLow, err := svc.Submit(ctx, reqWCLow)
	if err != nil || subLow.State != contract.ExecHeld || subLow.Grant == nil {
		t.Fatalf("wildcard low-VRAM must admit L4[0] alongside A100[0], got %+v err=%v", subLow, err)
	}
	recLow, _, _ := svc.GetExecution(ctx, reqWCLow.Key)
	if !concreteAssignmentsEqual(recLow.AcceleratorAssignments, []AcceleratorAssignment{
		{PoolID: "pool-het-wc", Model: "nvidia-l4", VRAMMiB: 24576, DeviceIDs: []int64{0}},
	}) {
		t.Fatalf("wildcard low-VRAM must record concrete nvidia-l4[0], got %+v", recLow.AcceleratorAssignments)
	}

	// 3. Close A100 cleanly, cancel wildcard-originated L4[0] into ExecDraining,
	// and advance clock past Fabrica TTL so L4[0] expires in Fabrica while still draining.
	closeHoldClean(t, ctx, svc, clk, *subHigh.Grant)
	if _, err := svc.Cancel(ctx, reqWCLow.Key.Authority, reqWCLow.Key, contract.ReasonSponsorRevoked); err != nil {
		t.Fatalf("Cancel L4[0]: %v", err)
	}
	clk.Advance(45 * time.Second)

	// 4. L4[0] is expired-draining while L4[1] and A100[0] are clean and free.
	// Exact L4 MUST admit onto clean L4[1], and subsequent wildcard low-VRAM
	// MUST fall back onto clean A100[0] rather than colliding on L4[0]!
	reqExactL4 := makeGPUReq(clk, "pool-het-wc", "inc-01", "runner-a", "root-a", "swarm-a", "inv-exact-l4", 1, 60*time.Second,
		contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
	subExactL4, err := svc.Submit(ctx, reqExactL4)
	if err != nil || subExactL4.State != contract.ExecHeld || subExactL4.Grant == nil {
		t.Fatalf("exact L4 must admit onto clean L4[1] while L4[0] drains, got %+v err=%v", subExactL4, err)
	}
	recExactL4Held, _, _ := svc.GetExecution(ctx, reqExactL4.Key)
	if !concreteAssignmentsEqual(recExactL4Held.AcceleratorAssignments, []AcceleratorAssignment{
		{PoolID: "pool-het-wc", Model: "nvidia-l4", VRAMMiB: 24576, DeviceIDs: []int64{1}},
	}) {
		t.Fatalf("exact L4 expected concrete L4[1], got %+v", recExactL4Held.AcceleratorAssignments)
	}

	reqWC2 := makeGPUReq(clk, "pool-het-wc", "inc-01", "runner-b", "root-b", "swarm-b", "inv-wc-l4-2", 1, 60*time.Second,
		contract.AcceleratorReq{Model: "", Count: 1, MinVRAMMiB: 16384})
	subWC2, err := svc.Submit(ctx, reqWC2)
	if err != nil || subWC2.State != contract.ExecHeld || subWC2.Grant == nil {
		t.Fatalf("wildcard low-VRAM must fall back onto clean A100[0] when L4[0] drains and L4[1] is held, got %+v err=%v", subWC2, err)
	}
	recWC2Held, _, _ := svc.GetExecution(ctx, reqWC2.Key)
	if !concreteAssignmentsEqual(recWC2Held.AcceleratorAssignments, []AcceleratorAssignment{
		{PoolID: "pool-het-wc", Model: "nvidia-a100", VRAMMiB: 81920, DeviceIDs: []int64{0}},
	}) {
		t.Fatalf("wildcard fallback expected concrete A100[0], got %+v", recWC2Held.AcceleratorAssignments)
	}

	// Verify real expired status of draining L4[0] in Fabrica was NOT altered.
	svc.mu.Lock()
	var lowStatus fabrica.ReservationStatus
	for _, r := range svc.sched.ExportState().Reservations {
		if r.ID == subLow.Grant.ReservationID {
			lowStatus = r.Status
			break
		}
	}
	svc.mu.Unlock()
	if lowStatus != fabrica.StatusExpired {
		t.Fatalf("draining L4[0] Fabrica reservation status must remain expired, got %q", lowStatus)
	}

	// 5. Full occupancy (L4[0] expired-draining, L4[1] held, A100[0] held):
	// both exact L4 and wildcard low-VRAM now have zero clean eligible devices
	// and MUST queue with ReasonWaitingCleanup until L4[0] is sealed & empty.
	reqWaitL4 := makeGPUReq(clk, "pool-het-wc", "inc-01", "runner-a", "root-a", "swarm-a", "inv-wait-l4", 1, 60*time.Second,
		contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
	subWaitL4, err := svc.Submit(ctx, reqWaitL4)
	if err != nil || subWaitL4.Grant != nil || subWaitL4.State != contract.ExecQueued || subWaitL4.Reason != contract.ReasonWaitingCleanup {
		t.Fatalf("exact L4 with zero clean L4 devices must wait on ReasonWaitingCleanup, got %+v err=%v", subWaitL4, err)
	}

	reqWaitWC := makeGPUReq(clk, "pool-het-wc", "inc-01", "runner-b", "root-b", "swarm-b", "inv-wait-wc", 1, 60*time.Second,
		contract.AcceleratorReq{Model: "", Count: 1, MinVRAMMiB: 16384})
	subWaitWC, err := svc.Submit(ctx, reqWaitWC)
	if err != nil || subWaitWC.Grant != nil || subWaitWC.State != contract.ExecQueued || subWaitWC.Reason != contract.ReasonWaitingCleanup {
		t.Fatalf("wildcard with zero clean eligible devices must wait on ReasonWaitingCleanup, got %+v err=%v", subWaitWC, err)
	}

	// 6. Seal & prove empty on L4[0] via CloseHold -> reqWaitL4 admits onto L4[0]!
	// Then close A100[0] cleanly -> reqWaitWC admits onto A100[0]!
	closeHoldClean(t, ctx, svc, clk, *subLow.Grant)
	recWaitL4, found, err := svc.GetExecution(ctx, reqWaitL4.Key)
	if err != nil || !found || recWaitL4.State != contract.ExecHeld || recWaitL4.Grant == nil ||
		!concreteAssignmentsEqual(recWaitL4.AcceleratorAssignments, []AcceleratorAssignment{
			{PoolID: "pool-het-wc", Model: "nvidia-l4", VRAMMiB: 24576, DeviceIDs: []int64{0}},
		}) {
		t.Fatalf("expected queued exact L4 admitted on L4[0] after CloseHold, found=%v rec=%+v err=%v", found, recWaitL4, err)
	}
	closeHoldClean(t, ctx, svc, clk, *subWC2.Grant)
	recWaitWC, found, err := svc.GetExecution(ctx, reqWaitWC.Key)
	if err != nil || !found || recWaitWC.State != contract.ExecHeld || recWaitWC.Grant == nil ||
		!concreteAssignmentsEqual(recWaitWC.AcceleratorAssignments, []AcceleratorAssignment{
			{PoolID: "pool-het-wc", Model: "nvidia-a100", VRAMMiB: 81920, DeviceIDs: []int64{0}},
		}) {
		t.Fatalf("expected queued wildcard admitted on A100[0] after CloseHold, found=%v rec=%+v err=%v", found, recWaitWC, err)
	}
}

func TestHeterogeneousGPU_MixedGrant_UnmappedAndMapped(t *testing.T) {
	ctx := context.Background()

	t.Run("unmapped_mixed_grant_no_duplicate_visible_devices", func(t *testing.T) {
		clk := testClock()
		svc, err := Open(ctx, heteroGPUConfig(t, clk, "pool-het-mix", "inc-01", 1, 2, nil))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer svc.Close()

		reqMixed := makeGPUReq(clk, "pool-het-mix", "inc-01", "runner-a", "root-a", "swarm-a", "inv-mixed", 1, 30*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920},
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576},
		)
		subMix, err := svc.Submit(ctx, reqMixed)
		if err != nil || subMix.State != contract.ExecHeld || subMix.Grant == nil {
			t.Fatalf("Submit mixed grant failed: %+v err=%v", subMix, err)
		}
		// Must NEVER fabricate duplicate [0, 0]!
		if len(subMix.Grant.VisibleDevices) != 0 {
			t.Fatalf("unmapped mixed grant must have nil VisibleDevices (never [0,0]), got %v", subMix.Grant.VisibleDevices)
		}
		recMix, _, _ := svc.GetExecution(ctx, reqMixed.Key)
		wantAssign := []AcceleratorAssignment{
			{PoolID: "pool-het-mix", Model: "nvidia-a100", VRAMMiB: 81920, DeviceIDs: []int64{0}},
			{PoolID: "pool-het-mix", Model: "nvidia-l4", VRAMMiB: 24576, DeviceIDs: []int64{0}},
		}
		if !concreteAssignmentsEqual(recMix.AcceleratorAssignments, wantAssign) {
			t.Fatalf("unexpected mixed concrete assignments: got=%+v want=%+v", recMix.AcceleratorAssignments, wantAssign)
		}

		// Second L4[1] admits concurrently alongside mixed grant!
		reqL4b := makeGPUReq(clk, "pool-het-mix", "inc-01", "runner-b", "root-b", "swarm-b", "inv-l4-second", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		subL4b, err := svc.Submit(ctx, reqL4b)
		if err != nil || subL4b.State != contract.ExecHeld || subL4b.Grant == nil {
			t.Fatalf("L4[1] alongside mixed grant must admit, got %+v err=%v", subL4b, err)
		}
		recL4b, _, _ := svc.GetExecution(ctx, reqL4b.Key)
		if !concreteAssignmentsEqual(recL4b.AcceleratorAssignments, []AcceleratorAssignment{
			{PoolID: "pool-het-mix", Model: "nvidia-l4", VRAMMiB: 24576, DeviceIDs: []int64{1}},
		}) {
			t.Fatalf("expected L4[1] assignment, got %+v", recL4b.AcceleratorAssignments)
		}

		// Close L4[1], move mixed grant to draining, expire in Fabrica:
		// A100[0] has no clean device -> ReasonWaitingCleanup, while L4[1] is clean
		// so the first L4 request admits onto L4[1] and only the second waits!
		closeHoldClean(t, ctx, svc, clk, *subL4b.Grant)
		if _, err := svc.Cancel(ctx, reqMixed.Key.Authority, reqMixed.Key, contract.ReasonSponsorRevoked); err != nil {
			t.Fatalf("Cancel mixed: %v", err)
		}
		clk.Advance(45 * time.Second)

		reqWaitA100 := makeGPUReq(clk, "pool-het-mix", "inc-01", "runner-b", "root-b", "swarm-b", "inv-wait-a100", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
		subWA, err := svc.Submit(ctx, reqWaitA100)
		if err != nil || subWA.Grant != nil || subWA.Reason != contract.ReasonWaitingCleanup {
			t.Fatalf("A100 must wait on expired-draining mixed grant (only 1 A100), got %+v err=%v", subWA, err)
		}
		reqCleanL4 := makeGPUReq(clk, "pool-het-mix", "inc-01", "runner-b", "root-b", "swarm-b", "inv-clean-l4", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		subCL, err := svc.Submit(ctx, reqCleanL4)
		if err != nil || subCL.State != contract.ExecHeld || subCL.Grant == nil {
			t.Fatalf("clean L4[1] must admit despite expired-draining mixed L4[0], got %+v err=%v", subCL, err)
		}
		recCL, _, _ := svc.GetExecution(ctx, reqCleanL4.Key)
		if !concreteAssignmentsEqual(recCL.AcceleratorAssignments, []AcceleratorAssignment{
			{PoolID: "pool-het-mix", Model: "nvidia-l4", VRAMMiB: 24576, DeviceIDs: []int64{1}},
		}) {
			t.Fatalf("expected clean L4[1] assignment, got %+v", recCL.AcceleratorAssignments)
		}
		reqWaitL4 := makeGPUReq(clk, "pool-het-mix", "inc-01", "runner-b", "root-b", "swarm-b", "inv-wait-l4", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		subWL, err := svc.Submit(ctx, reqWaitL4)
		if err != nil || subWL.Grant != nil || subWL.Reason != contract.ReasonWaitingCleanup {
			t.Fatalf("2nd L4 with L4[0] draining and L4[1] held must wait on ReasonWaitingCleanup, got %+v err=%v", subWL, err)
		}

		// CloseHold releases both concrete models -> both waiters admit onto A100[0] and L4[0]!
		closeHoldClean(t, ctx, svc, clk, *subMix.Grant)
		recWA, _, _ := svc.GetExecution(ctx, reqWaitA100.Key)
		recWL, _, _ := svc.GetExecution(ctx, reqWaitL4.Key)
		if recWA.State != contract.ExecHeld || recWL.State != contract.ExecHeld {
			t.Fatalf("expected both waiters admitted after mixed CloseHold, A100=%s L4=%s", recWA.State, recWL.State)
		}
	})

	t.Run("mapped_mixed_grant_resolves_unique_physical_ordinals", func(t *testing.T) {
		clk := testClock()
		devMap := map[string][]int64{
			"nvidia-a100": {3},
			"nvidia-l4":   {0, 2},
		}
		svc, err := Open(ctx, heteroGPUConfig(t, clk, "pool-het-map", "inc-01", 1, 2, devMap))
		if err != nil {
			t.Fatalf("Open mapped: %v", err)
		}
		defer svc.Close()

		if !deviceMapsEqual(svc.AcceleratorDeviceMap(), devMap) {
			t.Fatalf("AcceleratorDeviceMap mismatch: got=%v want=%v", svc.AcceleratorDeviceMap(), devMap)
		}

		reqMixed := makeGPUReq(clk, "pool-het-map", "inc-01", "runner-a", "root-a", "swarm-a", "inv-mix-map", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920},
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576},
		)
		subMix, err := svc.Submit(ctx, reqMixed)
		if err != nil || subMix.State != contract.ExecHeld || subMix.Grant == nil {
			t.Fatalf("Submit mapped mixed grant: %+v err=%v", subMix, err)
		}
		// A100[0]->phys 3, L4[0]->phys 0 -> sorted globally unique [0, 3].
		if !slices.Equal(subMix.Grant.VisibleDevices, []int64{0, 3}) {
			t.Fatalf("expected mapped mixed VisibleDevices=[0,3], got %v", subMix.Grant.VisibleDevices)
		}

		reqL4b := makeGPUReq(clk, "pool-het-map", "inc-01", "runner-b", "root-b", "swarm-b", "inv-l4-map-2", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		subL4b, err := svc.Submit(ctx, reqL4b)
		if err != nil || subL4b.State != contract.ExecHeld || subL4b.Grant == nil {
			t.Fatalf("Submit L4[1]: %+v err=%v", subL4b, err)
		}
		// L4[1]->phys 2, disjoint from [0, 3].
		if !slices.Equal(subL4b.Grant.VisibleDevices, []int64{2}) {
			t.Fatalf("expected mapped L4[1] VisibleDevices=[2], got %v", subL4b.Grant.VisibleDevices)
		}

		authorizeAndRun(t, ctx, svc, clk, *subMix.Grant)
		authorizeAndRun(t, ctx, svc, clk, *subL4b.Grant)
	})
}

func TestHeterogeneousGPU_ExpiredDrainingSameModelUntilSealedEmpty(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	devMap := map[string][]int64{
		"nvidia-a100": {0, 1},
		"nvidia-l4":   {2, 3},
	}
	svc, err := Open(ctx, heteroGPUConfig(t, clk, "pool-het-drain", "inc-01", 2, 2, devMap))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()

	// Hold and start A100[0] with 30s TTL.
	reqA1 := makeGPUReq(clk, "pool-het-drain", "inc-01", "runner-a", "root-a", "swarm-a", "inv-a1", 1, 30*time.Second,
		contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
	subA1, err := svc.Submit(ctx, reqA1)
	if err != nil || subA1.Grant == nil || !slices.Equal(subA1.Grant.VisibleDevices, []int64{0}) {
		t.Fatalf("Submit A100[0]: %+v err=%v", subA1, err)
	}
	authorizeAndRun(t, ctx, svc, clk, *subA1.Grant)

	// Transition A100[0] into draining and advance past TTL so Fabrica expires it.
	if err := svc.ReportScopeState(ctx, contract.ScopeStateUpdate{
		Caller:        contract.CallerSupervisor,
		Key:           reqA1.Key,
		OwnerEpoch:    subA1.Grant.OwnerEpoch,
		ReservationID: subA1.Grant.ReservationID,
		FenceToken:    subA1.Grant.FenceToken,
		ScopeName:     subA1.Grant.ScopeName,
		State:         contract.ExecDraining,
		Reason:        contract.ReasonOK,
		ObservedAtUTC: clk.NowUTC(),
	}); err != nil {
		t.Fatalf("ReportScopeState(draining): %v", err)
	}
	clk.Advance(45 * time.Second)

	// Partial occupancy: A100[0] is expired-draining while A100[1] is clean and
	// idle -> reqA2 MUST admit immediately onto A100[1] (VisibleDevices=[1])!
	reqA2 := makeGPUReq(clk, "pool-het-drain", "inc-01", "runner-b", "root-b", "swarm-b", "inv-a2", 1, 60*time.Second,
		contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
	subA2, err := svc.Submit(ctx, reqA2)
	if err != nil || subA2.State != contract.ExecHeld || subA2.Grant == nil || !slices.Equal(subA2.Grant.VisibleDevices, []int64{1}) {
		t.Fatalf("partial-draining A100[0] must admit A100[1] with VisibleDevices=[1], got %+v err=%v", subA2, err)
	}
	recA2Held, _, _ := svc.GetExecution(ctx, reqA2.Key)
	if !concreteAssignmentsEqual(recA2Held.AcceleratorAssignments, []AcceleratorAssignment{
		{PoolID: "pool-het-drain", Model: "nvidia-a100", VRAMMiB: 81920, DeviceIDs: []int64{1}},
	}) {
		t.Fatalf("expected A100[1] concrete assignment for reqA2, got %+v", recA2Held.AcceleratorAssignments)
	}

	// Full same-model occupancy: A100[0] is expired-draining and A100[1] is held ->
	// reqA3 has zero clean A100s and MUST wait with ReasonWaitingCleanup!
	reqA3 := makeGPUReq(clk, "pool-het-drain", "inc-01", "runner-b", "root-b", "swarm-b", "inv-a3", 1, 60*time.Second,
		contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
	subA3, err := svc.Submit(ctx, reqA3)
	if err != nil || subA3.Grant != nil || subA3.State != contract.ExecQueued || subA3.Reason != contract.ReasonWaitingCleanup {
		t.Fatalf("same-model A100 with zero clean devices must wait on expired draining A100[0], got %+v err=%v", subA3, err)
	}

	// Disjoint L4 request admits immediately with physical ordinal [2].
	reqL1 := makeGPUReq(clk, "pool-het-drain", "inc-01", "runner-b", "root-b", "swarm-b", "inv-l1", 1, 60*time.Second,
		contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
	subL1, err := svc.Submit(ctx, reqL1)
	if err != nil || subL1.Grant == nil || !slices.Equal(subL1.Grant.VisibleDevices, []int64{2}) {
		t.Fatalf("disjoint L4[0] must admit with VisibleDevices=[2], got %+v err=%v", subL1, err)
	}

	// Unproven CloseHold (ScopeEmpty=false, RemainingProcs=1) quarantines A100[0]
	// and MUST NOT release capacity or admit reqA3.
	qRcpt, err := svc.CloseHold(ctx, contract.CloseHoldRequest{
		Caller:            contract.CallerSupervisor,
		Key:               subA1.Grant.Key,
		OwnerEpoch:        subA1.Grant.OwnerEpoch,
		ReservationID:     subA1.Grant.ReservationID,
		FenceToken:        subA1.Grant.FenceToken,
		TerminationReason: contract.TerminationFailed,
		Disposition:       contract.ReasonScopeNotEmpty,
		Usage:             contract.ObservedResourceUsage{Known: false},
		ScopeEvidence: &contract.ScopeEmptyEvidence{
			ScopeName:          subA1.Grant.ScopeName,
			BootID:             clk.BootID(),
			LaunchGateSealed:   true,
			ScopeEmpty:         false,
			RemainingProcs:     1,
			VerifiedAtUTC:      clk.NowUTC(),
			VerifiedAtBoot:     clk.BootElapsed(),
			VerificationMethod: "test_double",
		},
	})
	if err != nil || qRcpt.FinalState != contract.ExecQuarantined {
		t.Fatalf("expected quarantine on non-empty scope, got %+v err=%v", qRcpt, err)
	}
	if grants, err := svc.AdmitNext(ctx); err != nil || len(grants) != 0 {
		t.Fatalf("quarantined A100[0] with A100[1] held must still block reqA3, got grants=%+v err=%v", grants, err)
	}

	// Now prove gate sealed AND scope empty via CloseHold -> reqA3 admits onto A100[0]!
	closeHoldClean(t, ctx, svc, clk, *subA1.Grant)
	recA3, found, err := svc.GetExecution(ctx, reqA3.Key)
	if err != nil || !found || recA3.State != contract.ExecHeld || recA3.Grant == nil || !slices.Equal(recA3.Grant.VisibleDevices, []int64{0}) {
		t.Fatalf("expected reqA3 admitted with A100[0]/VisibleDevices=[0] after clean CloseHold, got %+v err=%v", recA3, err)
	}
}

func TestHeterogeneousGPU_RestartReloadMigrationAndGrantConsistency(t *testing.T) {
	ctx := context.Background()

	t.Run("mapped_restart_preserves_device_map_and_assignments", func(t *testing.T) {
		clk := testClock()
		devMap := map[string][]int64{
			"nvidia-a100": {3},
			"nvidia-l4":   {0, 2},
		}
		cfg := heteroGPUConfig(t, clk, "pool-het-restart", "inc-01", 1, 2, devMap)
		svc, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open #1: %v", err)
		}

		reqA100 := makeGPUReq(clk, "pool-het-restart", "inc-01", "runner-a", "root-a", "swarm-a", "inv-a100", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
		subA, err := svc.Submit(ctx, reqA100)
		if err != nil || subA.Grant == nil || !slices.Equal(subA.Grant.VisibleDevices, []int64{3}) {
			t.Fatalf("Submit A100: %+v err=%v", subA, err)
		}
		reqL4 := makeGPUReq(clk, "pool-het-restart", "inc-01", "runner-b", "root-b", "swarm-b", "inv-l4", 1, 30*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		subL, err := svc.Submit(ctx, reqL4)
		if err != nil || subL.Grant == nil || !slices.Equal(subL.Grant.VisibleDevices, []int64{0}) {
			t.Fatalf("Submit L4: %+v err=%v", subL, err)
		}
		// Start L4 via FakeSupervisor so supervisor must drain it, then advance past TTL so Fabrica expires it.
		sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})
		scopeL, err := sup.PrepareScope(ctx, *subL.Grant)
		if err != nil {
			t.Fatalf("PrepareScope L4: %v", err)
		}
		authL := authorizeAndRun(t, ctx, svc, clk, *subL.Grant)
		if _, err := sup.Launch(ctx, scopeL, authL); err != nil {
			t.Fatalf("Launch L4: %v", err)
		}
		if _, err := svc.Cancel(ctx, reqL4.Key.Authority, reqL4.Key, contract.ReasonSponsorRevoked); err != nil {
			t.Fatalf("Cancel L4: %v", err)
		}
		clk.Advance(45 * time.Second)
		if err := svc.Close(); err != nil {
			t.Fatalf("Close #1: %v", err)
		}

		// Reopen with conflicting AcceleratorDeviceMap MUST fail closed!
		conflictCfg := cfg
		conflictCfg.AcceleratorDeviceMap = map[string][]int64{
			"nvidia-a100": {0},
			"nvidia-l4":   {1, 2},
		}
		if _, err := Open(ctx, conflictCfg); !errors.Is(err, ErrInvalidConfig) || !errors.Is(err, ErrDeviceMappingMismatch) {
			t.Fatalf("expected ErrInvalidConfig+ErrDeviceMappingMismatch on conflicting device map reopen, got %v", err)
		}

		// Reopen omitting AcceleratorDeviceMap inherits persisted mapping and preserves concrete assignments!
		inheritCfg := cfg
		inheritCfg.AcceleratorDeviceMap = nil
		svc2, err := Open(ctx, inheritCfg)
		if err != nil {
			t.Fatalf("Open #2 (inherit map): %v", err)
		}
		defer svc2.Close()

		if !deviceMapsEqual(svc2.AcceleratorDeviceMap(), devMap) {
			t.Fatalf("persisted device map lost across reload: got=%v want=%v", svc2.AcceleratorDeviceMap(), devMap)
		}
		recL4Reload, found, err := svc2.GetExecution(ctx, reqL4.Key)
		if err != nil || !found || recL4Reload.Grant == nil || !slices.Equal(recL4Reload.Grant.VisibleDevices, []int64{0}) ||
			!concreteAssignmentsEqual(recL4Reload.AcceleratorAssignments, []AcceleratorAssignment{
				{PoolID: "pool-het-restart", Model: "nvidia-l4", VRAMMiB: 24576, DeviceIDs: []int64{0}},
			}) {
			t.Fatalf("L4 concrete assignments or VisibleDevices drifted across reload: %+v err=%v", recL4Reload, err)
		}

		// Reconcile with the live supervisor where L4's started scope refuses to empty (escaped -> quarantined)
		// while unstarted A100[0] closes cleanly as never-started!
		sup.SetFaults(contract.SupervisorFaults{
			EscapeCleanupProcs: 1,
		})
		rep, err := svc2.Reconcile(ctx, sup)
		if err != nil || rep.PoolCordoned || len(rep.Quarantined) != 1 || len(rep.SealedNoStart) != 1 {
			t.Fatalf("unexpected reconcile report: %+v err=%v", rep, err)
		}

		// Post-restart: quarantined expired L4[0] (phys=0) stays blocked while clean
		// L4[1] (phys=2) admits immediately! Then a 2nd L4 blocks on ReasonWaitingCleanup
		// until quarantined L4[0] finishes draining and closes!
		reqL4Clean := makeGPUReq(clk, "pool-het-restart", "inc-01", "runner-a", "root-a", "swarm-a", "inv-l4-clean", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		subL4Clean, err := svc2.Submit(ctx, reqL4Clean)
		if err != nil || subL4Clean.Grant == nil || !slices.Equal(subL4Clean.Grant.VisibleDevices, []int64{2}) {
			t.Fatalf("post-restart clean L4[1] must admit with VisibleDevices=[2] while L4[0] is quarantined, got %+v err=%v", subL4Clean, err)
		}
		reqL4After := makeGPUReq(clk, "pool-het-restart", "inc-01", "runner-a", "root-a", "swarm-a", "inv-l4-after", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		subL4After, err := svc2.Submit(ctx, reqL4After)
		if err != nil || subL4After.Grant != nil || subL4After.Reason != contract.ReasonWaitingCleanup {
			t.Fatalf("post-restart 2nd L4 must wait on quarantined expired L4[0], got %+v err=%v", subL4After, err)
		}

		// Meanwhile A100 admits cleanly post-restart with preserved physical ordinal [3]!
		reqA100After := makeGPUReq(clk, "pool-het-restart", "inc-01", "runner-a", "root-a", "swarm-a", "inv-a100-after", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
		subA100After, err := svc2.Submit(ctx, reqA100After)
		if err != nil || subA100After.Grant == nil || !slices.Equal(subA100After.Grant.VisibleDevices, []int64{3}) {
			t.Fatalf("post-restart A100 expected VisibleDevices=[3], got %+v err=%v", subA100After, err)
		}

		// Once quarantined L4[0] drains empty on reconcile, queued L4 admits onto physical [0]!
		sup.SetFaults(contract.SupervisorFaults{EscapeCleanupProcs: 0})
		rep2, err := svc2.Reconcile(ctx, sup)
		if err != nil || len(rep2.DrainedAndClosed) != 1 {
			t.Fatalf("expected quarantined L4[0] drained & closed, rep=%+v err=%v", rep2, err)
		}
		recL4After, found, err := svc2.GetExecution(ctx, reqL4After.Key)
		if err != nil || !found || recL4After.State != contract.ExecHeld || recL4After.Grant == nil || !slices.Equal(recL4After.Grant.VisibleDevices, []int64{0}) {
			t.Fatalf("expected queued L4 admitted onto L4[0]/VisibleDevices=[0], found=%v rec=%+v err=%v", found, recL4After, err)
		}
	})

	t.Run("legacy_pre_patch_db_migration_and_backfill", func(t *testing.T) {
		clk := testClock()
		cfg := heteroGPUConfig(t, clk, "pool-het-legacy", "inc-01", 1, 2, nil)
		svc, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open seed: %v", err)
		}
		reqL4 := makeGPUReq(clk, "pool-het-legacy", "inc-01", "runner-a", "root-a", "swarm-a", "inv-leg-l4", 1, 30*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		subL4, err := svc.Submit(ctx, reqL4)
		if err != nil || subL4.Grant == nil {
			t.Fatalf("Submit L4: %+v err=%v", subL4, err)
		}
		sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})
		scopeL4, err := sup.PrepareScope(ctx, *subL4.Grant)
		if err != nil {
			t.Fatalf("PrepareScope legacy L4: %v", err)
		}
		authL4 := authorizeAndRun(t, ctx, svc, clk, *subL4.Grant)
		if _, err := sup.Launch(ctx, scopeL4, authL4); err != nil {
			t.Fatalf("Launch legacy L4: %v", err)
		}
		if _, err := svc.Cancel(ctx, reqL4.Key.Authority, reqL4.Key, contract.ReasonSponsorRevoked); err != nil {
			t.Fatalf("Cancel L4: %v", err)
		}
		clk.Advance(45 * time.Second)
		if err := svc.Close(); err != nil {
			t.Fatalf("Close seed: %v", err)
		}

		// Downgrade the SQLite DB to simulate a pre-patch DB lacking device_map_json
		// and accel_assignments_json, with legacy fabricated VisibleDevices=[0] in grant_json!
		rawDB, err := sql.Open("sqlite", cfg.DBPath)
		if err != nil {
			t.Fatalf("open raw sqlite: %v", err)
		}
		if _, err := rawDB.Exec(`ALTER TABLE pool_meta DROP COLUMN device_map_json`); err != nil {
			rawDB.Close()
			t.Fatalf("drop device_map_json: %v", err)
		}
		if _, err := rawDB.Exec(`ALTER TABLE executions DROP COLUMN accel_assignments_json`); err != nil {
			rawDB.Close()
			t.Fatalf("drop accel_assignments_json: %v", err)
		}
		legacyGrant := *subL4.Grant
		legacyGrant.VisibleDevices = []int64{0}
		legacyGrantBytes, _ := json.Marshal(legacyGrant)
		if _, err := rawDB.Exec(`UPDATE executions SET grant_json = ? WHERE reservation_id = ?`, string(legacyGrantBytes), subL4.Grant.ReservationID); err != nil {
			rawDB.Close()
			t.Fatalf("inject legacy grant_json: %v", err)
		}
		rawDB.Close()

		// Attaching an incompatible device map while legacy draining hold exists MUST fail closed!
		badAdoptCfg := cfg
		badAdoptCfg.AcceleratorDeviceMap = map[string][]int64{
			"nvidia-a100": {0},
			"nvidia-l4":   {1, 2}, // L4[0]->1 != legacy grant [0]
		}
		if _, err := Open(ctx, badAdoptCfg); !errors.Is(err, ErrDeviceMappingMismatch) {
			t.Fatalf("expected ErrDeviceMappingMismatch adopting conflicting map over legacy hold, got %v", err)
		}

		// Reopen unmapped -> migrates columns & backfills concrete L4[0] from FabricaStateJSON!
		svc2, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open migrated legacy DB: %v", err)
		}
		defer svc2.Close()

		recBackfilled, found, err := svc2.GetExecution(ctx, reqL4.Key)
		if err != nil || !found || !concreteAssignmentsEqual(recBackfilled.AcceleratorAssignments, []AcceleratorAssignment{
			{PoolID: "pool-het-legacy", Model: "nvidia-l4", VRAMMiB: 24576, DeviceIDs: []int64{0}},
		}) {
			t.Fatalf("expected backfilled concrete L4[0] assignment, got %+v err=%v", recBackfilled.AcceleratorAssignments, err)
		}

		// Reconcile keeping L4[0] quarantined so we verify backfilled concrete assignment
		// blocks same-model L4 while allowing disjoint A100!
		sup.SetFaults(contract.SupervisorFaults{
			EscapeCleanupProcs: 1,
		})
		rep, err := svc2.Reconcile(ctx, sup)
		if err != nil || rep.PoolCordoned || len(rep.Quarantined) != 1 {
			t.Fatalf("migrated reconcile must stay uncordoned with 1 quarantined hold, rep=%+v err=%v", rep, err)
		}

		// Disjoint A100 admits cleanly despite legacy fabricated VisibleDevices=[0] on quarantined L4!
		reqA100 := makeGPUReq(clk, "pool-het-legacy", "inc-01", "runner-b", "root-b", "swarm-b", "inv-leg-a100", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
		subA100, err := svc2.Submit(ctx, reqA100)
		if err != nil || subA100.State != contract.ExecHeld || subA100.Grant == nil {
			t.Fatalf("disjoint A100 must admit alongside migrated quarantined L4[0], got %+v err=%v", subA100, err)
		}

		// Clean L4[1] admits alongside backfilled quarantined L4[0], then a 2nd L4
		// is blocked on ReasonWaitingCleanup until L4[0] closes!
		reqL4Clean := makeGPUReq(clk, "pool-het-legacy", "inc-01", "runner-b", "root-b", "swarm-b", "inv-leg-l4-clean", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		subL4Clean, err := svc2.Submit(ctx, reqL4Clean)
		if err != nil || subL4Clean.State != contract.ExecHeld || subL4Clean.Grant == nil {
			t.Fatalf("clean L4[1] must admit alongside backfilled quarantined L4[0], got %+v err=%v", subL4Clean, err)
		}
		recL4Clean, _, _ := svc2.GetExecution(ctx, reqL4Clean.Key)
		if !concreteAssignmentsEqual(recL4Clean.AcceleratorAssignments, []AcceleratorAssignment{
			{PoolID: "pool-het-legacy", Model: "nvidia-l4", VRAMMiB: 24576, DeviceIDs: []int64{1}},
		}) {
			t.Fatalf("expected clean L4[1] assignment, got %+v", recL4Clean.AcceleratorAssignments)
		}

		// Same-model L4 with zero clean L4s remaining waits on ReasonWaitingCleanup!
		reqL4New := makeGPUReq(clk, "pool-het-legacy", "inc-01", "runner-b", "root-b", "swarm-b", "inv-leg-l4-2", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		subL4New, err := svc2.Submit(ctx, reqL4New)
		if err != nil || subL4New.Grant != nil || subL4New.Reason != contract.ReasonWaitingCleanup {
			t.Fatalf("2nd L4 with L4[0] quarantined and L4[1] held must wait on ReasonWaitingCleanup, got %+v err=%v", subL4New, err)
		}

		// Once the escaped process exits cleanly and Reconcile seals L4[0], the queued L4 job admits onto L4[0]!
		sup.SetFaults(contract.SupervisorFaults{EscapeCleanupProcs: 0})
		rep2, err := svc2.Reconcile(ctx, sup)
		if err != nil || len(rep2.DrainedAndClosed) != 1 {
			t.Fatalf("expected quarantined legacy L4[0] closed once empty, rep=%+v err=%v", rep2, err)
		}
		recL4New, found, err := svc2.GetExecution(ctx, reqL4New.Key)
		if err != nil || !found || recL4New.State != contract.ExecHeld || recL4New.Grant == nil ||
			!concreteAssignmentsEqual(recL4New.AcceleratorAssignments, []AcceleratorAssignment{
				{PoolID: "pool-het-legacy", Model: "nvidia-l4", VRAMMiB: 24576, DeviceIDs: []int64{0}},
			}) {
			t.Fatalf("expected queued L4 job admitted onto L4[0] after legacy quarantine closed, got %+v err=%v", recL4New, err)
		}
	})

	t.Run("commit_boundary_interruption_before_and_after_commit", func(t *testing.T) {
		clk := testClock()
		devMap := map[string][]int64{
			"nvidia-a100": {3},
			"nvidia-l4":   {0, 2},
		}
		var failBefore, failAfter bool
		cfg := heteroGPUConfig(t, clk, "pool-het-fault", "inc-01", 1, 2, devMap)
		cfg.FaultHooks = &FaultHooks{
			BeforeCommit: func(op string) error {
				if failBefore && op == "admit" {
					return errors.New("injected pre-commit fault")
				}
				return nil
			},
			AfterCommitBeforePublish: func(op string) error {
				if failAfter && op == "admit" {
					return errors.New("injected post-commit publish fault")
				}
				return nil
			},
		}
		svc, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}

		// Side 1: interrupt BEFORE commit on GPU admission -> rolled back cleanly, zero grant/assignments/charges.
		failBefore = true
		req1 := makeGPUReq(clk, "pool-het-fault", "inc-01", "runner-a", "root-a", "swarm-a", "inv-f1", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
		_, err = svc.Submit(ctx, req1)
		if !errors.Is(err, ErrStorageFailure) {
			t.Fatalf("expected ErrStorageFailure on pre-commit fault, got %v", err)
		}
		rec1Pre, found, _ := svc.GetExecution(ctx, req1.Key)
		if !found || rec1Pre.State != contract.ExecQueued || rec1Pre.Grant != nil || len(rec1Pre.AcceleratorAssignments) != 0 {
			t.Fatalf("pre-commit abort must leave row queued without grant/assignments, got %+v", rec1Pre)
		}
		charges, _ := svc.ListCharges(ctx)
		if len(charges) != 0 {
			t.Fatalf("expected 0 charges after pre-commit abort, got %d", len(charges))
		}

		// Recover via clean Reconcile (clears storage fault) -> req1 immediately admits!
		failBefore = false
		sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})
		if _, err := svc.Reconcile(ctx, sup); err != nil {
			t.Fatalf("Reconcile after pre-commit abort: %v", err)
		}
		rec1After, _, _ := svc.GetExecution(ctx, req1.Key)
		if rec1After.State != contract.ExecHeld || rec1After.Grant == nil || !slices.Equal(rec1After.Grant.VisibleDevices, []int64{3}) ||
			!concreteAssignmentsEqual(rec1After.AcceleratorAssignments, []AcceleratorAssignment{
				{PoolID: "pool-het-fault", Model: "nvidia-a100", VRAMMiB: 81920, DeviceIDs: []int64{0}},
			}) {
			t.Fatalf("expected clean recovery admission for A100[0], got %+v", rec1After)
		}

		// Side 2: interrupt AFTER commit BEFORE publish on L4[0] -> disk committed, reload consistent, idempotent retry returns exact grant + single charge!
		failAfter = true
		req2 := makeGPUReq(clk, "pool-het-fault", "inc-01", "runner-b", "root-b", "swarm-b", "inv-f2", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		_, err = svc.Submit(ctx, req2)
		if !errors.Is(err, ErrStorageFailure) {
			t.Fatalf("expected ErrStorageFailure on post-commit publish fault, got %v", err)
		}
		failAfter = false
		replay2, err := svc.Submit(ctx, req2)
		if err != nil || replay2.Status != contract.SubmitExisting || replay2.Grant == nil || !slices.Equal(replay2.Grant.VisibleDevices, []int64{0}) {
			t.Fatalf("idempotent retry after post-commit fault must return committed L4[0] grant, got %+v err=%v", replay2, err)
		}
		rec2, _, _ := svc.GetExecution(ctx, req2.Key)
		if !concreteAssignmentsEqual(rec2.AcceleratorAssignments, []AcceleratorAssignment{
			{PoolID: "pool-het-fault", Model: "nvidia-l4", VRAMMiB: 24576, DeviceIDs: []int64{0}},
		}) {
			t.Fatalf("post-commit reload must preserve concrete L4[0] assignment, got %+v", rec2.AcceleratorAssignments)
		}
		charges, _ = svc.ListCharges(ctx)
		if len(charges) != 2 {
			t.Fatalf("expected exactly 2 single charges (A100 + L4), got %d", len(charges))
		}
		svc.Close()

		// Reopen from disk -> both grants and concrete assignments match 1:1.
		cfg.FaultHooks = nil
		svcReopen, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Reopen after fault tests: %v", err)
		}
		defer svcReopen.Close()
		rec2Reload, _, _ := svcReopen.GetExecution(ctx, req2.Key)
		if rec2Reload.Grant == nil || !rec2Reload.Grant.MatchesAuthorityTuple(*replay2.Grant) ||
			!slices.Equal(rec2Reload.Grant.VisibleDevices, []int64{0}) ||
			!concreteAssignmentsEqual(rec2Reload.AcceleratorAssignments, rec2.AcceleratorAssignments) {
			t.Fatalf("reopened L4[0] diverged from committed reply: got=%+v want=%+v", rec2Reload, rec2)
		}
	})
}

func TestGPUPhysicalMapping_MissingAmbiguousAndStrictLaunchFailClosed(t *testing.T) {
	ctx := context.Background()

	t.Run("ambiguous_or_invalid_device_maps_rejected_at_open", func(t *testing.T) {
		cases := []struct {
			name   string
			accels []contract.AcceleratorReq
			devMap map[string][]int64
		}{
			{
				name: "duplicate_physical_ordinal_across_models",
				accels: []contract.AcceleratorReq{
					{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920},
					{Model: "nvidia-l4", Count: 2, MinVRAMMiB: 24576},
				},
				devMap: map[string][]int64{
					"nvidia-a100": {0},
					"nvidia-l4":   {0, 1},
				},
			},
			{
				name: "duplicate_physical_ordinal_within_model",
				accels: []contract.AcceleratorReq{
					{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920},
					{Model: "nvidia-l4", Count: 2, MinVRAMMiB: 24576},
				},
				devMap: map[string][]int64{
					"nvidia-a100": {0},
					"nvidia-l4":   {1, 1},
				},
			},
			{
				name: "negative_physical_ordinal",
				accels: []contract.AcceleratorReq{
					{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920},
				},
				devMap: map[string][]int64{
					"nvidia-a100": {-1},
				},
			},
			{
				name: "wrong_ordinal_count",
				accels: []contract.AcceleratorReq{
					{Model: "nvidia-l4", Count: 2, MinVRAMMiB: 24576},
				},
				devMap: map[string][]int64{
					"nvidia-l4": {0},
				},
			},
			{
				name: "unknown_model_in_map",
				accels: []contract.AcceleratorReq{
					{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576},
				},
				devMap: map[string][]int64{
					"nvidia-l4":   {0},
					"nvidia-h100": {1},
				},
			},
			{
				name: "partial_map_omits_effective_model",
				accels: []contract.AcceleratorReq{
					{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920},
					{Model: "nvidia-l4", Count: 2, MinVRAMMiB: 24576},
				},
				devMap: map[string][]int64{
					"nvidia-l4": {1, 2},
				},
			},
			{
				name:   "device_map_on_cpu_only_pool",
				accels: nil,
				devMap: map[string][]int64{
					"nvidia-l4": {0},
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				clk := testClock()
				cfg := newTestConfig(t, clk, "pool-bad-map", "inc-01", 8000, 16384)
				cfg.OperatorCaps.Accelerators = tc.accels
				cfg.ParentLimits.Accelerators = tc.accels
				cfg.AcceleratorDeviceMap = tc.devMap
				svc, err := Open(ctx, cfg)
				if err == nil {
					svc.Close()
					t.Fatalf("expected Open to reject %s", tc.name)
				}
				if !errors.Is(err, ErrInvalidConfig) || !errors.Is(err, ErrDeviceMappingAmbiguous) {
					t.Fatalf("expected ErrInvalidConfig+ErrDeviceMappingAmbiguous for %s, got %v", tc.name, err)
				}
			})
		}
	})

	t.Run("strict_modes_without_device_map_fail_closed_on_gpu_and_allow_cpu", func(t *testing.T) {
		strictModes := []struct {
			name        string
			mode        contract.EnforcementMode
			allowPGIDFB bool
		}{
			{name: "cgroup_v2_systemd_bwrap", mode: contract.EnforcementCgroupV2SystemdBwrap, allowPGIDFB: false},
			{name: "process_group_bounded", mode: contract.EnforcementProcessGroupBounded, allowPGIDFB: true},
		}

		for _, sm := range strictModes {
			t.Run(sm.name, func(t *testing.T) {
				clk := testClock()
				cfg := heteroGPUConfig(t, clk, "pool-strict-nomap", "inc-01", 1, 2, nil)
				cfg.EnforcementMode = sm.mode
				cfg.HostOS = "linux"
				cfg.AllowPGIDFallback = sm.allowPGIDFB

				svc, err := Open(ctx, cfg)
				if err != nil {
					t.Fatalf("Open strict pool without map should succeed for CPU-only profiles: %v", err)
				}
				defer svc.Close()

				// CPU-only workload succeeds cleanly on the strict pool!
				cpuReq := makeTaskReq(clk, "pool-strict-nomap", "inc-01", "runner-a", "root-a", "swarm-a", "inv-cpu-ok", 1, 1000, 2048, 60*time.Second)
				cpuSub, err := svc.Submit(ctx, cpuReq)
				if err != nil || cpuSub.State != contract.ExecHeld || cpuSub.Grant == nil {
					t.Fatalf("CPU-only submit must succeed on strict unmapped pool, got %+v err=%v", cpuSub, err)
				}
				authorizeAndRun(t, ctx, svc, clk, *cpuSub.Grant)

				// Exact GPU workload fails closed before creating any reservation or charge!
				gpuReq := makeGPUReq(clk, "pool-strict-nomap", "inc-01", "runner-a", "root-a", "swarm-a", "inv-gpu-deny", 1, 60*time.Second,
					contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
				gpuSub, err := svc.Submit(ctx, gpuReq)
				if !errors.Is(err, contract.ErrInvalidGrant) || !errors.Is(err, ErrDeviceMappingAmbiguous) ||
					gpuSub.Status != contract.SubmitDenied || gpuSub.Reason != contract.ReasonImpossibleProfile || gpuSub.Grant != nil {
					t.Fatalf("strict exact GPU without map must fail closed, got %+v err=%v", gpuSub, err)
				}

				// Wildcard GPU workload also fails closed!
				wcReq := makeGPUReq(clk, "pool-strict-nomap", "inc-01", "runner-a", "root-a", "swarm-a", "inv-wc-deny", 1, 60*time.Second,
					contract.AcceleratorReq{Model: "", Count: 1, MinVRAMMiB: 16384})
				wcSub, err := svc.Submit(ctx, wcReq)
				if !errors.Is(err, contract.ErrInvalidGrant) || !errors.Is(err, ErrDeviceMappingAmbiguous) ||
					wcSub.Status != contract.SubmitDenied || wcSub.Grant != nil {
					t.Fatalf("strict wildcard GPU without map must fail closed, got %+v err=%v", wcSub, err)
				}

				// Verify identical fail-closed sentinel preservation over local Unix socket RPC.
				sockDir, err := os.MkdirTemp("", "nx-gpu-rpc-")
				if err != nil {
					t.Fatalf("MkdirTemp: %v", err)
				}
				defer os.RemoveAll(sockDir)
				srv, err := ListenLocal(filepath.Join(sockDir, "p.sock"), svc, nil)
				if err != nil {
					t.Fatalf("ListenLocal: %v", err)
				}
				defer srv.Close(ctx)

				cli := DialLocalClient(srv.SocketPath(), contract.CallerRunner, "runner-a")
				defer cli.CloseIdleConnections()
				rpcSub, rpcErr := cli.Submit(ctx, gpuReq)
				if !errors.Is(rpcErr, contract.ErrInvalidGrant) || !errors.Is(rpcErr, ErrDeviceMappingAmbiguous) || rpcSub.Grant != nil {
					t.Fatalf("RPC strict unmapped GPU expected ErrInvalidGrant+ErrDeviceMappingAmbiguous, got %+v err=%v", rpcSub, rpcErr)
				}
			})
		}
	})

	t.Run("strict_authorize_start_and_queued_mode_upgrade_fail_closed", func(t *testing.T) {
		clk := testClock()
		autoOff := false
		cfg := heteroGPUConfig(t, clk, "pool-strict-auth", "inc-01", 1, 2, nil)
		cfg.AutoAdmit = &autoOff
		svc, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}

		// Queue a GPU request and a CPU request under TestDouble (AutoAdmit=false), then close.
		gpuQ := makeGPUReq(clk, "pool-strict-auth", "inc-01", "runner-a", "root-a", "swarm-a", "inv-q-gpu", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		if _, err := svc.Submit(ctx, gpuQ); err != nil {
			t.Fatalf("queue GPU: %v", err)
		}
		cpuQ := makeTaskReq(clk, "pool-strict-auth", "inc-01", "runner-a", "root-a", "swarm-a", "inv-q-cpu", 1, 1000, 2048, 60*time.Second)
		if _, err := svc.Submit(ctx, cpuQ); err != nil {
			t.Fatalf("queue CPU: %v", err)
		}
		svc.Close()

		// Reopen under strict cgroup_v2_systemd_bwrap without AcceleratorDeviceMap.
		strictCfg := cfg
		strictCfg.EnforcementMode = contract.EnforcementCgroupV2SystemdBwrap
		strictCfg.HostOS = "linux"
		svcStrict, err := Open(ctx, strictCfg)
		if err != nil {
			t.Fatalf("reopen strict: %v", err)
		}
		defer svcStrict.Close()

		// AdmitNext admits the queued CPU job cleanly (zero HOL blocking) while
		// refusing to admit the unmapped queued GPU job and returning ErrDeviceMappingAmbiguous!
		grants, admitErr := svcStrict.AdmitNext(ctx)
		if !errors.Is(admitErr, contract.ErrInvalidGrant) || !errors.Is(admitErr, ErrDeviceMappingAmbiguous) {
			t.Fatalf("expected ErrInvalidGrant+ErrDeviceMappingAmbiguous from AdmitNext on queued unmapped GPU, got grants=%+v err=%v", grants, admitErr)
		}
		if len(grants) != 1 || grants[0].Key.InvocationID != "inv-q-cpu" {
			t.Fatalf("expected only CPU job admitted without HOL blocking, got %+v", grants)
		}
		recGPUQ, _, _ := svcStrict.GetExecution(ctx, gpuQ.Key)
		if recGPUQ.State != contract.ExecQueued || recGPUQ.Grant != nil || recGPUQ.WaitReason != contract.ReasonImpossibleProfile {
			t.Fatalf("unmapped strict GPU must remain ungranted with ReasonImpossibleProfile, got %+v", recGPUQ)
		}

		// Also verify AuthorizeStart fails closed on BOTH:
		// (a) unmapped GPU grant reaching strict launch boundary;
		// (b) tampered fabricated VisibleDevices on an unmapped TestDouble grant.
		clk2 := testClock()
		svcTD, err := Open(ctx, heteroGPUConfig(t, clk2, "pool-auth-guard", "inc-01", 1, 2, nil))
		if err != nil {
			t.Fatalf("Open TD: %v", err)
		}
		defer svcTD.Close()

		reqG := makeGPUReq(clk2, "pool-auth-guard", "inc-01", "runner-a", "root-a", "swarm-a", "inv-auth-g", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
		subG, err := svcTD.Submit(ctx, reqG)
		if err != nil || subG.Grant == nil {
			t.Fatalf("Submit TD GPU: %+v err=%v", subG, err)
		}

		// (a) Strict enforcement boundary rejects unmapped grant without consuming start!
		svcTD.mu.Lock()
		svcTD.enforcementMode = contract.EnforcementCgroupV2SystemdBwrap
		svcTD.mu.Unlock()
		authRes, authErr := svcTD.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
			Caller:        contract.CallerSupervisor,
			Key:           reqG.Key,
			OwnerEpoch:    subG.Grant.OwnerEpoch,
			ReservationID: subG.Grant.ReservationID,
			FenceToken:    subG.Grant.FenceToken,
			ScopeName:     subG.Grant.ScopeName,
			BootID:        clk2.BootID(),
		})
		if authRes.Authorized || !errors.Is(authErr, contract.ErrInvalidGrant) || !errors.Is(authErr, ErrDeviceMappingAmbiguous) {
			t.Fatalf("strict AuthorizeStart on unmapped GPU must fail closed, got auth=%+v err=%v", authRes, authErr)
		}
		recAfterDeny, _, _ := svcTD.GetExecution(ctx, reqG.Key)
		if recAfterDeny.StartConsumed || recAfterDeny.State != contract.ExecHeld {
			t.Fatalf("denied AuthorizeStart must not consume start, got state=%s consumed=%v", recAfterDeny.State, recAfterDeny.StartConsumed)
		}

		// (b) Tampered/fabricated VisibleDevices=[0] in DB under unmapped TestDouble also fails closed!
		svcTD.mu.Lock()
		svcTD.enforcementMode = contract.EnforcementTestDouble
		tampered := *subG.Grant
		tampered.VisibleDevices = []int64{0}
		tb, _ := json.Marshal(tampered)
		_, dbErr := svcTD.db.ExecContext(ctx, `UPDATE executions SET grant_json = ? WHERE reservation_id = ?`, string(tb), subG.Grant.ReservationID)
		svcTD.mu.Unlock()
		if dbErr != nil {
			t.Fatalf("inject tampered grant: %v", dbErr)
		}
		authTampered, errTampered := svcTD.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
			Caller:        contract.CallerSupervisor,
			Key:           reqG.Key,
			OwnerEpoch:    subG.Grant.OwnerEpoch,
			ReservationID: subG.Grant.ReservationID,
			FenceToken:    subG.Grant.FenceToken,
			ScopeName:     subG.Grant.ScopeName,
			BootID:        clk2.BootID(),
		})
		if authTampered.Authorized || !errors.Is(errTampered, contract.ErrInvalidGrant) || !errors.Is(errTampered, ErrDeviceMappingAmbiguous) {
			t.Fatalf("tampered fabricated VisibleDevices must fail closed at AuthorizeStart, got auth=%+v err=%v", authTampered, errTampered)
		}
	})
}

func TestHeterogeneousGPU_QuarantineRestartIdempotenceAndAccountingConservation(t *testing.T) {
	ctx := context.Background()

	t.Run("quarantined_A100_0_admits_clean_A100_1_and_survives_restart", func(t *testing.T) {
		clk := testClock()
		devMap := map[string][]int64{
			"nvidia-a100": {10, 11},
			"nvidia-l4":   {20, 21},
		}
		cfg := heteroGPUConfig(t, clk, "pool-quar-part", "inc-01", 2, 2, devMap)
		svc, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open #1: %v", err)
		}

		reqA1 := makeGPUReq(clk, "pool-quar-part", "inc-01", "runner-a", "root-a", "swarm-a", "inv-qa1", 1, 30*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
		subA1, err := svc.Submit(ctx, reqA1)
		if err != nil || subA1.Grant == nil || !slices.Equal(subA1.Grant.VisibleDevices, []int64{10}) {
			t.Fatalf("Submit A100[0]: %+v err=%v", subA1, err)
		}
		sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})
		scA1, err := sup.PrepareScope(ctx, *subA1.Grant)
		if err != nil {
			t.Fatalf("PrepareScope A1: %v", err)
		}
		authA1 := authorizeAndRun(t, ctx, svc, clk, *subA1.Grant)
		if _, err := sup.Launch(ctx, scA1, authA1); err != nil {
			t.Fatalf("Launch A1: %v", err)
		}
		clk.Advance(45 * time.Second)

		// Unproven CloseHold quarantines expired A100[0].
		qRcpt, err := svc.CloseHold(ctx, contract.CloseHoldRequest{
			Caller:            contract.CallerSupervisor,
			Key:               reqA1.Key,
			OwnerEpoch:        subA1.Grant.OwnerEpoch,
			ReservationID:     subA1.Grant.ReservationID,
			FenceToken:        subA1.Grant.FenceToken,
			TerminationReason: contract.TerminationFailed,
			Disposition:       contract.ReasonScopeNotEmpty,
			ScopeEvidence: &contract.ScopeEmptyEvidence{
				ScopeName:          subA1.Grant.ScopeName,
				BootID:             clk.BootID(),
				LaunchGateSealed:   true,
				ScopeEmpty:         false,
				RemainingProcs:     1,
				VerifiedAtUTC:      clk.NowUTC(),
				VerifiedAtBoot:     clk.BootElapsed(),
				VerificationMethod: "test_double",
			},
		})
		if err != nil || qRcpt.FinalState != contract.ExecQuarantined {
			t.Fatalf("expected ExecQuarantined on A100[0], got %+v err=%v", qRcpt, err)
		}

		// Close and reopen pool; Reconcile with escaped process keeps A100[0] quarantined.
		if err := svc.Close(); err != nil {
			t.Fatalf("Close #1: %v", err)
		}
		sup.SetFaults(contract.SupervisorFaults{EscapeCleanupProcs: 1})
		cfgReopen := cfg
		cfgReopen.Supervisor = sup
		svc2, err := Open(ctx, cfgReopen)
		if err != nil {
			t.Fatalf("Open #2: %v", err)
		}
		defer svc2.Close()

		// A100[0] is quarantined & expired -> A100[1] (phys=11) MUST admit cleanly!
		reqA2 := makeGPUReq(clk, "pool-quar-part", "inc-01", "runner-b", "root-b", "swarm-b", "inv-qa2", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
		subA2, err := svc2.Submit(ctx, reqA2)
		if err != nil || subA2.State != contract.ExecHeld || subA2.Grant == nil || !slices.Equal(subA2.Grant.VisibleDevices, []int64{11}) {
			t.Fatalf("quarantined A100[0] must admit A100[1] (VisibleDevices=[11]), got %+v err=%v", subA2, err)
		}

		// Full occupancy: reqA3 must wait with ReasonWaitingCleanup until A100[0] drains empty.
		reqA3 := makeGPUReq(clk, "pool-quar-part", "inc-01", "runner-b", "root-b", "swarm-b", "inv-qa3", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
		subA3, err := svc2.Submit(ctx, reqA3)
		if err != nil || subA3.Grant != nil || subA3.State != contract.ExecQueued || subA3.Reason != contract.ReasonWaitingCleanup {
			t.Fatalf("full occupancy with quarantined A100[0] + held A100[1] must wait on ReasonWaitingCleanup, got %+v err=%v", subA3, err)
		}

		sup.SetFaults(contract.SupervisorFaults{EscapeCleanupProcs: 0})
		rep, err := svc2.Reconcile(ctx, sup)
		if err != nil || len(rep.DrainedAndClosed) != 1 {
			t.Fatalf("expected quarantined A100[0] closed on clean reconcile, got %+v err=%v", rep, err)
		}
		recA3, found, err := svc2.GetExecution(ctx, reqA3.Key)
		if err != nil || !found || recA3.State != contract.ExecHeld || recA3.Grant == nil || !slices.Equal(recA3.Grant.VisibleDevices, []int64{10}) {
			t.Fatalf("expected reqA3 admitted onto A100[0] (VisibleDevices=[10]) after reconcile close, got %+v err=%v", recA3, err)
		}
	})

	t.Run("accounting_fence_conservation_idempotence_and_budget_enforcement", func(t *testing.T) {
		clk := testClock()
		devMap := map[string][]int64{
			"nvidia-a100": {4, 5},
			"nvidia-l4":   {1, 2},
		}
		cfg := heteroGPUConfig(t, clk, "pool-acct-gpu", "inc-01", 2, 2, devMap)
		cfg.CostModel = fabrica.CostModel{
			BasePerSec: 1,
			AccelPerUnitPerSec: map[string]int64{
				"nvidia-a100": 100,
				"nvidia-l4":   25,
			},
		}
		cfg.OwnerBudgets = map[string]int64{
			"root-a": 10000,
			"root-b": 6500, // Allows 1x A100 for 60s (101*60=6060), rejects 2nd (12120 > 6500).
		}
		cfg.TotalBudget = 50000

		svc, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer svc.Close()

		// 1. reqA1 holds A100[0] for 30s (cost = 101*30 = 3030), drains & expires past TTL.
		reqA1 := makeGPUReq(clk, "pool-acct-gpu", "inc-01", "runner-a", "root-a", "swarm-a", "inv-acct-a1", 1, 30*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
		subA1, err := svc.Submit(ctx, reqA1)
		if err != nil || subA1.Grant == nil || subA1.Grant.FenceToken != 1 {
			t.Fatalf("Submit reqA1: %+v err=%v", subA1, err)
		}
		authorizeAndRun(t, ctx, svc, clk, *subA1.Grant)
		if _, err := svc.Cancel(ctx, reqA1.Key.Authority, reqA1.Key, contract.ReasonSponsorRevoked); err != nil {
			t.Fatalf("Cancel reqA1: %v", err)
		}
		clk.Advance(45 * time.Second)

		// 2. reqA2 admits onto A100[1] (phys=5) with strictly monotonic FenceToken=2.
		reqA2 := makeGPUReq(clk, "pool-acct-gpu", "inc-01", "runner-b", "root-b", "swarm-b", "inv-acct-a2", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
		subA2, err := svc.Submit(ctx, reqA2)
		if err != nil || subA2.State != contract.ExecHeld || subA2.Grant == nil {
			t.Fatalf("Submit reqA2: %+v err=%v", subA2, err)
		}
		if !slices.Equal(subA2.Grant.VisibleDevices, []int64{5}) || subA2.Grant.FenceToken != 2 {
			t.Fatalf("expected VisibleDevices=[5] and FenceToken=2, got vis=%v fence=%d", subA2.Grant.VisibleDevices, subA2.Grant.FenceToken)
		}

		// Idempotent replay of reqA2 returns identical grant with zero extra charge or fence bump.
		replayA2, err := svc.Submit(ctx, reqA2)
		if err != nil || replayA2.Status != contract.SubmitExisting || !replayA2.Grant.MatchesAuthorityTuple(*subA2.Grant) {
			t.Fatalf("idempotent replay mismatch: %+v err=%v", replayA2, err)
		}
		// Conflicting digest returns ErrRequestConflict without altering grants or charges.
		conflictA2 := reqA2
		conflictA2.RecipeDigest = hex64('9')
		if confRec, err := svc.Submit(ctx, conflictA2); !errors.Is(err, contract.ErrRequestConflict) || confRec.Status != contract.SubmitDenied {
			t.Fatalf("expected ErrRequestConflict, got %+v err=%v", confRec, err)
		}

		// 3. root-b budget allows L4[0] (26*10=260, total root-b = 6320 <= 6500)
		//    and rejects a 2nd L4 for 10s (260 -> 6580 > 6500) with ReasonBudgetExhausted!
		reqL1 := makeGPUReq(clk, "pool-acct-gpu", "inc-01", "runner-b", "root-b", "swarm-b", "inv-acct-l1", 1, 10*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		subL1, err := svc.Submit(ctx, reqL1)
		if err != nil || subL1.State != contract.ExecHeld || subL1.Grant == nil || subL1.Grant.FenceToken != 3 {
			t.Fatalf("Submit reqL1: %+v err=%v", subL1, err)
		}
		reqL2 := makeGPUReq(clk, "pool-acct-gpu", "inc-01", "runner-b", "root-b", "swarm-b", "inv-acct-l2", 1, 10*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		subL2, err := svc.Submit(ctx, reqL2)
		if err != nil || subL2.Grant != nil || subL2.State != contract.ExecQueued || subL2.Reason != contract.ReasonBudgetExhausted {
			t.Fatalf("expected ReasonBudgetExhausted on probe reservation, got %+v err=%v", subL2, err)
		}
		if _, err := svc.Cancel(ctx, reqL2.Key.Authority, reqL2.Key, contract.ReasonOK); err != nil {
			t.Fatalf("Cancel reqL2: %v", err)
		}

		// Verify Fabrica state preserves reqA1 as StatusExpired and total/owner spend matches charges!
		svc.mu.Lock()
		st := svc.sched.ExportState()
		svc.mu.Unlock()
		if st.TotalSpent != 3030+6060+260 || st.OwnerSpent["root-a"] != 3030 || st.OwnerSpent["root-b"] != 6320 || st.NextSeq != 3 {
			t.Fatalf("accounting/seq mismatch in Fabrica state: total=%d owners=%v nextSeq=%d", st.TotalSpent, st.OwnerSpent, st.NextSeq)
		}
		for _, r := range st.Reservations {
			if r.ID == subA1.Grant.ReservationID && r.Status != fabrica.StatusExpired {
				t.Fatalf("reqA1 reservation %q must stay StatusExpired, got %q", r.ID, r.Status)
			}
		}

		charges, err := svc.ListCharges(ctx)
		if err != nil || len(charges) != 3 {
			t.Fatalf("expected 3 single-charge rows, got %d err=%v", len(charges), err)
		}
		for _, c := range charges {
			if c.ChargeCount != 1 {
				t.Fatalf("double-charge detected: %+v", c)
			}
		}

		// Close all holds (early close on reqA2 after 10s -> pro-rata refund 5050, cost 1010;
		// reqL1 after 10s -> cost 260; reqA1 expired -> cost 3030, refund 0) and verify RotateIncarnation!
		clk.Advance(10 * time.Second)
		rcptA1 := closeHoldClean(t, ctx, svc, clk, *subA1.Grant)
		rcptA2 := closeHoldClean(t, ctx, svc, clk, *subA2.Grant)
		rcptL1 := closeHoldClean(t, ctx, svc, clk, *subL1.Grant)
		if rcptA1.ReservationCost != 3030 || rcptA1.ReservationRefund != 0 {
			t.Fatalf("expired reqA1 close mismatch: %+v", rcptA1)
		}
		if rcptA2.ReservationCost != 1010 || rcptA2.ReservationRefund != 5050 {
			t.Fatalf("early reqA2 close mismatch: %+v", rcptA2)
		}
		if rcptL1.ReservationCost != 260 || rcptL1.ReservationRefund != 0 {
			t.Fatalf("reqL1 close mismatch: %+v", rcptL1)
		}

		rot, err := svc.RotateIncarnation(ctx, "inc-02")
		if err != nil {
			t.Fatalf("RotateIncarnation: %v", err)
		}
		if rot.ArchivedTotalSpent != 3030+1010+260 {
			t.Fatalf("archived total spent mismatch: got %d want %d", rot.ArchivedTotalSpent, 3030+1010+260)
		}
	})

	t.Run("terminal_replay_and_commit_fault_during_partial_gpu_drain", func(t *testing.T) {
		clk := testClock()
		devMap := map[string][]int64{
			"nvidia-a100": {4, 5},
			"nvidia-l4":   {1, 2},
		}
		var failBefore, failAfter bool
		cfg := heteroGPUConfig(t, clk, "pool-part-fault", "inc-01", 2, 2, devMap)
		cfg.FaultHooks = &FaultHooks{
			BeforeCommit: func(op string) error {
				if failBefore && op == "admit" {
					return errors.New("pre-commit fault on partial drain")
				}
				return nil
			},
			AfterCommitBeforePublish: func(op string) error {
				if failAfter && op == "admit" {
					return errors.New("post-commit fault on partial drain")
				}
				return nil
			},
		}
		svc, err := Open(ctx, cfg)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer svc.Close()

		// Hold A100[0] and move to expired-draining.
		reqA1 := makeGPUReq(clk, "pool-part-fault", "inc-01", "runner-a", "root-a", "swarm-a", "inv-pf-a1", 1, 30*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
		subA1, err := svc.Submit(ctx, reqA1)
		if err != nil || subA1.Grant == nil {
			t.Fatalf("Submit A1: %+v err=%v", subA1, err)
		}
		authorizeAndRun(t, ctx, svc, clk, *subA1.Grant)
		if _, err := svc.Cancel(ctx, reqA1.Key.Authority, reqA1.Key, contract.ReasonSponsorRevoked); err != nil {
			t.Fatalf("Cancel A1: %v", err)
		}
		clk.Advance(45 * time.Second)

		// Pre-commit fault during partial-draining A100[1] admission rolls back cleanly.
		failBefore = true
		reqA2 := makeGPUReq(clk, "pool-part-fault", "inc-01", "runner-b", "root-b", "swarm-b", "inv-pf-a2", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920})
		if _, err := svc.Submit(ctx, reqA2); !errors.Is(err, ErrStorageFailure) {
			t.Fatalf("expected ErrStorageFailure on pre-commit fault, got %v", err)
		}
		failBefore = false
		sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})
		if _, err := svc.Reconcile(ctx, sup); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}

		// Reconcile recovery admits reqA2 onto A100[1] (VisibleDevices=[5]); now inject a
		// post-commit fault on L4[0] while A100[0] stays quarantined and verify idempotent retry.
		recA2, _, _ := svc.GetExecution(ctx, reqA2.Key)
		if recA2.State != contract.ExecHeld || recA2.Grant == nil || !slices.Equal(recA2.Grant.VisibleDevices, []int64{5}) {
			t.Fatalf("expected reqA2 admitted on A100[1] (VisibleDevices=[5]) after reconcile, got %+v", recA2)
		}

		failAfter = true
		reqL1 := makeGPUReq(clk, "pool-part-fault", "inc-01", "runner-b", "root-b", "swarm-b", "inv-pf-l1", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		if _, err := svc.Submit(ctx, reqL1); !errors.Is(err, ErrStorageFailure) {
			t.Fatalf("expected ErrStorageFailure on post-commit fault, got %v", err)
		}
		failAfter = false
		replayL1, err := svc.Submit(ctx, reqL1)
		if err != nil || replayL1.Status != contract.SubmitExisting || replayL1.Grant == nil || !slices.Equal(replayL1.Grant.VisibleDevices, []int64{1}) {
			t.Fatalf("expected idempotent retry of L4[0] (VisibleDevices=[1]), got %+v err=%v", replayL1, err)
		}

		// Pre-seed a terminal reservation in Fabrica while unsettled A100[0] drains -> ErrTerminalReplay MUST trigger!
		reqTerm := makeGPUReq(clk, "pool-part-fault", "inc-01", "runner-c", "root-c", "swarm-c", "inv-pf-term", 1, 60*time.Second,
			contract.AcceleratorReq{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576})
		termCanon, err := reqTerm.Key.CanonicalKey()
		if err != nil {
			t.Fatalf("CanonicalKey: %v", err)
		}
		svc.mu.Lock()
		staged, err := svc.stageSchedulerLocked()
		if err != nil {
			svc.mu.Unlock()
			t.Fatalf("stageSchedulerLocked: %v", err)
		}
		seedRes, err := staged.Reserve(fabrica.ReserveRequest{
			RequestID:       termCanon,
			Owner:           reqTerm.Key.Authority.RootSwarmID,
			CPUMilli:        reqTerm.Vector.CPUMilli,
			MemoryMiB:       reqTerm.Vector.MemoryMiB,
			Accelerators:    contractAccelReqsToFabrica(reqTerm.Vector.Accelerators),
			TTL:             60 * time.Second,
			AllowedMachines: []string{"pool-part-fault"},
		})
		if err != nil {
			svc.mu.Unlock()
			t.Fatalf("seed Reserve: %v", err)
		}
		if _, err := staged.ReleaseFenced(seedRes.ID, seedRes.FenceToken); err != nil {
			svc.mu.Unlock()
			t.Fatalf("seed ReleaseFenced: %v", err)
		}
		b, _ := json.Marshal(staged.ExportState())
		svc.sched = staged
		svc.meta.FabricaStateJSON = string(b)
		svc.mu.Unlock()

		termSub, err := svc.Submit(ctx, reqTerm)
		if !errors.Is(err, ErrTerminalReplay) || !errors.Is(err, contract.ErrStaleAuthority) || termSub.Grant != nil {
			t.Fatalf("expected ErrTerminalReplay with non-empty unsettled holds, got %+v err=%v", termSub, err)
		}
	})
}
