package commons

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestTwoRunnersOverLocalUnixSocketRPC(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	rr := fixtures.RaceAndReplay
	baseUTC := rr.RunnerARequest.HardStopUTC.Add(-5 * time.Minute)
	clk := contract.NewFakeClock(baseUTC, rr.InitialGrantA.BootID)

	tmp := t.TempDir()
	cfg := Config{
		DBPath:          filepath.Join(tmp, "pool.sqlite"),
		PoolID:          rr.PoolEnvelope.PoolID,
		PoolIncarnation: rr.PoolEnvelope.PoolIncarnation,
		OperatorCaps:    rr.PoolEnvelope.OperatorCaps,
		ParentLimits:    rr.PoolEnvelope.ParentLimits,
		EnforcementMode: contract.EnforcementTestDouble,
		HostOS:          "linux",
		Clock:           clk,
	}
	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()

	sockPath := filepath.Join(tmp, "commons.sock")
	srv, err := ListenLocal(sockPath, svc, nil)
	if err != nil {
		t.Fatalf("ListenLocal: %v", err)
	}
	defer srv.Close(ctx)

	fi, err := os.Stat(sockPath)
	if err != nil {
		t.Fatalf("stat socket: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 private socket mode, got %o", fi.Mode().Perm())
	}

	runnerA := DialLocalClient(sockPath, contract.CallerRunner, "runner-a")
	runnerB := DialLocalClient(sockPath, contract.CallerRunner, "runner-b")
	supClient := DialLocalClient(sockPath, contract.CallerSupervisor, "")
	observer := DialLocalClient(sockPath, contract.CallerObserver, "")
	defer runnerA.CloseIdleConnections()
	defer runnerB.CloseIdleConnections()
	defer supClient.CloseIdleConnections()
	defer observer.CloseIdleConnections()

	// Observer can read Status but CANNOT Submit.
	if st, err := observer.Status(ctx); err != nil || st.PoolID != rr.PoolEnvelope.PoolID {
		t.Fatalf("observer Status failed: %+v err=%v", st, err)
	}
	if _, err := observer.Submit(ctx, rr.RunnerARequest); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("observer Submit must fail with ErrAuthorityDenied, got %v", err)
	}

	// Runner B cannot impersonate Runner A on Submit.
	if _, err := runnerB.Submit(ctx, rr.RunnerARequest); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("runner-b impersonating runner-a must fail with ErrAuthorityDenied, got %v", err)
	}

	// Both independent runners submit over the private local Unix socket.
	subA, err := runnerA.Submit(ctx, rr.RunnerARequest)
	if err != nil || subA.State != contract.ExecHeld || subA.Grant == nil {
		t.Fatalf("runnerA Submit failed: %+v err=%v", subA, err)
	}
	subB, err := runnerB.Submit(ctx, rr.RunnerBRequest)
	if err != nil || subB.State != contract.ExecHeld || subB.Grant == nil {
		t.Fatalf("runnerB Submit failed: %+v err=%v", subB, err)
	}

	// Runner A conflicting digest over RPC preserves ErrRequestConflict + SubmitDenied receipt.
	confRec, err := runnerA.Submit(ctx, rr.RunnerAConflictReq)
	if !errors.Is(err, contract.ErrRequestConflict) || confRec.Status != contract.SubmitDenied || confRec.Reason != contract.ReasonRequestConflict {
		t.Fatalf("expected RPC ErrRequestConflict, got %+v err=%v", confRec, err)
	}

	// Runner B cannot cancel Runner A's job (neither with its own authority nor
	// by self-asserting AuthBoundedLocalRun + AuthorizedBy: "pool_owner").
	if _, err := runnerB.Cancel(ctx, rr.RunnerBRequest.Key.Authority, rr.RunnerARequest.Key, contract.ReasonSponsorRevoked); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("cross-runner cancel must fail with ErrAuthorityDenied, got %v", err)
	}
	forgedPartialOwnerAuth := contract.CallerAuthority{
		PoolID:            rr.PoolEnvelope.PoolID,
		RunnerID:          "runner-b",
		OperatorPrincipal: rr.RunnerARequest.Key.Authority.OperatorPrincipal,
		AuthKind:          contract.AuthBoundedLocalRun,
		AuthorizedBy:      "pool_owner",
	}
	if _, err := runnerB.Cancel(ctx, forgedPartialOwnerAuth, rr.RunnerARequest.Key, contract.ReasonSponsorRevoked); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("forged partial pool_owner cancel over runner-b RPC must fail with ErrAuthorityDenied, got %v", err)
	}
	forgedValidOwnerAuth := rr.RunnerBRequest.Key.Authority
	forgedValidOwnerAuth.AuthorizedBy = "pool_owner"
	if _, err := runnerB.Cancel(ctx, forgedValidOwnerAuth, rr.RunnerARequest.Key, contract.ReasonSponsorRevoked); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("forged valid bounded_local_run pool_owner cancel over runner-b RPC must fail with ErrAuthorityDenied, got %v", err)
	}
	if _, err := svc.Cancel(ctx, forgedValidOwnerAuth, rr.RunnerARequest.Key, contract.ReasonSponsorRevoked); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("in-process forged bounded_local_run pool_owner cancel must fail with ErrAuthorityDenied, got %v", err)
	}
	if _, err := svc.CancelAsOwner(ctx, contract.CallerRunner, rr.RunnerARequest.Key, contract.ReasonSponsorRevoked); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("CancelAsOwner with CallerRunner must fail with ErrAuthorityDenied, got %v", err)
	}
	// Verify Runner A's held execution remained completely untouched and unsealed.
	recA, foundA, err := svc.GetExecution(ctx, rr.RunnerARequest.Key)
	if err != nil || !foundA || recA.State != contract.ExecHeld || recA.GateSealed {
		t.Fatalf("runner-a execution should remain held & unsealed after denied cross-runner cancels, got %+v err=%v", recA, err)
	}

	// Verify an authenticated CallerPoolOwner client CAN invoke owner cancellation
	// on an independent queued request without leaking privilege to runners.
	ownerClient := DialLocalClient(sockPath, contract.CallerPoolOwner, "")
	defer ownerClient.CloseIdleConnections()
	ownerCancelTarget := makeTaskReq(clk, rr.PoolEnvelope.PoolID, rr.PoolEnvelope.PoolIncarnation, "runner-a", "root-a", "swarm-a", "inv-owner-cancel", 1, 3000, 6144, 60*time.Second)
	subTarget, err := runnerA.Submit(ctx, ownerCancelTarget)
	if err != nil || subTarget.State != contract.ExecQueued {
		t.Fatalf("submit owner-cancel target: %+v err=%v", subTarget, err)
	}
	if cRec, err := ownerClient.Cancel(ctx, ownerCancelTarget.Key.Authority, ownerCancelTarget.Key, contract.ReasonSponsorRevoked); err != nil || cRec.State != contract.ExecClosed {
		t.Fatalf("authenticated CallerPoolOwner Cancel failed: %+v err=%v", cRec, err)
	}

	// Runner A cannot call AuthorizeStart (supervisor-only!).
	if _, err := runnerA.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
		Caller:        contract.CallerRunner,
		Key:           subA.Grant.Key,
		OwnerEpoch:    subA.Grant.OwnerEpoch,
		ReservationID: subA.Grant.ReservationID,
		FenceToken:    subA.Grant.FenceToken,
		ScopeName:     subA.Grant.ScopeName,
		BootID:        clk.BootID(),
	}); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("runner AuthorizeStart must fail with ErrAuthorityDenied, got %v", err)
	}

	// Supervisor drives both executions to completion over the Unix socket!
	sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{
		Usage: contract.ObservedResourceUsage{
			Known:         true,
			PeakCPUMilli:  900,
			PeakMemoryMiB: 1500,
			CPUDuration:   2 * time.Second,
			WallDuration:  3 * time.Second,
		},
	})
	for _, g := range []*contract.ComputeGrant{subA.Grant, subB.Grant} {
		sc, err := sup.PrepareScope(ctx, *g)
		if err != nil {
			t.Fatalf("PrepareScope: %v", err)
		}
		auth, err := supClient.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
			Caller:        contract.CallerSupervisor,
			Key:           g.Key,
			OwnerEpoch:    g.OwnerEpoch,
			ReservationID: g.ReservationID,
			FenceToken:    g.FenceToken,
			ScopeName:     g.ScopeName,
			BootID:        clk.BootID(),
		})
		if err != nil || !auth.Authorized {
			t.Fatalf("RPC AuthorizeStart: %+v err=%v", auth, err)
		}
		res, err := sup.Launch(ctx, sc, auth)
		if err != nil || !res.Started {
			t.Fatalf("Launch: %+v err=%v", res, err)
		}
		if err := supClient.ReportScopeState(ctx, contract.ScopeStateUpdate{
			Caller:        contract.CallerSupervisor,
			Key:           g.Key,
			OwnerEpoch:    g.OwnerEpoch,
			ReservationID: g.ReservationID,
			FenceToken:    g.FenceToken,
			ScopeName:     g.ScopeName,
			State:         contract.ExecRunning,
			Reason:        contract.ReasonOK,
			ObservedAtUTC: clk.NowUTC(),
		}); err != nil {
			t.Fatalf("RPC ReportScopeState running: %v", err)
		}
		clk.Advance(3 * time.Second)
		ev, err := sup.SealAndDrain(ctx, sc, res.TerminationReason)
		if err != nil {
			t.Fatalf("SealAndDrain: %v", err)
		}
		rcpt, err := supClient.CloseHold(ctx, contract.CloseHoldRequest{
			Caller:              contract.CallerSupervisor,
			Key:                 g.Key,
			OwnerEpoch:          g.OwnerEpoch,
			ReservationID:       g.ReservationID,
			FenceToken:          g.FenceToken,
			TerminationReason:   res.TerminationReason,
			Disposition:         contract.ReasonOK,
			Usage:               res.Usage,
			ScopeEvidence:       &ev,
			ExecutionReceiptRef: res.ExecutionReceiptRef,
		})
		if err != nil || rcpt.FinalState != contract.ExecClosed || !rcpt.TaskAcceptanceSeparate {
			t.Fatalf("RPC CloseHold failed: %+v err=%v", rcpt, err)
		}
	}

	// Verify Watch stream and final clean pool status.
	wb, err := runnerA.Watch(ctx, rr.PoolEnvelope.PoolID, 0)
	if err != nil || len(wb.Events) == 0 {
		t.Fatalf("RPC Watch failed: %+v err=%v", wb, err)
	}
	st, err := supClient.Status(ctx)
	if err != nil || st.HeldCount != 0 || st.RunningCount != 0 || st.Capacity.Free.CPUMilli != rr.PoolEnvelope.Effective.CPUMilli {
		t.Fatalf("expected fully reclaimed pool status, got %+v err=%v", st, err)
	}

	// Verify mismatched UID peer authorization rejects fail-closed.
	sockDeny := filepath.Join(tmp, "deny.sock")
	srvDeny, err := ListenLocal(sockDeny, svc, SameUIDPeerAuthorizer{AllowedUID: os.Getuid() + 1})
	if err != nil {
		t.Fatalf("ListenLocal deny: %v", err)
	}
	defer srvDeny.Close(ctx)
	badClient := DialLocalClient(sockDeny, contract.CallerObserver, "")
	defer badClient.CloseIdleConnections()
	if _, err := badClient.Status(ctx); !errors.Is(err, ErrPeerUnauthorized) || !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("expected ErrPeerUnauthorized on UID mismatch, got %v", err)
	}
}

func TestGoldenSixtyFourToTenElasticContraction(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	fx := fixtures.SixtyFourToTen
	clk := contract.NewFakeClock(fx.Steps[0].Demand.UpdatedAt, "boot-64-10")

	profDigest, err := fx.SlotProfile.CanonicalDigest()
	if err != nil {
		t.Fatalf("CanonicalDigest: %v", err)
	}
	cfg := Config{
		DBPath:          filepath.Join(t.TempDir(), "pool64.sqlite"),
		PoolID:          fx.PoolEnvelope.PoolID,
		PoolIncarnation: fx.PoolEnvelope.PoolIncarnation,
		OperatorCaps:    fx.PoolEnvelope.OperatorCaps,
		ParentLimits:    fx.PoolEnvelope.ParentLimits,
		EnforcementMode: contract.EnforcementTestDouble,
		HostOS:          "linux",
		Clock:           clk,
		Profiles:        map[string]contract.ResourceProfile{fx.SlotProfile.ProfileID: fx.SlotProfile},
	}
	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()
	sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})

	makeSlotReq := func(runner, swarm, inv string) contract.ExecutionRequest {
		r := makeTaskReq(clk, fx.PoolEnvelope.PoolID, fx.PoolEnvelope.PoolIncarnation, runner, swarm, swarm, inv, 1,
			fx.SlotProfile.Vector.CPUMilli, fx.SlotProfile.Vector.MemoryMiB, fx.SlotProfile.MaxRuntime)
		r.ProfileID = fx.SlotProfile.ProfileID
		r.ProfileRevision = fx.SlotProfile.ProfileRevision
		r.ProfileDigest = profDigest
		r.WorkClass = fx.SlotProfile.WorkClass
		return r
	}

	// Step 1: fill_pool_64
	out1, err := svc.PublishDemand(ctx, *fx.Steps[0].Demand)
	if err != nil || out1.Status != fx.Steps[0].ExpectedDemandStatus {
		t.Fatalf("step 1 PublishDemand: %+v err=%v", out1, err)
	}

	var swarmAGrants []contract.ComputeGrant
	var swarmAScopes []contract.PreparedScope
	for i := 0; i < 64; i++ {
		req := makeSlotReq("runner-a", "swarm-a", fmt.Sprintf("a-%02d", i))
		sub, err := svc.Submit(ctx, req)
		if err != nil || sub.State != contract.ExecHeld || sub.Grant == nil {
			t.Fatalf("submit swarm-a[%d]: %+v err=%v", i, sub, err)
		}
		sc, err := sup.PrepareScope(ctx, *sub.Grant)
		if err != nil {
			t.Fatalf("PrepareScope[%d]: %v", i, err)
		}
		auth, err := svc.AuthorizeStart(ctx, contract.StartAuthorizationRequest{
			Caller: contract.CallerSupervisor, Key: sub.Grant.Key, OwnerEpoch: sub.Grant.OwnerEpoch,
			ReservationID: sub.Grant.ReservationID, FenceToken: sub.Grant.FenceToken,
			ScopeName: sub.Grant.ScopeName, BootID: clk.BootID(),
		})
		if err != nil || !auth.Authorized {
			t.Fatalf("AuthorizeStart[%d]: %v", i, err)
		}
		if _, err := sup.Launch(ctx, sc, auth); err != nil {
			t.Fatalf("Launch[%d]: %v", i, err)
		}
		if err := svc.ReportScopeState(ctx, contract.ScopeStateUpdate{
			Caller: contract.CallerSupervisor, Key: sub.Grant.Key, OwnerEpoch: sub.Grant.OwnerEpoch,
			ReservationID: sub.Grant.ReservationID, FenceToken: sub.Grant.FenceToken,
			ScopeName: sub.Grant.ScopeName, State: contract.ExecRunning, Reason: contract.ReasonOK,
			ObservedAtUTC: clk.NowUTC(),
		}); err != nil {
			t.Fatalf("ReportScopeState[%d]: %v", i, err)
		}
		swarmAGrants = append(swarmAGrants, *sub.Grant)
		swarmAScopes = append(swarmAScopes, sc)
	}
	st1, _ := svc.Status(ctx)
	if st1.RunningCount != 64 || st1.DrainingCount != 0 {
		t.Fatalf("step 1 expected running=64 draining=0, got %+v", st1)
	}

	// Queue 54 waiting jobs from Swarm B (and 5 extra queued jobs from Swarm A that must NOT refill!).
	var swarmBKeys []contract.ExecutionKey
	for i := 0; i < 54; i++ {
		req := makeSlotReq("runner-b", "swarm-b", fmt.Sprintf("b-%02d", i))
		sub, err := svc.Submit(ctx, req)
		if err != nil || sub.State != contract.ExecQueued {
			t.Fatalf("queue swarm-b[%d]: %+v err=%v", i, sub, err)
		}
		swarmBKeys = append(swarmBKeys, req.Key)
	}
	for i := 0; i < 5; i++ {
		req := makeSlotReq("runner-a", "swarm-a", fmt.Sprintf("a-extra-%02d", i))
		if _, err := svc.Submit(ctx, req); err != nil {
			t.Fatalf("queue swarm-a extra[%d]: %v", i, err)
		}
	}

	// Step 2: contract_target_to_10 (DemandRev=2)
	clk.Advance(10 * time.Second)
	out2, err := svc.PublishDemand(ctx, *fx.Steps[1].Demand)
	if err != nil || out2.Status != fx.Steps[1].ExpectedDemandStatus {
		t.Fatalf("step 2 PublishDemand: %+v err=%v", out2, err)
	}
	st2, _ := svc.Status(ctx)
	if st2.RunningCount != 10 || st2.DrainingCount != 54 {
		t.Fatalf("step 2 expected running=10 draining=54, got running=%d draining=%d", st2.RunningCount, st2.DrainingCount)
	}

	// Step 3: drain_20_progressive_reuse (newest 20 of Swarm A's 54 draining jobs close).
	closeSwarmA := func(from, to int) {
		for i := from; i < to; i++ {
			g := swarmAGrants[i]
			ev, err := sup.SealAndDrain(ctx, swarmAScopes[i], contract.TerminationSucceeded)
			if err != nil {
				t.Fatalf("SealAndDrain[%d]: %v", i, err)
			}
			if _, err := svc.CloseHold(ctx, contract.CloseHoldRequest{
				Caller: contract.CallerSupervisor, Key: g.Key, OwnerEpoch: g.OwnerEpoch,
				ReservationID: g.ReservationID, FenceToken: g.FenceToken,
				TerminationReason: contract.TerminationSucceeded, Disposition: contract.ReasonOK,
				ScopeEvidence: &ev,
			}); err != nil {
				t.Fatalf("CloseHold[%d]: %v", i, err)
			}
		}
	}
	// Indices 10..63 are the 54 draining jobs (ordered newest-first during contraction).
	closeSwarmA(44, 64)

	countSwarmBHeld := func() int {
		n := 0
		for _, k := range swarmBKeys {
			rec, ok, err := svc.GetExecution(ctx, k)
			if err == nil && ok && rec.State == contract.ExecHeld {
				n++
			}
		}
		return n
	}
	st3, _ := svc.Status(ctx)
	if st3.RunningCount != 10 || st3.DrainingCount != 34 || countSwarmBHeld() != 20 {
		t.Fatalf("step 3 expected A running=10 draining=34 B held=20, got running=%d draining=%d B_held=%d",
			st3.RunningCount, st3.DrainingCount, countSwarmBHeld())
	}

	// Step 4: replay_stale_target_64_rejected (DemandRev=1)
	out4, err := svc.PublishDemand(ctx, *fx.Steps[3].Demand)
	if !errors.Is(err, contract.ErrStaleDemandRevision) || out4.Status != fx.Steps[3].ExpectedDemandStatus {
		t.Fatalf("step 4 expected stale_rejected + ErrStaleDemandRevision, got %+v err=%v", out4, err)
	}

	// Step 5: drain_remaining_34 -> Swarm B claims all 54 slots, Swarm A stays at 10!
	closeSwarmA(10, 44)
	st5, _ := svc.Status(ctx)
	if st5.RunningCount != 10 || st5.DrainingCount != 0 || countSwarmBHeld() != 54 {
		t.Fatalf("step 5 expected A running=10 draining=0 B held=54, got running=%d draining=%d B_held=%d",
			st5.RunningCount, st5.DrainingCount, countSwarmBHeld())
	}
}

func TestGoldenParkedReviewerNoFutureWithholdingAndWake(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	fx := fixtures.ParkedReviewer
	baseUTC := fx.WaitingLargeJob.HardStopUTC.Add(-10 * time.Minute)
	clk := contract.NewFakeClock(baseUTC, "boot-parked-01")

	cfg := Config{
		DBPath:          filepath.Join(t.TempDir(), "pool16.sqlite"),
		PoolID:          fx.PoolEnvelope.PoolID,
		PoolIncarnation: fx.PoolEnvelope.PoolIncarnation,
		OperatorCaps:    fx.PoolEnvelope.OperatorCaps,
		ParentLimits:    fx.PoolEnvelope.ParentLimits,
		EnforcementMode: contract.EnforcementTestDouble,
		HostOS:          "linux",
		Clock:           clk,
	}
	svc, err := Open(ctx, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()
	sup := contract.NewFakeSupervisor(clk, contract.SupervisorFaults{})

	// Incumbent occupies 12c / 28GiB, leaving 4c / 4GiB free.
	incReq := makeTaskReq(clk, fx.PoolEnvelope.PoolID, fx.PoolEnvelope.PoolIncarnation,
		"runner-inc", "swarm-inc", "swarm-inc", "inv-inc-1", 1,
		fx.IncumbentHeld[0].Vector.CPUMilli, fx.IncumbentHeld[0].Vector.MemoryMiB, 5*time.Minute)
	subInc, err := svc.Submit(ctx, incReq)
	if err != nil || subInc.State != contract.ExecHeld || subInc.Grant == nil {
		t.Fatalf("submit incumbent: %+v err=%v", subInc, err)
	}

	// Older 4c / 6GiB job waits on memory_mib.
	subLarge, err := svc.Submit(ctx, fx.WaitingLargeJob)
	if err != nil || subLarge.State != contract.ExecQueued || subLarge.Reason != contract.ReasonWaitingMemory {
		t.Fatalf("expected waiting_memory for 4c/6GiB job, got %+v err=%v", subLarge, err)
	}

	// Parked 2c / 4GiB independent reviewer MUST start immediately (no future withholding!).
	subRev, err := svc.Submit(ctx, fx.ParkedReviewerJob)
	if err != nil || subRev.State != contract.ExecHeld || subRev.Grant == nil {
		t.Fatalf("expected 2c/4GiB reviewer to admit immediately, got %+v err=%v", subRev, err)
	}

	// Start WaitForEvent watcher before releasing incumbent; verify zero-poll wakeup!
	cursor := subRev.EventCursor
	wakeCh := make(chan contract.WatchBatch, 1)
	go func() {
		wb, wErr := svc.WaitForEvent(ctx, fx.PoolEnvelope.PoolID, cursor)
		if wErr == nil {
			wakeCh <- wb
		}
	}()

	scInc, err := sup.PrepareScope(ctx, *subInc.Grant)
	if err != nil {
		t.Fatalf("PrepareScope incumbent: %v", err)
	}
	evInc, err := sup.SealAndDrain(ctx, scInc, contract.TerminationSucceeded)
	if err != nil {
		t.Fatalf("SealAndDrain incumbent: %v", err)
	}
	if _, err := svc.CloseHold(ctx, contract.CloseHoldRequest{
		Caller:            contract.CallerSupervisor,
		Key:               incReq.Key,
		OwnerEpoch:        subInc.Grant.OwnerEpoch,
		ReservationID:     subInc.Grant.ReservationID,
		FenceToken:        subInc.Grant.FenceToken,
		TerminationReason: contract.TerminationSucceeded,
		Disposition:       contract.ReasonOK,
		ScopeEvidence:     &evInc,
	}); err != nil {
		t.Fatalf("CloseHold incumbent: %v", err)
	}

	select {
	case wb := <-wakeCh:
		if len(wb.Events) == 0 {
			t.Fatalf("expected non-empty wake events")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("WaitForEvent did not wake on capacity release")
	}

	// Large 4c / 6GiB job must now be admitted automatically!
	largeRec, ok, err := svc.GetExecution(ctx, fx.WaitingLargeJob.Key)
	if err != nil || !ok || largeRec.State != contract.ExecHeld || largeRec.Grant == nil {
		t.Fatalf("expected waiting large job admitted after incumbent release, got %+v err=%v", largeRec, err)
	}
}
