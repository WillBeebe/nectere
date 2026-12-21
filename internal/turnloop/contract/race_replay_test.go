package contract

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestFakeClockSuspendJumpAndRebootInvalidation(t *testing.T) {
	base := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	clk := NewFakeClock(base, "boot-01")
	fixtures, err := BuildCanonicalGoldenFixtures()
	if err != nil {
		t.Fatalf("BuildCanonicalGoldenFixtures: %v", err)
	}
	grant := fixtures.RaceAndReplay.InitialGrantA
	grant.BootID = "boot-01"

	// Valid before deadlines.
	if err := grant.CheckStartWindow(clk.NowUTC(), clk.BootID(), clk.BootElapsed()); err != nil {
		t.Fatalf("grant should be valid at start: %v", err)
	}

	// Backward UTC wall-clock jump does NOT defeat boot-scoped suspend expiry.
	clk.JumpUTC(-30 * time.Minute)
	clk.AdvanceSuspend(2 * time.Minute) // bootElapsed = 2m1s > StartByBoot (1m1s)
	if err := grant.CheckStartWindow(clk.NowUTC(), clk.BootID(), clk.BootElapsed()); !errors.Is(err, ErrStaleAuthority) {
		t.Fatalf("boot-scoped suspend expiry should reject even after backward UTC jump, got %v", err)
	}

	// Host reboot changes BootID and invalidates all grants from boot-01.
	clk2 := NewFakeClock(base, "boot-01")
	clk2.Reboot("boot-02", base.Add(10*time.Second))
	if err := grant.CheckStartWindow(clk2.NowUTC(), clk2.BootID(), clk2.BootElapsed()); !errors.Is(err, ErrRebootInvalidated) {
		t.Fatalf("reboot must invalidate prior grant with ErrRebootInvalidated, got %v", err)
	}
}

func TestInterruptionOnBothSidesOfAuthorizeStartVisibilityBoundary(t *testing.T) {
	ctx := context.Background()
	fixtures, err := BuildCanonicalGoldenFixtures()
	if err != nil {
		t.Fatalf("BuildCanonicalGoldenFixtures: %v", err)
	}
	baseGrant := fixtures.RaceAndReplay.InitialGrantA
	baseUTC := fixtures.RaceAndReplay.RunnerARequest.HardStopUTC.Add(-5 * time.Minute)

	t.Run("interrupt_before_authorize_start_epoch_bump", func(t *testing.T) {
		clk := NewFakeClock(baseUTC, baseGrant.BootID)
		gate := NewFakeLaunchGate(clk, 1)
		sup := NewFakeSupervisor(clk, SupervisorFaults{})

		if err := gate.RegisterGrant(baseGrant); err != nil {
			t.Fatalf("RegisterGrant: %v", err)
		}
		scope, err := sup.PrepareScope(ctx, baseGrant)
		if err != nil {
			t.Fatalf("PrepareScope: %v", err)
		}
		// Interruption BEFORE AuthorizeStart: owner crashes and restarts at epoch 2.
		if err := gate.AdvanceOwnerEpoch(2); err != nil {
			t.Fatalf("AdvanceOwnerEpoch: %v", err)
		}
		// Supervisor's delayed TryConsumeStart under epoch 1 MUST fail.
		_, err = gate.TryConsumeStart(ctx, StartAuthorizationRequest{
			Caller: CallerSupervisor, Key: baseGrant.Key, OwnerEpoch: 1,
			ReservationID: baseGrant.ReservationID, FenceToken: baseGrant.FenceToken,
			ScopeName: baseGrant.ScopeName, BootID: baseGrant.BootID,
		})
		if !errors.Is(err, ErrStaleAuthority) {
			t.Fatalf("expected ErrStaleAuthority after epoch bump, got %v", err)
		}
		// Recovery seals and drains prepared scope, leaving one consistent closed no-start state.
		ev, err := sup.SealAndDrain(ctx, scope, TerminationRevoked)
		if err != nil || !ev.ProvesSafeReuse() {
			t.Fatalf("SealAndDrain should prove safe reuse: ev=%+v err=%v", ev, err)
		}
		if err := ValidateExecutionTransition(ExecHeld, ExecClosed, TransitionEvidence{GateSealed: ev.LaunchGateSealed, ScopeEmpty: ev.ScopeEmpty}); err != nil {
			t.Fatalf("ExecHeld -> ExecClosed should succeed after sealed no-start: %v", err)
		}
		if got := sup.LaunchCount(baseGrant.Key); got != 0 {
			t.Fatalf("expected 0 physical launches, got %d", got)
		}
	})

	t.Run("interrupt_after_authorize_start_before_process_launch", func(t *testing.T) {
		clk := NewFakeClock(baseUTC, baseGrant.BootID)
		gate := NewFakeLaunchGate(clk, 1)
		sup := NewFakeSupervisor(clk, SupervisorFaults{CrashBeforeLaunch: true})

		if err := gate.RegisterGrant(baseGrant); err != nil {
			t.Fatalf("RegisterGrant: %v", err)
		}
		scope, err := sup.PrepareScope(ctx, baseGrant)
		if err != nil {
			t.Fatalf("PrepareScope: %v", err)
		}
		auth, err := gate.TryConsumeStart(ctx, StartAuthorizationRequest{
			Caller: CallerSupervisor, Key: baseGrant.Key, OwnerEpoch: 1,
			ReservationID: baseGrant.ReservationID, FenceToken: baseGrant.FenceToken,
			ScopeName: baseGrant.ScopeName, BootID: baseGrant.BootID,
		})
		if err != nil || !auth.Authorized {
			t.Fatalf("TryConsumeStart: %v", err)
		}
		// Crash right after AuthorizeStart before OS spawn.
		if _, err := sup.Launch(ctx, scope, auth); !errors.Is(err, ErrOwnerUnavailable) {
			t.Fatalf("expected simulated CrashBeforeLaunch, got %v", err)
		}
		// Replaying the same one-time auth token must be rejected.
		sup.SetFaults(SupervisorFaults{})
		if _, err := sup.Launch(ctx, scope, auth); !errors.Is(err, ErrLaunchGateSealed) {
			t.Fatalf("replayed nonce after crash must fail with ErrLaunchGateSealed, got %v", err)
		}
		// Recovery seals gate and confirms empty scope.
		ev, err := sup.SealAndDrain(ctx, scope, TerminationNoStart)
		if err != nil || !ev.ProvesSafeReuse() || sup.LaunchCount(baseGrant.Key) != 0 {
			t.Fatalf("recovery inconsistent: ev=%+v err=%v launches=%d", ev, err, sup.LaunchCount(baseGrant.Key))
		}
	})

	t.Run("interrupt_after_launch_before_ack_and_escaped_cleanup_quarantine", func(t *testing.T) {
		clk := NewFakeClock(baseUTC, baseGrant.BootID)
		gate := NewFakeLaunchGate(clk, 1)
		sup := NewFakeSupervisor(clk, SupervisorFaults{CrashAfterLaunchBeforeAck: true})

		if err := gate.RegisterGrant(baseGrant); err != nil {
			t.Fatalf("RegisterGrant: %v", err)
		}
		scope, err := sup.PrepareScope(ctx, baseGrant)
		if err != nil {
			t.Fatalf("PrepareScope: %v", err)
		}
		auth, err := gate.TryConsumeStart(ctx, StartAuthorizationRequest{
			Caller: CallerSupervisor, Key: baseGrant.Key, OwnerEpoch: 1,
			ReservationID: baseGrant.ReservationID, FenceToken: baseGrant.FenceToken,
			ScopeName: baseGrant.ScopeName, BootID: baseGrant.BootID,
		})
		if err != nil {
			t.Fatalf("TryConsumeStart: %v", err)
		}
		res, err := sup.Launch(ctx, scope, auth)
		if !errors.Is(err, ErrOwnerUnavailable) || !res.Started || res.TerminationReason != TerminationResultUnknown {
			t.Fatalf("expected started + result_unknown crash, got res=%+v err=%v", res, err)
		}
		// Recovery inspects scope and sees live running process.
		insp, err := sup.InspectScope(ctx, scope.ScopeName)
		if err != nil || !insp.Active || insp.RemainingProcs != 1 {
			t.Fatalf("expected active scope on recovery inspect, got %+v err=%v", insp, err)
		}
		// Simulate escaped process during drain -> must quarantine, NEVER close!
		sup.SetFaults(SupervisorFaults{EscapeCleanupProcs: 2})
		evEscaped, drainErr := sup.SealAndDrain(ctx, scope, TerminationResultUnknown)
		if !errors.Is(drainErr, ErrScopeNotEmpty) || evEscaped.ProvesSafeReuse() {
			t.Fatalf("escaped cleanup must return ErrScopeNotEmpty, got ev=%+v err=%v", evEscaped, drainErr)
		}
		if err := ValidateExecutionTransition(ExecDraining, ExecClosed, TransitionEvidence{GateSealed: evEscaped.LaunchGateSealed, ScopeEmpty: evEscaped.ScopeEmpty}); !errors.Is(err, ErrScopeNotEmpty) {
			t.Fatalf("closing with escaped procs must fail, got %v", err)
		}
		if err := ValidateExecutionTransition(ExecDraining, ExecQuarantined, TransitionEvidence{UnresolvedHold: true}); err != nil {
			t.Fatalf("transition to quarantined should succeed: %v", err)
		}

		// Once operator/watchdog resolves escaped processes, reconciliation closes cleanly.
		sup.SetFaults(SupervisorFaults{EscapeCleanupProcs: 0})
		evClean, err := sup.SealAndDrain(ctx, scope, TerminationResultUnknown)
		if err != nil || !evClean.ProvesSafeReuse() {
			t.Fatalf("final reconciliation drain failed: ev=%+v err=%v", evClean, err)
		}
		if err := ValidateExecutionTransition(ExecQuarantined, ExecClosed, TransitionEvidence{GateSealed: evClean.LaunchGateSealed, ScopeEmpty: evClean.ScopeEmpty}); err != nil {
			t.Fatalf("quarantined -> closed should succeed once scope empty: %v", err)
		}
		if got := sup.LaunchCount(baseGrant.Key); got != 1 {
			t.Fatalf("expected at-most-once launch count=1, got %d", got)
		}
	})
}

func TestConcurrentCancelVsStartRace(t *testing.T) {
	ctx := context.Background()
	fixtures, err := BuildCanonicalGoldenFixtures()
	if err != nil {
		t.Fatalf("BuildCanonicalGoldenFixtures: %v", err)
	}
	baseUTC := fixtures.RaceAndReplay.RunnerARequest.HardStopUTC.Add(-5 * time.Minute)
	baseGrant := fixtures.RaceAndReplay.InitialGrantA

	for iter := 0; iter < 64; iter++ {
		clk := NewFakeClock(baseUTC, baseGrant.BootID)
		gate := NewFakeLaunchGate(clk, 1)

		g := baseGrant
		g.Key.Attempt = uint64(iter + 1)
		g.ReservationID = fmt.Sprintf("res-race-%03d", iter)
		g.ScopeName = fmt.Sprintf("nectere-lease-%032x.service", iter+1)

		startBarrier := make(chan struct{})
		sup := NewFakeSupervisor(clk, SupervisorFaults{
			OnBeforeLaunch: func(PreparedScope) {
				<-startBarrier
			},
		})
		if err := gate.RegisterGrant(g); err != nil {
			t.Fatalf("iter %d RegisterGrant: %v", iter, err)
		}
		scope, err := sup.PrepareScope(ctx, g)
		if err != nil {
			t.Fatalf("iter %d PrepareScope: %v", iter, err)
		}

		var wg sync.WaitGroup
		wg.Add(2)

		var launchStarted bool
		go func() {
			defer wg.Done()
			auth, authErr := gate.TryConsumeStart(ctx, StartAuthorizationRequest{
				Caller: CallerSupervisor, Key: g.Key, OwnerEpoch: 1,
				ReservationID: g.ReservationID, FenceToken: g.FenceToken,
				ScopeName: g.ScopeName, BootID: g.BootID,
			})
			if authErr != nil {
				return
			}
			res, launchErr := sup.Launch(ctx, scope, auth)
			if launchErr == nil && res.Started {
				launchStarted = true
			}
		}()

		var cancelSealed bool
		go func() {
			defer wg.Done()
			close(startBarrier)
			sealed, _, cancelErr := gate.CancelOrSeal(ctx, g.Key, TerminationCancelled)
			if cancelErr == nil {
				cancelSealed = sealed
			}
			_, _ = sup.SealAndDrain(ctx, scope, TerminationCancelled)
		}()

		wg.Wait()
		if !cancelSealed {
			t.Fatalf("iter %d: cancel did not seal gate", iter)
		}
		launches := sup.LaunchCount(g.Key)
		if launches > 1 {
			t.Fatalf("iter %d: duplicate launch detected (%d)", iter, launches)
		}
		if launchStarted && launches != 1 {
			t.Fatalf("iter %d: inconsistent launch count %d when launchStarted=true", iter, launches)
		}
		// Scope must be empty and sealed after drain.
		ev, err := sup.SealAndDrain(ctx, scope, TerminationCancelled)
		if err != nil || !ev.ProvesSafeReuse() {
			t.Fatalf("iter %d: post-race drain not empty: ev=%+v err=%v", iter, ev, err)
		}
	}
}

func TestNonSupervisorCannotConsumeStartAndOrphanScopeDetected(t *testing.T) {
	ctx := context.Background()
	fixtures, err := BuildCanonicalGoldenFixtures()
	if err != nil {
		t.Fatalf("BuildCanonicalGoldenFixtures: %v", err)
	}
	g := fixtures.RaceAndReplay.InitialGrantA
	clk := NewFakeClock(fixtures.RaceAndReplay.RunnerARequest.HardStopUTC.Add(-5*time.Minute), g.BootID)
	gate := NewFakeLaunchGate(clk, 1)
	if err := gate.RegisterGrant(g); err != nil {
		t.Fatalf("RegisterGrant: %v", err)
	}
	// Runner attempting to consume_start directly must be denied.
	if _, err := gate.TryConsumeStart(ctx, StartAuthorizationRequest{
		Caller: CallerRunner, Key: g.Key, OwnerEpoch: 1,
		ReservationID: g.ReservationID, FenceToken: g.FenceToken,
		ScopeName: g.ScopeName, BootID: g.BootID,
	}); !errors.Is(err, ErrAuthorityDenied) {
		t.Fatalf("runner consume_start must fail with ErrAuthorityDenied, got %v", err)
	}

	// Orphan scope enumeration detects unknown owner.
	sup := NewFakeSupervisor(clk, SupervisorFaults{})
	sup.InjectUnrecognizedScope("nectere-lease-ffffffffffffffffffffffffffffffff.service", g.BootID, 1)
	list, err := sup.EnumerateScopes(ctx, g.Key.Authority.PoolID)
	if err != nil || len(list) != 1 || list[0].OwnerKnown {
		t.Fatalf("expected 1 unknown-owner orphan scope, got %+v err=%v", list, err)
	}
}
