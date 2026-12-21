//go:build linux

package compute

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
)

func TestIsolatedRunnerProbesBeforeAdvertising(t *testing.T) {
	spec := testSpec(t, []string{"/bin/echo", "ok"})
	origProbe := linuxProbeFn
	t.Cleanup(func() { linuxProbeFn = origProbe })

	var probed leaseworker.Spec
	linuxProbeFn = func(_ context.Context, s leaseworker.Spec) error {
		probed = s
		return errors.New("cgroup cpu controller not delegated")
	}
	if _, err := NewRunner(spec, Isolated, t.TempDir()); err == nil {
		t.Fatal("NewRunner returned isolated runner despite failed probe")
	}
	if probed.Digest(probed.Workspace) != spec.Digest(spec.Workspace) {
		t.Fatal("probe did not receive exact operator spec")
	}

	linuxProbeFn = func(_ context.Context, s leaseworker.Spec) error {
		probed = s
		return nil
	}
	r, err := NewRunner(spec, Isolated, t.TempDir())
	if err != nil || r == nil {
		t.Fatalf("NewRunner failed after passing probe: %v", err)
	}
}

func TestLinuxNewRunnerRejectsCooperative(t *testing.T) {
	spec := testSpec(t, []string{"/bin/echo", "ok"})
	if _, err := NewRunner(spec, Cooperative, t.TempDir()); err == nil {
		t.Fatal("NewRunner(Cooperative) succeeded on Linux; must require linux-isolated")
	}
}

func TestIsolatedRunnerHonorsPreRecordedUnitAndLimits(t *testing.T) {
	spec := testSpec(t, []string{"/bin/echo", "ok"})
	origProbe := linuxProbeFn
	origRun := linuxRunUnitFn
	origStop := linuxStopUnitFn
	t.Cleanup(func() {
		linuxProbeFn = origProbe
		linuxRunUnitFn = origRun
		linuxStopUnitFn = origStop
	})

	linuxProbeFn = func(context.Context, leaseworker.Spec) error { return nil }

	var gotUnit, gotWorkspace string
	var gotSpec leaseworker.Spec
	var runCalled bool
	var stopErr error
	linuxRunUnitFn = func(_ context.Context, unit string, s leaseworker.Spec, ws string, _ time.Time) (string, error) {
		runCalled = true
		gotUnit = unit
		gotSpec = s
		gotWorkspace = ws
		return "isolated-ok\n", nil
	}
	linuxStopUnitFn = func(_ context.Context, unit string) error {
		if unit != testUnitA {
			return errors.New("unexpected unit")
		}
		return stopErr
	}

	r, err := NewRunner(spec, Isolated, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// Reject mismatched isolation or digest without invoking RunUnit.
	bad := testDecision(spec, Cooperative, testUnitA, time.Now().Add(10*time.Second))
	if _, err := r.Run(context.Background(), bad); err == nil {
		t.Fatal("isolated runner accepted cooperative job")
	}
	if runCalled {
		t.Fatal("RunUnit called for rejected job")
	}

	good := testDecision(spec, Isolated, testUnitA, time.Now().Add(10*time.Second))
	out, err := r.Run(context.Background(), good)
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if string(out) != "isolated-ok\n" {
		t.Fatalf("stdout = %q, want %q", string(out), "isolated-ok\n")
	}
	if gotUnit != testUnitA || gotWorkspace != spec.Workspace || gotSpec.Digest(gotSpec.Workspace) != spec.Digest(spec.Workspace) {
		t.Fatalf("RunUnit received wrong args: unit=%q ws=%q", gotUnit, gotWorkspace)
	}
	if err := r.Stop(context.Background(), testUnitA); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	// Stop must fail closed when StopUnit fails (mutating stopErr read by the
	// closure captured at NewRunner construction).
	stopErr = errors.New("cgroup still populated")
	if err := r.Stop(context.Background(), testUnitA); err == nil {
		t.Fatal("Stop returned nil despite StopUnit failure")
	}
}

func TestIsolatedRunnerSerializesStopWithDelayedLaunch(t *testing.T) {
	spec := testSpec(t, []string{"/bin/echo", "ok"})
	origProbe := linuxProbeFn
	origRun := linuxRunUnitFn
	origStop := linuxStopUnitFn
	t.Cleanup(func() {
		linuxProbeFn = origProbe
		linuxRunUnitFn = origRun
		linuxStopUnitFn = origStop
	})
	linuxProbeFn = func(context.Context, leaseworker.Spec) error { return nil }

	t.Run("stop_waits_for_and_cancels_in_flight_launch", func(t *testing.T) {
		entered := make(chan struct{})
		releaseExit := make(chan struct{})
		var runExited atomic.Bool
		var stopSawExited atomic.Bool

		linuxRunUnitFn = func(ctx context.Context, _ string, _ leaseworker.Spec, _ string, _ time.Time) (string, error) {
			close(entered)
			<-ctx.Done()
			<-releaseExit
			runExited.Store(true)
			return "", ctx.Err()
		}
		linuxStopUnitFn = func(_ context.Context, _ string) error {
			stopSawExited.Store(runExited.Load())
			return nil
		}

		r, err := NewRunner(spec, Isolated, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		d := testDecision(spec, Isolated, testUnitA, time.Now().Add(10*time.Second))
		runDone := make(chan error, 1)
		go func() {
			_, err := r.Run(context.Background(), d)
			runDone <- err
		}()
		<-entered

		stopDone := make(chan error, 1)
		go func() {
			stopDone <- r.Stop(context.Background(), testUnitA)
		}()

		// Stop must NOT return before the in-flight Run exits.
		select {
		case err := <-stopDone:
			t.Fatalf("Stop returned prematurely while Run was still in flight: %v", err)
		case <-time.After(40 * time.Millisecond):
		}

		close(releaseExit)
		if err := <-runDone; !errors.Is(err, context.Canceled) {
			t.Fatalf("expected Run to observe cancellation from Stop, got %v", err)
		}
		if err := <-stopDone; err != nil {
			t.Fatalf("Stop failed: %v", err)
		}
		if !stopSawExited.Load() {
			t.Fatal("StopUnit ran before in-flight Run exited")
		}
	})

	t.Run("stop_blocks_subsequent_delayed_run", func(t *testing.T) {
		var runCalled atomic.Bool
		linuxRunUnitFn = func(context.Context, string, leaseworker.Spec, string, time.Time) (string, error) {
			runCalled.Store(true)
			return "should-not-run", nil
		}
		linuxStopUnitFn = func(context.Context, string) error { return nil }

		r, err := NewRunner(spec, Isolated, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Stop(context.Background(), testUnitB); err != nil {
			t.Fatalf("Stop failed: %v", err)
		}
		d := testDecision(spec, Isolated, testUnitB, time.Now().Add(10*time.Second))
		if _, err := r.Run(context.Background(), d); err == nil {
			t.Fatal("delayed Run succeeded after Stop already returned nil")
		}
		if runCalled.Load() {
			t.Fatal("RunUnit invoked after unit was stopped")
		}
	})

	t.Run("stop_fails_closed_if_in_flight_run_ignores_cancel", func(t *testing.T) {
		entered := make(chan struct{})
		unblock := make(chan struct{})
		var stopCalled atomic.Bool

		linuxRunUnitFn = func(context.Context, string, leaseworker.Spec, string, time.Time) (string, error) {
			close(entered)
			<-unblock
			return "", errors.New("unblocked")
		}
		linuxStopUnitFn = func(context.Context, string) error {
			stopCalled.Store(true)
			return nil
		}

		r, err := NewRunner(spec, Isolated, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		d := testDecision(spec, Isolated, testUnitA, time.Now().Add(10*time.Second))
		runDone := make(chan error, 1)
		go func() {
			_, err := r.Run(context.Background(), d)
			runDone <- err
		}()
		<-entered

		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()
		if err := r.Stop(ctx, testUnitA); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded while Run stayed blocked, got %v", err)
		}
		if stopCalled.Load() {
			t.Fatal("StopUnit should not run while in-flight Run is still active")
		}
		close(unblock)
		<-runDone
	})
}
