package bootstrap

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func assertRecoveryState(t *testing.T, s *Stack, want mater.LifecycleState, releases int) {
	t.Helper()
	if s.recovery == nil {
		t.Fatal("no recovery adapter on live stack")
	}
	stats := s.recovery.Stats()
	if got := s.recovery.State(); got != want || stats.OwnerEpoch != 1 || stats.Releases != releases {
		t.Fatalf("recovery state=%v stats=%+v, want %v and %d releases", got, stats, want, releases)
	}
}

func TestRecoveryCanceledStartupDetachesAndCanRestart(t *testing.T) {
	dir := t.TempDir()
	sm := testSwarmManager(t, dir)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := Config{ReasoningOnly: true, DataDir: dir, Clock: testClock(t)}
	cfg.StartFaults = &StartFaultHooks{AfterTurnLoopBeforeVisible: func(context.Context) error {
		cancel()
		return nil
	}}
	if s, _, err := Start(ctx, sm, cfg); !errors.Is(err, context.Canceled) || s != nil || sm.TurnLoop() != nil {
		t.Fatalf("expected canceled startup without an attached controller, got stack=%v err=%v", s, err)
	}
	cfg.StartFaults = nil
	s, _, err := Start(t.Context(), sm, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertRecoveryState(t, s, mater.StateStopped, 1)
}

func TestReasoningStackMaterRecovery(t *testing.T) {
	for _, shutdown := range []string{"close", "rollback"} {
		t.Run(shutdown, func(t *testing.T) {
			dir := t.TempDir()
			sm := testSwarmManager(t, dir)
			startup, cancel := context.WithCancel(t.Context())
			s, _, err := Start(startup, sm, Config{ReasoningOnly: true, DataDir: dir, Clock: testClock(t)})
			cancel() // The startup caller does not own the long-lived runner.
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close(context.Background())
			assertRecoveryState(t, s, mater.StateReady, 0)

			// An empty store still gets a read on startup and each prompt hint.
			waitForRead := func(after int) {
				t.Helper()
				deadline := time.Now().Add(3 * time.Second)
				for s.recovery.Stats().PassesStarted <= after {
					if time.Now().After(deadline) {
						t.Fatalf("no prompt recovery after pass %d", after)
					}
					time.Sleep(time.Millisecond)
				}
			}
			waitForRead(0)
			before := s.recovery.Stats().PassesStarted
			if _, err := s.Recover(t.Context()); err != nil {
				t.Fatal(err)
			}
			waitForRead(before)
			before = s.recovery.Stats().PassesStarted
			if _, err := s.ObserveLogicalTurn(t.Context(), contract.TurnEvent{}); err == nil {
				t.Fatal("malformed event unexpectedly succeeded")
			}
			waitForRead(before)

			var wg sync.WaitGroup
			for range 4 {
				wg.Go(func() {
					for range 100 {
						s.recovery.Signal()
					}
				})
			}
			if shutdown == "rollback" {
				_, err = s.Rollback(t.Context())
			} else {
				err = s.Close(t.Context())
			}
			wg.Wait()
			if err != nil {
				t.Fatal(err)
			}
			assertRecoveryState(t, s, mater.StateStopped, 1)
			if err := s.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			assertRecoveryState(t, s, mater.StateStopped, 1)
		})
	}
}
