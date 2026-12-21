package swarm

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWaitForBoardChange(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord", "Report delivery", "Wait for worker results")
	ls, err := h.mgr.getLiveShallow(f.id)
	if err != nil {
		t.Fatal(err)
	}
	initial := f.state().BoardSeq
	done := make(chan error, 1)
	go func() { done <- h.mgr.WaitForBoardChange(t.Context(), f.id, initial, time.Minute) }()
	waitUntil(t, time.Second, "board wait subscribed", func() bool {
		ls.mu.RLock()
		defer ls.mu.RUnlock()
		return ls.boardChanged != nil
	})
	f.post(RoleCoordinator, "Update for the coordinator")
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("board append did not wake the waiter")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := h.mgr.WaitForBoardChange(ctx, f.id, initial, time.Minute); err != nil {
		t.Fatalf("change before subscription was lost: %v", err)
	}
	current := f.state().BoardSeq
	start := time.Now()
	if err := h.mgr.WaitForBoardChange(ctx, f.id, current, 10*time.Millisecond); err != nil || time.Since(start) < 10*time.Millisecond {
		t.Fatalf("unchanged board should wait until timeout, elapsed=%v err=%v", time.Since(start), err)
	}
	canceled, cancelWait := context.WithCancel(t.Context())
	go func() { done <- h.mgr.WaitForBoardChange(canceled, f.id, current, time.Minute) }()
	cancelWait()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled board wait: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancelled board wait did not return")
	}
	for _, state := range []string{"paused", "finished"} {
		if state == "paused" {
			_, err = h.mgr.SetSwarmPaused(f.id, f.coordConv, true, "test")
		} else {
			_, err = h.mgr.SetSwarmPaused(f.id, f.coordConv, false, "test")
			if err == nil {
				_, err = h.mgr.FinishSwarm(f.id, f.coordConv, SwarmStatusCompleted)
			}
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := h.mgr.WaitForBoardChange(ctx, f.id, f.state().BoardSeq, time.Minute); err != nil {
			t.Fatalf("waiting on %s swarm: %v", state, err)
		}
	}
}
