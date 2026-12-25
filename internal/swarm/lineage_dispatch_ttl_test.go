package swarm

import (
	"slices"
	"testing"
	"time"
)

func TestCheckChildSwarmTTLs_PausedWaitForSwarmSurvivesIdleTTL(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	h := newFastHarness(t, withStoppedPromptSupervisor(), withClock(t0))

	upstream := h.initSwarm("conv-ttl-upstream", "Upstream", "Long-running upstream swarm")
	s0, _, _, _ := setupLineageRoot(h, "conv-ttl-paused-root", "TTL Paused Root", "Test paused wait_for child TTL", "ttl/**", func(r *InitSwarmRequest) {
		r.Recursion = &RecursionPolicy{AllowParallelBranch: true, IdleTTLSeconds: 60}
	})

	pausedChild := s0.sprout("w1", "t1", "Paused WaitFor Child", func(r *InitSwarmRequest) {
		r.IdleTTLSeconds = 60
	})
	idleChild := s0.sprout("w1", "t1", "Unpaused Idle Child", func(r *InitSwarmRequest) {
		r.IdleTTLSeconds = 60
	})

	waitSt, err := h.mgr.RegisterWaitForSwarms(pausedChild.id, pausedChild.coordConv, []string{upstream.id})
	if err != nil {
		t.Fatalf("RegisterWaitForSwarms(pausedChild): %v", err)
	}
	wantEq(t, waitSt.Status, WaitQueueStatusWaiting, "pausedChild should be waiting on upstream")
	wantTrue(t, pausedChild.state().Paused, "pausedChild should be paused while waiting on upstream")

	// Seed idle tracking baseline at t0, then advance well past IdleTTLSeconds:
	// unpaused idleChild expires, pausedChild survives.
	wantEq(t, len(h.mgr.CheckChildSwarmTTLs(h.ctx, h.now())), 0, "baseline at t0")
	h.advance(120 * time.Second)
	pruned := h.mgr.CheckChildSwarmTTLs(h.ctx, h.now())
	wantTrue(t, slices.Contains(pruned, idleChild.id), "expected unpaused idleChild to expire, pruned=%v", pruned)
	wantTrue(t, !slices.Contains(pruned, pausedChild.id), "expected pausedChild to survive past IdleTTLSeconds, pruned=%v", pruned)

	idleSnap := idleChild.state()
	wantTrue(t, idleSnap.Status == SwarmStatusPruned && idleSnap.PruneReason == "idle_ttl_expired", "idleChild=%+v", idleSnap)

	pausedSnap := pausedChild.state()
	wantEq(t, pausedSnap.Status, SwarmStatusActive, "pausedChild should remain active")
	wantTrue(t, pausedSnap.Paused, "pausedChild should remain paused")

	// Completing upstream unpauses pausedChild; subsequent idle period past IdleTTLSeconds expires it.
	upstream.finish(SwarmStatusCompleted, true)
	wantTrue(t, !pausedChild.state().Paused, "pausedChild should unpause after upstream completes")

	wantEq(t, len(h.mgr.CheckChildSwarmTTLs(h.ctx, h.now())), 0, "not expired immediately upon unpause")
	h.advance(65 * time.Second)
	prunedAfter := h.mgr.CheckChildSwarmTTLs(h.ctx, h.now())
	wantTrue(t, slices.Contains(prunedAfter, pausedChild.id), "expected unpaused pausedChild to expire after idle TTL, pruned=%v", prunedAfter)

	finalSnap := pausedChild.state()
	wantTrue(t, finalSnap.Status == SwarmStatusPruned && finalSnap.PruneReason == "idle_ttl_expired", "pausedChild=%+v", finalSnap)
}
