package swarm

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestProbeSilentReviewSlot_ObjectiveLSStateHandling(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	t0 := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond))

	f := h.initSwarm("coord-probe", "ProbeSilentReviewSlot", "Verify objective LS-backed probe outcomes", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
	})
	w1 := f.spawn("w1", RoleWorker, "pro")
	v1 := f.spawn("v1", RoleVerifier, "opus-high", parked)
	v2 := f.spawn("v2", RoleVerifier, "pro", parked)

	f.task("t1", "Dual-witness task", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name, v2.Name} })
	f.claim("t1", w1.Name)
	f.report("w1", "t1", "deliverable-probe-test")

	h.ls.waitSentContains(t, v1.ConversationID, "t1", 2*time.Second)
	h.ls.waitSentContains(t, v2.ConversationID, "t1", 2*time.Second)

	st0 := f.state()
	origGen := st0.Tasks["t1"].Generation
	v1Sent0 := len(h.ls.sentFor(v1.ConversationID))
	v2Sent0 := len(h.ls.sentFor(v2.ConversationID))
	w1Sent0 := len(h.ls.sentFor(w1.ConversationID))
	coordSent0 := len(h.ls.sentFor(f.coordConv))

	// 1. RUNNING reviewer: zero wakes, zero swaps, zero loss markers.
	h.ls.setStatus(v1.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	res, err := h.mgr.ProbeSilentReviewSlot(h.ctx, f.id, "t1", "slot-1", v1.Name, origGen, 1, "probe-running-1")
	noErr(t, err, "ProbeSilentReviewSlot(running)")
	wantEq(t, res.Action, "running_ok", "running reviewer must be left untouched")
	time.Sleep(30 * time.Millisecond)
	wantEq(t, len(h.ls.sentFor(v1.ConversationID)), v1Sent0, "zero wakes to running reviewer")
	wantEq(t, len(h.ls.sentFor(v2.ConversationID)), v2Sent0, "zero wakes to sibling reviewer")

	// 1b. LS RPC error: fail closed (zero blind wakes).
	h.ls.setTrajErr(errors.New("simulated LS timeout"))
	res, err = h.mgr.ProbeSilentReviewSlot(h.ctx, f.id, "t1", "slot-1", v1.Name, origGen, 1, "probe-lserr-1")
	wantTrue(t, err != nil, "expected ls_error on GetAllCascadeTrajectories failure")
	wantEq(t, res.Action, "ls_error", "fail-closed action on LS RPC error")
	h.ls.setTrajErr(nil)
	time.Sleep(30 * time.Millisecond)
	wantEq(t, len(h.ls.sentFor(v1.ConversationID)), v1Sent0, "zero blind wakes on LS RPC error")

	// 2. IDLE reviewer with active future HTTP 429: arm quota recovery, ZERO premature wakes.
	resetAt := t0.Add(30 * time.Minute)
	h.ls.setStatus(v1.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	h.ls.setStepCount(v1.ConversationID, 9)
	h.ls.setSnapshot(v1.ConversationID, &lsclient.TrajectorySnapshot{
		CascadeID:          v1.ConversationID,
		Status:             "CASCADE_RUN_STATUS_IDLE",
		StepCount:          9,
		LastError:          "Individual quota reached. Resets in 30m0s.",
		LastErrorStepIndex: 8,
		LastErrorAt:        t0,
		QuotaExhausted:     true,
		QuotaResetAt:       resetAt,
	})
	res, err = h.mgr.ProbeSilentReviewSlot(h.ctx, f.id, "t1", "slot-1", v1.Name, origGen, 1, "probe-429-1")
	noErr(t, err, "ProbeSilentReviewSlot(429)")
	wantEq(t, res.Action, "quota_waiting", "429 reviewer must wait for reset")
	wantTrue(t, res.QuotaResetAt.Equal(resetAt), "QuotaResetAt=%v want %v", res.QuotaResetAt, resetAt)
	time.Sleep(30 * time.Millisecond)
	wantEq(t, len(h.ls.sentFor(v1.ConversationID)), v1Sent0, "zero premature wakes into 429")

	// 3. IDLE reviewer without 429: 1 targeted re-wake to ONLY v1, zero sibling/author/coord wakes, zero swap.
	h.ls.setSnapshot(v1.ConversationID, nil)
	res, err = h.mgr.ProbeSilentReviewSlot(h.ctx, f.id, "t1", "slot-1", v1.Name, origGen, 1, "probe-idle-1")
	noErr(t, err, "ProbeSilentReviewSlot(idle)")
	wantEq(t, res.Action, "rewoken", "idle silent reviewer should receive 1 targeted re-wake")
	h.ls.waitSentContains(t, v1.ConversationID, "EVENTUM PROBE probe-idle-1", 2*time.Second)
	time.Sleep(30 * time.Millisecond)
	wantEq(t, len(h.ls.sentFor(v1.ConversationID)), v1Sent0+1, "exactly 1 re-wake to v1")
	wantEq(t, len(h.ls.sentFor(v2.ConversationID)), v2Sent0, "zero sibling wakes to v2")
	wantEq(t, len(h.ls.sentFor(w1.ConversationID)), w1Sent0, "zero author wakes")
	wantEq(t, len(h.ls.sentFor(f.coordConv)), coordSent0, "zero coordinator wakes")
	wantEq(t, f.state().Tasks["t1"].Generation, origGen, "zero generation rewrite")

	// 4. Killed reviewer in LS: records objective confirmed_terminal_loss on slot-2.
	h.ls.setKilled(v2.ConversationID, true)
	res, err = h.mgr.ProbeSilentReviewSlot(h.ctx, f.id, "t1", "slot-2", v2.Name, origGen, 1, "probe-killed-1")
	noErr(t, err, "ProbeSilentReviewSlot(killed)")
	wantEq(t, res.Action, "confirmed_loss", "killed LS conversation must record confirmed_loss")

	obs, err := h.mgr.ReviewPort().ObserveReviews(h.ctx, evnectere.ReviewScope{SwarmID: f.id, CallerPrincipal: "test-eventum"}, "")
	noErr(t, err, "ObserveReviews")
	foundLoss := false
	for _, ev := range obs.Events {
		if ev.Kind == evnectere.EventAttemptLost && ev.Slot.SlotID == "slot-2" && strings.Contains(ev.ReasonRef, "ls_conversation_killed") {
			foundLoss = true
		}
	}
	wantTrue(t, foundLoss, "expected EventAttemptLost for slot-2 after LS killed probe, got %+v", obs.Events)
}

func TestSurfaceEventumAttention_DeduplicatesAndSuppressesRunning(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	t0 := time.Date(2026, 12, 22, 10, 30, 0, 0, time.UTC)
	h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond))

	f := h.initSwarm("coord-att", "SurfaceEventumAttention", "Verify deduped attention surfacing and running suppression", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
	})
	w1 := f.spawn("w1", RoleWorker, "pro")
	v1 := f.spawn("v1", RoleVerifier, "opus-high", parked)
	f.task("t1", "Reviewed task", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
	f.claim("t1", w1.Name)
	f.report("w1", "t1", "payload")
	h.ls.waitSentContains(t, v1.ConversationID, "t1", 2*time.Second)

	coordSent0 := len(h.ls.sentFor(f.coordConv))
	item := EventumAttentionItem{
		TaskName:      "t1",
		SlotID:        "slot-1",
		Generation:    1,
		Epoch:         1,
		State:         "needs_attention",
		ReviewerName:  v1.Name,
		BlockedReason: "silence_probe_budget_exhausted_without_confirmed_loss",
		NextAction:    "operator inspection required",
	}

	// 1. Suppress false alarm when LS shows verifier RUNNING.
	h.ls.setStatus(v1.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	got := h.mgr.SurfaceEventumAttention(h.ctx, f.id, []EventumAttentionItem{item})
	wantEq(t, got, 0, "must suppress needs_attention while reviewer is RUNNING")
	time.Sleep(30 * time.Millisecond)
	wantEq(t, len(h.ls.sentFor(f.coordConv)), coordSent0, "zero coordinator wakes while reviewer RUNNING")

	// 2b. Stale epoch must be suppressed cleanly.
	staleItem := item
	staleItem.Epoch = 99
	wantEq(t, h.mgr.SurfaceEventumAttention(h.ctx, f.id, []EventumAttentionItem{staleItem}), 0, "stale epoch must be suppressed")
	time.Sleep(25 * time.Millisecond)
	wantEq(t, len(h.ls.sentFor(f.coordConv)), coordSent0, "zero wakes for stale epoch")

	// 2. When IDLE, surface once and wake @coordinator once; second call is deduped.
	h.ls.setStatus(v1.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	got = h.mgr.SurfaceEventumAttention(h.ctx, f.id, []EventumAttentionItem{item})
	wantEq(t, got, 1, "expected 1 surfaced attention item when reviewer IDLE")
	h.ls.waitSentContains(t, f.coordConv, "EVENTUM REVIEW ATTENTION", 2*time.Second)
	wantEq(t, len(h.ls.sentFor(f.coordConv)), coordSent0+1, "exactly 1 coordinator wake")

	gotAgain := h.mgr.SurfaceEventumAttention(h.ctx, f.id, []EventumAttentionItem{item})
	wantEq(t, gotAgain, 0, "repeat attention item must deduplicate")
	time.Sleep(30 * time.Millisecond)
	wantEq(t, len(h.ls.sentFor(f.coordConv)), coordSent0+1, "zero duplicate coordinator wakes")

	// 3. Post-settlement incident_opened surfaces with Pending=true.
	inc := EventumAttentionItem{
		TaskName:      "t1",
		SlotID:        "slot-1",
		Generation:    1,
		Epoch:         1,
		State:         "incident_opened",
		ReviewerName:  v1.Name,
		BlockedReason: "post_settlement_dissent_or_conflict",
		NextAction:    "audit settled custody chain",
	}
	gotInc := h.mgr.SurfaceEventumAttention(h.ctx, f.id, []EventumAttentionItem{inc})
	wantEq(t, gotInc, 1, "expected incident_opened surfaced")
	h.ls.waitSentContains(t, f.coordConv, "EVENTUM CUSTODY INCIDENT", 2*time.Second)

	foundPending := false
	for _, ev := range f.state().Attention {
		if ev.Kind == "eventum_review_attention" && strings.Contains(ev.Summary, "incident_opened") && ev.Pending {
			foundPending = true
		}
	}
	wantTrue(t, foundPending, "expected incident_opened attention row with Pending=true")
}

func TestRecoverQuotaAndGhostMembers_EvidenceDrivenOnly(t *testing.T) {
	t.Run("coordinator_429_on_all_terminal_arms_and_wakes_once_after_reset", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		t0 := time.Date(2026, 12, 22, 11, 0, 0, 0, time.UTC)
		h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond))
		h.mgr.SetRecoveryTimingForTests(5*time.Second, 15*time.Minute, 2*time.Minute)

		f := h.initSwarm("coord-429-done", "Coordinator 429 Recovery", "Verify post-reset coordinator wake", func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.AutoDispatch = boolPtr(false)
		})
		w1 := f.spawn("w1", RoleWorker, "pro")
		v1 := f.spawn("v1", RoleVerifier, "opus-high", parked)
		f.task("t1", "Single task", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
		f.claim("t1", w1.Name)
		f.report("w1", "t1", "done")
		f.review(v1.Name, "t1", false, "approved")
		h.ls.waitSentContains(t, f.coordConv, "SWARM COMPLETE", 2*time.Second)

		coordSent0 := len(h.ls.sentFor(f.coordConv))
		resetAt := t0.Add(10 * time.Minute)
		h.ls.setStatus(f.coordConv, "CASCADE_RUN_STATUS_IDLE")
		h.ls.setStepCount(f.coordConv, 15)
		h.ls.setSnapshot(f.coordConv, &lsclient.TrajectorySnapshot{
			CascadeID:          f.coordConv,
			Status:             "CASCADE_RUN_STATUS_IDLE",
			StepCount:          15,
			LastError:          "Individual quota reached. Resets in 10m0s.",
			LastErrorStepIndex: 14,
			LastErrorAt:        t0,
			QuotaExhausted:     true,
			QuotaResetAt:       resetAt,
		})

		// Before reset: arms waiter, ZERO wakes.
		s1 := h.mgr.RecoverQuotaAndGhostMembers(h.ctx, h.now())
		wantEq(t, s1.QuotaArmed, 1, "should arm coordinator 429 waiter")
		wantEq(t, s1.QuotaRewoken, 0, "must not wake before reset")
		time.Sleep(30 * time.Millisecond)
		wantEq(t, len(h.ls.sentFor(f.coordConv)), coordSent0, "zero premature wakes before reset")

		// Still before reset+grace: stays waiting.
		h.advance(10 * time.Minute)
		s2 := h.mgr.RecoverQuotaAndGhostMembers(h.ctx, h.now())
		wantEq(t, s2.QuotaRewoken, 0, "must respect 5s grace buffer")

		// Past reset+grace: fires exactly 1 wake mentioning finish.
		h.advance(6 * time.Second)
		s3 := h.mgr.RecoverQuotaAndGhostMembers(h.ctx, h.now())
		wantEq(t, s3.QuotaRewoken, 1, "should wake coordinator once after reset+grace")
		prompt := h.ls.waitSentContains(t, f.coordConv, "QUOTA RESET RECOVERY", 2*time.Second)
		wantTrue(t, strings.Contains(prompt, `action="finish"`), "expected finish hint in terminal recovery prompt: %s", prompt)

		// Subsequent sweep at unchanged step count: ZERO duplicate wakes.
		h.advance(30 * time.Second)
		s4 := h.mgr.RecoverQuotaAndGhostMembers(h.ctx, h.now())
		wantEq(t, s4.QuotaRewoken, 0, "must not duplicate recovery wake")
		time.Sleep(30 * time.Millisecond)
		wantEq(t, len(h.ls.sentFor(f.coordConv)), coordSent0+1, "exactly 1 recovery wake total")
	})

	t.Run("verifier_429_armed_by_probe_wakes_once_after_reset", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		t0 := time.Date(2026, 12, 22, 11, 20, 0, 0, time.UTC)
		h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond))
		h.mgr.SetRecoveryTimingForTests(5*time.Second, 15*time.Minute, 2*time.Minute)

		f := h.initSwarm("coord-429-ver", "Verifier 429 Recovery", "Verify verifier post-reset wake", func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.AutoDispatch = boolPtr(false)
		})
		w1 := f.spawn("w1", RoleWorker, "pro")
		v1 := f.spawn("v1", RoleVerifier, "opus-high", parked)
		f.task("t1", "Reviewed task", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
		f.claim("t1", w1.Name)
		f.report("w1", "t1", "artifact")
		h.ls.waitSentContains(t, v1.ConversationID, "t1", 2*time.Second)

		v1Sent0 := len(h.ls.sentFor(v1.ConversationID))
		resetAt := t0.Add(5 * time.Minute)
		h.ls.setStatus(v1.ConversationID, "CASCADE_RUN_STATUS_IDLE")
		h.ls.setStepCount(v1.ConversationID, 7)
		h.ls.setSnapshot(v1.ConversationID, &lsclient.TrajectorySnapshot{
			CascadeID:          v1.ConversationID,
			Status:             "CASCADE_RUN_STATUS_IDLE",
			StepCount:          7,
			LastError:          "RESOURCE_EXHAUSTED (code 429)",
			LastErrorStepIndex: 6,
			LastErrorAt:        t0,
			QuotaExhausted:     true,
			QuotaResetAt:       resetAt,
		})

		probeRes, err := h.mgr.ProbeSilentReviewSlot(h.ctx, f.id, "t1", "slot-1", v1.Name, 1, 1, "probe-v1-429")
		noErr(t, err, "ProbeSilentReviewSlot")
		wantEq(t, probeRes.Action, "quota_waiting", "probe should arm waiter")

		h.advance(5*time.Minute + 6*time.Second)
		sum := h.mgr.RecoverQuotaAndGhostMembers(h.ctx, h.now())
		wantEq(t, sum.QuotaRewoken, 1, "verifier should wake once after reset")
		h.ls.waitSentContains(t, v1.ConversationID, "QUOTA RESET RECOVERY", 2*time.Second)

		// Repeat sweep at same step count must be a no-op.
		sum2 := h.mgr.RecoverQuotaAndGhostMembers(h.ctx, h.now())
		wantEq(t, sum2.QuotaRewoken, 0, "no duplicate verifier wake")
		time.Sleep(30 * time.Millisecond)
		wantEq(t, len(h.ls.sentFor(v1.ConversationID)), v1Sent0+1, "exactly 1 verifier recovery wake")
	})

	t.Run("active_worker_transport_refused_retries_once_then_escalates_and_ignores_prose", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		t0 := time.Date(2026, 12, 22, 11, 40, 0, 0, time.UTC)
		h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond))

		f := h.initSwarm("coord-transport", "Transport Recovery", "Verify structured transport retry/escalation and prose isolation", func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.AutoDispatch = boolPtr(false)
		})
		w1 := f.spawn("w1", RoleWorker, "pro")
		w2 := f.spawn("w2", RoleWorker, "pro")
		wProse := f.spawn("w-prose", RoleWorker, "pro")
		v1 := f.spawn("v1", RoleVerifier, "opus-high", parked)
		f.task("t1", "Task 1", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
		f.task("t2", "Task 2", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
		f.task("t3", "Task 3", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
		f.claim("t1", w1.Name)
		f.claim("t2", w2.Name)
		f.claim("t3", wProse.Name)
		h.ls.waitSentContains(t, w1.ConversationID, "t1", 2*time.Second)
		h.ls.waitSentContains(t, w2.ConversationID, "t2", 2*time.Second)
		h.ls.waitSentContains(t, wProse.ConversationID, "t3", 2*time.Second)

		w1Sent0 := len(h.ls.sentFor(w1.ConversationID))
		wProseSent0 := len(h.ls.sentFor(wProse.ConversationID))
		coordSent0 := len(h.ls.sentFor(f.coordConv))

		// wProse mentions "connection closed" and "connection refused" in assistant prose ONLY (no structured tool error).
		h.ls.setStatus(wProse.ConversationID, "CASCADE_RUN_STATUS_IDLE")
		h.ls.setStepCount(wProse.ConversationID, 10)
		h.ls.setSnapshot(wProse.ConversationID, &lsclient.TrajectorySnapshot{
			CascadeID: wProse.ConversationID,
			Status:    "CASCADE_RUN_STATUS_IDLE",
			StepCount: 10,
			LastReply: "I added tests for connection closed and connection refused errors in the client.",
		})
		// w1 hits structured MCP tool connection refused -> 1 bounded retry wake.
		h.ls.setStatus(w1.ConversationID, "CASCADE_RUN_STATUS_IDLE")
		h.ls.setStepCount(w1.ConversationID, 12)
		h.ls.setSnapshot(w1.ConversationID, &lsclient.TrajectorySnapshot{
			CascadeID:              w1.ConversationID,
			Status:                 "CASCADE_RUN_STATUS_IDLE",
			StepCount:              12,
			LastToolError:          "dial tcp 127.0.0.1:35941: connect: connection refused",
			LastToolErrorStepIndex: 11,
		})
		// w2 hits structured MCP tool connection closed -> escalates directly to @coordinator.
		h.ls.setStatus(w2.ConversationID, "CASCADE_RUN_STATUS_IDLE")
		h.ls.setStepCount(w2.ConversationID, 18)
		h.ls.setSnapshot(w2.ConversationID, &lsclient.TrajectorySnapshot{
			CascadeID:              w2.ConversationID,
			Status:                 "CASCADE_RUN_STATUS_IDLE",
			StepCount:              18,
			LastToolError:          `connection closed: calling "tools/call"`,
			LastToolErrorStepIndex: 17,
		})

		s1 := h.mgr.RecoverQuotaAndGhostMembers(h.ctx, h.now())
		wantEq(t, s1.TransportRewoken, 1, "w1 should get 1 bounded transport retry wake")
		wantEq(t, s1.TransportEscalated, 1, "w2 closed pipe should escalate to coordinator")
		h.ls.waitSentContains(t, w1.ConversationID, "TRANSPORT RECOVERY", 2*time.Second)
		h.ls.waitSentContains(t, f.coordConv, "MCP TRANSPORT FAILURE", 2*time.Second)
		time.Sleep(30 * time.Millisecond)
		wantEq(t, len(h.ls.sentFor(wProse.ConversationID)), wProseSent0, "prose-only worker must receive ZERO recovery wakes")

		// Second sweep at unchanged step counts must not duplicate either wake.
		s2 := h.mgr.RecoverQuotaAndGhostMembers(h.ctx, h.now())
		wantEq(t, s2.TransportRewoken, 0, "no duplicate retry wake")
		wantEq(t, s2.TransportEscalated, 0, "no duplicate escalation")

		// Now w1 runs (RUNNING) during the retry turn, then fails AGAIN at step 14 with connection refused
		// (without any MCP success in between). Must escalate to @coordinator instead of looping forever!
		h.ls.setStatus(w1.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
		_ = h.mgr.RecoverQuotaAndGhostMembers(h.ctx, h.now())
		h.ls.setStatus(w1.ConversationID, "CASCADE_RUN_STATUS_IDLE")
		h.ls.setStepCount(w1.ConversationID, 14)
		h.ls.setSnapshot(w1.ConversationID, &lsclient.TrajectorySnapshot{
			CascadeID:              w1.ConversationID,
			Status:                 "CASCADE_RUN_STATUS_IDLE",
			StepCount:              14,
			LastToolError:          "dial tcp 127.0.0.1:35941: connect: connection refused",
			LastToolErrorStepIndex: 13,
		})
		s3 := h.mgr.RecoverQuotaAndGhostMembers(h.ctx, h.now())
		wantEq(t, s3.TransportRewoken, 0, "second failure after retry must NOT re-wake infinitely")
		wantEq(t, s3.TransportEscalated, 1, "second failure after retry must escalate to coordinator")
		time.Sleep(40 * time.Millisecond)
		wantEq(t, len(h.ls.sentFor(w1.ConversationID)), w1Sent0+1, "still only 1 retry wake to w1")
		wantEq(t, len(h.ls.sentFor(f.coordConv)), coordSent0+2, "coordinator woken once for w2 and once for w1")
	})

	t.Run("ghost_working_zero_lease_worker_recovers_and_autodispatches_while_healthy_idle_untouched", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		t0 := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
		h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond))
		h.mgr.SetRecoveryTimingForTests(5*time.Second, 15*time.Minute, 2*time.Minute)

		f := h.initSwarm("coord-ghost", "Ghost Working Recovery", "Verify 0-lease ghost worker recovers while active worker and pending verifier stay untouched", func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.AutoDispatch = boolPtr(true)
		})
		// wGhost starts Working (not parked) with 0 leases.
		wGhost := f.spawn("w-ghost", RoleWorker, "pro")
		wActive := f.spawn("w-active", RoleWorker, "pro")
		v1 := f.spawn("v1", RoleVerifier, "opus-high", parked)

		// Active task on wActive, and a reported task awaiting v1.
		f.task("t-active", "Active task", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
		f.claim("t-active", wActive.Name)
		f.task("t-rev", "Reported task", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
		f.claim("t-rev", wGhost.Name)
		f.report("w-ghost", "t-rev", "done")
		// Simulate ghost state: force w-ghost back to Working with 0 leases & 0 pending reviews.
		ls := f.live()
		ls.mu.Lock()
		if gm := ls.aggregate.Member(wGhost.Name); gm != nil {
			gm.State = MemberStateWorking
			gm.PendingWakeSeq = gm.LastReadSeq
		}
		ls.mu.Unlock()

		// Create a ready unclaimed task waiting for an idle worker!
		f.task("t-ready", "Ready task for recovered worker", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
		h.ls.waitSentContains(t, v1.ConversationID, "t-rev", 2*time.Second)

		wActiveSent0 := len(h.ls.sentFor(wActive.ConversationID))
		v1Sent0 := len(h.ls.sentFor(v1.ConversationID))

		// All three are IDLE with NO error evidence.
		h.ls.setStatus(wGhost.ConversationID, "CASCADE_RUN_STATUS_IDLE")
		h.ls.setStepCount(wGhost.ConversationID, 5)
		h.ls.setStatus(wActive.ConversationID, "CASCADE_RUN_STATUS_IDLE")
		h.ls.setStepCount(wActive.ConversationID, 8)
		h.ls.setStatus(v1.ConversationID, "CASCADE_RUN_STATUS_IDLE")
		h.ls.setStepCount(v1.ConversationID, 3)

		// First observation records firstIdleAt (not yet >= 2m).
		s1 := h.mgr.RecoverQuotaAndGhostMembers(h.ctx, h.now())
		wantEq(t, s1.GhostRecovered, 0, "must wait for ghostIdleThreshold before recovering")

		// Advance past 2m threshold: ONLY w-ghost recovers and auto-claims t-ready!
		h.advance(2*time.Minute + 5*time.Second)
		s2 := h.mgr.RecoverQuotaAndGhostMembers(h.ctx, h.now())
		wantEq(t, s2.GhostRecovered, 1, "expected exactly 1 ghost-working worker recovered")
		wantEq(t, s2.QuotaArmed+s2.QuotaRewoken+s2.TransportRewoken+s2.TransportEscalated, 0, "zero error recoveries on healthy members")

		after := f.state()
		wantEq(t, after.Tasks["t-ready"].Status, TaskStatusActive, "t-ready should be auto-dispatched to recovered w-ghost")
		wantEq(t, after.Tasks["t-ready"].Assignee, wGhost.Name, "w-ghost should hold t-ready")
		entries, _, bErr := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 100)
		noErr(t, bErr, "ReadBoard")
		wantTrue(t, slices.ContainsFunc(entries, func(e BoardEntry) bool { return e.Action == "ghost_working_recovered" }),
			"expected ghost_working_recovered system board entry")

		// P0 check: healthy IDLE w-active and v1 received ZERO wakes!
		time.Sleep(30 * time.Millisecond)
		wantEq(t, len(h.ls.sentFor(wActive.ConversationID)), wActiveSent0, "ZERO wakes to healthy IDLE active worker")
		wantEq(t, len(h.ls.sentFor(v1.ConversationID)), v1Sent0, "ZERO wakes to healthy IDLE pending verifier")
	})
}

func TestRecoveryWakes_DeliverThroughOperationJournalWithDistinctClientMessageID(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	enableClaimJournal(t, StoreBackendSQLite)
	t0 := time.Date(2026, 12, 22, 12, 30, 0, 0, time.UTC)
	h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond))
	h.mgr.SetRecoveryTimingForTests(5*time.Second, 15*time.Minute, 2*time.Minute)
	wantTrue(t, h.mgr.operationJournal != nil, "expected operationJournal enabled in test")

	f := h.initSwarm("coord-journal-rec", "Journaled Recovery Wakes", "Prove recovery/probe/attention wakes survive OperationJournal + LastReadSeq >= boardSeq", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
	})
	w1 := f.spawn("w1", RoleWorker, "pro")
	v1 := f.spawn("v1", RoleVerifier, "opus-high", parked)
	f.task("t1", "Journaled recovery task", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
	f.claim("t1", w1.Name)
	f.report("w1", "t1", "payload")
	h.ls.waitSentContains(t, v1.ConversationID, "t1", 2*time.Second)

	// Simulate production state: v1 already received a confirmed journaled wake at boardSeq
	// AND read the board up to boardSeq (LastReadSeq == boardSeq) before going silent/429.
	_, _, bErr := h.mgr.ReadBoard(f.id, v1.ConversationID, 0, "", "", "", 50)
	noErr(t, bErr, "ReadBoard(v1)")
	_, _, cbErr := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 50)
	noErr(t, cbErr, "ReadBoard(coord)")

	v1Sent0 := h.ls.sentFor(v1.ConversationID)
	origMsgID := v1Sent0[len(v1Sent0)-1].ClientMessageID
	wantTrue(t, origMsgID != "", "expected non-empty ClientMessageID on initial wake")

	// 1. Eventum probe wake at unchanged boardSeq must NOT be dropped by OperationConfirmed or LastReadSeq >= seq.
	h.ls.setStatus(v1.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	res, err := h.mgr.ProbeSilentReviewSlot(h.ctx, f.id, "t1", "slot-1", v1.Name, 1, 1, "prb-journal-1")
	noErr(t, err, "ProbeSilentReviewSlot")
	wantEq(t, res.Action, "rewoken", "probe wake must fire")
	h.ls.waitSentContains(t, v1.ConversationID, "EVENTUM PROBE prb-journal-1", 2*time.Second)
	v1Sent1 := h.ls.sentFor(v1.ConversationID)
	probeMsgID := v1Sent1[len(v1Sent1)-1].ClientMessageID
	wantTrue(t, probeMsgID != origMsgID && strings.Contains(probeMsgID, "probe-prb-journal-1"),
		"expected distinct probe ClientMessageID, orig=%q probe=%q", origMsgID, probeMsgID)

	// 2. 429 quota-reset wake at unchanged boardSeq must ALSO deliver with its own ClientMessageID.
	resetAt := t0.Add(2 * time.Minute)
	h.ls.setStepCount(v1.ConversationID, 9)
	h.ls.setSnapshot(v1.ConversationID, &lsclient.TrajectorySnapshot{
		CascadeID:          v1.ConversationID,
		Status:             "CASCADE_RUN_STATUS_IDLE",
		StepCount:          9,
		LastError:          "Individual quota reached",
		LastErrorStepIndex: 8,
		LastErrorAt:        t0,
		QuotaExhausted:     true,
		QuotaResetAt:       resetAt,
	})
	_ = h.mgr.RecoverQuotaAndGhostMembers(h.ctx, h.now())
	h.advance(2*time.Minute + 6*time.Second)
	sum := h.mgr.RecoverQuotaAndGhostMembers(h.ctx, h.now())
	wantEq(t, sum.QuotaRewoken, 1, "429 reset wake must fire")
	h.ls.waitSentContains(t, v1.ConversationID, "QUOTA RESET RECOVERY", 2*time.Second)
	v1Sent2 := h.ls.sentFor(v1.ConversationID)
	quotaMsgID := v1Sent2[len(v1Sent2)-1].ClientMessageID
	wantTrue(t, quotaMsgID != origMsgID && quotaMsgID != probeMsgID && strings.Contains(quotaMsgID, "qreset-"),
		"expected distinct quota ClientMessageID, orig=%q probe=%q quota=%q", origMsgID, probeMsgID, quotaMsgID)

	// 3. SurfaceEventumAttention at unchanged boardSeq with coordinator LastReadSeq == boardSeq must deliver!
	got := h.mgr.SurfaceEventumAttention(h.ctx, f.id, []EventumAttentionItem{{
		TaskName:      "t1",
		SlotID:        "slot-1",
		Generation:    1,
		Epoch:         1,
		State:         "needs_attention",
		ReviewerName:  v1.Name,
		BlockedReason: "silence_probe_budget_exhausted_without_confirmed_loss",
		NextAction:    "inspect reviewer",
	}})
	wantEq(t, got, 1, "attention item should surface")
	h.ls.waitSentContains(t, f.coordConv, "EVENTUM REVIEW ATTENTION", 2*time.Second)
	coordSent := h.ls.sentFor(f.coordConv)
	wantTrue(t, strings.Contains(coordSent[len(coordSent)-1].ClientMessageID, "evatt-"),
		"expected evatt- ClientMessageID, got %q", coordSent[len(coordSent)-1].ClientMessageID)
}
