package swarm

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	turnloopruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
)

func TestExperiment6_TurnLoopPrecheckDeferAndSerialReviewNoOverlap(t *testing.T) {
	ctx := context.Background()
	h, tls, runner := newTaperTestHarness(t, &taperTestTransport{})
	st := runner.Store()
	reg := h.mgr.ExperimentRegistry()
	now := time.Now().UTC()
	h.mgr.bucketCtrl.SetClockForTests(func() time.Time { return now })
	mods := makeCatalogWith(now, map[string]float64{
		synthBucketAlpha:     80.0,
		synthBucketFlashNext: 90.0,
		synthBucket3P:        75.0,
	})
	tls.setModels(mods)
	h.mgr.bucketCtrl.UpdateFromModels(mods)

	_, err := reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:            "exp-flash-precheck",
		FlagKey:       "flash_precheck_witness",
		Layer:         "precheck",
		LayerMode:     decisions.LayerModeOrthogonal,
		PrimaryMetric: "wtu_consumed_est",
		TreatmentPct:  100,
		State:         decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert exp-flash-precheck")
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "RefreshExperimentCache")

	f := h.initSwarm("conv-coord-tl-precheck", "TL Flash Precheck", "Verify TurnLoop respects precheck & serializes review windows", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	w1 := spawnTaperable(f, "w1", "alpha-med")
	vG := spawnParked(f, "v-google", RoleVerifier, "flash-next")
	vA := spawnParked(f, "v-anth", RoleVerifier, "opus-low")
	h.mgr.usageTracker.ApplyMonotonicUsage(w1.ConversationID, lsclient.TokenUsage{InputTokens: 100})
	h.mgr.usageTracker.ApplyMonotonicUsage(vG.ConversationID, lsclient.TokenUsage{InputTokens: 100})
	h.mgr.usageTracker.ApplyMonotonicUsage(vA.ConversationID, lsclient.TokenUsage{InputTokens: 100})

	ctrl, err := h.mgr.EnableTurnLoop(ctx, TurnLoopConfig{
		DBPath:           filepath.Join(t.TempDir(), "tl-precheck.sqlite"),
		Clock:            contract.NewFakeClock(now, "boot-tl-precheck"),
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		MaxMemberSlots:   16,
		DisableAutoHooks: true,
	})
	noErr(t, err, "EnableTurnLoop")

	observe := func(evID, member string, role contract.MemberRole, task string) turnloopruntime.TurnCycleResult {
		cyc, oErr := ctrl.ObserveLogicalTurn(ctx, contract.TurnEvent{
			EventID:        evID,
			Source:         contract.SourceDriver,
			Runtime:        contract.RuntimeCodex,
			SwarmID:        f.id,
			MemberName:     member,
			MemberRole:     role,
			LogicalTurnID:  evID,
			Phase:          contract.PhasePostTurn,
			TaskName:       task,
			TaskGeneration: 1,
			Progress:       contract.ProgressDelta{VerifiedCheckpoints: 1},
		})
		noErr(t, oErr, "ObserveLogicalTurn "+evID)
		return cyc
	}

	sentContains := func(convID, substr string) int {
		n := 0
		for _, msg := range h.ls.sentFor(convID) {
			if strings.Contains(msg.Prompt, substr) {
				n++
			}
		}
		return n
	}

	// 1. Report t-tl-pass (gen 1): v-anth is precheck-deferred, v-google is TurnLoop-deferred.
	f.task("t-tl-pass", "first task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{vG.Name, vA.Name}
	})
	f.claim("t-tl-pass", w1.Name)
	h.mgr.usageTracker.ApplyMonotonicUsage(w1.ConversationID, lsclient.TokenUsage{InputTokens: 600, OutputTokens: 100, ModelCalls: 2})
	f.report(w1.Name, "t-tl-pass", "deliverable 1")

	ls := f.live()
	ls.mu.Lock()
	wantTrue(t, !h.mgr.hasActiveExperimentReviewWindowLocked(ls, vG.ConversationID), "v-google window must stay closed until TurnLoop dispatches it")
	wantTrue(t, !h.mgr.hasActiveExperimentReviewWindowLocked(ls, vA.ConversationID), "v-anth window must stay closed while precheck-deferred")
	ls.mu.Unlock()
	wantEq(t, sentContains(vG.ConversationID, "t-tl-pass"), 0, "v-google must wait for TurnLoop")
	wantEq(t, sentContains(vA.ConversationID, "t-tl-pass"), 0, "v-anth must wait for precheck")

	// TurnLoop tick must wake ONLY v-google (not deferred v-anth) and open v-google's usage window.
	cyc1 := observe("ev-1", w1.Name, contract.RoleWorker, "t-tl-pass")
	wantEq(t, len(cyc1.Snapshot.Frontier.EligibleReviews), 1, "only non-deferred v-google should be budgeted")
	wantTrue(t, slices.ContainsFunc(cyc1.ActionResults, func(r contract.ActionResult) bool {
		return r.ReceiptRef == "verify:woken=1,spawned=0"
	}), "expected verify:woken=1,spawned=0, got %+v", cyc1.ActionResults)
	waitUntil(t, 2*time.Second, "v-google woken for t-tl-pass", func() bool {
		return sentContains(vG.ConversationID, "t-tl-pass") == 1
	})
	waitWakerIdle(t, h.mgr, f.id, vA.Name, time.Second)
	wantEq(t, sentContains(vA.ConversationID, "t-tl-pass"), 0, "TurnLoop must not bypass flash_precheck and wake v-anth")
	ls.mu.Lock()
	wantTrue(t, h.mgr.hasActiveExperimentReviewWindowLocked(ls, vG.ConversationID), "v-google window must be open after TurnLoop wake")
	wantTrue(t, !h.mgr.hasActiveExperimentReviewWindowLocked(ls, vA.ConversationID), "v-anth window must remain closed")
	ls.mu.Unlock()

	// 2. While v-google is actively reviewing t-tl-pass, report t-tl-second.
	// TurnLoop must hold t-tl-second instead of creating an overlapping window on v-google.
	f.task("t-tl-second", "second task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{vG.Name, vA.Name}
	})
	f.claim("t-tl-second", w1.Name)
	h.mgr.usageTracker.ApplyMonotonicUsage(w1.ConversationID, lsclient.TokenUsage{InputTokens: 1100, OutputTokens: 200, ModelCalls: 4})
	f.report(w1.Name, "t-tl-second", "deliverable 2")
	cyc2 := observe("ev-2", w1.Name, contract.RoleWorker, "t-tl-second")
	wantEq(t, len(cyc2.Snapshot.Frontier.EligibleReviews), 0, "busy v-google must not be budgeted for t-tl-second while t-tl-pass window is open")
	waitWakerIdle(t, h.mgr, f.id, vG.Name, time.Second)
	wantEq(t, sentContains(vG.ConversationID, "t-tl-second"), 0, "v-google must not be woken for t-tl-second before finishing t-tl-pass")

	// 3. v-google approves t-tl-pass -> releases v-anth directly (with window open) and frees v-google.
	h.mgr.usageTracker.ApplyMonotonicUsage(vG.ConversationID, lsclient.TokenUsage{InputTokens: 400, OutputTokens: 50, ModelCalls: 1})
	f.review(vG.Name, "t-tl-pass", false, "precheck ok")
	waitUntil(t, 2*time.Second, "v-anth woken after v-google approval", func() bool {
		return sentContains(vA.ConversationID, "t-tl-pass") == 1
	})
	ls.mu.Lock()
	wantTrue(t, !h.mgr.hasActiveExperimentReviewWindowLocked(ls, vG.ConversationID), "v-google window closed after review")
	wantTrue(t, h.mgr.hasActiveExperimentReviewWindowLocked(ls, vA.ConversationID), "v-anth window open after precheck release")
	ls.mu.Unlock()

	// Next TurnLoop tick dispatches t-tl-second to now-free v-google without double-waking v-anth.
	cyc3 := observe("ev-3", vG.Name, contract.RoleVerifier, "t-tl-pass")
	wantEq(t, len(cyc3.Snapshot.Frontier.EligibleReviews), 1, "v-google should now be budgeted for t-tl-second")
	waitUntil(t, 2*time.Second, "v-google woken for t-tl-second", func() bool {
		return sentContains(vG.ConversationID, "t-tl-second") == 1
	})
	waitWakerIdle(t, h.mgr, f.id, vA.Name, time.Second)
	wantEq(t, sentContains(vA.ConversationID, "t-tl-pass"), 1, "v-anth must not be double-woken for t-tl-pass")
	wantEq(t, sentContains(vA.ConversationID, "t-tl-second"), 0, "v-anth still deferred on t-tl-second")

	// 4. Complete t-tl-pass (v-anth approves) and catch t-tl-second (v-google dissents).
	h.mgr.usageTracker.ApplyMonotonicUsage(vA.ConversationID, lsclient.TokenUsage{InputTokens: 500, OutputTokens: 80, ModelCalls: 1})
	f.review(vA.Name, "t-tl-pass", false, "approved")
	f.resolve("t-tl-pass", "accept", "done")

	h.mgr.usageTracker.ApplyMonotonicUsage(vG.ConversationID, lsclient.TokenUsage{InputTokens: 700, OutputTokens: 100, ModelCalls: 2})
	f.review(vG.Name, "t-tl-second", true, "caught bug")
	f.resolve("t-tl-second", "incomplete", "caught in precheck")
	waitWakerIdle(t, h.mgr, f.id, vA.Name, time.Second)
	wantEq(t, sentContains(vA.ConversationID, "t-tl-second"), 0, "v-anth never woken for caught t-tl-second")

	// 5. Already-reviewed deferred witness must not get a second wake or bogus 0s window when precheck passes.
	f.task("t-tl-early", "early review", func(r *CreateTaskRequest) {
		r.Witnesses = []string{vG.Name, vA.Name}
	})
	f.claim("t-tl-early", w1.Name)
	h.mgr.usageTracker.ApplyMonotonicUsage(w1.ConversationID, lsclient.TokenUsage{InputTokens: 1500, OutputTokens: 250, ModelCalls: 5})
	f.report(w1.Name, "t-tl-early", "deliverable 3")
	observe("ev-4", w1.Name, contract.RoleWorker, "t-tl-early")
	f.review(vA.Name, "t-tl-early", false, "early manual review")
	h.mgr.usageTracker.ApplyMonotonicUsage(vG.ConversationID, lsclient.TokenUsage{InputTokens: 900, OutputTokens: 130, ModelCalls: 3})
	f.review(vG.Name, "t-tl-early", false, "approved")
	waitWakerIdle(t, h.mgr, f.id, vA.Name, time.Second)
	wantEq(t, sentContains(vA.ConversationID, "t-tl-early"), 0, "already-reviewed deferred witness must not be woken on precheck pass")
	ls.mu.Lock()
	wantTrue(t, !h.mgr.hasActiveExperimentReviewWindowLocked(ls, vA.ConversationID), "already-reviewed deferred witness must not get a new open window")
	ls.mu.Unlock()
	f.resolve("t-tl-early", "accept", "done")

	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments")
	trials, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: "exp-flash-precheck", SwarmID: f.id, Limit: 20})
	noErr(t, err, "ListExperimentTrials")
	byTask := map[string]decisions.ExperimentTrial{}
	for _, tr := range trials {
		byTask[tr.TaskName] = tr
	}
	wantTrue(t, byTask["t-tl-pass"].WTUValid, "t-tl-pass must have WTUValid=true (got %+v)", byTask["t-tl-pass"])
	wantTrue(t, byTask["t-tl-second"].WTUValid && byTask["t-tl-second"].FlashPrecheckCaught, "t-tl-second must have WTUValid=true and FlashPrecheckCaught=true (got %+v)", byTask["t-tl-second"])

	segs, err := st.ListUsageSegments(ctx, decisions.UsageSegmentFilter{SwarmID: f.id, Limit: 100})
	noErr(t, err, "ListUsageSegments")
	for _, s := range segs {
		if s.TaskName == "t-tl-pass" || s.TaskName == "t-tl-second" {
			wantTrue(t, s.WTUValid && s.InvalidityReason == "", "expected clean segment for %s/%s, got %+v", s.TaskName, s.MemberName, s)
		}
		if s.TaskName == "t-tl-early" && s.MemberName == vA.Name {
			wantTrue(t, s.CloseReason != UsageCloseCancel, "t-tl-early v-anth must not have a bogus cancelled 0s window: %+v", s)
		}
	}
}
