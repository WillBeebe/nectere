package swarm

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestSwarm_TwoPlaneLifecycleIndependenceAndDissent(t *testing.T) {
	h := newTestHarness(t, withTiming(25*time.Millisecond, 20*time.Millisecond))
	f := h.initSwarm("conv-coord-main", "Cache Architecture Swarm", "Design and verify caching layer", func(r *InitSwarmRequest) {
		r.PermissionPolicy = schema.PermissionPolicyYOLO
	})
	coder := f.spawn("coder", RoleWorker, "pro-max", func(r *SpawnMemberRequest) { r.Brief = "Implement caching design doc" })
	verifier := f.spawn("verifier", RoleVerifier, "pro", func(r *SpawnMemberRequest) { r.Brief = "Audit @coder's deliverable independently" })

	t1 := f.task("t1_design", "Draft cache specification", func(r *CreateTaskRequest) {
		r.AcceptanceCriteria = "Includes eviction policy and memory bounds"
		r.Witnesses = []string{"verifier"}
		r.DissentPolicy = "block"
	})
	wantTrue(t, t1.PlanRegistered && t1.Status == TaskStatusUnclaimed, "t1=%+v", t1)
	t2 := f.task("t2_synthesis", "Finalize executive memo from verified t1", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{Input: "design", TaskName: "t1_design", Outcome: nex.TaskAccepted, Slot: "output"}}
	})
	wantTrue(t, t2.PlanRegistered && t2.TaskID != "" && len(t2.PinnedDeps) == 0 && t2.Status == TaskStatusWaitingDeps, "t2=%+v", t2)

	_, err := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t1_design", Assignee: "coder", Witness: "coder"})
	wantErr(t, err)

	claimed := f.claim("t1_design", "coder", func(r *ClaimTaskRequest) { r.Witness = "verifier" })
	wantTrue(t, claimed.Generation == 1 && claimed.Status == TaskStatusActive, "claim g1=%+v", claimed)

	cont, reason := h.mgr.CheckStopGuard(coder.ConversationID)
	wantTrue(t, cont && strings.Contains(reason, "t1_design"), "stop guard cont=%v reason=%q", cont, reason)

	f.report("coder", "t1_design", "# Draft v1\nUse LRU cache without memory cap.", func(r *ReportWorkRequest) { r.Summary = "Initial draft" })
	_, err = h.mgr.WitnessReview(WitnessReviewRequest{SwarmID: f.id, CallerConvID: coder.ConversationID, TaskName: "t1_design", Assessment: "self"})
	wantErr(t, err)

	f.review(verifier.ConversationID, "t1_design", true, "Missing explicit memory cap; violates acceptance criteria")
	_, err = h.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t1_design", Outcome: "accept", Reason: "bypass"})
	wantErr(t, err)

	f.resolve("t1_design", "reject", "Revising per witness dissent")
	claimed2 := f.claim("t1_design", "coder", func(r *ClaimTaskRequest) { r.Witness = "verifier" })
	wantEq(t, claimed2.Generation, uint64(2), "gen 2")

	f.report("coder", "t1_design", "# Draft v2\nLRU cache with strict 256 MiB memory cap and eviction metrics.", func(r *ReportWorkRequest) { r.Summary = "Added 256 MiB memory cap" })
	f.review(verifier.ConversationID, "t1_design", false, "Verified memory cap and eviction metrics satisfy criteria.")
	fin1 := f.resolve("t1_design", "accept", "Verified by witness")
	wantEq(t, fin1.Outcome, nex.TaskAccepted, "fin1 outcome")

	t2Now := f.state().Tasks["t2_synthesis"]
	wantTrue(t, t2Now.PlanRegistered && t2Now.Status == TaskStatusUnclaimed && len(t2Now.PinnedDeps) == 1, "t2Now=%+v", t2Now)
	wantEq(t, t2Now.PinnedDeps[0].Digest, fin1.Result.Artifacts[0].Digest, "pinned digest")

	rep := f.verifyProofs(true)
	wantTrue(t, rep.AllVerified && rep.GoalPlanVerified && rep.TotalChecked == 2, "VerifySwarmProofs=%+v", rep)
}

func TestSwarm_PaillierSealedAccordAcrossRestartAndVeto(t *testing.T) {
	h := newTestHarness(t)
	f := h.initSwarm("conv-coord-sealed", "Cross-Model Sealed Consensus", "Select rollout strategy via sealed Paillier ballots")
	vH := f.spawn("google-rev", RoleVerifier, "pro")
	vO := f.spawn("opus-rev", RoleVerifier, "opus-high")

	f.task("safety_check", "Check rollout safety", func(r *CreateTaskRequest) { r.Witnesses = []string{"google-rev"} })
	f.spawn("bench", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.Brief = "Run safety check"
		r.TaskName = "safety_check"
		r.Witness = "google-rev"
	})
	f.complete("safety_check", "bench", vH.ConversationID, "Canary safe; full rollout needs soak.")

	// Exercise multi-choice voting, evidence-backed blocking veto, Manager restart,
	// gate-dependent task unlock, and offline proof verification on BallotPrivacyPublic
	// (which supports blocking vetoes across restart), and additionally run a live
	// 3072-bit TwoPhaseSealed accord with NXOR01 dissent ballots in non-short mode
	// (sealed restart recovery stays covered by TestV3Accord_TwoPhaseSealedLifecycleAndGuards).
	privacy := nex.BallotPrivacyPublic

	autoFalse := false
	ac := f.openAccord("rollout_gate", "Choose safe rollout strategy without anchoring bias", []string{"google-rev", "opus-rev"}, []AccordOptionSpec{
		{ID: "full_rollout", Title: "100% Rollout", RequireEvidenceTasks: []string{"safety_check"}, RequireAccepted: true, RequireNoWitnessDissent: true},
		{ID: "canary", Title: "5% Canary Rollout", RequireEvidenceTasks: []string{"safety_check"}, RequireAccepted: true},
	}, func(r *OpenAccordRequest) {
		r.Privacy = privacy
		r.AllowVeto = true
		r.AutoResolve = &autoFalse
		r.EvidenceTasks = []string{"safety_check"}
		r.Quorum = 2
		r.MinApprovalW = 2
	})
	wantEq(t, ac.Privacy, privacy, "accord privacy")

	f.vote(vH.ConversationID, "rollout_gate", "", "", "Soak evidence blocks immediate 100% rollout", func(r *CastBallotRequest) {
		r.Choices = map[string]nex.BallotPosition{"canary": nex.BallotApprove, "full_rollout": nex.BallotDissent}
		r.VetoOptionID = "full_rollout"
		r.VetoEvidenceIDs = []string{"safety_check"}
	})
	entries, _, err := h.mgr.ReadBoard(f.id, "", 0, "", "", "rollout_gate", 50)
	noErr(t, err, "ReadBoard rollout_gate")
	var sawBallotEntry bool
	for _, e := range entries {
		if e.Action == "accord_vote" {
			sawBallotEntry = true
		}
	}
	wantTrue(t, sawBallotEntry, "expected board ballot entry for privacy=%s", privacy)
	f.vote(vO.ConversationID, "rollout_gate", "canary", nex.BallotApprove, "Independent confirmation of canary")

	f2 := f.bind(h.reopen())
	resolved := f2.resolveAccord("rollout_gate", "Tally after restart")
	wantTrue(t, resolved.Phase == nex.AccordPhaseDecided && resolved.Outcome != nil &&
		resolved.Outcome.WinningOptionID == "canary" && !resolved.SealedProofOK, "resolved=%+v", resolved)
	var sawVetoEffective bool
	for _, tl := range resolved.Outcome.Tallies {
		if tl.OptionID == "full_rollout" && tl.VetoEffective {
			sawVetoEffective = true
		}
	}
	wantTrue(t, sawVetoEffective, "expected full_rollout veto effective in %+v", resolved.Outcome.Tallies)

	f2.task("canary_deploy", "Execute 5% canary", func(r *CreateTaskRequest) {
		r.GateDependencies = []TaskGateDepSpec{{GateID: "rollout_gate", RequiredPhase: nex.AccordPhaseDecided, OptionID: "canary"}}
	})
	f2.task("full_deploy", "Execute 100% rollout", func(r *CreateTaskRequest) {
		r.GateDependencies = []TaskGateDepSpec{{GateID: "rollout_gate", RequiredPhase: nex.AccordPhaseDecided, OptionID: "full_rollout"}}
	})
	ready, err := f2.mgr.ReadyTasks(f.id)
	noErr(t, err, "ReadyTasks")
	wantTrue(t, len(ready) == 1 && ready[0] == "canary_deploy", "ready=%v", ready)

	proofs := f2.verifyProofs(false)
	wantTrue(t, proofs.AllVerified && proofs.GoalPlanVerified && proofs.TotalChecked == 3, "proofs=%+v", proofs)

	if !testing.Short() {
		sealedAc := f2.openAccord("rollout_sealed_gate", "Choose safe rollout via 3072-bit two_phase_sealed ballots", []string{"google-rev", "opus-rev"}, []AccordOptionSpec{
			{ID: "full_rollout", Title: "100% Rollout", RequireEvidenceTasks: []string{"safety_check"}, RequireAccepted: true, RequireNoWitnessDissent: true},
			{ID: "canary", Title: "5% Canary Rollout", RequireEvidenceTasks: []string{"safety_check"}, RequireAccepted: true},
		}, func(r *OpenAccordRequest) {
			r.Privacy = nex.BallotPrivacyTwoPhaseSealed
			r.AutoResolve = &autoFalse
			r.EvidenceTasks = []string{"safety_check"}
			r.Quorum = 2
			r.MinApprovalW = 2
		})
		wantEq(t, sealedAc.Privacy, nex.BallotPrivacyTwoPhaseSealed, "sealed accord privacy")
		f2.vote(vH.ConversationID, "rollout_sealed_gate", "", "", "Dissent full_rollout and approve canary", func(r *CastBallotRequest) {
			r.Choices = map[string]nex.BallotPosition{"canary": nex.BallotApprove, "full_rollout": nex.BallotDissent}
		})
		sealedEntries, _, err := f2.mgr.ReadBoard(f.id, "", 0, "", "", "rollout_sealed_gate", 50)
		noErr(t, err, "ReadBoard rollout_sealed_gate")
		var sawSealedEntry bool
		for _, e := range sealedEntries {
			if e.Action == "accord_ballot_sealed" {
				sawSealedEntry = true
				wantTrue(t, !strings.Contains(e.Text, "canary"), "leaked sealed ballot option: %s", e.Text)
			}
		}
		wantTrue(t, sawSealedEntry, "expected accord_ballot_sealed board entry")
		f2.vote(vO.ConversationID, "rollout_sealed_gate", "canary", nex.BallotApprove, "Confirm canary")
		sealedResolved := f2.resolveAccord("rollout_sealed_gate", "Tally two_phase_sealed accord")
		wantTrue(t, sealedResolved.Phase == nex.AccordPhaseDecided && sealedResolved.Outcome != nil &&
			sealedResolved.Outcome.WinningOptionID == "canary" && sealedResolved.SealedProofOK, "sealedResolved=%+v", sealedResolved)
		sealedProofs := f2.verifyProofs(false)
		wantTrue(t, sealedProofs.AllVerified && sealedProofs.GoalPlanVerified && sealedProofs.TotalChecked == 5, "sealedProofs=%+v", sealedProofs)
	}
}

func TestSwarm_WatchdogZeroHITLAndIncompleteCloseout(t *testing.T) {
	h := newTestHarness(t, withTiming(15*time.Millisecond, 15*time.Millisecond))
	f := h.initSwarm("conv-coord-hitl", "Watchdog & Incomplete Test", "Verify autonomous watchdog and honest incomplete closeout", func(r *InitSwarmRequest) {
		r.PermissionPolicy = schema.PermissionPolicyYOLO
	})
	w := f.spawn("worker1", RoleWorker, "")
	h.ls.setStatus(w.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	h.ls.setWaitingSteps(w.ConversationID,
		lsclient.WaitingStep{ConversationID: w.ConversationID, TrajectoryID: "traj-" + w.ConversationID, StepIndex: 1, Kind: "permission", PermissionSpec: map[string]any{"command": "go test ./..."}},
		lsclient.WaitingStep{ConversationID: w.ConversationID, TrajectoryID: "traj-" + w.ConversationID, StepIndex: 2, Kind: "ask_question", Questions: []lsclient.AskQuestionEntry{{Question: "Run race detector?", Options: []lsclient.AskQuestionOption{{ID: "opt1", Text: "Yes"}}}}},
	)
	waitFor(t, 2*time.Second, "watchdog perm + question", func() bool {
		h.ls.mu.Lock()
		defer h.ls.mu.Unlock()
		return len(h.ls.permAllowed) >= 1 && len(h.ls.qAnswered) >= 1
	})
	h.ls.mu.Lock()
	wantTrue(t, len(h.ls.permAllowed) == 1 && h.ls.permAllowed[0] && len(h.ls.qAnswered) == 1,
		"perms=%v qs=%v", h.ls.permAllowed, h.ls.qAnswered)
	h.ls.mu.Unlock()

	f.task("partial_work", "Gather incomplete telemetry")
	f.claim("partial_work", "worker1")
	inc := f.resolve("partial_work", "incomplete", "Upstream service unreachable at deadline", func(r *ResolveTaskRequest) {
		r.PartialNote = "Collected 2 of 3 metrics before timeout."
	})
	wantTrue(t, inc.Outcome == nex.TaskIncomplete && len(inc.MissingObligations) > 0, "inc=%+v", inc)
}

func TestMarkWaitRefusesParkWithPendingReviewOrMention_AndCheckStopGuardPostWait(t *testing.T) {
	h := newTestHarness(t, withTiming(30*time.Millisecond, 15*time.Millisecond))
	f := h.initSwarm("conv-coord-waitguard", "Wait Guard Swarm", "Verify atomic MarkWait & post-wait StopGuard")
	w1 := f.spawn("w1", RoleWorker, "")
	v1 := f.spawn("v1", RoleVerifier, "")
	v2 := f.spawn("v2", RoleVerifier, "")

	f.task("t_guard", "Test wait guard", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"v1", "v2"}
		r.DissentPolicy = "block"
	})
	f.claim("t_guard", "w1")
	cont, reason := h.mgr.CheckStopGuard(w1.ConversationID)
	wantTrue(t, cont && strings.Contains(reason, "t_guard"), "cont=%v reason=%q", cont, reason)

	wrRefActive, err := h.mgr.MarkWait(f.id, w1.ConversationID, WakeModeMentions)
	noErr(t, err, "MarkWait active w1 default refuses")
	wantTrue(t, !wrRefActive.Parked && wrRefActive.PendingWork != nil &&
		slices.Contains(wrRefActive.PendingWork.BlockingActiveTasks, "t_guard"), "wrRefActive=%+v", wrRefActive)

	wrActive, err := h.mgr.MarkWaitWithOptions(f.id, w1.ConversationID, WakeModeMentions, WaitOptions{AllowParkWithActiveLease: true})
	noErr(t, err, "MarkWaitWithOptions active w1")
	wantTrue(t, wrActive.Parked && wrActive.WaitingExplicit && wrActive.PendingWork != nil &&
		slices.Contains(wrActive.PendingWork.ActiveTasks, "t_guard") && strings.Contains(wrActive.Reason, "t_guard"), "wrActive=%+v", wrActive)
	cont, _ = h.mgr.CheckStopGuard(w1.ConversationID)
	wantTrue(t, !cont, "parked w1 should pass stop guard")

	f.report("w1", "t_guard", "Deliverable body", func(r *ReportWorkRequest) { r.Summary = "Ready" })
	wrV1, err := h.mgr.MarkWait(f.id, v1.ConversationID, WakeModeMentions)
	noErr(t, err, "MarkWait v1")
	wantTrue(t, !wrV1.Parked && !wrV1.WaitingExplicit && wrV1.PendingWork != nil &&
		len(wrV1.PendingWork.PendingReviews) == 1 && wrV1.PendingWork.PendingReviews[0].Digest != "", "wrV1=%+v", wrV1)

	beforeCoordDissent := len(h.ls.sentFor(f.coordConv))
	revDissent := f.review(v1.ConversationID, "t_guard", true, "Needs evidence")
	wantEq(t, revDissent.Status, TaskStatusReported, "partial dissent stays Reported")
	waitFor(t, time.Second, "early dissent escalation", func() bool { return len(h.ls.sentFor(f.coordConv)) > beforeCoordDissent })
	sentCoord := h.ls.sentFor(f.coordConv)
	escPrompt := sentCoord[len(sentCoord)-1].Prompt
	wantTrue(t, strings.Contains(escPrompt, "@v2") && strings.Contains(escPrompt, "incomplete") && !strings.Contains(escPrompt, `auto_reclaim=true`),
		"escPrompt=%s", escPrompt)

	wrCoordPartial, err := h.mgr.MarkWait(f.id, f.coordConv, WakeModeEvents)
	noErr(t, err, "MarkWait coord partial")
	wantTrue(t, wrCoordPartial.Parked && (wrCoordPartial.PendingWork == nil || !slices.Contains(wrCoordPartial.PendingWork.PendingResolves, "t_guard")),
		"wrCoordPartial=%+v", wrCoordPartial)

	wrV2, err := h.mgr.MarkWait(f.id, v2.ConversationID, WakeModeMentions)
	noErr(t, err, "MarkWait v2")
	wantTrue(t, !wrV2.Parked && !wrV2.WaitingExplicit && wrV2.PendingWork != nil && len(wrV2.PendingWork.PendingReviews) == 1, "wrV2=%+v", wrV2)
	delta := h.mgr.BuildPreInvocationDelta(v2.ConversationID)
	wantTrue(t, strings.Contains(delta, "[ACTION NEEDED]") && strings.Contains(delta, "t_guard"), "delta=%s", delta)
	cont, reason = h.mgr.CheckStopGuard(v2.ConversationID)
	wantTrue(t, cont && strings.Contains(reason, "t_guard"), "v2 stop guard cont=%v reason=%q", cont, reason)

	beforeCoordAll := len(h.ls.sentFor(f.coordConv))
	revAll := f.review(v2.ConversationID, "t_guard", false, "Reviewed")
	wantEq(t, revAll.Status, TaskStatusReviewed, "2/2 reviews -> Reviewed")
	waitFor(t, time.Second, "2/2 dissent wake", func() bool { return len(h.ls.sentFor(f.coordConv)) > beforeCoordAll })
	sentAll := h.ls.sentFor(f.coordConv)
	wantContains(t, sentAll[len(sentAll)-1].Prompt, `outcome="reject"`, "2/2 reject hint")

	wrCoord, err := h.mgr.MarkWait(f.id, f.coordConv, WakeModeEvents)
	noErr(t, err, "MarkWait coord reviewed")
	wantTrue(t, !wrCoord.Parked && wrCoord.PendingWork != nil && slices.Contains(wrCoord.PendingWork.PendingResolves, "t_guard"), "wrCoord=%+v", wrCoord)
	reclaimedGuard := f.resolve("t_guard", "reject", "Fix missing evidence flagged by @v1", func(r *ResolveTaskRequest) { r.AutoReclaim = true })
	wantTrue(t, reclaimedGuard.Generation == 2 && reclaimedGuard.Status == TaskStatusActive, "reclaimed=%+v", reclaimedGuard)

	f.openAccord("g_wait", "Vote check", []string{"v1", "v2"}, []AccordOptionSpec{{ID: "yes", Title: "Yes"}})
	wrAccord, err := h.mgr.MarkWait(f.id, v2.ConversationID, WakeModeMentions)
	noErr(t, err, "MarkWait open accord")
	wantTrue(t, !wrAccord.Parked && wrAccord.PendingWork != nil && len(wrAccord.PendingWork.OpenAccords) == 1 &&
		wrAccord.PendingWork.OpenAccords[0].GateID == "g_wait", "wrAccord=%+v", wrAccord)

	ment := f.post(RoleCoordinator, "@w1 please confirm schema edge case")
	wrMent, err := h.mgr.MarkWait(f.id, w1.ConversationID, WakeModeMentions)
	noErr(t, err, "MarkWait unread mention")
	wantTrue(t, !wrMent.Parked && !wrMent.WaitingExplicit && wrMent.PendingWork != nil &&
		slices.ContainsFunc(wrMent.PendingWork.UnreadMentions, func(m PendingMentionItem) bool { return m.Seq == ment.Seq }) &&
		slices.ContainsFunc(wrMent.PendingWork.UnreadMentions, func(m PendingMentionItem) bool { return m.Action == "task_claimed" && m.TaskName == "t_guard" }) &&
		slices.ContainsFunc(wrMent.PendingWork.UnreadMentions, func(m PendingMentionItem) bool { return m.Action == "task_finalized" && m.TaskName == "t_guard" }), "wrMent=%+v", wrMent)

	// Exercise StopGuard's post-wait path before background delivery can
	// consume the mention and clear WaitingExplicit on the worker.
	h.mgr.waker.Stop()
	wrParked, err := h.mgr.MarkWaitWithOptions(f.id, w1.ConversationID, WakeModeMentions, WaitOptions{AllowParkWithActiveLease: true})
	noErr(t, err, "MarkWait second park")
	wantTrue(t, wrParked.Parked && wrParked.WaitingExplicit && wrParked.State == MemberStateWaiting, "wrParked=%+v", wrParked)

	f.post(RoleCoordinator, "@w1 urgent follow-up right after nex_wait")
	cont, reason = h.mgr.CheckStopGuard(w1.ConversationID)
	wantTrue(t, cont && strings.Contains(reason, "after nex_wait"), "post-wait guard cont=%v reason=%q", cont, reason)
	curW1 := f.state().Members["w1"]
	wantTrue(t, !curW1.WaitingExplicit && curW1.State == MemberStateWorking, "w1 after post-wait guard=%+v", curW1)
}

func TestMultiWitnessPreservedOnSingularClaimAndStatusFlipAndStrategies(t *testing.T) {
	h := newTestHarness(t, withTiming(40*time.Millisecond, 15*time.Millisecond))
	h.ls.setStatus("conv-coord-multiwit", "CASCADE_RUN_STATUS_IDLE")
	f := h.initSwarm("conv-coord-multiwit", "Multi-Witness Swarm", "Verify multi-witness preservation & least-loaded strategy")
	w1 := f.spawn("w1", RoleWorker, "")
	v1 := f.spawn("v1", RoleVerifier, "opus-medium")
	v2 := f.spawn("v2", RoleVerifier, "opus-medium")
	v3 := f.spawn("v3", RoleVerifier, "opus-medium")

	f.task("t_multi", "Dual witness task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1", "v2"} })
	claimed := f.claim("t_multi", "w1", func(r *ClaimTaskRequest) { r.Witness = "v1" })
	wantTrue(t, len(claimed.RequiredWitnesses) == 2 && slices.Contains(claimed.RequiredWitnesses, "v1") &&
		slices.Contains(claimed.RequiredWitnesses, "v2"), "wits=%v", claimed.RequiredWitnesses)

	beforeCoord := len(h.ls.sentFor(f.coordConv))
	f.report(w1.ConversationID, "t_multi", "Dual-verified work", func(r *ReportWorkRequest) { r.Summary = "Done" })
	time.Sleep(50 * time.Millisecond)
	wantEq(t, len(h.ls.sentFor(f.coordConv)), beforeCoord, "ReportWork suppresses coord wake")

	rev1 := f.review(v1.ConversationID, "t_multi", false, "v1 approved")
	wantEq(t, rev1.Status, TaskStatusReported, "1/2 stays Reported")
	partBoard, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, Actions: []string{"witness_reviewed"}, TaskName: "t_multi", Limit: 10})
	wantTrue(t, err == nil && len(partBoard.Entries) == 1 && !slices.Contains(partBoard.Entries[0].Mentions, RoleCoordinator),
		"partBoard=%+v err=%v", partBoard, err)
	time.Sleep(50 * time.Millisecond)
	wantEq(t, len(h.ls.sentFor(f.coordConv)), beforeCoord, "coord not woken after 1/2")

	rev2 := f.review(v2.ConversationID, "t_multi", false, "v2 approved")
	wantEq(t, rev2.Status, TaskStatusReviewed, "2/2 flips to Reviewed")
	waitFor(t, time.Second, "coord wake after 2/2", func() bool { return len(h.ls.sentFor(f.coordConv)) > beforeCoord })

	f.tasks(
		CreateTaskRequest{Name: "t_ll_1", Purpose: "Least loaded 1"},
		CreateTaskRequest{Name: "t_ll_2", Purpose: "Least loaded 2"},
		CreateTaskRequest{Name: "t_allv", Purpose: "All verifiers"},
	)
	c1 := f.claim("t_ll_1", "w1")
	wantTrue(t, len(c1.RequiredWitnesses) == 1 && c1.RequiredWitnesses[0] == "v1", "c1 wits=%v", c1.RequiredWitnesses)
	c2 := f.claim("t_ll_2", "w1", func(r *ClaimTaskRequest) { r.AllowMultiLease = true })
	wantTrue(t, len(c2.RequiredWitnesses) == 1 && c2.RequiredWitnesses[0] == "v2", "c2 wits=%v", c2.RequiredWitnesses)
	c3 := f.claim("t_allv", "w1", func(r *ClaimTaskRequest) { r.WitnessStrategy = "all_verifiers"; r.AllowMultiLease = true })
	wantTrue(t, len(c3.RequiredWitnesses) == 3 && slices.Contains(c3.RequiredWitnesses, v3.Name), "c3 wits=%v", c3.RequiredWitnesses)
}

func TestSelectiveReportWorkWake_RunningRetryBackoff_WatchdogLivenessAndFlashSupervisor(t *testing.T) {
	h := newTestHarness(t, withTiming(20*time.Millisecond, 15*time.Millisecond))
	h.mgr.SetWakeRetryBackoffsForTests([]time.Duration{25 * time.Millisecond, 25 * time.Millisecond, 25 * time.Millisecond})
	h.mgr.SetWitnessStallTimeoutForTests(45 * time.Millisecond)
	h.ls.setStatus("conv-coord-liveness", "CASCADE_RUN_STATUS_IDLE")

	f := h.initSwarm("conv-coord-liveness", "Liveness & Retry Swarm", "Verify RUNNING retry, IDLE reconciliation, 90s witness fallback & Flash Next supervisor")
	w1 := f.spawn("w1", RoleWorker, "")
	v1 := f.spawn("v1", RoleVerifier, "")
	f.spawn("vdead", RoleVerifier, "")

	h.ls.setStatus(v1.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	f.task("t_retry", "Retry wake test", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t_retry", "w1")
	beforeV1 := len(h.ls.sentFor(v1.ConversationID))
	f.report(w1.ConversationID, "t_retry", "Retry artifact content", func(r *ReportWorkRequest) { r.Summary = "Ready for v1" })

	time.Sleep(35 * time.Millisecond)
	wantTrue(t, f.state().Members["v1"].PendingWakeSeq > 0, "PendingWakeSeq while RUNNING")
	wantEq(t, len(h.ls.sentFor(v1.ConversationID)), beforeV1, "no send while RUNNING")

	h.ls.setStatus(v1.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	waitFor(t, time.Second, "v1 IDLE wake delivery", func() bool { return len(h.ls.sentFor(v1.ConversationID)) > beforeV1 })
	sentV1 := h.ls.sentFor(v1.ConversationID)
	lastPrompt := sentV1[len(sentV1)-1].Prompt
	wantTrue(t, strings.Contains(lastPrompt, "t_retry") && strings.Contains(lastPrompt, "nex_witness_review"), "prompt=%s", lastPrompt)

	f.task("t_dead", "Killed witness fallback", func(r *CreateTaskRequest) { r.Witnesses = []string{"vdead"} })
	f.claim("t_dead", "w1")
	beforeCoord := len(h.ls.sentFor(f.coordConv))
	f.report(w1.ConversationID, "t_dead", "Orphaned deliverable", func(r *ReportWorkRequest) { r.Summary = "Waiting for dead witness" })
	_, err := h.mgr.KillMember(h.ctx, f.id, f.coordConv, "vdead", true)
	noErr(t, err, "KillMember vdead")
	waitFor(t, 1500*time.Millisecond, "witness liveness escalation", func() bool {
		for _, m := range h.ls.sentFor(f.coordConv)[beforeCoord:] {
			if strings.Contains(m.Prompt, "WITNESS LIVENESS ESCALATION") && strings.Contains(m.Prompt, "t_dead") {
				return true
			}
		}
		return false
	})

	h.ls.setStatus(w1.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	h.ls.setWaitingSteps(w1.ConversationID, lsclient.WaitingStep{
		ConversationID: w1.ConversationID, TrajectoryID: "traj-q", StepIndex: 7, Kind: "ask_question",
		Questions: []lsclient.AskQuestionEntry{{Question: "Proceed?", Options: []lsclient.AskQuestionOption{{ID: "opt1", Text: "Yes"}}}},
	})
	waitFor(t, 2*time.Second, "supervisor qAnswered", func() bool {
		h.ls.mu.Lock()
		defer h.ls.mu.Unlock()
		return len(h.ls.qAnswered) >= 1
	})
	h.ls.mu.Lock()
	calls := slices.Clone(h.ls.resolveModelCalls)
	h.ls.mu.Unlock()
	wantTrue(t, slices.Contains(calls, defaultWatchdogSupervisorModel), "calls=%v", calls)
}

func TestDissentNoPrematureWorkerWake_AutoReclaim_ReassignTo_AndSuppressSpawnWake(t *testing.T) {
	h := newTestHarness(t, withTiming(40*time.Millisecond, 15*time.Millisecond))
	h.ls.setStatus("conv-coord-dissent", "CASCADE_RUN_STATUS_IDLE")
	f := h.initSwarm("conv-coord-dissent", "Dissent & AutoReclaim Swarm", "Verify dissent routing & auto_reclaim")
	v1 := f.spawn("v1", RoleVerifier, "")
	f.task("t_fix", "Implement feature", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.TaskName = "t_fix" })
	w2 := f.spawn("w2", RoleWorker, "")

	time.Sleep(60 * time.Millisecond)
	sentW1 := h.ls.sentFor(w1.ConversationID)
	wantEq(t, len(sentW1), 1, "no duplicate post-spawn wake")
	wantTrue(t, strings.Contains(sentW1[0].Prompt, "nex_work_report") && strings.Contains(sentW1[0].Prompt, "<=200 lines"), "kickoff=%s", sentW1[0].Prompt)

	f.report(w1.ConversationID, "t_fix", "Draft v1", func(r *ReportWorkRequest) { r.Summary = "Initial" })
	beforeW1 := len(h.ls.sentFor(w1.ConversationID))
	beforeCoord := len(h.ls.sentFor(f.coordConv))
	f.review(v1.ConversationID, "t_fix", true, "Missing unit test coverage")
	time.Sleep(60 * time.Millisecond)
	wantEq(t, len(h.ls.sentFor(w1.ConversationID)), beforeW1, "dissent must not prematurely wake worker")
	wantTrue(t, len(h.ls.sentFor(f.coordConv)) > beforeCoord, "dissent wakes coord")

	beforeW2 := len(h.ls.sentFor(w2.ConversationID))
	reclaimed := f.resolve("t_fix", "reject", "Add unit tests per dissent", func(r *ResolveTaskRequest) {
		r.AutoReclaim = true
		r.ReassignTo = "w2"
	})
	wantTrue(t, reclaimed.Generation == 2 && reclaimed.Status == TaskStatusActive && reclaimed.Assignee == "w2", "reclaimed=%+v", reclaimed)
	h.ls.waitSentContains(t, w2.ConversationID, "Add unit tests per dissent", time.Second)
	_ = beforeW2

	f.report(w2.ConversationID, "t_fix", "Draft v2", func(r *ReportWorkRequest) { r.Summary = "Second attempt" })
	f.review(v1.ConversationID, "t_fix", true, "Still missing edge case")
	_, err := h.mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_fix", Outcome: "reject", Reason: "Bad", AutoReclaim: true, ReassignTo: "nonexistent",
	})
	wantErr(t, err)
	wantEq(t, f.state().Tasks["t_fix"].Status, TaskStatusReviewed, "stays Reviewed on invalid AutoReclaim")

	reclaimedV1 := f.resolve("t_fix", "reject", "Have @v1 fix directly", func(r *ResolveTaskRequest) {
		r.AutoReclaim = true
		r.ReassignTo = "v1"
	})
	wantTrue(t, reclaimedV1.Generation == 3 && reclaimedV1.Assignee == "v1" &&
		!slices.Contains(reclaimedV1.RequiredWitnesses, "v1") && len(reclaimedV1.RequiredWitnesses) > 0, "reclaimedV1=%+v", reclaimedV1)
}

func TestStartParkedVerifierAndHeterogeneousSpawnMixedAndWitnessPool(t *testing.T) {
	h := newTestHarness(t, withTiming(40*time.Millisecond, 15*time.Millisecond))
	f := h.initSwarm("conv-coord-mixed", "Mixed Spawn Swarm", "Verify start_parked verifiers & SpawnMembersMixed")
	f.tasks(CreateTaskRequest{Name: "t_mix_1", Purpose: "Task 1"}, CreateTaskRequest{Name: "t_mix_2", Purpose: "Task 2"})

	mems := f.spawnMixed([]string{"ver-a", "ver-b"},
		SpawnMemberRequest{Name: "work-a", Role: RoleWorker, Brief: "Do task 1", TaskName: "t_mix_1"},
		SpawnMemberRequest{Name: "work-b", Role: RoleWorker, Brief: "Do task 2", TaskName: "t_mix_2"},
		SpawnMemberRequest{Name: "ver-a", Role: RoleVerifier, Brief: "Independent verifier A brief marker"},
		SpawnMemberRequest{Name: "ver-b", Role: RoleVerifier, Brief: "Independent verifier B brief marker"},
	)
	wantTrue(t, len(mems) == 4 && mems[0].Name == "work-a" && mems[2].Name == "ver-a", "mems=%+v", mems)
	verA := mems[2]
	wantTrue(t, verA.StartParked && verA.State == MemberStateWaiting && verA.WaitingExplicit && !verA.KickoffDelivered, "verA=%+v", verA)
	wantEq(t, len(h.ls.sentFor(verA.ConversationID)), 0, "zero cold kickoff sends")

	cur := f.state()
	wantTrue(t, slices.Contains(cur.Tasks["t_mix_1"].RequiredWitnesses, "ver-a") &&
		slices.Contains(cur.Tasks["t_mix_2"].RequiredWitnesses, "ver-b"), "WitnessPool mismatch")

	f.report(mems[0].ConversationID, "t_mix_1", "Work 1 output", func(r *ReportWorkRequest) { r.Summary = "Work 1 done" })
	prompt := h.ls.waitSentContains(t, verA.ConversationID, "Independent verifier A brief marker", time.Second)
	wantTrue(t, strings.Contains(prompt, "nex_witness_review") && strings.Contains(prompt, "t_mix_1"), "prompt=%s", prompt)
	wantTrue(t, f.state().Members["ver-a"].KickoffDelivered, "KickoffDelivered")

	var explicitReq SpawnMemberRequest
	noErr(t, json.Unmarshal([]byte(`{"name":"ver-imm","role":"verifier","brief":"Immediate verifier","start_parked":false}`), &explicitReq), "unmarshal")
	explicitReq.SwarmID, explicitReq.CallerConvID = f.id, f.coordConv
	verImm, err := h.mgr.SpawnMember(h.ctx, explicitReq)
	noErr(t, err, "SpawnMember ver-imm")
	wantTrue(t, !verImm.StartParked && len(h.ls.sentFor(verImm.ConversationID)) == 1, "start_parked:false immediate kickoff")
}

func TestClaimNextReadyWorkStealing_BatchPrimitives_TranscriptArchival_AndFinishKill(t *testing.T) {
	h := newTestHarness(t, withBrainDir(), withTiming(40*time.Millisecond, 15*time.Millisecond))
	f := h.initSwarm("conv-coord-batch", "Work-Steal & Batch Swarm", "Verify next_ready, batch review/resolve/kill & transcript archive")
	v1 := f.spawn("v1", RoleVerifier, "")
	w1 := f.spawn("w1", RoleWorker, "")
	w2 := f.spawn("w2", RoleWorker, "")

	f.openAccord("g_open", "Still open", []string{"v1", "w1"}, []AccordOptionSpec{{ID: "go", Title: "Go"}})
	created := f.tasks(
		CreateTaskRequest{Name: "t_down", Purpose: "Depends on lane_a_1", DependsOn: []PendingTaskDep{{TaskName: "lane_a_1", Outcome: nex.TaskAccepted}}},
		CreateTaskRequest{Name: "lane_a_gated", Purpose: "Gated", GateDependencies: []TaskGateDepSpec{{GateID: "g_open", RequiredPhase: nex.AccordPhaseDecided, OptionID: "go"}}},
		CreateTaskRequest{Name: "lane_a_1", Purpose: "A1", Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "lane_a_2", Purpose: "A2", Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "lane_b_1", Purpose: "B1", Witnesses: []string{"v1"}},
	)
	wantEq(t, len(created), 5, "5 tasks created")
	cur := f.state()
	wantEq(t, cur.Tasks["t_down"].Status, TaskStatusWaitingDeps, "t_down waiting_deps")
	wantEq(t, cur.Tasks["lane_a_gated"].Status, TaskStatusWaitingGate, "lane_a_gated waiting_gate")

	_, err := h.mgr.CreateTasksBatch(f.id, f.coordConv, []CreateTaskRequest{
		{Name: "cyc_a", Purpose: "A", DependsOn: []PendingTaskDep{{TaskName: "cyc_b"}}},
		{Name: "cyc_b", Purpose: "B", DependsOn: []PendingTaskDep{{TaskName: "cyc_a"}}},
	})
	wantErr(t, err, "cycle")

	c1, err := h.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: w1.ConversationID, TaskPrefix: "lane_a"})
	wantTrue(t, err == nil && c1.Claimed && !c1.QueueEmpty && c1.Task.Name == "lane_a_1" && c1.RemainingReady == 1, "c1=%+v err=%v", c1, err)
	c2, err := h.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: w1.ConversationID, TaskPrefix: "lane_a", AllowMultiLease: true})
	wantTrue(t, err == nil && c2.Claimed && !c2.QueueEmpty && c2.Task.Name == "lane_a_2" && c2.RemainingReady == 0, "c2=%+v err=%v", c2, err)
	c3, err := h.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: w1.ConversationID, TaskPrefix: "lane_a", AllowMultiLease: true})
	wantTrue(t, err == nil && !c3.Claimed && c3.QueueEmpty, "c3=%+v err=%v", c3, err)

	cb, err := h.mgr.ClaimTasksBatch(f.id, f.coordConv, []ClaimTaskRequest{{TaskName: "lane_b_1", Assignee: "w2"}})
	wantTrue(t, err == nil && len(cb.Claimed) == 1 && cb.Claimed[0].Name == "lane_b_1", "cb=%+v err=%v", cb, err)

	f.report(w1.ConversationID, "lane_a_1", "A1 output")
	f.report(w1.ConversationID, "lane_a_2", "A2 output")
	f.report(w2.ConversationID, "lane_b_1", "B1 output")

	revBatch, err := h.mgr.WitnessReviewBatch(WitnessReviewBatchRequest{
		SwarmID: f.id, CallerConvID: v1.ConversationID,
		Reviews: []WitnessReviewRequest{
			{TaskName: "lane_a_1", Assessment: "A1 verified"},
			{TaskName: "lane_a_2", Assessment: "A2 verified"},
			{TaskName: "lane_b_1", Dissent: true, Assessment: "B1 blocking dissent"},
		},
	})
	wantTrue(t, err == nil && len(revBatch.Reviewed) == 3 && len(revBatch.Errors) == 0, "revBatch=%+v err=%v", revBatch, err)

	resBatch, err := h.mgr.ResolveTasksBatch(ResolveTasksBatchRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, AcceptAllReviewed: true, Reason: "Batch accept clean tasks",
	})
	noErr(t, err, "ResolveTasksBatch")
	wantTrue(t, len(resBatch.Resolved) == 2 && slices.Contains(resBatch.UnlockedTasks, "t_down"), "resBatch=%+v", resBatch)

	transcriptContent := "{\"step\":1,\"msg\":\"hello from w1\"}\n"
	writeTestFile(t, filepath.Join(h.brainDir, w1.ConversationID, ".system_generated", "logs", "transcript.jsonl"), transcriptContent)
	killBatch, err := h.mgr.KillMembersBatch(h.ctx, KillMembersBatchRequest{SwarmID: f.id, CallerConvID: f.coordConv, KillRole: RoleWorker, Force: true})
	wantTrue(t, err == nil && len(killBatch.Killed) == 2, "killBatch=%+v err=%v", killBatch, err)
	rawArchive, err := ReadTranscriptFile(filepath.Join(h.dir, "swarms", f.id, "transcripts", "w1.jsonl.gz"))
	wantTrue(t, err == nil && string(rawArchive) == transcriptContent, "archive err=%v raw=%q", err, string(rawArchive))

	_, err = h.mgr.FinishSwarmWithOptions(h.ctx, f.id, f.coordConv, SwarmStatusCompleted, true)
	wantErr(t, err)
	wantTrue(t, f.state().Members["v1"].State != MemberStateKilled, "v1 untouched after rejected unforced finish")

	finSnap, err := h.mgr.FinishSwarmWithForce(h.ctx, f.id, f.coordConv, SwarmStatusCompleted, true, true, true)
	noErr(t, err, "FinishSwarmWithForce")
	wantTrue(t, finSnap.Status == SwarmStatusCompleted && finSnap.Members["v1"].State == MemberStateKilled, "finSnap=%+v", finSnap)
}

func TestBoardOverhaul_PrefixLookup_Delta_O1_Watermarks_AndLazyHistoricalBoot(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendLocal)
	h := newTestHarness(t, withTiming(40*time.Millisecond, 15*time.Millisecond))
	f := h.initSwarm("conv-coord-board", "Board Overhaul Swarm", "Verify board filters, silent/notify, prefix lookup, O(1) helpers & lazy boot")

	gotID, ok := h.mgr.SwarmIDForConversation(f.coordConv)
	wantTrue(t, ok && gotID == f.id, "SwarmIDForConversation (%q, %v)", gotID, ok)
	counts := h.mgr.SwarmCounts()
	wantTrue(t, counts.Active == 1 && counts.Total == 1, "counts=%+v", counts)
	sums := h.mgr.ListSwarmSummaries()
	wantTrue(t, len(sums) == 1 && sums[0].SwarmID == f.id, "sums=%+v", sums)

	longBrief := strings.Repeat("Detailed brief sentence. ", 25)
	w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Brief = longBrief })
	w2 := f.spawn("w2", RoleWorker, "")
	v1 := f.spawn("v1", RoleVerifier, "")
	wantEq(t, w1.Brief, longBrief, "full brief preserved")

	meta, ok, err := activeconv.ReadConvMeta(h.dir, w1.ConversationID)
	noErr(t, err, "ReadConvMeta w1")
	wantTrue(t, ok && meta.BoardSeq > 0 && meta.SwarmID == f.id, "meta=%+v", meta)

	beforeW1, beforeW2 := len(h.ls.sentFor(w1.ConversationID)), len(h.ls.sentFor(w2.ConversationID))
	f.post(RoleCoordinator, "@w1 silent informational note", func(r *PostBoardRequest) { r.Silent = true })
	f.post(RoleCoordinator, "Cross-referencing @w1 output for @w2", func(r *PostBoardRequest) { r.Notify = []string{"w2"} })
	waitFor(t, 2*time.Second, "Notify=[w2] wakes w2", func() bool {
		return len(h.ls.sentFor(w2.ConversationID)) > beforeW2
	})
	wantEq(t, len(h.ls.sentFor(w1.ConversationID)), beforeW1, "Silent/Notify must not wake w1")

	f.task("t_art", "Artifact test", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t_art", "w1")
	artBody := "# Verified Artifact Payload\nLine 2 of deterministic output."
	repTask := f.report(w1.ConversationID, "t_art", artBody, func(r *ReportWorkRequest) { r.Summary = "Art ready" })
	fullDig, resolvedSlot, ok := h.mgr.TaskArtifactDigest(f.id, "t_art", "")
	wantTrue(t, ok && resolvedSlot == "output" && fullDig == repTask.Artifacts["output"].Digest, "TaskArtifactDigest")
	resDig, rawBytes, err := h.mgr.GetArtifactResolved(f.id, "sha256:"+fullDig[:12])
	wantTrue(t, err == nil && resDig == fullDig && string(rawBytes) == artBody, "12-char prefix lookup")
	_, err = h.mgr.GetArtifact(f.id, fullDig[:8])
	wantErr(t, err)

	longAssess := strings.Repeat("Primary source verification detail. ", 25)
	revTask := f.review(v1.ConversationID, "t_art", false, longAssess)
	wantEq(t, revTask.Reviews[0].Assessment, longAssess, "full assessment preserved")

	fullRes, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, Format: "full", Limit: 100})
	noErr(t, err, "ReadBoard full")
	for _, e := range fullRes.Entries {
		wantTrue(t, e.Action != "member_spawned" || len(e.Text) <= maxSpawnBoardTextLen, "spawn text len=%d", len(e.Text))
		wantTrue(t, e.Action != "witness_reviewed" || len(e.Text) <= maxReviewBoardTextLen, "review text len=%d", len(e.Text))
	}

	prevRes, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID: f.id, CallerConvID: w2.ConversationID, Actions: []string{"work_reported"}, Format: "compact", IncludePreview: 32,
	})
	wantTrue(t, err == nil && len(prevRes.Entries) == 1 && strings.HasPrefix(prevRes.Entries[0].Meta["artifact_preview"], "# Verified Artifact"),
		"prevRes=%+v err=%v", prevRes, err)
	digRes, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: w2.ConversationID, Format: "digest"})
	wantTrue(t, err == nil && digRes.Digest != nil && digRes.Digest.KindCounts[BoardKindCommitment] > 0, "digRes=%+v err=%v", digRes, err)

	_, err = h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: w2.ConversationID})
	noErr(t, err, "advance w2 cursor")
	newPost := f.post(RoleCoordinator, "Single unread post after cursor")
	unreadRes, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: w2.ConversationID})
	wantTrue(t, err == nil && unreadRes.UnreadOnly && len(unreadRes.Entries) == 1 && unreadRes.Entries[0].Seq == newPost.Seq,
		"unreadRes=%+v err=%v", unreadRes, err)

	for i := 0; i < 230; i++ {
		h.mgr.onMemberWokenForConversation(f.id, "w2", w2.ConversationID, uint64(i+1), "stress wake")
	}
	wantTrue(t, len(f.state().Attention) <= maxAttentionEvents, "attention cap")

	f.resolve("t_art", "accept", "ok")
	f.finish(SwarmStatusCompleted, true)
	rawState, err := os.ReadFile(filepath.Join(h.dir, "swarms", f.id, "state.json"))
	noErr(t, err, "read state.json")
	wantTrue(t, !strings.Contains(string(rawState), "\n  "), "expected compact JSON in state.json")
	for _, cid := range []string{w1.ConversationID, f.coordConv} {
		_, ok2, err2 := activeconv.ReadConvMeta(h.dir, cid)
		wantTrue(t, err2 == nil && !ok2, "completed swarm excluded from active_convs (%s)", cid)
	}

	mgr2 := h.reopen()
	lsHist, err := mgr2.getLiveShallow(f.id)
	noErr(t, err, "getLiveShallow")
	lsHist.mu.Lock()
	wantTrue(t, !lsHist.residency.Snapshot().Resident && lsHist.vault == nil && lsHist.artifacts == nil, "expected lazy boot without stores/vault/artifacts")
	lsHist.mu.Unlock()

	_, _ = mgr2.GetSwarm(f.id)
	_ = mgr2.ListSwarmSummaries()
	_, _ = mgr2.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, Limit: 10})
	lsHist.mu.Lock()
	wantTrue(t, !lsHist.residency.Snapshot().Resident && lsHist.vault == nil, "read-only helpers must not hydrate historical stores")
	lsHist.mu.Unlock()

	proofs := f.bind(mgr2).verifyProofs(false)
	wantTrue(t, proofs.AllVerified && proofs.GoalPlanVerified && proofs.TotalChecked == 2, "lazy proofs=%+v", proofs)
}

func TestPhase1To4EdgeCases_Debounce_IdleWitnessRewake_DeltaPriority_ChunkRollback_Clones(t *testing.T) {
	h := newTestHarness(t)
	gotUrgent := h.mgr.waker.resolveDebounceLocked(wakeRequest{urgent: true})
	gotNormal := h.mgr.waker.resolveDebounceLocked(wakeRequest{})
	gotFanIn := h.mgr.waker.resolveDebounceLocked(wakeRequest{fanIn: true})
	wantTrue(t, gotUrgent == 10*time.Millisecond && gotNormal == 200*time.Millisecond && gotFanIn == 800*time.Millisecond,
		"debounces=%v/%v/%v", gotUrgent, gotNormal, gotFanIn)

	h.mgr.SetTimingForTests(20*time.Millisecond, 15*time.Millisecond)
	h.mgr.SetWakeRetryBackoffsForTests(nil)
	h.mgr.SetWitnessStallTimeoutForTests(45 * time.Millisecond)
	h.ls.setStatus("conv-coord-edges", "CASCADE_RUN_STATUS_IDLE")

	f := h.initSwarm("conv-coord-edges", "Edge Cases Swarm", "Verify IDLE witness rewake+escalation, watchdog reconcile, delta priority, chunk rollback, prefix ambiguity & clones")
	w1 := f.spawn("w1", RoleWorker, "")
	vIdle := f.spawn("vidle", RoleVerifier, "")

	h.ls.setStatus(vIdle.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	f.task("t_idle_wit", "Test idle witness rewake & escalation", func(r *CreateTaskRequest) { r.Witnesses = []string{"vidle"} })
	f.claim("t_idle_wit", "w1")
	f.report(w1.ConversationID, "t_idle_wit", "Idle witness check output", func(r *ReportWorkRequest) { r.Summary = "Needs review" })
	time.Sleep(40 * time.Millisecond)
	wantEq(t, len(h.ls.sentFor(vIdle.ConversationID)), 0, "0 sends while vidle RUNNING")

	beforeCoord := len(h.ls.sentFor(f.coordConv))
	h.ls.setStatus(vIdle.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	waitFor(t, 2*time.Second, "idle witness rewake + escalation", func() bool {
		var sawRewake, sawEsc bool
		for _, m := range h.ls.sentFor(vIdle.ConversationID) {
			if strings.Contains(m.Prompt, "LIVENESS RE-WAKE") || strings.Contains(m.Prompt, "reconciled missed wake") {
				sawRewake = true
			}
		}
		for _, m := range h.ls.sentFor(f.coordConv)[beforeCoord:] {
			if strings.Contains(m.Prompt, "WITNESS LIVENESS ESCALATION") && strings.Contains(m.Prompt, "t_idle_wit") {
				sawEsc = true
			}
		}
		return sawRewake && sawEsc
	})

	_, _ = h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: w1.ConversationID})
	f.post(RoleCoordinator, "SILENT-MARKER-DO-NOT-SHOW @w1", func(r *PostBoardRequest) { r.Silent = true })
	f.post(RoleCoordinator, "@w1 PRIORITY-MENTION-MARKER check interface")
	for i := 0; i < 10; i++ {
		f.task("noise_"+string(rune('a'+i)), "Low priority noise card")
	}
	delta := h.mgr.BuildPreInvocationDelta(w1.ConversationID)
	wantTrue(t, !strings.Contains(delta, "SILENT-MARKER-DO-NOT-SHOW") && strings.Contains(delta, "PRIORITY-MENTION-MARKER") &&
		!strings.Contains(delta, "noise_a"), "delta=%s", delta)

	for i := 0; i < 10; i++ {
		f.post(RoleCoordinator, fmt.Sprintf("CONTRACT-DELTA-%02d schema update", i), func(r *PostBoardRequest) {
			r.Channel = DefaultChannelContracts
			r.Silent = true
		})
	}
	deltaOver := h.mgr.BuildPreInvocationDelta(w1.ConversationID)
	wantTrue(t, strings.Contains(deltaOver, "relevant omitted") && strings.Contains(deltaOver, "since_seq="), "deltaOver=%s", deltaOver)

	chunkCap := maxNexumPlanRevisionTasks
	chunkReqs := make([]CreateTaskRequest, chunkCap+2)
	for i := range chunkReqs {
		var outs []string
		if i == chunkCap+1 {
			outs = []string{"dup", "dup"}
		}
		chunkReqs[i] = CreateTaskRequest{Name: fmt.Sprintf("chk_%03d", i), Purpose: "Chunk rollback test task", Outputs: outs}
	}
	_, err := h.mgr.CreateTasksBatch(f.id, f.coordConv, chunkReqs)
	wantErr(t, err)
	afterChunk := f.state()
	wantTrue(t, afterChunk.Tasks[chunkReqs[0].Name] != nil && afterChunk.Tasks[chunkReqs[chunkCap-1].Name] != nil, "chunk-1 preserved")
	wantTrue(t, afterChunk.Tasks[chunkReqs[chunkCap].Name] == nil && afterChunk.Tasks[chunkReqs[chunkCap+1].Name] == nil, "chunk-2 rolled back")

	artDir := t.TempDir()
	as, err := OpenArtifactStore(artDir)
	noErr(t, err, "OpenArtifactStore")
	writeTestFile(t, filepath.Join(artDir, "abcdef012345"+strings.Repeat("1", 52)), "a")
	writeTestFile(t, filepath.Join(artDir, "abcdef012345"+strings.Repeat("2", 52)), "b")
	_, err = as.ResolveDigest("abcdef012345")
	wantErr(t, err, "ambiguous")

	snapCopy := f.state()
	snapCopy.Members["w1"].Brief = "MUTATED"
	snapCopy.Tasks["t_idle_wit"].RequiredWitnesses[0] = "MUTATED"
	snapCopy.Tasks["t_idle_wit"].Artifacts["output"] = nex.ArtifactRef{Digest: "MUTATED"}
	snapFresh := f.state()
	wantTrue(t, snapFresh.Members["w1"].Brief != "MUTATED" &&
		snapFresh.Tasks["t_idle_wit"].RequiredWitnesses[0] != "MUTATED" &&
		snapFresh.Tasks["t_idle_wit"].Artifacts["output"].Digest != "MUTATED", "clone leaked mutation")

	readMeta := func(cid string) activeconv.Meta {
		meta, ok, err := activeconv.ReadConvMeta(h.dir, cid)
		wantTrue(t, err == nil && ok, "ReadConvMeta(%s) err=%v ok=%v", cid, err, ok)
		return meta
	}
	w1Conv := snapFresh.Members["w1"].ConversationID
	beforeTaskSeq := readMeta(w1Conv).BoardSeq
	f.task("t_sync_check", "sync check", func(r *CreateTaskRequest) { r.Witnesses = []string{"w1"} })
	afterTaskSeq := readMeta(w1Conv).BoardSeq
	wantTrue(t, afterTaskSeq > beforeTaskSeq, "CreateTask advances shard board_seq (%d -> %d)", beforeTaskSeq, afterTaskSeq)
	f.openAccord("idx_sync_gate", "idxSyncCh check", []string{"w1", "vidle"}, []AccordOptionSpec{{ID: "yes", Title: "Yes"}, {ID: "no", Title: "No"}})
	waitFor(t, 2*time.Second, "OpenAccord idxSyncCh shard update", func() bool {
		cur := readMeta(w1Conv)
		return cur.BoardSeq > afterTaskSeq && cur.HasPendingAction
	})

	beforeFailW1 := len(h.ls.sentFor(w1Conv))
	h.ls.locked(func() {
		h.ls.failNextSend[w1Conv] = 1
		h.ls.statuses[w1Conv] = "CASCADE_RUN_STATUS_IDLE"
	})
	f.post(RoleCoordinator, "@w1 please check send-error recovery")
	waitFor(t, 2*time.Second, "IDLE reconciliation retry", func() bool { return len(h.ls.sentFor(w1Conv)) > beforeFailW1 })

	f.finish(SwarmStatusCancelled, true)
	h.mgr.watchdog.tick()
	wantTrue(t, len(h.mgr.watchdog.Status().WitnessRewoken) == 0 && len(h.mgr.watchdog.Status().WitnessEscalated) == 0 && len(h.mgr.watchdog.Status().HandledSteps) == 0,
		"watchdog maps pruned after finish")
}

func TestFinishSwarm_RejectsNonCoordinator(t *testing.T) {
	h := newTestHarness(t)
	f := h.initSwarm("conv-coord-fin", "Finish Auth Test", "Reject non-coordinator FinishSwarm")
	w := f.spawn("worker1", RoleWorker, "")
	v := f.spawn("ver1", RoleVerifier, "")
	for _, bad := range []string{w.ConversationID, v.ConversationID} {
		_, err := h.mgr.FinishSwarmWithOptions(h.ctx, f.id, bad, SwarmStatusCompleted, true)
		wantErr(t, err)
		_, err = h.mgr.FinishSwarm(f.id, bad, SwarmStatusCancelled)
		wantErr(t, err)
	}
	after := f.state()
	wantEq(t, after.Status, SwarmStatusActive, "stays active")
	wantTrue(t, after.Members["worker1"].State != MemberStateKilled && after.Members["ver1"].State != MemberStateKilled, "members untouched")
	wantEq(t, f.finish(SwarmStatusCompleted, true).Status, SwarmStatusCompleted, "coordinator finish")
}

func TestResolveSwarmAndMember_RejectsEmptyCallerConvID(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-empty", "Empty Caller Guard", "Fail closed on empty callerConvID")
	for _, caller := range []string{"", "   "} {
		_, _, err := h.mgr.resolveSwarmAndMember(f.id, caller)
		wantErr(t, err)
	}
	_, err := h.mgr.PostBoard(PostBoardRequest{SwarmID: f.id, CallerConvID: "", Text: "spoof"})
	wantErr(t, err)
	_, err = h.mgr.FinishSwarm(f.id, "", SwarmStatusCancelled)
	wantErr(t, err)
	_, err = h.mgr.CreateTask(CreateTaskRequest{SwarmID: f.id, CallerConvID: "", Name: "t_spoof", Purpose: "spoof"})
	wantErr(t, err)
}

func TestSpawnBatch_RejectsWorkerBeforeVaultWrite(t *testing.T) {
	h := newTestHarness(t)
	f := h.initSwarm("conv-coord-vault", "Pre-Vault Auth Test", "Reject worker batch spawn before KeyVault write")
	w := f.spawn("w1", RoleWorker, "")
	_, err := h.mgr.SpawnMemberBatch(h.ctx, SpawnMemberBatchRequest{
		SwarmID: f.id, CallerConvID: w.ConversationID, Name: "rogue", N: 3, Role: RoleWorker, Brief: "unauthorized",
	})
	wantErr(t, err)
	_, err = h.mgr.SpawnMembersMixed(h.ctx, SpawnMembersMixedRequest{
		SwarmID: f.id, CallerConvID: w.ConversationID, Members: []SpawnMemberRequest{{Name: "rogue-mix-1", Role: RoleWorker, Brief: "unauthorized"}},
	})
	wantErr(t, err)
	live := f.live()
	for _, id := range []string{"rogue-1", "rogue-2", "rogue-3", "rogue-mix-1"} {
		_, _, ok, _ := live.vault.Identity(id)
		wantTrue(t, !ok, "no vault identity for %q", id)
	}
}

func TestResolveTasksBatch_SkipsBlockFastDissent(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-bf", "BlockFast Batch Resolve", "Ensure AcceptAllReviewed skips block_fast dissent", func(r *InitSwarmRequest) {
		r.AutoSettle = false
	})
	w := f.spawn("w1", RoleWorker, "")
	v1 := f.spawn("v1", RoleVerifier, "")
	v2 := f.spawn("v2", RoleVerifier, "")

	f.task("t_bf", "Test block_fast", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"v1", "v2"}
		r.DissentPolicy = "block_fast"
	})
	f.selfClaim("t_bf", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1", "v2"} })
	f.report(w.ConversationID, "t_bf", "deliverable")
	f.review(v1.ConversationID, "t_bf", false, "looks ok")
	f.review(v2.ConversationID, "t_bf", true, "blocking defect")

	res, err := h.mgr.ResolveTasksBatch(ResolveTasksBatchRequest{SwarmID: f.id, CallerConvID: f.coordConv, AcceptAllReviewed: true})
	wantTrue(t, err == nil && len(res.Resolved) == 0, "res=%+v err=%v", res, err)
	wantEq(t, f.state().Tasks["t_bf"].Status, TaskStatusReviewed, "t_bf stays Reviewed")
}

func TestWitnessReview_EmptyDissentPolicyBlocksAutoSettle(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-empty-pol", "Empty Dissent Policy", "Ensure legacy empty DissentPolicy blocks AutoSettle", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.MaxAutoRework = 1
	})
	w := f.spawn("w1", RoleWorker, "")
	v1 := f.spawn("v1", RoleVerifier, "")
	f.task("t_legacy", "Legacy task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.selfClaim("t_legacy", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })

	live := f.live()
	live.mu.Lock()
	mutateTaskForTest(live, "t_legacy", func(task *TaskRecord) { task.DissentPolicy = "" })
	live.mu.Unlock()

	f.report(w.ConversationID, "t_legacy", "deliverable")
	revTask := f.review(v1.ConversationID, "t_legacy", true, "defect found")
	wantTrue(t, revTask.Status != TaskStatusAccepted && revTask.Generation == 2 && revTask.Status == TaskStatusActive, "revTask=%+v", revTask)
}

func TestSwitchModel_EnforcesRankAndWitnessFamily(t *testing.T) {
	wantErr(t, checkModelRankCap(4, 3))
	noErr(t, checkModelRankCap(3, 3), "rank 3/3")
	noErr(t, checkModelRankCap(4, 0), "uncapped rank")

	h := newTestHarness(t)
	f := h.initSwarm("conv-coord-switch", "SwitchModel Guard Test", "Guard active witness family switch and cost rank")
	live := f.live()
	live.mu.Lock()
	wantEq(t, live.maxCostTierRankLocked(), 0, "default maxCostTierRankLocked")
	live.mu.Unlock()

	w := f.spawn("w1", RoleWorker, "pro")
	vGoog := f.spawn("v_goog", RoleVerifier, "pro")
	f.task("t_fam", "Dual family test", func(r *CreateTaskRequest) { r.Witnesses = []string{"v_goog"} })
	f.selfClaim("t_fam", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{"v_goog"} })
	var err error

	_, err = h.mgr.SwitchModel(h.ctx, f.id, vGoog.ConversationID, "v_goog", "opus")
	wantErr(t, err)
	mem, err := h.mgr.SwitchModel(h.ctx, f.id, vGoog.ConversationID, "v_goog", "flash-lite")
	wantTrue(t, err == nil && mem.ModelFamily == "google", "same-family switch err=%v", err)
	mem, err = h.mgr.SwitchModel(h.ctx, f.id, f.coordConv, "v_goog", "opus")
	wantTrue(t, err == nil && mem.ModelFamily == "anthropic", "coord switch err=%v", err)
	f.resolve("t_fam", "incomplete", "done testing")
	mem, err = h.mgr.SwitchModel(h.ctx, f.id, vGoog.ConversationID, "v_goog", "pro")
	wantTrue(t, err == nil && mem.ModelFamily == "google", "terminal switch err=%v", err)
}

func TestKillMembersBatch_ClosesRemoteComlink(t *testing.T) {
	h := newTestHarness(t, withFed())
	f := h.initSwarm("conv-coord-kill-batch", "KillBatch Comlink", "Verify KillMembersBatch closes TransportComlink members")
	f.spawn("rem-w1", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-remote"
	})
	loc := f.spawn("loc-w1", RoleWorker, "")
	res, err := h.mgr.KillMembersBatch(h.ctx, KillMembersBatchRequest{SwarmID: f.id, CallerConvID: f.coordConv, KillAll: true})
	wantTrue(t, err == nil && len(res.Killed) == 2, "res=%+v err=%v", res, err)
	closed := h.fed.closedNames()
	wantTrue(t, len(closed) == 1 && closed[0] == "rem-w1", "closed=%v", closed)
	wantTrue(t, slices.Contains(h.ls.cancelledList(), loc.ConversationID), "local cancelled")
}

func TestVerifySwarmProofs_DetectsTamperedGoalPlan(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-tamper", "GoalPlan Verification", "Verify GoalPlan signature & anchors")
	w := f.spawn("w1", RoleWorker, "")
	v1 := f.spawn("v1", RoleVerifier, "")
	f.task("t_anchor", "Anchored task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.selfClaim("t_anchor", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })
	f.complete("t_anchor", w.ConversationID, v1.ConversationID, "ok")

	f.openAccord("g_anchor", "Anchor check", []string{"v1"}, []AccordOptionSpec{{ID: "opt1", Title: "Opt 1"}}, func(r *OpenAccordRequest) {
		r.AllowProposals = true
	})
	for _, caller := range []string{w.ConversationID, f.coordConv} {
		_, err := h.mgr.ProposeAccordOption(ProposeOptionRequest{
			SwarmID: f.id, CallerConvID: caller, GateID: "g_anchor", Option: AccordOptionSpec{ID: "bad", Title: "Bad"},
		})
		wantErr(t, err)
	}

	rep := f.verifyProofs(false)
	wantTrue(t, rep.AllVerified && rep.GoalPlanVerified && rep.TotalChecked == 2 &&
		rep.Items[0].Kind == "task_handoff" && rep.Items[len(rep.Items)-1].Kind == "goal_plan" && rep.Items[len(rep.Items)-1].Verified, "rep=%+v", rep)

	live := f.live()
	swapMeta := func(name string, mutate func(*SwarmSnapshot)) {
		live.mu.Lock()
		original := live.aggregate.Metadata()
		mutateMetadataForTest(live, mutate)
		live.mu.Unlock()
		bad, err := h.mgr.VerifySwarmProofs(f.id, false)
		wantTrue(t, err == nil && !bad.AllVerified && !bad.GoalPlanVerified, "%s passed: %+v", name, bad)
		live.mu.Lock()
		live.aggregate.RestoreMetadata(original)
		live.mu.Unlock()
	}
	swapMeta("TamperPlanHead", func(st *SwarmSnapshot) { st.NexumPlanHead = strings.Repeat("0", len(st.NexumPlanHead)) })
	swapMeta("EmptyGoalID", func(st *SwarmSnapshot) { st.NexumGoalID = "" })
	live.mu.Lock()
	original, order := live.aggregate.Accords().Snapshot(), live.aggregate.Accords().Order()
	forged := live.aggregate.Accords().Snapshot()
	forged["g_anchor"].AccordID = "forged-accord-id"
	live.aggregate.Accords().Restore(forged, order)
	live.mu.Unlock()
	forgedProof, err := h.mgr.VerifySwarmProofs(f.id, false)
	wantTrue(t, err == nil && !forgedProof.AllVerified && !forgedProof.GoalPlanVerified, "forged Accord passed verification: %+v", forgedProof)
	live.mu.Lock()
	live.aggregate.Accords().Restore(original, order)
	live.mu.Unlock()
	live.mu.Lock()
	originalMember := live.aggregate.Member(RoleCoordinator)
	mutateMemberForTest(live, RoleCoordinator, func(m *MemberRecord) { m.PublicID = "forged-pub" })
	live.mu.Unlock()
	badRep, bErr := h.mgr.VerifySwarmProofs(f.id, false)
	wantTrue(t, bErr == nil && !badRep.AllVerified && !badRep.GoalPlanVerified, "ForgedPlannerPub badRep=%+v err=%v", badRep, bErr)
	live.mu.Lock()
	mutateMemberForTest(live, RoleCoordinator, func(m *MemberRecord) { *m = *originalMember })
	live.mu.Unlock()
}

func TestLateSpawnedWorkerCursorStartsAtHead(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-cursor", "Late Spawn Cursor", "Skip stale Wave-1 board entries on late spawn")
	for i := 1; i <= 30; i++ {
		f.post(RoleCoordinator, fmt.Sprintf("Wave-1 chatter #%d", i), func(r *PostBoardRequest) { r.Silent = true })
	}
	preSeq := f.state().BoardSeq
	wantTrue(t, preSeq >= 31, "preSeq=%d", preSeq)

	lateW := f.spawn("wave2-w1", RoleWorker, "")
	wantTrue(t, lateW.LastReadSeq == preSeq && lateW.LastSeenPromptSeq == preSeq, "cursors=(%d,%d) vs %d", lateW.LastReadSeq, lateW.LastSeenPromptSeq, preSeq)

	res, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: lateW.ConversationID})
	wantTrue(t, err == nil && res.UnreadOnly && res.AppliedSinceSeq == preSeq &&
		len(res.Entries) == 1 && res.Entries[0].Action == "member_spawned" && res.Entries[0].Seq == preSeq+1, "res=%+v err=%v", res, err)
}

func TestWatchdogSupervisor_LiteQuotaSpilloverAndRetries(t *testing.T) {
	h := newTestHarness(t)
	h.ls.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 3.5 Flash Lite", ModelEnum: "MODEL_GEMINI_FLASH_LITE", QuotaKnown: true, QuotaPct: 0},
		{Label: "Gemini Flash Next", ModelEnum: "MODEL_GEMINI_FLASH_NEXT", QuotaKnown: true, QuotaPct: 80},
	})
	f := h.initSwarm("conv-wd-coord", "Watchdog Quota Spillover", "Verify ask_question supervisor spillover and retries")
	target := watchedMember{swarmID: f.id, swarmGoal: f.snap.GoalPurpose, memberName: "w1", convID: "conv-w1", permissionPolicy: schema.PermissionPolicyYOLO}
	ws := lsclient.WaitingStep{
		ConversationID: "conv-w1", TrajectoryID: "traj-1", StepIndex: 1, Kind: "ask_question",
		Questions: []lsclient.AskQuestionEntry{{Question: "Choose mode?", Options: []lsclient.AskQuestionOption{{ID: "opt1", Text: "Fast"}, {ID: "opt2", Text: "Safe"}}}},
	}

	answers := h.mgr.watchdog.answerWorkerQuestions(h.ctx, target, ws)
	wantTrue(t, len(answers) == 1 && len(answers[0].SelectedOptionIDs) == 1 && answers[0].SelectedOptionIDs[0] == "opt1", "answers=%+v", answers)
	supConv := h.mgr.watchdog.SupervisorConversation(f.id)
	sent := h.ls.sentFor(supConv)
	wantTrue(t, len(sent) == 1 && sent[0].PlanModel == "MODEL_GEMINI_FLASH_NEXT", "spillover sent=%+v", sent)

	h.ls.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 3.5 Flash Lite", ModelEnum: "MODEL_GEMINI_FLASH_LITE", QuotaKnown: true, QuotaPct: 90},
		{Label: "Gemini Flash Next", ModelEnum: "MODEL_GEMINI_FLASH_NEXT", QuotaKnown: true, QuotaPct: 80},
	})
	h.ls.locked(func() { h.ls.failNextSend[supConv] = 1 })
	h.ls.enqueueReplies(supConv, `{"answers":[{"question_index":0,"selected_option_ids":["opt2"],"write_in_response":"Recovered via flash-next"}]}`)

	answers2 := h.mgr.watchdog.answerWorkerQuestions(h.ctx, target, ws)
	wantTrue(t, len(answers2) == 1 && len(answers2[0].SelectedOptionIDs) == 1 && answers2[0].SelectedOptionIDs[0] == "opt2", "answers2=%+v", answers2)
	sent = h.ls.sentFor(supConv)
	wantTrue(t, len(sent) == 2 && sent[1].PlanModel == "MODEL_GEMINI_FLASH_NEXT", "retry sent=%+v", sent)

	h.ls.enqueueReplies(supConv,
		`Sorry, I am not sure what JSON format you want.`,
		`{"answers":[{"question_index":0,"selected_option_ids":["opt2"],"write_in_response":"Coordinator JSON retry"}]}`,
	)
	answers3 := h.mgr.watchdog.answerWorkerQuestions(h.ctx, target, ws)
	wantTrue(t, len(answers3) == 1 && answers3[0].WriteInResponse == "Coordinator JSON retry", "answers3=%+v", answers3)
	sent = h.ls.sentFor(supConv)
	wantTrue(t, len(sent) == 4 && sent[2].PlanModel == "MODEL_GEMINI_FLASH_LITE" && sent[3].PlanModel == "MODEL_GEMINI_PRO",
		"turn3/4 sent=%+v (%s)", sent, schema.DefaultCoordinatorModel)
}

func TestKillMembersBatch_SingularPluralWording(t *testing.T) {
	h := newTestHarness(t)
	f := h.initSwarm("conv-coord-kill-wording", "KillBatch Wording", "Verify singular/plural batch kill and shared detach board messages")
	spawnMany := func(names []string, inherited bool) {
		for _, name := range names {
			f.spawn(name, RoleWorker, "")
			if inherited {
				live := f.live()
				live.mu.Lock()
				if m := live.aggregate.Member(name); m != nil {
					mutateMemberForTest(live, name, func(m *MemberRecord) { m.Inherited = true })
				}
				live.mu.Unlock()
			}
		}
	}
	cases := []struct {
		local, shared []string
		want          string
	}{
		{[]string{"loc-1"}, []string{"shr-1"}, "Batch killed 1 member (@loc-1); detached 1 shared member (@shr-1, active sessions preserved)"},
		{[]string{"loc-2", "loc-3"}, nil, "Batch killed 2 members: @loc-2, @loc-3"},
		{[]string{"loc-4"}, []string{"shr-2", "shr-3"}, "Batch killed 1 member (@loc-4); detached 2 shared members (@shr-2, @shr-3, active sessions preserved)"},
	}
	for _, tc := range cases {
		spawnMany(tc.local, false)
		spawnMany(tc.shared, true)
		_, err := h.mgr.KillMembersBatch(h.ctx, KillMembersBatchRequest{
			SwarmID: f.id, CallerConvID: f.coordConv, Names: append(slices.Clone(tc.local), tc.shared...),
		})
		noErr(t, err, "KillMembersBatch")
	}

	entries, _, err := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 50)
	noErr(t, err, "ReadBoard")
	var batchTexts []string
	for _, e := range entries {
		if e.Action == "members_batch_killed" {
			batchTexts = append(batchTexts, e.Text)
		}
	}
	wantEq(t, len(batchTexts), len(cases), "members_batch_killed count")
	for i, tc := range cases {
		wantEq(t, batchTexts[i], tc.want, fmt.Sprintf("case %d", i+1))
	}
}

func TestWakePromptsPreserveLongAcceptanceCriteria(t *testing.T) {
	h := newTestHarness(t)
	longPurpose := "Implement full multi-stage verification pipeline across all submodules including edge cases for singular/plural formatting, UTF-8 boundary truncation, witness calibration, and persistent state recovery without dropping any required constraints. PURPOSE_TAIL_MARKER"
	longCriteria := "(1) Fix singular/plural wording in KillMembersBatch for both killed and detached shared members. " +
		"(2) Raise Purpose and AcceptanceCriteria truncation limit to 2000 bytes with explicit truncation suffix across claim, MarkWait, WorkReport, PreInvocation, pending-work, and active-lease recovery. " +
		"(3) Add comprehensive unit tests verifying >400-char multi-criterion AcceptanceCriteria preservation end-to-end. " +
		"(4) Verify all swarm package tests pass cleanly without regressions. CRITERIA_TAIL_MARKER"
	wantTrue(t, len(longPurpose) > 200 && len(longCriteria) > 400, "fixture lengths %d/%d", len(longPurpose), len(longCriteria))
	wantEq(t, truncateWakeTaskText(longCriteria, maxWakeTaskTextLen), longCriteria, "verbatim <=2000B")

	trunc := truncateWakeTaskText(strings.Repeat("a", maxWakeTaskTextLen+150), maxWakeTaskTextLen)
	wantTrue(t, len(trunc) <= maxWakeTaskTextLen && strings.HasSuffix(trunc, wakeTaskTextTruncatedSuffix), "trunc len=%d", len(trunc))

	autoDispatch := true
	f := h.initSwarm("conv-coord-long-criteria", "Long Criteria Preservation", "Verify >400-char AcceptanceCriteria and Purpose survive wake/review/recovery prompts", func(r *InitSwarmRequest) {
		r.AutoDispatch = &autoDispatch
	})
	w1 := f.spawn("w1", RoleWorker, "", parked)
	w2 := f.spawn("w2", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = false })
	v1 := f.spawn("v1", RoleVerifier, "", parked)

	f.tasks(
		CreateTaskRequest{Name: "t_claim", Purpose: longPurpose, AcceptanceCriteria: longCriteria, Witnesses: []string{"v1"}},
		CreateTaskRequest{Name: "t_steal", Purpose: longPurpose, AcceptanceCriteria: longCriteria, Witnesses: []string{"v1"}},
	)

	f.claim("t_claim", "w1")
	claimMsg := h.ls.waitSentContains(t, w1.ConversationID, "PURPOSE_TAIL_MARKER", 3*time.Second)
	wantContains(t, claimMsg, "CRITERIA_TAIL_MARKER", "claim wake criteria")

	wrSteal, err := h.mgr.MarkWait(f.id, w2.ConversationID, "mentions")
	wantTrue(t, err == nil && !wrSteal.Parked && strings.Contains(wrSteal.Reason, "PURPOSE_TAIL_MARKER") &&
		strings.Contains(wrSteal.Reason, "CRITERIA_TAIL_MARKER"), "wrSteal=%+v err=%v", wrSteal, err)

	f.report(w2.ConversationID, "t_steal", "All checks passed for t_steal.", func(r *ReportWorkRequest) { r.Summary = "Completed t_steal" })
	h.ls.waitSentContains(t, v1.ConversationID, "CRITERIA_TAIL_MARKER", 3*time.Second)

	live := f.live()
	live.mu.Lock()
	pw, _ := live.collectPendingWorkLocked(live.aggregate.Member("v1"))
	live.mu.Unlock()
	wantTrue(t, len(pw.PendingReviews) == 1 && strings.Contains(pw.PendingReviews[0].AcceptanceCriteria, "CRITERIA_TAIL_MARKER"), "pw=%+v", pw.PendingReviews)
	wantContains(t, h.mgr.BuildPreInvocationDelta(v1.ConversationID), "CRITERIA_TAIL_MARKER", "BuildPreInvocationDelta")

	beforeRec := len(h.ls.sentFor(w1.ConversationID))
	h.mgr.recoverStalledActiveTask(stalledActiveTask{
		swarmID: f.id, taskName: "t_claim", generation: 1, assignee: "w1",
		assigneeConvID: w1.ConversationID, purpose: longPurpose, criteria: longCriteria,
	})
	waitFor(t, 3*time.Second, "recovery wake", func() bool { return len(h.ls.sentFor(w1.ConversationID)) > beforeRec })
	recMsgs := h.ls.sentFor(w1.ConversationID)
	recMsg := recMsgs[len(recMsgs)-1].Prompt
	wantTrue(t, strings.Contains(recMsg, "PURPOSE_TAIL_MARKER") && strings.Contains(recMsg, "CRITERIA_TAIL_MARKER"), "recMsg=%s", recMsg)
}

func TestSubmitRemoteWorkReport_ParksWorkerToWaiting(t *testing.T) {
	h := newTestHarness(t, withFed())
	autoDisp := false
	f := h.initSwarm("coord-remote-park", "Remote Park Test", "Verify remote Comlink worker returns to waiting after report", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = &autoDisp
	})
	f.spawn("ver-r", RoleVerifier, "", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-ver"
		r.StartParked = true
	})
	f.task("t_remote_1", "run remotely", func(r *CreateTaskRequest) { r.Witnesses = []string{"ver-r"} })
	f.spawn("w-r", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-w1"
		r.StartParked = true
	})
	f.claim("t_remote_1", "w-r", func(r *ClaimTaskRequest) { r.Witnesses = []string{"ver-r"} })
	wantEq(t, f.state().Members["w-r"].State, MemberStateWorking, "w-r working after claim")

	_, err := h.mgr.SubmitRemoteWorkReportForGeneration(f.id, "w-r", "t_remote_1", "done payload", "done summary", "output", nex.WorkCompleted, nil, 1)
	noErr(t, err, "SubmitRemoteWorkReportForGeneration")
	m := f.state().Members["w-r"]
	wantTrue(t, m.State == MemberStateWaiting && m.WaitingExplicit, "w-r after remote report: %+v", m)
}
