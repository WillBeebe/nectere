package swarm

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func decodeRemoteCompletionProof(t *testing.T, raw []byte) RemoteCompletionProof {
	t.Helper()
	var env struct {
		Proof RemoteCompletionProof
	}
	noErr(t, json.Unmarshal(raw, &env), "decode RemoteCompletionProof")
	if len(env.Proof.Transcript.Stages) == 0 {
		t.Fatalf("missing stages in reconstructed transcript: %+v", env.Proof.Transcript)
	}
	noErr(t, nex.VerifyProtocolV3Transcript(env.Proof.Spec, env.Proof.Transcript), "VerifyProtocolV3Transcript")
	head, err := nex.ComputeProtocolV3TranscriptDigest(env.Proof.Spec, env.Proof.Transcript)
	noErr(t, err, "ComputeProtocolV3TranscriptDigest")
	wantEq(t, head, env.Proof.Head, "reconstructed proof head")
	return env.Proof
}

func TestReviewPrefixReconstruction_ProgressivePendingAcceptedAndRejected(t *testing.T) {
	t.Run("3_witness_pending_pending_accepted_and_outcome_evidence", func(t *testing.T) {
		dir := t.TempDir()
		mgr, err := NewManager(newFakeSwarmLS(), dir, dir, nil)
		noErr(t, err, "NewManager")
		t.Cleanup(mgr.Close)

		ctx := context.Background()
		const coordConv = "conv-prefix-coord"
		s, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             "Progressive Review Prefix Swarm",
			GoalPurpose:       "Verify pending -> pending -> accepted prefixes",
			CoordinatorConvID: coordConv,
		})
		noErr(t, err, "InitSwarm")

		w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s.SwarmID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "worker", StartParked: true})
		noErr(t, err, "spawn w1")
		v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s.SwarmID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "v1", StartParked: true})
		noErr(t, err, "spawn v1")
		v2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s.SwarmID, CallerConvID: coordConv, Name: "v2", Role: RoleVerifier, Brief: "v2", StartParked: true})
		noErr(t, err, "spawn v2")
		v3, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s.SwarmID, CallerConvID: coordConv, Name: "v3", Role: RoleVerifier, Brief: "v3", StartParked: true})
		noErr(t, err, "spawn v3")

		_, err = mgr.CreateTasksBatch(s.SwarmID, coordConv, []CreateTaskRequest{{
			Name:          "t1",
			Purpose:       "multi-witness patch work",
			Witnesses:     []string{"v1", "v2", "v3"},
			DissentPolicy: "block",
			Outputs:       []string{"output", "patch"},
		}})
		noErr(t, err, "CreateTasksBatch")
		_, err = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s.SwarmID, CallerConvID: coordConv, TaskName: "t1", Assignee: "w1"})
		noErr(t, err, "ClaimTask")

		patch := "--- a/file.go\n+++ b/file.go\n@@ -1 +1 @@\n-old\n+new\n"
		_, err = mgr.ReportWork(ReportWorkRequest{
			SwarmID: s.SwarmID, CallerConvID: w.ConversationID, TaskName: "t1",
			Content: "done", Summary: "implemented feature", Slot: "output",
			AdditionalSlots: map[string]string{"patch": patch},
		})
		noErr(t, err, "ReportWork")

		snap, ok := mgr.GetSwarmReadOnly(s.SwarmID)
		wantTrue(t, ok && snap != nil, "GetSwarmReadOnly")
		task := snap.Tasks["t1"]

		// Pre-review report receipt preserves empty Status and zero Reviews.
		rawPreRep, err := mgr.RemoteCompletionReceipt(s.SwarmID, "w1", "t1", task.Generation, "task_dispatch", task.TaskID)
		noErr(t, err, "pre-review task_dispatch receipt")
		preRep := decodeRemoteCompletionProof(t, rawPreRep)
		wantEq(t, preRep.Transcript.Stages[0].Status, nex.QuorumStatus(""), "pre-review stage status")
		wantEq(t, len(preRep.Transcript.Stages[0].Reviews), 0, "pre-review reviews count")

		// Review 1/3 (v1 approves, RequiredM=3, TotalN=3) -> QuorumPending.
		_, err = mgr.WitnessReview(WitnessReviewRequest{SwarmID: s.SwarmID, CallerConvID: v1.ConversationID, TaskName: "t1", Assessment: "v1 ok"})
		noErr(t, err, "WitnessReview v1")
		snap, _ = mgr.GetSwarmReadOnly(s.SwarmID)
		task = snap.Tasks["t1"]
		rawR1, err := mgr.RemoteCompletionReceipt(s.SwarmID, "v1", "t1", task.Generation, "review_request", task.TaskID)
		noErr(t, err, "review_request v1 pending receipt")
		proofR1 := decodeRemoteCompletionProof(t, rawR1)
		wantEq(t, proofR1.Transcript.Stages[0].Status, nex.QuorumPending, "v1 prefix status")
		wantEq(t, len(proofR1.Transcript.Stages[0].Reviews), 1, "v1 prefix reviews")
		wantEq(t, proofR1.Head, task.Reviews[0].ReceiptHash, "v1 receipt hash")

		// Review 2/3 (v2 approves) -> still QuorumPending (2 approvals < 3).
		_, err = mgr.WitnessReview(WitnessReviewRequest{SwarmID: s.SwarmID, CallerConvID: v2.ConversationID, TaskName: "t1", Assessment: "v2 ok"})
		noErr(t, err, "WitnessReview v2")
		snap, _ = mgr.GetSwarmReadOnly(s.SwarmID)
		task = snap.Tasks["t1"]
		rawR2, err := mgr.RemoteCompletionReceipt(s.SwarmID, "v2", "t1", task.Generation, "review_request", task.TaskID)
		noErr(t, err, "review_request v2 pending receipt")
		proofR2 := decodeRemoteCompletionProof(t, rawR2)
		wantEq(t, proofR2.Transcript.Stages[0].Status, nex.QuorumPending, "v2 prefix status")
		wantEq(t, len(proofR2.Transcript.Stages[0].Reviews), 2, "v2 prefix reviews")
		wantEq(t, proofR2.Head, task.Reviews[1].ReceiptHash, "v2 receipt hash")

		// Review 3/3 (v3 approves) -> QuorumAccepted (3 approvals >= 3).
		_, err = mgr.WitnessReview(WitnessReviewRequest{SwarmID: s.SwarmID, CallerConvID: v3.ConversationID, TaskName: "t1", Assessment: "v3 ok"})
		noErr(t, err, "WitnessReview v3")
		snap, _ = mgr.GetSwarmReadOnly(s.SwarmID)
		task = snap.Tasks["t1"]
		rawR3, err := mgr.RemoteCompletionReceipt(s.SwarmID, "v3", "t1", task.Generation, "review_request", task.TaskID)
		noErr(t, err, "review_request v3 accepted receipt")
		proofR3 := decodeRemoteCompletionProof(t, rawR3)
		wantEq(t, proofR3.Transcript.Stages[0].Status, nex.QuorumAccepted, "v3 prefix status")
		wantEq(t, len(proofR3.Transcript.Stages[0].Reviews), 3, "v3 prefix reviews")
		wantEq(t, proofR3.Head, task.Reviews[2].ReceiptHash, "v3 receipt hash")

		// Earlier prefixes AND pre-review task_dispatch remain independently recoverable after 3/3!
		rawR1Again, err := mgr.RemoteCompletionReceipt(s.SwarmID, "v1", "t1", task.Generation, "review_request", task.TaskID)
		noErr(t, err, "v1 prefix still recoverable after 3/3")
		wantEq(t, decodeRemoteCompletionProof(t, rawR1Again).Head, task.Reviews[0].ReceiptHash, "v1 historical receipt")
		rawPostRep, err := mgr.RemoteCompletionReceipt(s.SwarmID, "w1", "t1", task.Generation, "task_dispatch", task.TaskID)
		noErr(t, err, "task_dispatch after reviews")
		postRep := decodeRemoteCompletionProof(t, rawPostRep)
		wantEq(t, postRep.Transcript.Stages[0].Status, nex.QuorumStatus(""), "post-review task_dispatch preserves empty status")
		wantEq(t, len(postRep.Transcript.Stages[0].Reviews), 0, "post-review task_dispatch strips reviews")

		// Finalize accept -> indexOutcomeHandoff reconstructs all 3 progressive prefixes cleanly!
		_, err = mgr.ResolveTask(ResolveTaskRequest{SwarmID: s.SwarmID, CallerConvID: coordConv, TaskName: "t1", Outcome: "accept"})
		noErr(t, err, "ResolveTask accept")
		snap, _ = mgr.GetSwarmReadOnly(s.SwarmID)
		task = snap.Tasks["t1"]
		out := mgr.OutcomeForCaller(snap, ComputeEffectiveTaskStats(snap), coordConv)
		wantEq(t, out.Acceptance, "accepted", "outcome acceptance")
		wantEq(t, out.Verification, "reviewed", "outcome verification")
		wantTrue(t, strings.Contains(out.Text, "Signed handoff verified"), "outcome text=%q", out.Text)
		wantTrue(t, slices.Contains(out.Actions, "inspect_changes"), "actions=%v", out.Actions)

		page, err := mgr.OutcomePatch(s.SwarmID, "t1", task.Generation, task.ReportHash, task.Artifacts["patch"].Digest, 0)
		noErr(t, err, "OutcomePatch")
		wantEq(t, page.Content, patch, "patch content")
	})

	t.Run("2_witness_pending_to_rejected_receipt", func(t *testing.T) {
		f := newCollabFix(t, false, 2)
		f.spawn("worker", RoleWorker, "flash-lite")
		f.spawn("first", RoleVerifier, "opus-high")
		f.spawn("second", RoleVerifier, "pro")
		f.task("t_rej", "verify pending -> rejected", func(r *CreateTaskRequest) {
			r.Witnesses = []string{"first", "second"}
		})
		f.claim("t_rej", "worker")
		f.report("worker", "t_rej", "candidate work")
		f.review("first", "t_rej", false, "looks ok")

		task := f.state().Tasks["t_rej"]
		rawFirst, err := f.mgr.RemoteCompletionReceipt(f.id, "first", "t_rej", task.Generation, "review_request", task.TaskID)
		noErr(t, err, "first pending receipt")
		p1 := decodeRemoteCompletionProof(t, rawFirst)
		wantEq(t, p1.Transcript.Stages[0].Status, nex.QuorumPending, "first review status")
		wantEq(t, p1.Head, task.Reviews[0].ReceiptHash, "first receipt hash")

		f.review("second", "t_rej", true, "blocking defect")
		task = f.state().Tasks["t_rej"]
		rawSecond, err := f.mgr.RemoteCompletionReceipt(f.id, "second", "t_rej", task.Generation, "review_request", task.TaskID)
		noErr(t, err, "second rejected receipt")
		p2 := decodeRemoteCompletionProof(t, rawSecond)
		wantEq(t, p2.Transcript.Stages[0].Status, nex.QuorumRejected, "second review status")
		wantEq(t, p2.Head, task.Reviews[1].ReceiptHash, "second receipt hash")

		// First witness's earlier pending prefix remains intact after second dissent.
		rawFirstAfter, err := f.mgr.RemoteCompletionReceipt(f.id, "first", "t_rej", task.Generation, "review_request", task.TaskID)
		noErr(t, err, "first receipt after second dissent")
		wantEq(t, decodeRemoteCompletionProof(t, rawFirstAfter).Transcript.Stages[0].Status, nex.QuorumPending, "first historical status preserved")
	})
}

func TestReviewPrefix_StageOverridesWorkerFamilyAndTamperRejection(t *testing.T) {
	coord, _ := nex.NewIdentity()
	worker, _ := nex.NewIdentity()
	w1, _ := nex.NewIdentity()
	w2, _ := nex.NewIdentity()
	cp, _ := coord.Public()
	wp, _ := worker.Public()
	p1, _ := w1.Public()
	p2, _ := w2.Public()

	protoID := nex.Hash("prefix-helper-test")
	spec := nex.ProtocolSpecV3{
		Version:      nex.ProtocolVersionV3,
		ProtocolID:   protoID,
		Nonce:        "prefix-helper",
		Purpose:      "test prefix reconstruction with stage policy/quorum overrides",
		Participants: []nex.Public{cp, wp, p1, p2},
		ReviewPolicy: nex.GradedReviewPolicy{BlockOnCritical: true, MinAverageScore: 0.9},
		Stages: []nex.StageSpec{{
			ID:               "exec",
			Name:             "exec",
			Kind:             nex.StageKindWork,
			Entry:            true,
			Terminal:         true,
			Quorum:           &nex.WitnessQuorum{RequiredM: 1, TotalN: 2, RequireStrictCrossFamily: true},
			ReviewPolicy:     &nex.GradedReviewPolicy{BlockOnCritical: false, MinAverageScore: 0.5},
			AllowedWorkers:   []string{wp.ID()},
			AllowedWitnesses: []string{p1.ID(), p2.ID()},
			AllowedDeciders:  []string{cp.ID()},
		}},
	}
	specDigest, err := spec.Digest()
	noErr(t, err, "spec.Digest")
	repDigest := nex.Hash("payload")
	rep, err := nex.SignStageReport(worker, nex.StageReport{
		ProtocolID:  protoID,
		SpecDigest:  specDigest,
		StageID:     "exec",
		WorkerID:    wp.ID(),
		ModelFamily: "google",
		Digest:      repDigest,
		Summary:     "summary",
		SubmittedAt: 1,
	})
	noErr(t, err, "SignStageReport")
	ch, err := nex.ComputeReviewChallengeDigest(spec, "exec", repDigest)
	noErr(t, err, "ComputeReviewChallengeDigest")
	revSameFamily, err := nex.SignGradedReview(w1, nex.GradedReview{
		ProtocolID: protoID, StageID: "exec", TargetDigest: repDigest, ReviewerID: p1.ID(),
		ModelFamily: "google", Severity: nex.SeverityAdvisory, Approve: true, Score: 0.7,
		Assessment: "same family", ChallengeDigest: ch,
	})
	noErr(t, err, "SignGradedReview 1")
	revCrossFamily, err := nex.SignGradedReview(w2, nex.GradedReview{
		ProtocolID: protoID, StageID: "exec", TargetDigest: repDigest, ReviewerID: p2.ID(),
		ModelFamily: "anthropic", Severity: nex.SeverityCritical, Approve: true, Score: 0.7,
		Assessment: "cross family critical override", ChallengeDigest: ch,
	})
	noErr(t, err, "SignGradedReview 2")

	fullStage := nex.StageExecution{
		StageID: "exec",
		Report:  &rep,
		Reviews: []nex.GradedReview{revSameFamily, revCrossFamily},
	}

	// Prefix 1: same family ("google") under RequireStrictCrossFamily -> QuorumPending (1 blocking <= 2-1).
	p1Tx, _, err := reconstructStageReviewPrefix(spec, protoID, fullStage, 1)
	noErr(t, err, "prefix 1")
	wantEq(t, p1Tx.Stages[0].Status, nex.QuorumPending, "prefix 1 cross-family blocked -> pending")
	noErr(t, nex.VerifyProtocolV3Transcript(spec, p1Tx), "verify prefix 1")

	// Prefix 2: distinct family ("anthropic") + StageSpec.ReviewPolicy BlockOnCritical:false, MinAverageScore:0.5 -> QuorumAccepted.
	p2Tx, _, err := reconstructStageReviewPrefix(spec, protoID, fullStage, 2)
	noErr(t, err, "prefix 2")
	wantEq(t, p2Tx.Stages[0].Status, nex.QuorumAccepted, "prefix 2 distinct family + stage policy -> accepted")
	noErr(t, nex.VerifyProtocolV3Transcript(spec, p2Tx), "verify prefix 2")

	// Tampered StageExecution.Status must fail VerifyProtocolV3Transcript.
	tampered := p2Tx
	tampered.Stages = slices.Clone(p2Tx.Stages)
	tampered.Stages[0].Status = nex.QuorumRejected
	if err := nex.VerifyProtocolV3Transcript(spec, tampered); err == nil {
		t.Fatal("expected VerifyProtocolV3Transcript to reject tampered prefix Status")
	}

	// Invalid prefix arguments must be rejected.
	for _, tc := range []struct {
		name  string
		pid   string
		stage nex.StageExecution
		count int
	}{
		{"mismatched_protocol_id", nex.Hash("other"), fullStage, 1},
		{"empty_protocol_id", "", fullStage, 1},
		{"empty_stage_id", protoID, nex.StageExecution{Reviews: fullStage.Reviews}, 1},
		{"unknown_stage_id", protoID, nex.StageExecution{StageID: "other", Reviews: fullStage.Reviews}, 1},
		{"zero_count", protoID, fullStage, 0},
		{"excess_count", protoID, fullStage, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := reconstructStageReviewPrefix(spec, tc.pid, tc.stage, tc.count); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}

	// Live manager tamper checks: forged ReceiptHash/ReportHash/missing PublicID/unindexed tamper handoff fail closed.
	f := newCollabFix(t, false, 2)
	f.spawn("w1", RoleWorker, "flash-lite")
	f.spawn("v1", RoleVerifier, "pro")
	f.task("t_tamper", "tamper verification", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"v1"}
		r.Outputs = []string{"output", "patch"}
	})
	f.claim("t_tamper", "w1")
	f.report("w1", "t_tamper", "work")
	f.review("v1", "t_tamper", false, "ok")
	f.resolve("t_tamper", "accept", "done")

	snapRO, ok := f.mgr.GetSwarmReadOnly(f.id)
	wantTrue(t, ok && snapRO != nil, "GetSwarmReadOnly")
	tTask := snapRO.Tasks["t_tamper"]

	// Tampered ReceiptHash triggers stale outcomeProof.
	badRev := slices.Clone(tTask.Reviews)
	badRev[0].ReceiptHash = nex.Hash("forged-receipt")
	tTask.Reviews = badRev
	tamperedOutcome := outcomeProof(snapRO, BuildOutcome(snapRO, ComputeEffectiveTaskStats(snapRO)), true)
	wantEq(t, tamperedOutcome.Verification, "stale", "tampered ReceiptHash must produce stale verification")

	// Tampered ReceiptHash on live aggregate rejects RemoteCompletionReceipt.
	live, err := f.mgr.getLive(f.id)
	noErr(t, err, "getLive")
	live.mu.Lock()
	origHash := live.aggregate.Task("t_tamper").Reviews[0].ReceiptHash
	mutateTaskForTest(live, "t_tamper", func(tr *TaskRecord) {
		tr.Reviews[0].ReceiptHash = nex.Hash("forged-live-receipt")
	})
	live.mu.Unlock()
	if _, err := f.mgr.RemoteCompletionReceipt(f.id, "v1", "t_tamper", tTask.Generation, "review_request", tTask.TaskID); err == nil {
		t.Fatal("expected tampered ReceiptHash to reject RemoteCompletionReceipt")
	}
	live.mu.Lock()
	mutateTaskForTest(live, "t_tamper", func(tr *TaskRecord) {
		tr.Reviews[0].ReceiptHash = origHash
	})
	// Tampering worker PublicID or missing ReportHash rejects cleanly.
	mutateTaskForTest(live, "t_tamper", func(tr *TaskRecord) {
		tr.ReportHash = ""
	})
	live.mu.Unlock()
	if _, err := f.mgr.RemoteCompletionReceipt(f.id, "v1", "t_tamper", tTask.Generation, "review_request", tTask.TaskID); err == nil {
		t.Fatal("expected cleared task.ReportHash to reject review RemoteCompletionReceipt")
	}

	// Direct indexOutcomeHandoff rejects tampered StageExecution.Status without caching verified evidence.
	fakeKey := outcomeHandoffKey(f.id, tTask.TaskID, nex.Hash("fake-result"))
	badHandoff := nex.TaskHandoffV3{
		Spec: spec,
		Transcript: nex.ProtocolV3Transcript{
			ProtocolID: protoID,
			Stages: []nex.StageExecution{{
				StageID: "exec",
				Report:  &rep,
				Reviews: []nex.GradedReview{revSameFamily, revCrossFamily},
				Status:  nex.QuorumRejected, // contradicts EvaluateStageStatus(QuorumAccepted)
			}},
		},
		Terminal: nex.TaskTerminalBindingV3{
			SelectedStageID:      "exec",
			SelectedReportDigest: rep.Digest,
			Outcome:              nex.TaskAccepted,
			ResolutionOutcome:    "accept",
		},
		Result: nex.TaskResult{
			Lease:   nex.TaskLease{TaskID: tTask.TaskID},
			Outcome: nex.TaskAccepted,
		},
	}
	indexOutcomeHandoff(f.id, badHandoff, nex.Hash("fake-result"), false)
	if _, cached := outcomeEvidenceIndex.Get(fakeKey); cached {
		t.Fatal("expected tampered StageExecution.Status handoff not to be indexed")
	}
}
