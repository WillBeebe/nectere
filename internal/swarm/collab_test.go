package swarm

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nexum/v3/nex"
)

func intPtr(v int) *int { return &v }

func newCollabFix(t *testing.T, autoSettle bool, defaultWitnessCount int) *swarmFixture {
	t.Helper()
	h := newTestHarness(t, withTiming(25*time.Millisecond, 15*time.Millisecond))
	return h.initSwarm("conv-coord-"+sanitizeName(t.Name()), "Collab Mesh "+t.Name(), "Verify Track 4.2 collaboration mesh", func(r *InitSwarmRequest) {
		r.AutoSettle, r.DefaultWitnessCount = autoSettle, defaultWitnessCount
	})
}

func TestRecipientRoutedDeltaAndRelevantBoardSeq(t *testing.T) {
	f := newCollabFix(t, false, 1)
	w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Subscriptions = []string{"domain:auth"} })
	wIdle := f.spawn("widle", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	for _, ch := range []string{DefaultChannelContracts, DefaultChannelHazards, "domain:auth"} {
		wantTrue(t, slices.Contains(w1.Subscriptions, ch), "missing subscription %q in %v", ch, w1.Subscriptions)
	}

	_ = f.mgr.BuildPreInvocationDelta(w1.ConversationID)
	_ = f.mgr.BuildPreInvocationDelta(wIdle.ConversationID)
	f.mgr.syncActiveConvsIndex()

	idleShardPath := activeconv.ShardPath(f.h.dir, wIdle.ConversationID)
	past := time.Now().Add(-2 * time.Second)
	_ = os.Chtimes(idleShardPath, past, past)
	idleStatBefore, err := os.Stat(idleShardPath)
	noErr(t, err, "stat idle shard")

	sentBefore := len(f.ls.sentFor(w1.ConversationID))
	f.post(RoleCoordinator, "AUTH-CONTRACT-V1: JWT exp must be <= 15m", func(r *PostBoardRequest) { r.Channel, r.Silent = "domain:auth", true })
	f.post(RoleCoordinator, "HIDDEN-BILLING-SILENT @w1", func(r *PostBoardRequest) { r.Channel, r.Silent = "domain:billing", true })
	f.task("t_other_lane", "Unrelated")
	time.Sleep(40 * time.Millisecond)
	f.mgr.syncActiveConvsIndex()

	wantEq(t, len(f.ls.sentFor(w1.ConversationID)), sentBefore, "silent post should emit 0 LS wakes")
	if idleStatAfter, _ := os.Stat(idleShardPath); !idleStatAfter.ModTime().Equal(idleStatBefore.ModTime()) {
		t.Fatalf("idle shard rewritten unexpectedly")
	}
	metaIdle, ok, err := activeconv.ReadConvMeta(f.h.dir, wIdle.ConversationID)
	wantTrue(t, err == nil && ok && !metaIdle.AnyUnread, "widle meta unexpected: ok=%v meta=%+v err=%v", ok, metaIdle, err)
	metaW1, ok, err := activeconv.ReadConvMeta(f.h.dir, w1.ConversationID)
	wantTrue(t, err == nil && ok && metaW1.AnyUnread, "w1 meta unexpected: ok=%v meta=%+v err=%v", ok, metaW1, err)

	beforeRead := f.state().Members["w1"]
	filtRes, err := f.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: w1.ConversationID, Channel: "domain:auth"})
	wantTrue(t, err == nil && !filtRes.CursorAdvanced && len(filtRes.Entries) == 1 && strings.Contains(filtRes.Entries[0].Text, "AUTH-CONTRACT-V1"), "filtered read unexpected: %+v err=%v", filtRes, err)
	afterRead := f.state().Members["w1"]
	wantTrue(t, afterRead.LastReadSeq == beforeRead.LastReadSeq && afterRead.LastSeenPromptSeq == beforeRead.LastSeenPromptSeq, "filtered read advanced cursors")

	deltaW1 := f.mgr.BuildPreInvocationDelta(w1.ConversationID)
	wantContains(t, deltaW1, "AUTH-CONTRACT-V1", "w1 delta")
	wantTrue(t, !strings.Contains(deltaW1, "HIDDEN-BILLING-SILENT") && !strings.Contains(deltaW1, "t_other_lane"), "unexpected leak in w1 delta:\n%s", deltaW1)
	wantEq(t, f.mgr.BuildPreInvocationDelta(wIdle.ConversationID), "", "expected empty widle delta")

	var seqs []uint64
	for i := 1; i <= 11; i++ {
		seqs = append(seqs, f.post(RoleCoordinator, fmt.Sprintf("CONTRACT-SEQ-%02d", i), func(r *PostBoardRequest) { r.Channel, r.Silent = DefaultChannelContracts, true }).Seq)
	}
	wantFooter := fmt.Sprintf("(+3 relevant omitted; call `nex_board_read(swarm_id=%q, since_seq=%d)`)", f.id, seqs[0]-1)
	wantContains(t, f.mgr.BuildPreInvocationDelta(w1.ConversationID), wantFooter, "omission footer")
	pageRes, err := f.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: w1.ConversationID, Channel: DefaultChannelContracts, SinceSeq: seqs[0] - 1, SinceSeqExplicit: true, Limit: 3})
	wantTrue(t, err == nil && len(pageRes.Entries) == 3 && pageRes.Entries[0].Seq == seqs[0] && strings.Contains(pageRes.Entries[0].Text, "CONTRACT-SEQ-01"), "pagination mismatch: %+v err=%v", pageRes, err)

	_ = f.mgr.BuildPreInvocationDelta(f.coordConv)
	f.post("w1", "COORD-VISIBILITY-CHECK non-silent update", func(r *PostBoardRequest) { r.Channel = "domain:auth" })
	wantContains(t, f.mgr.BuildPreInvocationDelta(f.coordConv), "COORD-VISIBILITY-CHECK", "coordinator visibility")

	// 8-swarm cap across 10 swarms with shared verifier conversation.
	sharedVerConv, swarmIDs, coordConvs := "conv-shared-verifier-cap", make([]string, 10), make([]string, 10)
	for i := range 10 {
		cConv := fmt.Sprintf("conv-cap-coord-%02d", i)
		sub := f.h.initSwarm(cConv, fmt.Sprintf("Cap %02d", i), "8-cap")
		swarmIDs[i], coordConvs[i] = sub.id, cConv
		vMem := sub.spawn("ver-shared", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		lsSw := sub.live()
		lsSw.mu.Lock()
		oldConv := vMem.ConversationID
		mutateMemberForTest(lsSw, "ver-shared", func(member *MemberRecord) {
			member.ConversationID = sharedVerConv
			member.LastSeenPromptSeq = lsSw.aggregate.BoardSeq()
		})
		lsSw.mu.Unlock()
		f.mgr.removeConvMembership(oldConv, sub.id)
		f.mgr.addConvMembership(sharedVerConv, ConvMembership{SwarmID: sub.id, MemberName: "ver-shared", Role: RoleVerifier, Depth: i})
		switch {
		case i < 6:
			sub.post(RoleCoordinator, fmt.Sprintf("PASSIVE-SWARM-%02d", i), func(r *PostBoardRequest) { r.Channel, r.Silent = DefaultChannelContracts, true })
		case i < 8:
			sub.post(RoleCoordinator, fmt.Sprintf("@ver-shared MENTION-SWARM-%02d", i))
		default:
			sub.spawn("wk", RoleWorker, "")
			sub.task("t_rev", "Review", func(r *CreateTaskRequest) { r.Witnesses = []string{"ver-shared"} })
			sub.claim("t_rev", "wk")
			sub.report("wk", "t_rev", "Ready")
		}
	}

	firstDelta := f.mgr.BuildPreInvocationDelta(sharedVerConv)
	wantEq(t, strings.Count(firstDelta, "<nectere_board_delta "), 8, "8-swarm cap")
	for _, want := range []string{swarmIDs[8], swarmIDs[9], "MENTION-SWARM-06", "MENTION-SWARM-07"} {
		wantContains(t, firstDelta, want, "firstDelta")
	}
	wantTrue(t, !strings.Contains(firstDelta, "PASSIVE-SWARM-04") && !strings.Contains(firstDelta, "PASSIVE-SWARM-05"), "expected swarms 4 & 5 deferred")
	secondDelta := f.mgr.BuildPreInvocationDelta(sharedVerConv)
	wantContains(t, secondDelta, "PASSIVE-SWARM-04", "secondDelta")
	wantContains(t, secondDelta, "PASSIVE-SWARM-05", "secondDelta")
}

func TestContextRefsNonBlockingInjection(t *testing.T) {
	f := newCollabFix(t, false, 1)
	f.spawn("w1", RoleWorker, "")
	w2 := f.spawn("w2", RoleWorker, "")
	f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })

	bbEntry, err := f.mgr.PutBlackboardEntry(f.h.ctx, PutBlackboardRequest{SwarmID: f.id, CallerConvID: f.coordConv, ID: "bb-schema-1", Kind: BlackboardKindContract, Domain: "api", Title: "API v2", Body: "id UUID"})
	noErr(t, err, "PutBlackboardEntry")
	f.task("t_up_ctx", "Draft proto", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	tDown := f.task("t_down_ctx", "Impl", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"v1"}
		r.ContextRefs = []ContextRef{{TaskName: "t_up_ctx", Note: "watch"}, {BlackboardID: "bb-schema-1", Note: "contract"}}
	})
	wantEq(t, tDown.Status, TaskStatusUnclaimed, "non-blocking ContextRefs status")
	f.claim("t_up_ctx", "w1")
	f.claim("t_down_ctx", "w2")

	refsBefore, err := f.mgr.ResolveTaskContextRefs(f.id, "t_down_ctx")
	wantTrue(t, err == nil && len(refsBefore) == 2 && !refsBefore[0].Resolved && refsBefore[1].Resolved && refsBefore[1].Digest == bbEntry.EntrySHA256, "unexpected refsBefore: %+v err=%v", refsBefore, err)

	_ = f.mgr.BuildPreInvocationDelta(w2.ConversationID)
	w2Before := f.state().Members["w2"].RelevantBoardSeq
	upRep := f.report("w1", "t_up_ctx", "proto v2", func(r *ReportWorkRequest) { r.Summary = "Proto v2 ready for handlers" })
	wantTrue(t, f.state().Members["w2"].RelevantBoardSeq > w2Before, "expected RelevantBoardSeq bump")
	deltaW2 := f.mgr.BuildPreInvocationDelta(w2.ConversationID)
	wantContains(t, deltaW2, "Proto v2 ready for handlers", "deltaW2")
	wantContains(t, deltaW2, upRep.Artifacts["output"].Digest, "deltaW2")
	refsAfter, err := f.mgr.ResolveTaskContextRefs(f.id, "t_down_ctx")
	wantTrue(t, err == nil && refsAfter[0].Resolved && refsAfter[0].Digest == upRep.Artifacts["output"].Digest, "expected t_up_ctx resolved: %+v err=%v", refsAfter, err)
}

func TestBlockFastSafeSiblingCancelAndWitnessThread(t *testing.T) {
	f := newCollabFix(t, false, 2)
	f.spawn("w1", RoleWorker, "")
	v1 := f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	v2 := f.spawn("v2", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })

	wantEq(t, f.task("t_fast_explicit", "Explicit 2w", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1", "v2"} }).DissentPolicy, "block_fast", "explicit 2w")
	wantEq(t, f.task("t_fast_implicit", "DefaultWitnessCount=2").DissentPolicy, "block_fast", "implicit 2w")
	wantEq(t, f.task("t_pinned_block", "Pinned", func(r *CreateTaskRequest) { r.Witnesses, r.DissentPolicy = []string{"v1", "v2"}, "block" }).DissentPolicy, "block", "pinned block")

	f.claim("t_fast_explicit", "w1")
	f.report("w1", "t_fast_explicit", "Buggy v1")
	_ = f.mgr.BuildPreInvocationDelta(v2.ConversationID)
	cancelsBefore, coordSentBefore := len(f.ls.cancelled), len(f.ls.sentFor(f.coordConv))

	rev1 := f.review("v1", "t_fast_explicit", true, "Critical nil deref")
	wantTrue(t, rev1.Status == TaskStatusReviewed && isFastRejectReady(rev1), "expected block_fast reviewed, got %s", rev1.Status)
	wantEq(t, len(f.mgr.PendingReviewsForMember(f.id, v2.ConversationID)), 0, "pending reviews for v2")
	cont, _ := f.mgr.CheckStopGuard(v2.ConversationID)
	wantTrue(t, !cont, "expected CheckStopGuard allow stop")
	wantTrue(t, slices.Contains(f.ls.cancelledList()[cancelsBefore:], v2.ConversationID), "expected CancelCascadeInvocation for idle v2")
	wtRes, err := f.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: v2.ConversationID, Channel: "witness:t_fast_explicit"})
	wantTrue(t, err == nil && len(wtRes.Entries) == 1 && wtRes.Entries[0].Meta["silent"] == "true", "expected 1 silent witness:<task> entry, got err=%v entries=%+v", err, wtRes.Entries)
	time.Sleep(120 * time.Millisecond)
	wantTrue(t, slices.ContainsFunc(f.ls.sentFor(f.coordConv)[coordSentBefore:], func(m lsclient.SendMessageParams) bool {
		return strings.Contains(m.Prompt, "BLOCK_FAST DISSENT") && strings.Contains(m.Prompt, "no need to wait for remaining witnesses")
	}), "expected block_fast coordinator wake hint")
	f.resolve("t_fast_explicit", "reject", "fix nil deref")

	f.spawn("w2", RoleWorker, "")
	f.task("t_other_busy", "Other", func(r *CreateTaskRequest) { r.Witnesses = []string{"v2"} })
	f.claim("t_other_busy", "w2")
	f.report("w2", "t_other_busy", "Other")
	f.claim("t_fast_implicit", "w1", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1", "v2"} })
	f.report("w1", "t_fast_implicit", "Impl")

	cancelsBefore, v2SentBefore := len(f.ls.cancelled), len(f.ls.sentFor(v2.ConversationID))
	f.review("v1", "t_fast_implicit", true, "Race")
	wantTrue(t, !slices.Contains(f.ls.cancelledList()[cancelsBefore:], v2.ConversationID), "busy sibling v2 MUST NOT be cancelled")
	wantTrue(t, slices.ContainsFunc(f.ls.sentFor(v2.ConversationID)[v2SentBefore:], func(m lsclient.SendMessageParams) bool {
		return strings.Contains(m.Prompt, "Nectere Supersede") && strings.Contains(m.Prompt, "t_fast_implicit")
	}), "expected supersede notice for busy v2")

	f.task("t_split", "Split", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1", "v2"} })
	f.claim("t_split", "w1")
	wantTrue(t, slices.Contains(f.state().Members["v1"].Subscriptions, "witness:t_split") && slices.Contains(f.state().Members["v2"].Subscriptions, "witness:t_split"), "expected auto-subscribed witness:t_split")
	f.report("w1", "t_split", "Split v1")
	f.review("v1", "t_split", false, "Clean")
	splitRec := f.review("v2", "t_split", true, "SQL injection at sql_state.go:88")
	wantTrue(t, strings.Contains(splitRec.PriorSplitCalibration, "SQL injection at sql_state.go:88") && slices.Equal(splitRec.PriorSplitApprovers, []string{"v1"}) && splitRec.PriorSplitGeneration == 1, "unexpected split calibration: %+v", splitRec)
	chalRec, err := f.mgr.WitnessReview(WitnessReviewRequest{SwarmID: f.id, CallerConvID: v1.ConversationID, TaskName: "t_split", ChallengeAssessment: "Confirmed"})
	wantTrue(t, err == nil && chalRec.ChallengeCount == 1 && chalRec.Reviews[0].ChallengeAssessment != "", "expected ChallengeCount=1: %+v err=%v", chalRec, err)
	wantErr(t, drop(f.mgr.WitnessReview(WitnessReviewRequest{SwarmID: f.id, CallerConvID: v2.ConversationID, TaskName: "t_split", ChallengeAssessment: "Ping-pong"})), "challenge cap")

	f.resolve("t_split", "reject", "Fix SQL", func(r *ResolveTaskRequest) { r.AutoReclaim = true })
	_ = f.mgr.BuildPreInvocationDelta(v1.ConversationID)
	_ = f.mgr.BuildPreInvocationDelta(v2.ConversationID)
	f.report("w1", "t_split", "Fixed SQL")
	deltaV1 := f.mgr.BuildPreInvocationDelta(v1.ConversationID)
	wantContains(t, deltaV1, "WITNESS CALIBRATION from prior split verdict gen 1", "deltaV1")
	wantContains(t, deltaV1, "SQL injection at sql_state.go:88", "deltaV1")
	wantTrue(t, !strings.Contains(f.mgr.BuildPreInvocationDelta(v2.ConversationID), "WITNESS CALIBRATION from prior split verdict"), "unexpected calibration in dissenter delta")

	f.review("v1", "t_split", false, "OK")
	f.review("v2", "t_split", false, "OK")
	accepted := f.resolve("t_split", "accept", "Clean")
	stAfter := f.state()
	wantTrue(t, accepted.PriorSplitCalibration == "" && len(accepted.PriorSplitApprovers) == 0 &&
		!slices.Contains(stAfter.Members["v1"].Subscriptions, "witness:t_split") && !slices.Contains(stAfter.Members["w1"].Subscriptions, "task:t_split"), "expected calibration cleared & subscriptions pruned")
}

func TestContributionSubSlotHandoff(t *testing.T) {
	f := newCollabFix(t, false, 1)
	w1 := f.spawn("w1", RoleWorker, "")
	f.spawn("w2", RoleWorker, "")
	f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })

	f.task("t_producer", "Build", func(r *CreateTaskRequest) {
		r.Outputs, r.Witnesses = []string{"output", "test_patch", "types_patch"}, []string{"v1"}
	})
	f.task("t_consumer", "Test", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{Input: "tests", TaskName: "t_producer", Outcome: nex.TaskAccepted, Slot: "test_patch"}}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_producer", "w1")

	wantErr(t, drop(f.mgr.ReportWork(ReportWorkRequest{SwarmID: f.id, CallerConvID: w1.ConversationID, TaskName: "t_producer", Slot: "bogus_slot", Content: "nope"})), "not declared")
	staged := f.report("w1", "t_producer", "func TestFoo(t *testing.T) {}\n", func(r *ReportWorkRequest) { r.Slot = "test_patch" })
	testPatchDigest := staged.Artifacts["test_patch"].Digest
	wantTrue(t, staged.Status == TaskStatusActive && testPatchDigest != "", "expected active staged test_patch: %+v", staged)

	reported := f.report("w1", "t_producer", "Impl", func(r *ReportWorkRequest) {
		r.Slot, r.AdditionalSlots = "output", map[string]string{"types_patch": "type Foo struct { ID string }\n"}
	})
	wantTrue(t, reported.Status == TaskStatusReported && reported.Artifacts["test_patch"].Digest == testPatchDigest && reported.Artifacts["types_patch"].Digest != "", "unexpected artifacts: %+v", reported.Artifacts)

	f.review("v1", "t_producer", false, "OK")
	accepted := f.resolve("t_producer", "accept", "OK")
	hasSlot := func(slot, dig string) bool {
		return slices.ContainsFunc(accepted.Result.Artifacts, func(a nex.TaskArtifact) bool { return a.Slot == slot && a.Digest == dig })
	}
	wantTrue(t, hasSlot("test_patch", testPatchDigest) && hasSlot("types_patch", reported.Artifacts["types_patch"].Digest), "missing sub-slots: %+v", accepted.Result.Artifacts)

	claimedDown := f.claim("t_consumer", "w2")
	wantTrue(t, len(claimedDown.PinnedDeps) == 1 && claimedDown.PinnedDeps[0].Digest == testPatchDigest && claimedDown.PinnedDeps[0].Input == "tests", "unexpected PinnedDeps: %+v", claimedDown.PinnedDeps)
	f.complete("t_consumer", "w2", "v1", "Green")
	wantTrue(t, f.verifyProofs(false).AllVerified, "VerifySwarmProofs failed")
}

func TestWakeIntentServerTTLHopsAndUrgentPeerMerge(t *testing.T) {
	f := newCollabFix(t, false, 1)
	f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	w2 := f.spawn("w2", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = true })

	e1 := f.post("w1", "@w2 confirm API", func(r *PostBoardRequest) { r.ThreadID, r.Intent = "th-api", BoardIntentRequestReply })
	wantTrue(t, e1.TTLHops == 2 && !isSilentEntry(e1), "unexpected e1: %+v", e1)
	f.ls.waitSentContains(t, w2.ConversationID, "confirm API", 500*time.Millisecond)
	e2 := f.post("w2", "@w1 field=account_id", func(r *PostBoardRequest) {
		r.ThreadID, r.Intent, r.TTLHops = "th-api", BoardIntentRequestReply, intPtr(6)
	})
	wantTrue(t, e2.TTLHops == 1 && !isSilentEntry(e2), "expected clamped ttl_hops=1: %+v", e2)
	w2Before := len(f.ls.sentFor(w2.ConversationID))
	e3 := f.post("w1", "@w2 thanks", func(r *PostBoardRequest) {
		r.ThreadID, r.Intent, r.TTLHops = "th-api", BoardIntentRequestReply, intPtr(2)
	})
	wantTrue(t, e3.TTLHops == 0 && isSilentEntry(e3) && e3.Meta["ttl_exhausted"] == "true", "expected silent ttl_exhausted at 0: %+v", e3)
	time.Sleep(80 * time.Millisecond)
	wantEq(t, len(f.ls.sentFor(w2.ConversationID)), w2Before, "expected 0 wakes at ttl_hops=0")

	f.mgr.SetPeerWakeRateLimitForTests(2, time.Minute)
	w3 := f.spawn("w3", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	for i := 1; i <= 2; i++ {
		f.post("w1", fmt.Sprintf("@w3 ping #%d", i))
	}
	f.ls.waitSentContains(t, w3.ConversationID, "ping #2", 500*time.Millisecond)
	w3Count := len(f.ls.sentFor(w3.ConversationID))
	eLimited := f.post("w1", "@w3 ping #3")
	time.Sleep(80 * time.Millisecond)
	wantTrue(t, eLimited.Meta["wake_rate_limited"] == "true" && len(f.ls.sentFor(w3.ConversationID)) == w3Count, "expected rate-limited 3rd ping: meta=%v count=%d want=%d", eLimited.Meta, len(f.ls.sentFor(w3.ConversationID)), w3Count)

	f.mgr.SetPeerWakeRateLimitForTests(10, time.Minute)
	f.ls.setStatus(w3.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	w3Before := len(f.ls.sentFor(w3.ConversationID))
	f.post("w2", "@w3 urgent critique", func(r *PostBoardRequest) { r.ThreadID, r.Intent = "th-critique", BoardIntentCritique })
	waitFor(t, 2500*time.Millisecond, "PendingWakeSeq recorded", func() bool { return f.state().Members["w3"].PendingWakeSeq != 0 })
	wantEq(t, len(f.ls.sentFor(w3.ConversationID)), w3Before, "wake must remain deferred while RUNNING")
	f.ls.setStatus(w3.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	waitFor(t, 5*time.Second, "deferred urgentPeer wake", func() bool { return len(f.ls.sentFor(w3.ConversationID)) > w3Before })

	// Queue retry merging is covered by runtime.TestWakeRetryMergePreservesUrgency.

}

func TestBlackboardHashChainAndAncestorQuery_ManagerLineageAndPromote(t *testing.T) {
	f := newCollabFix(t, false, 1)
	f.spawn("w1", RoleWorker, "")
	f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	f.task("t_delegate", "Delegate", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t_delegate", "w1")

	rootContract, err := f.mgr.PutBlackboardEntry(f.h.ctx, PutBlackboardRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, ID: "root-c1", Kind: BlackboardKindContract, Domain: "locking",
		Files: []string{"internal/swarm/engine.go"}, Title: "Global lock hierarchy", Body: "Manager.mu -> ls.mu", NotifyChannel: DefaultChannelContracts,
	})
	wantTrue(t, err == nil && rootContract.Seq == 1 && len(rootContract.EntrySHA256) == 64, "PutBlackboardEntry(root): %+v err=%v", rootContract, err)

	child := f.sprout("w1", "t_delegate", "Child")
	childWorker := child.spawn("cw1", RoleWorker, "")
	childFinding, err := f.mgr.PutBlackboardEntry(f.h.ctx, PutBlackboardRequest{
		SwarmID: child.id, CallerConvID: childWorker.ConversationID, ID: "child-h1", Kind: BlackboardKindHazard, Domain: "locking",
		Files: []string{"internal/swarm/collab.go"}, Title: "Avoid nested lock", Body: "Walk one lock at a time", PromoteToParent: true,
	})
	wantTrue(t, err == nil && childFinding.SwarmID == child.id, "PutBlackboardEntry(child): %+v err=%v", childFinding, err)

	merged, err := f.mgr.QueryBlackboard(QueryBlackboardRequest{SwarmID: child.id, Domain: "locking"})
	noErr(t, err, "QueryBlackboard")
	var gotIDs []string
	for _, e := range merged {
		gotIDs = append(gotIDs, e.SwarmID+":"+e.ID)
	}
	wantTrue(t, slices.Contains(gotIDs, f.id+":root-c1") && slices.Contains(gotIDs, child.id+":child-h1"), "missing ancestor/child entries: %v", gotIDs)
	childOnly, err := f.mgr.QueryBlackboard(QueryBlackboardRequest{SwarmID: child.id, Domain: "locking", IncludeAncestors: boolPtr(false)})
	wantTrue(t, err == nil && len(childOnly) == 1 && childOnly[0].ID == "child-h1", "include_ancestors=false mismatch: %+v err=%v", childOnly, err)
	parentEntries, err := f.mgr.QueryBlackboard(QueryBlackboardRequest{SwarmID: f.id, Domain: "locking"})
	wantTrue(t, err == nil && len(parentEntries) == 2, "parent entries mismatch: %+v err=%v", parentEntries, err)
	for _, id := range []string{f.id, child.id} {
		noErr(t, f.mgr.VerifyBlackboardChain(id), "VerifyBlackboardChain", id)
	}

	noErr(t, f.mgr.SetRemoteParentPeer(child.id, "remote-peer-v1"), "SetRemoteParentPeer")
	_, err = f.mgr.PutBlackboardEntry(f.h.ctx, PutBlackboardRequest{SwarmID: child.id, CallerConvID: childWorker.ConversationID, ID: "child-v1-fail", Kind: BlackboardKindHazard, Domain: "net", Title: "v1", Body: "Fail", PromoteToParent: true})
	wantTrue(t, errors.Is(err, ErrRemoteParentUnsupported), "expected ErrRemoteParentUnsupported, got %v", err)

	snapForRemote, err := f.mgr.SnapshotBlackboardForChild(f.id)
	wantTrue(t, err == nil && len(snapForRemote) > 0, "SnapshotBlackboardForChild: %d err=%v", len(snapForRemote), err)
	remoteChild := f.h.initSwarm("conv-remote-child-coord", "Remote", "Seed")
	noErr(t, f.mgr.SeedBlackboardSnapshot(remoteChild.id, snapForRemote), "SeedBlackboardSnapshot")
	rq, err := f.mgr.QueryBlackboard(QueryBlackboardRequest{SwarmID: remoteChild.id, IncludeAncestors: boolPtr(true)})
	wantTrue(t, err == nil && len(rq) > 0, "seeded remote query failed: %+v err=%v", rq, err)
	wantErr(t, drop(f.mgr.ReceiveRemoteBlackboardPromote(f.id, remoteChild.id, BlackboardEntry{ID: "rem-unauth", Kind: BlackboardKindFinding, Domain: "fed", Title: "Unauth", Body: "Fail", Author: "rw1"})))
	noErr(t, drop(f.mgr.ReceiveRemoteBlackboardPromote(f.id, child.id, BlackboardEntry{ID: "rem-c1", Kind: BlackboardKindFinding, Domain: "fed", Title: "Remote", Body: "OK", Author: "rw1"})), "ReceiveRemoteBlackboardPromote")
	if lsRoot := f.live(); lsRoot.sqlState != nil {
		rows, err := lsRoot.sqlState.QueryBoard(BoardPageQuery{Channel: DefaultChannelContracts})
		wantTrue(t, err == nil && len(rows) > 0, "SQLite typed channel query failed: %d err=%v", len(rows), err)
	}
}

func TestCollab_PriorSplitCalibrationCap512Bytes(t *testing.T) {
	f := newCollabFix(t, false, 2)
	ls := f.live()

	// 1. Calibration between 221 and 512 bytes must NOT be truncated at the old 220-byte cap.
	midTail := "TAIL_MARKER_AT_350B"
	midBody := strings.Repeat("x", 350-len(midTail)) + midTail
	midRec := &TaskRecord{
		PriorSplitGeneration:  1,
		PriorSplitApprovers:   []string{"v1"},
		PriorSplitCalibration: midBody,
	}
	ls.mu.Lock()
	midFormatted := ls.formatSplitCalibrationForWitnessLocked(midRec, "v1")
	nonApproverFormatted := ls.formatSplitCalibrationForWitnessLocked(midRec, "v2")
	ls.mu.Unlock()
	wantContains(t, midFormatted, midTail, "350B PriorSplitCalibration preserved without 220B truncation")
	wantEq(t, nonApproverFormatted, "", "dissenter does not receive split calibration")

	// 2. Calibration >512 bytes must be truncated cleanly at <=512 bytes (UTF-8 safe).
	longBody := strings.Repeat("a", 510) + "é" + strings.Repeat("z", 120) // 'é' is 2 UTF-8 bytes (510+2=512)
	longRec := &TaskRecord{
		PriorSplitGeneration:  2,
		PriorSplitApprovers:   []string{"v1"},
		PriorSplitCalibration: longBody,
	}
	ls.mu.Lock()
	longFormatted := ls.formatSplitCalibrationForWitnessLocked(longRec, "v1")
	ls.mu.Unlock()
	const prefix = " [WITNESS CALIBRATION from prior split verdict gen 2: "
	const suffix = " — verify every cited defect is resolved before approving]"
	wantTrue(t, strings.HasPrefix(longFormatted, prefix) && strings.HasSuffix(longFormatted, suffix), "unexpected calibration wrapper: %q", longFormatted)
	extracted := strings.TrimSuffix(strings.TrimPrefix(longFormatted, prefix), suffix)
	wantEq(t, len(extracted), 512, "truncated PriorSplitCalibration byte length")
	wantTrue(t, strings.HasSuffix(extracted, "é"), "512B boundary preserved multi-byte rune cleanly")

	// 3. Multi-byte boundary crossing byte 512 does not split the rune.
	splitRuneBody := strings.Repeat("b", 511) + "é" + strings.Repeat("z", 20)
	splitRuneRec := &TaskRecord{
		PriorSplitGeneration:  3,
		PriorSplitApprovers:   []string{"v1"},
		PriorSplitCalibration: splitRuneBody,
	}
	ls.mu.Lock()
	splitFormatted := ls.formatSplitCalibrationForWitnessLocked(splitRuneRec, "v1")
	ls.mu.Unlock()
	extractedSplit := strings.TrimSuffix(strings.TrimPrefix(splitFormatted, " [WITNESS CALIBRATION from prior split verdict gen 3: "), suffix)
	wantEq(t, len(extractedSplit), 511, "multi-byte rune crossing 512B backed off cleanly")
}

func TestWorkSpecDefect_ImmediateCoordinatorWakeWithoutWaitingAllWitnesses(t *testing.T) {
	for _, autoSettle := range []bool{true, false} {
		mode := "manual"
		if autoSettle {
			mode = "autosettle"
		}
		t.Run(mode, func(t *testing.T) {
			f := newCollabFix(t, autoSettle, 2)
			w1 := f.spawn("w1", RoleWorker, "flash-next")
			v1 := f.spawn("v1", RoleVerifier, "claude-sonnet-4-5", parked)
			v2 := f.spawn("v2", RoleVerifier, "gemini-2.5-pro", parked)

			f.task("t_spec", "Contradictory spec task", func(r *CreateTaskRequest) {
				r.Witnesses = []string{v1.Name, v2.Name}
				r.DissentPolicy = "block"
			})
			f.claim("t_spec", w1.Name)
			f.report(w1.Name, "t_spec", "Spec requires mutually exclusive outputs", func(r *ReportWorkRequest) {
				r.Outcome = nex.WorkSpecDefect
				r.Summary = "Contradictory requirements A and B"
			})

			// Drain report-time coordinator wake, park coordinator, then have ONLY 1 of 2 witnesses review (Dissent=false).
			waitFor(t, 2*time.Second, "initial report wake to coordinator", func() bool {
				return strings.Contains(strings.Join(f.ls.sentPrompts(f.coordConv), "\n"), "specification_defect_reported")
			})
			_, err := f.mgr.MarkWait(f.id, f.coordConv, WakeModeEvents)
			noErr(t, err, "park coordinator")
			coordBefore := len(f.ls.sentFor(f.coordConv))

			rev1 := f.review(v1.Name, "t_spec", false, "Confirmed: requirements A and B are mutually exclusive")
			wantEq(t, len(rev1.Reviews), 1, "only 1/2 witnesses reviewed so far")
			wantEq(t, rev1.Generation, uint64(1), "WorkSpecDefect must not blindly auto-rework")

			// Coordinator MUST wake immediately on witness 1/2 review without waiting for v2!
			waitFor(t, 2*time.Second, "immediate coordinator wake on 1/2 WorkSpecDefect review", func() bool {
				sent := f.ls.sentFor(f.coordConv)
				if len(sent) <= coordBefore {
					return false
				}
				for _, m := range sent[coordBefore:] {
					if strings.Contains(m.Prompt, "SPEC DEFECT RENEGOTIATION") && strings.Contains(m.Prompt, "t_spec") {
						return true
					}
				}
				return false
			})

			if autoSettle {
				board, bErr := f.mgr.ReadBoardWithOptions(ReadBoardOptions{
					SwarmID:      f.id,
					CallerConvID: f.coordConv,
					Actions:      []string{"spec_defect_routed"},
				})
				noErr(t, bErr, "ReadBoardWithOptions(spec_defect_routed)")
				wantTrue(t, len(board.Entries) >= 1, "expected spec_defect_routed entry immediately after 1/2 witness review")

				// Second witness finishing later must leave a single deduplicated renegotiate attention entry.
				f.review(v2.Name, "t_spec", false, "Also confirmed spec contradiction")
				renegAttnCount := 0
				for _, ev := range f.state().Attention {
					if ev.TaskName == "t_spec" && ev.Kind == EscalationKindSpecDefectRenegotiate {
						renegAttnCount++
					}
				}
				wantEq(t, renegAttnCount, 1, "deduplicated spec_defect_renegotiate attention across 2 witnesses")
			}
		})
	}
}

func TestBlackboardSignedPutAndVerify(t *testing.T) {
	f := newCollabFix(t, false, 1)
	w1 := f.spawn("w1", RoleWorker, "")
	w2 := f.spawn("w2", RoleWorker, "")

	signedEntry, err := f.mgr.PutBlackboardEntry(f.h.ctx, PutBlackboardRequest{
		SwarmID:      f.id,
		CallerConvID: w1.ConversationID,
		Kind:         BlackboardKindContract,
		Domain:       "auth",
		Files:        []string{"./internal/auth/token.go"},
		Title:        "Signed JWT contract",
		Body:         "Tokens must expire within 15m",
		Signed:       true,
	})
	noErr(t, err, "PutBlackboardEntry(signed=true)")
	wantTrue(t, signedEntry.SignerPublicID == w1.PublicID && len(signedEntry.Signature) > 0, "expected signer pubID and signature: %+v", signedEntry)

	ls := f.live()
	ls.mu.RLock()
	pubW1, ok1, err1 := ls.vault.PublicKey("w1")
	pubW2, ok2, err2 := ls.vault.PublicKey("w2")
	ls.mu.RUnlock()
	wantTrue(t, err1 == nil && ok1 && err2 == nil && ok2, "expected vault public keys")

	noErr(t, VerifyBlackboardEntrySignature(*signedEntry, pubW1), "VerifyBlackboardEntrySignature valid")
	wantErr(t, VerifyBlackboardEntrySignature(*signedEntry, pubW2), "mismatch")

	tampered := cloneBlackboardEntry(*signedEntry)
	tampered.Body = "Tokens never expire"
	wantErr(t, VerifyBlackboardEntrySignature(tampered, pubW1), "signature")

	// Unsigned entry still works cleanly without signer fields and passes chain check.
	unsignedEntry, err := f.mgr.PutBlackboardEntry(f.h.ctx, PutBlackboardRequest{
		SwarmID:      f.id,
		CallerConvID: w2.ConversationID,
		Kind:         BlackboardKindFinding,
		Domain:       "auth",
		Title:        "Unsigned finding",
		Body:         "Legacy callers omit signed",
	})
	noErr(t, err, "PutBlackboardEntry(signed=false)")
	wantTrue(t, unsignedEntry.SignerPublicID == "" && len(unsignedEntry.Signature) == 0, "unsigned entry should have empty signature fields")
	wantErr(t, VerifyBlackboardEntrySignature(*unsignedEntry, pubW2), "not signed")

	entries, err := f.mgr.QueryBlackboard(QueryBlackboardRequest{SwarmID: f.id, CallerConvID: f.coordConv})
	noErr(t, err, "QueryBlackboard")
	noErr(t, VerifyBlackboardChain(entries, f.id), "VerifyBlackboardChain")
	wantEq(t, len(entries), 2, "expected 2 blackboard entries")
	noErr(t, VerifyBlackboardEntrySignature(entries[0], pubW1), "queried signed entry verifies")
}

var _ lsclient.API = (*fakeSwarmLS)(nil)
