package swarm

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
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
		lsSw.state.Members["ver-shared"].ConversationID = sharedVerConv
		lsSw.state.Members["ver-shared"].LastSeenPromptSeq = lsSw.state.BoardSeq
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
	w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = true })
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

	wr := newWakeRouter(f.ls, 20*time.Millisecond, nil)
	defer wr.Stop()
	wr.mu.Lock()
	wr.pending["swm:w1"] = &wakeTarget{swarmID: "swm", memberName: "w1", convID: w1.ConversationID, latestSeq: 5}
	wr.mu.Unlock()
	wr.requeueRetry("swm:w1", &wakeTarget{swarmID: "swm", memberName: "w1", convID: w1.ConversationID, latestSeq: 6, urgentPeer: true, urgent: true, retryCount: 1}, 10*time.Second)
	wr.mu.Lock()
	merged := wr.pending["swm:w1"]
	wantTrue(t, merged != nil && merged.urgentPeer && merged.urgent && merged.latestSeq == 6 && merged.retryCount == 1, "unexpected merged wakeTarget: %+v", merged)
	if timer := wr.timers["swm:w1"]; timer != nil {
		timer.Stop()
	}
	wr.mu.Unlock()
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

var _ lsclient.API = (*fakeSwarmLS)(nil)
