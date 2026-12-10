package swarm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nexum/v3/nex"
)

func intPtr(v int) *int { return &v }

func setupCollabSwarm(t *testing.T, autoSettle bool, defaultWitnessCount int) (*Manager, *fakeSwarmLS, string, string, string) {
	t.Helper()
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })
	mgr.SetTimingForTests(25*time.Millisecond, 15*time.Millisecond)

	coordConv := "conv-coord-" + sanitizeName(t.Name())
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:               "Collab Mesh " + t.Name(),
		GoalPurpose:         "Verify Track 4.2 collaboration mesh",
		CoordinatorConvID:   coordConv,
		AutoSettle:          autoSettle,
		DefaultWitnessCount: defaultWitnessCount,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	return mgr, ls, dir, snap.SwarmID, coordConv
}

func TestRecipientRoutedDeltaAndRelevantBoardSeq(t *testing.T) {
	ctx := context.Background()
	mgr, ls, dir, sid, coordConv := setupCollabSwarm(t, false, 1)

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Worker 1",
		Subscriptions: []string{"domain:auth"},
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	wIdle, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "widle", Role: RoleWorker, Brief: "Idle worker", StartParked: true,
	})
	if err != nil {
		t.Fatalf("SpawnMember(widle): %v", err)
	}
	// Verify default subscriptions ("contracts", "hazards") + explicit subscription ("domain:auth").
	if !slices.Contains(w1.Subscriptions, DefaultChannelContracts) ||
		!slices.Contains(w1.Subscriptions, DefaultChannelHazards) ||
		!slices.Contains(w1.Subscriptions, "domain:auth") {
		t.Fatalf("expected default + explicit subscriptions on w1, got %v", w1.Subscriptions)
	}

	// Catch up cursors and settle active_convs shards.
	_ = mgr.BuildPreInvocationDelta(w1.ConversationID)
	_ = mgr.BuildPreInvocationDelta(wIdle.ConversationID)
	mgr.syncActiveConvsIndex()

	idleShardPath := activeconv.ShardPath(dir, wIdle.ConversationID)
	idleStatBefore, err := os.Stat(idleShardPath)
	if err != nil {
		t.Fatalf("stat widle shard: %v", err)
	}
	// Backdate mtime slightly so any accidental rewrite is detectable even on coarse filesystems.
	past := time.Now().Add(-2 * time.Second)
	_ = os.Chtimes(idleShardPath, past, past)
	idleStatBefore, _ = os.Stat(idleShardPath)

	// 1. Post silent:true on subscribed channel "domain:auth" -> delivers passively to w1 (zero LS wakes),
	//    does NOT touch widle's RelevantBoardSeq or active_convs shard!
	sentBefore := len(ls.sentFor(w1.ConversationID))
	if _, err := mgr.PostBoard(PostBoardRequest{
		SwarmID: sid, CallerConvID: coordConv, Channel: "domain:auth", Silent: true,
		Text: "AUTH-CONTRACT-V1: JWT exp must be <= 15m",
	}); err != nil {
		t.Fatalf("PostBoard(domain:auth silent): %v", err)
	}
	// Post silent:true on UNSUBSCRIBED channel "domain:billing" mentioning @w1 -> stays strictly hidden!
	if _, err := mgr.PostBoard(PostBoardRequest{
		SwarmID: sid, CallerConvID: coordConv, Channel: "domain:billing", Silent: true,
		Text: "HIDDEN-BILLING-SILENT @w1",
	}); err != nil {
		t.Fatalf("PostBoard(domain:billing silent): %v", err)
	}
	// Post unrelated task_created -> neither w1 nor widle should see it.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_other_lane", Purpose: "Unrelated task",
	}); err != nil {
		t.Fatalf("CreateTask(t_other_lane): %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	mgr.syncActiveConvsIndex()

	if got := len(ls.sentFor(w1.ConversationID)); got != sentBefore {
		t.Fatalf("expected 0 LS wakes on silent:true subscribed channel post, got %d new sends", got-sentBefore)
	}
	idleStatAfter, err := os.Stat(idleShardPath)
	if err != nil {
		t.Fatalf("stat widle shard after: %v", err)
	}
	if !idleStatAfter.ModTime().Equal(idleStatBefore.ModTime()) {
		t.Fatalf("expected unaffected idle worker active_convs shard NOT to be rewritten on disk (before=%v after=%v)",
			idleStatBefore.ModTime(), idleStatAfter.ModTime())
	}
	idleMeta, ok, err := activeconv.ReadConvMeta(dir, wIdle.ConversationID)
	if err != nil || !ok {
		t.Fatalf("ReadConvMeta(widle): ok=%v err=%v", ok, err)
	}
	if idleMeta.AnyUnread {
		t.Fatalf("expected widle AnyUnread=false after irrelevant posts, got %+v", idleMeta)
	}
	w1Meta, ok, err := activeconv.ReadConvMeta(dir, w1.ConversationID)
	if err != nil || !ok || !w1Meta.AnyUnread {
		t.Fatalf("expected w1 AnyUnread=true after subscribed domain:auth post, got ok=%v meta=%+v", ok, w1Meta)
	}

	// 2. Filtered channel read MUST NOT advance LastReadSeq or LastSeenPromptSeq.
	beforeRead := mgr.GetSwarmOrNil(sid).Members["w1"]
	filtRes, err := mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID: sid, CallerConvID: w1.ConversationID, Channel: "domain:auth",
	})
	if err != nil {
		t.Fatalf("ReadBoardWithOptions(channel): %v", err)
	}
	if filtRes.CursorAdvanced || len(filtRes.Entries) != 1 || !strings.Contains(filtRes.Entries[0].Text, "AUTH-CONTRACT-V1") {
		t.Fatalf("unexpected filtered channel read result: %+v", filtRes)
	}
	afterRead := mgr.GetSwarmOrNil(sid).Members["w1"]
	if afterRead.LastReadSeq != beforeRead.LastReadSeq || afterRead.LastSeenPromptSeq != beforeRead.LastSeenPromptSeq {
		t.Fatalf("filtered channel read must not advance cursors: before=(%d,%d) after=(%d,%d)",
			beforeRead.LastReadSeq, beforeRead.LastSeenPromptSeq, afterRead.LastReadSeq, afterRead.LastSeenPromptSeq)
	}

	// 3. PreInvocation delta delivers passive silent subscribed entry, hides unsubscribed silent & unrelated task.
	deltaW1 := mgr.BuildPreInvocationDelta(w1.ConversationID)
	if !strings.Contains(deltaW1, "AUTH-CONTRACT-V1") {
		t.Fatalf("expected passive silent:true domain:auth entry in w1 delta, got:\n%s", deltaW1)
	}
	if strings.Contains(deltaW1, "HIDDEN-BILLING-SILENT") {
		t.Fatalf("expected unsubscribed silent entry hidden from w1 delta, got:\n%s", deltaW1)
	}
	if strings.Contains(deltaW1, "t_other_lane") {
		t.Fatalf("expected unrelated task_created filtered from w1 delta, got:\n%s", deltaW1)
	}
	if deltaIdle := mgr.BuildPreInvocationDelta(wIdle.ConversationID); deltaIdle != "" {
		t.Fatalf("expected empty delta for unaffected widle, got:\n%s", deltaIdle)
	}

	// 4. >8 relevant entries emit explicit omission footer with exact since_seq = oldestOmitted - 1!
	var seqs []uint64
	for i := 1; i <= 11; i++ {
		e, err := mgr.PostBoard(PostBoardRequest{
			SwarmID: sid, CallerConvID: coordConv, Channel: DefaultChannelContracts, Silent: true,
			Text: fmt.Sprintf("CONTRACT-SEQ-%02d", i),
		})
		if err != nil {
			t.Fatalf("PostBoard(%d): %v", i, err)
		}
		seqs = append(seqs, e.Seq)
	}
	deltaMany := mgr.BuildPreInvocationDelta(w1.ConversationID)
	wantFooter := fmt.Sprintf("(+3 relevant omitted; call `nex_board_read(swarm_id=%q, since_seq=%d)`)", sid, seqs[0]-1)
	if !strings.Contains(deltaMany, wantFooter) {
		t.Fatalf("expected exact omission footer %q, got:\n%s", wantFooter, deltaMany)
	}
	// Follow the exact since_seq pagination cursor and verify omitted entries #1..#3 are returned!
	pageRes, err := mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID: sid, CallerConvID: w1.ConversationID, Channel: DefaultChannelContracts,
		SinceSeq: seqs[0] - 1, SinceSeqExplicit: true, Limit: 3,
	})
	if err != nil {
		t.Fatalf("ReadBoardWithOptions(since_seq): %v", err)
	}
	if len(pageRes.Entries) != 3 || pageRes.Entries[0].Seq != seqs[0] || !strings.Contains(pageRes.Entries[0].Text, "CONTRACT-SEQ-01") {
		t.Fatalf("expected pagination cursor to recover omitted entries starting at seq %d, got %+v", seqs[0], pageRes.Entries)
	}

	// 5. @coordinator retains full summary visibility for all non-silent entries in its own swarm.
	_ = mgr.BuildPreInvocationDelta(coordConv)
	if _, err := mgr.PostBoard(PostBoardRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, Channel: "domain:auth",
		Text: "COORD-VISIBILITY-CHECK non-silent update",
	}); err != nil {
		t.Fatalf("PostBoard(w1): %v", err)
	}
	deltaCoord := mgr.BuildPreInvocationDelta(coordConv)
	if !strings.Contains(deltaCoord, "COORD-VISIBILITY-CHECK") {
		t.Fatalf("expected @coordinator full visibility of non-silent entry, got:\n%s", deltaCoord)
	}

	// 6. Multi-swarm verifier 8-swarm cap: prioritize pending reviews/ballots -> mentions -> passive subscribed deltas,
	//    and do NOT advance LastSeenPromptSeq on unemitted passive swarms!
	sharedVerConv := "conv-shared-verifier-cap"
	var swarmIDs []string
	var coordConvs []string
	for i := 0; i < 10; i++ {
		cConv := fmt.Sprintf("conv-cap-coord-%02d", i)
		s, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title: fmt.Sprintf("Cap Swarm %02d", i), GoalPurpose: "Test 8-swarm cap", CoordinatorConvID: cConv,
		})
		if err != nil {
			t.Fatalf("InitSwarm(%d): %v", i, err)
		}
		swarmIDs = append(swarmIDs, s.SwarmID)
		coordConvs = append(coordConvs, cConv)
		// Enroll the same verifier conversation across all 10 swarms by reusing sharedVerConv via live state.
		vMem, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: s.SwarmID, CallerConvID: cConv, Name: "ver-shared", Role: RoleVerifier, Brief: "Shared verifier", StartParked: true,
		})
		if err != nil {
			t.Fatalf("SpawnMember(ver-shared %d): %v", i, err)
		}
		// Rebind member to sharedVerConv across all 10 swarms to simulate an inherited multi-swarm verifier.
		lsSw, err := mgr.getLive(s.SwarmID)
		if err != nil {
			t.Fatal(err)
		}
		lsSw.mu.Lock()
		oldConv := vMem.ConversationID
		lsSw.state.Members["ver-shared"].ConversationID = sharedVerConv
		lsSw.state.Members["ver-shared"].LastSeenPromptSeq = lsSw.state.BoardSeq
		lsSw.mu.Unlock()
		mgr.removeConvMembership(oldConv, s.SwarmID)
		mgr.addConvMembership(sharedVerConv, ConvMembership{
			SwarmID: s.SwarmID, MemberName: "ver-shared", Role: RoleVerifier, Depth: i,
		})
	}
	// Swarms 0..5: passive subscribed silent:true posts on "contracts" (6 passive swarms).
	for i := 0; i < 6; i++ {
		if _, err := mgr.PostBoard(PostBoardRequest{
			SwarmID: swarmIDs[i], CallerConvID: coordConvs[i], Channel: DefaultChannelContracts, Silent: true,
			Text: fmt.Sprintf("PASSIVE-SWARM-%02d", i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Swarms 6..7: direct @ver-shared mentions (2 mention swarms).
	for i := 6; i < 8; i++ {
		if _, err := mgr.PostBoard(PostBoardRequest{
			SwarmID: swarmIDs[i], CallerConvID: coordConvs[i],
			Text: fmt.Sprintf("@ver-shared MENTION-SWARM-%02d", i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Swarms 8..9: pending witness reviews (2 tier-1 review swarms, even at deeper depth!).
	for i := 8; i < 10; i++ {
		wk, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: swarmIDs[i], CallerConvID: coordConvs[i], Name: "wk", Role: RoleWorker, Brief: "Worker",
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: swarmIDs[i], CallerConvID: coordConvs[i], Name: "t_rev", Purpose: "Review me", Witnesses: []string{"ver-shared"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: swarmIDs[i], CallerConvID: coordConvs[i], TaskName: "t_rev", Assignee: "wk",
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: swarmIDs[i], CallerConvID: wk.ConversationID, TaskName: "t_rev", Content: "Ready", Summary: "Ready",
		}); err != nil {
			t.Fatal(err)
		}
	}

	firstDelta := mgr.BuildPreInvocationDelta(sharedVerConv)
	if count := strings.Count(firstDelta, "<nectere_board_delta "); count != 8 {
		t.Fatalf("expected 8-swarm cap on multi-swarm verifier delta, got %d blocks:\n%s", count, firstDelta)
	}
	// Tier-1 reviews (swarms 8, 9) and Tier-2 mentions (swarms 6, 7) MUST all appear in the first 8!
	for _, want := range []string{swarmIDs[8], swarmIDs[9], "MENTION-SWARM-06", "MENTION-SWARM-07"} {
		if !strings.Contains(firstDelta, want) {
			t.Fatalf("expected prioritized item %q in first 8-swarm delta, got:\n%s", want, firstDelta)
		}
	}
	// Swarms 4 & 5 (the 5th & 6th passive swarms) were omitted by the 8-swarm cap; their cursors MUST NOT have advanced!
	if strings.Contains(firstDelta, "PASSIVE-SWARM-04") || strings.Contains(firstDelta, "PASSIVE-SWARM-05") {
		t.Fatalf("expected swarms 4 & 5 deferred past 8-swarm cap, got:\n%s", firstDelta)
	}
	// On the next turn, unemitted passive swarms 4 & 5 MUST still appear!
	secondDelta := mgr.BuildPreInvocationDelta(sharedVerConv)
	if !strings.Contains(secondDelta, "PASSIVE-SWARM-04") || !strings.Contains(secondDelta, "PASSIVE-SWARM-05") {
		t.Fatalf("expected unemitted passive swarms 4 & 5 to retain unread cursors and deliver on next delta, got:\n%s", secondDelta)
	}
}

func TestContextRefsNonBlockingInjection(t *testing.T) {
	ctx := context.Background()
	mgr, _, _, sid, coordConv := setupCollabSwarm(t, false, 1)

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Upstream worker"})
	if err != nil {
		t.Fatal(err)
	}
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w2", Role: RoleWorker, Brief: "Downstream worker"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "Verifier", StartParked: true})
	if err != nil {
		t.Fatal(err)
	}

	bbEntry, err := mgr.PutBlackboardEntry(ctx, PutBlackboardRequest{
		SwarmID: sid, CallerConvID: coordConv, ID: "bb-schema-1",
		Kind: BlackboardKindContract, Domain: "api", Title: "API v2 Schema", Body: "Field id is string UUID",
	})
	if err != nil {
		t.Fatalf("PutBlackboardEntry: %v", err)
	}

	// Create upstream task (unreported) + downstream task with non-blocking ContextRefs (NO hard DependsOn).
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_up_ctx", Purpose: "Draft proto", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	tDown, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_down_ctx", Purpose: "Implement handler",
		Witnesses: []string{"v1"},
		ContextRefs: []ContextRef{
			{TaskName: "t_up_ctx", Note: "watch for proto changes"},
			{BlackboardID: "bb-schema-1", Note: "shared API contract"},
		},
	})
	if err != nil {
		t.Fatalf("CreateTask(t_down_ctx): %v", err)
	}
	if tDown.Status != TaskStatusUnclaimed {
		t.Fatalf("ContextRefs must never block readiness: expected unclaimed, got %s", tDown.Status)
	}

	// Claim t_up_ctx (remains active/unreported), then claim t_down_ctx IMMEDIATELY!
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_up_ctx", Assignee: "w1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_down_ctx", Assignee: "w2"}); err != nil {
		t.Fatalf("expected t_down_ctx claimable while context_ref t_up_ctx is active: %v", err)
	}
	// ResolveTaskContextRefs shows bb-schema-1 resolved with SHA-256 and t_up_ctx pending.
	refsBefore, err := mgr.ResolveTaskContextRefs(sid, "t_down_ctx")
	if err != nil || len(refsBefore) != 2 {
		t.Fatalf("ResolveTaskContextRefs: refs=%+v err=%v", refsBefore, err)
	}
	if refsBefore[0].Resolved || refsBefore[0].TaskName != "t_up_ctx" {
		t.Fatalf("expected t_up_ctx pending before report, got %+v", refsBefore[0])
	}
	if !refsBefore[1].Resolved || refsBefore[1].Digest != bbEntry.EntrySHA256 {
		t.Fatalf("expected bb-schema-1 resolved with EntrySHA256=%s, got %+v", bbEntry.EntrySHA256, refsBefore[1])
	}

	// Catch up w2's prompt cursor, then report t_up_ctx -> w2 MUST passively receive t_up_ctx's update via RelevantBoardSeq!
	_ = mgr.BuildPreInvocationDelta(w2.ConversationID)
	w2Before := mgr.GetSwarmOrNil(sid).Members["w2"].RelevantBoardSeq

	upReported, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_up_ctx",
		Content: "proto v2 finalized", Summary: "Proto v2 ready for handlers",
	})
	if err != nil {
		t.Fatalf("ReportWork(t_up_ctx): %v", err)
	}
	w2After := mgr.GetSwarmOrNil(sid).Members["w2"].RelevantBoardSeq
	if w2After <= w2Before {
		t.Fatalf("expected unresolved context_ref report to bump w2 RelevantBoardSeq (%d -> %d)", w2Before, w2After)
	}
	deltaW2 := mgr.BuildPreInvocationDelta(w2.ConversationID)
	if !strings.Contains(deltaW2, "Proto v2 ready for handlers") || !strings.Contains(deltaW2, upReported.Artifacts["output"].Digest) {
		t.Fatalf("expected w2 passive delta to surface context_ref report digest & summary, got:\n%s", deltaW2)
	}
	refsAfter, err := mgr.ResolveTaskContextRefs(sid, "t_down_ctx")
	if err != nil || !refsAfter[0].Resolved || refsAfter[0].Digest != upReported.Artifacts["output"].Digest {
		t.Fatalf("expected ResolveTaskContextRefs to now resolve t_up_ctx digest, got %+v err=%v", refsAfter, err)
	}
}

func TestBlockFastSafeSiblingCancelAndWitnessThread(t *testing.T) {
	ctx := context.Background()
	mgr, ls, _, sid, coordConv := setupCollabSwarm(t, false, 2)

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Worker 1"})
	if err != nil {
		t.Fatal(err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "Verifier 1", StartParked: true})
	if err != nil {
		t.Fatal(err)
	}
	v2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v2", Role: RoleVerifier, Brief: "Verifier 2", StartParked: true})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Default block_fast in BOTH createTaskLocked (explicit >=2 witnesses) AND claimTaskLocked (default_witness_count=2).
	tExplicit, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_fast_explicit", Purpose: "Explicit 2 witnesses", Witnesses: []string{"v1", "v2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if tExplicit.DissentPolicy != "block_fast" {
		t.Fatalf("expected createTaskLocked default DissentPolicy=block_fast for >=2 witnesses, got %q", tExplicit.DissentPolicy)
	}
	tImplicit, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_fast_implicit", Purpose: "DefaultWitnessCount=2",
	})
	if err != nil {
		t.Fatal(err)
	}
	if tImplicit.DissentPolicy != "block_fast" {
		t.Fatalf("expected createTaskLocked default DissentPolicy=block_fast under DefaultWitnessCount=2, got %q", tImplicit.DissentPolicy)
	}
	// Also test explicit override to "block" is preserved, and claimTaskLocked upgrades non-explicit "block" with >=2 witnesses.
	tPinnedBlock, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_pinned_block", Purpose: "Pinned block", Witnesses: []string{"v1", "v2"}, DissentPolicy: "block",
	})
	if err != nil || tPinnedBlock.DissentPolicy != "block" {
		t.Fatalf("expected explicit DissentPolicy=block preserved, got %+v err=%v", tPinnedBlock, err)
	}

	// 2. Safe sibling early-cancel when sibling v2 has NO other in-flight work.
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_fast_explicit", Assignee: "w1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_fast_explicit", Content: "Buggy code v1", Summary: "v1",
	}); err != nil {
		t.Fatal(err)
	}
	_ = mgr.BuildPreInvocationDelta(v2.ConversationID)
	cancelsBefore := len(ls.cancelled)
	coordSentBefore := len(ls.sentFor(coordConv))

	rev1, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_fast_explicit", Dissent: true,
		Assessment: "Critical nil deref at engine.go:42",
	})
	if err != nil {
		t.Fatalf("WitnessReview(v1 dissent): %v", err)
	}
	if rev1.Status != TaskStatusReviewed || !isFastRejectReady(rev1) {
		t.Fatalf("expected block_fast dissent to flip TaskStatusReviewed & isFastRejectReady=true, got status=%s", rev1.Status)
	}
	// Sibling v2 MUST NOT have a pending review, MUST be allowed to park, and MUST have been cancelled cleanly!
	if pendingV2 := mgr.PendingReviewsForMember(sid, v2.ConversationID); len(pendingV2) != 0 {
		t.Fatalf("expected 0 pending reviews for v2 after block_fast dissent, got %v", pendingV2)
	}
	if cont, reason := mgr.CheckStopGuard(v2.ConversationID); cont {
		t.Fatalf("expected CheckStopGuard to allow v2 to stop after block_fast dissent, got %q", reason)
	}
	ls.mu.Lock()
	gotCancels := slices.Clone(ls.cancelled[cancelsBefore:])
	ls.mu.Unlock()
	if !slices.Contains(gotCancels, v2.ConversationID) {
		t.Fatalf("expected CancelCascadeInvocation for idle sibling witness v2 (%s), got %v", v2.ConversationID, gotCancels)
	}
	// Verify ONE silent:true entry landed on witness:t_fast_explicit and delivers passively to v2!
	wtRes, err := mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID: sid, CallerConvID: v2.ConversationID, Channel: "witness:t_fast_explicit",
	})
	if err != nil || len(wtRes.Entries) != 1 || wtRes.Entries[0].Meta["silent"] != "true" {
		t.Fatalf("expected 1 silent:true witness:<task> entry, got err=%v entries=%+v", err, wtRes.Entries)
	}
	// Coordinator wake prompt MUST advise immediate reject (NOT contradictory "wait for remaining witnesses").
	time.Sleep(120 * time.Millisecond)
	coordMsgs := ls.sentFor(coordConv)[coordSentBefore:]
	sawImmediateRejectHint := false
	for _, msg := range coordMsgs {
		if strings.Contains(msg.Prompt, "BLOCK_FAST DISSENT") && strings.Contains(msg.Prompt, "no need to wait for remaining witnesses") {
			sawImmediateRejectHint = true
		}
	}
	if !sawImmediateRejectHint {
		t.Fatalf("expected block_fast coordinator wake hint advising immediate reject, got %+v", coordMsgs)
	}
	// Coordinator resolves as accept immediately -> MUST fail because of blocking dissent; reject immediately succeeds!
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_fast_explicit", Outcome: "reject", Reason: "fix nil deref",
	}); err != nil {
		t.Fatalf("expected immediate block_fast reject without waiting for v2 to succeed: %v", err)
	}

	// 3. Safe sibling supersede notice (NO CancelCascadeInvocation!) when sibling v2 HAS another in-flight review!
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w2", Role: RoleWorker, Brief: "Worker 2"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_other_busy", Purpose: "Other task reviewed by v2", Witnesses: []string{"v2"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_other_busy", Assignee: "w2"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w2.ConversationID, TaskName: "t_other_busy", Content: "Other work", Summary: "Other ready",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_fast_implicit", Assignee: "w1", Witnesses: []string{"v1", "v2"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_fast_implicit", Content: "Impl v1", Summary: "Impl v1",
	}); err != nil {
		t.Fatal(err)
	}
	cancelsBefore = len(ls.cancelled)
	v2SentBefore := len(ls.sentFor(v2.ConversationID))
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_fast_implicit", Dissent: true, Assessment: "Race in map write",
	}); err != nil {
		t.Fatal(err)
	}
	ls.mu.Lock()
	gotCancels = slices.Clone(ls.cancelled[cancelsBefore:])
	ls.mu.Unlock()
	if slices.Contains(gotCancels, v2.ConversationID) {
		t.Fatalf("sibling v2 has another in-flight review t_other_busy and MUST NOT be cancelled! got %v", gotCancels)
	}
	sawSupersede := false
	for _, msg := range ls.sentFor(v2.ConversationID)[v2SentBefore:] {
		if strings.Contains(msg.Prompt, "Nectere Supersede") && strings.Contains(msg.Prompt, "t_fast_implicit") {
			sawSupersede = true
		}
	}
	if !sawSupersede {
		t.Fatalf("expected non-interrupting supersede notice for busy sibling v2, got %+v", ls.sentFor(v2.ConversationID)[v2SentBefore:])
	}

	// 4. Split verdict (v1 approves, v2 dissents) -> 1-turn ChallengeAssessment cap + Gen-2 witness calibration + subscription pruning on settle!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_split", Purpose: "Split calibration test", Witnesses: []string{"v1", "v2"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_split", Assignee: "w1"}); err != nil {
		t.Fatal(err)
	}
	// Verify v1 & v2 auto-subscribed to task:t_split and witness:t_split on claim.
	stClaimed := mgr.GetSwarmOrNil(sid)
	if !slices.Contains(stClaimed.Members["v1"].Subscriptions, "witness:t_split") ||
		!slices.Contains(stClaimed.Members["v2"].Subscriptions, "witness:t_split") {
		t.Fatalf("expected v1/v2 auto-subscribed to witness:t_split, got v1=%v v2=%v",
			stClaimed.Members["v1"].Subscriptions, stClaimed.Members["v2"].Subscriptions)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_split", Content: "Split v1", Summary: "Split v1",
	}); err != nil {
		t.Fatal(err)
	}
	// v1 approves, then v2 dissents -> split verdict!
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_split", Dissent: false, Assessment: "Looks clean",
	}); err != nil {
		t.Fatal(err)
	}
	splitRec, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v2.ConversationID, TaskName: "t_split", Dissent: true,
		Assessment: "SQL injection at sql_state.go:88",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(splitRec.PriorSplitCalibration, "SQL injection at sql_state.go:88") ||
		!slices.Equal(splitRec.PriorSplitApprovers, []string{"v1"}) || splitRec.PriorSplitGeneration != 1 {
		t.Fatalf("expected PriorSplitCalibration & PriorSplitApprovers=[v1] gen=1, got cal=%q approvers=%v gen=%d",
			splitRec.PriorSplitCalibration, splitRec.PriorSplitApprovers, splitRec.PriorSplitGeneration)
	}
	// 1-turn ChallengeAssessment by v1 succeeds!
	chalRec, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_split",
		ChallengeAssessment: "Confirmed v2 finding on sql_state.go:88; agreeing with rework.",
	})
	if err != nil {
		t.Fatalf("expected 1st ChallengeAssessment on split verdict to succeed: %v", err)
	}
	if chalRec.ChallengeCount != 1 || chalRec.Reviews[0].ChallengeAssessment == "" {
		t.Fatalf("expected ChallengeCount=1 and recorded ChallengeAssessment, got %+v", chalRec)
	}
	// 2nd ChallengeAssessment in same generation MUST be rejected by cap!
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v2.ConversationID, TaskName: "t_split",
		ChallengeAssessment: "Second turn ping-pong",
	}); err == nil || !strings.Contains(err.Error(), "challenge cap") {
		t.Fatalf("expected 2nd ChallengeAssessment in same generation rejected by cap, got: %v", err)
	}

	// Reject + AutoReclaim gen 2 -> ReportWork gen 2 -> v1 (prior approver) gets calibration in BOTH wake & delta, v2 does NOT!
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_split", Outcome: "reject", AutoReclaim: true, Reason: "Fix SQL injection",
	}); err != nil {
		t.Fatalf("ResolveTask(reject+auto_reclaim): %v", err)
	}
	_ = mgr.BuildPreInvocationDelta(v1.ConversationID)
	_ = mgr.BuildPreInvocationDelta(v2.ConversationID)
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_split", Content: "Fixed parameterized SQL", Summary: "Split v2 fixed",
	}); err != nil {
		t.Fatalf("ReportWork(gen 2): %v", err)
	}
	deltaV1Gen2 := mgr.BuildPreInvocationDelta(v1.ConversationID)
	deltaV2Gen2 := mgr.BuildPreInvocationDelta(v2.ConversationID)
	if !strings.Contains(deltaV1Gen2, "WITNESS CALIBRATION from prior split verdict gen 1") ||
		!strings.Contains(deltaV1Gen2, "SQL injection at sql_state.go:88") {
		t.Fatalf("expected prior approver v1 gen-2 delta to contain split calibration, got:\n%s", deltaV1Gen2)
	}
	if strings.Contains(deltaV2Gen2, "WITNESS CALIBRATION from prior split verdict") {
		t.Fatalf("expected prior dissenter v2 NOT to receive approver calibration, got:\n%s", deltaV2Gen2)
	}

	// Both approve gen 2 -> accept -> subscriptions task:t_split & witness:t_split MUST be pruned!
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_split", Dissent: false, Assessment: "Verified parameterized"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: v2.ConversationID, TaskName: "t_split", Dissent: false, Assessment: "Verified fixed"}); err != nil {
		t.Fatal(err)
	}
	accepted, err := mgr.ResolveTask(ResolveTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_split", Outcome: "accept", Reason: "Clean"})
	if err != nil {
		t.Fatal(err)
	}
	if accepted.PriorSplitCalibration != "" || len(accepted.PriorSplitApprovers) != 0 {
		t.Fatalf("expected PriorSplitCalibration cleared on terminal settle, got %q %v", accepted.PriorSplitCalibration, accepted.PriorSplitApprovers)
	}
	stAfterSettle := mgr.GetSwarmOrNil(sid)
	if slices.Contains(stAfterSettle.Members["v1"].Subscriptions, "witness:t_split") ||
		slices.Contains(stAfterSettle.Members["v1"].Subscriptions, "task:t_split") ||
		slices.Contains(stAfterSettle.Members["w1"].Subscriptions, "task:t_split") {
		t.Fatalf("expected completed task/witness subscriptions pruned on settlement, got v1=%v w1=%v",
			stAfterSettle.Members["v1"].Subscriptions, stAfterSettle.Members["w1"].Subscriptions)
	}
}

func TestContributionSubSlotHandoff(t *testing.T) {
	ctx := context.Background()
	mgr, _, _, sid, coordConv := setupCollabSwarm(t, false, 1)

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Producer"})
	if err != nil {
		t.Fatal(err)
	}
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w2", Role: RoleWorker, Brief: "Consumer"})
	if err != nil {
		t.Fatal(err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "Verifier", StartParked: true})
	if err != nil {
		t.Fatal(err)
	}

	// Upstream declares primary "output" + secondary "test_patch" + "types_patch".
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_producer", Purpose: "Build feature + test patch",
		Outputs: []string{"output", "test_patch", "types_patch"}, Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	// Downstream hard-depends specifically on slot="test_patch"!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_consumer", Purpose: "Run test_patch suite",
		DependsOn: []PendingTaskDep{{Input: "tests", TaskName: "t_producer", Outcome: nex.TaskAccepted, Slot: "test_patch"}},
		Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_producer", Assignee: "w1"}); err != nil {
		t.Fatal(err)
	}

	// Undeclared slot MUST be rejected!
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_producer", Slot: "bogus_slot", Content: "nope",
	}); err == nil || !strings.Contains(err.Error(), "not declared") {
		t.Fatalf("expected undeclared slot rejected, got: %v", err)
	}

	// Stage secondary slot "test_patch" while task stays active!
	testPatchBody := "diff --git a/foo_test.go b/foo_test.go\n+func TestFoo(t *testing.T) {}\n"
	staged, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_producer",
		Slot: "test_patch", Content: testPatchBody, Summary: "Staged unit tests",
	})
	if err != nil {
		t.Fatalf("stageContributionSubSlot(test_patch): %v", err)
	}
	if staged.Status != TaskStatusActive {
		t.Fatalf("expected task to stay active after staging secondary slot, got %s", staged.Status)
	}
	testPatchDigest := staged.Artifacts["test_patch"].Digest
	if testPatchDigest == "" {
		t.Fatalf("expected staged test_patch digest recorded, got %+v", staged.Artifacts)
	}

	// Commit primary "output" + AdditionalSlots["types_patch"] in one report!
	typesPatchBody := "type Foo struct { ID string }\n"
	reported, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_producer",
		Slot:            "output",
		Content:         "Primary implementation summary",
		Summary:         "Feature + tests + types complete",
		AdditionalSlots: map[string]string{"types_patch": typesPatchBody},
	})
	if err != nil {
		t.Fatalf("ReportWork(primary + additional_slots): %v", err)
	}
	if reported.Status != TaskStatusReported {
		t.Fatalf("expected TaskStatusReported after primary report, got %s", reported.Status)
	}
	if reported.Artifacts["test_patch"].Digest != testPatchDigest || reported.Artifacts["types_patch"].Digest == "" || reported.Artifacts["output"].Digest == "" {
		t.Fatalf("expected all 3 slots recorded in rec.Artifacts, got %+v", reported.Artifacts)
	}

	// Approve & accept t_producer -> verify TaskResult.Artifacts includes exact SHA-256 of test_patch!
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_producer", Dissent: false, Assessment: "All 3 slots verified"}); err != nil {
		t.Fatal(err)
	}
	accepted, err := mgr.ResolveTask(ResolveTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_producer", Outcome: "accept", Reason: "Verified"})
	if err != nil {
		t.Fatalf("ResolveTask(t_producer): %v", err)
	}
	foundTestSlot := false
	foundTypesSlot := false
	for _, a := range accepted.Result.Artifacts {
		if a.Slot == "test_patch" && a.Digest == testPatchDigest {
			foundTestSlot = true
		}
		if a.Slot == "types_patch" && a.Digest == reported.Artifacts["types_patch"].Digest {
			foundTypesSlot = true
		}
	}
	if !foundTestSlot || !foundTypesSlot {
		t.Fatalf("expected TaskResult.Artifacts to carry staged test_patch and additional types_patch digests, got %+v", accepted.Result.Artifacts)
	}

	// Downstream t_consumer must now be unlocked and claimable, pinning exact test_patch SHA-256!
	claimedDown, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_consumer", Assignee: "w2"})
	if err != nil {
		t.Fatalf("ClaimTask(t_consumer): %v", err)
	}
	if len(claimedDown.PinnedDeps) != 1 || claimedDown.PinnedDeps[0].Digest != testPatchDigest || claimedDown.PinnedDeps[0].Input != "tests" {
		t.Fatalf("expected t_consumer pinned to exact test_patch SHA-256 %s, got %+v", testPatchDigest, claimedDown.PinnedDeps)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: w2.ConversationID, TaskName: "t_consumer", Content: "Tests passed", Summary: "Green"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_consumer", Dissent: false, Assessment: "Green"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_consumer", Outcome: "accept", Reason: "Green"}); err != nil {
		t.Fatal(err)
	}
	// Offline proof verification MUST verify every artifact slot SHA-256!
	proofRep, err := mgr.VerifySwarmProofs(sid, false)
	if err != nil || !proofRep.AllVerified {
		t.Fatalf("expected VerifySwarmProofs AllVerified=true across sub-slot handoff, got err=%v rep=%+v", err, proofRep)
	}
}

func TestWakeIntentServerTTLHopsAndUrgentPeerMerge(t *testing.T) {
	ctx := context.Background()
	mgr, ls, _, sid, coordConv := setupCollabSwarm(t, false, 1)

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Worker 1", StartParked: true})
	if err != nil {
		t.Fatal(err)
	}
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w2", Role: RoleWorker, Brief: "Worker 2", StartParked: true})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Server-authoritative monotonic ttl_hops on thread "th-api":
	//    Root defaults to 2; reply attempting ttl_hops=6 clamps to 1; next reply attempting ttl_hops=2 clamps to 0 & downgrades to silent:true!
	e1, err := mgr.PostBoard(PostBoardRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, ThreadID: "th-api", Intent: BoardIntentRequestReply,
		Text: "@w2 please confirm API field name",
	})
	if err != nil {
		t.Fatalf("PostBoard root: %v", err)
	}
	if e1.TTLHops != 2 || isSilentEntry(*e1) {
		t.Fatalf("expected thread root ttl_hops=2 non-silent, got ttl=%d meta=%v", e1.TTLHops, e1.Meta)
	}
	time.Sleep(80 * time.Millisecond)
	if len(ls.sentFor(w2.ConversationID)) == 0 {
		t.Fatalf("expected w2 woken on thread root ttl_hops=2")
	}

	e2, err := mgr.PostBoard(PostBoardRequest{
		SwarmID: sid, CallerConvID: w2.ConversationID, ThreadID: "th-api", Intent: BoardIntentRequestReply,
		TTLHops: intPtr(6), // LLM tries to reset TTL to 6 -> server MUST clamp to min(6, 2-1) = 1!
		Text:    "@w1 field name is account_id",
	})
	if err != nil {
		t.Fatalf("PostBoard reply 1: %v", err)
	}
	if e2.TTLHops != 1 || isSilentEntry(*e2) {
		t.Fatalf("expected monotonic clamp ttl_hops=1 non-silent, got ttl=%d meta=%v", e2.TTLHops, e2.Meta)
	}

	w2Before := len(ls.sentFor(w2.ConversationID))
	e3, err := mgr.PostBoard(PostBoardRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, ThreadID: "th-api", Intent: BoardIntentRequestReply,
		TTLHops: intPtr(2), // LLM tries to loop with ttl_hops=2 -> server MUST clamp to 0 & downgrade to silent:true!
		Text:    "@w2 thanks confirming again",
	})
	if err != nil {
		t.Fatalf("PostBoard reply 2: %v", err)
	}
	if e3.TTLHops != 0 || !isSilentEntry(*e3) || e3.Meta["ttl_exhausted"] != "true" {
		t.Fatalf("expected ttl_hops=0 auto-downgrade to silent:true + ttl_exhausted, got ttl=%d meta=%v", e3.TTLHops, e3.Meta)
	}
	time.Sleep(80 * time.Millisecond)
	if len(ls.sentFor(w2.ConversationID)) != w2Before {
		t.Fatalf("expected ZERO wake when ttl_hops reached 0, got %d new wakes", len(ls.sentFor(w2.ConversationID))-w2Before)
	}

	// 2. Per-(sender, recipient) peer wake rate cap prevents wake storms even when thread_id is omitted!
	mgr.SetPeerWakeRateLimitForTests(2, time.Minute)
	// First 2 unthreaded posts from w1 -> w2 wake w2; 3rd is rate-limited!
	// Use fresh member w3 so earlier th-api wakes don't consume the window.
	w3, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w3", Role: RoleWorker, Brief: "Worker 3", StartParked: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 2; i++ {
		if _, err := mgr.PostBoard(PostBoardRequest{
			SwarmID: sid, CallerConvID: w1.ConversationID, Text: fmt.Sprintf("@w3 ping #%d", i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(80 * time.Millisecond)
	w3CountAfter2 := len(ls.sentFor(w3.ConversationID))
	if w3CountAfter2 == 0 {
		t.Fatalf("expected w3 woken for initial peer pings within cap")
	}
	eLimited, err := mgr.PostBoard(PostBoardRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, Text: "@w3 ping #3 over cap",
	})
	if err != nil {
		t.Fatal(err)
	}
	if eLimited.Meta["wake_rate_limited"] != "true" {
		t.Fatalf("expected 3rd peer wake to be rate-limited, got meta=%v", eLimited.Meta)
	}
	time.Sleep(80 * time.Millisecond)
	if len(ls.sentFor(w3.ConversationID)) != w3CountAfter2 {
		t.Fatalf("expected 0 new wakes after hitting per-(sender,recipient) rate cap")
	}

	// 3. urgentPeer wakes when recipient is RUNNING MUST defer + retry with backoff instead of dropping!
	mgr.SetPeerWakeRateLimitForTests(10, time.Minute)
	ls.setStatus(w3.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	w3BeforeUrgent := len(ls.sentFor(w3.ConversationID))
	if _, err := mgr.PostBoard(PostBoardRequest{
		SwarmID: sid, CallerConvID: w2.ConversationID, ThreadID: "th-critique", Intent: BoardIntentCritique,
		Text: "@w3 urgent critique on locking order",
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(80 * time.Millisecond)
	if len(ls.sentFor(w3.ConversationID)) != w3BeforeUrgent {
		t.Fatalf("expected 0 sends while w3 is RUNNING")
	}
	// PendingWakeSeq must have been recorded by onDeferred!
	if pwSeq := mgr.GetSwarmOrNil(sid).Members["w3"].PendingWakeSeq; pwSeq == 0 {
		t.Fatalf("expected urgentPeer wake on RUNNING target to record PendingWakeSeq via onDeferred")
	}
	// Flip w3 back to IDLE -> bounded retry backoff MUST deliver the deferred urgentPeer wake!
	ls.setStatus(w3.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	deadline := time.Now().Add(2500 * time.Millisecond)
	delivered := false
	for time.Now().Before(deadline) {
		if len(ls.sentFor(w3.ConversationID)) > w3BeforeUrgent {
			delivered = true
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !delivered {
		t.Fatalf("expected deferred urgentPeer wake to retry and deliver once w3 flipped IDLE")
	}

	// 4. Direct unit verification of wake.go requeueRetry merging urgentPeer (preserving urgentPeer across coalesced retries).
	wr := newWakeRouter(ls, 20*time.Millisecond, nil)
	defer wr.Stop()
	wr.mu.Lock()
	wr.pending["swm:w1"] = &wakeTarget{
		swarmID:    "swm",
		memberName: "w1",
		convID:     w1.ConversationID,
		latestSeq:  5,
		urgentPeer: false,
	}
	wr.mu.Unlock()
	wr.requeueRetry("swm:w1", &wakeTarget{
		swarmID:    "swm",
		memberName: "w1",
		convID:     w1.ConversationID,
		latestSeq:  6,
		urgentPeer: true,
		urgent:     true,
		retryCount: 1,
	}, 10*time.Second)
	wr.mu.Lock()
	merged := wr.pending["swm:w1"]
	if merged == nil || !merged.urgentPeer || !merged.urgent || merged.latestSeq != 6 || merged.retryCount != 1 {
		wr.mu.Unlock()
		t.Fatalf("expected requeueRetry to merge urgentPeer=true and urgent=true onto existing target, got %+v", merged)
	}
	if timer := wr.timers["swm:w1"]; timer != nil {
		timer.Stop()
	}
	wr.mu.Unlock()
}

func TestBlackboardHashChainAndAncestorQuery_ManagerLineageAndPromote(t *testing.T) {
	ctx := context.Background()
	mgr, _, _, rootID, coordConv := setupCollabSwarm(t, false, 1)

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: rootID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Parent worker"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: rootID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "Parent verifier", StartParked: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: rootID, CallerConvID: coordConv, Name: "t_delegate", Purpose: "Delegate sub-problem", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: rootID, CallerConvID: coordConv, TaskName: "t_delegate", Assignee: "w1"}); err != nil {
		t.Fatal(err)
	}

	// Put a root contract with notify_channel="contracts" (posts silent:true notice!).
	rootContract, err := mgr.PutBlackboardEntry(ctx, PutBlackboardRequest{
		SwarmID: rootID, CallerConvID: coordConv, ID: "root-c1",
		Kind: BlackboardKindContract, Domain: "locking", Files: []string{"internal/swarm/engine.go"},
		Title: "Global lock hierarchy", Body: "Manager.mu -> ls.mu -> leaf locks",
		NotifyChannel: DefaultChannelContracts,
	})
	if err != nil {
		t.Fatalf("PutBlackboardEntry(root): %v", err)
	}
	if rootContract.Seq != 1 || len(rootContract.EntrySHA256) != 64 {
		t.Fatalf("unexpected root blackboard entry: %+v", rootContract)
	}

	// Spawn a depth=1 child swarm under t_delegate via InitSwarm(ParentSwarmID, ParentTaskName).
	childSnap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		ParentSwarmID: rootID, CoordinatorConvID: w1.ConversationID, ParentTaskName: "t_delegate",
		Title: "Child Sub-Swarm", GoalPurpose: "Solve nested lane",
	})
	if err != nil {
		t.Fatalf("InitSwarm(child): %v", err)
	}
	childID := childSnap.SwarmID
	childWorker, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: childID, CallerConvID: w1.ConversationID, Name: "cw1", Role: RoleWorker, Brief: "Child worker",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Put a child finding with promote_to_parent=true!
	childFinding, err := mgr.PutBlackboardEntry(ctx, PutBlackboardRequest{
		SwarmID: childID, CallerConvID: childWorker.ConversationID, ID: "child-h1",
		Kind: BlackboardKindHazard, Domain: "locking", Files: []string{"internal/swarm/collab.go"},
		Title: "Avoid nested child->parent lock", Body: "Walk parent IDs one lock at a time",
		PromoteToParent: true,
	})
	if err != nil {
		t.Fatalf("PutBlackboardEntry(child promote_to_parent): %v", err)
	}
	if childFinding.SwarmID != childID {
		t.Fatalf("expected child swarm_id %s, got %s", childID, childFinding.SwarmID)
	}

	// Default QueryBlackboard on depth>0 child swarm includes ancestors automatically!
	merged, err := mgr.QueryBlackboard(QueryBlackboardRequest{SwarmID: childID, Domain: "locking"})
	if err != nil {
		t.Fatalf("QueryBlackboard(child default include_ancestors): %v", err)
	}
	var gotIDs []string
	for _, e := range merged {
		gotIDs = append(gotIDs, e.SwarmID+":"+e.ID)
	}
	if !slices.Contains(gotIDs, rootID+":root-c1") || !slices.Contains(gotIDs, childID+":child-h1") {
		t.Fatalf("expected child default query to include root-c1 and child-h1, got %v", gotIDs)
	}
	// Explicit include_ancestors=false returns ONLY child entries.
	childOnly, err := mgr.QueryBlackboard(QueryBlackboardRequest{
		SwarmID: childID, Domain: "locking", IncludeAncestors: boolPtr(false),
	})
	if err != nil || len(childOnly) != 1 || childOnly[0].ID != "child-h1" {
		t.Fatalf("expected include_ancestors=false to return only child-h1, got %+v err=%v", childOnly, err)
	}
	// Parent blackboard MUST contain the promoted entry (dedup ID promoted:<childID>:child-h1)!
	parentEntries, err := mgr.QueryBlackboard(QueryBlackboardRequest{SwarmID: rootID, Domain: "locking"})
	if err != nil {
		t.Fatalf("QueryBlackboard(root): %v", err)
	}
	if len(parentEntries) != 2 {
		t.Fatalf("expected 2 entries on parent blackboard (root-c1 + promoted child-h1), got %+v", parentEntries)
	}
	if err := mgr.VerifyBlackboardChain(rootID); err != nil {
		t.Fatalf("VerifyBlackboardChain(root): %v", err)
	}
	if err := mgr.VerifyBlackboardChain(childID); err != nil {
		t.Fatalf("VerifyBlackboardChain(child): %v", err)
	}

	// Remote parent v1 check: when RemoteParentPeer is set and no Comlink v2 dispatcher exists,
	// promote_to_parent MUST return ErrRemoteParentUnsupported; SeedBlackboardSnapshot feeds remote child queries!
	if err := mgr.SetRemoteParentPeer(childID, "remote-peer-v1"); err != nil {
		t.Fatalf("SetRemoteParentPeer: %v", err)
	}
	if _, err := mgr.PutBlackboardEntry(ctx, PutBlackboardRequest{
		SwarmID: childID, CallerConvID: childWorker.ConversationID, ID: "child-v1-fail",
		Kind: BlackboardKindHazard, Domain: "net", Title: "Remote v1 test", Body: "Must fail cleanly",
		PromoteToParent: true,
	}); !errors.Is(err, ErrRemoteParentUnsupported) {
		t.Fatalf("expected ErrRemoteParentUnsupported on v1 remote parent, got %v", err)
	}
	snapForRemote, err := mgr.SnapshotBlackboardForChild(rootID)
	if err != nil || len(snapForRemote) == 0 {
		t.Fatalf("SnapshotBlackboardForChild: entries=%d err=%v", len(snapForRemote), err)
	}
	// Verify snapshot includes contract & hazard entries and can be seeded onto a remote child.
	remoteChild, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Remote Child", GoalPurpose: "Verify seeded snapshot", CoordinatorConvID: "conv-remote-child-coord",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.SeedBlackboardSnapshot(remoteChild.SwarmID, snapForRemote); err != nil {
		t.Fatalf("SeedBlackboardSnapshot: %v", err)
	}
	remoteQueried, err := mgr.QueryBlackboard(QueryBlackboardRequest{
		SwarmID: remoteChild.SwarmID, IncludeAncestors: boolPtr(true),
	})
	if err != nil || len(remoteQueried) == 0 {
		t.Fatalf("expected seeded snapshot entries on remote child query, got %+v err=%v", remoteQueried, err)
	}
	// Verify ReceiveRemoteBlackboardPromote rejects unauthorized child and accepts an authorized active delegated child!
	if _, err := mgr.ReceiveRemoteBlackboardPromote(rootID, remoteChild.SwarmID, BlackboardEntry{
		ID: "rem-unauth", Kind: BlackboardKindFinding, Domain: "fed", Title: "Unauth", Body: "Must fail", Author: "rw1",
	}); err == nil {
		t.Fatalf("expected unauthorized remote blackboard_promote rejected")
	}
	if _, err := mgr.ReceiveRemoteBlackboardPromote(rootID, childID, BlackboardEntry{
		ID: "rem-c1", Kind: BlackboardKindFinding, Domain: "fed",
		Title: "Remote finding", Body: "Promoted via Comlink v2", Author: "rw1",
	}); err != nil {
		t.Fatalf("ReceiveRemoteBlackboardPromote: %v", err)
	}
	// Verify board_entries typed columns persisted Channel/ThreadID/Intent/TTLHops in SQLite!
	lsRoot, _ := mgr.getLive(rootID)
	if lsRoot.sqlState != nil {
		rows, qErr := lsRoot.sqlState.QueryBoard(BoardPageQuery{Channel: DefaultChannelContracts})
		if qErr != nil || len(rows) == 0 {
			t.Fatalf("expected SQLite typed channel index to return contracts notify entry, got len=%d err=%v", len(rows), qErr)
		}
		_ = strconv.Itoa(len(rows))
	}
}

var _ lsclient.API = (*fakeSwarmLS)(nil)
