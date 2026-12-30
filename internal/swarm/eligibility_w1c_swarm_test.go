package swarm

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
)

type w1cHookLS struct {
	lsclient.API
	mu            sync.Mutex
	models        []lsclient.ModelInfo
	resolveResult *lsclient.ResolvedModel
	onTraj        func()
	sent          []lsclient.SendMessageParams
}

func (w *w1cHookLS) GetModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	w.mu.Lock()
	ms := append([]lsclient.ModelInfo(nil), w.models...)
	w.mu.Unlock()
	if len(ms) > 0 {
		return ms, nil
	}
	return w.API.GetModels(ctx)
}

func (w *w1cHookLS) ResolveModel(ctx context.Context, query string) (lsclient.ResolvedModel, error) {
	w.mu.Lock()
	res := w.resolveResult
	w.mu.Unlock()
	if res != nil {
		return *res, nil
	}
	return w.API.ResolveModel(ctx, query)
}

func (w *w1cHookLS) GetAllCascadeTrajectories(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	w.mu.Lock()
	fn := w.onTraj
	w.onTraj = nil
	w.mu.Unlock()
	if fn != nil {
		fn()
	}
	return w.API.GetAllCascadeTrajectories(ctx)
}

func (w *w1cHookLS) SendUserCascadeMessage(ctx context.Context, params lsclient.SendMessageParams) error {
	w.mu.Lock()
	w.sent = append(w.sent, params)
	w.mu.Unlock()
	return w.API.SendUserCascadeMessage(ctx, params)
}

func (w *w1cHookLS) sentCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.sent)
}

func (w *w1cHookLS) sentCopy() []lsclient.SendMessageParams {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]lsclient.SendMessageParams(nil), w.sent...)
}

func w1cGoogleOpenAICatalog() []lsclient.ModelInfo {
	return []lsclient.ModelInfo{
		{ModelEnum: "gemini-2-5-pro", Label: "Gemini 2.5 Pro", BucketID: "b-goog", QuotaKnown: true, QuotaPct: 100},
		{ModelEnum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next", BucketID: "b-goog-flash", QuotaKnown: true, QuotaPct: 100},
		{ModelEnum: "MODEL_GEMINI_FLASH_LITE", Label: "Gemini Flash Lite", BucketID: "b-goog-lite", QuotaKnown: true, QuotaPct: 100},
		{ModelEnum: "gpt-6-3-astra", Label: "GPT-6.3 Astra", BucketID: "b-oai", QuotaKnown: true, QuotaPct: 100},
		{ModelEnum: "gpt-6-1-terra", Label: "GPT-6.1 Terra", BucketID: "b-oai-lite", QuotaKnown: true, QuotaPct: 100},
	}
}

func setMemberModelForW1C(ls *liveSwarm, name, enum, label, requested, family string, fallbackFrom3P bool) {
	editMemberFixtureLocked(ls, name, func(m *MemberRecord) {
		m.ModelEnum = enum
		m.ModelLabel = label
		m.ModelRequested = requested
		m.ModelFamily = family
		m.ProviderFamily = family
		m.FallbackFrom3P = fallbackFrom3P
	})
}

func TestEligibilityW1C_GuardedWaitAndBoardPost(t *testing.T) {
	t0 := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	h := newFastHarness(t, withClock(t0), withStoppedPromptSupervisor(), withStoppedWaker())
	models := w1cGoogleOpenAICatalog()
	h.ls.setModels(models)
	h.mgr.bucketCtrl.UpdateFromModels(models)

	f := h.initSwarm("conv-w1c-coord", "W1C Guarded Cursors", "Verify guarded wait and board post transitions", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = true
	})
	w := f.spawn("w-ok", RoleWorker, "gemini-2-5-pro")
	v := f.spawn("v-ok", RoleVerifier, "gpt-6-3-astra", parked)
	f.task("t_prot", "Audit security auth policy", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/auth/policy.go"}
		r.Witnesses = []string{v.Name}
	})

	ls := f.live()
	ls.mu.Lock()
	setMemberModelForW1C(ls, w.Name, "gemini-2-5-pro", "Gemini 2.5 Pro", "gemini-2-5-pro", "google", false)
	ls.mu.Unlock()

	readAggMember := func(targetLS *liveSwarm, name string) *MemberRecord {
		targetLS.mu.RLock()
		defer targetLS.mu.RUnlock()
		return cloneMember(targetLS.aggregate.Member(name))
	}

	// 1. Eligible worker PostBoard succeeds and updates cursor/post count.
	entry, err := h.mgr.PostBoard(PostBoardRequest{
		SwarmID:      f.id,
		CallerConvID: w.ConversationID,
		Text:         "eligible check-in",
		Silent:       true,
	})
	noErr(t, err, "eligible PostBoard")
	wantTrue(t, entry != nil && entry.Seq > 0, "expected board entry")
	stAfterPost := f.state()
	wantEq(t, stAfterPost.Members[w.Name].PostCount, 1, "eligible PostCount increments")
	wantTrue(t, !stAfterPost.Members[w.Name].WaitingExplicit, "eligible post leaves worker unparked")

	// 2. Eligible worker MarkWait parks cleanly and advances LastReadSeq.
	wRes, err := h.mgr.MarkWait(f.id, w.ConversationID, WakeModeMentions)
	noErr(t, err, "eligible MarkWait")
	wantTrue(t, wRes.Parked, "eligible worker should park")
	stParked := f.state()
	wBefore := stParked.Members[w.Name]
	seqBefore := stParked.BoardSeq
	wantTrue(t, wBefore.WaitingExplicit && wBefore.State == MemberStateWaiting, "worker parked state")

	// 3. Ineligible worker (explorer-only) PostBoard fails closed without mutating aggregate cursor or board.
	// Note: resolveSwarmAndMember updates the lock-free atomic activity timestamp before cursor checks,
	// so assert the aggregate MemberRecord.LastActiveAt directly.
	ls.mu.Lock()
	setMemberModelForW1C(ls, w.Name, "explorer-only", "Explorer Only", "explorer-only", "google", false)
	aggActiveBeforePost := ls.aggregate.Member(w.Name).LastActiveAt
	ls.mu.Unlock()

	h.advance(time.Second)
	if _, err := h.mgr.PostBoard(PostBoardRequest{
		SwarmID:      f.id,
		CallerConvID: w.ConversationID,
		Text:         "@coordinator blocked post",
		Notify:       []string{RoleCoordinator},
	}); err == nil {
		t.Fatal("expected PostBoard to fail closed for ineligible worker")
	}
	stAfterBlockedPost := f.state()
	wantEq(t, stAfterBlockedPost.BoardSeq, seqBefore, "board seq unchanged on denied PostBoard")
	wAfterBlockedPost := readAggMember(ls, w.Name)
	wantEq(t, wAfterBlockedPost.PostCount, wBefore.PostCount, "PostCount unchanged on denied PostBoard")
	wantEq(t, wAfterBlockedPost.State, wBefore.State, "State unchanged on denied PostBoard")
	wantEq(t, wAfterBlockedPost.WaitingExplicit, wBefore.WaitingExplicit, "WaitingExplicit unchanged on denied PostBoard")
	wantTrue(t, wAfterBlockedPost.LastActiveAt.Equal(aggActiveBeforePost), "aggregate LastActiveAt unchanged on denied PostBoard")
	wantTrue(t, !h.mgr.waker.Pending(f.id, RoleCoordinator), "denied PostBoard must not schedule peer wake")

	// 4. Ineligible worker MarkWait (WaitPark) fails closed without mutating cursor/state.
	ls.mu.Lock()
	editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
		m.State = MemberStateWorking
		m.WaitingExplicit = false
		m.LastReadSeq = 0
		m.LastSeenPromptSeq = 0
		m.WakeMode = WakeModeEvents
	})
	ls.mu.Unlock()
	wParkBefore := readAggMember(ls, w.Name)

	h.advance(time.Second)
	if _, err := h.mgr.MarkWait(f.id, w.ConversationID, WakeModeMentions); err == nil {
		t.Fatal("expected MarkWait(WaitPark) to fail closed for ineligible worker")
	}
	wParkAfter := readAggMember(ls, w.Name)
	wantEq(t, wParkAfter.State, MemberStateWorking, "State unchanged on denied WaitPark")
	wantTrue(t, !wParkAfter.WaitingExplicit, "WaitingExplicit unchanged on denied WaitPark")
	wantEq(t, wParkAfter.LastReadSeq, wParkBefore.LastReadSeq, "LastReadSeq unchanged on denied WaitPark")
	wantEq(t, wParkAfter.LastSeenPromptSeq, wParkBefore.LastSeenPromptSeq, "LastSeenPromptSeq unchanged on denied WaitPark")
	wantEq(t, wParkAfter.WakeMode, WakeModeEvents, "WakeMode unchanged on denied WaitPark")
	wantTrue(t, wParkAfter.LastActiveAt.Equal(wParkBefore.LastActiveAt), "aggregate LastActiveAt unchanged on denied WaitPark")

	// 5. Ineligible worker MarkWait (WaitBlocked via unread mention) fails closed without mutating cursor.
	f.post(RoleCoordinator, "@w-ok ping for blocked wait")
	h.advance(time.Second)
	if _, err := h.mgr.MarkWait(f.id, w.ConversationID, WakeModeAny); err == nil {
		t.Fatal("expected MarkWait(WaitBlocked) to fail closed for ineligible worker")
	}
	wBlockedAfter := readAggMember(ls, w.Name)
	wantEq(t, wBlockedAfter.LastReadSeq, wParkBefore.LastReadSeq, "LastReadSeq unchanged on denied WaitBlocked")
	wantEq(t, wBlockedAfter.LastSeenPromptSeq, wParkBefore.LastSeenPromptSeq, "LastSeenPromptSeq unchanged on denied WaitBlocked")
	wantEq(t, wBlockedAfter.WakeMode, WakeModeEvents, "WakeMode unchanged on denied WaitBlocked")

	// 6. Fallback worker posting against a protected task fails closed without mutating board/cursor.
	ls.mu.Lock()
	setMemberModelForW1C(ls, w.Name, "gemini-2-5-pro", "Gemini 2.5 Pro", "gemini-2-5-pro", "google", true)
	ls.mu.Unlock()
	seqBeforeProt := f.state().BoardSeq
	if _, err := h.mgr.PostBoard(PostBoardRequest{
		SwarmID:      f.id,
		CallerConvID: w.ConversationID,
		TaskName:     "t_prot",
		Text:         "fallback touching protected task",
		Silent:       true,
	}); err == nil {
		t.Fatal("expected PostBoard with protected task_name to fail closed for fallback worker")
	}
	wantEq(t, f.state().BoardSeq, seqBeforeProt, "board seq unchanged on protected-task denied PostBoard")

	// 7. CoordinatorWaitStatus while parked: ineligible coordinator fails closed; eligible resumes.
	ls.mu.Lock()
	editMemberFixtureLocked(ls, RoleCoordinator, func(m *MemberRecord) {
		m.State = MemberStateWaiting
		m.WaitingExplicit = true
		m.ModelEnum = "explorer-only"
		m.ModelLabel = "Explorer Only"
		m.ModelRequested = "explorer-only"
		m.ModelFamily = "google"
		m.ProviderFamily = "google"
	})
	ls.mu.Unlock()
	if _, _, err := h.mgr.CoordinatorWaitStatus(f.id, f.coordConv, WakeModeEvents); err == nil {
		t.Fatal("expected CoordinatorWaitStatus to fail closed for ineligible coordinator")
	}
	wantTrue(t, readAggMember(ls, RoleCoordinator).WaitingExplicit, "ineligible coordinator stays parked")

	ls.mu.Lock()
	setMemberModelForW1C(ls, RoleCoordinator, "gemini-2-5-pro", "Gemini 2.5 Pro", "gemini-2-5-pro", "google", false)
	ls.mu.Unlock()
	cRes, _, err := h.mgr.CoordinatorWaitStatus(f.id, f.coordConv, WakeModeEvents)
	noErr(t, err, "eligible CoordinatorWaitStatus")
	wantTrue(t, cRes != nil && !cRes.MemberRecord.WaitingExplicit && cRes.MemberRecord.State == MemberStateWorking, "eligible coordinator resumed")

	// 8. Multi-swarm MarkWaitMulti: Phase 1 denial on B leaves A's cursors untouched even when A has an unread mention.
	f2 := h.initSwarm("conv-w1c-coord-2", "W1C Guarded Multi", "Second swarm for multi-wait guard", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	ls.mu.Lock()
	setMemberModelForW1C(ls, w.Name, "gemini-2-5-pro", "Gemini 2.5 Pro", "gemini-2-5-pro", "google", false)
	editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
		m.State = MemberStateWorking
		m.WaitingExplicit = false
		m.LastReadSeq = 0
		m.LastSeenPromptSeq = 0
	})
	ls.mu.Unlock()
	ls2 := f2.live()
	ls2.mu.Lock()
	members2 := ls2.aggregate.Members()
	members2["w-multi"] = &MemberRecord{
		Name:           "w-multi",
		Role:           RoleWorker,
		ConversationID: w.ConversationID,
		PublicID:       w.PublicID,
		State:          MemberStateWorking,
		ModelEnum:      "explorer-only",
		ModelLabel:     "Explorer Only",
		ModelRequested: "explorer-only",
		ModelFamily:    "google",
		ProviderFamily: "google",
	}
	ls2.aggregate.RestoreMembers(members2)
	ls2.mu.Unlock()
	h.mgr.addConvMembership(w.ConversationID, ConvMembership{SwarmID: f2.id, MemberName: "w-multi", Role: RoleWorker, Depth: 1})

	// A (f) has an unread mention from step 5 above; Phase 1 denial on B (f2) must NOT advance A's cursors or discard it.
	aBeforeP1 := readAggMember(ls, w.Name)
	ls.mu.Lock()
	ls.dirty.Store(false)
	ls.mu.Unlock()
	if _, err := h.mgr.MarkWaitMulti(w.ConversationID, "all", WakeModeMentions); err == nil {
		t.Fatal("expected MarkWaitMulti to fail closed when secondary membership is ineligible")
	}
	aAfterP1 := readAggMember(ls, w.Name)
	wantEq(t, aAfterP1.LastReadSeq, aBeforeP1.LastReadSeq, "primary LastReadSeq must stay unchanged when B fails Phase 1 guard")
	wantEq(t, aAfterP1.LastSeenPromptSeq, aBeforeP1.LastSeenPromptSeq, "primary LastSeenPromptSeq must stay unchanged when B fails Phase 1 guard")
	wantTrue(t, aAfterP1.LastActiveAt.Equal(aBeforeP1.LastActiveAt), "primary LastActiveAt must stay unchanged when B fails Phase 1 guard")
	wantTrue(t, !aAfterP1.WaitingExplicit && aAfterP1.State == MemberStateWorking, "primary must remain working on Phase 1 B denial")
	wantTrue(t, !ls.dirty.Load(), "primary swarm must not be dirtied when B fails Phase 1 guard")
	wMultiAfter := readAggMember(ls2, "w-multi")
	wantTrue(t, !wMultiAfter.WaitingExplicit, "secondary ineligible member must not park")
	wantEq(t, wMultiAfter.LastReadSeq, uint64(0), "secondary ineligible member cursor unchanged")
}

func TestEligibilityW1C_MarkWaitMultiPhase2DriftPreservesPendingWake(t *testing.T) {
	t0 := time.Date(2026, 12, 30, 12, 5, 0, 0, time.UTC)
	h := newFastHarness(t, withClock(t0), withStoppedPromptSupervisor(), withTiming(0, 10*time.Millisecond))
	h.mgr.SetWakeRetryBackoffsForTests([]time.Duration{5 * time.Second})
	models := w1cGoogleOpenAICatalog()
	h.ls.setModels(models)
	h.mgr.bucketCtrl.UpdateFromModels(models)

	fA := h.initSwarm("conv-w1c-mw-a", "W1C Multi A", "Primary swarm for Phase 2 drift", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	fB := h.initSwarm("conv-w1c-mw-b", "W1C Multi B", "Secondary swarm for Phase 2 drift", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	if fA.id > fB.id {
		fA, fB = fB, fA
	}
	wA := fA.spawn("w-a", RoleWorker, "gemini-2-5-pro")
	waitWakerIdle(t, h.mgr, fA.id, wA.Name, 2*time.Second)
	lsA := fA.live()
	lsB := fB.live()

	// Seed a non-mention board entry and an outstanding deferred commitment wake on A.
	h.ls.setStatus(wA.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	sentBefore := len(h.ls.sentFor(wA.ConversationID))
	note := fA.post(RoleCoordinator, "non-mention update for pending wake")
	h.mgr.waker.ScheduleEvent(wakeRequest{
		swarmID:     fA.id,
		memberName:  wA.Name,
		convID:      wA.ConversationID,
		modelEnum:   "gemini-2-5-pro",
		seq:         note.Seq,
		reason:      "pending wake before multi-wait drift",
		commitment:  true,
		urgent:      true,
		freshStatus: true,
	})
	waitFor(t, 2*time.Second, "PendingWakeSeq recorded on A", func() bool {
		lsA.mu.RLock()
		defer lsA.mu.RUnlock()
		return lsA.aggregate.Member(wA.Name).PendingWakeSeq == note.Seq
	})
	wantTrue(t, h.mgr.waker.Pending(fA.id, wA.Name), "precondition: deferred wake queued on A")
	h.ls.setStatus(wA.ConversationID, "CASCADE_RUN_STATUS_IDLE")

	lsA.mu.Lock()
	setMemberModelForW1C(lsA, wA.Name, "gemini-2-5-pro", "Gemini 2.5 Pro", "gemini-2-5-pro", "google", false)
	editMemberFixtureLocked(lsA, wA.Name, func(m *MemberRecord) {
		m.State = MemberStateWorking
		m.WaitingExplicit = false
		m.LastReadSeq = note.Seq - 1
		m.LastSeenPromptSeq = note.Seq - 1
		m.PendingWakeSeq = note.Seq
	})
	lsA.dirty.Store(false)
	aBefore := cloneMember(lsA.aggregate.Member(wA.Name))
	lsA.mu.Unlock()

	lsB.mu.Lock()
	membersB := lsB.aggregate.Members()
	membersB["w-b"] = &MemberRecord{
		Name:           "w-b",
		Role:           RoleWorker,
		ConversationID: wA.ConversationID,
		PublicID:       wA.PublicID,
		State:          MemberStateWorking,
		ModelEnum:      "gemini-2-5-pro",
		ModelLabel:     "Gemini 2.5 Pro",
		ModelRequested: "gemini-2-5-pro",
		ModelFamily:    "google",
		ProviderFamily: "google",
	}
	lsB.aggregate.RestoreMembers(membersB)
	lsB.dirty.Store(false)
	lsB.mu.Unlock()
	h.mgr.addConvMembership(wA.ConversationID, ConvMembership{SwarmID: fB.id, MemberName: "w-b", Role: RoleWorker, Depth: 0})

	// 1. Deterministic Phase 2 drift: B is eligible during Phase 1 staging, then flips ineligible
	//    immediately before Phase 2 commit. A must NOT be parked/dirtied and its pending wake stays intact.
	hookCalls := 0
	aParkedAtHook := false
	_, err := h.mgr.markWaitMultiWithOptions(wA.ConversationID, "all", WakeModeMentions, WaitOptions{}, func(attempt int) {
		hookCalls++
		lsA.mu.RLock()
		aParkedAtHook = lsA.aggregate.Member(wA.Name).WaitingExplicit
		lsA.mu.RUnlock()
		if attempt == 0 {
			lsB.mu.Lock()
			setMemberModelForW1C(lsB, "w-b", "explorer-only", "Explorer Only", "explorer-only", "google", false)
			lsB.mu.Unlock()
		}
	})
	wantTrue(t, err != nil, "expected error after B drifts ineligible between Phase 1 and Phase 2")
	wantEq(t, hookCalls, 1, "retry must reject in Phase 1 before reaching beforeCommit a second time")
	wantTrue(t, !aParkedAtHook, "A must not be parked before commit")

	lsA.mu.RLock()
	aAfter := cloneMember(lsA.aggregate.Member(wA.Name))
	lsA.mu.RUnlock()
	wantEq(t, aAfter.State, MemberStateWorking, "A must stay working on Phase 2 B drift")
	wantTrue(t, !aAfter.WaitingExplicit, "A must not be partially parked on Phase 2 B drift")
	wantEq(t, aAfter.LastReadSeq, aBefore.LastReadSeq, "A LastReadSeq preserved on Phase 2 B drift")
	wantEq(t, aAfter.LastSeenPromptSeq, aBefore.LastSeenPromptSeq, "A LastSeenPromptSeq preserved on Phase 2 B drift")
	wantEq(t, aAfter.PendingWakeSeq, note.Seq, "A PendingWakeSeq preserved on Phase 2 B drift")
	wantTrue(t, !lsA.dirty.Load(), "A must not be dirtied on aborted Phase 2 commit")
	wantTrue(t, h.mgr.waker.Pending(fA.id, wA.Name), "A pending wake must remain queued (not cancelled or stranded)")

	lsB.mu.RLock()
	bAfter := cloneMember(lsB.aggregate.Member("w-b"))
	lsB.mu.RUnlock()
	wantEq(t, bAfter.State, MemberStateWorking, "B must stay working on Phase 2 drift denial")
	wantTrue(t, !bAfter.WaitingExplicit, "B must not be parked on Phase 2 drift denial")

	// 2. Harmless drift retry & recovery: restore B eligible, inject a non-mention board post on B
	//    on attempt 0 -> Phase 2 detects BoardSeq drift, retries once, parks both cleanly, and flushes A's deferred wake.
	lsB.mu.Lock()
	setMemberModelForW1C(lsB, "w-b", "gemini-2-5-pro", "Gemini 2.5 Pro", "gemini-2-5-pro", "google", false)
	lsB.mu.Unlock()
	retryCalls := 0
	res, err := h.mgr.markWaitMultiWithOptions(wA.ConversationID, "all", WakeModeMentions, WaitOptions{}, func(attempt int) {
		retryCalls++
		if attempt == 0 {
			fB.post(RoleCoordinator, "harmless non-mention update on B")
		}
	})
	noErr(t, err, "MarkWaitMulti recovery after harmless drift")
	wantEq(t, retryCalls, 2, "expected 1 retry after harmless Phase 2 BoardSeq drift")
	wantTrue(t, res != nil && res.Parked, "both swarms should park cleanly after recovery: %+v", res)

	waitFor(t, 2*time.Second, "A deferred wake flushed and delivered on recovery", func() bool {
		return len(h.ls.sentFor(wA.ConversationID)) > sentBefore
	})
	lsA.mu.RLock()
	aParked := cloneMember(lsA.aggregate.Member(wA.Name))
	lsA.mu.RUnlock()
	wantEq(t, aParked.LastReadSeq, aBefore.LastReadSeq, "A LastReadSeq preserved when flushing PendingWakeSeq")
	lsB.mu.RLock()
	bParked := cloneMember(lsB.aggregate.Member("w-b"))
	lsB.mu.RUnlock()
	wantTrue(t, bParked.WaitingExplicit && bParked.State == MemberStateWaiting, "B parked on recovery")
}

func TestEligibilityW1C_RestoreMemberModelForTaskLocked(t *testing.T) {
	t0 := time.Date(2026, 12, 30, 12, 10, 0, 0, time.UTC)
	h := newFastHarness(t, withClock(t0), withStoppedPromptSupervisor(), withStoppedWaker())
	models := w1cGoogleOpenAICatalog()
	h.ls.setModels(models)
	h.mgr.bucketCtrl.UpdateFromModels(models)

	f := h.initSwarm("conv-w1c-restore", "W1C Task Restore", "Verify task-scoped model rollback", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := f.spawn("w-res", RoleWorker, "gemini-2-5-pro", parked)
	v := f.spawn("v-res", RoleVerifier, "gemini-2-5-pro", parked)
	f.task("t_plain", "Update helper utility", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/util.go"}
		r.Witnesses = []string{v.Name}
	})
	f.task("t_prot", "Audit security auth policy", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/auth/policy.go"}
		r.Witnesses = []string{v.Name}
	})

	ls := f.live()
	ls.mu.Lock()
	defer ls.mu.Unlock()

	setMemberModelForW1C(ls, w.Name, "gemini-2-5-pro", "Gemini 2.5 Pro", "gemini-2-5-pro", "google", false)
	setMemberModelForW1C(ls, v.Name, "gemini-2-5-pro", "Gemini 2.5 Pro", "gemini-2-5-pro", "google", false)
	curW := ls.aggregate.Member(w.Name)
	tPlain := ls.aggregate.Task("t_plain")
	tProt := ls.aggregate.Task("t_prot")

	// Prior OpenAI fallback model is eligible unbound and on non-protected work,
	// but ineligible for the protected security task.
	prevFallback := cloneMember(curW)
	prevFallback.ModelEnum = "gpt-6-3-astra"
	prevFallback.ModelLabel = "GPT-6.3 Astra"
	prevFallback.ModelRequested = "gpt-6-3-astra"
	prevFallback.ModelFamily = "openai"
	prevFallback.ProviderFamily = "openai"
	prevFallback.BucketID = "b-oai"
	prevFallback.FallbackFrom3P = true

	wantTrue(t, ls.eligibilityForTaskLocked(prevFallback, nil).Allowed, "precondition: fallback prior model allowed unbound")
	wantTrue(t, ls.eligibilityForTaskLocked(prevFallback, tPlain).Allowed, "precondition: fallback prior model allowed on plain task")
	wantTrue(t, !ls.eligibilityForTaskLocked(prevFallback, tProt).Allowed, "precondition: fallback prior model denied on protected task")

	ls.dirtySet.Reset()
	refused := restoreMemberModelForTaskLocked(ls, prevFallback, tProt, t0.Add(time.Second))
	if refused == nil || refused.ModelEnum != "gemini-2-5-pro" {
		t.Fatalf("restoreMemberModelForTaskLocked must refuse fallback model for protected task, got %+v", refused)
	}
	if len(ls.dirtySet.Members) != 0 {
		t.Fatalf("restoreMemberModelForTaskLocked must not mark dirtySet on refusal: %v", ls.dirtySet.Members)
	}

	// Same check on verifier role with protected task.
	curV := ls.aggregate.Member(v.Name)
	prevVFallback := cloneMember(curV)
	prevVFallback.ModelEnum = "gpt-6-3-astra"
	prevVFallback.ModelLabel = "GPT-6.3 Astra"
	prevVFallback.ModelRequested = "gpt-6-3-astra"
	prevVFallback.ModelFamily = "openai"
	prevVFallback.ProviderFamily = "openai"
	prevVFallback.BucketID = "b-oai"
	prevVFallback.FallbackFrom3P = true
	wantTrue(t, ls.reviewEligibilityLocked(prevVFallback, nil).Allowed, "precondition: verifier fallback allowed unbound")
	ls.dirtySet.Reset()
	refusedV := restoreMemberModelForTaskLocked(ls, prevVFallback, tProt, t0.Add(2*time.Second))
	if refusedV == nil || refusedV.ModelEnum != "gemini-2-5-pro" || len(ls.dirtySet.Members) != 0 {
		t.Fatalf("verifier rollback must refuse fallback model on protected task without dirtying: got=%+v dirty=%v", refusedV, ls.dirtySet.Members)
	}

	// Legacy wrapper restoreMemberModelLocked delegates with task=nil and still blocks explorer-only.
	ineligUnbound := cloneMember(curW)
	ineligUnbound.ModelEnum = "explorer-only"
	ineligUnbound.ModelLabel = "Explorer Only"
	ineligUnbound.ModelRequested = "explorer-only"
	ineligUnbound.ModelFamily = "google"
	ineligUnbound.ProviderFamily = "google"
	ls.dirtySet.Reset()
	if got := restoreMemberModelLocked(ls, ineligUnbound, t0.Add(3*time.Second)); got == nil || got.ModelEnum != "gemini-2-5-pro" || len(ls.dirtySet.Members) != 0 {
		t.Fatalf("restoreMemberModelLocked must refuse explorer-only without dirtying: got=%+v dirty=%v", got, ls.dirtySet.Members)
	}

	// Eligible non-fallback OpenAI prior model succeeds on protected task and marks member dirty.
	prevElig := cloneMember(prevFallback)
	prevElig.FallbackFrom3P = false
	ls.dirtySet.Reset()
	restored := restoreMemberModelForTaskLocked(ls, prevElig, tProt, t0.Add(4*time.Second))
	if restored == nil || restored.ModelEnum != "gpt-6-3-astra" {
		t.Fatalf("restoreMemberModelForTaskLocked failed to restore eligible prior model, got %+v", restored)
	}
	if _, marked := ls.dirtySet.Members[w.Name]; !marked {
		t.Fatalf("restoreMemberModelForTaskLocked must mark dirtySet on successful restore: %v", ls.dirtySet.Members)
	}
}

func TestEligibilityW1C_EventumProbeSkipsIneligibleLocalReviewer(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	t0 := time.Date(2026, 12, 30, 12, 20, 0, 0, time.UTC)
	h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond), withStoppedPromptSupervisor())
	models := w1cGoogleOpenAICatalog()
	h.ls.setModels(models)
	h.mgr.bucketCtrl.UpdateFromModels(models)

	hookLS := &w1cHookLS{API: h.ls}
	h.mgr.ls = hookLS

	f := h.initSwarm("conv-w1c-probe", "W1C Probe Eligibility", "Verify local silence probe skips ineligible reviewer", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = true
	})
	w := f.spawn("w-p", RoleWorker, "gemini-2-5-pro")
	v := f.spawn("v-p", RoleVerifier, "gpt-6-3-astra", parked)
	f.task("t_probe", "Review package update", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/p.go"}
		r.Witnesses = []string{v.Name}
	})
	f.claim("t_probe", w.Name)
	f.report(w.Name, "t_probe", "deliverable")
	h.ls.waitSentContains(t, v.ConversationID, "t_probe", 2*time.Second)

	gen := f.state().Tasks["t_probe"].Generation
	h.ls.setStatus(v.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	sentBefore := len(h.ls.sentFor(v.ConversationID))

	// 1. Ineligible reviewer before LS inspection -> noop_ineligible, zero wakes, zero 429 arming.
	ls := f.live()
	ls.mu.Lock()
	setMemberModelForW1C(ls, v.Name, "explorer-only", "Explorer Only", "explorer-only", "google", false)
	ls.mu.Unlock()
	h.ls.setSnapshot(v.ConversationID, &lsclient.TrajectorySnapshot{
		CascadeID:      v.ConversationID,
		Status:         "CASCADE_RUN_STATUS_IDLE",
		QuotaExhausted: true,
		QuotaResetAt:   t0.Add(20 * time.Minute),
	})
	res, err := h.mgr.ProbeSilentReviewSlot(h.ctx, f.id, "t_probe", "slot-1", v.Name, gen, 1, "probe-inelig-pre")
	noErr(t, err, "ProbeSilentReviewSlot(ineligible pre)")
	wantEq(t, res.Action, "noop_ineligible", "ineligible local reviewer must skip as noop_ineligible")
	wantEq(t, res.Reviewer, v.Name, "reviewer name preserved")
	time.Sleep(30 * time.Millisecond)
	wantEq(t, len(h.ls.sentFor(v.ConversationID)), sentBefore, "zero wakes sent to ineligible reviewer")

	// 2. Reviewer flips ineligible mid-RPC (during unlocked GetAllCascadeTrajectories) -> noop_ineligible, zero wakes.
	h.ls.setSnapshot(v.ConversationID, nil)
	ls.mu.Lock()
	setMemberModelForW1C(ls, v.Name, "gpt-6-3-astra", "GPT-6.3 Astra", "gpt-6-3-astra", "openai", false)
	ls.mu.Unlock()
	hookLS.mu.Lock()
	hookLS.onTraj = func() {
		ls.mu.Lock()
		setMemberModelForW1C(ls, v.Name, "explorer-only", "Explorer Only", "explorer-only", "google", false)
		ls.mu.Unlock()
	}
	hookLS.mu.Unlock()
	res, err = h.mgr.ProbeSilentReviewSlot(h.ctx, f.id, "t_probe", "slot-1", v.Name, gen, 1, "probe-inelig-mid")
	noErr(t, err, "ProbeSilentReviewSlot(ineligible mid-RPC)")
	wantEq(t, res.Action, "noop_ineligible", "mid-RPC ineligible local reviewer must skip as noop_ineligible")
	time.Sleep(30 * time.Millisecond)
	wantEq(t, len(h.ls.sentFor(v.ConversationID)), sentBefore, "zero wakes sent after mid-RPC ineligibility")

	// 3. Positive control: restore eligible reviewer -> rewoken.
	ls.mu.Lock()
	setMemberModelForW1C(ls, v.Name, "gpt-6-3-astra", "GPT-6.3 Astra", "gpt-6-3-astra", "openai", false)
	ls.mu.Unlock()
	res, err = h.mgr.ProbeSilentReviewSlot(h.ctx, f.id, "t_probe", "slot-1", v.Name, gen, 1, "probe-elig-ok")
	noErr(t, err, "ProbeSilentReviewSlot(eligible)")
	wantEq(t, res.Action, "rewoken", "eligible idle reviewer should be rewoken")
	h.ls.waitSentContains(t, v.ConversationID, "EVENTUM PROBE probe-elig-ok", 2*time.Second)
	wantEq(t, len(h.ls.sentFor(v.ConversationID)), sentBefore+1, "exactly 1 wake sent to eligible reviewer")
}

func TestEligibilityW1C_PromptSupervisorBlocksIneligiblePlanModel(t *testing.T) {
	t0 := time.Date(2026, 12, 30, 12, 30, 0, 0, time.UTC)
	h := newFastHarness(t, withClock(t0), withStoppedPromptSupervisor(), withStoppedWaker())
	models := w1cGoogleOpenAICatalog()
	h.ls.setModels(models)
	h.mgr.bucketCtrl.UpdateFromModels(models)

	f := h.initSwarm("conv-w1c-sup", "W1C Prompt Supervisor", "Verify supervisor blocks ineligible planModel", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := f.spawn("w-sup", RoleWorker, "gemini-2-5-pro")
	v := f.spawn("v-sup", RoleVerifier, "gpt-6-3-astra", parked)
	f.task("t_write", "Implement package feature", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/feature.go"}
		r.Witnesses = []string{v.Name}
	})
	f.claim("t_write", w.Name)

	ls := f.live()
	ls.mu.Lock()
	setMemberModelForW1C(ls, w.Name, "gemini-2-5-pro", "Gemini 2.5 Pro", "gemini-2-5-pro", "google", false)
	ls.mu.Unlock()

	hookLS := &w1cHookLS{
		API: h.ls,
		models: []lsclient.ModelInfo{
			{ModelEnum: "explorer-only", Label: "Explorer Only", BucketID: "b-exp", QuotaKnown: true, QuotaPct: 100},
		},
		resolveResult: &lsclient.ResolvedModel{Enum: "explorer-only", Label: "Explorer Only"},
	}
	sup := newSwarmPromptSupervisor(h.mgr, hookLS, nil, time.Second)
	supConv := "conv-sup-w1c"
	sup.coordMu.Lock()
	sup.coordConvs[f.id] = supConv
	sup.coordModel = "explorer-only"
	sup.coordModelLabel = "Explorer Only"
	sup.coordMu.Unlock()

	target := supervisedMember{
		swarmID:        f.id,
		swarmGoal:      "Implement package feature",
		memberName:     w.Name,
		convID:         w.ConversationID,
		activeTaskName: "t_write",
	}.runtimeValue()
	ws := lsclient.WaitingStep{
		ConversationID: w.ConversationID,
		TrajectoryID:   "traj-sup-1",
		StepIndex:      1,
		Kind:           "ask_question",
		Questions: []lsclient.AskQuestionEntry{{
			Question: "Select option?",
			Options:  []lsclient.AskQuestionOption{{ID: "opt1", Text: "First"}, {ID: "opt2", Text: "Second"}},
		}},
	}

	// 1. Ineligible explorer-only (and review-specialist on write task) return explicit error and never call SendUserCascadeMessage.
	if err := sup.checkPlanModelEligibility(target, "explorer-only", "Explorer Only"); err == nil || !strings.Contains(err.Error(), "ineligible") {
		t.Fatalf("expected explicit ineligible error for explorer-only, got %v", err)
	}
	if err := sup.checkPlanModelEligibility(target, "review-specialist", "Review Specialist"); err == nil || !strings.Contains(err.Error(), "ineligible") {
		t.Fatalf("expected explicit ineligible error for review-specialist on write task, got %v", err)
	}
	if err := sup.checkPlanModelEligibility(target, "", ""); err == nil {
		t.Fatal("expected error for empty planModel")
	}

	answers, source := sup.answerWorkerQuestions(h.ctx, target, ws)
	wantEq(t, source, "deterministic_fallback", "ineligible supervisor planModel falls back without sending")
	wantEq(t, hookLS.sentCount(), 0, "SendUserCascadeMessage must not be called for ineligible planModel")
	wantTrue(t, len(answers) == 1 && len(answers[0].SelectedOptionIDs) == 1 && answers[0].SelectedOptionIDs[0] == "opt1", "fallback answer=%+v", answers)

	// 2. Also block review-specialist when returned by ResolveModel on write task.
	hookLS.mu.Lock()
	hookLS.resolveResult = &lsclient.ResolvedModel{Enum: "review-specialist", Label: "Review Specialist"}
	hookLS.models = []lsclient.ModelInfo{
		{ModelEnum: "review-specialist", Label: "Review Specialist", BucketID: "b-rev", QuotaKnown: true, QuotaPct: 100},
	}
	hookLS.mu.Unlock()
	sup.coordMu.Lock()
	sup.coordModel = "review-specialist"
	sup.coordModelLabel = "Review Specialist"
	sup.coordMu.Unlock()
	_, source = sup.answerWorkerQuestions(h.ctx, target, ws)
	wantEq(t, source, "deterministic_fallback", "review-specialist on write task must not send")
	wantEq(t, hookLS.sentCount(), 0, "SendUserCascadeMessage must stay 0 for review-specialist on write task")

	// 3. Positive control: eligible Google planModel calls SendUserCascadeMessage and returns supervisor_primary.
	hookLS.mu.Lock()
	hookLS.models = []lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next", BucketID: "b-goog-flash", QuotaKnown: true, QuotaPct: 100},
	}
	hookLS.resolveResult = &lsclient.ResolvedModel{Enum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next"}
	hookLS.mu.Unlock()
	sup.coordMu.Lock()
	sup.coordModel = "MODEL_GEMINI_FLASH_NEXT"
	sup.coordModelLabel = "Gemini Flash Next"
	sup.coordMu.Unlock()
	h.ls.enqueueReplies(supConv, `{"answers":[{"question_index":0,"selected_option_ids":["opt2"],"write_in_response":"Use second"}]}`)

	answers, source = sup.answerWorkerQuestions(h.ctx, target, ws)
	wantEq(t, source, "supervisor_primary", "eligible planModel should succeed")
	wantEq(t, hookLS.sentCount(), 1, "expected 1 SendUserCascadeMessage call for eligible planModel")
	wantEq(t, hookLS.sentCopy()[0].PlanModel, "MODEL_GEMINI_FLASH_NEXT", "sent PlanModel")
	wantTrue(t, len(answers) == 1 && len(answers[0].SelectedOptionIDs) == 1 && answers[0].SelectedOptionIDs[0] == "opt2", "answers=%+v", answers)

	// 4. Killed target member is rejected even for an otherwise eligible planModel.
	ls.mu.Lock()
	editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) { m.State = MemberStateKilled })
	ls.mu.Unlock()
	if err := sup.checkPlanModelEligibility(target, "MODEL_GEMINI_FLASH_NEXT", "Gemini Flash Next"); err == nil || !strings.Contains(err.Error(), "killed") {
		t.Fatalf("expected killed-member error, got %v", err)
	}

	// 5. Missing/unknown or empty target member fails closed (never substitutes RoleCoordinator) with zero sends.
	ls.mu.RLock()
	coordMem := ls.aggregate.Member(RoleCoordinator)
	ls.mu.RUnlock()
	wantTrue(t, coordMem != nil && coordMem.State != MemberStateKilled, "precondition: coordinator is enrolled and active")
	missingTarget := supervisedMember{
		swarmID:    f.id,
		swarmGoal:  "Implement package feature",
		memberName: "w-missing",
		convID:     "conv-w-missing",
	}.runtimeValue()
	if err := sup.checkPlanModelEligibility(missingTarget, "MODEL_GEMINI_FLASH_NEXT", "Gemini Flash Next"); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("expected not-found error for missing target member, got %v", err)
	}
	emptyTarget := supervisedMember{
		swarmID:   f.id,
		swarmGoal: "Implement package feature",
	}.runtimeValue()
	if err := sup.checkPlanModelEligibility(emptyTarget, "MODEL_GEMINI_FLASH_NEXT", "Gemini Flash Next"); err == nil || !strings.Contains(err.Error(), "missing target") {
		t.Fatalf("expected missing-target error for empty target name, got %v", err)
	}
	sentBeforeMissing := hookLS.sentCount()
	_, source = sup.answerWorkerQuestions(h.ctx, missingTarget, ws)
	wantEq(t, source, "deterministic_fallback", "missing target must fall back without sending")
	wantEq(t, hookLS.sentCount(), sentBeforeMissing, "SendUserCascadeMessage must not be called for missing target")
}

func TestEligibilityW1C_ModelGuidesFailClosedAndExecContract(t *testing.T) {
	// Unbound worker (task == nil) keeps readOnly=false fail-closed semantics.
	revSpecWorker := &MemberRecord{
		Name:           "w-rs",
		Role:           RoleWorker,
		ModelEnum:      "review-specialist",
		ModelLabel:     "Review Specialist",
		ModelRequested: "review-specialist",
	}
	if dec := eligibilityForTask(revSpecWorker, nil); dec.Allowed {
		t.Fatalf("eligibilityForTask(review-specialist worker, nil) must fail closed, got %+v", dec)
	}

	// Read-only unbound helper allows an eligible coordinator inside a read-only
	// lineage scope without loosening explorer-only or review-specialist denies.
	inheritedRO := eligibilityOptions{
		ParentScope: modelguide.ProtectedScope{
			Domains:    []string{modelguide.DomainCode},
			Classified: true,
			ReadOnly:   true,
			Risk:       modelguide.RiskLow,
		},
	}
	coordOK := &MemberRecord{
		Name:           RoleCoordinator,
		Role:           RoleCoordinator,
		ModelEnum:      "gemini-2-5-pro",
		ModelLabel:     "Gemini 2.5 Pro",
		ModelRequested: "gemini-2-5-pro",
	}
	if dec := eligibilityForUnboundMember(coordOK, false, inheritedRO); dec.Allowed || dec.Code != modelguide.OutcomeDenyExistingPolicy {
		t.Fatalf("eligibilityForUnboundMember(readOnly=false) under read-only parent must deny existing_policy, got %+v", dec)
	}
	if dec := eligibilityForUnboundMember(coordOK, true, inheritedRO); !dec.Allowed {
		t.Fatalf("eligibilityForUnboundMember(readOnly=true) for eligible coordinator must allow, got %+v", dec)
	}
	explorerWorker := &MemberRecord{
		Name:           "w-exp",
		Role:           RoleWorker,
		ModelEnum:      "explorer-only",
		ModelLabel:     "Explorer Only",
		ModelRequested: "explorer-only",
	}
	if dec := eligibilityForUnboundMember(explorerWorker, true, inheritedRO); dec.Allowed {
		t.Fatalf("eligibilityForUnboundMember(readOnly=true) must still deny explorer-only worker, got %+v", dec)
	}
	if dec := eligibilityForUnboundMember(revSpecWorker, true, inheritedRO); dec.Allowed {
		t.Fatalf("eligibilityForUnboundMember(readOnly=true) must still deny review-specialist worker, got %+v", dec)
	}

	// TransportExec reviewer omits LLM model names (matching default guide) while
	// still enforcing protected-scope, concrete-identity, and worker-tag checks.
	plainTask := &TaskRecord{Name: "t_doc", Purpose: "Update docs", OwnedPaths: []string{"docs/guide.md"}}
	protTask := &TaskRecord{Name: "t_sec", Purpose: "Audit security auth policy", OwnedPaths: []string{"internal/auth/policy.go"}}
	execOK := &MemberRecord{
		Name:       "v-exec-ok",
		Role:       RoleVerifier,
		Transport:  TransportExec,
		ModelEnum:  "gpt-6-3-astra",
		ModelLabel: "GPT-6.3 Astra",
	}
	if dec := reviewEligibility(execOK, plainTask); !dec.Allowed || dec.Advice.Model != "default" {
		t.Fatalf("plain TransportExec reviewer should allow with default guide, got %+v", dec)
	}
	if dec := reviewEligibility(execOK, plainTask, eligibilityOptions{RequireConcreteName: true}); dec.Allowed {
		t.Fatalf("TransportExec reviewer must fail closed when RequireConcreteName is set, got %+v", dec)
	}
	execFallback := &MemberRecord{
		Name:           "v-exec-fb",
		Role:           RoleVerifier,
		Transport:      TransportExec,
		FallbackFrom3P: true,
	}
	if dec := reviewEligibility(execFallback, protTask); dec.Allowed {
		t.Fatalf("TransportExec reviewer with FallbackFrom3P on protected task must fail closed, got %+v", dec)
	}
	execTaggedWorker := &MemberRecord{
		Name:           "w-exec-tag",
		Role:           RoleWorker,
		Transport:      TransportExec,
		CapabilityTags: []string{"explorer-only"},
	}
	if dec := eligibilityForTask(execTaggedWorker, plainTask); dec.Allowed {
		t.Fatalf("TransportExec worker with explorer-only tag must fail closed, got %+v", dec)
	}
}
