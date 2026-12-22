package swarm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration/boardpolicy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

type blockingRegisterFed struct {
	testFakeFed
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *blockingRegisterFed) RegisterRemoteMember(ctx context.Context, swarmID string, mem *MemberRecord) (string, error) {
	cid, err := f.testFakeFed.RegisterRemoteMember(ctx, swarmID, mem)
	f.once.Do(func() { close(f.entered) })
	<-f.release
	return cid, err
}

func TestSpawnMember_RollsBackRemoteRegistrationWhenSwarmFinished(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(newFakeSwarmLS(), dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	fed := &blockingRegisterFed{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	mgr.SetFederationDispatcher(fed)

	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "rollback", GoalPurpose: "test rollback", CoordinatorConvID: "coord-rb",
	})
	if err != nil {
		t.Fatal(err)
	}

	spawnErrCh := make(chan error, 1)
	go func() {
		_, sErr := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: "coord-rb",
			Name: "w-1", Role: RoleWorker, Brief: "work",
			Transport: TransportComlink, ComlinkPeer: "peer-1",
		})
		spawnErrCh <- sErr
	}()

	select {
	case <-fed.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("RegisterRemoteMember was not called")
	}

	if _, err := mgr.FinishSwarmWithOptions(ctx, snap.SwarmID, "coord-rb", SwarmStatusCancelled, true); err != nil {
		t.Fatalf("FinishSwarmWithOptions: %v", err)
	}
	close(fed.release)

	select {
	case sErr := <-spawnErrCh:
		if sErr == nil {
			t.Fatal("expected SpawnMember to fail on cancelled swarm")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SpawnMember did not return")
	}
	if !slices.Contains(fed.closedNames(), "w-1") {
		t.Fatalf("expected CloseRemoteMember rollback for w-1, closed=%v", fed.closedNames())
	}
}

func TestExplicitConcreteVerifierSkipsStep7Reranking(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 15, 15, 0, 0, 0, time.UTC)
	models := makeFullCascadeTestCatalog(now)

	// Explicit concrete verifier model should not be downgraded by Step-7 scoring while healthy.
	dec, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested:             "pro-next",
		Role:                  RoleVerifier,
		QuotaClass:            QuotaClassVerifier,
		AllowSpillover:        true,
		ExplicitConcreteModel: true,
		Now:                   now,
	})
	if err != nil {
		t.Fatalf("ResolveModelWithCascadeFromModels: %v", err)
	}
	if dec.Operator == "score" {
		t.Fatalf("explicit concrete verifier should skip Step-7 score operator, got %+v", dec)
	}
}

func TestAdvanceRelevantBoardSeq_MatchesEntryRelevant(t *testing.T) {
	makeSnap := func() *model.SwarmSnapshot {
		return &model.SwarmSnapshot{
			Members: map[string]*model.MemberRecord{
				"coordinator": {Name: "coordinator", Role: model.RoleCoordinator},
				"w-1":         {Name: "w-1", Role: model.RoleWorker, Subscriptions: []string{"task:t1"}},
				"w-2":         {Name: "w-2", Role: model.RoleWorker},
				"w-3":         {Name: "w-3", Role: model.RoleWorker, State: model.MemberStateKilled},
				"v-1":         {Name: "v-1", Role: model.RoleVerifier, Subscriptions: []string{"witness:t1"}},
				"v-2":         {Name: "v-2", Role: model.RoleVerifier},
			},
			Tasks: map[string]*model.TaskRecord{
				"t1": {Name: "t1", Status: model.TaskStatusActive, Assignee: "w-1", RequiredWitnesses: []string{"v-1"}},
				"t2": {Name: "t2", Status: model.TaskStatusActive, Assignee: "w-2", ContextRefs: []model.ContextRef{{TaskName: "t1"}}},
				"t3": {Name: "t3", Status: model.TaskStatusAccepted, Assignee: "v-2", ContextRefs: []model.ContextRef{{TaskName: "t1"}}},
			},
		}
	}
	entries := []model.BoardEntry{
		{Seq: 5, Author: "coordinator", Action: "task_claimed", TaskName: "t1", Mentions: []string{"w-1"}, Channel: "task:t1"},
		{Seq: 6, Author: "w-1", Action: "note", Mentions: []string{"all"}},
		{Seq: 7, Author: "coordinator", Action: "silent_ping", Channel: "witness:t1", Meta: map[string]string{"silent": "true"}},
		{Seq: 8, Author: "coordinator", Action: "accord_vote", AccordGateID: "g1"},
	}
	voters := []string{"v-2"}
	for _, e := range entries {
		st := makeSnap()
		var want []string
		for name, mem := range st.Members {
			if mem.State != model.MemberStateKilled && boardpolicy.EntryRelevant(st, mem, e, voters) && e.Seq > mem.RelevantBoardSeq {
				want = append(want, name)
			}
		}
		got := boardpolicy.AdvanceRelevantBoardSeq(st, e, voters)
		slices.Sort(want)
		slices.Sort(got)
		if !slices.Equal(want, got) {
			t.Fatalf("seq=%d AdvanceRelevantBoardSeq = %v, want %v", e.Seq, got, want)
		}
	}
}

func TestEscalateMember_RespectsStrictModelPin(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t)
	h.ls.setModels(makeCatalogWith(time.Now(), map[string]float64{
		synthBucketFlashNext: 80,
		synthBucketAlpha:     80,
		synthBucketBetaWTU:   80,
		synthBucketProNext:   80,
	}))
	f := h.initSwarm("conv-strict-esc", "Strict Pin Escalation", "Strict pin blocks auto-escalation", func(r *InitSwarmRequest) {
		r.AutoEscalate = boolPtr(true)
	})
	wStrict := spawnParked(f, "w-strict", RoleWorker, "flash-lite", func(r *SpawnMemberRequest) {
		r.StrictModelPin = true
	})
	wSoft := spawnParked(f, "w-soft", RoleWorker, "flash-lite")

	live := f.live()
	live.mu.Lock()
	if lbl, ok := f.mgr.escalateMemberLocked(live, wStrict.Name, "blocking dissent", nil); ok {
		live.mu.Unlock()
		t.Fatalf("strictly pinned worker escalated unexpectedly to %q", lbl)
	}
	if _, ok := f.mgr.escalateMemberLocked(live, wSoft.Name, "blocking dissent", nil); !ok {
		live.mu.Unlock()
		t.Fatal("soft-pinned worker failed to escalate")
	}
	live.mu.Unlock()
}

func TestIndexLockFailedSafely_UsesInfraRetryBudget(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("conv-infra-lock", "Index Lock Infra Retry", "index.lock failed_safely auto-retries under infra budget without escalating", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoEscalate = boolPtr(true)
		r.AutoDispatch = boolPtr(false)
	})
	w := spawnParked(f, "w1", RoleWorker, "flash-lite")
	v := spawnParked(f, "v1", RoleVerifier, "pro-next")
	f.task("t_lock", "Commit", func(r *CreateTaskRequest) { r.Witnesses = []string{v.Name} })
	f.claim("t_lock", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{v.Name} })
	f.report(w.Name, "t_lock", "failed due to index.lock", func(r *ReportWorkRequest) {
		r.Outcome = nex.WorkFailedSafely
		r.Summary = "git add failed due to existing index.lock in worktree upper24"
	})
	entries, _, err := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "t_lock", "", 20)
	noErr(t, err, "ReadBoard t_lock")
	var rep *BoardEntry
	for i := range entries {
		if entries[i].Action == "work_reported" {
			rep = &entries[i]
		}
	}
	if rep == nil || !slices.Contains(rep.Mentions, v.Name) {
		t.Fatalf("AutoSettle with remaining infra_retry_budget must still mention required witness @%s: %+v", v.Name, rep)
	}
	if slices.Contains(rep.Mentions, RoleCoordinator) {
		t.Fatalf("AutoSettle with remaining infra_retry_budget should not wake @coordinator: %+v", rep.Mentions)
	}
	f.review(v.Name, "t_lock", true, "blocking dissent: payload not committed due to worker failed_safely")
	st := f.state()
	rec := st.Tasks["t_lock"]
	if rec.InfraRetryCount != 1 || rec.CodeReworkCount != 0 || rec.Generation != 2 || rec.Status != TaskStatusActive {
		t.Fatalf("unexpected task after infra retry: infra=%d rework=%d gen=%d status=%s", rec.InfraRetryCount, rec.CodeReworkCount, rec.Generation, rec.Status)
	}
	if st.Members[w.Name].EscalationRung != 0 {
		t.Fatalf("index.lock infra retry must not escalate worker: %+v", st.Members[w.Name])
	}
}

func TestVerifySwarmProofs_InFlightGen2UsesResultProtocolID(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("conv-verify-g2", "Verify Gen2", "VerifySwarmProofs uses t.Result.Lease.ProtocolID during in-flight gen+1", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
	})
	w := spawnParked(f, "w1", RoleWorker, "flash-lite")
	v := spawnParked(f, "v1", RoleVerifier, "pro-next")
	f.task("t_g2", "Work", func(r *CreateTaskRequest) { r.Witnesses = []string{v.Name} })
	f.claim("t_g2", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{v.Name} })
	f.report(w.Name, "t_g2", "attempt 1")
	f.review(v.Name, "t_g2", true, "needs rework")

	rec := f.state().Tasks["t_g2"]
	if rec.Generation != 2 || rec.Status != TaskStatusActive {
		t.Fatalf("expected active gen=2 task, got gen=%d status=%s", rec.Generation, rec.Status)
	}
	report, err := f.mgr.VerifySwarmProofs(f.id, false)
	noErr(t, err, "VerifySwarmProofs")
	if !report.AllVerified {
		t.Fatalf("expected AllVerified=true with in-flight gen=2, got items=%+v", report.Items)
	}
}

func TestCheckStopGuard_TruncatesActiveWorkerList(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("conv-sg-trunc", "StopGuard Trunc", "Truncate active worker list", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	for i := 1; i <= 15; i++ {
		f.spawn(fmt.Sprintf("w-%02d", i), RoleWorker, "flash-lite")
	}
	live := f.live()
	live.mu.Lock()
	for i := 1; i <= 15; i++ {
		if mem := live.aggregate.Member(fmt.Sprintf("w-%02d", i)); mem != nil {
			mem.State = MemberStateWorking
		}
	}
	if coord := live.aggregate.Member(RoleCoordinator); coord != nil {
		coord.LastReadSeq = 0
		coord.WaitingExplicit = false
	}
	live.mu.Unlock()

	blocked, reason := f.mgr.CheckStopGuard(f.coordConv)
	if !blocked {
		t.Fatal("expected CheckStopGuard to block with unread entries and 15 active workers")
	}
	if !strings.Contains(reason, "(+5 more)") {
		t.Fatalf("expected truncated worker list with (+5 more), got %q", reason)
	}
}

func TestInterleaveByComlinkPeer_RoundRobinsExplicitPeers(t *testing.T) {
	members := []SpawnMemberRequest{
		{Name: "a1", ComlinkPeer: "peer-a"},
		{Name: "a2", ComlinkPeer: "peer-a"},
		{Name: "a3", ComlinkPeer: "peer-a"},
		{Name: "b1", ComlinkPeer: "peer-b"},
		{Name: "b2", ComlinkPeer: "peer-b"},
		{Name: "c1", ComlinkPeer: "peer-c"},
	}
	got := interleaveByComlinkPeer([]int{0, 1, 2, 3, 4, 5}, members)
	want := []int{0, 3, 5, 1, 4, 2}
	if !slices.Equal(got, want) {
		t.Fatalf("interleaveByComlinkPeer = %v, want %v", got, want)
	}
	// Single-peer and auto batches stay untouched.
	same := []int{0, 1, 2}
	if g := interleaveByComlinkPeer(same, members); !slices.Equal(g, same) {
		t.Fatalf("single peer altered: %v", g)
	}
}

func TestWorkspaceBridge_FilteredSwarmsSkipColdAndUnrelated(t *testing.T) {
	h := newFastHarness(t)
	now := time.Now().UTC()
	fOld := h.initSwarm("conv-old", "Old", "Old terminal", func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{"file:///tmp/ws-a"}
	})
	fRecentNoOwned := h.initSwarm("conv-recent", "RecentNoOwned", "No owned paths", func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{"file:///tmp/ws-a"}
	})
	fActive := h.initSwarm("conv-act", "Active", "Active swarm", func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{"file:///tmp/ws-a"}
	})
	fOther := h.initSwarm("conv-other", "Other", "Other tree", func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{"file:///tmp/ws-b"}
	})
	_, _ = fOld.mgr.FinishSwarmWithOptions(context.Background(), fOld.id, fOld.coordConv, SwarmStatusCompleted, false)
	_, _ = fRecentNoOwned.mgr.FinishSwarmWithOptions(context.Background(), fRecentNoOwned.id, fRecentNoOwned.coordConv, SwarmStatusCompleted, false)

	// Mark fOld lightView stale (>2h) and evict both terminal projections.
	oldLS, _ := h.mgr.getLiveRaw(fOld.id)
	oldLS.mu.Lock()
	oldLV := *oldLS.lightView.Load()
	oldLV.Summary.UpdatedAt = now.Add(-3 * time.Hour)
	oldLS.lightView.Store(&oldLV)
	oldLS.evictHistoricalProjectionLocked()
	oldLS.mu.Unlock()

	recLS, _ := h.mgr.getLiveRaw(fRecentNoOwned.id)
	recLS.mu.Lock()
	recLS.evictHistoricalProjectionLocked()
	recLS.mu.Unlock()

	br := workspaceBridge{manager: h.mgr}
	// ActiveTreeSwarms for fActive skips fOther and does not hydrate fOld/fRecentNoOwned.
	tree := br.ActiveTreeSwarms(map[string]bool{fActive.id: true}, map[string]bool{fActive.id: true})
	if len(tree) != 1 || tree[0].ID != fActive.id {
		t.Fatalf("ActiveTreeSwarms = %d, want only %s", len(tree), fActive.id)
	}
	// SwarmsForSettledTouches for ws-a skips fOld (stale), fOther (ws-b), and fRecentNoOwned (HasOwnedPaths=false).
	touches := br.SwarmsForSettledTouches(now.Add(-2*time.Hour), "/tmp/ws-a")
	if len(touches) != 0 {
		t.Fatalf("SwarmsForSettledTouches = %d (want 0, no owned paths), ids=%v", len(touches), touches[0].ID)
	}
	if oldLS.aggregate.Hydrated() || recLS.aggregate.Hydrated() {
		t.Fatalf("expected cold terminal swarms to stay unhydrated: old=%v recent=%v", oldLS.aggregate.Hydrated(), recLS.aggregate.Hydrated())
	}
	_ = fOther
}
