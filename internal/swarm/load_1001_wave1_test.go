package swarm

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/collaboration/boardpolicy"
	"github.com/WillBeebe/nectere/internal/swarm/model"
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
