package lifecycle

import (
	"reflect"
	"testing"
	"time"

	lsmodel "github.com/WillBeebe/nectere/v2/internal/lsclient/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestMemberCommandsFenceIdentityAndOwnQuestionValues(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	identity := MemberIdentity{Name: "worker", ConversationID: "current", PublicID: "public"}
	st := &model.SwarmSnapshot{Status: model.SwarmStatusActive, Members: map[string]*model.MemberRecord{"worker": {Name: "worker", ConversationID: "current", PublicID: "public", State: model.MemberStateWaiting, WaitingExplicit: true, StartParked: true, PendingWakeSeq: 8, LastReadSeq: 3, CreatedAt: now.Add(-time.Hour)}}}
	stale := identity
	stale.ConversationID = "old"
	var aggregate Aggregate
	aggregate.RestoreMetadata(st)
	aggregate.RestoreMembers(st.Members)
	before := aggregate.Members()
	if aggregate.ApplyWakeDelivered(WakeDeliveredCommand{Member: stale, Seq: 8, Now: now}) || aggregate.ApplyWakeDeferred(WakeDeferredCommand{Member: stale, Seq: 9}) {
		t.Fatal("old conversation accepted")
	}
	if _, ok := aggregate.ApplyWorkerResolution(WorkerResolutionCommand{Member: stale, Permission: true, Now: now}); ok {
		t.Fatal("old permission completion accepted")
	}
	if !reflect.DeepEqual(before, aggregate.Members()) {
		t.Fatal("stale command mutated snapshot")
	}
	if !aggregate.ApplyWakeDelivered(WakeDeliveredCommand{Member: identity, Seq: 8, Now: now, Reason: "delivery"}) {
		t.Fatal("current delivery rejected")
	}
	mem := aggregate.Member("worker")
	if mem.State != model.MemberStateWorking || mem.WaitingExplicit || mem.PendingWakeSeq != 0 || !mem.KickoffDelivered || mem.LastWokenSeq != 8 {
		t.Fatalf("delivery transition=%+v", mem)
	}
	event := model.AttentionEvent{Questions: []lsmodel.AskQuestionEntry{{Question: "select", Options: []lsmodel.AskQuestionOption{{ID: "a", Text: "A"}}, SelectedOptionIDs: []string{"a"}}}}
	result, ok := aggregate.ApplyWorkerResolution(WorkerResolutionCommand{Member: identity, Permission: true, Question: true, Event: event, Now: now})
	mem = aggregate.Member("worker")
	if !ok || mem.PermissionsSolved != 1 || mem.QuestionsAnswered != 1 {
		t.Fatal("current resolution not applied")
	}
	event.Questions[0].Options[0].Text = "input mutation"
	result.Questions[0].SelectedOptionIDs[0] = "output mutation"
	snapshot := model.CloneSwarmSnapshot(st)
	snapshot.Attention = aggregate.Attention()
	snapshot.Attention[len(snapshot.Attention)-1].Questions[0].Options[0].Text = "snapshot mutation"
	storedLog := aggregate.Attention()
	stored := storedLog[len(storedLog)-1].Questions[0]
	if stored.Options[0].Text != "A" || stored.SelectedOptionIDs[0] != "a" {
		t.Fatal("attention command or snapshot retains mutable question aliases")
	}
}

func TestWakeCommandsPreserveTerminalSwarm(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	for _, status := range []string{model.SwarmStatusActive, model.SwarmStatusCompleted, model.SwarmStatusCancelled} {
		for _, kind := range []string{"delivered", "deferred"} {
			t.Run(status+"/"+kind, func(t *testing.T) {
				var aggregate Aggregate
				aggregate.Restore(&model.SwarmSnapshot{
					Status: status,
					Members: map[string]*model.MemberRecord{
						model.RoleCoordinator: {Name: model.RoleCoordinator, ConversationID: "coordinator", State: model.MemberStateWaiting, WaitingExplicit: true, LastReadSeq: 2, LastWokenSeq: 3, CreatedAt: now.Add(-time.Hour)},
					},
				})
				before := aggregate.Snapshot()
				identity := MemberIdentity{Name: model.RoleCoordinator, ConversationID: "coordinator"}
				var applied bool
				if kind == "delivered" {
					applied = aggregate.ApplyWakeDelivered(WakeDeliveredCommand{Member: identity, Seq: 8, Reason: "completion wake", Now: now})
				} else {
					applied = aggregate.ApplyWakeDeferred(WakeDeferredCommand{Member: identity, Seq: 8})
				}
				if applied != (status == model.SwarmStatusActive) {
					t.Fatalf("wake applied=%v for %s swarm", applied, status)
				}
				if status != model.SwarmStatusActive && !reflect.DeepEqual(before, aggregate.Snapshot()) {
					t.Fatal("late wake mutated terminal member, attention, or metadata")
				}
			})
		}
	}
}
