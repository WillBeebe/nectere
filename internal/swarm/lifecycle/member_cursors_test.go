package lifecycle

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestMemberCursorCommandsRejectReusedEnrollment(t *testing.T) {
	now := time.Now().UTC()
	member := &model.MemberRecord{Name: "worker", ConversationID: "reused", PublicID: "same-key", CreatedAt: now, State: model.MemberStateWorking, LastReadSeq: 3, LastSeenPromptSeq: 4, PendingWakeSeq: 8}
	var a Aggregate
	a.RestoreMetadata(&model.SwarmSnapshot{Status: model.SwarmStatusActive, BoardSeq: 10})
	a.RestoreMembers(map[string]*model.MemberRecord{member.Name: member})
	old := ObserveEnrollment(member)
	member.CreatedAt = now.Add(time.Second)
	a.RestoreMembers(map[string]*model.MemberRecord{member.Name: member})
	if changed, _ := a.AdvanceReadCursor(old, 9); changed || a.AdvancePromptCursor(old, 9) {
		t.Fatal("old completion acknowledged replacement cursor")
	}
	if _, err := a.ApplyMemberWait(MemberWaitCommand{Expected: old, Decision: WaitPark, Now: now}); err == nil {
		t.Fatal("old wait parked replacement")
	}
	current := ObserveEnrollment(a.Member("worker"))
	if changed, cleared := a.AdvanceReadCursor(current, 7); !changed || cleared {
		t.Fatal("partial page consumed later wake")
	}
	if changed, cleared := a.AdvanceReadCursor(current, 8); !changed || !cleared {
		t.Fatal("read did not consume matching wake")
	}
	if a.AdvancePromptCursor(current, 5) {
		t.Fatal("cursor regressed")
	}
	parked, err := a.ApplyMemberWait(MemberWaitCommand{Expected: current, Decision: WaitPark, WakeMode: "mentions", Now: now})
	if err != nil || !parked.WaitingExplicit || parked.LastReadSeq != 10 {
		t.Fatalf("park=%+v err=%v", parked, err)
	}
	parked.LastReadSeq = 99
	if a.Member("worker").LastReadSeq != 10 {
		t.Fatal("wait output aliased canonical member")
	}
}

func TestMemberTaskCountersBindAttemptAndDetachOutput(t *testing.T) {
	now := time.Now().UTC()
	member := &model.MemberRecord{Name: "worker", ConversationID: "conv", PublicID: "key", CreatedAt: now, Transport: "comlink", State: model.MemberStateWorking}
	task := &model.TaskRecord{Name: "task", Generation: 1, ProtocolHead: "report", Status: model.TaskStatusReported, Assignee: "worker", ReportHash: "report-hash", ReportOutcome: "completed"}
	var a Aggregate
	a.RestoreMetadata(&model.SwarmSnapshot{Status: model.SwarmStatusActive})
	a.RestoreMembers(map[string]*model.MemberRecord{"worker": member})
	a.RestoreTasks(map[string]*model.TaskRecord{"task": task}, []string{"task"})
	wrong := VersionOf(task)
	wrong.Generation++
	if _, _, err := a.RecordReportActivity(ObserveEnrollment(member), "task", wrong, now); err == nil {
		t.Fatal("wrong attempt changed member counters")
	}
	got, parked, err := a.RecordReportActivity(ObserveEnrollment(member), "task", VersionOf(task), now)
	if err != nil || !parked || got.TasksCompleted != 1 || got.State != model.MemberStateWaiting {
		t.Fatalf("member=%+v parked=%v err=%v", got, parked, err)
	}
	got.TasksCompleted = 99
	if a.Member("worker").TasksCompleted != 1 {
		t.Fatal("command exposed private member")
	}
	id := MemberIdentity{Name: member.Name, ConversationID: member.ConversationID, PublicID: member.PublicID, CreatedAt: member.CreatedAt}
	member.CreatedAt = now.Add(time.Second)
	if id.MatchesEnrollment(member) {
		t.Fatal("journal identity accepted replacement enrollment with reused conversation/key")
	}
}
