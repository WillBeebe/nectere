package swarm

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/telemetry"
)

type recordingSink struct {
	mu     sync.Mutex
	events []telemetry.Event
}

func (s *recordingSink) Emit(ev telemetry.Event) {
	s.mu.Lock()
	s.events = append(s.events, ev)
	s.mu.Unlock()
}

func (s *recordingSink) snapshot() []telemetry.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]telemetry.Event, len(s.events))
	copy(out, s.events)
	return out
}

func (s *recordingSink) count(action, outcome string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, ev := range s.events {
		if ev.Component == "watchdog" && ev.Action == action && (outcome == "" || ev.Outcome == outcome) {
			n++
		}
	}
	return n
}

func TestWatchdogTelemetry_WitnessAndActiveStalls(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.watchdog.Stop()
	mgr.waker.Stop()

	sink := &recordingSink{}
	telemetry.Default().SetSink(sink)
	defer telemetry.Default().SetSink(nil)

	before := telemetry.Default().Watchdog.Snapshot()

	wd := newSwarmWatchdog(mgr, ls, 50*time.Millisecond)
	defer wd.Stop()
	wd.SetWitnessStallTimeout(25 * time.Millisecond)
	wd.SetWitnessEscalateTimeout(25 * time.Millisecond)
	wd.SetActiveStallTimeout(25 * time.Millisecond)

	coordConv := "conv-wd-tel-coord"
	ls.setStatus(coordConv, "CASCADE_RUN_STATUS_IDLE")
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Watchdog Telemetry Stall Test",
		GoalPurpose:       "Verify witness and active stall counters and events",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Model: "flash-lite", Brief: "Worker 1",
	})
	if err != nil {
		t.Fatalf("SpawnMember w1: %v", err)
	}
	wDead, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "wdead", Role: RoleWorker, Brief: "Worker dead",
	})
	if err != nil {
		t.Fatalf("SpawnMember wdead: %v", err)
	}
	vIdle, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "vidle", Role: RoleVerifier, Brief: "Idle verifier",
	})
	if err != nil {
		t.Fatalf("SpawnMember vidle: %v", err)
	}
	vDead, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "vdead", Role: RoleVerifier, Brief: "Dead verifier",
	})
	if err != nil {
		t.Fatalf("SpawnMember vdead: %v", err)
	}

	// Create tasks for: (1) idle witness rewoke + escalation, (2) dead witness escalation,
	// (3) idle active worker recovery + escalation, (4) dead active worker escalation.
	for _, spec := range []struct {
		name      string
		witnesses []string
	}{
		{"t_wit_idle", []string{"vidle"}},
		{"t_wit_dead", []string{"vdead"}},
		{"t_act_idle", nil},
		{"t_act_dead", nil},
	} {
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: sid, CallerConvID: coordConv, Name: spec.name, Purpose: "Telemetry check", Witnesses: spec.witnesses,
		}); err != nil {
			t.Fatalf("CreateTask %s: %v", spec.name, err)
		}
	}

	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_wit_idle", Assignee: "w1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_wit_idle", Content: "done", Summary: "done"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_wit_dead", Assignee: "w1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_wit_dead", Content: "done2", Summary: "done2"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_act_idle", Assignee: "w1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_act_dead", Assignee: "wdead"}); err != nil {
		t.Fatal(err)
	}

	if _, err := mgr.KillMember(ctx, sid, coordConv, "vdead", true); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.KillMember(ctx, sid, coordConv, "wdead", true); err != nil {
		t.Fatal(err)
	}

	ls.setStatus(w1.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	ls.setStatus(vIdle.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	_ = wDead
	_ = vDead

	// Wait past witnessStallTimeout and activeStallTimeout (25ms), then tick #1:
	// triggers vidle rewoke (1), vdead escalation (1), w1 active recovery (1), wdead active escalation (1).
	time.Sleep(50 * time.Millisecond)
	wd.tick()
	wd.Join()

	mid := telemetry.Default().Watchdog.Snapshot()
	if mid.WitnessRewokes-before.WitnessRewokes != 1 {
		t.Fatalf("after tick 1 WitnessRewokes delta = %d, want 1", mid.WitnessRewokes-before.WitnessRewokes)
	}
	if mid.WitnessEscalations-before.WitnessEscalations != 1 {
		t.Fatalf("after tick 1 WitnessEscalations delta = %d, want 1", mid.WitnessEscalations-before.WitnessEscalations)
	}
	if mid.ActiveRecoveries-before.ActiveRecoveries != 1 {
		t.Fatalf("after tick 1 ActiveRecoveries delta = %d, want 1", mid.ActiveRecoveries-before.ActiveRecoveries)
	}
	if mid.ActiveEscalations-before.ActiveEscalations != 1 {
		t.Fatalf("after tick 1 ActiveEscalations delta = %d, want 1", mid.ActiveEscalations-before.ActiveEscalations)
	}
	if mid.TickLatency.Count-before.TickLatency.Count != 1 {
		t.Fatalf("after tick 1 TickLatency.Count delta = %d, want 1", mid.TickLatency.Count-before.TickLatency.Count)
	}

	// Wait past escalateTimeout / activeTimeout (25ms) while vidle and w1 stay IDLE, then tick #2:
	// triggers vidle escalation (+1 -> 2) and w1 active escalation (+1 -> 2).
	time.Sleep(50 * time.Millisecond)
	wd.tick()
	wd.Join()

	after := telemetry.Default().Watchdog.Snapshot()
	if after.WitnessRewokes-before.WitnessRewokes != 1 {
		t.Fatalf("after tick 2 WitnessRewokes delta = %d, want 1", after.WitnessRewokes-before.WitnessRewokes)
	}
	if after.WitnessEscalations-before.WitnessEscalations != 2 {
		t.Fatalf("after tick 2 WitnessEscalations delta = %d, want 2", after.WitnessEscalations-before.WitnessEscalations)
	}
	if after.ActiveRecoveries-before.ActiveRecoveries != 1 {
		t.Fatalf("after tick 2 ActiveRecoveries delta = %d, want 1", after.ActiveRecoveries-before.ActiveRecoveries)
	}
	if after.ActiveEscalations-before.ActiveEscalations != 2 {
		t.Fatalf("after tick 2 ActiveEscalations delta = %d, want 2", after.ActiveEscalations-before.ActiveEscalations)
	}
	if after.TickLatency.Count-before.TickLatency.Count != 2 {
		t.Fatalf("after tick 2 TickLatency.Count delta = %d, want 2", after.TickLatency.Count-before.TickLatency.Count)
	}

	if got := sink.count("witness_rewoke", "ok"); got != 1 {
		t.Fatalf("witness_rewoke ok events = %d, want 1", got)
	}
	if got := sink.count("witness_escalation", "killed"); got != 1 {
		t.Fatalf("witness_escalation killed events = %d, want 1", got)
	}
	if got := sink.count("witness_escalation", "stalled"); got != 1 {
		t.Fatalf("witness_escalation stalled events = %d, want 1", got)
	}
	if got := sink.count("active_recovery", "ok"); got != 1 {
		t.Fatalf("active_recovery ok events = %d, want 1", got)
	}
	if got := sink.count("active_escalation", "killed"); got != 1 {
		t.Fatalf("active_escalation killed events = %d, want 1", got)
	}
	if got := sink.count("active_escalation", "stalled"); got != 1 {
		t.Fatalf("active_escalation stalled events = %d, want 1", got)
	}

	assertNoWatchdogPIILeak(t, sink.snapshot(), sid, coordConv, w1.ConversationID, vIdle.ConversationID, "t_wit_idle", "t_act_idle")
}

func TestWatchdogTelemetry_ReconcilePermissionAndQuestions(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.watchdog.Stop()
	mgr.waker.Stop()

	sink := &recordingSink{}
	telemetry.Default().SetSink(sink)
	defer telemetry.Default().SetSink(nil)

	wd := newSwarmWatchdog(mgr, ls, 50*time.Millisecond)
	defer wd.Stop()
	wd.SetWitnessStallTimeout(10 * time.Second)
	wd.SetActiveStallTimeout(10 * time.Second)

	coordConv := "conv-wd-tel-perm"
	ls.setStatus(coordConv, "CASCADE_RUN_STATUS_IDLE")
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Watchdog Perm & Question Telemetry",
		GoalPurpose:       "Verify reconcile, permission, and ask_question telemetry",
		PermissionPolicy:  schema.PermissionPolicyYOLO,
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	wYolo, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "wyolo", Role: RoleWorker, PermissionPolicy: schema.PermissionPolicyYOLO, Brief: "YOLO worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	wStrict, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "wstrict", Role: RoleWorker, PermissionPolicy: schema.PermissionPolicyStrict, Brief: "Strict worker",
	})
	if err != nil {
		t.Fatal(err)
	}

	wWake, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "wwake", Role: RoleWorker, Brief: "Idle wake worker",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Seed a missed wake (PendingWakeSeq > LastReadSeq & LastWokenSeq) on wwake while IDLE with no waiting steps.
	live, err := mgr.getLiveShallow(sid)
	if err != nil {
		t.Fatal(err)
	}
	live.mu.Lock()
	mutateMemberForTest(live, "wwake", func(member *MemberRecord) { member.PendingWakeSeq = 5 })
	mutateMemberForTest(live, "wwake", func(member *MemberRecord) { member.LastReadSeq = 2 })
	mutateMemberForTest(live, "wwake", func(member *MemberRecord) { member.LastWokenSeq = 2 })
	live.mu.Unlock()

	ls.mu.Lock()
	ls.statuses[wWake.ConversationID] = "CASCADE_RUN_STATUS_IDLE"
	ls.statuses[wYolo.ConversationID] = "CASCADE_RUN_STATUS_RUNNING"
	ls.waitingSteps[wYolo.ConversationID] = []lsclient.WaitingStep{
		{
			ConversationID: wYolo.ConversationID,
			TrajectoryID:   "traj-yolo",
			StepIndex:      1,
			Kind:           "permission",
			PermissionSpec: map[string]any{"command": "go test ./internal/swarm"},
		},
		{
			ConversationID: wYolo.ConversationID,
			TrajectoryID:   "traj-yolo",
			StepIndex:      2,
			Kind:           "ask_question",
			Questions: []lsclient.AskQuestionEntry{{
				Question: "Continue?",
				Options:  []lsclient.AskQuestionOption{{ID: "opt1", Text: "Yes"}},
			}},
		},
	}
	ls.statuses[wStrict.ConversationID] = "CASCADE_RUN_STATUS_RUNNING"
	ls.waitingSteps[wStrict.ConversationID] = []lsclient.WaitingStep{
		{
			ConversationID: wStrict.ConversationID,
			TrajectoryID:   "traj-strict",
			StepIndex:      1,
			Kind:           "permission",
			PermissionSpec: map[string]any{"command": "rm -rf /tmp/foo"},
		},
		{
			ConversationID: wStrict.ConversationID,
			TrajectoryID:   "traj-strict",
			StepIndex:      2,
			Kind:           "ask_question",
			Questions: []lsclient.AskQuestionEntry{{
				Question: "Approve deploy?",
			}},
		},
	}
	ls.mu.Unlock()

	wd.tick()
	wd.Join()

	if got := sink.count("missed_wake_reconciled", "ok"); got != 1 {
		t.Fatalf("missed_wake_reconciled ok events = %d, want 1", got)
	}
	if got := sink.count("permission_resolved", "ok"); got != 1 {
		t.Fatalf("permission_resolved ok events = %d, want 1", got)
	}
	if got := sink.count("permission_resolved", "strict_pending"); got != 1 {
		t.Fatalf("permission_resolved strict_pending events = %d, want 1", got)
	}
	if got := sink.count("question_answered", "ok"); got != 1 {
		t.Fatalf("question_answered ok events = %d, want 1", got)
	}
	if got := sink.count("question_answered", "strict_pending"); got != 1 {
		t.Fatalf("question_answered strict_pending events = %d, want 1", got)
	}

	var foundPermPolicy, foundQuestionSource bool
	for _, ev := range sink.snapshot() {
		if ev.Component != "watchdog" {
			continue
		}
		if ev.Action == "permission_resolved" && ev.Outcome == "ok" && ev.Extra["policy"] == schema.PermissionPolicyYOLO && ev.Extra["decision"] == "allowed" {
			foundPermPolicy = true
		}
		if ev.Action == "question_answered" && ev.Outcome == "ok" && ev.Extra["source"] == "supervisor_primary" {
			foundQuestionSource = true
		}
	}
	if !foundPermPolicy {
		t.Fatalf("expected permission_resolved ok event with Extra[policy]=yolo, decision=allowed, events=%+v", sink.snapshot())
	}
	if !foundQuestionSource {
		t.Fatalf("expected question_answered ok event with Extra[source]=supervisor_primary, events=%+v", sink.snapshot())
	}

	assertNoWatchdogPIILeak(t, sink.snapshot(), sid, coordConv, wWake.ConversationID, wYolo.ConversationID, wStrict.ConversationID, "wwake", "wyolo", "wstrict")
}

func TestWatchdogTelemetry_DisabledEnvNoOp(t *testing.T) {
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "1")

	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.watchdog.Stop()
	mgr.waker.Stop()

	sink := &recordingSink{}
	telemetry.Default().SetSink(sink)
	defer telemetry.Default().SetSink(nil)

	before := telemetry.Default().Watchdog.Snapshot()

	wd := newSwarmWatchdog(mgr, ls, 50*time.Millisecond)
	defer wd.Stop()
	wd.SetWitnessStallTimeout(20 * time.Millisecond)

	coordConv := "conv-wd-tel-disabled"
	ls.setStatus(coordConv, "CASCADE_RUN_STATUS_IDLE")
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Disabled Telemetry Test",
		GoalPurpose:       "Ensure NECTERE_TELEMETRY_DISABLED=1 suppresses recording",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Worker 1"})
	if err != nil {
		t.Fatal(err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "Verifier 1"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t_dis", Purpose: "Test", Witnesses: []string{"v1"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_dis", Assignee: "w1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_dis", Content: "ok", Summary: "ok"}); err != nil {
		t.Fatal(err)
	}
	ls.setStatus(v1.ConversationID, "CASCADE_RUN_STATUS_IDLE")

	time.Sleep(30 * time.Millisecond)
	wd.tick()
	wd.Join()

	after := telemetry.Default().Watchdog.Snapshot()
	if after.WitnessRewokes != before.WitnessRewokes ||
		after.WitnessEscalations != before.WitnessEscalations ||
		after.ActiveRecoveries != before.ActiveRecoveries ||
		after.ActiveEscalations != before.ActiveEscalations ||
		after.TickLatency.Count != before.TickLatency.Count {
		t.Fatalf("expected zero watchdog metric changes when disabled; before=%+v after=%+v", before, after)
	}
	if len(sink.snapshot()) != 0 {
		t.Fatalf("expected 0 emitted events when disabled, got %+v", sink.snapshot())
	}
}

func assertNoWatchdogPIILeak(t *testing.T, events []telemetry.Event, forbidden ...string) {
	t.Helper()
	raw, err := json.Marshal(events)
	if err != nil {
		t.Fatalf("json.Marshal events: %v", err)
	}
	s := string(raw)
	for _, needle := range forbidden {
		if needle != "" && strings.Contains(s, needle) {
			t.Fatalf("telemetry event leaked identifier %q: %s", needle, s)
		}
	}
	for _, ev := range events {
		if ev.Component != "watchdog" {
			continue
		}
		if _, ok := telemetry.SanitizeToken(ev.Action); !ok {
			t.Fatalf("non-closed-vocabulary action %q", ev.Action)
		}
		if ev.Outcome != "" {
			if _, ok := telemetry.SanitizeToken(ev.Outcome); !ok {
				t.Fatalf("non-closed-vocabulary outcome %q", ev.Outcome)
			}
		}
	}
}
