package runtime

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm/runtime/host"
)

type promptFixture struct {
	host.Supervision
	mu       sync.Mutex
	snapshot PromptSnapshot
	cmds     []PromptCommand
	handledP []uint32
	handledQ []uint32
	allowP   []bool
	ansQ     [][]lsclient.AskQuestionEntry
	sum      map[string]lsclient.TrajectorySummary
}

func (f *promptFixture) Observe(context.Context) PromptSnapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.snapshot
}

func (f *promptFixture) Apply(_ context.Context, cmd PromptCommand) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cmds = append(f.cmds, cmd)
}

func (f *promptFixture) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]lsclient.TrajectorySummary, len(f.sum))
	for k, v := range f.sum {
		out[k] = v
	}
	return out, nil
}

func (f *promptFixture) HandlePermission(_ context.Context, _, _ string, stepIdx uint32, allow bool, _, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.handledP = append(f.handledP, stepIdx)
	f.allowP = append(f.allowP, allow)
	return nil
}

func (f *promptFixture) HandleAskQuestion(_ context.Context, _, _ string, stepIdx uint32, answers []lsclient.AskQuestionEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.handledQ = append(f.handledQ, stepIdx)
	f.ansQ = append(f.ansQ, answers)
	return nil
}

func (f *promptFixture) commandsOf(kind PromptCommandKind) []PromptCommand {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []PromptCommand
	for _, c := range f.cmds {
		if c.Kind == kind {
			out = append(out, c)
		}
	}
	return out
}

func TestHostPromptSupervisor_PermissionsPoliciesAndStrictBinding(t *testing.T) {
	runCommandWait := lsclient.WaitingStep{
		ConversationID: "conv-w1",
		TrajectoryID:   "traj-w1",
		StepIndex:      3,
		Kind:           "permission",
		PermissionSpec: map[string]any{"commandLine": "rm -rf /tmp/x"},
	}
	readCommandWait := lsclient.WaitingStep{
		ConversationID: "conv-w1",
		TrajectoryID:   "traj-w1",
		StepIndex:      4,
		Kind:           "permission",
		PermissionSpec: map[string]any{"commandLine": "ls -la"},
	}

	t.Run("yolo_allows_write_command", func(t *testing.T) {
		f := &promptFixture{
			snapshot: PromptSnapshot{
				HasActive: true,
				Members:   []SupervisedMember{{SwarmID: "s1", MemberName: "w1", ConvID: "conv-w1", PermissionPolicy: schema.PermissionPolicyYOLO}},
			},
			sum: map[string]lsclient.TrajectorySummary{
				"conv-w1": {Status: "RUNNING", WaitingSteps: []lsclient.WaitingStep{runCommandWait}},
			},
		}
		sup := NewHostPromptSupervisor(f, f, f, 50*time.Millisecond, nil, 6)
		defer sup.Stop()
		sup.Tick()
		sup.Join()
		f.mu.Lock()
		gotHandled, gotAllow := f.handledP, f.allowP
		f.mu.Unlock()
		if len(gotHandled) != 1 || !gotAllow[0] {
			t.Fatalf("expected yolo allow, got handled=%v allow=%v", gotHandled, gotAllow)
		}
		if res := f.commandsOf(PromptRecordResolution); len(res) != 1 || !res[0].PermissionResolved {
			t.Fatalf("expected PromptRecordResolution(PermissionResolved=true), got %+v", res)
		}
	})

	t.Run("bounded_research_denies_write_command", func(t *testing.T) {
		f := &promptFixture{
			snapshot: PromptSnapshot{
				HasActive: true,
				Members:   []SupervisedMember{{SwarmID: "s1", MemberName: "w1", ConvID: "conv-w1", PermissionPolicy: schema.PermissionPolicyBoundedResearch}},
			},
			sum: map[string]lsclient.TrajectorySummary{
				"conv-w1": {Status: "RUNNING", WaitingSteps: []lsclient.WaitingStep{runCommandWait}},
			},
		}
		sup := NewHostPromptSupervisor(f, f, f, 50*time.Millisecond, nil, 6)
		defer sup.Stop()
		sup.Tick()
		sup.Join()
		f.mu.Lock()
		gotHandled, gotAllow := f.handledP, f.allowP
		f.mu.Unlock()
		if len(gotHandled) != 1 || gotAllow[0] {
			t.Fatalf("expected bounded_research deny, got handled=%v allow=%v", gotHandled, gotAllow)
		}
	})

	t.Run("strict_defers_write_and_allows_read", func(t *testing.T) {
		f := &promptFixture{
			snapshot: PromptSnapshot{
				HasActive: true,
				Members:   []SupervisedMember{{SwarmID: "s1", MemberName: "w1", ConvID: "conv-w1", PermissionPolicy: schema.PermissionPolicyStrict}},
			},
			sum: map[string]lsclient.TrajectorySummary{
				"conv-w1": {Status: "RUNNING", WaitingSteps: []lsclient.WaitingStep{runCommandWait, readCommandWait}},
			},
		}
		sup := NewHostPromptSupervisor(f, f, f, 50*time.Millisecond, nil, 6)
		defer sup.Stop()
		sup.Tick()
		sup.Join()
		f.mu.Lock()
		gotHandled, gotAllow := f.handledP, f.allowP
		f.mu.Unlock()
		if len(gotHandled) != 1 || gotHandled[0] != 4 || !gotAllow[0] {
			t.Fatalf("expected strict to auto-allow only read step #4, got handled=%v allow=%v", gotHandled, gotAllow)
		}
		att := f.commandsOf(PromptRecordAttention)
		if len(att) != 1 || att[0].Attention.Kind != "pending_permission" || att[0].Attention.StepIndex != 3 {
			t.Fatalf("expected strict pending_permission attention for step #3, got %+v", att)
		}
	})
}

func TestHostPromptSupervisor_AskQuestionAndStepCountTriggers(t *testing.T) {
	qWait := lsclient.WaitingStep{
		ConversationID: "conv-w1",
		TrajectoryID:   "traj-w1",
		StepIndex:      5,
		Kind:           "ask_question",
		Questions: []lsclient.AskQuestionEntry{
			{Question: "Pick mode?", Options: []lsclient.AskQuestionOption{{ID: "fast", Text: "Fast"}}},
		},
	}

	var qaCalled bool
	f := &promptFixture{
		snapshot: PromptSnapshot{
			Now:       time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC),
			HasActive: true,
			Members: []SupervisedMember{
				{
					SwarmID:             "s1",
					SwarmGoal:           "Ship feature",
					MemberName:          "w1",
					ConvID:              "conv-w1",
					PermissionPolicy:    schema.PermissionPolicyYOLO,
					StepAnnealCandidate: true,
					AnnealStepThreshold: 4,
					TaperEligible:       true,
				},
				{
					SwarmID:             "s2",
					SwarmGoal:           "Sibling swarm sharing conv",
					MemberName:          "w1",
					ConvID:              "conv-w1",
					PermissionPolicy:    schema.PermissionPolicyYOLO,
					StepAnnealCandidate: true,
					AnnealStepThreshold: 4,
				},
			},
		},
		sum: map[string]lsclient.TrajectorySummary{
			"conv-w1": {Status: "RUNNING", StepCount: 2},
		},
	}
	sup := NewHostPromptSupervisor(f, f, f, 50*time.Millisecond, func(_ context.Context, target SupervisedMember, ws lsclient.WaitingStep) ([]lsclient.AskQuestionEntry, string) {
		qaCalled = true
		out := make([]lsclient.AskQuestionEntry, len(ws.Questions))
		copy(out, ws.Questions)
		out[0].SelectedOptionIDs = []string{"fast"}
		return out, "supervisor_primary"
	}, 6)
	defer sup.Stop()

	// Tick 1: baseline step count 2 recorded, PromptTriggerStepTaper issued for RUNNING taper-eligible member.
	sup.Tick()
	if got := len(f.commandsOf(PromptFlushSwitches)); got != 1 {
		t.Fatalf("expected PromptFlushSwitches on tick, got %d", got)
	}
	if got := len(f.commandsOf(PromptTouchSubtree)); got != 0 {
		t.Fatalf("baseline tick must not emit PromptTouchSubtree, got %d", got)
	}
	if got := len(f.commandsOf(PromptTriggerStepTaper)); got != 1 {
		t.Fatalf("expected PromptTriggerStepTaper on RUNNING member, got %d", got)
	}

	// Tick 2: StepCount grows to 5 -> TouchSubtree, TouchMember (both swarms), MarkAnneal (>=4), ask_question answered.
	f.mu.Lock()
	f.snapshot.Now = f.snapshot.Now.Add(5 * time.Second)
	f.sum["conv-w1"] = lsclient.TrajectorySummary{Status: "RUNNING", StepCount: 5, WaitingSteps: []lsclient.WaitingStep{qWait}}
	f.mu.Unlock()

	sup.Tick()
	sup.Join()
	if !qaCalled {
		t.Fatal("expected custom askQuestionFn to be called")
	}
	if got := len(f.commandsOf(PromptTouchSubtree)); got != 2 {
		t.Fatalf("expected PromptTouchSubtree for both swarms sharing conv, got %d", got)
	}
	if got := len(f.commandsOf(PromptMarkAnneal)); got != 2 {
		t.Fatalf("expected PromptMarkAnneal for both swarms at step 5 >= 4, got %d", got)
	}
	f.mu.Lock()
	handledQ := append([]uint32(nil), f.handledQ...)
	f.mu.Unlock()
	if len(handledQ) != 1 || handledQ[0] != 5 {
		t.Fatalf("expected HandleAskQuestion for step 5, got %v", handledQ)
	}
	if jev := f.commandsOf(PromptJevAskQuestion); len(jev) != 1 || jev[0].AnswerSource != "supervisor_primary" {
		t.Fatalf("expected PromptJevAskQuestion source=supervisor_primary, got %+v", jev)
	}
}
