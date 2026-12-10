package swarm

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

type captureAskLS struct {
	lsclient.API
	gotConvID string
	gotStep   uint32
	got       []lsclient.AskQuestionEntry
}

func (c *captureAskLS) HandleAskQuestion(_ context.Context, convID, _ string, step uint32, responses []lsclient.AskQuestionEntry) error {
	c.gotConvID = convID
	c.gotStep = step
	c.got = append([]lsclient.AskQuestionEntry(nil), responses...)
	return nil
}

func TestResolvePendingAttentionAnswers(t *testing.T) {
	dir := t.TempDir()
	ls := &captureAskLS{}
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	var notified atomic.Int32
	mgr.SetChangeListener(func(string, uint64) { notified.Add(1) })

	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:             "Question test",
		GoalPurpose:       "Verify typed per-question responses",
		CoordinatorConvID: "conv-coord",
		PermissionPolicy:  "strict",
	})
	if err != nil {
		t.Fatal(err)
	}

	questions := []lsclient.AskQuestionEntry{
		{
			Question: "Choose rollout scope",
			Options: []lsclient.AskQuestionOption{
				{ID: "canary", Text: "Canary only"},
				{ID: "all", Text: "Full rollout"},
			},
		},
		{
			Question:      "Accepted auth headers",
			IsMultiSelect: true,
			Options: []lsclient.AskQuestionOption{
				{ID: "sidecar", Text: "X-Sidecar-Token"},
				{ID: "bearer", Text: "Authorization Bearer"},
			},
		},
		{
			Question: "Any extra constraints?",
		},
	}
	rawJSON, _ := json.Marshal(questions)
	mgr.recordAttention(snap.SwarmID, AttentionEvent{
		ID:             "ev-q-1",
		MemberName:     "worker-1",
		ConversationID: "conv-w1",
		TrajectoryID:   "traj-1",
		StepIndex:      7,
		Kind:           "pending_question",
		Summary:        "@worker-1 asked 3 questions",
		Detail:         string(rawJSON),
		Questions:      questions,
		Pending:        true,
	})

	// Reject unknown option ID.
	err = mgr.ResolvePendingAttentionAnswers(context.Background(), snap.SwarmID, "ev-q-1", []AttentionQuestionAnswer{
		{QuestionIndex: 0, SelectedOptionIDs: []string{"bogus"}},
		{QuestionIndex: 1, Skipped: true},
		{QuestionIndex: 2, Skipped: true},
	})
	if err == nil || !strings.Contains(err.Error(), "unknown option") {
		t.Fatalf("expected unknown option error, got %v", err)
	}

	// Reject multiple selections on single-select question.
	err = mgr.ResolvePendingAttentionAnswers(context.Background(), snap.SwarmID, "ev-q-1", []AttentionQuestionAnswer{
		{QuestionIndex: 0, SelectedOptionIDs: []string{"canary", "all"}},
		{QuestionIndex: 1, Skipped: true},
		{QuestionIndex: 2, Skipped: true},
	})
	if err == nil || !strings.Contains(err.Error(), "only one") {
		t.Fatalf("expected single-select error, got %v", err)
	}

	// Reject missing answer entry.
	err = mgr.ResolvePendingAttentionAnswers(context.Background(), snap.SwarmID, "ev-q-1", []AttentionQuestionAnswer{
		{QuestionIndex: 0, SelectedOptionIDs: []string{"canary"}},
	})
	if err == nil || !strings.Contains(err.Error(), "missing answer") {
		t.Fatalf("expected missing answer error, got %v", err)
	}

	beforeNotify := notified.Load()
	err = mgr.ResolvePendingAttentionAnswers(context.Background(), snap.SwarmID, "ev-q-1", []AttentionQuestionAnswer{
		{QuestionIndex: 0, SelectedOptionIDs: []string{"canary"}},
		{QuestionIndex: 1, SelectedOptionIDs: []string{"sidecar", "bearer", "sidecar"}, WriteInResponse: "X-Custom"},
		{QuestionIndex: 2, Skipped: true},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ls.gotConvID != "conv-w1" || ls.gotStep != 7 || len(ls.got) != 3 {
		t.Fatalf("unexpected HandleAskQuestion call: conv=%s step=%d len=%d", ls.gotConvID, ls.gotStep, len(ls.got))
	}
	if len(ls.got[0].SelectedOptionIDs) != 1 || ls.got[0].SelectedOptionIDs[0] != "canary" {
		t.Fatalf("unexpected Q1 answer: %+v", ls.got[0])
	}
	if len(ls.got[1].SelectedOptionIDs) != 2 || ls.got[1].WriteInResponse != "X-Custom" {
		t.Fatalf("unexpected Q2 answer: %+v", ls.got[1])
	}
	if !ls.got[2].Skipped {
		t.Fatalf("expected Q3 skipped: %+v", ls.got[2])
	}
	if notified.Load() <= beforeNotify {
		t.Fatalf("expected change listener notification after resolving attention")
	}
	updated, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok || updated.Attention[len(updated.Attention)-1].Pending {
		t.Fatalf("expected attention event to be marked non-pending")
	}
}

func TestResolvePendingAttention_AccordDeadlockedAndReworkExhausted(t *testing.T) {
	dir := t.TempDir()
	// Nil language server proves accord_deadlocked and rework_exhausted do not require LS RPCs.
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	var notified atomic.Int32
	mgr.SetChangeListener(func(string, uint64) { notified.Add(1) })

	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:             "Escalation attention test",
		GoalPurpose:       "Verify dismissing and guiding deadlocked accords and exhausted rework",
		CoordinatorConvID: "conv-coord-esc",
	})
	if err != nil {
		t.Fatal(err)
	}

	mgr.recordAttention(snap.SwarmID, AttentionEvent{
		ID:      "accord-deadlock-slate_s1_public-12",
		GateID:  "slate_s1_public",
		Kind:    "accord_deadlocked",
		Summary: `Accord "slate_s1_public" deadlocked (quorum_tie)`,
		Detail:  "5-5 tie on stage 1 ballot",
		Pending: true,
	})
	mgr.recordAttention(snap.SwarmID, AttentionEvent{
		ID:      "accord-deadlock-slate_s1b_seed-18",
		GateID:  "slate_s1b_seed",
		Kind:    "accord_deadlocked",
		Summary: `Accord "slate_s1b_seed" deadlocked (no_supermajority)`,
		Detail:  "No supermajority reached",
		Pending: true,
	})
	mgr.recordAttention(snap.SwarmID, AttentionEvent{
		ID:         "rework-exhausted-task_a-g3-25",
		MemberName: "worker-1",
		TaskName:   "task_a",
		Kind:       "rework_exhausted",
		Summary:    `Task "task_a" exhausted max_auto_rework=2 after blocking dissent from @ver-1`,
		Detail:     "Missing unit tests for edge case",
		Pending:    true,
	})

	// 1. Dismiss accord_deadlocked without guidance (empty answer).
	before := notified.Load()
	if err := mgr.ResolvePendingAttention(context.Background(), snap.SwarmID, "accord-deadlock-slate_s1_public-12", true, ""); err != nil {
		t.Fatalf("dismiss accord_deadlocked failed: %v", err)
	}
	if notified.Load() <= before {
		t.Fatalf("expected change listener notification on dismiss")
	}
	cur, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatal("swarm missing after dismiss")
	}
	foundDismissed := false
	for _, ev := range cur.Attention {
		if ev.ID == "accord-deadlock-slate_s1_public-12" {
			foundDismissed = true
			if ev.Pending {
				t.Fatalf("expected dismissed accord_deadlocked to have Pending=false")
			}
			if !strings.Contains(ev.Summary, "[DISMISSED BY USER]") {
				t.Fatalf("expected [DISMISSED BY USER] tag, got %q", ev.Summary)
			}
		}
	}
	if !foundDismissed {
		t.Fatal("dismissed event missing from attention log")
	}

	// Dismissing an already-dismissed event returns not found.
	if err := mgr.ResolvePendingAttention(context.Background(), snap.SwarmID, "accord-deadlock-slate_s1_public-12", true, ""); err == nil {
		t.Fatalf("expected error dismissing already-cleared attention event")
	}

	// 2. Resolve second accord_deadlocked with explicit guidance -> posts board guidance to @coordinator.
	if err := mgr.ResolvePendingAttention(context.Background(), snap.SwarmID, "accord-deadlock-slate_s1b_seed-18", true, "Superseded by slate_s2_sealed; proceed with winner"); err != nil {
		t.Fatalf("guide accord_deadlocked failed: %v", err)
	}
	// 3. Resolve rework_exhausted with explicit guidance -> posts board guidance tagged with task_name.
	if err := mgr.ResolvePendingAttention(context.Background(), snap.SwarmID, "rework-exhausted-task_a-g3-25", true, "Mark task_a incomplete and move on"); err != nil {
		t.Fatalf("guide rework_exhausted failed: %v", err)
	}

	unreadFalse := false
	board, err := mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-esc",
		UnreadOnly:   &unreadFalse,
	})
	if err != nil {
		t.Fatal(err)
	}
	var gotAccordGuide, gotReworkGuide bool
	for _, entry := range board.Entries {
		if entry.Action != "attention_guidance" {
			continue
		}
		if entry.AccordGateID == "slate_s1b_seed" && strings.Contains(entry.Text, "Superseded by slate_s2_sealed") {
			gotAccordGuide = true
		}
		if entry.TaskName == "task_a" && strings.Contains(entry.Text, "Mark task_a incomplete") {
			gotReworkGuide = true
		}
	}
	if !gotAccordGuide {
		t.Fatalf("expected attention_guidance board entry for slate_s1b_seed, got entries: %+v", board.Entries)
	}
	if !gotReworkGuide {
		t.Fatalf("expected attention_guidance board entry for task_a, got entries: %+v", board.Entries)
	}

	// Verify all three events are now non-pending.
	cur, _ = mgr.GetSwarm(snap.SwarmID)
	for _, ev := range cur.Attention {
		if ev.Pending {
			t.Fatalf("expected zero pending attention events, still pending: %+v", ev)
		}
	}
}

func TestDismissSwarmAttention_SecurityAndLifecycle(t *testing.T) {
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:             "Dismiss security & lifecycle",
		GoalPurpose:       "Verify MCP dismissal fail-closed and lifecycle auto-clearing",
		CoordinatorConvID: "conv-coord-sec",
		PermissionPolicy:  "strict",
	})
	if err != nil {
		t.Fatal(err)
	}

	mgr.recordAttention(snap.SwarmID, AttentionEvent{
		ID:         "perm-strict-1",
		MemberName: "w1",
		Kind:       "pending_permission",
		Summary:    "@w1 waiting for manual permission approval",
		Pending:    true,
	})
	mgr.recordAttention(snap.SwarmID, AttentionEvent{
		ID:         "q-strict-1",
		MemberName: "w1",
		Kind:       "pending_question",
		Summary:    "@w1 asked 1 question",
		Pending:    true,
	})
	mgr.recordAttention(snap.SwarmID, AttentionEvent{
		ID:      "accord-deadlock-slate_s1-7",
		GateID:  "slate_s1",
		Kind:    "accord_deadlocked",
		Summary: `Accord "slate_s1" deadlocked`,
		Pending: true,
	})

	// Non-coordinator MUST be rejected.
	if _, err := mgr.DismissSwarmAttention(snap.SwarmID, "conv-stranger", "accord-deadlock-slate_s1-7", "nope"); err == nil {
		t.Fatal("expected non-coordinator dismissal to fail")
	}

	// Coordinator attempting to dismiss human-gated pending_permission or pending_question MUST fail closed.
	if _, err := mgr.DismissSwarmAttention(snap.SwarmID, "conv-coord-sec", "perm-strict-1", "bypass"); err == nil || !strings.Contains(err.Error(), "human-gated") {
		t.Fatalf("expected fail-closed error for pending_permission, got %v", err)
	}
	if _, err := mgr.DismissSwarmAttention(snap.SwarmID, "conv-coord-sec", "q-strict-1", "bypass"); err == nil || !strings.Contains(err.Error(), "human-gated") {
		t.Fatalf("expected fail-closed error for pending_question, got %v", err)
	}

	// Coordinator CAN dismiss accord_deadlocked cleanly.
	ev, err := mgr.DismissSwarmAttention(snap.SwarmID, "conv-coord-sec", "accord-deadlock-slate_s1-7", "superseded by slate_s2")
	if err != nil {
		t.Fatalf("coordinator dismiss accord_deadlocked failed: %v", err)
	}
	if ev.Pending || !strings.Contains(ev.Summary, "superseded by slate_s2") {
		t.Fatalf("unexpected dismissed event: %+v", ev)
	}

	// Verify pending_permission and pending_question are still pending before finish.
	cur, _ := mgr.GetSwarm(snap.SwarmID)
	pendingCount := 0
	for _, a := range cur.Attention {
		if a.Pending {
			pendingCount++
		}
	}
	if pendingCount != 2 {
		t.Fatalf("expected 2 human-gated events still pending, got %d", pendingCount)
	}

	// Finishing swarm clears remaining pending attention events so terminal swarms are never stuck blocked.
	finished, err := mgr.FinishSwarmWithForce(context.Background(), snap.SwarmID, "conv-coord-sec", SwarmStatusCompleted, false, false, true)
	if err != nil {
		t.Fatalf("finish swarm failed: %v", err)
	}
	for _, a := range finished.Attention {
		if a.Pending {
			t.Fatalf("expected FinishSwarm to clear pending attention, still pending: %+v", a)
		}
	}
}

func TestResolveTask_AutoClearsMatchingReworkExhausted(t *testing.T) {
	dir := t.TempDir()
	fakeLS := newFakeSwarmLS()
	mgr, err := NewManager(fakeLS, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:             "Rework auto-clear",
		GoalPurpose:       "Verify real rework_exhausted creation and task-resolution auto-clear",
		CoordinatorConvID: "conv-coord-rw",
		AutoSettle:        true,
		MaxAutoRework:     1,
	})
	if err != nil {
		t.Fatal(err)
	}
	w1, err := mgr.SpawnMember(context.Background(), SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-rw",
		Name:         "w1",
		Role:         RoleWorker,
		Brief:        "Work on task_a",
		StartParked:  true,
	})
	if err != nil {
		t.Fatalf("SpawnMember w1: %v", err)
	}
	v1, err := mgr.SpawnMember(context.Background(), SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-rw",
		Name:         "v1",
		Role:         RoleVerifier,
		Brief:        "Verify task_a",
		StartParked:  true,
	})
	if err != nil {
		t.Fatalf("SpawnMember v1: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:            snap.SwarmID,
		CallerConvID:       "conv-coord-rw",
		Name:               "task_a",
		Purpose:            "Do A",
		AcceptanceCriteria: "Done",
		Witnesses:          []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "task_a",
		Witnesses:    []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	// Gen 1 report + blocking dissent -> auto-rework to gen 2.
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "task_a",
		Summary:      "Attempt 1",
		Content:      "artifact A gen 1",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: v1.ConversationID,
		TaskName:     "task_a",
		Dissent:      true,
		Assessment:   "Gen 1 missing check",
	}); err != nil {
		t.Fatalf("WitnessReview gen 1: %v", err)
	}
	// Gen 2 report + blocking dissent -> exceeds MaxAutoRework=1 -> creates real rework_exhausted.
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "task_a",
		Summary:      "Attempt 2",
		Content:      "artifact A gen 2",
	}); err != nil {
		t.Fatalf("ReportWork gen 2: %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: v1.ConversationID,
		TaskName:     "task_a",
		Dissent:      true,
		Assessment:   "Gen 2 still missing check",
	}); err != nil {
		t.Fatalf("WitnessReview gen 2: %v", err)
	}

	cur, _ := mgr.GetSwarm(snap.SwarmID)
	var realReworkID string
	for _, ev := range cur.Attention {
		if ev.Pending && ev.Kind == "rework_exhausted" && ev.TaskName == "task_a" {
			realReworkID = ev.ID
			break
		}
	}
	if realReworkID == "" {
		t.Fatalf("expected real rework_exhausted event with TaskName=task_a, got %+v", cur.Attention)
	}

	// Also seed a legacy-format rework_exhausted for task_a (no TaskName field) AND an unrelated one.
	mgr.recordAttention(snap.SwarmID, AttentionEvent{
		ID:      "rework-exhausted-task_a-g1-9",
		Kind:    "rework_exhausted",
		Summary: `Task "task_a" exhausted max_auto_rework=1`,
		Pending: true,
	})
	mgr.recordAttention(snap.SwarmID, AttentionEvent{
		ID:      "rework-exhausted-task_a-g-other-11",
		Kind:    "rework_exhausted",
		Summary: `Task "task_a-g-other" exhausted max_auto_rework=1`,
		Pending: true,
	})

	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-rw",
		TaskName:     "task_a",
		Outcome:      "incomplete",
		Reason:       "Closing incomplete after rework exhaustion",
	}); err != nil {
		t.Fatalf("ResolveTask failed: %v", err)
	}

	cur, _ = mgr.GetSwarm(snap.SwarmID)
	for _, ev := range cur.Attention {
		if (ev.ID == realReworkID || ev.ID == "rework-exhausted-task_a-g1-9") && ev.Pending {
			t.Fatalf("expected task_a rework_exhausted %q to auto-clear on ResolveTask", ev.ID)
		}
		if ev.ID == "rework-exhausted-task_a-g-other-11" && !ev.Pending {
			t.Fatalf("expected unrelated task_a-g-other rework_exhausted to remain pending")
		}
	}
}
