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
	*testFakeLS
	gotConvID string
	gotStep   uint32
	got       []lsclient.AskQuestionEntry
}

func (c *captureAskLS) HandleAskQuestion(_ context.Context, convID, _ string, step uint32, responses []lsclient.AskQuestionEntry) error {
	c.gotConvID, c.gotStep, c.got = convID, step, append([]lsclient.AskQuestionEntry(nil), responses...)
	return nil
}

func TestResolvePendingAttentionAnswers(t *testing.T) {
	ls := &captureAskLS{testFakeLS: newTestFakeLS()}
	dir, ctx := t.TempDir(), t.Context()
	mgr, err := NewManager(ls, dir, dir, nil)
	noErr(t, err, "NewManager(captureAskLS)")
	t.Cleanup(mgr.Close)
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "Question test", GoalPurpose: "Verify typed responses", CoordinatorConvID: "conv-coord", PermissionPolicy: "strict"})
	noErr(t, err, "InitSwarm")
	sid := snap.SwarmID
	var notified atomic.Int32
	mgr.SetChangeListener(func(string, uint64) { notified.Add(1) })

	questions := []lsclient.AskQuestionEntry{
		{Question: "Choose rollout", Options: []lsclient.AskQuestionOption{{ID: "canary", Text: "Canary"}, {ID: "all", Text: "All"}}},
		{Question: "Headers", IsMultiSelect: true, Options: []lsclient.AskQuestionOption{{ID: "sidecar", Text: "X-Sidecar"}, {ID: "bearer", Text: "Bearer"}}},
		{Question: "Constraints?"},
	}
	rawJSON, _ := json.Marshal(questions)
	mgr.recordAttention(sid, AttentionEvent{
		ID: "ev-q-1", MemberName: "worker-1", ConversationID: "conv-w1", TrajectoryID: "traj-1", StepIndex: 7,
		Kind: "pending_question", Summary: "@worker-1 asked 3 questions", Detail: string(rawJSON), Questions: questions, Pending: true,
	})

	for _, tc := range []struct {
		want string
		ans  []AttentionQuestionAnswer
	}{
		{"unknown option", []AttentionQuestionAnswer{{QuestionIndex: 0, SelectedOptionIDs: []string{"bogus"}}, {QuestionIndex: 1, Skipped: true}, {QuestionIndex: 2, Skipped: true}}},
		{"only one", []AttentionQuestionAnswer{{QuestionIndex: 0, SelectedOptionIDs: []string{"canary", "all"}}, {QuestionIndex: 1, Skipped: true}, {QuestionIndex: 2, Skipped: true}}},
		{"missing answer", []AttentionQuestionAnswer{{QuestionIndex: 0, SelectedOptionIDs: []string{"canary"}}}},
	} {
		wantErr(t, mgr.ResolvePendingAttentionAnswers(ctx, sid, "ev-q-1", tc.ans), tc.want)
	}

	beforeNotify := notified.Load()
	noErr(t, mgr.ResolvePendingAttentionAnswers(ctx, sid, "ev-q-1", []AttentionQuestionAnswer{
		{QuestionIndex: 0, SelectedOptionIDs: []string{"canary"}},
		{QuestionIndex: 1, SelectedOptionIDs: []string{"sidecar", "bearer", "sidecar"}, WriteInResponse: "X-Custom"},
		{QuestionIndex: 2, Skipped: true},
	}), "ResolvePendingAttentionAnswers")
	wantTrue(t, ls.gotConvID == "conv-w1" && ls.gotStep == 7 && len(ls.got) == 3 &&
		len(ls.got[0].SelectedOptionIDs) == 1 && ls.got[0].SelectedOptionIDs[0] == "canary" &&
		len(ls.got[1].SelectedOptionIDs) == 2 && ls.got[1].WriteInResponse == "X-Custom" && ls.got[2].Skipped,
		"unexpected HandleAskQuestion: conv=%s step=%d got=%+v", ls.gotConvID, ls.gotStep, ls.got)
	wantTrue(t, notified.Load() > beforeNotify, "expected change listener notification")
	updated, ok := mgr.GetSwarm(sid)
	wantTrue(t, ok && !updated.Attention[len(updated.Attention)-1].Pending, "expected event non-pending")
}

func TestResolvePendingAttention_AccordDeadlockedAndReworkExhausted(t *testing.T) {
	f := newTestHarness(t, withNoLS()).initSwarm("conv-coord-esc", "Escalation attention", "Deadlocked accords & exhausted rework")
	var notified atomic.Int32
	f.mgr.SetChangeListener(func(string, uint64) { notified.Add(1) })
	for _, ev := range []AttentionEvent{
		{ID: "accord-deadlock-slate_s1_public-12", GateID: "slate_s1_public", Kind: "accord_deadlocked", Summary: `Accord "slate_s1_public" deadlocked`, Detail: "5-5 tie", Pending: true},
		{ID: "accord-deadlock-slate_s1b_seed-18", GateID: "slate_s1b_seed", Kind: "accord_deadlocked", Summary: `Accord "slate_s1b_seed" deadlocked`, Detail: "No supermajority", Pending: true},
		{ID: "rework-exhausted-task_a-g3-25", MemberName: "worker-1", TaskName: "task_a", Kind: "rework_exhausted", Summary: `Task "task_a" exhausted max_auto_rework=2`, Detail: "Missing tests", Pending: true},
	} {
		f.mgr.recordAttention(f.id, ev)
	}

	before := notified.Load()
	noErr(t, f.mgr.ResolvePendingAttention(f.h.ctx, f.id, "accord-deadlock-slate_s1_public-12", true, ""), "dismiss")
	wantTrue(t, notified.Load() > before, "expected change notification on dismiss")
	var dismissedFound bool
	for _, ev := range f.state().Attention {
		if ev.ID == "accord-deadlock-slate_s1_public-12" {
			dismissedFound = true
			wantTrue(t, !ev.Pending && strings.Contains(ev.Summary, "[DISMISSED BY USER]"), "unexpected dismissed event: %+v", ev)
		}
	}
	wantTrue(t, dismissedFound, "dismissed event missing")
	wantErr(t, f.mgr.ResolvePendingAttention(f.h.ctx, f.id, "accord-deadlock-slate_s1_public-12", true, ""))
	noErr(t, f.mgr.ResolvePendingAttention(f.h.ctx, f.id, "accord-deadlock-slate_s1b_seed-18", true, "Superseded by slate_s2_sealed; proceed with winner"), "accord guidance")
	noErr(t, f.mgr.ResolvePendingAttention(f.h.ctx, f.id, "rework-exhausted-task_a-g3-25", true, "Mark task_a incomplete and move on"), "rework guidance")

	board, err := f.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: f.coordConv, UnreadOnly: boolPtr(false)})
	noErr(t, err, "ReadBoardWithOptions")
	var gotAccord, gotRework bool
	for _, e := range board.Entries {
		if e.Action == "attention_guidance" {
			gotAccord = gotAccord || (e.AccordGateID == "slate_s1b_seed" && strings.Contains(e.Text, "Superseded by slate_s2_sealed"))
			gotRework = gotRework || (e.TaskName == "task_a" && strings.Contains(e.Text, "Mark task_a incomplete"))
		}
	}
	wantTrue(t, gotAccord && gotRework, "missing attention_guidance: accord=%v rework=%v", gotAccord, gotRework)
	for _, ev := range f.state().Attention {
		wantTrue(t, !ev.Pending, "expected 0 pending events, got %+v", ev)
	}
}

func TestDismissSwarmAttention_SecurityAndLifecycle(t *testing.T) {
	f := newTestHarness(t, withNoLS()).initSwarm("conv-coord-sec", "Dismiss security", "Fail-closed & auto-clear", func(r *InitSwarmRequest) {
		r.PermissionPolicy = "strict"
	})
	for _, ev := range []AttentionEvent{
		{ID: "perm-strict-1", MemberName: "w1", Kind: "pending_permission", Summary: "waiting permission", Pending: true},
		{ID: "q-strict-1", MemberName: "w1", Kind: "pending_question", Summary: "asked 1 question", Pending: true},
		{ID: "accord-deadlock-slate_s1-7", GateID: "slate_s1", Kind: "accord_deadlocked", Summary: "deadlocked", Pending: true},
	} {
		f.mgr.recordAttention(f.id, ev)
	}
	wantErr(t, drop(f.mgr.DismissSwarmAttention(f.id, "conv-stranger", "accord-deadlock-slate_s1-7", "nope")))
	for _, id := range []string{"perm-strict-1", "q-strict-1"} {
		wantErr(t, drop(f.mgr.DismissSwarmAttention(f.id, f.coordConv, id, "bypass")), "human-gated")
	}
	ev, err := f.mgr.DismissSwarmAttention(f.id, f.coordConv, "accord-deadlock-slate_s1-7", "superseded by slate_s2")
	noErr(t, err, "DismissSwarmAttention")
	wantTrue(t, !ev.Pending && strings.Contains(ev.Summary, "superseded by slate_s2"), "dismiss failed: %+v", ev)
	pending := 0
	for _, a := range f.state().Attention {
		if a.Pending {
			pending++
		}
	}
	wantEq(t, pending, 2, "pending count")
	finished, err := f.mgr.FinishSwarmWithForce(f.h.ctx, f.id, f.coordConv, SwarmStatusCompleted, false, false, true)
	noErr(t, err, "FinishSwarmWithForce")
	for _, a := range finished.Attention {
		wantTrue(t, !a.Pending, "FinishSwarm left pending attention: %+v", a)
	}
}

func TestResolveTask_AutoClearsMatchingReworkExhausted(t *testing.T) {
	f := newTestHarness(t, withStoppedWatchdog()).initSwarm("conv-coord-rw", "Rework auto-clear", "Auto-clear matching rework_exhausted", func(r *InitSwarmRequest) {
		r.AutoSettle, r.MaxAutoRework = true, 1
	})
	w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	f.task("task_a", "Do A", func(r *CreateTaskRequest) { r.AcceptanceCriteria, r.Witnesses = "Done", []string{"v1"} })
	noErr(t, drop(f.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: w1.ConversationID, TaskName: "task_a", Witnesses: []string{"v1"}})), "ClaimTask")

	for _, gen := range []string{"1", "2"} {
		f.report("w1", "task_a", "art "+gen, func(r *ReportWorkRequest) { r.Summary = "Attempt " + gen })
		f.review("v1", "task_a", true, "Gen "+gen+" defect")
	}
	var realReworkID string
	for _, ev := range f.state().Attention {
		if ev.Pending && ev.Kind == "rework_exhausted" && ev.TaskName == "task_a" {
			realReworkID = ev.ID
			break
		}
	}
	wantTrue(t, realReworkID != "", "missing rework_exhausted for task_a")

	f.mgr.recordAttention(f.id, AttentionEvent{ID: "rework-exhausted-task_a-g1-9", Kind: "rework_exhausted", Summary: `Task "task_a" exhausted max_auto_rework=1`, Pending: true})
	f.mgr.recordAttention(f.id, AttentionEvent{ID: "rework-exhausted-task_a-g-other-11", Kind: "rework_exhausted", Summary: `Task "task_a-g-other" exhausted max_auto_rework=1`, Pending: true})
	f.resolve("task_a", "incomplete", "Closing incomplete")

	for _, ev := range f.state().Attention {
		if ev.ID == realReworkID || ev.ID == "rework-exhausted-task_a-g1-9" {
			wantTrue(t, !ev.Pending, "expected %q auto-cleared", ev.ID)
		}
		if ev.ID == "rework-exhausted-task_a-g-other-11" {
			wantTrue(t, ev.Pending, "expected unrelated task_a-g-other to remain pending")
		}
	}
}
