package swarm

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
)

func TestAttentionRevisionDedupAndRestart(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("conv-coord", "revision", "preserve human decisions")
	ev := AttentionEvent{ID: "s1", Kind: EscalationKindCustom, Pending: true, Summary: "Choose an approach"}
	m := h.mgr
	m.recordAttention(f.id, ev)
	first := f.state().Attention[0]
	ev.Timestamp = time.Now().Add(time.Minute)
	m.recordAttention(f.id, ev)
	if got := f.state().Attention; len(got) != 1 || got[0].Revision == "" || got[0].Revision != first.Revision {
		t.Fatalf("duplicate observation changed revision: %+v", got)
	}
	ev.Detail = "new context"
	m.recordAttention(f.id, ev)
	got := f.state().Attention
	if len(got) != 2 || got[0].Pending || !got[1].Pending || got[1].Revision == first.Revision {
		t.Fatalf("changed prompt: %+v", got)
	}
	d := AttentionDecision{ExpectedRevision: first.Revision, RequestID: "choice-a", Answer: "keep the existing approach"}
	resolve := func() error { return m.ResolveAttentionDecision(t.Context(), f.id, ev.ID, d) }
	if !errors.Is(resolve(), ErrAttentionConflict) {
		t.Fatal("accepted a stale answer")
	}
	d.ExpectedRevision = got[1].Revision
	noErr(t, resolve(), "answer")
	noErr(t, resolve(), "duplicate answer")
	m = h.reopen()
	noErr(t, resolve(), "duplicate after restart")
	d.Answer = "changed"
	if !errors.Is(resolve(), ErrAttentionConflict) {
		t.Fatal("reused request id for a different answer")
	}
	entries, _, err := m.ReadBoard(f.id, f.coordConv, 0, "", "", "", 100)
	noErr(t, err, "read")
	count := 0
	for _, entry := range entries {
		if entry.Action == "attention_guidance" {
			count++
		}
	}
	wantEq(t, count, 1, "exactly one guidance")
	m.recordAttention(f.id, ev)
	live, err := m.getLive(f.id)
	noErr(t, err, "live")
	live.mu.Lock()
	pending, ok := live.aggregate.PendingAttention(ev.ID)
	for i := 0; i < lifecycle.MaxAttentionEvents+2; i++ {
		live.aggregate.AppendAttention(AttentionEvent{Kind: "wake"})
	}
	kept, ok2 := live.aggregate.PendingAttention(ev.ID)
	live.mu.Unlock()
	if !ok || !ok2 || kept.Revision != pending.Revision || pending.Revision == d.ExpectedRevision {
		t.Fatal("reopened decision was lost or reused a stale revision")
	}
}

type blockingPermissionHost struct {
	*testFakeLS
	calls  atomic.Int32
	scope  chan string
	resume chan error
}

func (h *blockingPermissionHost) HandlePermission(ctx context.Context, _, _ string, _ uint32, _ bool, scope, _ string) error {
	h.calls.Add(1)
	h.scope <- scope
	select {
	case err := <-h.resume:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestAttentionHostReservationAndExactInput(t *testing.T) {
	for _, kind := range []string{"success", "lost-reply", "replaced"} {
		t.Run(kind, func(t *testing.T) {
			host := &blockingPermissionHost{testFakeLS: newTestFakeLS(), scope: make(chan string, 2), resume: make(chan error, 1)}
			dir := t.TempDir()
			m, err := NewManager(host, dir, dir, nil)
			noErr(t, err, "manager")
			t.Cleanup(m.Close)
			snap, err := m.InitSwarm(t.Context(), InitSwarmRequest{Title: "approval", GoalPurpose: "verify permission", CoordinatorConvID: "conv-main", PermissionPolicy: "strict"})
			noErr(t, err, "init")
			ev := AttentionEvent{ID: "permission", MemberName: RoleCoordinator, ConversationID: "conv-main", TrajectoryID: "trajectory", StepIndex: 4, Kind: EscalationKindPendingPermission, Pending: true, Detail: `{"target":"workspace"}`}
			m.recordAttention(snap.SwarmID, ev)
			cur, _ := m.GetSwarm(snap.SwarmID)
			d := AttentionDecision{ExpectedRevision: cur.Attention[0].Revision, RequestID: "click-1", Allow: boolPtr(true)}
			resolve := func() error { return m.ResolveAttentionDecision(t.Context(), snap.SwarmID, ev.ID, d) }
			host.setStatus("conv-main", "CASCADE_RUN_STATUS_RUNNING")
			step := lsclient.WaitingStep{Kind: "permission", ConversationID: ev.ConversationID, TrajectoryID: ev.TrajectoryID, StepIndex: ev.StepIndex, PermissionSpec: map[string]any{"target": "changed"}}
			host.setWaitingSteps("conv-main", step)
			if !errors.Is(resolve(), ErrAttentionConflict) || host.calls.Load() != 0 {
				t.Fatal("approved different input")
			}
			step.PermissionSpec = map[string]any{"target": "workspace"}
			host.setWaitingSteps("conv-main", step)
			done := make(chan error, 1)
			go func() { done <- resolve() }()
			select {
			case scope := <-host.scope:
				wantEq(t, scope, "PERMISSION_SCOPE_ONCE", "single action")
			case err := <-done:
				t.Fatalf("early result %v", err)
			case <-time.After(3 * time.Second):
				t.Fatal("no host call")
			}
			if !errors.Is(resolve(), ErrAttentionConflict) {
				t.Fatal("concurrent submission escaped reservation")
			}
			if kind == "replaced" {
				ev.Detail = `{"target":"replacement"}`
				m.recordAttention(snap.SwarmID, ev)
			}
			if kind == "lost-reply" {
				host.resume <- context.DeadlineExceeded
			} else {
				host.resume <- nil
			}
			err = <-done
			if kind == "success" {
				noErr(t, err, "answer")
				noErr(t, resolve(), "duplicate")
			} else if !errors.Is(err, ErrAttentionConflict) || !errors.Is(resolve(), ErrAttentionConflict) {
				t.Fatalf("failed to hold stale or uncertain permission: %v", err)
			}
			if host.calls.Load() != 1 {
				t.Fatal("permission replayed")
			}
		})
	}
}

func TestAttentionPromptSupervisorRevisedAndReopenedStep(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("conv-q", "questions", "Pending questions", func(r *InitSwarmRequest) { r.PermissionPolicy = "strict" })
	member := f.spawn("worker", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	wd := newSwarmPromptSupervisor(h.mgr, h.ls, h.mgr.executionHost(), time.Hour)
	defer wd.Stop()
	h.ls.setStatus(member.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	step := lsclient.WaitingStep{ConversationID: member.ConversationID, TrajectoryID: "t", StepIndex: 1, Kind: "ask_question"}
	observe := func(text string) AttentionEvent {
		step.Questions = []lsclient.AskQuestionEntry{{Question: text}}
		h.ls.setWaitingSteps(member.ConversationID, step)
		wd.tick()
		wd.Wait()
		for _, ev := range f.state().Attention {
			if ev.Pending && ev.Kind == "pending_question" {
				return ev
			}
		}
		t.Fatal("missing pending question")
		return AttentionEvent{}
	}
	first := observe("Start?")
	if again := observe("Start?"); first.Revision != again.Revision {
		t.Fatal("repeated poll changed revision")
	}
	second := observe("Stop?")
	if second.Revision == first.Revision {
		t.Fatal("revised step was hidden")
	}
	noErr(t, h.mgr.ResolveAttentionDecision(t.Context(), f.id, second.ID, AttentionDecision{ExpectedRevision: second.Revision, RequestID: "stop", Answer: "yes"}), "answer")
	wd.tick()
	wd.Wait()
	if reopened := observe("Stop?"); reopened.Revision == second.Revision {
		t.Fatal("reopened question reused old revision")
	}
}
