package swarm

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestUnifiedQuestionInbox_AggregatesActiveParkedAndCompletedSwarms(t *testing.T) {
	h := newTestHarness(t)
	now := time.Now().UTC()

	// 1. Active swarm with live pending_question + staged follow-up.
	fActive := h.initSwarm("coord-active", "Active Swarm", "Live inbox work", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	noErr(t, h.mgr.RegisterSwarmFollowUps(fActive.id, []memoria.HandoffFollowUp{
		{
			FollowUpID:         "fu-active",
			Title:              "Wire telemetry",
			GoalPurpose:        "Add telemetry hook",
			DependsOnQuestions: []string{"q-active"},
			OwnedPaths:         []string{"pkg/tel/hook.go"},
			AutoChain:          true,
		},
	}), "RegisterSwarmFollowUps active")
	h.mgr.recordAttention(fActive.id, AttentionEvent{
		ID:             "q-active",
		MemberName:     "worker-a",
		ConversationID: "conv-wa",
		TrajectoryID:   "traj-wa",
		StepIndex:      1,
		TaskName:       "t-active",
		Kind:           EscalationKindPendingQuestion,
		Summary:        "Choose metrics sink?",
		Questions:      []lsclient.AskQuestionEntry{{Question: "Choose metrics sink?"}},
		Pending:        true,
		Timestamp:      now.Add(-2 * time.Minute),
	})

	// 2. Parked/paused swarm with live pending_question.
	fParked := h.initSwarm("coord-parked", "Parked Swarm", "Queued behind dependency", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	if ls, err := h.mgr.getLive(fParked.id); err == nil {
		ls.mu.Lock()
		ls.aggregate.SetPaused(true)
		_ = ls.persistStateLocked()
		ls.mu.Unlock()
	}
	h.mgr.recordAttention(fParked.id, AttentionEvent{
		ID:             "q-parked",
		MemberName:     "worker-p",
		ConversationID: "conv-wp",
		TrajectoryID:   "traj-wp",
		StepIndex:      2,
		TaskName:       "t-parked",
		Kind:           EscalationKindPendingQuestion,
		Summary:        "Approve parked schema?",
		Questions:      []lsclient.AskQuestionEntry{{Question: "Approve parked schema?"}},
		Pending:        true,
		Timestamp:      now.Add(-1 * time.Minute),
	})

	// 3. Completed swarm with unresolved question persisted into Memoria handoff ledger.
	fDone := h.initSwarm("coord-done", "Completed Swarm", "Closedout handoff question", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	spawnParked(fDone, "worker", RoleWorker, "pro-next")
	spawnParked(fDone, "reviewer", RoleVerifier, "opus-high")
	fDone.task("t-done", "Build module", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/done/mod.go"}
	})
	fDone.claim("t-done", "worker")
	fDone.complete("t-done", "worker", "reviewer", "built cleanly")
	noErr(t, h.mgr.RegisterSwarmFollowUps(fDone.id, []memoria.HandoffFollowUp{
		{
			FollowUpID:         "fu-done",
			Title:              "Deploy module",
			GoalPurpose:        "Roll out built module",
			DependsOnQuestions: []string{"q-done"},
			OwnedPaths:         []string{"deploy/mod.yaml"},
			AutoChain:          true,
		},
	}), "RegisterSwarmFollowUps done")
	h.mgr.recordAttention(fDone.id, AttentionEvent{
		ID:             "q-done",
		MemberName:     "worker",
		ConversationID: "conv-wd",
		TrajectoryID:   "traj-wd",
		StepIndex:      3,
		TaskName:       "t-done",
		Kind:           EscalationKindPendingQuestion,
		Summary:        "Target release channel?",
		Questions: []lsclient.AskQuestionEntry{{
			Question: "Target release channel?",
			Options: []lsclient.AskQuestionOption{
				{ID: "canary", Text: "Canary"},
				{ID: "prod", Text: "Prod"},
			},
		}},
		Pending:   true,
		Timestamp: now.Add(-3 * time.Minute),
	})
	fDone.finish(SwarmStatusCompleted, true)

	all, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{})
	noErr(t, err, "ListUnifiedQuestionInbox")
	if len(all) != 3 {
		t.Fatalf("expected 3 unresolved questions across active/parked/completed swarms, got %d: %+v", len(all), all)
	}
	// Deterministic ordering: active non-paused first, then parked, then completed.
	if all[0].QuestionID != "q-active" || all[0].Source != UnifiedQuestionSourceLive {
		t.Fatalf("unexpected first inbox item: %+v", all[0])
	}
	if len(all[0].DependentFollowUpIDs) != 1 || all[0].DependentFollowUpIDs[0] != "fu-active" {
		t.Fatalf("expected fu-active dependent follow-up, got %+v", all[0].DependentFollowUpIDs)
	}
	if all[1].QuestionID != "q-parked" || !all[1].SwarmPaused {
		t.Fatalf("unexpected second (parked) inbox item: %+v", all[1])
	}
	if all[2].QuestionID != "q-done" || all[2].Source != UnifiedQuestionSourceMemoria || all[2].SwarmStatus != SwarmStatusCompleted {
		t.Fatalf("unexpected third (completed/Memoria) inbox item: %+v", all[2])
	}
	if len(all[2].DependentFollowUpIDs) != 1 || all[2].DependentFollowUpIDs[0] != "fu-done" {
		t.Fatalf("expected fu-done dependent follow-up, got %+v", all[2].DependentFollowUpIDs)
	}

	// Filtering & Limit.
	onlyDone, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{SwarmID: fDone.id})
	noErr(t, err, "ListUnifiedQuestionInbox(SwarmID)")
	if len(onlyDone) != 1 || onlyDone[0].QuestionID != "q-done" {
		t.Fatalf("expected only q-done, got %+v", onlyDone)
	}
	limited, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{Limit: 2})
	noErr(t, err, "ListUnifiedQuestionInbox(Limit)")
	if len(limited) != 2 {
		t.Fatalf("expected limit 2, got %d", len(limited))
	}
}

func TestUnifiedQuestionInbox_DeduplicatesLiveAndMemoriaAndGuardsRevisions(t *testing.T) {
	h := newTestHarness(t)
	now := time.Now().UTC()

	f := h.initSwarm("coord-dup", "Unified Dedup", "Test dedup + CAS", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	h.mgr.recordAttention(f.id, AttentionEvent{
		ID:             "q-shared",
		MemberName:     "worker-1",
		ConversationID: "conv-w1",
		TrajectoryID:   "traj-1",
		StepIndex:      5,
		TaskName:       "t-1",
		Kind:           EscalationKindPendingQuestion,
		Summary:        "Select storage mode?",
		Questions:      []lsclient.AskQuestionEntry{{Question: "Select storage mode?"}},
		Pending:        true,
		Timestamp:      now,
	})
	snap, ok := h.mgr.GetSwarm(f.id)
	if !ok {
		t.Fatal("missing swarm")
	}
	rec := BuildSwarmHandoffRecord(snap, snap.Attention, nil, nil, nil, now)
	if _, err := h.mgr.PublishSwarmHandoff(rec, memoria.PublishHandoffOptions{ExpectedNew: true, RequestID: "prepub:" + f.id, Now: now}); err != nil {
		t.Fatalf("PublishSwarmHandoff: %v", err)
	}

	inbox, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{SwarmID: f.id})
	noErr(t, err, "ListUnifiedQuestionInbox")
	if len(inbox) != 1 {
		t.Fatalf("expected 1 deduplicated unified question, got %d: %+v", len(inbox), inbox)
	}
	q := inbox[0]
	if q.Source != UnifiedQuestionSourceUnified || !q.HasLiveAttention || !q.HasMemoriaRecord {
		t.Fatalf("expected unified source with both flags, got %+v", q)
	}
	if q.Revision != ComputeUnifiedQuestionRevision(q.LiveRevision, q.MemoriaRevision) {
		t.Fatalf("unexpected composite revision %q (live=%q mem=%q)", q.Revision, q.LiveRevision, q.MemoriaRevision)
	}

	// Not found.
	if _, err := h.mgr.AnswerUnifiedQuestion(h.ctx, AnswerQuestionAndWeaveRequest{
		SwarmID:          f.id,
		QuestionID:       "nonexistent",
		ExpectedRevision: "r",
		RequestID:        "req-404",
		Answer:           "wal",
	}); !errors.Is(err, ErrQuestionNotFound) {
		t.Fatalf("expected ErrQuestionNotFound, got %v", err)
	}

	// Stale revision fails closed cleanly without resolving.
	if _, err := h.mgr.AnswerUnifiedQuestion(h.ctx, AnswerQuestionAndWeaveRequest{
		SwarmID:          f.id,
		QuestionID:       "q-shared",
		ExpectedRevision: "stale-revision",
		RequestID:        "req-stale",
		Answer:           "wal",
	}); !errors.Is(err, ErrQuestionRevisionConflict) || errors.Is(err, ErrQuestionAlreadyAnswered) {
		t.Fatalf("expected ErrQuestionRevisionConflict (and not ErrQuestionAlreadyAnswered), got %v", err)
	}

	// Valid answer updates both live attention and Memoria handoff atomically.
	res, err := h.mgr.AnswerUnifiedQuestion(h.ctx, AnswerQuestionAndWeaveRequest{
		SwarmID:          f.id,
		QuestionID:       "q-shared",
		ExpectedRevision: q.Revision,
		RequestID:        "req-good-1",
		Answer:           "wal",
		AnsweredBy:       "human-op",
	})
	noErr(t, err, "AnswerUnifiedQuestion")
	if !res.ResolvedLiveAttention || !res.UpdatedMemoria || res.IdempotentReplay {
		t.Fatalf("unexpected answer result flags: %+v", res)
	}

	// Open inbox now empty; IncludeResolved shows answered entry.
	openAfter, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{SwarmID: f.id})
	noErr(t, err, "ListUnifiedQuestionInbox after")
	if len(openAfter) != 0 {
		t.Fatalf("expected 0 open questions after answer, got %+v", openAfter)
	}
	withResolved, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{SwarmID: f.id, IncludeResolved: true})
	noErr(t, err, "ListUnifiedQuestionInbox(IncludeResolved)")
	if len(withResolved) != 1 || withResolved[0].Status != UnifiedQuestionStatusAnswered || withResolved[0].Answer != "wal" {
		t.Fatalf("unexpected resolved view: %+v", withResolved)
	}

	// Same RequestID + same payload replays idempotently.
	replay, err := h.mgr.AnswerUnifiedQuestion(h.ctx, AnswerQuestionAndWeaveRequest{
		SwarmID:          f.id,
		QuestionID:       "q-shared",
		ExpectedRevision: q.Revision,
		RequestID:        "req-good-1",
		Answer:           "wal",
	})
	noErr(t, err, "idempotent replay")
	if !replay.IdempotentReplay {
		t.Fatalf("expected IdempotentReplay=true, got %+v", replay)
	}

	// Same RequestID + conflicting payload fails with ErrQuestionRevisionConflict + ErrQuestionAlreadyAnswered.
	if _, err := h.mgr.AnswerUnifiedQuestion(h.ctx, AnswerQuestionAndWeaveRequest{
		SwarmID:          f.id,
		QuestionID:       "q-shared",
		ExpectedRevision: q.Revision,
		RequestID:        "req-good-1",
		Answer:           "other",
	}); !errors.Is(err, ErrQuestionRevisionConflict) || !errors.Is(err, ErrQuestionAlreadyAnswered) {
		t.Fatalf("expected conflicting replay error wrapping both sentinels, got %v", err)
	}

	// Double-answer with new RequestID returns BOTH ErrQuestionAlreadyAnswered and ErrQuestionRevisionConflict.
	if _, err := h.mgr.AnswerUnifiedQuestion(h.ctx, AnswerQuestionAndWeaveRequest{
		SwarmID:          f.id,
		QuestionID:       "q-shared",
		ExpectedRevision: q.Revision,
		RequestID:        "req-double-2",
		Answer:           "wal2",
	}); !errors.Is(err, ErrQuestionAlreadyAnswered) || !errors.Is(err, ErrQuestionRevisionConflict) {
		t.Fatalf("expected double-answer error wrapping both sentinels, got %v", err)
	}
}

func TestUnifiedQuestionInbox_ClosedLiveOnlyCASPersistenceAndCloseoutReload(t *testing.T) {
	h := newTestHarness(t)
	now := time.Now().UTC()

	f := h.initSwarm("coord-cl-live", "Closed Live Only", "Live attention closed without Memoria", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	h.mgr.recordAttention(f.id, AttentionEvent{
		ID:             "q-cl-only",
		MemberName:     "worker-cl",
		ConversationID: "conv-cl",
		TrajectoryID:   "traj-cl",
		StepIndex:      2,
		TaskName:       "t-cl",
		Kind:           EscalationKindPendingQuestion,
		Summary:        "Select rollout wave?",
		Questions: []lsclient.AskQuestionEntry{{
			Question: "Select rollout wave?",
			Options: []lsclient.AskQuestionOption{
				{ID: "wave-1", Text: "Wave 1"},
				{ID: "wave-2", Text: "Wave 2"},
			},
		}},
		Pending:   true,
		Timestamp: now,
	})
	// Close the live swarm aggregate directly without publishing Memoria.
	ls, err := h.mgr.getLive(f.id)
	noErr(t, err, "getLive")
	ls.mu.Lock()
	ls.aggregate.CloseSwarmAttention(SwarmStatusCompleted)
	noErr(t, ls.aggregate.SetTerminalStatus(SwarmStatusCompleted, now), "SetTerminalStatus")
	ls.dirtySet.MarkMeta()
	noErr(t, ls.persistStateLocked(), "persist closed live state")
	ls.mu.Unlock()

	openInbox, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{SwarmID: f.id})
	noErr(t, err, "ListUnifiedQuestionInbox closed-live")
	if len(openInbox) != 1 {
		t.Fatalf("expected 1 open closed-live question, got %+v", openInbox)
	}
	q := openInbox[0]
	if q.Revision == "" {
		t.Fatalf("closed unresolved live-only question must expose non-empty CAS revision, got %+v", q)
	}
	if q.HasMemoriaRecord || !q.HasLiveAttention {
		t.Fatalf("expected live-only closed question flags, got %+v", q)
	}

	// Also verify synthesized CAS revision when closed event had empty raw Revision.
	synthRev := closedLiveQuestionRevision("swarm-empty-rev", AttentionEvent{ID: "ev-empty", Pending: false}, "dk-empty")
	if synthRev == "" || !strings.HasPrefix(synthRev, "clv1:") {
		t.Fatalf("expected deterministic non-empty closed-live revision prefix clv1:, got %q", synthRev)
	}
	if synthRev2 := closedLiveQuestionRevision("swarm-empty-rev", AttentionEvent{ID: "ev-empty", Pending: false}, "dk-empty"); synthRev2 != synthRev {
		t.Fatalf("expected deterministic closed-live revision across reloads: %q != %q", synthRev2, synthRev)
	}

	// Answer WITHOUT TrustedBypassRevision using advertised CAS revision.
	res, err := h.mgr.AnswerUnifiedQuestion(h.ctx, AnswerQuestionAndWeaveRequest{
		SwarmID:          f.id,
		QuestionID:       "q-cl-only",
		ExpectedRevision: q.Revision,
		RequestID:        "req-cl-1",
		Answers: []memoria.HandoffQuestionAnswer{{
			QuestionIndex:     0,
			SelectedOptionIDs: []string{"wave-1"},
		}},
		AnsweredBy: "operator-1",
	})
	noErr(t, err, "AnswerUnifiedQuestion closed-live")
	if res.Question.Status != UnifiedQuestionStatusAnswered || res.Question.AnsweredBy != "operator-1" {
		t.Fatalf("expected answered closed-live result, got %+v", res.Question)
	}

	// Persist across Manager recreation.
	h.reopen()
	afterOpen, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{SwarmID: f.id})
	noErr(t, err, "ListUnifiedQuestionInbox after reopen")
	if len(afterOpen) != 0 {
		t.Fatalf("expected 0 open questions after closed-live answer + reopen, got %+v", afterOpen)
	}
	afterResolved, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{SwarmID: f.id, IncludeResolved: true})
	noErr(t, err, "ListUnifiedQuestionInbox resolved after reopen")
	if len(afterResolved) != 1 || afterResolved[0].Status != UnifiedQuestionStatusAnswered ||
		afterResolved[0].AnsweredBy != "operator-1" || afterResolved[0].Answer == "" {
		t.Fatalf("expected persisted closed-live answer across reopen, got %+v", afterResolved)
	}
	if _, err := h.mgr.AnswerUnifiedQuestion(h.ctx, AnswerQuestionAndWeaveRequest{
		SwarmID:          f.id,
		QuestionID:       "q-cl-only",
		ExpectedRevision: q.Revision,
		RequestID:        "req-cl-double",
		Answer:           "wave-2",
	}); !errors.Is(err, ErrQuestionAlreadyAnswered) {
		t.Fatalf("expected ErrQuestionAlreadyAnswered after reopen double-answer, got %v", err)
	}

	// Preserve persisted answer if delayed Memoria closeout later writes unresolved snapshot.
	closedSnap, ok := h.mgr.GetSwarm(f.id)
	if !ok {
		t.Fatal("missing closed swarm after reopen")
	}
	rec := BuildSwarmHandoffRecord(closedSnap, closedSnap.Attention, nil, nil, nil, now.Add(time.Minute))
	if _, err := h.mgr.PublishSwarmHandoff(rec, memoria.PublishHandoffOptions{ExpectedNew: true, RequestID: "delayed-closeout:" + f.id, Now: now.Add(time.Minute)}); err != nil {
		t.Fatalf("PublishSwarmHandoff delayed closeout: %v", err)
	}
	afterCloseoutOpen, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{SwarmID: f.id})
	noErr(t, err, "ListUnifiedQuestionInbox after delayed closeout")
	if len(afterCloseoutOpen) != 0 {
		t.Fatalf("delayed closeout must not reopen answered closed-live question, got %+v", afterCloseoutOpen)
	}
}

func TestUnifiedQuestionInbox_ReopenedQuestionSameIDNewRevisionNotHidden(t *testing.T) {
	h := newTestHarness(t)
	now := time.Now().UTC()

	f := h.initSwarm("coord-reopen", "Reopen Question", "Same ID new revision must surface open", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	h.mgr.recordAttention(f.id, AttentionEvent{
		ID:             "q-reopen",
		MemberName:     "worker-r",
		ConversationID: "conv-wr",
		TrajectoryID:   "traj-wr",
		StepIndex:      1,
		TaskName:       "t-r",
		Kind:           EscalationKindPendingQuestion,
		Summary:        "Listen port?",
		Questions:      []lsclient.AskQuestionEntry{{Question: "Listen port?"}},
		Pending:        true,
		Timestamp:      now,
	})
	q1, err := h.mgr.GetUnifiedQuestion(f.id, "q-reopen")
	noErr(t, err, "GetUnifiedQuestion gen 1")

	_, err = h.mgr.AnswerQuestionAndWeave(h.ctx, AnswerQuestionAndWeaveRequest{
		SwarmID:          f.id,
		QuestionID:       "q-reopen",
		ExpectedRevision: q1.Revision,
		RequestID:        "req-ro-1",
		Answer:           "8080",
	})
	noErr(t, err, "AnswerQuestionAndWeave gen 1")

	// Reopen the same question ID cleanly with a fresh event revision/generation.
	h.mgr.recordAttention(f.id, AttentionEvent{
		ID:             "q-reopen",
		MemberName:     "worker-r",
		ConversationID: "conv-wr",
		TrajectoryID:   "traj-wr",
		StepIndex:      4,
		TaskName:       "t-r",
		Kind:           EscalationKindPendingQuestion,
		Summary:        "Listen port?",
		Questions:      []lsclient.AskQuestionEntry{{Question: "Listen port?"}},
		Pending:        true,
		Timestamp:      now.Add(2 * time.Minute),
	})

	openInbox, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{SwarmID: f.id})
	noErr(t, err, "ListUnifiedQuestionInbox after reopen")
	if len(openInbox) != 1 || openInbox[0].Status != UnifiedQuestionStatusUnresolved {
		t.Fatalf("expected reopened pending question to surface as unresolved, got %+v", openInbox)
	}
	if openInbox[0].Revision == q1.Revision {
		t.Fatalf("expected new generation revision != %q", q1.Revision)
	}

	res2, err := h.mgr.AnswerQuestionAndWeave(h.ctx, AnswerQuestionAndWeaveRequest{
		SwarmID:          f.id,
		QuestionID:       "q-reopen",
		ExpectedRevision: openInbox[0].Revision,
		RequestID:        "req-ro-2",
		Answer:           "9090",
	})
	noErr(t, err, "AnswerQuestionAndWeave gen 2")
	if res2.Question.Answer != "9090" {
		t.Fatalf("expected gen 2 answer 9090, got %+v", res2.Question)
	}
}
