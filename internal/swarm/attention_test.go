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
