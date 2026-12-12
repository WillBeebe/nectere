package lifecycle

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/model"
)

func TestAggregateOwnsAttentionAndRejectsStaleCompletion(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	event := model.AttentionEvent{ID: "question", Timestamp: now, Kind: "pending_question", Pending: true, ConversationID: "original", Questions: []model.AttentionQuestion{{Question: "original question", SelectedOptionIDs: []string{"a"}}}}
	var aggregate Aggregate
	aggregate.RestoreAttention([]model.AttentionEvent{event})
	event.Questions[0].SelectedOptionIDs[0] = "input mutation"
	observed, ok := aggregate.PendingAttention("question")
	if !ok || observed.Questions[0].SelectedOptionIDs[0] != "a" {
		t.Fatal("restored projection aliases owner")
	}
	snapshot := aggregate.Attention()
	snapshot[0].Questions[0].Question = "snapshot mutation"
	if current, _ := aggregate.PendingAttention("question"); current.Questions[0].Question != "original question" {
		t.Fatal("snapshot exposes private event")
	}
	replacement := model.CloneAttentionEvent(observed)
	replacement.ConversationID = "replacement"
	replacement.Timestamp = now.Add(time.Second)
	aggregate.RestoreAttention([]model.AttentionEvent{replacement})
	if _, err := aggregate.ResolveAttention(observed, " [RESOLVED]"); err == nil {
		t.Fatal("old permission completion resolved replacement event")
	}
	if err := aggregate.AnswerAttention(observed, nil); err == nil {
		t.Fatal("old question completion resolved replacement event")
	}
	answers := []model.AttentionQuestion{{Question: "question", SelectedOptionIDs: []string{"answer"}}}
	if err := aggregate.AnswerAttention(replacement, answers); err != nil {
		t.Fatal(err)
	}
	answers[0].SelectedOptionIDs[0] = "mutated answer"
	stored := aggregate.Attention()[0]
	if stored.Pending || stored.Questions[0].SelectedOptionIDs[0] != "answer" {
		t.Fatal("answer command retained input or did not resolve")
	}
}

func TestAggregateTaskResolutionAndSwarmCloseAreScoped(t *testing.T) {
	var aggregate Aggregate
	aggregate.RestoreAttention([]model.AttentionEvent{
		{ID: "rework-exhausted-task-g2", Kind: "rework_exhausted", Pending: true},
		{ID: "other", TaskName: "other", Kind: "spec_defect_reported", Pending: true},
		{ID: "human", TaskName: "task", Kind: "pending_permission", Pending: true},
	})
	aggregate.ResolveTaskAttention("task")
	events := aggregate.Attention()
	if events[0].Pending || !events[1].Pending || !events[2].Pending {
		t.Fatal("task settlement resolved unrelated/human-gated event")
	}
	aggregate.CloseSwarmAttention(model.SwarmStatusPruned)
	for _, event := range aggregate.Attention() {
		if event.Pending {
			t.Fatal("swarm prune retained pending event")
		}
	}
}
