package progress

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestSummaryPendingActionsExcludeAutonomousNotices(t *testing.T) {
	st := &model.SwarmSnapshot{SwarmID: "s", Attention: []model.AttentionEvent{
		{ID: "a", Kind: "accord_deadlocked", Pending: true},
		{ID: "b", Kind: "rework_exhausted", Pending: true},
		{ID: "c", Kind: "pending_permission", Pending: true},
		{ID: "d", Kind: "pending_question", Pending: true},
		{ID: "e", Kind: "pending_question", Pending: false},
		{ID: "f", Kind: "question_answered", Pending: true},
	}}
	sum := BuildSwarmSummaryFromState(st, 0)
	if sum.PendingAttention != 5 {
		t.Fatalf("pending_attention = %d, want 5 (unchanged semantics)", sum.PendingAttention)
	}
	if sum.PendingActions != 2 {
		t.Fatalf("pending_actions = %d, want 2 (permission + question only)", sum.PendingActions)
	}
	for kind, want := range map[string]bool{
		"pending_permission": true, "pending_question": true, " Pending_Question ": true,
		"question_answered": false, "accord_deadlocked": false, "rework_exhausted": false, "": false,
	} {
		if got := IsUserActionableAttentionKind(kind); got != want {
			t.Fatalf("IsUserActionableAttentionKind(%q) = %v, want %v", kind, got, want)
		}
	}
}
