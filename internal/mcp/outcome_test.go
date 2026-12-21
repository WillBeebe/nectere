package mcp

import (
	"reflect"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestOutcomeSwarmStatusAndWait(t *testing.T) {
	t.Setenv("NECTERE_SPECIALIST_ROUTING", "observe")
	h := newMCPTestHarness(t)
	const coord = "coordinate"
	snap := h.init(t, coord, "Calendar", "Preserve printed dates", nil)
	if err := h.Mgr.EmitEscalation(snap.SwarmID, swarm.AttentionEvent{ID: "ask", Kind: "pending_permission", Summary: "Review the destination"}); err != nil {
		t.Fatal(err)
	}
	for _, args := range []map[string]any{nil, {"after_seq": 0, "wait_seconds": 1}} {
		res := h.mustCall(t, coord, "nex_swarm_status", args)
		body := res.StructuredContent.(map[string]any)
		s := body["swarm"].(*swarm.SwarmSnapshot)
		got := body["outcome"].(swarm.Outcome)
		if !reflect.DeepEqual(got, swarm.BuildOutcome(s, swarm.ComputeEffectiveTaskStats(s))) || got.AttentionCount != 1 || !strings.Contains(firstTextBlock(res.Content), got.Summary) {
			t.Fatalf("outcome lost: %+v", got)
		}
		if _, ok := body["routing"]; ok {
			t.Fatal("observation mode exposed a recommendation")
		}
	}
}
