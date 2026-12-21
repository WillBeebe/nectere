package swarm

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestCodexMixedEnrollmentRoutesExplicitAndInferredTaskTiers(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	efforts := []string{"low", "medium", "high", "xhigh"}
	h.ls.setModels([]lsclient.ModelInfo{
		{ModelEnum: "gpt-6.2-sol", Label: "GPT-6.2 Sol", IsDefault: true, SupportedReasoningEfforts: efforts},
		{ModelEnum: "gpt-6.2-astra", Label: "GPT-6.2 Astra", SupportedReasoningEfforts: efforts},
		{ModelEnum: "gpt-6-luna", Label: "GPT-6 Luna", SupportedReasoningEfforts: efforts},
	})
	f := h.initSwarm("codex-coordinator", "Codex routing", "Route mixed workers by task tier")
	f.tasks(
		CreateTaskRequest{Name: "audit", Purpose: "Check the design", CostTier: CostTierStandard},
		CreateTaskRequest{Name: "list", Purpose: "List the examples", CostTier: CostTierTrivial},
	)
	f.spawnMixed([]string{"reviewer"},
		SpawnMemberRequest{Name: "audit-worker", Role: RoleWorker, Model: "auto:critical", TaskName: "audit", Brief: "Review the design"},
		SpawnMemberRequest{Name: "list-worker", Role: RoleWorker, Model: "auto", TaskName: "list", Brief: "List the examples"},
		SpawnMemberRequest{Name: "reviewer", Role: RoleVerifier, Model: "gpt-6.2-sol", Brief: "Verify the results"},
	)
	snap := f.state()
	for _, tc := range []struct{ name, tier, model string }{
		{"audit-worker", CostTierCritical, "gpt-6.2-astra:xhigh"},
		{"list-worker", CostTierTrivial, "gpt-6-luna:low"},
	} {
		member := snap.Members[tc.name]
		if member == nil || member.ModelEnum != tc.model || member.CostTier != tc.tier {
			t.Fatalf("%s: want %s for %s tier, got %+v", tc.name, tc.model, tc.tier, member)
		}
		h.ls.locked(func() {
			if got := h.ls.started[member.ConversationID].RequestedModel; got != tc.model {
				t.Errorf("%s StartCascade requested %q, want %q", tc.name, got, tc.model)
			}
		})
		sent := h.ls.sentFor(member.ConversationID)
		if len(sent) == 0 || sent[0].PlanModel != tc.model {
			t.Errorf("%s kickoff: want %q, got %+v", tc.name, tc.model, sent)
		}
	}
}
