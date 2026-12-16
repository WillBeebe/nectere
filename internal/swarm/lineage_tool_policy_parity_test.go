package swarm

import (
	"math/rand/v2"
	"strings"
	"testing"
)

type toolActionOracleCase struct {
	ToolName string `json:"tool_name"`
	Action   string `json:"action"`
	Want     bool   `json:"want"`
}

func origIsReadOnlyToolAction(toolName, action string) bool {
	t := strings.ToLower(strings.TrimSpace(toolName))
	a := strings.ToLower(strings.TrimSpace(action))
	switch t {
	case "nex_swarm_status", "nex_board_read", "nex_artifact_read", "nex_blackboard_query", "nex_proof_export", "nex_federation_peers":
		return true
	case "nex_worker_manage":
		return a == "models"
	default:
		return false
	}
}

func origIsCoordinatorOnlyToolAction(toolName, action string) bool {
	t := strings.ToLower(strings.TrimSpace(toolName))
	a := strings.ToLower(strings.TrimSpace(action))
	switch t {
	case "nex_task_create",
		"nex_worker_spawn",
		"nex_accord_open",
		"nex_accord_resolve",
		"nex_accord_promote",
		"nex_task_resolve",
		"nex_accord_attest",
		"nex_external_effect",
		"nex_budget_transfer",
		"nex_steer":
		return true
	case "nex_accord_propose":
		return a == "close_proposals" || a == "close"
	case "nex_worker_manage":
		switch a {
		case "finish", "kill", "prune", "merge_child", "switch_model", "dismiss_attention", "swap_stalled_witness", "break_review_pin_livelock":
			return true
		}
	}
	return false
}

func lineageToolActionOraclePairs() [][2]string {
	return [][2]string{
		{"", ""},
		{"nex_swarm_status", ""},
		{"  NEX_BOARD_READ\n", "ignored"},
		{"\u00a0nex_artifact_read\u2003", ""},
		{"nex_blackboard_query", ""},
		{"nex_proof_export", ""},
		{"nex_federation_peers", ""},
		{"nex_worker_manage", "models"},
		{"nex_worker_manage", " MODELS "},
		{"nex_worker_manage", "finish"},
		{"nex_worker_manage", "kill"},
		{"nex_worker_manage", "prune"},
		{"nex_worker_manage", "merge_child"},
		{"nex_worker_manage", "switch_model"},
		{"nex_worker_manage", "dismiss_attention"},
		{"nex_worker_manage", "swap_stalled_witness"},
		{"nex_worker_manage", "break_review_pin_livelock"},
		{"nex_worker_manage", "unknown"},
		{"nex_task_create", ""},
		{"nex_worker_spawn", ""},
		{"nex_accord_open", ""},
		{"nex_accord_resolve", ""},
		{"nex_accord_promote", ""},
		{"nex_task_resolve", ""},
		{"nex_accord_attest", ""},
		{"nex_external_effect", ""},
		{"nex_budget_transfer", ""},
		{"nex_steer", ""},
		{"nex_accord_propose", "close_proposals"},
		{"nex_accord_propose", "CLOSE"},
		{"nex_accord_propose", "propose"},
		{"nex_work_report", ""},
		{"nex_board_post", ""},
		{"nex_swarm_status\x00", ""},
		{"nex_worker_manage", "models\xff"},
		{"\xff", "\xfe"},
		{"nex_swarm_status" + string(makeASCIIRepeat('x', 2100)), ""},
		{"nex_worker_manage", "finish" + string(makeASCIIRepeat('x', 2100))},
	}
}

func buildReadOnlyOracleCases() []toolActionOracleCase {
	pairs := lineageToolActionOraclePairs()
	out := make([]toolActionOracleCase, 0, len(pairs))
	for _, p := range pairs {
		out = append(out, toolActionOracleCase{ToolName: p[0], Action: p[1], Want: isReadOnlyToolAction(p[0], p[1])})
	}
	return out
}

func buildCoordinatorOnlyOracleCases() []toolActionOracleCase {
	pairs := lineageToolActionOraclePairs()
	out := make([]toolActionOracleCase, 0, len(pairs))
	for _, p := range pairs {
		out = append(out, toolActionOracleCase{ToolName: p[0], Action: p[1], Want: isCoordinatorOnlyToolAction(p[0], p[1])})
	}
	return out
}

func TestLineageToolPolicyParityAndOracle(t *testing.T) {
	gRO := loadOrUpdateWaveBOracle(t, "is_read_only_tool_action_oracle.json", buildReadOnlyOracleCases)
	for i, tc := range gRO {
		if got := isReadOnlyToolAction(tc.ToolName, tc.Action); got != tc.Want {
			t.Fatalf("goldenRO[%d] isReadOnlyToolAction(%q,%q) = %v, want %v", i, tc.ToolName, tc.Action, got, tc.Want)
		}
		if got, want := isReadOnlyToolAction(tc.ToolName, tc.Action), origIsReadOnlyToolAction(tc.ToolName, tc.Action); got != want {
			t.Fatalf("goldenRO[%d] orig parity = %v, want %v", i, got, want)
		}
	}

	gCoord := loadOrUpdateWaveBOracle(t, "is_coordinator_only_tool_action_oracle.json", buildCoordinatorOnlyOracleCases)
	for i, tc := range gCoord {
		if got := isCoordinatorOnlyToolAction(tc.ToolName, tc.Action); got != tc.Want {
			t.Fatalf("goldenCoord[%d] isCoordinatorOnlyToolAction(%q,%q) = %v, want %v", i, tc.ToolName, tc.Action, got, tc.Want)
		}
		if got, want := isCoordinatorOnlyToolAction(tc.ToolName, tc.Action), origIsCoordinatorOnlyToolAction(tc.ToolName, tc.Action); got != want {
			t.Fatalf("goldenCoord[%d] orig parity = %v, want %v", i, got, want)
		}
	}

	rng := rand.New(rand.NewPCG(0x1105, 0x20261216))
	toolSeeds := []string{
		"", "nex_swarm_status", "nex_board_read", "nex_artifact_read", "nex_blackboard_query", "nex_proof_export",
		"nex_federation_peers", "nex_worker_manage", "nex_task_create", "nex_worker_spawn", "nex_accord_open",
		"nex_accord_resolve", "nex_accord_promote", "nex_task_resolve", "nex_accord_attest", "nex_external_effect",
		"nex_budget_transfer", "nex_steer", "nex_accord_propose", "nex_work_report", "nex_board_post",
	}
	actSeeds := []string{
		"", "models", "close_proposals", "close", "finish", "kill", "prune", "merge_child",
		"switch_model", "dismiss_attention", "swap_stalled_witness", "break_review_pin_livelock", "spawn", "status",
	}
	toolCorpus := waveBEdgeAndFuzzStrings(rng, toolSeeds, 2200)
	actCorpus := waveBEdgeAndFuzzStrings(rng, actSeeds, 2200)
	for i := range toolCorpus {
		tn := toolCorpus[i]
		act := actCorpus[(i*5+1)%len(actCorpus)]
		if got, want := isReadOnlyToolAction(tn, act), origIsReadOnlyToolAction(tn, act); got != want {
			t.Fatalf("corpus[%d] isReadOnlyToolAction(%q,%q) = %v, want %v", i, tn, act, got, want)
		}
		if got, want := isCoordinatorOnlyToolAction(tn, act), origIsCoordinatorOnlyToolAction(tn, act); got != want {
			t.Fatalf("corpus[%d] isCoordinatorOnlyToolAction(%q,%q) = %v, want %v", i, tn, act, got, want)
		}
	}
}

func BenchmarkIsReadOnlyToolActionOld(b *testing.B) {
	pairs := [][2]string{
		{"nex_swarm_status", ""}, {"nex_worker_manage", "models"}, {"nex_worker_manage", "finish"}, {"nex_work_report", ""},
	}
	b.ResetTimer()
	for i := range b.N {
		p := pairs[i%len(pairs)]
		_ = origIsReadOnlyToolAction(p[0], p[1])
	}
}

func BenchmarkIsReadOnlyToolActionNew(b *testing.B) {
	pairs := [][2]string{
		{"nex_swarm_status", ""}, {"nex_worker_manage", "models"}, {"nex_worker_manage", "finish"}, {"nex_work_report", ""},
	}
	b.ResetTimer()
	for i := range b.N {
		p := pairs[i%len(pairs)]
		_ = isReadOnlyToolAction(p[0], p[1])
	}
}

func BenchmarkIsCoordinatorOnlyToolActionOld(b *testing.B) {
	pairs := [][2]string{
		{"nex_task_create", ""}, {"nex_accord_propose", "close"}, {"nex_worker_manage", "kill"}, {"nex_swarm_status", ""},
	}
	b.ResetTimer()
	for i := range b.N {
		p := pairs[i%len(pairs)]
		_ = origIsCoordinatorOnlyToolAction(p[0], p[1])
	}
}

func BenchmarkIsCoordinatorOnlyToolActionNew(b *testing.B) {
	pairs := [][2]string{
		{"nex_task_create", ""}, {"nex_accord_propose", "close"}, {"nex_worker_manage", "kill"}, {"nex_swarm_status", ""},
	}
	b.ResetTimer()
	for i := range b.N {
		p := pairs[i%len(pairs)]
		_ = isCoordinatorOnlyToolAction(p[0], p[1])
	}
}
