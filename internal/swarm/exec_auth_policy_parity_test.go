package swarm

import (
	"math/rand/v2"
	"strings"
	"testing"
)

type style3AgentOracleCase struct {
	AgentName string `json:"agent_name"`
	Want      bool   `json:"want"`
}

func origIsStyle3ExecutableAgent(agentName string) bool {
	switch strings.ToLower(strings.TrimSpace(agentName)) {
	case "zero-token-gate-witness", "crypto-proof-verifier", "throughput-pacer-daemon", "tree-budget-treasurer":
		return true
	default:
		return false
	}
}

func buildStyle3AgentOracleCases() []style3AgentOracleCase {
	inputs := []string{
		"",
		"  ",
		"zero-token-gate-witness",
		"  ZERO-TOKEN-GATE-WITNESS\n",
		"\u00a0crypto-proof-verifier\u2003",
		"throughput-pacer-daemon",
		"TREE-BUDGET-TREASURER",
		"nexum-worker",
		"zero-token-gate-witness-2",
		"zero-token-gate-witness\x00",
		"crypto-proof-verifier\xff",
		"\xff\xfe",
		"zero-token-gate-witness" + string(makeASCIIRepeat('a', 2100)),
		string(makeASCIIRepeat('b', 2500)),
	}
	out := make([]style3AgentOracleCase, 0, len(inputs))
	for _, in := range inputs {
		out = append(out, style3AgentOracleCase{
			AgentName: in,
			Want:      isStyle3ExecutableAgent(in),
		})
	}
	return out
}

func TestIsStyle3ExecutableAgentParityAndOracle(t *testing.T) {
	golden := loadOrUpdateWaveBOracle(t, "is_style3_executable_agent_oracle.json", buildStyle3AgentOracleCases)
	for i, tc := range golden {
		if got := isStyle3ExecutableAgent(tc.AgentName); got != tc.Want {
			t.Fatalf("golden[%d] isStyle3ExecutableAgent(%q) = %v, want %v", i, tc.AgentName, got, tc.Want)
		}
		if got, want := isStyle3ExecutableAgent(tc.AgentName), origIsStyle3ExecutableAgent(tc.AgentName); got != want {
			t.Fatalf("golden[%d] orig parity isStyle3ExecutableAgent(%q) = %v, want %v", i, tc.AgentName, got, want)
		}
	}

	rng := rand.New(rand.NewPCG(0x1103, 0x20261216))
	seeds := []string{"", "zero-token-gate-witness", "crypto-proof-verifier", "throughput-pacer-daemon", "tree-budget-treasurer", "nexum-worker", "nexum-verifier"}
	corpus := waveBEdgeAndFuzzStrings(rng, seeds, 2200)
	for i, in := range corpus {
		if got, want := isStyle3ExecutableAgent(in), origIsStyle3ExecutableAgent(in); got != want {
			t.Fatalf("corpus[%d] isStyle3ExecutableAgent(%q) = %v, want %v", i, in, got, want)
		}
	}
}

func BenchmarkIsStyle3ExecutableAgentOld(b *testing.B) {
	inputs := []string{"zero-token-gate-witness", "CRYPTO-PROOF-VERIFIER", " throughput-pacer-daemon ", "tree-budget-treasurer", "nexum-worker", ""}
	b.ResetTimer()
	for i := range b.N {
		_ = origIsStyle3ExecutableAgent(inputs[i%len(inputs)])
	}
}

func BenchmarkIsStyle3ExecutableAgentNew(b *testing.B) {
	inputs := []string{"zero-token-gate-witness", "CRYPTO-PROOF-VERIFIER", " throughput-pacer-daemon ", "tree-budget-treasurer", "nexum-worker", ""}
	b.ResetTimer()
	for i := range b.N {
		_ = isStyle3ExecutableAgent(inputs[i%len(inputs)])
	}
}
