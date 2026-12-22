package server

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

const serverWaveMiscOraclePath = "testdata/wave_misc_oracle.json"

type serverWaveMiscOracle struct {
	ConvTerminal  []struct {
		Status string `json:"status"`
		Want   bool   `json:"want"`
	} `json:"conv_terminal"`
	EscalateTier  []struct {
		Tier string `json:"tier"`
		Want string `json:"want"`
	} `json:"escalate_tier"`
	SwarmTerminal []struct {
		Status string `json:"status"`
		Want   bool   `json:"want"`
	} `json:"swarm_terminal"`
}

func origIsTerminalStatus(status string) bool {
	return status == swarm.SwarmStatusCompleted || status == swarm.SwarmStatusCancelled || status == swarm.SwarmStatusPruned
}

func origEscalateCostTier(tier string) string {
	switch tier {
	case swarm.CostTierTrivial:
		return swarm.CostTierStandard
	case swarm.CostTierStandard:
		return swarm.CostTierComplex
	case swarm.CostTierComplex, swarm.CostTierCritical:
		return swarm.CostTierCritical
	default:
		return swarm.CostTierComplex
	}
}

func origIsTerminalSwarmStatus(status string) bool {
	return status != "" && status != swarm.SwarmStatusActive
}

func TestServerWaveMiscOracleAndParity(t *testing.T) {
	statuses := []string{
		"", swarm.SwarmStatusActive, swarm.SwarmStatusCompleted, swarm.SwarmStatusCancelled,
		swarm.SwarmStatusPruned, "unknown", "\xff", strings.Repeat("a", 2050),
	}
	tiers := []string{
		"", swarm.CostTierTrivial, swarm.CostTierStandard, swarm.CostTierComplex,
		swarm.CostTierCritical, "unknown", "\xff", strings.Repeat("a", 2050),
	}
	if os.Getenv("NECTERE_UPDATE_ORACLE") == "1" {
		var fix serverWaveMiscOracle
		for _, s := range statuses {
			fix.ConvTerminal = append(fix.ConvTerminal, struct {
				Status string `json:"status"`
				Want   bool   `json:"want"`
			}{s, origIsTerminalStatus(s)})
			fix.SwarmTerminal = append(fix.SwarmTerminal, struct {
				Status string `json:"status"`
				Want   bool   `json:"want"`
			}{s, origIsTerminalSwarmStatus(s)})
		}
		for _, tr := range tiers {
			fix.EscalateTier = append(fix.EscalateTier, struct {
				Tier string `json:"tier"`
				Want string `json:"want"`
			}{tr, origEscalateCostTier(tr)})
		}
		raw, err := json.MarshalIndent(fix, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(serverWaveMiscOraclePath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(serverWaveMiscOraclePath, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(serverWaveMiscOraclePath)
	if err != nil {
		t.Fatalf("missing oracle %s: %v", serverWaveMiscOraclePath, err)
	}
	var fix serverWaveMiscOracle
	if err := json.Unmarshal(raw, &fix); err != nil {
		t.Fatal(err)
	}
	for i, tc := range fix.ConvTerminal {
		if got := isTerminalStatus(tc.Status); got != tc.Want {
			t.Fatalf("conv oracle[%d] (%q)=%v, want %v", i, tc.Status, got, tc.Want)
		}
	}
	for i, tc := range fix.EscalateTier {
		if got := escalateCostTier(tc.Tier); got != tc.Want {
			t.Fatalf("tier oracle[%d] (%q)=%q, want %q", i, tc.Tier, got, tc.Want)
		}
	}
	for i, tc := range fix.SwarmTerminal {
		if got := isTerminalSwarmStatus(tc.Status); got != tc.Want {
			t.Fatalf("swarm oracle[%d] (%q)=%v, want %v", i, tc.Status, got, tc.Want)
		}
	}

	rng := rand.New(rand.NewPCG(0x1357, 0x2468))
	for i := range 2500 {
		s := statuses[rng.IntN(len(statuses))]
		if got, want := isTerminalStatus(s), origIsTerminalStatus(s); got != want {
			t.Fatalf("conv parity[%d] (%q)=%v, want %v", i, s, got, want)
		}
		if got, want := isTerminalSwarmStatus(s), origIsTerminalSwarmStatus(s); got != want {
			t.Fatalf("swarm parity[%d] (%q)=%v, want %v", i, s, got, want)
		}
		tr := tiers[rng.IntN(len(tiers))]
		if got, want := escalateCostTier(tr), origEscalateCostTier(tr); got != want {
			t.Fatalf("tier parity[%d] (%q)=%q, want %q", i, tr, got, want)
		}
	}
}

func BenchmarkIsTerminalStatus_Old(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = origIsTerminalStatus(swarm.SwarmStatusCompleted)
	}
}

func BenchmarkIsTerminalStatus_New(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = isTerminalStatus(swarm.SwarmStatusCompleted)
	}
}

func BenchmarkEscalateCostTier_Old(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = origEscalateCostTier(swarm.CostTierStandard)
	}
}

func BenchmarkEscalateCostTier_New(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = escalateCostTier(swarm.CostTierStandard)
	}
}

func BenchmarkIsTerminalSwarmStatus_Old(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = origIsTerminalSwarmStatus(swarm.SwarmStatusCompleted)
	}
}

func BenchmarkIsTerminalSwarmStatus_New(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = isTerminalSwarmStatus(swarm.SwarmStatusCompleted)
	}
}
