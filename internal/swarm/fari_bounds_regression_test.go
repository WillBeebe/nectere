package swarm

import (
	"fmt"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestPlanLintWidthNoTruncationAndNoStepOverflow(t *testing.T) {
	// 1) 200-node chain DAG: must report all 200 layers (no silent 128 truncation).
	bctx := jevBatchContext{allDeps: make(map[string][]string, 200)}
	tasks := make([]jevTaskCreateItem, 200)
	for i := 0; i < 200; i++ {
		name := fmt.Sprintf("t%03d", i)
		tasks[i] = jevTaskCreateItem{name: name}
		if i > 0 {
			bctx.allDeps[name] = []string{fmt.Sprintf("t%03d", i-1)}
		}
	}
	res := AnalyzeDAGWidthAndBottlenecks(bctx, tasks)
	if res.HasCycle || len(res.LayerWidths) != 200 {
		t.Fatalf("expected 200 non-truncated layers, got hasCycle=%v len=%d", res.HasCycle, len(res.LayerWidths))
	}

	// 2) Dense 25-node x 300-edge DAG (previously blew 131072 step budget on ~20x200).
	dense := jevBatchContext{allDeps: make(map[string][]string, 25)}
	denseTasks := make([]jevTaskCreateItem, 25)
	for i := 0; i < 25; i++ {
		name := fmt.Sprintf("d%02d", i)
		denseTasks[i] = jevTaskCreateItem{name: name}
		for j := 0; j < i; j++ {
			dense.allDeps[name] = append(dense.allDeps[name], fmt.Sprintf("d%02d", j))
		}
	}
	dres := AnalyzeDAGWidthAndBottlenecks(dense, denseTasks)
	if dres.HasCycle || len(dres.LayerWidths) != 25 {
		t.Fatalf("expected 25 layers on dense DAG, got hasCycle=%v len=%d", dres.HasCycle, len(dres.LayerWidths))
	}

	// 3) >256-node DAG (fallback path, zero panic, exact 280 layers).
	big := jevBatchContext{allDeps: make(map[string][]string, 280)}
	bigTasks := make([]jevTaskCreateItem, 280)
	for i := 0; i < 280; i++ {
		name := fmt.Sprintf("b%03d", i)
		bigTasks[i] = jevTaskCreateItem{name: name}
		if i > 0 {
			big.allDeps[name] = []string{fmt.Sprintf("b%03d", i-1)}
		}
	}
	bres := AnalyzeDAGWidthAndBottlenecks(big, bigTasks)
	if bres.HasCycle || len(bres.LayerWidths) != 280 {
		t.Fatalf("expected 280 layers on >256-node DAG, got hasCycle=%v len=%d", bres.HasCycle, len(bres.LayerWidths))
	}
}

func TestAccordGuardsLargeSlicesAndInvalidUTF8(t *testing.T) {
	participants := make([]string, 300)
	reviewers := make([]string, 300)
	artifacts := make([]nex.TaskArtifact, 300)
	for i := 0; i < 300; i++ {
		participants[i] = fmt.Sprintf("@member-%03d", i)
		reviewers[i] = fmt.Sprintf("@verifier-%03d", i)
		artifacts[i] = nex.TaskArtifact{Slot: fmt.Sprintf("slot-%03d", i), Digest: strings.Repeat("a", 64)}
	}
	participants[299] = "@member-\xff-" + strings.Repeat("é", 80)

	ev := []nex.VerifiedEvidenceFact{{
		EvidenceID:         "ev-large",
		Outcome:            "completed",
		ProtocolPhase:      "complete",
		ReviewingWitnesses: reviewers,
		Participants:       participants,
		Artifacts:          artifacts,
		Generation:         2,
	}}
	opts := []nex.AccordOption{{
		ID: "opt-pass",
		Guard: nex.OptionGuard{
			AllOf: []nex.EvidencePredicate{
				{EvidenceID: "ev-large", Op: "participant_present", ActorID: participants[299]},
				{EvidenceID: "ev-large", Op: "witness_approved", ActorID: "@verifier-299"},
				{EvidenceID: "ev-large", Op: "artifact_slot", Outcomes: []nex.TaskOutcome{"completed"}, Slot: "slot-299"},
			},
		},
	}, {
		ID: "opt-miss",
		Guard: nex.OptionGuard{
			AllOf: []nex.EvidencePredicate{
				{EvidenceID: "ev-large", Op: "participant_present", ActorID: "@not-present"},
			},
		},
	}}
	statuses := evaluateOptionGuardsFromOptionsAndFacts(opts, ev)
	if len(statuses) != 2 || !statuses[0].Passed || statuses[1].Passed {
		t.Fatalf("unexpected guard statuses: %+v", statuses)
	}
}

func TestSwarmUnicodeLowerExpansionAndLargePoolOverlap(t *testing.T) {
	// Turkish dotted I expands 2B -> 3B under strings.ToLower; must not panic Utf8<0,1024>.
	bigI := strings.Repeat("İ", 512)
	out := annotateOutcomeTrafficSource(decisions.Outcome{Notes: bigI}, "live")
	if out.Notes == "" {
		t.Fatalf("expected non-empty annotated notes")
	}

	// PoolOverlap with >64 arms must not panic Seq<0,64>.
	armA := make(map[string]float64, 80)
	armB := make(map[string]float64, 80)
	for i := 0; i < 80; i++ {
		k := fmt.Sprintf("arm-%02d", i)
		armA[k] = 0.01
		armB[k] = 0.01
	}
	snap := CongestionSnapshot{
		Available: true,
		ByEnum: map[string]PoolCongestion{
			"A": {ArmWeights: armA},
			"B": {ArmWeights: armB},
		},
	}
	if ov := snap.PoolOverlap("A", "", "B", ""); ov < 0.79 || ov > 0.81 {
		t.Fatalf("expected ~0.80 overlap for 80 arms, got %f", ov)
	}
}
