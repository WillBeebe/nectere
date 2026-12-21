package examplecard

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

func sampleCardModel(t *testing.T, isCard, isRow, expanded, hasMiniDag bool) Model {
	t.Helper()
	runs := []PromptRun{}
	run1, err := NewPromptRun("r0", false, "Inspect workspace and run ")
	if err != nil {
		t.Fatal(err)
	}
	run2, err := NewPromptRun("r1", true, "/nectere")
	if err != nil {
		t.Fatal(err)
	}
	run3, err := NewPromptRun("r2", false, " with independent verification.")
	if err != nil {
		t.Fatal(err)
	}
	runs = append(runs, run1, run2, run3)

	var edges []DagEdge
	var halos []DagHalo
	var nodes []DagNode
	if hasMiniDag {
		ed, err := NewDagEdge("e0", "M18.0,46.0 C210.0,46.0 210.0,46.0 402.0,46.0")
		if err != nil {
			t.Fatal(err)
		}
		h0, err := NewDagHalo("h0", "18.0", "46.0", "11.2", "#5dd5b0")
		if err != nil {
			t.Fatal(err)
		}
		n0, err := NewDagNode("n0", "18.0", "46.0", "5.2", "#5dd5b0")
		if err != nil {
			t.Fatal(err)
		}
		n1, err := NewDagNode("n1", "402.0", "46.0", "5.2", "#ad9aff")
		if err != nil {
			t.Fatal(err)
		}
		edges = []DagEdge{ed}
		halos = []DagHalo{h0}
		nodes = []DagNode{n0, n1}
	}

	mb0, err := NewModelBadge("b0", "physics|pro|Pro", false)
	if err != nil {
		t.Fatal(err)
	}
	mb1, err := NewModelBadge("b1", "text|flash|Flash", true)
	if err != nil {
		t.Fatal(err)
	}

	m, err := NewModel(
		"swm-example-001",
		isCard,
		isRow,
		"Verify parallel worker handoffs",
		"3/3 verified",
		true,
		"completed",
		false,
		true,
		"User Prompt · 2026-12-20 · 42s",
		"Inspect workspace and run /nectere with independent verification.",
		runs,
		true,
		expanded,
		false,
		true,
		100,
		"3 of 3 tasks verified",
		"2 layers · 1 edge",
		"2 agents · 42s",
		"2 layers, 1 edge, 2 nodes, 3/3 verified",
		hasMiniDag,
		!hasMiniDag,
		"0 0 420 92",
		"rgba(192, 132, 252, 0.34)",
		"var(--nx-node-stroke, #090c12)",
		edges,
		halos,
		nodes,
		hasMiniDag,
		412,
		86,
		"+2 more",
		[]ModelBadge{mb0, mb1},
		true,
		"+1",
		true,
		"Copy",
		"Copy prompt",
		func() string {
			if expanded {
				return "Less"
			}
			return "Expand"
		}(),
	)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestManifestAndPlanV3(t *testing.T) {
	targets, err := faribuild.LoadManifest(faribuild.ManifestName)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 1 || targets[0].ABI != "fari.html/3" {
		t.Fatalf("unexpected manifest targets: %+v", targets)
	}
	if err := faribuild.VerifyDigest(targets[0]); err != nil {
		t.Fatal(err)
	}
	if FariTarget != "go_html" || FariABI != "fari.html/3" || FariProfile != "surface-v3" {
		t.Fatalf("unexpected contract metadata: target=%s abi=%s profile=%s", FariTarget, FariABI, FariProfile)
	}
	var plan struct {
		ABI, Profile, Entry, Input, Intent string
		Machine                            struct {
			State, Update string
		}
	}
	if err := json.Unmarshal([]byte(PlanJSON()), &plan); err != nil {
		t.Fatal(err)
	}
	if plan.ABI != "fari.html/3" || plan.Profile != "surface-v3" || plan.Entry != "example_card" || plan.Machine.State != "CardState" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
}

func TestTransitionsAndDecode(t *testing.T) {
	if InitialState() != CardStateCollapsed {
		t.Fatal("initial state must be Collapsed")
	}
	next, err := Update(CardStateCollapsed, IntentToggleExpand)
	if err != nil || next != CardStateExpanded {
		t.Fatalf("Collapsed+ToggleExpand = %v, %v", next, err)
	}
	back, err := Update(CardStateExpanded, IntentToggleExpand)
	if err != nil || back != CardStateCollapsed {
		t.Fatalf("Expanded+ToggleExpand = %v, %v", back, err)
	}
	stay, err := Update(CardStateExpanded, IntentCopyPrompt)
	if err != nil || stay != CardStateExpanded {
		t.Fatalf("Expanded+CopyPrompt = %v, %v", stay, err)
	}
	if _, err := DecodeState([]byte(`{"tag":"Bogus"}`)); err == nil {
		t.Fatal("expected invalid state decode failure")
	}
	if got, err := DecodeIntent([]byte(`{"tag":"OpenGraph"}`)); err != nil || got != IntentOpenGraph {
		t.Fatalf("DecodeIntent(OpenGraph) = %v, %v", got, err)
	}
}

func TestRenderCardAndRowVariants(t *testing.T) {
	// Collapsed card with mini-DAG and model_badge slots.
	cardFrame, err := Render(sampleCardModel(t, true, false, false, true))
	if err != nil {
		t.Fatalf("Render(card): %v", err)
	}
	for _, want := range []string{
		`<article class="example-card is-fari"`,
		`data-fari-slot-mount="model_badge"`,
		`data-fari-slot-param="physics|pro|Pro"`,
		`ex-model-chip is-text`,
		`<svg class="example-mini-dag" viewBox="0 0 420 92"`,
		`class="dag-edge"`,
		`data-fari-route="visualizer_team"`,
		`data-fari-route="visualizer"`,
		`class="sr-only"`,
		`sub-swarm`,
	} {
		if !strings.Contains(cardFrame.HTML, want) {
			t.Errorf("card HTML missing %q", want)
		}
	}
	if strings.Contains(cardFrame.HTML, `example-prompt-full`) {
		t.Errorf("collapsed card should not render full prompt runs")
	}

	// Expanded row with highlighted /nectere slash run and empty mini-DAG fallback.
	rowFrame, err := Render(sampleCardModel(t, false, true, true, false))
	if err != nil {
		t.Fatalf("Render(row): %v", err)
	}
	for _, want := range []string{
		`<article class="example-card is-fari is-row"`,
		`example-prompt-full`,
		`<span class="nx-slash">/nectere</span>`,
		`Single-node / no task DAG`,
		`example-row-actions`,
	} {
		if !strings.Contains(rowFrame.HTML, want) {
			t.Errorf("row HTML missing %q", want)
		}
	}
	if len(rowFrame.Bindings) != 4 {
		t.Fatalf("expected 4 bindings in row mode (expand, graph, copy, team), got %+v", rowFrame.Bindings)
	}
}

func TestRenderExceptions(t *testing.T) {
	// Duplicate loop keys must fail closed.
	m := sampleCardModel(t, true, false, true, true)
	dupRun, err := NewPromptRun("r0", false, "duplicate")
	if err != nil {
		t.Fatal(err)
	}
	m.promptRuns = append(m.promptRuns, dupRun)
	if _, err := Render(m); err == nil {
		t.Fatal("expected duplicate prompt_runs key error")
	}

	// Invalid SVG path command must fail closed.
	m2 := sampleCardModel(t, true, false, false, true)
	badEdge, err := NewDagEdge("e0", "M0 0 <script>")
	if err != nil {
		t.Fatal(err)
	}
	m2.dagEdges = []DagEdge{badEdge}
	if _, err := Render(m2); err == nil {
		t.Fatal("expected invalid SVG path error")
	}

	// Blank accessible label must fail closed.
	m3 := sampleCardModel(t, true, false, false, false)
	m3.title = "   "
	if _, err := Render(m3); err == nil {
		t.Fatal("expected blank accessible label error")
	}
}
