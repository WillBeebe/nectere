package collaboration

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestSteeringComposer_ShadowedPri100AndLayerBudgetTelemetry(t *testing.T) {
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatal(err)
	}
	authorities := []nex.SteerAuthority{{Key: pub, MaxLayer: 5}}
	c := NewSteeringComposer()
	sign := func(epoch uint64, req SteerRequest) PersistedSteerDirective {
		t.Helper()
		p, err := PrepareSteer(req, "set", "coordinator", model.RoleCoordinator, epoch, nil)
		if err != nil {
			t.Fatal(err)
		}
		s, err := nex.SignSteerDirective(id, p.Directive)
		if err != nil {
			t.Fatal(err)
		}
		return PersistedSteerDirective{Signed: s, Content: p.Content, Author: "coordinator"}
	}

	layer2 := 2
	// Three pri=100 op=replace directives plus one pri=50 op=append on L2:
	// deterministic Nexum composition keeps only the winning replace and drops the rest.
	dirs := []PersistedSteerDirective{
		sign(0, SteerRequest{DirectiveID: "d1-pri100", Layer: &layer2, Op: nex.SteerReplace, Priority: 100, Content: "First pri=100 rule."}),
		sign(1, SteerRequest{DirectiveID: "d2-pri100", Layer: &layer2, Op: nex.SteerReplace, Priority: 100, Content: "Second pri=100 rule."}),
		sign(2, SteerRequest{DirectiveID: "d3-pri100", Layer: &layer2, Op: nex.SteerReplace, Priority: 100, Content: "Third pri=100 rule."}),
		sign(3, SteerRequest{DirectiveID: "d4-app50", Layer: &layer2, Op: nex.SteerAppend, Priority: 50, Content: "Lower append rule."}),
	}
	facts := SteeringFacts{SwarmID: "swm-steer-tel", Height: 1, Epoch: 4, Directives: dirs, Authorities: authorities}
	prof := nex.AgentProfile{AgentID: "w1", Role: model.RoleWorker}
	rep := c.ComposeReport(facts, "l0", "hash", prof)
	if len(rep.Layers) != 1 || rep.Layers[0].DirectiveID != "d1-pri100" {
		t.Fatalf("expected deterministic winning replace d1-pri100, got %+v", rep.Layers)
	}
	if rep.Telemetry == nil || rep.Telemetry.ShadowedCount != 3 || rep.Telemetry.HighPriorityShadowed != 2 {
		t.Fatalf("expected ShadowedCount=3 HighPriorityShadowed=2, got %+v", rep.Telemetry)
	}
	if len(rep.Telemetry.LayerStats) != 1 || rep.Telemetry.LayerStats[0].Layer != 2 || rep.Telemetry.LayerStats[0].Bytes == 0 || rep.Telemetry.LayerStats[0].ShadowedCount != 3 {
		t.Fatalf("unexpected LayerStats: %+v", rep.Telemetry.LayerStats)
	}
	joined := strings.Join(rep.Warnings, "\n")
	if !strings.Contains(joined, "d2-pri100") || !strings.Contains(joined, "d3-pri100") || !strings.Contains(joined, "HIGH-PRIORITY STEERING DROPPED") {
		t.Fatalf("expected loud warnings mentioning d2-pri100 and d3-pri100, got:\n%s", joined)
	}

	// Cache hit must return cloned telemetry & warnings too.
	repCached := c.ComposeReport(facts, "l0", "hash", prof)
	if repCached.Telemetry == nil || repCached.Telemetry.ShadowedCount != 3 || len(repCached.Warnings) != len(rep.Warnings) {
		t.Fatalf("cache hit dropped telemetry/warnings: %+v warnings=%v", repCached.Telemetry, repCached.Warnings)
	}

	// Oversized directive triggers soft byte budget warning without silent dropping.
	layer3 := 3
	bigDirs := []PersistedSteerDirective{
		sign(0, SteerRequest{DirectiveID: "d-big", Layer: &layer3, Op: nex.SteerAppend, Priority: 100, Content: strings.Repeat("x", DefaultSteeringSoftBudgetBytes+64)}),
	}
	repBig := c.ComposeReport(SteeringFacts{SwarmID: "swm-steer-big", Height: 1, Epoch: 1, Directives: bigDirs, Authorities: authorities}, "l0", "hash", prof)
	if len(repBig.Layers) != 1 || repBig.Telemetry == nil || !repBig.Telemetry.OverByteBudget {
		t.Fatalf("expected OverByteBudget=true with directive kept verbatim, got tel=%+v layers=%d", repBig.Telemetry, len(repBig.Layers))
	}
	if !strings.Contains(strings.Join(repBig.Warnings, "\n"), "STEERING BUDGET WARNING") {
		t.Fatalf("expected STEERING BUDGET WARNING, got %v", repBig.Warnings)
	}
}

func TestSteeringCacheOwnsSelectors(t *testing.T) {
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatal(err)
	}
	layer := 3
	p, err := PrepareSteer(SteerRequest{Layer: &layer, Content: "worker only", Selector: &SteerSelectorInput{Roles: []string{"worker"}}}, "set", "coordinator", model.RoleCoordinator, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := nex.SignSteerDirective(id, p.Directive)
	if err != nil {
		t.Fatal(err)
	}
	dirs := []PersistedSteerDirective{{Signed: signed, Content: p.Content}}
	original := model.ClonePersistedSteerDirectives(dirs)
	facts := SteeringFacts{SwarmID: "review", Epoch: 1, Directives: dirs, Authorities: []nex.SteerAuthority{{Key: pub, MaxLayer: 5}}}
	c := NewSteeringComposer()
	_, layers, _ := c.Compose(facts, "l0", "hash", nex.AgentProfile{AgentID: "first", Role: "worker"})
	if len(layers) != 1 {
		t.Fatalf("setup layers=%v", layers)
	}
	dirs[0].Signed.Directive.Selector.Roles[0] = "operator"
	facts.Directives = original
	_, layers, _ = c.Compose(facts, "l0", "hash", nex.AgentProfile{AgentID: "second", Role: "operator"})
	if len(layers) != 0 {
		t.Fatalf("caller mutated retained selector; cached operator received worker-only signed directive: %+v", layers)
	}

	// Non-replace drop reasons must not emit op="replace" remediation advice.
	sigWarn := FormatSteerTelemetryWarning(SteerShadowedDirective{
		DirectiveID:  "bad-sig",
		Layer:        2,
		Op:           nex.SteerAppend,
		Priority:     100,
		HighPriority: true,
		Reason:       "invalid_signature",
	})
	if strings.Contains(sigWarn, "multiple op=") || !strings.Contains(sigWarn, "signature") {
		t.Fatalf("unexpected invalid_signature warning wording: %q", sigWarn)
	}
}
