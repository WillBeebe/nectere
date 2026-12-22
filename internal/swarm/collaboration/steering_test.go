package collaboration

import (
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
	"testing"
)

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
}
