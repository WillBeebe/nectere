package collaboration

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestSteeringReceiptFencesAndDetachedProjection(t *testing.T) {
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatal(err)
	}
	authorities := []nex.SteerAuthority{{Key: pub, MaxLayer: 5}}
	layer := 3
	prepared, err := PrepareSteer(SteerRequest{
		Layer: &layer, Content: "verify the task's evidence",
		Selector: &SteerSelectorInput{Roles: []string{model.RoleWorker}},
	}, "set", "coordinator", model.RoleCoordinator, 4, nil)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := nex.SignSteerDirective(id, prepared.Directive)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	stale := &model.SwarmSnapshot{SteeringEpoch: 5}
	if _, err := ApplySteer(stale, prepared, signed, authorities, "coordinator", now); err == nil || len(stale.SteeringDirectives) != 0 {
		t.Fatal("a receipt from the preceding epoch changed the snapshot")
	}
	changed := prepared.Directive
	changed.Priority++
	other, err := nex.SignSteerDirective(id, changed)
	if err != nil {
		t.Fatal(err)
	}
	st := &model.SwarmSnapshot{SteeringEpoch: 4}
	if _, err := ApplySteer(st, prepared, other, authorities, "coordinator", now); err == nil || st.SteeringEpoch != 4 {
		t.Fatal("a valid signature on a different directive passed the command fence")
	}
	result, err := ApplySteer(st, prepared, signed, authorities, "coordinator", now)
	if err != nil {
		t.Fatal(err)
	}
	signed.Signature[0] ^= 1
	signed.Directive.Selector.Roles[0] = "changed input"
	result.Signed.Signature[0] ^= 1
	result.Signed.Directive.Selector.Roles[0] = "changed result"
	stored := st.SteeringDirectives[0]
	if stored.Signed.Directive.Selector.Roles[0] != model.RoleWorker {
		t.Fatal("receipt or response aliases the authoritative selector")
	}
	if err := nex.VerifySteerDirective(stored.Signed, authorities, st.Height, []byte(stored.Content)); err != nil {
		t.Fatalf("receipt or response corrupted the stored signature: %v", err)
	}
}
