package tasksteps

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

func TestTaskStepsFixture(t *testing.T) {
	targets, err := faribuild.LoadManifest(faribuild.ManifestName)
	if err != nil {
		t.Fatal(err)
	}
	if err := faribuild.VerifyDigest(targets[0]); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("../../../../docs/plans/fari-ui/contract.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Input    json.RawMessage
		Expected any
		Plan     map[string]any
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	check := func(what string, b []byte, want any) {
		t.Helper()
		var got any
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s differs from contract.json\n%s", what, b)
		}
	}
	// The original fixture continues to exercise view-only plans in the
	// browser. Pin exactly what the state machine adds to the same view.
	fixture.Plan["abi"] = "fari.html/2"
	types := fixture.Plan["types"].(map[string]any)
	types["Intent"].([]any)[1].(map[string]any)["ClearSelection"] = map[string]any{}
	types["Selection"] = []any{"choice", map[string]any{
		"Empty": map[string]any{}, "Selected": map[string]any{"id": "Key"},
	}}
	empty := []any{"make", "Empty", map[string]any{}}
	id := []any{"get", "event.id"}
	pick := []any{"make", "Selected", map[string]any{"id": id}}
	fixture.Plan["machine"] = map[string]any{
		"state": "Selection", "update": "update", "initial": map[string]any{"tag": "Empty"},
		"cases": map[string]any{
			"Empty": map[string]any{"ClearSelection": empty, "ToggleTask": pick},
			"Selected": map[string]any{"ClearSelection": empty,
				"ToggleTask": []any{"ifEq", []any{"get", "state.id"}, id, empty, pick}},
		},
	}
	check("plan", []byte(PlanJSON()), fixture.Plan)
	m, err := DecodeModel(fixture.Input)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := Render(m)
	if err != nil {
		t.Fatal(err)
	}
	got, err := json.Marshal(frame)
	if err != nil {
		t.Fatal(err)
	}
	check("rendered fragment and intents", got, fixture.Expected)
	duplicate, err := NewSteps(50, StyleHatch, []Segment{m.Segments()[0], m.Segments()[0]})
	if err != nil {
		t.Fatal(err)
	}
	if out, err := Render(duplicate); err == nil || out.HTML != "" || len(out.Bindings) > 0 {
		t.Fatalf("duplicate key yielded %+v, %v", out, err)
	}
}
