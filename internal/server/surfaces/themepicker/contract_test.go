package themepicker

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

func TestTransitions(t *testing.T) {
	states := []Filter{FilterAurora, FilterClassic}
	events := []Intent{IntentChooseAurora, IntentChooseClassic}
	if InitialState() != FilterAurora {
		t.Fatal("initial state must be Aurora")
	}
	for _, state := range states {
		for i, event := range events {
			got, err := Update(state, event)
			if err != nil || got != states[i] {
				t.Errorf("Update(%v, %v) = %v, %v", state, event, got, err)
			}
		}
	}
	if _, err := Update(0, events[0]); err == nil {
		t.Error("accepted invalid state")
	}
	if _, err := Update(states[0], 0); err == nil {
		t.Error("accepted invalid intent")
	}
	for i, name := range []string{"Aurora", "Classic"} {
		got, err := DecodeIntent([]byte(fmt.Sprintf(`{"tag":%q}`, "Choose"+name)))
		if err != nil || got != events[i] {
			t.Errorf("decode %s: %v, %v", name, got, err)
		}
	}
	if _, err := DecodeIntent([]byte(`{"tag":"ChooseAurora","extra":1}`)); err == nil {
		t.Error("accepted intent payload")
	}
}
func TestRender(t *testing.T) {
	labels := []string{"Aurora", "Classic"}
	intents := []Intent{IntentChooseAurora, IntentChooseClassic}
	for mask := 0; mask < 4; mask++ {
		model, err := NewModel(mask&1 != 0, mask&2 != 0)
		if err != nil {
			t.Fatal(err)
		}
		frame, err := Render(model)
		if err != nil {
			t.Fatal(err)
		}
		var want strings.Builder
		want.WriteString(`<div role="group" class="segmented" aria-label="Dashboard theme">`)
		for i, label := range labels {
			active := mask&(1<<i) != 0
			class := "seg-btn"
			if active {
				class += " active"
			}
			fmt.Fprintf(&want, `<button type="button" class="%s" aria-label="%s" aria-pressed="%t" data-fari-slot="%d">%s</button>`, class, label, active, i, label)
		}
		want.WriteString(`</div>`)
		if frame.HTML != want.String() {
			t.Errorf("mask %d: HTML = %s; want %s", mask, frame.HTML, want.String())
		}
		if len(frame.Bindings) != len(intents) {
			t.Fatalf("bindings: %+v", frame.Bindings)
		}
		for i, b := range frame.Bindings {
			if b.Slot != uint16(i) || b.Key != fmt.Sprintf("@%d", i+1) || b.Intent != intents[i] {
				t.Errorf("binding %d: %+v", i, b)
			}
		}
	}
}
func TestManifestAndPlan(t *testing.T) {
	targets, err := faribuild.LoadManifest(faribuild.ManifestName)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 1 {
		t.Fatalf("got %d targets", len(targets))
	}
	if err := faribuild.VerifyDigest(targets[0]); err != nil {
		t.Fatal(err)
	}
	var plan struct {
		ABI, Entry, Input, Intent string
		Machine                   struct {
			State, Update string
			Initial       map[string]any
		}
		Types map[string]json.RawMessage
	}
	if err := json.Unmarshal([]byte(PlanJSON()), &plan); err != nil {
		t.Fatal(err)
	}
	if plan.ABI != "fari.html/2" || plan.Entry != "theme_picker" || plan.Input != "Model" || plan.Intent != "Intent" || plan.Machine.State != "Filter" || plan.Machine.Update != "update" || !reflect.DeepEqual(plan.Machine.Initial, map[string]any{"tag": "Aurora"}) {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	var model []json.RawMessage
	if err := json.Unmarshal(plan.Types["Model"], &model); err != nil || len(model) != 2 {
		t.Fatalf("model type: %s", plan.Types["Model"])
	}
	var fields map[string]string
	if err := json.Unmarshal(model[1], &fields); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fields, map[string]string{"aurora": "Bool", "classic": "Bool"}) {
		t.Fatalf("model fields: %v", fields)
	}
}
