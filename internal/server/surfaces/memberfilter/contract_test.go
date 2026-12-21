package memberfilter

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

func TestTransitions(t *testing.T) {
	states := []Filter{FilterAll, FilterWorking}
	events := []Intent{IntentPickAll, IntentPickWorking}
	if InitialState() != FilterAll {
		t.Fatal("initial state must be All")
	}
	for _, state := range states {
		for i, event := range events {
			got, err := Update(state, event)
			if err != nil || got != states[i] {
				t.Errorf("Update(%v, %v) = %v, %v; want %v", state, event, got, err, states[i])
			}
		}
	}
	if _, err := Update(0, events[0]); err == nil {
		t.Error("accepted invalid state")
	}
	if _, err := Update(states[0], 0); err == nil {
		t.Error("accepted invalid intent")
	}
	for i, name := range []string{"All", "Working"} {
		intent, err := DecodeIntent([]byte(fmt.Sprintf(`{"tag":%q}`, "Pick"+name)))
		if err != nil || intent != events[i] {
			t.Errorf("decode %s: %v, %v", name, intent, err)
		}
	}
	if _, err := DecodeIntent([]byte(`{"tag":"PickAll","extra":1}`)); err == nil {
		t.Error("accepted intent payload")
	}
}

func TestRender(t *testing.T) {
	labels := []string{"All (12)", "Working (4)"}
	intents := []Intent{IntentPickAll, IntentPickWorking}
	for mask := 0; mask < 1<<len(labels); mask++ {
		model, err := NewModel(mask&1 != 0, mask&2 != 0, labels[0], labels[1])
		if err != nil {
			t.Fatal(err)
		}
		frame, err := Render(model)
		if err != nil {
			t.Fatal(err)
		}
		var want strings.Builder
		want.WriteString(`<div role="group" class="segmented" aria-label="Member state filter">`)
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
			t.Fatalf("mask %d: bindings = %+v", mask, frame.Bindings)
		}
		for i, binding := range frame.Bindings {
			if binding.Slot != uint16(i) || binding.Key != fmt.Sprintf("@%d", i+1) || binding.Intent != intents[i] {
				t.Errorf("binding %d: %+v", i, binding)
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
	if plan.ABI != "fari.html/2" || plan.Entry != "member_filter" || plan.Input != "Model" || plan.Intent != "Intent" || plan.Machine.State != "Filter" || plan.Machine.Update != "update" || !reflect.DeepEqual(plan.Machine.Initial, map[string]any{"tag": "All"}) {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	var model []json.RawMessage
	if err := json.Unmarshal(plan.Types["Model"], &model); err != nil || len(model) != 2 {
		t.Fatalf("model type: %s", plan.Types["Model"])
	}
	var fields map[string]any
	if err := json.Unmarshal(model[1], &fields); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fields, map[string]any{"all": "Bool", "working": "Bool", "allLabel": []any{"utf8", float64(1), float64(64)}, "workingLabel": []any{"utf8", float64(1), float64(64)}}) {
		t.Fatalf("model fields: %v", fields)
	}
}

func TestLabelValidationAndEscaping(t *testing.T) {
	if _, err := NewModel(true, false, "", "Working"); err == nil {
		t.Error("accepted empty label")
	}
	if _, err := NewModel(true, false, "All", strings.Repeat("x", 65)); err == nil {
		t.Error("accepted oversized label")
	}
	model, err := NewModel(true, false, "All <12>", "Working & ready")
	if err != nil {
		t.Fatal(err)
	}
	frame, err := Render(model)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(frame.HTML, `aria-label="All &lt;12&gt;"`) || !strings.Contains(frame.HTML, `>All &lt;12&gt;</button>`) || !strings.Contains(frame.HTML, `>Working &amp; ready</button>`) {
		t.Fatal(frame.HTML)
	}
}
