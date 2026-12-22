package tasklinks

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

func TestTaskLinks(t *testing.T) {
	a, err := NewLink("compile", "Compile & build", true, false)
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewLink("review_api", "Review API", false, true)
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewModel([]Link{a, b})
	if err != nil {
		t.Fatal(err)
	}
	f, err := Render(m)
	if err != nil {
		t.Fatal(err)
	}
	want := `<div role="group" class="task-links" aria-label="Related tasks"><button type="button" class="task-link is-done" aria-label="Compile &amp; build" data-fari-slot="0">Compile &amp; build</button><button type="button" class="task-link is-active" aria-label="Review API" data-fari-slot="1">Review API</button></div>`
	if f.HTML != want {
		t.Errorf("HTML = %s", f.HTML)
	}
	if len(f.Bindings) != 2 {
		t.Fatalf("bindings: %+v", f.Bindings)
	}
	for i, key := range []string{"compile", "review_api"} {
		binding := f.Bindings[i]
		payload, ok := binding.Intent.OpenTaskKey()
		if binding.Slot != uint16(i) || binding.Key != key || !ok || payload != key {
			t.Errorf("binding %d: %+v", i, binding)
		}
		raw, err := json.Marshal(binding.Intent)
		if err != nil || string(raw) != `{"key":"`+key+`","tag":"OpenTask"}` {
			t.Errorf("intent = %s, %v", raw, err)
		}
	}
	duplicate, _ := NewModel([]Link{a, a})
	if out, err := Render(duplicate); err == nil || out.HTML != "" || len(out.Bindings) != 0 {
		t.Fatalf("duplicate key: %+v %v", out, err)
	}
	if _, err := NewLink("", "A", false, false); err == nil {
		t.Error("empty key accepted")
	}
	if _, err := NewLink("café", "A", false, false); err == nil {
		t.Error("non-ASCII key accepted")
	}
	if _, err := NewLink("x", "", false, false); err == nil {
		t.Error("empty label accepted")
	}
	if _, err := NewModel(make([]Link, 33)); err == nil {
		t.Error("oversized window accepted")
	}
	empty, err := NewModel(nil)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := Render(empty)
	if err != nil || len(frame.Bindings) != 0 || !strings.Contains(frame.HTML, `aria-label="Related tasks"`) {
		t.Fatalf("empty: %+v %v", frame, err)
	}
}

func TestManifestAndPlan(t *testing.T) {
	targets, err := faribuild.LoadManifest(faribuild.ManifestName)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 1 {
		t.Fatalf("targets: %d", len(targets))
	}
	if err := faribuild.VerifyDigest(targets[0]); err != nil {
		t.Fatal(err)
	}
	var plan struct {
		ABI, Entry, Input, Intent string
		Types                     map[string]json.RawMessage
	}
	if err := json.Unmarshal([]byte(PlanJSON()), &plan); err != nil {
		t.Fatal(err)
	}
	if plan.ABI != "fari.html/1" || plan.Entry != "task_links" || plan.Input != "Model" || plan.Intent != "Intent" {
		t.Fatalf("plan: %+v", plan)
	}
	for _, name := range []string{"Key", "Link", "Model", "Intent"} {
		if len(plan.Types[name]) == 0 {
			t.Errorf("missing type %s", name)
		}
	}
}
