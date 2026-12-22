package archivepromptcard

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

func TestManifestAndPlan(t *testing.T) {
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
		t.Fatalf("unexpected constants: %s %s %s", FariTarget, FariABI, FariProfile)
	}
	var plan struct {
		ABI, Profile, Entry string
	}
	if err := json.Unmarshal([]byte(PlanJSON()), &plan); err != nil {
		t.Fatal(err)
	}
	if plan.ABI != "fari.html/3" || plan.Profile != "surface-v3" || plan.Entry != "archive_prompt_card" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
}

func TestRenderPromptCardDisclosureAndErrors(t *testing.T) {
	raw, err := json.Marshal(map[string]any{
		"visible":           true,
		"hidden":            false,
		"card_label":        "Prompt overview",
		"eyebrow":           "Prompt",
		"has_swarm_title":   true,
		"swarm_title":       "Migrate archive UI to Fari 4",
		"can_copy":          true,
		"copy_label":        "Copy prompt",
		"can_expand":        true,
		"expanded":          true,
		"expand_label":      "Collapse height",
		"collapsed":         false,
		"collapse_label":    "Hide",
		"has_parent":        true,
		"parent_label":      "Parent swarm",
		"parent_swarm_id":   "swm-parent-01",
		"parent_params":     map[string]any{"swarm": "swm-parent-01"},
		"show_body":         true,
		"show_empty_prompt": false,
		"empty_prompt_hint": "No prompt recorded",
		"has_goal_spec":     true,
		"goal_open":         true,
		"goal_summary":      "Goal specification",
		"prompt_chunks": []map[string]any{
			{"key": "p0", "content": "Build all archive surfaces using surface-v3."},
		},
		"followups": []map[string]any{
			{"key": "f0", "kind_label": "Follow-up", "body": "Ensure public-repo hygiene passes."},
		},
		"goal_chunks": []map[string]any{
			{"key": "g0", "content": `{"goal":"complete"}`},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	m, err := DecodeModel(raw)
	if err != nil {
		t.Fatalf("DecodeModel: %v", err)
	}
	frame, err := Render(m)
	if err != nil {
		t.Fatalf("Render: %v", err)
	}
	for _, want := range []string{
		`class="archive-prompt-card expanded"`,
		`data-fari-route="visualizer"`,
		`<pre class="archive-prompt-text">Build all archive surfaces using surface-v3.</pre>`,
		`class="archive-prompt-followup"`,
		`<details class="archive-prompt-goal-details" aria-label="Goal specification" open=""`,
		`<summary>Goal specification</summary>`,
	} {
		if !strings.Contains(frame.HTML, want) {
			t.Errorf("HTML missing %q\n%s", want, frame.HTML)
		}
	}
	// Parent link + Copy + Expand + Collapse + GoalSpec toggle = 5 bindings.
	if len(frame.Bindings) != 5 {
		t.Fatalf("expected 5 bindings, got %+v", frame.Bindings)
	}
	if pid, ok := frame.Bindings[0].Intent.OpenParentSwarmId(); !ok || pid != "swm-parent-01" {
		t.Errorf("unexpected parent link intent: %+v", frame.Bindings[0].Intent)
	}
	if frame.Bindings[4].Intent.Tag() != IntentTagToggleGoal {
		t.Errorf("expected ToggleGoal binding, got %+v", frame.Bindings[4])
	}

	// Collapsed state omits body and disclosure bindings.
	colRaw, _ := json.Marshal(map[string]any{
		"visible": true, "hidden": false, "card_label": "Prompt overview", "eyebrow": "Prompt",
		"has_swarm_title": false, "swarm_title": "Unused", "can_copy": true, "copy_label": "Copy",
		"can_expand": false, "expanded": false, "expand_label": "Expand", "collapsed": true, "collapse_label": "Show",
		"has_parent": false, "parent_label": "Parent", "parent_swarm_id": "swm-p", "parent_params": map[string]any{"swarm": "swm-p"},
		"show_body": false, "prompt_chunks": []any{}, "show_empty_prompt": false, "empty_prompt_hint": "None",
		"followups": []any{}, "has_goal_spec": true, "goal_open": false, "goal_summary": "Goal", "goal_chunks": []any{},
	})
	cm, err := DecodeModel(colRaw)
	if err != nil {
		t.Fatalf("DecodeModel(collapsed): %v", err)
	}
	cFrame, err := Render(cm)
	if err != nil {
		t.Fatalf("Render(collapsed): %v", err)
	}
	if strings.Contains(cFrame.HTML, `archive-prompt-body`) {
		t.Errorf("collapsed prompt card must omit body: %s", cFrame.HTML)
	}

	// Exception: duplicate prompt_chunks key rejected on Render.
	dupRaw, _ := json.Marshal(map[string]any{
		"visible": true, "hidden": false, "card_label": "Prompt overview", "eyebrow": "Prompt",
		"has_swarm_title": false, "swarm_title": "Unused", "can_copy": false, "copy_label": "Copy",
		"can_expand": false, "expanded": false, "expand_label": "Expand", "collapsed": false, "collapse_label": "Hide",
		"has_parent": false, "parent_label": "Parent", "parent_swarm_id": "swm-p", "parent_params": map[string]any{"swarm": "swm-p"},
		"show_body": true,
		"prompt_chunks": []map[string]any{
			{"key": "same", "content": "one"},
			{"key": "same", "content": "two"},
		},
		"show_empty_prompt": false, "empty_prompt_hint": "None", "followups": []any{},
		"has_goal_spec": false, "goal_open": false, "goal_summary": "Goal", "goal_chunks": []any{},
	})
	dm, err := DecodeModel(dupRaw)
	if err != nil {
		t.Fatalf("DecodeModel(dup): %v", err)
	}
	if _, err := Render(dm); err == nil {
		t.Fatal("expected duplicate chunk key rejection")
	}
}
