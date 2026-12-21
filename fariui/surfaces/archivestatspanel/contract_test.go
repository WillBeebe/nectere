package archivestatspanel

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
	if plan.ABI != "fari.html/3" || plan.Profile != "surface-v3" || plan.Entry != "archive_stats_panel" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
}

func TestRenderStatsPanelBreakdownsAndBounds(t *testing.T) {
	raw, err := json.Marshal(map[string]any{
		"visible":          true,
		"hidden":           false,
		"panel_label":      "Archive fleet statistics",
		"show_machines":    true,
		"machines_heading": "Machines",
		"show_formats":     true,
		"formats_heading":  "Formats",
		"cards": []map[string]any{
			{"key": "swarms", "label": "Swarms", "value": "42", "has_sub": true, "sub": "Across 3 hosts"},
			{"key": "tasks", "label": "Tasks", "value": "318", "has_sub": false, "sub": "none"},
		},
		"machine_pills": []map[string]any{
			{"key": "m_ws1", "filter_value": "workstation-1", "label": "workstation-1 (24)", "aria_label": "Filter by workstation-1", "selected": true},
			{"key": "m_ws2", "filter_value": "workstation-2", "label": "workstation-2 (18)", "aria_label": "Filter by workstation-2", "selected": false},
		},
		"format_pills": []map[string]any{
			{"key": "f_nectere", "filter_value": "nectere", "label": "nectere (30)", "aria_label": "Filter by nectere", "selected": false},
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
		`class="archive-stats-panel"`,
		`class="archive-stats-grid"`,
		`class="archive-stat-card"`,
		`class="archive-stat-val tnum"`,
		`class="archive-stats-breakdown"`,
		`class="archive-pill active"`,
		`aria-pressed="true"`,
		`workstation-1 (24)`,
		`nectere (30)`,
	} {
		if !strings.Contains(frame.HTML, want) {
			t.Errorf("HTML missing %q\n%s", want, frame.HTML)
		}
	}
	if len(frame.Bindings) != 3 {
		t.Fatalf("expected 3 pill bindings, got %+v", frame.Bindings)
	}
	if v, ok := frame.Bindings[0].Intent.ToggleMachineFilterValue(); !ok || v != "workstation-1" {
		t.Errorf("unexpected machine pill intent: %+v", frame.Bindings[0].Intent)
	}
	if v, ok := frame.Bindings[2].Intent.ToggleFormatFilterValue(); !ok || v != "nectere" {
		t.Errorf("unexpected format pill intent: %+v", frame.Bindings[2].Intent)
	}

	// Share-safe hidden state omits breakdowns and adds .hidden.
	hiddenRaw, _ := json.Marshal(map[string]any{
		"visible": false, "hidden": true, "panel_label": "Fleet statistics",
		"cards": []any{}, "show_machines": false, "machines_heading": "Machines", "machine_pills": []any{},
		"show_formats": false, "formats_heading": "Formats", "format_pills": []any{},
	})
	hm, err := DecodeModel(hiddenRaw)
	if err != nil {
		t.Fatalf("DecodeModel(hidden): %v", err)
	}
	hFrame, err := Render(hm)
	if err != nil {
		t.Fatalf("Render(hidden): %v", err)
	}
	if !strings.Contains(hFrame.HTML, `class="archive-stats-panel hidden"`) || len(hFrame.Bindings) != 0 {
		t.Errorf("expected hidden panel with 0 bindings, got bindings=%d html=%s", len(hFrame.Bindings), hFrame.HTML)
	}

	// Exception: key starting with '@' fails Render.
	badKeyRaw, _ := json.Marshal(map[string]any{
		"visible": true, "hidden": false, "panel_label": "Fleet statistics",
		"cards":         []map[string]any{{"key": "@bad", "label": "Swarms", "value": "1", "has_sub": false, "sub": "none"}},
		"show_machines": false, "machines_heading": "Machines", "machine_pills": []any{},
		"show_formats": false, "formats_heading": "Formats", "format_pills": []any{},
	})
	bm, err := DecodeModel(badKeyRaw)
	if err != nil {
		t.Fatalf("DecodeModel(badKey): %v", err)
	}
	if _, err := Render(bm); err == nil {
		t.Fatal("expected '@' loop key rejection")
	}
}
