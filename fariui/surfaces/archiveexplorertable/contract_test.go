package archiveexplorertable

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
	if plan.ABI != "fari.html/3" || plan.Profile != "surface-v3" || plan.Entry != "archive_explorer_table" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
}

func sampleTableModel(withRows bool) ([]byte, error) {
	runs := []map[string]any{}
	if withRows {
		runs = []map[string]any{
			{
				"key":                  "swm-001",
				"title":                "Fari 4 Surface Audit",
				"open_aria":            "Open Fari 4 Surface Audit in visualizer",
				"has_subtitle":         true,
				"subtitle":             "swm-001",
				"vis_params":           map[string]any{"swarm": "swm-001"},
				"machine":              "host-alpha",
				"format_label":         "nectere",
				"status_label":         "completed",
				"is_ok":                true,
				"is_info":              false,
				"is_warn":              false,
				"tasks_label":          "14 / 14",
				"updated_label":        "2026-12-20 09:00",
				"can_view_artifacts":   true,
				"artifacts_label":      "Artifacts",
				"artifacts_aria":       "View artifacts for swm-001",
				"can_view_transcripts": false,
				"transcripts_label":    "Transcripts",
				"transcripts_aria":     "View transcripts for swm-001",
			},
			{
				"key":                  "swm-002",
				"title":                "Static Export Run",
				"open_aria":            "Open Static Export Run in visualizer",
				"has_subtitle":         false,
				"subtitle":             "",
				"vis_params":           map[string]any{"swarm": "swm-002"},
				"machine":              "host-beta",
				"format_label":         "codex",
				"status_label":         "running",
				"is_ok":                false,
				"is_info":              true,
				"is_warn":              false,
				"tasks_label":          "3 / 5",
				"updated_label":        "2026-12-20 08:45",
				"can_view_artifacts":   false,
				"artifacts_label":      "Artifacts",
				"artifacts_aria":       "View artifacts for swm-002",
				"can_view_transcripts": true,
				"transcripts_label":    "Transcripts",
				"transcripts_aria":     "View transcripts for swm-002",
			},
		}
	}
	return json.Marshal(map[string]any{
		"table_label":       "Swarm archive runs",
		"loading":           false,
		"loading_label":     "Loading runs...",
		"has_error":         false,
		"error_message":     "Error loading runs",
		"retry_label":       "Retry",
		"empty":             !withRows,
		"empty_label":       "No archived swarms match filters.",
		"can_reset_filters": !withRows,
		"reset_label":       "Reset filters",
		"col_name":          "Run / Swarm",
		"col_machine":       "Machine",
		"col_format":        "Format",
		"col_status":        "Status",
		"col_tasks":         "Tasks",
		"col_updated":       "Updated",
		"col_actions":       "Actions",
		"sort_name":         "None",
		"sort_machine":      "None",
		"sort_format":       "None",
		"sort_status":       "None",
		"sort_tasks":        "None",
		"sort_updated":      "Descending",
		"open_btn_label":    "Open",
		"runs":              runs,
		"show_pager":        withRows,
		"pager_summary":     "Showing 1-2 of 2",
		"has_prev":          false,
		"prev_label":        "Prev",
		"has_next":          true,
		"next_label":        "Next",
	})
}

func TestRenderSortableTableRowsAndStates(t *testing.T) {
	raw, err := sampleTableModel(true)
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
		`<table class="archive-table" aria-label="Swarm archive runs">`,
		`<th scope="col" aria-sort="none"`,
		`<th scope="col" aria-sort="descending"`,
		`<th scope="col">Actions</th>`,
		`data-fari-route="visualizer"`,
		`View artifacts for swm-001`,
		`View transcripts for swm-002`,
		`Showing 1-2 of 2`,
	} {
		if !strings.Contains(frame.HTML, want) {
			t.Errorf("HTML missing %q", want)
		}
	}
	if strings.Contains(frame.HTML, `View transcripts for swm-001`) {
		t.Errorf("row 1 unexpectedly rendered transcripts button")
	}
	// 6 sort headers + 3*2 row actions + NextPage = 13 bindings.
	if len(frame.Bindings) != 13 {
		t.Fatalf("expected 13 bindings, got %d: %+v", len(frame.Bindings), frame.Bindings)
	}
	if col, ok := frame.Bindings[5].Intent.SortByColumn(); !ok || col != SortKeyUpdated {
		t.Errorf("expected SortBy(Updated), got %+v", frame.Bindings[5].Intent)
	}

	// Empty state renders reset button instead of table.
	emptyRaw, err := sampleTableModel(false)
	if err != nil {
		t.Fatal(err)
	}
	em, err := DecodeModel(emptyRaw)
	if err != nil {
		t.Fatalf("DecodeModel(empty): %v", err)
	}
	eFrame, err := Render(em)
	if err != nil {
		t.Fatalf("Render(empty): %v", err)
	}
	if strings.Contains(eFrame.HTML, `<table`) || !strings.Contains(eFrame.HTML, `Reset filters`) {
		t.Errorf("unexpected empty table HTML: %s", eFrame.HTML)
	}
	if len(eFrame.Bindings) != 1 || eFrame.Bindings[0].Intent.Tag() != IntentTagResetFilters {
		t.Fatalf("expected single ResetFilters binding, got %+v", eFrame.Bindings)
	}

	// Exception: invalid SortDir enum rejected by DecodeModel.
	var bad map[string]any
	_ = json.Unmarshal(raw, &bad)
	bad["sort_updated"] = "Sideways"
	badRaw, _ := json.Marshal(bad)
	if _, err := DecodeModel(badRaw); err == nil {
		t.Fatal("expected invalid SortDir enum rejection")
	}
}
