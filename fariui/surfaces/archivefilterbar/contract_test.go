package archivefilterbar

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
	if plan.ABI != "fari.html/3" || plan.Profile != "surface-v3" || plan.Entry != "archive_filter_bar" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
}

func baseFilterModelMap() map[string]any {
	return map[string]any{
		"bar_label":            "Archive filter bar",
		"brand_route":          "examples",
		"brand_params":         map[string]any{"swarm": "", "mode": ""},
		"brand_title":          "Nectere Archive",
		"brand_label":          "Archive home",
		"has_brand_badge":      true,
		"brand_badge":          "Explorer",
		"show_stats_toggle":    true,
		"stats_open":           true,
		"stats_label":          "Stats",
		"stats_aria":           "Toggle statistics panel",
		"filter_form_label":    "Filter swarms",
		"show_machine_select":  true,
		"machine_label":        "Machine filter",
		"machine_value":        "host-a",
		"machine_disabled":     false,
		"machine_options":      []map[string]any{{"value": "", "label": "All machines"}, {"value": "host-a", "label": "host-a"}},
		"show_format_select":   true,
		"format_label":         "Format filter",
		"format_value":         "nectere",
		"format_options":       []map[string]any{{"value": "", "label": "All formats"}, {"value": "nectere", "label": "nectere"}},
		"show_status_select":   true,
		"status_label":         "Status filter",
		"status_value":         "completed",
		"status_options":       []map[string]any{{"value": "", "label": "All statuses"}, {"value": "completed", "label": "Completed"}},
		"date_from_label":      "From date",
		"date_from":            "2026-12-01",
		"date_to_label":        "To date",
		"date_to":              "2026-12-20",
		"show_scope_select":    true,
		"scope_label":          "Search scope",
		"search_scope":         "all",
		"scope_options":        []map[string]any{{"value": "all", "label": "All"}, {"value": "swarms", "label": "Swarms"}},
		"search_label":         "Search archive",
		"search_query":         "accord",
		"search_placeholder":   "Search runs, tasks, prompts...",
		"has_active_filters":   true,
		"clear_label":          "Clear",
		"dropdown_open":        true,
		"dropdown_label":       "Search hits",
		"search_status":        "2 hits found",
		"close_dropdown_label": "Close hits",
		"close_text":           "×",
		"search_loading":       false,
		"search_loading_label": "Searching...",
		"search_empty":         false,
		"search_empty_label":   "No matching runs",
		"hits": []map[string]any{
			{"key": "h1", "title": "Accord Engine Run", "kind_label": "swarm", "meta": "host-a · 2026-12-20", "has_time": true, "time_label": "2m ago", "has_snippet": true, "snippet": "Verified sealed vote tally.", "selected": true},
		},
		"show_provenance": true,
		"provenance_pills": []map[string]any{
			{"key": "p1", "label": "verified", "title": "Signed proof", "is_ok": true, "is_info": false, "is_warn": false},
			{"key": "p2", "label": "nectere", "title": "Format", "is_ok": false, "is_info": true, "is_warn": false},
		},
		"can_view_artifacts":   true,
		"artifacts_label":      "Artifacts (3)",
		"artifacts_aria":       "Open artifacts modal",
		"can_view_transcripts": true,
		"transcripts_label":    "Transcripts (2)",
		"transcripts_aria":     "Open transcripts modal",
		"nav_links": []map[string]any{
			{"key": "n_ex", "route": "examples", "params": map[string]any{"swarm": "", "mode": ""}, "label": "Showcase", "current": false},
			{"key": "n_arc", "route": "explorer", "params": map[string]any{"swarm": "", "mode": ""}, "label": "Explorer", "current": true},
		},
		"show_privacy_btn":  true,
		"privacy_label":     "Privacy",
		"privacy_aria":      "Open privacy notice",
		"show_share_toggle": true,
		"share_active":      false,
		"share_label":       "Team View",
		"share_aria":        "Toggle team share preview",
	}
}

func TestRenderOverlayBarInputsAndPolicyGating(t *testing.T) {
	raw, err := json.Marshal(baseFilterModelMap())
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
		`<nav class="archive-bar"`,
		`class="archive-select"`,
		`value="host-a" selected`,
		`type="date" class="archive-date-input" aria-label="From date" value="2026-12-01"`,
		`type="search" class="archive-search-input"`,
		`class="archive-search-dropdown"`,
		`class="archive-hit active"`,
		`class="archive-provenance"`,
		`class="archive-pill archive-pill-ok"`,
		`data-fari-route="explorer"`,
		`aria-current="page"`,
		`class="archive-pill archive-pill-privacy"`,
		`class="archive-pill archive-pill-share-link"`,
	} {
		if !strings.Contains(frame.HTML, want) {
			t.Errorf("HTML missing %q", want)
		}
	}

	var hasSearchInput, hasSearchSubmit, hasDateChange, hasSelectHit, hasNav bool
	for _, b := range frame.Bindings {
		if b.Event == "input" && b.Intent.Tag() == IntentTagSetSearchQuery && b.ValueField == "value" {
			hasSearchInput = true
		}
		if b.Event == "submit" && b.Intent.Tag() == IntentTagSubmitSearch {
			hasSearchSubmit = true
		}
		if b.Event == "change" && b.Intent.Tag() == IntentTagSetDateFrom && b.ValueField == "value" {
			hasDateChange = true
		}
		if b.Intent.Tag() == IntentTagSelectHit {
			if k, ok := b.Intent.SelectHitHitKey(); ok && k == "h1" {
				hasSelectHit = true
			}
		}
		if b.Intent.Tag() == IntentTagNavigate {
			if r, ok := b.Intent.NavigateRoute(); ok && r == "explorer" {
				hasNav = true
			}
		}
	}
	if !hasSearchInput || !hasSearchSubmit || !hasDateChange || !hasSelectHit || !hasNav {
		t.Errorf("missing expected bindings: input=%v submit=%v date=%v hit=%v nav=%v",
			hasSearchInput, hasSearchSubmit, hasDateChange, hasSelectHit, hasNav)
	}

	// Policy-restricted share mode hides artifacts, transcripts, scope select, and dropdown.
	restricted := baseFilterModelMap()
	restricted["can_view_artifacts"] = false
	restricted["can_view_transcripts"] = false
	restricted["show_scope_select"] = false
	restricted["dropdown_open"] = false
	restricted["share_active"] = true
	rmRaw, _ := json.Marshal(restricted)
	rm, err := DecodeModel(rmRaw)
	if err != nil {
		t.Fatalf("DecodeModel(restricted): %v", err)
	}
	rFrame, err := Render(rm)
	if err != nil {
		t.Fatalf("Render(restricted): %v", err)
	}
	for _, absent := range []string{`Open artifacts modal`, `Open transcripts modal`, `archive-search-dropdown`, `Search scope`} {
		if strings.Contains(rFrame.HTML, absent) {
			t.Errorf("restricted mode unexpectedly rendered %q", absent)
		}
	}

	// Exception 1: invalid route fails Render.
	badRoute := baseFilterModelMap()
	badRoute["brand_route"] = "https://bad.invalid"
	brRaw, _ := json.Marshal(badRoute)
	bm, err := DecodeModel(brRaw)
	if err != nil {
		t.Fatalf("DecodeModel(badRoute): %v", err)
	}
	if _, err := Render(bm); err == nil {
		t.Fatal("expected invalid brand_route rejection")
	}

	// Exception 2: over-length date fails DecodeModel ([0,10]).
	badDate := baseFilterModelMap()
	badDate["date_from"] = "2026-12-011"
	bdRaw, _ := json.Marshal(badDate)
	if _, err := DecodeModel(bdRaw); err == nil {
		t.Fatal("expected >10 byte date_from rejection")
	}
}
