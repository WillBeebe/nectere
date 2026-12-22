package archiveartifactsdialog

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
	if plan.ABI != "fari.html/3" || plan.Profile != "surface-v3" || plan.Entry != "archive_artifacts_dialog" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
}

func TestRenderSplitPaneAndChunkedPre(t *testing.T) {
	chunk1 := strings.Repeat("A", 4096)
	chunk2 := "tail summary line\nline 2"
	raw, err := json.Marshal(map[string]any{
		"open":              true,
		"dialog_label":      "Run artifacts viewer",
		"title":             "Swarm Artifacts",
		"has_mode_badge":    true,
		"mode_badge":        "Artifacts",
		"close_label":       "Close artifacts dialog",
		"close_text":        "×",
		"status_line":       "2 artifacts loaded",
		"has_error":         false,
		"error_message":     "",
		"items_loading":     false,
		"items_empty":       false,
		"empty_items_hint":  "No artifacts recorded.",
		"has_selected":      true,
		"no_selection":      false,
		"no_selection_hint": "Select an item to preview.",
		"selected_title":    "final-report.md",
		"selected_meta":     "sha256:abcdef01 · 4120 bytes · text/markdown",
		"can_copy":          true,
		"copy_label":        "Copy text",
		"content_loading":   false,
		"loading_label":     "Loading...",
		"has_content_error": false,
		"content_error":     "",
		"is_truncated":      true,
		"truncated_hint":    "Showing first 8 KiB",
		"can_load_more":     true,
		"load_more_label":   "Load more",
		"items": []map[string]any{
			{"key": "art_1", "label": "final-report.md", "title": "task:synthesis", "selected": true},
			{"key": "art_2", "label": "transcript.txt", "title": "fallback transcript", "selected": false},
		},
		"chunks": []map[string]any{
			{"key": "c0", "content": chunk1},
			{"key": "c1", "content": chunk2},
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
		`<dialog class="modal-dialog archive-art-dialog"`,
		`data-fari-modal="true"`,
		`class="archive-art-split"`,
		`class="archive-art-item active"`,
		`aria-pressed="true"`,
		`<pre class="archive-art-pre mono">`,
		chunk1,
		`Load more`,
	} {
		if !strings.Contains(frame.HTML, want) {
			t.Errorf("HTML missing %q", want)
		}
	}
	if count := strings.Count(frame.HTML, `<pre class="archive-art-pre mono">`); count != 2 {
		t.Errorf("expected 2 pre chunks, got %d", count)
	}
	// Dialog dismiss (0) + Close (1) + 2 item buttons (2,3) + Copy (4) + LoadMore (5) = 6 bindings.
	if len(frame.Bindings) != 6 {
		t.Fatalf("expected 6 bindings, got %+v", frame.Bindings)
	}
	if frame.Bindings[0].Event != "dismiss" || frame.Bindings[0].Intent.Tag() != IntentTagDismiss {
		t.Errorf("expected leading dialog dismiss binding, got %+v", frame.Bindings[0])
	}
	if k, ok := frame.Bindings[2].Intent.SelectItemItemKey(); !ok || k != "art_1" {
		t.Errorf("unexpected SelectItem binding: %+v", frame.Bindings[2].Intent)
	}
	if frame.Bindings[4].Intent.Tag() != IntentTagCopyContent || frame.Bindings[5].Intent.Tag() != IntentTagLoadMoreChunks {
		t.Errorf("unexpected content action bindings: %+v", frame.Bindings[4:6])
	}

	// Exception: >4096 byte chunk fails DecodeModel boundary.
	overRaw, _ := json.Marshal(map[string]any{
		"open": true, "dialog_label": "Artifacts", "title": "Artifacts", "has_mode_badge": false, "mode_badge": "",
		"close_label": "Close", "close_text": "x", "status_line": "0", "has_error": false, "error_message": "",
		"items_loading": false, "items_empty": false, "empty_items_hint": "None",
		"items":        []any{},
		"has_selected": true, "no_selection": false, "no_selection_hint": "Select", "selected_title": "Big",
		"selected_meta": "meta", "can_copy": false, "copy_label": "Copy", "content_loading": false,
		"loading_label": "Loading", "has_content_error": false, "content_error": "",
		"chunks":       []map[string]any{{"key": "c0", "content": strings.Repeat("z", 4097)}},
		"is_truncated": false, "truncated_hint": "", "can_load_more": false, "load_more_label": "More",
	})
	if _, err := DecodeModel(overRaw); err == nil {
		t.Fatal("expected >4096 byte chunk rejection")
	}
}
