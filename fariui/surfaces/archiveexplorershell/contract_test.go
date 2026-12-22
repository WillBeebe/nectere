package archiveexplorershell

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
	if plan.ABI != "fari.html/3" || plan.Profile != "surface-v3" || plan.Entry != "archive_explorer_shell" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
}

func TestRenderExplorerShellSlotsAndShareMode(t *testing.T) {
	raw, err := json.Marshal(map[string]any{
		"shell_label":       "Archive explorer",
		"main_label":        "Swarm runs table",
		"share_mode":        true,
		"show_share_banner": true,
		"show_stats":        true,
		"has_status_note":   true,
		"status_note":       "Showing team preview subset",
		"has_retry":         true,
		"retry_label":       "Refresh",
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
		`class="archive-explorer-shell archive-share-mode"`,
		`data-fari-slot-mount="filter_bar"`,
		`data-fari-slot-mount="share_banner"`,
		`<main class="archive-explorer-main"`,
		`data-fari-slot-mount="stats_panel"`,
		`data-fari-slot-mount="explorer_table"`,
		`data-fari-slot-mount="artifacts_dialog"`,
		`data-fari-slot-mount="privacy_dialog"`,
		`data-fari-slot-mount="toast"`,
		`Showing team preview subset`,
	} {
		if !strings.Contains(frame.HTML, want) {
			t.Errorf("HTML missing %q\n%s", want, frame.HTML)
		}
	}
	if len(frame.Bindings) != 1 || frame.Bindings[0].Intent != IntentRefreshExplorer {
		t.Fatalf("expected RefreshExplorer binding, got %+v", frame.Bindings)
	}

	// Minimal state hides optional share banner, stats slot, and status retry.
	minModel, err := NewModel("Archive explorer", "Swarm runs", false, false, false, false, "Idle", false, "Refresh")
	if err != nil {
		t.Fatalf("NewModel(min): %v", err)
	}
	minFrame, err := Render(minModel)
	if err != nil {
		t.Fatalf("Render(min): %v", err)
	}
	if strings.Contains(minFrame.HTML, `share_banner`) || strings.Contains(minFrame.HTML, `stats_panel`) {
		t.Errorf("minimal shell unexpectedly emitted conditional slots: %s", minFrame.HTML)
	}
	if len(minFrame.Bindings) != 0 {
		t.Fatalf("expected 0 bindings, got %+v", minFrame.Bindings)
	}

	// Exception: blank shell_label fails Render.
	badModel, err := NewModel("   ", "Swarm runs", false, false, false, false, "Idle", false, "Refresh")
	if err != nil {
		t.Fatalf("NewModel(blank label): %v", err)
	}
	if _, err := Render(badModel); err == nil {
		t.Fatal("expected blank shell_label rejection")
	}
}
