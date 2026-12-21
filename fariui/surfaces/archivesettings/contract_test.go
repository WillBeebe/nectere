package archivesettings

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
	var plan struct {
		ABI, Profile, Entry string
	}
	if err := json.Unmarshal([]byte(PlanJSON()), &plan); err != nil {
		t.Fatal(err)
	}
	if plan.ABI != "fari.html/3" || plan.Profile != "surface-v3" || plan.Entry != "archive_settings_popover" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
}

func TestRenderOpenClosedAndBrightnessBounds(t *testing.T) {
	closedModel, err := NewModel(false, false, 100, "100%", false, "Saved in this browser.")
	if err != nil {
		t.Fatal(err)
	}
	closedFrame, err := Render(closedModel)
	if err != nil {
		t.Fatalf("Render(closed): %v", err)
	}
	if closedFrame.HTML != "" || len(closedFrame.Bindings) != 0 {
		t.Fatalf("expected empty HTML and 0 bindings when closed, got %q / %+v", closedFrame.HTML, closedFrame.Bindings)
	}

	openModel, err := NewModel(true, true, 140, "140%", true, "Saved in this browser.")
	if err != nil {
		t.Fatal(err)
	}
	frame, err := Render(openModel)
	if err != nil {
		t.Fatalf("Render(open): %v", err)
	}
	for _, want := range []string{
		`class="nx-settings-popover popover menu-popover"`,
		`data-fari-slot-mount="theme_picker"`,
		`data-fari-slot-mount="classic_scheme"`,
		`data-fari-slot-mount="icon_pack"`,
		`data-fari-slot-mount="bg_theme"`,
		`data-fari-slot-mount="bg_texture"`,
		`data-fari-slot-mount="style_picker"`,
		`data-fari-slot-mount="orientation_picker"`,
		`data-fari-slot-mount="scale_picker"`,
		`<input type="range" class="prefs-slider"`,
		`min="20" max="200" step="5"`,
		`value="140"`,
		`prefs-slider-value tnum is-custom`,
	} {
		if !strings.Contains(frame.HTML, want) {
			t.Errorf("HTML missing %q", want)
		}
	}
	if len(frame.Bindings) != 5 {
		t.Fatalf("expected 5 bindings (reset, close, reset_brightness, range input, range change), got %+v", frame.Bindings)
	}
	if frame.Bindings[3].Event != "input" || frame.Bindings[3].ValueField != "val" {
		t.Errorf("unexpected slider input binding: %+v", frame.Bindings[3])
	}
	if frame.Bindings[4].Event != "change" || frame.Bindings[4].ValueField != "val" {
		t.Errorf("unexpected slider change binding: %+v", frame.Bindings[4])
	}

	// Nearest exception: brightness outside [20, 200] must be rejected.
	if _, err := NewModel(true, false, 15, "15%", true, "Saved in this browser."); err == nil {
		t.Fatal("expected brightness < 20 rejection")
	}
	if _, err := NewModel(true, false, 205, "205%", true, "Saved in this browser."); err == nil {
		t.Fatal("expected brightness > 200 rejection")
	}
}
