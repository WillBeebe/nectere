package archivetopbar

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
	if plan.ABI != "fari.html/3" || plan.Profile != "surface-v3" || plan.Entry != "archive_topbar" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
}

func TestRenderAndBindings(t *testing.T) {
	m, err := NewModel(
		"Showcase",
		"Fari 4",
		true,
		false,
		false,
		"parallel",
		"Search prompts and runs...",
		true,
		"Settings",
		true,
		"Privacy On",
		true,
		"share_examples",
		"Team View",
		"Preview obfuscated team share view",
	)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := Render(m)
	if err != nil {
		t.Fatalf("Render: %v", err)
	}
	for _, want := range []string{
		`<header class="nx-examples-topbar"`,
		`data-fari-slot-mount="brand_logo"`,
		`data-fari-route="examples"`,
		`aria-current="page"`,
		`<input type="search" class="nx-search-input"`,
		`value="parallel"`,
		`data-fari-slot-mount="settings_popover"`,
		`nx-privacy-btn`,
		`data-fari-route="share_examples"`,
	} {
		if !strings.Contains(frame.HTML, want) {
			t.Errorf("HTML missing %q", want)
		}
	}
	if len(frame.Bindings) != 4 {
		t.Fatalf("expected 4 bindings (input, submit, toggle_settings, open_privacy), got %+v", frame.Bindings)
	}
	if frame.Bindings[0].Event != "input" || frame.Bindings[0].ValueField != "q" {
		t.Errorf("unexpected binding[0]: %+v", frame.Bindings[0])
	}
	if frame.Bindings[1].Event != "submit" || frame.Bindings[1].ValueField != "q" {
		t.Errorf("unexpected binding[1]: %+v", frame.Bindings[1])
	}
	if frame.Bindings[2].Intent.Tag() != IntentTagToggleSettings || frame.Bindings[3].Intent.Tag() != IntentTagOpenPrivacy {
		t.Errorf("unexpected button intents: %+v", frame.Bindings[2:])
	}

	// Nearest exception: invalid route when share toggle is visible fails Render.
	m.shareRoute = "https://bad.example"
	if _, err := Render(m); err == nil {
		t.Fatal("expected invalid route rejection")
	}

	// Blank privacy label fails Render.
	m.shareRoute = "share_examples"
	m.privacyLabel = "   "
	if _, err := Render(m); err == nil {
		t.Fatal("expected blank accessible label rejection")
	}
}
