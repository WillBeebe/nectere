package archivesharebanner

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
	if plan.ABI != "fari.html/3" || plan.Profile != "surface-v3" || plan.Entry != "archive_share_banner" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
}

func TestRenderShareBannerStatesAndBounds(t *testing.T) {
	visibleRaw, err := json.Marshal(map[string]any{
		"visible":            true,
		"hidden":             false,
		"has_eyebrow":        true,
		"eyebrow":            "Team View",
		"status_label":       "Privacy redactions active in preview mode",
		"message":            "Private paths and local session logs remain hidden.",
		"has_message":        true,
		"has_action":         true,
		"action_label":       "How privacy works",
		"action_disabled":    false,
		"has_secondary":      true,
		"secondary_label":    "Exit preview",
		"secondary_disabled": false,
	})
	if err != nil {
		t.Fatal(err)
	}
	m, err := DecodeModel(visibleRaw)
	if err != nil {
		t.Fatalf("DecodeModel: %v", err)
	}
	frame, err := Render(m)
	if err != nil {
		t.Fatalf("Render(visible): %v", err)
	}
	for _, want := range []string{
		`<section role="region"`,
		`class="archive-share-banner-host"`,
		`class="archive-share-banner"`,
		`class="archive-pill archive-pill-privacy"`,
		`Team View`,
		`role="status"`,
		`aria-live="polite"`,
		`How privacy works`,
		`Exit preview`,
	} {
		if !strings.Contains(frame.HTML, want) {
			t.Errorf("visible HTML missing %q\n%s", want, frame.HTML)
		}
	}
	if len(frame.Bindings) != 2 {
		t.Fatalf("expected 2 action bindings, got %+v", frame.Bindings)
	}
	if frame.Bindings[0].Intent != IntentOpenPrivacyNotice || frame.Bindings[1].Intent != IntentExitShareMode {
		t.Errorf("unexpected bindings: %+v", frame.Bindings)
	}

	// Hidden mode renders host container with .hidden and zero bindings.
	hiddenModel, err := NewModel(false, true, false, "", "Preview hidden", "", false, false, "Notice", false, false, "Exit", false)
	if err != nil {
		t.Fatalf("NewModel(hidden): %v", err)
	}
	hFrame, err := Render(hiddenModel)
	if err != nil {
		t.Fatalf("Render(hidden): %v", err)
	}
	if !strings.Contains(hFrame.HTML, `class="archive-share-banner-host hidden"`) {
		t.Errorf("expected .hidden host class, got %s", hFrame.HTML)
	}
	if len(hFrame.Bindings) != 0 {
		t.Fatalf("expected 0 bindings when hidden, got %+v", hFrame.Bindings)
	}

	// Exception: blank accessible action label fails Render.
	badLabel, err := NewModel(true, false, false, "", "Status ok", "", false, true, "   ", false, false, "Exit", false)
	if err != nil {
		t.Fatalf("NewModel(blank label): %v", err)
	}
	if _, err := Render(badLabel); err == nil {
		t.Fatal("expected blank accessible action_label rejection")
	}

	// Exception: >256 byte status_label fails DecodeModel boundary.
	overRaw, _ := json.Marshal(map[string]any{
		"visible":            true,
		"hidden":             false,
		"has_eyebrow":        false,
		"eyebrow":            "",
		"status_label":       strings.Repeat("a", 257),
		"message":            "",
		"has_message":        false,
		"has_action":         false,
		"action_label":       "Ok",
		"action_disabled":    false,
		"has_secondary":      false,
		"secondary_label":    "Exit",
		"secondary_disabled": false,
	})
	if _, err := DecodeModel(overRaw); err == nil {
		t.Fatal("expected >256 byte status_label rejection")
	}
}
