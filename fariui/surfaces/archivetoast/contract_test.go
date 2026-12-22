package archivetoast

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
	if plan.ABI != "fari.html/3" || plan.Profile != "surface-v3" || plan.Entry != "archive_toast" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
}

func TestRenderToastStates(t *testing.T) {
	hidden, err := NewModel(false, "")
	if err != nil {
		t.Fatal(err)
	}
	hFrame, err := Render(hidden)
	if err != nil {
		t.Fatalf("Render(hidden): %v", err)
	}
	if !strings.Contains(hFrame.HTML, `role="status"`) || !strings.Contains(hFrame.HTML, `aria-live="polite"`) || strings.Contains(hFrame.HTML, `is-visible`) {
		t.Errorf("unexpected hidden toast HTML: %s", hFrame.HTML)
	}
	if len(hFrame.Bindings) != 0 {
		t.Fatalf("expected 0 bindings, got %+v", hFrame.Bindings)
	}

	vis, err := NewModel(true, "Prompt copied to clipboard")
	if err != nil {
		t.Fatal(err)
	}
	vFrame, err := Render(vis)
	if err != nil {
		t.Fatalf("Render(visible): %v", err)
	}
	if !strings.Contains(vFrame.HTML, `class="nx-toast is-visible"`) || !strings.Contains(vFrame.HTML, `Prompt copied to clipboard`) {
		t.Errorf("unexpected visible toast HTML: %s", vFrame.HTML)
	}

	// Nearest exception: > 256 byte message rejected at boundary.
	if _, err := NewModel(true, strings.Repeat("x", 257)); err == nil {
		t.Fatal("expected >256 byte toast message rejection")
	}
}
