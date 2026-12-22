package archivehero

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
	if plan.ABI != "fari.html/3" || plan.Profile != "surface-v3" || plan.Entry != "archive_hero" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
}

func TestRenderContoursPromptDrawerAndSlots(t *testing.T) {
	longPrompt := strings.Repeat("Run parallel workers and cross-family verifiers. ", 60)
	m, err := NewModel(
		"Nectere Showcase introduction",
		"argon:strokes",
		true,
		"Watch a swarm think.",
		"Nectere turns one prompt into a live task graph of specialized coding agents.",
		"Copy Install Prompt",
		"Hide prompt",
		true,
		"Parameterized deployment note",
		true,
		"Copy prompt",
		longPrompt,
		"Paste into your agent CLI",
		true,
		"prompt_repo",
		"public",
		"example.org/nectere",
	)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := Render(m)
	if err != nil {
		t.Fatalf("Render: %v", err)
	}
	for _, want := range []string{
		`<header class="examples-hero nx-f3-hero"`,
		`data-fari-slot-mount="hero_backdrop"`,
		`data-fari-slot-param="argon:strokes"`,
		`<svg class="aurora-contours"`,
		`data-fari-slot-mount="brand_logo"`,
		`<h1 class="examples-title">Watch a swarm think.</h1>`,
		`data-fari-slot-mount="prompt_tabs"`,
		`<pre class="nx-prompt-body">`,
		`data-fari-route="prompt_repo"`,
		`target="_blank" rel="noopener noreferrer"`,
		`data-fari-slot-mount="kpi_strip"`,
	} {
		if !strings.Contains(frame.HTML, want) {
			t.Errorf("HTML missing %q", want)
		}
	}
	if len(frame.Bindings) != 3 {
		t.Fatalf("expected 3 bindings (CopyPrimary, TogglePromptDrawer, CopyDrawerPrompt), got %+v", frame.Bindings)
	}

	// Closed drawer + hidden contours path.
	m.showContours = false
	m.promptOpen = false
	m.hasHeroNote = false
	closed, err := Render(m)
	if err != nil {
		t.Fatalf("Render(closed): %v", err)
	}
	if strings.Contains(closed.HTML, `aurora-contours`) || strings.Contains(closed.HTML, `nx-prompt-drawer`) {
		t.Errorf("unexpected contours or drawer when disabled")
	}
	if len(closed.Bindings) != 2 {
		t.Fatalf("expected 2 bindings when drawer closed, got %d", len(closed.Bindings))
	}

	// Nearest exception: invalid repository route fails Render.
	m.promptOpen = true
	m.promptRepoRoute = "https://bad.example"
	if _, err := Render(m); err == nil {
		t.Fatal("expected invalid route failure")
	}
}
