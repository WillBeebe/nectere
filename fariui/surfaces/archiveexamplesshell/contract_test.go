package archiveexamplesshell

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
	if plan.ABI != "fari.html/3" || plan.Profile != "surface-v3" || plan.Entry != "archive_examples_shell" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
}

func TestRenderCompositionAndExceptions(t *testing.T) {
	c0, err := NewCardSlot("swm-demo-001")
	if err != nil {
		t.Fatal(err)
	}
	c1, err := NewCardSlot("swm-demo-002")
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewModel(
		true,
		true,
		true,
		false,
		"Loading examples...",
		false,
		[]CardSlot{c0},
		[]CardSlot{c1},
		nil,
		true,
		false,
		"Load more examples",
		true,
	)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := Render(m)
	if err != nil {
		t.Fatalf("Render(cards): %v", err)
	}
	for _, want := range []string{
		`class="nx-examples-root"`,
		`data-fari-slot-mount="share_banner"`,
		`data-fari-slot-mount="topbar"`,
		`data-fari-slot-mount="hero"`,
		`data-fari-slot-mount="stats_panel"`,
		`data-fari-slot-mount="toolbar"`,
		`class="examples-grid is-rows"`,
		`data-fari-slot-mount="example_card" data-fari-slot-param="swm-demo-001"`,
		`data-fari-slot-mount="example_card" data-fari-slot-param="swm-demo-002"`,
		`class="examples-pager"`,
		`data-fari-slot-mount="toast"`,
		`data-fari-slot-mount="privacy_dialog"`,
	} {
		if !strings.Contains(frame.HTML, want) {
			t.Errorf("HTML missing %q", want)
		}
	}
	if len(frame.Bindings) != 1 || frame.Bindings[0].Intent != IntentLoadMore {
		t.Fatalf("unexpected bindings: %+v", frame.Bindings)
	}

	// Error / retry state with disabled pager check.
	mErr, err := NewModel(false, false, false, true, "Failed to load examples", true, nil, nil, nil, true, true, "Loading...", false)
	if err != nil {
		t.Fatal(err)
	}
	errFrame, err := Render(mErr)
	if err != nil {
		t.Fatalf("Render(error): %v", err)
	}
	if !strings.Contains(errFrame.HTML, `role="status"`) || !strings.Contains(errFrame.HTML, `Retry`) {
		t.Errorf("missing error status or Retry button in %s", errFrame.HTML)
	}
	if len(errFrame.Bindings) != 1 || errFrame.Bindings[0].Intent != IntentRetryLoad {
		t.Fatalf("expected only RetryLoad binding when LoadMore is disabled, got %+v", errFrame.Bindings)
	}

	// Nearest exception: duplicate key inside cards_0 fails closed.
	m.cards0 = []CardSlot{c0, c0}
	if _, err := Render(m); err == nil {
		t.Fatal("expected duplicate CardSlot key failure")
	}
}
