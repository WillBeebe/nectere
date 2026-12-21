package archivetoolbar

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
	if plan.ABI != "fari.html/3" || plan.Profile != "surface-v3" || plan.Entry != "archive_toolbar" {
		t.Fatalf("unexpected plan: %+v", plan)
	}
}

func TestRenderToolbarAndFiltersDrawer(t *testing.T) {
	mOpt0, err := NewOptionItem("", "All machines (2)", false)
	if err != nil {
		t.Fatal(err)
	}
	mOpt1, err := NewOptionItem("mac-1", "mac-1 (2)", false)
	if err != nil {
		t.Fatal(err)
	}
	fOpt0, err := NewOptionItem("", "All formats", false)
	if err != nil {
		t.Fatal(err)
	}
	fOpt1, err := NewOptionItem("nexum_v3", "nexum_v3 (2)", false)
	if err != nil {
		t.Fatal(err)
	}
	sOpt0, err := NewOptionItem("", "All statuses", false)
	if err != nil {
		t.Fatal(err)
	}
	sOpt1, err := NewOptionItem("completed", "completed", false)
	if err != nil {
		t.Fatal(err)
	}

	m, err := NewModel(
		"2 examples",
		true,
		"3",
		true,
		"mac-1",
		[]OptionItem{mOpt0, mOpt1},
		"nexum_v3",
		[]OptionItem{fOpt0, fOpt1},
		"completed",
		[]OptionItem{sOpt0, sOpt1},
		"2026-12-01",
		"2026-12-20",
		true,
	)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := Render(m)
	if err != nil {
		t.Fatalf("Render: %v", err)
	}
	for _, want := range []string{
		`data-fari-slot-mount="sort_bar"`,
		`data-fari-slot-mount="layout_toggle"`,
		`nx-filter-badge`,
		`class="nx-filters-drawer"`,
		`<option value="mac-1" selected>mac-1 (2)</option>`,
		`<option value="nexum_v3" selected>nexum_v3 (2)</option>`,
		`<option value="completed" selected>completed</option>`,
		`<input type="date" class="nx-date-input"`,
		`<input type="checkbox"`,
		`checked=""`,
	} {
		if !strings.Contains(frame.HTML, want) {
			t.Errorf("HTML missing %q", want)
		}
	}
	if len(frame.Bindings) != 8 {
		t.Fatalf("expected 8 bindings (toggle, 3 selects, 2 dates, checkbox, clear), got %+v", frame.Bindings)
	}
	if frame.Bindings[1].Event != "change" || frame.Bindings[1].ValueField != "machine" {
		t.Errorf("unexpected machine binding: %+v", frame.Bindings[1])
	}
	if frame.Bindings[6].Event != "change" || frame.Bindings[6].ValueField != "include_children" {
		t.Errorf("unexpected checkbox binding: %+v", frame.Bindings[6])
	}

	// Closed filters drawer omits filter inputs.
	m.filtersOpen = false
	m.hasActiveFilters = false
	closed, err := Render(m)
	if err != nil {
		t.Fatalf("Render(closed): %v", err)
	}
	if strings.Contains(closed.HTML, `nx-filters-drawer`) || len(closed.Bindings) != 1 {
		t.Fatalf("unexpected closed drawer output: bindings=%+v", closed.Bindings)
	}

	// Nearest exception: oversized date string exceeds Ascii<0,10>.
	if _, err := NewModel("2 examples", true, "1", true, "", nil, "", nil, "", nil, "2026-12-01-extra", "", false); err == nil {
		t.Fatal("expected invalid date length rejection")
	}
}
