package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"path/filepath"
	"runtime"
	"testing"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", "..", ".."))
}

func TestCheckedInManifestMatchesRepo(t *testing.T) {
	root := repoRoot(t)
	var out bytes.Buffer
	if err := run([]string{"-repo", root, "-check", "-v"}, &out); err != nil {
		t.Fatalf("farimanifest -check failed: %v", err)
	}
}

func TestBuildIncludesSharedAndServerSurfaces(t *testing.T) {
	root := repoRoot(t)
	m, b, err := build(root)
	if err != nil {
		t.Fatalf("build failed: %v", err)
	}
	if len(m.AppJSManifest) == 0 {
		t.Fatal("expected non-empty app_js_manifest")
	}
	if len(m.AppJSChunks["/app-fari.js"]) == 0 {
		t.Fatal("expected /app-fari.js chunk in app_js_chunks")
	}
	if m.ControlPlans["theme_picker"] != "theme_picker" {
		t.Fatalf("theme_picker missing from control_plans: %#v", m.ControlPlans)
	}
	if len(m.HTTPPlans) == 0 || m.HTTPPlans[0].URL != "/assets/fari/task-steps.v2.json" {
		t.Fatalf("unexpected http_plans: %#v", m.HTTPPlans)
	}
	want := []string{
		"bg_texture", "bg_theme", "classic_scheme", "example_card",
		"icon_pack", "kpi_strip", "layout_toggle", "member_filter",
		"orientation_picker", "prompt_tabs", "scale_picker", "sort_bar",
		"style_picker", "task_links", "task_steps", "theme_picker",
	}
	if !slicesContains(m.SharedStylesheets, "fariui/showcase-aurora.css") {
		t.Errorf("expected fariui/showcase-aurora.css in shared_stylesheets, got %#v", m.SharedStylesheets)
	}
	if !slicesContains(m.ThemeSources, "fariui/themes/showcase.fari") {
		t.Errorf("expected fariui/themes/showcase.fari in theme_sources, got %#v", m.ThemeSources)
	}
	for _, name := range want {
		raw, ok := b.Plans[name]
		if !ok {
			t.Errorf("missing compiled plan %q", name)
			continue
		}
		if !json.Valid(raw) {
			t.Errorf("invalid JSON in plan %q", name)
		}
		sum := sha256.Sum256(raw)
		if got := hex.EncodeToString(sum[:]); got != b.Contracts[name].ContractSHA256 {
			t.Errorf("sha256 mismatch for %q: %s != %s", name, got, b.Contracts[name].ContractSHA256)
		}
	}
}
