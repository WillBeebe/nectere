package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return filepath.Clean(filepath.Join("..", "..", "..", ".."))
		}
		dir = parent
	}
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
	if _, hasThemePicker := m.ControlPlans["theme_picker"]; hasThemePicker {
		t.Fatalf("theme_picker should be omitted from dashboard control_plans: %#v", m.ControlPlans)
	}
	if m.ControlPlans["member_filter"] != "member_filter" || m.ControlPlans["style_picker"] != "style_picker" {
		t.Fatalf("expected member_filter and style_picker in control_plans: %#v", m.ControlPlans)
	}
	if len(m.HTTPPlans) == 0 || m.HTTPPlans[0].URL != "/assets/fari/task-steps.v2.json" {
		t.Fatalf("unexpected http_plans: %#v", m.HTTPPlans)
	}
	want := []string{
		"archive_artifacts_dialog", "archive_examples_shell", "archive_explorer_shell",
		"archive_explorer_table", "archive_filter_bar", "archive_hero",
		"archive_privacy_dialog", "archive_prompt_card", "archive_settings_popover",
		"archive_share_banner", "archive_stats_panel", "archive_toast",
		"archive_toolbar", "archive_topbar",
		"bg_texture", "bg_theme", "classic_scheme", "example_card",
		"icon_pack", "kpi_strip", "layout_toggle", "member_filter",
		"orientation_picker", "prompt_tabs", "scale_picker", "sort_bar",
		"style_picker", "task_links", "task_steps", "theme_picker",
	}
	for _, sheet := range []string{"fariui/archive.css", "fariui/showcase-aurora.css"} {
		if !slicesContains(m.SharedStylesheets, sheet) {
			t.Errorf("expected %s in shared_stylesheets, got %#v", sheet, m.SharedStylesheets)
		}
	}
	for _, styleSrc := range []string{
		"fariui/styles/archive/00_classic_tokens.fari",
		"fariui/styles/archive/01_overlay_privacy.fari",
		"fariui/styles/archive/02_explorer.fari",
		"fariui/styles/archive/03_showcase.fari",
		"fariui/styles/archive/04_responsive.fari",
	} {
		if !slicesContains(m.StyleSources, styleSrc) {
			t.Errorf("expected %s in style_sources, got %#v", styleSrc, m.StyleSources)
		}
	}
	if !slicesContains(m.ThemeSources, "fariui/themes/showcase.fari") {
		t.Errorf("expected fariui/themes/showcase.fari in theme_sources, got %#v", m.ThemeSources)
	}
	esmByName := make(map[string]ESMModuleEntry, len(m.ESMModules))
	for _, mod := range m.ESMModules {
		esmByName[mod.Name] = mod
	}
	if hostMod, ok := esmByName["host"]; !ok || hostMod.Kind != "runtime" || hostMod.DTS == "" {
		t.Errorf("expected host runtime ESM entry with DTS, got %+v (ok=%v)", hostMod, ok)
	}
	for _, name := range []string{
		"archive_artifacts_dialog", "archive_examples_shell", "archive_explorer_shell",
		"archive_explorer_table", "archive_filter_bar", "archive_hero",
		"archive_privacy_dialog", "archive_prompt_card", "archive_settings_popover",
		"archive_share_banner", "archive_stats_panel", "archive_toast",
		"archive_toolbar", "archive_topbar",
		"bg_texture", "bg_theme", "classic_scheme", "example_card",
		"icon_pack", "index", "kpi_strip", "layout_toggle",
		"orientation_picker", "prompt_tabs", "scale_picker", "showcase_aurora", "sort_bar",
		"style_picker", "theme_picker",
	} {
		mod, ok := esmByName[name]
		if !ok {
			t.Errorf("missing fariui esm module %q", name)
			continue
		}
		if mod.DTS == "" {
			t.Errorf("missing .d.ts path for esm module %q", name)
		}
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

func TestCollectESMModulesSkipsTestsAndMarksHostRuntime(t *testing.T) {
	dir := t.TempDir()
	esmDir := filepath.Join(dir, "fariui", "esm")
	if err := os.MkdirAll(esmDir, 0755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"host.mjs", "host.d.ts", "host_test.mjs"} {
		if err := os.WriteFile(filepath.Join(esmDir, name), []byte("export {}\n"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	mods, err := collectESMModules(dir, esmDir, map[string]SurfaceEntry{})
	if err != nil {
		t.Fatalf("collectESMModules: %v", err)
	}
	if len(mods) != 1 || mods[0].Name != "host" || mods[0].Kind != "runtime" || mods[0].DTS != "fariui/esm/host.d.ts" {
		t.Fatalf("unexpected modules (expected only host runtime): %#v", mods)
	}
}
