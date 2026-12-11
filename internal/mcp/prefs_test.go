package mcp

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestUIPrefs_NormalizeAndEnvFallback(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want bool
	}{
		{"", false}, {"bogus", false}, {"nerd", false},
		{"elements", true}, {"physics", true}, {"text", true}, {" ELEMENTS ", true}, {"Physics", true}, {"TeXt", true},
	} {
		if got := IsValidModelIconPack(tc.in); got != tc.want {
			t.Fatalf("IsValidModelIconPack(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
	for _, tc := range []struct{ in, want string }{
		{"", ModelIconPackElements}, {"   ", ModelIconPackElements}, {"elements", ModelIconPackElements},
		{" ELEMENTS ", ModelIconPackElements}, {"physics", ModelIconPackPhysics}, {"Physics", ModelIconPackPhysics},
		{"text", ModelIconPackText}, {" TEXT ", ModelIconPackText}, {"unknown", ModelIconPackElements},
	} {
		if got := NormalizeModelIconPack(tc.in); got != tc.want {
			t.Fatalf("NormalizeModelIconPack(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
	for _, tc := range []struct{ env, want string }{
		{"", ModelIconPackElements}, {"physics", ModelIconPackPhysics},
		{" TEXT ", ModelIconPackText}, {"invalid-pack", ModelIconPackElements},
	} {
		t.Setenv(EnvModelIcons, tc.env)
		if got := LoadUIPrefs("").ModelIconPack; got != tc.want {
			t.Fatalf("LoadUIPrefs(\"\") env=%q = %q, want %q", tc.env, got, tc.want)
		}
	}
}

func TestUIPrefs_SaveAndLoadAtomic(t *testing.T) {
	if err := SaveUIPrefs("", UIPrefs{ModelIconPack: ModelIconPackPhysics}); err == nil {
		t.Fatalf("expected SaveUIPrefs with empty dataDir to return error")
	}

	dir := t.TempDir()
	t.Setenv(EnvModelIcons, ModelIconPackText)
	if got := LoadUIPrefs(dir).ModelIconPack; got != ModelIconPackText {
		t.Fatalf("LoadUIPrefs missing file = %q, want text", got)
	}

	prefsPath := filepath.Join(dir, "ui_prefs.json")
	checkSave := func(in, want string) {
		t.Helper()
		if err := SaveUIPrefs(dir, UIPrefs{ModelIconPack: in}); err != nil {
			t.Fatalf("SaveUIPrefs(%q): %v", in, err)
		}
		if info, err := os.Stat(prefsPath); err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("ui_prefs.json stat err=%v mode=%v, want 0600", err, info)
		}
		if got := LoadUIPrefs(dir).ModelIconPack; got != want {
			t.Fatalf("LoadUIPrefs = %q, want %q", got, want)
		}
	}
	checkSave(ModelIconPackPhysics, ModelIconPackPhysics)
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, ent := range entries {
		if strings.Contains(ent.Name(), ".tmp.") {
			t.Fatalf("unexpected leftover temp file %q", ent.Name())
		}
	}
	checkSave("TEXT", ModelIconPackText)

	mustWriteFile(t, prefsPath, []byte("{not-json"), 0o600)
	if got := LoadUIPrefs(dir).ModelIconPack; got != ModelIconPackText {
		t.Fatalf("LoadUIPrefs corrupt file = %q, want text", got)
	}

	symDir := t.TempDir()
	victim := filepath.Join(symDir, "victim.json")
	mustWriteFile(t, victim, []byte(`{"model_icon_pack":"text"}`), 0o600)
	if err := os.Symlink(victim, filepath.Join(symDir, "ui_prefs.json")); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	t.Setenv(EnvModelIcons, "")
	if got := LoadUIPrefs(symDir).ModelIconPack; got != ModelIconPackElements {
		t.Fatalf("LoadUIPrefs symlink = %q, want elements fallback", got)
	}
	if err := SaveUIPrefs(symDir, UIPrefs{ModelIconPack: ModelIconPackPhysics}); err == nil {
		t.Fatalf("expected SaveUIPrefs to refuse symlink overwrite")
	}
}

func TestUIPrefs_NexSwarmStatusIncludesPrefs(t *testing.T) {
	t.Setenv(EnvModelIcons, "")
	h := newMCPTestHarnessWithLS(t, nil, true)
	sid := h.init(t, "conv-prefs-coord", "Prefs Swarm", "Verify ui_prefs attachment", nil).SwarmID
	if prefs, ok := h.sc(t, "conv-prefs-coord", "nex_swarm_status", map[string]any{"swarm_id": sid})["ui_prefs"].(UIPrefs); !ok || prefs.ModelIconPack != ModelIconPackElements {
		t.Fatalf("nex_swarm_status ui_prefs = %#v, want elements", prefs)
	}
	if err := SaveUIPrefs(h.Dir, UIPrefs{ModelIconPack: ModelIconPackPhysics}); err != nil {
		t.Fatal(err)
	}
	stRes2 := h.Exec.Execute(context.Background(), "nex_swarm_status", map[string]any{"swarm_id": sid})
	if prefs2, ok := stRes2.StructuredContent.(map[string]any)["ui_prefs"].(UIPrefs); stRes2.IsError || !ok || prefs2.ModelIconPack != ModelIconPackPhysics {
		t.Fatalf("nex_swarm_status ui_prefs after save: %+v", stRes2)
	}
}

func TestUIPrefs_GraphBgThemeValidationNormalizeAndPersistence(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want bool
	}{
		{"", false}, {"bogus", false}, {"meadow", false}, {"flow", false},
		{"krypton", true}, {"kr", true}, {"hydrogen", true}, {"H", true},
		{"neon", true}, {"NE", true}, {"titanium", true}, {"ti", true},
		{"argon", true}, {"ar", true}, {"off", true}, {"static", true}, {"none", true},
	} {
		if got := IsValidGraphBgTheme(tc.in); got != tc.want {
			t.Fatalf("IsValidGraphBgTheme(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
	for _, tc := range []struct{ in, want string }{
		{"", GraphBgThemeKrypton}, {"unknown", GraphBgThemeKrypton}, {"kr", GraphBgThemeKrypton},
		{"H", GraphBgThemeHydrogen}, {"hydrogen", GraphBgThemeHydrogen},
		{"ne", GraphBgThemeNeon}, {"Neon", GraphBgThemeNeon},
		{"ti", GraphBgThemeTitanium}, {"titanium", GraphBgThemeTitanium},
		{"ar", GraphBgThemeArgon}, {"argon", GraphBgThemeArgon},
		{"off", GraphBgThemeOff}, {"static", GraphBgThemeOff}, {"none", GraphBgThemeOff},
	} {
		if got := NormalizeGraphBgTheme(tc.in); got != tc.want {
			t.Fatalf("NormalizeGraphBgTheme(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	dir := t.TempDir()
	t.Setenv(EnvGraphBgTheme, "hydrogen")
	if got := LoadUIPrefs(dir).GraphBgTheme; got != GraphBgThemeHydrogen {
		t.Fatalf("LoadUIPrefs env fallback = %q, want hydrogen", got)
	}
	if err := SaveUIPrefs(dir, UIPrefs{ModelIconPack: ModelIconPackPhysics, GraphBgTheme: "NE"}); err != nil {
		t.Fatalf("SaveUIPrefs: %v", err)
	}
	loaded := LoadUIPrefs(dir)
	if loaded.GraphBgTheme != GraphBgThemeNeon || loaded.ModelIconPack != ModelIconPackPhysics {
		t.Fatalf("LoadUIPrefs after save = %+v, want neon + physics", loaded)
	}
}

func TestUIPrefs_PlasmaBrightnessValidationNormalizeAndPersistence(t *testing.T) {
	for _, tc := range []struct {
		in   int
		want bool
	}{
		{-10, false}, {0, false}, {19, false}, {20, true}, {100, true}, {200, true}, {201, false},
	} {
		if got := IsValidPlasmaBrightness(tc.in); got != tc.want {
			t.Fatalf("IsValidPlasmaBrightness(%d) = %v, want %v", tc.in, got, tc.want)
		}
	}
	for _, tc := range []struct{ in, want int }{
		{-5, DefaultPlasmaBrightness}, {0, DefaultPlasmaBrightness},
		{10, MinPlasmaBrightness}, {20, 20}, {135, 135}, {200, 200}, {260, MaxPlasmaBrightness},
	} {
		if got := NormalizePlasmaBrightness(tc.in); got != tc.want {
			t.Fatalf("NormalizePlasmaBrightness(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}
	for _, tc := range []struct {
		env  string
		want int
	}{
		{"", DefaultPlasmaBrightness}, {"bogus", DefaultPlasmaBrightness},
		{"155", 155}, {" 65% ", 65}, {"10", MinPlasmaBrightness}, {"999", MaxPlasmaBrightness},
	} {
		if got := ParsePlasmaBrightnessEnv(tc.env); got != tc.want {
			t.Fatalf("ParsePlasmaBrightnessEnv(%q) = %d, want %d", tc.env, got, tc.want)
		}
	}

	dir := t.TempDir()
	t.Setenv(EnvPlasmaBrightness, "145%")
	if got := LoadUIPrefs(dir).PlasmaBrightness; got != 145 {
		t.Fatalf("LoadUIPrefs env fallback = %d, want 145", got)
	}
	if err := SaveUIPrefs(dir, UIPrefs{ModelIconPack: ModelIconPackPhysics, GraphBgTheme: GraphBgThemeNeon, PlasmaBrightness: 175}); err != nil {
		t.Fatalf("SaveUIPrefs: %v", err)
	}
	loaded := LoadUIPrefs(dir)
	if loaded.PlasmaBrightness != 175 || loaded.GraphBgTheme != GraphBgThemeNeon {
		t.Fatalf("LoadUIPrefs after save = %+v, want plasma_brightness=175 + neon", loaded)
	}
}
