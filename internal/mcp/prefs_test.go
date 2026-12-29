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
		{"", DefaultModelIconPack}, {"   ", DefaultModelIconPack}, {"elements", ModelIconPackElements},
		{" ELEMENTS ", ModelIconPackElements}, {"physics", ModelIconPackPhysics}, {"Physics", ModelIconPackPhysics},
		{"text", ModelIconPackText}, {" TEXT ", ModelIconPackText}, {"unknown", DefaultModelIconPack},
	} {
		if got := NormalizeModelIconPack(tc.in); got != tc.want {
			t.Fatalf("NormalizeModelIconPack(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
	for _, tc := range []struct{ env, want string }{
		{"", DefaultModelIconPack}, {"physics", ModelIconPackPhysics},
		{" TEXT ", ModelIconPackText}, {"invalid-pack", DefaultModelIconPack},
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
	if got := LoadUIPrefs(symDir).ModelIconPack; got != DefaultModelIconPack {
		t.Fatalf("LoadUIPrefs symlink = %q, want %s fallback", got, DefaultModelIconPack)
	}
	if err := SaveUIPrefs(symDir, UIPrefs{ModelIconPack: ModelIconPackPhysics}); err == nil {
		t.Fatalf("expected SaveUIPrefs to refuse symlink overwrite")
	}
}

func TestUIPrefs_NexSwarmStatusIncludesPrefs(t *testing.T) {
	t.Setenv(EnvModelIcons, "")
	h := newMCPTestHarnessWithLS(t, nil, true)
	sid := h.init(t, "conv-prefs-coord", "Prefs Swarm", "Verify ui_prefs attachment", nil).SwarmID
	if prefs, ok := h.sc(t, "conv-prefs-coord", "nex_swarm_status", map[string]any{"swarm_id": sid})["ui_prefs"].(UIPrefs); !ok || prefs.ModelIconPack != DefaultModelIconPack {
		t.Fatalf("nex_swarm_status ui_prefs = %#v, want %s", prefs, DefaultModelIconPack)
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
		{"krypton", true}, {"kr", true}, {"hydrogen", true}, {"H", true}, {"helium", true}, {"He", true},
		{"neon", true}, {"NE", true}, {"titanium", true}, {"ti", true},
		{"argon", true}, {"ar", true}, {"off", true}, {"static", true}, {"none", true},
	} {
		if got := IsValidGraphBgTheme(tc.in); got != tc.want {
			t.Fatalf("IsValidGraphBgTheme(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
	for _, tc := range []struct{ in, want string }{
		{"", DefaultGraphBgTheme}, {"unknown", DefaultGraphBgTheme}, {"kr", GraphBgThemeKrypton},
		{"H", GraphBgThemeHydrogen}, {"hydrogen", GraphBgThemeHydrogen},
		{"He", GraphBgThemeHelium}, {"helium", GraphBgThemeHelium},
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

func TestUIPrefs_UIScaleValidationNormalizeAndPersistence(t *testing.T) {
	if DefaultUIScale != UIScaleAuto {
		t.Fatalf("DefaultUIScale = %q, want %q", DefaultUIScale, UIScaleAuto)
	}
	t.Setenv(EnvUIScale, "")
	if got := DefaultUIPrefs().UIScale; got != UIScaleAuto {
		t.Fatalf("DefaultUIPrefs().UIScale = %q, want %q", got, UIScaleAuto)
	}

	for _, tc := range []struct {
		in   string
		want bool
	}{
		{"", false}, {"   ", false}, {"bogus", false}, {"auto%", false},
		{"75", false}, {"200", false}, {"125%%", false},
		{"auto", true}, {"AUTO", true}, {" auto ", true},
		{"100", true}, {"100%", true}, {" 100% ", true},
		{"125", true}, {"125%", true}, {" 125% ", true},
		{"150", true}, {"150%", true}, {" 150% ", true},
	} {
		if got := IsValidUIScale(tc.in); got != tc.want {
			t.Fatalf("IsValidUIScale(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}

	for _, tc := range []struct{ in, want string }{
		{"", UIScaleAuto}, {"   ", UIScaleAuto}, {"bogus", UIScaleAuto}, {"auto%", UIScaleAuto},
		{"200", UIScaleAuto}, {"auto", UIScaleAuto}, {" AUTO ", UIScaleAuto},
		{"100", UIScale100}, {"100%", UIScale100}, {" 100% ", UIScale100},
		{"125", UIScale125}, {"125%", UIScale125}, {" 125% ", UIScale125},
		{"150", UIScale150}, {"150%", UIScale150}, {" 150% ", UIScale150},
	} {
		if got := NormalizeUIScale(tc.in); got != tc.want {
			t.Fatalf("NormalizeUIScale(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	dir := t.TempDir()
	t.Setenv(EnvUIScale, "125%")
	if got := LoadUIPrefs(dir).UIScale; got != UIScale125 {
		t.Fatalf("LoadUIPrefs env fallback = %q, want %q", got, UIScale125)
	}
	t.Setenv(EnvUIScale, "")

	if err := SaveUIPrefs(dir, UIPrefs{
		ModelIconPack:    ModelIconPackPhysics,
		GraphOrientation: GraphOrientationLR,
		UIScale:          "125%",
	}); err != nil {
		t.Fatalf("SaveUIPrefs: %v", err)
	}
	loaded := LoadUIPrefs(dir)
	if loaded.UIScale != UIScale125 || loaded.ModelIconPack != ModelIconPackPhysics || loaded.GraphOrientation != GraphOrientationLR {
		t.Fatalf("LoadUIPrefs after save = %+v, want ui_scale=125 + physics + LR", loaded)
	}

	// Partial JSON on disk preserves existing fields and normalizes ui_scale.
	prefsPath := filepath.Join(dir, "ui_prefs.json")
	mustWriteFile(t, prefsPath, []byte(`{"model_icon_pack":"text","ui_scale":"150%"}`), 0o600)
	partial := LoadUIPrefs(dir)
	if partial.UIScale != UIScale150 || partial.ModelIconPack != ModelIconPackText || partial.GraphOrientation != GraphOrientationTD {
		t.Fatalf("LoadUIPrefs partial = %+v, want ui_scale=150 + text + TD", partial)
	}

	// Invalid ui_scale on disk falls back to DefaultUIPrefs().UIScale while keeping valid sibling fields.
	t.Setenv(EnvUIScale, "100")
	mustWriteFile(t, prefsPath, []byte(`{"model_icon_pack":"physics","ui_scale":"bogus"}`), 0o600)
	fallback := LoadUIPrefs(dir)
	if fallback.UIScale != UIScale100 || fallback.ModelIconPack != ModelIconPackPhysics {
		t.Fatalf("LoadUIPrefs invalid disk ui_scale = %+v, want ui_scale=100 + physics", fallback)
	}
}

func TestUIPrefs_SetUIPrefsUIScalePatchAndPartialPreservation(t *testing.T) {
	t.Setenv(EnvUIScale, "")
	t.Setenv(EnvModelIcons, "")
	t.Setenv(EnvGraphOrientation, "")
	h := newMCPTestHarnessWithLS(t, nil, true)
	sid := h.init(t, "conv-uiscale-coord", "UIScale Prefs", "Verify set_ui_prefs.ui_scale", nil).SwarmID

	// Initial ui_scale defaults to "auto".
	if prefs, ok := h.sc(t, "conv-uiscale-coord", "nex_swarm_status", map[string]any{"swarm_id": sid})["ui_prefs"].(UIPrefs); !ok || prefs.UIScale != UIScaleAuto {
		t.Fatalf("initial ui_prefs = %#v, want ui_scale=auto", prefs)
	}

	// Set ui_scale with trailing '%' alongside other fields.
	sc1 := h.sc(t, "conv-uiscale-coord", "nex_swarm_status", map[string]any{
		"swarm_id": sid,
		"set_ui_prefs": map[string]any{
			"model_icon_pack":   "physics",
			"graph_orientation": "LR",
			"ui_scale":          "125%",
		},
	})
	p1, ok := sc1["ui_prefs"].(UIPrefs)
	if !ok || p1.UIScale != UIScale125 || p1.ModelIconPack != ModelIconPackPhysics || p1.GraphOrientation != GraphOrientationLR {
		t.Fatalf("after 125%% patch ui_prefs = %#v", sc1["ui_prefs"])
	}

	// Partial update to another field preserves ui_scale.
	sc2 := h.sc(t, "conv-uiscale-coord", "nex_swarm_status", map[string]any{
		"swarm_id":     sid,
		"set_ui_prefs": map[string]any{"progress_style": "studio"},
	})
	p2, ok := sc2["ui_prefs"].(UIPrefs)
	if !ok || p2.UIScale != UIScale125 || p2.ProgressStyle != ProgressStyleStudio || p2.ModelIconPack != ModelIconPackPhysics || p2.GraphOrientation != GraphOrientationLR {
		t.Fatalf("partial sibling patch clobbered ui_scale: %#v", sc2["ui_prefs"])
	}

	// Partial update to ui_scale updates it while preserving other persisted fields, and empty string is a no-op.
	sc3 := h.sc(t, "conv-uiscale-coord", "nex_swarm_status", map[string]any{
		"swarm_id":     sid,
		"set_ui_prefs": map[string]any{"ui_scale": "150"},
	})
	p3, ok := sc3["ui_prefs"].(UIPrefs)
	if !ok || p3.UIScale != UIScale150 || p3.ProgressStyle != ProgressStyleStudio || p3.ModelIconPack != ModelIconPackPhysics {
		t.Fatalf("partial ui_scale patch mismatch: %#v", sc3["ui_prefs"])
	}
	scEmpty := h.sc(t, "conv-uiscale-coord", "nex_swarm_status", map[string]any{
		"swarm_id":     sid,
		"set_ui_prefs": map[string]any{"ui_scale": "  "},
	})
	pEmpty, ok := scEmpty["ui_prefs"].(UIPrefs)
	if !ok || pEmpty.UIScale != UIScale150 {
		t.Fatalf("empty ui_scale patch should preserve 150, got %#v", scEmpty["ui_prefs"])
	}

	// Invalid ui_scale patches fail cleanly without mutating disk state.
	for _, bad := range []any{"200", "auto%", 125} {
		res := h.Exec.Execute(context.Background(), "nex_swarm_status", map[string]any{
			"swarm_id":     sid,
			"set_ui_prefs": map[string]any{"ui_scale": bad},
		})
		if !res.IsError {
			t.Fatalf("expected error for invalid set_ui_prefs.ui_scale=%#v, got %+v", bad, res)
		}
	}
	if disk := LoadUIPrefs(h.Dir); disk.UIScale != UIScale150 || disk.ProgressStyle != ProgressStyleStudio {
		t.Fatalf("disk prefs mutated after invalid patch: %+v", disk)
	}
}

func TestUIPrefs_GraphBgTextureValidationNormalizeAndPersistence(t *testing.T) {
	if DefaultGraphBgTexture != GraphBgTextureASCII {
		t.Fatalf("DefaultGraphBgTexture = %q, want %q", DefaultGraphBgTexture, GraphBgTextureASCII)
	}
	t.Setenv(EnvGraphBgTexture, "")
	if got := DefaultUIPrefs().GraphBgTexture; got != GraphBgTextureASCII {
		t.Fatalf("DefaultUIPrefs().GraphBgTexture = %q, want %q", got, GraphBgTextureASCII)
	}

	canonicalTextures := []string{
		GraphBgTextureStrokes,
		GraphBgTextureASCII,
		GraphBgTextureBraille,
		GraphBgTextureHex,
		GraphBgTextureKatakana,
		GraphBgTextureCircuit,
		GraphBgTextureHalftone,
		GraphBgTextureBlocks,
		GraphBgTextureRunes,
		GraphBgTextureTopo,
	}
	for _, tex := range canonicalTextures {
		if !IsValidGraphBgTexture(tex) {
			t.Fatalf("IsValidGraphBgTexture(%q) = false, want true", tex)
		}
		if !IsValidGraphBgTexture(" " + strings.ToUpper(tex) + " ") {
			t.Fatalf("IsValidGraphBgTexture(upper/trimmed %q) = false, want true", tex)
		}
		if got := NormalizeGraphBgTexture(" " + strings.ToUpper(tex) + " "); got != tex {
			t.Fatalf("NormalizeGraphBgTexture(%q) = %q, want %q", tex, got, tex)
		}
	}

	for _, tc := range []struct {
		in   string
		want bool
	}{
		{"", false}, {"   ", false}, {"bogus", false}, {"sparkle", false}, {"krypton", false}, {"123", false},
		{"default", true}, {"flow", true}, {"dots", true}, {"contour", true}, {"contours", true}, {"matrix", true}, {"binary", true},
		{" DEFAULT ", true}, {"Flow", true}, {" DOTS ", true}, {"Contour", true}, {"CONTOURS", true}, {"Matrix", true}, {"Binary", true},
	} {
		if got := IsValidGraphBgTexture(tc.in); got != tc.want {
			t.Fatalf("IsValidGraphBgTexture(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}

	for _, tc := range []struct{ in, want string }{
		{"", DefaultGraphBgTexture},
		{"   ", DefaultGraphBgTexture},
		{"unknown", DefaultGraphBgTexture},
		{"default", GraphBgTextureStrokes},
		{" FLOW ", GraphBgTextureStrokes},
		{"dots", GraphBgTextureHalftone},
		{" DOTS ", GraphBgTextureHalftone},
		{"contour", GraphBgTextureTopo},
		{"CONTOURS", GraphBgTextureTopo},
		{"matrix", GraphBgTextureKatakana},
		{" Matrix ", GraphBgTextureKatakana},
		{"binary", GraphBgTextureHex},
		{" BINARY ", GraphBgTextureHex},
	} {
		if got := NormalizeGraphBgTexture(tc.in); got != tc.want {
			t.Fatalf("NormalizeGraphBgTexture(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	dir := t.TempDir()
	t.Setenv(EnvGraphBgTexture, "matrix")
	if got := LoadUIPrefs("").GraphBgTexture; got != GraphBgTextureKatakana {
		t.Fatalf("LoadUIPrefs(\"\") env fallback = %q, want %q", got, GraphBgTextureKatakana)
	}
	if got := ResolveGraphBgTexture(""); got != GraphBgTextureKatakana {
		t.Fatalf("ResolveGraphBgTexture(\"\") env fallback = %q, want %q", got, GraphBgTextureKatakana)
	}
	if got := LoadUIPrefs(dir).GraphBgTexture; got != GraphBgTextureKatakana {
		t.Fatalf("LoadUIPrefs(missing file) env fallback = %q, want %q", got, GraphBgTextureKatakana)
	}
	if got := ResolveGraphBgTexture(dir); got != GraphBgTextureKatakana {
		t.Fatalf("ResolveGraphBgTexture(missing file) = %q, want %q", got, GraphBgTextureKatakana)
	}
	t.Setenv(EnvGraphBgTexture, "not-a-texture")
	if got := ResolveGraphBgTexture(dir); got != DefaultGraphBgTexture {
		t.Fatalf("ResolveGraphBgTexture(invalid env) = %q, want %q", got, DefaultGraphBgTexture)
	}
	t.Setenv(EnvGraphBgTexture, "")

	for _, tex := range canonicalTextures {
		if err := SaveUIPrefs(dir, UIPrefs{ModelIconPack: ModelIconPackPhysics, GraphBgTexture: tex}); err != nil {
			t.Fatalf("SaveUIPrefs(%q): %v", tex, err)
		}
		loaded := LoadUIPrefs(dir)
		if loaded.GraphBgTexture != tex || loaded.ModelIconPack != ModelIconPackPhysics {
			t.Fatalf("LoadUIPrefs after save(%q) = %+v", tex, loaded)
		}
		if resolved := ResolveGraphBgTexture(dir); resolved != tex {
			t.Fatalf("ResolveGraphBgTexture(%q) = %q, want %q", tex, resolved, tex)
		}
	}

	// Aliases persist normalized on disk.
	for _, tc := range []struct{ in, want string }{
		{"dots", GraphBgTextureHalftone},
		{"contour", GraphBgTextureTopo},
		{"binary", GraphBgTextureHex},
		{"flow", GraphBgTextureStrokes},
	} {
		if err := SaveUIPrefs(dir, UIPrefs{ModelIconPack: ModelIconPackText, GraphBgTexture: tc.in}); err != nil {
			t.Fatalf("SaveUIPrefs alias %q: %v", tc.in, err)
		}
		if got := ResolveGraphBgTexture(dir); got != tc.want {
			t.Fatalf("ResolveGraphBgTexture after alias %q = %q, want %q", tc.in, got, tc.want)
		}
	}

	// Partial JSON on disk preserves sibling fields and normalizes alias.
	prefsPath := filepath.Join(dir, "ui_prefs.json")
	mustWriteFile(t, prefsPath, []byte(`{"model_icon_pack":"text","graph_bg_texture":"contours"}`), 0o600)
	partial := LoadUIPrefs(dir)
	if partial.GraphBgTexture != GraphBgTextureTopo || partial.ModelIconPack != ModelIconPackText || partial.GraphOrientation != GraphOrientationTD {
		t.Fatalf("LoadUIPrefs partial = %+v, want graph_bg_texture=topo + text + TD", partial)
	}

	// Invalid graph_bg_texture on disk falls back to DefaultUIPrefs().GraphBgTexture while keeping valid sibling fields.
	t.Setenv(EnvGraphBgTexture, "braille")
	mustWriteFile(t, prefsPath, []byte(`{"model_icon_pack":"physics","graph_bg_texture":"bogus"}`), 0o600)
	fallback := LoadUIPrefs(dir)
	if fallback.GraphBgTexture != GraphBgTextureBraille || fallback.ModelIconPack != ModelIconPackPhysics {
		t.Fatalf("LoadUIPrefs invalid disk graph_bg_texture = %+v, want braille + physics", fallback)
	}
	if got := ResolveGraphBgTexture(dir); got != GraphBgTextureBraille {
		t.Fatalf("ResolveGraphBgTexture invalid disk = %q, want braille", got)
	}
}

func TestUIPrefs_SetUIPrefsGraphBgTexturePatchAndPartialPreservation(t *testing.T) {
	t.Setenv(EnvGraphBgTexture, "")
	t.Setenv(EnvModelIcons, "")
	t.Setenv(EnvProgressStyle, "")
	h := newMCPTestHarnessWithLS(t, nil, true)
	sid := h.init(t, "conv-texture-coord", "Texture Prefs", "Verify set_ui_prefs.graph_bg_texture", nil).SwarmID

	if prefs, ok := h.sc(t, "conv-texture-coord", "nex_swarm_status", map[string]any{"swarm_id": sid})["ui_prefs"].(UIPrefs); !ok || prefs.GraphBgTexture != DefaultGraphBgTexture {
		t.Fatalf("initial ui_prefs = %#v, want graph_bg_texture=%s", prefs, DefaultGraphBgTexture)
	}

	sc1 := h.sc(t, "conv-texture-coord", "nex_swarm_status", map[string]any{
		"swarm_id": sid,
		"set_ui_prefs": map[string]any{
			"model_icon_pack":  "physics",
			"graph_bg_texture": "matrix",
		},
	})
	p1, ok := sc1["ui_prefs"].(UIPrefs)
	if !ok || p1.GraphBgTexture != GraphBgTextureKatakana || p1.ModelIconPack != ModelIconPackPhysics {
		t.Fatalf("after matrix patch ui_prefs = %#v", sc1["ui_prefs"])
	}

	// Sibling patch preserves graph_bg_texture.
	sc2 := h.sc(t, "conv-texture-coord", "nex_swarm_status", map[string]any{
		"swarm_id":     sid,
		"set_ui_prefs": map[string]any{"progress_style": "studio"},
	})
	p2, ok := sc2["ui_prefs"].(UIPrefs)
	if !ok || p2.GraphBgTexture != GraphBgTextureKatakana || p2.ProgressStyle != ProgressStyleStudio || p2.ModelIconPack != ModelIconPackPhysics {
		t.Fatalf("partial sibling patch clobbered graph_bg_texture: %#v", sc2["ui_prefs"])
	}

	// Whitespace graph_bg_texture patch is a no-op.
	scEmpty := h.sc(t, "conv-texture-coord", "nex_swarm_status", map[string]any{
		"swarm_id":     sid,
		"set_ui_prefs": map[string]any{"graph_bg_texture": "   "},
	})
	pEmpty, ok := scEmpty["ui_prefs"].(UIPrefs)
	if !ok || pEmpty.GraphBgTexture != GraphBgTextureKatakana {
		t.Fatalf("empty graph_bg_texture patch should preserve katakana, got %#v", scEmpty["ui_prefs"])
	}

	// Invalid graph_bg_texture patches fail without mutating disk state.
	for _, bad := range []any{"sparkle", 42} {
		res := h.Exec.Execute(context.Background(), "nex_swarm_status", map[string]any{
			"swarm_id":     sid,
			"set_ui_prefs": map[string]any{"graph_bg_texture": bad},
		})
		if !res.IsError {
			t.Fatalf("expected error for invalid set_ui_prefs.graph_bg_texture=%#v, got %+v", bad, res)
		}
	}
	if disk := LoadUIPrefs(h.Dir); disk.GraphBgTexture != GraphBgTextureKatakana || disk.ProgressStyle != ProgressStyleStudio {
		t.Fatalf("disk prefs mutated after invalid graph_bg_texture patch: %+v", disk)
	}
}

func TestUIPrefs_Stage8DefaultsLegacyPreservationAndStatePools(t *testing.T) {
	t.Setenv(EnvModelIcons, "")
	t.Setenv(EnvGraphBgTheme, "")
	t.Setenv(EnvGraphBgTexture, "")
	t.Setenv(EnvGraphStatePools, "")
	t.Setenv(EnvGraphOrientation, "")
	t.Setenv(EnvProgressStyle, "")

	def := DefaultUIPrefs()
	if def.ModelIconPack != ModelIconPackPhysics || def.GraphBgTheme != GraphBgThemeTitanium ||
		def.GraphBgTexture != GraphBgTextureASCII || !def.GraphStatePools ||
		def.GraphOrientation != GraphOrientationTD || def.ProgressStyle != ProgressStyleBreakout {
		t.Fatalf("unexpected fresh defaults: %+v", def)
	}
	for _, off := range []string{"0", "false", "FALSE", "off", "no", " Off "} {
		if ParseGraphStatePoolsEnv(off) {
			t.Fatalf("ParseGraphStatePoolsEnv(%q) = true, want false", off)
		}
	}
	for _, on := range []string{"", "1", "true", "on", "yes", "bogus"} {
		if !ParseGraphStatePoolsEnv(on) {
			t.Fatalf("ParseGraphStatePoolsEnv(%q) = false, want true", on)
		}
	}

	// Legacy ui_prefs.json without graph_state_pools preserves prior saved values and enables pools.
	dir := t.TempDir()
	prefsPath := filepath.Join(dir, uiPrefsFileName)
	mustWriteFile(t, prefsPath, []byte(`{"model_icon_pack":"elements","graph_bg_theme":"krypton","graph_bg_texture":"strokes"}`), 0o600)
	legacy := LoadUIPrefs(dir)
	if legacy.ModelIconPack != ModelIconPackElements || legacy.GraphBgTheme != GraphBgThemeKrypton ||
		legacy.GraphBgTexture != GraphBgTextureStrokes || !legacy.GraphStatePools {
		t.Fatalf("legacy prefs mismatch: %+v", legacy)
	}

	// Explicit false persists and reloads as false (not overwritten by default true).
	savedOff := legacy
	savedOff.GraphStatePools = false
	if err := SaveUIPrefs(dir, savedOff); err != nil {
		t.Fatalf("SaveUIPrefs(false): %v", err)
	}
	raw, err := os.ReadFile(prefsPath)
	if err != nil || !strings.Contains(string(raw), `"graph_state_pools": false`) {
		t.Fatalf("expected explicit graph_state_pools: false on disk, err=%v body=%s", err, raw)
	}
	reloadedOff := LoadUIPrefs(dir)
	if reloadedOff.GraphStatePools || reloadedOff.ModelIconPack != ModelIconPackElements ||
		reloadedOff.GraphBgTheme != GraphBgThemeKrypton || reloadedOff.GraphBgTexture != GraphBgTextureStrokes {
		t.Fatalf("reloaded false prefs mismatch: %+v", reloadedOff)
	}

	// Explicit true on disk overrides env=false.
	t.Setenv(EnvGraphStatePools, "false")
	savedOn := reloadedOff
	savedOn.GraphStatePools = true
	if err := SaveUIPrefs(dir, savedOn); err != nil {
		t.Fatalf("SaveUIPrefs(true): %v", err)
	}
	if got := LoadUIPrefs(dir); !got.GraphStatePools {
		t.Fatalf("explicit true on disk should override env=false, got %+v", got)
	}

	// Sibling inline set_ui_prefs patch preserves explicit graph_state_pools=false.
	t.Setenv(EnvGraphStatePools, "")
	h := newMCPTestHarnessWithLS(t, nil, true)
	sid := h.init(t, "conv-pools-coord", "Pools Prefs", "Verify partial patch keeps false", nil).SwarmID
	pOff := DefaultUIPrefs()
	pOff.GraphStatePools = false
	if err := SaveUIPrefs(h.Dir, pOff); err != nil {
		t.Fatalf("seed SaveUIPrefs: %v", err)
	}
	h.sc(t, "conv-pools-coord", "nex_swarm_status", map[string]any{
		"swarm_id":     sid,
		"set_ui_prefs": map[string]any{"progress_style": "studio"},
	})
	if got := LoadUIPrefs(h.Dir); got.GraphStatePools || got.ProgressStyle != ProgressStyleStudio {
		t.Fatalf("sibling set_ui_prefs clobbered graph_state_pools=false: %+v", got)
	}
}
