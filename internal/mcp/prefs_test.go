package mcp

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestUIPrefs_NormalizeAndEnvFallback(t *testing.T) {
	if IsValidModelIconPack("") || IsValidModelIconPack("bogus") || IsValidModelIconPack("nerd") {
		t.Fatalf("expected empty/bogus/nerd icon packs to be invalid")
	}
	for _, valid := range []string{"elements", "physics", "text", " ELEMENTS ", "Physics", "TeXt"} {
		if !IsValidModelIconPack(valid) {
			t.Fatalf("expected %q to be valid", valid)
		}
	}

	cases := []struct {
		in   string
		want string
	}{
		{"", ModelIconPackElements},
		{"   ", ModelIconPackElements},
		{"elements", ModelIconPackElements},
		{" ELEMENTS ", ModelIconPackElements},
		{"physics", ModelIconPackPhysics},
		{"Physics", ModelIconPackPhysics},
		{"text", ModelIconPackText},
		{" TEXT ", ModelIconPackText},
		{"unknown", ModelIconPackElements},
	}
	for _, tc := range cases {
		if got := NormalizeModelIconPack(tc.in); got != tc.want {
			t.Fatalf("NormalizeModelIconPack(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	t.Setenv(EnvModelIcons, "")
	if got := LoadUIPrefs(""); got.ModelIconPack != ModelIconPackElements {
		t.Fatalf("LoadUIPrefs(\"\") with empty env = %q, want elements", got.ModelIconPack)
	}

	t.Setenv(EnvModelIcons, "physics")
	if got := LoadUIPrefs(""); got.ModelIconPack != ModelIconPackPhysics {
		t.Fatalf("LoadUIPrefs(\"\") with env=physics = %q, want physics", got.ModelIconPack)
	}

	t.Setenv(EnvModelIcons, " TEXT ")
	if got := LoadUIPrefs(""); got.ModelIconPack != ModelIconPackText {
		t.Fatalf("LoadUIPrefs(\"\") with env=text = %q, want text", got.ModelIconPack)
	}

	t.Setenv(EnvModelIcons, "invalid-pack")
	if got := LoadUIPrefs(""); got.ModelIconPack != ModelIconPackElements {
		t.Fatalf("LoadUIPrefs(\"\") with invalid env = %q, want elements", got.ModelIconPack)
	}
}

func TestUIPrefs_SaveAndLoadAtomic(t *testing.T) {
	if err := SaveUIPrefs("", UIPrefs{ModelIconPack: ModelIconPackPhysics}); err == nil {
		t.Fatalf("expected SaveUIPrefs with empty dataDir to return error")
	}

	dir := t.TempDir()
	t.Setenv(EnvModelIcons, ModelIconPackText)

	// Missing file falls back to env.
	if got := LoadUIPrefs(dir); got.ModelIconPack != ModelIconPackText {
		t.Fatalf("LoadUIPrefs missing file = %q, want text (env fallback)", got.ModelIconPack)
	}

	// Save persists atomically with mode 0600 and overrides env fallback.
	if err := SaveUIPrefs(dir, UIPrefs{ModelIconPack: ModelIconPackPhysics}); err != nil {
		t.Fatalf("SaveUIPrefs(physics): %v", err)
	}
	prefsPath := filepath.Join(dir, "ui_prefs.json")
	info, err := os.Stat(prefsPath)
	if err != nil {
		t.Fatalf("Stat(%s): %v", prefsPath, err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("ui_prefs.json mode = %04o, want 0600", perm)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, ent := range entries {
		if strings.Contains(ent.Name(), ".tmp.") {
			t.Fatalf("unexpected leftover temp file %q", ent.Name())
		}
	}
	if got := LoadUIPrefs(dir); got.ModelIconPack != ModelIconPackPhysics {
		t.Fatalf("LoadUIPrefs after save = %q, want physics", got.ModelIconPack)
	}

	// Overwrite updates cleanly and maintains 0600 permissions.
	if err := SaveUIPrefs(dir, UIPrefs{ModelIconPack: "TEXT"}); err != nil {
		t.Fatalf("SaveUIPrefs(TEXT): %v", err)
	}
	if got := LoadUIPrefs(dir); got.ModelIconPack != ModelIconPackText {
		t.Fatalf("LoadUIPrefs after overwrite = %q, want text", got.ModelIconPack)
	}
	if info, err := os.Stat(prefsPath); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("ui_prefs.json mode after overwrite = %v err=%v, want 0600", info, err)
	}

	// Corrupt JSON falls back cleanly to env/default.
	if err := os.WriteFile(prefsPath, []byte("{not-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := LoadUIPrefs(dir); got.ModelIconPack != ModelIconPackText {
		t.Fatalf("LoadUIPrefs corrupt file = %q, want text (env fallback)", got.ModelIconPack)
	}

	// Symlink target is rejected on both load and save.
	symDir := t.TempDir()
	victim := filepath.Join(symDir, "victim.json")
	if err := os.WriteFile(victim, []byte(`{"model_icon_pack":"text"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	symTarget := filepath.Join(symDir, "ui_prefs.json")
	if err := os.Symlink(victim, symTarget); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	t.Setenv(EnvModelIcons, "")
	if got := LoadUIPrefs(symDir); got.ModelIconPack != ModelIconPackElements {
		t.Fatalf("LoadUIPrefs symlink = %q, want elements fallback", got.ModelIconPack)
	}
	if err := SaveUIPrefs(symDir, UIPrefs{ModelIconPack: ModelIconPackPhysics}); err == nil {
		t.Fatalf("expected SaveUIPrefs to refuse symlink overwrite")
	}
}

func TestUIPrefs_NexSwarmStatusIncludesPrefs(t *testing.T) {
	t.Setenv(EnvModelIcons, "")
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	tok := "prefs-mcp-token"
	exec := &Executor{
		Swarms:  mgr,
		DataDir: dir,
		Token:   tok,
	}
	call := newSignedHelper(t, exec, tok)

	initRes := call("conv-prefs-coord", "nex_swarm_init", map[string]any{
		"title":        "Prefs Swarm",
		"goal_purpose": "Verify ui_prefs attachment",
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init failed: %+v", initRes)
	}
	snap, ok := initRes.StructuredContent.(*swarm.SwarmSnapshot)
	if !ok || snap == nil {
		t.Fatalf("nex_swarm_init StructuredContent type = %T, want *swarm.SwarmSnapshot", initRes.StructuredContent)
	}

	// Before saving ui_prefs.json, nex_swarm_status includes default ui_prefs.
	stRes := call("conv-prefs-coord", "nex_swarm_status", map[string]any{
		"swarm_id": snap.SwarmID,
	})
	if stRes.IsError {
		t.Fatalf("nex_swarm_status failed: %+v", stRes)
	}
	stMap, ok := stRes.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("nex_swarm_status StructuredContent type = %T, want map[string]any", stRes.StructuredContent)
	}
	prefs, ok := stMap["ui_prefs"].(UIPrefs)
	if !ok || prefs.ModelIconPack != ModelIconPackElements {
		t.Fatalf("nex_swarm_status ui_prefs = %#v, want elements", stMap["ui_prefs"])
	}

	// After saving ui_prefs.json, nex_swarm_status reflects updated preference.
	if err := SaveUIPrefs(dir, UIPrefs{ModelIconPack: ModelIconPackPhysics}); err != nil {
		t.Fatal(err)
	}
	stRes2 := exec.Execute(context.Background(), "nex_swarm_status", map[string]any{
		"swarm_id": snap.SwarmID,
	})
	if stRes2.IsError {
		t.Fatalf("nex_swarm_status after save failed: %+v", stRes2)
	}
	stMap2, ok := stRes2.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("nex_swarm_status StructuredContent type = %T", stRes2.StructuredContent)
	}
	prefs2, ok := stMap2["ui_prefs"].(UIPrefs)
	if !ok || prefs2.ModelIconPack != ModelIconPackPhysics {
		t.Fatalf("nex_swarm_status ui_prefs after save = %#v, want physics", stMap2["ui_prefs"])
	}
}
