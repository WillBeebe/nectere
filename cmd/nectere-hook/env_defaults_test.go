package main

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func unsetHookTestEnv(t *testing.T, keys ...string) {
	t.Helper()
	for _, k := range keys {
		t.Setenv(k, "")
		if err := os.Unsetenv(k); err != nil {
			t.Fatalf("os.Unsetenv(%q): %v", k, err)
		}
	}
}

func writeRegularTestFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestLoadDefaultHookEnv_PluginRootDerivation(t *testing.T) {
	t.Run("derives from overlay/profile.json", func(t *testing.T) {
		root := t.TempDir()
		writeRegularTestFile(t, filepath.Join(root, "overlay", "profile.json"), `{"name":"ov"}`)
		exe := filepath.Join(root, "bin", "nectere-hook")

		env := map[string]string{}
		loadDefaultHookEnvWith(
			func() (string, error) { return exe, nil },
			func(k string) (string, bool) { v, ok := env[k]; return v, ok },
			func(k, v string) error { env[k] = v; return nil },
		)

		if env[envPluginRoot] != root {
			t.Fatalf("PLUGIN_ROOT = %q, want %q", env[envPluginRoot], root)
		}
		wantProfile := filepath.Join(root, "overlay", "profile.json")
		if env[envModelProfileFile] != wantProfile {
			t.Fatalf("%s = %q, want %q", envModelProfileFile, env[envModelProfileFile], wantProfile)
		}
	})

	t.Run("derives from plugin.json without overlay", func(t *testing.T) {
		root := t.TempDir()
		writeRegularTestFile(t, filepath.Join(root, "plugin.json"), `{"name":"nectere"}`)
		exe := filepath.Join(root, "bin", "nectere-hook")

		env := map[string]string{}
		loadDefaultHookEnvWith(
			func() (string, error) { return exe, nil },
			func(k string) (string, bool) { v, ok := env[k]; return v, ok },
			func(k, v string) error { env[k] = v; return nil },
		)

		if env[envPluginRoot] != root {
			t.Fatalf("PLUGIN_ROOT = %q, want %q", env[envPluginRoot], root)
		}
		if _, ok := env[envModelProfileFile]; ok {
			t.Fatalf("unexpected %s when overlay/profile.json is absent", envModelProfileFile)
		}
	})

	t.Run("ignores missing directory or symlink markers", func(t *testing.T) {
		root := t.TempDir()
		exe := filepath.Join(root, "bin", "nectere-hook")

		// Neither marker exists.
		env := map[string]string{}
		loadDefaultHookEnvWith(
			func() (string, error) { return exe, nil },
			func(k string) (string, bool) { v, ok := env[k]; return v, ok },
			func(k, v string) error { env[k] = v; return nil },
		)
		if _, ok := env[envPluginRoot]; ok {
			t.Fatalf("unexpected PLUGIN_ROOT when markers are missing: %q", env[envPluginRoot])
		}

		// Marker is a directory.
		if err := os.MkdirAll(filepath.Join(root, "plugin.json"), 0o755); err != nil {
			t.Fatal(err)
		}
		loadDefaultHookEnvWith(
			func() (string, error) { return exe, nil },
			func(k string) (string, bool) { v, ok := env[k]; return v, ok },
			func(k, v string) error { env[k] = v; return nil },
		)
		if _, ok := env[envPluginRoot]; ok {
			t.Fatalf("unexpected PLUGIN_ROOT when plugin.json is a directory: %q", env[envPluginRoot])
		}

		// Marker is a symlink.
		if runtime.GOOS != "windows" {
			target := filepath.Join(t.TempDir(), "real-profile.json")
			writeRegularTestFile(t, target, `{}`)
			if err := os.MkdirAll(filepath.Join(root, "overlay"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, filepath.Join(root, "overlay", "profile.json")); err != nil {
				t.Fatal(err)
			}
			loadDefaultHookEnvWith(
				func() (string, error) { return exe, nil },
				func(k string) (string, bool) { v, ok := env[k]; return v, ok },
				func(k, v string) error { env[k] = v; return nil },
			)
			if _, ok := env[envPluginRoot]; ok {
				t.Fatalf("unexpected PLUGIN_ROOT when overlay/profile.json is a symlink: %q", env[envPluginRoot])
			}
		}
	})

	t.Run("explicit empty PLUGIN_ROOT prevents derivation and overlay loading", func(t *testing.T) {
		root := t.TempDir()
		writeRegularTestFile(t, filepath.Join(root, "plugin.json"), `{}`)
		writeRegularTestFile(t, filepath.Join(root, "overlay", "profile.json"), `{}`)
		exe := filepath.Join(root, "bin", "nectere-hook")

		env := map[string]string{envPluginRoot: ""}
		loadDefaultHookEnvWith(
			func() (string, error) { return exe, nil },
			func(k string) (string, bool) { v, ok := env[k]; return v, ok },
			func(k, v string) error { env[k] = v; return nil },
		)
		if v, ok := env[envPluginRoot]; !ok || v != "" {
			t.Fatalf("PLUGIN_ROOT = (%q, %v), want (\"\", true)", v, ok)
		}
		if _, ok := env[envModelProfileFile]; ok {
			t.Fatalf("overlay defaults must not load when PLUGIN_ROOT is explicitly empty")
		}
	})
}

func TestLoadDefaultHookEnv_OverlayFilesAndSymlinkRejection(t *testing.T) {
	root := t.TempDir()
	profilePath := filepath.Join(root, "overlay", "profile.json")
	tapersPath := filepath.Join(root, "overlay", "model-tapers", "bundle.json")
	guidesPath := filepath.Join(root, "overlay", "model-guides", "bundle.json")

	writeRegularTestFile(t, profilePath, `{"name":"ov"}`)
	writeRegularTestFile(t, tapersPath, `{}`)
	writeRegularTestFile(t, guidesPath, `{}`)

	unsetHookTestEnv(t, envPluginData, envModelProfileFile, envModelTapers, envModelGuides)
	t.Setenv(envPluginRoot, root)
	loadDefaultHookEnv()

	if got := os.Getenv(envModelProfileFile); got != profilePath {
		t.Fatalf("%s = %q, want %q", envModelProfileFile, got, profilePath)
	}
	if got := os.Getenv(envModelTapers); got != tapersPath {
		t.Fatalf("%s = %q, want %q", envModelTapers, got, tapersPath)
	}
	if got := os.Getenv(envModelGuides); got != guidesPath {
		t.Fatalf("%s = %q, want %q", envModelGuides, got, guidesPath)
	}

	if runtime.GOOS != "windows" {
		symRoot := t.TempDir()
		realFile := filepath.Join(t.TempDir(), "real.json")
		writeRegularTestFile(t, realFile, `{}`)
		for _, rel := range []string{
			filepath.Join("overlay", "profile.json"),
			filepath.Join("overlay", "model-tapers", "bundle.json"),
			filepath.Join("overlay", "model-guides", "bundle.json"),
		} {
			dest := filepath.Join(symRoot, rel)
			if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(realFile, dest); err != nil {
				t.Fatal(err)
			}
		}

		unsetHookTestEnv(t, envModelProfileFile, envModelTapers, envModelGuides)
		t.Setenv(envPluginRoot, symRoot)
		loadDefaultHookEnv()
		for _, k := range []string{envModelProfileFile, envModelTapers, envModelGuides} {
			if v, ok := os.LookupEnv(k); ok {
				t.Fatalf("symlinked %s must be skipped, got %q", k, v)
			}
		}
	}
}

func TestLoadDefaultHookEnv_LocalEnvParsingSecurityAndPrecedence(t *testing.T) {
	dataDir := t.TempDir()
	root := t.TempDir()
	pwnSentinel := filepath.Join(t.TempDir(), "pwned")

	writeRegularTestFile(t, filepath.Join(root, "overlay", "profile.json"), `{"name":"ov"}`)
	writeRegularTestFile(t, filepath.Join(root, "overlay", "model-tapers", "bundle.json"), `{}`)
	writeRegularTestFile(t, filepath.Join(root, "overlay", "model-guides", "bundle.json"), `{}`)

	localEnv := strings.Join([]string{
		"\ufeff# comment line",
		"   # indented comment",
		"",
		"PLAIN_KEY=plain_value",
		"export EXPORTED_KEY=\"quoted value\"",
		"export\tSINGLE_QUOTED='single \"inner\" value'",
		"DOUBLE_WITH_SINGLE=\"double 'inner' value\"",
		"INLINE_COMMENT=before_hash # trailing comment",
		"QUOTED_HASH=\"keep # hash\"",
		"QUOTED_AFTER_COMMENT=\"clean\" # comment",
		"UNMATCHED_QUOTE=\"unclosed",
		"MISMATCH_QUOTE=\"mismatch'",
		"EMPTY_VALUE=",
		"OVERRIDE_IN_FILE=first",
		"OVERRIDE_IN_FILE=second",
		"export=1",
		"exported_var=yes",
		"_UNDERSCORE_123=ok",
		"CMD_SUB=$(touch " + pwnSentinel + ")",
		"BACKTICK_SUB=`touch " + pwnSentinel + "`",
		"VAR_EXPANSION=$HOME/not-expanded",
		"CALLER_WINS=from-local-env",
		"CALLER_EMPTY_WINS=from-local-env",
		"NECTERE_MODEL_TAPERS=/from/local/tapers.json",
		"NECTERE_MODEL_GUIDES=\"\"",
		"LD_PRELOAD=/tmp/evil.so",
		"LD_LIBRARY_PATH=/tmp/evil",
		"DYLD_INSERT_LIBRARIES=/tmp/evil.dylib",
		"DYLD_LIBRARY_PATH=/tmp/evil",
		"ld_preload=/tmp/evil-lower.so",
		"1INVALID=bad",
		"BAD-HYPHEN=bad",
		"BAD SPACE=bad",
		"SPACE_EQ = bad",
		"=missingkey",
		"no_equals_sign",
		"export NO_EQUALS",
	}, "\r\n")
	writeRegularTestFile(t, filepath.Join(dataDir, "local.env"), localEnv)

	unsetHookTestEnv(t,
		"PLAIN_KEY", "EXPORTED_KEY", "SINGLE_QUOTED", "DOUBLE_WITH_SINGLE",
		"INLINE_COMMENT", "QUOTED_HASH", "QUOTED_AFTER_COMMENT",
		"UNMATCHED_QUOTE", "MISMATCH_QUOTE", "EMPTY_VALUE", "OVERRIDE_IN_FILE",
		"export", "exported_var", "_UNDERSCORE_123",
		"CMD_SUB", "BACKTICK_SUB", "VAR_EXPANSION",
		"LD_PRELOAD", "LD_LIBRARY_PATH", "DYLD_INSERT_LIBRARIES", "DYLD_LIBRARY_PATH", "ld_preload",
		envModelProfileFile, envModelTapers, envModelGuides,
	)
	t.Setenv(envPluginData, dataDir)
	t.Setenv(envPluginRoot, root)
	t.Setenv("CALLER_WINS", "from-caller")
	t.Setenv("CALLER_EMPTY_WINS", "")
	t.Setenv(envModelProfileFile, "") // Explicit empty caller env must beat overlay/profile.json.

	loadDefaultHookEnv()

	wantValues := map[string]string{
		"PLAIN_KEY":            "plain_value",
		"EXPORTED_KEY":         "quoted value",
		"SINGLE_QUOTED":        `single "inner" value`,
		"DOUBLE_WITH_SINGLE":   `double 'inner' value`,
		"INLINE_COMMENT":       "before_hash",
		"QUOTED_HASH":          "keep # hash",
		"QUOTED_AFTER_COMMENT": "clean",
		"UNMATCHED_QUOTE":      `"unclosed`,
		"MISMATCH_QUOTE":       `"mismatch'`,
		"EMPTY_VALUE":          "",
		"OVERRIDE_IN_FILE":     "second",
		"export":               "1",
		"exported_var":         "yes",
		"_UNDERSCORE_123":      "ok",
		"CMD_SUB":              "$(touch " + pwnSentinel + ")",
		"BACKTICK_SUB":         "`touch " + pwnSentinel + "`",
		"VAR_EXPANSION":        "$HOME/not-expanded",
		"CALLER_WINS":          "from-caller",
		"CALLER_EMPTY_WINS":    "",
		envModelProfileFile:    "",
		envModelTapers:         "/from/local/tapers.json",
		envModelGuides:         "",
	}
	for k, want := range wantValues {
		got, ok := os.LookupEnv(k)
		if !ok || got != want {
			t.Errorf("%s = (%q, %v), want (%q, true)", k, got, ok, want)
		}
	}

	if _, err := os.Stat(pwnSentinel); !os.IsNotExist(err) {
		t.Fatalf("shell command substitution executed unexpectedly: stat err=%v", err)
	}

	for _, blocked := range []string{
		"LD_PRELOAD", "LD_LIBRARY_PATH", "DYLD_INSERT_LIBRARIES", "DYLD_LIBRARY_PATH", "ld_preload",
		"1INVALID", "BAD-HYPHEN", "BAD SPACE", "SPACE_EQ", "NO_EQUALS",
	} {
		if v, ok := os.LookupEnv(blocked); ok {
			t.Errorf("blocked/invalid key %s unexpectedly set to %q", blocked, v)
		}
	}
}

func TestLoadDefaultHookEnv_LocalEnvOnlyWhenPluginDataNonEmptyAndRegular(t *testing.T) {
	t.Run("skips when PLUGIN_DATA is empty or whitespace", func(t *testing.T) {
		unsetHookTestEnv(t, "SHOULD_NOT_LOAD")
		t.Setenv(envPluginRoot, "")
		for _, val := range []string{"", "   "} {
			t.Setenv(envPluginData, val)
			loadDefaultHookEnv()
		}
		if _, ok := os.LookupEnv("SHOULD_NOT_LOAD"); ok {
			t.Fatal("local.env should not be read when PLUGIN_DATA is empty")
		}
	})

	t.Run("skips symlink and directory local.env", func(t *testing.T) {
		dataDir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dataDir, "local.env"), 0o755); err != nil {
			t.Fatal(err)
		}
		unsetHookTestEnv(t, "DIR_SECRET")
		t.Setenv(envPluginRoot, "")
		t.Setenv(envPluginData, dataDir)
		loadDefaultHookEnv()
		if _, ok := os.LookupEnv("DIR_SECRET"); ok {
			t.Fatal("directory local.env must be skipped")
		}

		if runtime.GOOS != "windows" {
			symDir := t.TempDir()
			target := filepath.Join(t.TempDir(), "real.env")
			writeRegularTestFile(t, target, "SYMLINK_SECRET=leaked\n")
			if err := os.Symlink(target, filepath.Join(symDir, "local.env")); err != nil {
				t.Fatal(err)
			}
			unsetHookTestEnv(t, "SYMLINK_SECRET")
			t.Setenv(envPluginData, symDir)
			loadDefaultHookEnv()
			if _, ok := os.LookupEnv("SYMLINK_SECRET"); ok {
				t.Fatal("symlink local.env must be skipped")
			}
		}
	})

	t.Run("local.env PLUGIN_ROOT feeds overlay defaults when caller PLUGIN_ROOT is unset", func(t *testing.T) {
		root := t.TempDir()
		dataDir := t.TempDir()
		writeRegularTestFile(t, filepath.Join(root, "overlay", "profile.json"), `{"name":"local-root"}`)
		writeRegularTestFile(t, filepath.Join(dataDir, "local.env"), envPluginRoot+"="+root+"\n")

		unsetHookTestEnv(t, envPluginRoot, envModelProfileFile, envModelTapers, envModelGuides)
		t.Setenv(envPluginData, dataDir)
		loadDefaultHookEnv()

		if got := os.Getenv(envPluginRoot); got != root {
			t.Fatalf("PLUGIN_ROOT = %q, want %q", got, root)
		}
		wantProfile := filepath.Join(root, "overlay", "profile.json")
		if got := os.Getenv(envModelProfileFile); got != wantProfile {
			t.Fatalf("%s = %q, want %q", envModelProfileFile, got, wantProfile)
		}
	})
}

func TestLoadDefaultHookEnv_StartupRegistersProfileHostAliases(t *testing.T) {
	root := t.TempDir()
	profilePath := filepath.Join(root, "overlay", "profile.json")
	writeRegularTestFile(t, profilePath, `{"name":"overlay","host_aliases":{"overlay-alias-host":"cursor"}}`)

	unsetHookTestEnv(t, envPluginData, envModelProfileFile, envModelTapers, envModelGuides, "NECTERE_HOST", "NECTERE_HOOK_FORMAT")
	t.Setenv(envPluginRoot, root)

	loadDefaultHookEnv()
	registerProfileHostAliasesFromEnv()

	fmtGot, evtGot, _, _ := parseHookCLI([]string{"--format=overlay-alias-host", "beforeSubmitPrompt"})
	if fmtGot != hookFormatCursor || evtGot != "before-submit-prompt" {
		t.Fatalf("parseHookCLI = (%q, %q), want (%q, %q)", fmtGot, evtGot, hookFormatCursor, "before-submit-prompt")
	}
}

func TestLoadDefaultHookEnv_AbsentFastPath(t *testing.T) {
	unsetHookTestEnv(t, envPluginRoot, envPluginData, envModelProfileFile, envModelTapers, envModelGuides)
	start := time.Now()
	for range 100 {
		loadDefaultHookEnvWith(
			func() (string, error) { return "/nonexistent/nectere/bin/nectere-hook", nil },
			os.LookupEnv,
			os.Setenv,
		)
	}
	if elapsed := time.Since(start); elapsed > 50*time.Millisecond {
		t.Fatalf("100 absent fast-path calls took %v (>50ms)", elapsed)
	}
}

func BenchmarkLoadDefaultHookEnv_AbsentFastPath(b *testing.B) {
	b.Setenv(envPluginRoot, "")
	b.Setenv(envPluginData, "")
	for b.Loop() {
		loadDefaultHookEnv()
	}
}
