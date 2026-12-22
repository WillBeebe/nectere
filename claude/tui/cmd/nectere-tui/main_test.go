package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/claude/tui/internal/tui"
)

func TestParseAllCLIFlags(t *testing.T) {
	var stderr bytes.Buffer
	args := []string{
		"--host", "gemini",
		"--data-dir", "/tmp/data",
		"--runtime-file", "/tmp/data/runtime.json",
		"--no-daemon",
		"--session-id", "sess-uuid-1234",
		"--resume",
		"--fork-from", "sess-parent",
		"--swarm", "sw-99",
		"--model", "opus",
		"--effort", "xhigh",
		"--permission-mode", "plan",
		"--cwd", "/tmp/work",
		"--claude-bin", "/usr/bin/true",
		"--strict-mcp=false",
		"--extra-mcp-config", "/tmp/a.json",
		"--extra-mcp-config", "/tmp/b.json",
		"--disable-all-hooks",
		"--no-wake",
		"--no-mouse",
		"--notify", "desktop",
		"--version",
		"hello", "world",
	}
	opts, err := parseCLIOptions(args, &stderr)
	if err != nil {
		t.Fatalf("parseCLIOptions failed: %v (%s)", err, stderr.String())
	}

	if opts.Host != "gemini" || opts.DataDir != "/tmp/data" || opts.RuntimeFile != "/tmp/data/runtime.json" {
		t.Fatalf("unexpected daemon flags: %+v", opts)
	}
	if !opts.NoDaemon || opts.SessionID != "sess-uuid-1234" || !opts.Resume || opts.ForkFrom != "sess-parent" {
		t.Fatalf("unexpected session/daemon flags: %+v", opts)
	}
	if opts.SwarmID != "sw-99" || opts.Model != "opus" || opts.Effort != "xhigh" || opts.PermissionMode != "plan" {
		t.Fatalf("unexpected model/swarm flags: %+v", opts)
	}
	if opts.Cwd != "/tmp/work" || opts.ClaudeBin != "/usr/bin/true" || opts.StrictMCP {
		t.Fatalf("unexpected cwd/bin/strict flags: %+v", opts)
	}
	if !slices.Equal(opts.ExtraMCPConfigs, []string{"/tmp/a.json", "/tmp/b.json"}) {
		t.Fatalf("unexpected ExtraMCPConfigs: %v", opts.ExtraMCPConfigs)
	}
	if !opts.DisableAllHooks || !opts.NoWake || !opts.NoMouse || opts.NotifyMode != tui.NotifyDesktop || !opts.Version || opts.InitialPrompt != "hello world" {
		t.Fatalf("unexpected trailing flags: %+v", opts)
	}
}

func TestParseNotifyFlagAndEnv(t *testing.T) {
	t.Setenv(tui.EnvNotify, "")
	var stderr bytes.Buffer
	opts, err := parseCLIOptions(nil, &stderr)
	if err != nil {
		t.Fatalf("default parse failed: %v", err)
	}
	if opts.NotifyMode != tui.NotifyBell {
		t.Fatalf("default NotifyMode = %q, want bell", opts.NotifyMode)
	}

	t.Setenv(tui.EnvNotify, "desktop")
	opts, err = parseCLIOptions(nil, &stderr)
	if err != nil || opts.NotifyMode != tui.NotifyDesktop {
		t.Fatalf("env NotifyMode = (%q, %v), want (desktop, nil)", opts.NotifyMode, err)
	}

	opts, err = parseCLIOptions([]string{"--notify=off"}, &stderr)
	if err != nil || opts.NotifyMode != tui.NotifyOff {
		t.Fatalf("flag override NotifyMode = (%q, %v), want (off, nil)", opts.NotifyMode, err)
	}

	stderr.Reset()
	if _, err := parseCLIOptions([]string{"--notify=invalid"}, &stderr); err == nil {
		t.Fatalf("expected invalid --notify value to fail")
	}
}

func TestParseRejectsBareResume(t *testing.T) {
	cases := [][]string{
		{"--resume"},
		{"--resume=true"},
		{"--resume", "hello world"},
		{"--resume", "hello", "world"},
	}
	for _, args := range cases {
		var stderr bytes.Buffer
		opts, err := parseCLIOptions(args, &stderr)
		if err == nil || opts != nil {
			t.Fatalf("expected bare resume args %v to fail, got opts=%+v err=%v", args, opts, err)
		}
		if !strings.Contains(err.Error(), "session ID") || !strings.Contains(stderr.String(), "session ID") {
			t.Fatalf("expected clear session ID error for %v, err=%v stderr=%q", args, err, stderr.String())
		}
	}

	// Valid resume forms must still succeed.
	validCases := []struct {
		args      []string
		wantSess  string
		wantFork  string
		wantResum bool
	}{
		{[]string{"--resume=sess-eq-1"}, "sess-eq-1", "", true},
		{[]string{"--resume", "sess-pos-2"}, "sess-pos-2", "", true},
		{[]string{"--resume", "--session-id", "sess-flag-3"}, "sess-flag-3", "", true},
		{[]string{"--resume", "--fork-from", "sess-parent-4"}, "", "sess-parent-4", true},
		{[]string{"--resume=false"}, "", "", false},
	}
	for _, tc := range validCases {
		var stderr bytes.Buffer
		opts, err := parseCLIOptions(tc.args, &stderr)
		if err != nil {
			t.Fatalf("expected valid args %v to succeed, got err=%v (%s)", tc.args, err, stderr.String())
		}
		if opts.Resume != tc.wantResum || opts.SessionID != tc.wantSess || opts.ForkFrom != tc.wantFork {
			t.Fatalf("args %v parsed as %+v, want resume=%v sid=%q fork=%q", tc.args, opts, tc.wantResum, tc.wantSess, tc.wantFork)
		}
	}
}

func TestBuildProgramOptionsNoMouse(t *testing.T) {
	defaultOpts := buildProgramOptions(&cliOptions{NoMouse: false})
	if len(defaultOpts) != 2 {
		t.Fatalf("expected 2 program options (alt screen + mouse) by default, got %d", len(defaultOpts))
	}
	noMouseOpts := buildProgramOptions(&cliOptions{NoMouse: true})
	if len(noMouseOpts) != 1 {
		t.Fatalf("expected 1 program option (alt screen only) with --no-mouse, got %d", len(noMouseOpts))
	}
}

func TestParseDefaultsAndResumePositionalID(t *testing.T) {
	var stderr bytes.Buffer
	opts, err := parseCLIOptions(nil, &stderr)
	if err != nil {
		t.Fatalf("parse defaults failed: %v", err)
	}
	if opts.Host != "claude" || opts.PermissionMode != "default" || !opts.StrictMCP {
		t.Fatalf("unexpected defaults: %+v", opts)
	}

	opts2, err := parseCLIOptions([]string{"--resume", "sess-abc-999"}, &stderr)
	if err != nil {
		t.Fatalf("parse --resume positional failed: %v", err)
	}
	if !opts2.Resume || opts2.SessionID != "sess-abc-999" || opts2.InitialPrompt != "" {
		t.Fatalf("unexpected --resume positional parse: %+v", opts2)
	}
}

func TestRunMainVersionAndStagedDirCleanupOnStartFailure(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runMain([]string{"--version"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("expected exit 0 on --version, got %d (%s)", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "nectere-tui "+Version) {
		t.Fatalf("unexpected version output: %q", stdout.String())
	}

	dataDir := t.TempDir()
	stdout.Reset()
	stderr.Reset()
	code = runMain([]string{
		"--no-daemon",
		"--data-dir", dataDir,
		"--session-id", "cleanup-check-conv",
		"--claude-bin", filepath.Join(dataDir, "nonexistent-claude"),
		"--disable-all-hooks",
	}, &stdout, &stderr)
	if code == 0 {
		t.Fatalf("expected non-zero exit when claude binary is missing")
	}

	// Verify staged config directory was cleaned up via defer.
	tuiRoot := filepath.Join(dataDir, "claude-tui")
	entries, err := os.ReadDir(tuiRoot)
	if err == nil && len(entries) > 0 {
		t.Fatalf("expected staged subdir cleaned up under %s, remaining: %+v", tuiRoot, entries)
	}
}
