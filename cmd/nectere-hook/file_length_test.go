package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func writeSource(t *testing.T, path string, lines int) {
	t.Helper()
	text := strings.Repeat("x\n", lines-1) + "x"
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestFileLengthSoftLimit(t *testing.T) {
	_, runtime := setupHookEnv(t)
	port, hits, _ := startHookListener(t, `{"overwriteResult":"workspace conflict"}`)
	writeRuntimeJSON(t, runtime, activeconv.RuntimeInfo{Port: port, Token: "test", PID: os.Getpid()})
	ws := t.TempDir()
	path := filepath.Join(ws, "large.py")
	in := hookInput{ConversationID: "alice", WorkspacePaths: []string{ws}, ToolCall: hookTC("write_file", map[string]any{"Path": path})}
	check := func(want string) {
		t.Helper()
		out := handleHook("post-tool-use", in)
		if want == "" {
			hookReq(t, len(out) == 0, "expected silent hook, got %v", out)
			return
		}
		text, _ := out["overwriteResult"].(string)
		if want == "soft" {
			hookReq(t, len(out) == 1 && strings.Contains(text, "large.py") && strings.Contains(text, "1200+ lines"), "missing 1200L soft warn: %v", out)
			return
		}
		hookReq(t, len(out) == 1 && strings.Contains(text, "large.py") && strings.Contains(text, "one cleanup pass") && strings.Contains(text, "focused tests"), "missing advice: %v", out)
	}

	writeSource(t, path, 1199)
	check("")
	writeSource(t, path, 1499)
	check("soft")
	check("") // deduped soft warn while in [1200, 1500)
	writeSource(t, path, 1500)
	in.Error = "edit failed"
	check("")
	in.Error = ""
	in.ToolCall.Name = "Read"
	check("")
	in.ToolCall.Name = "write_file"
	in.WorkspacePaths = []string{filepath.Join(ws, "other")}
	check("")
	in.WorkspacePaths = []string{ws}
	t.Setenv("NECTERE_FILE_LENGTH_ADVISORIES", "0")
	check("")
	t.Setenv("NECTERE_FILE_LENGTH_ADVISORIES", "")
	check("limit")
	writeSource(t, path, 1501)
	check("")
	in.ConversationID = "bob"
	check("limit")
	in.ConversationID = "alice"
	writeSource(t, path, 1499)
	check("") // shrinking from 1500 -> 1499 rearms 1500L without re-emitting 1200L soft warn
	writeSource(t, path, 1500)
	check("limit")
	writeSource(t, path, 1199)
	check("") // shrinking below 1200L rearms both tiers
	writeSource(t, path, 1250)
	check("soft")
	hookReq(t, hits.Load() == 0, "solo hook contacted sidecar")

	t.Setenv("NECTERE_WORKSPACE_TRACK_SOLO", "1")
	in.ConversationID = "charlie"
	out := handleHook("post-tool-use", in)
	hookReq(t, out["overwriteResult"] == "workspace conflict" && hits.Load() == 1, "workspace warning must take priority: %v", out)
}

func TestFileLengthGitGrowth(t *testing.T) {
	setupHookEnv(t)
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("requires git")
	}
	repo := t.TempDir()
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		cmd.Env = []string{"HOME=" + repo, "PATH=" + os.Getenv("PATH"), "GIT_CONFIG_NOSYSTEM=1"}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	git("init", "-q")
	ws := filepath.Join(repo, "pkg")
	if err := os.Mkdir(ws, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(ws, "old file.ts")
	writeSource(t, path, 1550)
	git("add", ".")
	git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "baseline")

	// Test the comparison independently of the hook deadline. A cold Git
	// executable can take longer to launch on a busy CI runner.
	for _, n := range []int{1550, 1501, 1551} {
		grew := grewSinceHEAD(t.Context(), ws, filepath.Base(path), n)
		hookReq(t, grew == (n > 1550), "after 1550 -> %d got grew=%t", n, grew)
	}
	hookReq(t, grewSinceHEAD(t.Context(), ws, "new.ts", 1500), "new source file should trigger advice")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	hookReq(t, !grewSinceHEAD(ctx, ws, filepath.Base(path), 1550), "timed out Git check should stay quiet")
}

func TestFileLengthExcludesShellAndReadOnly(t *testing.T) {
	baseDir, _ := setupHookEnv(t)
	ws := t.TempDir()
	path := filepath.Join(ws, "huge.go")
	writeSource(t, path, 1550)

	// 1. Bash / Shell tools must not trigger fileLengthAdvisory.
	for _, tool := range []string{"Bash", "Shell", "shell_command", "run_command", "local_shell", "powershell"} {
		out := handleHook("post-tool-use", hookInput{
			ConversationID: "shell-worker",
			WorkspacePaths: []string{ws},
			ToolCall:       hookTC(tool, map[string]any{"command": "cat " + path}),
		})
		hookReq(t, len(out) == 0, "tool %s must skip fileLengthAdvisory, got %v", tool, out)
	}

	// 2. ReadOnly flag on hookInput must suppress fileLengthAdvisory.
	roOut := handleHook("post-tool-use", hookInput{
		ConversationID: "ro-flag",
		WorkspacePaths: []string{ws},
		ReadOnly:       true,
		ToolCall:       hookTC("write_file", map[string]any{"Path": path}),
	})
	hookReq(t, len(roOut) == 0, "ReadOnly hookInput must skip fileLengthAdvisory, got %v", roOut)

	// 3. Active read-only roles (verifier / planner) in active_convs must skip fileLengthAdvisory.
	verifierConv := "conv-verifier-1"
	if err := activeconv.WriteConvMeta(baseDir, verifierConv, activeconv.Meta{
		SwarmID: "swm-ro",
		Role:    "verifier",
		Swarms: []activeconv.SwarmMetaEntry{
			{SwarmID: "swm-ro", MemberName: "@ver", Role: "verifier", Status: "active"},
		},
	}); err != nil {
		t.Fatalf("WriteConvMeta verifier: %v", err)
	}
	verOut := handleHook("post-tool-use", hookInput{
		ConversationID: verifierConv,
		WorkspacePaths: []string{ws},
		ToolCall:       hookTC("write_file", map[string]any{"Path": path}),
	})
	hookReq(t, len(verOut) == 0, "verifier active_conv must skip fileLengthAdvisory, got %v", verOut)

	// 4. Plan / Ask host permission modes normalize ReadOnly=true.
	claudeRaw := []byte(`{"session_id":"claude-plan","cwd":"` + ws + `","permission_mode":"plan","tool_name":"Write","tool_input":{"file_path":"` + path + `"}}`)
	claudeIn, _, err := parseCodexInput(claudeRaw)
	hookReq(t, err == nil && claudeIn.ReadOnly, "claude permission_mode=plan should set ReadOnly: %+v err=%v", claudeIn, err)
	_, cursorIn, _, err := parseCursorInput([]byte(`{"conversation_id":"cur-plan","workspace_roots":["`+ws+`"],"composer_mode":"plan","tool_name":"Write","tool_input":{"file_path":"`+path+`"}}`), "post-tool-use")
	hookReq(t, err == nil && cursorIn.ReadOnly, "cursor composer_mode=plan should set ReadOnly: %+v err=%v", cursorIn, err)
}

func TestPruneStaleFileLengthFiles(t *testing.T) {
	baseDir, _ := setupHookEnv(t)
	dir := filepath.Join(baseDir, "file_length")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	staleJSON := filepath.Join(dir, "stale.json")
	freshJSON := filepath.Join(dir, "fresh.json")
	keepJSON := filepath.Join(dir, "keep.json")
	staleTmp := filepath.Join(dir, "state.tmp-123")
	freshTmp := filepath.Join(dir, "state.tmp-456")
	subDir := filepath.Join(dir, "subdir.json")
	for _, f := range []string{staleJSON, freshJSON, keepJSON, staleTmp, freshTmp} {
		if err := os.WriteFile(f, []byte("[]"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(subDir, 0o700); err != nil {
		t.Fatal(err)
	}
	symPath := filepath.Join(dir, "sym.json")
	_ = os.Symlink(freshJSON, symPath)

	oldJSONTime := now.Add(-fileLengthStateMaxAge - time.Hour)
	oldTmpTime := now.Add(-fileLengthTmpMaxAge - time.Minute)
	_ = os.Chtimes(staleJSON, oldJSONTime, oldJSONTime)
	_ = os.Chtimes(keepJSON, oldJSONTime, oldJSONTime)
	_ = os.Chtimes(staleTmp, oldTmpTime, oldTmpTime)

	pruneStaleFileLengthFiles(dir, "keep.json", now)

	_, errStale := os.Stat(staleJSON)
	_, errTmp := os.Stat(staleTmp)
	hookReq(t, os.IsNotExist(errStale), "stale .json should be pruned")
	hookReq(t, os.IsNotExist(errTmp), "stale .tmp- should be pruned")
	for _, keep := range []string{freshJSON, keepJSON, freshTmp, subDir, symPath} {
		if _, err := os.Lstat(keep); err != nil {
			t.Fatalf("expected %s to be preserved: %v", keep, err)
		}
	}
}
