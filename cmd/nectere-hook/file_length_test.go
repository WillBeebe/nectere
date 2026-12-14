package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/activeconv"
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
	check := func(want bool) {
		t.Helper()
		out := handleHook("post-tool-use", in)
		if !want {
			hookReq(t, len(out) == 0, "expected silent hook, got %v", out)
			return
		}
		text, _ := out["overwriteResult"].(string)
		hookReq(t, len(out) == 1 && strings.Contains(text, "large.py") && strings.Contains(text, "one cleanup pass") && strings.Contains(text, "focused tests"), "missing advice: %v", out)
	}

	writeSource(t, path, 1499)
	check(false)
	writeSource(t, path, 1500)
	in.Error = "edit failed"
	check(false)
	in.Error = ""
	in.ToolCall.Name = "Read"
	check(false)
	in.ToolCall.Name = "write_file"
	in.WorkspacePaths = []string{filepath.Join(ws, "other")}
	check(false)
	in.WorkspacePaths = []string{ws}
	t.Setenv("NECTERE_FILE_LENGTH_ADVISORIES", "0")
	check(false)
	t.Setenv("NECTERE_FILE_LENGTH_ADVISORIES", "")
	check(true)
	writeSource(t, path, 1501)
	check(false)
	in.ConversationID = "bob"
	check(true)
	in.ConversationID = "alice"
	writeSource(t, path, 1499)
	check(false)
	writeSource(t, path, 1500)
	check(true)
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
