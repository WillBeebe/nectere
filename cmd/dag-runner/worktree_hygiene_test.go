package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

func runDRGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
		"GIT_TERMINAL_PROMPT=0",
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, out)
	}
}

func isolateRunnerHygieneEnv(t *testing.T, pluginDataDir, repoSearchRoot string) {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("PLUGIN_DATA", pluginDataDir)
	unsetTestEnvs(t,
		"NECTERE_DATA_DIR", "ANTIGRAVITY_EXECUTABLE_DATA_DIR",
		"CODEX_HOME", "CURSOR_CONFIG_DIR", "CLAUDE_PLUGIN_DATA",
		"CLAUDE_CONFIG_DIR", "OPENCODE_CONFIG_DIR", "XDG_DATA_HOME",
		activeconv.EnvAdvWorktree,
	)
	t.Setenv(comlinkbridge.EnvComlinkRepoRoots, repoSearchRoot)
}

func TestRunWorktreeHygienePass_ModesShardsAndActiveProtection(t *testing.T) {
	ctx := context.Background()
	pluginData := t.TempDir()
	searchRoot := t.TempDir()
	isolateRunnerHygieneEnv(t, pluginData, searchRoot)

	// Off mode is a complete no-op.
	t.Setenv(activeconv.EnvAdvWorktree, "off")
	if rep := runWorktreeHygienePass(ctx, pluginData, nil, nil, "daemon_boot"); rep != nil {
		t.Fatalf("expected nil report in off mode, got %+v", rep)
	}
	unsetTestEnvs(t, activeconv.EnvAdvWorktree)

	// Create a repo with:
	// - one old unmanaged clean worktree
	// - one old unmanaged worktree protected by an active_workspaces marker
	// - one old managed worktree protected by an active_convs shard
	// - one old managed orphan eligible for auto prune
	repo := filepath.Join(searchRoot, "demo-repo")
	drReq(t, os.MkdirAll(repo, 0o700) == nil, "mkdir repo")
	runDRGit(t, repo, "init", "-b", "main")
	drReq(t, os.WriteFile(filepath.Join(repo, "a.txt"), []byte("a\n"), 0o600) == nil, "write a.txt")
	runDRGit(t, repo, "add", "a.txt")
	runDRGit(t, repo, "commit", "-m", "init")

	oldTS := time.Now().Add(-2 * time.Hour)
	uClean := filepath.Join(t.TempDir(), "u-clean")
	runDRGit(t, repo, "worktree", "add", "-b", "u-clean", uClean, "HEAD")
	drReq(t, os.Chtimes(uClean, oldTS, oldTS) == nil, "age uClean")

	uActive := filepath.Join(t.TempDir(), "u-active")
	runDRGit(t, repo, "worktree", "add", "-b", "u-active", uActive, "HEAD")
	drReq(t, os.Chtimes(uActive, oldTS, oldTS) == nil, "age uActive")
	drReq(t, activeconv.WriteWorkspaceMarker(pluginData, uActive, activeconv.WorkspaceMarker{
		WSKey:       uActive,
		ActiveSolos: 1,
		UpdatedAt:   time.Now().UTC(),
	}) == nil, "write workspace marker")

	wtMgr := worktree.NewManager(filepath.Join(pluginData, "worktrees"))
	defer wtMgr.Close()
	mActive, err := wtMgr.Create(ctx, repo, "swm-shard-active", "w1")
	drReq(t, err == nil, "create mActive: %v", err)
	drReq(t, os.Chtimes(mActive.Path, oldTS, oldTS) == nil, "age mActive")
	drReq(t, activeconv.WriteConvMeta(pluginData, "conv-active-1", activeconv.Meta{
		SwarmID: "swm-shard-active",
		Status:  "running",
	}) == nil, "write active conv meta")

	mOrphan, err := wtMgr.Create(ctx, repo, "swm-orphan", "w1")
	drReq(t, err == nil, "create mOrphan: %v", err)
	drReq(t, os.Chtimes(mOrphan.Path, oldTS, oldTS) == nil, "age mOrphan")

	// Seed an orphan shard for a nonexistent repo and a seen_*.json file.
	orphanCD := filepath.Join(t.TempDir(), "gone-repo", ".git")
	drReq(t, activeconv.WriteWorktreeHygieneShard(pluginData, activeconv.WorktreeHygieneShard{
		CommonGitDir: orphanCD, RepoName: "gone-repo", ManagedClean: 1, UpdatedAt: time.Now().UTC(),
	}) == nil, "write orphan shard")
	seenPath := filepath.Join(activeconv.WorktreeHygieneDir(pluginData), "seen_keepme.json")
	drReq(t, os.WriteFile(seenPath, []byte(`{"r":"fp"}`), 0o600) == nil, "write seen file")

	// Explicit shadow mode writes shard + shadow log, prunes orphan shard (not seen_*), deletes no worktree.
	t.Setenv(activeconv.EnvAdvWorktree, "shadow")
	rep := runWorktreeHygienePass(ctx, pluginData, wtMgr, nil, "daemon_boot")
	drReq(t, rep != nil && rep.ManagedClean == 1 && rep.UnmanagedClean == 1 && rep.SkippedActive == 2 && rep.PrunedManaged == 0,
		"unexpected shadow report: %+v", rep)
	_, statErr := os.Stat(mOrphan.Path)
	drReq(t, statErr == nil, "shadow mode must not delete mOrphan")

	// Git reports the physical path even when the temp directory is a
	// symlink (for example /var on macOS).
	commonDir, err := filepath.EvalSymlinks(filepath.Join(repo, ".git"))
	drReq(t, err == nil, "resolve common Git directory: %v", err)
	shard, ok, err := activeconv.ReadWorktreeHygieneShard(pluginData, commonDir)
	drReq(t, err == nil && ok && shard.ManagedClean == 1 && shard.UnmanagedClean == 1 && shard.Fingerprint != "",
		"unexpected shard: %+v ok=%v err=%v", shard, ok, err)
	_, orphanOK, _ := activeconv.ReadWorktreeHygieneShard(pluginData, orphanCD)
	drReq(t, !orphanOK, "orphan shard should have been pruned")
	_, seenErr := os.Stat(seenPath)
	drReq(t, seenErr == nil, "seen_*.json must not be pruned: %v", seenErr)

	logRaw, err := os.ReadFile(filepath.Join(pluginData, activeconv.AdvisoryShadowDirName, "worktree_cleanup.jsonl"))
	drReq(t, err == nil, "read shadow log: %v", err)
	var ev activeconv.ShadowEvent
	drReq(t, json.Unmarshal(bytes.TrimSpace(logRaw), &ev) == nil, "unmarshal shadow event")
	drReq(t, ev.Mode == activeconv.AdvisoryShadow && ev.Surface == "daemon_boot" && !ev.Emitted && !ev.Acted, "unexpected shadow event: %+v", ev)

	// Default (unset) mode is auto: prunes only mOrphan, preserves mActive/uActive/uClean, and records acted=true.
	unsetTestEnvs(t, activeconv.EnvAdvWorktree)
	autoRep := runWorktreeHygienePass(ctx, pluginData, wtMgr, nil, "daemon_periodic")
	drReq(t, autoRep != nil && autoRep.PrunedManaged == 1 && autoRep.ManagedClean == 0 && autoRep.UnmanagedClean == 1,
		"unexpected auto report: %+v", autoRep)
	_, statErr = os.Stat(mOrphan.Path)
	drReq(t, os.IsNotExist(statErr), "auto mode should prune mOrphan")
	for _, keep := range []string{mActive.Path, uActive, uClean} {
		_, kErr := os.Stat(keep)
		drReq(t, kErr == nil, "auto mode must preserve %s", keep)
	}
}
