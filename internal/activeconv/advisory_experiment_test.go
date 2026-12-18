package activeconv

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseAdvisoryModeAndHelpers(t *testing.T) {
	const key = "NECTERE_TEST_ADV_MODE"
	cases := []struct {
		raw   string
		def   AdvisoryMode
		want  AdvisoryMode
		emit  bool
		allow bool
	}{
		{"", AdvisoryShadow, AdvisoryShadow, false, false},
		{"   ", AdvisoryWarn, AdvisoryWarn, true, false},
		{"unknown", AdvisoryShadow, AdvisoryShadow, false, false},
		{"0", AdvisoryShadow, AdvisoryOff, false, false},
		{"false", AdvisoryShadow, AdvisoryOff, false, false},
		{"OFF", AdvisoryShadow, AdvisoryOff, false, false},
		{"shadow", AdvisoryOff, AdvisoryShadow, false, false},
		{" Shadow ", AdvisoryOff, AdvisoryShadow, false, false},
		{"1", AdvisoryShadow, AdvisoryWarn, true, false},
		{"true", AdvisoryShadow, AdvisoryWarn, true, false},
		{"advisory", AdvisoryShadow, AdvisoryWarn, true, false},
		{"auto", AdvisoryShadow, AdvisoryAuto, true, true},
		{"ACTIVE", AdvisoryShadow, AdvisoryAuto, true, true},
	}
	for _, tc := range cases {
		t.Setenv(key, tc.raw)
		got := ParseAdvisoryMode(key, tc.def)
		if got != tc.want || got.EmitsAdvisory() != tc.emit || got.AllowsAuto() != tc.allow {
			t.Fatalf("raw=%q def=%q: got (%q, emit=%v, auto=%v) want (%q, emit=%v, auto=%v)",
				tc.raw, tc.def, got, got.EmitsAdvisory(), got.AllowsAuto(), tc.want, tc.emit, tc.allow)
		}
	}

	h1 := ShortKeyHash("  conv-abc  ")
	h2 := ShortKeyHash("conv-abc")
	if len(h1) != 24 || h1 != h2 {
		t.Fatalf("unexpected ShortKeyHash: %q vs %q", h1, h2)
	}
}

func TestAppendShadowEvent_WriteRotateAndGuards(t *testing.T) {
	base := t.TempDir()

	// No-ops on empty baseDir, empty rule, or synthetic conv ID.
	if err := AppendShadowEvent("", "worktree_cleanup", "c1", ShadowEvent{}); err != nil {
		t.Fatalf("empty baseDir: %v", err)
	}
	if err := AppendShadowEvent(base, "", "c1", ShadowEvent{}); err != nil {
		t.Fatalf("empty rule: %v", err)
	}
	for _, synth := range []string{"exec:swm:w1", "comlink:swm:w1", "relay:r1", "   "} {
		if err := AppendShadowEvent(base, "worktree_cleanup", synth, ShadowEvent{}); err != nil {
			t.Fatalf("synthetic %q: %v", synth, err)
		}
	}
	if _, err := os.Lstat(filepath.Join(base, AdvisoryShadowDirName)); !os.IsNotExist(err) {
		t.Fatalf("expected no shadow dir after no-ops, got err=%v", err)
	}

	// Invalid rule names rejected.
	for _, bad := range []string{"../escape", "Upper", "a/b", "has space", strings.Repeat("a", 65)} {
		if err := AppendShadowEvent(base, bad, "conv-1", ShadowEvent{}); err == nil {
			t.Fatalf("expected error for invalid rule %q", bad)
		}
	}

	// Normal event populates ts, rule, conv_hash and uses 0600 permissions.
	err := AppendShadowEvent(base, "worktree_cleanup", "raw-secret-conv-123", ShadowEvent{
		Surface:  "session_start",
		Mode:     AdvisoryShadow,
		Emitted:  false,
		RepoHash: ShortKeyHash("/repo/.git"),
		RepoName: "demo",
		Host:     "codex",
		Counts:   map[string]int{"managed_clean": 2},
	})
	if err != nil {
		t.Fatalf("AppendShadowEvent: %v", err)
	}
	logPath := filepath.Join(base, AdvisoryShadowDirName, "worktree_cleanup.jsonl")
	fi, err := os.Lstat(logPath)
	if err != nil {
		t.Fatalf("stat shadow log: %v", err)
	}
	if fi.Mode().Perm()&0o077 != 0 {
		t.Fatalf("expected 0600 perms, got %o", fi.Mode().Perm())
	}
	raw, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read shadow log: %v", err)
	}
	if bytes.Contains(raw, []byte("raw-secret-conv-123")) {
		t.Fatalf("raw convID leaked into shadow log: %s", raw)
	}
	var got ShadowEvent
	if err := json.Unmarshal(bytes.TrimSpace(raw), &got); err != nil {
		t.Fatalf("unmarshal shadow event: %v (%s)", err, raw)
	}
	if got.Rule != "worktree_cleanup" || got.ConvHash != ShortKeyHash("raw-secret-conv-123") || got.Counts["managed_clean"] != 2 {
		t.Fatalf("unexpected shadow event: %+v", got)
	}
	if _, err := time.Parse(time.RFC3339Nano, got.Timestamp); err != nil {
		t.Fatalf("invalid timestamp %q: %v", got.Timestamp, err)
	}

	// Empty rawConvID omits conv_hash (daemon events).
	if err := AppendShadowEvent(base, "daemon_rule", "", ShadowEvent{Surface: "daemon_boot", Mode: AdvisoryShadow}); err != nil {
		t.Fatalf("daemon event: %v", err)
	}
	daemonRaw, err := os.ReadFile(filepath.Join(base, AdvisoryShadowDirName, "daemon_rule.jsonl"))
	if err != nil || bytes.Contains(daemonRaw, []byte("conv_hash")) {
		t.Fatalf("unexpected daemon event raw=%s err=%v", daemonRaw, err)
	}

	// Rotation when size >= MaxShadowLogBytes.
	if err := os.WriteFile(logPath, bytes.Repeat([]byte("x"), MaxShadowLogBytes), 0o600); err != nil {
		t.Fatalf("seed large log: %v", err)
	}
	if err := AppendShadowEvent(base, "worktree_cleanup", "", ShadowEvent{Surface: "rotated", Mode: AdvisoryAuto, Acted: true}); err != nil {
		t.Fatalf("append rotated: %v", err)
	}
	rotInfo, err := os.Lstat(logPath + ".1")
	if err != nil || rotInfo.Size() != MaxShadowLogBytes {
		t.Fatalf("expected rotated .1 of size %d, got info=%v err=%v", MaxShadowLogBytes, rotInfo, err)
	}
	newRaw, err := os.ReadFile(logPath)
	if err != nil || !bytes.Contains(newRaw, []byte(`"rotated"`)) || len(newRaw) >= MaxShadowLogBytes {
		t.Fatalf("unexpected post-rotate log len=%d err=%v", len(newRaw), err)
	}

	// Symlink directory and symlink file rejection.
	symDirBase := t.TempDir()
	if err := os.Symlink(t.TempDir(), filepath.Join(symDirBase, AdvisoryShadowDirName)); err != nil {
		t.Fatalf("symlink dir: %v", err)
	}
	if err := AppendShadowEvent(symDirBase, "worktree_cleanup", "", ShadowEvent{}); err == nil {
		t.Fatalf("expected error for symlinked advisory_shadow dir")
	}

	symFileBase := t.TempDir()
	shadowDir := filepath.Join(symFileBase, AdvisoryShadowDirName)
	if err := os.MkdirAll(shadowDir, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	victim := filepath.Join(t.TempDir(), "victim")
	if err := os.WriteFile(victim, []byte("keep"), 0o600); err != nil {
		t.Fatalf("write victim: %v", err)
	}
	if err := os.Symlink(victim, filepath.Join(shadowDir, "worktree_cleanup.jsonl")); err != nil {
		t.Fatalf("symlink file: %v", err)
	}
	if err := AppendShadowEvent(symFileBase, "worktree_cleanup", "", ShadowEvent{}); err == nil {
		t.Fatalf("expected error for symlinked shadow log file")
	}
}

func TestResolveCommonGitDir(t *testing.T) {
	root := t.TempDir()
	repo := filepath.Join(root, "my repo")
	dotGit := filepath.Join(repo, ".git")
	sub := filepath.Join(repo, "a", "b", "c")
	if err := os.MkdirAll(dotGit, 0o700); err != nil {
		t.Fatalf("mkdir .git: %v", err)
	}
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatalf("mkdir sub: %v", err)
	}
	want := NormalizeWorkspaceKey(dotGit)
	if got := ResolveCommonGitDir(sub); got != want {
		t.Fatalf("sub: got %q want %q", got, want)
	}
	if got := ResolveCommonGitDir("file://" + repo); got != want {
		t.Fatalf("file URI: got %q want %q", got, want)
	}

	// Linked worktree with relative gitdir and relative commondir.
	wtAdmin := filepath.Join(dotGit, "worktrees", "wt1")
	wtDir := filepath.Join(root, "wt 1")
	wtSub := filepath.Join(wtDir, "nested")
	if err := os.MkdirAll(wtAdmin, 0o700); err != nil {
		t.Fatalf("mkdir wtAdmin: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wtAdmin, "commondir"), []byte("../..\n"), 0o600); err != nil {
		t.Fatalf("write commondir: %v", err)
	}
	if err := os.MkdirAll(wtSub, 0o700); err != nil {
		t.Fatalf("mkdir wtSub: %v", err)
	}
	if err := os.WriteFile(filepath.Join(wtDir, ".git"), []byte("gitdir: ../my repo/.git/worktrees/wt1\n"), 0o600); err != nil {
		t.Fatalf("write .git file: %v", err)
	}
	if got := ResolveCommonGitDir(wtSub); got != want {
		t.Fatalf("linked wt: got %q want %q", got, want)
	}

	// Non-repo returns "".
	if got := ResolveCommonGitDir(t.TempDir()); got != "" {
		t.Fatalf("non-repo: got %q want empty", got)
	}

	// Invalid .git file without gitdir: returns "".
	bad := t.TempDir()
	if err := os.WriteFile(filepath.Join(bad, ".git"), []byte("not-a-gitdir\n"), 0o600); err != nil {
		t.Fatalf("write bad .git: %v", err)
	}
	if got := ResolveCommonGitDir(bad); got != "" {
		t.Fatalf("bad .git: got %q want empty", got)
	}
}

func TestWorktreeHygieneShardCRUDPruneAndAdvice(t *testing.T) {
	base := t.TempDir()
	cd := filepath.Join(t.TempDir(), "repo-a", ".git")
	cdB := filepath.Join(t.TempDir(), "repo-b", ".git")

	if _, ok, err := ReadWorktreeHygieneShard(base, cd); err != nil || ok {
		t.Fatalf("expected missing shard, got ok=%v err=%v", ok, err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	shard := WorktreeHygieneShard{
		CommonGitDir:   cd,
		RepoName:       "repo-a",
		UpdatedAt:      now,
		Fingerprint:    "fp-123",
		ManagedClean:   2,
		UnmanagedClean: 1,
		PrunableMeta:   1,
		Dirty:          1,
		Unmerged:       1,
		StaleMeta:      1,
		EmptyDirs:      1,
	}
	if shard.ActionableTotal() != 8 {
		t.Fatalf("ActionableTotal = %d, want 8", shard.ActionableTotal())
	}
	if err := WriteWorktreeHygieneShard(base, shard); err != nil {
		t.Fatalf("WriteWorktreeHygieneShard: %v", err)
	}
	got, ok, err := ReadWorktreeHygieneShard(base, cd)
	if err != nil || !ok || got.Fingerprint != "fp-123" || got.ActionableTotal() != 8 {
		t.Fatalf("ReadWorktreeHygieneShard: got=%+v ok=%v err=%v", got, ok, err)
	}

	// Write second shard plus a seen_*.json file; prune should drop only repo-b.
	if err := WriteWorktreeHygieneShard(base, WorktreeHygieneShard{CommonGitDir: cdB, RepoName: "repo-b", ManagedClean: 1, UpdatedAt: now}); err != nil {
		t.Fatalf("write B: %v", err)
	}
	seenPath := filepath.Join(WorktreeHygieneDir(base), "seen_abc.json")
	if err := os.WriteFile(seenPath, []byte(`{}`), 0o600); err != nil {
		t.Fatalf("write seen: %v", err)
	}
	if err := PruneWorktreeHygieneShards(base, map[string]struct{}{cd: {}}); err != nil {
		t.Fatalf("prune: %v", err)
	}
	if _, ok, _ := ReadWorktreeHygieneShard(base, cd); !ok {
		t.Fatalf("repo-a shard should remain")
	}
	if _, ok, _ := ReadWorktreeHygieneShard(base, cdB); ok {
		t.Fatalf("repo-b shard should be pruned")
	}
	if _, err := os.Stat(seenPath); err != nil {
		t.Fatalf("seen_*.json must be preserved: %v", err)
	}

	// Remove repo-a shard.
	if err := RemoveWorktreeHygieneShard(base, cd); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if _, ok, err := ReadWorktreeHygieneShard(base, cd); err != nil || ok {
		t.Fatalf("expected removed shard, got ok=%v err=%v", ok, err)
	}

	// Symlink shard rejected on read.
	victim := filepath.Join(t.TempDir(), "victim.json")
	_ = os.WriteFile(victim, []byte(`{}`), 0o600)
	if err := os.Symlink(victim, WorktreeHygieneShardPath(base, cd)); err != nil {
		t.Fatalf("symlink shard: %v", err)
	}
	if _, _, err := ReadWorktreeHygieneShard(base, cd); err == nil {
		t.Fatalf("expected error reading symlink shard")
	}

	// Advice formatting.
	if adv := WorktreeCleanupAdvice(WorktreeHygieneShard{RepoName: "clean"}); adv != "" {
		t.Fatalf("expected empty advice for 0 actionable, got %q", adv)
	}
	adv := WorktreeCleanupAdvice(WorktreeHygieneShard{RepoName: "nectere", ManagedClean: 2, PrunableMeta: 1})
	if strings.Contains(adv, "\n") || !strings.Contains(adv, "nectere") ||
		!strings.Contains(adv, "2 managed clean") || !strings.Contains(adv, "1 prunable metadata") ||
		strings.Contains(adv, "0 ") || strings.Contains(adv, "stale metadata") || strings.Contains(adv, "empty dirs") ||
		!strings.Contains(adv, "dag-ctl worktree list") || !strings.Contains(adv, "dag-ctl worktree prune --dry-run") ||
		!strings.Contains(adv, "git worktree remove") || !strings.Contains(adv, "manually") {
		t.Fatalf("unexpected advice: %q", adv)
	}

	// Linked worktree detection and closeout advice.
	mainRepo := filepath.Join(t.TempDir(), "main-repo")
	wtGitDir := filepath.Join(mainRepo, ".git", "worktrees", "scratch")
	linkedWT := filepath.Join(t.TempDir(), "scratch-wt")
	if err := os.MkdirAll(wtGitDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(linkedWT, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wtGitDir, "commondir"), []byte("../..\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(linkedWT, ".git"), []byte("gitdir: "+wtGitDir+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if IsLinkedGitWorktree(mainRepo) {
		t.Fatalf("main repo must not be reported as a linked worktree")
	}
	if !IsLinkedGitWorktree(linkedWT) {
		t.Fatalf("linked worktree must be detected")
	}
	subDir := filepath.Join(t.TempDir(), "sub")
	subGitDir := filepath.Join(mainRepo, ".git", "modules", "sub")
	if err := os.MkdirAll(subGitDir, 0o700); err != nil || os.MkdirAll(subDir, 0o700) != nil {
		t.Fatalf("mkdir submodule: %v", err)
	}
	if err := os.WriteFile(filepath.Join(subDir, ".git"), []byte("gitdir: "+subGitDir+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if IsLinkedGitWorktree(subDir) {
		t.Fatalf("submodule without commondir must not be reported as a linked worktree")
	}

	t.Setenv(EnvHygieneAdvisories, "")
	t.Setenv(EnvAdvWorktree, "")
	closeAdv := MergedWorktreeAdvice(linkedWT, linkedWT)
	if !strings.Contains(closeAdv, linkedWT) || !strings.Contains(closeAdv, "git worktree remove") || !strings.Contains(closeAdv, "git cherry") {
		t.Fatalf("unexpected MergedWorktreeAdvice: %q", closeAdv)
	}
	t.Setenv(EnvAdvWorktree, "off")
	if got := MergedWorktreeAdvice(linkedWT); got != "" {
		t.Fatalf("expected empty MergedWorktreeAdvice when off, got %q", got)
	}
	t.Setenv(EnvAdvWorktree, "")
	t.Setenv(EnvHygieneAdvisories, "0")
	if got := MergedWorktreeAdvice(linkedWT); got != "" {
		t.Fatalf("expected empty MergedWorktreeAdvice when hygiene advisories=0, got %q", got)
	}
}
