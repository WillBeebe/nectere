package swarm

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestArtifactRead_IncludeDiffScopedToOwnedPathsAndUntracked(t *testing.T) {
	repoDir := initTestGitRepo(t, "pkg/owned.go", "pkg/peer.go")
	writeTestFile(t, filepath.Join(repoDir, "pkg/owned.go"), "package pkg\n// modified owned file\nfunc Owned() string { return \"ok\" }\n")
	writeTestFile(t, filepath.Join(repoDir, "pkg/peer.go"), "package pkg\n// modified peer file (must never leak)\nfunc Peer() string { return \"secret\" }\n")
	writeTestFile(t, filepath.Join(repoDir, "pkg/new_owned.go"), "package pkg\n// brand new owned file\nfunc NewOwned() int { return 7 }\n")
	writeTestFile(t, filepath.Join(repoDir, "pkg/new_peer.go"), "package pkg\n// brand new peer file (must never leak)\n")

	h := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor())
	f := h.initSwarm("conv-coord-diff-1", "Scoped Diff Test", "Verify IncludeDiff scopes strictly to owned_paths", func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{"file://" + repoDir}
		auto := false
		r.AutoDispatch = &auto
	})
	f.spawn("w1", RoleWorker, "", parked)
	f.task("t_diff", "Edit owned files", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/owned.go", "pkg/new_owned.go"}
	})
	f.claim("t_diff", "w1")
	f.report("w1", "t_diff", "Updated pkg/owned.go and created pkg/new_owned.go.")

	// IncludeDiff=false omits diff attachment.
	noDiff, err := h.mgr.ReadArtifact(ReadArtifactRequest{
		SwarmID:  f.id,
		TaskName: "t_diff",
	})
	noErr(t, err, "ReadArtifact IncludeDiff=false")
	wantTrue(t, noDiff.Diff == nil, "IncludeDiff=false must not attach diff")
	wantTrue(t, strings.Contains(noDiff.Content, "pkg/owned.go"), "expected report content")

	// IncludeDiff=true returns scoped unified diff covering modified + untracked owned_paths only.
	withDiff, err := h.mgr.ReadArtifact(ReadArtifactRequest{
		SwarmID:     f.id,
		TaskName:    "t_diff",
		IncludeDiff: true,
	})
	noErr(t, err, "ReadArtifact IncludeDiff=true")
	if withDiff.Diff == nil {
		t.Fatal("expected non-nil Diff attachment when IncludeDiff=true")
	}
	wantEq(t, withDiff.Diff.Unavailable, "", "expected available git diff")
	wantEq(t, withDiff.Diff.Summary.FilesChanged, 2, "expected 2 changed files in owned_paths")
	wantTrue(t, withDiff.Diff.Summary.Insertions >= 5, "expected insertions from tracked + untracked files, got %+v", withDiff.Diff.Summary)
	wantTrue(t, slices.Equal(withDiff.Diff.Summary.Files, []string{"pkg/new_owned.go", "pkg/owned.go"}), "unexpected files: %v", withDiff.Diff.Summary.Files)
	wantTrue(t, slices.Equal(withDiff.Diff.Summary.Untracked, []string{"pkg/new_owned.go"}), "unexpected untracked: %v", withDiff.Diff.Summary.Untracked)
	wantTrue(t, strings.Contains(withDiff.Diff.Diff, "diff --git a/pkg/owned.go b/pkg/owned.go"), "missing tracked diff hunk: %s", withDiff.Diff.Diff)
	wantTrue(t, strings.Contains(withDiff.Diff.Diff, "+func Owned() string"), "missing tracked added line: %s", withDiff.Diff.Diff)
	wantTrue(t, strings.Contains(withDiff.Diff.Diff, "diff --git a/pkg/new_owned.go b/pkg/new_owned.go") && strings.Contains(withDiff.Diff.Diff, "+func NewOwned() int"),
		"missing untracked new file diff: %s", withDiff.Diff.Diff)
	wantTrue(t, !strings.Contains(withDiff.Diff.Diff, "peer.go") && !strings.Contains(withDiff.Diff.Diff, "secret"),
		"peer dirty files leaked into scoped diff: %s", withDiff.Diff.Diff)
	wantTrue(t, strings.Contains(withDiff.Diff.Summary.Summary, "2 files") && strings.Contains(withDiff.Diff.Summary.Summary, "1 new"),
		"unexpected summary line: %q", withDiff.Diff.Summary.Summary)
}

func TestArtifactRead_IncludeDiffTruncationAndBounds(t *testing.T) {
	repoDir := initTestGitRepo(t, "big.go")
	var bigContent strings.Builder
	bigContent.WriteString("package demo\n")
	for i := 0; i < 200; i++ {
		bigContent.WriteString("// line payload for bounded diff truncation verification 0123456789abcdef\n")
	}
	writeTestFile(t, filepath.Join(repoDir, "big.go"), bigContent.String())

	att, err := ComputeScopedGitDiff(context.Background(), repoDir, "", []string{"big.go"}, 512)
	noErr(t, err, "ComputeScopedGitDiff")
	wantTrue(t, att.Truncated, "expected large diff to be truncated at 512 bytes")
	wantTrue(t, len(att.Diff) <= 512, "truncated diff exceeded cap: len=%d", len(att.Diff))
	wantTrue(t, att.TotalBytes > 512, "TotalBytes must preserve full diff size, got %d", att.TotalBytes)
	wantTrue(t, strings.Contains(att.Diff, "[diff truncated:"), "expected truncation marker in diff: %q", att.Diff)
}

func TestArtifactRead_IncludeDiffWorktreeCommittedAndGuards(t *testing.T) {
	t.Run("CommittedWorktreeDiffUsesBaseCommit", func(t *testing.T) {
		repoDir := initTestGitRepo(t, "a.go", "b.go")
		// Record base commit before committing worker changes on the worktree branch.
		baseOut, _, err := runGitScoped(context.Background(), repoDir, 256, "rev-parse", "HEAD")
		noErr(t, err, "rev-parse HEAD")
		baseCommit := strings.TrimSpace(string(baseOut))

		writeTestFile(t, filepath.Join(repoDir, "a.go"), "package demo\n// committed change in worktree\nfunc A() int { return 1 }\n")
		writeTestFile(t, filepath.Join(repoDir, "b.go"), "package demo\n// unrelated commit change\n")
		gitRun(t, repoDir, "add", "a.go", "b.go")
		gitRun(t, repoDir, "commit", "-m", "worker commit")

		// Plain HEAD diff would be empty, whereas baseCommit diff captures committed edits strictly for a.go.
		att, err := ComputeScopedGitDiff(context.Background(), repoDir, baseCommit, []string{"a.go"}, DefaultArtifactDiffMaxBytes)
		noErr(t, err, "ComputeScopedGitDiff worktree baseCommit")
		wantEq(t, att.Summary.FilesChanged, 1, "expected 1 file changed in a.go")
		wantTrue(t, strings.Contains(att.Diff, "+func A() int"), "expected committed diff hunk: %s", att.Diff)
		wantTrue(t, !strings.Contains(att.Diff, "b.go"), "unowned b.go must not appear in scoped diff: %s", att.Diff)
	})

	t.Run("NonGitWorkspaceAndPathspecGuardsFailGracefully", func(t *testing.T) {
		nonGitDir := t.TempDir()
		writeTestFile(t, filepath.Join(nonGitDir, "plain.go"), "package plain\n")
		att, err := ComputeScopedGitDiff(context.Background(), nonGitDir, "", []string{"plain.go"}, 0)
		noErr(t, err, "non-git workspace must not error")
		wantTrue(t, strings.Contains(att.Unavailable, "not a git repository"), "expected unavailable message, got %+v", att)

		// Unsafe pathspecs (traversal, flags, absolute paths, git magic) are filtered out safely.
		cleaned := sanitizeDiffPathspecs([]string{
			"../escape.go",
			"/etc/passwd",
			"--output=/tmp/pwn",
			":(exclude)foo.go",
			"pkg/sub/**",
			"./pkg/ok.go",
		})
		wantTrue(t, slices.Equal(cleaned, []string{"pkg/ok.go", "pkg/sub"}), "unexpected sanitized pathspecs: %v", cleaned)

		// Read-only task with empty owned_paths returns clean empty summary.
		emptyAtt, err := ComputeScopedGitDiff(context.Background(), nonGitDir, "", nil, 0)
		noErr(t, err, "empty owned_paths")
		wantEq(t, emptyAtt.Summary.Summary, "no owned_paths", "empty owned_paths summary")
	})
}

func TestScopedGitDiff_MultiRepoParentDirectory(t *testing.T) {
	parent := t.TempDir()
	initChild := func(name string, files ...string) string {
		dir := filepath.Join(parent, name)
		noErr(t, os.MkdirAll(dir, 0o755), "mkdir "+name)
		gitRun(t, dir, "init", "-b", "main")
		gitRun(t, dir, "config", "user.name", "Test")
		gitRun(t, dir, "config", "user.email", "test@example.com")
		for _, rel := range files {
			writeTestFile(t, filepath.Join(dir, rel), "package p\n// base "+rel+"\n")
		}
		gitRun(t, dir, "add", ".")
		gitRun(t, dir, "commit", "-m", "init")
		return dir
	}
	repoA := initChild("alpha", "a.go", "peer.go")
	repoB := initChild("beta", "b.go", "secret.go")
	_ = initChild("gamma", "g.go")
	outside := initTestGitRepo(t, "ext.go")
	writeTestFile(t, filepath.Join(outside, "ext.go"), "package ext\n// outside\n")
	noErr(t, os.Symlink(outside, filepath.Join(parent, "symrepo")), "symlink child repo")

	writeTestFile(t, filepath.Join(repoA, "a.go"), "package p\nfunc Alpha() {}\n")
	writeTestFile(t, filepath.Join(repoA, "peer.go"), "package p\n// peer-secret\n")
	writeTestFile(t, filepath.Join(repoA, "new_a.go"), "package p\nfunc NewAlpha() {}\n")
	writeTestFile(t, filepath.Join(repoB, "b.go"), "package p\nfunc Beta() {}\n")
	writeTestFile(t, filepath.Join(repoB, "secret.go"), "package p\n// beta-secret\n")
	writeTestFile(t, filepath.Join(parent, "notes", "plain.txt"), "not a git repo\n")

	// Cross-child scoped diff prefixes paths and headers and never leaks peers.
	att, err := ComputeScopedGitDiff(context.Background(), parent, "", []string{"alpha/a.go", "alpha/new_a.go", "beta/b.go"}, DefaultArtifactDiffMaxBytes)
	noErr(t, err, "ComputeScopedGitDiff multi-repo")
	wantEq(t, att.Unavailable, "", "expected available multi-repo diff")
	wantEq(t, att.Summary.FilesChanged, 3, "expected 3 files changed")
	wantTrue(t, slices.Equal(att.Summary.Files, []string{"alpha/a.go", "alpha/new_a.go", "beta/b.go"}), "files=%v", att.Summary.Files)
	wantTrue(t, slices.Equal(att.Summary.Untracked, []string{"alpha/new_a.go"}), "untracked=%v", att.Summary.Untracked)
	wantTrue(t, strings.Contains(att.Diff, "diff --git a/alpha/a.go b/alpha/a.go"), "missing alpha header: %s", att.Diff)
	wantTrue(t, strings.Contains(att.Diff, "diff --git a/alpha/new_a.go b/alpha/new_a.go"), "missing untracked alpha header: %s", att.Diff)
	wantTrue(t, strings.Contains(att.Diff, "diff --git a/beta/b.go b/beta/b.go"), "missing beta header: %s", att.Diff)
	wantTrue(t, !strings.Contains(att.Diff, "peer-secret") && !strings.Contains(att.Diff, "beta-secret"), "peer leaked: %s", att.Diff)

	summary := ComputeScopedDiffSummary(context.Background(), parent, "", []string{"alpha/a.go", "beta/b.go"})
	wantTrue(t, strings.Contains(summary, "2 files") && strings.Contains(summary, "alpha/a.go") && strings.Contains(summary, "beta/b.go"), "summary=%q", summary)

	// Non-git sibling path and symlinked child repo stay unavailable.
	for _, paths := range [][]string{{"notes/plain.txt"}, {"symrepo/ext.go"}} {
		miss, mErr := ComputeScopedGitDiff(context.Background(), parent, "", paths, 0)
		noErr(t, mErr, "ComputeScopedGitDiff non-matching")
		wantTrue(t, strings.Contains(miss.Unavailable, "not a git repository"), "paths=%v got %+v", paths, miss)
	}
}
