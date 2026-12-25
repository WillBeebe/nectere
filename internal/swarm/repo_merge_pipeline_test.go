package swarm

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

func initMergeTestRepo(t *testing.T, dir string, files map[string]string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir repo %s: %v", dir, err)
	}
	runMergeGitTest(t, dir, "init", "-b", "main")
	runMergeGitTest(t, dir, "config", "user.name", "Test")
	runMergeGitTest(t, dir, "config", "user.email", "test@example.com")
	for rel, content := range files {
		full := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir file parent: %v", err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatalf("write initial file: %v", err)
		}
	}
	runMergeGitTest(t, dir, "add", "--", ".")
	runMergeGitTest(t, dir, "commit", "-m", "initial")
	return runMergeGitTest(t, dir, "rev-parse", "HEAD")
}

func runMergeGitTest(t *testing.T, dir string, args ...string) string {
	t.Helper()
	full := append(append([]string{}, worktree.LocalSafeGitFlags...), args...)
	cmd := exec.Command("git", full...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null")
	var out, stderr bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("git %v in %s failed: %v\nstderr=%s", args, dir, err, stderr.String())
	}
	return strings.TrimSpace(out.String())
}

func TestRepoMergePipeline_MultiRepoPreservesDirtyPeerAndIgnoresUnrelatedQuestions(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	container := t.TempDir()
	repoA := filepath.Join(container, "repo-a")
	repoB := filepath.Join(container, "repo-b")
	baseA := initMergeTestRepo(t, repoA, map[string]string{
		"pkg/a/core.go":  "package a\n",
		"peer/notes.txt": "initial peer\n",
	})
	initMergeTestRepo(t, repoB, map[string]string{
		"pkg/b/feat.go":  "package b\n",
		"peer/staged.go": "package peer\n",
		"peer/dirty.txt": "peer base\n",
	})

	// Create child worktree branch in repoA for witness-accepted task t_a.
	childDir := filepath.Join(t.TempDir(), "child-a")
	runMergeGitTest(t, repoA, "worktree", "add", "-b", "wt-task-a", childDir, baseA)
	if err := os.WriteFile(filepath.Join(childDir, "pkg/a/core.go"), []byte("package a\n\nconst Merged = true\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runMergeGitTest(t, childDir, "add", "--", "pkg/a/core.go")
	runMergeGitTest(t, childDir, "commit", "-m", "feat(a): update core")

	// Unrelated peer dirty files in BOTH repos + unrelated staged file in repoB index!
	if err := os.WriteFile(filepath.Join(repoA, "peer/notes.txt"), []byte("peer uncommitted work\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoB, "peer/staged.go"), []byte("package peer\nconst Staged = 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runMergeGitTest(t, repoB, "add", "--", "peer/staged.go")
	if err := os.WriteFile(filepath.Join(repoB, "peer/dirty.txt"), []byte("peer dirty work\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Task b writes inside pkg/b/feat.go in repoB working tree.
	if err := os.WriteFile(filepath.Join(repoB, "pkg/b/feat.go"), []byte("package b\n\nconst Ready = 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	f := h.initSwarm("coord-merge-ok", "merge-ok", "Verified multi-repo merge")
	f.spawn("w1", RoleWorker, "pro-next")
	f.spawn("rv", RoleVerifier, "flash-next")
	f.task("t_a", "edit repo A", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/a/**"}
	})
	f.task("t_b", "edit repo B", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/b"}
	})
	f.claim("t_a", "w1")
	f.complete("t_a", "w1", "rv", "repo A verified")
	f.claim("t_b", "w1")
	f.complete("t_b", "w1", "rv", "repo B verified")

	// Add an unrelated open human question in the swarm — MUST NOT block verified merge!
	h.mgr.recordAttention(f.id, AttentionEvent{
		ID:             "q-unrelated-docs",
		MemberName:     "w1",
		ConversationID: f.conv("w1"),
		Kind:           EscalationKindPendingQuestion,
		Summary:        "Should changelog mention release tag?",
		Pending:        true,
	})

	res, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          f.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{
			{
				RepoRoot:      repoA,
				TaskName:      "t_a",
				OwnedPaths:    []string{"pkg/a/**"},
				ChildWorktree: &worktree.Info{Path: childDir, Branch: "wt-task-a", SnapshotParent: baseA},
			},
			{
				RepoRoot:      repoB,
				TaskName:      "t_b",
				OwnedPaths:    []string{"pkg/b"},
				SourceFiles:   []string{"pkg/b/feat.go"},
				CommitMessage: "feat(b): scoped verified commit",
			},
		},
	})
	if err != nil {
		t.Fatalf("RunVerifiedRepoMergePipeline failed: %v", err)
	}
	if len(res.Receipts) != 2 || res.Receipts[0].Status != "merged" || res.Receipts[1].Status != "committed" {
		t.Fatalf("unexpected receipts: %+v", res.Receipts)
	}

	// Verify merged contents landed and peer files/staged entries were untouched.
	gotA, err := os.ReadFile(filepath.Join(repoA, "pkg/a/core.go"))
	if err != nil || !strings.Contains(string(gotA), "Merged = true") {
		t.Fatalf("repoA merged file missing expected change: %q (%v)", gotA, err)
	}
	peerA, err := os.ReadFile(filepath.Join(repoA, "peer/notes.txt"))
	if err != nil || string(peerA) != "peer uncommitted work\n" {
		t.Fatalf("repoA peer dirty file altered: %q", peerA)
	}
	peerB, err := os.ReadFile(filepath.Join(repoB, "peer/dirty.txt"))
	if err != nil || string(peerB) != "peer dirty work\n" {
		t.Fatalf("repoB peer dirty file altered: %q", peerB)
	}
	stagedOut := runMergeGitTest(t, repoB, "diff", "--cached", "--name-only")
	if strings.TrimSpace(stagedOut) != "peer/staged.go" {
		t.Fatalf("expected peer/staged.go to remain exclusively staged in repoB, got %q", stagedOut)
	}
	commitShow := runMergeGitTest(t, repoB, "show", "--name-only", "--format=", "HEAD")
	if strings.TrimSpace(commitShow) != "pkg/b/feat.go" {
		t.Fatalf("expected scoped commit in repoB to contain ONLY pkg/b/feat.go, got %q", commitShow)
	}
}

func TestRepoMergePipeline_SecurityAndApprovalGates(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	container := t.TempDir()
	outside := t.TempDir()
	repo := filepath.Join(container, "repo")
	outsideRepo := filepath.Join(outside, "escaped")
	initMergeTestRepo(t, repo, map[string]string{"pkg/a/file.go": "package a\n", "pkg/b/file.go": "package b\n"})
	initMergeTestRepo(t, outsideRepo, map[string]string{"pkg/a/file.go": "package a\n"})

	symlinkRepo := filepath.Join(container, "link-repo")
	if err := os.Symlink(outsideRepo, symlinkRepo); err != nil {
		t.Fatalf("symlink repo: %v", err)
	}
	danglingLink := filepath.Join(repo, "pkg/a/dangle.go")
	if err := os.Symlink(filepath.Join(outside, "target.go"), danglingLink); err != nil {
		t.Fatalf("dangling symlink: %v", err)
	}

	f := h.initSwarm("coord-gates", "gates", "Verify security and approval gates")
	f.spawn("w1", RoleWorker, "pro-next")
	f.spawn("rv", RoleVerifier, "flash-next")
	f.task("t_accepted", "accepted a", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/a/**"} })
	f.task("t_accepted_b", "accepted b", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/a/**"} })
	f.task("t_pending", "pending b", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/b"} })

	f.claim("t_accepted", "w1")
	f.complete("t_accepted", "w1", "rv", "ok")
	f.claim("t_accepted_b", "w1")
	f.complete("t_accepted_b", "w1", "rv", "ok")
	f.claim("t_pending", "w1") // active, NOT accepted

	if err := os.WriteFile(filepath.Join(repo, "pkg/a/file.go"), []byte("package a\nconst X = 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "pkg/b/file.go"), []byte("package b\nconst Y = 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Unapproved task rejected.
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          f.id,
		AllowedRepoRoots: []string{container},
		Targets:          []RepoMergeTarget{{RepoRoot: repo, TaskName: "t_pending", OwnedPaths: []string{"pkg/b"}, SourceFiles: []string{"pkg/b/file.go"}}},
	}); !errors.Is(err, ErrMergeUnapprovedTask) {
		t.Fatalf("expected ErrMergeUnapprovedTask for unapproved task, got %v", err)
	}

	// 2. RepoRoot traversal rejected.
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID: f.id,
		Targets: []RepoMergeTarget{{RepoRoot: repo + "/../repo", TaskName: "t_accepted", OwnedPaths: []string{"pkg/a/**"}, SourceFiles: []string{"pkg/a/file.go"}}},
	}); !errors.Is(err, ErrMergePathUnsafe) {
		t.Fatalf("expected ErrMergePathUnsafe for traversal repo_root, got %v", err)
	}

	// 3. Symlinked repo escaping AllowedRepoRoots rejected.
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          f.id,
		AllowedRepoRoots: []string{container},
		Targets:          []RepoMergeTarget{{RepoRoot: symlinkRepo, TaskName: "t_accepted", OwnedPaths: []string{"pkg/a/**"}, SourceFiles: []string{"pkg/a/file.go"}}},
	}); !errors.Is(err, ErrMergePathUnsafe) {
		t.Fatalf("expected ErrMergePathUnsafe for escaped symlink repo, got %v", err)
	}

	// 4. Dangling symlink inside repo pointing outside root rejected.
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          f.id,
		AllowedRepoRoots: []string{container},
		Targets:          []RepoMergeTarget{{RepoRoot: repo, TaskName: "t_accepted", OwnedPaths: []string{"pkg/a/**"}, SourceFiles: []string{"pkg/a/dangle.go"}}},
	}); !errors.Is(err, ErrMergePathUnsafe) {
		t.Fatalf("expected ErrMergePathUnsafe for dangling symlink escaping root, got %v", err)
	}

	// 5. Path outside task OwnedPaths rejected.
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          f.id,
		AllowedRepoRoots: []string{container},
		Targets:          []RepoMergeTarget{{RepoRoot: repo, TaskName: "t_accepted", OwnedPaths: []string{"pkg/a/**"}, SourceFiles: []string{"pkg/b/file.go"}}},
	}); !errors.Is(err, ErrMergePathOverlap) {
		t.Fatalf("expected ErrMergePathOverlap when file exceeds owned_paths, got %v", err)
	}

	// 6. Two targets overlapping in the same repo rejected.
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          f.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{
			{RepoRoot: repo, TaskName: "t_accepted", OwnedPaths: []string{"pkg/a/**"}, SourceFiles: []string{"pkg/a/file.go"}},
			{RepoRoot: repo, TaskName: "t_accepted_b", OwnedPaths: []string{"pkg/a/**"}, SourceFiles: []string{"pkg/a/file.go"}},
		},
	}); !errors.Is(err, ErrMergePathOverlap) {
		t.Fatalf("expected ErrMergePathOverlap for duplicate owned_paths targets, got %v", err)
	}

	// 7. Explicitly referenced unresolved question blocks merge.
	h.mgr.recordAttention(f.id, AttentionEvent{
		ID:             "q-blocking",
		MemberName:     "w1",
		ConversationID: f.conv("w1"),
		Kind:           EscalationKindPendingQuestion,
		Summary:        "Approve breaking API signature?",
		Pending:        true,
	})
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:            f.id,
		DependsOnQuestions: []string{"q-blocking"},
		AllowedRepoRoots:   []string{container},
		Targets:            []RepoMergeTarget{{RepoRoot: repo, TaskName: "t_accepted", OwnedPaths: []string{"pkg/a/**"}, SourceFiles: []string{"pkg/a/file.go"}}},
	}); !errors.Is(err, ErrMergeBlockedByQuestion) {
		t.Fatalf("expected ErrMergeBlockedByQuestion for referenced unresolved question, got %v", err)
	}
}

func TestRepoMergePipeline_FailsClosedOnMergeConflictAndChildScopeViolation(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	container := t.TempDir()
	repo := filepath.Join(container, "repo-conflict")
	base := initMergeTestRepo(t, repo, map[string]string{
		"pkg/a/shared.go": "package a\nconst V = 1\n",
		"pkg/b/other.go":  "package b\nconst O = 1\n",
		"peer/keep.txt":   "keep me\n",
	})

	// Create child branch mutating pkg/a/shared.go AND also create a violating branch touching pkg/b/other.go.
	childConflict := filepath.Join(t.TempDir(), "child-conflict")
	runMergeGitTest(t, repo, "worktree", "add", "-b", "wt-conflict", childConflict, base)
	if err := os.WriteFile(filepath.Join(childConflict, "pkg/a/shared.go"), []byte("package a\nconst V = 200\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runMergeGitTest(t, childConflict, "add", "--", "pkg/a/shared.go")
	runMergeGitTest(t, childConflict, "commit", "-m", "child change")

	childScopeBad := filepath.Join(t.TempDir(), "child-bad-scope")
	runMergeGitTest(t, repo, "worktree", "add", "-b", "wt-bad-scope", childScopeBad, base)
	if err := os.WriteFile(filepath.Join(childScopeBad, "pkg/b/other.go"), []byte("package b\nconst O = 99\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runMergeGitTest(t, childScopeBad, "add", "--", "pkg/b/other.go")
	runMergeGitTest(t, childScopeBad, "commit", "-m", "escaped owned_paths")

	// Advance parent main conflictingly on pkg/a/shared.go, plus leave unrelated peer dirty.
	if err := os.WriteFile(filepath.Join(repo, "pkg/a/shared.go"), []byte("package a\nconst V = 100\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runMergeGitTest(t, repo, "add", "--", "pkg/a/shared.go")
	runMergeGitTest(t, repo, "commit", "-m", "parent conflicting change")
	headBefore := runMergeGitTest(t, repo, "rev-parse", "HEAD")

	if err := os.WriteFile(filepath.Join(repo, "peer/keep.txt"), []byte("peer still editing\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	f := h.initSwarm("coord-conflict", "conflict-test", "Test merge conflict fail-closed")
	f.spawn("w1", RoleWorker, "pro-next")
	f.spawn("rv", RoleVerifier, "flash-next")
	f.task("t_a", "edit shared", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/a/**"} })
	f.claim("t_a", "w1")
	f.complete("t_a", "w1", "rv", "ok")

	if _, err := h.mgr.RunVerifiedRepoMergePipeline(context.Background(), RepoMergePipelineRequest{
		SwarmID:          f.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot:      repo,
			TaskName:      "t_a",
			OwnedPaths:    []string{"pkg/a/**"},
			ChildWorktree: &worktree.Info{Path: childConflict, Branch: "wt-conflict", SnapshotParent: base},
		}},
	}); !errors.Is(err, worktree.ErrMergeConflict) {
		t.Fatalf("expected worktree.ErrMergeConflict, got %v", err)
	}
	if headAfter := runMergeGitTest(t, repo, "rev-parse", "HEAD"); headAfter != headBefore {
		t.Fatalf("HEAD moved on merge conflict: %s -> %s", headBefore, headAfter)
	}
	peerKeep, _ := os.ReadFile(filepath.Join(repo, "peer/keep.txt"))
	if string(peerKeep) != "peer still editing\n" {
		t.Fatalf("unrelated peer file touched after conflict: %q", peerKeep)
	}

	// Child worktree touching outside task.OwnedPaths MUST fail preflight cleanly!
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(context.Background(), RepoMergePipelineRequest{
		SwarmID:          f.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot:      repo,
			TaskName:      "t_a",
			OwnedPaths:    []string{"pkg/a/**"},
			ChildWorktree: &worktree.Info{Path: childScopeBad, Branch: "wt-bad-scope", SnapshotParent: base},
		}},
	}); !errors.Is(err, ErrMergePathOverlap) {
		t.Fatalf("expected ErrMergePathOverlap for out-of-scope child diff, got %v", err)
	}
}

func mutateMergeTaskForTest(t *testing.T, mgr *Manager, swarmID, taskName string, fn func(*model.TaskRecord)) {
	t.Helper()
	ls, err := mgr.getLive(swarmID)
	if err != nil {
		t.Fatal(err)
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	snap := ls.aggregate.Snapshot()
	tk, ok := snap.Tasks[taskName]
	if !ok || tk == nil {
		t.Fatalf("task %q missing in %s", taskName, swarmID)
	}
	fn(tk)
	ls.aggregate.RestoreTasks(snap.Tasks, snap.TaskOrder)
	ls.dirtySet.MarkTask(taskName)
	ls.snapshots.invalidatePublished()
}

func TestRepoMergePipeline_WitnessQuorumStaleReviewsAndUnchangedGitState(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	container := t.TempDir()
	repo := filepath.Join(container, "repo-quorum")
	base := initMergeTestRepo(t, repo, map[string]string{
		"pkg/a/core.go":  "package a\nconst V = 1\n",
		"pkg/b/part.go":  "package b\nconst P = 1\n",
		"peer/staged.go": "package peer\nconst Keep = 1\n",
	})
	// Stage unrelated peer file in repo index; failed merges MUST leave HEAD & index untouched.
	if err := os.WriteFile(filepath.Join(repo, "peer/staged.go"), []byte("package peer\nconst Keep = 2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runMergeGitTest(t, repo, "add", "--", "peer/staged.go")
	headBefore := runMergeGitTest(t, repo, "rev-parse", "HEAD")

	// Prepare clean child worktree branch for worktree-merge mode negative checks.
	childWT := filepath.Join(t.TempDir(), "child-quorum")
	runMergeGitTest(t, repo, "worktree", "add", "-b", "wt-quorum", childWT, base)
	if err := os.WriteFile(filepath.Join(childWT, "pkg/a/core.go"), []byte("package a\nconst V = 2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runMergeGitTest(t, childWT, "add", "--", "pkg/a/core.go")
	runMergeGitTest(t, childWT, "commit", "-m", "child update")

	if err := os.WriteFile(filepath.Join(repo, "pkg/b/part.go"), []byte("package b\nconst P = 2\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Coordinator-accepted task with ZERO witness reviews (even with empty RequiredWitnesses).
	fNoRev := h.initSwarm("coord-norev", "norev", "Accepted without reviews")
	fNoRev.spawn("w1", RoleWorker, "pro-next")
	fNoRev.spawn("rv", RoleVerifier, "flash-next")
	fNoRev.task("t_norev", "no review worktree", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/a/**"} })
	fNoRev.task("t_norev_scoped", "no review scoped", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/b"} })
	fNoRev.claim("t_norev", "w1")
	fNoRev.complete("t_norev", "w1", "rv", "reported")
	fNoRev.claim("t_norev_scoped", "w1")
	fNoRev.complete("t_norev_scoped", "w1", "rv", "reported")
	for _, tn := range []string{"t_norev", "t_norev_scoped"} {
		mutateMergeTaskForTest(t, h.mgr, fNoRev.id, tn, func(tk *model.TaskRecord) {
			tk.RequiredWitnesses = nil
			tk.Reviews = nil
			tk.ReviewSlotState = nil
		})
	}

	// Reject in BOTH scoped-commit and worktree-merge modes, leaving HEAD & index untouched.
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          fNoRev.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot:    repo,
			TaskName:    "t_norev_scoped",
			OwnedPaths:  []string{"pkg/b"},
			SourceFiles: []string{"pkg/b/part.go"},
		}},
	}); !errors.Is(err, ErrMergeUnapprovedTask) {
		t.Fatalf("expected ErrMergeUnapprovedTask for zero-review scoped target, got %v", err)
	}
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          fNoRev.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot:      repo,
			TaskName:      "t_norev",
			OwnedPaths:    []string{"pkg/a/**"},
			ChildWorktree: &worktree.Info{Path: childWT, Branch: "wt-quorum", SnapshotParent: base},
		}},
	}); !errors.Is(err, ErrMergeUnapprovedTask) {
		t.Fatalf("expected ErrMergeUnapprovedTask for zero-review worktree target, got %v", err)
	}

	// 2. Stale-review negative cases: (a) review timestamp strictly precedes current generation's
	// ReportedAt, and (b) ReviewSlotState.SubjectDigest binds a stale review subject digest.
	fStale := h.initSwarm("coord-stale", "stale", "Stale review rejections")
	fStale.spawn("w1", RoleWorker, "pro-next")
	fStale.spawn("rv", RoleVerifier, "flash-next")
	fStale.task("t_stale_ts", "stale timestamp", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/a/**"} })
	fStale.claim("t_stale_ts", "w1")
	fStale.complete("t_stale_ts", "w1", "rv", "initial gen")

	mutateMergeTaskForTest(t, h.mgr, fStale.id, "t_stale_ts", func(tk *model.TaskRecord) {
		if tk.ReportedAt == nil || len(tk.Reviews) == 0 {
			t.Fatalf("expected ReportedAt and review populated on t_stale_ts")
		}
		futureReport := tk.ReportedAt.Add(time.Minute)
		tk.ReportedAt = &futureReport
		tk.Reviews[0].Timestamp = futureReport.Add(-2 * time.Minute)
	})

	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          fStale.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot:      repo,
			TaskName:      "t_stale_ts",
			OwnedPaths:    []string{"pkg/a/**"},
			ChildWorktree: &worktree.Info{Path: childWT, Branch: "wt-quorum", SnapshotParent: base},
		}},
	}); !errors.Is(err, ErrMergeUnapprovedTask) {
		t.Fatalf("expected ErrMergeUnapprovedTask for stale review timestamp, got %v", err)
	}

	fStale.task("t_stale_slot", "stale slot digest", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/b"} })
	fStale.claim("t_stale_slot", "w1")
	fStale.complete("t_stale_slot", "w1", "rv", "gen 1")
	mutateMergeTaskForTest(t, h.mgr, fStale.id, "t_stale_slot", func(tk *model.TaskRecord) {
		tk.ReviewSubjectDigest = strings.Repeat("a", 64)
		tk.ReviewSlotState = &model.ReviewSlotTaskState{
			SubjectDigest:        strings.Repeat("0", 64),
			SelectedReportDigest: strings.Repeat("b", 64),
		}
	})

	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          fStale.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot:    repo,
			TaskName:    "t_stale_slot",
			OwnedPaths:  []string{"pkg/b"},
			SourceFiles: []string{"pkg/b/part.go"},
		}},
	}); !errors.Is(err, ErrMergeUnapprovedTask) {
		t.Fatalf("expected ErrMergeUnapprovedTask for stale ReviewSlotState digest, got %v", err)
	}

	// 3. Partial required-witness quorum (only 1 of 2 required witnesses) and blocking dissent
	// MUST reject cleanly leaving HEAD & index untouched.
	fStale.spawn("rv2", RoleVerifier, "pro-next")
	fStale.task("t_partial_quorum", "partial quorum", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/b"}
		r.Witnesses = []string{"rv", "rv2"}
	})
	fStale.claim("t_partial_quorum", "w1")
	fStale.report("w1", "t_partial_quorum", "partial")
	fStale.review("rv", "t_partial_quorum", false, "rv verified")
	fStale.review("rv2", "t_partial_quorum", false, "rv2 verified")
	fStale.resolve("t_partial_quorum", "accept", "accepted")
	mutateMergeTaskForTest(t, h.mgr, fStale.id, "t_partial_quorum", func(tk *model.TaskRecord) {
		tk.RequiredWitnesses = []string{"rv", "rv2"}
		tk.Reviews = tk.Reviews[:1]
	})
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          fStale.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot:    repo,
			TaskName:    "t_partial_quorum",
			OwnedPaths:  []string{"pkg/b"},
			SourceFiles: []string{"pkg/b/part.go"},
		}},
	}); !errors.Is(err, ErrMergeUnapprovedTask) {
		t.Fatalf("expected ErrMergeUnapprovedTask for partial required witness quorum, got %v", err)
	}

	fStale.task("t_dissent", "blocking dissent", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/b"}
		r.Witnesses = []string{"rv", "rv2"}
	})
	fStale.claim("t_dissent", "w1")
	fStale.report("w1", "t_dissent", "disputed")
	fStale.review("rv", "t_dissent", false, "rv verified")
	fStale.review("rv2", "t_dissent", false, "rv2 verified")
	fStale.resolve("t_dissent", "accept", "accepted")
	mutateMergeTaskForTest(t, h.mgr, fStale.id, "t_dissent", func(tk *model.TaskRecord) {
		tk.DissentPolicy = "block_fast"
		tk.Reviews[0].Dissent = true
	})
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          fStale.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot:    repo,
			TaskName:    "t_dissent",
			OwnedPaths:  []string{"pkg/b"},
			SourceFiles: []string{"pkg/b/part.go"},
		}},
	}); !errors.Is(err, ErrMergeUnapprovedTask) {
		t.Fatalf("expected ErrMergeUnapprovedTask for blocking witness dissent, got %v", err)
	}

	// 4. Empty witness-approved task.OwnedPaths envelope MUST reject EVEN when caller supplies
	// OwnedPaths + SourceFiles or ChildWorktree, and CheckConflict errors MUST propagate
	// across BOTH scoped-commit and worktree-merge modes leaving HEAD & index untouched.
	fStale.task("t_empty_env", "empty task envelope", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/b"}
		r.Witnesses = []string{"rv", "rv2"}
	})
	fStale.claim("t_empty_env", "w1")
	fStale.report("w1", "t_empty_env", "completed")
	fStale.review("rv", "t_empty_env", false, "rv verified")
	fStale.review("rv2", "t_empty_env", false, "rv2 verified")
	fStale.resolve("t_empty_env", "accept", "accepted")
	mutateMergeTaskForTest(t, h.mgr, fStale.id, "t_empty_env", func(tk *model.TaskRecord) {
		tk.OwnedPaths = nil
	})
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          fStale.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot:    repo,
			TaskName:    "t_empty_env",
			OwnedPaths:  []string{"pkg/b"},
			SourceFiles: []string{"pkg/b/part.go"},
		}},
	}); !errors.Is(err, ErrMergeUnapprovedTask) || !errors.Is(err, ErrMergePathOverlap) {
		t.Fatalf("expected ErrMergeUnapprovedTask+ErrMergePathOverlap for empty approved envelope (scoped), got %v", err)
	}
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          fStale.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot:      repo,
			TaskName:      "t_empty_env",
			OwnedPaths:    []string{"pkg/a/**"},
			ChildWorktree: &worktree.Info{Path: childWT, Branch: "wt-quorum", SnapshotParent: base},
		}},
	}); !errors.Is(err, ErrMergeUnapprovedTask) || !errors.Is(err, ErrMergePathOverlap) {
		t.Fatalf("expected ErrMergeUnapprovedTask+ErrMergePathOverlap for empty approved envelope (worktree), got %v", err)
	}

	// Lease-check error propagation before either merge mode.
	fLeaseErr := h.initSwarm("coord-lease-err", "lease-err", "Propagate CheckConflict errors")
	fLeaseErr.spawn("w1", RoleWorker, "pro-next")
	fLeaseErr.spawn("rv", RoleVerifier, "flash-next")
	fLeaseErr.task("t_lease_wt", "wt merge", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/a/**"} })
	fLeaseErr.task("t_lease_sc", "scoped commit", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/b"} })
	fLeaseErr.claim("t_lease_wt", "w1")
	fLeaseErr.complete("t_lease_wt", "w1", "rv", "verified")
	fLeaseErr.claim("t_lease_sc", "w1")
	fLeaseErr.complete("t_lease_sc", "w1", "rv", "verified")
	wantLeaseErr := errors.New("simulated lease index failure")
	setTestRepoMergeConflictHook(fLeaseErr.id, func([]string, pathLeaseRequest) (*pathConflict, error) {
		return nil, wantLeaseErr
	})
	defer setTestRepoMergeConflictHook(fLeaseErr.id, nil)
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          fLeaseErr.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot:    repo,
			TaskName:    "t_lease_sc",
			OwnedPaths:  []string{"pkg/b"},
			SourceFiles: []string{"pkg/b/part.go"},
		}},
	}); !errors.Is(err, wantLeaseErr) || !errors.Is(err, ErrMergePathOverlap) {
		t.Fatalf("expected wrapped lease check error (scoped), got %v", err)
	}
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          fLeaseErr.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot:      repo,
			TaskName:      "t_lease_wt",
			OwnedPaths:    []string{"pkg/a/**"},
			ChildWorktree: &worktree.Info{Path: childWT, Branch: "wt-quorum", SnapshotParent: base},
		}},
	}); !errors.Is(err, wantLeaseErr) || !errors.Is(err, ErrMergePathOverlap) {
		t.Fatalf("expected wrapped lease check error (worktree), got %v", err)
	}
	setTestRepoMergeConflictHook(fLeaseErr.id, nil)

	// Assert HEAD and unrelated staged index remained untouched across ALL rejected merges.
	if headAfter := runMergeGitTest(t, repo, "rev-parse", "HEAD"); headAfter != headBefore {
		t.Fatalf("HEAD mutated on rejected merge: %s -> %s", headBefore, headAfter)
	}
	if stagedAfter := runMergeGitTest(t, repo, "diff", "--cached", "--name-only"); strings.TrimSpace(stagedAfter) != "peer/staged.go" {
		t.Fatalf("repo index mutated on rejected merge: got %q", stagedAfter)
	}

	// 5. Genuinely dual-witness reviewed positive fixture (2 required witnesses both approve current gen).
	fPos := h.initSwarm("coord-pos-dual", "pos-dual", "Dual-witness verified merge")
	fPos.spawn("w1", RoleWorker, "pro-next")
	fPos.spawn("rv1", RoleVerifier, "flash-next")
	fPos.spawn("rv2", RoleVerifier, "pro-next")
	fPos.task("t_dual_a", "dual wt merge", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/a/**"}
		r.Witnesses = []string{"rv1", "rv2"}
	})
	fPos.task("t_dual_b", "dual scoped commit", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/b"}
		r.Witnesses = []string{"rv1", "rv2"}
	})
	fPos.claim("t_dual_a", "w1")
	fPos.report("w1", "t_dual_a", "wt implementation ready")
	fPos.review("rv1", "t_dual_a", false, "rv1 verified diff")
	fPos.review("rv2", "t_dual_a", false, "rv2 verified tests")
	fPos.resolve("t_dual_a", "accept", "quorum approved")

	fPos.claim("t_dual_b", "w1")
	fPos.report("w1", "t_dual_b", "scoped file ready")
	fPos.review("rv1", "t_dual_b", false, "rv1 verified")
	fPos.review("rv2", "t_dual_b", false, "rv2 verified")
	fPos.resolve("t_dual_b", "accept", "quorum approved")

	posRes, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          fPos.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{
			{
				RepoRoot:      repo,
				TaskName:      "t_dual_a",
				OwnedPaths:    []string{"pkg/a/**"},
				ChildWorktree: &worktree.Info{Path: childWT, Branch: "wt-quorum", SnapshotParent: base},
			},
			{
				RepoRoot:    repo,
				TaskName:    "t_dual_b",
				OwnedPaths:  []string{"pkg/b"},
				SourceFiles: []string{"pkg/b/part.go"},
			},
		},
	})
	if err != nil {
		t.Fatalf("expected dual-witness approved merge to pass, got %v", err)
	}
	if len(posRes.Receipts) != 2 || posRes.Receipts[0].Status != "merged" || posRes.Receipts[1].Status != "committed" {
		t.Fatalf("unexpected positive dual-witness receipts: %+v", posRes.Receipts)
	}
	if stagedAfter := runMergeGitTest(t, repo, "diff", "--cached", "--name-only"); strings.TrimSpace(stagedAfter) != "peer/staged.go" {
		t.Fatalf("unrelated peer/staged.go altered after positive merge: got %q", stagedAfter)
	}
}

func TestRepoMergePipeline_PostCloseoutQuestionsAndMergeBaseLsTreeFailClosed(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	// 1. Post-closeout answered & dismissed questions updated in place inside UnresolvedQuestions
	// MUST unblock RunVerifiedRepoMergePipeline (and ChainFollowUp with MergeTargets), while still-open fails closed.
	container := t.TempDir()
	repo1 := filepath.Join(container, "repo-q")
	initMergeTestRepo(t, repo1, map[string]string{"pkg/q/f.go": "package q\n"})
	if err := os.WriteFile(filepath.Join(repo1, "pkg/q/f.go"), []byte("package q\nconst Ready = true\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	fq := h.initSwarm("coord-postq", "postq", "Post-closeout answered/dismissed unblock merge")
	fq.spawn("w1", RoleWorker, "pro-next")
	fq.spawn("rv", RoleVerifier, "flash-next")
	fq.task("t_q", "verified change in pkg/q", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/q"} })
	fq.claim("t_q", "w1")
	fq.complete("t_q", "w1", "rv", "verified")
	h.mgr.recordAttention(fq.id, AttentionEvent{
		ID: "q-ans", MemberName: "w1", ConversationID: fq.conv("w1"),
		Kind: EscalationKindPendingQuestion, Summary: "Confirm rollout?", Pending: true,
	})
	h.mgr.recordAttention(fq.id, AttentionEvent{
		ID: "q-dism", MemberName: "w1", ConversationID: fq.conv("w1"),
		Kind: EscalationKindPendingQuestion, Summary: "Optional telemetry?", Pending: true,
	})
	h.mgr.recordAttention(fq.id, AttentionEvent{
		ID: "q-open", MemberName: "w1", ConversationID: fq.conv("w1"),
		Kind: EscalationKindPendingQuestion, Summary: "Hold until signoff?", Pending: true,
	})
	fq.finish(SwarmStatusCompleted, true)

	recPre, err := h.mgr.SwarmHandoff(fq.id)
	if err != nil {
		t.Fatalf("SwarmHandoff pre-answer: %v", err)
	}
	var revQAns, revQDism string
	for _, q := range recPre.UnresolvedQuestions {
		switch q.QuestionID {
		case "q-ans":
			revQAns = q.Revision
		case "q-dism":
			revQDism = q.Revision
		}
	}
	if _, err := h.mgr.AnswerMemoriaHandoffQuestion(memoria.AnswerHandoffQuestionRequest{
		SwarmID:             fq.id,
		QuestionID:          "q-ans",
		ExpectedQuestionRev: revQAns,
		RequestID:           "req-ans-1",
		Status:              memoria.HandoffQuestionAnswered,
		Answer:              "yes",
		AnsweredBy:          "human",
	}); err != nil {
		t.Fatalf("AnswerMemoriaHandoffQuestion(answered): %v", err)
	}
	if _, err := h.mgr.AnswerMemoriaHandoffQuestion(memoria.AnswerHandoffQuestionRequest{
		SwarmID:             fq.id,
		QuestionID:          "q-dism",
		ExpectedQuestionRev: revQDism,
		RequestID:           "req-dism-1",
		Status:              memoria.HandoffQuestionDismissed,
		Answer:              "dismissed",
		AnsweredBy:          "human",
	}); err != nil {
		t.Fatalf("AnswerMemoriaHandoffQuestion(dismissed): %v", err)
	}

	// Still-open dependency must still block merge.
	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:            fq.id,
		DependsOnQuestions: []string{"q-open"},
		AllowedRepoRoots:   []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot: repo1, TaskName: "t_q", SourceFiles: []string{"pkg/q/f.go"},
		}},
	}); !errors.Is(err, ErrMergeBlockedByQuestion) {
		t.Fatalf("expected ErrMergeBlockedByQuestion for still-open question, got %v", err)
	}

	// Answered + Dismissed dependencies in UnresolvedQuestions MUST unblock merge!
	okRes, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:            fq.id,
		DependsOnQuestions: []string{"q-ans", "q-dism"},
		AllowedRepoRoots:   []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot: repo1, TaskName: "t_q", SourceFiles: []string{"pkg/q/f.go"},
		}},
	})
	if err != nil {
		t.Fatalf("expected post-closeout answered+dismissed questions to unblock merge, got %v", err)
	}
	if len(okRes.Receipts) != 1 || okRes.Receipts[0].Status != "committed" {
		t.Fatalf("unexpected receipt after unblocking questions: %+v", okRes.Receipts)
	}

	// 2(a). Child worktree merge MUST compute git merge-base(HEAD, childTip) rather than trusting
	// SnapshotParent; forged SnapshotParent == childTip must NOT mask out-of-scope child commits!
	repo2 := filepath.Join(container, "repo-wt")
	base2 := initMergeTestRepo(t, repo2, map[string]string{"pkg/in/ok.go": "package in\n"})
	wtSpoof := filepath.Join(t.TempDir(), "wt-spoof")
	runMergeGitTest(t, repo2, "worktree", "add", "-b", "wt-spoof", wtSpoof, "HEAD")
	if err := os.MkdirAll(filepath.Join(wtSpoof, "outside"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wtSpoof, "pkg/in/ok.go"), []byte("package in\nconst OK = 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wtSpoof, "outside/leak.txt"), []byte("out of scope"), 0o644); err != nil {
		t.Fatal(err)
	}
	runMergeGitTest(t, wtSpoof, "add", "pkg/in/ok.go", "outside/leak.txt")
	runMergeGitTest(t, wtSpoof, "commit", "-m", "in-scope and out-of-scope change")
	spoofTip := runMergeGitTest(t, wtSpoof, "rev-parse", "HEAD")

	fSpoof := h.initSwarm("coord-spoof", "spoof", "Reject spoofed SnapshotParent")
	fSpoof.spawn("w1", RoleWorker, "pro-next")
	fSpoof.spawn("rv", RoleVerifier, "flash-next")
	fSpoof.task("t_wt", "in-scope work only", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/in/**"} })
	fSpoof.claim("t_wt", "w1")
	fSpoof.complete("t_wt", "w1", "rv", "verified")

	if _, err := h.mgr.RunVerifiedRepoMergePipeline(h.ctx, RepoMergePipelineRequest{
		SwarmID:          fSpoof.id,
		AllowedRepoRoots: []string{container},
		Targets: []RepoMergeTarget{{
			RepoRoot:      repo2,
			TaskName:      "t_wt",
			ChildWorktree: &worktree.Info{Path: wtSpoof, Branch: "wt-spoof", SnapshotParent: spoofTip},
		}},
	}); !errors.Is(err, ErrMergePathOverlap) && !errors.Is(err, ErrMergePathUnsafe) {
		t.Fatalf("expected spoofed SnapshotParent out-of-scope commit rejected, got %v", err)
	}
	if headAfterSpoof := runMergeGitTest(t, repo2, "rev-parse", "HEAD"); headAfterSpoof != base2 {
		t.Fatalf("repo2 HEAD mutated despite out-of-scope child worktree: %s != %s", headAfterSpoof, base2)
	}

	// 2(b). validateGitTreeEntrySymlink MUST fail closed with ErrMergePathUnsafe on ls-tree errors,
	// and succeed cleanly only when ls-tree succeeds with empty output (e.g. deleted path).
	if err := validateGitTreeEntrySymlink(h.ctx, repo2, "0000000000000000000000000000000000000000", "pkg/in/ok.go"); !errors.Is(err, ErrMergePathUnsafe) {
		t.Fatalf("expected ErrMergePathUnsafe on invalid treeish ls-tree error, got %v", err)
	}
	if err := validateGitTreeEntrySymlink(h.ctx, repo2, base2, "pkg/in/deleted.go"); err != nil {
		t.Fatalf("expected nil when ls-tree succeeds cleanly on deleted path, got %v", err)
	}
}
