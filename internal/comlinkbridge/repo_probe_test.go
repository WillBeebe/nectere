package comlinkbridge

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func initTempGitRepoForProbe(t *testing.T, dir, content string) (string, string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, out)
		}
	}
	run("init", "-q")
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", "README.md")
	run("commit", "-q", "-m", "init")
	ctx := context.Background()
	fp, err := ComputeRepoFingerprint(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	head, err := resolveCommitSHA(ctx, dir, "HEAD")
	if err != nil {
		t.Fatal(err)
	}
	return fp, head
}

func cloneTempGitRepoForProbe(t *testing.T, src, dst string) {
	t.Helper()
	cmd := exec.Command("git", "clone", "-q", src, dst)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git clone %s -> %s: %v\n%s", src, dst, err, out)
	}
}

func TestRepoSyncProbeResolvesFromWorkspaceURIsWhenIdle(t *testing.T) {
	ctx := context.Background()
	t.Setenv(EnvComlinkRepoRoots, t.TempDir()) // isolate from real ~/repos

	repoDir := filepath.Join(t.TempDir(), "nectere")
	fp, head := initTempGitRepoForProbe(t, repoDir, "hello\n")

	// Idle worker daemon: DefaultGitDir="" and zero local swarms.
	h := &InboundDaemonHandler{opts: InboundDaemonOptions{DefaultGitDir: ""}}
	tips, err := h.HandleRepoSyncProbeWithURIs(ctx, "peer-1", fp, []string{"file://" + repoDir})
	if err != nil {
		t.Fatalf("HandleRepoSyncProbeWithURIs failed: %v", err)
	}
	if len(tips) == 0 || tips[0] != head {
		t.Fatalf("got tips %v want leading %s", tips, head)
	}

	// Verify PrepareCodeSync finds common base (zero-commit fast-path when clean).
	prep, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode:       CodeSyncModeGitBundle,
		RepoDir:    repoDir,
		SwarmID:    "swm-probe",
		TaskName:   "t_sync",
		Generation: 1,
		Direction:  CodeSyncDirectionIn,
		PeerTips:   tips,
	})
	if err != nil {
		t.Fatalf("PrepareCodeSync clean failed: %v", err)
	}
	if prep.Spec.BaseSHA != head || prep.Spec.CommitSHA != head || prep.Spec.TransferID != "" {
		t.Fatalf("unexpected clean fast-path spec: %+v", prep.Spec)
	}

	// Modify a scoped file on parent without committing; PrepareCodeSync must emit a delta bundle.
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("hello updated\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	prepDirty, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode:           CodeSyncModeGitBundle,
		RepoDir:        repoDir,
		SwarmID:        "swm-probe",
		TaskName:       "t_sync",
		Generation:     1,
		Direction:      CodeSyncDirectionIn,
		PeerTips:       tips,
		ScopedPaths:    []string{"README.md"},
		AutoCheckpoint: true,
	})
	if err != nil {
		t.Fatalf("PrepareCodeSync scoped dirty failed: %v", err)
	}
	if prepDirty.Spec.BaseSHA != head || prepDirty.Spec.CommitSHA == head || len(prepDirty.BundleBytes) == 0 {
		t.Fatalf("expected non-empty delta bundle from %s, got spec=%+v bytes=%d", head, prepDirty.Spec, len(prepDirty.BundleBytes))
	}
	// Parent HEAD must remain untouched.
	afterHead, err := resolveCommitSHA(ctx, repoDir, "HEAD")
	if err != nil || afterHead != head {
		t.Fatalf("parent HEAD mutated: got %s want %s (err=%v)", afterHead, head, err)
	}
}

func TestRepoSyncProbeCrossUserSearchRootsAndRenamedClone(t *testing.T) {
	ctx := context.Background()
	srcRepo := filepath.Join(t.TempDir(), "myproj")
	fp, head := initTempGitRepoForProbe(t, srcRepo, "root-a\n")

	// Case 1: different username path, same basename under NECTERE_COMLINK_REPO_ROOTS.
	root1 := t.TempDir()
	otherRepo := filepath.Join(root1, "unrelated")
	initTempGitRepoForProbe(t, otherRepo, "different-root\n")
	sameNameClone := filepath.Join(root1, "myproj")
	cloneTempGitRepoForProbe(t, srcRepo, sameNameClone)
	t.Setenv(EnvComlinkRepoRoots, root1)

	// Also point DefaultGitDir at the unrelated repo to verify mismatch does not block discovery.
	h := &InboundDaemonHandler{opts: InboundDaemonOptions{DefaultGitDir: otherRepo}}
	tips, err := h.HandleRepoSyncProbeWithURIs(ctx, "peer-alice", fp, []string{"file:///nonexistent/alice/repos/myproj"})
	if err != nil {
		t.Fatalf("same-basename cross-user probe failed: %v", err)
	}
	if len(tips) == 0 || tips[0] != head {
		t.Fatalf("got tips %v want leading %s", tips, head)
	}

	// Case 2: renamed clone (no basename match) discovered via bounded 1-level scan.
	root2 := t.TempDir()
	renamedClone := filepath.Join(root2, "myproj-bob-fork")
	cloneTempGitRepoForProbe(t, srcRepo, renamedClone)
	t.Setenv(EnvComlinkRepoRoots, root2)
	// Remove old clone to exercise cache invalidation + re-resolution.
	if err := os.RemoveAll(sameNameClone); err != nil {
		t.Fatal(err)
	}
	tips2, err := h.HandleRepoSyncProbeWithURIs(ctx, "peer-alice", fp, []string{"file:///nonexistent/alice/repos/myproj"})
	if err != nil {
		t.Fatalf("renamed-clone probe failed: %v", err)
	}
	if len(tips2) == 0 || tips2[0] != head {
		t.Fatalf("got tips2 %v want leading %s", tips2, head)
	}

	// Inbound task resolution must also locate the renamed cross-user clone by fingerprint.
	gotDir, gotFP := h.resolveInboundTaskGitRepo(ctx, remoteOpMessage{
		WorkspaceURIs: []string{"file:///nonexistent/alice/repos/myproj"},
		CodeSync:      &CodeSyncSpec{RepoFingerprint: fp},
	})
	wantDir, err := filepath.EvalSymlinks(renamedClone)
	if err != nil {
		t.Fatal(err)
	}
	if gotDir != wantDir || gotFP != fp {
		t.Fatalf("resolveInboundTaskGitRepo got (%q, %q) want (%q, %q)", gotDir, gotFP, renamedClone, fp)
	}

	// Case 3: nested container directory (e.g. ~/repos/Catena/<repo>) discovered
	// automatically when only parent ~/repos is listed in NECTERE_COMLINK_REPO_ROOTS.
	root3 := t.TempDir()
	containerClone := filepath.Join(root3, "Catena", "myproj")
	if err := os.MkdirAll(filepath.Dir(containerClone), 0o755); err != nil {
		t.Fatal(err)
	}
	cloneTempGitRepoForProbe(t, srcRepo, containerClone)
	t.Setenv(EnvComlinkRepoRoots, root3)
	if err := os.RemoveAll(renamedClone); err != nil {
		t.Fatal(err)
	}
	gotDir3, gotFP3 := h.resolveInboundTaskGitRepo(ctx, remoteOpMessage{
		WorkspaceURIs: []string{"file:///nonexistent/alice/repos/Catena/myproj"},
		CodeSync:      &CodeSyncSpec{RepoFingerprint: fp},
	})
	wantDir3, err := filepath.EvalSymlinks(containerClone)
	if err != nil {
		t.Fatal(err)
	}
	if gotDir3 != wantDir3 || gotFP3 != fp {
		t.Fatalf("nested Catena container probe got (%q, %q) want (%q, %q)", gotDir3, gotFP3, wantDir3, fp)
	}
}

func TestRepoSyncProbeFailClosedOnEmptyOrWrongFingerprint(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	repoDir := filepath.Join(root, "secret-repo")
	initTempGitRepoForProbe(t, repoDir, "secret\n")
	t.Setenv(EnvComlinkRepoRoots, root)

	h := &InboundDaemonHandler{opts: InboundDaemonOptions{DefaultGitDir: ""}}
	// Empty fingerprint must NOT scan untrusted URI hints or search roots.
	tips, err := h.HandleRepoSyncProbeWithURIs(ctx, "peer-x", "", []string{"file://" + repoDir})
	if err != nil || len(tips) != 0 {
		t.Fatalf("empty fingerprint leaked tips=%v err=%v", tips, err)
	}
	// Wrong fingerprint must return zero tips.
	tips, err = h.HandleRepoSyncProbeWithURIs(ctx, "peer-x", "deadbeefdeadbeefdeadbeef", []string{"file://" + repoDir})
	if err != nil || len(tips) != 0 {
		t.Fatalf("wrong fingerprint leaked tips=%v err=%v", tips, err)
	}
}
