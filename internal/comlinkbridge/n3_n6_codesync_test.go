package comlinkbridge

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func initTestChildRepoFromBare(t *testing.T, bareDir, cloneDir, relFile, content string) string {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(bareDir), 0o755); err != nil {
		t.Fatal(err)
	}
	runRemoteCodingGit(t, filepath.Dir(bareDir), "init", "--bare", "-b", "main", bareDir)

	seedDir := filepath.Join(t.TempDir(), "seed")
	runRemoteCodingGit(t, filepath.Dir(seedDir), "clone", bareDir, seedDir)
	runRemoteCodingGit(t, seedDir, "config", "user.name", "Test User")
	runRemoteCodingGit(t, seedDir, "config", "user.email", "test@example.com")
	writeFileAndMkdir(t, filepath.Join(seedDir, relFile), []byte(content), 0o644)
	writeFileAndMkdir(t, filepath.Join(seedDir, "README.md"), []byte("shared repo\n"), 0o644)
	runRemoteCodingGit(t, seedDir, "add", ".")
	runRemoteCodingGit(t, seedDir, "commit", "-m", "initial commit")
	runRemoteCodingGit(t, seedDir, "push", "origin", "main")

	if err := os.MkdirAll(filepath.Dir(cloneDir), 0o755); err != nil {
		t.Fatal(err)
	}
	runRemoteCodingGit(t, filepath.Dir(cloneDir), "clone", "--origin", "origin", bareDir, cloneDir)
	return runRemoteCodingGit(t, cloneDir, "rev-parse", "HEAD")
}

func TestN3_MultiRepoUncommittedReverseSyncAndPrefixPersistence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	// Non-git parent workspace with two child git repos (alpha, beta).
	// Worker only has cloned repos; parent alpha advances ahead of worker alpha.
	bareRoot := t.TempDir()
	parentRoot := filepath.Join(t.TempDir(), "parent-ws")
	workerRoot := filepath.Join(t.TempDir(), "worker-ws")

	parentAlpha := filepath.Join(parentRoot, "alpha")
	parentBeta := filepath.Join(parentRoot, "beta")
	initTestChildRepoFromBare(t, filepath.Join(bareRoot, "alpha.git"), parentAlpha, filepath.Join("pkg", "alpha.go"), "package pkg\nconst Alpha = \"base\"\n")
	initTestChildRepoFromBare(t, filepath.Join(bareRoot, "beta.git"), parentBeta, filepath.Join("pkg", "beta.go"), "package pkg\nconst Beta = \"base\"\n")

	workerAlpha := filepath.Join(workerRoot, "alpha")
	workerBeta := filepath.Join(workerRoot, "beta")
	runRemoteCodingGit(t, t.TempDir(), "clone", "--origin", "origin", filepath.Join(bareRoot, "alpha.git"), workerAlpha)
	runRemoteCodingGit(t, t.TempDir(), "clone", "--origin", "origin", filepath.Join(bareRoot, "beta.git"), workerBeta)
	staleWorkerAlphaMain := runRemoteCodingGit(t, workerAlpha, "rev-parse", "HEAD")

	// Advance parent alpha by 2 commits ahead of worker's stale main.
	runRemoteCodingGit(t, parentAlpha, "config", "user.name", "Parent User")
	runRemoteCodingGit(t, parentAlpha, "config", "user.email", "parent@example.com")
	writeFileAndMkdir(t, filepath.Join(parentAlpha, "pkg", "alpha.go"), []byte("package pkg\nconst Alpha = \"parent-v1\"\n"), 0o644)
	runRemoteCodingGit(t, parentAlpha, "add", "pkg/alpha.go")
	runRemoteCodingGit(t, parentAlpha, "commit", "-m", "parent alpha v1")
	writeFileAndMkdir(t, filepath.Join(parentAlpha, "pkg", "alpha.go"), []byte("package pkg\nconst Alpha = \"parent-v2\"\n"), 0o644)
	runRemoteCodingGit(t, parentAlpha, "add", "pkg/alpha.go")
	runRemoteCodingGit(t, parentAlpha, "commit", "-m", "parent alpha v2")
	parentAlphaHead := runRemoteCodingGit(t, parentAlpha, "rev-parse", "HEAD")
	check(t, parentAlphaHead != staleWorkerAlphaMain, "expected parent alpha ahead of worker stale main")

	wantAlpha := []byte("package pkg\nconst Alpha = \"remote-uncommitted-n3\"\n")
	wantUntracked := []byte("package pkg\nfunc UncommittedNew() bool { return true }\n")

	var mu sync.Mutex
	var workerErr error
	workerLS := newRemoteCodingMockLS("n3-mr-worker", func(_ context.Context, _ string, start lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
		if len(start.WorkspaceURIs) != 1 || !strings.HasPrefix(start.WorkspaceURIs[0], "file://") {
			mu.Lock()
			workerErr = fmt.Errorf("expected 1 worktree URI, got %+v", start.WorkspaceURIs)
			mu.Unlock()
			return `{"summary": "bad ws", "outcome": "failed_safely", "content": "bad ws"}`
		}
		wtDir := strings.TrimPrefix(start.WorkspaceURIs[0], "file://")
		// Leave ONLY uncommitted tracked + untracked changes inside child worktree (NO git commit),
		// plus an unowned README edit that must stay out of reverse sync.
		writeFileAndMkdir(t, filepath.Join(wtDir, "pkg", "alpha.go"), wantAlpha, 0o644)
		writeFileAndMkdir(t, filepath.Join(wtDir, "pkg", "untracked_alpha.go"), wantUntracked, 0o644)
		writeFileAndMkdir(t, filepath.Join(wtDir, "README.md"), []byte("unowned scratch\n"), 0o644)
		return `{"summary": "Edited alpha uncommitted", "outcome": "completed", "content": "uncommitted-n3-ok"}`
	})

	rig := setupRemoteCodingRig(t, "", workerAlpha, workerLS, nil)
	snap := rig.initAndClaim(
		t, ctx, "conv-n3-mr", "N3 Multi-Repo Uncommitted Reverse Sync",
		"Modify alpha/pkg/alpha.go and alpha/pkg/untracked_alpha.go without committing",
		[]string{"file://" + parentRoot},
		"task_n3_mr", "",
		[]string{"alpha/pkg/alpha.go", "alpha/pkg/untracked_alpha.go"},
		0, "", false,
	)

	waitTaskStatus(t, rig.parentMgr, snap.SwarmID, "task_n3_mr", 30*time.Second, func(tr *swarm.TaskRecord) bool {
		return tr.Status == swarm.TaskStatusReported || tr.Status == swarm.TaskStatusAccepted
	})
	mu.Lock()
	must(t, workerErr)
	mu.Unlock()

	dispatches := rig.wireOps(rig.parentNum, rig.workerNum, OpTaskDispatch)
	check(t, len(dispatches) == 1 && dispatches[0].CodeSync != nil, "expected 1 dispatch with CodeSync, got %+v", dispatches)
	fwdCS := dispatches[0].CodeSync
	check(t, fwdCS.FromMultiRepoParent, "expected CodeSync.FromMultiRepoParent=true, got %+v", fwdCS)
	check(t, fwdCS.ChildRepoPrefix == "alpha", "expected CodeSync.ChildRepoPrefix=alpha, got %q", fwdCS.ChildRepoPrefix)
	check(t, fwdCS.BaseSHA == parentAlphaHead, "expected CodeSync.BaseSHA=%s (parent true head), got %q (stale=%s)", parentAlphaHead, fwdCS.BaseSHA, staleWorkerAlphaMain)

	outSHA := runRemoteCodingGit(t, parentAlpha, "rev-parse", "--verify", fmt.Sprintf("refs/nectere/%s/task_n3_mr/g1/out^{commit}", snap.SwarmID))
	blobA, errA := exec.Command("git", "-C", parentAlpha, "cat-file", "blob", outSHA+":pkg/alpha.go").Output()
	blobNew, errNew := exec.Command("git", "-C", parentAlpha, "cat-file", "blob", outSHA+":pkg/untracked_alpha.go").Output()
	blobR, errR := exec.Command("git", "-C", parentAlpha, "cat-file", "blob", outSHA+":README.md").Output()
	check(t, errA == nil && string(blobA) == string(wantAlpha), "alpha.go uncommitted edit dropped or mismatched: err=%v got=%q", errA, blobA)
	check(t, errNew == nil && string(blobNew) == string(wantUntracked), "untracked_alpha.go uncommitted file dropped: err=%v got=%q", errNew, blobNew)
	check(t, errR == nil && string(blobR) == "shared repo\n", "unowned README.md leaked: err=%v got=%q", errR, blobR)
}

func TestN3_ZeroMatchDirtyWarningAndArtifactSkip(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Run("zero_match_non_excluded_dirty_warns_without_auto_checkpoint_fallback", func(t *testing.T) {
		_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
		rig := setupRemoteCodingRig(t, parentRepo, workerRepo, newRemoteCodingMockLS("n3-warn", nil), nil)
		baseSHA := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD")

		wtPath := filepath.Join(t.TempDir(), "wt-zero-match")
		runRemoteCodingGit(t, workerRepo, "worktree", "add", "--detach", wtPath, baseSHA)
		t.Cleanup(func() {
			_, _ = runRemoteCodingGitAllowErr(workerRepo, "worktree", "remove", "--force", wtPath)
		})

		writeFileAndMkdir(t, filepath.Join(wtPath, "other", "unowned.go"), []byte("package other\n// dirty unowned\n"), 0o644)
		op := remoteOpMessage{
			SwarmID:    "swm-n3-warn",
			TaskName:   "task_zero_match",
			Generation: 1,
			OwnedPaths: []string{"pkg/owned.go"},
		}
		wt := &remoteTaskWorktree{
			repoDir:     workerRepo,
			path:        wtPath,
			baseSHA:     baseSHA,
			gen:         1,
			scopedPaths: []string{"pkg/owned.go"},
		}
		prep, warn, err := rig.workerHandler.captureRemoteTaskReverseCodeSync(ctx, InboundMessageContext{}, op, wt)
		check(t, err == nil, "unexpected err: %v", err)
		check(t, prep == nil, "expected prep=nil so AutoCheckpointWorkspace does not leak unowned files, got %+v", prep)
		check(t, warn != "" && strings.Contains(warn, "matching 0") && strings.Contains(warn, "other/unowned.go"), "expected clear zero-match warning, got %q", warn)
		check(t, runRemoteCodingGit(t, wtPath, "rev-parse", "HEAD") == baseSHA, "HEAD should not advance on zero-match")
	})

	t.Run("multi_repo_empty_stripped_scope_warns_and_does_not_leak", func(t *testing.T) {
		_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
		rig := setupRemoteCodingRig(t, parentRepo, workerRepo, newRemoteCodingMockLS("n3-mr-warn", nil), nil)
		baseSHA := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD")

		wtPath := filepath.Join(t.TempDir(), "wt-mr-zero")
		runRemoteCodingGit(t, workerRepo, "worktree", "add", "--detach", wtPath, baseSHA)
		t.Cleanup(func() {
			_, _ = runRemoteCodingGitAllowErr(workerRepo, "worktree", "remove", "--force", wtPath)
		})

		writeFileAndMkdir(t, filepath.Join(wtPath, "pkg", "wrong_repo.go"), []byte("package pkg\n"), 0o644)
		op := remoteOpMessage{
			SwarmID:    "swm-n3-mr-warn",
			TaskName:   "task_mr_zero",
			Generation: 1,
			OwnedPaths: []string{"alpha/pkg/alpha.go"},
		}
		wt := &remoteTaskWorktree{
			repoDir:             workerRepo,
			path:                wtPath,
			baseSHA:             baseSHA,
			gen:                 1,
			childRepoPrefix:     "beta",
			fromMultiRepoParent: true,
			scopedPaths:         nil, // stripping "alpha/..." inside child "beta" yields 0 paths
		}
		prep, warn, err := rig.workerHandler.captureRemoteTaskReverseCodeSync(ctx, InboundMessageContext{}, op, wt)
		check(t, err == nil, "unexpected err: %v", err)
		check(t, prep == nil, "expected prep=nil when multi-repo stripped scope is empty, got %+v", prep)
		check(t, warn != "" && strings.Contains(warn, `child_repo_prefix="beta"`) && strings.Contains(warn, "pkg/wrong_repo.go"), "expected child-prefix zero-match warning, got %q", warn)
	})

	t.Run("artifacts_only_dirty_skips_with_empty_warning", func(t *testing.T) {
		_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
		rig := setupRemoteCodingRig(t, parentRepo, workerRepo, newRemoteCodingMockLS("n3-art", nil), nil)
		baseSHA := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD")

		wtPath := filepath.Join(t.TempDir(), "wt-artifacts")
		runRemoteCodingGit(t, workerRepo, "worktree", "add", "--detach", wtPath, baseSHA)
		t.Cleanup(func() {
			_, _ = runRemoteCodingGitAllowErr(workerRepo, "worktree", "remove", "--force", wtPath)
		})

		for _, rel := range []string{filepath.Join("bin", "out"), filepath.Join("dist", "pkg.tgz"), filepath.Join("sidecars", "bin"), "go.work", "go.work.sum"} {
			writeFileAndMkdir(t, filepath.Join(wtPath, rel), []byte("artifact"), 0o644)
		}
		op := remoteOpMessage{
			SwarmID:    "swm-n3-art",
			TaskName:   "task_artifacts",
			Generation: 1,
			OwnedPaths: []string{"pkg/owned.go"},
		}
		wt := &remoteTaskWorktree{
			repoDir:     workerRepo,
			path:        wtPath,
			baseSHA:     baseSHA,
			gen:         1,
			scopedPaths: []string{"pkg/owned.go"},
		}
		prep, warn, err := rig.workerHandler.captureRemoteTaskReverseCodeSync(ctx, InboundMessageContext{}, op, wt)
		check(t, err == nil && prep == nil && warn == "", "expected clean skip (nil, \"\", nil), got prep=%v warn=%q err=%v", prep, warn, err)
	})
}

func TestN6_TrueBaseSHAPropagationAheadOfStalePeerMain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	bareDir, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
	verifierRepo := filepath.Join(filepath.Dir(workerRepo), "verifier-stale")
	runRemoteCodingGit(t, filepath.Dir(workerRepo), "clone", "--origin", "origin", bareDir, verifierRepo)
	stalePeerMain := runRemoteCodingGit(t, verifierRepo, "rev-parse", "HEAD")

	// Advance parentRepo 2 commits ahead of stalePeerMain (never pushed to bare/verifier).
	runRemoteCodingGit(t, parentRepo, "config", "user.name", "Parent")
	runRemoteCodingGit(t, parentRepo, "config", "user.email", "parent@example.com")
	writeFileAndMkdir(t, filepath.Join(parentRepo, "pkg", "base.go"), []byte("package pkg\nconst Step = 1\n"), 0o644)
	runRemoteCodingGit(t, parentRepo, "add", "pkg/base.go")
	runRemoteCodingGit(t, parentRepo, "commit", "-m", "parent ahead 1")
	writeFileAndMkdir(t, filepath.Join(parentRepo, "pkg", "base.go"), []byte("package pkg\nconst Step = 2\n"), 0o644)
	runRemoteCodingGit(t, parentRepo, "add", "pkg/base.go")
	runRemoteCodingGit(t, parentRepo, "commit", "-m", "parent ahead 2")
	trueParentBase := runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD")
	check(t, trueParentBase != stalePeerMain, "parent should be ahead of stale peer main")

	// 1) PrepareCodeSync(Direction=in) sets BaseSHA to trueParentBase, while Direction=out keeps commonBase.
	prepIn, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: parentRepo, SwarmID: "swm-n6-base", TaskName: "t_in",
		Generation: 1, Direction: CodeSyncDirectionIn, PeerTips: []string{stalePeerMain},
	})
	must(t, err)
	check(t, prepIn.Spec.BaseSHA == trueParentBase, "DirectionIn BaseSHA=%q, want %q (not stale %q)", prepIn.Spec.BaseSHA, trueParentBase, stalePeerMain)

	prepOut, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: parentRepo, SwarmID: "swm-n6-base", TaskName: "t_out",
		Generation: 1, Direction: CodeSyncDirectionOut, PeerTips: []string{stalePeerMain},
	})
	must(t, err)
	check(t, prepOut.Spec.BaseSHA == stalePeerMain, "DirectionOut BaseSHA=%q, want commonBase %q", prepOut.Spec.BaseSHA, stalePeerMain)

	// 2) Create a deliverable commit C_out on top of trueParentBase via detached worktree,
	// land it onto refs/nectere/.../out without moving parent HEAD, and verify
	// prepareReviewForwardCodeSyncWithRelease sets BaseSHA=trueParentBase (not stalePeerMain),
	// including on cache hit and zero-commit fast path.
	wtOut := filepath.Join(t.TempDir(), "wt-deliverable")
	runRemoteCodingGit(t, parentRepo, "worktree", "add", "--detach", wtOut, trueParentBase)
	t.Cleanup(func() {
		_, _ = runRemoteCodingGitAllowErr(parentRepo, "worktree", "remove", "--force", wtOut)
	})
	runRemoteCodingGit(t, wtOut, "config", "user.name", "Worker")
	runRemoteCodingGit(t, wtOut, "config", "user.email", "worker@example.com")
	writeFileAndMkdir(t, filepath.Join(wtOut, "pkg", "a.go"), []byte("package pkg\nconst Deliverable = true\n"), 0o644)
	runRemoteCodingGit(t, wtOut, "add", "pkg/a.go")
	runRemoteCodingGit(t, wtOut, "commit", "-m", "worker deliverable")
	outCommit := runRemoteCodingGit(t, wtOut, "rev-parse", "HEAD")

	rig := setupRemoteCodingRig(t, parentRepo, workerRepo, newRemoteCodingMockLS("n6-w", nil), newRemoteCodingMockLS("n6-v", nil))
	rig.verifierHandler.opts.DefaultGitDir = verifierRepo
	snap, err := rig.parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title: "N6 True BaseSHA", GoalPurpose: "Verify true BaseSHA", CoordinatorConvID: "conv-n6-base",
		AutoSettle: true, PermissionPolicy: schema.PermissionPolicyYOLO, WorkspaceURIs: []string{"file://" + parentRepo},
	})
	must(t, err)
	_, err = rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-n6-base", Name: "rem-verifier",
		Role: swarm.RoleVerifier, Transport: swarm.TransportComlink, ComlinkPeer: "verifier-host", Model: "opus-high", Brief: "verify",
	})
	must(t, err)
	rig.waitPeerOnline(t, rig.verNum, rig.verifierBridge)

	outRef, err := BuildDisjointRefName(snap.SwarmID, "task_n6_base", 1, CodeSyncDirectionOut)
	must(t, err)
	runRemoteCodingGit(t, parentRepo, "update-ref", outRef, outCommit)

	repoFP, err := ComputeRepoFingerprint(ctx, parentRepo)
	must(t, err)
	spec1, _, rel1, err := rig.parentBridge.Federation.PeerSessions.syncCommittedRepoToPeerSingleFlight(
		ctx, rig.verNum, snap.SwarmID, "rem-verifier", "task_n6_base", 1,
		parentRepo, repoFP, outCommit, []string{"file://" + parentRepo}, false, false,
	)
	must(t, err)
	if rel1 != nil {
		rel1(nil)
	}
	check(t, spec1.BaseSHA == trueParentBase, "review CodeSync.BaseSHA=%q, want trueParentBase %q (not stale %q)", spec1.BaseSHA, trueParentBase, stalePeerMain)
	check(t, spec1.CommitSHA == outCommit, "review CodeSync.CommitSHA=%q, want %q", spec1.CommitSHA, outCommit)

	// Cached / zero-commit follow-up preserves trueParentBase rather than reverting to CommitSHA or stalePeerMain.
	spec2, _, rel2, err := rig.parentBridge.Federation.PeerSessions.syncCommittedRepoToPeerSingleFlight(
		ctx, rig.verNum, snap.SwarmID, "rem-verifier", "task_n6_base", 2,
		parentRepo, repoFP, outCommit, []string{"file://" + parentRepo}, false, false,
	)
	must(t, err)
	if rel2 != nil {
		rel2(nil)
	}
	check(t, spec2.BaseSHA == trueParentBase, "cached review CodeSync.BaseSHA=%q, want %q", spec2.BaseSHA, trueParentBase)
}

func TestN6_RemoteReviewPromptIncludesBoundedDiffBundleAndSiblingScopes(t *testing.T) {
	t.Setenv(swarm.EnvMaxLocalActive, "4")
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	bareDir, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
	verifierRepo := filepath.Join(filepath.Dir(workerRepo), "verifier-n6-prompt")
	runRemoteCodingGit(t, filepath.Dir(workerRepo), "clone", "--origin", "origin", bareDir, verifierRepo)
	staleVerifierMain := runRemoteCodingGit(t, verifierRepo, "rev-parse", "HEAD")

	// Advance parent ahead of stale verifier repo so we can prove diff bundle uses true parent baseSHA.
	runRemoteCodingGit(t, parentRepo, "config", "user.name", "Parent")
	runRemoteCodingGit(t, parentRepo, "config", "user.email", "parent@example.com")
	writeFileAndMkdir(t, filepath.Join(parentRepo, "pkg", "prereq.go"), []byte("package pkg\nconst Prereq = \"ahead-on-parent\"\n"), 0o644)
	runRemoteCodingGit(t, parentRepo, "add", "pkg/prereq.go")
	runRemoteCodingGit(t, parentRepo, "commit", "-m", "parent prerequisite")
	trueParentBase := runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD")
	check(t, trueParentBase != staleVerifierMain, "parent should differ from stale verifier main")

	wantA := []byte("package pkg\nconst WorkerChange = \"n6-diff-visible\"\n")
	wantNew := []byte("package pkg\nfunc DiffBundled() string { return \"n6\" }\n")
	workerLS := newRemoteCodingMockLS("n6-worker", func(_ context.Context, _ string, start lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
		wtDir := strings.TrimPrefix(start.WorkspaceURIs[0], "file://")
		writeFileAndMkdir(t, filepath.Join(wtDir, "pkg", "a.go"), wantA, 0o644)
		writeFileAndMkdir(t, filepath.Join(wtDir, "pkg", "new_owned.go"), wantNew, 0o644)
		return `{"summary": "Updated pkg/a.go and added pkg/new_owned.go", "outcome": "completed", "content": "Done."}`
	})

	var mu sync.Mutex
	var observedPrompt string
	verifierLS := newRemoteCodingMockLS("n6-verifier", func(_ context.Context, _ string, _ lsclient.StartCascadeParams, send lsclient.SendMessageParams) string {
		mu.Lock()
		observedPrompt = send.Prompt
		mu.Unlock()
		return `{"dissent": false, "assessment": "Verified diff bundle and sibling scopes."}`
	})

	rig := setupRemoteCodingRig(t, parentRepo, workerRepo, workerLS, verifierLS)
	rig.verifierHandler.opts.DefaultGitDir = verifierRepo

	snap, err := rig.parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title: "N6 Diff Bundle Prompt", GoalPurpose: "Verify bounded diff bundle + sibling scopes on remote review",
		CoordinatorConvID: "conv-n6-prompt", AutoSettle: true, PermissionPolicy: schema.PermissionPolicyYOLO,
		WorkspaceURIs: []string{"file://" + parentRepo},
	})
	must(t, err)
	_, err = rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-n6-prompt", Name: "rem-worker",
		Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: "worker-host", Model: "pro-next", Brief: "work",
	})
	must(t, err)
	rig.waitPeerOnline(t, rig.workerNum, rig.workerBridge)
	_, err = rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-n6-prompt", Name: "rem-verifier",
		Role: swarm.RoleVerifier, Transport: swarm.TransportComlink, ComlinkPeer: "verifier-host", Model: "opus-high", Brief: "verify",
	})
	must(t, err)
	rig.waitPeerOnline(t, rig.verNum, rig.verifierBridge)

	_, err = rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-n6-prompt", Name: "local-sib",
		Role: swarm.RoleWorker, Transport: swarm.TransportLocal, Model: "auto", Brief: "sibling work",
	})
	must(t, err)

	// Create concurrent active sibling task holding pkg/sibling.go so SiblingScopes are populated.
	_, err = rig.parentMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-n6-prompt", Name: "task_sibling",
		Purpose: "Sibling task editing pkg/sibling.go", OwnedPaths: []string{"pkg/sibling.go"}, Outputs: []string{"output"},
	})
	must(t, err)
	_, err = rig.parentMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-n6-prompt", TaskName: "task_sibling", Assignee: "local-sib",
	})
	must(t, err)

	_, err = rig.parentMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-n6-prompt", Name: "task_n6_target",
		Purpose: "Update pkg/a.go and add pkg/new_owned.go", OwnedPaths: []string{"pkg/a.go", "pkg/new_owned.go"},
		Outputs: []string{"output"}, Witnesses: []string{"rem-verifier"}, DissentPolicy: "block",
	})
	must(t, err)
	_, err = rig.parentMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-n6-prompt", TaskName: "task_n6_target",
		Assignee: "rem-worker", Witnesses: []string{"rem-verifier"},
	})
	must(t, err)

	waitTaskStatus(t, rig.parentMgr, snap.SwarmID, "task_n6_target", 30*time.Second, func(tr *swarm.TaskRecord) bool {
		return tr.Status == swarm.TaskStatusAccepted
	})

	mu.Lock()
	gotPrompt := observedPrompt
	mu.Unlock()
	outSHA := runRemoteCodingGit(t, parentRepo, "rev-parse", "--verify", fmt.Sprintf("refs/nectere/%s/task_n6_target/g1/out^{commit}", snap.SwarmID))

	for _, want := range []string{
		"## Task Scope vs Sibling Active Tasks",
		"`task_sibling`",
		"pkg/sibling.go",
		"## Read-Only Diff Bundle (Bounded)",
		"- Range: `" + trueParentBase + "..",
		outSHA,
		"- Bundle SHA-256: `",
		"### git status --short",
		"### git diff --stat",
		"### Bounded Patch",
		`+const WorkerChange = "n6-diff-visible"`,
		`+func DiffBundled() string { return "n6" }`,
	} {
		if !strings.Contains(gotPrompt, want) {
			t.Fatalf("review prompt missing %q:\n%s", want, gotPrompt)
		}
	}
	if strings.Contains(gotPrompt, "Prereq") || strings.Contains(gotPrompt, staleVerifierMain+"..") {
		t.Fatalf("diff bundle leaked ancestor commits from stale peer main %s:\n%s", staleVerifierMain, gotPrompt)
	}
	revOps := rig.wireOps(rig.parentNum, rig.verNum, OpReviewRequest)
	check(t, len(revOps) == 1 && slices.Contains(revOps[0].OwnedPaths, "pkg/a.go") && len(revOps[0].SiblingScopes) == 1 && revOps[0].SiblingScopes[0].TaskName == "task_sibling",
		"expected OpReviewRequest with OwnedPaths + task_sibling SiblingScopes, got %+v", revOps)
}
