package comlinkbridge

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func initTestRepoWithCommits(t *testing.T, dir, file string, contents ...string) (fp string, shas []string) {
	t.Helper()
	must(t, os.MkdirAll(dir, 0o755))
	runTestGit(t, dir, "init", "-b", "main")
	for i, c := range contents {
		gitCommitFile(t, dir, file, c, fmt.Sprintf("commit %d", i+1))
		sha := strings.TrimSpace(runTestGit(t, dir, "rev-parse", "HEAD"))
		shas = append(shas, sha)
	}
	var err error
	fp, err = ComputeRepoFingerprint(context.Background(), dir)
	must(t, err)
	return fp, shas
}

func TestColdBootstrap_EndToEndSingleRepoWritableROAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	t.Setenv(EnvComlinkRepoRoots, t.TempDir())
	t.Setenv(EnvComlinkRepoCacheDir, "")
	t.Setenv(EnvComlinkRepoCacheMaxBytes, "")
	t.Setenv(EnvComlinkColdBootstrapRepos, "")
	t.Setenv(EnvComlinkColdBootstrapSend, "")
	t.Setenv(EnvRemoteWorktreesDir, filepath.Join(t.TempDir(), "wts"))
	t.Setenv(EnvRemoteGoCache, "")
	t.Setenv(EnvRemoteGoCacheRoot, filepath.Join(t.TempDir(), "gocache"))

	parentRepoA := filepath.Join(t.TempDir(), "repo-alpha")
	fpA, shasA := initTestRepoWithCommits(t, parentRepoA, "hello.txt", "v1\n")
	sha1 := shasA[0]

	rig := setupRemoteCodingRig(t, parentRepoA, "", newRemoteCodingMockLS("cb", nil), nil)
	_, err := rig.parentBridge.Federation.RegisterRemoteMember(ctx, "swm-cb-e2e", &swarm.MemberRecord{
		Name: "w-cb", Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: "worker-host",
	})
	must(t, err)
	rig.waitPeerOnline(t, rig.workerNum, rig.workerBridge)

	// Use a parent-only path URI that does not exist on the worker host (since both
	// peers share one machine in this in-process test).
	remoteParentURI := "file://" + filepath.Join(t.TempDir(), "absent-on-worker", "repo-alpha")

	// 1. Both gates disabled: probe returns RepoMissing=false, Tips=nil.
	res, err := rig.parentBridge.Federation.ProbeRepoHeadsStatusWithURIs(ctx, rig.workerNum, fpA, []string{remoteParentURI})
	must(t, err)
	check(t, !res.RepoMissing && len(res.Tips) == 0, "expected plain empty probe with gates off, got %+v", res)

	// Seed stale positive tip and confirmed-commit shortcut, then enable receiver only.
	cacheKey := rig.workerNum + "\x00" + fpA
	rig.parentBridge.Federation.mu.Lock()
	rig.parentBridge.Federation.repoProbeCache[cacheKey] = repoProbeCacheEntry{
		tips:      []string{strings.Repeat("1", 40)},
		fetchedAt: time.Now().Add(-time.Minute), // expired for fresh hit, valid for stale fallback
	}
	rig.parentBridge.Federation.mu.Unlock()
	rig.parentBridge.Federation.syncCommitMu.Lock()
	rig.parentBridge.Federation.syncedCommits[syncedCommitKey{peerNum: rig.workerNum, repoFP: fpA, commitSHA: sha1}] = syncedCommitEntry{
		mode:     CodeSyncModeGitBundle,
		baseSHA:  sha1,
		syncedAt: time.Now(),
	}
	rig.parentBridge.Federation.syncCommitMu.Unlock()

	t.Setenv(EnvComlinkColdBootstrapRepos, "1")
	res, err = rig.parentBridge.Federation.ProbeRepoHeadsStatusWithURIs(ctx, rig.workerNum, fpA, []string{remoteParentURI})
	must(t, err)
	check(t, res.RepoMissing && len(res.Tips) == 0, "expected RepoMissing=true with receiver gate on, got %+v", res)

	// Verify explicit miss was NOT cached and cleared stale probe tips + syncedCommits.
	rig.parentBridge.Federation.mu.Lock()
	_, stillCached := rig.parentBridge.Federation.repoProbeCache[cacheKey]
	rig.parentBridge.Federation.mu.Unlock()
	check(t, !stillCached, "explicit miss must clear stale repoProbeCache and not cache miss")
	rig.parentBridge.Federation.syncCommitMu.Lock()
	_, stillSynced := rig.parentBridge.Federation.syncedCommits[syncedCommitKey{peerNum: rig.workerNum, repoFP: fpA, commitSHA: sha1}]
	rig.parentBridge.Federation.syncCommitMu.Unlock()
	check(t, !stillSynced, "explicit miss must invalidate syncedCommits for (peer, repoFP)")

	// 2. Sender gate still disabled: syncCommittedRepoToPeerSingleFlight must fail with ErrNoCommonGitBase hint.
	_, _, _, err = rig.parentBridge.Federation.syncCommittedRepoToPeerSingleFlight(
		ctx, rig.workerNum, "swm-20261230-120000-0001", "w1", "t1", 1,
		parentRepoA, fpA, sha1, []string{remoteParentURI}, false, true,
	)
	check(t, errors.Is(err, ErrNoCommonGitBase) && strings.Contains(err.Error(), EnvComlinkColdBootstrapSend),
		"expected ErrNoCommonGitBase with sender gate hint, got %v", err)

	// 3. Enable sender gate: verify syncCommittedRepoToPeerSingleFlight transfers a seed bundle and
	// prepareCommittedBundleSingleFlight keeps seed vs delta cache keys isolated.
	t.Setenv(EnvComlinkColdBootstrapSend, "1")
	_, deltaErr := rig.parentBridge.Federation.prepareCommittedBundleSingleFlight(
		ctx, parentRepoA, fpA, "swm-20261230-120000-0001", "t1", 1, sha1, nil, false, false,
	)
	check(t, errors.Is(deltaErr, ErrNoCommonGitBase), "delta with empty tips must fail, got %v", deltaErr)
	seedSpec, _, relSeed, err := rig.parentBridge.Federation.syncCommittedRepoToPeerSingleFlight(
		ctx, rig.workerNum, "swm-20261230-120000-0001", "w1", "t1", 1,
		parentRepoA, fpA, sha1, []string{remoteParentURI}, false, true,
	)
	must(t, err)
	relSeed(nil)
	check(t, seedSpec.TransferID != "" && seedSpec.CommitSHA == sha1 && seedSpec.RepoFingerprint == fpA,
		"unexpected single-flight seed spec: %+v", seedSpec)
	// Confirm delta key still misses bundleCache even after seed bundle is cached.
	_, deltaErr2 := rig.parentBridge.Federation.prepareCommittedBundleSingleFlight(
		ctx, parentRepoA, fpA, "swm-20261230-120000-0001", "t1", 1, sha1, nil, false, false,
	)
	check(t, errors.Is(deltaErr2, ErrNoCommonGitBase), "delta must not hit cached seed bundle, got %v", deltaErr2)
	_, _, seedBytes, ok := rig.workerBridge.Federation.TakeCompletedTransfer(rig.parentNum, seedSpec.TransferID)
	check(t, ok && len(seedBytes) > 0, "worker missing transferred cold-bootstrap seed bundle")

	meta := InboundMessageContext{PeerNumber: rig.parentNum, ProtoVersion: ComlinkProtoV2}
	op := remoteOpMessage{
		NectereOp: OpTaskDispatch, SwarmID: "swm-20261230-120000-0001", MemberName: "w1", TaskName: "t1", Generation: 1,
		WorkspaceURIs: []string{remoteParentURI}, CodeSync: &seedSpec,
	}
	wt, err := rig.workerHandler.unpackRemoteTaskWorktreesForPeer(ctx, meta, op, []remoteRepoBundle{{Spec: seedSpec, BundleBytes: seedBytes}})
	must(t, err)
	check(t, wt != nil && wt.baseSHA == sha1 && wt.repoFP == fpA, "unexpected writable wt: %+v", wt)
	data, err := os.ReadFile(filepath.Join(wt.path, "hello.txt"))
	must(t, err)
	check(t, string(data) == "v1\n", "unexpected hello.txt=%q", string(data))
	rig.workerHandler.removeTaskWorktrees(wt)

	// Managed store layout: .git, .anchor, .ready all exist under <workerDir>/repos.
	cacheRoot := filepath.Join(rig.workerDir, "repos")
	for _, p := range []string{managedRepoBareDir(cacheRoot, fpA), managedRepoAnchorDir(cacheRoot, fpA), managedRepoReadyFile(cacheRoot, fpA)} {
		_, sErr := os.Lstat(p)
		check(t, sErr == nil, "expected managed cache entry %q: %v", p, sErr)
	}

	// LocalCapacity advertises fpA and SupportsColdRepoBootstrap.
	capSnap := rig.workerHandler.LocalCapacity()
	check(t, capSnap.SupportsColdRepoBootstrap, "expected SupportsColdRepoBootstrap=true")
	_, foundFP := rig.workerHandler.managedBootstrapReadyHints()
	check(t, len(foundFP) == 1, "expected 1 ready hint, got %v", foundFP)

	// Read-only mount from the cached anchor works without re-sending bundle.
	roSpec := seedSpec
	roSpec.TransferID = ""
	roOp := op
	roOp.ReadOnly = true
	roOp.TaskName = "t1-ro"
	roOp.CodeSync = &roSpec
	roWT, err := rig.workerHandler.unpackRemoteTaskWorktreesForPeer(ctx, meta, roOp, []remoteRepoBundle{{Spec: roSpec}})
	must(t, err)
	roData, err := os.ReadFile(filepath.Join(roWT.path, "hello.txt"))
	must(t, err)
	check(t, string(roData) == "v1\n", "unexpected RO hello.txt=%q", string(roData))
	rig.workerHandler.removeTaskWorktrees(roWT)

	// 4. Subsequent probe returns commit1 (not RepoMissing).
	res, err = rig.parentBridge.Federation.ProbeRepoHeadsStatusWithURIs(ctx, rig.workerNum, fpA, nil)
	must(t, err)
	check(t, !res.RepoMissing && len(res.Tips) >= 1 && res.Tips[0] == sha1, "expected warm probe tip %s, got %+v", sha1, res)

	// 5. Descendant commit2 uses incremental delta and advances anchor HEAD monotonically.
	gitCommitFile(t, parentRepoA, "hello.txt", "v2\n", "commit 2")
	sha2 := strings.TrimSpace(runTestGit(t, parentRepoA, "rev-parse", "HEAD"))
	delta, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: parentRepoA,
		SwarmID: "swm-20261230-120000-0001", TaskName: "t2", Generation: 1,
		Direction: CodeSyncDirectionIn, TargetRev: sha2, PeerTips: res.Tips, AllowFullSeed: false,
	})
	must(t, err)
	check(t, len(delta.BundleBytes) > 0 && delta.Spec.CommitSHA == sha2, "expected incremental delta")
	op2 := remoteOpMessage{
		NectereOp: OpTaskDispatch, SwarmID: "swm-20261230-120000-0001", MemberName: "w1", TaskName: "t2", Generation: 1,
		CodeSync: &delta.Spec,
	}
	wt2, err := rig.workerHandler.unpackRemoteTaskWorktreesForPeer(ctx, meta, op2, []remoteRepoBundle{{Spec: delta.Spec, BundleBytes: delta.BundleBytes}})
	must(t, err)
	data2, err := os.ReadFile(filepath.Join(wt2.path, "hello.txt"))
	must(t, err)
	check(t, string(data2) == "v2\n", "unexpected v2 hello.txt=%q", string(data2))
	rig.workerHandler.removeTaskWorktrees(wt2)

	// 6. Daemon restart + rollback (disable new seeds): verified store stays discoverable at sha2.
	t.Setenv(EnvComlinkColdBootstrapRepos, "")
	restarted, err := NewInboundDaemonHandler(rig.workerMgr, rig.workerBridge.Federation, InboundDaemonOptions{
		DataDir:                rig.workerDir,
		CompletionPollInterval: -1,
	})
	must(t, err)
	t.Cleanup(restarted.Close)
	probeAfter, err := restarted.HandleRepoSyncProbeStatus(ctx, meta, fpA, nil)
	must(t, err)
	check(t, !probeAfter.RepoMissing && len(probeAfter.Tips) >= 1 && probeAfter.Tips[0] == sha2,
		"expected restarted daemon to serve sha2=%s, got %+v", sha2, probeAfter)

	// Missing repo B is NOT advertised as RepoMissing when receiver gate is disabled.
	fpB := strings.Repeat("b", 64)
	probeB, err := restarted.HandleRepoSyncProbeStatus(ctx, meta, fpB, nil)
	must(t, err)
	check(t, !probeB.RepoMissing && len(probeB.Tips) == 0, "expected disabled rollback to reject new miss, got %+v", probeB)
}

func TestColdBootstrap_MixedMultiRepoAndFallbackProtection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	rootsDir := t.TempDir()
	t.Setenv(EnvComlinkRepoRoots, rootsDir)
	t.Setenv(EnvComlinkColdBootstrapRepos, "1")
	t.Setenv(EnvRemoteWorktreesDir, filepath.Join(t.TempDir(), "wts"))
	t.Setenv(EnvRemoteGoCache, "")
	t.Setenv(EnvRemoteGoCacheRoot, filepath.Join(t.TempDir(), "gocache"))

	parentA := filepath.Join(t.TempDir(), "parent-a")
	parentB := filepath.Join(t.TempDir(), "parent-b")
	workerA := filepath.Join(rootsDir, "worker-a")
	fpA, shasA := initTestRepoWithCommits(t, parentA, "a.txt", "alpha\n")
	fpB, shasB := initTestRepoWithCommits(t, parentB, "b.txt", "beta\n")
	runTestGit(t, rootsDir, "clone", parentA, workerA)

	// Worker has DefaultGitDir=workerA, so repo B MUST bootstrap instead of falling back to workerA.
	rig := setupRemoteCodingRig(t, parentA, workerA, newRemoteCodingMockLS("cb-mr", nil), nil)
	_, err := rig.parentBridge.Federation.RegisterRemoteMember(ctx, "swm-cb-mr", &swarm.MemberRecord{
		Name: "w-cb-mr", Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: "worker-host",
	})
	must(t, err)
	rig.waitPeerOnline(t, rig.workerNum, rig.workerBridge)

	prepA, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: parentA, SwarmID: "swm-20261230-120001-0002", TaskName: "tmr", Generation: 1,
		Direction: CodeSyncDirectionIn, TargetRev: shasA[0], PeerTips: []string{shasA[0]},
	})
	must(t, err)
	prepA.Spec.RelMount = "a"

	prepB, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: parentB, SwarmID: "swm-20261230-120001-0002", TaskName: "tmr", Generation: 1,
		Direction: CodeSyncDirectionIn, TargetRev: shasB[0], AllowFullSeed: true, DisableGitRefFallback: true,
	})
	must(t, err)
	prepB.Spec.RelMount = "b"

	meta := InboundMessageContext{PeerNumber: rig.parentNum, ProtoVersion: ComlinkProtoV2}
	op := remoteOpMessage{
		NectereOp: OpTaskDispatch, SwarmID: "swm-20261230-120001-0002", MemberName: "w1", TaskName: "tmr", Generation: 1,
		CodeSync: &prepA.Spec, CodeSyncs: []CodeSyncSpec{prepA.Spec, prepB.Spec},
	}
	wt, err := rig.workerHandler.unpackRemoteTaskWorktreesForPeer(ctx, meta, op, []remoteRepoBundle{
		{Spec: prepA.Spec, BundleBytes: prepA.BundleBytes},
		{Spec: prepB.Spec, BundleBytes: prepB.BundleBytes},
	})
	must(t, err)
	t.Cleanup(func() { rig.workerHandler.removeTaskWorktrees(wt) })
	check(t, len(wt.mounts) == 2, "expected 2 mounts, got %d", len(wt.mounts))
	check(t, wt.mounts[0].RepoFP == fpA && wt.mounts[1].RepoFP == fpB, "unexpected mount FPs: %+v", wt.mounts)
	check(t, !rig.workerHandler.isManagedBootstrapRepo(wt.mounts[0].BaseRepoDir), "repo A should use local checkout")
	check(t, rig.workerHandler.isManagedBootstrapRepo(wt.mounts[1].BaseRepoDir), "repo B should use managed bootstrap store")
	bData, err := os.ReadFile(filepath.Join(wt.wsRoot, "b", "b.txt"))
	must(t, err)
	check(t, string(bData) == "beta\n", "unexpected b.txt=%q", string(bData))
	rig.workerHandler.removeTaskWorktrees(wt)

	// Operator checkout precedence: once workerB is cloned into rootsDir, a fresh daemon picks it over the managed cache.
	workerB := filepath.Join(rootsDir, "worker-b")
	runTestGit(t, rootsDir, "clone", parentB, workerB)
	fresh, err := NewInboundDaemonHandler(rig.workerMgr, rig.workerBridge.Federation, InboundDaemonOptions{
		DataDir:                rig.workerDir,
		CompletionPollInterval: -1,
	})
	must(t, err)
	t.Cleanup(fresh.Close)
	resolved := fresh.resolveRepoDirForProbe(ctx, fpB, nil)
	check(t, sameCanonicalPath(resolved, workerB), "expected operator checkout %q over managed cache, got %q", workerB, resolved)
}

func TestColdBootstrap_ConcurrentRecoveryAndFollower(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	t.Setenv(EnvComlinkRepoRoots, t.TempDir())
	t.Setenv(EnvComlinkColdBootstrapRepos, "1")
	t.Setenv(EnvRemoteWorktreesDir, filepath.Join(t.TempDir(), "wts"))

	parentRepo := filepath.Join(t.TempDir(), "repo-conc")
	fp, shas := initTestRepoWithCommits(t, parentRepo, "c.txt", "conc\n")
	prep, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: parentRepo, SwarmID: "swm-20261230-120002-0003", TaskName: "tc", Generation: 1,
		Direction: CodeSyncDirectionIn, TargetRev: shas[0], AllowFullSeed: true, DisableGitRefFallback: true,
	})
	must(t, err)

	h := newPolicyTestHarness(t, nil, schema.PermissionPolicyYOLO, nil, "")
	meta := InboundMessageContext{PeerNumber: h.parentA, PeerPubID: h.pubA.ID(), ProtoVersion: ComlinkProtoV2}
	op := remoteOpMessage{SwarmID: "swm-20261230-120002-0003", TaskName: "tc", Generation: 1}

	// Pre-seed an incomplete interrupted store (no .ready marker).
	root := h.handler.managedRepoCacheDir()
	must(t, os.MkdirAll(managedRepoBareDir(root, fp), 0o700))
	must(t, os.MkdirAll(managedRepoAnchorDir(root, fp), 0o700))
	check(t, h.handler.lookupManagedBootstrapRepo(ctx, fp) == "", "incomplete store without .ready must be ignored")

	// Launch 8 concurrent bootstrappers: all must succeed with exactly 1 publish attempt.
	const n = 8
	var wg sync.WaitGroup
	errs := make([]error, n)
	dirs := make([]string, n)
	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			d, gotFP, _, bErr := h.handler.bootstrapManagedRepo(ctx, meta, op, 1, prep.Spec, prep.BundleBytes)
			if bErr == nil && gotFP != fp {
				bErr = fmt.Errorf("fp=%s want %s", gotFP, fp)
			}
			dirs[idx], errs[idx] = d, bErr
		}(i)
	}
	wg.Wait()
	for i := range n {
		check(t, errs[i] == nil && dirs[i] != "", "worker %d failed: %v", i, errs[i])
	}
	check(t, h.handler.bootstrapStats.Attempts.Load() == 1 && h.handler.bootstrapStats.Succeeded.Load() == 1,
		"expected 1 attempt & 1 success, got attempts=%d succeeded=%d",
		h.handler.bootstrapStats.Attempts.Load(), h.handler.bootstrapStats.Succeeded.Load())

	// Follower with TransferID=="" waits on eager kickoffPreloadedBundleImports without deadlock.
	parentRepo2 := filepath.Join(t.TempDir(), "repo-follow")
	fp2, shas2 := initTestRepoWithCommits(t, parentRepo2, "f.txt", "follow\n")
	prep2, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: parentRepo2, SwarmID: "swm-20261230-120002-0004", TaskName: "tf", Generation: 1,
		Direction: CodeSyncDirectionIn, TargetRev: shas2[0], AllowFullSeed: true, DisableGitRefFallback: true,
	})
	must(t, err)
	opLead := remoteOpMessage{SwarmID: "swm-20261230-120002-0004", TaskName: "tf", Generation: 1, CodeSync: &prep2.Spec}
	h.handler.kickoffPreloadedBundleImports(meta, opLead, []remoteRepoBundle{{Spec: prep2.Spec, BundleBytes: prep2.BundleBytes}})
	followSpec := prep2.Spec
	followSpec.TransferID = ""
	opFollow := remoteOpMessage{SwarmID: "swm-20261230-120002-0004", TaskName: "tf", Generation: 1, ReadOnly: true, CodeSync: &followSpec}
	fWT, err := h.handler.unpackRemoteTaskWorktreesForPeer(ctx, meta, opFollow, []remoteRepoBundle{{Spec: followSpec}})
	must(t, err)
	t.Cleanup(func() { h.handler.removeTaskWorktrees(fWT) })
	check(t, fWT.repoFP == fp2 && fWT.baseSHA == shas2[0], "unexpected follower wt: %+v", fWT)
}

func TestColdBootstrap_SecurityAndFailClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	t.Setenv(EnvComlinkRepoRoots, t.TempDir())
	t.Setenv(EnvComlinkColdBootstrapRepos, "1")

	repoA := filepath.Join(t.TempDir(), "alpha-repo")
	repoB := filepath.Join(t.TempDir(), "beta-repo")
	fpA, shasA := initTestRepoWithCommits(t, repoA, "a.txt", "a\n")
	fpB, shasB := initTestRepoWithCommits(t, repoB, "b.txt", "b\n")

	prepA, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: repoA, SwarmID: "swm-20261230-120003-0001", TaskName: "ts", Generation: 1,
		Direction: CodeSyncDirectionIn, TargetRev: shasA[0], AllowFullSeed: true, DisableGitRefFallback: true,
	})
	must(t, err)
	prepB, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: repoB, SwarmID: "swm-20261230-120003-0001", TaskName: "ts", Generation: 1,
		Direction: CodeSyncDirectionIn, TargetRev: shasB[0], AllowFullSeed: true, DisableGitRefFallback: true,
	})
	must(t, err)

	// Invalid fingerprints rejected before touching disk.
	for _, bad := range []string{"", "../evil", strings.Repeat("a", 40), strings.Repeat("A", 64), "nectere-repo-fp/v1:" + fpA} {
		check(t, ValidateRepoFingerprint(bad) != nil, "expected invalid fp %q", bad)
	}

	// Reverse direction never allows full seed.
	_, err = PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: repoA, SwarmID: "swm-20261230-120003-0001", TaskName: "ts", Generation: 1,
		Direction: CodeSyncDirectionOut, TargetRev: shasA[0], AllowFullSeed: true,
	})
	check(t, errors.Is(err, ErrNoCommonGitBase), "reverse full seed must fail with ErrNoCommonGitBase, got %v", err)

	// Non-empty unrelated tips never trigger full seed.
	_, err = PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: repoA, SwarmID: "swm-20261230-120003-0001", TaskName: "ts", Generation: 1,
		Direction: CodeSyncDirectionIn, TargetRev: shasA[0], PeerTips: []string{shasB[0]}, AllowFullSeed: true,
	})
	check(t, errors.Is(err, ErrNoCommonGitBase), "unrelated tips must fail with ErrNoCommonGitBase, got %v", err)

	// Oversized seed fails with ErrBundleTooLarge and does not promote to git_ref.
	_, err = PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: repoA, SwarmID: "swm-20261230-120003-0001", TaskName: "ts", Generation: 1,
		Direction: CodeSyncDirectionIn, TargetRev: shasA[0], AllowFullSeed: true,
		MaxBundleBytes: 16, PeerSupportsGitRefRemote: true, LocalGitRemote: "origin",
	})
	check(t, errors.Is(err, ErrBundleTooLarge), "oversized seed must fail with ErrBundleTooLarge, got %v", err)

	// Policy checks: basename-only allowed_repos MUST NOT authorize bootstrap; exact FP & prefixed FP MUST.
	parentA := testPeerNum("parenta0", "a")
	parentB := testPeerNum("parentb0", "b")
	ps := &PeerPolicySet{
		Schema: PeerPolicySchema,
		Peers: map[string]PeerInboundPolicy{
			parentA: {CrossOwner: true, AllowedRepos: []string{"alpha-repo"}},
			parentB: {CrossOwner: true, AllowedRepos: []string{"nectere-repo-fp/v1:" + fpA}},
		},
	}
	h := newPolicyTestHarness(t, ps, schema.PermissionPolicyYOLO, boolPtr(true), "")
	metaA := InboundMessageContext{PeerNumber: h.parentA, PeerPubID: h.pubA.ID(), ProtoVersion: ComlinkProtoV2}
	metaB := InboundMessageContext{PeerNumber: h.parentB, PeerPubID: h.pubB.ID(), ProtoVersion: ComlinkProtoV2}
	absentAlphaURI := "file://" + filepath.Join(t.TempDir(), "absent-on-worker", "alpha-repo")
	op := remoteOpMessage{SwarmID: "swm-20261230-120003-0001", TaskName: "ts", Generation: 1, WorkspaceURIs: []string{absentAlphaURI}}

	prA, err := h.handler.HandleRepoSyncProbeStatus(ctx, metaA, fpA, op.WorkspaceURIs)
	must(t, err)
	check(t, !prA.RepoMissing, "basename-only allowed_repos must not advertise RepoMissing")
	_, _, _, err = h.handler.bootstrapManagedRepo(ctx, metaA, op, 1, prepA.Spec, prepA.BundleBytes)
	check(t, errors.Is(err, ErrPeerRepoNotAllowed), "basename-only allowed_repos must fail bootstrap, got %v", err)

	// Prefixed exact FP allows probe.
	prB, err := h.handler.HandleRepoSyncProbeStatus(ctx, metaB, fpA, nil)
	must(t, err)
	check(t, prB.RepoMissing, "prefixed exact FP must advertise RepoMissing")

	// Cross-owner disabled clears SupportsColdRepoBootstrap in CapacityForPeer.
	hClosed := newPolicyTestHarness(t, ps, schema.PermissionPolicyYOLO, boolPtr(false), "")
	capClosed := hClosed.handler.CapacityForPeer(hClosed.parentB, HostCapacity{FreeSlots: 4, SupportsColdRepoBootstrap: true})
	check(t, !capClosed.SupportsColdRepoBootstrap, "disallowed cross-owner peer must not see SupportsColdRepoBootstrap")

	// Cross-owner with empty allowed_repos rejected fail-closed.
	psEmpty := &PeerPolicySet{Schema: PeerPolicySchema, Peers: map[string]PeerInboundPolicy{parentA: {CrossOwner: true}}}
	hEmpty := newPolicyTestHarness(t, psEmpty, schema.PermissionPolicyYOLO, boolPtr(true), "")
	_, _, _, err = hEmpty.handler.bootstrapManagedRepo(ctx, InboundMessageContext{PeerNumber: hEmpty.parentA, PeerPubID: hEmpty.pubA.ID(), ProtoVersion: ComlinkProtoV2}, op, 1, prepA.Spec, prepA.BundleBytes)
	check(t, errors.Is(err, ErrPeerRepoNotAllowed), "cross-owner empty allowed_repos must fail, got %v", err)

	// Unauthorized peer rejected.
	metaAnon := InboundMessageContext{PeerNumber: testPeerNum("anon0000", "z"), ProtoVersion: ComlinkProtoV2}
	_, _, _, err = h.handler.bootstrapManagedRepo(ctx, metaAnon, op, 1, prepA.Spec, prepA.BundleBytes)
	check(t, errors.Is(err, ErrPeerNotAllowed), "unauthorized peer must fail, got %v", err)

	// Fingerprint mismatch (bundle B sent claiming fpA) rejected with no .ready left behind.
	badSpec := prepB.Spec
	badSpec.RepoFingerprint = fpA
	_, _, _, err = h.handler.bootstrapManagedRepo(ctx, metaB, op, 1, badSpec, prepB.BundleBytes)
	check(t, errors.Is(err, ErrInvalidGitSpec), "mismatched bundle FP must fail with ErrInvalidGitSpec, got %v", err)
	_, statErr := os.Lstat(managedRepoReadyFile(h.handler.managedRepoCacheDir(), fpA))
	check(t, errors.Is(statErr, os.ErrNotExist), "failed bootstrap must not leave .ready marker")

	// Missing identity root (orphan branch not reachable from HEAD) rejected explicitly.
	repoOrphan := filepath.Join(t.TempDir(), "orphan-repo")
	_, mainSHAs := initTestRepoWithCommits(t, repoOrphan, "m.txt", "main\n")
	runTestGit(t, repoOrphan, "checkout", "--orphan", "extra-root")
	runTestGit(t, repoOrphan, "rm", "-rf", ".")
	gitCommitFile(t, repoOrphan, "o.txt", "orphan\n", "orphan root")
	runTestGit(t, repoOrphan, "checkout", "main")
	orphanFP, err := ComputeRepoFingerprint(ctx, repoOrphan)
	must(t, err)
	prepOrphan, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode: CodeSyncModeGitBundle, RepoDir: repoOrphan, SwarmID: "swm-20261230-120003-0002", TaskName: "to", Generation: 1,
		Direction: CodeSyncDirectionIn, TargetRev: mainSHAs[0], AllowFullSeed: true, DisableGitRefFallback: true,
	})
	must(t, err)
	check(t, prepOrphan.Spec.RepoFingerprint == orphanFP, "expected multi-root FP")
	hOpen := newPolicyTestHarness(t, nil, schema.PermissionPolicyYOLO, nil, "")
	metaOpen := InboundMessageContext{PeerNumber: hOpen.parentA, PeerPubID: hOpen.pubA.ID(), ProtoVersion: ComlinkProtoV2}
	_, _, _, err = hOpen.handler.bootstrapManagedRepo(ctx, metaOpen, op, 1, prepOrphan.Spec, prepOrphan.BundleBytes)
	check(t, errors.Is(err, ErrInvalidGitSpec) && strings.Contains(err.Error(), "root commits"),
		"missing identity root must fail explicitly, got %v", err)

	// git_ref mode rejected on cold bootstrap.
	refSpec := prepA.Spec
	refSpec.Mode = CodeSyncModeGitRef
	refSpec.RefName = "refs/nectere/swm-1/t1/g1/in"
	_, _, _, err = hOpen.handler.bootstrapManagedRepo(ctx, metaOpen, op, 1, refSpec, nil)
	check(t, err != nil && strings.Contains(err.Error(), "git_ref"), "expected git_ref rejection, got %v", err)

	// Symlink at destination path rejected.
	rootOpen := hOpen.handler.managedRepoCacheDir()
	must(t, os.MkdirAll(rootOpen, 0o700))
	must(t, os.Symlink(t.TempDir(), managedRepoBareDir(rootOpen, fpA)))
	_, _, _, err = hOpen.handler.bootstrapManagedRepo(ctx, metaOpen, op, 1, prepA.Spec, prepA.BundleBytes)
	check(t, err != nil && strings.Contains(err.Error(), "symlink"), "expected symlink rejection, got %v", err)

	// Probe correlation ignores mismatched peer or repoFP, and legacy peerNum=="" cannot set RepoMissing.
	ch := make(chan RepoSyncProbeResult, 1)
	hOpen.bridge.Federation.mu.Lock()
	hOpen.bridge.Federation.repoProbes["probe-corr"] = repoProbeWaiter{peerNum: hOpen.parentA, repoFP: fpA, ch: ch}
	hOpen.bridge.Federation.mu.Unlock()
	hOpen.bridge.Federation.handleRepoSyncHeadsFromPeer(hOpen.parentB, remoteOpMessage{ProbeID: "probe-corr", RepoFingerprint: fpA, RepoMissing: true})
	hOpen.bridge.Federation.handleRepoSyncHeadsFromPeer(hOpen.parentA, remoteOpMessage{ProbeID: "probe-corr", RepoFingerprint: fpB, RepoMissing: true})
	select {
	case got := <-ch:
		t.Fatalf("mismatched probe reply should have been ignored, got %+v", got)
	default:
	}
	hOpen.bridge.Federation.handleRepoSyncHeads(remoteOpMessage{ProbeID: "probe-corr", RepoFingerprint: fpA, RepoMissing: true})
	gotLegacy := <-ch
	check(t, !gotLegacy.RepoMissing, "unauthenticated legacy reply must not set RepoMissing")
}

func TestColdBootstrap_LRUEvictionAndProtectedDataDir(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	t.Setenv(EnvComlinkRepoCacheDir, "")
	t.Setenv(EnvComlinkRepoRoots, t.TempDir())
	t.Setenv(EnvComlinkColdBootstrapRepos, "1")

	// Protected DataDir stays outside /.gemini/; non-protected stays at <DataDir>/repos.
	hProt := &InboundDaemonHandler{opts: InboundDaemonOptions{DataDir: filepath.Join(t.TempDir(), "home-sim", ".gemini", "antigravity", "sidecar_data", "nectere")}}
	check(t, !isProtectedAgentConfigPath(hProt.managedRepoCacheDir()), "protected DataDir leaked into cache path: %q", hProt.managedRepoCacheDir())
	plainDir := t.TempDir()
	hPlain := &InboundDaemonHandler{opts: InboundDaemonOptions{DataDir: plainDir}}
	check(t, hPlain.managedRepoCacheDir() == filepath.Join(plainDir, "repos"), "unexpected plain cache dir: %q", hPlain.managedRepoCacheDir())

	// LRU eviction skips active worktree repo and evicts oldest idle repo.
	h := newPolicyTestHarness(t, nil, schema.PermissionPolicyYOLO, nil, "")
	meta := InboundMessageContext{PeerNumber: h.parentA, PeerPubID: h.pubA.ID(), ProtoVersion: ComlinkProtoV2}
	op := remoteOpMessage{SwarmID: "swm-20261230-120004-0001", TaskName: "tlru", Generation: 1}
	payload := strings.Repeat("x", 16<<10)
	mkSeed := func(name string) (string, *PreparedCodeSync) {
		r := filepath.Join(t.TempDir(), name)
		fp, shas := initTestRepoWithCommits(t, r, "data.txt", name+payload)
		p, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
			Mode: CodeSyncModeGitBundle, RepoDir: r, SwarmID: "swm-20261230-120004-0001", TaskName: "tlru", Generation: 1,
			Direction: CodeSyncDirectionIn, TargetRev: shas[0], AllowFullSeed: true, DisableGitRefFallback: true,
		})
		must(t, err)
		return fp, p
	}
	fp1, p1 := mkSeed("r1")
	fp2, p2 := mkSeed("r2")
	fp3, p3 := mkSeed("r3")

	_, _, _, err := h.handler.bootstrapManagedRepo(ctx, meta, op, 1, p1.Spec, p1.BundleBytes)
	must(t, err)
	anchor2, _, _, err := h.handler.bootstrapManagedRepo(ctx, meta, op, 1, p2.Spec, p2.BundleBytes)
	must(t, err)

	root := h.handler.managedRepoCacheDir()
	oldTime := time.Now().Add(-2 * time.Hour)
	midTime := time.Now().Add(-1 * time.Hour)
	// Make fp2 oldest and pin it with an active worktree; make fp1 second-oldest and idle.
	must(t, os.Chtimes(managedRepoLastUsedFile(root, fp2), oldTime, oldTime))
	must(t, os.Chtimes(managedRepoLastUsedFile(root, fp1), midTime, midTime))
	h.handler.mu.Lock()
	h.handler.activeWorktrees["/fake/active/wt2"] = activeRemoteWorktree{repoDir: anchor2, wtPath: "/fake/active/wt2"}
	h.handler.mu.Unlock()
	t.Cleanup(func() {
		h.handler.mu.Lock()
		delete(h.handler.activeWorktrees, "/fake/active/wt2")
		h.handler.mu.Unlock()
	})

	// Set quota tiny so eviction runs when fp3 publishes; only fp1 should be evicted.
	h.handler.repoCacheMaxBytes = 1024
	_, _, _, err = h.handler.bootstrapManagedRepo(ctx, meta, op, 1, p3.Spec, p3.BundleBytes)
	must(t, err)
	check(t, h.handler.bootstrapStats.Evictions.Load() == 1, "expected 1 eviction, got %d", h.handler.bootstrapStats.Evictions.Load())
	check(t, h.handler.lookupManagedBootstrapRepo(ctx, fp1) == "", "oldest idle fp1 should be evicted")
	check(t, h.handler.lookupManagedBootstrapRepo(ctx, fp2) != "", "active fp2 must be preserved")
	check(t, h.handler.lookupManagedBootstrapRepo(ctx, fp3) != "", "newly published fp3 must be preserved")
}

func TestColdBootstrap_FedW5ScoringAndParity(t *testing.T) {
	now := time.Now().UTC()
	mkPeer := func(id string, fps []string, complete, cold bool) HostCandidate {
		return HostCandidate{
			PeerID: id, Online: true, ProtoVersion: ComlinkProtoV2, HelloVerified: true, Allowed: true,
			Capacity: HostCapacity{
				HostLabel: id, MaxLocalWorkers: 16, FreeSlots: 16, CPUCores: 16, CPUIdlePct: 90,
				MemTotalBytes: 32 << 30, MemAvailBytes: 24 << 30, DiskFreeBytes: 100 << 30,
				WarmRepoFingerprints: fps, WarmReposComplete: complete, SupportsColdRepoBootstrap: cold,
				UpdatedAt: now,
			},
		}
	}
	local := HostCandidate{
		PeerID: "local", IsLocal: true, Online: true,
		Capacity: HostCapacity{
			HostLabel: "local", MaxLocalWorkers: 8, FreeSlots: 8, CPUCores: 8, CPUIdlePct: 50,
			MemTotalBytes: 32 << 30, MemAvailBytes: 24 << 30, DiskFreeBytes: 100 << 30,
			WarmReposComplete: true, UpdatedAt: now,
		},
	}

	peerColdCapable := mkPeer("peer-cold-ok", []string{"fp-a"}, true, true)
	peerColdOff := mkPeer("peer-cold-off", []string{"fp-a"}, true, false)
	peerWarm := mkPeer("peer-warm", []string{"fp-a", "fp-b"}, true, false)

	// Sender opt-in OFF: peer-cold-ok is still rejected.
	profOff := TaskProfile{PlacementPolicy: PlacementPolicyMeshOnly, RequiredRepoFPs: []string{"fp-a", "fp-b"}, AllowColdBootstrap: false, Now: now}
	resOff := ScoreHost(local, []HostCandidate{peerColdCapable, peerColdOff}, profOff)
	check(t, resOff.FailClosedError != "" && len(resOff.Rejected) >= 2, "expected fail-closed when sender opt-in is off, got %+v", resOff)

	// Sender opt-in ON: peer-cold-ok accepted, peer-cold-off rejected.
	profOn := profOff
	profOn.AllowColdBootstrap = true
	resOn := ScoreHost(local, []HostCandidate{peerColdCapable, peerColdOff}, profOn)
	check(t, resOn.Winner.PeerID == "peer-cold-ok", "expected peer-cold-ok winner, got %+v", resOn)

	// Warm peer still beats cold-bootstrap peer by +150.
	resWarm := ScoreHost(local, []HostCandidate{peerColdCapable, peerWarm}, profOn)
	check(t, resWarm.Winner.PeerID == "peer-warm", "expected warm peer to win, got %+v", resWarm)
	scores := map[string]int64{}
	for _, r := range resWarm.Ranked {
		scores[r.PeerID] = r.Score
	}
	check(t, scores["peer-warm"]-scores["peer-cold-ok"] == 150, "expected +150 warm bonus diff, got %d", scores["peer-warm"]-scores["peer-cold-ok"])

	// Parity between fedw5 and fallback scorer.
	cfg := prepareScoreHostConfig(&profOn)
	for _, cand := range []HostCandidate{peerColdCapable, peerColdOff, peerWarm} {
		famPct, famKnown := extractHostQuotaPct(cand.Capacity.FamilyQuotaPct, profOn.ModelFamily)
		bucketPct, bucketKnown := extractHostQuotaPct(cand.Capacity.BucketQuotaPct, profOn.ModelBucket)
		s1, d1, r1 := scoreSingleCandidate(&cand, &cfg, &profOn)
		s2, d2, r2 := scoreSingleCandidateFallback(&cand, &cfg, &profOn, cand.PeerID, true, "", "", 0, "", famPct, famKnown, bucketPct, bucketKnown, "", "", "", 0, false, 0)
		check(t, s1 == s2 && d1 == d2 && r1 == r2, "fedw5 vs fallback mismatch for %s: (%d,%v,%q) vs (%d,%v,%q)", cand.PeerID, s1, d1, r1, s2, d2, r2)
	}
}
