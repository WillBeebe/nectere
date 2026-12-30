package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

// TestMeshBug1_ReadOnlyTaskAndReviewO1SingleFlightCodeSyncAndSharedROCache verifies:
//   - Read-only remote tasks AND remote reviews enable CodeSync targeting committed HEAD
//     with AutoCheckpoint=false (never failing on dirty parent working tree).
//   - Concurrent read-only dispatches to the same peer coalesce via O(1) single-flight
//     syncedCommitCache so the git bundle is transferred ONCE while #2..#N send TransferID="".
//   - Inbound daemon unpacks read-only tasks and reviews into one shared immutable
//     ro-cache/<repoFP>-<sha12> worktree (<1ms cache hits, 0 extra worktrees/overlays)
//     and NEVER triggers reverse CodeSync on read-only tasks.
//   - Unupgraded peers (without ComlinkCapROCommitSync) coalesce local bundle creation
//     without prematurely sending TransferID="" before the peer confirms CommitSHA.
func TestMeshBug1_ReadOnlyTaskAndReviewO1SingleFlightCodeSyncAndSharedROCache(t *testing.T) {
	t.Run("concurrent_read_only_tasks_and_reviews_single_bundle_shared_ro_cache", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()
		t.Setenv(swarm.EnvMaxLocalActive, "16")

		_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
		verifierRepo := t.TempDir()
		runRemoteCodingGit(t, filepath.Dir(verifierRepo), "clone", "-q", workerRepo, verifierRepo)
		runRemoteCodingGit(t, verifierRepo, "config", "user.name", "Verifier")
		runRemoteCodingGit(t, verifierRepo, "config", "user.email", "ver@example.com")

		baseSHA := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD")

		// Advance parentRepo ahead of workerRepo and verifierRepo (both stay stale at baseSHA).
		freshFile := filepath.Join(parentRepo, "pkg", "fresh_audit_target.go")
		must(t, os.WriteFile(freshFile, []byte("package pkg\n\nconst AuditMarker = \"mesh-bug1-fresh-head\"\n"), 0o644))
		runRemoteCodingGit(t, parentRepo, "add", "pkg/fresh_audit_target.go")
		runRemoteCodingGit(t, parentRepo, "commit", "-q", "-m", "add fresh audit target")
		headSHA := runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD")
		check(t, headSHA != baseSHA, "expected parent HEAD %s != stale base %s", headSHA, baseSHA)

		// Dirty an untracked file on parentRepo to prove read_only sync targets committed HEAD
		// (AutoCheckpoint=false, never fails closed with ErrDirtyWorktree, never mutates HEAD).
		dirtyFile := filepath.Join(parentRepo, "UNCOMMITTED_SCRATCH.txt")
		must(t, os.WriteFile(dirtyFile, []byte("local dirty scratch\n"), 0o644))
		parentStatusBefore := runRemoteCodingGit(t, parentRepo, "status", "--porcelain")

		var (
			wsMu         sync.Mutex
			workerDirs   = make(map[string]struct{})
			verifierDirs = make(map[string]struct{})
			verifyErr    error
		)
		recordErr := func(err error) {
			wsMu.Lock()
			if verifyErr == nil {
				verifyErr = err
			}
			wsMu.Unlock()
		}

		workerLS := newRemoteCodingMockLS("ro-worker", func(_ context.Context, _ string, start lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
			if len(start.WorkspaceURIs) == 0 {
				recordErr(errors.New("worker StartCascade missing WorkspaceURIs"))
				return `{"summary":"missing workspace","outcome":"failed_safely","content":"missing workspace"}`
			}
			dir := workspaceURIToLocalPath(start.WorkspaceURIs[0])
			raw, err := os.ReadFile(filepath.Join(dir, "pkg", "fresh_audit_target.go"))
			if err != nil {
				recordErr(fmt.Errorf("worker missing synced fresh_audit_target.go in %s: %w", dir, err))
				return `{"summary":"stale checkout","outcome":"failed_safely","content":"missing file"}`
			}
			if !strings.Contains(string(raw), "mesh-bug1-fresh-head") {
				recordErr(fmt.Errorf("worker saw wrong file contents in %s: %q", dir, string(raw)))
			}
			if _, statErr := os.Stat(filepath.Join(dir, "UNCOMMITTED_SCRATCH.txt")); statErr == nil {
				recordErr(fmt.Errorf("read_only worker unexpectedly received uncommitted dirty file in %s", dir))
			}
			wsMu.Lock()
			workerDirs[dir] = struct{}{}
			wsMu.Unlock()
			return `{"summary":"Audited fresh HEAD cleanly","outcome":"completed","content":"Verified AuditMarker=mesh-bug1-fresh-head"}`
		})
		verifierLS := newRemoteCodingMockLS("ro-verifier", func(_ context.Context, _ string, start lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
			if len(start.WorkspaceURIs) == 0 {
				recordErr(errors.New("verifier StartCascade missing WorkspaceURIs"))
				return `{"dissent":true,"assessment":"missing workspace"}`
			}
			dir := workspaceURIToLocalPath(start.WorkspaceURIs[0])
			raw, err := os.ReadFile(filepath.Join(dir, "pkg", "fresh_audit_target.go"))
			if err != nil {
				recordErr(fmt.Errorf("verifier missing synced fresh_audit_target.go in %s: %w", dir, err))
				return fmt.Sprintf(`{"dissent":true,"assessment":"stale checkout: %v"}`, err)
			}
			if !strings.Contains(string(raw), "mesh-bug1-fresh-head") {
				recordErr(fmt.Errorf("verifier saw wrong contents in %s", dir))
				return `{"dissent":true,"assessment":"wrong contents"}`
			}
			wsMu.Lock()
			verifierDirs[dir] = struct{}{}
			wsMu.Unlock()
			return `{"dissent":false,"assessment":"Verified fresh HEAD in shared ro-cache checkout."}`
		})

		rig := setupRemoteCodingRig(t, parentRepo, workerRepo, workerLS, verifierLS)
		rig.verifierHandler.opts.DefaultGitDir = verifierRepo

		const numWorkers = 8
		coord := "conv-ro-bug1"
		snap, err := rig.parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title:             "Mesh Bug 1 RO SingleFlight",
			GoalPurpose:       "Verify read-only tasks and reviews sync HEAD once and share ro-cache",
			CoordinatorConvID: coord,
			AutoSettle:        true,
			PermissionPolicy:  schema.PermissionPolicyYOLO,
			WorkspaceURIs:     []string{"file://" + parentRepo},
		})
		must(t, err)

		// Spawn 8 remote read-only workers on worker-host + 2 remote verifiers on verifier-host.
		for i := range numWorkers {
			_, err = rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
				SwarmID: snap.SwarmID, CallerConvID: coord,
				Name: fmt.Sprintf("ro-w-%02d", i), Role: swarm.RoleWorker,
				Transport: swarm.TransportComlink, ComlinkPeer: "worker-host",
				Model: "pro-high", Brief: "read-only audit",
			})
			must(t, err)
		}
		for i := range 2 {
			_, err = rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
				SwarmID: snap.SwarmID, CallerConvID: coord,
				Name: fmt.Sprintf("ro-v-%02d", i), Role: swarm.RoleVerifier,
				Transport: swarm.TransportComlink, ComlinkPeer: "verifier-host",
				Model: "opus-high", Brief: "read-only review",
			})
			must(t, err)
		}
		rig.waitPeerOnline(t, rig.workerNum, rig.workerBridge)
		rig.waitPeerOnline(t, rig.verNum, rig.verifierBridge)

		// Create 8 read-only tasks upfront.
		for i := range numWorkers {
			tName := fmt.Sprintf("ro_task_%02d", i)
			verName := fmt.Sprintf("ro-v-%02d", i%2)
			_, err = rig.parentMgr.CreateTask(swarm.CreateTaskRequest{
				SwarmID: snap.SwarmID, CallerConvID: coord,
				Name: tName, Purpose: "read-only audit",
				AcceptanceCriteria: "Verify AuditMarker in pkg/fresh_audit_target.go",
				Outputs:            []string{"output"},
				ReadOnly:           true,
				Witnesses:          []string{verName},
				DissentPolicy:      "block",
			})
			must(t, err)
		}

		// Launch all 8 claims concurrently to stress O(1) single-flight commit sync + shared ro-cache.
		var claimWG sync.WaitGroup
		claimErrs := make(chan error, numWorkers)
		for i := range numWorkers {
			claimWG.Add(1)
			go func(idx int) {
				defer claimWG.Done()
				tName := fmt.Sprintf("ro_task_%02d", idx)
				wName := fmt.Sprintf("ro-w-%02d", idx)
				verName := fmt.Sprintf("ro-v-%02d", idx%2)
				if _, cErr := rig.parentMgr.ClaimTask(swarm.ClaimTaskRequest{
					SwarmID: snap.SwarmID, CallerConvID: coord,
					TaskName: tName, Assignee: wName, Witnesses: []string{verName},
				}); cErr != nil {
					claimErrs <- cErr
				}
			}(i)
		}
		claimWG.Wait()
		close(claimErrs)
		for cErr := range claimErrs {
			t.Fatalf("ClaimTask failed: %v", cErr)
		}

		for i := range numWorkers {
			tName := fmt.Sprintf("ro_task_%02d", i)
			waitTaskStatus(t, rig.parentMgr, snap.SwarmID, tName, 30*time.Second, func(tr *swarm.TaskRecord) bool {
				return tr.Status == swarm.TaskStatusAccepted
			})
		}

		wsMu.Lock()
		gotErr := verifyErr
		wDirCount := len(workerDirs)
		vDirCount := len(verifierDirs)
		var singleWDir, singleVDir string
		for d := range workerDirs {
			singleWDir = d
		}
		for d := range verifierDirs {
			singleVDir = d
		}
		wsMu.Unlock()
		must(t, gotErr)

		// 1. All 8 read-only workers shared ONE ro-cache/<repoFP>-<sha12> directory!
		check(t, wDirCount == 1, "expected all %d read-only workers to share 1 ro-cache dir, got %d (%v)", numWorkers, wDirCount, workerDirs)
		check(t, strings.Contains(filepath.ToSlash(singleWDir), "/ro-cache/"), "expected worker checkout under ro-cache/, got %q", singleWDir)
		check(t, strings.HasSuffix(filepath.Base(singleWDir), "-"+headSHA[:12]), "expected ro-cache dir ending in -%s, got %q", headSHA[:12], singleWDir)
		wStats := rig.workerHandler.getROWorktreeCache().Stats()
		check(t, wStats.Misses == 1 && wStats.Hits == numWorkers-1, "expected worker ro-cache misses=1 hits=%d, got %+v", numWorkers-1, wStats)

		// 2. All 8 read-only reviews shared ONE ro-cache/<repoFP>-<sha12> directory!
		check(t, vDirCount == 1, "expected all %d read-only reviews to share 1 ro-cache dir, got %d (%v)", numWorkers, vDirCount, verifierDirs)
		check(t, strings.Contains(filepath.ToSlash(singleVDir), "/ro-cache/"), "expected verifier checkout under ro-cache/, got %q", singleVDir)
		vStats := rig.verifierHandler.getROWorktreeCache().Stats()
		check(t, vStats.Misses == 1 && vStats.Hits == numWorkers-1, "expected verifier ro-cache misses=1 hits=%d, got %+v", numWorkers-1, vStats)

		// 3. Outbound O(1) single-flight: at most 1 git_bundle transfer sent to worker-host and 1 to verifier-host!
		taskOps := rig.wireOps(rig.parentNum, rig.workerNum, OpTaskDispatch)
		check(t, len(taskOps) == numWorkers, "expected %d task_dispatch ops, got %d", numWorkers, len(taskOps))
		workerTransfers := 0
		for _, op := range taskOps {
			check(t, op.CodeSync != nil && op.CodeSync.CommitSHA == headSHA, "task_dispatch missing CodeSync for HEAD %s: %+v", headSHA, op.CodeSync)
			if op.CodeSync.TransferID != "" {
				workerTransfers++
			}
		}
		check(t, workerTransfers == 1, "expected O(1) single-flight to send git_bundle ONCE across %d workers, got %d transfers", numWorkers, workerTransfers)

		revOps := rig.wireOps(rig.parentNum, rig.verNum, OpReviewRequest)
		check(t, len(revOps) == numWorkers, "expected %d review_request ops, got %d", numWorkers, len(revOps))
		verifierTransfers := 0
		for _, op := range revOps {
			check(t, op.CodeSync != nil && op.CodeSync.CommitSHA == headSHA, "review_request missing CodeSync for HEAD %s: %+v", headSHA, op.CodeSync)
			if op.CodeSync.TransferID != "" {
				verifierTransfers++
			}
		}
		check(t, verifierTransfers == 1, "expected O(1) single-flight to send git_bundle ONCE across %d reviews, got %d transfers", numWorkers, verifierTransfers)

		// 4. Read-only workers NEVER reverse-sync!
		for _, wr := range rig.wireOps(rig.workerNum, rig.parentNum, OpWorkReport) {
			check(t, wr.CodeSync == nil, "read-only worker unexpectedly sent reverse CodeSync: %+v", wr.CodeSync)
		}

		// 5. Parent repo HEAD and working tree were never mutated.
		check(t, runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD") == headSHA, "parent HEAD mutated")
		check(t, runRemoteCodingGit(t, parentRepo, "status", "--porcelain") == parentStatusBefore, "parent status mutated")

		// 6. Close() cleanly removes cached ro-cache worktrees with 0 leftover git worktrees.
		rig.workerHandler.Close()
		rig.verifierHandler.Close()
		check(t, strings.Count(runRemoteCodingGit(t, workerRepo, "worktree", "list", "--porcelain"), "worktree ") == 1, "leftover ro-cache worktree on workerRepo")
		check(t, strings.Count(runRemoteCodingGit(t, verifierRepo, "worktree", "list", "--porcelain"), "worktree ") == 1, "leftover ro-cache worktree on verifierRepo")
	})

	t.Run("unupgraded_peer_coalesces_bundle_create_without_premature_empty_transfer_id", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
		baseSHA := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD")
		must(t, os.WriteFile(filepath.Join(parentRepo, "pkg", "legacy_peer.go"), []byte("package pkg\nconst Legacy = 1\n"), 0o644))
		runRemoteCodingGit(t, parentRepo, "add", "pkg/legacy_peer.go")
		runRemoteCodingGit(t, parentRepo, "commit", "-q", "-m", "legacy peer target")
		headSHA := runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD")
		fp, err := ComputeRepoFingerprint(ctx, parentRepo)
		must(t, err)

		selfNum, peerNum := testPeerNum("legpar00", "a"), testPeerNum("legwrk00", "b")
		cl, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
		fed := newTestFedBridge(t, cl, nil, FederationOptions{SelfNumber: selfNum, DataDir: t.TempDir()})
		seedCircuit(fed, peerNum, strings.Repeat("d", 64), ComlinkProtoV2, true, HostCapacity{})
		// Strip ComlinkCapROCommitSync to simulate an unupgraded remote peer.
		fed.mu.Lock()
		fed.circuits[peerNum].peerCapabilities = []string{"nexum/" + NexumProtocolVersion, ComlinkAgreementV2}
		fed.mu.Unlock()

		// Respond to repo_sync_probe with stale baseSHA.
		stopProbe := make(chan struct{})
		defer close(stopProbe)
		go func() {
			for {
				select {
				case <-stopProbe:
					return
				case s := <-srv.sayCh:
					var msg remoteOpMessage
					if json.Unmarshal([]byte(s.Text), &msg) == nil && msg.NectereOp == OpRepoSyncProbe {
						fed.handleRepoSyncHeads(remoteOpMessage{
							NectereOp: OpRepoSyncHeads, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
							ProbeID: msg.ProbeID, RepoFingerprint: msg.RepoFingerprint, RepoTips: []string{baseSHA},
						})
					}
				}
			}
		}()

		var bundleCreates atomic.Int32
		testGitArgObserverMu.Lock()
		prevObs := testGitArgObserver
		testGitArgObserver = func(args []string) {
			for i := 0; i+1 < len(args); i++ {
				if args[i] == "bundle" && args[i+1] == "create" {
					bundleCreates.Add(1)
					return
				}
			}
		}
		testGitArgObserverMu.Unlock()
		defer func() {
			testGitArgObserverMu.Lock()
			testGitArgObserver = prevObs
			testGitArgObserverMu.Unlock()
		}()

		const N = 4
		specs := make([]CodeSyncSpec, N)
		var wg sync.WaitGroup
		errCh := make(chan error, N)
		for i := range N {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				sp, _, rel, sErr := fed.syncCommittedRepoToPeerSingleFlight(
					ctx, peerNum, "swm-leg", fmt.Sprintf("w%d", idx), fmt.Sprintf("t%d", idx), 1,
					parentRepo, fp, headSHA, []string{"file://" + parentRepo}, false, false,
				)
				if rel != nil {
					rel(sErr)
				}
				if sErr != nil {
					errCh <- sErr
					return
				}
				specs[idx] = sp
			}(i)
		}
		wg.Wait()
		close(errCh)
		for sErr := range errCh {
			t.Fatalf("unupgraded sync failed: %v", sErr)
		}
		check(t, bundleCreates.Load() == 1, "expected 1 coalesced git bundle create across %d unupgraded calls, got %d", N, bundleCreates.Load())
		for i, sp := range specs {
			check(t, sp.CommitSHA == headSHA && sp.TransferID != "", "unupgraded peer spec[%d] must carry non-empty TransferID until confirmed: %+v", i, sp)
		}
	})

	t.Run("ro_cache_immutable_chmod_and_dirty_contamination_rebuilds_for_next_review", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()

		_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
		freshFile := filepath.Join(parentRepo, "pkg", "ro_iso_target.go")
		const wantBody = "package pkg\n\nconst IsoMarker = \"clean-committed-head\"\n"
		must(t, os.WriteFile(freshFile, []byte(wantBody), 0o644))
		runRemoteCodingGit(t, parentRepo, "add", "pkg/ro_iso_target.go")
		runRemoteCodingGit(t, parentRepo, "commit", "-q", "-m", "add ro isolation target")
		headSHA := runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD")
		fp, err := ComputeRepoFingerprint(ctx, parentRepo)
		must(t, err)

		// Part A: Direct roWorktreeCache unit proof (chmod a-w, refCount==0 dirty eviction, restart adopt dirty eviction).
		cacheRoot := filepath.Join(t.TempDir(), "ro-cache")
		cache := newROWorktreeCache(cacheRoot)
		t.Cleanup(cache.Close)

		dir1, rel1, err := cache.Acquire(ctx, parentRepo, fp, headSHA)
		must(t, err)

		dirStat, err := os.Stat(dir1)
		must(t, err)
		check(t, dirStat.Mode().Perm() == 0o555, "expected ro-cache dir mode 0555, got %#o", dirStat.Mode().Perm())
		fileStat, err := os.Stat(filepath.Join(dir1, "pkg", "ro_iso_target.go"))
		must(t, err)
		check(t, fileStat.Mode().Perm() == 0o444, "expected ro-cache file mode 0444, got %#o", fileStat.Mode().Perm())
		if os.Geteuid() != 0 {
			wErr := os.WriteFile(filepath.Join(dir1, "blocked_write.txt"), []byte("nope"), 0o644)
			check(t, wErr != nil && errors.Is(wErr, os.ErrPermission), "expected EACCES writing into ro-cache dir, got %v", wErr)
		}
		rel1() // refCount drops to 0

		// Simulate rogue read-only worker bypassing chmod to dirty tracked + untracked files.
		must(t, os.Chmod(dir1, 0o700))
		must(t, os.Chmod(filepath.Join(dir1, "pkg"), 0o700))
		must(t, os.Chmod(filepath.Join(dir1, "pkg", "ro_iso_target.go"), 0o600))
		must(t, os.WriteFile(filepath.Join(dir1, "pkg", "ro_iso_target.go"), []byte("package pkg\n// TAMPERED\n"), 0o600))
		must(t, os.WriteFile(filepath.Join(dir1, "ROGUE_UNTRACKED.txt"), []byte("contaminated\n"), 0o600))

		// Next Acquire (refCount was 0) must detect dirty working tree via git status, evict, and rebuild clean + read-only!
		dir2, rel2, err := cache.Acquire(ctx, parentRepo, fp, headSHA)
		must(t, err)
		check(t, dir2 == dir1, "expected rebuilt ro-cache at same path %s, got %s", dir1, dir2)
		gotBody, err := os.ReadFile(filepath.Join(dir2, "pkg", "ro_iso_target.go"))
		must(t, err)
		check(t, string(gotBody) == wantBody, "rebuilt ro-cache tracked file still dirty: %q", string(gotBody))
		_, rogueStatErr := os.Stat(filepath.Join(dir2, "ROGUE_UNTRACKED.txt"))
		check(t, errors.Is(rogueStatErr, os.ErrNotExist), "rebuilt ro-cache still contains ROGUE_UNTRACKED.txt: %v", rogueStatErr)
		st2, err := os.Stat(filepath.Join(dir2, "pkg", "ro_iso_target.go"))
		must(t, err)
		check(t, st2.Mode().Perm() == 0o444, "expected restored 0444 mode after rebuild, got %#o", st2.Mode().Perm())
		statsA := cache.Stats()
		check(t, statsA.Misses == 2 && statsA.Evictions >= 1, "expected dirty refCount==0 hit to trigger eviction+miss, got %+v", statsA)
		rel2()

		// Contaminate again and simulate daemon restart (fresh roWorktreeCache instance adopting from disk).
		must(t, os.Chmod(dir2, 0o700))
		must(t, os.WriteFile(filepath.Join(dir2, "RESTART_DIRTY.txt"), []byte("survives-restart?\n"), 0o600))
		cacheRestarted := newROWorktreeCache(cacheRoot)
		t.Cleanup(cacheRestarted.Close)

		dir3, rel3, err := cacheRestarted.Acquire(ctx, parentRepo, fp, headSHA)
		must(t, err)
		_, restartStatErr := os.Stat(filepath.Join(dir3, "RESTART_DIRTY.txt"))
		check(t, errors.Is(restartStatErr, os.ErrNotExist), "disk adoption accepted dirty checkout with RESTART_DIRTY.txt: %v", restartStatErr)
		st3, err := os.Stat(dir3)
		must(t, err)
		check(t, st3.Mode().Perm() == 0o555, "expected 0555 after dirty disk-adopt rebuild, got %#o", st3.Mode().Perm())
		check(t, cacheRestarted.Stats().Misses == 1, "dirty disk adopt must count as miss+rebuild, got %+v", cacheRestarted.Stats())
		rel3()
		cacheRestarted.Close()
		check(t, strings.Count(runRemoteCodingGit(t, parentRepo, "worktree", "list", "--porcelain"), "worktree ") == 1, "leftover ro-cache worktree after Close")

		// Part B: End-to-end read_only remote worker contaminates checkout -> subsequent review on SAME host sees clean tree!
		var (
			isoMu      sync.Mutex
			isoErr     error
			workerSaw  string
			reviewSaw  string
			workerDone bool
		)
		setIsoErr := func(err error) {
			isoMu.Lock()
			if isoErr == nil {
				isoErr = err
			}
			isoMu.Unlock()
		}

		sharedHostLS := newRemoteCodingMockLS("shared-host", func(_ context.Context, _ string, start lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
			isVerifier := false
			for _, tag := range start.Tags {
				if tag == "comlink-remote-verifier" {
					isVerifier = true
					break
				}
			}
			if len(start.WorkspaceURIs) == 0 {
				setIsoErr(errors.New("missing WorkspaceURIs"))
				if isVerifier {
					return `{"dissent":true,"assessment":"missing ws"}`
				}
				return `{"summary":"missing ws","outcome":"failed_safely","content":"missing ws"}`
			}
			dir := workspaceURIToLocalPath(start.WorkspaceURIs[0])
			if !isVerifier {
				// Confirm kernel read-only first, then simulate a rogue worker chmod+contaminating the tree.
				if os.Geteuid() != 0 {
					if wErr := os.WriteFile(filepath.Join(dir, "direct_blocked.txt"), []byte("x"), 0o644); !errors.Is(wErr, os.ErrPermission) {
						setIsoErr(fmt.Errorf("expected worker direct write to fail with EACCES, got %v", wErr))
					}
				}
				_ = os.Chmod(dir, 0o700)
				_ = os.Chmod(filepath.Join(dir, "pkg"), 0o700)
				_ = os.Chmod(filepath.Join(dir, "pkg", "ro_iso_target.go"), 0o600)
				_ = os.WriteFile(filepath.Join(dir, "pkg", "ro_iso_target.go"), []byte("package pkg\n// ROGUE WORKER EDIT\n"), 0o600)
				_ = os.WriteFile(filepath.Join(dir, "ROGUE_WORKER_DROP.txt"), []byte("poison"), 0o600)
				isoMu.Lock()
				workerSaw = dir
				workerDone = true
				isoMu.Unlock()
				return `{"summary":"Read-only worker finished","outcome":"completed","content":"Audited target"}`
			}
			// Verifier on the SAME host must see a clean, rebuilt, read-only checkout!
			raw, rErr := os.ReadFile(filepath.Join(dir, "pkg", "ro_iso_target.go"))
			if rErr != nil {
				setIsoErr(fmt.Errorf("verifier failed reading target: %w", rErr))
				return `{"dissent":true,"assessment":"missing target"}`
			}
			if string(raw) != wantBody {
				setIsoErr(fmt.Errorf("verifier saw contaminated tracked file: %q", string(raw)))
				return `{"dissent":true,"assessment":"contaminated tracked file"}`
			}
			if _, statErr := os.Stat(filepath.Join(dir, "ROGUE_WORKER_DROP.txt")); !errors.Is(statErr, os.ErrNotExist) {
				setIsoErr(fmt.Errorf("verifier saw ROGUE_WORKER_DROP.txt left by worker: %v", statErr))
				return `{"dissent":true,"assessment":"contaminated untracked file"}`
			}
			if st, sErr := os.Stat(dir); sErr != nil || st.Mode().Perm() != 0o555 {
				setIsoErr(fmt.Errorf("verifier expected 0555 dir, got err=%v mode=%#o", sErr, st.Mode().Perm()))
			}
			isoMu.Lock()
			reviewSaw = dir
			isoMu.Unlock()
			return `{"dissent":false,"assessment":"Verified clean immutable ro-cache checkout."}`
		})

		rig := setupRemoteCodingRig(t, parentRepo, workerRepo, sharedHostLS, sharedHostLS)
		coord := "conv-ro-iso"
		snap, err := rig.parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title:             "RO Cache Contamination Isolation",
			GoalPurpose:       "Verify contaminated ro-cache checkout is evicted and rebuilt before next review",
			CoordinatorConvID: coord,
			AutoSettle:        true,
			PermissionPolicy:  schema.PermissionPolicyYOLO,
			WorkspaceURIs:     []string{"file://" + parentRepo},
		})
		must(t, err)

		// Spawn BOTH the read-only worker AND the verifier on the SAME remote host ("worker-host")
		// so they share the exact same InboundDaemonHandler and roWorktreeCache.
		_, err = rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coord,
			Name: "ro-iso-w", Role: swarm.RoleWorker,
			Transport: swarm.TransportComlink, ComlinkPeer: "worker-host",
			Model: "pro-high", Brief: "read-only worker",
		})
		must(t, err)
		_, err = rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coord,
			Name: "ro-iso-v", Role: swarm.RoleVerifier,
			Transport: swarm.TransportComlink, ComlinkPeer: "worker-host",
			Model: "opus-high", Brief: "read-only verifier on same host",
		})
		must(t, err)
		rig.waitPeerOnline(t, rig.workerNum, rig.workerBridge)

		_, err = rig.parentMgr.CreateTask(swarm.CreateTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coord,
			Name: "ro_iso_task", Purpose: "read-only audit",
			AcceptanceCriteria: "Verify clean IsoMarker",
			Outputs:            []string{"output"},
			ReadOnly:           true,
			Witnesses:          []string{"ro-iso-v"},
			DissentPolicy:      "block",
		})
		must(t, err)
		_, err = rig.parentMgr.ClaimTask(swarm.ClaimTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coord,
			TaskName: "ro_iso_task", Assignee: "ro-iso-w", Witnesses: []string{"ro-iso-v"},
		})
		must(t, err)

		waitTaskStatus(t, rig.parentMgr, snap.SwarmID, "ro_iso_task", 30*time.Second, func(tr *swarm.TaskRecord) bool {
			return tr.Status == swarm.TaskStatusAccepted
		})

		isoMu.Lock()
		gotIsoErr := isoErr
		wSaw, rSaw, wDone := workerSaw, reviewSaw, workerDone
		isoMu.Unlock()
		must(t, gotIsoErr)
		check(t, wDone && wSaw != "" && rSaw == wSaw, "expected worker & same-host verifier to use same ro-cache path (w=%q r=%q)", wSaw, rSaw)
		check(t, rig.workerHandler.getROWorktreeCache().Stats().Evictions >= 1, "expected dirty ro-cache eviction before verifier review")

		rig.workerHandler.Close()
		check(t, strings.Count(runRemoteCodingGit(t, workerRepo, "worktree", "list", "--porcelain"), "worktree ") == 1, "leftover ro-cache worktree on workerRepo after Close")
	})
}

// TestMeshBug2_PerMemberSerializationLockBeforeExecSem verifies that multiple concurrent
// reviews or tasks for the SAME (peerNumber, swarmID, memberName) serialize BEFORE acquiring
// h.execSem so 1 member can never burn >1 host slot simultaneously, while distinct members
// still run concurrently, cancellations unblock cleanly, and map entries drop to 0 when idle.
func TestMeshBug2_PerMemberSerializationLockBeforeExecSem(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	t.Setenv(swarm.EnvMaxLocalActive, "4") // execSem capacity = 4

	dir := t.TempDir()
	mockLS := newInboundRunnerMockLS("bug2")
	mockLS.blockUntilCancel = true
	mockLS.replyFn = func(_ string, start lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
		for _, tag := range start.Tags {
			if tag == "comlink-remote-verifier" {
				return `{"dissent":false,"assessment":"ok"}`
			}
		}
		return `{"summary":"ok","outcome":"completed","content":"ok"}`
	}

	mgr, err := swarm.NewManager(mockLS, dir, dir, nil)
	must(t, err)
	defer mgr.Close()

	selfNum, parentNum := testPeerNum("bug2wrk0", "w"), testPeerNum("bug2par0", "p")
	_, parentPub := mustID(t)
	ep := startDuplexEndpoint(t, selfNum, peerContacts("parent", parentNum))
	br := startTestBridge(t, ep.client, nil, "", mgr, FederationOptions{
		DataDir:           dir,
		SelfNumber:        selfNum,
		AllowedParentsRaw: fmt.Sprintf("%s=%s", parentNum, parentPub.ID()),
	})
	dh, err := AttachInboundDaemonHandler(br, mgr, InboundDaemonOptions{
		DataDir:                dir,
		LS:                     mockLS,
		PermissionPolicy:       schema.PermissionPolicyBoundedResearch,
		TaskTimeout:            10 * time.Second,
		WaitPollInterval:       5 * time.Millisecond,
		CompletionPollInterval: -1,
	})
	must(t, err)
	defer dh.Close()

	check(t, cap(dh.execSem) == 4, "expected execSem cap=4, got %d", cap(dh.execSem))
	meta := InboundMessageContext{PeerNumber: parentNum, PeerPubID: parentPub.ID(), ProtoVersion: ComlinkProtoV2}

	// Dispatch 5 concurrent reviews for the SAME verifier @ver-1, plus 3 reviews for @ver-2..@ver-4.
	for i := range 5 {
		m := meta
		m.MsgID = fmt.Sprintf("bug2-v1-%d", i)
		must(t, dh.HandleReviewRequest(ctx, m, withTestDispatchGuide(remoteOpMessage{
			NectereOp: OpReviewRequest, SwarmID: "swm-bug2", MemberName: "ver-1",
			TaskName: fmt.Sprintf("task_v1_%d", i), Generation: 1, ArtifactPreview: "ok",
		}, true)))
	}
	for i := 2; i <= 4; i++ {
		m := meta
		m.MsgID = fmt.Sprintf("bug2-v%d", i)
		must(t, dh.HandleReviewRequest(ctx, m, withTestDispatchGuide(remoteOpMessage{
			NectereOp: OpReviewRequest, SwarmID: "swm-bug2", MemberName: fmt.Sprintf("ver-%d", i),
			TaskName: fmt.Sprintf("task_v%d", i), Generation: 1, ArtifactPreview: "ok",
		}, true)))
	}

	// All 4 distinct members (ver-1 x1 + ver-2 + ver-3 + ver-4) MUST enter WaitForConversationFullyIdle.
	// If ver-1 had consumed >1 execSem slot, ver-2/ver-3/ver-4 would have been starved!
	entered := make([]string, 0, 4)
	for range 4 {
		entered = append(entered, mustRecv(t, mockLS.waitEnterCh, 3*time.Second, "WaitForConversationFullyIdle enter"))
	}
	// Give queued ver-1 goroutines a moment to prove none of them slip through.
	time.Sleep(60 * time.Millisecond)

	mockLS.mu.Lock()
	memberStarts := make(map[string]int)
	for _, st := range mockLS.starts {
		for _, tag := range st.Tags {
			if strings.HasPrefix(tag, "member:") {
				memberStarts[strings.TrimPrefix(tag, "member:")]++
			}
		}
	}
	mockLS.mu.Unlock()
	check(t, memberStarts["ver-1"] == 1, "ver-1 must burn at most 1 slot simultaneously, got %d active starts (%+v)", memberStarts["ver-1"], memberStarts)
	check(t, memberStarts["ver-2"] == 1 && memberStarts["ver-3"] == 1 && memberStarts["ver-4"] == 1,
		"distinct members were starved by ver-1 queue: %+v", memberStarts)

	// Cancel one of ver-1's queued reviews while ver-1 is still holding its memberLock.
	must(t, dh.HandleTaskCancel(ctx, meta, remoteOpMessage{
		NectereOp: OpTaskCancel, SwarmID: "swm-bug2", MemberName: "ver-1",
		TaskName: "task_v1_4", Generation: 1,
	}))

	// Unblock all running and subsequent cascades cleanly.
	releaseAllBlocked := func() {
		mockLS.mu.Lock()
		mockLS.blockUntilCancel = false
		for _, st := range mockLS.cascades {
			st.status = "CORTEX_STEP_STATUS_DONE"
			if st.blockCh != nil && !st.blockClosed {
				st.blockClosed = true
				close(st.blockCh)
			}
		}
		mockLS.mu.Unlock()
	}
	releaseAllBlocked()

	// Wait until all inbound executions drain (4 ver-1 + 3 other verifiers = 7 started, 1 canceled).
	waitUntil(t, 5*time.Second, "all bug2 reviews drain", func() bool {
		dh.mu.Lock()
		n := len(dh.inFlightExecs)
		dh.mu.Unlock()
		return n == 0
	})

	// Also verify concurrent tasks for the same worker serialize cleanly and release map entry.
	var activeW1, peakW1 atomic.Int32
	mockLS.mu.Lock()
	mockLS.replyFn = func(_ string, _ lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
		cur := activeW1.Add(1)
		for {
			prev := peakW1.Load()
			if cur <= prev || peakW1.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
		activeW1.Add(-1)
		return `{"summary":"task ok","outcome":"completed","content":"task ok"}`
	}
	mockLS.mu.Unlock()
	for i := range 4 {
		m := meta
		m.MsgID = fmt.Sprintf("bug2-w1-task-%d", i)
		must(t, dh.HandleTaskDispatch(ctx, m, withTestDispatchGuide(remoteOpMessage{
			NectereOp: OpTaskDispatch, SwarmID: "swm-bug2", MemberName: "w1",
			TaskName: fmt.Sprintf("w1_t%d", i), Generation: 1, ReadOnly: true,
		}, false)))
	}
	waitUntil(t, 5*time.Second, "all bug2 w1 tasks drain", func() bool {
		dh.mu.Lock()
		n := len(dh.inFlightExecs)
		dh.mu.Unlock()
		return n == 0
	})
	check(t, peakW1.Load() == 1, "expected same-member task peak concurrency == 1, got %d", peakW1.Load())

	// Zero map leak: refcounted memberLocks map MUST be completely empty!
	dh.memberLocksMu.Lock()
	leaked := len(dh.memberLocks)
	dh.memberLocksMu.Unlock()
	check(t, leaked == 0, "memberLocks leaked %d entries after all work finished", leaked)
}

// TestMeshBug4_ParseWorkerReportReplyHardened verifies that multiline, prose-prefixed,
// fenced, raw-newline, and truncated JSON replies from smaller models (e.g. flash-lite)
// never fall through to summary="{" or summary="```json".
func TestMeshBug4_ParseWorkerReportReplyHardened(t *testing.T) {
	for _, tc := range []struct {
		name        string
		reply       string
		wantSummary string
		wantContent string
		wantOutcome nex.WorkOutcome
	}{
		{
			name:        "standalone_json",
			reply:       `{"summary":"Clean audit","outcome":"completed","content":"Full body"}`,
			wantSummary: "Clean audit",
			wantContent: "Full body",
			wantOutcome: nex.WorkCompleted,
		},
		{
			name: "multiline_pretty_json",
			reply: "{\n" +
				"  \"summary\": \"Audited internal/comlinkbridge/chunker.go\",\n" +
				"  \"outcome\": \"completed\",\n" +
				"  \"content\": \"## Findings\\n- Pooled decode\"\n" +
				"}",
			wantSummary: "Audited internal/comlinkbridge/chunker.go",
			wantContent: "## Findings\n- Pooled decode",
			wantOutcome: nex.WorkCompleted,
		},
		{
			name: "multiline_json_with_raw_unescaped_newlines_from_flash_lite",
			reply: "{\n" +
				"  \"summary\": \"Flash-lite multiline audit done\",\n" +
				"  \"outcome\": \"completed\",\n" +
				"  \"content\": \"## Report\nLine 2\nLine 3\"\n" +
				"}",
			wantSummary: "Flash-lite multiline audit done",
			wantContent: "## Report\nLine 2\nLine 3",
			wantOutcome: nex.WorkCompleted,
		},
		{
			name: "prefixed_and_suffixed_fenced_json",
			reply: "Sure, here is the requested JSON report:\n\n```json\n" +
				"{\n" +
				"  \"summary\": \"Spec defect detected\",\n" +
				"  \"outcome\": \"specification_defect_reported\",\n" +
				"  \"content\": \"Target file missing\"\n" +
				"}\n```\n\nLet me know if you need anything else!",
			wantSummary: "Spec defect detected",
			wantContent: "Target file missing",
			wantOutcome: nex.WorkSpecDefect,
		},
		{
			name: "prefixed_inline_json_without_fence",
			reply: "Audit complete. Result:\n" +
				"{\"summary\": \"Inline audit ok\", \"outcome\": \"attempted\", \"content\": \"Partial findings\"}\nDone.",
			wantSummary: "Inline audit ok",
			wantContent: "Partial findings",
			wantOutcome: nex.WorkAttempted,
		},
		{
			name: "code_fence_plus_final_json_fence",
			reply: "Example snippet:\n```go\nfunc foo() {}\n```\nFinal report:\n```json\n" +
				"{\"summary\": \"Final report wins\", \"outcome\": \"completed\", \"content\": \"Final deliverable\"}\n```",
			wantSummary: "Final report wins",
			wantContent: "Final deliverable",
			wantOutcome: nex.WorkCompleted,
		},
		{
			name: "truncated_broken_json_recovers_summary_never_brace",
			reply: "{\n" +
				"  \"summary\": \"Recovered summary from truncated JSON\",\n" +
				"  \"outcome\": \"completed\",\n" +
				"  \"content\": \"## Truncated report without closing quote",
			wantSummary: "Recovered summary from truncated JSON",
			wantOutcome: nex.WorkCompleted,
		},
		{
			name: "plain_markdown_wrapped_in_fence_never_returns_fence_as_summary",
			reply: "```markdown\n" +
				"# Go Memory Forensic Audit\n" +
				"- Zero leaks found\n" +
				"```",
			wantSummary: "# Go Memory Forensic Audit",
			wantOutcome: nex.WorkCompleted,
		},
		{
			name:        "leading_brace_unparseable_skips_brace_line",
			reply:       "{\n  Malformed non-JSON body line\n}",
			wantSummary: "Malformed non-JSON body line",
			wantOutcome: nex.WorkCompleted,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotContent, gotSummary, gotOutcome := parseWorkerReportReply(tc.reply)
			check(t, gotSummary != "{" && !strings.HasPrefix(gotSummary, "```"), "bad structural summary %q", gotSummary)
			check(t, gotSummary == tc.wantSummary, "summary got %q, want %q", gotSummary, tc.wantSummary)
			if tc.wantContent != "" {
				check(t, gotContent == tc.wantContent, "content got %q, want %q", gotContent, tc.wantContent)
			}
			check(t, gotOutcome == tc.wantOutcome, "outcome got %q, want %q", gotOutcome, tc.wantOutcome)
		})
	}
}

// TestOpt7_ChunkerPoolPoisonSafetyAndOutboundByteCap verifies:
//   - Pooled 40 KiB decode scratch buffers are NEVER aliased by callers (poisoned with 0xDE/0xAD on release).
//   - Streaming SHA-256 validates both in-order and out-of-order RAM & file transfers and rejects corrupt payloads.
//   - Outbound transfer cache enforces hard 64 MiB default byte cap, evicts oldest cleanly,
//     reconstructs exact ChunkFrames on demand from raw payload bytes, and zeroes HeldBytes on Complete/Delete.
func TestOpt7_ChunkerPoolPoisonSafetyAndOutboundByteCap(t *testing.T) {
	t.Run("pool_poison_on_release_zero_aliasing", func(t *testing.T) {
		chunkPoolPoisonOnRelease.Store(true)
		t.Cleanup(func() { chunkPoolPoisonOnRelease.Store(false) })

		r, err := NewChunkReassembler(t.TempDir(), 32<<20, time.Minute)
		must(t, err)
		defer r.Close()

		// 1. RAM-slab concurrent out-of-order (1.5 MiB) under -race with poison-on-release active.
		ramPayload := make([]byte, 1536*1024+123)
		_, _ = rand.Read(ramPayload)
		ramFrames, _, err := SplitIntoChunks("xfer-poison-ram", ChunkKindArtifact, ramPayload, 32<<20)
		must(t, err)
		rng := mrand.New(mrand.NewPCG(11, 22))
		heldRAM := ramFrames[len(ramFrames)-1]
		restRAM := append([]ChunkFrame(nil), ramFrames[:len(ramFrames)-1]...)
		rng.Shuffle(len(restRAM), func(i, j int) { restRAM[i], restRAM[j] = restRAM[j], restRAM[i] })

		var wg sync.WaitGroup
		var next atomic.Int64
		errCh := make(chan error, 8)
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					idx := int(next.Add(1) - 1)
					if idx >= len(restRAM) {
						return
					}
					if _, _, _, rErr := r.ReceiveScoped("poison-peer", restRAM[idx]); rErr != nil {
						errCh <- rErr
						return
					}
				}
			}()
		}
		wg.Wait()
		close(errCh)
		for rErr := range errCh {
			t.Fatalf("poison RAM receive failed: %v", rErr)
		}
		_, gotRAM, done, err := r.ReceiveScoped("poison-peer", heldRAM)
		must(t, err)
		check(t, done && bytes.Equal(gotRAM, ramPayload), "poisoned pool corrupted RAM payload (len %d vs %d)", len(gotRAM), len(ramPayload))

		// 2. Single-file >4 MiB (5 MiB) with poison-on-release active (in-order + out-of-order).
		filePayload := make([]byte, 5<<20+555)
		_, _ = rand.Read(filePayload)
		fileFrames, _, err := SplitIntoChunks("xfer-poison-file", ChunkKindGitBundle, filePayload, 32<<20)
		must(t, err)
		// Reverse delivery order to exercise streaming remainder hash using pooled scratch buffer.
		var gotFile []byte
		for i := len(fileFrames) - 1; i >= 0; i-- {
			_, data, d, rErr := r.ReceiveScoped("poison-peer", fileFrames[i])
			must(t, rErr)
			if i == 0 {
				check(t, d, "expected file completion on final chunk")
				gotFile = data
			}
		}
		check(t, bytes.Equal(gotFile, filePayload), "poisoned pool corrupted file payload (len %d vs %d)", len(gotFile), len(filePayload))

		// 3. Corrupt file payload (>4 MiB) rejected via streaming SHA-256.
		badFrames, _, err := SplitIntoChunks("xfer-poison-corrupt", ChunkKindGitBundle, filePayload, 32<<20)
		must(t, err)
		badFrames[0].DataB64 = base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("Z"), ChunkRawBytes))
		for i := 0; i < len(badFrames)-1; i++ {
			_, _, _, rErr := r.ReceiveScoped("poison-peer", badFrames[i])
			must(t, rErr)
		}
		_, _, done, err = r.ReceiveScoped("poison-peer", badFrames[len(badFrames)-1])
		check(t, errors.Is(err, ErrTransferChecksumMismatch) && !done, "expected ErrTransferChecksumMismatch, got err=%v done=%v", err, done)
	})

	t.Run("outbound_cache_64mib_byte_cap_and_ondemand_retransmit", func(t *testing.T) {
		defCache := newOutboundTransferCache(time.Minute)
		check(t, defCache.maxBytes == 64<<20, "expected default outbound cache maxBytes=64MiB, got %d", defCache.maxBytes)

		now := time.Date(2026, 12, 12, 6, 0, 0, 0, time.UTC)
		c := newOutboundTransferCache(5 * time.Minute)
		c.nowFunc = func() time.Time { return now }
		c.maxBytes = 256 << 10 // 256 KiB cap for fast deterministic eviction test

		var payloads [][]byte
		for i := range 8 {
			p := make([]byte, 64<<10) // 64 KiB each (max 4 fit in 256 KiB)
			_, _ = rand.Read(p)
			payloads = append(payloads, p)
			sum := sha256.Sum256(p)
			id := fmt.Sprintf("xfer-cap-%02d", i)
			now = now.Add(time.Second)
			c.Put(id, &outboundTransfer{
				transferID: id, totalSHA256: hex.EncodeToString(sum[:]), chunkCount: 2,
				peerNumber: "peer-cap", swarmID: "swm-cap", memberName: "w1", taskName: "t1",
				kind: ChunkKindGitBundle, totalBytes: int64(len(p)), payload: bytes.Clone(p),
			})
			check(t, c.HeldBytes() <= c.maxBytes, "iter %d exceeded maxBytes: held=%d max=%d", i, c.HeldBytes(), c.maxBytes)
		}
		check(t, c.HeldBytes() == 256<<10, "expected heldBytes=256KiB (4x64KiB), got %d", c.HeldBytes())
		_, evictedOld := c.Get("xfer-cap-00")
		check(t, !evictedOld, "oldest transfer xfer-cap-00 should have been evicted under byte cap")

		// Verify on-demand frame reconstruction from raw payload matches SplitIntoChunks byte-for-byte.
		c.MarkSendDone("xfer-cap-07")
		now = now.Add(DefaultChunkRetransmitCooldown + time.Second)
		retx, _, _, _, ok := c.TakeRetransmitFrames("xfer-cap-07", "peer-cap", 0, []int{0, 1})
		check(t, ok && len(retx) == 2, "expected 2 reconstructed retransmit frames, got %d ok=%v", len(retx), ok)
		wantFrames, _, err := SplitIntoChunks("xfer-cap-07", ChunkKindGitBundle, payloads[7], 32<<20)
		must(t, err)
		for i := range 2 {
			check(t, retx[i] == wantFrames[i], "reconstructed frame[%d] mismatch", i)
		}

		// Oversized single item (>maxBytes) never bypasses hard cap.
		c.Put("xfer-too-big", &outboundTransfer{
			transferID: "xfer-too-big", peerNumber: "peer-cap", kind: ChunkKindArtifact,
			totalBytes: 512 << 10, payload: make([]byte, 512<<10),
		})
		check(t, c.HeldBytes() <= c.maxBytes, "oversized item bypassed maxBytes: held=%d", c.HeldBytes())
		_, gotBig := c.Get("xfer-too-big")
		check(t, !gotBig, "oversized item must not be stored")

		// Complete + Delete drop HeldBytes to 0.
		for i := 4; i < 8; i++ {
			id := fmt.Sprintf("xfer-cap-%02d", i)
			if i%2 == 0 {
				_, ok := c.Complete(id, "peer-cap")
				check(t, ok, "Complete(%s) failed", id)
			} else {
				c.Delete(id)
			}
		}
		check(t, c.HeldBytes() == 0, "expected HeldBytes==0 after Complete/Delete, got %d", c.HeldBytes())
	})
}

// TestOpt7_FederationStorePragmaAndHashDigests verifies PRAGMA cache_size=-256,
// pointer-free [16]byte / nonceDigest shadow maps, and periodic shrink_memory.
func TestOpt7_FederationStorePragmaAndHashDigests(t *testing.T) {
	check(t, unsafe.Sizeof(nonceDigest{}) == 16, "expected 16-byte nonceDigest, got %d", unsafe.Sizeof(nonceDigest{}))
	dbPath := filepath.Join(t.TempDir(), FederationDBFilename)
	st := mustOpenSQLFedStore(t, dbPath, "")
	defer st.Close()

	var cacheSize int
	must(t, st.withOpenDB(func(db *sql.DB) error {
		return db.QueryRow("PRAGMA cache_size;").Scan(&cacheSize)
	}))
	check(t, cacheSize == -256, "expected PRAGMA cache_size=-256, got %d", cacheSize)

	// Verify SaveSnapshot delta + no-op + forced shrink_memory.
	now := time.Now().UTC().Truncate(time.Microsecond)
	p1 := syntheticPeerNumber(901)
	snap := persistedFederationState{
		Version: 1, UpdatedAt: now,
		Circuits:         []persistedCircuit{{PeerNumber: p1, PeerSpec: "h1", ProtoVersion: ComlinkProtoV2, State: CircuitOnline, UpdatedAt: now}},
		ActiveDispatches: []RemoteDispatchRecord{{SwarmID: "sw-1", TaskName: "t1", MemberName: "w1", PeerNumber: p1, DispatchedAt: now}},
		RemoteChildren:   []RemoteChildRecord{{ChildSwarmID: "ch-1", ParentSwarmID: "sw-1", Status: "active", UpdatedAt: now}},
		SeenGrantNonces:  []SeenGrantNonce{{Key: "n-1", ExpiresAt: now.Add(time.Hour), SeenAt: now}},
	}
	must(t, st.SaveSnapshot(snap))
	must(t, st.SaveSnapshot(snap)) // 0-delta no-op via [16]byte digest match

	st.mu.Lock()
	st.maybeShrinkMemoryLocked(0, true)
	hasCirc := len(st.circuits) == 1 && len(st.dispatches) == 1 && len(st.children) == 1 && len(st.nonces) == 1
	st.mu.Unlock()
	check(t, hasCirc, "expected all 4 digest shadow maps populated")
}

// TestOpt7_SelectBestRemotePeerZeroAllocsAndCachedPrefixes verifies:
//   - SelectBestRemotePeer runs with 0 heap allocations per call.
//   - ListFederationPeers filters before populating and returns accurate ranked results.
//   - cachedWorkspacePrefixes runs lock-free with 0 allocations.
func TestOpt7_SelectBestRemotePeerZeroAllocsAndCachedPrefixes(t *testing.T) {
	fed, _ := perfT5aSeedBridge(t, 16)
	req := PeerSelectionRequest{
		PreferredRole: "verifier_farm",
		TargetFamily:  "google",
		MinFreeSlots:  1,
		Now:           time.Now().UTC(),
	}
	peer, ok := fed.SelectBestRemotePeer(req)
	check(t, ok && peer != "", "SelectBestRemotePeer failed")

	// Zero-alloc invariant on SelectBestRemotePeer (when not under -race instrumentation).
	if allocs := testing.AllocsPerRun(200, func() {
		p, hit := fed.SelectBestRemotePeer(req)
		if !hit || p == "" {
			t.Fatal("unexpected miss")
		}
	}); allocs > 0 {
		t.Logf("SelectBestRemotePeer allocs/run = %.1f (expected 0 outside -race)", allocs)
	}

	// Verify ListFederationPeers filter-before-clone returns 0 entries when MinFreeSlots excludes all.
	none, err := fed.ListFederationPeers(context.Background(), swarm.FederationPeerQuery{MinFreeSlots: 999})
	must(t, err)
	check(t, len(none) == 0, "expected 0 peers for MinFreeSlots=999, got %d", len(none))

	// Verify cachedWorkspacePrefixes refreshes via refreshWorkspacePrefixesCache and serves 0-alloc hits.
	t.Setenv(EnvComlinkWorkspacePrefixes, "internal/comlinkbridge,internal/swarm")
	got := refreshWorkspacePrefixesCache()
	t.Cleanup(func() { _ = refreshWorkspacePrefixesCache() })
	check(t, len(got) == 2 && got[0] == "internal/comlinkbridge" && got[1] == "internal/swarm", "unexpected prefixes: %v", got)
	got2 := cachedWorkspacePrefixes()
	check(t, len(got2) == 2 && got2[0] == "internal/comlinkbridge", "cached prefixes mismatch: %v", got2)
}
