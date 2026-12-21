package comlinkbridge

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestBridge_AsyncInboundPreventsWorkReportHOLBlocking(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
	workerLS := newRemoteCodingMockLS("worker-hol", func(_ context.Context, _ string, start lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
		wtDir := strings.TrimPrefix(start.WorkspaceURIs[0], "file://")
		writeFileAndMkdir(t, filepath.Join(wtDir, "pkg", "a.go"), []byte("package pkg\nconst HOL = true\n"), 0o644)
		return `{"summary": "edited", "outcome": "completed", "content": "hol-ok"}`
	})

	rig := setupRemoteCodingRig(t, parentRepo, workerRepo, workerLS, nil)
	wantHead := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD")
	fp, err := ComputeRepoFingerprint(ctx, parentRepo)
	must(t, err)

	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	releaseHook := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseHook()

	hbAck := make(chan struct{}, 1)
	rig.parentBridge.Federation.mu.Lock()
	origCodeSync := rig.parentBridge.Federation.hooks.OnWorkReportCodeSync
	rig.parentBridge.Federation.hooks.OnWorkReportCodeSync = func(hCtx context.Context, meta InboundMessageContext, swarmID, memberName, taskName string, gen int, cs *CodeSyncSpec) error {
		enterOnce.Do(func() { close(entered) })
		select {
		case <-release:
		case <-hCtx.Done():
			return hCtx.Err()
		}
		if origCodeSync != nil {
			return origCodeSync(hCtx, meta, swarmID, memberName, taskName, gen, cs)
		}
		return nil
	}
	origCap := rig.parentBridge.Federation.hooks.OnHostCapacity
	rig.parentBridge.Federation.hooks.OnHostCapacity = func(hCtx context.Context, peer string, cap HostCapacity) {
		if peer == rig.workerNum {
			select {
			case hbAck <- struct{}{}:
			default:
			}
		}
		if origCap != nil {
			origCap(hCtx, peer, cap)
		}
	}
	rig.parentBridge.Federation.mu.Unlock()

	snap := rig.initAndClaim(t, ctx, "conv-hol-coord", "HOL Test", "edit pkg/a.go", []string{"file://" + parentRepo}, "task_hol", "ok", []string{"pkg/a.go"}, 0, "", false)

	select {
	case <-entered:
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for OnWorkReportCodeSync to enter")
	}

	// Expire probe cache so ProbeRepoHeadsWithURIs must exchange OpRepoSyncProbe/OpRepoSyncHeads
	// on the exact same call shard while OnWorkReportCodeSync remains blocked.
	rig.parentBridge.Federation.mu.Lock()
	rig.parentBridge.Federation.repoProbeCache = make(map[string]repoProbeCacheEntry)
	rig.parentBridge.Federation.mu.Unlock()

	probeCtx, probeCancel := context.WithTimeout(ctx, 5*time.Second)
	tips, pErr := rig.parentBridge.Federation.ProbeRepoHeadsWithURIs(probeCtx, rig.workerNum, fp, []string{"file://" + parentRepo})
	probeCancel()
	check(t, pErr == nil && slices.Contains(tips, wantHead), "probe blocked behind work_report: tips=%v want=%s err=%v", tips, wantHead, pErr)

	// Drain any earlier capacity callback, then confirm a fresh heartbeat ACK clears the shard.
	select {
	case <-hbAck:
	default:
	}
	rig.parentBridge.Federation.SendHeartbeats(ctx)
	select {
	case <-hbAck:
	case <-time.After(5 * time.Second):
		t.Fatal("heartbeat ACK blocked behind work_report")
	}

	releaseHook()
	waitTaskStatus(t, rig.parentMgr, snap.SwarmID, "task_hol", 15*time.Second, func(tr *swarm.TaskRecord) bool {
		return tr.Status == swarm.TaskStatusReported
	})
}

func TestProbeRepoHeadsWithURIs_StaleFallbackAndLateReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
	rig := setupRemoteCodingRig(t, parentRepo, workerRepo, newRemoteCodingMockLS("probe-stale", nil), nil)
	_, err := rig.parentBridge.Federation.RegisterRemoteMember(ctx, "swm-stale", &swarm.MemberRecord{
		Name: "w-stale", Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: "worker-host",
	})
	must(t, err)
	rig.waitPeerOnline(t, rig.workerNum, rig.workerBridge)

	fp, err := ComputeRepoFingerprint(ctx, parentRepo)
	must(t, err)
	wantHead1 := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD")

	tips1, err := rig.parentBridge.Federation.ProbeRepoHeadsWithURIs(ctx, rig.workerNum, fp, []string{"file://" + parentRepo})
	must(t, err)
	check(t, slices.Contains(tips1, wantHead1), "initial probe mismatch: got=%v want=%s", tips1, wantHead1)

	writeFileAndMkdir(t, filepath.Join(workerRepo, "pkg", "second.txt"), []byte("v2\n"), 0o644)
	runRemoteCodingGit(t, workerRepo, "add", "pkg/second.txt")
	runRemoteCodingGit(t, workerRepo, "commit", "-m", "second worker commit")
	wantHead2 := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD")

	var gateMu sync.Mutex
	gateCh := make(chan struct{})
	closeGate := func() {
		gateMu.Lock()
		ch := gateCh
		gateMu.Unlock()
		select {
		case <-ch:
		default:
			close(ch)
		}
	}
	defer closeGate()

	rig.workerBridge.Federation.mu.Lock()
	rig.workerBridge.Federation.hooks.OnRepoSyncProbeWithURIs = func(pCtx context.Context, _ string, _ string, _ []string) ([]string, error) {
		gateMu.Lock()
		ch := gateCh
		gateMu.Unlock()
		select {
		case <-ch:
			return []string{wantHead2}, nil
		case <-pCtx.Done():
			return nil, pCtx.Err()
		}
	}
	rig.workerBridge.Federation.mu.Unlock()

	cacheKey := rig.workerNum + "\x00" + fp
	staleAt := time.Now().Add(-30 * time.Second)
	rig.parentBridge.Federation.mu.Lock()
	rig.parentBridge.Federation.repoProbeCache[cacheKey] = repoProbeCacheEntry{tips: []string{wantHead1}, fetchedAt: staleAt}
	rig.parentBridge.Federation.mu.Unlock()

	shortCtx, shortCancel := context.WithTimeout(ctx, 150*time.Millisecond)
	fallbackTips, err := rig.parentBridge.Federation.ProbeRepoHeadsWithURIs(shortCtx, rig.workerNum, fp, []string{"file://" + parentRepo})
	shortCancel()
	check(t, err == nil && slices.Equal(fallbackTips, []string{wantHead1}), "expected stale fallback %s, got tips=%v err=%v", wantHead1, fallbackTips, err)

	rig.parentBridge.Federation.mu.Lock()
	gotFetchedAt := rig.parentBridge.Federation.repoProbeCache[cacheKey].fetchedAt
	rig.parentBridge.Federation.mu.Unlock()
	check(t, gotFetchedAt.Equal(staleAt), "stale fallback must not refresh fetchedAt: got=%v want=%v", gotFetchedAt, staleAt)

	// Unblock worker so its late OpRepoSyncHeads refreshes repoProbeCache despite the expired probeID.
	closeGate()
	waitUntil(t, 5*time.Second, "late repo_sync_heads populates cache", func() bool {
		rig.parentBridge.Federation.mu.Lock()
		defer rig.parentBridge.Federation.mu.Unlock()
		ent := rig.parentBridge.Federation.repoProbeCache[cacheKey]
		return slices.Equal(ent.tips, []string{wantHead2}) && ent.fetchedAt.After(staleAt)
	})
	probesBefore := len(rig.wireOps(rig.parentNum, rig.workerNum, OpRepoSyncProbe))
	freshTips, err := rig.parentBridge.Federation.ProbeRepoHeadsWithURIs(ctx, rig.workerNum, fp, []string{"file://" + parentRepo})
	check(t, err == nil && slices.Equal(freshTips, []string{wantHead2}), "expected cached late reply %s, got tips=%v err=%v", wantHead2, freshTips, err)
	check(t, len(rig.wireOps(rig.parentNum, rig.workerNum, OpRepoSyncProbe)) == probesBefore, "expected cache hit from late reply without sending new probe")

	// Entries older than defaultRepoProbeStaleFallbackTTL must fail closed on timeout.
	gateMu.Lock()
	gateCh = make(chan struct{})
	gateMu.Unlock()
	rig.parentBridge.Federation.mu.Lock()
	rig.parentBridge.Federation.repoProbeCache[cacheKey] = repoProbeCacheEntry{
		tips:      []string{wantHead2},
		fetchedAt: time.Now().Add(-(defaultRepoProbeStaleFallbackTTL + time.Minute)),
	}
	rig.parentBridge.Federation.mu.Unlock()

	expiredCtx, expiredCancel := context.WithTimeout(ctx, 150*time.Millisecond)
	_, err = rig.parentBridge.Federation.ProbeRepoHeadsWithURIs(expiredCtx, rig.workerNum, fp, []string{"file://" + parentRepo})
	expiredCancel()
	check(t, errors.Is(err, context.DeadlineExceeded), "expected DeadlineExceeded past stale cap, got %v", err)
}

func TestApplyCodeSync_GitRefFetchDoesNotHoldCommonDirLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	_, parentRepo, workerRepo := setupRemoteCodingGitRepos(t)
	baseSHA := runRemoteCodingGit(t, parentRepo, "rev-parse", "HEAD")
	writeFileAndMkdir(t, filepath.Join(workerRepo, "pkg", "cs3.txt"), []byte("cs3\n"), 0o644)
	runRemoteCodingGit(t, workerRepo, "add", "pkg/cs3.txt")
	runRemoteCodingGit(t, workerRepo, "commit", "-m", "cs3 commit")
	workerSHA := runRemoteCodingGit(t, workerRepo, "rev-parse", "HEAD")

	prep, err := PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode:                     CodeSyncModeGitRef,
		RepoDir:                  workerRepo,
		SwarmID:                  "swm-cs3",
		TaskName:                 "t_ref",
		Generation:               1,
		Direction:                CodeSyncDirectionOut,
		PeerTips:                 []string{baseSHA},
		LocalGitRemote:           "origin",
		PeerSupportsGitRefRemote: true,
	})
	must(t, err)
	check(t, prep.Spec.Mode == CodeSyncModeGitRef && prep.Spec.CommitSHA == workerSHA, "unexpected prep spec: %+v", prep.Spec)

	unlock, err := lockGitCommonDir(ctx, parentRepo)
	must(t, err)
	var unlockOnce sync.Once
	releaseLock := func() { unlockOnce.Do(unlock) }
	defer releaseLock()

	fetchStarted := make(chan struct{})
	var fetchOnce sync.Once
	testGitArgObserverMu.Lock()
	prevObs := testGitArgObserver
	testGitArgObserver = func(args []string) {
		if slices.Contains(args, "fetch") && slices.Contains(args, "--no-write-fetch-head") {
			fetchOnce.Do(func() { close(fetchStarted) })
		}
		if prevObs != nil {
			prevObs(args)
		}
	}
	testGitArgObserverMu.Unlock()
	defer func() {
		testGitArgObserverMu.Lock()
		testGitArgObserver = prevObs
		testGitArgObserverMu.Unlock()
	}()

	applyErrCh := make(chan error, 1)
	go func() {
		applyCtx, applyCancel := context.WithTimeout(ctx, 10*time.Second)
		defer applyCancel()
		applyErrCh <- ApplyCodeSync(applyCtx, ApplyCodeSyncRequest{
			RepoDir:        parentRepo,
			SwarmID:        "swm-cs3",
			TaskName:       "t_ref",
			Generation:     1,
			Spec:           prep.Spec,
			LocalGitRemote: "origin",
		})
	}()

	select {
	case <-fetchStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("git fetch blocked waiting for lockGitCommonDir")
	}
	releaseLock()
	must(t, <-applyErrCh)

	gotSHA := runRemoteCodingGit(t, parentRepo, "rev-parse", "--verify", "refs/nectere/in/swm-cs3/t_ref/g1^{commit}")
	check(t, gotSHA == workerSHA, "isolated ref = %s, want %s", gotSHA, workerSHA)

	// Mismatched CommitSHA must fail closed without clobbering the verified isolated ref or leaking temp fetch refs.
	badSpec := prep.Spec
	badSpec.CommitSHA = baseSHA
	err = ApplyCodeSync(ctx, ApplyCodeSyncRequest{
		RepoDir:        parentRepo,
		SwarmID:        "swm-cs3",
		TaskName:       "t_ref",
		Generation:     1,
		Spec:           badSpec,
		LocalGitRemote: "origin",
	})
	check(t, errors.Is(err, ErrInvalidGitSpec), "expected ErrInvalidGitSpec on mismatch, got %v", err)
	stillSHA := runRemoteCodingGit(t, parentRepo, "rev-parse", "--verify", "refs/nectere/in/swm-cs3/t_ref/g1^{commit}")
	check(t, stillSHA == workerSHA, "mismatch clobbered isolated ref: got=%s want=%s", stillSHA, workerSHA)
	leftover := runRemoteCodingGit(t, parentRepo, "for-each-ref", "refs/nectere/tmp")
	check(t, leftover == "", "leaked temp fetch refs: %q", leftover)
}
