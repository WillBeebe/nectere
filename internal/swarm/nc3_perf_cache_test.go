package swarm

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

func TestNC3_UsageStepKeyedCacheHitUnder1ms(t *testing.T) {
	const numIdle = 16
	ls := newTestFakeLS()
	ls.rpcDelay = 25 * time.Millisecond
	ls.trajs = make(map[string]lsclient.TrajectorySummary, numIdle)
	seeds := make(map[string]string, numIdle)
	for i := 0; i < numIdle; i++ {
		cid := fmt.Sprintf("idle-conv-%02d", i)
		ls.trajs[cid] = lsclient.TrajectorySummary{CascadeID: cid, Status: "CASCADE_RUN_STATUS_IDLE", StepCount: uint32(i + 1)}
		ls.usageByConv[cid] = &lsclient.TokenUsage{InputTokens: 1000 + int64(i), OutputTokens: 200, ModelCalls: 1}
		seeds[cid] = fmt.Sprintf("@w-%02d", i)
	}

	ut := NewUsageTracker()
	rep1 := ut.Aggregate(context.Background(), ls, seeds)
	wantEq(t, rep1.Conversations, numIdle, "cold Conversations")
	wantEq(t, ls.tokenCalls.Load(), int64(numIdle), "cold tokenCalls")

	start := time.Now()
	rep2 := ut.Aggregate(context.Background(), ls, seeds)
	elapsed := time.Since(start)
	wantEq(t, ls.tokenCalls.Load(), int64(numIdle), "warm tokenCalls")
	wantTrue(t, rep2.Total.InputTokens == rep1.Total.InputTokens && rep2.Total.OutputTokens == rep1.Total.OutputTokens,
		"warm mismatch: %+v vs %+v", rep2.Total, rep1.Total)
	wantTrue(t, elapsed < 5*time.Millisecond, "warm step-keyed Aggregate took %v, expected <5ms", elapsed)

	ls.mu.Lock()
	tr := ls.trajs["idle-conv-00"]
	tr.StepCount++
	ls.trajs["idle-conv-00"] = tr
	ls.usageByConv["idle-conv-00"] = &lsclient.TokenUsage{InputTokens: 2000, OutputTokens: 300, ModelCalls: 2}
	ls.mu.Unlock()

	rep3 := ut.Aggregate(context.Background(), ls, seeds)
	wantEq(t, ls.tokenCalls.Load(), int64(numIdle+1), "single-step tokenCalls")
	wantEq(t, rep3.Total.InputTokens, rep1.Total.InputTokens+1000, "InputTokens delta")
}

func TestNC3_RootTreeTrackerO1IncrementalTokenCache(t *testing.T) {
	ut := NewUsageTracker()
	tracker := newRootTreeTracker("swm-root", RecursionPolicy{}, TreeBudget{MaxTokens: 100000}, time.Now().UTC())

	const nConvs = 100
	for i := 0; i < nConvs; i++ {
		cid := fmt.Sprintf("local-%03d", i)
		tracker.RegisterExistingMember("swm-root", cid)
		ut.ApplyMonotonicUsage(cid, lsclient.TokenUsage{InputTokens: 100, OutputTokens: 20})
	}
	tracker.RecordRemoteTokenUsage("comlink:peer:w0", 500)

	want := uint64(nConvs*120 + 500)
	used, _, _, exceeded := tracker.SyncUsageTokens(ut)
	wantTrue(t, used == want && !exceeded, "initial SyncUsageTokens = (%d, %v), want (%d, false)", used, exceeded, want)
	wantEq(t, tracker.LiveUsedTokens(ut), want, "initial LiveUsedTokens")

	ut.PutConvUsageByStep("local-007", 3, lsclient.TokenUsage{InputTokens: 350, OutputTokens: 70})
	tracker.RecordRemoteTokenUsage("comlink:peer:w0", 900)
	want += 700
	wantEq(t, tracker.LiveUsedTokens(ut), want, "incremental LiveUsedTokens")
	used2, _, _, _ := tracker.SyncUsageTokens(ut)
	wantEq(t, used2, want, "incremental SyncUsageTokens")

	ut.ApplyMonotonicUsage("pre-populated-conv", lsclient.TokenUsage{InputTokens: 400, OutputTokens: 100})
	tracker.RegisterExistingMember("swm-root", "pre-populated-conv")
	want += 500
	wantEq(t, tracker.LiveUsedTokens(ut), want, "pendingLocalConvs LiveUsedTokens")
	used3, _, _, _ := tracker.SyncUsageTokens(ut)
	wantEq(t, used3, want, "pendingLocalConvs SyncUsageTokens")

	for i := 0; i < usageChangeLogCap+64; i++ {
		ut.ApplyMonotonicUsage("unrelated-other-tree", lsclient.TokenUsage{InputTokens: int64(i + 1)})
	}
	ut.ApplyMonotonicUsage("local-010", lsclient.TokenUsage{InputTokens: 200, OutputTokens: 20})
	want += 100
	wantEq(t, tracker.LiveUsedTokens(ut), want, "post-wrap LiveUsedTokens")

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cid := fmt.Sprintf("local-%03d", id)
			for step := 1; step <= 20; step++ {
				ut.ApplyMonotonicUsage(cid, lsclient.TokenUsage{InputTokens: int64(1000 + step*10), OutputTokens: 20})
				tracker.RecordRemoteTokenUsage(fmt.Sprintf("comlink:peer:r%d", id), uint64(step*50))
				_ = tracker.LiveUsedTokens(ut)
				_, _, _, _ = tracker.SyncUsageTokens(ut)
				_, _ = tracker.IsBudgetExceeded("swm-root", ut)
			}
		}(g)
	}
	wg.Wait()
}

type nc3DirtyProbe struct {
	mu    sync.Mutex
	files []string
	gate  chan struct{}
	calls atomic.Int32
}

func setupNC3SWR(t *testing.T, wsDir, coord, title, initFile string) (*testHarness, *nc3DirtyProbe) {
	t.Helper()
	h := newTestHarness(t, withTiming(50*time.Millisecond, 10*time.Millisecond), withClock(time.Now().UTC()))
	probe := &nc3DirtyProbe{files: []string{initFile}}
	h.mgr.wsBus.dirtyPathsFn = func(ctx context.Context, _ string) ([]string, bool, error) {
		probe.calls.Add(1)
		probe.mu.Lock()
		gate := probe.gate
		probe.mu.Unlock()
		if gate != nil {
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, false, ctx.Err()
			}
		}
		probe.mu.Lock()
		out := append([]string(nil), probe.files...)
		probe.mu.Unlock()
		return out, false, nil
	}
	h.initSwarm(coord, title, "Verify async SWR", func(r *InitSwarmRequest) { r.WorkspaceURIs = []string{"file://" + wsDir} })
	return h, probe
}

func TestNC3_WorkspaceBusAsyncStaleWhileRevalidate(t *testing.T) {
	wsDir := t.TempDir()
	h, probe := setupNC3SWR(t, wsDir, "conv-swr-coord", "SWR Workspace Test", "initial.go")

	assertDirty := func(want string, maxWait time.Duration) {
		t.Helper()
		t0 := time.Now()
		st, err := h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WSKey: wsDir})
		noErr(t, err, "WorkspaceStatus")
		stDur := time.Since(t0)
		wantTrue(t, len(st.DirtyFiles) == 1 && st.DirtyFiles[0].Path == want, "WorkspaceStatus got %+v want %q", st.DirtyFiles, want)
		t1 := time.Now()
		list, err := h.mgr.ListActiveWorkspaces(h.ctx)
		noErr(t, err, "ListActiveWorkspaces")
		listDur := time.Since(t1)
		wantTrue(t, len(list) == 1 && len(list[0].DirtyFiles) == 1 && list[0].DirtyFiles[0].Path == want, "ListActiveWorkspaces got %+v want %q", list, want)
		if maxWait > 0 {
			wantTrue(t, stDur <= maxWait && listDur <= maxWait, "stale call stalled: st=%v list=%v", stDur, listDur)
		}
	}

	assertDirty("initial.go", 0)
	gate := make(chan struct{})
	probe.mu.Lock()
	probe.gate = gate
	probe.files = []string{"refreshed.go"}
	probe.mu.Unlock()
	h.advance(3 * time.Second)

	assertDirty("initial.go", 50*time.Millisecond)
	close(gate)
	h.mgr.wsBus.waitAsyncForTests()
	wantTrue(t, probe.calls.Load() >= 2, "expected >=2 dirtyCalls, got %d", probe.calls.Load())
	assertDirty("refreshed.go", 0)
}

func TestNC3_WorkspaceBusEpochGuardsStaleCacheWrites(t *testing.T) {
	repoDir := initTestGitRepo(t)
	h, probe := setupNC3SWR(t, repoDir, "conv-swr-epoch-coord", "SWR Epoch Guard Test", "v0.go")

	ep0 := h.mgr.wsBus.stateEpoch.Load()
	_, err := h.mgr.wsBus.fetchAndStoreDirtyPaths(h.ctx, repoDir, h.mgr.wsBus.dirtyPathsFn)
	noErr(t, err, "fetchAndStoreDirtyPaths")
	ep1 := h.mgr.wsBus.stateEpoch.Load()
	wantTrue(t, ep1 > ep0, "fetchAndStoreDirtyPaths did not bump stateEpoch: %d -> %d", ep0, ep1)
	_ = h.mgr.wsBus.fetchAndStoreRepoIdentity(h.ctx, repoDir, repoIdentityTimeout)
	ep2 := h.mgr.wsBus.stateEpoch.Load()
	wantTrue(t, ep2 > ep1, "fetchAndStoreRepoIdentity did not bump stateEpoch: %d -> %d", ep1, ep2)

	for iter := 1; iter <= 8; iter++ {
		want := fmt.Sprintf("v%d.go", iter)
		noErr(t, drop(h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WSKey: repoDir})), "prime WorkspaceStatus")
		noErr(t, drop(h.mgr.ListActiveWorkspaces(h.ctx)), "prime ListActiveWorkspaces")

		gate := make(chan struct{})
		probe.mu.Lock()
		probe.gate = gate
		probe.files = []string{want}
		probe.mu.Unlock()
		h.advance(3 * time.Second)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); _, _ = h.mgr.ListActiveWorkspaces(h.ctx) }()
		go func() { defer wg.Done(); _, _ = h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WSKey: repoDir}) }()
		wg.Wait()

		close(gate)
		h.mgr.wsBus.waitAsyncForTests()

		st, err := h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WSKey: repoDir})
		noErr(t, err, "WorkspaceStatus after")
		wantTrue(t, len(st.DirtyFiles) == 1 && st.DirtyFiles[0].Path == want, "iter %d WorkspaceStatus poisoned: %+v want %q", iter, st.DirtyFiles, want)
		list, err := h.mgr.ListActiveWorkspaces(h.ctx)
		noErr(t, err, "ListActiveWorkspaces after")
		wantTrue(t, len(list) == 1 && len(list[0].DirtyFiles) == 1 && list[0].DirtyFiles[0].Path == want, "iter %d ListActiveWorkspaces poisoned: %+v want %q", iter, list, want)
	}
}
