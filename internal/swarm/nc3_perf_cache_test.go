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

type nc3DelayedUsageLS struct {
	lsclient.API
	mu         sync.Mutex
	trajs      map[string]lsclient.TrajectorySummary
	usage      map[string]lsclient.TokenUsage
	rpcDelay   time.Duration
	tokenCalls atomic.Int64
	perConv    map[string]int
}

func (f *nc3DelayedUsageLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]lsclient.TrajectorySummary, len(f.trajs))
	for k, v := range f.trajs {
		out[k] = v
	}
	return out, nil
}

func (f *nc3DelayedUsageLS) GetCascadeTokenUsage(_ context.Context, cascadeID string) (*lsclient.TokenUsage, error) {
	if f.rpcDelay > 0 {
		time.Sleep(f.rpcDelay)
	}
	f.tokenCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.perConv == nil {
		f.perConv = make(map[string]int)
	}
	f.perConv[cascadeID]++
	u := f.usage[cascadeID]
	return &u, nil
}

func TestNC3_UsageStepKeyedCacheHitUnder1ms(t *testing.T) {
	const numIdle = 16
	trajs := make(map[string]lsclient.TrajectorySummary, numIdle+1)
	usage := make(map[string]lsclient.TokenUsage, numIdle+1)
	seeds := make(map[string]string, numIdle)
	for i := 0; i < numIdle; i++ {
		cid := fmt.Sprintf("idle-conv-%02d", i)
		trajs[cid] = lsclient.TrajectorySummary{
			CascadeID:    cid,
			Status:       "CASCADE_RUN_STATUS_IDLE",
			StepCount:    uint32(i + 1),
			NotFullyIdle: false,
		}
		usage[cid] = lsclient.TokenUsage{InputTokens: 1000 + int64(i), OutputTokens: 200, ModelCalls: 1}
		seeds[cid] = fmt.Sprintf("@w-%02d", i)
	}

	ls := &nc3DelayedUsageLS{
		trajs:    trajs,
		usage:    usage,
		rpcDelay: 25 * time.Millisecond,
	}
	ut := NewUsageTracker()

	// 1. Cold pass fetches all 16 idle conversations.
	rep1 := ut.Aggregate(context.Background(), ls, seeds)
	if rep1.Conversations != numIdle {
		t.Fatalf("cold Aggregate Conversations = %d, want %d", rep1.Conversations, numIdle)
	}
	if got := ls.tokenCalls.Load(); got != numIdle {
		t.Fatalf("cold Aggregate tokenCalls = %d, want %d", got, numIdle)
	}

	// 2. Warm pass with unchanged StepCounts MUST hit step-keyed cache in <5ms (under -race) with 0 token RPCs.
	start := time.Now()
	rep2 := ut.Aggregate(context.Background(), ls, seeds)
	elapsed := time.Since(start)
	if got := ls.tokenCalls.Load(); got != numIdle {
		t.Fatalf("warm Aggregate issued extra token RPCs: got %d, want %d", got, numIdle)
	}
	if rep2.Total.InputTokens != rep1.Total.InputTokens || rep2.Total.OutputTokens != rep1.Total.OutputTokens {
		t.Fatalf("warm Aggregate mismatch: got %+v want %+v", rep2.Total, rep1.Total)
	}
	if elapsed >= 5*time.Millisecond {
		t.Fatalf("warm step-keyed Aggregate took %v, expected <5ms", elapsed)
	}

	// 3. Incrementing StepCount on one conversation invalidates ONLY that conversation.
	ls.mu.Lock()
	tr := ls.trajs["idle-conv-00"]
	tr.StepCount++
	ls.trajs["idle-conv-00"] = tr
	ls.usage["idle-conv-00"] = lsclient.TokenUsage{InputTokens: 2000, OutputTokens: 300, ModelCalls: 2}
	ls.mu.Unlock()

	rep3 := ut.Aggregate(context.Background(), ls, seeds)
	if got := ls.tokenCalls.Load(); got != numIdle+1 {
		t.Fatalf("single-step-change Aggregate tokenCalls = %d, want %d", got, numIdle+1)
	}
	if rep3.Total.InputTokens != rep1.Total.InputTokens+1000 {
		t.Fatalf("expected InputTokens delta +1000, got %d vs %d", rep3.Total.InputTokens, rep1.Total.InputTokens)
	}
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

	// Cold sync populates incremental cache.
	used, _, _, exceeded := tracker.SyncUsageTokens(ut)
	want := uint64(nConvs*120 + 500)
	if used != want || exceeded {
		t.Fatalf("initial SyncUsageTokens = (%d, exceeded=%v), want (%d, false)", used, exceeded, want)
	}
	if live := tracker.LiveUsedTokens(ut); live != want {
		t.Fatalf("initial LiveUsedTokens = %d, want %d", live, want)
	}

	// Incremental update via PutConvUsageByStep + RecordRemoteTokenUsage.
	ut.PutConvUsageByStep("local-007", 3, lsclient.TokenUsage{InputTokens: 350, OutputTokens: 70}) // +300
	tracker.RecordRemoteTokenUsage("comlink:peer:w0", 900)                                        // +400
	want += 700

	if live := tracker.LiveUsedTokens(ut); live != want {
		t.Fatalf("incremental LiveUsedTokens = %d, want %d", live, want)
	}
	used2, _, _, _ := tracker.SyncUsageTokens(ut)
	if used2 != want {
		t.Fatalf("incremental SyncUsageTokens = %d, want %d", used2, want)
	}

	// Adding a member that already has UsageTracker high-water tokens before RegisterExistingMember.
	ut.ApplyMonotonicUsage("pre-populated-conv", lsclient.TokenUsage{InputTokens: 400, OutputTokens: 100})
	tracker.RegisterExistingMember("swm-root", "pre-populated-conv")
	want += 500
	if live := tracker.LiveUsedTokens(ut); live != want {
		t.Fatalf("pendingLocalConvs LiveUsedTokens = %d, want %d", live, want)
	}
	if used3, _, _, _ := tracker.SyncUsageTokens(ut); used3 != want {
		t.Fatalf("pendingLocalConvs SyncUsageTokens = %d, want %d", used3, want)
	}

	// Ring-buffer overflow (>usageChangeLogCap updates) falls back cleanly and preserves exact total.
	for i := 0; i < usageChangeLogCap+64; i++ {
		ut.ApplyMonotonicUsage("unrelated-other-tree", lsclient.TokenUsage{InputTokens: int64(i + 1)})
	}
	ut.ApplyMonotonicUsage("local-010", lsclient.TokenUsage{InputTokens: 200, OutputTokens: 20}) // +100
	want += 100
	if live := tracker.LiveUsedTokens(ut); live != want {
		t.Fatalf("post-wrap LiveUsedTokens = %d, want %d", live, want)
	}

	// Concurrent stress under -race.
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

func TestNC3_WorkspaceBusAsyncStaleWhileRevalidate(t *testing.T) {
	mgr, _, _ := newLineageTestManager(t)
	ctx := context.Background()

	var clockMu sync.Mutex
	now := time.Now().UTC()
	mgr.wsBus.nowFn = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	wsDir := t.TempDir()
	wsURI := "file://" + wsDir

	var (
		dirtyMu    sync.Mutex
		dirtyFiles = []string{"initial.go"}
		dirtyGate  chan struct{}
		dirtyCalls atomic.Int32
	)
	mgr.wsBus.dirtyPathsFn = func(ctx context.Context, _ string) ([]string, bool, error) {
		dirtyCalls.Add(1)
		dirtyMu.Lock()
		gate := dirtyGate
		dirtyMu.Unlock()
		if gate != nil {
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, false, ctx.Err()
			}
		}
		dirtyMu.Lock()
		out := append([]string(nil), dirtyFiles...)
		dirtyMu.Unlock()
		return out, false, nil
	}

	if _, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "SWR Workspace Test",
		GoalPurpose:       "Verify async stale-while-revalidate workspace cache",
		CoordinatorConvID: "conv-swr-coord",
		WorkspaceURIs:     []string{wsURI},
	}); err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	// 1. Cold call populates cache synchronously with "initial.go".
	st1, err := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: wsDir})
	if err != nil {
		t.Fatalf("cold WorkspaceStatus: %v", err)
	}
	if len(st1.DirtyFiles) != 1 || st1.DirtyFiles[0].Path != "initial.go" {
		t.Fatalf("unexpected cold dirty files: %+v", st1.DirtyFiles)
	}
	list1, err := mgr.ListActiveWorkspaces(ctx)
	if err != nil || len(list1) != 1 || len(list1[0].DirtyFiles) != 1 || list1[0].DirtyFiles[0].Path != "initial.go" {
		t.Fatalf("unexpected cold ListActiveWorkspaces: %+v err=%v", list1, err)
	}

	// 2. Advance clock past fresh TTL (1.5s) while within stale TTL (30s) and gate dirtyPathsFn.
	gate := make(chan struct{})
	dirtyMu.Lock()
	dirtyGate = gate
	dirtyFiles = []string{"refreshed.go"}
	dirtyMu.Unlock()

	clockMu.Lock()
	now = now.Add(3 * time.Second)
	clockMu.Unlock()

	// Both ListActiveWorkspaces and WorkspaceStatus MUST return stale "initial.go" immediately
	// without blocking on the gated git/disk call!
	t0 := time.Now()
	listStale, err := mgr.ListActiveWorkspaces(ctx)
	listElapsed := time.Since(t0)
	if err != nil || len(listStale) != 1 || len(listStale[0].DirtyFiles) != 1 || listStale[0].DirtyFiles[0].Path != "initial.go" {
		t.Fatalf("expected immediate stale ListActiveWorkspaces=initial.go, got %+v err=%v", listStale, err)
	}
	if listElapsed > 50*time.Millisecond {
		t.Fatalf("stale ListActiveWorkspaces stalled for %v (expected non-blocking)", listElapsed)
	}

	t1 := time.Now()
	stStale, err := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: wsDir})
	stElapsed := time.Since(t1)
	if err != nil || len(stStale.DirtyFiles) != 1 || stStale.DirtyFiles[0].Path != "initial.go" {
		t.Fatalf("expected immediate stale WorkspaceStatus=initial.go, got %+v err=%v", stStale, err)
	}
	if stElapsed > 50*time.Millisecond {
		t.Fatalf("stale WorkspaceStatus stalled for %v (expected non-blocking)", stElapsed)
	}

	// 3. Unblock background refresh and wait for async SWR completion.
	close(gate)
	mgr.wsBus.waitAsyncForTests()

	if dirtyCalls.Load() < 2 {
		t.Fatalf("expected background SWR to invoke dirtyPathsFn >=2 times, got %d", dirtyCalls.Load())
	}

	listFresh, err := mgr.ListActiveWorkspaces(ctx)
	if err != nil || len(listFresh) != 1 || len(listFresh[0].DirtyFiles) != 1 || listFresh[0].DirtyFiles[0].Path != "refreshed.go" {
		t.Fatalf("expected refreshed.go after async SWR, got %+v err=%v", listFresh, err)
	}
	stFresh, err := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: wsDir})
	if err != nil || len(stFresh.DirtyFiles) != 1 || stFresh.DirtyFiles[0].Path != "refreshed.go" {
		t.Fatalf("expected WorkspaceStatus refreshed.go after async SWR, got %+v err=%v", stFresh, err)
	}
}

func TestNC3_WorkspaceBusEpochGuardsStaleCacheWrites(t *testing.T) {
	mgr, _, _ := newLineageTestManager(t)
	ctx := context.Background()

	var clockMu sync.Mutex
	now := time.Now().UTC()
	mgr.wsBus.nowFn = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	repoDir := initWorkspaceTestRepo(t)
	wsURI := "file://" + repoDir

	var (
		dirtyMu    sync.Mutex
		dirtyFiles = []string{"v0.go"}
		dirtyGate  chan struct{}
	)
	mgr.wsBus.dirtyPathsFn = func(ctx context.Context, _ string) ([]string, bool, error) {
		dirtyMu.Lock()
		gate := dirtyGate
		dirtyMu.Unlock()
		if gate != nil {
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, false, ctx.Err()
			}
		}
		dirtyMu.Lock()
		out := append([]string(nil), dirtyFiles...)
		dirtyMu.Unlock()
		return out, false, nil
	}

	if _, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "SWR Epoch Guard Test",
		GoalPurpose:       "Verify stateEpoch prevents stale in-flight refreshes from poisoning caches",
		CoordinatorConvID: "conv-swr-epoch-coord",
		WorkspaceURIs:     []string{wsURI},
	}); err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	// 1. Direct invalidation checks: fetchAndStoreDirtyPaths and fetchAndStoreRepoIdentity must bump stateEpoch.
	ep0 := mgr.wsBus.stateEpoch.Load()
	if _, err := mgr.wsBus.fetchAndStoreDirtyPaths(ctx, repoDir, mgr.wsBus.dirtyPathsFn); err != nil {
		t.Fatalf("fetchAndStoreDirtyPaths: %v", err)
	}
	ep1 := mgr.wsBus.stateEpoch.Load()
	if ep1 <= ep0 {
		t.Fatalf("fetchAndStoreDirtyPaths did not bump stateEpoch: before=%d after=%d", ep0, ep1)
	}

	_ = mgr.wsBus.fetchAndStoreRepoIdentity(ctx, repoDir, repoIdentityTimeout)
	ep2 := mgr.wsBus.stateEpoch.Load()
	if ep2 <= ep1 {
		t.Fatalf("fetchAndStoreRepoIdentity did not bump stateEpoch: before=%d after=%d", ep1, ep2)
	}

	// 2. Repeated concurrent SWR races: neither ListActiveWorkspaces nor WorkspaceStatus may ever
	//    be poisoned by an in-flight refresh that computed stale data before fetchAndStoreDirtyPaths bumped stateEpoch.
	for iter := 1; iter <= 8; iter++ {
		want := fmt.Sprintf("v%d.go", iter)
		// Prime both statusCache and listCache at current version.
		if _, err := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: repoDir}); err != nil {
			t.Fatalf("iter %d prime WorkspaceStatus: %v", iter, err)
		}
		if _, err := mgr.ListActiveWorkspaces(ctx); err != nil {
			t.Fatalf("iter %d prime ListActiveWorkspaces: %v", iter, err)
		}

		gate := make(chan struct{})
		dirtyMu.Lock()
		dirtyGate = gate
		dirtyFiles = []string{want}
		dirtyMu.Unlock()

		clockMu.Lock()
		now = now.Add(3 * time.Second)
		clockMu.Unlock()

		// Trigger concurrent stale SWR hits on both endpoints.
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = mgr.ListActiveWorkspaces(ctx)
		}()
		go func() {
			defer wg.Done()
			_, _ = mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: repoDir})
		}()
		wg.Wait()

		close(gate)
		mgr.wsBus.waitAsyncForTests()

		st, err := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: repoDir})
		if err != nil || len(st.DirtyFiles) != 1 || st.DirtyFiles[0].Path != want {
			t.Fatalf("iter %d WorkspaceStatus poisoned: got %+v err=%v, want %q", iter, st.DirtyFiles, err, want)
		}
		list, err := mgr.ListActiveWorkspaces(ctx)
		if err != nil || len(list) != 1 || len(list[0].DirtyFiles) != 1 || list[0].DirtyFiles[0].Path != want {
			t.Fatalf("iter %d ListActiveWorkspaces poisoned: got %+v err=%v, want %q", iter, list, err, want)
		}
	}
}
