package swarm

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type treeNodeFrame struct {
	swarmID    string
	coordConv  string
	workerConv string
	taskName   string
	childIDs   []string
}

// runDeepBranchingTree builds a 20-swarm fractal tree (1 root + 19 nested children reaching
// depth 5 on branch A, depth 6 on branch B, and dual-branch depth 5 on branch C), mirroring
// the topology of swm-20261208-022906-c55803f5, using a single shared verifier conversation.
func buildAndSettleTree20(t *testing.T, mgr *Manager, treeIdx int, wsURI, sharedWritePath string, onPeak func()) string {
	t.Helper()
	ctx := context.Background()
	coordConv := fmt.Sprintf("coord-tree-%02d", treeIdx)
	root, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		CoordinatorConvID:   coordConv,
		Title:               fmt.Sprintf("Tree %02d Root", treeIdx),
		GoalPurpose:         "Multi-tree fractal stress test",
		AutoSettle:          true,
		DefaultWitnessCount: 1,
		WorkspaceURIs:       []string{wsURI},
		Recursion: &RecursionPolicy{
			MaxDepth:            8,
			MaxChildrenPerNode:  10,
			MaxActiveSwarms:     64,
			MaxTreeMembers:      128,
			MaxConcurrentActive: 128,
			AllowParallelBranch: true,
		},
	})
	if err != nil {
		t.Fatalf("tree %d InitSwarm: %v", treeIdx, err)
	}
	ver, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: root.SwarmID, CallerConvID: coordConv, Name: "ver-1", Role: RoleVerifier, StartParked: true, Brief: "verify",
	})
	if err != nil {
		t.Fatalf("tree %d spawn ver: %v", treeIdx, err)
	}

	var sproutChain func(parentSwarm, parentCoord, taskPrefix string, owned []string, remainingDepth int, splitAt int) treeNodeFrame
	sproutChain = func(parentSwarm, parentCoord, taskPrefix string, owned []string, remainingDepth int, splitAt int) treeNodeFrame {
		wName := "w-" + taskPrefix
		tName := "t_" + taskPrefix
		w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: parentSwarm, CallerConvID: parentCoord, Name: wName, Role: RoleWorker, Brief: "work",
		})
		if err != nil {
			t.Fatalf("tree %d spawn %s/%s: %v", treeIdx, parentSwarm, wName, err)
		}
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: parentSwarm, CallerConvID: parentCoord, Name: tName, Purpose: "fractal node", OwnedPaths: owned, ReadOnly: len(owned) == 0,
		}); err != nil {
			t.Fatalf("tree %d create %s/%s: %v", treeIdx, parentSwarm, tName, err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: parentSwarm, CallerConvID: w.ConversationID, TaskName: tName,
		}); err != nil {
			t.Fatalf("tree %d claim %s/%s: %v", treeIdx, parentSwarm, tName, err)
		}
		fr := treeNodeFrame{swarmID: parentSwarm, coordConv: parentCoord, workerConv: w.ConversationID, taskName: tName}
		if remainingDepth > 0 {
			inherit := true
			ch, err := mgr.InitSwarm(ctx, InitSwarmRequest{
				CoordinatorConvID:   w.ConversationID,
				ParentSwarmID:       parentSwarm,
				ParentTaskName:      tName,
				Title:               fmt.Sprintf("T%02d %s d-%d", treeIdx, taskPrefix, remainingDepth),
				GoalPurpose:         "nested level",
				AutoSettle:          true,
				InheritVerifiers:    &inherit,
				DefaultWitnessCount: 1,
				WorkspaceURIs:       []string{wsURI},
			})
			if err != nil {
				t.Fatalf("tree %d sprout %s: %v", treeIdx, taskPrefix, err)
			}
			var subs []treeNodeFrame
			if splitAt == remainingDepth {
				subs = append(subs, sproutChain(ch.SwarmID, w.ConversationID, taskPrefix+"l", nil, remainingDepth-1, -1))
				subs = append(subs, sproutChain(ch.SwarmID, w.ConversationID, taskPrefix+"r", nil, remainingDepth-1, -1))
			} else {
				subs = append(subs, sproutChain(ch.SwarmID, w.ConversationID, taskPrefix+"n", nil, remainingDepth-1, splitAt))
			}
			if onPeak != nil && remainingDepth == 1 {
				onPeak()
			}
			for _, sf := range subs {
				// Already reported & reviewed before return.
				_ = sf
			}
			if _, err := mgr.FinishSwarmWithOptions(ctx, ch.SwarmID, w.ConversationID, SwarmStatusCompleted, true); err != nil {
				t.Fatalf("tree %d finish child %s: %v", treeIdx, ch.SwarmID, err)
			}
			fr.childIDs = []string{ch.SwarmID}
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: fr.swarmID, CallerConvID: fr.workerConv, TaskName: fr.taskName,
			Content: fmt.Sprintf("tree=%d node=%s ok", treeIdx, taskPrefix), Summary: "ok", ChildSwarmIDs: fr.childIDs,
		}); err != nil {
			t.Fatalf("tree %d report %s/%s: %v", treeIdx, fr.swarmID, fr.taskName, err)
		}
		var witnessConvs []string
		if snap, ok := mgr.GetSwarm(fr.swarmID); ok && snap != nil {
			if tr := snap.Tasks[fr.taskName]; tr != nil {
				for _, wn := range tr.RequiredWitnesses {
					if wm := snap.Members[wn]; wm != nil && wm.ConversationID != "" {
						witnessConvs = append(witnessConvs, wm.ConversationID)
					}
				}
			}
		}
		if len(witnessConvs) == 0 {
			witnessConvs = []string{ver.ConversationID}
		}
		for _, wConv := range witnessConvs {
			if _, err := mgr.WitnessReview(WitnessReviewRequest{
				SwarmID: fr.swarmID, CallerConvID: wConv, TaskName: fr.taskName, Dissent: false, Assessment: "approved",
			}); err != nil {
				t.Fatalf("tree %d review %s/%s: %v", treeIdx, fr.swarmID, fr.taskName, err)
			}
		}
		return fr
	}

	// Branch A: 5 child swarms (d1..d5)
	sproutChain(root.SwarmID, coordConv, "a", []string{fmt.Sprintf("trees/t%02d/a.go", treeIdx)}, 5, -1)
	// Branch B: 6 child swarms (d1..d6)
	sproutChain(root.SwarmID, coordConv, "b", []string{fmt.Sprintf("trees/t%02d/b.go", treeIdx)}, 6, -1)
	// Branch C: d1 -> d2 splitting into 2 parallel sub-branches (d3..d5 each) = 1 + 1 + 3 + 3 = 8 child swarms.
	// Total = 1 root + 5 + 6 + 8 = 20 swarms!
	sproutChain(root.SwarmID, coordConv, "c", []string{sharedWritePath}, 5, 4)

	return root.SwarmID
}

func countProofNodes(rep *SwarmProofReport) (swarms int, maxDepth int) {
	if rep == nil {
		return 0, -1
	}
	swarms = 1
	maxDepth = 0
	for i := range rep.Children {
		cs, cd := countProofNodes(rep.Children[i])
		swarms += cs
		if cd+1 > maxDepth {
			maxDepth = cd + 1
		}
	}
	return swarms, maxDepth
}

func TestMultiTree3xSameCodebase(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLiteLayout, SQLiteLayoutPerTree)
	t.Setenv(EnvMaxLocalActive, "64")
	mgr, _, dir := newLineageTestManager(t)
	ctx := context.Background()
	wsDir := t.TempDir()
	wsURI := "file://" + wsDir

	// Verify DirtyPaths singleflight deduplication across concurrent WorkspaceStatus calls.
	var dirtyCalls atomic.Int32
	mgr.wsBus.dirtyPathsFn = func(ctx context.Context, _ string) ([]string, bool, error) {
		dirtyCalls.Add(1)
		time.Sleep(40 * time.Millisecond)
		return []string{"shared/contract.go"}, false, nil
	}

	// Spin up 3 sibling root swarms sharing wsDir to verify hard cross-root path lease exclusion.
	var rootIDs []string
	var workers []*MemberRecord
	for i := 0; i < 3; i++ {
		cc := fmt.Sprintf("coord-lock-%d", i)
		r, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			CoordinatorConvID: cc, Title: fmt.Sprintf("Coord Tree %d", i), GoalPurpose: "shared repo test", WorkspaceURIs: []string{wsURI},
		})
		if err != nil {
			t.Fatalf("InitSwarm lock %d: %v", i, err)
		}
		w, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: r.SwarmID, CallerConvID: cc, Name: "w1", Role: RoleWorker, Brief: "edit"})
		_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: r.SwarmID, CallerConvID: cc, Name: "edit_shared", Purpose: "write contract", OwnedPaths: []string{"shared/contract.go"}})
		rootIDs = append(rootIDs, r.SwarmID)
		workers = append(workers, w)
	}
	// Tree 0 acquires exclusive write lease; Tree 1 MUST be blocked by cross-root pathLeaseIndex.
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: rootIDs[0], CallerConvID: workers[0].ConversationID, TaskName: "edit_shared"}); err != nil {
		t.Fatalf("tree 0 claim shared: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: rootIDs[1], CallerConvID: workers[1].ConversationID, TaskName: "edit_shared"}); err == nil {
		t.Fatal("expected cross-root write conflict when tree 1 claims shared/contract.go held by tree 0")
	}

	// Exercise cross-tree WorkspaceNote + WorkspaceMessage + WorkspaceRead + peer Blackboard.
	if _, err := mgr.WorkspaceNote(WorkspaceNoteRequest{
		CallerConvID: "coord-lock-0", WorkspaceURIs: []string{wsURI}, Kind: "contract", Title: "Shared ABI v1", Body: "frozen", Paths: []string{"shared/contract.go"},
	}); err != nil {
		t.Fatalf("WorkspaceNote: %v", err)
	}
	if _, err := mgr.WorkspaceMessage(WorkspaceMessageRequest{
		CallerConvID: "coord-lock-0", WorkspaceURIs: []string{wsURI}, To: rootIDs[1], Intent: "fyi", Text: "releasing shared/contract.go shortly", Paths: []string{"shared/contract.go"},
	}); err != nil {
		t.Fatalf("WorkspaceMessage: %v", err)
	}
	readRes, err := mgr.WorkspaceRead(WorkspaceReadRequest{CallerConvID: "coord-lock-1", WorkspaceURIs: []string{wsURI}, UnreadOnly: true})
	if err != nil || len(readRes.Events) < 2 {
		t.Fatalf("expected >=2 workspace events visible to tree 1, err=%v got=%d", err, len(readRes.Events))
	}
	if _, err := mgr.PutBlackboardEntry(ctx, PutBlackboardRequest{
		SwarmID: rootIDs[0], CallerConvID: workers[0].ConversationID, Kind: BlackboardKindContract, Domain: "abi", Title: "v1-schema", Body: "ok",
	}); err != nil {
		t.Fatalf("PutBlackboardEntry: %v", err)
	}
	bbEntries, err := mgr.QueryBlackboard(QueryBlackboardRequest{
		SwarmID: rootIDs[1], CallerConvID: workers[1].ConversationID, IncludeWorkspacePeers: true,
	})
	if err != nil || len(bbEntries) == 0 {
		t.Fatalf("expected peer blackboard entry visible across root trees, err=%v got=%d", err, len(bbEntries))
	}

	// Concurrent WorkspaceStatus bursts must coalesce through singleflight + TTL cache.
	var swg sync.WaitGroup
	for i := 0; i < 12; i++ {
		swg.Add(1)
		go func(idx int) {
			defer swg.Done()
			if _, sErr := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WorkspaceURIs: []string{wsURI}, CallerConvID: fmt.Sprintf("coord-lock-%d", idx%3)}); sErr != nil {
				t.Errorf("WorkspaceStatus: %v", sErr)
			}
		}(i)
	}
	swg.Wait()
	if got := dirtyCalls.Load(); got != 1 {
		t.Fatalf("expected DirtyPaths singleflight to collapse 12 concurrent calls to 1, got %d", got)
	}
	for i, rid := range rootIDs {
		if _, err := mgr.FinishSwarmWithOptions(ctx, rid, fmt.Sprintf("coord-lock-%d", i), SwarmStatusCancelled, true); err != nil {
			t.Fatalf("finish lock root %d: %v", i, err)
		}
	}

	// Now build and settle 3 full 20-swarm depth-6 trees concurrently (60 swarms total).
	var wg sync.WaitGroup
	roots := make([]string, 3)
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			roots[idx] = buildAndSettleTree20(t, mgr, idx, wsURI, fmt.Sprintf("trees/t%02d/c.go", idx), nil)
		}(i)
	}
	wg.Wait()

	sb := testSQLBackend(t, mgr)
	if got := sb.OpenHandleCount(); got > 3 {
		t.Fatalf("expected <=3 open SQLite handles for 3 concurrent 20-swarm per_tree trees, got %d", got)
	}
	totalVerified := 0
	for i, rid := range roots {
		if _, err := mgr.FinishSwarmWithOptions(ctx, rid, fmt.Sprintf("coord-tree-%02d", i), SwarmStatusCompleted, true); err != nil {
			t.Fatalf("finish root %d: %v", i, err)
		}
		rep, err := mgr.VerifySwarmTree(rid, false)
		if err != nil || !rep.AllVerified || !rep.CrossTreeIndependent {
			t.Fatalf("tree %d VerifySwarmTree failed: err=%v rep=%+v", i, err, rep)
		}
		cnt, maxD := countProofNodes(rep)
		if cnt != 20 || maxD != 6 {
			t.Fatalf("tree %d expected 20 swarms & maxDepth=6, got swarms=%d maxDepth=%d", i, cnt, maxD)
		}
		totalVerified += cnt
		walPath := filepath.Join(dir, "swarms", rid, "nexum.db-wal")
		if info, stErr := os.Stat(walPath); stErr == nil && info.Size() != 0 {
			t.Fatalf("tree %d WAL not truncated: %d bytes", i, info.Size())
		}
	}
	if totalVerified != 60 {
		t.Fatalf("expected 60 verified swarms, got %d", totalVerified)
	}
	if got := sb.OpenHandleCount(); got != 0 {
		t.Fatalf("expected 0 open SQLite handles after closing all 3 roots, got %d", got)
	}
}

func TestMultiTree10xSingleHost(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLiteLayout, SQLiteLayoutPerTree)
	// 10 concurrent depth-6 trees simultaneously hold up to 10*7 = 70 active
	// local worker leases on Branch B once NC-3/NC-4 remove serialization stalls.
	t.Setenv(EnvMaxLocalActive, "128")
	mgr, _, _ := newLineageTestManager(t)
	ctx := context.Background()
	wsDir := t.TempDir()
	wsURI := "file://" + wsDir

	const numTrees = 10
	sb := testSQLBackend(t, mgr)
	var peakHandles atomic.Int32
	recordPeak := func() {
		cur := int32(sb.OpenHandleCount())
		for {
			prev := peakHandles.Load()
			if cur <= prev || peakHandles.CompareAndSwap(prev, cur) {
				break
			}
		}
	}

	start := time.Now()
	roots := make([]string, numTrees)
	var wg sync.WaitGroup
	for i := 0; i < numTrees; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			roots[idx] = buildAndSettleTree20(t, mgr, idx, wsURI, fmt.Sprintf("trees/t%02d/c.go", idx), recordPeak)
		}(i)
	}
	wg.Wait()

	// Verify hook output collapses 10 root trees (200 total swarms) to exactly 9 external root peers.
	hook := mgr.BuildWorkspaceContextForHook("coord-tree-00", "", []string{wsDir}, "session-start", 1)
	if !strings.Contains(hook, "peers=9>") {
		t.Fatalf("expected hook peers=9 (collapsed across 10 roots / 200 swarms), got:\n%s", hook)
	}
	if got := peakHandles.Load(); got > numTrees {
		t.Fatalf("expected peak open SQLite handles <= %d across 200 swarms in per_tree layout, got %d", numTrees, got)
	}

	totalVerified := 0
	for i, rid := range roots {
		if _, err := mgr.FinishSwarmWithOptions(ctx, rid, fmt.Sprintf("coord-tree-%02d", i), SwarmStatusCompleted, true); err != nil {
			t.Fatalf("finish root %d: %v", i, err)
		}
		rep, err := mgr.VerifySwarmTree(rid, false)
		if err != nil || !rep.AllVerified || !rep.CrossTreeIndependent || !rep.DelegationVerified {
			t.Fatalf("tree %d VerifySwarmTree failed: err=%v rep=%+v", i, err, rep)
		}
		cnt, maxD := countProofNodes(rep)
		if cnt != 20 || maxD != 6 {
			t.Fatalf("tree %d expected 20 swarms & maxDepth=6, got swarms=%d maxDepth=%d", i, cnt, maxD)
		}
		totalVerified += cnt
	}
	if totalVerified != 200 {
		t.Fatalf("expected 200 verified swarms, got %d", totalVerified)
	}
	if got := sb.OpenHandleCount(); got != 0 {
		t.Fatalf("expected 0 open SQLite handles after all 10 roots finished, got %d", got)
	}
	if got := mgr.localActive.Count(); got != 0 {
		t.Fatalf("expected 0 leaked local active slots after all 10 roots finished, got %d", got)
	}
	t.Logf("10x single-host stress passed: %d swarms (10 trees x 20, max depth 6), peak_sqlite_handles=%d, elapsed=%v",
		totalVerified, peakHandles.Load(), time.Since(start).Round(time.Millisecond))
}
