package swarm

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func buildAndSettleTree20(t *testing.T, h *testHarness, treeIdx int, wsURI, sharedWritePath string, onPeak func()) string {
	t.Helper()
	root := h.initSwarm(fmt.Sprintf("coord-tree-%02d", treeIdx), fmt.Sprintf("Tree %02d Root", treeIdx), "Multi-tree fractal stress test",
		func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.DefaultWitnessCount = 1
			r.WorkspaceURIs = []string{wsURI}
			r.Recursion = &RecursionPolicy{
				MaxDepth: 8, MaxChildrenPerNode: 10, MaxActiveSwarms: 64,
				MaxTreeMembers: 128, MaxConcurrentActive: 128, AllowParallelBranch: true,
			}
		})
	ver := root.spawn("ver-1", RoleVerifier, "", parked)

	var sproutChain func(cur *swarmFixture, taskPrefix string, owned []string, remainingDepth, splitAt int)
	sproutChain = func(cur *swarmFixture, taskPrefix string, owned []string, remainingDepth, splitAt int) {
		wName, tName := "w-"+taskPrefix, "t_"+taskPrefix
		cur.spawn(wName, RoleWorker, "")
		cur.task(tName, "fractal node", func(r *CreateTaskRequest) {
			r.OwnedPaths = owned
			r.ReadOnly = len(owned) == 0
		})
		cur.selfClaim(tName, wName)

		var childIDs []string
		if remainingDepth > 0 {
			ch := cur.sprout(wName, tName, fmt.Sprintf("T%02d %s d-%d", treeIdx, taskPrefix, remainingDepth), func(r *InitSwarmRequest) {
				r.AutoSettle = true
				r.InheritVerifiers = boolPtr(true)
				r.DefaultWitnessCount = 1
				r.WorkspaceURIs = []string{wsURI}
			})
			if splitAt == remainingDepth {
				sproutChain(ch, taskPrefix+"l", nil, remainingDepth-1, -1)
				sproutChain(ch, taskPrefix+"r", nil, remainingDepth-1, -1)
			} else {
				sproutChain(ch, taskPrefix+"n", nil, remainingDepth-1, splitAt)
			}
			if onPeak != nil && remainingDepth == 1 {
				onPeak()
			}
			ch.finish(SwarmStatusCompleted, true)
			childIDs = []string{ch.id}
		}

		cur.report(wName, tName, fmt.Sprintf("tree=%d node=%s ok", treeIdx, taskPrefix),
			func(r *ReportWorkRequest) { r.ChildSwarmIDs = childIDs })
		var witnessConvs []string
		if tr := cur.state().Tasks[tName]; tr != nil {
			for _, wn := range tr.RequiredWitnesses {
				if wm := cur.state().Members[wn]; wm != nil && wm.ConversationID != "" {
					witnessConvs = append(witnessConvs, wm.ConversationID)
				}
			}
		}
		if len(witnessConvs) == 0 {
			witnessConvs = []string{ver.ConversationID}
		}
		for _, wConv := range witnessConvs {
			cur.review(wConv, tName, false, "approved")
		}
	}

	sproutChain(root, "a", []string{fmt.Sprintf("trees/t%02d/a.go", treeIdx)}, 5, -1)
	sproutChain(root, "b", []string{fmt.Sprintf("trees/t%02d/b.go", treeIdx)}, 6, -1)
	sproutChain(root, "c", []string{sharedWritePath}, 5, 4) // 1 + 1 + 3 + 3 = 8 child swarms -> total 20 swarms
	return root.id
}

func countProofNodes(rep *SwarmProofReport) (swarms, maxDepth int) {
	if rep == nil {
		return 0, -1
	}
	swarms = 1
	for i := range rep.Children {
		cs, cd := countProofNodes(rep.Children[i])
		swarms += cs
		maxDepth = max(maxDepth, cd+1)
	}
	return swarms, maxDepth
}

func verifyTrees(t *testing.T, h *testHarness, roots []string, checkWAL bool) int {
	t.Helper()
	totalVerified := 0
	for i, rid := range roots {
		noErr(t, drop(h.mgr.FinishSwarmWithOptions(h.ctx, rid, fmt.Sprintf("coord-tree-%02d", i), SwarmStatusCompleted, true)), "finish root")
		rep, err := h.mgr.VerifySwarmTree(rid, false)
		noErr(t, err, "VerifySwarmTree")
		wantTrue(t, rep.AllVerified && rep.CrossTreeIndependent && rep.DelegationVerified, "tree %d failed: %+v", i, rep)
		cnt, maxD := countProofNodes(rep)
		wantTrue(t, cnt == 20 && maxD == 6, "tree %d expected 20/6, got %d/%d", i, cnt, maxD)
		totalVerified += cnt
		if checkWAL {
			if info, stErr := os.Stat(filepath.Join(h.dir, "swarms", rid, "nexum.db-wal")); stErr == nil && info.Size() != 0 {
				t.Fatalf("tree %d WAL not truncated: %d bytes", i, info.Size())
			}
		}
	}
	return totalVerified
}

func TestMultiTree3xSameCodebase(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLiteLayout, SQLiteLayoutPerTree)
	t.Setenv(EnvMaxLocalActive, "64")
	h := newFastHarness(t)
	wsDir := t.TempDir()
	wsURI := "file://" + wsDir

	var dirtyCalls atomic.Int32
	h.mgr.wsBus.SetDirtyPathsReader(func(context.Context, string) ([]string, bool, error) {
		dirtyCalls.Add(1)
		time.Sleep(40 * time.Millisecond)
		return []string{"shared/contract.go"}, false, nil
	})

	var locks []*swarmFixture
	for i := 0; i < 3; i++ {
		f := h.initSwarm(fmt.Sprintf("coord-lock-%d", i), fmt.Sprintf("Coord Tree %d", i), "shared repo test",
			func(r *InitSwarmRequest) { r.WorkspaceURIs = []string{wsURI} })
		f.spawn("w1", RoleWorker, "")
		f.task("edit_shared", "write contract", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"shared/contract.go"} })
		locks = append(locks, f)
	}
	locks[0].selfClaim("edit_shared", "w1")
	_, err := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: locks[1].id, CallerConvID: locks[1].conv("w1"), TaskName: "edit_shared"})
	wantErr(t, err)

	noErr(t, drop(h.mgr.WorkspaceNote(WorkspaceNoteRequest{
		CallerConvID: "coord-lock-0", WorkspaceURIs: []string{wsURI}, Kind: "contract", Title: "Shared ABI v1", Body: "frozen", Paths: []string{"shared/contract.go"},
	})), "WorkspaceNote")
	noErr(t, drop(h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		CallerConvID: "coord-lock-0", WorkspaceURIs: []string{wsURI}, To: locks[1].id, Intent: "fyi", Text: "releasing shared/contract.go shortly", Paths: []string{"shared/contract.go"},
	})), "WorkspaceMessage")
	readRes, err := h.mgr.WorkspaceRead(WorkspaceReadRequest{CallerConvID: "coord-lock-1", WorkspaceURIs: []string{wsURI}, UnreadOnly: true})
	noErr(t, err, "WorkspaceRead")
	wantTrue(t, len(readRes.Events) >= 2, "expected >=2 workspace events, got %d", len(readRes.Events))
	noErr(t, drop(h.mgr.PutBlackboardEntry(h.ctx, PutBlackboardRequest{
		SwarmID: locks[0].id, CallerConvID: locks[0].conv("w1"), Kind: BlackboardKindContract, Domain: "abi", Title: "v1-schema", Body: "ok",
	})), "PutBlackboardEntry")
	bbEntries, err := h.mgr.QueryBlackboard(QueryBlackboardRequest{
		SwarmID: locks[1].id, CallerConvID: locks[1].conv("w1"), IncludeWorkspacePeers: true,
	})
	noErr(t, err, "QueryBlackboard")
	wantTrue(t, len(bbEntries) > 0, "expected peer blackboard entry visible across root trees")

	var swg sync.WaitGroup
	for i := 0; i < 12; i++ {
		swg.Add(1)
		go func(idx int) {
			defer swg.Done()
			if _, sErr := h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WorkspaceURIs: []string{wsURI}, CallerConvID: fmt.Sprintf("coord-lock-%d", idx%3)}); sErr != nil {
				t.Errorf("WorkspaceStatus: %v", sErr)
			}
		}(i)
	}
	swg.Wait()
	wantEq(t, dirtyCalls.Load(), int32(1), "DirtyPaths singleflight")
	for _, f := range locks {
		f.finish(SwarmStatusCancelled, true)
	}

	var wg sync.WaitGroup
	roots := make([]string, 3)
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			roots[idx] = buildAndSettleTree20(t, h, idx, wsURI, fmt.Sprintf("trees/t%02d/c.go", idx), nil)
		}(i)
	}
	wg.Wait()

	sb := h.sqlBackend()
	wantTrue(t, sb.OpenHandleCount() <= 3, "expected <=3 open SQLite handles, got %d", sb.OpenHandleCount())
	totalVerified := verifyTrees(t, h, roots, true)
	wantEq(t, totalVerified, 60, "totalVerified")
	wantEq(t, sb.OpenHandleCount(), 0, "OpenHandleCount after close")
}

func TestMultiTree10xSingleHost(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLiteLayout, SQLiteLayoutPerTree)
	t.Setenv(EnvMaxLocalActive, "128")
	h := newFastHarness(t)
	wsDir := t.TempDir()
	wsURI := "file://" + wsDir

	const numTrees = 10
	sb := h.sqlBackend()
	var peakHandles atomic.Int32
	recordPeak := func() {
		cur := int32(sb.OpenHandleCount())
		for prev := peakHandles.Load(); cur > prev && !peakHandles.CompareAndSwap(prev, cur); prev = peakHandles.Load() {
		}
	}

	start := time.Now()
	roots := make([]string, numTrees)
	var wg sync.WaitGroup
	for i := 0; i < numTrees; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			roots[idx] = buildAndSettleTree20(t, h, idx, wsURI, fmt.Sprintf("trees/t%02d/c.go", idx), recordPeak)
		}(i)
	}
	wg.Wait()

	hook := h.mgr.BuildWorkspaceContextForHook("coord-tree-00", "", []string{wsDir}, "session-start", 1)
	wantContains(t, hook, "peers=9>", "hook peers collapsed")
	wantTrue(t, peakHandles.Load() <= numTrees, "expected peak handles <= %d, got %d", numTrees, peakHandles.Load())

	totalVerified := verifyTrees(t, h, roots, false)
	wantEq(t, totalVerified, 200, "totalVerified")
	wantEq(t, sb.OpenHandleCount(), 0, "OpenHandleCount")
	wantEq(t, h.mgr.localActive.Count(), 0, "localActive")
	t.Logf("10x single-host stress passed: %d swarms (10 trees x 20, max depth 6), peak_sqlite_handles=%d, elapsed=%v",
		totalVerified, peakHandles.Load(), time.Since(start).Round(time.Millisecond))
}
