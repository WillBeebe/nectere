package swarm

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestNC4_BoardCacheLRU512_And_IndexedSQLRouting_StorageAmp(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	h := newTestHarness(t)
	f := h.initSwarm("conv-nc4-board-coord", "NC4 Board LRU & Storage Amp",
		"Verify 512-entry boardCache LRU, QueryBoardWithLease routing, and <=8x storage amplification")

	const totalPosts = 720
	var logicalPayloadBytes int64
	for i := 1; i <= totalPosts; i++ {
		ch, intent := "general", BoardIntentFYI
		if i%25 == 0 {
			ch, intent = "contracts", BoardIntentContract
		}
		entry := f.post(RoleCoordinator, fmt.Sprintf("nc4-board-entry-%04d: deterministic payload", i), func(r *PostBoardRequest) {
			r.Channel, r.Intent, r.Silent = ch, intent, true
		})
		logicalPayloadBytes += int64(len(entry.Text) + len(entry.Channel) + len(entry.Intent) + 64)
	}

	live := f.live()
	live.mu.RLock()
	cacheLen, headSeq := len(live.boardCache), live.aggregate.BoardSeq()
	var cacheFirst, cacheLast uint64
	if cacheLen > 0 {
		cacheFirst, cacheLast = live.boardCache[0].Seq, live.boardCache[cacheLen-1].Seq
	}
	live.mu.RUnlock()

	wantEq(t, MaxBoardCacheEntries, 512, "MaxBoardCacheEntries")
	wantEq(t, cacheLen, MaxBoardCacheEntries, "boardCache len")
	wantFirst := headSeq - uint64(MaxBoardCacheEntries) + 1
	wantTrue(t, cacheFirst == wantFirst && cacheLast == headSeq, "window [%d..%d] != [%d..%d]", cacheFirst, cacheLast, wantFirst, headSeq)

	tailRes, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, Limit: 40, Format: "full"})
	noErr(t, err, "tail")
	wantTrue(t, len(tailRes.Entries) == 40 && tailRes.Entries[0].Seq == headSeq-39 && tailRes.Entries[39].Seq == headSeq && tailRes.TotalMatching == int(headSeq), "tailRes=%+v", tailRes)

	deepRes, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, SinceSeq: 10, SinceSeqExplicit: true, Limit: 25, Format: "full"})
	noErr(t, err, "deep")
	wantTrue(t, len(deepRes.Entries) == 25 && deepRes.Entries[0].Seq == 11 && deepRes.Entries[24].Seq == 35 &&
		deepRes.TotalMatching == int(headSeq)-10 && deepRes.Truncated && deepRes.HasMore, "deepRes=%+v", deepRes)

	filtRes, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID: f.id, Channel: "contracts", Intent: BoardIntentContract,
		UnreadOnly: boolPtr(false), Tail: boolPtr(false), SinceSeqExplicit: true, Limit: 10, Format: "full",
	})
	noErr(t, err, "filtered")
	wantEq(t, len(filtRes.Entries), 10, "filt len")
	wantTrue(t, filtRes.TotalMatching == totalPosts/25 && filtRes.Truncated, "filt meta: %+v", filtRes)
	for _, e := range filtRes.Entries {
		wantTrue(t, entryChannel(e) == "contracts" && entryIntent(e) == BoardIntentContract, "bad filtered entry: %+v", e)
	}

	mgr2 := h.reopen()
	live2, err := mgr2.getLiveShallow(f.id)
	noErr(t, err, "getLiveShallow reopen")
	live2.mu.Lock()
	reloaded, err := live2.readBoardLocked()
	live2.mu.Unlock()
	noErr(t, err, "readBoardLocked reopen")
	wantEq(t, len(reloaded), MaxBoardCacheEntries, "reopened boardCache")

	mgr2.Close()
	var diskBytes int64
	for _, fname := range []string{"nexum.db", "nexum.db-wal", "nexum.db-shm"} {
		if fi, sErr := os.Stat(filepath.Join(h.dir, "swarms", f.id, fname)); sErr == nil {
			diskBytes += fi.Size()
		}
	}
	wantTrue(t, diskBytes > 0 && logicalPayloadBytes > 0, "disk=%d logical=%d", diskBytes, logicalPayloadBytes)
	amp := float64(diskBytes) / float64(logicalPayloadBytes)
	t.Logf("storage amplification: disk=%d bytes, logical=%d bytes, ratio=%.2fx", diskBytes, logicalPayloadBytes, amp)
	wantTrue(t, amp <= 8.0, "storage amplification %.2fx exceeds 8.0x", amp)
}

func TestNC4_IdxDirtyOnlyConvMetaSync(t *testing.T) {
	h := newTestHarness(t)
	const numSwarms = 16
	swarmIDs, coordConvs := make([]string, numSwarms), make([]string, numSwarms)
	var f0 *swarmFixture
	for i := 0; i < numSwarms; i++ {
		cc := fmt.Sprintf("conv-idx-coord-%02d", i)
		fi := h.initSwarm(cc, fmt.Sprintf("IdxDirty Swarm %02d", i), "Test idxDirty-only conv sync")
		swarmIDs[i], coordConvs[i] = fi.id, cc
		if i == 0 {
			f0 = fi
		}
	}
	w0 := f0.spawn("w0", RoleWorker, "")
	h.mgr.syncActiveConvsIndex()

	// Deadlock probe: lock a clean swarm's mutex while mutating ONLY swarm 0.
	cleanLS, err := h.mgr.getLiveShallow(swarmIDs[5])
	noErr(t, err, "getLiveShallow clean")
	cleanLS.mu.Lock()
	lockedBefore := h.mgr.idxSyncLockedSwarms.Load()
	if _, err := h.mgr.PostBoard(PostBoardRequest{
		SwarmID: swarmIDs[0], CallerConvID: w0.ConversationID, Text: "Ping @coordinator on dirty swarm 0", Notify: []string{RoleCoordinator},
	}); err != nil {
		cleanLS.mu.Unlock()
		t.Fatalf("PostBoard dirty swarm 0: %v", err)
	}
	done := make(chan struct{})
	go func() {
		h.mgr.syncActiveConvsIndex()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		cleanLS.mu.Unlock()
		t.Fatal("syncActiveConvsIndex blocked trying to lock a clean swarm (expected idxDirty-only locking!)")
	}
	cleanLS.mu.Unlock()

	wantEq(t, h.mgr.idxSyncLockedSwarms.Load()-lockedBefore, int64(1), "idxSyncLockedSwarms delta")
	meta0, ok, err := activeconv.ReadConvMeta(h.dir, coordConvs[0])
	wantTrue(t, err == nil && ok && meta0.AnyUnread, "expected AnyUnread=true, ok=%v meta=%+v err=%v", ok, meta0, err)
}

func parkWaitingPathsTask(t *testing.T, mgr *Manager, sid, taskName, reason string) {
	t.Helper()
	ls, err := mgr.getLiveShallow(sid)
	noErr(t, err, "getLiveShallow "+sid)
	ls.mu.Lock()
	mutateTaskForTest(ls, taskName, func(task *TaskRecord) { task.Status = TaskStatusWaitingPaths })
	mutateTaskForTest(ls, taskName, func(task *TaskRecord) {
		task.PendingReclaim = &PendingReclaimSpec{
			Caller: RoleCoordinator, Assignee: "w1", Reason: reason, QueuedAt: time.Now().UTC(),
		}
	})
	ls.dirtySet.MarkAll()
	_ = ls.flushDirtyLocked()
	ls.mu.Unlock()
}

func mkNC4PathSwarm(h *testHarness, wsURI, label string, autoDispatch bool) *swarmFixture {
	h.t.Helper()
	f := h.initSwarm("conv-coord-"+label, label, "Path trie "+label, func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{wsURI}
		r.AutoDispatch = boolPtr(autoDispatch)
	})
	f.spawn("w1", RoleWorker, "", parked)
	return f
}

func holdNC4Path(f *swarmFixture, tn, path string) {
	f.t.Helper()
	f.task(tn, "hold "+path, func(r *CreateTaskRequest) { r.OwnedPaths = []string{path} })
	f.claim(tn, "w1")
}

func TestNC4_PathTrieTargetedAffectedSwarmsAndWaiterDrains(t *testing.T) {
	h := newTestHarness(t, withTiming(30*time.Millisecond, 10*time.Millisecond))
	wsURI := "file:///tmp/nc4-shared-workspace"
	fAlpha := mkNC4PathSwarm(h, wsURI, "alpha", false)
	fWaiter := mkNC4PathSwarm(h, wsURI, "waiter", false)
	fBeta := mkNC4PathSwarm(h, wsURI, "beta", false)
	fDisjoint := mkNC4PathSwarm(h, wsURI, "disjoint", false)

	holdNC4Path(fAlpha, "t_alpha", "pkg/alpha/core.go")
	holdNC4Path(fBeta, "t_beta", "pkg/beta/other.go")

	acqA, _, _, errA := h.mgr.pathIndex.ReclaimOrQueueWrite([]string{wsURI}, pathLeaseRequest{SwarmID: fWaiter.id, TaskName: "t_wait_alpha", Assignee: "w1", OwnedPaths: []string{"pkg/alpha"}})
	wantTrue(t, errA == nil && !acqA, "sWaiter queued: acq=%v err=%v", acqA, errA)
	acqB, _, _, errB := h.mgr.pathIndex.ReclaimOrQueueWrite([]string{wsURI}, pathLeaseRequest{SwarmID: fDisjoint.id, TaskName: "t_wait_beta", Assignee: "w1", OwnedPaths: []string{"pkg/beta/other.go"}})
	wantTrue(t, errB == nil && !acqB, "sDisjoint queued: acq=%v err=%v", acqB, errB)

	fWaiter.task("t_wait_alpha", "wait alpha", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/alpha"} })
	fDisjoint.task("t_wait_beta", "wait beta", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/beta/other.go"} })
	parkWaitingPathsTask(t, h.mgr, fWaiter.id, "t_wait_alpha", "waiting alpha")
	parkWaitingPathsTask(t, h.mgr, fDisjoint.id, "t_wait_beta", "waiting beta")

	affected := h.mgr.pathIndex.ReleaseTask(fAlpha.id, "t_alpha")
	wantTrue(t, slices.Equal(affected, []string{fWaiter.id}), "affected=%v", affected)

	disjointLS, err := h.mgr.getLiveShallow(fDisjoint.id)
	noErr(t, err, "disjoint")
	disjointLS.mu.Lock()
	drainDone := make(chan struct{})
	go func() { h.mgr.DrainWaitingPathsForSwarms(affected); close(drainDone) }()
	select {
	case <-drainDone:
	case <-time.After(3 * time.Second):
		disjointLS.mu.Unlock()
		t.Fatal("DrainWaitingPathsForSwarms blocked on disjoint swarm")
	}
	disjointLS.mu.Unlock()

	wantEq(t, fWaiter.state().Tasks["t_wait_alpha"].Status, TaskStatusActive, "waiter drained")
	wantEq(t, fDisjoint.state().Tasks["t_wait_beta"].Status, TaskStatusWaitingPaths, "disjoint still waiting")
}

func TestNC4_PathTrieReadBlockedWaitersAndRestartDrain(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	wsURI := "file:///tmp/nc4-read-blocked-ws"

	t.Run("MixedOwnedAndReadBlockedReclaimOrQueueWrite", func(t *testing.T) {
		h := newTestHarness(t)
		s1, s2, s3 := mkNC4PathSwarm(h, wsURI, "s1-holder", false), mkNC4PathSwarm(h, wsURI, "s2-mixed-waiter", false), mkNC4PathSwarm(h, wsURI, "s3-disjoint", false)
		holdNC4Path(s1, "t_hold_b", "pkg/b")

		s2.task("t_mixed", "own a read b", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/a"}; r.ReadPaths = []string{"pkg/b"} })
		acq, conf, _, err := h.mgr.pathIndex.ReclaimOrQueueWrite([]string{wsURI}, pathLeaseRequest{
			SwarmID: s2.id, TaskName: "t_mixed", Assignee: "w1", OwnedPaths: []string{"pkg/a"}, ReadPaths: []string{"pkg/b"},
		})
		wantTrue(t, err == nil && !acq && conf != nil, "blocked: acq=%v conf=%+v err=%v", acq, conf, err)
		parkWaitingPathsTask(t, h.mgr, s2.id, "t_mixed", "waiting on pkg/b read")

		holdNC4Path(s3, "t_hold_c", "pkg/c")
		_, _, _, _ = h.mgr.pathIndex.ReclaimOrQueueWrite([]string{wsURI}, pathLeaseRequest{SwarmID: s3.id, TaskName: "t_wait_c", Assignee: "w1", OwnedPaths: []string{"pkg/c"}})

		affected := h.mgr.pathIndex.ReleaseTask(s1.id, "t_hold_b")
		wantTrue(t, slices.Equal(affected, []string{s2.id}), "affected=%v", affected)
		h.mgr.DrainWaitingPathsForSwarms(affected)
		wantEq(t, s2.state().Tasks["t_mixed"].Status, TaskStatusActive, "s2 drained")
	})

	t.Run("ReadOnlyWaiterReclaimOrQueueWrite", func(t *testing.T) {
		h := newTestHarness(t)
		s1, s2 := mkNC4PathSwarm(h, wsURI, "s1-ro-holder", false), mkNC4PathSwarm(h, wsURI, "s2-ro-waiter", false)
		holdNC4Path(s1, "t_hold_b", "pkg/b")

		s2.task("t_ro", "read-only pkg/b", func(r *CreateTaskRequest) { r.ReadPaths = []string{"pkg/b"}; r.ReadOnly = true })
		acq, conf, _, err := h.mgr.pathIndex.ReclaimOrQueueWrite([]string{wsURI}, pathLeaseRequest{SwarmID: s2.id, TaskName: "t_ro", Assignee: "w1", ReadPaths: []string{"pkg/b"}})
		wantTrue(t, err == nil && !acq && conf != nil, "ro blocked: acq=%v conf=%+v err=%v", acq, conf, err)
		wantEq(t, h.mgr.pathIndex.PendingWriterCount(s2.id), 0, "ro must not create pendingWriters")
		parkWaitingPathsTask(t, h.mgr, s2.id, "t_ro", "read-only waiter")

		affected := h.mgr.pathIndex.ReleaseTask(s1.id, "t_hold_b")
		wantTrue(t, slices.Equal(affected, []string{s2.id}), "affected=%v", affected)
		h.mgr.DrainWaitingPathsForSwarms(affected)
		wantEq(t, s2.state().Tasks["t_ro"].Status, TaskStatusActive, "s2 ro drained")
	})

	t.Run("DaemonRestartRestoresMixedReadOnlyAndUnclaimedWaiters", func(t *testing.T) {
		h := newTestHarness(t)
		s1, s2, s3, s4, s5, s6 := mkNC4PathSwarm(h, wsURI, "r-s1-holder", false), mkNC4PathSwarm(h, wsURI, "r-s2-mixed", false), mkNC4PathSwarm(h, wsURI, "r-s3-ro", false), mkNC4PathSwarm(h, wsURI, "r-s4-autodisp", true), mkNC4PathSwarm(h, wsURI, "r-s5-disjoint", false), mkNC4PathSwarm(h, wsURI, "r-s6-hold-z", false)
		holdNC4Path(s1, "t_hold_b", "pkg/b")
		holdNC4Path(s6, "t_hold_z", "pkg/z")

		s2.task("t_mixed_r", "own a read b", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/a"}; r.ReadPaths = []string{"pkg/b"} })
		parkWaitingPathsTask(t, h.mgr, s2.id, "t_mixed_r", "restart mixed")
		s3.task("t_ro_r", "read-only b", func(r *CreateTaskRequest) { r.ReadPaths = []string{"pkg/b"}; r.ReadOnly = true })
		parkWaitingPathsTask(t, h.mgr, s3.id, "t_ro_r", "restart ro")
		s4.task("t_auto_r", "autodispatch read b", func(r *CreateTaskRequest) { r.ReadPaths = []string{"pkg/b"}; r.ReadOnly = true })
		s5.task("t_disjoint_r", "disjoint z", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/z"} })
		parkWaitingPathsTask(t, h.mgr, s5.id, "t_disjoint_r", "restart z")

		mgr2 := h.reopen()
		affected := mgr2.pathIndex.ReleaseTask(s1.id, "t_hold_b")
		want := []string{s2.id, s3.id, s4.id}
		slices.Sort(want)
		wantTrue(t, slices.Equal(affected, want), "after restart affected=%v want %v", affected, want)
		mgr2.DrainWaitingPathsForSwarms(affected)

		for _, tc := range []struct{ sid, tn string }{{s2.id, "t_mixed_r"}, {s3.id, "t_ro_r"}, {s4.id, "t_auto_r"}} {
			waitFor(t, 2*time.Second, tc.sid+"/"+tc.tn+" active", func() bool {
				snap, ok := mgr2.GetSwarm(tc.sid)
				return ok && snap != nil && snap.Tasks[tc.tn].Status == TaskStatusActive
			})
		}
		wantEq(t, s5.bind(mgr2).state().Tasks["t_disjoint_r"].Status, TaskStatusWaitingPaths, "s5 still waiting_paths")

		mgr2.pathIndex.ReleaseTask(s5.id, "t_disjoint_r")
		_ = mgr2.pathIndex.ReleaseTask(s6.id, "t_hold_z")
		mgr2.triggerDeferredDispatches(h.ctx)
		waitFor(t, 2*time.Second, "backstop drains s5/t_disjoint_r", func() bool {
			snap, ok := mgr2.GetSwarm(s5.id)
			return ok && snap != nil && snap.Tasks["t_disjoint_r"].Status == TaskStatusActive
		})
	})
}

func TestNC4_SQLBlackboardIndexedWhereAndExplainQueryPlan(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	h := newTestHarness(t)
	f := h.initSwarm("conv-nc4-bb-coord", "NC4 Blackboard SQL WHERE", "Verify pushed SQLite WHERE filters and index usage")
	live, err := h.mgr.getLiveShallow(f.id)
	noErr(t, err, "getLiveShallow")
	bb, err := live.getOrInitBlackboard()
	noErr(t, err, "getOrInitBlackboard")

	for i := 0; i < 60; i++ {
		domain, kind, status, files := "general", BlackboardKindFinding, BlackboardStatusOpen, []string{fmt.Sprintf("internal/other/file_%d.go", i)}
		if i%5 == 0 {
			domain, kind, files = "storage", BlackboardKindContract, []string{fmt.Sprintf("internal/swarm/sql_%d.go", i)}
		}
		if i%10 == 0 {
			status = BlackboardStatusConfirmed
		}
		noErr(t, drop(bb.Put(BlackboardEntry{
			ID: fmt.Sprintf("bb-nc4-%03d", i), Kind: kind, Domain: domain, Status: status,
			Files: files, Title: fmt.Sprintf("Entry %d", i), Body: "body", Author: RoleCoordinator,
		})), "bb.Put")
	}

	res, err := bb.Query(BlackboardQuery{
		Domain: "storage", Kind: BlackboardKindContract, Status: BlackboardStatusConfirmed, FilePrefix: "internal/swarm/sql_", Limit: 3,
	})
	noErr(t, err, "bb.Query")
	wantEq(t, len(res), 3, "bb.Query len")
	for _, e := range res {
		wantTrue(t, e.Domain == "storage" && e.Kind == BlackboardKindContract && e.Status == BlackboardStatusConfirmed, "entry=%+v", e)
	}

	lease, err := live.sqlState.acquireLease()
	noErr(t, err, "acquireLease")
	defer func() { _ = lease.Release() }()
	lo, hi, _ := prefixByteRange("internal/swarm/sql_")
	rows, err := lease.ReadDB().QueryContext(h.ctx,
		`EXPLAIN QUERY PLAN SELECT entry_json FROM blackboard_entries WHERE blackboard_entries.swarm_id = ? AND blackboard_entries.domain = ? AND blackboard_entries.kind = ? AND blackboard_entries.status = ? AND EXISTS (SELECT 1 FROM blackboard_files bf WHERE bf.swarm_id = blackboard_entries.swarm_id AND bf.seq = blackboard_entries.seq AND bf.file >= ? AND bf.file < ?) ORDER BY blackboard_entries.seq ASC LIMIT 3`,
		f.id, "storage", BlackboardKindContract, BlackboardStatusConfirmed, lo, hi,
	)
	noErr(t, err, "EXPLAIN QUERY PLAN")
	defer func() { _ = rows.Close() }()
	var planLines []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		noErr(t, rows.Scan(&id, &parent, &notused, &detail), "scan plan")
		planLines = append(planLines, detail)
	}
	planText := strings.Join(planLines, " | ")
	wantContains(t, planText, "idx_bb_domain_kind", "EXPLAIN QUERY PLAN")
	wantContains(t, planText, "blackboard_files", "EXPLAIN QUERY PLAN")
}

func TestNC4_GzipTranscripts_And_SQLitePageCacheAccounting(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	h := newTestHarness(t, withBrainDir())
	f := h.initSwarm("conv-nc4-gz-coord", "NC4 Gzip & PageCache", "Verify .jsonl.gz archival, transparent reader, and SQLite page cache accounting")
	w1 := f.spawn("w1", RoleWorker, "")

	rawTranscript := strings.Repeat(`{"step":1,"msg":"nc4 gzip transcript payload line with repetitive jsonl keys"}`+"\n", 100)
	writeTestFile(t, filepath.Join(h.brainDir, w1.ConversationID, ".system_generated", "logs", "transcript.jsonl"), rawTranscript)
	kRes, err := h.mgr.KillMember(h.ctx, f.id, f.coordConv, "w1", true)
	noErr(t, err, "KillMember")
	wantTrue(t, strings.HasSuffix(kRes.ArchivedTranscript, ".jsonl.gz"), "archive=%q", kRes.ArchivedTranscript)
	gzStat, err := os.Stat(kRes.ArchivedTranscript)
	noErr(t, err, "stat gz")
	wantTrue(t, gzStat.Size() < int64(len(rawTranscript)), "gz %d >= raw %d", gzStat.Size(), len(rawTranscript))
	gotBytes, gotPath, err := h.mgr.ReadArchivedTranscript(f.id, "w1")
	wantTrue(t, err == nil && gotPath == kRes.ArchivedTranscript && string(gotBytes) == rawTranscript, "ReadArchivedTranscript err=%v", err)

	legacyPath := filepath.Join(h.dir, "swarms", f.id, "transcripts", "legacy.jsonl")
	legacyBody := `{"step":1,"msg":"legacy uncompressed"}` + "\n"
	writeTestFile(t, legacyPath, legacyBody)
	legacyRaw, err := ReadTranscriptFile(legacyPath)
	noErr(t, err, "ReadTranscriptFile")
	wantEq(t, string(legacyRaw), legacyBody, "legacy direct")
	gotLegacy2, _, err := h.mgr.ReadArchivedTranscript(f.id, "legacy")
	noErr(t, err, "ReadArchivedTranscript legacy")
	wantEq(t, string(gotLegacy2), legacyBody, "legacy archive")

	bothJSONL := filepath.Join(h.dir, "swarms", f.id, "transcripts", "both.jsonl")
	bothBody := `{"step":1,"src":"plain"}` + "\n"
	writeTestFile(t, bothJSONL, bothBody)
	writeTestFile(t, bothJSONL+".gz", "not-gzip-if-mistakenly-opened")
	bothRaw, err := ReadTranscriptFile(bothJSONL)
	noErr(t, err, "ReadTranscriptFile both")
	wantEq(t, string(bothRaw), bothBody, "prefer exact path")

	for i := 0; i < 40; i++ {
		f.post(RoleCoordinator, strings.Repeat(fmt.Sprintf("page-cache-fill-%02d-", i), 40), func(r *PostBoardRequest) { r.Silent = true })
	}
	st := h.mgr.SwarmCacheStats(f.id)
	wantTrue(t, st.SQLitePageCacheBytes > 0 && st.SQLiteCacheCapBytes > 0 && st.SQLiteOpenConns > 0, "stats=%+v", st)
	wantEq(t, st.CombinedCacheBytes, st.Total.CacheBytes+st.SQLitePageCacheBytes, "CombinedCacheBytes")
	_, sqlBefore, combBefore := h.mgr.DaemonCacheStats()
	wantTrue(t, sqlBefore > 0 && combBefore > 0, "DaemonCacheStats sql=%d comb=%d", sqlBefore, combBefore)
	h.mgr.storeRegistry.SetCachePolicy(h.mgr.storeRegistry.PerSwarmCacheBytes(), st.Total.CacheBytes+(st.SQLitePageCacheBytes/4), nil)
	h.mgr.storeRegistry.Rebalance()
	stAfter := h.mgr.SwarmCacheStats(f.id)
	wantTrue(t, stAfter.SQLiteCacheCapBytes < st.SQLiteCacheCapBytes, "expected trim: %d -> %d", st.SQLiteCacheCapBytes, stAfter.SQLiteCacheCapBytes)
}

func TestNC4_TournamentEliminatedPruneExemptFromBreaker(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 13, 0, 0, 0, time.UTC)
	h := newFastHarness(t, withStoppedPromptSupervisor(), withClock(t0))
	f := h.initSwarm("conv-tourn-root", "Tournament Root", "Verify tournament_eliminated exemption",
		func(r *InitSwarmRequest) {
			r.Recursion = &RecursionPolicy{MaxChildrenPerNode: 50, AllowParallelBranch: true}
		})
	w1 := f.spawn("w1", RoleWorker, "")
	f.task("t_tourn", "race branches", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"r/**"} })
	f.claim("t_tourn", "w1")

	for i := 0; i < RunawayChildFailThreshold+5; i++ {
		ch := f.sprout("w1", "t_tourn", fmt.Sprintf("Tournament Branch %d", i))
		disp, reason := PruneDispositionTournamentEliminated, "lost tournament race"
		if i%2 == 1 {
			disp, reason = "", PruneDispositionTournamentEliminated
		}
		pruned, err := h.mgr.PruneChildSwarmWithDisposition(h.ctx, f.coordConv, ch.id, reason, disp, true)
		noErr(t, err, "prune tournament")
		wantEq(t, pruned.PruneDisposition, PruneDispositionTournamentEliminated, "PruneDisposition")
	}

	extra := f.sprout("w1", "t_tourn", "Post-Tournament Branch")
	noErr(t, drop(h.mgr.PruneChildSwarmWithDisposition(h.ctx, f.coordConv, extra.id, "done", PruneDispositionTournamentEliminated, true)), "prune extra")
	found := slices.ContainsFunc(h.mgr.ListSwarmSummaries(), func(s SwarmSummary) bool {
		return s.SwarmID == extra.id && s.PruneDisposition == PruneDispositionTournamentEliminated
	})
	wantTrue(t, found, "expected %s with PruneDisposition in ListSwarmSummaries", extra.id)

	// Refill the normal child-spawn bucket after the tournament burst. Keep all
	// runaway outcomes at the same fake timestamp so the breaker window is exact.
	h.advance(time.Second)
	for i := 0; i < RunawayChildFailThreshold; i++ {
		ch := f.sprout("w1", "t_tourn", fmt.Sprintf("Runaway Branch %d", i))
		noErr(t, drop(h.mgr.PruneChildSwarm(h.ctx, f.coordConv, ch.id, "crashed", true)), "prune runaway")
	}
	_, bErr := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title: "Breaker Tripped", GoalPurpose: "must fail", CoordinatorConvID: w1.ConversationID, ParentSwarmID: f.id, ParentTaskName: "t_tourn",
	})
	wantErr(t, bErr, "runaway-branch breaker")
}

func TestNC4_RecursivePreFinishUnsettledLeafBarrier(t *testing.T) {
	h := newTestHarness(t)
	root := h.initSwarm("conv-leaf-root", "Root Barrier", "Test recursive unsettled-leaf barrier",
		func(r *InitSwarmRequest) {
			r.Recursion = &RecursionPolicy{MaxDepth: 4, MaxChildrenPerNode: 5, AllowParallelBranch: true}
		})
	root.spawn("vr", RoleVerifier, "", parked)
	root.spawn("wr", RoleWorker, "")
	root.task("t_root", "delegate", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"a/**"} })
	root.claim("t_root", "wr")

	child := root.sprout("wr", "t_root", "Child Barrier")
	child.spawn("vc", RoleVerifier, "", parked)
	wChild := child.spawn("wc", RoleWorker, "")
	child.task("t_child", "delegate leaf", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"a/sub/**"} })
	child.claim("t_child", "wc")

	grand := child.sprout("wc", "t_child", "Grandchild Leaf")
	wGrand := grand.spawn("wg", RoleWorker, "")
	grand.spawn("vg", RoleVerifier, "", parked)
	grand.task("t_leaf", "leaf work", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"a/sub/leaf.go"}; r.Witnesses = []string{"vg"} })

	child.resolve("t_child", "incomplete", "settled parent slot")
	root.resolve("t_root", "incomplete", "settled root slot")

	for _, phase := range []string{"unclaimed", "active", "reported"} {
		if phase == "active" {
			grand.claim("t_leaf", "wg")
		} else if phase == "reported" {
			grand.report("wg", "t_leaf", "leaf out")
		}
		_, fErr := h.mgr.FinishSwarmWithCascade(h.ctx, root.id, root.coordConv, SwarmStatusCompleted, true, true)
		wantErr(t, fErr, fmt.Sprintf("%s/t_leaf (%s)", grand.id, phase))
		wantEq(t, grand.state().Status, SwarmStatusActive, "grand untouched "+phase)
		wantEq(t, root.state().Status, SwarmStatusActive, "root untouched "+phase)
	}

	grand.review("vg", "t_leaf", false, "ok")
	grand.resolve("t_leaf", "accept", "ok")
	grand.openAccord("g_leaf_open", "Unsettled leaf accord", []string{wGrand.Name}, []AccordOptionSpec{{ID: "opt1", Title: "Opt 1"}})
	_ = wChild
	_, aErr := h.mgr.FinishSwarmWithCascade(h.ctx, root.id, root.coordConv, SwarmStatusCompleted, true, true)
	wantErr(t, aErr, grand.id+"/g_leaf_open")

	finForced, err := h.mgr.FinishSwarmWithForce(h.ctx, root.id, root.coordConv, SwarmStatusCompleted, true, true, true)
	noErr(t, err, "FinishSwarmWithForce")
	wantEq(t, finForced.Status, SwarmStatusCompleted, "forced status")
	wantTrue(t, grand.state().Status != SwarmStatusActive, "grandchild cascaded on forced finish")

	rootC := h.initSwarm("conv-rc", "Root Cancel", "cancel")
	rootC.spawn("w1", RoleWorker, "")
	rootC.task("tr", "p", roTask)
	rootC.claim("tr", "w1")
	childC := rootC.sprout("w1", "tr", "Child Cancel")
	childC.task("tc_open", "p", roTask)
	finCancel, err := h.mgr.FinishSwarmWithCascade(h.ctx, rootC.id, rootC.coordConv, SwarmStatusCancelled, true, true)
	noErr(t, err, "cancel")
	wantEq(t, finCancel.Status, SwarmStatusCancelled, "cancelled status")
	wantTrue(t, childC.state().Status != SwarmStatusActive, "childC cascaded on cancel")
	_ = nex.AccordPhaseOpen
}
