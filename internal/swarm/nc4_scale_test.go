package swarm

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestNC4_BoardCacheLRU512_And_IndexedSQLRouting_StorageAmp(t *testing.T) {
	ctx := context.Background()
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	coordConv := "conv-nc4-board-coord"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "NC4 Board LRU & Storage Amp",
		GoalPurpose:       "Verify 512-entry boardCache LRU, QueryBoardWithLease routing, and <=8x storage amplification",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID
	live, err := mgr.getLiveShallow(sid)
	if err != nil {
		t.Fatalf("getLiveShallow: %v", err)
	}

	const totalPosts = 720
	var logicalPayloadBytes int64
	for i := 1; i <= totalPosts; i++ {
		channel := "general"
		intent := BoardIntentFYI
		if i%25 == 0 {
			channel = "contracts"
			intent = BoardIntentContract
		}
		text := fmt.Sprintf("nc4-board-entry-%04d: deterministic payload for LRU and storage amplification verification", i)
		entry, pErr := mgr.PostBoard(PostBoardRequest{
			SwarmID:      sid,
			CallerConvID: coordConv,
			Channel:      channel,
			Intent:       intent,
			Silent:       true,
			Text:         text,
		})
		if pErr != nil {
			t.Fatalf("PostBoard(%d): %v", i, pErr)
		}
		logicalPayloadBytes += int64(len(entry.Text) + len(entry.Channel) + len(entry.Intent) + 64)
	}

	// 1. In-memory ls.boardCache MUST be strictly capped to MaxBoardCacheEntries (512) holding the latest tail!
	live.mu.RLock()
	cacheLen := len(live.boardCache)
	headSeq := live.state.BoardSeq
	var cacheFirstSeq, cacheLastSeq uint64
	if cacheLen > 0 {
		cacheFirstSeq = live.boardCache[0].Seq
		cacheLastSeq = live.boardCache[cacheLen-1].Seq
	}
	live.mu.RUnlock()

	if MaxBoardCacheEntries != 512 {
		t.Fatalf("expected MaxBoardCacheEntries == 512, got %d", MaxBoardCacheEntries)
	}
	if cacheLen != MaxBoardCacheEntries {
		t.Fatalf("expected boardCache len == %d, got %d (headSeq=%d)", MaxBoardCacheEntries, cacheLen, headSeq)
	}
	wantFirst := headSeq - uint64(MaxBoardCacheEntries) + 1
	if cacheFirstSeq != wantFirst || cacheLastSeq != headSeq {
		t.Fatalf("unexpected boardCache window [%d..%d], want [%d..%d]", cacheFirstSeq, cacheLastSeq, wantFirst, headSeq)
	}

	// 2. Tail read (limit=40 <= 512) and recent forward read (sinceSeq=headSeq-20 >= cacheFirstSeq-1) match head.
	tailRes, err := mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID: sid, Limit: 40, Format: "full",
	})
	if err != nil {
		t.Fatalf("ReadBoardWithOptions(tail): %v", err)
	}
	if len(tailRes.Entries) != 40 || tailRes.Entries[0].Seq != headSeq-39 || tailRes.Entries[39].Seq != headSeq || tailRes.TotalMatching != int(headSeq) {
		t.Fatalf("unexpected tailRes: len=%d first=%d last=%d total=%d head=%d",
			len(tailRes.Entries), tailRes.Entries[0].Seq, tailRes.Entries[len(tailRes.Entries)-1].Seq, tailRes.TotalMatching, headSeq)
	}

	// 3. Deep forward query (sinceSeq=10 < cacheFirstSeq-1) routes to indexed sqlStateStore.QueryBoardWithLease!
	deepRes, err := mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID:          sid,
		SinceSeq:         10,
		SinceSeqExplicit: true,
		Limit:            25,
		Format:           "full",
	})
	if err != nil {
		t.Fatalf("ReadBoardWithOptions(deep forward): %v", err)
	}
	if len(deepRes.Entries) != 25 || deepRes.Entries[0].Seq != 11 || deepRes.Entries[24].Seq != 35 {
		t.Fatalf("unexpected deepRes entries: len=%d first=%d last=%d",
			len(deepRes.Entries), deepRes.Entries[0].Seq, deepRes.Entries[len(deepRes.Entries)-1].Seq)
	}
	if deepRes.TotalMatching != int(headSeq)-10 || !deepRes.Truncated || !deepRes.HasMore {
		t.Fatalf("unexpected deepRes pagination meta: %+v", deepRes)
	}

	// 4. Filtered query across >512 entries routes to indexed sqlStateStore.QueryBoardWithLease!
	unreadFalse := false
	tailFalse := false
	filtRes, err := mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID:          sid,
		Channel:          "contracts",
		Intent:           BoardIntentContract,
		UnreadOnly:       &unreadFalse,
		Tail:             &tailFalse,
		SinceSeqExplicit: true,
		Limit:            10,
		Format:           "full",
	})
	if err != nil {
		t.Fatalf("ReadBoardWithOptions(filtered): %v", err)
	}
	wantContractsTotal := totalPosts / 25
	if len(filtRes.Entries) != 10 || filtRes.TotalMatching != wantContractsTotal || !filtRes.Truncated {
		t.Fatalf("unexpected filtered board result: len=%d total=%d wantTotal=%d truncated=%v",
			len(filtRes.Entries), filtRes.TotalMatching, wantContractsTotal, filtRes.Truncated)
	}
	for _, e := range filtRes.Entries {
		if entryChannel(e) != "contracts" || entryIntent(e) != BoardIntentContract {
			t.Fatalf("filtered entry did not match channel/intent: %+v", e)
		}
	}

	// 5. Restart reload hydrates at most MaxBoardCacheEntries (512) into boardCache.
	mgr.Close()
	mgr2, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager reopen: %v", err)
	}
	defer mgr2.Close()
	live2, err := mgr2.getLiveShallow(sid)
	if err != nil {
		t.Fatalf("getLiveShallow reopen: %v", err)
	}
	live2.mu.Lock()
	reloaded, err := live2.readBoardLocked()
	live2.mu.Unlock()
	if err != nil {
		t.Fatalf("readBoardLocked reopen: %v", err)
	}
	if len(reloaded) != MaxBoardCacheEntries {
		t.Fatalf("expected reopened readBoardLocked capped at %d, got %d", MaxBoardCacheEntries, len(reloaded))
	}

	// 6. Storage amplification <= 8x check on nexum.db (+ WAL/SHM if present) after Close().
	mgr2.Close()
	var diskBytes int64
	for _, fname := range []string{"nexum.db", "nexum.db-wal", "nexum.db-shm"} {
		if fi, sErr := os.Stat(filepath.Join(dir, "swarms", sid, fname)); sErr == nil {
			diskBytes += fi.Size()
		}
	}
	if diskBytes <= 0 || logicalPayloadBytes <= 0 {
		t.Fatalf("expected positive diskBytes=%d and logicalPayloadBytes=%d", diskBytes, logicalPayloadBytes)
	}
	amp := float64(diskBytes) / float64(logicalPayloadBytes)
	t.Logf("storage amplification: disk=%d bytes, logical=%d bytes, ratio=%.2fx", diskBytes, logicalPayloadBytes, amp)
	if amp > 8.0 {
		t.Fatalf("storage amplification %.2fx exceeds 8.0x ceiling (disk=%d, logical=%d)", amp, diskBytes, logicalPayloadBytes)
	}
}

func TestNC4_IdxDirtyOnlyConvMetaSync(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	const numSwarms = 16
	swarmIDs := make([]string, numSwarms)
	coordConvs := make([]string, numSwarms)
	for i := 0; i < numSwarms; i++ {
		cc := fmt.Sprintf("conv-idx-coord-%02d", i)
		snap, sErr := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             fmt.Sprintf("IdxDirty Swarm %02d", i),
			GoalPurpose:       "Test idxDirty-only conv sync",
			CoordinatorConvID: cc,
		})
		if sErr != nil {
			t.Fatalf("InitSwarm(%d): %v", i, sErr)
		}
		swarmIDs[i] = snap.SwarmID
		coordConvs[i] = cc
	}
	// Spawn a worker in swarm 0 so posting to @coordinator advances coordinator's RelevantBoardSeq.
	w0, wErr := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: swarmIDs[0], CallerConvID: coordConvs[0], Name: "w0", Role: RoleWorker, Brief: "worker 0",
	})
	if wErr != nil {
		t.Fatalf("SpawnMember(w0): %v", wErr)
	}
	// Settle initial shards so every swarm has idxDirty=false.
	mgr.syncActiveConvsIndex()

	// Lock a clean swarm's mutex on this test goroutine while mutating ONLY swarm 0!
	// If collectActiveConvMetas touches any clean swarm's ls.mu, this test deadlocks/panics!
	cleanLS, err := mgr.getLiveShallow(swarmIDs[5])
	if err != nil {
		t.Fatalf("getLiveShallow clean: %v", err)
	}
	cleanLS.mu.Lock()
	lockedBefore := mgr.idxSyncLockedSwarms.Load()

	// Mutate ONLY swarm 0 (sets idxDirty=true on swarm 0 alone).
	if _, err := mgr.PostBoard(PostBoardRequest{
		SwarmID:      swarmIDs[0],
		CallerConvID: w0.ConversationID,
		Text:         "Ping @coordinator on dirty swarm 0",
		Notify:       []string{RoleCoordinator},
	}); err != nil {
		cleanLS.mu.Unlock()
		t.Fatalf("PostBoard dirty swarm 0: %v", err)
	}

	done := make(chan struct{})
	go func() {
		mgr.syncActiveConvsIndex()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		cleanLS.mu.Unlock()
		t.Fatal("syncActiveConvsIndex blocked trying to lock a clean swarm (expected idxDirty-only locking!)")
	}
	cleanLS.mu.Unlock()

	lockedDelta := mgr.idxSyncLockedSwarms.Load() - lockedBefore
	if lockedDelta != 1 {
		t.Fatalf("expected collectActiveConvMetas to lock strictly 1 idxDirty swarm, locked %d", lockedDelta)
	}

	meta0, ok, err := activeconv.ReadConvMeta(dir, coordConvs[0])
	if err != nil || !ok || !meta0.AnyUnread {
		t.Fatalf("expected dirty swarm 0 shard updated with AnyUnread=true, ok=%v meta=%+v err=%v", ok, meta0, err)
	}
}

func TestNC4_PathTrieTargetedAffectedSwarmsAndWaiterDrains(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(30*time.Millisecond, 10*time.Millisecond)

	wsURI := "file:///tmp/nc4-shared-workspace"

	// Create 3 swarms sharing wsURI:
	// - sHolder holds pkg/alpha/core.go
	// - sWaiter waits in TaskStatusWaitingPaths on pkg/alpha/core.go
	// - sDisjoint waits in TaskStatusWaitingPaths on pkg/beta/other.go (held by sBetaHolder)
	mkSwarm := func(label string, autoDispatch bool) (string, string, string) {
		cc := "conv-coord-" + label
		ad := autoDispatch
		snap, sErr := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             label,
			GoalPurpose:       "Path trie targeted drain " + label,
			CoordinatorConvID: cc,
			WorkspaceURIs:     []string{wsURI},
			AutoDispatch:      &ad,
		})
		if sErr != nil {
			t.Fatalf("InitSwarm(%s): %v", label, sErr)
		}
		w, wErr := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: cc, Name: "w1", Role: RoleWorker, Brief: "worker", StartParked: true,
		})
		if wErr != nil {
			t.Fatalf("SpawnMember(%s): %v", label, wErr)
		}
		return snap.SwarmID, cc, w.ConversationID
	}

	sAlpha, ccAlpha, _ := mkSwarm("alpha", false)
	sWaiter, ccWaiter, _ := mkSwarm("waiter", false)
	sBeta, ccBeta, _ := mkSwarm("beta", false)
	sDisjoint, ccDisjoint, _ := mkSwarm("disjoint", false)

	// Hold pkg/alpha/core.go in sAlpha and pkg/beta/other.go in sBeta.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sAlpha, CallerConvID: ccAlpha, Name: "t_alpha", Purpose: "hold alpha", OwnedPaths: []string{"pkg/alpha/core.go"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sAlpha, CallerConvID: ccAlpha, TaskName: "t_alpha", Assignee: "w1",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sBeta, CallerConvID: ccBeta, Name: "t_beta", Purpose: "hold beta", OwnedPaths: []string{"pkg/beta/other.go"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sBeta, CallerConvID: ccBeta, TaskName: "t_beta", Assignee: "w1",
	}); err != nil {
		t.Fatal(err)
	}

	// Register pendingWriters on pkg/alpha (overlapping sAlpha) and pkg/beta/other.go (disjoint from sAlpha).
	acqAlpha, _, _, err := mgr.pathIndex.ReclaimOrQueueWrite([]string{wsURI}, pathLeaseRequest{
		SwarmID: sWaiter, TaskName: "t_wait_alpha", Assignee: "w1", OwnedPaths: []string{"pkg/alpha"},
	})
	if err != nil || acqAlpha {
		t.Fatalf("expected sWaiter queued in pendingWriters, acq=%v err=%v", acqAlpha, err)
	}
	acqBeta, _, _, err := mgr.pathIndex.ReclaimOrQueueWrite([]string{wsURI}, pathLeaseRequest{
		SwarmID: sDisjoint, TaskName: "t_wait_beta", Assignee: "w1", OwnedPaths: []string{"pkg/beta/other.go"},
	})
	if err != nil || acqBeta {
		t.Fatalf("expected sDisjoint queued in pendingWriters, acq=%v err=%v", acqBeta, err)
	}

	// Also put a real TaskStatusWaitingPaths task in sWaiter and sDisjoint.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sWaiter, CallerConvID: ccWaiter, Name: "t_wait_alpha", Purpose: "wait alpha", OwnedPaths: []string{"pkg/alpha"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sDisjoint, CallerConvID: ccDisjoint, Name: "t_wait_beta", Purpose: "wait beta", OwnedPaths: []string{"pkg/beta/other.go"},
	}); err != nil {
		t.Fatal(err)
	}
	waiterLS, _ := mgr.getLiveShallow(sWaiter)
	waiterLS.mu.Lock()
	waiterLS.state.Tasks["t_wait_alpha"].Status = TaskStatusWaitingPaths
	waiterLS.state.Tasks["t_wait_alpha"].PendingReclaim = &PendingReclaimSpec{
		Caller: RoleCoordinator, Assignee: "w1", Reason: "waiting alpha", QueuedAt: time.Now().UTC(),
	}
	waiterLS.mu.Unlock()

	disjointLS, _ := mgr.getLiveShallow(sDisjoint)
	disjointLS.mu.Lock()
	disjointLS.state.Tasks["t_wait_beta"].Status = TaskStatusWaitingPaths
	disjointLS.state.Tasks["t_wait_beta"].PendingReclaim = &PendingReclaimSpec{
		Caller: RoleCoordinator, Assignee: "w1", Reason: "waiting beta", QueuedAt: time.Now().UTC(),
	}
	disjointLS.mu.Unlock()

	// Releasing sAlpha's pkg/alpha/core.go MUST return ONLY [sWaiter], NOT sDisjoint or sBeta or sAlpha!
	affected := mgr.pathIndex.ReleaseTask(sAlpha, "t_alpha")
	if !slices.Equal(affected, []string{sWaiter}) {
		t.Fatalf("expected ReleaseTask(pkg/alpha/core.go) affected=[%s], got %v", sWaiter, affected)
	}

	// Hold disjointLS.mu.Lock() while draining affected swarms to prove DrainWaitingPathsForSwarms
	// NEVER touches disjoint swarms when triggered by affectedSwarms!
	disjointLS.mu.Lock()
	drainDone := make(chan struct{})
	go func() {
		mgr.DrainWaitingPathsForSwarms(affected)
		close(drainDone)
	}()
	select {
	case <-drainDone:
	case <-time.After(3 * time.Second):
		disjointLS.mu.Unlock()
		t.Fatal("DrainWaitingPathsForSwarms blocked on disjoint swarm")
	}
	disjointLS.mu.Unlock()

	snapWaiter, _ := mgr.GetSwarm(sWaiter)
	if snapWaiter.Tasks["t_wait_alpha"].Status != TaskStatusActive {
		t.Fatalf("expected sWaiter t_wait_alpha drained to active, got %s", snapWaiter.Tasks["t_wait_alpha"].Status)
	}
	snapDisjoint, _ := mgr.GetSwarm(sDisjoint)
	if snapDisjoint.Tasks["t_wait_beta"].Status != TaskStatusWaitingPaths {
		t.Fatalf("expected sDisjoint t_wait_beta still waiting_paths, got %s", snapDisjoint.Tasks["t_wait_beta"].Status)
	}
}

func TestNC4_PathTrieReadBlockedWaitersAndRestartDrain(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	ctx := context.Background()
	wsURI := "file:///tmp/nc4-read-blocked-ws"

	mkSwarm := func(t *testing.T, mgr *Manager, label string, autoDispatch bool) (string, string) {
		t.Helper()
		cc := "conv-coord-" + label
		ad := autoDispatch
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             label,
			GoalPurpose:       "Read-blocked waiter test " + label,
			CoordinatorConvID: cc,
			WorkspaceURIs:     []string{wsURI},
			AutoDispatch:      &ad,
		})
		if err != nil {
			t.Fatalf("InitSwarm(%s): %v", label, err)
		}
		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: cc, Name: "w1", Role: RoleWorker, Brief: "worker", StartParked: true,
		}); err != nil {
			t.Fatalf("SpawnMember(%s): %v", label, err)
		}
		return snap.SwarmID, cc
	}

	t.Run("MixedOwnedAndReadBlockedReclaimOrQueueWrite", func(t *testing.T) {
		ls := newFakeSwarmLS()
		dir := t.TempDir()
		mgr, err := NewManager(ls, dir, dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		s1, cc1 := mkSwarm(t, mgr, "s1-holder", false)
		s2, cc2 := mkSwarm(t, mgr, "s2-mixed-waiter", false)
		s3, cc3 := mkSwarm(t, mgr, "s3-disjoint", false)

		// S1 holds write lease on pkg/b.
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: s1, CallerConvID: cc1, Name: "t_hold_b", Purpose: "hold pkg/b", OwnedPaths: []string{"pkg/b"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: s1, CallerConvID: cc1, TaskName: "t_hold_b", Assignee: "w1",
		}); err != nil {
			t.Fatal(err)
		}

		// S2 task owns pkg/a (uncontested) and reads pkg/b (blocked by S1).
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: s2, CallerConvID: cc2, Name: "t_mixed", Purpose: "own a read b",
			OwnedPaths: []string{"pkg/a"}, ReadPaths: []string{"pkg/b"},
		}); err != nil {
			t.Fatal(err)
		}
		acq, conf, _, err := mgr.pathIndex.ReclaimOrQueueWrite([]string{wsURI}, pathLeaseRequest{
			SwarmID: s2, TaskName: "t_mixed", Assignee: "w1",
			OwnedPaths: []string{"pkg/a"}, ReadPaths: []string{"pkg/b"},
		})
		if err != nil || acq || conf == nil {
			t.Fatalf("expected S2 blocked on pkg/b, acq=%v conf=%+v err=%v", acq, conf, err)
		}
		s2LS, _ := mgr.getLiveShallow(s2)
		s2LS.mu.Lock()
		s2LS.state.Tasks["t_mixed"].Status = TaskStatusWaitingPaths
		s2LS.state.Tasks["t_mixed"].PendingReclaim = &PendingReclaimSpec{
			Caller: RoleCoordinator, Assignee: "w1", Reason: "waiting on pkg/b read", QueuedAt: time.Now().UTC(),
		}
		s2LS.mu.Unlock()

		// S3 holds a disjoint lease on pkg/c and queues on pkg/c.
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: s3, CallerConvID: cc3, Name: "t_hold_c", Purpose: "hold c", OwnedPaths: []string{"pkg/c"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: s3, CallerConvID: cc3, TaskName: "t_hold_c", Assignee: "w1",
		}); err != nil {
			t.Fatal(err)
		}
		_, _, _, _ = mgr.pathIndex.ReclaimOrQueueWrite([]string{wsURI}, pathLeaseRequest{
			SwarmID: s3, TaskName: "t_wait_c", Assignee: "w1", OwnedPaths: []string{"pkg/c"},
		})

		// Releasing S1's pkg/b MUST return ONLY [s2] (NOT s3 or s1), and draining activates t_mixed!
		affected := mgr.pathIndex.ReleaseTask(s1, "t_hold_b")
		if !slices.Equal(affected, []string{s2}) {
			t.Fatalf("expected ReleaseTask(pkg/b) affected=[%s], got %v", s2, affected)
		}
		mgr.DrainWaitingPathsForSwarms(affected)
		snap2, _ := mgr.GetSwarm(s2)
		if snap2.Tasks["t_mixed"].Status != TaskStatusActive {
			t.Fatalf("expected S2 t_mixed drained to active, got %s", snap2.Tasks["t_mixed"].Status)
		}
	})

	t.Run("ReadOnlyWaiterReclaimOrQueueWrite", func(t *testing.T) {
		ls := newFakeSwarmLS()
		dir := t.TempDir()
		mgr, err := NewManager(ls, dir, dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		s1, cc1 := mkSwarm(t, mgr, "s1-ro-holder", false)
		s2, cc2 := mkSwarm(t, mgr, "s2-ro-waiter", false)

		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: s1, CallerConvID: cc1, Name: "t_hold_b", Purpose: "hold pkg/b", OwnedPaths: []string{"pkg/b"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: s1, CallerConvID: cc1, TaskName: "t_hold_b", Assignee: "w1",
		}); err != nil {
			t.Fatal(err)
		}

		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: s2, CallerConvID: cc2, Name: "t_ro", Purpose: "read-only pkg/b",
			ReadPaths: []string{"pkg/b"}, ReadOnly: true,
		}); err != nil {
			t.Fatal(err)
		}
		acq, conf, _, err := mgr.pathIndex.ReclaimOrQueueWrite([]string{wsURI}, pathLeaseRequest{
			SwarmID: s2, TaskName: "t_ro", Assignee: "w1", ReadPaths: []string{"pkg/b"},
		})
		if err != nil || acq || conf == nil {
			t.Fatalf("expected read-only waiter blocked on pkg/b, acq=%v conf=%+v err=%v", acq, conf, err)
		}
		if pw := mgr.pathIndex.PendingWriterCount(s2); pw != 0 {
			t.Fatalf("read-only waiter must not create pendingWriters, got %d", pw)
		}
		s2LS, _ := mgr.getLiveShallow(s2)
		s2LS.mu.Lock()
		s2LS.state.Tasks["t_ro"].Status = TaskStatusWaitingPaths
		s2LS.state.Tasks["t_ro"].PendingReclaim = &PendingReclaimSpec{
			Caller: RoleCoordinator, Assignee: "w1", Reason: "read-only waiter", QueuedAt: time.Now().UTC(),
		}
		s2LS.mu.Unlock()

		affected := mgr.pathIndex.ReleaseTask(s1, "t_hold_b")
		if !slices.Equal(affected, []string{s2}) {
			t.Fatalf("expected ReleaseTask(pkg/b) affected=[%s], got %v", s2, affected)
		}
		mgr.DrainWaitingPathsForSwarms(affected)
		snap2, _ := mgr.GetSwarm(s2)
		if snap2.Tasks["t_ro"].Status != TaskStatusActive {
			t.Fatalf("expected S2 read-only t_ro drained to active, got %s", snap2.Tasks["t_ro"].Status)
		}
	})

	t.Run("DaemonRestartRestoresMixedReadOnlyAndUnclaimedWaiters", func(t *testing.T) {
		ls := newFakeSwarmLS()
		dir := t.TempDir()
		mgr, err := NewManager(ls, dir, dir, nil)
		if err != nil {
			t.Fatal(err)
		}

		s1, cc1 := mkSwarm(t, mgr, "r-s1-holder", false)
		s2, cc2 := mkSwarm(t, mgr, "r-s2-mixed", false)
		s3, cc3 := mkSwarm(t, mgr, "r-s3-ro", false)
		s4, cc4 := mkSwarm(t, mgr, "r-s4-autodisp", true)
		s5, cc5 := mkSwarm(t, mgr, "r-s5-disjoint", false)
		s6, cc6 := mkSwarm(t, mgr, "r-s6-hold-z", false)

		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: s1, CallerConvID: cc1, Name: "t_hold_b", Purpose: "hold pkg/b", OwnedPaths: []string{"pkg/b"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: s1, CallerConvID: cc1, TaskName: "t_hold_b", Assignee: "w1",
		}); err != nil {
			t.Fatal(err)
		}
		// Hold a real write conflict on pkg/z across restart so mgr2's background 800ms
		// watchdog cannot drain s5/t_disjoint_r before the waiting_paths assertion.
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: s6, CallerConvID: cc6, Name: "t_hold_z", Purpose: "hold pkg/z", OwnedPaths: []string{"pkg/z"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: s6, CallerConvID: cc6, TaskName: "t_hold_z", Assignee: "w1",
		}); err != nil {
			t.Fatal(err)
		}

		// Persist mixed waiter in S2, read-only waiter in S3, unclaimed auto-dispatch waiter in S4, disjoint waiter in S5.
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: s2, CallerConvID: cc2, Name: "t_mixed_r", Purpose: "own a read b",
			OwnedPaths: []string{"pkg/a"}, ReadPaths: []string{"pkg/b"},
		}); err != nil {
			t.Fatal(err)
		}
		s2LS, _ := mgr.getLiveShallow(s2)
		s2LS.mu.Lock()
		s2LS.state.Tasks["t_mixed_r"].Status = TaskStatusWaitingPaths
		s2LS.state.Tasks["t_mixed_r"].PendingReclaim = &PendingReclaimSpec{
			Caller: RoleCoordinator, Assignee: "w1", Reason: "restart mixed", QueuedAt: time.Now().UTC(),
		}
		s2LS.dirtySet.MarkAll()
		_ = s2LS.flushDirtyLocked()
		s2LS.mu.Unlock()

		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: s3, CallerConvID: cc3, Name: "t_ro_r", Purpose: "read-only b",
			ReadPaths: []string{"pkg/b"}, ReadOnly: true,
		}); err != nil {
			t.Fatal(err)
		}
		s3LS, _ := mgr.getLiveShallow(s3)
		s3LS.mu.Lock()
		s3LS.state.Tasks["t_ro_r"].Status = TaskStatusWaitingPaths
		s3LS.state.Tasks["t_ro_r"].PendingReclaim = &PendingReclaimSpec{
			Caller: RoleCoordinator, Assignee: "w1", Reason: "restart ro", QueuedAt: time.Now().UTC(),
		}
		s3LS.dirtySet.MarkAll()
		_ = s3LS.flushDirtyLocked()
		s3LS.mu.Unlock()

		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: s4, CallerConvID: cc4, Name: "t_auto_r", Purpose: "autodispatch read b",
			ReadPaths: []string{"pkg/b"}, ReadOnly: true,
		}); err != nil {
			t.Fatal(err)
		}

		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: s5, CallerConvID: cc5, Name: "t_disjoint_r", Purpose: "disjoint z",
			OwnedPaths: []string{"pkg/z"},
		}); err != nil {
			t.Fatal(err)
		}
		s5LS, _ := mgr.getLiveShallow(s5)
		s5LS.mu.Lock()
		s5LS.state.Tasks["t_disjoint_r"].Status = TaskStatusWaitingPaths
		s5LS.state.Tasks["t_disjoint_r"].PendingReclaim = &PendingReclaimSpec{
			Caller: RoleCoordinator, Assignee: "w1", Reason: "restart z", QueuedAt: time.Now().UTC(),
		}
		s5LS.dirtySet.MarkAll()
		_ = s5LS.flushDirtyLocked()
		s5LS.mu.Unlock()

		// Simulate daemon restart.
		mgr.Close()
		mgr2, err := NewManager(ls, dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager(restart): %v", err)
		}
		defer mgr2.Close()

		// Releasing S1's pkg/b after restart MUST wake s2, s3, and s4 — NOT s5 or s1!
		affected := mgr2.pathIndex.ReleaseTask(s1, "t_hold_b")
		want := []string{s2, s3, s4}
		slices.Sort(want)
		if !slices.Equal(affected, want) {
			t.Fatalf("after restart ReleaseTask(pkg/b) affected=%v, want %v", affected, want)
		}
		mgr2.DrainWaitingPathsForSwarms(affected)

		waitTaskActive := func(sid, tn string) string {
			deadline := time.Now().Add(2 * time.Second)
			for {
				snap, ok := mgr2.GetSwarm(sid)
				if !ok || snap == nil {
					t.Fatalf("GetSwarm(%s) not found", sid)
				}
				status := snap.Tasks[tn].Status
				if status == TaskStatusActive || time.Now().After(deadline) {
					return status
				}
				time.Sleep(10 * time.Millisecond)
			}
		}

		for _, tc := range []struct {
			sid, tn string
		}{
			{s2, "t_mixed_r"},
			{s3, "t_ro_r"},
			{s4, "t_auto_r"},
		} {
			// If mgr2's background 800ms watchdog started claiming tc.tn concurrently,
			// DrainWaitingPathsForSwarms skips inFlightOps!=0; wait briefly for that
			// in-flight claim to commit before asserting TaskStatusActive.
			if status := waitTaskActive(tc.sid, tc.tn); status != TaskStatusActive {
				t.Fatalf("after restart expected %s/%s active, got %s", tc.sid, tc.tn, status)
			}
		}
		snap5, _ := mgr2.GetSwarm(s5)
		if snap5.Tasks["t_disjoint_r"].Status != TaskStatusWaitingPaths {
			t.Fatalf("expected disjoint s5 still waiting_paths, got %s", snap5.Tasks["t_disjoint_r"].Status)
		}

		// Drop s5's trie entry first, release the pkg/z write conflict, then verify the
		// defense-in-depth periodic backstop: triggerDeferredDispatches sweeps and
		// drains s5/t_disjoint_r once uncontested.
		mgr2.pathIndex.ReleaseTask(s5, "t_disjoint_r")
		_ = mgr2.pathIndex.ReleaseTask(s6, "t_hold_z")
		mgr2.triggerDeferredDispatches(ctx)
		if status5After := waitTaskActive(s5, "t_disjoint_r"); status5After != TaskStatusActive {
			t.Fatalf("expected periodic backstop to drain s5/t_disjoint_r to active, got %s", status5After)
		}
	})
}

func TestNC4_SQLBlackboardIndexedWhereAndExplainQueryPlan(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	coordConv := "conv-nc4-bb-coord"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "NC4 Blackboard SQL WHERE",
		GoalPurpose:       "Verify pushed SQLite WHERE filters and index usage",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID
	live, _ := mgr.getLiveShallow(sid)
	bb, err := live.getOrInitBlackboard()
	if err != nil {
		t.Fatalf("getOrInitBlackboard: %v", err)
	}

	for i := 0; i < 60; i++ {
		domain := "general"
		kind := BlackboardKindFinding
		status := BlackboardStatusOpen
		files := []string{fmt.Sprintf("internal/other/file_%d.go", i)}
		if i%5 == 0 {
			domain = "storage"
			kind = BlackboardKindContract
			files = []string{fmt.Sprintf("internal/swarm/sql_%d.go", i)}
		}
		if i%10 == 0 {
			status = BlackboardStatusConfirmed
		}
		if _, pErr := bb.Put(BlackboardEntry{
			ID:     fmt.Sprintf("bb-nc4-%03d", i),
			Kind:   kind,
			Domain: domain,
			Status: status,
			Files:  files,
			Title:  fmt.Sprintf("Entry %d", i),
			Body:   "body",
			Author: RoleCoordinator,
		}); pErr != nil {
			t.Fatalf("bb.Put(%d): %v", i, pErr)
		}
	}

	// Query through BlackboardStore.Query (must route directly to sqlStateStore.QueryBlackboard).
	res, err := bb.Query(BlackboardQuery{
		Domain:     "storage",
		Kind:       BlackboardKindContract,
		Status:     BlackboardStatusConfirmed,
		FilePrefix: "internal/swarm/sql_",
		Limit:      3,
	})
	if err != nil {
		t.Fatalf("bb.Query: %v", err)
	}
	if len(res) != 3 {
		t.Fatalf("expected 3 matching blackboard entries, got %d (%+v)", len(res), res)
	}
	for _, e := range res {
		if e.Domain != "storage" || e.Kind != BlackboardKindContract || e.Status != BlackboardStatusConfirmed {
			t.Fatalf("unexpected blackboard entry returned: %+v", e)
		}
	}

	// Verify SQLite EXPLAIN QUERY PLAN uses idx_bb_domain_kind + blackboard_files PK index!
	lease, err := live.sqlState.acquireLease()
	if err != nil {
		t.Fatalf("acquireLease: %v", err)
	}
	defer func() { _ = lease.Release() }()
	lo, hi, _ := prefixByteRange("internal/swarm/sql_")
	rows, err := lease.ReadDB().QueryContext(ctx,
		`EXPLAIN QUERY PLAN SELECT entry_json FROM blackboard_entries WHERE blackboard_entries.swarm_id = ? AND blackboard_entries.domain = ? AND blackboard_entries.kind = ? AND blackboard_entries.status = ? AND EXISTS (SELECT 1 FROM blackboard_files bf WHERE bf.swarm_id = blackboard_entries.swarm_id AND bf.seq = blackboard_entries.seq AND bf.file >= ? AND bf.file < ?) ORDER BY blackboard_entries.seq ASC LIMIT 3`,
		sid, "storage", BlackboardKindContract, BlackboardStatusConfirmed, lo, hi,
	)
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var planLines []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if sErr := rows.Scan(&id, &parent, &notused, &detail); sErr != nil {
			t.Fatalf("scan EXPLAIN QUERY PLAN: %v", sErr)
		}
		planLines = append(planLines, detail)
	}
	planText := strings.Join(planLines, " | ")
	if !strings.Contains(planText, "idx_bb_domain_kind") || !strings.Contains(planText, "blackboard_files") {
		t.Fatalf("expected EXPLAIN QUERY PLAN to use idx_bb_domain_kind and blackboard_files index, got: %s", planText)
	}
}

func TestNC4_GzipTranscripts_And_SQLitePageCacheAccounting(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	brainDir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetBrainDirForTests(brainDir)

	// 1. Gzip transcript archival + transparent .jsonl / .jsonl.gz reader.
	coordConv := "conv-nc4-gz-coord"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "NC4 Gzip & PageCache",
		GoalPurpose:       "Verify .jsonl.gz archival, transparent reader, and SQLite page cache accounting",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember: %v", err)
	}
	w1LogDir := filepath.Join(brainDir, w1.ConversationID, ".system_generated", "logs")
	if err := os.MkdirAll(w1LogDir, 0o700); err != nil {
		t.Fatal(err)
	}
	rawTranscript := strings.Repeat(`{"step":1,"msg":"nc4 gzip transcript payload line with repetitive jsonl keys"}`+"\n", 100)
	if err := os.WriteFile(filepath.Join(w1LogDir, "transcript.jsonl"), []byte(rawTranscript), 0o600); err != nil {
		t.Fatal(err)
	}
	kRes, err := mgr.KillMember(ctx, sid, coordConv, "w1", true)
	if err != nil {
		t.Fatalf("KillMember: %v", err)
	}
	if !strings.HasSuffix(kRes.ArchivedTranscript, ".jsonl.gz") {
		t.Fatalf("expected .jsonl.gz archive path, got %q", kRes.ArchivedTranscript)
	}
	gzStat, err := os.Stat(kRes.ArchivedTranscript)
	if err != nil {
		t.Fatalf("stat .jsonl.gz: %v", err)
	}
	if gzStat.Size() >= int64(len(rawTranscript)) {
		t.Fatalf("expected compressed .jsonl.gz (%d) smaller than raw (%d)", gzStat.Size(), len(rawTranscript))
	}
	gotBytes, gotPath, err := mgr.ReadArchivedTranscript(sid, "w1")
	if err != nil || gotPath != kRes.ArchivedTranscript || string(gotBytes) != rawTranscript {
		t.Fatalf("ReadArchivedTranscript mismatch: path=%q len=%d want=%d err=%v", gotPath, len(gotBytes), len(rawTranscript), err)
	}
	// Legacy uncompressed .jsonl MUST also read transparently via ReadTranscriptFile & ReadArchivedTranscript!
	legacyPath := filepath.Join(dir, "swarms", sid, "transcripts", "legacy.jsonl")
	legacyBody := `{"step":1,"msg":"legacy uncompressed"}` + "\n"
	if err := os.WriteFile(legacyPath, []byte(legacyBody), 0o600); err != nil {
		t.Fatal(err)
	}
	if gotLegacy, rErr := ReadTranscriptFile(legacyPath); rErr != nil || string(gotLegacy) != legacyBody {
		t.Fatalf("ReadTranscriptFile(legacy .jsonl) got=%q err=%v", string(gotLegacy), rErr)
	}
	if gotLegacy2, _, rErr := mgr.ReadArchivedTranscript(sid, "legacy"); rErr != nil || string(gotLegacy2) != legacyBody {
		t.Fatalf("ReadArchivedTranscript(legacy) got=%q err=%v", string(gotLegacy2), rErr)
	}
	// When both exact .jsonl and .jsonl.gz exist, ReadTranscriptFile(exact.jsonl) reads exact.jsonl directly.
	bothJSONL := filepath.Join(dir, "swarms", sid, "transcripts", "both.jsonl")
	bothBody := `{"step":1,"src":"plain"}` + "\n"
	if err := os.WriteFile(bothJSONL, []byte(bothBody), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bothJSONL+".gz", []byte("not-gzip-if-mistakenly-opened"), 0o600); err != nil {
		t.Fatal(err)
	}
	if gotPlain, rErr := ReadTranscriptFile(bothJSONL); rErr != nil || string(gotPlain) != bothBody {
		t.Fatalf("ReadTranscriptFile(both.jsonl) must prefer exact path, got=%q err=%v", string(gotPlain), rErr)
	}

	// 2. SQLite page-cache accounting + deduplication + LRA shrink.
	for i := 0; i < 40; i++ {
		_, _ = mgr.PostBoard(PostBoardRequest{
			SwarmID: sid, CallerConvID: coordConv, Silent: true,
			Text: strings.Repeat(fmt.Sprintf("page-cache-fill-%02d-", i), 40),
		})
	}
	st := mgr.SwarmCacheStats(sid)
	if st.SQLitePageCacheBytes <= 0 || st.SQLiteCacheCapBytes <= 0 || st.SQLiteOpenConns <= 0 {
		t.Fatalf("expected non-zero SQLite page-cache accounting, got %+v", st)
	}
	if st.CombinedCacheBytes != st.Total.CacheBytes+st.SQLitePageCacheBytes {
		t.Fatalf("expected CombinedCacheBytes == Nexum + SQLite, got %+v", st)
	}

	// Set tight total cap below combined usage to force Phase-1 SQLite PRAGMA cache_size + shrink_memory trim!
	_, sqlBefore, combBefore := mgr.DaemonCacheStats()
	if sqlBefore <= 0 || combBefore <= 0 {
		t.Fatalf("expected positive DaemonCacheStats, got sql=%d comb=%d", sqlBefore, combBefore)
	}
	mgr.nexumTotalCacheCapBytes = st.Total.CacheBytes + (st.SQLitePageCacheBytes / 4)
	mgr.rebalanceNexumCaches()
	stAfter := mgr.SwarmCacheStats(sid)
	if stAfter.SQLiteCacheCapBytes >= st.SQLiteCacheCapBytes {
		t.Fatalf("expected SQLiteCacheCapBytes trimmed by rebalance (%d -> %d)", st.SQLiteCacheCapBytes, stAfter.SQLiteCacheCapBytes)
	}
}

func TestNC4_TournamentEliminatedPruneExemptFromBreaker(t *testing.T) {
	mgr, _, _ := newLineageTestManager(t)
	ctx := context.Background()

	rootCoord := "conv-tourn-root"
	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Tournament Root",
		GoalPurpose:       "Verify tournament_eliminated exemption from RunawayChildFailThreshold",
		CoordinatorConvID: rootCoord,
		Recursion:         &RecursionPolicy{MaxChildrenPerNode: 50, AllowParallelBranch: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	w1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w1", Role: RoleWorker, Brief: "w1"})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t_tourn", Purpose: "race branches", OwnedPaths: []string{"r/**"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t_tourn", Assignee: "w1"})

	// Raise the root spawn token bucket burst so fast combined NC-3+NC-4 runs can
	// exercise all 27 sequential tournament + runaway spawns without tripping the
	// unrelated 20-burst rate limiter.
	if rootLS, gErr := mgr.getLive(s0.SwarmID); gErr == nil && rootLS.treeTracker != nil {
		rootLS.treeTracker.mu.Lock()
		rootLS.treeTracker.bucketBurst = 100
		rootLS.treeTracker.bucketTokens = 100
		rootLS.treeTracker.mu.Unlock()
	}

	// Prune RunawayChildFailThreshold + 5 consecutive 0-task branches as tournament_eliminated!
	totalTournament := RunawayChildFailThreshold + 5
	for i := 0; i < totalTournament; i++ {
		ch, cErr := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             fmt.Sprintf("Tournament Branch %d", i),
			GoalPurpose:       "competing hypothesis",
			CoordinatorConvID: w1.ConversationID,
			ParentSwarmID:     s0.SwarmID,
			ParentTaskName:    "t_tourn",
		})
		if cErr != nil {
			t.Fatalf("InitSwarm tournament branch %d failed: %v", i, cErr)
		}
		disp := PruneDispositionTournamentEliminated
		reason := "lost tournament race"
		if i%2 == 1 {
			// Also verify auto-inference when reason starts with tournament_eliminated.
			disp = ""
			reason = PruneDispositionTournamentEliminated
		}
		pruned, pErr := mgr.PruneChildSwarmWithDisposition(ctx, rootCoord, ch.SwarmID, reason, disp, true)
		if pErr != nil {
			t.Fatalf("PruneChildSwarmWithDisposition(%d): %v", i, pErr)
		}
		if pruned.PruneDisposition != PruneDispositionTournamentEliminated {
			t.Fatalf("expected PruneDisposition=%q, got %q", PruneDispositionTournamentEliminated, pruned.PruneDisposition)
		}
	}

	// Next child MUST NOT be blocked by runaway-branch breaker!
	extra, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Post-Tournament Branch",
		GoalPurpose:       "must not trip breaker",
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t_tourn",
	})
	if err != nil {
		t.Fatalf("expected post-tournament InitSwarm to succeed without tripping breaker, got: %v", err)
	}
	if _, err := mgr.PruneChildSwarmWithDisposition(ctx, rootCoord, extra.SwarmID, "done", PruneDispositionTournamentEliminated, true); err != nil {
		t.Fatal(err)
	}
	foundSummaryDisp := false
	for _, sum := range mgr.ListSwarmSummaries() {
		if sum.SwarmID == extra.SwarmID {
			if sum.PruneDisposition != PruneDispositionTournamentEliminated {
				t.Fatalf("ListSwarmSummaries PruneDisposition=%q, want %q", sum.PruneDisposition, PruneDispositionTournamentEliminated)
			}
			foundSummaryDisp = true
		}
	}
	if !foundSummaryDisp {
		t.Fatalf("expected %s in ListSwarmSummaries()", extra.SwarmID)
	}

	// Contrast: RunawayChildFailThreshold non-tournament 0-task prunes STILL trip the breaker!
	for i := 0; i < RunawayChildFailThreshold; i++ {
		ch, cErr := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             fmt.Sprintf("Runaway Branch %d", i),
			GoalPurpose:       "accidental 0-task failure",
			CoordinatorConvID: w1.ConversationID,
			ParentSwarmID:     s0.SwarmID,
			ParentTaskName:    "t_tourn",
		})
		if cErr != nil {
			t.Fatalf("InitSwarm runaway branch %d failed early: %v", i, cErr)
		}
		if _, pErr := mgr.PruneChildSwarm(ctx, rootCoord, ch.SwarmID, "crashed", true); pErr != nil {
			t.Fatalf("PruneChildSwarm(%d): %v", i, pErr)
		}
	}
	if _, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Breaker Tripped",
		GoalPurpose:       "must fail",
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t_tourn",
	}); err == nil || !strings.Contains(err.Error(), "runaway-branch breaker") {
		t.Fatalf("expected runaway-branch breaker error after %d non-tournament prunes, got: %v", RunawayChildFailThreshold, err)
	}
}

func TestNC4_RecursivePreFinishUnsettledLeafBarrier(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	// Build 3-level tree: root -> child -> grandchild, where root and child tasks are
	// accepted, while grandchild still has an unsettled leaf task (reported/active/unclaimed)!
	rootCoord := "conv-leaf-root"
	root, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Root Barrier",
		GoalPurpose:       "Test recursive unsettled-leaf barrier",
		CoordinatorConvID: rootCoord,
		Recursion:         &RecursionPolicy{MaxDepth: 4, MaxChildrenPerNode: 5, AllowParallelBranch: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: root.SwarmID, CallerConvID: rootCoord, Name: "vr", Role: RoleVerifier, Brief: "vr", StartParked: true}); err != nil {
		t.Fatal(err)
	}
	wRoot, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: root.SwarmID, CallerConvID: rootCoord, Name: "wr", Role: RoleWorker, Brief: "wr"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{SwarmID: root.SwarmID, CallerConvID: rootCoord, Name: "t_root", Purpose: "delegate", OwnedPaths: []string{"a/**"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: root.SwarmID, CallerConvID: wRoot.ConversationID, TaskName: "t_root"}); err != nil {
		t.Fatal(err)
	}

	child, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Child Barrier",
		GoalPurpose:       "Middle layer",
		CoordinatorConvID: wRoot.ConversationID,
		ParentSwarmID:     root.SwarmID,
		ParentTaskName:    "t_root",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: child.SwarmID, CallerConvID: wRoot.ConversationID, Name: "vc", Role: RoleVerifier, Brief: "vc", StartParked: true}); err != nil {
		t.Fatal(err)
	}
	wChild, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: child.SwarmID, CallerConvID: wRoot.ConversationID, Name: "wc", Role: RoleWorker, Brief: "wc"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{SwarmID: child.SwarmID, CallerConvID: wRoot.ConversationID, Name: "t_child", Purpose: "delegate leaf", OwnedPaths: []string{"a/sub/**"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: child.SwarmID, CallerConvID: wChild.ConversationID, TaskName: "t_child"}); err != nil {
		t.Fatal(err)
	}

	grand, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Grandchild Leaf",
		GoalPurpose:       "Unsettled leaf",
		CoordinatorConvID: wChild.ConversationID,
		ParentSwarmID:     child.SwarmID,
		ParentTaskName:    "t_child",
	})
	if err != nil {
		t.Fatal(err)
	}
	wGrand, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: grand.SwarmID, CallerConvID: wChild.ConversationID, Name: "wg", Role: RoleWorker, Brief: "wg"})
	if err != nil {
		t.Fatal(err)
	}
	vGrand, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: grand.SwarmID, CallerConvID: wChild.ConversationID, Name: "vg", Role: RoleVerifier, Brief: "vg", StartParked: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{SwarmID: grand.SwarmID, CallerConvID: wChild.ConversationID, Name: "t_leaf", Purpose: "leaf work", OwnedPaths: []string{"a/sub/leaf.go"}, Witnesses: []string{"vg"}}); err != nil {
		t.Fatal(err)
	}

	// Mark parent tasks terminal (incomplete) on child & root so root itself has 0 non-terminal
	// tasks, while child -> grandchild remain active with an unsettled leaf in grandchild!
	if _, err := mgr.ResolveTask(ResolveTaskRequest{SwarmID: child.SwarmID, CallerConvID: wRoot.ConversationID, TaskName: "t_child", Outcome: "incomplete", Reason: "settled parent slot"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{SwarmID: root.SwarmID, CallerConvID: rootCoord, TaskName: "t_root", Outcome: "incomplete", Reason: "settled root slot"}); err != nil {
		t.Fatal(err)
	}

	// Verify root & child tasks are terminal while grandchild leaf cycles through unclaimed -> active -> reported!
	for _, phase := range []string{"unclaimed", "active", "reported"} {
		switch phase {
		case "active":
			if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: grand.SwarmID, CallerConvID: wGrand.ConversationID, TaskName: "t_leaf"}); err != nil {
				t.Fatal(err)
			}
		case "reported":
			if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: grand.SwarmID, CallerConvID: wGrand.ConversationID, TaskName: "t_leaf", Content: "leaf out"}); err != nil {
				t.Fatal(err)
			}
		}
		_, fErr := mgr.FinishSwarmWithCascade(ctx, root.SwarmID, rootCoord, SwarmStatusCompleted, true, true)
		wantSub := fmt.Sprintf("%s/t_leaf (%s)", grand.SwarmID, phase)
		if fErr == nil || !strings.Contains(fErr.Error(), wantSub) {
			t.Fatalf("phase=%s: expected recursive pre-finish barrier error containing %q, got: %v", phase, wantSub, fErr)
		}
		// Grandchild and root MUST remain untouched & active!
		if gSnap, ok := mgr.GetSwarm(grand.SwarmID); !ok || gSnap.Status != SwarmStatusActive {
			t.Fatalf("phase=%s: expected grandchild untouched, got ok=%v snap=%+v", phase, ok, gSnap)
		}
		if rSnap, ok := mgr.GetSwarm(root.SwarmID); !ok || rSnap.Status != SwarmStatusActive {
			t.Fatalf("phase=%s: expected root untouched, got ok=%v snap=%+v", phase, ok, rSnap)
		}
	}

	// Open Accord on grandchild ALSO blocks unforced completed finish!
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: grand.SwarmID, CallerConvID: vGrand.ConversationID, TaskName: "t_leaf", Assessment: "ok"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{SwarmID: grand.SwarmID, CallerConvID: wChild.ConversationID, TaskName: "t_leaf", Outcome: "accept", Reason: "ok"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      grand.SwarmID,
		CallerConvID: wChild.ConversationID,
		GateID:       "g_leaf_open",
		Purpose:      "Unsettled leaf accord",
		Voters:       []string{"wg"},
		Options:      []AccordOptionSpec{{ID: "opt1", Title: "Opt 1"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, fErr := mgr.FinishSwarmWithCascade(ctx, root.SwarmID, rootCoord, SwarmStatusCompleted, true, true); fErr == nil || !strings.Contains(fErr.Error(), grand.SwarmID+"/g_leaf_open") {
		t.Fatalf("expected grandchild open Accord barrier error, got: %v", fErr)
	}

	// force=true bypasses the recursive barrier and cascades cleanly!
	finForced, err := mgr.FinishSwarmWithForce(ctx, root.SwarmID, rootCoord, SwarmStatusCompleted, true, true, true)
	if err != nil || finForced.Status != SwarmStatusCompleted {
		t.Fatalf("expected FinishSwarmWithForce(force=true) to succeed, err=%v snap=%+v", err, finForced)
	}
	if gAfter, _ := mgr.GetSwarm(grand.SwarmID); gAfter.Status == SwarmStatusActive {
		t.Fatalf("expected grandchild cascaded on forced finish, still active")
	}

	// status=cancelled also bypasses the recursive barrier without force!
	rootC, _ := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "Root Cancel", GoalPurpose: "cancel", CoordinatorConvID: "conv-rc"})
	wRC, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: rootC.SwarmID, CallerConvID: "conv-rc", Name: "w1", Role: RoleWorker, Brief: "w1"})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: rootC.SwarmID, CallerConvID: "conv-rc", Name: "tr", Purpose: "p", ReadOnly: true})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: rootC.SwarmID, CallerConvID: wRC.ConversationID, TaskName: "tr"})
	childC, _ := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Child Cancel", GoalPurpose: "cancel", CoordinatorConvID: wRC.ConversationID, ParentSwarmID: rootC.SwarmID, ParentTaskName: "tr",
	})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: childC.SwarmID, CallerConvID: wRC.ConversationID, Name: "tc_open", Purpose: "p", ReadOnly: true})
	finCancel, err := mgr.FinishSwarmWithCascade(ctx, rootC.SwarmID, "conv-rc", SwarmStatusCancelled, true, true)
	if err != nil || finCancel.Status != SwarmStatusCancelled {
		t.Fatalf("expected SwarmStatusCancelled to bypass barrier without force, err=%v snap=%+v", err, finCancel)
	}
	if cAfter, _ := mgr.GetSwarm(childC.SwarmID); cAfter.Status == SwarmStatusActive {
		t.Fatalf("expected childC cascaded on cancelled finish")
	}
	_ = nex.AccordPhaseOpen
}
