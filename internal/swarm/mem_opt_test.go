package swarm

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
)

func TestMemOpt_BoardCacheRingBufferZeroAlloc(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	h := newTestHarness(t)
	f := h.initSwarm("conv-memopt-ring", "Ring Buffer Board Cache", "Verify 0-alloc boardCache past 512 entries")
	live := f.live()

	live.mu.Lock()
	for i := uint64(1); i <= uint64(MaxBoardCacheEntries+boardCacheRingSlack+16); i++ {
		live.appendBoardCacheLocked(BoardEntry{
			Seq:    i,
			Kind:   BoardKindChat,
			Action: "post",
			Author: RoleCoordinator,
			Text:   "ring-entry",
		})
	}
	wantEq(t, len(live.boardCache), MaxBoardCacheEntries, "ring boardCache len")
	wantLast := uint64(MaxBoardCacheEntries + boardCacheRingSlack + 16)
	wantFirst := wantLast - uint64(MaxBoardCacheEntries) + 1
	wantEq(t, live.boardCache[0].Seq, wantFirst, "ring oldest seq")
	wantEq(t, live.boardCache[len(live.boardCache)-1].Seq, wantLast, "ring newest seq")
	live.mu.Unlock()

	seq := wantLast
	allocs := testing.AllocsPerRun(200, func() {
		seq++
		live.mu.Lock()
		live.appendBoardCacheLocked(BoardEntry{
			Seq:    seq,
			Kind:   BoardKindChat,
			Action: "post",
			Author: RoleCoordinator,
			Text:   "steady-ring-entry",
		})
		live.mu.Unlock()
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op on appendBoardCacheLocked past 512 entries, got %.2f", allocs)
	}
}

func TestMemOpt_COWSummariesGetSwarmAndActivityZeroAlloc(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	h := newTestHarness(t)
	f := h.initSwarm("conv-memopt-cow", "COW Cache Test", "Verify 0-alloc steady reads for summaries, GetSwarm, activity, and ReadyTasks")
	w1 := f.spawn("w1", RoleWorker, "", parked)
	f.task("t1", "task 1")
	f.task("t2", "task 2")

	seq1 := h.mgr.MutationSeq()
	wantTrue(t, seq1 > 0, "expected positive MutationSeq after init/spawn/tasks")

	// Warm caches + activity interning.
	h.mgr.touchMemberActivityAtomic(f.id, w1.Name, w1.ConversationID, time.Now().UTC())
	_ = h.mgr.ListSwarmSummaries()
	_ = h.mgr.SwarmCounts()
	snap1, ok := h.mgr.GetSwarm(f.id)
	wantTrue(t, ok && snap1 != nil, "GetSwarm warmup")
	ready1, err := h.mgr.ReadyTasks(f.id)
	noErr(t, err, "ReadyTasks warmup")
	wantEq(t, len(ready1), 2, "ReadyTasks count")

	if allocs := testing.AllocsPerRun(200, func() {
		sums := h.mgr.ListSwarmSummaries()
		if len(sums) != 1 {
			t.Fatalf("unexpected summaries len %d", len(sums))
		}
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/op for cached ListSwarmSummaries, got %.2f", allocs)
	}

	if allocs := testing.AllocsPerRun(200, func() {
		c := h.mgr.SwarmCounts()
		if c.Total != 1 || c.Active != 1 {
			t.Fatalf("unexpected SwarmCounts: %+v", c)
		}
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/op for cached SwarmCounts, got %.2f", allocs)
	}

	if allocs := testing.AllocsPerRun(200, func() {
		_ = h.mgr.getMemberAtomicLastActiveAt(f.id, w1.Name, w1.ConversationID)
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/op for getMemberAtomicLastActiveAt, got %.2f", allocs)
	}

	if allocs := testing.AllocsPerRun(200, func() {
		s, ok := h.mgr.GetSwarmReadOnly(f.id)
		if !ok || s == nil {
			t.Fatal("GetSwarmReadOnly failed")
		}
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/op for COW GetSwarmReadOnly steady read, got %.2f", allocs)
	}

	// Verify GetSwarm preserves full mutation isolation while slab-cloning under tight alloc budget.
	iso1, ok := h.mgr.GetSwarm(f.id)
	wantTrue(t, ok && iso1 != nil && iso1.Members[w1.Name] != nil && iso1.Tasks["t1"] != nil, "GetSwarm isolation setup")
	iso1.Members[w1.Name].Brief = "MUTATED_BRIEF"
	if iso1.RuntimeMetrics != nil {
		iso1.RuntimeMetrics.PeakConcurrentWorking = 777
	}
	iso2, ok := h.mgr.GetSwarm(f.id)
	wantTrue(t, ok && iso2 != nil && iso2.Members[w1.Name].Brief != "MUTATED_BRIEF", "GetSwarm must preserve MemberRecord clone isolation")
	if iso2.RuntimeMetrics != nil && iso2.RuntimeMetrics.PeakConcurrentWorking == 777 {
		t.Fatal("GetSwarm must preserve RuntimeMetrics clone isolation")
	}
	if allocs := testing.AllocsPerRun(200, func() {
		s, ok := h.mgr.GetSwarm(f.id)
		if !ok || s == nil {
			t.Fatal("GetSwarm failed")
		}
	}); allocs > 16 {
		t.Fatalf("expected slab-cloned GetSwarm <= 16 allocs/op, got %.2f", allocs)
	}

	// Verify invalidation on mutation and atomic activity advancement.
	f.post(RoleCoordinator, "mutate-board", func(r *PostBoardRequest) { r.Silent = true })
	wantTrue(t, h.mgr.MutationSeq() > seq1, "expected MutationSeq to advance after PostBoard")
	snap2, ok := h.mgr.GetSwarm(f.id)
	wantTrue(t, ok && snap2 != nil && snap2.BoardSeq > snap1.BoardSeq, "expected fresh COW snapshot after write")

	future := time.Now().UTC().Add(2 * time.Minute)
	h.mgr.touchMemberActivityAtomic(f.id, w1.Name, w1.ConversationID, future)
	snap3, ok := h.mgr.GetSwarm(f.id)
	wantTrue(t, ok && snap3 != nil && !snap3.Members[w1.Name].LastActiveAt.Before(future),
		"expected COW GetSwarm to refresh when atomic LastActiveAt advances: got=%v want>=%v",
		snap3.Members[w1.Name].LastActiveAt, future)
}

func TestMemOpt_LazyTreeTrackerBootAndManagerCloseCleanup(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	h := newTestHarness(t)

	for i := 0; i < 5; i++ {
		f := h.initSwarm(fmt.Sprintf("conv-term-%d", i), fmt.Sprintf("Term %d", i), "Completed swarm")
		f.spawn("w1", RoleWorker, "", parked)
		f.task("t1", "done")
		_, err := h.mgr.FinishSwarmWithForce(h.ctx, f.id, f.coordConv, SwarmStatusCompleted, true, true, true)
		noErr(t, err, "FinishSwarm")
	}
	active := h.initSwarm("conv-active-boot", "Active Boot", "Active swarm")
	active.spawn("w1", RoleWorker, "", parked)

	mgr2 := h.reopen()
	mgr2.mu.RLock()
	trackerCount := len(mgr2.treeTrackers)
	_, hasActiveTracker := mgr2.treeTrackers[active.id]
	mgr2.mu.RUnlock()
	wantEq(t, trackerCount, 1, "expected lazy rootTreeTracker ONLY for 1 active root tree")
	wantTrue(t, hasActiveTracker, "expected active root swarm to have treeTracker")

	mgr2.archiveMu.Lock()
	archWorkers := mgr2.archiveWorkers
	archChNil := mgr2.archiveCh == nil
	mgr2.archiveMu.Unlock()
	wantEq(t, archWorkers, 0, "expected 0 idle archive workers at boot")
	wantTrue(t, archChNil, "expected archiveCh nil before first archive job")

	// Trigger v3 owners & registry cache tracker then Close() and verify 0 leaked entries.
	_ = mgr2.V3Accords()
	_ = mgr2.V3AuthorityLogs()
	_ = mgr2.DaemonCacheStats
	mgr2.Close()

	if mgr2.v3Accords.Load() != nil {
		t.Fatal("v3Accords leaked after Close()")
	}
	if mgr2.v3AuthorityLogs.Load() != nil {
		t.Fatal("v3AuthorityLogs leaked after Close()")
	}
	if mgr2.localAuthoritySharesOwner.Load() != nil {
		t.Fatal("localAuthoritySharesOwner leaked after Close()")
	}
}

func TestMemOpt_ColdReadBoardDigestZeroHandleLeakAndSQLiteConfig(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	wantEq(t, statebackend.SQLiteRootCachePages, -512, "SQLiteRootCachePages")
	wantEq(t, statebackend.SQLiteChildCachePages, -256, "SQLiteChildCachePages")
	wantEq(t, statebackend.SQLiteColdCachePages, -256, "SQLiteColdCachePages")
	wantEq(t, statebackend.ConnIdleForDepth(0), 30*time.Second, "root ConnMaxIdleTime")

	h := newTestHarness(t)
	var coldIDs []string
	var workerConvs []string
	for i := 0; i < 8; i++ {
		f := h.initSwarm(fmt.Sprintf("conv-cold-dig-%d", i), fmt.Sprintf("Cold Digest %d", i), "Cold SQLite digest test")
		w := f.spawn("w1", RoleWorker, "", parked)
		for p := 0; p < 5; p++ {
			f.post(RoleCoordinator, fmt.Sprintf("msg-%d @w1", p), func(r *PostBoardRequest) { r.Silent = true })
		}
		_, err := h.mgr.FinishSwarmWithForce(h.ctx, f.id, f.coordConv, SwarmStatusCompleted, true, true, true)
		noErr(t, err, "FinishSwarm cold digest")
		coldIDs = append(coldIDs, f.id)
		workerConvs = append(workerConvs, w.ConversationID)
	}

	mgr2 := h.reopen()
	defer mgr2.Close()

	for i, sid := range coldIDs {
		res, err := mgr2.ReadBoardWithOptions(ReadBoardOptions{
			SwarmID:      sid,
			CallerConvID: workerConvs[i],
			Format:       "digest",
			UnreadOnly:   boolPtr(false),
			Limit:        10,
		})
		noErr(t, err, "ReadBoardWithOptions digest")
		wantTrue(t, res.Digest != nil && res.TotalMatching >= 5, "expected populated digest for %s: %+v", sid, res)
		wantTrue(t, res.Digest.ActionCounts["chat/post"] >= 5, "expected kind/action count chat/post >= 5, got %+v", res.Digest.ActionCounts)
		wantTrue(t, len(res.Digest.MentionsForMe) >= 5, "expected MentionsForMe >= 5, got %d", len(res.Digest.MentionsForMe))
	}

	mgr2.FlushDirty()
	var sb *SQLStoreBackend
	switch b := mgr2.backend.(type) {
	case *SQLStoreBackend:
		sb = b
	case *autoDetectStoreBackend:
		sb = b.SQLBackend()
	}
	if sb != nil {
		wantEq(t, sb.OpenHandleCount(), 0, "expected 0 leaked cold SQLite handles after 8 cold board digests")
	}

	// Verify PRAGMA user_version >= SQLStateSchemaUserVersion on persisted SQLite DB.
	ls0, err := mgr2.getLiveRaw(coldIDs[0])
	noErr(t, err, "getLiveRaw")
	lease, err := ls0.sqlState.acquireLease()
	noErr(t, err, "acquireLease")
	var userVer int
	err = lease.ReadDB().QueryRowContext(context.Background(), `PRAGMA user_version;`).Scan(&userVer)
	_ = lease.Release()
	mgr2.closeColdSwarmDBIfUnpinned(ls0)
	noErr(t, err, "PRAGMA user_version")
	wantTrue(t, userVer >= statebackend.SQLStateSchemaUserVersion, "expected PRAGMA user_version >= %d, got %d", statebackend.SQLStateSchemaUserVersion, userVer)
}

func TestMemOpt_HistLRUCappedWithIdleStoreReleaseAndPinnedReenqueue(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	h := newTestHarness(t)

	var ids []string
	for i := 0; i < maxHistoricalSnapshotLRU+6; i++ {
		f := h.initSwarm(fmt.Sprintf("conv-lru-%02d", i), fmt.Sprintf("LRU %02d", i), "Historical LRU eviction")
		_, err := h.mgr.FinishSwarmWithForce(h.ctx, f.id, f.coordConv, SwarmStatusCompleted, true, true, true)
		noErr(t, err, "FinishSwarm")
		ids = append(ids, f.id)
	}

	mgr2 := h.reopen()
	defer mgr2.Close()

	// Pin the very first historical swarm via residency borrower so it must be re-enqueued instead of orphaned.
	pinnedLS, err := mgr2.getLive(ids[0])
	noErr(t, err, "getLive pinned")
	_, _, releasePinned, err := pinnedLS.residency.Acquire()
	noErr(t, err, "Acquire pinned")

	for _, sid := range ids[1:] {
		_, err := mgr2.getLive(sid)
		noErr(t, err, "getLive "+sid)
	}

	hydratedCount := 0
	mgr2.mu.RLock()
	for _, ls := range mgr2.swarms {
		ls.mu.RLock()
		if ls.aggregate.Hydrated() {
			hydratedCount++
		}
		ls.mu.RUnlock()
	}
	mgr2.mu.RUnlock()

	// 24 LRU entries + 1 artificially pinned entry = 25 max (vs unbounded 30+ before fix).
	wantTrue(t, hydratedCount <= maxHistoricalSnapshotLRU+1, "expected hydrated count <= %d, got %d", maxHistoricalSnapshotLRU+1, hydratedCount)

	mgr2.histLRUMu.Lock()
	stillTracked := false
	for _, entry := range mgr2.histLRU {
		if entry == pinnedLS {
			stillTracked = true
			break
		}
	}
	mgr2.histLRUMu.Unlock()
	wantTrue(t, stillTracked, "pinned victim must be re-enqueued in histLRU rather than orphaned")

	// Unpin so pinnedLS can be released cleanly on Close().
	releasePinned()
}

func TestMemOpt_StructLayoutsPointerGrouping(t *testing.T) {
	lastPtrEnd := func(rt reflect.Type) uintptr {
		var end uintptr
		for i := 0; i < rt.NumField(); i++ {
			f := rt.Field(i)
			if containsPointer(f.Type) {
				if e := f.Offset + f.Type.Size(); e > end {
					end = e
				}
			}
		}
		return end
	}
	for _, tc := range []struct {
		name string
		typ  reflect.Type
	}{
		{"MemberRecord", reflect.TypeOf(MemberRecord{})},
		{"TaskRecord", reflect.TypeOf(TaskRecord{})},
		{"AccordRecord", reflect.TypeOf(AccordRecord{})},
		{"SwarmSnapshot", reflect.TypeOf(SwarmSnapshot{})},
		{"SwarmSummary", reflect.TypeOf(SwarmSummary{})},
		{"liveSwarm", reflect.TypeOf(liveSwarm{})},
		{"Manager", reflect.TypeOf(Manager{})},
	} {
		sz := tc.typ.Size()
		ptrEnd := lastPtrEnd(tc.typ)
		saved := sz - ptrEnd
		t.Logf("%-15s size=%4d ptrbytes=%4d scalar_tail=%4d (%.1f%% skipped by GC)", tc.name, sz, ptrEnd, saved, 100*float64(saved)/float64(sz))
		wantTrue(t, ptrEnd < sz, "%s should have pointer-free scalar tail (size=%d ptrEnd=%d)", tc.name, sz, ptrEnd)
	}
}

func TestMemOpt_MeshBug3_NeverAnnealDownOnGen2Rework(t *testing.T) {
	h, _ := newAnnealHarness(t)
	f := h.initSwarm("conv-bug3", "Mesh Bug 3", "Never anneal down on gen>=2 rework", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.AutoEscalate = boolPtr(false) // Even with AutoEscalate=false, gen>=2 rework must NEVER anneal down!
	})
	ls := f.live()
	w1 := spawnParked(f, "w1", RoleWorker, "pro-next", func(r *SpawnMemberRequest) { r.QuotaClass = QuotaClassComplex })
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("t_bug3", "Critical rework task", func(r *CreateTaskRequest) {
		r.DissentPolicy = "block"
		r.Witnesses = []string{"v1"}
		r.OwnedPaths = []string{"bug3/**"}
	})
	f.claim("t_bug3", "w1", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })

	// Make w1 step-anneal eligible BEFORE gen-1 dissent.
	ls.mu.Lock()
	mutateMemberForTest(ls, "w1", func(m *MemberRecord) {
		m.StepAnnealEligible = true
		m.TasksCompleted = 2
	})
	ls.mu.Unlock()
	pastCooldown(ls, "w1")

	f.report("w1", "t_bug3", "gen1 output")
	f.review("v1", "t_bug3", true, "blocking dissent requiring gen 2 rework")

	cur := f.state()
	wantEq(t, cur.Tasks["t_bug3"].Generation, uint64(2), "task generation")
	wantEq(t, cur.Members["w1"].ModelEnum, w1.ModelEnum, "w1 must NOT anneal down during gen-2 reclaim")
	wantEq(t, cur.Members["w1"].AnnealStep, 0, "w1 AnnealStep must remain 0 on gen-2 rework")
	wantTrue(t, cur.Members["w1"].AnnealBlockedGen >= 2, "expected AnnealBlockedGen >= 2, got %d", cur.Members["w1"].AnnealBlockedGen)

	// Even an explicit thermostat attempt mid-gen-2 must be blocked.
	pastCooldown(ls, "w1")
	moved, _, _ := mustTryAnneal(h.mgr, ls, "w1", "t_bug3", "step_threshold")
	wantTrue(t, !moved, "tryAnnealMemberModelLocked must NOT anneal down on gen>=2 rework")
}

func TestMemOpt_MeshBug7_NeverEscalateTrivialScoutOnSpecDefect(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t)
	h.ls.setModels([]lsclient.ModelInfo{
		mkInfo("Gemini 3.5 Flash Lite", synthCodeLite, 90),
		mkInfo("Gemini Flash Next", synthCodeFlashNext, 90),
		mkInfo("Gemini Alpha (High)", synthCodeAlphaHigh, 90),
		mkInfo("Gemini Pro Next", synthCodeProNext, 90),
		mkInfo("Claude Opus (High)", synthCodeOpusHigh, 90),
	})
	f := h.initSwarm("conv-bug7", "Mesh Bug 7", "Never escalate trivial/read_only micro-shard-scout to Pro Next", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoEscalate = boolPtr(true)
		r.AutoDispatch = boolPtr(false)
		r.MaxAutoRework = 2
	})
	scout := spawnParked(f, "scout1", RoleWorker, "flash-lite", func(r *SpawnMemberRequest) {
		r.Agent = "micro-shard-scout"
		r.QuotaClass = QuotaClassTrivial
	})
	scout2 := spawnParked(f, "scout2", RoleWorker, "flash-next", func(r *SpawnMemberRequest) {
		r.Agent = "micro-shard-scout"
		r.QuotaClass = QuotaClassTrivial
	})
	spawnParked(f, "v1", RoleVerifier, "opus-high")

	// Case A: spec_defect / missing-file dissent -> 0 escalation.
	f.task("shard_missing", "Read nonexistent path", func(r *CreateTaskRequest) {
		r.ReadOnly = true
		r.CostTier = CostTierTrivial
		r.Witnesses = []string{"v1"}
	})
	f.claim("shard_missing", "scout1", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })
	f.report("scout1", "shard_missing", "could not find file")
	f.review("v1", "shard_missing", true, "DISSENT: missing file foo/bar.go does not exist (spec_defect)")
	curA := f.state()
	wantEq(t, curA.Members["scout1"].ModelEnum, scout.ModelEnum, "micro-shard-scout must NOT escalate on missing-file/spec_defect dissent")
	wantEq(t, curA.Members["scout1"].EscalationRung, 0, "micro-shard-scout EscalationRung must stay 0")

	// Case B: trivial/read_only micro-shard-scout already at flash-next (Rank 2) must NEVER escalate to Alpha High / Pro Next.
	f.task("shard_ro", "Read-only shard", func(r *CreateTaskRequest) {
		r.ReadOnly = true
		r.CostTier = CostTierTrivial
		r.Witnesses = []string{"v1"}
	})
	f.claim("shard_ro", "scout2", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })
	f.report("scout2", "shard_ro", "incomplete summary")
	f.review("v1", "shard_ro", true, "Please add line numbers")
	curB := f.state()
	wantEq(t, curB.Members["scout2"].ModelEnum, scout2.ModelEnum, "trivial micro-shard-scout at Rank 2 must NEVER escalate up to Alpha High / Pro Next")
}

func TestMemOpt_MeshBug8_NeverAutoDispatchWritableToReadOnlyWorker(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("conv-bug8", "Mesh Bug 8", "Read-only worker isolation on auto-dispatch", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
	})
	wRO := f.spawn("w_ro", RoleWorker, "pro-next", parked)
	wROPrefix := f.spawn("w_ro_pfx", RoleWorker, "pro-next", func(r *SpawnMemberRequest) {
		r.StartParked = true
		r.TaskPrefix = "write_"
	})
	spawnParked(f, "v1", RoleVerifier, "opus-high")

	// Both workers first execute read_only tasks.
	f.task("ro_a", "Read-only audit A", func(r *CreateTaskRequest) { r.ReadOnly = true; r.Witnesses = []string{"v1"} })
	f.task("ro_b", "Read-only audit B", func(r *CreateTaskRequest) { r.ReadOnly = true; r.Witnesses = []string{"v1"} })
	f.claim("ro_a", "w_ro", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("ro_b", "w_ro_pfx", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })
	f.waitForKickoff("w_ro")
	f.waitForKickoff("w_ro_pfx")
	f.report("w_ro", "ro_a", "done A")
	f.review("v1", "ro_a", false, "ok")
	f.report("w_ro_pfx", "ro_b", "done B")
	f.review("v1", "ro_b", false, "ok")

	// Park both workers idle, then enable AutoDispatch to verify read-only worker isolation.
	_, err := h.mgr.MarkWait(f.id, wRO.ConversationID, WakeModeMentions)
	noErr(t, err, "MarkWait w_ro")
	_, err = h.mgr.MarkWait(f.id, wROPrefix.ConversationID, WakeModeMentions)
	noErr(t, err, "MarkWait w_ro_pfx")
	ls := f.live()
	ls.mu.Lock()
	mutateMetadataForTest(ls, func(st *SwarmSnapshot) { st.AutoDispatch = true })
	ls.mu.Unlock()

	// Create a writable task whose name does NOT match w_ro's (empty) prefix or w_ro_pfx's "write_" prefix.
	f.task("other_edit", "Writable edit", func(r *CreateTaskRequest) {
		r.ReadOnly = false
		r.OwnedPaths = []string{"pkg/other.go"}
		r.Witnesses = []string{"v1"}
	})
	ls.mu.Lock()
	_ = h.mgr.autoDispatchUnlockedLocked(ls, false)
	candRO := h.mgr.findAutoDispatchTaskForWorkerLocked(ls, ls.aggregate.Member("w_ro"))
	ls.mu.Unlock()
	wantEq(t, f.state().Tasks["other_edit"].Status, TaskStatusUnclaimed, "writable task must NOT auto-dispatch to prior read_only worker without matching prefix")
	wantTrue(t, candRO == nil, "findAutoDispatchTaskForWorkerLocked must not return writable task for prior read_only worker")

	// Create a writable task matching w_ro_pfx's TaskPrefix ("write_") -> MUST dispatch to w_ro_pfx!
	f.task("write_fix", "Prefix-matched writable edit", func(r *CreateTaskRequest) {
		r.ReadOnly = false
		r.OwnedPaths = []string{"pkg/fix.go"}
		r.Witnesses = []string{"v1"}
	})
	ls.mu.Lock()
	_ = h.mgr.autoDispatchUnlockedLocked(ls, false)
	ls.mu.Unlock()
	st := f.state()
	wantEq(t, st.Tasks["write_fix"].Status, TaskStatusActive, "prefix-matched writable task should auto-dispatch")
	wantEq(t, st.Tasks["write_fix"].Assignee, "w_ro_pfx", "expected w_ro_pfx to receive prefix-matched writable task")
	wantEq(t, st.Tasks["other_edit"].Status, TaskStatusUnclaimed, "unmatched writable task must remain unclaimed")
}

func TestMemOpt_MeshBug9_AutoReworkEscalationTargetsActualRecipient(t *testing.T) {
	h, _ := newAnnealHarness(t)
	f := h.initSwarm("conv-bug9", "Mesh Bug 9", "Do not re-heat prior assignee who moved to another task", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoEscalate = boolPtr(true)
		r.AutoDispatch = boolPtr(false)
	})
	ls := f.live()
	w1 := spawnParked(f, "w1", RoleWorker, "auto", func(r *SpawnMemberRequest) { r.QuotaClass = QuotaClassComplex })
	spawnParked(f, "w2", RoleWorker, "auto", func(r *SpawnMemberRequest) { r.QuotaClass = QuotaClassComplex })
	spawnParked(f, "v1", RoleVerifier, "opus-high")

	f.task("t1", "First task", func(r *CreateTaskRequest) {
		r.DissentPolicy = "block"
		r.Witnesses = []string{"v1"}
		r.OwnedPaths = []string{"a/**"}
	})
	f.task("t2", "Second task", func(r *CreateTaskRequest) {
		r.DissentPolicy = "block"
		r.Witnesses = []string{"v1"}
		r.OwnedPaths = []string{"b/**"}
	})
	f.claim("t1", "w1", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })

	// Anneal w1 down one step before reporting t1.
	pastCooldown(ls, "w1")
	ls.mu.Lock()
	mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.ContractPosted = true })
	ls.mu.Unlock()
	annealed, _, w1Mid := mustTryAnneal(h.mgr, ls, "w1", "t1", "contract_posted")
	wantTrue(t, annealed && w1Mid.AnnealStep == 1, "expected w1 annealed to step 1: %+v", w1Mid)
	w1AnnealedEnum := w1Mid.ModelEnum

	// w1 reports t1 and immediately moves on to claim t2!
	f.report("w1", "t1", "gen1 output")
	f.claim("t2", "w1", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })

	// v1 dissents on t1 -> dual-lease guard reassigns t1 gen 2 to idle w2.
	// Bug #9 fix: w1 (busy on t2) must NOT be falsely re-heated!
	f.review("v1", "t1", true, "needs revision")

	cur := f.state()
	wantEq(t, cur.Tasks["t1"].Generation, uint64(2), "t1 generation")
	wantEq(t, cur.Tasks["t1"].Assignee, "w2", "t1 gen 2 reassigned to idle w2")
	wantEq(t, cur.Members["w1"].ModelEnum, w1AnnealedEnum, "w1 on t2 must NOT be falsely re-heated when t1 gen 2 went to w2 (initial=%s)", w1.ModelEnum)
	wantEq(t, cur.Members["w1"].AnnealStep, 1, "w1 AnnealStep must remain unchanged")
	wantTrue(t, cur.Members["w2"].AnnealBlockedGen >= 2, "actual recipient w2 must have AnnealBlockedGen >= 2")
}

func TestMemOpt_LiveBug10_TruncateTextSpaceAtByte240V3WitnessReview(t *testing.T) {
	// Purpose with space landing right at byte 240 (index 239).
	purpose := strings.Repeat("a", 239) + " " + strings.Repeat("b", 40)
	trimmed := truncateText(purpose, 240)
	wantEq(t, trimmed, strings.TrimSpace(trimmed), "truncateText must trim trailing whitespace after utf8Prefix")
	wantEq(t, len(trimmed), 239, "trimmed len")

	wakeTrim := truncateWakeTaskText(strings.Repeat("x", 100)+" "+strings.Repeat("y", 100), 101+len(wakeTaskTextTruncatedSuffix))
	wantTrue(t, !strings.Contains(wakeTrim, " "+wakeTaskTextTruncatedSuffix), "truncateWakeTaskText must trim before suffix: %q", wakeTrim)

	// End-to-end v3 witness review with space at byte 240 in task purpose.
	h := newFastHarness(t)
	f := h.initSwarm("conv-bug10", "V3 Truncate Space", "Ensure v3 witness review never fails on byte-240 space", func(r *InitSwarmRequest) {
		r.ProtocolVersion = ProtocolVersionV3
		r.AutoSettle = true
	})
	f.spawn("w1", RoleWorker, "")
	f.spawn("v1", RoleVerifier, "", parked)
	f.task("t_space240", purpose, func(r *CreateTaskRequest) {
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_space240", "w1", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })
	f.report("w1", "t_space240", "verified work report")
	rev := f.review("v1", "t_space240", false, "approved cleanly")
	wantEq(t, rev.Status, TaskStatusAccepted, "v3 witness review must succeed even when purpose has space at byte 240")
}

func TestMemOpt_ArchivePoolIdleExitAndConcurrentCloseRaceFree(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)

	seedTranscript := func(brainDir, convID string) {
		p := filepath.Join(brainDir, convID, ".system_generated", "logs", "transcript.jsonl")
		noErr(t, os.MkdirAll(filepath.Dir(p), 0o700), "mkdir transcript")
		noErr(t, os.WriteFile(p, []byte(`{"step":1,"msg":"archive-race-test"}`+"\n"), 0o600), "write transcript")
	}

	// 1. Hammer enqueue right across aggressive 2ms idle-exit boundary: zero deadlocks & clean idle drain to 0 workers.
	h := newTestHarness(t, withBrainDir())
	h.mgr.archiveIdleTimeout = 2 * time.Millisecond
	const totalIdleJobs = 48
	for i := 0; i < totalIdleJobs; i++ {
		seedTranscript(h.brainDir, fmt.Sprintf("conv-idle-%02d", i))
	}
	for round := 0; round < 3; round++ {
		var wg sync.WaitGroup
		chs := make([]<-chan string, totalIdleJobs)
		for i := 0; i < totalIdleJobs; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				if idx%4 == 0 {
					time.Sleep(time.Duration(idx%3) * time.Millisecond)
				}
				chs[idx] = h.mgr.enqueueArchiveMemberTranscript(
					"swm-archive-idle",
					fmt.Sprintf("m-%d-%02d", round, idx),
					fmt.Sprintf("conv-idle-%02d", idx),
				)
			}(i)
		}
		wg.Wait()
		for i, ch := range chs {
			if ch == nil {
				t.Fatalf("round=%d idx=%d got nil archive channel", round, i)
			}
			select {
			case dst := <-ch:
				if dst == "" {
					t.Fatalf("round=%d idx=%d got empty archive path", round, i)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("deadlock waiting for archive job round=%d idx=%d across idle-exit boundary", round, i)
			}
		}
		// Let workers hit 2ms idle exit before next burst.
		deadline := time.Now().Add(2 * time.Second)
		for {
			h.mgr.archiveMu.Lock()
			w := h.mgr.archiveWorkers
			h.mgr.archiveMu.Unlock()
			if w == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("round=%d expected idle archiveWorkers to drain to 0, got %d", round, w)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}

	// 2. Concurrent overflow bursts (>16 queue cap) racing directly against Manager.Close() / stopArchivePool().
	for iter := 0; iter < 6; iter++ {
		dir := t.TempDir()
		brainDir := t.TempDir()
		mgr, err := NewManager(newFakeSwarmLS(), dir, dir, nil)
		noErr(t, err, "NewManager close-race")
		mgr.brainDir = brainDir
		mgr.archiveIdleTimeout = 2 * time.Millisecond
		const burst = 32
		for i := 0; i < burst; i++ {
			seedTranscript(brainDir, fmt.Sprintf("conv-close-%02d", i))
		}
		start := make(chan struct{})
		chs := make([]<-chan string, burst)
		var wg sync.WaitGroup
		for i := 0; i < burst; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				chs[idx] = mgr.enqueueArchiveMemberTranscript(
					"swm-archive-close",
					fmt.Sprintf("mc-%02d", idx),
					fmt.Sprintf("conv-close-%02d", idx),
				)
			}(i)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			time.Sleep(time.Duration(iter%3) * time.Millisecond)
			mgr.Close()
		}()
		close(start)
		wg.Wait()
		for i, ch := range chs {
			if ch == nil {
				t.Fatalf("iter=%d idx=%d got nil archive channel during close race", iter, i)
			}
			select {
			case <-ch:
			case <-time.After(5 * time.Second):
				t.Fatalf("iter=%d idx=%d archive channel deadlocked during concurrent Close()", iter, i)
			}
		}
	}
}
