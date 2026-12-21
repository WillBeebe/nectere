package swarm

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestGetSwarmReadOnly_LockFreeWhileWriterHoldsMutexAndActivityAdvances(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	h := newTestHarness(t)
	f := h.initSwarm("conv-lockfree-gs", "Lock-Free GetSwarm", "Verify GetSwarmReadOnly/GetSwarm never block on ls.mu when publishedSnap is warm, even when LastActiveAt advances")
	w1 := f.spawn("w1", RoleWorker, "", parked)
	f.task("t1", "task 1")

	// Warm published snapshot.
	snap0, ok := h.mgr.GetSwarmReadOnly(f.id)
	wantTrue(t, ok && snap0 != nil && snap0.Members[w1.Name] != nil, "initial GetSwarmReadOnly warmup")

	// Simulate an active writer holding ls.mu.Lock() (e.g. SpawnMembersBatch or SQLite flush).
	live := f.live()
	live.mu.Lock()
	defer live.mu.Unlock()

	// Advance member atomic LastActiveAt while writer holds ls.mu.Lock().
	future := time.Now().UTC().Add(5 * time.Minute)
	h.mgr.touchMemberActivityAtomic(f.id, w1.Name, w1.ConversationID, future)

	done := make(chan struct{})
	var roSnap, fullSnap *SwarmSnapshot
	var roOK, fullOK bool
	go func() {
		roSnap, roOK = h.mgr.GetSwarmReadOnly(f.id)
		fullSnap, fullOK = h.mgr.GetSwarm(f.id)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("GetSwarmReadOnly / GetSwarm blocked while writer held ls.mu.Lock()")
	}

	wantTrue(t, roOK && roSnap != nil && roSnap.Members[w1.Name] != nil, "GetSwarmReadOnly returned snapshot")
	wantTrue(t, !roSnap.Members[w1.Name].LastActiveAt.Before(future), "GetSwarmReadOnly shallow overlay must reflect future LastActiveAt")
	wantTrue(t, roSnap.Members[w1.Name] != snap0.Members[w1.Name], "shallow overlay must not mutate prior published MemberRecord")
	wantTrue(t, fullOK && fullSnap != nil && !fullSnap.Members[w1.Name].LastActiveAt.Before(future), "GetSwarm returned isolated snapshot with future LastActiveAt")
}

func TestListSwarmSummaries_NoStaleCacheRaceOnSynchronousPersist(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	h := newTestHarness(t)

	// 1. Warm summariesCache BEFORE InitSwarm; newly initialized swarm must appear immediately.
	wantEq(t, len(h.mgr.ListSwarmSummaries()), 0, "initial empty summaries")
	wantEq(t, h.mgr.SwarmCounts().Total, 0, "initial empty counts")

	f := h.initSwarm("conv-sum-race", "Summaries Race Guard", "Verify synchronous persistStateLocked never leaves stale summariesCache")
	sumsInit := h.mgr.ListSwarmSummaries()
	wantEq(t, len(sumsInit), 1, "summaries after InitSwarm with pre-warmed empty cache")
	wantEq(t, h.mgr.SwarmCounts().Active, 1, "active count after InitSwarm")

	// 2. Deterministic TOCTOU guard: even if a preempted builder stores an entry tagged
	// with a pre-invalidation seq AFTER Invalidate(), Load() must reject it.
	seqBefore := h.mgr.summaries.MutationSeq()
	staleBuilt := &cachedSwarmSummaries{
		summaries: []SwarmSummary{{SwarmID: f.id, ActiveMembers: 999, Status: SwarmStatusActive}},
		counts:    SwarmCounts{Total: 1, Active: 1},
		seq:       seqBefore,
	}
	h.mgr.invalidateSummariesCache()
	h.mgr.summaries.storeIfSeq(staleBuilt, seqBefore)
	if got, _ := h.mgr.summaries.Load(); got != nil {
		t.Fatalf("storeIfSeq stored stale entry after Invalidate: %+v", got)
	}
	// Simulate preemption between seq check and atomic Store.
	h.mgr.summaries.cache.Store(staleBuilt)
	if got, _ := h.mgr.summaries.Load(); got != nil {
		t.Fatalf("Load() must reject stale seq=%d after Invalidate() bumped seq=%d", staleBuilt.seq, h.mgr.summaries.MutationSeq())
	}
	fresh := h.mgr.ListSwarmSummaries()
	wantEq(t, len(fresh), 1, "rebuilt summaries len")
	wantTrue(t, fresh[0].ActiveMembers != 999, "stale cached ActiveMembers must never be served")

	// 3. Concurrent readers hammering ListSwarmSummaries()/SwarmCounts() while synchronous
	// KillMember (persistStateLocked clears dirty=false) and FinishSwarm mutate lightView.
	const workerCount = 12
	workers := make([]*MemberRecord, workerCount)
	for i := 0; i < workerCount; i++ {
		workers[i] = f.spawn(fmt.Sprintf("w%02d", i), RoleWorker, "", parked)
	}
	wantEq(t, h.mgr.ListSwarmSummaries()[0].ActiveMembers, workerCount+1, "coordinator + spawned workers")

	var stop atomic.Bool
	var readerWG sync.WaitGroup
	for r := 0; r < 8; r++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for !stop.Load() {
				_ = h.mgr.ListSwarmSummaries()
				_ = h.mgr.SwarmCounts()
			}
		}()
	}

	// Kill workers one by one via synchronous KillMember (persistStateLocked clears dirty).
	// Immediately after each KillMember returns (no sleep, no subsequent write), the summary
	// cache MUST reflect the exact decremented ActiveMembers count.
	for i := 0; i < workerCount; i++ {
		_, err := h.mgr.KillMember(h.ctx, f.id, f.coordConv, workers[i].Name, true)
		noErr(t, err, "KillMember "+workers[i].Name)
		wantActive := workerCount - i // coordinator + remaining alive workers
		sums := h.mgr.ListSwarmSummaries()
		wantEq(t, len(sums), 1, "summaries len after kill")
		if sums[0].ActiveMembers != wantActive {
			stop.Store(true)
			readerWG.Wait()
			t.Fatalf("stale summariesCache after synchronous KillMember(%s): got ActiveMembers=%d, want %d",
				workers[i].Name, sums[0].ActiveMembers, wantActive)
		}
	}

	// Finish swarm synchronously while readers continue hammering summariesCache.
	_, err := h.mgr.FinishSwarmWithForce(h.ctx, f.id, f.coordConv, SwarmStatusCompleted, true, true, true)
	noErr(t, err, "FinishSwarmWithForce")
	stop.Store(true)
	readerWG.Wait()

	finalSums := h.mgr.ListSwarmSummaries()
	finalCounts := h.mgr.SwarmCounts()
	wantEq(t, len(finalSums), 1, "final summaries len")
	wantEq(t, finalSums[0].Status, SwarmStatusCompleted, "final summary status must not be stale")
	wantEq(t, finalCounts.Active, 0, "final Active count must be 0")
	wantEq(t, finalCounts.Completed, 1, "final Completed count must be 1")
}

func TestGetSwarm_COWSummariesAndActivityZeroAlloc(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	h := newTestHarness(t)
	f := h.initSwarm("conv-memopt-cow", "COW Cache Test", "Verify 0-alloc steady reads for summaries, GetSwarmReadOnly, activity, and slab-cloned GetSwarm")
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

func TestBoardCache_RingBufferZeroAlloc(t *testing.T) {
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

func TestBoardDigest_ColdReadZeroHandleLeak(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	h := newTestHarness(t)

	var coldIDs []string
	var workerConvs []string
	for i := 0; i < 6; i++ {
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
		wantEq(t, sb.OpenHandleCount(), 0, "expected 0 leaked cold SQLite handles after cold board digests")
	}
}

func TestReadyTasks_StructCacheKeyAndInvalidation(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	h := newTestHarness(t)
	f := h.initSwarm("conv-ready-struct", "ReadyTasks Struct Key", "Verify readyCacheMeta hit/invalidation")
	f.task("t1", "first ready")

	r1, err := h.mgr.ReadyTasks(f.id)
	noErr(t, err, "ReadyTasks 1")
	wantEq(t, len(r1), 1, "initial ready len")

	live := f.live()
	live.mu.RLock()
	meta1 := live.readyCacheMeta
	key1 := live.readyCacheKey
	live.mu.RUnlock()
	wantTrue(t, meta1.valid && key1 != "", "readyCacheMeta valid after warmup")

	// Board post does not bump taskMutationSeq, so ReadyTasks hits struct cache.
	f.post(RoleCoordinator, "board chatter", func(r *PostBoardRequest) { r.Silent = true })
	r2, err := h.mgr.ReadyTasks(f.id)
	noErr(t, err, "ReadyTasks 2")
	wantEq(t, len(r2), 1, "ready len after chatter")
	live.mu.RLock()
	meta2 := live.readyCacheMeta
	live.mu.RUnlock()
	wantEq(t, meta2, meta1, "readyCacheMeta unchanged across PostBoard")

	// Creating a new task bumps taskMutationSeq and invalidates the cache.
	f.task("t2", "second ready")
	r3, err := h.mgr.ReadyTasks(f.id)
	noErr(t, err, "ReadyTasks 3")
	wantEq(t, len(r3), 2, "ready len after second task")
}

func TestStructLayout_PointerGrouping(t *testing.T) {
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

func containsPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
		return true
	case reflect.Array:
		return t.Len() > 0 && containsPointer(t.Elem())
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			if containsPointer(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func TestArchivePool_LazyStartIdleExitAndConcurrentCloseRaceFree(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)

	seedTranscript := func(brainDir, convID string) {
		p := filepath.Join(brainDir, convID, ".system_generated", "logs", "transcript.jsonl")
		noErr(t, os.MkdirAll(filepath.Dir(p), 0o700), "mkdir transcript")
		noErr(t, os.WriteFile(p, []byte(`{"step":1,"msg":"archive-race-test"}`+"\n"), 0o600), "write transcript")
	}

	h := newTestHarness(t, withBrainDir())
	h.mgr.archiveMu.Lock()
	wantEq(t, h.mgr.archiveWorkers, 0, "expected 0 idle archive workers at boot")
	wantTrue(t, h.mgr.archiveCh == nil, "expected archiveCh nil before first archive job")
	h.mgr.archiveMu.Unlock()

	h.mgr.archiveIdleTimeout = 2 * time.Millisecond
	const totalIdleJobs = 32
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

	// Concurrent overflow bursts (>16 queue cap) racing directly against Manager.Close().
	for iter := 0; iter < 5; iter++ {
		dir := t.TempDir()
		brainDir := t.TempDir()
		mgr, err := NewManager(newFakeSwarmLS(), dir, dir, nil)
		noErr(t, err, "NewManager close-race")
		mgr.brainDir = brainDir
		mgr.archiveIdleTimeout = 2 * time.Millisecond
		const burst = 28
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

func TestAccordCaches_BoundedSyncLRUAndNeverEvictUnclosed(t *testing.T) {
	support := v3.NewAccordSupport(maxAccordCacheEntries)
	for i := range 80 {
		support.StoreSpec(fmt.Sprintf("k-%02d", i), nex.PublicAccordV3Spec{WireGeneration: nex.WireGenerationV3, Nonce: fmt.Sprintf("n-%02d", i)})
	}
	wantEq(t, support.SpecLen(), maxAccordCacheEntries, "AccordSupport SpecLen()")
	if _, ok := support.Spec("k-00"); ok {
		t.Fatal("expected oldest entry k-00 to be evicted")
	}
	if v, ok := support.Spec("k-16"); !ok || v.Nonce != "n-16" {
		t.Fatalf("expected k-16 to be present, got ok=%v v=%+v", ok, v)
	}
	support.StoreSpec("k-new", nex.PublicAccordV3Spec{WireGeneration: nex.WireGenerationV3, Nonce: "n-new"})
	if _, ok := support.Spec("k-17"); ok {
		t.Fatal("expected k-17 to be evicted after k-16 touch")
	}
	if _, ok := support.Spec("k-16"); !ok {
		t.Fatal("expected touched k-16 to remain in LRU")
	}
	support.ForgetSpec("k-16")
	if _, ok := support.Spec("k-16"); ok {
		t.Fatal("expected deleted k-16 to be absent")
	}

	wantEq(t, v3.DefaultAccordSupport().MaxCacheEntries(), maxAccordCacheEntries, "DefaultAccordSupport maxCacheEntries")

	// Verify openAccordInternal never evicts unclosed AllowProposals policies across >64 accords
	// and that AccordSupport evicts oldest specs at capacity.
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "v1", "v2")
	const totalOpen = 70
	var firstAccordID string
	for i := range totalOpen {
		gateID := fmt.Sprintf("g_bb22c_%02d", i)
		ac, err := mgr.OpenAccord(OpenAccordRequest{
			SwarmID:              sid,
			CallerConvID:         coordConv,
			GateID:               gateID,
			Purpose:              "Enforce proposal window across >64 accords",
			Privacy:              nex.BallotPrivacyPublic,
			AllowProposals:       true,
			RequireProposalClose: true,
			MinProposals:         1,
			Voters:               []string{"v1", "v2"},
			Options:              []AccordOptionSpec{{ID: "opt_genesis", Title: "Genesis"}},
		})
		noErr(t, err, "OpenAccord "+gateID)
		if i == 0 {
			firstAccordID = ac.AccordID
		}
	}
	if _, ok := v3.DefaultAccordSupport().Proposal(accordCacheKey(sid, firstAccordID)); !ok {
		t.Fatalf("expected unclosed policy for first accord %s to never be evicted", firstAccordID)
	}
	if _, ok := v3.DefaultAccordSupport().Spec(accordCacheKey(sid, firstAccordID)); ok {
		t.Fatalf("expected evicted oldest spec %s to be forgotten from v3.DefaultAccordSupport", firstAccordID)
	}
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_bb22c_00",
		OptionID: "opt_genesis", Rationale: "Should fail closed before proposals close",
	}); err == nil || !strings.Contains(err.Error(), "proposal window") {
		t.Fatalf("expected first accord ballot to fail closed on proposal window after %d opens, got err=%v", totalOpen, err)
	}
	for i := range totalOpen {
		gateID := fmt.Sprintf("g_bb22c_%02d", i)
		_, err := mgr.ProposeAccordOption(ProposeOptionRequest{
			SwarmID: sid, CallerConvID: convs["v1"], GateID: gateID,
			Option: AccordOptionSpec{ID: "opt_dyn", Title: "Dynamic"},
		})
		noErr(t, err, "ProposeAccordOption "+gateID)
		_, err = mgr.CloseAccordProposals(CloseProposalsRequest{
			SwarmID: sid, CallerConvID: coordConv, GateID: gateID, Reason: "Close test window",
		})
		noErr(t, err, "CloseAccordProposals "+gateID)
	}
	v3.DefaultAccordSupport().StoreProposal("test-evict-closed:acc-extra", v3.ProposalPolicy{Closed: true})
	if got := v3.DefaultAccordSupport().ProposalLen(); got > maxAccordCacheEntries {
		t.Fatalf("expected closed AccordSupport proposal entries to evict back to <= %d, got %d", maxAccordCacheEntries, got)
	}
	v3.DefaultAccordSupport().ForgetProposal("test-evict-closed:acc-extra")
}

func TestCongestionLoader_CompactAndTTLEviction(t *testing.T) {
	t.Parallel()
	roPath := filepath.Join(t.TempDir(), "picker.json")
	now := time.Unix(1796656500, 0).UTC()
	p1 := congDoc(now.Unix(), map[string]any{
		"dropdown_label_map": map[string]string{"alias-a": "Pool A", "alias-b": "Pool B"},
	}, map[string]any{
		"Pool A": map[string]any{
			"name": "Pool A", "enum_short": "M100", "bucket": "fast", "reroll_mode": "healthy",
			"recipe_used": "shared-recipe", "wait_mean_s": 1.25, "eff_pct": 99.0,
		},
		"Pool B": map[string]any{
			"name": "Pool B", "enum_short": "M101", "bucket": "fast", "reroll_mode": "healthy",
			"recipe_used": "shared-recipe", "wait_mean_s": 2.50,
		},
	})
	writeCongFile(t, roPath, p1)
	loader := newSnapLoader(roPath, "", &now)
	snap := loader.Snapshot()
	wantTrue(t, snap.Available && !snap.Stale, "expected fresh snapshot")
	pa, okA := snap.Lookup("M100", "")
	pb, okB := snap.Lookup("M101", "")
	wantTrue(t, okA && okB, "Lookup both pools")
	wantTrue(t, reflect.ValueOf(pa.ArmWeights).Pointer() == reflect.ValueOf(pb.ArmWeights).Pointer(),
		"expected non-composite pools with same ServingPool to share ArmWeights map")

	loader.mu.Lock()
	cacheLenBefore := len(loader.cache)
	loader.mu.Unlock()
	wantEq(t, cacheLenBefore, 1, "cached file entry count")

	now = now.Add(congestionCacheEntryTTL + time.Second)
	evicted := loader.PruneExpired(now)
	wantEq(t, evicted, 1, "PruneExpired evicted count")
	loader.mu.Lock()
	cacheLenAfter := len(loader.cache)
	loader.mu.Unlock()
	wantEq(t, cacheLenAfter, 0, "empty CongestionLoader.cache after TTL eviction")
}

func TestSwarmCounts_LazyTreeTrackerBootLaunchAsyncAndUsageCap(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	wantEq(t, MaxUsageCacheEntries, 512, "MaxUsageCacheEntries")
	ut := NewUsageTracker()
	for i := range 600 {
		ut.ApplyMonotonicUsage(fmt.Sprintf("conv-%04d", i), lsclient.TokenUsage{InputTokens: int64(i + 1)})
	}
	wantTrue(t, ut.CacheLen() <= MaxUsageCacheEntries, "UsageTracker CacheLen <= %d, got %d", MaxUsageCacheEntries, ut.CacheLen())

	purpose := strings.Repeat("a", 239) + " " + strings.Repeat("b", 40)
	trimmed := truncateText(purpose, 240)
	wantEq(t, trimmed, strings.TrimSpace(trimmed), "truncateText trims trailing whitespace")
	wantEq(t, len(trimmed), 239, "trimmed len")

	h := newTestHarness(t)
	for i := 0; i < 4; i++ {
		f := h.initSwarm(fmt.Sprintf("conv-term-%d", i), fmt.Sprintf("Term %d", i), "Completed swarm")
		f.spawn("w1", RoleWorker, "", parked)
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
	wantEq(t, trackerCount, 1, "lazy rootTreeTracker only for active root tree")
	wantTrue(t, hasActiveTracker, "active root swarm has treeTracker")

	var ran atomic.Int32
	wantTrue(t, mgr2.launchAsync(func() { ran.Add(1) }), "launchAsync before Close")
	mgr2.Close()
	wantEq(t, ran.Load(), int32(1), "launched async work finished before Close returned")
	wantTrue(t, !mgr2.launchAsync(func() { ran.Add(1) }), "launchAsync after Close must refuse")
	_ = context.Background()
}
