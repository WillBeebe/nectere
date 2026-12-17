package swarm

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestPerf_LazyBootLRU24_ReadyCacheExcludesBoardSeq_IdleFlusher(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	const histCount = 36
	histIDs := make([]string, 0, histCount)
	for i := 0; i < histCount; i++ {
		coord := fmt.Sprintf("conv-hist-coord-%02d", i)
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             fmt.Sprintf("Hist Swarm %02d", i),
			GoalPurpose:       "Verify lazy boot + bounded 24 LRU",
			CoordinatorConvID: coord,
		})
		if err != nil {
			t.Fatalf("InitSwarm(%d): %v", i, err)
		}
		sid := snap.SwarmID
		histIDs = append(histIDs, sid)
		w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: sid, CallerConvID: coord, Name: "w1", Role: RoleWorker, Brief: "work",
		})
		if err != nil {
			t.Fatalf("SpawnMember(%d): %v", i, err)
		}
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: sid, CallerConvID: coord, Name: "t1", Purpose: "task",
		}); err != nil {
			t.Fatalf("CreateTask(%d): %v", i, err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: sid, CallerConvID: coord, TaskName: "t1", Assignee: w.Name,
		}); err != nil {
			t.Fatalf("ClaimTask(%d): %v", i, err)
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: sid, CallerConvID: w.ConversationID, TaskName: "t1", Content: "done", Summary: "done",
		}); err != nil {
			t.Fatalf("ReportWork(%d): %v", i, err)
		}
		if _, err := mgr.WitnessReview(WitnessReviewRequest{
			SwarmID: sid, CallerConvID: coord, TaskName: "t1", Dissent: false, Assessment: "ok",
		}); err != nil {
			t.Fatalf("WitnessReview(%d): %v", i, err)
		}
		if _, err := mgr.ResolveTask(ResolveTaskRequest{
			SwarmID: sid, CallerConvID: coord, TaskName: "t1", Outcome: "accept", Reason: "ok",
		}); err != nil {
			t.Fatalf("ResolveTask(%d): %v", i, err)
		}
		if _, err := mgr.FinishSwarmWithOptions(ctx, sid, coord, SwarmStatusCompleted, true); err != nil {
			t.Fatalf("FinishSwarm(%d): %v", i, err)
		}
	}

	// Create 1 active swarm to verify mixed boot & ReadyTasks cache key excluding BoardSeq.
	activeCoord := "conv-active-lru-coord"
	activeSnap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Active Swarm",
		GoalPurpose:       "Verify ReadyTasks cache key + active boot",
		CoordinatorConvID: activeCoord,
	})
	if err != nil {
		t.Fatalf("InitSwarm(active): %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: activeSnap.SwarmID, CallerConvID: activeCoord, Name: "t_ready_1", Purpose: "ready 1",
	}); err != nil {
		t.Fatalf("CreateTask(t_ready_1): %v", err)
	}
	mgr.Close()

	mgr2, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(reboot): %v", err)
	}
	defer mgr2.Close()

	counts := mgr2.SwarmCounts()
	if counts.Total != histCount+1 || counts.Active != 1 || counts.Completed != histCount {
		t.Fatalf("unexpected SwarmCounts: %+v", counts)
	}
	summaries := mgr2.ListSwarmSummaries()
	if len(summaries) != histCount+1 {
		t.Fatalf("expected %d summaries, got %d", histCount+1, len(summaries))
	}

	// Zero historical terminal swarms should be hydrated after boot + ListSwarmSummaries + SwarmCounts.
	hydratedTerminal := 0
	for _, sid := range histIDs {
		live, gErr := mgr2.getLiveRaw(sid)
		if gErr != nil {
			t.Fatalf("getLiveRaw(%s): %v", sid, gErr)
		}
		live.mu.RLock()
		if live.aggregate.Hydrated() {
			hydratedTerminal++
		}
		live.mu.RUnlock()
	}
	if hydratedTerminal != 0 {
		t.Fatalf("expected 0 hydrated terminal snapshots after boot/summaries, got %d", hydratedTerminal)
	}

	// Touch all 36 historical swarms via GetSwarm -> bounded LRU must keep == 24 hydrated (histIDs[12..35]).
	for _, sid := range histIDs {
		snap, ok := mgr2.GetSwarm(sid)
		if !ok || snap == nil || snap.SwarmID != sid {
			t.Fatalf("GetSwarm(%s) failed", sid)
		}
	}
	countHydrated := func() int {
		n := 0
		for _, sid := range histIDs {
			live, _ := mgr2.getLiveRaw(sid)
			live.mu.RLock()
			if live.aggregate.Hydrated() {
				n++
			}
			live.mu.RUnlock()
		}
		return n
	}
	isHydrated := func(sid string) bool {
		live, _ := mgr2.getLiveRaw(sid)
		live.mu.RLock()
		defer live.mu.RUnlock()
		return live.aggregate.Hydrated()
	}
	if hydratedAfterAll := countHydrated(); hydratedAfterAll != maxHistoricalSnapshotLRU {
		t.Fatalf("expected exactly %d hydrated terminal snapshots in bounded LRU, got %d", maxHistoricalSnapshotLRU, hydratedAfterAll)
	}
	if isHydrated(histIDs[0]) {
		t.Fatalf("expected oldest untouched swarm %s to be evicted from LRU", histIDs[0])
	}
	if !isHydrated(histIDs[12]) || !isHydrated(histIDs[35]) {
		t.Fatalf("expected LRU tail %s and MRU head %s to remain hydrated", histIDs[12], histIDs[35])
	}
	// Re-touching histIDs[12] promotes it to MRU so loading histIDs[0] evicts histIDs[13] instead.
	if snap, ok := mgr2.GetSwarm(histIDs[12]); !ok || snap == nil {
		t.Fatalf("GetSwarm(%s) re-touch failed", histIDs[12])
	}
	if snap, ok := mgr2.GetSwarm(histIDs[0]); !ok || snap == nil {
		t.Fatalf("GetSwarm(%s) reload failed", histIDs[0])
	}
	if !isHydrated(histIDs[0]) || !isHydrated(histIDs[12]) {
		t.Fatalf("expected %s (newly loaded) and %s (MRU promoted) to remain hydrated", histIDs[0], histIDs[12])
	}
	if isHydrated(histIDs[13]) {
		t.Fatalf("expected LRU victim %s to be evicted after MRU re-touch", histIDs[13])
	}
	if gotAfterRetouch := countHydrated(); gotAfterRetouch != maxHistoricalSnapshotLRU {
		t.Fatalf("expected == %d hydrated snapshots after re-touch, got %d", maxHistoricalSnapshotLRU, gotAfterRetouch)
	}

	// ReadyTasks cache key must exclude BoardSeq and invalidate on task mutations.
	ready1, err := mgr2.ReadyTasks(activeSnap.SwarmID)
	if err != nil || len(ready1) != 1 || ready1[0] != "t_ready_1" {
		t.Fatalf("ReadyTasks initial: got=%v err=%v", ready1, err)
	}
	activeLS, err := mgr2.getLiveShallow(activeSnap.SwarmID)
	if err != nil {
		t.Fatal(err)
	}
	activeLS.mu.RLock()
	key1 := activeLS.readyCacheKey
	activeLS.mu.RUnlock()

	if _, err := mgr2.PostBoard(PostBoardRequest{
		SwarmID: activeSnap.SwarmID, CallerConvID: activeCoord, Text: "chatter message", Silent: true,
	}); err != nil {
		t.Fatalf("PostBoard: %v", err)
	}
	ready2, err := mgr2.ReadyTasks(activeSnap.SwarmID)
	if err != nil || len(ready2) != 1 {
		t.Fatalf("ReadyTasks after PostBoard: got=%v err=%v", ready2, err)
	}
	activeLS.mu.RLock()
	key2 := activeLS.readyCacheKey
	activeLS.mu.RUnlock()
	if key1 == "" || key2 != key1 {
		t.Fatalf("expected ReadyTasks cache key unchanged across PostBoard (%q vs %q)", key1, key2)
	}

	if _, err := mgr2.CreateTask(CreateTaskRequest{
		SwarmID: activeSnap.SwarmID, CallerConvID: activeCoord, Name: "t_ready_2", Purpose: "ready 2",
	}); err != nil {
		t.Fatalf("CreateTask(t_ready_2): %v", err)
	}
	ready3, err := mgr2.ReadyTasks(activeSnap.SwarmID)
	if err != nil || len(ready3) != 2 {
		t.Fatalf("expected 2 ready tasks after CreateTask, got=%v err=%v", ready3, err)
	}
}

func TestPerf_EventDrivenDirtyChFlushesWithoutClose(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	coord := "conv-dirtych-coord"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "DirtyCh Flusher Test",
		GoalPurpose:       "Verify event-driven 15ms coalescing flusher persists async dirty writes",
		CoordinatorConvID: coord,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coord, Name: "w1", Role: RoleWorker, Brief: "worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coord, Name: "t1", Purpose: "task",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: "t1", Assignee: w1.Name,
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := mgr.PostBoard(PostBoardRequest{
		SwarmID: snap.SwarmID, CallerConvID: coord, Text: "coalesced post", Silent: true,
	}); err != nil {
		t.Fatalf("PostBoard: %v", err)
	}
	// Verify event-driven dirtyCh coalescer flushes within deadline WITHOUT calling FlushDirty or Close first.
	live, lErr := mgr.getLiveShallow(snap.SwarmID)
	if lErr != nil {
		t.Fatal(lErr)
	}
	deadline := time.Now().Add(2 * time.Second)
	for live.dirty.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if live.dirty.Load() {
		t.Fatalf("expected event-driven dirtyCh flusher to clear dirty flag automatically before Close()")
	}
	mgr.Close()

	mgr2, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(reopen): %v", err)
	}
	defer mgr2.Close()

	reloaded, ok := mgr2.GetSwarm(snap.SwarmID)
	if !ok || reloaded == nil {
		t.Fatalf("GetSwarm(%s) missing after reopen", snap.SwarmID)
	}
	if reloaded.Tasks["t1"] == nil || reloaded.Tasks["t1"].Status != TaskStatusActive {
		t.Fatalf("expected claimed task t1 active across event-driven flush + reopen, got %+v", reloaded.Tasks["t1"])
	}
	if reloaded.BoardSeq == 0 {
		t.Fatalf("expected non-zero BoardSeq after reopen, got %d", reloaded.BoardSeq)
	}
}

func BenchmarkBootLoad182Swarms(b *testing.B) {
	b.Setenv(EnvStoreBackend, StoreBackendSQLite)
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := b.TempDir()

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		b.Fatalf("NewManager(setup): %v", err)
	}
	for i := 0; i < 182; i++ {
		coord := fmt.Sprintf("bench-boot-coord-%03d", i)
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             fmt.Sprintf("Boot Swarm %03d", i),
			GoalPurpose:       "Benchmark boot across 182 swarms",
			CoordinatorConvID: coord,
		})
		if err != nil {
			b.Fatalf("InitSwarm(%d): %v", i, err)
		}
		_, _ = mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coord, Name: "w1", Role: RoleWorker, Brief: "worker", StartParked: true,
		})
		_, _ = mgr.CreateTask(CreateTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coord, Name: "t1", Purpose: "task",
		})
		if i < 180 {
			if _, err := mgr.FinishSwarmWithForce(ctx, snap.SwarmID, coord, SwarmStatusCompleted, true, true, true); err != nil {
				b.Fatalf("FinishSwarm(%d): %v", i, err)
			}
		}
	}
	mgr.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m, err := NewManager(ls, dir, dir, nil)
		if err != nil {
			b.Fatalf("NewManager(boot): %v", err)
		}
		if c := m.SwarmCounts(); c.Total != 182 {
			b.Fatalf("expected 182 swarms, got %+v", c)
		}
		b.StopTimer()
		m.Close()
		b.StartTimer()
	}
}

func BenchmarkGetSwarmUnderWriteLoad(b *testing.B) {
	b.Setenv(EnvStoreBackend, StoreBackendSQLite)
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := b.TempDir()

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		b.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	coord := "bench-get-coord"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "GetSwarm Under Write Load",
		GoalPurpose:       "Measure RLock read throughput during concurrent PostBoard writes",
		CoordinatorConvID: coord,
	})
	if err != nil {
		b.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID
	for i := 0; i < 6; i++ {
		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: sid, CallerConvID: coord, Name: fmt.Sprintf("w%d", i), Role: RoleWorker, Brief: "worker", StartParked: true,
		}); err != nil {
			b.Fatalf("SpawnMember(%d): %v", i, err)
		}
	}
	var stop atomic.Bool
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		seq := 0
		for !stop.Load() {
			seq++
			_, _ = mgr.PostBoard(PostBoardRequest{
				SwarmID: sid, CallerConvID: coord, Text: fmt.Sprintf("write-%d", seq), Silent: true,
			})
		}
	}()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if s, ok := mgr.GetSwarm(sid); !ok || s == nil {
				b.Fatalf("GetSwarm(%s) missing", sid)
			}
			_ = mgr.ListSwarmSummaries()
		}
	})
	b.StopTimer()
	stop.Store(true)
	<-writerDone
}

func BenchmarkReadyTasksCached(b *testing.B) {
	b.Setenv(EnvStoreBackend, StoreBackendSQLite)
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := b.TempDir()

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		b.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	coord := "bench-ready-coord"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "ReadyTasks Cached",
		GoalPurpose:       "Measure ReadyTasks RLock cache across BoardSeq bumps",
		CoordinatorConvID: coord,
	})
	if err != nil {
		b.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID
	reqs := make([]CreateTaskRequest, 0, 12)
	for i := 0; i < 12; i++ {
		reqs = append(reqs, CreateTaskRequest{
			SwarmID: sid, CallerConvID: coord, Name: fmt.Sprintf("t%02d", i), Purpose: "bench task",
		})
	}
	if _, err := mgr.CreateTasksBatch(sid, coord, reqs); err != nil {
		b.Fatalf("CreateTasksBatch: %v", err)
	}
	if _, err := mgr.ReadyTasks(sid); err != nil {
		b.Fatalf("ReadyTasks warmup: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i%16 == 0 {
			_, _ = mgr.PostBoard(PostBoardRequest{
				SwarmID: sid, CallerConvID: coord, Text: "board chatter", Silent: true,
			})
		}
		ready, err := mgr.ReadyTasks(sid)
		if err != nil || len(ready) != 12 {
			b.Fatalf("ReadyTasks: got=%d err=%v", len(ready), err)
		}
	}
}

func BenchmarkBatchSpawn(b *testing.B) {
	b.Setenv(EnvStoreBackend, StoreBackendSQLite)
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := b.TempDir()

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		b.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		coord := fmt.Sprintf("bench-spawn-coord-%d", i)
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             fmt.Sprintf("Batch Spawn %d", i),
			GoalPurpose:       "Benchmark SpawnMembersMixed",
			CoordinatorConvID: coord,
		})
		if err != nil {
			b.Fatalf("InitSwarm(%d): %v", i, err)
		}
		sid := snap.SwarmID
		tReqs := make([]CreateTaskRequest, 0, 6)
		for k := 0; k < 6; k++ {
			tReqs = append(tReqs, CreateTaskRequest{
				SwarmID: sid, CallerConvID: coord, Name: fmt.Sprintf("task_%d", k), Purpose: "bench work", ReadOnly: true,
			})
		}
		if _, err := mgr.CreateTasksBatch(sid, coord, tReqs); err != nil {
			b.Fatalf("CreateTasksBatch: %v", err)
		}
		members := make([]SpawnMemberRequest, 0, 12)
		for v := 0; v < 2; v++ {
			members = append(members, SpawnMemberRequest{
				Name: fmt.Sprintf("v-%d", v), Role: RoleVerifier, Brief: "verify", StartParked: true,
			})
		}
		for k := 0; k < 6; k++ {
			members = append(members, SpawnMemberRequest{
				Name: fmt.Sprintf("w-%d", k), Role: RoleWorker, Brief: "work", TaskName: fmt.Sprintf("task_%d", k),
			})
		}
		for p := 0; p < 4; p++ {
			members = append(members, SpawnMemberRequest{
				Name: fmt.Sprintf("pool-%d", p), Role: RoleWorker, Brief: "pool", StartParked: true,
			})
		}
		b.StartTimer()
		spawned, err := mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
			SwarmID: sid, CallerConvID: coord, Members: members,
		})
		if err != nil || len(spawned) != 12 {
			b.Fatalf("SpawnMembersMixed: got=%d err=%v", len(spawned), err)
		}
		b.StopTimer()
		_, _ = mgr.FinishSwarmWithOptions(ctx, sid, coord, SwarmStatusCancelled, true)
	}
}

func TestPerf_ExportSwarmProofsWithV3_AccordGateIDsSubsetStillVerifiesAllV3Accords(t *testing.T) {
	// In -short mode, keep g_keep public and run the excluded g_second as a single-voter,
	// single-option 3072-bit TwoPhaseSealed V3 Accord so critical clean + tampered-sealed +
	// invalid-threshold subset verification remains active without repeating two full 2x2
	// sealed tallies across three exports. Non-short live-crypto runs both accords full 2x2 sealed.
	voters := []string{"v1", "v2"}
	options := []AccordOptionSpec{
		{ID: "opt_a", Title: "Approve"},
		{ID: "opt_b", Title: "Reject"},
	}
	keepPrivacy := BallotPrivacyTwoPhaseSealed
	wantTwoPhaseSealed := 2
	if testing.Short() {
		voters = voters[:1]
		options = options[:1]
		keepPrivacy = nex.BallotPrivacyPublic
		wantTwoPhaseSealed = 1
	}

	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, voters...)

	for _, tc := range []struct {
		gid     string
		privacy nex.BallotPrivacy
	}{
		{gid: "g_keep", privacy: keepPrivacy},
		{gid: "g_second", privacy: BallotPrivacyTwoPhaseSealed},
	} {
		paillierBits := 0
		if tc.privacy == BallotPrivacyTwoPhaseSealed {
			paillierBits = 3072
		}
		if _, err := mgr.OpenAccord(OpenAccordRequest{
			SwarmID:          sid,
			CallerConvID:     coordConv,
			GateID:           tc.gid,
			Purpose:          "Verify subset ExportSwarmProofsWithV3 checks all exported V3 accords",
			Privacy:          tc.privacy,
			PaillierBits:     paillierBits,
			MinApprovalCount: 1,
			Voters:           voters,
			Options:          options,
		}); err != nil {
			t.Fatalf("OpenAccord(%s): %v", tc.gid, err)
		}
		for _, voter := range voters {
			if _, err := mgr.CastAccordBallot(CastBallotRequest{
				SwarmID:      sid,
				CallerConvID: convs[voter],
				GateID:       tc.gid,
				OptionID:     "opt_a",
				Rationale:    "valid rationale for " + tc.gid + " by " + voter,
			}); err != nil {
				t.Fatalf("CastAccordBallot(%s, %s): %v", tc.gid, voter, err)
			}
		}
		rec := mgr.GetSwarmOrNil(sid).Accords[tc.gid]
		if rec == nil || rec.Phase != nex.AccordPhaseDecided {
			t.Fatalf("expected %s to auto-resolve to decided, got %+v", tc.gid, rec)
		}
	}

	// 1. Non-empty AccordGateIDs subset with valid excluded V3 accord still verifies all exported V3 bundles.
	cleanRes, err := mgr.ExportSwarmProofsWithV3(V3ExportProofsRequest{
		ExportProofsRequest: ExportProofsRequest{
			SwarmID:       sid,
			AccordGateIDs: []string{"g_keep"},
		},
		IncludeV3Proofs: true,
	})
	if err != nil {
		t.Fatalf("ExportSwarmProofsWithV3(clean subset): %v", err)
	}
	if len(cleanRes.AccordBundles) != 1 || cleanRes.AccordBundles[0].GateID != "g_keep" || !cleanRes.AccordBundles[0].Verified {
		t.Fatalf("expected verified single-item AccordBundles for g_keep, got %+v", cleanRes.AccordBundles)
	}
	if len(cleanRes.TwoPhaseSealedAccords) != wantTwoPhaseSealed {
		t.Fatalf("expected %d TwoPhaseSealedAccords, got %d", wantTwoPhaseSealed, len(cleanRes.TwoPhaseSealedAccords))
	}
	if !cleanRes.AllVerified {
		t.Fatalf("expected AllVerified=true on valid subset export")
	}

	// 2. Corrupting the excluded sealed V3 accord's exported tally MUST fail AllVerified even when excluded from AccordGateIDs.
	v3Mgr := mgr.V3Accords()
	origBundle, err := v3Mgr.ExportBundle(sid, "g_second")
	if err != nil || origBundle.Tally == nil {
		t.Fatalf("ExportBundle(g_second): %v", err)
	}
	tamperedTally := *origBundle.Tally
	tamperedTally.WinningOptionID = "opt_tampered"
	tamperedBundle := origBundle
	tamperedBundle.Tally = &tamperedTally
	restoreBundle, err := v3Mgr.ReplaceSingleBundleForTesting(sid, "g_second", &tamperedBundle)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restoreBundle)

	tamperedSealedRes, err := mgr.ExportSwarmProofsWithV3(V3ExportProofsRequest{
		ExportProofsRequest: ExportProofsRequest{
			SwarmID:       sid,
			AccordGateIDs: []string{"g_keep"},
		},
		IncludeV3Proofs: true,
	})
	if err != nil {
		t.Fatalf("ExportSwarmProofsWithV3(tampered excluded sealed): %v", err)
	}
	if len(tamperedSealedRes.AccordBundles) != 1 || !tamperedSealedRes.AccordBundles[0].Verified {
		t.Fatalf("expected subset AccordBundles[0] g_keep to remain verified, got %+v", tamperedSealedRes.AccordBundles)
	}
	if tamperedSealedRes.AllVerified {
		t.Fatalf("expected AllVerified=false when excluded TwoPhaseSealedAccord bundle is tampered")
	}

	restoreBundle()

	// 3. Invalid excluded threshold V3 accord MUST also fail AllVerified even when excluded from AccordGateIDs.
	live, err := mgr.getLive(sid)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}
	live.mu.Lock()
	err = live.aggregate.Accords().Open(&AccordRecord{
		GateID:     "g_tamper_thresh",
		AccordID:   "acc-tamper-thresh",
		Privacy:    BallotPrivacyThresholdPaillier,
		ThresholdT: 2,
		Phase:      nex.AccordPhaseDecided,
	})
	live.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	v3Mgr.InstallThresholdBundleForTesting(sid, "g_tamper_thresh", "acc-tamper-thresh", 2, nex.TwoPhaseThresholdAccordBundle{})

	tamperedThreshRes, err := mgr.ExportSwarmProofsWithV3(V3ExportProofsRequest{
		ExportProofsRequest: ExportProofsRequest{
			SwarmID:       sid,
			AccordGateIDs: []string{"g_keep"},
		},
		IncludeV3Proofs: true,
	})
	if err != nil {
		t.Fatalf("ExportSwarmProofsWithV3(tampered excluded threshold): %v", err)
	}
	if len(tamperedThreshRes.AccordBundles) != 1 || !tamperedThreshRes.AccordBundles[0].Verified {
		t.Fatalf("expected subset AccordBundles[0] g_keep to remain verified, got %+v", tamperedThreshRes.AccordBundles)
	}
	if len(tamperedThreshRes.TwoPhaseThresholdAccords) != 1 {
		t.Fatalf("expected 1 TwoPhaseThresholdAccords, got %d", len(tamperedThreshRes.TwoPhaseThresholdAccords))
	}
	if tamperedThreshRes.AllVerified {
		t.Fatalf("expected AllVerified=false when excluded TwoPhaseThresholdAccord bundle is invalid")
	}
}

func TestPerf_ConcurrentLRUEvictionRaceWithReadBoardEnsureHydrated(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	ctx := context.Background()
	lsFake := newFakeSwarmLS()
	dir := t.TempDir()

	mgr, err := NewManager(lsFake, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// Create 32 terminal swarms (> maxHistoricalSnapshotLRU=24) so rapid concurrent reads
	// continually evict victims back to ls.state=nil while racing with RLock->Lock upgrades,
	// ensureHydrated store-open unlock/relock windows, TaskArtifactDigest, and SwarmSettled.
	const totalSwarms = 32
	const membersPerSwarm = 4
	type swarmFixture struct {
		sid      string
		convs    []string
		wantHash string
	}
	fixtures := make([]swarmFixture, 0, totalSwarms)
	for i := 0; i < totalSwarms; i++ {
		coord := fmt.Sprintf("conv-lru-race-coord-%02d", i)
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             fmt.Sprintf("LRU Race %02d", i),
			GoalPurpose:       "Exercise concurrent LRU eviction against ReadBoard/ensureHydrated",
			CoordinatorConvID: coord,
		})
		if err != nil {
			t.Fatalf("InitSwarm(%d): %v", i, err)
		}
		sid := snap.SwarmID
		convs := make([]string, 0, membersPerSwarm)
		for j := 0; j < membersPerSwarm; j++ {
			m, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
				SwarmID: sid, CallerConvID: coord, Name: fmt.Sprintf("w%d", j), Role: RoleWorker, Brief: "race",
			})
			if err != nil {
				t.Fatalf("SpawnMember(%d,%d): %v", i, j, err)
			}
			convs = append(convs, m.ConversationID)
		}
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: sid, CallerConvID: coord, Name: "t1", Purpose: "work",
		}); err != nil {
			t.Fatalf("CreateTask(%d): %v", i, err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: sid, CallerConvID: coord, TaskName: "t1", Assignee: "w0",
		}); err != nil {
			t.Fatalf("ClaimTask(%d): %v", i, err)
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: sid, CallerConvID: convs[0], TaskName: "t1", Content: fmt.Sprintf("payload-%02d", i), Summary: "done",
		}); err != nil {
			t.Fatalf("ReportWork(%d): %v", i, err)
		}
		if _, err := mgr.WitnessReview(WitnessReviewRequest{
			SwarmID: sid, CallerConvID: coord, TaskName: "t1", Dissent: false, Assessment: "ok",
		}); err != nil {
			t.Fatalf("WitnessReview(%d): %v", i, err)
		}
		if _, err := mgr.ResolveTask(ResolveTaskRequest{
			SwarmID: sid, CallerConvID: coord, TaskName: "t1", Outcome: "accept", Reason: "ok",
		}); err != nil {
			t.Fatalf("ResolveTask(%d): %v", i, err)
		}
		if _, err := mgr.FinishSwarmWithOptions(ctx, sid, coord, SwarmStatusCompleted, true); err != nil {
			t.Fatalf("FinishSwarm(%d): %v", i, err)
		}
		dig, _, ok := mgr.TaskArtifactDigest(sid, "t1", "output")
		if !ok || dig == "" {
			t.Fatalf("TaskArtifactDigest(%s) failed during setup", sid)
		}
		fixtures = append(fixtures, swarmFixture{sid: sid, convs: convs, wantHash: dig})
	}
	mgr.Close()

	mgr2, err := NewManager(lsFake, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(reboot): %v", err)
	}
	defer mgr2.Close()

	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	pushErr := func(err error) {
		select {
		case errCh <- err:
		default:
		}
	}

	// Group 1 (fixtures[0..25]): keep !ls.residency.Snapshot().Resident so recordHistoricalLRUHit continually
	// evicts ls.state = nil while ReadBoardWithOptions (including RLock->Lock cursor upgrades),
	// TaskArtifactDigest, SwarmSettled, and GetSwarm race concurrently.
	boardSwarms := fixtures[:26]
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(workerIdx int) {
			defer wg.Done()
			for round := 0; round < 3; round++ {
				for idx, fx := range boardSwarms {
					conv := fx.convs[(workerIdx+round)%len(fx.convs)]
					res, rErr := mgr2.ReadBoardWithOptions(ReadBoardOptions{
						SwarmID:      fx.sid,
						CallerConvID: conv,
						Limit:        20,
					})
					if rErr != nil || res == nil {
						pushErr(fmt.Errorf("ReadBoardWithOptions(%s): err=%v res=%v", fx.sid, rErr, res))
						return
					}
					dig, slot, ok := mgr2.TaskArtifactDigest(fx.sid, "t1", "output")
					if !ok || dig != fx.wantHash || slot != "output" {
						pushErr(fmt.Errorf("TaskArtifactDigest(%s): ok=%v slot=%q dig=%q want=%q", fx.sid, ok, slot, dig, fx.wantHash))
						return
					}
					if !mgr2.SwarmSettled(fx.sid) {
						pushErr(fmt.Errorf("SwarmSettled(%s)=false, want true", fx.sid))
						return
					}
					if (idx+workerIdx)%2 == 0 {
						if snap, sOK := mgr2.GetSwarm(fx.sid); !sOK || snap == nil || snap.SwarmID != fx.sid {
							pushErr(fmt.Errorf("GetSwarm(%s) failed", fx.sid))
							return
						}
					}
				}
			}
		}(g)
	}

	// Group 2 (fixtures[26..31]): hammer ensureHydrated concurrently with continuous LRU pressure
	// from Group 1 + extra GetSwarm evictors so openSwarmStoresWithOptionsAtDepth unlock/relock
	// races directly against eviction and sibling ensureHydrated calls.
	hydrateSwarms := fixtures[26:]
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := 0; round < 2; round++ {
				for _, fx := range hydrateSwarms {
					live, gErr := mgr2.getLiveRaw(fx.sid)
					if gErr != nil {
						pushErr(fmt.Errorf("getLiveRaw(%s): %v", fx.sid, gErr))
						return
					}
					if hErr := mgr2.ensureHydrated(live); hErr != nil {
						pushErr(fmt.Errorf("ensureHydrated(%s): %v", fx.sid, hErr))
						return
					}
					if !mgr2.SwarmSettled(fx.sid) {
						pushErr(fmt.Errorf("SwarmSettled(hydrated %s)=false", fx.sid))
						return
					}
				}
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}
}

func TestPerf_SpawnMembersMixed_Over64WorkersNoDeadlock(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvMaxLocalActive, "")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ls := newFakeSwarmLS()
	dir := t.TempDir()

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	coord := "conv-spawn72-coord"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Over 64 Mixed Spawn",
		GoalPurpose:       "Verify >64 later-phase workers never starve verifiers on SpawnMembersMixed",
		CoordinatorConvID: coord,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	const explicitCount = 35
	const poolCount = 35
	tReqs := make([]CreateTaskRequest, 0, explicitCount)
	for i := 0; i < explicitCount; i++ {
		tReqs = append(tReqs, CreateTaskRequest{
			SwarmID: sid, CallerConvID: coord, Name: fmt.Sprintf("task_%02d", i), Purpose: "mixed work", ReadOnly: true,
		})
	}
	if _, err := mgr.CreateTasksBatch(sid, coord, tReqs); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	// Put 70 later-phase workers BEFORE the 2 verifiers in req.Members to stress shared scheduling
	// when >64 downstream goroutines reach preCommitGate before verifiers complete.
	members := make([]SpawnMemberRequest, 0, 2+explicitCount+poolCount)
	for i := 0; i < explicitCount; i++ {
		members = append(members, SpawnMemberRequest{
			Name: fmt.Sprintf("exp-%02d", i), Role: RoleWorker, Brief: "explicit", TaskName: fmt.Sprintf("task_%02d", i), StartParked: true,
		})
	}
	for i := 0; i < poolCount; i++ {
		members = append(members, SpawnMemberRequest{
			Name: fmt.Sprintf("pool-%02d", i), Role: RoleWorker, Brief: "pool", StartParked: true,
		})
	}
	members = append(members,
		SpawnMemberRequest{Name: "v0", Role: RoleVerifier, Brief: "verify 0", StartParked: true},
		SpawnMemberRequest{Name: "v1", Role: RoleVerifier, Brief: "verify 1", StartParked: true},
	)

	spawned, err := mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
		SwarmID:      sid,
		CallerConvID: coord,
		WitnessPool:  []string{"v0", "v1"},
		Members:      members,
	})
	if err != nil {
		t.Fatalf("SpawnMembersMixed(72 members): %v", err)
	}
	if len(spawned) != len(members) {
		t.Fatalf("expected %d spawned members, got %d", len(members), len(spawned))
	}
	after, ok := mgr.GetSwarm(sid)
	if !ok || after == nil {
		t.Fatalf("GetSwarm missing")
	}
	if after.Members["v0"] == nil || after.Members["v1"] == nil {
		t.Fatalf("missing verifiers after mixed spawn")
	}
	if after.Tasks["task_00"] == nil || after.Tasks["task_00"].Assignee != "exp-00" {
		t.Fatalf("expected task_00 claimed by exp-00, got %+v", after.Tasks["task_00"])
	}
}

func TestPerf_HasV3Artifacts_ConcurrentRaceWithWrites(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	coord := "conv-hasv3-race-coord"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "HasV3Artifacts Concurrent Race",
		GoalPurpose:       "Verify HasV3Artifacts reads state.Tasks and state.Accords under RLock",
		CoordinatorConvID: coord,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID
	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coord, Name: "w1", Role: RoleWorker, Brief: "worker", StartParked: true,
	})
	if err != nil {
		t.Fatalf("SpawnMember: %v", err)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				_ = mgr.HasV3Artifacts(sid)
			}
		}()
	}

	for i := 0; i < 20; i++ {
		tName := fmt.Sprintf("task_v3_race_%02d", i)
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: sid, CallerConvID: coord, Name: tName, Purpose: "race", ReadOnly: true,
		}); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("CreateTask(%d): %v", i, err)
		}
		if _, err := mgr.OpenAccord(OpenAccordRequest{
			SwarmID: sid, CallerConvID: coord, GateID: fmt.Sprintf("gate_%02d", i), Purpose: "g",
			Options: []AccordOptionSpec{{ID: "a", Title: "a"}, {ID: "b", Title: "b"}},
			Voters:  []string{w.Name},
		}); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("OpenAccord(%d): %v", i, err)
		}
	}
	stop.Store(true)
	wg.Wait()

	if mgr.HasV3Artifacts(sid) {
		t.Fatalf("expected HasV3Artifacts=false for v2 swarm, got true")
	}
	live, err := mgr.getLiveShallow(sid)
	if err != nil {
		t.Fatalf("getLiveShallow: %v", err)
	}
	live.mu.Lock()
	mutateTaskForTest(live, "task_v3_race_00", func(task *TaskRecord) { task.ProtocolVersion = ProtocolVersionV3 })
	live.mu.Unlock()
	if !mgr.HasV3Artifacts(sid) {
		t.Fatalf("expected HasV3Artifacts=true after setting task ProtocolVersionV3")
	}
}
