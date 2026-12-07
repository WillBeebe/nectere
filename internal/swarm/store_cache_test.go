package swarm

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nexum/v2/nex"
)

func TestDefaultStoreBackend_DefaultsToSQLiteAndAutoDetectsLegacyLocal(t *testing.T) {
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 17)
	}

	root := t.TempDir()
	strayDSN := filepath.Join(t.TempDir(), "must-not-be-created.db")
	t.Setenv(EnvStoreBackend, "")
	t.Setenv(EnvSQLDriver, "")
	t.Setenv(EnvSQLDSN, strayDSN)

	// Pre-populate one legacy local swarm directory under root.
	legacyID := "swm-legacy-local"
	legacyBackend := NewLocalEncryptedBackend(root, key)
	if _, err := legacyBackend.OpenSwarmStores(legacyID); err != nil {
		t.Fatalf("seed legacy local store: %v", err)
	}

	backend, err := DefaultStoreBackendFromEnv(root, key)
	if err != nil {
		t.Fatalf("DefaultStoreBackendFromEnv(unset): %v", err)
	}
	defer func() {
		if c, ok := backend.(interface{ Close() error }); ok {
			_ = c.Close()
		}
	}()

	ad, ok := backend.(*autoDetectStoreBackend)
	if !ok || ad.DefaultMode() != StoreBackendSQLite {
		t.Fatalf("expected unset NECTERE_STORE_BACKEND to default to autoDetectStoreBackend(sqlite), got %T (mode=%v)", backend, ad)
	}

	// Brand-new swarm MUST create nexum.db (SQLite WAL), NOT nexum/, and NEVER touch stray NECTERE_SQL_DSN.
	freshID := "swm-brand-new-sqlite"
	if _, err := backend.OpenSwarmStores(freshID); err != nil {
		t.Fatalf("OpenSwarmStores(fresh): %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, freshID, "nexum.db")); err != nil {
		t.Fatalf("expected nexum.db for brand-new swarm, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(root, freshID, "nexum")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("did not expect legacy nexum/ dir for brand-new SQLite swarm, err=%v", err)
	}
	if _, err := os.Stat(strayDSN); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stray NECTERE_SQL_DSN must not be touched when NECTERE_STORE_BACKEND is unset, err=%v", err)
	}

	// Pre-existing legacy local swarm MUST auto-detect as local without creating nexum.db.
	if _, err := backend.OpenSwarmStores(legacyID); err != nil {
		t.Fatalf("OpenSwarmStores(legacy): %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, legacyID, "nexum.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("legacy local swarm must NOT have nexum.db created, err=%v", err)
	}

	// Split-brain directory (both nexum/ and non-empty nexum.db) MUST fail closed.
	splitID := "swm-split-brain"
	if _, err := legacyBackend.OpenSwarmStores(splitID); err != nil {
		t.Fatalf("seed split local: %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, splitID, "nexum.db"), []byte("non-empty-db-bytes"), 0o600); err != nil {
		t.Fatalf("seed split db: %v", err)
	}
	if _, err := backend.OpenSwarmStores(splitID); !errors.Is(err, ErrSwarmBackendSplitBrain) {
		t.Fatalf("expected ErrSwarmBackendSplitBrain, got %v", err)
	}
}

func TestLoadExistingSwarmsRecoversSQLite(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	t.Setenv(EnvStoreBackend, "") // default SQLite WAL

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.SetTimingForTests(30*time.Millisecond, 10*time.Millisecond)

	// 1. Active SQLite swarm with task lifecycle + cursor bump.
	coordActive := "conv-coord-active-sql"
	activeSnap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Active SQLite Recovery",
		GoalPurpose:       "Verify loadExistingSwarms loads nexum.db before state.json",
		CoordinatorConvID: coordActive,
	})
	if err != nil {
		t.Fatalf("InitSwarm(active): %v", err)
	}
	activeID := activeSnap.SwarmID
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: activeID, CallerConvID: coordActive, Name: "w1", Role: RoleWorker, Brief: "Build"})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: activeID, CallerConvID: coordActive, Name: "v1", Role: RoleVerifier, Brief: "Verify", StartParked: true})
	if err != nil {
		t.Fatalf("SpawnMember(v1): %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: activeID, CallerConvID: coordActive, Name: "t_rec", Purpose: "Recoverable task", OwnedPaths: []string{"pkg/rec"}, Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: activeID, CallerConvID: coordActive, TaskName: "t_rec", Assignee: "w1"}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := mgr.PostBoard(PostBoardRequest{SwarmID: activeID, CallerConvID: coordActive, Text: "Hello SQLite board"}); err != nil {
		t.Fatalf("PostBoard: %v", err)
	}
	// Advance w1's cursor (cursor-only dirty flush path).
	res, err := mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: activeID, CallerConvID: w1.ConversationID})
	if err != nil || !res.CursorAdvanced {
		t.Fatalf("ReadBoardWithOptions cursor advance: res=%+v err=%v", res, err)
	}
	mgr.FlushDirty()

	// 2. Completed historical SQLite swarm (must boot lazily with zero open stores/vault/artifacts).
	coordHist := "conv-coord-hist-sql"
	histSnap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Completed SQLite Swarm",
		GoalPurpose:       "Verify completed SQLite swarm boots lazily and verifies offline",
		CoordinatorConvID: coordHist,
	})
	if err != nil {
		t.Fatalf("InitSwarm(hist): %v", err)
	}
	histID := histSnap.SwarmID
	wh, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: histID, CallerConvID: coordHist, Name: "wh", Role: RoleWorker, Brief: "Done"})
	vh, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: histID, CallerConvID: coordHist, Name: "vh", Role: RoleVerifier, Brief: "Verify", StartParked: true})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: histID, CallerConvID: coordHist, Name: "t_done", Purpose: "Done", Witnesses: []string{"vh"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: histID, CallerConvID: coordHist, TaskName: "t_done", Assignee: "wh"})
	_, _ = mgr.ReportWork(ReportWorkRequest{SwarmID: histID, CallerConvID: wh.ConversationID, TaskName: "t_done", Content: "final output", Summary: "done"})
	_, _ = mgr.WitnessReview(WitnessReviewRequest{SwarmID: histID, CallerConvID: vh.ConversationID, TaskName: "t_done", Dissent: false, Assessment: "approved"})
	if _, err := mgr.ResolveTask(ResolveTaskRequest{SwarmID: histID, CallerConvID: coordHist, TaskName: "t_done", Outcome: "accept", Reason: "ok"}); err != nil {
		t.Fatalf("ResolveTask(t_done): %v", err)
	}
	if _, err := mgr.FinishSwarmWithOptions(ctx, histID, coordHist, SwarmStatusCompleted, true); err != nil {
		t.Fatalf("FinishSwarmWithOptions: %v", err)
	}

	// Confirm pure SQLite persistence: nexum.db exists, state.json does NOT exist.
	for _, id := range []string{activeID, histID} {
		if _, err := os.Stat(filepath.Join(dir, "swarms", id, "nexum.db")); err != nil {
			t.Fatalf("expected nexum.db for %s: %v", id, err)
		}
		if _, err := os.Stat(filepath.Join(dir, "swarms", id, "state.json")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected no state.json for SQLite swarm %s, err=%v", id, err)
		}
	}
	mgr.Close()

	// Reboot fresh Manager and verify full recovery from nexum.db!
	mgr2, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(reboot): %v", err)
	}
	defer mgr2.Close()

	recActive, ok := mgr2.GetSwarm(activeID)
	if !ok {
		t.Fatalf("failed to recover active SQLite swarm %s", activeID)
	}
	if recActive.Tasks["t_rec"] == nil || recActive.Tasks["t_rec"].Status != TaskStatusActive {
		t.Fatalf("expected recovered active task t_rec, got %+v", recActive.Tasks["t_rec"])
	}
	if recActive.Members["w1"] == nil || recActive.Members["w1"].LastReadSeq < res.HeadSeq {
		t.Fatalf("expected cursor-only LastReadSeq >= %d persisted across SQLite reboot, got %+v", res.HeadSeq, recActive.Members["w1"])
	}
	// Verify restored path lease blocks conflicting claims on reboot!
	if _, err := mgr2.CreateTask(CreateTaskRequest{
		SwarmID: activeID, CallerConvID: coordActive, Name: "t_conflict_reboot", Purpose: "Conflict", OwnedPaths: []string{"pkg/rec/file.go"}, Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("CreateTask(t_conflict_reboot): %v", err)
	}
	if _, err := mgr2.ClaimTask(ClaimTaskRequest{SwarmID: activeID, CallerConvID: coordActive, TaskName: "t_conflict_reboot", Assignee: "v1"}); err == nil || !strings.Contains(err.Error(), "owned_paths lease conflict") {
		// Note: v1 as worker triggers lease conflict check before/alongside independence; use new worker w2 for clean conflict assertion.
		w2, _ := mgr2.SpawnMember(ctx, SpawnMemberRequest{SwarmID: activeID, CallerConvID: coordActive, Name: "w2", Role: RoleWorker, Brief: "W2"})
		if _, err2 := mgr2.ClaimTask(ClaimTaskRequest{SwarmID: activeID, CallerConvID: coordActive, TaskName: "t_conflict_reboot", Assignee: w2.Name}); err2 == nil || !strings.Contains(err2.Error(), "owned_paths lease conflict") {
			t.Fatalf("expected restored path lease to block overlapping claim after SQLite reboot, got err=%v", err2)
		}
	}

	// Verify board recovered from board_entries under RLock!
	bdRes, err := mgr2.ReadBoardWithOptions(ReadBoardOptions{SwarmID: activeID, Format: "full"})
	if err != nil || len(bdRes.Entries) == 0 {
		t.Fatalf("expected board entries recovered from SQLite, res=%+v err=%v", bdRes, err)
	}
	foundHello := false
	for _, e := range bdRes.Entries {
		if strings.Contains(e.Text, "Hello SQLite board") {
			foundHello = true
			break
		}
	}
	if !foundHello {
		t.Fatalf("expected 'Hello SQLite board' in recovered entries, got %+v", bdRes.Entries)
	}

	// Verify completed historical SQLite swarm booted LAZILY!
	lsHist, err := mgr2.getLiveShallow(histID)
	if err != nil {
		t.Fatalf("getLiveShallow(hist): %v", err)
	}
	lsHist.storesMu.Lock()
	storesNil := lsHist.stores == nil
	lsHist.storesMu.Unlock()
	lsHist.mu.RLock()
	vaultNil := lsHist.vault == nil
	artsNil := lsHist.artifacts == nil
	lsHist.mu.RUnlock()
	if !storesNil || !vaultNil || !artsNil {
		t.Fatalf("expected historical SQLite swarm lazy at boot, got storesNil=%v vaultNil=%v artsNil=%v", storesNil, vaultNil, artsNil)
	}
	// Read-only ReadBoardWithOptions on historical SQLite swarm MUST NOT hydrate stores or vault!
	histBd, err := mgr2.ReadBoardWithOptions(ReadBoardOptions{SwarmID: histID, Limit: 20})
	if err != nil || len(histBd.Entries) == 0 {
		t.Fatalf("ReadBoardWithOptions(hist): res=%+v err=%v", histBd, err)
	}
	lsHist.storesMu.Lock()
	storesStillNil := lsHist.stores == nil
	lsHist.storesMu.Unlock()
	if !storesStillNil {
		t.Fatal("ReadBoardWithOptions unexpectedly hydrated historical SQLite stores")
	}

	// Verify offline cryptographic proofs on recovered historical SQLite swarm!
	proofs, err := mgr2.VerifySwarmProofs(histID, false)
	if err != nil || !proofs.AllVerified || !proofs.GoalPlanVerified || proofs.TotalChecked != 2 {
		t.Fatalf("VerifySwarmProofs(hist SQLite): proofs=%+v err=%v", proofs, err)
	}
	_ = v1
}

func TestStoreBackend_AppliesNexumCacheMB(t *testing.T) {
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 31)
	}

	populateGoals := func(t *testing.T, stores *NexumStores, n int) {
		t.Helper()
		id, err := nex.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		pub, err := id.Public()
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < n; i++ {
			gid, err := stores.Goals.Create(nex.GoalSpec{
				Nonce:                fmt.Sprintf("g-%d", i),
				Purpose:              strings.Repeat("x", 200),
				ConstraintsHash:      nex.Hash("c"),
				CompletionPolicyHash: nex.Hash("p"),
				Planners:             []nex.Public{pub},
			})
			if err != nil {
				t.Fatalf("Goals.Create(%d): %v", i, err)
			}
			if _, err := stores.Goals.View(gid); err != nil {
				t.Fatalf("Goals.View(%d): %v", i, err)
			}
		}
	}

	for _, mode := range []string{StoreBackendLocal, StoreBackendSQLite} {
		t.Run(mode+"_disabled_negative", func(t *testing.T) {
			t.Setenv(EnvStoreBackend, mode)
			t.Setenv(EnvNexumCacheMB, "-1")
			root := t.TempDir()
			b, err := DefaultStoreBackendFromEnv(root, key)
			if err != nil {
				t.Fatalf("DefaultStoreBackendFromEnv: %v", err)
			}
			defer func() {
				if c, ok := b.(interface{ Close() error }); ok {
					_ = c.Close()
				}
			}()
			stores, err := b.OpenSwarmStores("swm-cache-neg")
			if err != nil {
				t.Fatalf("OpenSwarmStores: %v", err)
			}
			populateGoals(t, stores, 5)
			st := stores.Stats("swm-cache-neg")
			if st.Total.CacheEntries != 0 || st.Total.CacheBytes != 0 {
				t.Fatalf("expected disabled cache (-1) to keep 0 entries/bytes, got entries=%d bytes=%d", st.Total.CacheEntries, st.Total.CacheBytes)
			}
		})

		t.Run(mode+"_compile_defaults_zero", func(t *testing.T) {
			t.Setenv(EnvStoreBackend, mode)
			t.Setenv(EnvNexumCacheMB, "0")
			root := t.TempDir()
			b, err := DefaultStoreBackendFromEnv(root, key)
			if err != nil {
				t.Fatalf("DefaultStoreBackendFromEnv: %v", err)
			}
			defer func() {
				if c, ok := b.(interface{ Close() error }); ok {
					_ = c.Close()
				}
			}()
			stores, err := b.OpenSwarmStores("swm-cache-zero")
			if err != nil {
				t.Fatalf("OpenSwarmStores: %v", err)
			}
			populateGoals(t, stores, 4)
			st := stores.Stats("swm-cache-zero")
			if st.Total.CacheEntries == 0 || st.Total.CacheBytes == 0 {
				t.Fatalf("expected NECTERE_NEXUM_CACHE_MB=0 to preserve Nexum compile-time cache, got %+v", st.Total)
			}
			if st.Total.CacheEntries != st.Goals.CacheEntries+st.Protocols.CacheEntries+st.Coordination.CacheEntries+st.Accords.CacheEntries {
				t.Fatalf("addStoreStats did not sum CacheEntries: total=%d goals=%d", st.Total.CacheEntries, st.Goals.CacheEntries)
			}
		})

		t.Run(mode+"_byte_bounded_eviction", func(t *testing.T) {
			t.Setenv(EnvStoreBackend, mode)
			t.Setenv(EnvNexumCacheMB, "1")
			root := t.TempDir()
			b, err := DefaultStoreBackendFromEnv(root, key)
			if err != nil {
				t.Fatalf("DefaultStoreBackendFromEnv: %v", err)
			}
			defer func() {
				if c, ok := b.(interface{ Close() error }); ok {
					_ = c.Close()
				}
			}()
			stores, err := b.OpenSwarmStores("swm-cache-bound")
			if err != nil {
				t.Fatalf("OpenSwarmStores: %v", err)
			}
			// Tighten to 40 KiB total -> Goals gets 5% = 2 KiB, forcing bounded byte evictions.
			applyNexumCacheBudget(stores, 40<<10)
			populateGoals(t, stores, 12)
			st := stores.Stats("swm-cache-bound")
			if st.Total.CacheEvictions == 0 {
				t.Fatalf("expected CacheEvictions > 0 under tight byte cap, got %+v", st.Total)
			}
			if st.Goals.CacheBytes > 4<<10 {
				t.Fatalf("expected Goals CacheBytes bounded near 2 KiB, got %d", st.Goals.CacheBytes)
			}
		})
	}
}

func TestRebalanceNexumCaches_HysteresisAndDynamicFloor(t *testing.T) {
	// 1. Dynamic floor formula at 10, 500, and 4000 active swarms.
	if got := computeDynamicCacheFloor(1536<<20, 10); got != 4<<20 {
		t.Fatalf("floor(1536MiB, 10) = %d, want 4MiB (%d)", got, 4<<20)
	}
	floor500 := computeDynamicCacheFloor(1536<<20, 500)
	if floor500 < 512<<10 || floor500 > 4<<20 || floor500*500 > 1536<<20 {
		t.Fatalf("unexpected floor(1536MiB, 500) = %d (500*floor=%d)", floor500, floor500*500)
	}
	if got := computeDynamicCacheFloor(1536<<20, 4000); got != 512<<10 {
		t.Fatalf("floor(1536MiB, 4000) = %d, want 512KiB (%d)", got, 512<<10)
	}

	// 2. End-to-end LRA trim + actual post-eviction delta accounting + 80%/60s hysteresis restoration.
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	now := time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	mgr.cacheClockNow = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advanceClock := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	// Configure a controlled per-swarm cap (40 MiB) so we can trigger real evictions with modest test data.
	const perSwarmCap = int64(40 << 20)
	mgr.nexumCacheBytesPerSwarm = perSwarmCap

	mkSwarmWithCache := func(label string, depth int, actTime time.Time, goalCount int) *liveSwarm {
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             label,
			GoalPurpose:       "Cache rebalance test " + label,
			CoordinatorConvID: "coord-" + label,
		})
		if err != nil {
			t.Fatalf("InitSwarm(%s): %v", label, err)
		}
		live, _ := mgr.getLiveShallow(snap.SwarmID)
		live.mu.Lock()
		live.depth = depth
		live.mu.Unlock()
		stores, _, rel, err := mgr.acquireSwarmStores(live)
		if err != nil {
			t.Fatalf("acquireSwarmStores(%s): %v", label, err)
		}
		defer rel()
		id, _ := nex.NewIdentity()
		pub, _ := id.Public()
		// Populate Goals + Protocols so cache grows substantially (~600 KiB+ per swarm).
		for i := 0; i < goalCount; i++ {
			gid, gErr := stores.Goals.Create(nex.GoalSpec{
				Nonce:                fmt.Sprintf("%s-g-%d", label, i),
				Purpose:              strings.Repeat("payload-", 30),
				ConstraintsHash:      nex.Hash("c"),
				CompletionPolicyHash: nex.Hash("p"),
				Planners:             []nex.Public{pub},
			})
			if gErr != nil {
				t.Fatalf("Goals.Create: %v", gErr)
			}
			_, _ = stores.Goals.View(gid)
		}
		live.lastActivityUnixNano.Store(actTime.UnixNano())
		return live
	}

	// sOldDeep & sOldRoot share the same oldest timestamp; tie-break MUST trim deeper Depth first!
	tOld := now.Add(-10 * time.Minute)
	tNew := now
	sOldDeep := mkSwarmWithCache("old-deep", 2, tOld, 140)
	sOldRoot := mkSwarmWithCache("old-root", 0, tOld, 140)
	sRecent := mkSwarmWithCache("recent", 0, tNew, 140)

	readBytesAndCap := func(l *liveSwarm) (int64, int64) {
		st, _, rel, ok := mgr.tryAcquireResidentStores(l)
		if !ok {
			t.Fatalf("expected %s resident", l.swarmID)
		}
		defer rel()
		b := st.Stats(l.swarmID).Total.CacheBytes
		l.storesMu.Lock()
		c := l.storesCapBytes
		l.storesMu.Unlock()
		return b, c
	}

	b1, _ := readBytesAndCap(sOldDeep)
	b2, _ := readBytesAndCap(sOldRoot)
	b3, _ := readBytesAndCap(sRecent)
	totalBefore := b1 + b2 + b3
	if b1 <= 0 || b2 <= 0 || b3 <= 0 {
		t.Fatalf("expected non-zero cache bytes, got %d, %d, %d", b1, b2, b3)
	}

	// Set totalCap slightly below totalBefore (e.g. b2+b3 + 10% of b1) so ONLY the LRA deepest swarm needs trimming!
	// Also use a small floor by ensuring totalCap triggers real eviction on sOldDeep.
	// Note: Goals gets 5% of swarm cap, so floorBytes=512KiB gives Goals 25.6 KiB (well below b1!).
	mgr.nexumTotalCacheCapBytes = b2 + b3 + (b1 / 4)
	mgr.rebalanceNexumCaches()

	b1After, cap1After := readBytesAndCap(sOldDeep)
	_, cap2After := readBytesAndCap(sOldRoot)
	_, cap3After := readBytesAndCap(sRecent)

	if cap1After >= perSwarmCap {
		t.Fatalf("expected LRA deepest swarm sOldDeep trimmed below %d, got cap=%d", perSwarmCap, cap1After)
	}
	if b1After >= b1 {
		t.Fatalf("expected sOldDeep actual CacheBytes to drop after trim (%d -> %d)", b1, b1After)
	}
	if cap3After != perSwarmCap {
		t.Fatalf("expected most-recent swarm sRecent untouched (cap=%d want=%d); sOldRoot cap=%d", cap3After, perSwarmCap, cap2After)
	}
	sumAfterTrim := b1After + b2 + b3
	if sumAfterTrim >= totalBefore {
		t.Fatalf("expected total cache bytes reduced (%d -> %d)", totalBefore, sumAfterTrim)
	}

	// Hysteresis Check A: sum > 80% of totalCap (85%) EVEN after 120s -> MUST NOT expand!
	mgr.nexumTotalCacheCapBytes = (sumAfterTrim * 100) / 85
	advanceClock(120 * time.Second)
	mgr.rebalanceNexumCaches()
	_, capAt85Pct := readBytesAndCap(sOldDeep)
	if capAt85Pct != cap1After {
		t.Fatalf("expected NO expansion at 85%% usage (>80%% hysteresis threshold), cap changed %d -> %d", cap1After, capAt85Pct)
	}

	// Hysteresis Check B: sum <= 80% of totalCap, but cooldown < 60s (reset lastCacheTrimAt to now-30s) -> MUST NOT expand!
	mgr.rebalanceMu.Lock()
	mgr.lastCacheTrimAt = now.Add(-30 * time.Second)
	mgr.rebalanceMu.Unlock()
	// Give headroom smaller than total deficit so proportional expansion is distinguishable from snapping!
	mgr.nexumTotalCacheCapBytes = sumAfterTrim + (10 << 20)
	mgr.rebalanceNexumCaches()
	_, capAt30s := readBytesAndCap(sOldDeep)
	if capAt30s != cap1After {
		t.Fatalf("expected NO expansion at 30s (<60s cooldown), cap changed %d -> %d", cap1After, capAt30s)
	}

	// Hysteresis Check C: sum <= 80% AND >= 60s elapsed -> expands PROPORTIONALLY (not straight to 40 MiB)!
	advanceClock(35 * time.Second) // now 65s since last trim
	mgr.rebalanceNexumCaches()
	_, capExpanded := readBytesAndCap(sOldDeep)
	if capExpanded <= cap1After || capExpanded >= perSwarmCap {
		t.Fatalf("expected proportional expansion (%d < cap < %d), got %d", cap1After, perSwarmCap, capExpanded)
	}
}

func TestTerminalChildSwarmRefcountedReleaseAndReopen(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	t.Setenv(EnvStoreBackend, "") // SQLite WAL

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Terminal Child Swarm",
		GoalPurpose:       "Verify ref-counted release and lazy reopen",
		CoordinatorConvID: "conv-child-ref",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID
	live, _ := mgr.getLiveShallow(sid)
	live.depth = 1

	ad, ok := mgr.backend.(*autoDetectStoreBackend)
	if !ok || ad.SQLBackend() == nil {
		t.Fatalf("expected autoDetectStoreBackend with initialized SQLBackend, got %T", mgr.backend)
	}
	sqlB := ad.SQLBackend()

	// 1. Acquire in-flight store reference.
	s1, _, rel1, err := mgr.acquireSwarmStores(live)
	if err != nil {
		t.Fatalf("acquireSwarmStores(1): %v", err)
	}

	// 2. Mark closing while s1 is in flight -> DB MUST stay open and ls.stores non-nil!
	if err := mgr.markSwarmStoresClosing(live); err != nil {
		t.Fatalf("markSwarmStoresClosing: %v", err)
	}
	if !sqlB.HasOpenSwarmDB(sid) {
		t.Fatal("SQLite DB closed prematurely while acquireSwarmStores ref was still in flight")
	}
	if _, err := s1.Goals.View(snap.NexumGoalID); err != nil {
		t.Fatalf("in-flight store read failed while closing deferred: %v", err)
	}

	// 3. Release last in-flight ref -> ls.stores MUST become nil and SQLite DB MUST close!
	rel1()
	live.storesMu.Lock()
	storesAfterClose := live.stores
	live.storesMu.Unlock()
	if storesAfterClose != nil {
		t.Fatal("expected ls.stores == nil after final in-flight release")
	}
	if sqlB.HasOpenSwarmDB(sid) {
		t.Fatal("expected SQLite DB closed once inFlight reached 0")
	}

	// 4. Lazy reopen on read/verify MUST work cleanly and close back down on release!
	s2, _, rel2, err := mgr.acquireSwarmStores(live)
	if err != nil {
		t.Fatalf("acquireSwarmStores(lazy reopen): %v", err)
	}
	if !sqlB.HasOpenSwarmDB(sid) {
		t.Fatal("expected SQLite DB open during lazy reopen")
	}
	if _, err := s2.Goals.View(snap.NexumGoalID); err != nil {
		t.Fatalf("lazy reopened Goals.View failed: %v", err)
	}
	rel2()
	if sqlB.HasOpenSwarmDB(sid) {
		t.Fatal("expected terminal swarm DB released back to closed once lazy reader finished")
	}

	// 5. Concurrent acquire + close stress under -race.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				st, _, rel, aErr := mgr.acquireSwarmStores(live)
				if aErr == nil && st != nil {
					_, _ = st.Goals.View(snap.NexumGoalID)
					rel()
				}
				if id%2 == 0 {
					_ = mgr.markSwarmStoresClosing(live)
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestBuildExecutionAttestation_MetadataHashServerOnlyAndGuard(t *testing.T) {
	// 1. MetadataHash-only attestation (no ProviderFamily/ModelID/CostTier/EscalationRung) MUST NOT return nil!
	att := buildExecutionAttestationWithMetadata(nil, nil, "deadbeef123456")
	if att == nil || att.MetadataHash != "deadbeef123456" {
		t.Fatalf("expected server MetadataHash preserved even when other fields empty, got %+v", att)
	}
	// 2. Untrusted caller override.MetadataHash MUST be stripped / replaced by serverMetadataHash!
	att2 := buildExecutionAttestationWithMetadata(nil, &nex.ExecutionAttestation{
		ProviderFamily: "google",
		MetadataHash:   "spoofed-by-caller",
	}, "")
	if att2 == nil || att2.MetadataHash != "" {
		t.Fatalf("expected untrusted override.MetadataHash stripped, got %+v", att2)
	}
	att3 := buildExecutionAttestationWithMetadata(nil, &nex.ExecutionAttestation{
		MetadataHash: "spoofed-by-caller",
	}, "trusted-server-rollup")
	if att3 == nil || att3.MetadataHash != "trusted-server-rollup" {
		t.Fatalf("expected server MetadataHash to override caller value, got %+v", att3)
	}

	// 3. ReportWork and WitnessReview MUST reject untrusted caller-supplied Attestation.MetadataHash!
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	coordConv := "conv-att-coord"
	snap, _ := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "Attestation Guard", GoalPurpose: "Guard MetadataHash", CoordinatorConvID: coordConv})
	sid := snap.SwarmID
	w1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "work"})
	v1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "verify", StartParked: true})
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: sid, CallerConvID: coordConv, Name: "t_att", Purpose: "p", Witnesses: []string{"v1"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_att", Assignee: "w1"})

	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_att", Content: "ok",
		Attestation: &nex.ExecutionAttestation{MetadataHash: "forged-rollup"},
	}); err == nil {
		t.Fatal("expected ReportWork to reject untrusted caller attestation.metadata_hash")
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_att", Content: "ok",
	}); err != nil {
		t.Fatalf("valid ReportWork: %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_att", Assessment: "ok",
		Attestation: &nex.ExecutionAttestation{MetadataHash: "forged-review-meta"},
	}); err == nil {
		t.Fatal("expected WitnessReview to reject untrusted caller attestation.metadata_hash")
	}
}

func TestSwitchModel_RecursionMaxCostTierRank(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	coordConv := "conv-cost-coord"
	snap, _ := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "Cost Cap", GoalPurpose: "Enforce Recursion.MaxCostTierRank", CoordinatorConvID: coordConv})
	sid := snap.SwarmID
	_, _ = mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Model: "flash-lite", Brief: "work"})

	live, _ := mgr.getLiveShallow(sid)
	live.mu.Lock()
	live.state.Recursion = &RecursionPolicy{MaxCostTierRank: 2}
	live.mu.Unlock()

	// Rank 3/4 (neon-xhigh) MUST be rejected.
	if _, err := mgr.SwitchModel(ctx, sid, coordConv, "w1", "neon-xhigh"); err == nil {
		t.Fatal("expected SwitchModel to neon-xhigh rejected when Recursion.MaxCostTierRank=2")
	}
	// Rank 2 (hydrogen-medium) MUST succeed.
	if _, err := mgr.SwitchModel(ctx, sid, coordConv, "w1", "hydrogen-medium"); err != nil {
		t.Fatalf("expected SwitchModel to hydrogen-medium allowed under MaxCostTierRank=2, got %v", err)
	}
}

type forkCountingLS struct {
	*fakeSwarmLS
	trajGetCalls atomic.Int64
	summarySteps map[string]uint32
}

func (f *forkCountingLS) GetAllCascadeTrajectories(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	sums, err := f.fakeSwarmLS.GetAllCascadeTrajectories(ctx)
	if err != nil {
		return nil, err
	}
	f.fakeSwarmLS.mu.Lock()
	for cid, sc := range f.summarySteps {
		if s, ok := sums[cid]; ok {
			s.StepCount = sc
			sums[cid] = s
		}
	}
	f.fakeSwarmLS.mu.Unlock()
	return sums, nil
}

func (f *forkCountingLS) GetCascadeTrajectory(ctx context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	f.trajGetCalls.Add(1)
	f.fakeSwarmLS.mu.Lock()
	st := f.fakeSwarmLS.statuses[cid]
	f.fakeSwarmLS.mu.Unlock()
	return &lsclient.TrajectorySnapshot{
		CascadeID: cid,
		Status:    st,
		StepCount: 7,
	}, nil
}

func TestHoistedForkFrom_SingleFetchAndGuards(t *testing.T) {
	ctx := context.Background()
	ls := &forkCountingLS{
		fakeSwarmLS:  newFakeSwarmLS(),
		summarySteps: make(map[string]uint32),
	}
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	coordConv := "conv-fork-coord"
	snap, _ := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "Fork Hoist", GoalPurpose: "Hoist ForkFrom", CoordinatorConvID: coordConv})
	sid := snap.SwarmID
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "base"})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Mid-RUNNING fork MUST be rejected!
	ls.fakeSwarmLS.mu.Lock()
	ls.fakeSwarmLS.statuses[w1.ConversationID] = "CASCADE_RUN_STATUS_RUNNING"
	ls.fakeSwarmLS.mu.Unlock()
	if _, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "badrun", N: 3, ForkFrom: "w1", Brief: "should fail",
	}); err == nil || !strings.Contains(err.Error(), "RUNNING") {
		t.Fatalf("expected mid-RUNNING fork rejected, got err=%v", err)
	}

	// 2. Worktree mismatch fork MUST be rejected!
	ls.fakeSwarmLS.mu.Lock()
	ls.fakeSwarmLS.statuses[w1.ConversationID] = "CASCADE_RUN_STATUS_IDLE"
	ls.fakeSwarmLS.mu.Unlock()
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "badwt", Workspace: WorkspaceWorktree, ForkFrom: "w1", Brief: "mismatch",
	}); err == nil || !strings.Contains(err.Error(), "worktree") {
		t.Fatalf("expected worktree fork mismatch rejected, got err=%v", err)
	}

	// 3. Batch spawn of 5 members with ForkFrom="w1" (summary StepCount=0 -> falls back to GetCascadeTrajectory):
	//    MUST call GetCascadeTrajectory ONCE (not 5 times!) and pass ForkStepIndex=6 to all 5!
	ls.trajGetCalls.Store(0)
	batch, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "forked", N: 5, ForkFrom: "w1", Brief: "parallel fork",
	})
	if err != nil || len(batch) != 5 {
		t.Fatalf("SpawnMemberBatch(fork): len=%d err=%v", len(batch), err)
	}
	if calls := ls.trajGetCalls.Load(); calls != 1 {
		t.Fatalf("expected hoisted ForkFrom to call GetCascadeTrajectory ONCE for N=5, got %d", calls)
	}
	ls.fakeSwarmLS.mu.Lock()
	for _, m := range batch {
		p := ls.fakeSwarmLS.started[m.ConversationID]
		if p.ForkFromID != w1.ConversationID || p.ForkStepIndex != 6 {
			ls.fakeSwarmLS.mu.Unlock()
			t.Fatalf("expected ForkFromID=%s ForkStepIndex=6, got %+v", w1.ConversationID, p)
		}
	}
	ls.fakeSwarmLS.mu.Unlock()

	// 4. When IDLE summary already carries StepCount=11, MUST reuse summary with ZERO GetCascadeTrajectory RPCs!
	ls.fakeSwarmLS.mu.Lock()
	ls.summarySteps[w1.ConversationID] = 11
	ls.fakeSwarmLS.mu.Unlock()
	// Wait past 50ms wake cache TTL so fresh summary is read.
	time.Sleep(60 * time.Millisecond)
	ls.trajGetCalls.Store(0)
	batch2, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "fastfork", N: 3, ForkFrom: "w1", Brief: "cached step count",
	})
	if err != nil || len(batch2) != 3 {
		t.Fatalf("SpawnMemberBatch(summary cache): len=%d err=%v", len(batch2), err)
	}
	if calls := ls.trajGetCalls.Load(); calls != 0 {
		t.Fatalf("expected 0 GetCascadeTrajectory calls when IDLE summary provides StepCount, got %d", calls)
	}
	ls.fakeSwarmLS.mu.Lock()
	for _, m := range batch2 {
		if got := ls.fakeSwarmLS.started[m.ConversationID].ForkStepIndex; got != 10 {
			ls.fakeSwarmLS.mu.Unlock()
			t.Fatalf("expected ForkStepIndex=10 from summary cache, got %d", got)
		}
	}
	ls.fakeSwarmLS.mu.Unlock()
}

func TestReadBoardWithOptions_ConcurrentRLockRace(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	coordConv := "conv-rlock-coord"
	snap, _ := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "RLock Board", GoalPurpose: "Concurrent board reads", CoordinatorConvID: coordConv})
	sid := snap.SwarmID
	for i := 0; i < 10; i++ {
		_, _ = mgr.PostBoard(PostBoardRequest{SwarmID: sid, CallerConvID: coordConv, Text: fmt.Sprintf("msg %d", i), Silent: true})
	}
	mgr.Close()

	// Reopen on disk so boardLoaded==false initially, exercising SQLite RLock concurrent reads + writes under -race!
	mgr2, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr2.Close()

	var wg sync.WaitGroup
	for r := 0; r < 12; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if id%2 == 0 {
					_, err := mgr2.ReadBoardWithOptions(ReadBoardOptions{SwarmID: sid, Format: "compact", Limit: 25})
					if err != nil {
						t.Errorf("ReadBoardWithOptions(RLock no-caller): %v", err)
					}
				} else {
					_, err := mgr2.ReadBoardWithOptions(ReadBoardOptions{SwarmID: sid, CallerConvID: coordConv, Kinds: []string{BoardKindChat}, Limit: 25})
					if err != nil {
						t.Errorf("ReadBoardWithOptions(RLock filtered): %v", err)
					}
				}
			}
		}(r)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 15; i++ {
			_, _ = mgr2.PostBoard(PostBoardRequest{SwarmID: sid, CallerConvID: coordConv, Text: fmt.Sprintf("live %d", i), Silent: true})
		}
	}()
	wg.Wait()
}

func TestActiveConvsShards_DirtyWriterSkipsComlinkAndReconcilesOrphans(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()

	// Seed a legacy active_convs.json and an orphan shard before NewManager boots!
	if err := os.WriteFile(filepath.Join(dir, "active_convs.json"), []byte(`{"stale":{"swarm_id":"old"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := activeconv.WriteConvMeta(dir, "conv-orphan-stale", activeconv.Meta{SwarmID: "swm-orphan", MemberName: "ghost"}); err != nil {
		t.Fatal(err)
	}

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Startup ReconcileShards MUST prune orphan shard and delete legacy active_convs.json.
	if _, err := os.Stat(filepath.Join(dir, "active_convs.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected legacy active_convs.json removed at startup, err=%v", err)
	}
	if _, ok, _ := activeconv.ReadConvMeta(dir, "conv-orphan-stale"); ok {
		t.Fatal("expected orphan shard pruned by startup ReconcileShards")
	}

	coordConv := "conv-shard-coord"
	snap, _ := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "Shards", GoalPurpose: "Shard test", CoordinatorConvID: coordConv})
	sid := snap.SwarmID
	// Spawn a Comlink remote member -> synthetic "comlink:..." convID MUST NOT create a shard!
	remoteMem, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "rem1", Role: RoleWorker, Transport: TransportComlink, ComlinkPeer: "peer-1", Brief: "remote",
	})
	if err != nil {
		t.Fatalf("SpawnMember(comlink): %v", err)
	}
	if !strings.HasPrefix(remoteMem.ConversationID, "comlink:") {
		t.Fatalf("expected comlink: convID, got %q", remoteMem.ConversationID)
	}
	entries, err := os.ReadDir(activeconv.ShardsDir(dir))
	if err != nil {
		t.Fatal(err)
	}
	// Only coordinator shard should exist!
	if len(entries) != 1 {
		t.Fatalf("expected exactly 1 shard (coordinator only, skipping comlink:), got %d", len(entries))
	}
	if meta, ok, err := activeconv.ReadConvMeta(dir, coordConv); err != nil || !ok || meta.SwarmID != sid {
		t.Fatalf("expected coordinator shard readable, ok=%v meta=%+v err=%v", ok, meta, err)
	}
}

func TestKeyVault_PublicKeySignDomainAndSealedRationales(t *testing.T) {
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 5)
	}
	path := filepath.Join(t.TempDir(), "vault.enc")
	v, err := OpenKeyVault(path, "swm-kv-test", key)
	if err != nil {
		t.Fatalf("OpenKeyVault: %v", err)
	}
	if _, _, err := v.EnsureIdentity("coordinator"); err != nil {
		t.Fatal(err)
	}
	pub, ok, err := v.PublicKey("coordinator")
	if err != nil || !ok || len(pub.ID()) != 64 {
		t.Fatalf("PublicKey: ok=%v id=%q err=%v", ok, pub.ID(), err)
	}
	payload := struct {
		A string `json:"a"`
		N int    `json:"n"`
	}{A: "delegation", N: 1}
	sig, err := v.SignDomain("coordinator", "nectere/delegation/v1", payload)
	if err != nil || len(sig) != ed25519.SignatureSize {
		t.Fatalf("SignDomain: len=%d err=%v", len(sig), err)
	}
	if err := nex.Verify(pub, "nectere/delegation/v1", payload, sig); err != nil {
		t.Fatalf("expected nex.Verify to accept SignDomain signature, err=%v", err)
	}
	if err := v.PutSealedRationale("acc-1", "v1", "salt-hex-1", "hash-1", "Detailed rationale"); err != nil {
		t.Fatalf("PutSealedRationale: %v", err)
	}

	// Reopen vault from disk and verify persistence.
	v2, err := OpenKeyVault(path, "swm-kv-test", key)
	if err != nil {
		t.Fatalf("reopen KeyVault: %v", err)
	}
	rats := v2.SealedRationales("acc-1")
	if len(rats) != 1 || rats["v1"].Plaintext != "Detailed rationale" || rats["v1"].Salt != "salt-hex-1" {
		t.Fatalf("unexpected SealedRationales after reload: %+v", rats)
	}
}
