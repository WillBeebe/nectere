package swarm

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestMemSubsystems_CleanupManagerV3Maps(t *testing.T) {
	t.Parallel()
	mgr := newTestManagerForMemSubsystems(t)

	_ = mgr.V3Accords()
	_ = mgr.V3AuthorityLogs()

	mgr.storeLocalAuthorityCustodians("swm-v3", "gate-1", map[string]*ThresholdAuthorityCustodian{
		"v1": {},
	})

	if mgr.v3Accords.Load() == nil {
		t.Fatal("expected v3Accords populated before clearRuntimeCachesOnClose")
	}
	if mgr.v3AuthorityLogs.Load() == nil {
		t.Fatal("expected v3AuthorityLogs populated before clearRuntimeCachesOnClose")
	}
	if mgr.localAuthoritySharesOwner.Load() == nil {
		t.Fatal("expected localAuthoritySharesOwner populated before clearRuntimeCachesOnClose")
	}
	if _, ok := mgr.getLocalAuthorityCustodian("swm-v3", "gate-1", "v1"); !ok {
		t.Fatal("expected stored custodian before clearRuntimeCachesOnClose")
	}

	mgr.clearRuntimeCachesOnClose()
	mgr.clearRuntimeCachesOnClose() // idempotent

	if mgr.v3Accords.Load() != nil {
		t.Fatal("v3Accords leaked after clearRuntimeCachesOnClose")
	}
	if mgr.v3AuthorityLogs.Load() != nil {
		t.Fatal("v3AuthorityLogs leaked after clearRuntimeCachesOnClose")
	}
	if mgr.localAuthoritySharesOwner.Load() != nil {
		t.Fatal("localAuthoritySharesOwner leaked after clearRuntimeCachesOnClose")
	}
	if _, ok := mgr.getLocalAuthorityCustodian("swm-v3", "gate-1", "v1"); ok {
		t.Fatal("expected custodian wiped/cleared after clearRuntimeCachesOnClose")
	}
}

func TestMemSubsystems_BoundedAccordCachesAndLazyPaillier(t *testing.T) {
	t.Parallel()
	support := v3.NewAccordSupport(maxAccordCacheEntries)
	for i := range 80 {
		support.StoreSpec(fmt.Sprintf("k-%02d", i), nex.PublicAccordV3Spec{WireGeneration: nex.WireGenerationV3, Nonce: fmt.Sprintf("n-%02d", i)})
	}
	if got := support.SpecLen(); got != maxAccordCacheEntries {
		t.Fatalf("SpecLen() = %d, want %d", got, maxAccordCacheEntries)
	}
	// First 16 should have been evicted; last 64 retained.
	if _, ok := support.Spec("k-00"); ok {
		t.Fatal("expected oldest entry k-00 to be evicted")
	}
	if v, ok := support.Spec("k-16"); !ok || v.Nonce != "n-16" {
		t.Fatalf("expected k-16 to be present, got ok=%v v=%+v", ok, v)
	}
	// Refresh k-16 and insert one more: k-17 should evict, k-16 should remain.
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

	if got := v3.DefaultAccordSupport().MaxCacheEntries(); got != maxAccordCacheEntries {
		t.Fatalf("global accord support cache must be bounded to %d, got %d",
			maxAccordCacheEntries, got)
	}

	// Fresh Paillier pool starts completely idle (0 available, 0 in-flight) until first Acquire.
	pool := v3.NewPaillierKeyPoolForTesting(4, 2, restoreSharedTestPaillierKey3072)
	st := pool.Stats()
	if st.Available != 0 || st.InFlight != 0 {
		t.Fatalf("expected fresh Paillier pool idle before Acquire, got %+v", st)
	}
	tk, err := pool.Acquire()
	if err != nil || tk == nil {
		t.Fatalf("Acquire failed: %v", err)
	}
	pool.Release(tk)

	// Verify openAccordInternal does not evict unclosed AllowProposals policies
	// when >64 AllowProposals accords are opened (bb-22c fail-open regression guard).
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
		if err != nil {
			t.Fatalf("OpenAccord(%s): %v", gateID, err)
		}
		if i == 0 {
			firstAccordID = ac.AccordID
		}
	}
	if _, ok := v3.DefaultAccordSupport().Proposal(accordCacheKey(sid, firstAccordID)); !ok {
		t.Fatalf("expected unclosed policy for first accord %s to never be evicted", firstAccordID)
	}
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_bb22c_00",
		OptionID: "opt_genesis", Rationale: "Should fail closed before proposals close",
	}); err == nil || !strings.Contains(err.Error(), "proposal window") {
		t.Fatalf("expected first accord ballot to fail closed on proposal window after %d opens, got err=%v", totalOpen, err)
	}
	for i := range totalOpen {
		gateID := fmt.Sprintf("g_bb22c_%02d", i)
		if _, err := mgr.ProposeAccordOption(ProposeOptionRequest{
			SwarmID: sid, CallerConvID: convs["v1"], GateID: gateID,
			Option: AccordOptionSpec{ID: "opt_dyn", Title: "Dynamic"},
		}); err != nil {
			t.Fatalf("ProposeAccordOption(%s): %v", gateID, err)
		}
		if _, err := mgr.CloseAccordProposals(CloseProposalsRequest{
			SwarmID: sid, CallerConvID: coordConv, GateID: gateID, Reason: "Close test window",
		}); err != nil {
			t.Fatalf("CloseAccordProposals(%s): %v", gateID, err)
		}
	}
	// Once closed, inserting a fresh entry evicts closed entries back toward cap.
	v3.DefaultAccordSupport().StoreProposal("test-evict-closed:acc-extra", v3.ProposalPolicy{Closed: true})
	if got := v3.DefaultAccordSupport().ProposalLen(); got > maxAccordCacheEntries {
		t.Fatalf("expected closed AccordSupport proposal entries to evict back to <= %d, got %d", maxAccordCacheEntries, got)
	}
	v3.DefaultAccordSupport().ForgetProposal("test-evict-closed:acc-extra")
}

func TestMemSubsystems_KeyVaultSharedAEADAndLazyMaps(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	var keyA, keyB [32]byte
	for i := range keyA {
		keyA[i] = byte(i + 1)
		keyB[i] = byte(i + 99)
	}

	kv1, err := OpenKeyVault(filepath.Join(dir, "v1.enc"), "swm-1", keyA[:])
	if err != nil {
		t.Fatalf("OpenKeyVault v1: %v", err)
	}
	kv2, err := OpenKeyVault(filepath.Join(dir, "v2.enc"), "swm-2", keyA[:])
	if err != nil {
		t.Fatalf("OpenKeyVault v2: %v", err)
	}
	kv3, err := OpenKeyVault(filepath.Join(dir, "v3.enc"), "swm-3", keyB[:])
	if err != nil {
		t.Fatalf("OpenKeyVault v3: %v", err)
	}
	_ = kv3

	// Empty vault handles lookups cleanly without panicking.
	if _, _, ok, err := kv2.Identity("missing"); err != nil || ok {
		t.Fatalf("empty vault Identity = (%v, %v), want false/nil", ok, err)
	}
	if _, _, ok := kv2.Claim("missing"); ok {
		t.Fatal("expected missing claim on empty vault")
	}
	if _, ok := kv2.ClaimV3("missing"); ok {
		t.Fatal("expected missing V3 claim on empty vault")
	}

	// Write across every map lazily and confirm persistence round-trip.
	if _, _, err := kv1.EnsureIdentity("w1"); err != nil {
		t.Fatalf("EnsureIdentity: %v", err)
	}
	if err := kv1.PutClaim("proto-1", nex.ClaimRequest{TaskID: "t1"}, []byte("sig")); err != nil {
		t.Fatalf("PutClaim: %v", err)
	}
	if err := kv1.PutClaimV3("proto-v3-1", nex.TaskClaimV3{TaskID: "t1", Signature: []byte("sig-v3")}); err != nil {
		t.Fatalf("PutClaimV3: %v", err)
	}
	if err := kv1.PutDissentOpenings("acc-1", "w1", map[string][]byte{"opt1": {1, 2, 3}}); err != nil {
		t.Fatalf("PutDissentOpenings: %v", err)
	}
	tk, err := restoreSharedTestPaillierKey3072()
	if err != nil {
		t.Fatalf("restoreSharedTestPaillierKey3072: %v", err)
	}
	if err := kv1.PutTallyKey("acc-1", tk); err != nil {
		t.Fatalf("PutTallyKey: %v", err)
	}
	if err := kv1.PutSealedRationale("acc-1", "w1", "salt", "hash", "rationale"); err != nil {
		t.Fatalf("PutSealedRationale: %v", err)
	}

	reopened, err := OpenKeyVault(filepath.Join(dir, "v1.enc"), "swm-1", keyA[:])
	if err != nil {
		t.Fatalf("reopen v1: %v", err)
	}
	if _, _, ok, err := reopened.Identity("w1"); err != nil || !ok {
		t.Fatalf("Identity after reopen: ok=%v err=%v", ok, err)
	}
	if _, _, ok := reopened.Claim("proto-1"); !ok {
		t.Fatal("Claim missing after reopen")
	}
	if c3, ok := reopened.ClaimV3("proto-v3-1"); !ok || c3.TaskID != "t1" {
		t.Fatalf("ClaimV3 missing/mismatched after reopen: ok=%v claim=%+v", ok, c3)
	}
	if _, ok := reopened.DissentOpening("acc-1", "w1", "opt1"); !ok {
		t.Fatal("DissentOpening missing after reopen")
	}
	if _, err := reopened.RestoreTallyKey("acc-1"); err != nil {
		t.Fatalf("RestoreTallyKey after reopen: %v", err)
	}
	if rats := reopened.SealedRationales("acc-1"); len(rats) != 1 {
		t.Fatalf("SealedRationales len = %d, want 1", len(rats))
	}
}

func TestMemSubsystems_ProofCacheUsageTrackerAndWorkspaceBounds(t *testing.T) {
	t.Parallel()
	if DefaultProofCacheMaxBytes != 4<<20 {
		t.Fatalf("DefaultProofCacheMaxBytes = %d, want %d (4 MiB)", DefaultProofCacheMaxBytes, 4<<20)
	}
	if MaxUsageCacheEntries != 512 {
		t.Fatalf("MaxUsageCacheEntries = %d, want 512", MaxUsageCacheEntries)
	}

	ut := NewUsageTracker()
	for i := range 600 {
		ut.ApplyMonotonicUsage(fmt.Sprintf("conv-%04d", i), lsclient.TokenUsage{InputTokens: int64(i + 1)})
	}
	if got := ut.CacheLen(); got > MaxUsageCacheEntries {
		t.Fatalf("UsageTracker CacheLen = %d > MaxUsageCacheEntries (%d)", got, MaxUsageCacheEntries)
	}

	idx := newPathLeaseIndex()
	for i := range 300 {
		ws := []string{fmt.Sprintf("ws-%d", i)}
		if conflict, err := idx.TryAcquire(ws, workspace.LeaseRequest{
			RootSwarmID: "swm-root",
			SwarmID:     "swm-root",
			TaskName:    fmt.Sprintf("t-%d", i),
			Assignee:    "w1",
			OwnedPaths:  []string{"pkg/a.go"},
		}); err != nil || conflict != nil {
			t.Fatalf("TryAcquire %d: conflict=%+v err=%v", i, conflict, err)
		}
		_ = idx.Snapshot(ws)
		idx.ReleaseTask("swm-root", fmt.Sprintf("t-%d", i))
	}
}

func TestMemSubsystems_BlackboardJSONLDirectBytesDecode(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "bb.jsonl")
	store, err := OpenJSONLBlackboardStore("swm-bb", path)
	if err != nil {
		t.Fatalf("OpenJSONLBlackboardStore: %v", err)
	}
	for i := range 5 {
		if _, err := store.Put(BlackboardEntry{
			ID:     fmt.Sprintf("bb-%d", i),
			Kind:   BlackboardKindFinding,
			Domain: "perf",
			Files:  []string{fmt.Sprintf("pkg/f%d.go", i), "pkg/shared.go"},
			Title:  fmt.Sprintf("Finding %d", i),
			Body:   "zero-clone jsonl decode",
			Author: "w1",
		}); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	// Inject an empty line to exercise sc.Bytes() whitespace skipping.
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	_, _ = f.WriteString("\n   \n")
	_ = f.Close()

	reopened, err := OpenJSONLBlackboardStore("swm-bb", path)
	if err != nil {
		t.Fatalf("reopen JSONL blackboard: %v", err)
	}
	if reopened.Len() != 5 {
		t.Fatalf("reopened Len = %d, want 5", reopened.Len())
	}
	if err := reopened.VerifyChain(); err != nil {
		t.Fatalf("VerifyChain: %v", err)
	}
	got, ok := reopened.GetByID("bb-3")
	if !ok || len(got.Files) != 2 || got.Files[0] != "pkg/f3.go" {
		t.Fatalf("unexpected GetByID(bb-3): ok=%v entry=%+v", ok, got)
	}
}

func TestMemSubsystems_CongestionCompactAndTTLEviction(t *testing.T) {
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
	if !snap.Available || snap.Stale {
		t.Fatalf("expected fresh snapshot, got %+v", snap)
	}
	pa, okA := snap.Lookup("M100", "")
	pb, okB := snap.Lookup("M101", "")
	if !okA || !okB {
		t.Fatalf("Lookup failed: okA=%v okB=%v", okA, okB)
	}
	// Shared single-arm ServingPool shares one ArmWeights map instance.
	if reflect.ValueOf(pa.ArmWeights).Pointer() != reflect.ValueOf(pb.ArmWeights).Pointer() {
		t.Fatal("expected non-composite pools with same ServingPool to share ArmWeights map")
	}

	loader.mu.Lock()
	cacheLenBefore := len(loader.cache)
	loader.mu.Unlock()
	if cacheLenBefore != 1 {
		t.Fatalf("expected 1 cached file entry, got %d", cacheLenBefore)
	}

	// Advancing past congestionCacheEntryTTL must evict CongestionLoader.cache.
	now = now.Add(congestionCacheEntryTTL + time.Second)
	evicted := loader.PruneExpired(now)
	if evicted != 1 {
		t.Fatalf("PruneExpired evicted %d, want 1", evicted)
	}
	loader.mu.Lock()
	cacheLenAfter := len(loader.cache)
	loader.mu.Unlock()
	if cacheLenAfter != 0 {
		t.Fatalf("expected empty CongestionLoader.cache after TTL eviction, got %d", cacheLenAfter)
	}

	// Optional measurement against active profile CongestionROPath if configured and present on host.
	if roCfg := modelprofile.Active().CongestionROPath; roCfg != "" {
		if raw, err := os.ReadFile(roCfg); err == nil {
			var m1, m2 runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&m1)
			realSnap, ok := parseCongestionPicker(roCfg, raw)
			runtime.KeepAlive(realSnap)
			runtime.GC()
			runtime.ReadMemStats(&m2)
			if ok {
				var liveBytes int64
				if m2.HeapInuse >= m1.HeapInuse {
					liveBytes = int64(m2.HeapInuse - m1.HeapInuse)
				}
				t.Logf("picker.json parsed snapshot: pools=%d byEnum=%d byLabel=%d heapInuseDelta=%d",
					len(realSnap.Pools), len(realSnap.ByEnum), len(realSnap.ByLabel), liveBytes)
			}
		}
	}
}

func TestMemSubsystems_ClearOrShrinkMap(t *testing.T) {
	t.Parallel()
	idx := newPathLeaseIndex()
	ws := []string{"ws-shrink"}
	for i := range 300 {
		taskName := fmt.Sprintf("task-%03d", i)
		conflict, err := idx.TryAcquire(ws, workspace.LeaseRequest{
			RootSwarmID: "swm-shrink",
			SwarmID:     "swm-shrink",
			TaskName:    taskName,
			Assignee:    "w1",
			OwnedPaths:  []string{fmt.Sprintf("dir/%s.go", taskName)},
		})
		if err != nil || conflict != nil {
			t.Fatalf("TryAcquire %s: conflict=%+v err=%v", taskName, conflict, err)
		}
	}
	epochBefore := idx.Epoch()
	if leases := idx.Snapshot(ws); len(leases) != 300 {
		t.Fatalf("Snapshot len = %d, want 300", len(leases))
	}
	aff := idx.ReleaseSwarm("swm-shrink")
	if len(aff) != 0 && idx.Epoch() <= epochBefore {
		t.Fatalf("expected epoch advance after ReleaseSwarm")
	}
	if leases := idx.Snapshot(ws); len(leases) != 0 {
		t.Fatalf("expected 0 active leases after ReleaseSwarm, got %d", len(leases))
	}
}

func newTestManagerForMemSubsystems(t *testing.T) *Manager {
	t.Helper()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)
	return mgr
}
