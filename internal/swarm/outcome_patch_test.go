package swarm

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestOutcomePatch_BoundedVerifiedCacheAndTTL(t *testing.T) {
	outcomePatchCache.reset()
	t.Cleanup(outcomePatchCache.reset)

	now := time.Date(2026, 12, 17, 7, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	outcomePatchCache.nowFn = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	dir := t.TempDir()
	mgr, err := NewManager(newFakeSwarmLS(), dir, dir, nil)
	noErr(t, err, "NewManager")
	t.Cleanup(mgr.Close)

	ctx := context.Background()
	s, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Patch Cache Swarm",
		GoalPurpose:       "Verify bounded outcome patch cache",
		CoordinatorConvID: "conv-patch-coord",
	})
	noErr(t, err, "InitSwarm")

	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s.SwarmID, CallerConvID: "conv-patch-coord",
		Name: "w1", Role: RoleWorker, Brief: "worker", StartParked: true,
	})
	noErr(t, err, "SpawnMember w1")
	v, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s.SwarmID, CallerConvID: "conv-patch-coord",
		Name: "v1", Role: RoleVerifier, Brief: "verifier", StartParked: true,
	})
	noErr(t, err, "SpawnMember v1")

	_, err = mgr.CreateTasksBatch(s.SwarmID, "conv-patch-coord", []CreateTaskRequest{
		{Name: "t1", Purpose: "patch task", Witnesses: []string{"v1"}, Outputs: []string{"output", "patch"}},
	})
	noErr(t, err, "CreateTasksBatch")
	_, err = mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: s.SwarmID, CallerConvID: "conv-patch-coord", TaskName: "t1", Assignee: "w1",
	})
	noErr(t, err, "ClaimTask")

	// Place a multi-byte UTF-8 rune across the 16 KiB page boundary.
	patch := "--- a/file.go\n+++ b/file.go\n"
	patch += strings.Repeat("a", outcomePatchPageBytes-1-len(patch)) + "続き\n" + strings.Repeat("b", 128)
	_, err = mgr.ReportWork(ReportWorkRequest{
		SwarmID: s.SwarmID, CallerConvID: w.ConversationID, TaskName: "t1",
		Content: "done", Summary: "applied patch", Slot: "output",
		AdditionalSlots: map[string]string{"patch": patch},
	})
	noErr(t, err, "ReportWork")
	_, err = mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: s.SwarmID, CallerConvID: v.ConversationID, TaskName: "t1", Assessment: "looks good",
	})
	noErr(t, err, "WitnessReview")
	_, err = mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: s.SwarmID, CallerConvID: "conv-patch-coord", TaskName: "t1", Outcome: "accept",
	})
	noErr(t, err, "ResolveTask")

	snap, ok := mgr.GetSwarmReadOnly(s.SwarmID)
	wantTrue(t, ok && snap != nil, "GetSwarmReadOnly")
	task := snap.Tasks["t1"]
	digest := task.Artifacts["patch"].Digest

	// Page 1: cold miss -> populates cache.
	p1, err := mgr.OutcomePatch(s.SwarmID, "t1", task.Generation, task.ReportHash, digest, 0)
	noErr(t, err, "OutcomePatch page 1")
	wantTrue(t, p1.NextOffset != nil && *p1.NextOffset == outcomePatchPageBytes-1, "p1 next=%v", p1.NextOffset)

	entries, totalBytes, hits, misses := outcomePatchCache.stats()
	wantEq(t, entries, 1, "cache entries after page 1")
	wantEq(t, totalBytes, int64(len(patch)), "cache bytes after page 1")
	wantEq(t, hits, int64(0), "cache hits after page 1")
	wantEq(t, misses, int64(1), "cache misses after page 1")

	// Page 2: warm hit -> zero re-read / re-verify.
	p2, err := mgr.OutcomePatch(s.SwarmID, "t1", task.Generation, task.ReportHash, digest, *p1.NextOffset)
	noErr(t, err, "OutcomePatch page 2")
	wantTrue(t, p2.NextOffset == nil && p1.Content+p2.Content == patch, "reconstructed patch mismatch")

	entries, _, hits, misses = outcomePatchCache.stats()
	wantEq(t, entries, 1, "cache entries after page 2")
	wantEq(t, hits, int64(1), "cache hits after page 2")
	wantEq(t, misses, int64(1), "cache misses after page 2")

	// Mid-rune offset rejected.
	_, err = mgr.OutcomePatch(s.SwarmID, "t1", task.Generation, task.ReportHash, digest, outcomePatchPageBytes)
	wantTrue(t, err == ErrOutcomePatchOffset, "mid-rune offset err=%v", err)

	// Concurrent cached reads under -race.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(off uint64) {
			defer wg.Done()
			if _, gErr := mgr.OutcomePatch(s.SwarmID, "t1", task.Generation, task.ReportHash, digest, off); gErr != nil {
				t.Errorf("concurrent OutcomePatch(%d): %v", off, gErr)
			}
		}(uint64(i%2) * (*p1.NextOffset))
	}
	wg.Wait()

	// Advance past TTL -> entry expires and next read is a miss.
	advance(outcomePatchCacheTTL + time.Second)
	entries, totalBytes, _, _ = outcomePatchCache.stats()
	wantEq(t, entries, 0, "cache entries after TTL")
	wantEq(t, totalBytes, int64(0), "cache bytes after TTL")

	_, err = mgr.OutcomePatch(s.SwarmID, "t1", task.Generation, task.ReportHash, digest, 0)
	noErr(t, err, "OutcomePatch after TTL")
	_, _, _, missesAfterTTL := outcomePatchCache.stats()
	wantTrue(t, missesAfterTTL > misses, "expected miss after TTL")
}

func TestOutcomePatch_CacheEntryAndByteCaps(t *testing.T) {
	c := &verifiedOutcomePatchCache{
		maxEntries: 2,
		maxBytes:   16,
		ttl:        30 * time.Second,
	}
	k1 := outcomePatchCacheKey{swarmID: "s1", digest: "d1", size: 6}
	k2 := outcomePatchCacheKey{swarmID: "s1", digest: "d2", size: 6}
	k3 := outcomePatchCacheKey{swarmID: "s1", digest: "d3", size: 6}

	c.put(k1, []byte("123456"))
	c.put(k2, []byte("abcdef"))
	entries, totalBytes, _, _ := c.stats()
	wantEq(t, entries, 2, "2 entries fit")
	wantEq(t, totalBytes, int64(12), "12 bytes")

	// Inserting k3 must evict k1 (maxEntries=2 and maxBytes=16).
	c.put(k3, []byte("xyz789"))
	entries, totalBytes, _, _ = c.stats()
	wantEq(t, entries, 2, "capped at 2 entries")
	wantEq(t, totalBytes, int64(12), "bytes capped")
	if _, ok := c.get(k1); ok {
		t.Fatal("expected k1 to be evicted")
	}
	if _, ok := c.get(k2); !ok {
		t.Fatal("expected k2 to remain")
	}
	if _, ok := c.get(k3); !ok {
		t.Fatal("expected k3 to remain")
	}

	// Oversized entry (> maxBytes) is not cached.
	kBig := outcomePatchCacheKey{swarmID: "s1", digest: "big", size: 20}
	c.put(kBig, make([]byte, 20))
	if _, ok := c.get(kBig); ok {
		t.Fatal("oversized entry must not be cached")
	}
}

func TestBlackboard_CountBlackboardAndHistoricalEviction(t *testing.T) {
	dir := t.TempDir()
	mgr, err := NewManager(newFakeSwarmLS(), dir, dir, nil)
	noErr(t, err, "NewManager")
	t.Cleanup(mgr.Close)

	ctx := context.Background()
	s, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "BB Count Swarm",
		GoalPurpose:       "Verify CountBlackboard without decoding entry_json",
		CoordinatorConvID: "conv-bb-coord",
	})
	noErr(t, err, "InitSwarm")

	wantEq(t, mgr.CountBlackboard(s.SwarmID, false), 0, "empty blackboard count")

	for i := 0; i < 3; i++ {
		_, err = mgr.PutBlackboardEntry(ctx, PutBlackboardRequest{
			SwarmID: s.SwarmID, CallerConvID: "conv-bb-coord",
			Kind: BlackboardKindFinding, Domain: "perf",
			Title: "Entry", Body: strings.Repeat("payload ", 20),
		})
		noErr(t, err, "PutBlackboardEntry")
	}
	wantEq(t, mgr.CountBlackboard(s.SwarmID, false), 3, "warm blackboard count")

	// Evict historical projection -> ls.blackboard must become nil, yet CountBlackboard still returns 3
	// without re-hydrating ls.blackboard.
	ls, err := mgr.getLiveRaw(s.SwarmID)
	noErr(t, err, "getLiveRaw")
	ls.mu.Lock()
	ls.evictHistoricalProjectionLocked()
	ls.mu.Unlock()

	ls.bbMu.Lock()
	bbNil := ls.blackboard == nil
	ls.bbMu.Unlock()
	wantTrue(t, bbNil, "evictHistoricalProjectionLocked must set ls.blackboard = nil")

	wantEq(t, mgr.CountBlackboard(s.SwarmID, false), 3, "cold CountBlackboard after eviction")

	ls.bbMu.Lock()
	stillNil := ls.blackboard == nil
	ls.bbMu.Unlock()
	wantTrue(t, stillNil, "CountBlackboard must not re-hydrate ls.blackboard")
}

func TestReadTranscriptFile_CapsUncompressedJSONLAt64MiB(t *testing.T) {
	dir := t.TempDir()
	bigPath := filepath.Join(dir, "huge.jsonl")
	f, err := os.Create(bigPath)
	noErr(t, err, "create sparse jsonl")
	noErr(t, f.Truncate(maxTranscriptDecompressedBytes+1), "truncate sparse jsonl")
	noErr(t, f.Close(), "close sparse jsonl")

	_, err = ReadTranscriptFile(bigPath)
	wantErr(t, err)
	wantTrue(t, strings.Contains(err.Error(), "exceeds maximum size"), "unexpected err: %v", err)
}
