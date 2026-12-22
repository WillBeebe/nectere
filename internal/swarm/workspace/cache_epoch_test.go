package workspace

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func TestStatusAndListCache_EpochInvalidationAndStaleWriteRejection(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	dir, ws := t.TempDir(), activeconv.NormalizeWorkspaceKey(t.TempDir())
	c := NewCoordinator(dir, nowFn, nil, nil, nil, nil, nil, nil, nil)
	defer c.Close()

	var dirtyCalls atomic.Int32
	c.SetDirtyPathsReader(func(context.Context, string) ([]string, bool, error) {
		dirtyCalls.Add(1)
		return []string{"pkg/a.go"}, false, nil
	})

	if _, err := c.WorkspaceJoin(WorkspaceJoinRequest{WSKey: ws, CallerConvID: "conv-a", Paths: []string{"pkg/a.go"}}); err != nil {
		t.Fatal(err)
	}

	// Warm statusCache and listCache.
	rep1, err := c.WorkspaceStatus(context.Background(), WorkspaceStatusRequest{WSKey: ws})
	if err != nil {
		t.Fatal(err)
	}
	if len(rep1.Solos) != 1 || dirtyCalls.Load() != 1 {
		t.Fatalf("expected 1 solo and 1 dirty call, got solos=%d dirtyCalls=%d", len(rep1.Solos), dirtyCalls.Load())
	}

	// Repeated calls within freshTTL hit caches without calling dirtyPathsFn again.
	rep2, err := c.WorkspaceStatus(context.Background(), WorkspaceStatusRequest{WSKey: ws})
	if err != nil {
		t.Fatal(err)
	}
	if len(rep2.Solos) != 1 || dirtyCalls.Load() != 1 {
		t.Fatalf("expected statusCache hit with dirtyCalls=1, got solos=%d dirtyCalls=%d", len(rep2.Solos), dirtyCalls.Load())
	}
	list1, err := c.ListActiveWorkspaces(context.Background())
	if err != nil || len(list1) != 1 || dirtyCalls.Load() != 1 {
		t.Fatalf("expected listCache warm using statusCache, got len=%d dirtyCalls=%d err=%v", len(list1), dirtyCalls.Load(), err)
	}
	list2, err := c.ListActiveWorkspaces(context.Background())
	if err != nil || len(list2) != 1 || dirtyCalls.Load() != 1 {
		t.Fatalf("expected listCache hit, got len=%d dirtyCalls=%d err=%v", len(list2), dirtyCalls.Load(), err)
	}

	// Mutating workspace state advances epoch and invalidates status/list caches.
	epochBeforeClaim := c.StateEpoch()
	if _, err := c.WorkspaceClaim(WorkspaceClaimRequest{WSKey: ws, CallerConvID: "conv-b", Paths: []string{"pkg/b.go"}}); err != nil {
		t.Fatal(err)
	}
	if c.StateEpoch() <= epochBeforeClaim {
		t.Fatalf("expected StateEpoch to advance after WorkspaceClaim: before=%d after=%d", epochBeforeClaim, c.StateEpoch())
	}
	rep3, err := c.WorkspaceStatus(context.Background(), WorkspaceStatusRequest{WSKey: ws})
	if err != nil {
		t.Fatal(err)
	}
	if len(rep3.Solos) != 2 {
		t.Fatalf("expected cache miss observing 2 solos, got %d", len(rep3.Solos))
	}
	list3, err := c.ListActiveWorkspaces(context.Background())
	if err != nil || len(list3) != 1 || len(list3[0].Solos) != 2 {
		t.Fatalf("expected listCache miss observing 2 solos, got %+v err=%v", list3, err)
	}

	// Stale in-flight synchronous computation must NOT poison statusCache when epoch advances mid-flight.
	entered := make(chan struct{})
	release := make(chan struct{})
	var blockOnce sync.Once
	c.SetDirtyPathsReader(func(context.Context, string) ([]string, bool, error) {
		blockOnce.Do(func() {
			close(entered)
			<-release
		})
		return []string{"pkg/a.go"}, false, nil
	})
	// Advance past dirtyCache & statusCache freshTTL (and staleTTL) to force synchronous compute.
	advance(workspaceSnapshotStaleTTL + time.Second)
	statusDone := make(chan error, 1)
	go func() {
		_, sErr := c.WorkspaceStatus(context.Background(), WorkspaceStatusRequest{WSKey: ws})
		statusDone <- sErr
	}()
	<-entered
	if _, err := c.WorkspaceNote(WorkspaceNoteRequest{WSKey: ws, CallerConvID: "conv-a", Title: "mid-flight", Body: "advance epoch"}); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-statusDone; err != nil {
		t.Fatal(err)
	}
	// Next call must observe the note written during the in-flight status call.
	repAfterSync, err := c.WorkspaceStatus(context.Background(), WorkspaceStatusRequest{WSKey: ws})
	if err != nil {
		t.Fatal(err)
	}
	if len(repAfterSync.Notes) != 1 || repAfterSync.Notes[0].Title != "mid-flight" {
		t.Fatalf("stale in-flight status poisoned cache: notes=%+v", repAfterSync.Notes)
	}

	// Stale SWR background refresh must NOT poison statusCache when epoch advances during refresh.
	bgEntered := make(chan struct{})
	bgRelease := make(chan struct{})
	var bgOnce sync.Once
	c.SetDirtyPathsReader(func(context.Context, string) ([]string, bool, error) {
		bgOnce.Do(func() {
			close(bgEntered)
			<-bgRelease
		})
		return []string{"pkg/a.go"}, false, nil
	})
	// Move into SWR stale window (freshTTL < age < staleTTL) and clear dirtyCache so bg refresh invokes reader.
	advance(workspaceSnapshotCacheTTL + 100*time.Millisecond)
	c.wsBus.mu.Lock()
	delete(c.wsBus.dirtyCache.entries, ws)
	c.wsBus.mu.Unlock()

	if _, err := c.WorkspaceStatus(context.Background(), WorkspaceStatusRequest{WSKey: ws}); err != nil {
		t.Fatal(err)
	}
	<-bgEntered
	if _, err := c.WorkspaceNote(WorkspaceNoteRequest{WSKey: ws, CallerConvID: "conv-a", Title: "during-bg", Body: "invalidate bg"}); err != nil {
		t.Fatal(err)
	}
	close(bgRelease)
	c.WaitAsync()

	repAfterBG, err := c.WorkspaceStatus(context.Background(), WorkspaceStatusRequest{WSKey: ws})
	if err != nil {
		t.Fatal(err)
	}
	if len(repAfterBG.Notes) != 2 {
		t.Fatalf("stale SWR background refresh poisoned cache: expected 2 notes, got %d", len(repAfterBG.Notes))
	}
}

func TestNotifyWorkspaceLeaseChanged_InvalidatesSnapshotAndDirtyCaches(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	wsA := activeconv.NormalizeWorkspaceKey(filepath.Join(t.TempDir(), "repo-a"))
	wsB := activeconv.NormalizeWorkspaceKey(filepath.Join(t.TempDir(), "repo-b"))

	c := NewCoordinator(dir, func() time.Time { return now }, nil, nil, nil, nil, nil, nil, nil)
	defer c.Close()

	c.SetDirtyPathsReader(func(_ context.Context, wk string) ([]string, bool, error) {
		return []string{"pkg/file.go"}, false, nil
	})

	if _, err := c.WorkspaceJoin(WorkspaceJoinRequest{WSKey: wsA, CallerConvID: "conv-a", Paths: []string{"pkg/file.go"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.WorkspaceJoin(WorkspaceJoinRequest{WSKey: wsB, CallerConvID: "conv-b", Paths: []string{"pkg/file.go"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.WorkspaceStatus(context.Background(), WorkspaceStatusRequest{WSKey: wsA}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.WorkspaceStatus(context.Background(), WorkspaceStatusRequest{WSKey: wsB}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ListActiveWorkspaces(context.Background()); err != nil {
		t.Fatal(err)
	}

	beforeEpoch := c.StateEpoch()
	c.NotifyWorkspaceLeaseChanged("swm-1", []string{wsA})

	if c.StateEpoch() <= beforeEpoch {
		t.Fatalf("expected StateEpoch advance on NotifyWorkspaceLeaseChanged: before=%d after=%d", beforeEpoch, c.StateEpoch())
	}

	c.wsBus.mu.Lock()
	_, dirtyA := c.wsBus.dirtyCache.entries[wsA]
	_, dirtyB := c.wsBus.dirtyCache.entries[wsB]
	_, statusA := c.wsBus.statusCache.entries[wsA+"|dirty=true"]
	listLen := len(c.wsBus.listCache.entries)
	c.wsBus.mu.Unlock()

	if dirtyA {
		t.Fatal("expected dirtyCache entry for wsA invalidated")
	}
	if !dirtyB {
		t.Fatal("expected unrelated dirtyCache entry for wsB preserved")
	}
	if statusA {
		t.Fatal("expected statusCache entry for wsA invalidated")
	}
	if listLen != 0 {
		t.Fatalf("expected listCache cleared, got %d entries", listLen)
	}
}

func TestHookSummaryCache_InvalidatesOnBusEpochTrieEpochAndExpiry(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}

	dir, ws := t.TempDir(), activeconv.NormalizeWorkspaceKey(t.TempDir())
	paths := NewPathIndex()
	c := NewCoordinator(dir, nowFn, paths, nil, nil, nil, nil, nil, nil)
	defer c.Close()

	c.RegisterSwarmWorkspace("swm-peer", "Peer Swarm", "goal", []string{ws})
	if conflict, err := paths.TryAcquire([]string{ws}, LeaseRequest{
		RootSwarmID: "swm-peer", SwarmID: "swm-peer", TaskName: "t1", Assignee: "w1", OwnedPaths: []string{"pkg/a.go"},
	}); err != nil || conflict != nil {
		t.Fatalf("TryAcquire failed: conflict=%+v err=%v", conflict, err)
	}
	if _, err := c.WorkspaceJoin(WorkspaceJoinRequest{
		WSKey: ws, CallerConvID: "conv-solo", Paths: []string{"pkg/s.go"}, TTLSeconds: 60,
	}); err != nil {
		t.Fatal(err)
	}

	out1 := c.BuildWorkspaceContextForHook("conv-caller", "", []string{ws}, "SessionStart", 1)
	if !strings.Contains(out1, "swm-peer") || !strings.Contains(out1, "pkg/s.go") {
		t.Fatalf("expected hook summary with peer swarm and solo claim, got:\n%s", out1)
	}

	c.wsBus.mu.Lock()
	if len(c.wsBus.hookSummaryCache) != 1 {
		c.wsBus.mu.Unlock()
		t.Fatalf("expected 1 hookSummaryCache entry, got %d", len(c.wsBus.hookSummaryCache))
	}
	var summaryKey string
	var cached workspaceHookSummaryEntry
	for k, v := range c.wsBus.hookSummaryCache {
		summaryKey, cached = k, v
	}
	hitSame, okSame := c.wsBus.lookupHookSummaryLocked(summaryKey, cached.busEpoch, cached.trieEpoch, nowFn().UnixNano())
	_, okBusBump := c.wsBus.lookupHookSummaryLocked(summaryKey, cached.busEpoch+1, cached.trieEpoch, nowFn().UnixNano())
	_, okTrieBump := c.wsBus.lookupHookSummaryLocked(summaryKey, cached.busEpoch, cached.trieEpoch+1, nowFn().UnixNano())
	_, okExpired := c.wsBus.lookupHookSummaryLocked(summaryKey, cached.busEpoch, cached.trieEpoch, nowFn().Add(61*time.Second).UnixNano())
	c.wsBus.mu.Unlock()

	if !okSame || hitSame.peerCount != cached.peerCount {
		t.Fatal("expected hookSummaryCache hit at matching epochs and valid expiry")
	}
	if okBusBump {
		t.Fatal("expected hookSummaryCache miss when busEpoch advances")
	}
	if okTrieBump {
		t.Fatal("expected hookSummaryCache miss when trieEpoch advances")
	}
	if okExpired {
		t.Fatal("expected hookSummaryCache miss once minExpiryNano is reached")
	}

	// Acquire a second lease in PathIndex only (trieEpoch advances, busEpoch unchanged).
	prevTrie := paths.Epoch()
	if conflict, err := paths.TryAcquire([]string{ws}, LeaseRequest{
		RootSwarmID: "swm-peer", SwarmID: "swm-peer", TaskName: "t2", Assignee: "w2", OwnedPaths: []string{"pkg/b.go"},
	}); err != nil || conflict != nil {
		t.Fatalf("second TryAcquire failed: conflict=%+v err=%v", conflict, err)
	}
	if paths.Epoch() <= prevTrie {
		t.Fatalf("expected PathIndex epoch to advance: prev=%d cur=%d", prevTrie, paths.Epoch())
	}
	out2 := c.BuildWorkspaceContextForHook("conv-caller", "", []string{ws}, "SessionStart", 1)
	if !strings.Contains(out2, "2w") {
		t.Fatalf("expected updated 2w lease summary after trieEpoch bump, got:\n%s", out2)
	}

	// storeHookSummary must reject writes whose busEpoch or trieEpoch is stale.
	curBus, curTrie := c.StateEpoch(), paths.Epoch()
	c.wsBus.storeHookSummary("stale-bus-key", []string{"stale"}, 1, curBus-1, curTrie, 0, curTrie)
	c.wsBus.storeHookSummary("stale-trie-key", []string{"stale"}, 1, curBus, curTrie-1, 0, curTrie)
	c.wsBus.mu.Lock()
	_, hasStaleBus := c.wsBus.hookSummaryCache["stale-bus-key"]
	_, hasStaleTrie := c.wsBus.hookSummaryCache["stale-trie-key"]
	c.wsBus.mu.Unlock()
	if hasStaleBus || hasStaleTrie {
		t.Fatalf("stale storeHookSummary should be rejected: staleBus=%v staleTrie=%v", hasStaleBus, hasStaleTrie)
	}
}

func TestSeenCacheLRUAndCloseFlushesPendingSeenWrites(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	c := NewCoordinator(dir, func() time.Time { return now }, nil, nil, nil, nil, nil, nil, nil)

	c.wsBus.mu.Lock()
	for i := range maxWorkspaceSeenCache + 10 {
		convID := fmt.Sprintf("conv-%05d", i)
		first := c.wsBus.putSeenCachedLocked(convID, activeconv.WorkspaceSeen{
			ConversationID: convID,
			UpdatedAt:      now,
			Versions:       map[string]uint64{"/repo": uint64(i + 1)},
		})
		if !first {
			c.wsBus.mu.Unlock()
			t.Fatalf("expected firstDiskWrite=true for %s", convID)
		}
	}
	cacheLen, lruLen := len(c.wsBus.seenCache), c.wsBus.seenLRU.Len()
	_, hasOldest := c.wsBus.seenCache["conv-00000"]
	_, hasNewest := c.wsBus.seenCache[fmt.Sprintf("conv-%05d", maxWorkspaceSeenCache+9)]
	c.wsBus.mu.Unlock()

	if cacheLen != maxWorkspaceSeenCache || lruLen != maxWorkspaceSeenCache {
		t.Fatalf("expected seenCache/seenLRU capped at %d, got cache=%d lru=%d", maxWorkspaceSeenCache, cacheLen, lruLen)
	}
	if hasOldest || !hasNewest {
		t.Fatalf("expected oldest evicted and newest retained: hasOldest=%v hasNewest=%v", hasOldest, hasNewest)
	}

	// Schedule debounced write and verify Close() flushes it to disk.
	want := activeconv.WorkspaceSeen{
		ConversationID: "conv-flush",
		UpdatedAt:      now,
		Versions:       map[string]uint64{"/repo": 42},
		BusSeqs:        map[string]uint64{"/repo": 7},
	}
	c.wsBus.scheduleSeenWrite("conv-flush", want, false)
	c.Close()

	got, ok, err := activeconv.ReadWorkspaceSeen(dir, "conv-flush")
	if err != nil || !ok {
		t.Fatalf("expected flushed WorkspaceSeen on disk after Close, ok=%v err=%v", ok, err)
	}
	if got.Versions["/repo"] != 42 || got.BusSeqs["/repo"] != 7 {
		t.Fatalf("flushed WorkspaceSeen mismatch: got=%+v want=%+v", got, want)
	}
}

func TestClaimsEditsAndRemoteLeases_EpochAndAttributionRegression(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	dir, ws := t.TempDir(), activeconv.NormalizeWorkspaceKey(t.TempDir())
	paths := NewPathIndex()
	c := NewCoordinator(dir, func() time.Time { return now }, paths, nil, nil, nil, nil, nil, nil)
	defer c.Close()

	c.SetDirtyPathsReader(func(context.Context, string) ([]string, bool, error) {
		return []string{"pkg/a.go"}, false, nil
	})

	// Join, release, and leave flush soft claims into recentTouches for last_touched attribution.
	if _, err := c.WorkspaceJoin(WorkspaceJoinRequest{WSKey: ws, CallerConvID: "conv-solo", Label: "solo-1", Paths: []string{"pkg/a.go"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.WorkspaceLeave(WorkspaceLeaveRequest{WSKey: ws, CallerConvID: "conv-solo"}); err != nil {
		t.Fatal(err)
	}
	rep, err := c.WorkspaceStatus(context.Background(), WorkspaceStatusRequest{WSKey: ws})
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.DirtyFiles) != 1 || rep.DirtyFiles[0].Scope != "last_touched" || len(rep.DirtyFiles[0].Owners) == 0 {
		t.Fatalf("expected last_touched attribution after leave, got %+v", rep.DirtyFiles)
	}

	// Hard lease overlap via RecordFileEdit posts one notice and respects cooldown.
	if conflict, err := paths.TryAcquire([]string{ws}, LeaseRequest{
		RootSwarmID: "swm-other", SwarmID: "swm-other", TaskName: "t1", Assignee: "w1", OwnedPaths: []string{"pkg/a.go"},
	}); err != nil || conflict != nil {
		t.Fatalf("TryAcquire failed: conflict=%+v err=%v", conflict, err)
	}
	epochBeforeEdit := c.StateEpoch()
	adv1, err := c.RecordFileEdit(FileEditHookRequest{
		ConversationID: "conv-editor",
		WorkspacePaths: []string{ws},
		EditedPath:     filepath.Join(ws, "pkg/a.go"),
	})
	if err != nil || adv1 == nil || len(adv1.Overlaps) != 1 || !adv1.NoticePosted {
		t.Fatalf("expected overlap notice on first edit, got adv=%+v err=%v", adv1, err)
	}
	if c.StateEpoch() <= epochBeforeEdit {
		t.Fatal("expected StateEpoch advance after posting overlap notice")
	}
	adv2, err := c.RecordFileEdit(FileEditHookRequest{
		ConversationID: "conv-editor",
		WorkspacePaths: []string{ws},
		EditedPath:     filepath.Join(ws, "pkg/a.go"),
	})
	if err != nil || adv2 == nil || len(adv2.Overlaps) != 1 || adv2.NoticePosted {
		t.Fatalf("expected overlap notice suppressed within cooldown, got adv=%+v err=%v", adv2, err)
	}

	// Remote announce, lease delta, and peer clear each advance StateEpoch and invalidate statusCache.
	c.wsBus.mu.Lock()
	r := c.wsBus.ensureRoomLocked(ws)
	c.wsBus.updateRoomRepoIdentityLocked(r, repoIdentityInfo{fingerprint: "fp-test-1", branch: "main"}, now)
	c.wsBus.mu.Unlock()

	ep1 := c.StateEpoch()
	c.IngestRemoteWorkspaceAnnounce("peer-1234", "pub-1", RemoteWorkspaceAnnounce{
		RepoFingerprint: "fp-test-1",
		HostLabel:       "mac-b",
		Sessions: []RemoteWorkspaceSession{
			{SessionID: "swm-rem", Kind: "swarm", WritePaths: []string{"pkg/r.go"}, LeaseSeq: 1},
		},
	})
	if c.StateEpoch() <= ep1 {
		t.Fatal("expected StateEpoch advance on IngestRemoteWorkspaceAnnounce")
	}

	ep2 := c.StateEpoch()
	needSync := c.IngestRemoteWorkspaceLeaseDelta("peer-1234", "pub-1", RemoteWorkspaceLeaseDelta{
		RepoFingerprint: "fp-test-1",
		SessionID:       "swm-rem",
		LeaseSeq:        3,
		WritePaths:      []string{"pkg/r.go", "pkg/r2.go"},
	})
	if !needSync || c.StateEpoch() <= ep2 {
		t.Fatalf("expected needFullSync=true and StateEpoch advance on lease delta gap: needSync=%v ep2=%d cur=%d", needSync, ep2, c.StateEpoch())
	}

	ep3 := c.StateEpoch()
	c.ClearRemoteWorkspacePeer("peer-1234")
	if c.StateEpoch() <= ep3 {
		t.Fatal("expected StateEpoch advance on ClearRemoteWorkspacePeer")
	}
}
