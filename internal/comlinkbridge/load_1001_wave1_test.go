package comlinkbridge

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTaskProgressCoalescer_LatestWinsAndIsolatedFromControlSem(t *testing.T) {
	// Fill inboundControlSem completely so any shared path would drop/block.
	filled := 0
	for {
		select {
		case inboundControlSem <- struct{}{}:
			filled++
		default:
			goto drained
		}
	}
drained:
	defer func() {
		for range filled {
			<-inboundControlSem
		}
	}()

	ps := &PeerSessions{}
	defer func() {
		ps.mu.lockInternal()
		ps.closed = true
		ps.mu.unlockInternal()
		ps.closeTaskProgress()
		ps.redialWG.Wait()
	}()

	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	doneLast := make(chan struct{})
	var mu sync.Mutex
	var seen []string
	var onceEnter, onceDone sync.Once

	hook := func(_ context.Context, _ InboundMessageContext, prog RemoteTaskProgress) {
		mu.Lock()
		seen = append(seen, prog.Status)
		mu.Unlock()
		if prog.Status == "step-0" {
			onceEnter.Do(func() { close(firstEntered) })
			<-releaseFirst
		}
		if prog.Status == "step-49" {
			onceDone.Do(func() { close(doneLast) })
		}
	}

	ps.enqueueTaskProgress(context.Background(), InboundMessageContext{}, RemoteTaskProgress{
		SwarmID: "swm-1", MemberName: "w-1", Status: "step-0",
	}, hook)
	select {
	case <-firstEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("task_progress worker did not start while inboundControlSem was full")
	}

	for i := 1; i < 50; i++ {
		ps.enqueueTaskProgress(context.Background(), InboundMessageContext{}, RemoteTaskProgress{
			SwarmID: "swm-1", MemberName: "w-1", Status: fmt.Sprintf("step-%d", i),
		}, hook)
	}
	close(releaseFirst)

	select {
	case <-doneLast:
	case <-time.After(3 * time.Second):
		t.Fatal("latest task_progress update was not delivered")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) >= 20 {
		t.Fatalf("expected coalescing of intermediate updates, got %d deliveries", len(seen))
	}
	if seen[len(seen)-1] != "step-49" {
		t.Fatalf("last delivered status = %q, want step-49", seen[len(seen)-1])
	}
}

func TestCompletedTransferPinnedSurvivesReaper(t *testing.T) {
	ps := &PeerSessions{
		completedXfers: make(map[string]*completedTransferEntry),
	}
	peer := syntheticPeerNumber(11)
	kPinned := scopedTransferKey(peer, "xfer-pinned")
	kOld := scopedTransferKey(peer, "xfer-old")
	staleAt := time.Now().Add(-2 * DefaultTransferTTL)
	ps.completedXfers[kPinned] = &completedTransferEntry{
		kind: ChunkKindGitBundle, memberName: "w-1", data: []byte("bundle"), receivedAt: staleAt, pinned: 1,
	}
	ps.completedXfers[kOld] = &completedTransferEntry{
		kind: ChunkKindGitBundle, memberName: "w-2", data: []byte("old"), receivedAt: staleAt,
	}

	ps.evictStaleTransfers()
	if _, ok := ps.completedXfers[kOld]; ok {
		t.Fatal("expected unpinned stale transfer to be evicted")
	}
	if _, ok := ps.completedXfers[kPinned]; !ok {
		t.Fatal("expected pinned transfer to survive reaper")
	}

	ps.releasePinnedCompletedTransfer(kPinned, "w-1")
	if _, ok := ps.completedXfers[kPinned]; ok {
		t.Fatal("expected pinned transfer to be dropped on release")
	}
}

func TestLookupCachedRepoDir_PreservesEntryOnCanceledCtxAndUsesTTL(t *testing.T) {
	repo := t.TempDir()
	if err := os.Mkdir(filepath.Join(repo, ".git"), 0o700); err != nil {
		t.Fatal(err)
	}
	h := &InboundDaemonHandler{}
	h.rememberRepoDir("fp-abc", repo)

	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if got := h.lookupCachedRepoDir(cctx, "fp-abc"); got != "" {
		t.Fatalf("canceled lookup = %q, want empty", got)
	}
	h.mu.Lock()
	still := h.repoDirCache["fp-abc"]
	h.mu.Unlock()
	if still != repo {
		t.Fatalf("cache entry evicted on canceled ctx: got %q, want %q", still, repo)
	}
	if got := h.lookupCachedRepoDir(context.Background(), "fp-abc"); got != repo {
		t.Fatalf("ttl lookup = %q, want %q", got, repo)
	}

	// Ensure HandleWorkReportCodeSync surfaces ctx.Err() instead of "cannot resolve".
	err := h.HandleWorkReportCodeSync(cctx, InboundMessageContext{PeerNumber: syntheticPeerNumber(1)}, "swm-1", "w-1", "s001", 1, &CodeSyncSpec{
		Mode: CodeSyncModeGitBundle, CommitSHA: strings.Repeat("a", 40), RepoFingerprint: "fp-abc",
	})
	if err == nil || !strings.Contains(err.Error(), "context canceled") {
		t.Fatalf("HandleWorkReportCodeSync(canceled) err = %v, want context canceled", err)
	}
}

func TestPersistCircuitPoint_RejectsStaleSeqOutOfOrder(t *testing.T) {
	dir := t.TempDir()
	st, err := newSQLFederationStore(filepath.Join(dir, "fed.db"), "")
	if err != nil {
		t.Fatalf("newSQLFederationStore: %v", err)
	}
	defer func() { _ = st.Close() }()

	fp := &federationPersistence{store: st}
	peer := syntheticPeerNumber(3)
	fp.persistCircuitPointOrSnapshot(persistedCircuit{PeerNumber: peer, PeerSpec: "newer", UpdatedAt: time.Now().UTC()}, false, persistedFederationState{}, 2)
	fp.persistCircuitPointOrSnapshot(persistedCircuit{PeerNumber: peer, PeerSpec: "stale", UpdatedAt: time.Now().UTC()}, false, persistedFederationState{}, 1)

	snap, err := st.LoadAll()
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	if len(snap.Circuits) != 1 || snap.Circuits[0].PeerSpec != "newer" {
		t.Fatalf("loaded circuits = %+v, want single PeerSpec=newer", snap.Circuits)
	}
}
