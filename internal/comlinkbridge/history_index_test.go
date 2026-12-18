package comlinkbridge

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func indexRun(i int) HistoryRunRecord {
	id := fmt.Sprintf("test-%06d", i)
	when := time.Unix(1750000000+int64(i), 0).UTC()
	return HistoryRunRecord{
		SwarmID: id, Title: "Synthetic history", Status: "completed", BoardSeq: 1,
		CreatedAt: when, UpdatedAt: when, OriginHost: "local",
		SummaryJSON: json.RawMessage(fmt.Sprintf(`{"swarm_id":%q,"status":"completed"}`, id)),
	}
}

type countingIndexProvider struct {
	*stubLocalHistoryProvider
	lists int
}

func (p *countingIndexProvider) ListLocal() []HistoryRunRecord {
	p.lists++
	return p.stubLocalHistoryProvider.ListLocal()
}

func testIndexSource(t testing.TB, n int) (*RunHistoryService, *PeerSessions, *countingIndexProvider) {
	t.Helper()
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	ps := &PeerSessions{daemonID: id, selfNumber: testPeerNum("hidx", "a")}
	local := &countingIndexProvider{stubLocalHistoryProvider: newStubLocalHistoryProvider()}
	for i := range n {
		local.put(indexRun(i), HistorySnapshotRecord{})
	}
	return &RunHistoryService{local: local, hostLabel: "local", hostKind: "codex", cfg: RunHistoryConfig{Role: HistoryRoleLeaf}}, ps, local
}

// Build a complete authorized index in one call for direct comparisons to
// the pre-pagination benchmark. Wire tests below exercise historyPage.
func (s *RunHistoryService) collectServeableRuns(ps *PeerSessions, peer string, archived bool) []HistoryRunRecord {
	w := &historyWalk{includeArchived: archived, relay: s.mayRelayHistory(peer), detail: s.mayShareHistorySnapshots(peer)}
	s.index.mu.Lock()
	defer s.index.mu.Unlock()
	if err := s.buildHistoryWalk(ps, peer, w); err != nil {
		return nil
	}
	return w.runs
}

func TestRunHistoryIndexOneBuildAndSignatureReuse(t *testing.T) {
	s, ps, local := testIndexSource(t, 2001)
	peer := InboundMessageContext{PeerNumber: "leaf"}
	req := historySyncReqWire{IncludeArchived: true}
	for page := 0; page < 10; page++ {
		resp := s.historyPage(ps, peer, req)
		if resp.Error != "" || resp.Total != 2000 || !resp.Truncated || len(resp.Runs) != 200 || resp.HasMore != (page < 9) {
			t.Fatalf("page %d returned total=%d truncated=%t count=%d error=%s", page, resp.Total, resp.Truncated, len(resp.Runs), resp.Error)
		}
		if req.Offset > 0 && resp.Digest != req.PageDigest {
			t.Fatal("page lost the original digest")
		}
		req.Offset += len(resp.Runs)
		req.PageDigest = resp.Digest
	}
	if local.lists != 1 || len(s.index.signed) != 2000 {
		t.Fatalf("built %d lists, %d signatures", local.lists, len(s.index.signed))
	}
	prev := s.index.walks["leaf"]
	unchanged := s.historyPage(ps, peer, historySyncReqWire{KnownDigest: prev.digest, IncludeArchived: true})
	if !unchanged.NotModified || !unchanged.Truncated || len(unchanged.Runs) != 0 {
		t.Fatal("unchanged window not recognized")
	}
	again := s.collectServeableRuns(ps, "leaf", true)
	for i, r := range again {
		if &prev.runs[i].OriginSig[0] != &r.OriginSig[0] {
			t.Fatalf("re-signed unchanged run %s", r.SwarmID)
		}
	}
	rec := indexRun(2000)
	rec.SummaryJSON = json.RawMessage(`{"swarm_id":"test-002000","n":2}`)
	local.put(rec, HistorySnapshotRecord{})
	changed := s.historyPage(ps, peer, historySyncReqWire{KnownDigest: prev.digest, IncludeArchived: true})
	if changed.Digest == prev.digest || &changed.Runs[0].OriginSig[0] == &prev.runs[0].OriginSig[0] || &changed.Runs[1].OriginSig[0] != &prev.runs[1].OriginSig[0] {
		t.Fatal("content-only change should re-sign just its own row")
	}
}

func TestRunHistoryIndexCursorScopeAndExpiry(t *testing.T) {
	s, ps, local := testIndexSource(t, 3)
	tie := indexRun(0)
	tie.UpdatedAt = indexRun(2).UpdatedAt
	local.put(tie, HistorySnapshotRecord{})
	peer := InboundMessageContext{PeerNumber: "leaf", PeerPubID: "key1"}
	first := s.historyPage(ps, peer, historySyncReqWire{Limit: 1})
	if first.Runs[0].SwarmID != indexRun(2).SwarmID {
		t.Fatal("equal timestamps must break ties by descending ID")
	}
	delete(local.runs, tie.SwarmID)
	legacy := s.historyPage(ps, peer, historySyncReqWire{Offset: 1})
	if legacy.Digest != first.Digest || len(legacy.Runs) != 2 || legacy.Runs[0].SwarmID != tie.SwarmID {
		t.Fatal("legacy continuation must keep its view despite deletion")
	}
	req := historySyncReqWire{Offset: 1, PageDigest: first.Digest}
	for _, other := range []InboundMessageContext{{PeerNumber: "other"}, {PeerNumber: "leaf", PeerPubID: "key2"}} {
		if s.historyPage(ps, other, req).Error == "" {
			t.Fatal("cursor reused by a different principal")
		}
	}
	s.cfg.Export.DetailPeers = map[string]bool{}
	if s.historyPage(ps, peer, req).Error == "" {
		t.Fatal("cursor valid after policy change")
	}
	s.cfg.Export.DetailPeers = nil
	s.index.walks["leaf"].expires = time.Time{}
	if s.historyPage(ps, peer, req).Error == "" {
		t.Fatal("expired cursor accepted")
	}
	next := s.historyPage(ps, peer, historySyncReqWire{KnownDigest: first.Digest, Limit: 1})
	if next.Digest == first.Digest || next.Total != 2 {
		t.Fatal("fresh walk should see deletion")
	}
	ps.daemonID, _ = mustRCIdentity(t)
	if s.historyPage(ps, peer, historySyncReqWire{Offset: 1, PageDigest: next.Digest}).Error == "" {
		t.Fatal("continued under a different signer")
	}
	rotated := s.historyPage(ps, peer, historySyncReqWire{KnownDigest: next.Digest})
	pub, err := ps.daemonID.Public()
	must(t, err)
	if rotated.Digest == next.Digest || len(rotated.Runs) != 2 {
		t.Fatal("signer rotation must change digest")
	}
	must(t, VerifyHistoryRun(rotated.Runs[0], pub.ID()))
}

func TestRunHistoryIndexInsertDuringPagination(t *testing.T) {
	source, ps, local := testIndexSource(t, 201)
	pub, err := ps.daemonID.Public()
	must(t, err)
	store, err := OpenRunHistoryStore(filepath.Join(t.TempDir(), "history.db"), 0, 0)
	must(t, err)
	dest := NewRunHistoryService(store, RunHistoryConfig{Enabled: true}, "leaf", "codex", nil, nil)
	defer dest.Close()
	client := &PeerSessions{selfNumber: "leaf"}
	origin := InboundMessageContext{PeerNumber: ps.selfNumber, PeerPubID: pub.ID()}
	inserted := false
	read := func(_ context.Context, _ string, req historySyncReqWire) (historySyncRespWire, error) {
		page := source.historyPage(ps, InboundMessageContext{PeerNumber: "leaf"}, req)
		if !inserted && page.HasMore {
			inserted = true
			local.put(indexRun(201), HistorySnapshotRecord{})
		}
		return page, nil
	}
	for i, want := range []int{201, 202, 202} {
		changed, err := dest.pullHistory(t.Context(), client, origin, read)
		must(t, err)
		if !inserted || store.Count() != want || changed != (i < 2) || local.lists != i+1 {
			t.Fatalf("pull %d: rows=%d changed=%v builds=%d", i, store.Count(), changed, local.lists)
		}
	}
	if _, ok := dest.HasRun(indexRun(201).SwarmID); !ok {
		t.Fatal("next refresh skipped the newest run")
	}
}

func TestRunHistoryIndexRetryAndAtomicCommit(t *testing.T) {
	source, ps, local := testIndexSource(t, 201)
	pub, err := ps.daemonID.Public()
	must(t, err)
	store, err := OpenRunHistoryStore(filepath.Join(t.TempDir(), "history.db"), 0, 0)
	must(t, err)
	dest := NewRunHistoryService(store, RunHistoryConfig{Enabled: true}, "leaf", "codex", nil, nil)
	defer dest.Close()
	origin := InboundMessageContext{PeerNumber: ps.selfNumber, PeerPubID: pub.ID()}
	leaf := InboundMessageContext{PeerNumber: "leaf"}
	client := &PeerSessions{selfNumber: "leaf"}
	mix := true
	read := func(_ context.Context, _ string, req historySyncReqWire) (historySyncRespWire, error) {
		page := source.historyPage(ps, leaf, req)
		if mix && req.Offset > 0 {
			local.put(indexRun(201), HistorySnapshotRecord{})
			page.Digest = "changed-during-walk"
		}
		return page, nil
	}
	_, err = dest.pullHistory(t.Context(), client, origin, read)
	if !errors.Is(err, errHistoryIndexChanged) || local.lists != historySyncAttempts || store.Count() != 0 || dest.peerDigests[ps.selfNumber] != "" {
		t.Fatalf("mixed generations should stop after %d attempts with no commit, got %d and %v", historySyncAttempts, local.lists, err)
	}
	mix = false
	_, err = store.db.Exec(`CREATE TRIGGER fail_end BEFORE INSERT ON history_runs WHEN NEW.swarm_id = 'test-000000' BEGIN SELECT RAISE(ABORT, 'synthetic error'); END`)
	must(t, err)
	_, err = dest.pullHistory(t.Context(), client, origin, read)
	if err == nil || store.Count() != 0 || dest.peerDigests[ps.selfNumber] != "" {
		t.Fatal("write failure should roll back the window without committing the digest")
	}
	_, err = store.db.Exec(`DROP TRIGGER fail_end`)
	must(t, err)
	changed, err := dest.pullHistory(t.Context(), client, origin, read)
	must(t, err)
	if !changed || store.Count() != 202 || dest.peerDigests[ps.selfNumber] == "" {
		t.Fatal("failed walk did not converge on retry")
	}
	changed, err = dest.pullHistory(t.Context(), client, origin, read)
	must(t, err)
	if changed || store.Count() != 202 {
		t.Fatal("unchanged retry wrote to store")
	}
}

func TestRunHistoryIndexRefreshTieAndHintRetraction(t *testing.T) {
	source, ps, local := testIndexSource(t, 2)
	pub, err := ps.daemonID.Public()
	must(t, err)
	origin := InboundMessageContext{PeerNumber: ps.selfNumber, PeerPubID: pub.ID()}
	leaf := InboundMessageContext{PeerNumber: "leaf"}
	client := &PeerSessions{selfNumber: leaf.PeerNumber}
	path := filepath.Join(t.TempDir(), "history.db")
	// A v1 cache must remain usable across the provenance migration.
	db, err := sql.Open("sqlite", path)
	must(t, err)
	_, err = db.Exec(strings.Replace(runHistorySQLSchema, "pull_peer TEXT NOT NULL DEFAULT '',", "", 1))
	must(t, err)
	must(t, db.Close())
	store, err := OpenRunHistoryStore(path, 0, 0)
	must(t, err)
	dest := NewRunHistoryService(store, RunHistoryConfig{Enabled: true}, "leaf", "codex", nil, nil)
	defer dest.Close()
	read := func(_ context.Context, _ string, req historySyncReqWire) (historySyncRespWire, error) {
		return source.historyPage(ps, leaf, req), nil
	}
	refresh := func(want bool) {
		t.Helper()
		changed, err := dest.pullHistory(t.Context(), client, origin, read)
		must(t, err)
		if changed != want {
			t.Fatalf("refresh changed = %t, want %t", changed, want)
		}
	}
	get := func(i int) HistoryRunRecord {
		t.Helper()
		rec, found, err := store.GetRun(indexRun(i).SwarmID)
		must(t, err)
		if !found {
			t.Fatal("missing row")
		}
		must(t, VerifyHistoryRun(rec, pub.ID()))
		return rec
	}
	refresh(true)
	old := get(0)
	if !old.RemoteSnapshotAvailable || old.SnapshotCached {
		t.Fatal("expected remote availability only")
	}
	rec := indexRun(0)
	rec.SummaryJSON = json.RawMessage(`{"swarm_id":"test-000000","value":2}`)
	local.put(rec, HistorySnapshotRecord{})
	refresh(true)
	refresh(false)
	if !bytes.Equal(get(0).SummaryJSON, rec.SummaryJSON) {
		t.Fatal("equal-version refresh advanced the digest without the content")
	}
	snap := HistorySnapshotRecord{SwarmID: rec.SwarmID, OriginPeer: ps.selfNumber,
		OriginHost: rec.OriginHost, OriginHostKind: "codex", BoardSeq: 1, UpdatedAt: rec.UpdatedAt, PayloadJSON: rec.SummaryJSON}
	must(t, SignHistorySnapshot(ps.daemonID, &snap))
	_, err = store.UpsertSnapshot(snap)
	must(t, err)
	source.cfg.Export.DetailPeers = map[string]bool{}
	refresh(true)
	refresh(false)
	if r := get(0); r.RemoteSnapshotAvailable || !r.SnapshotCached || r.SnapshotSHA256 != snap.SHA256 {
		t.Fatal("withdrawal did not preserve the independent local cache")
	}
	if r := get(1); r.RemoteSnapshotAvailable || r.SnapshotCached || r.SnapshotSHA256 != "" {
		t.Fatal("remote availability remained after withdrawal")
	}
	// A late push, even with a newer snapshot hint, cannot reverse a pull.
	old.SnapshotBoardSeq = 2
	changed, err := store.UpsertRun(old)
	must(t, err)
	if changed {
		t.Fatal("late push overwrote equal-version content")
	}
	must(t, dest.Close())
	store, err = OpenRunHistoryStore(path, 0, 0)
	must(t, err)
	defer store.Close()
	changed, err = store.upsertRuns([]HistoryRunRecord{old}, "relay")
	must(t, err)
	if changed || !bytes.Equal(get(0).SummaryJSON, rec.SummaryJSON) || get(0).RemoteSnapshotAvailable {
		t.Fatal("relay displaced persisted origin authority")
	}
	old.BoardSeq--
	old.UpdatedAt = old.UpdatedAt.Add(time.Minute)
	must(t, SignHistoryRun(ps.daemonID, &old))
	changed, err = store.upsertRuns([]HistoryRunRecord{old}, ps.selfNumber)
	must(t, err)
	if changed || get(0).BoardSeq != rec.BoardSeq {
		t.Fatal("direct refresh rewound the board")
	}
}

func TestRunHistoryIndexSmallCache(t *testing.T) {
	source, ps, _ := testIndexSource(t, 3)
	pub, err := ps.daemonID.Public()
	must(t, err)
	store, err := OpenRunHistoryStore(filepath.Join(t.TempDir(), "history.db"), 0, 2)
	must(t, err)
	dest := NewRunHistoryService(store, RunHistoryConfig{Enabled: true}, "leaf", "codex", nil, nil)
	defer dest.Close()
	origin := InboundMessageContext{PeerNumber: ps.selfNumber, PeerPubID: pub.ID()}
	client := &PeerSessions{selfNumber: "leaf"}
	_, err = dest.pullHistory(t.Context(), client, origin, func(_ context.Context, _ string, req historySyncReqWire) (historySyncRespWire, error) {
		return source.historyPage(ps, InboundMessageContext{PeerNumber: "leaf"}, req), nil
	})
	must(t, err)
	if store.Count() != 2 || !dest.peerTruncated[ps.selfNumber] || dest.peerDigests[ps.selfNumber] != "" {
		t.Fatal("expected a bounded prefix without acknowledging the unseen tail")
	}
}

func TestRunHistoryIndexSerializesPeerPulls(t *testing.T) {
	source, ps, _ := testIndexSource(t, 1)
	pub, err := ps.daemonID.Public()
	must(t, err)
	store, err := OpenRunHistoryStore(filepath.Join(t.TempDir(), "history.db"), 0, 0)
	must(t, err)
	dest := NewRunHistoryService(store, RunHistoryConfig{Enabled: true}, "leaf", "codex", nil, nil)
	defer dest.Close()
	origin := InboundMessageContext{PeerNumber: ps.selfNumber, PeerPubID: pub.ID()}
	client := &PeerSessions{selfNumber: "leaf"}
	entered, release, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		_, err := dest.pullHistory(t.Context(), client, origin, func(_ context.Context, _ string, req historySyncReqWire) (historySyncRespWire, error) {
			close(entered)
			<-release
			return source.historyPage(ps, InboundMessageContext{PeerNumber: "leaf"}, req), nil
		})
		result <- err
	}()
	<-entered
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	second := false
	_, err = dest.pullHistory(ctx, client, origin, func(context.Context, string, historySyncReqWire) (historySyncRespWire, error) {
		second = true
		return historySyncRespWire{}, nil
	})
	close(release)
	must(t, <-result)
	if second || !errors.Is(err, context.Canceled) || store.Count() != 1 {
		t.Fatalf("overlapping refresh did not wait for the peer: %t %v", second, err)
	}
}

func BenchmarkRunHistoryIndex(b *testing.B) {
	source, ps, _ := testIndexSource(b, 2000)
	peer := InboundMessageContext{PeerNumber: "leaf"}
	for _, mode := range []string{"cold_10_pages", "unchanged"} {
		b.Run(mode, func(b *testing.B) {
			first := source.historyPage(ps, peer, historySyncReqWire{IncludeArchived: true})
			b.ReportAllocs()
			for b.Loop() {
				if mode == "unchanged" {
					if !source.historyPage(ps, peer, historySyncReqWire{KnownDigest: first.Digest, IncludeArchived: true}).NotModified {
						b.Fatal("not recognized")
					}
					continue
				}
				source.index.signed = nil
				req := historySyncReqWire{IncludeArchived: true}
				for range 10 {
					resp := source.historyPage(ps, peer, req)
					if resp.Error != "" || len(resp.Runs) != 200 {
						b.Fatal("invalid page")
					}
					req.Offset += len(resp.Runs)
					req.PageDigest = resp.Digest
				}
			}
		})
	}
}
