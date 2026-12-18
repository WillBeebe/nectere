package comlinkbridge

import (
	"path/filepath"
	"testing"
)

func TestRunHistoryExportPolicy(t *testing.T) {
	a, b := testPeerNum("expa", "a"), testPeerNum("expb", "b")
	t.Setenv(EnvHistoryDetailPeers, a)
	t.Setenv(EnvHistoryRelayPeers, "")
	cfg, err := RunHistoryConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	s, ps, _ := testIndexSource(t, 1)
	s.cfg.Export = cfg.Export.Clone()
	cfg.Export.DetailPeers[b] = true
	if s.mayShareHistorySnapshots(b) || !s.mayShareHistorySnapshots(a) || s.mayRelayHistory(a) {
		t.Fatal("unexpected grants")
	}
	for _, peer := range []string{a, b} {
		resp := s.historyPage(ps, InboundMessageContext{PeerNumber: peer}, historySyncReqWire{IncludeArchived: true})
		if len(resp.Runs) != 1 || resp.Runs[0].RemoteSnapshotAvailable != (peer == a) || resp.Runs[0].SnapshotCached != (peer == a) {
			t.Fatalf("incorrect detail flags %+v", resp)
		}
	}
	t.Setenv(EnvHistoryRelayPeers, "bad-number")
	if _, err := RunHistoryConfigFromEnv(); err == nil {
		t.Fatal("accepted malformed history permissions")
	}
}

func TestRunHistoryRelayRequiresBothPeers(t *testing.T) {
	s, ps, _ := testIndexSource(t, 0)
	s.cfg.Role = HistoryRoleRegistry
	store, err := OpenRunHistoryStore(filepath.Join(t.TempDir(), "registry.db"), 1024, 100)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	s.store = store
	origin, recipient := testPeerNum("expa", "a"), testPeerNum("expb", "b")
	r := indexRun(1)
	r.OriginPeer = origin
	must(t, SignHistoryRun(ps.daemonID, &r))
	_, err = store.UpsertRun(r)
	must(t, err)
	for _, allow := range []map[string]bool{{}, {origin: true}, {recipient: true}, {origin: true, recipient: true}} {
		s.cfg.Export.RelayPeers = allow
		runs := s.collectServeableRuns(ps, recipient, true)
		if (len(runs) == 1) != (allow[origin] && allow[recipient]) {
			t.Fatalf("relay %v count %d", allow, len(runs))
		}
	}
}
