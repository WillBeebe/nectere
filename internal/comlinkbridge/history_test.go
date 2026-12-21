package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type stubLocalHistoryProvider struct {
	mu       sync.Mutex
	runs     map[string]HistoryRunRecord
	snaps    map[string]HistorySnapshotRecord
	snapHits atomic.Int64
}

func newStubLocalHistoryProvider() *stubLocalHistoryProvider {
	return &stubLocalHistoryProvider{
		runs:  make(map[string]HistoryRunRecord),
		snaps: make(map[string]HistorySnapshotRecord),
	}
}

func (p *stubLocalHistoryProvider) put(rec HistoryRunRecord, snap HistorySnapshotRecord) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.runs[rec.SwarmID] = rec
	if len(snap.PayloadJSON) > 0 {
		p.snaps[rec.SwarmID] = snap
	}
}

func (p *stubLocalHistoryProvider) ListLocal() []HistoryRunRecord {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]HistoryRunRecord, 0, len(p.runs))
	for _, r := range p.runs {
		out = append(out, r)
	}
	return out
}

func (p *stubLocalHistoryProvider) GetLocal(swarmID string) (HistoryRunRecord, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	r, ok := p.runs[swarmID]
	return r, ok
}

func (p *stubLocalHistoryProvider) BuildLocalSnapshot(swarmID string) (HistorySnapshotRecord, bool) {
	p.snapHits.Add(1)
	p.mu.Lock()
	defer p.mu.Unlock()
	s, ok := p.snaps[swarmID]
	return s, ok
}

func (p *stubLocalHistoryProvider) IsLocal(swarmID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.runs[swarmID]
	return ok
}

func TestRunHistoryStore_MonotonicSignVerifyAndLRU(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), RunHistoryDBFilename)
	store, err := OpenRunHistoryStore(dbPath, 1024, 100)
	must(t, err)

	idA, pubA := mustRCIdentity(t)
	idB, pubB := mustRCIdentity(t)
	peerA := testPeerNum("hsta", "a")
	now := time.Now().UTC().Truncate(time.Microsecond)

	rec := HistoryRunRecord{
		SwarmID:     "swm-1",
		OriginPeer:  peerA,
		OriginHost:  "worker-1",
		Title:       "Alpha",
		Status:      swarm.SwarmStatusActive,
		BoardSeq:    5,
		CreatedAt:   now.Add(-time.Minute),
		UpdatedAt:   now,
		SummaryJSON: json.RawMessage(`{"swarm_id":"swm-1","title":"Alpha","status":"active"}`),
	}
	must(t, SignHistoryRun(idA, &rec))
	must(t, VerifyHistoryRun(rec, pubA.ID()))
	check(t, errors.Is(VerifyHistoryRun(rec, pubB.ID()), ErrHistoryOriginMismatch), "wrong expectedPubID must fail")

	tampered := rec
	tampered.Title = "Tampered"
	tampered.OriginHost = "evil-host"
	check(t, errors.Is(VerifyHistoryRun(tampered, pubA.ID()), ErrHistorySignatureInvalid), "tampered run must fail verify")

	changed, err := store.UpsertRun(rec)
	must(t, err)
	check(t, changed, "initial insert should report changed")

	// Stale board_seq ignored.
	stale := rec
	stale.BoardSeq = 4
	changed, err = store.UpsertRun(stale)
	must(t, err)
	check(t, !changed, "older board_seq must not overwrite")

	// Terminal beats active at identical seq/time.
	term := rec
	term.Status = swarm.SwarmStatusCompleted
	term.SummaryJSON = json.RawMessage(`{"swarm_id":"swm-1","title":"Alpha","status":"completed"}`)
	must(t, SignHistoryRun(idA, &term))
	changed, err = store.UpsertRun(term)
	must(t, err)
	check(t, changed, "terminal status must beat active on tie")

	// Different origin key cannot hijack existing swarm_id.
	hijack := term
	hijack.BoardSeq = 99
	must(t, SignHistoryRun(idB, &hijack))
	_, err = store.UpsertRun(hijack)
	check(t, errors.Is(err, ErrHistoryOriginMismatch), "hijack must fail, got %v", err)

	// Snapshot sign/verify + LRU eviction (budget 1024 bytes).
	makeSnap := func(sid string, fill string, sz int) HistorySnapshotRecord {
		payload := json.RawMessage(`{"swarm":{"swarm_id":"` + sid + `"},"pad":"` + strings.Repeat(fill, sz) + `"}`)
		s := HistorySnapshotRecord{
			SwarmID:     sid,
			OriginPeer:  peerA,
			OriginHost:  "worker-1",
			BoardSeq:    1,
			UpdatedAt:   now,
			PayloadJSON: payload,
		}
		must(t, SignHistorySnapshot(idA, &s))
		must(t, VerifyHistorySnapshot(s, pubA.ID()))
		return s
	}
	s1 := makeSnap("swm-s1", "a", 400)
	s2 := makeSnap("swm-s2", "b", 400)
	s3 := makeSnap("swm-s3", "c", 400)
	_, err = store.UpsertSnapshot(s1)
	must(t, err)
	time.Sleep(2 * time.Millisecond)
	_, err = store.UpsertSnapshot(s2)
	must(t, err)
	time.Sleep(2 * time.Millisecond)
	// Touch s1 so s2 becomes the LRU victim.
	_, ok, err := store.GetSnapshot("swm-s1")
	must(t, err)
	check(t, ok, "s1 should exist")
	time.Sleep(2 * time.Millisecond)
	_, err = store.UpsertSnapshot(s3)
	must(t, err)

	_, ok1, _ := store.GetSnapshot("swm-s1")
	_, ok2, _ := store.GetSnapshot("swm-s2")
	_, ok3, _ := store.GetSnapshot("swm-s3")
	check(t, ok1 && !ok2 && ok3, "expected s2 evicted by LRU; got s1=%v s2=%v s3=%v", ok1, ok2, ok3)

	// Persistence across reopen.
	must(t, store.Close())
	reopened, err := OpenRunHistoryStore(dbPath, 1024, 100)
	must(t, err)
	defer reopened.Close()
	got, ok, err := reopened.GetRun("swm-1")
	must(t, err)
	check(t, ok && got.Status == swarm.SwarmStatusCompleted && got.OriginHost == "worker-1", "unexpected reopened run: %+v", got)
}

func TestRunHistorySignedRelayPreservesEmptyMetadata(t *testing.T) {
	store, err := OpenRunHistoryStore(filepath.Join(t.TempDir(), "registry.db"), 4096, 10)
	must(t, err)
	defer store.Close()
	id, pub := mustRCIdentity(t)
	origin := testPeerNum("origin", "a")
	meta := InboundMessageContext{PeerNumber: origin, PeerPubID: pub.ID()}
	ps := &PeerSessions{circuits: map[string]*hostCircuit{origin: {capacity: HostCapacity{HostLabel: "observed-host"}}}}
	svc := &RunHistoryService{store: store, ps: ps, cfg: RunHistoryConfig{Enabled: true, Role: HistoryRoleRegistry}}
	for i, host := range []string{"", "signed-host"} {
		run := indexRun(i)
		run.OriginPeer, run.OriginHost, run.OriginHostKind = origin, host, "codex"
		must(t, SignHistoryRun(id, &run))
		// A snapshot can omit metadata that its corresponding summary carries.
		snap := HistorySnapshotRecord{SwarmID: run.SwarmID, OriginPeer: origin, PayloadJSON: json.RawMessage(`{"tasks":[]}`)}
		must(t, SignHistorySnapshot(id, &snap))
		raw, err := json.Marshal(historyPushWire{Runs: []HistoryRunRecord{run}, Snapshot: &snap})
		must(t, err)
		svc.handlePush(t.Context(), meta, raw)
		gotRun, ok, err := store.GetRun(run.SwarmID)
		must(t, err)
		check(t, ok && gotRun.OriginHost == host, "registry rewrote origin host %q to %q", host, gotRun.OriginHost)
		must(t, VerifyHistoryRun(gotRun, pub.ID()))
		gotSnap, ok, err := store.GetSnapshot(run.SwarmID)
		must(t, err)
		check(t, ok && gotSnap.OriginHost == "" && gotSnap.OriginHostKind == "" && gotSnap.UpdatedAt.IsZero(),
			"registry filled in signed snapshot metadata")
		must(t, VerifyHistorySnapshot(gotSnap, pub.ID()))
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestRunHistorySync_RegistryBackfillLazySnapshotAndSpill(t *testing.T) {
	isolateComlinkEnv(t)
	t.Setenv(EnvHistoryEnabled, "")
	t.Setenv(EnvHistoryRole, "")
	t.Setenv(EnvHistoryRegistry, "")
	t.Setenv(EnvHistoryPeers, "")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	peerReg := testPeerNum("hreg", "r")
	peerLeafA := testPeerNum("hlfa", "a")
	peerLeafB := testPeerNum("hlfb", "b")
	idReg, pubReg := mustRCIdentity(t)
	idA, pubA := mustRCIdentity(t)
	idB, pubB := mustRCIdentity(t)

	regDBPath := filepath.Join(t.TempDir(), "reg-history.db")
	regStore, err := OpenRunHistoryStore(regDBPath, DefaultRegistryHistorySnapshotMaxBytes, 1000)
	must(t, err)

	// Phase 1: Leaf A connects to Registry (via explicit history peers ONLY, no workspace/parent/worker allowlists).
	epA, epReg1 := startDuplexPair(t, peerLeafA, peerReg, "worker-1", "hub-host")
	brA := startTestBridge(t, epA.client, nil, "", nil, FederationOptions{
		DataDir: t.TempDir(), SelfNumber: peerLeafA, DaemonIdentity: &idA, HostLabel: "worker-1",
		RedialBaseDelay: 10 * time.Millisecond, RedialMaxDelay: 30 * time.Millisecond,
	})
	brReg1 := startTestBridge(t, epReg1.client, nil, "", nil, FederationOptions{
		DataDir: t.TempDir(), SelfNumber: peerReg, DaemonIdentity: &idReg, HostLabel: "hub-host",
		RedialBaseDelay: 10 * time.Millisecond, RedialMaxDelay: 30 * time.Millisecond,
	})
	// Ensure packet mesh is initialized for >44 KiB snapshot spill.
	brA.initDefaultPacketMesh()
	brReg1.initDefaultPacketMesh()

	regCfg := RunHistoryConfig{
		Enabled:          true,
		Role:             HistoryRoleRegistry,
		ExplicitPeers:    map[string]string{peerLeafA: pubA.ID(), peerLeafB: pubB.ID()},
		HasExplicitPeers: true,
	}
	leafACfg := RunHistoryConfig{
		Enabled:      true,
		Role:         HistoryRoleLeaf,
		RegistryPeer: peerReg,
		RegistryPin:  pubReg.ID(),
	}
	brA.Federation.SetRunHistoryConfig(leafACfg)
	brReg1.Federation.SetRunHistoryConfig(regCfg)
	regSvc1 := NewRunHistoryService(regStore, regCfg, "hub-host", "antigravity", nil, nil)
	regSvc1.AttachBridge(brReg1)

	localA := newStubLocalHistoryProvider()
	now := time.Now().UTC().Truncate(time.Microsecond)
	bigPad := strings.Repeat("Z", 65*1024)
	largePayload := json.RawMessage(`{"swarm":{"swarm_id":"swm-large","title":"Big Run","status":"completed","coordinator_conversation_id":"","members":{},"tasks":{}},"pad":"` + bigPad + `"}`)
	localA.put(
		HistoryRunRecord{
			SwarmID: "swm-small", Title: "Small Run", Status: swarm.SwarmStatusCompleted,
			BoardSeq: 3, CreatedAt: now.Add(-time.Minute), UpdatedAt: now.Add(-time.Second),
			SummaryJSON: json.RawMessage(`{"swarm_id":"swm-small","title":"Small Run","status":"completed","board_seq":3}`),
		},
		HistorySnapshotRecord{
			SwarmID: "swm-small", BoardSeq: 3, UpdatedAt: now.Add(-time.Second),
			PayloadJSON: json.RawMessage(`{"swarm":{"swarm_id":"swm-small","title":"Small Run","status":"completed"}}`),
		},
	)
	localA.put(
		HistoryRunRecord{
			SwarmID: "swm-large", Title: "Big Run", Status: swarm.SwarmStatusCompleted,
			BoardSeq: 12, CreatedAt: now.Add(-2 * time.Minute), UpdatedAt: now,
			SummaryJSON: json.RawMessage(`{"swarm_id":"swm-large","title":"Big Run","status":"completed","board_seq":12}`),
		},
		HistorySnapshotRecord{
			SwarmID: "swm-large", BoardSeq: 12, UpdatedAt: now,
			PayloadJSON: largePayload,
		},
	)

	storeA, err := OpenRunHistoryStore(filepath.Join(t.TempDir(), "a.db"), DefaultLeafHistorySnapshotMaxBytes, 1000)
	must(t, err)
	svcA := NewRunHistoryService(storeA, leafACfg, "worker-1", "antigravity", localA, nil)
	svcA.AttachBridge(brA)

	waitForCondition(t, 5*time.Second, "leaf A circuit online with registry", func() bool {
		info, ok := brA.Federation.CircuitInfo(peerReg)
		return ok && info.State == CircuitOnline && info.HelloVerified
	})

	// Wait for Leaf A to dial registry and backfill both summaries + >44 KiB spilled snapshot.
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		_, okS, _ := regStore.GetSnapshot("swm-small")
		_, okL, _ := regStore.GetSnapshot("swm-large")
		if okS && okL && regStore.Count() == 2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	_, okS, _ := regStore.GetSnapshot("swm-small")
	_, okL, _ := regStore.GetSnapshot("swm-large")
	brA.Federation.mu.Lock()
	var capsA []string
	if c := brA.Federation.circuits[peerReg]; c != nil {
		capsA = append([]string(nil), c.peerCapabilities...)
	}
	brA.Federation.mu.Unlock()
	check(t, okS && okL && regStore.Count() == 2,
		"registry missing backfill: count=%d okS=%v okL=%v snapHits=%d capsA=%v onlineA=%+v onlineR=%+v",
		regStore.Count(), okS, okL, localA.snapHits.Load(), capsA, brA.Federation.onlineHistoryPeers(), brReg1.Federation.onlineHistoryPeers())

	// A registry excludes the origin from both index relay and direct
	// snapshot requests, even when a matching snapshot is already cached.
	_, _, err = svcA.fetchSnapshotFromPeer(ctx, brA.Federation.sessionOwner(), peerReg, "swm-small", 0, "", false, false)
	check(t, errors.Is(err, ErrHistoryNotFound), "registry returned its cache to the origin: %v", err)

	// Take Leaf A completely offline.
	must(t, svcA.Close())
	regSvc1.AttachBridge(nil)
	brA.Close()
	brReg1.Close()

	// Phase 2: Leaf B connects to Registry (while Leaf A is offline) via workspacePeers auto-discovery of ComlinkCapRunHistoryRegistry!
	epB, epReg2 := startDuplexPair(t, peerLeafB, peerReg, "edge-host", "hub-host")
	brReg2 := startTestBridge(t, epReg2.client, nil, "", nil, FederationOptions{
		DataDir: t.TempDir(), SelfNumber: peerReg, DaemonIdentity: &idReg, HostLabel: "hub-host",
		WorkspacePeersRaw: peerLeafB + "=" + pubB.ID(),
		RedialBaseDelay:   10 * time.Millisecond, RedialMaxDelay: 30 * time.Millisecond,
	})
	brReg2.initDefaultPacketMesh()
	brReg2.Federation.SetRunHistoryConfig(regCfg)
	regSvc1.AttachBridge(brReg2)
	defer func() { _ = regSvc1.Close() }()

	brB := startTestBridge(t, epB.client, nil, "", nil, FederationOptions{
		DataDir: t.TempDir(), SelfNumber: peerLeafB, DaemonIdentity: &idB, HostLabel: "edge-host",
		WorkspacePeersRaw: peerReg + "=" + pubReg.ID(),
		RedialBaseDelay:   10 * time.Millisecond, RedialMaxDelay: 30 * time.Millisecond,
	})
	brB.initDefaultPacketMesh()
	storeB, err := OpenRunHistoryStore(filepath.Join(t.TempDir(), "b.db"), DefaultLeafHistorySnapshotMaxBytes, 1000)
	must(t, err)
	svcB := NewRunHistoryService(storeB, RunHistoryConfig{Enabled: true, Role: HistoryRoleLeaf}, "edge-host", "antigravity", nil, nil)
	svcB.refreshMinGap = 0
	svcB.AttachBridge(brB)
	defer func() { _ = svcB.Close() }()
	brB.Federation.TriggerRedialAll()

	// Leaf B should receive summaries ONLY (no eager snapshot download!) and auto-discover registry role.
	waitForCondition(t, 10*time.Second, "leaf B syncs summaries lazily", func() bool {
		return len(svcB.ListSummaries()) == 2
	})
	snapCount, _ := storeB.SnapshotCountAndBytes()
	check(t, snapCount == 0, "leaf B must NOT eagerly download snapshots on summary sync; got %d", snapCount)

	st := svcB.Status()
	check(t, st.Configured && st.RegistryOnline && st.RegistryHost == "hub-host" && st.RemoteCount == 2, "unexpected status: %+v", st)

	// Re-refresh hits digest NotModified cleanly.
	st2 := svcB.RefreshIndex(ctx, true)
	check(t, st2.LastError == "" && st2.RemoteCount == 2, "unexpected second refresh: %+v", st2)

	// Lazily fetch the >65 KiB spilled snapshot for swm-large from registry while Leaf A is offline.
	gotLarge, err := svcB.GetSnapshot(ctx, "swm-large", false)
	must(t, err)
	check(t, gotLarge.OriginHost == "worker-1" && gotLarge.Source == "registry" && strings.Contains(string(gotLarge.PayloadJSON), bigPad),
		"unexpected lazy snapshot: host=%q src=%q len=%d", gotLarge.OriginHost, gotLarge.Source, len(gotLarge.PayloadJSON))

	// Detach bridge (offline): swm-large is served from local cache, swm-small returns ErrHistorySnapshotUnavailable.
	svcB.AttachBridge(nil)
	cachedLarge, err := svcB.GetSnapshot(ctx, "swm-large", false)
	must(t, err)
	check(t, cachedLarge.Source == "cached", "expected cached source offline, got %q", cachedLarge.Source)

	_, err = svcB.GetSnapshot(ctx, "swm-small", false)
	check(t, errors.Is(err, ErrHistorySnapshotUnavailable), "expected ErrHistorySnapshotUnavailable for uncached offline run, got %v", err)
}

func TestRunHistorySync_UnauthorizedAndLegacyPeer(t *testing.T) {
	isolateComlinkEnv(t)
	t.Setenv(EnvHistoryEnabled, "")
	t.Setenv(EnvHistoryPeers, "")
	t.Setenv(EnvHistoryRegistry, "")

	roguePeer := testPeerNum("hrog", "x")
	legacyPeer := testPeerNum("hleg", "l")
	idRogue, pubRogue := mustRCIdentity(t)
	_, pubLegacy := mustRCIdentity(t)

	fed := newTestFedBridge(t, nil, nil, FederationOptions{
		WorkspacePeersRaw: legacyPeer + "=" + pubLegacy.ID(),
	})
	ps := fed.sessionOwner()
	store, err := OpenRunHistoryStore(filepath.Join(t.TempDir(), "s.db"), DefaultLeafHistorySnapshotMaxBytes, 100)
	must(t, err)
	svc := NewRunHistoryService(store, RunHistoryConfig{Enabled: true, Role: HistoryRoleRegistry}, "hub", "antigravity", nil, nil)
	svc.AttachPeerSessions(ps)
	defer func() { _ = svc.Close() }()

	// Seed verified v2 circuit for rogue peer NOT in allowlist, and legacy peer WITHOUT ComlinkCapRunHistory.
	ps.mu.Lock()
	ps.circuits[roguePeer] = &hostCircuit{peerNumber: roguePeer, callID: "call-rogue", state: CircuitOnline, helloVerified: true, protoVersion: ComlinkProtoV2, peerPubID: pubRogue.ID(), peerCapabilities: []string{ComlinkCapRunHistory}}
	ps.circuits[legacyPeer] = &hostCircuit{peerNumber: legacyPeer, callID: "call-legacy", state: CircuitOnline, helloVerified: true, protoVersion: ComlinkProtoV2, peerPubID: pubLegacy.ID(), peerCapabilities: []string{ComlinkCapFari}}
	ps.mu.Unlock()

	check(t, len(ps.onlineHistoryPeers()) == 0, "neither rogue nor legacy peer should appear in onlineHistoryPeers")

	rec := HistoryRunRecord{SwarmID: "swm-rogue", OriginPeer: roguePeer, OriginHost: "rogue", Status: swarm.SwarmStatusActive, BoardSeq: 1, SummaryJSON: json.RawMessage(`{"swarm_id":"swm-rogue"}`)}
	must(t, SignHistoryRun(idRogue, &rec))
	payload, _ := json.Marshal(historyPushWire{Role: HistoryRoleLeaf, Runs: []HistoryRunRecord{rec}})
	ps.handleInboundHistoryOp(context.Background(), roguePeer, "call-rogue", len(payload), remoteOpMessage{
		NectereOp: OpHistoryPush, ProtoVersion: ComlinkProtoV2, MsgID: "m-rogue-1", Payload: payload,
	})
	check(t, store.Count() == 0, "unauthorized peer push must be rejected")
}

type blockingLocalProvider struct {
	mu sync.Mutex
}

func (p *blockingLocalProvider) ListLocal() []HistoryRunRecord {
	p.mu.Lock()
	defer p.mu.Unlock()
	return nil
}
func (p *blockingLocalProvider) GetLocal(string) (HistoryRunRecord, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return HistoryRunRecord{}, false
}
func (p *blockingLocalProvider) BuildLocalSnapshot(string) (HistorySnapshotRecord, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return HistorySnapshotRecord{}, false
}
func (p *blockingLocalProvider) IsLocal(string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return false
}

// NotifyLocalChange is called synchronously from swarm.Manager.SetChangeListener
// while swarm locks are held; it must never call back into local synchronously.
func TestRunHistoryService_NotifyLocalChangeIsNonReentrant(t *testing.T) {
	store, err := OpenRunHistoryStore(filepath.Join(t.TempDir(), "s.db"), DefaultLeafHistorySnapshotMaxBytes, 100)
	must(t, err)
	local := &blockingLocalProvider{}
	svc := NewRunHistoryService(store, RunHistoryConfig{Enabled: true, Role: HistoryRoleLeaf}, "host", "antigravity", local, nil)
	svc.summaryDebounce = 25 * time.Millisecond
	defer func() { _ = svc.Close() }()

	local.mu.Lock()
	done := make(chan struct{})
	go func() {
		svc.NotifyLocalChange("swm-reentrant")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		local.mu.Unlock()
		t.Fatal("NotifyLocalChange blocked on local provider lock (re-entrancy deadlock)")
	}
	local.mu.Unlock()
}
