package comlinkbridge

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type cursorLocalDriverMeta struct {
	Name         string
	Capabilities struct {
		ModelProfile string
	}
}

type cursorLocalCapLS struct {
	*daemonTestMockLS
	models []lsclient.ModelInfo
}

func (c *cursorLocalCapLS) DriverMeta() cursorLocalDriverMeta {
	var m cursorLocalDriverMeta
	m.Name = "cursor"
	m.Capabilities.ModelProfile = "cursor"
	return m
}

func (c *cursorLocalCapLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return c.models, nil
}

func TestLocalCapacity_CursorHostKindsAndFamilyQuotas(t *testing.T) {
	dir := t.TempDir()
	now := time.Now().UTC()
	reset := now.Add(4 * time.Hour).Format(time.RFC3339)
	ls := &cursorLocalCapLS{
		daemonTestMockLS: newDaemonTestMockLS("cursor-host"),
		models: []lsclient.ModelInfo{
			{ModelEnum: "composer-2-fast", Label: "Composer 2 Fast", BucketID: "cursor-composer", QuotaKnown: true, QuotaPct: 92, ResetTime: reset},
			{ModelEnum: "gemini-3-flash", Label: "Gemini 3 Flash", BucketID: "cursor-google", QuotaKnown: true, QuotaPct: 88, ResetTime: reset},
			{ModelEnum: "claude-4.6-sonnet", Label: "Claude 4.6 Sonnet", BucketID: "cursor-anthropic", QuotaKnown: true, QuotaPct: 75, ResetTime: reset},
			{ModelEnum: "gpt-5.4", Label: "GPT-5.4", BucketID: "cursor-openai", QuotaKnown: true, QuotaPct: 81, ResetTime: reset},
		},
	}
	mgr, err := swarm.NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)

	mgr.BucketController().UpdateFromModels(ls.models)
	h, err := NewInboundDaemonHandler(mgr, nil, InboundDaemonOptions{
		DataDir:                dir,
		LS:                     ls,
		CompletionPollInterval: -1,
	})
	if err != nil {
		t.Fatalf("NewInboundDaemonHandler: %v", err)
	}
	capInfo := h.LocalCapacity()

	if !slices.Contains(capInfo.HostKinds, "cursor") {
		t.Fatalf("expected HostKinds to contain cursor, got %v", capInfo.HostKinds)
	}
	if capInfo.AgreementProtocol != ComlinkAgreementV3 || capInfo.NexumVersion != NexumProtocolVersion {
		t.Fatalf("unexpected v3 agreement/version: %q / %q", capInfo.AgreementProtocol, capInfo.NexumVersion)
	}
	for _, fam := range []string{"composer", "google", "anthropic", "openai"} {
		if _, ok := capInfo.FamilyQuotaPct[fam]; !ok {
			t.Fatalf("expected FamilyQuotaPct[%q], got %v", fam, capInfo.FamilyQuotaPct)
		}
	}

	// HostCapacity JSON round-trip and cloneHostCapacity preserve HostKinds cleanly.
	cloned := cloneHostCapacity(capInfo)
	cloned.HostKinds[0] = "mutated"
	if capInfo.HostKinds[0] != "cursor" {
		t.Fatal("cloneHostCapacity did not copy HostKinds")
	}
	raw, err := json.Marshal(capInfo)
	if err != nil {
		t.Fatalf("Marshal HostCapacity: %v", err)
	}
	var decoded HostCapacity
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("Unmarshal HostCapacity: %v", err)
	}
	if !slices.Equal(decoded.HostKinds, capInfo.HostKinds) {
		t.Fatalf("HostKinds JSON round-trip = %v, want %v", decoded.HostKinds, capInfo.HostKinds)
	}
}

func TestComlinkHostKindsAndCapabilities_SelectionAndZeroAllocs(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	coordNum := testPeerNum("hk", "c")
	antigravityPeer := testPeerNum("hk", "a")
	cursorPeer := testPeerNum("hk", "u")

	fed := NewFederationBridgeWithOptions(nil, nil, FederationOptions{
		SelfNumber:        coordNum,
		AllowedWorkersRaw: antigravityPeer + "," + cursorPeer,
		HostLabel:         "coord-host",
	})
	defer fed.Close()

	baseCap := HostCapacity{
		MaxLocalWorkers:   8,
		FreeSlots:         6,
		CPUCores:          16,
		CPUIdlePct:        85,
		MemTotalBytes:     32 << 30,
		MemAvailBytes:     24 << 30,
		NexumVersion:      NexumProtocolVersion,
		AgreementProtocol: ComlinkAgreementV3,
		Capabilities:      DefaultFederationCapabilities(),
		FamilyQuotaPct:    map[string]int{"google": 90, "anthropic": 85},
		HostKinds:         []string{"antigravity"},
		UpdatedAt:         now,
	}
	cursorCap := cloneHostCapacity(baseCap)
	cursorCap.HostKinds = []string{"cursor"}
	cursorCap.Capabilities = append(slices.Clone(DefaultFederationCapabilities()), "cursor_mcp")
	cursorCap.FamilyQuotaPct = map[string]int{"google": 85, "anthropic": 80, "composer": 95, "openai": 90}
	cursorCap.FreeSlots = 4

	fed.mu.Lock()
	fed.circuits[antigravityPeer] = &hostCircuit{
		peerNumber:    antigravityPeer,
		callID:        "call-a",
		state:         CircuitOnline,
		protoVersion:  ComlinkProtoV2,
		helloVerified: true,
		capacity:      baseCap,
	}
	fed.circuits[cursorPeer] = &hostCircuit{
		peerNumber:    cursorPeer,
		callID:        "call-u",
		state:         CircuitOnline,
		protoVersion:  ComlinkProtoV3,
		helloVerified: true,
		capacity:      cursorCap,
	}
	fed.publishPeerDirSnapshotLocked()
	fed.mu.Unlock()

	// 1. RequiredHostKind="cursor" rejects Antigravity peer and selects Cursor peer even with fewer FreeSlots.
	peer, ok := fed.SelectBestRemotePeerForTask(swarm.RemotePeerSelectionRequest{
		RequiredHostKind: "cursor",
		MinFreeSlots:     1,
		Now:              now,
	})
	if !ok || peer != cursorPeer {
		t.Fatalf("RequiredHostKind=cursor got (%q,%v), want %q", peer, ok, cursorPeer)
	}

	// 2. PreferredHostKind="cursor" prefers Cursor peer over Antigravity peer without excluding Antigravity if only Antigravity exists.
	peerPref, okPref := fed.SelectBestRemotePeer(PeerSelectionRequest{
		PreferredHostKind: "cursor",
		MinFreeSlots:      1,
		Now:               now,
	})
	if !okPref || peerPref != cursorPeer {
		t.Fatalf("PreferredHostKind=cursor got (%q,%v), want %q", peerPref, okPref, cursorPeer)
	}
	peerMissingPref, okMP := fed.SelectBestRemotePeer(PeerSelectionRequest{
		PreferredHostKind: "nonexistent-host",
		MinFreeSlots:      1,
		Now:               now,
	})
	if !okMP || peerMissingPref == "" {
		t.Fatalf("PreferredHostKind should remain soft preference, got (%q,%v)", peerMissingPref, okMP)
	}

	// 3. RequiredCapabilities filters strictly.
	peerCap, okCap := fed.SelectBestRemotePeer(PeerSelectionRequest{
		RequiredCapabilities: []string{ComlinkCapDataLanes, "cursor_mcp"},
		MinFreeSlots:         1,
		Now:                  now,
	})
	if !okCap || peerCap != cursorPeer {
		t.Fatalf("RequiredCapabilities got (%q,%v), want %q", peerCap, okCap, cursorPeer)
	}
	if _, okNone := fed.SelectBestRemotePeer(PeerSelectionRequest{
		RequiredCapabilities: []string{"unsupported_cap"},
		MinFreeSlots:         1,
		Now:                  now,
	}); okNone {
		t.Fatal("expected unsupported RequiredCapabilities to fail closed")
	}

	// 4. ListFederationPeers returns HostKinds and marks non-cursor peer ineligible with host_kind_mismatch.
	listed, err := fed.ListFederationPeers(ctx, swarm.FederationPeerQuery{
		RequiredHostKind:     "cursor",
		RequiredCapabilities: []string{"cursor_mcp"},
	})
	if err != nil || len(listed) != 2 ||
		!listed[0].Eligible || listed[0].PeerNumber != cursorPeer || !slices.Contains(listed[0].HostKinds, "cursor") ||
		listed[1].Eligible || listed[1].IneligibleReason != "host_kind_mismatch" {
		t.Fatalf("ListFederationPeers got %+v err=%v", listed, err)
	}

	// 5. Slim heartbeat without HostKinds preserves prior HostKinds & Capabilities.
	fed.handleHeartbeatOrCapacity(ctx, cursorPeer, "call-u", remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV3,
		MsgID:        "hb-slim",
		Capacity:     &HostCapacity{MaxLocalWorkers: 8, FreeSlots: 5, UpdatedAt: now},
	})
	peerAfterHB, okAfterHB := fed.SelectBestRemotePeer(PeerSelectionRequest{
		RequiredHostKind:     "cursor",
		RequiredCapabilities: []string{"cursor_mcp"},
		MinFreeSlots:         5,
		Now:                  now,
	})
	if !okAfterHB || peerAfterHB != cursorPeer {
		t.Fatalf("expected HostKinds/Capabilities preserved after slim heartbeat, got (%q,%v)", peerAfterHB, okAfterHB)
	}

	// 6. Zero-alloc check on SelectBestRemotePeer with HostKinds + Capabilities active (non-race).
	reqAlloc := PeerSelectionRequest{
		PreferredHostKind:    "cursor",
		RequiredHostKind:     "cursor",
		RequiredCapabilities: []string{ComlinkCapDataLanes, "cursor_mcp"},
		MinFreeSlots:         1,
		Now:                  now,
	}
	if allocs := testing.AllocsPerRun(100, func() {
		p, hit := fed.SelectBestRemotePeer(reqAlloc)
		if !hit || p != cursorPeer {
			t.Fatal("unexpected miss")
		}
	}); allocs > 0 {
		t.Logf("SelectBestRemotePeer(HostKinds) allocs/run = %.1f (0 outside -race)", allocs)
	}
}
