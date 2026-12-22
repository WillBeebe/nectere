package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

type crossHostFakeLS struct {
	*testFakeLS
	hostKind string
}

func (f *crossHostFakeLS) DriverMeta() harness.Meta {
	return harness.Meta{
		Name:         f.hostKind,
		Connected:    true,
		Capabilities: harness.Capabilities{ModelProfile: f.hostKind},
	}
}

func (f *crossHostFakeLS) resolveCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.resolveModelCalls)
}

type crossHostFakeFed struct {
	cl1BaseFed
	peers       []FederationPeerInfo
	profileReqs []RemoteHostProfileRequest
	selectFn    func(RemoteHostProfileRequest) RemoteHostProfileSelection
}

func (f *crossHostFakeFed) ListFederationPeersForSwarm(_ context.Context, req FederationPeerQuery) ([]FederationPeerInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]FederationPeerInfo, 0, len(f.peers))
	for _, p := range f.peers {
		if req.RequireOnline && !p.Online {
			continue
		}
		out = append(out, p)
	}
	return out, nil
}

func (f *crossHostFakeFed) SelectHostForProfile(req RemoteHostProfileRequest) RemoteHostProfileSelection {
	f.mu.Lock()
	f.profileReqs = append(f.profileReqs, req)
	fn := f.selectFn
	peers := slices.Clone(f.peers)
	f.mu.Unlock()
	if fn != nil {
		return fn(req)
	}
	for _, p := range peers {
		if !p.Online || p.IneligibleReason != "" {
			continue
		}
		if req.RequiredHostKind != "" && !peerHasHostKind(p.HostKinds, req.RequiredHostKind) {
			continue
		}
		return RemoteHostProfileSelection{Local: false, Peer: p.PeerNumber, Reason: "matched_peer"}
	}
	return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "no_matching_peer"}
}

func (f *crossHostFakeFed) lastProfileReq() (RemoteHostProfileRequest, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.profileReqs) == 0 {
		return RemoteHostProfileRequest{}, false
	}
	return f.profileReqs[len(f.profileReqs)-1], true
}

func (f *crossHostFakeFed) profileReqCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.profileReqs)
}

func (f *crossHostFakeFed) lastRegistered() *MemberRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.registeredMembers) == 0 {
		return nil
	}
	return cloneMember(f.registeredMembers[len(f.registeredMembers)-1])
}

func newCrossHostEnv(t *testing.T, hostKind string, models []lsclient.ModelInfo, peers []FederationPeerInfo) (*Manager, *crossHostFakeLS, *crossHostFakeFed, string) {
	t.Helper()
	dir := t.TempDir()
	baseLS := newTestFakeLS()
	baseLS.setModels(models)
	ls := &crossHostFakeLS{testFakeLS: baseLS, hostKind: hostKind}
	mgr, err := NewManager(ls, dir, dir, nil)
	noErr(t, err, "NewManager")
	t.Cleanup(mgr.Close)

	fed := &crossHostFakeFed{peers: peers}
	mgr.SetFederationDispatcher(fed)

	ctx := context.Background()
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Cross-Host Routing Test",
		GoalPurpose:       "Verify cross-host routing and deferred resolution",
		CoordinatorConvID: "conv-coord-" + hostKind,
	})
	noErr(t, err, "InitSwarm")
	return mgr, ls, fed, snap.SwarmID
}

func TestCrossHostRouting_MemberRecordJSONAndPointerGrouping(t *testing.T) {
	// 1. JSON round-trip preserves HostKind, PreferredHostKind, and ProviderFamily with exact tags.
	orig := model.MemberRecord{
		Name:              "w-cross",
		Role:              RoleWorker,
		ConversationID:    "comlink:swm-1:w-cross",
		PublicID:          "pub-123",
		HostKind:          harness.HostAntigravity,
		PreferredHostKind: harness.HostCursor,
		ProviderFamily:    "google",
		ModelRequested:    "pro-next",
		CostTier:          CostTierCritical,
		WorkspaceMode:     WorkspaceInherit,
		State:             MemberStateWorking,
		WakeMode:          WakeModeMentions,
		CreatedAt:         time.Date(2026, 12, 13, 9, 0, 0, 0, time.UTC),
		LastActiveAt:      time.Date(2026, 12, 13, 9, 1, 0, 0, time.UTC),
	}
	raw, err := json.Marshal(orig)
	noErr(t, err, "marshal MemberRecord")

	var wire map[string]any
	noErr(t, json.Unmarshal(raw, &wire), "unmarshal raw map")
	wantEq(t, wire["host_kind"], harness.HostAntigravity, "host_kind json tag")
	wantEq(t, wire["preferred_host_kind"], harness.HostCursor, "preferred_host_kind json tag")
	wantEq(t, wire["provider_family"], "google", "provider_family json tag")

	var decoded model.MemberRecord
	noErr(t, json.Unmarshal(raw, &decoded), "unmarshal MemberRecord")
	wantTrue(t, reflect.DeepEqual(decoded, orig), "MemberRecord round-trip mismatch:\ngot  %+v\nwant %+v", decoded, orig)

	// 2. omitempty drops empty fields.
	emptyRaw, err := json.Marshal(model.MemberRecord{Name: "w-empty"})
	noErr(t, err, "marshal empty MemberRecord")
	var emptyWire map[string]any
	noErr(t, json.Unmarshal(emptyRaw, &emptyWire), "unmarshal empty map")
	for _, key := range []string{"host_kind", "preferred_host_kind", "provider_family"} {
		if _, exists := emptyWire[key]; exists {
			t.Fatalf("expected %q omitted when empty, got %s", key, string(emptyRaw))
		}
	}

	// 3. New string fields sit strictly inside the pointer-containing prefix ahead of scalar tail.
	rt := reflect.TypeOf(model.MemberRecord{})
	scalarField, ok := rt.FieldByName("AnnealBlockedGen")
	wantTrue(t, ok, "AnnealBlockedGen must exist as start of scalar tail")
	for _, name := range []string{"HostKind", "PreferredHostKind", "ProviderFamily"} {
		f, found := rt.FieldByName(name)
		wantTrue(t, found, "missing field %s", name)
		wantTrue(t, f.Offset+f.Type.Size() <= scalarField.Offset,
			"field %s (end=%d) must precede scalar tail AnnealBlockedGen (offset=%d)", name, f.Offset+f.Type.Size(), scalarField.Offset)
	}
	// Verify SpawnMemberRequest JSON round-trip and normalization helpers.
	var spawnReq SpawnMemberRequest
	noErr(t, json.Unmarshal([]byte(`{"swarm_id":"s1","caller_conv_id":"c1","name":"w1","host_kind":"agy","preferred_host_kind":"cursor-cli","provider_family":"Anthropic","brief":"hi"}`), &spawnReq), "unmarshal SpawnMemberRequest")
	wantEq(t, NormalizeHostKind(spawnReq.HostKind), harness.HostAntigravity, "NormalizeHostKind(agy)")
	wantEq(t, NormalizeHostKind(spawnReq.PreferredHostKind), harness.HostCursor, "NormalizeHostKind(cursor-cli)")
	wantEq(t, NormalizeHostKind("auto"), "", "NormalizeHostKind(auto)")
	wantEq(t, NormalizeHostKind("default"), "", "NormalizeHostKind(default)")
	wantEq(t, NormalizeProviderFamily(spawnReq.ProviderFamily), "anthropic", "NormalizeProviderFamily(Anthropic)")
	wantEq(t, NormalizeProviderFamily("gemini"), "google", "NormalizeProviderFamily(gemini)")
	wantEq(t, NormalizeProviderFamily("CODEX"), "openai", "NormalizeProviderFamily(CODEX)")
}

func TestCrossHostRouting_CodexToAntigravityAutoDetectAndDefer(t *testing.T) {
	ctx := context.Background()
	codexModels := []lsclient.ModelInfo{
		{ModelEnum: "gpt-5.1-codex-mini", Label: "GPT-5.1 Codex Mini", BucketID: "codex-primary", QuotaKnown: true, QuotaPct: 90},
		{ModelEnum: "gpt-5.2-codex", Label: "GPT-5.2 Codex", BucketID: "codex-primary", QuotaKnown: true, QuotaPct: 90, IsDefault: true},
		{ModelEnum: "gpt-5.3-codex", Label: "GPT-5.3 Codex", BucketID: "codex-primary", QuotaKnown: true, QuotaPct: 90},
		{ModelEnum: "gpt-5.4", Label: "GPT-5.4", BucketID: "codex-primary", QuotaKnown: true, QuotaPct: 90},
	}
	peers := []FederationPeerInfo{
		{
			PeerNumber:     "peer-agy-exhausted",
			Online:         true,
			Eligible:       true,
			FreeSlots:      8,
			HostKinds:      []string{harness.HostAntigravity},
			Models:         []string{"MODEL_GEMINI_PRO_MAX"},
			FamilyQuotaPct: map[string]int{"google": 0},
		},
		{
			PeerNumber:     "peer-agy-healthy",
			Online:         true,
			Eligible:       true,
			FreeSlots:      4,
			HostKinds:      []string{harness.HostAntigravity},
			Models:         []string{"MODEL_GEMINI_PRO_MAX", "MODEL_GEMINI_PRO", "MODEL_CLAUDE_OPUS_HIGH"},
			FamilyQuotaPct: map[string]int{"google": 90, "anthropic": 85},
		},
	}
	mgr, ls, fed, swID := newCrossHostEnv(t, harness.HostCodex, codexModels, peers)
	coord := "conv-coord-" + harness.HostCodex
	fed.selectFn = func(req RemoteHostProfileRequest) RemoteHostProfileSelection {
		if req.RequiredHostKind == harness.HostAntigravity {
			return RemoteHostProfileSelection{Local: false, Peer: "peer-agy-healthy", Reason: "matched_agy"}
		}
		return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "stay_local"}
	}

	// 1. Foreign Google model alias auto-detects Antigravity peer and defers resolution.
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      swID,
		CallerConvID: coord,
		Name:         "w-google",
		Model:        "pro-next",
		Brief:        "Run Google model remotely",
	})
	noErr(t, err, "SpawnMember(pro-next)")
	pReq, ok := fed.lastProfileReq()
	wantTrue(t, ok, "expected selectSpawnHostForProfile call")
	wantEq(t, pReq.RequiredHostKind, harness.HostAntigravity, "RequiredHostKind")
	wantEq(t, pReq.ModelFamily, "google", "ModelFamily")
	wantEq(t, pReq.ModelBucket, "", "ModelBucket must stay empty when deferred")
	wantEq(t, w1.Transport, TransportComlink, "w1.Transport")
	wantEq(t, w1.ComlinkPeer, "peer-agy-healthy", "w1.ComlinkPeer")
	wantEq(t, w1.HostKind, harness.HostAntigravity, "w1.HostKind")
	wantEq(t, w1.ProviderFamily, "google", "w1.ProviderFamily")
	wantEq(t, w1.ModelRequested, "pro-next", "w1.ModelRequested")
	wantEq(t, w1.CostTier, CostTierCritical, "w1.CostTier")
	wantEq(t, w1.ModelEnum, "", "w1.ModelEnum must be deferred/empty")
	wantEq(t, w1.ModelLabel, "", "w1.ModelLabel must be deferred/empty")
	wantEq(t, w1.BucketID, "", "w1.BucketID must be deferred/empty")
	reg1 := fed.lastRegistered()
	wantTrue(t, reg1 != nil && reg1.HostKind == harness.HostAntigravity && reg1.ProviderFamily == "google" && reg1.ModelEnum == "" && reg1.ModelLabel == "" && reg1.ModelRequested == "pro-next" && reg1.CostTier == CostTierCritical,
		"unexpected RegisterRemoteMember record: %+v", reg1)
	wantEq(t, len(ls.resolveCalls()), 0, "local ResolveModel must not run for cross-host spawn")

	// 2. Foreign ProviderFamily with empty Model routes to Antigravity and preserves auto:<tier>.
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:           swID,
		CallerConvID:      coord,
		Name:              "w-anth",
		ProviderFamily:    "Anthropic",
		PreferredHostKind: "cursor-cli",
		QuotaClass:        QuotaClassComplex,
		Brief:             "Run Anthropic family remotely",
	})
	noErr(t, err, "SpawnMember(ProviderFamily=Anthropic)")
	pReq2, _ := fed.lastProfileReq()
	wantEq(t, pReq2.RequiredHostKind, harness.HostAntigravity, "pReq2.RequiredHostKind")
	wantEq(t, pReq2.PreferredHostKind, harness.HostCursor, "pReq2.PreferredHostKind")
	wantEq(t, pReq2.ModelFamily, "anthropic", "pReq2.ModelFamily")
	wantEq(t, w2.Transport, TransportComlink, "w2.Transport")
	wantEq(t, w2.HostKind, harness.HostAntigravity, "w2.HostKind")
	wantEq(t, w2.PreferredHostKind, harness.HostCursor, "w2.PreferredHostKind")
	wantEq(t, w2.ProviderFamily, "anthropic", "w2.ProviderFamily")
	wantEq(t, w2.ModelRequested, "auto:complex", "w2.ModelRequested")
	wantEq(t, w2.CostTier, CostTierComplex, "w2.CostTier")
	wantEq(t, w2.ModelEnum, "", "w2.ModelEnum")
	wantEq(t, w2.ModelLabel, "", "w2.ModelLabel")
	wantEq(t, w2.BucketID, "", "w2.BucketID")
	reg2 := fed.lastRegistered()
	wantTrue(t, reg2 != nil && reg2.PreferredHostKind == harness.HostCursor && reg2.ProviderFamily == "anthropic" && reg2.HostKind == harness.HostAntigravity,
		"unexpected reg2: %+v", reg2)

	// 3. Explicit host alias "agy" normalizes to harness.HostAntigravity and keeps auto:complex.
	w3, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      swID,
		CallerConvID: coord,
		Name:         "w-agy-alias",
		HostKind:     "agy",
		Model:        "auto:complex",
		Brief:        "Explicit alias host routing",
	})
	noErr(t, err, "SpawnMember(HostKind=agy)")
	wantEq(t, w3.HostKind, harness.HostAntigravity, "w3.HostKind")
	wantEq(t, w3.ModelRequested, "auto:complex", "w3.ModelRequested")
	wantEq(t, w3.CostTier, CostTierComplex, "w3.CostTier")
	wantEq(t, w3.ModelEnum, "", "w3.ModelEnum")
	wantEq(t, w3.ModelFamily, "", "w3.ModelFamily")

	// 4. Exhausted peer only is NOT matched by matchForeignHostPeerKind.
	if hk, matched := matchForeignHostPeerKind(peers[:1], harness.HostCodex, "", "pro-next", "google"); matched {
		t.Fatalf("expected exhausted peer to be skipped, got host_kind=%q", hk)
	}

	// 5. Native Codex model remains local and resolves normally.
	wLocal, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      swID,
		CallerConvID: coord,
		Name:         "w-local-codex",
		Model:        "gpt-5.4",
		Brief:        "Native Codex task",
	})
	noErr(t, err, "SpawnMember(gpt-5.4)")
	wantEq(t, wLocal.Transport, TransportLocal, "wLocal.Transport")
	wantEq(t, wLocal.HostKind, harness.HostCodex, "wLocal.HostKind")
	wantEq(t, wLocal.ModelEnum, "gpt-5.4", "wLocal.ModelEnum")
	wantEq(t, wLocal.ProviderFamily, "openai", "wLocal.ProviderFamily")
}

func TestCrossHostRouting_AntigravityToCodexAutoDetectAndDefer(t *testing.T) {
	ctx := context.Background()
	agyModels := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_PRO", Label: "Gemini Pro", BucketID: "agy-google", QuotaKnown: true, QuotaPct: 90, IsDefault: true},
		{ModelEnum: "MODEL_CLAUDE_OPUS_HIGH", Label: "Claude Opus (High)", BucketID: "agy-anth", QuotaKnown: true, QuotaPct: 90},
	}
	peers := []FederationPeerInfo{
		{
			PeerNumber:     "peer-codex-1",
			HostLabel:      "codex-box",
			Online:         true,
			Eligible:       true,
			FreeSlots:      6,
			HostKinds:      []string{harness.HostCodex},
			Models:         []string{"gpt-5.4", "gpt-5.3-codex"},
			FamilyQuotaPct: map[string]int{"openai": 95},
		},
		{
			PeerNumber:     "peer-agy-1",
			Online:         true,
			Eligible:       true,
			FreeSlots:      6,
			HostKinds:      []string{harness.HostAntigravity},
			Models:         []string{"MODEL_GEMINI_PRO"},
			FamilyQuotaPct: map[string]int{"google": 95},
		},
	}
	mgr, ls, fed, swID := newCrossHostEnv(t, harness.HostAntigravity, agyModels, peers)
	coord := "conv-coord-" + harness.HostAntigravity

	// 1. Raw OpenAI slug auto-detects Codex peer and never leaks MODEL_* enum.
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      swID,
		CallerConvID: coord,
		Name:         "w-gpt",
		Model:        "gpt-5.4",
		Brief:        "Run OpenAI model on Codex peer",
	})
	noErr(t, err, "SpawnMember(gpt-5.4)")
	pReq, _ := fed.lastProfileReq()
	wantEq(t, pReq.RequiredHostKind, harness.HostCodex, "pReq.RequiredHostKind")
	wantEq(t, pReq.ModelFamily, "openai", "pReq.ModelFamily")
	wantEq(t, w1.Transport, TransportComlink, "w1.Transport")
	wantEq(t, w1.ComlinkPeer, "peer-codex-1", "w1.ComlinkPeer")
	wantEq(t, w1.HostKind, harness.HostCodex, "w1.HostKind")
	wantEq(t, w1.ProviderFamily, "openai", "w1.ProviderFamily")
	wantEq(t, w1.ModelRequested, "gpt-5.4", "w1.ModelRequested")
	wantEq(t, w1.CostTier, CostTierCritical, "w1.CostTier")
	wantEq(t, w1.ModelEnum, "", "w1.ModelEnum")
	wantEq(t, w1.ModelLabel, "", "w1.ModelLabel")
	wantEq(t, w1.BucketID, "", "w1.BucketID")
	wantEq(t, len(ls.resolveCalls()), 0, "local ResolveModel must not run")

	// 2. Pinned cross-host Comlink peer defers resolution without calling selector.
	beforeSel := fed.profileReqCount()
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      swID,
		CallerConvID: coord,
		Name:         "w-pinned-codex",
		Transport:    TransportComlink,
		ComlinkPeer:  "peer-codex-1",
		Model:        "auto:complex",
		Brief:        "Pinned cross-host worker",
	})
	noErr(t, err, "SpawnMember(pinned codex)")
	wantEq(t, fed.profileReqCount(), beforeSel, "pinned peer must bypass selector")
	wantEq(t, w2.HostKind, harness.HostCodex, "w2.HostKind")
	wantEq(t, w2.ModelRequested, "auto:complex", "w2.ModelRequested")
	wantEq(t, w2.CostTier, CostTierComplex, "w2.CostTier")
	wantEq(t, w2.ModelEnum, "", "w2.ModelEnum")
	wantEq(t, w2.ModelLabel, "", "w2.ModelLabel")
	wantEq(t, w2.BucketID, "", "w2.BucketID")

	// 3. Post-placement deferral: soft PreferredHostKind="codex" clears pre-resolved local Antigravity enum.
	fed.selectFn = func(req RemoteHostProfileRequest) RemoteHostProfileSelection {
		if req.PreferredHostKind == harness.HostCodex {
			return RemoteHostProfileSelection{Local: false, Peer: "peer-codex-1", Reason: "preferred_codex"}
		}
		return RemoteHostProfileSelection{Local: false, Peer: "peer-agy-1", Reason: "same_host_agy"}
	}
	w3, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:           swID,
		CallerConvID:      coord,
		Name:              "w-pref-codex",
		PreferredHostKind: "openai-codex",
		PlacementPolicy:   PlacementPolicyPreferMesh,
		Model:             "auto:standard",
		Brief:             "Prefer Codex peer",
	})
	noErr(t, err, "SpawnMember(PreferredHostKind=openai-codex)")
	wantEq(t, w3.HostKind, harness.HostCodex, "w3.HostKind")
	wantEq(t, w3.PreferredHostKind, harness.HostCodex, "w3.PreferredHostKind")
	wantEq(t, w3.ModelRequested, "auto:standard", "w3.ModelRequested")
	wantEq(t, w3.CostTier, CostTierStandard, "w3.CostTier")
	wantEq(t, w3.ModelEnum, "", "w3.ModelEnum cleared post-placement")
	wantEq(t, w3.ModelLabel, "", "w3.ModelLabel cleared post-placement")
	wantEq(t, w3.BucketID, "", "w3.BucketID cleared post-placement")
	wantEq(t, w3.ModelFamily, "", "w3.ModelFamily reset post-placement")

	// 4. Same-host Antigravity -> Antigravity retains local model resolution.
	wSame, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:         swID,
		CallerConvID:    coord,
		Name:            "w-same-agy",
		PlacementPolicy: PlacementPolicyPreferMesh,
		Model:           "pro",
		Brief:           "Same-host peer task",
	})
	noErr(t, err, "SpawnMember(same-host agy)")
	wantEq(t, wSame.ComlinkPeer, "peer-agy-1", "wSame.ComlinkPeer")
	wantEq(t, wSame.HostKind, harness.HostAntigravity, "wSame.HostKind")
	wantTrue(t, strings.HasPrefix(wSame.ModelEnum, "MODEL_"), "expected same-host MODEL_* preserved, got %q", wSame.ModelEnum)

	// 5. PreferredHostKind tie-breaks between Codex and Cursor peers advertising gpt-5.4.
	multiPeers := []FederationPeerInfo{
		peers[0],
		{
			PeerNumber:     "peer-cursor-1",
			Online:         true,
			Eligible:       true,
			FreeSlots:      6,
			HostKinds:      []string{harness.HostCursor},
			Models:         []string{"composer-2-fast", "gpt-5.4"},
			FamilyQuotaPct: map[string]int{"composer": 95, "openai": 95},
		},
	}
	hkDefault, okDef := matchForeignHostPeerKind(multiPeers, harness.HostAntigravity, "", "gpt-5.4", "openai")
	wantTrue(t, okDef && hkDefault == harness.HostCodex, "default tie-break = (%q,%v), want codex", hkDefault, okDef)
	hkPref, okPref := matchForeignHostPeerKind(multiPeers, harness.HostAntigravity, harness.HostCursor, "gpt-5.4", "openai")
	wantTrue(t, okPref && hkPref == harness.HostCursor, "preferred tie-break = (%q,%v), want cursor", hkPref, okPref)
}

func TestCrossHostRouting_CursorToAntigravityAndFailClosed(t *testing.T) {
	ctx := context.Background()
	cursorModels := []lsclient.ModelInfo{
		{ModelEnum: "composer-2-fast", Label: "Composer 2 Fast", QuotaKnown: true, QuotaPct: 90, IsDefault: true},
		{ModelEnum: "claude-4.6-sonnet", Label: "Claude 4.6 Sonnet", QuotaKnown: true, QuotaPct: 85},
		{ModelEnum: "gpt-5.4", Label: "GPT-5.4", QuotaKnown: true, QuotaPct: 80},
	}
	peers := []FederationPeerInfo{
		{
			PeerNumber:     "peer-agy-1",
			Online:         true,
			Eligible:       true,
			FreeSlots:      4,
			HostKinds:      []string{harness.HostAntigravity},
			Models:         []string{"MODEL_GEMINI_PRO"},
			FamilyQuotaPct: map[string]int{"google": 92},
		},
	}
	mgr, ls, fed, swID := newCrossHostEnv(t, harness.HostCursor, cursorModels, peers)
	coord := "conv-coord-" + harness.HostCursor

	// 1. Missing family (google) on Cursor routes to Antigravity peer and defers resolution.
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      swID,
		CallerConvID: coord,
		Name:         "w-cursor-gem",
		Model:        "gemini-3-pro",
		Brief:        "Run Gemini on Antigravity",
	})
	noErr(t, err, "SpawnMember(gemini-3-pro)")
	wantEq(t, w1.Transport, TransportComlink, "w1.Transport")
	wantEq(t, w1.ComlinkPeer, "peer-agy-1", "w1.ComlinkPeer")
	wantEq(t, w1.HostKind, harness.HostAntigravity, "w1.HostKind")
	wantEq(t, w1.ProviderFamily, "google", "w1.ProviderFamily")
	wantEq(t, w1.ModelRequested, "gemini-3-pro", "w1.ModelRequested")
	wantEq(t, w1.ModelEnum, "", "w1.ModelEnum")
	wantEq(t, w1.ModelLabel, "", "w1.ModelLabel")
	wantEq(t, w1.BucketID, "", "w1.BucketID")

	// 2. Foreign MODEL_* enum on Cursor routes to Antigravity even when Cursor advertises gemini-3-flash.
	ls.setModels(append(slices.Clone(cursorModels), lsclient.ModelInfo{ModelEnum: "gemini-3-flash", Label: "Gemini 3 Flash"}))
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      swID,
		CallerConvID: coord,
		Name:         "w-cursor-enum",
		Model:        "MODEL_GEMINI_PRO",
		Brief:        "Foreign enum routes off Cursor",
	})
	noErr(t, err, "SpawnMember(MODEL_GEMINI_PRO)")
	wantEq(t, w2.Transport, TransportComlink, "w2.Transport")
	wantEq(t, w2.HostKind, harness.HostAntigravity, "w2.HostKind")
	wantEq(t, w2.ModelRequested, "MODEL_GEMINI_PRO", "w2.ModelRequested")
	wantEq(t, w2.ModelEnum, "", "w2.ModelEnum")

	// 3. Explicit HostKind fails closed when no matching remote peer is eligible.
	fed.selectFn = func(RemoteHostProfileRequest) RemoteHostProfileSelection {
		return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "no_remote_match"}
	}
	_, err = mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      swID,
		CallerConvID: coord,
		Name:         "w-cursor-failclosed",
		HostKind:     harness.HostAntigravity,
		Model:        "auto:complex",
		Brief:        "Must not silently run on Cursor",
	})
	if err == nil {
		t.Fatal("expected fail-closed error when required host_kind has no eligible remote peer")
	}

	// 4. RegisterRemoteMember failure falls back locally for soft PreferredHostKind and resolves locally,
	//    but fails closed when HostKind is required.
	fed.selectFn = func(RemoteHostProfileRequest) RemoteHostProfileSelection {
		return RemoteHostProfileSelection{Local: false, Peer: "peer-agy-1", Reason: "matched"}
	}
	fed.mu.Lock()
	fed.registerErr = errors.New("dial refused")
	fed.mu.Unlock()

	_, err = mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      swID,
		CallerConvID: coord,
		Name:         "w-req-regerr",
		HostKind:     harness.HostAntigravity,
		Model:        "auto:standard",
		Brief:        "Required host kind fails on register error",
	})
	if err == nil {
		t.Fatal("expected error when required host_kind RegisterRemoteMember fails")
	}

	wFallback, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:           swID,
		CallerConvID:      coord,
		Name:              "w-pref-fallback",
		PreferredHostKind: harness.HostAntigravity,
		Model:             "composer-2-fast",
		Brief:             "Soft preference falls back to local",
	})
	noErr(t, err, "SpawnMember(soft preference fallback)")
	wantEq(t, wFallback.Transport, TransportLocal, "wFallback.Transport")
	wantEq(t, wFallback.HostKind, harness.HostCursor, "wFallback.HostKind")
	wantEq(t, wFallback.PreferredHostKind, harness.HostAntigravity, "wFallback.PreferredHostKind")
	wantTrue(t, wFallback.ModelEnum != "", "expected local model resolution on fallback")
}

func TestCrossHostRouting_CursorForwardsLatestClaudeAliasToClaudePeer(t *testing.T) {
	ctx := context.Background()
	cursorModels := []lsclient.ModelInfo{
		{ModelEnum: "composer-2-fast", Label: "Composer 2 Fast", QuotaKnown: true, QuotaPct: 90, IsDefault: true},
		{ModelEnum: "claude-4.6-sonnet", Label: "Claude 4.6 Sonnet", QuotaKnown: true, QuotaPct: 85},
	}
	peers := []FederationPeerInfo{
		{
			PeerNumber:     "peer-claude-1",
			Online:         true,
			Eligible:       true,
			FreeSlots:      4,
			HostKinds:      []string{harness.HostClaude},
			Models:         []string{"haiku", "sonnet", "opus"},
			FamilyQuotaPct: map[string]int{"anthropic": 93},
		},
	}
	mgr, ls, fed, swID := newCrossHostEnv(t, harness.HostCursor, cursorModels, peers)
	coord := "conv-coord-" + harness.HostCursor

	// A single-token alias the local catalog does not contain is the Claude
	// CLI's rotating latest-model alias. It must land on the Claude peer
	// instead of being resolved (and dropped) on Cursor.
	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      swID,
		CallerConvID: coord,
		Name:         "w-claude-alias",
		Model:        "cedar",
		Brief:        "Run the latest Claude alias on the Claude pool",
	})
	noErr(t, err, "SpawnMember(cedar)")
	pReq, ok := fed.lastProfileReq()
	wantTrue(t, ok, "expected selectSpawnHostForProfile call")
	wantEq(t, pReq.RequiredHostKind, harness.HostClaude, "RequiredHostKind")
	wantEq(t, w.Transport, TransportComlink, "Transport")
	wantEq(t, w.ComlinkPeer, "peer-claude-1", "ComlinkPeer")
	wantEq(t, w.HostKind, harness.HostClaude, "HostKind")
	wantEq(t, w.ModelRequested, "cedar", "ModelRequested")
	wantEq(t, w.ModelEnum, "", "ModelEnum must stay deferred")
	wantEq(t, w.ModelLabel, "", "ModelLabel must stay deferred")
	wantEq(t, len(ls.resolveCalls()), 0, "local ResolveModel must not run")

	// Shared ladder names and hyphenated aliases stay put.
	wantEq(t, strictHostKindForModel("opus"), "", "opus")
	wantEq(t, strictHostKindForModel("opus-high"), "", "opus-high")
	wantEq(t, strictHostKindForModel("cedar"), harness.HostClaude, "cedar")
	wantEq(t, strictHostKindForModel("cedar:high"), harness.HostClaude, "cedar:high")
	wantEq(t, strictHostKindForModel("claude-opus-4-6"), harness.HostClaude, "claude slug")
	wantTrue(t, !IsClaudeHostNativeModel("opus") && IsClaudeHostNativeModel("cedar") && !IsClaudeHostNativeModel("gpt-5.4"), "native alias classification")
}

func TestCrossHostRouting_SelectSpawnHostNormalizesExplicitLightOverride(t *testing.T) {
	mgr, _, fed, swID := newCrossHostEnv(t, harness.HostCodex, nil, nil)
	_, err := mgr.selectSpawnHostForProfile(fed, RemoteHostProfileRequest{
		SwarmID:           swID,
		RequiredHostKind:  "agy",
		PreferredHostKind: "CURSOR-CLI",
		ModelFamily:       "Gemini",
	}, true)
	noErr(t, err, "selectSpawnHostForProfile")
	got, ok := fed.lastProfileReq()
	wantTrue(t, ok, "expected profile request")
	wantEq(t, got.RequiredHostKind, harness.HostAntigravity, "RequiredHostKind")
	wantEq(t, got.PreferredHostKind, harness.HostCursor, "PreferredHostKind")
	wantEq(t, got.ModelFamily, "google", "ModelFamily")
}

func TestCrossHostRouting_ConcurrentSpawns(t *testing.T) {
	ctx := context.Background()
	codexModels := []lsclient.ModelInfo{
		{ModelEnum: "gpt-5.4", Label: "GPT-5.4", IsDefault: true},
	}
	peers := []FederationPeerInfo{
		{
			PeerNumber:     "peer-agy-race",
			Online:         true,
			Eligible:       true,
			FreeSlots:      16,
			HostKinds:      []string{harness.HostAntigravity},
			Models:         []string{"MODEL_GEMINI_PRO"},
			FamilyQuotaPct: map[string]int{"google": 95},
		},
	}
	mgr, _, _, swID := newCrossHostEnv(t, harness.HostCodex, codexModels, peers)
	coord := "conv-coord-" + harness.HostCodex

	const n = 6
	errs := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			mem, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
				SwarmID:      swID,
				CallerConvID: coord,
				Name:         fmt.Sprintf("w-race-%d", idx),
				Model:        "pro-next",
				Brief:        "Concurrent cross-host spawn",
			})
			if err != nil {
				errs <- err
				return
			}
			if mem.Transport != TransportComlink || mem.HostKind != harness.HostAntigravity || mem.ModelEnum != "" || mem.ModelRequested != "pro-next" {
				errs <- fmt.Errorf("unexpected member %+v", mem)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestCrossHostRouting_ClaudeAndCodexCrossFamilyVerifierFarmAutoOffload(t *testing.T) {
	ctx := context.Background()

	newCFEnv := func(t *testing.T, hostKind string, models []lsclient.ModelInfo, peers []FederationPeerInfo, strategy string) (*Manager, *crossHostFakeLS, *crossHostFakeFed, string) {
		t.Helper()
		dir := t.TempDir()
		baseLS := newTestFakeLS()
		baseLS.setModels(models)
		ls := &crossHostFakeLS{testFakeLS: baseLS, hostKind: hostKind}
		mgr, err := NewManager(ls, dir, dir, nil)
		noErr(t, err, "NewManager")
		t.Cleanup(mgr.Close)

		fed := &crossHostFakeFed{
			peers: peers,
			selectFn: func(req RemoteHostProfileRequest) RemoteHostProfileSelection {
				if req.PlacementPolicy == PlacementPolicyLocalOnly {
					return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "local_only"}
				}
				var best *FederationPeerInfo
				for i := range peers {
					p := &peers[i]
					if !p.Online || p.IneligibleReason != "" {
						continue
					}
					if req.RequiredHostKind != "" && !peerHasHostKind(p.HostKinds, req.RequiredHostKind) {
						continue
					}
					if best == nil || (strings.EqualFold(p.RoleHint, "verifier_farm") && !strings.EqualFold(best.RoleHint, "verifier_farm")) {
						best = p
					}
				}
				if best != nil {
					return RemoteHostProfileSelection{Local: false, Peer: best.PeerNumber, Reason: "verifier_farm_matched"}
				}
				return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "no_matching_peer"}
			},
		}
		mgr.SetFederationDispatcher(fed)
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:                  "Cross-Family Verifier Offload " + hostKind,
			GoalPurpose:            "Verify single-family host auto-offloads verifiers to verifier_farm",
			CoordinatorConvID:      "conv-coord-" + hostKind,
			DefaultWitnessStrategy: strategy,
		})
		noErr(t, err, "InitSwarm")
		return mgr, ls, fed, snap.SwarmID
	}

	t.Run("claude_offloads_to_google_verifier_farm", func(t *testing.T) {
		claudeModels := []lsclient.ModelInfo{
			{ModelEnum: "claude-sonnet-4-6", Label: "Claude Sonnet 4.6", IsDefault: true},
		}
		peers := []FederationPeerInfo{
			{
				PeerNumber:     "peer-worker-agy",
				Online:         true,
				Eligible:       true,
				FreeSlots:      8,
				RoleHint:       "worker",
				HostKinds:      []string{harness.HostAntigravity},
				FamilyQuotaPct: map[string]int{"google": 95},
			},
			{
				PeerNumber:     "peer-vfarm-agy",
				Online:         true,
				Eligible:       true,
				FreeSlots:      4,
				RoleHint:       "verifier_farm",
				HostKinds:      []string{harness.HostAntigravity},
				FamilyQuotaPct: map[string]int{"google": 90, "anthropic": 80},
			},
		}
		mgr, ls, fed, swID := newCFEnv(t, harness.HostClaude, claudeModels, peers, "cross_family")

		v, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      swID,
			CallerConvID: "conv-coord-" + harness.HostClaude,
			Name:         "ver-auto-1",
			Role:         RoleVerifier,
			Model:        "auto",
			Brief:        "Independent cross-family verifier",
		})
		noErr(t, err, "SpawnMember(claude verifier)")
		pReq, ok := fed.lastProfileReq()
		wantTrue(t, ok, "expected profile selection request")
		wantEq(t, pReq.TaskKind, TaskKindVerifier, "TaskKind")
		wantEq(t, pReq.PreferredRole, "verifier_farm", "PreferredRole")
		wantEq(t, pReq.ModelFamily, "google", "ModelFamily")
		wantEq(t, pReq.RequiredHostKind, harness.HostAntigravity, "RequiredHostKind")
		wantEq(t, v.Transport, TransportComlink, "Transport")
		wantEq(t, v.ComlinkPeer, "peer-vfarm-agy", "ComlinkPeer")
		wantEq(t, v.HostKind, harness.HostAntigravity, "HostKind")
		wantEq(t, v.ProviderFamily, "google", "ProviderFamily")
		wantEq(t, v.ModelEnum, "", "ModelEnum must remain deferred for remote verifier_farm")
		wantEq(t, len(ls.resolveCalls()), 0, "local ResolveModel must not run")
	})

	t.Run("codex_offloads_to_anthropic_verifier_farm", func(t *testing.T) {
		codexModels := []lsclient.ModelInfo{
			{ModelEnum: "gpt-5.4", Label: "GPT-5.4", IsDefault: true},
		}
		peers := []FederationPeerInfo{
			{
				PeerNumber:     "peer-vfarm-claude",
				Online:         true,
				Eligible:       true,
				FreeSlots:      4,
				RoleHint:       "verifier_farm",
				HostKinds:      []string{harness.HostClaude},
				FamilyQuotaPct: map[string]int{"anthropic": 92},
			},
		}
		mgr, ls, fed, swID := newCFEnv(t, harness.HostCodex, codexModels, peers, "cross_family")

		v, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      swID,
			CallerConvID: "conv-coord-" + harness.HostCodex,
			Name:         "ver-codex-1",
			Role:         RoleVerifier,
			Brief:        "Independent cross-family verifier",
		})
		noErr(t, err, "SpawnMember(codex verifier)")
		pReq, ok := fed.lastProfileReq()
		wantTrue(t, ok, "expected profile selection request")
		wantEq(t, pReq.PreferredRole, "verifier_farm", "PreferredRole")
		wantEq(t, pReq.ModelFamily, "anthropic", "ModelFamily")
		wantEq(t, pReq.RequiredHostKind, harness.HostClaude, "RequiredHostKind")
		wantEq(t, v.Transport, TransportComlink, "Transport")
		wantEq(t, v.ComlinkPeer, "peer-vfarm-claude", "ComlinkPeer")
		wantEq(t, v.HostKind, harness.HostClaude, "HostKind")
		wantEq(t, v.ProviderFamily, "anthropic", "ProviderFamily")
		wantEq(t, len(ls.resolveCalls()), 0, "local ResolveModel must not run")
	})

	t.Run("standalone_and_local_only_fall_back_cleanly", func(t *testing.T) {
		claudeModels := []lsclient.ModelInfo{
			{ModelEnum: "claude-sonnet-4-6", Label: "Claude Sonnet 4.6", IsDefault: true},
		}
		// Only a same-family peer is online -> no opposite-family verifier_farm -> stays local.
		sameFamPeers := []FederationPeerInfo{
			{
				PeerNumber:     "peer-claude-same",
				Online:         true,
				Eligible:       true,
				FreeSlots:      4,
				RoleHint:       "verifier_farm",
				HostKinds:      []string{harness.HostClaude},
				FamilyQuotaPct: map[string]int{"anthropic": 90},
			},
		}
		mgr, _, fedLocal, swID := newCFEnv(t, harness.HostClaude, claudeModels, sameFamPeers, "cross_family")
		vLocal, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:         swID,
			CallerConvID:    "conv-coord-" + harness.HostClaude,
			Name:            "ver-local-only",
			Role:            RoleVerifier,
			PlacementPolicy: PlacementPolicyLocalOnly,
			Brief:           "Local-only verifier",
		})
		noErr(t, err, "SpawnMember(local_only)")
		wantEq(t, vLocal.Transport, TransportLocal, "local_only must stay local")
		if pReq, ok := fedLocal.lastProfileReq(); ok {
			wantEq(t, pReq.PlacementPolicy, PlacementPolicyLocalOnly, "PlacementPolicy")
			wantEq(t, pReq.RequiredHostKind, "", "local_only must not force foreign RequiredHostKind")
		}

		// No peers at all -> standalone Claude resolves locally without error.
		mgrSolo, _, _, swSolo := newCFEnv(t, harness.HostClaude, claudeModels, nil, "cross_family")
		vSolo, err := mgrSolo.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      swSolo,
			CallerConvID: "conv-coord-" + harness.HostClaude,
			Name:         "ver-solo",
			Role:         RoleVerifier,
			Brief:        "Standalone fallback verifier",
		})
		noErr(t, err, "SpawnMember(standalone claude)")
		wantEq(t, vSolo.Transport, TransportLocal, "standalone must stay local")
		wantEq(t, vSolo.HostKind, harness.HostClaude, "standalone HostKind")

		// same_family strategy on Claude does not trigger cross-family offload.
		oppositePeers := []FederationPeerInfo{
			{
				PeerNumber:     "peer-vfarm-agy",
				Online:         true,
				Eligible:       true,
				FreeSlots:      4,
				RoleHint:       "verifier_farm",
				HostKinds:      []string{harness.HostAntigravity},
				FamilyQuotaPct: map[string]int{"google": 95},
			},
		}
		mgrSame, _, fedSame, swSame := newCFEnv(t, harness.HostClaude, claudeModels, oppositePeers, "same_family")
		_, err = mgrSame.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      swSame,
			CallerConvID: "conv-coord-" + harness.HostClaude,
			Name:         "ver-same-strat",
			Role:         RoleVerifier,
			Brief:        "Same-family strategy verifier",
		})
		noErr(t, err, "SpawnMember(same_family)")
		if pReq, ok := fedSame.lastProfileReq(); ok {
			wantEq(t, pReq.RequiredHostKind, "", "same_family must not force foreign RequiredHostKind")
		}
	})
}
