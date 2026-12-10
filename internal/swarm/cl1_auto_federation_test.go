package swarm

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

type cl1AutoSelectFed struct {
	mu                 sync.Mutex
	selectedPeer       string
	selectedOK         bool
	pickerPeer         string
	pickerSlots        int
	pickerOK           bool
	registerErr        error
	selectionRequests  []RemotePeerSelectionRequest
	pickerFamilies     []string
	registeredMembers  []*MemberRecord
	registeredSwarmIDs []string
	closed             []string
}

func (f *cl1AutoSelectFed) RegisterRemoteMember(_ context.Context, swarmID string, mem *MemberRecord) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.registerErr != nil {
		return "", f.registerErr
	}
	f.registeredSwarmIDs = append(f.registeredSwarmIDs, swarmID)
	f.registeredMembers = append(f.registeredMembers, cloneMember(mem))
	return "call-" + mem.ComlinkPeer + "-" + mem.Name, nil
}

func (f *cl1AutoSelectFed) DispatchRemoteTask(_ context.Context, _ string, _ *MemberRecord, _ *TaskRecord, _ []string) error {
	return nil
}

func (f *cl1AutoSelectFed) DispatchRemoteReview(_ context.Context, _ string, _ *MemberRecord, _ *TaskRecord, _ string, _ []byte) error {
	return nil
}

func (f *cl1AutoSelectFed) CloseRemoteMember(_ context.Context, _ string, mem *MemberRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = append(f.closed, mem.Name)
	return nil
}

func (f *cl1AutoSelectFed) SelectBestRemotePeerForTask(req RemotePeerSelectionRequest) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.selectionRequests = append(f.selectionRequests, req)
	return f.selectedPeer, f.selectedOK
}

func (f *cl1AutoSelectFed) PickHostForTaskFamily(modelFamily string) (string, int, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pickerFamilies = append(f.pickerFamilies, modelFamily)
	return f.pickerPeer, f.pickerSlots, f.pickerOK
}

type cl1PickerOnlyFed struct {
	mu          sync.Mutex
	pickerPeer  string
	pickerSlots int
	pickerOK    bool
	families    []string
	registered  []*MemberRecord
}

func (f *cl1PickerOnlyFed) RegisterRemoteMember(_ context.Context, _ string, mem *MemberRecord) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registered = append(f.registered, cloneMember(mem))
	return "call-pick-" + mem.Name, nil
}

func (f *cl1PickerOnlyFed) DispatchRemoteTask(_ context.Context, _ string, _ *MemberRecord, _ *TaskRecord, _ []string) error {
	return nil
}

func (f *cl1PickerOnlyFed) DispatchRemoteReview(_ context.Context, _ string, _ *MemberRecord, _ *TaskRecord, _ string, _ []byte) error {
	return nil
}

func (f *cl1PickerOnlyFed) CloseRemoteMember(_ context.Context, _ string, _ *MemberRecord) error {
	return nil
}

func (f *cl1PickerOnlyFed) PickHostForTaskFamily(modelFamily string) (string, int, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.families = append(f.families, modelFamily)
	return f.pickerPeer, f.pickerSlots, f.pickerOK
}

func TestCL1_SpawnAutoPeerSelectionAndFallbacks(t *testing.T) {
	ctx := context.Background()

	t.Run("ComlinkAutoAndOmittedPeerRouteViaSelectBestRemotePeer", func(t *testing.T) {
		ls := newFakeSwarmLS()
		dir := t.TempDir()
		mgr, err := NewManager(ls, dir, dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		fed := &cl1AutoSelectFed{
			selectedPeer: "peer-v2-worker-best",
			selectedOK:   true,
		}
		mgr.SetFederationDispatcher(fed)

		coordConv := "conv-cl1-auto-1"
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             "CL1 Auto Routing",
			GoalPurpose:       "Verify comlink_peer=auto and omitted peer routing",
			CoordinatorConvID: coordConv,
		})
		if err != nil {
			t.Fatal(err)
		}

		// 1. transport="comlink" + comlink_peer="auto" -> SelectBestRemotePeerForTask(PreferredRole="worker").
		w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         "w-auto-1",
			Role:         RoleWorker,
			Model:        "hydrogen-high",
			Transport:    TransportComlink,
			ComlinkPeer:  "auto",
			Brief:        "auto peer comlink worker",
		})
		if err != nil {
			t.Fatalf("SpawnMember(comlink, auto): %v", err)
		}
		if w1.Transport != TransportComlink || w1.ComlinkPeer != "peer-v2-worker-best" || w1.ComlinkCallID == "" {
			t.Fatalf("unexpected w1 transport routing: %+v", w1)
		}
		if len(ls.started) != 0 {
			t.Fatalf("expected 0 local StartCascade calls for remote worker, got %d", len(ls.started))
		}

		// 2. transport="comlink" + omitted comlink_peer -> also auto-selects!
		// Switch selected peer to verify verifier role sends PreferredRole="verifier_farm".
		fed.mu.Lock()
		fed.selectedPeer = "peer-v2-ver-farm"
		fed.mu.Unlock()

		v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         "v-auto-1",
			Role:         RoleVerifier,
			Model:        "opus-high",
			Transport:    TransportComlink,
			Brief:        "omitted peer comlink verifier",
		})
		if err != nil {
			t.Fatalf("SpawnMember(comlink, omitted peer): %v", err)
		}
		if v1.Transport != TransportComlink || v1.ComlinkPeer != "peer-v2-ver-farm" {
			t.Fatalf("unexpected v1 transport routing: %+v", v1)
		}

		// 3. transport="auto" + omitted peer -> routes to Comlink when verified v2 peer is available.
		w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         "w-auto-2",
			Role:         RoleWorker,
			Model:        "hydrogen-high",
			Transport:    TransportAuto,
			Brief:        "transport=auto worker",
		})
		if err != nil {
			t.Fatalf("SpawnMember(transport=auto): %v", err)
		}
		if w2.Transport != TransportComlink || w2.ComlinkPeer != "peer-v2-ver-farm" {
			t.Fatalf("unexpected w2 transport routing: %+v", w2)
		}

		// 4. omitted transport + comlink_peer="auto" -> also treated as TransportAuto!
		w3, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         "w-auto-3",
			Role:         RoleWorker,
			Model:        "hydrogen-high",
			ComlinkPeer:  "auto",
			Brief:        "omitted transport with comlink_peer=auto",
		})
		if err != nil {
			t.Fatalf("SpawnMember(omitted transport, comlink_peer=auto): %v", err)
		}
		if w3.Transport != TransportComlink || w3.ComlinkPeer != "peer-v2-ver-farm" {
			t.Fatalf("unexpected w3 transport routing: %+v", w3)
		}

		// 5. transport="auto" + explicit comlink_peer -> routes directly to explicit peer.
		w4, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         "w-explicit",
			Role:         RoleWorker,
			Transport:    TransportAuto,
			ComlinkPeer:  "peer-explicit-1",
			Brief:        "transport=auto with explicit peer",
		})
		if err != nil {
			t.Fatalf("SpawnMember(transport=auto, explicit peer): %v", err)
		}
		if w4.Transport != TransportComlink || w4.ComlinkPeer != "peer-explicit-1" {
			t.Fatalf("unexpected w4 explicit routing: %+v", w4)
		}

		fed.mu.Lock()
		reqs := append([]RemotePeerSelectionRequest(nil), fed.selectionRequests...)
		fed.mu.Unlock()
		if len(reqs) != 4 {
			t.Fatalf("expected 4 SelectBestRemotePeerForTask calls, got %d", len(reqs))
		}
		if reqs[0].PreferredRole != "worker" || reqs[0].TargetFamily != "google" || reqs[0].MinFreeSlots != 1 {
			t.Fatalf("unexpected worker selection req: %+v", reqs[0])
		}
		if reqs[1].PreferredRole != "verifier_farm" || reqs[1].TargetFamily != "anthropic" {
			t.Fatalf("unexpected verifier selection req: %+v", reqs[1])
		}
	})

	t.Run("FailClosedLocalFallbackWhenAutoFindsZeroPeers_AndErrorWhenComlinkForced", func(t *testing.T) {
		ls := newFakeSwarmLS()
		dir := t.TempDir()
		mgr, err := NewManager(ls, dir, dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		// Case A: no federation dispatcher attached at all.
		coordConv := "conv-cl1-fallback"
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             "CL1 Fail-Closed Fallback",
			GoalPurpose:       "Verify transport=auto falls back to local and transport=comlink errors",
			CoordinatorConvID: coordConv,
		})
		if err != nil {
			t.Fatal(err)
		}

		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         "w-forced-nil",
			Role:         RoleWorker,
			Transport:    TransportComlink,
			Brief:        "must fail when comlink forced with no bridge",
		}); err == nil || !strings.Contains(err.Error(), "comlink") {
			t.Fatalf("expected clear comlink error when forced with 0 peers, got %v", err)
		}

		localFallback, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         "w-auto-nil-fed",
			Role:         RoleWorker,
			Model:        "hydrogen-high",
			Transport:    TransportAuto,
			Brief:        "falls back to local when no bridge",
		})
		if err != nil {
			t.Fatalf("SpawnMember(transport=auto, nil fed): %v", err)
		}
		if localFallback.Transport != TransportLocal || localFallback.ComlinkPeer != "" {
			t.Fatalf("expected local fallback, got %+v", localFallback)
		}
		if _, ok := ls.started[localFallback.ConversationID]; !ok {
			t.Fatalf("expected local StartCascade for fallback member %q", localFallback.ConversationID)
		}

		// Case B: federation dispatcher attached, but 0 verified v2 peers available (even if picker has stale/v1 peer!).
		fed := &cl1AutoSelectFed{
			selectedPeer: "",
			selectedOK:   false,
			pickerPeer:   "stale-or-v1-peer",
			pickerSlots:  10,
			pickerOK:     true,
		}
		mgr.SetFederationDispatcher(fed)

		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         "w-forced-0peers",
			Role:         RoleWorker,
			Transport:    TransportComlink,
			ComlinkPeer:  "auto",
			Brief:        "must fail when comlink forced with 0 verified v2 peers",
		}); err == nil || !strings.Contains(err.Error(), "verified v2 comlink peer") {
			t.Fatalf("expected clear verified v2 peer error when comlink forced, got %v", err)
		}

		localFallback2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         "w-auto-0peers",
			Role:         RoleWorker,
			Model:        "hydrogen-high",
			Transport:    TransportAuto,
			ComlinkPeer:  "auto",
			Brief:        "must fall back fail-closed to local when 0 verified v2 peers",
		})
		if err != nil {
			t.Fatalf("SpawnMember(transport=auto, 0 v2 peers): %v", err)
		}
		if localFallback2.Transport != TransportLocal || localFallback2.ComlinkPeer != "" {
			t.Fatalf("expected fail-closed local fallback, got %+v", localFallback2)
		}

		// Case C: SelectBestRemotePeer picked a peer, then RegisterRemoteMember fails transiently during transport=auto -> falls back to local.
		fed.mu.Lock()
		fed.selectedPeer = "peer-flaky"
		fed.selectedOK = true
		fed.registerErr = errors.New("dial timeout")
		fed.mu.Unlock()

		localFallback3, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         "w-auto-dial-err",
			Role:         RoleWorker,
			Model:        "hydrogen-high",
			Transport:    TransportAuto,
			Brief:        "falls back to local on transient RegisterRemoteMember failure",
		})
		if err != nil {
			t.Fatalf("SpawnMember(transport=auto, registerErr): %v", err)
		}
		if localFallback3.Transport != TransportLocal || localFallback3.ComlinkPeer != "" {
			t.Fatalf("expected local fallback after RegisterRemoteMember err, got %+v", localFallback3)
		}
	})

	t.Run("PickerOnlyDispatcherAndBatchMixedPropagation", func(t *testing.T) {
		ls := newFakeSwarmLS()
		dir := t.TempDir()
		mgr, err := NewManager(ls, dir, dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		pickerFed := &cl1PickerOnlyFed{
			pickerPeer:  "peer-picked-1",
			pickerSlots: 16,
			pickerOK:    true,
		}
		mgr.SetFederationDispatcher(pickerFed)

		coordConv := "conv-cl1-batch"
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             "CL1 Batch & Picker",
			GoalPurpose:       "Verify PickHostForTask fallback and batch/mixed propagation",
			CoordinatorConvID: coordConv,
		})
		if err != nil {
			t.Fatal(err)
		}

		batchMems, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         "bw",
			N:            2,
			Role:         RoleWorker,
			Model:        "hydrogen-high",
			Transport:    TransportAuto,
			ComlinkPeer:  "auto",
			Brief:        "batch auto routing",
		})
		if err != nil {
			t.Fatalf("SpawnMemberBatch(auto): %v", err)
		}
		if len(batchMems) != 2 {
			t.Fatalf("expected 2 batch members, got %d", len(batchMems))
		}
		for _, m := range batchMems {
			if m.Transport != TransportComlink || m.ComlinkPeer != "peer-picked-1" {
				t.Fatalf("expected batch member routed to peer-picked-1, got %+v", m)
			}
		}

		mixedMems, err := mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Members: []SpawnMemberRequest{
				{Name: "mix-ver", Role: RoleVerifier, Model: "opus-high", Transport: TransportAuto, Brief: "mixed ver"},
				{Name: "mix-wrk", Role: RoleWorker, Model: "hydrogen-high", Transport: TransportComlink, ComlinkPeer: "auto", Brief: "mixed wrk"},
			},
		})
		if err != nil {
			t.Fatalf("SpawnMembersMixed(auto): %v", err)
		}
		if len(mixedMems) != 2 {
			t.Fatalf("expected 2 mixed members, got %d", len(mixedMems))
		}
		for _, m := range mixedMems {
			if m.Transport != TransportComlink || m.ComlinkPeer != "peer-picked-1" {
				t.Fatalf("expected mixed member routed to peer-picked-1, got %+v", m)
			}
		}
	})
}

func TestCL1_AutoScalePoolVerifierToVerifierFarm(t *testing.T) {
	ctx := context.Background()

	t.Run("SaturatedLocalPoolAutoScalesParkedCrossFamilyVerifierToRemoteVerifierFarm", func(t *testing.T) {
		ls := newFakeSwarmLS()
		dir := t.TempDir()
		mgr, err := NewManager(ls, dir, dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		ls.setModels([]lsclient.ModelInfo{
			{Label: "Claude Opus 5.5 (High)", ModelEnum: "MODEL_CLAUDE_OPUS_5_5_HIGH", QuotaKnown: true, QuotaPct: 90},
			{Label: "Gemini 4 Hydrogen (High)", ModelEnum: "MODEL_GEMINI_4_HYDROGEN_HIGH", QuotaKnown: true, QuotaPct: 90},
		})

		fed := &cl1AutoSelectFed{
			selectedPeer: "peer-verifier-farm-1",
			selectedOK:   true,
		}
		mgr.SetFederationDispatcher(fed)

		rootCoord := "conv-cl1-vf-root"
		s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:                  "Verifier Farm AutoScale Root",
			GoalPurpose:            "Verify saturated verifier pool scales parked verifiers onto remote verifier_farm peers",
			CoordinatorConvID:      rootCoord,
			DefaultWitnessStrategy: "cross_family",
			DefaultWitnessCount:    2,
		})
		if err != nil {
			t.Fatal(err)
		}

		// Local initial cross-family verifiers on S0.
		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "ver-a", Role: RoleVerifier, Model: "opus-high", StartParked: true, Brief: "local anthropic",
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "ver-g", Role: RoleVerifier, Model: "hydrogen-high", StartParked: true, Brief: "local google",
		}); err != nil {
			t.Fatal(err)
		}
		startedBefore := len(ls.started)

		// Saturate both families in treeTracker and trigger autoScalePoolVerifierAsync.
		ls0, err := mgr.getLiveShallow(s0.SwarmID)
		if err != nil {
			t.Fatal(err)
		}
		ls0.treeTracker.AdjustPoolVerifierInFlight(s0.SwarmID, "ver-a", LazyVerifierAutoScaleQueue+2)
		ls0.treeTracker.AdjustPoolVerifierInFlight(s0.SwarmID, "ver-g", LazyVerifierAutoScaleQueue+2)

		mgr.autoScalePoolVerifierAsync(s0.SwarmID, "anthropic")
		mgr.autoScalePoolVerifierAsync(s0.SwarmID, "google")

		s0After, ok := mgr.GetSwarm(s0.SwarmID)
		if !ok {
			t.Fatal("GetSwarm S0 returned false")
		}
		verA := s0After.Members["ver-anthropic-auto-2"]
		verG := s0After.Members["ver-google-auto-2"]
		if verA == nil || verG == nil {
			t.Fatalf("expected ver-anthropic-auto-2 and ver-google-auto-2, got members=%+v", s0After.Members)
		}
		for _, v := range []*MemberRecord{verA, verG} {
			if v.Role != RoleVerifier || v.Transport != TransportComlink || v.ComlinkPeer != "peer-verifier-farm-1" {
				t.Fatalf("expected remote verifier_farm member, got %+v", v)
			}
			if !v.StartParked || v.State != MemberStateWaiting {
				t.Fatalf("expected StartParked=true and waiting state, got %+v", v)
			}
		}
		if len(ls.started) != startedBefore {
			t.Fatalf("expected 0 new local StartCascade calls for remote auto-scaled verifiers, got %d -> %d", startedBefore, len(ls.started))
		}

		// Verify SelectBestRemotePeerForTask received PreferredRole="verifier_farm" for both families.
		fed.mu.Lock()
		reqs := append([]RemotePeerSelectionRequest(nil), fed.selectionRequests...)
		fed.mu.Unlock()
		if len(reqs) != 2 {
			t.Fatalf("expected 2 SelectBestRemotePeerForTask calls, got %d", len(reqs))
		}
		if reqs[0].PreferredRole != "verifier_farm" || reqs[0].TargetFamily != "anthropic" {
			t.Fatalf("unexpected reqs[0]: %+v", reqs[0])
		}
		if reqs[1].PreferredRole != "verifier_farm" || reqs[1].TargetFamily != "google" {
			t.Fatalf("unexpected reqs[1]: %+v", reqs[1])
		}

		// Verify poolVerifierInfo recorded remote Comlink metadata for lazy child inheritance.
		poolInfos := ls0.treeTracker.ListPoolVerifiers(s0.SwarmID)
		foundRemoteA := false
		for _, pv := range poolInfos {
			if pv.Name == "ver-anthropic-auto-2" {
				foundRemoteA = true
				if pv.Transport != TransportComlink || pv.ComlinkPeer != "peer-verifier-farm-1" || pv.ComlinkCallID == "" {
					t.Fatalf("unexpected poolVerifierInfo for remote auto-scaled verifier: %+v", pv)
				}
			}
		}
		if !foundRemoteA {
			t.Fatalf("ver-anthropic-auto-2 missing from treeTracker.ListPoolVerifiers")
		}
	})

	t.Run("AutoScaleFallsBackToLocalWhenZeroRemotePeersOrRegisterFails", func(t *testing.T) {
		ls := newFakeSwarmLS()
		dir := t.TempDir()
		mgr, err := NewManager(ls, dir, dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer mgr.Close()

		fed := &cl1AutoSelectFed{
			selectedPeer: "peer-vf-dead",
			selectedOK:   true,
			registerErr:  errors.New("remote verifier_farm unreachable"),
		}
		mgr.SetFederationDispatcher(fed)

		rootCoord := "conv-cl1-vf-fallback"
		s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             "Verifier Farm Fallback Root",
			GoalPurpose:       "Verify local fallback when remote verifier_farm registration fails",
			CoordinatorConvID: rootCoord,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "ver-a", Role: RoleVerifier, Model: "opus-high", StartParked: true, Brief: "local anthropic",
		}); err != nil {
			t.Fatal(err)
		}
		mgr.autoScalePoolVerifierAsync(s0.SwarmID, "anthropic")

		s0After, ok := mgr.GetSwarm(s0.SwarmID)
		if !ok {
			t.Fatal("GetSwarm returned false")
		}
		verA := s0After.Members["ver-anthropic-auto-2"]
		if verA == nil || verA.Transport != TransportLocal || !verA.StartParked {
			t.Fatalf("expected fallback to local parked verifier, got %+v", verA)
		}
	})
}
