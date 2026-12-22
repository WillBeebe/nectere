package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

type cl1BaseFed struct {
	mu                 sync.Mutex
	pickerPeer         string
	pickerSlots        int
	pickerOK           bool
	registerErr        error
	pickerFamilies     []string
	registeredMembers  []*MemberRecord
	registeredSwarmIDs []string
	closed             []string
}

func (f *cl1BaseFed) RegisterRemoteMember(_ context.Context, swarmID string, mem *MemberRecord) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.registerErr != nil {
		return "", f.registerErr
	}
	f.registeredSwarmIDs = append(f.registeredSwarmIDs, swarmID)
	f.registeredMembers = append(f.registeredMembers, cloneMember(mem))
	return "call-" + mem.ComlinkPeer + "-" + mem.Name, nil
}
func (f *cl1BaseFed) DispatchRemoteTask(_ context.Context, _ string, _ *MemberRecord, _ *TaskRecord, _ []string) error {
	return nil
}
func (f *cl1BaseFed) DispatchRemoteReview(_ context.Context, _ string, _ *MemberRecord, _ *TaskRecord, _ string, _ []byte) error {
	return nil
}
func (f *cl1BaseFed) CloseRemoteMember(_ context.Context, _ string, mem *MemberRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = append(f.closed, mem.Name)
	return nil
}
func (f *cl1BaseFed) PickHostForTaskFamily(modelFamily string) (string, int, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pickerFamilies = append(f.pickerFamilies, modelFamily)
	return f.pickerPeer, f.pickerSlots, f.pickerOK
}

type cl1AutoSelectFed struct {
	cl1BaseFed
	selectedPeer      string
	selectedOK        bool
	selectionRequests []RemotePeerSelectionRequest
}

func (f *cl1AutoSelectFed) SelectBestRemotePeerForTask(req RemotePeerSelectionRequest) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.selectionRequests = append(f.selectionRequests, req)
	return f.selectedPeer, f.selectedOK
}

type cl1PickerOnlyFed struct{ cl1BaseFed }

func TestCL1_SpawnAutoPeerSelectionAndFallbacks(t *testing.T) {
	t.Run("ComlinkAutoAndOmittedPeerRouteViaSelectBestRemotePeer", func(t *testing.T) {
		f := newTestHarness(t).initSwarm("conv-cl1-auto-1", "CL1 Auto Routing", "Verify comlink_peer=auto routing")
		fed := &cl1AutoSelectFed{selectedPeer: "peer-v2-worker-best", selectedOK: true}
		f.mgr.SetFederationDispatcher(fed)

		w1 := f.spawn("w-auto-1", RoleWorker, "pro", func(r *SpawnMemberRequest) {
			r.Transport, r.ComlinkPeer = TransportComlink, "auto"
		})
		wantTrue(t, w1.Transport == TransportComlink && w1.ComlinkPeer == "peer-v2-worker-best" && w1.ComlinkCallID != "" && len(f.ls.started) == 0, "unexpected w1: %+v started=%d", w1, len(f.ls.started))

		fed.mu.Lock()
		fed.selectedPeer = "peer-v2-ver-farm"
		fed.mu.Unlock()
		for _, tc := range []struct {
			name, role, model, transport, peer, wantPeer string
		}{
			{"v-auto-1", RoleVerifier, "opus-high", TransportComlink, "", "peer-v2-ver-farm"},
			{"w-auto-2", RoleWorker, "pro", TransportAuto, "", "peer-v2-ver-farm"},
			{"w-auto-3", RoleWorker, "pro", "", "auto", "peer-v2-ver-farm"},
			{"w-explicit", RoleWorker, "", TransportAuto, "peer-explicit-1", "peer-explicit-1"},
		} {
			m := f.spawn(tc.name, tc.role, tc.model, func(r *SpawnMemberRequest) {
				r.Transport, r.ComlinkPeer = tc.transport, tc.peer
			})
			wantTrue(t, m.Transport == TransportComlink && m.ComlinkPeer == tc.wantPeer, "%s: got %+v want %s", tc.name, m, tc.wantPeer)
		}

		fed.mu.Lock()
		reqs := slices.Clone(fed.selectionRequests)
		fed.mu.Unlock()
		wantTrue(t, len(reqs) == 4 && reqs[0].PreferredRole == "worker" && reqs[0].TargetFamily == "google" && reqs[0].MinFreeSlots == 1 &&
			reqs[1].PreferredRole == "verifier_farm" && reqs[1].TargetFamily == "anthropic", "unexpected selectionRequests: %+v", reqs)
	})

	t.Run("FailClosedLocalFallbackWhenAutoFindsZeroPeers_AndErrorWhenComlinkForced", func(t *testing.T) {
		f := newTestHarness(t).initSwarm("conv-cl1-fallback", "CL1 Fallback", "Verify fallback")
		wantErr(t, drop(f.mgr.SpawnMember(f.h.ctx, SpawnMemberRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "w-forced-nil", Role: RoleWorker, Transport: TransportComlink, Brief: "fail"})), "comlink")
		lf1 := f.spawn("w-auto-nil-fed", RoleWorker, "pro", func(r *SpawnMemberRequest) { r.Transport = TransportAuto })
		_, startedOK := f.ls.started[lf1.ConversationID]
		wantTrue(t, startedOK && lf1.Transport == TransportLocal && lf1.ComlinkPeer == "", "unexpected local fallback 1: %+v", lf1)

		fed := &cl1AutoSelectFed{cl1BaseFed: cl1BaseFed{pickerPeer: "stale-or-v1-peer", pickerSlots: 10, pickerOK: true}}
		f.mgr.SetFederationDispatcher(fed)
		wantErr(t, drop(f.mgr.SpawnMember(f.h.ctx, SpawnMemberRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "w-forced-0peers", Role: RoleWorker, Transport: TransportComlink, ComlinkPeer: "auto", Brief: "fail"})), "verified v2 comlink peer")
		lf2 := f.spawn("w-auto-0peers", RoleWorker, "pro", func(r *SpawnMemberRequest) { r.Transport, r.ComlinkPeer = TransportAuto, "auto" })
		wantTrue(t, lf2.Transport == TransportLocal && lf2.ComlinkPeer == "", "unexpected local fallback 2: %+v", lf2)

		fed.mu.Lock()
		fed.selectedPeer, fed.selectedOK, fed.registerErr = "peer-flaky", true, errors.New("dial timeout")
		fed.mu.Unlock()
		lf3 := f.spawn("w-auto-dial-err", RoleWorker, "pro", func(r *SpawnMemberRequest) { r.Transport = TransportAuto })
		wantTrue(t, lf3.Transport == TransportLocal && lf3.ComlinkPeer == "", "unexpected local fallback 3: %+v", lf3)
	})

	t.Run("PickerOnlyDispatcherAndBatchMixedPropagation", func(t *testing.T) {
		f := newTestHarness(t).initSwarm("conv-cl1-batch", "CL1 Batch", "Picker fallback")
		f.mgr.SetFederationDispatcher(&cl1PickerOnlyFed{cl1BaseFed{pickerPeer: "peer-picked-1", pickerSlots: 16, pickerOK: true}})

		batchMems, err := f.mgr.SpawnMemberBatch(f.h.ctx, SpawnMemberBatchRequest{
			SwarmID: f.id, CallerConvID: f.coordConv, Name: "bw", N: 2, Role: RoleWorker, Model: "pro", Transport: TransportAuto, ComlinkPeer: "auto", Brief: "batch",
		})
		noErr(t, err, "SpawnMemberBatch")
		wantEq(t, len(batchMems), 2, "batch len")
		mixedMems := f.spawnMixed(nil,
			SpawnMemberRequest{Name: "mix-ver", Role: RoleVerifier, Model: "opus-high", Transport: TransportAuto, Brief: "ver"},
			SpawnMemberRequest{Name: "mix-wrk", Role: RoleWorker, Model: "pro", Transport: TransportComlink, ComlinkPeer: "auto", Brief: "wrk"},
		)
		wantEq(t, len(mixedMems), 2, "mixed len")
		for _, m := range append(batchMems, mixedMems...) {
			wantTrue(t, m.Transport == TransportComlink && m.ComlinkPeer == "peer-picked-1", "expected peer-picked-1, got %+v", m)
		}
	})
}

func TestCL1_AutoScalePoolVerifierToVerifierFarm(t *testing.T) {
	t.Run("SaturatedLocalPoolAutoScalesParkedCrossFamilyVerifierToRemoteVerifierFarm", func(t *testing.T) {
		ls := newTestFakeLS()
		ls.setModels([]lsclient.ModelInfo{
			{Label: "Claude Opus (High)", ModelEnum: "MODEL_CLAUDE_OPUS_HIGH", QuotaKnown: true, QuotaPct: 90},
			{Label: "Gemini Pro", ModelEnum: "MODEL_GEMINI_PRO", QuotaKnown: true, QuotaPct: 90},
		})
		f := newTestHarness(t, withLS(ls)).initSwarm("conv-cl1-vf-root", "Verifier Farm Root", "AutoScale to verifier_farm", func(r *InitSwarmRequest) {
			r.DefaultWitnessStrategy, r.DefaultWitnessCount = "cross_family", 2
		})
		fed := &cl1AutoSelectFed{selectedPeer: "peer-verifier-farm-1", selectedOK: true}
		f.mgr.SetFederationDispatcher(fed)

		f.spawn("ver-a", RoleVerifier, "opus-high", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.spawn("ver-g", RoleVerifier, "pro", func(r *SpawnMemberRequest) { r.StartParked = true })
		startedBefore := len(ls.started)

		ls0 := f.live()
		ls0.treeTracker.AdjustPoolVerifierInFlight(f.id, "ver-a", LazyVerifierAutoScaleQueue+2)
		ls0.treeTracker.AdjustPoolVerifierInFlight(f.id, "ver-g", LazyVerifierAutoScaleQueue+2)
		f.mgr.autoScalePoolVerifierAsync(f.id, "anthropic")
		f.mgr.autoScalePoolVerifierAsync(f.id, "google")

		s0After := f.state()
		for _, name := range []string{"ver-anthropic-auto-2", "ver-google-auto-2"} {
			v := s0After.Members[name]
			wantTrue(t, v != nil && v.Role == RoleVerifier && v.Transport == TransportComlink && v.ComlinkPeer == "peer-verifier-farm-1" && v.StartParked && v.State == MemberStateWaiting, "unexpected %s: %+v", name, v)
		}
		wantEq(t, len(ls.started), startedBefore, "expected 0 new local StartCascade calls")

		fed.mu.Lock()
		reqs := slices.Clone(fed.selectionRequests)
		fed.mu.Unlock()
		wantTrue(t, len(reqs) == 2 && reqs[0].PreferredRole == "verifier_farm" && reqs[0].TargetFamily == "anthropic" &&
			reqs[1].PreferredRole == "verifier_farm" && reqs[1].TargetFamily == "google", "unexpected selectionRequests: %+v", reqs)

		poolInfos := ls0.treeTracker.ListPoolVerifiers(f.id)
		wantTrue(t, slices.ContainsFunc(poolInfos, func(pv poolVerifierInfo) bool {
			return pv.Name == "ver-anthropic-auto-2" && pv.Transport == TransportComlink && pv.ComlinkPeer == "peer-verifier-farm-1" && pv.ComlinkCallID != ""
		}), "ver-anthropic-auto-2 missing/invalid in ListPoolVerifiers: %+v", poolInfos)
	})

	t.Run("AutoScaleFallsBackToLocalWhenZeroRemotePeersOrRegisterFails", func(t *testing.T) {
		f := newTestHarness(t).initSwarm("conv-cl1-vf-fallback", "Verifier Farm Fallback", "Local fallback")
		f.mgr.SetFederationDispatcher(&cl1AutoSelectFed{
			cl1BaseFed:   cl1BaseFed{registerErr: errors.New("unreachable")},
			selectedPeer: "peer-vf-dead", selectedOK: true,
		})
		f.spawn("ver-a", RoleVerifier, "opus-high", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.mgr.autoScalePoolVerifierAsync(f.id, "anthropic")
		v := f.state().Members["ver-anthropic-auto-2"]
		wantTrue(t, v != nil && v.Transport == TransportLocal && v.StartParked, "expected local fallback verifier, got %+v", v)
	})
}

type cl1ProfileSelectFed struct {
	cl1BaseFed
	profileSel  RemoteHostProfileSelection
	profileReqs []RemoteHostProfileRequest
	dirPeers    []FederationPeerInfo
	cancels     []RemoteTaskCancelRequest
}

func (f *cl1ProfileSelectFed) SelectHostForProfile(req RemoteHostProfileRequest) RemoteHostProfileSelection {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.profileReqs = append(f.profileReqs, req)
	return f.profileSel
}

func (f *cl1ProfileSelectFed) ListFederationPeersForSwarm(_ context.Context, _ FederationPeerQuery) ([]FederationPeerInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.dirPeers), nil
}

func (f *cl1ProfileSelectFed) CancelRemoteTask(_ context.Context, req RemoteTaskCancelRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancels = append(f.cancels, req)
	return nil
}

type cl1TaskProfileAdapterFed struct {
	cl1BaseFed
	profileSel  RemoteHostProfileSelection
	profileReqs []RemoteHostProfileRequest
}

func (f *cl1TaskProfileAdapterFed) SelectHostForTaskProfile(req RemoteHostProfileRequest) RemoteHostProfileSelection {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.profileReqs = append(f.profileReqs, req)
	return f.profileSel
}

func TestFederationPeerInfo_16HostCapacityFieldsJSONParity(t *testing.T) {
	now := time.Date(2026, 12, 11, 3, 0, 0, 0, time.UTC)
	want := FederationPeerInfo{
		PeerNumber:                "peer0001",
		PeerShortID:               "peer0001",
		State:                     "online",
		Online:                    true,
		ProtoVersion:              2,
		HelloVerified:             true,
		Eligible:                  true,
		Score:                     1324,
		FreeSlots:                 64,
		CapacityUpdatedAt:         now,
		HostLabel:                 "workstation-64c",
		AcceptsSelf:               true,
		DualLaneReady:             true,
		CPUCores:                  64,
		Load1mMilli:               1250,
		CPUIdlePct:                94,
		CPUPressureSomeAvg10Milli: 420,
		MemTotalBytes:             128 << 30,
		MemAvailBytes:             96 << 30,
		SwapUsedBytes:             128 << 20,
		DiskFreeBytes:             512 << 30,
		InboundActive:             2,
		InboundMax:                8,
		WarmRepoFingerprints:      []string{"fp-main"},
		GoCacheWarm:               true,
		AvailableTools:            []string{"go1.26", "cmd_exec", "gate_witness"},
	}

	raw, err := json.Marshal(want)
	noErr(t, err, "json.Marshal(FederationPeerInfo)")
	var rawMap map[string]any
	noErr(t, json.Unmarshal(raw, &rawMap), "json.Unmarshal(map)")
	for _, k := range []string{
		"host_label", "accepts_self", "dual_lane_ready", "cpu_cores",
		"load_1m_milli", "cpu_idle_pct", "cpu_psi_avg10_milli",
		"mem_total_bytes", "mem_avail_bytes", "swap_used_bytes", "disk_free_bytes",
		"inbound_active", "inbound_max", "warm_repo_fps", "gocache_warm", "available_tools",
	} {
		_, ok := rawMap[k]
		wantTrue(t, ok, "missing HostCapacity mirror JSON key %q in %s", k, string(raw))
	}

	var got FederationPeerInfo
	noErr(t, json.Unmarshal(raw, &got), "json.Unmarshal(FederationPeerInfo)")
	wantTrue(t, reflect.DeepEqual(got, want), "FederationPeerInfo JSON round-trip mismatch:\ngot  %+v\nwant %+v", got, want)

	f := newTestHarness(t).initSwarm("conv-cl1-peerinfo", "PeerInfo Projection", "Verify 16 HostCapacity fields")
	f.mgr.SetFederationDispatcher(&cl1ProfileSelectFed{dirPeers: []FederationPeerInfo{want}})
	snap, err := f.mgr.ListFederationPeers(context.Background(), FederationPeerQuery{})
	noErr(t, err, "ListFederationPeers")
	wantTrue(t, snap.Count == 1 && snap.EligibleCount == 1 && reflect.DeepEqual(snap.Peers[0], want), "unexpected ListFederationPeers snapshot: %+v", snap)
}

func TestAutoFederation_SelectHostForProfileDelegationAndPrecedence(t *testing.T) {
	t.Run("ProfileSelectorReplacesLegacyPickHostFallback", func(t *testing.T) {
		f := newTestHarness(t).initSwarm("conv-cl1-profile-1", "Profile Selector", "Unify local/remote selection")
		fed := &cl1ProfileSelectFed{
			cl1BaseFed: cl1BaseFed{pickerPeer: "legacy-picker-peer", pickerSlots: 16, pickerOK: true},
			profileSel: RemoteHostProfileSelection{
				Local:  true,
				Peer:   "local",
				Score:  1060,
				Reason: "selected_local_host",
			},
		}
		f.mgr.SetFederationDispatcher(fed)

		sel, err := f.mgr.selectHostForTaskProfile(RemoteHostProfileRequest{
			SwarmID:         f.id,
			TaskKind:        "llm_worker",
			PlacementPolicy: PlacementPolicyAutoResource,
			ModelFamily:     "google",
		})
		noErr(t, err, "selectHostForTaskProfile(local)")
		wantTrue(t, sel.Local && sel.Peer == "local" && sel.Score == 1060 && sel.Reason == "selected_local_host", "unexpected local selection: %+v", sel)

		fed.mu.Lock()
		pickerCalls := len(fed.pickerFamilies)
		fed.profileSel = RemoteHostProfileSelection{
			Reason:          "mesh_only_no_eligible_peer",
			FailClosedError: "mesh_only placement failed: no eligible Comlink v2 peer available",
		}
		fed.mu.Unlock()
		wantEq(t, pickerCalls, 0, "legacy PickHostForTaskFamily must NOT run when RemoteHostProfileSelector is present")

		failSel, failErr := f.mgr.selectHostForTaskProfile(RemoteHostProfileRequest{
			SwarmID:         f.id,
			PlacementPolicy: PlacementPolicyMeshOnly,
		})
		wantTrue(t, failErr != nil && failSel.FailClosedError != "", "expected fail-closed error under mesh_only, got sel=%+v err=%v", failSel, failErr)
		fed.mu.Lock()
		pickerCallsAfter := len(fed.pickerFamilies)
		fed.mu.Unlock()
		wantEq(t, pickerCallsAfter, 0, "legacy PickHostForTaskFamily must remain bypassed on mesh_only fail-closed")
	})

	t.Run("ResolvesSwarmAndEnvPolicy_InfersHeavyCompute_AndSupportsAdapterAndLegacyPicker", func(t *testing.T) {
		f := newTestHarness(t).initSwarm("conv-cl1-profile-2", "Policy & Inference", "Resolve policy defaults")
		f.task("t_heavy_build", "Run go test -race ./...", func(r *CreateTaskRequest) {
			r.CapabilityTags = []string{"go"}
		})
		ls0 := f.live()
		ls0.mu.Lock()
		mutateMetadataForTest(ls0, func(st *SwarmSnapshot) { st.PlacementPolicy = PlacementPolicyPreferMesh })
		ls0.mu.Unlock()

		adapterFed := &cl1TaskProfileAdapterFed{
			cl1BaseFed: cl1BaseFed{pickerPeer: "legacy-picker", pickerSlots: 8, pickerOK: true},
			profileSel: RemoteHostProfileSelection{
				Local:  false,
				Peer:   "peer-64c",
				Score:  1324,
				Reason: "selected_highest_scored_verified_v2_peer",
			},
		}
		f.mgr.SetFederationDispatcher(adapterFed)

		sel, err := f.mgr.selectHostForTaskProfile(RemoteHostProfileRequest{
			SwarmID:  f.id,
			TaskName: "t_heavy_build",
		})
		noErr(t, err, "selectHostForTaskProfile(adapter)")
		wantTrue(t, !sel.Local && sel.Peer == "peer-64c" && sel.Score == 1324, "unexpected adapter selection: %+v", sel)

		adapterFed.mu.Lock()
		reqs := slices.Clone(adapterFed.profileReqs)
		legacyCalls := len(adapterFed.pickerFamilies)
		adapterFed.mu.Unlock()
		wantEq(t, legacyCalls, 0, "legacy PickHostForTaskFamily must NOT run when RemoteHostTaskProfileSelector is present")
		wantTrue(t, len(reqs) == 1 && reqs[0].PlacementPolicy == PlacementPolicyPreferMesh && reqs[0].HeavyCompute && reqs[0].MinFreeSlots == 1,
			"expected swarm PlacementPolicy=prefer_mesh + HeavyCompute=true, got %+v", reqs)

		// Verify env NECTERE_MESH_PLACEMENT_POLICY fallback when swarm policy is unset and dispatcher is legacy picker.
		fEnv := newTestHarness(t).initSwarm("conv-cl1-profile-env", "Env Fallback", "Legacy picker + env")
		t.Setenv(EnvMeshPlacementPolicy, PlacementPolicyMeshOnly)
		fEnv.mgr.SetFederationDispatcher(&cl1PickerOnlyFed{cl1BaseFed{pickerPeer: "peer-legacy-picked", pickerSlots: 12, pickerOK: true}})
		legacySel, err := fEnv.mgr.selectHostForTaskProfile(RemoteHostProfileRequest{
			SwarmID:     fEnv.id,
			ModelFamily: "google",
		})
		noErr(t, err, "selectHostForTaskProfile(legacy picker)")
		wantTrue(t, !legacySel.Local && legacySel.Peer == "peer-legacy-picked" && legacySel.Score == 12 && legacySel.Reason == "legacy_host_picker",
			"unexpected legacy picker selection: %+v", legacySel)

		// When env requires mesh_only and picker returns empty, must fail closed.
		fEnv.mgr.SetFederationDispatcher(&cl1PickerOnlyFed{cl1BaseFed{pickerOK: false}})
		_, failErr := fEnv.mgr.selectHostForTaskProfile(RemoteHostProfileRequest{SwarmID: fEnv.id, ModelFamily: "google"})
		wantTrue(t, failErr != nil, "expected mesh_only fail-closed when legacy picker returns no peer")
	})
}

func TestBlockFastRemoteCancel_ComlinkSiblingWitnessPropagation(t *testing.T) {
	t.Run("PropagatesCancelToComlinkWitnessAndLocalSiblingTogether", func(t *testing.T) {
		f := newTestHarness(t).initSwarm("conv-cl1-bf-remote", "BlockFast Remote Cancel", "Propagate block_fast cancel to comlink:* witnesses", func(r *InitSwarmRequest) {
			r.DefaultWitnessStrategy, r.DefaultWitnessCount = "same_family", 2
		})
		cancelerFed := &cl1ProfileSelectFed{
			cl1BaseFed: cl1BaseFed{pickerPeer: "peer-remote-wit-1", pickerSlots: 8, pickerOK: true},
		}
		f.mgr.SetFederationDispatcher(cancelerFed)

		f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		v2Remote := f.spawn("v2-remote", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Transport = TransportComlink
			r.ComlinkPeer = "peer-remote-wit-1"
			r.StartParked = true
		})
		v3Local := f.spawn("v3-local", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		wantTrue(t, strings.HasPrefix(v2Remote.ConversationID, "comlink:"), "expected comlink:* convID, got %q", v2Remote.ConversationID)

		rec := f.task("t_bf_remote", "Remote witness supersede test", func(r *CreateTaskRequest) {
			r.Witnesses = []string{"v1", "v2-remote", "v3-local"}
		})
		wantEq(t, rec.DissentPolicy, "block_fast", "3 witnesses must select block_fast")

		f.claim("t_bf_remote", "w1")
		f.report("w1", "t_bf_remote", "Candidate patch with bug")

		cancelsBefore := len(f.ls.cancelledList())
		rev := f.review("v1", "t_bf_remote", true, "Nil deref in handler")
		wantTrue(t, rev.Status == TaskStatusReviewed && isFastRejectReady(rev), "expected fastRejectReady after v1 dissent, got %s", rev.Status)

		// Local idle sibling v3-local still gets local CancelCascadeInvocation.
		wantTrue(t, slices.Contains(f.ls.cancelledList()[cancelsBefore:], v3Local.ConversationID),
			"expected local CancelCascadeInvocation for v3-local")

		// Remote comlink:* sibling v2-remote MUST propagate CancelRemoteTask via RemoteTaskCanceler.
		cancelerFed.mu.Lock()
		gotCancels := slices.Clone(cancelerFed.cancels)
		cancelerFed.mu.Unlock()
		wantEq(t, len(gotCancels), 1, "expected 1 CancelRemoteTask call for comlink:* witness")
		rc := gotCancels[0]
		wantTrue(t, rc.SwarmID == f.id &&
			rc.Peer == "peer-remote-wit-1" &&
			rc.MemberName == "v2-remote" &&
			rc.TaskName == "t_bf_remote" &&
			rc.Generation == 1 &&
			rc.ConvID == v2Remote.ConversationID &&
			rc.Dissenter == "v1" &&
			rc.Reason == "block_fast_superseded_by:@v1",
			"unexpected RemoteTaskCancelRequest: %+v", rc)
	})

	t.Run("DispatcherWithoutRemoteTaskCancelerDegradesGracefully", func(t *testing.T) {
		f := newTestHarness(t).initSwarm("conv-cl1-bf-noop", "BlockFast Remote Noop", "Optional canceler interface")
		f.mgr.SetFederationDispatcher(&cl1BaseFed{})
		f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.spawn("v2-remote", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Transport = TransportComlink
			r.ComlinkPeer = "peer-remote-wit-2"
			r.StartParked = true
		})
		f.task("t_bf_noop", "Noop canceler test", func(r *CreateTaskRequest) {
			r.Witnesses = []string{"v1", "v2-remote"}
		})
		f.claim("t_bf_noop", "w1")
		f.report("w1", "t_bf_noop", "Patch")
		rev := f.review("v1", "t_bf_noop", true, "Defective")
		wantTrue(t, rev.Status == TaskStatusReviewed && isFastRejectReady(rev), "expected fastRejectReady without panic when RemoteTaskCanceler absent")
	})
}

type rankedRetryFaultFed struct {
	cl1BaseFed
	selectFn        func(RemoteHostProfileRequest) RemoteHostProfileSelection
	failPeers       map[string]error
	attemptPeerHist []string
}

func (f *rankedRetryFaultFed) SelectHostForProfile(req RemoteHostProfileRequest) RemoteHostProfileSelection {
	if f.selectFn != nil {
		return f.selectFn(req)
	}
	return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "default_local"}
}

func (f *rankedRetryFaultFed) RegisterRemoteMember(ctx context.Context, swarmID string, mem *MemberRecord) (string, error) {
	f.mu.Lock()
	f.attemptPeerHist = append(f.attemptPeerHist, mem.ComlinkPeer)
	err := f.failPeers[mem.ComlinkPeer]
	f.mu.Unlock()
	if err != nil {
		return "", err
	}
	return f.cl1BaseFed.RegisterRemoteMember(ctx, swarmID, mem)
}

func (f *rankedRetryFaultFed) attempts() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.attemptPeerHist)
}

func TestSpawnMember_RankedPeersFaultInjectionRetryBeforeLocalFallback(t *testing.T) {
	t.Run("AutoTransportRetriesRanked1AndRanked2BeforeLocalFallback", func(t *testing.T) {
		f := newTestHarness(t).initSwarm("conv-ranked-retry-1", "Ranked Retry Auto", "Verify Ranked[1..] retry before local fallback")
		fed := &rankedRetryFaultFed{
			selectFn: func(RemoteHostProfileRequest) RemoteHostProfileSelection {
				return RemoteHostProfileSelection{
					Local:       false,
					Peer:        "peer-vf-0",
					RankedPeers: []string{"peer-vf-0", "peer-vf-1", "peer-vf-2"},
					Reason:      "selected_remote_peer",
				}
			},
			failPeers: map[string]error{
				"peer-vf-0": errors.New("dial timeout on peer-vf-0"),
			},
		}
		f.mgr.SetFederationDispatcher(fed)

		// Ranked[0] fails -> succeeds on Ranked[1] without local StartCascade.
		v1 := f.spawn("v-retry-1", RoleVerifier, "pro", func(r *SpawnMemberRequest) {
			r.Transport = TransportAuto
			r.StartParked = true
		})
		wantTrue(t, v1.Transport == TransportComlink && v1.ComlinkPeer == "peer-vf-1" && len(f.ls.started) == 0,
			"expected Ranked[1] failover to peer-vf-1, got %+v started=%d", v1, len(f.ls.started))
		wantTrue(t, slices.Equal(fed.attempts(), []string{"peer-vf-0", "peer-vf-1"}),
			"expected attempt order [peer-vf-0 peer-vf-1], got %v", fed.attempts())

		// Ranked[0] and Ranked[1] both fail -> succeeds on Ranked[2].
		fed.mu.Lock()
		fed.attemptPeerHist = nil
		fed.failPeers["peer-vf-1"] = errors.New("handshake reset on peer-vf-1")
		fed.mu.Unlock()
		v2 := f.spawn("v-retry-2", RoleVerifier, "pro", func(r *SpawnMemberRequest) {
			r.Transport = TransportAuto
			r.StartParked = true
		})
		wantTrue(t, v2.Transport == TransportComlink && v2.ComlinkPeer == "peer-vf-2" && len(f.ls.started) == 0,
			"expected Ranked[2] failover to peer-vf-2, got %+v started=%d", v2, len(f.ls.started))
		wantTrue(t, slices.Equal(fed.attempts(), []string{"peer-vf-0", "peer-vf-1", "peer-vf-2"}),
			"expected attempt order [peer-vf-0 peer-vf-1 peer-vf-2], got %v", fed.attempts())

		// All 3 ranked peers fail -> falls back to TransportLocal after exhausting Ranked[0..2].
		fed.mu.Lock()
		fed.attemptPeerHist = nil
		fed.failPeers["peer-vf-2"] = errors.New("refused on peer-vf-2")
		fed.mu.Unlock()
		v3 := f.spawn("v-retry-local", RoleVerifier, "pro", func(r *SpawnMemberRequest) {
			r.Transport = TransportAuto
			r.StartParked = true
		})
		wantTrue(t, v3.Transport == TransportLocal && v3.ComlinkPeer == "" && len(f.ls.started) == 1,
			"expected local fallback after exhausting Ranked[0..2], got %+v started=%d", v3, len(f.ls.started))
		wantTrue(t, slices.Equal(fed.attempts(), []string{"peer-vf-0", "peer-vf-1", "peer-vf-2"}),
			"expected all 3 ranked peers attempted before local fallback, got %v", fed.attempts())
	})

	t.Run("ComlinkAutoAndMeshOnlyRetryRankedPeersAndFailClosedWhenAllFail", func(t *testing.T) {
		f := newTestHarness(t).initSwarm("conv-ranked-retry-2", "Ranked Retry MeshOnly", "Verify mesh_only retries Ranked[1..] then fails closed")
		fed := &rankedRetryFaultFed{
			selectFn: func(RemoteHostProfileRequest) RemoteHostProfileSelection {
				return RemoteHostProfileSelection{
					Local:       false,
					Peer:        "peer-vf-0",
					RankedPeers: []string{"peer-vf-0", "peer-vf-1"},
					Reason:      "selected_remote_peer",
				}
			},
			failPeers: map[string]error{
				"peer-vf-0": errors.New("peer-vf-0 unreachable"),
			},
		}
		f.mgr.SetFederationDispatcher(fed)

		m := f.spawn("w-mesh-retry", RoleWorker, "pro", func(r *SpawnMemberRequest) {
			r.Transport = TransportComlink
			r.ComlinkPeer = "auto"
			r.PlacementPolicy = PlacementPolicyMeshOnly
		})
		wantTrue(t, m.Transport == TransportComlink && m.ComlinkPeer == "peer-vf-1",
			"expected mesh_only failover to peer-vf-1, got %+v", m)

		fed.mu.Lock()
		fed.attemptPeerHist = nil
		fed.failPeers["peer-vf-1"] = errors.New("peer-vf-1 unreachable")
		fed.mu.Unlock()
		_, err := f.mgr.SpawnMember(f.h.ctx, SpawnMemberRequest{
			SwarmID: f.id, CallerConvID: f.coordConv, Name: "w-mesh-fail",
			Role: RoleWorker, Model: "pro", Transport: TransportAuto,
			PlacementPolicy: PlacementPolicyMeshOnly, Brief: "fail closed",
		})
		wantErr(t, err, "peer-vf-1")
		wantTrue(t, slices.Equal(fed.attempts(), []string{"peer-vf-0", "peer-vf-1"}),
			"expected both ranked peers attempted before mesh_only error, got %v", fed.attempts())
		wantEq(t, len(f.ls.started), 0, "mesh_only must never fall back to local")

		// Explicitly pinned comlink peer never retries other peers.
		fed.mu.Lock()
		fed.attemptPeerHist = nil
		fed.mu.Unlock()
		_, pinErr := f.mgr.SpawnMember(f.h.ctx, SpawnMemberRequest{
			SwarmID: f.id, CallerConvID: f.coordConv, Name: "w-pinned-fail",
			Role: RoleWorker, Model: "pro", Transport: TransportComlink,
			ComlinkPeer: "peer-vf-0", Brief: "pinned",
		})
		wantErr(t, pinErr, "peer-vf-0")
		wantTrue(t, slices.Equal(fed.attempts(), []string{"peer-vf-0"}),
			"pinned peer must not retry unrequested peers, got %v", fed.attempts())
	})
}

func TestAutoScalePoolVerifier_RankedPeersFaultInjectionRetryBeforeLocalFallback(t *testing.T) {
	t.Run("AutoScaleRetriesRanked1BeforeFallingBackToLocal", func(t *testing.T) {
		ls := newTestFakeLS()
		ls.setModels([]lsclient.ModelInfo{
			{Label: "Claude Opus (High)", ModelEnum: "MODEL_CLAUDE_OPUS_HIGH", QuotaKnown: true, QuotaPct: 90},
			{Label: "Gemini Pro", ModelEnum: "MODEL_GEMINI_PRO", QuotaKnown: true, QuotaPct: 90},
		})
		f := newTestHarness(t, withLS(ls)).initSwarm("conv-autoscale-ranked-1", "AutoScale Ranked Retry", "Retry Ranked[1..] in lineage_dispatch")
		fed := &rankedRetryFaultFed{
			selectFn: func(RemoteHostProfileRequest) RemoteHostProfileSelection {
				return RemoteHostProfileSelection{
					Local:       false,
					Peer:        "peer-vf-0",
					RankedPeers: []string{"peer-vf-0", "peer-vf-1", "peer-vf-2"},
					Reason:      "selected_remote_peer",
				}
			},
			failPeers: map[string]error{
				"peer-vf-0": errors.New("vf-0 overloaded"),
			},
		}
		f.mgr.SetFederationDispatcher(fed)
		f.spawn("ver-a", RoleVerifier, "opus-high", func(r *SpawnMemberRequest) {
			r.Transport = TransportLocal
			r.StartParked = true
		})
		startedBefore := len(ls.started)

		f.mgr.autoScalePoolVerifierAsync(f.id, "anthropic")
		v := f.state().Members["ver-anthropic-auto-2"]
		wantTrue(t, v != nil && v.Transport == TransportComlink && v.ComlinkPeer == "peer-vf-1" && v.StartParked,
			"expected autoScale failover to Ranked[1] peer-vf-1, got %+v", v)
		wantEq(t, len(ls.started), startedBefore, "expected 0 local StartCascade calls when Ranked[1] succeeded")
		wantTrue(t, slices.Equal(fed.attempts(), []string{"peer-vf-0", "peer-vf-1"}),
			"expected attempt order [peer-vf-0 peer-vf-1], got %v", fed.attempts())

		// When all 3 ranked peers fail, autoScale falls back to TransportLocal after trying all 3.
		fed.mu.Lock()
		fed.attemptPeerHist = nil
		fed.failPeers["peer-vf-1"] = errors.New("vf-1 down")
		fed.failPeers["peer-vf-2"] = errors.New("vf-2 down")
		fed.mu.Unlock()
		f.mgr.autoScalePoolVerifierAsync(f.id, "google")
		vg := f.state().Members["ver-google-auto-1"]
		wantTrue(t, vg != nil && vg.Transport == TransportLocal && vg.StartParked,
			"expected local fallback after all 3 ranked peers failed, got %+v", vg)
		wantTrue(t, slices.Equal(fed.attempts(), []string{"peer-vf-0", "peer-vf-1", "peer-vf-2"}),
			"expected all 3 ranked peers attempted before local fallback, got %v", fed.attempts())
	})
}

func TestSpawnMember_VerifierPlaceMuReleasedBeforeHostSelection(t *testing.T) {
	t.Run("VerifierPlaceMuNotHeldDuringSelectSpawnHostForProfile", func(t *testing.T) {
		f := newTestHarness(t).initSwarm("conv-vpmu-unlock", "VerifierPlaceMu Unlock", "Ensure mutex is released across host selection")
		enteredSelect := make(chan struct{}, 1)
		releaseSelect := make(chan struct{})
		fed := &rankedRetryFaultFed{
			selectFn: func(RemoteHostProfileRequest) RemoteHostProfileSelection {
				select {
				case enteredSelect <- struct{}{}:
				default:
				}
				<-releaseSelect
				return RemoteHostProfileSelection{
					Local:       false,
					Peer:        "peer-vf-unlocked",
					RankedPeers: []string{"peer-vf-unlocked"},
					Reason:      "selected_remote_peer",
				}
			},
		}
		f.mgr.SetFederationDispatcher(fed)

		spawnDone := make(chan error, 1)
		go func() {
			_, err := f.mgr.SpawnMember(f.h.ctx, SpawnMemberRequest{
				SwarmID: f.id, CallerConvID: f.coordConv, Name: "ver-unlocked",
				Role: RoleVerifier, Model: "pro", Transport: TransportAuto, StartParked: true, Brief: "v",
			})
			spawnDone <- err
		}()

		select {
		case <-enteredSelect:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for SpawnMember to enter selectSpawnHostForProfile")
		}

		// Acquire ls.verifierPlaceMu concurrently while selectSpawnHostForProfile is blocked.
		// If verifierPlaceMu were held across selection, this goroutine would deadlock.
		ls0 := f.live()
		lockDone := make(chan struct{})
		go func() {
			_ = ls0.snapshotVerifierPeerCounts()
			close(lockDone)
		}()
		select {
		case <-lockDone:
		case <-time.After(2 * time.Second):
			close(releaseSelect)
			t.Fatal("ls.verifierPlaceMu was held during selectSpawnHostForProfile (deadlocked concurrent reader)")
		}

		close(releaseSelect)
		noErr(t, <-spawnDone, "SpawnMember(ver-unlocked)")

		ls0.verifierPlaceMu.Lock()
		inFlight := len(ls0.verifierPlaceInFlight)
		ls0.verifierPlaceMu.Unlock()
		wantEq(t, inFlight, 0, "verifierPlaceInFlight must be empty after SpawnMember completes")
	})

	t.Run("CancellationDuringSelectionAndPostSelectionErrorLeaveZeroInFlightLeaks", func(t *testing.T) {
		f := newTestHarness(t).initSwarm("conv-vpmu-cancel", "VerifierPlaceMu Interruption", "Verify clean rollback on cancel and register failure")
		enteredSelect := make(chan struct{}, 1)
		releaseSelect := make(chan struct{})
		fed := &rankedRetryFaultFed{
			selectFn: func(RemoteHostProfileRequest) RemoteHostProfileSelection {
				select {
				case enteredSelect <- struct{}{}:
				default:
				}
				<-releaseSelect
				return RemoteHostProfileSelection{
					Local:       false,
					Peer:        "peer-vf-dead",
					RankedPeers: []string{"peer-vf-dead"},
				}
			},
			failPeers: map[string]error{
				"peer-vf-dead": errors.New("register failed"),
			},
		}
		f.mgr.SetFederationDispatcher(fed)

		// 1. Interrupt BEFORE reservation becomes visible (context canceled while inside selectSpawnHostForProfile).
		cCtx, cCancel := context.WithCancel(f.h.ctx)
		errCh := make(chan error, 1)
		go func() {
			_, err := f.mgr.SpawnMember(cCtx, SpawnMemberRequest{
				SwarmID: f.id, CallerConvID: f.coordConv, Name: "ver-cancel-sel",
				Role: RoleVerifier, Model: "pro", Transport: TransportAuto, StartParked: true, Brief: "cancel",
			})
			errCh <- err
		}()
		<-enteredSelect
		cCancel()
		close(releaseSelect)
		wantTrue(t, errors.Is(<-errCh, context.Canceled), "expected context.Canceled on canceled selection")

		ls0 := f.live()
		ls0.verifierPlaceMu.Lock()
		wantEq(t, len(ls0.verifierPlaceInFlight), 0, "verifierPlaceInFlight leak after canceled selection")
		ls0.verifierPlaceMu.Unlock()

		// 2. Interrupt AFTER reservation becomes visible (mesh_only RegisterRemoteMember fails).
		_, regErr := f.mgr.SpawnMember(f.h.ctx, SpawnMemberRequest{
			SwarmID: f.id, CallerConvID: f.coordConv, Name: "ver-fail-reg",
			Role: RoleVerifier, Model: "pro", Transport: TransportComlink, ComlinkPeer: "auto",
			PlacementPolicy: PlacementPolicyMeshOnly, StartParked: true, Brief: "fail reg",
		})
		wantErr(t, regErr, "peer-vf-dead")
		ls0.verifierPlaceMu.Lock()
		wantEq(t, len(ls0.verifierPlaceInFlight), 0, "verifierPlaceInFlight leak after failed RegisterRemoteMember")
		ls0.verifierPlaceMu.Unlock()
	})
}
