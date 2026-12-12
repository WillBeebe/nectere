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

	"github.com/WillBeebe/nectere/internal/lsclient"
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

		w1 := f.spawn("w-auto-1", RoleWorker, "hydrogen-high", func(r *SpawnMemberRequest) {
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
			{"w-auto-2", RoleWorker, "hydrogen-high", TransportAuto, "", "peer-v2-ver-farm"},
			{"w-auto-3", RoleWorker, "hydrogen-high", "", "auto", "peer-v2-ver-farm"},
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
		lf1 := f.spawn("w-auto-nil-fed", RoleWorker, "hydrogen-high", func(r *SpawnMemberRequest) { r.Transport = TransportAuto })
		_, startedOK := f.ls.started[lf1.ConversationID]
		wantTrue(t, startedOK && lf1.Transport == TransportLocal && lf1.ComlinkPeer == "", "unexpected local fallback 1: %+v", lf1)

		fed := &cl1AutoSelectFed{cl1BaseFed: cl1BaseFed{pickerPeer: "stale-or-v1-peer", pickerSlots: 10, pickerOK: true}}
		f.mgr.SetFederationDispatcher(fed)
		wantErr(t, drop(f.mgr.SpawnMember(f.h.ctx, SpawnMemberRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "w-forced-0peers", Role: RoleWorker, Transport: TransportComlink, ComlinkPeer: "auto", Brief: "fail"})), "verified v2 comlink peer")
		lf2 := f.spawn("w-auto-0peers", RoleWorker, "hydrogen-high", func(r *SpawnMemberRequest) { r.Transport, r.ComlinkPeer = TransportAuto, "auto" })
		wantTrue(t, lf2.Transport == TransportLocal && lf2.ComlinkPeer == "", "unexpected local fallback 2: %+v", lf2)

		fed.mu.Lock()
		fed.selectedPeer, fed.selectedOK, fed.registerErr = "peer-flaky", true, errors.New("dial timeout")
		fed.mu.Unlock()
		lf3 := f.spawn("w-auto-dial-err", RoleWorker, "hydrogen-high", func(r *SpawnMemberRequest) { r.Transport = TransportAuto })
		wantTrue(t, lf3.Transport == TransportLocal && lf3.ComlinkPeer == "", "unexpected local fallback 3: %+v", lf3)
	})

	t.Run("PickerOnlyDispatcherAndBatchMixedPropagation", func(t *testing.T) {
		f := newTestHarness(t).initSwarm("conv-cl1-batch", "CL1 Batch", "Picker fallback")
		f.mgr.SetFederationDispatcher(&cl1PickerOnlyFed{cl1BaseFed{pickerPeer: "peer-picked-1", pickerSlots: 16, pickerOK: true}})

		batchMems, err := f.mgr.SpawnMemberBatch(f.h.ctx, SpawnMemberBatchRequest{
			SwarmID: f.id, CallerConvID: f.coordConv, Name: "bw", N: 2, Role: RoleWorker, Model: "hydrogen-high", Transport: TransportAuto, ComlinkPeer: "auto", Brief: "batch",
		})
		noErr(t, err, "SpawnMemberBatch")
		wantEq(t, len(batchMems), 2, "batch len")
		mixedMems := f.spawnMixed(nil,
			SpawnMemberRequest{Name: "mix-ver", Role: RoleVerifier, Model: "opus-high", Transport: TransportAuto, Brief: "ver"},
			SpawnMemberRequest{Name: "mix-wrk", Role: RoleWorker, Model: "hydrogen-high", Transport: TransportComlink, ComlinkPeer: "auto", Brief: "wrk"},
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
			{Label: "Claude Opus 5.5 (High)", ModelEnum: "MODEL_CLAUDE_OPUS_5_5_HIGH", QuotaKnown: true, QuotaPct: 90},
			{Label: "Gemini 4 Hydrogen (High)", ModelEnum: "MODEL_GEMINI_4_HYDROGEN_HIGH", QuotaKnown: true, QuotaPct: 90},
		})
		f := newTestHarness(t, withLS(ls)).initSwarm("conv-cl1-vf-root", "Verifier Farm Root", "AutoScale to verifier_farm", func(r *InitSwarmRequest) {
			r.DefaultWitnessStrategy, r.DefaultWitnessCount = "cross_family", 2
		})
		fed := &cl1AutoSelectFed{selectedPeer: "peer-verifier-farm-1", selectedOK: true}
		f.mgr.SetFederationDispatcher(fed)

		f.spawn("ver-a", RoleVerifier, "opus-high", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.spawn("ver-g", RoleVerifier, "hydrogen-high", func(r *SpawnMemberRequest) { r.StartParked = true })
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
		HostLabel:                 "cloudtop-64c",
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
		mutateMetadataForTest(ls0, func(st *SwarmSnapshot){ st.PlacementPolicy = PlacementPolicyPreferMesh })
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
