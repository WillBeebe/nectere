package mcp_test

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type modeaPeerDirectoryStub struct {
	mu               sync.Mutex
	federationStatus swarm.FederationStatusSnapshot
	peers            []swarm.FederationPeerInfo
	lastQuery        swarm.FederationPeerQuery
	err              error
	profileReqs      []swarm.RemoteHostProfileRequest
	remotePeer       string
}

func (s *modeaPeerDirectoryStub) RegisterRemoteMember(context.Context, string, *swarm.MemberRecord) (string, error) {
	return "call-stub", nil
}

func (s *modeaPeerDirectoryStub) DispatchRemoteTask(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, []string) error {
	return nil
}

func (s *modeaPeerDirectoryStub) DispatchRemoteReview(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, string, []byte) error {
	return nil
}

func (s *modeaPeerDirectoryStub) CloseRemoteMember(context.Context, string, *swarm.MemberRecord) error {
	return nil
}

func (s *modeaPeerDirectoryStub) FederationStatus() swarm.FederationStatusSnapshot {
	return s.federationStatus
}

func (s *modeaPeerDirectoryStub) ListFederationPeersForSwarm(_ context.Context, req swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	s.mu.Lock()
	s.lastQuery = req
	s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	return s.peers, nil
}

func (s *modeaPeerDirectoryStub) SelectHostForTaskProfile(req swarm.RemoteHostProfileRequest) swarm.RemoteHostProfileSelection {
	s.mu.Lock()
	s.profileReqs = append(s.profileReqs, req)
	remotePeer := s.remotePeer
	s.mu.Unlock()

	policy := swarm.NormalizePlacementPolicy(req.PlacementPolicy)
	if policy == swarm.PlacementPolicyLocalOnly || remotePeer == "" {
		if policy == swarm.PlacementPolicyMeshOnly {
			return swarm.RemoteHostProfileSelection{
				Local:           true,
				Reason:          "no_eligible_remote_peers",
				FailClosedError: "no eligible remote peers",
			}
		}
		return swarm.RemoteHostProfileSelection{
			Local:  true,
			Score:  1000,
			Reason: "local_idle",
		}
	}
	if policy == swarm.PlacementPolicyAutoResource && !req.HeavyCompute && !req.LocalUnderPressure {
		return swarm.RemoteHostProfileSelection{
			Local:         true,
			Score:         1000,
			EligibleCount: 1,
			Reason:        "local_idle_light",
		}
	}
	return swarm.RemoteHostProfileSelection{
		Local:         false,
		Peer:          remotePeer,
		Score:         1400,
		EligibleCount: 1,
		Reason:        "remote_selected",
	}
}

func (s *modeaPeerDirectoryStub) takeProfileReqs() []swarm.RemoteHostProfileRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := slices.Clone(s.profileReqs)
	s.profileReqs = nil
	return out
}

func assertEnumProp(t *testing.T, props map[string]any, field string, wantEnum []string) {
	t.Helper()
	raw, ok := props[field].(map[string]any)
	if !ok {
		t.Fatalf("schema property %q missing or not an object: %#v", field, props[field])
	}
	if typ, _ := raw["type"].(string); typ != "string" {
		t.Fatalf("property %q type = %q, want string", field, typ)
	}
	var got []string
	switch vv := raw["enum"].(type) {
	case []string:
		got = vv
	case []any:
		for _, item := range vv {
			if s, ok := item.(string); ok {
				got = append(got, s)
			}
		}
	default:
		t.Fatalf("property %q enum missing or unexpected type %T", field, raw["enum"])
	}
	if !slices.Equal(got, wantEnum) {
		t.Fatalf("property %q enum = %v, want %v", field, got, wantEnum)
	}
}

func TestMCPToolsModeASchemas_PlacementPolicyAndHeavyCompute(t *testing.T) {
	defs := mcp.ToolDefinitions()
	if len(defs) != 38 {
		t.Fatalf("ToolDefinitions count = %d, want 38", len(defs))
	}
	wantPolicies := []string{"auto_resource", "prefer_mesh", "local_only", "mesh_only"}

	initDef := assertExtToolProps(t, "nex_swarm_init", "title", "goal_purpose", "placement_policy")
	assertEnumProp(t, initDef.InputSchema["properties"].(map[string]any), "placement_policy", wantPolicies)

	spawnDef := assertExtToolProps(t, "nex_worker_spawn", "swarm_id", "members", "pools", "placement_policy")
	spawnProps := spawnDef.InputSchema["properties"].(map[string]any)
	assertEnumProp(t, spawnProps, "placement_policy", wantPolicies)

	membersSchema, ok := spawnProps["members"].(map[string]any)
	if !ok {
		t.Fatalf("nex_worker_spawn.members schema missing: %#v", spawnProps["members"])
	}
	memberItems, ok := membersSchema["items"].(map[string]any)
	if !ok {
		t.Fatalf("nex_worker_spawn.members.items missing: %#v", membersSchema["items"])
	}
	memberItems = mcp.ResolveSchemaNode(spawnDef.InputSchema, memberItems)
	memberProps, ok := memberItems["properties"].(map[string]any)
	if !ok {
		t.Fatalf("nex_worker_spawn.members.items.properties missing: %#v", memberItems["properties"])
	}
	assertEnumProp(t, memberProps, "placement_policy", wantPolicies)

	taskDef := assertExtToolProps(t, "nex_task_create", "swarm_id", "name", "purpose", "heavy_compute", "tasks")
	taskProps := taskDef.InputSchema["properties"].(map[string]any)
	hcProp, ok := taskProps["heavy_compute"].(map[string]any)
	if !ok || hcProp["type"] != "boolean" {
		t.Fatalf("nex_task_create.heavy_compute schema = %#v, want boolean", taskProps["heavy_compute"])
	}

	tasksSchema, ok := taskProps["tasks"].(map[string]any)
	if !ok {
		t.Fatalf("nex_task_create.tasks schema missing: %#v", taskProps["tasks"])
	}
	taskItems, ok := tasksSchema["items"].(map[string]any)
	if !ok {
		t.Fatalf("nex_task_create.tasks.items missing: %#v", tasksSchema["items"])
	}
	taskItems = mcp.ResolveSchemaNode(taskDef.InputSchema, taskItems)
	batchProps, ok := taskItems["properties"].(map[string]any)
	if !ok {
		t.Fatalf("nex_task_create.tasks.items.properties missing: %#v", taskItems["properties"])
	}
	batchHC, ok := batchProps["heavy_compute"].(map[string]any)
	if !ok || batchHC["type"] != "boolean" {
		t.Fatalf("nex_task_create.tasks[].heavy_compute schema = %#v, want boolean", batchProps["heavy_compute"])
	}
}

func TestMCPToolsModeASchemas_ValidationAndNormalization(t *testing.T) {
	t.Setenv(mcp.EnvMeshPlacementPolicy, "")
	t.Setenv(swarm.EnvMeshPlacementPolicy, "")
	h := newMCPExtHarness(t, true, nil)
	coord := "conv-coord-modea-val"

	for _, bad := range []string{"bogus", "auto", "123"} {
		h.assertErr(t, coord, "nex_swarm_init", map[string]any{
			"title":            "Bad Policy Swarm",
			"goal_purpose":     "Ensure strict enum validation",
			"placement_policy": bad,
		}, "invalid placement_policy")
	}

	res := h.mustText(t, coord, "nex_swarm_init", map[string]any{
		"title":            "Normalized Policy Swarm",
		"goal_purpose":     "Test case-insensitive placement policy normalization",
		"placement_policy": "PREFER_MESH",
	}, "**Placement Policy:** `prefer_mesh`")
	initSnap := res.StructuredContent.(*swarm.SwarmSnapshot)
	if initSnap.PlacementPolicy != swarm.PlacementPolicyPreferMesh {
		t.Fatalf("SwarmSnapshot.PlacementPolicy = %q, want %q", initSnap.PlacementPolicy, swarm.PlacementPolicyPreferMesh)
	}
	sid := initSnap.SwarmID

	// Omitted placement_policy leaves SwarmSnapshot.PlacementPolicy empty so dynamic SetPlacementPolicyProvider applies.
	dynRes := h.mustCall(t, coord+"-dyn", "nex_swarm_init", map[string]any{
		"title":        "Dynamic Policy Swarm",
		"goal_purpose": "Verify omitted placement_policy stays empty on snapshot",
	})
	if dynSnap := dynRes.StructuredContent.(*swarm.SwarmSnapshot); dynSnap.PlacementPolicy != "" {
		t.Fatalf("omitted placement_policy persisted %q, want empty", dynSnap.PlacementPolicy)
	}

	for _, policy := range []string{"auto_resource", "local_only", "mesh_only"} {
		pRes := h.mustText(t, coord+"-"+policy, "nex_swarm_init", map[string]any{
			"title":            "Policy " + policy,
			"goal_purpose":     "Validate " + policy,
			"placement_policy": policy,
		}, "**Placement Policy:** `"+policy+"`")
		if pSnap := pRes.StructuredContent.(*swarm.SwarmSnapshot); pSnap.PlacementPolicy != policy {
			t.Fatalf("SwarmSnapshot.PlacementPolicy = %q, want %q", pSnap.PlacementPolicy, policy)
		}
	}

	// Verify nex_worker_spawn rejects invalid placement_policy at top-level, in members[], and in pools[].
	h.assertErr(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":         sid,
		"name":             "w-bad-top",
		"brief":            "Test Mode A worker",
		"start_parked":     true,
		"placement_policy": "bad_policy",
	}, "invalid placement_policy")

	h.assertErr(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id": sid,
		"members": []map[string]any{
			{"name": "w-bad-member", "brief": "Test Mode A worker", "start_parked": true, "placement_policy": "bad_member"},
		},
	}, "members[0]: invalid placement_policy")

	h.assertErr(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id": sid,
		"pools": []map[string]any{
			{"role": "worker", "count": 1, "brief": "Test Mode A pool", "start_parked": true, "placement_policy": "bad_pool"},
		},
	}, "pools[0]: invalid placement_policy")

	// Valid nex_worker_spawn with placement_policy succeeds for local/auto/prefer_mesh and fails closed for mesh_only when no dispatcher is attached.
	h.mustText(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":         sid,
		"name":             "w-modea-1",
		"brief":            "Test Mode A worker",
		"start_parked":     true,
		"placement_policy": "LOCAL_ONLY",
	}, "Placement policy: `local_only`")

	h.assertErr(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":         sid,
		"name":             "w-modea-mesh-fail",
		"brief":            "Fail closed on mesh_only without dispatcher",
		"start_parked":     true,
		"placement_policy": "mesh_only",
	}, "placement_policy=mesh_only failed closed")

	h.assertErr(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id": sid,
		"members": []map[string]any{
			{"name": "w-modea-2", "brief": "Test Mode A worker", "start_parked": true, "placement_policy": "mesh_only"},
		},
	}, "placement_policy=mesh_only failed closed")

	h.assertErr(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id": sid,
		"pools": []map[string]any{
			{"name": "p-mesh-fail", "role": "worker", "count": 1, "brief": "Test Mode A pool", "start_parked": true, "placement_policy": "mesh_only"},
		},
	}, "placement_policy=mesh_only failed closed")

	h.mustText(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id": sid,
		"members": []map[string]any{
			{"name": "w-modea-2", "brief": "Test Mode A worker", "start_parked": true, "placement_policy": "prefer_mesh"},
		},
	}, "Mixed-spawned", "@w-modea-2")

	h.mustText(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id": sid,
		"pools": []map[string]any{
			{"name": "p-modea", "role": "worker", "count": 1, "brief": "Test Mode A pool", "start_parked": true, "placement_policy": "auto_resource"},
		},
	}, "Pool-spawned", "@p-modea")

	// Verify nex_task_create validates heavy_compute boolean, surfaces flags, and honors explicit heavy_compute=false overrides.
	h.assertErr(t, coord, "nex_task_create", map[string]any{
		"swarm_id":      sid,
		"name":          "t-bad-hc",
		"purpose":       "Should reject invalid boolean",
		"heavy_compute": "maybe",
	}, "heavy_compute")

	heavySingle := h.mustText(t, coord, "nex_task_create", map[string]any{
		"swarm_id":      sid,
		"name":          "t-explicit-heavy",
		"purpose":       "Small label but heavy compute requested",
		"heavy_compute": true,
	}, "[heavy_compute=true]")
	if rec := heavySingle.StructuredContent.(*swarm.TaskRecord); !rec.HeavyCompute {
		t.Fatalf("t-explicit-heavy TaskRecord.HeavyCompute = false, want true")
	}

	overrideSingle := h.mustText(t, coord, "nex_task_create", map[string]any{
		"swarm_id":      sid,
		"name":          "t-single-override-false",
		"purpose":       "run go test",
		"heavy_compute": false,
	}, "[heavy_compute=false]")
	if strings.Contains(firstText(overrideSingle), "[heavy_compute=true]") {
		t.Fatalf("explicit heavy_compute=false emitted [heavy_compute=true]:\n%s", firstText(overrideSingle))
	}
	if rec := overrideSingle.StructuredContent.(*swarm.TaskRecord); rec.HeavyCompute {
		t.Fatalf("t-single-override-false TaskRecord.HeavyCompute = true, want false")
	}

	batchRes := h.mustText(t, coord, "nex_task_create", map[string]any{
		"swarm_id": sid,
		"tasks": []map[string]any{
			{
				"name":          "t-batch-explicit",
				"purpose":       "Compile release binary",
				"heavy_compute": true,
			},
			{
				"name":          "t-batch-light",
				"purpose":       "Update docs typo",
				"heavy_compute": false,
			},
			{
				"name":          "t-batch-override-false",
				"purpose":       "run go test",
				"heavy_compute": false,
			},
			{
				"name":    "t-batch-inferred",
				"purpose": "Run go test -race ./internal/comlinkbridge",
			},
		},
	}, "heavy_compute=true", "t-batch-explicit", "t-batch-inferred")

	outMap, ok := batchRes.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("batch StructuredContent = %T, want map[string]any", batchRes.StructuredContent)
	}
	hcList, ok := outMap["heavy_compute_tasks"].([]string)
	if !ok {
		t.Fatalf("heavy_compute_tasks = %#v (%T), want []string", outMap["heavy_compute_tasks"], outMap["heavy_compute_tasks"])
	}
	if !slices.Contains(hcList, "t-batch-explicit") || !slices.Contains(hcList, "t-batch-inferred") ||
		slices.Contains(hcList, "t-batch-light") || slices.Contains(hcList, "t-batch-override-false") {
		t.Fatalf("unexpected heavy_compute_tasks = %v", hcList)
	}
	snapCheck, ok := h.Mgr.GetSwarm(sid)
	if !ok {
		t.Fatalf("GetSwarm(%q) failed", sid)
	}
	if snapCheck.Tasks["t-single-override-false"].HeavyCompute || snapCheck.Tasks["t-batch-override-false"].HeavyCompute {
		t.Fatalf("explicit heavy_compute=false override was not persisted on TaskRecord: single=%v batch=%v",
			snapCheck.Tasks["t-single-override-false"].HeavyCompute, snapCheck.Tasks["t-batch-override-false"].HeavyCompute)
	}
	if !snapCheck.Tasks["t-batch-explicit"].HeavyCompute || !snapCheck.Tasks["t-batch-inferred"].HeavyCompute {
		t.Fatalf("expected heavy tasks true on TaskRecord: explicit=%v inferred=%v",
			snapCheck.Tasks["t-batch-explicit"].HeavyCompute, snapCheck.Tasks["t-batch-inferred"].HeavyCompute)
	}
}

func TestFederationPeersModeA_RichTelemetryDisplayAndIneligibleReasons(t *testing.T) {
	t.Setenv(mcp.EnvMeshPlacementPolicy, "")
	t.Setenv(swarm.EnvMeshPlacementPolicy, "")
	h := newMCPExtHarness(t, true, nil)
	coord := "conv-coord-peers-modea"
	sid := h.initSwarm(t, coord, "Mode A Peers Swarm", "Inspect rich Mode A peer telemetry", nil)

	stub := &modeaPeerDirectoryStub{
		federationStatus: swarm.FederationStatusSnapshot{
			Configured:         true,
			SelfNumber:         "+15550000001",
			HostLabel:          "local-devbox",
			DualLaneEnabled:    true,
			OutcomesNegotiated: true,
			MaxCalls:           8,
		},
		peers: []swarm.FederationPeerInfo{
			{
				PeerNumber:                "+15550000002",
				PeerShortID:               "peer2",
				HostLabel:                 "worker-64c",
				State:                     "READY",
				Online:                    true,
				Eligible:                  true,
				Score:                     1324,
				FreeSlots:                 6,
				MaxLocalWorkers:           8,
				ActiveWorkers:             2,
				RoleHint:                  "worker",
				CPUCores:                  64,
				CPUIdlePct:                94,
				Load1mMilli:               1250,
				CPUPressureSomeAvg10Milli: 420,
				MemAvailBytes:             96 << 30,
				MemTotalBytes:             128 << 30,
				SwapUsedBytes:             0,
				DiskFreeBytes:             512 << 30,
				InboundActive:             2,
				InboundMax:                8,
				DualLaneReady:             true,
				DualLaneActive:            false,
				AcceptsSelf:               true,
				AllowedParent:             true,
				GoCacheWarm:               true,
				WarmRepoFingerprints:      []string{"fp-1", "fp-2"},
				AvailableTools:            []string{"go1.26", "cmd_exec"},
				ProfileName:               "Build-Farm",
				SupportsGitRefRemote:      true,
				RTTMs:                     12,
			},
			{
				PeerNumber:       "+15550000003",
				PeerShortID:      "peer3",
				State:            "READY",
				Online:           true,
				Eligible:         false,
				IneligibleReason: "peer_rejects_self",
				Score:            0,
				FreeSlots:        4,
				MaxLocalWorkers:  4,
				AcceptsSelf:      false,
				DualLaneReady:    false,
				DualLaneActive:   true,
				CPUCores:         16,
				CPUIdlePct:       50,
				MemAvailBytes:    3*1024*1024*1024 + 512*1024*1024, // 3.5G
				SwapUsedBytes:    2 << 30,
				InboundActive:    1,
				InboundMax:       2,
			},
			{
				PeerNumber:       "+15550000004",
				PeerShortID:      "peer4",
				HostLabel:        "inbound-node",
				State:            "ONLINE",
				Online:           true,
				Eligible:         false,
				IneligibleReason: "inbound_unallowlisted",
				AcceptsSelf:      true,
				DualLaneReady:    true,
				DualLaneActive:   false,
			},
		},
	}
	h.Mgr.SetFederationDispatcher(stub)

	res := h.mustText(t, coord, "nex_federation_peers", map[string]any{
		"swarm_id": sid,
	},
		"1/3 eligible (3 total)",
		`host_label="local-devbox"`,
		"self=+15550000001",
		"- worker-64c (`peer2`)",
		"state=READY (eligible)",
		"score=1324 free_slots=6/8 role=worker",
		"cpu=64c idle=94% load=1.25 psi=0.4%",
		"ram=96G/128G",
		"swap=0B",
		"disk=512G",
		"exec=2/8",
		"dual_lane_ready=true dual_lane_active=false accepts_self=true",
		"allowed_parent=true",
		"gocache=warm",
		"warm_repos=2",
		"tools=[go1.26,cmd_exec]",
		`profile="Build-Farm"(verified=false)`,
		"git_ref=true",
		"rtt=12ms",
		"- `peer3`",
		"state=READY (ineligible:peer_rejects_self) ineligible_reason=peer_rejects_self",
		"ram=3.5G",
		"swap=2.0G",
		"exec=1/2",
		"dual_lane_ready=false dual_lane_active=true accepts_self=false",
		"- inbound-node (`peer4`)",
		"state=ONLINE (ineligible:inbound_unallowlisted) ineligible_reason=inbound_unallowlisted",
	)

	snap, ok := res.StructuredContent.(swarm.FederationPeersSnapshot)
	if !ok {
		t.Fatalf("StructuredContent = %T, want swarm.FederationPeersSnapshot", res.StructuredContent)
	}
	if snap.Count != 3 || snap.EligibleCount != 1 || snap.HostLabel != "local-devbox" {
		t.Fatalf("unexpected header counts/label: %+v", snap)
	}
	if len(snap.Peers) != 3 || snap.Peers[0].HostLabel != "worker-64c" || snap.Peers[0].CPUCores != 64 || !snap.Peers[0].DualLaneReady {
		t.Fatalf("unexpected peer[0] snapshot: %+v", snap.Peers)
	}
	if txt := firstText(res); !strings.Contains(txt, "Comlink Federation Peers: 1/3 eligible (3 total)") {
		t.Fatalf("header format mismatch:\n%s", txt)
	}

	// Empty peers list should format cleanly without panicking.
	stub.peers = nil
	stub.federationStatus.HostLabel = ""
	h.mustText(t, coord, "nex_federation_peers", map[string]any{
		"swarm_id": sid,
	}, "0/0 eligible (0 total)", "mesh_placement_policy=auto_resource")
}

func TestModeAEndToEnd_PlacementPolicyHeavyComputeAndFederationPeers(t *testing.T) {
	t.Setenv(mcp.EnvMeshPlacementPolicy, "")
	t.Setenv(swarm.EnvMeshPlacementPolicy, "")

	h := newMCPExtHarness(t, true, nil)
	h.Exec.DataDir = h.Dir
	h.Mgr.SetPlacementPolicyProvider(func() string {
		return mcp.LoadUIPrefs(h.Dir).EffectiveMeshPlacementPolicy()
	})

	remotePeerID := "mother00" + strings.Repeat("9", 120)
	stub := &modeaPeerDirectoryStub{
		remotePeer: remotePeerID,
		federationStatus: swarm.FederationStatusSnapshot{
			Configured:         true,
			SelfNumber:         "mother00" + strings.Repeat("1", 120),
			HostLabel:          "local-devbox",
			DualLaneEnabled:    true,
			OutcomesNegotiated: true,
			MaxCalls:           8,
		},
		peers: []swarm.FederationPeerInfo{
			{
				PeerNumber:  remotePeerID,
				PeerShortID: "mother009999",
				HostLabel:   "worker-remote",
				State:       "online",
				Online:      true,
				Eligible:    true,
				Score:       1400,
				FreeSlots:   6,
			},
		},
	}

	coord := "conv-coord-modea-e2e"
	assertWireMeshPolicy := func(res mcp.CallResult, want string) {
		t.Helper()
		if _, ok := res.StructuredContent.(swarm.FederationPeersSnapshot); !ok {
			t.Fatalf("StructuredContent = %T, want swarm.FederationPeersSnapshot", res.StructuredContent)
		}
		if !strings.Contains(firstText(res), "mesh_placement_policy="+want) {
			t.Fatalf("text missing mesh_placement_policy=%s:\n%s", want, firstText(res))
		}
		raw, err := json.Marshal(res)
		if err != nil {
			t.Fatalf("json.Marshal(CallResult): %v", err)
		}
		var wire map[string]any
		if err := json.Unmarshal(raw, &wire); err != nil {
			t.Fatalf("json.Unmarshal(CallResult): %v", err)
		}
		sc, ok := wire["structuredContent"].(map[string]any)
		if !ok {
			t.Fatalf("wire structuredContent = %T, want map[string]any", wire["structuredContent"])
		}
		if got, _ := sc["mesh_placement_policy"].(string); got != want {
			t.Fatalf("wire structuredContent.mesh_placement_policy = %q, want %q", got, want)
		}
	}

	// Unconfigured daemon still emits effective mesh_placement_policy in text + JSON structuredContent.
	assertWireMeshPolicy(h.mustCall(t, coord, "nex_federation_peers", map[string]any{}), swarm.PlacementPolicyAutoResource)

	// Attach live federation dispatcher & verify ui_prefs.json -> DefaultPlacementPolicy -> nex_federation_peers sync.
	h.Mgr.SetFederationDispatcher(stub)
	if err := mcp.SaveUIPrefs(h.Dir, mcp.UIPrefs{ModelIconPack: mcp.ModelIconPackElements, MeshPlacementPolicy: mcp.MeshPlacementPreferMesh}); err != nil {
		t.Fatal(err)
	}
	assertWireMeshPolicy(h.mustCall(t, coord, "nex_federation_peers", map[string]any{}), swarm.PlacementPolicyPreferMesh)

	// Inline set_ui_prefs persists immediately and reflects in the same nex_federation_peers response.
	resPatch := h.mustCall(t, coord, "nex_federation_peers", map[string]any{
		"set_ui_prefs": map[string]any{"mesh_placement_policy": "local_only"},
	})
	assertWireMeshPolicy(resPatch, swarm.PlacementPolicyLocalOnly)
	if metaPrefs, ok := resPatch.Meta["ui_prefs"].(mcp.UIPrefs); !ok || metaPrefs.MeshPlacementPolicy != mcp.MeshPlacementLocalOnly {
		t.Fatalf("_meta.ui_prefs = %#v, want MeshPlacementLocalOnly", resPatch.Meta["ui_prefs"])
	}

	// Reset ui_prefs.json back to auto_resource so dynamic swarm inherits live provider cleanly.
	assertWireMeshPolicy(h.mustCall(t, coord, "nex_federation_peers", map[string]any{
		"set_ui_prefs": map[string]any{"mesh_placement_policy": "auto_resource"},
	}), swarm.PlacementPolicyAutoResource)

	// 1. Explicit SwarmSnapshot.PlacementPolicy vs omitted inheritance.
	pinnedRes := h.mustCall(t, coord+"-pinned", "nex_swarm_init", map[string]any{
		"title":            "Pinned Mesh Swarm",
		"goal_purpose":     "Verify SwarmSnapshot.PlacementPolicy persistence",
		"placement_policy": "PREFER_MESH",
	})
	if snap := pinnedRes.StructuredContent.(*swarm.SwarmSnapshot); snap.PlacementPolicy != swarm.PlacementPolicyPreferMesh {
		t.Fatalf("pinned SwarmSnapshot.PlacementPolicy = %q, want prefer_mesh", snap.PlacementPolicy)
	}

	dynRes := h.mustCall(t, coord, "nex_swarm_init", map[string]any{
		"title":        "Dynamic Mode A Swarm",
		"goal_purpose": "Verify PlacementPolicy forwarding & HeavyCompute=false override end-to-end",
	})
	dynSnap := dynRes.StructuredContent.(*swarm.SwarmSnapshot)
	if dynSnap.PlacementPolicy != "" {
		t.Fatalf("dynamic SwarmSnapshot.PlacementPolicy = %q, want empty", dynSnap.PlacementPolicy)
	}
	sid := dynSnap.SwarmID

	// 2. Create explicit heavy_compute=false override on "run go test" vs omitted heavy task.
	lightRes := h.mustCall(t, coord, "nex_task_create", map[string]any{
		"swarm_id":      sid,
		"name":          "t-light-override",
		"purpose":       "run go test",
		"heavy_compute": false,
	})
	if rec := lightRes.StructuredContent.(*swarm.TaskRecord); rec.HeavyCompute {
		t.Fatalf("t-light-override TaskRecord.HeavyCompute = true, want false")
	}
	heavyRes := h.mustCall(t, coord, "nex_task_create", map[string]any{
		"swarm_id": sid,
		"name":     "t-heavy-inferred",
		"purpose":  "run go test",
	})
	if rec := heavyRes.StructuredContent.(*swarm.TaskRecord); !rec.HeavyCompute {
		t.Fatalf("t-heavy-inferred TaskRecord.HeavyCompute = false, want true")
	}

	// Verify explicit heavy_compute=false stays local under auto_resource while inferred heavy task offloads to remotePeerID.
	stub.takeProfileReqs()
	wLight := h.mustCall(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":     sid,
		"name":         "w-light-override",
		"brief":        "Handle light override task",
		"task_name":    "t-light-override",
		"start_parked": true,
	}).StructuredContent.(*swarm.MemberRecord)
	if wLight.Transport != swarm.TransportLocal || wLight.ComlinkPeer != "" {
		t.Fatalf("w-light-override transport=%q peer=%q, want local", wLight.Transport, wLight.ComlinkPeer)
	}
	lightReqs := stub.takeProfileReqs()
	if len(lightReqs) != 1 || lightReqs[0].HeavyCompute || lightReqs[0].TaskKind != "llm_worker" || lightReqs[0].PlacementPolicy != swarm.PlacementPolicyAutoResource {
		t.Fatalf("unexpected SelectHostForTaskProfile args for light override: %+v", lightReqs)
	}

	wHeavy := h.mustCall(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":     sid,
		"name":         "w-heavy-inferred",
		"brief":        "Handle heavy inferred task",
		"task_name":    "t-heavy-inferred",
		"start_parked": true,
	}).StructuredContent.(*swarm.MemberRecord)
	if wHeavy.Transport != swarm.TransportComlink || wHeavy.ComlinkPeer != remotePeerID {
		t.Fatalf("w-heavy-inferred transport=%q peer=%q, want comlink on %q", wHeavy.Transport, wHeavy.ComlinkPeer, remotePeerID)
	}
	heavyReqs := stub.takeProfileReqs()
	if len(heavyReqs) != 1 || !heavyReqs[0].HeavyCompute || heavyReqs[0].TaskKind != "build_test" {
		t.Fatalf("unexpected SelectHostForTaskProfile args for heavy task: %+v", heavyReqs)
	}

	// 3. Verify PlacementPolicy forwarding across single, members[] (with top-level fallback + item override), pools[], and scoped batch.
	stub.takeProfileReqs()
	wSingle := h.mustCall(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":         sid,
		"name":             "w-single-local",
		"brief":            "Explicit local_only single spawn",
		"start_parked":     true,
		"placement_policy": "local_only",
	}).StructuredContent.(*swarm.MemberRecord)
	if wSingle.Transport != swarm.TransportLocal {
		t.Fatalf("w-single-local transport=%q, want local", wSingle.Transport)
	}
	if reqs := stub.takeProfileReqs(); len(reqs) != 1 || reqs[0].PlacementPolicy != swarm.PlacementPolicyLocalOnly {
		t.Fatalf("single spawn PlacementPolicy forwarding mismatch: %+v", reqs)
	}

	h.mustCall(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":         sid,
		"placement_policy": "prefer_mesh",
		"members": []map[string]any{
			{"name": "w-mix-inherit", "brief": "Inherits top-level prefer_mesh", "start_parked": true},
			{"name": "w-mix-override", "brief": "Overrides to mesh_only", "start_parked": true, "placement_policy": "mesh_only"},
		},
	})
	mixReqs := stub.takeProfileReqs()
	if len(mixReqs) != 2 {
		t.Fatalf("members[] SelectHostForTaskProfile calls = %d, want 2: %+v", len(mixReqs), mixReqs)
	}
	mixPolicies := []string{mixReqs[0].PlacementPolicy, mixReqs[1].PlacementPolicy}
	slices.Sort(mixPolicies)
	if !slices.Equal(mixPolicies, []string{swarm.PlacementPolicyMeshOnly, swarm.PlacementPolicyPreferMesh}) {
		t.Fatalf("members[] PlacementPolicy forwarding = %v, want [mesh_only prefer_mesh]", mixPolicies)
	}

	h.mustCall(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":         sid,
		"placement_policy": "local_only",
		"pools": []map[string]any{
			{"name": "p-inherit", "role": "worker", "count": 1, "brief": "Inherits top-level local_only", "start_parked": true},
			{"name": "p-override", "role": "worker", "count": 1, "brief": "Overrides to prefer_mesh", "start_parked": true, "placement_policy": "prefer_mesh"},
		},
	})
	poolReqs := stub.takeProfileReqs()
	if len(poolReqs) != 2 {
		t.Fatalf("pools[] SelectHostForTaskProfile calls = %d, want 2: %+v", len(poolReqs), poolReqs)
	}
	poolPolicies := []string{poolReqs[0].PlacementPolicy, poolReqs[1].PlacementPolicy}
	slices.Sort(poolPolicies)
	if !slices.Equal(poolPolicies, []string{swarm.PlacementPolicyLocalOnly, swarm.PlacementPolicyPreferMesh}) {
		t.Fatalf("pools[] PlacementPolicy forwarding = %v, want [local_only prefer_mesh]", poolPolicies)
	}

	h.mustCall(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id":         sid,
		"name":             "w-scoped",
		"n":                2,
		"brief":            "Scoped batch inherits prefer_mesh",
		"start_parked":     true,
		"scoped_paths":     []string{"internal/mcp/"},
		"placement_policy": "prefer_mesh",
	})
	scopedReqs := stub.takeProfileReqs()
	if len(scopedReqs) != 2 || scopedReqs[0].PlacementPolicy != swarm.PlacementPolicyPreferMesh || scopedReqs[1].PlacementPolicy != swarm.PlacementPolicyPreferMesh {
		t.Fatalf("scoped batch PlacementPolicy forwarding mismatch: %+v", scopedReqs)
	}
}
