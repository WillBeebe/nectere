package execagents

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func boolPtr(v bool) *bool { return &v }

func makeModeALocalIdle(now time.Time) MeshPeerSnapshot {
	return MeshPeerSnapshot{
		PeerNum: "local", HostLabel: "workstation-local", State: "online", ProtoVersion: 2, HelloVerified: true,
		MaxLocalWorkers: 16, FreeSlots: 16, CPUCores: 8, Load1mMilli: 400, CPUIdlePct: 95,
		MemTotalBytes: 64 << 30, MemAvailBytes: 25 << 30, DiskFreeBytes: 100 << 30,
		SupportsGitRefRemote: true, WarmRepoFingerprints: []string{"fp-main"}, GoCacheWarm: true, DualLaneReady: true,
		AvailableTools: []string{"go1.26", "gate_witness", "cmd_exec"}, UpdatedAtUTC: now.Add(-5 * time.Second).Format(time.RFC3339),
	}
}

func mkRemotePeer(now time.Time, peerNum string, mut func(*MeshPeerSnapshot)) MeshPeerSnapshot {
	p := MeshPeerSnapshot{
		PeerNum: peerNum, HostLabel: "workstation-64c", State: "online", ProtoVersion: 2, HelloVerified: true,
		AcceptsSelfKnown: true, AcceptsSelf: true, AllowedWorker: boolPtr(true),
		MaxLocalWorkers: 64, FreeSlots: 64, CPUCores: 64, Load1mMilli: 500, CPUIdlePct: 95,
		MemTotalBytes: 128 << 30, MemAvailBytes: 96 << 30, DiskFreeBytes: 500 << 30, InboundActive: 1, InboundMax: 8,
		RoleHint: "worker", SupportsGitRefRemote: true, WarmRepoFingerprints: []string{"fp-main"},
		GoCacheWarm: true, DualLaneReady: true, AvailableTools: []string{"go1.26", "gate_witness", "cmd_exec"},
		BucketQuotaPct: map[string]int{"gem-flash": 20}, FamilyQuotaPct: map[string]int{"google": 15},
		RTTMs: 12, UpdatedAtUTC: now.Add(-5 * time.Second).Format(time.RFC3339),
	}
	if mut != nil {
		mut(&p)
	}
	return p
}

func assertRejectedReasons(t *testing.T, rejected []RejectedMeshPeer, want map[string]string) {
	t.Helper()
	got := make(map[string]string, len(rejected))
	for _, r := range rejected {
		got[r.PeerNum] = r.Reason
	}
	for peer, w := range want {
		if got[peer] != w {
			t.Fatalf("peer %s rejection = %q, want %q (all=%+v)", peer, got[peer], w, got)
		}
	}
}

func TestMeshBrokerScoreHost_MirrorFieldsAndJSONParity(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 11, 2, 0, 0, 0, time.UTC)
	want := mkRemotePeer(now, "peer-64", func(p *MeshPeerSnapshot) { p.CPUPressureSomeAvg10Milli, p.SwapUsedBytes = 1250, 512<<20 })
	raw, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var rawMap map[string]any
	if err := json.Unmarshal(raw, &rawMap); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	for _, k := range []string{
		"host_label", "accepts_self", "dual_lane_ready", "cpu_cores", "load_1m_milli", "cpu_idle_pct",
		"cpu_psi_avg10_milli", "mem_total_bytes", "mem_avail_bytes", "swap_used_bytes", "disk_free_bytes",
		"inbound_active", "inbound_max", "warm_repo_fps", "gocache_warm", "available_tools",
	} {
		if _, ok := rawMap[k]; !ok {
			t.Fatalf("missing HostCapacity JSON key %q", k)
		}
	}
	var got MeshPeerSnapshot
	if err := json.Unmarshal(raw, &got); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("round-trip err=%v mismatch", err)
	}
	for inPol, wantPol := range map[string]string{
		"": PlacementPolicyAutoResource, "  ": PlacementPolicyAutoResource, "AUTO_RESOURCE": PlacementPolicyAutoResource,
		"local_only": PlacementPolicyLocalOnly, "prefer_mesh": PlacementPolicyPreferMesh, "MESH_ONLY": PlacementPolicyMeshOnly, "bogus": PlacementPolicyAutoResource,
	} {
		if g := NormalizeMeshPlacementPolicy(inPol); g != wantPol {
			t.Fatalf("NormalizeMeshPlacementPolicy(%q) = %q, want %q", inPol, g, wantPol)
		}
	}
}

func TestMeshBrokerScoreHost_ExactMathAndAutoResource(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 11, 2, 0, 0, 0, time.UTC)
	local := makeModeALocalIdle(now)
	deg := local
	deg.CPUIdlePct, deg.MemAvailBytes, deg.SwapUsedBytes, deg.CPUPressureSomeAvg10Milli, deg.Load1mMilli = 0, 12<<30, 7<<30, 74000, 18000

	for _, tc := range []struct {
		name      string
		in        MeshBrokerInput
		wantLocal bool
		wantPeer  string
		wantScore int64
		altScore  int64
	}{
		{"light_llm_worker_stays_local_when_idle", MeshBrokerInput{Local: &local, TaskKind: TaskKindLLMWorker, RepoFP: "fp-main", TargetBucket: "gem-flash", TargetFamily: "google", Peers: []MeshPeerSnapshot{mkRemotePeer(now, "peer-64", nil)}}, true, "local", 1060, 844},
		{"heavy_compute_offloads_to_64_core_remote_even_without_quota", MeshBrokerInput{Local: &local, TaskKind: TaskKindBuildTest, HeavyCompute: true, RepoFP: "fp-main", TargetBucket: "gem-flash", TargetFamily: "google", Peers: []MeshPeerSnapshot{mkRemotePeer(now, "peer-64", func(p *MeshPeerSnapshot) {
			p.CPUIdlePct, p.RTTMs, p.BucketQuotaPct, p.FamilyQuotaPct = 98, 10, map[string]int{"gem-flash": 0}, map[string]int{"google": 0}
		})}}, false, "peer-64", 1324, 1096},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dec := ScoreComlinkPeers(tc.in, now)
			if dec.SelectedIsLocal != tc.wantLocal || dec.SelectedPeer != tc.wantPeer || dec.SelectedScore != tc.wantScore || len(dec.RankedPeers) != 2 || dec.RankedPeers[1].Score != tc.altScore {
				t.Fatalf("unexpected %s decision: %+v", tc.name, dec)
			}
		})
	}
	t.Run("degraded_local_offloads_both_light_and_heavy", func(t *testing.T) {
		for _, heavy := range []bool{false, true} {
			dec := ScoreComlinkPeers(MeshBrokerInput{Local: &deg, TaskKind: map[bool]string{false: TaskKindLLMWorker, true: TaskKindBuildTest}[heavy], HeavyCompute: heavy, RepoFP: "fp-main", TargetBucket: "gem-flash", TargetFamily: "google", Peers: []MeshPeerSnapshot{mkRemotePeer(now, "peer-64", nil)}}, now)
			idx := slices.IndexFunc(dec.RankedPeers, func(s ScoredMeshPeer) bool { return s.IsLocal })
			if dec.SelectedIsLocal || dec.Transport != "comlink" || dec.SelectedPeer != "peer-64" || idx < 0 || !dec.RankedPeers[idx].Degraded || dec.RankedPeers[idx].Score != -391 {
				t.Fatalf("heavy=%v: unexpected degraded decision %+v", heavy, dec)
			}
		}
	})
	t.Run("degradation_triggers", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			prs  bool
			mut  func(*MeshPeerSnapshot)
			want bool
		}{
			{"idle", false, nil, false},
			{"low_idle_no_pressure", false, func(p *MeshPeerSnapshot) { p.CPUIdlePct = 15 }, false},
			{"low_idle_pressure", true, func(p *MeshPeerSnapshot) { p.CPUIdlePct = 15 }, true},
			{"high_swap", false, func(p *MeshPeerSnapshot) { p.SwapUsedBytes = (4 << 30) + 1 }, true},
			{"high_psi", false, func(p *MeshPeerSnapshot) { p.CPUPressureSomeAvg10Milli = 50001 }, true},
			{"high_load", false, func(p *MeshPeerSnapshot) { p.CPUCores, p.Load1mMilli = 8, 16001 }, true},
		} {
			p := local
			if tc.mut != nil {
				tc.mut(&p)
			}
			if got := IsMeshPeerDegraded(p, tc.prs); got != tc.want {
				t.Fatalf("%s: got %v want %v", tc.name, got, tc.want)
			}
		}
	})
}

func TestMeshBrokerScoreHost_PlacementPoliciesAndModeBGates(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 11, 2, 0, 0, 0, time.UTC)
	local := makeModeALocalIdle(now)

	t.Run("local_only_excludes_remote", func(t *testing.T) {
		dec := ScoreComlinkPeers(MeshBrokerInput{Local: &local, PlacementPolicy: PlacementPolicyLocalOnly, HeavyCompute: true, TaskKind: TaskKindBuildTest, RepoFP: "fp-main", Peers: []MeshPeerSnapshot{mkRemotePeer(now, "peer-64", nil)}}, now)
		if !dec.SelectedIsLocal || dec.Transport != "local" || dec.EligibleCount != 1 {
			t.Fatalf("expected local_only, got %+v", dec)
		}
		assertRejectedReasons(t, dec.RejectedPeers, map[string]string{"peer-64": "local_only_policy"})
	})
	t.Run("prefer_mesh_penalizes_local_by_500_and_falls_back_when_no_remote", func(t *testing.T) {
		dec := ScoreComlinkPeers(MeshBrokerInput{Local: &local, PlacementPolicy: PlacementPolicyPreferMesh, TaskKind: TaskKindLLMWorker, RepoFP: "fp-main", TargetBucket: "gem-flash", TargetFamily: "google", Peers: []MeshPeerSnapshot{mkRemotePeer(now, "peer-64", nil)}}, now)
		if dec.SelectedIsLocal || dec.SelectedPeer != "peer-64" || len(dec.RankedPeers) != 2 || dec.RankedPeers[1].Score != 560 {
			t.Fatalf("unexpected prefer_mesh decision: %+v", dec)
		}
		if fb := ScoreComlinkPeers(MeshBrokerInput{Local: &local, PlacementPolicy: PlacementPolicyPreferMesh, TaskKind: TaskKindLLMWorker, RepoFP: "fp-main"}, now); !fb.SelectedIsLocal || !fb.FallbackLocal || fb.Transport != "local" {
			t.Fatalf("expected prefer_mesh fallback, got %+v", fb)
		}
	})
	t.Run("mesh_only_excludes_local_and_fails_closed", func(t *testing.T) {
		stale := mkRemotePeer(now, "peer-64", func(p *MeshPeerSnapshot) { p.UpdatedAtUTC = now.Add(-10 * time.Minute).Format(time.RFC3339) })
		dec := ScoreComlinkPeers(MeshBrokerInput{Local: &local, PlacementPolicy: PlacementPolicyMeshOnly, TaskKind: TaskKindLLMWorker, Peers: []MeshPeerSnapshot{stale}}, now)
		if dec.Transport != "none" || dec.FallbackLocal || dec.FailClosedError == "" || dec.Reason != "mesh_only_no_eligible_peer" || len(dec.RejectedPeers) != 2 {
			t.Fatalf("expected mesh_only fail-closed, got %+v", dec)
		}
	})
	t.Run("mode_b_tool_and_inbound_saturation_gates", func(t *testing.T) {
		peers := []MeshPeerSnapshot{
			mkRemotePeer(now, "peer-no-tool", func(p *MeshPeerSnapshot) { p.AvailableTools = []string{"go1.26"} }),
			mkRemotePeer(now, "peer-sat", func(p *MeshPeerSnapshot) { p.InboundActive, p.InboundMax = 4, 4 }),
			mkRemotePeer(now, "peer-witness", func(p *MeshPeerSnapshot) {
				p.AvailableTools, p.BucketQuotaPct = []string{"gate_witness"}, map[string]int{"gem-flash": 0}
			}),
		}
		decB := ScoreComlinkPeers(MeshBrokerInput{PlacementPolicy: PlacementPolicyMeshOnly, TaskKind: TaskKindBuildTest, HeavyCompute: true, Peers: peers}, now)
		if decB.Transport != "none" || decB.FailClosedError == "" {
			t.Fatalf("expected build_test fail-closed, got %+v", decB)
		}
		assertRejectedReasons(t, decB.RejectedPeers, map[string]string{"peer-no-tool": "missing_mode_b_tool", "peer-sat": "inbound_exec_sem_full", "peer-witness": "missing_mode_b_tool"})
		if decW := ScoreComlinkPeers(MeshBrokerInput{PlacementPolicy: PlacementPolicyMeshOnly, TaskKind: TaskKindGateWitness, TargetBucket: "gem-flash", Peers: peers}, now); decW.Transport != "comlink" || decW.SelectedPeer != "peer-witness" {
			t.Fatalf("expected gate_witness peer-witness, got %+v", decW)
		}
	})
}

func TestMeshBrokerScoreHost_TrustGatesAndResourceFloors(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 11, 2, 0, 0, 0, time.UTC)
	unknownSelf := mkRemotePeer(now, "peer-unknown-self", func(p *MeshPeerSnapshot) { p.AcceptsSelfKnown, p.AcceptsSelf = false, false })
	dec := ScoreComlinkPeers(MeshBrokerInput{
		PlacementPolicy: PlacementPolicyMeshOnly, TaskKind: TaskKindLLMWorker, RequireAcceptsSelf: true,
		AllowedWorkers: []string{"peer-no-self", "peer-unknown-self", "peer-low-ram", "peer-low-disk", "peer-thrash", "peer-good"},
		Peers: []MeshPeerSnapshot{
			mkRemotePeer(now, "peer-no-self", func(p *MeshPeerSnapshot) { p.AcceptsSelfKnown, p.AcceptsSelf = true, false }), unknownSelf,
			mkRemotePeer(now, "peer-untrusted", func(p *MeshPeerSnapshot) { p.AllowedWorker = boolPtr(false) }),
			mkRemotePeer(now, "peer-low-ram", func(p *MeshPeerSnapshot) { p.MemAvailBytes = (4 << 30) - 1 }),
			mkRemotePeer(now, "peer-low-disk", func(p *MeshPeerSnapshot) { p.DiskFreeBytes = (4 << 30) - 1 }),
			mkRemotePeer(now, "peer-thrash", func(p *MeshPeerSnapshot) { p.MemAvailBytes, p.SwapUsedBytes = 5<<30, (2<<30)+1 }),
			mkRemotePeer(now, "peer-good", nil),
		},
	}, now)
	if dec.SelectedPeer != "peer-good" || dec.EligibleCount != 1 {
		t.Fatalf("expected peer-good only, got %+v", dec)
	}
	assertRejectedReasons(t, dec.RejectedPeers, map[string]string{
		"peer-no-self": "peer_rejects_self", "peer-unknown-self": "peer_rejects_self",
		"peer-untrusted": "not_allowlisted", "peer-low-ram": "low_avail_ram", "peer-low-disk": "low_disk_space", "peer-thrash": "high_swap_low_ram",
	})
	if legacy := ScoreComlinkPeers(MeshBrokerInput{PlacementPolicy: PlacementPolicyMeshOnly, TaskKind: TaskKindLLMWorker, Peers: []MeshPeerSnapshot{unknownSelf}}, now); legacy.SelectedPeer != "peer-unknown-self" {
		t.Fatalf("expected legacy peer eligible, got %+v", legacy)
	}
}

func TestMeshBrokerScoreHost_StickyHysteresisAndHandleTurn(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 11, 2, 0, 0, 0, time.UTC)

	t.Run("retains_sticky_below_150_margin_and_switches_at_150_plus", func(t *testing.T) {
		peerA := mkRemotePeer(now, "peer-a", func(p *MeshPeerSnapshot) { p.CPUCores, p.FreeSlots, p.RTTMs = 8, 16, 0 })
		peerB := peerA
		peerB.PeerNum, peerB.BucketQuotaPct = "peer-b", map[string]int{"gem-flash": 50}
		if r := ScoreComlinkPeers(MeshBrokerInput{PlacementPolicy: PlacementPolicyMeshOnly, TaskKind: TaskKindLLMWorker, RepoFP: "fp-main", TargetBucket: "gem-flash", TargetFamily: "google", StickyPeer: "peer-a", Peers: []MeshPeerSnapshot{peerA, peerB}}, now); r.SelectedPeer != "peer-a" || !r.RetainedSticky || r.Switched {
			t.Fatalf("expected sticky retain, got %+v", r)
		}
		peerB.BucketQuotaPct = map[string]int{"gem-flash": 100}
		if sw := ScoreComlinkPeers(MeshBrokerInput{PlacementPolicy: PlacementPolicyMeshOnly, TaskKind: TaskKindLLMWorker, RepoFP: "fp-main", TargetBucket: "gem-flash", TargetFamily: "google", StickyPeer: "peer-a", Peers: []MeshPeerSnapshot{peerA, peerB}}, now); sw.SelectedPeer != "peer-b" || !sw.Switched || sw.RetainedSticky {
			t.Fatalf("expected sticky switch, got %+v", sw)
		}
		deg := makeModeALocalIdle(now)
		deg.SwapUsedBytes = 7 << 30
		if d := ScoreComlinkPeers(MeshBrokerInput{Local: &deg, HeavyCompute: true, TaskKind: TaskKindBuildTest, RepoFP: "fp-main", StickyPeer: "local", Peers: []MeshPeerSnapshot{mkRemotePeer(now, "peer-64", nil)}}, now); d.SelectedIsLocal || !d.Switched || d.RetainedSticky {
			t.Fatalf("expected degraded switch, got %+v", d)
		}
	})
	t.Run("handle_turn_fail_closed_and_local", func(t *testing.T) {
		engine, local := NewMeshBrokerEngine(), makeModeALocalIdle(now)
		for _, tc := range []struct {
			in     MeshBrokerInput
			action string
			fail   bool
		}{
			{MeshBrokerInput{PlacementPolicy: PlacementPolicyMeshOnly, NowUTC: now.Format(time.RFC3339)}, "fail_closed", true},
			{MeshBrokerInput{Local: &local, PlacementPolicy: PlacementPolicyAutoResource, TaskKind: TaskKindLLMWorker, NowUTC: now.Format(time.RFC3339), Peers: []MeshPeerSnapshot{mkRemotePeer(now, "peer-64", nil)}}, "fallback_local", false},
		} {
			raw, _ := json.Marshal(tc.in)
			resp, err := engine.HandleTurn(context.Background(), nil, activeconv.ExecAuthEnvelope{}, TurnRequest{Payload: raw})
			dec, ok := resp.Data.(MeshPlacementDecision)
			if err != nil || resp.Action != tc.action || resp.MCPCalls != 0 || !ok || (tc.fail && (dec.FailClosedError == "" || dec.Transport != "none")) {
				t.Fatalf("action=%s unexpected resp=%+v err=%v", tc.action, resp, err)
			}
		}
	})
}

func TestScoreComlinkPeers_DeterministicTieBreakAndRolePreference(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 11, 2, 0, 0, 0, time.UTC)
	dec := ScoreComlinkPeers(MeshBrokerInput{
		PlacementPolicy: PlacementPolicyMeshOnly, TaskKind: TaskKindLLMWorker, PreferredRole: "general",
		Peers: []MeshPeerSnapshot{
			mkRemotePeer(now, "peer-z", func(p *MeshPeerSnapshot) { p.RoleHint = "general" }),
			mkRemotePeer(now, "peer-edge", func(p *MeshPeerSnapshot) { p.RoleHint = "edge" }),
			mkRemotePeer(now, "peer-a", func(p *MeshPeerSnapshot) { p.RoleHint = "general" }),
		},
	}, now)
	if dec.SelectedPeer != "peer-a" || dec.EligibleCount != 3 || !slices.Equal([]string{dec.RankedPeers[0].PeerNum, dec.RankedPeers[1].PeerNum, dec.RankedPeers[2].PeerNum}, []string{"peer-a", "peer-z", "peer-edge"}) {
		t.Fatalf("unexpected order: %+v", dec)
	}
}

func TestMeshBrokerScoreHost_AsymmetricAllowedWorkersParity(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 11, 2, 30, 0, 0, time.UTC)
	for _, tc := range []struct {
		name     string
		allowed  []string
		peers    []MeshPeerSnapshot
		wantElig int
		wantRej  map[string]string
	}{
		{
			name: "inbound_and_workspace_allowed_workers_plus_parent_asymmetry", wantElig: 5,
			peers: []MeshPeerSnapshot{
				mkRemotePeer(now, "inbound-worker-flag", func(p *MeshPeerSnapshot) { p.Inbound = true }),
				mkRemotePeer(now, "inbound-stranger", func(p *MeshPeerSnapshot) { p.Inbound, p.AllowedWorker = true, nil }),
				mkRemotePeer(now, "inbound-parent-only", func(p *MeshPeerSnapshot) { p.Inbound, p.AllowedParent, p.AllowedWorker = true, true, boolPtr(false) }),
				mkRemotePeer(now, "inbound-worker-rejects-self", func(p *MeshPeerSnapshot) { p.Inbound, p.AcceptsSelfKnown, p.AcceptsSelf = true, true, false }),
				mkRemotePeer(now, "ws-allowed-worker", func(p *MeshPeerSnapshot) { p.WorkspaceOnly = true }),
				mkRemotePeer(now, "ws-only-stranger", func(p *MeshPeerSnapshot) { p.WorkspaceOnly, p.AllowedWorker = true, nil }),
				mkRemotePeer(now, "ws-active-stream", func(p *MeshPeerSnapshot) { p.WorkspaceOnly, p.AllowedWorker, p.ActiveStreams = true, boolPtr(false), 1 }),
				mkRemotePeer(now, "outbound-parent-only", func(p *MeshPeerSnapshot) { p.AllowedParent, p.AllowedWorker = true, boolPtr(false) }),
			},
			wantRej: map[string]string{"inbound-stranger": "inbound_unallowlisted", "inbound-worker-rejects-self": "peer_rejects_self", "ws-only-stranger": "workspace_only_peer"},
		},
		{
			name: "explicit_allowed_workers_list_pins_inbound_and_active_streams", wantElig: 4,
			allowed: []string{"worker-inbound-list", "worker-pinned-ok=aabbccdd", "worker-pinned-bad=deadbeef"},
			peers: []MeshPeerSnapshot{
				mkRemotePeer(now, "worker-inbound-list", func(p *MeshPeerSnapshot) { p.Inbound, p.AllowedWorker = true, nil }),
				mkRemotePeer(now, "worker-pinned-ok", func(p *MeshPeerSnapshot) { p.PeerPubID, p.AllowedWorker = "AABBCCDD", nil }),
				mkRemotePeer(now, "worker-pinned-bad", func(p *MeshPeerSnapshot) { p.PeerPubID, p.AllowedWorker = "WRONGPUB", nil }),
				mkRemotePeer(now, "unlisted-idle", func(p *MeshPeerSnapshot) { p.AllowedWorker = nil }),
				mkRemotePeer(now, "unlisted-active-stream", func(p *MeshPeerSnapshot) { p.AllowedWorker, p.ActiveStreams = nil, 1 }),
				mkRemotePeer(now, "parent-not-in-worker-list", func(p *MeshPeerSnapshot) { p.AllowedParent, p.AllowedWorker = true, boolPtr(false) }),
			},
			wantRej: map[string]string{"worker-pinned-bad": "not_allowlisted", "unlisted-idle": "not_allowlisted"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dec := ScoreComlinkPeers(MeshBrokerInput{PlacementPolicy: PlacementPolicyMeshOnly, TaskKind: TaskKindLLMWorker, AllowedWorkers: tc.allowed, Peers: tc.peers}, now)
			if dec.EligibleCount != tc.wantElig {
				t.Fatalf("expected %d eligible, got %d (%+v)", tc.wantElig, dec.EligibleCount, dec)
			}
			assertRejectedReasons(t, dec.RejectedPeers, tc.wantRej)
		})
	}
}
