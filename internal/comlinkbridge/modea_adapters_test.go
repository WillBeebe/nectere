package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

var (
	_ swarm.RemoteHostTaskProfileSelector = (*FederationBridge)(nil)
	_ swarm.RemoteTaskCanceler            = (*FederationBridge)(nil)
)

func TestModeAAdapters_ListFederationPeers_All16FieldsAndHostLabelFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	selfNum := syntheticPeerNumber(301)
	fullPeer := syntheticPeerNumber(302)
	profFallbackPeer := syntheticPeerNumber(303)
	dirOnlyPeer := syntheticPeerNumber(304)
	noLabelPeer := syntheticPeerNumber(305)

	mgr := newTestSwarmMgr(t, nil)
	cl, _ := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	br := startTestBridge(t, cl, nil, "", mgr, FederationOptions{
		SelfNumber:        selfNum,
		AllowedWorkersRaw: fullPeer + "," + profFallbackPeer + "," + noLabelPeer,
		HostLabel:         "coord-host",
	})

	now := time.Now().UTC()
	fullCap := HostCapacity{
		HostLabel:                 "workstation-64c",
		AcceptsSelf:               true,
		DualLaneReady:             true,
		CPUCores:                  64,
		Load1mMilli:               1450,
		CPUIdlePct:                91,
		CPUPressureSomeAvg10Milli: 320,
		MemTotalBytes:             128 << 30,
		MemAvailBytes:             96 << 30,
		SwapUsedBytes:             256 << 20,
		DiskFreeBytes:             512 << 30,
		InboundActive:             2,
		InboundMax:                8,
		WarmRepoFingerprints:      []string{"fp-alpha", "fp-beta"},
		GoCacheWarm:               true,
		AvailableTools:            []string{"go1.26", "cmd_exec", "gate_witness"},
		MaxLocalWorkers:           64,
		ActiveWorkers:             2,
		ActiveSwarms:              1,
		FreeSlots:                 62,
		RoleHint:                  "worker",
		SupportsGitRefRemote:      true,
		UpdatedAt:                 now,
	}
	seedAutoRoutingCircuit(br.Federation, fullPeer, strings.Repeat("1", 64), fullCap)
	br.Federation.mu.Lock()
	br.Federation.circuits[fullPeer].peerAcceptsSelfKnown = true
	br.Federation.circuits[fullPeer].peerAcceptsSelf = true
	br.Federation.mu.Unlock()

	// Circuit with empty HostCapacity.HostLabel falls back to verified IntroductionProfile.Name;
	// also verify peerAcceptsSelfKnown=true + peerAcceptsSelf=false overrides stale cap.AcceptsSelf=true.
	seedAutoRoutingCircuit(br.Federation, profFallbackPeer, strings.Repeat("2", 64), HostCapacity{
		CPUCores:      16,
		CPUIdlePct:    80,
		MemTotalBytes: 32 << 30,
		MemAvailBytes: 24 << 30,
		DiskFreeBytes: 100 << 30,
		FreeSlots:     12,
		AcceptsSelf:   true,
		UpdatedAt:     now,
	})
	br.Federation.mu.Lock()
	br.Federation.circuits[profFallbackPeer].peerAcceptsSelfKnown = true
	br.Federation.circuits[profFallbackPeer].peerAcceptsSelf = false
	br.Federation.circuits[profFallbackPeer].peerDualLane = true
	br.Federation.mu.Unlock()
	profID, profPub := mustID(t)
	signedProf, err := SignIntroductionWithKey(profID.Signing, profFallbackPeer, "sess-prof", IntroductionProfile{
		Name: "profile-fallback-node",
		Bio:  "role=worker;tags=go",
	})
	must(t, err)
	must(t, br.Federation.UpsertPeerProfileWithKey(profFallbackPeer, profPub.Signing, *signedProf))

	// Directory-only offline peer with profile must also surface HostLabel from profile when IncludeOffline=true.
	dirID, dirPub := mustID(t)
	signedDir, err := SignIntroductionWithKey(dirID.Signing, dirOnlyPeer, "sess-dir", IntroductionProfile{
		Name: "directory-only-node",
		Bio:  "role=edge",
	})
	must(t, err)
	must(t, br.Federation.UpsertPeerProfileWithKey(dirOnlyPeer, dirPub.Signing, *signedDir))
	must(t, br.Federation.UpsertWhoisResult(WhoisResult{Number: dirOnlyPeer, Online: false}))

	// Circuit with neither HostCapacity.HostLabel nor profile keeps empty HostLabel.
	seedAutoRoutingCircuit(br.Federation, noLabelPeer, strings.Repeat("3", 64), HostCapacity{
		CPUCores:  8,
		FreeSlots: 8,
		UpdatedAt: now,
	})

	snap, err := mgr.ListFederationPeers(ctx, swarm.FederationPeerQuery{IncludeOffline: true})
	must(t, err)
	byPeer := make(map[string]swarm.FederationPeerInfo, len(snap.Peers))
	for _, p := range snap.Peers {
		byPeer[p.PeerNumber] = p
	}

	gotFull, ok := byPeer[fullPeer]
	check(t, ok, "missing fullPeer in ListFederationPeers")
	check(t, gotFull.HostLabel == "workstation-64c", "HostLabel=%q", gotFull.HostLabel)
	check(t, gotFull.AcceptsSelf, "expected AcceptsSelf=true")
	check(t, gotFull.DualLaneReady, "expected DualLaneReady=true")
	check(t, gotFull.CPUCores == 64, "CPUCores=%d", gotFull.CPUCores)
	check(t, gotFull.Load1mMilli == 1450, "Load1mMilli=%d", gotFull.Load1mMilli)
	check(t, gotFull.CPUIdlePct == 91, "CPUIdlePct=%d", gotFull.CPUIdlePct)
	check(t, gotFull.CPUPressureSomeAvg10Milli == 320, "CPUPressureSomeAvg10Milli=%d", gotFull.CPUPressureSomeAvg10Milli)
	check(t, gotFull.MemTotalBytes == 128<<30, "MemTotalBytes=%d", gotFull.MemTotalBytes)
	check(t, gotFull.MemAvailBytes == 96<<30, "MemAvailBytes=%d", gotFull.MemAvailBytes)
	check(t, gotFull.SwapUsedBytes == 256<<20, "SwapUsedBytes=%d", gotFull.SwapUsedBytes)
	check(t, gotFull.DiskFreeBytes == 512<<30, "DiskFreeBytes=%d", gotFull.DiskFreeBytes)
	check(t, gotFull.InboundActive == 2, "InboundActive=%d", gotFull.InboundActive)
	check(t, gotFull.InboundMax == 8, "InboundMax=%d", gotFull.InboundMax)
	check(t, reflect.DeepEqual(gotFull.WarmRepoFingerprints, []string{"fp-alpha", "fp-beta"}), "WarmRepoFingerprints=%v", gotFull.WarmRepoFingerprints)
	check(t, gotFull.GoCacheWarm, "expected GoCacheWarm=true")
	check(t, reflect.DeepEqual(gotFull.AvailableTools, []string{"go1.26", "cmd_exec", "gate_witness"}), "AvailableTools=%v", gotFull.AvailableTools)

	// Verify slice cloning (mutating returned slices must not alter bridge state).
	gotFull.WarmRepoFingerprints[0] = "mutated-fp"
	gotFull.AvailableTools[0] = "mutated-tool"
	snap2, err := mgr.ListFederationPeers(ctx, swarm.FederationPeerQuery{IncludeOffline: true})
	must(t, err)
	for _, p := range snap2.Peers {
		if p.PeerNumber == fullPeer {
			check(t, p.WarmRepoFingerprints[0] == "fp-alpha", "WarmRepoFingerprints was not cloned: %v", p.WarmRepoFingerprints)
			check(t, p.AvailableTools[0] == "go1.26", "AvailableTools was not cloned: %v", p.AvailableTools)
		}
	}

	gotFallback, ok := byPeer[profFallbackPeer]
	check(t, ok, "missing profFallbackPeer in ListFederationPeers")
	check(t, gotFallback.HostLabel == "profile-fallback-node", "expected profile HostLabel fallback, got %q", gotFallback.HostLabel)
	check(t, !gotFallback.AcceptsSelf, "expected peerAcceptsSelf=false override on AcceptsSelf")
	check(t, gotFallback.DualLaneReady, "expected DualLaneReady=true when peerDualLane=true")
	check(t, !gotFallback.Eligible && gotFallback.IneligibleReason == "peer_rejects_self", "expected peer_rejects_self, got eligible=%v reason=%q", gotFallback.Eligible, gotFallback.IneligibleReason)

	gotDir, ok := byPeer[dirOnlyPeer]
	check(t, ok, "missing dirOnlyPeer in ListFederationPeers")
	check(t, gotDir.HostLabel == "directory-only-node", "expected directory profile HostLabel fallback, got %q", gotDir.HostLabel)

	gotNoLabel, ok := byPeer[noLabelPeer]
	check(t, ok, "missing noLabelPeer in ListFederationPeers")
	check(t, gotNoLabel.HostLabel == "", "expected empty HostLabel when absent from cap & profile, got %q", gotNoLabel.HostLabel)
}

func TestModeAAdapters_SelectHostForTaskProfile(t *testing.T) {
	now := time.Date(2026, 12, 11, 6, 0, 0, 0, time.UTC)
	selfNum := syntheticPeerNumber(310)
	workerPeer := syntheticPeerNumber(311)
	altPeer := syntheticPeerNumber(312)

	newIdleBridge := func(withRemote bool) *FederationBridge {
		fed := newTestFedBridge(t, nil, nil, FederationOptions{
			SelfNumber:        selfNum,
			AllowedWorkersRaw: workerPeer + "," + altPeer,
			HostLabel:         "local-8c",
			LocalCapacityFn: func() HostCapacity {
				return HostCapacity{
					HostLabel:            "local-8c",
					MaxLocalWorkers:      16,
					FreeSlots:            16,
					CPUCores:             8,
					CPUIdlePct:           95,
					MemTotalBytes:        32 << 30,
					MemAvailBytes:        24 << 30,
					DiskFreeBytes:        100 << 30,
					GoCacheWarm:          true,
					DualLaneReady:        true,
					WarmRepoFingerprints: []string{"fp-repo-1"},
					AvailableTools:       []string{"go1.26", "gate_witness", "cmd_exec"},
					BucketQuotaPct:       map[string]int{"gem-flash": 85},
					FamilyQuotaPct:       map[string]int{"google": 85},
					UpdatedAt:            now,
				}
			},
		})
		if withRemote {
			seedAutoRoutingCircuit(fed, workerPeer, strings.Repeat("a", 64), HostCapacity{
				HostLabel:            "worker-64c",
				MaxLocalWorkers:      64,
				FreeSlots:            64,
				CPUCores:             64,
				CPUIdlePct:           95,
				MemTotalBytes:        128 << 30,
				MemAvailBytes:        96 << 30,
				DiskFreeBytes:        500 << 30,
				RoleHint:             "worker",
				SupportsGitRefRemote: true,
				GoCacheWarm:          true,
				DualLaneReady:        true,
				WarmRepoFingerprints: []string{"fp-repo-1"},
				AvailableTools:       []string{"go1.26", "gate_witness", "cmd_exec"},
				BucketQuotaPct:       map[string]int{"gem-flash": 85},
				FamilyQuotaPct:       map[string]int{"google": 85},
				RTTMs:                10,
				AcceptsSelf:          true,
				UpdatedAt:            now,
			})
			fed.mu.Lock()
			fed.circuits[workerPeer].peerAcceptsSelfKnown = true
			fed.circuits[workerPeer].peerAcceptsSelf = true
			fed.mu.Unlock()
		}
		return fed
	}

	t.Run("IdleLocalVsHeavyBuild", func(t *testing.T) {
		fed := newIdleBridge(true)

		lightSel := fed.SelectHostForTaskProfile(swarm.RemoteHostProfileRequest{
			SwarmID:         "swm-adapter-1",
			TaskKind:        TaskKindLLMWorker,
			PlacementPolicy: PlacementPolicyAutoResource,
			ModelFamily:     "google",
			ModelBucket:     "gem-flash",
			RepoFP:          "fp-repo-1",
			Now:             now,
		})
		check(t, lightSel.Local && lightSel.Peer == "local" && !lightSel.Degraded && lightSel.EligibleCount == 2 && lightSel.FailClosedError == "" && lightSel.Score > 0 && lightSel.Reason != "",
			"light task should stay local when idle: %+v", lightSel)

		heavySel := fed.SelectHostForTaskProfile(swarm.RemoteHostProfileRequest{
			SwarmID:         "swm-adapter-1",
			TaskKind:        TaskKindBuildTest,
			HeavyCompute:    true,
			PlacementPolicy: PlacementPolicyAutoResource,
			RepoFP:          "fp-repo-1",
			Now:             now,
		})
		check(t, !heavySel.Local && heavySel.Peer == workerPeer && !heavySel.Degraded && heavySel.EligibleCount == 2 && heavySel.FailClosedError == "" && heavySel.Score > 0 && heavySel.Reason != "",
			"heavy build should offload to 64c mesh node: %+v", heavySel)
	})

	t.Run("DegradedLocalOffloadsAndFallsBackCleanly", func(t *testing.T) {
		fedWithPeer := newIdleBridge(true)
		offloadSel := fedWithPeer.SelectHostForTaskProfile(swarm.RemoteHostProfileRequest{
			SwarmID:            "swm-adapter-deg",
			TaskKind:           TaskKindLLMWorker,
			PlacementPolicy:    PlacementPolicyAutoResource,
			ModelFamily:        "google",
			ModelBucket:        "gem-flash",
			LocalUnderPressure: true,
			Now:                now,
		})
		check(t, !offloadSel.Local && offloadSel.Peer == workerPeer && !offloadSel.Degraded && offloadSel.EligibleCount == 2 && offloadSel.FailClosedError == "",
			"degraded local should offload to idle peer: %+v", offloadSel)

		fedLocalOnly := newIdleBridge(false)
		fallbackSel := fedLocalOnly.SelectHostForTaskProfile(swarm.RemoteHostProfileRequest{
			SwarmID:            "swm-adapter-deg-fb",
			TaskKind:           TaskKindLLMWorker,
			PlacementPolicy:    PlacementPolicyAutoResource,
			LocalUnderPressure: true,
			Now:                now,
		})
		check(t, fallbackSel.Local && fallbackSel.Peer == "local" && fallbackSel.Degraded && fallbackSel.EligibleCount == 1 &&
			fallbackSel.Reason == "selected_local_host_degraded_fallback" && fallbackSel.FailClosedError == "",
			"degraded local without mesh peers should fall back locally with Degraded=true: %+v", fallbackSel)
	})

	t.Run("PreferMeshAndMeshOnlyFailClosed", func(t *testing.T) {
		fed := newIdleBridge(true)
		prefSel := fed.SelectHostForTaskProfile(swarm.RemoteHostProfileRequest{
			SwarmID:         "swm-pref-mesh",
			TaskKind:        TaskKindLLMWorker,
			PlacementPolicy: PlacementPolicyPreferMesh,
			ModelFamily:     "google",
			ModelBucket:     "gem-flash",
			Now:             now,
		})
		check(t, !prefSel.Local && prefSel.Peer == workerPeer && prefSel.EligibleCount == 2 && prefSel.FailClosedError == "",
			"prefer_mesh should pick eligible mesh peer: %+v", prefSel)

		meshOnlyOK := fed.SelectHostForTaskProfile(swarm.RemoteHostProfileRequest{
			SwarmID:         "swm-mesh-ok",
			TaskKind:        TaskKindLLMWorker,
			PlacementPolicy: PlacementPolicyMeshOnly,
			ModelFamily:     "google",
			ModelBucket:     "gem-flash",
			Now:             now,
		})
		check(t, !meshOnlyOK.Local && meshOnlyOK.Peer == workerPeer && meshOnlyOK.EligibleCount == 1 && meshOnlyOK.FailClosedError == "",
			"mesh_only should select eligible peer: %+v", meshOnlyOK)

		fedNoPeer := newIdleBridge(false)
		prefFallback := fedNoPeer.SelectHostForTaskProfile(swarm.RemoteHostProfileRequest{
			SwarmID:         "swm-pref-fb",
			TaskKind:        TaskKindLLMWorker,
			PlacementPolicy: PlacementPolicyPreferMesh,
			Now:             now,
		})
		check(t, prefFallback.Local && prefFallback.Peer == "local" && prefFallback.EligibleCount == 1 && prefFallback.FailClosedError == "",
			"prefer_mesh without peers should fall back to local: %+v", prefFallback)

		meshFail := fedNoPeer.SelectHostForTaskProfile(swarm.RemoteHostProfileRequest{
			SwarmID:         "swm-mesh-fail",
			TaskKind:        TaskKindLLMWorker,
			PlacementPolicy: PlacementPolicyMeshOnly,
			Now:             now,
		})
		check(t, !meshFail.Local && meshFail.Peer == "" && meshFail.EligibleCount == 0 &&
			meshFail.Reason == "mesh_only_no_eligible_peer" && meshFail.FailClosedError != "",
			"mesh_only with no eligible peer must fail closed: %+v", meshFail)
	})

	t.Run("StickyRetainedAndSwitchedPropagated", func(t *testing.T) {
		fed := newIdleBridge(true)
		seedAutoRoutingCircuit(fed, altPeer, strings.Repeat("b", 64), HostCapacity{
			HostLabel:            "worker-alt",
			MaxLocalWorkers:      64,
			FreeSlots:            64,
			CPUCores:             64,
			CPUIdlePct:           50,
			MemTotalBytes:        128 << 30,
			MemAvailBytes:        64 << 30,
			DiskFreeBytes:        500 << 30,
			AvailableTools:       []string{"go1.26", "gate_witness", "cmd_exec"},
			SupportsGitRefRemote: false,
			AcceptsSelf:          true,
			UpdatedAt:            now,
		})
		fed.mu.Lock()
		fed.circuits[altPeer].peerAcceptsSelfKnown = true
		fed.circuits[altPeer].peerAcceptsSelf = true
		fed.mu.Unlock()

		req := swarm.RemoteHostProfileRequest{
			SwarmID:         "swm-sticky-adapt",
			TaskKind:        TaskKindBuildTest,
			HeavyCompute:    true,
			PlacementPolicy: PlacementPolicyMeshOnly,
			RepoFP:          "fp-repo-1",
			Now:             now,
		}
		s1 := fed.SelectHostForTaskProfile(req)
		check(t, s1.Peer == workerPeer && !s1.RetainedSticky && !s1.Switched, "s1=%+v", s1)

		// Second call retains sticky workerPeer even with slight idle dip.
		fed.mu.Lock()
		fed.circuits[workerPeer].capacity.CPUIdlePct = 70
		fed.circuits[altPeer].capacity.CPUIdlePct = 95
		fed.circuits[workerPeer].capacity.UpdatedAt = now.Add(50 * time.Second)
		fed.circuits[altPeer].capacity.UpdatedAt = now.Add(50 * time.Second)
		fed.mu.Unlock()
		req.Now = now.Add(50 * time.Second)
		s2 := fed.SelectHostForTaskProfile(req)
		check(t, s2.Peer == workerPeer && s2.RetainedSticky && !s2.Switched && s2.Reason == "retained_sticky_remote_peer", "s2=%+v", s2)

		// Large advantage beyond hysteresis margin switches to altPeer.
		fed.mu.Lock()
		fed.circuits[workerPeer].capacity.CPUIdlePct = 5
		fed.circuits[workerPeer].capacity.SupportsGitRefRemote = false
		fed.circuits[workerPeer].capacity.GoCacheWarm = false
		fed.circuits[workerPeer].capacity.WarmRepoFingerprints = nil
		fed.circuits[altPeer].capacity.SupportsGitRefRemote = true
		fed.circuits[altPeer].capacity.GoCacheWarm = true
		fed.circuits[altPeer].capacity.RoleHint = "worker"
		fed.circuits[altPeer].capacity.WarmRepoFingerprints = []string{"fp-repo-1"}
		fed.circuits[workerPeer].capacity.UpdatedAt = now.Add(110 * time.Second)
		fed.circuits[altPeer].capacity.UpdatedAt = now.Add(110 * time.Second)
		fed.mu.Unlock()
		req.Now = now.Add(110 * time.Second)
		s3 := fed.SelectHostForTaskProfile(req)
		check(t, s3.Peer == altPeer && s3.Switched && !s3.RetainedSticky && s3.Reason == "switched_remote_peer", "s3=%+v", s3)
	})

	t.Run("StickyAffinityRoleIsolationWithinCooldown", func(t *testing.T) {
		verifierPeer := syntheticPeerNumber(313)
		fed := newTestFedBridge(t, nil, nil, FederationOptions{
			SelfNumber:        selfNum,
			AllowedWorkersRaw: workerPeer + "," + altPeer + "," + verifierPeer,
			HostLabel:         "local-8c",
			LocalCapacityFn: func() HostCapacity {
				return HostCapacity{
					HostLabel:            "local-8c",
					MaxLocalWorkers:      16,
					FreeSlots:            16,
					CPUCores:             8,
					CPUIdlePct:           95,
					MemTotalBytes:        32 << 30,
					MemAvailBytes:        24 << 30,
					DiskFreeBytes:        100 << 30,
					GoCacheWarm:          true,
					DualLaneReady:        true,
					WarmRepoFingerprints: []string{"fp-repo-1"},
					AvailableTools:       []string{"go1.26", "gate_witness", "cmd_exec"},
					BucketQuotaPct:       map[string]int{"gem-flash": 85},
					FamilyQuotaPct:       map[string]int{"google": 85, "anthropic": 85},
					UpdatedAt:            now,
				}
			},
		})
		seedPeer := func(peerID, callChar, label, roleHint string, idle int) {
			seedAutoRoutingCircuit(fed, peerID, strings.Repeat(callChar, 64), HostCapacity{
				HostLabel:            label,
				MaxLocalWorkers:      64,
				FreeSlots:            64,
				CPUCores:             64,
				CPUIdlePct:           idle,
				MemTotalBytes:        128 << 30,
				MemAvailBytes:        96 << 30,
				DiskFreeBytes:        500 << 30,
				RoleHint:             roleHint,
				SupportsGitRefRemote: true,
				GoCacheWarm:          true,
				DualLaneReady:        true,
				WarmRepoFingerprints: []string{"fp-repo-1"},
				AvailableTools:       []string{"go1.26", "gate_witness", "cmd_exec"},
				BucketQuotaPct:       map[string]int{"gem-flash": 85},
				FamilyQuotaPct:       map[string]int{"google": 85, "anthropic": 85},
				RTTMs:                10,
				AcceptsSelf:          true,
				UpdatedAt:            now,
			})
			fed.mu.Lock()
			fed.circuits[peerID].peerAcceptsSelfKnown = true
			fed.circuits[peerID].peerAcceptsSelf = true
			fed.mu.Unlock()
		}
		seedPeer(workerPeer, "a", "worker-primary", "worker", 95)
		seedPeer(altPeer, "b", "worker-alt", "worker", 60)
		seedPeer(verifierPeer, "c", "verifier-farm-1", "verifier_farm", 95)

		const swarmID = "swm-role-sticky"
		workerReq := swarm.RemoteHostProfileRequest{
			SwarmID:         swarmID,
			TaskKind:        TaskKindLLMWorker,
			PlacementPolicy: PlacementPolicyPreferMesh,
			PreferredRole:   "worker",
			ModelFamily:     "google",
			ModelBucket:     "gem-flash",
			RepoFP:          "fp-repo-1",
			Now:             now,
		}
		w1 := fed.SelectHostForTaskProfile(workerReq)
		check(t, !w1.Local && w1.Peer == workerPeer && !w1.RetainedSticky && !w1.Switched, "w1=%+v", w1)

		// Within 45s ScoreHostSwitchCooldown, drop workerPeer CPU idle so altPeer wins raw score by >150 margin,
		// ensuring the worker sticky cooldown is actively engaged.
		t10 := now.Add(10 * time.Second)
		fed.mu.Lock()
		fed.circuits[workerPeer].capacity.CPUIdlePct = 10
		fed.circuits[altPeer].capacity.CPUIdlePct = 95
		fed.circuits[workerPeer].capacity.UpdatedAt = t10
		fed.circuits[altPeer].capacity.UpdatedAt = t10
		fed.circuits[verifierPeer].capacity.UpdatedAt = t10
		fed.mu.Unlock()

		// Same-swarm verifier_farm task at +10s must NOT be trapped on workerPeer by worker cooldown.
		verReq := swarm.RemoteHostProfileRequest{
			SwarmID:         swarmID,
			TaskKind:        TaskKindVerifier,
			PlacementPolicy: PlacementPolicyPreferMesh,
			PreferredRole:   "verifier_farm",
			ModelFamily:     "anthropic",
			RepoFP:          "fp-repo-1",
			Now:             t10,
		}
		v1 := fed.SelectHostForTaskProfile(verReq)
		check(t, !v1.Local && v1.Peer == verifierPeer && !v1.RetainedSticky && !v1.Switched && v1.Reason == "selected_remote_peer",
			"verifier_farm should immediately select verifierPeer instead of workerPeer during worker cooldown: %+v", v1)

		// Another worker task at +15s in the same swarm still sticks to workerPeer under cooldown.
		t15 := now.Add(15 * time.Second)
		workerReq.Now = t15
		w2 := fed.SelectHostForTaskProfile(workerReq)
		check(t, !w2.Local && w2.Peer == workerPeer && w2.RetainedSticky && !w2.Switched && w2.Reason == "retained_sticky_remote_peer",
			"worker task within 45s cooldown should still stick to workerPeer: %+v", w2)

		// Verify PreferredRole normalization in stickyAffinityKey ("  Verifier_Farm  " hits "verifier_farm" sticky state).
		t20 := now.Add(20 * time.Second)
		fed.mu.Lock()
		fed.circuits[workerPeer].capacity.CPUIdlePct = 95
		fed.circuits[verifierPeer].capacity.CPUIdlePct = 50
		fed.circuits[workerPeer].capacity.UpdatedAt = t20
		fed.circuits[altPeer].capacity.UpdatedAt = t20
		fed.circuits[verifierPeer].capacity.UpdatedAt = t20
		fed.mu.Unlock()
		verReq.PreferredRole = "  Verifier_Farm  "
		verReq.Now = t20
		v2 := fed.SelectHostForTaskProfile(verReq)
		check(t, !v2.Local && v2.Peer == verifierPeer && v2.RetainedSticky && !v2.Switched && v2.Reason == "retained_sticky_remote_peer",
			"normalized PreferredRole should hit verifier_farm sticky record: %+v", v2)
	})

	t.Run("SameSwarmWorkerAndVerifierEndToEnd", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		e2eSelf := syntheticPeerNumber(314)
		e2eWorker := syntheticPeerNumber(315)
		e2eVerifier := syntheticPeerNumber(316)

		mgr := newTestSwarmMgr(t, nil)
		cl, _ := startFakeHandsetWithOpts(t, e2eSelf, peerContacts("worker-host", e2eWorker, "vf-host", e2eVerifier), ClientOptions{})
		bridge := startTestBridge(t, cl, nil, "", mgr, FederationOptions{
			SelfNumber:        e2eSelf,
			AllowedWorkersRaw: e2eWorker + "," + e2eVerifier,
		})
		seedAutoRoutingCircuit(bridge.Federation, e2eWorker, strings.Repeat("d", 64), HostCapacity{
			FreeSlots: 24, RoleHint: "worker", FamilyQuotaPct: map[string]int{"google": 90, "anthropic": 60}, AcceptsSelf: true, UpdatedAt: time.Now().UTC(),
		})
		seedAutoRoutingCircuit(bridge.Federation, e2eVerifier, strings.Repeat("e", 64), HostCapacity{
			FreeSlots: 24, RoleHint: "verifier_farm", FamilyQuotaPct: map[string]int{"google": 90, "anthropic": 90}, AcceptsSelf: true, UpdatedAt: time.Now().UTC(),
		})
		bridge.Federation.mu.Lock()
		bridge.Federation.circuits[e2eWorker].peerAcceptsSelfKnown, bridge.Federation.circuits[e2eWorker].peerAcceptsSelf = true, true
		bridge.Federation.circuits[e2eVerifier].peerAcceptsSelfKnown, bridge.Federation.circuits[e2eVerifier].peerAcceptsSelf = true, true
		bridge.Federation.mu.Unlock()

		const coordConv = "conv-e2e-same-swarm-sticky"
		snap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title:             "Same Swarm Sticky Role Isolation",
			GoalPurpose:       "Verify same-swarm worker and verifier route to distinct role peers",
			CoordinatorConvID: coordConv,
			PlacementPolicy:   swarm.PlacementPolicyPreferMesh,
		})
		must(t, err)
		w, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         "w-same-swarm",
			Role:         swarm.RoleWorker,
			Model:        "flash-next",
			Transport:    swarm.TransportAuto,
			Brief:        "remote worker",
		})
		check(t, err == nil && w.Transport == swarm.TransportComlink && w.ComlinkPeer == e2eWorker, "worker=%+v err=%v", w, err)

		v, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         "v-same-swarm",
			Role:         swarm.RoleVerifier,
			Model:        "opus-high",
			Transport:    swarm.TransportComlink,
			ComlinkPeer:  "auto",
			StartParked:  true,
			Brief:        "remote verifier",
		})
		check(t, err == nil && v.Transport == swarm.TransportComlink && v.ComlinkPeer == e2eVerifier, "verifier=%+v err=%v", v, err)
	})
}

func TestModeAAdapters_CancelRemoteTaskAndInboundCancellation(t *testing.T) {
	t.Run("EndToEndWorkerTaskCancelViaWire", func(t *testing.T) {
		if _, err := exec.LookPath("git"); err != nil {
			t.Skip("git binary required")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		_, parentRepo, workerRepo, _ := setupClonedTestRepos(t, "origin", true, 1)
		rig := setupThreePeerInboundRig(t, schema.PermissionPolicyYOLO, schema.PermissionPolicyYOLO)
		rig.workerHandler.opts.DefaultGitDir = workerRepo
		rig.workerLS.blockUntilCancel = true

		sw, err := rig.parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title:             "Cancel Worker E2E",
			GoalPurpose:       "Verify OpTaskCancel stops remote cascade & cleans worktree",
			CoordinatorConvID: "conv-coord-cancel-1",
			WorkspaceURIs:     []string{"file://" + parentRepo},
		})
		must(t, err)
		mem, err := rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID:      sw.SwarmID,
			CallerConvID: "conv-coord-cancel-1",
			Name:         "w-remote",
			Role:         swarm.RoleWorker,
			Transport:    swarm.TransportComlink,
			ComlinkPeer:  "worker-host",
			Brief:        "Run long build",
		})
		must(t, err)
		rig.waitPeerOnline(t, rig.workerNum, rig.workerBridge)
		_, err = rig.parentMgr.CreateTask(swarm.CreateTaskRequest{
			SwarmID:            sw.SwarmID,
			CallerConvID:       "conv-coord-cancel-1",
			Name:               "t_cancel_worker",
			Purpose:            "Long build",
			AcceptanceCriteria: "done",
			OwnedPaths:         []string{"pkg/a.go"},
		})
		must(t, err)
		_, err = rig.parentMgr.ClaimTask(swarm.ClaimTaskRequest{
			SwarmID:      sw.SwarmID,
			CallerConvID: "conv-coord-cancel-1",
			TaskName:     "t_cancel_worker",
			Assignee:     mem.Name,
		})
		must(t, err)

		var cascadeID string
		select {
		case cascadeID = <-rig.workerLS.waitEnterCh:
		case <-ctx.Done():
			t.Fatal("timed out waiting for inbound worker to enter WaitForConversationFullyIdle")
		}

		// Verify isolated remote worktree was created before cancellation.
		wtDir := filepath.Join(rig.workerHandler.remoteWorktreesBaseDir(), sanitizeIDToken(sw.SwarmID))
		entries, err := os.ReadDir(wtDir)
		check(t, err == nil && len(entries) > 0, "expected active remote worktree under %s (err=%v)", wtDir, err)

		// Cancel without explicit Peer to exercise active member/dispatch peer resolution.
		err = rig.parentBridge.Federation.CancelRemoteTask(ctx, swarm.RemoteTaskCancelRequest{
			SwarmID:    sw.SwarmID,
			MemberName: mem.Name,
			TaskName:   "t_cancel_worker",
			Generation: 1,
			ConvID:     mem.ConversationID,
			Reason:     "coordinator_canceled_task",
		})
		must(t, err)

		select {
		case gotCID := <-rig.workerLS.cancelCh:
			check(t, gotCID == cascadeID, "canceled cascade=%q want %q", gotCID, cascadeID)
		case <-ctx.Done():
			t.Fatal("timed out waiting for workerLS.CancelCascadeInvocation")
		}
		select {
		case exitedCID := <-rig.workerLS.waitExitCh:
			check(t, exitedCID == cascadeID, "exited cascade=%q want %q", exitedCID, cascadeID)
		case <-ctx.Done():
			t.Fatal("timed out waiting for WaitForConversationFullyIdle exit")
		}

		waitUntil(t, 5*time.Second, "inbound worker exec drained and worktree removed", func() bool {
			rig.workerHandler.mu.Lock()
			inFlight := len(rig.workerHandler.inFlightExecs)
			runs := len(rig.workerHandler.activeRuns)
			wts := len(rig.workerHandler.activeWorktrees)
			rig.workerHandler.mu.Unlock()
			return inFlight == 0 && runs == 0 && wts == 0
		})
		check(t, rig.countWireOps(rig.parentNum, rig.workerNum, OpTaskCancel) == 1, "expected 1 OpTaskCancel on wire")
		check(t, rig.countWireOps(rig.workerNum, rig.parentNum, OpWorkReport) == 0, "canceled worker must not emit spurious OpWorkReport")
	})

	t.Run("EndToEndReviewCancelBlockFastSupersede", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		rig := setupThreePeerInboundRig(t, schema.PermissionPolicyYOLO, schema.PermissionPolicyBoundedResearch)
		rig.verifierLS.blockUntilCancel = true

		sw, err := rig.parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title:             "Cancel Verifier E2E",
			GoalPurpose:       "Verify block_fast cancel stops remote verifier",
			CoordinatorConvID: "conv-coord-cancel-rev",
		})
		must(t, err)
		rv, err := rig.parentMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID:      sw.SwarmID,
			CallerConvID: "conv-coord-cancel-rev",
			Name:         "v-remote",
			Role:         swarm.RoleVerifier,
			Transport:    swarm.TransportComlink,
			ComlinkPeer:  "verifier-host",
			StartParked:  true,
			Brief:        "Independent witness",
		})
		must(t, err)
		rig.waitPeerOnline(t, rig.verNum, rig.verifierBridge)
		task := &swarm.TaskRecord{
			Name:               "t_rev_cancel",
			TaskID:             "task-rev-cancel",
			Generation:         2,
			Purpose:            "Review artifact",
			AcceptanceCriteria: "All verified",
		}
		must(t, rig.parentBridge.Federation.DispatchRemoteReview(ctx, sw.SwarmID, rv, task, "sha256:abc", []byte("artifact body")))

		var cascadeID string
		select {
		case cascadeID = <-rig.verifierLS.waitEnterCh:
		case <-ctx.Done():
			t.Fatal("timed out waiting for inbound verifier to enter WaitForConversationFullyIdle")
		}

		must(t, rig.parentBridge.Federation.CancelRemoteTask(ctx, swarm.RemoteTaskCancelRequest{
			SwarmID:    sw.SwarmID,
			Peer:       rig.verNum,
			MemberName: rv.Name,
			TaskName:   task.Name,
			Generation: 2,
			ConvID:     rv.ConversationID,
			Dissenter:  "v1-local",
			Reason:     "block_fast_superseded_by:@v1-local",
		}))

		select {
		case gotCID := <-rig.verifierLS.cancelCh:
			check(t, gotCID == cascadeID, "canceled verifier cascade=%q want %q", gotCID, cascadeID)
		case <-ctx.Done():
			t.Fatal("timed out waiting for verifierLS.CancelCascadeInvocation")
		}

		waitUntil(t, 5*time.Second, "inbound verifier exec drained", func() bool {
			rig.verifierHandler.mu.Lock()
			inFlight := len(rig.verifierHandler.inFlightExecs)
			runs := len(rig.verifierHandler.activeRuns)
			rig.verifierHandler.mu.Unlock()
			return inFlight == 0 && runs == 0
		})
		check(t, rig.countWireOps(rig.parentNum, rig.verNum, OpTaskCancel) == 1, "expected 1 OpTaskCancel to verifier")
		check(t, rig.countWireOps(rig.verNum, rig.parentNum, OpWitnessReview) == 0, "canceled verifier must not emit spurious OpWitnessReview")

		// Verify serialized wire payload carries full cancel metadata.
		rig.wireMu.Lock()
		var cancelMsg remoteOpMessage
		foundWire := false
		for _, wf := range rig.wireFrames {
			if wf.from == rig.parentNum && wf.to == rig.verNum {
				var op remoteOpMessage
				if json.Unmarshal([]byte(wf.text), &op) == nil && op.NectereOp == OpTaskCancel {
					cancelMsg = op
					foundWire = true
				}
			}
		}
		rig.wireMu.Unlock()
		check(t, foundWire && cancelMsg.SwarmID == sw.SwarmID && cancelMsg.MemberName == "v-remote" &&
			cancelMsg.TaskName == task.Name && cancelMsg.Generation == 2 &&
			cancelMsg.Dissenter == "v1-local" && cancelMsg.Reason == "block_fast_superseded_by:@v1-local",
			"unexpected wire OpTaskCancel payload: %+v", cancelMsg)
	})

	t.Run("FailClosedUnauthorizedParent_StaleGeneration_AndQueuedExecSem", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		t.Setenv("NECTERE_MAX_LOCAL_ACTIVE", "1")
		workerLS := newInboundRunnerMockLS("sec")
		workerLS.blockUntilCancel = true
		workerMgr := newTestSwarmMgr(t, nil)

		parentA := testPeerNum("parenta0", "a")
		parentB := testPeerNum("parentb0", "b")
		roguePeer := testPeerNum("rogue000", "r")
		workerOnlyPeer := testPeerNum("workonl0", "w")
		selfNum := testPeerNum("self0000", "s")

		_, parentAPub := mustID(t)
		_, parentBPub := mustID(t)
		_, wrongPub := mustID(t)

		fed := newTestFedBridge(t, nil, workerMgr, FederationOptions{
			SelfNumber:        selfNum,
			AllowedParentsRaw: fmt.Sprintf("%s=%s,%s=%s", parentA, parentAPub.ID(), parentB, parentBPub.ID()),
			AllowedWorkersRaw: workerOnlyPeer,
		})
		dh, err := NewInboundDaemonHandler(workerMgr, fed, InboundDaemonOptions{
			DataDir:                t.TempDir(),
			LS:                     workerLS,
			PermissionPolicy:       schema.PermissionPolicyYOLO,
			TaskTimeout:            10 * time.Second,
			WaitPollInterval:       5 * time.Millisecond,
			CompletionPollInterval: -1,
		})
		must(t, err)
		defer dh.Close()
		fed.SetInboundHooks(dh.FederationHooks())

		seedAutoRoutingCircuit(fed, parentA, strings.Repeat("a", 64), HostCapacity{UpdatedAt: time.Now().UTC()})
		seedAutoRoutingCircuit(fed, parentB, strings.Repeat("b", 64), HostCapacity{UpdatedAt: time.Now().UTC()})
		seedAutoRoutingCircuit(fed, workerOnlyPeer, strings.Repeat("w", 64), HostCapacity{UpdatedAt: time.Now().UTC()})
		fed.mu.Lock()
		fed.circuits[parentA].peerPubID = parentAPub.ID()
		fed.circuits[parentB].peerPubID = parentBPub.ID()
		fed.mu.Unlock()

		// Start gen=2 task from parentA (occupies execSem capacity=1).
		metaA := InboundMessageContext{PeerNumber: parentA, PeerPubID: parentAPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: "disp-gen2"}
		must(t, dh.HandleTaskDispatch(ctx, metaA, withTestDispatchGuide(remoteOpMessage{
			NectereOp:  OpTaskDispatch,
			SwarmID:    "swm-sec",
			MemberName: "w1",
			TaskName:   "t_sec",
			Generation: 2,
			ReadOnly:   true,
		}, false)))
		var runningCID string
		select {
		case runningCID = <-workerLS.waitEnterCh:
		case <-ctx.Done():
			t.Fatal("timed out waiting for gen2 task start")
		}

		// Queue a second task from parentB behind execSem.
		metaB := InboundMessageContext{PeerNumber: parentB, PeerPubID: parentBPub.ID(), ProtoVersion: ComlinkProtoV2, MsgID: "disp-queued"}
		must(t, dh.HandleTaskDispatch(ctx, metaB, withTestDispatchGuide(remoteOpMessage{
			NectereOp:  OpTaskDispatch,
			SwarmID:    "swm-sec-b",
			MemberName: "w2",
			TaskName:   "t_queued",
			Generation: 1,
			ReadOnly:   true,
		}, false)))

		// 1. Rogue peer direct HandleTaskCancel -> ErrPeerNotAllowed.
		errRogue := dh.HandleTaskCancel(ctx, InboundMessageContext{PeerNumber: roguePeer, ProtoVersion: ComlinkProtoV2}, remoteOpMessage{
			NectereOp: OpTaskCancel, SwarmID: "swm-sec", MemberName: "w1", TaskName: "t_sec", Generation: 2,
		})
		check(t, errors.Is(errRogue, ErrPeerNotAllowed), "expected ErrPeerNotAllowed for rogue peer, got %v", errRogue)

		// 2. Worker-only peer (AllowedWorkers without AllowedParents) -> ErrPeerNotAllowed.
		errWorkerOnly := dh.HandleTaskCancel(ctx, InboundMessageContext{PeerNumber: workerOnlyPeer, ProtoVersion: ComlinkProtoV2}, remoteOpMessage{
			NectereOp: OpTaskCancel, SwarmID: "swm-sec", MemberName: "w1", TaskName: "t_sec", Generation: 2,
		})
		check(t, errors.Is(errWorkerOnly, ErrPeerNotAllowed), "expected ErrPeerNotAllowed for worker-only peer, got %v", errWorkerOnly)

		// 3. Key pin mismatch -> ErrPeerNotAllowed.
		errBadPin := dh.HandleTaskCancel(ctx, InboundMessageContext{PeerNumber: parentA, PeerPubID: wrongPub.ID(), ProtoVersion: ComlinkProtoV2}, remoteOpMessage{
			NectereOp: OpTaskCancel, SwarmID: "swm-sec", MemberName: "w1", TaskName: "t_sec", Generation: 2,
		})
		check(t, errors.Is(errBadPin, ErrPeerNotAllowed), "expected ErrPeerNotAllowed for bad pubkey pin, got %v", errBadPin)

		// 4. Wire injection through handleInboundParentOp from worker-only peer must be ignored fail-closed.
		fed.handleInboundParentOp(ctx, workerOnlyPeer, strings.Repeat("w", 64), remoteOpMessage{
			NectereOp: OpTaskCancel, ProtoVersion: ComlinkProtoV2, MsgID: "wire-unauth-cancel",
			SwarmID: "swm-sec", MemberName: "w1", TaskName: "t_sec", Generation: 2,
		})

		// 5. Cross-parent isolation: parentB cannot cancel parentA's task.
		must(t, dh.HandleTaskCancel(ctx, metaB, remoteOpMessage{
			NectereOp: OpTaskCancel, SwarmID: "swm-sec", MemberName: "w1", TaskName: "t_sec", Generation: 2,
		}))

		// 6. Stale generation cancel (gen=1) from parentA must NOT cancel active gen=2 run.
		must(t, dh.HandleTaskCancel(ctx, metaA, remoteOpMessage{
			NectereOp: OpTaskCancel, SwarmID: "swm-sec", MemberName: "w1", TaskName: "t_sec", Generation: 1,
		}))

		check(t, len(workerLS.cancelList()) == 0, "unauthorized/cross-parent/stale cancels must not cancel gen2 cascade: %v", workerLS.cancelList())

		// 7. Cancel queued task from parentB while still blocked on execSem -> drains cleanly without StartCascade.
		must(t, dh.HandleTaskCancel(ctx, metaB, remoteOpMessage{
			NectereOp: OpTaskCancel, SwarmID: "swm-sec-b", MemberName: "w2", TaskName: "t_queued", Generation: 1,
		}))
		waitUntil(t, 2*time.Second, "queued parentB task drained before StartCascade", func() bool {
			dh.mu.Lock()
			_, queuedStillActive := dh.inFlightExecs[inboundExecKey{
				peerNumber: parentB, swarmID: "swm-sec-b", memberName: "w2", taskName: "t_queued", generation: 1, opKind: OpTaskDispatch,
			}]
			dh.mu.Unlock()
			return !queuedStillActive
		})
		check(t, workerLS.startCount() == 1, "queued canceled task must not start a cascade (starts=%d)", workerLS.startCount())

		// 8. Authorized parentA cancel via handleInboundParentOp with matching generation=2 cancels gen2 cascade.
		fed.handleInboundParentOp(ctx, parentA, strings.Repeat("a", 64), remoteOpMessage{
			NectereOp: OpTaskCancel, ProtoVersion: ComlinkProtoV2, MsgID: "wire-auth-cancel-gen2",
			SwarmID: "swm-sec", MemberName: "w1", TaskName: "t_sec", Generation: 2,
		})
		select {
		case gotCID := <-workerLS.cancelCh:
			check(t, gotCID == runningCID, "expected runningCID=%q canceled, got %q", runningCID, gotCID)
		case <-ctx.Done():
			t.Fatal("timed out waiting for authorized gen2 cancel")
		}
	})

	t.Run("UnavailablePeerOrCallNoOp", func(t *testing.T) {
		ctx := context.Background()
		var nilFed *FederationBridge
		must(t, nilFed.CancelRemoteTask(ctx, swarm.RemoteTaskCancelRequest{SwarmID: "s", MemberName: "w", TaskName: "t"}))

		selfNum := syntheticPeerNumber(320)
		offlinePeer := syntheticPeerNumber(321)
		cl, _ := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
		fed := newTestFedBridge(t, cl, nil, FederationOptions{SelfNumber: selfNum})
		seedCircuitState(fed, offlinePeer, "", CircuitReconnecting, ComlinkProtoV2, true, HostCapacity{})

		must(t, fed.CancelRemoteTask(ctx, swarm.RemoteTaskCancelRequest{
			SwarmID: "swm-noop", Peer: offlinePeer, MemberName: "w1", TaskName: "t1", Generation: 1,
		}))
		must(t, fed.CancelRemoteTask(ctx, swarm.RemoteTaskCancelRequest{
			SwarmID: "swm-noop", Peer: syntheticPeerNumber(399), MemberName: "w1", TaskName: "t1", Generation: 1,
		}))
		must(t, fed.CancelRemoteTask(ctx, swarm.RemoteTaskCancelRequest{
			SwarmID: "swm-noop", MemberName: "unregistered", TaskName: "t1", Generation: 1,
		}))

		fed.Close()
		must(t, fed.CancelRemoteTask(ctx, swarm.RemoteTaskCancelRequest{
			SwarmID: "swm-noop", Peer: offlinePeer, MemberName: "w1", TaskName: "t1",
		}))
	})

	t.Run("CancelViaActiveDispatchesAndConvIDFallback", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		selfNum := syntheticPeerNumber(330)
		workerPeer := syntheticPeerNumber(331)
		cl, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
		fed := newTestFedBridge(t, cl, nil, FederationOptions{SelfNumber: selfNum})
		seedAutoRoutingCircuit(fed, workerPeer, strings.Repeat("d", 64), HostCapacity{UpdatedAt: time.Now().UTC()})

		fed.mu.Lock()
		fed.operations.recordDispatch(RemoteDispatchRecord{
			SwarmID:    "swm-disp",
			MemberName: "w-disp",
			TaskName:   "t_disp",
			Generation: 3,
			PeerNumber: workerPeer,
		})
		fed.mu.Unlock()

		// Omit Peer, SwarmID, and MemberName; resolve via ConvID + activeDispatches.
		must(t, fed.CancelRemoteTask(ctx, swarm.RemoteTaskCancelRequest{
			TaskName:   "t_disp",
			Generation: 3,
			ConvID:     "comlink:swm-disp:w-disp",
			Reason:     "watchdog_remote_lease_expired",
		}))

		select {
		case rec := <-srv.sayCh:
			var op remoteOpMessage
			must(t, json.Unmarshal([]byte(rec.Text), &op))
			check(t, op.NectereOp == OpTaskCancel && op.SwarmID == "swm-disp" && op.MemberName == "w-disp" &&
				op.TaskName == "t_disp" && op.Generation == 3 && op.Reason == "watchdog_remote_lease_expired",
				"unexpected wire OpTaskCancel from ConvID+activeDispatches lookup: %+v", op)
		case <-ctx.Done():
			t.Fatal("timed out waiting for OpTaskCancel on fake handset")
		}
	})
}
