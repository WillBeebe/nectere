package comlinkbridge

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func makeVerifierScoringCandidate(peerID string, isLocal bool, role string, now time.Time) HostCandidate {
	return HostCandidate{
		PeerID:              peerID,
		IsLocal:             isLocal,
		Online:              true,
		ProtoVersion:        ComlinkProtoV2,
		HelloVerified:       true,
		Allowed:             true,
		AcceptsSelfKnown:    !isLocal,
		SupportsAgreementV3: true,
		Capacity: HostCapacity{
			RoleHint:             role,
			MaxLocalWorkers:      16,
			FreeSlots:            16,
			CPUCores:             16,
			CPUIdlePct:           95,
			MemTotalBytes:        64 << 30,
			MemAvailBytes:        48 << 30,
			DiskFreeBytes:        200 << 30,
			InboundMax:           4,
			InboundActive:        0,
			AcceptsSelf:          true,
			FamilyQuotaPct:       map[string]int{"anthropic": 90, "google": 90},
			BucketQuotaPct:       map[string]int{"anthropic-3p": 90, "gemini-pro": 90},
			SupportsGitRefRemote: true,
			UpdatedAt:            now,
		},
	}
}

func TestScoreHost_VerifierFarmScoringAboveHealthyLocal(t *testing.T) {
	now := time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)
	localCand := makeVerifierScoringCandidate("local", true, "general", now)
	vfPeer := syntheticPeerNumber(410)
	vfCand := makeVerifierScoringCandidate(vfPeer, false, "verifier_farm", now)
	workerPeer := syntheticPeerNumber(411)
	workerCand := makeVerifierScoringCandidate(workerPeer, false, "worker", now)

	t.Run("VerifierTaskScoresVerifierFarmAboveHealthyLocal", func(t *testing.T) {
		res := ScoreHost(localCand, []HostCandidate{vfCand, workerCand}, TaskProfile{
			TaskKind:        TaskKindVerifier,
			PlacementPolicy: PlacementPolicyAutoResource,
			PreferredRole:   "verifier_farm",
			ModelFamily:     "anthropic",
			ModelBucket:     "anthropic-3p",
			Now:             now,
		})
		check(t, res.Winner != nil && !res.Winner.IsLocal && res.Winner.PeerID == vfPeer,
			"expected verifier_farm peer to beat healthy local (+350 vs +300), got winner=%+v ranked=%+v", res.Winner, res.Ranked)
		var vfScore, localScore, workerScore int64
		for _, c := range res.Ranked {
			switch c.PeerID {
			case vfPeer:
				vfScore = c.Score
			case "local":
				localScore = c.Score
			case workerPeer:
				workerScore = c.Score
			}
		}
		check(t, vfScore-localScore == ScoreHostVerifierFarmBonus-300,
			"expected verifier_farm - local delta = %d, got vf=%d local=%d (delta=%d)",
			ScoreHostVerifierFarmBonus-300, vfScore, localScore, vfScore-localScore)
		check(t, vfScore-workerScore == ScoreHostVerifierFarmBonus,
			"expected verifier_farm - worker delta = %d, got vf=%d worker=%d",
			ScoreHostVerifierFarmBonus, vfScore, workerScore)
	})

	t.Run("LocalOnlyPolicyExcludesVerifierFarm", func(t *testing.T) {
		res := ScoreHost(localCand, []HostCandidate{vfCand}, TaskProfile{
			TaskKind:        TaskKindVerifier,
			PlacementPolicy: PlacementPolicyLocalOnly,
			PreferredRole:   "verifier_farm",
			ModelFamily:     "anthropic",
			Now:             now,
		})
		check(t, res.Winner != nil && res.Winner.IsLocal, "expected local under local_only, got %+v", res.Winner)
		check(t, slices.ContainsFunc(res.Rejected, func(r RejectedHostCandidate) bool {
			return r.PeerID == vfPeer && r.Reason == "local_only_policy"
		}), "expected local_only_policy rejection, got %+v", res.Rejected)
	})

	t.Run("NonVerifierWorkerTaskDoesNotGetVerifierFarmBonus", func(t *testing.T) {
		res := ScoreHost(localCand, []HostCandidate{vfCand}, TaskProfile{
			TaskKind:        TaskKindLLMWorker,
			PlacementPolicy: PlacementPolicyAutoResource,
			PreferredRole:   "verifier_farm",
			ModelFamily:     "anthropic",
			Now:             now,
		})
		check(t, res.Winner != nil && res.Winner.IsLocal,
			"expected healthy local (+300) to beat +120 non-verifier PreferredRole match, got %+v", res.Winner)
	})

	t.Run("SoftAntiAffinityStillSplitsSecondVerifierOffSingleVerifierFarm", func(t *testing.T) {
		res := ScoreHost(localCand, []HostCandidate{vfCand}, TaskProfile{
			TaskKind:        TaskKindVerifier,
			PlacementPolicy: PlacementPolicyAutoResource,
			PreferredRole:   "verifier_farm",
			ModelFamily:     "anthropic",
			SpreadBatch:     true,
			AvoidPeerCounts: map[string]int{vfPeer: 1},
			Now:             now,
		})
		// vfPeer gets +350 - 200 = +150; healthy local gets +300 -> witness pair splits across hosts.
		check(t, res.Winner != nil && res.Winner.IsLocal,
			"expected second verifier to split to local via AvoidPeerCounts, got %+v", res.Winner)
	})
}

func TestScoreHost_VerifierFarmSaturationBounds(t *testing.T) {
	now := time.Date(2026, 12, 19, 3, 5, 0, 0, time.UTC)
	fullLocal := makeVerifierScoringCandidate("local", true, "general", now)
	fullLocal.Capacity.FreeSlots = 0
	fullLocal.Capacity.ActiveWorkers = 16

	vf1 := syntheticPeerNumber(420)
	vf2 := syntheticPeerNumber(421)

	t.Run("Pass2QueuesBelow2xAndRejectsAt2xBound", func(t *testing.T) {
		cand := makeVerifierScoringCandidate(vf1, false, "verifier_farm", now)
		cand.Capacity.MaxLocalWorkers = 4
		cand.Capacity.FreeSlots = 0
		cand.Capacity.ActiveWorkers = 4
		cand.Capacity.InboundMax = 4
		cand.Capacity.InboundActive = 7 // < 4*2 = 8

		resBelow := ScoreHost(fullLocal, []HostCandidate{cand}, TaskProfile{
			TaskKind:        TaskKindVerifier,
			PlacementPolicy: PlacementPolicyAutoResource,
			PreferredRole:   "verifier_farm",
			SpreadBatch:     true,
			Now:             now,
		})
		check(t, resBelow.Winner != nil && resBelow.Winner.PeerID == vf1,
			"expected verifier_farm at InboundActive=7 (<8) to be queued, got winner=%+v rejected=%+v",
			resBelow.Winner, resBelow.Rejected)

		cand.Capacity.InboundActive = 8 // == 4*2 -> saturated!
		resAtCap := ScoreHost(fullLocal, []HostCandidate{cand}, TaskProfile{
			TaskKind:        TaskKindVerifier,
			PlacementPolicy: PlacementPolicyAutoResource,
			PreferredRole:   "verifier_farm",
			SpreadBatch:     true,
			Now:             now,
		})
		check(t, resAtCap.Winner == nil && strings.Contains(resAtCap.FailClosedError, "inbound_queue_full"),
			"expected fail-closed inbound_queue_full at InboundActive=8 (2x InboundMax=4), got winner=%+v err=%q rejected=%+v",
			resAtCap.Winner, resAtCap.FailClosedError, resAtCap.Rejected)

		// Custom MaxQueueFactor=3 admits InboundActive=11 and rejects InboundActive=12.
		cand.Capacity.InboundActive = 11
		resCustomOK := ScoreHost(fullLocal, []HostCandidate{cand}, TaskProfile{
			TaskKind:        TaskKindVerifier,
			PlacementPolicy: PlacementPolicyMeshOnly,
			PreferredRole:   "verifier_farm",
			MaxQueueFactor:  3,
			Now:             now,
		})
		check(t, resCustomOK.Winner != nil && resCustomOK.Winner.PeerID == vf1,
			"expected MaxQueueFactor=3 to admit InboundActive=11, got %+v", resCustomOK)

		cand.Capacity.InboundActive = 12
		resCustomFull := ScoreHost(fullLocal, []HostCandidate{cand}, TaskProfile{
			TaskKind:        TaskKindVerifier,
			PlacementPolicy: PlacementPolicyMeshOnly,
			PreferredRole:   "verifier_farm",
			MaxQueueFactor:  3,
			Now:             now,
		})
		check(t, resCustomFull.Winner == nil && strings.Contains(resCustomFull.FailClosedError, "inbound_queue_full"),
			"expected MaxQueueFactor=3 to reject InboundActive=12, got %+v", resCustomFull)
	})

	t.Run("SaturatedVerifierFarmFailsOverToHealthySecondFarmOrLocalEvenWithFreeSlots", func(t *testing.T) {
		satVF := makeVerifierScoringCandidate(vf1, false, "verifier_farm", now)
		satVF.Capacity.FreeSlots = 8
		satVF.Capacity.InboundMax = 4
		satVF.Capacity.InboundActive = 8 // >= 2x InboundMax

		healthyVF := makeVerifierScoringCandidate(vf2, false, "verifier_farm", now)
		healthyVF.Capacity.MaxLocalWorkers = 16
		healthyVF.Capacity.FreeSlots = 16
		healthyVF.Capacity.InboundMax = 4
		healthyVF.Capacity.InboundActive = 2

		healthyLocal := makeVerifierScoringCandidate("local", true, "general", now)

		resPeer := ScoreHost(healthyLocal, []HostCandidate{satVF, healthyVF}, TaskProfile{
			TaskKind:        TaskKindVerifier,
			PlacementPolicy: PlacementPolicyAutoResource,
			PreferredRole:   "verifier_farm",
			SpreadBatch:     true,
			Now:             now,
		})
		check(t, resPeer.Winner != nil && resPeer.Winner.PeerID == vf2,
			"expected saturated vf1 to spill to healthy vf2, got winner=%+v rejected=%+v", resPeer.Winner, resPeer.Rejected)
		check(t, slices.ContainsFunc(resPeer.Rejected, func(r RejectedHostCandidate) bool {
			return r.PeerID == vf1 && r.Reason == "inbound_queue_full"
		}), "expected vf1 rejected with inbound_queue_full, got %+v", resPeer.Rejected)

		resLocal := ScoreHost(healthyLocal, []HostCandidate{satVF}, TaskProfile{
			TaskKind:        TaskKindVerifier,
			PlacementPolicy: PlacementPolicyAutoResource,
			PreferredRole:   "verifier_farm",
			SpreadBatch:     true,
			Now:             now,
		})
		check(t, resLocal.Winner != nil && resLocal.Winner.IsLocal,
			"expected saturated vf1 with no healthy sibling to fall back to healthy local, got %+v", resLocal.Winner)
	})

	t.Run("SpreadBatchWorkerAlsoBoundedBy2xInboundQueue", func(t *testing.T) {
		satWorker := makeVerifierScoringCandidate(vf1, false, "worker", now)
		satWorker.Capacity.FreeSlots = 0
		satWorker.Capacity.InboundMax = 4
		satWorker.Capacity.InboundActive = 8

		res := ScoreHost(fullLocal, []HostCandidate{satWorker}, TaskProfile{
			TaskKind:        TaskKindLLMWorker,
			PlacementPolicy: PlacementPolicyMeshOnly,
			SpreadBatch:     true,
			Now:             now,
		})
		check(t, res.Winner == nil && strings.Contains(res.FailClosedError, "inbound_queue_full"),
			"expected SpreadBatch worker to respect 2x inbound queue bound, got %+v", res)
	})

	t.Run("PeerSessionsVirtualSlotsEnforce2xBurstBoundBeforeNextHeartbeat", func(t *testing.T) {
		fed := newTestFedBridge(t, nil, nil, FederationOptions{
			SelfNumber: syntheticPeerNumber(425),
		})
		seedAutoRoutingCircuit(fed, vf1, "call-vf-burst", HostCapacity{
			RoleHint:        "verifier_farm",
			MaxLocalWorkers: 4,
			FreeSlots:       4,
			ActiveWorkers:   0,
			InboundMax:      4,
			InboundActive:   0,
			CPUCores:        16,
			CPUIdlePct:      95,
			MemTotalBytes:   64 << 30,
			MemAvailBytes:   48 << 30,
			DiskFreeBytes:   200 << 30,
			AcceptsSelf:     true,
			FamilyQuotaPct:  map[string]int{"anthropic": 90},
			UpdatedAt:       now,
		})

		for i := 0; i < 8; i++ {
			res := fed.SelectHostForProfile(TaskProfile{
				SwarmID:         "swm-vf-burst",
				TaskKind:        TaskKindVerifier,
				PlacementPolicy: PlacementPolicyMeshOnly,
				PreferredRole:   "verifier_farm",
				ModelFamily:     "anthropic",
				SpreadBatch:     true,
				ReserveSlotKey:  fmt.Sprintf("swm-vf-burst:v-%d", i),
				Now:             now,
			})
			check(t, res.Winner != nil && res.Winner.PeerID == vf1,
				"spawn %d (InboundActive=%d < 8) should succeed on vf1, got %+v", i, i, res)
		}

		// 9th burst spawn hits virtual InboundActive=8 == 2*InboundMax -> rejected fail-closed.
		res9 := fed.SelectHostForProfile(TaskProfile{
			SwarmID:         "swm-vf-burst",
			TaskKind:        TaskKindVerifier,
			PlacementPolicy: PlacementPolicyMeshOnly,
			PreferredRole:   "verifier_farm",
			ModelFamily:     "anthropic",
			SpreadBatch:     true,
			ReserveSlotKey:  "swm-vf-burst:v-8",
			Now:             now,
		})
		check(t, res9.Winner == nil && strings.Contains(res9.FailClosedError, "inbound_queue_full"),
			"9th burst spawn must fail closed with inbound_queue_full, got %+v", res9)
	})
}

func TestSelectHostForTaskProfile_Top3RankedPeers(t *testing.T) {
	now := time.Date(2026, 12, 19, 3, 10, 0, 0, time.UTC)
	fed := newTestFedBridge(t, nil, nil, FederationOptions{
		SelfNumber: syntheticPeerNumber(430),
		LocalCapacityFn: func() HostCapacity {
			return makeVerifierScoringCandidate("local", true, "general", now).Capacity
		},
	})

	peers := make([]string, 5)
	for i := range peers {
		peers[i] = syntheticPeerNumber(431 + i)
		capInfo := makeVerifierScoringCandidate(peers[i], false, "verifier_farm", now).Capacity
		// Distinct CPUIdlePct gives deterministic strict ordering: peers[0] > peers[1] > ... > peers[4].
		capInfo.CPUIdlePct = 95 - i*10
		seedAutoRoutingCircuit(fed, peers[i], fmt.Sprintf("call-rank-%d", i), capInfo)
	}

	sel := fed.SelectHostForTaskProfile(swarm.RemoteHostProfileRequest{
		SwarmID:         "swm-rank-top3",
		TaskKind:        TaskKindVerifier,
		PlacementPolicy: PlacementPolicyAutoResource,
		PreferredRole:   "verifier_farm",
		ModelFamily:     "anthropic",
		ModelBucket:     "anthropic-3p",
		SpreadBatch:     true,
		Now:             now,
	})
	check(t, !sel.Local && sel.Peer == peers[0], "expected peers[0] winner, got %+v", sel)
	wantTop3 := []string{peers[0], peers[1], peers[2]}
	check(t, slices.Equal(sel.RankedPeers, wantTop3), "RankedPeers=%v, want %v", sel.RankedPeers, wantTop3)

	// Sticky cooldown holding peers[1] as winner puts peers[1] first in RankedPeers followed by peers[0], peers[2].
	selSticky := fed.SelectHostForTaskProfile(swarm.RemoteHostProfileRequest{
		SwarmID:         "swm-rank-sticky",
		TaskKind:        TaskKindVerifier,
		PlacementPolicy: PlacementPolicyPreferMesh,
		PreferredRole:   "verifier_farm",
		ModelFamily:     "anthropic",
		ModelBucket:     "anthropic-3p",
		StickyPeer:      peers[1],
		Now:             now,
	})
	check(t, !selSticky.Local && selSticky.Peer == peers[1] && selSticky.RetainedSticky,
		"expected sticky winner peers[1], got %+v", selSticky)
	wantStickyTop3 := []string{peers[1], peers[0], peers[2]}
	check(t, slices.Equal(selSticky.RankedPeers, wantStickyTop3),
		"sticky RankedPeers=%v, want %v", selSticky.RankedPeers, wantStickyTop3)

	// When local wins (non-verifier worker task under auto_resource), RankedPeers still exposes top-3 remote peers.
	selLocal := fed.SelectHostForTaskProfile(swarm.RemoteHostProfileRequest{
		SwarmID:         "swm-rank-local",
		TaskKind:        TaskKindLLMWorker,
		PlacementPolicy: PlacementPolicyAutoResource,
		PreferredRole:   "worker",
		ModelFamily:     "anthropic",
		ModelBucket:     "anthropic-3p",
		Now:             now,
	})
	check(t, selLocal.Local && selLocal.Peer == "local", "expected local winner, got %+v", selLocal)
	check(t, slices.Equal(selLocal.RankedPeers, wantTop3), "local-win RankedPeers=%v, want %v", selLocal.RankedPeers, wantTop3)
}
