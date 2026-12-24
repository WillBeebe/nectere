package comlinkbridge

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/compute"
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

	// SelectHostForTaskProfile forwards PeerStandingDeltas from swarm.RemoteHostProfileRequest into ScoreHost.
	// peers[0] beats peers[1] by +30 on CPUIdlePct (95 vs 85 -> 30 pts), so penalizing peers[0] by -100 promotes peers[1].
	selStanding := fed.SelectHostForTaskProfile(swarm.RemoteHostProfileRequest{
		SwarmID:         "swm-rank-standing",
		TaskKind:        TaskKindVerifier,
		PlacementPolicy: PlacementPolicyAutoResource,
		PreferredRole:   "verifier_farm",
		ModelFamily:     "anthropic",
		ModelBucket:     "anthropic-3p",
		PeerStandingDeltas: map[string]int64{
			peers[0]: -100,
			peers[1]: +50,
		},
		Now: now,
	})
	check(t, !selStanding.Local && selStanding.Peer == peers[1],
		"expected standing delta forwarded through SelectHostForTaskProfile to promote peers[1], got %+v", selStanding)

	// SelectHostForTaskProfile forwards RequireComputeQuote fail-closed gating cleanly.
	selQuoteFail := fed.SelectHostForTaskProfile(swarm.RemoteHostProfileRequest{
		SwarmID:             "swm-rank-quote-fail",
		TaskKind:            TaskKindLLMWorker,
		PlacementPolicy:     PlacementPolicyMeshOnly,
		RequireComputeQuote: true,
		Now:                 now,
	})
	check(t, selQuoteFail.FailClosedError != "" && strings.Contains(selQuoteFail.FailClosedError, "missing_compute_quote"),
		"expected RequireComputeQuote forwarded through SelectHostForTaskProfile to fail closed, got %+v", selQuoteFail)
}

func TestScoreHost_FidesPeerStandingDeltasSoftAdvisory(t *testing.T) {
	now := time.Date(2026, 12, 23, 20, 0, 0, 0, time.UTC)
	localCand := makeVerifierScoringCandidate("local", true, "general", now)
	peerA := syntheticPeerNumber(450)
	peerB := syntheticPeerNumber(451)
	candA := makeVerifierScoringCandidate(peerA, false, "worker", now)
	candB := makeVerifierScoringCandidate(peerB, false, "worker", now)

	// 1. Extreme standing deltas are clamped to [-150..+150] and re-rank equal peers softly.
	res := ScoreHost(localCand, []HostCandidate{candA, candB}, TaskProfile{
		TaskKind:        TaskKindLLMWorker,
		PlacementPolicy: PlacementPolicyMeshOnly,
		ModelFamily:     "anthropic",
		ModelBucket:     "anthropic-3p",
		PeerStandingDeltas: map[string]int64{
			peerA: -999, // must clamp to -150
			peerB: +999, // must clamp to +150
		},
		Now: now,
	})
	check(t, res.Winner != nil && res.Winner.PeerID == peerB && len(res.Ranked) == 2,
		"expected boosted peerB to win with both peers ranked, got winner=%+v ranked=%+v", res.Winner, res.Ranked)
	var scoreA, scoreB int64
	for _, c := range res.Ranked {
		if c.PeerID == peerA {
			scoreA = c.Score
		}
		if c.PeerID == peerB {
			scoreB = c.Score
		}
	}
	wantSpan := ScoreHostStandingDeltaMax - ScoreHostStandingDeltaMin
	check(t, scoreB-scoreA == wantSpan, "clamped standing delta span = %d, want %d (scoreA=%d scoreB=%d)",
		scoreB-scoreA, wantSpan, scoreA, scoreB)

	// 2. Standing penalty is strictly advisory: NEVER blocks mesh_only when only a penalized peer exists.
	resMeshOnly := ScoreHost(localCand, []HostCandidate{candA}, TaskProfile{
		TaskKind:        TaskKindLLMWorker,
		PlacementPolicy: PlacementPolicyMeshOnly,
		ModelFamily:     "anthropic",
		ModelBucket:     "anthropic-3p",
		PeerStandingDeltas: map[string]int64{
			peerA: -500,
		},
		Now: now,
	})
	check(t, resMeshOnly.Winner != nil && resMeshOnly.Winner.PeerID == peerA && resMeshOnly.FailClosedError == "",
		"standing penalty must never block mesh_only, got %+v", resMeshOnly)

	// 3. Standing bonus NEVER overrides hard selectors (RequiredHostKind).
	candA.Capacity.HostKinds = []string{"mac"}
	candB.Capacity.HostKinds = []string{"linux"}
	resHard := ScoreHost(localCand, []HostCandidate{candA, candB}, TaskProfile{
		TaskKind:         TaskKindLLMWorker,
		PlacementPolicy:  PlacementPolicyMeshOnly,
		RequiredHostKind: "mac",
		ModelFamily:      "anthropic",
		ModelBucket:      "anthropic-3p",
		PeerStandingDeltas: map[string]int64{
			peerA: -150,
			peerB: +150,
		},
		Now: now,
	})
	check(t, resHard.Winner != nil && resHard.Winner.PeerID == peerA,
		"standing bonus must never override RequiredHostKind, got %+v", resHard)
	check(t, slices.ContainsFunc(resHard.Rejected, func(r RejectedHostCandidate) bool {
		return r.PeerID == peerB && r.Reason == "host_kind_mismatch"
	}), "expected peerB rejected by host_kind_mismatch, got %+v", resHard.Rejected)
}

func TestScoreHost_ComputeQuoteFailClosedHooks(t *testing.T) {
	now := time.Date(2026, 12, 23, 20, 5, 0, 0, time.UTC)
	localCand := makeVerifierScoringCandidate("local", true, "general", now)
	peerA := syntheticPeerNumber(460)
	peerB := syntheticPeerNumber(461)

	mkQuote := func(provider string, exp time.Time, charge int64) *compute.Quote {
		return &compute.Quote{
			Provider:   provider,
			FreeCPU:    4000,
			FreeMemory: 8192,
			Expires:    exp,
			Isolation:  compute.Cooperative,
			Profiles: []compute.ProfileQuote{{
				Name:      "go-test",
				MaxCharge: charge,
			}},
		}
	}

	// 1. Missing or expired ComputeQuote fails closed with missing_compute_quote when RequireComputeQuote=true.
	noQuote := makeVerifierScoringCandidate(peerA, false, "worker", now)
	expiredQuote := makeVerifierScoringCandidate(peerB, false, "worker", now)
	expiredQuote.Capacity.ComputeQuote = mkQuote(peerB, now.Add(-time.Second), 10)
	resMissing := ScoreHost(localCand, []HostCandidate{noQuote, expiredQuote}, TaskProfile{
		TaskKind:            TaskKindLLMWorker,
		PlacementPolicy:     PlacementPolicyMeshOnly,
		RequireComputeQuote: true,
		Now:                 now,
	})
	check(t, resMissing.Winner == nil && strings.Contains(resMissing.FailClosedError, "missing_compute_quote"),
		"expected fail-closed missing_compute_quote, got %+v", resMissing)

	// 2. Named ComputeProfile mismatch fails closed with missing_compute_quote.
	validA := makeVerifierScoringCandidate(peerA, false, "worker", now)
	validA.Capacity.ComputeQuote = mkQuote(peerA, now.Add(5*time.Minute), 50)
	resBadProf := ScoreHost(localCand, []HostCandidate{validA}, TaskProfile{
		TaskKind:                TaskKindLLMWorker,
		PlacementPolicy:         PlacementPolicyMeshOnly,
		ComputeProfile:          "gpu-train",
		ComputeCreditsRemaining: 100,
		Now:                     now,
	})
	check(t, resBadProf.Winner == nil && strings.Contains(resBadProf.FailClosedError, "missing_compute_quote"),
		"expected missing_compute_quote for absent profile, got %+v", resBadProf)

	// 3. Insufficient global or per-peer compute credits fails closed with insufficient_compute_credit.
	resLowGlobal := ScoreHost(localCand, []HostCandidate{validA}, TaskProfile{
		TaskKind:                TaskKindLLMWorker,
		PlacementPolicy:         PlacementPolicyMeshOnly,
		RequireComputeQuote:     true,
		ComputeProfile:          "go-test",
		ComputeCreditsRemaining: 25,
		Now:                     now,
	})
	check(t, resLowGlobal.Winner == nil && strings.Contains(resLowGlobal.FailClosedError, "insufficient_compute_credit"),
		"expected insufficient_compute_credit, got %+v", resLowGlobal)

	// 4. Per-peer credit override admits affordable peerA while rejecting unaffordable peerB.
	validB := makeVerifierScoringCandidate(peerB, false, "worker", now)
	validB.Capacity.ComputeQuote = mkQuote(peerB, now.Add(5*time.Minute), 80)
	resPeerCredits := ScoreHost(localCand, []HostCandidate{validA, validB}, TaskProfile{
		TaskKind:                TaskKindLLMWorker,
		PlacementPolicy:         PlacementPolicyMeshOnly,
		RequireComputeQuote:     true,
		ComputeProfile:          "go-test",
		ComputeCreditsRemaining: 0,
		PeerCredits: map[string]int64{
			peerA: 60, // >= 50 -> eligible
			peerB: 40, // < 80  -> insufficient_compute_credit
		},
		Now: now,
	})
	check(t, resPeerCredits.Winner != nil && resPeerCredits.Winner.PeerID == peerA,
		"expected peerA selected via PeerCredits, got %+v", resPeerCredits)
	check(t, slices.ContainsFunc(resPeerCredits.Rejected, func(r RejectedHostCandidate) bool {
		return r.PeerID == peerB && r.Reason == "insufficient_compute_credit"
	}), "expected peerB rejected with insufficient_compute_credit, got %+v", resPeerCredits.Rejected)

	// 5. Passive ComputeCreditsRemaining without RequireComputeQuote never rejects non-compute LLM peers lacking a quote,
	//    yet still rejects quoted peers whose MaxCharge exceeds available credits.
	resPassiveNoQuote := ScoreHost(localCand, []HostCandidate{noQuote}, TaskProfile{
		TaskKind:                TaskKindLLMWorker,
		PlacementPolicy:         PlacementPolicyMeshOnly,
		ComputeCreditsRemaining: 100,
		Now:                     now,
	})
	check(t, resPassiveNoQuote.Winner != nil && resPassiveNoQuote.Winner.PeerID == peerA,
		"non-compute peer without quote must remain eligible when RequireComputeQuote=false, got %+v", resPassiveNoQuote)

	resPassiveOverCharge := ScoreHost(localCand, []HostCandidate{validA}, TaskProfile{
		TaskKind:                TaskKindLLMWorker,
		PlacementPolicy:         PlacementPolicyMeshOnly,
		ComputeCreditsRemaining: 10, // < 50 MaxCharge
		Now:                     now,
	})
	check(t, resPassiveOverCharge.Winner == nil && strings.Contains(resPassiveOverCharge.FailClosedError, "insufficient_compute_credit"),
		"quoted peer exceeding passive ComputeCreditsRemaining must fail closed, got %+v", resPassiveOverCharge)
}

func makeHeavyScoringCandidate(peerID string, isLocal bool, cores, slots int, memGiB uint64, now time.Time) HostCandidate {
	cand := makeVerifierScoringCandidate(peerID, isLocal, "worker", now)
	cand.Capacity.HostLabel = "host-" + peerID
	if !isLocal && len(peerID) > 8 {
		cand.Capacity.HostLabel = fmt.Sprintf("peer-%dc-%s", cores, peerID[len(peerID)-4:])
	}
	cand.Capacity.CPUCores = cores
	cand.Capacity.MaxLocalWorkers = slots
	cand.Capacity.FreeSlots = slots
	cand.Capacity.MemTotalBytes = (memGiB + 16) << 30
	cand.Capacity.MemAvailBytes = memGiB << 30
	cand.Capacity.AvailableTools = []string{"go1.26", "cmd_exec"}
	cand.Capacity.SupportsGitRefRemote = true
	cand.Capacity.GoCacheWarm = true
	return cand
}

func TestScoreHost_HeavyComputeWeightedSoftAntiAffinity(t *testing.T) {
	now := time.Date(2026, 12, 24, 5, 0, 0, 0, time.UTC)
	localIdle := makeHeavyScoringCandidate("local", true, 16, 16, 32, now)

	t.Run("WeightedPenaltyScalesByCPUCoresAndNeverRejects", func(t *testing.T) {
		for _, tc := range []struct {
			cores       int
			activeTasks int
			wantDrop    int64
		}{
			{cores: 64, activeTasks: 1, wantDrop: 250},
			{cores: 64, activeTasks: 2, wantDrop: 500},
			{cores: 32, activeTasks: 1, wantDrop: 500},
			{cores: 16, activeTasks: 1, wantDrop: 1000},
			{cores: 0, activeTasks: 1, wantDrop: 16000}, // max(CPUCores, 1) == 1
		} {
			peerID := syntheticPeerNumber(510 + tc.cores + tc.activeTasks)
			cand := makeHeavyScoringCandidate(peerID, false, tc.cores, 32, 64, now)

			base := ScoreHost(localIdle, []HostCandidate{cand}, TaskProfile{
				TaskKind:        TaskKindBuildTest,
				HeavyCompute:    true,
				PlacementPolicy: PlacementPolicyMeshOnly,
				SpreadBatch:     true,
				Now:             now,
			})
			penalized := ScoreHost(localIdle, []HostCandidate{cand}, TaskProfile{
				TaskKind:        TaskKindBuildTest,
				HeavyCompute:    true,
				PlacementPolicy: PlacementPolicyMeshOnly,
				SpreadBatch:     true,
				AvoidPeerCounts: map[string]int{peerID: tc.activeTasks},
				Now:             now,
			})
			check(t, base.Winner != nil && base.Winner.PeerID == peerID,
				"cores=%d baseline failed: %+v", tc.cores, base)
			check(t, penalized.Winner != nil && penalized.Winner.PeerID == peerID && penalized.FailClosedError == "" &&
				!slices.ContainsFunc(penalized.Rejected, func(r RejectedHostCandidate) bool { return r.PeerID == peerID }),
				"cores=%d count=%d should still schedule with zero anti-affinity rejections, got %+v", tc.cores, tc.activeTasks, penalized)
			if gotDrop := base.Winner.Score - penalized.Winner.Score; gotDrop != tc.wantDrop {
				t.Fatalf("cores=%d count=%d penalty drop = %d, want %d (base=%d penalized=%d)",
					tc.cores, tc.activeTasks, gotDrop, tc.wantDrop, base.Winner.Score, penalized.Winner.Score)
			}
		}

		// Non-heavy tasks continue using flat ScoreHostAvoidPeerPenalty (200).
		lightPeer := syntheticPeerNumber(555)
		lightCand := makeVerifierScoringCandidate(lightPeer, false, "worker", now)
		lightBase := ScoreHost(localIdle, []HostCandidate{lightCand}, TaskProfile{
			TaskKind:        TaskKindVerifier,
			HeavyCompute:    false,
			PlacementPolicy: PlacementPolicyMeshOnly,
			ModelFamily:     "google",
			ModelBucket:     "gemini-pro",
			Now:             now,
		})
		lightPen := ScoreHost(localIdle, []HostCandidate{lightCand}, TaskProfile{
			TaskKind:        TaskKindVerifier,
			HeavyCompute:    false,
			PlacementPolicy: PlacementPolicyMeshOnly,
			ModelFamily:     "google",
			ModelBucket:     "gemini-pro",
			AvoidPeerCounts: map[string]int{lightPeer: 1},
			Now:             now,
		})
		check(t, lightBase.Winner != nil && lightPen.Winner != nil, "non-heavy base/pen missing")
		if gotDrop := lightBase.Winner.Score - lightPen.Winner.Score; gotDrop != ScoreHostAvoidPeerPenalty {
			t.Fatalf("non-heavy penalty drop = %d, want %d", gotDrop, ScoreHostAvoidPeerPenalty)
		}
	})

	t.Run("FourHeavyTasksSpread1111AcrossFourPeers", func(t *testing.T) {
		fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(560)})
		peers := make([]string, 4)
		for i := range peers {
			peers[i] = syntheticPeerNumber(561 + i)
			seedAutoRoutingCircuit(fed, peers[i], fmt.Sprintf("call-4u-%d", i), HostCapacity{
				HostLabel:            fmt.Sprintf("heavy-u-%d", i),
				RoleHint:             "worker",
				MaxLocalWorkers:      32,
				FreeSlots:            32,
				CPUCores:             64,
				CPUIdlePct:           96,
				MemTotalBytes:        128 << 30,
				MemAvailBytes:        96 << 30,
				DiskFreeBytes:        300 << 30,
				SupportsGitRefRemote: true,
				GoCacheWarm:          true,
				AvailableTools:       []string{"go1.26", "cmd_exec"},
				RTTMs:                20,
				AcceptsSelf:          true,
				UpdatedAt:            now,
			})
		}

		avoid := make(map[string]int, len(peers))
		for i := 0; i < 4; i++ {
			res := fed.SelectHostForProfile(TaskProfile{
				SwarmID:         "swm-heavy-4",
				TaskKind:        TaskKindBuildTest,
				HeavyCompute:    true,
				PlacementPolicy: PlacementPolicyMeshOnly,
				SpreadBatch:     true,
				AvoidPeerCounts: avoid,
				Now:             now,
			})
			check(t, res.Winner != nil && !res.Winner.IsLocal && res.FailClosedError == "",
				"task %d: unexpected result %+v", i, res)
			avoid[res.Winner.PeerID]++
		}
		for _, p := range peers {
			if avoid[p] != 1 {
				t.Fatalf("peer %s got %d/4 heavy tasks, want 1 (all=%v)", p, avoid[p], avoid)
			}
		}
	})

	t.Run("EightHeavyTasksSpreadCoreProportionally", func(t *testing.T) {
		specs := []struct {
			idx   int
			cores int
			slots int
			memGB uint64
			want  int
		}{
			{idx: 571, cores: 64, slots: 64, memGB: 64, want: 4},
			{idx: 572, cores: 32, slots: 32, memGB: 32, want: 2},
			{idx: 573, cores: 16, slots: 16, memGB: 16, want: 1},
			{idx: 574, cores: 16, slots: 16, memGB: 16, want: 1},
		}
		fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(570)})
		peerWant := make(map[string]int, len(specs))
		for _, sp := range specs {
			p := syntheticPeerNumber(sp.idx)
			peerWant[p] = sp.want
			seedAutoRoutingCircuit(fed, p, fmt.Sprintf("call-8c-%d", sp.idx), HostCapacity{
				HostLabel:            fmt.Sprintf("heavy-%dc-%d", sp.cores, sp.idx),
				RoleHint:             "worker",
				MaxLocalWorkers:      sp.slots,
				FreeSlots:            sp.slots,
				CPUCores:             sp.cores,
				CPUIdlePct:           95,
				MemTotalBytes:        (sp.memGB + 16) << 30,
				MemAvailBytes:        sp.memGB << 30,
				DiskFreeBytes:        300 << 30,
				SupportsGitRefRemote: true,
				GoCacheWarm:          true,
				AvailableTools:       []string{"go1.26", "cmd_exec"},
				RTTMs:                20,
				AcceptsSelf:          true,
				UpdatedAt:            now,
			})
		}

		avoid := make(map[string]int, len(specs))
		for i := 0; i < 8; i++ {
			res := fed.SelectHostForProfile(TaskProfile{
				SwarmID:         "swm-heavy-8-prop",
				TaskKind:        TaskKindBuildTest,
				HeavyCompute:    true,
				PlacementPolicy: PlacementPolicyMeshOnly,
				SpreadBatch:     true,
				AvoidPeerCounts: avoid,
				Now:             now,
			})
			check(t, res.Winner != nil && !res.Winner.IsLocal && res.FailClosedError == "",
				"task %d: unexpected result %+v", i, res)
			avoid[res.Winner.PeerID]++
		}
		for p, want := range peerWant {
			if avoid[p] != want {
				t.Fatalf("peer %s got %d/8 tasks, want %d (counts=%v)", p, avoid[p], want, avoid)
			}
		}
	})

	t.Run("SingleHealthyPeerFallbackSucceedsUnderHeavyAntiAffinity", func(t *testing.T) {
		onlyRemote := syntheticPeerNumber(581)
		fedRemote := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(580)})
		seedAutoRoutingCircuit(fedRemote, onlyRemote, "call-only-remote", HostCapacity{
			HostLabel:            "solo-heavy-peer",
			RoleHint:             "worker",
			MaxLocalWorkers:      16,
			FreeSlots:            16,
			CPUCores:             16,
			CPUIdlePct:           95,
			MemTotalBytes:        64 << 30,
			MemAvailBytes:        48 << 30,
			DiskFreeBytes:        200 << 30,
			SupportsGitRefRemote: true,
			AvailableTools:       []string{"go1.26", "cmd_exec"},
			AcceptsSelf:          true,
			UpdatedAt:            now,
		})
		resRemote := fedRemote.SelectHostForProfile(TaskProfile{
			SwarmID:         "swm-heavy-1peer-remote",
			TaskKind:        TaskKindBuildTest,
			HeavyCompute:    true,
			PlacementPolicy: PlacementPolicyMeshOnly,
			SpreadBatch:     true,
			AvoidPeerCounts: map[string]int{onlyRemote: 12},
			Now:             now,
		})
		check(t, resRemote.Winner != nil && resRemote.Winner.PeerID == onlyRemote &&
			resRemote.FailClosedError == "" &&
			!slices.ContainsFunc(resRemote.Rejected, func(r RejectedHostCandidate) bool { return r.PeerID == onlyRemote }),
			"expected 1-peer remote fallback to succeed despite heavy AvoidPeerCounts, got %+v", resRemote)

		// Also verify 1-peer local fallback succeeds when no remote peers exist under auto_resource.
		resLocal := ScoreHost(localIdle, nil, TaskProfile{
			SwarmID:         "swm-heavy-1peer-local",
			TaskKind:        TaskKindBuildTest,
			HeavyCompute:    true,
			PlacementPolicy: PlacementPolicyAutoResource,
			SpreadBatch:     true,
			AvoidPeerCounts: map[string]int{"local": 8},
			Now:             now,
		})
		check(t, resLocal.Winner != nil && resLocal.Winner.IsLocal &&
			resLocal.FailClosedError == "" && len(resLocal.Rejected) == 0,
			"expected 1-peer local fallback to succeed despite heavy AvoidPeerCounts, got %+v", resLocal)
	})
}
