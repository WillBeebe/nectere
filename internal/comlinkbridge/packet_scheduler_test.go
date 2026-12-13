package comlinkbridge

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	mrand "math/rand/v2"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type simLinkProfile struct {
	rtt         time.Duration
	bytesPerSec float64 // 0 = unlimited concurrency bandwidth (propagation RTT only)
	dropPct     float64 // [0, 1] deterministic drop probability
	blackholed  bool
	invalidSig  bool
}

type simWireEvent struct {
	deliverAt  time.Time
	assignment PacketAssignment
	dropped    bool
	invalidSig bool
}

type simNetworkResult struct {
	elapsed          time.Duration
	verifiedByPeer   map[string]int
	verifiedByLane   map[string]map[int]int
	dispatchedByPeer map[string]int
	dispatchedByLane map[string]map[int]int
	totalSent        int
	totalDropped     int
	totalTimeouts    int
	cancelledDups    int
	throughputBPS    float64
	snapshot         SchedulerSnapshot
}

func runDeterministicNetworkSim(
	t *testing.T,
	sched *MultipathPacketScheduler,
	totalChunks int,
	chunkBytes int,
	profiles map[string]map[int]*simLinkProfile,
	onAckHook func(now time.Time, ackedCount int),
	seed uint64,
) simNetworkResult {
	t.Helper()

	rng := mrand.New(mrand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	baseTime := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	now := baseTime

	sched.EnqueueRange(0, totalChunks, chunkBytes)

	laneBusyUntil := make(map[string]map[int]time.Time)
	var events []simWireEvent

	res := simNetworkResult{
		verifiedByPeer:   make(map[string]int),
		verifiedByLane:   make(map[string]map[int]int),
		dispatchedByPeer: make(map[string]int),
		dispatchedByLane: make(map[string]map[int]int),
	}

	getProfile := func(peer string, lane int) *simLinkProfile {
		if m := profiles[peer]; m != nil {
			if p := m[lane]; p != nil {
				return p
			}
			if p := m[-1]; p != nil {
				return p
			}
		}
		return &simLinkProfile{rtt: 10 * time.Millisecond}
	}

	scheduleAssignments := func(cur time.Time) {
		batch := sched.NextAssignments(cur, 0)
		for _, a := range batch {
			res.totalSent++
			res.dispatchedByPeer[a.PeerID]++
			if res.dispatchedByLane[a.PeerID] == nil {
				res.dispatchedByLane[a.PeerID] = make(map[int]int)
			}
			res.dispatchedByLane[a.PeerID][a.Lane]++

			prof := getProfile(a.PeerID, a.Lane)
			if prof.blackholed {
				// Silent drop: never emits wire completion; recovered via 2x SRTT hedge + RTO timeout.
				res.totalDropped++
				continue
			}
			if prof.dropPct > 0 && rng.Float64() < prof.dropPct {
				res.totalDropped++
				continue
			}

			startAt := cur
			if prof.bytesPerSec > 0 {
				if laneBusyUntil[a.PeerID] == nil {
					laneBusyUntil[a.PeerID] = make(map[int]time.Time)
				}
				if busy := laneBusyUntil[a.PeerID][a.Lane]; busy.After(startAt) {
					startAt = busy
				}
				serDur := time.Duration(float64(a.SizeBytes) / prof.bytesPerSec * float64(time.Second))
				if serDur < time.Microsecond {
					serDur = time.Microsecond
				}
				laneBusyUntil[a.PeerID][a.Lane] = startAt.Add(serDur)
				startAt = startAt.Add(serDur)
			}

			deliverAt := startAt.Add(prof.rtt)
			events = append(events, simWireEvent{
				deliverAt:  deliverAt,
				assignment: a,
				invalidSig: prof.invalidSig,
			})
		}
		sort.Slice(events, func(i, j int) bool {
			if !events[i].deliverAt.Equal(events[j].deliverAt) {
				return events[i].deliverAt.Before(events[j].deliverAt)
			}
			return events[i].assignment.AttemptID < events[j].assignment.AttemptID
		})
	}

	scheduleAssignments(now)

	const maxSteps = 200000
	steps := 0
	for !sched.IsComplete() {
		steps++
		if steps > maxSteps {
			snap := sched.Snapshot()
			t.Fatalf("simulation exceeded %d steps: verified=%d/%d pending=%d inflight=%d",
				maxSteps, snap.VerifiedCount, totalChunks, snap.PendingCount, snap.InFlightAttempts)
		}

		// Determine next event timestamp: either earliest wire delivery or a periodic
		// scheduler tick (every 2ms) to allow 2x SRTT hedging & RTO timeouts to fire.
		nextTick := now.Add(2 * time.Millisecond)
		if len(events) > 0 && events[0].deliverAt.Before(nextTick) {
			nextTick = events[0].deliverAt
		}
		if nextTick.After(now) {
			now = nextTick
		}

		// Process all wire arrivals at or before now.
		for len(events) > 0 && !events[0].deliverAt.After(now) {
			ev := events[0]
			events = events[1:]
			if ev.invalidSig {
				sched.MarkInvalidSignature(ev.assignment.PeerID, ev.assignment.Lane, ev.assignment.AttemptID, now, "invalid ed25519 signature")
				continue
			}
			ackRes := sched.MarkAck(ev.assignment.AttemptID, now)
			res.cancelledDups += len(ackRes.CancelledDuplicates)
			if ackRes.Accepted {
				res.verifiedByPeer[ackRes.PeerID]++
				if res.verifiedByLane[ackRes.PeerID] == nil {
					res.verifiedByLane[ackRes.PeerID] = make(map[int]int)
				}
				res.verifiedByLane[ackRes.PeerID][ackRes.Lane]++
				if onAckHook != nil {
					onAckHook(now, sched.VerifiedCount())
				}
			}
		}

		// Drive timeouts + new/hedged assignments.
		timeouts := sched.SweepTimeouts(now)
		res.totalTimeouts += len(timeouts)
		scheduleAssignments(now)

		// Safety valve if scheduler is in backoff waiting for backoff expiry and no wire events exist.
		if len(events) == 0 && !sched.IsComplete() && sched.InFlightCount() == 0 {
			now = now.Add(10 * time.Millisecond)
			scheduleAssignments(now)
		}
	}

	res.elapsed = now.Sub(baseTime)
	if res.elapsed <= 0 {
		res.elapsed = time.Millisecond
	}
	res.throughputBPS = float64(totalChunks*chunkBytes) / res.elapsed.Seconds()
	res.snapshot = sched.Snapshot()
	return res
}

func TestPacketScheduler_SRTT_RTTVAR_And_AIMD(t *testing.T) {
	t0 := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	cur := t0
	sched := NewMultipathPacketScheduler(PacketSchedulerConfig{
		LanesPerPeer:           1,
		DefaultChunkBytes:      ChunkRawBytes,
		InitialRTT:             50 * time.Millisecond,
		InitialCwnd:            2.0,
		InitialSSThresh:        4.0,
		MinCwnd:                1.0,
		MaxCwnd:                32.0,
		MultiplicativeDecrease: 0.5,
		AdditiveIncrease:       1.0,
		LossBackoffThreshold:   3,
		Now:                    func() time.Time { return cur },
	})
	sched.RegisterPeer("peer-1", 1)
	sched.EnqueueRange(0, 20, ChunkRawBytes)

	// Initial cwnd = 2 -> schedules chunks 0 and 1.
	a1 := sched.NextAssignments(t0, 0)
	if len(a1) != 2 {
		t.Fatalf("expected 2 initial assignments, got %d", len(a1))
	}

	// Ack #1 at 20ms -> initializes RFC 6298 SRTT = 20ms, RTTVAR = 10ms; slow-start cwnd 2 -> 3.
	t1 := t0.Add(20 * time.Millisecond)
	r1 := sched.MarkAck(a1[0].AttemptID, t1)
	if !r1.Accepted || r1.RTTSample != 20*time.Millisecond {
		t.Fatalf("unexpected first ack result: %+v", r1)
	}
	ls, ok := sched.LaneStats("peer-1", 0)
	if !ok {
		t.Fatal("missing lane stats")
	}
	if ls.SRTT != 20*time.Millisecond || ls.RTTVAR != 10*time.Millisecond {
		t.Fatalf("expected RFC 6298 initial SRTT=20ms RTTVAR=10ms, got SRTT=%v RTTVAR=%v", ls.SRTT, ls.RTTVAR)
	}
	if ls.Cwnd != 3.0 || !ls.InSlowStart {
		t.Fatalf("expected slow-start cwnd=3.0 (ssthresh=4.0), got cwnd=%v ssthresh=%v", ls.Cwnd, ls.SSThresh)
	}
	if ls.EwmaThroughputBPS <= 0 {
		t.Fatalf("expected positive EWMA throughput after ack, got %v", ls.EwmaThroughputBPS)
	}

	// Ack #2 at 28ms -> RFC 6298 update: |20 - 28| = 8ms -> RTTVAR = 0.75*10 + 0.25*8 = 9.5ms, SRTT = 0.875*20 + 0.125*28 = 21ms.
	t2 := t0.Add(28 * time.Millisecond)
	sched.MarkAck(a1[1].AttemptID, t2)
	ls, _ = sched.LaneStats("peer-1", 0)
	if ls.RTTVAR != 9500*time.Microsecond || ls.SRTT != 21*time.Millisecond {
		t.Fatalf("expected SRTT=21ms RTTVAR=9.5ms, got SRTT=%v RTTVAR=%v", ls.SRTT, ls.RTTVAR)
	}
	// Slow start: cwnd reaches ssthresh (4.0) -> exits slow start into Additive Increase.
	if ls.Cwnd != 4.0 || ls.InSlowStart {
		t.Fatalf("expected cwnd=4.0 exiting slow start, got cwnd=%v inSlowStart=%v", ls.Cwnd, ls.InSlowStart)
	}

	// Next batch of 4 packets -> ack all 4 -> Additive Increase adds ~4 * (1/4) ~ +1.0 packet over 1 RTT.
	a2 := sched.NextAssignments(t2, 0)
	if len(a2) != 4 {
		t.Fatalf("expected 4 assignments at cwnd=4, got %d", len(a2))
	}
	t3 := t2.Add(20 * time.Millisecond)
	for _, a := range a2 {
		sched.MarkAck(a.AttemptID, t3)
	}
	ls, _ = sched.LaneStats("peer-1", 0)
	if ls.Cwnd <= 4.7 || ls.Cwnd >= 5.1 {
		t.Fatalf("expected AI cwnd near 4.88 after 1 RTT, got %v", ls.Cwnd)
	}
	beforeLossCwnd := ls.Cwnd

	// Multiplicative Decrease on loss: ssthresh and cwnd halve; lost chunk is requeued.
	a3 := sched.NextAssignments(t3, 0)
	if len(a3) < 2 {
		t.Fatalf("expected >=2 assignments, got %d", len(a3))
	}
	lossRes := sched.MarkLoss(a3[0].AttemptID, t3.Add(5*time.Millisecond))
	if !lossRes.Recorded || !lossRes.Requeued {
		t.Fatalf("expected recorded+requeued loss result, got %+v", lossRes)
	}
	ls, _ = sched.LaneStats("peer-1", 0)
	wantCwnd := beforeLossCwnd * 0.5
	if math.Abs(ls.Cwnd-wantCwnd) > 1e-6 || math.Abs(ls.SSThresh-wantCwnd) > 1e-6 {
		t.Fatalf("expected MD cwnd=ssthresh=%v, got cwnd=%v ssthresh=%v", wantCwnd, ls.Cwnd, ls.SSThresh)
	}
	ps, _ := sched.PeerStats("peer-1")
	if ps.HealthScore >= 1.0 || ps.TotalLosses != 1 {
		t.Fatalf("expected penalized peer health score <1.0 and TotalLosses=1, got %+v", ps)
	}
}

func TestMultipath_FourLaneThreePeerStriping_ThroughputSpeedup(t *testing.T) {
	const (
		totalChunks = 192
		chunkBytes  = ChunkRawBytes
		perLaneBPS  = 800 * 1024 // ~20 chunks/sec per lane serialization ceiling (~50ms per chunk)
	)

	// Baseline: single slow congested path (1 peer x 1 lane, 80ms RTT, 15% packet loss).
	singleSched := NewMultipathPacketScheduler(PacketSchedulerConfig{
		LanesPerPeer:      1,
		DefaultChunkBytes: chunkBytes,
		InitialRTT:        80 * time.Millisecond,
		InitialCwnd:       2.0,
		MaxCwnd:           16.0,
	})
	singleSched.RegisterPeer("peer-single", 1)
	singleProfiles := map[string]map[int]*simLinkProfile{
		"peer-single": {
			-1: {rtt: 80 * time.Millisecond, bytesPerSec: perLaneBPS, dropPct: 0.15},
		},
	}
	singleRes := runDeterministicNetworkSim(t, singleSched, totalChunks, chunkBytes, singleProfiles, nil, 101)

	// Multipath: K=4 lanes x N=3 peers = 12 parallel paths (25ms RTT, 0% loss, same per-lane BPS).
	multiSched := NewMultipathPacketScheduler(PacketSchedulerConfig{
		LanesPerPeer:      DefaultSchedulerLanes,
		DefaultChunkBytes: chunkBytes,
		InitialRTT:        25 * time.Millisecond,
		InitialCwnd:       2.0,
		MaxCwnd:           16.0,
	})
	peers := []string{"peer-a", "peer-b", "peer-c"}
	multiProfiles := make(map[string]map[int]*simLinkProfile, len(peers))
	for _, p := range peers {
		multiSched.RegisterPeer(p, 4)
		multiProfiles[p] = map[int]*simLinkProfile{
			-1: {rtt: 25 * time.Millisecond, bytesPerSec: perLaneBPS},
		}
	}
	multiRes := runDeterministicNetworkSim(t, multiSched, totalChunks, chunkBytes, multiProfiles, nil, 202)

	if multiRes.snapshot.VerifiedCount != totalChunks {
		t.Fatalf("expected all %d chunks verified, got %d", totalChunks, multiRes.snapshot.VerifiedCount)
	}
	speedup := multiRes.throughputBPS / singleRes.throughputBPS
	t.Logf("4-lane x 3-peer speedup=%.2fx (multi=%.1f B/s in %v vs single=%.1f B/s in %v)",
		speedup, multiRes.throughputBPS, multiRes.elapsed, singleRes.throughputBPS, singleRes.elapsed)
	if speedup <= 2.5 {
		t.Fatalf("expected >2.5x throughput speedup for 4-lane x 3-peer striping vs single slow congested path; got %.2fx (multi=%.1f B/s in %v vs single=%.1f B/s in %v)",
			speedup, multiRes.throughputBPS, multiRes.elapsed, singleRes.throughputBPS, singleRes.elapsed)
	}

	// Verify active striping across ALL 3 peers AND ALL 4 lanes per peer.
	for _, p := range peers {
		if multiRes.verifiedByPeer[p] == 0 {
			t.Fatalf("expected peer %s to deliver chunks, got verifiedByPeer=%v", p, multiRes.verifiedByPeer)
		}
		for lane := range 4 {
			if multiRes.verifiedByLane[p][lane] == 0 {
				t.Fatalf("expected (peer=%s, lane=%d) to deliver chunks, got %v", p, lane, multiRes.verifiedByLane[p])
			}
		}
	}
}

func TestMultipath_AsymmetricCongestion_AutoDrainsOntoFastLinks(t *testing.T) {
	runCase := func(t *testing.T, seedRTT bool) {
		t.Helper()
		const (
			totalChunks = 240
			chunkBytes  = ChunkRawBytes
		)

		sched := NewMultipathPacketScheduler(PacketSchedulerConfig{
			LanesPerPeer:      4,
			DefaultChunkBytes: chunkBytes,
			InitialRTT:        25 * time.Millisecond,
			InitialCwnd:       2.0,
			MaxCwnd:           16.0,
			InitialSSThresh:   12.0,
		})
		sched.RegisterPeer("peer-fast", 4)
		sched.RegisterPeer("peer-slow", 4)
		if seedRTT {
			sched.SeedLaneRTT("peer-fast", -1, 5*time.Millisecond)
			sched.SeedLaneRTT("peer-slow", -1, 250*time.Millisecond)
		}

		profiles := map[string]map[int]*simLinkProfile{
			"peer-fast": {-1: {rtt: 5 * time.Millisecond}},
			"peer-slow": {-1: {rtt: 250 * time.Millisecond}},
		}
		res := runDeterministicNetworkSim(t, sched, totalChunks, chunkBytes, profiles, nil, 303)

		if res.snapshot.VerifiedCount != totalChunks {
			t.Fatalf("expected 100%% completion (%d), got %d", totalChunks, res.snapshot.VerifiedCount)
		}
		fastCount := res.verifiedByPeer["peer-fast"]
		slowCount := res.verifiedByPeer["peer-slow"]
		fastShare := float64(fastCount) / float64(totalChunks)
		t.Logf("seedRTT=%v fast=%d slow=%d (%.1f%%) elapsed=%v", seedRTT, fastCount, slowCount, fastShare*100, res.elapsed)
		if fastShare < 0.90 {
			t.Fatalf("expected asymmetric 5ms vs 250ms links to auto-drain >=90%% onto peer-fast, got fast=%d slow=%d (%.1f%%)",
				fastCount, slowCount, fastShare*100)
		}
		if res.elapsed >= 200*time.Millisecond {
			t.Fatalf("expected hedged tail-stealing + fast-link draining to complete well under slow 250ms RTT, got %v", res.elapsed)
		}

		fastStats, _ := sched.PeerStats("peer-fast")
		slowStats, _ := sched.PeerStats("peer-slow")
		if fastStats.Lanes[0].SRTT >= 20*time.Millisecond {
			t.Fatalf("expected peer-fast SRTT near 5ms, got %v", fastStats.Lanes[0].SRTT)
		}
		if seedRTT && slowStats.Lanes[0].SRTT < 100*time.Millisecond {
			t.Fatalf("expected peer-slow SRTT >= 100ms, got %v", slowStats.Lanes[0].SRTT)
		}
		if slowStats.Lanes[0].EwmaThroughputBPS > 0 && fastStats.Lanes[0].EwmaThroughputBPS <= slowStats.Lanes[0].EwmaThroughputBPS*5 {
			t.Fatalf("expected peer-fast EWMA throughput >> peer-slow, got fast=%.0f slow=%.0f",
				fastStats.Lanes[0].EwmaThroughputBPS, slowStats.Lanes[0].EwmaThroughputBPS)
		}
	}

	t.Run("seeded_initial_rtt", func(t *testing.T) { runCase(t, true) })
	t.Run("cold_start_unseeded_rtt", func(t *testing.T) { runCase(t, false) })
}

func TestPacketScheduler_HedgedTailStealing_ThresholdAndCancellation(t *testing.T) {
	t0 := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	sched := NewMultipathPacketScheduler(PacketSchedulerConfig{
		LanesPerPeer:       2,
		InitialRTT:         20 * time.Millisecond,
		MinRTO:             60 * time.Millisecond,
		InitialCwnd:        2.0,
		HedgeRTTMultiplier: 2.0,
		MaxHedgesPerChunk:  2,
	})
	sched.RegisterPeer("peer-a", 2)
	sched.RegisterPeer("peer-b", 2)
	sched.SeedLaneRTT("peer-a", -1, 20*time.Millisecond)
	sched.SeedLaneRTT("peer-b", -1, 20*time.Millisecond)

	sched.EnqueueChunk(42, ChunkRawBytes)
	first := sched.NextAssignments(t0, 1)
	if len(first) != 1 || first[0].ChunkSeq != 42 || first[0].IsHedge {
		t.Fatalf("expected 1 non-hedge assignment for chunk 42, got %+v", first)
	}
	primary := first[0]

	// At 1.5x SRTT (30ms < 40ms): must NOT hedge prematurely.
	if premature := sched.NextAssignments(t0.Add(30*time.Millisecond), 0); len(premature) != 0 {
		t.Fatalf("expected 0 hedges before 2x SRTT (30ms < 40ms), got %+v", premature)
	}

	// Past 2x SRTT (41ms >= 40ms, still < 60ms RTO): hedged tail-packet stealing fires onto distinct peer.
	tHedge := t0.Add(41 * time.Millisecond)
	hedges := sched.NextAssignments(tHedge, 0)
	if len(hedges) != 1 {
		t.Fatalf("expected 1 hedged assignment past 2x SRTT, got %+v", hedges)
	}
	hedge := hedges[0]
	if !hedge.IsHedge || hedge.ChunkSeq != 42 || hedge.PeerID == primary.PeerID || hedge.AttemptNum != 2 {
		t.Fatalf("unexpected hedge assignment: primary=%+v hedge=%+v", primary, hedge)
	}
	if sched.InFlightCount() != 2 {
		t.Fatalf("expected 2 in-flight attempts (primary + hedge), got %d", sched.InFlightCount())
	}

	// Hedged copy completes and verifies first -> cleanly cancels primary duplicate.
	tAck := tHedge.Add(12 * time.Millisecond)
	ackRes := sched.MarkAck(hedge.AttemptID, tAck)
	if !ackRes.Accepted || ackRes.ChunkSeq != 42 {
		t.Fatalf("expected hedged ack accepted, got %+v", ackRes)
	}
	if len(ackRes.CancelledDuplicates) != 1 || ackRes.CancelledDuplicates[0].AttemptID != primary.AttemptID {
		t.Fatalf("expected primary attempt %d cancelled cleanly, got %+v", primary.AttemptID, ackRes.CancelledDuplicates)
	}
	if sched.InFlightCount() != 0 || !sched.IsComplete() {
		t.Fatalf("expected 0 in-flight and complete scheduler, got inflight=%d complete=%v", sched.InFlightCount(), sched.IsComplete())
	}

	// Late duplicate arrival of primary must return Duplicate+Cancelled without perturbing cwnd/inFlight.
	beforePeerStats, _ := sched.PeerStats(primary.PeerID)
	lateRes := sched.MarkAck(primary.AttemptID, tAck.Add(5*time.Millisecond))
	if lateRes.Accepted || !lateRes.Duplicate || !lateRes.Cancelled {
		t.Fatalf("expected Duplicate+Cancelled for late primary arrival, got %+v", lateRes)
	}
	afterPeerStats, _ := sched.PeerStats(primary.PeerID)
	if afterPeerStats.InFlight != 0 || afterPeerStats.TotalAcks != beforePeerStats.TotalAcks {
		t.Fatalf("late duplicate ack mutated peer stats: before=%+v after=%+v", beforePeerStats, afterPeerStats)
	}
}

func TestMultipath_MidTransferBlackholeAnd25PctLoss_FullCompletion(t *testing.T) {
	t.Run("mid_transfer_peer_blackhole_hedged_recovery", func(t *testing.T) {
		const totalChunks = 150
		sched := NewMultipathPacketScheduler(PacketSchedulerConfig{
			LanesPerPeer:         4,
			DefaultChunkBytes:    ChunkRawBytes,
			InitialRTT:           12 * time.Millisecond,
			MinRTO:               36 * time.Millisecond,
			InitialCwnd:          2.0,
			MaxCwnd:              16.0,
			HedgeRTTMultiplier:   2.0,
			LossBackoffThreshold: 3,
			BaseBackoff:          40 * time.Millisecond,
		})
		peers := []string{"peer-1", "peer-2", "peer-blackhole"}
		profiles := make(map[string]map[int]*simLinkProfile, len(peers))
		for _, p := range peers {
			sched.RegisterPeer(p, 4)
			sched.SeedLaneRTT(p, -1, 12*time.Millisecond)
			profiles[p] = map[int]*simLinkProfile{
				-1: {rtt: 12 * time.Millisecond},
			}
		}

		blackholed := false
		res := runDeterministicNetworkSim(t, sched, totalChunks, ChunkRawBytes, profiles, func(_ time.Time, acked int) {
			if !blackholed && acked >= 40 {
				blackholed = true
				profiles["peer-blackhole"][-1].blackholed = true
			}
		}, 404)

		if !blackholed {
			t.Fatal("expected blackhole trigger mid-transfer")
		}
		if res.snapshot.VerifiedCount != totalChunks || !sched.IsComplete() {
			t.Fatalf("expected 100%% completion (%d), got %d (complete=%v)",
				totalChunks, res.snapshot.VerifiedCount, sched.IsComplete())
		}
		if res.snapshot.TotalHedgesIssued == 0 {
			t.Fatalf("expected hedged tail-packet stealing to recover blackholed chunks, got TotalHedgesIssued=0")
		}
		bhStats, _ := sched.PeerStats("peer-blackhole")
		if bhStats.HealthScore >= 0.6 {
			t.Fatalf("expected blackholed peer health score penalized (<0.6), got %+v", bhStats)
		}
	})

	t.Run("25_percent_packet_loss_and_tail_blackhole_100pct_completion", func(t *testing.T) {
		const totalChunks = 160
		sched := NewMultipathPacketScheduler(PacketSchedulerConfig{
			LanesPerPeer:         4,
			DefaultChunkBytes:    ChunkRawBytes,
			InitialRTT:           10 * time.Millisecond,
			MinRTO:               30 * time.Millisecond,
			InitialCwnd:          2.0,
			MaxCwnd:              16.0,
			HedgeRTTMultiplier:   2.0,
			LossBackoffThreshold: 3,
			BaseBackoff:          30 * time.Millisecond,
		})
		peers := []string{"peer-x", "peer-y", "peer-z"}
		profiles := make(map[string]map[int]*simLinkProfile, len(peers))
		for _, p := range peers {
			sched.RegisterPeer(p, 4)
			sched.SeedLaneRTT(p, -1, 10*time.Millisecond)
			profiles[p] = map[int]*simLinkProfile{
				-1: {rtt: 10 * time.Millisecond, dropPct: 0.25},
			}
		}

		tailBlackholed := false
		res := runDeterministicNetworkSim(t, sched, totalChunks, ChunkRawBytes, profiles, func(_ time.Time, acked int) {
			if !tailBlackholed && acked >= 130 {
				tailBlackholed = true
				// Blackhole one peer completely for the transfer tail while others keep 25% loss.
				profiles["peer-z"][-1].blackholed = true
			}
		}, 505)

		if res.snapshot.VerifiedCount != totalChunks || !sched.IsComplete() {
			t.Fatalf("expected 100%% completion under 25%% loss + tail blackhole, got %d/%d",
				res.snapshot.VerifiedCount, totalChunks)
		}
		if res.totalDropped == 0 {
			t.Fatal("expected simulated drops under 25% loss")
		}
		if res.snapshot.TotalHedgesIssued == 0 && res.totalTimeouts == 0 {
			t.Fatal("expected hedge/timeout recovery activity under 25% packet loss")
		}
	})
}

func TestPacketScheduler_ByzantinePeerQuarantine(t *testing.T) {
	t0 := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	sched := NewMultipathPacketScheduler(PacketSchedulerConfig{
		LanesPerPeer:                 4,
		InitialRTT:                   10 * time.Millisecond,
		MinRTO:                       40 * time.Millisecond,
		InitialCwnd:                  2.0,
		MinCwnd:                      1.0,
		BaseBackoff:                  50 * time.Millisecond,
		ByzantineQuarantineThreshold: 3,
	})
	sched.RegisterPeer("peer-honest-1", 4)
	sched.RegisterPeer("peer-honest-2", 4)
	sched.RegisterPeer("peer-byz", 4)

	sched.EnqueueRange(0, 30, ChunkRawBytes)
	batch := sched.NextAssignments(t0, 0)

	var byzAttempts []PacketAssignment
	var honestAttempts []PacketAssignment
	for _, a := range batch {
		if a.PeerID == "peer-byz" {
			byzAttempts = append(byzAttempts, a)
		} else {
			honestAttempts = append(honestAttempts, a)
		}
	}
	if len(byzAttempts) < 4 {
		t.Fatalf("expected >=4 initial assignments on peer-byz across 4 lanes, got %d", len(byzAttempts))
	}

	// First invalid-sig flag: chunk must NOT verify, chunk is requeued, peer health drops, not yet quarantined.
	t1 := t0.Add(10 * time.Millisecond)
	r1 := sched.MarkInvalidSignature("peer-byz", byzAttempts[0].Lane, byzAttempts[0].AttemptID, t1, "bad ed25519 sig #1")
	if !r1.Recorded || r1.Quarantined || r1.TotalInvalidSigs != 1 || len(r1.RequeuedChunks) != 1 || r1.RequeuedChunks[0] != byzAttempts[0].ChunkSeq {
		t.Fatalf("unexpected 1st invalid sig result: %+v", r1)
	}
	if sched.VerifiedCount() != 0 {
		t.Fatalf("invalid signature must not verify any chunk, got verified=%d", sched.VerifiedCount())
	}

	// Adversary tries mixing 1 valid ACK to evade consecutive-only detection, then sends 2nd invalid sig.
	t2 := t1.Add(10 * time.Millisecond)
	sched.MarkAck(byzAttempts[1].AttemptID, t2)
	r2 := sched.MarkInvalidSignature("peer-byz", byzAttempts[2].Lane, byzAttempts[2].AttemptID, t2.Add(5*time.Millisecond), "bad ed25519 sig #2")
	if !r2.Recorded || r2.Quarantined || r2.TotalInvalidSigs != 2 {
		t.Fatalf("unexpected 2nd invalid sig result: %+v", r2)
	}

	// Honest acks proceed normally.
	for _, ha := range honestAttempts {
		sched.MarkAck(ha.AttemptID, t2.Add(6*time.Millisecond))
	}

	// 3rd invalid signature hits ByzantineQuarantineThreshold=3 -> quarantine + cancel & requeue remaining in-flight attempts on peer-byz.
	t3 := t2.Add(10 * time.Millisecond)
	r3 := sched.MarkInvalidSignature("peer-byz", byzAttempts[3].Lane, byzAttempts[3].AttemptID, t3, "bad ed25519 sig #3")
	if !r3.Recorded || !r3.Quarantined || !r3.NewlyQuarantined || r3.HealthScore != 0.0 {
		t.Fatalf("expected Byzantine quarantine on 3rd invalid signature, got %+v", r3)
	}
	if len(r3.CancelledAttempts) < 1 {
		t.Fatalf("expected remaining in-flight attempts on peer-byz cancelled upon quarantine, got %+v", r3)
	}

	// Ensure peer-byz NEVER receives new assignments even far after backoff duration.
	tLater := t3.Add(10 * time.Second)
	for !sched.IsComplete() {
		more := sched.NextAssignments(tLater, 0)
		if len(more) == 0 {
			t.Fatalf("stalled with pending=%d inflight=%d verified=%d", sched.PendingCount(), sched.InFlightCount(), sched.VerifiedCount())
		}
		for _, a := range more {
			if a.PeerID == "peer-byz" {
				t.Fatalf("quarantined peer-byz received assignment %+v", a)
			}
			sched.MarkAck(a.AttemptID, tLater.Add(10*time.Millisecond))
		}
		tLater = tLater.Add(10 * time.Millisecond)
	}

	ps, _ := sched.PeerStats("peer-byz")
	if !ps.Quarantined || ps.InFlight != 0 || ps.HealthScore != 0.0 {
		t.Fatalf("expected quarantined peer-byz with 0 in-flight and 0 health, got %+v", ps)
	}

	// Verify UnquarantinePeer restores eligibility cleanly.
	sched.UnquarantinePeer("peer-byz")
	psAfter, _ := sched.PeerStats("peer-byz")
	if psAfter.Quarantined || psAfter.HealthScore != 1.0 {
		t.Fatalf("expected UnquarantinePeer to restore peer-byz, got %+v", psAfter)
	}
}

func TestPacketScheduler_ConcurrentRaceStress(t *testing.T) {
	const totalChunks = 400
	sched := NewMultipathPacketScheduler(PacketSchedulerConfig{
		LanesPerPeer:         4,
		DefaultChunkBytes:    ChunkRawBytes,
		InitialRTT:           5 * time.Millisecond,
		MinRTO:               15 * time.Millisecond,
		InitialCwnd:          4.0,
		MaxCwnd:              32.0,
		HedgeRTTMultiplier:   2.0,
		LossBackoffThreshold: 4,
		BaseBackoff:          5 * time.Millisecond,
	})
	peers := []string{"peer-0", "peer-1", "peer-2", "peer-3", "peer-byz-race"}
	for _, p := range peers {
		sched.RegisterPeer(p, 4)
	}

	// Concurrently enqueue while dispatch/ack/loss/snapshot/lane-toggle workers hammer the scheduler.
	var (
		wg            sync.WaitGroup
		ackCount      atomic.Int64
		lossCount     atomic.Int64
		dispatchCount atomic.Int64
		enqueueDone   atomic.Bool
		stopReaders   atomic.Bool
		dispatchSemCh = make(chan PacketAssignment, 512)
	)

	// Producer: enqueue chunks concurrently from 2 goroutines.
	var enqWG sync.WaitGroup
	for g := range 2 {
		enqWG.Add(1)
		go func(half int) {
			defer enqWG.Done()
			start := half * (totalChunks / 2)
			end := start + (totalChunks / 2)
			for i := start; i < end; i++ {
				sched.EnqueueChunk(uint64(i), ChunkRawBytes)
			}
		}(g)
	}
	go func() {
		enqWG.Wait()
		enqueueDone.Store(true)
	}()

	// Scheduler dispatcher loop goroutines calling NextAssignments concurrently.
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !sched.IsComplete() || !enqueueDone.Load() {
				batch := sched.NextAssignments(time.Now(), 8)
				for _, a := range batch {
					dispatchCount.Add(1)
					select {
					case dispatchSemCh <- a:
					default:
						// Backpressure fallback: immediately ack or drop.
						if a.AttemptID%7 == 0 {
							sched.MarkLoss(a.AttemptID, time.Now())
							lossCount.Add(1)
						} else {
							sched.MarkAck(a.AttemptID, time.Now())
							ackCount.Add(1)
						}
					}
				}
				if len(batch) == 0 {
					time.Sleep(100 * time.Microsecond)
				}
			}
		}()
	}

	// Ack/Loss worker goroutines concurrently calling MarkAck & MarkLoss.
	for w := range 8 {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := mrand.New(mrand.NewPCG(uint64(workerID+1), 0xdeadbeef))
			for !sched.IsComplete() || !enqueueDone.Load() {
				select {
				case a := <-dispatchSemCh:
					now := time.Now()
					if a.PeerID == "peer-byz-race" {
						sched.MarkInvalidSignature(a.PeerID, a.Lane, a.AttemptID, now, "concurrent bad sig")
						lossCount.Add(1)
					} else if rng.IntN(6) == 0 {
						sched.MarkLoss(a.AttemptID, now)
						lossCount.Add(1)
					} else if a.AttemptID%11 == 0 {
						sched.MarkAckChunk(a.ChunkSeq, a.PeerID, a.Lane, now)
						ackCount.Add(1)
					} else {
						sched.MarkAck(a.AttemptID, now)
						ackCount.Add(1)
					}
				case <-time.After(200 * time.Microsecond):
				}
			}
			// Drain any remaining buffered assignments cleanly.
			for {
				select {
				case a := <-dispatchSemCh:
					sched.MarkAck(a.AttemptID, time.Now())
				default:
					return
				}
			}
		}(w)
	}

	// Concurrent readers + timeout sweepers + lane toggles hammering Snapshot/PeerStats/SweepTimeouts.
	for r := range 4 {
		wg.Add(1)
		go func(readerID int) {
			defer wg.Done()
			for !stopReaders.Load() {
				_ = sched.Snapshot()
				_ = sched.SweepTimeouts(time.Now())
				for _, p := range peers {
					_, _ = sched.PeerStats(p)
					_, _ = sched.LaneStats(p, readerID%4)
				}
				if readerID == 0 {
					sched.SetLaneActive("peer-3", 3, false)
					sched.SetLaneActive("peer-3", 3, true)
				}
				time.Sleep(150 * time.Microsecond)
			}
		}(r)
	}

	// Wait until all 400 chunks are enqueued and verified.
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if enqueueDone.Load() && sched.IsComplete() {
			break
		}
		time.Sleep(1 * time.Millisecond)
	}
	stopReaders.Store(true)
	wg.Wait()

	snap := sched.Snapshot()
	if snap.VerifiedCount != totalChunks || !sched.IsComplete() {
		t.Fatalf("concurrent race stress failed to complete: verified=%d/%d pending=%d inflight=%d (acks=%d losses=%d dispatches=%d)",
			snap.VerifiedCount, totalChunks, snap.PendingCount, snap.InFlightAttempts, ackCount.Load(), lossCount.Load(), dispatchCount.Load())
	}
	for _, ps := range snap.Peers {
		if ps.InFlight != 0 {
			t.Fatalf("expected 0 leaked in-flight on peer %s, got %d", ps.PeerID, ps.InFlight)
		}
		for _, ls := range ps.Lanes {
			if ls.InFlight != 0 {
				t.Fatalf("expected 0 leaked in-flight on (%s, lane=%d), got %d", ps.PeerID, ls.Lane, ls.InFlight)
			}
		}
	}
}

func TestPacketScheduler_EnqueueFramesIntegration(t *testing.T) {
	payload := bytes.Repeat([]byte("comlink-multipath-chunk-"), 12000) // ~288 KiB -> 8 chunks
	frames, wantSHA, err := SplitIntoChunks("xfer-multipath-integ", ChunkKindArtifact, payload, 32<<20)
	if err != nil {
		t.Fatalf("SplitIntoChunks: %v", err)
	}

	reassembler, err := NewChunkReassembler(t.TempDir(), 32<<20, time.Minute)
	if err != nil {
		t.Fatalf("NewChunkReassembler: %v", err)
	}
	defer reassembler.Close()

	t0 := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	sched := NewMultipathPacketScheduler(PacketSchedulerConfig{
		LanesPerPeer: 4,
		InitialRTT:   10 * time.Millisecond,
	})
	sched.RegisterPeer("peer-1", 4)
	sched.RegisterPeer("peer-2", 4)

	added := sched.EnqueueFrames(frames)
	if added != len(frames) {
		t.Fatalf("expected %d frames enqueued, got %d", len(frames), added)
	}

	now := t0
	var reassembled []byte
	var completed bool
	for !sched.IsComplete() {
		assignments := sched.NextAssignments(now, 0)
		now = now.Add(10 * time.Millisecond)
		for _, a := range assignments {
			fr := frames[a.ChunkSeq]
			ack, data, done, rErr := reassembler.ReceiveScoped("peer-rx", fr)
			if rErr != nil {
				t.Fatalf("ReceiveScoped(chunk=%d): %v", a.ChunkSeq, rErr)
			}
			sched.MarkAck(a.AttemptID, now)
			if done {
				if !ack.Complete {
					t.Fatalf("expected ack.Complete=true, got %+v", ack)
				}
				reassembled = data
				completed = true
			}
		}
	}

	if !completed || !bytes.Equal(reassembled, payload) {
		t.Fatalf("reassembled payload mismatch: completed=%v len=%d want=%d", completed, len(reassembled), len(payload))
	}
	sum := sha256.Sum256(reassembled)
	if gotSHA := hex.EncodeToString(sum[:]); gotSHA != wantSHA {
		t.Fatalf("SHA-256 mismatch: got %s want %s", gotSHA, wantSHA)
	}
	if fmt.Sprintf("%d", sched.VerifiedCount()) != fmt.Sprintf("%d", len(frames)) {
		t.Fatalf("unexpected verified count: %d vs %d", sched.VerifiedCount(), len(frames))
	}
}

func TestPacketScheduler_PeerAndLaneLifecycleAndTimeoutSweep(t *testing.T) {
	t0 := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	sched := NewMultipathPacketScheduler(PacketSchedulerConfig{
		LanesPerPeer:         4,
		InitialRTT:           10 * time.Millisecond,
		MinRTO:               30 * time.Millisecond,
		InitialCwnd:          2.0,
		LossBackoffThreshold: 2,
		BaseBackoff:          50 * time.Millisecond,
	})
	sched.RegisterPeer("peer-1", 4)
	sched.RegisterPeer("peer-2", 4)
	sched.EnqueueRange(0, 8, ChunkRawBytes)

	batch := sched.NextAssignments(t0, 4)
	if len(batch) != 4 {
		t.Fatalf("expected 4 initial assignments, got %d", len(batch))
	}

	// Disable one lane on peer-1 -> any in-flight chunk on that lane requeues cleanly.
	sched.SetLaneActive("peer-1", batch[0].Lane, false)
	// Take peer-2 offline -> any in-flight chunk on peer-2 requeues cleanly.
	sched.SetPeerOnline("peer-2", false)

	// Re-schedule onto remaining active lanes of peer-1 and expire past RTO to verify backoff.
	t1 := t0.Add(5 * time.Millisecond)
	retry := sched.NextAssignments(t1, 0)
	if len(retry) == 0 {
		t.Fatal("expected assignments onto remaining active lanes of peer-1")
	}

	// Advance past RTO (30ms) without acking -> SweepTimeouts marks losses and backs off peer-1.
	tExp := t1.Add(40 * time.Millisecond)
	timedOut := sched.SweepTimeouts(tExp)
	if len(timedOut) < 2 {
		t.Fatalf("expected >=2 timeout results, got %d", len(timedOut))
	}
	ps1, _ := sched.PeerStats("peer-1")
	if !ps1.BackoffUntil.After(tExp) {
		t.Fatalf("expected peer-1 in backoff after consecutive timeouts, got %+v", ps1)
	}

	// While peer-1 is in backoff and peer-2 is offline, NextAssignments yields 0 assignments.
	if blocked := sched.NextAssignments(tExp.Add(5*time.Millisecond), 0); len(blocked) != 0 {
		t.Fatalf("expected 0 assignments while peer-1 backed off and peer-2 offline, got %+v", blocked)
	}

	// Bring peer-2 back, unregister peer-1, verify all 8 chunks finish via MarkAckChunk.
	sched.SetPeerOnline("peer-2", true)
	sched.UnregisterPeer("peer-1")
	tDone := tExp.Add(10 * time.Millisecond)
	for !sched.IsComplete() {
		more := sched.NextAssignments(tDone, 0)
		if len(more) == 0 {
			t.Fatalf("stalled after unregistering peer-1: pending=%d inflight=%d", sched.PendingCount(), sched.InFlightCount())
		}
		tDone = tDone.Add(10 * time.Millisecond)
		for _, a := range more {
			if a.PeerID != "peer-2" {
				t.Fatalf("unexpected unregistered peer %s", a.PeerID)
			}
			ack := sched.MarkAckChunk(a.ChunkSeq, a.PeerID, a.Lane, tDone)
			if !ack.Accepted {
				t.Fatalf("expected MarkAckChunk accepted, got %+v", ack)
			}
			dup := sched.MarkAckChunk(a.ChunkSeq, a.PeerID, a.Lane, tDone)
			if !dup.Duplicate {
				t.Fatalf("expected Duplicate=true on repeat MarkAckChunk, got %+v", dup)
			}
		}
	}
}
