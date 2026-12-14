package comlinkbridge

import (
	"container/heap"
	"math"
	"slices"
	"time"
)

type candidatePath struct {
	peer  *schedulerPeer
	lane  *schedulerLane
	score float64
}

func (s *MultipathPacketScheduler) isLaneEligibleLocked(p *schedulerPeer, l *schedulerLane, now time.Time) bool {
	if p == nil || l == nil || !p.online || p.quarantined || !l.active {
		return false
	}
	if !p.backoffUntil.IsZero() && now.Before(p.backoffUntil) {
		return false
	}
	if !l.backoffUntil.IsZero() && now.Before(l.backoffUntil) {
		return false
	}
	return int(math.Floor(l.cwnd)) > l.inFlight
}

func (s *MultipathPacketScheduler) scoreLaneLocked(p *schedulerPeer, l *schedulerLane, now time.Time) float64 {
	srttSec := l.srtt.Seconds()
	if srttSec < DefaultSchedulerMinRTT.Seconds() {
		srttSec = DefaultSchedulerMinRTT.Seconds()
	}
	windowRate := l.cwnd / srttSec
	rateScore := windowRate
	if l.hasThroughput && l.ewmaThroughputBPS > 0 {
		chunkBytes := float64(max(s.cfg.DefaultChunkBytes, 1))
		ewmaPktsPerSec := l.ewmaThroughputBPS / chunkBytes
		rateScore = 0.5*windowRate + 0.5*ewmaPktsPerSec
	}
	healthFactor := math.Max(0.01, p.healthScore*p.healthScore)
	loadFactor := 1.0 / (1.0 + 0.15*float64(l.inFlight) + 0.05*float64(p.inFlight))
	stallPenalty := 1.0
	if l.inFlight > 0 {
		// Mildly deprioritize a lane already holding stale unacked traffic.
		hedgeDur := time.Duration(float64(l.srtt) * s.cfg.HedgeRTTMultiplier)
		if !l.lastAckAt.IsZero() && now.Sub(l.lastAckAt) > hedgeDur {
			stallPenalty = 0.5
		}
	}
	return rateScore * healthFactor * loadFactor * stallPenalty
}

func (s *MultipathPacketScheduler) selectBestCandidateLocked(now time.Time, excludeAttempts []*schedulerAttempt, preferDistinctPeer bool) (*schedulerPeer, *schedulerLane, bool) {
	var (
		bestDistinct *candidatePath
		bestAny      *candidatePath
	)

	better := func(cand, cur *candidatePath) bool {
		if cur == nil {
			return true
		}
		if math.Abs(cand.score-cur.score) > 1e-9 {
			return cand.score > cur.score
		}
		if cand.lane.inFlight != cur.lane.inFlight {
			return cand.lane.inFlight < cur.lane.inFlight
		}
		if cand.peer.inFlight != cur.peer.inFlight {
			return cand.peer.inFlight < cur.peer.inFlight
		}
		if cand.lane.srtt != cur.lane.srtt {
			return cand.lane.srtt < cur.lane.srtt
		}
		if cand.peer.peerID != cur.peer.peerID {
			return cand.peer.peerID < cur.peer.peerID
		}
		return cand.lane.index < cur.lane.index
	}

	for _, peerID := range s.peerOrder {
		p := s.peers[peerID]
		if p == nil || !p.online || p.quarantined {
			continue
		}
		if !p.backoffUntil.IsZero() && now.Before(p.backoffUntil) {
			continue
		}
		peerAlreadyUsed := false
		for _, att := range excludeAttempts {
			if att.peerID == peerID {
				peerAlreadyUsed = true
				break
			}
		}
		for _, l := range p.lanes {
			if !s.isLaneEligibleLocked(p, l, now) {
				continue
			}
			laneAlreadyUsed := false
			for _, att := range excludeAttempts {
				if att.peerID == peerID && att.lane == l.index {
					laneAlreadyUsed = true
					break
				}
			}
			if laneAlreadyUsed {
				continue
			}
			cand := &candidatePath{
				peer:  p,
				lane:  l,
				score: s.scoreLaneLocked(p, l, now),
			}
			if !peerAlreadyUsed && better(cand, bestDistinct) {
				bestDistinct = cand
			}
			if better(cand, bestAny) {
				bestAny = cand
			}
		}
	}

	if preferDistinctPeer && bestDistinct != nil {
		return bestDistinct.peer, bestDistinct.lane, true
	}
	if bestDistinct != nil {
		return bestDistinct.peer, bestDistinct.lane, true
	}
	if bestAny != nil {
		return bestAny.peer, bestAny.lane, true
	}
	return nil, nil, false
}

func (s *MultipathPacketScheduler) dispatchAttemptLocked(ch *schedulerChunk, p *schedulerPeer, l *schedulerLane, now time.Time, isHedge bool) PacketAssignment {
	if l.inFlight == 0 && l.rateWindowBytes == 0 && l.rateWindowStart.IsZero() {
		l.rateWindowStart = now
	} else if l.inFlight == 0 && l.rateWindowBytes == 0 && !l.lastAckAt.IsZero() {
		idleFloor := max(2*l.srtt, 20*time.Millisecond)
		if now.Sub(l.lastAckAt) > idleFloor {
			l.rateWindowStart = now
		}
	}

	s.nextAttemptID++
	ch.totalSent++
	if isHedge {
		ch.hedgeCount++
		s.totalHedgesIssued++
	}
	rto := s.computeRTOLocked(l.srtt, l.rttvar)
	l.rto = rto
	att := &schedulerAttempt{
		id:           s.nextAttemptID,
		chunkSeq:     ch.seq,
		sizeBytes:    ch.sizeBytes,
		peerID:       p.peerID,
		lane:         l.index,
		attemptNum:   ch.totalSent,
		isHedge:      isHedge,
		dispatchedAt: now,
		deadline:     now.Add(rto),
		pathSRTT:     l.srtt,
	}
	ch.attempts = append(ch.attempts, att)
	s.inFlightChunks[ch.seq] = ch
	s.activeAttempts[att.id] = att
	l.inFlight++
	p.inFlight++

	return PacketAssignment{
		AttemptID:    att.id,
		ChunkSeq:     att.chunkSeq,
		SizeBytes:    att.sizeBytes,
		PeerID:       att.peerID,
		Lane:         att.lane,
		IsHedge:      att.isHedge,
		AttemptNum:   att.attemptNum,
		DispatchedAt: att.dispatchedAt,
		Deadline:     att.deadline,
		PathSRTT:     att.pathSRTT,
	}
}

// NextAssignments sweeps expired attempt deadlines, recovers stalled in-flight
// chunks past 2x SRTT, dynamically stripes pending chunks across the highest-capacity
// unblocked (peer, lane) pairs, and performs hedged tail-packet stealing onto
// faster peers/lanes when the pending queue drains.
// Passing maxCount <= 0 schedules until all unblocked cwnd slots or work are filled.
func (s *MultipathPacketScheduler) NextAssignments(now time.Time, maxCount int) []PacketAssignment {
	s.mu.Lock()
	defer s.mu.Unlock()

	now = s.nowOrDefault(now)
	_ = s.sweepTimeoutsLocked(now)

	var assignments []PacketAssignment
	atLimit := func() bool {
		return maxCount > 0 && len(assignments) >= maxCount
	}

	// Phase 1: Stall-recovery hedging for in-flight chunks whose active attempts
	// have all exceeded 2x their assigned path SRTT.
	if len(s.inFlightChunks) > 0 && !atLimit() {
		seqs := s.sortedInFlightSeqsLocked()
		for _, seq := range seqs {
			if atLimit() {
				break
			}
			ch := s.inFlightChunks[seq]
			if ch == nil || ch.verified || len(ch.attempts) == 0 || ch.hedgeCount >= s.cfg.MaxHedgesPerChunk {
				continue
			}
			if !s.allAttemptsExceededSelfHedgeLocked(ch, now) {
				continue
			}
			p, l, ok := s.selectBestCandidateLocked(now, ch.attempts, true)
			if !ok {
				continue
			}
			assignments = append(assignments, s.dispatchAttemptLocked(ch, p, l, now, true))
		}
	}

	// Phase 2: Dynamic striping of fresh pending chunks (lowest seq first).
	for s.pendingHeap.Len() > 0 && !atLimit() {
		p, l, ok := s.selectBestCandidateLocked(now, nil, false)
		if !ok {
			break
		}
		seq := heap.Pop(&s.pendingHeap).(uint64)
		ch := s.chunks[seq]
		if ch == nil || ch.verified {
			continue
		}
		ch.inPending = false
		assignments = append(assignments, s.dispatchAttemptLocked(ch, p, l, now, false))
	}

	// Phase 3: Hedged tail-packet stealing onto strictly faster peers/lanes when
	// no unattempted pending chunks remain and active attempts exceed 2x candidate SRTT.
	if s.pendingHeap.Len() == 0 && len(s.inFlightChunks) > 0 && !atLimit() {
		seqs := s.sortedInFlightSeqsLocked()
		for _, seq := range seqs {
			if atLimit() {
				break
			}
			ch := s.inFlightChunks[seq]
			if ch == nil || ch.verified || len(ch.attempts) == 0 || ch.hedgeCount >= s.cfg.MaxHedgesPerChunk {
				continue
			}
			p, l, ok := s.selectBestCandidateLocked(now, ch.attempts, true)
			if !ok {
				continue
			}
			if !s.eligibleForFastTailStealLocked(ch, l, now) {
				continue
			}
			assignments = append(assignments, s.dispatchAttemptLocked(ch, p, l, now, true))
		}
	}

	return assignments
}

func (s *MultipathPacketScheduler) sortedInFlightSeqsLocked() []uint64 {
	seqs := make([]uint64, 0, len(s.inFlightChunks))
	for seq := range s.inFlightChunks {
		seqs = append(seqs, seq)
	}
	slices.Sort(seqs)
	return seqs
}

func (s *MultipathPacketScheduler) allAttemptsExceededSelfHedgeLocked(ch *schedulerChunk, now time.Time) bool {
	if len(ch.attempts) == 0 {
		return false
	}
	for _, att := range ch.attempts {
		srtt := att.pathSRTT
		if srtt <= 0 {
			srtt = s.cfg.InitialRTT
		}
		thresh := time.Duration(float64(srtt) * s.cfg.HedgeRTTMultiplier)
		if now.Sub(att.dispatchedAt) < thresh {
			return false
		}
	}
	return true
}

func (s *MultipathPacketScheduler) eligibleForFastTailStealLocked(ch *schedulerChunk, candLane *schedulerLane, now time.Time) bool {
	if len(ch.attempts) == 0 || candLane == nil {
		return false
	}
	candSRTT := candLane.srtt
	if candSRTT <= 0 {
		candSRTT = s.cfg.InitialRTT
	}
	thresh := time.Duration(float64(candSRTT) * s.cfg.HedgeRTTMultiplier)
	for _, att := range ch.attempts {
		attSRTT := att.pathSRTT
		if attSRTT <= 0 {
			attSRTT = s.cfg.InitialRTT
		}
		// Only fast-steal onto a path at least 2x faster than every active attempt's path.
		if candSRTT*2 > attSRTT {
			return false
		}
		if now.Sub(att.dispatchedAt) < thresh {
			return false
		}
	}
	return true
}
