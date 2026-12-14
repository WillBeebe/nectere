package comlinkbridge

import (
	"container/heap"
	"math"
	"slices"
	"sort"
	"strings"
	"time"
)

// SweepTimeouts expires all in-flight attempts whose Deadline <= now, applying
// AIMD multiplicative decrease and re-queuing orphaned chunks.
func (s *MultipathPacketScheduler) SweepTimeouts(now time.Time) []LossResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sweepTimeoutsLocked(s.nowOrDefault(now))
}

func (s *MultipathPacketScheduler) sweepTimeoutsLocked(now time.Time) []LossResult {
	if len(s.activeAttempts) == 0 {
		return nil
	}
	var expiredIDs []uint64
	for id, att := range s.activeAttempts {
		if !now.Before(att.deadline) {
			expiredIDs = append(expiredIDs, id)
		}
	}
	if len(expiredIDs) == 0 {
		return nil
	}
	slices.Sort(expiredIDs)
	out := make([]LossResult, 0, len(expiredIDs))
	for _, id := range expiredIDs {
		s.totalTimeouts++
		out = append(out, s.markLossLocked(id, now, true))
	}
	return out
}

// MarkAck records a verified acknowledgement for attemptID at now, updating SRTT,
// RTTVAR, EWMA throughput, AIMD cwnd, and peer health score, and cleanly
// cancelling any duplicate in-flight attempts for the same chunk.
func (s *MultipathPacketScheduler) MarkAck(attemptID uint64, now time.Time) AckResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.markAckLocked(attemptID, s.nowOrDefault(now))
}

// MarkAckChunk finds the active attempt matching (chunkSeq, peerID, lane) and
// delegates to MarkAck. If the chunk is already verified, returns Duplicate=true.
func (s *MultipathPacketScheduler) MarkAckChunk(chunkSeq uint64, peerID string, lane int, now time.Time) AckResult {
	peerID = strings.TrimSpace(peerID)
	s.mu.Lock()
	defer s.mu.Unlock()
	now = s.nowOrDefault(now)

	ch := s.chunks[chunkSeq]
	if ch == nil {
		return AckResult{Unknown: true, ChunkSeq: chunkSeq, PeerID: peerID, Lane: lane}
	}
	if ch.verified {
		return AckResult{Duplicate: true, Cancelled: true, ChunkSeq: chunkSeq, PeerID: peerID, Lane: lane}
	}
	for _, att := range ch.attempts {
		if att.peerID == peerID && att.lane == lane {
			return s.markAckLocked(att.id, now)
		}
	}
	return AckResult{Unknown: true, ChunkSeq: chunkSeq, PeerID: peerID, Lane: lane}
}

func (s *MultipathPacketScheduler) markAckLocked(attemptID uint64, now time.Time) AckResult {
	att := s.activeAttempts[attemptID]
	if att == nil {
		if rec, ok := s.cancelledAttempts[attemptID]; ok {
			return AckResult{
				Duplicate: true,
				Cancelled: true,
				ChunkSeq:  rec.chunkSeq,
				PeerID:    rec.peerID,
				Lane:      rec.lane,
			}
		}
		return AckResult{Unknown: true}
	}

	s.removeAttemptLocked(att)
	rtt := now.Sub(att.dispatchedAt)
	if rtt < DefaultSchedulerMinRTT {
		rtt = DefaultSchedulerMinRTT
	}

	p := s.peers[att.peerID]
	var l *schedulerLane
	if p != nil && att.lane >= 0 && att.lane < len(p.lanes) {
		l = p.lanes[att.lane]
	}

	ch := s.chunks[att.chunkSeq]
	if ch == nil || ch.verified {
		return AckResult{
			Duplicate: true,
			Cancelled: true,
			ChunkSeq:  att.chunkSeq,
			PeerID:    att.peerID,
			Lane:      att.lane,
			RTTSample: rtt,
		}
	}

	// Update winner path metrics.
	if p != nil && l != nil {
		s.recordPathSuccessLocked(p, l, att.sizeBytes, rtt, now)
	}

	ch.verified = true
	s.verifiedCount++
	delete(s.inFlightChunks, ch.seq)

	// Cleanly cancel all remaining duplicate in-flight attempts for this chunk.
	var cancelled []CancelledAttempt
	if len(ch.attempts) > 0 {
		remaining := append([]*schedulerAttempt(nil), ch.attempts...)
		cancelled = make([]CancelledAttempt, 0, len(remaining))
		for _, dup := range remaining {
			s.recordCancelledAttemptLocked(dup)
			s.removeAttemptLocked(dup)
			s.totalCancelledDups++
			s.applyHedgeLossPenaltyLocked(dup, now)
			cancelled = append(cancelled, CancelledAttempt{
				AttemptID:    dup.id,
				ChunkSeq:     dup.chunkSeq,
				PeerID:       dup.peerID,
				Lane:         dup.lane,
				DispatchedAt: dup.dispatchedAt,
			})
		}
	}

	return AckResult{
		Accepted:            true,
		ChunkSeq:            att.chunkSeq,
		PeerID:              att.peerID,
		Lane:                att.lane,
		RTTSample:           rtt,
		CancelledDuplicates: cancelled,
	}
}

func (s *MultipathPacketScheduler) recordPathSuccessLocked(p *schedulerPeer, l *schedulerLane, ackBytes int, rtt time.Duration, now time.Time) {
	// 1. RFC 6298 SRTT & RTTVAR
	if !l.hasRTT {
		l.srtt = rtt
		l.rttvar = rtt / 2
		l.hasRTT = true
	} else {
		diff := l.srtt - rtt
		if diff < 0 {
			diff = -diff
		}
		beta := s.cfg.RTTBeta
		alpha := s.cfg.RTTAlpha
		l.rttvar = time.Duration((1-beta)*float64(l.rttvar) + beta*float64(diff))
		l.srtt = time.Duration((1-alpha)*float64(l.srtt) + alpha*float64(rtt))
		if l.srtt < DefaultSchedulerMinRTT {
			l.srtt = DefaultSchedulerMinRTT
		}
	}
	l.rto = s.computeRTOLocked(l.srtt, l.rttvar)

	// 2. AIMD cwnd: slow-start (cwnd < ssthresh) vs additive increase (cwnd >= ssthresh)
	if l.cwnd < l.ssthresh {
		l.cwnd = clampFloat(l.cwnd+1.0, s.cfg.MinCwnd, s.cfg.MaxCwnd)
	} else {
		inc := s.cfg.AdditiveIncrease / math.Max(l.cwnd, 1.0)
		l.cwnd = clampFloat(l.cwnd+inc, s.cfg.MinCwnd, s.cfg.MaxCwnd)
	}

	// 3. Windowed EWMA throughput
	if ackBytes <= 0 {
		ackBytes = s.cfg.DefaultChunkBytes
	}
	l.totalAcks++
	l.totalBytesAcked += uint64(ackBytes)
	l.consecutiveLosses = 0
	l.backoffUntil = time.Time{}

	if l.rateWindowStart.IsZero() {
		l.rateWindowStart = now.Add(-rtt)
	}
	l.rateWindowBytes += uint64(ackBytes)
	windowDur := now.Sub(l.rateWindowStart)
	flushThreshold := time.Duration(float64(max(l.srtt, time.Millisecond)) * 0.85)
	if !l.hasThroughput {
		effDur := max(windowDur, rtt)
		sampleBPS := float64(l.rateWindowBytes) / effDur.Seconds()
		l.ewmaThroughputBPS = sampleBPS
		l.hasThroughput = true
		l.rateWindowBytes = 0
		l.rateWindowStart = now
	} else if windowDur >= flushThreshold && windowDur >= DefaultSchedulerMinRTT {
		sampleBPS := float64(l.rateWindowBytes) / windowDur.Seconds()
		gamma := s.cfg.ThroughputAlpha
		l.ewmaThroughputBPS = (1-gamma)*l.ewmaThroughputBPS + gamma*sampleBPS
		l.rateWindowBytes = 0
		l.rateWindowStart = now
	}
	l.lastAckAt = now

	// 4. Peer health recovery
	p.totalAcks++
	p.consecutiveLosses = 0
	p.backoffUntil = time.Time{}
	p.lossRateEWMA *= 0.90
	p.healthScore = s.computePeerHealthLocked(p, true)
}

func (s *MultipathPacketScheduler) computePeerHealthLocked(p *schedulerPeer, recover bool) float64 {
	if p.quarantined {
		return 0.0
	}
	maxCap := 1.0
	if p.totalInvalidSigs > 0 {
		maxCap = math.Max(0.10, 1.0-0.35*float64(p.totalInvalidSigs))
	}
	target := clampFloat((1.0-1.5*p.lossRateEWMA)*math.Pow(0.85, float64(min(p.consecutiveLosses, 10))), 0.02, maxCap)
	if recover {
		if p.healthScore < target {
			next := p.healthScore + 0.15*(target-p.healthScore)
			if target-next < 0.01 && p.lossRateEWMA < 0.01 {
				next = target
			}
			return clampFloat(next, 0.02, maxCap)
		}
		return clampFloat(p.healthScore, 0.02, maxCap)
	}
	return clampFloat(min(p.healthScore, target), 0.02, maxCap)
}

func (s *MultipathPacketScheduler) applyHedgeLossPenaltyLocked(dup *schedulerAttempt, now time.Time) {
	p := s.peers[dup.peerID]
	if p == nil || dup.lane < 0 || dup.lane >= len(p.lanes) {
		return
	}
	l := p.lanes[dup.lane]

	// Flush pending bytes before decaying throughput so prior burst isn't lost.
	if l.rateWindowBytes > 0 && !l.lastAckAt.IsZero() && l.lastAckAt.After(l.rateWindowStart) {
		dur := max(l.lastAckAt.Sub(l.rateWindowStart), l.srtt, DefaultSchedulerMinRTT)
		sampleBPS := float64(l.rateWindowBytes) / dur.Seconds()
		if !l.hasThroughput {
			l.ewmaThroughputBPS = sampleBPS
			l.hasThroughput = true
		} else {
			gamma := s.cfg.ThroughputAlpha
			l.ewmaThroughputBPS = (1-gamma)*l.ewmaThroughputBPS + gamma*sampleBPS
		}
		l.rateWindowBytes = 0
		l.rateWindowStart = now
	}

	// Multiplicative decrease on slow/stalled lane.
	l.ssthresh = clampFloat(l.cwnd*s.cfg.MultiplicativeDecrease, s.cfg.MinCwnd, s.cfg.MaxCwnd)
	l.cwnd = clampFloat(l.cwnd*s.cfg.MultiplicativeDecrease, s.cfg.MinCwnd, s.cfg.MaxCwnd)
	if l.hasThroughput {
		l.ewmaThroughputBPS *= s.cfg.MultiplicativeDecrease
	}

	// Only count as consecutive drop/backoff if this duplicate exceeded 2x its OWN path SRTT
	// (indicating a blackholed/dropped path rather than a merely slower healthy backup).
	selfHedgeThresh := time.Duration(float64(max(dup.pathSRTT, DefaultSchedulerMinRTT)) * s.cfg.HedgeRTTMultiplier)
	if now.Sub(dup.dispatchedAt) >= selfHedgeThresh {
		l.consecutiveLosses++
		l.totalLosses++
		p.totalLosses++
		p.consecutiveLosses++
		p.lossRateEWMA = clampFloat(0.85*p.lossRateEWMA+0.15, 0, 1)
		p.healthScore = s.computePeerHealthLocked(p, false)
		if p.consecutiveLosses >= s.cfg.LossBackoffThreshold {
			if until := now.Add(s.computeBackoffLocked(p.consecutiveLosses - s.cfg.LossBackoffThreshold)); until.After(p.backoffUntil) {
				p.backoffUntil = until
			}
		}
	}
}

func (s *MultipathPacketScheduler) computeBackoffLocked(exponent int) time.Duration {
	shift := min(max(exponent, 0), 8)
	return min(s.cfg.BaseBackoff<<shift, s.cfg.MaxBackoff)
}

// MarkLoss records a packet loss or timeout for attemptID, applies AIMD
// multiplicative decrease and exponential backoff on repeated drops, and
// re-queues the chunk if no other in-flight attempt remains.
func (s *MultipathPacketScheduler) MarkLoss(attemptID uint64, now time.Time) LossResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.markLossLocked(attemptID, s.nowOrDefault(now), false)
}

func (s *MultipathPacketScheduler) markLossLocked(attemptID uint64, now time.Time, timedOut bool) LossResult {
	att := s.activeAttempts[attemptID]
	if att == nil {
		if rec, ok := s.cancelledAttempts[attemptID]; ok {
			return LossResult{
				Duplicate: true,
				ChunkSeq:  rec.chunkSeq,
				PeerID:    rec.peerID,
				Lane:      rec.lane,
				AttemptID: attemptID,
			}
		}
		return LossResult{AttemptID: attemptID}
	}

	s.removeAttemptLocked(att)
	if timedOut {
		s.recordCancelledAttemptLocked(att)
	}

	var newCwnd float64
	var backedOff bool
	p := s.peers[att.peerID]
	if p != nil && att.lane >= 0 && att.lane < len(p.lanes) {
		l := p.lanes[att.lane]
		l.ssthresh = clampFloat(l.cwnd*s.cfg.MultiplicativeDecrease, s.cfg.MinCwnd, s.cfg.MaxCwnd)
		l.cwnd = clampFloat(l.cwnd*s.cfg.MultiplicativeDecrease, s.cfg.MinCwnd, s.cfg.MaxCwnd)
		if l.hasThroughput {
			l.ewmaThroughputBPS *= s.cfg.MultiplicativeDecrease
		}
		l.totalLosses++
		l.consecutiveLosses++
		newCwnd = l.cwnd

		p.totalLosses++
		p.consecutiveLosses++
		p.lossRateEWMA = clampFloat(0.85*p.lossRateEWMA+0.15, 0, 1)
		p.healthScore = s.computePeerHealthLocked(p, false)

		if p.consecutiveLosses >= s.cfg.LossBackoffThreshold {
			if until := now.Add(s.computeBackoffLocked(p.consecutiveLosses - s.cfg.LossBackoffThreshold)); until.After(p.backoffUntil) {
				p.backoffUntil = until
			}
			backedOff = true
		}
		if l.consecutiveLosses >= s.cfg.LossBackoffThreshold {
			if until := now.Add(s.computeBackoffLocked(l.consecutiveLosses - s.cfg.LossBackoffThreshold)); until.After(l.backoffUntil) {
				l.backoffUntil = until
			}
		}
	}

	requeued := false
	ch := s.chunks[att.chunkSeq]
	if ch != nil && !ch.verified && len(ch.attempts) == 0 && !ch.inPending {
		ch.inPending = true
		heap.Push(&s.pendingHeap, ch.seq)
		requeued = true
	}

	return LossResult{
		Recorded:  true,
		TimedOut:  timedOut,
		ChunkSeq:  att.chunkSeq,
		PeerID:    att.peerID,
		Lane:      att.lane,
		AttemptID: attemptID,
		Requeued:  requeued,
		BackedOff: backedOff,
		NewCwnd:   newCwnd,
	}
}

// MarkInvalidSignature flags an invalid cryptographic signature (or corrupt
// chunk payload) from peerID (optionally tied to attemptID). It never marks the
// chunk verified, immediately slashes health/cwnd + applies backoff, re-queues
// the affected chunk, and quarantines the peer once ByzantineQuarantineThreshold
// is reached (cancelling and re-queuing all remaining in-flight chunks on it).
func (s *MultipathPacketScheduler) MarkInvalidSignature(peerID string, lane int, attemptID uint64, now time.Time, reason string) InvalidSignatureResult {
	peerID = strings.TrimSpace(peerID)
	reason = strings.TrimSpace(reason)

	s.mu.Lock()
	defer s.mu.Unlock()
	now = s.nowOrDefault(now)

	var chunkSeq uint64
	var requeued []uint64
	var cancelled []CancelledAttempt

	if attemptID != 0 {
		if att := s.activeAttempts[attemptID]; att != nil {
			peerID = att.peerID
			lane = att.lane
			chunkSeq = att.chunkSeq
			s.recordCancelledAttemptLocked(att)
			s.removeAttemptLocked(att)
			cancelled = append(cancelled, CancelledAttempt{
				AttemptID:    att.id,
				ChunkSeq:     att.chunkSeq,
				PeerID:       att.peerID,
				Lane:         att.lane,
				DispatchedAt: att.dispatchedAt,
			})
			if ch := s.chunks[att.chunkSeq]; ch != nil && !ch.verified && len(ch.attempts) == 0 && !ch.inPending {
				ch.inPending = true
				heap.Push(&s.pendingHeap, ch.seq)
				requeued = append(requeued, ch.seq)
			}
		} else if rec, ok := s.cancelledAttempts[attemptID]; ok {
			if peerID == "" {
				peerID = rec.peerID
			}
			if lane < 0 {
				lane = rec.lane
			}
			chunkSeq = rec.chunkSeq
		}
	}

	p := s.peers[peerID]
	if p == nil {
		return InvalidSignatureResult{
			PeerID:            peerID,
			Lane:              lane,
			AttemptID:         attemptID,
			ChunkSeq:          chunkSeq,
			RequeuedChunks:    requeued,
			CancelledAttempts: cancelled,
		}
	}

	wasQuarantined := p.quarantined
	p.totalInvalidSigs++
	p.consecutiveInvalidSig++
	p.lossRateEWMA = clampFloat(0.70*p.lossRateEWMA+0.30, 0, 1)
	p.healthScore = clampFloat(p.healthScore*0.40-0.15, 0.0, 1.0)

	if lane >= 0 && lane < len(p.lanes) {
		l := p.lanes[lane]
		l.cwnd = s.cfg.MinCwnd
		l.ssthresh = s.cfg.MinCwnd
		l.ewmaThroughputBPS *= 0.25
		l.totalLosses++
		l.consecutiveLosses++
	}

	if until := now.Add(s.computeBackoffLocked(p.consecutiveInvalidSig - 1)); until.After(p.backoffUntil) {
		p.backoffUntil = until
	}

	newlyQuarantined := false
	if int(p.totalInvalidSigs) >= s.cfg.ByzantineQuarantineThreshold ||
		p.consecutiveInvalidSig >= s.cfg.ByzantineQuarantineThreshold {
		if !wasQuarantined {
			newlyQuarantined = true
			p.quarantinedAt = now
		}
		p.quarantined = true
		if reason != "" {
			p.quarantineReason = reason
		} else if p.quarantineReason == "" {
			p.quarantineReason = "byzantine: repeated invalid signatures"
		}
		p.healthScore = 0.0
		s.abortPeerAttemptsLocked(p, &requeued, &cancelled)
	}

	return InvalidSignatureResult{
		Recorded:              true,
		PeerID:                p.peerID,
		Lane:                  lane,
		AttemptID:             attemptID,
		ChunkSeq:              chunkSeq,
		TotalInvalidSigs:      p.totalInvalidSigs,
		ConsecutiveInvalidSig: p.consecutiveInvalidSig,
		HealthScore:           p.healthScore,
		Quarantined:           p.quarantined,
		NewlyQuarantined:      newlyQuarantined,
		RequeuedChunks:        requeued,
		CancelledAttempts:     cancelled,
	}
}

func (s *MultipathPacketScheduler) removeAttemptLocked(att *schedulerAttempt) {
	if att == nil {
		return
	}
	delete(s.activeAttempts, att.id)
	if ch := s.chunks[att.chunkSeq]; ch != nil {
		for i, cur := range ch.attempts {
			if cur == att {
				ch.attempts = append(ch.attempts[:i], ch.attempts[i+1:]...)
				break
			}
		}
		if len(ch.attempts) == 0 {
			delete(s.inFlightChunks, ch.seq)
		}
	}
	if p := s.peers[att.peerID]; p != nil {
		if p.inFlight > 0 {
			p.inFlight--
		}
		if att.lane >= 0 && att.lane < len(p.lanes) && p.lanes[att.lane].inFlight > 0 {
			p.lanes[att.lane].inFlight--
		}
	}
}

func (s *MultipathPacketScheduler) recordCancelledAttemptLocked(att *schedulerAttempt) {
	if att == nil {
		return
	}
	if _, exists := s.cancelledAttempts[att.id]; exists {
		return
	}
	if len(s.cancelledOrder) >= maxTrackedCancelledAttempts {
		evict := s.cancelledOrder[0]
		s.cancelledOrder = s.cancelledOrder[1:]
		delete(s.cancelledAttempts, evict)
	}
	s.cancelledOrder = append(s.cancelledOrder, att.id)
	s.cancelledAttempts[att.id] = cancelledAttemptRecord{
		attemptID:    att.id,
		chunkSeq:     att.chunkSeq,
		peerID:       att.peerID,
		lane:         att.lane,
		dispatchedAt: att.dispatchedAt,
	}
}

func (s *MultipathPacketScheduler) abortPeerAttemptsLocked(p *schedulerPeer, requeuedOut *[]uint64, cancelledOut *[]CancelledAttempt) {
	if p == nil {
		return
	}
	s.abortAttemptsMatchingLocked(func(att *schedulerAttempt) bool {
		return att.peerID == p.peerID
	}, requeuedOut, cancelledOut)
}

func (s *MultipathPacketScheduler) abortLaneAttemptsLocked(peerID string, lane int) {
	s.abortAttemptsMatchingLocked(func(att *schedulerAttempt) bool {
		return att.peerID == peerID && att.lane == lane
	}, nil, nil)
}

func (s *MultipathPacketScheduler) abortAttemptsMatchingLocked(match func(*schedulerAttempt) bool, requeuedOut *[]uint64, cancelledOut *[]CancelledAttempt) {
	var toAbort []*schedulerAttempt
	for _, att := range s.activeAttempts {
		if match(att) {
			toAbort = append(toAbort, att)
		}
	}
	sort.Slice(toAbort, func(i, j int) bool { return toAbort[i].id < toAbort[j].id })
	for _, att := range toAbort {
		s.recordCancelledAttemptLocked(att)
		s.removeAttemptLocked(att)
		if cancelledOut != nil {
			*cancelledOut = append(*cancelledOut, CancelledAttempt{
				AttemptID:    att.id,
				ChunkSeq:     att.chunkSeq,
				PeerID:       att.peerID,
				Lane:         att.lane,
				DispatchedAt: att.dispatchedAt,
			})
		}
		if ch := s.chunks[att.chunkSeq]; ch != nil && !ch.verified && len(ch.attempts) == 0 && !ch.inPending {
			ch.inPending = true
			heap.Push(&s.pendingHeap, ch.seq)
			if requeuedOut != nil {
				*requeuedOut = append(*requeuedOut, ch.seq)
			}
		}
	}
}
