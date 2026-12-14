package comlinkbridge

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"time"
)

func (r *PacketRouter) handleWant(ctx context.Context, del MeshPacketDelivery, frame MeshPacketFrame, now time.Time) {
	want := frame.Envelope.Want
	r.stats.wantsReceived.Add(1)
	sk := routerStreamKey{SwarmID: want.SwarmID, StreamID: want.StreamID}

	pol := r.effectiveKindPolicy(del.FromPeer)
	var (
		streamKind PacketKind
		hasKind    bool
	)
	if pol != nil {
		streamKind, hasKind = r.lookupStreamKind(sk)
		if hasKind {
			if err := pol.Allows(streamKind); err != nil {
				r.recordKindPolicyReject(ctx, want.SwarmID, want.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "want stream kind denied by policy", err)
				return
			}
		}
	}

	budget := uint64(defaultRouterWantFanoutCap)
	if want.MaxPackets > 0 && want.MaxPackets < budget {
		budget = want.MaxPackets
	}
	var missing []uint64
	var replies []SignedPacket
	var consumed uint64

	for _, rng := range want.Ranges {
		for seq := rng.Start; seq < rng.End && consumed < budget; seq++ {
			consumed++
			if pkt, ok, err := r.cache.Get(want.SwarmID, want.StreamID, seq); err == nil && ok {
				replies = append(replies, pkt)
				continue
			}
			missing = append(missing, seq)
		}
		if consumed >= budget {
			break
		}
	}

	if pol != nil {
		for _, pkt := range replies {
			if !hasKind {
				streamKind = pkt.Kind
				hasKind = true
			}
			if err := pol.Allows(pkt.Kind); err != nil {
				r.recordKindPolicyReject(ctx, want.SwarmID, want.StreamID, pkt.Seq, del.FromPeer, del.Lane, frame.AttemptID, "want cached packet kind denied by policy", err)
				return
			}
		}
		if hasKind {
			r.recordStreamKind(sk, streamKind)
		} else if len(pol.AllowedKinds) > 0 {
			r.recordKindPolicyReject(ctx, want.SwarmID, want.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "want denied: unknown stream kind under allowlist policy", ErrPacketKindDenied)
			return
		}
	}

	// Serve any locally cached packets immediately back to the requesting neighbor.
	for _, pkt := range replies {
		r.stats.packetsServedFromCache.Add(1)
		replyMsgID := r.nextMsgID("hit")
		replyFrame := MeshPacketFrame{
			Envelope:   NewPacketDataEnvelope(replyMsgID, now.UnixMilli(), pkt),
			MsgID:      replyMsgID,
			OriginPeer: r.nodeID,
			FromPeer:   r.nodeID,
			TargetPeer: del.FromPeer,
			Lane:       del.Lane,
			AttemptID:  frame.AttemptID,
			HopTTL:     1,
			HopCount:   0,
			RoutePath:  []string{r.nodeID},
		}
		_ = r.transport.Send(ctx, del.FromPeer, del.Lane, replyFrame)
	}

	if len(missing) == 0 || frame.HopTTL <= 1 {
		return
	}

	origin := frame.OriginPeer
	if origin == "" {
		origin = del.FromPeer
	}
	byUpstream := make(map[string][]uint64)

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.evictExpiredPendingWantsLocked(now)
	if !hasKind {
		streamKind, hasKind = r.lookupStreamKindLocked(sk)
	}
	neighbors := r.transport.Peers()
	for _, seq := range missing {
		seqKey := routerSeqKey{SwarmID: want.SwarmID, StreamID: want.StreamID, Seq: seq}
		waiters := r.pendingWants[seqKey]
		alreadyWaiting := false
		for i := range waiters {
			if waiters[i].peer == del.FromPeer && waiters[i].lane == del.Lane {
				waiters[i].attemptID = frame.AttemptID
				waiters[i].expiresAt = now.Add(r.cfg.PendingWantTTL)
				waiters[i].hopTTL = frame.HopTTL - 1
				alreadyWaiting = true
				break
			}
		}
		if !alreadyWaiting {
			r.pendingWants[seqKey] = append(waiters, pendingWantWaiter{
				peer:       del.FromPeer,
				lane:       del.Lane,
				attemptID:  frame.AttemptID,
				originPeer: origin,
				routePath:  slices.Clone(frame.RoutePath),
				hopTTL:     frame.HopTTL - 1,
				hopCount:   frame.HopCount + 1,
				expiresAt:  now.Add(r.cfg.PendingWantTTL),
			})
		}

		// Suppress duplicate upstream forwarding across diamond/cycle paths while allowing
		// legitimate retries from an existing waiter after a brief cooldown (15ms).
		wantDedupKey := fmt.Sprintf("%s\x00%s\x00%d\x00%s", want.SwarmID, want.StreamID, seq, origin)
		if up := r.upstreamWants[seqKey]; up != nil && now.Before(up.expiresAt) {
			if !alreadyWaiting || now.Sub(up.lastSentAt) < 15*time.Millisecond {
				r.seenWants.checkAndMark(wantDedupKey, now)
				r.stats.loopsSuppressed.Add(1)
				continue
			}
			// Legitimate retry after drop/timeout: rotate away from previously tried upstream if others exist.
		}
		r.seenWants.checkAndMark(wantDedupKey, now)

		upEntry := r.upstreamWants[seqKey]
		var exclude map[string]bool
		if upEntry != nil && len(upEntry.triedPeers) > 0 {
			exclude = upEntry.triedPeers
		}
		chosenUp := r.pickUpstreamPeersLocked(sk, seq, streamKind, hasKind, neighbors, del.FromPeer, frame.RoutePath, origin, exclude)
		if len(chosenUp) == 0 && len(exclude) > 0 {
			// All upstream paths were previously tried (e.g. packet loss on single path): allow retrying all valid upstreams.
			chosenUp = r.pickUpstreamPeersLocked(sk, seq, streamKind, hasKind, neighbors, del.FromPeer, frame.RoutePath, origin, nil)
		}
		if len(chosenUp) == 0 {
			continue
		}
		if upEntry == nil {
			upEntry = &activeUpstreamWant{
				triedPeers: make(map[string]bool),
			}
			r.upstreamWants[seqKey] = upEntry
		}
		upEntry.hopTTL = frame.HopTTL - 1
		upEntry.hopCount = frame.HopCount + 1
		upEntry.routePath = slices.Clone(frame.RoutePath)
		upEntry.originPeer = origin
		upEntry.lastSentAt = now
		upEntry.expiresAt = now.Add(r.cfg.PendingWantTTL)
		for _, u := range chosenUp {
			upEntry.triedPeers[u] = true
			upEntry.lastPeer = u
			byUpstream[u] = append(byUpstream[u], seq)
		}
	}
	r.mu.Unlock()

	for upPeer, seqs := range byUpstream {
		ranges := seqsToPacketRanges(seqs)
		if len(ranges) == 0 {
			continue
		}
		subWant, wErr := NewPacketWant(want.StreamID, want.SwarmID, ranges, uint64(len(seqs)), now.UnixMilli())
		if wErr != nil {
			continue
		}
		fwd := MeshPacketFrame{
			Envelope:   NewPacketWantEnvelope(r.nextMsgID("fw"), now.UnixMilli(), subWant),
			MsgID:      r.nextMsgID("fw"),
			OriginPeer: origin,
			FromPeer:   r.nodeID,
			TargetPeer: upPeer,
			Lane:       del.Lane,
			HopTTL:     frame.HopTTL - 1,
			HopCount:   frame.HopCount + 1,
			RoutePath:  append(slices.Clone(frame.RoutePath), r.nodeID),
		}
		if r.transport.Send(ctx, upPeer, del.Lane, fwd) == nil {
			r.stats.wantsForwarded.Add(1)
		}
	}
}

func (r *PacketRouter) failoverPendingWantUpstream(ctx context.Context, swarmID, streamID string, seq uint64, badPeer string, now time.Time) {
	seqKey := routerSeqKey{SwarmID: swarmID, StreamID: streamID, Seq: seq}
	sk := routerStreamKey{SwarmID: swarmID, StreamID: streamID}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	waiters := r.pendingWants[seqKey]
	if len(waiters) == 0 {
		r.mu.Unlock()
		return
	}
	streamKind, hasKind := r.lookupStreamKindLocked(sk)
	if hasKind {
		hasAllowedWaiter := false
		for _, w := range waiters {
			if r.checkPeerKindLocked(w.peer, streamKind) == nil {
				hasAllowedWaiter = true
				break
			}
		}
		if !hasAllowedWaiter {
			delete(r.pendingWants, seqKey)
			r.mu.Unlock()
			return
		}
	}
	up := r.upstreamWants[seqKey]
	var excludeTried map[string]bool
	if up != nil {
		excludeTried = up.triedPeers
	}
	var routePath []string
	var origin string
	hopTTL := r.cfg.DefaultHopTTL - 1
	hopCount := 1
	lane := 0
	var skipFrom string
	if len(waiters) > 0 {
		routePath = waiters[0].routePath
		origin = waiters[0].originPeer
		hopTTL = waiters[0].hopTTL
		hopCount = waiters[0].hopCount
		lane = waiters[0].lane
		skipFrom = waiters[0].peer
	}
	if up != nil {
		routePath = up.routePath
		origin = up.originPeer
		hopTTL = up.hopTTL
		hopCount = up.hopCount
	}
	if hopTTL <= 0 {
		r.mu.Unlock()
		return
	}

	neighbors := r.transport.Peers()
	chosen := r.pickUpstreamPeersLocked(sk, seq, streamKind, hasKind, neighbors, skipFrom, routePath, origin, excludeTried)
	if len(chosen) == 0 {
		r.mu.Unlock()
		return
	}
	if up == nil {
		up = &activeUpstreamWant{triedPeers: make(map[string]bool)}
		r.upstreamWants[seqKey] = up
	}
	up.triedPeers[badPeer] = true
	for _, u := range chosen {
		up.triedPeers[u] = true
		up.lastPeer = u
	}
	up.expiresAt = now.Add(r.cfg.PendingWantTTL)
	r.mu.Unlock()

	subWant, wErr := NewPacketWant(streamID, swarmID, []PacketRange{{Start: seq, End: seq + 1}}, 1, now.UnixMilli())
	if wErr != nil {
		return
	}
	for _, u := range chosen {
		fwd := MeshPacketFrame{
			Envelope:   NewPacketWantEnvelope(r.nextMsgID("fo"), now.UnixMilli(), subWant),
			MsgID:      r.nextMsgID("fo"),
			OriginPeer: origin,
			FromPeer:   r.nodeID,
			TargetPeer: u,
			Lane:       lane,
			HopTTL:     hopTTL,
			HopCount:   hopCount,
			RoutePath:  append(slices.Clone(routePath), r.nodeID),
		}
		if r.transport.Send(ctx, u, lane, fwd) == nil {
			r.stats.upstreamFailovers.Add(1)
			r.stats.wantsForwarded.Add(1)
		}
	}
}

func (r *PacketRouter) pickUpstreamPeersLocked(
	sk routerStreamKey,
	seq uint64,
	streamKind PacketKind,
	hasKind bool,
	neighbors []string,
	fromPeer string,
	routePath []string,
	origin string,
	excludeTried map[string]bool,
) []string {
	seqKey := routerSeqKey{SwarmID: sk.SwarmID, StreamID: sk.StreamID, Seq: seq}
	badForSeq := r.badSeqPeers[seqKey]

	var havePeers []string
	var fallbackPeers []string
	mfRoute, hasMFRoute := r.manifestMeta[sk]

	for _, p := range neighbors {
		if p == "" || p == r.nodeID || p == fromPeer || p == origin {
			continue
		}
		if slices.Contains(routePath, p) {
			continue
		}
		if excludeTried != nil && excludeTried[p] {
			continue
		}
		if badForSeq != nil && badForSeq[p] {
			continue
		}
		if ph := r.peerHealth[p]; ph != nil && ph.quarantined {
			continue
		}
		if hasKind {
			if r.checkPeerKindLocked(p, streamKind) != nil {
				continue
			}
		} else if pol := r.effectiveKindPolicyLocked(p); pol != nil && len(pol.AllowedKinds) > 0 {
			continue
		}
		if byStream := r.peerHave[p]; byStream != nil && byStream[sk][seq] {
			havePeers = append(havePeers, p)
		} else {
			fallbackPeers = append(fallbackPeers, p)
		}
	}

	if len(havePeers) > 0 {
		sort.Strings(havePeers)
		return []string{havePeers[0]}
	}
	if len(fallbackPeers) == 0 {
		return nil
	}
	if hasMFRoute && mfRoute.fromPeer != "" && slices.Contains(fallbackPeers, mfRoute.fromPeer) {
		// In partitioned or tree topologies where manifest arrived from a specific upstream
		// neighbor, try that neighbor first before flooding alternatives.
		return []string{mfRoute.fromPeer}
	}
	sort.Strings(fallbackPeers)
	return fallbackPeers
}

func (r *PacketRouter) forwardTargetsForKind(kind PacketKind, fromPeer string, routePath []string, targetPeer string, alreadyDelivered map[string]bool) []string {
	if targetPeer != "" && r.checkPeerKindPolicy(targetPeer, kind) != nil {
		return nil
	}
	return r.FilterAllowedPeers(kind, r.forwardTargets(fromPeer, routePath, targetPeer, alreadyDelivered))
}

func (r *PacketRouter) forwardTargets(fromPeer string, routePath []string, targetPeer string, alreadyDelivered map[string]bool) []string {
	peers := r.transport.Peers()
	if targetPeer != "" {
		if slices.Contains(peers, targetPeer) && targetPeer != fromPeer && targetPeer != r.nodeID &&
			!slices.Contains(routePath, targetPeer) && !alreadyDelivered[targetPeer] && !r.IsPeerQuarantined(targetPeer) {
			return []string{targetPeer}
		}
	}
	var out []string
	for _, p := range peers {
		if p == "" || p == r.nodeID || p == fromPeer {
			continue
		}
		if slices.Contains(routePath, p) || alreadyDelivered[p] || r.IsPeerQuarantined(p) {
			continue
		}
		out = append(out, p)
	}
	return out
}

func (r *PacketRouter) evictExpiredPendingWantsLocked(now time.Time) {
	for k, waiters := range r.pendingWants {
		kept := waiters[:0]
		for _, w := range waiters {
			if now.Before(w.expiresAt) {
				kept = append(kept, w)
			}
		}
		if len(kept) == 0 {
			delete(r.pendingWants, k)
		} else {
			r.pendingWants[k] = kept
		}
	}
	for k, up := range r.upstreamWants {
		if !now.Before(up.expiresAt) {
			delete(r.upstreamWants, k)
		}
	}
}

func seqsToPacketRanges(seqs []uint64) []PacketRange {
	if len(seqs) == 0 {
		return nil
	}
	cp := slices.Clone(seqs)
	slices.Sort(cp)
	var ranges []PacketRange
	start := cp[0]
	end := cp[0] + 1
	for _, seq := range cp[1:] {
		if seq <= end {
			if seq+1 > end {
				end = seq + 1
			}
		} else {
			ranges = append(ranges, PacketRange{Start: start, End: end})
			start = seq
			end = seq + 1
		}
	}
	ranges = append(ranges, PacketRange{Start: start, End: end})
	return ranges
}
