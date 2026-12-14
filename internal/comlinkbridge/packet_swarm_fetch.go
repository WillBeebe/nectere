package comlinkbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"sync"
	"time"
)

type fetchStreamEvent struct {
	kind     string // "manifest", "packet", "have", "seal", "reject"
	manifest *RouterManifestEvent
	packet   *RouterPacketVerifyEvent
	have     *RouterHaveEvent
	seal     *RouterSealEvent
	reject   *RouterPacketRejectEvent
}

type fetchObserver struct {
	mu     sync.Mutex
	events []fetchStreamEvent
	wakeCh chan struct{}
}

func newFetchObserver() *fetchObserver {
	return &fetchObserver{
		wakeCh: make(chan struct{}, 1),
	}
}

func (o *fetchObserver) push(ev fetchStreamEvent) {
	o.mu.Lock()
	o.events = append(o.events, ev)
	o.mu.Unlock()
	select {
	case o.wakeCh <- struct{}{}:
	default:
	}
}

func (o *fetchObserver) drain() []fetchStreamEvent {
	o.mu.Lock()
	out := o.events
	o.events = nil
	o.mu.Unlock()
	return out
}

func validateFetchStreamKind(req FetchStreamRequest, kind PacketKind, source string) error {
	if !kind.Valid() {
		return fmt.Errorf("%w: invalid %s kind %q", ErrInvalidPacket, source, kind)
	}
	if req.ExpectedKind != "" && kind != req.ExpectedKind {
		if source == "seal" {
			return fmt.Errorf("%w: seal kind %q != expected %q", ErrPacketSeal, kind, req.ExpectedKind)
		}
		return fmt.Errorf("%w: %s kind %q != expected %q", ErrPacketManifest, source, kind, req.ExpectedKind)
	}
	if req.KindPolicy != nil {
		if err := req.KindPolicy.Allows(kind); err != nil {
			return err
		}
	}
	return nil
}

func effectiveFetchKindPolicy(reqPolicy, routerDefault *PacketKindPolicy) *PacketKindPolicy {
	if reqPolicy != nil && reqPolicy.IsEmpty() {
		reqPolicy = nil
	}
	if routerDefault != nil && routerDefault.IsEmpty() {
		routerDefault = nil
	}
	if reqPolicy == nil && routerDefault == nil {
		return nil
	}
	if reqPolicy == nil {
		cp := routerDefault.Clone()
		return &cp
	}
	if routerDefault == nil {
		cp := reqPolicy.Clone()
		return &cp
	}
	merged := intersectKindPolicies(*routerDefault, *reqPolicy)
	return &merged
}

func (s *PacketSwarm) checkFetchStreamPolicy(req FetchStreamRequest) error {
	if req.ExpectedKind != "" {
		if err := validateFetchStreamKind(req, req.ExpectedKind, "expected"); err != nil {
			return err
		}
	}
	if mf, ok := s.router.Manifest(req.SwarmID, req.StreamID); ok {
		if err := validateFetchStreamKind(req, mf.Kind, "manifest"); err != nil {
			return err
		}
	}
	if seal, ok := s.router.Seal(req.SwarmID, req.StreamID); ok {
		if err := validateFetchStreamKind(req, seal.Kind, "seal"); err != nil {
			return err
		}
	}
	if req.KindPolicy != nil || req.ExpectedKind != "" {
		if k, ok := s.router.StreamKind(req.SwarmID, req.StreamID); ok {
			if err := validateFetchStreamKind(req, k, "stream"); err != nil {
				return err
			}
		}
	}
	return nil
}

// FetchStream pulls missing packet ranges peer-to-peer (and across multi-hop relays)
// driven by MultipathPacketScheduler across K=4 lanes with hedged tail stealing and
// fail-closed Ed25519 + Merkle proof + seal verification.
func (s *PacketSwarm) FetchStream(ctx context.Context, req FetchStreamRequest) (FetchStreamResult, error) {
	if s == nil {
		return FetchStreamResult{}, ErrPacketSwarmClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !validPacketToken(req.StreamID, false) || !validPacketToken(req.SwarmID, true) {
		return FetchStreamResult{}, fmt.Errorf("%w: invalid stream/swarm token", ErrInvalidPacket)
	}
	if req.ExpectedKind != "" && !req.ExpectedKind.Valid() {
		return FetchStreamResult{}, fmt.Errorf("%w: invalid expected_kind %q", ErrInvalidPacket, req.ExpectedKind)
	}
	if req.KindPolicy != nil {
		if err := req.KindPolicy.Validate(); err != nil {
			return FetchStreamResult{}, err
		}
		cp := req.KindPolicy.Clone()
		req.KindPolicy = &cp
	}
	if defaultPol := s.router.DefaultKindPolicy(); defaultPol != nil {
		req.KindPolicy = effectiveFetchKindPolicy(req.KindPolicy, defaultPol)
	}
	if err := s.checkFetchStreamPolicy(req); err != nil {
		return FetchStreamResult{}, err
	}
	if len(req.ExpectedAuthorPub) > 0 {
		if err := s.router.PinStreamAuthor(req.SwarmID, req.StreamID, req.ExpectedAuthorPub); err != nil {
			return FetchStreamResult{}, err
		}
	}

	sk := routerStreamKey{SwarmID: req.SwarmID, StreamID: req.StreamID}
	obs := newFetchObserver()
	s.registerFetchObserver(sk, obs)
	defer s.unregisterFetchObserver(sk, obs)

	fc := newFetchCoordinator(s, req, obs)
	return fc.run(ctx)
}

type activeFetchAttempt struct {
	attemptID    uint64
	seq          uint64
	peerID       string
	lane         int
	dispatchedAt time.Time
	pathSRTT     time.Duration
}

type peerAttemptKey struct {
	peerID    string
	attemptID uint64
}

type fetchCoordinator struct {
	swarm *PacketSwarm
	req   FetchStreamRequest
	sk    routerStreamKey
	obs   *fetchObserver

	startAt         time.Time
	peerScheds      map[string]*MultipathPacketScheduler
	peerRequeued    map[string]map[uint64]bool
	rejectedByPeer  map[string]map[uint64]bool
	peerAttemptMeta map[peerAttemptKey]*activeFetchAttempt
	activeBySeq     map[uint64][]*activeFetchAttempt
	verifiedSeqs    map[uint64]bool
	quarantined     map[string]bool
	peersUsed       map[string]bool

	hedgesIssued    uint64
	rejectedPackets uint64
	observedKind    PacketKind
	deniedErr       error
	lastProgressAt  time.Time
	lastHaveAt      time.Time
}

func newFetchCoordinator(s *PacketSwarm, req FetchStreamRequest, obs *fetchObserver) *fetchCoordinator {
	now := s.schedCfg.Now()
	return &fetchCoordinator{
		swarm:           s,
		req:             req,
		sk:              routerStreamKey{SwarmID: req.SwarmID, StreamID: req.StreamID},
		obs:             obs,
		startAt:         now,
		lastProgressAt:  now,
		lastHaveAt:      now,
		peerScheds:      make(map[string]*MultipathPacketScheduler),
		peerRequeued:    make(map[string]map[uint64]bool),
		rejectedByPeer:  make(map[string]map[uint64]bool),
		peerAttemptMeta: make(map[peerAttemptKey]*activeFetchAttempt),
		activeBySeq:     make(map[uint64][]*activeFetchAttempt),
		verifiedSeqs:    make(map[uint64]bool),
		quarantined:     make(map[string]bool),
		peersUsed:       make(map[string]bool),
	}
}

func (f *fetchCoordinator) ensurePeerScheduler(peerID string, now time.Time) *MultipathPacketScheduler {
	if sched, ok := f.peerScheds[peerID]; ok {
		return sched
	}
	cfg := f.swarm.schedCfg
	sched := NewMultipathPacketScheduler(cfg)
	sched.RegisterPeer(peerID, cfg.LanesPerPeer)
	if f.swarm.router.IsPeerQuarantined(peerID) {
		f.quarantined[peerID] = true
		for i := 0; i < cfg.ByzantineQuarantineThreshold; i++ {
			sched.MarkInvalidSignature(peerID, 0, 0, now, "router pre-quarantined")
		}
	}
	f.peerScheds[peerID] = sched
	return sched
}

func (f *fetchCoordinator) cleanPeerSchedulerIfStale(peerID string, now time.Time) *MultipathPacketScheduler {
	return f.cleanPeerSchedulerForSeq(peerID, 0, false, now)
}

func (f *fetchCoordinator) cleanPeerSchedulerForSeq(peerID string, targetSeq uint64, hasTarget bool, now time.Time) *MultipathPacketScheduler {
	sched := f.ensurePeerScheduler(peerID, now)
	if sched.PendingCount() == 0 {
		delete(f.peerRequeued, peerID)
		return sched
	}
	requeued := f.peerRequeued[peerID]
	hasStale := len(requeued) == 0
	for seq := range requeued {
		if f.verifiedSeqs[seq] ||
			f.rejectedByPeer[peerID][seq] ||
			f.swarm.cache.Has(f.req.SwarmID, f.req.StreamID, seq) ||
			len(f.activeBySeq[seq]) > 0 ||
			(hasTarget && seq < targetSeq) {
			hasStale = true
			break
		}
	}
	if !hasStale {
		return sched
	}
	return f.rebuildPeerScheduler(peerID, now)
}

func (f *fetchCoordinator) rebuildPeerScheduler(peerID string, now time.Time) *MultipathPacketScheduler {
	sched := f.ensurePeerScheduler(peerID, now)
	// Preserve measured per-lane SRTT, Byzantine strike/quarantine state, and any
	// remaining live in-flight attempts cleanly while purging stale chunks from pendingHeap.
	oldStats, hasStats := sched.PeerStats(peerID)
	fresh := NewMultipathPacketScheduler(f.swarm.schedCfg)
	fresh.RegisterPeer(peerID, f.swarm.schedCfg.LanesPerPeer)
	if hasStats {
		for _, ls := range oldStats.Lanes {
			if ls.HasRTT && ls.SRTT > 0 {
				fresh.SeedLaneRTT(peerID, ls.Lane, ls.SRTT)
			}
		}
	}

	// Detach all tracked attempts for peerID before reassigning fresh AttemptIDs so
	// renumbered AttemptIDs never collide with old map keys during migration.
	var peerAtts []*activeFetchAttempt
	seenPtrs := make(map[*activeFetchAttempt]bool)
	for k, att := range f.peerAttemptMeta {
		if k.peerID == peerID || (att != nil && att.peerID == peerID) {
			delete(f.peerAttemptMeta, k)
			if att != nil && !seenPtrs[att] {
				seenPtrs[att] = true
				peerAtts = append(peerAtts, att)
			}
		}
	}
	// Defensively clear any un-indexed activeBySeq orphans owned by peerID.
	for _, list := range f.activeBySeq {
		for _, att := range list {
			if att != nil && att.peerID == peerID && !seenPtrs[att] {
				f.unlinkActiveBySeq(att)
			}
		}
	}

	isQuarantined := f.quarantined[peerID] || f.swarm.router.IsPeerQuarantined(peerID) || (hasStats && oldStats.Quarantined)
	if isQuarantined {
		f.quarantined[peerID] = true
		for _, att := range peerAtts {
			f.unlinkActiveBySeq(att)
		}
		strikes := uint64(0)
		if hasStats {
			strikes = oldStats.TotalInvalidSigs
		}
		if minStrikes := uint64(f.swarm.schedCfg.ByzantineQuarantineThreshold); strikes < minStrikes {
			strikes = minStrikes
		}
		for i := uint64(0); i < strikes; i++ {
			fresh.MarkInvalidSignature(peerID, 0, 0, now, "preserved quarantine")
		}
		delete(f.peerRequeued, peerID)
		f.peerScheds[peerID] = fresh
		return fresh
	}

	var candidates []*activeFetchAttempt
	for _, att := range peerAtts {
		if f.verifiedSeqs[att.seq] || f.rejectedByPeer[peerID][att.seq] || f.swarm.cache.Has(f.req.SwarmID, f.req.StreamID, att.seq) {
			f.unlinkActiveBySeq(att)
			continue
		}
		candidates = append(candidates, att)
	}

	// Keep at most one active attempt per seq on peerID before migrating into fresh.
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].seq != candidates[j].seq {
			return candidates[i].seq < candidates[j].seq
		}
		if !candidates[i].dispatchedAt.Equal(candidates[j].dispatchedAt) {
			return candidates[i].dispatchedAt.Before(candidates[j].dispatchedAt)
		}
		return candidates[i].attemptID < candidates[j].attemptID
	})
	liveAtts := make([]*activeFetchAttempt, 0, len(candidates))
	for _, att := range candidates {
		if len(liveAtts) > 0 && liveAtts[len(liveAtts)-1].seq == att.seq {
			f.unlinkActiveBySeq(att)
			continue
		}
		liveAtts = append(liveAtts, att)
	}

	// Migrate newest dispatchedAt first so NextAssignments(dispatchAt, 1) never
	// sweeps timeouts or triggers self-hedging on previously migrated attempts.
	sort.Slice(liveAtts, func(i, j int) bool {
		if !liveAtts[i].dispatchedAt.Equal(liveAtts[j].dispatchedAt) {
			return liveAtts[i].dispatchedAt.After(liveAtts[j].dispatchedAt)
		}
		return liveAtts[i].seq < liveAtts[j].seq
	})

	for _, att := range liveAtts {
		ps, ok := fresh.PeerStats(peerID)
		if !ok || peerAvailableCwnd(ps) <= 0 {
			f.unlinkActiveBySeq(att)
			continue
		}
		dispatchAt := att.dispatchedAt
		if dispatchAt.IsZero() {
			dispatchAt = now
		}
		if !fresh.EnqueueChunk(att.seq, f.swarm.schedCfg.DefaultChunkBytes) {
			f.unlinkActiveBySeq(att)
			continue
		}
		migrated := fresh.NextAssignments(dispatchAt, 1)
		matched := false
		for _, m := range migrated {
			if m.ChunkSeq == att.seq {
				att.attemptID = m.AttemptID
				att.lane = m.Lane
				att.pathSRTT = m.PathSRTT
				f.peerAttemptMeta[peerAttemptKey{peerID: peerID, attemptID: att.attemptID}] = att
				matched = true
				break
			}
		}
		if !matched {
			f.unlinkActiveBySeq(att)
		}
	}

	if hasStats && oldStats.TotalInvalidSigs > 0 {
		penaltyAt := time.Unix(1, 0)
		if !oldStats.BackoffUntil.IsZero() && now.Before(oldStats.BackoffUntil) {
			penaltyAt = now
		}
		for i := uint64(0); i < oldStats.TotalInvalidSigs; i++ {
			fresh.MarkInvalidSignature(peerID, 0, 0, penaltyAt, "preserved penalty")
		}
	}

	if fresh.PendingCount() == 0 {
		delete(f.peerRequeued, peerID)
	} else {
		f.peerRequeued[peerID] = make(map[uint64]bool)
		for _, att := range liveAtts {
			if _, active := f.peerAttemptMeta[peerAttemptKey{peerID: peerID, attemptID: att.attemptID}]; !active {
				f.peerRequeued[peerID][att.seq] = true
			}
		}
	}
	f.peerScheds[peerID] = fresh
	return fresh
}

func (f *fetchCoordinator) checkRunKindPolicy(mf PacketManifest, hasMF bool, seal PacketStreamSeal, hasSeal bool) error {
	if f.deniedErr != nil {
		return f.deniedErr
	}
	if f.observedKind != "" {
		if err := validateFetchStreamKind(f.req, f.observedKind, "stream"); err != nil {
			return err
		}
	}
	if hasMF {
		if err := validateFetchStreamKind(f.req, mf.Kind, "manifest"); err != nil {
			return err
		}
	}
	if hasSeal {
		if err := validateFetchStreamKind(f.req, seal.Kind, "seal"); err != nil {
			return err
		}
	}
	if f.req.KindPolicy != nil || f.req.ExpectedKind != "" {
		if k, ok := f.swarm.router.StreamKind(f.req.SwarmID, f.req.StreamID); ok {
			if err := validateFetchStreamKind(f.req, k, "stream"); err != nil {
				return err
			}
			if f.observedKind == "" {
				f.observedKind = k
			}
		}
	}
	return nil
}

func (f *fetchCoordinator) run(ctx context.Context) (FetchStreamResult, error) {
	sweepDur := f.swarm.schedCfg.MinRTO / 2
	if sweepDur <= 0 || sweepDur > defaultFetchSweepInterval {
		sweepDur = defaultFetchSweepInterval
	}
	ticker := time.NewTicker(sweepDur)
	defer ticker.Stop()

	for {
		now := f.swarm.schedCfg.Now()
		f.drainObserverEvents(now)
		if f.deniedErr != nil {
			return FetchStreamResult{}, f.deniedErr
		}
		f.sweepSchedulerTimeouts(now)

		for _, peerID := range sanitizePeerList(f.swarm.transport.Peers(), f.swarm.nodeID) {
			f.ensurePeerScheduler(peerID, now)
		}

		mf, hasMF := f.swarm.router.Manifest(f.req.SwarmID, f.req.StreamID)
		seal, hasSeal := f.swarm.router.Seal(f.req.SwarmID, f.req.StreamID)

		if err := f.checkRunKindPolicy(mf, hasMF, seal, hasSeal); err != nil {
			return FetchStreamResult{}, err
		}

		total := f.req.ExpectedTotal
		if hasMF && mf.TotalPackets > 0 {
			total = mf.TotalPackets
		}
		if hasSeal && seal.TotalPackets > 0 {
			total = seal.TotalPackets
		}

		if f.req.ExpectedRoot != "" && hasMF && mf.MerkleRoot != "" && mf.MerkleRoot != f.req.ExpectedRoot {
			return FetchStreamResult{}, fmt.Errorf("%w: manifest root %s != expected %s", ErrPacketManifest, mf.MerkleRoot, f.req.ExpectedRoot)
		}
		if f.req.ExpectedRoot != "" && hasSeal && seal.MerkleRoot != "" && seal.MerkleRoot != f.req.ExpectedRoot {
			return FetchStreamResult{}, fmt.Errorf("%w: seal root %s != expected %s", ErrPacketSeal, seal.MerkleRoot, f.req.ExpectedRoot)
		}

		kindReady := true
		if f.req.KindPolicy != nil && !f.req.KindPolicy.IsEmpty() && f.req.ExpectedKind == "" {
			kindReady = hasMF || hasSeal || f.observedKind != ""
		}

		if total > 0 && kindReady {
			missing, err := f.swarm.cache.MissingRangesScoped(f.req.SwarmID, f.req.StreamID, total)
			if err != nil {
				return FetchStreamResult{}, err
			}
			var missingSeqs []uint64
			for _, r := range missing {
				for seq := r.Start; seq < r.End; seq++ {
					missingSeqs = append(missingSeqs, seq)
				}
			}

			// Mark any cached sequences as verified cleanly.
			if len(missingSeqs) == 0 {
				needSeal := f.req.WaitForSeal || (hasMF && mf.TotalPackets == 0)
				if !needSeal || hasSeal {
					return f.assembleAndVerifyResult(mf, hasMF, seal, hasSeal, total)
				}
			} else {
				var mfPtr *PacketManifest
				if hasMF {
					mfPtr = &mf
				}
				f.dispatchPendingAndHedges(ctx, missingSeqs, mfPtr, now)
			}
		}

		f.publishProgressState()

		select {
		case <-ctx.Done():
			return FetchStreamResult{}, ctx.Err()
		case <-f.swarm.closeCh:
			return FetchStreamResult{}, ErrPacketSwarmClosed
		case <-f.obs.wakeCh:
		case <-ticker.C:
		}
	}
}

func (f *fetchCoordinator) drainObserverEvents(now time.Time) {
	events := f.obs.drain()
	for _, ev := range events {
		switch ev.kind {
		case "packet":
			p := ev.packet
			f.lastProgressAt = now
			if p != nil && p.Packet.Kind.Valid() {
				if f.observedKind == "" {
					f.observedKind = p.Packet.Kind
				}
				if err := validateFetchStreamKind(f.req, p.Packet.Kind, "packet"); err != nil && f.deniedErr == nil {
					f.deniedErr = err
				}
			}
			f.verifiedSeqs[p.Packet.Seq] = true
			if p.FromPeer != "" && p.FromPeer != f.swarm.nodeID {
				f.peersUsed[p.FromPeer] = true
				sched := f.ensurePeerScheduler(p.FromPeer, now)
				res := sched.MarkAckChunk(p.Packet.Seq, p.FromPeer, p.Lane, now)
				if res.Unknown {
					// Fallback if transport responded on a different lane or batched AttemptID.
					for _, att := range f.activeBySeq[p.Packet.Seq] {
						if att.peerID == p.FromPeer {
							res = sched.MarkAck(att.attemptID, now)
							break
						}
					}
				}
			}
			f.clearAttemptsForSeq(p.Packet.Seq)

		case "reject":
			rej := ev.reject
			f.rejectedPackets++
			if rej.FromPeer != "" && rej.FromPeer != f.swarm.nodeID {
				if f.rejectedByPeer[rej.FromPeer] == nil {
					f.rejectedByPeer[rej.FromPeer] = make(map[uint64]bool)
				}
				if rej.StreamID == f.req.StreamID {
					f.rejectedByPeer[rej.FromPeer][rej.Seq] = true
				}
				sched := f.ensurePeerScheduler(rej.FromPeer, now)
				attID := rej.AttemptID
				lane := rej.Lane
				if attID != 0 {
					att := f.peerAttemptMeta[peerAttemptKey{peerID: rej.FromPeer, attemptID: attID}]
					if att == nil || (rej.StreamID == f.req.StreamID && att.seq != rej.Seq) {
						attID = 0
					}
				}
				if attID == 0 && rej.StreamID == f.req.StreamID {
					for _, att := range f.activeBySeq[rej.Seq] {
						if att.peerID == rej.FromPeer {
							attID = att.attemptID
							lane = att.lane
							break
						}
					}
				}
				res := sched.MarkInvalidSignature(rej.FromPeer, lane, attID, now, rej.Reason)
				if res.Recorded {
					f.recordRequeued(rej.FromPeer, res.RequeuedChunks)
					for _, c := range res.CancelledAttempts {
						f.removeAttemptRecord(c.PeerID, c.AttemptID)
					}
					if attID != 0 {
						f.removeAttemptRecord(rej.FromPeer, attID)
					}
					if res.Quarantined {
						f.quarantined[rej.FromPeer] = true
					}
				}
				if rej.StreamID == f.req.StreamID {
					if errors.Is(rej.Err, ErrPacketKindDenied) && f.deniedErr == nil {
						if f.req.KindPolicy != nil || f.swarm.router.DefaultKindPolicy() != nil {
							f.deniedErr = rej.Err
						}
					}
					for _, att := range slices.Clone(f.activeBySeq[rej.Seq]) {
						if att.peerID == rej.FromPeer {
							f.removeAttemptRecord(att.peerID, att.attemptID)
						}
					}
				}
			}

		case "have":
			f.lastProgressAt = now
			f.lastHaveAt = now
		case "manifest":
			f.lastProgressAt = now
			if ev.manifest != nil && ev.manifest.Manifest.Kind.Valid() {
				f.observedKind = ev.manifest.Manifest.Kind
				if err := validateFetchStreamKind(f.req, ev.manifest.Manifest.Kind, "manifest"); err != nil && f.deniedErr == nil {
					f.deniedErr = err
				}
			}
		case "seal":
			f.lastProgressAt = now
			if ev.seal != nil && ev.seal.Seal.Kind.Valid() {
				f.observedKind = ev.seal.Seal.Kind
				if err := validateFetchStreamKind(f.req, ev.seal.Seal.Kind, "seal"); err != nil && f.deniedErr == nil {
					f.deniedErr = err
				}
			}
		}
	}
}

func (f *fetchCoordinator) sweepSchedulerTimeouts(now time.Time) {
	for peerID, sched := range f.peerScheds {
		f.sweepPeerTimeouts(peerID, sched, now)
	}
}

func (f *fetchCoordinator) sweepPeerTimeouts(peerID string, sched *MultipathPacketScheduler, now time.Time) bool {
	if sched == nil {
		return false
	}
	losses := sched.SweepTimeouts(now)
	swept := false
	for _, loss := range losses {
		if loss.Recorded {
			swept = true
			f.removeAttemptRecord(peerID, loss.AttemptID)
			if loss.Requeued {
				f.recordRequeued(peerID, []uint64{loss.ChunkSeq})
			}
		}
	}
	return swept
}

func (f *fetchCoordinator) recordRequeued(peerID string, seqs []uint64) {
	if len(seqs) == 0 {
		return
	}
	m := f.peerRequeued[peerID]
	if m == nil {
		m = make(map[uint64]bool, len(seqs))
		f.peerRequeued[peerID] = m
	}
	for _, seq := range seqs {
		m[seq] = true
	}
}

func (f *fetchCoordinator) clearRequeuedSeq(peerID string, seq uint64) {
	m := f.peerRequeued[peerID]
	if m == nil {
		return
	}
	delete(m, seq)
	if len(m) == 0 {
		delete(f.peerRequeued, peerID)
	}
}

func (f *fetchCoordinator) unlinkActiveBySeq(att *activeFetchAttempt) {
	if att == nil {
		return
	}
	list := f.activeBySeq[att.seq]
	for i, cur := range list {
		if cur == att {
			f.activeBySeq[att.seq] = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(f.activeBySeq[att.seq]) == 0 {
		delete(f.activeBySeq, att.seq)
	}
}

func (f *fetchCoordinator) removeAttemptRecord(peerID string, attemptID uint64) {
	if peerID == "" || attemptID == 0 {
		return
	}
	key := peerAttemptKey{peerID: peerID, attemptID: attemptID}
	att := f.peerAttemptMeta[key]
	if att == nil {
		return
	}
	delete(f.peerAttemptMeta, key)
	f.unlinkActiveBySeq(att)
}

func (f *fetchCoordinator) clearAttemptsForSeq(seq uint64) {
	for _, att := range f.activeBySeq[seq] {
		delete(f.peerAttemptMeta, peerAttemptKey{peerID: att.peerID, attemptID: att.attemptID})
	}
	delete(f.activeBySeq, seq)
}

func (f *fetchCoordinator) assignPeerChunk(
	peerID string,
	seq uint64,
	chunkSize int,
	now time.Time,
	onAssigned func(peer string, a PacketAssignment),
) bool {
	if f.verifiedSeqs[seq] || f.rejectedByPeer[peerID][seq] || f.swarm.cache.Has(f.req.SwarmID, f.req.StreamID, seq) {
		return false
	}
	sched := f.cleanPeerSchedulerForSeq(peerID, seq, true, now)
	if f.sweepPeerTimeouts(peerID, sched, now) {
		sched = f.cleanPeerSchedulerForSeq(peerID, seq, true, now)
	}
	ps, ok := sched.PeerStats(peerID)
	if !ok || ps.Quarantined || (!ps.BackoffUntil.IsZero() && now.Before(ps.BackoffUntil)) || peerAvailableCwnd(ps) <= 0 {
		return false
	}
	if !sched.EnqueueChunk(seq, chunkSize) && sched.PendingCount() == 0 {
		return false
	}
	assignments := sched.NextAssignments(now, 1)
	if len(assignments) == 0 {
		if sched.PendingCount() > 0 {
			f.rebuildPeerScheduler(peerID, now)
		}
		return false
	}
	assigned := false
	needsRebuild := false
	for _, a := range assignments {
		f.clearRequeuedSeq(peerID, a.ChunkSeq)
		if a.ChunkSeq != seq || a.IsHedge ||
			f.verifiedSeqs[a.ChunkSeq] ||
			f.rejectedByPeer[peerID][a.ChunkSeq] ||
			f.swarm.cache.Has(f.req.SwarmID, f.req.StreamID, a.ChunkSeq) {
			needsRebuild = true
			continue
		}
		onAssigned(peerID, a)
		assigned = true
	}
	if needsRebuild || sched.PendingCount() > 0 {
		f.rebuildPeerScheduler(peerID, now)
	}
	return assigned
}

func (f *fetchCoordinator) dispatchPendingAndHedges(ctx context.Context, missingSeqs []uint64, mf *PacketManifest, now time.Time) {
	neighbors := sanitizePeerList(f.swarm.transport.Peers(), f.swarm.nodeID)
	if len(neighbors) == 0 {
		return
	}
	fromPeer, originPeer, mfHops, hasMFRoute := f.swarm.router.ManifestRouteInfo(f.req.SwarmID, f.req.StreamID)
	if !hasMFRoute {
		fromPeer, originPeer, mfHops, hasMFRoute = f.swarm.router.SealRouteInfo(f.req.SwarmID, f.req.StreamID)
	}
	manifestOriginPeer := ""
	if hasMFRoute {
		manifestOriginPeer = originPeer
		if manifestOriginPeer == "" {
			manifestOriginPeer = fromPeer
		}
	}
	chunkSize := DefaultPacketMTU
	if mf != nil && mf.PayloadMTU > 0 {
		chunkSize = mf.PayloadMTU
	}

	var dispatched []*activeFetchAttempt
	enqueueDispatch := func(peer string, a PacketAssignment) {
		att := &activeFetchAttempt{
			attemptID:    a.AttemptID,
			seq:          a.ChunkSeq,
			peerID:       peer,
			lane:         a.Lane,
			dispatchedAt: now,
			pathSRTT:     a.PathSRTT,
		}
		f.peerAttemptMeta[peerAttemptKey{peerID: peer, attemptID: a.AttemptID}] = att
		f.activeBySeq[a.ChunkSeq] = append(f.activeBySeq[a.ChunkSeq], att)
		dispatched = append(dispatched, att)
	}

	// Phase 1: Assign all unassigned missing chunks to highest-scoring eligible peers.
	unassignedCount := 0
	for _, seq := range missingSeqs {
		if len(f.activeBySeq[seq]) > 0 {
			continue
		}
		unassignedCount++
		bestPeer, ok := f.selectBestPeerForSeq(seq, neighbors, mfHops, manifestOriginPeer, now, nil, false)
		if !ok {
			continue
		}
		f.assignPeerChunk(bestPeer, seq, chunkSize, now, enqueueDispatch)
	}

	// Phase 2: Hedged tail-packet stealing when pending work is empty or active attempts stall.
	maxHedges := f.swarm.schedCfg.MaxHedgesPerChunk
	hedgeMult := f.swarm.schedCfg.HedgeRTTMultiplier
	if unassignedCount == 0 || len(f.activeBySeq) > 0 {
		for _, seq := range missingSeqs {
			if f.verifiedSeqs[seq] || f.swarm.cache.Has(f.req.SwarmID, f.req.StreamID, seq) {
				continue
			}
			atts := f.activeBySeq[seq]
			if len(atts) == 0 || len(atts) >= 1+maxHedges {
				continue
			}
			exclude := make(map[string]bool, len(atts))
			for _, att := range atts {
				exclude[att.peerID] = true
			}
			altPeer, ok := f.selectBestPeerForSeq(seq, neighbors, mfHops, manifestOriginPeer, now, exclude, true)
			if !ok {
				continue
			}
			altSched := f.cleanPeerSchedulerForSeq(altPeer, seq, true, now)
			altStats, hasAlt := altSched.PeerStats(altPeer)
			if !hasAlt {
				continue
			}
			altSRTT := bestPeerSRTT(altStats, f.swarm.schedCfg.InitialRTT)

			stalledSelf := true
			fastSteal := true
			for _, att := range atts {
				attSRTT := max(att.pathSRTT, DefaultSchedulerMinRTT)
				if now.Sub(att.dispatchedAt) < time.Duration(float64(attSRTT)*hedgeMult) {
					stalledSelf = false
				}
				if altSRTT*2 > attSRTT || now.Sub(att.dispatchedAt) < time.Duration(float64(altSRTT)*hedgeMult) {
					fastSteal = false
				}
			}
			if !stalledSelf && !fastSteal {
				continue
			}
			f.assignPeerChunk(altPeer, seq, chunkSize, now, func(peer string, a PacketAssignment) {
				f.hedgesIssued++
				enqueueDispatch(peer, a)
			})
		}
	}

	// Build grouped OpPacketWant batches after Phase 1 and Phase 2 finish so any
	// mid-pass rebuildPeerScheduler renumbering or eviction is reflected accurately.
	type wantDispatchKey struct {
		peer string
		lane int
	}
	batches := make(map[wantDispatchKey][]*activeFetchAttempt)
	var batchKeys []wantDispatchKey
	for _, att := range dispatched {
		if att == nil {
			continue
		}
		key := peerAttemptKey{peerID: att.peerID, attemptID: att.attemptID}
		if f.peerAttemptMeta[key] != att {
			continue
		}
		k := wantDispatchKey{peer: att.peerID, lane: att.lane}
		if _, exists := batches[k]; !exists {
			batchKeys = append(batchKeys, k)
		}
		batches[k] = append(batches[k], att)
	}
	sort.Slice(batchKeys, func(i, j int) bool {
		if batchKeys[i].peer != batchKeys[j].peer {
			return batchKeys[i].peer < batchKeys[j].peer
		}
		return batchKeys[i].lane < batchKeys[j].lane
	})

	// Flush grouped OpPacketWant frames across assigned (peer, lane) paths.
	for _, k := range batchKeys {
		batchAtts := batches[k]
		sort.Slice(batchAtts, func(i, j int) bool {
			return batchAtts[i].seq < batchAtts[j].seq
		})
		for off := 0; off < len(batchAtts); off += defaultWantBatchLimit {
			end := min(off+defaultWantBatchLimit, len(batchAtts))
			chunkAtts := batchAtts[off:end]
			seqs := make([]uint64, len(chunkAtts))
			for i, att := range chunkAtts {
				seqs[i] = att.seq
			}
			ranges := seqsToPacketRanges(seqs)
			want, err := NewPacketWant(f.req.StreamID, f.req.SwarmID, ranges, uint64(len(chunkAtts)), now.UnixMilli())
			if err != nil {
				f.failDispatchedBatch(k.peer, chunkAtts, now)
				continue
			}
			if err := f.swarm.router.SendWant(ctx, k.peer, k.lane, chunkAtts[0].attemptID, want, f.swarm.cfg.DefaultHopTTL); err != nil {
				f.failDispatchedBatch(k.peer, chunkAtts, now)
			}
		}
	}
}

func (f *fetchCoordinator) failDispatchedBatch(peerID string, atts []*activeFetchAttempt, now time.Time) {
	sched := f.peerScheds[peerID]
	for _, att := range atts {
		f.removeAttemptRecord(att.peerID, att.attemptID)
		if sched != nil {
			loss := sched.MarkLoss(att.attemptID, now)
			if loss.Recorded && loss.Requeued {
				f.recordRequeued(peerID, []uint64{loss.ChunkSeq})
			}
		}
	}
}

func (f *fetchCoordinator) selectBestPeerForSeq(
	seq uint64,
	neighbors []string,
	mfHops int,
	manifestOriginPeer string,
	now time.Time,
	exclude map[string]bool,
	forHedge bool,
) (string, bool) {
	var haveCandidates []string
	var relayCandidates []string
	anyHaveHolder := false

	for _, p := range neighbors {
		if p == "" || p == f.swarm.nodeID || f.quarantined[p] || f.swarm.router.IsPeerQuarantined(p) {
			continue
		}
		if f.rejectedByPeer[p] != nil && f.rejectedByPeer[p][seq] {
			continue
		}
		hasSeq := f.swarm.router.PeerHasSeq(p, f.req.SwarmID, f.req.StreamID, seq)
		if hasSeq {
			anyHaveHolder = true
		}
		if exclude != nil && exclude[p] {
			continue
		}
		sched := f.ensurePeerScheduler(p, now)
		ps, ok := sched.PeerStats(p)
		if !ok || ps.Quarantined {
			f.quarantined[p] = true
			continue
		}
		if !ps.BackoffUntil.IsZero() && now.Before(ps.BackoffUntil) {
			continue
		}
		if peerAvailableCwnd(ps) <= 0 {
			continue
		}
		if hasSeq {
			haveCandidates = append(haveCandidates, p)
		} else {
			relayCandidates = append(relayCandidates, p)
		}
	}

	if len(haveCandidates) > 0 {
		return f.pickHighestScorePeer(haveCandidates, now)
	}
	if anyHaveHolder {
		// If another non-quarantined peer already holds seq (either busy on cwnd or already
		// serving the primary attempt), wait for it unless hedging after SeedHoldoff.
		if !forHedge && now.Sub(f.lastProgressAt) < f.swarm.cfg.SeedHoldoff {
			return "", false
		}
		if forHedge {
			return "", false
		}
	}
	if len(relayCandidates) == 0 {
		return "", false
	}

	// Only ask non-Have neighbors right away when this node has a single uplink
	// (e.g. partitioned A<->B<->C) or after brief Have discovery grace on multi-peer meshes.
	isSingleUplink := len(neighbors) == 1
	hasDirectOrigin := manifestOriginPeer != "" && slices.Contains(neighbors, manifestOriginPeer)
	isDirectRelay := mfHops > 0 && !hasDirectOrigin && now.Sub(f.startAt) >= min(f.swarm.cfg.HaveDiscoveryGrace, 10*time.Millisecond)
	if !isSingleUplink && !isDirectRelay && (now.Sub(f.lastProgressAt) < f.swarm.cfg.HaveDiscoveryGrace || now.Sub(f.lastHaveAt) < f.swarm.cfg.HaveDiscoveryGrace) {
		return "", false
	}
	if !isSingleUplink && hasDirectOrigin && now.Sub(f.lastProgressAt) < f.swarm.cfg.SeedHoldoff {
		// While directly connected to the stream origin and still making progress
		// within SeedHoldoff, wait for peer OpPacketHave advertisements instead of
		// querying the seed directly or sending speculative Wants to siblings that
		// would relay upstream back to the seed.
		return "", false
	}
	return f.pickHighestScorePeer(relayCandidates, now)
}

func (f *fetchCoordinator) pickHighestScorePeer(candidates []string, now time.Time) (string, bool) {
	bestPeer := ""
	bestScore := -1.0
	for _, p := range candidates {
		sched := f.ensurePeerScheduler(p, now)
		ps, ok := sched.PeerStats(p)
		if !ok {
			continue
		}
		sc := scorePeerFromSnapshot(ps, f.swarm.schedCfg, now)
		if bestPeer == "" || sc > bestScore+1e-9 || (math.Abs(sc-bestScore) <= 1e-9 && p < bestPeer) {
			bestPeer = p
			bestScore = sc
		}
	}
	if bestPeer == "" {
		return "", false
	}
	return bestPeer, true
}

func peerAvailableCwnd(ps PeerSnapshot) int {
	avail := 0
	for _, l := range ps.Lanes {
		if !l.Active {
			continue
		}
		if free := int(math.Floor(l.Cwnd)) - l.InFlight; free > 0 {
			avail += free
		}
	}
	return avail
}

func bestPeerSRTT(ps PeerSnapshot, fallback time.Duration) time.Duration {
	best := fallback
	set := false
	for _, l := range ps.Lanes {
		if !l.Active || l.SRTT <= 0 {
			continue
		}
		if !set || l.SRTT < best {
			best = l.SRTT
			set = true
		}
	}
	return max(best, DefaultSchedulerMinRTT)
}

func scorePeerFromSnapshot(ps PeerSnapshot, cfg PacketSchedulerConfig, now time.Time) float64 {
	best := 0.0
	chunkBytes := float64(max(cfg.DefaultChunkBytes, 1))
	healthFactor := math.Max(0.01, ps.HealthScore*ps.HealthScore)
	for _, l := range ps.Lanes {
		if !l.Active || int(math.Floor(l.Cwnd)) <= l.InFlight {
			continue
		}
		if !l.BackoffUntil.IsZero() && now.Before(l.BackoffUntil) {
			continue
		}
		srttSec := max(l.SRTT.Seconds(), DefaultSchedulerMinRTT.Seconds())
		windowRate := l.Cwnd / srttSec
		rateScore := windowRate
		if l.EwmaThroughputBPS > 0 {
			ewmaPkts := l.EwmaThroughputBPS / chunkBytes
			rateScore = 0.5*windowRate + 0.5*ewmaPkts
		}
		loadFactor := 1.0 / (1.0 + 0.15*float64(l.InFlight) + 0.05*float64(ps.InFlight))
		sc := rateScore * healthFactor * loadFactor
		if sc > best {
			best = sc
		}
	}
	return best
}

func (f *fetchCoordinator) publishProgressState() {
	active := make([]string, 0, len(f.peersUsed))
	for p := range f.peersUsed {
		active = append(active, p)
	}
	sort.Strings(active)

	var quarantined []string
	for p := range f.quarantined {
		quarantined = append(quarantined, p)
	}
	sort.Strings(quarantined)

	f.swarm.mu.Lock()
	st := f.swarm.streamProgress[f.sk]
	st.activePeers = active
	st.quarantinedPeers = quarantined
	st.hedgesIssued = f.hedgesIssued
	st.rejectedPackets = f.rejectedPackets
	f.swarm.streamProgress[f.sk] = st
	f.swarm.mu.Unlock()
}

func (f *fetchCoordinator) assembleAndVerifyResult(
	mf PacketManifest,
	hasMF bool,
	seal PacketStreamSeal,
	hasSeal bool,
	total uint64,
) (FetchStreamResult, error) {
	packets := make([]SignedPacket, total)
	var totalBytes uint64
	for seq := uint64(0); seq < total; seq++ {
		pkt, ok, err := f.swarm.cache.Get(f.req.SwarmID, f.req.StreamID, seq)
		if err != nil {
			return FetchStreamResult{}, err
		}
		if !ok {
			return FetchStreamResult{}, fmt.Errorf("%w: missing packet seq %d during assembly", ErrInvalidPacket, seq)
		}
		if err := validateFetchStreamKind(f.req, pkt.Kind, "packet"); err != nil {
			return FetchStreamResult{}, err
		}
		packets[seq] = pkt
		totalBytes += uint64(len(pkt.Payload))
	}

	if hasMF {
		if err := validateFetchStreamKind(f.req, mf.Kind, "manifest"); err != nil {
			return FetchStreamResult{}, err
		}
	}
	if hasSeal {
		if err := validateFetchStreamKind(f.req, seal.Kind, "seal"); err != nil {
			return FetchStreamResult{}, err
		}
	}

	expectedPub := slices.Clone(f.req.ExpectedAuthorPub)
	if len(expectedPub) == 0 && hasMF {
		expectedPub = slices.Clone(mf.AuthorPubKey)
	}
	if len(expectedPub) == 0 && hasSeal {
		expectedPub = slices.Clone(seal.AuthorPubKey)
	}
	if len(expectedPub) == 0 {
		expectedPub = slices.Clone(packets[0].AuthorPubKey)
	}

	var mfPtr *PacketManifest
	if hasMF {
		cp := mf.Clone()
		mfPtr = &cp
	}
	var sealPtr *PacketStreamSeal
	if hasSeal {
		cp := seal.Clone()
		sealPtr = &cp
		if err := VerifyPacketStreamComplete(mfPtr, packets, seal, expectedPub); err != nil {
			return FetchStreamResult{}, err
		}
	} else {
		if err := VerifyPacketChain(packets, expectedPub); err != nil {
			return FetchStreamResult{}, err
		}
		if mfPtr != nil && mfPtr.MerkleRoot != "" {
			hashes := make([]string, len(packets))
			for i := range packets {
				hashes[i] = packets[i].PacketHash()
				if err := VerifySignedPacketMerkleProof(packets[i], mfPtr.MerkleRoot, mfPtr.TotalPackets); err != nil {
					return FetchStreamResult{}, err
				}
			}
			gotRoot, err := ComputePacketMerkleRoot(hashes)
			if err != nil {
				return FetchStreamResult{}, err
			}
			if gotRoot != mfPtr.MerkleRoot {
				return FetchStreamResult{}, fmt.Errorf("%w: merkle root mismatch", ErrPacketMerkleProof)
			}
		}
	}

	payload := make([]byte, 0, totalBytes)
	for i := range packets {
		payload = append(payload, packets[i].Payload...)
	}
	sum := sha256.Sum256(payload)
	totalSHA := hex.EncodeToString(sum[:])
	if mfPtr != nil && mfPtr.TotalSHA256 != "" && mfPtr.TotalSHA256 != totalSHA {
		return FetchStreamResult{}, fmt.Errorf("%w: payload sha256 %s != manifest %s", ErrPacketDigest, totalSHA, mfPtr.TotalSHA256)
	}

	peersUsed := make([]string, 0, len(f.peersUsed))
	for p := range f.peersUsed {
		peersUsed = append(peersUsed, p)
	}
	sort.Strings(peersUsed)

	var quarantined []string
	for p := range f.quarantined {
		quarantined = append(quarantined, p)
	}
	sort.Strings(quarantined)

	f.swarm.mu.Lock()
	st := f.swarm.streamProgress[f.sk]
	st.verifiedComplete = true
	st.activePeers = peersUsed
	st.quarantinedPeers = quarantined
	st.hedgesIssued = f.hedgesIssued
	st.rejectedPackets = f.rejectedPackets
	f.swarm.streamProgress[f.sk] = st
	f.swarm.mu.Unlock()

	return FetchStreamResult{
		StreamID:         f.req.StreamID,
		SwarmID:          f.req.SwarmID,
		Manifest:         mfPtr,
		Seal:             sealPtr,
		Packets:          packets,
		Payload:          payload,
		TotalSHA256:      totalSHA,
		Verified:         true,
		PeersUsed:        peersUsed,
		HedgesIssued:     f.hedgesIssued,
		RejectedPackets:  f.rejectedPackets,
		QuarantinedPeers: quarantined,
	}, nil
}

func (s *PacketSwarm) registerFetchObserver(sk routerStreamKey, obs *fetchObserver) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.fetchObservers[sk]
	if m == nil {
		m = make(map[*fetchObserver]struct{})
		s.fetchObservers[sk] = m
	}
	m[obs] = struct{}{}
}

func (s *PacketSwarm) unregisterFetchObserver(sk routerStreamKey, obs *fetchObserver) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m := s.fetchObservers[sk]; m != nil {
		delete(m, obs)
		if len(m) == 0 {
			delete(s.fetchObservers, sk)
		}
	}
}

func (s *PacketSwarm) notifyObservers(sk routerStreamKey, ev fetchStreamEvent) {
	s.mu.Lock()
	m := s.fetchObservers[sk]
	list := make([]*fetchObserver, 0, len(m))
	for obs := range m {
		list = append(list, obs)
	}
	s.mu.Unlock()

	for _, obs := range list {
		obs.push(ev)
	}
}
