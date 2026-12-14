package comlinkbridge

import (
	"context"
	"crypto/ed25519"
	"crypto/subtle"
	"errors"
	"fmt"
	"slices"
	"time"
)

func (r *PacketRouter) removePendingSealedLiveLocked(sk routerStreamKey, seq uint64) (pendingSealedLiveEntry, bool) {
	byStream := r.pendingSealedLive[sk]
	if byStream == nil {
		return pendingSealedLiveEntry{}, false
	}
	ent, ok := byStream[seq]
	if !ok {
		return pendingSealedLiveEntry{}, false
	}
	delete(byStream, seq)
	r.pendingSealedLiveBytes = max(r.pendingSealedLiveBytes-ent.sizeBytes, 0)
	if len(byStream) == 0 {
		delete(r.pendingSealedLive, sk)
	}
	return ent, true
}

func (r *PacketRouter) purgePendingSealedLiveStreamLocked(sk routerStreamKey) []pendingSealedLiveEntry {
	byStream := r.pendingSealedLive[sk]
	if len(byStream) == 0 {
		return nil
	}
	out := make([]pendingSealedLiveEntry, 0, len(byStream))
	for _, ent := range byStream {
		r.pendingSealedLiveBytes = max(r.pendingSealedLiveBytes-ent.sizeBytes, 0)
		out = append(out, ent)
	}
	delete(r.pendingSealedLive, sk)
	return out
}

func (r *PacketRouter) evictExpiredPendingSealedLiveLocked(now time.Time) {
	for sk, byStream := range r.pendingSealedLive {
		for seq, ent := range byStream {
			if !ent.expiresAt.IsZero() && !now.Before(ent.expiresAt) {
				delete(byStream, seq)
				r.pendingSealedLiveBytes = max(r.pendingSealedLiveBytes-ent.sizeBytes, 0)
			}
		}
		if len(byStream) == 0 {
			delete(r.pendingSealedLive, sk)
		}
	}
}

func (r *PacketRouter) rejectPurgedPendingSealedLive(ctx context.Context, purged []pendingSealedLiveEntry, now time.Time, reason string, err error) {
	for _, ent := range purged {
		pkt := ent.frame.Envelope.Packet
		if pkt == nil {
			continue
		}
		r.recordReject(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, ent.del.FromPeer, ent.del.Lane, ent.frame.AttemptID, reason, err)
		if ent.del.FromPeer != "" {
			r.failoverPendingWantUpstream(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, ent.del.FromPeer, now)
		}
	}
}

func (r *PacketRouter) stagePendingSealedLive(sk routerStreamKey, entry pendingSealedLiveEntry, now time.Time) (staged bool, retry bool, err error) {
	pkt := entry.frame.Envelope.Packet
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false, false, ErrMeshRouterClosed
	}
	r.evictExpiredPendingSealedLiveLocked(now)
	if mf, hasMF := r.manifests[sk]; hasMF && !isOpenLiveManifest(mf) {
		return false, false, fmt.Errorf("%w: missing merkle_proof on static stream packet seq %d", ErrPacketMerkleProof, pkt.Seq)
	}
	seal, hasSeal := r.seals[sk]
	if !hasSeal {
		return false, true, nil
	}
	if pkt.Seq >= seal.TotalPackets {
		return false, false, fmt.Errorf("%w: seq %d >= seal total_packets %d", ErrPacketSeal, pkt.Seq, seal.TotalPackets)
	}
	if pkt.Seq == seal.TotalPackets-1 {
		return false, true, nil
	}
	if exp := r.sealedLiveExpected[sk]; exp != nil {
		if _, ok := exp[pkt.Seq]; ok {
			return false, true, nil
		}
	}
	byStream := r.pendingSealedLive[sk]
	if byStream != nil {
		if existing, exists := byStream[pkt.Seq]; exists {
			if subtle.ConstantTimeCompare([]byte(existing.pktHash), []byte(entry.pktHash)) == 1 {
				if entry.expiresAt.After(existing.expiresAt) {
					existing.expiresAt = entry.expiresAt
					byStream[pkt.Seq] = existing
				}
				return true, false, nil
			}
			return false, false, fmt.Errorf("%w: conflicting unanchored live packet at (%s, %d)", ErrPacketCacheConflict, sk.StreamID, pkt.Seq)
		}
		if len(byStream) >= maxPendingSealedLivePerStream {
			return false, false, fmt.Errorf("%w: pending sealed live buffer full for stream %q", ErrPacketMerkleProof, sk.StreamID)
		}
	}
	if r.pendingSealedLiveBytes+entry.sizeBytes > maxPendingSealedLiveBytes {
		return false, false, fmt.Errorf("%w: pending sealed live byte limit exceeded", ErrPacketMerkleProof)
	}
	if byStream == nil {
		byStream = make(map[uint64]pendingSealedLiveEntry)
		r.pendingSealedLive[sk] = byStream
	}
	byStream[pkt.Seq] = entry
	r.pendingSealedLiveBytes += entry.sizeBytes
	return true, false, nil
}

func (r *PacketRouter) reconcileCachedPacketsWithSeal(ctx context.Context, sk routerStreamKey, seal PacketStreamSeal, now time.Time) {
	pkts, err := r.cache.StreamPackets(sk.SwarmID, sk.StreamID)
	localExp := map[uint64]string{
		seal.TotalPackets - 1: seal.ChainTipHash,
	}
	if err == nil {
		for _, pkt := range pkts {
			pktHash := pkt.PacketHash()
			if pktHash == "" {
				continue
			}
			if verifyPacketMatchesSealMetadata(pkt, pkt.AuthorPubKey, seal) != nil {
				r.cache.DeleteEntryIfHash(sk.SwarmID, sk.StreamID, pkt.Seq, pktHash)
				continue
			}
			r.mu.Lock()
			mf, hasMF := r.manifests[sk]
			staticMF := hasMF && !isOpenLiveManifest(mf)
			r.mu.Unlock()

			if pkt.MerkleProof != nil {
				if VerifySignedPacketMerkleProof(pkt, seal.MerkleRoot, seal.TotalPackets) != nil {
					r.cache.DeleteEntryIfHash(sk.SwarmID, sk.StreamID, pkt.Seq, pktHash)
					continue
				}
				if !staticMF && pkt.Seq > 0 && isValidSHA256Hex(pkt.PrevPacketHash) {
					localExp[pkt.Seq-1] = pkt.PrevPacketHash
					r.mu.Lock()
					if exp := r.sealedLiveExpected[sk]; exp != nil {
						delete(exp, pkt.Seq)
						exp[pkt.Seq-1] = pkt.PrevPacketHash
					}
					r.mu.Unlock()
				}
				continue
			}
			if pkt.Total > 0 || staticMF {
				r.cache.DeleteEntryIfHash(sk.SwarmID, sk.StreamID, pkt.Seq, pktHash)
				continue
			}

			expHash, hasExp := localExp[pkt.Seq]
			validPrev := (pkt.Seq == 0 && subtle.ConstantTimeCompare([]byte(pkt.PrevPacketHash), []byte(GenesisPacketHash(pkt.StreamID))) == 1) ||
				(pkt.Seq > 0 && isValidSHA256Hex(pkt.PrevPacketHash))
			if hasExp {
				hashOK := subtle.ConstantTimeCompare([]byte(pktHash), []byte(expHash)) == 1
				singleOK := seal.TotalPackets != 1 || verifySinglePacketSealMerkleRoot(pktHash, seal.MerkleRoot) == nil
				if validPrev && hashOK && singleOK {
					if pkt.Seq > 0 {
						localExp[pkt.Seq-1] = pkt.PrevPacketHash
					}
					r.mu.Lock()
					if exp := r.sealedLiveExpected[sk]; exp != nil {
						delete(exp, pkt.Seq)
						if pkt.Seq > 0 {
							exp[pkt.Seq-1] = pkt.PrevPacketHash
						}
					}
					r.mu.Unlock()
					continue
				}
				r.cache.DeleteEntryIfHash(sk.SwarmID, sk.StreamID, pkt.Seq, pktHash)
				continue
			}
			// Pre-seal proof-less live packet not yet anchored to seal.ChainTipHash:
			// evict from cache and stage off-cache until suffix linkage proves membership.
			if r.cache.DeleteEntryIfHash(sk.SwarmID, sk.StreamID, pkt.Seq, pktHash) && validPrev {
				cp := pkt.Clone()
				env := NewPacketDataEnvelope("", now.UnixMilli(), cp)
				_, _, _ = r.stagePendingSealedLive(sk, pendingSealedLiveEntry{
					frame:          MeshPacketFrame{Envelope: env, OriginPeer: r.nodeID},
					pktHash:        pktHash,
					authorPub:      slices.Clone(cp.AuthorPubKey),
					sizeBytes:      packetEntryOverhead(cp) + int64(len(cp.Payload)),
					expiresAt:      now.Add(r.cfg.PendingWantTTL),
					alreadyEmitted: true,
				}, now)
			}
		}
	}

	r.mu.Lock()
	if !r.closed {
		if _, stillSealed := r.seals[sk]; stillSealed {
			r.sealReconciled[sk] = true
		}
	}
	r.mu.Unlock()

	r.promotePendingSealedLive(ctx, sk, now)
}

func (r *PacketRouter) verifyIncomingPacketFailClosed(pkt SignedPacket) (ed25519.PublicKey, error) {
	authorPub, _, _, _, err := r.verifyIncomingPacket(pkt)
	return authorPub, err
}

func (r *PacketRouter) verifyIncomingPacket(pkt SignedPacket) (ed25519.PublicKey, string, bool, bool, error) {
	if err := pkt.Validate(); err != nil {
		return nil, "", false, false, err
	}
	candidates, pinned, err := r.resolveCandidateAuthorKeys(pkt.SwarmID, pkt.StreamID, pkt.AuthorID, pkt.AuthorPubKey)
	if err != nil {
		return nil, "", false, false, err
	}
	var authorPub ed25519.PublicKey
	if pinned {
		var lastErr error
		for _, cand := range candidates {
			if vErr := VerifyPacket(pkt, cand); vErr == nil {
				authorPub = cand
				break
			} else {
				lastErr = vErr
			}
		}
		if len(authorPub) == 0 {
			if lastErr == nil {
				lastErr = ErrPacketSignature
			}
			return nil, "", false, false, lastErr
		}
	} else {
		if err := VerifyPacket(pkt, pkt.AuthorPubKey); err != nil {
			return nil, "", false, false, err
		}
		authorPub = slices.Clone(pkt.AuthorPubKey)
	}

	pktHash := pkt.PacketHash()
	if pktHash == "" {
		return nil, "", false, false, fmt.Errorf("%w: failed to compute packet hash", ErrInvalidPacket)
	}

	sk := routerStreamKey{SwarmID: pkt.SwarmID, StreamID: pkt.StreamID}
	r.mu.Lock()
	mf, hasMF := r.manifests[sk]
	seal, hasSeal := r.seals[sk]
	sealReconciled := r.sealReconciled[sk]
	var expectedLiveHash string
	var hasExpectedLiveHash bool
	if hasSeal {
		if exp := r.sealedLiveExpected[sk]; exp != nil {
			expectedLiveHash, hasExpectedLiveHash = exp[pkt.Seq]
		}
	}
	r.mu.Unlock()

	expectedRoot := ""
	expectedTotal := uint64(0)
	if hasMF {
		if pkt.TaskID != mf.TaskID {
			return nil, "", hasMF, hasSeal, fmt.Errorf("%w: packet task_id mismatch against manifest", ErrPacketManifest)
		}
		if pkt.Generation != mf.Generation {
			return nil, "", hasMF, hasSeal, fmt.Errorf("%w: packet generation mismatch against manifest", ErrPacketManifest)
		}
		if mf.Kind != pkt.Kind {
			return nil, "", hasMF, hasSeal, fmt.Errorf("%w: packet kind mismatch against manifest", ErrPacketManifest)
		}
		if subtle.ConstantTimeCompare(authorPub, mf.AuthorPubKey) != 1 || pkt.AuthorID != mf.AuthorID {
			return nil, "", hasMF, hasSeal, fmt.Errorf("%w: packet author mismatch against manifest", ErrPacketSignature)
		}
		if mf.TotalPackets > 0 && pkt.Seq >= mf.TotalPackets {
			return nil, "", hasMF, hasSeal, fmt.Errorf("%w: seq %d >= total_packets %d", ErrPacketManifest, pkt.Seq, mf.TotalPackets)
		}
		if mf.TotalPackets > 0 && pkt.Total > 0 && pkt.Total != mf.TotalPackets {
			return nil, "", hasMF, hasSeal, fmt.Errorf("%w: packet total %d != manifest total_packets %d", ErrPacketManifest, pkt.Total, mf.TotalPackets)
		}
		if mf.GenesisHash != "" && pkt.Seq == 0 && subtle.ConstantTimeCompare([]byte(pkt.PrevPacketHash), []byte(mf.GenesisHash)) != 1 {
			return nil, "", hasMF, hasSeal, fmt.Errorf("%w: seq 0 prev_packet_hash != manifest genesis", ErrPacketChain)
		}
		if mf.MerkleRoot != "" {
			expectedRoot = mf.MerkleRoot
			expectedTotal = mf.TotalPackets
		}
	}
	if hasSeal {
		if err := verifyPacketMatchesSealMetadata(pkt, authorPub, seal); err != nil {
			return nil, "", hasMF, hasSeal, err
		}
		if expectedRoot == "" && seal.MerkleRoot != "" {
			expectedRoot = seal.MerkleRoot
			expectedTotal = seal.TotalPackets
		}
	}

	if pkt.Seq == 0 {
		wantGenesis := GenesisPacketHash(pkt.StreamID)
		if subtle.ConstantTimeCompare([]byte(pkt.PrevPacketHash), []byte(wantGenesis)) != 1 {
			return nil, "", hasMF, hasSeal, fmt.Errorf("%w: seq 0 prev_packet_hash != genesis", ErrPacketChain)
		}
	}

	// Proof-less live trickle packets (signed with Total == 0 and MerkleProof == nil)
	// may arrive after OpPacketSeal overtakes them on the wire. Only accept them when
	// no static manifest exists AND the packet hash is cryptographically anchored to
	// seal.ChainTipHash (directly at seq == TotalPackets-1, with single-leaf Merkle
	// root check when TotalPackets == 1, or via an unbroken backward chain recorded
	// in sealedLiveExpected). Unanchored non-tip live packets fail closed with
	// errSealedLivePacketDeferred so handleData stages them off-cache until linked.
	liveSealedEligible := hasSeal && (!hasMF || isOpenLiveManifest(mf)) && pkt.Total == 0 && pkt.MerkleProof == nil
	if liveSealedEligible {
		if pkt.Seq > 0 && !isValidSHA256Hex(pkt.PrevPacketHash) {
			return nil, "", hasMF, hasSeal, fmt.Errorf("%w: missing prev_packet_hash on live packet seq %d", ErrPacketChain, pkt.Seq)
		}
		if !hasExpectedLiveHash && pkt.Seq == seal.TotalPackets-1 {
			expectedLiveHash = seal.ChainTipHash
			hasExpectedLiveHash = true
		}
		anchored := false
		if hasExpectedLiveHash {
			if subtle.ConstantTimeCompare([]byte(pktHash), []byte(expectedLiveHash)) != 1 {
				return nil, "", hasMF, hasSeal, fmt.Errorf("%w: sealed live packet seq %d hash mismatch", ErrPacketChain, pkt.Seq)
			}
			if seal.TotalPackets == 1 {
				if err := verifySinglePacketSealMerkleRoot(pktHash, seal.MerkleRoot); err != nil {
					return nil, "", hasMF, hasSeal, err
				}
			}
			anchored = true
		} else if sealReconciled {
			if cachedPkt, ok, gErr := r.cache.Get(pkt.SwarmID, pkt.StreamID, pkt.Seq); gErr == nil && ok {
				if subtle.ConstantTimeCompare([]byte(cachedPkt.PacketHash()), []byte(pktHash)) != 1 {
					return nil, "", hasMF, hasSeal, fmt.Errorf("%w: conflicting sealed live packet at seq %d", ErrPacketCacheConflict, pkt.Seq)
				}
				anchored = true
			}
		}
		if !anchored {
			if pkt.Seq > 0 {
				if prevPkt, ok, gErr := r.cache.Get(pkt.SwarmID, pkt.StreamID, pkt.Seq-1); gErr == nil && ok {
					if subtle.ConstantTimeCompare([]byte(pkt.PrevPacketHash), []byte(prevPkt.PacketHash())) != 1 {
						return nil, "", hasMF, hasSeal, fmt.Errorf("%w: prev_packet_hash break at seq %d", ErrPacketChain, pkt.Seq)
					}
				}
			}
			return authorPub, pktHash, hasMF, hasSeal, errSealedLivePacketDeferred
		}
	} else if expectedRoot != "" {
		if err := VerifySignedPacketMerkleProof(pkt, expectedRoot, expectedTotal); err != nil {
			return nil, "", hasMF, hasSeal, err
		}
	} else if pkt.MerkleProof != nil {
		if pkt.MerkleProof.Root == "" {
			return nil, "", hasMF, hasSeal, fmt.Errorf("%w: missing merkle_proof root on packet seq %d", ErrPacketMerkleProof, pkt.Seq)
		}
		if err := VerifySignedPacketMerkleProof(pkt, pkt.MerkleProof.Root, pkt.Total); err != nil {
			return nil, "", hasMF, hasSeal, err
		}
	} else if pkt.Total > 0 {
		return nil, "", hasMF, hasSeal, fmt.Errorf("%w: missing merkle_proof on fixed-size packet seq %d", ErrPacketMerkleProof, pkt.Seq)
	}

	// Verify PrevPacketHash chain links against adjacent cached packets.
	if pkt.Seq > 0 {
		if prevPkt, ok, gErr := r.cache.Get(pkt.SwarmID, pkt.StreamID, pkt.Seq-1); gErr == nil && ok {
			wantPrev := prevPkt.PacketHash()
			if subtle.ConstantTimeCompare([]byte(pkt.PrevPacketHash), []byte(wantPrev)) != 1 {
				return nil, "", hasMF, hasSeal, fmt.Errorf("%w: prev_packet_hash break at seq %d", ErrPacketChain, pkt.Seq)
			}
		}
	}
	if nextPkt, ok, gErr := r.cache.Get(pkt.SwarmID, pkt.StreamID, pkt.Seq+1); gErr == nil && ok {
		if subtle.ConstantTimeCompare([]byte(nextPkt.PrevPacketHash), []byte(pktHash)) != 1 {
			return nil, "", hasMF, hasSeal, fmt.Errorf("%w: forward chain break at seq %d", ErrPacketChain, pkt.Seq)
		}
	}
	return authorPub, pktHash, hasMF, hasSeal, nil
}

func (r *PacketRouter) handleData(ctx context.Context, del MeshPacketDelivery, frame MeshPacketFrame, now time.Time) {
	pkt := *frame.Envelope.Packet

	if err := r.checkPeerKindPolicy(del.FromPeer, pkt.Kind); err != nil {
		r.recordKindPolicyReject(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, del.Lane, frame.AttemptID, "packet kind denied by policy", err)
		return
	}

	sk := routerStreamKey{SwarmID: pkt.SwarmID, StreamID: pkt.StreamID}
	for range 3 {
		// Fail-closed cryptographic & Merkle/seal-chain verification BEFORE touching cache or forwarding.
		authorPub, pktHash, hadMF, hadSeal, err := r.verifyIncomingPacket(pkt)
		if errors.Is(err, errSealedLivePacketDeferred) {
			entry := pendingSealedLiveEntry{
				del:       del,
				frame:     frame.Clone(),
				pktHash:   pktHash,
				authorPub: slices.Clone(authorPub),
				sizeBytes: packetEntryOverhead(pkt) + int64(len(pkt.Payload)),
				expiresAt: now.Add(r.cfg.PendingWantTTL),
			}
			staged, retry, stageErr := r.stagePendingSealedLive(sk, entry, now)
			if retry {
				continue
			}
			if stageErr != nil || !staged {
				if stageErr == nil {
					stageErr = errSealedLivePacketDeferred
				}
				r.recordReject(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, del.Lane, frame.AttemptID, stageErr.Error(), stageErr)
				r.failoverPendingWantUpstream(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, now)
				return
			}
			// Guard against concurrent acceptance inserting pkt right before staging locked r.mu.
			if r.cache.Has(pkt.SwarmID, pkt.StreamID, pkt.Seq) {
				r.mu.Lock()
				if cur, ok := r.pendingSealedLive[sk][pkt.Seq]; ok && subtle.ConstantTimeCompare([]byte(cur.pktHash), []byte(pktHash)) == 1 {
					r.removePendingSealedLiveLocked(sk, pkt.Seq)
					r.mu.Unlock()
					continue
				}
				r.mu.Unlock()
			}
			return
		}
		if err != nil {
			r.recordReject(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, del.Lane, frame.AttemptID, err.Error(), err)
			r.failoverPendingWantUpstream(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, now)
			return
		}
		if r.commitAcceptedData(ctx, del, frame, authorPub, pktHash, hadMF, hadSeal, now, false) {
			r.promotePendingSealedLive(ctx, sk, now)
		}
		return
	}
	r.recordReject(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, del.Lane, frame.AttemptID, errSealedLivePacketDeferred.Error(), errSealedLivePacketDeferred)
	r.failoverPendingWantUpstream(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, now)
}

func (r *PacketRouter) commitAcceptedData(
	ctx context.Context,
	del MeshPacketDelivery,
	frame MeshPacketFrame,
	authorPub ed25519.PublicKey,
	pktHash string,
	hadMF bool,
	hadSeal bool,
	now time.Time,
	alreadyEmitted bool,
) bool {
	pkt := *frame.Envelope.Packet
	sk := routerStreamKey{SwarmID: pkt.SwarmID, StreamID: pkt.StreamID}

	if _, insErr := r.cache.InsertForSwarm(pkt.SwarmID, pkt, authorPub); insErr != nil {
		if !alreadyEmitted {
			r.recordReject(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, del.Lane, frame.AttemptID, insErr.Error(), insErr)
			r.failoverPendingWantUpstream(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, now)
		}
		return false
	}

	// Close TOCTOU window if a manifest or seal was installed concurrently between
	// verifyIncomingPacket and InsertForSwarm.
	r.mu.Lock()
	_, nowHasMF := r.manifests[sk]
	_, nowHasSeal := r.seals[sk]
	r.mu.Unlock()
	if (!hadMF && nowHasMF) || (!hadSeal && nowHasSeal) {
		_, _, _, _, reErr := r.verifyIncomingPacket(pkt)
		if reErr != nil {
			deleted := r.cache.DeleteEntryIfHash(pkt.SwarmID, pkt.StreamID, pkt.Seq, pktHash)
			if errors.Is(reErr, errSealedLivePacketDeferred) && !deleted {
				r.mu.Lock()
				if cur, ok := r.pendingSealedLive[sk][pkt.Seq]; ok && subtle.ConstantTimeCompare([]byte(cur.pktHash), []byte(pktHash)) == 1 {
					if cur.alreadyEmitted && !alreadyEmitted {
						cur.del = del
						cur.frame = frame.Clone()
						cur.alreadyEmitted = false
						r.pendingSealedLive[sk][pkt.Seq] = cur
					}
					r.mu.Unlock()
					return false
				}
				r.mu.Unlock()
			}
			if errors.Is(reErr, errSealedLivePacketDeferred) && deleted {
				staged, retry, stageErr := r.stagePendingSealedLive(sk, pendingSealedLiveEntry{
					del:            del,
					frame:          frame.Clone(),
					pktHash:        pktHash,
					authorPub:      slices.Clone(authorPub),
					sizeBytes:      packetEntryOverhead(pkt) + int64(len(pkt.Payload)),
					expiresAt:      now.Add(r.cfg.PendingWantTTL),
					alreadyEmitted: alreadyEmitted,
				}, now)
				if staged {
					return false
				}
				if retry {
					if _, _, _, _, retryErr := r.verifyIncomingPacket(pkt); retryErr == nil {
						if _, insRetryErr := r.cache.InsertForSwarm(pkt.SwarmID, pkt, authorPub); insRetryErr == nil {
							reErr = nil
						} else {
							reErr = insRetryErr
						}
					} else {
						reErr = retryErr
					}
				} else if stageErr != nil {
					reErr = stageErr
				}
			}
		}
		if reErr != nil {
			if !alreadyEmitted {
				r.recordReject(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, del.Lane, frame.AttemptID, reErr.Error(), reErr)
				r.failoverPendingWantUpstream(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, now)
			}
			return false
		}
	}

	var conflictStaged *pendingSealedLiveEntry
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return false
	}
	if _, sealed := r.seals[sk]; sealed {
		if staged, ok := r.removePendingSealedLiveLocked(sk, pkt.Seq); ok {
			if subtle.ConstantTimeCompare([]byte(staged.pktHash), []byte(pktHash)) != 1 {
				cp := staged
				conflictStaged = &cp
			}
		}
		curMF, hasCurMF := r.manifests[sk]
		if !hasCurMF || isOpenLiveManifest(curMF) {
			if exp := r.sealedLiveExpected[sk]; exp != nil {
				delete(exp, pkt.Seq)
				if pkt.Seq > 0 && isValidSHA256Hex(pkt.PrevPacketHash) {
					exp[pkt.Seq-1] = pkt.PrevPacketHash
				} else if len(exp) == 0 {
					delete(r.sealedLiveExpected, sk)
				}
			}
		}
	}
	r.mu.Unlock()

	if conflictStaged != nil {
		cpPkt := conflictStaged.frame.Envelope.Packet
		if cpPkt != nil {
			r.recordReject(ctx, cpPkt.SwarmID, cpPkt.StreamID, cpPkt.Seq, conflictStaged.del.FromPeer, conflictStaged.del.Lane, conflictStaged.frame.AttemptID, "staged sealed live packet conflicts with verified packet", ErrPacketCacheConflict)
			if conflictStaged.del.FromPeer != "" {
				r.failoverPendingWantUpstream(ctx, cpPkt.SwarmID, cpPkt.StreamID, cpPkt.Seq, conflictStaged.del.FromPeer, now)
			}
		}
	}

	if !alreadyEmitted {
		r.recordStreamKind(sk, pkt.Kind)
		r.stats.packetsVerified.Add(1)

		r.emitPacket(RouterPacketVerifyEvent{
			SwarmID:   pkt.SwarmID,
			StreamID:  pkt.StreamID,
			Packet:    pkt.Clone(),
			FromPeer:  del.FromPeer,
			Lane:      del.Lane,
			AttemptID: frame.AttemptID,
			At:        now,
		})
	}

	// Satisfy any pending downstream OpPacketWant waiters (multi-hop PIT delivery).
	seqKey := routerSeqKey{SwarmID: pkt.SwarmID, StreamID: pkt.StreamID, Seq: pkt.Seq}
	r.mu.Lock()
	waiters := r.pendingWants[seqKey]
	if len(waiters) > 0 {
		delete(r.pendingWants, seqKey)
	}
	delete(r.upstreamWants, seqKey)
	r.mu.Unlock()

	deliveredPeers := make(map[string]bool, len(waiters)+1)
	if del.FromPeer != "" {
		deliveredPeers[del.FromPeer] = true
	}
	for _, w := range waiters {
		if now.After(w.expiresAt) || w.peer == "" || w.peer == r.nodeID || deliveredPeers[w.peer] {
			continue
		}
		if w.hopTTL <= 0 || slices.Contains(frame.RoutePath, w.peer) {
			continue
		}
		if r.checkPeerKindPolicy(w.peer, pkt.Kind) != nil {
			continue
		}
		deliveredPeers[w.peer] = true
		fwd := frame.Clone()
		fwd.MsgID = r.nextMsgID("dp")
		fwd.FromPeer = r.nodeID
		fwd.TargetPeer = w.peer
		fwd.Lane = w.lane
		fwd.AttemptID = w.attemptID
		fwd.HopTTL = max(w.hopTTL, 1)
		fwd.HopCount++
		fwd.RoutePath = append(fwd.RoutePath, r.nodeID)
		fwd.RelayRequest = false
		if r.transport.Send(ctx, w.peer, w.lane, fwd) == nil {
			r.stats.packetsForwarded.Add(1)
		}
	}

	if alreadyEmitted || frame.HopTTL <= 1 {
		return true
	}

	// Targeted forwarding if TargetPeer is another node not yet satisfied by pendingWants.
	if frame.TargetPeer != "" && frame.TargetPeer != r.nodeID && !deliveredPeers[frame.TargetPeer] {
		dataKey := fmt.Sprintf("%s\x00%s\x00%d\x00%s\x00%s", pkt.SwarmID, pkt.StreamID, pkt.Seq, frame.OriginPeer, frame.TargetPeer)
		r.mu.Lock()
		dup := r.seenData.checkAndMark(dataKey, now)
		r.mu.Unlock()
		if !dup {
			targets := r.forwardTargetsForKind(pkt.Kind, del.FromPeer, frame.RoutePath, frame.TargetPeer, deliveredPeers)
			if len(targets) > 0 {
				fwd := frame.Clone()
				fwd.MsgID = r.nextMsgID("dt")
				fwd.FromPeer = r.nodeID
				fwd.HopTTL--
				fwd.HopCount++
				fwd.RoutePath = append(fwd.RoutePath, r.nodeID)
				if r.sendToPeers(ctx, targets, del.Lane, fwd) == nil {
					r.stats.packetsForwarded.Add(1)
				}
			}
		}
		return true
	}

	// Unsolicited multi-hop trickle broadcast (when RelayRequest is true).
	if frame.RelayRequest {
		dataKey := fmt.Sprintf("%s\x00%s\x00%d\x00%s", pkt.SwarmID, pkt.StreamID, pkt.Seq, frame.OriginPeer)
		r.mu.Lock()
		dup := r.seenData.checkAndMark(dataKey, now)
		r.mu.Unlock()
		if dup {
			r.stats.loopsSuppressed.Add(1)
			return true
		}
		targets := r.forwardTargetsForKind(pkt.Kind, del.FromPeer, frame.RoutePath, "", deliveredPeers)
		if len(targets) > 0 {
			fwd := frame.Clone()
			fwd.MsgID = r.nextMsgID("dr")
			fwd.FromPeer = r.nodeID
			fwd.HopTTL--
			fwd.HopCount++
			fwd.RoutePath = append(fwd.RoutePath, r.nodeID)
			if r.sendToPeers(ctx, targets, del.Lane, fwd) == nil {
				r.stats.packetsForwarded.Add(1)
			}
		}
	}
	return true
}

func (r *PacketRouter) promotePendingSealedLive(ctx context.Context, sk routerStreamKey, now time.Time) {
	for {
		var (
			entry    pendingSealedLiveEntry
			hasEntry bool
			hasMF    bool
			mismatch bool
		)
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return
		}
		r.evictExpiredPendingSealedLiveLocked(now)
		var mf PacketManifest
		mf, hasMF = r.manifests[sk]
		if hasMF && !isOpenLiveManifest(mf) {
			purged := r.purgePendingSealedLiveStreamLocked(sk)
			delete(r.sealedLiveExpected, sk)
			r.mu.Unlock()
			r.rejectPurgedPendingSealedLive(ctx, purged, now, "static manifest requires merkle_proof", ErrPacketMerkleProof)
			return
		}
		seal, hasSeal := r.seals[sk]
		exp := r.sealedLiveExpected[sk]
		byStream := r.pendingSealedLive[sk]
		if hasSeal && len(exp) > 0 && len(byStream) > 0 {
			var bestSeq uint64
			found := false
			for seq := range exp {
				if _, ok := byStream[seq]; ok && (!found || seq > bestSeq) {
					bestSeq = seq
					found = true
				}
			}
			if found {
				entry, hasEntry = r.removePendingSealedLiveLocked(sk, bestSeq)
				wantHash := exp[bestSeq]
				if subtle.ConstantTimeCompare([]byte(entry.pktHash), []byte(wantHash)) != 1 ||
					(seal.TotalPackets == 1 && verifySinglePacketSealMerkleRoot(entry.pktHash, seal.MerkleRoot) != nil) {
					mismatch = true
				}
			}
		}
		r.mu.Unlock()

		if !hasEntry {
			return
		}
		pkt := *entry.frame.Envelope.Packet
		if mismatch {
			r.recordReject(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, entry.del.FromPeer, entry.del.Lane, entry.frame.AttemptID, "sealed live packet hash mismatch", ErrPacketChain)
			if entry.del.FromPeer != "" {
				r.failoverPendingWantUpstream(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, entry.del.FromPeer, now)
			}
			continue
		}
		if !entry.alreadyEmitted {
			if err := r.checkPeerKindPolicy(entry.del.FromPeer, pkt.Kind); err != nil {
				r.recordKindPolicyReject(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, entry.del.FromPeer, entry.del.Lane, entry.frame.AttemptID, "packet kind denied by policy", err)
				continue
			}
		}
		r.commitAcceptedData(ctx, entry.del, entry.frame, entry.authorPub, entry.pktHash, hasMF, true, now, entry.alreadyEmitted)
	}
}
