package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/subtle"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// BroadcastManifest announces a verified PacketManifest across the target peers (or all neighbors).
func (r *PacketRouter) BroadcastManifest(ctx context.Context, manifest PacketManifest, peers []string, hopTTL int) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if err := manifest.Validate(); err != nil {
		return err
	}
	if len(peers) == 0 {
		peers = r.transport.Peers()
	}
	ttl := r.effectiveHopTTL(hopTTL)
	msgID := r.nextMsgID("mf")
	now := r.nowUTC()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return ErrMeshRouterClosed
	}
	r.seenMsgs.checkAndMark(OpPacketManifest+"\x00"+msgID, now)
	r.mu.Unlock()

	env := NewPacketManifestEnvelope(msgID, now.UnixMilli(), manifest)
	frame := MeshPacketFrame{
		Envelope:   env,
		MsgID:      msgID,
		OriginPeer: r.nodeID,
		FromPeer:   r.nodeID,
		HopTTL:     ttl,
		HopCount:   0,
		RoutePath:  []string{r.nodeID},
	}
	targets := r.FilterAllowedPeers(manifest.Kind, peers)
	if len(targets) == 0 {
		return nil
	}
	return r.sendToPeers(ctx, targets, 0, frame)
}

// BroadcastSeal announces a verified PacketStreamSeal across the target peers (or all neighbors).
func (r *PacketRouter) BroadcastSeal(ctx context.Context, seal PacketStreamSeal, peers []string, hopTTL int) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if err := seal.Validate(); err != nil {
		return err
	}
	if len(peers) == 0 {
		peers = r.transport.Peers()
	}
	ttl := r.effectiveHopTTL(hopTTL)
	msgID := r.nextMsgID("seal")
	now := r.nowUTC()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return ErrMeshRouterClosed
	}
	r.seenMsgs.checkAndMark(OpPacketSeal+"\x00"+msgID, now)
	r.mu.Unlock()

	env := NewPacketSealEnvelope(msgID, now.UnixMilli(), seal)
	frame := MeshPacketFrame{
		Envelope:   env,
		MsgID:      msgID,
		OriginPeer: r.nodeID,
		FromPeer:   r.nodeID,
		HopTTL:     ttl,
		HopCount:   0,
		RoutePath:  []string{r.nodeID},
	}
	targets := r.FilterAllowedPeers(seal.Kind, peers)
	if len(targets) == 0 {
		return nil
	}
	return r.sendToPeers(ctx, targets, 0, frame)
}

// BroadcastHave builds and emits a 1-hop OpPacketHave (RLE/bitset auto-selected) to peers.
func (r *PacketRouter) BroadcastHave(ctx context.Context, swarmID, streamID string, total uint64, encoding PacketBitsetEncoding, peers []string) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if encoding == "" {
		encoding = BitsetEncodingAuto
	}
	have, err := r.cache.HavePacketScoped(swarmID, streamID, total, encoding)
	if err != nil {
		return err
	}
	if len(peers) == 0 {
		peers = r.transport.Peers()
	}
	msgID := r.nextMsgID("have")
	now := r.nowUTC()
	env := NewPacketHaveEnvelope(msgID, now.UnixMilli(), have)
	frame := MeshPacketFrame{
		Envelope:   env,
		MsgID:      msgID,
		OriginPeer: r.nodeID,
		FromPeer:   r.nodeID,
		HopTTL:     1,
		HopCount:   0,
		RoutePath:  []string{r.nodeID},
	}
	targets := r.filterAllowedPeersForStream(routerStreamKey{SwarmID: swarmID, StreamID: streamID}, peers)
	if len(targets) == 0 {
		return nil
	}
	return r.sendToPeers(ctx, targets, 0, frame)
}

// SendPacket transmits a single SignedPacket to peerID over lane with hop TTL & relay flag.
func (r *PacketRouter) SendPacket(ctx context.Context, peerID string, lane int, pkt SignedPacket, hopTTL int, relay bool) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if err := pkt.Validate(); err != nil {
		return err
	}
	if err := r.checkPeerKindPolicy(peerID, pkt.Kind); err != nil {
		return err
	}
	ttl := r.effectiveHopTTL(hopTTL)
	msgID := r.nextMsgID("pkt")
	now := r.nowUTC()
	if relay {
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return ErrMeshRouterClosed
		}
		r.seenMsgs.checkAndMark(OpPacketData+"\x00"+msgID, now)
		r.seenData.checkAndMark(fmt.Sprintf("%s\x00%s\x00%d\x00%s", pkt.SwarmID, pkt.StreamID, pkt.Seq, r.nodeID), now)
		r.mu.Unlock()
	}
	env := NewPacketDataEnvelope(msgID, now.UnixMilli(), pkt)
	frame := MeshPacketFrame{
		Envelope:     env,
		MsgID:        msgID,
		OriginPeer:   r.nodeID,
		FromPeer:     r.nodeID,
		TargetPeer:   peerID,
		Lane:         lane,
		HopTTL:       ttl,
		HopCount:     0,
		RoutePath:    []string{r.nodeID},
		RelayRequest: relay,
	}
	return r.transport.Send(ctx, peerID, lane, frame)
}

// BroadcastPacket transmits pkt to all target peers (used for live trickle push).
func (r *PacketRouter) BroadcastPacket(ctx context.Context, pkt SignedPacket, lane int, peers []string, hopTTL int, relay bool) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if err := pkt.Validate(); err != nil {
		return err
	}
	if len(peers) == 0 {
		peers = r.transport.Peers()
	}
	ttl := r.effectiveHopTTL(hopTTL)
	msgID := r.nextMsgID("pkt")
	now := r.nowUTC()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return ErrMeshRouterClosed
	}
	r.seenMsgs.checkAndMark(OpPacketData+"\x00"+msgID, now)
	r.seenData.checkAndMark(fmt.Sprintf("%s\x00%s\x00%d\x00%s", pkt.SwarmID, pkt.StreamID, pkt.Seq, r.nodeID), now)
	r.mu.Unlock()

	env := NewPacketDataEnvelope(msgID, now.UnixMilli(), pkt)
	frame := MeshPacketFrame{
		Envelope:     env,
		MsgID:        msgID,
		OriginPeer:   r.nodeID,
		FromPeer:     r.nodeID,
		Lane:         lane,
		HopTTL:       ttl,
		HopCount:     0,
		RoutePath:    []string{r.nodeID},
		RelayRequest: relay,
	}
	targets := r.FilterAllowedPeers(pkt.Kind, peers)
	if len(targets) == 0 {
		return nil
	}
	return r.sendToPeers(ctx, targets, lane, frame)
}

// SendWant transmits an OpPacketWant request to peerID on lane.
func (r *PacketRouter) SendWant(ctx context.Context, peerID string, lane int, attemptID uint64, want PacketWant, hopTTL int) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if err := want.Validate(); err != nil {
		return err
	}
	if pol := r.effectiveKindPolicy(peerID); pol != nil {
		if kind, ok := r.lookupStreamKind(routerStreamKey{SwarmID: want.SwarmID, StreamID: want.StreamID}); ok {
			if err := pol.Allows(kind); err != nil {
				return err
			}
		}
	}
	ttl := r.effectiveHopTTL(hopTTL)
	msgID := r.nextMsgID("want")
	now := r.nowUTC()
	env := NewPacketWantEnvelope(msgID, now.UnixMilli(), want)
	frame := MeshPacketFrame{
		Envelope:   env,
		MsgID:      msgID,
		OriginPeer: r.nodeID,
		FromPeer:   r.nodeID,
		TargetPeer: peerID,
		Lane:       lane,
		AttemptID:  attemptID,
		HopTTL:     ttl,
		HopCount:   0,
		RoutePath:  []string{r.nodeID},
	}
	return r.transport.Send(ctx, peerID, lane, frame)
}

// SendAck transmits an OpPacketAck to peerID on lane.
func (r *PacketRouter) SendAck(ctx context.Context, peerID string, lane int, ack PacketAck) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if err := ack.Validate(); err != nil {
		return err
	}
	msgID := r.nextMsgID("ack")
	now := r.nowUTC()
	env := NewPacketAckEnvelope(msgID, now.UnixMilli(), ack)
	frame := MeshPacketFrame{
		Envelope:   env,
		MsgID:      msgID,
		OriginPeer: r.nodeID,
		FromPeer:   r.nodeID,
		TargetPeer: peerID,
		Lane:       lane,
		HopTTL:     1,
		HopCount:   0,
		RoutePath:  []string{r.nodeID},
	}
	return r.transport.Send(ctx, peerID, lane, frame)
}

func (r *PacketRouter) sendToPeers(ctx context.Context, peers []string, lane int, frame MeshPacketFrame) error {
	var firstErr error
	for _, p := range peers {
		p = strings.TrimSpace(p)
		if p == "" || p == r.nodeID {
			continue
		}
		if err := r.transport.Send(ctx, p, lane, frame.Clone()); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// HandleDelivery processes an inbound MeshPacketDelivery from transport fail-closed.
func (r *PacketRouter) HandleDelivery(ctx context.Context, del MeshPacketDelivery) {
	if r == nil {
		return
	}
	now := r.nowUTC()
	frame := del.Frame.Clone()
	if err := frame.Validate(); err != nil {
		if frame.Envelope.NectereOp == OpPacketData && frame.Envelope.Packet != nil {
			pkt := frame.Envelope.Packet
			r.recordReject(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, del.Lane, frame.AttemptID, err.Error(), err)
			r.failoverPendingWantUpstream(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, now)
			return
		}
		r.recordReject(ctx, frame.Envelope.SwarmID, frame.Envelope.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "malformed mesh frame", err)
		return
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	if slices.Contains(frame.RoutePath, r.nodeID) {
		r.stats.loopsSuppressed.Add(1)
		r.mu.Unlock()
		return
	}
	if frame.HopTTL <= 0 {
		r.stats.ttlExpired.Add(1)
		r.mu.Unlock()
		return
	}
	if frame.MsgID != "" {
		msgKey := frame.Envelope.NectereOp + "\x00" + frame.MsgID
		if r.seenMsgs.checkAndMark(msgKey, now) {
			r.stats.loopsSuppressed.Add(1)
			r.mu.Unlock()
			return
		}
	}
	r.mu.Unlock()

	switch frame.Envelope.NectereOp {
	case OpPacketManifest:
		r.handleManifest(ctx, del, frame, now)
	case OpPacketData:
		r.handleData(ctx, del, frame, now)
	case OpPacketHave:
		r.handleHave(ctx, del, frame, now)
	case OpPacketWant:
		r.handleWant(ctx, del, frame, now)
	case OpPacketAck:
		r.handleAck(ctx, del, frame, now)
	case OpPacketSeal:
		r.handleSeal(ctx, del, frame, now)
	}
}

func (r *PacketRouter) resolveCandidateAuthorKeys(swarmID, streamID, authorID string, presentedPub ed25519.PublicKey) ([]ed25519.PublicKey, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	sk := routerStreamKey{SwarmID: swarmID, StreamID: streamID}
	if pinned := r.pinnedAuthors[sk]; len(pinned) > 0 {
		if len(presentedPub) > 0 && !bytes.Equal(pinned, presentedPub) {
			return nil, true, fmt.Errorf("%w: presented key does not match pinned stream author", ErrMeshStreamAuthorPin)
		}
		return []ed25519.PublicKey{slices.Clone(pinned)}, true, nil
	}
	if mf, hasMF := r.manifests[sk]; hasMF && len(mf.AuthorPubKey) > 0 {
		if len(presentedPub) > 0 && !bytes.Equal(mf.AuthorPubKey, presentedPub) {
			return nil, true, fmt.Errorf("%w: presented key does not match manifest author", ErrPacketSignature)
		}
		return []ed25519.PublicKey{slices.Clone(mf.AuthorPubKey)}, true, nil
	}
	if seal, hasSeal := r.seals[sk]; hasSeal && len(seal.AuthorPubKey) > 0 {
		if len(presentedPub) > 0 && !bytes.Equal(seal.AuthorPubKey, presentedPub) {
			return nil, true, fmt.Errorf("%w: presented key does not match seal author", ErrPacketSignature)
		}
		return []ed25519.PublicKey{slices.Clone(seal.AuthorPubKey)}, true, nil
	}

	var trusted []ed25519.PublicKey
	collect := func(s string) {
		byAuthor := r.trustedAuthors[s]
		if byAuthor == nil {
			return
		}
		if authorID != "" {
			for _, k := range byAuthor[authorID] {
				trusted = append(trusted, slices.Clone(k))
			}
		}
		for _, k := range byAuthor[""] {
			trusted = append(trusted, slices.Clone(k))
		}
	}
	collect(swarmID)
	if swarmID != "" {
		collect("")
	}
	if len(trusted) > 0 {
		return trusted, true, nil
	}
	if r.cfg.RequirePinnedAuthor {
		return nil, true, ErrPacketUntrusted
	}
	return nil, false, nil
}

func isOpenLiveManifest(mf PacketManifest) bool {
	return mf.TotalPackets == 0 && mf.TotalBytes == 0 && mf.TotalSHA256 == "" && mf.MerkleRoot == ""
}

func verifySinglePacketSealMerkleRoot(pktHash, expectedRoot string) error {
	return VerifyPacketMerkleProof(pktHash, PacketMerkleProof{
		Index:     0,
		LeafCount: 1,
	}, expectedRoot)
}

func verifyManifestMatchesSealMetadata(mf PacketManifest, seal PacketStreamSeal, mfPub ed25519.PublicKey, metaErr error) error {
	if mf.TaskID != seal.TaskID || mf.Generation != seal.Generation || mf.Kind != seal.Kind {
		return fmt.Errorf("%w: seal metadata mismatch against manifest", metaErr)
	}
	if subtle.ConstantTimeCompare(mfPub, seal.AuthorPubKey) != 1 || mf.AuthorID != seal.AuthorID {
		return fmt.Errorf("%w: seal author mismatch against manifest", ErrPacketSignature)
	}
	if mf.TotalPackets > 0 && mf.TotalPackets != seal.TotalPackets {
		return fmt.Errorf("%w: seal total_packets %d != manifest %d", metaErr, seal.TotalPackets, mf.TotalPackets)
	}
	if mf.TotalBytes > 0 && mf.TotalBytes != seal.TotalBytes {
		return fmt.Errorf("%w: seal total_bytes %d != manifest %d", metaErr, seal.TotalBytes, mf.TotalBytes)
	}
	if mf.TotalSHA256 != "" && subtle.ConstantTimeCompare([]byte(mf.TotalSHA256), []byte(seal.TotalSHA256)) != 1 {
		return fmt.Errorf("%w: seal total_sha256 mismatch against manifest", metaErr)
	}
	if mf.MerkleRoot != "" && subtle.ConstantTimeCompare([]byte(mf.MerkleRoot), []byte(seal.MerkleRoot)) != 1 {
		return fmt.Errorf("%w: seal merkle_root mismatch against manifest", metaErr)
	}
	if mf.GenesisHash != "" && subtle.ConstantTimeCompare([]byte(mf.GenesisHash), []byte(GenesisPacketHash(mf.StreamID))) != 1 {
		return fmt.Errorf("%w: manifest genesis_hash mismatch", metaErr)
	}
	return nil
}

func verifyPacketMatchesSealMetadata(pkt SignedPacket, authorPub ed25519.PublicKey, seal PacketStreamSeal) error {
	if pkt.StreamID != seal.StreamID || pkt.SwarmID != seal.SwarmID ||
		pkt.TaskID != seal.TaskID || pkt.Generation != seal.Generation ||
		pkt.Kind != seal.Kind {
		return fmt.Errorf("%w: packet metadata mismatch against seal", ErrPacketSeal)
	}
	if subtle.ConstantTimeCompare(authorPub, seal.AuthorPubKey) != 1 || pkt.AuthorID != seal.AuthorID {
		return fmt.Errorf("%w: packet author mismatch against seal", ErrPacketSignature)
	}
	if pkt.Seq >= seal.TotalPackets {
		return fmt.Errorf("%w: seq %d >= seal total_packets %d", ErrPacketSeal, pkt.Seq, seal.TotalPackets)
	}
	if pkt.Total > 0 && pkt.Total != seal.TotalPackets {
		return fmt.Errorf("%w: packet total %d != seal total_packets %d", ErrPacketSeal, pkt.Total, seal.TotalPackets)
	}
	return nil
}

func (r *PacketRouter) verifyAndStoreManifest(ctx context.Context, swarmID string, manifest PacketManifest, presentedPub ed25519.PublicKey, fromPeer, originPeer string, hopCount int) error {
	if manifest.SwarmID != swarmID {
		return fmt.Errorf("%w: manifest swarm_id %q != %q", ErrPacketCacheACL, manifest.SwarmID, swarmID)
	}
	if manifest.GenesisHash != "" && subtle.ConstantTimeCompare([]byte(manifest.GenesisHash), []byte(GenesisPacketHash(manifest.StreamID))) != 1 {
		return fmt.Errorf("%w: manifest genesis_hash mismatch", ErrPacketManifest)
	}
	candidates, pinned, err := r.resolveCandidateAuthorKeys(swarmID, manifest.StreamID, manifest.AuthorID, presentedPub)
	if err != nil {
		return err
	}
	var verifiedPub ed25519.PublicKey
	if pinned {
		var lastErr error
		for _, cand := range candidates {
			if vErr := VerifyPacketManifest(manifest, cand); vErr == nil {
				verifiedPub = cand
				break
			} else {
				lastErr = vErr
			}
		}
		if len(verifiedPub) == 0 {
			if lastErr == nil {
				lastErr = ErrPacketUntrusted
			}
			return lastErr
		}
	} else {
		if err := VerifyPacketManifest(manifest, manifest.AuthorPubKey); err != nil {
			return err
		}
		verifiedPub = slices.Clone(manifest.AuthorPubKey)
	}

	sk := routerStreamKey{SwarmID: swarmID, StreamID: manifest.StreamID}
	r.mu.Lock()
	if snapSeal, hasSeal := r.seals[sk]; hasSeal {
		if err := verifyManifestMatchesSealMetadata(manifest, snapSeal, verifiedPub, ErrPacketManifest); err != nil {
			r.mu.Unlock()
			return err
		}
	}
	r.mu.Unlock()

	if err := r.cache.RegisterManifest(swarmID, manifest, verifiedPub); err != nil {
		// PacketCache.RegisterManifest evicts invalid pre-manifest packets and returns the first
		// mismatch error before storing the manifest; retry once unless it was a manifest conflict.
		if !errors.Is(err, ErrPacketCacheConflict) && !errors.Is(err, ErrPacketCacheACL) && !errors.Is(err, ErrPacketCacheClosed) {
			if retryErr := r.cache.RegisterManifest(swarmID, manifest, verifiedPub); retryErr != nil {
				return retryErr
			}
		} else {
			return err
		}
	}

	var purged []pendingSealedLiveEntry
	var reconcileSeal *PacketStreamSeal
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return ErrMeshRouterClosed
	}
	snapSeal, hasSeal := r.seals[sk]
	if hasSeal {
		if err := verifyManifestMatchesSealMetadata(manifest, snapSeal, verifiedPub, ErrPacketManifest); err != nil {
			r.mu.Unlock()
			return err
		}
	}
	if existing, exists := r.manifests[sk]; exists {
		if existing.MerkleRoot != "" && manifest.MerkleRoot != "" && existing.MerkleRoot != manifest.MerkleRoot {
			r.mu.Unlock()
			return fmt.Errorf("%w: conflicting manifest merkle_root", ErrPacketCacheConflict)
		}
		if !bytes.Equal(existing.AuthorPubKey, manifest.AuthorPubKey) {
			r.mu.Unlock()
			return fmt.Errorf("%w: conflicting manifest author", ErrPacketCacheConflict)
		}
		// Keep earliest route metadata if already stored, unless new is closer.
		if info, hasInfo := r.manifestMeta[sk]; !hasInfo || (hopCount < info.hopCount && fromPeer != "") {
			r.manifestMeta[sk] = routerManifestRouteInfo{
				fromPeer:   fromPeer,
				originPeer: originPeer,
				hopCount:   hopCount,
			}
		}
		r.recordStreamKindLocked(sk, manifest.Kind)
		r.mu.Unlock()
		return nil
	}
	r.manifests[sk] = manifest.Clone()
	r.manifestMeta[sk] = routerManifestRouteInfo{
		fromPeer:   fromPeer,
		originPeer: originPeer,
		hopCount:   hopCount,
	}
	if !isOpenLiveManifest(manifest) {
		purged = r.purgePendingSealedLiveStreamLocked(sk)
		delete(r.sealedLiveExpected, sk)
		if hasSeal {
			cp := snapSeal.Clone()
			reconcileSeal = &cp
		}
	}
	r.recordStreamKindLocked(sk, manifest.Kind)
	r.mu.Unlock()

	if len(purged) > 0 {
		r.rejectPurgedPendingSealedLive(ctx, purged, r.nowUTC(), "static manifest requires merkle_proof", ErrPacketMerkleProof)
	}
	if reconcileSeal != nil {
		r.reconcileCachedPacketsWithSeal(ctx, sk, *reconcileSeal, r.nowUTC())
	}
	return nil
}

func (r *PacketRouter) verifyAndStoreSeal(ctx context.Context, swarmID string, seal PacketStreamSeal, presentedPub ed25519.PublicKey, fromPeer, originPeer string, hopCount int, now time.Time) error {
	if seal.SwarmID != swarmID {
		return fmt.Errorf("%w: seal swarm_id %q != %q", ErrPacketCacheACL, seal.SwarmID, swarmID)
	}
	candidates, pinned, err := r.resolveCandidateAuthorKeys(swarmID, seal.StreamID, seal.AuthorID, presentedPub)
	if err != nil {
		return err
	}
	var verifiedPub ed25519.PublicKey
	if pinned {
		var lastErr error
		for _, cand := range candidates {
			if vErr := VerifyPacketStreamSeal(seal, cand); vErr == nil {
				verifiedPub = cand
				break
			} else {
				lastErr = vErr
			}
		}
		if len(verifiedPub) == 0 {
			if lastErr == nil {
				lastErr = ErrPacketUntrusted
			}
			return lastErr
		}
	} else {
		if err := VerifyPacketStreamSeal(seal, seal.AuthorPubKey); err != nil {
			return err
		}
		verifiedPub = slices.Clone(seal.AuthorPubKey)
	}

	sk := routerStreamKey{SwarmID: swarmID, StreamID: seal.StreamID}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return ErrMeshRouterClosed
	}
	mf, hasMF := r.manifests[sk]
	if hasMF {
		if err := verifyManifestMatchesSealMetadata(mf, seal, mf.AuthorPubKey, ErrPacketSeal); err != nil {
			r.mu.Unlock()
			return err
		}
		if subtle.ConstantTimeCompare(mf.AuthorPubKey, verifiedPub) != 1 {
			r.mu.Unlock()
			return fmt.Errorf("%w: seal author mismatch against manifest", ErrPacketSignature)
		}
	}
	if existing, exists := r.seals[sk]; exists {
		if subtle.ConstantTimeCompare([]byte(existing.SealedRootDigest), []byte(seal.SealedRootDigest)) != 1 {
			r.mu.Unlock()
			return fmt.Errorf("%w: conflicting stream seal", ErrPacketSeal)
		}
		if subtle.ConstantTimeCompare(existing.AuthorPubKey, verifiedPub) != 1 || existing.AuthorID != seal.AuthorID {
			r.mu.Unlock()
			return fmt.Errorf("%w: conflicting seal author", ErrPacketSignature)
		}
		if info, hasInfo := r.sealMeta[sk]; !hasInfo || (hopCount < info.hopCount && fromPeer != "") {
			r.sealMeta[sk] = routerManifestRouteInfo{
				fromPeer:   fromPeer,
				originPeer: originPeer,
				hopCount:   hopCount,
			}
		}
		r.recordStreamKindLocked(sk, seal.Kind)
		r.mu.Unlock()
		return nil
	}
	r.seals[sk] = seal.Clone()
	r.sealMeta[sk] = routerManifestRouteInfo{
		fromPeer:   fromPeer,
		originPeer: originPeer,
		hopCount:   hopCount,
	}
	r.sealReconciled[sk] = false
	if !hasMF || isOpenLiveManifest(mf) {
		r.sealedLiveExpected[sk] = map[uint64]string{
			seal.TotalPackets - 1: seal.ChainTipHash,
		}
	}
	r.recordStreamKindLocked(sk, seal.Kind)
	r.mu.Unlock()

	r.reconcileCachedPacketsWithSeal(ctx, sk, seal, now)
	return nil
}

func (r *PacketRouter) handleManifest(ctx context.Context, del MeshPacketDelivery, frame MeshPacketFrame, now time.Time) {
	mf := frame.Envelope.Manifest
	r.stats.manifestsReceived.Add(1)
	if err := r.checkPeerKindPolicy(del.FromPeer, mf.Kind); err != nil {
		r.recordKindPolicyReject(ctx, mf.SwarmID, mf.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "manifest kind denied by policy", err)
		return
	}
	if err := r.verifyAndStoreManifest(ctx, mf.SwarmID, *mf, mf.AuthorPubKey, del.FromPeer, frame.OriginPeer, frame.HopCount); err != nil {
		r.recordReject(ctx, mf.SwarmID, mf.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "invalid manifest", err)
		return
	}

	r.emitManifest(RouterManifestEvent{
		SwarmID:    mf.SwarmID,
		StreamID:   mf.StreamID,
		Manifest:   mf.Clone(),
		FromPeer:   del.FromPeer,
		OriginPeer: frame.OriginPeer,
		HopCount:   frame.HopCount,
		At:         now,
	})

	if frame.HopTTL > 1 {
		targets := r.forwardTargetsForKind(mf.Kind, del.FromPeer, frame.RoutePath, "", nil)
		if len(targets) > 0 {
			fwd := frame.Clone()
			fwd.HopTTL--
			fwd.HopCount++
			fwd.FromPeer = r.nodeID
			fwd.RoutePath = append(fwd.RoutePath, r.nodeID)
			if r.sendToPeers(ctx, targets, del.Lane, fwd) == nil {
				r.stats.manifestsForwarded.Add(1)
			}
		}
	}
}

func (r *PacketRouter) handleSeal(ctx context.Context, del MeshPacketDelivery, frame MeshPacketFrame, now time.Time) {
	seal := frame.Envelope.Seal
	if err := r.checkPeerKindPolicy(del.FromPeer, seal.Kind); err != nil {
		r.recordKindPolicyReject(ctx, seal.SwarmID, seal.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "seal kind denied by policy", err)
		return
	}
	if err := r.verifyAndStoreSeal(ctx, seal.SwarmID, *seal, seal.AuthorPubKey, del.FromPeer, frame.OriginPeer, frame.HopCount, now); err != nil {
		r.recordReject(ctx, seal.SwarmID, seal.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "invalid stream seal", err)
		return
	}
	r.stats.sealsVerified.Add(1)

	r.emitSeal(RouterSealEvent{
		SwarmID:    seal.SwarmID,
		StreamID:   seal.StreamID,
		Seal:       seal.Clone(),
		FromPeer:   del.FromPeer,
		OriginPeer: frame.OriginPeer,
		HopCount:   frame.HopCount,
		At:         now,
	})

	if frame.HopTTL > 1 {
		targets := r.forwardTargetsForKind(seal.Kind, del.FromPeer, frame.RoutePath, "", nil)
		if len(targets) > 0 {
			fwd := frame.Clone()
			fwd.HopTTL--
			fwd.HopCount++
			fwd.FromPeer = r.nodeID
			fwd.RoutePath = append(fwd.RoutePath, r.nodeID)
			if r.sendToPeers(ctx, targets, del.Lane, fwd) == nil {
				r.stats.sealsForwarded.Add(1)
			}
		}
	}
}

func (r *PacketRouter) handleHave(ctx context.Context, del MeshPacketDelivery, frame MeshPacketFrame, now time.Time) {
	h := frame.Envelope.Have
	seqs, err := h.DecodeSeqs()
	if err != nil {
		r.recordReject(ctx, h.SwarmID, h.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "malformed packet_have", err)
		return
	}
	sk := routerStreamKey{SwarmID: h.SwarmID, StreamID: h.StreamID}
	if pol := r.effectiveKindPolicy(del.FromPeer); pol != nil {
		kind, hasKind := r.lookupStreamKind(sk)
		if hasKind {
			if pErr := pol.Allows(kind); pErr != nil {
				r.recordKindPolicyReject(ctx, h.SwarmID, h.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "packet_have kind denied by policy", pErr)
				return
			}
		} else if len(pol.AllowedKinds) > 0 {
			return
		}
	}
	r.stats.havesReceived.Add(1)
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	byStream := r.peerHave[del.FromPeer]
	if byStream == nil {
		byStream = make(map[routerStreamKey]map[uint64]bool)
		r.peerHave[del.FromPeer] = byStream
	}
	set := byStream[sk]
	if set == nil {
		set = make(map[uint64]bool, len(seqs))
		byStream[sk] = set
	}
	for _, seq := range seqs {
		set[seq] = true
	}
	r.mu.Unlock()

	r.emitHave(RouterHaveEvent{
		SwarmID:  h.SwarmID,
		StreamID: h.StreamID,
		FromPeer: del.FromPeer,
		Have:     *h,
		Seqs:     seqs,
		At:       now,
	})
}

func (r *PacketRouter) handleAck(_ context.Context, del MeshPacketDelivery, frame MeshPacketFrame, now time.Time) {
	ack := frame.Envelope.Ack
	r.mu.Lock()
	hooks := slices.Clone(r.onAckHooks)
	r.mu.Unlock()
	ev := RouterAckEvent{
		SwarmID:  ack.SwarmID,
		StreamID: ack.StreamID,
		Ack:      *ack,
		FromPeer: del.FromPeer,
		Lane:     del.Lane,
		At:       now,
	}
	for _, fn := range hooks {
		fn(ev)
	}
}
