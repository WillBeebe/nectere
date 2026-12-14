package comlinkbridge

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
	"slices"
	"strings"
	"sync"
	"time"
)

// LivePacketStream represents an open incremental stream for trickle packet emission + final seal.
type LivePacketStream struct {
	swarm         *PacketSwarm
	priv          ed25519.PrivateKey
	pub           ed25519.PublicKey
	manifest      PacketManifest
	mtu           int
	explicitPeers []string
	hopTTL        int
	authorID      string

	mu          sync.Mutex
	sealed      bool
	nextSeq     uint64
	prevHash    string
	totalBytes  uint64
	totalHasher hash.Hash
	hashes      []string
	seal        *PacketStreamSeal
}

// StreamID returns the live stream identifier.
func (l *LivePacketStream) StreamID() string {
	return l.manifest.StreamID
}

// Manifest returns a copy of the live stream's signed open manifest.
func (l *LivePacketStream) Manifest() PacketManifest {
	return l.manifest.Clone()
}

// OpenLiveStream opens a live trickle stream, registers its open manifest, and broadcasts OpPacketManifest.
func (s *PacketSwarm) OpenLiveStream(ctx context.Context, req LiveStreamRequest) (*LivePacketStream, error) {
	if s == nil {
		return nil, ErrPacketSwarmClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	priv, pub, err := s.resolveSigningKey(req.AuthorPriv)
	if err != nil {
		return nil, err
	}
	streamID := strings.TrimSpace(req.StreamID)
	if streamID == "" {
		streamID = "live-" + generatePacketRandomHex(8)
	}
	kind := req.Kind
	if kind == "" {
		kind = PacketKindReplLog
	}
	if !kind.Valid() {
		return nil, fmt.Errorf("%w: invalid packet kind %q", ErrInvalidPacket, kind)
	}
	mtu := req.MTU
	if mtu <= 0 {
		mtu = DefaultPacketMTU
	}
	if mtu > MaxPacketBulkBytes {
		return nil, fmt.Errorf("%w: MTU %d exceeds %d", ErrPacketTooLarge, mtu, MaxPacketBulkBytes)
	}
	hopTTL := req.HopTTL
	if hopTTL <= 0 {
		hopTTL = s.cfg.DefaultHopTTL
	}
	explicitPeers := sanitizePeerList(req.Peers, s.nodeID)
	broadcastPeers := explicitPeers
	if len(broadcastPeers) == 0 {
		broadcastPeers = sanitizePeerList(s.transport.Peers(), s.nodeID)
	}
	broadcastPeers = s.router.FilterAllowedPeers(kind, broadcastPeers)

	manifest, err := SignPacketManifest(priv, PacketManifest{
		Version:      PacketWireVersion,
		StreamID:     streamID,
		SwarmID:      req.SwarmID,
		TaskID:       req.TaskID,
		Generation:   req.Generation,
		Kind:         kind,
		TotalPackets: 0, // open live trickle stream until Seal()
		TotalBytes:   0,
		PayloadMTU:   mtu,
		GenesisHash:  GenesisPacketHash(streamID),
		TimestampUTC: time.Now().UTC().Format(time.RFC3339Nano),
		AuthorID:     req.AuthorID,
	})
	if err != nil {
		return nil, err
	}

	if err := s.router.PinStreamAuthor(req.SwarmID, streamID, pub); err != nil {
		return nil, err
	}
	if err := s.router.RegisterLocalManifest(req.SwarmID, manifest, pub); err != nil {
		return nil, err
	}

	s.publishSubscriberEvent(PacketEvent{
		SwarmID:    req.SwarmID,
		StreamID:   streamID,
		Kind:       manifest.Kind,
		Manifest:   cloneManifestPtr(&manifest),
		ReceivedAt: time.Now().UTC(),
		FromPeer:   s.nodeID,
	})

	if len(broadcastPeers) > 0 {
		if err := s.router.BroadcastManifest(ctx, manifest, broadcastPeers, hopTTL); err != nil {
			return nil, err
		}
	}

	return &LivePacketStream{
		swarm:         s,
		priv:          slices.Clone(priv),
		pub:           slices.Clone(pub),
		manifest:      manifest,
		mtu:           mtu,
		explicitPeers: explicitPeers,
		hopTTL:        hopTTL,
		authorID:      manifest.AuthorID,
		prevHash:      GenesisPacketHash(streamID),
		totalHasher:   sha256.New(),
	}, nil
}

// PushPacket signs, chains, caches, and relays payload across the live trickle stream.
// If len(payload) > MTU, payload is automatically split into MTU-sized packets.
func (l *LivePacketStream) PushPacket(ctx context.Context, payload []byte) ([]SignedPacket, error) {
	if l == nil || l.swarm == nil {
		return nil, ErrPacketSwarmClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var chunks [][]byte
	if len(payload) == 0 {
		chunks = [][]byte{nil}
	} else {
		for off := 0; off < len(payload); off += l.mtu {
			end := min(off+l.mtu, len(payload))
			chunks = append(chunks, payload[off:end])
		}
	}

	l.mu.Lock()
	if l.sealed {
		l.mu.Unlock()
		return nil, fmt.Errorf("%w: live stream %q already sealed", ErrPacketSeal, l.manifest.StreamID)
	}
	emitted := make([]SignedPacket, 0, len(chunks))
	for _, chunk := range chunks {
		signed, err := SignPacket(l.priv, SignedPacket{
			Version:        PacketWireVersion,
			StreamID:       l.manifest.StreamID,
			SwarmID:        l.manifest.SwarmID,
			TaskID:         l.manifest.TaskID,
			Generation:     l.manifest.Generation,
			Kind:           l.manifest.Kind,
			Seq:            l.nextSeq,
			Total:          0, // live trickle
			MaxPayloadSize: l.mtu,
			PrevPacketHash: l.prevHash,
			Payload:        chunk,
			TimestampUTC:   time.Now().UTC().Format(time.RFC3339Nano),
			AuthorID:       l.authorID,
		})
		if err != nil {
			l.mu.Unlock()
			return nil, err
		}
		h := signed.PacketHash()
		if _, err := l.swarm.cache.InsertForSwarm(l.manifest.SwarmID, signed, l.pub); err != nil {
			l.mu.Unlock()
			return nil, err
		}
		l.nextSeq++
		l.prevHash = h
		l.hashes = append(l.hashes, h)
		l.totalBytes += uint64(len(chunk))
		_, _ = l.totalHasher.Write(chunk)
		emitted = append(emitted, signed)
	}
	sk := routerStreamKey{SwarmID: l.manifest.SwarmID, StreamID: l.manifest.StreamID}
	lastSeq := l.nextSeq - 1
	l.mu.Unlock()

	l.swarm.mu.Lock()
	if cur, ok := l.swarm.knownHighestSeq[sk]; !ok || lastSeq > cur {
		l.swarm.knownHighestSeq[sk] = lastSeq
	}
	l.swarm.mu.Unlock()

	peers := l.targetPeers()
	lanes := max(l.swarm.schedCfg.LanesPerPeer, 1)
	now := time.Now().UTC()
	for i := range emitted {
		pkt := emitted[i].Clone()
		l.swarm.publishSubscriberEvent(PacketEvent{
			SwarmID:    pkt.SwarmID,
			StreamID:   pkt.StreamID,
			Kind:       pkt.Kind,
			Seq:        pkt.Seq,
			Packet:     &pkt,
			ReceivedAt: now,
			FromPeer:   l.swarm.nodeID,
		})
		if len(peers) > 0 {
			lane := int(pkt.Seq % uint64(lanes))
			if err := l.swarm.router.BroadcastPacket(ctx, pkt, lane, peers, l.hopTTL, true); err != nil {
				return emitted, err
			}
		}
	}
	if !l.swarm.cfg.DisableAutoHave {
		l.swarm.markHaveDirty(sk)
	}
	return emitted, nil
}

// Seal finalizes the live trickle stream by computing the Merkle root over all
// emitted packets, signing PacketStreamSeal, and broadcasting OpPacketSeal.
func (l *LivePacketStream) Seal(ctx context.Context, finalSummary string) (PacketStreamSeal, error) {
	if l == nil || l.swarm == nil {
		return PacketStreamSeal{}, ErrPacketSwarmClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return PacketStreamSeal{}, err
	}

	l.mu.Lock()
	if l.sealed {
		cp := l.seal.Clone()
		l.mu.Unlock()
		return cp, nil
	}
	if l.nextSeq == 0 {
		l.mu.Unlock()
		if _, err := l.PushPacket(ctx, nil); err != nil {
			return PacketStreamSeal{}, err
		}
		l.mu.Lock()
		if l.sealed {
			cp := l.seal.Clone()
			l.mu.Unlock()
			return cp, nil
		}
	}
	hashes := slices.Clone(l.hashes)
	totalPackets := l.nextSeq
	totalBytes := l.totalBytes
	totalSHA := hex.EncodeToString(l.totalHasher.Sum(nil))
	tipHash := hashes[len(hashes)-1]
	l.sealed = true
	l.mu.Unlock()

	tree, err := BuildPacketMerkleTree(hashes)
	if err != nil {
		return PacketStreamSeal{}, err
	}
	root := tree.Root()
	for seq := uint64(0); seq < totalPackets; seq++ {
		if proof, pErr := tree.Proof(seq); pErr == nil {
			l.swarm.cache.AttachMerkleProof(l.manifest.SwarmID, l.manifest.StreamID, seq, proof)
		}
	}

	seal, err := SignPacketStreamSeal(l.priv, PacketStreamSeal{
		Version:      PacketWireVersion,
		StreamID:     l.manifest.StreamID,
		SwarmID:      l.manifest.SwarmID,
		TaskID:       l.manifest.TaskID,
		Generation:   l.manifest.Generation,
		Kind:         l.manifest.Kind,
		TotalPackets: totalPackets,
		TotalBytes:   totalBytes,
		TotalSHA256:  totalSHA,
		MerkleRoot:   root,
		ChainTipHash: tipHash,
		FinalSummary: finalSummary,
		TimestampUTC: time.Now().UTC().Format(time.RFC3339Nano),
		AuthorID:     l.authorID,
	})
	if err != nil {
		return PacketStreamSeal{}, err
	}

	l.mu.Lock()
	cp := seal.Clone()
	l.seal = &cp
	l.mu.Unlock()

	if err := l.swarm.router.RegisterLocalSeal(l.manifest.SwarmID, seal, l.pub); err != nil {
		return PacketStreamSeal{}, err
	}

	sk := routerStreamKey{SwarmID: l.manifest.SwarmID, StreamID: l.manifest.StreamID}
	l.swarm.mu.Lock()
	st := l.swarm.streamProgress[sk]
	st.verifiedComplete = true
	l.swarm.streamProgress[sk] = st
	l.swarm.mu.Unlock()

	l.swarm.publishSubscriberEvent(PacketEvent{
		SwarmID:    seal.SwarmID,
		StreamID:   seal.StreamID,
		Kind:       seal.Kind,
		Seal:       cloneSealPtr(&seal),
		Complete:   true,
		ReceivedAt: time.Now().UTC(),
		FromPeer:   l.swarm.nodeID,
	})

	peers := l.targetPeers()
	if len(peers) > 0 {
		if err := l.swarm.router.BroadcastSeal(ctx, seal, peers, l.hopTTL); err != nil {
			return seal, err
		}
	}
	return seal, nil
}

func (l *LivePacketStream) targetPeers() []string {
	peers := l.explicitPeers
	if len(peers) == 0 {
		peers = sanitizePeerList(l.swarm.transport.Peers(), l.swarm.nodeID)
	}
	return l.swarm.router.FilterAllowedPeers(l.manifest.Kind, peers)
}
