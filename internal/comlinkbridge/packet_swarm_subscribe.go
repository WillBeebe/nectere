package comlinkbridge

import (
	"context"
	"slices"
	"sync"
	"time"
)

type packetSubscriber struct {
	id     uint64
	filter PacketSubscriptionFilter
	ch     chan PacketEvent

	mu     sync.Mutex
	queue  []PacketEvent
	closed bool
	wakeCh chan struct{}
}

// SubscribePackets streams verified manifests, packets, and seals matching filter
// until ctx cancels or PacketSwarm closes.
func (s *PacketSwarm) SubscribePackets(ctx context.Context, filter PacketSubscriptionFilter) (<-chan PacketEvent, error) {
	if s == nil {
		return nil, ErrPacketSwarmClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrPacketSwarmClosed
	}
	s.nextSubID++
	sub := &packetSubscriber{
		id:     s.nextSubID,
		filter: filter,
		ch:     make(chan PacketEvent, 64),
		wakeCh: make(chan struct{}, 1),
	}
	if filter.ReplayExisting && filter.StreamID != "" {
		s.queueReplayLocked(sub)
	}
	s.subs[sub.id] = sub
	s.mu.Unlock()

	s.wg.Add(1)
	go s.runSubscriber(ctx, sub)
	return sub.ch, nil
}

func (s *PacketSwarm) queueReplayLocked(sub *packetSubscriber) {
	swarmID := sub.filter.SwarmID
	streamID := sub.filter.StreamID
	mf, hasMF := s.router.Manifest(swarmID, streamID)
	seal, hasSeal := s.router.Seal(swarmID, streamID)
	sk := routerStreamKey{SwarmID: swarmID, StreamID: streamID}

	if hasMF && matchesPacketFilter(sub.filter, swarmID, streamID, mf.Kind) {
		sub.enqueue(PacketEvent{
			SwarmID:    swarmID,
			StreamID:   streamID,
			Kind:       mf.Kind,
			Manifest:   cloneManifestPtr(&mf),
			ReceivedAt: time.Now().UTC(),
			FromPeer:   s.nodeID,
		})
	}
	upper := uint64(0)
	if hasMF && mf.TotalPackets > 0 {
		upper = mf.TotalPackets
	}
	if hasSeal && seal.TotalPackets > 0 {
		upper = seal.TotalPackets
	}
	if upper == 0 {
		if hi, ok := s.knownHighestSeq[sk]; ok {
			upper = hi + 1
		}
	}
	for seq := uint64(0); seq < upper; seq++ {
		if pkt, ok, err := s.cache.Get(swarmID, streamID, seq); err == nil && ok {
			if matchesPacketFilter(sub.filter, swarmID, streamID, pkt.Kind) {
				cp := pkt.Clone()
				if !sub.filter.IncludePayload {
					cp.Payload = nil
				}
				sub.enqueue(PacketEvent{
					SwarmID:    swarmID,
					StreamID:   streamID,
					Kind:       cp.Kind,
					Seq:        cp.Seq,
					Packet:     &cp,
					ReceivedAt: time.Now().UTC(),
					FromPeer:   s.nodeID,
				})
			}
		}
	}
	if hasSeal && matchesPacketFilter(sub.filter, swarmID, streamID, seal.Kind) {
		sub.enqueue(PacketEvent{
			SwarmID:    swarmID,
			StreamID:   streamID,
			Kind:       seal.Kind,
			Seal:       cloneSealPtr(&seal),
			Complete:   true,
			ReceivedAt: time.Now().UTC(),
			FromPeer:   s.nodeID,
		})
	}
}

func (sub *packetSubscriber) enqueue(ev PacketEvent) {
	sub.mu.Lock()
	if sub.closed {
		sub.mu.Unlock()
		return
	}
	sub.queue = append(sub.queue, ev)
	sub.mu.Unlock()
	select {
	case sub.wakeCh <- struct{}{}:
	default:
	}
}

func (sub *packetSubscriber) stop() {
	sub.mu.Lock()
	sub.closed = true
	sub.queue = nil
	sub.mu.Unlock()
	select {
	case sub.wakeCh <- struct{}{}:
	default:
	}
}

func (s *PacketSwarm) runSubscriber(ctx context.Context, sub *packetSubscriber) {
	defer s.wg.Done()
	defer close(sub.ch)
	defer func() {
		s.mu.Lock()
		delete(s.subs, sub.id)
		s.mu.Unlock()
		sub.stop()
	}()

	for {
		sub.mu.Lock()
		if sub.closed {
			sub.mu.Unlock()
			return
		}
		batch := sub.queue
		sub.queue = nil
		sub.mu.Unlock()

		for _, ev := range batch {
			select {
			case sub.ch <- ev:
			case <-ctx.Done():
				return
			case <-s.closeCh:
				return
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-s.closeCh:
			return
		case <-sub.wakeCh:
		}
	}
}

func matchesPacketFilter(filter PacketSubscriptionFilter, swarmID, streamID string, kind PacketKind) bool {
	if filter.SwarmID != "" && filter.SwarmID != swarmID {
		return false
	}
	if filter.StreamID != "" && filter.StreamID != streamID {
		return false
	}
	if len(filter.Kinds) > 0 && kind != "" && !slices.Contains(filter.Kinds, kind) {
		return false
	}
	return true
}

func (s *PacketSwarm) publishSubscriberEvent(ev PacketEvent) {
	s.mu.Lock()
	subs := make([]*packetSubscriber, 0, len(s.subs))
	for _, sub := range s.subs {
		if matchesPacketFilter(sub.filter, ev.SwarmID, ev.StreamID, ev.Kind) {
			subs = append(subs, sub)
		}
	}
	s.mu.Unlock()

	for _, sub := range subs {
		cp := ev
		if ev.Manifest != nil {
			cp.Manifest = cloneManifestPtr(ev.Manifest)
		}
		if ev.Packet != nil {
			pcp := ev.Packet.Clone()
			if !sub.filter.IncludePayload {
				pcp.Payload = nil
			}
			cp.Packet = &pcp
		}
		if ev.Seal != nil {
			cp.Seal = cloneSealPtr(ev.Seal)
		}
		sub.enqueue(cp)
	}
}
