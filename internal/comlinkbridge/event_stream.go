package comlinkbridge

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/codevents"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

// EventStreamHandler receives verified codifiable events delivered over a live
// Comlink fari/stream/v1 circuit from an authenticated remote peer.
type EventStreamHandler func(peerNumber string, env codevents.Envelope)

type peerEventRx struct {
	callID  string
	binding string
	rx      *codevents.StreamReceiver
}

type eventStreamState struct {
	handler   EventStreamHandler
	receivers map[string]*peerEventRx // peerNumber -> active receiver
	mu        sync.Mutex
	enabled   bool
}

func (f *PeerSessions) ensureEventStream() *eventStreamState {
	if cur := f.eventStream.Load(); cur != nil {
		return cur
	}
	st := &eventStreamState{receivers: make(map[string]*peerEventRx)}
	if f.eventStream.CompareAndSwap(nil, st) {
		return st
	}
	return f.eventStream.Load()
}

// SetCodifiableEventHandler configures live fari/stream/v1 event streaming on b.
func (b *Bridge) SetCodifiableEventHandler(fn EventStreamHandler) {
	if b == nil || b.Federation == nil {
		return
	}
	b.Federation.SetCodifiableEventHandler(fn)
}

// BroadcastCodifiableEvent transmits env to every online verified Fari peer on b.
func (b *Bridge) BroadcastCodifiableEvent(ctx context.Context, env codevents.Envelope) int {
	if b == nil || b.Federation == nil {
		return 0
	}
	return b.Federation.BroadcastCodifiableEvent(ctx, env)
}

// SetCodifiableEventHandler installs (or clears when fn == nil) the callback
// invoked whenever a verified `nectere/fari-event/v1` fari/stream/v1 frame
// arrives on an authenticated online peer circuit. Installing a non-nil handler
// enables inbound reception and outbound broadcast for verified Fari peers.
func (f *FederationBridge) SetCodifiableEventHandler(fn EventStreamHandler) {
	if f == nil || f.PeerSessions == nil {
		return
	}
	f.PeerSessions.SetCodifiableEventHandler(fn)
}

// SetCodifiableEventHandler configures live fari/stream/v1 event streaming on f.
func (f *PeerSessions) SetCodifiableEventHandler(fn EventStreamHandler) {
	if f == nil {
		return
	}
	st := f.ensureEventStream()
	st.mu.Lock()
	st.handler = fn
	st.enabled = fn != nil
	st.mu.Unlock()
}

// BroadcastCodifiableEvent signs and transmits env as live fari/stream/v1
// frames to every currently online, handshake-verified peer circuit with an
// active Fari coordination link. Returns the count of peers successfully queued.
func (f *FederationBridge) BroadcastCodifiableEvent(ctx context.Context, env codevents.Envelope) int {
	if f == nil || f.PeerSessions == nil {
		return 0
	}
	return f.PeerSessions.BroadcastCodifiableEvent(ctx, env)
}

// BroadcastCodifiableEvent transmits env to every online verified Fari peer.
func (f *PeerSessions) BroadcastCodifiableEvent(ctx context.Context, env codevents.Envelope) int {
	if f == nil {
		return 0
	}
	if st := f.eventStream.Load(); st == nil {
		return 0
	} else {
		st.mu.Lock()
		on := st.enabled
		st.mu.Unlock()
		if !on {
			return 0
		}
	}
	if err := env.Verify(); err != nil {
		return 0
	}
	type target struct {
		client  Carrier
		callID  string
		binding string
		peerPub nex.Public
	}
	f.mu.lockInternal()
	var targets []target
	for _, c := range f.circuits {
		link := activeFariLink(c)
		if link == nil || c.boundClient == nil || c.callID == "" {
			continue
		}
		targets = append(targets, target{
			client:  c.boundClient,
			callID:  c.callID,
			binding: link.outbound,
			peerPub: link.public,
		})
	}
	f.mu.unlockInternal()

	sent := 0
	for _, t := range targets {
		if ctx != nil && ctx.Err() != nil {
			break
		}
		frames, err := codevents.SealStreamFrames(t.binding, f.daemonID, t.peerPub, env)
		if err != nil {
			continue
		}
		ok := true
		for _, wire := range frames {
			if err := t.client.SayFrame(ctx, t.callID, wire); err != nil {
				ok = false
				break
			}
			telemetry.Default().Comlink.ObserveFrame("fari_event_tx", int64(len(wire)))
		}
		if ok {
			sent++
		}
	}
	return sent
}

// handleFariEventFrame authenticates and reassembles an inbound
// `nectere/fari-event/v1\n` frame from an already-authenticated peerNumber.
func (f *PeerSessions) handleFariEventFrame(peerNumber, callID, wire string) bool {
	if f == nil || !strings.HasPrefix(wire, codevents.StreamWirePrefix) {
		return false
	}
	st := f.eventStream.Load()
	if st == nil {
		return true
	}
	f.mu.lockInternal()
	c := f.circuits[peerNumber]
	link := activeFariLink(c)
	matches := link != nil && c.callID == callID && f.callToPeer[callID] == peerNumber
	var binding string
	var peerPub nex.Public
	if matches {
		binding = link.inbound
		peerPub = link.public
	}
	localPub := f.daemonPub
	f.mu.unlockInternal()
	if !matches {
		return true
	}

	st.mu.Lock()
	if !st.enabled || st.handler == nil {
		st.mu.Unlock()
		return true
	}
	pr := st.receivers[peerNumber]
	if pr == nil || pr.callID != callID || pr.binding != binding {
		rx, err := codevents.NewStreamReceiver(binding, peerPub, localPub)
		if err != nil {
			st.mu.Unlock()
			return true
		}
		pr = &peerEventRx{callID: callID, binding: binding, rx: rx}
		st.receivers[peerNumber] = pr
	}
	handler := st.handler
	st.mu.Unlock()

	env, done, err := pr.rx.Accept(wire, time.Now().UTC())
	if err != nil {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return true
	}
	telemetry.Default().Comlink.ObserveFrame("fari_event_rx", int64(len(wire)))
	if done && handler != nil {
		handler(peerNumber, env)
	}
	return true
}
