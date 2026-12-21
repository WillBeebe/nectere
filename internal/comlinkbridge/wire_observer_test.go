package comlinkbridge

import (
	"encoding/json"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/coordination"
	"github.com/WillBeebe/nexum/v3/nex"
)

// wireObserver gives JSON assertions a separate receiver for signed operations.
// It learns the two public keys and challenges from the observed hellos. It
// never changes the bytes delivered to a daemon or consumes its replay window.
type wireObserver struct {
	mu    sync.Mutex
	peers map[[2]string]*observedDirection
}

type observedDirection struct {
	primary, nonce string
	public         nex.Public
	receiver       *coordinationLink
}

func (o *wireObserver) decode(from, to, call, text string) string {
	key, reverse := [2]string{from, to}, [2]string{to, from}
	if !strings.HasPrefix(text, coordination.Prefix) {
		if !strings.Contains(text, OpHostHello) {
			return text
		}
		var op remoteOpMessage
		if json.Unmarshal([]byte(text), &op) != nil || op.NectereOp != OpHostHello || op.DaemonPub == nil || !offersCoordination(op.HelloNonce) {
			return text
		}
		payload := signedHelloPayload{SenderNumber: from, PeerNumber: op.TargetNumber, Nonce: op.HelloNonce, EchoNonce: op.EchoNonce, ProtoVersion: op.ProtoVersion}
		if nex.Verify(*op.DaemonPub, helloSignDomain, payload, op.HelloSig) != nil {
			return text
		}
		o.mu.Lock()
		defer o.mu.Unlock()
		if o.peers == nil {
			o.peers = make(map[[2]string]*observedDirection)
		}
		if prior := o.peers[key]; prior != nil && prior.primary == call && prior.nonce == op.HelloNonce {
			return text
		}
		sender := &observedDirection{primary: call, nonce: op.HelloNonce, public: *op.DaemonPub}
		o.peers[key] = sender
		if peer := o.peers[reverse]; peer != nil && peer.primary == call {
			sender.receiver = newCoordinationLink(call, peer.nonce, sender.nonce, sender.public)
			peer.receiver = newCoordinationLink(call, sender.nonce, peer.nonce, peer.public)
		}
		return text
	}

	o.mu.Lock()
	sender, peer := o.peers[key], o.peers[reverse]
	if sender == nil || peer == nil || sender.receiver == nil || sender.primary != peer.primary {
		o.mu.Unlock()
		return ""
	}
	link, recipient := sender.receiver, peer.public
	o.mu.Unlock()
	raw, err := link.open(call, recipient, text)
	if err != nil {
		return ""
	}
	return string(raw)
}
