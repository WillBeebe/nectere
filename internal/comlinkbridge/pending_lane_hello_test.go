package comlinkbridge

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestPendingInboundLane_PromotesSignedHostHelloToPrimary(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	numA := testPeerNum("aaaa7777", "a")
	numB := testPeerNum("bbbb8888", "b")

	clB, srvB := startRegisteredHandset(t, numB, peerContacts("peer-a", numA), ClientOptions{}, 32)
	fedB := newTestFedBridge(t, clB, nil, FederationOptions{
		SelfNumber:        numB,
		AllowedParentsRaw: numA,
		DualLane:          true,
		DataLaneCount:     2,
	})

	oldCtrl := strings.Repeat("a", 64)
	existingBulk := strings.Repeat("b", 64)
	pendingCall := strings.Repeat("c", 64)
	seedAutoRoutingCircuit(fedB, numA, oldCtrl, HostCapacity{FreeSlots: 16, UpdatedAt: time.Now().UTC()})
	fedB.mu.Lock()
	c := fedB.circuits[numA]
	c.inbound = true
	c.peerCapabilities = []string{ComlinkCapDataLanes}
	c.bulkCallID = existingBulk
	c.bulkConfirmed = true
	fedB.callToPeer[existingBulk] = numA
	fedB.mu.Unlock()

	// Incoming reconnect call lands in pendingInboundLanes because bulkCallID is already bound.
	if !fedB.HandleEvent(ctx, Event{Type: "ring", Call: pendingCall, From: numA}) {
		t.Fatal("expected HandleEvent to accept ring onto pendingInboundLanes")
	}
	fedB.mu.Lock()
	_, isPending := fedB.circuits[numA].pendingInboundLanes[pendingCall]
	fedB.mu.Unlock()
	if !isPending {
		t.Fatalf("expected call %q to be tracked in pendingInboundLanes", pendingCall)
	}

	// Negative check: an unsigned/forged OpHostHello on a pending lane must NOT promote.
	_, pubForged := mustID(t)
	rawForged := mustMarshalOp(remoteOpMessage{
		NectereOp:    OpHostHello,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        newMsgID(),
		DaemonPub:    &pubForged,
		HelloNonce:   generateRandomHex(32),
		HelloSig:     []byte("invalid-sig"),
		TargetNumber: numB,
	})
	fedB.HandleEvent(ctx, Event{Type: "say", Call: pendingCall, From: numA, Text: rawForged})
	snap, ok := fedB.CircuitInfo(numA)
	if !ok || snap.CallID != oldCtrl {
		t.Fatalf("forged OpHostHello must not replace primary %q, got %+v", oldCtrl, snap)
	}

	// Positive check: cryptographically signed v2 OpHostHello promotes pendingCall to primary
	// and replaces the stale primary callID cleanly.
	idRestart, _ := mustID(t)
	nonce := generateRandomHex(32)
	rawHello := buildPeerSignedHello(t, idRestart, numA, numB, nonce, "", &HostCapacity{FreeSlots: 32, UpdatedAt: time.Now().UTC()})
	if !fedB.HandleEvent(ctx, Event{Type: "say", Call: pendingCall, From: numA, Text: rawHello}) {
		t.Fatal("expected HandleEvent to handle signed OpHostHello on pending lane")
	}

	// B should send a v2 OpHostHello challenge reply on pendingCall and promote it to primary.
	reply := waitForSayOp(t, srvB, pendingCall, OpHostHello, 3*time.Second)
	if reply.EchoNonce != nonce || reply.HelloNonce == "" {
		t.Fatal("missing fresh reconnect challenge")
	}
	if info, ok := fedB.CircuitInfo(numA); !ok || info.HelloVerified {
		t.Fatal("reconnect verified before the peer answered the fresh challenge")
	}

	// Complete the mutual challenge-response by echoing B's HelloNonce back on pendingCall.
	rawEcho := buildPeerSignedHello(t, idRestart, numA, numB, nonce, reply.HelloNonce, &HostCapacity{FreeSlots: 32, UpdatedAt: time.Now().UTC()})
	if !fedB.HandleEvent(ctx, Event{Type: "say", Call: pendingCall, From: numA, Text: rawEcho}) {
		t.Fatal("expected HandleEvent to accept OpHostHello echo on promoted primary")
	}

	fedB.mu.Lock()
	cAfter := fedB.circuits[numA]
	gotCallID := cAfter.callID
	_, stillPending := cAfter.pendingInboundLanes[pendingCall]
	proto := cAfter.protoVersion
	verified := cAfter.helloVerified
	state := cAfter.state
	fedB.mu.Unlock()

	if gotCallID != pendingCall {
		t.Fatalf("expected pending call %q to promote to primary (replacing %q), got %q", pendingCall, oldCtrl, gotCallID)
	}
	if stillPending {
		t.Fatalf("promoted call %q must be removed from pendingInboundLanes", pendingCall)
	}
	if proto != ComlinkProtoV2 || !verified || state != CircuitOnline {
		t.Fatalf("expected promoted primary circuit to be v2 helloVerified online, got proto=%d verified=%v state=%s", proto, verified, state)
	}
}
