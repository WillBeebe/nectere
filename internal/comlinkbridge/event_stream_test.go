package comlinkbridge

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/codevents"
	"github.com/WillBeebe/nexum/v3/nex"
)

type captureSayCarrier struct {
	Carrier
	mu     sync.Mutex
	frames []string
}

func (c *captureSayCarrier) SayFrame(_ context.Context, _, text string) error {
	c.mu.Lock()
	c.frames = append(c.frames, text)
	c.mu.Unlock()
	return nil
}

func TestComlinkFariEventStreamRoundTrip(t *testing.T) {
	idA, _ := nex.NewIdentity()
	idB, _ := nex.NewIdentity()
	pubA, _ := idA.Public()
	pubB, _ := idB.Public()

	peerA := "peer" + string(make([]byte, 0)) + "a"
	peerB := "peerb"
	callID := "call-event-1"
	linkA := newCoordinationLink(callID, peerA, peerB, pubB)
	linkB := newCoordinationLink(callID, peerB, peerA, pubA)

	car := &captureSayCarrier{}
	sessA := &PeerSessions{
		daemonID:   idA,
		daemonPub:  pubA,
		circuits:   map[string]*hostCircuit{peerB: {callID: callID, state: CircuitOnline, helloVerified: true, peerPubID: pubB.ID(), boundClient: car, fariLink: linkA}},
		callToPeer: map[string]string{callID: peerB},
	}
	sessB := &PeerSessions{
		daemonID:   idB,
		daemonPub:  pubB,
		circuits:   map[string]*hostCircuit{peerA: {callID: callID, state: CircuitOnline, helloVerified: true, peerPubID: pubA.ID(), fariLink: linkB}},
		callToPeer: map[string]string{callID: peerA},
	}

	gotCh := make(chan codevents.Envelope, 2)
	sessA.SetCodifiableEventHandler(func(string, codevents.Envelope) {})
	sessB.SetCodifiableEventHandler(func(from string, env codevents.Envelope) {
		if from == peerA {
			gotCh <- env
		}
	})

	env, err := codevents.Sign(idA, codevents.Record{
		Attrs:            map[string]string{"pair": "pro-max->flash"},
		Component:        "taper",
		Kind:             "kv_cache",
		Action:           "kv_cache_observed",
		Outcome:          "bust",
		CodifyTarget:     codevents.TargetModelTaper,
		ObservedAtUnixMs: time.Now().UTC().UnixMilli(),
		Count:            1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := sessA.BroadcastCodifiableEvent(context.Background(), env); n != 1 {
		t.Fatalf("BroadcastCodifiableEvent = %d, want 1", n)
	}
	car.mu.Lock()
	frames := append([]string(nil), car.frames...)
	car.mu.Unlock()
	if len(frames) == 0 {
		t.Fatal("expected at least one wire frame")
	}
	for _, wire := range frames {
		if !sessB.handleSay(context.Background(), Event{Type: "say", Call: callID, From: peerA, Text: wire}) {
			t.Fatal("handleSay did not consume fari event frame")
		}
	}
	select {
	case got := <-gotCh:
		if got.Record.Action != "kv_cache_observed" || got.Author.ID() != pubA.ID() {
			t.Fatalf("unexpected envelope: %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for verified fari event")
	}

	// Spoofed sender must be dropped.
	sessB.handleSay(context.Background(), Event{Type: "say", Call: callID, From: "spoofed", Text: frames[0]})
	select {
	case ev := <-gotCh:
		t.Fatalf("unexpected spoofed envelope: %+v", ev)
	default:
	}

	// Model taper digest attachment & verification.
	req := MidTaskTaperRequest{FromModel: "opus-high"}
	AttachTaperDigest(&req, "opus-high")
	if req.TaperID != "opus" || len(req.TaperDigest) != 64 {
		t.Fatalf("AttachTaperDigest = (%q, %q)", req.TaperID, req.TaperDigest)
	}
	if ok, _ := VerifyInboundTaperDigest(req); !ok {
		t.Fatal("expected matching taper digest")
	}
	req.TaperDigest = "0000000000000000000000000000000000000000000000000000000000000000"
	if ok, _ := VerifyInboundTaperDigest(req); ok {
		t.Fatal("expected mismatched taper digest")
	}
}
