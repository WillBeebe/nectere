package fari

import (
	"bytes"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/fari/wire/stream"
	"github.com/WillBeebe/nexum/v3/nex"
)

func testBinding(now time.Time) ControlBinding {
	return ControlBinding{
		Protocol:      Protocol,
		Principal:     "coordinator",
		PeerPrincipal: "worker-1",
		SessionID:     "sess-001",
		Generation:    2,
		Seq:           1,
		Parent: ParentRef{
			ParentSwarmID:   "swm-parent-1",
			ParentTaskName:  "task-ctrl",
			ParentSessionID: "psess-99",
		},
		Expiry: now.UTC().Add(15 * time.Minute),
		Limits: Limits{
			MaxCalls:      10,
			MaxFrames:     100,
			MaxBytes:      1 << 20,
			MaxTokens:     1 << 16,
			AllowedScopes: []string{"resilience/ctrl", "resilience/eval"},
		},
	}
}

func TestCodecRoundTripAllOpcodes(t *testing.T) {
	now := time.Now().UTC()
	binding := testBinding(now)

	issuer, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	subj, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	subjPub, err := subj.Public()
	if err != nil {
		t.Fatal(err)
	}
	grant, err := MintGrant(issuer, binding, subjPub)
	if err != nil {
		t.Fatal(err)
	}

	messages := []ControlMessage{
		{Op: OpBind, Binding: binding, Scope: "resilience/ctrl", Grant: &grant},
		{Op: OpQuery, Binding: binding, Scope: "resilience/ctrl", CallID: "call-1", Payload: []byte("odd")},
		{Op: OpReply, Binding: binding, Scope: "resilience/eval", CallID: "call-1", RefSeq: 2, Payload: []byte("even")},
		{Op: OpAck, Binding: binding, Scope: "resilience/ctrl", CallID: "call-1", AckSeq: 3, AckDigest: nex.Hash("ack")},
		{Op: OpRetract, Binding: binding, Scope: "resilience/ctrl", CallID: "call-1", RefSeq: 2, Payload: []byte("retract")},
		{Op: OpFinish, Binding: binding, Payload: []byte("done")},
		{Op: OpFinished, Binding: binding, AckSeq: 5, AckDigest: nex.Hash("fin")},
		{Op: OpHeartbeat, Binding: binding, Payload: []byte("ping-猫")},
		{Op: OpRollback, Binding: binding, Scope: "resilience/ctrl", RefSeq: 1, Payload: []byte("rollback")},
	}

	for _, want := range messages {
		if !want.Op.Valid() || strings.HasPrefix(want.Op.String(), "Opcode(") {
			t.Fatalf("unexpected opcode metadata: %v %q", want.Op, want.Op.String())
		}
		words, err := EncodeMessage(want)
		if err != nil {
			t.Fatalf("encode %s: %v", want.Op, err)
		}
		got, err := DecodeMessage(words)
		if err != nil {
			t.Fatalf("decode %s: %v", want.Op, err)
		}
		if !reflect.DeepEqual(want, got) {
			t.Fatalf("round-trip mismatch for %s:\nwant: %+v\ngot:  %+v", want.Op, want, got)
		}
		d1, err := want.Digest()
		if err != nil {
			t.Fatal(err)
		}
		d2, err := got.Digest()
		if err != nil {
			t.Fatal(err)
		}
		if d1 != d2 {
			t.Fatalf("digest mismatch for %s: %s != %s", want.Op, d1, d2)
		}
	}
	if Opcode(0).Valid() || Opcode(10).Valid() {
		t.Fatal("out-of-range opcode reported valid")
	}
}

func TestCodecRejectsMalformedTokens(t *testing.T) {
	now := time.Now().UTC()
	msg := ControlMessage{
		Op:      OpQuery,
		Binding: testBinding(now),
		Scope:   "resilience/ctrl",
		CallID:  "call-odd",
		Payload: []byte("abc"), // odd byte length -> padded low byte
	}
	encoded, err := EncodeMessage(msg)
	if err != nil {
		t.Fatal(err)
	}

	// Truncation at any prefix must fail closed.
	for i := range encoded {
		if _, err := DecodeMessage(encoded[:i]); err == nil {
			t.Fatalf("accepted truncated token slice of length %d", i)
		}
	}
	// Trailing token must fail closed.
	if _, err := DecodeMessage(append(slices.Clone(encoded), 0)); err == nil {
		t.Fatal("accepted trailing token")
	}
	// Non-zero padding byte on final odd-length payload word must fail closed.
	badPad := slices.Clone(encoded)
	badPad[len(badPad)-2] |= 0x0001
	if _, err := DecodeMessage(badPad); err == nil {
		t.Fatal("accepted nonzero odd padding byte")
	}
	// Invalid opcode 0 and 10 must fail.
	for _, op := range []uint16{0, 10} {
		badOp := slices.Clone(encoded)
		badOp[0] = op
		if _, err := DecodeMessage(badOp); err == nil {
			t.Fatalf("accepted invalid opcode %d", op)
		}
	}
	// Invalid hasGrant flag (2) at final token must fail.
	badFlag := slices.Clone(encoded)
	badFlag[len(badFlag)-1] = 2
	if _, err := DecodeMessage(badFlag); err == nil {
		t.Fatal("accepted invalid hasGrant value")
	}
	// Invalid UTF-8 in Protocol string (first string starts after opcode + 2-word length).
	badUTF8 := slices.Clone(encoded)
	badUTF8[3] = 0xff00
	if _, err := DecodeMessage(badUTF8); err == nil {
		t.Fatal("accepted invalid UTF-8 string")
	}
	// Oversized payload rejected on encode.
	tooBig := msg
	tooBig.Payload = bytes.Repeat([]byte("x"), maxCodecPayloadBytes+1)
	if _, err := EncodeMessage(tooBig); err == nil {
		t.Fatal("encoded oversized payload")
	}
}

func TestCanonicalEnvelopeSizeMatchesStream(t *testing.T) {
	kA, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	kB, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pA, _ := kA.Public()
	pB, _ := kB.Public()

	s, err := stream.NewV1("call-size-check", ProtocolDigest(), pA, pB)
	if err != nil {
		t.Fatal(err)
	}
	// Turn 1: say without replyTo
	tok1 := []uint16{1, 2, 65535}
	raw1, f1, err := s.SignAs(pA.ID(), kA, "say", tok1, "")
	if err != nil {
		t.Fatal(err)
	}
	if est := canonicalEnvelopeSize("a", tok1, "say", "", f1.Seq); est != len(raw1) {
		t.Fatalf("turn 1 size mismatch: est=%d actual=%d raw=%s", est, len(raw1), raw1)
	}

	// Turn 2: which with replyTo and 0 tokens
	raw2, f2, err := s.SignAs(pB.ID(), kB, "which", []uint16{fragNext}, f1.ID)
	if err != nil {
		t.Fatal(err)
	}
	if est := canonicalEnvelopeSize("b", []uint16{fragNext}, "which", f1.ID, f2.Seq); est != len(raw2) {
		t.Fatalf("turn 2 size mismatch: est=%d actual=%d", est, len(raw2))
	}

	// Turn 3: clarify with max 4096 tokens and replyTo
	maxToks := slices.Repeat([]uint16{65535}, stream.MaxTokensV1)
	raw3, f3, err := s.SignAs(pA.ID(), kA, "clarify", maxToks, f2.ID)
	if err != nil {
		t.Fatal(err)
	}
	if est := canonicalEnvelopeSize("a", maxToks, "clarify", f2.ID, f3.Seq); est != len(raw3) {
		t.Fatalf("turn 3 size mismatch: est=%d actual=%d", est, len(raw3))
	}
}
