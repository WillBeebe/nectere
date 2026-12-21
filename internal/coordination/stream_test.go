package coordination

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

func identity(t *testing.T) (nex.Identity, nex.Public) {
	t.Helper()
	key, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pub, err := key.Public()
	if err != nil {
		t.Fatal(err)
	}
	return key, pub
}

func TestSignedStreams(t *testing.T) {
	sender, a := identity(t)
	_, b := identity(t)
	const header = `{"nectere_op":"work_report","content":"`
	const tail = `"}`
	const array = `{"nectere_op":"fari_response","tokens":[`
	const end = `0]}`
	body := func(n int) []byte { return []byte(header + strings.Repeat("x", n-len(header)-len(tail)) + tail) }
	tests := map[string][]byte{
		"short":               []byte(`{"nectere_op":"board_post","swarm_id":"星","request":{"active":true}}`),
		"batch":               []byte(`{"nectere_op":"task_dispatch_batch","batch_ops":[{"nectere_op":"task_dispatch","member_name":"worker"}]}`),
		"64KiB":               body(65536),
		"128KiB":              body(MaxPayloadBytes),
		"many small integers": []byte(array + strings.Repeat("1,", (65536-len(array)-len(end))/2) + end),
		"many uint16s":        []byte(array + strings.Repeat("65535,", (65536-len(array)-len(end))/6) + end),
	}
	for name, raw := range tests {
		t.Run(name, func(t *testing.T) {
			packet, sent, err := SealWithReceipt("call", sender, b, raw)
			if err != nil {
				t.Fatal(err)
			}
			if !IsPacket(packet) || len(packet) > MaxPacketBytes || bytes.Contains(packet, []byte("nectere_op")) {
				t.Fatalf("invalid %d-byte packet", len(packet))
			}
			got, verified, err := OpenWithReceipt("call", a, b, packet)
			if err != nil || !bytes.Equal(raw, got) || !reflect.DeepEqual(sent, verified) {
				t.Fatalf("round trip: %v, lengths %d, %d, roots %q, %q", err, len(raw), len(got), sent.Root, verified.Root)
			}
			if sent.Sender != a.ID() || sent.ID == "" || sent.Root == "" || sent.Seq != (len(sent.Tokens)+fari.MaxTokensV1-1)/fari.MaxTokensV1 {
				t.Fatal("incomplete receipt")
			}
			if sent.Seq == 1 && (sent.Kind != "say" || sent.ReplyTo != "") || sent.Seq > 1 && (sent.Kind != "end" || sent.ReplyTo == "") {
				t.Fatalf("invalid final %s at seq %d", sent.Kind, sent.Seq)
			}
			if len(raw) == MaxPayloadBytes && sent.Seq != maxFrames {
				t.Fatalf("expected full stream, got %d parts", sent.Seq)
			}
		})
	}
}

func TestIndependentMessages(t *testing.T) {
	alice, a := identity(t)
	bob, b := identity(t)
	var packets [4][]byte
	for i := range packets {
		key, target := alice, b
		if i%2 != 0 {
			key, target = bob, a
		}
		var err error
		packets[i], err = Seal("call", key, target, []byte(`{"nectere_op":"task_claim"}`))
		if err != nil {
			t.Fatal(err)
		}
	}
	if bytes.Equal(packets[0][headerBytes-nonceBytes:headerBytes], packets[2][headerBytes-nonceBytes:headerBytes]) {
		t.Fatal("ledger nonce reused")
	}
	roots := map[int]string{}
	for _, i := range []int{3, 0, 2, 1, 0, 3} {
		from, to := a, b
		if i%2 != 0 {
			from, to = b, a
		}
		_, frame, err := OpenWithReceipt("call", from, to, packets[i])
		if err != nil {
			t.Fatal(err)
		}
		if r, ok := roots[i]; ok && r != frame.Root {
			t.Fatal("retry changed receipt")
		}
		roots[i] = frame.Root
	}
	if roots[0] == roots[2] {
		t.Fatal("fresh seal reused receipt")
	}
}

func TestRejectCorruptionAndWrongDomain(t *testing.T) {
	key, a := identity(t)
	_, b := identity(t)
	_, c := identity(t)
	raw := []byte(`{"nectere_op":"fari_request","text":"` + strings.Repeat("a", 16000) + `"}`)
	packet, err := Seal("call", key, b, raw)
	if err != nil {
		t.Fatal(err)
	}
	reject := func(label, call string, from, to nex.Public, bad []byte) {
		t.Helper()
		payload, receipt, err := OpenWithReceipt(call, from, to, bad)
		if err == nil || payload != nil || !reflect.DeepEqual(receipt, fari.Frame{}) {
			t.Errorf("accepted %s", label)
		}
	}
	reject("wrong call", "call2", a, b, packet)
	reject("empty call", "", a, b, packet)
	reject("wrong sender", "call", c, b, packet)
	reject("wrong recipient", "call", a, c, packet)
	reject("reversed authors", "call", b, a, packet)
	reject("truncated", "call", a, b, packet[:len(packet)-1])
	reject("suffix", "call", a, b, append(slices.Clone(packet), 0))
	reject("huge", "call", a, b, make([]byte, MaxPacketBytes+1))
	for _, i := range []int{0, len(Prefix), headerBytes - 1, headerBytes + 1, headerBytes + 600, len(packet) - 2*proofBytes, len(packet) - proofBytes - 1, len(packet) - 1} {
		bad := slices.Clone(packet)
		bad[i] ^= 1
		reject(fmt.Sprintf("byte %d", i), "call", a, b, bad)
	}
	// Splicing part and end proofs from different valid seals must fail.
	p2, err := Seal("call", key, b, raw)
	if err != nil {
		t.Fatal(err)
	}
	copy(p2[len(p2)-proofBytes:], packet[len(packet)-proofBytes:])
	reject("spliced end", "call", a, b, p2)
	// A complete, validly signed prefix cannot be presented as a say.
	short := slices.Clone(packet[:headerBytes+2*fari.MaxTokensV1])
	binary.BigEndian.PutUint32(short[len(Prefix):], fari.MaxTokensV1)
	short = append(short, packet[len(packet)-2*proofBytes:len(packet)-proofBytes]...)
	reject("provisional part", "call", a, b, short)
}

func TestRejectSignedMalformedGrammar(t *testing.T) {
	key, a := identity(t)
	_, b := identity(t)
	nonce := make([]byte, nonceBytes)
	s, err := replica("call", a, b, nonce)
	if err != nil {
		t.Fatal(err)
	}
	packet, _, err := sign(s, key, nonce, []uint16{0xffff, 0x0100})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = Open("call", a, b, packet); err == nil {
		t.Fatal("accepted signed unregistered operation")
	}
}
