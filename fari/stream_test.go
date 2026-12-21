package fari_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Emitted by the original Fari v0 Go bridge (5a45ee9, wire/decision.go
// and wire/stream.go) with disposable signing keys. Only public keys,
// signed synthetic utterances and the expected IDs and root are retained.
func TestReferenceEnvelopes(t *testing.T) {
	data, err := os.ReadFile("testdata/v0.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		A, B    nex.Public
		Bundle  string
		Packets []json.RawMessage
		IDs     []string
		Root    string
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	stream, err := fari.New("test-call", fixture.Bundle, fixture.A, fixture.B)
	if err != nil {
		t.Fatal(err)
	}
	v1, err := fari.NewV1("test-call", fixture.Bundle, fixture.A, fixture.B)
	if err != nil {
		t.Fatal(err)
	}
	for i, sender := range []nex.Public{fixture.A, fixture.B, fixture.B, fixture.A} {
		var wire bytes.Buffer
		if err := json.Compact(&wire, fixture.Packets[i]); err != nil {
			t.Fatal(err)
		}
		if _, err := v1.Open(sender.ID(), wire.Bytes()); err == nil || v1.Count() != 0 {
			t.Fatalf("v1 stream accepted v0 reference turn %d", i)
		}
		got, err := stream.Open(sender.ID(), wire.Bytes())
		if err != nil || got.ID != fixture.IDs[i] || got.Seq != i+1 || got.Sender != sender.ID() {
			t.Fatalf("reference turn %d: %+v, %v", i, got, err)
		}
	}
	if got := stream.Root(); got != fixture.Root {
		t.Fatalf("reference root %s, got %s", fixture.Root, got)
	}
}

// Emitted by Fari wire/link (fari/stream/v1) with disposable signing keys.
func TestReferenceEnvelopesV1(t *testing.T) {
	data, err := os.ReadFile("testdata/v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Protocol string
		Call     string
		A, B     nex.Public
		Bundle   string
		Packets  []json.RawMessage
		IDs      []string
		Root     string
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.Protocol != fari.ProtocolV1 || fixture.Call != "test-call" || len(fixture.Packets) != 5 {
		t.Fatalf("unexpected v1 fixture header: protocol=%q call=%q packets=%d", fixture.Protocol, fixture.Call, len(fixture.Packets))
	}
	stream, err := fari.NewWithProtocol(fixture.Protocol, fixture.Call, fixture.Bundle, fixture.A, fixture.B)
	if err != nil {
		t.Fatal(err)
	}
	v0, err := fari.New(fixture.Call, fixture.Bundle, fixture.A, fixture.B)
	if err != nil {
		t.Fatal(err)
	}
	for i, sender := range []nex.Public{fixture.A, fixture.B, fixture.A, fixture.B, fixture.B} {
		var wire bytes.Buffer
		if err := json.Compact(&wire, fixture.Packets[i]); err != nil {
			t.Fatal(err)
		}
		if _, err := v0.Open(sender.ID(), wire.Bytes()); err == nil || v0.Count() != 0 {
			t.Fatalf("v0 stream accepted v1 reference turn %d", i+1)
		}
		got, err := stream.Open(sender.ID(), wire.Bytes())
		if err != nil || got.ID != fixture.IDs[i] || got.Seq != i+1 || got.Sender != sender.ID() {
			t.Fatalf("v1 reference turn %d: %+v, %v", i+1, got, err)
		}
		switch i {
		case 0:
			if got.Kind != "say" || len(got.Tokens) != 257 {
				t.Fatalf("turn 1 unexpected: kind=%s len=%d", got.Kind, len(got.Tokens))
			}
		case 1:
			if got.Kind != "which" || len(got.Tokens) != 0 || got.ReplyTo != fixture.IDs[0] {
				t.Fatalf("turn 2 unexpected: %+v", got)
			}
		case 2:
			if got.Kind != "clarify" || len(got.Tokens) != fari.MaxTokensV1 || got.ReplyTo != fixture.IDs[1] ||
				!slices.Contains(got.Tokens, uint16(65535)) || wire.Len() <= 2048 || wire.Len() > 32<<10 {
				t.Fatalf("turn 3 unexpected: kind=%s len=%d wire=%d", got.Kind, len(got.Tokens), wire.Len())
			}
		case 3:
			if got.Kind != "part" || len(got.Tokens) != fari.MaxTokensV1 {
				t.Fatalf("turn 4 unexpected: kind=%s len=%d", got.Kind, len(got.Tokens))
			}
		case 4:
			if got.Kind != "end" || got.ReplyTo != fixture.IDs[3] || len(got.Tokens) != 4097 {
				t.Fatalf("turn 5 unexpected: kind=%s reply=%s assembled=%d", got.Kind, got.ReplyTo, len(got.Tokens))
			}
		}
	}
	if got := stream.Root(); got != fixture.Root || stream.Pending() {
		t.Fatalf("v1 reference root %s (pending=%v), want %s", got, stream.Pending(), fixture.Root)
	}
}

type pair struct {
	keys [2]nex.Identity
	pubs [2]nex.Public
	ends [2]*fari.Stream
}

func newPair(t *testing.T) *pair {
	t.Helper()
	p := &pair{}
	for i := range p.keys {
		key, err := nex.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		p.keys[i] = key
		p.pubs[i], err = key.Public()
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := range p.ends {
		s, err := fari.New("call", nex.Hash("bundle"), p.pubs[0], p.pubs[1])
		if err != nil {
			t.Fatal(err)
		}
		p.ends[i] = s
	}
	return p
}

func (p *pair) send(t *testing.T, who int, kind string, tokens []uint16, reply string) fari.Frame {
	t.Helper()
	tx, rx := p.ends[who], p.ends[1-who]
	raw, err := tx.Sign(p.keys[who], kind, tokens, reply)
	if err != nil {
		t.Fatalf("sign %s: %v", kind, err)
	}
	got, err := rx.Open(p.pubs[who].ID(), raw)
	if err != nil {
		t.Fatalf("open %s: %v", kind, err)
	}
	sent, ok := tx.Last()
	if !ok || !reflect.DeepEqual(sent, got) || tx.Root() != rx.Root() || got.Root != tx.Root() || got.Seq != tx.Count() {
		t.Fatalf("diverged after %s: %+v and %+v", kind, sent, got)
	}
	return got
}

func (p *pair) reject(t *testing.T, who int, kind string, tokens []uint16, reply string) {
	t.Helper()
	s := p.ends[who]
	root, n, pending := s.Root(), s.Count(), s.Pending()
	if _, err := s.Sign(p.keys[who], kind, tokens, reply); err == nil || s.Root() != root || s.Count() != n || s.Pending() != pending {
		t.Fatalf("invalid %q advanced sender or was accepted", kind)
	}
}

func TestQuestionsAndReferences(t *testing.T) {
	p := newPair(t)
	one := []uint16{1}
	for _, kind := range []string{"which", "clarify", "echo", "refer", "unknown", "end"} {
		p.reject(t, 0, kind, one, "")
	}
	for _, kind := range []string{"say", "part", "teach"} {
		p.reject(t, 0, kind, nil, "")
	}
	p.reject(t, 0, "say", one, nex.Hash("foreign"))
	p.reject(t, 0, "say", make([]uint16, fari.MaxTokens+1), "")
	first := p.send(t, 0, "say", one, "")
	p.reject(t, 0, "which", nil, first.ID)
	q := p.send(t, 1, "which", nil, first.ID)
	p.reject(t, 0, "which", nil, q.ID)
	p.reject(t, 0, "clarify", nil, q.ID)
	p.reject(t, 1, "clarify", one, q.ID)
	teach := p.send(t, 0, "teach", one, "")
	answer := p.send(t, 0, "clarify", one, q.ID)
	p.reject(t, 0, "clarify", one, q.ID)
	p.send(t, 1, "echo", nil, answer.ID)
	p.send(t, 0, "refer", nil, teach.ID)

	one[0], first.Tokens[0] = 3, 4
	for _, end := range p.ends {
		f, ok := end.Read(first.ID)
		if !ok || !slices.Equal(f.Tokens, []uint16{1}) {
			t.Fatalf("aliased tokens %+v", f)
		}
		f.Tokens[0]++
		if again, _ := end.Read(first.ID); again.Tokens[0] != 1 {
			t.Fatal("caller mutated stored turn")
		}
	}
}

func TestMultipart(t *testing.T) {
	p := newPair(t)
	one := []uint16{5}
	a := p.send(t, 0, "part", one, "")
	b := p.send(t, 1, "part", one, "")
	p.reject(t, 0, "part", one, b.ID)
	p.reject(t, 0, "echo", nil, a.ID)
	p.reject(t, 1, "which", nil, a.ID)
	p.reject(t, 0, "cancel", one, a.ID)
	p.reject(t, 0, "end", nil, b.ID)
	more := p.send(t, 0, "part", []uint16{6}, a.ID)
	p.reject(t, 0, "end", one, a.ID)
	cancel := p.send(t, 1, "cancel", nil, b.ID)
	p.reject(t, 0, "refer", nil, cancel.ID)
	if !p.ends[0].Pending() {
		t.Fatal("one sender's cancel affected the other's unfinished speech")
	}
	done := p.send(t, 0, "end", []uint16{7}, more.ID)
	if !slices.Equal(done.Tokens, []uint16{5, 6, 7}) || p.ends[0].Pending() {
		t.Fatalf("wrong assembly: %+v", done)
	}
	p.send(t, 1, "refer", nil, done.ID)
	full := slices.Repeat([]uint16{65535}, fari.MaxTokens)
	var tail string
	for range fari.MaxStreamTokens / fari.MaxTokens {
		tail = p.send(t, 0, "part", full, tail).ID
	}
	p.reject(t, 0, "end", one, tail)
	if len(p.send(t, 0, "end", nil, tail).Tokens) != fari.MaxStreamTokens {
		t.Fatal("incorrect assembled length")
	}
}

func TestDetachedDecision(t *testing.T) {
	p := newPair(t)
	first := p.send(t, 0, "say", []uint16{13}, "")
	p.send(t, 0, "say", []uint16{21}, "")
	latest := p.send(t, 0, "say", []uint16{34}, "")
	ref := p.send(t, 1, "refer", nil, first.ID)
	left, right := p.ends[0], p.ends[1]
	node, ok := left.Decision(ref.ID)
	if !ok || node.ID() != ref.ID || node.Verify(p.pubs[1]) != nil || node.Verify(p.pubs[0]) == nil ||
		node.Record.Ledger != right.Ledger() || node.Record.Author != p.pubs[1].ID() ||
		node.Record.Scope != nex.Hash([]string{fari.Protocol, "b"}) ||
		len(node.Record.Parents) != 2 || !slices.Contains(node.Record.Parents, first.ID) || !slices.Contains(node.Record.Parents, latest.ID) {
		t.Fatal("wrong signed frame commitment")
	}
	node.Signature[0] ^= 1
	node.Record.Parents[0] = ""
	if fresh, ok := left.Decision(ref.ID); !ok || fresh.ID() != ref.ID || fresh.Verify(p.pubs[1]) != nil {
		t.Fatal("detached node mutation changed the stream")
	}
	if _, ok := right.Decision(nex.Hash("unrelated")); ok {
		t.Fatal("unknown decision returned")
	}
}

func TestPinsCanonicalEncodingAndTampering(t *testing.T) {
	p := newPair(t)
	a, b := p.pubs[0], p.pubs[1]
	bundle := nex.Hash("bundle")
	if _, err := fari.New("", bundle, a, b); err == nil {
		t.Fatal("missing call")
	}
	if _, err := fari.New("call", strings.Repeat("g", 64), a, b); err == nil {
		t.Fatal("invalid bundle")
	}
	if _, err := fari.New("call", bundle, a, a); err == nil {
		t.Fatal("duplicate signer")
	}
	outsider, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.ends[0].Sign(outsider, "say", []uint16{1}, ""); err == nil {
		t.Fatal("unknown signer")
	}
	raw, err := p.ends[0].Sign(p.keys[0], "say", []uint16{0, 1}, "")
	if err != nil {
		t.Fatal(err)
	}
	reject := func(s *fari.Stream, id string, data []byte) {
		t.Helper()
		root, n := s.Root(), s.Count()
		if _, err := s.Open(id, data); err == nil || s.Root() != root || s.Count() != n {
			t.Fatal("accepted or advanced on invalid envelope")
		}
	}
	for _, pin := range [][2]string{{"other", bundle}, {"call", nex.Hash("other")}} {
		s, err := fari.New(pin[0], pin[1], a, b)
		if err != nil {
			t.Fatal(err)
		}
		reject(s, a.ID(), raw)
	}
	rx := p.ends[1]
	reject(rx, b.ID(), raw)
	reject(rx, a.ID(), append(slices.Clone(raw), ' '))
	reject(rx, a.ID(), bytes.Repeat([]byte{' '}, 4096))
	for before, after := range map[string]string{
		"\"seq\":1":  "\"seq\":0,\"seq\":1",
		"\"kind\"":   "\"Kind\"",
		"[0,1]":      "[null,1]",
		"say":        "teach",
		"\"sig\":\"": "\"sig\":\"AAAA",
		"\"from\"":   "\"extra\":0,\"from\"",
	} {
		reject(rx, a.ID(), bytes.Replace(raw, []byte(before), []byte(after), 1))
	}
	if _, err := rx.Open(a.ID(), raw); err != nil {
		t.Fatal(err)
	}
	reject(rx, a.ID(), raw)
}

func newPairWithProtocol(t *testing.T, protocol string) *pair {
	t.Helper()
	p := &pair{}
	for i := range p.keys {
		key, err := nex.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		p.keys[i] = key
		p.pubs[i], err = key.Public()
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := range p.ends {
		s, err := fari.NewWithProtocol(protocol, "call", nex.Hash("bundle"), p.pubs[0], p.pubs[1])
		if err != nil {
			t.Fatal(err)
		}
		p.ends[i] = s
	}
	return p
}

func TestV1LimitsEnvelopeAndProtocolSeparation(t *testing.T) {
	v0 := newPair(t)
	v1 := newPairWithProtocol(t, fari.ProtocolV1)
	if v0.ends[0].Protocol() != fari.ProtocolV0 || v0.ends[0].Prefix() != fari.PrefixV0 {
		t.Fatalf("unexpected v0 metadata: %q %q", v0.ends[0].Protocol(), v0.ends[0].Prefix())
	}
	if v1.ends[0].Protocol() != fari.ProtocolV1 || v1.ends[0].Prefix() != fari.PrefixV1 {
		t.Fatalf("unexpected v1 metadata: %q %q", v1.ends[0].Protocol(), v1.ends[0].Prefix())
	}
	if _, err := fari.NewWithProtocol("fari/stream/v2", "call", nex.Hash("bundle"), v1.pubs[0], v1.pubs[1]); err == nil {
		t.Fatal("accepted unknown protocol")
	}

	// Single frame boundary: 4,096 accepted, 4,097 rejected.
	maxFrame := slices.Repeat([]uint16{65535}, fari.MaxTokensV1)
	v1.reject(t, 0, "say", make([]uint16, fari.MaxTokensV1+1), "")
	first := v1.send(t, 0, "say", maxFrame, "")
	if len(first.Tokens) != fari.MaxTokensV1 {
		t.Fatalf("got %d tokens, want %d", len(first.Tokens), fari.MaxTokensV1)
	}
	// Detached decision scope binds ProtocolV1.
	node, ok := v1.ends[1].Decision(first.ID)
	if !ok || node.Record.Scope != nex.Hash([]string{fari.ProtocolV1, "a"}) {
		t.Fatalf("v1 decision missing v1 scope: ok=%v", ok)
	}

	// Multipart stream boundary: 65,536 accepted, 65,537 rejected (on part or end).
	var tail string
	for range fari.MaxStreamTokensV1 / fari.MaxTokensV1 {
		tail = v1.send(t, 0, "part", maxFrame, tail).ID
	}
	v1.reject(t, 0, "part", []uint16{1}, tail)
	v1.reject(t, 0, "end", []uint16{1}, tail)
	done := v1.send(t, 0, "end", nil, tail)
	if len(done.Tokens) != fari.MaxStreamTokensV1 || v1.ends[0].Pending() {
		t.Fatalf("assembled %d tokens (pending=%v), want %d", len(done.Tokens), v1.ends[0].Pending(), fari.MaxStreamTokensV1)
	}

	// Envelope size bounds: 2,049 rejected before JSON decode on v0; 32,769 on v1.
	// Using a valid JSON object padded with spaces distinguishes the size gate
	// ("fari: invalid envelope") from canonical check ("fari: noncanonical envelope").
	padded := func(size int) []byte {
		return append([]byte("{}"), bytes.Repeat([]byte{' '}, size-2)...)
	}
	if _, err := v0.ends[1].Open(v0.pubs[0].ID(), padded(2049)); err == nil || !strings.Contains(err.Error(), "invalid envelope") {
		t.Fatalf("v0 accepted or decoded 2049-byte envelope: %v", err)
	}
	if _, err := v0.ends[1].Open(v0.pubs[0].ID(), padded(2048)); err == nil || !strings.Contains(err.Error(), "noncanonical") {
		t.Fatalf("v0 2048-byte envelope did not reach canonical check: %v", err)
	}
	if _, err := v1.ends[1].Open(v1.pubs[0].ID(), padded(32<<10+1)); err == nil || !strings.Contains(err.Error(), "invalid envelope") {
		t.Fatalf("v1 accepted or decoded 32769-byte envelope: %v", err)
	}
	if _, err := v1.ends[1].Open(v1.pubs[0].ID(), padded(32<<10)); err == nil || !strings.Contains(err.Error(), "noncanonical") {
		t.Fatalf("v1 32768-byte envelope did not reach canonical check: %v", err)
	}

	// Cross-protocol isolation on identical pins and a 1-token frame.
	bundle := nex.Hash("shared-bundle")
	s0, err := fari.New("shared", bundle, v0.pubs[0], v0.pubs[1])
	if err != nil {
		t.Fatal(err)
	}
	s1, err := fari.NewV1("shared", bundle, v0.pubs[0], v0.pubs[1])
	if err != nil {
		t.Fatal(err)
	}
	r0, err := fari.New("shared", bundle, v0.pubs[0], v0.pubs[1])
	if err != nil {
		t.Fatal(err)
	}
	r1, err := fari.NewV1("shared", bundle, v0.pubs[0], v0.pubs[1])
	if err != nil {
		t.Fatal(err)
	}
	raw0, err := s0.Sign(v0.keys[0], "say", []uint16{7}, "")
	if err != nil {
		t.Fatal(err)
	}
	raw1, err := s1.Sign(v0.keys[0], "say", []uint16{7}, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r1.Open(v0.pubs[0].ID(), raw0); err == nil || r1.Count() != 0 {
		t.Fatal("v1 accepted 1-token v0 envelope")
	}
	if _, err := r0.Open(v0.pubs[0].ID(), raw1); err == nil || r0.Count() != 0 {
		t.Fatal("v0 accepted 1-token v1 envelope")
	}
}

func ExampleStream() {
	a, _ := nex.NewIdentity()
	b, _ := nex.NewIdentity()
	ap, _ := a.Public()
	bp, _ := b.Public()
	bundle := nex.Hash("agreed vocabulary and seat labels")
	left, _ := fari.New("example-call", bundle, ap, bp)
	right, _ := fari.New("example-call", bundle, ap, bp)
	msg, _ := left.Sign(a, "say", []uint16{1, 2}, "")
	statement, _ := right.Open(ap.ID(), msg)
	query, _ := right.Sign(b, "which", nil, statement.ID)
	question, _ := left.Open(bp.ID(), query)
	answer, _ := left.Sign(a, "clarify", []uint16{3}, question.ID)
	frame, _ := right.Open(ap.ID(), answer)
	fmt.Println(frame.Kind, frame.Tokens, right.Root() == left.Root())
	// Output: clarify [3] true
}
