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

	"github.com/WillBeebe/nectere/fari"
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
	for i, sender := range []nex.Public{fixture.A, fixture.B, fixture.B, fixture.A} {
		var wire bytes.Buffer
		if err := json.Compact(&wire, fixture.Packets[i]); err != nil {
			t.Fatal(err)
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
