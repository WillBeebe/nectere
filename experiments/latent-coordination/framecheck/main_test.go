package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

const example = `{"id":"one","frames":[{"sender":"a","kind":"say","tokens":[101,102,103,104]},{"sender":"b","kind":"which","ref":1,"tokens":[11]},{"sender":"a","kind":"clarify","ref":2,"tokens":[11,101]},{"sender":"b","kind":"refer","ref":3,"tokens":[22]}]}`

func TestSignedDialogue(t *testing.T) {
	input := example + "\n"
	got, err := check(strings.NewReader(input), nex.Hash("bundle"))
	if err != nil {
		t.Fatal(err)
	}
	if got.Protocol != fari.ProtocolV1 || got.Dialogues != 1 || got.Frames != 4 ||
		got.Input != fmt.Sprintf("%x", sha256.Sum256([]byte(input))) {
		t.Fatalf("unexpected report: %+v", got)
	}
	for _, kind := range []string{"say", "which", "clarify", "refer"} {
		if got.Kinds[kind] != 1 {
			t.Fatalf("missing %s in %+v", kind, got)
		}
	}
}

func TestRejectsInvalidTurns(t *testing.T) {
	for name, input := range map[string]string{
		"empty file":         "",
		"empty dialogue":     `{"id":"empty","frames":[]}`,
		"extra JSON":         example + "{}",
		"duplicate id":       example + "\n" + example,
		"invalid sender":     strings.Replace(example, `"a"`, `"c"`, 1),
		"invalid token":      strings.Replace(example, "[22]", "[23]", 1),
		"zero position":      strings.Replace(example, `"ref":1`, `"ref":0`, 1),
		"future position":    strings.Replace(example, `"ref":1`, `"ref":3`, 1),
		"ask self":           strings.Replace(example, `"b"`, `"a"`, 1),
		"answer a statement": strings.Replace(example, `"ref":2`, `"ref":1`, 1),
		"answer twice":       strings.TrimSuffix(example, "]}") + `,{"sender":"a","kind":"clarify","ref":2,"tokens":[11,101]}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := check(strings.NewReader(input), nex.Hash("bundle")); err == nil {
				t.Fatal("accepted invalid input")
			}
		})
	}
}

func TestDisputeAndConfirmation(t *testing.T) {
	// Both readings are grammatical when supplied before signing. Only
	// the external task can score which statement is true.
	for _, input := range []string{example, strings.Replace(example, "[22]", "[21]", 1)} {
		if _, err := check(strings.NewReader(input), nex.Hash("bundle")); err != nil {
			t.Fatal(err)
		}
	}

	// Changing a signed dispute to confirmation must fail. Ensure that a
	// rejected change leaves history intact for the original packet.
	pair, err := newPair("test", nex.Hash("bundle"))
	if err != nil {
		t.Fatal(err)
	}
	a, b := pair[0], pair[1]
	first, err := a.stream.Sign(a.key, "say", []uint16{101, 102, 103, 104}, "")
	if err != nil {
		t.Fatal(err)
	}
	seen, err := b.stream.Open(a.public.ID(), first)
	if err != nil {
		t.Fatal(err)
	}
	packet, err := b.stream.Sign(b.key, "refer", []uint16{22}, seen.ID)
	if err != nil {
		t.Fatal(err)
	}
	changed := bytes.Replace(packet, []byte(`"tokens":[22]`), []byte(`"tokens":[21]`), 1)
	before := a.stream.Root()
	if _, err := a.stream.Open(b.public.ID(), changed); err == nil || a.stream.Root() != before {
		t.Fatal("changed dispute was admitted")
	}
	if _, err := a.stream.Open(b.public.ID(), packet); err != nil || a.stream.Root() != b.stream.Root() {
		t.Fatalf("original packet failed: %v", err)
	}
	if _, err := a.stream.Open(b.public.ID(), packet); err == nil || a.stream.Count() != 2 {
		t.Fatal("duplicate admission")
	}
	other, err := fari.NewV1("test", nex.Hash("different bundle"), a.public, b.public)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Open(a.public.ID(), first); err == nil || other.Count() != 0 {
		t.Fatal("incompatible bundle accepted")
	}
}
