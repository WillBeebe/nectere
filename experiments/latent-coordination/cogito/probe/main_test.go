package main

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

func TestConsultWorlds(t *testing.T) {
	var input, output bytes.Buffer
	for i := range 216 {
		fmt.Fprintf(&input, "{\"id\":%d,\"answer\":%d}\n", i, i%3)
	}
	want := input.String()
	if err := run(&input, &output); err != nil {
		t.Fatal(err)
	}
	if output.String() != want {
		t.Fatal("expected 216 matching rows with only the world id and opened answer")
	}
}

func TestOnlyOneAnswer(t *testing.T) {
	peers, err := pair(42)
	if err != nil {
		t.Fatal(err)
	}
	owner, listener := peers[0], peers[1]
	got, err := consult(owner, listener, 2)
	if err != nil || got != 2 {
		t.Fatal("consultation", got, err)
	}
	a, ok := listener.stream.Last()
	if !ok || a.Kind != "clarify" || a.Seq != 3 {
		t.Fatal("missing answer")
	}
	q, ok := listener.stream.Read(a.ReplyTo)
	if !ok || q.Kind != "which" || q.Sender != listener.pub.ID() {
		t.Fatal("missing question")
	}
	s, ok := listener.stream.Read(q.ReplyTo)
	if !ok || s.Kind != "say" || s.Sender != owner.pub.ID() {
		t.Fatal("missing owner offer")
	}
	root := owner.stream.Root()
	if _, _, err := owner.stream.SignAs(owner.pub.ID(), owner.key, "clarify", []uint16{0}, q.ID); err == nil {
		t.Fatal("the same question was answered twice")
	}
	if owner.stream.Root() != root || listener.stream.Root() != root {
		t.Fatal("duplicate answer changed a history root")
	}
}

func TestRejectInvalidInput(t *testing.T) {
	for _, raw := range []string{"", `{}`, `{"id":0}`, `{"answer":1}`, `{"id":null,"answer":1}`, `{"id":1,"answer":null}`, `{"id":0,"answer":3}`, `{"id":1,"answer":-1}`, `{"id":1,"answer":0.5}`, `{"id":0,"answer":2,"answer":1}`, `{"id":1,"answer":2,"other":0}`, `{"id":0,"answer":0}{}`} {
		var out bytes.Buffer
		if err := run(strings.NewReader(raw), &out); err == nil || out.Len() != 0 {
			t.Fatalf("invalid world %q", raw)
		}
	}
	const first = "{\"id\":42,\"answer\":2}\n"
	var out bytes.Buffer
	if err := run(strings.NewReader(first+first), &out); err == nil || out.String() != first {
		t.Fatal("reused consultation for a world")
	}
}
