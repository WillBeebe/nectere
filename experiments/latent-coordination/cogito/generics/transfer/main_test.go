package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestAllPathIDs(t *testing.T) {
	var in, out bytes.Buffer
	for i := range 340 {
		fmt.Fprintln(&in, i)
	}
	if err := run(&in, &out); err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(&out)
	for i := range 340 {
		var row result
		if err := dec.Decode(&row); err != nil || int(row.Index) != i || row.Bytes != 186+len(strconv.Itoa(i)) {
			t.Fatalf("index %d, got %+v, error %v", i, row, err)
		}
	}
	if err := dec.Decode(new(result)); err != io.EOF {
		t.Fatal("unexpected extra data")
	}
}

func TestMalformedOrOutOfRange(t *testing.T) {
	for _, input := range []string{"", "\n", "null", "true", "[1]", "3.2", "01", "1e2", "-1", "340", "65536", "0 1", `"3"`} {
		var out bytes.Buffer
		if err := run(strings.NewReader(input), &out); err == nil || out.Len() != 0 {
			t.Fatalf("expected no emitted lesson for %q", input)
		}
	}
	var out bytes.Buffer
	if err := run(strings.NewReader("42\n340\n7\n"), &out); err == nil || out.String() != "{\"index\":42,\"bytes\":188}\n" {
		t.Fatalf("did not stop at invalid row: %v %q", err, out.String())
	}
}

func TestVerifiedOnce(t *testing.T) {
	p, err := newPeers()
	if err != nil {
		t.Fatal(err)
	}
	stream := func(line int) *fari.Stream {
		s, err := p.stream(line)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	tx, rx := stream(1), stream(1)
	sender := p.teacher.ID()
	packet, _, err := tx.SignAs(sender, p.key, "teach", []uint16{339}, "")
	if err != nil {
		t.Fatal(err)
	}
	reject := func(s *fari.Stream, author string) {
		t.Helper()
		before := s.Root()
		if _, err := s.Open(author, packet); err == nil || s.Root() != before {
			t.Fatal("unexpected acceptance or history change")
		}
	}
	reject(rx, p.listener.ID())
	reject(stream(2), sender)
	other, err := fari.NewV1("teach-path-1", nex.Hash(vocabulary+"-different"), p.teacher, p.listener)
	if err != nil {
		t.Fatal(err)
	}
	reject(other, sender)
	if _, err := rx.Open(sender, packet); err != nil || tx.Root() != rx.Root() {
		t.Fatalf("valid lesson lost: %v", err)
	}
	reject(rx, sender)
}
