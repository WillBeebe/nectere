package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

const example = `{"id":0,"lessons":[[0,0,0],[7,7,2],[3,2,1],[4,6,2]]}`

func TestReplayJSONL(t *testing.T) {
	// Repeated IDs are legal. The row ordinal also binds the circuit.
	largeID := strings.Replace(example, `"id":0`, `"id":9007199254740993`, 1)
	input := example + "\n" + strings.Replace(example, "3,2,1", "1,2,0", 1) + "\n" + largeID
	var output bytes.Buffer
	if err := run(strings.NewReader(input), &output); err != nil {
		t.Fatal(err)
	}
	if output.String() != input+"\n" {
		t.Fatalf("wrong verified rows or metadata in output: %q", output.String())
	}
}

func TestRejectInvalidRows(t *testing.T) {
	for _, field := range []string{"0,0", "0,0,0,0", "8,0,0", "0,8,0", "0,0,3", "0,0,null", "-1,0,0", "0,1.5,0", `"0",0,0`} {
		if _, err := parse([]byte(strings.Replace(example, "0,0,0", field, 1))); err == nil {
			t.Fatalf("accepted invalid example %q", field)
		}
	}
	for _, replacement := range []string{"", `"id":null,`, `"id":"0",`, `"id":0.0,`, `"id":1,"id":2,`, `"id":1,"guess":2,`} {
		if _, err := parse([]byte(strings.Replace(example, `"id":0,`, replacement, 1))); err == nil {
			t.Fatalf("accepted incorrect fields %q", replacement)
		}
	}
	for _, raw := range []string{
		"", "[]", "{}", example + "{}", strings.TrimSuffix(example, "}"),
		strings.Replace(example, ",[4,6,2]", "", 1),
		strings.Replace(example, ",[4,6,2]", ",[4,6,2],[0,0,0]", 1),
		strings.Replace(example, `"lessons":`, `"lessons":[[],[],[],[]],"lessons":`, 1),
	} {
		var out bytes.Buffer
		if err := run(strings.NewReader(raw), &out); err == nil || out.Len() != 0 {
			t.Fatalf("bad row leaked output or succeeded: %q", raw)
		}
	}
}

func TestFailureStopsAtFirstUnverifiedRow(t *testing.T) {
	var out bytes.Buffer
	err := run(strings.NewReader(example+"\nnull\n"+example), &out)
	if err == nil || !strings.Contains(err.Error(), "row 2") || out.String() != example+"\n" {
		t.Fatalf("err=%v output=%s", err, out.String())
	}
}

func TestSeparateTeachersAndCalls(t *testing.T) {
	p, err := newPeers()
	if err != nil {
		t.Fatal(err)
	}
	stream := func(line, slot int) *fari.Stream {
		t.Helper()
		s, err := p.stream(line, "7", slot)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	tx, rx := stream(1, 0), stream(1, 0)
	teacher := p.teachers[0].ID()
	payload := []uint16{7, 4, 1}
	packet, err := tx.Sign(p.keys[0], "teach", payload, "")
	if err != nil {
		t.Fatal(err)
	}
	checkReject := func(receiver *fari.Stream, sender string, b []byte) {
		t.Helper()
		before := receiver.Root()
		if _, err := receiver.Open(sender, b); err == nil || before != receiver.Root() {
			t.Fatal("invalid lesson accepted or affected recipient history")
		}
	}
	checkReject(stream(1, 1), p.teachers[1].ID(), packet)
	checkReject(stream(2, 0), teacher, packet)
	wrong, err := fari.NewV1("cogitamus-1-7-0", nex.Hash(vocabulary+"-changed"), p.teachers[0], p.listener)
	if err != nil {
		t.Fatal(err)
	}
	checkReject(wrong, teacher, packet)
	changed := bytes.Replace(packet, []byte("[7,4,1]"), []byte("[7,4,2]"), 1)
	if bytes.Equal(changed, packet) {
		t.Fatal("test did not change label")
	}
	checkReject(rx, teacher, changed)
	checkReject(rx, p.teachers[1].ID(), packet)
	if _, err := rx.Open(teacher, packet); err != nil || tx.Root() != rx.Root() {
		t.Fatal("valid frame lost after rejection", err)
	}
	checkReject(rx, teacher, packet)
}
