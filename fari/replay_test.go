package fari_test

import (
	"reflect"
	"testing"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

// A restarted host holds only the signed packets it stored. Opening them in
// order on fresh replicas must reproduce the ledger, including an unfinished
// multipart message, and both authors must be able to continue signing.
func TestReplayRebuildsReplicas(t *testing.T) {
	var keys [2]nex.Identity
	var pubs [2]nex.Public
	for i := range keys {
		key, err := nex.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		keys[i] = key
		if pubs[i], err = key.Public(); err != nil {
			t.Fatal(err)
		}
	}
	replicas := func() [2]*fari.Stream {
		var ends [2]*fari.Stream
		for i := range ends {
			s, err := fari.NewV1("call", nex.Hash("bundle"), pubs[0], pubs[1])
			if err != nil {
				t.Fatal(err)
			}
			ends[i] = s
		}
		return ends
	}
	type packet struct {
		sender string
		raw    []byte
	}
	var stored []packet
	var frames []fari.Frame
	send := func(ends [2]*fari.Stream, who int, kind string, tokens []uint16, reply string) fari.Frame {
		t.Helper()
		raw, err := ends[who].Sign(keys[who], kind, tokens, reply)
		if err != nil {
			t.Fatalf("sign %s: %v", kind, err)
		}
		got, err := ends[1-who].Open(pubs[who].ID(), raw)
		if err != nil {
			t.Fatalf("open %s: %v", kind, err)
		}
		stored = append(stored, packet{pubs[who].ID(), append([]byte(nil), raw...)})
		frames = append(frames, got)
		return got
	}

	live := replicas()
	said := send(live, 0, "say", []uint16{1, 2, 3}, "")
	asked := send(live, 1, "which", nil, said.ID)
	send(live, 0, "clarify", []uint16{4}, asked.ID)
	part := send(live, 1, "part", []uint16{5, 6}, "")
	if !live[0].Pending() {
		t.Fatal("expected an unfinished multipart message before the restart")
	}

	restored := replicas()
	for side, s := range restored {
		for i, p := range stored {
			got, err := s.Open(p.sender, p.raw)
			if err != nil {
				t.Fatalf("replica %d replay turn %d: %v", side, i+1, err)
			}
			if !reflect.DeepEqual(got, frames[i]) {
				t.Fatalf("replica %d turn %d diverged: %+v, want %+v", side, i+1, got, frames[i])
			}
		}
		if s.Root() != live[side].Root() || s.Count() != live[side].Count() || s.Pending() != live[side].Pending() {
			t.Fatalf("replica %d: root %s count %d pending %v, want %s %d %v", side,
				s.Root(), s.Count(), s.Pending(), live[side].Root(), live[side].Count(), live[side].Pending())
		}
		if got, ok := s.Read(said.ID); !ok || !reflect.DeepEqual(got, said) {
			t.Fatalf("replica %d lost the first turn", side)
		}
		if _, ok := s.Decision(asked.ID); !ok {
			t.Fatalf("replica %d cannot cite a replayed turn", side)
		}
	}

	// Both authors continue on the restored ledger, closing the open message.
	end := send(restored, 1, "end", []uint16{7}, part.ID)
	if end.Seq != len(stored) || restored[0].Pending() || restored[0].Root() != restored[1].Root() {
		t.Fatalf("restored ledger did not continue: %+v", end)
	}
	reply := send(restored, 0, "say", []uint16{8}, "")
	if reply.Seq != end.Seq+1 || restored[0].Root() != restored[1].Root() {
		t.Fatalf("restored ledger diverged after a new turn: %+v", reply)
	}

	// A replayed packet cannot be opened twice.
	if _, err := restored[0].Open(stored[0].sender, stored[0].raw); err == nil {
		t.Fatal("restored replica accepted a replayed packet")
	}
}
