package main

import (
	"encoding/json"
	"fmt"
	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
	"os"
	"reflect"
	"slices"
	"testing"
)

func TestStoredCounts(t *testing.T) {
	var want struct {
		English      string            `json:"english"`
		JSON         string            `json:"json"`
		Measurements map[string]counts `json:"measurements"`
	}
	if err := json.Unmarshal(must(os.ReadFile("results.json")), &want); err != nil {
		t.Fatal(err)
	}
	if want.English != english(rows) || want.JSON != string(must(json.Marshal(rows))) || len(want.Measurements) != 8 {
		t.Fatal("text or count mismatch")
	}
	listener := must(must(nex.NewIdentity()).Public())
	var peers [2]pair
	for i := range peers {
		key := must(nex.NewIdentity())
		peers[i] = pair{key, must(key.Public()), listener}
	}
	for _, mode := range []string{"literal", "json", "english", "packed"} {
		for _, n := range []int{1, 2} {
			key := fmt.Sprintf("%s_%d_frames", mode, 4/n)
			got := measure(peers, mode, n)
			if !reflect.DeepEqual(got, want.Measurements[key]) || got.TokenArray+got.EnvelopeOnly != got.SignedBytes {
				t.Fatalf("measured %s = %+v", key, got)
			}
		}
	}
}

func TestPackedPair(t *testing.T) {
	var all []lesson
	for x := range uint16(8) {
		for y := range uint16(8) {
			for z := range uint16(3) {
				all = append(all, lesson{x, y, z})
			}
		}
	}
	used := map[uint16]bool{}
	for _, a := range all {
		for _, b := range all {
			batch := []lesson{a, b}
			tokens, _ := encode("packed", batch)
			if len(tokens) != 1 || used[tokens[0]] {
				t.Fatal("not injective")
			}
			used[tokens[0]] = true
			verifyPayload("packed", batch, tokens)
		}
	}
	if len(used) != 36864 {
		t.Fatal("unexpected pair count")
	}
}

func TestV1Boundaries(t *testing.T) {
	key := must(nex.NewIdentity())
	p := pair{key, must(key.Public()), must(must(nex.NewIdentity()).Public())}
	tx, rx := p.streams("local-limit", "boundary/v1")
	author := p.teacher.ID()
	if _, _, err := tx.SignAs(author, p.key, "teach", make([]uint16, fari.MaxTokensV1+1), ""); err == nil || tx.Count() != 0 {
		t.Fatal("oversize frame accepted")
	}
	send := func(kind string, tokens []uint16, ref string) fari.Frame {
		packet, sent, err := tx.SignAs(author, p.key, kind, tokens, ref)
		if err != nil {
			t.Fatal(err)
		}
		got := must(rx.Open(author, packet))
		if sent.ID != got.ID || tx.Root() != rx.Root() {
			t.Fatal("inconsistent conversation")
		}
		return got
	}
	full := slices.Repeat([]uint16{65535}, fari.MaxTokensV1)
	tail := ""
	for range fari.MaxStreamTokensV1 / fari.MaxTokensV1 {
		tail = send("part", full, tail).ID
	}
	if _, _, err := tx.SignAs(author, p.key, "end", []uint16{1}, tail); err == nil {
		t.Fatal("oversize assembly accepted")
	}
	end := send("end", nil, tail)
	if len(end.Tokens) != fari.MaxStreamTokensV1 || rx.Pending() {
		t.Fatal("wrong assembly")
	}
	if got := send("teach", []uint16{0}, ""); len(got.Tokens) != 1 {
		t.Fatal("expected a new utterance")
	}
}
