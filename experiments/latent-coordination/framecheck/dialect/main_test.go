package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/fari"
)

// Send the low three bits directly. The remaining three guesses are zero.
func fixed() dialect {
	d := dialect{Bundle: strings.Repeat("ab", 32)}
	for w := range 64 {
		d.Words = append(d.Words, index(w%8))
	}
	for w := range 8 {
		d.Answers = append(d.Answers, []index{index(w & 1), index(w >> 1 & 1), index(w >> 2), 0, 0, 0})
	}
	for w := range 16 {
		d.Heldout = append(d.Heldout, index(w))
	}
	return d
}

func TestOpenedAnswers(t *testing.T) {
	d := fixed()
	for _, tc := range []struct{ total, heldout counts }{
		{counts{64, 8, 384, 288}, counts{16, 8, 96, 88}},
		{counts{64, 0, 384, 224}, counts{16, 0, 96, 72}},
	} {
		raw, err := json.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		got, err := check(bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		if got.Protocol != fari.ProtocolV1 || got.Bundle != d.Bundle || got.Frames != 128 ||
			got.Total != tc.total || got.Heldout != tc.heldout {
			t.Fatalf("unexpected scores: %+v", got)
		}
		// Reassign every word to toggle the first answer. Grammar still
		// passes, but semantic accuracy must drop by one bit per world.
		for i := range d.Words {
			d.Words[i] ^= 1
		}
	}
}

func TestRejectMalformedTables(t *testing.T) {
	for _, change := range []func(*dialect){
		func(d *dialect) { d.Bundle = strings.ToUpper(d.Bundle) },
		func(d *dialect) { d.Words = d.Words[:63] },
		func(d *dialect) { d.Words[0] = 8 },
		func(d *dialect) { d.Answers = d.Answers[:7] },
		func(d *dialect) { d.Answers[1] = nil },
		func(d *dialect) { d.Answers[7][5] = 2 },
		func(d *dialect) { d.Heldout[0] = 64 },
		func(d *dialect) { d.Heldout[0] = d.Heldout[1] },
		func(d *dialect) { d.Heldout = d.Heldout[:15] },
	} {
		d := fixed()
		change(&d)
		if err := d.validate(); err == nil {
			t.Fatalf("accepted malformed dialect: %+v", d)
		}
	}
	raw, err := json.Marshal(fixed())
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range []string{string(raw) + "{}", strings.Replace(string(raw), "[0,", "[null,", 1)} {
		if _, err := check(strings.NewReader(input)); err == nil {
			t.Fatal("accepted malformed JSON input")
		}
	}
}
