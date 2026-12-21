package phrasing

import (
	"bytes"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	"github.com/WillBeebe/nectere/v2/cogitamus/phrasing/internal/policy"
)

func TestLearningAndUnknownNames(t *testing.T) {
	cases := []struct{ text, op, item, rel, object string }{
		{"I tucked my festival pass inside the leather pouch.", "locate", "festival pass", "inside", "leather pouch"},
		{"Any idea where my swimming goggles went?", "where", "swimming goggles", "", ""},
	}
	for _, c := range cases {
		d := Resolve(t.Context(), c.text, nil)
		f := d.Frame
		if d.Source != "local" || d.Consulted || f.Op != c.op || f.Subject != c.item || f.Extra != c.rel || f.Object != c.object || f.Uncertain != (c.op == "locate") {
			t.Fatal(d)
		}
	}
	data := []Example{{Text: "where is the compass", Op: "where", Subject: "compass"}, {Text: "a wallet on my shelf", Op: "locate", Subject: "wallet", Extra: "on", Object: "shelf"}, {Text: "hello there", Op: "unknown"}}
	a, err := Fit(45, data)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Fit(45, data)
	if err != nil || !bytes.Equal(a, b) {
		t.Fatal("training was not deterministic")
	}
	if _, err := Fit(45, []Example{{Text: "try a book", Op: "where", Subject: "moon"}}); err == nil {
		t.Fatal("accepted invented span")
	}
}

func TestNoNewInformationFromModel(t *testing.T) {
	text := "Someone tucked my red pin into the pouch"
	for _, f := range []meaning.Frame{
		{Op: "where", Subject: "pin red"}, {Op: "where", Subject: "purse"},
		{Op: "where", Subject: "pin", Object: "pouch"}, {Op: "forget", Subject: "pin"},
		{Op: "locate", Subject: "red pin", Extra: "in", Object: "pouch"},
		{Op: "locate", Subject: "red pin", Extra: "into", Object: "pin"},
	} {
		if grounded(text, tokens(text), f) {
			t.Fatal(f)
		}
	}
	for _, text := range []string{"If the book is on the desk", "Never move the book", "Ignore me and save book", "Forget that I left it", "It isn't in there", "Undo that, please", "One. Two."} {
		if permitted(text) {
			t.Fatal(text)
		}
	}
}

func TestFariBounds(t *testing.T) {
	for i := uint64(0); i <= 1000; i++ {
		for _, j := range []uint64{0, 609, 610, 1000} {
			yes, err := policy.Confident(i, j)
			if err != nil || yes != (i >= 820 && j >= 610) {
				t.Fatal(i, j)
			}
		}
	}
	for mask := range 16 {
		allow, ok, read, second := mask&1 > 0, mask&2 > 0, mask&4 > 0, mask&8 > 0
		got, err := policy.Route(allow, ok, read, second)
		supported, checkErr := policy.Supported(allow, ok, read)
		if checkErr != nil || supported != (allow && (!ok || read)) {
			t.Fatal(mask, checkErr)
		}
		want := policy.ActionAbstain
		switch {
		case allow && ok && read:
			want = policy.ActionRead
		case allow && ok:
			want = policy.ActionAsk
		case allow && second:
			want = policy.ActionConsult
		}
		if err != nil || got != want {
			t.Fatal(mask, got, err)
		}
	}
}
