package main

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

const example = `[[7,0,1,3,1,0],[2,0,0,0,1,1],[4,1,1,6,1,0],[1,0,1,5,0,0]]`

func TestTransfer(t *testing.T) {
	raw := `{"lessons":[` + example + "," + strings.Replace(example, "7,0,1", "7,1.0,0.0", 1) + "]}"
	var input request
	if err := json.Unmarshal([]byte(raw), &input); err != nil {
		t.Fatal(err)
	}
	out, err := check(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if out.Verified != 8 || !reflect.DeepEqual(out.Lessons, input.Lessons) {
		t.Fatalf("unexpected decoded lessons %+v", out)
	}
}

func TestRejectMalformed(t *testing.T) {
	prefix := `{"lessons":[` + example + ","
	for _, alteration := range []string{"7,1", "7,0,1,0", "3,0,1", "8,0,1", "7,2,1", "7,0,2", "7,-1,1", "7,0,null", "7,0.5,1"} {
		raw := prefix + strings.Replace(example, "7,0,1", alteration, 1) + "]}"
		if out, err := check(strings.NewReader(raw)); err == nil || out.Verified != 0 || out.Lessons != nil {
			t.Fatalf("accepted malformed batch %s", raw)
		}
	}
	for _, raw := range []string{`{"lessons":[]}`, `{"lessons":[[]]}`, `{"lessons":[` + example + `],"answer":1}`, `{"lessons":[` + example + `]}{}`} {
		if _, err := check(strings.NewReader(raw)); err == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
}

func TestLessonBinding(t *testing.T) {
	var keys [2]nex.Identity
	var pubs [2]nex.Public
	var err error
	for i := range keys {
		keys[i], err = nex.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		pubs[i], err = keys[i].Public()
		if err != nil {
			t.Fatal(err)
		}
	}
	stream := func(bundle string) *fari.Stream {
		t.Helper()
		s, err := fari.NewV1("one", nex.Hash(bundle), pubs[0], pubs[1])
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	tx, rx := stream(vocabulary), stream(vocabulary)
	packet, err := tx.Sign(keys[0], "teach", []uint16{508, 511, 522, 504, 512, 521}, "")
	if err != nil {
		t.Fatal(err)
	}
	author := pubs[0].ID()
	if _, err := stream(vocabulary+"-other").Open(author, packet); err == nil {
		t.Fatal("wrong vocabulary accepted")
	}
	altered := bytes.Replace(packet, []byte("[508,511,522,"), []byte("[508,511,521,"), 1)
	if _, err := rx.Open(author, altered); err == nil {
		t.Fatal("changed result accepted")
	}
	if _, err := rx.Open(author, packet); err != nil || rx.Root() != tx.Root() {
		t.Fatal("valid frame failed", err)
	}
	if _, err := rx.Open(author, packet); err == nil {
		t.Fatal("replay accepted")
	}
}
