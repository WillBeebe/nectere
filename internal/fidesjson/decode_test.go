package fidesjson

import (
	"strings"
	"testing"
)

func TestDecode(t *testing.T) {
	type checkpoint struct {
		Revision uint64 `json:"revision"`
		Digest   string `json:"digest"`
	}
	var c checkpoint
	if err := Decode([]byte(`{ "digest": "a", "revision": 18446744073709551615 }`), &c); err != nil || c.Revision != ^uint64(0) {
		t.Fatal("valid reordered checkpoint rejected", err)
	}
	for _, invalid := range []string{
		`{"revision":1,"digest":"a","revision":1}`,
		`{"revision":1,"digest":"a","\u0072evision":2}`,
		`{"revision":1,"DIGEST":"a"}`,
		`{"revision":0}`,
		`{"revision":0,"digest":null}`,
		`{"revision":0,"digest":"a","extra":false}`,
		`{"revision":0,"digest":"a"} []`,
		`{"revision":0,"digest":"` + string([]byte{0xff}) + `"}`,
		strings.Repeat("[", 65) + strings.Repeat("]", 65),
	} {
		if Decode([]byte(invalid), new(checkpoint)) == nil {
			t.Fatalf("accepted %q", invalid)
		}
	}
}
