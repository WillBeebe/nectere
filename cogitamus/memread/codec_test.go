package memread

import (
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestTokenCodec(t *testing.T) {
	g := fixture()
	g.Version = 0x1234abcd1234efab
	want := Request{Question: "猫", IDs: []string{"B", "a"}, Limit: 2}
	hits := []Hit{{"a", strings.Repeat("X", 65536)}, {"B", "Å"}}
	if got, err := decodeGrant(encodeGrant(g)); err != nil || !reflect.DeepEqual(g, got) {
		t.Fatal("manifest", err)
	}
	// Big-endian length and UTF-8 packing are part of the wire contract.
	encoded := tokens{2, 2, 0, 3, 0xe78c, 0xab00, 0, 2, 0, 1, 0x4200, 0, 1, 0x6100}
	if !slices.Equal(encodeRequest(want), encoded) {
		t.Fatal("request layout changed")
	}
	if got, err := decodeRequest(encoded); err != nil || !reflect.DeepEqual(want, got) {
		t.Fatal("request", err)
	}
	if got, err := decodeHits(encodeHits(hits)); err != nil || !reflect.DeepEqual(hits, got) {
		t.Fatal("reply", err)
	}
	for i := range encoded {
		if _, err := decodeRequest(encoded[:i]); err == nil {
			t.Fatalf("accepted %d request tokens", i)
		}
	}
	for pos, value := range map[int]uint16{0: evidence, 1: 0, 2: 1, 4: 0xff00, 5: 0xab01, 6: 2, 8: 65535} {
		bad := slices.Clone(encoded)
		bad[pos] = value
		if _, err := decodeRequest(bad); err == nil {
			t.Fatalf("accepted malformed request at %d", pos)
		}
	}
	if _, err := decodeHits(append(encodeHits(hits), finished)); err == nil {
		t.Fatal("trailing opcode accepted")
	}
	if _, err := decodeHits(tokens{evidence, 0, 17}); err == nil {
		t.Fatal("oversized result accepted")
	}
	if _, err := decodeGrant(encoded); err == nil {
		t.Fatal("request cannot replace grant")
	}
	if _, err := decodeGrant(append(encodeGrant(g), question)); err == nil {
		t.Fatal("trailing token in grant")
	}
}
