//go:build google3

package link

import "testing"

func TestNoHandsetFallback(t *testing.T) {
	if m, err := New(); Available || m != nil || err == nil {
		t.Fatal("replication must fail closed without the handset")
	}
	if m, id, err := NewPair("fari"); m != nil || id != "" || err == nil {
		t.Fatal("pair setup must fail closed without the handset")
	}
	if data, err := new(Mesh).Send(t.Context(), 0, 1, []byte("private")); data != nil || err == nil {
		t.Fatal("returned a payload without an authenticated call")
	}
}
