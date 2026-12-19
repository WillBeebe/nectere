package recall

import (
	"strings"
	"testing"
)

func FuzzCanonicalName(f *testing.F) {
	for _, v := range []string{"lower case 123", "a b", "a  b", " a", "a ", "x\ty", "X’Y", "Hall 2", "o'brien", "é", "a\u00a0b", "", string([]byte{0xff})} {
		f.Add(v)
	}
	f.Fuzz(func(t *testing.T, s string) {
		before := strings.Join(strings.Fields(strings.ToLower(strings.ReplaceAll(s, "’", "'"))), " ")
		if got := CanonicalName(s); got != before {
			t.Fatalf("%q became %q, expected %q", s, got, before)
		}
	})
}
