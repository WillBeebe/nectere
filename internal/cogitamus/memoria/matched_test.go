package memoria

import "testing"

func TestMatchedEvidence(t *testing.T) {
	sample := func(group string, cell int, registry string) *Reader {
		r := &Reader{bank: snapshot{Group: group, Counts: make([]int, 27), Registry: registry, Writers: 1}}
		r.bank.Counts[cell] = 12
		return r
	}
	a := sample("base", 0, "one")
	if err := a.Matched(sample("probe", 2, "one")); err != nil {
		t.Fatal(err)
	}
	for _, b := range []*Reader{nil, {}, a, sample("probe", 0, "other"), sample("probe", 3, "one")} {
		if a.Matched(b) == nil {
			t.Fatal("unmatched evidence accepted")
		}
	}
}
