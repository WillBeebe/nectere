package parallel

import (
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
	rc "github.com/WillBeebe/nectere/v2/cogitamus/reconsider"
)

func TestVoteTable(t *testing.T) {
	names := []string{"", "a", "b", "c"}
	for _, a := range names {
		for _, b := range names {
			for _, c := range names {
				v := Ballot{[3]string{a, b, c}, 3}
				expected, strict := "", ""
				if a == b || a == c {
					expected = a
				} else if b == c {
					expected = b
				}
				if a == b && b == c {
					strict = a
				}
				if v.Winner(false) != expected || v.Winner(true) != strict {
					t.Fatal(v)
				}
				v.Calls = 2
				if v.Winner(true) != "" || a == b && v.Winner(false) != expected || a != b && v.Winner(false) != "" {
					t.Fatal("partial", v)
				}
			}
		}
	}
}
func TestConditionalConcurrentVotes(t *testing.T) {
	pick := rc.Gate{Weights: map[string]float64{"intercept": 8}}
	p := Panel{Original: pick, Experts: rc.Experts{Context: pick, Contrast: map[string]float64{"bias": -9}}}
	names := []string{"pen", "phone"}
	w := []string{"find", "a", "pen"}
	if b := p.Vote(w, names, false, true, true); b.Calls != 0 || b.Winner(false) != "" {
		t.Fatal(b)
	}
	var wg sync.WaitGroup
	for i := range 40 {
		wg.Go(func() {
			b := p.Vote(w, names, true, i%2 == 0, true)
			if b.Calls != 3 || b.Winner(false) != "pen" || b.Winner(true) != "" {
				t.Errorf("tie break: %+v", b)
			}
		})
	}
	wg.Wait()
	p.Experts.Contrast["bias"] = 9
	if b := p.Vote(w, names, true, true, true); b.Calls != 2 || b.Winner(false) != "pen" {
		t.Fatal(b)
	}
	if b := p.Vote([]string{"help"}, names, true, true, true); b.Calls != 2 || b.Winner(false) != "" {
		t.Fatal(b)
	}
	c := lookahead.Catalog{"pen": {Roots: []string{"pen"}, Places: []string{"park"}, Window: 1}}
	l := lookahead.Lanes{Model: &lookahead.Network{}, Width: 24, Workers: 4}
	if r := p.Locate(w, names, false, c, 1, l, true, true); r.Calls != 0 || r.Route.Reads != 0 {
		t.Fatal(r)
	}
	if r := p.Locate(w, names, true, c, 1, l, true, true); r.Item != "pen" || r.Route.Reads != 1 || r.Route.Place != "" {
		t.Fatal(r)
	}
}
func TestCalibration(t *testing.T) {
	a := []Sample{{1, 100, 90, 1000, 1000}, {4, 100, 89, 1200, 300}, {8, 100, 88, 1600, 200}}
	if Calibrate(a) != 4 {
		t.Fatal("one point")
	}
	a[1].Solvable--
	if Calibrate(a) != 0 || Calibrate(nil) != 0 {
		t.Fatal("unmatched data")
	}
}
