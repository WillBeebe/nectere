package main

import (
	"testing"
	"time"
)

func TestRoutingBoundaries(t *testing.T) {
	sec := int64(time.Second)
	first := row{"test", proposal{scope{"s", "plan", "intent", 1}, sec, 1}, receipt{2 * sec, "rejected", "pin_protected"}}
	next := row{"test", proposal{first.P.Key, 3 * sec, 1}, receipt{4 * sec, "applied", "ok"}}
	run := func(n row) counts { return score([]row{n, first}, false, true) }
	// A recovery is possible even with identical scope. A veto would be wrong.
	if v := run(next); v.Flagged != 1 || v.Applied != 1 {
		t.Fatal(v)
	}
	if score([]row{first, next}, true, true).Flagged != 0 {
		t.Fatal("linear gate bypassed")
	}
	for _, edit := range []func(*proposal){
		func(p *proposal) { p.At = 2 * sec }, func(p *proposal) { p.At = sec + 1 },
		func(p *proposal) { p.At = 33 * sec }, func(p *proposal) { p.Key.Rev++ },
		func(p *proposal) { p.Key.Swarm = "other" }, func(p *proposal) { p.Key.Plan = "other" },
		func(p *proposal) { p.Key.Intent = "other" },
	} {
		n := next
		edit(&n.P)
		if run(n).Flagged != 0 {
			t.Fatal(n)
		}
	}
	later := next
	later.P.At = 5 * sec
	later.R.At = 6 * sec
	if score([]row{first, next, later}, false, true).Flagged != 1 {
		t.Fatal("success should reset history")
	}
	first.R.Reason = "unknown_result"
	if run(next).Routes["reconcile_delivery"] != 1 {
		t.Fatal("missing reconciliation")
	}
}
