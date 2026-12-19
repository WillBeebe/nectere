package search

import "testing"

func tinyGame() Game[int, int] {
	return Game[int, int]{
		Inspect: func(n int, static bool) Position[int] {
			p := Position[int]{Score: int32((n*n%17+n)%11 - 5), Forced: n%5 == 3}
			if !static {
				for i := range 3 {
					p.Moves = append(p.Moves, Move[int]{Action: i, Priority: (n + i) % 3, Tactical: (n+i)%2 == 0})
				}
			}
			return p
		},
		After: func(n, i int) int { return n*3 + i },
	}
}

// Deliberately exhaustive oracle. No pruning, move ordering or cached replies.
func oracle(g Game[int, int], n, depth, extra int) (int, int64) {
	p := g.Inspect(n, false)
	if depth+extra == 0 || len(p.Moves) == 0 {
		return -1, int64(p.Score)
	}
	best, action := -infinity, -1
	if depth == 0 && !p.Forced {
		best = int64(p.Score)
	}
	for _, m := range p.Moves {
		if depth == 0 && !p.Forced && !m.Tactical {
			continue
		}
		_, v := oracle(g, g.After(n, m.Action), max(0, depth-1), extra+min(0, depth-1))
		if -v > best {
			best, action = -v, m.Action
		}
	}
	return action, best
}

func TestLookaheadMatchesExhaustive(t *testing.T) {
	g := tinyGame()
	for n := 1; n <= 100; n++ {
		for depth := 1; depth <= 4; depth++ {
			for extra := 0; extra <= 2; extra++ {
				action, score := oracle(g, n, depth, extra)
				for _, reuse := range []bool{false, true} {
					plan := Plan{Depth: depth, Extra: extra, Visits: 1200, ReuseReply: reuse}
					r, err := g.Analyze(n, plan)
					if err != nil || !r.Valid || r.Action != action || r.Score != score || r.Depth != depth || r.Wasted != 0 {
						t.Fatalf("root %d plan %+v got %+v (%v), want %d with score %d", n, plan, r, err, action, score)
					}
				}
			}
		}
	}
}

func TestSearchCap(t *testing.T) {
	g := tinyGame()
	b, err := NewBank(Limits{Total: 8, Turns: 2, Grant: 4, Capacity: 8})
	if err != nil {
		t.Fatal(err)
	}
	p := Plan{Depth: 3, Visits: b.Available()}
	full, err := g.Analyze(1, p)
	if err != nil || full.Valid || full.Used != 4 || full.Wasted != 4 {
		t.Fatal(full, err)
	}
	partial, err := g.Iterate(1, p, nil)
	if err != nil || !partial.Valid || partial.Depth != 1 || partial.Used != 4 || partial.Wasted != 1 {
		t.Fatal(partial, err)
	}
	if err := b.Charge(partial.Used); err != nil || b.Available() != 4 {
		t.Fatal(b, err)
	}
	stop, err := g.Iterate(1, p, func(Result[int]) bool { return false })
	if err != nil || stop.Used != 3 || stop.Action != partial.Action || stop.Score != partial.Score || stop.Wasted != 0 {
		t.Fatal(stop, err)
	}
	empty, err := g.Iterate(1, Plan{Depth: 1}, nil)
	if err != nil || empty.Valid || empty.Used != 0 {
		t.Fatal(empty, err)
	}
	for _, bad := range []Plan{{Depth: 513}, {Depth: 512, Extra: 1}, {Depth: 1, Visits: -1}, {}} {
		if _, err := g.Analyze(1, bad); err == nil {
			t.Fatal("accepted", bad)
		}
	}
}

func TestMandatoryReply(t *testing.T) {
	positions := []Position[int]{
		{Moves: []Move[int]{{Action: 1}, {Action: 2}}},
		{Score: -9, Moves: []Move[int]{{Action: 3}}},
		{Score: -2}, {Score: -4},
	}
	g := Game[int, int]{
		Inspect: func(n int, _ bool) Position[int] { return positions[n] },
		After:   func(_, move int) int { return move },
	}
	for _, one := range []struct {
		forced, tactical bool
		extra, want      int
	}{
		{false, true, 0, 1}, {false, true, 1, 2}, {false, false, 1, 1}, {true, false, 1, 2},
	} {
		positions[1].Forced = one.forced
		positions[1].Moves[0].Tactical = one.tactical
		r, err := g.Analyze(0, Plan{Depth: 1, Extra: one.extra, Visits: 3})
		if err != nil || !r.Valid || r.Action != one.want {
			t.Fatal(one, r, err)
		}
	}
}
