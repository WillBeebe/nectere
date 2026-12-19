package search

import (
	"math"
	"os"
	"testing"
)

func checkDecision(t *testing.T, adequate bool, want Verdict, checks ...Interval) {
	t.Helper()
	if got, err := Evaluate(adequate, checks...); err != nil || got != want {
		t.Fatalf("checks %v: got %q (%v), want %q", checks, got, err, want)
	}
}

func TestTransferControls(t *testing.T) {
	type effect struct {
		Bounds Interval `json:"interval_pp"`
	}
	type summary struct {
		Effects, Comparisons map[string]effect
		Planner              struct{ Effects map[string]effect }
	}
	var pool, council, autonomyData map[string]summary
	load(t, "transfer/evidence/results.json", &pool)
	load(t, "transfer/council/results.json", &council)
	load(t, autonomy+"results.json", &autonomyData)
	type branchPanel struct {
		Memory map[string]effect `json:"memory_minus"`
	}
	var branches struct{ Chess, Checkers branchPanel }
	load(t, "transfer/imagination/evidence/results.json", &branches)
	for game, expected := range map[string]Verdict{"chess": Supported, "checkers": Contradicted} {
		checkDecision(t, true, Contradicted, pool[game].Effects["shared40_minus_own10"].Bounds)
		checkDecision(t, true, expected, council[game].Comparisons["trust_minus_solo10"].Bounds)
		e := autonomyData[game].Planner.Effects
		checkDecision(t, true, Supported, e["ask_vs_home"].Bounds, e["ask_vs_trust"].Bounds, e["ask_vs_coin"].Bounds)
		checkDecision(t, true, expected, e["ask_vs_more"].Bounds)
		checkDecision(t, true, Unresolved, e["adapt_vs_lottery"].Bounds)
	}
	for _, panel := range []branchPanel{branches.Chess, branches.Checkers} {
		m := panel.Memory
		checkDecision(t, true, Unresolved, m["base"].Bounds, m["leader"].Bounds, m["runner"].Bounds)
		checkDecision(t, true, Contradicted, m["full"].Bounds)
	}
}

func TestPauseReplication(t *testing.T) {
	type estimate struct{ Bounds Interval }
	var result struct {
		Tests []struct {
			Verdict     Verdict
			Comparisons map[string]struct {
				Inside, Outside     int
				Within, Interaction estimate
			}
		}
		Pooled struct {
			Pause estimate `json:"pause_vs_gate"`
		}
	}
	load(t, gate+"research/discovery/results.json", &result)
	if len(result.Tests) != 2 {
		t.Fatal("need both hypotheses")
	}
	for _, hypothesis := range result.Tests {
		adequate := true
		var checks []Interval
		for _, name := range []string{"schedule", "intervention"} {
			c := hypothesis.Comparisons[name]
			adequate = adequate && min(c.Inside, c.Outside) >= 30
			checks = append(checks, c.Within.Bounds, c.Interaction.Bounds)
		}
		if hypothesis.Verdict != Unresolved {
			t.Fatal("pause finding changed")
		}
		checkDecision(t, adequate, hypothesis.Verdict, checks...)
	}
	checkDecision(t, true, Unresolved, result.Pooled.Pause.Bounds)
}

func TestControlBoundaries(t *testing.T) {
	checkDecision(t, true, Insufficient)
	checkDecision(t, false, Insufficient, Interval{-3, -1})
	checkDecision(t, true, Contradicted, Interval{-3, -1}, Interval{1, 3})
	checkDecision(t, true, Unresolved, Interval{0, 1})
	for _, bounds := range []Interval{{1, 0}, {math.NaN(), 0}, {0, math.Inf(1)}} {
		if _, err := Evaluate(true, bounds); err == nil {
			t.Fatal("accepted", bounds)
		}
	}
	for _, test := range []struct {
		candidate Pairs
		nominate  bool
	}{
		{Pairs{10, 9, 0}, false}, {Pairs{10, 7, 3}, true}, {Pairs{16, 10, 6}, false},
	} {
		if yes, err := test.candidate.Nominate(); err != nil || yes != test.nominate {
			t.Fatal(test, err)
		}
	}
	for _, loss := range []int{20, 21} {
		if yes, err := Adopt(Pairs{4000, 100, 0}, Pairs{4000, 0, loss}); err != nil || yes != (loss == 20) {
			t.Fatal(loss, err)
		}
	}
	if _, err := Adopt(Pairs{3999, 100, 0}, Pairs{4000, 200, 0}); err == nil {
		t.Fatal("accepted undersized panel")
	}
	if _, err := (Pairs{10, 9, 2}).Nominate(); err == nil {
		t.Fatal("accepted inconsistent counts")
	}
	draft := Outcomes{[2]int{120, 120}, [2]int{30, 90}}
	for _, support := range []int{59, 60} {
		l, err := Screen(draft, Outcomes{[2]int{support, support}, [2]int{10, 50}})
		if err != nil || l.Weight != 500000 || l.Retained != (support == 60) {
			t.Fatal(l, err)
		}
	}
	if l, err := Screen(Outcomes{}, draft); err != nil || l != (Lesson{}) {
		t.Fatal(l, err)
	}
	if _, err := Screen(Outcomes{N: [2]int{-1, 1}}, draft); err == nil {
		t.Fatal("accepted negative support")
	}
}

func TestBank(t *testing.T) {
	if _, err := NewBank(Limits{20, 3, 6, 8, 7}); err == nil {
		t.Fatal("reserve unfunded")
	}
	b, err := NewBank(Limits{20, 4, 7, 10, 3})
	if err != nil {
		t.Fatal(err)
	}
	for i, cap := range []int{7, 10, 6, 3} {
		if b.Available() != cap {
			t.Fatal(i, b.Available())
		}
		before := *b
		if b.Charge(cap+1) == nil || b.Charge(-1) == nil || *b != before {
			t.Fatal("invalid charge changed bank")
		}
		if err := b.Charge([]int{1, 10, 6, 3}[i]); err != nil {
			t.Fatal(err)
		}
	}
	if b.Spent() != 20 || b.Available() != 0 || b.Charge(0) == nil {
		t.Fatal("game exceeded limits")
	}
	for turn := 41; turn <= 42; turn++ {
		for _, probe := range []bool{true, false} {
			if awake, err := ChessWake(turn, probe, .2, .2); err != nil || awake != (turn == 42 && probe) {
				t.Fatal(turn, probe, err)
			}
		}
	}
	if _, err := ChessWake(-1, true, .3, .1); err == nil {
		t.Fatal("negative turn")
	}
	if _, err := ChessAdmit(100, 80, math.NaN(), .2, .5); err == nil {
		t.Fatal("invalid forecast")
	}
}

func TestSelectorGuards(t *testing.T) {
	if _, err := ParseSelector([]byte("{}")); err == nil {
		t.Fatal("empty selector accepted")
	}
	source, err := os.ReadFile(study + autonomy + "chess.json")
	if err != nil {
		t.Fatal(err)
	}
	s, err := ParseSelector(source)
	if err != nil {
		t.Fatal(err)
	}
	p := Probe{Legal: 10, Turn: 1}
	if ask, _, err := s.Decide(p); err != nil || ask {
		t.Fatal("consulted without disagreement", err)
	}
	p.Disagree = true
	if _, _, err := s.Decide(p); err == nil {
		t.Fatal("accepted inconsistent probe")
	}
}
