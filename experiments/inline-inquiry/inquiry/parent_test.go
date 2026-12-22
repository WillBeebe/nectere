package inquiry

import (
	"slices"
	"testing"
)

type probe struct {
	stop  int
	reads []int
}

func (p *probe) Offer(width int, blind bool) int {
	if !blind && len(p.reads) >= p.stop {
		return 0
	}
	return width
}

func (p *probe) Open(n int) { p.reads = append(p.reads, n) }

func TestSharedBudget(t *testing.T) {
	for _, tc := range []struct {
		mode   Mode
		budget Budget
		want   []int
		rounds int
	}{
		{Single, Budget{24, 9}, []int{3, 3, 3, 3}, 3},
		{Local, Budget{24, 9}, []int{3, 3, 6, 6}, 6},
		{Equal, Budget{24, 9}, []int{3, 3, 6, 6}, 6},
		{Shared, Budget{24, 9}, []int{3, 3, 9, 9}, 7},
		{Shared, Budget{21, 9}, []int{3, 3, 8, 7}, 7},
		{Shared, Budget{60, 6}, []int{3, 3, 6, 6}, 6},
		{Blind, Budget{200, 20}, []int{15, 15, 15, 15}, 9},
	} {
		children := []Child{&probe{stop: 3}, &probe{stop: 3}, &probe{stop: 9}, &probe{stop: 9}}
		u, err := Run(children, tc.budget, tc.mode)
		if err != nil || !slices.Equal(u.PerChild, tc.want) || u.Rounds != tc.rounds {
			t.Fatal(tc, u, err)
		}
		reads, steps := 0, 0
		for i, c := range children {
			count := 0
			for j, k := range c.(*probe).reads {
				if k < 1 || k > 3 || (j < 6 && k != 1) {
					t.Fatal("invalid grant", j, k)
				}
				count += k
				steps++
			}
			if count != u.PerChild[i] {
				t.Fatal("unpaid reads")
			}
			reads += count
		}
		if reads != u.Reads || reads > tc.budget.Reads || steps != u.ChildRounds {
			t.Fatal(tc, u)
		}
	}
}

type invalidOffer struct{ probe }

func (*invalidOffer) Offer(width int, _ bool) int { return width + 1 }

func TestRejectBeforeOpening(t *testing.T) {
	first := &probe{stop: 9}
	for _, tc := range []struct {
		child  Child
		budget Budget
		mode   Mode
	}{
		{&probe{stop: 3}, Budget{5, 9}, Shared},
		{&probe{stop: 3}, Budget{100, 2}, Shared},
		{nil, Budget{6, 3}, Shared},
		{&invalidOffer{}, Budget{6, 3}, Shared},
		{&probe{stop: 3}, Budget{6, 3}, "unknown"},
	} {
		_, err := Run([]Child{first, tc.child}, tc.budget, tc.mode)
		if err == nil || len(first.reads) != 0 {
			t.Fatal("invalid round was admitted", tc)
		}
	}
}
