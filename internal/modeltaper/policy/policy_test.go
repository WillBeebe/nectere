package policy

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

func TestLookupOrderCoversFull16LatticeAndMatchesRenderFari(t *testing.T) {
	if len(wildcardMasks) != 16 {
		t.Fatalf("expected 16 wildcard masks, got %d", len(wildcardMasks))
	}
	seenMasks := make(map[uint8]bool, 16)
	for _, m := range wildcardMasks {
		if m >= 16 || seenMasks[m] {
			t.Fatalf("invalid or duplicate wildcard mask %04b", m)
		}
		seenMasks[m] = true
	}

	valid := allowedRuleKeys()
	if len(valid) != 2*180 {
		t.Fatalf("expected 360 allowed keys across 2 directions * 180 cubes, got %d", len(valid))
	}

	// Verify lookupOrder matches RenderFari's (wildcardCount asc, lex key asc)
	// ordering for every single one of the 96 states.
	for _, s := range Cases() {
		order := lookupOrder(s)
		if len(order) != 16 {
			t.Fatalf("state %s produced %d lookup keys, want 16", s.Key(), len(order))
		}
		for i, k := range order {
			if !valid[k] {
				t.Fatalf("lookup key %q missing from allowedRuleKeys", k)
			}
			if i > 0 {
				prev := order[i-1]
				wp, wk := strings.Count(prev, "*"), strings.Count(k, "*")
				if wp > wk || (wp == wk && prev >= k) {
					t.Fatalf("lookupOrder for %s out of RenderFari order: %q before %q", s.Key(), prev, k)
				}
			}
		}
	}
}

func assertExact96Equivalence(t *testing.T, exact, compact map[string]Rule) {
	t.Helper()
	valid := allowedRuleKeys()
	for k, r := range compact {
		if !valid[k] {
			t.Fatalf("CompactRules emitted invalid key %q", k)
		}
		if !r.Valid() {
			t.Fatalf("CompactRules emitted invalid rule for %q: %+v", k, r)
		}
	}
	tp := Taper{Rules: compact}
	for _, s := range Cases() {
		want, ok := exact[s.Key()]
		got := tp.Rule(s)
		if !ok {
			if got != (Rule{}) {
				t.Fatalf("state %s absent in exact but matched %+v in compact", s.Key(), got)
			}
			continue
		}
		if got != want {
			t.Fatalf("state %s mismatch: got %+v, want %+v (compact=%v)", s.Key(), got, want, compact)
		}
	}
}

func TestCompactRulesAll16WildcardPatterns(t *testing.T) {
	base := Rule{Action: ActionKeep, Reason: "default keep"}
	special := Rule{Action: ActionStep, Reason: "matched cube"}
	esc := Rule{Action: ActionEscalate, Reason: "always escalate"}

	// Target concrete coordinate used to construct a single-cube rule for each
	// of the 16 wildcard masks in the 2^4 lattice.
	target := State{
		Direction:    "down",
		Category:     "model_tier",
		ContextBin:   "large",
		CacheState:   "cold",
		RemainingBin: "long",
	}

	for _, mask := range wildcardMasks {
		wantKey := formatRuleKey(target.Direction, target.Category, target.ContextBin, target.CacheState, target.RemainingBin, mask)
		exact := make(map[string]Rule, 96)
		for _, s := range Cases() {
			if s.Direction == "up" {
				exact[s.Key()] = esc
				continue
			}
			match := (mask&0b1000 != 0 || s.Category == target.Category) &&
				(mask&0b0100 != 0 || s.ContextBin == target.ContextBin) &&
				(mask&0b0010 != 0 || s.CacheState == target.CacheState) &&
				(mask&0b0001 != 0 || s.RemainingBin == target.RemainingBin)
			if match {
				exact[s.Key()] = special
			} else {
				exact[s.Key()] = base
			}
		}

		compact := CompactRules(exact)
		assertExact96Equivalence(t, exact, compact)

		if got, ok := compact[wantKey]; !ok || got != special {
			t.Fatalf("mask %04b: expected single cube key %q -> %+v, got map %v", mask, wantKey, special, compact)
		}
		// With full 2^4 lattice + strict specificity override, every single-cube
		// pattern over down + constant up collapses to <= 3 rules total!
		wantMax := 3
		if mask == 0b1111 {
			wantMax = 2
		}
		if len(compact) > wantMax {
			t.Fatalf("mask %04b (%s): got %d rules, want <= %d (%v)", mask, wantKey, len(compact), wantMax, compact)
		}

		// Verify Bundle.Index() and RenderFari() accept the compacted rules.
		src, err := RenderFari("mask test", DefaultParams(), compact, nil)
		if err != nil {
			t.Fatalf("mask %04b RenderFari: %v", mask, err)
		}
		b := Bundle{
			Schema: Schema,
			Tapers: map[string]Taper{
				"test-profile": {
					Aliases: []string{"tp"},
					Digest:  Digest(src),
					Source:  src,
					Rules:   compact,
					Params:  DefaultParams(),
				},
			},
		}
		if _, err := b.Index(); err != nil {
			t.Fatalf("mask %04b Bundle.Index: %v", mask, err)
		}
	}
}

func TestCompactRulesProAndSingleLearnedException(t *testing.T) {
	esc := Rule{Action: ActionEscalate, Reason: "upward"}
	coldStep := Rule{Action: ActionStep, Reason: "cold step"}
	warmShortKeep := Rule{Action: ActionKeep, Reason: "warm short keep"}
	warmJump := Rule{Action: ActionSingleJump, Reason: "warm jump"}
	thinkLongJump := Rule{Action: ActionSingleJump, Reason: "think long jump"}
	thinkKeep := Rule{Action: ActionKeep, Reason: "think keep"}

	exact := make(map[string]Rule, 96)
	for _, s := range Cases() {
		switch {
		case s.Direction == "up":
			exact[s.Key()] = esc
		case s.CacheState == "cold":
			exact[s.Key()] = coldStep
		case s.Category == "model_tier" && s.RemainingBin == "short":
			exact[s.Key()] = warmShortKeep
		case s.Category == "model_tier":
			exact[s.Key()] = warmJump
		case s.Category == "thinking_effort" && s.RemainingBin == "long":
			exact[s.Key()] = thinkLongJump
		default:
			exact[s.Key()] = thinkKeep
		}
	}

	compact := CompactRules(exact)
	assertExact96Equivalence(t, exact, compact)
	// Shared cold rule across both categories collapses to down/*/*/cold/* (6 rules total vs 9 in legacy 6/16).
	if _, ok := compact["down/*/*/cold/*"]; !ok {
		t.Fatalf("expected cross-category cube down/*/*/cold/*, got %v", compact)
	}
	if len(compact) > 6 {
		t.Fatalf("expected <= 6 rules, got %d: %v", len(compact), compact)
	}

	// Mutate a single learned exception cell and verify compact stays tiny (<= 7 rules).
	learned := Rule{Action: ActionKeep, Reason: "learned guardrail"}
	exact["down/model_tier/medium/warm/medium"] = learned
	compact2 := CompactRules(exact)
	assertExact96Equivalence(t, exact, compact2)
	if len(compact2) > 7 {
		t.Fatalf("single learned exception blew up compact rules to %d: %v", len(compact2), compact2)
	}
}

func TestCompactRulesFuzzEquivalenceAndDeterminism(t *testing.T) {
	palette := []Rule{
		{Action: ActionStep, Reason: "step"},
		{Action: ActionSingleJump, Reason: "jump"},
		{Action: ActionPreserveKV, Reason: "preserve"},
		{Action: ActionKeep, Reason: "keep"},
	}
	esc := Rule{Action: ActionEscalate, Reason: "escalate"}
	rng := rand.New(rand.NewPCG(42, 1337))

	for trial := range 60 {
		exact := make(map[string]Rule, 96)
		// Mix structured blocks, checkerboards, and random overrides to exercise
		// prime implicants, dominance reduction, cyclic cores, and override folding.
		nColors := 2 + trial%3
		for _, s := range Cases() {
			if s.Direction == "up" {
				if trial%5 == 0 && s.ContextBin == "xlarge" {
					exact[s.Key()] = Rule{Action: ActionEscalate, Reason: "xlarge escalate"}
				} else {
					exact[s.Key()] = esc
				}
				continue
			}
			switch trial % 4 {
			case 0: // Fully random per state
				exact[s.Key()] = palette[rng.IntN(nColors)]
			case 1: // Sparse exceptions over a default
				if rng.IntN(8) == 0 {
					exact[s.Key()] = palette[1+rng.IntN(nColors-1)]
				} else {
					exact[s.Key()] = palette[0]
				}
			case 2: // Checkerboard / parity across dims (cyclic core stress)
				ci := slices.Index(Categories, s.Category)
				xi := slices.Index(ContextBins, s.ContextBin)
				ki := slices.Index(CacheStates, s.CacheState)
				ri := slices.Index(RemainingBins, s.RemainingBin)
				exact[s.Key()] = palette[(ci+xi+ki+ri)%nColors]
			case 3: // Non-legacy axis dependencies (ctx + rem only)
				if s.ContextBin == "large" || s.RemainingBin == "short" {
					exact[s.Key()] = palette[1]
				} else {
					exact[s.Key()] = palette[0]
				}
			}
		}

		c1 := CompactRules(exact)
		assertExact96Equivalence(t, exact, c1)
		if len(c1) > 96 {
			t.Fatalf("trial %d expanded rules beyond 96: %d", trial, len(c1))
		}
		// Must be deterministic across repeated runs.
		c2 := CompactRules(exact)
		if len(c1) != len(c2) {
			t.Fatalf("trial %d nondeterministic size: %d vs %d", trial, len(c1), len(c2))
		}
		for k, v := range c1 {
			if c2[k] != v {
				t.Fatalf("trial %d nondeterministic rule for %q: %+v vs %+v", trial, k, v, c2[k])
			}
		}
		// Also verify ExpandRules round-trip matches exact 100%.
		expanded := (Taper{Rules: c1}).ExpandRules()
		for k, want := range exact {
			if expanded[k] != want {
				t.Fatalf("trial %d ExpandRules mismatch for %q", trial, k)
			}
		}
	}
}

func TestCompactRulesPartialMapSafety(t *testing.T) {
	exact := map[string]Rule{
		"down/model_tier/small/warm/short":  {Action: ActionKeep, Reason: "r1"},
		"down/model_tier/medium/warm/short": {Action: ActionKeep, Reason: "r1"},
		"up/model_tier/small/cold/long":     {Action: ActionEscalate, Reason: "r2"},
	}
	compact := CompactRules(exact)
	assertExact96Equivalence(t, exact, compact)
	if len(compact) != 3 {
		t.Fatalf("partial map should not fabricate rules for missing states, got %v", compact)
	}
}
