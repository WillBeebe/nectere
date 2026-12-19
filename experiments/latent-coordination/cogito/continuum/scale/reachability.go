package main

import (
	"strings"
)

// Could ANY assignment of word roles reproduce every required literal?
// The raw exact metric allows noncontiguous spans. Each token can be used
// once, and tokens in each slot must retain their order. This oracle never
// feeds the model or makes a preview decision.
func copyPossible(p probe) bool {
	words := tokens(p.Text)
	want := [4]string{p.Subject, p.Object, p.Extra, p.Time}
	// Only anchors and location prepositions undergo canonicalization.
	candidates := [][4]string{want}
	idx := -1
	if p.Op == "relation" {
		idx = 1
	}
	if p.Op == "who" && p.Extra != "" {
		idx = 0
	}
	if p.Op == "locate" {
		idx = 2
	}
	if idx >= 0 {
		for _, value := range []string{"my", "his", "her", "their", "into", "onto", "within", "inside of", "underneath", "to"} {
			alt := want
			alt[idx] = value
			candidates = append(candidates, alt)
		}
	}
	for _, slots := range candidates {
		if !exact(canonical(p.Op, slots), p) {
			continue
		}
		var parts [4][]string
		var goal [4]int
		for k, x := range slots {
			parts[k] = strings.Fields(strings.ToLower(x))
			goal[k] = len(parts[k])
		}
		// Extend at most one field per token, or skip the token.
		states := map[[4]int]bool{{}: true}
		for _, w := range words {
			next := make(map[[4]int]bool, len(states))
			for s := range states {
				next[s] = true
				for k, pos := range s {
					if pos < goal[k] && parts[k][pos] == w {
						advanced := s
						advanced[k]++
						next[advanced] = true
					}
				}
			}
			states = next
		}
		if states[goal] {
			return true
		}
	}
	return false
}

func copyLimits(dir string) {
	report := map[string]map[string]int{}
	for _, path := range []string{"heldout.jsonl", "kokoro.jsonl", "asr.jsonl", "billion/fresh.jsonl"} {
		known, possible := 0, 0
		for _, p := range probes(path) {
			if p.Op == "unknown" {
				continue
			}
			known++
			if copyPossible(p) {
				possible++
			}
		}
		report[path] = map[string]int{"answerable": known, "reachable_if_perfect": possible, "impossible": known - possible}
	}
	save(dir+"/limits.json", report)
}
