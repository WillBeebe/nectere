package dispatchtrack

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"
)

const LearningWindow = 30 * 24 * time.Hour

// Proposals returns new review items for families with three or more failed
// attempts during LearningWindow. The weekly ID uses the most recent failure,
// so a quiet week cannot generate a new proposal from unchanged evidence.
func Proposals(failures []Failure, existing []Proposal, now time.Time) []Proposal {
	seen := make(map[string]bool, len(existing))
	for _, p := range existing {
		seen[p.ID] = true
	}
	// The durable failure index stores timestamps in whole seconds.
	cutoff := now.Add(-LearningWindow).Unix()
	groups := make(map[string][]Failure)
	used := make(map[string]bool)
	for _, f := range failures {
		if f.At.Unix() < cutoff || used[f.ID] {
			continue
		}
		used[f.ID] = true
		groups[f.Family] = append(groups[f.Family], f)
	}
	var out []Proposal
	for family, fs := range groups {
		if len(fs) < 3 {
			continue
		}
		sort.Slice(fs, func(i, j int) bool {
			if fs[i].At.Unix() == fs[j].At.Unix() {
				return fs[i].ID < fs[j].ID
			}
			return fs[i].At.Unix() < fs[j].At.Unix()
		})
		id := ID(family, fmt.Sprint(fs[len(fs)-1].At.Unix()/(7*86400)))
		if seen[id] {
			continue
		}
		var b strings.Builder
		for _, f := range fs[max(0, len(fs)-6):] {
			evidence := f.Evidence
			if len(evidence) > 500 {
				evidence = evidence[:500] + "…"
			}
			fmt.Fprintf(&b, "- dispatch=%s failure=%s at=%s evidence=%s\n", f.WorkID, f.Reason, f.At.Format(time.RFC3339), evidence)
		}
		out = append(out, Proposal{
			ID: id, Family: family, Created: now, Evidence: b.String(),
			Body: fmt.Sprintf("Review recurring failure family %s (%d failed attempts in 30 days). Reproduce the observed failure with a deterministic test; propose a bounded fix or runbook clarification; validate with the same completion/recovery check. These observations may have different root causes. No new allowlist, budget, deployment or external action is authorized.", family, len(fs)),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// NewSnapshot returns unresolved work in deadline order and the twenty most
// recent proposals. Escalated work remains visible until resolved.
func NewSnapshot(works []Work, proposals []Proposal) Snapshot {
	var open []Work
	for _, w := range works {
		if w.Status != "done" && w.Status != "recovered" {
			open = append(open, w)
		}
	}
	sort.Slice(open, func(i, j int) bool { return open[i].Deadline.Before(open[j].Deadline) })
	ps := slices.Clone(proposals)
	sort.Slice(ps, func(i, j int) bool { return ps[i].Created.After(ps[j].Created) })
	return Snapshot{Open: open, Proposals: ps[:min(20, len(ps))]}
}
