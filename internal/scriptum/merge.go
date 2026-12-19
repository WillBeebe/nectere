package scriptum

import (
	"slices"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	minReplicaCount = 2
	maxReplicaCount = 3
)

// A round pins the cumulative checkpoint counts in plan writer order. Each
// branch starts from the same previous round and can have many local edits.
type round []int

// Cross two concurrent splices expressed in the same coordinates. Translate
// both, because a later edit by either author sees its own earlier edits.
// Inserts at one gap and changes to intersecting bytes need a decision.
func cross(a, b *delta) bool {
	switch {
	case a.start == a.end && b.start == b.end && a.start == b.start:
		return false
	case a.end <= b.start:
		shift := a.added - (a.end - a.start)
		b.start += shift
		b.end += shift
	case b.end <= a.start:
		shift := b.added - (b.end - b.start)
		a.start += shift
		a.end += shift
	default:
		return false
	}
	return true
}

// mergeRound runs only on a fresh reconstruction. First verify each edit in
// the exact view its signer saw. Apply the translated splice to a separate
// candidate, without modifying the signed proposal or any previous replica.
func (d *draft) mergeRound(previous, counts round, streams map[string]*nex.StreamingWorkReport) error {
	n := len(d.plan.Writers)
	if n < minReplicaCount || n > maxReplicaCount || len(counts) != n {
		return ErrMismatch
	}
	if len(previous) == 0 {
		previous = make(round, n)
	} else if len(previous) != n {
		return ErrMismatch
	}
	if slices.Equal(counts, previous) {
		return ErrMismatch
	}
	if len(d.pending) != 0 {
		// The only legal successor of a conflict is a single resolution by
		// the lease holder. Its signed predecessor commits to every proposal.
		want := slices.Clone(previous)
		want[0]++
		if !slices.Equal(counts, want) {
			return ErrConflict
		}
	}
	merged := *d
	var prior []delta
	tips := make([]string, n)
	pending := make(map[string]Edit)
	conflict := false
	for i, end := range counts {
		start := previous[i]
		if end == start {
			continue
		}
		stream := streams[d.plan.Writers[i].ID()]
		if end < start || stream == nil || end > len(stream.Checkpoints) {
			return ErrMismatch
		}
		// The piece slice is immutable. Each splice builds a new one. Only
		// the decision graph is shared, with one distinct chain per author.
		branch := *d
		branch.history = nil
		branch.versions = map[string]int{d.head: 0}
		others := slices.Clone(prior)
		for _, cp := range stream.Checkpoints[start:end] {
			e, err := branch.replayCheckpoint(cp)
			if err != nil {
				return err
			}
			h := branch.history[len(branch.history)-1]
			d.history = append(d.history, h)
			pending[h.decision] = e
			if conflict {
				continue
			}
			for j := range others {
				if !cross(&h, &others[j]) {
					conflict = true
					break
				}
			}
			if conflict || merged.size-len(e.Before)+len(e.After) > maxFileBytes || !merged.matches(h.start, e.Before) {
				conflict = true
				continue
			}
			merged.splice(e, h.start, h.author, h.decision, branch.head)
			prior = append(prior, h)
		}
		tips[i] = branch.head
		d.payload = branch.payload
	}
	d.pending = nil
	if conflict {
		// No partial winner. All proposals remain in the graph, and the
		// integrator sees the last common text plus the entire withheld round.
		d.pending = pending
	} else {
		d.pieces, d.size = merged.pieces, merged.size
	}
	d.head = nex.Hash(struct {
		Domain, Previous string
		Counts           round
		Tips             []string
	}{"nectere/scriptum/round/v1", d.head, counts, tips})
	// Earlier offsets belong to divergent histories, not one linear log.
	d.versions = map[string]int{d.head: len(d.history)}
	return nil
}
