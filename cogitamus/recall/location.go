package recall

// LocationIndex snapshots just the current positions of a bank the caller
// is already authorized to read. Superseded objects and plans are not indexed.
// Refresh the snapshot after any edits or retractions.
type LocationIndex struct{ positions map[string]Position }

// Position retains the current evidence and the number of superseded
// position records. The count does not include plans or attributes.
type Position struct {
	Fact
	Revisions int
}

func (b Bank) Locations() LocationIndex {
	m := make(map[string]Position)
	for _, f := range b.Log {
		if !position(f.Verb) {
			continue
		}
		k := key(f.Subject)
		old, found := m[k]
		count := 0
		if found {
			count = old.Revisions + 1
		}
		m[k] = Position{f, count}
	}
	return LocationIndex{m}
}

// Lookup returns a copy and never falls back to a superseded edge.
func (v LocationIndex) Lookup(subject string) (Position, bool) {
	p, ok := v.positions[key(subject)]
	if !ok || !p.Edge.valid() || p.ID == 0 || (p.From != "" && p.Proof == "") {
		return Position{}, false
	}
	return p, true
}

// Traceable distinguishes transitive location links from proximity.
func (e Edge) Traceable() bool {
	switch e.Verb {
	case "in", "inside", "on", "with", "at":
		return true
	}
	return false
}
