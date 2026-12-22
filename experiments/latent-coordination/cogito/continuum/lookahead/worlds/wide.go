package worlds

import (
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/cogitamus/recall"
)

// Wide embeds the corresponding deep episode in three more independent
// journals. The other groups have had their terminal evidence withdrawn.
// This keeps both difficult distractors and the original abstention rate.
// Use a different seed than deep when sampling unpaired evaluations.
func Wide(seed int64, index int) Episode {
	base := Generate(seed, index, "deep")
	r := rand.New(rand.NewPCG(uint64(seed), 8*uint64(index)+5))
	areas := []string{"north ", "south ", "east ", "west "}
	r.Shuffle(len(areas), func(i, j int) { areas[i], areas[j] = areas[j], areas[i] })
	out := Episode{Kind: base.Kind, Answers: make(map[string][]uint64)}
	type entry struct {
		fact     recall.Fact
		original bool
	}
	var events []entry
	for group, prefix := range areas {
		part := base
		if group != 0 {
			part = Generate(int64(r.Uint64()), index, "deep")
			// A shared tail must be retracted once, including all its old positions.
			removed := make(map[uint64]bool)
			for _, proof := range part.Answers {
				id := proof[len(proof)-1]
				if !removed[id] && !part.Bank.Forget(id) {
					panic("missing distractor endpoint")
				}
				removed[id] = true
			}
		}
		qualify := func(name string) string {
			if name == "" {
				return ""
			}
			if before, ok := strings.CutSuffix(name, " "+part.Kind); ok {
				name = before + " " + out.Kind
			}
			return prefix + name
		}
		for _, root := range part.Roots {
			out.Roots = append(out.Roots, qualify(root))
		}
		for _, place := range part.Places {
			out.Places = append(out.Places, qualify(place))
		}
		for _, f := range part.Bank.Log {
			f.Subject, f.Object = qualify(f.Subject), qualify(f.Object)
			f.Detail, f.From = qualify(f.Detail), qualify(f.From)
			if f.Proof != "" {
				f.Proof = prefix + f.Proof
			}
			events = append(events, entry{f, group == 0})
		}
	}
	r.Shuffle(len(out.Roots), func(i, j int) { out.Roots[i], out.Roots[j] = out.Roots[j], out.Roots[i] })
	r.Shuffle(len(out.Places), func(i, j int) { out.Places[i], out.Places[j] = out.Places[j], out.Places[i] })
	// Break cross-journal timestamp ties without exposing insertion order.
	// Times within each original journal are strictly increasing.
	r.Shuffle(len(events), func(i, j int) { events[i], events[j] = events[j], events[i] })
	slices.SortStableFunc(events, func(a, b entry) int { return int(a.fact.At - b.fact.At) })
	const clock = 1100
	if len(events) > clock {
		panic("wide journal exceeds time window")
	}
	remap := make([]uint64, base.Bank.Next+1)
	var last int64
	for i, entry := range events {
		f := entry.fact
		out.Bank.Next++
		if entry.original {
			remap[f.ID] = out.Bank.Next
		}
		f.ID = out.Bank.Next
		// Preserve age cues while leaving a distinct tick for every later fact.
		f.At = min(max(last+1, f.At), int64(clock-len(events)+i+1))
		last = f.At
		out.Bank.Log = append(out.Bank.Log, f)
	}
	for root, proof := range base.Answers {
		ids := make([]uint64, len(proof))
		for i, id := range proof {
			ids[i] = remap[id]
		}
		out.Answers[areas[0]+root] = ids
	}
	return out
}
