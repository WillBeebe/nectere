package cogitamus

import "github.com/WillBeebe/cogitamus/base/deliberation"

// ReviewShadow compares the signed focus with a coverage-only alternative.
// Indices are local to the supplied snapshot. Never pad a partial focus.
func ReviewShadow(branches []Branch, focus []string) (baseline [3]int, result deliberation.Coverage, ok bool) {
	if len(focus) != 3 || len(branches) < 3 || len(branches) > MaxSwarmBranches {
		return
	}
	slots := map[string]int{}
	inputs := map[string]int{}
	sets := make([]deliberation.ReviewSet, len(branches))
	for i, b := range branches {
		if _, dup := slots[b.Name]; dup || b.Name == "" || len(b.Neighbors) > MaxNeighbors {
			return
		}
		slots[b.Name] = i
		for _, name := range b.Neighbors {
			if name == "" {
				return
			}
			j, exists := inputs[name]
			if !exists {
				j = len(inputs)
				inputs[name] = j
			}
			if j >= 192 {
				return
			}
			sets[i][j/64] |= 1 << (j % 64)
		}
	}
	for j, name := range focus {
		i, exists := slots[name]
		if !exists {
			return
		}
		baseline[j] = i
	}
	result, ok = deliberation.ReviewCoverage(sets, baseline)
	return
}
