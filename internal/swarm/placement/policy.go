// Package placement evaluates scheduling facts without owning mutable resources.
package placement

import (
	"sort"
	"strings"

	"github.com/WillBeebe/nectere/internal/swarm/model"
)

type Candidate struct {
	SwarmID, RootID string
	Depth           int
}

// FairOrder returns input indexes, interleaving root trees and rotating the
// starting root. Within a root it preserves depth preference and stable ID order.
func FairOrder(candidates []Candidate, cursor uint64, preferDeep bool) []int {
	groups := make(map[string][]int)
	var roots []string
	for i, c := range candidates {
		root := c.RootID
		if root == "" {
			root = c.SwarmID
		}
		if _, ok := groups[root]; !ok {
			roots = append(roots, root)
		}
		groups[root] = append(groups[root], i)
	}
	sort.Strings(roots)
	for _, root := range roots {
		group := groups[root]
		sort.Slice(group, func(i, j int) bool {
			a, b := candidates[group[i]], candidates[group[j]]
			if a.Depth != b.Depth {
				if preferDeep {
					return a.Depth > b.Depth
				}
				return a.Depth < b.Depth
			}
			return a.SwarmID < b.SwarmID
		})
	}
	out := make([]int, 0, len(candidates))
	if len(roots) == 0 {
		return out
	}
	shift := int(cursor % uint64(len(roots)))
	for round := 0; len(out) < len(candidates); round++ {
		for i := range roots {
			group := groups[roots[(shift+i)%len(roots)]]
			if round < len(group) {
				out = append(out, group[round])
			}
		}
	}
	return out
}

// PressureFacts is a detached admission observation; it does not reserve capacity.
type PressureFacts struct {
	LocalActive, LocalLimit, TreeActive, TreeLimit                         int
	FamilyFrozen, FamilyWaiters, BucketFamilyExhausted, BucketFamilyFrozen bool
	BucketFrozen, BucketDegraded, BucketWaiters                            bool
}

func LocalUnderPressure(f PressureFacts) bool {
	return (f.LocalLimit > 0 && f.LocalActive >= f.LocalLimit) || (f.TreeLimit > 0 && f.TreeActive >= f.TreeLimit) || f.FamilyFrozen || f.FamilyWaiters || f.BucketFamilyExhausted || f.BucketFamilyFrozen || f.BucketFrozen || f.BucketDegraded || f.BucketWaiters
}
func NormalizePolicy(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "local", model.PlacementPolicyLocalOnly:
		return model.PlacementPolicyLocalOnly
	case model.PlacementPolicyPreferMesh:
		return model.PlacementPolicyPreferMesh
	case "mesh", model.PlacementPolicyMeshOnly:
		return model.PlacementPolicyMeshOnly
	default:
		return model.PlacementPolicyAutoResource
	}
}
func ResolvePolicy(requested, swarm, fallback string) string {
	for _, raw := range []string{requested, swarm, fallback} {
		if strings.TrimSpace(raw) != "" {
			return NormalizePolicy(raw)
		}
	}
	return model.PlacementPolicyAutoResource
}
