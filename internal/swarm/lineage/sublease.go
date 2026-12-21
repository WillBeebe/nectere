package lineage

import (
	"cmp"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
	"github.com/WillBeebe/nexum/v3/nex"
)

func CanonicalSubLeasePaths(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	sanitized, err := workspace.SanitizePathList(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", nex.ErrSubLease, err)
	}
	var out []string
	for _, p := range sanitized {
		c, cErr := nex.CanonicalSubLeasePath(p)
		if cErr != nil {
			return nil, cErr
		}
		if !slices.Contains(out, c) {
			out = append(out, c)
		}
	}
	return out, nil
}

func EffectiveBudgetUnitsForEnvelope(b *model.TreeBudget) uint64 {
	if b == nil {
		return 0
	}
	return cmp.Or(b.OptionalCapTokens, b.MaxTokens, b.OptionalCapUnits, b.MaxWeightedUnits)
}

func DeriveChildSubLeaseContext(parentLease nex.TaskLease, parentWitnessPubIDs, childPathsRaw []string, childBudget model.TreeBudget, childPolicy RecursionPolicy) (*nex.ParentLeaseRef, *nex.AttenuatedEnvelope, error) {
	var validWitnesses []string
	for _, w := range parentWitnessPubIDs {
		w = strings.TrimSpace(w)
		if b, err := hex.DecodeString(w); len(w) == 64 && err == nil && len(b) == 32 && hex.EncodeToString(b) == w && !slices.Contains(validWitnesses, w) {
			validWitnesses = append(validWitnesses, w)
		}
	}
	parentRef, err := nex.DeriveParentLeaseRef(parentLease, validWitnesses)
	if err != nil {
		return nil, nil, err
	}
	childPaths, err := CanonicalSubLeasePaths(childPathsRaw)
	if err != nil {
		return nil, nil, err
	}
	parentEnv := model.CloneNexAttenuatedEnvelope(parentLease.Envelope)
	if len(childPaths) == 0 && parentEnv != nil && len(parentEnv.PathPrefixes) > 0 {
		childPaths = slices.Clone(parentEnv.PathPrefixes)
	}
	childMaxBudget := EffectiveBudgetUnitsForEnvelope(&childBudget)
	if childMaxBudget == 0 && parentEnv != nil && parentEnv.MaxBudgetUnits > 0 {
		childMaxBudget = parentEnv.MaxBudgetUnits
	}
	childMaxDepth := childPolicy.MaxDepth
	if parentEnv != nil && parentEnv.MaxDepth > 0 && (childMaxDepth == 0 || childMaxDepth > parentEnv.MaxDepth) {
		childMaxDepth = parentEnv.MaxDepth
	}
	env, err := nex.NarrowAttenuatedEnvelope(parentEnv, childPaths, childMaxBudget, childMaxDepth)
	if err != nil {
		return nil, nil, err
	}
	return parentRef, env, nil
}

func BuildTaskSubLeaseForClaim(st *SwarmSnapshot, rec *model.TaskRecord) (*nex.ParentLeaseRef, *nex.AttenuatedEnvelope, error) {
	if st == nil || rec == nil {
		return nil, nil, nil
	}
	pol := EffectiveRecursionPolicy(st.Recursion)
	var linePathEnv []string
	var parentRef *nex.ParentLeaseRef
	var env *nex.AttenuatedEnvelope
	hasParent := st.Lineage != nil && st.Lineage.ParentLease != nil
	if st.Lineage != nil {
		linePathEnv = st.Lineage.PathEnvelope
		if hasParent {
			parentRef, env = model.CloneNexParentLeaseRef(st.Lineage.ParentLease), model.CloneNexAttenuatedEnvelope(st.Lineage.SubLeaseEnvelope)
		}
	}
	if env == nil {
		fallback := rec.OwnedPaths
		if len(fallback) == 0 {
			fallback = linePathEnv
		}
		paths, err := CanonicalSubLeasePaths(fallback)
		if err != nil {
			return nil, nil, err
		}
		env = &nex.AttenuatedEnvelope{PathPrefixes: paths, MaxBudgetUnits: EffectiveBudgetUnitsForEnvelope(st.Budget), MaxDepth: pol.MaxDepth}
		if hasParent {
			env.CurrentDepth, env.ParentMaxDepth = max(1, st.Lineage.Depth), pol.MaxDepth
		}
	} else if len(rec.OwnedPaths) > 0 {
		taskPaths, err := CanonicalSubLeasePaths(rec.OwnedPaths)
		if err != nil {
			return nil, nil, err
		}
		if len(env.PathPrefixes) > 0 {
			for _, tp := range taskPaths {
				if !slices.ContainsFunc(env.PathPrefixes, func(ep string) bool { return nex.SubLeasePathContained(tp, ep) }) {
					return nil, nil, fmt.Errorf("%w: task %q owned_path %q escapes child swarm sublease path_prefixes %v",
						nex.ErrSubLease, rec.Name, tp, env.PathPrefixes)
				}
			}
		}
		if len(taskPaths) > 0 {
			env.PathPrefixes = taskPaths
		}
	}
	if err := nex.ValidateAttenuatedEnvelope(env, hasParent); err != nil {
		return nil, nil, err
	}
	return parentRef, env, nil
}
