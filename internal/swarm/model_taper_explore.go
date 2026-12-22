package swarm

import (
	"context"
	"slices"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
)

// Snapshot declared dependency names before doing any inference. The lease
// retains PendingDeps when it pins the resolved handoffs at claim.
func taperBranches(ls *liveSwarm, key taperTaskKey, gen uint64) []cogitamus.Branch {
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	rec := ls.aggregate.Task(key.taskName)
	if rec == nil || rec.Generation != gen {
		return nil
	}
	var branches []cogitamus.Branch
	for _, d := range rec.PendingDeps[:min(len(rec.PendingDeps), cogitamus.MaxSwarmBranches)] {
		up := ls.aggregate.Task(nonEmpty(d.TaskName, d.Input))
		if up == nil || up == rec || slices.ContainsFunc(branches, func(b cogitamus.Branch) bool { return b.Name == up.Name }) {
			continue
		}
		branches = append(branches, dependencyBranch(up))
	}
	return branches
}

func dependencyBranch(up *TaskRecord) cogitamus.Branch {
	branch := cogitamus.Branch{Name: up.Name, Reworked: up.CodeReworkCount > 0}
	for _, other := range up.PendingDeps[:min(len(up.PendingDeps), cogitamus.MaxNeighbors)] {
		name := nonEmpty(other.TaskName, other.Input)
		if name != "" && !slices.Contains(branch.Neighbors, name) {
			branch.Neighbors = append(branch.Neighbors, name)
		}
	}
	return branch
}

func (c *dynamicModelController) exploreTaperDependencies(ctx context.Context, ls *liveSwarm, key taperTaskKey, gen uint64) (bool, error) {
	branches := taperBranches(ls, key, gen)
	if len(branches) == 0 {
		return false, nil
	}
	c.mu.Lock()
	trial := c.trials[key]
	if trial == nil || trial.Generation != gen {
		c.mu.Unlock()
		return false, nil
	}
	prior := trial.GraphMemory // Explore treats this snapshot as immutable.
	c.mu.Unlock()
	memory, rework, err := cogitamus.ExploreSwarm(ctx, branches, prior)
	if err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.trials[key] != trial || trial.Generation != gen {
		return false, nil
	}
	trial.GraphMemory = memory
	return rework, nil
}
