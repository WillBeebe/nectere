package swarm

import (
	"context"
	"maps"
	"slices"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

// PlanReviewFocus points a coordinator to the tasks that cover distinct
// upstream inputs. Review only the returned revision, never a newer graph
// from a concurrent refinement. Failure cannot invalidate a signed plan.
func PlanReviewFocus(ctx context.Context, snap *SwarmSnapshot) []string {
	if snap == nil || snap.Planner != PlannerCogitamus || snap.NexumPlanHead == "" ||
		len(snap.Tasks) < 2 || len(snap.Tasks) > cogitamus.MaxSwarmBranches ||
		!decisions.UseResidentTaper(true) || decisions.CogitamusTaperShadowOnly() {
		return nil
	}
	branches := make([]cogitamus.Branch, 0, len(snap.Tasks))
	// Stable task names are the planner's tie-break across map iterations.
	for _, name := range slices.Sorted(maps.Keys(snap.Tasks)) {
		task := snap.Tasks[name]
		if task == nil || task.Name != name || !task.PlanRegistered {
			return nil
		}
		branches = append(branches, dependencyBranch(task))
	}
	focus, err := cogitamus.ReviewFocus(ctx, branches)
	if err != nil {
		return nil
	}
	if ctx.Err() == nil {
		observeReviewCoverage(snap.NexumPlanHead, branches, focus)
	}
	return focus
}
