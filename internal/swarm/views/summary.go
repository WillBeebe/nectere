package views

import "github.com/WillBeebe/nectere/v2/internal/swarm/views/progress"

func BuildSwarmSummaryFromState(st *SwarmSnapshot, depth int) SwarmSummary {
	return progress.BuildSwarmSummaryFromState(st, depth)
}

func BuildSwarmSummaryWithStats(st *SwarmSnapshot, depth int, eff EffectiveTaskStats, pendingAtt int) SwarmSummary {
	return progress.BuildSwarmSummaryWithStats(st, depth, eff, pendingAtt)
}
