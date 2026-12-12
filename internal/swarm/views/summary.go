package views

import "github.com/WillBeebe/nectere/internal/swarm/views/progress"

func BuildSwarmSummaryFromState(st *SwarmSnapshot, depth int) SwarmSummary {
	return progress.BuildSwarmSummaryFromState(st, depth)
}
