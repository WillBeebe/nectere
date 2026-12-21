package swarm

import (
	"fmt"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
	"github.com/WillBeebe/nexum/v3/nex"
)

type reviewDecisionEvent struct {
	swarmID          string
	effectiveDissent bool
	dissentTriage    *decisions.DissentTriageInput
	dagReflex        *decisions.DAGReflexInput
}

func (m *Manager) snapshotReviewDecisionEventLocked(
	ls *liveSwarm,
	rec *TaskRecord,
	caller string,
	req WitnessReviewRequest,
	revRec ReviewRecord,
	effectiveDissent, isBlockPolicy bool,
	settlement reviewpolicy.Settlement,
) reviewDecisionEvent {
	ev := reviewDecisionEvent{effectiveDissent: effectiveDissent}
	if m == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil {
		return ev
	}
	wantDissent := effectiveDissent && isBlockPolicy
	wantSpecDefect := rec.ReportOutcome == nex.WorkSpecDefect
	if !wantDissent && !wantSpecDefect {
		return ev
	}
	sid := ls.aggregate.SwarmID()
	ev.swarmID = sid
	if wantDissent {
		ev.dissentTriage = &decisions.DissentTriageInput{
			SwarmID:             sid,
			TaskName:            rec.Name,
			DissentPolicy:       rec.DissentPolicy,
			Witness:             caller,
			Worker:              rec.Assignee,
			ReviewSeverity:      string(revRec.ReviewSeverity),
			Assessment:          req.Assessment,
			ChallengeAssessment: strings.TrimSpace(req.ChallengeAssessment),
			ReportSummary:       rec.ReportSummary,
			Generation:          rec.Generation,
		}
	}
	trigger := "witness_dissent"
	switch {
	case wantSpecDefect:
		trigger = "spec_defect_reported"
	case settlement == reviewpolicy.Exhausted:
		trigger = "rework_exhausted"
	}
	downstream := 0
	activeNodes := 0
	tasks := ls.aggregate.Tasks()
	for _, ot := range tasks {
		if ot == nil {
			continue
		}
		if ot.Status == TaskStatusActive {
			activeNodes++
		}
		if ot.Name != rec.Name {
			for _, d := range ot.PendingDeps {
				if d.TaskName == rec.Name {
					downstream++
					break
				}
			}
		}
	}
	snap := ls.snapshotLocked()
	kahnDepth := ComputeDAGTopology(snap, nil).DAGDepth
	maxRework, _ := effectiveReworkBudgetsLocked(ls)
	ev.dagReflex = &decisions.DAGReflexInput{
		RunID:                sid,
		NodeID:               rec.Name,
		NodeName:             rec.Name,
		Agent:                caller,
		SwarmGoal:            ls.aggregate.GoalPurpose(),
		TriggerEvent:         trigger,
		TaskSummary:          rec.Purpose,
		ErrorMessage:         req.Assessment,
		PartialOutput:        rec.ReportSummary,
		Attempt:              int(max(1, rec.Generation)),
		MaxRetries:           maxRework,
		DownstreamCount:      downstream,
		ActiveNodes:          activeNodes,
		TotalNodes:           ls.aggregate.TaskCount(),
		DAGDepth:             ls.depth,
		KahnDepth:            kahnDepth,
		GraphDifficultyPrior: rec.GraphDifficultyPrior,
	}
	_ = fmt.Sprintf // keep fmt available if diagnostics added
	return ev
}

func (m *Manager) dispatchReviewDecisionEvents(events []reviewDecisionEvent) {
	if m == nil || len(events) == 0 {
		return
	}
	hasJev := m.JevRunner() != nil
	for _, ev := range events {
		if ev.swarmID == "" {
			continue
		}
		// jev_hooks already emits correlated dissent_triage and dag_reflex advisories when JevRunner is attached.
		if ev.dissentTriage != nil && !hasJev {
			m.TriggerDissentTriageAsync(ev.swarmID, *ev.dissentTriage)
		}
		if ev.dagReflex != nil && !hasJev {
			m.TriggerDAGReflexAsync(ev.swarmID, *ev.dagReflex)
		}
	}
}
