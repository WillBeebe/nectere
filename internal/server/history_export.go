package server

import (
	"encoding/json"
	"errors"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// History exports are a separate wire contract. Do not embed model or UI
// records here. Adding a field to a local view must never opt it into sync.
func BuildSharedSwarmSummaryJSON(s swarm.SwarmSummary, bbCount int) ([]byte, error) {
	return json.Marshal(map[string]any{
		"swarm_id": s.SwarmID, "title": s.Title, "status": s.Status,
		"parent_swarm_id": s.ParentSwarmID, "parent_task_name": s.ParentTaskName,
		"created_at": s.CreatedAt, "updated_at": s.UpdatedAt, "board_seq": s.BoardSeq,
		"paused": s.Paused, "archived": s.Archived, "depth": s.Depth,
		"member_count": s.MemberCount, "active_members": s.ActiveMembers,
		"task_count": s.TaskCount, "effective_task_count": s.EffectiveTaskCount,
		"accepted_tasks": s.AcceptedTasks, "skipped_tasks": s.SkippedTasks,
		"active_tasks": s.ActiveTasks, "blocked_tasks": s.BlockedTasks, "failed_tasks": s.FailedTasks,
		"task_buckets": s.TaskBuckets, "issue_count": s.IssueCount,
		"open_accords": s.OpenAccords, "total_accords": s.TotalAccords, "blackboard_count": bbCount,
	})
}

// BuildSharedSwarmUISnapshotJSON exports the read-only graph and milestones.
// Keep graph edges, but omit local paths, identities, free-form instructions,
// reports, assessments, ballots and private runtime/experiment telemetry.
func BuildSharedSwarmUISnapshotJSON(m *swarm.Manager, s *swarm.SwarmSnapshot, bbCount int) ([]byte, error) {
	if m == nil || s == nil {
		return nil, errors.New("swarm snapshot unavailable")
	}
	members := make(map[string]any, len(s.Members))
	for name, v := range s.Members {
		if v == nil {
			continue
		}
		members[name] = map[string]any{
			"name": v.Name, "role": v.Role, "agent": v.Agent, "state": v.State,
			"model_label": v.ModelLabel, "model_enum": v.ModelEnum, "model_family": v.ModelFamily,
			"created_at": v.CreatedAt, "last_active_at": v.LastActiveAt,
			"tasks_completed": v.TasksCompleted, "reviews_completed": v.ReviewsCompleted,
		}
	}
	tasks := make(map[string]any, len(s.Tasks))
	for name, t := range s.Tasks {
		if t == nil {
			continue
		}
		deps := make([]map[string]string, 0, len(t.PendingDeps))
		for _, d := range t.PendingDeps {
			deps = append(deps, map[string]string{"task_name": d.TaskName})
		}
		gates := make([]map[string]string, 0, len(t.GateDeps))
		for _, g := range t.GateDeps {
			gates = append(gates, map[string]string{"gate_id": g.GateID})
		}
		reviews := make([]map[string]any, 0, len(t.Reviews))
		for _, r := range t.Reviews {
			reviews = append(reviews, map[string]any{
				"witness": r.Witness, "timestamp": r.Timestamp, "dissent": r.Dissent, "review_severity": r.ReviewSeverity,
			})
		}
		tasks[name] = map[string]any{
			"name": t.Name, "status": t.Status, "assignee": t.Assignee, "generation": t.Generation,
			"task_id": t.TaskID, "cost_tier": t.CostTier, "required_witnesses": t.RequiredWitnesses,
			"pending_deps": deps, "gate_deps": gates, "reviews": reviews,
			"created_at": t.CreatedAt, "updated_at": t.UpdatedAt, "claimed_at": t.ClaimedAt,
			"first_ready_at": t.FirstReadyAt, "reported_at": t.ReportedAt, "phase_entered_at": t.PhaseEnteredAt,
			"child_swarm_ids": t.ChildSwarmIDs, "delegated_child_swarm_id": t.DelegatedChildSwarmID,
			"superseded_by": t.SupersededBy, "bypassed_by_task": t.BypassedByTask, "bypassed_by_gate": t.BypassedByGate,
		}
	}
	accords := make(map[string]any, len(s.Accords))
	for id, a := range s.Accords {
		if a == nil {
			continue
		}
		accords[id] = map[string]any{"gate_id": a.GateID, "phase": a.Phase, "privacy": a.Privacy,
			"created_at": a.CreatedAt, "updated_at": a.UpdatedAt, "derive_from_tasks": a.DeriveFromTasks}
	}
	graph := map[string]any{
		"swarm_id": s.SwarmID, "title": s.Title, "status": s.Status, "created_at": s.CreatedAt, "updated_at": s.UpdatedAt,
		"board_seq": s.BoardSeq, "paused": s.Paused, "archived": s.Archived, "pruned_at": s.PrunedAt,
		"members": members, "tasks": tasks, "task_order": s.TaskOrder, "accords": accords, "accord_order": s.AccordOrder,
	}
	if l := s.Lineage; l != nil {
		graph["lineage"] = map[string]string{
			"parent_swarm_id": l.ParentSwarmID, "parent_task_name": l.ParentTaskName, "root_swarm_id": l.RootSwarmID,
		}
	}
	return json.Marshal(map[string]any{"swarm": graph, "view": "ui", "blackboard_count": bbCount})
}
