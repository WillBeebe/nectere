package swarm

import (
	"context"
	"os"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Every task revision is signed with the coordinator key, even when a planner
// or an automated reviewer requested it. Tag only server-generated request
// IDs at the authorized call sites. The first immutable revision is the draft,
// including its exact assignment hashes and edges, even across a restart.
const (
	plannerDraftPrefix       = "cg-v1-draft-"
	plannerConstrainedPrefix = "cg-v1-limits-"
	plannerEditPrefix        = "cg-v1-edit-"
)

type plannerDraft struct {
	prefix, outcome string
}

func (ls *liveSwarm) plannerEditPrefix(caller string) string {
	if caller == RoleCoordinator && ls.aggregate.Planner() == PlannerCogitamus {
		return plannerEditPrefix
	}
	return ""
}

func plannerRequestID(prefix, request string) string {
	if prefix == "" {
		return request
	}
	return prefix + nex.Hash(request)[:32]
}

func (m *Manager) plannerLearningMode(ctx DecisionTrafficContext) string {
	mode, set := os.LookupEnv("NECTERE_COGITAMUS_LEARNING")
	if !set {
		mode = "1"
	}
	if (mode != "1" && mode != "shadow") || m.plannerLessons == nil ||
		isBenchmarkJevEnv() || isBenchmarkSoakTitle(ctx.Title) || isNonLiveDecisionSource(m.resolveDecisionTrafficSource(ctx)) {
		return ""
	}
	return mode
}

// A missing workspace is common for clients without a workspace hook.
// Do not turn that absence into one shared bucket across all projects.
func plannerScope(uris []string, coordinator string) []string {
	var keys []string
	for _, uri := range uris {
		if uri = strings.TrimSpace(uri); uri != "" && uri != "." && uri != "file://" {
			keys = append(keys, "workspace:"+uri)
		}
	}
	if len(keys) == 0 {
		return []string{"conversation:" + coordinator}
	}
	return keys
}

func (m *Manager) initialPlannerDraft(req InitSwarmRequest) ([]cogitamus.PlanTask, plannerDraft, error) {
	mode := m.plannerLearningMode(DecisionTrafficContext{RunID: req.CoordinatorConvID, Title: req.Title, GoalPurpose: req.GoalPurpose})
	if req.RefinePlan {
		budget := m.DAGComputeBudget(context.Background())
		tasks, err := cogitamus.PlanWithComputeBudget(req.GoalPurpose, req.Constraints, budget.TargetParallelism)
		return tasks, plannerDraft{}, err
	}
	if mode == "" || req.CoordinatorPeer != "" || req.ParentSwarmID != "" || req.ParentTaskName != "" {
		tasks, err := cogitamus.PlanWithConstraints(req.GoalPurpose, req.Constraints)
		return tasks, plannerDraft{}, err
	}
	draft := plannerDraft{prefix: plannerDraftPrefix, outcome: "observed"}
	if strings.TrimSpace(req.Constraints) != "" {
		draft.prefix = plannerConstrainedPrefix
	}
	examples, err := m.plannerLessons.Examples()
	if err != nil {
		telemetry.Default().GraphLaunch.ObservePlannerEvent("error")
		examples = nil
	}
	tasks, decision, err := cogitamus.PlanWithLessons(req.GoalPurpose, req.Constraints, plannerScope(req.WorkspaceURIs, req.CoordinatorConvID), examples)
	switch decision {
	case cogitamus.Applied:
		draft.outcome = "used"
		if mode == "shadow" {
			draft.outcome = "offered"
			tasks, err = cogitamus.PlanWithConstraints(req.GoalPurpose, req.Constraints)
		}
	case cogitamus.Abstain:
		draft.outcome = "abstained"
	}
	return tasks, draft, err
}

// Called once, after durable coordinator completion, outside swarm locks.
// Learning is advisory and failures must never change the finish result.
func (m *Manager) observePlannerCompletion(s *SwarmSnapshot) {
	if m.plannerLearningMode(DecisionTrafficContext{RunID: s.CoordinatorConvID, SwarmID: s.SwarmID, Title: s.Title, GoalPurpose: s.GoalPurpose}) == "" {
		return
	}
	metrics := &telemetry.Default().GraphLaunch
	if s.Status != SwarmStatusCompleted || s.Planner != PlannerCogitamus || s.RefinePlan || s.SteeringEpoch != 0 || s.Members[RoleCoordinator] == nil ||
		(s.Lineage != nil && (s.Lineage.ParentSwarmID != "" || s.Lineage.RemoteParentPeer != "" || s.Lineage.Depth != 0)) {
		metrics.ObservePlannerEvent("excluded")
		return
	}
	for _, member := range s.Members {
		if member != nil && member.ComlinkPeer != "" {
			metrics.ObservePlannerEvent("excluded")
			return
		}
	}
	var plan nex.GoalPlan
	proofs, err := m.verifySwarmProofs(s.SwarmID, false, &plan)
	if err != nil || !proofs.AllVerified || !proofs.GoalPlanVerified || proofs.PlanHead != s.NexumPlanHead ||
		proofs.GoalID != s.NexumGoalID || plan.Spec.Purpose != s.GoalPurpose || plan.Spec.ConstraintsHash != nex.Hash(s.Constraints) {
		metrics.ObservePlannerEvent("invalid")
		return
	}
	before, after, constraints, transfer := plannerGraphs(s, plan)
	if len(before) == 0 || len(after) == 0 {
		metrics.ObservePlannerEvent("excluded")
		return
	}
	diff := comparePlannerGraphs(before, after)
	metrics.ObservePlannerComparison(diff)
	if diff.TasksChanged+diff.TasksAdded+diff.TasksRemoved+diff.EdgesRemoved+diff.EdgesAdded == 0 {
		return // accepting our own suggestion is not a new correction
	}
	if !transfer {
		metrics.ObservePlannerEvent("excluded")
		return
	}
	lesson, ok := cogitamus.MakeLesson(s.SwarmID, s.GoalPurpose, constraints, plannerScope(s.WorkspaceURIs, s.CoordinatorConvID), before, after)
	if !ok {
		metrics.ObservePlannerEvent("excluded")
		return
	}
	saved, err := m.plannerLessons.Save(lesson)
	switch {
	case err != nil:
		metrics.ObservePlannerEvent("error")
	case saved:
		metrics.ObservePlannerEvent("stored")
	default:
		metrics.ObservePlannerEvent("duplicate")
	}
}

// Read only from an already verified GoalPlan. The original and current task
// IDs can differ after surgery. Walk signed revision order for each graph so
// a late-added prerequisite always precedes its re-anchored consumer.
func plannerGraphs(s *SwarmSnapshot, plan nex.GoalPlan) (before, after []cogitamus.PlanTask, constraints string, transfer bool) {
	if len(plan.Revisions) == 0 || len(s.TaskOrder) != len(s.Tasks) {
		return nil, nil, "", false
	}
	first := plan.Revisions[0].Revision
	switch {
	case strings.HasPrefix(first.RequestID, plannerConstrainedPrefix):
		constraints = s.Constraints
	case !strings.HasPrefix(first.RequestID, plannerDraftPrefix):
		return nil, nil, "", false
	}
	transfer = true
	coord := s.Members[RoleCoordinator].PublicID
	current := make(map[string]*TaskRecord, len(s.Tasks))
	for _, name := range s.TaskOrder {
		t := s.Tasks[name]
		if t == nil || t.Name != name || !t.PlanRegistered || t.TaskID == "" || current[t.TaskID] != nil {
			return nil, nil, "", false
		}
		switch t.Status {
		case TaskStatusAccepted:
			if t.Outcome != nex.TaskAccepted || t.Result == nil || t.Result.Outcome != nex.TaskAccepted ||
				t.Result.Lease.TaskID != t.TaskID || t.Result.Lease.GoalID != s.NexumGoalID || t.ResultHash != nex.Hash(*t.Result) {
				return nil, nil, "", false
			}
		case TaskStatusSkipped, TaskStatusSuperseded:
			r := t.LifecycleReceipt
			if r == nil || r.Actor != RoleCoordinator || r.AuthorityPubID != coord || r.TaskID != t.TaskID || r.ToStatus != t.Status {
				return nil, nil, "", false
			}
		default:
			return nil, nil, "", false
		}
		if !t.ReadOnly || len(t.OwnedPaths)+len(t.ReadPaths)+len(t.GateDeps)+len(t.ChildSwarmIDs) > 0 ||
			t.DelegatedChildSwarmID != "" || t.HeavyCompute || t.SpeculativeGroup != "" || taskMethod(t).slot != "" {
			transfer = false
		}
		current[t.TaskID] = t
	}
	originalNames := make(map[string]string, len(first.Tasks))
	finalNames := make(map[string]string, len(current))
	for i, signed := range plan.Revisions {
		r := signed.Revision
		if r.Planner != coord || (i != 0 && !strings.HasPrefix(r.RequestID, plannerEditPrefix)) {
			return nil, nil, "", false
		}
		for _, spec := range r.Tasks {
			id := spec.ID()
			if i == 0 {
				name, ok := strings.CutPrefix(spec.Nonce, "task-")
				deps, valid := plannerDeps(spec, originalNames)
				if !ok || !valid || s.Tasks[name] == nil {
					return nil, nil, "", false
				}
				before = append(before, cogitamus.PlanTask{Name: name, Purpose: spec.SpecificationHash, Acceptance: spec.AcceptanceHash, DependsOn: deps})
				originalNames[id] = name
			}
			t := current[id]
			if t == nil {
				continue
			}
			delete(current, id)
			if t.Status != TaskStatusAccepted {
				continue
			}
			deps, valid := plannerDeps(spec, finalNames)
			if !valid || spec.Nonce != taskNonce(t) || spec.SpecificationHash != nex.Hash(t.Purpose) || spec.AcceptanceHash != taskAcceptanceHash(t) {
				return nil, nil, "", false
			}
			after = append(after, cogitamus.PlanTask{Name: t.Name, Purpose: t.Purpose, Acceptance: t.AcceptanceCriteria, DependsOn: deps})
			finalNames[id] = t.Name
		}
	}
	if len(current) != 0 {
		return nil, nil, "", false
	}
	return before, after, constraints, transfer
}

func plannerDeps(t nex.TaskSpec, names map[string]string) ([]string, bool) {
	var deps []string
	for _, d := range t.PlannedDependencies {
		if names[d.TaskID] == "" || d.Outcome != nex.TaskAccepted {
			return nil, false
		}
		deps = append(deps, names[d.TaskID])
	}
	for _, d := range t.Dependencies {
		if names[d.TaskID] == "" || d.Outcome != nex.TaskAccepted {
			return nil, false
		}
		deps = append(deps, names[d.TaskID])
	}
	return deps, true
}

// Assignment survival is independent of edge survival. Re-anchoring a task
// changes its signed ID even if the only change was an upstream assignment.
func comparePlannerGraphs(before, after []cogitamus.PlanTask) telemetry.PlannerComparison {
	var diff telemetry.PlannerComparison
	old := make(map[string]cogitamus.PlanTask, len(before))
	type edge struct{ from, to string }
	edges := map[edge]bool{}
	for _, task := range before {
		old[task.Name] = task
		for _, dep := range task.DependsOn {
			edges[edge{dep, task.Name}] = true
		}
	}
	seen := map[edge]bool{}
	for _, task := range after {
		prior, exists := old[task.Name]
		switch {
		case !exists:
			diff.TasksAdded++
			diff.AddedRoles = append(diff.AddedRoles, cogitamus.LessonRole(task.Purpose))
		case prior.Purpose != cogitamus.TaskFingerprint(task.Purpose) || prior.Acceptance != cogitamus.TaskFingerprint(task.Acceptance):
			diff.TasksChanged++
		default:
			diff.TasksKept++
		}
		delete(old, task.Name)
		for _, dep := range task.DependsOn {
			e := edge{dep, task.Name}
			if seen[e] {
				continue
			}
			seen[e] = true
			if edges[e] {
				diff.EdgesKept++
				delete(edges, e)
			} else {
				diff.EdgesAdded++
			}
		}
	}
	diff.TasksRemoved = len(old)
	diff.EdgesRemoved = len(edges)
	return diff
}
