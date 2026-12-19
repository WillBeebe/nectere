package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/WillBeebe/nectere/internal/cogitamus"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/telemetry"
)

const (
	PlannerCogitamus        = "cogitamus"
	MaxRefinementPasses     = 5
	defaultRefinementPasses = 3
)

// ValidatePlanner runs both before remote dispatch and at the receiving manager.
func (req *InitSwarmRequest) ValidatePlanner(remote bool) error {
	switch {
	case req.Planner == "" && req.RefinePlan:
		return errors.New("refine_plan requires planner=cogitamus")
	case req.Planner != "" && req.Planner != PlannerCogitamus:
		return errors.New("unknown planner, expected cogitamus")
	case req.Planner != "" && remote:
		return errors.New("automatic planning requires a local root swarm, without host_peer")
	case req.RefinementPasses != nil && !req.RefinePlan:
		return errors.New("refinement_passes requires refine_plan=true")
	case req.RefinementPasses != nil && (*req.RefinementPasses < 1 || *req.RefinementPasses > MaxRefinementPasses):
		return fmt.Errorf("refinement_passes must be between 1 and %d", MaxRefinementPasses)
	}
	return nil
}

func (req *InitSwarmRequest) refinementPassLimit() int {
	if !req.RefinePlan {
		return 0
	}
	if req.RefinementPasses != nil {
		return *req.RefinementPasses
	}
	return defaultRefinementPasses
}

// Coordinate retries without serializing unrelated goals or holding Manager.mu over I/O.
func (m *Manager) beginRootInit(ctx context.Context, conv string) (func(), error) {
	done := make(chan struct{})
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		current, loaded := m.rootInitializations.LoadOrStore(conv, done)
		if !loaded {
			return func() {
				m.rootInitializations.Delete(conv)
				close(done)
			}, nil
		}
		select {
		case <-current.(chan struct{}):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

var errStalePlan = errors.New("automatic plan no longer matches the active swarm")

// Both the comparison and the resulting snapshot are made under the same
// swarm lock as Nexum signing. Member enrollment and claims may proceed while
// the model thinks. A revised graph, steering change or failed input invalidates it.
type planRevision struct {
	base, after *SwarmSnapshot
	localOnly   bool
	draftPrefix string
}

func (r *planRevision) current(ls *liveSwarm) bool {
	b, a := r.base, &ls.aggregate
	if b == nil || !ls.active.Load() || !a.Hydrated() || a.Status() != SwarmStatusActive || a.Paused() ||
		b.NexumPlanHead != a.NexumPlanHead() || b.SteeringEpoch != a.SteeringEpoch() ||
		b.CoordinatorConvID != a.CoordinatorConvID() || len(b.Tasks) != a.TaskCount() {
		return false
	}
	for name, prior := range b.Tasks {
		t := a.Task(name)
		// Claiming advances the lease generation but leaves the inputs intact.
		if t == nil || !t.PlanRegistered || t.TaskID != prior.TaskID || !slices.Equal(t.PendingDeps, prior.PendingDeps) ||
			t.Purpose != prior.Purpose || t.AcceptanceCriteria != prior.AcceptanceCriteria ||
			(IsTaskTerminalStatus(t.Status) && t.Status != TaskStatusAccepted) {
			return false
		}
	}
	return true
}

// The model describes work and data dependencies. Scheduling, authorization,
// verification policy and signing remain under the existing coordinator.
func (m *Manager) commitPlan(base *SwarmSnapshot, tasks []cogitamus.PlanTask) (*SwarmSnapshot, error) {
	return m.commitPlanRevision(&planRevision{base: base}, tasks)
}

func (m *Manager) commitPlanRevision(rev *planRevision, tasks []cogitamus.PlanTask) (*SwarmSnapshot, error) {
	heavy := false
	reqs := make([]CreateTaskRequest, len(tasks))
	for i, task := range tasks {
		r := CreateTaskRequest{
			Name: task.Name, Purpose: task.Purpose, AcceptanceCriteria: task.Acceptance,
			ReadOnly: true, HeavyCompute: &heavy, CostTier: "standard",
		}
		for _, name := range task.DependsOn {
			r.DependsOn = append(r.DependsOn, PendingTaskDep{TaskName: name})
		}
		reqs[i] = r
	}
	base := rev.base
	created, err := m.createTasksBatch(base.SwarmID, base.CoordinatorConvID, reqs, rev)
	if err != nil {
		return nil, err
	}
	for _, t := range created {
		if !t.PlanRegistered || t.TaskID == "" {
			return nil, fmt.Errorf("task %q did not enter the signed plan", t.Name)
		}
	}
	return rev.after, nil
}

func (m *Manager) commitInitialPlan(root *SwarmSnapshot, tasks []cogitamus.PlanTask, started time.Time, localOnly bool, draft plannerDraft) (*SwarmSnapshot, error) {
	snap, err := m.commitPlanRevision(&planRevision{base: root, localOnly: localOnly, draftPrefix: draft.prefix}, tasks)
	if err == nil {
		var ready []string
		ready, err = m.ReadyTasks(root.SwarmID)
		if err == nil && len(ready) == 0 {
			err = errors.New("no executable roots returned by the coordination store")
		}
	}
	telemetry.Default().GraphLaunch.SignedPlan(time.Since(started), err == nil)
	if err != nil {
		return nil, fmt.Errorf("swarm %s already exists, inspect its plan before retrying: %w", root.SwarmID, err)
	}
	if draft.outcome != "" {
		telemetry.Default().GraphLaunch.ObservePlannerDraft(draft.outcome)
	}
	if root.RefinePlan {
		// The caller owns the returned snapshot and may mutate it after return.
		m.startPlanRefinement(cloneSwarmSnapshot(snap))
	}
	return snap, nil
}

// Each pass consumes only the last successfully signed graph. The pass limit
// is a ceiling. No retry or inference on hydration or duplicate initialization.
func (m *Manager) startPlanRefinement(base *SwarmSnapshot) {
	m.launchAsync(func() {
		ctx, cancel := m.newAdvisoryContext(3 * time.Minute)
		defer cancel()
		memory := openRefinementMemory()
		for pass := 1; pass <= base.RefinementPasses; pass++ {
			started := time.Now()
			next, usage, outcome := m.refinePlanOnce(ctx, base, pass)
			if !m.recordPlanRefinement(base, next, pass, usage, outcome, time.Since(started), memory) {
				return
			}
			// An empty answer applies to this question only. The next
			// independent review can inspect the same signed revision.
			if next != nil {
				base = next
			} else if outcome != "unchanged" {
				return
			}
		}
	})
}

func (m *Manager) refinePlanOnce(ctx context.Context, base *SwarmSnapshot, pass int) (*SwarmSnapshot, decisions.PlanRefinementUsage, string) {
	var usage decisions.PlanRefinementUsage
	traffic := m.resolveDecisionTrafficSource(DecisionTrafficContext{SwarmID: base.SwarmID, Title: base.Title, GoalPurpose: base.GoalPurpose})
	if isBenchmarkJevEnv() || isBenchmarkSoakTitle(base.Title) || isNonLiveDecisionSource(traffic) {
		return nil, usage, "isolated"
	}
	if !decisions.PlanRefinerEnabled() {
		return nil, usage, "unconfigured"
	}
	if ctx.Err() != nil || m.closing.Load() {
		return nil, usage, "cancelled"
	}
	// Avoid spending a pass on an obsolete graph. commitPlan repeats this
	// check under the signing lock to catch changes during model inference.
	ls, err := m.getLiveShallow(base.SwarmID)
	if err != nil {
		return nil, usage, "stale"
	}
	ls.mu.RLock()
	current := (&planRevision{base: base}).current(ls)
	ls.mu.RUnlock()
	if !current {
		return nil, usage, "stale"
	}
	tasks := make([]cogitamus.PlanTask, 0, len(base.Tasks))
	for _, name := range base.TaskOrder {
		t := base.Tasks[name]
		item := cogitamus.PlanTask{Name: name, Purpose: t.Purpose, Acceptance: t.AcceptanceCriteria}
		for _, dep := range t.PendingDeps {
			item.DependsOn = append(item.DependsOn, dep.TaskName)
		}
		tasks = append(tasks, item)
	}
	add, usage, err := decisions.RefinePlanPass(ctx, base.GoalPurpose, base.Constraints, base.NexumPlanHead, tasks, pass)
	switch {
	case ctx.Err() != nil:
		return nil, usage, "cancelled"
	case err != nil || len(add) > 1:
		return nil, usage, "unavailable_or_invalid"
	case len(add) == 0:
		return nil, usage, "unchanged"
	}
	next, err := m.commitPlan(base, add)
	if errors.Is(err, errStalePlan) {
		return nil, usage, "stale"
	}
	if err != nil {
		return nil, usage, "commit_error"
	}
	return next, usage, "applied"
}

func (m *Manager) recordPlanRefinement(base, next *SwarmSnapshot, pass int, usage decisions.PlanRefinementUsage, outcome string, elapsed time.Duration, memory refinementMemory) bool {
	if m.closing.Load() {
		return false
	}
	ls, err := m.getLiveShallow(base.SwarmID)
	if err != nil {
		return false
	}
	meta := map[string]string{
		"base_head": base.NexumPlanHead, "outcome": outcome,
		"pass": strconv.Itoa(pass), "pass_limit": strconv.Itoa(base.RefinementPasses),
		"remaining_passes": strconv.Itoa(base.RefinementPasses - pass), "elapsed_ms": strconv.FormatInt(elapsed.Milliseconds(), 10),
		"proposed": strconv.Itoa(usage.Proposed), "filtered": strconv.Itoa(usage.Filtered),
		"usage_known": strconv.FormatBool(usage.Known),
	}
	if usage.Known {
		meta["input_tokens"] = strconv.Itoa(usage.InputTokens)
		meta["output_tokens"] = strconv.Itoa(usage.OutputTokens)
	}
	head := base.NexumPlanHead
	if next != nil {
		head = next.NexumPlanHead
		// commitPlan appended exactly one task to this detached snapshot.
		added := next.Tasks[next.TaskOrder[len(next.TaskOrder)-1]]
		meta["task_id"] = added.TaskID
		meta["task_name"] = added.Name
		meta["dependency_count"] = strconv.Itoa(len(added.PendingDeps))
		memory.annotate(meta, pass, len(added.PendingDeps))
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	if !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || !ls.active.Load() {
		return false
	}
	_, err = m.appendBoardLocked(ls, BoardEntry{
		Kind: BoardKindSystem, Action: "plan_refinement", Author: PlannerCogitamus,
		Head: head, TaskName: meta["task_name"], Text: fmt.Sprintf("Plan refinement %d/%d %s", pass, base.RefinementPasses, outcome),
		Meta: meta,
	})
	ls.dirtySet.MarkMeta()
	return ls.flushDirtyLocked() == nil && err == nil
}
