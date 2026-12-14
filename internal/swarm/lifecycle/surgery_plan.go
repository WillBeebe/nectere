package lifecycle

import (
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nectere/internal/swarm/reviewpolicy"
	"github.com/WillBeebe/nexum/v3/nex"
)

// PlannedSurgeryRevision holds a detached TaskSpec and expected TaskVersion
// computed purely from Aggregate state before GoalStore I/O.
type PlannedSurgeryRevision struct {
	TaskName        string
	Expected        TaskVersion
	Spec            nex.TaskSpec
	Pinned          []nex.TaskDependency
	Planned         bool
	NewSpecRevision int
	PriorTaskID     string
}

// PlannedDownstreamRewire describes a downstream waiting task whose PendingDeps
// are updated to point at a split parent's replacement subtasks.
type PlannedDownstreamRewire struct {
	TaskName   string
	Expected   TaskVersion
	NewDeps    []model.PendingTaskDep
	GateDeps   []model.TaskGateDepSpec
	Registered bool
}

// SplitRewirePlan captures validated replacement targets and downstream tasks
// to rewire when splitting a parent task.
type SplitRewirePlan struct {
	RewireTargets []string
	Downstream    []PlannedDownstreamRewire
}

// SurgeryBypassCandidate describes a waiting/blocked task eligible for automatic
// dead-branch bypass once a hard dependency or Accord gate fails.
type SurgeryBypassCandidate struct {
	TaskName       string
	TaskID         string
	Expected       TaskVersion
	FromStatus     string
	BypassedByTask string
	BypassedByGate string
	Reason         string
}

// SurgeryUnlockCandidate describes an unreserved, unleased waiting_deps task
// whose dependencies are now satisfied (including via on_skip="continue").
type SurgeryUnlockCandidate struct {
	TaskName       string
	TaskID         string
	Expected       TaskVersion
	PlanRegistered bool
	Pinned         []nex.TaskDependency
	SoftSkipped    bool
}

// CollectDownstreamReanchorSet expands initialNames to include any downstream
// registered non-terminal unleased tasks whose PendingDeps reference a task in
// the set. Returns names in TaskOrder followed by any unordered names sorted.
func (a *Aggregate) CollectDownstreamReanchorSet(initialNames []string) []string {
	targetSet := make(map[string]bool, len(initialNames))
	for _, name := range initialNames {
		if name != "" {
			if _, ok := a.tasks[name]; ok {
				targetSet[name] = true
			}
		}
	}
	if len(targetSet) == 0 {
		return nil
	}
	for changed := true; changed; {
		changed = false
		for _, tn := range a.taskOrder {
			other := a.tasks[tn]
			if other == nil || targetSet[other.Name] || !other.PlanRegistered || other.Lease != nil || IsTaskTerminalStatus(other.Status) {
				continue
			}
			for _, d := range other.PendingDeps {
				if targetSet[d.TaskName] {
					targetSet[other.Name] = true
					changed = true
					break
				}
			}
		}
	}
	ordered := make(map[string]bool, len(a.taskOrder))
	out := make([]string, 0, len(targetSet))
	for _, tn := range a.taskOrder {
		ordered[tn] = true
		if r := a.tasks[tn]; r != nil && targetSet[r.Name] {
			out = append(out, r.Name)
		}
	}
	var extra []string
	for name, r := range a.tasks {
		if r != nil && targetSet[name] && !ordered[name] {
			extra = append(extra, name)
		}
	}
	slices.Sort(extra)
	out = append(out, extra...)
	return out
}

// PlanSurgeryRevisions stages topologically ordered TaskSpecs for unregistered
// and/or re-anchored surgery candidates without mutating Aggregate state or
// touching external stores. Fails closed if any candidate has an active
// operation reservation or if a PlanRegistered task lacks an anchored upstream.
func (a *Aggregate) PlanSurgeryRevisions(
	candidateNames []string,
	reanchorNames map[string]bool,
	authority nex.Public,
	acceptanceHash func(*model.TaskRecord) string,
) ([]PlannedSurgeryRevision, error) {
	if len(candidateNames) == 0 {
		return nil, nil
	}
	for _, name := range candidateNames {
		if name != "" && a.operations.Token(name) != 0 {
			return nil, fmt.Errorf("task %q has another operation already in progress", name)
		}
	}

	candByName := make(map[string]*model.TaskRecord, len(candidateNames))
	var candOrder []*model.TaskRecord
	for _, name := range candidateNames {
		if name == "" {
			continue
		}
		r := a.tasks[name]
		if r == nil {
			continue
		}
		if _, seen := candByName[r.Name]; !seen {
			candByName[r.Name] = r
			candOrder = append(candOrder, r)
		}
	}
	if len(candOrder) == 0 {
		return nil, nil
	}

	visited := make(map[string]bool, len(candOrder))
	topo := make([]*model.TaskRecord, 0, len(candOrder))
	var visit func(r *model.TaskRecord)
	visit = func(r *model.TaskRecord) {
		if r == nil || visited[r.Name] {
			return
		}
		visited[r.Name] = true
		for _, dep := range r.PendingDeps {
			if up, exists := candByName[dep.TaskName]; exists {
				visit(up)
			}
		}
		topo = append(topo, r)
	}
	for _, r := range candOrder {
		visit(r)
	}

	goalID := ""
	if a.meta != nil {
		goalID = a.meta.NexumGoalID
	}
	assignedTaskID := make(map[string]string, len(topo))
	var items []PlannedSurgeryRevision

	for _, rec := range topo {
		reanchor := reanchorNames[rec.Name]
		if rec.PlanRegistered && !reanchor {
			continue
		}

		// Build concrete or planned deps while omitting satisfied on_skip=continue edges.
		pinned, allReady, _, _, pinErr := ResolveDependencies(a.tasks, rec)
		if pinErr != nil {
			return nil, pinErr
		}

		needsPlanned := !allReady
		if allReady {
			for _, dep := range rec.PendingDeps {
				if reanchorNames[dep.TaskName] && assignedTaskID[dep.TaskName] != "" {
					needsPlanned = true
					break
				}
			}
		}

		var planned []nex.PlannedDependency
		if needsPlanned {
			canPlan := true
			for _, dep := range rec.PendingDeps {
				up, exists := a.tasks[dep.TaskName]
				if !exists || up == nil {
					canPlan = false
					break
				}
				if strings.EqualFold(strings.TrimSpace(dep.OnSkip), "continue") && IsTaskOmittedFromActiveTotal(up.Status) {
					continue
				}
				upID := assignedTaskID[dep.TaskName]
				if upID == "" && up.PlanRegistered && up.TaskID != "" {
					upID = up.TaskID
				}
				if upID == "" {
					canPlan = false
					break
				}
				planned = append(planned, nex.PlannedDependency{
					Input:   dep.Input,
					TaskID:  upID,
					Slot:    dep.Slot,
					Outcome: dep.Outcome,
				})
			}
			if !canPlan {
				if rec.PlanRegistered {
					return nil, fmt.Errorf("cannot re-anchor task %q: upstream dependency lacks anchored TaskID", rec.Name)
				}
				continue
			}
			pinned = nil
		}

		var gateDeps []nex.TaskGateDependency
		for _, gd := range rec.GateDeps {
			reqPhase := gd.RequiredPhase
			if reqPhase == "" {
				reqPhase = nex.AccordPhaseDecided
			}
			gateDeps = append(gateDeps, nex.TaskGateDependency{
				GateID:        model.SanitizeName(gd.GateID),
				RequiredPhase: reqPhase,
				OptionID:      model.SanitizeName(gd.OptionID),
			})
		}

		newRev := rec.SpecRevision
		var priorID string
		if rec.PlanRegistered {
			newRev++
			priorID = rec.TaskID
		}
		nonce := model.SanitizeName("task-" + rec.Name)
		if newRev > 0 {
			nonce = model.SanitizeName(fmt.Sprintf("task-%s-r%d", rec.Name, newRev))
		}
		accHash := nex.Hash(rec.AcceptanceCriteria)
		if acceptanceHash != nil {
			accHash = acceptanceHash(model.CloneTask(rec))
		}
		taskSpec := nex.TaskSpec{
			GoalID:              goalID,
			Nonce:               nonce,
			Purpose:             reviewpolicy.Truncate(rec.Purpose, 240),
			Scope:               rec.Scope,
			Authority:           authority,
			SpecificationHash:   nex.Hash(rec.Purpose),
			AcceptanceHash:      accHash,
			FailurePolicyHash:   nex.Hash("Preserve partial evidence and close honestly as incomplete or rejected"),
			Outputs:             slices.Clone(rec.Outputs),
			FailureOutputs:      slices.Clone(rec.FailureOutputs),
			Dependencies:        pinned,
			PlannedDependencies: planned,
			GateDependencies:    gateDeps,
		}
		assignedTaskID[rec.Name] = taskSpec.ID()
		items = append(items, PlannedSurgeryRevision{
			TaskName:        rec.Name,
			Expected:        VersionOf(rec),
			Spec:            taskSpec,
			Pinned:          pinned,
			Planned:         len(planned) > 0,
			NewSpecRevision: newRev,
			PriorTaskID:     priorID,
		})
	}
	return items, nil
}

// ResolveSplitRewireTargets validates requestedRewireTo against subtaskNames or
// selects terminal leaf subtasks when no explicit targets are specified.
func ResolveSplitRewireTargets(
	subtaskNames []string,
	referencedBySubtask map[string]bool,
	rewireDownstream bool,
	requestedRewireTo []string,
) ([]string, error) {
	if !rewireDownstream || len(subtaskNames) == 0 {
		return nil, nil
	}
	batchNames := make(map[string]bool, len(subtaskNames))
	for _, tn := range subtaskNames {
		batchNames[tn] = true
	}
	var targets []string
	if len(requestedRewireTo) > 0 {
		for _, raw := range requestedRewireTo {
			tn := model.SanitizeName(raw)
			if tn == "" {
				continue
			}
			if !batchNames[tn] {
				return nil, fmt.Errorf("rewire_to task %q must be one of the created split subtasks %v", raw, subtaskNames)
			}
			if !slices.Contains(targets, tn) {
				targets = append(targets, tn)
			}
		}
		return targets, nil
	}
	for _, tn := range subtaskNames {
		if !referencedBySubtask[tn] {
			targets = append(targets, tn)
		}
	}
	if len(targets) == 0 {
		targets = []string{subtaskNames[len(subtaskNames)-1]}
	}
	return targets, nil
}

// PlanSplitDownstreamRewire validates split subtask dependency constraints,
// selects downstream rewire targets, computes rewritten PendingDeps for all
// waiting unleased downstream tasks, and verifies the resulting DAG is acyclic.
func (a *Aggregate) PlanSplitDownstreamRewire(
	parentName string,
	subtaskNames []string,
	subtaskDeps [][]model.PendingTaskDep,
	batchIO map[string][2][]string,
	rewireDownstream bool,
	requestedRewireTo []string,
	validateTargets func(rewireTargets []string) error,
) (SplitRewirePlan, error) {
	if len(subtaskNames) != len(subtaskDeps) {
		return SplitRewirePlan{}, fmt.Errorf("split subtasks/dependencies length mismatch")
	}
	batchNames := make(map[string]bool, len(subtaskNames))
	for _, tn := range subtaskNames {
		batchNames[tn] = true
	}
	overrideDeps := make(map[string][]model.PendingTaskDep, len(subtaskNames)+len(a.tasks))
	referencedBySubtask := make(map[string]bool, len(subtaskNames))
	for idx, subName := range subtaskNames {
		for _, nd := range subtaskDeps[idx] {
			if nd.TaskName == parentName {
				return SplitRewirePlan{}, fmt.Errorf("subtask %q cannot depend on split parent %q", subName, parentName)
			}
			if batchNames[nd.TaskName] {
				referencedBySubtask[nd.TaskName] = true
			}
		}
		overrideDeps[subName] = subtaskDeps[idx]
	}

	rewireTargets, err := ResolveSplitRewireTargets(subtaskNames, referencedBySubtask, rewireDownstream, requestedRewireTo)
	if err != nil {
		return SplitRewirePlan{}, err
	}
	if validateTargets != nil {
		if err := validateTargets(rewireTargets); err != nil {
			return SplitRewirePlan{}, err
		}
	}

	var downstream []PlannedDownstreamRewire
	if rewireDownstream && len(rewireTargets) > 0 {
		for _, tn := range a.taskOrder {
			other := a.tasks[tn]
			if other == nil || other.Name == parentName || batchNames[other.Name] || IsTaskTerminalStatus(other.Status) || other.Lease != nil {
				continue
			}
			refsParent := false
			for _, d := range other.PendingDeps {
				if d.TaskName == parentName {
					refsParent = true
					break
				}
			}
			if !refsParent {
				continue
			}
			newDeps := make([]model.PendingTaskDep, 0, len(other.PendingDeps)+len(rewireTargets))
			seenDep := make(map[string]bool, len(other.PendingDeps)+len(rewireTargets))
			for _, d := range other.PendingDeps {
				if d.TaskName != parentName {
					if !seenDep[d.TaskName] {
						seenDep[d.TaskName] = true
						newDeps = append(newDeps, d)
					}
					continue
				}
				outc := d.Outcome
				if outc == "" {
					outc = nex.TaskAccepted
				}
				for _, rt := range rewireTargets {
					if seenDep[rt] {
						continue
					}
					seenDep[rt] = true
					ioPair := batchIO[rt]
					slot := "output"
					if outc == nex.TaskAccepted && len(ioPair[0]) > 0 {
						slot = ioPair[0][0]
					} else if outc != nex.TaskAccepted && len(ioPair[1]) > 0 {
						slot = ioPair[1][0]
					}
					newDeps = append(newDeps, model.PendingTaskDep{
						Input:    rt,
						TaskName: rt,
						Outcome:  outc,
						Slot:     slot,
						OnSkip:   d.OnSkip,
					})
				}
			}
			overrideDeps[other.Name] = newDeps
			downstream = append(downstream, PlannedDownstreamRewire{
				TaskName:   other.Name,
				Expected:   VersionOf(other),
				NewDeps:    newDeps,
				GateDeps:   slices.Clone(other.GateDeps),
				Registered: other.PlanRegistered,
			})
		}
	}

	if err := a.CheckDependencyGraphAcyclic(overrideDeps); err != nil {
		return SplitRewirePlan{}, err
	}
	return SplitRewirePlan{
		RewireTargets: rewireTargets,
		Downstream:    downstream,
	}, nil
}

// EvaluateSurgeryBypass checks whether taskName is currently eligible for
// automatic dead-branch bypass without mutating Aggregate state.
func (a *Aggregate) EvaluateSurgeryBypass(taskName, reason string) (SurgeryBypassCandidate, bool) {
	t := a.tasks[taskName]
	if t == nil || a.operations.Token(taskName) != 0 {
		return SurgeryBypassCandidate{}, false
	}
	isBlockedGate := t.Status == model.TaskStatusBlocked && len(t.GateDeps) > 0
	if t.Status != model.TaskStatusWaitingDeps && t.Status != model.TaskStatusWaitingGate && !isBlockedGate {
		return SurgeryBypassCandidate{}, false
	}
	byTask := ""
	byGate := ""
	if t.Status == model.TaskStatusWaitingDeps {
		_, ready, deadUp, _, _ := ResolveDependencies(a.tasks, t)
		if !ready && deadUp != "" {
			byTask = deadUp
		}
	}
	if byTask == "" && len(t.GateDeps) > 0 {
		if _, mismatch := a.accords.EvaluateGates(t); mismatch {
			for _, gd := range t.GateDeps {
				gid := model.SanitizeName(gd.GateID)
				ac := a.accords.byGate[gid]
				if ac == nil || ac.Phase == nex.AccordPhaseOpen {
					continue
				}
				reqPhase := gd.RequiredPhase
				if reqPhase == "" {
					reqPhase = nex.AccordPhaseDecided
				}
				wantOpt := model.SanitizeName(gd.OptionID)
				if ac.Phase != reqPhase || (reqPhase == nex.AccordPhaseDecided && wantOpt != "" && (ac.Outcome == nil || ac.Outcome.WinningOptionID != wantOpt)) {
					byGate = gid
					break
				}
			}
		}
	}
	if byTask == "" && byGate == "" {
		return SurgeryBypassCandidate{}, false
	}
	bypReason := strings.TrimSpace(reason)
	if bypReason == "" {
		if byTask != "" {
			bypReason = fmt.Sprintf("auto-bypassed downstream of %q", byTask)
		} else {
			bypReason = fmt.Sprintf("auto-bypassed by losing accord gate %q", byGate)
		}
	}
	return SurgeryBypassCandidate{
		TaskName:       t.Name,
		TaskID:         t.TaskID,
		Expected:       VersionOf(t),
		FromStatus:     t.Status,
		BypassedByTask: byTask,
		BypassedByGate: byGate,
		Reason:         bypReason,
	}, true
}

// PlanSurgeryDownstreamUnlocks collects all unreserved, unleased waiting_deps
// tasks whose dependencies are now satisfied, in deterministic TaskOrder.
func (a *Aggregate) PlanSurgeryDownstreamUnlocks() []SurgeryUnlockCandidate {
	var out []SurgeryUnlockCandidate
	for _, tn := range a.taskOrder {
		other := a.tasks[tn]
		if other == nil || a.operations.Token(tn) != 0 || other.Status != model.TaskStatusWaitingDeps || other.Lease != nil {
			continue
		}
		pinned, depsReady, _, softSkipped, pinErr := ResolveDependencies(a.tasks, other)
		if pinErr != nil || !depsReady {
			continue
		}
		out = append(out, SurgeryUnlockCandidate{
			TaskName:       other.Name,
			TaskID:         other.TaskID,
			Expected:       VersionOf(other),
			PlanRegistered: other.PlanRegistered,
			Pinned:         pinned,
			SoftSkipped:    softSkipped,
		})
	}
	return out
}

// TaskSpecHasDepID reports whether ts references depTaskID in its concrete or
// planned dependencies.
func TaskSpecHasDepID(ts nex.TaskSpec, depTaskID string) bool {
	if depTaskID == "" {
		return false
	}
	for _, pd := range ts.PlannedDependencies {
		if pd.TaskID == depTaskID {
			return true
		}
	}
	for _, d := range ts.Dependencies {
		if d.TaskID == depTaskID {
			return true
		}
	}
	return false
}

// TaskSpecHasOmittedSoftDep reports whether spec still encodes an edge to an
// omitted upstream task marked on_skip="continue" for taskName.
func (a *Aggregate) TaskSpecHasOmittedSoftDep(taskName string, spec nex.TaskSpec) bool {
	other := a.tasks[taskName]
	if other == nil {
		return false
	}
	for _, dep := range other.PendingDeps {
		if strings.EqualFold(strings.TrimSpace(dep.OnSkip), "continue") {
			if up := a.tasks[dep.TaskName]; up != nil && IsTaskOmittedFromActiveTotal(up.Status) && TaskSpecHasDepID(spec, up.TaskID) {
				return true
			}
		}
	}
	return false
}
