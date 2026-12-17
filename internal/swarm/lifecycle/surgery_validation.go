package lifecycle

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// IsSurgeryEditableStatus reports whether a task in status (without an active
// lease) can be modified, skipped, superseded, held, rewired, or split.
func IsSurgeryEditableStatus(status string) bool {
	in := DefaultDecideSurgeryEligibilityInput()
	in.Mode = "status"
	in.Status = safeLifecycleText(status)
	res, err := DecideSurgeryEligibility(in)
	return err == nil && res == "yes"
}

// CanPerformDagSurgery reports whether mem holds a non-killed coordinator or
// planner role authorized to invoke DAG surgery mutations.
func CanPerformDagSurgery(mem *model.MemberRecord) bool {
	in := DefaultDecideSurgeryEligibilityInput()
	in.Mode = "member"
	if mem == nil {
		in.IsNil = 1
	} else {
		in.MemberState = safeLifecycleText(mem.State)
		in.MemberRole = safeLifecycleText(mem.Role)
	}
	res, err := DecideSurgeryEligibility(in)
	return err == nil && res == "yes"
}

// NormalizeOnSkipMode validates and canonicalizes PendingTaskDep.OnSkip.
func NormalizeOnSkipMode(raw string) (string, error) {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch v {
	case "", "strict":
		return "", nil
	case "continue":
		return "continue", nil
	default:
		return "", fmt.Errorf("invalid on_skip %q (want \"\" or \"continue\")", raw)
	}
}

// CollectSurgeryWouldAffect deduplicates non-empty task names across lists in order.
func CollectSurgeryWouldAffect(lists ...[]string) []string {
	var out []string
	seen := make(map[string]bool)
	for _, list := range lists {
		for _, item := range list {
			if item == "" || seen[item] {
				continue
			}
			seen[item] = true
			out = append(out, item)
		}
	}
	return out
}

func surgeryNonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}

// CheckDependencyGraphAcyclic runs a deterministic three-color DFS over tasks
// with overrideDeps applied, rejecting any directed cycle.
func CheckDependencyGraphAcyclic(tasks map[string]*model.TaskRecord, overrideDeps map[string][]model.PendingTaskDep) error {
	adj := make(map[string][]string, len(tasks)+len(overrideDeps))
	for name, rec := range tasks {
		if rec == nil {
			continue
		}
		if ov, ok := overrideDeps[name]; ok {
			for _, d := range ov {
				adj[name] = append(adj[name], d.TaskName)
			}
			continue
		}
		for _, d := range rec.PendingDeps {
			adj[name] = append(adj[name], d.TaskName)
		}
	}
	for name, ov := range overrideDeps {
		if _, exists := tasks[name]; !exists {
			for _, d := range ov {
				adj[name] = append(adj[name], d.TaskName)
			}
		}
	}

	color := make(map[string]uint8, len(adj)) // 0=unvisited, 1=visiting, 2=visited
	var dfs func(node string) error
	dfs = func(node string) error {
		color[node] = 1
		for _, dep := range adj[node] {
			if color[dep] == 1 {
				return fmt.Errorf("dependency cycle detected involving task %q -> %q", node, dep)
			}
			if color[dep] == 0 {
				if err := dfs(dep); err != nil {
					return err
				}
			}
		}
		color[node] = 2
		return nil
	}
	names := make([]string, 0, len(adj))
	for name := range adj {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		if color[name] == 0 {
			if err := dfs(name); err != nil {
				return err
			}
		}
	}
	return nil
}

// CheckDependencyGraphAcyclic validates acyclicity against the owner's live
// task map with overrideDeps applied, without cloning TaskRecords.
func (a *Aggregate) CheckDependencyGraphAcyclic(overrideDeps map[string][]model.PendingTaskDep) error {
	return CheckDependencyGraphAcyclic(a.tasks, overrideDeps)
}

// SurgeryAffectedClosure computes the sorted set of tasks fenced by a surgery
// operation on taskName: taskName itself, optionally all readiness/bypass sweep
// candidates when sweep is true, and all transitive non-terminal dependents.
func (a *Aggregate) SurgeryAffectedClosure(taskName string, sweep bool) []string {
	targets := map[string]bool{taskName: true}
	if sweep {
		for name, task := range a.tasks {
			if task != nil && (task.Status == model.TaskStatusWaitingDeps || task.Status == model.TaskStatusWaitingGate || task.Status == model.TaskStatusBlocked) {
				targets[name] = true
			}
		}
	}
	for changed := true; changed; {
		changed = false
		for name, task := range a.tasks {
			if task == nil || targets[name] || IsTaskTerminalStatus(task.Status) {
				continue
			}
			for _, dep := range task.PendingDeps {
				if targets[dep.TaskName] {
					targets[name] = true
					changed = true
					break
				}
			}
		}
	}
	return slices.Sorted(maps.Keys(targets))
}

// EnsureSurgeryTasksAvailable rejects overlap with any in-flight commitment
// operation across the affected task closure before receipts are signed or
// mutations begin.
func (a *Aggregate) EnsureSurgeryTasksAvailable(taskName string, sweep bool) error {
	for _, name := range a.SurgeryAffectedClosure(taskName, sweep) {
		if a.operations.Token(name) != 0 {
			return fmt.Errorf("task %q has another operation already in progress", name)
		}
	}
	return nil
}

// NormalizePendingDeps validates and normalizes rawDeps for ownerName against
// existing tasks and optional batchOutputs (slot pairs [outputs, failureOutputs]).
func NormalizePendingDeps(tasks map[string]*model.TaskRecord, ownerName string, rawDeps []model.PendingTaskDep, batchOutputs map[string][2][]string) ([]model.PendingTaskDep, error) {
	out := make([]model.PendingTaskDep, 0, len(rawDeps))
	for i, d := range rawDeps {
		upName := model.SanitizeName(d.TaskName)
		if upName == "" {
			upName = model.SanitizeName(d.Input)
		}
		if upName == "" {
			return nil, fmt.Errorf("task %q dependency[%d] requires task_name", ownerName, i)
		}
		if upName == ownerName {
			return nil, fmt.Errorf("task %q cannot depend on itself (dependency cycle)", ownerName)
		}
		existingUp, inExisting := tasks[upName]
		batchIO, inBatch := batchOutputs[upName]
		if !inExisting && !inBatch {
			return nil, fmt.Errorf("task %q depends_on references unknown task %q", ownerName, d.TaskName)
		}
		onSkip, err := NormalizeOnSkipMode(d.OnSkip)
		if err != nil {
			return nil, fmt.Errorf("task %q dependency %q: %w", ownerName, upName, err)
		}
		inputName := model.SanitizeName(surgeryNonEmpty(d.Input, upName))
		if inputName == "" {
			inputName = fmt.Sprintf("in_%d", i+1)
		}
		outc := d.Outcome
		if outc == "" {
			outc = nex.TaskAccepted
		}
		slot := model.SanitizeName(d.Slot)
		if slot == "" {
			var upOuts, upFails []string
			if inExisting && existingUp != nil {
				upOuts, upFails = existingUp.Outputs, existingUp.FailureOutputs
			} else if inBatch {
				upOuts, upFails = batchIO[0], batchIO[1]
			}
			if outc == nex.TaskAccepted {
				if len(upOuts) > 0 {
					slot = upOuts[0]
				} else {
					slot = "output"
				}
			} else {
				if len(upFails) > 0 {
					slot = upFails[0]
				} else {
					slot = "partial"
				}
			}
		}
		out = append(out, model.PendingTaskDep{
			Input:    inputName,
			TaskName: upName,
			Outcome:  outc,
			Slot:     slot,
			OnSkip:   onSkip,
		})
	}
	return out, nil
}

// NormalizeSurgeryPendingDeps validates rawDeps against the aggregate's task map
// and optional sibling batch outputs without cloning owned records.
func (a *Aggregate) NormalizeSurgeryPendingDeps(ownerName string, rawDeps []model.PendingTaskDep, batchOutputs map[string][2][]string) ([]model.PendingTaskDep, error) {
	return NormalizePendingDeps(a.tasks, ownerName, rawDeps, batchOutputs)
}

// NormalizeSurgeryGateDeps verifies that every referenced Accord gate exists in
// the aggregate and returns canonicalized TaskGateDepSpec entries.
func (a *Aggregate) NormalizeSurgeryGateDeps(taskName string, rawGates []model.TaskGateDepSpec) ([]model.TaskGateDepSpec, error) {
	out := make([]model.TaskGateDepSpec, 0, len(rawGates))
	for _, gd := range rawGates {
		gid := model.SanitizeName(gd.GateID)
		if !a.accords.Has(gid) {
			return nil, fmt.Errorf("task %q gate_dependencies references unknown accord gate %q", taskName, gd.GateID)
		}
		out = append(out, model.TaskGateDepSpec{
			GateID:        gid,
			RequiredPhase: gd.RequiredPhase,
			OptionID:      model.SanitizeName(gd.OptionID),
		})
	}
	return out, nil
}

// ValidateSurgerySupersededBy normalizes, deduplicates, and verifies replacement
// targets for a skip or supersede transition on taskName.
func (a *Aggregate) ValidateSurgerySupersededBy(taskName string, rawTargets []string, requireNonEmpty bool) ([]string, error) {
	swarmID := ""
	if a.meta != nil {
		swarmID = a.meta.SwarmID
	}
	var sup []string
	for _, raw := range rawTargets {
		tn := model.SanitizeName(raw)
		if tn == "" {
			continue
		}
		if tn == taskName {
			return nil, fmt.Errorf("task %q cannot supersede itself", taskName)
		}
		if _, exists := a.tasks[tn]; !exists {
			return nil, fmt.Errorf("superseded_by target %q not found in swarm %s", raw, swarmID)
		}
		if !slices.Contains(sup, tn) {
			sup = append(sup, tn)
		}
	}
	if requireNonEmpty && len(sup) == 0 {
		return nil, errors.New("supersede requires at least one existing task name in superseded_by")
	}
	return sup, nil
}
