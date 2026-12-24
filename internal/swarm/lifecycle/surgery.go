package lifecycle

import (
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// SplitTaskResult captures the superseded original task, created replacement
// subtasks, and any downstream tasks whose dependencies were rewired.
type SplitTaskResult struct {
	Superseded        *model.TaskRecord   `json:"superseded"`
	Subtasks          []*model.TaskRecord `json:"subtasks"`
	RewiredDownstream []string            `json:"rewired_downstream,omitempty"`
}

// DagSurgeryPreview captures the deterministic dry-run outcome and impact of a
// DAG surgery operation simulated inside surgeryTx and rolled back with zero mutations.
type DagSurgeryPreview struct {
	DryRun               bool                     `json:"dry_run"`
	Action               string                   `json:"action"`
	TaskName             string                   `json:"task_name,omitempty"`
	WouldAffect          []string                 `json:"would_affect,omitempty"`
	WouldBypass          []string                 `json:"would_bypass,omitempty"`
	WouldUnlock          []string                 `json:"would_unlock,omitempty"`
	RewiredDownstream    []string                 `json:"rewired_downstream,omitempty"`
	EffectiveStatsBefore model.EffectiveTaskStats `json:"effective_stats_before"`
	EffectiveStatsAfter  model.EffectiveTaskStats `json:"effective_stats_after"`
	Task                 *model.TaskRecord        `json:"task,omitempty"`
	SplitResult          *SplitTaskResult         `json:"split_result,omitempty"`
	SwarmPausedAfter     *bool                    `json:"swarm_paused_after,omitempty"`
}

type surgeryMemberSubscriptions struct {
	expected      EnrollmentObservation
	subscriptions []string
}

// SurgeryCheckpoint is an owner-bound rollback point. It exposes no mutable
// records. Surgery holds the aggregate lock through all plan/signing operations;
// committed plan chunks survive rollback while uncommitted edits, subscriptions,
// and metadata changes are restored.
type SurgeryCheckpoint struct {
	owner      *Aggregate
	used       bool
	tasks      map[string]*model.TaskRecord
	order      []string
	tokens     map[string]uint64
	memberSubs map[string]surgeryMemberSubscriptions
	hasMeta    bool
	height     uint64
	planHead   string
	updatedAt  time.Time
	archived   bool
	paused     bool
}

func (a *Aggregate) BeginSurgery() *SurgeryCheckpoint {
	cp := &SurgeryCheckpoint{
		owner:      a,
		tasks:      cloneTasks(a.tasks),
		order:      slices.Clone(a.taskOrder),
		tokens:     make(map[string]uint64, len(a.tasks)),
		memberSubs: make(map[string]surgeryMemberSubscriptions, len(a.members)),
	}
	for name := range a.tasks {
		cp.tokens[name] = a.operations.Token(name)
	}
	for name, mem := range a.members {
		if mem != nil {
			cp.memberSubs[name] = surgeryMemberSubscriptions{
				expected:      ObserveEnrollment(mem),
				subscriptions: slices.Clone(mem.Subscriptions),
			}
		}
	}
	if a.meta != nil {
		cp.hasMeta = true
		cp.height = a.meta.Height
		cp.planHead = a.meta.NexumPlanHead
		cp.updatedAt = a.meta.UpdatedAt
		cp.archived = a.meta.Archived
		cp.paused = a.meta.Paused
	}
	return cp
}
func (a *Aggregate) RollbackSurgery(cp *SurgeryCheckpoint, committed []string) error {
	if cp == nil || cp.owner != a || cp.used {
		return fmt.Errorf("surgery checkpoint belongs to another aggregate")
	}
	for name, current := range a.tasks {
		prior := cp.tasks[name]
		if current != nil && ((prior != nil && (current.Generation != prior.Generation || current.ProtocolHead != prior.ProtocolHead)) || (prior == nil && (current.Generation != 0 || current.ProtocolHead != ""))) {
			return fmt.Errorf("task %q commitment changed after surgery checkpoint", name)
		}
		if a.operations.Token(name) != cp.tokens[name] {
			return fmt.Errorf("surgery reservation changed for %q", name)
		}
	}
	for name, tok := range cp.tokens {
		if a.operations.Token(name) != tok {
			return fmt.Errorf("surgery reservation changed for %q", name)
		}
	}
	keep := make(map[string]*model.TaskRecord, len(committed))
	for _, name := range committed {
		r := a.tasks[name]
		if r == nil || !r.PlanRegistered {
			return fmt.Errorf("task %q has no committed plan", name)
		}
		keep[name] = model.CloneTask(r)
	}
	restored := cloneTasks(cp.tasks)
	if restored == nil {
		restored = make(map[string]*model.TaskRecord)
	}
	order := slices.Clone(cp.order)
	for _, name := range a.taskOrder {
		if r, ok := keep[name]; ok {
			restored[name] = r
			if !slices.Contains(order, name) {
				order = append(order, name)
			}
		}
	}
	a.tasks, a.taskOrder = restored, order
	if cp.hasMeta && a.meta != nil {
		if len(keep) == 0 {
			a.meta.Height = cp.height
			a.meta.NexumPlanHead = cp.planHead
		}
		a.meta.UpdatedAt = cp.updatedAt
		a.meta.Archived = cp.archived
		a.meta.Paused = cp.paused
	}
	for _, prior := range cp.memberSubs {
		_, _ = a.ReplaceMemberSubscriptions(prior.expected, prior.subscriptions)
	}
	cp.used = true
	return nil
}
func surgeryEditable(r *model.TaskRecord) bool {
	return r != nil && r.Lease == nil && IsSurgeryEditableStatus(r.Status)
}

// AllTasksTerminal reports whether the aggregate has at least one task and
// every ordered task is in a terminal status.
func (a *Aggregate) AllTasksTerminal() bool {
	if a == nil || len(a.taskOrder) == 0 {
		return false
	}
	for _, tn := range a.taskOrder {
		t := a.tasks[tn]
		if t == nil {
			continue
		}
		if !IsTaskTerminalStatus(t.Status) {
			return false
		}
	}
	return true
}

// CompleteSurgeryTask applies only a signed lifecycle transition. Authority and
// signature verification belong to the commitment adapter; identity, status,
// reservation and receipt/transition binding are enforced again by the owner.
func (a *Aggregate) CompleteSurgeryTask(name string, expected TaskVersion, receipt *model.TaskLifecycleReceipt) (*model.TaskRecord, error) {
	r, err := a.requireTaskVersion(name, expected, 0)
	if err != nil {
		return nil, err
	}
	if receipt == nil || receipt.TaskName != name || receipt.TaskID != r.TaskID || receipt.FromStatus != r.Status || receipt.Signature == "" || receipt.Timestamp.IsZero() {
		return nil, fmt.Errorf("lifecycle receipt does not bind task %q", name)
	}
	switch receipt.ToStatus {
	case model.TaskStatusSkipped:
		if !surgeryEditable(r) {
			return nil, fmt.Errorf("task %q is not editable", name)
		}
	case model.TaskStatusSuperseded:
		if !surgeryEditable(r) && r.Status != model.TaskStatusRejected {
			return nil, fmt.Errorf("task %q is not editable", name)
		}
	case model.TaskStatusBypassed:
		if r.Status != model.TaskStatusWaitingDeps && r.Status != model.TaskStatusWaitingGate && r.Status != model.TaskStatusBlocked {
			return nil, fmt.Errorf("task %q cannot be bypassed", name)
		}
	case model.TaskStatusCancelled:
		if IsTaskTerminalStatus(r.Status) {
			return nil, fmt.Errorf("task %q is already terminal", name)
		}
	default:
		return nil, fmt.Errorf("unsupported surgery transition %q", receipt.ToStatus)
	}
	if receipt.ToStatus == model.TaskStatusCancelled || receipt.ToStatus == model.TaskStatusSuperseded {
		r.Lease = nil
	}
	r.PendingReclaim = nil
	r.HoldReason = ""
	r.PreHoldStatus = ""
	if receipt.ToStatus == model.TaskStatusSkipped || receipt.ToStatus == model.TaskStatusSuperseded {
		r.SupersededBy = slices.Clone(receipt.SupersededBy)
	}
	if receipt.ToStatus == model.TaskStatusBypassed {
		r.BypassedByTask = receipt.BypassedByTask
		r.BypassedByGate = receipt.BypassedByGate
	}
	SetTaskStatus(r, receipt.ToStatus, receipt.Timestamp)
	r.ResolutionOutcome = receipt.ToStatus
	r.ResolutionReason = receipt.Reason
	r.UpdatedAt = receipt.Timestamp
	r.LifecycleReceipt = model.CloneTaskLifecycleReceiptPtr(receipt)
	return model.CloneTask(r), nil
}
func (a *Aggregate) RewireSurgeryTask(name string, expected TaskVersion, deps []model.PendingTaskDep, gates []model.TaskGateDepSpec, now time.Time) (*model.TaskRecord, error) {
	r, err := a.requireTaskVersion(name, expected, 0)
	if err != nil {
		return nil, err
	}
	if !surgeryEditable(r) {
		return nil, fmt.Errorf("task %q is not editable", name)
	}
	r.PendingDeps = slices.Clone(deps)
	r.GateDeps = slices.Clone(gates)
	r.UpdatedAt = now
	return model.CloneTask(r), nil
}

type SurgeryTaskEdit struct {
	Purpose, AcceptanceCriteria              string
	OwnedPaths, ReadPaths, RequiredWitnesses []string
	ReadOnly, HeavyCompute                   bool
	HeavyComputeExplicit                     bool
	CostTier                                 string
	Now                                      time.Time
}

func (a *Aggregate) EditSurgeryTask(name string, expected TaskVersion, in SurgeryTaskEdit) (*model.TaskRecord, error) {
	r, err := a.requireTaskVersion(name, expected, 0)
	if err != nil {
		return nil, err
	}
	isRejected := r.Status == model.TaskStatusRejected
	if (!surgeryEditable(r) && !(isRejected && r.PendingReclaim == nil)) || in.Purpose == "" || in.AcceptanceCriteria == "" {
		return nil, fmt.Errorf("invalid surgery edit for %q", name)
	}
	if isRejected && (in.Purpose != r.Purpose || in.AcceptanceCriteria != r.AcceptanceCriteria) {
		return nil, fmt.Errorf("cannot change purpose or acceptance_criteria on rejected task %q", name)
	}
	r.Purpose = in.Purpose
	r.AcceptanceCriteria = in.AcceptanceCriteria
	r.OwnedPaths = slices.Clone(in.OwnedPaths)
	r.ReadPaths = slices.Clone(in.ReadPaths)
	r.RequiredWitnesses = slices.Clone(in.RequiredWitnesses)
	r.ReadOnly = in.ReadOnly
	r.HeavyCompute = in.HeavyCompute
	r.HeavyComputeExplicit = in.HeavyComputeExplicit
	r.CostTier = in.CostTier
	r.UpdatedAt = in.Now
	return model.CloneTask(r), nil
}
func (a *Aggregate) HoldSurgeryTask(name string, expected TaskVersion, reason string, now time.Time) (*model.TaskRecord, error) {
	r, err := a.requireTaskVersion(name, expected, 0)
	if err != nil {
		return nil, err
	}
	if !surgeryEditable(r) {
		return nil, fmt.Errorf("task %q cannot be held", name)
	}
	if r.Status != model.TaskStatusWaitingHold {
		r.PreHoldStatus = r.Status
	}
	r.HoldReason = reason
	SetTaskStatus(r, model.TaskStatusWaitingHold, now)
	r.UpdatedAt = now
	return model.CloneTask(r), nil
}
func (a *Aggregate) ResumeSurgeryTask(name string, expected TaskVersion, now time.Time) (*model.TaskRecord, error) {
	r, err := a.requireTaskVersion(name, expected, 0)
	if err != nil {
		return nil, err
	}
	if r.Status != model.TaskStatusWaitingHold {
		return nil, fmt.Errorf("task %q is not held", name)
	}
	r.HoldReason = ""
	r.PreHoldStatus = ""
	SetTaskStatus(r, model.TaskStatusWaitingDeps, now)
	r.UpdatedAt = now
	return model.CloneTask(r), nil
}
func (a *Aggregate) DeclareSplitTasks(parent string, expected TaskVersion, tasks []*model.TaskRecord) error {
	r, err := a.requireTaskVersion(parent, expected, 0)
	if err != nil {
		return err
	}
	if !surgeryEditable(r) {
		return fmt.Errorf("parent %q is not editable", parent)
	}
	for _, r := range tasks {
		if r == nil || r.SupersededFrom != parent || r.PlanRegistered || r.TaskID != "" || r.Status != model.TaskStatusWaitingDeps {
			return fmt.Errorf("invalid split declaration")
		}
	}
	oldOrder := slices.Clone(a.taskOrder)
	if err := a.DeclareTasks(tasks); err != nil {
		return err
	}
	order := make([]string, 0, len(a.taskOrder))
	inserted := false
	for _, name := range oldOrder {
		order = append(order, name)
		if name == parent {
			for _, r := range tasks {
				order = append(order, r.Name)
			}
			inserted = true
		}
	}
	if !inserted {
		for _, r := range tasks {
			order = append(order, r.Name)
		}
	}
	a.taskOrder = order
	return nil
}
func (a *Aggregate) ReanchorSurgeryTask(in TaskPlanRegistration, priorTaskID string, revision int) (*model.TaskRecord, error) {
	r, err := a.requireTaskVersion(in.Name, in.Expected, 0)
	if err != nil {
		return nil, err
	}
	expectedRevision := r.SpecRevision
	if r.PlanRegistered {
		expectedRevision++
		if priorTaskID != r.TaskID {
			return nil, fmt.Errorf("prior task ID changed for %q", in.Name)
		}
	} else if priorTaskID != "" {
		return nil, fmt.Errorf("unregistered task has prior ID")
	}
	if revision != expectedRevision || in.TaskID == "" || in.Now.IsZero() {
		return nil, fmt.Errorf("invalid plan revision for %q", in.Name)
	}
	if priorTaskID != "" && !slices.Contains(r.PriorTaskIDs, priorTaskID) {
		r.PriorTaskIDs = append(r.PriorTaskIDs, priorTaskID)
	}
	r.SpecRevision = revision
	r.TaskID = in.TaskID
	r.PlanRegistered = true
	next, changed := ApplyReadiness(r, in.Pinned, !in.Planned, in.GatesReady, in.GateMismatch, in.Now)
	if !changed {
		next = model.CloneTask(r)
	}
	next.UpdatedAt = in.Now
	a.tasks[in.Name] = next
	return model.CloneTask(next), nil
}

// ResolveSurgeryDependencies resolves a detached input against owner state.
func (a *Aggregate) ResolveSurgeryDependencies(rec *model.TaskRecord) ([]nex.TaskDependency, bool, string, bool, error) {
	return ResolveDependencies(a.tasks, rec)
}

func (a *Aggregate) RefreshSurgeryReadiness(name string, expected TaskVersion, pinned []nex.TaskDependency, depsReady, gatesReady, mismatch bool, now time.Time) (*model.TaskRecord, bool, error) {
	next, changed, err := a.RefreshTaskReadiness(name, expected, 0, pinned, depsReady, gatesReady, mismatch, now)
	if err != nil || !changed {
		return next, changed, err
	}
	a.tasks[name].UpdatedAt = now
	return model.CloneTask(a.tasks[name]), true, nil
}
