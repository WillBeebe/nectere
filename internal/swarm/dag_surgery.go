package swarm

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

// SkipTaskRequest marks a pending/unclaimed/waiting task skipped or superseded.
type SkipTaskRequest struct {
	SwarmID      string   `json:"swarm_id"`
	CallerConvID string   `json:"caller_conv_id"`
	TaskName     string   `json:"task_name"`
	Reason       string   `json:"reason,omitempty"`
	SupersededBy []string `json:"superseded_by,omitempty"`
	Cascade      bool     `json:"cascade,omitempty"`
	DryRun       bool     `json:"dry_run,omitempty"`
}

// CancelTaskRequest cancels an active, reported, reviewed, or waiting task, releasing
// its path leases immediately and stopping local or remote worker execution.
type CancelTaskRequest struct {
	SwarmID      string `json:"swarm_id"`
	CallerConvID string `json:"caller_conv_id"`
	TaskName     string `json:"task_name"`
	Reason       string `json:"reason,omitempty"`
	Cascade      bool   `json:"cascade,omitempty"`
	DryRun       bool   `json:"dry_run,omitempty"`
}

// SplitTaskRequest atomically decomposes a task into N replacement subtasks,
// marks the original task superseded, and rewires downstream waiting tasks.
type SplitTaskRequest struct {
	SwarmID          string              `json:"swarm_id"`
	CallerConvID     string              `json:"caller_conv_id"`
	TaskName         string              `json:"task_name"`
	Subtasks         []CreateTaskRequest `json:"subtasks"`
	RewireDownstream *bool               `json:"rewire_downstream,omitempty"` // default true
	RewireTo         []string            `json:"rewire_to,omitempty"`         // defaults to terminal leaf subtasks
	Reason           string              `json:"reason,omitempty"`
	DryRun           bool                `json:"dry_run,omitempty"`
}

// SplitTaskResult captures the superseded original task, created replacement
// subtasks, and any downstream tasks whose dependencies were rewired.
type SplitTaskResult = lifecycle.SplitTaskResult

// RewireTaskRequest modifies PendingDeps and/or GateDeps on a non-terminal
// unclaimed/waiting/held task with DFS cycle checks and PlanRevision re-anchoring.
type RewireTaskRequest struct {
	SwarmID          string            `json:"swarm_id"`
	CallerConvID     string            `json:"caller_conv_id"`
	TaskName         string            `json:"task_name"`
	DependsOn        []PendingTaskDep  `json:"depends_on,omitempty"`
	ReplaceDependsOn bool              `json:"replace_depends_on,omitempty"`
	GateDependencies []TaskGateDepSpec `json:"gate_dependencies,omitempty"`
	ReplaceGateDeps  bool              `json:"replace_gate_deps,omitempty"`
	Reason           string            `json:"reason,omitempty"`
	DryRun           bool              `json:"dry_run,omitempty"`
}

// UpdateTaskRequest updates scope, paths, witnesses, or cost metadata on a
// non-terminal unclaimed/waiting/held task before claim.
type UpdateTaskRequest struct {
	SwarmID            string   `json:"swarm_id"`
	CallerConvID       string   `json:"caller_conv_id"`
	TaskName           string   `json:"task_name"`
	OwnedPaths         []string `json:"owned_paths,omitempty"`
	ReadPaths          []string `json:"read_paths,omitempty"`
	ReadOnly           *bool    `json:"read_only,omitempty"`
	Purpose            *string  `json:"purpose,omitempty"`
	AcceptanceCriteria *string  `json:"acceptance_criteria,omitempty"`
	Witnesses          []string `json:"required_witnesses,omitempty"`
	CostTier           *string  `json:"cost_tier,omitempty"`
	HeavyCompute       *bool    `json:"heavy_compute,omitempty"`
	Reason             string   `json:"reason,omitempty"`
	DryRun             bool     `json:"dry_run,omitempty"`
}

// HoldTaskRequest places an unclaimed/waiting task on hold or resumes it.
type HoldTaskRequest struct {
	SwarmID      string `json:"swarm_id"`
	CallerConvID string `json:"caller_conv_id"`
	TaskName     string `json:"task_name"`
	Reason       string `json:"reason,omitempty"`
	DryRun       bool   `json:"dry_run,omitempty"`
}

// DagSurgeryPreview captures the deterministic dry-run outcome and impact of a
// DAG surgery operation simulated inside surgeryTx and rolled back with zero mutations.
type DagSurgeryPreview = lifecycle.DagSurgeryPreview

func cloneTaskForSurgery(t *TaskRecord) *TaskRecord {
	return cloneTask(t)
}

func allTasksTerminalWithSurgeryLocked(ls *liveSwarm) bool {
	return ls != nil && ls.aggregate.Hydrated() && ls.aggregate.AllTasksTerminal()
}

// unresolvedRejectedOnlyLocked returns the ordered names of rejected tasks (and
// any downstream waiting_deps tasks) when at least one task is rejected without
// a pending reclaim and no other active, reported, reviewed, unclaimed,
// waiting_gate, waiting_paths, waiting_hold, or pending-reclaim task remains to
// make autonomous progress.
func (ls *liveSwarm) unresolvedRejectedOnlyLocked() (rejected []string, blockedDeps []string) {
	if ls == nil || !ls.aggregate.Hydrated() {
		return nil, nil
	}
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		switch {
		case t.Status == TaskStatusRejected:
			if t.PendingReclaim != nil {
				return nil, nil
			}
			rejected = append(rejected, t.Name)
		case t.Status == TaskStatusWaitingDeps:
			blockedDeps = append(blockedDeps, t.Name)
		case !IsTaskTerminalStatus(t.Status):
			return nil, nil
		}
	}
	if len(rejected) == 0 {
		return nil, nil
	}
	return rejected, blockedDeps
}

func (ls *liveSwarm) appendSwarmRejectedWakeIfStalledLocked(wakes []wakeRequest, latestTask, latestAction string) []wakeRequest {
	if !ls.aggregate.AutoSettle() || ls.hasOpenAccordsLocked() {
		return wakes
	}
	rejected, blockedDeps := ls.unresolvedRejectedOnlyLocked()
	if len(rejected) == 0 {
		return wakes
	}
	coordMem := ls.aggregate.Member(RoleCoordinator)
	if coordMem == nil || coordMem.State == MemberStateKilled || coordMem.ConversationID == "" {
		return wakes
	}
	for _, wk := range wakes {
		if wk.memberName == RoleCoordinator && (strings.Contains(wk.actionPrompt, "SWARM COMPLETE") || strings.Contains(wk.actionPrompt, "SWARM NEEDS ATTENTION")) {
			return wakes
		}
	}
	depNote := ""
	if len(blockedDeps) > 0 {
		depNote = fmt.Sprintf(" (%d downstream waiting_deps: %s)", len(blockedDeps), strings.Join(blockedDeps, ", "))
	}
	reason := fmt.Sprintf("no active or pending tasks remain (%d rejected task(s): %s)", len(rejected), strings.Join(rejected, ", "))
	prompt := fmt.Sprintf("- SWARM NEEDS ATTENTION: no active or pending tasks remain (latest %s: %q); %d rejected task(s) await action: %s%s. Revise/reclaim via `nex_task_mutate(action=\"update\")` + `nex_task_claim`, supersede/cancel via `nex_task_resolve(outcome=\"supersede\"|\"cancel\")`, or close via `nex_worker_manage(action=\"finish\", status=\"completed\"|\"cancelled\", kill_members=true)`.", latestAction, latestTask, len(rejected), strings.Join(rejected, ", "), depNote)
	return append(wakes, wakeRequest{
		swarmID:      ls.aggregate.SwarmID(),
		memberName:   RoleCoordinator,
		convID:       coordMem.ConversationID,
		modelEnum:    coordMem.ModelEnum,
		seq:          ls.aggregate.BoardSeq(),
		reason:       reason,
		actionPrompt: prompt,
		urgent:       true,
		commitment:   true,
	})
}

func (ls *liveSwarm) readyHeldTasksOnlyLocked() []string {
	if ls == nil || !ls.aggregate.Hydrated() {
		return nil
	}
	var heldReady []string
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		if t.PendingReclaim != nil {
			return nil
		}
		switch t.Status {
		case TaskStatusWaitingHold:
			if ls.heldTaskDepsReadyLocked(t) {
				heldReady = append(heldReady, t.Name)
			}
		case TaskStatusWaitingDeps, TaskStatusRejected:
			// Downstream waiting_deps or rejected tasks without pending reclaim cannot advance autonomously.
		default:
			if !IsTaskTerminalStatus(t.Status) {
				return nil
			}
		}
	}
	return heldReady
}

func (ls *liveSwarm) appendSwarmHeldWakeIfStalledLocked(wakes []wakeRequest, latestTask, latestAction string) []wakeRequest {
	if !ls.aggregate.AutoSettle() || ls.hasOpenAccordsLocked() {
		return wakes
	}
	held := ls.readyHeldTasksOnlyLocked()
	if len(held) == 0 {
		return wakes
	}
	coordMem := ls.aggregate.Member(RoleCoordinator)
	if coordMem == nil || coordMem.State == MemberStateKilled || coordMem.ConversationID == "" {
		return wakes
	}
	for _, wk := range wakes {
		if wk.memberName == RoleCoordinator && (strings.Contains(wk.actionPrompt, "SWARM COMPLETE") ||
			strings.Contains(wk.actionPrompt, "SWARM NEEDS ATTENTION") ||
			strings.Contains(wk.actionPrompt, "SWARM HELD")) {
			return wakes
		}
	}
	heldList := strings.Join(held, ", ")
	reason := fmt.Sprintf("no active or unclaimed tasks remain (%d ready waiting_hold task(s): %s)", len(held), heldList)
	prompt := fmt.Sprintf("- SWARM HELD: no active, reported, reviewed, unclaimed, or pending-reclaim tasks remain (latest %s: %q); %d held task(s) have all dependencies satisfied and await resume: %s. Resume via `nex_task_mutate(action=\"resume\", task_name=\"...\")` or cancel/finish if no longer needed.",
		latestAction, latestTask, len(held), heldList)
	return append(wakes, wakeRequest{
		swarmID:      ls.aggregate.SwarmID(),
		memberName:   RoleCoordinator,
		convID:       coordMem.ConversationID,
		modelEnum:    coordMem.ModelEnum,
		seq:          ls.aggregate.BoardSeq(),
		deliveryKey:  fmt.Sprintf("swarm-held-%s-%d", ls.aggregate.SwarmID(), ls.aggregate.BoardSeq()),
		reason:       reason,
		actionPrompt: prompt,
		urgent:       true,
		commitment:   true,
	})
}

func (ls *liveSwarm) appendSwarmCompleteWakeIfDoneLocked(wakes []wakeRequest, latestTask string) []wakeRequest {
	if !ls.aggregate.AutoSettle() || ls.hasOpenAccordsLocked() {
		return wakes
	}
	if !allTasksTerminalWithSurgeryLocked(ls) {
		wakes = ls.appendSwarmRejectedWakeIfStalledLocked(wakes, latestTask, "terminal update")
		return ls.appendSwarmHeldWakeIfStalledLocked(wakes, latestTask, "terminal update")
	}
	coordMem := ls.aggregate.Member(RoleCoordinator)
	if coordMem == nil || coordMem.State == MemberStateKilled || coordMem.ConversationID == "" {
		return wakes
	}
	for _, wk := range wakes {
		if wk.memberName == RoleCoordinator && strings.Contains(wk.actionPrompt, "SWARM COMPLETE") {
			return wakes
		}
	}
	stats := ls.aggregate.EffectiveTaskStats()
	return append(wakes, wakeRequest{
		swarmID:      ls.aggregate.SwarmID(),
		memberName:   RoleCoordinator,
		convID:       coordMem.ConversationID,
		modelEnum:    coordMem.ModelEnum,
		seq:          ls.aggregate.BoardSeq(),
		reason:       fmt.Sprintf("all %d tasks terminal (%d/%d accepted, %d skipped)", stats.TotalTasks, stats.Accepted, stats.EffectiveTotal, stats.Skipped),
		actionPrompt: fmt.Sprintf("- SWARM COMPLETE: all %d tasks are now terminal (%d/%d accepted, %d omitted/skipped; latest: %q). Inspect outputs and close via `nex_worker_manage(action=\"finish\", status=\"completed\", kill_members=true)`.", stats.TotalTasks, stats.Accepted, stats.EffectiveTotal, stats.Skipped, latestTask),
		urgent:       true,
		commitment:   true,
	})
}

func canPerformDagSurgery(mem *MemberRecord) bool {
	return lifecycle.CanPerformDagSurgery(mem)
}

func normalizeOnSkipMode(raw string) (string, error) {
	return lifecycle.NormalizeOnSkipMode(raw)
}

func (ls *liveSwarm) resolveDepsWithOnSkipLocked(rec *TaskRecord) (pinned []nex.TaskDependency, ready bool, hardDeadBy string, softSkipped bool, err error) {
	return ls.aggregate.ResolveSurgeryDependencies(rec)
}

func validateSurgeryWitnessesLocked(ls *liveSwarm, callerRec *MemberRecord, rawWitnesses []string, taskLabel, taskName string, requirePermOnEmpty bool) ([]string, error) {
	var cleaned []string
	for _, w := range rawWitnesses {
		wn := normalizeMemberName(w)
		if wn != "" && !slices.Contains(cleaned, wn) {
			cleaned = append(cleaned, wn)
		}
	}
	if (requirePermOnEmpty || len(cleaned) > 0) && !MemberCanAssignWitnesses(callerRec) {
		return nil, fmt.Errorf("nexum independence violation: only coordinator (or %s permit) may set required_witnesses on %s %q", PermitAssignWitnesses, taskLabel, taskName)
	}
	for _, wn := range cleaned {
		if wn == RoleCoordinator && ls.depth > 0 {
			return nil, fmt.Errorf("nexum independence violation: @coordinator cannot witness child %s %q", taskLabel, taskName)
		}
		if wm := ls.aggregate.Member(wn); wm != nil && (wm.Role == RolePlanner || IsAttenuatedSubRole(wm.Role)) {
			return nil, fmt.Errorf("nexum independence violation: %s @%s cannot witness %s %q", wm.Role, wn, taskLabel, taskName)
		}
	}
	return cleaned, nil
}

// surgeryTx pairs an aggregate-owned SurgeryCheckpoint with facade dirty-set
// tracking so any error or dry-run rolls back uncommitted state cleanly.
type surgeryTx struct {
	ls         *liveSwarm
	checkpoint *lifecycle.SurgeryCheckpoint
	dirtySet   SwarmDirtySet
}

func cloneStructKeySet(src map[string]struct{}) map[string]struct{} {
	if src == nil {
		return nil
	}
	cp := make(map[string]struct{}, len(src))
	for k := range src {
		cp[k] = struct{}{}
	}
	return cp
}

func cloneDirtySetSnapshot(d SwarmDirtySet) SwarmDirtySet {
	return SwarmDirtySet{
		All:            d.All,
		Meta:           d.Meta,
		Members:        cloneStructKeySet(d.Members),
		CursorMembers:  cloneStructKeySet(d.CursorMembers),
		DeletedMembers: cloneStructKeySet(d.DeletedMembers),
		Tasks:          cloneStructKeySet(d.Tasks),
		DeletedTasks:   cloneStructKeySet(d.DeletedTasks),
		Accords:        cloneStructKeySet(d.Accords),
		DeletedAccords: cloneStructKeySet(d.DeletedAccords),
	}
}

// ensureSurgeryTasksAvailableLocked rejects overlap with a commitment that has
// released ls.mu for external I/O. Surgery keeps ls.mu through signing, plan
// writes and state installation, so this check and the affected-set calculation
// are atomic; no second reservation registry or cancellation precedence is used.
func (ls *liveSwarm) ensureSurgeryTasksAvailableLocked(taskName string, sweep bool) error {
	return ls.aggregate.EnsureSurgeryTasksAvailable(taskName, sweep)
}

func (ls *liveSwarm) beginSurgeryTxLocked() *surgeryTx {
	return &surgeryTx{
		ls:         ls,
		checkpoint: ls.aggregate.BeginSurgery(),
		dirtySet:   cloneDirtySetSnapshot(ls.dirtySet),
	}
}

// rollbackLocked restores the aggregate and dirtySet to the pre-surgery snapshot.
// Any tasks in keepCommitted (those already anchored into GoalStore by an earlier
// PlanRevision chunk) preserve their committed TaskSpec metadata so the aggregate
// stays aligned with GoalStore.
func (tx *surgeryTx) rollbackLocked(keepCommitted []string) {
	if tx == nil || tx.ls == nil || !tx.ls.aggregate.Hydrated() {
		return
	}
	ls := tx.ls
	var names []string
	seen := make(map[string]bool, len(keepCommitted))
	for _, tn := range keepCommitted {
		if tn != "" && !seen[tn] {
			seen[tn] = true
			names = append(names, tn)
		}
	}
	if err := ls.aggregate.RollbackSurgery(tx.checkpoint, names); err != nil {
		return
	}
	if len(names) == 0 {
		ls.dirtySet = cloneDirtySetSnapshot(tx.dirtySet)
	} else {
		ls.dirtySet.MarkMeta()
		for _, tn := range names {
			ls.dirtySet.MarkTask(tn)
		}
	}
}

func (m *Manager) applyTaskReadyTransitionLocked(ls *liveSwarm, rec *TaskRecord, pinned []nex.TaskDependency, depsReady bool, now time.Time, syncPath bool) {
	gatesReady, mismatch := ls.evaluateGateDepsLocked(rec)
	next, changed, err := ls.aggregate.RefreshSurgeryReadiness(rec.Name, lifecycle.VersionOf(rec), pinned, depsReady, gatesReady, mismatch, now)
	if err != nil || !changed {
		return
	}
	*rec = *next
	if syncPath && m != nil && m.pathIndex != nil {
		if ls.aggregate.AutoDispatch() && rec.Status == TaskStatusUnclaimed && (len(rec.OwnedPaths) > 0 || len(rec.ReadPaths) > 0) {
			m.pathIndex.RegisterWaitingTask(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(rec, ""))
		} else if rec.Status != TaskStatusUnclaimed {
			m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), rec.Name)
		}
	}
}

func (m *Manager) commitSurgeryPathIndexLocked(ls *liveSwarm, releaseNames []string, syncTasks []*TaskRecord) []string {
	if ls == nil || m == nil || m.pathIndex == nil {
		return nil
	}
	var affected []string
	releasedSet := make(map[string]bool, len(releaseNames))
	for _, tn := range releaseNames {
		if tn == "" || releasedSet[tn] {
			continue
		}
		releasedSet[tn] = true
		sws := m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), tn)
		for _, sid := range sws {
			if !slices.Contains(affected, sid) {
				affected = append(affected, sid)
			}
		}
	}
	seenSync := make(map[string]bool, len(syncTasks))
	for _, rec := range syncTasks {
		if rec == nil || seenSync[rec.Name] || releasedSet[rec.Name] {
			continue
		}
		seenSync[rec.Name] = true
		if ls.aggregate.AutoDispatch() && rec.Status == TaskStatusUnclaimed && (len(rec.OwnedPaths) > 0 || len(rec.ReadPaths) > 0) {
			m.pathIndex.RegisterWaitingTask(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(rec, ""))
		} else if rec.Status != TaskStatusUnclaimed || ls.aggregate.AutoDispatch() && rec.Status == TaskStatusWaitingHold {
			sws := m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), rec.Name)
			for _, sid := range sws {
				if !slices.Contains(affected, sid) {
					affected = append(affected, sid)
				}
			}
		}
	}
	if len(affected) > 0 {
		m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
	}
	return affected
}

// applySurgeryPlanRevisionsLocked registers new tasks and/or re-anchors modified
// PlanRegistered tasks in GoalStore in topological order (<=256 tasks per PlanRevision)
// so GoalPlanVerified stays true across SplitTask, RewireTask, UpdateTask, and soft-skip unlocks.
func (m *Manager) applySurgeryPlanRevisionsLocked(ls *liveSwarm, candidateNames []string, reanchorNames map[string]bool, reqTag string) ([]string, []*TaskRecord, error) {
	if len(candidateNames) == 0 {
		return nil, nil, nil
	}
	for _, name := range candidateNames {
		if name != "" && ls.aggregate.TaskOperationToken(name) != 0 {
			return nil, nil, fmt.Errorf("task %q has another operation already in progress", name)
		}
	}

	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return nil, nil, fmt.Errorf("missing coordinator identity: %w", err)
	}

	items, err := ls.aggregate.PlanSurgeryRevisions(candidateNames, reanchorNames, coordPub, taskAcceptanceHash)
	if err != nil {
		return nil, nil, err
	}
	if len(items) == 0 {
		return nil, nil, nil
	}

	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		return nil, nil, fmt.Errorf("acquire swarm stores for DAG surgery plan revision: %w", sErr)
	}
	defer releaseStores()

	var appliedNames []string
	var appliedRecs []*TaskRecord
	for start := 0; start < len(items); start += maxNexumPlanRevisionTasks {
		end := min(start+maxNexumPlanRevisionTasks, len(items))
		chunk := items[start:end]
		specs := make([]nex.TaskSpec, len(chunk))
		for i, item := range chunk {
			specs[i] = item.Spec
		}
		nextHeight := ls.aggregate.Height() + 1
		request := fmt.Sprintf("%s-%s-h%d-b%d", nonEmpty(reqTag, "surgery"), chunk[0].TaskName, nextHeight, ls.aggregate.BoardSeq()+1)
		reqID := sanitizeName(request)
		if strings.HasPrefix(reqTag, plannerEditPrefix) {
			// Preserve the revision and board counters even for long task names.
			reqID = plannerRequestID(plannerEditPrefix, request)
		}
		rev := nex.PlanRevision{
			GoalID:    ls.aggregate.NexumGoalID(),
			Head:      ls.aggregate.NexumPlanHead(),
			Planner:   coordPub.ID(),
			RequestID: reqID,
			Tasks:     specs,
		}
		newHead, aErr := stores.Goals.Apply(rev, nex.Sign(coordID, nex.PlanSignatureDomain, rev))
		if aErr != nil {
			return appliedNames, appliedRecs, fmt.Errorf("nexum GoalStore.Apply(%s): %w", reqID, aErr)
		}
		// Record the committed revision and task IDs before attempting the next chunk.
		ls.aggregate.AdvanceCommitmentHeight(nextHeight)
		ls.aggregate.InstallPlanHead(newHead)
		now := time.Now().UTC()
		for _, item := range chunk {
			cur := ls.aggregate.Task(item.TaskName)
			gatesReady, mismatch := ls.evaluateGateDepsLocked(cur)
			next, err := ls.aggregate.ReanchorSurgeryTask(lifecycle.TaskPlanRegistration{
				Name:         item.TaskName,
				Expected:     item.Expected,
				TaskID:       item.Spec.ID(),
				Pinned:       item.Pinned,
				Planned:      item.Planned,
				GatesReady:   gatesReady,
				GateMismatch: mismatch,
				Now:          now,
			}, item.PriorTaskID, item.NewSpecRevision)
			if err != nil {
				return appliedNames, appliedRecs, err
			}
			ls.dirtySet.MarkTask(item.TaskName)
			appliedNames = append(appliedNames, item.TaskName)
			appliedRecs = append(appliedRecs, next)
		}
		if stores.ShardedGoals != nil {
			if shErr := WrapShardedGoalStore(stores.ShardedGoals, "swarm").PutSpecsBatch(specs); shErr != nil {
				return appliedNames, appliedRecs, fmt.Errorf("nexum ShardedGoalStore.PutSpecsBatch(%s): %w", reqID, shErr)
			}
		}
	}
	return appliedNames, appliedRecs, nil
}

// autoBypassDeadBranchesLocked transitions any waiting_deps or waiting_gate task
// whose hard upstream dep (on_skip != "continue") reached a dead/failed/skipped state
// or whose Accord gate resolved to a losing option/phase into terminal TaskStatusBypassed
// with a signed TaskLifecycleReceipt.
func (m *Manager) autoBypassDeadBranchesLocked(ls *liveSwarm, actor, reason string, now time.Time) []string {
	byp, err := m.autoBypassDeadBranchesErrLocked(ls, actor, reason, now, true)
	if err != nil {
		return nil
	}
	return byp
}

func (m *Manager) autoBypassDeadBranchesErrLocked(ls *liveSwarm, actor, reason string, now time.Time, syncSideEffects bool) ([]string, error) {
	if ls == nil || !ls.aggregate.Hydrated() {
		return nil, nil
	}
	ts := now.UTC()
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	// Work across iterative fixpoint passes backed by an aggregate checkpoint so
	// any signing error fails closed with zero partial mutations.
	checkpoint := ls.aggregate.BeginSurgery()
	var bypassed []string
	order := ls.aggregate.TaskOrder()
	for pass := 0; pass < len(order)+1; pass++ {
		changed := false
		for _, tn := range order {
			cand, ok := ls.aggregate.EvaluateSurgeryBypass(tn, reason)
			if !ok {
				continue
			}
			receipt, rErr := ls.signLifecycleReceiptWithTargetsLocked(
				actor, cand.TaskName, cand.TaskID, cand.FromStatus, TaskStatusBypassed, cand.Reason,
				nil, cand.BypassedByTask, cand.BypassedByGate, ts,
			)
			if rErr != nil {
				_ = ls.aggregate.RollbackSurgery(checkpoint, nil)
				return nil, rErr
			}
			if _, err := ls.aggregate.CompleteSurgeryTask(cand.TaskName, cand.Expected, receipt); err != nil {
				_ = ls.aggregate.RollbackSurgery(checkpoint, nil)
				return nil, err
			}
			bypassed = append(bypassed, cand.TaskName)
			changed = true
		}
		if !changed {
			break
		}
	}
	for _, tn := range bypassed {
		ls.dirtySet.MarkTask(tn)
		if syncSideEffects {
			if m != nil && m.pathIndex != nil {
				m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), tn)
			}
			ls.pruneTaskSubscriptionsLocked(tn)
		}
	}
	return bypassed, nil
}

// unlockSurgeryDownstreamLocked re-evaluates waiting_deps tasks when an upstream
// task is skipped/superseded/cancelled, unlocking on_skip="continue" tasks cleanly
// and re-anchoring their GoalStore TaskSpecs without the skipped edge when needed.
func (m *Manager) unlockSurgeryDownstreamLocked(ls *liveSwarm, now time.Time, syncPath bool) (unlocked []string, syncTasks []*TaskRecord, committed []string, err error) {
	return m.unlockSurgeryDownstreamWithModeLocked(ls, now, syncPath, false)
}

func (m *Manager) unlockSurgeryDownstreamWithModeLocked(ls *liveSwarm, now time.Time, syncPath, dryRun bool) (unlocked []string, syncTasks []*TaskRecord, committed []string, err error) {
	if ls == nil || !ls.aggregate.Hydrated() {
		return nil, nil, nil, nil
	}
	var needReanchor []string
	var legacyCandidates []*TaskRecord
	var directReady []lifecycle.SurgeryUnlockCandidate

	for _, cand := range ls.aggregate.PlanSurgeryDownstreamUnlocks() {
		if dryRun {
			directReady = append(directReady, cand)
			unlocked = append(unlocked, cand.TaskName)
			continue
		}
		if !cand.PlanRegistered {
			legacyCandidates = append(legacyCandidates, ls.aggregate.Task(cand.TaskName))
			continue
		}
		reanchored := false
		if cand.SoftSkipped && m != nil {
			stores, _, releaseStores, sErr := ls.residency.Acquire()
			if sErr != nil {
				return unlocked, syncTasks, committed, fmt.Errorf("acquire swarm stores for soft-skip check: %w", sErr)
			}
			ts, tErr := stores.Goals.Task(ls.aggregate.NexumGoalID(), cand.TaskID)
			releaseStores()
			if tErr != nil {
				return unlocked, syncTasks, committed, fmt.Errorf("load GoalStore TaskSpec %q for soft-skip re-anchor: %w", cand.TaskName, tErr)
			}
			reanchored = ls.aggregate.TaskSpecHasOmittedSoftDep(cand.TaskName, ts)
		}
		if reanchored {
			needReanchor = append(needReanchor, cand.TaskName)
		} else {
			directReady = append(directReady, cand)
		}
		unlocked = append(unlocked, cand.TaskName)
	}

	if !dryRun && len(needReanchor) > 0 {
		expanded := ls.aggregate.CollectDownstreamReanchorSet(needReanchor)
		reanchorSet := make(map[string]bool, len(expanded))
		for _, name := range expanded {
			reanchorSet[name] = true
		}
		appliedNames, appliedRecs, aErr := m.applySurgeryPlanRevisionsLocked(ls, expanded, reanchorSet, "soft-skip")
		committed = append(committed, appliedNames...)
		if aErr != nil {
			return unlocked, syncTasks, committed, aErr
		}
		syncTasks = append(syncTasks, appliedRecs...)
	}
	if !dryRun && len(legacyCandidates) > 0 {
		reg, regErr := m.tryRegisterTasksInPlanLocked(ls, legacyCandidates)
		for _, r := range reg {
			if r != nil {
				committed = append(committed, r.Name)
			}
		}
		if regErr != nil {
			return unlocked, syncTasks, committed, regErr
		}
		for _, r := range reg {
			unlocked = append(unlocked, r.Name)
			syncTasks = append(syncTasks, r)
		}
	}
	for _, dr := range directReady {
		rec := ls.aggregate.Task(dr.TaskName)
		if rec == nil {
			continue
		}
		m.applyTaskReadyTransitionLocked(ls, rec, dr.Pinned, true, now, syncPath && !dryRun)
		if !dryRun {
			ls.dirtySet.MarkTask(rec.Name)
		}
		syncTasks = append(syncTasks, rec)
	}
	return unlocked, syncTasks, committed, nil
}

func surgeryTaskEdit(rec *TaskRecord) lifecycle.SurgeryTaskEdit {
	return lifecycle.SurgeryTaskEdit{
		Purpose:              rec.Purpose,
		AcceptanceCriteria:   rec.AcceptanceCriteria,
		OwnedPaths:           rec.OwnedPaths,
		ReadPaths:            rec.ReadPaths,
		RequiredWitnesses:    rec.RequiredWitnesses,
		ReadOnly:             rec.ReadOnly,
		HeavyCompute:         rec.HeavyCompute,
		HeavyComputeExplicit: rec.HeavyComputeExplicit,
		CostTier:             rec.CostTier,
		Now:                  rec.UpdatedAt,
	}
}
