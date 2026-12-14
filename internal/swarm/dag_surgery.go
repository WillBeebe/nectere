package swarm

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/model"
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

func collectSurgeryWouldAffect(lists ...[]string) []string {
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

func cloneTaskLifecycleReceiptPtr(r *TaskLifecycleReceipt) *TaskLifecycleReceipt {
	return model.CloneTaskLifecycleReceiptPtr(r)
}

func cloneTaskForSurgery(t *TaskRecord) *TaskRecord {
	cp := cloneTask(t)
	if cp == nil {
		return nil
	}
	cp.SupersededBy = slices.Clone(t.SupersededBy)
	cp.PriorTaskIDs = slices.Clone(t.PriorTaskIDs)
	cp.LifecycleReceipt = cloneTaskLifecycleReceiptPtr(t.LifecycleReceipt)
	return cp
}

func taskLifecycleReceiptPreimage(r TaskLifecycleReceipt) TaskLifecycleReceipt {
	pre := r
	pre.Signature = ""
	pre.SupersededBy = slices.Clone(r.SupersededBy)
	return pre
}

// CollectTrustedLifecycleAuthorities builds a trust-anchor map (pubID -> nex.Public)
// from candidate public keys (e.g. GoalSpec.Planners or KeyVault keys) matching
// RoleCoordinator or RolePlanner entries in snap.Members. When snap is nil, all
// valid candidate public keys are included.
func CollectTrustedLifecycleAuthorities(snap *SwarmSnapshot, candidatePubs ...nex.Public) map[string]nex.Public {
	var allowedIDs map[string]bool
	if snap != nil && len(snap.Members) > 0 {
		allowedIDs = make(map[string]bool)
		for _, mem := range snap.Members {
			if mem == nil {
				continue
			}
			if (mem.Role == RoleCoordinator || mem.Role == RolePlanner) && strings.TrimSpace(mem.PublicID) != "" {
				allowedIDs[strings.TrimSpace(mem.PublicID)] = true
			}
		}
	}
	trusted := make(map[string]nex.Public, len(candidatePubs))
	for _, pub := range candidatePubs {
		if err := pub.Validate(); err != nil {
			continue
		}
		id := pub.ID()
		if id == "" {
			continue
		}
		if allowedIDs != nil && !allowedIDs[id] {
			continue
		}
		trusted[id] = pub
	}
	return trusted
}

func (ls *liveSwarm) trustedLifecycleAuthoritiesLocked() map[string]nex.Public {
	trusted := make(map[string]nex.Public)
	if ls == nil || !ls.aggregate.Hydrated() || ls.vault == nil {
		return trusted
	}
	for name, mem := range ls.aggregate.Members() {
		if mem == nil || (mem.Role != RoleCoordinator && mem.Role != RolePlanner) {
			continue
		}
		if pub, ok, err := ls.vault.PublicKey(name); err == nil && ok {
			if mem.PublicID == "" || pub.ID() == mem.PublicID {
				trusted[pub.ID()] = pub
			}
		}
	}
	if pub, ok, err := ls.vault.PublicKey(RoleCoordinator); err == nil && ok {
		cm := ls.aggregate.Member(RoleCoordinator)
		if cm == nil || cm.PublicID == "" || pub.ID() == cm.PublicID {
			trusted[pub.ID()] = pub
		}
	}
	return trusted
}

// VerifyTaskLifecycleReceipt verifies the Ed25519 signature, structural fields,
// and trust-anchor membership of a TaskLifecycleReceipt offline under TaskLifecycleReceiptDomain.
// trusted must map trusted authority public IDs (e.g. coordinator/planner roster or
// GoalSpec.Planners) to their expected nex.Public keys; empty trusted maps or
// untrusted/mismatched signer keys fail closed.
func VerifyTaskLifecycleReceipt(r *TaskLifecycleReceipt, trusted map[string]nex.Public) error {
	if r == nil {
		return errors.New("lifecycle receipt is nil")
	}
	if len(trusted) == 0 {
		return errors.New("lifecycle receipt verification requires non-empty trusted authority key map")
	}
	if r.Version != 1 {
		return fmt.Errorf("unsupported lifecycle receipt version %d", r.Version)
	}
	if strings.TrimSpace(r.SwarmID) == "" || strings.TrimSpace(r.TaskName) == "" ||
		strings.TrimSpace(r.FromStatus) == "" || strings.TrimSpace(r.Actor) == "" {
		return errors.New("lifecycle receipt missing required identity or transition fields")
	}
	switch r.ToStatus {
	case TaskStatusSkipped, TaskStatusCancelled, TaskStatusSuperseded, TaskStatusBypassed:
	default:
		return fmt.Errorf("invalid lifecycle receipt to_status %q", r.ToStatus)
	}
	if r.ToStatus == TaskStatusSuperseded && len(r.SupersededBy) == 0 {
		return errors.New("superseded lifecycle receipt requires non-empty superseded_by")
	}
	if r.Timestamp.IsZero() {
		return errors.New("lifecycle receipt missing timestamp")
	}
	if err := r.AuthorityPub.Validate(); err != nil {
		return fmt.Errorf("invalid lifecycle receipt authority_pub: %w", err)
	}
	if r.AuthorityPubID == "" || r.AuthorityPub.ID() != r.AuthorityPubID {
		return fmt.Errorf("lifecycle receipt authority_pub_id %q does not match authority_pub.ID() %q", r.AuthorityPubID, r.AuthorityPub.ID())
	}
	trustedPub, ok := trusted[r.AuthorityPubID]
	if !ok {
		return fmt.Errorf("lifecycle receipt signer @%s (%s) is not in trusted authority set", r.Actor, r.AuthorityPubID)
	}
	if err := trustedPub.Validate(); err != nil {
		return fmt.Errorf("invalid trusted authority key %q: %w", r.AuthorityPubID, err)
	}
	if trustedPub.ID() != r.AuthorityPubID ||
		!slices.Equal(trustedPub.Signing, r.AuthorityPub.Signing) ||
		!slices.Equal(trustedPub.Encryption, r.AuthorityPub.Encryption) {
		return fmt.Errorf("lifecycle receipt authority_pub for %s does not match trusted authority key", r.AuthorityPubID)
	}
	sigHex := strings.TrimSpace(r.Signature)
	if sigHex == "" {
		return errors.New("lifecycle receipt missing signature")
	}
	sig, err := hex.DecodeString(sigHex)
	if err != nil || len(sig) == 0 {
		return fmt.Errorf("invalid lifecycle receipt signature hex: %w", err)
	}
	pre := taskLifecycleReceiptPreimage(*r)
	if err := nex.Verify(trustedPub, TaskLifecycleReceiptDomain, pre, sig); err != nil {
		return fmt.Errorf("lifecycle receipt signature verification failed: %w", err)
	}
	return nil
}

// CollectLifecycleReceipts extracts all TaskLifecycleReceipts recorded on tasks in
// snap in deterministic task order.
func CollectLifecycleReceipts(snap *SwarmSnapshot) []TaskLifecycleReceipt {
	tasks := orderedTasksFromSnapshot(snap)
	if len(tasks) == 0 {
		return nil
	}
	var out []TaskLifecycleReceipt
	for _, t := range tasks {
		if t.LifecycleReceipt != nil {
			out = append(out, *cloneTaskLifecycleReceiptPtr(t.LifecycleReceipt))
		}
	}
	return out
}

func (ls *liveSwarm) signLifecycleReceiptWithTargetsLocked(
	actor string,
	taskName, taskID string,
	fromStatus, toStatus, reason string,
	supersededBy []string,
	bypassedByTask, bypassedByGate string,
	now time.Time,
) (*TaskLifecycleReceipt, error) {
	if ls == nil || !ls.aggregate.Hydrated() || ls.vault == nil {
		return nil, errors.New("swarm keyvault unavailable for lifecycle receipt signing")
	}
	if strings.TrimSpace(taskName) == "" {
		return nil, errors.New("empty task name for lifecycle receipt signing")
	}
	signerName := normalizeMemberName(actor)
	if signerName == "" {
		signerName = RoleCoordinator
	}
	pub, ok, err := ls.vault.PublicKey(signerName)
	if (err != nil || !ok) && signerName != RoleCoordinator {
		signerName = RoleCoordinator
		pub, ok, err = ls.vault.PublicKey(RoleCoordinator)
	}
	if err != nil || !ok {
		return nil, fmt.Errorf("signing key missing for @%s: %v", signerName, err)
	}
	ts := now.UTC()
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	r := TaskLifecycleReceipt{
		Version:        1,
		SwarmID:        ls.aggregate.SwarmID(),
		TaskName:       taskName,
		TaskID:         taskID,
		FromStatus:     fromStatus,
		ToStatus:       toStatus,
		Reason:         strings.TrimSpace(reason),
		SupersededBy:   slices.Clone(supersededBy),
		BypassedByTask: bypassedByTask,
		BypassedByGate: bypassedByGate,
		Actor:          signerName,
		AuthorityPubID: pub.ID(),
		AuthorityPub:   pub,
		Timestamp:      ts,
	}
	sig, sErr := ls.vault.SignDomain(signerName, TaskLifecycleReceiptDomain, r)
	if sErr != nil {
		return nil, fmt.Errorf("sign TaskLifecycleReceipt(%s -> %s): %w", taskName, toStatus, sErr)
	}
	r.Signature = hex.EncodeToString(sig)
	return &r, nil
}

func (ls *liveSwarm) signLifecycleReceiptLocked(
	actor string,
	rec *TaskRecord,
	fromStatus, toStatus, reason, bypassedByTask, bypassedByGate string,
	now time.Time,
) (*TaskLifecycleReceipt, error) {
	if rec == nil {
		return nil, errors.New("nil task record for lifecycle receipt signing")
	}
	return ls.signLifecycleReceiptWithTargetsLocked(
		actor, rec.Name, rec.TaskID, fromStatus, toStatus, reason,
		rec.SupersededBy, bypassedByTask, bypassedByGate, now,
	)
}

func allTasksTerminalWithSurgeryLocked(ls *liveSwarm) bool {
	if ls == nil || !ls.aggregate.Hydrated() || len(ls.aggregate.TaskOrder()) == 0 {
		return false
	}
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		if !IsTaskTerminalStatus(t.Status) {
			return false
		}
	}
	return true
}

func (ls *liveSwarm) appendSwarmCompleteWakeIfDoneLocked(wakes []wakeRequest, latestTask string) []wakeRequest {
	if !ls.aggregate.AutoSettle() || !allTasksTerminalWithSurgeryLocked(ls) || ls.hasOpenAccordsLocked() {
		return wakes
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

func isSurgeryEditableStatus(status string) bool {
	switch status {
	case TaskStatusUnclaimed, TaskStatusWaitingDeps, TaskStatusWaitingGate, TaskStatusWaitingPaths, TaskStatusWaitingHold:
		return true
	default:
		return false
	}
}

func canPerformDagSurgery(mem *MemberRecord) bool {
	return mem != nil && mem.State != MemberStateKilled && (mem.Role == RoleCoordinator || mem.Role == RolePlanner)
}

func normalizeOnSkipMode(raw string) (string, error) {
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

func normalizePendingDepsForSwarm(ls *liveSwarm, ownerName string, rawDeps []PendingTaskDep, batchOutputs map[string][2][]string) ([]PendingTaskDep, error) {
	out := make([]PendingTaskDep, 0, len(rawDeps))
	for i, d := range rawDeps {
		upName := sanitizeName(d.TaskName)
		if upName == "" {
			upName = sanitizeName(d.Input)
		}
		if upName == "" {
			return nil, fmt.Errorf("task %q dependency[%d] requires task_name", ownerName, i)
		}
		if upName == ownerName {
			return nil, fmt.Errorf("task %q cannot depend on itself (dependency cycle)", ownerName)
		}
		existingUp, inExisting := ls.aggregate.LookupTask(upName)
		batchIO, inBatch := batchOutputs[upName]
		if !inExisting && !inBatch {
			return nil, fmt.Errorf("task %q depends_on references unknown task %q", ownerName, d.TaskName)
		}
		onSkip, err := normalizeOnSkipMode(d.OnSkip)
		if err != nil {
			return nil, fmt.Errorf("task %q dependency %q: %w", ownerName, upName, err)
		}
		inputName := sanitizeName(nonEmpty(d.Input, upName))
		if inputName == "" {
			inputName = fmt.Sprintf("in_%d", i+1)
		}
		outc := d.Outcome
		if outc == "" {
			outc = nex.TaskAccepted
		}
		slot := sanitizeName(d.Slot)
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
		out = append(out, PendingTaskDep{
			Input:    inputName,
			TaskName: upName,
			Outcome:  outc,
			Slot:     slot,
			OnSkip:   onSkip,
		})
	}
	return out, nil
}

func checkDependencyGraphAcyclic(tasks map[string]*TaskRecord, overrideDeps map[string][]PendingTaskDep) error {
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

func (ls *liveSwarm) resolveDepsWithOnSkipLocked(rec *TaskRecord) (pinned []nex.TaskDependency, ready bool, hardDeadBy string, softSkipped bool, err error) {
	return ls.aggregate.ResolveSurgeryDependencies(rec)
}

// surgeryTx snapshots in-memory liveSwarm state before fallible DAG surgery steps
// so any error rolls back un-committed task/member/dirtySet/plan metadata cleanly.
type surgeryTx struct {
	ls         *liveSwarm
	tasks      *lifecycle.SurgeryCheckpoint
	memberSubs map[string]surgeryMemberSubscriptions
	height     uint64
	planHead   string
	updatedAt  time.Time
	archived   bool
	paused     bool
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
// The downstream closure protects TaskID re-anchoring. Skip/cancel also sweep
// readiness/bypass candidates outside that closure, which must be checked before
// the first receipt is signed or any task is mutated.
func (ls *liveSwarm) ensureSurgeryTasksAvailableLocked(taskName string, sweep bool) error {
	targets := map[string]bool{taskName: true}
	if sweep {
		for name, task := range ls.aggregate.Tasks() {
			if task != nil && (task.Status == TaskStatusWaitingDeps || task.Status == TaskStatusWaitingGate || task.Status == TaskStatusBlocked) {
				targets[name] = true
			}
		}
	}
	for changed := true; changed; {
		changed = false
		for name, task := range ls.aggregate.Tasks() {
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
	for _, name := range slices.Sorted(maps.Keys(targets)) {
		if ls.aggregate.TaskOperationToken(name) != 0 {
			return fmt.Errorf("task %q has another operation already in progress", name)
		}
	}
	return nil
}

func (ls *liveSwarm) beginSurgeryTxLocked() *surgeryTx {
	tx := &surgeryTx{
		ls:         ls,
		tasks:      ls.aggregate.BeginSurgery(),
		memberSubs: make(map[string]surgeryMemberSubscriptions, ls.aggregate.MemberCount()),
		height:     ls.aggregate.Height(),
		planHead:   ls.aggregate.NexumPlanHead(),
		updatedAt:  ls.aggregate.UpdatedAt(),
		archived:   ls.aggregate.Archived(),
		paused:     ls.aggregate.Paused(),
		dirtySet:   cloneDirtySetSnapshot(ls.dirtySet),
	}
	for name, mem := range ls.aggregate.Members() {
		if mem != nil {
			tx.memberSubs[name] = surgeryMemberSubscriptions{lifecycle.ObserveEnrollment(mem), slices.Clone(mem.Subscriptions)}
		}
	}
	return tx
}

// rollbackLocked restores the aggregate to the pre-surgery snapshot. Any tasks in
// keepCommitted (those already anchored into GoalStore by an earlier PlanRevision
// chunk) preserve their committed TaskSpec metadata so the aggregate stays aligned with GoalStore.
func (tx *surgeryTx) rollbackLocked(keepCommitted []*TaskRecord) {
	if tx == nil || tx.ls == nil || !tx.ls.aggregate.Hydrated() {
		return
	}
	ls := tx.ls
	committedMap := make(map[string]*TaskRecord, len(keepCommitted))
	for _, r := range keepCommitted {
		if r != nil {
			committedMap[r.Name] = r
		}
	}

	names := slices.Collect(maps.Keys(committedMap))
	if err := ls.aggregate.RollbackSurgery(tx.tasks, names); err != nil {
		return
	}
	if len(committedMap) == 0 {
		ls.aggregate.RestorePlanPosition(tx.height, tx.planHead)
		ls.dirtySet = cloneDirtySetSnapshot(tx.dirtySet)
	} else {
		ls.dirtySet.MarkMeta()
		for tn := range committedMap {
			ls.dirtySet.MarkTask(tn)
		}
	}

	for _, prior := range tx.memberSubs {
		_, _ = ls.aggregate.ReplaceMemberSubscriptions(prior.expected, prior.subscriptions)
	}
	ls.aggregate.Touch(tx.updatedAt)
	ls.aggregate.SetArchived(tx.archived)
	ls.aggregate.SetPaused(tx.paused)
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

func taskSpecHasDepID(ts nex.TaskSpec, depTaskID string) bool {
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

// collectDownstreamReanchorSetLocked expands initialTargets to include any downstream
// registered non-terminal tasks whose PendingDeps reference a task in the set.
func collectDownstreamReanchorSetLocked(ls *liveSwarm, initialTargets []*TaskRecord) []*TaskRecord {
	targetSet := make(map[string]bool, len(initialTargets))
	initialByName := make(map[string]*TaskRecord, len(initialTargets))
	for _, r := range initialTargets {
		if r != nil {
			targetSet[r.Name] = true
			initialByName[r.Name] = r
		}
	}
	changed := true
	for changed {
		changed = false
		for _, tn := range ls.aggregate.TaskOrder() {
			other := ls.aggregate.Task(tn)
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
	var out []*TaskRecord
	for _, tn := range ls.aggregate.TaskOrder() {
		if r := ls.aggregate.Task(tn); r != nil && targetSet[r.Name] {
			if initial := initialByName[r.Name]; initial != nil {
				r = initial
			}
			out = append(out, r)
		}
	}
	for name, r := range ls.aggregate.Tasks() {
		if r != nil && targetSet[name] && !slices.Contains(ls.aggregate.TaskOrder(), name) {
			if initial := initialByName[r.Name]; initial != nil {
				r = initial
			}
			out = append(out, r)
		}
	}
	return out
}

// applySurgeryPlanRevisionsLocked registers new tasks and/or re-anchors modified
// PlanRegistered tasks in GoalStore in topological order (<=256 tasks per PlanRevision)
// so GoalPlanVerified stays true across SplitTask, RewireTask, UpdateTask, and soft-skip unlocks.
func (m *Manager) applySurgeryPlanRevisionsLocked(ls *liveSwarm, candidates []*TaskRecord, reanchorNames map[string]bool, reqTag string) ([]*TaskRecord, error) {
	if len(candidates) == 0 {
		return nil, nil
	}
	for _, candidate := range candidates {
		if candidate != nil && ls.aggregate.TaskOperationToken(candidate.Name) != 0 {
			return nil, fmt.Errorf("task %q has another operation already in progress", candidate.Name)
		}
	}

	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return nil, fmt.Errorf("missing coordinator identity: %w", err)
	}

	candByName := make(map[string]*TaskRecord, len(candidates))
	var candOrder []*TaskRecord
	for _, r := range candidates {
		if r == nil {
			continue
		}
		if _, seen := candByName[r.Name]; !seen {
			candByName[r.Name] = r
			candOrder = append(candOrder, r)
		}
	}
	visited := make(map[string]bool, len(candOrder))
	topo := make([]*TaskRecord, 0, len(candOrder))
	var visit func(r *TaskRecord)
	visit = func(r *TaskRecord) {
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

	type stagedRevisionItem struct {
		rec             *TaskRecord
		spec            nex.TaskSpec
		pinned          []nex.TaskDependency
		planned         bool
		newSpecRevision int
		priorTaskID     string
	}

	assignedTaskID := make(map[string]string, len(topo))
	var items []stagedRevisionItem

	for _, rec := range topo {
		reanchor := reanchorNames[rec.Name]
		if rec.PlanRegistered && !reanchor {
			continue
		}

		// Build concrete or planned deps while omitting satisfied on_skip=continue edges.
		pinned, allReady, _, _, pinErr := ls.resolveDepsWithOnSkipLocked(rec)
		if pinErr != nil {
			return nil, pinErr
		}

		needsPlanned := !allReady
		if allReady {
			for _, dep := range rec.PendingDeps {
				if reanchorNames[dep.TaskName] {
					if assignedTaskID[dep.TaskName] != "" {
						needsPlanned = true
						break
					}
				}
			}
		}

		var planned []nex.PlannedDependency
		if needsPlanned {
			canPlan := true
			for _, dep := range rec.PendingDeps {
				up, exists := ls.aggregate.LookupTask(dep.TaskName)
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
				GateID:        sanitizeName(gd.GateID),
				RequiredPhase: reqPhase,
				OptionID:      sanitizeName(gd.OptionID),
			})
		}

		newRev := rec.SpecRevision
		var priorID string
		if rec.PlanRegistered {
			newRev++
			priorID = rec.TaskID
		}
		nonce := sanitizeName("task-" + rec.Name)
		if newRev > 0 {
			nonce = sanitizeName(fmt.Sprintf("task-%s-r%d", rec.Name, newRev))
		}
		taskSpec := nex.TaskSpec{
			GoalID:              ls.aggregate.NexumGoalID(),
			Nonce:               nonce,
			Purpose:             truncateText(rec.Purpose, 240),
			Scope:               rec.Scope,
			Authority:           coordPub,
			SpecificationHash:   nex.Hash(rec.Purpose),
			AcceptanceHash:      taskAcceptanceHash(rec),
			FailurePolicyHash:   nex.Hash("Preserve partial evidence and close honestly as incomplete or rejected"),
			Outputs:             slices.Clone(rec.Outputs),
			FailureOutputs:      slices.Clone(rec.FailureOutputs),
			Dependencies:        pinned,
			PlannedDependencies: planned,
			GateDependencies:    gateDeps,
		}
		assignedTaskID[rec.Name] = taskSpec.ID()
		items = append(items, stagedRevisionItem{
			rec:             rec,
			spec:            taskSpec,
			pinned:          pinned,
			planned:         len(planned) > 0,
			newSpecRevision: newRev,
			priorTaskID:     priorID,
		})
	}
	if len(items) == 0 {
		return nil, nil
	}

	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		return nil, fmt.Errorf("acquire swarm stores for DAG surgery plan revision: %w", sErr)
	}
	defer releaseStores()

	var applied []*TaskRecord
	for start := 0; start < len(items); start += maxNexumPlanRevisionTasks {
		end := min(start+maxNexumPlanRevisionTasks, len(items))
		chunk := items[start:end]
		specs := make([]nex.TaskSpec, len(chunk))
		for i, item := range chunk {
			specs[i] = item.spec
		}
		nextHeight := ls.aggregate.Height() + 1
		reqID := sanitizeName(fmt.Sprintf("%s-%s-h%d-b%d", nonEmpty(reqTag, "surgery"), chunk[0].rec.Name, nextHeight, ls.aggregate.BoardSeq()+1))
		rev := nex.PlanRevision{
			GoalID:    ls.aggregate.NexumGoalID(),
			Head:      ls.aggregate.NexumPlanHead(),
			Planner:   coordPub.ID(),
			RequestID: reqID,
			Tasks:     specs,
		}
		newHead, aErr := stores.Goals.Apply(rev, nex.Sign(coordID, nex.PlanSignatureDomain, rev))
		if aErr != nil {
			return applied, fmt.Errorf("nexum GoalStore.Apply(%s): %w", reqID, aErr)
		}
		// Record the committed revision and task IDs before attempting the next chunk.
		ls.aggregate.AdvanceCommitmentHeight(nextHeight)
		ls.aggregate.InstallPlanHead(newHead)
		now := time.Now().UTC()
		for _, item := range chunk {
			rec := item.rec
			gatesReady, mismatch := ls.evaluateGateDepsLocked(rec)
			next, err := ls.aggregate.ReanchorSurgeryTask(lifecycle.TaskPlanRegistration{
				Name: rec.Name, Expected: lifecycle.VersionOf(rec), TaskID: item.spec.ID(),
				Pinned: item.pinned, Planned: item.planned, GatesReady: gatesReady, GateMismatch: mismatch, Now: now,
			}, item.priorTaskID, item.newSpecRevision)
			if err != nil {
				return applied, err
			}
			*rec = *next
			ls.dirtySet.MarkTask(rec.Name)
			applied = append(applied, rec)
		}
		if stores.ShardedGoals != nil {
			if shErr := WrapShardedGoalStore(stores.ShardedGoals, "swarm").PutSpecsBatch(specs); shErr != nil {
				return applied, fmt.Errorf("nexum ShardedGoalStore.PutSpecsBatch(%s): %w", reqID, shErr)
			}
		}
	}
	return applied, nil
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
	type stagedBypass struct {
		rec     *TaskRecord
		byTask  string
		byGate  string
		reason  string
		receipt *TaskLifecycleReceipt
	}
	// Work across iterative fixpoint passes using temporary statuses backed by rollback
	// snapshots so any signing error fails closed with zero partial mutations.
	checkpoint := ls.aggregate.BeginSurgery()
	var staged []stagedBypass
	for pass := 0; pass < len(ls.aggregate.TaskOrder())+1; pass++ {
		changed := false
		for _, tn := range ls.aggregate.TaskOrder() {
			t := ls.aggregate.Task(tn)
			if t == nil || ls.aggregate.TaskOperationToken(tn) != 0 {
				continue
			}
			isBlockedGate := t.Status == TaskStatusBlocked && len(t.GateDeps) > 0
			if t.Status != TaskStatusWaitingDeps && t.Status != TaskStatusWaitingGate && !isBlockedGate {
				continue
			}
			byTask := ""
			byGate := ""
			if t.Status == TaskStatusWaitingDeps {
				_, ready, deadUp, _, _ := ls.resolveDepsWithOnSkipLocked(t)
				if !ready && deadUp != "" {
					byTask = deadUp
				}
			}
			if byTask == "" && len(t.GateDeps) > 0 {
				if _, mismatch := ls.evaluateGateDepsLocked(t); mismatch {
					for _, gd := range t.GateDeps {
						gid := sanitizeName(gd.GateID)
						ac := ls.aggregate.Accords().Record(gid)
						if ac == nil || ac.Phase == nex.AccordPhaseOpen {
							continue
						}
						reqPhase := gd.RequiredPhase
						if reqPhase == "" {
							reqPhase = nex.AccordPhaseDecided
						}
						wantOpt := sanitizeName(gd.OptionID)
						if ac.Phase != reqPhase || (reqPhase == nex.AccordPhaseDecided && wantOpt != "" && (ac.Outcome == nil || ac.Outcome.WinningOptionID != wantOpt)) {
							byGate = gid
							break
						}
					}
				}
			}
			if byTask == "" && byGate == "" {
				continue
			}

			fromStatus := t.Status
			bypReason := strings.TrimSpace(reason)
			if bypReason == "" {
				if byTask != "" {
					bypReason = fmt.Sprintf("auto-bypassed downstream of %q", byTask)
				} else {
					bypReason = fmt.Sprintf("auto-bypassed by losing accord gate %q", byGate)
				}
			}
			receipt, rErr := ls.signLifecycleReceiptWithTargetsLocked(
				actor, t.Name, t.TaskID, fromStatus, TaskStatusBypassed, bypReason,
				nil, byTask, byGate, ts,
			)
			if rErr != nil {
				_ = ls.aggregate.RollbackSurgery(checkpoint, nil)
				return nil, rErr
			}

			next, err := ls.aggregate.CompleteSurgeryTask(t.Name, lifecycle.VersionOf(t), receipt)
			if err != nil {
				_ = ls.aggregate.RollbackSurgery(checkpoint, nil)
				return nil, err
			}
			*t = *next
			staged = append(staged, stagedBypass{
				rec: t, byTask: byTask, byGate: byGate, reason: bypReason, receipt: receipt,
			})
			changed = true
		}
		if !changed {
			break
		}
	}
	bypassed := make([]string, 0, len(staged))
	for _, st := range staged {
		bypassed = append(bypassed, st.rec.Name)
		ls.dirtySet.MarkTask(st.rec.Name)
		if syncSideEffects {
			if m != nil && m.pathIndex != nil {
				m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), st.rec.Name)
			}
			ls.pruneTaskSubscriptionsLocked(st.rec.Name)
		}
	}
	return bypassed, nil
}

// unlockSurgeryDownstreamLocked re-evaluates waiting_deps tasks when an upstream
// task is skipped/superseded/cancelled, unlocking on_skip="continue" tasks cleanly
// and re-anchoring their GoalStore TaskSpecs without the skipped edge when needed.
func (m *Manager) unlockSurgeryDownstreamLocked(ls *liveSwarm, now time.Time, syncPath bool) (unlocked []string, syncTasks []*TaskRecord, committed []*TaskRecord, err error) {
	return m.unlockSurgeryDownstreamWithModeLocked(ls, now, syncPath, false)
}

func (m *Manager) unlockSurgeryDownstreamWithModeLocked(ls *liveSwarm, now time.Time, syncPath, dryRun bool) (unlocked []string, syncTasks []*TaskRecord, committed []*TaskRecord, err error) {
	if ls == nil || !ls.aggregate.Hydrated() {
		return nil, nil, nil, nil
	}
	var needReanchor []*TaskRecord
	var legacyCandidates []*TaskRecord
	type pendingDirectReady struct {
		rec    *TaskRecord
		pinned []nex.TaskDependency
	}
	var directReady []pendingDirectReady

	for _, tn := range ls.aggregate.TaskOrder() {
		other := ls.aggregate.Task(tn)
		if other == nil || ls.aggregate.TaskOperationToken(tn) != 0 || other.Status != TaskStatusWaitingDeps || other.Lease != nil {
			continue
		}
		pinned, depsReady, _, softSkipped, pinErr := ls.resolveDepsWithOnSkipLocked(other)
		if pinErr != nil || !depsReady {
			continue
		}
		if dryRun {
			directReady = append(directReady, pendingDirectReady{rec: other, pinned: pinned})
			unlocked = append(unlocked, other.Name)
			continue
		}
		if !other.PlanRegistered {
			legacyCandidates = append(legacyCandidates, other)
			continue
		}
		reanchored := false
		if softSkipped && m != nil {
			stores, _, releaseStores, sErr := ls.residency.Acquire()
			if sErr != nil {
				return unlocked, syncTasks, committed, fmt.Errorf("acquire swarm stores for soft-skip check: %w", sErr)
			}
			ts, tErr := stores.Goals.Task(ls.aggregate.NexumGoalID(), other.TaskID)
			releaseStores()
			if tErr != nil {
				return unlocked, syncTasks, committed, fmt.Errorf("load GoalStore TaskSpec %q for soft-skip re-anchor: %w", other.Name, tErr)
			}
			for _, dep := range other.PendingDeps {
				if strings.EqualFold(strings.TrimSpace(dep.OnSkip), "continue") {
					if up := ls.aggregate.Task(dep.TaskName); up != nil && IsTaskOmittedFromActiveTotal(up.Status) && taskSpecHasDepID(ts, up.TaskID) {
						reanchored = true
						break
					}
				}
			}
		}
		if reanchored {
			needReanchor = append(needReanchor, other)
		} else {
			directReady = append(directReady, pendingDirectReady{rec: other, pinned: pinned})
		}
		unlocked = append(unlocked, other.Name)
	}

	if !dryRun && len(needReanchor) > 0 {
		expanded := collectDownstreamReanchorSetLocked(ls, needReanchor)
		reanchorSet := make(map[string]bool, len(expanded))
		for _, r := range expanded {
			reanchorSet[r.Name] = true
		}
		applied, aErr := m.applySurgeryPlanRevisionsLocked(ls, expanded, reanchorSet, "soft-skip")
		committed = append(committed, applied...)
		if aErr != nil {
			return unlocked, syncTasks, committed, aErr
		}
		syncTasks = append(syncTasks, applied...)
	}
	if !dryRun && len(legacyCandidates) > 0 {
		reg, regErr := m.tryRegisterTasksInPlanLocked(ls, legacyCandidates)
		committed = append(committed, reg...)
		if regErr != nil {
			return unlocked, syncTasks, committed, regErr
		}
		for _, r := range reg {
			unlocked = append(unlocked, r.Name)
			syncTasks = append(syncTasks, r)
		}
	}
	for _, dr := range directReady {
		m.applyTaskReadyTransitionLocked(ls, dr.rec, dr.pinned, true, now, syncPath && !dryRun)
		if !dryRun {
			ls.dirtySet.MarkTask(dr.rec.Name)
		}
		syncTasks = append(syncTasks, dr.rec)
	}
	return unlocked, syncTasks, committed, nil
}

// SkipTask transitions an unclaimed or waiting task to terminal skipped (or superseded
// when SupersededBy is non-empty), signs a TaskLifecycleReceipt, unlocks soft-dep
// downstream tasks, and optionally cascade-bypasses dead branches.
func (m *Manager) SkipTask(req SkipTaskRequest) (*TaskRecord, error) {
	_, cp, err := m.skipOrSupersedeTaskWithPreview(req, false)
	return cp, err
}

// PreviewSkipTask simulates SkipTask inside surgeryTx and rolls back cleanly with zero mutations.
func (m *Manager) PreviewSkipTask(req SkipTaskRequest) (*DagSurgeryPreview, error) {
	req.DryRun = true
	prev, _, err := m.skipOrSupersedeTaskWithPreview(req, false)
	return prev, err
}

// SupersedeTask transitions an unclaimed or waiting task to terminal superseded
// with explicit replacement task names in SupersededBy.
func (m *Manager) SupersedeTask(req SkipTaskRequest) (*TaskRecord, error) {
	_, cp, err := m.skipOrSupersedeTaskWithPreview(req, true)
	return cp, err
}

// PreviewSupersedeTask simulates SupersedeTask inside surgeryTx and rolls back cleanly with zero mutations.
func (m *Manager) PreviewSupersedeTask(req SkipTaskRequest) (*DagSurgeryPreview, error) {
	req.DryRun = true
	prev, _, err := m.skipOrSupersedeTaskWithPreview(req, true)
	return prev, err
}

func (m *Manager) skipOrSupersedeTask(req SkipTaskRequest, requireSupersededBy bool) (*TaskRecord, error) {
	_, cp, err := m.skipOrSupersedeTaskWithPreview(req, requireSupersededBy)
	return cp, err
}

func (m *Manager) skipOrSupersedeTaskWithPreview(req SkipTaskRequest, requireSupersededBy bool) (*DagSurgeryPreview, *TaskRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, nil, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return nil, nil, err
	}
	if req.DryRun {
		prev, cp, _, _, dryErr := m.skipTaskWithPreviewLocked(ls, caller, req, requireSupersededBy, false, true)
		ls.mu.Unlock()
		return prev, cp, dryErr
	}
	_, cp, wakes, affectedSwarms, err := m.skipTaskWithPreviewLocked(ls, caller, req, requireSupersededBy, false, false)
	shouldPostDispatch := err == nil && ls.aggregate.AutoDispatch()
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if err != nil {
		return nil, nil, err
	}
	if shouldPostDispatch {
		m.runPostSettlementAutoDispatch(ls)
	}
	if len(affectedSwarms) > 0 {
		m.DrainWaitingPathsForSwarms(affectedSwarms)
	}
	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	return nil, cp, nil
}

func (m *Manager) skipTaskLocked(ls *liveSwarm, caller string, req SkipTaskRequest, requireSupersededBy, deferPersist bool) (cp *TaskRecord, wakes []wakeRequest, affectedSwarms []string, err error) {
	_, cp, wakes, affectedSwarms, err = m.skipTaskWithPreviewLocked(ls, caller, req, requireSupersededBy, deferPersist, req.DryRun)
	return cp, wakes, affectedSwarms, err
}

func (m *Manager) skipTaskWithPreviewLocked(ls *liveSwarm, caller string, req SkipTaskRequest, requireSupersededBy, deferPersist, dryRun bool) (prev *DagSurgeryPreview, cp *TaskRecord, wakes []wakeRequest, affectedSwarms []string, err error) {
	if !canPerformDagSurgery(ls.aggregate.Member(caller)) {
		return nil, nil, nil, nil, fmt.Errorf("only coordinator or planner may skip/supersede tasks (caller=@%s)", caller)
	}
	taskName := sanitizeName(req.TaskName)
	rec, ok := ls.aggregate.LookupTask(taskName)
	if !ok || rec == nil {
		return nil, nil, nil, nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	if !isSurgeryEditableStatus(rec.Status) || rec.Lease != nil {
		return nil, nil, nil, nil, fmt.Errorf("cannot skip task %q in status %q (must be unclaimed, waiting_*, or waiting_hold without active lease)", taskName, rec.Status)
	}

	if err := ls.ensureSurgeryTasksAvailableLocked(taskName, true); err != nil {
		return nil, nil, nil, nil, err
	}

	var sup []string
	for _, raw := range req.SupersededBy {
		tn := sanitizeName(raw)
		if tn == "" {
			continue
		}
		if tn == taskName {
			return nil, nil, nil, nil, fmt.Errorf("task %q cannot supersede itself", taskName)
		}
		if _, exists := ls.aggregate.LookupTask(tn); !exists {
			return nil, nil, nil, nil, fmt.Errorf("superseded_by target %q not found in swarm %s", raw, ls.aggregate.SwarmID())
		}
		if !slices.Contains(sup, tn) {
			sup = append(sup, tn)
		}
	}
	if requireSupersededBy && len(sup) == 0 {
		return nil, nil, nil, nil, errors.New("supersede requires at least one existing task name in superseded_by")
	}

	toStatus := TaskStatusSkipped
	action := "task_skipped"
	previewAction := "skip"
	reason := strings.TrimSpace(req.Reason)
	if len(sup) > 0 {
		toStatus = TaskStatusSuperseded
		action = "task_superseded"
		previewAction = "supersede"
		if reason == "" {
			reason = fmt.Sprintf("superseded by %s", strings.Join(sup, ", "))
		}
	} else if reason == "" {
		reason = "skipped by operator/coordinator"
	}

	now := time.Now().UTC()
	fromStatus := rec.Status

	// Sign lifecycle receipt BEFORE mutating task or swarm state so signing failure leaves state untouched.
	receipt, rErr := ls.signLifecycleReceiptWithTargetsLocked(caller, rec.Name, rec.TaskID, fromStatus, toStatus, reason, sup, "", "", now)
	if rErr != nil {
		return nil, nil, nil, nil, rErr
	}

	var statsBefore EffectiveTaskStats
	if dryRun {
		statsBefore = ls.aggregate.EffectiveTaskStats()
	}
	tx := ls.beginSurgeryTxLocked()
	if dryRun {
		defer tx.rollbackLocked(nil)
	}
	next, err := ls.aggregate.CompleteSurgeryTask(rec.Name, lifecycle.VersionOf(rec), receipt)
	if err != nil {
		if !dryRun {
			tx.rollbackLocked(nil)
		}
		return nil, nil, nil, nil, err
	}
	*rec = *next

	unlocked, syncTasks, committed, uErr := m.unlockSurgeryDownstreamWithModeLocked(ls, now, false, dryRun)
	if uErr != nil {
		if !dryRun {
			tx.rollbackLocked(committed)
		}
		return nil, nil, nil, nil, uErr
	}
	var bypassed []string
	if req.Cascade {
		var bErr error
		bypassed, bErr = m.autoBypassDeadBranchesErrLocked(ls, caller, reason, now, false)
		if bErr != nil {
			if !dryRun {
				tx.rollbackLocked(committed)
			}
			return nil, nil, nil, nil, bErr
		}
	}

	if dryRun {
		statsAfter := ls.aggregate.EffectiveTaskStats()
		cp = cloneTaskForSurgery(rec)
		prev = &DagSurgeryPreview{
			DryRun:               true,
			Action:               previewAction,
			TaskName:             taskName,
			WouldAffect:          collectSurgeryWouldAffect([]string{taskName}, unlocked, bypassed),
			WouldBypass:          slices.Clone(bypassed),
			WouldUnlock:          slices.Clone(unlocked),
			EffectiveStatsBefore: statsBefore,
			EffectiveStatsAfter:  statsAfter,
			Task:                 cp,
		}
		return prev, cp, nil, nil, nil
	}

	ls.pruneTaskSubscriptionsLocked(taskName)
	for _, bn := range bypassed {
		ls.pruneTaskSubscriptionsLocked(bn)
	}

	msg := fmt.Sprintf("Task %q %s (from %s): %s", taskName, toStatus, fromStatus, reason)
	if len(unlocked) > 0 {
		msg += fmt.Sprintf("; unlocked: %s", strings.Join(unlocked, ", "))
	}
	if len(bypassed) > 0 {
		msg += fmt.Sprintf("; auto-bypassed: %s", strings.Join(bypassed, ", "))
	}
	meta := map[string]string{
		"from_status": fromStatus,
		"to_status":   toStatus,
		"receipt_sig": shortStr(receipt.Signature, 16),
	}
	if len(sup) > 0 {
		meta["superseded_by"] = strings.Join(sup, ",")
	}
	if len(bypassed) > 0 {
		meta["bypassed"] = strings.Join(bypassed, ",")
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:        BoardKindCommitment,
		Action:      action,
		Author:      caller,
		TaskName:    taskName,
		Channel:     "task:" + taskName,
		Text:        msg,
		ReceiptHash: receipt.Signature,
		Meta:        meta,
	})

	ls.dirtySet.MarkTask(taskName)
	ls.dirtySet.MarkMeta()
	ls.aggregate.Touch(now)

	if !deferPersist {
		if fErr := ls.flushDirtyLocked(); fErr != nil {
			tx.rollbackLocked(committed)
			return nil, nil, nil, nil, fErr
		}
	}

	releaseNames := make([]string, 0, 1+len(bypassed))
	releaseNames = append(releaseNames, taskName)
	releaseNames = append(releaseNames, bypassed...)
	affectedSwarms = m.commitSurgeryPathIndexLocked(ls, releaseNames, syncTasks)

	wakes = append(wakes, m.drainWaitingPathsLocked(ls, deferPersist)...)
	wakes = ls.appendSwarmCompleteWakeIfDoneLocked(wakes, taskName)
	return nil, cloneTaskForSurgery(rec), wakes, affectedSwarms, nil
}

// CancelTask stops an active, reported, reviewed, or waiting task, releases all
// held path leases immediately, triggers DrainWaitingPathsForSwarms, cancels remote
// workers or sends an urgent local stop steer, and records a signed TaskLifecycleReceipt.
func (m *Manager) CancelTask(req CancelTaskRequest) (*TaskRecord, error) {
	_, cp, err := m.cancelTaskWithPreview(req)
	return cp, err
}

// PreviewCancelTask simulates CancelTask inside surgeryTx and rolls back cleanly with zero mutations.
func (m *Manager) PreviewCancelTask(req CancelTaskRequest) (*DagSurgeryPreview, error) {
	req.DryRun = true
	prev, _, err := m.cancelTaskWithPreview(req)
	return prev, err
}

func (m *Manager) cancelTaskWithPreview(req CancelTaskRequest) (*DagSurgeryPreview, *TaskRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, nil, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return nil, nil, err
	}
	if req.DryRun {
		prev, cp, _, _, _, _, _, dryErr := m.cancelTaskWithPreviewLocked(ls, caller, req, false, true)
		ls.mu.Unlock()
		return prev, cp, dryErr
	}
	_, cp, wakes, affectedSwarms, cancelRemoteReq, staleCancelSeq, staleMembers, err := m.cancelTaskWithPreviewLocked(ls, caller, req, false, false)
	shouldPostDispatch := err == nil && ls.aggregate.AutoDispatch()
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if err != nil {
		return nil, nil, err
	}

	if m.waker != nil && len(staleMembers) > 0 {
		for _, mn := range staleMembers {
			m.waker.CancelStale(req.SwarmID, mn, staleCancelSeq)
		}
	}
	if cancelRemoteReq != nil {
		_ = m.cancelRemoteTask(context.Background(), *cancelRemoteReq)
	}
	if len(affectedSwarms) > 0 {
		m.DrainWaitingPathsForSwarms(affectedSwarms)
	}
	if shouldPostDispatch {
		m.runPostSettlementAutoDispatch(ls)
	}
	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	return nil, cp, nil
}

func (m *Manager) cancelTaskLocked(ls *liveSwarm, caller string, req CancelTaskRequest, deferPersist bool) (
	cp *TaskRecord,
	wakes []wakeRequest,
	affectedSwarms []string,
	cancelRemoteReq *RemoteTaskCancelRequest,
	staleSeq uint64,
	staleMembers []string,
	err error,
) {
	_, cp, wakes, affectedSwarms, cancelRemoteReq, staleSeq, staleMembers, err = m.cancelTaskWithPreviewLocked(ls, caller, req, deferPersist, req.DryRun)
	return cp, wakes, affectedSwarms, cancelRemoteReq, staleSeq, staleMembers, err
}

func (m *Manager) cancelTaskWithPreviewLocked(ls *liveSwarm, caller string, req CancelTaskRequest, deferPersist, dryRun bool) (
	prev *DagSurgeryPreview,
	cp *TaskRecord,
	wakes []wakeRequest,
	affectedSwarms []string,
	cancelRemoteReq *RemoteTaskCancelRequest,
	staleSeq uint64,
	staleMembers []string,
	err error,
) {
	if !canPerformDagSurgery(ls.aggregate.Member(caller)) {
		return nil, nil, nil, nil, nil, 0, nil, fmt.Errorf("only coordinator or planner may cancel tasks (caller=@%s)", caller)
	}
	taskName := sanitizeName(req.TaskName)
	rec, ok := ls.aggregate.LookupTask(taskName)
	if !ok || rec == nil {
		return nil, nil, nil, nil, nil, 0, nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	if IsTaskTerminalStatus(rec.Status) {
		return nil, nil, nil, nil, nil, 0, nil, fmt.Errorf("task %q is already terminal (%s)", taskName, rec.Status)
	}

	if err := ls.ensureSurgeryTasksAvailableLocked(taskName, true); err != nil {
		return nil, nil, nil, nil, nil, 0, nil, err
	}

	now := time.Now().UTC()
	fromStatus := rec.Status
	priorAssignee := rec.Assignee
	priorGen := rec.Generation
	reason := nonEmpty(strings.TrimSpace(req.Reason), "cancelled by operator/coordinator")

	// Sign lifecycle receipt BEFORE clearing lease/status so signing failures leave active lease intact.
	receipt, rErr := ls.signLifecycleReceiptWithTargetsLocked(caller, rec.Name, rec.TaskID, fromStatus, TaskStatusCancelled, reason, nil, "", "", now)
	if rErr != nil {
		return nil, nil, nil, nil, nil, 0, nil, rErr
	}

	var statsBefore EffectiveTaskStats
	if dryRun {
		statsBefore = ls.aggregate.EffectiveTaskStats()
	}
	tx := ls.beginSurgeryTxLocked()
	if dryRun {
		defer tx.rollbackLocked(nil)
	}
	next, err := ls.aggregate.CompleteSurgeryTask(rec.Name, lifecycle.VersionOf(rec), receipt)
	if err != nil {
		if !dryRun {
			tx.rollbackLocked(nil)
		}
		return nil, nil, nil, nil, nil, 0, nil, err
	}
	*rec = *next

	unlocked, syncTasks, committed, uErr := m.unlockSurgeryDownstreamWithModeLocked(ls, now, false, dryRun)
	if uErr != nil {
		if !dryRun {
			tx.rollbackLocked(committed)
		}
		return nil, nil, nil, nil, nil, 0, nil, uErr
	}
	var bypassed []string
	if req.Cascade {
		var bErr error
		bypassed, bErr = m.autoBypassDeadBranchesErrLocked(ls, caller, reason, now, false)
		if bErr != nil {
			if !dryRun {
				tx.rollbackLocked(committed)
			}
			return nil, nil, nil, nil, nil, 0, nil, bErr
		}
	}

	if dryRun {
		statsAfter := ls.aggregate.EffectiveTaskStats()
		cp = cloneTaskForSurgery(rec)
		prev = &DagSurgeryPreview{
			DryRun:               true,
			Action:               "cancel",
			TaskName:             taskName,
			WouldAffect:          collectSurgeryWouldAffect([]string{taskName}, unlocked, bypassed),
			WouldBypass:          slices.Clone(bypassed),
			WouldUnlock:          slices.Clone(unlocked),
			EffectiveStatsBefore: statsBefore,
			EffectiveStatsAfter:  statsAfter,
			Task:                 cp,
		}
		return prev, cp, nil, nil, nil, 0, nil, nil
	}

	ls.pruneTaskSubscriptionsLocked(taskName)
	for _, bn := range bypassed {
		ls.pruneTaskSubscriptionsLocked(bn)
	}

	msg := fmt.Sprintf("Task %q cancelled (from %s): %s", taskName, fromStatus, reason)
	if len(unlocked) > 0 {
		msg += fmt.Sprintf("; unlocked: %s", strings.Join(unlocked, ", "))
	}
	if len(bypassed) > 0 {
		msg += fmt.Sprintf("; auto-bypassed: %s", strings.Join(bypassed, ", "))
	}
	var mentions []string
	if priorAssignee != "" {
		mentions = append(mentions, priorAssignee)
	}
	meta := map[string]string{
		"from_status": fromStatus,
		"to_status":   TaskStatusCancelled,
		"receipt_sig": shortStr(receipt.Signature, 16),
	}
	if priorAssignee != "" {
		meta["prior_assignee"] = priorAssignee
	}
	entry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:        BoardKindCommitment,
		Action:      "task_cancelled",
		Author:      caller,
		Mentions:    mentions,
		TaskName:    taskName,
		Channel:     "task:" + taskName,
		Text:        msg,
		ReceiptHash: receipt.Signature,
		Meta:        meta,
	})

	if priorAssignee != "" {
		if wm := ls.aggregate.Member(priorAssignee); wm != nil && wm.State != MemberStateKilled {
			staleMembers = append(staleMembers, priorAssignee)
			if strings.TrimSpace(wm.ComlinkPeer) != "" || wm.Transport == TransportComlink {
				cancelRemoteReq = &RemoteTaskCancelRequest{
					Peer:       strings.TrimSpace(wm.ComlinkPeer),
					SwarmID:    ls.aggregate.SwarmID(),
					MemberName: priorAssignee,
					TaskName:   taskName,
					Generation: priorGen,
					Reason:     reason,
				}
			} else if wm.ConversationID != "" {
				wakes = append(wakes, wakeRequest{
					swarmID:      ls.aggregate.SwarmID(),
					memberName:   priorAssignee,
					convID:       wm.ConversationID,
					modelEnum:    wm.ModelEnum,
					seq:          entry.Seq,
					reason:       fmt.Sprintf("STOP task %q cancelled: %s", taskName, reason),
					actionPrompt: fmt.Sprintf("- STOP / TASK CANCELLED (%s, gen %d): task %q was cancelled (%s) and its leases released. Stop work on %q immediately and claim another task or call `nex_wait(wake_mode=\"mentions\")`.", taskName, priorGen, taskName, reason, taskName),
					urgent:       true,
					commitment:   true,
					taskName:     taskName,
					generation:   priorGen,
				})
			}
		}
	}
	for _, wn := range rec.RequiredWitnesses {
		if wn != "" && !slices.Contains(staleMembers, wn) {
			staleMembers = append(staleMembers, wn)
		}
	}
	if entry.Seq > 0 {
		staleSeq = entry.Seq - 1
	}

	ls.dirtySet.MarkTask(taskName)
	ls.dirtySet.MarkMeta()
	ls.aggregate.Touch(now)

	if !deferPersist {
		if fErr := ls.flushDirtyLocked(); fErr != nil {
			tx.rollbackLocked(committed)
			return nil, nil, nil, nil, nil, 0, nil, fErr
		}
	}

	releaseNames := make([]string, 0, 1+len(bypassed))
	releaseNames = append(releaseNames, taskName)
	releaseNames = append(releaseNames, bypassed...)
	affectedSwarms = m.commitSurgeryPathIndexLocked(ls, releaseNames, syncTasks)

	wakes = append(wakes, m.drainWaitingPathsLocked(ls, deferPersist)...)
	wakes = ls.appendSwarmCompleteWakeIfDoneLocked(wakes, taskName)
	return nil, cloneTaskForSurgery(rec), wakes, affectedSwarms, cancelRemoteReq, staleSeq, staleMembers, nil
}

// SplitTask atomically decomposes parent task req.TaskName into len(req.Subtasks)
// replacement subtasks, marks the parent superseded with signed receipt, rewires
// downstream waiting tasks to rewire_to (or leaf subtasks), and anchors the updated
// DAG in a batched PlanRevision.
func (m *Manager) SplitTask(req SplitTaskRequest) (*SplitTaskResult, error) {
	_, res, err := m.splitTaskWithPreview(req)
	return res, err
}

// PreviewSplitTask simulates SplitTask inside surgeryTx and rolls back cleanly with zero mutations.
func (m *Manager) PreviewSplitTask(req SplitTaskRequest) (*DagSurgeryPreview, error) {
	req.DryRun = true
	prev, _, err := m.splitTaskWithPreview(req)
	return prev, err
}

func (m *Manager) splitTaskWithPreview(req SplitTaskRequest) (*DagSurgeryPreview, *SplitTaskResult, error) {
	if len(req.Subtasks) == 0 {
		return nil, nil, errors.New("split requires at least one subtask")
	}
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, nil, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return nil, nil, err
	}

	callerRec := ls.aggregate.Member(caller)
	if !canPerformDagSurgery(callerRec) {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("only coordinator or planner may split tasks (caller=@%s)", caller)
	}

	parentName := sanitizeName(req.TaskName)
	parent, ok := ls.aggregate.LookupTask(parentName)
	if !ok || parent == nil {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	if !isSurgeryEditableStatus(parent.Status) || parent.Lease != nil {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("cannot split task %q in status %q (must be unclaimed or waiting without active lease)", parentName, parent.Status)
	}

	if err := ls.ensureSurgeryTasksAvailableLocked(parentName, false); err != nil {
		ls.mu.Unlock()
		return nil, nil, err
	}

	var pathEnvelope []string
	if ls.aggregate.Lineage() != nil {
		pathEnvelope = ls.aggregate.Lineage().PathEnvelope
	}
	type preparedSubtask struct {
		req                   CreateTaskRequest
		name                  string
		requiredAgent         string
		capabilityTags        []string
		ownedPaths            []string
		readPaths             []string
		outputs               []string
		failOutputs           []string
		dissentPolicy         string
		dissentPolicyExplicit bool
		witnesses             []string
		contextRefs           []ContextRef
	}
	prepared := make([]preparedSubtask, 0, len(req.Subtasks))
	batchNames := make(map[string]bool, len(req.Subtasks))
	batchIO := make(map[string][2][]string, len(req.Subtasks))
	for _, sub := range req.Subtasks {
		name := sanitizeName(sub.Name)
		if name == "" {
			ls.mu.Unlock()
			return nil, nil, errors.New("subtask name is required")
		}
		if name == parentName {
			ls.mu.Unlock()
			return nil, nil, fmt.Errorf("subtask name %q cannot equal split parent task name", name)
		}
		if strings.TrimSpace(sub.Purpose) == "" {
			ls.mu.Unlock()
			return nil, nil, fmt.Errorf("subtask %q purpose is required", name)
		}
		if _, dup := ls.aggregate.LookupTask(name); dup || batchNames[name] {
			ls.mu.Unlock()
			return nil, nil, fmt.Errorf("subtask %q already exists or duplicates another subtask", name)
		}
		cleanOwned, cleanRead, pathErr := ValidateTaskPathsAgainstEnvelope(name, sub.OwnedPaths, sub.ReadPaths, sub.ReadOnly, ls.depth, pathEnvelope, "", false)
		if pathErr != nil {
			ls.mu.Unlock()
			return nil, nil, pathErr
		}
		dissentPolicy := strings.ToLower(strings.TrimSpace(sub.DissentPolicy))
		explicitPolicy := dissentPolicy != ""
		if !explicitPolicy {
			dissentPolicy = "block"
		}
		if dissentPolicy != "block" && dissentPolicy != "block_fast" && dissentPolicy != "record" {
			ls.mu.Unlock()
			return nil, nil, fmt.Errorf("invalid dissent_policy %q on subtask %q", sub.DissentPolicy, name)
		}
		for _, gd := range sub.GateDependencies {
			if !ls.aggregate.Accords().Has(sanitizeName(gd.GateID)) {
				ls.mu.Unlock()
				return nil, nil, fmt.Errorf("subtask %q gate_dependencies references unknown accord gate %q", name, gd.GateID)
			}
		}
		outputs := sub.Outputs
		if len(outputs) == 0 {
			outputs = []string{"output"}
		}
		if sub.ReproductionSHA256 != "" || sub.AggregationSHA256 != "" {
			var err error
			outputs, err = sub.methodOutputs(outputs, m.nowForLineage())
			if err != nil {
				ls.mu.Unlock()
				return nil, nil, fmt.Errorf("subtask %q: %w", name, err)
			}
		}
		failOutputs := sub.FailureOutputs
		if len(failOutputs) == 0 {
			failOutputs = []string{"partial"}
		}
		reqAgent := normalizeAgentArchetype(sub.RequiredAgent)
		resAgent := normalizeAgentArchetype(sub.ReserveForAgent)
		if reqAgent != "" && resAgent != "" && reqAgent != resAgent {
			ls.mu.Unlock()
			return nil, nil, fmt.Errorf("subtask %q specifies conflicting required_agent %q and reserve_for_agent %q", name, sub.RequiredAgent, sub.ReserveForAgent)
		}
		if reqAgent == "" {
			reqAgent = resAgent
		}
		capTags := normalizeCapabilityTags(sub.CapabilityTags)
		var witnesses []string
		for _, w := range sub.Witnesses {
			wn := normalizeMemberName(w)
			if wn != "" && !slices.Contains(witnesses, wn) {
				witnesses = append(witnesses, wn)
			}
		}
		if len(witnesses) > 0 && !MemberCanAssignWitnesses(callerRec) {
			ls.mu.Unlock()
			return nil, nil, fmt.Errorf("nexum independence violation: only coordinator (or %s permit) may set required_witnesses on subtask %q", PermitAssignWitnesses, name)
		}
		for _, wn := range witnesses {
			if wn == RoleCoordinator && ls.depth > 0 {
				ls.mu.Unlock()
				return nil, nil, fmt.Errorf("nexum independence violation: @coordinator cannot witness child subtask %q", name)
			}
			if wm := ls.aggregate.Member(wn); wm != nil && (wm.Role == RolePlanner || IsAttenuatedSubRole(wm.Role)) {
				ls.mu.Unlock()
				return nil, nil, fmt.Errorf("nexum independence violation: %s @%s cannot witness subtask %q", wm.Role, wn, name)
			}
		}
		if !explicitPolicy && (len(witnesses) >= 2 || (len(witnesses) == 0 && ls.aggregate.DefaultWitnessCount() >= 2)) {
			dissentPolicy = "block_fast"
		}
		batchNames[name] = true
		batchIO[name] = [2][]string{outputs, failOutputs}
		prepared = append(prepared, preparedSubtask{
			req: sub, name: name, requiredAgent: reqAgent, capabilityTags: capTags,
			ownedPaths: cleanOwned, readPaths: cleanRead, outputs: outputs, failOutputs: failOutputs,
			dissentPolicy: dissentPolicy, dissentPolicyExplicit: explicitPolicy, witnesses: witnesses,
			contextRefs: normalizeContextRefs(sub.ContextRefs),
		})
	}

	normDepsList := make([][]PendingTaskDep, len(prepared))
	overrideDeps := make(map[string][]PendingTaskDep, len(prepared)+ls.aggregate.TaskCount())
	referencedBySubtask := make(map[string]bool, len(prepared))
	subNames := make([]string, 0, len(prepared))
	for idx, pt := range prepared {
		normDeps, dErr := normalizePendingDepsForSwarm(ls, pt.name, pt.req.DependsOn, batchIO)
		if dErr != nil {
			ls.mu.Unlock()
			return nil, nil, dErr
		}
		for _, nd := range normDeps {
			if nd.TaskName == parentName {
				ls.mu.Unlock()
				return nil, nil, fmt.Errorf("subtask %q cannot depend on split parent %q", pt.name, parentName)
			}
			if batchNames[nd.TaskName] {
				referencedBySubtask[nd.TaskName] = true
			}
		}
		normDepsList[idx] = normDeps
		overrideDeps[pt.name] = normDeps
		subNames = append(subNames, pt.name)
	}

	rewireDownstream := true
	if req.RewireDownstream != nil {
		rewireDownstream = *req.RewireDownstream
	}
	var rewireTargets []string
	if rewireDownstream {
		if len(req.RewireTo) > 0 {
			for _, raw := range req.RewireTo {
				tn := sanitizeName(raw)
				if tn == "" {
					continue
				}
				if !batchNames[tn] {
					ls.mu.Unlock()
					return nil, nil, fmt.Errorf("rewire_to task %q must be one of the created split subtasks %v", raw, subNames)
				}
				if !slices.Contains(rewireTargets, tn) {
					rewireTargets = append(rewireTargets, tn)
				}
			}
		} else {
			for _, tn := range subNames {
				if !referencedBySubtask[tn] {
					rewireTargets = append(rewireTargets, tn)
				}
			}
			if len(rewireTargets) == 0 {
				rewireTargets = []string{subNames[len(subNames)-1]}
			}
		}
	}

	if taskMethod(parent).slot != "" && !slices.ContainsFunc(prepared, func(pt preparedSubtask) bool {
		return pt.req.ReproductionSHA256 == parent.ReproductionSHA256 && pt.req.AggregationSHA256 == parent.AggregationSHA256 && (!rewireDownstream || slices.Contains(rewireTargets, pt.name))
	}) {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("split requires a replacement target with the original verification policy")
	}

	var rewiredDownstreamNames []string
	type downstreamSnapshot struct {
		rec         *TaskRecord
		prevDeps    []PendingTaskDep
		newDeps     []PendingTaskDep
		prevStatus  string
		prevTaskID  string
		prevRev     int
		prevPrior   []string
		prevPinned  []nex.TaskDependency
		prevUpdated time.Time
	}
	var rewiredSnaps []downstreamSnapshot
	if rewireDownstream && len(rewireTargets) > 0 {
		for _, tn := range ls.aggregate.TaskOrder() {
			other := ls.aggregate.Task(tn)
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
			newDeps := make([]PendingTaskDep, 0, len(other.PendingDeps)+len(rewireTargets))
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
					newDeps = append(newDeps, PendingTaskDep{
						Input:    rt,
						TaskName: rt,
						Outcome:  outc,
						Slot:     slot,
						OnSkip:   d.OnSkip,
					})
				}
			}
			overrideDeps[other.Name] = newDeps
			rewiredDownstreamNames = append(rewiredDownstreamNames, other.Name)
			rewiredSnaps = append(rewiredSnaps, downstreamSnapshot{
				rec:         other,
				prevDeps:    slices.Clone(other.PendingDeps),
				newDeps:     newDeps,
				prevStatus:  other.Status,
				prevTaskID:  other.TaskID,
				prevRev:     other.SpecRevision,
				prevPrior:   slices.Clone(other.PriorTaskIDs),
				prevPinned:  slices.Clone(other.PinnedDeps),
				prevUpdated: other.UpdatedAt,
			})
		}
	}

	if err := checkDependencyGraphAcyclic(ls.aggregate.Tasks(), overrideDeps); err != nil {
		ls.mu.Unlock()
		return nil, nil, err
	}

	// Pre-sign parent's superseded lifecycle receipt BEFORE mutating state or applying GoalStore PlanRevision.
	now := time.Now().UTC()
	fromStatus := parent.Status
	reason := nonEmpty(strings.TrimSpace(req.Reason), fmt.Sprintf("split into %s", strings.Join(subNames, ", ")))
	receipt, rErr := ls.signLifecycleReceiptWithTargetsLocked(caller, parent.Name, parent.TaskID, fromStatus, TaskStatusSuperseded, reason, subNames, "", "", now)
	if rErr != nil {
		ls.mu.Unlock()
		return nil, nil, rErr
	}

	var statsBefore EffectiveTaskStats
	if req.DryRun {
		statsBefore = ls.aggregate.EffectiveTaskStats()
	}
	tx := ls.beginSurgeryTxLocked()
	parentPrior := clampIntRange(parent.GraphDifficultyPrior, defaultDDPMinPrior, defaultDDPMaxPrior)
	created := make([]*TaskRecord, 0, len(prepared))
	for i, pt := range prepared {
		heavyCompute := false
		if pt.req.HeavyCompute != nil {
			heavyCompute = *pt.req.HeavyCompute
		} else {
			heavyCompute = InferHeavyCompute(pt.name, pt.req.Purpose, pt.capabilityTags)
		}
		rec := &TaskRecord{
			Name:                  pt.name,
			Purpose:               pt.req.Purpose,
			ReproductionSHA256:    pt.req.ReproductionSHA256,
			AggregationSHA256:     pt.req.AggregationSHA256,
			AcceptanceCriteria:    nonEmpty(pt.req.AcceptanceCriteria, "Satisfy task purpose with verifiable primary-source evidence"),
			Scope:                 nonEmpty(pt.req.Scope, "swarm/"+pt.name),
			CostTier:              NormalizeCostTier(pt.req.CostTier),
			HeavyCompute:          heavyCompute,
			RequiredAgent:         pt.requiredAgent,
			CapabilityTags:        slices.Clone(pt.capabilityTags),
			OwnedPaths:            slices.Clone(pt.ownedPaths),
			ReadPaths:             slices.Clone(pt.readPaths),
			ReadOnly:              pt.req.ReadOnly,
			SupersededFrom:        parentName,
			Outputs:               slices.Clone(pt.outputs),
			FailureOutputs:        slices.Clone(pt.failOutputs),
			PendingDeps:           normDepsList[i],
			ContextRefs:           slices.Clone(pt.contextRefs),
			GateDeps:              slices.Clone(pt.req.GateDependencies),
			RequiredWitnesses:     pt.witnesses,
			DissentPolicy:         pt.dissentPolicy,
			DissentPolicyExplicit: pt.dissentPolicyExplicit,
			Artifacts:             make(map[string]nex.ArtifactRef),
			GraphDifficultyPrior:  parentPrior,
			CreatedAt:             now,
			UpdatedAt:             now,
		}
		initTaskPhaseLocked(rec, TaskStatusWaitingDeps, now)
		created = append(created, rec)
	}
	if err := ls.aggregate.DeclareSplitTasks(parentName, lifecycle.VersionOf(parent), created); err != nil {
		tx.rollbackLocked(nil)
		ls.mu.Unlock()
		return nil, nil, err
	}
	for idx := range rewiredSnaps {
		rec := rewiredSnaps[idx].rec
		next, err := ls.aggregate.RewireSurgeryTask(rec.Name, lifecycle.VersionOf(rec), rewiredSnaps[idx].newDeps, rec.GateDeps, now)
		if err != nil {
			tx.rollbackLocked(nil)
			ls.mu.Unlock()
			return nil, nil, err
		}
		*rec = *next
	}

	// Re-anchor modified PlanRegistered downstream tasks + register new subtasks in batched GoalStore pass.
	anchorCandidates := slices.Clone(created)
	reanchorSet := make(map[string]bool)
	var rewireRegistered []*TaskRecord
	for idx := range rewiredSnaps {
		if rewiredSnaps[idx].rec.PlanRegistered {
			rewireRegistered = append(rewireRegistered, rewiredSnaps[idx].rec)
		}
	}
	if len(rewireRegistered) > 0 {
		expanded := collectDownstreamReanchorSetLocked(ls, rewireRegistered)
		for _, r := range expanded {
			reanchorSet[r.Name] = true
			anchorCandidates = append(anchorCandidates, r)
		}
	}

	var applied []*TaskRecord
	if req.DryRun {
		if _, _, idOK, idErr := ls.vault.Identity(RoleCoordinator); idErr != nil || !idOK {
			tx.rollbackLocked(nil)
			ls.mu.Unlock()
			return nil, nil, fmt.Errorf("missing coordinator identity: %w", idErr)
		}
		for _, r := range anchorCandidates {
			pinned, depsReady, _, _, pinErr := ls.resolveDepsWithOnSkipLocked(r)
			if pinErr != nil {
				tx.rollbackLocked(nil)
				ls.mu.Unlock()
				return nil, nil, pinErr
			}
			m.applyTaskReadyTransitionLocked(ls, r, pinned, depsReady, now, false)
		}
	} else {
		var regErr error
		applied, regErr = m.applySurgeryPlanRevisionsLocked(ls, anchorCandidates, reanchorSet, "split-"+parentName)
		if regErr != nil {
			tx.rollbackLocked(applied)
			ls.mu.Unlock()
			return nil, nil, regErr
		}
	}

	// Mark parent superseded with pre-signed receipt.
	next, err := ls.aggregate.CompleteSurgeryTask(parent.Name, lifecycle.VersionOf(parent), receipt)
	if err != nil {
		tx.rollbackLocked(applied)
		ls.mu.Unlock()
		return nil, nil, err
	}
	*parent = *next

	if req.DryRun {
		res := &SplitTaskResult{
			Superseded:        cloneTaskForSurgery(parent),
			Subtasks:          make([]*TaskRecord, len(created)),
			RewiredDownstream: slices.Clone(rewiredDownstreamNames),
		}
		for i, r := range created {
			res.Subtasks[i] = cloneTaskForSurgery(r)
		}
		statsAfter := ls.aggregate.EffectiveTaskStats()
		prev := &DagSurgeryPreview{
			DryRun:               true,
			Action:               "split",
			TaskName:             parentName,
			WouldAffect:          collectSurgeryWouldAffect([]string{parentName}, subNames, rewiredDownstreamNames),
			RewiredDownstream:    slices.Clone(rewiredDownstreamNames),
			EffectiveStatsBefore: statsBefore,
			EffectiveStatsAfter:  statsAfter,
			Task:                 res.Superseded,
			SplitResult:          res,
		}
		tx.rollbackLocked(nil)
		ls.mu.Unlock()
		return prev, res, nil
	}

	ls.pruneTaskSubscriptionsLocked(parentName)

	msg := fmt.Sprintf("Task %q split into %s (superseded; reason: %s)", parentName, strings.Join(subNames, ", "), reason)
	if len(rewiredDownstreamNames) > 0 {
		msg += fmt.Sprintf("; rewired downstream: %s", strings.Join(rewiredDownstreamNames, ", "))
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:        BoardKindCommitment,
		Action:      "task_split",
		Author:      caller,
		TaskName:    parentName,
		Channel:     "task:" + parentName,
		Text:        msg,
		ReceiptHash: receipt.Signature,
		Meta: map[string]string{
			"superseded_by": strings.Join(subNames, ","),
			"rewired_to":    strings.Join(rewireTargets, ","),
			"plan_head":     ls.aggregate.NexumPlanHead(),
		},
	})

	ls.aggregate.Touch(now)
	ls.dirtySet.MarkTask(parentName)
	for _, r := range created {
		ls.dirtySet.MarkTask(r.Name)
	}
	for _, tn := range rewiredDownstreamNames {
		ls.dirtySet.MarkTask(tn)
	}
	for _, r := range applied {
		ls.dirtySet.MarkTask(r.Name)
	}
	ls.dirtySet.MarkMeta()

	if fErr := ls.flushDirtyLocked(); fErr != nil {
		tx.rollbackLocked(applied)
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
		return nil, nil, fErr
	}

	affectedSwarms := m.commitSurgeryPathIndexLocked(ls, []string{parentName}, applied)
	wakes := m.drainWaitingPathsLocked(ls, false)

	res := &SplitTaskResult{
		Superseded:        cloneTaskForSurgery(parent),
		Subtasks:          make([]*TaskRecord, len(created)),
		RewiredDownstream: rewiredDownstreamNames,
	}
	for i, r := range created {
		res.Subtasks[i] = cloneTaskForSurgery(r)
	}
	shouldPostDispatch := ls.aggregate.AutoDispatch()
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if shouldPostDispatch {
		m.runPostSettlementAutoDispatch(ls)
	}
	if len(affectedSwarms) > 0 {
		m.DrainWaitingPathsForSwarms(affectedSwarms)
	}
	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	return nil, res, nil
}

func insertNamesAfterLocked(order []string, anchor string, add []string) []string {
	if len(add) == 0 {
		return order
	}
	idx := slices.Index(order, anchor)
	if idx < 0 {
		return append(order, add...)
	}
	out := make([]string, 0, len(order)+len(add))
	out = append(out, order[:idx+1]...)
	out = append(out, add...)
	out = append(out, order[idx+1:]...)
	return out
}

// RewireTask modifies PendingDeps and/or GateDeps on a non-terminal unclaimed,
// waiting_*, or waiting_hold task after verifying acyclicity via DFS, re-anchoring
// registered PlanRevisions cleanly (with downstream TaskID cascade).
func (m *Manager) RewireTask(req RewireTaskRequest) (*TaskRecord, error) {
	_, cp, err := m.rewireTaskWithPreview(req)
	return cp, err
}

// PreviewRewireTask simulates RewireTask inside surgeryTx and rolls back cleanly with zero mutations.
func (m *Manager) PreviewRewireTask(req RewireTaskRequest) (*DagSurgeryPreview, error) {
	req.DryRun = true
	prev, _, err := m.rewireTaskWithPreview(req)
	return prev, err
}

func (m *Manager) rewireTaskWithPreview(req RewireTaskRequest) (*DagSurgeryPreview, *TaskRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, nil, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return nil, nil, err
	}
	if !canPerformDagSurgery(ls.aggregate.Member(caller)) {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("only coordinator or planner may rewire tasks (caller=@%s)", caller)
	}

	taskName := sanitizeName(req.TaskName)
	rec, ok := ls.aggregate.LookupTask(taskName)
	if !ok || rec == nil {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	if !isSurgeryEditableStatus(rec.Status) || rec.Lease != nil {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("cannot rewire task %q in status %q (must be unclaimed or waiting without active lease)", taskName, rec.Status)
	}

	if err := ls.ensureSurgeryTasksAvailableLocked(taskName, false); err != nil {
		ls.mu.Unlock()
		return nil, nil, err
	}

	newDeps := slices.Clone(rec.PendingDeps)
	if req.DependsOn != nil || req.ReplaceDependsOn {
		normDeps, dErr := normalizePendingDepsForSwarm(ls, taskName, req.DependsOn, nil)
		if dErr != nil {
			ls.mu.Unlock()
			return nil, nil, dErr
		}
		if err := checkDependencyGraphAcyclic(ls.aggregate.Tasks(), map[string][]PendingTaskDep{taskName: normDeps}); err != nil {
			ls.mu.Unlock()
			return nil, nil, err
		}
		newDeps = normDeps
	}

	newGates := slices.Clone(rec.GateDeps)
	if req.GateDependencies != nil || req.ReplaceGateDeps {
		newGates = make([]TaskGateDepSpec, 0, len(req.GateDependencies))
		for _, gd := range req.GateDependencies {
			gid := sanitizeName(gd.GateID)
			if !ls.aggregate.Accords().Has(gid) {
				ls.mu.Unlock()
				return nil, nil, fmt.Errorf("task %q gate_dependencies references unknown accord gate %q", taskName, gd.GateID)
			}
			newGates = append(newGates, TaskGateDepSpec{
				GateID:        gid,
				RequiredPhase: gd.RequiredPhase,
				OptionID:      sanitizeName(gd.OptionID),
			})
		}
	}

	now := time.Now().UTC()
	var statsBefore EffectiveTaskStats
	if req.DryRun {
		statsBefore = ls.aggregate.EffectiveTaskStats()
	}
	tx := ls.beginSurgeryTxLocked()
	next, err := ls.aggregate.RewireSurgeryTask(rec.Name, lifecycle.VersionOf(rec), newDeps, newGates, now)
	if err != nil {
		tx.rollbackLocked(nil)
		ls.mu.Unlock()
		return nil, nil, err
	}
	*rec = *next

	var expanded []*TaskRecord
	var committed []*TaskRecord
	if rec.PlanRegistered {
		expanded = collectDownstreamReanchorSetLocked(ls, []*TaskRecord{rec})
		if req.DryRun {
			if _, _, idOK, idErr := ls.vault.Identity(RoleCoordinator); idErr != nil || !idOK {
				tx.rollbackLocked(nil)
				ls.mu.Unlock()
				return nil, nil, fmt.Errorf("missing coordinator identity: %w", idErr)
			}
		} else {
			reanchorSet := make(map[string]bool, len(expanded))
			for _, r := range expanded {
				reanchorSet[r.Name] = true
			}
			applied, pErr := m.applySurgeryPlanRevisionsLocked(ls, expanded, reanchorSet, "rewire-"+taskName)
			committed = applied
			if pErr != nil {
				tx.rollbackLocked(committed)
				ls.mu.Unlock()
				return nil, nil, pErr
			}
		}
	} else {
		pinned, depsReady, _, _, pinErr := ls.resolveDepsWithOnSkipLocked(rec)
		if pinErr != nil {
			tx.rollbackLocked(nil)
			ls.mu.Unlock()
			return nil, nil, pinErr
		}
		m.applyTaskReadyTransitionLocked(ls, rec, pinned, depsReady, now, false)
		if rec.Status != TaskStatusWaitingDeps {
			expanded = collectDownstreamReanchorSetLocked(ls, []*TaskRecord{rec})
			if !req.DryRun {
				reanchorSet := make(map[string]bool, len(expanded))
				for _, r := range expanded {
					if r.PlanRegistered {
						reanchorSet[r.Name] = true
					}
				}
				applied, pErr := m.applySurgeryPlanRevisionsLocked(ls, expanded, reanchorSet, "rewire-"+taskName)
				committed = applied
				if pErr != nil {
					tx.rollbackLocked(committed)
					ls.mu.Unlock()
					return nil, nil, pErr
				}
			}
		}
	}

	if rec.Status != TaskStatusWaitingHold {
		pinned, depsReady, _, _, pinErr := ls.resolveDepsWithOnSkipLocked(rec)
		if pinErr != nil {
			tx.rollbackLocked(committed)
			ls.mu.Unlock()
			return nil, nil, pinErr
		}
		m.applyTaskReadyTransitionLocked(ls, rec, pinned, depsReady, now, false)
	}

	if req.DryRun {
		var affectedExtra []string
		for _, r := range expanded {
			if r != nil {
				affectedExtra = append(affectedExtra, r.Name)
			}
		}
		cp := cloneTaskForSurgery(rec)
		statsAfter := ls.aggregate.EffectiveTaskStats()
		prev := &DagSurgeryPreview{
			DryRun:               true,
			Action:               "rewire",
			TaskName:             taskName,
			WouldAffect:          collectSurgeryWouldAffect([]string{taskName}, affectedExtra),
			EffectiveStatsBefore: statsBefore,
			EffectiveStatsAfter:  statsAfter,
			Task:                 cp,
		}
		tx.rollbackLocked(nil)
		ls.mu.Unlock()
		return prev, cp, nil
	}

	reason := nonEmpty(strings.TrimSpace(req.Reason), "dependencies rewired mid-flight")
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindCommitment,
		Action:   "task_rewired",
		Author:   caller,
		TaskName: taskName,
		Channel:  "task:" + taskName,
		Text:     fmt.Sprintf("Task %q rewired (status=%s spec_rev=%d): %s", taskName, rec.Status, rec.SpecRevision, reason),
		Head:     ls.aggregate.NexumPlanHead(),
		Meta: map[string]string{
			"status":        rec.Status,
			"spec_revision": fmt.Sprintf("%d", rec.SpecRevision),
			"task_id":       rec.TaskID,
		},
	})

	ls.aggregate.Touch(now)
	ls.dirtySet.MarkTask(taskName)
	for _, r := range expanded {
		ls.dirtySet.MarkTask(r.Name)
	}
	ls.dirtySet.MarkMeta()
	if fErr := ls.flushDirtyLocked(); fErr != nil {
		tx.rollbackLocked(committed)
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
		return nil, nil, fErr
	}

	syncList := append([]*TaskRecord{rec}, expanded...)
	affectedSwarms := m.commitSurgeryPathIndexLocked(ls, nil, syncList)
	wakes := m.drainWaitingPathsLocked(ls, false)
	cp := cloneTaskForSurgery(rec)
	shouldPostDispatch := ls.aggregate.AutoDispatch() && rec.Status == TaskStatusUnclaimed
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if len(affectedSwarms) > 0 {
		m.DrainWaitingPathsForSwarms(affectedSwarms)
	}
	if shouldPostDispatch {
		m.runPostSettlementAutoDispatch(ls)
	}
	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	return nil, cp, nil
}

// UpdateTask mutates path leases, purpose, acceptance criteria, required witnesses,
// or cost/compute hints on a non-terminal unclaimed, waiting_*, or waiting_hold task.
// When spec-hashed fields change on an anchored task, it re-anchors PlanRevision cleanly.
func (m *Manager) UpdateTask(req UpdateTaskRequest) (*TaskRecord, error) {
	_, cp, err := m.updateTaskWithPreview(req)
	return cp, err
}

// PreviewUpdateTask simulates UpdateTask inside surgeryTx and rolls back cleanly with zero mutations.
func (m *Manager) PreviewUpdateTask(req UpdateTaskRequest) (*DagSurgeryPreview, error) {
	req.DryRun = true
	prev, _, err := m.updateTaskWithPreview(req)
	return prev, err
}

func (m *Manager) updateTaskWithPreview(req UpdateTaskRequest) (*DagSurgeryPreview, *TaskRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, nil, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return nil, nil, err
	}
	callerRec := ls.aggregate.Member(caller)
	if !canPerformDagSurgery(callerRec) {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("only coordinator or planner may update tasks (caller=@%s)", caller)
	}

	taskName := sanitizeName(req.TaskName)
	rec, ok := ls.aggregate.LookupTask(taskName)
	if !ok || rec == nil {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	if !isSurgeryEditableStatus(rec.Status) || rec.Lease != nil {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("cannot update task %q in status %q (must be unclaimed or waiting without active lease)", taskName, rec.Status)
	}

	if err := ls.ensureSurgeryTasksAvailableLocked(taskName, false); err != nil {
		ls.mu.Unlock()
		return nil, nil, err
	}

	var pathEnvelope []string
	if ls.aggregate.Lineage() != nil {
		pathEnvelope = ls.aggregate.Lineage().PathEnvelope
	}
	newOwned := rec.OwnedPaths
	if req.OwnedPaths != nil {
		newOwned = req.OwnedPaths
	}
	newRead := rec.ReadPaths
	if req.ReadPaths != nil {
		newRead = req.ReadPaths
	}
	newReadOnly := rec.ReadOnly
	if req.ReadOnly != nil {
		newReadOnly = *req.ReadOnly
	}
	cleanOwned, cleanRead, pathErr := ValidateTaskPathsAgainstEnvelope(taskName, newOwned, newRead, newReadOnly, ls.depth, pathEnvelope, "", false)
	if pathErr != nil {
		ls.mu.Unlock()
		return nil, nil, pathErr
	}

	newWitnesses := rec.RequiredWitnesses
	if req.Witnesses != nil {
		if !MemberCanAssignWitnesses(callerRec) {
			ls.mu.Unlock()
			return nil, nil, fmt.Errorf("nexum independence violation: only coordinator (or %s permit) may set required_witnesses on task %q", PermitAssignWitnesses, taskName)
		}
		var cleaned []string
		for _, w := range req.Witnesses {
			wn := normalizeMemberName(w)
			if wn != "" && !slices.Contains(cleaned, wn) {
				cleaned = append(cleaned, wn)
			}
		}
		for _, wn := range cleaned {
			if wn == RoleCoordinator && ls.depth > 0 {
				ls.mu.Unlock()
				return nil, nil, fmt.Errorf("nexum independence violation: @coordinator cannot witness child task %q", taskName)
			}
			if wm := ls.aggregate.Member(wn); wm != nil && (wm.Role == RolePlanner || IsAttenuatedSubRole(wm.Role)) {
				ls.mu.Unlock()
				return nil, nil, fmt.Errorf("nexum independence violation: %s @%s cannot witness task %q", wm.Role, wn, taskName)
			}
		}
		newWitnesses = cleaned
	}

	newPurpose := rec.Purpose
	newAcceptance := rec.AcceptanceCriteria
	specChanged := false
	if req.Purpose != nil {
		trimmed := strings.TrimSpace(*req.Purpose)
		if trimmed == "" {
			ls.mu.Unlock()
			return nil, nil, fmt.Errorf("task %q purpose cannot be empty", taskName)
		}
		if trimmed != rec.Purpose {
			newPurpose = trimmed
			specChanged = true
		}
	}
	if req.AcceptanceCriteria != nil {
		trimmed := strings.TrimSpace(*req.AcceptanceCriteria)
		if trimmed == "" {
			ls.mu.Unlock()
			return nil, nil, fmt.Errorf("task %q acceptance_criteria cannot be empty", taskName)
		}
		if trimmed != rec.AcceptanceCriteria {
			newAcceptance = trimmed
			specChanged = true
		}
	}

	var statsBefore EffectiveTaskStats
	if req.DryRun {
		statsBefore = ls.aggregate.EffectiveTaskStats()
	}
	tx := ls.beginSurgeryTxLocked()
	edit := surgeryTaskEdit(rec)
	edit.Purpose, edit.AcceptanceCriteria = newPurpose, newAcceptance
	next, err := ls.aggregate.EditSurgeryTask(rec.Name, lifecycle.VersionOf(rec), edit)
	if err != nil {
		tx.rollbackLocked(nil)
		ls.mu.Unlock()
		return nil, nil, err
	}
	*rec = *next

	var expanded []*TaskRecord
	var committed []*TaskRecord
	if specChanged && rec.PlanRegistered {
		expanded = collectDownstreamReanchorSetLocked(ls, []*TaskRecord{rec})
		if req.DryRun {
			if _, _, idOK, idErr := ls.vault.Identity(RoleCoordinator); idErr != nil || !idOK {
				tx.rollbackLocked(nil)
				ls.mu.Unlock()
				return nil, nil, fmt.Errorf("missing coordinator identity: %w", idErr)
			}
		} else {
			reanchorSet := make(map[string]bool, len(expanded))
			for _, r := range expanded {
				reanchorSet[r.Name] = true
			}
			applied, pErr := m.applySurgeryPlanRevisionsLocked(ls, expanded, reanchorSet, "update-"+taskName)
			committed = applied
			if pErr != nil {
				tx.rollbackLocked(committed)
				ls.mu.Unlock()
				return nil, nil, pErr
			}
		}
	}

	now := time.Now().UTC()
	edit = surgeryTaskEdit(rec)
	edit.OwnedPaths, edit.ReadPaths, edit.ReadOnly, edit.RequiredWitnesses = cleanOwned, cleanRead, newReadOnly, newWitnesses
	if req.CostTier != nil {
		edit.CostTier = NormalizeCostTier(*req.CostTier)
	}
	if req.HeavyCompute != nil {
		edit.HeavyCompute = *req.HeavyCompute
	}
	edit.Now = now
	next, err = ls.aggregate.EditSurgeryTask(rec.Name, lifecycle.VersionOf(rec), edit)
	if err != nil {
		tx.rollbackLocked(committed)
		ls.mu.Unlock()
		return nil, nil, err
	}
	*rec = *next

	if req.DryRun {
		var affectedExtra []string
		for _, r := range expanded {
			if r != nil {
				affectedExtra = append(affectedExtra, r.Name)
			}
		}
		cp := cloneTaskForSurgery(rec)
		statsAfter := ls.aggregate.EffectiveTaskStats()
		prev := &DagSurgeryPreview{
			DryRun:               true,
			Action:               "update",
			TaskName:             taskName,
			WouldAffect:          collectSurgeryWouldAffect([]string{taskName}, affectedExtra),
			EffectiveStatsBefore: statsBefore,
			EffectiveStatsAfter:  statsAfter,
			Task:                 cp,
		}
		tx.rollbackLocked(nil)
		ls.mu.Unlock()
		return prev, cp, nil
	}

	reason := nonEmpty(strings.TrimSpace(req.Reason), "task specification/paths updated mid-flight")
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindCommitment,
		Action:   "task_updated",
		Author:   caller,
		TaskName: taskName,
		Channel:  "task:" + taskName,
		Text:     fmt.Sprintf("Task %q updated (spec_rev=%d): %s", taskName, rec.SpecRevision, reason),
		Head:     ls.aggregate.NexumPlanHead(),
		Meta: map[string]string{
			"spec_revision": fmt.Sprintf("%d", rec.SpecRevision),
			"task_id":       rec.TaskID,
		},
	})

	ls.aggregate.Touch(now)
	ls.dirtySet.MarkTask(taskName)
	for _, r := range expanded {
		ls.dirtySet.MarkTask(r.Name)
	}
	ls.dirtySet.MarkMeta()

	if fErr := ls.flushDirtyLocked(); fErr != nil {
		tx.rollbackLocked(committed)
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
		return nil, nil, fErr
	}

	var affectedSwarms []string
	if m != nil && m.pathIndex != nil {
		affectedSwarms = m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), taskName)
		if ls.aggregate.AutoDispatch() && rec.Status == TaskStatusUnclaimed && (len(rec.OwnedPaths) > 0 || len(rec.ReadPaths) > 0) {
			m.pathIndex.RegisterWaitingTask(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(rec, ""))
		}
		if len(affectedSwarms) > 0 {
			m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
		}
	}

	wakes := m.drainWaitingPathsLocked(ls, false)

	cp := cloneTaskForSurgery(rec)
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if len(affectedSwarms) > 0 {
		m.DrainWaitingPathsForSwarms(affectedSwarms)
	}
	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	return nil, cp, nil
}

// HoldTask transitions an unclaimed or waiting task to TaskStatusWaitingHold,
// preserving PreHoldStatus and HoldReason and withdrawing it from auto-dispatch/claiming.
func (m *Manager) HoldTask(req HoldTaskRequest) (*TaskRecord, error) {
	_, cp, err := m.holdTaskWithPreview(req)
	return cp, err
}

// PreviewHoldTask simulates HoldTask inside surgeryTx and rolls back cleanly with zero mutations.
func (m *Manager) PreviewHoldTask(req HoldTaskRequest) (*DagSurgeryPreview, error) {
	req.DryRun = true
	prev, _, err := m.holdTaskWithPreview(req)
	return prev, err
}

func (m *Manager) holdTaskWithPreview(req HoldTaskRequest) (*DagSurgeryPreview, *TaskRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, nil, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return nil, nil, err
	}
	if !canPerformDagSurgery(ls.aggregate.Member(caller)) {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("only coordinator or planner may hold tasks (caller=@%s)", caller)
	}

	taskName := sanitizeName(req.TaskName)
	rec, ok := ls.aggregate.LookupTask(taskName)
	if !ok || rec == nil {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	switch rec.Status {
	case TaskStatusUnclaimed, TaskStatusWaitingDeps, TaskStatusWaitingGate, TaskStatusWaitingPaths, TaskStatusWaitingHold:
	default:
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("cannot hold task %q in status %q (must be unclaimed or waiting)", taskName, rec.Status)
	}

	if err := ls.ensureSurgeryTasksAvailableLocked(taskName, false); err != nil {
		ls.mu.Unlock()
		return nil, nil, err
	}

	now := time.Now().UTC()
	reason := nonEmpty(strings.TrimSpace(req.Reason), "placed on hold by operator/coordinator")
	var statsBefore EffectiveTaskStats
	if req.DryRun {
		statsBefore = ls.aggregate.EffectiveTaskStats()
	}
	tx := ls.beginSurgeryTxLocked()
	next, err := ls.aggregate.HoldSurgeryTask(rec.Name, lifecycle.VersionOf(rec), reason, now)
	if err != nil {
		tx.rollbackLocked(nil)
		ls.mu.Unlock()
		return nil, nil, err
	}
	*rec = *next

	if req.DryRun {
		cp := cloneTaskForSurgery(rec)
		statsAfter := ls.aggregate.EffectiveTaskStats()
		prev := &DagSurgeryPreview{
			DryRun:               true,
			Action:               "hold",
			TaskName:             taskName,
			WouldAffect:          []string{taskName},
			EffectiveStatsBefore: statsBefore,
			EffectiveStatsAfter:  statsAfter,
			Task:                 cp,
		}
		tx.rollbackLocked(nil)
		ls.mu.Unlock()
		return prev, cp, nil
	}

	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindCommitment,
		Action:   "task_held",
		Author:   caller,
		TaskName: taskName,
		Channel:  "task:" + taskName,
		Text:     fmt.Sprintf("Task %q placed on hold (was %s): %s", taskName, rec.PreHoldStatus, reason),
		Meta: map[string]string{
			"pre_hold_status": rec.PreHoldStatus,
			"status":          TaskStatusWaitingHold,
		},
	})

	ls.aggregate.Touch(now)
	ls.dirtySet.MarkTask(taskName)
	ls.dirtySet.MarkMeta()
	if fErr := ls.flushDirtyLocked(); fErr != nil {
		tx.rollbackLocked(nil)
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
		return nil, nil, fErr
	}

	affectedSwarms := m.commitSurgeryPathIndexLocked(ls, []string{taskName}, nil)
	wakes := m.drainWaitingPathsLocked(ls, false)

	cp := cloneTaskForSurgery(rec)
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if len(affectedSwarms) > 0 {
		m.DrainWaitingPathsForSwarms(affectedSwarms)
	}
	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	return nil, cp, nil
}

// ResumeTask transitions a TaskStatusWaitingHold task back out of hold by
// re-evaluating live dependency and Accord gate state (never blindly restoring a stale PreHoldStatus).
func (m *Manager) ResumeTask(req HoldTaskRequest) (*TaskRecord, error) {
	_, cp, err := m.resumeTaskWithPreview(req)
	return cp, err
}

// PreviewResumeTask simulates ResumeTask inside surgeryTx and rolls back cleanly with zero mutations.
func (m *Manager) PreviewResumeTask(req HoldTaskRequest) (*DagSurgeryPreview, error) {
	req.DryRun = true
	prev, _, err := m.resumeTaskWithPreview(req)
	return prev, err
}

func (m *Manager) resumeTaskWithPreview(req HoldTaskRequest) (*DagSurgeryPreview, *TaskRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, nil, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return nil, nil, err
	}
	if !canPerformDagSurgery(ls.aggregate.Member(caller)) {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("only coordinator or planner may resume tasks (caller=@%s)", caller)
	}

	taskName := sanitizeName(req.TaskName)
	rec, ok := ls.aggregate.LookupTask(taskName)
	if !ok || rec == nil {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	if rec.Status != TaskStatusWaitingHold {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("task %q is in status %q (must be waiting_hold to resume)", taskName, rec.Status)
	}

	if err := ls.ensureSurgeryTasksAvailableLocked(taskName, false); err != nil {
		ls.mu.Unlock()
		return nil, nil, err
	}

	now := time.Now().UTC()
	var statsBefore EffectiveTaskStats
	if req.DryRun {
		statsBefore = ls.aggregate.EffectiveTaskStats()
	}
	tx := ls.beginSurgeryTxLocked()
	next, err := ls.aggregate.ResumeSurgeryTask(rec.Name, lifecycle.VersionOf(rec), now)
	if err != nil {
		tx.rollbackLocked(nil)
		ls.mu.Unlock()
		return nil, nil, err
	}
	*rec = *next

	var committed []*TaskRecord
	if !rec.PlanRegistered && !req.DryRun {
		reg, regErr := m.tryRegisterTasksInPlanLocked(ls, []*TaskRecord{rec})
		committed = reg
		if regErr != nil {
			tx.rollbackLocked(committed)
			ls.mu.Unlock()
			return nil, nil, regErr
		}
	} else {
		pinned, depsReady, _, _, pinErr := ls.resolveDepsWithOnSkipLocked(rec)
		if pinErr != nil {
			tx.rollbackLocked(nil)
			ls.mu.Unlock()
			return nil, nil, pinErr
		}
		m.applyTaskReadyTransitionLocked(ls, rec, pinned, depsReady, now, false)
	}

	if req.DryRun {
		var wouldUnlock []string
		if rec.Status == TaskStatusUnclaimed {
			wouldUnlock = []string{taskName}
		}
		cp := cloneTaskForSurgery(rec)
		statsAfter := ls.aggregate.EffectiveTaskStats()
		prev := &DagSurgeryPreview{
			DryRun:               true,
			Action:               "resume",
			TaskName:             taskName,
			WouldAffect:          []string{taskName},
			WouldUnlock:          wouldUnlock,
			EffectiveStatsBefore: statsBefore,
			EffectiveStatsAfter:  statsAfter,
			Task:                 cp,
		}
		tx.rollbackLocked(nil)
		ls.mu.Unlock()
		return prev, cp, nil
	}

	reason := nonEmpty(strings.TrimSpace(req.Reason), "resumed from hold")
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindCommitment,
		Action:   "task_resumed",
		Author:   caller,
		TaskName: taskName,
		Channel:  "task:" + taskName,
		Text:     fmt.Sprintf("Task %q resumed (live status=%s): %s", taskName, rec.Status, reason),
		Meta: map[string]string{
			"status": rec.Status,
		},
	})

	ls.aggregate.Touch(now)
	ls.dirtySet.MarkTask(taskName)
	ls.dirtySet.MarkMeta()
	if fErr := ls.flushDirtyLocked(); fErr != nil {
		tx.rollbackLocked(committed)
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
		return nil, nil, fErr
	}

	affectedSwarms := m.commitSurgeryPathIndexLocked(ls, nil, []*TaskRecord{rec})
	wakes := m.drainWaitingPathsLocked(ls, false)
	cp := cloneTaskForSurgery(rec)
	shouldPostDispatch := ls.aggregate.AutoDispatch() && rec.Status == TaskStatusUnclaimed
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if len(affectedSwarms) > 0 {
		m.DrainWaitingPathsForSwarms(affectedSwarms)
	}
	if shouldPostDispatch {
		m.runPostSettlementAutoDispatch(ls)
	}
	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	return nil, cp, nil
}

// PreviewSetSwarmPaused simulates SetSwarmPaused inside surgeryTx and rolls back cleanly with zero mutations.
func (m *Manager) PreviewSetSwarmPaused(swarmID, callerConvID string, paused bool, reason string) (*DagSurgeryPreview, error) {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return nil, err
	}
	if !canPerformDagSurgery(ls.aggregate.Member(caller)) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("only coordinator or planner may pause/resume swarm (caller=@%s)", caller)
	}
	now := time.Now().UTC()
	statsBefore := ls.aggregate.EffectiveTaskStats()
	tx := ls.beginSurgeryTxLocked()
	ls.aggregate.SetPaused(paused)
	ls.aggregate.Touch(now)
	statsAfter := ls.aggregate.EffectiveTaskStats()
	action := "resume_swarm"
	if paused {
		action = "pause_swarm"
	}
	pVal := paused
	prev := &DagSurgeryPreview{
		DryRun:               true,
		Action:               action,
		EffectiveStatsBefore: statsBefore,
		EffectiveStatsAfter:  statsAfter,
		SwarmPausedAfter:     &pVal,
	}
	tx.rollbackLocked(nil)
	ls.mu.Unlock()
	return prev, nil
}

// SetSwarmPaused toggles SwarmSnapshot.Paused to pause or resume swarm-wide
// auto-claiming and auto-dispatch without terminating active workers.
func (m *Manager) SetSwarmPaused(swarmID, callerConvID string, paused bool, reason string) (*SwarmSummary, error) {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return nil, err
	}
	if !canPerformDagSurgery(ls.aggregate.Member(caller)) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("only coordinator or planner may pause/resume swarm (caller=@%s)", caller)
	}

	now := time.Now().UTC()
	tx := ls.beginSurgeryTxLocked()
	ls.aggregate.SetPaused(paused)
	ls.aggregate.Touch(now)
	action := "swarm_resumed"
	verb := "resumed"
	if paused {
		action = "swarm_paused"
		verb = "paused"
	}
	text := fmt.Sprintf("Swarm %s %s", ls.aggregate.SwarmID(), verb)
	if r := strings.TrimSpace(reason); r != "" {
		text += ": " + r
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:   BoardKindCommitment,
		Action: action,
		Author: caller,
		Text:   text,
		Meta: map[string]string{
			"paused": fmt.Sprintf("%v", paused),
		},
	})
	ls.dirtySet.MarkMeta()
	if fErr := ls.flushDirtyLocked(); fErr != nil {
		tx.rollbackLocked(nil)
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
		return nil, fErr
	}
	var wakes []wakeRequest
	if !paused {
		wakes = m.drainWaitingPathsLocked(ls, false)
	}
	sum := ls.aggregate.Summary(ls.depth)
	sum.Paused = ls.aggregate.Paused()
	sum.Archived = ls.aggregate.Archived()
	shouldPostDispatch := !paused && ls.aggregate.AutoDispatch()
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if shouldPostDispatch {
		m.runPostSettlementAutoDispatch(ls)
	}
	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	return &sum, nil
}

// SetSwarmArchived toggles SwarmSnapshot.Archived atomically and refreshes the
// swarm summary view cleanly (safe on both active and completed swarms).
func (m *Manager) SetSwarmArchived(swarmID string, archived bool) (*SwarmSummary, error) {
	ls, err := m.getLive(strings.TrimSpace(swarmID))
	if err != nil {
		return nil, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	tx := ls.beginSurgeryTxLocked()
	ls.aggregate.SetArchived(archived)
	ls.aggregate.Touch(now)
	ls.dirtySet.MarkMeta()
	if fErr := ls.flushDirtyLocked(); fErr != nil {
		tx.rollbackLocked(nil)
		ls.mu.Unlock()
		return nil, fErr
	}
	sum := ls.aggregate.Summary(ls.depth)
	sum.Archived = ls.aggregate.Archived()
	sum.Paused = ls.aggregate.Paused()
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	m.scheduleActiveConvsSync()
	return &sum, nil
}

func surgeryTaskEdit(rec *TaskRecord) lifecycle.SurgeryTaskEdit {
	return lifecycle.SurgeryTaskEdit{Purpose: rec.Purpose, AcceptanceCriteria: rec.AcceptanceCriteria,
		OwnedPaths: rec.OwnedPaths, ReadPaths: rec.ReadPaths, RequiredWitnesses: rec.RequiredWitnesses,
		ReadOnly: rec.ReadOnly, HeavyCompute: rec.HeavyCompute, CostTier: rec.CostTier, Now: rec.UpdatedAt}
}

type surgeryMemberSubscriptions struct {
	expected      lifecycle.EnrollmentObservation
	subscriptions []string
}
