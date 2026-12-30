package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/resources"
	"github.com/WillBeebe/nexum/v3/nex"
)

// claimAfterUnlockTestHook lets tests deterministically mutate swarm state during
// claimTaskLocked's unlocked protocol I/O window. Zero-overhead nil in production.
var claimAfterUnlockTestHook atomic.Pointer[func(swarmID, taskName string)]

// Include the switch timestamp so returning to the original model cannot
// erase an intermediate switch. Persist no provider identifiers in this key.
func claimModelSHA256(mem *MemberRecord) string {
	if mem == nil || mem.Transport == TransportExec {
		return ""
	}
	return policy.Digest(fmt.Sprintf("%q/%q/%q/%q", mem.Transport, mem.ModelFamily, reportModelID(mem), mem.LastModelSwitchAt.UTC().Format(time.RFC3339Nano)))
}

// buildClaimReworkNotes constructs rework guidance for a claimed task from
// wakeReasonOverride and (on gen > 1) any prior rejection reason / witness
// dissent rationales before claimTaskLocked resets rec.Reviews and rec.ResolutionReason.
func buildClaimReworkNotes(wakeReasonOverride string, nextGen uint64, resolutionReason string, priorReviews []ReviewRecord) string {
	var dissentNotes []string
	if nextGen > 1 {
		for _, rev := range priorReviews {
			if rev.Dissent && strings.TrimSpace(rev.Assessment) != "" {
				dissentNotes = append(dissentNotes, fmt.Sprintf("@%s: %s", rev.Witness, truncateText(strings.TrimSpace(rev.Assessment), maxReworkDissentAssessmentLen)))
			}
		}
	}
	if notes := strings.TrimSpace(wakeReasonOverride); notes != "" {
		if len(dissentNotes) > 0 && !strings.Contains(notes, "Dissent:") {
			notes += " | Dissent: " + strings.Join(dissentNotes, "; ")
		}
		return notes
	}
	if nextGen <= 1 {
		return ""
	}
	var parts []string
	if reason := strings.TrimSpace(resolutionReason); reason != "" {
		parts = append(parts, reason)
	}
	if len(dissentNotes) > 0 {
		parts = append(parts, "Dissent: "+strings.Join(dissentNotes, "; "))
	}
	return strings.Join(parts, " | ")
}

// ClaimTaskRequest claims a generation-fenced TaskLease and commits a ProtocolVersionV3 attempt.
type ClaimTaskRequest struct {
	SwarmID         string   `json:"swarm_id"`
	CallerConvID    string   `json:"caller_conv_id"`
	TaskName        string   `json:"task_name"`
	Assignee        string   `json:"assignee,omitempty"`
	Witness         string   `json:"witness,omitempty"`
	Witnesses       []string `json:"witnesses,omitempty"`
	WitnessStrategy string   `json:"witness_strategy,omitempty"` // least_loaded (default) | cross_family | round_robin | all_verifiers
	WitnessCount    int      `json:"witness_count,omitempty"`    // desired verifier count (default 2 for cross_family, 1 otherwise)
	SuppressWake    bool     `json:"suppress_wake,omitempty"`
	AllowMultiLease bool     `json:"allow_multi_lease,omitempty"`
	NextReady       bool     `json:"next_ready,omitempty"`
	TaskPrefix      string   `json:"task_prefix,omitempty"`
}

// ClaimTaskResult wraps ClaimTask/ClaimNextReady with explicit queue-empty telemetry.
type ClaimTaskResult struct {
	Task           *TaskRecord `json:"task,omitempty"`
	Claimed        bool        `json:"claimed"`
	QueueEmpty     bool        `json:"queue_empty,omitempty"`
	RemainingReady int         `json:"remaining_ready,omitempty"`
}

// ClaimBatchResult summarizes a batched ClaimTasksBatch call.
type ClaimBatchResult struct {
	Claimed []*TaskRecord `json:"claimed"`
	Errors  []string      `json:"errors,omitempty"`
}

func (ls *liveSwarm) acquireTaskOpLocked(taskName string, inheritedTok uint64) (uint64, bool, error) {
	return ls.aggregate.AcquireTaskOperation(taskName, inheritedTok)
}

func (ls *liveSwarm) releaseTaskOpLocked(taskName string, tok uint64, owned bool) {
	ls.aggregate.ReleaseTaskOperation(taskName, tok, owned)
}

func (m *Manager) claimTaskLocked(ls *liveSwarm, caller string, req ClaimTaskRequest, deferPersist bool, wakeReasonOverride string, inheritedOpTok uint64, leaseAlreadyHeld bool) (*TaskRecord, *wakeRequest, error) {
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		return nil, nil, fmt.Errorf("swarm %q is not active", ls.swarmID)
	}
	if ls.aggregate.Paused() {
		return nil, nil, fmt.Errorf("swarm %q is paused; resume before claiming tasks", ls.aggregate.SwarmID())
	}
	assignee := normalizeMemberName(req.Assignee)
	if assignee == "" {
		assignee = caller
	}
	callerRec := ls.aggregate.Member(caller)
	if callerRec == nil {
		return nil, nil, fmt.Errorf("caller @%s not found", caller)
	}
	assigneeMem, ok := ls.aggregate.LookupMember(assignee)
	if !ok || assigneeMem.State == MemberStateKilled {
		return nil, nil, fmt.Errorf("assignee @%s is not an active member", assignee)
	}
	assigneeWSMode := assigneeMem.WorkspaceMode
	if assigneeWSMode == "" {
		assigneeWSMode = WorkspaceInherit
	}
	assigneeTransport := assigneeMem.Transport
	assigneeConvID := assigneeMem.ConversationID
	assigneeModelEnum := assigneeMem.ModelEnum

	var rec *TaskRecord
	var taskName string

	if req.NextReady && strings.TrimSpace(req.TaskName) == "" {
		cand, _ := m.findNextReadyTaskLocked(ls, req.TaskPrefix, assigneeWSMode, memberCostRank(assigneeMem), assigneeMem)
		if cand == nil {
			return nil, nil, ErrQueueEmpty
		}
		rec = cand
		taskName = cand.Name
	} else {
		taskName = sanitizeName(req.TaskName)
		rec, ok = ls.aggregate.LookupTask(taskName)
		if !ok {
			return nil, nil, fmt.Errorf("task %q not found", req.TaskName)
		}
		if rec.Status == TaskStatusWaitingHold {
			return nil, nil, fmt.Errorf("task %q is on hold (waiting_hold); resume before claiming", taskName)
		}
		if IsTaskTerminalStatus(rec.Status) {
			return nil, nil, fmt.Errorf("cannot claim task %q in terminal status %q", taskName, rec.Status)
		}
		if !rec.PlanRegistered {
			if err := m.tryRegisterTaskInPlanLocked(ls, rec); err != nil {
				return nil, nil, err
			}
			if !rec.PlanRegistered {
				return nil, nil, fmt.Errorf("task %q is blocked waiting on upstream dependencies", taskName)
			}
		}
		if rec.Status == TaskStatusWaitingDeps {
			pinned, readyDeps, pinErr := ls.resolvePinnedDepsLocked(rec)
			if pinErr != nil {
				return nil, nil, pinErr
			}
			if !readyDeps {
				return nil, nil, fmt.Errorf("task %q is blocked waiting on upstream dependencies", taskName)
			}
			next, _, readinessErr := ls.aggregate.RefreshTaskReadiness(taskName, lifecycle.VersionOf(rec), 0, pinned, true, true, false, time.Now().UTC())
			if readinessErr != nil {
				return nil, nil, readinessErr
			}
			rec = next
		}
		if rec.Status == TaskStatusWaitingGate || rec.Status == TaskStatusBlocked {
			gReady, gMismatch := ls.evaluateGateDepsLocked(rec)
			if !gReady {
				if gMismatch {
					next, _, readinessErr := ls.aggregate.RefreshTaskReadiness(taskName, lifecycle.VersionOf(rec), 0, rec.PinnedDeps, true, false, true, time.Now().UTC())
					if readinessErr != nil {
						return nil, nil, readinessErr
					}
					rec = next
					return nil, nil, fmt.Errorf("task %q is blocked by AccordGate outcome mismatch", taskName)
				}
				return nil, nil, fmt.Errorf("task %q is waiting for AccordGate resolution", taskName)
			}
			next, _, readinessErr := ls.aggregate.RefreshTaskReadiness(taskName, lifecycle.VersionOf(rec), 0, rec.PinnedDeps, true, true, false, time.Now().UTC())
			if readinessErr != nil {
				return nil, nil, readinessErr
			}
			rec = next
		}
	}

	if assignee != caller && callerRec.Role != RoleCoordinator && callerRec.Role != RolePlanner {
		return nil, nil, fmt.Errorf("only coordinator or planner can assign task %q to @%s", taskName, assignee)
	}
	inFlightClaimOwned := false
	if IsDispatchableWorkerRole(assigneeMem.Role) && !req.AllowMultiLease {
		if existing := ls.firstActiveTaskLeaseLocked(assignee, taskName); existing != "" {
			return nil, nil, fmt.Errorf("worker @%s already holds active task lease %q; report it via nex_work_report or set allow_multi_lease=true before claiming %q", assignee, existing, taskName)
		}
		if inFlight := ls.inFlightClaimByAssignee[assignee]; inFlight != "" && inFlight != taskName {
			return nil, nil, fmt.Errorf("worker @%s already has an in-flight claim for %q; wait or set allow_multi_lease=true before claiming %q", assignee, inFlight, taskName)
		}
		if ls.inFlightClaimByAssignee == nil {
			ls.inFlightClaimByAssignee = make(map[string]string)
		}
		if _, exists := ls.inFlightClaimByAssignee[assignee]; !exists {
			ls.inFlightClaimByAssignee[assignee] = taskName
			inFlightClaimOwned = true
		}
	}
	if inFlightClaimOwned {
		defer func() {
			if ls.inFlightClaimByAssignee[assignee] == taskName {
				delete(ls.inFlightClaimByAssignee, assignee)
			}
		}()
	}
	// Recheck even directed assignments and stale queue candidates before
	// reserving capacity or invoking a model switch.
	if err := m.checkObligationLocked(ls, assigneeMem, rec); err != nil {
		return nil, nil, err
	}
	if err := taskRequirementMismatchErrLocked(ls, assigneeMem, rec); err != nil {
		return nil, nil, err
	}
	if memberUsesLocalAIMDQuota(assigneeMem) {
		preMutMem := cloneMember(assigneeMem)
		revertPreMut := func() {
			if reverted, rErr := ls.aggregate.RestoreMemberModelSnapshot(lifecycle.ObserveEnrollment(assigneeMem), preMutMem); rErr == nil && reverted != nil {
				*assigneeMem = *reverted
				ls.dirtySet.MarkMember(assignee)
			} else {
				*assigneeMem = *preMutMem
			}
		}
		var annealed bool
		if m == nil || m.dynamicModel == nil || !m.dynamicModel.hasApplicablePreparedStartLocked(ls, caller, taskName, assignee) {
			annealed, _ = m.maybeAnnealEligibleWorkerLocked(ls, assigneeMem, taskName, annealMinRank(rec.CostTier))
		}
		switched, available := m.ensureCodexClaimRouteLocked(ls, assigneeMem, taskName)
		if !available {
			badEnum := assigneeMem.ModelEnum
			if annealed {
				revertPreMut()
			}
			return nil, nil, fmt.Errorf("task %q deferred: Codex model or effort %q is unavailable for @%s", taskName, badEnum, assignee)
		}
		if annealed || switched {
			if err := guideTaskClaimErrorLocked(ls, assigneeMem, rec); err != nil {
				revertPreMut()
				return nil, nil, err
			}
		}
		assigneeModelEnum = assigneeMem.ModelEnum
	}
	if (strings.TrimSpace(req.Witness) != "" || len(req.Witnesses) > 0) &&
		!MemberCanAssignWitnesses(callerRec) {
		// Permit non-coordinators without PermitAssignWitnesses ONLY when echoing the exact
		// coordinator-pinned rec.RequiredWitnesses (never allowing workers, planners, or
		// attenuated sub-roles to choose, add, remove, or substitute witnesses).
		var requestedWits []string
		for _, w := range req.Witnesses {
			if wn := normalizeMemberName(w); wn != "" && !slices.Contains(requestedWits, wn) {
				requestedWits = append(requestedWits, wn)
			}
		}
		if wn := normalizeMemberName(req.Witness); wn != "" && !slices.Contains(requestedWits, wn) {
			requestedWits = append(requestedWits, wn)
		}
		sort.Strings(requestedWits)
		pinnedWits := slices.Clone(rec.RequiredWitnesses)
		sort.Strings(pinnedWits)
		if len(pinnedWits) == 0 || !slices.Equal(requestedWits, pinnedWits) {
			return nil, nil, fmt.Errorf("nexum independence violation: only coordinator (or member with %s permission) may set or override required_witnesses on task %q (caller=@%s role=%s)", PermitAssignWitnesses, taskName, caller, callerRec.Role)
		}
	}
	if ls.treeTracker != nil {
		var ut *UsageTracker
		if m != nil {
			ut = m.usageTracker
		}
		if exceeded, reason := ls.treeTracker.IsBudgetExceeded(ls.swarmID, ut); exceeded {
			return nil, nil, fmt.Errorf("tree budget exceeded: %s", reason)
		}
	}

	// Acquire per-task inFlightOp token (inheriting caller's token on synchronous AutoReclaim).
	opTok, opOwned, opErr := ls.acquireTaskOpLocked(taskName, inheritedOpTok)
	if opErr != nil {
		return nil, nil, opErr
	}
	defer ls.releaseTaskOpLocked(taskName, opTok, opOwned)

	// Fail-closed PathEnvelope and child WorkspaceInherit non-empty OwnedPaths validation.
	var pathEnvelope []string
	if ls.aggregate.Lineage() != nil {
		pathEnvelope = ls.aggregate.Lineage().PathEnvelope
	}
	if _, _, pErr := ValidateTaskPathsAgainstEnvelope(
		rec.Name, rec.OwnedPaths, rec.ReadPaths, rec.ReadOnly, ls.depth, pathEnvelope, assigneeWSMode, true,
	); pErr != nil {
		return nil, nil, pErr
	}

	if assignee == RoleCoordinator {
		return nil, nil, errors.New("nexum independence violation: @coordinator is task owner/decider and cannot be the task worker; spawn a named worker")
	}

	// Reserve exact generation/operation references in the existing tree→host order.
	resourceScope := resources.Scope{SwarmID: ls.swarmID, TaskName: taskName, Generation: rec.Generation + 1, Operation: opTok}
	var rootResources *resources.RootResources
	var localResources *resources.HostActive
	if ls.treeTracker != nil {
		rootResources = ls.treeTracker.RootResources
	}
	maxLoc := 0
	if isLocalActiveConvEligible(assigneeConvID, assigneeTransport) && m != nil {
		localResources = m.localActive
		maxLoc = m.maxLocalActiveLimit()
	}
	executionReservation, admissionErr := resources.ReserveExecution(resourceScope, assigneeConvID, rootResources, localResources, maxLoc)
	if admissionErr != nil {
		var blocked *resources.AdmissionError
		if errors.As(admissionErr, &blocked) && blocked.Stage == resources.AdmissionTree {
			return nil, nil, fmt.Errorf("tree concurrent active limit reached (%d/%d); task %q deferred until capacity frees", ls.treeTracker.ConcurrentActiveCount(), ls.treeTracker.ConcurrentActiveLimit(), taskName)
		}
		return nil, nil, fmt.Errorf("local active conversation cap reached (%d/%d, %s); task %q queued until local slot frees", localResources.Count(), maxLoc, EnvMaxLocalActive, taskName)
	}
	rollbackExecSlots := executionReservation.Release

	origPinnedWitnesses := slices.Clone(rec.RequiredWitnesses)
	witnessNames, policyErr := m.selectWitnessesWithPolicyLocked(ls, rec, assignee, req)
	if policyErr != nil {
		rollbackExecSlots()
		return nil, nil, policyErr
	}
	if len(witnessNames) == 0 {
		rollbackExecSlots()
		return nil, nil, fmt.Errorf("nexum independence violation: no eligible independent witness available for task %q (depth=%d)", taskName, ls.depth)
	}
	for _, wn := range witnessNames {
		if ls.depth > 0 && wn == RoleCoordinator {
			rollbackExecSlots()
			return nil, nil, fmt.Errorf("nexum independence violation: child swarm @coordinator cannot witness task %q (depth=%d)", taskName, ls.depth)
		}
		if wn == assignee {
			rollbackExecSlots()
			return nil, nil, fmt.Errorf("nexum independence violation: worker @%s cannot witness its own task %q", assignee, taskName)
		}
		wm, exists := ls.aggregate.LookupMember(wn)
		if !exists || wm.State == MemberStateKilled {
			rollbackExecSlots()
			return nil, nil, fmt.Errorf("witness @%s is not an active swarm member", wn)
		}
		if wm.Role == RolePlanner || IsAttenuatedSubRole(wm.Role) {
			rollbackExecSlots()
			return nil, nil, fmt.Errorf("nexum independence violation: %s @%s cannot witness task %q", wm.Role, wn, taskName)
		}
		if !ls.isCrossTreeWitnessDisjointLocked(wn, wm.PublicID, wm.ConversationID, assigneeMem) {
			rollbackExecSlots()
			return nil, nil, fmt.Errorf("nexum independence violation: witness @%s overlaps worker, fork lineage, or ancestor identity on task %q", wn, taskName)
		}
		if wDec := ls.reviewEligibilityLocked(wm, rec); !wDec.Allowed {
			rollbackExecSlots()
			return nil, nil, fmt.Errorf("witness @%s: %w", wn, checkEligibility(wDec, RoleVerifier))
		}
	}
	if err := ls.aggregate.SetTaskWitnesses(taskName, opTok, witnessNames); err != nil {
		rollbackExecSlots()
		return nil, nil, err
	}
	defer ls.aggregate.ClearTaskWitnesses(taskName, opTok)

	// Reserve provisional path lease in leaf-locked pathLeaseIndex before releasing ls.mu for I/O.
	provisionalLeaseHeld := leaseAlreadyHeld
	rollbackLeaseOnErr := func() {
		rollbackExecSlots()
		if provisionalLeaseHeld && m != nil && m.pathIndex != nil {
			m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), taskName)
			if leaseAlreadyHeld {
				m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
			}
			provisionalLeaseHeld = false
		}
	}
	bypassLocalPathIndex := memberBypassesLocalPathIndex(assigneeMem)
	if !leaseAlreadyHeld && !bypassLocalPathIndex && (len(rec.OwnedPaths) > 0 || len(rec.ReadPaths) > 0) && m != nil && m.pathIndex != nil {
		conflict, pErr := m.pathIndex.TryAcquire(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(rec, assignee))
		if pErr != nil {
			rollbackExecSlots()
			return nil, nil, pErr
		}
		if conflict != nil {
			m.registerCrossSwarmPathWatcherLocked(ls, taskName, len(rec.OwnedPaths) > 0, conflict)
			rollbackExecSlots()
			return nil, nil, m.formatPathConflictErrorLocked(ls, conflict)
		}
		provisionalLeaseHeld = true
	}

	coordPub, ok, err := ls.vault.PublicKey(RoleCoordinator)
	if err != nil || !ok {
		rollbackLeaseOnErr()
		return nil, nil, errors.New("coordinator identity missing")
	}
	workerPub, ok, err := ls.vault.PublicKey(assignee)
	if err != nil || !ok {
		rollbackLeaseOnErr()
		return nil, nil, fmt.Errorf("worker @%s identity missing", assignee)
	}

	if m.hasObligationsLocked(ls) && workerPub.ID() != assigneeMem.PublicID {
		rollbackLeaseOnErr()
		return nil, nil, errors.New("obligation worker identity does not match vault")
	}

	claimParentLease, claimEnvelope, subLeaseErr := buildTaskSubLeaseForClaim(ls.aggregate.Metadata(), rec)
	if subLeaseErr != nil {
		rollbackLeaseOnErr()
		return nil, nil, subLeaseErr
	}

	type actorPair struct {
		name  string
		vault *KeyVault
		pub   nex.Public
	}
	participants := []nex.Public{coordPub, workerPub}
	admitActors := []actorPair{
		{RoleCoordinator, ls.vault, coordPub},
		{assignee, ls.vault, workerPub},
	}
	var subleaseDeciderPub nex.Public
	if hasSubleaseOrDelegationLineage(ls.aggregate.Metadata(), claimParentLease != nil) {
		_, dPub, dErr := ls.vault.EnsureIdentity(subleaseDeciderVaultKey)
		if dErr != nil {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("ensure sublease decider identity: %w", dErr)
		}
		subleaseDeciderPub = dPub
		participants = append(participants, dPub)
		admitActors = append(admitActors, actorPair{subleaseDeciderVaultKey, ls.vault, dPub})
	}
	type witnessRoleMeta struct {
		name  string
		pubID string
	}
	var witnessMeta []witnessRoleMeta
	witnessIdentities := make([]lifecycle.MemberIdentity, 0, len(witnessNames))
	var reqWitnessPubIDs []string
	var allowedWitnessPubIDs []string
	seenWitnessNames := make(map[string]bool, len(witnessNames))
	seenWitnessPubIDs := make(map[string]bool, len(witnessNames))
	for _, wn := range witnessNames {
		if seenWitnessNames[wn] {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("duplicate required witness @%s on task %q", wn, taskName)
		}
		seenWitnessNames[wn] = true
		wm, exists := ls.aggregate.LookupMember(wn)
		if !exists || wm == nil || wm.State == MemberStateKilled {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("witness @%s is not an active swarm member", wn)
		}
		wVault := ls.memberVaultLocked(wn)
		if wVault == nil {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("witness @%s keyvault missing", wn)
		}
		wPub, ok, err := wVault.PublicKey(wn)
		if err != nil || !ok {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("witness @%s identity missing", wn)
		}
		if strings.TrimSpace(wm.PublicID) == "" || wm.PublicID != wPub.ID() {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("witness @%s identity does not match vault", wn)
		}
		if wPub.ID() == workerPub.ID() || seenWitnessPubIDs[wPub.ID()] {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("nexum independence violation: witness @%s shares a public identity on task %q", wn, taskName)
		}
		seenWitnessPubIDs[wPub.ID()] = true
		reqWitnessPubIDs = append(reqWitnessPubIDs, wPub.ID())
		allowedWitnessPubIDs = append(allowedWitnessPubIDs, wPub.ID())
		witnessMeta = append(witnessMeta, witnessRoleMeta{name: wn, pubID: wPub.ID()})
		witnessIdentities = append(witnessIdentities, lifecycle.MemberIdentity{
			Name: wn, ConversationID: wm.ConversationID, PublicID: wm.PublicID, CreatedAt: wm.CreatedAt,
		})
		if wn != RoleCoordinator {
			participants = append(participants, wPub)
			admitActors = append(admitActors, actorPair{wn, wVault, wPub})
		}
	}
	effectiveDissentPolicy := rec.DissentPolicy
	if effectiveDissentPolicy == "" {
		effectiveDissentPolicy = "block"
	}
	if !rec.DissentPolicyExplicit && effectiveDissentPolicy == "block" && len(reqWitnessPubIDs) >= 2 {
		effectiveDissentPolicy = "block_fast"
	}

	strictCF := ls.aggregate.RequireStrictCrossFamily()
	isCrossFamilyPolicy := strictCF ||
		strings.EqualFold(strings.TrimSpace(req.WitnessStrategy), "cross_family") ||
		strings.EqualFold(strings.TrimSpace(ls.aggregate.DefaultWitnessStrategy()), "cross_family")
	workerConcreteFam := concreteModelFamily(assigneeMem)
	assignedConcreteFams := make(map[string]bool, len(witnessNames))
	allAssignedDifferFromWorker := len(witnessNames) > 0 && workerConcreteFam != ""
	for _, wn := range witnessNames {
		wf := concreteModelFamily(ls.aggregate.Member(wn))
		if wf != "" {
			assignedConcreteFams[wf] = true
		}
		if wf == "" || wf == workerConcreteFam {
			allAssignedDifferFromWorker = false
		}
	}
	reqM := len(reqWitnessPubIDs)
	if effectiveDissentPolicy == "majority" && reqM > 0 {
		reqM = (reqM / 2) + 1
	}
	claimRequiredFamilies := 0
	claimRequireStrictCF := false
	if strictCF {
		if len(assignedConcreteFams) >= 2 {
			claimRequiredFamilies = min(len(assignedConcreteFams), reqM)
		} else if len(assignedConcreteFams) == 1 && reqM >= 1 {
			claimRequiredFamilies = 1
		}
		if allAssignedDifferFromWorker {
			claimRequireStrictCF = true
		}
	} else if isCrossFamilyPolicy && len(assignedConcreteFams) >= 2 {
		claimRequiredFamilies = min(len(assignedConcreteFams), reqM)
	}

	// Preauthorize independent reserve verifiers on ProtocolSpecV3 so P2A in-place
	// slot replacement can substitute a confirmed-dead reviewer without bumping
	// WorkGeneration or mutating the immutable ReviewSubject/ProtocolSpecV3.
	if len(witnessNames) > 0 {
		memberMap := ls.aggregate.Members()
		memberNames := make([]string, 0, len(memberMap))
		for mn := range memberMap {
			memberNames = append(memberNames, mn)
		}
		slices.Sort(memberNames)
		for _, mn := range memberNames {
			if len(allowedWitnessPubIDs) >= 64 {
				break
			}
			mm := memberMap[mn]
			if mm == nil || mm.Role != RoleVerifier || mm.State == MemberStateKilled || mm.Name == assignee || slices.Contains(witnessNames, mn) {
				continue
			}
			if !ls.isCrossTreeWitnessDisjointLocked(mn, mm.PublicID, mm.ConversationID, assigneeMem) {
				continue
			}
			if !ls.reviewEligibilityLocked(mm, rec).Allowed {
				continue
			}
			if strictCF {
				if mm.FallbackFrom3P {
					continue
				}
				candFam := concreteModelFamily(mm)
				if candFam == "" {
					continue
				}
				if claimRequireStrictCF && workerConcreteFam != "" && candFam == workerConcreteFam {
					continue
				}
				if len(assignedConcreteFams) > 0 && !assignedConcreteFams[candFam] {
					continue
				}
			} else if isCrossFamilyPolicy && len(assignedConcreteFams) >= 2 {
				candFam := concreteModelFamily(mm)
				if candFam == "" || !assignedConcreteFams[candFam] {
					continue
				}
			}
			wVault := ls.memberVaultLocked(mn)
			if wVault == nil {
				continue
			}
			wPub, ok, pErr := wVault.PublicKey(mn)
			if pErr != nil || !ok || strings.TrimSpace(mm.PublicID) == "" || mm.PublicID != wPub.ID() ||
				wPub.ID() == workerPub.ID() || slices.Contains(allowedWitnessPubIDs, wPub.ID()) {
				continue
			}
			allowedWitnessPubIDs = append(allowedWitnessPubIDs, wPub.ID())
			participants = append(participants, wPub)
		}
	}

	var preResolvedDeps []nex.TaskDependency
	hasPendingDeps := len(rec.PendingDeps) > 0
	if hasPendingDeps {
		pinned, depsReady, pinErr := ls.resolvePinnedDepsLocked(rec)
		if pinErr != nil {
			rollbackLeaseOnErr()
			return nil, nil, pinErr
		}
		if !depsReady {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("task %q is blocked waiting on upstream dependencies", taskName)
		}
		preResolvedDeps = pinned
	}

	delivery, err := ls.coordinateClaimLocked(caller, assignee, rec, req, witnessNames, wakeReasonOverride)
	if err != nil {
		rollbackLeaseOnErr()
		return nil, nil, err
	}
	h := ls.aggregate.Height()
	if h < 2 {
		h = 2
	}
	ls.aggregate.AdvanceCommitmentHeight(h + 1)
	expectedGen := rec.Generation
	nextGen := expectedGen + 1
	workBy := h + 10000
	returnBy := h + 20000
	leaseUntil := h + 25000

	goalID := ls.aggregate.NexumGoalID()
	taskID := rec.TaskID
	vault := ls.vault
	claimInput := lifecycle.ClaimCommit{
		TaskName: taskName, GoalID: goalID, TaskID: taskID, Expected: lifecycle.VersionOf(rec),
		Height: h, WorkBy: workBy, ReturnBy: returnBy, LeaseUntil: leaseUntil,
		TokenLimit: defaultProtocolTokenResourceLimit, Coordinator: coordPub, Worker: workerPub,
		SubleaseDecider: subleaseDeciderPub, Participants: slices.Clone(participants),
		RequiredWitnessIDs: slices.Clone(reqWitnessPubIDs), AllowedWitnessIDs: slices.Clone(allowedWitnessPubIDs),
		RequiredFamilies: claimRequiredFamilies, RequireStrictCrossFamily: claimRequireStrictCF, DissentPolicy: effectiveDissentPolicy,
		ResolvedDependencies: slices.Clone(preResolvedDeps), ParentLease: claimParentLease, Envelope: claimEnvelope,
	}
	claimSigners := make(map[string]commitment.Signer, len(admitActors))
	for _, actor := range admitActors {
		claimInput.AdmitActors = append(claimInput.AdmitActors, lifecycle.ClaimActor{Name: actor.name, Public: actor.pub})
		claimSigners[actor.name] = memberSignerV3{actor.vault, actor.name}
	}
	for _, witness := range witnessMeta {
		claimInput.Witnesses = append(claimInput.Witnesses, lifecycle.ClaimWitness{Name: witness.name, PublicID: witness.pubID})
	}

	rootID := ls.swarmID
	if ls.aggregate.Lineage() != nil && ls.aggregate.Lineage().RootSwarmID != "" {
		rootID = ls.aggregate.Lineage().RootSwarmID
	}
	prePolicySHA := modelguide.EligibilityPolicySHA()
	if prePolicySHA == "" || modelguide.Err() != nil || modelguide.Active() == nil {
		rollbackLeaseOnErr()
		return nil, nil, fmt.Errorf("task %q: model eligibility policy unavailable", taskName)
	}
	preDec := eligibilityForTask(assigneeMem, rec, ls.eligibilityOptionsForTaskLocked(assigneeMem, rec, witnessNames...))
	if !preDec.Allowed || preDec.PolicySHA != prePolicySHA {
		rollbackLeaseOnErr()
		if !preDec.Allowed {
			return nil, nil, fmt.Errorf("task %q: %w", taskName, checkEligibility(preDec, RoleWorker))
		}
		return nil, nil, fmt.Errorf("task %q: model eligibility policy_sha256 mismatch", taskName)
	}
	if wErr := ls.verifyClaimRequiredWitnessesLocked(rec, assignee, assigneeMem, witnessNames, claimInput, witnessIdentities, prePolicySHA); wErr != nil {
		rollbackLeaseOnErr()
		return nil, nil, wErr
	}
	preAdvice := eligibilityDecisionToAdvice(preDec, preDec.Advice.Work, preDec.Advice.Model)
	preModelSHA := claimModelSHA256(assigneeMem)
	preModelEnum, preModelLabel, preModelRequested := assigneeMem.ModelEnum, assigneeMem.ModelLabel, assigneeMem.ModelRequested
	checkpoint := claimCheckpoint{Version: 1, Caller: caller, ModelGuide: preAdvice,
		PolicySHA: prePolicySHA, ClaimModelSHA256: preModelSHA,
		ModelEnum: preModelEnum, ModelLabel: preModelLabel, ModelRequested: preModelRequested,
		Member:            lifecycle.MemberIdentity{Name: assignee, ConversationID: assigneeConvID, PublicID: assigneeMem.PublicID, CreatedAt: assigneeMem.CreatedAt},
		WitnessIdentities: witnessIdentities,
		Commit:            claimInput, Witnesses: slices.Clone(witnessNames), Transport: assigneeTransport, BypassLocalPaths: bypassLocalPathIndex, SuppressWake: req.SuppressWake}
	journal := m.operationJournal
	if journal != nil {
		if err := ls.persistDurableProjectionLocked(); err != nil {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("persist claim preconditions: %w", err)
		}
	}
	// The reservation and provisional path lease protect the detached command
	// while its intent, protocol receipt, and recovery checkpoint are persisted.
	// Pin chosen witnesses across the unlocked I/O window so background verifier
	// retirement cannot kill a witness mid-claim.
	if ls.inFlightWitnessClaims == nil && len(witnessNames) > 0 {
		ls.inFlightWitnessClaims = make(map[string]int, len(witnessNames))
	}
	for _, wn := range witnessNames {
		ls.inFlightWitnessClaims[wn]++
	}
	ls.mu.Unlock()
	if hook := claimAfterUnlockTestHook.Load(); hook != nil && *hook != nil {
		(*hook)(ls.swarmID, taskName)
	}

	var claimReceipt lifecycle.ClaimReceipt
	claimOperation, ioErr := beginJournaledClaim(journal, ls.swarmID, rootID, checkpoint)
	if ioErr == nil {
		stores, _, releaseStores, sErr := ls.residency.Acquire()
		if sErr != nil {
			ioErr = fmt.Errorf("acquire swarm stores for claim %q: %w", taskName, sErr)
		} else {
			claimReceipt, ioErr = (commitment.ClaimAdapter{Stores: stores, Signers: claimSigners, Claims: vault}).CommitClaim(claimInput)
			if ioErr == nil && claimOperation != nil {
				ioErr = commitment.VerifyClaimReceipt(stores, vault, claimInput, claimReceipt)
				if ioErr == nil {
					ioErr = claimOperation.saveReceipt(claimReceipt)
				}
			}
			releaseStores()
		}
	}
	lease, head := claimReceipt.Lease, claimReceipt.ProtocolHead

	// Re-acquire ls.mu and re-verify active swarm + (Generation, ProtocolHead, Status) before committing in-memory state.
	ls.mu.Lock()
	for _, wn := range witnessNames {
		if ls.inFlightWitnessClaims[wn] <= 1 {
			delete(ls.inFlightWitnessClaims, wn)
		} else {
			ls.inFlightWitnessClaims[wn]--
		}
	}
	failClaim := func(cause error) (*TaskRecord, *wakeRequest, error) {
		if claimOperation != nil {
			return nil, nil, m.retainClaimLocked(ls, claimOperation, opTok, executionReservation, cause)
		}
		rollbackLeaseOnErr()
		return nil, nil, cause
	}
	quarantineClaim := func(cause error) (*TaskRecord, *wakeRequest, error) {
		if claimOperation != nil {
			return nil, nil, m.retainQuarantinedClaimLocked(ls, claimOperation, opTok, executionReservation, cause)
		}
		rollbackLeaseOnErr()
		return nil, nil, cause
	}
	if ioErr != nil {
		return failClaim(ioErr)
	}
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		return failClaim(fmt.Errorf("swarm %q is no longer active during claim of %q", ls.swarmID, taskName))
	}
	rec = ls.aggregate.Task(taskName)
	if !claimInput.Expected.Matches(rec) {
		return failClaim(fmt.Errorf("task %q state changed concurrently during claim", taskName))
	}
	postMem := ls.aggregate.Member(assignee)
	if !checkpoint.Member.MatchesEnrollment(postMem) {
		return failClaim(fmt.Errorf("claim assignee identity changed during commitment"))
	}
	postPolicySHA := modelguide.EligibilityPolicySHA()
	if postPolicySHA == "" || postPolicySHA != prePolicySHA || modelguide.Err() != nil || modelguide.Active() == nil {
		return failClaim(fmt.Errorf("model eligibility policy changed during claim of %q", taskName))
	}
	if postMem.Transport != TransportExec && claimModelSHA256(postMem) != preModelSHA {
		return failClaim(fmt.Errorf("claim assignee @%s model changed during commitment of %q", assignee, taskName))
	}
	if postMem.ModelEnum != preModelEnum || postMem.ModelLabel != preModelLabel || postMem.ModelRequested != preModelRequested {
		return failClaim(fmt.Errorf("claim assignee @%s model fields changed during commitment of %q", assignee, taskName))
	}
	postDec := eligibilityForTask(postMem, rec, ls.eligibilityOptionsForTaskLocked(postMem, rec, witnessNames...))
	if !postDec.Allowed || postDec.PolicySHA != postPolicySHA {
		if !postDec.Allowed {
			return failClaim(fmt.Errorf("task %q: %w", taskName, checkEligibility(postDec, RoleWorker)))
		}
		return failClaim(fmt.Errorf("task %q: model eligibility policy_sha256 mismatch post-unlock", taskName))
	}
	postAdvice := eligibilityDecisionToAdvice(postDec, postDec.Advice.Work, postDec.Advice.Model)
	if postAdvice.Model != preAdvice.Model || postAdvice.Digest != preAdvice.Digest {
		return failClaim(fmt.Errorf("model eligibility decision changed during claim of %q", taskName))
	}
	if wErr := ls.verifyClaimRequiredWitnessesLocked(rec, assignee, postMem, witnessNames, claimInput, checkpoint.WitnessIdentities, postPolicySHA); wErr != nil {
		return quarantineClaim(wErr)
	}
	if bypassLocalPathIndex && m != nil && m.pathIndex != nil && (len(rec.OwnedPaths) > 0 || len(rec.ReadPaths) > 0) {
		m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), taskName)
	}

	now := time.Now().UTC()
	if claimOperation != nil {
		now = claimOperation.saved.ProjectedAt
	}
	preTaperMem := cloneMember(postMem)
	revertPostTaper := func() {
		if cur := ls.aggregate.Member(assignee); cur != nil &&
			(cur.ModelEnum != preTaperMem.ModelEnum || cur.ModelLabel != preTaperMem.ModelLabel ||
				cur.ModelRequested != preTaperMem.ModelRequested || cur.LastModelSwitchAt != preTaperMem.LastModelSwitchAt) {
			if _, rErr := ls.aggregate.RestoreMemberModelSnapshot(lifecycle.ObserveEnrollment(cur), preTaperMem); rErr == nil {
				ls.dirtySet.MarkMember(assignee)
			}
		}
	}
	if m != nil && m.dynamicModel != nil {
		m.dynamicModel.applyPreparedTaskStartLocked(ls, caller, ClaimTaskRequest{
			SwarmID:  ls.aggregate.SwarmID(),
			TaskName: taskName,
			Assignee: assignee,
		})
	}
	claimMember := ls.aggregate.Member(assignee)
	if !checkpoint.Member.MatchesEnrollment(claimMember) {
		revertPostTaper()
		return failClaim(fmt.Errorf("claim assignee identity changed during post-unlock start routing"))
	}
	assigneeModelEnum = nonEmpty(claimMember.ModelEnum, assigneeModelEnum)
	claimBoardMeta := map[string]string{
		"generation": fmt.Sprintf("%d", nextGen), "protocol_id": shortStr(lease.ProtocolID, 16), "witnesses": strings.Join(witnessNames, ","),
	}
	// The prompt guide is advice. Preserve it while fingerprinting the
	// actual first-turn request. A later report on the member's usual
	// effort will be excluded from stable guide training. Journal recovery
	// reuses its original checkpoint, so leave that path unchanged.
	if claimOperation == nil && caller != assignee && !req.SuppressWake && assigneeTransport != TransportComlink && ls.memoryArm != "" {
		next := m.memoryWakeModelLocked(ls, rec, claimMember, assigneeModelEnum, claimBoardMeta)
		if next != assigneeModelEnum {
			assigneeModelEnum = next
			claimMember = cloneMember(claimMember)
			claimMember.ModelEnum = next
			fam := inferModelFamily(claimMember.ModelLabel, next, claimMember.ModelRequested)
			claimMember.ModelFamily = fam
			claimMember.ProviderFamily = fam
		}
	}
	finalPolicySHA := modelguide.EligibilityPolicySHA()
	finalDec := eligibilityForTask(claimMember, rec, ls.eligibilityOptionsForTaskLocked(claimMember, rec, witnessNames...))
	if finalPolicySHA == "" || finalPolicySHA != prePolicySHA || !finalDec.Allowed || finalDec.PolicySHA != finalPolicySHA {
		revertPostTaper()
		if !finalDec.Allowed {
			return failClaim(fmt.Errorf("task %q: %w", taskName, checkEligibility(finalDec, RoleWorker)))
		}
		return failClaim(fmt.Errorf("task %q: model eligibility policy changed before commit", taskName))
	}
	finalAdvice := eligibilityDecisionToAdvice(finalDec, finalDec.Advice.Work, finalDec.Advice.Model)
	finalModelSHA := claimModelSHA256(claimMember)
	if claimOperation != nil && (finalAdvice != preAdvice || finalModelSHA != preModelSHA || finalPolicySHA != prePolicySHA ||
		claimMember.ModelEnum != preModelEnum || claimMember.ModelLabel != preModelLabel || claimMember.ModelRequested != preModelRequested) {
		if rErr := claimOperation.refreshModel(finalAdvice, finalPolicySHA, finalModelSHA, claimMember); rErr != nil {
			revertPostTaper()
			return failClaim(rErr)
		}
	}
	reworkNotes := buildClaimReworkNotes(wakeReasonOverride, nextGen, rec.ResolutionReason, rec.Reviews)
	claimResult, transitionErr := ls.aggregate.CommitClaim(taskName, opTok, lifecycle.ClaimTransition{
		ModelGuide: finalAdvice, PolicySHA: finalDec.PolicySHA, ExpectedPolicySHA: finalPolicySHA, EnforceEligibility: true,
		ClaimModelSHA256: finalModelSHA,
		Expected:         claimInput.Expected, Assignee: assignee, Witnesses: witnessNames,
		DissentPolicy: effectiveDissentPolicy, Height: h, WorkBy: workBy, ReturnBy: returnBy,
		Receipt: claimReceipt, Now: now,
	})
	if transitionErr != nil {
		revertPostTaper()
		return failClaim(transitionErr)
	}
	rec = claimResult.Task
	if ls.readyDispatchErr != nil {
		delete(ls.readyDispatchErr, taskName)
	}
	m.taskResources.SetExecution(resourceScope, executionReservation)

	ls.aggregate.Touch(now)
	ls.syncTaskSubscriptionsOnClaimLocked(rec, assignee, witnessNames)
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	if ls.treeTracker != nil {
		tier := rec.CostTier
		if tier == "" {
			if curMem := ls.aggregate.Member(assignee); curMem != nil {
				tier = curMem.CostTier
			}
		}
		ls.treeTracker.RecordWeightedUnit(ls.swarmID, tier)
		ls.treeTracker.touchSubtreeActivity(ls.swarmID, now)
	}
	if m != nil && m.dynamicModel != nil {
		m.dynamicModel.onTaskClaimedLocked(ls, rec, ls.aggregate.Member(assignee))
	}
	if m != nil && m.contextCompact != nil {
		m.contextCompact.onTaskClaimedLocked(ls, rec, ls.aggregate.Member(assignee))
	}
	if m != nil {
		m.onExperimentTaskClaimedLocked(ls, rec, ls.aggregate.Member(assignee))
	}

	m.annotateDurationLocked(ls, rec, claimBoardMeta)
	if rec.ModelGuide.Allowed {
		claimBoardMeta["model_guide"] = rec.ModelGuide.Model
		claimBoardMeta["guide_sha256"] = rec.ModelGuide.Digest
		claimBoardMeta["guide_score"] = fmt.Sprint(rec.ModelGuide.Score)
	}
	if claimOperation != nil {
		claimBoardMeta["operation_id"] = claimOperation.record.OperationID
	}
	if len(origPinnedWitnesses) > 0 && len(origPinnedWitnesses) <= len(witnessNames) {
		var healedPairs []string
		for i, oldW := range origPinnedWitnesses {
			if newW := witnessNames[i]; oldW != newW {
				healedPairs = append(healedPairs, oldW+"->"+newW)
			}
		}
		if len(healedPairs) > 0 {
			claimBoardMeta["healed_witnesses"] = strings.Join(healedPairs, ",")
		}
	}
	entry, boardErr := m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindCommitment,
		Action:   "task_claimed",
		Author:   caller,
		Mentions: []string{assignee},
		TaskName: taskName,
		Text:     fmt.Sprintf("Leased task %q (gen %d) to @%s (witness: @%s)", taskName, nextGen, assignee, strings.Join(witnessNames, ", @")),
		Head:     head,
		Meta:     delivery.meta(claimBoardMeta),
	})
	if assigneeTransport == TransportComlink {
		peer := assigneeMem.ComlinkPeer
		if curMem, activityErr := ls.aggregate.RecordClaimActivity(lifecycle.ObserveEnrollment(assigneeMem), taskName, lifecycle.VersionOf(rec), now); activityErr == nil {
			ls.dirtySet.MarkMember(assignee)
			if curMem.ComlinkPeer != "" {
				peer = curMem.ComlinkPeer
			}
		}
		if m != nil {
			m.recordRemotePeerTaskSlot(ls.swarmID, taskName, peer)
		}
	} else if m != nil {
		m.releaseRemotePeerTaskSlot(ls.swarmID, taskName)
	}
	if err := ls.finishJournaledClaimLocked(claimOperation, boardErr); err != nil {
		return failClaim(err)
	}
	if !deferPersist && claimOperation == nil {
		m.scheduleDirtyFlushLocked(ls)
	}
	if provisionalLeaseHeld && m != nil {
		m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
	}

	var wake *wakeRequest
	if assigneeTransport == TransportComlink {
		if m != nil {
			if disp := m.getFederationDispatcher(); disp != nil {
				if curMem := ls.aggregate.Member(assignee); curMem != nil && finalDec.Allowed && rec.ModelGuide.Allowed {
					if curDec := ls.eligibilityForTaskLocked(curMem, rec); curDec.Allowed && curDec.PolicySHA == finalPolicySHA {
						memCp := cloneMember(curMem)
						taskCp := cloneTask(rec)
						witsCp := slices.Clone(witnessNames)
						sid := ls.aggregate.SwarmID()
						m.dispatchRemoteWithPolicySHA(ls, taskCp, memCp, false, finalPolicySHA, func(ctx context.Context) error {
							if rdisp, ok := disp.(RemoteTaskReworkDispatcher); ok {
								return rdisp.DispatchRemoteTaskWithNotes(ctx, sid, memCp, taskCp, witsCp, reworkNotes)
							}
							return disp.DispatchRemoteTask(ctx, sid, memCp, taskCp, witsCp)
						})
					}
				}
			}
		}
	} else if caller != assignee && !req.SuppressWake && finalDec.Allowed && rec.ModelGuide.Allowed {
		reason := wakeReasonOverride
		if reason == "" {
			reason = fmt.Sprintf("leased task %q (gen %d)", taskName, nextGen)
		}
		actionPrompt := fmt.Sprintf("- Task %q (gen=%d, witness=@%s) leased to you. Purpose: %s | Criteria: %s",
			taskName, nextGen, strings.Join(witnessNames, ",@"), truncateWakeTaskText(rec.Purpose, maxWakeTaskTextLen), formatWakeAcceptanceCriteria(ls, taskName, rec.AcceptanceCriteria, maxWakeTaskTextLen))
		if len(rec.OwnedPaths) > 0 {
			actionPrompt += fmt.Sprintf(" | Owned paths: %s", strings.Join(rec.OwnedPaths, ", "))
		}
		if ctxNote := ls.formatContextRefsSnippetLocked(rec); ctxNote != "" {
			actionPrompt += " | " + ctxNote
		}
		if wakeReasonOverride != "" {
			actionPrompt += fmt.Sprintf(" | Rework notes: %s", truncateWakeTaskText(wakeReasonOverride, maxReworkDissentAssessmentLen))
		}
		actionPrompt += fmt.Sprintf(" -> submit via `nex_work_report(swarm_id=%q, task_name=%q, content=\"...\", summary=\"...\", park=true)`.", ls.aggregate.SwarmID(), taskName)
		actionPrompt += rec.VerificationInstructions() + rec.ModelGuide.Prompt()
		if claimBoardMeta["rework_check"] == "true" {
			actionPrompt += "\nBefore the first submission, make a separate correctness pass. Trace a boundary case and a counterexample to your proposed fix. Check the entire contract for another independent defect, then verify Go syntax, supplied imports and unchanged behavior. Correct any issue before reporting. Submit only the requested artifact."
		} else if claimBoardMeta["adaptive_focus"] == "true" {
			actionPrompt += "\nTrace the most failure-prone boundary through the complete fix. Stop once each independent requirement is satisfied and the declarations use the supplied imports. Return only the requested artifact."
		}
		wake = &wakeRequest{
			swarmID:      ls.aggregate.SwarmID(),
			memberName:   assignee,
			convID:       assigneeConvID,
			modelEnum:    assigneeModelEnum,
			seq:          entry.Seq,
			taskName:     taskName,
			generation:   nextGen,
			deliveryKey:  fmt.Sprintf("claim-%s-g%d", sanitizeTurnLoopToken(taskName, 32), nextGen),
			reason:       reason,
			actionPrompt: actionPrompt,
			urgent:       wakeReasonOverride != "",
			commitment:   true,
			freshStatus:  true,
		}
	}
	return cloneTask(rec), wake, nil
}

// ClaimTask executes CoordinationStore.Claim with ExpectedGeneration CAS and commits ProtocolV3
// via ProtocolV3Store. Supports NextReady work-stealing, multi-witness preservation,
// least_loaded/round_robin/all_verifiers witness selection, and SuppressWake.
func (m *Manager) ClaimTask(req ClaimTaskRequest) (*TaskRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	m.refreshCodexRouting()
	m.refreshChildEligibilitySnapshot(ls)
	if m.dynamicModel != nil {
		m.dynamicModel.prepareClaimTask(ls, caller, req)
	}
	ls.mu.Lock()
	origNextReady := req.NextReady && strings.TrimSpace(req.TaskName) == ""
	claimReq := req
	assigneeName := normalizeMemberName(claimReq.Assignee)
	if assigneeName == "" {
		assigneeName = caller
	}
	prevClaimModel := ""
	if preMem := ls.aggregate.Member(assigneeName); preMem != nil {
		prevClaimModel = nonEmpty(preMem.ModelEnum, nonEmpty(preMem.ModelRequested, preMem.ModelLabel))
	}
	if claimReq.NextReady && strings.TrimSpace(claimReq.TaskName) == "" {
		assignee := normalizeMemberName(claimReq.Assignee)
		if assignee == "" {
			assignee = caller
		}
		var tried1, tried2 string
		for attempt := 0; attempt < 3; attempt++ {
			if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
				break
			}
			am := ls.aggregate.Member(assignee)
			if am == nil || am.State == MemberStateKilled {
				break
			}
			if IsDispatchableWorkerRole(am.Role) && !req.AllowMultiLease && (ls.memberHasActiveTaskLeaseLocked(assignee, "") || ls.inFlightClaimByAssignee[assignee] != "") {
				break
			}
			cand, _ := m.findNextReadyTaskLocked(ls, claimReq.TaskPrefix, nonEmpty(am.WorkspaceMode, WorkspaceInherit), memberCostRank(am), am)
			if cand == nil {
				break
			}
			if m.dynamicModel != nil && cand.Name != tried1 && cand.Name != tried2 &&
				m.dynamicModel.needsStartEvalLocked(ls, cand, am) &&
				!m.dynamicModel.hasPreparedStartLocked(ls.aggregate.SwarmID(), cand.Name, assignee, cand.Generation) {
				if tried1 == "" {
					tried1 = cand.Name
				} else {
					tried2 = cand.Name
				}
				evalSwarmID := ls.aggregate.SwarmID()
				candName := cand.Name
				ls.mu.Unlock()
				_, _ = m.dynamicModel.EvaluateTaskStart(context.Background(), evalSwarmID, candName, assignee)
				m.refreshChildEligibilitySnapshot(ls)
				ls.mu.Lock()
				continue
			}
			claimReq.TaskName = cand.Name
			claimReq.NextReady = false
			break
		}
	}
	cp, wake, err := m.claimTaskLocked(ls, caller, claimReq, false, "", 0, false)
	var claimRouteSnap RouteDecisionSnapshot
	if err == nil && cp != nil && m.resolveTelemetryStore() != nil {
		if curMem := ls.aggregate.Member(cp.Assignee); curMem != nil {
			ep := RouteEntryExplicitClaim
			if origNextReady {
				ep = RouteEntryNextReady
			}
			usedMemArm := m.operationJournal == nil && caller != cp.Assignee && !claimReq.SuppressWake && curMem.Transport != TransportComlink && ls.memoryArm != ""
			arm := ""
			if usedMemArm {
				arm = ls.memoryArm
			}
			claimRouteSnap = m.captureClaimRouteSnapshotLocked(ls, ep, cp, curMem, prevClaimModel, false, "", usedMemArm, "", arm)
		}
	}
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if claimRouteSnap.EntryPoint != "" {
		m.RecordRouteDecisionSnapshot(claimRouteSnap)
	}
	if err != nil {
		return nil, err
	}
	m.scheduleActiveConvsSync()
	if wake != nil {
		m.scheduleEligibleWake(*wake)
	}
	m.RecordMCPActivity(req.CallerConvID)
	return cp, nil
}

// ClaimNextReady dynamically claims the next ready TaskStatusUnclaimed task (strictly skipping
// waiting_deps, waiting_gate, blocked, unsatisfied GateDeps, tasks whose CostTier exceeds
// memberCostRank, and buckets blocked by freeze/verifier-reserve), returning Claimed=false, QueueEmpty=true cleanly when empty.
func (m *Manager) ClaimNextReady(req ClaimTaskRequest) (*ClaimTaskResult, error) {
	req.NextReady = true
	req.TaskName = ""
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	m.refreshCodexRouting()
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.Lock()
	if ls.aggregate.Paused() {
		ls.mu.Unlock()
		return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: 0}, nil
	}
	if pauseWakes, pausedNow := m.maybeTriggerAutoPauseLocked(ls, false); pausedNow {
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
		m.scheduleActiveConvsSync()
		for _, wk := range pauseWakes {
			m.scheduleEligibleWake(wk)
		}
		return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: 0}, nil
	}
	assignee := normalizeMemberName(req.Assignee)
	if assignee == "" {
		assignee = caller
	}
	am := ls.aggregate.Member(assignee)
	if am != nil && IsDispatchableWorkerRole(am.Role) && !req.AllowMultiLease {
		if existing := ls.firstActiveTaskLeaseLocked(assignee, ""); existing != "" {
			ls.mu.Unlock()
			return nil, fmt.Errorf("worker @%s already holds active task lease %q; report it via nex_work_report or set allow_multi_lease=true before claiming another task", assignee, existing)
		}
		if inFlight := ls.inFlightClaimByAssignee[assignee]; inFlight != "" {
			ls.mu.Unlock()
			return nil, fmt.Errorf("worker @%s already has an in-flight claim for %q; wait or set allow_multi_lease=true before claiming another task", assignee, inFlight)
		}
	}
	wsMode := WorkspaceInherit
	myRank := 0
	if am != nil {
		if am.WorkspaceMode != "" {
			wsMode = am.WorkspaceMode
		}
		myRank = memberCostRank(am)
	}
	cand, readyTotal := m.findNextReadyTaskLocked(ls, req.TaskPrefix, wsMode, myRank, am)
	if cand == nil {
		ls.mu.Unlock()
		return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: 0}, nil
	}

	const maxStartEvalAttempts = 3
	var tried1, tried2 string
	for attempt := 0; m.dynamicModel != nil && attempt < maxStartEvalAttempts; attempt++ {
		if cand.Name == tried1 || cand.Name == tried2 {
			break
		}
		if !m.dynamicModel.needsStartEvalLocked(ls, cand, am) {
			break
		}
		if m.dynamicModel.hasPreparedStartLocked(ls.aggregate.SwarmID(), cand.Name, assignee, cand.Generation) {
			break
		}
		if tried1 == "" {
			tried1 = cand.Name
		} else {
			tried2 = cand.Name
		}
		evalSwarmID := ls.aggregate.SwarmID()
		candName := cand.Name
		ls.mu.Unlock()
		_, _ = m.dynamicModel.EvaluateTaskStart(context.Background(), evalSwarmID, candName, assignee)
		m.refreshChildEligibilitySnapshot(ls)
		ls.mu.Lock()
		if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
			ls.mu.Unlock()
			return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: 0}, nil
		}
		am = ls.aggregate.Member(assignee)
		if am == nil || am.State == MemberStateKilled || (!req.AllowMultiLease && (ls.memberHasActiveTaskLeaseLocked(am.Name, "") || ls.inFlightClaimByAssignee[am.Name] != "")) {
			ls.mu.Unlock()
			return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: 0}, nil
		}
		wsMode = nonEmpty(am.WorkspaceMode, WorkspaceInherit)
		myRank = memberCostRank(am)
		cand, readyTotal = m.findNextReadyTaskLocked(ls, req.TaskPrefix, wsMode, myRank, am)
		if cand == nil {
			ls.mu.Unlock()
			return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: 0}, nil
		}
	}

	prevNextModel := ""
	if am != nil {
		prevNextModel = nonEmpty(am.ModelEnum, nonEmpty(am.ModelRequested, am.ModelLabel))
	}
	quotaReservation, switched, blocked := m.acquireStartQuotaForDispatchLocked(ls, am, cand.Name, annealMinRank(cand.CostTier), false)
	if blocked {
		ls.mu.Unlock()
		return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: readyTotal}, nil
	}

	quotaGeneration := cand.Generation + 1
	claimReq := req
	claimReq.TaskName = cand.Name
	claimReq.NextReady = false
	cp, wake, err := m.claimTaskLocked(ls, caller, claimReq, false, "", 0, false)
	eff := ls.takePostUnlockEffectsLocked()
	if err != nil {
		if errors.Is(err, ErrClaimOutcomeUnknown) {
			m.taskResources.SetQuota(resources.Scope{SwarmID: ls.swarmID, TaskName: cand.Name, Generation: quotaGeneration}, quotaReservation)
		} else {
			quotaReservation.Release(false)
		}
		if errors.Is(err, ErrQueueEmpty) {
			ls.mu.Unlock()
			m.runPostUnlockEffects(eff)
			return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: 0}, nil
		}
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
		return nil, err
	}
	if quotaReservation != nil {
		m.taskResources.SetQuota(resources.Scope{SwarmID: ls.swarmID, TaskName: cp.Name, Generation: cp.Generation}, quotaReservation)
	}
	if am = ls.aggregate.Member(assignee); am != nil {
		if !switched && am.HorizontalSwitches != 0 && memberUsesLocalAIMDQuota(am) {
			if next, rErr := ls.aggregate.ResetMemberHorizontalSwitches(lifecycle.ObserveMemberModel(am)); rErr == nil {
				*am = *next
			}
			ls.dirtySet.MarkMember(am.Name)
		}
		if am.WorkspaceMode != "" {
			wsMode = am.WorkspaceMode
		}
		myRank = memberCostRank(am)
	}
	_, remaining := m.findNextReadyTaskLocked(ls, req.TaskPrefix, wsMode, myRank, am)
	var nextReadySnap RouteDecisionSnapshot
	if m.resolveTelemetryStore() != nil && cp != nil && am != nil {
		nextReadySnap = m.captureClaimRouteSnapshotLocked(ls, RouteEntryNextReady, cp, am, prevNextModel, switched, "", false, "", "")
	}
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if nextReadySnap.EntryPoint != "" {
		m.RecordRouteDecisionSnapshot(nextReadySnap)
	}

	m.scheduleActiveConvsSync()
	if wake != nil {
		m.scheduleEligibleWake(*wake)
	}
	m.RecordMCPActivity(req.CallerConvID)
	return &ClaimTaskResult{
		Task:           cp,
		Claimed:        true,
		QueueEmpty:     false,
		RemainingReady: remaining,
	}, nil
}

type memberSignerV3 struct {
	vault *KeyVault
	name  string
}

func (s memberSignerV3) SignDomain(domain string, value any) ([]byte, error) {
	return s.vault.SignDomain(s.name, domain, value)
}

func (s memberSignerV3) SignTaskClaimV3(claim nex.TaskClaimV3) (nex.TaskClaimV3, error) {
	return s.vault.SignTaskClaimV3(s.name, claim)
}

func (s memberSignerV3) SignStageReport(report nex.StageReport) (nex.StageReport, error) {
	return s.vault.SignStageReport(s.name, report)
}

func (s memberSignerV3) SignGradedReview(rev nex.GradedReview) (nex.GradedReview, error) {
	return s.vault.SignGradedReview(s.name, rev)
}

func (s memberSignerV3) SignTaskTerminalBindingV3(binding nex.TaskTerminalBindingV3) (nex.TaskTerminalBindingV3, error) {
	return s.vault.SignTaskTerminalBindingV3(s.name, binding)
}

// ClaimTasksBatch claims multiple tasks in one batched pass with a single state flush.
func (m *Manager) ClaimTasksBatch(swarmID, callerConvID string, reqs []ClaimTaskRequest) (*ClaimBatchResult, error) {
	if len(reqs) == 0 {
		return nil, errors.New("at least one claim request is required")
	}
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	res := &ClaimBatchResult{Claimed: make([]*TaskRecord, 0, len(reqs))}
	var wakes []wakeRequest

	m.refreshCodexRouting()
	m.refreshChildEligibilitySnapshot(ls)
	if m.dynamicModel != nil {
		for _, r := range reqs {
			m.dynamicModel.prepareClaimTask(ls, caller, r)
		}
	}
	var batchRouteSnaps []RouteDecisionSnapshot
	ls.mu.Lock()
	for _, r := range reqs {
		origBatchNextReady := r.NextReady && strings.TrimSpace(r.TaskName) == ""
		claimReq := r
		claimReq.SwarmID, claimReq.CallerConvID = ls.swarmID, callerConvID
		bAssignee := normalizeMemberName(claimReq.Assignee)
		if bAssignee == "" {
			bAssignee = caller
		}
		prevBatchModel := ""
		if pm := ls.aggregate.Member(bAssignee); pm != nil {
			prevBatchModel = nonEmpty(pm.ModelEnum, nonEmpty(pm.ModelRequested, pm.ModelLabel))
		}
		if m.dynamicModel != nil {
			if claimReq.NextReady && strings.TrimSpace(claimReq.TaskName) == "" {
				if am := ls.aggregate.Member(bAssignee); am != nil {
					if cand, _ := m.findNextReadyTaskLocked(ls, claimReq.TaskPrefix, nonEmpty(am.WorkspaceMode, WorkspaceInherit), memberCostRank(am), am); cand != nil {
						claimReq.TaskName = cand.Name
						claimReq.NextReady = false
					}
				}
			}
		}
		cp, wk, cErr := m.claimTaskLocked(ls, caller, claimReq, true, "", 0, false)
		if cErr != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("%s: %v", nonEmpty(r.TaskName, "next_ready"), cErr))
			continue
		}
		res.Claimed = append(res.Claimed, cp)
		if wk != nil {
			wakes = append(wakes, *wk)
		}
		if m.resolveTelemetryStore() != nil && cp != nil {
			if curMem := ls.aggregate.Member(cp.Assignee); curMem != nil {
				ep := RouteEntryExplicitClaim
				if origBatchNextReady {
					ep = RouteEntryNextReady
				}
				batchRouteSnaps = append(batchRouteSnaps, m.captureClaimRouteSnapshotLocked(ls, ep, cp, curMem, prevBatchModel, false, "", false, "", ""))
			}
		}
	}
	if len(res.Claimed) > 0 {
		m.scheduleDirtyFlushLocked(ls)
	}
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	for _, snap := range batchRouteSnaps {
		m.RecordRouteDecisionSnapshot(snap)
	}

	if len(res.Claimed) > 0 {
		m.scheduleActiveConvsSync()
	}
	for _, wk := range wakes {
		m.scheduleEligibleWake(wk)
	}
	m.RecordMCPActivity(callerConvID)
	return res, nil
}

func hasSubleaseOrDelegationLineage(st *SwarmSnapshot, hasParentLease bool) bool {
	if hasParentLease {
		return true
	}
	if st == nil || st.Lineage == nil {
		return false
	}
	return st.Lineage.ParentLease != nil || st.Lineage.DelegationGrant != nil || len(st.Lineage.GrantChain) > 0
}
