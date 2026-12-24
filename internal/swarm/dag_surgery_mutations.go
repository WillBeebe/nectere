package swarm

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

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
	if !lifecycle.IsSurgeryEditableStatus(parent.Status) || parent.Lease != nil {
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
		if sub.methodCount() > 0 {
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
		witnesses, wErr := validateSurgeryWitnessesLocked(ls, callerRec, sub.Witnesses, "subtask", name, false)
		if wErr != nil {
			ls.mu.Unlock()
			return nil, nil, wErr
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
	subNames := make([]string, 0, len(prepared))
	for idx, pt := range prepared {
		normDeps, dErr := ls.aggregate.NormalizeSurgeryPendingDeps(pt.name, pt.req.DependsOn, batchIO)
		if dErr != nil {
			ls.mu.Unlock()
			return nil, nil, dErr
		}
		normDepsList[idx] = normDeps
		subNames = append(subNames, pt.name)
	}

	rewireDownstream := true
	if req.RewireDownstream != nil {
		rewireDownstream = *req.RewireDownstream
	}
	var validateTargets func([]string) error
	if taskMethod(parent).slot != "" {
		validateTargets = func(rewireTargets []string) error {
			if !slices.ContainsFunc(prepared, func(pt preparedSubtask) bool {
				return pt.req.ReproductionSHA256 == parent.ReproductionSHA256 &&
					pt.req.AggregationSHA256 == parent.AggregationSHA256 &&
					pt.req.CounterexampleSHA256 == parent.CounterexampleSHA256 &&
					(!rewireDownstream || slices.Contains(rewireTargets, pt.name))
			}) {
				return fmt.Errorf("split requires a replacement target with the original verification policy")
			}
			return nil
		}
	}
	splitPlan, planErr := ls.aggregate.PlanSplitDownstreamRewire(
		parentName, subNames, normDepsList, batchIO, rewireDownstream, req.RewireTo, validateTargets,
	)
	if planErr != nil {
		ls.mu.Unlock()
		return nil, nil, planErr
	}

	rewireTargets := splitPlan.RewireTargets
	rewiredDownstreamNames := make([]string, 0, len(splitPlan.Downstream))
	for _, dn := range splitPlan.Downstream {
		rewiredDownstreamNames = append(rewiredDownstreamNames, dn.TaskName)
	}

	delivery, err := ls.coordinateTaskChangeLocked(caller, req.CallerConvID, "split", parent, req, req.DryRun)
	if err != nil {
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
		heavyComputeExplicit := pt.req.HeavyCompute != nil
		heavyCompute := false
		if heavyComputeExplicit {
			heavyCompute = *pt.req.HeavyCompute
		} else {
			heavyCompute = EvaluateTaskSchedule(TaskScheduleInput{
				ReadOnly:       pt.req.ReadOnly,
				OwnedPaths:     pt.ownedPaths,
				Name:           pt.name,
				Purpose:        pt.req.Purpose,
				CapabilityTags: pt.capabilityTags,
			}).HeavyCompute
		}
		rec := &TaskRecord{
			Name:                  pt.name,
			Purpose:               pt.req.Purpose,
			ReproductionSHA256:    pt.req.ReproductionSHA256,
			AggregationSHA256:     pt.req.AggregationSHA256,
			CounterexampleSHA256:  pt.req.CounterexampleSHA256,
			AcceptanceCriteria:    nonEmpty(pt.req.AcceptanceCriteria, "Satisfy task purpose with verifiable primary-source evidence"),
			Scope:                 nonEmpty(pt.req.Scope, "swarm/"+pt.name),
			CostTier:              NormalizeCostTier(pt.req.CostTier),
			HeavyCompute:          heavyCompute,
			HeavyComputeExplicit:  heavyComputeExplicit,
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
	var rewireRegistered []string
	for _, dn := range splitPlan.Downstream {
		if _, err := ls.aggregate.RewireSurgeryTask(dn.TaskName, dn.Expected, dn.NewDeps, dn.GateDeps, now); err != nil {
			tx.rollbackLocked(nil)
			ls.mu.Unlock()
			return nil, nil, err
		}
		if dn.Registered {
			rewireRegistered = append(rewireRegistered, dn.TaskName)
		}
	}

	// Re-anchor modified PlanRegistered downstream tasks + register new subtasks in batched GoalStore pass.
	anchorCandidates := slices.Clone(subNames)
	reanchorSet := make(map[string]bool)
	if len(rewireRegistered) > 0 {
		expanded := ls.aggregate.CollectDownstreamReanchorSet(rewireRegistered)
		for _, name := range expanded {
			reanchorSet[name] = true
			anchorCandidates = append(anchorCandidates, name)
		}
	}

	var appliedNames []string
	var appliedRecs []*TaskRecord
	if req.DryRun {
		if _, _, idOK, idErr := ls.vault.Identity(RoleCoordinator); idErr != nil || !idOK {
			tx.rollbackLocked(nil)
			ls.mu.Unlock()
			return nil, nil, fmt.Errorf("missing coordinator identity: %w", idErr)
		}
		for _, name := range anchorCandidates {
			r := ls.aggregate.Task(name)
			if r == nil {
				continue
			}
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
		appliedNames, appliedRecs, regErr = m.applySurgeryPlanRevisionsLocked(ls, anchorCandidates, reanchorSet, ls.plannerEditPrefix(caller)+"split-"+parentName)
		if regErr != nil {
			tx.rollbackLocked(appliedNames)
			ls.mu.Unlock()
			return nil, nil, regErr
		}
	}

	// Mark parent superseded with pre-signed receipt.
	next, err := ls.aggregate.CompleteSurgeryTask(parent.Name, lifecycle.VersionOf(parent), receipt)
	if err != nil {
		tx.rollbackLocked(appliedNames)
		ls.mu.Unlock()
		return nil, nil, err
	}
	*parent = *next

	if req.DryRun {
		res := &SplitTaskResult{
			Superseded:        cloneTaskForSurgery(parent),
			Subtasks:          make([]*TaskRecord, len(subNames)),
			RewiredDownstream: slices.Clone(rewiredDownstreamNames),
		}
		for i, sn := range subNames {
			res.Subtasks[i] = ls.aggregate.Task(sn)
		}
		statsAfter := ls.aggregate.EffectiveTaskStats()
		prev := &DagSurgeryPreview{
			DryRun:               true,
			Action:               "split",
			TaskName:             parentName,
			WouldAffect:          lifecycle.CollectSurgeryWouldAffect([]string{parentName}, subNames, rewiredDownstreamNames),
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
		Meta: delivery.meta(map[string]string{
			"superseded_by": strings.Join(subNames, ","),
			"rewired_to":    strings.Join(rewireTargets, ","),
			"plan_head":     ls.aggregate.NexumPlanHead(),
		}),
	})

	ls.aggregate.Touch(now)
	ls.dirtySet.MarkTask(parentName)
	for _, sn := range subNames {
		ls.dirtySet.MarkTask(sn)
	}
	for _, tn := range rewiredDownstreamNames {
		ls.dirtySet.MarkTask(tn)
	}
	for _, tn := range appliedNames {
		ls.dirtySet.MarkTask(tn)
	}
	ls.dirtySet.MarkMeta()

	if fErr := ls.flushDirtyLocked(); fErr != nil {
		tx.rollbackLocked(appliedNames)
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
		return nil, nil, fErr
	}

	affectedSwarms := m.commitSurgeryPathIndexLocked(ls, []string{parentName}, appliedRecs)
	wakes := m.drainWaitingPathsLocked(ls, false)

	res := &SplitTaskResult{
		Superseded:        cloneTaskForSurgery(parent),
		Subtasks:          make([]*TaskRecord, len(subNames)),
		RewiredDownstream: rewiredDownstreamNames,
	}
	for i, sn := range subNames {
		res.Subtasks[i] = ls.aggregate.Task(sn)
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
	if !lifecycle.IsSurgeryEditableStatus(rec.Status) || rec.Lease != nil {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("cannot rewire task %q in status %q (must be unclaimed or waiting without active lease)", taskName, rec.Status)
	}

	if err := ls.ensureSurgeryTasksAvailableLocked(taskName, false); err != nil {
		ls.mu.Unlock()
		return nil, nil, err
	}

	newDeps := slices.Clone(rec.PendingDeps)
	if req.DependsOn != nil || req.ReplaceDependsOn {
		normDeps, dErr := ls.aggregate.NormalizeSurgeryPendingDeps(taskName, req.DependsOn, nil)
		if dErr != nil {
			ls.mu.Unlock()
			return nil, nil, dErr
		}
		if err := ls.aggregate.CheckDependencyGraphAcyclic(map[string][]PendingTaskDep{taskName: normDeps}); err != nil {
			ls.mu.Unlock()
			return nil, nil, err
		}
		newDeps = normDeps
	}

	newGates := slices.Clone(rec.GateDeps)
	if req.GateDependencies != nil || req.ReplaceGateDeps {
		normGates, gErr := ls.aggregate.NormalizeSurgeryGateDeps(taskName, req.GateDependencies)
		if gErr != nil {
			ls.mu.Unlock()
			return nil, nil, gErr
		}
		newGates = normGates
	}

	delivery, err := ls.coordinateTaskChangeLocked(caller, req.CallerConvID, "rewire", rec, req, req.DryRun)
	if err != nil {
		ls.mu.Unlock()
		return nil, nil, err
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

	var expanded []string
	var committed []string
	if rec.PlanRegistered {
		expanded = ls.aggregate.CollectDownstreamReanchorSet([]string{rec.Name})
		if req.DryRun {
			if _, _, idOK, idErr := ls.vault.Identity(RoleCoordinator); idErr != nil || !idOK {
				tx.rollbackLocked(nil)
				ls.mu.Unlock()
				return nil, nil, fmt.Errorf("missing coordinator identity: %w", idErr)
			}
		} else {
			reanchorSet := make(map[string]bool, len(expanded))
			for _, name := range expanded {
				reanchorSet[name] = true
			}
			appliedNames, _, pErr := m.applySurgeryPlanRevisionsLocked(ls, expanded, reanchorSet, ls.plannerEditPrefix(caller)+"rewire-"+taskName)
			committed = appliedNames
			if pErr != nil {
				tx.rollbackLocked(committed)
				ls.mu.Unlock()
				return nil, nil, pErr
			}
			if fresh := ls.aggregate.Task(taskName); fresh != nil {
				*rec = *fresh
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
			expanded = ls.aggregate.CollectDownstreamReanchorSet([]string{rec.Name})
			if !req.DryRun {
				reanchorSet := make(map[string]bool, len(expanded))
				for _, name := range expanded {
					if r := ls.aggregate.Task(name); r != nil && r.PlanRegistered {
						reanchorSet[name] = true
					}
				}
				appliedNames, _, pErr := m.applySurgeryPlanRevisionsLocked(ls, expanded, reanchorSet, ls.plannerEditPrefix(caller)+"rewire-"+taskName)
				committed = appliedNames
				if pErr != nil {
					tx.rollbackLocked(committed)
					ls.mu.Unlock()
					return nil, nil, pErr
				}
				if fresh := ls.aggregate.Task(taskName); fresh != nil {
					*rec = *fresh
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
		cp := cloneTaskForSurgery(rec)
		statsAfter := ls.aggregate.EffectiveTaskStats()
		prev := &DagSurgeryPreview{
			DryRun:               true,
			Action:               "rewire",
			TaskName:             taskName,
			WouldAffect:          lifecycle.CollectSurgeryWouldAffect([]string{taskName}, expanded),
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
		Meta: delivery.meta(map[string]string{
			"status":        rec.Status,
			"spec_revision": fmt.Sprintf("%d", rec.SpecRevision),
			"task_id":       rec.TaskID,
		}),
	})

	ls.aggregate.Touch(now)
	ls.dirtySet.MarkTask(taskName)
	for _, name := range expanded {
		ls.dirtySet.MarkTask(name)
	}
	ls.dirtySet.MarkMeta()
	if fErr := ls.flushDirtyLocked(); fErr != nil {
		tx.rollbackLocked(committed)
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
		return nil, nil, fErr
	}

	syncList := make([]*TaskRecord, 0, 1+len(expanded))
	syncList = append(syncList, rec)
	for _, name := range expanded {
		if r := ls.aggregate.Task(name); r != nil {
			syncList = append(syncList, r)
		}
	}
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
// or cost/compute hints on a non-terminal unclaimed, waiting_*, or waiting_hold task
// (and non-spec fields such as required witnesses on a rejected task without a pending
// reclaim). When spec-hashed fields change on an anchored task, it re-anchors PlanRevision cleanly.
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
	isRejected := rec.Status == TaskStatusRejected
	if (!lifecycle.IsSurgeryEditableStatus(rec.Status) || rec.Lease != nil) && !(isRejected && rec.PendingReclaim == nil) {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("cannot update task %q in status %q (must be unclaimed or waiting without active lease, or rejected without pending reclaim)", taskName, rec.Status)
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
		cleaned, wErr := validateSurgeryWitnessesLocked(ls, callerRec, req.Witnesses, "task", taskName, true)
		if wErr != nil {
			ls.mu.Unlock()
			return nil, nil, wErr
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

	if isRejected && specChanged {
		ls.mu.Unlock()
		return nil, nil, fmt.Errorf("cannot change purpose or acceptance_criteria on rejected task %q (create a replacement task and supersede it instead)", taskName)
	}

	delivery, err := ls.coordinateTaskChangeLocked(caller, req.CallerConvID, "update", rec, req, req.DryRun)
	if err != nil {
		ls.mu.Unlock()
		return nil, nil, err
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

	var expanded []string
	var committed []string
	if specChanged && rec.PlanRegistered {
		expanded = ls.aggregate.CollectDownstreamReanchorSet([]string{rec.Name})
		if req.DryRun {
			if _, _, idOK, idErr := ls.vault.Identity(RoleCoordinator); idErr != nil || !idOK {
				tx.rollbackLocked(nil)
				ls.mu.Unlock()
				return nil, nil, fmt.Errorf("missing coordinator identity: %w", idErr)
			}
		} else {
			reanchorSet := make(map[string]bool, len(expanded))
			for _, name := range expanded {
				reanchorSet[name] = true
			}
			appliedNames, _, pErr := m.applySurgeryPlanRevisionsLocked(ls, expanded, reanchorSet, ls.plannerEditPrefix(caller)+"update-"+taskName)
			committed = appliedNames
			if pErr != nil {
				tx.rollbackLocked(committed)
				ls.mu.Unlock()
				return nil, nil, pErr
			}
			if fresh := ls.aggregate.Task(taskName); fresh != nil {
				*rec = *fresh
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
		edit.HeavyComputeExplicit = true
	} else if !rec.HeavyComputeExplicit {
		edit.HeavyCompute = EvaluateTaskSchedule(TaskScheduleInput{
			ReadOnly:       newReadOnly,
			OwnedPaths:     cleanOwned,
			Name:           rec.Name,
			Purpose:        newPurpose,
			CapabilityTags: rec.CapabilityTags,
		}).HeavyCompute
		edit.HeavyComputeExplicit = false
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
		cp := cloneTaskForSurgery(rec)
		statsAfter := ls.aggregate.EffectiveTaskStats()
		prev := &DagSurgeryPreview{
			DryRun:               true,
			Action:               "update",
			TaskName:             taskName,
			WouldAffect:          lifecycle.CollectSurgeryWouldAffect([]string{taskName}, expanded),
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
		Meta: delivery.meta(map[string]string{
			"spec_revision": fmt.Sprintf("%d", rec.SpecRevision),
			"task_id":       rec.TaskID,
		}),
	})

	ls.aggregate.Touch(now)
	ls.dirtySet.MarkTask(taskName)
	for _, name := range expanded {
		ls.dirtySet.MarkTask(name)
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
	_, cp, err := m.holdTaskWithPreview(req, nil)
	return cp, err
}

// PreviewHoldTask simulates HoldTask inside surgeryTx and rolls back cleanly with zero mutations.
func (m *Manager) PreviewHoldTask(req HoldTaskRequest) (*DagSurgeryPreview, error) {
	req.DryRun = true
	prev, _, err := m.holdTaskWithPreview(req, nil)
	return prev, err
}

// lockHoldTarget returns with the live swarm locked on success. Preparation
// and commit use the same enrollment, editability and reservation checks.
func (m *Manager) lockHoldTarget(req HoldTaskRequest) (*liveSwarm, string, *TaskRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, "", nil, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return nil, "", nil, err
	}
	if !canPerformDagSurgery(ls.aggregate.Member(caller)) {
		ls.mu.Unlock()
		return nil, "", nil, fmt.Errorf("only coordinator or planner may hold tasks (caller=@%s)", caller)
	}

	taskName := sanitizeName(req.TaskName)
	rec, ok := ls.aggregate.LookupTask(taskName)
	if !ok || rec == nil {
		ls.mu.Unlock()
		return nil, "", nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	if !lifecycle.IsSurgeryEditableStatus(rec.Status) {
		ls.mu.Unlock()
		return nil, "", nil, fmt.Errorf("cannot hold task %q in status %q (must be unclaimed or waiting)", taskName, rec.Status)
	}

	if err := ls.ensureSurgeryTasksAvailableLocked(taskName, false); err != nil {
		ls.mu.Unlock()
		return nil, "", nil, err
	}
	return ls, caller, rec, nil
}

func (m *Manager) holdTaskWithPreview(req HoldTaskRequest, grant *preparedHold) (*DagSurgeryPreview, *TaskRecord, error) {
	ls, caller, rec, err := m.lockHoldTarget(req)
	if err != nil {
		return nil, nil, err
	}
	taskName := rec.Name
	if grant != nil && !grant.current(ls, caller, rec, time.Now()) {
		ls.mu.Unlock()
		return nil, nil, ErrHoldGrant
	}

	delivery, err := ls.coordinateTaskChangeLocked(caller, req.CallerConvID, "hold", rec, req, req.DryRun)
	if err != nil {
		ls.mu.Unlock()
		return nil, nil, err
	}
	reason := nonEmpty(strings.TrimSpace(req.Reason), "placed on hold by operator/coordinator")
	var statsBefore EffectiveTaskStats
	if req.DryRun {
		statsBefore = ls.aggregate.EffectiveTaskStats()
	}
	tx := ls.beginSurgeryTxLocked()
	// Both coordination and the checkpoint can cross the expiry boundary.
	now := time.Now().UTC()
	if grant != nil && !grant.current(ls, caller, rec, now) {
		ls.mu.Unlock()
		return nil, nil, ErrHoldGrant
	}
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
		Meta: delivery.meta(map[string]string{
			"pre_hold_status": rec.PreHoldStatus,
			"status":          TaskStatusWaitingHold,
		}),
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

	delivery, err := ls.coordinateTaskChangeLocked(caller, req.CallerConvID, "resume", rec, req, req.DryRun)
	if err != nil {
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

	var committed []string
	if !rec.PlanRegistered && !req.DryRun {
		reg, regErr := m.tryRegisterTasksInPlanLocked(ls, []*TaskRecord{rec})
		for _, r := range reg {
			if r != nil {
				committed = append(committed, r.Name)
			}
		}
		if regErr != nil {
			tx.rollbackLocked(committed)
			ls.mu.Unlock()
			return nil, nil, regErr
		}
		if fresh := ls.aggregate.Task(taskName); fresh != nil {
			*rec = *fresh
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
		Meta: delivery.meta(map[string]string{
			"status": rec.Status,
		}),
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
