package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

var (
	swarmDirGlobTasksMu sync.RWMutex
	swarmDirGlobTasks   = make(map[string]bool)
)

func hasRawDirGlobOwnedPath(paths []string) bool {
	for _, raw := range paths {
		p := strings.TrimSpace(raw)
		if p == "**" || strings.HasSuffix(p, "/**") || strings.HasSuffix(p, `\**`) || strings.Contains(p, "/**/") || strings.Contains(p, `\**\`) || strings.HasSuffix(p, "/**/*") || strings.Contains(p, "**") {
			return true
		}
	}
	return false
}

func recordSwarmDirGlobTask(swarmID, taskName string, hasDirGlob bool) {
	if swarmID == "" || taskName == "" {
		return
	}
	key := swarmID + "\x00" + taskName
	swarmDirGlobTasksMu.Lock()
	defer swarmDirGlobTasksMu.Unlock()
	if hasDirGlob {
		if len(swarmDirGlobTasks) >= 8192 {
			swarmDirGlobTasks = make(map[string]bool)
		}
		swarmDirGlobTasks[key] = true
	} else {
		delete(swarmDirGlobTasks, key)
	}
}

func hasSwarmDirGlobTask(swarmID, taskName string) bool {
	if swarmID == "" || taskName == "" {
		return false
	}
	key := swarmID + "\x00" + taskName
	swarmDirGlobTasksMu.RLock()
	defer swarmDirGlobTasksMu.RUnlock()
	return swarmDirGlobTasks[key]
}

// CreateTaskRequest appends a task to the swarm's GoalPlan (immediately if deps are
// finalized, or automatically upon upstream finalization for upfront multi-stage graphs).
type CreateTaskRequest struct {
	SwarmID              string            `json:"swarm_id"`
	CallerConvID         string            `json:"caller_conv_id"`
	Name                 string            `json:"name"`
	Purpose              string            `json:"purpose"`
	AcceptanceCriteria   string            `json:"acceptance_criteria,omitempty"`
	ReproductionSHA256   string            `json:"reproduction_sha256,omitempty"`
	AggregationSHA256    string            `json:"aggregation_sha256,omitempty"`
	CounterexampleSHA256 string            `json:"counterexample_sha256,omitempty"`
	Scope                string            `json:"scope,omitempty"`
	CostTier             string            `json:"cost_tier,omitempty"`         // trivial | standard | complex | critical
	AutoCostTier         bool              `json:"-"`                           // MCP inferred this floor from an untagged task.
	HeavyCompute         *bool             `json:"heavy_compute,omitempty"`     // optional override; nil infers from name/purpose/tags
	RequiredAgent        string            `json:"required_agent,omitempty"`    // restrict auto-dispatch & next_ready steals to this agent archetype
	ReserveForAgent      string            `json:"reserve_for_agent,omitempty"` // alias for required_agent
	CapabilityTags       []string          `json:"capability_tags,omitempty"`   // optional required capability tags on assigned worker
	OwnedPaths           []string          `json:"owned_paths,omitempty"`
	ReadPaths            []string          `json:"read_paths,omitempty"`
	ReadOnly             bool              `json:"read_only,omitempty"`
	Outputs              []string          `json:"outputs,omitempty"`
	FailureOutputs       []string          `json:"failure_outputs,omitempty"`
	DependsOn            []PendingTaskDep  `json:"depends_on,omitempty"`
	ContextRefs          []ContextRef      `json:"context_refs,omitempty"`
	GateDependencies     []TaskGateDepSpec `json:"gate_dependencies,omitempty"`
	Witnesses            []string          `json:"witnesses,omitempty"`
	DissentPolicy        string            `json:"dissent_policy,omitempty"` // block | block_fast (default when >=2 witnesses) | record
}

// CreateTask declares a task and anchors it into Nexum GoalStore once upstream pins exist.
func (m *Manager) CreateTask(req CreateTaskRequest) (*TaskRecord, error) {
	recs, err := m.CreateTasksBatch(req.SwarmID, req.CallerConvID, []CreateTaskRequest{req})
	if err != nil {
		return nil, err
	}
	return recs[0], nil
}

// costRouterSuppressedByTaper reports whether synchronous cost_router evaluation
// should be skipped for swarmID because dynamic start-routing tapering is actuating.
func (m *Manager) costRouterSuppressedByTaper(swarmID string) bool {
	if m == nil || m.dynamicModel == nil {
		return false
	}
	m.mu.RLock()
	ls := m.swarms[swarmID]
	m.mu.RUnlock()
	if ls == nil {
		return false
	}
	ls.mu.Lock()
	pol := m.dynamicModel.effectivePolicyLocked(ls)
	ls.mu.Unlock()
	return isTaperActuatingMode(pol.Mode) && pol.StartRoutingEnabled
}

// upwardCostTierOverride returns predicted only when it is a canonical cost tier
// strictly higher than the untagged task's baseline floor (never routing down to trivial).
func upwardCostTierOverride(baseline, predicted string) string {
	tier, err := DecideCostTierUpgrade(DecideCostTierUpgradeInput{
		Baseline:  faritext.Exact(NormalizeCostTier(baseline)),
		Predicted: faritext.Exact(predicted),
	})
	if err != nil || tier == "none" {
		return ""
	}
	return tier
}

// taskCostEvaluation is scoped to a single batch. Only the local runner that
// made the prediction can join its observation to the eventual task outcome.
type taskCostEvaluation struct {
	runner     *decisions.ShadowRunner
	localMode  string
	source     string
	decisionID string
	baseline   string
	upgrade    string
}

// The resident model may raise an automatic MCP floor or the draft planner's
// standard floor. Legacy transports only receive tasks with no assigned tier.
func (req *CreateTaskRequest) canRouteCostTier(planned, resident bool) bool {
	tier := NormalizeCostTier(req.CostTier)
	return tier == "" || resident && (req.AutoCostTier || planned && tier == CostTierStandard)
}

func (m *Manager) evaluateCreateTaskCostTiers(swarmID string, reqs []CreateTaskRequest, planned bool) []taskCostEvaluation {
	if m == nil || len(reqs) == 0 {
		return nil
	}
	if m.costRouterSuppressedByTaper(swarmID) {
		return nil
	}
	runner, remote, _ := m.snapshotDecisions()
	mode := decisions.CogitamusCostMode()
	if mode == "" && runner == nil && remote == nil {
		return nil
	}
	var untagged []int
	for i := range reqs {
		if reqs[i].canRouteCostTier(planned, mode != "") && strings.TrimSpace(reqs[i].Purpose) != "" {
			untagged = append(untagged, i)
		}
	}
	if len(untagged) == 0 {
		return nil
	}
	var (
		budgetConfigured bool
		budgetRemPct     float64
	)
	m.mu.RLock()
	lsSnap := m.swarms[swarmID]
	m.mu.RUnlock()
	if lsSnap != nil {
		lsSnap.mu.RLock()
		if lsSnap.aggregate.Hydrated() {
			if bud := lsSnap.aggregate.Budget(); bud != nil && bud.MaxTokens > 0 {
				budgetConfigured = true
				if bud.UsedTokens < bud.MaxTokens {
					budgetRemPct = 100.0 * float64(bud.MaxTokens-bud.UsedTokens) / float64(bud.MaxTokens)
				}
			}
		}
		lsSnap.mu.RUnlock()
	}
	quotaConfigured, quotaRemPct, quotaRecent429s, quotaCongested := m.quotaPressureSnapshot(nil, "", "", "", time.Now().UTC())

	tiers := make([]taskCostEvaluation, len(reqs))
	evalOne := func(idx int) {
		req := reqs[idx]
		name := sanitizeName(req.Name)
		if name == "" {
			name = req.Name
		}
		baseline := NormalizeCostTier(req.CostTier)
		if baseline == "" {
			baseline = SuggestAutoTaskCostTier(name, req.Purpose, req.ReadOnly)
		}
		if planned && mode != "" {
			baseline = CostTierStandard
		}
		tiers[idx].localMode = mode
		hasDirGlob := hasRawDirGlobOwnedPath(req.OwnedPaths)
		if !req.ReadOnly && (hasDirGlob || HasMultiFileOwnedScope(req.OwnedPaths)) &&
			HasConcurrencySignal(name, req.Purpose, "", req.CapabilityTags, req.OwnedPaths) {
			baseline = CostTierComplex
		}
		dec := m.evaluateCostTier(context.Background(), swarmID, decisions.CostRouterInput{
			TaskName:           name,
			Purpose:            req.Purpose,
			AcceptanceCriteria: req.AcceptanceCriteria,
			Agent:              nonEmpty(normalizeAgentArchetype(req.RequiredAgent), normalizeAgentArchetype(req.ReserveForAgent)),
			CurrentTier:        baseline,
			OwnedPaths:         req.OwnedPaths,
			CapabilityTags:     req.CapabilityTags,
			BudgetRemainingPct: budgetRemPct,
			QuotaRemainingPct:  quotaRemPct,
			DependsOnCount:     len(req.DependsOn),
			QuotaRecent429s:    quotaRecent429s,
			ReadOnly:           req.ReadOnly,
			HasDirGlob:         hasDirGlob,
			BudgetConfigured:   budgetConfigured,
			QuotaConfigured:    quotaConfigured,
			QuotaCongested:     quotaCongested,
		}, &tiers[idx])
		if dec.Applied {
			tiers[idx].upgrade = upwardCostTierOverride(baseline, dec.CostTier)
		}
	}
	if len(untagged) == 1 {
		evalOne(untagged[0])
		return tiers
	}
	sem := make(chan struct{}, min(4, len(untagged)))
	var wg sync.WaitGroup
	for _, idx := range untagged {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			evalOne(i)
		}(idx)
	}
	wg.Wait()
	return tiers
}

// CreateTasksBatch declares one or more tasks atomically using 2-pass dependency validation
// + DFS cycle detection and chunk-safe rollback preserving already-committed GoalStore chunks.
func (m *Manager) CreateTasksBatch(swarmID, callerConvID string, reqs []CreateTaskRequest) ([]*TaskRecord, error) {
	return m.createTasksBatch(swarmID, callerConvID, reqs, nil)
}

func (m *Manager) createTasksBatch(swarmID, callerConvID string, reqs []CreateTaskRequest, plan *planRevision) ([]*TaskRecord, error) {
	m.ensureExternalWakeHook()
	if len(reqs) == 0 {
		return nil, errors.New("at least one task is required")
	}
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	evaluatedTiers := m.evaluateCreateTaskCostTiers(ls.swarmID, reqs, plan != nil)

	ls.mu.Lock()
	unlocked := false
	defer func() {
		if !unlocked {
			ls.mu.Unlock()
		}
	}()
	callerRec := ls.aggregate.Member(caller)
	if plan != nil && (m.closing.Load() || caller != RoleCoordinator || !plan.current(ls)) {
		return nil, errStalePlan
	}
	if callerRec == nil || (callerRec.Role != RoleCoordinator && callerRec.Role != RolePlanner) {
		return nil, fmt.Errorf("only coordinator or planner may create tasks (caller=@%s)", caller)
	}

	// Pass 1: validate names, purposes, path sanitization/envelope, dissent_policy, gate_dependencies, and uniqueness.
	var pathEnvelope []string
	if ls.aggregate.Lineage() != nil {
		pathEnvelope = ls.aggregate.Lineage().PathEnvelope
	}
	type preparedTask struct {
		req                   CreateTaskRequest
		name                  string
		costTier              string
		rawDirGlob            bool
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
	prepared := make([]preparedTask, 0, len(reqs))
	batchNames := make(map[string]bool, len(reqs))
	for idx, req := range reqs {
		name := sanitizeName(req.Name)
		if name == "" {
			return nil, errors.New("task name is required")
		}
		if strings.TrimSpace(req.Purpose) == "" {
			return nil, fmt.Errorf("task %q purpose is required", name)
		}
		if _, dup := ls.aggregate.LookupTask(name); dup || batchNames[name] {
			return nil, fmt.Errorf("task %q already exists", name)
		}
		rawDirGlob := hasRawDirGlobOwnedPath(req.OwnedPaths)
		cleanOwned, cleanRead, pathErr := ValidateTaskPathsAgainstEnvelope(
			name, req.OwnedPaths, req.ReadPaths, req.ReadOnly, ls.depth, pathEnvelope, "", false,
		)
		if pathErr != nil {
			return nil, pathErr
		}
		dissentPolicy := strings.ToLower(strings.TrimSpace(req.DissentPolicy))
		explicitPolicy := dissentPolicy != ""
		if !explicitPolicy {
			dissentPolicy = "block"
		}
		if dissentPolicy != "block" && dissentPolicy != "block_fast" && dissentPolicy != "record" {
			return nil, fmt.Errorf("invalid dissent_policy %q on task %q (want block, block_fast, or record)", req.DissentPolicy, name)
		}
		for _, gd := range req.GateDependencies {
			if !ls.aggregate.Accords().Has(sanitizeName(gd.GateID)) {
				return nil, fmt.Errorf("task %q gate_dependencies references unknown accord gate %q", name, gd.GateID)
			}
		}
		outputs := req.Outputs
		if len(outputs) == 0 {
			outputs = []string{"output"}
		}
		if req.methodCount() > 0 {
			var err error
			outputs, err = req.methodOutputs(outputs, m.nowForLineage())
			if err != nil {
				return nil, fmt.Errorf("task %q: %w", name, err)
			}
		}
		failOutputs := req.FailureOutputs
		if len(failOutputs) == 0 {
			failOutputs = []string{"partial"}
		}
		reqAgent := normalizeAgentArchetype(req.RequiredAgent)
		resAgent := normalizeAgentArchetype(req.ReserveForAgent)
		if reqAgent != "" && resAgent != "" && reqAgent != resAgent {
			return nil, fmt.Errorf("task %q specifies conflicting required_agent %q and reserve_for_agent %q", name, req.RequiredAgent, req.ReserveForAgent)
		}
		if reqAgent == "" {
			reqAgent = resAgent
		}
		capTags := normalizeCapabilityTags(req.CapabilityTags)

		var witnesses []string
		for _, w := range req.Witnesses {
			wn := normalizeMemberName(w)
			if wn != "" && !slices.Contains(witnesses, wn) {
				witnesses = append(witnesses, wn)
			}
		}
		if len(witnesses) > 0 && !MemberCanAssignWitnesses(callerRec) {
			return nil, fmt.Errorf("nexum independence violation: only coordinator (or member with %s permission) may set required_witnesses on task %q (caller=@%s role=%s)", PermitAssignWitnesses, name, caller, callerRec.Role)
		}
		for _, wn := range witnesses {
			if wn == RoleCoordinator && ls.depth > 0 {
				return nil, fmt.Errorf("nexum independence violation: @coordinator cannot be assigned as witness on nested child swarm task %q (depth=%d)", name, ls.depth)
			}
			if wm := ls.aggregate.Member(wn); wm != nil && (wm.Role == RolePlanner || IsAttenuatedSubRole(wm.Role)) {
				return nil, fmt.Errorf("nexum independence violation: %s @%s cannot be assigned as witness on task %q", wm.Role, wn, name)
			}
		}
		if !explicitPolicy && (len(witnesses) >= 2 || (len(witnesses) == 0 && ls.aggregate.DefaultWitnessCount() >= 2)) {
			dissentPolicy = "block_fast"
		}
		costTier := NormalizeCostTier(req.CostTier)
		if (costTier == "" || req.AutoCostTier) && !req.ReadOnly && (rawDirGlob || HasMultiFileOwnedScope(cleanOwned)) &&
			HasConcurrencySignal(name, req.Purpose, "", capTags, cleanOwned, req.OwnedPaths) {
			costTier = CostTierComplex
		}
		if idx < len(evaluatedTiers) && req.canRouteCostTier(plan != nil, evaluatedTiers[idx].localMode != "") {
			ev := evaluatedTiers[idx]
			upgrade := ev.upgrade
			if capRank := ls.maxCostTierRankLocked(); ev.localMode != "" && upgrade != "" && capRank > 0 && CostTierRank(upgrade) > capRank {
				upgrade = upwardCostTierOverride(ev.baseline, CostTierFromRank(capRank))
			}
			if upgrade != "" && (costTier == "" || CostTierRank(upgrade) > CostTierRank(costTier)) {
				costTier = upgrade
			}
		}
		batchNames[name] = true
		prepared = append(prepared, preparedTask{
			req:                   req,
			name:                  name,
			costTier:              costTier,
			rawDirGlob:            rawDirGlob,
			requiredAgent:         reqAgent,
			capabilityTags:        capTags,
			ownedPaths:            cleanOwned,
			readPaths:             cleanRead,
			outputs:               outputs,
			failOutputs:           failOutputs,
			dissentPolicy:         dissentPolicy,
			dissentPolicyExplicit: explicitPolicy,
			witnesses:             witnesses,
			contextRefs:           normalizeContextRefs(req.ContextRefs),
		})
	}

	// Pass 2: validate depends_on against both existing tasks and all batch tasks (order-independent!).
	preparedByName := make(map[string]preparedTask, len(prepared))
	for _, pt := range prepared {
		preparedByName[pt.name] = pt
	}
	depGraph := make(map[string][]string, ls.aggregate.TaskCount()+len(prepared))
	for existingName, existingTask := range ls.aggregate.Tasks() {
		for _, d := range existingTask.PendingDeps {
			depGraph[existingName] = append(depGraph[existingName], d.TaskName)
		}
	}
	normDepsList := make([][]PendingTaskDep, len(prepared))
	for idx, pt := range prepared {
		normDeps := make([]PendingTaskDep, 0, len(pt.req.DependsOn))
		for i, d := range pt.req.DependsOn {
			upName := sanitizeName(d.TaskName)
			existingUp, inExisting := ls.aggregate.LookupTask(upName)
			batchUp, inBatch := preparedByName[upName]
			if !inExisting && !inBatch {
				return nil, fmt.Errorf("task %q depends_on references unknown task %q", pt.name, d.TaskName)
			}
			if upName == pt.name {
				return nil, fmt.Errorf("task %q cannot depend on itself (dependency cycle)", pt.name)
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
					upOuts, upFails = batchUp.outputs, batchUp.failOutputs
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
			onSkip, onSkipErr := normalizeOnSkipMode(d.OnSkip)
			if onSkipErr != nil {
				return nil, fmt.Errorf("task %q depends_on[%d] (%q): %w", pt.name, i, upName, onSkipErr)
			}
			normDeps = append(normDeps, PendingTaskDep{
				Input:    inputName,
				TaskName: upName,
				Outcome:  outc,
				Slot:     slot,
				OnSkip:   onSkip,
			})
			depGraph[pt.name] = append(depGraph[pt.name], upName)
		}
		normDepsList[idx] = normDeps
	}

	// Pass 3: DFS cycle detection across combined dependency graph before mutating state or GoalStore.
	color := make(map[string]uint8, len(depGraph)) // 0=unvisited, 1=visiting, 2=visited
	var dfs func(node string) error
	dfs = func(node string) error {
		color[node] = 1
		for _, dep := range depGraph[node] {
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
	for _, pt := range prepared {
		if color[pt.name] == 0 {
			if err := dfs(pt.name); err != nil {
				return nil, err
			}
		}
	}

	now := time.Now().UTC()
	staged := make([]*TaskRecord, 0, len(prepared))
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
		diff := AssessTaskDifficulty(TaskDifficultyInput{
			OwnedPaths: pt.ownedPaths,
			ReadOnly:   pt.req.ReadOnly,
		})
		if pt.req.HeavyCompute == nil && diff.PredictedCompileHeavy && !pt.req.ReadOnly {
			heavyCompute = true
		}
		rec := &TaskRecord{
			Name:                  pt.name,
			Purpose:               pt.req.Purpose,
			ReproductionSHA256:    pt.req.ReproductionSHA256,
			AggregationSHA256:     pt.req.AggregationSHA256,
			CounterexampleSHA256:  pt.req.CounterexampleSHA256,
			AcceptanceCriteria:    nonEmpty(pt.req.AcceptanceCriteria, "Satisfy task purpose with verifiable primary-source evidence"),
			Scope:                 nonEmpty(pt.req.Scope, "swarm/"+pt.name),
			CostTier:              pt.costTier,
			HeavyCompute:          heavyCompute,
			HeavyComputeExplicit:  heavyComputeExplicit,
			RequiredAgent:         pt.requiredAgent,
			CapabilityTags:        slices.Clone(pt.capabilityTags),
			OwnedPaths:            slices.Clone(pt.ownedPaths),
			ReadPaths:             slices.Clone(pt.readPaths),
			ReadOnly:              pt.req.ReadOnly,
			Outputs:               slices.Clone(pt.outputs),
			FailureOutputs:        slices.Clone(pt.failOutputs),
			PendingDeps:           normDepsList[i],
			ContextRefs:           slices.Clone(pt.contextRefs),
			GateDeps:              slices.Clone(pt.req.GateDependencies),
			RequiredWitnesses:     pt.witnesses,
			DissentPolicy:         pt.dissentPolicy,
			DissentPolicyExplicit: pt.dissentPolicyExplicit,
			Artifacts:             make(map[string]nex.ArtifactRef),
			CreatedAt:             now,
			UpdatedAt:             now,
		}
		initTaskPhaseLocked(rec, TaskStatusWaitingDeps, now)
		staged = append(staged, rec)
	}

	delivery, err := ls.coordinateLocked(nil, localCommand{
		Op: "task_create", From: caller,
		Request: struct {
			Tasks []CreateTaskRequest `json:"tasks"`
		}{ls.localDeclarations(callerConvID, reqs)},
	}, callerConvID, nil)
	if err != nil {
		return nil, err
	}
	if err := ls.aggregate.DeclareTasks(staged); err != nil {
		return nil, err
	}
	for _, pt := range prepared {
		recordSwarmDirGlobTask(ls.swarmID, pt.name, pt.rawDirGlob)
	}

	// Anchor all ready tasks into Nexum GoalStore in chunked PlanRevisions (<= 256 tasks/rev).
	prefix := ls.plannerEditPrefix(caller)
	if plan != nil {
		prefix = plan.draftPrefix
	}
	registered, regErr := m.registerTaskBatchLocked(ls, staged, prefix)
	if regErr != nil {
		// Chunk-safe rollback: preserve any tasks ALREADY anchored into GoalStore so persisted state
		// stays 100% consistent with GoalStore, and only roll back uncommitted tasks!
		stagedNames := make([]string, len(staged))
		for i, rec := range staged {
			stagedNames[i] = rec.Name
		}
		ls.aggregate.RollbackUnregisteredTasks(stagedNames)
		for _, rec := range registered {
			ls.dirtySet.MarkTask(rec.Name)
		}
		if len(registered) > 0 {
			ls.aggregate.Touch(now)
			ls.dirtySet.MarkMeta()
			_ = ls.flushDirtyLocked()
		}
		return nil, regErr
	}

	if len(staged) == 1 {
		rec := staged[0]
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindCommitment,
			Action:   "task_created",
			Author:   caller,
			TaskName: rec.Name,
			Text:     fmt.Sprintf("Task %q declared (%s): %s", rec.Name, rec.Status, truncateText(rec.Purpose, 180)),
			Head:     ls.aggregate.NexumPlanHead(),
			Meta:     delivery.meta(map[string]string{"task_id": rec.TaskID, "dissent_policy": rec.DissentPolicy}),
		})
	} else {
		readyCount := 0
		waitingCount := 0
		gateWaitingCount := 0
		for _, r := range staged {
			switch r.Status {
			case TaskStatusUnclaimed:
				readyCount++
			case TaskStatusWaitingGate, TaskStatusBlocked:
				gateWaitingCount++
			default:
				waitingCount++
			}
		}
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:   BoardKindCommitment,
			Action: "tasks_batch_created",
			Author: caller,
			Text: fmt.Sprintf("Batch declared %d Nexum tasks (%d anchored in plan, %d ready, %d waiting_gate, %d waiting_deps): %s .. %s",
				len(staged), len(registered), readyCount, gateWaitingCount, waitingCount, staged[0].Name, staged[len(staged)-1].Name),
			Head: ls.aggregate.NexumPlanHead(),
			Meta: delivery.meta(map[string]string{
				"count":        fmt.Sprintf("%d", len(staged)),
				"registered":   fmt.Sprintf("%d", len(registered)),
				"ready":        fmt.Sprintf("%d", readyCount),
				"waiting_gate": fmt.Sprintf("%d", gateWaitingCount),
				"waiting":      fmt.Sprintf("%d", waitingCount),
			}),
		})
	}
	ls.aggregate.Touch(now)
	ls.dirtySet.MarkMeta()
	for _, rec := range staged {
		ls.dirtySet.MarkTask(rec.Name)
		if ls.aggregate.AutoDispatch() && m.pathIndex != nil && rec.Status == TaskStatusUnclaimed && (len(rec.OwnedPaths) > 0 || len(rec.ReadPaths) > 0) {
			m.pathIndex.RegisterWaitingTask(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(rec, ""))
		}
	}
	flushErr := ls.flushDirtyLocked()
	if plan != nil {
		if flushErr != nil {
			return nil, fmt.Errorf("signed revision persisted but swarm snapshot save failed: %w", flushErr)
		}
		plan.after = ls.snapshotLocked()
	}

	out := make([]*TaskRecord, len(staged))
	for i, rec := range staged {
		out[i] = cloneTask(rec)
	}
	jevBatchCtx := m.snapshotJevBatchContextLocked(ls, caller, len(staged))
	if jevBatchCtx != nil && plan != nil {
		jevBatchCtx.localOnly = plan.localOnly
	}
	ls.mu.Unlock()
	unlocked = true
	m.syncActiveConvsIndex()
	m.RecordMCPActivity(callerConvID)
	m.jevOnCreateTasksBatch(jevBatchCtx, out, evaluatedTiers)
	m.recommendCreatedTasks(ls.swarmID, out)
	m.onTurnLoopTasksCreated(ls.swarmID, out)
	return out, nil
}

// recommendCreatedTasks runs deterministic RecommendAgent evaluation once per
// created task outside ls.mu, honoring the <=4 archetype cap on <=6-task
// swarms and recording optional recommendations without mutating RequiredAgent.
func (m *Manager) recommendCreatedTasks(swarmID string, created []*TaskRecord) {
	if m == nil || len(created) == 0 || m.routing == nil || m.AgentRegistry() == nil {
		return
	}
	if snap, ok := m.GetSwarmReadOnly(swarmID); ok {
		m.observeRouting(snap, created)
	}
}

const maxNexumPlanRevisionTasks = 256

// evaluateGateDepsLocked inspects a task's GateDeps against current AccordRecords.
func (ls *liveSwarm) evaluateGateDepsLocked(rec *TaskRecord) (ready bool, mismatch bool) {
	return ls.aggregate.Accords().EvaluateGates(rec)
}

// taskDepsAndGatesReadyLocked verifies that a registered task's dependencies and Accord gates are satisfied.
func (ls *liveSwarm) taskDepsAndGatesReadyLocked(rec *TaskRecord) bool {
	if rec == nil || !rec.PlanRegistered || !ls.aggregate.Hydrated() || ls.aggregate.Paused() || rec.Status == TaskStatusWaitingHold {
		return false
	}
	_, ready, _, _, err := ls.resolveDepsWithOnSkipLocked(rec)
	if err != nil || !ready {
		return false
	}
	gReady, gMismatch := ls.evaluateGateDepsLocked(rec)
	return gReady && !gMismatch
}

func (ls *liveSwarm) heldTaskDepsReadyLocked(rec *TaskRecord) bool {
	if rec == nil || rec.Status != TaskStatusWaitingHold || !ls.aggregate.Hydrated() {
		return false
	}
	_, ready, _, _, err := ls.resolveDepsWithOnSkipLocked(rec)
	if err != nil || !ready {
		return false
	}
	gReady, gMismatch := ls.evaluateGateDepsLocked(rec)
	return gReady && !gMismatch
}

// tryRegisterTaskInPlanLocked anchors a single task into Nexum GoalStore once its upstream pins exist.
func (m *Manager) tryRegisterTaskInPlanLocked(ls *liveSwarm, rec *TaskRecord) error {
	_, err := m.tryRegisterTasksInPlanLocked(ls, []*TaskRecord{rec})
	return err
}

// resolvePinnedDepsLocked builds concrete TaskDependency pins for rec from finalized
// upstream tasks owned by the aggregate. Returns (pinned, true, nil) when every PendingDep
// is finalized with matching outcome and artifact slot (or satisfied via on_skip="continue"),
// (nil, false, nil) while waiting on unfinalized upstreams, or an error if an accepted
// upstream is missing its slot.
func (ls *liveSwarm) resolvePinnedDepsLocked(rec *TaskRecord) ([]nex.TaskDependency, bool, error) {
	pinned, ready, _, _, err := ls.resolveDepsWithOnSkipLocked(rec)
	return pinned, ready, err
}

func taskNonce(rec *TaskRecord) string {
	if rec.SpecRevision > 0 {
		return sanitizeName(fmt.Sprintf("task-%s-r%d", rec.Name, rec.SpecRevision))
	}
	return sanitizeName("task-" + rec.Name)
}

// tryRegisterTasksInPlanLocked anchors unregistered tasks into Nexum GoalStore in
// topological order and <=256-task PlanRevisions. Tasks whose upstreams are already
// finalized pin concrete TaskDependencies directly; tasks with unfinalized upstreams
// anchor upfront with Nexum PlannedDependencies (binding exact upstream TaskIDs so
// the full multi-layer DAG lands in one PlanRevision and resolves pins at Claim time).
func (m *Manager) tryRegisterTasksInPlanLocked(ls *liveSwarm, recs []*TaskRecord) ([]*TaskRecord, error) {
	return m.registerTaskBatchLocked(ls, recs, "")
}

func (m *Manager) registerTaskBatchLocked(ls *liveSwarm, recs []*TaskRecord, prefix string) ([]*TaskRecord, error) {
	type readyItem struct {
		rec     *TaskRecord
		spec    nex.TaskSpec
		pinned  []nex.TaskDependency
		planned bool
	}

	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return nil, fmt.Errorf("missing coordinator identity: %w", err)
	}

	// Sort unregistered candidates topologically so every upstream task gets its
	// deterministic TaskSpec.ID() before any downstream task references it via PlannedDependencies.
	unregByName := make(map[string]*TaskRecord, len(recs))
	var unregOrder []*TaskRecord
	for _, r := range recs {
		if r != nil && !r.PlanRegistered {
			if _, seen := unregByName[r.Name]; !seen {
				unregByName[r.Name] = r
				unregOrder = append(unregOrder, r)
			}
		}
	}
	visited := make(map[string]bool, len(unregOrder))
	topo := make([]*TaskRecord, 0, len(unregOrder))
	var visit func(r *TaskRecord)
	visit = func(r *TaskRecord) {
		if r == nil || visited[r.Name] {
			return
		}
		visited[r.Name] = true
		for _, dep := range r.PendingDeps {
			if up, ok := unregByName[dep.TaskName]; ok {
				visit(up)
			}
		}
		topo = append(topo, r)
	}
	for _, r := range unregOrder {
		visit(r)
	}

	// Track TaskIDs assigned earlier in this same topological pass (before GoalStore.Apply).
	assignedTaskID := make(map[string]string, len(topo))
	var ready []readyItem
	var perTaskErrs []error
	for _, rec := range topo {
		pinned, allFinalized, pinErr := ls.resolvePinnedDepsLocked(rec)
		if pinErr != nil {
			perTaskErrs = append(perTaskErrs, pinErr)
			continue
		}

		var planned []nex.PlannedDependency
		if !allFinalized {
			canPlan := true
			planned = make([]nex.PlannedDependency, 0, len(rec.PendingDeps))
			for _, dep := range rec.PendingDeps {
				upID := assignedTaskID[dep.TaskName]
				if upID == "" {
					if up, exists := ls.aggregate.LookupTask(dep.TaskName); exists && up != nil && up.PlanRegistered && up.TaskID != "" {
						upID = up.TaskID
					}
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
				updated, err := ls.aggregate.MarkTaskAwaitingDependencies(rec.Name, lifecycle.VersionOf(rec), time.Now().UTC())
				if err != nil {
					perTaskErrs = append(perTaskErrs, err)
					continue
				}
				*rec = *updated
				continue
			}
			pinned = nil
		}

		gateDeps := ls.aggregate.Accords().BuildNexGateDependencies(rec)

		taskSpec := nex.TaskSpec{
			GoalID:              ls.aggregate.NexumGoalID(),
			Nonce:               taskNonce(rec),
			Purpose:             truncateText(rec.Purpose, 240),
			Scope:               rec.Scope,
			Authority:           coordPub,
			SpecificationHash:   nex.Hash(rec.Purpose),
			AcceptanceHash:      taskAcceptanceHash(rec),
			FailurePolicyHash:   nex.Hash("Preserve partial evidence and close honestly as incomplete or rejected"),
			Outputs:             rec.Outputs,
			FailureOutputs:      rec.FailureOutputs,
			Dependencies:        pinned,
			PlannedDependencies: planned,
			GateDependencies:    gateDeps,
		}
		assignedTaskID[rec.Name] = taskSpec.ID()
		ready = append(ready, readyItem{rec: rec, spec: taskSpec, pinned: pinned, planned: len(planned) > 0})
	}
	if len(ready) == 0 {
		if len(perTaskErrs) > 0 {
			return nil, errors.Join(perTaskErrs...)
		}
		return nil, nil
	}

	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		return nil, fmt.Errorf("acquire swarm stores for plan registration: %w", sErr)
	}
	defer releaseStores()

	var registered []*TaskRecord
	for start := 0; start < len(ready); start += maxNexumPlanRevisionTasks {
		end := start + maxNexumPlanRevisionTasks
		if end > len(ready) {
			end = len(ready)
		}
		chunk := ready[start:end]
		specs := make([]nex.TaskSpec, len(chunk))
		for i, item := range chunk {
			specs[i] = item.spec
		}
		reqID := sanitizeName("add-task-" + chunk[0].rec.Name)
		if len(chunk) > 1 {
			reqID = sanitizeName(fmt.Sprintf("add-tasks-%s-n%d-%d", chunk[0].rec.Name, len(chunk), ls.aggregate.BoardSeq()+1))
		}
		rev := nex.PlanRevision{
			GoalID:    ls.aggregate.NexumGoalID(),
			Head:      ls.aggregate.NexumPlanHead(),
			Planner:   coordPub.ID(),
			RequestID: plannerRequestID(prefix, reqID),
			Tasks:     specs,
		}
		newHead, err := stores.Goals.Apply(rev, nex.Sign(coordID, nex.PlanSignatureDomain, rev))
		if err != nil {
			perTaskErrs = append(perTaskErrs, fmt.Errorf("nexum GoalStore.Apply(batch %d tasks starting %q): %w", len(chunk), chunk[0].rec.Name, err))
			return registered, errors.Join(perTaskErrs...)
		}
		if stores.ShardedGoals != nil {
			if shErr := WrapShardedGoalStore(stores.ShardedGoals, "swarm").PutSpecsBatch(specs); shErr != nil {
				perTaskErrs = append(perTaskErrs, fmt.Errorf("nexum ShardedGoalStore.PutSpecsBatch(batch %d tasks starting %q): %w", len(chunk), chunk[0].rec.Name, shErr))
				return registered, errors.Join(perTaskErrs...)
			}
		}
		ls.aggregate.InstallPlanHead(newHead)
		regNow := time.Now().UTC()
		for _, item := range chunk {
			gReady, gMismatch := ls.evaluateGateDepsLocked(item.rec)
			updated, installErr := ls.aggregate.RegisterTaskPlan(lifecycle.TaskPlanRegistration{
				Name: item.rec.Name, Expected: lifecycle.VersionOf(item.rec), TaskID: item.spec.ID(), Pinned: item.pinned,
				Planned: item.planned, GatesReady: gReady, GateMismatch: gMismatch, Now: regNow,
			})
			if installErr != nil {
				return registered, installErr
			}
			*item.rec = *updated // update only this detached staging value
			registered = append(registered, item.rec)
		}
	}
	if len(perTaskErrs) > 0 {
		return registered, errors.Join(perTaskErrs...)
	}
	return registered, nil
}
