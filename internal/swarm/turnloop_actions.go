package swarm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision"
)

// AuthorizeAction implements turnloopruntime.ActionAuthorizer, enforcing
// live Manager safety invariants (active swarm, tree budget, strict model pin
// protection, witness independence, active-lease rewrite, and path conflicts)
// right before any outbox action executes.
func (c *TurnLoopController) AuthorizeAction(
	ctx context.Context,
	swarmID string,
	actorRole contract.MemberRole,
	snap contract.DecisionSnapshot,
	action contract.Action,
	live contract.LiveRevisionState,
) error {
	if c == nil || c.mgr == nil {
		return ErrTurnLoopDisabled
	}
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return fmt.Errorf("%w: %v", contract.ErrAuthorityDenied, err)
	}
	if err := c.mgr.lockHydrated(ls); err != nil {
		return fmt.Errorf("%w: %v", contract.ErrAuthorityDenied, err)
	}
	defer ls.mu.Unlock()

	if !ls.active.Load() || ls.aggregate.Status() != SwarmStatusActive {
		return fmt.Errorf("%w: swarm %q is not active", contract.ErrAuthorityDenied, swarmID)
	}

	// Enforce live TreeBudget on billable expansion / escalation actions.
	if ls.treeTracker != nil {
		if exceeded, reason := ls.treeTracker.IsBudgetExceeded(swarmID, c.mgr.usageTracker); exceeded {
			switch action.Kind {
			case contract.ActionExpand, contract.ActionWakeMember, contract.ActionAssignMember,
				contract.ActionStartVerification, contract.ActionEscalateModel, contract.ActionSplitTask:
				return fmt.Errorf("%w: tree budget exceeded (%s)", contract.ErrAuthorityDenied, reason)
			}
		}
	}

	// Enforce hard model-pin protection on model taper / escalation actions.
	if action.Kind == contract.ActionTaperModel || action.Kind == contract.ActionEscalateModel {
		if target := strings.TrimSpace(action.Subject.MemberName); target != "" {
			mem := ls.aggregate.Member(target)
			if mem == nil || mem.State == MemberStateKilled {
				return fmt.Errorf("%w: target member %q not active", contract.ErrAuthorityDenied, target)
			}
			if isMemberHardPinnedFromTaper(mem) {
				return fmt.Errorf("%w: member @%s has an explicit hard model pin", contract.ErrAuthorityDenied, target)
			}
			if action.Kind == contract.ActionTaperModel && mem.Role == RoleVerifier {
				return fmt.Errorf("%w: verifiers cannot be downward model-tapered", contract.ErrAuthorityDenied)
			}
		}
	}

	// Enforce witness independence on verification actions.
	if action.Kind == contract.ActionStartVerification && action.Subject.MemberName != "" {
		mem := ls.aggregate.Member(action.Subject.MemberName)
		if mem != nil && (mem.Role == RolePlanner || IsAttenuatedSubRole(mem.Role)) {
			return fmt.Errorf("%w: member @%s (role=%s) cannot witness", contract.ErrAuthorityDenied, mem.Name, mem.Role)
		}
		for _, tn := range action.Params.ReviewTaskNames {
			if tk := ls.aggregate.Task(tn); tk != nil && tk.Assignee != "" && tk.Assignee == action.Subject.MemberName {
				return fmt.Errorf("%w: task author @%s cannot witness %q", contract.ErrAuthorityDenied, tk.Assignee, tn)
			}
		}
	}

	// Enforce active-lease immutability on graph mutations.
	if action.Kind == contract.ActionSplitTask && action.Params.Split != nil {
		parent := ls.aggregate.Task(action.Params.Split.ParentTaskName)
		if parent == nil {
			return fmt.Errorf("%w: split parent %q not found", contract.ErrInvalidDecision, action.Params.Split.ParentTaskName)
		}
		if parent.Status == TaskStatusActive || parent.Lease != nil || live.ActiveLeases[parent.Name] {
			return fmt.Errorf("%w: cannot split active task %q", contract.ErrActiveLeaseRewrite, parent.Name)
		}
	}

	if c.cfg.Authorizer != nil {
		return c.cfg.Authorizer.AuthorizeAction(ctx, swarmID, actorRole, snap, action, live)
	}
	return nil
}

// LookupActionResult implements turnloopruntime.Actuator. It reconciles
// ambiguous/in-flight actions after a crash or lost reply by checking the
// Manager's durable SQLite WAL action ledger FIRST and, if the row is still
// in_flight, inspecting real liveSwarm state against the deterministic planned
// entity IDs before deciding whether the mutation became visible.
func (c *TurnLoopController) LookupActionResult(
	ctx context.Context,
	swarmID, decisionID, actionID string,
) (contract.ActionResult, bool, error) {
	if c == nil || c.mgr == nil || c.ledger == nil {
		return contract.ActionResult{}, false, ErrTurnLoopDisabled
	}
	row, found, err := c.ledger.Get(ctx, swarmID, decisionID, actionID)
	if err != nil {
		return contract.ActionResult{}, false, err
	}
	if !found {
		return contract.ActionResult{}, false, nil
	}
	if row.Status == ledgerStatusSettled && row.Result != nil {
		return *row.Result, true, nil
	}

	// Row is in_flight: reconcile deterministically against live Manager state
	// to establish which side of the visibility point the crash happened on.
	reconciled, visible, rErr := c.reconcileInFlightAction(ctx, row)
	if rErr != nil {
		return contract.ActionResult{}, false, rErr
	}
	if !visible {
		// Proven pre-visibility interruption: zero entities from plan exist on liveSwarm.
		return contract.ActionResult{}, false, nil
	}
	if row.ActionKind == contract.ActionContract && row.Plan.ContractTargetSet &&
		strings.HasPrefix(reconciled.ReceiptRef, "reconciled-contract-restored:") && c.cfg.PoolOwner != nil {
		reconciled.ResultingDemandRev = c.recordDemandTarget(ctx, row.SwarmID, row.Plan.TargetSlots, true)
	}
	if sErr := c.ledger.SealResult(ctx, swarmID, decisionID, row.ActionKind, reconciled, c.clk.NowUTC()); sErr != nil {
		return contract.ActionResult{}, false, sErr
	}
	return reconciled, true, nil
}

// ExecuteAction implements turnloopruntime.Actuator by driving real authorized
// Manager mutations under recursion suppression and durable idempotency.
func (c *TurnLoopController) ExecuteAction(
	ctx context.Context,
	swarmID, decisionID string,
	action contract.Action,
) (contract.ActionResult, error) {
	if c == nil || c.mgr == nil || c.ledger == nil {
		return contract.ActionResult{}, ErrTurnLoopDisabled
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Idempotent fast-path: replay settled results or reconcile prior in-flight rows.
	if existing, found, err := c.LookupActionResult(ctx, swarmID, decisionID, action.ActionID); err != nil {
		return contract.ActionResult{}, err
	} else if found {
		return existing, nil
	}

	// Proposal-only actions NEVER mutate live execution state directly (Revision 5 §1.4).
	if action.AuthorityMode == contract.AuthorityProposalOnly ||
		action.Kind == contract.ActionProposeSettlement ||
		action.Kind == contract.ActionEmitProposal {
		return c.executeProposalOnlyAction(ctx, swarmID, decisionID, action)
	}

	// Warm mesh free-slot budget off-lock before building deterministic action plan.
	c.mgr.warmMeshFreeSlotsBudget(ctx)

	// Build deterministic plan BEFORE crossing the Manager visibility point.
	plan, coordConv, prepErr := c.prepareActionPlan(swarmID, decisionID, action)
	if prepErr != nil {
		res := contract.ActionResult{
			DecisionID: decisionID,
			ActionID:   action.ActionID,
			Status:     contract.ApplyRejected,
			Reason:     reasonForManagerActionErr(prepErr),
			RecordedAt: c.clk.NowUTC(),
		}
		_ = c.ledger.SealResult(ctx, swarmID, decisionID, action.Kind, res, c.clk.NowUTC())
		return res, nil
	}

	nowUTC := c.clk.NowUTC()
	if err := c.ledger.RecordInFlight(ctx, swarmID, decisionID, action, plan, nowUTC); err != nil {
		return contract.ActionResult{}, err
	}

	faults := c.currentFaults()
	if faults != nil && faults.BeforeActuatorCommit != nil {
		if fErr := faults.BeforeActuatorCommit(ctx, swarmID, decisionID, action); fErr != nil {
			// Advance the evaluation fence strictly on pre-visibility failure so a
			// subsequent retry turn never coalesces onto the failed DecisionID.
			c.bumpWorkforceRev(swarmID)
			return contract.ActionResult{}, fmt.Errorf("%w: pre-visibility: %v", ErrTurnLoopFaultInjected, fErr)
		}
	}

	// ---- CROSS MANAGER VISIBILITY POINT (under recursion suppression) ----
	leave := c.enterActuation(swarmID)
	res, execErr := c.applyActionOnManager(ctx, swarmID, coordConv, decisionID, action, plan)
	leave()

	if execErr != nil {
		return contract.ActionResult{}, execErr
	}
	res.DecisionID = decisionID
	res.ActionID = action.ActionID
	if res.RecordedAt.IsZero() {
		res.RecordedAt = c.clk.NowUTC()
	}

	if faults != nil && faults.AfterActuatorVisibleBeforeLedger != nil {
		if fErr := faults.AfterActuatorVisibleBeforeLedger(ctx, swarmID, decisionID, action, res); fErr != nil {
			return contract.ActionResult{}, fmt.Errorf("%w: post-visibility-pre-ledger: %v", ErrTurnLoopFaultInjected, fErr)
		}
	}

	if err := c.ledger.SealResult(ctx, swarmID, decisionID, action.Kind, res, c.clk.NowUTC()); err != nil {
		return contract.ActionResult{}, err
	}
	c.recordActionWakeOutcomeInIndex(swarmID, action, res)

	if faults != nil && faults.AfterLedgerBeforeReturn != nil {
		if fErr := faults.AfterLedgerBeforeReturn(ctx, swarmID, decisionID, action, res); fErr != nil {
			return contract.ActionResult{}, fmt.Errorf("%w: post-ledger-lost-reply: %v", ErrTurnLoopFaultInjected, fErr)
		}
	}

	return res, nil
}

func (c *TurnLoopController) prepareActionPlan(swarmID, decisionID string, action contract.Action) (actionExecPlan, string, error) {
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return actionExecPlan{}, "", err
	}
	if err := c.mgr.lockHydrated(ls); err != nil {
		return actionExecPlan{}, "", err
	}
	defer ls.mu.Unlock()

	if !ls.active.Load() || ls.aggregate.Status() != SwarmStatusActive {
		return actionExecPlan{}, "", fmt.Errorf("%w: swarm %q inactive", ErrTurnLoopSwarmInactive, swarmID)
	}
	coord := ls.aggregate.Member(RoleCoordinator)
	if coord == nil || coord.ConversationID == "" {
		return actionExecPlan{}, "", fmt.Errorf("missing coordinator conversation for swarm %q", swarmID)
	}

	tag := shortSHA256Hex(decisionID, action.ActionID)[:8]
	plan := actionExecPlan{
		ProposalTag: "prop-" + tag,
	}

	switch action.Kind {
	case contract.ActionExpand:
		maxBatch, _ := c.effectiveMaxAutoSpawnPerBatchLocked(ls, action.Params.AssignTaskNames)
		spawnCount := min(action.Params.SpawnBatchCount, maxBatch)
		if spawnCount > 0 {
			base := "tlw-" + tag
			plan.SpawnBaseName = base
			plan.SpawnRole = RoleWorker
			if spawnCount == 1 {
				plan.SpawnNames = []string{base}
			} else {
				plan.SpawnNames = make([]string, spawnCount)
				for i := 0; i < spawnCount; i++ {
					plan.SpawnNames[i] = fmt.Sprintf("%s-%d", base, i+1)
				}
			}
		}
		plan.ClaimTasks = slices.Clone(action.Params.AssignTaskNames)
		plan.TargetSlots = action.Params.TargetSlots

	case contract.ActionStartVerification:
		// Verification only wakes each task's assigned RequiredWitnesses; it
		// never spawns (see execStartVerification), so no spawn names are planned.
		// Include any additional reported tasks whose unwoken verifiers are
		// already covered by the requested tasks' witness set (zero extra slots).
		planned := c.collectPendingReviewTasksLocked(ls, action.Params.ReviewTaskNames, true)
		if len(planned) > 0 {
			plan.ReviewTasks = planned
		} else {
			plan.ReviewTasks = slices.Clone(action.Params.ReviewTaskNames)
		}

	case contract.ActionWakeMember, contract.ActionAssignMember:
		plan.ClaimTasks = slices.Clone(action.Params.AssignTaskNames)
		plan.ReviewTasks = slices.Clone(action.Params.ReviewTaskNames)
		if action.Subject.MemberName != "" {
			plan.WakeMembers = []string{action.Subject.MemberName}
		}

	case contract.ActionSplitTask:
		if action.Params.Split != nil {
			plan.SplitParent = action.Params.Split.ParentTaskName
			plan.SplitJoinTask = action.Params.Split.JoinTaskName
			for _, ch := range action.Params.Split.Children {
				plan.SplitChildren = append(plan.SplitChildren, ch.ChildTaskName)
			}
		}

	case contract.ActionMergeTasks, contract.ActionConsolidate, contract.ActionReorderTasks:
		if action.Params.Merge != nil {
			plan.MergeSources = slices.Clone(action.Params.Merge.SourceTaskNames)
			plan.MergeTarget = action.Params.Merge.MergedTaskName
		}

	case contract.ActionInvokeHelper:
		helperName := strings.TrimSpace(action.Params.HelperName)
		if mem := pickExecHelperLocked(ls, helperName); mem != nil {
			plan.HelperMember = mem.Name
		}

	case contract.ActionTaperModel, contract.ActionEscalateModel:
		target := normalizeMemberName(action.Subject.MemberName)
		if target == "" {
			target = pickUnpinnedWorkerLocked(ls)
		}
		plan.SwitchMember = target
		plan.SwitchTarget = normalizeModelSwitchQuery(action.Kind, action.Params.TargetModel)

	case contract.ActionRetireMember:
		plan.RetireMember = action.Subject.MemberName

	case contract.ActionContract:
		target := max(0, action.Params.TargetSlots)
		plan.TargetSlots = target
		plan.ContractTargetSet = true
		workingNames, idleNames := collectContractCandidatesLocked(ls)
		if excessActive := max(0, len(workingNames)-target); excessActive > 0 {
			plan.ContractDrainMembers = slices.Clone(workingNames[len(workingNames)-excessActive:])
		}
		if excessIdle := max(0, (len(workingNames)+len(idleNames))-target); excessIdle > 0 {
			retireN := min(len(idleNames), excessIdle)
			plan.ContractRetireMembers = slices.Clone(idleNames[:retireN])
		}
	}

	return plan, coord.ConversationID, nil
}

func (c *TurnLoopController) applyActionOnManager(
	ctx context.Context,
	swarmID, coordConv, decisionID string,
	action contract.Action,
	plan actionExecPlan,
) (contract.ActionResult, error) {
	switch action.Kind {
	case contract.ActionWakeMember, contract.ActionAssignMember:
		return c.execWakeOrAssign(ctx, swarmID, coordConv, action)

	case contract.ActionExpand:
		return c.execExpand(ctx, swarmID, coordConv, decisionID, action, plan)

	case contract.ActionStartVerification:
		return c.execStartVerification(ctx, swarmID, coordConv, decisionID, action, plan)

	case contract.ActionContract:
		return c.execContract(ctx, swarmID, coordConv, action, plan)

	case contract.ActionYield:
		return c.execYield(swarmID, action, plan)

	case contract.ActionRetireMember:
		return c.execRetireMember(ctx, swarmID, coordConv, action)

	case contract.ActionTaperModel, contract.ActionEscalateModel:
		return c.execModelSwitch(ctx, swarmID, coordConv, action, plan)

	case contract.ActionInvokeHelper:
		return c.execInvokeHelper(swarmID, decisionID, action, plan)

	case contract.ActionSplitTask:
		return c.execSplitTask(ctx, swarmID, coordConv, decisionID, action)

	case contract.ActionMergeTasks, contract.ActionConsolidate, contract.ActionReorderTasks:
		return c.execSafeGraphConsolidation(ctx, swarmID, coordConv, action, plan)

	default:
		return contract.ActionResult{
			Status:     contract.ApplyRejected,
			Reason:     contract.ReasonAuthorityExceeded,
			RecordedAt: c.clk.NowUTC(),
		}, nil
	}
}

func (c *TurnLoopController) execWakeOrAssign(
	ctx context.Context,
	swarmID, coordConv string,
	action contract.Action,
) (contract.ActionResult, error) {
	if action.Subject.GroupID == "reviewers-main" || len(action.Params.ReviewTaskNames) > 0 {
		reviewTargets := action.Params.ReviewTaskNames
		if len(reviewTargets) == 0 && action.Subject.TaskName != "" {
			reviewTargets = []string{action.Subject.TaskName}
		}
		woken, raceWon, rejections, err := c.wakeIdleReviewersForTasks(swarmID, reviewTargets, max(1, action.Params.ReuseIdleCount))
		if err != nil {
			return contract.ActionResult{Status: contract.ApplyRejected, Reason: reasonForManagerActionErr(err), RecordedAt: c.clk.NowUTC()}, nil
		}
		if woken == 0 {
			receipt := "wake-reviewers:0:noop"
			if raceWon {
				receipt = "wake-reviewers:0:race-won"
			}
			return contract.ActionResult{
				Status:             contract.ApplyApplied,
				Reason:             contract.ReasonNoChange,
				ReceiptRef:         receipt,
				ActualClaimedCount: contract.ClaimCountPtr(0),
				ZeroClaimNoOp:      true,
				RejectionReasons:   rejections,
				RecordedAt:         c.clk.NowUTC(),
			}, nil
		}
		wfRev := c.bumpWorkforceRev(swarmID)
		return contract.ActionResult{
			Status:                contract.ApplyApplied,
			Reason:                contract.ReasonOK,
			ReceiptRef:            fmt.Sprintf("wake-reviewers:%d", woken),
			ActualClaimedCount:    contract.ClaimCountPtr(woken),
			RejectionReasons:      rejections,
			ResultingWorkforceRev: wfRev,
			RecordedAt:            c.clk.NowUTC(),
		}, nil
	}

	claimed, raceWon, rejections, err := c.assignTasksToIdleWorkers(ctx, swarmID, coordConv, action.Params.AssignTaskNames, action.Params.ReuseIdleCount)
	if err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: reasonForManagerActionErr(err), RecordedAt: c.clk.NowUTC()}, nil
	}
	if claimed == 0 {
		// Zero-claim no-op: do NOT bump workforceRev so unchanged snapshots stay
		// coalesced instead of causing repeated wake retry churn.
		receipt := "assign-idle:0:noop"
		if raceWon {
			receipt = "assign-idle:0:race-won"
		}
		return contract.ActionResult{
			Status:             contract.ApplyApplied,
			Reason:             contract.ReasonNoChange,
			ReceiptRef:         receipt,
			ActualClaimedCount: contract.ClaimCountPtr(0),
			ZeroClaimNoOp:      true,
			RejectionReasons:   rejections,
			RecordedAt:         c.clk.NowUTC(),
		}, nil
	}
	wfRev := c.bumpWorkforceRev(swarmID)
	return contract.ActionResult{
		Status:                contract.ApplyApplied,
		Reason:                contract.ReasonOK,
		ReceiptRef:            fmt.Sprintf("assign-idle:%d", claimed),
		ActualClaimedCount:    contract.ClaimCountPtr(claimed),
		RejectionReasons:      rejections,
		ResultingWorkforceRev: wfRev,
		RecordedAt:            c.clk.NowUTC(),
	}, nil
}

func (c *TurnLoopController) execExpand(
	ctx context.Context,
	swarmID, coordConv, decisionID string,
	action contract.Action,
	plan actionExecPlan,
) (contract.ActionResult, error) {
	// Warm mesh capacity off-lock before filtering ready work and computing batch cap.
	c.mgr.warmMeshFreeSlotsBudget(ctx)

	// Step 1: Collect currently unclaimed ready tasks (excluding any already claimed
	// by an earlier ActionWakeMember in the same batch or with path conflicts).
	remainingTasks := c.filterAssignableReadyTasks(swarmID, action.Params.AssignTaskNames)

	// Step 2: Reuse any remaining idle parked workers first (wake-before-spawn).
	reused := 0
	if len(remainingTasks) > 0 {
		n, _, _, err := c.assignTasksToIdleWorkers(ctx, swarmID, coordConv, remainingTasks, len(remainingTasks))
		if err == nil {
			reused = n
			remainingTasks = c.filterAssignableReadyTasks(swarmID, remainingTasks)
		}
	}

	// Step 3: Batch-spawn missing workers in ONE authorized SpawnMemberBatch call.
	// Scale MaxAutoSpawnPerBatch dynamically from min(readyHeavyCount, freeMeshSlotsBudget).
	maxBatch, policy := c.effectiveMaxAutoSpawnPerBatchAndPolicy(swarmID, remainingTasks)
	spawnCap := min(action.Params.SpawnBatchCount, maxBatch)
	if len(action.Params.AssignTaskNames) > 0 && spawnCap > len(remainingTasks) {
		spawnCap = len(remainingTasks)
	}
	// Never exceed effective remaining member openings.
	openings := c.availableOpeningsNow(swarmID)
	if spawnCap > openings {
		spawnCap = openings
	}

	spawnedCount := 0
	deferredReason := ""
	gate := c.evaluateElasticExpandGate(swarmID)
	// Gate elastic @tlw-* worker SpawnMemberBatch on AutoDispatch AND initial-pool gate
	// (explicit opt-in, >=1 seeded RoleWorker record, coordinator WaitingExplicit, or startup grace elapsed).
	// Idle-worker reuse (Step 2), ReadyTasks visibility, and ProbeWakeEligibility stay active.
	if spawnCap > 0 && gate.AutoDispatchEnabled {
		if !gate.Allowed {
			deferredReason = "initial_pool_grace"
			c.scheduleElasticExpandGraceTimer(swarmID, gate.RemainingGrace, gate.GraceDeadlineUTC)
		} else {
			c.cancelElasticExpandGraceTimer(swarmID)
			spawnTasks := remainingTasks
			if len(spawnTasks) > spawnCap {
				spawnTasks = spawnTasks[:spawnCap]
			}
			baseName := plan.SpawnBaseName
			if baseName == "" {
				baseName = "tlw-" + shortSHA256Hex(decisionID, action.ActionID)[:8]
			}
			wsDec := c.mgr.ResolveMemberWorkspaceMode(ctx, WorkspaceModePlacementRequest{
				SwarmID:       swarmID,
				Role:          RoleWorker,
				TaskNames:     spawnTasks,
				TransportMode: TransportAuto,
			})
			c.adjustStarting(swarmID, spawnCap)
			spawned, spawnErr := c.mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
				SwarmID:         swarmID,
				CallerConvID:    coordConv,
				Name:            baseName,
				N:               spawnCap,
				Tasks:           spawnTasks,
				Role:            RoleWorker,
				Workspace:       wsDec.Mode,
				PlacementPolicy: policy,
				Brief:           fmt.Sprintf("Authorized elastic worker expansion (decision %s). Execute assigned task and submit verified report.", sanitizeTurnLoopToken(decisionID, 24)),
			})
			c.adjustStarting(swarmID, -spawnCap)
			spawnedCount = len(spawned)
			if spawnErr != nil && spawnedCount == 0 && reused == 0 {
				return contract.ActionResult{
					Status:     contract.ApplyRejected,
					Reason:     reasonForManagerActionErr(spawnErr),
					RecordedAt: c.clk.NowUTC(),
				}, nil
			}
		}
	}

	// Evaluate stalled or gen>=2 blocking-dissent active tasks for p6 hedged racers.
	c.CheckAndRaceStalledTasks(ctx, swarmID, coordConv)

	// Update demand revision and notify external PoolOwner if bound.
	demandRev := c.recordDemandTarget(ctx, swarmID, action.Params.TargetSlots, false)
	wfRev := c.bumpWorkforceRev(swarmID)

	receipt := fmt.Sprintf("expand:reused=%d,spawned=%d", reused, spawnedCount)
	if deferredReason != "" {
		receipt += ",deferred=" + deferredReason
	}

	return contract.ActionResult{
		Status:                contract.ApplyApplied,
		Reason:                contract.ReasonOK,
		ReceiptRef:            receipt,
		PendingLaunchCount:    spawnedCount,
		ResultingWorkforceRev: wfRev,
		ResultingDemandRev:    demandRev,
		RecordedAt:            c.clk.NowUTC(),
	}, nil
}

const (
	// EnvElasticExpandGraceSec configures the startup grace window (in seconds)
	// before implicit AutoSettle=true elastic @tlw-* expansion can claim tasks
	// ahead of the coordinator's initial worker pool. Set to "0" to disable the
	// gate. Invalid or negative values safely fall back to the 30s default.
	EnvElasticExpandGraceSec          = "NECTERE_ELASTIC_EXPAND_GRACE_SEC"
	defaultElasticExpandGraceSec      = 30
	maxElasticExpandGraceSec          = 86400
	minElasticExpandGraceRearm        = 50 * time.Millisecond
	maxElasticExpandGraceRearmBackoff = 500 * time.Millisecond
)

func elasticExpandGraceDuration() time.Duration {
	raw := strings.TrimSpace(os.Getenv(EnvElasticExpandGraceSec))
	if raw == "" {
		return time.Duration(defaultElasticExpandGraceSec) * time.Second
	}
	sec, err := strconv.Atoi(raw)
	if err != nil || sec < 0 {
		return time.Duration(defaultElasticExpandGraceSec) * time.Second
	}
	if sec == 0 {
		return 0
	}
	if sec > maxElasticExpandGraceSec {
		sec = maxElasticExpandGraceSec
	}
	return time.Duration(sec) * time.Second
}

type elasticExpandGateDecision struct {
	AutoDispatchEnabled bool
	Allowed             bool
	Deferred            bool
	RemainingGrace      time.Duration
	GraceDeadlineUTC    time.Time
}

// evalElasticExpandGateLocked evaluates the initial elastic @tlw-* expansion gate.
// Caller MUST hold ls.mu and c.mu (in ls.mu -> c.mu lock order, or nil swSt under ls.mu).
func (c *TurnLoopController) evalElasticExpandGateLocked(ls *liveSwarm, swSt *swarmTurnLoopState, nowUTC time.Time) elasticExpandGateDecision {
	if ls == nil || !ls.aggregate.Hydrated() || !ls.aggregate.AutoDispatch() {
		return elasticExpandGateDecision{}
	}
	if ls.aggregate.AutoDispatchExplicit() {
		return elasticExpandGateDecision{AutoDispatchEnabled: true, Allowed: true}
	}
	for _, mem := range ls.aggregate.Members() {
		if mem != nil && mem.Role == RoleWorker {
			return elasticExpandGateDecision{AutoDispatchEnabled: true, Allowed: true}
		}
	}
	if coord := ls.aggregate.Member(RoleCoordinator); coord != nil && coord.State != MemberStateKilled && coord.WaitingExplicit {
		return elasticExpandGateDecision{AutoDispatchEnabled: true, Allowed: true}
	}
	grace := elasticExpandGraceDuration()
	if grace <= 0 {
		return elasticExpandGateDecision{AutoDispatchEnabled: true, Allowed: true}
	}
	anchor := ls.aggregate.CreatedAt().UTC()
	if anchor.IsZero() || nowUTC.Before(anchor) {
		if swSt != nil {
			if swSt.expandGateAnchorUTC.IsZero() {
				swSt.expandGateAnchorUTC = nowUTC
			}
			anchor = swSt.expandGateAnchorUTC
		} else {
			anchor = nowUTC
		}
	}
	deadline := anchor.Add(grace)
	if !nowUTC.Before(deadline) {
		return elasticExpandGateDecision{AutoDispatchEnabled: true, Allowed: true}
	}
	return elasticExpandGateDecision{
		AutoDispatchEnabled: true,
		Allowed:             false,
		Deferred:            true,
		RemainingGrace:      deadline.Sub(nowUTC),
		GraceDeadlineUTC:    deadline,
	}
}

func (c *TurnLoopController) evaluateElasticExpandGate(swarmID string) elasticExpandGateDecision {
	if c == nil || c.mgr == nil || strings.TrimSpace(swarmID) == "" {
		return elasticExpandGateDecision{}
	}
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return elasticExpandGateDecision{}
	}
	if err := c.mgr.lockHydrated(ls); err != nil {
		return elasticExpandGateDecision{}
	}
	defer ls.mu.Unlock()
	c.mu.Lock()
	swSt := c.ensureSwarmStateLocked(swarmID)
	dec := c.evalElasticExpandGateLocked(ls, swSt, c.clk.NowUTC())
	c.mu.Unlock()
	return dec
}

// clearElasticExpandGraceLocked stops any pending grace timer and clears timer
// state so Close, cancellation, and timer/periodic takeovers share one invariant:
// while !c.closed.Load(), expandGracePending == true iff expandGraceTimer is a
// live un-fired timer for expandGraceGen toward expandGraceDeadline.
// Caller MUST hold c.mu.
func clearElasticExpandGraceLocked(st *swarmTurnLoopState) {
	if st == nil {
		return
	}
	if st.expandGraceTimer != nil {
		st.expandGraceTimer.Stop()
		st.expandGraceTimer = nil
	}
	st.expandGracePending = false
	st.expandGraceTimerDue = time.Time{}
	st.expandGraceLastEarlyUTC = time.Time{}
	st.expandGraceEarlyStreak = 0
	st.expandGraceGen++
}

// armElasticExpandGraceTimerLocked replaces any existing grace timer with a new
// generation-tagged AfterFunc firing after at least minElasticExpandGraceRearm.
// Caller MUST hold c.mu and have verified !c.closed.Load().
func (c *TurnLoopController) armElasticExpandGraceTimerLocked(swarmID string, st *swarmTurnLoopState, delay time.Duration, deadline time.Time) {
	if st.expandGraceTimer != nil {
		st.expandGraceTimer.Stop()
		st.expandGraceTimer = nil
	}
	if delay < minElasticExpandGraceRearm {
		delay = minElasticExpandGraceRearm
	}
	st.expandGraceGen++
	gen := st.expandGraceGen
	st.expandGraceDeadline = deadline
	st.expandGracePending = true
	st.expandGraceTimerDue = time.Now().Add(delay)
	st.expandGraceTimer = time.AfterFunc(delay, func() {
		c.onElasticExpandGraceTimer(swarmID, gen)
	})
}

func (c *TurnLoopController) scheduleElasticExpandGraceTimer(swarmID string, remaining time.Duration, deadline time.Time) {
	if c == nil || c.closed.Load() || remaining <= 0 || strings.TrimSpace(swarmID) == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed.Load() {
		return
	}
	st := c.ensureSwarmStateLocked(swarmID)
	delay := max(remaining, minElasticExpandGraceRearm)
	due := time.Now().Add(delay)
	if st.expandGracePending && st.expandGraceTimer != nil &&
		!deadline.Before(st.expandGraceDeadline) &&
		deadline.Sub(st.expandGraceDeadline) < 10*time.Millisecond &&
		!due.Before(st.expandGraceTimerDue.Add(-10*time.Millisecond)) {
		return
	}
	st.expandGraceEarlyStreak = 0
	st.expandGraceLastEarlyUTC = time.Time{}
	c.armElasticExpandGraceTimerLocked(swarmID, st, delay, deadline)
}

func (c *TurnLoopController) cancelElasticExpandGraceTimer(swarmID string) {
	if c == nil || strings.TrimSpace(swarmID) == "" {
		return
	}
	c.mu.Lock()
	if st, ok := c.swarms[swarmID]; ok {
		clearElasticExpandGraceLocked(st)
	}
	c.mu.Unlock()
}

func (c *TurnLoopController) onElasticExpandGraceTimer(swarmID string, gen uint64) {
	if c == nil || c.closed.Load() {
		return
	}
	c.mu.Lock()
	if c.closed.Load() {
		c.mu.Unlock()
		return
	}
	st, ok := c.swarms[swarmID]
	if !ok || st == nil || st.expandGraceGen != gen || !st.expandGracePending {
		c.mu.Unlock()
		return
	}
	// Stop and clear the triggering/spent timer immediately so it can never be
	// mistaken for a live timer by scheduleElasticExpandGraceTimer.
	if st.expandGraceTimer != nil {
		st.expandGraceTimer.Stop()
		st.expandGraceTimer = nil
	}
	nowUTC := c.clk.NowUTC()
	if nowUTC.Before(st.expandGraceDeadline) {
		rem := st.expandGraceDeadline.Sub(nowUTC)
		minDelay := minElasticExpandGraceRearm
		if !st.expandGraceLastEarlyUTC.IsZero() && !nowUTC.After(st.expandGraceLastEarlyUTC) {
			st.expandGraceEarlyStreak++
			shift := min(st.expandGraceEarlyStreak, 4)
			minDelay = min(minElasticExpandGraceRearm<<shift, maxElasticExpandGraceRearmBackoff)
		} else {
			st.expandGraceEarlyStreak = 0
		}
		st.expandGraceLastEarlyUTC = nowUTC
		c.armElasticExpandGraceTimerLocked(swarmID, st, max(rem, minDelay), st.expandGraceDeadline)
		c.mu.Unlock()
		return
	}
	clearElasticExpandGraceLocked(st)
	c.graceWG.Add(1)
	c.mu.Unlock()
	defer c.graceWG.Done()
	c.fireElasticExpandGraceWake(swarmID)
}

func (c *TurnLoopController) fireElasticExpandGraceWake(swarmID string) {
	if c == nil || c.closed.Load() || c.svc == nil || (c.mgr != nil && c.mgr.closing.Load()) {
		return
	}
	if c.isActuating(swarmID) {
		// Grace deadline already elapsed; preserve current UTC as deadline so a
		// paused fake clock does not defer the retry indefinitely.
		c.scheduleElasticExpandGraceTimer(swarmID, minElasticExpandGraceRearm, c.clk.NowUTC())
		return
	}
	parentCtx := c.graceCtx
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	ctx, cancel := context.WithTimeout(parentCtx, defaultTurnLoopHookTimeout)
	defer cancel()
	_, _ = c.TriggerBetweenTurnEvent(ctx, swarmID, contract.PhaseDemandChange, "", 0, []contract.EvidenceRef{
		{Kind: "expand_grace_elapsed", RefID: redactedSwarmTag(swarmID)},
	})
}

func (c *TurnLoopController) autoDispatchEnabled(swarmID string) bool {
	if c == nil || c.mgr == nil || strings.TrimSpace(swarmID) == "" {
		return false
	}
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return false
	}
	if err := c.mgr.lockHydrated(ls); err != nil {
		return false
	}
	defer ls.mu.Unlock()
	return ls.aggregate.AutoDispatch()
}

func (c *TurnLoopController) execStartVerification(
	ctx context.Context,
	swarmID, coordConv, decisionID string,
	action contract.Action,
	plan actionExecPlan,
) (contract.ActionResult, error) {
	reqTasks := plan.ReviewTasks
	if len(reqTasks) == 0 {
		reqTasks = action.Params.ReviewTaskNames
	}
	reviewTasks := c.collectPendingReviewTasks(swarmID, reqTasks)
	if len(reviewTasks) == 0 {
		return contract.ActionResult{
			Status:     contract.ApplyApplied,
			Reason:     contract.ReasonNoChange,
			ReceiptRef: "verify:none-pending",
			RecordedAt: c.clk.NowUTC(),
		}, nil
	}

	// Wake each task's assigned witnesses. The planner's reviewer slot budget
	// (spawn + reuse) caps the number of DISTINCT verifiers woken; 0 = no cap.
	maxTotal := action.Params.SpawnBatchCount + action.Params.ReuseIdleCount
	woken, _, rejections, err := c.wakeIdleReviewersForTasks(swarmID, reviewTasks, maxTotal)
	if err != nil {
		return contract.ActionResult{
			Status:     contract.ApplyRejected,
			Reason:     reasonForManagerActionErr(err),
			RecordedAt: c.clk.NowUTC(),
		}, nil
	}

	// Never spawn fresh verifiers here: a reported task's RequiredWitnesses are
	// fixed at claim time and WitnessReview rejects everyone else, so a newly
	// spawned verifier could not review it. Replacing a killed or stalled
	// assigned witness is the healer's SwapStalledWitness responsibility.
	if woken == 0 {
		return contract.ActionResult{
			Status:             contract.ApplyApplied,
			Reason:             contract.ReasonNoChange,
			ReceiptRef:         "verify:woken=0,spawned=0",
			ActualClaimedCount: contract.ClaimCountPtr(0),
			ZeroClaimNoOp:      true,
			RejectionReasons:   rejections,
			RecordedAt:         c.clk.NowUTC(),
		}, nil
	}

	wfRev := c.bumpWorkforceRev(swarmID)
	return contract.ActionResult{
		Status:                contract.ApplyApplied,
		Reason:                contract.ReasonOK,
		ReceiptRef:            fmt.Sprintf("verify:woken=%d,spawned=0", woken),
		ActualClaimedCount:    contract.ClaimCountPtr(woken),
		RejectionReasons:      rejections,
		ResultingWorkforceRev: wfRev,
		RecordedAt:            c.clk.NowUTC(),
	}, nil
}

func collectContractCandidatesLocked(ls *liveSwarm) (workingNames, idleNames []string) {
	busy := collectBusyWorkersLocked(ls)
	for name, mem := range ls.aggregate.Members() {
		if mem == nil || mem.State == MemberStateKilled || mem.Role == RoleCoordinator {
			continue
		}
		if mem.State == MemberStateWorking || busy[name] {
			workingNames = append(workingNames, name)
		} else if IsDispatchableWorkerRole(mem.Role) && mem.State == MemberStateWaiting && !mem.HasLeasedTask {
			idleNames = append(idleNames, name)
		}
	}
	slices.Sort(workingNames)
	slices.Sort(idleNames)
	return workingNames, idleNames
}

func pickExecHelperLocked(ls *liveSwarm, helperName string) *MemberRecord {
	var names []string
	for name, mem := range ls.aggregate.Members() {
		if mem == nil || mem.State == MemberStateKilled || mem.Transport != TransportExec {
			continue
		}
		if helperName == "" || mem.Agent == helperName || mem.Name == helperName {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil
	}
	slices.Sort(names)
	return cloneMember(ls.aggregate.Member(names[0]))
}

func (c *TurnLoopController) execContract(
	ctx context.Context,
	swarmID, coordConv string,
	action contract.Action,
	plan actionExecPlan,
) (contract.ActionResult, error) {
	target := max(0, action.Params.TargetSlots)
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonUnknownResult, RecordedAt: c.clk.NowUTC()}, nil
	}
	if err := c.mgr.lockHydrated(ls); err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonUnknownResult, RecordedAt: c.clk.NowUTC()}, nil
	}

	workingNames, idleNames := collectContractCandidatesLocked(ls)
	ls.mu.Unlock()

	// Mark excess active members as draining WITHOUT forced preemption (Revision 5 §5:231).
	drainList := plan.ContractDrainMembers
	if !plan.ContractTargetSet {
		excessActive := max(0, len(workingNames)-target)
		if excessActive > 0 {
			drainList = workingNames[len(workingNames)-excessActive:]
		}
	}
	liveWorking := make(map[string]bool, len(workingNames))
	for _, wn := range workingNames {
		liveWorking[wn] = true
	}
	c.mu.Lock()
	st := c.ensureSwarmStateLocked(swarmID)
	t := target
	st.desiredTarget = &t
	st.drainingMembers = make(map[string]bool, len(drainList))
	for _, wn := range drainList {
		if liveWorking[wn] {
			st.drainingMembers[wn] = true
		}
	}
	drainingCount := len(st.drainingMembers)
	st.lastContractTag = plan.ProposalTag
	c.mu.Unlock()

	// Safely retire strictly idle, unleased workers beyond target. When plan
	// pinned deterministic candidates, retire ONLY still-live idle members from
	// that list so mid-loop retry never retires extra workers.
	retireCandidates := idleNames
	retireLimit := max(0, (len(workingNames)+len(idleNames))-target)
	if plan.ContractTargetSet {
		liveIdle := make(map[string]bool, len(idleNames))
		for _, in := range idleNames {
			liveIdle[in] = true
		}
		retireCandidates = make([]string, 0, len(plan.ContractRetireMembers))
		for _, rn := range plan.ContractRetireMembers {
			if liveIdle[rn] {
				retireCandidates = append(retireCandidates, rn)
			}
		}
		retireLimit = len(retireCandidates)
	}
	retired := 0
	for i := 0; i < len(retireCandidates) && retired < retireLimit; i++ {
		if _, kErr := c.mgr.KillMember(ctx, swarmID, coordConv, retireCandidates[i], false); kErr == nil {
			retired++
		}
	}

	demandRev := c.recordDemandTarget(ctx, swarmID, target, true)
	wfRev := c.bumpWorkforceRev(swarmID)
	return contract.ActionResult{
		Status:                contract.ApplyApplied,
		Reason:                contract.ReasonOK,
		ReceiptRef:            fmt.Sprintf("contract:target=%d,draining=%d,retired=%d", target, drainingCount, retired),
		ResultingWorkforceRev: wfRev,
		ResultingDemandRev:    demandRev,
		RecordedAt:            c.clk.NowUTC(),
	}, nil
}

func (c *TurnLoopController) execYield(swarmID string, _ contract.Action, plan actionExecPlan) (contract.ActionResult, error) {
	c.mu.Lock()
	st := c.ensureSwarmStateLocked(swarmID)
	st.yielded = true
	st.lastYieldTag = plan.ProposalTag
	wfRev := st.workforceRev
	c.mu.Unlock()
	return contract.ActionResult{
		Status:                contract.ApplyApplied,
		Reason:                contract.ReasonOK,
		ReceiptRef:            "yield:voluntary-skip-refill",
		ResultingWorkforceRev: wfRev,
		RecordedAt:            c.clk.NowUTC(),
	}, nil
}

func (c *TurnLoopController) execRetireMember(
	ctx context.Context,
	swarmID, coordConv string,
	action contract.Action,
) (contract.ActionResult, error) {
	target := normalizeMemberName(action.Subject.MemberName)
	if target == "" || target == RoleCoordinator {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonAuthorityExceeded, RecordedAt: c.clk.NowUTC()}, nil
	}
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonUnknownResult, RecordedAt: c.clk.NowUTC()}, nil
	}
	if err := c.mgr.lockHydrated(ls); err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonUnknownResult, RecordedAt: c.clk.NowUTC()}, nil
	}
	mem := ls.aggregate.Member(target)
	busy := collectBusyWorkersLocked(ls)
	hasPendingRev := false
	for _, t := range ls.aggregate.Tasks() {
		if t != nil && t.Status == TaskStatusReported && slices.Contains(t.RequiredWitnesses, target) &&
			!slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == target }) {
			hasPendingRev = true
			break
		}
	}
	ls.mu.Unlock()
	if mem == nil || mem.State == MemberStateKilled {
		return contract.ActionResult{Status: contract.ApplyApplied, Reason: contract.ReasonNoChange, ReceiptRef: "retire:already-gone", RecordedAt: c.clk.NowUTC()}, nil
	}
	if busy[target] || mem.HasLeasedTask || hasPendingRev {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonRequestConflict, RecordedAt: c.clk.NowUTC()}, nil
	}
	if _, err := c.mgr.KillMember(ctx, swarmID, coordConv, target, false); err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: reasonForManagerActionErr(err), RecordedAt: c.clk.NowUTC()}, nil
	}
	wfRev := c.bumpWorkforceRev(swarmID)
	return contract.ActionResult{
		Status:                contract.ApplyApplied,
		Reason:                contract.ReasonOK,
		ReceiptRef:            "retired:" + target,
		ResultingWorkforceRev: wfRev,
		RecordedAt:            c.clk.NowUTC(),
	}, nil
}

func pickEligibleExecHelperLocked(ls *liveSwarm, helperName string, task *TaskRecord) (*MemberRecord, bool) {
	var names []string
	sawDenied := false
	for name, mem := range ls.aggregate.Members() {
		if mem == nil || mem.State == MemberStateKilled || mem.Transport != TransportExec {
			continue
		}
		if helperName != "" && mem.Agent != helperName && mem.Name != helperName {
			continue
		}
		if !memberEligibilityLocked(ls, mem, task).Allowed {
			sawDenied = true
			continue
		}
		names = append(names, name)
	}
	if len(names) == 0 {
		return nil, sawDenied
	}
	slices.Sort(names)
	return cloneMember(ls.aggregate.Member(names[0])), false
}

func (c *TurnLoopController) execModelSwitch(
	ctx context.Context,
	swarmID, coordConv string,
	action contract.Action,
	plan actionExecPlan,
) (contract.ActionResult, error) {
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonUnknownResult, RecordedAt: c.clk.NowUTC()}, nil
	}
	c.mgr.refreshChildEligibilitySnapshot(ls)
	if err := c.mgr.lockHydrated(ls); err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonUnknownResult, RecordedAt: c.clk.NowUTC()}, nil
	}
	target := normalizeMemberName(plan.SwitchMember)
	if target == "" {
		target = normalizeMemberName(action.Subject.MemberName)
	}
	if target == "" {
		target = pickUnpinnedWorkerLocked(ls)
	}
	var mem *MemberRecord
	var activeTaskForTarget string
	if target != "" {
		mem = cloneMember(ls.aggregate.Member(target))
		for _, t := range ls.aggregate.Tasks() {
			if t != nil && t.Status == TaskStatusActive && t.Assignee == target {
				activeTaskForTarget = t.Name
				break
			}
		}
	}
	ls.mu.Unlock()

	if mem == nil || mem.State == MemberStateKilled {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonPinProtected, RecordedAt: c.clk.NowUTC()}, nil
	}
	if isMemberHardPinnedFromTaper(mem) {
		if action.Kind == contract.ActionEscalateModel && activeTaskForTarget != "" {
			_, _, _ = c.MaybeTriggerOnStallRacer(ctx, swarmID, coordConv, activeTaskForTarget, true, true, false)
		}
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonPinProtected, RecordedAt: c.clk.NowUTC()}, nil
	}

	modelQuery := normalizeModelSwitchQuery(action.Kind, action.Params.TargetModel)
	if strings.TrimSpace(plan.SwitchTarget) != "" {
		modelQuery = plan.SwitchTarget
	}
	if strings.TrimSpace(modelQuery) == "" {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonMissingEvidence, RecordedAt: c.clk.NowUTC()}, nil
	}
	checkSwitchEligibility := func(enum, label, req string) error {
		if lErr := c.mgr.lockHydrated(ls); lErr != nil {
			return lErr
		}
		defer ls.mu.Unlock()
		cur := ls.aggregate.Member(target)
		if cur == nil || cur.State == MemberStateKilled {
			return fmt.Errorf("member @%s not active", target)
		}
		cand := candidateMemberWithModel(cur, enum, label, req)
		base := *cur
		base.ModelFamily, base.ProviderFamily = cand.ModelFamily, cand.ProviderFamily
		for _, tn := range []string{activeTaskForTarget, ls.inFlightClaimByAssignee[target]} {
			if tn == "" {
				continue
			}
			if tk := ls.aggregate.Task(tn); tk != nil {
				if err := checkEligibility(memberEligibilityLocked(ls, &cand, tk), cur.Role); err != nil {
					return err
				}
			}
			if err := checkMemberModelGuideLocked(ls, &base, tn, enum, label, req); err != nil {
				return err
			}
		}
		if _, wErr := checkMemberRequiredWitnessesEligibilityLocked(ls, &cand, ""); wErr != nil {
			return wErr
		}
		return checkMemberModelGuideLocked(ls, &base, "", enum, label, req)
	}
	if gErr := checkSwitchEligibility(modelQuery, "", modelQuery); gErr != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: reasonForManagerActionErr(gErr), RecordedAt: c.clk.NowUTC()}, nil
	}

	updated, err := c.mgr.SwitchModel(ctx, swarmID, coordConv, target, modelQuery)
	if err != nil {
		if action.Kind == contract.ActionEscalateModel && activeTaskForTarget != "" {
			_, _, _ = c.MaybeTriggerOnStallRacer(ctx, swarmID, coordConv, activeTaskForTarget, true, true, false)
		}
		return contract.ActionResult{
			Status:     contract.ApplyRejected,
			Reason:     reasonForManagerActionErr(err),
			RecordedAt: c.clk.NowUTC(),
		}, nil
	}
	if updated != nil {
		c.mgr.refreshChildEligibilitySnapshot(ls)
		if gErr := checkSwitchEligibility(updated.ModelEnum, updated.ModelLabel, updated.ModelRequested); gErr != nil {
			if lErr := c.mgr.lockHydrated(ls); lErr == nil {
				if cur := ls.aggregate.Member(target); cur != nil {
					_, _ = ls.aggregate.RestoreMemberModelSnapshot(lifecycle.ObserveEnrollment(cur), mem)
					ls.dirtySet.MarkMember(target)
				}
				ls.mu.Unlock()
			}
			return contract.ActionResult{Status: contract.ApplyRejected, Reason: reasonForManagerActionErr(gErr), RecordedAt: c.clk.NowUTC()}, nil
		}
	}
	if action.Kind == contract.ActionEscalateModel && activeTaskForTarget != "" {
		_, _, _ = c.MaybeTriggerOnStallRacer(ctx, swarmID, coordConv, activeTaskForTarget, true, false, false)
	}
	// Preserve soft-pin / allow_spillover semantics if the member was NOT hard-pinned before taper.
	if action.Kind == contract.ActionTaperModel && updated != nil && !mem.ExplicitModelPin {
		if lErr := c.mgr.lockHydrated(ls); lErr == nil {
			if cur := ls.aggregate.Member(target); cur != nil {
				cur.ExplicitModelPin = false
				cur.AllowSpillover = mem.AllowSpillover
				ls.dirtySet.MarkMember(target)
			}
			ls.mu.Unlock()
		}
	}

	wfRev := c.bumpWorkforceRev(swarmID)
	return contract.ActionResult{
		Status:                contract.ApplyApplied,
		Reason:                contract.ReasonOK,
		ReceiptRef:            fmt.Sprintf("model:%s->%s", target, sanitizeTurnLoopToken(modelQuery, 24)),
		ResultingWorkforceRev: wfRev,
		RecordedAt:            c.clk.NowUTC(),
	}, nil
}

func (c *TurnLoopController) execInvokeHelper(swarmID, decisionID string, action contract.Action, plan actionExecPlan) (contract.ActionResult, error) {
	helperName := strings.TrimSpace(action.Params.HelperName)
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonUnknownResult, RecordedAt: c.clk.NowUTC()}, nil
	}
	c.mgr.refreshChildEligibilitySnapshot(ls)
	if err := c.mgr.lockHydrated(ls); err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonUnknownResult, RecordedAt: c.clk.NowUTC()}, nil
	}
	var taskRec *TaskRecord
	if tn := sanitizeName(action.Subject.TaskName); tn != "" {
		taskRec = ls.aggregate.Task(tn)
	}
	var targetMem *MemberRecord
	helperDenied := false
	if plan.HelperMember != "" {
		if mem := ls.aggregate.Member(plan.HelperMember); mem != nil && mem.State != MemberStateKilled && mem.Transport == TransportExec {
			if memberEligibilityLocked(ls, mem, taskRec).Allowed {
				targetMem = cloneMember(mem)
			} else {
				helperDenied = true
			}
		}
	}
	if targetMem == nil {
		var sawDenied bool
		targetMem, sawDenied = pickEligibleExecHelperLocked(ls, helperName, taskRec)
		helperDenied = helperDenied || sawDenied
	}
	boardSeq := ls.aggregate.BoardSeq()
	ls.mu.Unlock()

	if targetMem == nil {
		reason := contract.ReasonMissingEvidence
		if helperDenied {
			reason = contract.ReasonAuthorityExceeded
		}
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: reason, RecordedAt: c.clk.NowUTC()}, nil
	}
	wk := wakeRequest{
		swarmID:    swarmID,
		memberName: targetMem.Name,
		convID:     targetMem.ConversationID,
		modelEnum:  targetMem.ModelEnum,
		taskName:   action.Subject.TaskName,
		seq:        boardSeq,
		reason:     fmt.Sprintf("turnloop helper invocation (%s)", sanitizeTurnLoopToken(targetMem.Agent, 32)),
		urgent:     true,
		commitment: true,
	}
	if err := c.mgr.checkWakeEligibility(wk); err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: reasonForManagerActionErr(err), RecordedAt: c.clk.NowUTC()}, nil
	}
	c.markHelperInvoked(swarmID, decisionID, action.ActionID, targetMem.Name)
	if c.mgr.waker != nil {
		c.guardAndScheduleWake(context.Background(), wk)
	}
	return contract.ActionResult{
		Status:     contract.ApplyApplied,
		Reason:     contract.ReasonOK,
		ReceiptRef: "helper:" + targetMem.Name,
		RecordedAt: c.clk.NowUTC(),
	}, nil
}

func (c *TurnLoopController) execSplitTask(
	ctx context.Context,
	swarmID, coordConv, decisionID string,
	action contract.Action,
) (contract.ActionResult, error) {
	sp := action.Params.Split
	if sp == nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonMissingEvidence, RecordedAt: c.clk.NowUTC()}, nil
	}
	if err := sp.Validate(); err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: revision.ReasonCodeForError(err), RecordedAt: c.clk.NowUTC()}, nil
	}

	// Validate against live authoritative GraphState via Package D revision.Validator.
	liveState, err := c.ReadSwarmState(ctx, swarmID)
	if err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonUnknownResult, RecordedAt: c.clk.NowUTC()}, nil
	}
	val := revision.NewValidator(revision.ValidatorConfig{
		GraphProvider: func(id string) (*revision.GraphState, bool) {
			if id == swarmID && liveState.GraphState != nil {
				cp := liveState.GraphState.Clone()
				return &cp, true
			}
			return nil, false
		},
	})
	snapForVal := c.buildValidationSnapshot(swarmID, liveState)
	if err := val.ValidateSplit(snapForVal, *sp); err != nil {
		return contract.ActionResult{
			Status:     contract.ApplyRejected,
			Reason:     revision.ReasonCodeForError(err),
			RecordedAt: c.clk.NowUTC(),
		}, nil
	}

	// Read parent verification metadata so the split preserves all required checks & witnesses.
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonUnknownResult, RecordedAt: c.clk.NowUTC()}, nil
	}
	if err := c.mgr.lockHydrated(ls); err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonUnknownResult, RecordedAt: c.clk.NowUTC()}, nil
	}
	parent := cloneTask(ls.aggregate.Task(sp.ParentTaskName))
	ls.mu.Unlock()
	if parent == nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonStalePlanHead, RecordedAt: c.clk.NowUTC()}, nil
	}

	subtasks := make([]CreateTaskRequest, 0, len(sp.Children)+1)
	joinDeps := make([]PendingTaskDep, 0, len(sp.Children))
	for _, ch := range sp.Children {
		subtasks = append(subtasks, CreateTaskRequest{
			Name:               ch.ChildTaskName,
			Purpose:            fmt.Sprintf("Split shard of %s (input %s)", sp.ParentTaskName, shortStr(ch.InputPinDigest, 12)),
			AcceptanceCriteria: ch.AcceptanceCriteria,
			OwnedPaths:         slices.Clone(ch.WritePaths),
			ReadOnly:           len(ch.WritePaths) == 0 && parent.ReadOnly,
			Outputs:            []string{ch.IsolatedOutputSlot},
			Witnesses:          slices.Clone(parent.RequiredWitnesses),
			DissentPolicy:      parent.DissentPolicy,
			CostTier:           parent.CostTier,
		})
		joinDeps = append(joinDeps, PendingTaskDep{
			Input:    ch.ChildTaskName,
			TaskName: ch.ChildTaskName,
			Slot:     ch.IsolatedOutputSlot,
		})
	}
	subtasks = append(subtasks, CreateTaskRequest{
		Name:                 sp.JoinTaskName,
		Purpose:              fmt.Sprintf("Join and verify split shards of %s (owner %s)", sp.ParentTaskName, sp.JoinOwner),
		AcceptanceCriteria:   parent.AcceptanceCriteria,
		ReproductionSHA256:   parent.ReproductionSHA256,
		AggregationSHA256:    parent.AggregationSHA256,
		CounterexampleSHA256: parent.CounterexampleSHA256,
		ReadOnly:             true,
		Outputs:              slices.Clone(parent.Outputs),
		DependsOn:            joinDeps,
		Witnesses:            slices.Clone(parent.RequiredWitnesses),
		DissentPolicy:        parent.DissentPolicy,
		CostTier:             parent.CostTier,
	})

	rewire := true
	splitReq := SplitTaskRequest{
		SwarmID:          swarmID,
		CallerConvID:     coordConv,
		TaskName:         sp.ParentTaskName,
		Subtasks:         subtasks,
		RewireDownstream: &rewire,
		RewireTo:         []string{sp.JoinTaskName},
		Reason:           fmt.Sprintf("validated native turn-loop split (%s)", sanitizeTurnLoopToken(decisionID, 24)),
	}

	// Dry-run validation inside surgeryTx before mutating GoalStore.
	if _, prevErr := c.mgr.PreviewSplitTask(splitReq); prevErr != nil {
		return contract.ActionResult{
			Status:     contract.ApplyRejected,
			Reason:     reasonForManagerActionErr(prevErr),
			RecordedAt: c.clk.NowUTC(),
		}, nil
	}

	if _, splitErr := c.mgr.SplitTask(splitReq); splitErr != nil {
		return contract.ActionResult{
			Status:     contract.ApplyRejected,
			Reason:     reasonForManagerActionErr(splitErr),
			RecordedAt: c.clk.NowUTC(),
		}, nil
	}

	// Clear applied candidate split from controller cache so it is never re-proposed.
	c.removeAppliedCandidateSplit(swarmID, sp.ParentTaskName)

	newHead := ""
	if lErr := c.mgr.lockHydrated(ls); lErr == nil {
		newHead = ls.aggregate.NexumPlanHead()
		ls.mu.Unlock()
	}
	wfRev := c.bumpWorkforceRev(swarmID)
	return contract.ActionResult{
		Status:                contract.ApplyApplied,
		Reason:                contract.ReasonOK,
		ReceiptRef:            "split:" + sp.ParentTaskName,
		ResultingPlanHead:     newHead,
		ResultingWorkforceRev: wfRev,
		RecordedAt:            c.clk.NowUTC(),
	}, nil
}

func (c *TurnLoopController) execSafeGraphConsolidation(
	ctx context.Context,
	swarmID, coordConv string,
	action contract.Action,
	plan actionExecPlan,
) (contract.ActionResult, error) {
	if action.Params.Merge == nil {
		return contract.ActionResult{
			Status:     contract.ApplyApplied,
			Reason:     contract.ReasonNoChange,
			ReceiptRef: "consolidate:noop",
			RecordedAt: c.clk.NowUTC(),
		}, nil
	}
	mg := action.Params.Merge
	if err := mg.Validate(); err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: revision.ReasonCodeForError(err), RecordedAt: c.clk.NowUTC()}, nil
	}
	// Validate against live GraphState via revision.Validator.
	liveState, err := c.ReadSwarmState(ctx, swarmID)
	if err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: contract.ReasonUnknownResult, RecordedAt: c.clk.NowUTC()}, nil
	}
	val := revision.NewValidator(revision.ValidatorConfig{
		GraphProvider: func(id string) (*revision.GraphState, bool) {
			if id == swarmID && liveState.GraphState != nil {
				cp := liveState.GraphState.Clone()
				return &cp, true
			}
			return nil, false
		},
	})
	snapForVal := c.buildValidationSnapshot(swarmID, liveState)
	if err := val.ValidateMerge(snapForVal, *mg); err != nil {
		return contract.ActionResult{Status: contract.ApplyRejected, Reason: revision.ReasonCodeForError(err), RecordedAt: c.clk.NowUTC()}, nil
	}
	// Consolidate strictly via proposal on the board so independent review checks remain intact.
	// Stamp proposal_tag so post-visibility crash recovery reconciles without duplicate notices.
	meta := map[string]string{
		"action_id": action.ActionID,
		"merged":    sanitizeTurnLoopToken(mg.MergedTaskName, 32),
	}
	if plan.ProposalTag != "" {
		meta["proposal_tag"] = plan.ProposalTag
	}
	_ = c.appendRedactedBoardNotice(swarmID, "turnloop_consolidation_proposal", fmt.Sprintf("Validated merge proposal %s covering %d tasks (checks and provenance preserved).", sanitizeTurnLoopToken(mg.MergedTaskName, 32), len(mg.SourceTaskNames)), meta)
	return contract.ActionResult{
		Status:     contract.ApplyApplied,
		Reason:     contract.ReasonOK,
		ReceiptRef: "merge-proposal:" + sanitizeTurnLoopToken(mg.MergedTaskName, 32),
		RecordedAt: c.clk.NowUTC(),
	}, nil
}

func (c *TurnLoopController) executeProposalOnlyAction(
	ctx context.Context,
	swarmID, decisionID string,
	action contract.Action,
) (contract.ActionResult, error) {
	tag := "prop-" + shortSHA256Hex(decisionID, action.ActionID)[:8]
	plan := actionExecPlan{ProposalTag: tag}
	nowUTC := c.clk.NowUTC()
	if err := c.ledger.RecordInFlight(ctx, swarmID, decisionID, action, plan, nowUTC); err != nil {
		return contract.ActionResult{}, err
	}
	faults := c.currentFaults()
	if faults != nil && faults.BeforeActuatorCommit != nil {
		if fErr := faults.BeforeActuatorCommit(ctx, swarmID, decisionID, action); fErr != nil {
			// Advance the evaluation fence strictly on pre-visibility failure so a
			// subsequent retry turn never coalesces onto the failed DecisionID.
			c.bumpWorkforceRev(swarmID)
			return contract.ActionResult{}, fmt.Errorf("%w: pre-visibility: %v", ErrTurnLoopFaultInjected, fErr)
		}
	}

	leave := c.enterActuation(swarmID)
	text := fmt.Sprintf("Turn-loop proposal [%s]: %s (%s). Requires authorized coordinator action; no automatic state mutation applied.", tag, action.Kind, action.Reason)
	_ = c.appendRedactedBoardNotice(swarmID, "turnloop_proposal", text, map[string]string{
		"proposal_tag": tag,
		"action_kind":  string(action.Kind),
		"decision_id":  sanitizeTurnLoopToken(decisionID, 48),
	})
	leave()

	res := contract.ActionResult{
		DecisionID: decisionID,
		ActionID:   action.ActionID,
		Status:     contract.ApplyApplied,
		Reason:     contract.ReasonOK,
		ReceiptRef: "proposal:" + tag,
		RecordedAt: c.clk.NowUTC(),
	}
	if faults != nil && faults.AfterActuatorVisibleBeforeLedger != nil {
		if fErr := faults.AfterActuatorVisibleBeforeLedger(ctx, swarmID, decisionID, action, res); fErr != nil {
			return contract.ActionResult{}, fmt.Errorf("%w: post-visibility-pre-ledger: %v", ErrTurnLoopFaultInjected, fErr)
		}
	}
	if err := c.ledger.SealResult(ctx, swarmID, decisionID, action.Kind, res, c.clk.NowUTC()); err != nil {
		return contract.ActionResult{}, err
	}
	if faults != nil && faults.AfterLedgerBeforeReturn != nil {
		if fErr := faults.AfterLedgerBeforeReturn(ctx, swarmID, decisionID, action, res); fErr != nil {
			return contract.ActionResult{}, fmt.Errorf("%w: post-ledger-lost-reply: %v", ErrTurnLoopFaultInjected, fErr)
		}
	}
	return res, nil
}

// reconcileInFlightAction inspects liveSwarm state against an interrupted
// in_flight actionExecPlan to determine deterministically whether the mutation
// crossed the Manager visibility point before interruption.
func (c *TurnLoopController) reconcileInFlightAction(_ context.Context, row ledgerRow) (contract.ActionResult, bool, error) {
	ls, err := c.mgr.getLive(row.SwarmID)
	if err != nil {
		return contract.ActionResult{}, false, err
	}
	if err := c.mgr.lockHydrated(ls); err != nil {
		return contract.ActionResult{}, false, err
	}
	defer ls.mu.Unlock()

	plan := row.Plan
	now := c.clk.NowUTC()

	switch row.ActionKind {
	case contract.ActionExpand, contract.ActionStartVerification:
		present := 0
		for _, name := range plan.SpawnNames {
			if mem := ls.aggregate.Member(name); mem != nil && mem.State != MemberStateKilled {
				present++
			}
		}
		// SpawnMemberBatch names a single clamped spawn SpawnBaseName (without "-1"),
		// even when prepareActionPlan pre-planned SpawnNames for SpawnBatchCount >= 2.
		if present == 0 && plan.SpawnBaseName != "" && !slices.Contains(plan.SpawnNames, plan.SpawnBaseName) {
			if mem := ls.aggregate.Member(plan.SpawnBaseName); mem != nil && mem.State != MemberStateKilled {
				present++
			}
		}
		if present > 0 {
			return contract.ActionResult{
				DecisionID:         row.DecisionID,
				ActionID:           row.ActionID,
				Status:             contract.ApplyApplied,
				Reason:             contract.ReasonOK,
				ReceiptRef:         fmt.Sprintf("reconciled-spawn:%d", present),
				PendingLaunchCount: present,
				RecordedAt:         now,
			}, true, nil
		}
		// Check if planned tasks were already claimed via idle worker reuse (even when
		// SpawnNames were pre-planned before idle reuse clamped spawnCap to 0).
		if len(plan.ClaimTasks) > 0 {
			claimed := 0
			for _, tn := range plan.ClaimTasks {
				if tk := ls.aggregate.Task(tn); tk != nil && tk.Status != TaskStatusUnclaimed {
					claimed++
				}
			}
			if claimed > 0 {
				return contract.ActionResult{
					DecisionID: row.DecisionID,
					ActionID:   row.ActionID,
					Status:     contract.ApplyApplied,
					Reason:     contract.ReasonOK,
					ReceiptRef: fmt.Sprintf("reconciled-reuse:%d", claimed),
					RecordedAt: now,
				}, true, nil
			}
		}
		if res, ok := c.reconcileReviewDispatchLocked(ls, row, now); ok {
			return res, true, nil
		}
		return contract.ActionResult{}, false, nil

	case contract.ActionSplitTask:
		if plan.SplitParent != "" {
			if parent := ls.aggregate.Task(plan.SplitParent); parent != nil && parent.Status == TaskStatusSuperseded {
				return contract.ActionResult{
					DecisionID:        row.DecisionID,
					ActionID:          row.ActionID,
					Status:            contract.ApplyApplied,
					Reason:            contract.ReasonOK,
					ReceiptRef:        "reconciled-split:" + plan.SplitParent,
					ResultingPlanHead: ls.aggregate.NexumPlanHead(),
					RecordedAt:        now,
				}, true, nil
			}
		}
		return contract.ActionResult{}, false, nil

	case contract.ActionRetireMember:
		if plan.RetireMember != "" {
			if mem := ls.aggregate.Member(plan.RetireMember); mem == nil || mem.State == MemberStateKilled {
				return contract.ActionResult{
					DecisionID: row.DecisionID,
					ActionID:   row.ActionID,
					Status:     contract.ApplyApplied,
					Reason:     contract.ReasonOK,
					ReceiptRef: "reconciled-retire:" + plan.RetireMember,
					RecordedAt: now,
				}, true, nil
			}
		}
		return contract.ActionResult{}, false, nil

	case contract.ActionProposeSettlement, contract.ActionEmitProposal:
		if plan.ProposalTag != "" {
			for i := len(ls.boardCache) - 1; i >= 0; i-- {
				if ls.boardCache[i].Meta["proposal_tag"] == plan.ProposalTag {
					return contract.ActionResult{
						DecisionID: row.DecisionID,
						ActionID:   row.ActionID,
						Status:     contract.ApplyApplied,
						Reason:     contract.ReasonOK,
						ReceiptRef: "reconciled-proposal:" + plan.ProposalTag,
						RecordedAt: now,
					}, true, nil
				}
			}
		}
		return contract.ActionResult{}, false, nil

	case contract.ActionMergeTasks, contract.ActionConsolidate, contract.ActionReorderTasks:
		if plan.ProposalTag != "" {
			for i := len(ls.boardCache) - 1; i >= 0; i-- {
				if ls.boardCache[i].Meta["proposal_tag"] == plan.ProposalTag {
					return contract.ActionResult{
						DecisionID: row.DecisionID,
						ActionID:   row.ActionID,
						Status:     contract.ApplyApplied,
						Reason:     contract.ReasonOK,
						ReceiptRef: "reconciled-merge-proposal:" + plan.ProposalTag,
						RecordedAt: now,
					}, true, nil
				}
			}
		}
		return contract.ActionResult{}, false, nil

	case contract.ActionInvokeHelper:
		if helperName, ok := c.helperInvoked(row.SwarmID, row.DecisionID, row.ActionID); ok {
			return contract.ActionResult{
				DecisionID: row.DecisionID,
				ActionID:   row.ActionID,
				Status:     contract.ApplyApplied,
				Reason:     contract.ReasonOK,
				ReceiptRef: "reconciled-helper:" + helperName,
				RecordedAt: now,
			}, true, nil
		}
		return contract.ActionResult{}, false, nil

	case contract.ActionContract:
		retiredCount := 0
		for _, rn := range plan.ContractRetireMembers {
			if mem := ls.aggregate.Member(rn); mem == nil || mem.State == MemberStateKilled {
				retiredCount++
			}
		}
		allPlannedRetired := len(plan.ContractRetireMembers) > 0 && retiredCount == len(plan.ContractRetireMembers)
		inMemApplied := c.contractApplied(row.SwarmID, plan)
		if allPlannedRetired || inMemApplied {
			// On post-restart recovery where planned idle retirements already crossed
			// the Manager visibility boundary before ledger seal, restore desiredTarget
			// and live draining members so subsequent snapshots converge cleanly.
			drainingCount := 0
			if plan.ContractTargetSet {
				c.mu.Lock()
				st := c.ensureSwarmStateLocked(row.SwarmID)
				if !inMemApplied {
					t := plan.TargetSlots
					st.desiredTarget = &t
					st.drainingMembers = make(map[string]bool, len(plan.ContractDrainMembers))
					for _, dm := range plan.ContractDrainMembers {
						if mem := ls.aggregate.Member(dm); mem != nil && mem.State != MemberStateKilled {
							st.drainingMembers[dm] = true
						}
					}
					st.lastContractTag = plan.ProposalTag
				}
				drainingCount = len(st.drainingMembers)
				c.mu.Unlock()
			}
			prefix := "reconciled-contract"
			if !inMemApplied {
				prefix = "reconciled-contract-restored"
			}
			return contract.ActionResult{
				DecisionID: row.DecisionID,
				ActionID:   row.ActionID,
				Status:     contract.ApplyApplied,
				Reason:     contract.ReasonOK,
				ReceiptRef: fmt.Sprintf("%s:target=%d,draining=%d,retired=%d", prefix, plan.TargetSlots, drainingCount, retiredCount),
				RecordedAt: now,
			}, true, nil
		}
		return contract.ActionResult{}, false, nil

	case contract.ActionYield:
		if c.yieldApplied(row.SwarmID, plan.ProposalTag) {
			return contract.ActionResult{
				DecisionID: row.DecisionID,
				ActionID:   row.ActionID,
				Status:     contract.ApplyApplied,
				Reason:     contract.ReasonOK,
				ReceiptRef: "reconciled-yield:" + plan.ProposalTag,
				RecordedAt: now,
			}, true, nil
		}
		return contract.ActionResult{}, false, nil

	case contract.ActionWakeMember, contract.ActionAssignMember:
		if len(plan.ClaimTasks) > 0 {
			claimed := 0
			for _, tn := range plan.ClaimTasks {
				if tk := ls.aggregate.Task(tn); tk != nil && tk.Status != TaskStatusUnclaimed {
					claimed++
				}
			}
			if claimed > 0 {
				return contract.ActionResult{
					DecisionID:         row.DecisionID,
					ActionID:           row.ActionID,
					Status:             contract.ApplyApplied,
					Reason:             contract.ReasonOK,
					ReceiptRef:         fmt.Sprintf("reconciled-assign:%d", claimed),
					ActualClaimedCount: contract.ClaimCountPtr(claimed),
					RecordedAt:         now,
				}, true, nil
			}
		}
		if res, ok := c.reconcileReviewDispatchLocked(ls, row, now); ok {
			return res, true, nil
		}
		return contract.ActionResult{}, false, nil

	case contract.ActionTaperModel, contract.ActionEscalateModel:
		if plan.SwitchMember != "" && plan.SwitchTarget != "" {
			if mem := ls.aggregate.Member(plan.SwitchMember); mem != nil && mem.State != MemberStateKilled &&
				(strings.EqualFold(mem.ModelRequested, plan.SwitchTarget) ||
					strings.EqualFold(mem.ModelEnum, plan.SwitchTarget) ||
					strings.EqualFold(mem.ModelLabel, plan.SwitchTarget)) {
				return contract.ActionResult{
					DecisionID: row.DecisionID,
					ActionID:   row.ActionID,
					Status:     contract.ApplyApplied,
					Reason:     contract.ReasonOK,
					ReceiptRef: fmt.Sprintf("reconciled-model:%s->%s", plan.SwitchMember, sanitizeTurnLoopToken(plan.SwitchTarget, 24)),
					RecordedAt: now,
				}, true, nil
			}
		}
		return contract.ActionResult{}, false, nil

	default:
		return contract.ActionResult{}, false, nil
	}
}

// reconcileReviewDispatchLocked reports a wake-only review action as already
// visible when every planned review task either left the reported state or
// has all of its live still-missing assigned witnesses recorded as dispatched
// by this controller. Dispatch records are process-local, so after a restart
// the action is re-executed and re-delivers an idempotent review wake.
// Caller holds ls.mu.
func (c *TurnLoopController) reconcileReviewDispatchLocked(ls *liveSwarm, row ledgerRow, now time.Time) (contract.ActionResult, bool) {
	if len(row.Plan.ReviewTasks) == 0 {
		return contract.ActionResult{}, false
	}
	covered := 0
	seen := make(map[string]bool, len(row.Plan.ReviewTasks))
	for _, tn := range row.Plan.ReviewTasks {
		if seen[tn] {
			continue
		}
		seen[tn] = true
		tk := ls.aggregate.Task(tn)
		if tk == nil || tk.Status != TaskStatusReported {
			covered++
			continue
		}
		liveAssigned := 0
		for _, wn := range tk.RequiredWitnesses {
			if wn == tk.Assignee || slices.ContainsFunc(tk.Reviews, func(r ReviewRecord) bool { return r.Witness == wn }) {
				continue
			}
			wm := ls.aggregate.Member(wn)
			if wm == nil || wm.State == MemberStateKilled {
				continue
			}
			liveAssigned++
			if !c.reviewWitnessDispatched(row.SwarmID, tk.Name, tk.Generation, wn) {
				return contract.ActionResult{}, false
			}
		}
		if liveAssigned > 0 {
			covered++
		}
	}
	if covered == 0 {
		return contract.ActionResult{}, false
	}
	return contract.ActionResult{
		DecisionID: row.DecisionID,
		ActionID:   row.ActionID,
		Status:     contract.ApplyApplied,
		Reason:     contract.ReasonOK,
		ReceiptRef: fmt.Sprintf("reconciled-review-dispatch:%d", covered),
		RecordedAt: now,
	}, true
}

// --- Helper methods for real Manager dispatch & state updates ---

func (c *TurnLoopController) filterAssignableReadyTasks(swarmID string, requested []string) []string {
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return nil
	}
	targetHasFuse := c.mgr.TargetHostHasFuseOverlayFS(context.Background(), "", "")
	if err := c.mgr.lockHydrated(ls); err != nil {
		return nil
	}
	defer ls.mu.Unlock()

	candidates := requested
	if len(candidates) == 0 {
		candidates = ls.aggregate.TaskOrder()
	}
	seen := make(map[string]bool, len(candidates))
	var out []string
	for _, tn := range candidates {
		if seen[tn] {
			continue
		}
		seen[tn] = true
		tk := ls.aggregate.Task(tn)
		if tk == nil || tk.Status != TaskStatusUnclaimed || !tk.PlanRegistered || ls.aggregate.TaskOperationToken(tn) != 0 {
			continue
		}
		if !ls.taskDepsAndGatesReadyLocked(tk) {
			continue
		}
		if c.guidedReviewLacksVerifiersLocked(ls, tk) {
			continue
		}
		wsMode := WorkspaceInherit
		if dec := c.mgr.ResolveTaskWorkspaceModeLocked(ls, tk, RoleWorker, targetHasFuse); dec.Mode != "" {
			wsMode = dec.Mode
		}
		if len(tk.OwnedPaths) > 0 && c.mgr.findOwnedPathConflictLocked(ls, tk, wsMode) != nil {
			continue
		}
		out = append(out, tn)
	}
	return out
}

// guidedReviewLacksVerifiersLocked reports whether guided_review=true will
// deterministically reject claiming t because no (or too few) live independent
// verifiers are enrolled yet. Keeping such tasks out of ReadyTasks and
// execExpand prevents TurnLoop from spawning duplicate @tlw-* worker waves that
// immediately hit coordinator_fallback_blocked.
func (c *TurnLoopController) guidedReviewLacksVerifiersLocked(ls *liveSwarm, t *TaskRecord) bool {
	if ls == nil || t == nil || !guidedReviewEnabledForSwarm(ls) {
		return false
	}
	if ls.depth > 0 {
		return false
	}
	wantCount := max(1, ls.aggregate.DefaultWitnessCount())
	if len(t.RequiredWitnesses) >= wantCount {
		livePinned := 0
		for _, wn := range t.RequiredWitnesses {
			if m := ls.aggregate.Member(wn); m != nil && m.State != MemberStateKilled && m.Role == RoleVerifier {
				livePinned++
			}
		}
		if livePinned >= wantCount {
			return false
		}
	}
	liveVerifiers := 0
	for _, m := range ls.aggregate.Members() {
		if m != nil && m.State != MemberStateKilled && m.Role == RoleVerifier {
			liveVerifiers++
		}
	}
	return liveVerifiers < wantCount
}

const maxActionPairRejections = 32

func (c *TurnLoopController) assignTasksToIdleWorkers(
	ctx context.Context,
	swarmID, coordConv string,
	taskNames []string,
	maxAssign int,
) (int, bool, []contract.PairRejection, error) {
	eligs, err := c.ProbeWakeEligibility(ctx, swarmID, taskNames)
	if err != nil {
		return 0, false, nil, err
	}
	if len(eligs) == 0 {
		return 0, false, nil, nil
	}

	var (
		claimed      int
		raceWonCount int
		rejections   []contract.PairRejection
	)
	appendRej := func(pr contract.PairRejection) {
		if len(rejections) >= maxActionPairRejections {
			return
		}
		if pr.Validate() == nil {
			rejections = append(rejections, pr)
		}
	}

	usedWorkers := make(map[string]bool)
	for _, ce := range eligs {
		if maxAssign > 0 && claimed >= maxAssign {
			break
		}
		if ce.RaceWonElsewhere {
			raceWonCount++
			for _, pr := range ce.RejectedPairs {
				appendRej(pr)
			}
			continue
		}
		for _, pr := range ce.RejectedPairs {
			appendRej(pr)
		}
		if len(ce.EligibleWorkers) == 0 {
			continue
		}

		taskClaimed := false
		triedAny := false
		for _, workerName := range ce.EligibleWorkers {
			if usedWorkers[workerName] {
				continue
			}
			guardRes := c.mgr.GuardMemberTurn(ctx, swarmID, workerName, ce.TaskName, WithGuardModelsExplicit(c.mgr.recoveryModelsSnapshot()))
			if guardRes.Action != QuotaGuardActionKeep && guardRes.Action != QuotaGuardActionSwitchPool {
				reason := contract.EligibilityRejectQuotaBlocked
				if guardRes.BlockedByStrictPin {
					reason = contract.EligibilityRejectPinProtected
				}
				appendRej(contract.PairRejection{
					TaskName:   ce.TaskName,
					MemberName: workerName,
					Reason:     reason,
					Detail:     nonEmpty(guardRes.Reason, "pre-turn quota guard blocked"),
				})
				continue
			}
			triedAny = true
			_, claimErr := c.mgr.ClaimTask(ClaimTaskRequest{
				SwarmID:      swarmID,
				CallerConvID: coordConv,
				TaskName:     ce.TaskName,
				Assignee:     workerName,
			})
			if claimErr == nil {
				claimed++
				usedWorkers[workerName] = true
				taskClaimed = true
				break
			}
			reason, detail := classifyClaimRejectionErr(claimErr)
			appendRej(contract.PairRejection{
				TaskName:   ce.TaskName,
				MemberName: workerName,
				Reason:     reason,
				Detail:     detail,
			})
			if reason == contract.EligibilityRejectRaceWonElsewhere {
				raceWonCount++
				break
			}
		}
		if !taskClaimed && !triedAny {
			appendRej(contract.PairRejection{
				TaskName: ce.TaskName,
				Reason:   contract.EligibilityRejectNoIdleWorker,
				Detail:   "eligible idle workers exhausted",
			})
		}
	}

	return claimed, raceWonCount > 0, rejections, nil
}

func classifyClaimRejectionErr(err error) (contract.EligibilityRejectionReason, string) {
	if err == nil {
		return contract.EligibilityRejectUnknown, "unknown claim failure"
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "already holds active task lease"), strings.Contains(msg, "already has an in-flight claim"):
		return contract.EligibilityRejectNoIdleWorker, "worker busy with active lease"
	case strings.Contains(msg, "terminal status"), strings.Contains(msg, "not found"),
		strings.Contains(msg, "operation in flight"), strings.Contains(msg, "already claimed"),
		strings.Contains(msg, "is not unclaimed"):
		return contract.EligibilityRejectRaceWonElsewhere, "task claim race won elsewhere"
	case strings.Contains(msg, "requires agent"):
		return contract.EligibilityRejectAgentMismatch, "worker agent mismatch"
	case strings.Contains(msg, "capability_tags"), strings.Contains(msg, "model guide"), strings.Contains(msg, "obligation"):
		return contract.EligibilityRejectCapabilityMismatch, "worker capability mismatch"
	case strings.Contains(msg, "prefix"):
		return contract.EligibilityRejectPrefixMismatch, "worker prefix mismatch"
	case strings.Contains(msg, "path"), strings.Contains(msg, "conflict"), strings.Contains(msg, "overlap"), strings.Contains(msg, "envelope"):
		return contract.EligibilityRejectPathConflict, "owned path conflict"
	case strings.Contains(msg, "pin"):
		return contract.EligibilityRejectPinProtected, "worker model pin protected"
	case strings.Contains(msg, "budget"), strings.Contains(msg, "quota"),
		strings.Contains(msg, "local active conversation cap"), strings.Contains(msg, "tree concurrent active limit"),
		strings.Contains(msg, "unavailable"), strings.Contains(msg, "paused"):
		return contract.EligibilityRejectQuotaBlocked, "capacity or quota blocked"
	case strings.Contains(msg, "dependencies"), strings.Contains(msg, "accordgate"), strings.Contains(msg, "waiting_hold"), strings.Contains(msg, "on hold"):
		return contract.EligibilityRejectDependencyUnmet, "dependencies or gate unmet"
	case strings.Contains(msg, "independence violation"), strings.Contains(msg, "only coordinator"), strings.Contains(msg, "role"):
		return contract.EligibilityRejectRoleMismatch, "worker role mismatch"
	default:
		return contract.EligibilityRejectUnknown, "claim rejected"
	}
}

func (c *TurnLoopController) collectPendingReviewTasks(swarmID string, requested []string) []string {
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return nil
	}
	if err := c.mgr.lockHydrated(ls); err != nil {
		return nil
	}
	defer ls.mu.Unlock()
	return c.collectPendingReviewTasksLocked(ls, requested, true)
}

func (c *TurnLoopController) collectPendingReviewTasksLocked(ls *liveSwarm, requested []string, includeSharedWitnessTasks bool) []string {
	swarmID := ls.swarmID
	c.mu.Lock()
	dispatched := make(map[string]int)
	dispatchedW := make(map[string]bool)
	if st, ok := c.swarms[swarmID]; ok {
		for k, v := range st.dispatchedReview {
			dispatched[k] = v
		}
		for k, v := range st.dispatchedWitness {
			if v {
				dispatchedW[k] = true
			}
		}
	}
	c.mu.Unlock()

	precheckNow := c.mgr.nowForLineage().UTC()
	missingLocalVerifiers := func(tk *TaskRecord) []string {
		var missing []string
		for _, wn := range tk.RequiredWitnesses {
			if wn == tk.Assignee || slices.ContainsFunc(tk.Reviews, func(r ReviewRecord) bool { return r.Witness == wn }) {
				continue
			}
			if dispatchedW[fmt.Sprintf("%s:%d:%s", tk.Name, tk.Generation, wn)] {
				continue
			}
			if c.mgr != nil && c.mgr.IsPrecheckWitnessDeferred(swarmID, tk.Name, tk.Generation, wn, precheckNow) {
				continue
			}
			wm := ls.aggregate.Member(wn)
			if !isTurnLoopManagedLocalVerifier(wm) {
				continue
			}
			if c.mgr != nil && c.mgr.hasActiveExperimentReviewWindowLocked(ls, wm.ConversationID) {
				continue
			}
			missing = append(missing, wn)
		}
		return missing
	}

	candidates := requested
	if len(candidates) == 0 {
		candidates = ls.aggregate.TaskOrder()
	}
	var out []string
	seen := make(map[string]bool, len(candidates))
	targetWitnesses := make(map[string]bool)
	for _, tn := range candidates {
		if seen[tn] {
			continue
		}
		seen[tn] = true
		tk := ls.aggregate.Task(tn)
		if tk == nil || tk.Status != TaskStatusReported {
			continue
		}
		if len(tk.RequiredWitnesses) > 0 {
			missing := missingLocalVerifiers(tk)
			if len(missing) > 0 {
				out = append(out, tn)
				for _, wn := range missing {
					targetWitnesses[wn] = true
				}
			}
			continue
		}
		reqW := max(1, ls.aggregate.DefaultWitnessCount())
		activeW := len(tk.Reviews) + dispatched[fmt.Sprintf("%s:%d", tn, tk.Generation)]
		if activeW < reqW {
			out = append(out, tn)
		}
	}
	// Piggyback any other reported task whose unwoken local verifiers are all
	// already targeted by this verification wave (zero additional verifier slots).
	if includeSharedWitnessTasks && len(requested) > 0 && len(targetWitnesses) > 0 {
		for _, tn := range ls.aggregate.TaskOrder() {
			if seen[tn] {
				continue
			}
			tk := ls.aggregate.Task(tn)
			if tk == nil || tk.Status != TaskStatusReported || len(tk.RequiredWitnesses) == 0 {
				continue
			}
			missing := missingLocalVerifiers(tk)
			if len(missing) == 0 {
				continue
			}
			allCovered := true
			for _, wn := range missing {
				if !targetWitnesses[wn] {
					allCovered = false
					break
				}
			}
			if allCovered {
				seen[tn] = true
				out = append(out, tn)
			}
		}
	}
	return out
}

// wakeIdleReviewersForTasks dispatches review wakes ONLY to each reported
// task's assigned RequiredWitnesses. WitnessReview hard-rejects any caller that
// is not an assigned witness, so waking (or spawning) any other verifier would
// strand the review. Invariants:
//   - a witness is dispatched at most once per task generation;
//   - every missing assigned witness of a task is dispatched (not just one);
//   - one verifier assigned to several tasks receives one wake per task;
//   - maxWakes (>0) caps the number of DISTINCT local verifiers woken;
//   - assigned witnesses that ReportWork already wakes directly (non-verifier
//     roles, Comlink and exec transports) are recorded as dispatched without a
//     second wake;
//   - killed or missing assigned witnesses are left pending for healer swap.
//
// It returns the number of distinct local verifiers woken, whether a review
// race was already won elsewhere/settled, and bounded task-specific typed
// rejection reasons.
func (c *TurnLoopController) wakeIdleReviewersForTasks(swarmID string, taskNames []string, maxWakes int) (int, bool, []contract.PairRejection, error) {
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return 0, false, nil, err
	}
	if err := c.mgr.lockHydrated(ls); err != nil {
		return 0, false, nil, err
	}
	boardSeq := ls.aggregate.BoardSeq()

	var (
		rejections   []contract.PairRejection
		raceWonCount int
	)
	appendRej := func(pr contract.PairRejection) {
		if len(rejections) >= maxActionPairRejections {
			return
		}
		if pr.Validate() == nil {
			rejections = append(rejections, pr)
		}
	}

	var orderedTasks []string
	seenTasks := make(map[string]bool, len(taskNames))
	for _, rawName := range taskNames {
		tn := strings.TrimSpace(rawName)
		if tn == "" || seenTasks[tn] {
			continue
		}
		seenTasks[tn] = true
		orderedTasks = append(orderedTasks, tn)
	}
	if len(orderedTasks) == 0 {
		for _, tn := range ls.aggregate.TaskOrder() {
			if tk := ls.aggregate.Task(tn); tk != nil && tk.Status == TaskStatusReported {
				orderedTasks = append(orderedTasks, tn)
			}
		}
		if len(orderedTasks) == 0 {
			for _, tn := range ls.aggregate.TaskOrder() {
				if tk := ls.aggregate.Task(tn); tk != nil && tk.Status == TaskStatusReviewed {
					orderedTasks = append(orderedTasks, tn)
				}
			}
		}
	}

	var tasks []*TaskRecord
	witnesses := make(map[string]*MemberRecord)
	busyReviewConvs := make(map[string]bool)
	expActive := c.mgr != nil && c.mgr.experiments.Load() != nil
	for _, tn := range orderedTasks {
		tk := ls.aggregate.Task(tn)
		if tk == nil {
			raceWonCount++
			appendRej(contract.PairRejection{
				TaskName: tn,
				Reason:   contract.EligibilityRejectRaceWonElsewhere,
				Detail:   "review task no longer present",
			})
			continue
		}
		if tk.Status != TaskStatusReported {
			switch tk.Status {
			case TaskStatusWaitingDeps, TaskStatusWaitingGate, TaskStatusWaitingHold:
				appendRej(contract.PairRejection{
					TaskName: tk.Name,
					Reason:   contract.EligibilityRejectDependencyUnmet,
					Detail:   "review task waiting on dependency or gate",
				})
			case TaskStatusWaitingPaths:
				appendRej(contract.PairRejection{
					TaskName: tk.Name,
					Reason:   contract.EligibilityRejectPathConflict,
					Detail:   "review task waiting on owned path lease",
				})
			default:
				raceWonCount++
				appendRej(contract.PairRejection{
					TaskName: tk.Name,
					Reason:   contract.EligibilityRejectRaceWonElsewhere,
					Detail:   "task already reviewed or settled",
				})
			}
			continue
		}
		if ls.aggregate.TaskOperationToken(tk.Name) != 0 {
			raceWonCount++
			appendRej(contract.PairRejection{
				TaskName: tk.Name,
				Reason:   contract.EligibilityRejectRaceWonElsewhere,
				Detail:   "review task state transition in flight",
			})
			continue
		}
		if len(tk.RequiredWitnesses) == 0 {
			appendRej(contract.PairRejection{
				TaskName: tk.Name,
				Reason:   contract.EligibilityRejectNoIdleWorker,
				Detail:   "no idle assigned reviewer available",
			})
			continue
		}
		tasks = append(tasks, cloneTask(tk))
		for _, wn := range tk.RequiredWitnesses {
			if _, ok := witnesses[wn]; ok {
				continue
			}
			if wm := ls.aggregate.Member(wn); wm != nil {
				witnesses[wn] = cloneMember(wm)
				if expActive && c.mgr.hasActiveExperimentReviewWindowLocked(ls, wm.ConversationID) {
					busyReviewConvs[wm.ConversationID] = true
				}
			}
		}
	}
	ls.mu.Unlock()

	var wakes []wakeRequest
	wokenVerifiers := make(map[string]bool)
	wokenSlotVerifiers := make(map[string]bool)
	busyConvThisWave := make(map[string]bool)
	precheckNow := c.mgr.nowForLineage().UTC()
	for _, tk := range tasks {
		for _, wn := range tk.RequiredWitnesses {
			if wn == tk.Assignee {
				appendRej(contract.PairRejection{
					TaskName:   tk.Name,
					MemberName: wn,
					Reason:     contract.EligibilityRejectRoleMismatch,
					Detail:     "task author cannot witness own task",
				})
				continue
			}
			if slices.ContainsFunc(tk.Reviews, func(r ReviewRecord) bool { return r.Witness == wn }) {
				raceWonCount++
				appendRej(contract.PairRejection{
					TaskName:   tk.Name,
					MemberName: wn,
					Reason:     contract.EligibilityRejectRaceWonElsewhere,
					Detail:     "witness review already submitted",
				})
				continue
			}
			v := witnesses[wn]
			if v == nil || v.State == MemberStateKilled || v.State == MemberStateMCPDetached {
				appendRej(contract.PairRejection{
					TaskName:   tk.Name,
					MemberName: wn,
					Reason:     contract.EligibilityRejectNoIdleWorker,
					Detail:     "assigned reviewer unavailable or inactive",
				})
				continue
			}
			if c.mgr != nil && c.mgr.IsPrecheckWitnessDeferred(swarmID, tk.Name, tk.Generation, wn, precheckNow) {
				appendRej(contract.PairRejection{
					TaskName:   tk.Name,
					MemberName: wn,
					Reason:     contract.EligibilityRejectDependencyUnmet,
					Detail:     "witness deferred pending flash pre-check",
				})
				continue
			}
			if c.reviewWitnessDispatched(swarmID, tk.Name, tk.Generation, wn) {
				raceWonCount++
				appendRej(contract.PairRejection{
					TaskName:   tk.Name,
					MemberName: wn,
					Reason:     contract.EligibilityRejectRaceWonElsewhere,
					Detail:     "witness already dispatched for task generation",
				})
				continue
			}
			if !isTurnLoopManagedLocalVerifier(v) {
				// ReportWork wakes non-verifier, Comlink, and exec assigned witnesses directly.
				c.markReviewWitnessDispatched(swarmID, tk.Name, tk.Generation, wn)
				raceWonCount++
				appendRej(contract.PairRejection{
					TaskName:   tk.Name,
					MemberName: wn,
					Reason:     contract.EligibilityRejectRaceWonElsewhere,
					Detail:     "witness wake handled directly",
				})
				continue
			}
			if v.ConversationID == "" {
				appendRej(contract.PairRejection{
					TaskName:   tk.Name,
					MemberName: wn,
					Reason:     contract.EligibilityRejectNoIdleWorker,
					Detail:     "assigned reviewer missing conversation",
				})
				continue
			}
			if expActive && (busyReviewConvs[v.ConversationID] || busyConvThisWave[v.ConversationID]) {
				appendRej(contract.PairRejection{
					TaskName:   tk.Name,
					MemberName: wn,
					Reason:     contract.EligibilityRejectQuotaBlocked,
					Detail:     "reviewer already has an active experiment usage window",
				})
				continue
			}
			needsSlot := v.State != MemberStateWorking
			if needsSlot && !wokenSlotVerifiers[wn] && maxWakes > 0 && len(wokenSlotVerifiers) >= maxWakes {
				appendRej(contract.PairRejection{
					TaskName:   tk.Name,
					MemberName: wn,
					Reason:     contract.EligibilityRejectQuotaBlocked,
					Detail:     "reviewer wake budget exhausted",
				})
				continue
			}
			if !c.markReviewWitnessDispatched(swarmID, tk.Name, tk.Generation, wn) {
				raceWonCount++
				appendRej(contract.PairRejection{
					TaskName:   tk.Name,
					MemberName: wn,
					Reason:     contract.EligibilityRejectRaceWonElsewhere,
					Detail:     "witness dispatch race won elsewhere",
				})
				continue
			}
			wokenVerifiers[wn] = true
			if expActive {
				busyConvThisWave[v.ConversationID] = true
			}
			if needsSlot {
				wokenSlotVerifiers[wn] = true
			}
			wakes = append(wakes, wakeRequest{
				swarmID:      swarmID,
				memberName:   v.Name,
				convID:       v.ConversationID,
				modelEnum:    v.ModelEnum,
				seq:          boardSeq,
				reason:       fmt.Sprintf("turnloop independent review for task %q (gen %d)", tk.Name, tk.Generation),
				actionPrompt: fmt.Sprintf("- Independent review ready for task %q (gen=%d). Inspect artifact and submit `nex_witness_review`.", tk.Name, tk.Generation),
				urgent:       true,
				commitment:   true,
				review:       true,
				taskName:     tk.Name,
				generation:   tk.Generation,
			})
		}
	}

	for _, wk := range wakes {
		c.guardAndScheduleReviewWake(context.Background(), wk)
	}
	return len(wokenVerifiers), raceWonCount > 0, rejections, nil
}

func reasonForManagerActionErr(err error) contract.ReasonCode {
	if err == nil {
		return contract.ReasonOK
	}
	msg := strings.ToLower(err.Error())
	switch {
	case errors.Is(err, contract.ErrActiveLeaseRewrite), strings.Contains(msg, "active lease"):
		return contract.ReasonRequestConflict
	case errors.Is(err, contract.ErrAuthorityDenied), errors.Is(err, errEligibilityDenied), strings.Contains(msg, "independence violation"), strings.Contains(msg, "only coordinator"):
		return contract.ReasonAuthorityExceeded
	case strings.Contains(msg, "budget"):
		return contract.ReasonBudgetExhausted
	case strings.Contains(msg, "quota"):
		return contract.ReasonQuotaExhausted
	case strings.Contains(msg, "pin"):
		return contract.ReasonPinProtected
	case strings.Contains(msg, "path") || strings.Contains(msg, "conflict") || strings.Contains(msg, "overlap"):
		return contract.ReasonWorkspaceConflict
	case strings.Contains(msg, "cycle"):
		return contract.ReasonWaitingDependency
	default:
		return revision.ReasonCodeForError(err)
	}
}

func (c *TurnLoopController) remainingLocalActiveSlotsLocked() int {
	if c == nil || c.mgr == nil {
		return 0
	}
	localLim := c.mgr.maxLocalActiveLimit()
	if localLim <= 0 {
		localLim = DefaultMaxLocalActive
	}
	localAct := 0
	if c.mgr.localActive != nil {
		localAct = c.mgr.localActive.Count()
	}
	return max(0, localLim-localAct)
}

func (c *TurnLoopController) effectiveMaxAutoSpawnPerBatchLocked(ls *liveSwarm, taskNames []string) (int, string) {
	baseCap := defaultTurnLoopMaxAutoSpawn
	if c != nil && c.cfg.MaxAutoSpawnPerBatch > 0 {
		baseCap = c.cfg.MaxAutoSpawnPerBatch
	}
	if baseCap > MaxBatchSpawnMembers {
		baseCap = MaxBatchSpawnMembers
	}
	policy := PlacementPolicyLocalOnly
	if c != nil && c.mgr != nil {
		swarmPolicy := ""
		if ls != nil && ls.aggregate.Hydrated() {
			swarmPolicy = ls.aggregate.PlacementPolicy()
		}
		policy = c.mgr.resolveEffectivePlacementPolicy("", swarmPolicy)
	}
	if c == nil || c.mgr == nil || ls == nil || !ls.aggregate.Hydrated() {
		return baseCap, policy
	}
	meshFree := c.mgr.cachedMeshFree()
	meshEnabled := policy == PlacementPolicyAutoResource || policy == PlacementPolicyPreferMesh || policy == PlacementPolicyMeshOnly
	if !meshEnabled || meshFree <= 0 {
		return baseCap, policy
	}

	readyHeavyCount, readyLightCount := countReadyTasksByHeavinessLocked(ls, taskNames, policy, meshFree)
	if readyHeavyCount <= 0 {
		if policy == PlacementPolicyPreferMesh || policy == PlacementPolicyMeshOnly {
			if readyLightCount > 0 {
				scaled := min(readyLightCount, meshFree)
				if policy == PlacementPolicyPreferMesh {
					if localCap := min(readyLightCount, c.remainingLocalActiveSlotsLocked()); scaled < localCap {
						scaled = localCap
					}
				}
				return max(1, min(scaled, MaxBatchSpawnMembers)), policy
			}
		}
		return baseCap, policy
	}

	// Scale dynamically from min(readyHeavyCount, freeMeshSlotsBudget), plus any
	// local slots reserved for light tasks when policy allows local placement.
	scaled := min(readyHeavyCount, meshFree)
	if policy != PlacementPolicyMeshOnly && readyLightCount > 0 {
		scaled += min(readyLightCount, min(baseCap, c.remainingLocalActiveSlotsLocked()))
	}
	if scaled < 1 {
		scaled = 1
	}
	if scaled > MaxBatchSpawnMembers {
		scaled = MaxBatchSpawnMembers
	}
	return scaled, policy
}

func (c *TurnLoopController) effectiveMaxAutoSpawnPerBatchAndPolicy(swarmID string, taskNames []string) (int, string) {
	if c == nil || c.mgr == nil {
		return defaultTurnLoopMaxAutoSpawn, PlacementPolicyLocalOnly
	}
	_ = c.mgr.warmMeshFreeSlotsBudget(context.Background())
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		baseCap := c.cfg.MaxAutoSpawnPerBatch
		if baseCap <= 0 {
			baseCap = defaultTurnLoopMaxAutoSpawn
		}
		return min(baseCap, MaxBatchSpawnMembers), c.mgr.resolveEffectivePlacementPolicy("", "")
	}
	if err := c.mgr.lockHydrated(ls); err != nil {
		baseCap := c.cfg.MaxAutoSpawnPerBatch
		if baseCap <= 0 {
			baseCap = defaultTurnLoopMaxAutoSpawn
		}
		return min(baseCap, MaxBatchSpawnMembers), c.mgr.resolveEffectivePlacementPolicy("", "")
	}
	defer ls.mu.Unlock()
	return c.effectiveMaxAutoSpawnPerBatchLocked(ls, taskNames)
}

// EffectiveMaxAutoSpawnPerBatch returns the mesh-scaled per-batch auto-spawn
// ceiling for swarmID, derived from min(readyHeavyCount, freeMeshSlotsBudget)
// plus remaining local capacity for non-heavy tasks when placement allows mesh routing.
func (c *TurnLoopController) EffectiveMaxAutoSpawnPerBatch(swarmID string) int {
	n, _ := c.effectiveMaxAutoSpawnPerBatchAndPolicy(swarmID, nil)
	return n
}

func (c *TurnLoopController) guardAndScheduleReviewWake(ctx context.Context, wk wakeRequest) {
	if c == nil || c.mgr == nil {
		return
	}
	guarded, ok := c.mgr.prepareGuardedWake(ctx, wk, "wake", true)
	if !ok {
		return
	}
	// Open the verifier's experiment usage window after GuardMemberTurn (so any
	// model switch is reflected) and strictly before ScheduleEvent wakes it.
	c.mgr.startExperimentReviewForWake(guarded)
	if c.mgr.waker != nil {
		c.mgr.waker.ScheduleEvent(guarded)
	}
}

func (c *TurnLoopController) guardAndScheduleWake(ctx context.Context, wk wakeRequest) {
	if c == nil || c.mgr == nil || c.mgr.waker == nil {
		return
	}
	guarded, ok := c.mgr.prepareGuardedWake(ctx, wk, "wake", false)
	if !ok {
		return
	}
	c.mgr.waker.ScheduleEvent(guarded)
}

// MaybeTriggerOnStallRacer evaluates Phase 6 on_stall racer policy (stall, 429
// without fast resume, or generation>=2 blocking dissent) and spawns 1-2
// backup racer tasks on distinct healthy quota pools when eligible.
func (c *TurnLoopController) MaybeTriggerOnStallRacer(
	ctx context.Context,
	swarmID, coordConv, taskName string,
	stalledNoProgress, rateLimitedNoResume, hasBlockingDissent bool,
) (RacerStallReportResult, bool, error) {
	normTask := sanitizeName(taskName)
	if c == nil || c.mgr == nil || strings.TrimSpace(swarmID) == "" || normTask == "" {
		return RacerStallReportResult{}, false, nil
	}
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return RacerStallReportResult{}, false, err
	}
	if err := c.mgr.lockHydrated(ls); err != nil {
		return RacerStallReportResult{}, false, err
	}
	tk := ls.aggregate.Task(normTask)
	if tk == nil || IsTaskTerminalStatus(tk.Status) || tk.SpeculativeWinner {
		ls.mu.Unlock()
		return RacerStallReportResult{}, false, nil
	}
	gen := tk.Generation
	specGroup := strings.TrimSpace(tk.SpeculativeGroup)
	if !hasBlockingDissent {
		dissentPol := strings.ToLower(strings.TrimSpace(tk.DissentPolicy))
		if dissentPol == "" || dissentPol == "block" || dissentPol == "block_fast" {
			for _, rev := range tk.Reviews {
				if rev.Dissent {
					hasBlockingDissent = true
					break
				}
			}
		}
	}
	alreadyRacing := specGroup != "" && hasSpeculativeSiblingsLocked(ls, tk.Name, specGroup)
	ls.mu.Unlock()

	if alreadyRacing {
		return RacerStallReportResult{}, false, nil
	}

	cfg := DefaultRacerPolicyConfig()
	if !(stalledNoProgress || rateLimitedNoResume || (gen >= 2 && hasBlockingDissent)) {
		dec, err := ShouldTriggerOnStallRacer(cfg, OnStallTriggerInput{
			SwarmID:             swarmID,
			TaskName:            normTask,
			Generation:          gen,
			HasBlockingDissent:  hasBlockingDissent,
			StalledNoProgress:   stalledNoProgress,
			RateLimitedNoResume: rateLimitedNoResume,
		})
		return RacerStallReportResult{
			Triggered:        dec.ShouldTrigger,
			TriggerReason:    dec.TriggerReason,
			SpeculativeGroup: specGroup,
			Decision:         dec.Decision,
		}, false, err
	}

	res, err := c.mgr.ReportStallForRacer(ctx, RacerStallReportRequest{
		SwarmID:             swarmID,
		CallerConvID:        coordConv,
		TaskName:            normTask,
		SpeculativeGroup:    specGroup,
		Generation:          gen,
		HasBlockingDissent:  hasBlockingDissent,
		StalledNoProgress:   stalledNoProgress,
		RateLimitedNoResume: rateLimitedNoResume,
		Policy:              cfg,
		SpawnBackups:        true,
	})
	if err != nil {
		return res, false, err
	}
	if res.Triggered && len(res.CreatedTasks) > 0 {
		c.bumpWorkforceRev(swarmID)
		return res, true, nil
	}
	return res, false, nil
}

// CheckAndRaceStalledTasks inspects active tasks for stall/429 signals and
// gen>=2 tasks with blocking dissent off-lock, spawning Phase 6 backup racers
// when healthy distinct quota pools are available.
func (c *TurnLoopController) CheckAndRaceStalledTasks(ctx context.Context, swarmID, coordConv string) {
	if c == nil || c.mgr == nil || strings.TrimSpace(swarmID) == "" {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	type raceCandidate struct {
		name               string
		assignee           string
		poolKey            string
		generation         uint64
		isActive           bool
		hasBlockingDissent bool
	}
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return
	}
	if err := c.mgr.lockHydrated(ls); err != nil {
		return
	}
	var cands []raceCandidate
	for _, tn := range ls.aggregate.TaskOrder() {
		tk := ls.aggregate.Task(tn)
		if tk == nil || IsTaskTerminalStatus(tk.Status) || tk.SpeculativeWinner {
			continue
		}
		if tk.SpeculativeGroup != "" && hasSpeculativeSiblingsLocked(ls, tk.Name, tk.SpeculativeGroup) {
			continue
		}
		hasDissent := false
		dissentPol := strings.ToLower(strings.TrimSpace(tk.DissentPolicy))
		if dissentPol == "" || dissentPol == "block" || dissentPol == "block_fast" {
			for _, rev := range tk.Reviews {
				if rev.Dissent {
					hasDissent = true
					break
				}
			}
		}
		isActive := tk.Status == TaskStatusActive && tk.Assignee != ""
		if !isActive && !(tk.Generation >= 2 && hasDissent) {
			continue
		}
		poolKey := ""
		if tk.Assignee != "" {
			if mem := ls.aggregate.Member(tk.Assignee); mem != nil {
				poolKey = nonEmpty(mem.BucketID, nonEmpty(mem.ModelEnum, mem.ModelLabel))
			}
		}
		cands = append(cands, raceCandidate{
			name:               tk.Name,
			assignee:           tk.Assignee,
			poolKey:            poolKey,
			generation:         tk.Generation,
			isActive:           isActive,
			hasBlockingDissent: hasDissent,
		})
	}
	ls.mu.Unlock()

	if len(cands) == 0 {
		return
	}
	slices.SortFunc(cands, func(a, b raceCandidate) int {
		return strings.Compare(a.name, b.name)
	})
	now := c.clk.NowUTC()
	for _, cand := range cands {
		stalled := false
		rateLimited := false
		if cand.isActive && cand.assignee != "" {
			if cand.poolKey != "" && c.mgr.IsPoolCooledDown(cand.poolKey, now) {
				rateLimited = true
			}
			wd := c.mgr.EvaluateStallWatchdog(ctx, StallWatchdogRequest{
				SwarmID:        swarmID,
				MemberName:     cand.assignee,
				TaskName:       cand.name,
				Models:         c.mgr.recoveryModelsSnapshot(),
				ModelsExplicit: true,
				Now:            now,
				SkipAutoSwitch: true,
			})
			if wd.Stalled || wd.ShouldEscalate || (wd.Action != WatchdogActionOK && wd.Action != QuotaGuardActionKeep) {
				stalled = true
			}
		}
		if stalled || rateLimited || (cand.generation >= 2 && cand.hasBlockingDissent) {
			_, _, _ = c.MaybeTriggerOnStallRacer(ctx, swarmID, coordConv, cand.name, stalled, rateLimited, cand.hasBlockingDissent)
		}
	}
}
