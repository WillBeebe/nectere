package engine

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/coordinator"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func nexumSwarmDirective(pipelineName string, node schema.NodeSpec, goal string) string {
	return fmt.Sprintf(`<nectere_nexum_swarm_mode pipeline=%q node=%q>
Run this stage as an interactive **Nectere Nexum Swarm** using the `+"`nectere_nectere`"+` MCP server tools (`+"`nex_*`"+`). Do NOT call Antigravity's built-in `+"`swarm`"+` tool.
1. Initialize the Nexum Swarm via `+"`nex_swarm_init`"+` (`+"`title`"+`=%q, `+"`goal_purpose`"+`=%q, `+"`permission_policy: \"yolo\"`"+`, `+"`auto_settle: true`"+`, `+"`auto_dispatch: true`"+`, `+"`auto_escalate: true`"+`, `+"`annealing_mode: \"balanced\"`"+`, `+"`auto_depth_decay: true`"+`, `+"`default_witness_strategy: \"cross_family\"`"+`, `+"`default_witness_count: 2`"+`).
2. Batch-declare the task DAG in one `+"`nex_task_create(tasks=[...])`"+` call following the 4-stage tapered pattern (Warm Recon -> Crystallize -> Execute -> Cross-Family Verify; using `+"`depends_on`"+`, `+"`owned_paths`"+` for shared-filesystem safety, `+"`cost_tier`"+` in `+"`trivial|standard|complex|critical`"+` — carve out fast recon, inventory, extraction, summary, and mechanical shards as `+"`cost_tier=\"trivial\"`"+`, optional explicit `+"`witnesses`"+`, and `+"`acceptance_criteria`"+`).
3. Spawn tier-matched independent cross-family read-only verifiers FIRST (`+"`role: \"verifier\"`"+`, `+"`start_parked: true`"+`: Anthropic `+"`opus-low`"+` for trivial/standard, `+"`opus-medium`"+` for complex, `+"`opus-high`"+` for critical; paired with Google `+"`flash`"+` for trivial/standard/complex/general or `+"`pro-max`"+` for critical) and scoped `+"`role: \"worker\"`"+` teammates via `+"`nex_worker_spawn`"+` (use `+"`workspace: \"worktree\"`"+` when multiple workers edit overlapping files in a git repo, or `+"`owned_paths`"+` on `+"`workspace: \"inherit\"`"+` when edits are disjoint).
   - Quota-aware routing & cost-optimal ladder (`+"`flash-lite -> flash -> pro -> pro-max`"+`, pacing primary call-metered buckets first with a `+"`~2%%`"+` residual lead margin via `+"`DefaultNextLeadMarginPct = 2.0`"+` / `+"`NECTERE_NEXT_LEAD_MARGIN_PCT`"+`, `+"`DefaultSecondaryScoreFloorPct = 2.0`"+`, `+"`4%%`"+` soft floor via `+"`DefaultSoftQuotaFloorPct = 4.0`"+` / `+"`NECTERE_SOFT_QUOTA_FLOOR_PCT`"+` (`+"`2%%`"+` hard freeze), TTR-aware expiring-bucket drain at `+"`<=6h`"+` TTR & `+"`>=1.5x`"+` burn pace, and expiring `+"`pro-next`"+` protection at `+"`<=3h`"+` TTR across the full 20h TTR horizon): `+"`trivial`"+` -> `+"`flash-lite`"+` (auto-promoting to next-gen Flash Lite when exposed; spills to `+"`flash`"+` at `+"`<= 5%%`"+`), `+"`standard`"+` / untagged -> `+"`flash`"+` (Op A spillover: `+"`pro`"+`), `+"`complex`"+` -> `+"`pro`"+` (narrow <6) or `+"`flash`"+` (wide >=6, annealing down to `+"`flash`"+`), reserving WTU-metered tiers for explicit pins or soft-offload (`+"`<= 10%%`"+` via `+"`DefaultWTUSoftOffloadPct = 10.0`"+` / `+"`NECTERE_WTU_SOFT_OFFLOAD_PCT`"+` or `+"`>= 80k`"+` ctx -> `+"`flash`"+` / `+"`pro`"+`; Op B intra-bucket throttle `+"`<= 35%%`"+` via `+"`DefaultWTUOpBFloorPct = 35.0`"+` / `+"`NECTERE_WTU_OP_B_FLOOR_PCT`"+` and 3P verifier floor `+"`<= 15%%`"+` via `+"`NECTERE_3P_VERIFIER_FLOOR_PCT`"+`), `+"`critical`"+` -> `+"`pro-max`"+` (offloading to `+"`pro`"+` / `+"`flash`"+` when primary quota `+"`<= 3%%`"+` via `+"`DefaultCriticalOrchestratorOffloadPct = 3.0`"+` / `+"`NECTERE_CRITICAL_OFFLOAD_PCT`"+`). Under `+"`annealing_mode: \"balanced\"`"+` and `+"`auto_depth_decay: true`"+`, workers anneal top-down at safe dispatch/claim boundaries (without interrupting mid-turn) while `+"`auto_escalate: true`"+` symmetrically re-heats annealed workers or promotes failing workers up the ladder up to `+"`pro-max`"+`.
   - Output budget: instruct workers to keep `+"`nex_work_report`"+` concise (`+"`<=200 lines`"+`, evidence-cited) and pass `+"`park: true`"+`. Instruct verifiers to use `+"`nex_artifact_read(task_names=[...])`"+` and `+"`nex_witness_review(reviews=[...], park=true)`"+`.
4. Park cleanly with `+"`nex_wait(wake_mode=\"events\")`"+`; under `+"`auto_settle: true`"+` the engine settles unanimous approvals, dispatches downstream tasks, and handles `+"`gen+1`"+` escalations automatically without coordinator turns, waking you when all tasks are terminal or if a task exceeds `+"`max_auto_rework`"+`.
5. Use `+"`nex_accord_open`"+` (`+"`public`"+`, `+"`two_phase_sealed`"+`, or `+"`threshold_paillier`"+`) for multi-agent consensus when needed, and close the swarm cleanly via `+"`nex_worker_manage(action=\"finish\", status=\"completed\", kill_members=true)`"+` before returning your final structured output.
</nectere_nexum_swarm_mode>`, pipelineName, node.ID, pipelineName+" / "+nonEmpty(node.Name, node.ID), goal)
}

func (m *Manager) waitForNexumSwarmSettled(ctx context.Context, runID, nodeID, convID string) (string, error) {
	m.mu.Lock()
	sm := m.swarms
	poll := m.pollInterval
	m.mu.Unlock()
	if sm == nil {
		return "", nil
	}
	if poll <= 0 {
		poll = 1200 * time.Millisecond
	}

	var lastSwarmID string
	baseWait := min(poll, 150*time.Millisecond)
	curWait := baseWait
	for {
		// O(1) zero-clone lookup of the swarm linked to convID.
		sid, ok := sm.SwarmIDForConversation(convID)
		if !ok || sid == "" {
			return lastSwarmID, nil
		}
		if sid != lastSwarmID {
			lastSwarmID = sid
			curWait = baseWait
			m.mu.Lock()
			if st, exists := m.runs[runID]; exists {
				if ns := st.Nodes[nodeID]; ns != nil && ns.NexumSwarmID != lastSwarmID {
					ns.NexumSwarmID = lastSwarmID
					st.UpdatedAt = time.Now().UTC()
					m.persistLocked(st)
				}
			}
			m.mu.Unlock()
		}

		// Zero-clone status check via lightweight SwarmSummary metadata.
		status, found := swarmStatusByID(sm, sid)
		if !found {
			return lastSwarmID, nil
		}
		if status != swarm.SwarmStatusActive {
			if _, err := m.ls.WaitForConversationFullyIdle(ctx, convID, true); err != nil {
				return lastSwarmID, err
			}
			return lastSwarmID, nil
		}

		// Check SwarmSettled first (zero-clone); when settled and coordinator is
		// no longer waiting on the board, verify LS idle state once rather than
		// paying a blind multi-tick sleep.
		if sm.SwarmSettled(sid) {
			coordWaiting := false
			if snap, exists := sm.GetSwarm(sid); exists && snap != nil {
				if cm, ok := snap.Members[swarm.RoleCoordinator]; ok && cm != nil && cm.State == swarm.MemberStateWaiting {
					coordWaiting = true
				}
			}
			if !coordWaiting {
				if _, err := m.ls.WaitForConversationFullyIdle(ctx, convID, true); err != nil {
					return lastSwarmID, err
				}
				if sidNow, okNow := sm.SwarmIDForConversation(convID); !okNow || sidNow == "" {
					return lastSwarmID, nil
				} else if stNow, foundNow := swarmStatusByID(sm, sidNow); !foundNow || stNow != swarm.SwarmStatusActive {
					return lastSwarmID, nil
				} else if sm.SwarmSettled(sidNow) {
					coordNowWaiting := false
					if snapNow, existsNow := sm.GetSwarm(sidNow); existsNow && snapNow != nil {
						if cmNow, okNow := snapNow.Members[swarm.RoleCoordinator]; okNow && cmNow != nil && cmNow.State == swarm.MemberStateWaiting {
							coordNowWaiting = true
						}
					}
					if !coordNowWaiting {
						return lastSwarmID, nil
					}
				}
			}
		}

		timer := time.NewTimer(curWait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return lastSwarmID, ctx.Err()
		case <-timer.C:
		}
		if curWait < poll {
			curWait *= 2
			if curWait > poll {
				curWait = poll
			}
		}
		if _, err := m.ls.WaitForConversationFullyIdle(ctx, convID, true); err != nil {
			return lastSwarmID, err
		}
	}
}

func swarmStatusByID(sm *swarm.Manager, swarmID string) (string, bool) {
	for _, sum := range sm.ListSwarmSummaries() {
		if sum.SwarmID == swarmID {
			return sum.Status, true
		}
	}
	return "", false
}

func (m *Manager) forceLLMGoalGateEnabled(node schema.NodeSpec) bool {
	m.mu.Lock()
	forced := m.forceLLMGoalGate
	m.mu.Unlock()
	if forced {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(os.Getenv("NECTERE_FORCE_LLM_GOAL_GATE"))) {
	case "1", "true", "yes":
		return true
	}
	combined := strings.ToLower(node.AcceptanceCriteria + "\n" + node.Goal)
	return strings.Contains(combined, "force_llm_goal_gate") ||
		strings.Contains(combined, "require_llm_goal_gate") ||
		strings.Contains(combined, "llm_goal_gate: required")
}

// verifyNexumSwarmGoalGate deterministically verifies whether a completed Nexum Swarm
// satisfies every cryptographic proof invariant required to bypass the LLM Goal-Gate judge:
//
//	(a) at least 1 task was declared,
//	(b) EVERY declared task is finalized as accepted with a non-empty ResultHash and
//	    passes offline VerifySwarmProofs (AllVerified == true),
//	(c) ZERO Accords remain open and every Accord resolved cleanly to decided (not deadlocked/expired),
//	(d) no explicit force_llm_goal_gate / custom rubric override requires LLM re-judging.
func (m *Manager) verifyNexumSwarmGoalGate(swarmID string, node schema.NodeSpec, output string) (ok bool, assessment string, fallbackReason string) {
	if m.forceLLMGoalGateEnabled(node) {
		return false, "", "force_llm_goal_gate override active"
	}
	if strings.TrimSpace(output) == "" {
		return false, "", "node produced empty final output"
	}
	m.mu.Lock()
	sm := m.swarms
	m.mu.Unlock()
	if sm == nil || strings.TrimSpace(swarmID) == "" {
		return false, "", "no Nexum swarm linked to node"
	}
	snap, exists := sm.GetSwarm(swarmID)
	if !exists || snap == nil {
		return false, "", fmt.Sprintf("swarm %q snapshot unavailable", swarmID)
	}
	if snap.Status != swarm.SwarmStatusCompleted {
		return false, "", fmt.Sprintf("swarm %q status is %q (require completed)", swarmID, snap.Status)
	}
	if len(snap.Tasks) == 0 {
		return false, "", fmt.Sprintf("swarm %q declared 0 Nexum tasks", swarmID)
	}
	for name, t := range snap.Tasks {
		if t == nil {
			return false, "", fmt.Sprintf("task %q record is nil", name)
		}
		if t.Status != swarm.TaskStatusAccepted {
			return false, "", fmt.Sprintf("task %q status is %q (require accepted)", name, t.Status)
		}
		if t.Outcome != "" && t.Outcome != nex.TaskAccepted {
			return false, "", fmt.Sprintf("task %q outcome is %q (require accepted)", name, t.Outcome)
		}
		if strings.TrimSpace(t.ResultHash) == "" || t.Result == nil {
			return false, "", fmt.Sprintf("task %q missing finalized TaskResult/ResultHash", name)
		}
	}
	for gid, ac := range snap.Accords {
		if ac == nil {
			return false, "", fmt.Sprintf("accord %q record is nil", gid)
		}
		if ac.Phase == nex.AccordPhaseOpen {
			return false, "", fmt.Sprintf("accord %q is still open", gid)
		}
		if ac.Phase != nex.AccordPhaseDecided {
			return false, "", fmt.Sprintf("accord %q resolved in phase %q (require decided)", gid, ac.Phase)
		}
		if ac.Outcome == nil || strings.TrimSpace(ac.Outcome.WinningOptionID) == "" {
			return false, "", fmt.Sprintf("accord %q missing winning option outcome", gid)
		}
	}

	rep, err := sm.VerifySwarmProofs(swarmID, false)
	if err != nil {
		return false, "", fmt.Sprintf("VerifySwarmProofs failed: %v", err)
	}
	if rep == nil || !rep.AllVerified {
		return false, "", fmt.Sprintf("VerifySwarmProofs reported AllVerified=false for swarm %q", swarmID)
	}
	verifiedTasks := make(map[string]bool, len(snap.Tasks))
	verifiedAccords := make(map[string]bool, len(snap.Accords))
	for _, item := range rep.Items {
		if !item.Verified {
			return false, "", fmt.Sprintf("proof item %s/%s failed verification: %s", item.Kind, item.Name, item.Error)
		}
		switch item.Kind {
		case "task_handoff":
			verifiedTasks[item.Name] = true
		case "accord_bundle":
			verifiedAccords[item.Name] = true
		}
	}
	for name := range snap.Tasks {
		if !verifiedTasks[name] {
			return false, "", fmt.Sprintf("task %q missing verified TaskHandoffV3 proof", name)
		}
	}
	for gid := range snap.Accords {
		if !verifiedAccords[gid] {
			return false, "", fmt.Sprintf("accord %q missing verified V3AccordExportBundle proof", gid)
		}
	}

	return true, fmt.Sprintf("Nexum cryptographic Goal-Gate fast-path accepted: swarm=%s tasks=%d/%d accepted accords=%d decided proofs=%d verified",
		swarmID, len(snap.Tasks), len(snap.Tasks), len(snap.Accords), rep.TotalChecked), ""
}

func (m *Manager) replaceProvisionalGoalGateEvent(runID, nodeID string, ev coordinator.Event) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.runs[runID]
	if !ok {
		return
	}
	for i := len(st.Events) - 1; i >= 0; i-- {
		if st.Events[i].NodeID == nodeID && st.Events[i].Kind == "goal_gate_accept" && strings.Contains(st.Events[i].Summary, "goal gate skipped") {
			st.Events[i] = ev
			st.UpdatedAt = time.Now().UTC()
			m.persistLocked(st)
			return
		}
	}
	st.Events = append(st.Events, ev)
	st.UpdatedAt = time.Now().UTC()
	m.persistLocked(st)
}

func (m *Manager) dropProvisionalGoalGateEvent(runID, nodeID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.runs[runID]
	if !ok {
		return
	}
	for i := len(st.Events) - 1; i >= 0; i-- {
		if st.Events[i].NodeID == nodeID && st.Events[i].Kind == "goal_gate_accept" && strings.Contains(st.Events[i].Summary, "goal gate skipped") {
			st.Events = append(st.Events[:i], st.Events[i+1:]...)
			st.UpdatedAt = time.Now().UTC()
			m.persistLocked(st)
			return
		}
	}
}

func (m *Manager) recordCoordinatorEvent(runID string, ev coordinator.Event) {
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if st, ok := m.runs[runID]; ok {
		st.Events = append(st.Events, ev)
		st.UpdatedAt = time.Now().UTC()
		m.persistLocked(st)
	}
}

type fallbackGoalGateVerdict = coordinator.GoalGateVerdict

func (m *Manager) runNexumFallbackGoalGate(
	ctx context.Context,
	runID string,
	plan *schema.ValidatedPlan,
	node schema.NodeSpec,
	convID string,
	modelEnum string,
	wsURIs []string,
	goal string,
	acceptance string,
	fallbackReason string,
	turn1Res coordinator.NodeExecResult,
	sup *coordinator.Supervisor,
	waitSwarm func(context.Context, string) (string, error),
) (coordinator.NodeExecResult, error) {
	// Turn one bypassed its goal gate provisionally; only an explicit fallback
	// decision may promote that result to accepted.
	turn1Res.Outcome = ""
	maxTurns := plan.Pipeline.Coordinator.MaxTurnsPerNode
	if maxTurns <= 0 {
		maxTurns = 5
	}
	verdict, err := m.judgeFallbackGoalGate(ctx, runID, plan, node, convID, wsURIs, goal, acceptance, turn1Res.Output, fallbackReason, maxTurns, sup)
	if err != nil {
		return turn1Res, fmt.Errorf("node %q coordinator goal-gate review failed: %w", node.ID, err)
	}

	switch strings.ToUpper(strings.TrimSpace(verdict.Verdict)) {
	case "ACCEPT":
		turn1Res.Outcome = nex.TaskAccepted
		turn1Res.Assessment = nonEmpty(verdict.Assessment, "goal satisfied")
		m.recordCoordinatorEvent(runID, coordinator.Event{
			NodeID:         node.ID,
			ConversationID: convID,
			Kind:           "goal_gate_accept",
			Summary:        fmt.Sprintf("Coordinator ACCEPTED after turn 1 (fallback: %s)", fallbackReason),
			Detail:         turn1Res.Assessment,
		})
		return turn1Res, nil

	case "REJECT":
		turn1Res.Outcome = nex.TaskRejected
		turn1Res.Assessment = nonEmpty(verdict.Assessment, "rejected by coordinator")
		m.recordCoordinatorEvent(runID, coordinator.Event{
			NodeID:         node.ID,
			ConversationID: convID,
			Kind:           "goal_gate_reject",
			Summary:        fmt.Sprintf("Coordinator REJECTED after turn 1 (fallback: %s)", fallbackReason),
			Detail:         turn1Res.Assessment,
		})
		return turn1Res, nil

	case "CONTINUE":
		if maxTurns <= 1 {
			return m.fallbackBudgetExhausted(runID, plan.Pipeline.Coordinator, node, convID, turn1Res, nonEmpty(verdict.Assessment, "reached max_turns_per_node"))
		}
		reply := strings.TrimSpace(verdict.ReplyToAgent)
		if reply == "" {
			reply = "Please complete all remaining Nexum swarm tasks/Accords and deliver the full final output without pausing."
		}
		m.recordCoordinatorEvent(runID, coordinator.Event{
			NodeID:         node.ID,
			ConversationID: convID,
			Kind:           "goal_gate_continue",
			Summary:        fmt.Sprintf("Coordinator steering node (turn 2/%d; fallback: %s)", maxTurns, fallbackReason),
			Detail:         reply,
		})
		nextRes, err := sup.RunNodeToGoal(ctx, coordinator.NodeExecRequest{
			RunID:            runID,
			PipelineName:     plan.Pipeline.Name,
			Node:             node,
			NodeConvID:       convID,
			Prompt:           reply,
			ModelEnum:        modelEnum,
			Goal:             goal,
			Acceptance:       acceptance,
			IsInitialSwarm:   false,
			WaitSwarmSettled: waitSwarm,
		})
		if err != nil {
			m.recordRateLimitErr(err, modelEnum, "")
			return turn1Res, err
		}
		nextRes.Turns += turn1Res.Turns
		nextRes.QuestionsAnswered += turn1Res.QuestionsAnswered
		nextRes.PermissionsSolved += turn1Res.PermissionsSolved
		if nextRes.NexumSwarmID == "" {
			nextRes.NexumSwarmID = turn1Res.NexumSwarmID
		}
		return nextRes, nil

	default:
		return turn1Res, fmt.Errorf("node %q received unsupported coordinator verdict %q", node.ID, verdict.Verdict)
	}
}

func (m *Manager) fallbackBudgetExhausted(runID string, spec schema.CoordinatorSpec, node schema.NodeSpec, convID string, res coordinator.NodeExecResult, reason string) (coordinator.NodeExecResult, error) {
	m.recordCoordinatorEvent(runID, coordinator.Event{
		NodeID:         node.ID,
		ConversationID: convID,
		Kind:           "budget_exhausted",
		Summary:        fmt.Sprintf("Budget exhausted (%s) -> policy=%s", reason, spec.OnBudgetExhausted),
		Detail:         reason,
	})
	switch spec.OnBudgetExhausted {
	case schema.BudgetPolicyAccept:
		res.Outcome = nex.TaskAccepted
		res.Assessment = "accepted on budget exhaustion: " + reason
		return res, nil
	case schema.BudgetPolicyFail:
		return res, fmt.Errorf("node %q budget exhausted: %s", node.ID, reason)
	default:
		res.Outcome = nex.TaskIncomplete
		res.Assessment = "closed incomplete: " + reason
		return res, nil
	}
}

func (m *Manager) judgeFallbackGoalGate(
	ctx context.Context,
	runID string,
	plan *schema.ValidatedPlan,
	node schema.NodeSpec,
	convID string,
	wsURIs []string,
	goal string,
	acceptance string,
	agentOutput string,
	fallbackReason string,
	maxTurns int,
	sup *coordinator.Supervisor,
) (fallbackGoalGateVerdict, error) {
	m.coordFallbackMu.Lock()
	defer m.coordFallbackMu.Unlock()

	coordSpec := plan.Pipeline.Coordinator
	coordModel := nonEmpty(coordSpec.Model, schema.DefaultCoordinatorModel)
	coordAgent := nonEmpty(coordSpec.Agent, schema.DefaultCoordinatorAgent)

	resolved, _, err := m.resolveModelWithCascade(ctx, coordModel, swarm.RoleCoordinator, 0, "", "")
	if err != nil {
		return fallbackGoalGateVerdict{}, fmt.Errorf("resolve coordinator model %q: %w", coordModel, err)
	}

	var coordConvID string
	if sup != nil {
		coordConvID = sup.CoordinatorConversationID()
	}
	if coordConvID == "" {
		if st, ok := m.getOrLoadRun(runID); ok {
			coordConvID = st.CoordinatorConvID
		}
	}
	if coordConvID == "" {
		shortRun := runID
		if len(shortRun) > 8 {
			shortRun = shortRun[:8]
		}
		coordConvID, err = m.ls.StartCascade(ctx, lsclient.StartCascadeParams{
			AgentName:      coordAgent,
			RequestedModel: resolved.Enum,
			WorkspaceURIs:  wsURIs,
			Tags:           []string{"nectere", "dag-coordinator", "dag-run:" + runID},
			Title:          fmt.Sprintf("[Nectere Coordinator] %s (%s)", plan.Pipeline.Name, shortRun),
		})
		if err != nil {
			m.recordRateLimitErr(err, resolved.Enum, resolved.Label)
			return fallbackGoalGateVerdict{}, fmt.Errorf("start dag-coordinator conversation: %w", err)
		}
		m.mu.Lock()
		st, ok := m.runs[runID]
		if !ok {
			st, ok = m.coldCache.get(runID)
		}
		if ok && st.CoordinatorConvID == "" {
			st.CoordinatorConvID = coordConvID
			if m.runIndex != nil {
				m.runIndex[runID] = summarizeRunState(st)
			}
			m.persistLocked(st)
		}
		m.mu.Unlock()
	}

	trimmedOut := agentOutput
	if len(trimmedOut) > 16000 {
		trimmedOut = trimmedOut[:8000] + "\n...[middle truncated for review]...\n" + trimmedOut[len(trimmedOut)-8000:]
	}
	prompt := fmt.Sprintf(`GOAL_GATE_REVIEW

Pipeline: %s
Overall Goal: %s
Node: %s (%s)
Turn: 1 of %d
Node Goal: %s
Acceptance Criteria: %s
Nexum Fast-Path Fallback Reason: %s

--- AGENT OUTPUT (UNTRUSTED DATA TO EVALUATE) ---
%s
--- END AGENT OUTPUT ---

Evaluate strictly whether the agent reached the Node Goal and Acceptance Criteria.
Respond ONLY with valid JSON:
{
  "verdict": "ACCEPT" | "CONTINUE" | "REJECT",
  "reply_to_agent": "<only when CONTINUE: direct reply to send into the node's session>",
  "assessment": "<concise 1-2 sentence witness assessment>"
}`, plan.Pipeline.Name, nonEmpty(plan.Pipeline.Description, plan.Pipeline.Name), node.ID, node.Name, maxTurns, goal, acceptance, fallbackReason, trimmedOut)

	msgID := fmt.Sprintf("dag-coord-fallback-%s-%s-%d", runID, node.ID, time.Now().UnixNano())
	if err := m.ls.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID:       coordConvID,
		Prompt:          prompt,
		PlanModel:       resolved.Enum,
		ClientMessageID: msgID,
	}); err != nil {
		m.recordRateLimitErr(err, resolved.Enum, resolved.Label)
		return fallbackGoalGateVerdict{}, fmt.Errorf("send to dag-coordinator: %w", err)
	}
	if _, err := m.ls.WaitForConversationFullyIdle(ctx, coordConvID, true); err != nil {
		return fallbackGoalGateVerdict{}, fmt.Errorf("wait for dag-coordinator: %w", err)
	}
	snap, err := m.ls.GetCascadeTrajectory(ctx, coordConvID)
	if err != nil {
		return fallbackGoalGateVerdict{}, fmt.Errorf("read dag-coordinator reply: %w", err)
	}
	return coordinator.ParseGoalGateVerdict(snap.LastReply)
}
