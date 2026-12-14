package swarm

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/WillBeebe/nectere/internal/decisions"
)

func (st *jevHookState) handleAttentionResolved(p *jevAttentionResolvedPayload) {
	if st.runner == nil {
		return
	}
	key := p.swarmID + "|" + p.eventID
	if perm, ok := st.pendingPerms[key]; ok && !perm.finalized {
		perm.finalized = true
		actual := "deny"
		if p.allow {
			actual = "allow_conversation"
		}
		st.recordOutcome(perm.source, decisions.Outcome{
			DecisionID:     perm.decisionID,
			Hook:           decisions.HookPermTriage,
			BaselineLabel:  perm.baseline,
			ActualLabel:    actual,
			OutcomeSuccess: jevBoolPtr(true),
			Notes:          fmt.Sprintf("manual_attention allow=%t", p.allow),
		})
	}
	if p.kind == "rework_exhausted" && p.taskName != "" {
		if dt := st.dissentTriages[jevTaskKey{swarmID: p.swarmID, taskName: p.taskName}]; dt != nil && !dt.finalized {
			dt.escalated = true
			st.recordOutcome(dt.source, decisions.Outcome{
				DecisionID:     dt.decisionID,
				Hook:           decisions.HookDissentTriage,
				BaselineLabel:  dt.baseline,
				ActualLabel:    "escalate_witness",
				OutcomeSuccess: jevBoolPtr(p.hasGuidance),
				Notes:          "rework_exhausted attention resolved",
			})
		}
	}
}

func (st *jevHookState) handleTaskFinalized(p *jevTaskFinalizedPayload) {
	dedupKey := fmt.Sprintf("%s|%s|%d|%s|%t", p.swarmID, p.taskName, p.generation, p.outcome, p.autoReclaim)
	if _, exists := st.seenFinalize[dedupKey]; exists {
		return
	}
	if len(st.seenFinalize) >= 4096 {
		clear(st.seenFinalize)
	}
	st.seenFinalize[dedupKey] = struct{}{}

	if p.assignee != "" {
		st.memberTasks[p.swarmID+"|"+p.assignee] = p.taskName
		st.taskAssignees[jevTaskKey{swarmID: p.swarmID, taskName: p.taskName}] = p.assignee
	}
	if st.runner == nil {
		return
	}

	tk := jevTaskKey{swarmID: p.swarmID, taskName: p.taskName}

	// Intermediate AutoReclaim reject continues same-scope rework -> do not prematurely close cost_router/dissent_triage.
	if p.outcome == "reject" && p.autoReclaim {
		if dt := st.dissentTriages[tk]; dt != nil && !dt.finalized {
			st.recordOutcome(dt.source, decisions.Outcome{
				DecisionID:     dt.decisionID,
				Hook:           decisions.HookDissentTriage,
				BaselineLabel:  dt.baseline,
				ActualLabel:    "rework",
				OutcomeSuccess: jevBoolPtr(false),
				Notes:          fmt.Sprintf("rework_initiated gen=%d->%d", p.generation, p.generation+1),
			})
		}
		return
	}

	// 1. cost_router correlation.
	if cr := st.costRouters[tk]; cr != nil && !cr.finalized {
		cr.finalized = true
		var actualTier string
		var success bool
		switch p.outcome {
		case "accept":
			success = true
			if cr.escalatedRank > cr.initialRank && cr.escalatedTier != "" {
				actualTier = cr.escalatedTier
				success = false // initial baseline tier required vertical escalation
			} else if r := InferModelCostRank(p.assigneeModel, "", p.costTier); r > 0 {
				actualTier = CostTierFromRank(r)
				if actualTier == "" {
					actualTier = cr.baselineTier
				}
			} else {
				actualTier = cr.baselineTier
			}
		case "reject", "incomplete":
			success = false
			if cr.escalatedTier != "" {
				actualTier = cr.escalatedTier
			} else {
				nextRank := cr.initialRank + 1
				if nextRank > 4 {
					nextRank = 4
				}
				if nextRank < 1 {
					nextRank = 2
				}
				actualTier = CostTierFromRank(nextRank)
			}
		default:
			// skip / cancel / supersede / bypass: record outcome_success=false without distorting tier classification.
			success = false
			actualTier = ""
		}
		st.recordOutcome(cr.source, decisions.Outcome{
			DecisionID:     cr.decisionID,
			Hook:           decisions.HookCostRouter,
			BaselineLabel:  cr.baselineTier,
			ActualLabel:    actualTier,
			OutcomeSuccess: jevBoolPtr(success),
			Notes:          fmt.Sprintf("finalized outcome=%s disposition=%s", p.outcome, p.disposition),
		})
	}

	// 2. dag_reflex organic topology-edit correlation.
	for _, rx := range st.dagReflexes[tk] {
		if rx.finalized {
			continue
		}
		rx.finalized = true
		actual := "none"
		var success bool
		switch p.outcome {
		case "accept":
			actual = "none"
			success = true
		case "skip", "cancel", "bypass":
			actual = "prune_branch"
			success = true
		case "supersede":
			actual = "rewire"
			if strings.Contains(strings.ToLower(p.reason), "split") {
				actual = "split_task"
			}
			success = true
		default:
			actual = "rewire"
			success = false
		}
		st.recordOutcome(rx.source, decisions.Outcome{
			DecisionID:     rx.decisionID,
			Hook:           decisions.HookDAGReflex,
			BaselineLabel:  rx.baselineLabel,
			ActualLabel:    actual,
			OutcomeSuccess: jevBoolPtr(success),
			Notes:          fmt.Sprintf("task_finalized=%s", p.outcome),
		})
	}

	// 3. dissent_triage correlation.
	if dt := st.dissentTriages[tk]; dt != nil && !dt.finalized {
		dt.finalized = true
		var actual string
		var success bool
		switch p.outcome {
		case "accept":
			success = true
			switch {
			case p.generation == dt.generation && !dt.escalated:
				actual = "override_accept"
			case dt.escalated:
				actual = "escalate_witness"
			default:
				actual = "rework"
			}
		case "incomplete":
			actual = "escalate_witness"
			success = false
		default:
			actual = "reject_or_abort"
			success = false
		}
		st.recordOutcome(dt.source, decisions.Outcome{
			DecisionID:     dt.decisionID,
			Hook:           decisions.HookDissentTriage,
			BaselineLabel:  dt.baseline,
			ActualLabel:    actual,
			OutcomeSuccess: jevBoolPtr(success),
			Notes:          fmt.Sprintf("finalized outcome=%s gen=%d dissent_gen=%d", p.outcome, p.generation, dt.generation),
		})
	}

	// 4. branch_prune correlation.
	if bp := st.branchByTask[tk]; bp != nil && !bp.finalized {
		bp.finalized = true
		var actual string
		var success bool
		switch p.outcome {
		case "accept":
			actual = "keep"
			success = true
			if bp.specGroup != "" {
				st.specWinners[p.swarmID+"|"+bp.specGroup] = p.taskName
			}
		case "supersede", "bypass":
			actual = "prune_lost"
			success = true
		case "skip":
			actual = "escalate"
			success = true
		default:
			actual = "prune_stalled"
			success = false
		}
		st.recordOutcome(bp.source, decisions.Outcome{
			DecisionID:     bp.decisionID,
			Hook:           decisions.HookBranchPrune,
			BaselineLabel:  bp.baseline,
			ActualLabel:    actual,
			OutcomeSuccess: jevBoolPtr(success),
			Notes:          fmt.Sprintf("branch task finalized=%s", p.outcome),
		})
	}

	// 5. wake_router correlation when task progresses cleanly.
	if p.outcome == "accept" {
		for _, wk := range st.wakeRouters[p.swarmID] {
			if wk.finalized {
				continue
			}
			if wk.author == p.assignee || wk.author == p.caller {
				wk.finalized = true
				st.recordOutcome(wk.source, decisions.Outcome{
					DecisionID:     wk.decisionID,
					Hook:           decisions.HookWakeRouter,
					BaselineLabel:  wk.baseline,
					ActualLabel:    wk.baseline,
					OutcomeSuccess: jevBoolPtr(true),
					Notes:          fmt.Sprintf("task %s accepted", p.taskName),
				})
			}
		}
	}

	// 6. plan_lint batch progress correlation.
	st.updateBatchPlanOnTaskFinalize(p.swarmID, p.taskName, p.outcome)
}

func (st *jevHookState) handleTasksBypassed(p *jevTasksBypassedPayload) {
	for _, tn := range p.tasks {
		st.handleTaskFinalized(&jevTaskFinalizedPayload{
			swarmID:  p.swarmID,
			taskName: tn,
			outcome:  "bypass",
			reason:   "auto_bypassed downstream of " + p.byTask,
		})
	}
}

func (st *jevHookState) updateBatchPlanOnTaskFinalize(swarmID, taskName, outcome string) {
	if st.runner == nil {
		return
	}
	isFailure := outcome != "accept"
	for _, bp := range st.batchPlans[swarmID] {
		if bp.finalized || !bp.pending[taskName] {
			continue
		}
		delete(bp.pending, taskName)
		if isFailure {
			bp.failed = true
		}
		if len(bp.pending) == 0 || bp.failed {
			bp.finalized = true
			ok := !bp.failed && !bp.mutated
			lbl := "true"
			if !ok {
				lbl = "false"
			}
			st.recordOutcome(bp.source, decisions.Outcome{
				DecisionID:     bp.decisionID,
				Hook:           decisions.HookPlanLint,
				BaselineLabel:  "true",
				BaselineBool:   jevBoolPtr(true),
				ActualLabel:    lbl,
				ActualBool:     jevBoolPtr(ok),
				OutcomeSuccess: jevBoolPtr(ok),
				Notes:          fmt.Sprintf("batch task=%s outcome=%s mutated=%t", taskName, outcome, bp.mutated),
			})
		}
	}
}

func (st *jevHookState) correlateOpenDAGReflexTask(tk jevTaskKey, actual string, success bool, note string) {
	if st.runner == nil {
		return
	}
	for _, rx := range st.dagReflexes[tk] {
		if rx.finalized {
			continue
		}
		rx.finalized = true
		st.recordOutcome(rx.source, decisions.Outcome{
			DecisionID:     rx.decisionID,
			Hook:           decisions.HookDAGReflex,
			BaselineLabel:  rx.baselineLabel,
			ActualLabel:    actual,
			OutcomeSuccess: jevBoolPtr(success),
			Notes:          note,
		})
	}
}

func (st *jevHookState) correlateOpenDAGReflexSwarm(swarmID, actual string, success bool, note string) {
	if st.runner == nil {
		return
	}
	for tk, rxList := range st.dagReflexes {
		if tk.swarmID != swarmID {
			continue
		}
		for _, rx := range rxList {
			if rx.finalized {
				continue
			}
			rx.finalized = true
			st.recordOutcome(rx.source, decisions.Outcome{
				DecisionID:     rx.decisionID,
				Hook:           decisions.HookDAGReflex,
				BaselineLabel:  rx.baselineLabel,
				ActualLabel:    actual,
				OutcomeSuccess: jevBoolPtr(success),
				Notes:          note,
			})
		}
	}
}

func (st *jevHookState) markSwarmPlanMutated(swarmID, note string) {
	if st.runner == nil {
		return
	}
	for _, pl := range st.swarmPlans[swarmID] {
		if pl.finalized {
			continue
		}
		pl.mutated = true
		pl.finalized = true
		st.recordOutcome(pl.source, decisions.Outcome{
			DecisionID:     pl.decisionID,
			Hook:           decisions.HookPlanLint,
			BaselineLabel:  "true",
			BaselineBool:   jevBoolPtr(true),
			ActualLabel:    "false",
			ActualBool:     jevBoolPtr(false),
			OutcomeSuccess: jevBoolPtr(false),
			Notes:          note,
		})
	}
	for _, bp := range st.batchPlans[swarmID] {
		if bp.finalized {
			continue
		}
		bp.mutated = true
		bp.finalized = true
		st.recordOutcome(bp.source, decisions.Outcome{
			DecisionID:     bp.decisionID,
			Hook:           decisions.HookPlanLint,
			BaselineLabel:  "true",
			BaselineBool:   jevBoolPtr(true),
			ActualLabel:    "false",
			ActualBool:     jevBoolPtr(false),
			OutcomeSuccess: jevBoolPtr(false),
			Notes:          note,
		})
	}
}

func (st *jevHookState) handleBoardLifecycle(p *jevBoardLifecyclePayload) {
	switch p.action {
	case "task_claimed":
		if p.taskName != "" && p.author != "" {
			st.memberTasks[p.swarmID+"|"+p.author] = p.taskName
			st.taskAssignees[jevTaskKey{swarmID: p.swarmID, taskName: p.taskName}] = p.author
		}
		if st.runner != nil {
			for _, wk := range st.wakeRouters[p.swarmID] {
				if wk.finalized {
					continue
				}
				wk.finalized = true
				actual := wk.baseline
				if wk.baseline == "defer_silent" {
					actual = "normal"
				}
				st.recordOutcome(wk.source, decisions.Outcome{
					DecisionID:     wk.decisionID,
					Hook:           decisions.HookWakeRouter,
					BaselineLabel:  wk.baseline,
					ActualLabel:    actual,
					OutcomeSuccess: jevBoolPtr(true),
					Notes:          "follow-up claim by " + p.author,
				})
			}
		}

	case "model_escalated":
		if st.runner == nil {
			return
		}
		var taskNames []string
		if p.activeTaskHint != "" {
			taskNames = append(taskNames, p.activeTaskHint)
		} else if p.taskName != "" {
			taskNames = append(taskNames, p.taskName)
		} else if len(p.mentions) > 0 {
			if tn := st.memberTasks[p.swarmID+"|"+p.mentions[0]]; tn != "" {
				taskNames = append(taskNames, tn)
			}
		}
		escTier := p.toModelTier
		escRank := p.toModelRank
		if escTier == "" && escRank > 0 {
			escTier = CostTierFromRank(escRank)
		}
		for _, tn := range taskNames {
			tk := jevTaskKey{swarmID: p.swarmID, taskName: tn}
			if cr := st.costRouters[tk]; cr != nil && !cr.finalized {
				if escRank > cr.escalatedRank {
					cr.escalatedRank = escRank
					cr.escalatedTier = escTier
				}
				st.recordOutcome(cr.source, decisions.Outcome{
					DecisionID:     cr.decisionID,
					Hook:           decisions.HookCostRouter,
					BaselineLabel:  cr.baselineTier,
					ActualLabel:    nonEmpty(escTier, CostTierCritical),
					OutcomeSuccess: jevBoolPtr(false),
					Notes:          "model_escalated: " + truncateText(p.text, 120),
				})
			}
			for _, rx := range st.dagReflexes[tk] {
				if !rx.finalized {
					rx.escalated = true
				}
			}
			if dt := st.dissentTriages[tk]; dt != nil && !dt.finalized {
				dt.escalated = true
				st.recordOutcome(dt.source, decisions.Outcome{
					DecisionID:     dt.decisionID,
					Hook:           decisions.HookDissentTriage,
					BaselineLabel:  dt.baseline,
					ActualLabel:    "escalate_witness",
					OutcomeSuccess: jevBoolPtr(false),
					Notes:          "model_escalated during rework",
				})
			}
		}

	case "task_skipped", "task_superseded", "task_cancelled":
		outc := "skip"
		if p.action == "task_superseded" {
			outc = "supersede"
		} else if p.action == "task_cancelled" {
			outc = "cancel"
		}
		if p.taskName != "" {
			st.handleTaskFinalized(&jevTaskFinalizedPayload{
				swarmID:  p.swarmID,
				taskName: p.taskName,
				caller:   p.author,
				outcome:  outc,
				reason:   p.text,
			})
		}
		if len(p.childTaskNames) > 0 {
			st.handleTasksBypassed(&jevTasksBypassedPayload{
				swarmID: p.swarmID,
				byTask:  p.taskName,
				tasks:   p.childTaskNames,
			})
		}

	case "task_split", "task_rewired", "task_updated", "spec_defect_routed":
		st.markSwarmPlanMutated(p.swarmID, fmt.Sprintf("mid_flight_%s(%s)", p.action, p.taskName))
		if p.taskName != "" {
			actual := "rewire"
			if p.action == "task_split" {
				actual = "split_task"
			}
			st.correlateOpenDAGReflexTask(jevTaskKey{swarmID: p.swarmID, taskName: p.taskName}, actual, true, p.action)
		}
		if p.action == "task_split" && p.taskName != "" {
			st.handleTaskFinalized(&jevTaskFinalizedPayload{
				swarmID:  p.swarmID,
				taskName: p.taskName,
				caller:   p.author,
				outcome:  "supersede",
				reason:   "split into subtasks",
			})
		}

	case "auto_paused":
		st.markSwarmPlanMutated(p.swarmID, "auto_paused: "+truncateText(p.text, 120))
		st.correlateOpenDAGReflexSwarm(p.swarmID, "rewire", false, "swarm auto_paused")

	case "swarm_pruned", "child_swarm_pruned":
		childID := p.swarmID
		if p.action == "child_swarm_pruned" && p.meta != nil && p.meta["child_swarm_id"] != "" {
			childID = p.meta["child_swarm_id"]
		}
		disp := classifyPruneDisposition(p.meta, p.text, p.keepPartial)
		if info := st.childInfo[childID]; info != nil {
			info.done = true
		}
		if st.runner != nil {
			if bp := st.branchByChild[childID]; bp != nil && !bp.finalized {
				bp.finalized = true
				st.recordOutcome(bp.source, decisions.Outcome{
					DecisionID:     bp.decisionID,
					Hook:           decisions.HookBranchPrune,
					BaselineLabel:  bp.baseline,
					ActualLabel:    disp,
					OutcomeSuccess: jevBoolPtr(disp == "escalate" || disp == "prune_lost"),
					Notes:          fmt.Sprintf("%s disposition=%s", p.action, disp),
				})
			}
			for tk, bp := range st.branchByTask {
				if bp.finalized {
					continue
				}
				if tk.swarmID == childID || bp.childSwarmID == childID {
					bp.finalized = true
					st.recordOutcome(bp.source, decisions.Outcome{
						DecisionID:     bp.decisionID,
						Hook:           decisions.HookBranchPrune,
						BaselineLabel:  bp.baseline,
						ActualLabel:    disp,
						OutcomeSuccess: jevBoolPtr(disp == "escalate" || disp == "prune_lost"),
						Notes:          fmt.Sprintf("%s disposition=%s", p.action, disp),
					})
				}
			}
		}
		for _, pl := range st.swarmPlans[childID] {
			if pl.finalized {
				continue
			}
			pl.finalized = true
			if st.runner != nil {
				st.recordOutcome(pl.source, decisions.Outcome{
					DecisionID:     pl.decisionID,
					Hook:           decisions.HookPlanLint,
					BaselineLabel:  "true",
					BaselineBool:   jevBoolPtr(true),
					ActualLabel:    "false",
					ActualBool:     jevBoolPtr(false),
					OutcomeSuccess: jevBoolPtr(false),
					Notes:          "swarm pruned: " + truncateText(p.text, 120),
				})
			}
		}

	case "swarm_completed", "swarm_cancelled":
		ok := p.action == "swarm_completed"
		if info := st.childInfo[p.swarmID]; info != nil && !info.done {
			info.done = true
			if ok && st.parentWinners[info.parentSwarmID] == "" {
				st.parentWinners[info.parentSwarmID] = p.swarmID
			}
		}
		if st.runner == nil {
			return
		}
		actualPlanLbl := "true"
		if !ok {
			actualPlanLbl = "false"
		}
		for _, pl := range st.swarmPlans[p.swarmID] {
			if pl.finalized {
				continue
			}
			pl.finalized = true
			finalOK := ok && !pl.mutated
			finalLbl := "true"
			if !finalOK {
				finalLbl = "false"
			}
			st.recordOutcome(pl.source, decisions.Outcome{
				DecisionID:     pl.decisionID,
				Hook:           decisions.HookPlanLint,
				BaselineLabel:  "true",
				BaselineBool:   jevBoolPtr(true),
				ActualLabel:    finalLbl,
				ActualBool:     jevBoolPtr(finalOK),
				OutcomeSuccess: jevBoolPtr(finalOK),
				Notes:          fmt.Sprintf("%s mutated=%t", p.action, pl.mutated),
			})
		}
		for _, bp := range st.batchPlans[p.swarmID] {
			if bp.finalized {
				continue
			}
			bp.finalized = true
			finalOK := ok && !bp.failed && !bp.mutated
			finalLbl := actualPlanLbl
			if !finalOK {
				finalLbl = "false"
			}
			st.recordOutcome(bp.source, decisions.Outcome{
				DecisionID:     bp.decisionID,
				Hook:           decisions.HookPlanLint,
				BaselineLabel:  "true",
				BaselineBool:   jevBoolPtr(true),
				ActualLabel:    finalLbl,
				ActualBool:     jevBoolPtr(finalOK),
				OutcomeSuccess: jevBoolPtr(finalOK),
				Notes:          p.action,
			})
		}
		disp := "keep"
		if !ok {
			disp = "prune_stalled"
		}
		if br := st.branchByChild[p.swarmID]; br != nil && !br.finalized {
			br.finalized = true
			st.recordOutcome(br.source, decisions.Outcome{
				DecisionID:     br.decisionID,
				Hook:           decisions.HookBranchPrune,
				BaselineLabel:  br.baseline,
				ActualLabel:    disp,
				OutcomeSuccess: jevBoolPtr(ok),
				Notes:          p.action,
			})
		}
		for tk, br := range st.branchByTask {
			if tk.swarmID == p.swarmID && !br.finalized {
				br.finalized = true
				st.recordOutcome(br.source, decisions.Outcome{
					DecisionID:     br.decisionID,
					Hook:           decisions.HookBranchPrune,
					BaselineLabel:  br.baseline,
					ActualLabel:    disp,
					OutcomeSuccess: jevBoolPtr(ok),
					Notes:          p.action,
				})
			}
		}
		for _, wk := range st.wakeRouters[p.swarmID] {
			if wk.finalized {
				continue
			}
			wk.finalized = true
			st.recordOutcome(wk.source, decisions.Outcome{
				DecisionID:     wk.decisionID,
				Hook:           decisions.HookWakeRouter,
				BaselineLabel:  wk.baseline,
				ActualLabel:    wk.baseline,
				OutcomeSuccess: jevBoolPtr(ok),
				Notes:          p.action,
			})
		}
	}
}

func classifyPruneDisposition(meta map[string]string, text string, keepPartial bool) string {
	var parts []string
	if keepPartial {
		return "escalate"
	}
	if meta != nil {
		if d := strings.ToLower(strings.TrimSpace(meta["disposition"])); d != "" {
			switch d {
			case "keep", "prune_lost", "prune_stalled", "escalate":
				return d
			case "keep_partial", "partial":
				return "escalate"
			}
			parts = append(parts, d)
		}
		if r := strings.ToLower(strings.TrimSpace(meta["reason"])); r != "" {
			parts = append(parts, r)
		}
	}
	parts = append(parts, strings.ToLower(text))
	joined := strings.Join(parts, " ")
	switch {
	case containsAny(joined, "keep_partial", "escalate", "partial"):
		return "escalate"
	case containsAny(joined, "lost", "loser", "winner", "supersed", "competing", "parent_swarm_completed"):
		return "prune_lost"
	default:
		return "prune_stalled"
	}
}

func extractPermSpecDetails(spec map[string]any) (toolName, command, summary, rawJSON string) {
	if len(spec) == 0 {
		return "", "", "", ""
	}
	b, _ := json.Marshal(spec)
	rawJSON = string(b)

	findStr := func(keys ...string) string {
		for _, k := range keys {
			if v, ok := spec[k]; ok {
				if s, isStr := v.(string); isStr && strings.TrimSpace(s) != "" {
					return strings.TrimSpace(s)
				}
			}
		}
		return ""
	}
	toolName = findStr("tool", "tool_name", "toolName", "kind", "type")
	command = findStr("command", "cmd", "command_line", "commandLine", "runCommand")
	summary = findStr("summary", "action", "description", "path", "file", "target", "url")
	if command == "" {
		// Inspect common nested permission spec shapes without panicking.
		for _, nestedKey := range []string{"runCommand", "run_command", "writeToFile", "write_to_file", "commandSpec"} {
			if sub, ok := spec[nestedKey].(map[string]any); ok {
				if toolName == "" {
					toolName = nestedKey
				}
				if c, ok := sub["commandLine"].(string); ok && strings.TrimSpace(c) != "" {
					command = strings.TrimSpace(c)
				} else if c, ok := sub["command"].(string); ok && strings.TrimSpace(c) != "" {
					command = strings.TrimSpace(c)
				}
				if summary == "" {
					if p, ok := sub["targetFile"].(string); ok && strings.TrimSpace(p) != "" {
						summary = strings.TrimSpace(p)
					} else if p, ok := sub["path"].(string); ok && strings.TrimSpace(p) != "" {
						summary = strings.TrimSpace(p)
					}
				}
			}
		}
	}
	return toolName, command, summary, rawJSON
}
