package swarm

import (
	"log"
	"slices"
	"strconv"

	"github.com/WillBeebe/nectere/v2/internal/codexmodel"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func memoryRoot(ls *liveSwarm) string {
	if lin := ls.aggregate.Lineage(); lin != nil && lin.RootSwarmID != "" {
		return lin.RootSwarmID
	}
	return nonEmpty(ls.rootSwarmID, ls.swarmID)
}

// The Codex driver supports an effort on turn/start. Keep the existing
// checkpoint, member preferences and future turns unchanged. The host
// catalog must explicitly support the adjacent effort.
func memoryEffort(models []lsclient.ModelInfo, current, tier string, delta int) string {
	base, effort := codexmodel.SplitEffort(current)
	levels := []string{"low", "medium", "high", "xhigh"}
	i := slices.Index(levels, effort)
	floor, ok := map[string]int{"trivial": 0, "standard": 1, "complex": 2, "critical": 3}[tier]
	if !ok || i < 0 || (delta != 1 && delta != -1) || i+delta < floor || i+delta >= len(levels) {
		return current
	}
	for _, model := range models {
		if model.ModelEnum == base && slices.Contains(model.SupportedReasoningEfforts, levels[i+delta]) {
			return base + ":" + levels[i+delta]
		}
	}
	return current
}

func (m *Manager) memoryWakeModelLocked(ls *liveSwarm, t *TaskRecord, member *MemberRecord, current string, meta map[string]string) string {
	if m.memory == nil || !m.memory.trial || t.Generation != 0 || member == nil ||
		member.Role != RoleWorker || member.ExplicitModelPin || isMemberProtectedFromStartTaper(member) ||
		m.modelHost().Name != harness.HostCodex {
		return current
	}
	p := m.dynamicModel.effectivePolicyLocked(ls)
	backend, src := m.taperBackendLocked(ls)
	if !p.StartRoutingEnabled || !isTaperActuatingMode(p.Mode) || p.TreatmentPct != 100 || !backend.Resident || src != DecisionTrafficSourceLive {
		return current
	}
	meta["duration_start_evaluated"] = "true"
	if m.memory.rework {
		// Both arms get the same pre-submission forecast. Only a flagged
		// assisted first turn receives a check and a possible upward step.
		if !t.ReadOnly || t.CostTier != "trivial" || ls.depth != 0 || t.Name != "repair" {
			return current
		}
		risk, flag := rework.Predict(t.Purpose)
		if risk == 0 {
			return current
		}
		meta["rework_model"] = rework.Version()
		meta["rework_risk_bps"] = strconv.Itoa(risk)
		meta["rework_flag"] = strconv.FormatBool(flag)
		if m.memory.adaptive {
			return m.adaptiveRepairLocked(ls, t, current, flag, meta)
		}
		if !flag || ls.memoryArm != experience.AssistArm {
			return current
		}
		meta["rework_check"] = "true"
		next := memoryEffort(m.recoveryModelsSnapshot(), current, t.CostTier, 1)
		if next != current {
			meta["rework_effort_requested"] = "true"
			meta["duration_effort_requested"] = "true"
		}
		return next
	}
	if ls.memoryArm != experience.AssistArm {
		return current
	}
	f := m.taskForecastLocked(ls, t)
	delta := memoryPrior(f, t.ReadOnly, true, t.GraphDifficultyPrior) - t.GraphDifficultyPrior
	next := memoryEffort(m.recoveryModelsSnapshot(), current, t.CostTier, delta)
	if next != current {
		meta["duration_effort_requested"] = "true"
		if delta < 0 {
			meta["duration_prior_lowered"] = "true"
		} else {
			meta["duration_prior_raised"] = "true"
		}
	}
	return next
}

// Called once, after successful registration and before publishing a new
// root. Only the assisted arm may act on the selected prediction.
func (m *Manager) enrollMemoryTrial(ls *liveSwarm) {
	if m.memory == nil || !m.memory.trial || ls.taskMemory == nil || ls.depth != 0 || ls.memoryArm != "" || m.dynamicModel == nil {
		return
	}
	p := m.dynamicModel.effectivePolicyLocked(ls)
	if !p.StartRoutingEnabled || !isTaperActuatingMode(p.Mode) || p.TreatmentPct != 100 {
		return
	}
	backend, source := m.taperBackendLocked(ls)
	if !backend.Resident || source != DecisionTrafficSourceLive {
		return
	}
	arm, _ := AssignExperimentArmForExperiment(experience.TrialID, ls.swarmID, 50)
	assigned, err := m.memory.store.Assign(ls.swarmID, ls.aggregate.CreatedAt(), ls.taskMemory.Forecast(0, 0).Samples, arm == TaperArmTreatment)
	if err != nil {
		log.Print("cogitamus: enrollment failed, continuing without assistance")
		return
	}
	ls.memoryArm = assigned
}

// Commit actual start exposure to the existing durable claim event.
// A raised input does not imply the chosen worker changed.
func (m *Manager) annotateTrialLocked(ls *liveSwarm, t *TaskRecord, meta map[string]string) {
	if ls.memoryArm == "" {
		return
	}
	meta["duration_trial"] = experience.TrialID
	meta["duration_arm"] = ls.memoryArm
	if c := m.dynamicModel; c != nil {
		c.mu.Lock()
		defer c.mu.Unlock()
		trial := c.trials[taperTaskKey{swarmID: ls.swarmID, taskName: t.Name}]
		if trial != nil && trial.Generation == 1 && trial.StartDecisionID != "" {
			meta["duration_start_evaluated"] = "true"
			if trial.DurationDelta > 0 {
				meta["duration_prior_raised"] = "true"
			} else if trial.DurationDelta < 0 {
				meta["duration_prior_lowered"] = "true"
			}
			if trial.StartSwitched {
				meta["duration_start_switched"] = "true"
			}
		}
	}
}

func trialOutcome(s *SwarmSnapshot) experience.Outcome {
	out := experience.Outcome{Finished: s.UpdatedAt, Completed: s.Status == SwarmStatusCompleted}
	for _, t := range s.Tasks {
		if t == nil || t.Generation == 0 {
			continue
		}
		out.Tasks++
		if t.Status == TaskStatusAccepted {
			out.Accepted++
			if t.Generation == 1 && t.CodeReworkCount == 0 {
				out.FirstPass++
			}
		}
		out.InfraRetries += t.InfraRetryCount
		out.CodeReworks += t.CodeReworkCount
		reworks := t.CodeReworkCount
		if reworks == 0 && t.Generation > 1 {
			reworks = max(0, int(t.Generation)-1-t.InfraRetryCount)
		}
		if reworks > 0 {
			out.Reworked++
			out.Reworks += reworks
		}
	}
	return out
}

// Persist no task IDs, local paths, model names, prompts or report text.
// Each terminal member contributes once. Its root supplies the wall clock.
func (m *Manager) finishMemoryTrial(ls *liveSwarm, s *SwarmSnapshot) {
	if ls.memoryArm == "" || m.memory == nil || !m.memory.trial {
		return
	}
	out := trialOutcome(s)
	root := s.SwarmID
	if s.Lineage != nil && s.Lineage.RootSwarmID != "" {
		root = s.Lineage.RootSwarmID
	}
	entries, err := ls.stateStore.QueryBoard(BoardPageQuery{Action: "task_claimed"})
	if err != nil {
		out.MissingBoard++
	} else {
		for _, e := range entries {
			if e.Meta["duration_trial"] != experience.TrialID || e.Meta["duration_arm"] != ls.memoryArm {
				continue
			}
			if e.Meta["duration_start_evaluated"] == "true" {
				out.Evaluated++
			}
			if m.memory.adaptive && e.Meta["adaptive_lane"] != "" {
				out.RepairLane = e.Meta["adaptive_lane"]
			}
			if e.Meta["duration_prior_raised"] == "true" {
				out.Raised++
			}
			if e.Meta["duration_prior_lowered"] == "true" {
				out.Lowered++
			}
			if e.Meta["duration_start_switched"] == "true" {
				out.Switched++
			}
			if e.Meta["duration_effort_requested"] == "true" {
				out.EffortRequested++
			}
		}
	}
	if err = m.memory.store.Record(root, s.SwarmID, out); err != nil {
		log.Print("cogitamus: failed to record a routing trial outcome")
	}
}
