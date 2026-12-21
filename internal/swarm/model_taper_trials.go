package swarm

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/codevents"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (c *dynamicModelController) onBlackboardPut(entry BlackboardEntry) {
	if c == nil || entry.SwarmID == "" {
		return
	}
	if entry.Kind != BlackboardKindContract && entry.Kind != BlackboardKindInterfaceReservation {
		return
	}
	ls, err := c.mgr.getLiveShallow(entry.SwarmID)
	if err != nil || ls == nil {
		return
	}
	author := normalizeMemberName(entry.Author)
	var affectedTasks []string
	ls.mu.RLock()
	if ls.aggregate.Hydrated() {
		tasks := ls.aggregate.Tasks()
		for _, tn := range ls.aggregate.TaskOrder() {
			t := tasks[tn]
			if t == nil {
				continue
			}
			if author != "" && t.Assignee == author && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) {
				affectedTasks = append(affectedTasks, t.Name)
				continue
			}
			if len(entry.Files) > 0 && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) {
				for _, ef := range entry.Files {
					if slices.Contains(t.OwnedPaths, ef) {
						affectedTasks = append(affectedTasks, t.Name)
						break
					}
				}
			}
		}
	}
	ls.mu.RUnlock()

	if len(affectedTasks) == 0 {
		return
	}
	c.mu.Lock()
	if c.taskContracts == nil {
		c.taskContracts = make(map[taperTaskKey]bool)
	}
	for _, tn := range affectedTasks {
		k := taperTaskKey{swarmID: entry.SwarmID, taskName: tn}
		c.taskContracts[k] = true
		if st := c.trials[k]; st != nil {
			st.ContractPosted = true
		}
	}
	c.mu.Unlock()
}

func (c *dynamicModelController) onTaskClaimedLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord) {
	if c == nil || c.mgr == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil || mem == nil {
		return
	}
	if backend, _ := c.mgr.taperBackendLocked(ls); !backend.Available() {
		return
	}
	pol := c.effectivePolicyLocked(ls)
	if !isTaperEnabledMode(pol.Mode) || isMemberProtectedFromStartTaper(mem) || isMemberHardPinnedFromTaper(mem) {
		return
	}
	cat, cpGroup := classifyTaperCategoryAndGroup(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested, rec.ReadOnly, pol.AllowLiteTail)
	if cat == "" {
		return
	}

	swarmID := ls.aggregate.SwarmID()
	key := taperTaskKey{swarmID: swarmID, taskName: rec.Name}
	now := c.nowUTC()

	curUsage, _, isRemote := c.currentMemberTokenUsageForTask(ls, mem, rec.Name, rec.Generation)

	c.mu.Lock()
	c.clearPendingSwitchForTaskLocked(swarmID, rec.Name)
	startKey := taperStartKey{swarmID: swarmID, taskName: rec.Name, memberName: mem.Name}
	prep := c.preparedStarts[startKey]
	for k := range c.preparedStarts {
		if k.swarmID == swarmID && k.taskName == rec.Name {
			delete(c.preparedStarts, k)
		}
	}
	existing := c.trials[key]
	expID := EffectiveExperimentID(pol)
	if existing != nil && !existing.Finalized && strings.TrimSpace(existing.ExperimentID) != "" {
		expID = existing.ExperimentID
	} else if prep != nil && strings.TrimSpace(prep.ExperimentID) != "" {
		expID = prep.ExperimentID
	}
	arm, _ := AssignExperimentArmForExperiment(expID, swarmID+":"+rec.Name, pol.TreatmentPct)
	if existing == nil || existing.Finalized {
		initEnum := nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
		existing = &taperTrialState{
			SwarmID:              swarmID,
			TaskName:             rec.Name,
			MemberName:           mem.Name,
			ConvID:               mem.ConversationID,
			ExperimentID:         expID,
			Category:             cat,
			CheckpointGroup:      cpGroup,
			Arm:                  arm,
			Mode:                 pol.Mode,
			Strategy:             strategyForCategory(cat),
			InitialModel:         initEnum,
			FinalModel:           initEnum,
			CurrentEnum:          mem.ModelEnum,
			CurrentLabel:         mem.ModelLabel,
			CurrentRequested:     mem.ModelRequested,
			StartedAt:            now,
			LastAccountedUsage:   curUsage,
			Generation:           rec.Generation,
			MaxCostTierRank:      ls.maxCostTierRankLocked(),
			GraphDifficultyPrior: rec.GraphDifficultyPrior,
			ReadOnly:             rec.ReadOnly,
			ContractPosted:       c.taskContracts[key] || mem.ContractPosted,
			IsRemote:             isRemote,
		}
		if prep != nil && prep.Category == cat && prep.CheckpointGroup == cpGroup {
			existing.StartProfile = prep.StartProfile
			existing.BaselineProfile = prep.BaselineProfile
			existing.StartDecisionID = prep.StartDecisionID
			existing.InitialDifficulty = prep.InitialDifficulty
			existing.Notes = prep.Notes
			existing.StartSwitched = prep.Applied
			existing.StartExpectedTaper = prep.ExpectMidTaskTaper
			existing.DurationDelta = prep.DurationDelta
			if ev, ok := buildStartSwitchEvent(prep, now); ok {
				existing.InitialModel = prep.AppliedFromModel
				existing.Switches = append(existing.Switches, ev)
			}
		} else {
			existing.StartProfile = baselineStartProfileForModel(cat, cpGroup, mem.ModelEnum, mem.ModelLabel, mem.ModelRequested)
			existing.BaselineProfile = existing.StartProfile
		}
		c.trials[key] = existing
	} else {
		// Rework generation on existing trial: preserve InitialModel, Switches, DissentCount, cost & TaskUsage totals.
		if existing.Generation != rec.Generation {
			existing.GraphMemory = cogitamus.Memory{}
			existing.SwitchesThisGen = 0
		}
		if isRemote {
			existing.IsRemote = true
		}
		if prep != nil && prep.Category == cat && prep.CheckpointGroup == cpGroup && prep.StartDecisionID != "" {
			if existing.StartDecisionID == "" {
				existing.StartProfile = prep.StartProfile
				existing.BaselineProfile = prep.BaselineProfile
				existing.StartDecisionID = prep.StartDecisionID
				existing.InitialDifficulty = prep.InitialDifficulty
				existing.StartSwitched = prep.Applied
				existing.StartExpectedTaper = prep.ExpectMidTaskTaper
				if existing.Notes == "" {
					existing.Notes = prep.Notes
				}
			} else if prep.StartDecisionID != existing.StartDecisionID &&
				!slices.ContainsFunc(existing.ExtraStartDecisions, func(sd taperStartDecisionRecord) bool {
					return sd.DecisionID == prep.StartDecisionID
				}) {
				existing.ExtraStartDecisions = append(existing.ExtraStartDecisions, taperStartDecisionRecord{
					DecisionID:      prep.StartDecisionID,
					StartProfile:    prep.StartProfile,
					BaselineProfile: prep.BaselineProfile,
					Generation:      rec.Generation,
					StartSwitched:   prep.Applied,
				})
			}
			if ev, ok := buildStartSwitchEvent(prep, now); ok &&
				!slices.ContainsFunc(existing.Switches, func(sw decisions.TaperSwitchEvent) bool {
					return sw.Action == taperActionStart && sw.DecisionID != "" && sw.DecisionID == ev.DecisionID
				}) {
				existing.Switches = append(existing.Switches, ev)
			}
		}
		existing.MemberName = mem.Name
		existing.ConvID = mem.ConversationID
		existing.Generation = rec.Generation
		existing.CurrentEnum = mem.ModelEnum
		existing.CurrentLabel = mem.ModelLabel
		existing.CurrentRequested = mem.ModelRequested
		existing.FinalModel = nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
		existing.LastAccountedUsage = curUsage
		existing.Reported = false
	}
	c.mu.Unlock()
}

func (c *dynamicModelController) onTaskReportedLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord, _ nex.WorkOutcome) {
	if c == nil || c.mgr == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil {
		return
	}
	key := taperTaskKey{swarmID: ls.aggregate.SwarmID(), taskName: rec.Name}
	curUsage, hasUsage, isRemote := c.currentMemberTokenUsageForTask(ls, mem, rec.Name, rec.Generation)

	c.mu.Lock()
	c.clearPendingSwitchForTaskLocked(key.swarmID, key.taskName)
	var refreshConvID string
	st := c.trials[key]
	if st != nil {
		st.Reported = true
		if mem != nil {
			st.FinalModel = nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
			st.CurrentEnum = mem.ModelEnum
			st.CurrentLabel = mem.ModelLabel
			st.CurrentRequested = mem.ModelRequested
			if mem.ContractPosted {
				st.ContractPosted = true
			}
		}
		if c.taskContracts[key] {
			st.ContractPosted = true
		}
		effectiveRemote := isRemote || st.IsRemote || isComlinkConvID(st.ConvID)
		if effectiveRemote {
			st.IsRemote = true
		}
		if hasUsage {
			delta := accountUsageDeltaLocked(st, curUsage, st.CurrentEnum, st.CurrentLabel, st.CurrentRequested, effectiveRemote)
			c.observeSwitchCacheLocked(st, curUsage, delta)
			if effectiveRemote && st.TaskUsage.InputTokens > 0 && st.TaskUsage.OutputTokens == 0 && st.TaskUsage.CacheReadTokens == 0 && st.TaskUsage.CacheWriteTokens == 0 && st.TaskUsage.ThinkingTokens == 0 {
				appendUniqueTrialNote(st, "remote_total_tokens_only")
			}
		}
		if st.HasPendingCacheObservation && !effectiveRemote && st.ConvID != "" && !activeconv.IsExecConvID(st.ConvID) {
			refreshConvID = st.ConvID
		}
	}
	c.mu.Unlock()
	if refreshConvID != "" {
		c.schedulePendingCacheObservationRefresh(key, refreshConvID)
	}
}

func (c *dynamicModelController) schedulePendingCacheObservationRefresh(key taperTaskKey, convID string) {
	if c == nil || c.mgr == nil || c.mgr.ls == nil || convID == "" || c.closed.Load() {
		return
	}
	up, ok := c.mgr.ls.(lsclient.TokenUsageProvider)
	if !ok {
		return
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		uCtx, cancel := context.WithTimeout(context.Background(), 1200*time.Millisecond)
		defer cancel()
		u, err := up.GetCascadeTokenUsage(uCtx, convID)
		if err != nil || u == nil {
			return
		}
		if c.mgr.usageTracker != nil {
			clamped := c.mgr.usageTracker.ApplyMonotonicUsage(convID, *u)
			u = &clamped
		}
		c.mu.Lock()
		if st := c.trials[key]; st != nil && !st.Finalized && st.HasPendingCacheObservation {
			delta := accountUsageDeltaLocked(st, *u, st.CurrentEnum, st.CurrentLabel, st.CurrentRequested, st.IsRemote)
			c.observeSwitchCacheLocked(st, *u, delta)
		}
		c.mu.Unlock()
	}()
}

func (c *dynamicModelController) onWitnessReviewLocked(ls *liveSwarm, rec *TaskRecord, witnessName string, effectiveDissent, isBlockPolicy, _ bool) {
	if c == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil {
		return
	}
	swarmID := ls.aggregate.SwarmID()
	key := taperTaskKey{swarmID: swarmID, taskName: rec.Name}

	if effectiveDissent {
		c.mu.Lock()
		if st := c.trials[key]; st != nil {
			st.DissentCount++
		}
		c.mu.Unlock()
	}
	if effectiveDissent && isBlockPolicy {
		c.applyDDPDeltaLocked(ls, rec, +1, fmt.Sprintf("blocking_dissent:@%s", witnessName), fmt.Sprintf("dissent:%s:%s:g%d", swarmID, rec.Name, rec.Generation))
	}
}

func (c *dynamicModelController) onTaskEscalatedLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord, reason string) {
	if c == nil || ls == nil || !ls.aggregate.Hydrated() {
		return
	}
	if rec == nil && mem != nil {
		for _, tn := range ls.aggregate.TaskOrder() {
			t := ls.aggregate.Task(tn)
			if t != nil && t.Assignee == mem.Name && (t.Status == TaskStatusActive || t.Status == TaskStatusRejected || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) {
				rec = t
				break
			}
		}
	}
	if rec == nil {
		return
	}
	swarmID := ls.aggregate.SwarmID()
	key := taperTaskKey{swarmID: swarmID, taskName: rec.Name}
	c.mu.Lock()
	if st := c.trials[key]; st != nil {
		st.EscalationCount++
		if mem != nil {
			st.FinalModel = nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
			st.CurrentEnum = mem.ModelEnum
			st.CurrentLabel = mem.ModelLabel
			st.CurrentRequested = mem.ModelRequested
		}
	}
	c.mu.Unlock()
	c.applyDDPDeltaLocked(ls, rec, +1, "escalation:"+reason, fmt.Sprintf("escalate:%s:%s:g%d", swarmID, rec.Name, rec.Generation))
}

func (c *dynamicModelController) applyDDPDeltaLocked(ls *liveSwarm, srcRec *TaskRecord, delta int, reason, dedupKey string) {
	if c == nil || ls == nil || !ls.aggregate.Hydrated() || srcRec == nil || delta == 0 {
		return
	}
	pol := c.effectivePolicyLocked(ls)
	if !isTaperEnabledMode(pol.Mode) || !pol.GraphPropagationEnabled {
		return
	}
	if dedupKey != "" {
		c.mu.Lock()
		seen := c.ddpSeen[dedupKey]
		if !seen {
			if c.ddpSeen == nil {
				c.ddpSeen = make(map[string]bool)
			}
			c.ddpSeen[dedupKey] = true
		}
		c.mu.Unlock()
		if seen {
			return
		}
	}

	now := c.nowUTC()
	srcNorm := sanitizeName(srcRec.Name)
	tasks := ls.aggregate.Tasks()
	for _, tn := range ls.aggregate.TaskOrder() {
		dt := tasks[tn]
		if dt == nil || dt.Name == srcRec.Name || IsTaskTerminalStatus(dt.Status) {
			continue
		}
		isDirect := false
		for _, dep := range dt.PendingDeps {
			up := nonEmpty(dep.TaskName, dep.Input)
			if sanitizeName(up) == srcNorm || up == srcRec.Name {
				isDirect = true
				break
			}
		}
		if !isDirect && srcRec.TaskID != "" {
			for _, pd := range dt.PinnedDeps {
				if pd.TaskID == srcRec.TaskID {
					isDirect = true
					break
				}
			}
		}
		if !isDirect {
			continue
		}
		oldPrior := dt.GraphDifficultyPrior
		newPrior, changed := routing.ClampDDPPrior(oldPrior, delta)
		if !changed {
			continue
		}
		if _, ok := ls.aggregate.SetTaskGraphDifficultyPrior(dt.Name, newPrior, now); !ok {
			continue
		}
		ls.dirtySet.MarkTask(dt.Name)
		ls.dirtySet.MarkMeta()
		_, _ = c.mgr.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "ddp_prior_updated",
			Author:   RoleCoordinator,
			TaskName: dt.Name,
			Channel:  "task:" + dt.Name,
			Text:     fmt.Sprintf("DDP updated %q GraphDifficultyPrior %+d -> %+d (from %q: %s)", dt.Name, oldPrior, newPrior, srcRec.Name, reason),
			Meta: map[string]string{
				"silent":      "true",
				"source_task": srcRec.Name,
				"delta":       fmt.Sprintf("%+d", delta),
				"old_prior":   strconv.Itoa(oldPrior),
				"new_prior":   strconv.Itoa(newPrior),
				"reason":      reason,
			},
		})
	}
}

func (c *dynamicModelController) onTaskFinalizedLocked(ls *liveSwarm, rec *TaskRecord, priorAssignee, outcome string, autoReclaim bool) {
	if c == nil || c.mgr == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil {
		return
	}
	swarmID := ls.aggregate.SwarmID()
	key := taperTaskKey{swarmID: swarmID, taskName: rec.Name}
	mem := ls.aggregate.Member(priorAssignee)

	// Autonomous zero-token kernel DDP:
	// - +1 on blocking dissent / reject / incomplete (deduped with witnessReviewLocked per gen)
	// - -1 on contract + clean gen-1 accept (no dissents, no escalations)
	switch outcome {
	case "accept":
		anyDissent := slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent })
		c.mu.Lock()
		st := c.trials[key]
		hasContract := c.taskContracts[key] || (mem != nil && mem.ContractPosted) || (st != nil && st.ContractPosted)
		hadEsc := st != nil && st.EscalationCount > 0
		c.mu.Unlock()
		if !hadEsc && mem != nil && mem.EscalationRung > 0 && mem.AnnealBlockedGen >= rec.Generation {
			hadEsc = true
		}
		if rec.Generation == 1 && !anyDissent && !hadEsc && hasContract {
			c.applyDDPDeltaLocked(ls, rec, -1, "contract_clean_gen1_accept", fmt.Sprintf("accept:%s:%s:g1", swarmID, rec.Name))
		}
	case "reject", "incomplete":
		c.applyDDPDeltaLocked(ls, rec, +1, "finalize_"+outcome, fmt.Sprintf("dissent:%s:%s:g%d", swarmID, rec.Name, rec.Generation))
	}

	// On intermediate AutoReclaim reject, rework continues on gen+1 — do not finalize trial yet.
	if outcome == "reject" && autoReclaim {
		return
	}

	backend, trafficSrc := c.mgr.taperBackendLocked(ls)
	if !backend.Available() {
		return
	}

	curUsage, hasUsage, isRemote := c.currentMemberTokenUsageForTask(ls, mem, rec.Name, rec.Generation)

	now := c.nowUTC()
	var payload *taperTrialFlushPayload

	c.mu.Lock()
	c.clearPendingSwitchForTaskLocked(swarmID, rec.Name)
	st := c.trials[key]
	if st != nil && !st.Finalized {
		st.Finalized = true
		st.CompletedAt = now
		if mem != nil {
			st.FinalModel = nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
			st.CurrentEnum = mem.ModelEnum
			st.CurrentLabel = mem.ModelLabel
			st.CurrentRequested = mem.ModelRequested
		}
		if st.FinalModel == "" {
			st.FinalModel = st.InitialModel
		}
		effectiveRemote := isRemote || st.IsRemote || isComlinkConvID(st.ConvID)
		if effectiveRemote {
			st.IsRemote = true
		}
		if hasUsage {
			delta := accountUsageDeltaLocked(st, curUsage, st.CurrentEnum, st.CurrentLabel, st.CurrentRequested, effectiveRemote)
			c.observeSwitchCacheLocked(st, curUsage, delta)
			if effectiveRemote && st.TaskUsage.InputTokens > 0 && st.TaskUsage.OutputTokens == 0 && st.TaskUsage.CacheReadTokens == 0 && st.TaskUsage.CacheWriteTokens == 0 && st.TaskUsage.ThinkingTokens == 0 {
				appendUniqueTrialNote(st, "remote_total_tokens_only")
			}
		}
		if effectiveRemote && st.TaskUsage.InputTokens == 0 && st.TaskUsage.OutputTokens == 0 && st.TaskUsage.CacheReadTokens == 0 {
			appendUniqueTrialNote(st, "remote_tokens_unavailable")
		}

		accepted := outcome == "accept"
		anyDissent := slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent })
		gen1Accepted := accepted && rec.Generation == 1 && !anyDissent && st.DissentCount == 0
		reworkCount := int(rec.Generation) - 1
		if reworkCount < 0 {
			reworkCount = 0
		}
		durationMs := int64(0)
		if !st.StartedAt.IsZero() && !st.CompletedAt.Before(st.StartedAt) {
			durationMs = st.CompletedAt.Sub(st.StartedAt).Milliseconds()
		}
		totalTok := st.TaskUsage.InputTokens + st.TaskUsage.OutputTokens + st.TaskUsage.CacheReadTokens
		if st.TotalModelCalls == 0 && (totalTok > 0 || st.TaskUsage.ThinkingTokens > 0 || st.TaskUsage.ModelCalls > 0) {
			st.TotalModelCalls = max(1, st.TaskUsage.ModelCalls)
		}

		trial := decisions.TaperTrial{
			TrialID:              fmt.Sprintf("%s:%s:%s:%s", st.ExperimentID, st.Category, st.SwarmID, st.TaskName),
			ExperimentID:         st.ExperimentID,
			Category:             st.Category,
			CheckpointGroup:      st.CheckpointGroup,
			Arm:                  st.Arm,
			SwarmID:              st.SwarmID,
			TaskName:             st.TaskName,
			Mode:                 st.Mode,
			Strategy:             st.Strategy,
			StartProfile:         st.StartProfile,
			InitialModel:         st.InitialModel,
			FinalModel:           st.FinalModel,
			StartDecisionID:      st.StartDecisionID,
			OutcomeStatus:        outcomeToTrialStatus(outcome),
			Notes:                st.Notes,
			Switches:             slices.Clone(st.Switches),
			StartedAt:            st.StartedAt,
			CompletedAt:          st.CompletedAt,
			CreatedAt:            st.CompletedAt,
			CostEstimateUSD:      st.CostEstimateUSD,
			InitialDifficulty:    st.InitialDifficulty,
			InterruptOverheadMs:  st.InterruptOverheadMs,
			DurationMs:           durationMs,
			TotalTokens:          totalTok,
			InputTokens:          st.TaskUsage.InputTokens,
			OutputTokens:         st.TaskUsage.OutputTokens,
			ThinkingTokens:       st.TaskUsage.ThinkingTokens,
			TotalModelCalls:      st.TotalModelCalls,
			HeavyModelCalls:      st.HeavyModelCalls,
			LightModelCalls:      st.LightModelCalls,
			SwitchCount:          len(st.Switches),
			ShadowSwitchCount:    st.ShadowSwitchCount,
			EscalationCount:      st.EscalationCount,
			Generation:           int(rec.Generation),
			DissentCount:         st.DissentCount,
			ReworkCount:          reworkCount,
			GraphDifficultyPrior: rec.GraphDifficultyPrior,
			Accepted:             accepted,
			Gen1Accepted:         gen1Accepted,
		}
		trial.CostValid = decisions.ComputeTaperTrialCostValidPtr(trial)

		isNonWorkTerminal := routing.IsNonWorkTerminalOutcome(outcome)
		midSwitches := countMidTaskSwitches(st.Switches)
		var outcomes []taperDecisionOutcome
		if st.StartDecisionID != "" {
			outcomes = append(outcomes, correlateStartDecisionOutcome(
				st.StartDecisionID, st.StartProfile, st.BaselineProfile, st.StartSwitched,
				outcome, accepted, gen1Accepted, isNonWorkTerminal,
				st.EscalationCount, midSwitches, rec.Generation,
			))
		}
		for _, sd := range st.ExtraStartDecisions {
			if sd.DecisionID == "" || sd.DecisionID == st.StartDecisionID {
				continue
			}
			outcomes = append(outcomes, correlateStartDecisionOutcome(
				sd.DecisionID, sd.StartProfile, sd.BaselineProfile, sd.StartSwitched,
				outcome, accepted, gen1Accepted, isNonWorkTerminal,
				st.EscalationCount, midSwitches, rec.Generation,
			))
		}
		var lastActuatedStepDownByGen map[uint64]int
		for i, dr := range st.TaperDecisionIDs {
			if dr.Actuated && (dr.Action == routing.ActionTaperThinking || dr.Action == routing.ActionTaperModel) {
				if lastActuatedStepDownByGen == nil {
					lastActuatedStepDownByGen = make(map[uint64]int)
				}
				lastActuatedStepDownByGen[dr.Generation] = i
			}
		}
		for i, dr := range st.TaperDecisionIDs {
			if dr.DecisionID == "" {
				continue
			}
			lastIdx, hasStepDown := lastActuatedStepDownByGen[dr.Generation]
			subsequentTaper := hasStepDown && lastIdx > i
			outcomes = append(outcomes, correlateMidTaperOutcome(
				dr, subsequentTaper, outcome, accepted, gen1Accepted, isNonWorkTerminal, st.EscalationCount, rec.Generation,
			))
		}

		payload = &taperTrialFlushPayload{
			Runner:   backend.Runner,
			ConvID:   st.ConvID,
			Member:   st.MemberName,
			CurEnum:  st.CurrentEnum,
			CurLabel: st.CurrentLabel,
			CurReq:   st.CurrentRequested,
			Trial:    trial,
			Outcomes: outcomes,
			HasTrial: true,
			IsRemote: effectiveRemote,
		}
	}
	c.mu.Unlock()

	if payload != nil {
		c.enqueueTrialFlush(payload, trafficSrc)
	}
}

func correlateStartDecisionOutcome(
	decisionID, startProfile, baselineProfile string, startSwitched bool,
	outcome string,
	accepted, gen1Accepted, isNonWorkTerminal bool,
	escalationCount, switchCount int,
	gen uint64,
) taperDecisionOutcome {
	res := routing.CorrelateStartOutcome(routing.StartOutcomeInput{
		DecisionID:        decisionID,
		StartProfile:      startProfile,
		BaselineProfile:   baselineProfile,
		Outcome:           outcome,
		Generation:        gen,
		EscalationCount:   escalationCount,
		MidSwitchCount:    switchCount,
		StartSwitched:     startSwitched,
		Accepted:          accepted,
		Gen1Accepted:      gen1Accepted,
		IsNonWorkTerminal: isNonWorkTerminal,
	})
	return taperDecisionOutcome{
		DecisionID:    res.DecisionID,
		Hook:          decisions.HookTaskStartRouter,
		BaselineLabel: res.BaselineLabel,
		ActualLabel:   res.ActualLabel,
		Success:       res.Success,
		Notes:         res.Notes,
	}
}

func correlateMidTaperOutcome(
	dr taperDecisionRecord,
	subsequentActuatedTaper bool,
	outcome string,
	accepted, gen1Accepted, isNonWorkTerminal bool,
	escalationCount int,
	gen uint64,
) taperDecisionOutcome {
	res := routing.CorrelateMidTaperOutcome(routing.MidTaperOutcomeInput{
		DecisionID:              dr.DecisionID,
		Action:                  dr.Action,
		BaselineAction:          dr.BaselineAction,
		FromModel:               dr.FromModel,
		ToModel:                 dr.ToModel,
		Outcome:                 outcome,
		Generation:              gen,
		EscalationCount:         escalationCount,
		Actuated:                dr.Actuated,
		SubsequentActuatedTaper: subsequentActuatedTaper,
		Accepted:                accepted,
		Gen1Accepted:            gen1Accepted,
		IsNonWorkTerminal:       isNonWorkTerminal,
	})
	return taperDecisionOutcome{
		DecisionID:    res.DecisionID,
		Hook:          decisions.HookModelTaper,
		BaselineLabel: res.BaselineLabel,
		ActualLabel:   res.ActualLabel,
		Success:       res.Success,
		Notes:         res.Notes,
	}
}

func outcomeToTrialStatus(outcome string) string {
	return routing.OutcomeToTrialStatus(outcome)
}

func (c *dynamicModelController) enqueueTrialFlush(payload *taperTrialFlushPayload, trafficSrc string) {
	if c == nil || payload == nil || payload.Runner == nil || c.closed.Load() {
		return
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		for _, out := range payload.Outcomes {
			okCopy := out.Success
			outcome := annotateOutcomeTrafficSource(decisions.Outcome{
				DecisionID:     out.DecisionID,
				Hook:           out.Hook,
				BaselineLabel:  out.BaselineLabel,
				ActualLabel:    out.ActualLabel,
				OutcomeSuccess: &okCopy,
				Notes:          out.Notes,
			}, trafficSrc)
			if payload.Runner.RecordOutcomeAsync(outcome) {
				c.mgr.recordDecisionOutcome(trafficSrc, outcome)
			}
		}

		if payload.HasTrial {
			trial := payload.Trial
			// Refresh live usage once off-lock for local conversations if LS implements TokenUsageProvider.
			if !payload.IsRemote && !isComlinkConvID(payload.ConvID) && !activeconv.IsExecConvID(payload.ConvID) &&
				c.mgr != nil && c.mgr.ls != nil && payload.ConvID != "" {
				if up, ok := c.mgr.ls.(lsclient.TokenUsageProvider); ok {
					uCtx, uCancel := context.WithTimeout(ctx, 1200*time.Millisecond)
					if u, uErr := up.GetCascadeTokenUsage(uCtx, payload.ConvID); uErr == nil && u != nil {
						if c.mgr.usageTracker != nil {
							clamped := c.mgr.usageTracker.ApplyMonotonicUsage(payload.ConvID, *u)
							u = &clamped
						}
						c.mu.Lock()
						if st := c.trials[taperTaskKey{swarmID: trial.SwarmID, taskName: trial.TaskName}]; st != nil {
							delta := accountUsageDeltaLocked(st, *u, payload.CurEnum, payload.CurLabel, payload.CurReq, st.IsRemote || payload.IsRemote)
							c.observeSwitchCacheLocked(st, *u, delta)
							trial.Switches = slices.Clone(st.Switches)
							trial.CostEstimateUSD = st.CostEstimateUSD
							trial.Notes = st.Notes
							trial.InputTokens = st.TaskUsage.InputTokens
							trial.OutputTokens = st.TaskUsage.OutputTokens
							trial.ThinkingTokens = st.TaskUsage.ThinkingTokens
							trial.TotalTokens = st.TaskUsage.InputTokens + st.TaskUsage.OutputTokens + st.TaskUsage.CacheReadTokens
							if st.TotalModelCalls == 0 && (trial.TotalTokens > 0 || trial.ThinkingTokens > 0 || st.TaskUsage.ModelCalls > 0) {
								st.TotalModelCalls = max(1, st.TaskUsage.ModelCalls)
							}
							trial.TotalModelCalls = st.TotalModelCalls
							trial.HeavyModelCalls = st.HeavyModelCalls
							trial.LightModelCalls = st.LightModelCalls
							trial.CostValid = decisions.ComputeTaperTrialCostValidPtr(trial)
						}
						c.mu.Unlock()
					}
					uCancel()
				}
			}
			if trial.Category != "" && trial.CheckpointGroup != "" {
				_ = payload.Runner.RecordTaperTrial(ctx, trial)
				if c.mgr != nil {
					outcome := "reject"
					if trial.Accepted {
						outcome = "accept"
					}
					c.mgr.EmitCodifiableEvent(codevents.Record{
						Attrs: map[string]string{
							"category":         trial.Category,
							"checkpoint_group": trial.CheckpointGroup,
							"arm":              trial.Arm,
							"mode":             trial.Mode,
						},
						Metrics: map[string]int64{
							"switches":    int64(trial.SwitchCount),
							"escalations": int64(trial.EscalationCount),
							"dissents":    int64(trial.DissentCount),
							"total_calls": int64(trial.TotalModelCalls),
							"duration_ms": trial.DurationMs,
						},
						Component:        "taper",
						Kind:             "trial",
						Action:           "taper_trial_settled",
						Outcome:          outcome,
						CodifyTarget:     codevents.TargetModelTaper,
						SubjectDigest:    codevents.DigestText(trial.TrialID),
						ObservedAtUnixMs: time.Now().UTC().UnixMilli(),
						Count:            1,
					})
				}
			}
		}
	}()
}

func appendUniqueTrialNote(st *taperTrialState, note string) {
	if st == nil || note == "" || strings.Contains(st.Notes, note) {
		return
	}
	if st.Notes == "" {
		st.Notes = note
	} else {
		st.Notes += "; " + note
	}
}

func toRoutingTokenUsage(u lsclient.TokenUsage) routing.TokenUsage {
	return routing.TokenUsage{
		InputTokens:      u.InputTokens,
		CacheReadTokens:  u.CacheReadTokens,
		CacheWriteTokens: u.CacheWriteTokens,
		OutputTokens:     u.OutputTokens,
		ThinkingTokens:   u.ThinkingTokens,
		ModelCalls:       u.ModelCalls,
	}
}

func fromRoutingTokenUsage(u routing.TokenUsage) lsclient.TokenUsage {
	return lsclient.TokenUsage{
		InputTokens:      u.InputTokens,
		CacheReadTokens:  u.CacheReadTokens,
		CacheWriteTokens: u.CacheWriteTokens,
		OutputTokens:     u.OutputTokens,
		ThinkingTokens:   u.ThinkingTokens,
		ModelCalls:       u.ModelCalls,
	}
}

func accountUsageDeltaLocked(st *taperTrialState, cur lsclient.TokenUsage, enum, label, requested string, isRemote bool) routing.UsageDelta {
	if st == nil {
		return routing.UsageDelta{}
	}
	pricing := checkpointPricingInputForModel(nil, st.Category, st.CheckpointGroup, enum, label, requested)
	delta := routing.ComputeModelUsageDelta(toRoutingTokenUsage(st.LastAccountedUsage), toRoutingTokenUsage(cur), pricing, isRemote, false)
	if !delta.HasDelta {
		return delta
	}
	st.HeavyModelCalls += delta.HeavyCalls
	st.LightModelCalls += delta.LightCalls
	st.TotalModelCalls += delta.Delta.ModelCalls
	st.TaskWTU += weightedTokenUnits(convTotalTokens(fromRoutingTokenUsage(delta.Delta)), ModelWTUWeight(label, enum, requested))
	st.TaskUsage.InputTokens += delta.Delta.InputTokens
	st.TaskUsage.CacheReadTokens += delta.Delta.CacheReadTokens
	st.TaskUsage.CacheWriteTokens += delta.Delta.CacheWriteTokens
	st.TaskUsage.OutputTokens += delta.Delta.OutputTokens
	st.TaskUsage.ThinkingTokens += delta.Delta.ThinkingTokens
	st.TaskUsage.ModelCalls += delta.Delta.ModelCalls
	if delta.AggregateOnlyRemote {
		appendUniqueTrialNote(st, "remote_aggregate_only")
	}
	st.CostEstimateUSD += delta.CostUSD
	st.LastAccountedUsage = fromRoutingTokenUsage(delta.NextLastAccounted)
	return delta
}

func estimateModelTaperSegmentCostUSD(cat, cpGroup, enum, label, requested string, dIn, dCache, dCacheWrite, dOut, dThink int64, dCalls int, thinkIncluded bool) float64 {
	return routing.EstimateModelSegmentCostUSD(routing.SegmentCostInput{
		Pricing:               checkpointPricingInputForModel(nil, cat, cpGroup, enum, label, requested),
		InputTokens:           dIn,
		CacheReadTokens:       dCache,
		CacheWriteTokens:      dCacheWrite,
		OutputTokens:          dOut,
		ThinkingTokens:        dThink,
		Calls:                 dCalls,
		ThinkIncludedInOutput: thinkIncluded,
	})
}

func estimateTaperSegmentCostUSD(rank int, dIn, dCache, dCacheWrite, dOut, dThink int64, dCalls int) float64 {
	return routing.EstimateSegmentCostUSD(rank, dIn, dCache, dCacheWrite, dOut, dThink, dCalls)
}
