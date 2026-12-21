package mcp

import (
	"errors"
	"fmt"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Check presence before decoding into string fields, where JSON null and ""
// would become indistinguishable from an omitted (ungated) claim. MCP argument
// normalization has already converted task arrays to []any.
func validateInstantiaPins(args map[string]any, batchKey string) error {
	const field = "counterexample_sha256"
	tasks, _ := args[batchKey].([]any)
	if _, present := args[field]; present {
		if len(tasks) > 0 || batchKey == "subtasks" {
			return fmt.Errorf("set counterexample_sha256 on each applicable task in %s[]", batchKey)
		}
		if strArg(args, field) == "" {
			return errors.New("counterexample_sha256 requires a nonempty claim digest")
		}
	}
	for i, value := range tasks {
		task, _ := value.(map[string]any)
		if _, present := task[field]; present && strArg(task, field) == "" {
			return fmt.Errorf("%s[%d].counterexample_sha256 requires a nonempty claim digest", batchKey, i)
		}
	}
	return nil
}

func (e *Executor) dispatchTaskCreate(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	if err := validateInstantiaPins(args, "tasks"); err != nil {
		return nil, "", err
	}
	withAdvice := func(txt string) string {
		if snap, ok := e.Swarms.GetSwarmReadOnly(swarmID); ok && callerConvID != "" && snap.CoordinatorConvID == callerConvID {
			if advice := swarm.RoutingAdvice(e.Swarms, snap); advice != "" {
				return txt + "\n" + advice
			}
		}
		return txt
	}
	if rawBatch, ok := args["tasks"]; ok && rawBatch != nil {
		explicitHeavyPtrs := extractHeavyComputeItemPtrs(rawBatch)
		var batchWrap struct {
			Tasks []swarm.CreateTaskRequest `json:"tasks"`
		}
		if err := remarshal(args, &batchWrap); err != nil {
			return nil, "", err
		}
		if len(batchWrap.Tasks) > 0 {
			for i := range batchWrap.Tasks {
				if i < len(explicitHeavyPtrs) && explicitHeavyPtrs[i] != nil {
					batchWrap.Tasks[i].HeavyCompute = explicitHeavyPtrs[i]
				}
				batchWrap.Tasks[i].AutoCostTier = autoAssignTaskCostTier(&batchWrap.Tasks[i])
			}
			recs, err := e.Swarms.CreateTasksBatch(swarmID, callerConvID, batchWrap.Tasks)
			if err != nil {
				return nil, "", err
			}
			readyCount := 0
			automatic := make(map[string][]string)
			var heavyTasks []string
			for i, r := range recs {
				if r.Status == swarm.TaskStatusUnclaimed {
					readyCount++
				}
				if i < len(batchWrap.Tasks) && batchWrap.Tasks[i].AutoCostTier && r.CostTier != "" {
					automatic[r.CostTier] = append(automatic[r.CostTier], r.Name)
				}
				if r.HeavyCompute {
					heavyTasks = append(heavyTasks, r.Name)
				}
			}
			txt := fmt.Sprintf("Batch created **%d** Nexum tasks (%d ready, %d waiting_deps/gate): `%s` .. `%s`",
				len(recs), readyCount, len(recs)-readyCount, recs[0].Name, recs[len(recs)-1].Name)
			out := map[string]any{"count": len(recs), "tasks": recs}
			if suggestedLite := automatic[swarm.CostTierTrivial]; len(suggestedLite) > 0 {
				txt += fmt.Sprintf("\nAdvisory: suggested and auto-assigned `cost_tier=\"trivial\"` (`flash-lite`) for %d untagged task(s): %s",
					len(suggestedLite), strings.Join(suggestedLite, ", "))
				out["suggested_lite_tasks"] = suggestedLite
			}
			if autoStandard := automatic[swarm.CostTierStandard]; len(autoStandard) > 0 {
				txt += fmt.Sprintf("\nAuto-assigned `cost_tier=\"standard\"` (`flash-next`) for %d untagged task(s): %s",
					len(autoStandard), strings.Join(autoStandard, ", "))
				out["auto_standard_tasks"] = autoStandard
			}
			for _, tier := range []string{swarm.CostTierComplex, swarm.CostTierCritical} {
				if names := automatic[tier]; len(names) > 0 {
					txt += fmt.Sprintf("\nAuto-assigned `cost_tier=%q` for %d untagged task(s): %s", tier, len(names), strings.Join(names, ", "))
					out["auto_"+tier+"_tasks"] = names
				}
			}
			if len(heavyTasks) > 0 {
				txt += fmt.Sprintf("\nMode A `heavy_compute=true` flagged for %d task(s): %s",
					len(heavyTasks), strings.Join(heavyTasks, ", "))
				out["heavy_compute_tasks"] = heavyTasks
			}
			return out, withAdvice(txt), nil
		}
	}
	explicitHeavyPtr := boolPtrArg(args, "heavy_compute")
	var req swarm.CreateTaskRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	if explicitHeavyPtr != nil {
		req.HeavyCompute = explicitHeavyPtr
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	req.AutoCostTier = autoAssignTaskCostTier(&req)
	rec, err := e.Swarms.CreateTask(req)
	if err != nil {
		return nil, "", err
	}
	txt := fmt.Sprintf("Created task `%s` (status=%s, dissent_policy=%s, task_id=`%.12s`)", rec.Name, rec.Status, rec.DissentPolicy, rec.TaskID)
	if rec.RequiredAgent != "" {
		txt += fmt.Sprintf(" [required_agent=%s]", rec.RequiredAgent)
	}
	if rec.CostTier != "" {
		txt += fmt.Sprintf(" [cost_tier=%s]", rec.CostTier)
	}
	if rec.HeavyCompute {
		txt += " [heavy_compute=true]"
	} else if req.HeavyCompute != nil && !*req.HeavyCompute {
		txt += " [heavy_compute=false]"
	}
	switch {
	case req.AutoCostTier && rec.CostTier == swarm.CostTierTrivial:
		txt += "\nAdvisory: suggested and auto-assigned `cost_tier=\"trivial\"` (`flash-lite`)."
	case req.AutoCostTier && rec.CostTier == swarm.CostTierStandard:
		txt += "\nAuto-assigned `cost_tier=\"standard\"` (`flash-next`)."
	case req.AutoCostTier && rec.CostTier != "":
		txt += fmt.Sprintf("\nAuto-assigned `cost_tier=%q`.", rec.CostTier)
	}
	return rec, withAdvice(txt), nil
}

// Preserve automatic provenance even when the classifier cannot suggest a
// floor. Advisories use the actual assigned tier after routing and caps.
func autoAssignTaskCostTier(req *swarm.CreateTaskRequest) bool {
	if req == nil || swarm.NormalizeCostTier(req.CostTier) != "" {
		return false
	}
	if tier := swarm.SuggestAutoTaskCostTier(req.Name, req.Purpose, req.ReadOnly); tier != "" {
		req.CostTier = tier
	}
	return true
}

func (e *Executor) collectUpstreamArtifacts(swarmID string, rec *swarm.TaskRecord) []ArtifactReadItem {
	items := make([]ArtifactReadItem, 0)
	if e == nil || e.Swarms == nil || rec == nil {
		return items
	}
	taskByID := map[string]string{}
	if snap, ok := e.Swarms.GetSwarm(swarmID); ok && snap != nil {
		for tn, tr := range snap.Tasks {
			if tr != nil && tr.TaskID != "" {
				taskByID[tr.TaskID] = tn
			}
		}
	}
	seen := map[string]bool{}
	appendResolved := func(taskName, slot, dig string) {
		key := taskName + "\x00" + slot + "\x00" + dig
		if seen[key] {
			return
		}
		seen[key] = true
		fullDig, raw, err := e.Swarms.GetArtifactResolved(swarmID, dig)
		if err != nil {
			items = append(items, ArtifactReadItem{
				SwarmID:  swarmID,
				TaskName: taskName,
				Slot:     slot,
				Digest:   dig,
				Error:    err.Error(),
			})
			return
		}
		sliced, trunc := sliceArtifactBytes(raw, 0, DefaultArtifactReadMaxBytes)
		items = append(items, ArtifactReadItem{
			SwarmID:   swarmID,
			TaskName:  taskName,
			Slot:      slot,
			Digest:    fullDig,
			TotalSize: len(raw),
			Size:      len(sliced),
			Offset:    0,
			Truncated: trunc,
			Content:   string(sliced),
		})
	}
	seenTaskSlot := map[string]bool{}
	for _, dep := range rec.PinnedDeps {
		taskName := taskByID[dep.TaskID]
		if taskName == "" {
			taskName = dep.Input
		}
		slot := nonEmpty(dep.Slot, "output")
		seenTaskSlot[taskName+"\x00"+slot] = true
		if dep.Digest != "" {
			appendResolved(taskName, slot, dep.Digest)
			continue
		}
		if taskName != "" {
			dig, resolvedSlot, diagErr := e.Swarms.TaskArtifactDigestWithDiagnostic(swarmID, taskName, dep.Slot)
			if diagErr != nil {
				items = append(items, ArtifactReadItem{SwarmID: swarmID, TaskName: taskName, Slot: slot, Error: diagErr.Error()})
				continue
			}
			appendResolved(taskName, resolvedSlot, dig)
		}
	}
	for _, dep := range rec.PendingDeps {
		taskName := strings.TrimSpace(dep.TaskName)
		if taskName == "" {
			continue
		}
		slot := nonEmpty(dep.Slot, "output")
		if seenTaskSlot[taskName+"\x00"+slot] {
			continue
		}
		dig, resolvedSlot, diagErr := e.Swarms.TaskArtifactDigestWithDiagnostic(swarmID, taskName, dep.Slot)
		if diagErr != nil {
			if strings.EqualFold(strings.TrimSpace(dep.OnSkip), "continue") {
				continue
			}
			items = append(items, ArtifactReadItem{SwarmID: swarmID, TaskName: taskName, Slot: slot, Error: diagErr.Error()})
			continue
		}
		seenTaskSlot[taskName+"\x00"+resolvedSlot] = true
		appendResolved(taskName, resolvedSlot, dig)
	}
	return items
}

func formatUpstreamArtifactsSection(items []ArtifactReadItem) string {
	if len(items) == 0 {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "\n\nUpstream verified artifacts (%d):", len(items))
	for _, it := range items {
		if it.Error != "" {
			fmt.Fprintf(&b, "\n- `%s` (slot=`%s`) — error: %s", it.TaskName, nonEmpty(it.Slot, "output"), it.Error)
			continue
		}
		fmt.Fprintf(&b, "\n### Upstream `%s` (slot=`%s`, `sha256:%s`, %d/%d bytes, truncated=%t)\n%s",
			it.TaskName, nonEmpty(it.Slot, "output"), it.Digest, it.Size, it.TotalSize, it.Truncated, it.Content)
	}
	return b.String()
}

func (e *Executor) dispatchTaskClaim(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	includeUpstream := boolArg(args, "include_upstream_artifacts")
	if hasNonEmptySliceArg(args, "claims") {
		var wrap struct {
			Claims []swarm.ClaimTaskRequest `json:"claims"`
		}
		if err := remarshal(args, &wrap); err != nil {
			return nil, "", err
		}
		if len(wrap.Claims) > 0 {
			itemIncludeUpstream := map[int]bool{}
			anyIncludeUpstream := includeUpstream
			if rawClaims, ok := args["claims"].([]any); ok {
				for i, raw := range rawClaims {
					if m, ok := raw.(map[string]any); ok {
						if p := boolPtrArg(m, "include_upstream_artifacts"); p != nil {
							itemIncludeUpstream[i] = *p
							if *p {
								anyIncludeUpstream = true
							}
						} else if includeUpstream {
							itemIncludeUpstream[i] = true
						}
					}
				}
			}
			defAssignee := strArg(args, "assignee")
			defWitness := strArg(args, "witness")
			defWitnesses := strSliceArg(args, "witnesses")
			defStrategy := strArg(args, "witness_strategy")
			defCount := intArg(args, "witness_count")
			defAllowMulti := boolArg(args, "allow_multi_lease")
			groups := make(map[string][]swarm.ClaimTaskRequest)
			var swarmOrder []string
			var preErrs []string
			var firstPreErr error
			wantUpstreamByTask := map[string]bool{}
			for i := range wrap.Claims {
				if !wrap.Claims[i].AllowMultiLease && defAllowMulti {
					wrap.Claims[i].AllowMultiLease = true
				}
				if wrap.Claims[i].Assignee == "" && defAssignee != "" {
					wrap.Claims[i].Assignee = defAssignee
				}
				if wrap.Claims[i].Witness == "" && len(wrap.Claims[i].Witnesses) == 0 {
					wrap.Claims[i].Witness = defWitness
					wrap.Claims[i].Witnesses = defWitnesses
				}
				if wrap.Claims[i].WitnessStrategy == "" && defStrategy != "" {
					wrap.Claims[i].WitnessStrategy = defStrategy
				}
				if wrap.Claims[i].WitnessCount <= 0 && defCount > 0 {
					wrap.Claims[i].WitnessCount = defCount
				}
				itemExplicit := nonEmpty(strings.TrimSpace(wrap.Claims[i].SwarmID), swarmID)
				targetSID, rErr := e.Swarms.ResolveTargetSwarm(callerConvID, itemExplicit, "nex_task_claim", "", wrap.Claims[i].TaskName, "")
				if rErr != nil {
					if firstPreErr == nil {
						firstPreErr = rErr
					}
					preErrs = append(preErrs, fmt.Sprintf("%s: %v", nonEmpty(wrap.Claims[i].TaskName, "next_ready"), rErr))
					continue
				}
				if _, exists := groups[targetSID]; !exists {
					swarmOrder = append(swarmOrder, targetSID)
				}
				groups[targetSID] = append(groups[targetSID], wrap.Claims[i])
				if itemIncludeUpstream[i] && wrap.Claims[i].TaskName != "" {
					wantUpstreamByTask[targetSID+"\x00"+wrap.Claims[i].TaskName] = true
				}
			}
			if len(swarmOrder) == 0 {
				return nil, "", firstPreErr
			}
			combined := &swarm.ClaimBatchResult{Errors: preErrs}
			claimedSwarmByName := map[string]string{}
			for _, sid := range swarmOrder {
				res, err := e.Swarms.ClaimTasksBatch(sid, callerConvID, groups[sid])
				if err != nil {
					if len(swarmOrder) == 1 && len(preErrs) == 0 {
						return res, "", err
					}
					combined.Errors = append(combined.Errors, fmt.Sprintf("%s: %v", sid, err))
					if res != nil {
						for _, rec := range res.Claimed {
							claimedSwarmByName[rec.Name] = sid
						}
						combined.Claimed = append(combined.Claimed, res.Claimed...)
						combined.Errors = append(combined.Errors, res.Errors...)
					}
					continue
				}
				for _, rec := range res.Claimed {
					claimedSwarmByName[rec.Name] = sid
				}
				combined.Claimed = append(combined.Claimed, res.Claimed...)
				combined.Errors = append(combined.Errors, res.Errors...)
			}
			var parts []string
			for _, rec := range combined.Claimed {
				parts = append(parts, fmt.Sprintf("`%s`(gen=%d,@%s,witness=@%s)", rec.Name, rec.Generation, rec.Assignee, strings.Join(rec.RequiredWitnesses, ",@"))+rec.VerificationInstructions()+rec.ModelGuide.Prompt())
			}
			txt := fmt.Sprintf("Batch claimed **%d** task(s): %s", len(combined.Claimed), strings.Join(parts, ", "))
			if len(combined.Errors) > 0 {
				txt += fmt.Sprintf("\nErrors (%d): %s", len(combined.Errors), strings.Join(combined.Errors, "; "))
			}
			if anyIncludeUpstream {
				upstreamByTask := map[string][]ArtifactReadItem{}
				for _, rec := range combined.Claimed {
					sid := nonEmpty(claimedSwarmByName[rec.Name], swarmID)
					if includeUpstream || wantUpstreamByTask[sid+"\x00"+rec.Name] || len(wantUpstreamByTask) == 0 {
						items := e.collectUpstreamArtifacts(sid, rec)
						upstreamByTask[rec.Name] = items
						txt += formatUpstreamArtifactsSection(items)
					}
				}
				return map[string]any{
					"batch":              combined,
					"claimed":            combined.Claimed,
					"errors":             combined.Errors,
					"upstream_artifacts": upstreamByTask,
				}, txt, nil
			}
			return combined, txt, nil
		}
	}

	var req swarm.ClaimTaskRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID

	if req.NextReady {
		res, err := e.Swarms.ClaimNextReady(req)
		if err != nil {
			return nil, "", err
		}
		if !res.Claimed || res.QueueEmpty || res.Task == nil {
			otherReady := res.RemainingReady
			if ready, rErr := e.Swarms.ReadyTasks(swarmID); rErr == nil && len(ready) > otherReady {
				otherReady = len(ready)
			}
			if otherReady > 0 {
				return res, fmt.Sprintf("No eligible ready unclaimed tasks available for this caller/filter (queue_empty=true; %d other ready task(s) remain). Call `nex_wait` to park until eligible work unlocks.", otherReady), nil
			}
			return res, "No ready unclaimed tasks available (queue_empty=true). Call `nex_wait` to park until new tasks unlock.", nil
		}
		rec := res.Task
		txt := fmt.Sprintf("Claimed next ready task `%s` (gen=%d, worker=@%s, witness=@%s, protocol=`%.12s`, remaining_ready=%d)\n- **Purpose:** %s",
			rec.Name, rec.Generation, rec.Assignee, strings.Join(rec.RequiredWitnesses, ",@"), rec.ProtocolID, res.RemainingReady, rec.Purpose)
		if strings.TrimSpace(rec.AcceptanceCriteria) != "" {
			txt += fmt.Sprintf("\n- **Acceptance Criteria:** %s", rec.AcceptanceCriteria)
		}
		txt += rec.VerificationInstructions() + rec.ModelGuide.Prompt()
		if includeUpstream {
			items := e.collectUpstreamArtifacts(swarmID, rec)
			txt += formatUpstreamArtifactsSection(items)
			return map[string]any{
				"claim":              res,
				"task":               rec,
				"upstream_artifacts": items,
			}, txt, nil
		}
		return res, txt, nil
	}

	rec, err := e.Swarms.ClaimTask(req)
	if err != nil {
		return nil, "", err
	}
	txt := fmt.Sprintf("Claimed Nexum TaskLease for `%s` (gen=%d, worker=@%s, witness=@%s, protocol=`%.12s`)",
		rec.Name, rec.Generation, rec.Assignee, strings.Join(rec.RequiredWitnesses, ",@"), rec.ProtocolID)
	txt += rec.VerificationInstructions() + rec.ModelGuide.Prompt()
	if includeUpstream {
		items := e.collectUpstreamArtifacts(swarmID, rec)
		txt += formatUpstreamArtifactsSection(items)
		return map[string]any{
			"task":               rec,
			"upstream_artifacts": items,
		}, txt, nil
	}
	return rec, txt, nil
}

func decodeStreamingReportFromArgs(args map[string]any) (*nex.StreamingWorkReport, error) {
	rawSR, ok := args["streaming_report"]
	if !ok || rawSR == nil {
		return nil, nil
	}
	decodedSR, err := decodeStreamingReportIngress(rawSR)
	if err != nil {
		return nil, err
	}
	delete(args, "streaming_report")
	return decodedSR, nil
}

func (e *Executor) dispatchWorkReport(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	decodedSR, err := decodeStreamingReportFromArgs(args)
	if err != nil {
		return nil, "", err
	}
	var req swarm.ReportWorkRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	if decodedSR != nil {
		req.StreamingReport = decodedSR
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	if strings.TrimSpace(req.TaskName) == "" && swarmID != "" && callerConvID != "" {
		active := e.Swarms.ActiveTasksForMember(swarmID, callerConvID)
		if len(active) == 1 {
			req.TaskName = active[0]
		} else if len(active) > 1 {
			return nil, "", fmt.Errorf("task_name is required (you hold %d active leases: %s)", len(active), strings.Join(active, ", "))
		}
	}
	rec, err := e.Swarms.ReportWork(req)
	if err != nil {
		return nil, "", err
	}

	dig, _, ok := e.Swarms.TaskArtifactDigest(swarmID, rec.Name, req.Slot)
	if !ok {
		for _, ref := range rec.Artifacts {
			dig = ref.Digest
			break
		}
	}
	txt := fmt.Sprintf("Committed WorkReport on `%s` (outcome=%s, digest=`%.16s`, head=`%.12s`). Witnesses (@%s) woken for independent review.",
		rec.Name, rec.ReportOutcome, dig, rec.ProtocolHead, strings.Join(rec.RequiredWitnesses, ",@"))
	if rec.StreamingRootDigest != "" {
		txt += fmt.Sprintf(" [streaming chunks=%d root=`%.12s`]", rec.StreamingChunks, rec.StreamingRootDigest)
	}
	if rec.ProtocolVersion >= swarm.ProtocolVersionV3 {
		txt += fmt.Sprintf(" [protocol=v%d stage=`%s`]", rec.ProtocolVersion, rec.CausalStageID)
	}

	out := map[string]any{
		"task": rec,
	}

	claimNext := boolArg(args, "claim_next_ready")
	park := boolArg(args, "park")
	claimedNextTask := false

	if claimNext {
		claimRes, cErr := e.Swarms.ClaimNextReady(swarm.ClaimTaskRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			TaskPrefix:   strArg(args, "task_prefix"),
		})
		if cErr != nil {
			out["next_claim_error"] = cErr.Error()
			txt += fmt.Sprintf("\nCompound claim_next_ready error: %v", cErr)
		} else {
			out["next_claim"] = claimRes
			if claimRes.Claimed && claimRes.Task != nil {
				claimedNextTask = true
				nt := claimRes.Task
				txt += fmt.Sprintf("\nClaimed next ready task `%s` (gen=%d, witness=@%s, remaining_ready=%d): %s",
					nt.Name, nt.Generation, strings.Join(nt.RequiredWitnesses, ",@"), claimRes.RemainingReady, nt.Purpose) + nt.VerificationInstructions() + nt.ModelGuide.Prompt()
			}
		}
	}

	ready, _ := e.Swarms.ReadyTasks(swarmID)
	if claimNext && !claimedNextTask {
		if claimRes, ok := out["next_claim"].(*swarm.ClaimTaskResult); ok && claimRes != nil {
			if len(ready) > 0 || claimRes.RemainingReady > 0 {
				txt += "\nCompound claim_next_ready: queue_empty=true (no eligible ready tasks for this caller/filter; other ready tasks remain)."
			} else {
				txt += "\nCompound claim_next_ready: queue_empty=true (no unclaimed ready tasks)."
			}
		}
	}
	out["ready_tasks"] = ready
	if len(ready) > 0 {
		shown := ready
		suffix := ""
		if len(shown) > 8 {
			shown = shown[:8]
			suffix = fmt.Sprintf(" (+%d more)", len(ready)-8)
		}
		txt += fmt.Sprintf("\nRemaining ready_tasks (%d): %s%s", len(ready), strings.Join(shown, ", "), suffix)
	}

	if park && !claimedNextTask {
		waitRes, wErr := e.Swarms.MarkWaitMulti(callerConvID, strArg(args, "swarm_id"), strArg(args, "wake_mode"))
		if wErr != nil {
			out["wait_error"] = wErr.Error()
			txt += fmt.Sprintf("\nCompound park error: %v", wErr)
		} else {
			out["wait"] = formatWaitStructured(waitRes)
			out["parked"] = waitRes.Parked
			out["has_blocking"] = waitRes.PendingWork.HasBlocking()
			txt += "\n" + formatWaitText(waitRes)
		}
	}

	return out, txt, nil
}

func (e *Executor) dispatchWitnessReview(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	park := boolArg(args, "park")
	wakeMode := strArg(args, "wake_mode")
	explicitSwarmID := strArg(args, "swarm_id")

	if hasNonEmptySliceArg(args, "reviews") {
		var batchReq swarm.WitnessReviewBatchRequest
		if err := remarshal(args, &batchReq); err != nil {
			return nil, "", err
		}
		if len(batchReq.Reviews) > 0 {
			groups := make(map[string][]swarm.WitnessReviewRequest)
			var swarmOrder []string
			var preErrs []string
			var firstPreErr error
			for _, r := range batchReq.Reviews {
				itemExplicit := nonEmpty(strings.TrimSpace(r.SwarmID), explicitSwarmID)
				targetSID, rErr := e.Swarms.ResolveTargetSwarm(callerConvID, itemExplicit, "nex_witness_review", "", r.TaskName, "")
				if rErr != nil {
					if firstPreErr == nil {
						firstPreErr = rErr
					}
					preErrs = append(preErrs, fmt.Sprintf("%s: %v", r.TaskName, rErr))
					continue
				}
				if _, exists := groups[targetSID]; !exists {
					swarmOrder = append(swarmOrder, targetSID)
				}
				groups[targetSID] = append(groups[targetSID], r)
			}
			if len(swarmOrder) == 0 {
				return nil, "", firstPreErr
			}
			combined := &swarm.WitnessReviewBatchResult{Errors: preErrs}
			for _, sid := range swarmOrder {
				res, err := e.Swarms.WitnessReviewBatch(swarm.WitnessReviewBatchRequest{
					SwarmID:      sid,
					CallerConvID: callerConvID,
					Reviews:      groups[sid],
				})
				if err != nil {
					if len(swarmOrder) == 1 && len(preErrs) == 0 {
						return res, "", err
					}
					combined.Errors = append(combined.Errors, fmt.Sprintf("%s: %v", sid, err))
					if res != nil {
						combined.Reviewed = append(combined.Reviewed, res.Reviewed...)
						combined.Errors = append(combined.Errors, res.Errors...)
					}
					continue
				}
				combined.Reviewed = append(combined.Reviewed, res.Reviewed...)
				combined.Errors = append(combined.Errors, res.Errors...)
			}
			var parts []string
			for _, rec := range combined.Reviewed {
				verdict := "APPROVED"
				if rec.Status == swarm.TaskStatusAccepted {
					verdict = "APPROVED->auto_accepted"
				} else if rec.Status == swarm.TaskStatusActive && rec.Generation > 1 {
					verdict = fmt.Sprintf("DISSENTED->auto_reclaimed(gen=%d)", rec.Generation)
				} else if len(rec.Reviews) > 0 && rec.Reviews[len(rec.Reviews)-1].Dissent {
					verdict = "DISSENTED"
				}
				parts = append(parts, fmt.Sprintf("`%s`=%s", rec.Name, verdict))
			}
			txt := fmt.Sprintf("Batch recorded **%d** signed WitnessReview(s): %s.", len(combined.Reviewed), strings.Join(parts, ", "))
			if len(combined.Errors) > 0 {
				txt += fmt.Sprintf("\nErrors (%d): %s", len(combined.Errors), strings.Join(combined.Errors, "; "))
			}
			remPending := e.pendingReviewsAcrossScope(explicitSwarmID, callerConvID, swarmOrder)
			if len(remPending) > 0 {
				txt += fmt.Sprintf("\nRemaining pending reviews assigned to you (%d): %s -> audit & batch-review immediately before parking.", len(remPending), strings.Join(remPending, ", "))
			}
			if !park {
				if len(remPending) > 0 {
					return map[string]any{"reviewed": combined.Reviewed, "errors": combined.Errors, "remaining_pending_reviews": remPending}, txt, nil
				}
				return combined, txt, nil
			}
			out := map[string]any{
				"reviewed":                  combined.Reviewed,
				"errors":                    combined.Errors,
				"remaining_pending_reviews": remPending,
			}
			waitRes, wErr := e.Swarms.MarkWaitMulti(callerConvID, explicitSwarmID, wakeMode)
			if wErr != nil {
				out["wait_error"] = wErr.Error()
				txt += fmt.Sprintf("\nCompound park error: %v", wErr)
			} else {
				out["wait"] = formatWaitStructured(waitRes)
				out["parked"] = waitRes.Parked
				out["has_blocking"] = waitRes.PendingWork.HasBlocking()
				txt += "\n" + formatWaitText(waitRes)
			}
			return out, txt, nil
		}
	}

	var req swarm.WitnessReviewRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	rec, err := e.Swarms.WitnessReview(req)
	if err != nil {
		return nil, "", err
	}
	verdict := "APPROVED"
	if req.Dissent {
		policy := strings.TrimSpace(rec.DissentPolicy)
		if isBlockingDissentPolicy(policy) {
			verdict = "DISSENTED (blocking)"
		} else {
			verdict = fmt.Sprintf("DISSENTED (%s)", policy)
		}
	}
	txt := fmt.Sprintf("Recorded signed WitnessReview (%s) on `%s` (head=`%.12s`).", verdict, rec.Name, rec.ProtocolHead)
	if len(rec.Reviews) > 0 {
		lastRev := rec.Reviews[len(rec.Reviews)-1]
		if lastRev.ReviewSeverity != "" {
			txt += fmt.Sprintf(" [severity=%s score=%.2f]", lastRev.ReviewSeverity, lastRev.ReviewScore)
		}
	}
	if rec.Status == swarm.TaskStatusAccepted {
		txt += " Auto-settled -> **accepted** (handoff verified offline)."
	} else if rec.Status == swarm.TaskStatusActive && rec.Generation > 1 {
		txt += fmt.Sprintf(" Auto-reclaimed -> **gen=%d** for `@%s`.", rec.Generation, rec.Assignee)
	}
	remPending := e.pendingReviewsAcrossScope(explicitSwarmID, callerConvID, []string{swarmID})
	if len(remPending) > 0 {
		txt += fmt.Sprintf("\nRemaining pending reviews assigned to you (%d): %s -> audit & batch-review immediately before parking.", len(remPending), strings.Join(remPending, ", "))
	}
	if !park {
		return rec, txt, nil
	}
	out := map[string]any{"task": rec, "remaining_pending_reviews": remPending}
	waitRes, wErr := e.Swarms.MarkWaitMulti(callerConvID, explicitSwarmID, wakeMode)
	if wErr != nil {
		out["wait_error"] = wErr.Error()
		txt += fmt.Sprintf("\nCompound park error: %v", wErr)
	} else {
		out["wait"] = formatWaitStructured(waitRes)
		out["parked"] = waitRes.Parked
		out["has_blocking"] = waitRes.PendingWork.HasBlocking()
		txt += "\n" + formatWaitText(waitRes)
	}
	return out, txt, nil
}

func formatDagSurgeryPreviewText(prev *swarm.DagSurgeryPreview) string {
	if prev == nil {
		return "[DRY RUN] no changes"
	}
	target := nonEmpty(prev.TaskName, "swarm")
	txt := fmt.Sprintf("[DRY RUN] %s `%s`: effective_total %d->%d (pending=%d->%d, blocked=%d->%d, held=%d->%d, skipped=%d->%d)",
		prev.Action, target,
		prev.EffectiveStatsBefore.EffectiveTotal, prev.EffectiveStatsAfter.EffectiveTotal,
		prev.EffectiveStatsBefore.Pending, prev.EffectiveStatsAfter.Pending,
		prev.EffectiveStatsBefore.Blocked, prev.EffectiveStatsAfter.Blocked,
		prev.EffectiveStatsBefore.Held, prev.EffectiveStatsAfter.Held,
		prev.EffectiveStatsBefore.Skipped, prev.EffectiveStatsAfter.Skipped,
	)
	if len(prev.WouldAffect) > 0 {
		txt += fmt.Sprintf("; would_affect=[%s]", strings.Join(prev.WouldAffect, ", "))
	}
	if len(prev.WouldBypass) > 0 {
		txt += fmt.Sprintf("; would_bypass=[%s]", strings.Join(prev.WouldBypass, ", "))
	}
	if len(prev.WouldUnlock) > 0 {
		txt += fmt.Sprintf("; would_unlock=[%s]", strings.Join(prev.WouldUnlock, ", "))
	}
	if prev.SwarmPausedAfter != nil {
		txt += fmt.Sprintf("; paused=%t", *prev.SwarmPausedAfter)
	}
	return txt + "."
}

func (e *Executor) dispatchTaskResolve(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	acceptAll := boolArg(args, "accept_all_reviewed")
	rawTasks, hasTasks := args["tasks"]
	dryRun := boolArg(args, "dry_run")
	if dryRun {
		if acceptAll || (hasTasks && rawTasks != nil) {
			return nil, "", errors.New("dry_run=true on nex_task_resolve supports single-task DAG surgery outcomes skip | supersede | cancel")
		}
		var req swarm.ResolveTaskRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		var (
			prev *swarm.DagSurgeryPreview
			err  error
		)
		switch strings.ToLower(strings.TrimSpace(req.Outcome)) {
		case "skip":
			prev, err = e.Swarms.PreviewSkipTask(swarm.SkipTaskRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				TaskName:     req.TaskName,
				Reason:       req.Reason,
				SupersededBy: req.SupersededBy,
				Cascade:      req.Cascade,
				DryRun:       true,
			})
		case "supersede":
			prev, err = e.Swarms.PreviewSupersedeTask(swarm.SkipTaskRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				TaskName:     req.TaskName,
				Reason:       req.Reason,
				SupersededBy: req.SupersededBy,
				Cascade:      req.Cascade,
				DryRun:       true,
			})
		case "cancel":
			prev, err = e.Swarms.PreviewCancelTask(swarm.CancelTaskRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				TaskName:     req.TaskName,
				Reason:       req.Reason,
				Cascade:      req.Cascade,
				DryRun:       true,
			})
		default:
			return nil, "", fmt.Errorf("dry_run=true on nex_task_resolve supports outcomes skip | supersede | cancel (got %q)", req.Outcome)
		}
		if err != nil {
			return nil, "", err
		}
		return prev, formatDagSurgeryPreviewText(prev), nil
	}
	if acceptAll || (hasTasks && rawTasks != nil) {
		var batchReq swarm.ResolveTasksBatchRequest
		if err := remarshal(args, &batchReq); err != nil {
			return nil, "", err
		}
		if batchReq.AcceptAllReviewed || len(batchReq.Tasks) > 0 {
			batchReq.SwarmID = swarmID
			batchReq.CallerConvID = callerConvID
			if boolArg(args, "cascade") {
				for i := range batchReq.Tasks {
					batchReq.Tasks[i].Cascade = true
				}
			}
			res, err := e.Swarms.ResolveTasksBatch(batchReq)
			if err != nil {
				return res, "", err
			}
			var parts []string
			for _, r := range res.Resolved {
				lbl := string(r.Outcome)
				if lbl == "" {
					lbl = r.Status
				}
				if r.Status == swarm.TaskStatusActive && r.Generation > 1 {
					lbl = fmt.Sprintf("rejected->reclaimed(gen=%d,@%s)", r.Generation, r.Assignee)
				} else if r.Status == swarm.TaskStatusSuperseded && len(r.SupersededBy) > 0 {
					lbl = fmt.Sprintf("superseded->[%s]", strings.Join(r.SupersededBy, ","))
				}
				parts = append(parts, fmt.Sprintf("`%s`=%s", r.Name, lbl))
			}
			txt := fmt.Sprintf("Batch resolved **%d** task(s)", len(res.Resolved))
			if len(parts) > 0 {
				txt += ": " + strings.Join(parts, ", ")
			}
			txt += "."
			if len(res.UnlockedTasks) > 0 {
				txt += fmt.Sprintf("\nUnlocked downstream tasks: %s", strings.Join(res.UnlockedTasks, ", "))
			}
			if len(res.Errors) > 0 {
				txt += fmt.Sprintf("\nErrors (%d): %s", len(res.Errors), strings.Join(res.Errors, "; "))
			}
			return res, txt, nil
		}
	}

	var req swarm.ResolveTaskRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	rec, err := e.Swarms.ResolveTask(req)
	if err != nil {
		return nil, "", err
	}
	if req.AutoReclaim && rec.Status == swarm.TaskStatusActive && rec.Generation > 1 {
		txt := fmt.Sprintf("Rejected task `%s` and auto-reclaimed **gen=%d** for **@%s** (protocol=`%.12s`, witness=@%s).",
			rec.Name, rec.Generation, rec.Assignee, rec.ProtocolID, strings.Join(rec.RequiredWitnesses, ",@"))
		return rec, txt, nil
	}
	switch rec.Status {
	case swarm.TaskStatusSkipped, swarm.TaskStatusCancelled, swarm.TaskStatusSuperseded:
		txt := fmt.Sprintf("Resolved task `%s` -> **%s**", rec.Name, rec.Status)
		if len(rec.SupersededBy) > 0 {
			txt += fmt.Sprintf(" (superseded_by=[%s])", strings.Join(rec.SupersededBy, ", "))
		}
		if rec.LifecycleReceipt != nil && rec.LifecycleReceipt.Signature != "" {
			txt += fmt.Sprintf(" [signed lifecycle receipt sig=`%.12s`]", rec.LifecycleReceipt.Signature)
		}
		txt += "."
		return rec, txt, nil
	}
	txt := fmt.Sprintf("Finalized task `%s` -> **%s** (result_hash=`%.16s`, verified offline).", rec.Name, rec.Outcome, rec.ResultHash)
	if rec.ResolutionDisposition != "" && rec.ResolutionDisposition != "continue" && rec.ResolutionDisposition != "retry" {
		txt += fmt.Sprintf(" [disposition=%s]", rec.ResolutionDisposition)
	}
	if len(rec.SuccessorSpecs) > 0 {
		txt += fmt.Sprintf(" [successor_specs=%d]", len(rec.SuccessorSpecs))
	}
	return rec, txt, nil
}

func (e *Executor) dispatchTaskMutate(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	action := strings.ToLower(strings.TrimSpace(strArg(args, "action")))
	dryRun := boolArg(args, "dry_run")
	switch action {
	case "split":
		if err := validateInstantiaPins(args, "subtasks"); err != nil {
			return nil, "", err
		}
		explicitHeavyPtrs := extractHeavyComputeItemPtrs(args["subtasks"])
		rewireDownstreamPtr := boolPtrArg(args, "rewire_downstream")
		var req swarm.SplitTaskRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		req.SwarmID = swarmID
		req.CallerConvID = callerConvID
		req.DryRun = dryRun
		if rewireDownstreamPtr != nil {
			req.RewireDownstream = rewireDownstreamPtr
		}
		for i := range req.Subtasks {
			if i < len(explicitHeavyPtrs) && explicitHeavyPtrs[i] != nil {
				req.Subtasks[i].HeavyCompute = explicitHeavyPtrs[i]
			}
			_ = autoAssignTaskCostTier(&req.Subtasks[i])
		}
		if dryRun {
			prev, err := e.Swarms.PreviewSplitTask(req)
			if err != nil {
				return nil, "", err
			}
			return prev, formatDagSurgeryPreviewText(prev), nil
		}
		res, err := e.Swarms.SplitTask(req)
		if err != nil {
			return nil, "", err
		}
		subNames := make([]string, 0, len(res.Subtasks))
		for _, sub := range res.Subtasks {
			if sub != nil {
				subNames = append(subNames, sub.Name)
			}
		}
		txt := fmt.Sprintf("Split task `%s` -> superseded by **%d** subtask(s): %s", req.TaskName, len(subNames), strings.Join(subNames, ", "))
		if len(res.RewiredDownstream) > 0 {
			txt += fmt.Sprintf(" (rewired downstream: %s)", strings.Join(res.RewiredDownstream, ", "))
		}
		txt += "."
		return res, txt, nil

	case "rewire":
		var req swarm.RewireTaskRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		req.SwarmID = swarmID
		req.CallerConvID = callerConvID
		req.DryRun = dryRun
		if _, hasDeps := args["depends_on"]; hasDeps {
			req.ReplaceDependsOn = true
		}
		if _, hasGates := args["gate_dependencies"]; hasGates {
			req.ReplaceGateDeps = true
		}
		if dryRun {
			prev, err := e.Swarms.PreviewRewireTask(req)
			if err != nil {
				return nil, "", err
			}
			return prev, formatDagSurgeryPreviewText(prev), nil
		}
		rec, err := e.Swarms.RewireTask(req)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Rewired task `%s` (status=%s, spec_rev=%d, deps=%d, gates=%d).",
			rec.Name, rec.Status, rec.SpecRevision, len(rec.PendingDeps), len(rec.GateDeps))
		return rec, txt, nil

	case "update":
		var req swarm.UpdateTaskRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		req.SwarmID = swarmID
		req.CallerConvID = callerConvID
		req.DryRun = dryRun
		if _, hasOwned := args["owned_paths"]; hasOwned && req.OwnedPaths == nil {
			req.OwnedPaths = []string{}
		}
		if _, hasRead := args["read_paths"]; hasRead && req.ReadPaths == nil {
			req.ReadPaths = []string{}
		}
		if _, hasWit := args["required_witnesses"]; hasWit && req.Witnesses == nil {
			req.Witnesses = []string{}
		}
		if dryRun {
			prev, err := e.Swarms.PreviewUpdateTask(req)
			if err != nil {
				return nil, "", err
			}
			return prev, formatDagSurgeryPreviewText(prev), nil
		}
		rec, err := e.Swarms.UpdateTask(req)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Updated task `%s` (status=%s, spec_rev=%d, owned_paths=%d, read_paths=%d).",
			rec.Name, rec.Status, rec.SpecRevision, len(rec.OwnedPaths), len(rec.ReadPaths))
		return rec, txt, nil

	case "hold":
		if boolArg(args, "swarm_wide") {
			if dryRun {
				prev, err := e.Swarms.PreviewSetSwarmPaused(swarmID, callerConvID, true, strArg(args, "reason"))
				if err != nil {
					return nil, "", err
				}
				return prev, formatDagSurgeryPreviewText(prev), nil
			}
			sum, err := e.Swarms.SetSwarmPaused(swarmID, callerConvID, true, strArg(args, "reason"))
			if err != nil {
				return nil, "", err
			}
			return sum, fmt.Sprintf("Paused swarm `%s` (paused=%t): auto-claiming and auto-dispatch suspended.", sum.SwarmID, sum.Paused), nil
		}
		taskName := strArg(args, "task_name")
		if taskName == "" {
			return nil, "", errors.New("task_name is required for nex_task_mutate(action=\"hold\") unless swarm_wide=true")
		}
		holdReq := swarm.HoldTaskRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			TaskName:     taskName,
			Reason:       strArg(args, "reason"),
			DryRun:       dryRun,
		}
		if dryRun {
			prev, err := e.Swarms.PreviewHoldTask(holdReq)
			if err != nil {
				return nil, "", err
			}
			return prev, formatDagSurgeryPreviewText(prev), nil
		}
		rec, err := e.Swarms.HoldTask(holdReq)
		if err != nil {
			return nil, "", err
		}
		return rec, fmt.Sprintf("Placed task `%s` on hold (status=%s, was=%s).", rec.Name, rec.Status, nonEmpty(rec.PreHoldStatus, "-")), nil

	case "resume":
		if boolArg(args, "swarm_wide") {
			if dryRun {
				prev, err := e.Swarms.PreviewSetSwarmPaused(swarmID, callerConvID, false, strArg(args, "reason"))
				if err != nil {
					return nil, "", err
				}
				return prev, formatDagSurgeryPreviewText(prev), nil
			}
			sum, err := e.Swarms.SetSwarmPaused(swarmID, callerConvID, false, strArg(args, "reason"))
			if err != nil {
				return nil, "", err
			}
			return sum, fmt.Sprintf("Resumed swarm `%s` (paused=%t): auto-claiming and auto-dispatch active.", sum.SwarmID, sum.Paused), nil
		}
		taskName := strArg(args, "task_name")
		if taskName == "" {
			return nil, "", errors.New("task_name is required for nex_task_mutate(action=\"resume\") unless swarm_wide=true")
		}
		resReq := swarm.HoldTaskRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			TaskName:     taskName,
			Reason:       strArg(args, "reason"),
			DryRun:       dryRun,
		}
		if dryRun {
			prev, err := e.Swarms.PreviewResumeTask(resReq)
			if err != nil {
				return nil, "", err
			}
			return prev, formatDagSurgeryPreviewText(prev), nil
		}
		rec, err := e.Swarms.ResumeTask(resReq)
		if err != nil {
			return nil, "", err
		}
		return rec, fmt.Sprintf("Resumed task `%s` -> status=%s.", rec.Name, rec.Status), nil

	default:
		return nil, "", fmt.Errorf("unsupported nex_task_mutate action %q (want split | rewire | update | hold | resume)", action)
	}
}

func isBlockingDissentPolicy(p string) bool {
	s := strings.TrimSpace(p)
	return s == "" || s == "block" || s == "block_fast"
}

func (e *Executor) pendingReviewsAcrossScope(explicitSwarmID, callerConvID string, fallbackSwarms []string) []string {
	if explicitSwarmID != "" {
		return e.Swarms.PendingReviewsForMember(explicitSwarmID, callerConvID)
	}
	mems := e.Swarms.MembershipsForConversation(callerConvID)
	if len(mems) <= 1 {
		sid := ""
		if len(mems) == 1 {
			sid = mems[0].SwarmID
		} else if len(fallbackSwarms) == 1 {
			sid = fallbackSwarms[0]
		}
		if sid == "" {
			return nil
		}
		return e.Swarms.PendingReviewsForMember(sid, callerConvID)
	}
	var all []string
	for _, cm := range mems {
		for _, tn := range e.Swarms.PendingReviewsForMember(cm.SwarmID, callerConvID) {
			all = append(all, cm.SwarmID+":"+tn)
		}
	}
	return all
}

func extractHeavyComputeItemPtrs(raw any) []*bool {
	switch list := raw.(type) {
	case []any:
		out := make([]*bool, len(list))
		for i, el := range list {
			if m, ok := el.(map[string]any); ok {
				out[i] = boolPtrArg(m, "heavy_compute")
			}
		}
		return out
	case []map[string]any:
		out := make([]*bool, len(list))
		for i, m := range list {
			out[i] = boolPtrArg(m, "heavy_compute")
		}
		return out
	default:
		return nil
	}
}
