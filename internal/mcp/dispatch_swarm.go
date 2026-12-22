package mcp

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func (e *Executor) dispatchSwarmInit(ctx context.Context, callerConvID, callerRootConvID string, args map[string]any) (any, string, error) {
	req, err := BuildInitSwarmRequest(args, callerConvID, callerRootConvID)
	if err != nil {
		return nil, "", err
	}
	placementPolicy := req.PlacementPolicy
	if hostPeer := strArg(args, "host_peer"); hostPeer != "" {
		if len(req.DeliveryTargets) > 0 {
			return nil, "", errors.New("delivery_targets require a local root coordinator")
		}
		return e.dispatchRemoteSwarmInit(ctx, hostPeer, callerConvID, req)
	}
	// BuildInitSwarmRequest is also used by the remote relay. Opt in only
	// here, after routing locally. The manager detects implicit child
	// requests and retries before applying this default to a new root.
	_, specified := args["planner"]
	req.DefaultPlanner = !specified && req.ParentSwarmID == "" && req.ParentTaskName == ""
	snap, err := e.Swarms.InitSwarm(ctx, req)
	if err != nil {
		return nil, "", err
	}
	txt := fmt.Sprintf("Initialized Nexum Swarm `%s` (%s)\n- **Nexum GoalID:** `%s`\n- **Permission Policy:** `%s`\n- **Auto-Settle:** `%t` (auto_dispatch=`%t`, auto_escalate=`%t`, max_auto_rework=`%d`, infra_retry_budget=`%d`)",
		snap.SwarmID, snap.Title, snap.NexumGoalID, snap.PermissionPolicy, snap.AutoSettle, snap.AutoDispatch, snap.AutoEscalate, snap.MaxAutoRework, snap.InfraRetryBudget)
	if budget := e.Swarms.DAGComputeBudget(ctx); budget.TargetParallelism > 0 {
		txt += fmt.Sprintf("\n- **Greedy Compute Budget:** %s — decompose aggressively into independent parallel tasks and minimize serial `depends_on` edges.", budget.Summary())
	}
	if snap.Planner == swarm.PlannerCogitamus {
		txt += fmt.Sprintf("\n- **Cogitamus** proposed the graph. The coordinator signed %d tasks at plan head `%s`. Background refinement pass limit `%d`. Check nex_swarm_status before adding tasks. Enroll workers and independent verifiers to execute.", len(snap.Tasks), snap.NexumPlanHead, snap.RefinementPasses)
		if focus := swarm.PlanReviewFocus(ctx, snap); len(focus) != 0 {
			var names []string
			for _, name := range focus {
				names = append(names, fmt.Sprintf("%q", name))
			}
			txt += "\n- Review the dependencies of " + strings.Join(names, ", ") + " first. This suggestion leaves execution order unchanged."
		}
	}
	if driver, ok := e.LS.(interface{ DriverMeta() harness.Meta }); ok && driver.DriverMeta().Capabilities.SupportsAuxPane {
		txt += "\n- **Live UI:** [Open Nectere Board](" + AuxPaneURI(snap.SwarmID) + ")"
	} else {
		txt += "\n- **Live UI:** Select Open on the Nectere swarm card for the full board."
	}
	effPlacementPolicy := placementPolicy
	if strings.TrimSpace(snap.PlacementPolicy) != "" {
		effPlacementPolicy = swarm.NormalizePlacementPolicy(snap.PlacementPolicy)
	}
	if effPlacementPolicy != "" {
		txt += fmt.Sprintf("\n- **Placement Policy:** `%s`", effPlacementPolicy)
	}
	if snap.AnnealingMode != "" || snap.AutoDepthDecay || snap.WTUOffloadCtxTokens > 0 {
		txt += fmt.Sprintf("\n- **Annealing:** mode=`%s`, auto_depth_decay=`%t`, wtu_offload_ctx_tokens=`%d`",
			nonEmpty(snap.AnnealingMode, "off"), snap.AutoDepthDecay, snap.WTUOffloadCtxTokens)
	}
	if snap.Lineage != nil && snap.Lineage.Depth > 0 {
		txt += fmt.Sprintf("\n- **Lineage:** depth=%d, parent=`%s` (task=`%s`), path_lease_mode=`%s`",
			snap.Lineage.Depth, snap.Lineage.ParentSwarmID, snap.Lineage.ParentTaskName, snap.PathLeaseMode)
		if snap.Recursion != nil && snap.Recursion.MaxCostTierRank > 0 {
			txt += fmt.Sprintf(", max_cost_tier_rank=%d", snap.Recursion.MaxCostTierRank)
		}
		if req.ReadOnly {
			txt += ", read_only=`true`"
		}
	} else if req.ReadOnly {
		txt += "\n- **Read-Only:** `true`"
	}
	if snap.RequireStrictCrossFamily {
		txt += "\n- **Strict Cross-Family:** `true`"
	}
	if snap.GuidedReview {
		txt += "\n- **Guided Review:** `true`"
	}
	if ap := snap.AutoPausePolicy; ap != nil && (ap.MaxFailedTasks > 0 || ap.MaxIssueRatio > 0 || ap.PauseOnTamperedRationale) {
		txt += fmt.Sprintf("\n- **Auto-Pause Policy:** max_failed_tasks=%d, max_issue_ratio=%.2f, pause_on_tampered_rationale=%t",
			ap.MaxFailedTasks, ap.MaxIssueRatio, ap.PauseOnTamperedRationale)
	}
	if dmp := snap.DynamicModelPolicy; dmp != nil {
		txt += fmt.Sprintf("\n- **Dynamic Model Policy:** mode=`%s`, treatment_pct=%d, safe_step_gate=`%t`, start_routing=`%t`, graph_propagation=`%t`, allow_lite_tail=`%t`, parent_mid_task_comlink=`%t`, cache_break_even_gate=`%t`, single_jump_on_cache_bust=`%t`, cross_tier_escalation=`%t`, escalation_all_roles=`%t`",
			dmp.Mode, dmp.TreatmentPct, dmp.SafeStepGate, dmp.StartRoutingEnabled, dmp.GraphPropagationEnabled, dmp.AllowLiteTail, dmp.ParentMidTaskComlinkEnabled, dmp.CacheBreakEvenGate, dmp.SingleJumpOnCacheBust, dmp.CrossTierEscalation, dmp.EscalationAllRoles)
		if dmp.ExperimentID != "" {
			txt += fmt.Sprintf(", experiment_id=`%s`", dmp.ExperimentID)
		}
	}
	if snap.ProtocolVersion >= swarm.ProtocolVersionV3 || snap.GoalStoreMode == swarm.GoalStoreSharded ||
		(snap.ConsensusMode != "" && snap.ConsensusMode != swarm.ConsensusModeSingle) || snap.ThresholdT > 0 {
		txt += fmt.Sprintf("\n- **Nexum v3.1.0:** protocol=`v%d`, goal_store=`%s`, consensus=`%s`",
			max(snap.ProtocolVersion, swarm.ProtocolVersionV3), nonEmpty(snap.GoalStoreMode, swarm.GoalStoreDefault), nonEmpty(snap.ConsensusMode, swarm.ConsensusModeSingle))
		if snap.ThresholdT > 0 {
			txt += fmt.Sprintf(", threshold=(%d,%d)", snap.ThresholdT, snap.ThresholdN)
		}
		if snap.EpochHeight > 0 {
			txt += fmt.Sprintf(", epoch=#%d", snap.EpochHeight)
		}
	}
	if footer, _ := e.activeWorkspacePeersSummary(ctx, snap, callerConvID, callerRootConvID); footer != "" {
		txt += footer
	}
	return snap, txt, nil
}

func (e *Executor) dispatchSwarmStatus(ctx context.Context, swarmID, callerConvID, callerRootConvID string, args map[string]any) (any, string, error) {
	waitSeconds, afterSeq := intArg(args, "wait_seconds"), intArg(args, "after_seq")
	if waitSeconds < 0 || waitSeconds > 20 || afterSeq < 0 {
		return nil, "", errors.New("wait_seconds must be between 0 and 20 and after_seq must be nonnegative")
	}
	if waitSeconds > 0 {
		if args["after_seq"] == nil {
			return nil, "", errors.New("pass the previous swarm.board_seq as after_seq when using wait_seconds")
		}
		if err := e.Swarms.WaitForBoardChange(ctx, swarmID, uint64(afterSeq), time.Duration(waitSeconds)*time.Second); err != nil {
			return nil, "", err
		}
	}
	snap, ok := e.Swarms.GetSwarm(swarmID)
	if !ok {
		return nil, "", fmt.Errorf("swarm %q not found", swarmID)
	}
	uiPrefs, prefsErr := e.applyInlineUIPrefsPatch(args)
	if prefsErr != nil {
		return nil, "", prefsErr
	}
	ready, _ := e.Swarms.ReadyTasks(snap.SwarmID)
	effStats := swarm.ComputeEffectiveTaskStats(snap)
	outcome := e.Swarms.OutcomeForCaller(snap, effStats, callerConvID)
	orphanHints := swarm.DetectOrphanTaskHints(snap)
	if orphanHints == nil {
		orphanHints = []swarm.OrphanTaskHint{}
	}
	var disc *swarm.SwarmGoalDiscovery
	if snap.Status == swarm.SwarmStatusActive && len(snap.Tasks) > 0 {
		if d, err := e.Swarms.DiscoverSwarmGoal(snap.SwarmID); err == nil {
			disc = d
		}
	}
	latestCardGen := e.latestCardGen(callerConvID, snap.SwarmID)
	if latestCardGen == 0 && strings.TrimSpace(callerConvID) == "" && strings.TrimSpace(snap.CoordinatorConvID) != "" {
		latestCardGen = e.latestCardGen(snap.CoordinatorConvID, snap.SwarmID)
	}
	out := map[string]any{
		"swarm":           snap,
		"ready_tasks":     ready,
		"effective_stats": effStats,
		"outcome":         outcome,
		"orphan_hints":    orphanHints,
		"ui_prefs":        uiPrefs,
		"latest_card_gen": latestCardGen,
		"compute_budget":  e.Swarms.DAGComputeBudget(ctx),
	}
	totalTokens := e.swarmTotalTokens(snap)
	if totalTokens > 0 {
		out["total_tokens"] = totalTokens
	}
	if disc != nil {
		out["discovery"] = disc
		if len(disc.Reclaimable) > 0 {
			out["reclaimable_tasks"] = disc.Reclaimable
		}
		if len(disc.DependenciesMismatch) > 0 {
			out["dependencies_mismatch"] = disc.DependenciesMismatch
		}
		if len(disc.GatesMismatch) > 0 {
			out["gates_mismatch"] = disc.GatesMismatch
		}
	}
	txt := formatSwarmStatus(snap, ready, disc, effStats, orphanHints, outcome)
	if callerConvID != "" && callerConvID == snap.CoordinatorConvID {
		if routing := swarm.RoutingSummary(e.Swarms, snap); routing != nil {
			out["routing"] = routing
			if advice := swarm.RoutingAdvice(e.Swarms, snap); advice != "" {
				txt += "\n\n" + advice
			}
		}
	}
	if boolArg(args, "include_quota") {
		var catalog []lsclient.ModelInfo
		if e.LS != nil {
			if models, err := e.LS.GetModels(ctx); err == nil {
				catalog = models
			}
		}
		report := swarm.BuildQuotaReport(snap, e.effectiveHost(), catalog, totalTokens, time.Now())
		seeds := make(map[string]string)
		swarm.CollectSwarmUsageSeeds(seeds, snap, "", false)
		report.IncludeUsage(e.Swarms.UsageTracker().AggregateCached(ctx, e.LS, "swarm:"+snap.SwarmID+":"+snap.Status, snap.Status != swarm.SwarmStatusActive, seeds))
		out["quota"] = report
		txt += "\n\n" + report.Summary()
	}
	if footer, peers := e.activeWorkspacePeersSummary(ctx, snap, callerConvID, callerRootConvID); footer != "" {
		txt += footer
		out["workspace_peers"] = peers
	}
	if unreadFari := e.Swarms.FariUnreadThreads(snap.SwarmID, callerConvID); len(unreadFari) > 0 {
		out["fari_unread_threads"] = unreadFari
		var fb strings.Builder
		fb.WriteString("\n### Unread Fari Threads\n")
		for _, ut := range unreadFari {
			fmt.Fprintf(&fb, "- @%s (%d unread, count=%d, acked=%d)", ut.Peer, ut.UnreadCount, ut.Count, ut.Acked)
			callArgs := fmt.Sprintf("swarm_id=%q, action=\"read\", peer=%q", snap.SwarmID, ut.Peer)
			if ut.TaskName != "" {
				fmt.Fprintf(&fb, " task=`%s`", ut.TaskName)
				callArgs += fmt.Sprintf(", task_name=%q", ut.TaskName)
			}
			if ut.Decision != "" {
				fmt.Fprintf(&fb, " decision=`%s`", ut.Decision)
				callArgs += fmt.Sprintf(", decision=%q", ut.Decision)
			}
			fmt.Fprintf(&fb, " — call `nex_fari(%s, unread_only=true)`\n", callArgs)
		}
		txt += fb.String()
	}
	prior := strArg(args, "status_digest")
	if prior == "" {
		return out, txt, nil
	}
	digest := coordinationDigest(snap, out, txt)
	if digest == "" {
		return out, txt, nil
	}
	if digest == prior && args["after_seq"] != nil && uint64(afterSeq) == snap.BoardSeq &&
		snap.Status == swarm.SwarmStatusActive && !snap.Paused && !snap.Archived &&
		!boolArg(args, "include_quota") && args["set_ui_prefs"] == nil && !hasPendingAttention(snap) {
		out = map[string]any{
			"unchanged":       true,
			"swarm":           map[string]any{"swarm_id": snap.SwarmID, "board_seq": snap.BoardSeq, "status": snap.Status},
			"latest_card_gen": latestCardGen,
		}
		if totalTokens > 0 {
			out["total_tokens"] = totalTokens
		}
		txt = fmt.Sprintf("Coordination unchanged at board #%d.", snap.BoardSeq)
	}
	out["status_digest"] = digest
	return out, txt + "\nstatus_digest=" + digest, nil
}

// Receipts, review state and peer activity can change without advancing the
// board. Compare the caller's full view, ignoring only sampling noise. Known
// token totals are sent even on a match. The digest is a cache validator,
// never an authorization or proof. A serialization failure forces a full read.
func coordinationDigest(snap *swarm.SwarmSnapshot, out map[string]any, text string) string {
	view := maps.Clone(out)
	delete(view, "total_tokens")
	s := *snap
	s.RuntimeMetrics = nil
	s.Members = maps.Clone(snap.Members)
	for name, member := range s.Members {
		m := *member
		m.LastActiveAt = time.Time{}
		s.Members[name] = &m
	}
	view["swarm"] = &s
	if disc, ok := view["discovery"].(*swarm.SwarmGoalDiscovery); ok {
		d := *disc
		d.CacheMissValidations = 0
		view["discovery"] = &d
	}
	h := sha256.New()
	if err := json.NewEncoder(h).Encode(view); err != nil {
		return ""
	}
	h.Write([]byte(text))
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil)[:16])
}

func hasPendingAttention(snap *swarm.SwarmSnapshot) bool {
	for _, event := range snap.Attention {
		if event.Pending {
			return true
		}
	}
	return false
}

func (e *Executor) dispatchWait(explicitSwarmID, swarmID, callerConvID string, args map[string]any) (any, string, error) {
	if strArg(args, "tool_name") != "" || strArg(args, "task_name") != "" || strArg(args, "content") != "" {
		return nil, "", errors.New("wrong tool: nex_wait does not accept task_name, content, or nested tool_name; call ToolName=\"nex_work_report\" directly with task_name, content, summary, and park=true")
	}
	waitScope := explicitSwarmID
	if waitScope == "" {
		waitScope = swarmID
	}
	wakeMode := strArg(args, "wake_mode")
	if sid := e.foregroundCoordinatorSwarm(callerConvID, waitScope); sid != "" {
		res, seq, err := e.Swarms.CoordinatorWaitStatus(sid, callerConvID, wakeMode)
		if err != nil {
			return nil, "", err
		}
		e.Swarms.RecordMCPActivity(callerConvID)
		out := formatWaitStructured(res)
		out["swarm_id"], out["board_seq"] = sid, seq
		txt := fmt.Sprintf("Stay in this chat. Call nex_swarm_status(swarm_id=%q, status_digest=\"start\"). Review artifacts and resolve authorized tasks. While waiting, repeat with the latest status_digest, after_seq=swarm.board_seq (currently %d) and wait_seconds=20. Omit status_digest for a full refresh. When settled, finish the swarm and reply here with findings, files changed and checks run.", sid, seq)
		return out, txt, nil
	}
	res, err := e.Swarms.MarkWaitMultiWithOptions(callerConvID, waitScope, wakeMode, swarm.WaitOptions{
		AllowParkWithActiveLease: boolArg(args, "allow_park_with_active_lease"),
		BlockedOnPkg:             strArg(args, "blocked_on_pkg"),
		BlockedOnTask:            strArg(args, "blocked_on_task"),
		BlockedOnMember:          strArg(args, "blocked_on_member"),
		MaxWaitSec:               intArg(args, "max_wait_sec"),
	})
	if err != nil {
		return nil, "", err
	}
	return formatWaitStructured(res), formatWaitText(res), nil
}

// A Codex root coordinator can report to the user in its own turn. Workers and
// coordinators with multiple enrollments continue to use the normal park/wake path.
func (e *Executor) foregroundCoordinatorSwarm(callerConvID, scope string) string {
	driver, ok := e.LS.(interface{ DriverMeta() harness.Meta })
	if !ok || driver.DriverMeta().Name != harness.HostCodex {
		return ""
	}
	members := e.Swarms.MembershipsForConversation(callerConvID)
	if len(members) != 1 || members[0].Depth != 0 || members[0].Role != swarm.RoleCoordinator {
		return ""
	}
	sid := members[0].SwarmID
	if scope != "" && !strings.EqualFold(scope, "all") && scope != sid {
		return ""
	}
	return sid
}

func formatWaitStructured(res *swarm.WaitResult) map[string]any {
	hasBlocking := res.PendingWork.HasBlocking()
	out := map[string]any{
		"member":       res.MemberRecord,
		"parked":       res.Parked,
		"has_blocking": hasBlocking,
	}
	if res.Reason != "" {
		out["reason"] = res.Reason
	}
	if res.PendingWork != nil {
		out["pending_work"] = res.PendingWork
	}
	return out
}

func formatWaitText(res *swarm.WaitResult) string {
	if res == nil || res.MemberRecord == nil {
		return "Wait status unavailable."
	}
	hasBlocking := res.PendingWork.HasBlocking()
	if !res.Parked {
		var b strings.Builder
		fmt.Fprintf(&b, "Refused to park @%s (parked=false, has_blocking=%t): %s\nHandle the blocking pending work below before calling `nex_wait` again:",
			res.Name, hasBlocking, nonEmpty(res.Reason, "blocking pending work exists"))
		if pw := res.PendingWork; pw != nil {
			for _, tn := range pw.BlockingActiveTasks {
				fmt.Fprintf(&b, "\n- **Active task lease:** `%s` (submit via `nex_work_report`, delegate to a child swarm, or call `nex_wait(allow_park_with_active_lease=true)` if blocked on a peer)", tn)
			}
			for _, pr := range pw.PendingReviews {
				fmt.Fprintf(&b, "\n- **Pending witness review:** `%s` (assignee=@%s, digest=`%.12s`): %s",
					pr.TaskName, pr.Assignee, pr.Digest, nonEmpty(pr.Summary, pr.AcceptanceCriteria))
			}
			for _, tn := range pw.PendingResolves {
				fmt.Fprintf(&b, "\n- **Ready to resolve:** `%s`", tn)
			}
			for _, oa := range pw.OpenAccords {
				fmt.Fprintf(&b, "\n- **Open Accord ballot:** `%s` (%s, options=[%s]): %s",
					oa.GateID, oa.Privacy, strings.Join(oa.Options, ", "), oa.Purpose)
			}
			for _, um := range pw.UnreadMentions {
				fmt.Fprintf(&b, "\n- **Unread mention #%d** from @%s: %s", um.Seq, um.Author, um.Text)
			}
		}
		return b.String()
	}
	if res.PendingWork != nil && len(res.PendingWork.ActiveTasks) > 0 {
		return fmt.Sprintf("Parked @%s in zero-token waiting state with advisory active lease(s) (parked=true, has_blocking=false, wake_mode=%s, cursor=#%d): %s. End your turn now.",
			res.Name, res.WakeMode, res.LastReadSeq, res.Reason)
	}
	return fmt.Sprintf("Parked @%s in zero-token waiting state (parked=true, has_blocking=false, wake_mode=%s, cursor=#%d). End your turn now.",
		res.Name, res.WakeMode, res.LastReadSeq)
}

func formatSwarmStatus(snap *swarm.SwarmSnapshot, ready []string, disc *swarm.SwarmGoalDiscovery, effStats swarm.EffectiveTaskStats, orphanHints []swarm.OrphanTaskHint, outcome swarm.Outcome) string {
	var b strings.Builder
	// Indent as literal text so a worker-supplied excerpt can't create a
	// Markdown link, heading or other control in the status answer.
	fmt.Fprintf(&b, "    %s\n\n", strings.ReplaceAll(outcome.Text, "\n", "\n    "))
	fmt.Fprintf(&b, "## Nexum Swarm: %s (`%s`)\n", snap.Title, snap.SwarmID)
	statusSuffix := ""
	if snap.Paused {
		statusSuffix += " [PAUSED]"
	}
	if snap.Archived {
		statusSuffix += " [ARCHIVED]"
	}
	fmt.Fprintf(&b, "- **Status:** %s%s | **GoalID:** `%.16s` | **PlanHead:** `%.16s` | **Board Head:** #%d\n",
		snap.Status, statusSuffix, snap.NexumGoalID, snap.NexumPlanHead, snap.BoardSeq)
	if effStats.TotalTasks > 0 {
		fmt.Fprintf(&b, "- **Effective Progress:** %d/%d accepted (active=%d, pending=%d, held=%d, blocked=%d, failed=%d, skipped=%d, issues=%d)\n",
			effStats.Accepted, effStats.EffectiveTotal, effStats.Active, effStats.Pending, effStats.Held, effStats.Blocked, effStats.Failed, effStats.Skipped, effStats.IssueCount)
	}
	if snap.ProtocolVersion >= swarm.ProtocolVersionV3 || snap.GoalStoreMode == swarm.GoalStoreSharded ||
		(snap.ConsensusMode != "" && snap.ConsensusMode != swarm.ConsensusModeSingle) || snap.EpochHeight > 0 {
		fmt.Fprintf(&b, "- **Nexum v3:** protocol=`v%d` | goal_store=`%s` | consensus=`%s`",
			max(snap.ProtocolVersion, swarm.ProtocolVersionV3), nonEmpty(snap.GoalStoreMode, swarm.GoalStoreDefault), nonEmpty(snap.ConsensusMode, swarm.ConsensusModeSingle))
		if snap.EpochHeight > 0 {
			fmt.Fprintf(&b, " | epoch=#%d root=`%.12s`", snap.EpochHeight, snap.StateRoot)
		}
		b.WriteString("\n")
	}
	b.WriteString("\n### Members\n")
	memberNames := make([]string, 0, len(snap.Members))
	for name := range snap.Members {
		memberNames = append(memberNames, name)
	}
	sort.Strings(memberNames)
	for _, name := range memberNames {
		mem := snap.Members[name]
		fmt.Fprintf(&b, "- **@%s** (%s, %s, ws=%s) — **%s**", mem.Name, mem.Role, nonEmpty(mem.ModelLabel, "default"), mem.WorkspaceMode, mem.State)
		if mem.Worktree != nil {
			fmt.Fprintf(&b, " branch=`%s`", mem.Worktree.Branch)
		}
		b.WriteString("\n")
	}
	if len(snap.TaskOrder) > 0 {
		b.WriteString("\n### Tasks\n")
		for _, tn := range snap.TaskOrder {
			t := snap.Tasks[tn]
			fmt.Fprintf(&b, "- `%s`: **%s** (gen=%d, assignee=@%s, witnesses=@%s)\n",
				t.Name, t.Status, t.Generation, nonEmpty(t.Assignee, "-"), strings.Join(t.RequiredWitnesses, ",@"))
		}
	}
	if len(ready) > 0 {
		fmt.Fprintf(&b, "\n**Ready (CoordinationStore.ReadyTasks):** %s\n", strings.Join(ready, ", "))
	}
	if len(orphanHints) > 0 {
		b.WriteString("\n### Orphan Task Hints\n")
		for _, oh := range orphanHints {
			fmt.Fprintf(&b, "- `%s` (%s): owned paths already covered by accepted task(s) [%s] (%s)\n",
				oh.TaskName, oh.Status, strings.Join(oh.CoveredByTasks, ", "), strings.Join(oh.CoveredPaths, ", "))
		}
	}
	if disc != nil && (len(disc.Reclaimable) > 0 || len(disc.DependenciesMismatch) > 0 || len(disc.GatesMismatch) > 0) {
		b.WriteString("\n### Goal Discovery Alerts (DiscoverGoal)\n")
		if len(disc.Reclaimable) > 0 {
			fmt.Fprintf(&b, "- **Reclaimable tasks:** %s\n", strings.Join(disc.Reclaimable, ", "))
		}
		if len(disc.DependenciesMismatch) > 0 {
			fmt.Fprintf(&b, "- **Dependency outcome mismatches:** %s\n", strings.Join(disc.DependenciesMismatch, ", "))
		}
		if len(disc.GatesMismatch) > 0 {
			fmt.Fprintf(&b, "- **AccordGate outcome mismatches:** %s\n", strings.Join(disc.GatesMismatch, ", "))
		}
	}
	if len(snap.AccordOrder) > 0 {
		b.WriteString("\n### Accords\n")
		for _, gid := range snap.AccordOrder {
			ac := snap.Accords[gid]
			winner := "-"
			if ac.Outcome != nil && ac.Outcome.WinningOptionID != "" {
				winner = ac.Outcome.WinningOptionID
			}
			votersCast := make(map[string]struct{}, len(ac.Ballots))
			for _, bl := range ac.Ballots {
				votersCast[bl.Voter] = struct{}{}
			}
			fmt.Fprintf(&b, "- `%s` (%s): **%s** (voters=%d/%d, winner=%s)",
				ac.GateID, ac.Privacy, ac.Phase, len(votersCast), len(ac.Voters), winner)
			if gs := formatGuardStatusesBrief(ac.GuardStatuses); gs != "" {
				fmt.Fprintf(&b, " %s", gs)
			}
			if len(ac.ActuatedResults) > 0 {
				fmt.Fprintf(&b, " [actuated=%d]", len(ac.ActuatedResults))
			}
			b.WriteString("\n")
		}
	}
	var pendingAttns []swarm.AttentionEvent
	for _, ev := range snap.Attention {
		if ev.Pending {
			pendingAttns = append(pendingAttns, ev)
		}
	}
	if len(pendingAttns) > 0 {
		b.WriteString("\n### Pending Attention\n")
		for _, ev := range pendingAttns {
			fmt.Fprintf(&b, "- `%s` (%s): %s\n", ev.ID, ev.Kind, ev.Summary)
		}
	}
	return b.String()
}

func (e *Executor) dispatchScriptum(ctx context.Context, callerConvID string, args map[string]any) (any, string, error) {
	rawAction := strings.ToLower(strings.TrimSpace(strArg(args, "action")))
	if rawAction == "" {
		return nil, "", errors.New("action is required (open, read, edit, sync, resolve, report, apply, or discard)")
	}
	_, action, ok := normalizeScriptumAction(rawAction)
	if !ok {
		return nil, "", fmt.Errorf("unknown scriptum action %q (expected open, read, edit, sync, resolve, report, apply, or discard)", rawAction)
	}
	explicitSwarmID := strArg(args, "swarm_id")
	if explicitSwarmID == "" || strArg(args, "task_name") == "" {
		return nil, "", errors.New("scriptum requires explicit swarm_id and task_name")
	}
	verifiedSwarmID, err := e.Swarms.ResolveTargetSwarm(callerConvID, explicitSwarmID, "nex_scriptum", action, strArg(args, "task_name"), "")
	if err != nil {
		return nil, "", err
	}
	if backend, ok := args["backend"]; ok && (action != "scriptum_open" || backend != "codex") {
		return nil, "", errors.New("backend is only supported for scriptum_open with value codex")
	}
	if action == "scriptum_edit" || action == "scriptum_resolve" {
		for _, field := range []string{"revision", "offset", "before", "after", "reason"} {
			if args[field] == nil {
				return nil, "", fmt.Errorf("%s requires %s", action, field)
			}
		}
	}
	var req swarm.ScriptumRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	reply, err := e.Swarms.Scriptum(ctx, verifiedSwarmID, callerConvID, action, req)
	if err != nil {
		return nil, "", err
	}
	raw, err := json.Marshal(reply)
	return reply, string(raw), err
}

func (e *Executor) dispatchWorkspace(ctx context.Context, callerConvID, callerRootConvID string, args map[string]any) (any, string, error) {
	action := strings.ToLower(strArg(args, "action"))
	if action == "" {
		return nil, "", errors.New("action is required (workspace bus or scriptum action)")
	}
	if strings.HasPrefix(action, "scriptum_") {
		return e.dispatchScriptum(ctx, callerConvID, args)
	}
	explicitSwarmID := strArg(args, "swarm_id")
	verifiedSwarmID := ""
	if explicitSwarmID != "" && action != "status" {
		resolved, err := e.Swarms.ResolveTargetSwarm(callerConvID, explicitSwarmID, "nex_workspace", action, "", "")
		if err != nil {
			return nil, "", err
		}
		verifiedSwarmID = resolved
	}
	wsKey := strArg(args, "ws_key")
	wsURIs := strSliceArg(args, "workspace_uris")

	switch action {

	case "status":
		req := swarm.WorkspaceStatusRequest{
			WSKey:         wsKey,
			WorkspaceURIs: wsURIs,
			CallerConvID:  callerConvID,
			RootConvID:    callerRootConvID,
		}
		if rawDirty, hasDirty := args["include_dirty"]; hasDirty && rawDirty != nil {
			v := boolArg(args, "include_dirty")
			req.IncludeDirty = &v
		}
		rep, err := e.Swarms.WorkspaceStatus(ctx, req)
		if err != nil {
			return nil, "", err
		}
		return rep, formatWorkspaceStatus(rep), nil

	case "join":
		sess, err := e.Swarms.WorkspaceJoin(swarm.WorkspaceJoinRequest{
			WSKey:         wsKey,
			WorkspaceURIs: wsURIs,
			CallerConvID:  callerConvID,
			RootConvID:    callerRootConvID,
			Label:         strArg(args, "label"),
			Goal:          strArg(args, "goal"),
			Paths:         workspacePathsArg(args),
			TTLSeconds:    intArg(args, "ttl_seconds"),
		})
		if err != nil {
			return nil, "", err
		}
		claimed := sortedSoftClaimPaths(sess.SoftClaims)
		txt := fmt.Sprintf("Joined workspace `%s` as `%s` (expires=%s)", sess.WSKey, sess.SessionID, sess.ExpiresAt.Format(time.RFC3339))
		if len(claimed) > 0 {
			txt += fmt.Sprintf(" with soft claims: %s", strings.Join(claimed, ", "))
		}
		return sess, txt, nil

	case "claim":
		sess, err := e.Swarms.WorkspaceClaim(swarm.WorkspaceClaimRequest{
			WSKey:         wsKey,
			WorkspaceURIs: wsURIs,
			CallerConvID:  callerConvID,
			RootConvID:    callerRootConvID,
			Label:         strArg(args, "label"),
			Goal:          strArg(args, "goal"),
			Paths:         workspacePathsArg(args),
			TTLSeconds:    intArg(args, "ttl_seconds"),
		})
		if err != nil {
			return nil, "", err
		}
		claimed := sortedSoftClaimPaths(sess.SoftClaims)
		txt := fmt.Sprintf("Registered advisory soft path claims for `%s` on `%s`: %s (expires=%s)",
			sess.SessionID, sess.WSKey, strings.Join(claimed, ", "), sess.ExpiresAt.Format(time.RFC3339))
		return sess, txt, nil

	case "release":
		sess, err := e.Swarms.WorkspaceRelease(swarm.WorkspaceReleaseRequest{
			WSKey:         wsKey,
			WorkspaceURIs: wsURIs,
			CallerConvID:  callerConvID,
			Paths:         workspacePathsArg(args),
		})
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Released soft path claims for `%s` on `%s` (remaining=%d).",
			nonEmpty(sess.SessionID, sess.ConvID), sess.WSKey, len(sess.SoftClaims))
		return sess, txt, nil

	case "note":
		var req swarm.WorkspaceNoteRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		req.WSKey = nonEmpty(req.WSKey, wsKey)
		if len(req.WorkspaceURIs) == 0 {
			req.WorkspaceURIs = wsURIs
		}
		// Never trust unverified swarm_id from tool input; use membership-verified ID only.
		req.CallerConvID = callerConvID
		req.SwarmID = verifiedSwarmID
		if len(req.Paths) == 0 {
			req.Paths = workspacePathsArg(args)
		}
		ev, err := e.Swarms.WorkspaceNote(req)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Recorded workspace note #%d `%s` [%s/%s] from `%s`: %s",
			ev.Seq, ev.ID, ev.Intent, nonEmpty(ev.Status, "open"), ev.FromSession, nonEmpty(ev.Title, truncateWorkspaceText(ev.Body, 80)))
		return ev, txt, nil

	case "message":
		var req swarm.WorkspaceMessageRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		req.WSKey = nonEmpty(req.WSKey, wsKey)
		if len(req.WorkspaceURIs) == 0 {
			req.WorkspaceURIs = wsURIs
		}
		// Never trust unverified swarm_id from tool input; use membership-verified ID only.
		req.CallerConvID = callerConvID
		req.RootConvID = callerRootConvID
		req.SwarmID = verifiedSwarmID
		if len(req.Paths) == 0 {
			req.Paths = workspacePathsArg(args)
		}
		if strings.TrimSpace(req.Text) == "" {
			req.Text = nonEmpty(strArg(args, "body"), strArg(args, "message"))
		}
		ev, err := e.Swarms.WorkspaceMessage(req)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Sent workspace message #%d from `%s` -> `%s` (intent=%s, ttl_hops=%d, silent=%t).",
			ev.Seq, ev.FromSession, nonEmpty(ev.ToSession, "all"), nonEmpty(ev.Intent, "fyi"), ev.TTLHops, ev.Silent)
		return ev, txt, nil

	case "read":
		rawSince := intFromAny(args["since_seq"])
		if rawSince < 0 {
			rawSince = 0
		}
		res, err := e.Swarms.WorkspaceRead(swarm.WorkspaceReadRequest{
			WSKey:         wsKey,
			WorkspaceURIs: wsURIs,
			CallerConvID:  callerConvID,
			SwarmID:       verifiedSwarmID,
			SinceSeq:      uint64(rawSince),
			UnreadOnly:    boolArg(args, "unread_only"),
			Kind:          strArg(args, "kind"),
			Path:          strArg(args, "path"),
			From:          strArg(args, "from"),
			Limit:         intFromAny(args["limit"]),
		})
		if err != nil {
			return nil, "", err
		}
		return res, formatWorkspaceRead(res), nil

	case "expand_lease":
		sid := verifiedSwarmID
		if sid == "" {
			var rErr error
			sid, rErr = e.Swarms.ResolveTargetSwarm(callerConvID, "", "nex_workspace", action, strArg(args, "task_name"), "")
			if rErr != nil {
				return nil, "", rErr
			}
		}
		res, err := e.Swarms.ExpandTaskLease(swarm.ExpandTaskLeaseRequest{
			SwarmID:                 sid,
			CallerConvID:            callerConvID,
			TaskName:                strArg(args, "task_name"),
			Paths:                   workspacePathsArg(args),
			IncludeMatchingPkgTests: boolArg(args, "include_matching_pkg_tests"),
		})
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Expanded lease on task `%s` (+%d path(s): `%s`; total owned_paths=%d).",
			res.TaskName, len(res.AddedPaths), strings.Join(res.AddedPaths, ", "), len(res.OwnedPaths))
		return res, txt, nil

	case "leave":
		if err := e.Swarms.WorkspaceLeave(swarm.WorkspaceLeaveRequest{
			WSKey:         wsKey,
			WorkspaceURIs: wsURIs,
			CallerConvID:  callerConvID,
		}); err != nil {
			return nil, "", err
		}
		return map[string]any{"left": true, "conv_id": callerConvID}, "Left workspace room and cleared soft path claims.", nil

	default:
		return nil, "", fmt.Errorf("unknown nex_workspace action %q (want status, join, claim, release, note, message, read, leave, or expand_lease)", action)
	}
}

func (e *Executor) activeWorkspacePeersSummary(ctx context.Context, snap *swarm.SwarmSnapshot, callerConvID, callerRootConvID string) (string, map[string]any) {
	if e == nil || e.Swarms == nil || snap == nil || len(snap.WorkspaceURIs) == 0 {
		return "", nil
	}
	includeDirty := false
	rep, err := e.Swarms.WorkspaceStatus(ctx, swarm.WorkspaceStatusRequest{
		WorkspaceURIs: snap.WorkspaceURIs,
		CallerConvID:  callerConvID,
		RootConvID:    callerRootConvID,
		IncludeDirty:  &includeDirty,
	})
	if err != nil || rep == nil {
		return "", nil
	}
	var sibSwarms []swarm.WorkspaceSwarmPeer
	for _, sw := range rep.Swarms {
		if sw.SwarmID == snap.SwarmID {
			continue
		}
		sibSwarms = append(sibSwarms, sw)
	}
	if len(sibSwarms) == 0 && len(rep.Solos) == 0 && len(rep.Remotes) == 0 {
		return "", nil
	}

	var b strings.Builder
	b.WriteString("\n\n### Active Workspace Peers\n")
	shown := 0
	const maxPeers = 8
	for _, sw := range sibSwarms {
		if shown >= maxPeers {
			break
		}
		shown++
		tag := ""
		if sw.IsolatedWorktree {
			tag = ", worktree"
		}
		if sw.Branch != "" {
			tag += ", branch=" + sw.Branch
		}
		var paths []string
		for _, l := range sw.Leases {
			if l.Mode == "write" || l.ReviewPin {
				paths = append(paths, l.Path)
			}
		}
		pathSummary := ""
		if len(paths) > 0 {
			if len(paths) > 5 {
				pathSummary = fmt.Sprintf(": %s (+%d more)", strings.Join(paths[:5], ", "), len(paths)-5)
			} else {
				pathSummary = ": " + strings.Join(paths, ", ")
			}
		}
		fmt.Fprintf(&b, "- **Swarm** `%s` (%q, tasks=%d%s)%s\n", sw.SwarmID, truncateWorkspaceText(sw.Title, 48), sw.ActiveTasks, tag, pathSummary)
	}
	for _, s := range rep.Solos {
		if shown >= maxPeers {
			break
		}
		shown++
		lbl := s.SessionID
		if s.Label != "" {
			lbl += " (" + s.Label + ")"
		}
		claimed := sortedSoftClaimPaths(s.SoftClaims)
		if len(claimed) > 5 {
			claimed = append(claimed[:5], fmt.Sprintf("(+%d more)", len(claimed)-5))
		}
		if len(claimed) > 0 {
			fmt.Fprintf(&b, "- **Solo** `%s`: %s\n", lbl, strings.Join(claimed, ", "))
		} else {
			fmt.Fprintf(&b, "- **Solo** `%s` (active)\n", lbl)
		}
	}
	for _, rs := range rep.Remotes {
		if shown >= maxPeers {
			break
		}
		shown++
		host := nonEmpty(rs.HostLabel, rs.PeerPrefix)
		br := ""
		if rs.Branch != "" {
			br = ", branch=" + rs.Branch
		}
		paths := append(append([]string{}, rs.WritePaths...), rs.SoftPaths...)
		if len(paths) > 5 {
			paths = append(paths[:5], fmt.Sprintf("(+%d more)", len(paths)-5))
		}
		if len(paths) > 0 {
			fmt.Fprintf(&b, "- **Remote** `%s` (host=%s%s): %s\n", rs.FullSessionID, host, br, strings.Join(paths, ", "))
		} else {
			fmt.Fprintf(&b, "- **Remote** `%s` (host=%s%s)\n", rs.FullSessionID, host, br)
		}
	}
	totalPeers := len(sibSwarms) + len(rep.Solos) + len(rep.Remotes)
	if totalPeers > shown {
		fmt.Fprintf(&b, "- (+%d more peers; run `nex_workspace(action=\"status\")`)\n", totalPeers-shown)
	}
	b.WriteString("- Coordinate via `nex_workspace(action=\"status\"|\"message\"|\"note\"|\"read\")` — never revert or `git add -A` peer dirty files.")

	structured := map[string]any{
		"ws_key":       rep.WSKey,
		"unread_count": rep.UnreadCount,
		"swarms":       sibSwarms,
		"solos":        rep.Solos,
		"remotes":      rep.Remotes,
	}
	return b.String(), structured
}

func formatWorkspaceStatus(rep *swarm.WorkspaceStatusReport) string {
	if rep == nil {
		return "Workspace status unavailable."
	}
	var b strings.Builder
	fmt.Fprintf(&b, "## Workspace Status (`%s`)\n", rep.WSKey)
	fmt.Fprintf(&b, "- **Branch:** `%s` | **Head:** `%.12s` | **Version:** %d | **BusSeq:** #%d | **Unread:** %d\n",
		nonEmpty(rep.Branch, "-"), nonEmpty(rep.HeadSHA, "-"), rep.Version, rep.BusSeq, rep.UnreadCount)
	if rep.RepoFingerprint != "" {
		fmt.Fprintf(&b, "- **RepoFingerprint:** `%.24s`\n", rep.RepoFingerprint)
	}
	if len(rep.Swarms) > 0 {
		b.WriteString("\n### Local Swarms\n")
		for _, sw := range rep.Swarms {
			iso := ""
			if sw.IsolatedWorktree {
				iso = ", isolated_worktree"
			}
			fmt.Fprintf(&b, "- `%s` %q (branch=`%s`, active_tasks=%d, active_members=%d%s)\n",
				sw.SwarmID, sw.Title, nonEmpty(sw.Branch, "-"), sw.ActiveTasks, sw.ActiveMembers, iso)
			for _, l := range sw.Leases {
				pin := ""
				if l.ReviewPin {
					pin = ",review_pin"
				}
				fmt.Fprintf(&b, "  - [%s%s] `%s` (task=`%s`, @%s)\n", l.Mode, pin, l.Path, l.TaskName, l.Assignee)
			}
		}
	}
	if len(rep.Solos) > 0 {
		b.WriteString("\n### Solo Sessions\n")
		for _, s := range rep.Solos {
			lbl := s.SessionID
			if s.Label != "" {
				lbl += " (" + s.Label + ")"
			}
			claimed := sortedSoftClaimPaths(s.SoftClaims)
			fmt.Fprintf(&b, "- `%s`", lbl)
			if s.Goal != "" {
				fmt.Fprintf(&b, " — %s", s.Goal)
			}
			if len(claimed) > 0 {
				fmt.Fprintf(&b, " [soft: %s]", strings.Join(claimed, ", "))
			}
			b.WriteString("\n")
		}
	}
	if len(rep.Remotes) > 0 {
		b.WriteString("\n### Remote Comlink Peers\n")
		for _, rs := range rep.Remotes {
			fmt.Fprintf(&b, "- `%s` (host=%s, branch=`%s`)", rs.FullSessionID, nonEmpty(rs.HostLabel, rs.PeerPrefix), nonEmpty(rs.Branch, "-"))
			if len(rs.WritePaths) > 0 {
				fmt.Fprintf(&b, " [write: %s]", strings.Join(rs.WritePaths, ", "))
			}
			if len(rs.SoftPaths) > 0 {
				fmt.Fprintf(&b, " [soft: %s]", strings.Join(rs.SoftPaths, ", "))
			}
			b.WriteString("\n")
		}
	}
	if len(rep.DirtyFiles) > 0 {
		fmt.Fprintf(&b, "\n### Dirty Files (%d)\n", len(rep.DirtyFiles))
		limit := len(rep.DirtyFiles)
		if limit > 25 {
			limit = 25
		}
		for _, df := range rep.DirtyFiles[:limit] {
			scope := nonEmpty(df.Scope, "unattributed")
			if scope == "unattributed" && (len(df.Owners) == 0 || (len(df.Owners) == 1 && df.Owners[0] == "unattributed")) {
				fmt.Fprintf(&b, "- `%s` -> unattributed\n", df.Path)
			} else {
				fmt.Fprintf(&b, "- `%s` -> %s (%s)\n", df.Path, strings.Join(df.Owners, ", "), scope)
			}
		}
		if len(rep.DirtyFiles) > limit {
			fmt.Fprintf(&b, "- (+%d more dirty files)\n", len(rep.DirtyFiles)-limit)
		}
	}
	if len(rep.Notes) > 0 {
		fmt.Fprintf(&b, "\n### Workspace Notes (%d)\n", len(rep.Notes))
		for _, n := range rep.Notes {
			fmt.Fprintf(&b, "- **#%d** `%s` [%s/%s] %s: %s\n", n.Seq, n.ID, n.Intent, nonEmpty(n.Status, "open"), n.FromSession, nonEmpty(n.Title, truncateWorkspaceText(n.Body, 100)))
		}
	}
	if len(rep.PeerBlackboard) > 0 {
		fmt.Fprintf(&b, "\n### Peer Blackboard Entries (%d)\n", len(rep.PeerBlackboard))
		for _, en := range rep.PeerBlackboard {
			fmt.Fprintf(&b, "- `%s` [%s/%s · %s] @%s: %s\n", en.ID, en.Kind, nonEmpty(en.Domain, "-"), en.Status, en.Author, en.Title)
		}
	}
	return b.String()
}

func formatWorkspaceRead(res *swarm.WorkspaceReadResult) string {
	if res == nil {
		return "Workspace read unavailable."
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Workspace bus (`%s`, head=#%d, applied_since=#%d, next_since_seq=#%d, cursor_advanced=%t, returned=%d):\n",
		res.WSKey, res.HeadSeq, res.AppliedSince, res.NextSinceSeq, res.CursorAdvanced, len(res.Events))
	for _, ev := range res.Events {
		host := nonEmpty(ev.FromHost, "local")
		fmt.Fprintf(&b, "- **#%d** [%s/%s] `%s` (%s)", ev.Seq, ev.Kind, nonEmpty(ev.Intent, "fyi"), ev.FromSession, host)
		if ev.ToSession != "" {
			fmt.Fprintf(&b, " -> `%s`", ev.ToSession)
		}
		if len(ev.Paths) > 0 {
			fmt.Fprintf(&b, " [paths: %s]", strings.Join(ev.Paths, ", "))
		}
		if ev.Title != "" {
			fmt.Fprintf(&b, " **%s**:", ev.Title)
		} else {
			b.WriteString(":")
		}
		fmt.Fprintf(&b, " %s\n", ev.Body)
	}
	return b.String()
}

func workspacePathsArg(args map[string]any) []string {
	if ps := strSliceArg(args, "paths"); len(ps) > 0 {
		return ps
	}
	if p := strArg(args, "path"); p != "" {
		return []string{p}
	}
	return nil
}

func sortedSoftClaimPaths(claims map[string]swarm.SoftPathClaim) []string {
	if len(claims) == 0 {
		return nil
	}
	out := make([]string, 0, len(claims))
	for p := range claims {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

func truncateWorkspaceText(s string, max int) string {
	s = strings.TrimSpace(s)
	if max <= 0 || len(s) <= max {
		return s
	}
	if max <= 3 {
		return s[:max]
	}
	return s[:max-3] + "..."
}

// BuildInitSwarmRequest validates and normalizes nex_swarm_init arguments into
// a swarm.InitSwarmRequest bound to callerConvID.
func BuildInitSwarmRequest(args map[string]any, callerConvID, callerRootConvID string) (swarm.InitSwarmRequest, error) {
	_ = callerRootConvID
	work := make(map[string]any, len(args))
	for k, v := range args {
		work[k] = v
	}
	if _, err := normalizeToolArgs("nex_swarm_init", work); err != nil {
		return swarm.InitSwarmRequest{}, err
	}
	placementPolicy, err := validatePlacementPolicyArg(strArg(work, "placement_policy"))
	if err != nil {
		return swarm.InitSwarmRequest{}, err
	}
	if placementPolicy != "" {
		work["placement_policy"] = placementPolicy
	}
	var (
		dynamicModelPolicy   *swarm.DynamicModelPolicy
		hasExplicitNestedPMT bool
		parentMidTaskComlink *bool
	)
	if rawDMP, hasDMP := work["dynamic_model_policy"]; hasDMP {
		if m, ok := rawDMP.(map[string]any); ok {
			_, hasExplicitNestedPMT = m["parent_mid_task_comlink_enabled"]
		}
		dynamicModelPolicy, err = parseDynamicModelPolicyArg(rawDMP)
		if err != nil {
			return swarm.InitSwarmRequest{}, err
		}
		delete(work, "dynamic_model_policy")
	}
	if rawPMT, hasPMT := work["parent_mid_task_comlink_enabled"]; hasPMT {
		delete(work, "parent_mid_task_comlink_enabled")
		if rawPMT != nil {
			b, ok := rawPMT.(bool)
			if !ok {
				return swarm.InitSwarmRequest{}, fmt.Errorf("parent_mid_task_comlink_enabled must be a boolean (got %T)", rawPMT)
			}
			if hasExplicitNestedPMT && dynamicModelPolicy != nil && dynamicModelPolicy.ParentMidTaskComlinkEnabled != b {
				return swarm.InitSwarmRequest{}, fmt.Errorf("conflicting parent_mid_task_comlink_enabled (%t) and dynamic_model_policy.parent_mid_task_comlink_enabled (%t)",
					b, dynamicModelPolicy.ParentMidTaskComlinkEnabled)
			}
			if dynamicModelPolicy != nil {
				dynamicModelPolicy.ParentMidTaskComlinkEnabled = b
			} else {
				parentMidTaskComlink = &b
			}
		}
	}
	// Manual is the wire spelling of the manager's existing zero-value
	// planner. Keep that representation for child and remote requests.
	if raw, specified := work["planner"]; specified {
		switch raw {
		case "manual":
			delete(work, "planner")
		case swarm.PlannerCogitamus:
		default:
			return swarm.InitSwarmRequest{}, errors.New("unknown planner, expected cogitamus or manual")
		}
	}
	var req swarm.InitSwarmRequest
	if err := remarshal(work, &req); err != nil {
		return swarm.InitSwarmRequest{}, err
	}
	req.DynamicModelPolicy = dynamicModelPolicy
	req.ParentMidTaskComlinkEnabled = parentMidTaskComlink
	if req.AutoPausePolicy != nil {
		if req.AutoPausePolicy.MaxFailedTasks < 0 {
			return swarm.InitSwarmRequest{}, fmt.Errorf("auto_pause_policy.max_failed_tasks must be >= 0 (got %d)", req.AutoPausePolicy.MaxFailedTasks)
		}
		r := req.AutoPausePolicy.MaxIssueRatio
		if math.IsNaN(r) || math.IsInf(r, 0) || r < 0 || r > 1.0 {
			return swarm.InitSwarmRequest{}, fmt.Errorf("auto_pause_policy.max_issue_ratio must be in [0.0, 1.0] (got %v)", r)
		}
	}
	req.PlacementPolicy = placementPolicy
	if _, specified := work["refinement_passes"]; specified && req.RefinementPasses == nil {
		return swarm.InitSwarmRequest{}, errors.New("refinement_passes must be an integer")
	}
	if err := req.ValidatePlanner(strArg(work, "host_peer") != ""); err != nil {
		return swarm.InitSwarmRequest{}, err
	}
	if strArg(work, "host_peer") != "" {
		if err := swarm.ValidateRemoteGuidedReview(req.GuidedReview); err != nil {
			return swarm.InitSwarmRequest{}, err
		}
	}
	if strings.TrimSpace(req.GoalPurpose) == "" {
		req.GoalPurpose = strArg(work, "goal")
	}
	req.CoordinatorConvID = callerConvID
	return req, nil
}

func validatePlacementPolicyArg(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	if !IsValidMeshPlacementPolicy(trimmed) {
		return "", fmt.Errorf("invalid placement_policy %q (want %s, %s, %s, or %s)",
			trimmed, MeshPlacementAutoResource, MeshPlacementPreferMesh, MeshPlacementLocalOnly, MeshPlacementMeshOnly)
	}
	return swarm.NormalizePlacementPolicy(NormalizeMeshPlacementPolicy(trimmed)), nil
}

func parseDynamicModelPolicyArg(raw any) (*swarm.DynamicModelPolicy, error) {
	if raw == nil {
		return nil, nil
	}
	m, ok := raw.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("dynamic_model_policy must be an object (got %T)", raw)
	}
	pol := swarm.DefaultDynamicModelPolicy()
	treatmentPctSet := false
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v := m[k]
		switch k {
		case "mode":
			s, ok := v.(string)
			if !ok {
				return nil, fmt.Errorf("dynamic_model_policy.mode must be a string (got %T)", v)
			}
			mode := strings.ToLower(strings.TrimSpace(s))
			switch mode {
			case "":
				pol.Mode = swarm.DefaultTaperMode
			case swarm.TaperModeOff, swarm.TaperModeShadow, swarm.TaperModeAB, swarm.TaperModeActive:
				pol.Mode = mode
			default:
				return nil, fmt.Errorf("dynamic_model_policy.mode must be one of %s, %s, %s, or %s (got %q)",
					swarm.TaperModeOff, swarm.TaperModeShadow, swarm.TaperModeAB, swarm.TaperModeActive, s)
			}
		case "experiment_id":
			s, ok := v.(string)
			if !ok {
				return nil, fmt.Errorf("dynamic_model_policy.experiment_id must be a string (got %T)", v)
			}
			clean, err := swarm.ValidateTaperExperimentID(s)
			if err != nil {
				return nil, fmt.Errorf("dynamic_model_policy.experiment_id %w", err)
			}
			pol.ExperimentID = clean
		case "min_conf_thinking", "min_conf_model", "min_conf_escalate":
			f, err := parseStrictFiniteFloat(v)
			if err != nil {
				return nil, fmt.Errorf("dynamic_model_policy.%s: %w", k, err)
			}
			if f <= 0 || f > 1.0 {
				return nil, fmt.Errorf("dynamic_model_policy.%s must be in (0, 1] (got %v)", k, f)
			}
			switch k {
			case "min_conf_thinking":
				pol.MinConfThinking = f
			case "min_conf_model":
				pol.MinConfModel = f
			case "min_conf_escalate":
				pol.MinConfEscalate = f
			}
		case "min_model_calls_before_taper", "min_steps_before_taper",
			"check_interval_calls", "check_interval_steps",
			"switch_cooldown_sec", "max_switches_per_gen", "sync_decision_timeout_ms":
			n, err := parseStrictInt(v)
			if err != nil {
				return nil, fmt.Errorf("dynamic_model_policy.%s: %w", k, err)
			}
			if n < 1 {
				return nil, fmt.Errorf("dynamic_model_policy.%s must be >= 1 (got %d)", k, n)
			}
			switch k {
			case "min_model_calls_before_taper":
				pol.MinModelCallsBeforeTaper = n
			case "min_steps_before_taper":
				pol.MinStepsBeforeTaper = n
			case "check_interval_calls":
				pol.CheckIntervalCalls = n
			case "check_interval_steps":
				pol.CheckIntervalSteps = n
			case "switch_cooldown_sec":
				pol.SwitchCooldownSec = n
			case "max_switches_per_gen":
				pol.MaxSwitchesPerGen = n
			case "sync_decision_timeout_ms":
				pol.SyncDecisionTimeoutMs = n
			}
		case "treatment_pct":
			n, err := parseStrictInt(v)
			if err != nil {
				return nil, fmt.Errorf("dynamic_model_policy.treatment_pct: %w", err)
			}
			if n < 0 || n > 100 {
				return nil, fmt.Errorf("dynamic_model_policy.treatment_pct must be in [0, 100] (got %d)", n)
			}
			pol.TreatmentPct = n
			treatmentPctSet = true
		case "safe_step_gate", "start_routing_enabled", "graph_propagation_enabled", "allow_lite_tail", "parent_mid_task_comlink_enabled",
			"cache_break_even_gate", "single_jump_on_cache_bust", "cross_tier_escalation", "escalation_all_roles":
			b, ok := v.(bool)
			if !ok {
				return nil, fmt.Errorf("dynamic_model_policy.%s must be a boolean (got %T)", k, v)
			}
			switch k {
			case "safe_step_gate":
				pol.SafeStepGate = b
			case "start_routing_enabled":
				pol.StartRoutingEnabled = b
			case "graph_propagation_enabled":
				pol.GraphPropagationEnabled = b
			case "allow_lite_tail":
				pol.AllowLiteTail = b
			case "parent_mid_task_comlink_enabled":
				pol.ParentMidTaskComlinkEnabled = b
			case "cache_break_even_gate":
				pol.CacheBreakEvenGate = b
			case "single_jump_on_cache_bust":
				pol.SingleJumpOnCacheBust = b
			case "cross_tier_escalation":
				pol.CrossTierEscalation = b
			case "escalation_all_roles":
				pol.EscalationAllRoles = b
			}
		default:
			return nil, fmt.Errorf("dynamic_model_policy contains unknown field %q", k)
		}
	}
	if !treatmentPctSet {
		pol.TreatmentPct = swarm.DefaultTreatmentPctForMode(pol.Mode)
	}
	return &pol, nil
}

func parseStrictFiniteFloat(raw any) (float64, error) {
	var f float64
	switch x := raw.(type) {
	case float64:
		f = x
	case float32:
		f = float64(x)
	case int:
		f = float64(x)
	case int8:
		f = float64(x)
	case int16:
		f = float64(x)
	case int32:
		f = float64(x)
	case int64:
		f = float64(x)
	case uint:
		f = float64(x)
	case uint8:
		f = float64(x)
	case uint16:
		f = float64(x)
	case uint32:
		f = float64(x)
	case uint64:
		f = float64(x)
	case json.Number:
		parsed, err := x.Float64()
		if err != nil {
			return 0, fmt.Errorf("must be a number (got %q)", x.String())
		}
		f = parsed
	default:
		return 0, fmt.Errorf("must be a number (got %T)", raw)
	}
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, fmt.Errorf("must be a finite number (got %v)", f)
	}
	return f, nil
}

func parseStrictInt(raw any) (int, error) {
	const maxInt = int64(^uint(0) >> 1)
	const minInt = -maxInt - 1
	switch x := raw.(type) {
	case int:
		return x, nil
	case int8:
		return int(x), nil
	case int16:
		return int(x), nil
	case int32:
		return int(x), nil
	case int64:
		if x < minInt || x > maxInt {
			return 0, fmt.Errorf("integer out of range (got %d)", x)
		}
		return int(x), nil
	case uint:
		if uint64(x) > uint64(maxInt) {
			return 0, fmt.Errorf("integer out of range (got %d)", x)
		}
		return int(x), nil
	case uint8:
		return int(x), nil
	case uint16:
		return int(x), nil
	case uint32:
		return int(x), nil
	case uint64:
		if x > uint64(maxInt) {
			return 0, fmt.Errorf("integer out of range (got %d)", x)
		}
		return int(x), nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) || x != math.Trunc(x) {
			return 0, fmt.Errorf("must be an integer (got %v)", x)
		}
		if x < float64(minInt) || x > float64(maxInt) {
			return 0, fmt.Errorf("integer out of range (got %v)", x)
		}
		return int(x), nil
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) || f != math.Trunc(f) {
			return 0, fmt.Errorf("must be an integer (got %v)", x)
		}
		if f < float64(minInt) || f > float64(maxInt) {
			return 0, fmt.Errorf("integer out of range (got %v)", x)
		}
		return int(f), nil
	case json.Number:
		if n, err := x.Int64(); err == nil {
			if n < minInt || n > maxInt {
				return 0, fmt.Errorf("integer out of range (got %d)", n)
			}
			return int(n), nil
		}
		if f, err := x.Float64(); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) && f == math.Trunc(f) && f >= float64(minInt) && f <= float64(maxInt) {
			return int(f), nil
		}
		return 0, fmt.Errorf("must be an integer (got %q)", x.String())
	default:
		return 0, fmt.Errorf("must be an integer (got %T)", raw)
	}
}

func (e *Executor) swarmTotalTokens(snap *swarm.SwarmSnapshot) uint64 {
	if e == nil || e.Swarms == nil || snap == nil {
		return 0
	}
	tracker := e.Swarms.UsageTracker()
	if tracker == nil {
		return 0
	}
	var best uint64
	cacheKey := "swarm:" + snap.SwarmID + ":" + snap.Status
	if rep, hit := tracker.GetCachedReport(cacheKey + ":tree"); hit {
		best = uint64(max(rep.Total.InputTokens, int64(0))) + uint64(max(rep.Total.OutputTokens, int64(0)))
	} else if rep, hit := tracker.GetCachedReport(cacheKey); hit {
		best = uint64(max(rep.Total.InputTokens, int64(0))) + uint64(max(rep.Total.OutputTokens, int64(0)))
	}
	seenSwarms := map[string]bool{snap.SwarmID: true}
	var convIDs []string
	collect := func(s *swarm.SwarmSnapshot) {
		if s == nil {
			return
		}
		if s.CoordinatorConvID != "" {
			convIDs = append(convIDs, s.CoordinatorConvID)
		}
		if s.SupervisorConvID != "" {
			convIDs = append(convIDs, s.SupervisorConvID)
		}
		for _, m := range s.Members {
			if m != nil && m.ConversationID != "" {
				convIDs = append(convIDs, m.ConversationID)
			}
		}
	}
	collect(snap)
	if snap.Lineage != nil {
		queue := append([]string(nil), snap.Lineage.ChildSwarmIDs...)
		for len(queue) > 0 {
			cid := queue[0]
			queue = queue[1:]
			if cid == "" || seenSwarms[cid] {
				continue
			}
			seenSwarms[cid] = true
			if child, ok := e.Swarms.GetSwarm(cid); ok && child != nil {
				collect(child)
				if child.Lineage != nil {
					queue = append(queue, child.Lineage.ChildSwarmIDs...)
				}
			}
		}
	}
	if live := tracker.TotalTokensForConvs(convIDs); live > best {
		best = live
	}
	return best
}
