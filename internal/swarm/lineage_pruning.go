package swarm

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lineage"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

// --- Subtree Collection, Cascade Finish, PruneChildSwarm & MergeChildWorktree ---

// collectSubtreeSwarmsBFS walks downward from rootID in ascending depth order
// locking at most ONE ls.mu.RLock() at a time (zero nested parent/child locks).
func (m *Manager) collectSubtreeSwarmsBFS(rootID string) []*liveSwarm {
	visited := make(map[string]bool)
	queue := []string{rootID}
	var out []*liveSwarm
	for len(queue) > 0 {
		curID := queue[0]
		queue = queue[1:]
		if curID == "" || visited[curID] {
			continue
		}
		visited[curID] = true
		ls, err := m.getLiveShallow(curID)
		if err != nil || ls == nil {
			continue
		}
		out = append(out, ls)
		ls.mu.RLock()
		var children []string
		if ls.aggregate.Hydrated() {
			if ls.aggregate.Lineage() != nil {
				children = append(children, ls.aggregate.Lineage().ChildSwarmIDs...)
			}
			for _, t := range ls.aggregate.Tasks() {
				if t != nil {
					if t.DelegatedChildSwarmID != "" {
						children = append(children, t.DelegatedChildSwarmID)
					}
					children = append(children, t.ChildSwarmIDs...)
				}
			}
		}
		ls.mu.RUnlock()
		for _, cid := range children {
			if cid != "" && !visited[cid] {
				queue = append(queue, cid)
			}
		}
	}
	return out
}

// FinishSwarmWithCascade finishes or cancels a swarm, optionally cascading to
// active child swarms bottom-up. Authorized for @coordinator or any ancestor @coordinator.
func (m *Manager) FinishSwarmWithCascade(ctx context.Context, swarmID, callerConvID, status string, killMembers, cascade bool) (*SwarmSnapshot, error) {
	return m.finishSwarmCascadeWithForce(ctx, swarmID, callerConvID, status, killMembers, cascade, false)
}

// FinishSwarmWithForce finishes or cancels a swarm, optionally cascading to
// active child swarms bottom-up. When status == SwarmStatusCompleted and !force,
// fails closed before cascade or member teardown if any non-terminal task or
// open AccordGate remains. Authorized for @coordinator or any ancestor @coordinator.
func (m *Manager) FinishSwarmWithForce(ctx context.Context, swarmID, callerConvID, status string, killMembers, cascade, force bool) (*SwarmSnapshot, error) {
	return m.finishSwarmCascadeWithForce(ctx, swarmID, callerConvID, status, killMembers, cascade, force)
}

func (m *Manager) finishSwarmCascade(ctx context.Context, swarmID, callerConvID, status string, killMembers, cascade bool) (*SwarmSnapshot, error) {
	return m.finishSwarmCascadeWithForce(ctx, swarmID, callerConvID, status, killMembers, cascade, false)
}

func unfinishedForCompletionLocked(st *SwarmSnapshot) (openTasks []string, openAccords []string) {
	return lineage.UnfinishedForCompletionLocked(st)
}

func formatBoundedSample(items []string, limit int) string {
	return lineage.FormatBoundedSample(items, limit)
}

func errIncompleteFinish(swarmID string, openTasks, openAccords []string) error {
	return lineage.ErrIncompleteFinish(swarmID, openTasks, openAccords)
}

// unfinishedSubtreeForCompletion inspects swarmID and all active descendant swarms
// (locking at most ONE swarm at a time) for non-terminal tasks or open AccordGates.
func (m *Manager) unfinishedSubtreeForCompletion(swarmID string, ls *liveSwarm) (openTasks []string, openAccords []string) {
	ls.mu.RLock()
	openTasks, openAccords = unfinishedForCompletionLocked(ls.snapshotLocked())
	ls.mu.RUnlock()

	subtree := m.collectSubtreeSwarmsBFS(swarmID)
	for _, node := range subtree {
		if node == nil || node.swarmID == swarmID || !node.active.Load() {
			continue
		}
		node.mu.RLock()
		if node.aggregate.Hydrated() && node.aggregate.Status() == SwarmStatusActive {
			dTasks, dAccords := unfinishedForCompletionLocked(node.snapshotLocked())
			for _, td := range dTasks {
				openTasks = append(openTasks, fmt.Sprintf("%s/%s", node.swarmID, td))
			}
			for _, ad := range dAccords {
				openAccords = append(openAccords, fmt.Sprintf("%s/%s", node.swarmID, ad))
			}
		}
		node.mu.RUnlock()
	}
	return openTasks, openAccords
}

func (m *Manager) finishSwarmCascadeWithForce(ctx context.Context, swarmID, callerConvID, status string, killMembers, cascade, force bool) (*SwarmSnapshot, error) {
	return m.finishSwarmInternal(ctx, swarmID, callerConvID, status, killMembers, cascade, force, false, "", "", "", nil)
}

func (m *Manager) finishSwarmInternal(ctx context.Context, swarmID, callerConvID, status string, killMembers, cascade, force, skipAuth bool, reason, disposition, boardActor string, guardLocked func(*liveSwarm) bool) (*SwarmSnapshot, error) {
	if !skipAuth {
		if strings.TrimSpace(callerConvID) == "" {
			return nil, errors.New("caller_conv_id is required")
		}
		if strings.TrimSpace(swarmID) == "" {
			sid, ok := m.SwarmIDForConversation(callerConvID)
			if !ok {
				return nil, errors.New("swarm_id not found for conversation (call nex_swarm_init first)")
			}
			swarmID = sid
		}
	} else if strings.TrimSpace(swarmID) == "" {
		return nil, errors.New("swarm_id is required")
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return nil, err
	}
	if !skipAuth && !m.isCoordinatorOrAncestor(ls, callerConvID) {
		return nil, errors.New("only @coordinator (or an ancestor @coordinator) may finish or cancel a swarm")
	}
	if status != SwarmStatusCompleted && status != SwarmStatusCancelled {
		status = SwarmStatusCompleted
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Recursive pre-finish unsettled-leaf barrier: fail closed BEFORE descendant cascade
	// or member teardown when marking completed without force while any non-terminal task
	// or open AccordGate remains on swarmID or any active descendant leaf.
	if status == SwarmStatusCompleted && !force {
		if openTasks, openAccords := m.unfinishedSubtreeForCompletion(swarmID, ls); len(openTasks) > 0 || len(openAccords) > 0 {
			return nil, errIncompleteFinish(swarmID, openTasks, openAccords)
		}
	}

	// Cascade to active descendant child swarms bottom-up (deepest first, zero nested locks).
	if cascade {
		subtree := m.collectSubtreeSwarmsBFS(swarmID)
		var descendants []*liveSwarm
		for _, node := range subtree {
			if node.swarmID != swarmID && node.active.Load() {
				descendants = append(descendants, node)
			}
		}
		lineage.OrderByDepthDesc(descendants, func(n *liveSwarm) int { return n.depth }, func(n *liveSwarm) string { return n.swarmID })
		for _, child := range descendants {
			if status == SwarmStatusCompleted && !force {
				child.mu.RLock()
				var cTasks, cAccords []string
				if child.aggregate.Hydrated() && child.aggregate.Status() == SwarmStatusActive {
					cTasks, cAccords = unfinishedForCompletionLocked(child.snapshotLocked())
				}
				child.mu.RUnlock()
				if len(cTasks) > 0 || len(cAccords) > 0 {
					prefTasks := make([]string, 0, len(cTasks))
					for _, td := range cTasks {
						prefTasks = append(prefTasks, fmt.Sprintf("%s/%s", child.swarmID, td))
					}
					prefAccords := make([]string, 0, len(cAccords))
					for _, ad := range cAccords {
						prefAccords = append(prefAccords, fmt.Sprintf("%s/%s", child.swarmID, ad))
					}
					return nil, errIncompleteFinish(swarmID, prefTasks, prefAccords)
				}
			}
			_, _ = m.pruneSingleSwarm(ctx, child, "parent_swarm_"+status, "", true, false)
		}
	}

	var now time.Time
	var coordConv string
	var memberConvs []string
	var tracker *rootTreeTracker
	var parentSwarmID string
	acceptedTasks := 0

	// Flip ls.aggregate.Status() + ls.active.Store(false) BEFORE KillMembersBatch and immediately
	// fence pathIndex so concurrent claims/spawns cannot leave zombie [lease:write] entries.
	ls.mu.Lock()
	if skipAuth && (!ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive) {
		var existing *SwarmSnapshot
		if ls.aggregate.Hydrated() {
			existing = ls.snapshotLocked()
		}
		ls.mu.Unlock()
		return existing, nil
	}
	if guardLocked != nil && !guardLocked(ls) {
		ls.mu.Unlock()
		return nil, nil
	}
	if status == SwarmStatusCompleted && !force {
		if openTasks, openAccords := unfinishedForCompletionLocked(ls.snapshotLocked()); len(openTasks) > 0 || len(openAccords) > 0 {
			ls.mu.Unlock()
			return nil, errIncompleteFinish(swarmID, openTasks, openAccords)
		}
	}
	firstFinish := ls.active.Load() && ls.aggregate.Status() == SwarmStatusActive
	now = m.nowForLineage().UTC()
	ls.aggregate.SampleMemberOccupancy(now)
	if err := ls.aggregate.SetTerminalStatus(status, now); err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	ls.aggregate.SetTerminalMetadata(strings.TrimSpace(reason), strings.TrimSpace(disposition))
	if strings.TrimSpace(disposition) == pruneDispositionStalled {
		ls.aggregate.AppendAttention(AttentionEvent{
			ID:        fmt.Sprintf("swarm-stalled-closed-%s-%d", ls.swarmID, ls.aggregate.BoardSeq()),
			Timestamp: now,
			Kind:      "swarm_stalled",
			Summary:   truncateText(fmt.Sprintf("Swarm cancelled automatically (%s)", strings.TrimSpace(reason)), 220),
			Detail:    strings.TrimSpace(reason),
			Pending:   false,
		})
	}
	coordConv = ls.aggregate.CoordinatorConvID()
	if lin := ls.aggregate.Lineage(); lin != nil {
		parentSwarmID = lin.ParentSwarmID
	}
	preCloseAttention := ls.aggregate.Attention()
	memberConvs = ls.aggregate.FinishMembers(now)
	acceptedTasks = ls.aggregate.FinishTaskReclaims(status, now)
	ls.aggregate.CloseSwarmAttention(status)
	ls.active.Store(false)
	ls.closeFariLocked("")
	ls.localCoord.close()
	ls.closeCodexLocked()
	draft := ls.detachScriptumLocked()
	ls.idxDirty.Store(true)

	tracker = ls.treeTracker
	actor := nonEmpty(strings.TrimSpace(boardActor), RoleCoordinator)
	boardText := fmt.Sprintf("Swarm marked %s by @%s", status, actor)
	var boardMeta map[string]string
	if strings.TrimSpace(reason) != "" {
		boardText = fmt.Sprintf("%s: %s", boardText, strings.TrimSpace(reason))
		boardMeta = map[string]string{"reason": strings.TrimSpace(reason)}
		if strings.TrimSpace(disposition) != "" {
			boardMeta["disposition"] = strings.TrimSpace(disposition)
		}
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:   BoardKindSystem,
		Action: "swarm_" + status,
		Author: actor,
		Text:   boardText,
		Meta:   boardMeta,
	})
	var metricEligible bool
	if firstFinish && status == SwarmStatusCompleted && metricRootsEnabled() {
		if outcome, ok := m.projectEligibleMetricRootLocked(ls, now); ok {
			ls.aggregate.SetMetricOutcome(&outcome)
			metricEligible = true
		}
	}
	ls.dirtySet.MarkAll()
	saved := ls.flushDirtyLocked() == nil
	snap := ls.snapshotLocked()
	isChild := ls.depth > 0
	sid := ls.swarmID
	ls.mu.Unlock()
	if saved {
		m.finishMemoryTrial(ls, snap)
		m.rememberCompleted(snap)
		m.recordSwarmHandoffOnClose(ls, snap, preCloseAttention)
		if metricEligible {
			m.notifyMetricRoot(sid)
		}
	}
	m.stopFariRecording(sid)
	draft.close()

	var affectedSwarms []string
	if m.pathIndex != nil {
		affectedSwarms = m.pathIndex.FenceAndReleaseSwarm(sid)
	}

	// Tear down non-coordinator members respecting shared/inherited detach protection,
	// propagating any worktree/teardown errors instead of swallowing them.
	var killErr error
	if killMembers {
		kRes, kErr := m.killMembersBatchInternal(ctx, KillMembersBatchRequest{
			SwarmID:      sid,
			CallerConvID: coordConv,
			KillAll:      true,
			Force:        force,
		}, skipAuth)
		if kErr != nil {
			killErr = kErr
		} else if kRes != nil && len(kRes.Errors) > 0 {
			killErr = fmt.Errorf("kill members during swarm %s: %s", status, strings.Join(kRes.Errors, "; "))
		}
		if killErr == nil {
			if cowErr := m.TeardownSwarmCoW(ctx, sid); cowErr != nil {
				killErr = cowErr
			}
		}
		ls.mu.RLock()
		if ls.aggregate.Hydrated() {
			snap = ls.snapshotLocked()
		}
		ls.mu.RUnlock()
	}

	m.revokeExecSwarm(sid)
	_ = m.ResolveSwarmWorkspaceNotes(sid, status)
	m.unregisterSwarmWorkspace(sid)
	UnregisterBlackboardPutHook(sid)
	if m.localActive != nil {
		m.localActive.ReleaseSwarm(sid)
	}
	if tracker != nil {
		tracker.ReleaseSwarmConcurrentActive(sid)
		for _, cid := range memberConvs {
			tracker.DetachMember(sid, cid)
		}
		tracker.ReleaseActiveSwarm(sid)
		if isChild && parentSwarmID != "" {
			tracker.RecordChildOutcome(parentSwarmID, acceptedTasks, now)
		}
	}
	m.releaseSwarmAIMDSlots(sid)
	if isChild {
		// Remove terminal child swarm from byConv so parent worker/verifiers route back cleanly.
		m.removeSwarmFromByConv(sid, memberConvs)
	}
	_ = m.TeardownSwarmCoW(ctx, sid)
	if m.wt != nil {
		_ = m.workspaceCoordinator().CleanupSwarmDir(sid)
	}
	if firstFinish && saved && killErr == nil && !isChild && !force && !skipAuth &&
		status == SwarmStatusCompleted && callerConvID == coordConv && snap.Planner == PlannerCogitamus {
		m.observePlannerCompletion(snap)
	}
	// Release SQLite/Nexum handles on ALL terminal swarms (both root and child) so completed
	// root swarms never permanently hold open DB FDs or uncheckpointed WAL files. Subsequent
	// post-finish reads lazily reopen and release on idle via acquireSwarmStores.
	m.closeEffectOutbox(sid)
	_ = ls.residency.MarkClosing()
	if len(affectedSwarms) > 0 {
		m.scheduleDrainWaitingPathsAndDispatch(affectedSwarms)
	}
	m.syncActiveConvsIndex()
	if saved && snap != nil {
		m.notifyWaitForSwarmsOnClose(sid, status)
		m.maybeAutoChainOnClose(snap)
	}
	if killErr != nil {
		return snap, killErr
	}
	return snap, nil
}

// PruneChildSwarm cancels a child swarm (and any nested descendants bottom-up),
// detaching shared/inherited verifiers without cancelling their live parent cascades,
// closing open tasks with incomplete terminal binding when keepPartial=true, removing child
// worktrees bottom-up, releasing path leases & rootTreeTracker ref-counts, closing
// child SQLite DBs once inFlight==0, clearing parent TaskRecord.DelegatedChildSwarmID
// (preserving ChildSwarmIDs audit history), and waking parent worker W.
func (m *Manager) PruneChildSwarm(ctx context.Context, callerConvID, childSwarmID, reason string, keepPartial bool) (*SwarmSnapshot, error) {
	return m.PruneChildSwarmWithDisposition(ctx, callerConvID, childSwarmID, reason, "", keepPartial)
}

// PruneChildSwarmWithDisposition cancels a child swarm (and any nested descendants bottom-up)
// with an explicit disposition (such as PruneDispositionTournamentEliminated to exempt
// intentional tournament prunes from RunawayChildFailThreshold).
func (m *Manager) PruneChildSwarmWithDisposition(ctx context.Context, callerConvID, childSwarmID, reason, disposition string, keepPartial bool) (*SwarmSnapshot, error) {
	if strings.TrimSpace(callerConvID) == "" {
		return nil, errors.New("caller_conv_id is required")
	}
	childLS, err := m.getLive(childSwarmID)
	if err != nil {
		return nil, err
	}
	if !m.isCoordinatorOrAncestor(childLS, callerConvID) {
		return nil, fmt.Errorf("only child @coordinator or an ancestor @coordinator may prune child swarm %q", childSwarmID)
	}
	return m.pruneChildSwarmInternal(ctx, childLS, reason, disposition, keepPartial)
}

func normalizePruneDisposition(reason, disposition string) string {
	return lineage.NormalizePruneDisposition(reason, disposition)
}

func (m *Manager) pruneChildSwarmInternal(ctx context.Context, childLS *liveSwarm, reason, disposition string, keepPartial bool) (*SwarmSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	parentReservation, err := m.reservePruneParent(childLS)
	if err != nil {
		return nil, err
	}
	defer parentReservation.release()
	reason = nonEmpty(strings.TrimSpace(reason), "pruned")
	disposition = normalizePruneDisposition(reason, disposition)
	subtree := m.collectSubtreeSwarmsBFS(childLS.swarmID)
	// Sort bottom-up (deepest first) so nested child worktrees & DBs tear down before parents.
	lineage.OrderByDepthDesc(subtree, func(n *liveSwarm) int { return n.depth }, func(n *liveSwarm) string { return n.swarmID })

	var targetSnap *SwarmSnapshot
	for _, node := range subtree {
		isTarget := node.swarmID == childLS.swarmID
		snap, err := m.pruneSingleSwarmWithParent(ctx, node, reason, disposition, keepPartial, isTarget, parentReservation)
		if err != nil && isTarget {
			return nil, err
		}
		if isTarget {
			targetSnap = snap
		}
	}
	m.syncActiveConvsIndex()
	return targetSnap, nil
}

func (m *Manager) pruneSingleSwarm(ctx context.Context, node *liveSwarm, reason, disposition string, keepPartial, notifyParent bool) (*SwarmSnapshot, error) {
	if node == nil {
		return nil, errors.New("nil swarm")
	}
	var parentReservation *pruneParentReservation
	if notifyParent {
		var err error
		parentReservation, err = m.reservePruneParent(node)
		if err != nil {
			return nil, err
		}
		defer parentReservation.release()
	}
	return m.pruneSingleSwarmWithParent(ctx, node, reason, disposition, keepPartial, notifyParent, parentReservation)
}

func (m *Manager) pruneSingleSwarmWithParent(ctx context.Context, node *liveSwarm, reason, disposition string, keepPartial, notifyParent bool, parentReservation *pruneParentReservation) (*SwarmSnapshot, error) {
	now := m.nowForLineage().UTC()
	sid := node.swarmID

	// 1. If keepPartial, close open active/reported/reviewed tasks honestly via incomplete terminal binding.
	var openTaskNames []string
	node.mu.RLock()
	if node.aggregate.Hydrated() {
		openTaskNames = lineage.SelectOpenTasksForPartialClose(node.snapshotLocked())
	}
	node.mu.RUnlock()

	if keepPartial && len(openTaskNames) > 0 {
		_ = m.ensureVaultAndArtifacts(node)
		node.mu.Lock()
		for _, tn := range openTaskNames {
			t := node.aggregate.Task(tn)
			if t == nil || t.Lease == nil {
				continue
			}
			if t.Status != TaskStatusActive && t.Status != TaskStatusReported && t.Status != TaskStatusReviewed {
				continue
			}
			_, _, _, _, _ = m.resolveTaskLocked(node, RoleCoordinator, ResolveTaskRequest{
				SwarmID:     sid,
				TaskName:    tn,
				Outcome:     "incomplete",
				Reason:      "pruned: " + reason,
				PartialNote: fmt.Sprintf("Task %q closed incomplete during child swarm prune (%s).", tn, reason),
			}, true, true, true, 0)
		}
		node.mu.Unlock()
	}

	// 2. Snapshot members & parent lineage under node.mu.RLock(), then classify
	// shared vs owned members strictly outside node.mu (preserving Manager.mu -> ls.mu).
	var prePruneSnap *SwarmSnapshot
	var tracker *rootTreeTracker
	node.mu.RLock()
	if node.aggregate.Hydrated() {
		prePruneSnap = node.snapshotLocked()
	}
	tracker = node.treeTracker
	node.mu.RUnlock()

	sharedConvs := make(map[string]bool)
	if prePruneSnap != nil {
		for _, mem := range prePruneSnap.Members {
			if mem == nil || mem.Name == RoleCoordinator || mem.State == MemberStateKilled || mem.Inherited || mem.ConversationID == "" {
				continue
			}
			if m.activeMembershipCount(mem.ConversationID) > 1 {
				sharedConvs[mem.ConversationID] = true
			}
		}
	}
	plan := lineage.PlanPruneTeardown(prePruneSnap, sharedConvs)

	// 3. Release pool verifier in-flight counts for shared/inherited verifiers and
	// enqueue background transcript archival first so gzip.BestSpeed overlaps worktree
	// removal and LS cancellation; never touch shared/inherited verifiers (rt2-C3).
	if tracker != nil && plan.VerifierPoolSwarmID != "" {
		for _, rel := range plan.SharedVerifierReleases {
			tracker.AdjustPoolVerifierInFlight(plan.VerifierPoolSwarmID, rel.Name, -rel.InFlightDelta)
		}
	}
	archChs := make([]<-chan string, 0, len(plan.OwnedMembers))
	for _, mem := range plan.OwnedMembers {
		if ch := m.enqueueArchiveMemberTranscript(sid, mem.Name, mem.ConversationID); ch != nil {
			archChs = append(archChs, ch)
		}
	}
	for _, mem := range plan.OwnedMembers {
		isCoW := mem.WorkspaceMode == WorkspaceCoW
		if mem.Worktree != nil || isCoW {
			var repoRoot, wtPath, baseCommit string
			if mem.Worktree != nil {
				repoRoot, wtPath, baseCommit = mem.Worktree.RepoRoot, mem.Worktree.Path, mem.Worktree.BaseCommit
			}
			_, _ = m.workspaceCoordinator().RemoveMemberWorkspace(ctx, repoRoot, wtPath, baseCommit, true, isCoW, sid, mem.Name)
		}
		if mem.Transport == TransportComlink {
			if disp := m.getFederationDispatcher(); disp != nil {
				cCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				m.cancelRemoteMemberRuns(cCtx, sid, mem, "swarm_teardown")
				_ = disp.CloseRemoteMember(cCtx, sid, mem)
				cancel()
			}
		} else {
			if mem.Transport == TransportExec || activeconv.IsExecConvID(mem.ConversationID) || mem.ExecTokenID != "" || mem.ExecTokenGeneration > 0 {
				m.revokeExecMember(sid, mem.Name)
			}
			if mem.Transport != TransportExec && !activeconv.IsExecConvID(mem.ConversationID) && m.ls != nil && mem.ConversationID != "" {
				cCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				_ = m.ls.CancelCascadeInvocation(cCtx, mem.ConversationID, true)
				cancel()
			}
		}
	}

	// 4. Mark swarm pruned and flush final state.
	node.mu.Lock()
	now = m.nowForLineage().UTC()
	node.aggregate.SampleMemberOccupancy(now)
	disposition = lineage.NormalizePruneDisposition(reason, disposition)
	node.aggregate.MarkPruned(reason, disposition, now)
	node.aggregate.PruneMembers(now)
	node.aggregate.PruneQueuedTasks(now)
	node.aggregate.CloseSwarmAttention(SwarmStatusPruned)
	node.active.Store(false)
	node.closeFariLocked("")
	node.localCoord.close()
	node.closeCodexLocked()
	draft := node.detachScriptumLocked()
	node.idxDirty.Store(true)

	pruneMeta := map[string]string{
		"reason":       reason,
		"keep_partial": fmt.Sprintf("%t", keepPartial),
	}
	if disposition != "" {
		pruneMeta["disposition"] = disposition
	}
	_, _ = m.appendBoardLocked(node, BoardEntry{
		Kind:   BoardKindSystem,
		Action: "swarm_pruned",
		Author: RoleCoordinator,
		Text:   fmt.Sprintf("Child swarm %s pruned (%s, keep_partial=%t)", sid, reason, keepPartial),
		Meta:   pruneMeta,
	})
	node.dirtySet.MarkAll()
	saved := node.flushDirtyLocked() == nil
	snap := node.snapshotLocked()
	node.mu.Unlock()
	if saved {
		m.finishMemoryTrial(node, snap)
	}
	m.stopFariRecording(sid)
	draft.close()
	for _, ch := range archChs {
		<-ch
	}
	m.revokeExecSwarm(sid)

	// 5. Release path leases, byConv entries, local/tree active slots, unique member ref-counts, and ref-counted DB!
	var affectedSwarms []string
	if m.pathIndex != nil {
		affectedSwarms = m.pathIndex.FenceAndReleaseSwarm(sid)
	}
	m.revokeExecSwarm(sid)
	_ = m.ResolveSwarmWorkspaceNotes(sid, SwarmStatusCancelled)
	m.unregisterSwarmWorkspace(sid)
	_ = m.TeardownSwarmCoW(ctx, sid)
	if m.wt != nil {
		_ = m.workspaceCoordinator().CleanupSwarmDir(sid)
	}
	UnregisterBlackboardPutHook(sid)
	if m.localActive != nil {
		m.localActive.ReleaseSwarm(sid)
	}
	if tracker != nil {
		_, _ = tracker.ReclaimChildBudget(sid, plan.ParentSwarmID, nil)
	}
	m.releaseSwarmAIMDSlots(sid)
	m.removeSwarmFromByConv(sid, plan.AllConvIDs)
	if tracker != nil {
		tracker.ReleaseSwarmConcurrentActive(sid)
		for _, cid := range plan.AllConvIDs {
			tracker.DetachMember(sid, cid)
		}
		tracker.ReleaseActiveSwarm(sid)
		if plan.ParentSwarmID != "" {
			tracker.RecordChildOutcomeWithDisposition(plan.ParentSwarmID, plan.AcceptedTasks, disposition, now)
		}
	}
	m.closeEffectOutbox(sid)
	_ = node.residency.MarkClosing()
	if len(affectedSwarms) > 0 {
		m.scheduleDrainWaitingPathsAndDispatch(affectedSwarms)
	}
	m.notifyWaitForSwarmsOnClose(sid, SwarmStatusPruned)

	// 6. Update parent TaskRecord.DelegatedChildSwarmID in a SEPARATE lock acquisition (preserving ChildSwarmIDs) and wake parent worker W.
	if notifyParent && plan.ParentSwarmID != "" {
		if parentReservation != nil {
			parentLS := parentReservation.parent
			var wake *wakeRequest
			parentLS.mu.Lock()
			if !parentReservation.matchesLocked() {
				parentLS.mu.Unlock()
				return snap, nil
			}
			if plan.ParentTaskName != "" {
				if _, err := parentLS.aggregate.RecordPrunedChild(plan.ParentTaskName, parentReservation.token, lifecycle.PrunedChildTask{Expected: parentReservation.version, TaskID: parentReservation.taskID, ChildSwarmID: sid, Now: now}); err != nil {
					parentLS.mu.Unlock()
					return snap, err
				}
				parentLS.dirtySet.MarkTask(plan.ParentTaskName)
			}
			parentMeta := map[string]string{
				"child_swarm_id": sid,
				"reason":         reason,
			}
			if disposition != "" {
				parentMeta["disposition"] = disposition
			}
			entry, _ := m.appendBoardLocked(parentLS, BoardEntry{
				Kind:     BoardKindSystem,
				Action:   "child_swarm_pruned",
				Author:   RoleCoordinator,
				Mentions: nonEmptySlice(plan.ParentMember),
				TaskName: plan.ParentTaskName,
				Text:     fmt.Sprintf("Child swarm %s for task %q pruned (%s)", sid, plan.ParentTaskName, reason),
				Meta:     parentMeta,
			})
			parentLS.aggregate.Touch(now)
			parentLS.dirtySet.MarkMeta()
			_ = parentLS.flushDirtyLocked()
			if plan.ParentMember != "" {
				if wm := parentLS.aggregate.Member(plan.ParentMember); wm != nil && wm.State != MemberStateKilled && wm.ConversationID != "" {
					wake = &wakeRequest{
						swarmID:      plan.ParentSwarmID,
						memberName:   plan.ParentMember,
						convID:       wm.ConversationID,
						modelEnum:    wm.ModelEnum,
						seq:          entry.Seq,
						reason:       fmt.Sprintf("child swarm %s pruned (%s)", sid, reason),
						actionPrompt: fmt.Sprintf("- Child swarm %s on parent task %q was pruned (%s). Review partial results and report via `nex_work_report(swarm_id=%q, task_name=%q, content=\"...\", summary=\"...\")`.", sid, plan.ParentTaskName, reason, plan.ParentSwarmID, plan.ParentTaskName),
						urgent:       true,
						commitment:   true,
					}
				}
			}
			parentLS.mu.Unlock()
			if wake != nil && m.waker != nil {
				m.waker.ScheduleEvent(*wake)
			}
		}
	}
	return snap, nil
}

func nonEmptySlice(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	return []string{s}
}

// MergeChildWorktree merges a child member's or child swarm's worktree commits back
// into its parent worktree cleanly via worktree.Manager.MergeChildWithOptions
// (defaulting AllowDisjointDirty=true so disjoint peer edits in the parent checkout
// do not block landing).
func (m *Manager) MergeChildWorktree(ctx context.Context, swarmID, callerConvID, memberName, childSwarmID string) (*worktree.Info, error) {
	return m.MergeChildWorktreeWithOptions(ctx, swarmID, callerConvID, memberName, childSwarmID, worktree.MergeOptions{
		AllowDisjointDirty: true,
	})
}

// MergeChildWorktreeWithOptions merges a child member's or child swarm's worktree
// commits back into its parent worktree with explicit MergeOptions, annotating any
// worktree.DirtyOverlapError with active hard-lease / soft-claim / remote peer owners.
func (m *Manager) MergeChildWorktreeWithOptions(ctx context.Context, swarmID, callerConvID, memberName, childSwarmID string, opts worktree.MergeOptions) (*worktree.Info, error) {
	if strings.TrimSpace(callerConvID) == "" {
		return nil, errors.New("caller_conv_id is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var targetLS *liveSwarm
	var err error
	if strings.TrimSpace(childSwarmID) != "" {
		targetLS, err = m.getLive(strings.TrimSpace(childSwarmID))
	} else {
		if strings.TrimSpace(swarmID) == "" {
			sid, ok := m.SwarmIDForConversation(callerConvID)
			if !ok {
				return nil, errors.New("swarm_id not found for conversation")
			}
			swarmID = sid
		}
		targetLS, err = m.getLive(swarmID)
	}
	if err != nil {
		return nil, err
	}
	if !m.isCoordinatorOrAncestor(targetLS, callerConvID) {
		return nil, errors.New("only @coordinator (or an ancestor @coordinator) may merge child worktrees")
	}

	var childInfo *worktree.Info
	var matchedMember string
	var expectedEnrollment lifecycle.EnrollmentObservation
	var parentWT string
	targetLS.mu.RLock()
	normName := normalizeMemberName(memberName)
	if normName != "" {
		if mem := targetLS.aggregate.Member(normName); mem != nil && mem.Worktree != nil {
			childInfo = cloneWorktreeInfo(mem.Worktree)
			matchedMember = normName
		}
	} else {
		// Pick the single member with a worktree in targetLS.
		for name, mem := range targetLS.aggregate.Members() {
			if mem != nil && mem.Worktree != nil {
				if childInfo != nil {
					targetLS.mu.RUnlock()
					return nil, fmt.Errorf("multiple worktrees exist in swarm %s; specify member name", targetLS.swarmID)
				}
				childInfo = cloneWorktreeInfo(mem.Worktree)
				matchedMember = name
			}
		}
	}
	if childInfo != nil {
		mem := targetLS.aggregate.Member(matchedMember)
		expectedEnrollment = lifecycle.ObserveEnrollment(mem)
		parentWT = childInfo.ParentWorktree
		if parentWT == "" && len(targetLS.aggregate.WorkspaceURIs()) > 0 {
			candWT := normalizeSingleWorkspaceURI(targetLS.aggregate.WorkspaceURIs()[0])
			if worktree.IsGitRepoDir(candWT) {
				parentWT = candWT
			}
		}
	}
	targetLS.mu.RUnlock()

	if childInfo == nil {
		return nil, fmt.Errorf("no worktree found to merge (swarm=%s member=%q)", targetLS.swarmID, memberName)
	}
	if parentWT == "" {
		parentWT = childInfo.RepoRoot
	}
	// The Git owner may update its input with merged metadata; keep the observed
	// pre-I/O value separately for the aggregate installation fence.
	expectedWorktree := *childInfo

	merged, err := m.workspaceCoordinator().MergeChildWithOptions(ctx, parentWT, childInfo, opts)
	if err != nil {
		return nil, err
	}

	targetLS.mu.Lock()
	if _, err := targetLS.aggregate.InstallMemberWorktreeMerge(lifecycle.MemberWorktreeMerge{Expected: expectedEnrollment, Before: expectedWorktree, After: merged}); err != nil {
		targetLS.mu.Unlock()
		return nil, fmt.Errorf("worktree merge completed but member @%s or its worktree changed before metadata installation: %w", matchedMember, err)
	}
	targetLS.dirtySet.MarkMember(matchedMember)
	_, _ = m.appendBoardLocked(targetLS, BoardEntry{
		Kind:   BoardKindSystem,
		Action: "worktree_merged",
		Author: RoleCoordinator,
		Text:   fmt.Sprintf("Merged child worktree @%s (%s) into %s at %s", matchedMember, merged.Branch, merged.MergedIntoBranch, shortStr(merged.MergedCommit, 12)),
	})
	_ = targetLS.flushDirtyLocked()
	targetLS.mu.Unlock()
	return cloneWorktreeInfo(merged), nil
}
