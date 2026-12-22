package workspace

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// --- Solo Self-Exemption & Safe Activity Bump ---

type soloExemptContext struct {
	callerSwarmIDs map[string]bool
	rootSwarmIDs   map[string]bool
	treeSwarmIDs   map[string]bool
	treeConvIDs    map[string]bool
}

func (m *Coordinator) collectSoloExemptContext(callerConvID, callerRootConvID string, callerSwarmIDs map[string]bool) soloExemptContext {
	ctxInfo := soloExemptContext{
		callerSwarmIDs: make(map[string]bool, len(callerSwarmIDs)+2),
		rootSwarmIDs:   make(map[string]bool, len(callerSwarmIDs)+2),
		treeSwarmIDs:   make(map[string]bool, len(callerSwarmIDs)+4),
		treeConvIDs:    make(map[string]bool, len(callerSwarmIDs)*4+4),
	}
	for sid, ok := range callerSwarmIDs {
		if ok && strings.TrimSpace(sid) != "" {
			ctxInfo.callerSwarmIDs[sid] = true
			ctxInfo.treeSwarmIDs[sid] = true
		}
	}
	if m == nil {
		return ctxInfo
	}
	if conv := strings.TrimSpace(callerConvID); conv != "" {
		for _, cm := range m.MembershipsForConversation(conv) {
			if cm.SwarmID != "" {
				ctxInfo.callerSwarmIDs[cm.SwarmID] = true
				ctxInfo.treeSwarmIDs[cm.SwarmID] = true
			}
		}
	}
	if len(ctxInfo.treeSwarmIDs) == 0 {
		return ctxInfo
	}

	if m.wsBus != nil {
		m.wsBus.mu.Lock()
		for sid := range ctxInfo.treeSwarmIDs {
			root := cmp.Or(m.wsBus.swarms[sid].RootSwarmID, sid)
			if root != "" {
				ctxInfo.rootSwarmIDs[root] = true
				ctxInfo.treeSwarmIDs[root] = true
			}
		}
		for sid, meta := range m.wsBus.swarms {
			root := cmp.Or(meta.RootSwarmID, sid)
			if ctxInfo.treeSwarmIDs[sid] || ctxInfo.rootSwarmIDs[root] {
				ctxInfo.treeSwarmIDs[sid] = true
				if root != "" {
					ctxInfo.rootSwarmIDs[root] = true
				}
			}
		}
		m.wsBus.mu.Unlock()
	}

	allLive := m.readActiveTreeSwarms(ctxInfo.treeSwarmIDs, ctxInfo.rootSwarmIDs)
	if len(ctxInfo.treeSwarmIDs) > 0 {
		have := make(map[string]struct{}, len(allLive))
		for _, ls := range allLive {
			if ls != nil {
				have[ls.ID] = struct{}{}
			}
		}
		for sid := range ctxInfo.treeSwarmIDs {
			if _, ok := have[sid]; ok {
				continue
			}
			if v, err := m.readSwarm(sid); err == nil && v != nil {
				allLive = append(allLive, v)
				have[sid] = struct{}{}
			}
		}
	}
	for _, ls := range allLive {
		if ls != nil && ctxInfo.treeSwarmIDs[ls.ID] && ls.Depth == 0 {
			ctxInfo.rootSwarmIDs[ls.ID] = true
		}
	}

	for _, ls := range allLive {
		if ls == nil || !ctxInfo.treeSwarmIDs[ls.ID] {
			continue
		}
		if ls.State != nil && ls.State.Lineage != nil && ls.State.Lineage.RootSwarmID != "" {
			ctxInfo.rootSwarmIDs[ls.State.Lineage.RootSwarmID] = true
			ctxInfo.treeSwarmIDs[ls.State.Lineage.RootSwarmID] = true
		}
	}

	for _, ls := range allLive {
		if ls == nil {
			continue
		}
		if ls.State != nil {
			root := ls.State.SwarmID
			if ls.State.Lineage != nil && ls.State.Lineage.RootSwarmID != "" {
				root = ls.State.Lineage.RootSwarmID
			}
			if ctxInfo.treeSwarmIDs[ls.State.SwarmID] || ctxInfo.rootSwarmIDs[root] {
				ctxInfo.treeSwarmIDs[ls.State.SwarmID] = true
				if root != "" {
					ctxInfo.rootSwarmIDs[root] = true
				}
				if cc := strings.TrimSpace(ls.State.CoordinatorConvID); cc != "" {
					ctxInfo.treeConvIDs[cc] = true
				}
				for _, mem := range ls.State.Members {
					if mem == nil {
						continue
					}
					for _, cid := range []string{mem.ConversationID, mem.ForkSourceConvID, mem.ForkRootConvID} {
						if trimmed := strings.TrimSpace(cid); trimmed != "" {
							ctxInfo.treeConvIDs[trimmed] = true
						}
					}
				}
			}
		}
	}
	return ctxInfo
}

func isSoloSelfExemptWithContext(s WorkspaceSoloSession, callerConvID, callerRootConvID string, ctxInfo *soloExemptContext) bool {
	if s.ConvID != "" && s.ConvID == callerConvID {
		return true
	}
	if callerRootConvID != "" && (s.RootConvID == callerRootConvID || s.ConvID == callerRootConvID) {
		return true
	}
	if s.RootConvID != "" && callerConvID != "" && s.RootConvID == callerConvID {
		return true
	}
	if ctxInfo == nil {
		return false
	}
	if s.ConvID != "" && ctxInfo.treeConvIDs[s.ConvID] {
		return true
	}
	if s.RootConvID != "" && ctxInfo.treeConvIDs[s.RootConvID] {
		return true
	}
	if s.Label != "" {
		for sid := range ctxInfo.treeSwarmIDs {
			if s.Label == sid || strings.HasPrefix(s.Label, sid+"/") {
				return true
			}
		}
	}
	return false
}

// IsSoloSelfExempt returns true if the solo workspace session belongs to the caller
// itself, its root conversation, or any member/coordinator in callerSwarmIDs or the same RootSwarmID.
func (m *Coordinator) IsSoloSelfExempt(s WorkspaceSoloSession, callerConvID, callerRootConvID string, callerSwarmIDs map[string]bool) bool {
	ctxInfo := m.collectSoloExemptContext(callerConvID, callerRootConvID, callerSwarmIDs)
	return isSoloSelfExemptWithContext(s, callerConvID, callerRootConvID, &ctxInfo)
}

func (wb *workspaceBus) touchMemberActivityAtomic(swarmID, memberName, convID string, now time.Time) {
	if wb == nil || now.IsZero() {
		return
	}
	ns := now.UnixNano()
	update := func(key string) {
		if key == "" {
			return
		}
		raw, ok := wb.memberActivity.Load(key)
		if !ok {
			cand := &atomic.Int64{}
			cand.Store(ns)
			actual, loaded := wb.memberActivity.LoadOrStore(key, cand)
			if !loaded {
				return
			}
			raw = actual
		}
		ptr := raw.(*atomic.Int64)
		for {
			cur := ptr.Load()
			if cur >= ns || ptr.CompareAndSwap(cur, ns) {
				return
			}
		}
	}
	if convID != "" {
		update("conv:" + convID)
	}
	if swarmID != "" && memberName != "" {
		update("mem:" + swarmID + "|" + memberName)
	}
}

func (wb *workspaceBus) loadMemberActivityAtomic(key string) time.Time {
	if wb == nil || key == "" {
		return time.Time{}
	}
	if raw, ok := wb.memberActivity.Load(key); ok {
		if ns := raw.(*atomic.Int64).Load(); ns > 0 {
			return time.Unix(0, ns).UTC()
		}
	}
	return time.Time{}
}

// LastFileEditActivity returns the latest atomic RecordFileEdit timestamp observed for convID.
func (m *Coordinator) LastFileEditActivity(convID string) time.Time {
	if m == nil || m.wsBus == nil || strings.TrimSpace(convID) == "" {
		return time.Time{}
	}
	return m.wsBus.loadMemberActivityAtomic("conv:" + strings.TrimSpace(convID))
}

// MemberLastActivityAt returns the latest atomic file-edit or member activity timestamp for (swarmID, memberName).
func (m *Coordinator) MemberLastActivityAt(swarmID, memberName string) time.Time {
	if m == nil || m.wsBus == nil || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(memberName) == "" {
		return time.Time{}
	}
	return m.wsBus.loadMemberActivityAtomic("mem:" + strings.TrimSpace(swarmID) + "|" + normalizeMemberName(memberName))
}

// --- PostToolUse Advisory Edit Tracking ---

func (m *Coordinator) RecordFileEdit(req FileEditHookRequest) (*FileEditAdvisory, error) {
	if m == nil || m.wsBus == nil {
		return nil, nil
	}
	convID := strings.TrimSpace(req.ConversationID)
	if activeconv.IsSyntheticConvID(convID) || strings.TrimSpace(req.EditedPath) == "" {
		return nil, nil
	}
	canonEdit := activeconv.NormalizeWorkspaceKey(req.EditedPath)
	wsKey := ""
	if canonEdit != "" && strings.HasPrefix(canonEdit, "/") {
		for _, rawWS := range req.WorkspacePaths {
			if wk := activeconv.NormalizeWorkspaceKey(rawWS); wk != "" && (wk == "/" || canonEdit == wk || strings.HasPrefix(canonEdit, wk+"/")) && len(wk) > len(wsKey) {
				wsKey = wk
			}
		}
	}
	if wsKey == "" {
		return nil, nil
	}
	relPath, _, err := SanitizePathPattern(cmp.Or(strings.TrimPrefix(strings.TrimPrefix(canonEdit, wsKey), "/"), "."))
	if err != nil || relPath == "" {
		return nil, nil
	}
	rootConvID, now := strings.TrimSpace(req.RootConversationID), m.wsBus.now()
	id := m.wsBus.resolveRepoIdentity(context.Background(), wsKey, hookRepoIdentityTimeout)

	swarmIDs, callerSwarmBool := make(map[string]string), make(map[string]bool)
	activeTasks, ancTasks := make(map[leaseKey]struct{}), make(map[leaseKey]struct{})
	var ownedPaths []string
	var hasActiveInherit, isWT bool
	var primarySwarm, primaryMe string

	mems := m.MembershipsForConversation(convID)
	for _, cm := range mems {
		ls, lErr := m.readSwarm(cm.SwarmID)
		if lErr != nil || ls == nil || !ls.Active {
			continue
		}
		if ls.State == nil || ls.State.Status != model.SwarmStatusActive {
			continue
		}
		mem := ls.State.Members[cm.MemberName]
		if mem == nil || mem.State == model.MemberStateKilled {
			continue
		}
		// Aggregate activity command runs outside wb.mu; the bus keeps its atomic hook.
		if m.activity != nil && !m.activity.TouchMember(cm.SwarmID, cm.MemberName, mem.ConversationID, mem.PublicID, now) {
			continue
		}
		m.wsBus.touchMemberActivityAtomic(cm.SwarmID, cm.MemberName, convID, now)

		matchesWS := slices.Contains(NormalizeBusWSKeys(ls.State.WorkspaceURIs), wsKey)
		if mem.Worktree != nil && activeconv.NormalizeWorkspaceKey(mem.Worktree.Path) == wsKey {
			matchesWS, isWT = true, true
		}
		if !matchesWS {
			continue
		}
		swarmIDs[cm.SwarmID], callerSwarmBool[cm.SwarmID] = cm.MemberName, true
		primarySwarm, primaryMe = cmp.Or(primarySwarm, cm.SwarmID), cmp.Or(primaryMe, cm.MemberName)
		if ls.State.Lineage != nil {
			for _, anc := range ls.State.Lineage.AncestorTasks {
				ancTasks[leaseKey{anc.SwarmID, anc.TaskName}] = struct{}{}
			}
			if ls.State.Lineage.ParentSwarmID != "" && ls.State.Lineage.ParentTaskName != "" {
				ancTasks[leaseKey{ls.State.Lineage.ParentSwarmID, ls.State.Lineage.ParentTaskName}] = struct{}{}
			}
		}
		for _, t := range ls.State.Tasks {
			if t != nil && t.Assignee == cm.MemberName && (t.Status == model.TaskStatusActive || t.Status == model.TaskStatusReported || t.Status == model.TaskStatusReviewed) {
				activeTasks[leaseKey{cm.SwarmID, t.Name}] = struct{}{}
				if t.Status == model.TaskStatusActive && mem.WorkspaceMode != model.WorkspaceWorktree && len(t.OwnedPaths) > 0 {
					hasActiveInherit = true
					ownedPaths = append(ownedPaths, t.OwnedPaths...)
				}
			}
		}
	}
	soloExemptCtx := m.collectSoloExemptContext(convID, rootConvID, callerSwarmBool)

	isEnrolled := len(swarmIDs) > 0
	outsideOwned := isEnrolled && hasActiveInherit && !pathCoveredByEnvelope(relPath, ownedPaths)
	callerKey, callerSessionID, callerDisplay, broadcastSessionID := convID, "conv:"+shortStr(convID, 8), "conv:"+shortStr(convID, 8), ""

	m.wsBus.mu.Lock()
	r := m.wsBus.applyRepoAndEnsureRoomLocked(nil, wsKey, id, now)
	if !isEnrolled || outsideOwned || isWT {
		lbl := ""
		if (outsideOwned || isWT) && primarySwarm != "" {
			lbl = primarySwarm + "/" + primaryMe
		}
		s := m.wsBus.upsertSoloSessionLocked(r, wsKey, convID, rootConvID, lbl, "", relPath, nil, "post_tool_use", now, defaultSoloSessionTTL, false, false)
		broadcastSessionID, callerSessionID, callerDisplay = s.SessionID, s.SessionID, cmp.Or(s.Label, s.SessionID)
		recordRecentTouchLocked(r, relPath, soloOwnerTag(s), now, true, now)
	} else {
		callerKey, callerSessionID, callerDisplay = primarySwarm+"/"+primaryMe, primarySwarm, primarySwarm+"/@"+primaryMe
		recordRecentTouchLocked(r, relPath, callerDisplay, now, true, now)
	}
	snap := m.wsBus.snapshotRoomPeersLocked(r, wsKey, now, true)
	m.wsBus.mu.Unlock()
	if broadcastSessionID != "" {
		m.scheduleWorkspaceLeaseBroadcast(wsKey, broadcastSessionID)
	}

	var overlaps []FileEditOverlap
	seen := make(map[string]struct{})
	addOv := func(ov FileEditOverlap) {
		k := ov.Scope + "|" + ov.SessionID + "|" + ov.TaskName + "|" + ov.Path
		if _, dup := seen[k]; !dup {
			seen[k] = struct{}{}
			overlaps = append(overlaps, ov)
		}
	}
	collectHard := func(scope, wk, br, targetPath string) {
		for _, l := range m.pathIndex.MatchPath(wk, targetPath) {
			lk := leaseKey{l.SwarmID, l.TaskName}
			_, act := activeTasks[lk]
			_, anc := ancTasks[lk]
			if memName, inSwarm := swarmIDs[l.SwarmID]; !act && !anc && !(inSwarm && l.Assignee == memName) {
				repPath := l.Path
				if wk != wsKey {
					if mp := snap.sibMaps[wk]; mp.addPrefix != "" || mp.filterPrefix != "" {
						if tp, ok := translateRoomPath(l.Path, mp.addPrefix, mp.filterPrefix); ok {
							repPath = tp
						}
					}
				}
				addOv(FileEditOverlap{Scope: scope, SessionID: l.SwarmID, SwarmID: l.SwarmID, SwarmTitle: m.wsBus.SwarmTitle(l.SwarmID), TaskName: l.TaskName, Assignee: l.Assignee, Branch: br, Path: repPath, Mode: l.Mode, ReviewPin: l.ReviewPin})
			}
		}
	}
	collectSoft := func(scope string, solos []WorkspaceSoloSession) {
		for _, s := range solos {
			if isSoloSelfExemptWithContext(s, convID, rootConvID, &soloExemptCtx) {
				continue
			}
			if p, ok := matchSoloSoftPath(relPath, s, now); ok {
				addOv(FileEditOverlap{Scope: scope, SessionID: s.SessionID, Label: s.Label, Branch: s.Branch, Path: p})
			}
		}
	}
	collectHard("local_hard", wsKey, snap.branch, relPath)
	collectSoft("local_soft", snap.solos)
	for _, sibWK := range snap.siblingWSKeys {
		sibPath := relPath
		scope := "isolated_worktree"
		if mp, ok := snap.sibMaps[sibWK]; ok && (mp.addPrefix != "" || mp.filterPrefix != "") {
			tp, ok := translateRoomPath(relPath, mp.filterPrefix, mp.addPrefix)
			if !ok {
				continue
			}
			sibPath = tp
			scope = "multi_repo_sibling"
		}
		collectHard(scope, sibWK, snap.branchBySib[sibWK], sibPath)
	}
	collectSoft("isolated_worktree", snap.siblingSolos)
	for _, rs := range snap.remotes {
		for _, pair := range []struct {
			paths []string
			mode  string
		}{{rs.WritePaths, "write"}, {rs.SoftPaths, "soft"}, {rs.ReadPaths, "read"}} {
			if p, ok := pathsOverlapAny(relPath, pair.paths); ok {
				addOv(FileEditOverlap{Scope: "remote_host", SessionID: rs.FullSessionID, SwarmTitle: rs.Title, HostLabel: rs.HostLabel, Branch: rs.Branch, Path: p, Mode: pair.mode})
				break
			}
		}
	}

	noticePosted := false
	if len(overlaps) > 0 {
		var busSeq uint64
		rHyd := m.wsBus.hydrateRoom(wsKey)
		m.wsBus.mu.Lock()
		rm := m.wsBus.applyRepoAndEnsureRoomLocked(rHyd, wsKey, repoIdentityInfo{}, now)
		for _, ov := range overlaps {
			ck := callerKey + "|" + ov.SessionID + "|" + relPath
			if exp, ok := rm.overlapCooldown[ck]; ok && exp.After(now) {
				continue
			}
			rm.overlapCooldown[ck] = now.Add(overlapNoticeCooldown)
			body := fmt.Sprintf("Advisory edit overlap on %q by %s (overlaps %s scope=%s path=%q)", relPath, callerDisplay, ov.SessionID, ov.Scope, ov.Path)
			if ov.TaskName != "" {
				body += fmt.Sprintf(" [task=%s @%s]", ov.TaskName, ov.Assignee)
			}
			if ev, aErr := m.wsBus.appendEventLocked(rm, WorkspaceEvent{
				Timestamp: now, Kind: WorkspaceEventOverlapNotice, Intent: "fyi",
				FromSession: callerSessionID, FromHost: "local", FromLabel: callerDisplay,
				ToSession: ov.SessionID, Silent: true, Paths: []string{relPath}, Body: body,
			}); aErr == nil {
				noticePosted, busSeq = true, ev.Seq
			}
		}
		m.wsBus.mu.Unlock()
		if noticePosted {
			_ = m.wsBus.flushRoomDisk(rm)
			m.notifyChange("workspace:"+wsKey, busSeq)
		}
	}
	return &FileEditAdvisory{WSKey: wsKey, RelPath: relPath, OutsideOwnedPath: outsideOwned, Overlaps: overlaps, NoticePosted: noticePosted, AdvisoryText: formatFileEditAdvisory(relPath, outsideOwned, overlaps)}, nil
}

func formatFileEditAdvisory(relPath string, outsideOwned bool, overlaps []FileEditOverlap) string {
	if !outsideOwned && len(overlaps) == 0 {
		return ""
	}
	var parts []string
	if outsideOwned {
		parts = append(parts, fmt.Sprintf("Note: %s is outside your leased owned_paths.", relPath))
	}
	for i, ov := range overlaps {
		if i >= 4 {
			parts = append(parts, fmt.Sprintf("(+%d more overlaps; call nex_workspace(action=\"status\"))", len(overlaps)-4))
			break
		}
		br := ""
		if ov.Branch != "" {
			br = " branch=" + ov.Branch
		}
		switch ov.Scope {
		case "local_hard":
			title := ""
			if ov.SwarmTitle != "" {
				title = fmt.Sprintf(" (%q)", truncateText(ov.SwarmTitle, 40))
			}
			parts = append(parts, fmt.Sprintf("Advisory: %s overlaps hard %s lease %q held by %s%s task %q (@%s). Edit succeeded; coordinate via call_mcp_tool(ServerName=\"nectere_nectere\", ToolName=\"nex_workspace\", Arguments={\"action\":\"message\",\"to\":%q,\"intent\":\"fyi\",\"paths\":[%q],\"text\":\"...\"})",
				relPath, cmp.Or(ov.Mode, "write"), ov.Path, ov.SessionID, title, ov.TaskName, ov.Assignee, ov.SessionID, relPath))
		case "local_soft":
			lbl := ov.SessionID
			if ov.Label != "" {
				lbl = fmt.Sprintf("%s (%s)", ov.SessionID, ov.Label)
			}
			parts = append(parts, fmt.Sprintf("Advisory: %s overlaps soft claim %q held by peer %s. Edit succeeded; coordinate via nex_workspace(action=\"message\", to=%q, paths=[%q], text=\"...\")",
				relPath, ov.Path, lbl, ov.SessionID, relPath))
		case "isolated_worktree":
			parts = append(parts, fmt.Sprintf("Advisory [scope=isolated_worktree%s]: %s overlaps %q in sibling worktree %s (no direct disk collision; potential merge overlap). Coordinate via nex_workspace(action=\"message\", to=%q, paths=[%q], text=\"...\")",
				br, relPath, ov.Path, ov.SessionID, ov.SessionID, relPath))
		case "remote_host":
			parts = append(parts, fmt.Sprintf("Advisory [scope=remote_host host=%s%s]: %s overlaps %q on remote peer %s. Coordinate via nex_workspace(action=\"message\", to=%q, paths=[%q], text=\"...\")",
				cmp.Or(ov.HostLabel, "remote"), br, relPath, ov.Path, ov.SessionID, ov.SessionID, relPath))
		}
	}
	return fmt.Sprintf("<nectere_workspace_advisory path=%q>\n%s\n</nectere_workspace_advisory>", relPath, strings.Join(parts, "\n"))
}
