package swarm

import (
	"cmp"
	"context"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
	"os"
	"strconv"
	"strings"
	"time"
)

type SoftPathClaim = workspace.SoftPathClaim
type WorkspaceSoloSession = workspace.WorkspaceSoloSession
type RemoteWorkspaceSession = workspace.RemoteWorkspaceSession
type RemoteWorkspaceAnnounce = workspace.RemoteWorkspaceAnnounce
type RemoteWorkspaceLeaseDelta = workspace.RemoteWorkspaceLeaseDelta
type WorkspaceArtifactRef = workspace.WorkspaceArtifactRef
type WorkspaceEvent = workspace.WorkspaceEvent
type WorkspaceSwarmPeer = workspace.WorkspaceSwarmPeer
type WorkspaceSubRepo = workspace.WorkspaceSubRepo
type BriefMemoriaSummary = workspace.BriefMemoriaSummary
type BriefContractEntry = workspace.BriefContractEntry
type CompletedSwarmSummary = workspace.CompletedSwarmSummary
type BriefSwarmSummary = workspace.BriefSwarmSummary
type BriefWaitBlocker = workspace.BriefWaitBlocker
type BriefRepoDirty = workspace.BriefRepoDirty
type WorkspaceBriefRequest = workspace.WorkspaceBriefRequest
type WorkspaceBrief = workspace.WorkspaceBrief
type PathReleaseWatcher = workspace.PathReleaseWatcher
type WorkspaceDirtyFile = workspace.WorkspaceDirtyFile
type WorkspaceStatusRequest = workspace.WorkspaceStatusRequest
type WorkspaceStatusReport = workspace.WorkspaceStatusReport
type WorkspaceJoinRequest = workspace.WorkspaceJoinRequest
type WorkspaceClaimRequest = workspace.WorkspaceClaimRequest
type WorkspaceReleaseRequest = workspace.WorkspaceReleaseRequest
type WorkspaceNoteRequest = workspace.WorkspaceNoteRequest
type WorkspaceMessageRequest = workspace.WorkspaceMessageRequest
type WorkspaceReadRequest = workspace.WorkspaceReadRequest
type WorkspaceReadResult = workspace.WorkspaceReadResult
type WorkspaceLeaveRequest = workspace.WorkspaceLeaveRequest
type FileEditHookRequest = workspace.FileEditHookRequest
type FileEditOverlap = workspace.FileEditOverlap
type FileEditAdvisory = workspace.FileEditAdvisory

const WorkspaceEventMessage = workspace.WorkspaceEventMessage
const WorkspaceEventOverlapNotice = workspace.WorkspaceEventOverlapNotice
const WorkspaceEventLeaseRequest = workspace.WorkspaceEventLeaseRequest
const WorkspaceEventLeaseYielded = workspace.WorkspaceEventLeaseYielded
const WorkspaceEventNote = workspace.WorkspaceEventNote

func normalizeBusWSKeys(wsURIs []string) []string { return workspace.NormalizeBusWSKeys(wsURIs) }
func (m *Manager) registerSwarmWorkspace(swarmID, title, goal string, wsURIs []string) {
	m.pinSwarmMemrouting(swarmID, swarmID, title, goal)
	m.workspaceCoordinator().RegisterSwarmWorkspace(swarmID, title, goal, wsURIs)
}
func (m *Manager) registerSwarmWorkspaceWithRoot(swarmID, rootSwarmID, title, goal string, wsURIs []string) {
	m.pinSwarmMemrouting(swarmID, cmp.Or(strings.TrimSpace(rootSwarmID), swarmID), title, goal)
	m.workspaceCoordinator().RegisterSwarmWorkspaceWithRoot(swarmID, rootSwarmID, title, goal, wsURIs)
}
func (m *Manager) registerWorktreeWorkspace(swarmID string, wt *worktree.Info) {
	m.workspaceCoordinator().RegisterWorktreeWorkspace(swarmID, wt)
}
func (m *Manager) unregisterSwarmWorkspace(swarmID string) {
	m.finalizeSwarmMemrouting(swarmID)
	m.workspaceCoordinator().UnregisterSwarmWorkspace(swarmID)
}
func latestEffectiveWorkspaceNotes(events []WorkspaceEvent) ([]WorkspaceEvent, map[string]bool) {
	return workspace.LatestEffectiveWorkspaceNotes(events)
}
func (m *Manager) ResolveSwarmWorkspaceNotes(swarmID, finalStatus string) int {
	return m.workspaceCoordinator().ResolveSwarmWorkspaceNotes(swarmID, finalStatus)
}
func (m *Manager) notifyWorkspaceLeaseChanged(swarmID string, wsURIs []string) {
	m.workspaceCoordinator().NotifyWorkspaceLeaseChanged(swarmID, wsURIs)
}
func (m *Manager) reapWorkspaceBus(now time.Time) { m.workspaceCoordinator().ReapWorkspaceBus(now) }
func (m *Manager) formatPathConflictErrorLocked(ls *liveSwarm, conflict *pathConflict) error {
	if conflict == nil {
		return nil
	}
	if conflict.SwarmID != "" && ls != nil && ls.aggregate.Hydrated() && conflict.SwarmID != ls.aggregate.SwarmID() {
		titlePart := ""
		if m != nil && m.wsBus != nil {
			if t := m.wsBus.SwarmTitle(conflict.SwarmID); t != "" {
				titlePart = fmt.Sprintf(" %q", t)
			}
		}
		return fmt.Errorf(
			"owned_paths lease conflict on %q: held by sibling swarm %s%s (task %q, @%s); wait until %q settles, use workspace=worktree, or coordinate via nex_workspace(action=\"message\", to=%q, intent=\"lease_request\", paths=[%q], text=\"...\")",
			conflict.Path, conflict.SwarmID, titlePart, conflict.TaskName, conflict.Assignee, conflict.TaskName, conflict.SwarmID, conflict.Path)
	}
	return fmt.Errorf("owned_paths lease conflict on %q: overlaps in-flight task %q (owned by @%s); wait until %q settles or use workspace=worktree",
		conflict.Path, conflict.TaskName, conflict.Assignee, conflict.TaskName)
}

func (m *Manager) buildLeaseConflictMetadataLocked(ls *liveSwarm, conflict *pathConflict, requestedPath string) ConflictMetadata {
	if conflict == nil {
		return ConflictMetadata{}
	}
	owner := conflict.Assignee
	sameSwarm := ls != nil && ls.aggregate.Hydrated() && (conflict.SwarmID == "" || conflict.SwarmID == ls.aggregate.SwarmID())
	if owner == "" && sameSwarm {
		if other := ls.aggregate.Task(conflict.TaskName); other != nil {
			owner = other.Assignee
		}
	}
	ownerLabel := owner
	if ownerLabel == "" {
		ownerLabel = "unclaimed"
	}
	var suggestion string
	if !sameSwarm && conflict.SwarmID != "" {
		suggestion = fmt.Sprintf(
			"use Scriptum (nex_workspace action=\"scriptum_open\" on shared paths), wait until task %q in swarm %s settles, or coordinate via nex_workspace(action=\"message\", to=%q, intent=\"lease_request\", paths=[%q])",
			conflict.TaskName, conflict.SwarmID, conflict.SwarmID, conflict.Path,
		)
	} else {
		suggestion = fmt.Sprintf(
			"use Scriptum to collaborate safely on %q, or wait until task %q (owner=%s) settles",
			conflict.Path, conflict.TaskName, ownerLabel,
		)
	}
	return ConflictMetadata{
		ConflictingTask:    conflict.TaskName,
		ConflictingSwarmID: conflict.SwarmID,
		Owner:              owner,
		OverlappingPath:    conflict.Path,
		Mode:               string(conflict.Mode),
		Pending:            conflict.Pending,
		ReviewPin:          conflict.ReviewPin,
		Suggestion:         suggestion,
	}
}

func (m *Manager) formatLeaseExpansionConflictLocked(ls *liveSwarm, conflict *pathConflict, requestedPath string) error {
	meta := m.buildLeaseConflictMetadataLocked(ls, conflict, requestedPath)
	return &LeaseExpansionConflictError{
		RequestedPath: requestedPath,
		Conflict:      meta,
	}
}

func workspaceURIsToLocalDirs(uris []string) []string {
	var dirs []string
	for _, raw := range uris {
		d := strings.TrimSpace(strings.TrimPrefix(raw, "file://"))
		if d == "" {
			continue
		}
		if info, err := os.Stat(d); err == nil && info.IsDir() {
			dirs = append(dirs, d)
		}
	}
	return dirs
}
func (m *Manager) WorkspaceJoin(req WorkspaceJoinRequest) (*WorkspaceSoloSession, error) {
	return m.workspaceCoordinator().WorkspaceJoin(req)
}
func (m *Manager) WorkspaceClaim(req WorkspaceClaimRequest) (*WorkspaceSoloSession, error) {
	return m.workspaceCoordinator().WorkspaceClaim(req)
}
func (m *Manager) WorkspaceRelease(req WorkspaceReleaseRequest) (*WorkspaceSoloSession, error) {
	return m.workspaceCoordinator().WorkspaceRelease(req)
}
func (m *Manager) WorkspaceLeave(req WorkspaceLeaveRequest) error {
	return m.workspaceCoordinator().WorkspaceLeave(req)
}
func (m *Manager) WorkspaceNote(req WorkspaceNoteRequest) (*WorkspaceEvent, error) {
	return m.workspaceCoordinator().WorkspaceNote(req)
}
func (m *Manager) WorkspaceMessage(req WorkspaceMessageRequest) (*WorkspaceEvent, error) {
	return m.workspaceCoordinator().WorkspaceMessage(req)
}
func (m *Manager) WorkspaceRead(req WorkspaceReadRequest) (*WorkspaceReadResult, error) {
	return m.workspaceCoordinator().WorkspaceRead(req)
}
func (m *Manager) WorkspaceStatus(ctx context.Context, req WorkspaceStatusRequest) (*WorkspaceStatusReport, error) {
	return m.workspaceCoordinator().WorkspaceStatus(ctx, req)
}
func (m *Manager) WorkspaceBrief(ctx context.Context, req WorkspaceBriefRequest) (*WorkspaceBrief, error) {
	m.ensureMemroutingStore()
	return m.workspaceCoordinator().WorkspaceBrief(ctx, req)
}
func (m *Manager) recentCompletedBlackboard(swarmID string, wsURIs []string) []BlackboardEntry {
	return m.workspaceCoordinator().RecentCompletedBlackboard(swarmID, wsURIs)
}
func (m *Manager) registerCrossSwarmPathWatcherLocked(ls *liveSwarm, taskName string, wantWrite bool, conflict *pathConflict) {
	if m == nil || m.pathIndex == nil || ls == nil || conflict == nil || conflict.SwarmID == "" || !ls.aggregate.Hydrated() {
		return
	}
	if conflict.SwarmID == ls.aggregate.SwarmID() {
		return
	}
	m.pathIndex.RegisterCrossSwarmWatcher(ls.aggregate.WorkspaceURIs(), PathReleaseWatcher{
		WatcherSwarmID: ls.aggregate.SwarmID(),
		WatcherConvID:  ls.aggregate.CoordinatorConvID(),
		TaskName:       taskName,
		HolderSwarmID:  conflict.SwarmID,
		Path:           conflict.Path,
		WantWrite:      wantWrite,
	})
}
func (m *Manager) drainReadyPathWatchersLocked(ls *liveSwarm) ([]wakeRequest, bool) {
	if m == nil || m.pathIndex == nil || ls == nil || !ls.aggregate.Hydrated() {
		return nil, false
	}
	readyWatchers := m.pathIndex.DrainReadyWatchers(ls.swarmID)
	if len(readyWatchers) == 0 {
		return nil, false
	}
	coord := ls.aggregate.Member(RoleCoordinator)
	seenTasks := make(map[string]struct{}, len(readyWatchers))
	var wakes []wakeRequest
	changed := false
	for _, rw := range readyWatchers {
		if _, dup := seenTasks[rw.TaskName]; dup {
			continue
		}
		t := ls.aggregate.Task(rw.TaskName)
		if t == nil || (t.Status != TaskStatusUnclaimed && t.Status != TaskStatusWaitingPaths && t.Status != TaskStatusWaitingDeps && t.Status != TaskStatusWaitingGate) {
			continue
		}
		seenTasks[rw.TaskName] = struct{}{}
		entry, _ := m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "workspace_lease_released",
			Author:   "system",
			Mentions: []string{RoleCoordinator},
			Text: fmt.Sprintf("[lease-released] Cross-swarm path %q (previously held by %s) is now clear for task %q (%s); claim or dispatch now.",
				rw.Path, cmp.Or(rw.HolderSwarmID, "peer"), rw.TaskName, t.Status),
		})
		changed = true
		if coord != nil && coord.ConversationID != "" {
			wakes = append(wakes, wakeRequest{
				swarmID:    ls.swarmID,
				memberName: RoleCoordinator,
				convID:     coord.ConversationID,
				modelEnum:  coord.ModelEnum,
				seq:        entry.Seq,
				reason:     "cross-swarm path lease released",
				urgentPeer: true,
				actionPrompt: fmt.Sprintf("- [lease-released] Blocking cross-swarm path %q (was held by %s) has been released; task %q (%s) can now be claimed/dispatched.",
					rw.Path, cmp.Or(rw.HolderSwarmID, "peer"), rw.TaskName, t.Status),
			})
		}
	}
	if changed {
		_ = ls.flushDirtyLocked()
	}
	return wakes, changed
}
func (m *Manager) ListActiveWorkspaces(ctx context.Context) ([]*WorkspaceStatusReport, error) {
	return m.workspaceCoordinator().ListActiveWorkspaces(ctx)
}
func (m *Manager) isSoloSelfExempt(s WorkspaceSoloSession, callerConvID, callerRootConvID string, callerSwarmIDs map[string]bool) bool {
	return m.workspaceCoordinator().IsSoloSelfExempt(s, callerConvID, callerRootConvID, callerSwarmIDs)
}
func (m *Manager) LastFileEditActivity(convID string) time.Time {
	return m.workspaceCoordinator().LastFileEditActivity(convID)
}
func (m *Manager) MemberLastActivityAt(swarmID, memberName string) time.Time {
	return m.workspaceCoordinator().MemberLastActivityAt(swarmID, memberName)
}
func (m *Manager) RecordFileEdit(req FileEditHookRequest) (*FileEditAdvisory, error) {
	adv, err := m.workspaceCoordinator().RecordFileEdit(req)
	m.NotifyPostToolUse(req.ConversationID)
	return adv, err
}
func hookPathDir(raw string) string       { return workspace.HookPathDir(raw) }
func pathsOverlapDirPkg(a, b string) bool { return workspace.PathsOverlapDirPkg(a, b) }
func (m *Manager) BuildWorkspaceContextForHook(convID, rootConvID string, wsPaths []string, event string, invocationNum int) string {
	return m.workspaceCoordinator().BuildWorkspaceContextForHook(convID, rootConvID, wsPaths, event, invocationNum)
}
func workspacePathRelevanceRank(peerPath string, callerPaths []string) int {
	return workspace.WorkspacePathRelevanceRank(peerPath, callerPaths)
}
func (m *Manager) IngestRemoteWorkspaceAnnounce(peerNum, peerPubID string, msg RemoteWorkspaceAnnounce) bool {
	return m.workspaceCoordinator().IngestRemoteWorkspaceAnnounce(peerNum, peerPubID, msg)
}
func (m *Manager) IngestRemoteWorkspaceLeaseDelta(peerNum, peerPubID string, delta RemoteWorkspaceLeaseDelta) bool {
	return m.workspaceCoordinator().IngestRemoteWorkspaceLeaseDelta(peerNum, peerPubID, delta)
}
func (m *Manager) IngestRemoteWorkspaceMessage(peerNum, peerPubID string, ev WorkspaceEvent) error {
	return m.workspaceCoordinator().IngestRemoteWorkspaceMessage(peerNum, peerPubID, ev)
}
func (m *Manager) IngestRemoteWorkspaceBlackboard(peerNum, peerPubID string, ev WorkspaceEvent) error {
	return m.workspaceCoordinator().IngestRemoteWorkspaceBlackboard(peerNum, peerPubID, ev)
}
func (m *Manager) ClearRemoteWorkspacePeer(peerNum string) {
	m.workspaceCoordinator().ClearRemoteWorkspacePeer(peerNum)
}
func (m *Manager) ExportLocalWorkspaceAnnounces() []RemoteWorkspaceAnnounce {
	return m.workspaceCoordinator().ExportLocalWorkspaceAnnounces()
}
func (m *Manager) buildLocalWorkspaceLeaseDelta(wsKey, sessionID string) (RemoteWorkspaceLeaseDelta, bool) {
	return m.workspaceCoordinator().BuildLocalWorkspaceLeaseDelta(wsKey, sessionID)
}
func (m *Manager) collectWorkspacePeerBlackboardSeed(swarmID string, wsURIs []string) (siblingSwarmIDs []string, noteEntries []BlackboardEntry) {
	return m.workspaceCoordinator().CollectWorkspacePeerBlackboardSeed(swarmID, wsURIs)
}
func (m *Manager) annotateDirtyOverlapError(parentWT string, err error) error {
	return m.workspaceCoordinator().AnnotateDirtyOverlapError(parentWT, err)
}

// NECTERE_WORKSPACE_WAKE_POLICY allows observation or rollback independently
// of ordinary board, ballot, lease and review delivery.
func workspaceWakePolicy() string {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("NECTERE_WORKSPACE_WAKE_POLICY"))) {
	case "quiet":
		return "quiet"
	case "legacy":
		return "legacy"
	default:
		return "shadow"
	}
}

// Only the workspace message producer has enough information to classify an
// informational broadcast. Some other producers use FYI even for urgent work.
func quietWorkspaceBroadcast(ev WorkspaceEvent, recipient *MemberRecord) bool {
	return !ev.Silent && ev.Kind == WorkspaceEventMessage && ev.Intent == "fyi" &&
		ev.Wake != nil && !*ev.Wake && ev.ToSession == "all" && ev.ToMember == "" &&
		len(extractMentions(ev.Body)) == 0 && recipient != nil && recipient.WakeMode != WakeModeAny
}

func (b workspaceBridge) DeliverSwarm(sid string, ev WorkspaceEvent, wsKey string, now time.Time) {
	m := b.manager
	to := cmp.Or(strings.TrimSpace(ev.ToSession), "all")
	hostTag, intentLabel, pathNote := cmp.Or(ev.FromHost, "local"), cmp.Or(ev.Intent, "fyi"), ""
	if len(ev.Paths) > 0 {
		pathNote = " [paths: " + strings.Join(ev.Paths, ", ") + "]"
	}
	wakeSenderKey := ev.FromSession
	if ev.FromHost != "" && ev.FromHost != "local" {
		wakeSenderKey = "host:" + ev.FromHost
	}
	wakeReason, promptBody := fmt.Sprintf("workspace peer %s (%s)", ev.FromSession, intentLabel), truncateText(ev.Body, 240)
	ls, err := m.getLiveShallow(sid)
	if err != nil || ls == nil || !ls.active.Load() || (to == "all" && ls.depth > 0) {
		return
	}
	var wk *wakeRequest
	ls.mu.Lock()
	if ls.aggregate.Status() == SwarmStatusActive {
		targetMemName := cmp.Or(normalizeMemberName(ev.ToMember), RoleCoordinator)
		targetMem := ls.aggregate.Member(targetMemName)
		if targetMem == nil || targetMem.State == MemberStateKilled {
			targetMemName, targetMem = RoleCoordinator, ls.aggregate.Member(RoleCoordinator)
		}
		meta := map[string]string{
			"from_session": ev.FromSession, "from_host": hostTag, "ws_key": wsKey, "intent": ev.Intent,
			"thread_id": ev.ThreadID, "ttl_hops": strconv.Itoa(ev.TTLHops), "workspace_bus_seq": strconv.FormatUint(ev.Seq, 10),
		}
		policy := workspaceWakePolicy()
		candidate := quietWorkspaceBroadcast(ev, targetMem)
		quiet := policy == "quiet" && candidate
		channel := ""
		if quiet {
			meta["silent"], meta["wake_policy"] = "true", "broadcast_fyi"
		}
		if ev.Silent {
			meta["silent"], channel = "true", "contracts"
			if ev.Intent == "hazard" || ev.Kind == WorkspaceEventOverlapNotice {
				channel = "hazards"
			}
		}
		entry, _ := b.manager.appendBoardLocked(ls, BoardEntry{
			Kind: BoardKindSystem, Action: "workspace_peer_message", Author: "peer:" + ev.FromSession,
			Mentions: []string{targetMemName}, Channel: channel, Intent: ev.Intent, ThreadID: ev.ThreadID,
			Text: fmt.Sprintf("[workspace-peer %s (%s) intent=%s]%s %s", ev.FromSession, hostTag, intentLabel, pathNote, truncateText(ev.Body, 2000)),
			Meta: meta,
		})
		_ = ls.flushDirtyLocked()
		if !quiet && !ev.Silent && targetMem != nil && targetMem.ConversationID != "" && b.manager.allowPeerWakeLocked(ls, "peer:"+wakeSenderKey, targetMemName, now) {
			wk = &wakeRequest{
				swarmID: sid, memberName: targetMemName, convID: targetMem.ConversationID, modelEnum: targetMem.ModelEnum, seq: entry.Seq,
				reason: wakeReason, urgentPeer: ev.Intent == "request_reply" || ev.Intent == "lease_request",
				actionPrompt: fmt.Sprintf("- External workspace peer %q (%s, intent=%s) sent message #%d%s: %s\n- Reply via `nex_workspace(action=\"message\", to=%q, intent=\"fyi\", text=\"...\")` (never mutate peer files without coordination).",
					ev.FromSession, hostTag, intentLabel, ev.Seq, pathNote, promptBody, ev.FromSession),
			}
		}
		if candidate && policy != "legacy" {
			outcome := "already_suppressed"
			if quiet {
				outcome = "board_only"
			} else if wk != nil && m.waker != nil {
				outcome = "routed"
			}
			telemetry.Default().Wake.ObserveWorkspaceDecision(policy + ".broadcast_fyi." + outcome)
		}
	}
	ls.mu.Unlock()
	if wk != nil && m.waker != nil {
		m.waker.ScheduleEvent(*wk)
	}
	m.scheduleActiveConvsSync()
}

const workspaceEventCompactionBoundary = workspace.WorkspaceEventCompactionBoundary

const maxPathsPerRemoteSession = workspace.MaxPathsPerRemoteSession

const defaultRecentTouchTTL = workspace.DefaultRecentTouchTTL

const repoIdentityTimeout = workspace.RepoIdentityTimeout

const workspaceHookGuidance = workspace.WorkspaceHookGuidance
