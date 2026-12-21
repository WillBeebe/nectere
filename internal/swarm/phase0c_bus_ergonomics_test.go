package swarm

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPhase0C_Bus_SessionStartCompactAndPreInvocationDeltaFilter(t *testing.T) {
	repoA := initTestGitRepo(t)
	repoB := initTestGitRepo(t)
	writeTestFile(t, filepath.Join(repoB, "repo_b_marker.txt"), "repoB\n")
	gitRun(t, repoB, "add", "repo_b_marker.txt")
	gitRun(t, repoB, "commit", "--amend", "--no-edit")

	wsA, wsB := "file://"+repoA, "file://"+repoB
	h := newTestHarness(t, withStoppedPromptSupervisor(), withClock(time.Now().UTC().Truncate(time.Second)))

	// Peer swarm with many files across two directories + one overlapping package file.
	fPeer := initWSSwarm(h, "conv-p0c-peer", "Peer Large Swarm", "Peer work", wsA)
	fPeer.spawn("wp", RoleWorker, "")
	var peerWrites []string
	for i := range 8 {
		peerWrites = append(peerWrites, fmt.Sprintf("pkg/beta/b%d.go", i))
	}
	for i := range 3 {
		peerWrites = append(peerWrites, fmt.Sprintf("pkg/alpha/a%d.go", i))
	}
	peerWrites = append(peerWrites, "pkg/focus/peer.go")
	fPeer.task("t_peer", "Peer many paths", func(r *CreateTaskRequest) { r.OwnedPaths = peerWrites })
	fPeer.claim("t_peer", "wp")

	// Unrelated other swarm in repoA (for targeted message drop checks).
	fOther := initWSSwarm(h, "conv-p0c-other", "Other Swarm", "Other", wsA)

	// Caller swarm in repoA with coordinator, focus worker, and dependency-tracking worker.
	fCaller := initWSSwarm(h, "conv-p0c-caller", "Caller Swarm", "Caller", wsA)
	wFocus := fCaller.spawn("wfocus", RoleWorker, "")
	wDepInit := fCaller.spawn("wdep_init", RoleWorker, "")
	wDep := fCaller.spawn("wdep", RoleWorker, "")
	fCaller.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	fCaller.task("t_dep_api", "Upstream API", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/dep/api.go"}
		r.Witnesses = []string{"v1"}
	})
	fCaller.claim("t_dep_api", wDepInit.Name)
	fCaller.complete("t_dep_api", wDepInit.Name, "v1", "dep api ready")
	fCaller.task("t_focus", "Focus work", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/focus/mine.go"}
		r.Witnesses = []string{"v1"}
	})
	fCaller.task("t_use_dep", "Use API", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/consumer/use.go"}
		r.DependsOn = []PendingTaskDep{{TaskName: "t_dep_api"}}
		r.Witnesses = []string{"v1"}
	})
	fCaller.claim("t_focus", "wfocus")
	fCaller.claim("t_use_dep", "wdep")

	// Separate swarm whose active task targets repoB.
	fRepoB := initWSSwarm(h, "conv-p0c-repob", "RepoB Swarm", "RepoB", wsB)
	wRepoB := fRepoB.spawn("wb", RoleWorker, "")
	fRepoB.task("t_b", "Work in repoB", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"repo_b_file.go"} })
	fRepoB.claim("t_b", "wb")

	// 1. SessionStart emits 1 compact line per peer swarm (directory/package counts) + concise guidance.
	ssOut := h.mgr.BuildWorkspaceContextForHook(wFocus.ConversationID, "", []string{repoA}, "SessionStart", 1)
	wantContains(t, ssOut, "<nectere_workspace ", "SessionStart tag")
	wantContains(t, ssOut, workspaceHookGuidance, "SessionStart guidance")
	wantContains(t, ssOut, fPeer.id, "SessionStart peer swarm")
	wantContains(t, ssOut, "pkg/beta(8)", "SessionStart compacted pkg/beta dir count")
	wantContains(t, ssOut, "pkg/alpha(3)", "SessionStart compacted pkg/alpha dir count")
	wantContains(t, ssOut, "pkg/focus/peer.go", "SessionStart relevant overlapping path")
	var peerLeaseLines int
	for _, ln := range strings.Split(ssOut, "\n") {
		if strings.Contains(ln, fPeer.id) {
			peerLeaseLines++
		}
	}
	wantEq(t, peerLeaseLines, 1, "expected 1 compact line per peer swarm on SessionStart")

	// Prime wDep and coord baselines too.
	_ = h.mgr.BuildWorkspaceContextForHook(wDep.ConversationID, "", []string{repoA}, "SessionStart", 1)
	_ = h.mgr.BuildWorkspaceContextForHook(fCaller.coordConv, "", []string{repoA}, "SessionStart", 1)

	// 2. Unchanged PreInvocation (invocationNum>1) emits 0 bytes (never re-dumps static leases or 370B guidance).
	preUnchanged := h.mgr.BuildWorkspaceContextForHook(wFocus.ConversationID, "", []string{repoA}, "PreInvocation", 2)
	wantEq(t, preUnchanged, "", "unchanged PreInvocation must emit 0 bytes")

	// 3. Repo-scoped PreInvocation: worker whose active task targets repoB gets 0 bytes from repoA.
	crossRepoOut := h.mgr.BuildWorkspaceContextForHook(wRepoB.ConversationID, "", []string{repoA}, "PreInvocation", 2)
	wantEq(t, crossRepoOut, "", "cross-repo worker active in repoB must receive 0 bytes from repoA")

	// 4. Audience-filtered PreInvocation events:
	// 4a) Self-originated message from caller swarm -> dropped for wFocus.
	noErr(t, drop(h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsA}, CallerConvID: fCaller.coordConv, SwarmID: fCaller.id,
		To: "all", Intent: "fyi", Text: "self-chatter should drop",
	})), "self msg")
	// 4b) Addressed to a different swarm -> dropped for wFocus.
	noErr(t, drop(h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsA}, CallerConvID: fPeer.coordConv, SwarmID: fPeer.id,
		To: fOther.id, Intent: "request_reply", Text: "peer-to-other must drop",
	})), "other-swarm msg")
	// 4c) Coordinator-to-coordinator fyi/handoff chatter -> dropped for non-coordinator wFocus, kept for coordinator.
	noErr(t, drop(h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsA}, CallerConvID: fPeer.coordConv, SwarmID: fPeer.id,
		To: fCaller.id, Intent: "fyi", Text: "coord fyi without member or paths",
	})), "coord fyi")
	noErr(t, drop(h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsA}, CallerConvID: fPeer.coordConv, SwarmID: fPeer.id,
		To: "all", Intent: "handoff", Text: "coord handoff without member or paths",
	})), "coord handoff")
	// 4d) Message with unrelated Paths -> dropped for wFocus.
	noErr(t, drop(h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsA}, CallerConvID: fPeer.coordConv, SwarmID: fPeer.id,
		To: "all", Intent: "fyi", Paths: []string{"pkg/unrelated/z.go"}, Text: "unrelated path fyi",
	})), "unrelated path msg")

	preFiltered := h.mgr.BuildWorkspaceContextForHook(wFocus.ConversationID, "", []string{repoA}, "PreInvocation", 3)
	wantEq(t, preFiltered, "", "all irrelevant events must filter down to 0 bytes for non-coordinator worker")

	// Coordinator DOES see the coordinator-directed fyi/handoff messages, without static leases or guidance.
	coordPre := h.mgr.BuildWorkspaceContextForHook(fCaller.coordConv, "", []string{repoA}, "PreInvocation", 2)
	wantContains(t, coordPre, "coord fyi without member or paths", "coordinator sees fyi")
	wantContains(t, coordPre, "coord handoff without member or paths", "coordinator sees handoff")
	wantTrue(t, !strings.Contains(coordPre, "peer-to-other must drop"), "coordinator should drop other-swarm message")
	wantTrue(t, !strings.Contains(coordPre, "self-chatter should drop"), "coordinator should drop self-originated message")
	wantTrue(t, !strings.Contains(coordPre, workspaceHookGuidance), "PreInvocation must omit guidance")

	// 4e) Targeted ToMember==me and overlapping Paths ARE delivered on PreInvocation without 370B guidance.
	noErr(t, drop(h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsA}, CallerConvID: fPeer.coordConv, SwarmID: fPeer.id,
		To: fCaller.id, ToMember: "wfocus", Intent: "fyi", Text: "direct ping to wfocus",
	})), "toMe msg")
	noErr(t, drop(h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsA}, CallerConvID: fPeer.coordConv, SwarmID: fPeer.id,
		To: "all", Intent: "fyi", Paths: []string{"pkg/focus/shared.go"}, Text: "focus pkg overlap fyi",
	})), "overlap path msg")

	preRelevantEv := h.mgr.BuildWorkspaceContextForHook(wFocus.ConversationID, "", []string{repoA}, "PreInvocation", 4)
	wantContains(t, preRelevantEv, "direct ping to wfocus", "ToMember==me delivered")
	wantContains(t, preRelevantEv, "focus pkg overlap fyi", "overlapping package event delivered")
	wantTrue(t, !strings.Contains(preRelevantEv, workspaceHookGuidance), "PreInvocation must not repeat guidance")
	wantTrue(t, !strings.Contains(preRelevantEv, "pkg/beta(8)"), "PreInvocation must not re-dump unchanged leases")

	// 5. Lease-change deltas only when peer leases change on paths overlapping caller task dir/pkg/deps.
	// Unrelated new lease in pkg/unrelated/u.go produces 0 bytes.
	fPeer.spawn("wp2", RoleWorker, "")
	fPeer.task("t_peer_unrel", "Unrelated", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/unrelated/u.go"} })
	fPeer.claim("t_peer_unrel", "wp2")
	wantEq(t, h.mgr.BuildWorkspaceContextForHook(wFocus.ConversationID, "", []string{repoA}, "PreInvocation", 5), "",
		"unrelated peer lease acquisition must emit 0 bytes")

	// Overlapping package lease in pkg/focus/new.go emits 1-line delta once, then 0 bytes afterwards.
	fPeer.spawn("wp3", RoleWorker, "")
	fPeer.task("t_peer_focus_new", "Focus overlap", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/focus/new.go"} })
	fPeer.claim("t_peer_focus_new", "wp3")
	focusDelta := h.mgr.BuildWorkspaceContextForHook(wFocus.ConversationID, "", []string{repoA}, "PreInvocation", 6)
	wantContains(t, focusDelta, "pkg/focus/new.go", "overlapping pkg lease delta missing")
	wantTrue(t, !strings.Contains(focusDelta, "pkg/alpha") && !strings.Contains(focusDelta, workspaceHookGuidance),
		"lease delta must not re-dump static leases or guidance: %s", focusDelta)
	wantEq(t, h.mgr.BuildWorkspaceContextForHook(wFocus.ConversationID, "", []string{repoA}, "PreInvocation", 7), "",
		"subsequent unchanged PreInvocation must emit 0 bytes again")

	// Dependency path overlap: wDep depends on t_dep_api (pkg/dep/api.go); peer acquires pkg/dep/impl.go -> wDep sees delta.
	fPeer.spawn("wp4", RoleWorker, "")
	fPeer.task("t_peer_dep", "Dep pkg edit", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/dep/impl.go"} })
	fPeer.claim("t_peer_dep", "wp4")
	depDelta := h.mgr.BuildWorkspaceContextForHook(wDep.ConversationID, "", []string{repoA}, "PreInvocation", 2)
	wantContains(t, depDelta, "pkg/dep/impl.go", "dep package lease delta missing")

	// Multi-turn idle PreInvocation byte efficiency check vs old repeated dumps: 20 steady turns = 0 bytes.
	totalSteady := 0
	for inv := 8; inv < 28; inv++ {
		totalSteady += len(h.mgr.BuildWorkspaceContextForHook(wFocus.ConversationID, "", []string{repoA}, "PreInvocation", inv))
	}
	wantEq(t, totalSteady, 0, "steady PreInvocation byte budget")
}

func TestPhase0C_Bus_DirGlobIsolationSiblingWorktreeAndSilentFilter(t *testing.T) {
	repoA := initTestGitRepo(t)
	wsA := "file://" + repoA
	h := newTestHarness(t, withStoppedPromptSupervisor(), withClock(time.Now().UTC().Truncate(time.Second)))

	// 1. Direct unit checks for hookPathDir, pathsOverlapDirPkg, and workspacePathRelevanceRank with dir/** globs.
	wantEq(t, hookPathDir("internal/swarm/**"), "internal/swarm", "dir/** keeps package")
	wantEq(t, hookPathDir("internal/swarm"), "internal/swarm", "sanitized package dir keeps package")
	wantEq(t, hookPathDir("./internal/swarm/*"), "internal/swarm", "./dir/* keeps package")
	wantEq(t, hookPathDir("internal/buildbroker/cache.go"), "internal/buildbroker", "file returns parent pkg")
	wantEq(t, hookPathDir("internal/swarm/*.go"), "internal/swarm", "ext glob returns parent pkg")
	wantEq(t, hookPathDir("Makefile"), ".", "Makefile returns root")
	wantEq(t, hookPathDir("pkg/Makefile"), "pkg", "subdir Makefile returns parent dir")

	wantTrue(t, !pathsOverlapDirPkg("internal/swarm", "internal/buildbroker/cache.go"), "internal/swarm must not overlap internal/buildbroker/cache.go")
	wantTrue(t, !pathsOverlapDirPkg("internal/swarm/**", "internal/worktree/**"), "internal/swarm/** must not overlap internal/worktree/**")
	wantTrue(t, pathsOverlapDirPkg("internal/swarm", "internal/swarm/workspace_bus.go"), "internal/swarm must overlap internal/swarm/workspace_bus.go")
	wantTrue(t, pathsOverlapDirPkg("internal/swarm", "internal/swarm/sub/x.go"), "internal/swarm must overlap subpackage file")
	wantEq(t, workspacePathRelevanceRank("internal/buildbroker/cache.go", []string{"internal/swarm"}), 2, "sibling pkg rank")
	wantEq(t, workspacePathRelevanceRank("internal/swarm/workspace_bus.go", []string{"internal/swarm"}), 1, "same pkg rank")

	// 2. Peer swarm holding internal/buildbroker/** + internal/worktree/** must NOT collapse into internal(2),
	// and must emit 0 bytes to a worker owning internal/swarm/** on PreInvocation.
	fPeer := initWSSwarm(h, "conv-p0c-glob-peer", "Glob Peer Swarm", "Glob paths", wsA)
	wp1 := fPeer.spawn("wp1", RoleWorker, "")
	fPeer.task("t_bb_wt", "Own buildbroker and worktree globs", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/buildbroker/**", "internal/worktree/**"}
	})
	fPeer.claim("t_bb_wt", wp1.Name)

	fCaller := initWSSwarm(h, "conv-p0c-glob-caller", "Glob Caller Swarm", "Caller swarm", wsA)
	wSwarm := fCaller.spawn("wswarm", RoleWorker, "")
	fCaller.task("t_swarm_glob", "Own internal/swarm/**", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/swarm/**"}
	})
	fCaller.claim("t_swarm_glob", wSwarm.Name)

	ss := h.mgr.BuildWorkspaceContextForHook(wSwarm.ConversationID, "", []string{repoA}, "SessionStart", 1)
	wantContains(t, ss, "internal/buildbroker", "SessionStart retains distinct buildbroker package")
	wantContains(t, ss, "internal/worktree", "SessionStart retains distinct worktree package")
	wantTrue(t, !strings.Contains(ss, "internal(2)"), "SessionStart must not widen internal/* globs into internal(2): %s", ss)

	// New unrelated sibling package lease (internal/mcp/**) and unrelated fyi message must emit 0 bytes on PreInvocation.
	wp2 := fPeer.spawn("wp2", RoleWorker, "")
	fPeer.task("t_mcp_glob", "Own internal/mcp/**", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/mcp/**"}
	})
	fPeer.claim("t_mcp_glob", wp2.Name)
	noErr(t, drop(h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsA}, CallerConvID: fPeer.coordConv, SwarmID: fPeer.id,
		To: "all", Intent: "fyi", Paths: []string{"internal/buildbroker/cache.go"}, Text: "sibling pkg update",
	})), "sibling pkg msg")
	// Silent global contract without ToMember or overlapping Paths must also be filtered for non-coordinator worker.
	noErr(t, drop(h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsA}, CallerConvID: fPeer.coordConv, SwarmID: fPeer.id,
		To: "all", Intent: "contract", Silent: true, Text: "passive broadcast silent msg",
	})), "silent broadcast msg")

	wantEq(t, h.mgr.BuildWorkspaceContextForHook(wSwarm.ConversationID, "", []string{repoA}, "PreInvocation", 2), "",
		"sibling internal/* package leases/chatter and passive silent broadcasts must emit 0 bytes")

	// 3. Sibling git worktree peer claiming overlapping internal/swarm/wt_file.go MUST bypass stale parent version and deliver [isolated_worktree] delta.
	wtDir := filepath.Join(t.TempDir(), "wt-peer")
	gitRun(t, repoA, "worktree", "add", "-b", "wt-peer-branch", wtDir)
	wsWT := "file://" + wtDir
	fWT := initWSSwarm(h, "conv-p0c-wt-peer", "Worktree Peer", "Isolated worktree edits", wsWT)
	noErr(t, drop(h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WSKey: wtDir, IncludeDirty: boolPtr(false)})), "wt WorkspaceStatus")
	wWT := fWT.spawn("wwt", RoleWorker, "")
	fWT.task("t_wt_overlap", "Worktree overlapping edit", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/swarm/wt_file.go"}
	})
	fWT.claim("t_wt_overlap", wWT.Name)

	wtDelta := h.mgr.BuildWorkspaceContextForHook(wSwarm.ConversationID, "", []string{repoA}, "PreInvocation", 3)
	wantContains(t, wtDelta, "internal/swarm/wt_file.go", "sibling worktree overlapping lease delta missing")
	wantContains(t, wtDelta, "[isolated_worktree]", "sibling worktree delta missing isolated_worktree tag")
	wantEq(t, h.mgr.BuildWorkspaceContextForHook(wSwarm.ConversationID, "", []string{repoA}, "PreInvocation", 4), "",
		"subsequent steady PreInvocation after worktree delta must emit 0 bytes")

	// Sibling worktree WorkspaceMessage targeting overlapping package ALSO arrives on PreInvocation.
	noErr(t, drop(h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsWT}, CallerConvID: wWT.ConversationID, SwarmID: fWT.id,
		To: "all", Intent: "fyi", Paths: []string{"internal/swarm/wt_file.go"}, Text: "worktree overlapping msg",
	})), "wt msg")
	wtMsgDelta := h.mgr.BuildWorkspaceContextForHook(wSwarm.ConversationID, "", []string{repoA}, "PreInvocation", 5)
	wantContains(t, wtMsgDelta, "worktree overlapping msg", "sibling worktree overlapping event missing")

	// 4. Resolved archived note must NOT leak into new SessionStart hook.
	noErr(t, drop(h.mgr.WorkspaceNote(WorkspaceNoteRequest{
		WorkspaceURIs: []string{wsA}, CallerConvID: fPeer.coordConv, SwarmID: fPeer.id,
		ID: "note-peer-archived", Kind: "contract", Title: "Archived ABI Contract", Body: "should be resolved",
	})), "peer note")
	wantEq(t, h.mgr.ResolveSwarmWorkspaceNotes(fPeer.id, SwarmStatusCompleted), 1, "resolve archived note")
	freshSS := h.mgr.BuildWorkspaceContextForHook("conv-fresh-session-start", "", []string{repoA}, "SessionStart", 1)
	wantTrue(t, !strings.Contains(freshSS, "Archived ABI Contract"), "resolved archived note must not pollute SessionStart: %s", freshSS)
}

func TestPhase0C_Bus_IsSoloSelfExemptCoordinatorAndTree(t *testing.T) {
	repoDir := initTestGitRepo(t)
	wsURI := "file://" + repoDir
	h := newTestHarness(t, withStoppedPromptSupervisor(), withClock(time.Now().UTC().Truncate(time.Second)))

	fRoot := initWSSwarm(h, "conv-p0c-root-self", "Root Self Exempt", "Test coordinator/tree solo exemption", wsURI)
	wParent := fRoot.spawn("wp", RoleWorker, "")
	fRoot.task("t_parent", "Own parent.go", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"parent.go"} })
	fRoot.claim("t_parent", "wp")
	child := fRoot.sprout("wp", "t_parent", "Child Self Exempt")
	wChild := child.spawn("wc", RoleWorker, "")

	// Coordinator records solo claim/edit on shared.go -> belongs to CoordinatorConvID of fRoot.
	noErr(t, drop(h.mgr.WorkspaceClaim(WorkspaceClaimRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: fRoot.coordConv, Label: "coord-helper", Paths: []string{"shared.go"},
	})), "coord WorkspaceClaim")

	// Direct isSoloSelfExempt assertions for parent member, child worker, and unrelated swarm.
	soloCoord := WorkspaceSoloSession{SessionID: "solo-coord", ConvID: fRoot.coordConv}
	wantTrue(t, h.mgr.isSoloSelfExempt(soloCoord, wParent.ConversationID, "", map[string]bool{fRoot.id: true}),
		"parent worker must exempt root coordinator solo session")
	wantTrue(t, h.mgr.isSoloSelfExempt(soloCoord, wChild.ConversationID, "", map[string]bool{child.id: true}),
		"child swarm worker sharing RootSwarmID must exempt root coordinator solo session")

	soloExternal := WorkspaceSoloSession{SessionID: "solo-ext", ConvID: "conv-unrelated-solo"}
	wantTrue(t, !h.mgr.isSoloSelfExempt(soloExternal, wParent.ConversationID, "", map[string]bool{fRoot.id: true}),
		"external solo must NOT be exempted")

	// Parent worker and child worker editing shared.go must NOT produce overlap notice against coordinator's solo session.
	advParent := recFileEdit(t, h.mgr, repoDir, wParent.ConversationID, "shared.go")
	wantTrue(t, advParent != nil && len(advParent.Overlaps) == 0 && !advParent.NoticePosted,
		"parent worker got self-overlap with coordinator: %+v", advParent)

	advChild := recFileEdit(t, h.mgr, repoDir, wChild.ConversationID, "shared.go")
	wantTrue(t, advChild != nil && len(advChild.Overlaps) == 0 && !advChild.NoticePosted,
		"child worker sharing RootSwarmID got self-overlap with root coordinator: %+v", advChild)

	// Child worker joins as solo on shared_child.go -> parent worker is also exempted via RootSwarmID.
	noErr(t, drop(h.mgr.WorkspaceJoin(WorkspaceJoinRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: wChild.ConversationID, Label: "child-solo", Paths: []string{"shared_child.go"},
	})), "child join")
	advParentChild := recFileEdit(t, h.mgr, repoDir, wParent.ConversationID, "shared_child.go")
	wantTrue(t, advParentChild != nil && len(advParentChild.Overlaps) == 0 && !advParentChild.NoticePosted,
		"parent worker got self-overlap with same-RootSwarmID child member: %+v", advParentChild)

	// Genuine external solo on shared.go DOES still trigger local_soft overlap notice.
	advExt := recFileEdit(t, h.mgr, repoDir, "conv-genuine-external-solo", "shared.go")
	wantTrue(t, advExt != nil && len(advExt.Overlaps) >= 1 && advExt.NoticePosted,
		"expected external solo to still see overlap: %+v", advExt)
}

func TestPhase0C_Bus_ResolveSwarmWorkspaceNotesAutoArchive(t *testing.T) {
	repoDir := initTestGitRepo(t)
	wsURI := "file://" + repoDir
	h := newTestHarness(t, withStoppedPromptSupervisor(), withClock(time.Now().UTC().Truncate(time.Second)))

	fA := initWSSwarm(h, "conv-p0c-notes-a", "Notes Swarm A", "Auto-archive notes", wsURI)
	fB := initWSSwarm(h, "conv-p0c-notes-b", "Notes Swarm B", "Active peer notes", wsURI)

	noErr(t, drop(h.mgr.WorkspaceNote(WorkspaceNoteRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: fA.coordConv, SwarmID: fA.id,
		ID: "note-a-contract", Kind: "contract", Title: "A Open Contract", Body: "contract body",
	})), "A contract")
	noErr(t, drop(h.mgr.WorkspaceNote(WorkspaceNoteRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: fA.coordConv, SwarmID: fA.id,
		ID: "note-a-handoff", Kind: "handoff", Title: "A Open Handoff", Body: "handoff body",
	})), "A handoff")
	noErr(t, drop(h.mgr.WorkspaceNote(WorkspaceNoteRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: fA.coordConv, SwarmID: fA.id,
		ID: "note-a-hazard", Kind: "hazard", Title: "A Shared Hazard", Body: "keep leaf locks",
	})), "A hazard")
	noErr(t, drop(h.mgr.WorkspaceNote(WorkspaceNoteRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: fB.coordConv, SwarmID: fB.id,
		ID: "note-b-contract", Kind: "contract", Title: "B Open Contract", Body: "peer contract",
	})), "B contract")

	// Non-terminal status is a no-op.
	wantEq(t, h.mgr.ResolveSwarmWorkspaceNotes(fA.id, SwarmStatusActive), 0, "non-terminal status must resolve 0")

	// Completing fA resolves fA's open contract & handoff (2 notes), keeping fA's hazard & fB's contract open.
	wantEq(t, h.mgr.ResolveSwarmWorkspaceNotes(fA.id, SwarmStatusCompleted), 2, "ResolveSwarmWorkspaceNotes count")
	wantEq(t, h.mgr.ResolveSwarmWorkspaceNotes(fA.id, SwarmStatusCompleted), 0, "ResolveSwarmWorkspaceNotes must be idempotent")

	st, err := h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WSKey: repoDir, IncludeDirty: boolPtr(false)})
	noErr(t, err, "WorkspaceStatus")
	var openNoteIDs []string
	for _, n := range st.Notes {
		openNoteIDs = append(openNoteIDs, n.ID)
	}
	wantTrue(t, !slices.Contains(openNoteIDs, "note-a-contract") && !slices.Contains(openNoteIDs, "note-a-handoff"),
		"resolved contract/handoff should be archived out of status notes: %v", openNoteIDs)
	wantTrue(t, slices.Contains(openNoteIDs, "note-a-hazard") && slices.Contains(openNoteIDs, "note-b-contract"),
		"hazard and active peer notes should remain in status notes: %v", openNoteIDs)

	// Audit trail remains intact and hash-chained in WorkspaceRead & across restart.
	readRes, err := h.mgr.WorkspaceRead(WorkspaceReadRequest{WSKey: repoDir, Kind: WorkspaceEventNote, Limit: 50})
	noErr(t, err, "WorkspaceRead notes")
	wantTrue(t, slices.ContainsFunc(readRes.Events, func(ev WorkspaceEvent) bool {
		return ev.ID == "note-a-contract" && ev.Status == BlackboardStatusResolved
	}), "expected resolved note event in WorkspaceRead")
	for i := 1; i < len(readRes.Events); i++ {
		if readRes.Events[i].Seq == readRes.Events[i-1].Seq+1 {
			wantEq(t, readRes.Events[i].PrevSHA256, readRes.Events[i-1].EntrySHA256, "hash chain broken on resolve")
		}
	}

	// Verify reopen preserves resolved state and cancelling fB via finish automatically archives fB's contract note.
	mgr2 := h.reopen()
	stReopen, err := mgr2.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WSKey: repoDir, IncludeDirty: boolPtr(false)})
	noErr(t, err, "WorkspaceStatus reopen")
	wantTrue(t, !slices.ContainsFunc(stReopen.Notes, func(n WorkspaceEvent) bool { return n.ID == "note-a-contract" }),
		"reopen must preserve archived note status")

	noErr(t, drop(mgr2.FinishSwarmWithOptions(h.ctx, fB.id, fB.coordConv, SwarmStatusCancelled, true)), "cancel fB")
	stAfterCancel, err := mgr2.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WSKey: repoDir, IncludeDirty: boolPtr(false)})
	noErr(t, err, "WorkspaceStatus after cancel fB")
	wantTrue(t, !slices.ContainsFunc(stAfterCancel.Notes, func(n WorkspaceEvent) bool { return n.ID == "note-b-contract" }),
		"swarm cancellation must auto-resolve fB's open contract note")
}

func TestPhase0C_Bus_RecordFileEditActivityBumpAndConcurrency(t *testing.T) {
	repoDir := initTestGitRepo(t)
	wsURI := "file://" + repoDir
	start := time.Now().UTC().Truncate(time.Second)
	h := newTestHarness(t, withStoppedPromptSupervisor(), withClock(start))

	f := initWSSwarm(h, "conv-p0c-act", "Activity Bump Swarm", "Bump LastActiveAt safely", wsURI)
	w1 := f.spawn("w1", RoleWorker, "")
	f.task("t_work", "Edit a.go", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"a.go"} })
	f.claim("t_work", "w1")

	beforeAct := f.state().Members["w1"].LastActiveAt
	h.advance(10 * time.Minute)
	expectedNow := h.now()

	_ = recFileEdit(t, h.mgr, repoDir, w1.ConversationID, "a.go")

	afterAct := f.state().Members["w1"].LastActiveAt
	wantTrue(t, !afterAct.Before(expectedNow) && afterAct.After(beforeAct),
		"expected LastActiveAt bumped to >= %v (was %v, got %v)", expectedNow, beforeAct, afterAct)
	wantTrue(t, !h.mgr.MemberLastActivityAt(f.id, "w1").Before(expectedNow),
		"expected atomic MemberLastActivityAt updated")
	wantTrue(t, !h.mgr.LastFileEditActivity(w1.ConversationID).Before(expectedNow),
		"expected atomic LastFileEditActivity updated")

	// Concurrent stress test across RecordFileEdit, BuildWorkspaceContextForHook, WorkspaceStatus, and ResolveSwarmWorkspaceNotes under -race.
	fPeer := initWSSwarm(h, "conv-p0c-act-peer", "Concurrent Peer", "Stress bus", wsURI)
	var wg sync.WaitGroup
	for g := range 6 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 12 {
				h.advance(time.Second)
				_, _ = h.mgr.RecordFileEdit(FileEditHookRequest{
					ConversationID: w1.ConversationID,
					WorkspacePaths: []string{repoDir},
					EditedPath:     filepath.Join(repoDir, fmt.Sprintf("conc_%d_%d.go", id, j%3)),
				})
				_ = h.mgr.BuildWorkspaceContextForHook(w1.ConversationID, "", []string{repoDir}, "PreInvocation", j+2)
				_, _ = h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WSKey: repoDir, IncludeDirty: boolPtr(false)})
				_ = h.mgr.ResolveSwarmWorkspaceNotes(fPeer.id, SwarmStatusActive)
			}
		}(g)
	}
	wg.Wait()
}

func TestCollab_Phase0C_ErgonomicsIntentsPromoteAndArtifactMiss(t *testing.T) {
	f := newCollabFix(t, false, 1)
	w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	v1 := f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })

	// 1. Board intent aliases: status->fyi, handoff->contract, question->request_reply, blocker->critique.
	for _, tc := range []struct {
		raw, wantIntent, wantChannel string
	}{
		{"status", BoardIntentFYI, ""},
		{"STATUS", BoardIntentFYI, ""},
		{"handoff", BoardIntentContract, DefaultChannelContracts},
		{"question", BoardIntentRequestReply, ""},
		{"blocker", BoardIntentCritique, ""},
	} {
		e := f.post(RoleCoordinator, fmt.Sprintf("@w1 intent=%s update", tc.raw), func(r *PostBoardRequest) {
			r.Intent = tc.raw
			r.TTLHops = intPtr(2)
		})
		wantEq(t, e.Intent, tc.wantIntent, "alias "+tc.raw)
		if tc.wantChannel != "" {
			wantEq(t, e.Channel, tc.wantChannel, "auto-channel "+tc.raw)
		}
	}
	_, badErr := NormalizeBoardIntent("not_an_intent")
	wantErr(t, badErr, "invalid board intent")

	// 2. promote_to_parent at depth==0 soft-warns instead of erroring and stores locally.
	bbRes, warnings, err := f.mgr.PutBlackboardEntryWithWarnings(f.h.ctx, PutBlackboardRequest{
		SwarmID:         f.id,
		CallerConvID:    f.coordConv,
		ID:              "root-soft-promote",
		Kind:            BlackboardKindContract,
		Domain:          "api",
		Title:           "Root contract with promote_to_parent=true",
		Body:            "Should store cleanly at depth=0 with soft-warn",
		PromoteToParent: true,
	})
	noErr(t, err, "PutBlackboardEntryWithWarnings depth=0")
	wantTrue(t, bbRes != nil && bbRes.ID == "root-soft-promote", "expected stored entry at depth=0: %+v", bbRes)
	wantTrue(t, len(warnings) == 1 && strings.Contains(warnings[0], "soft-warn") && strings.Contains(warnings[0], "depth=0"),
		"expected depth=0 soft-warn, got %v", warnings)

	// PutBlackboardEntry wrapper also succeeds cleanly without erroring at depth==0.
	bb2, err := f.mgr.PutBlackboardEntry(f.h.ctx, PutBlackboardRequest{
		SwarmID:         f.id,
		CallerConvID:    w1.ConversationID,
		ID:              "root-soft-promote-2",
		Kind:            BlackboardKindFinding,
		Domain:          "api",
		Title:           "Second root entry",
		Body:            "Stored locally",
		PromoteToParent: true,
	})
	noErr(t, err, "PutBlackboardEntry depth=0")
	wantTrue(t, bb2 != nil && bb2.ID == "root-soft-promote-2", "expected stored bb2")

	// 3. Enriched nex_artifact_read miss errors with task.Status, Gen, and available_slots.
	f.task("t_art_diag", "Artifact diagnostics", func(r *CreateTaskRequest) {
		r.Outputs = []string{"output", "diff"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_art_diag", "w1")

	// 3a) Active task with no reported artifacts yet -> includes status=active, gen=1, available_slots=[].
	_, _, missActiveErr := f.mgr.TaskArtifactDigestWithDiagnostic(f.id, "t_art_diag", "")
	wantErr(t, missActiveErr, "no reported artifact", "status=active", "gen=1", "available_slots=[]")

	// 3b) Missing task name -> structured diagnostic mentioning not_found.
	wantErr(t, f.mgr.TaskArtifactMissError(f.id, "no_such_task", ""), "no reported artifact", "not_found")

	// 3c) Reported task with populated slots queried for nonexistent slot -> includes status=reported, gen=1, available_slots=[diff output].
	f.report("w1", "t_art_diag", "Main report", func(r *ReportWorkRequest) {
		r.AdditionalSlots = map[string]string{"diff": "diff --git a/x b/x\n"}
	})
	dig, sl, okErr := f.mgr.TaskArtifactDigestWithDiagnostic(f.id, "t_art_diag", "output")
	noErr(t, okErr, "TaskArtifactDigestWithDiagnostic output")
	wantTrue(t, dig != "" && sl == "output", "dig=%q sl=%q", dig, sl)

	_, _, missSlotErr := f.mgr.TaskArtifactDigestWithDiagnostic(f.id, "t_art_diag", "nonexistent_slot")
	wantErr(t, missSlotErr, "no reported artifact", "status=reported", "gen=1", "available_slots=[diff output]")
	_ = v1
}
