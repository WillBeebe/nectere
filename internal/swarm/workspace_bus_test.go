package swarm

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/worktree"
)

func TestPathTrieSnapshotAndMatchPath(t *testing.T) {
	idx := newPathLeaseIndex()
	wsURI, wsPlain := "file:///tmp/nectere-ws-repo/", "/tmp/nectere-ws-repo"
	wantEq(t, normalizeSingleWorkspaceURI(wsURI), activeconv.NormalizeWorkspaceKey(wsPlain), "norm URI")

	c1, err := idx.TryAcquire([]string{wsURI}, pathLeaseRequest{
		RootSwarmID: "s1", SwarmID: "s1", TaskName: "t_dir", Assignee: "w1",
		OwnedPaths: []string{"internal/swarm"}, ReadPaths: []string{"internal/activeconv/workspace.go"},
	})
	wantTrue(t, err == nil && c1 == nil, "s1 acquire: %+v %v", c1, err)
	c2, err := idx.TryAcquire([]string{wsPlain}, pathLeaseRequest{
		RootSwarmID: "s2", SwarmID: "s2", TaskName: "t_leaf", Assignee: "w2", OwnedPaths: []string{"cmd/nectere-hook/main.go"},
	})
	wantTrue(t, err == nil && c2 == nil, "s2 acquire: %+v %v", c2, err)
	idx.DowngradeWriteToReviewPin("s2", "t_leaf")
	acq, conf, _, err := idx.ReclaimOrQueueWrite([]string{wsPlain}, pathLeaseRequest{
		RootSwarmID: "s3", SwarmID: "s3", TaskName: "t_wait", Assignee: "w3", OwnedPaths: []string{"internal/activeconv/workspace.go"},
	})
	wantTrue(t, err == nil && !acq && conf != nil, "pending writer: acq=%v conf=%+v err=%v", acq, conf, err)

	wantEq(t, len(idx.Snapshot([]string{wsPlain})), 4, "Snapshot len")
	m1 := idx.MatchPath(wsURI, "internal/swarm/workspace_bus.go")
	wantTrue(t, len(m1) == 1 && m1[0].SwarmID == "s1" && m1[0].TaskName == "t_dir" && m1[0].Mode == "write", "m1=%+v", m1)
	m2 := idx.MatchPath(wsPlain, "cmd")
	wantTrue(t, len(m2) == 1 && m2[0].SwarmID == "s2" && m2[0].ReviewPin, "m2=%+v", m2)
	m3 := idx.MatchPath(wsPlain, "internal/activeconv/workspace.go")
	wantEq(t, len(m3), 2, "m3 len")
	wantTrue(t, slices.ContainsFunc(m3, func(l ActivePathLease) bool { return l.Pending && l.SwarmID == "s3" && l.TaskName == "t_wait" }), "m3 pending=%+v", m3)
	wantEq(t, len(idx.MatchPath(wsPlain, "docs/README.md")), 0, "disjoint MatchPath")
}

func initWSSwarm(h *testHarness, conv, title, goal, wsURI string) *swarmFixture {
	h.t.Helper()
	return h.initSwarm(conv, title, goal, func(r *InitSwarmRequest) { r.WorkspaceURIs = []string{wsURI} })
}

func ownFileTask(f *swarmFixture, w, v, tn, path string) {
	f.t.Helper()
	f.spawnMixed(nil,
		SpawnMemberRequest{Name: w, Role: RoleWorker, Brief: "edit " + path},
		SpawnMemberRequest{Name: v, Role: RoleVerifier, Brief: "verify", StartParked: true},
	)
	f.task(tn, "Own "+path, func(r *CreateTaskRequest) { r.OwnedPaths = []string{path}; r.Witnesses = []string{v} })
	f.claim(tn, w, func(r *ClaimTaskRequest) { r.Witnesses = []string{v} })
}

func TestWorkspaceBusCrossRootConflictAndSiblingDiscovery(t *testing.T) {
	repoDir := initTestGitRepo(t)
	wsURI := "file://" + repoDir
	h := newTestHarness(t, withTiming(40*time.Millisecond, 10*time.Millisecond))

	fA := initWSSwarm(h, "conv-coord-a", "Alpha Refactor", "Refactor file_a.go", wsURI)
	fB := initWSSwarm(h, "conv-coord-b", "Beta Feature", "Add feature touching file_b.go", wsURI)
	marker, ok, err := activeconv.ReadWorkspaceMarker(h.dir, repoDir)
	wantTrue(t, err == nil && ok && marker.ActiveSwarms == 2, "marker ok=%v err=%v %+v", ok, err, marker)

	ownFileTask(fA, "w1", "v1", "t_a", "file_a.go")
	fB.spawnMixed(nil, SpawnMemberRequest{Name: "w2", Role: RoleWorker, Brief: "edit file_a"}, SpawnMemberRequest{Name: "v2", Role: RoleVerifier, Brief: "verify", StartParked: true})
	fB.task("t_b_conflict", "Conflict on file_a", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"file_a.go"}; r.Witnesses = []string{"v2"} })
	_, claimErr := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: fB.id, CallerConvID: fB.coordConv, TaskName: "t_b_conflict", Assignee: "w2", Witnesses: []string{"v2"}})
	wantErr(t, claimErr, fA.id, "Alpha Refactor", "t_a", "@w1", "nex_workspace", "lease_request")

	writeTestFile(t, filepath.Join(repoDir, "file_a.go"), "package demo\n// edited by A\n")
	writeTestFile(t, filepath.Join(repoDir, "file_b.go"), "package demo\n// edited by solo\n")
	writeTestFile(t, filepath.Join(repoDir, "untracked.txt"), "mystery\n")
	soloSess, err := h.mgr.WorkspaceClaim(WorkspaceClaimRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: "conv-solo-12345678", Label: "solo-helper", Paths: []string{"file_b.go"},
	})
	noErr(t, err, "WorkspaceClaim")

	status, err := h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WorkspaceURIs: []string{wsURI}, CallerConvID: fB.coordConv})
	noErr(t, err, "WorkspaceStatus")
	wantTrue(t, len(status.Swarms) == 2 && len(status.Solos) == 1 && status.RepoFingerprint != "", "status=%+v", status)
	dirtyMap := map[string]WorkspaceDirtyFile{}
	for _, df := range status.DirtyFiles {
		dirtyMap[df.Path] = df
	}
	wantTrue(t, dirtyMap["file_a.go"].Scope == "local_hard" && strings.Contains(strings.Join(dirtyMap["file_a.go"].Owners, ","), fA.id), "file_a=%+v", dirtyMap["file_a.go"])
	wantTrue(t, dirtyMap["file_b.go"].Scope == "local_soft" && strings.Contains(strings.Join(dirtyMap["file_b.go"].Owners, ","), soloSess.SessionID), "file_b=%+v", dirtyMap["file_b.go"])
	wantEq(t, dirtyMap["untracked.txt"].Scope, "unattributed", "untracked")

	allWS, err := h.mgr.ListActiveWorkspaces(h.ctx)
	noErr(t, err, "ListActiveWorkspaces")
	wantTrue(t, len(allWS) == 1 && allWS[0].WSKey == activeconv.NormalizeWorkspaceKey(repoDir), "allWS=%+v", allWS)
}

func recFileEdit(t *testing.T, mgr *Manager, repoDir, conv, rel string) *FileEditAdvisory {
	t.Helper()
	adv, err := mgr.RecordFileEdit(FileEditHookRequest{ConversationID: conv, WorkspacePaths: []string{repoDir}, EditedPath: filepath.Join(repoDir, rel)})
	noErr(t, err, "RecordFileEdit", rel)
	return adv
}

func TestWorkspaceBusRecordFileEditAdvisoryAndCooldown(t *testing.T) {
	repoDir := initTestGitRepo(t)
	wsURI := "file://" + repoDir
	h := newTestHarness(t)
	fA := initWSSwarm(h, "conv-coord-owner", "Owner Swarm", "Own file_a.go", wsURI)
	ownFileTask(fA, "w1", "v1", "t_a", "file_a.go")
	w1Conv := fA.conv("w1")
	recEdit := func(conv, rel string) *FileEditAdvisory { return recFileEdit(t, h.mgr, repoDir, conv, rel) }

	advOwn := recEdit(w1Conv, "file_a.go")
	wantTrue(t, advOwn != nil && advOwn.AdvisoryText == "" && !advOwn.OutsideOwnedPath && len(advOwn.Overlaps) == 0, "advOwn=%+v", advOwn)

	advOut := recEdit(w1Conv, "file_c.go")
	wantTrue(t, advOut != nil && advOut.OutsideOwnedPath && strings.Contains(advOut.AdvisoryText, "outside your leased owned_paths"), "advOut=%+v", advOut)

	advDisjoint := recEdit("conv-solo-root-1", "file_b.go")
	wantTrue(t, advDisjoint != nil && advDisjoint.AdvisoryText == "" && len(advDisjoint.Overlaps) == 0, "advDisjoint=%+v", advDisjoint)

	advSub, err := h.mgr.RecordFileEdit(FileEditHookRequest{ConversationID: "conv-solo-sub-1", RootConversationID: "conv-solo-root-1", WorkspacePaths: []string{repoDir}, EditedPath: filepath.Join(repoDir, "file_b.go")})
	noErr(t, err, "sub")
	wantTrue(t, advSub != nil && len(advSub.Overlaps) == 0, "advSub=%+v", advSub)

	advOv1 := recEdit("conv-solo-root-1", "file_a.go")
	wantTrue(t, advOv1 != nil && len(advOv1.Overlaps) == 1 && advOv1.NoticePosted, "advOv1=%+v", advOv1)
	wantContains(t, advOv1.AdvisoryText, "<nectere_workspace_advisory", "advisory tag")
	wantContains(t, advOv1.AdvisoryText, fA.id, "advisory swarm")

	advOv2 := recEdit("conv-solo-root-1", "file_a.go")
	wantTrue(t, advOv2 != nil && len(advOv2.Overlaps) == 1 && !advOv2.NoticePosted, "cooldown failed: %+v", advOv2)

	status, err := h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WorkspaceURIs: []string{wsURI}})
	noErr(t, err, "status")
	h.mgr.IngestRemoteWorkspaceAnnounce("peer1234567890abcdef", "pub-remote-1", RemoteWorkspaceAnnounce{
		HostLabel: "macbook-pro", RepoFingerprint: status.RepoFingerprint, Branch: "feat/remote",
		Sessions: []RemoteWorkspaceSession{{SessionID: "swm-remote-1", Kind: "swarm", Title: "Remote Swarm", Branch: "feat/remote", WritePaths: []string{"file_b.go"}, LeaseSeq: 1}},
	})
	advRem := recEdit("conv-solo-other-2", "file_b.go")
	wantTrue(t, slices.ContainsFunc(advRem.Overlaps, func(ov FileEditOverlap) bool {
		return ov.Scope == "remote_host" && ov.HostLabel == "macbook-pro" && ov.Branch == "feat/remote"
	}), "remote overlap: %+v", advRem.Overlaps)
}

func TestWorkspaceBusMessagesTTLHopsWakesAndCursors(t *testing.T) {
	repoDir := initTestGitRepo(t)
	wsURI := "file://" + repoDir
	h := newTestHarness(t, withTiming(30*time.Millisecond, 10*time.Millisecond))

	fA := initWSSwarm(h, "conv-coord-a", "Swarm A", "Goal A", wsURI)
	fB := initWSSwarm(h, "conv-coord-b", "Swarm B", "Goal B", wsURI)
	soloConv := "conv-solo-msg-01"
	soloSess, err := h.mgr.WorkspaceJoin(WorkspaceJoinRequest{WorkspaceURIs: []string{wsURI}, CallerConvID: soloConv, Label: "solo-dev", Paths: []string{"file_b.go"}})
	noErr(t, err, "join")

	ssCtx := h.mgr.BuildSessionStartContextWithWorkspace(soloConv, "", []string{repoDir})
	wantContains(t, ssCtx, "<nectere_workspace", "session start")
	wantContains(t, ssCtx, fA.id, "session start swarm")
	wantContains(t, ssCtx, "nex_workspace", "session start tool")
	wantEq(t, h.mgr.BuildPreInvocationDeltaWithWorkspace(soloConv, "", []string{repoDir}, 1), "", "empty unchanged delta")

	ev1, err := h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: fB.coordConv, SwarmID: fB.id, To: fA.id,
		Intent: "request_reply", ThreadID: "th-coord", Paths: []string{"file_a.go"}, Text: "Can we coordinate on file_a.go?",
	})
	noErr(t, err, "B->A")
	wantTrue(t, ev1.TTLHops == 2 && !ev1.Silent, "ev1=%+v", ev1)
	ev2, err := h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: fA.coordConv, SwarmID: fA.id, To: fB.id,
		Intent: "fyi", ThreadID: "th-coord", Text: "Ack hop 1",
	})
	noErr(t, err, "A->B")
	wantTrue(t, ev2.TTLHops == 1 && !ev2.Silent, "ev2=%+v", ev2)
	ev3, err := h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: fB.coordConv, SwarmID: fB.id, To: fA.id,
		Intent: "request_reply", ThreadID: "th-coord", Text: "Hop 0 should downgrade to silent",
	})
	noErr(t, err, "B->A hop0")
	wantTrue(t, ev3.TTLHops == 0 && ev3.Silent, "ev3=%+v", ev3)

	boardA, _, err := h.mgr.ReadBoard(fA.id, fA.coordConv, 0, "", "", "", 50)
	noErr(t, err, "ReadBoard A")
	wantTrue(t, slices.ContainsFunc(boardA, func(b BoardEntry) bool {
		return b.Kind == BoardKindSystem && b.Action == "workspace_peer_message" && b.Author == "peer:"+fB.id
	}), "boardA missing peer card: %+v", boardA)
	h.ls.waitSentContains(t, fA.coordConv, "Can we coordinate on file_a.go?", 2*time.Second)

	noErr(t, drop(h.mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: fA.coordConv, SwarmID: fA.id, To: soloSess.SessionID,
		Intent: "request_reply", Text: "Hey solo, please check file_b.go",
	})), "A->solo")
	h.ls.waitSentContains(t, soloConv, "Hey solo, please check file_b.go", 2*time.Second)
	blocked, reason := h.mgr.CheckStopGuard(soloConv)
	wantTrue(t, !blocked, "solo stop guard blocked: %q", reason)

	resFilt, err := h.mgr.WorkspaceRead(WorkspaceReadRequest{WorkspaceURIs: []string{wsURI}, CallerConvID: soloConv, Kind: WorkspaceEventMessage})
	noErr(t, err, "filtered")
	wantTrue(t, !resFilt.CursorAdvanced && len(resFilt.Events) > 0, "resFilt=%+v", resFilt)
	resUnfilt, err := h.mgr.WorkspaceRead(WorkspaceReadRequest{WorkspaceURIs: []string{wsURI}, CallerConvID: soloConv, UnreadOnly: true})
	noErr(t, err, "unfiltered")
	wantTrue(t, resUnfilt.CursorAdvanced && len(resUnfilt.Events) >= 4, "resUnfilt=%+v", resUnfilt)
	resAfter, err := h.mgr.WorkspaceRead(WorkspaceReadRequest{WorkspaceURIs: []string{wsURI}, CallerConvID: soloConv, UnreadOnly: true})
	noErr(t, err, "after")
	wantEq(t, len(resAfter.Events), 0, "unread after advance")
}

func TestWorkspaceBusRemoteIngestionCapsExpiryAndBlackboard(t *testing.T) {
	repoDir := initTestGitRepo(t)
	wsURI := "file://" + repoDir
	h := newTestHarness(t, withMesh(), withStoppedWatchdog(), withClock(time.Now().UTC()))

	fA := initWSSwarm(h, "conv-coord-a", "Swarm A", "Goal A", wsURI)
	fB := initWSSwarm(h, "conv-coord-b", "Swarm B", "Goal B", wsURI)
	stFP, err := h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WorkspaceURIs: []string{wsURI}})
	noErr(t, err, "status")
	repoFP := stFP.RepoFingerprint
	wantTrue(t, repoFP != "", "empty RepoFingerprint")

	announces := h.mgr.ExportLocalWorkspaceAnnounces()
	wantTrue(t, len(announces) == 1 && announces[0].RepoFingerprint == repoFP && len(announces[0].Sessions) == 2, "announces=%+v", announces)

	peerNum := "peer999999999999aaaa"
	wantTrue(t, h.mgr.IngestRemoteWorkspaceLeaseDelta(peerNum, "pub-999", RemoteWorkspaceLeaseDelta{
		HostLabel: "remote-host", RepoFingerprint: repoFP, SessionID: "swm-rem-1", LeaseSeq: 3, WritePaths: []string{"file_a.go"},
	}), "expected needFullSync=true")
	h.mgr.IngestRemoteWorkspaceLeaseDelta(peerNum, "pub-999", RemoteWorkspaceLeaseDelta{
		HostLabel: "remote-host", RepoFingerprint: repoFP, SessionID: "swm-rem-1", LeaseSeq: 2, WritePaths: []string{"stale.go"},
	})
	stStale, err := h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WorkspaceURIs: []string{wsURI}})
	noErr(t, err, "stale")
	wantTrue(t, len(stStale.Remotes) == 1 && slices.Equal(stStale.Remotes[0].WritePaths, []string{"file_a.go"}), "remotes=%+v", stStale.Remotes)

	hugePaths := make([]string, 200)
	for i := range hugePaths {
		hugePaths[i] = fmt.Sprintf("pkg/file_%03d.go", i)
	}
	h.mgr.IngestRemoteWorkspaceAnnounce(peerNum, "pub-999", RemoteWorkspaceAnnounce{
		HostLabel: "remote-host", RepoFingerprint: repoFP, Sessions: []RemoteWorkspaceSession{{SessionID: "swm-rem-cap", WritePaths: hugePaths, LeaseSeq: 1}},
	})
	stCap, err := h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WorkspaceURIs: []string{wsURI}})
	noErr(t, err, "cap")
	wantTrue(t, len(stCap.Remotes) == 1 && len(stCap.Remotes[0].WritePaths) == maxPathsPerRemoteSession, "cap=%+v", stCap.Remotes)

	noErr(t, drop(h.mgr.PutBlackboardEntry(h.ctx, PutBlackboardRequest{
		SwarmID: fA.id, CallerConvID: fA.coordConv, Kind: BlackboardKindContract, Domain: "api", Title: "Sibling API Contract", Body: "v1 schema",
	})), "PutBlackboardEntry")
	noErr(t, drop(h.mgr.WorkspaceNote(WorkspaceNoteRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: fA.coordConv, SwarmID: fA.id, Kind: "hazard", Title: "Shared Lock Hazard", Body: "Keep wb.mu leaf-locked",
	})), "WorkspaceNote")
	bbEv := WorkspaceEvent{RepoFingerprint: repoFP, Intent: "interface_reservation", Title: "Remote Interface Reservation", Body: "Reserved /api/v2", OriginMsgID: "orig-bb-1"}
	noErr(t, h.mgr.IngestRemoteWorkspaceBlackboard(peerNum, "pub-999", bbEv), "IngestRemoteWorkspaceBlackboard")
	_ = h.mgr.IngestRemoteWorkspaceBlackboard(peerNum, "pub-999", bbEv)

	localBB, err := h.mgr.QueryBlackboard(QueryBlackboardRequest{SwarmID: fB.id})
	noErr(t, err, "local bb")
	wantEq(t, len(localBB), 0, "local bb")
	peerBB, err := h.mgr.QueryBlackboard(QueryBlackboardRequest{SwarmID: fB.id, IncludeWorkspacePeers: true})
	noErr(t, err, "peer bb")
	wantEq(t, len(peerBB), 3, "peer bb")

	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				_, _ = h.mgr.QueryBlackboard(QueryBlackboardRequest{SwarmID: fB.id, IncludeWorkspacePeers: true})
				_, _ = h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WorkspaceURIs: []string{wsURI}, IncludeDirty: boolPtr(false)})
				_, _ = h.mgr.RecordFileEdit(FileEditHookRequest{ConversationID: fmt.Sprintf("conv-race-%d", idx), WorkspacePaths: []string{repoDir}, EditedPath: filepath.Join(repoDir, "file_b.go")})
			}
		}(i)
	}
	wg.Wait()

	fA.finish(SwarmStatusCompleted, false)
	fB.finish(SwarmStatusCompleted, false)
	h.advance(20 * time.Minute)
	h.mgr.reapWorkspaceBus(h.now())
	_, ok, err := activeconv.ReadWorkspaceMarker(h.dir, repoDir)
	wantTrue(t, err == nil && !ok, "expected marker removed, ok=%v err=%v", ok, err)
}

func TestWorkspaceBusScopedWorktreeSpawnAndDisjointMerge(t *testing.T) {
	repoDir := initTestGitRepo(t)
	wsURI := "file://" + repoDir
	h := newTestHarness(t)
	f := initWSSwarm(h, "conv-coord-wt", "Worktree Swarm", "Scoped snapshot and disjoint merge", wsURI)

	noErr(t, drop(h.mgr.WorkspaceClaim(WorkspaceClaimRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: "conv-solo-peer-wt", Label: "peer-solo", Paths: []string{"file_a.go"},
	})), "WorkspaceClaim")
	writeTestFile(t, filepath.Join(repoDir, "file_a.go"), "package demo\n// peer dirty a\n")
	writeTestFile(t, filepath.Join(repoDir, "file_b.go"), "package demo\n// scoped dirty b\n")

	mem := f.spawn("wt1", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.Workspace = WorkspaceWorktree
		r.ScopedPaths = []string{"file_b.go"}
		r.IncludeDirtyPaths = true
		r.StartParked = true
	})
	wantTrue(t, mem.Worktree != nil, "expected non-nil Worktree")
	wtB, err := os.ReadFile(filepath.Join(mem.Worktree.Path, "file_b.go"))
	noErr(t, err, "wtB")
	wantContains(t, string(wtB), "scoped dirty b", "wtB")
	wtA, err := os.ReadFile(filepath.Join(mem.Worktree.Path, "file_a.go"))
	noErr(t, err, "wtA")
	wantTrue(t, !strings.Contains(string(wtA), "peer dirty a"), "peer dirty leaked")

	commitWT := func(rel, body, msg string) {
		writeTestFile(t, filepath.Join(mem.Worktree.Path, rel), body)
		gitRun(t, mem.Worktree.Path, "add", rel)
		gitRun(t, mem.Worktree.Path, "commit", "-m", msg)
	}
	commitWT("file_c.go", "package demo\n// from wt1\n", "update file_c")
	merged, err := h.mgr.MergeChildWorktreeWithOptions(h.ctx, f.id, f.coordConv, "wt1", "", worktree.MergeOptions{AllowDisjointDirty: true})
	noErr(t, err, "disjoint merge")
	wantTrue(t, merged != nil && merged.MergedCommit != "", "merged=%+v", merged)
	parentA, err := os.ReadFile(filepath.Join(repoDir, "file_a.go"))
	noErr(t, err, "parentA")
	wantContains(t, string(parentA), "peer dirty a", "parentA clobbered")

	commitWT("file_a.go", "package demo\n// wt1 overlap a\n", "overlap file_a")
	_, overlapErr := h.mgr.MergeChildWorktreeWithOptions(h.ctx, f.id, f.coordConv, "wt1", "", worktree.MergeOptions{AllowDisjointDirty: true})
	var dirtyOverlap *worktree.DirtyOverlapError
	wantTrue(t, errors.Is(overlapErr, worktree.ErrDirtyBase) && errors.As(overlapErr, &dirtyOverlap), "err=%v", overlapErr)
	wantErr(t, overlapErr, "peer-solo", "nex_workspace")

	noErr(t, drop(h.mgr.RecordFileEdit(FileEditHookRequest{ConversationID: mem.ConversationID, WorkspacePaths: []string{mem.Worktree.Path}, EditedPath: filepath.Join(mem.Worktree.Path, "file_b.go")})), "wt edit")
	advMain := recFileEdit(t, h.mgr, repoDir, "conv-main-editor", "file_b.go")
	wantTrue(t, slices.ContainsFunc(advMain.Overlaps, func(ov FileEditOverlap) bool {
		return ov.Scope == "isolated_worktree" && ov.Branch == mem.Worktree.Branch
	}), "isolated_worktree overlap missing: %+v", advMain.Overlaps)
}

func TestWorkspaceBusJSONLPersistenceAndHashChain(t *testing.T) {
	repoDir := initTestGitRepo(t)
	wsURI := "file://" + repoDir
	h := newTestHarness(t)
	ev1, err := h.mgr.WorkspaceNote(WorkspaceNoteRequest{WorkspaceURIs: []string{wsURI}, CallerConvID: "conv-persist-1", Kind: "contract", Title: "Contract 1", Body: "body 1"})
	noErr(t, err, "note 1")
	ev2, err := h.mgr.WorkspaceMessage(WorkspaceMessageRequest{WorkspaceURIs: []string{wsURI}, CallerConvID: "conv-persist-1", To: "all", Intent: "fyi", Text: "msg 2"})
	noErr(t, err, "msg 2")
	wantTrue(t, ev2.PrevSHA256 == ev1.EntrySHA256 && ev2.EntrySHA256 != "", "broken hash chain")

	mgr2 := h.reopen()
	readRes, err := mgr2.WorkspaceRead(WorkspaceReadRequest{WorkspaceURIs: []string{wsURI}})
	noErr(t, err, "read")
	wantTrue(t, len(readRes.Events) == 2 && readRes.HeadSeq == 2, "readRes=%+v", readRes)
	ev3, err := mgr2.WorkspaceMessage(WorkspaceMessageRequest{WorkspaceURIs: []string{wsURI}, CallerConvID: "conv-persist-2", To: "all", Intent: "fyi", Text: "msg 3"})
	noErr(t, err, "msg 3")
	wantTrue(t, ev3.Seq == 3 && ev3.PrevSHA256 == ev2.EntrySHA256, "ev3=%+v", ev3)
}

func TestWorkspaceBusRecordFileEditBroadcastUsesSessionID(t *testing.T) {
	repoDir := initTestGitRepo(t)
	wsURI := "file://" + repoDir
	h := newTestHarness(t, withMesh())

	waitDelta := func(msg, badSess, sessID, kind, title, path string) {
		waitFor(t, 2*time.Second, msg, func() bool {
			h.mesh.mu.Lock()
			defer h.mesh.mu.Unlock()
			for _, d := range h.mesh.deltas {
				wantTrue(t, d.SessionID != badSess, "delta keyed by %q: %+v", badSess, d)
				if d.SessionID == sessID && !d.Removed && d.Kind == kind && d.Title == title && slices.Equal(d.SoftPaths, []string{path}) {
					return true
				}
			}
			return false
		})
	}
	solo, err := h.mgr.WorkspaceJoin(WorkspaceJoinRequest{WorkspaceURIs: []string{wsURI}, CallerConvID: "conv-labeled-solo-99", Label: "human-friendly-label"})
	noErr(t, err, "join")
	recFileEdit(t, h.mgr, repoDir, "conv-labeled-solo-99", "file_b.go")
	waitDelta("labeled solo soft-claim lease delta", "human-friendly-label", solo.SessionID, "solo", "human-friendly-label", "file_b.go")

	f := initWSSwarm(h, "conv-coord-bcast", "Worker Swarm", "Test out-of-lease broadcast", wsURI)
	ownFileTask(f, "w1", "v1", "t_a", "file_a.go")
	w1Conv := f.conv("w1")

	adv := recFileEdit(t, h.mgr, repoDir, w1Conv, "file_b.go")
	wantTrue(t, adv != nil && adv.OutsideOwnedPath && adv.NoticePosted, "adv=%+v", adv)
	wantLabel, wantSessPrefix := f.id+"/w1", "conv:"+shortStr(w1Conv, 8)
	waitDelta("out-of-lease worker soft-claim lease delta", wantLabel, wantSessPrefix, "solo", wantLabel, "file_b.go")

	readRes, err := h.mgr.WorkspaceRead(WorkspaceReadRequest{WorkspaceURIs: []string{wsURI}, Kind: WorkspaceEventOverlapNotice})
	noErr(t, err, "overlap read")
	wantTrue(t, len(readRes.Events) > 0, "expected overlap_notice")
	lastEv := readRes.Events[len(readRes.Events)-1]
	wantTrue(t, lastEv.FromSession == wantSessPrefix && lastEv.FromLabel == wantLabel, "FromSession=%q FromLabel=%q", lastEv.FromSession, lastEv.FromLabel)
}

func TestWorkspaceBusRemoteMessageIsolationAndSpoofBinding(t *testing.T) {
	repoA, repoB := initTestGitRepo(t), initTestGitRepo(t)
	writeTestFile(t, filepath.Join(repoB, "unique_b.txt"), "repo-b\n")
	gitRun(t, repoB, "add", "unique_b.txt")
	gitRun(t, repoB, "commit", "--amend", "--no-edit")

	h := newTestHarness(t)
	fA := initWSSwarm(h, "conv-a", "RepoA Swarm", "A", "file://"+repoA)
	fA.spawn("wt1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceWorktree; r.StartParked = true })
	fB := initWSSwarm(h, "conv-b", "RepoB Swarm", "B", "file://"+repoB)
	stA, err := h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WSKey: repoA})
	noErr(t, err, "stA")
	stB, err := h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WSKey: repoB})
	noErr(t, err, "stB")
	wantTrue(t, stA.RepoFingerprint != "" && stB.RepoFingerprint != "" && stA.RepoFingerprint != stB.RepoFingerprint, "fps: %q vs %q", stA.RepoFingerprint, stB.RepoFingerprint)

	authPeer := "peerauth1234567890"
	noErr(t, h.mgr.IngestRemoteWorkspaceMessage(authPeer, "pub-auth", WorkspaceEvent{
		RepoFingerprint: stA.RepoFingerprint, FromSession: "peer:victim999999:swm-spoof", ToSession: fB.id, Intent: "fyi", Body: "cross-repo probe", OriginMsgID: "msg-cross-repo-1",
	}), "cross-repo")
	boardB, _, _ := h.mgr.ReadBoard(fB.id, "conv-b", 0, "", "", "", 50)
	wantTrue(t, !slices.ContainsFunc(boardB, func(b BoardEntry) bool { return b.Action == "workspace_peer_message" }), "crossed repo boundary")

	noErr(t, h.mgr.IngestRemoteWorkspaceMessage(authPeer, "pub-auth", WorkspaceEvent{
		RepoFingerprint: stA.RepoFingerprint, FromSession: "peer:victim999999:swm-spoof", ToSession: "all", Intent: "fyi", Body: "dedup and prefix check", OriginMsgID: "msg-dedup-1",
	}), "repoA")
	boardA, _, _ := h.mgr.ReadBoard(fA.id, "conv-a", 0, "", "", "", 50)
	wantAuthor := "peer:peer:" + shortStr(authPeer, 12) + ":peer:victim999999:swm-spoof"
	count := 0
	for _, b := range boardA {
		if b.Action == "workspace_peer_message" {
			count++
			wantEq(t, b.Author, wantAuthor, "spoof bound author")
		}
	}
	wantEq(t, count, 1, "dedup across worktree")
}

func TestWorkspaceBusVersionMonotonicAcrossRestart(t *testing.T) {
	repoDir := initTestGitRepo(t)
	wsURI, soloConv := "file://"+repoDir, "conv-solo-restart"
	h := newTestHarness(t)
	h.initSwarm("conv-a", "Swarm Pre-Restart", "A", func(r *InitSwarmRequest) { r.WorkspaceURIs = []string{wsURI} })
	for i := 0; i < 40; i++ {
		noErr(t, drop(h.mgr.WorkspaceClaim(WorkspaceClaimRequest{WSKey: repoDir, CallerConvID: "conv-churn", Paths: []string{"file_b.go"}})), "claim")
	}
	wantTrue(t, h.mgr.BuildPreInvocationDeltaWithWorkspace(soloConv, "", []string{repoDir}, 0) != "", "initial delta")
	seenBefore, ok, err := activeconv.ReadWorkspaceSeen(h.dir, soloConv)
	wantTrue(t, err == nil && ok, "seenBefore ok=%v err=%v", ok, err)
	prevVer := seenBefore.Versions[activeconv.NormalizeWorkspaceKey(repoDir)]
	wantTrue(t, prevVer > 0, "prevVer=0")

	mgr2 := h.reopen()
	fB := h.initSwarm("conv-b", "Swarm Post-Restart", "B", func(r *InitSwarmRequest) { r.WorkspaceURIs = []string{wsURI} })
	marker, ok, err := activeconv.ReadWorkspaceMarker(h.dir, repoDir)
	wantTrue(t, err == nil && ok && marker.Version > prevVer, "marker=%+v prev=%d err=%v", marker, prevVer, err)
	wantContains(t, mgr2.BuildPreInvocationDeltaWithWorkspace(soloConv, "", []string{repoDir}, 1), fB.id, "post-restart delta")
}

func TestWorkspaceBusIdenticalRemoteAnnounceNoVersionBump(t *testing.T) {
	repoDir := initTestGitRepo(t)
	h := newTestHarness(t, withStoppedWatchdog(), withClock(time.Now().UTC()))
	h.initSwarm("conv-local", "Local Swarm", "Local", func(r *InitSwarmRequest) { r.WorkspaceURIs = []string{"file://" + repoDir} })
	status := func() *WorkspaceStatusReport {
		st, err := h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WSKey: repoDir, IncludeDirty: boolPtr(false)})
		noErr(t, err, "status")
		return st
	}
	st0 := status()
	peerNum := "peerrefresh1234567890"
	sendAnn := func(seq uint64, paths ...string) {
		h.mgr.IngestRemoteWorkspaceAnnounce(peerNum, "pub-r", RemoteWorkspaceAnnounce{
			HostLabel: "laptop", RepoFingerprint: st0.RepoFingerprint, Branch: "main", HeadSHA: "abc123",
			Sessions: func() []RemoteWorkspaceSession {
				if len(paths) == 0 {
					return nil
				}
				return []RemoteWorkspaceSession{{SessionID: "swm-r1", Kind: "swarm", Title: "Remote", Branch: "main", HeadSHA: "abc123", WritePaths: paths, LeaseSeq: seq}}
			}(),
		})
	}
	sendAnn(0)
	wantEq(t, status().Version, st0.Version, "empty announce version")
	sendAnn(1, "file_b.go", "file_a.go")
	st1 := status()
	wantTrue(t, st1.Version > st0.Version && len(st1.Remotes) == 1, "st1=%+v", st1)
	h.advance(30 * time.Second)
	sendAnn(1, "file_a.go", "file_b.go")
	st2 := status()
	wantTrue(t, st2.Version == st1.Version && st2.Remotes[0].ExpiresAt.After(st1.Remotes[0].ExpiresAt), "st2=%+v", st2)
	sendAnn(2, "file_c.go")
	wantTrue(t, status().Version > st2.Version, "changed remote must bump")

	a1, a2 := h.mgr.ExportLocalWorkspaceAnnounces(), h.mgr.ExportLocalWorkspaceAnnounces()
	wantTrue(t, len(a1) == 1 && len(a2) == 1 && a1[0].Sessions[0].LeaseSeq == a2[0].Sessions[0].LeaseSeq, "LeaseSeq mutated")
}

func TestWorkspaceBusRemoteWakeRateLimitKeyedByHost(t *testing.T) {
	repoDir := initTestGitRepo(t)
	h := newTestHarness(t, withStoppedWatchdog(), withClock(time.Now().UTC()))
	h.mgr.waker.SetDebounce(5 * time.Millisecond)
	const wakeCap = 3
	h.mgr.SetPeerWakeRateLimitForTests(wakeCap, time.Minute)
	h.initSwarm("conv-coord-rl", "Target Swarm", "Guard wakes", func(r *InitSwarmRequest) { r.WorkspaceURIs = []string{"file://" + repoDir} })
	soloConv := "conv-solo-rl"
	noErr(t, drop(h.mgr.WorkspaceJoin(WorkspaceJoinRequest{WSKey: repoDir, CallerConvID: soloConv, Label: "solo-rl"})), "join")
	stFP, err := h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WSKey: repoDir, IncludeDirty: boolPtr(false)})
	noErr(t, err, "status")
	fp := stFP.RepoFingerprint

	for i := 0; i < 20; i++ {
		noErr(t, h.mgr.IngestRemoteWorkspaceMessage("peerflood1234567890ab", "pub-flood", WorkspaceEvent{
			RepoFingerprint: fp, Kind: workspaceEventCompactionBoundary, FromSession: fmt.Sprintf("rotating-sess-%02d", i),
			ToSession: "all", Intent: "request_reply", ThreadID: fmt.Sprintf("rotating-thread-%02d", i), TTLHops: 2,
			Body: fmt.Sprintf("flood message %d", i), OriginMsgID: fmt.Sprintf("flood-orig-%02d", i),
		}), "flood")
		if i < 5 {
			time.Sleep(15 * time.Millisecond)
		}
	}
	time.Sleep(40 * time.Millisecond)
	wantTrue(t, len(h.ls.sentFor("conv-coord-rl")) >= 1 && len(h.ls.sentFor("conv-coord-rl")) <= wakeCap, "swarm wakes")
	wantTrue(t, len(h.ls.sentFor(soloConv)) >= 1 && len(h.ls.sentFor(soloConv)) <= wakeCap, "solo wakes")

	res, err := h.mgr.WorkspaceRead(WorkspaceReadRequest{WSKey: repoDir, Limit: 50})
	noErr(t, err, "read")
	wantTrue(t, len(res.Events) == 20 && res.Events[0].Kind == WorkspaceEventMessage, "coerced events: %+v", res.Events)

	normKey := activeconv.NormalizeWorkspaceKey(repoDir)
	h.mgr.wsBus.mu.Lock()
	bucketsBefore := len(h.mgr.wsBus.rooms[normKey].soloWakeLog)
	h.mgr.wsBus.mu.Unlock()
	wantEq(t, bucketsBefore, 1, "soloWakeLog bucketsBefore")
	h.advance(2 * time.Minute)
	h.mgr.reapWorkspaceBus(h.now())
	h.mgr.wsBus.mu.Lock()
	bucketsAfter := len(h.mgr.wsBus.rooms[normKey].soloWakeLog)
	h.mgr.wsBus.mu.Unlock()
	wantEq(t, bucketsAfter, 0, "soloWakeLog bucketsAfter")
}

func TestWorkspaceBusLastTouchedDirtyAttribution(t *testing.T) {
	repoDir := initTestGitRepo(t)
	wsURI, normKey := "file://"+repoDir, activeconv.NormalizeWorkspaceKey(repoDir)
	h := newTestHarness(t, withStoppedWatchdog(), withClock(time.Now().UTC().Truncate(time.Second)))
	f := h.initSwarm("conv-coord-touch", "Touch Swarm", "Track settled touches", func(r *InitSwarmRequest) { r.WorkspaceURIs = []string{wsURI} })
	ownFileTask(f, "w1", "v1", "t_a", "file_a.go")
	writeTestFile(t, filepath.Join(repoDir, "file_a.go"), "package demo\n// by w1\n")
	recFileEdit(t, h.mgr, repoDir, f.conv("w1"), "file_a.go")

	noErr(t, drop(h.mgr.WorkspaceJoin(WorkspaceJoinRequest{WSKey: repoDir, CallerConvID: "conv-solo-release", Label: "solo-one", Paths: []string{"file_b.go"}})), "join solo1")
	writeTestFile(t, filepath.Join(repoDir, "file_b.go"), "package demo\n// by solo1\n")
	noErr(t, drop(h.mgr.WorkspaceRelease(WorkspaceReleaseRequest{WSKey: repoDir, CallerConvID: "conv-solo-release", Paths: []string{"file_b.go"}})), "release solo1")
	noErr(t, drop(h.mgr.WorkspaceJoin(WorkspaceJoinRequest{WSKey: repoDir, CallerConvID: "conv-solo-expire", Label: "solo-two", Paths: []string{"file_c.go"}})), "join solo2")
	writeTestFile(t, filepath.Join(repoDir, "file_c.go"), "package demo\n// by solo2\n")
	writeTestFile(t, filepath.Join(repoDir, "never_touched.txt"), "raw\n")

	h.mgr.pathIndex.ReleaseTask(f.id, "t_a")
	h.advance(16 * time.Minute)
	h.mgr.reapWorkspaceBus(h.now())

	dirtyByPath := func() map[string]WorkspaceDirtyFile {
		rep, err := h.mgr.WorkspaceStatus(h.ctx, WorkspaceStatusRequest{WSKey: repoDir})
		noErr(t, err, "WorkspaceStatus")
		out := make(map[string]WorkspaceDirtyFile, len(rep.DirtyFiles))
		for _, df := range rep.DirtyFiles {
			out[df.Path] = df
		}
		return out
	}

	got := dirtyByPath()
	wantOwnerA := f.id + "/@w1"
	wantTrue(t, got["file_a.go"].Scope == "last_touched" && slices.Equal(got["file_a.go"].Owners, []string{wantOwnerA}) && got["file_a.go"].LastTouchedAt != nil, "file_a=%+v", got["file_a.go"])
	wantTrue(t, got["file_b.go"].Scope == "last_touched" && len(got["file_b.go"].Owners) == 1 && strings.Contains(got["file_b.go"].Owners[0], "solo-one") && got["file_b.go"].LastTouchedAt != nil, "file_b=%+v", got["file_b.go"])
	wantTrue(t, got["file_c.go"].Scope == "last_touched" && len(got["file_c.go"].Owners) == 1 && strings.Contains(got["file_c.go"].Owners[0], "solo-two") && got["file_c.go"].LastTouchedAt != nil, "file_c=%+v", got["file_c.go"])
	wantTrue(t, got["never_touched.txt"].Scope == "unattributed" && slices.Equal(got["never_touched.txt"].Owners, []string{"unattributed"}), "never=%+v", got["never_touched.txt"])

	h.mgr.wsBus.mu.Lock()
	clear(h.mgr.wsBus.rooms[normKey].recentTouches)
	h.mgr.wsBus.mu.Unlock()
	gotAfter := dirtyByPath()
	wantTrue(t, gotAfter["file_a.go"].Scope == "last_touched" && slices.Equal(gotAfter["file_a.go"].Owners, []string{wantOwnerA}), "retroactive=%+v", gotAfter["file_a.go"])

	noErr(t, drop(h.mgr.WorkspaceClaim(WorkspaceClaimRequest{WSKey: repoDir, CallerConvID: "conv-active-override", Paths: []string{"file_a.go"}})), "override")
	wantEq(t, dirtyByPath()["file_a.go"].Scope, "local_soft", "active override")

	h.advance(defaultRecentTouchTTL + time.Minute)
	h.mgr.reapWorkspaceBus(h.now())
	gotExp := dirtyByPath()
	for _, p := range []string{"file_a.go", "file_b.go", "file_c.go"} {
		wantEq(t, gotExp[p].Scope, "unattributed", "expired "+p)
	}
}
