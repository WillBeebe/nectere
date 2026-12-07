package swarm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/worktree"
)

func initWorkspaceTestRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(dir, "file_a.go"), []byte("package demo\n// a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "file_b.go"), []byte("package demo\n// b\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "file_c.go"), []byte("package demo\n// c\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", ".")
	runGit("commit", "-m", "init")
	return dir
}

type fakeWorkspaceMeshDispatcher struct {
	mu          sync.Mutex
	announces   []RemoteWorkspaceAnnounce
	deltas      []RemoteWorkspaceLeaseDelta
	messages    []WorkspaceEvent
	blackboards []WorkspaceEvent
}

func (f *fakeWorkspaceMeshDispatcher) BroadcastWorkspaceAnnounce(_ context.Context, a RemoteWorkspaceAnnounce) error {
	f.mu.Lock()
	f.announces = append(f.announces, a)
	f.mu.Unlock()
	return nil
}

func (f *fakeWorkspaceMeshDispatcher) BroadcastWorkspaceLeaseDelta(_ context.Context, d RemoteWorkspaceLeaseDelta) error {
	f.mu.Lock()
	f.deltas = append(f.deltas, d)
	f.mu.Unlock()
	return nil
}

func (f *fakeWorkspaceMeshDispatcher) SendWorkspaceMessage(_ context.Context, _ string, ev WorkspaceEvent) error {
	f.mu.Lock()
	f.messages = append(f.messages, ev)
	f.mu.Unlock()
	return nil
}

func (f *fakeWorkspaceMeshDispatcher) BroadcastWorkspaceBlackboard(_ context.Context, ev WorkspaceEvent) error {
	f.mu.Lock()
	f.blackboards = append(f.blackboards, ev)
	f.mu.Unlock()
	return nil
}

func TestPathTrieSnapshotAndMatchPath(t *testing.T) {
	idx := newPathLeaseIndex()
	wsURI := "file:///tmp/nectere-ws-repo/"
	wsPlain := "/tmp/nectere-ws-repo"

	if normalizeSingleWorkspaceURI(wsURI) != activeconv.NormalizeWorkspaceKey(wsPlain) {
		t.Fatalf("normalizeSingleWorkspaceURI mismatch: %q vs %q", normalizeSingleWorkspaceURI(wsURI), activeconv.NormalizeWorkspaceKey(wsPlain))
	}

	if c, err := idx.TryAcquire([]string{wsURI}, pathLeaseRequest{
		RootSwarmID: "s1", SwarmID: "s1", TaskName: "t_dir", Assignee: "w1",
		OwnedPaths: []string{"internal/swarm"},
		ReadPaths:  []string{"internal/activeconv/workspace.go"},
	}); err != nil || c != nil {
		t.Fatalf("TryAcquire s1: conflict=%+v err=%v", c, err)
	}
	if c, err := idx.TryAcquire([]string{wsPlain}, pathLeaseRequest{
		RootSwarmID: "s2", SwarmID: "s2", TaskName: "t_leaf", Assignee: "w2",
		OwnedPaths: []string{"cmd/nectere-hook/main.go"},
	}); err != nil || c != nil {
		t.Fatalf("TryAcquire s2: conflict=%+v err=%v", c, err)
	}
	// Downgrade s2/t_leaf to review_pin and add pending writer on internal/activeconv/workspace.go.
	idx.DowngradeWriteToReviewPin("s2", "t_leaf")
	acquired, conflict, _, err := idx.ReclaimOrQueueWrite([]string{wsPlain}, pathLeaseRequest{
		RootSwarmID: "s3", SwarmID: "s3", TaskName: "t_wait", Assignee: "w3",
		OwnedPaths: []string{"internal/activeconv/workspace.go"},
	})
	if err != nil || acquired || conflict == nil {
		t.Fatalf("expected pending writer queued, got acquired=%v conflict=%+v err=%v", acquired, conflict, err)
	}

	snap := idx.Snapshot([]string{wsPlain})
	if len(snap) != 4 {
		t.Fatalf("expected 4 active leases in Snapshot, got %d: %+v", len(snap), snap)
	}

	// Ancestor match: querying file inside leased dir "internal/swarm".
	m1 := idx.MatchPath(wsURI, "internal/swarm/workspace_bus.go")
	if len(m1) != 1 || m1[0].SwarmID != "s1" || m1[0].TaskName != "t_dir" || m1[0].Mode != "write" {
		t.Fatalf("MatchPath ancestor mismatch: %+v", m1)
	}

	// Subtree match: querying parent dir "cmd" should find review_pin on "cmd/nectere-hook/main.go".
	m2 := idx.MatchPath(wsPlain, "cmd")
	if len(m2) != 1 || m2[0].SwarmID != "s2" || !m2[0].ReviewPin {
		t.Fatalf("MatchPath subtree review_pin mismatch: %+v", m2)
	}

	// Reader + pendingWriter match on exact path.
	m3 := idx.MatchPath(wsPlain, "internal/activeconv/workspace.go")
	if len(m3) != 2 {
		t.Fatalf("expected reader + pending writer on workspace.go, got %+v", m3)
	}
	foundPending := false
	for _, l := range m3 {
		if l.Pending && l.SwarmID == "s3" && l.TaskName == "t_wait" {
			foundPending = true
		}
	}
	if !foundPending {
		t.Fatalf("expected pending writer s3/t_wait in MatchPath, got %+v", m3)
	}

	// Disjoint path returns empty.
	if m4 := idx.MatchPath(wsPlain, "docs/README.md"); len(m4) != 0 {
		t.Fatalf("expected 0 matches for disjoint path, got %+v", m4)
	}
}

func TestWorkspaceBusCrossRootConflictAndSiblingDiscovery(t *testing.T) {
	ctx := context.Background()
	repoDir := initWorkspaceTestRepo(t)
	wsURI := "file://" + repoDir

	ls := newFakeSwarmLS()
	dataDir := t.TempDir()
	mgr, err := NewManager(ls, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(40*time.Millisecond, 10*time.Millisecond)

	// Init Swarm A and Swarm B in the same repo.
	snapA, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Alpha Refactor",
		GoalPurpose:       "Refactor file_a.go",
		CoordinatorConvID: "conv-coord-a",
		WorkspaceURIs:     []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	snapB, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Beta Feature",
		GoalPurpose:       "Add feature touching file_b.go",
		CoordinatorConvID: "conv-coord-b",
		WorkspaceURIs:     []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm B: %v", err)
	}

	// Verify active_workspaces marker exists on disk.
	marker, ok, err := activeconv.ReadWorkspaceMarker(dataDir, repoDir)
	if err != nil || !ok || marker.ActiveSwarms != 2 {
		t.Fatalf("expected marker with ActiveSwarms=2, got ok=%v err=%v marker=%+v", ok, err, marker)
	}

	// Spawn worker + verifier in Swarm A and claim file_a.go.
	_, err = mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
		SwarmID:      snapA.SwarmID,
		CallerConvID: "conv-coord-a",
		Members: []SpawnMemberRequest{
			{Name: "w1", Role: RoleWorker, Brief: "edit file_a"},
			{Name: "v1", Role: RoleVerifier, Brief: "verify", StartParked: true},
		},
	})
	if err != nil {
		t.Fatalf("SpawnMembersMixed A: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: "conv-coord-a",
		Name: "t_a", Purpose: "Edit file_a", OwnedPaths: []string{"file_a.go"}, Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("CreateTask A: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: "conv-coord-a", TaskName: "t_a", Assignee: "w1", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("ClaimTask A: %v", err)
	}

	// Swarm B tries to claim file_a.go -> must fail naming Swarm A's SwarmID, title, task, @w1, and nex_workspace hint.
	_, err = mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
		SwarmID:      snapB.SwarmID,
		CallerConvID: "conv-coord-b",
		Members: []SpawnMemberRequest{
			{Name: "w2", Role: RoleWorker, Brief: "edit file_a"},
			{Name: "v2", Role: RoleVerifier, Brief: "verify", StartParked: true},
		},
	})
	if err != nil {
		t.Fatalf("SpawnMembersMixed B: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapB.SwarmID, CallerConvID: "conv-coord-b",
		Name: "t_b_conflict", Purpose: "Conflict on file_a", OwnedPaths: []string{"file_a.go"}, Witnesses: []string{"v2"},
	}); err != nil {
		t.Fatalf("CreateTask B: %v", err)
	}
	_, claimErr := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snapB.SwarmID, CallerConvID: "conv-coord-b", TaskName: "t_b_conflict", Assignee: "w2", Witnesses: []string{"v2"},
	})
	if claimErr == nil {
		t.Fatal("expected cross-swarm owned_paths conflict")
	}
	for _, want := range []string{snapA.SwarmID, "Alpha Refactor", "t_a", "@w1", "nex_workspace", "lease_request"} {
		if !strings.Contains(claimErr.Error(), want) {
			t.Fatalf("expected conflict error to contain %q, got: %v", want, claimErr)
		}
	}

	// Dirty files on disk: file_a.go (Swarm A), file_b.go (solo claim), untracked.txt (unattributed).
	if err := os.WriteFile(filepath.Join(repoDir, "file_a.go"), []byte("package demo\n// edited by A\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "file_b.go"), []byte("package demo\n// edited by solo\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "untracked.txt"), []byte("mystery\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	soloSess, err := mgr.WorkspaceClaim(WorkspaceClaimRequest{
		WorkspaceURIs: []string{wsURI},
		CallerConvID:  "conv-solo-12345678",
		Label:         "solo-helper",
		Paths:         []string{"file_b.go"},
	})
	if err != nil {
		t.Fatalf("WorkspaceClaim: %v", err)
	}

	status, err := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{
		WorkspaceURIs: []string{wsURI},
		CallerConvID:  "conv-coord-b",
	})
	if err != nil {
		t.Fatalf("WorkspaceStatus: %v", err)
	}
	if len(status.Swarms) != 2 || len(status.Solos) != 1 || status.RepoFingerprint == "" {
		t.Fatalf("unexpected WorkspaceStatus: swarms=%d solos=%d fp=%q", len(status.Swarms), len(status.Solos), status.RepoFingerprint)
	}
	dirtyMap := make(map[string]WorkspaceDirtyFile)
	for _, df := range status.DirtyFiles {
		dirtyMap[df.Path] = df
	}
	if df := dirtyMap["file_a.go"]; df.Scope != "local_hard" || !strings.Contains(strings.Join(df.Owners, ","), snapA.SwarmID) {
		t.Fatalf("expected file_a.go attributed to Swarm A local_hard, got %+v", df)
	}
	if df := dirtyMap["file_b.go"]; df.Scope != "local_soft" || !strings.Contains(strings.Join(df.Owners, ","), soloSess.SessionID) {
		t.Fatalf("expected file_b.go attributed to solo local_soft, got %+v", df)
	}
	if df := dirtyMap["untracked.txt"]; df.Scope != "unattributed" {
		t.Fatalf("expected untracked.txt unattributed, got %+v", df)
	}

	// Verify ListActiveWorkspaces includes repoDir.
	allWS, err := mgr.ListActiveWorkspaces(ctx)
	if err != nil || len(allWS) != 1 || allWS[0].WSKey != activeconv.NormalizeWorkspaceKey(repoDir) {
		t.Fatalf("ListActiveWorkspaces mismatch: len=%d err=%v", len(allWS), err)
	}
}

func TestWorkspaceBusRecordFileEditAdvisoryAndCooldown(t *testing.T) {
	ctx := context.Background()
	repoDir := initWorkspaceTestRepo(t)
	wsURI := "file://" + repoDir

	ls := newFakeSwarmLS()
	dataDir := t.TempDir()
	mgr, err := NewManager(ls, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	snapA, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Owner Swarm",
		GoalPurpose:       "Own file_a.go",
		CoordinatorConvID: "conv-coord-owner",
		WorkspaceURIs:     []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	_, err = mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
		SwarmID:      snapA.SwarmID,
		CallerConvID: "conv-coord-owner",
		Members: []SpawnMemberRequest{
			{Name: "w1", Role: RoleWorker, Brief: "edit file_a"},
			{Name: "v1", Role: RoleVerifier, Brief: "verify", StartParked: true},
		},
	})
	if err != nil {
		t.Fatalf("SpawnMembersMixed: %v", err)
	}
	curSnap, _ := mgr.GetSwarm(snapA.SwarmID)
	w1Conv := curSnap.Members["w1"].ConversationID

	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: "conv-coord-owner",
		Name: "t_a", Purpose: "Edit file_a", OwnedPaths: []string{"file_a.go"}, Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: "conv-coord-owner", TaskName: "t_a", Assignee: "w1", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}

	// 1. Worker editing its own leased file -> zero overlap, zero advisory.
	advOwn, err := mgr.RecordFileEdit(FileEditHookRequest{
		ConversationID: w1Conv,
		WorkspacePaths: []string{repoDir},
		EditedPath:     filepath.Join(repoDir, "file_a.go"),
	})
	if err != nil || advOwn == nil || advOwn.AdvisoryText != "" || advOwn.OutsideOwnedPath || len(advOwn.Overlaps) != 0 {
		t.Fatalf("expected zero overlap for worker's own leased path, got %+v err=%v", advOwn, err)
	}

	// 2. Worker editing OUTSIDE its leased owned_paths -> gentle reminder, no blocking.
	advOut, err := mgr.RecordFileEdit(FileEditHookRequest{
		ConversationID: w1Conv,
		WorkspacePaths: []string{repoDir},
		EditedPath:     filepath.Join(repoDir, "file_c.go"),
	})
	if err != nil || advOut == nil || !advOut.OutsideOwnedPath || !strings.Contains(advOut.AdvisoryText, "outside your leased owned_paths") {
		t.Fatalf("expected outside-owned-path reminder, got %+v err=%v", advOut, err)
	}

	// 3. Solo chat editing disjoint file_b.go -> auto-attaches soft claim, zero advisory.
	advDisjoint, err := mgr.RecordFileEdit(FileEditHookRequest{
		ConversationID: "conv-solo-root-1",
		WorkspacePaths: []string{repoDir},
		EditedPath:     filepath.Join(repoDir, "file_b.go"),
	})
	if err != nil || advDisjoint == nil || advDisjoint.AdvisoryText != "" || len(advDisjoint.Overlaps) != 0 {
		t.Fatalf("expected zero advisory on disjoint solo edit, got %+v err=%v", advDisjoint, err)
	}

	// 4. Child subagent with matching RootConversationID editing file_b.go -> self-exempt!
	advSub, err := mgr.RecordFileEdit(FileEditHookRequest{
		ConversationID:     "conv-solo-sub-1",
		RootConversationID: "conv-solo-root-1",
		WorkspacePaths:     []string{repoDir},
		EditedPath:         filepath.Join(repoDir, "file_b.go"),
	})
	if err != nil || advSub == nil || len(advSub.Overlaps) != 0 {
		t.Fatalf("expected rootConvID self-exemption, got %+v err=%v", advSub, err)
	}

	// 5. Solo chat editing Swarm A's file_a.go -> inline advisory + overlap_notice posted.
	advOverlap1, err := mgr.RecordFileEdit(FileEditHookRequest{
		ConversationID: "conv-solo-root-1",
		WorkspacePaths: []string{repoDir},
		EditedPath:     filepath.Join(repoDir, "file_a.go"),
	})
	if err != nil || advOverlap1 == nil || len(advOverlap1.Overlaps) != 1 || !advOverlap1.NoticePosted {
		t.Fatalf("expected overlap advisory + notice posted, got %+v err=%v", advOverlap1, err)
	}
	if !strings.Contains(advOverlap1.AdvisoryText, "<nectere_workspace_advisory") || !strings.Contains(advOverlap1.AdvisoryText, snapA.SwarmID) {
		t.Fatalf("unexpected advisory text: %s", advOverlap1.AdvisoryText)
	}

	// 6. Second overlapping edit within 60s -> inline advisory still returned, but NoticePosted == false (cooldown).
	advOverlap2, err := mgr.RecordFileEdit(FileEditHookRequest{
		ConversationID: "conv-solo-root-1",
		WorkspacePaths: []string{repoDir},
		EditedPath:     filepath.Join(repoDir, "file_a.go"),
	})
	if err != nil || advOverlap2 == nil || len(advOverlap2.Overlaps) != 1 || advOverlap2.NoticePosted {
		t.Fatalf("expected 60s overlap cooldown to suppress duplicate notice, got %+v err=%v", advOverlap2, err)
	}

	// 7. Remote Comlink peer projection matching repo_fingerprint triggers scope="remote_host".
	status, _ := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WorkspaceURIs: []string{wsURI}})
	mgr.IngestRemoteWorkspaceAnnounce("peer1234567890abcdef", "pub-remote-1", RemoteWorkspaceAnnounce{
		HostLabel:       "macbook-pro",
		RepoFingerprint: status.RepoFingerprint,
		Branch:          "feat/remote",
		Sessions: []RemoteWorkspaceSession{
			{
				SessionID:  "swm-remote-1",
				Kind:       "swarm",
				Title:      "Remote Swarm",
				Branch:     "feat/remote",
				WritePaths: []string{"file_b.go"},
				LeaseSeq:   1,
			},
		},
	})
	advRemote, err := mgr.RecordFileEdit(FileEditHookRequest{
		ConversationID: "conv-solo-other-2",
		WorkspacePaths: []string{repoDir},
		EditedPath:     filepath.Join(repoDir, "file_b.go"),
	})
	if err != nil || advRemote == nil {
		t.Fatalf("RecordFileEdit remote overlap: %v", err)
	}
	foundRemote := false
	for _, ov := range advRemote.Overlaps {
		if ov.Scope == "remote_host" && ov.HostLabel == "macbook-pro" && ov.Branch == "feat/remote" {
			foundRemote = true
		}
	}
	if !foundRemote {
		t.Fatalf("expected remote_host overlap with host & branch, got %+v", advRemote.Overlaps)
	}
}

func TestWorkspaceBusMessagesTTLHopsWakesAndCursors(t *testing.T) {
	ctx := context.Background()
	repoDir := initWorkspaceTestRepo(t)
	wsURI := "file://" + repoDir

	ls := newFakeSwarmLS()
	dataDir := t.TempDir()
	mgr, err := NewManager(ls, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(30*time.Millisecond, 10*time.Millisecond)

	snapA, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Swarm A",
		GoalPurpose:       "Goal A",
		CoordinatorConvID: "conv-coord-a",
		WorkspaceURIs:     []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	snapB, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Swarm B",
		GoalPurpose:       "Goal B",
		CoordinatorConvID: "conv-coord-b",
		WorkspaceURIs:     []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm B: %v", err)
	}

	// Join a local solo session.
	soloConv := "conv-solo-msg-01"
	soloSess, err := mgr.WorkspaceJoin(WorkspaceJoinRequest{
		WorkspaceURIs: []string{wsURI},
		CallerConvID:  soloConv,
		Label:         "solo-dev",
		Paths:         []string{"file_b.go"},
	})
	if err != nil {
		t.Fatalf("WorkspaceJoin: %v", err)
	}

	// 1. SessionStart & PreInvocation hook context: emits once, advances seen/, then skips on unchanged invocation.
	ssCtx := mgr.BuildSessionStartContextWithWorkspace(soloConv, "", []string{repoDir})
	if !strings.Contains(ssCtx, "<nectere_workspace") || !strings.Contains(ssCtx, snapA.SwarmID) || !strings.Contains(ssCtx, "nex_workspace") {
		t.Fatalf("expected self-teaching <nectere_workspace> context on SessionStart, got: %s", ssCtx)
	}
	preSame := mgr.BuildPreInvocationDeltaWithWorkspace(soloConv, "", []string{repoDir}, 1)
	if preSame != "" {
		t.Fatalf("expected empty PreInvocation delta when version/bus_seq unchanged, got: %s", preSame)
	}

	// 2. Swarm B sends request_reply message to Swarm A -> board card + wake + monotonic ttl_hops.
	ev1, err := mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsURI},
		CallerConvID:  "conv-coord-b",
		SwarmID:       snapB.SwarmID,
		To:            snapA.SwarmID,
		Intent:        "request_reply",
		ThreadID:      "th-coord",
		Paths:         []string{"file_a.go"},
		Text:          "Can we coordinate on file_a.go?",
	})
	if err != nil {
		t.Fatalf("WorkspaceMessage B->A: %v", err)
	}
	if ev1.TTLHops != 2 || ev1.Silent {
		t.Fatalf("expected initial ttl_hops=2 silent=false, got ttl=%d silent=%v", ev1.TTLHops, ev1.Silent)
	}

	// Reply on same thread -> ttl decrements 2 -> 1 -> 0 (downgraded to silent: true).
	ev2, err := mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsURI},
		CallerConvID:  "conv-coord-a",
		SwarmID:       snapA.SwarmID,
		To:            snapB.SwarmID,
		Intent:        "fyi",
		ThreadID:      "th-coord",
		Text:          "Ack hop 1",
	})
	if err != nil || ev2.TTLHops != 1 || ev2.Silent {
		t.Fatalf("expected hop 2 ttl=1 silent=false, got ttl=%d silent=%v err=%v", ev2.TTLHops, ev2.Silent, err)
	}
	ev3, err := mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsURI},
		CallerConvID:  "conv-coord-b",
		SwarmID:       snapB.SwarmID,
		To:            snapA.SwarmID,
		Intent:        "request_reply",
		ThreadID:      "th-coord",
		Text:          "Hop 0 should downgrade to silent",
	})
	if err != nil || ev3.TTLHops != 0 || !ev3.Silent {
		t.Fatalf("expected hop 3 ttl=0 silent=true, got ttl=%d silent=%v err=%v", ev3.TTLHops, ev3.Silent, err)
	}

	// Verify Swarm A's board received the external attributed card.
	boardA, _, err := mgr.ReadBoard(snapA.SwarmID, "conv-coord-a", 0, "", "", "", 50)
	if err != nil {
		t.Fatalf("ReadBoard A: %v", err)
	}
	foundCard := false
	for _, b := range boardA {
		if b.Kind == BoardKindSystem && b.Action == "workspace_peer_message" && b.Author == "peer:"+snapB.SwarmID {
			foundCard = true
			break
		}
	}
	if !foundCard {
		t.Fatalf("expected workspace_peer_message card on Swarm A board, got %+v", boardA)
	}

	// Verify Swarm A coordinator was woken via SendUserCascadeMessage.
	waitForCondition(t, 2*time.Second, "Swarm A wake from workspace message", func() bool {
		for _, m := range ls.sentFor("conv-coord-a") {
			if strings.Contains(m.Prompt, "Can we coordinate on file_a.go?") {
				return true
			}
		}
		return false
	})

	// 3. Message to local solo session with intent="request_reply" wakes solo, while CheckStopGuard remains unblocked.
	_, err = mgr.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsURI},
		CallerConvID:  "conv-coord-a",
		SwarmID:       snapA.SwarmID,
		To:            soloSess.SessionID,
		Intent:        "request_reply",
		Text:          "Hey solo, please check file_b.go",
	})
	if err != nil {
		t.Fatalf("WorkspaceMessage A->solo: %v", err)
	}
	waitForCondition(t, 2*time.Second, "solo wake from workspace request_reply", func() bool {
		for _, m := range ls.sentFor(soloConv) {
			if strings.Contains(m.Prompt, "Hey solo, please check file_b.go") {
				return true
			}
		}
		return false
	})
	if blocked, reason := mgr.CheckStopGuard(soloConv); blocked {
		t.Fatalf("solo CheckStopGuard MUST remain unblocked, got blocked=%v reason=%q", blocked, reason)
	}

	// 4. Filtered WorkspaceRead NEVER advances LastReadSeq; unfiltered DOES advance.
	resFiltered, err := mgr.WorkspaceRead(WorkspaceReadRequest{
		WorkspaceURIs: []string{wsURI},
		CallerConvID:  soloConv,
		Kind:          WorkspaceEventMessage,
	})
	if err != nil || resFiltered.CursorAdvanced || len(resFiltered.Events) == 0 {
		t.Fatalf("filtered read must not advance cursor: %+v err=%v", resFiltered, err)
	}
	resUnfiltered, err := mgr.WorkspaceRead(WorkspaceReadRequest{
		WorkspaceURIs: []string{wsURI},
		CallerConvID:  soloConv,
		UnreadOnly:    true,
	})
	if err != nil || !resUnfiltered.CursorAdvanced || len(resUnfiltered.Events) < 4 {
		t.Fatalf("unfiltered read must return all unread events and advance cursor: %+v err=%v", resUnfiltered, err)
	}
	resAfter, err := mgr.WorkspaceRead(WorkspaceReadRequest{
		WorkspaceURIs: []string{wsURI},
		CallerConvID:  soloConv,
		UnreadOnly:    true,
	})
	if err != nil || len(resAfter.Events) != 0 {
		t.Fatalf("expected 0 unread events after cursor advance, got %+v err=%v", resAfter, err)
	}
}

func TestWorkspaceBusRemoteIngestionCapsExpiryAndBlackboard(t *testing.T) {
	ctx := context.Background()
	repoDir := initWorkspaceTestRepo(t)
	wsURI := "file://" + repoDir

	ls := newFakeSwarmLS()
	dataDir := t.TempDir()
	mgr, err := NewManager(ls, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	fakeMesh := &fakeWorkspaceMeshDispatcher{}
	mgr.SetWorkspaceMeshDispatcher(fakeMesh)

	now := time.Now().UTC()
	var clockMu sync.Mutex
	mgr.watchdog.Stop()
	mgr.SetLineageClockForTests(func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	})

	snapA, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Swarm A",
		GoalPurpose:       "Goal A",
		CoordinatorConvID: "conv-coord-a",
		WorkspaceURIs:     []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	snapB, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Swarm B",
		GoalPurpose:       "Goal B",
		CoordinatorConvID: "conv-coord-b",
		WorkspaceURIs:     []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm B: %v", err)
	}

	status, err := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WorkspaceURIs: []string{wsURI}})
	if err != nil || status.RepoFingerprint == "" {
		t.Fatalf("WorkspaceStatus repoFP: %+v err=%v", status, err)
	}
	repoFP := status.RepoFingerprint

	// 1. ExportLocalWorkspaceAnnounces never leaks local absolute path.
	announces := mgr.ExportLocalWorkspaceAnnounces()
	if len(announces) != 1 || announces[0].RepoFingerprint != repoFP || len(announces[0].Sessions) != 2 {
		t.Fatalf("unexpected ExportLocalWorkspaceAnnounces: %+v", announces)
	}

	// 2. Monotonic LeaseSeq drops stale updates & flags gaps with needFullSync=true.
	peerNum := "peer999999999999aaaa"
	needSync := mgr.IngestRemoteWorkspaceLeaseDelta(peerNum, "pub-999", RemoteWorkspaceLeaseDelta{
		HostLabel:       "remote-host",
		RepoFingerprint: repoFP,
		SessionID:       "swm-rem-1",
		LeaseSeq:        3,
		WritePaths:      []string{"file_a.go"},
	})
	if !needSync {
		t.Fatal("expected needFullSync=true on initial LeaseSeq=3 gap")
	}
	// Stale delta (LeaseSeq=2 <= 3) must be dropped without clobbering WritePaths.
	mgr.IngestRemoteWorkspaceLeaseDelta(peerNum, "pub-999", RemoteWorkspaceLeaseDelta{
		HostLabel:       "remote-host",
		RepoFingerprint: repoFP,
		SessionID:       "swm-rem-1",
		LeaseSeq:        2,
		WritePaths:      []string{"stale.go"},
	})
	stAfterStale, _ := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WorkspaceURIs: []string{wsURI}})
	if len(stAfterStale.Remotes) != 1 || len(stAfterStale.Remotes[0].WritePaths) != 1 || stAfterStale.Remotes[0].WritePaths[0] != "file_a.go" {
		t.Fatalf("stale delta clobbered remote session: %+v", stAfterStale.Remotes)
	}

	// 3. Per-peer path cap (maxPathsPerRemoteSession = 128).
	var hugePaths []string
	for i := 0; i < 200; i++ {
		hugePaths = append(hugePaths, fmt.Sprintf("pkg/file_%03d.go", i))
	}
	mgr.IngestRemoteWorkspaceAnnounce(peerNum, "pub-999", RemoteWorkspaceAnnounce{
		HostLabel:       "remote-host",
		RepoFingerprint: repoFP,
		Sessions: []RemoteWorkspaceSession{
			{SessionID: "swm-rem-cap", WritePaths: hugePaths, LeaseSeq: 1},
		},
	})
	stCap, _ := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WorkspaceURIs: []string{wsURI}})
	if len(stCap.Remotes) != 1 || len(stCap.Remotes[0].WritePaths) != maxPathsPerRemoteSession {
		t.Fatalf("expected WritePaths clamped to %d, got %+v", maxPathsPerRemoteSession, stCap.Remotes)
	}

	// 4. QueryBlackboard(IncludeWorkspacePeers: true) returns sibling contract/hazard + workspace notes (local & remote).
	if _, err := mgr.PutBlackboardEntry(ctx, PutBlackboardRequest{
		SwarmID: snapA.SwarmID, CallerConvID: "conv-coord-a",
		Kind: BlackboardKindContract, Domain: "api", Title: "Sibling API Contract", Body: "v1 schema",
	}); err != nil {
		t.Fatalf("PutBlackboardEntry A: %v", err)
	}
	if _, err := mgr.WorkspaceNote(WorkspaceNoteRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: "conv-coord-a", SwarmID: snapA.SwarmID,
		Kind: "hazard", Title: "Shared Lock Hazard", Body: "Keep wb.mu leaf-locked",
	}); err != nil {
		t.Fatalf("WorkspaceNote: %v", err)
	}
	if err := mgr.IngestRemoteWorkspaceBlackboard(peerNum, "pub-999", WorkspaceEvent{
		RepoFingerprint: repoFP,
		Intent:          "interface_reservation",
		Title:           "Remote Interface Reservation",
		Body:            "Reserved /api/v2",
		OriginMsgID:     "orig-bb-1",
	}); err != nil {
		t.Fatalf("IngestRemoteWorkspaceBlackboard: %v", err)
	}
	// Duplicate OriginMsgID must be deduplicated.
	_ = mgr.IngestRemoteWorkspaceBlackboard(peerNum, "pub-999", WorkspaceEvent{
		RepoFingerprint: repoFP,
		Intent:          "interface_reservation",
		Title:           "Remote Interface Reservation",
		Body:            "Reserved /api/v2",
		OriginMsgID:     "orig-bb-1",
	})

	// Default IncludeWorkspacePeers=false excludes sibling entries.
	bbLocalOnly, err := mgr.QueryBlackboard(QueryBlackboardRequest{SwarmID: snapB.SwarmID})
	if err != nil || len(bbLocalOnly) != 0 {
		t.Fatalf("expected 0 local-only blackboard entries on Swarm B, got %+v err=%v", bbLocalOnly, err)
	}
	// IncludeWorkspacePeers=true returns all 3 peer entries without lock inversion.
	bbWithPeers, err := mgr.QueryBlackboard(QueryBlackboardRequest{
		SwarmID:               snapB.SwarmID,
		IncludeWorkspacePeers: true,
	})
	if err != nil || len(bbWithPeers) != 3 {
		t.Fatalf("expected 3 peer blackboard entries (sibling contract + local hazard note + remote note), got %d: %+v err=%v", len(bbWithPeers), bbWithPeers, err)
	}

	// Concurrent stress test under -race (QueryBlackboard + WorkspaceStatus + RecordFileEdit + ReapExpired).
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				_, _ = mgr.QueryBlackboard(QueryBlackboardRequest{SwarmID: snapB.SwarmID, IncludeWorkspacePeers: true})
				_, _ = mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WorkspaceURIs: []string{wsURI}, IncludeDirty: boolPtr(false)})
				_, _ = mgr.RecordFileEdit(FileEditHookRequest{
					ConversationID: fmt.Sprintf("conv-race-%d", idx),
					WorkspacePaths: []string{repoDir},
					EditedPath:     filepath.Join(repoDir, "file_b.go"),
				})
			}
		}(i)
	}
	wg.Wait()

	// 5. Expiry + finish all swarms removes disk marker completely!
	if _, err := mgr.FinishSwarm(snapA.SwarmID, "conv-coord-a", SwarmStatusCompleted); err != nil {
		t.Fatalf("FinishSwarm A: %v", err)
	}
	if _, err := mgr.FinishSwarm(snapB.SwarmID, "conv-coord-b", SwarmStatusCompleted); err != nil {
		t.Fatalf("FinishSwarm B: %v", err)
	}
	clockMu.Lock()
	now = now.Add(20 * time.Minute)
	clockMu.Unlock()
	mgr.reapWorkspaceBus(now)

	if _, ok, err := activeconv.ReadWorkspaceMarker(dataDir, repoDir); err != nil || ok {
		t.Fatalf("expected workspace marker removed once all swarms/solos/remotes exited, got ok=%v err=%v", ok, err)
	}
}

func TestWorkspaceBusScopedWorktreeSpawnAndDisjointMerge(t *testing.T) {
	ctx := context.Background()
	repoDir := initWorkspaceTestRepo(t)
	wsURI := "file://" + repoDir

	ls := newFakeSwarmLS()
	dataDir := t.TempDir()
	mgr, err := NewManager(ls, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Worktree Swarm",
		GoalPurpose:       "Scoped snapshot and disjoint merge",
		CoordinatorConvID: "conv-coord-wt",
		WorkspaceURIs:     []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	// Leave peer dirty edits in file_a.go (claimed by solo) and scoped dirty edit in file_b.go.
	if _, err := mgr.WorkspaceClaim(WorkspaceClaimRequest{
		WorkspaceURIs: []string{wsURI},
		CallerConvID:  "conv-solo-peer-wt",
		Label:         "peer-solo",
		Paths:         []string{"file_a.go"},
	}); err != nil {
		t.Fatalf("WorkspaceClaim: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "file_a.go"), []byte("package demo\n// peer dirty a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "file_b.go"), []byte("package demo\n// scoped dirty b\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Spawn worktree worker with ScopedPaths + IncludeDirtyPaths: true.
	mem, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:           snap.SwarmID,
		CallerConvID:      "conv-coord-wt",
		Name:              "wt1",
		Role:              RoleWorker,
		Workspace:         WorkspaceWorktree,
		Brief:             "work in isolated worktree",
		ScopedPaths:       []string{"file_b.go"},
		IncludeDirtyPaths: true,
		StartParked:       true,
	})
	if err != nil {
		t.Fatalf("SpawnMember worktree scoped: %v", err)
	}
	if mem.Worktree == nil {
		t.Fatal("expected non-nil Worktree info")
	}

	// Worker worktree has scoped dirty file_b.go, NOT peer dirty file_a.go.
	wtB, err := os.ReadFile(filepath.Join(mem.Worktree.Path, "file_b.go"))
	if err != nil || !strings.Contains(string(wtB), "scoped dirty b") {
		t.Fatalf("expected scoped dirty file_b.go in worktree, got %q err=%v", string(wtB), err)
	}
	wtA, err := os.ReadFile(filepath.Join(mem.Worktree.Path, "file_a.go"))
	if err != nil || strings.Contains(string(wtA), "peer dirty a") {
		t.Fatalf("peer dirty file_a.go leaked into scoped worktree: %q err=%v", string(wtA), err)
	}

	// Commit a disjoint change to file_c.go inside the child worktree, then merge cleanly onto dirty parent!
	if err := os.WriteFile(filepath.Join(mem.Worktree.Path, "file_c.go"), []byte("package demo\n// from wt1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitWT := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = mem.Worktree.Path
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	runGitWT("add", "file_c.go")
	runGitWT("commit", "-m", "update file_c")

	merged, err := mgr.MergeChildWorktreeWithOptions(ctx, snap.SwarmID, "conv-coord-wt", "wt1", "", worktree.MergeOptions{
		AllowDisjointDirty: true,
	})
	if err != nil || merged == nil || merged.MergedCommit == "" {
		t.Fatalf("expected disjoint merge onto dirty parent to succeed, got merged=%+v err=%v", merged, err)
	}
	// Peer dirty edit in file_a.go must remain intact on parent!
	parentA, _ := os.ReadFile(filepath.Join(repoDir, "file_a.go"))
	if !strings.Contains(string(parentA), "peer dirty a") {
		t.Fatalf("disjoint merge clobbered peer dirty file_a.go: %q", string(parentA))
	}

	// Now commit an overlapping change to file_a.go in wt1 -> MergeChildWorktreeWithOptions must fail closed
	// with wrapped ErrDirtyBase annotated with peer-solo owner & nex_workspace ping hint!
	if err := os.WriteFile(filepath.Join(mem.Worktree.Path, "file_a.go"), []byte("package demo\n// wt1 overlap a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGitWT("add", "file_a.go")
	runGitWT("commit", "-m", "overlap file_a")

	_, overlapErr := mgr.MergeChildWorktreeWithOptions(ctx, snap.SwarmID, "conv-coord-wt", "wt1", "", worktree.MergeOptions{
		AllowDisjointDirty: true,
	})
	if overlapErr == nil {
		t.Fatal("expected DirtyOverlapError when child commit overlaps dirty file_a.go")
	}
	if !errors.Is(overlapErr, worktree.ErrDirtyBase) {
		t.Fatalf("expected wrapped ErrDirtyBase, got: %v", overlapErr)
	}
	var dirtyOverlap *worktree.DirtyOverlapError
	if !errors.As(overlapErr, &dirtyOverlap) {
		t.Fatalf("expected errors.As DirtyOverlapError, got: %v", overlapErr)
	}
	if !strings.Contains(overlapErr.Error(), "peer-solo") || !strings.Contains(overlapErr.Error(), "nex_workspace") {
		t.Fatalf("expected owner & nex_workspace annotation on overlap error, got: %v", overlapErr)
	}

	// Verify isolated_worktree overlap detection (worktree worker edits file_b.go -> main checkout sees scope="isolated_worktree").
	wtConv := mem.ConversationID
	if _, err := mgr.RecordFileEdit(FileEditHookRequest{
		ConversationID: wtConv,
		WorkspacePaths: []string{mem.Worktree.Path},
		EditedPath:     filepath.Join(mem.Worktree.Path, "file_b.go"),
	}); err != nil {
		t.Fatalf("RecordFileEdit in worktree: %v", err)
	}
	advMain, err := mgr.RecordFileEdit(FileEditHookRequest{
		ConversationID: "conv-main-editor",
		WorkspacePaths: []string{repoDir},
		EditedPath:     filepath.Join(repoDir, "file_b.go"),
	})
	if err != nil || advMain == nil {
		t.Fatalf("RecordFileEdit in main: %v", err)
	}
	foundWT := false
	for _, ov := range advMain.Overlaps {
		if ov.Scope == "isolated_worktree" && ov.Branch == mem.Worktree.Branch {
			foundWT = true
		}
	}
	if !foundWT {
		t.Fatalf("expected isolated_worktree overlap with branch %q, got %+v", mem.Worktree.Branch, advMain.Overlaps)
	}
}

func TestWorkspaceBusJSONLPersistenceAndHashChain(t *testing.T) {
	repoDir := initWorkspaceTestRepo(t)
	wsURI := "file://" + repoDir
	dataDir := t.TempDir()

	ls1 := newFakeSwarmLS()
	mgr1, err := NewManager(ls1, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager 1: %v", err)
	}
	ev1, err := mgr1.WorkspaceNote(WorkspaceNoteRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: "conv-persist-1",
		Kind: "contract", Title: "Contract 1", Body: "body 1",
	})
	if err != nil {
		t.Fatalf("WorkspaceNote 1: %v", err)
	}
	ev2, err := mgr1.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: "conv-persist-1",
		To: "all", Intent: "fyi", Text: "msg 2",
	})
	if err != nil {
		t.Fatalf("WorkspaceMessage 2: %v", err)
	}
	if ev2.PrevSHA256 != ev1.EntrySHA256 || ev2.EntrySHA256 == "" {
		t.Fatalf("broken hash chain: ev1=%q ev2.prev=%q ev2.hash=%q", ev1.EntrySHA256, ev2.PrevSHA256, ev2.EntrySHA256)
	}
	mgr1.Close()

	// Reopen Manager on same dataDir and verify persisted events + chain continuation.
	ls2 := newFakeSwarmLS()
	mgr2, err := NewManager(ls2, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager 2: %v", err)
	}
	defer mgr2.Close()

	readRes, err := mgr2.WorkspaceRead(WorkspaceReadRequest{WorkspaceURIs: []string{wsURI}})
	if err != nil || len(readRes.Events) != 2 || readRes.HeadSeq != 2 {
		t.Fatalf("expected 2 reloaded events, got %+v err=%v", readRes, err)
	}
	ev3, err := mgr2.WorkspaceMessage(WorkspaceMessageRequest{
		WorkspaceURIs: []string{wsURI}, CallerConvID: "conv-persist-2",
		To: "all", Intent: "fyi", Text: "msg 3 after restart",
	})
	if err != nil {
		t.Fatalf("WorkspaceMessage 3: %v", err)
	}
	if ev3.Seq != 3 || ev3.PrevSHA256 != ev2.EntrySHA256 {
		t.Fatalf("expected Seq=3 linked to ev2 hash %q, got seq=%d prev=%q", ev2.EntrySHA256, ev3.Seq, ev3.PrevSHA256)
	}
}

func TestWorkspaceBusRecordFileEditBroadcastUsesSessionID(t *testing.T) {
	ctx := context.Background()
	repoDir := initWorkspaceTestRepo(t)
	wsURI := "file://" + repoDir

	ls := newFakeSwarmLS()
	dataDir := t.TempDir()
	mgr, err := NewManager(ls, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	fakeMesh := &fakeWorkspaceMeshDispatcher{}
	mgr.SetWorkspaceMeshDispatcher(fakeMesh)

	// 1. Labeled solo session calling RecordFileEdit must broadcast its SessionID (not Label) with Removed=false.
	solo, err := mgr.WorkspaceJoin(WorkspaceJoinRequest{
		WorkspaceURIs: []string{wsURI},
		CallerConvID:  "conv-labeled-solo-99",
		Label:         "human-friendly-label",
	})
	if err != nil {
		t.Fatalf("WorkspaceJoin: %v", err)
	}
	if _, err := mgr.RecordFileEdit(FileEditHookRequest{
		ConversationID: "conv-labeled-solo-99",
		WorkspacePaths: []string{repoDir},
		EditedPath:     filepath.Join(repoDir, "file_b.go"),
	}); err != nil {
		t.Fatalf("RecordFileEdit labeled solo: %v", err)
	}

	waitForCondition(t, 2*time.Second, "labeled solo soft-claim lease delta", func() bool {
		fakeMesh.mu.Lock()
		defer fakeMesh.mu.Unlock()
		for _, d := range fakeMesh.deltas {
			if d.SessionID == "human-friendly-label" {
				t.Errorf("unexpected lease delta keyed by solo Label instead of SessionID: %+v", d)
				return true
			}
			if d.SessionID == solo.SessionID && !d.Removed && d.Kind == "solo" && d.Title == "human-friendly-label" && len(d.SoftPaths) == 1 && d.SoftPaths[0] == "file_b.go" {
				return true
			}
		}
		return false
	})

	// 2. Out-of-lease enrolled worker calling RecordFileEdit must also broadcast s.SessionID (not swarmID/member) with Removed=false.
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Worker Swarm",
		GoalPurpose:       "Test out-of-lease broadcast",
		CoordinatorConvID: "conv-coord-bcast",
		WorkspaceURIs:     []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	if _, err := mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-bcast",
		Members: []SpawnMemberRequest{
			{Name: "w1", Role: RoleWorker, Brief: "worker"},
			{Name: "v1", Role: RoleVerifier, Brief: "verifier", StartParked: true},
		},
	}); err != nil {
		t.Fatalf("SpawnMembersMixed: %v", err)
	}
	cur, _ := mgr.GetSwarm(snap.SwarmID)
	w1Conv := cur.Members["w1"].ConversationID
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-bcast",
		Name: "t_a", Purpose: "own file_a", OwnedPaths: []string{"file_a.go"}, Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-bcast",
		TaskName: "t_a", Assignee: "w1", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	adv, err := mgr.RecordFileEdit(FileEditHookRequest{
		ConversationID: w1Conv,
		WorkspacePaths: []string{repoDir},
		EditedPath:     filepath.Join(repoDir, "file_b.go"),
	})
	if err != nil || adv == nil || !adv.OutsideOwnedPath || !adv.NoticePosted {
		t.Fatalf("expected outside-owned overlap notice for worker edit on file_b.go, got adv=%+v err=%v", adv, err)
	}
	wantLabel := snap.SwarmID + "/w1"
	wantSessPrefix := "conv:" + shortStr(w1Conv, 8)
	waitForCondition(t, 2*time.Second, "out-of-lease worker soft-claim lease delta", func() bool {
		fakeMesh.mu.Lock()
		defer fakeMesh.mu.Unlock()
		for _, d := range fakeMesh.deltas {
			if d.SessionID == wantLabel {
				t.Errorf("unexpected lease delta keyed by worker label %q instead of SessionID: %+v", wantLabel, d)
				return true
			}
			if d.SessionID == wantSessPrefix && !d.Removed && d.Title == wantLabel && len(d.SoftPaths) == 1 && d.SoftPaths[0] == "file_b.go" {
				return true
			}
		}
		return false
	})

	// 3. Verify overlap_notice FromSession uses routable SessionID (with display label in FromLabel).
	readRes, err := mgr.WorkspaceRead(WorkspaceReadRequest{
		WorkspaceURIs: []string{wsURI},
		Kind:          WorkspaceEventOverlapNotice,
	})
	if err != nil || len(readRes.Events) == 0 {
		t.Fatalf("expected overlap_notice event, got %+v err=%v", readRes, err)
	}
	lastEv := readRes.Events[len(readRes.Events)-1]
	if lastEv.FromSession != wantSessPrefix || lastEv.FromLabel != wantLabel {
		t.Fatalf("expected overlap_notice FromSession=%q FromLabel=%q, got FromSession=%q FromLabel=%q",
			wantSessPrefix, wantLabel, lastEv.FromSession, lastEv.FromLabel)
	}
}

func TestWorkspaceBusRemoteMessageIsolationAndSpoofBinding(t *testing.T) {
	ctx := context.Background()
	repoA := initWorkspaceTestRepo(t)
	repoB := initWorkspaceTestRepo(t)
	// Ensure repoB has a distinct root commit so repo_fingerprint differs from repoA.
	if err := os.WriteFile(filepath.Join(repoB, "unique_b.txt"), []byte("repo-b\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("git", "add", "unique_b.txt")
	cmd.Dir = repoB
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git add repoB: %v\n%s", err, string(out))
	}
	cmd = exec.Command("git", "commit", "--amend", "--no-edit")
	cmd.Dir = repoB
	cmd.Env = append(os.Environ(), "GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@example.com")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git commit amend repoB: %v\n%s", err, string(out))
	}

	ls := newFakeSwarmLS()
	dataDir := t.TempDir()
	mgr, err := NewManager(ls, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	snapA, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "RepoA Swarm", GoalPurpose: "A", CoordinatorConvID: "conv-a", WorkspaceURIs: []string{"file://" + repoA},
	})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	// Spawn a worktree worker in repoA so two local rooms share repoA's repo_fingerprint.
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snapA.SwarmID, CallerConvID: "conv-a", Name: "wt1", Role: RoleWorker, Workspace: WorkspaceWorktree, Brief: "wt", StartParked: true,
	}); err != nil {
		t.Fatalf("SpawnMember wt1: %v", err)
	}
	snapB, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "RepoB Swarm", GoalPurpose: "B", CoordinatorConvID: "conv-b", WorkspaceURIs: []string{"file://" + repoB},
	})
	if err != nil {
		t.Fatalf("InitSwarm B: %v", err)
	}
	stA, _ := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: repoA})
	stB, _ := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: repoB})
	if stA.RepoFingerprint == "" || stB.RepoFingerprint == "" || stA.RepoFingerprint == stB.RepoFingerprint {
		t.Fatalf("expected distinct fingerprints: A=%q B=%q", stA.RepoFingerprint, stB.RepoFingerprint)
	}

	authPeer := "peerauth1234567890"
	authPrefix := shortStr(authPeer, 12)
	// 1. Remote message authenticated to repoA targeting repoB's swarmID must NOT cross repo_fingerprint boundary.
	if err := mgr.IngestRemoteWorkspaceMessage(authPeer, "pub-auth", WorkspaceEvent{
		RepoFingerprint: stA.RepoFingerprint,
		FromSession:     "peer:victim999999:swm-spoof",
		ToSession:       snapB.SwarmID,
		Intent:          "fyi",
		Body:            "cross-repo probe",
		OriginMsgID:     "msg-cross-repo-1",
	}); err != nil {
		t.Fatalf("IngestRemoteWorkspaceMessage cross-repo: %v", err)
	}
	boardB, _, _ := mgr.ReadBoard(snapB.SwarmID, "conv-b", 0, "", "", "", 50)
	for _, b := range boardB {
		if b.Action == "workspace_peer_message" {
			t.Fatalf("remote message crossed repo_fingerprint into repoB swarm: %+v", b)
		}
	}

	// 2. Spoofed peer prefix is forced under authenticated peerPrefix, and multi-worktree repoA receives exactly 1 board card.
	if err := mgr.IngestRemoteWorkspaceMessage(authPeer, "pub-auth", WorkspaceEvent{
		RepoFingerprint: stA.RepoFingerprint,
		FromSession:     "peer:victim999999:swm-spoof",
		ToSession:       "all",
		Intent:          "fyi",
		Body:            "dedup and prefix check",
		OriginMsgID:     "msg-dedup-1",
	}); err != nil {
		t.Fatalf("IngestRemoteWorkspaceMessage repoA: %v", err)
	}
	boardA, _, _ := mgr.ReadBoard(snapA.SwarmID, "conv-a", 0, "", "", "", 50)
	count := 0
	for _, b := range boardA {
		if b.Action == "workspace_peer_message" {
			count++
			wantAuthor := "peer:peer:" + authPrefix + ":peer:victim999999:swm-spoof"
			if b.Author != wantAuthor {
				t.Fatalf("expected spoofed FromSession bound to %q, got %q", wantAuthor, b.Author)
			}
		}
	}
	if count != 1 {
		t.Fatalf("expected exactly 1 workspace_peer_message card across repoA + linked worktree, got %d", count)
	}
}

func TestWorkspaceBusVersionMonotonicAcrossRestart(t *testing.T) {
	ctx := context.Background()
	repoDir := initWorkspaceTestRepo(t)
	wsURI := "file://" + repoDir
	dataDir := t.TempDir()
	soloConv := "conv-solo-restart"

	mgr1, err := NewManager(newFakeSwarmLS(), dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager 1: %v", err)
	}
	if _, err := mgr1.InitSwarm(ctx, InitSwarmRequest{
		Title: "Swarm Pre-Restart", GoalPurpose: "A", CoordinatorConvID: "conv-a", WorkspaceURIs: []string{wsURI},
	}); err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	// Pump room version well past initial hydration count and persist seen shard.
	for i := 0; i < 40; i++ {
		if _, err := mgr1.WorkspaceClaim(WorkspaceClaimRequest{
			WSKey: repoDir, CallerConvID: "conv-churn", Paths: []string{"file_b.go"},
		}); err != nil {
			t.Fatalf("WorkspaceClaim %d: %v", i, err)
		}
	}
	if got := mgr1.BuildPreInvocationDeltaWithWorkspace(soloConv, "", []string{repoDir}, 0); got == "" {
		t.Fatal("expected initial PreInvocation context before restart")
	}
	seenBefore, ok, err := activeconv.ReadWorkspaceSeen(dataDir, soloConv)
	if err != nil || !ok {
		t.Fatalf("expected persisted seen shard before restart, ok=%v err=%v", ok, err)
	}
	normKey := activeconv.NormalizeWorkspaceKey(repoDir)
	prevVer := seenBefore.Versions[normKey]
	if prevVer == 0 {
		t.Fatalf("expected non-zero persisted version in seen shard: %+v", seenBefore)
	}
	mgr1.Close()

	// Restart Manager on same dataDir and initialize a second sibling swarm.
	mgr2, err := NewManager(newFakeSwarmLS(), dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager 2: %v", err)
	}
	defer mgr2.Close()

	snapB, err := mgr2.InitSwarm(ctx, InitSwarmRequest{
		Title: "Swarm Post-Restart", GoalPurpose: "B", CoordinatorConvID: "conv-b", WorkspaceURIs: []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm B: %v", err)
	}
	marker, ok, err := activeconv.ReadWorkspaceMarker(dataDir, repoDir)
	if err != nil || !ok {
		t.Fatalf("expected marker after restart, ok=%v err=%v", ok, err)
	}
	if marker.Version <= prevVer {
		t.Fatalf("room version regressed across restart: marker.Version=%d <= seen=%d", marker.Version, prevVer)
	}
	delta := mgr2.BuildPreInvocationDeltaWithWorkspace(soloConv, "", []string{repoDir}, 1)
	if delta == "" || !strings.Contains(delta, snapB.SwarmID) {
		t.Fatalf("expected non-empty PreInvocation delta containing %s after restart, got: %q", snapB.SwarmID, delta)
	}
}

func TestWorkspaceBusIdenticalRemoteAnnounceNoVersionBump(t *testing.T) {
	ctx := context.Background()
	repoDir := initWorkspaceTestRepo(t)
	wsURI := "file://" + repoDir
	dataDir := t.TempDir()

	mgr, err := NewManager(newFakeSwarmLS(), dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	var clockMu sync.Mutex
	now := time.Now().UTC()
	mgr.watchdog.Stop()
	mgr.SetLineageClockForTests(func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	})

	if _, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Local Swarm", GoalPurpose: "Local", CoordinatorConvID: "conv-local", WorkspaceURIs: []string{wsURI},
	}); err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	st0, _ := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: repoDir, IncludeDirty: boolPtr(false)})
	peerNum := "peerrefresh1234567890"

	// Empty announce for unknown peer must not bump room version.
	mgr.IngestRemoteWorkspaceAnnounce(peerNum, "pub-r", RemoteWorkspaceAnnounce{
		HostLabel: "laptop", RepoFingerprint: st0.RepoFingerprint,
	})
	stEmpty, _ := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: repoDir, IncludeDirty: boolPtr(false)})
	if stEmpty.Version != st0.Version {
		t.Fatalf("empty announce bumped version from %d to %d", st0.Version, stEmpty.Version)
	}

	// First non-empty announce bumps version once.
	mgr.IngestRemoteWorkspaceAnnounce(peerNum, "pub-r", RemoteWorkspaceAnnounce{
		HostLabel:       "laptop",
		RepoFingerprint: st0.RepoFingerprint,
		Branch:          "main",
		HeadSHA:         "abc123",
		Sessions: []RemoteWorkspaceSession{
			{SessionID: "swm-r1", Kind: "swarm", Title: "Remote", Branch: "main", HeadSHA: "abc123", WritePaths: []string{"file_b.go", "file_a.go"}, LeaseSeq: 1},
		},
	})
	st1, _ := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: repoDir, IncludeDirty: boolPtr(false)})
	if st1.Version <= st0.Version || len(st1.Remotes) != 1 {
		t.Fatalf("first announce should bump version: before=%d after=%d remotes=%d", st0.Version, st1.Version, len(st1.Remotes))
	}
	exp1 := st1.Remotes[0].ExpiresAt

	// Advance clock 30s and re-ingest identical projection (with reordered WritePaths): TTL refreshes, version unchanged.
	clockMu.Lock()
	now = now.Add(30 * time.Second)
	clockMu.Unlock()
	mgr.IngestRemoteWorkspaceAnnounce(peerNum, "pub-r", RemoteWorkspaceAnnounce{
		HostLabel:       "laptop",
		RepoFingerprint: st0.RepoFingerprint,
		Branch:          "main",
		HeadSHA:         "abc123",
		Sessions: []RemoteWorkspaceSession{
			{SessionID: "swm-r1", Kind: "swarm", Title: "Remote", Branch: "main", HeadSHA: "abc123", WritePaths: []string{"file_a.go", "file_b.go"}, LeaseSeq: 1},
		},
	})
	st2, _ := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: repoDir, IncludeDirty: boolPtr(false)})
	if st2.Version != st1.Version {
		t.Fatalf("identical 30s TTL refresh announce bumped version from %d to %d", st1.Version, st2.Version)
	}
	if !st2.Remotes[0].ExpiresAt.After(exp1) {
		t.Fatalf("expected ExpiresAt to refresh past %v, got %v", exp1, st2.Remotes[0].ExpiresAt)
	}

	// Mutating a leased path DOES bump version.
	mgr.IngestRemoteWorkspaceAnnounce(peerNum, "pub-r", RemoteWorkspaceAnnounce{
		HostLabel:       "laptop",
		RepoFingerprint: st0.RepoFingerprint,
		Branch:          "main",
		HeadSHA:         "abc123",
		Sessions: []RemoteWorkspaceSession{
			{SessionID: "swm-r1", Kind: "swarm", Title: "Remote", Branch: "main", HeadSHA: "abc123", WritePaths: []string{"file_c.go"}, LeaseSeq: 2},
		},
	})
	st3, _ := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: repoDir, IncludeDirty: boolPtr(false)})
	if st3.Version <= st2.Version {
		t.Fatalf("changed remote announce must bump version: before=%d after=%d", st2.Version, st3.Version)
	}

	// ExportLocalWorkspaceAnnounces is strictly read-only on LeaseSeq (N2).
	a1 := mgr.ExportLocalWorkspaceAnnounces()
	a2 := mgr.ExportLocalWorkspaceAnnounces()
	if len(a1) != 1 || len(a2) != 1 || a1[0].Sessions[0].LeaseSeq != a2[0].Sessions[0].LeaseSeq {
		t.Fatalf("ExportLocalWorkspaceAnnounces mutated LeaseSeq across read-only calls: %d vs %d",
			a1[0].Sessions[0].LeaseSeq, a2[0].Sessions[0].LeaseSeq)
	}
}

func TestWorkspaceBusRemoteWakeRateLimitKeyedByHost(t *testing.T) {
	ctx := context.Background()
	repoDir := initWorkspaceTestRepo(t)
	wsURI := "file://" + repoDir
	dataDir := t.TempDir()

	ls := newFakeSwarmLS()
	mgr, err := NewManager(ls, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.watchdog.Stop()
	mgr.waker.SetDebounce(5 * time.Millisecond)
	const wakeCap = 3
	mgr.SetPeerWakeRateLimitForTests(wakeCap, time.Minute)

	var clockMu sync.Mutex
	now := time.Now().UTC()
	mgr.watchdog.Stop()
	mgr.SetLineageClockForTests(func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	})

	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Target Swarm", GoalPurpose: "Guard wakes", CoordinatorConvID: "conv-coord-rl", WorkspaceURIs: []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	soloConv := "conv-solo-rl"
	if _, err := mgr.WorkspaceJoin(WorkspaceJoinRequest{
		WSKey: repoDir, CallerConvID: soloConv, Label: "solo-rl",
	}); err != nil {
		t.Fatalf("WorkspaceJoin: %v", err)
	}
	st, _ := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: repoDir, IncludeDirty: boolPtr(false)})
	peerNum := "peerflood1234567890ab"

	for i := 0; i < 20; i++ {
		if err := mgr.IngestRemoteWorkspaceMessage(peerNum, "pub-flood", WorkspaceEvent{
			RepoFingerprint: st.RepoFingerprint,
			Kind:            workspaceEventCompactionBoundary, // also verifies N3 kind whitelist
			FromSession:     fmt.Sprintf("rotating-sess-%02d", i),
			ToSession:       "all",
			Intent:          "request_reply",
			ThreadID:        fmt.Sprintf("rotating-thread-%02d", i),
			TTLHops:         2,
			Body:            fmt.Sprintf("flood message %d", i),
			OriginMsgID:     fmt.Sprintf("flood-orig-%02d", i),
		}); err != nil {
			t.Fatalf("IngestRemoteWorkspaceMessage %d: %v", i, err)
		}
		if i < 5 {
			// Wait past the 5ms wake debounce on early sends so we test rate limiting, not debounce coalescing.
			time.Sleep(15 * time.Millisecond)
		}
	}
	time.Sleep(40 * time.Millisecond)

	if got := len(ls.sentFor("conv-coord-rl")); got == 0 || got > wakeCap {
		t.Fatalf("expected swarm wakes in [1, %d] despite rotating remote FromSession, got %d", wakeCap, got)
	}
	if got := len(ls.sentFor(soloConv)); got == 0 || got > wakeCap {
		t.Fatalf("expected solo wakes in [1, %d] despite rotating remote FromSession, got %d", wakeCap, got)
	}
	// Verify N3: compaction_boundary kind injected by remote sender was coerced to WorkspaceEventMessage and visible on read.
	res, err := mgr.WorkspaceRead(WorkspaceReadRequest{WSKey: repoDir, Limit: 50})
	if err != nil || len(res.Events) != 20 {
		t.Fatalf("expected all 20 remote messages visible (not hidden as compaction_boundary), got len=%d err=%v", len(res.Events), err)
	}
	if res.Events[0].Kind != WorkspaceEventMessage {
		t.Fatalf("expected coerced Kind=%q, got %q", WorkspaceEventMessage, res.Events[0].Kind)
	}
	// Verify B3: single host bucket in soloWakeLog and pruned by reapWorkspaceBus after wake window expires.
	normKey := activeconv.NormalizeWorkspaceKey(repoDir)
	mgr.wsBus.mu.Lock()
	bucketsBefore := len(mgr.wsBus.rooms[normKey].soloWakeLog)
	mgr.wsBus.mu.Unlock()
	if bucketsBefore != 1 {
		t.Fatalf("expected exactly 1 host-keyed bucket in soloWakeLog, got %d", bucketsBefore)
	}
	clockMu.Lock()
	now = now.Add(2 * time.Minute)
	clockMu.Unlock()
	mgr.reapWorkspaceBus(now)
	mgr.wsBus.mu.Lock()
	bucketsAfter := len(mgr.wsBus.rooms[normKey].soloWakeLog)
	mgr.wsBus.mu.Unlock()
	if bucketsAfter != 0 {
		t.Fatalf("expected soloWakeLog pruned to 0 entries after wake window, got %d", bucketsAfter)
	}
	_ = snap
}

func TestWorkspaceBusLastTouchedDirtyAttribution(t *testing.T) {
	ctx := context.Background()
	repoDir := initWorkspaceTestRepo(t)
	wsURI := "file://" + repoDir
	normKey := activeconv.NormalizeWorkspaceKey(repoDir)
	dataDir := t.TempDir()

	ls := newFakeSwarmLS()
	mgr, err := NewManager(ls, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.watchdog.Stop()

	var clockMu sync.Mutex
	now := time.Now().UTC().Truncate(time.Second)
	mgr.SetLineageClockForTests(func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	})

	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Touch Swarm", GoalPurpose: "Track settled touches", CoordinatorConvID: "conv-coord-touch", WorkspaceURIs: []string{wsURI},
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	mems, err := mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-touch",
		Members: []SpawnMemberRequest{
			{Name: "w1", Role: RoleWorker, Brief: "edit file_a"},
			{Name: "v1", Role: RoleVerifier, Brief: "verify", StartParked: true},
		},
	})
	if err != nil {
		t.Fatalf("SpawnMembersMixed: %v", err)
	}
	var w1Conv string
	for _, m := range mems {
		if m.Name == "w1" {
			w1Conv = m.ConversationID
		}
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-touch",
		Name: "t_a", Purpose: "Edit file_a", OwnedPaths: []string{"file_a.go"}, Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "conv-coord-touch", TaskName: "t_a", Assignee: "w1", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "file_a.go"), []byte("package demo\n// by w1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.RecordFileEdit(FileEditHookRequest{
		ConversationID: w1Conv, WorkspacePaths: []string{repoDir}, EditedPath: filepath.Join(repoDir, "file_a.go"),
	}); err != nil {
		t.Fatalf("RecordFileEdit w1: %v", err)
	}

	// Solo 1 claims file_b.go and then releases it; Solo 2 edits file_c.go and expires after 16m.
	solo1 := "conv-solo-release"
	if _, err := mgr.WorkspaceJoin(WorkspaceJoinRequest{
		WSKey: repoDir, CallerConvID: solo1, Label: "solo-one", Paths: []string{"file_b.go"},
	}); err != nil {
		t.Fatalf("WorkspaceJoin solo1: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "file_b.go"), []byte("package demo\n// by solo1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WorkspaceRelease(WorkspaceReleaseRequest{
		WSKey: repoDir, CallerConvID: solo1, Paths: []string{"file_b.go"},
	}); err != nil {
		t.Fatalf("WorkspaceRelease solo1: %v", err)
	}
	solo2 := "conv-solo-expire"
	if _, err := mgr.WorkspaceJoin(WorkspaceJoinRequest{
		WSKey: repoDir, CallerConvID: solo2, Label: "solo-two", Paths: []string{"file_c.go"},
	}); err != nil {
		t.Fatalf("WorkspaceJoin solo2: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "file_c.go"), []byte("package demo\n// by solo2\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "never_touched.txt"), []byte("raw\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Release swarm task lease directly as if settled, then advance 16m so solo2's soft claim expires.
	mgr.pathIndex.ReleaseTask(snap.SwarmID, "t_a")
	clockMu.Lock()
	now = now.Add(16 * time.Minute)
	clockMu.Unlock()
	mgr.reapWorkspaceBus(now)

	dirtyByPath := func() map[string]WorkspaceDirtyFile {
		t.Helper()
		rep, err := mgr.WorkspaceStatus(ctx, WorkspaceStatusRequest{WSKey: repoDir})
		if err != nil {
			t.Fatalf("WorkspaceStatus: %v", err)
		}
		out := make(map[string]WorkspaceDirtyFile, len(rep.DirtyFiles))
		for _, df := range rep.DirtyFiles {
			out[df.Path] = df
		}
		return out
	}

	got := dirtyByPath()
	wantOwnerA := snap.SwarmID + "/@w1"
	if df := got["file_a.go"]; df.Scope != "last_touched" || len(df.Owners) != 1 || df.Owners[0] != wantOwnerA || df.LastTouchedAt == nil {
		t.Fatalf("file_a.go = %+v, want last_touched owner %q", df, wantOwnerA)
	}
	if df := got["file_b.go"]; df.Scope != "last_touched" || len(df.Owners) != 1 || !strings.Contains(df.Owners[0], "solo-one") || df.LastTouchedAt == nil {
		t.Fatalf("file_b.go = %+v, want last_touched solo-one", df)
	}
	if df := got["file_c.go"]; df.Scope != "last_touched" || len(df.Owners) != 1 || !strings.Contains(df.Owners[0], "solo-two") || df.LastTouchedAt == nil {
		t.Fatalf("file_c.go = %+v, want last_touched solo-two", df)
	}
	if df := got["never_touched.txt"]; df.Scope != "unattributed" || len(df.Owners) != 1 || df.Owners[0] != "unattributed" {
		t.Fatalf("never_touched.txt = %+v, want unattributed", df)
	}

	// Simulate dag-runner restart clearing in-memory recentTouches: settled/non-unclaimed swarm task owned_paths still attribute file_a.go.
	mgr.wsBus.mu.Lock()
	clear(mgr.wsBus.rooms[normKey].recentTouches)
	mgr.wsBus.mu.Unlock()
	gotAfterRestart := dirtyByPath()
	if df := gotAfterRestart["file_a.go"]; df.Scope != "last_touched" || len(df.Owners) != 1 || df.Owners[0] != wantOwnerA {
		t.Fatalf("file_a.go after clearing recentTouches = %+v, want retroactive last_touched %q", df, wantOwnerA)
	}

	// Active soft claim takes precedence over last_touched.
	if _, err := mgr.WorkspaceClaim(WorkspaceClaimRequest{
		WSKey: repoDir, CallerConvID: "conv-active-override", Paths: []string{"file_a.go"},
	}); err != nil {
		t.Fatalf("WorkspaceClaim override: %v", err)
	}
	if df := dirtyByPath()["file_a.go"]; df.Scope != "local_soft" {
		t.Fatalf("expected active local_soft to override last_touched, got %+v", df)
	}

	// Past defaultRecentTouchTTL (2h+), both in-memory touches and settled task fallback expire back to unattributed.
	clockMu.Lock()
	now = now.Add(defaultRecentTouchTTL + time.Minute)
	clockMu.Unlock()
	mgr.reapWorkspaceBus(now)
	gotExpired := dirtyByPath()
	for _, p := range []string{"file_a.go", "file_b.go", "file_c.go"} {
		if df := gotExpired[p]; df.Scope != "unattributed" {
			t.Fatalf("expected %s expired to unattributed after 2h TTL, got %+v", p, df)
		}
	}
}
