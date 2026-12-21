package swarm

import (
	"path/filepath"
	"testing"
	"time"
)

func TestCrossSwarmLeaseReleaseWakesConflictClaimAndAutoDispatch(t *testing.T) {
	t.Run("claim_conflict_wakes_coordinator_on_release", func(t *testing.T) {
		repoDir := initTestGitRepo(t)
		wsURI := "file://" + repoDir
		h := newTestHarness(t, withTiming(40*time.Millisecond, 10*time.Millisecond), withIdleWait(true))

		fA := initWSSwarm(h, "conv-a1", "Alpha Holder", "own shared", wsURI)
		fB := initWSSwarm(h, "conv-b1", "Beta Waiter", "wait shared", wsURI)

		ownFileTask(fA, "w1", "v1", "ta", "pkg/shared.go")
		fB.spawnMixed(nil,
			SpawnMemberRequest{Name: "w2", Role: RoleWorker, Brief: "edit shared", StartParked: true},
			SpawnMemberRequest{Name: "v2", Role: RoleVerifier, Brief: "verify", StartParked: true},
		)
		fB.task("tb", "Own shared", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg/shared.go"}
			r.Witnesses = []string{"v2"}
		})
		if _, err := h.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      fB.id,
			CallerConvID: fB.coordConv,
			TaskName:     "tb",
			Assignee:     "w2",
			Witnesses:    []string{"v2"},
		}); err == nil {
			t.Fatal("expected initial ClaimTask conflict on pkg/shared.go")
		}

		// Settling fA releases pkg/shared.go and should wake fB's coordinator via PathReleaseWatcher.
		fA.waitForKickoff("w1")
		fA.complete("ta", "w1", "v1", "finished shared work")

		h.ls.waitSentContains(t, fB.coordConv, "[lease-released]", 4*time.Second)

		rec, err := h.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      fB.id,
			CallerConvID: fB.coordConv,
			TaskName:     "tb",
			Assignee:     "w2",
			Witnesses:    []string{"v2"},
		})
		noErr(t, err, "ClaimTask after release wakeup")
		wantEq(t, rec.Status, TaskStatusActive, "tb status after release")
	})

	t.Run("autodispatch_conflict_dispatches_on_release", func(t *testing.T) {
		repoDir := initTestGitRepo(t)
		wsURI := "file://" + repoDir
		h := newTestHarness(t, withTiming(40*time.Millisecond, 10*time.Millisecond), withIdleWait(true))

		fA := initWSSwarm(h, "conv-a2", "Alpha Holder", "own auto", wsURI)
		fC := h.initSwarm("conv-c2", "Gamma Auto", "auto dispatch", func(r *InitSwarmRequest) {
			b := true
			r.WorkspaceURIs = []string{wsURI}
			r.AutoDispatch = &b
		})

		ownFileTask(fA, "w1", "v1", "ta", "pkg/auto.go")
		fC.spawnMixed(nil,
			SpawnMemberRequest{Name: "w3", Role: RoleWorker, Brief: "edit auto", StartParked: true},
			SpawnMemberRequest{Name: "v3", Role: RoleVerifier, Brief: "verify", StartParked: true},
		)
		fC.task("tc", "Auto own pkg/auto.go", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg/auto.go"}
			r.Witnesses = []string{"v3"}
		})
		if st := fC.state().Tasks["tc"].Status; st == TaskStatusActive {
			t.Fatalf("expected tc not active while fA holds pkg/auto.go, got %s", st)
		}

		fA.waitForKickoff("w1")
		fA.complete("ta", "w1", "v1", "done")

		waitFor(t, 4*time.Second, "tc auto-dispatched after fA release", func() bool {
			tc := fC.state().Tasks["tc"]
			return tc != nil && tc.Status == TaskStatusActive && tc.Assignee == "w3"
		})
	})
}

func TestQueryBlackboardIncludesRecentCompletedHandoff(t *testing.T) {
	repoDir := initTestGitRepo(t)
	wsURI := "file://" + repoDir
	h := newTestHarness(t, withTiming(40*time.Millisecond, 10*time.Millisecond), withIdleWait(true))

	fA := initWSSwarm(h, "conv-bb-a", "Finished Writer", "write contract", wsURI)
	ownFileTask(fA, "w1", "v1", "ta", "pkg/api.go")
	writeTestFile(t, filepath.Join(repoDir, "pkg/api.go"), "package demo\n// uncommitted\n")

	if _, err := h.mgr.PutBlackboardEntry(h.ctx, PutBlackboardRequest{
		SwarmID:      fA.id,
		CallerConvID: fA.coordConv,
		Kind:         BlackboardKindContract,
		Domain:       "api",
		Files:        []string{"pkg/api.go"},
		Title:        "Keep Public API Compatible",
		Body:         "Do not change Foo signature",
		Status:       BlackboardStatusOpen,
	}); err != nil {
		t.Fatal(err)
	}
	fA.waitForKickoff("w1")
	fA.complete("ta", "w1", "v1", "done")
	fA.finish("completed", false)

	fB := initWSSwarm(h, "conv-bb-b", "New Peer", "read contracts", wsURI)

	defaultEntries, err := h.mgr.QueryBlackboard(QueryBlackboardRequest{
		SwarmID:      fB.id,
		CallerConvID: fB.coordConv,
	})
	noErr(t, err, "QueryBlackboard default")
	wantEq(t, len(defaultEntries), 0, "default QueryBlackboard should exclude workspace peers")

	peerEntries, err := h.mgr.QueryBlackboard(QueryBlackboardRequest{
		SwarmID:               fB.id,
		CallerConvID:          fB.coordConv,
		IncludeWorkspacePeers: true,
	})
	noErr(t, err, "QueryBlackboard include peers")
	wantTrue(t, len(peerEntries) == 1 && peerEntries[0].Title == "Keep Public API Compatible", "got peerEntries=%+v", peerEntries)
}
