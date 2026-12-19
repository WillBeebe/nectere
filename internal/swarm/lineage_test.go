package swarm

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
	swarmruntime "github.com/WillBeebe/nectere/internal/swarm/runtime"
	"github.com/WillBeebe/nexum/v3/nex"
)

func setupLineageRoot(h *testHarness, coord, title, purpose, owned string, mod ...func(*InitSwarmRequest)) (*swarmFixture, *MemberRecord, *MemberRecord, *MemberRecord) {
	h.t.Helper()
	s0 := h.initSwarm(coord, title, purpose, mod...)
	va, vg := s0.spawnDualVerifiers()
	w1 := s0.spawn("w1", RoleWorker, "")
	s0.task("t1", "delegate "+owned, func(r *CreateTaskRequest) { r.OwnedPaths = []string{owned} })
	s0.claim("t1", "w1")
	return s0, w1, va, vg
}

// 1. TestFinishSwarm_AllowsAncestorCoordinator
func TestFinishSwarm_AllowsAncestorCoordinator(t *testing.T) {
	h := newFastHarness(t)
	s0, _, _, _ := setupLineageRoot(h, "conv-root-coord", "Root S0", "Root goal", "pkg/**", func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{"file:///tmp/ws"}
	})

	s1 := s0.sprout("w1", "t1", "Child S1")
	w2 := s1.spawn("w2", RoleWorker, "")
	s1.task("c1", "Delegate to S2", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/sub/**"} })
	s1.claim("c1", "w2")

	s2 := h.initSwarm(w2.ConversationID, "Grandchild S2", "Grandchild S2 goal")

	_, err := h.mgr.FinishSwarmWithOptions(h.ctx, s2.id, "conv-stranger", SwarmStatusCancelled, true)
	wantErr(t, err)

	finRoot, err := h.mgr.FinishSwarmWithOptions(h.ctx, s1.id, s0.coordConv, SwarmStatusCancelled, true)
	noErr(t, err, "ancestor FinishSwarm S1")
	wantEq(t, finRoot.Status, SwarmStatusCancelled, "S1 status")
	s2Snap, ok := h.mgr.GetSwarm(s2.id)
	wantTrue(t, ok && s2Snap.Status == SwarmStatusPruned, "expected S2 cascade-pruned, got %+v", s2Snap)

	for _, cid := range []string{s1.id, s2.id} {
		ls, err := h.mgr.getLiveShallow(cid)
		noErr(t, err, "getLiveShallow", cid)
		isNil := !ls.residency.Snapshot().Resident
		wantTrue(t, isNil, "expected terminal child swarm %s stores to be closed (nil)", cid)
	}
}

// 2. TestNestedChildSwarm
func TestNestedChildSwarm(t *testing.T) {
	h := newFastHarness(t)
	repoDir := initTestGitRepo(t, "README.md")

	rootCoord := "conv-nested-root"
	s0 := h.initSwarm(rootCoord, "Parent Swarm", "Implement feature with nested child swarm", func(r *InitSwarmRequest) {
		r.DefaultWitnessStrategy = "cross_family"
		r.DefaultWitnessCount = 2
		r.WorkspaceURIs = []string{"file://" + repoDir}
	})
	va, vg := s0.spawnDualVerifiers()
	w1 := s0.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.Workspace = WorkspaceWorktree
		r.Brief = "Work on pkg/a and delegate subwork"
	})
	s0.task("t1", "Build pkg/a", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/a/**"} })
	s0.claim("t1", "w1")

	// w1 sprouts S1 without explicit parent_swarm_id / parent_task_name -> auto-inferred.
	s1 := h.initSwarm(w1.ConversationID, "Child Swarm S1", "Implement pkg/a sub-module")
	wantTrue(t, s1.snap.Lineage != nil && s1.snap.Lineage.ParentSwarmID == s0.id &&
		s1.snap.Lineage.ParentTaskName == "t1" && s1.snap.Lineage.Depth == 1, "unexpected child lineage: %+v", s1.snap.Lineage)

	mems := h.mgr.MembershipsForConversation(w1.ConversationID)
	wantTrue(t, len(mems) == 2 && mems[0].SwarmID == s0.id && mems[0].Depth == 0 &&
		mems[1].SwarmID == s1.id && mems[1].Depth == 1, "expected [S0(d=0), S1(d=1)], got %+v", mems)

	s1.task("c1", "Implement sub.go", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/a/sub.go"} })

	// ResolveTargetSwarm all 4 precedence steps.
	stepCases := []struct {
		name, caller, explicit, tool, action, taskName, wantSwarm string
		wantErr                                                   bool
	}{
		{"Step1_EnrolledExplicit", w1.ConversationID, s0.id, "nex_board_post", "", "", s0.id, false},
		{"Step1_ReadOnlyExplicit", "conv-observer", s1.id, "nex_swarm_status", "", "", s1.id, false},
		{"Step1_AncestorPrune", rootCoord, s1.id, "nex_worker_manage", "prune", "", s1.id, false},
		{"Step1_StrangerWrite", "conv-stranger", s1.id, "nex_worker_manage", "prune", "", "", true},
		{"Step2_UniqueTaskC1", w1.ConversationID, "", "nex_board_post", "", "c1", s1.id, false},
		{"Step2_UniqueTaskT1", w1.ConversationID, "", "nex_board_post", "", "t1", s0.id, false},
		{"Step3_CoordOnlyTool", w1.ConversationID, "", "nex_task_create", "", "", s1.id, false},
		{"Step3_WorkReport", w1.ConversationID, "", "nex_work_report", "", "", s0.id, false},
		{"Step4_AmbiguousMulti", w1.ConversationID, "", "nex_board_post", "", "", "", true},
		{"Step4_SingleActive", rootCoord, "", "nex_board_post", "", "", s0.id, false},
	}
	for _, tc := range stepCases {
		got, err := h.mgr.ResolveTargetSwarm(tc.caller, tc.explicit, tc.tool, tc.action, tc.taskName, "")
		if tc.wantErr {
			wantErr(t, err)
		} else {
			noErr(t, err, tc.name)
			wantEq(t, got, tc.wantSwarm, tc.name)
		}
	}

	// ReportWork on parent t1 while S1 active must fail when AutoFinishChildren==false.
	_, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID: s0.id, CallerConvID: w1.ConversationID, TaskName: "t1", Content: "premature report", Summary: "premature",
	})
	wantErr(t, err)

	// Spawn nested worktree child worker cw1 in S1, commit change, merge back into w1's worktree.
	cw1 := s1.spawn("cw1", RoleWorker, "", func(r *SpawnMemberRequest) { r.Workspace = WorkspaceWorktree })
	wantTrue(t, cw1.Worktree != nil, "expected cw1 isolated child worktree")
	writeTestFile(t, filepath.Join(cw1.Worktree.Path, "pkg", "a", "sub.go"), "package a\n")
	gitRun(t, cw1.Worktree.Path, "add", "pkg/a/sub.go")
	gitRun(t, cw1.Worktree.Path, "commit", "-m", "add sub.go")

	mergedInfo, err := h.mgr.MergeChildWorktree(h.ctx, s1.id, w1.ConversationID, "cw1", "")
	noErr(t, err, "MergeChildWorktree")
	wantTrue(t, mergedInfo.MergedCommit != "", "expected MergedCommit populated")
	_, statErr := os.Stat(filepath.Join(w1.Worktree.Path, "pkg", "a", "sub.go"))
	noErr(t, statErr, "merged sub.go in w1 worktree")

	// Execute c1 in S1 with lazy inherited cross-family verifiers from S0.
	claimedC1 := s1.claim("c1", "cw1")
	wantEq(t, len(claimedC1.RequiredWitnesses), 2, "lazy cross-family witnesses on c1")
	s1.report("cw1", "c1", "Implemented pkg/a/sub.go and verified.")
	s1.review(va.ConversationID, "c1", false, "Verified sub.go cleanly.")
	s1.review(vg.ConversationID, "c1", false, "Verified sub.go cleanly.")
	s1.resolve("c1", "accept", "approved by both families")

	repT1 := s0.report("w1", "t1", "Completed pkg/a via child swarm S1.", func(r *ReportWorkRequest) {
		r.Summary = "t1 done with child rollup"
		r.AutoFinishChildren = true
	})
	wantTrue(t, repT1.ReportAttestation != nil && len(repT1.ReportAttestation.MetadataHash) == 64, "attestation %+v", repT1.ReportAttestation)
	wantTrue(t, len(repT1.ChildRollupDigests) == 1 && repT1.ChildRollupDigests[0] == repT1.ReportAttestation.MetadataHash,
		"ChildRollupDigests=%v vs %s", repT1.ChildRollupDigests, repT1.ReportAttestation.MetadataHash)
	s0.review(va.ConversationID, "t1", false, "Parent t1 verified with child rollup.")
	s0.review(vg.ConversationID, "t1", false, "Parent t1 verified with child rollup.")
	s0.resolve("t1", "accept", "all verified")

	treeRep := s0.verifyTree(false)
	wantTrue(t, treeRep.AllVerified && treeRep.DelegationVerified && treeRep.CrossTreeIndependent && len(treeRep.Children) == 1,
		"expected verified tree with 1 child, got %+v", treeRep)
	treeNode, err := h.mgr.BuildSwarmTreeSummary(s0.id)
	noErr(t, err, "BuildSwarmTreeSummary")
	wantTrue(t, treeNode.Summary.Depth == 0 && len(treeNode.Children) == 1 &&
		treeNode.Children[0].Summary.Depth == 1 && treeNode.Children[0].Summary.ParentTaskName == "t1",
		"unexpected BuildSwarmTreeSummary: %+v", treeNode)
}

// 3. TestDelegationGrant
func TestDelegationGrant(t *testing.T) {
	h := newFastHarness(t)
	s0, _, _, _ := setupLineageRoot(h, "conv-grant-root", "Grant Root", "Test delegation grants", "src/**", func(r *InitSwarmRequest) {
		r.Recursion = &RecursionPolicy{MaxDepth: 4, MaxChildrenPerNode: 5, DefaultChildShareBps: 2500, AllowParallelBranch: true}
		r.TTLSeconds = 120
	})

	s1 := s0.sprout("w1", "t1", "Grant Child", func(r *InitSwarmRequest) {
		r.PathEnvelope = []string{"src/a/**"}
		r.Recursion = &RecursionPolicy{MaxDepth: 10, MaxChildrenPerNode: 20, AllowParallelBranch: false}
	})
	grant := s1.snap.Lineage.DelegationGrant
	wantTrue(t, grant != nil && len(grant.Nonce) == 32 && grant.IssuedAtUTC != "" && grant.ExpiresAtUTC != "", "grant=%+v", grant)
	wantEq(t, grant.ParentAuthorityPub.ID(), grant.ParentAuthority, "ParentAuthorityPub ID")
	wantTrue(t, grant.Policy.MaxDepth == 4 && grant.Policy.MaxChildrenPerNode == 5 &&
		grant.Policy.DefaultChildShareBps == 2500 && !grant.Policy.AllowParallelBranch, "narrowed policy=%+v", grant.Policy)

	now := time.Now().UTC()
	noErr(t, VerifyDelegationGrant(grant, &grant.ParentAuthorityPub, now), "VerifyDelegationGrant")
	noErr(t, VerifyGrantChain(s1.snap.Lineage.GrantChain, grant, &grant.ParentAuthorityPub, now), "VerifyGrantChain")
	wantErr(t, VerifyDelegationGrant(grant, nil, now.Add(10*time.Minute)))

	tampered := *grant
	tampered.PathEnvelope = []string{"**"}
	wantErr(t, VerifyDelegationGrant(&tampered, nil, now))

	ls1, err := h.mgr.getLiveShallow(s1.id)
	noErr(t, err, "getLiveShallow s1")
	stores1, _, rel1, err := ls1.residency.Acquire()
	noErr(t, err, "acquireSwarmStores s1")
	defer rel1()
	plan1, err := stores1.Goals.View(s1.snap.NexumGoalID)
	noErr(t, err, "Goals.View s1")
	wantEq(t, plan1.Spec.ConstraintsHash, DelegationGrantHash(*grant), "ConstraintsHash")
}

// 4. TestCrossTreeWitnessIndependence
func TestCrossTreeWitnessIndependence(t *testing.T) {
	h := newFastHarness(t)
	s0 := h.initSwarm("conv-indep-root", "Indep Root", "Cross-tree test")
	va, _ := s0.spawnDualVerifiers()
	w1 := s0.spawn("w1", RoleWorker, "")
	s0.task("t1", "p1", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"a/**"} })

	for _, req := range []ClaimTaskRequest{
		{SwarmID: s0.id, CallerConvID: w1.ConversationID, TaskName: "t1", Witness: "ver-opus"},
		{SwarmID: s0.id, CallerConvID: w1.ConversationID, TaskName: "t1", Witnesses: []string{"ver-opus"}},
	} {
		_, err := h.mgr.ClaimTask(req)
		wantErr(t, err)
	}
	s0.claim("t1", "w1", func(r *ClaimTaskRequest) { r.Witness = "ver-opus" })

	s1 := s0.sprout("w1", "t1", "No-Inherit Child", func(r *InitSwarmRequest) { r.InheritVerifiers = boolPtr(false) })
	_, err := h.mgr.CreateTask(CreateTaskRequest{
		SwarmID: s1.id, CallerConvID: w1.ConversationID, Name: "bad_coord_wit", Purpose: "fail",
		OwnedPaths: []string{"a/x.go"}, Witnesses: []string{RoleCoordinator},
	})
	wantErr(t, err)

	cw1 := s1.spawn("cw1", RoleWorker, "")
	s1.task("c1", "c1", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"a/1.go"} })
	for _, wit := range []string{"", RoleCoordinator} {
		_, err := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: s1.id, CallerConvID: w1.ConversationID, TaskName: "c1", Assignee: "cw1", Witness: wit})
		wantErr(t, err)
	}

	h.ls.locked(func() { h.ls.nextStartConvID = va.ConversationID })
	_, err = h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{SwarmID: s1.id, CallerConvID: w1.ConversationID, Name: "evil-worker", Role: RoleWorker, Brief: "reuse"})
	wantErr(t, err)

	h.ls.locked(func() { h.ls.nextStartConvID = cw1.ConversationID })
	s1.spawn("same-conv-ver", RoleVerifier, "", parked)
	_, err = h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: s1.id, CallerConvID: w1.ConversationID, TaskName: "c1", Assignee: "cw1", Witness: "same-conv-ver"})
	wantErr(t, err)
}

// 5. TestInheritedVerifierNotKilledOnChildFinish
func TestInheritedVerifierNotKilledOnChildFinish(t *testing.T) {
	h := newFastHarness(t, withFed())
	s0 := h.initSwarm("conv-detach-root", "Detach Root", "Detach test")
	va := s0.spawn("ver-local", RoleVerifier, "opus-high", func(r *SpawnMemberRequest) { r.StartParked = true })
	vr := s0.spawn("ver-remote", RoleVerifier, "pro", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-1"
		r.StartParked = true
	})
	brainDir := filepath.Join(h.dir, "brain")
	h.mgr.SetBrainDirForTests(brainDir)
	writeTestFile(t, filepath.Join(brainDir, va.ConversationID, ".system_generated", "logs", "transcript.jsonl"), "{\"step\":1}\n")

	s0.spawn("w1", RoleWorker, "")
	s0.task("t1", "p1", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"p/**"} })
	s0.claim("t1", "w1")

	s1 := s0.sprout("w1", "t1", "Child Detach", func(r *InitSwarmRequest) {
		r.DefaultWitnessStrategy = "cross_family"
		r.DefaultWitnessCount = 2
	})
	cw1 := s1.spawn("cw1", RoleWorker, "")
	s1.task("c1", "c1", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"p/a.go"} })
	s1.claim("c1", "cw1")

	kRes, err := h.mgr.KillMember(h.ctx, s1.id, s1.coordConv, "ver-local", false)
	noErr(t, err, "KillMember inherited ver-local")
	wantEq(t, kRes.ArchivedTranscript, "", "detached verifier transcript archival")
	wantTrue(t, !slices.Contains(h.ls.cancelledList(), va.ConversationID), "inherited ver-local must not be cancelled")
	_, statErr := os.Stat(activeconv.ShardPath(h.dir, va.ConversationID))
	noErr(t, statErr, "active_convs shard for ver-local")

	s1.finish(SwarmStatusCancelled, true)
	wantTrue(t, !slices.Contains(h.ls.cancelledList(), va.ConversationID), "ver-local must not be cancelled on child FinishSwarm")
	wantTrue(t, slices.Contains(h.ls.cancelledList(), cw1.ConversationID), "owned cw1 should be cancelled")
	closed := h.fed.closedList()
	wantTrue(t, !slices.Contains(closed, s1.id+":"+vr.Name) && !slices.Contains(closed, s0.id+":"+vr.Name),
		"inherited remote verifier closed prematurely: %v", closed)

	meta, ok, rErr := activeconv.ReadConvMeta(h.dir, va.ConversationID)
	wantTrue(t, rErr == nil && ok && len(meta.Swarms) == 1 && meta.Swarms[0].SwarmID == s0.id,
		"expected ver-local active_convs to retain S0 only, got ok=%v err=%v meta=%+v", ok, rErr, meta)

	s0.finish(SwarmStatusCancelled, true)
	wantTrue(t, slices.Contains(h.ls.cancelledList(), va.ConversationID), "root finish should cancel owned ver-local")
	wantTrue(t, slices.Contains(h.fed.closedList(), s0.id+":"+vr.Name), "root finish should close owned ver-remote")
}

// 6. TestLazyVerifierPoolAndAutoScale
func TestLazyVerifierPoolAndAutoScale(t *testing.T) {
	h := newFastHarness(t)
	s0, _, va, vg := setupLineageRoot(h, "conv-pool-root", "Pool Root", "Lazy verifier pool test", "x/**", func(r *InitSwarmRequest) {
		r.DefaultWitnessStrategy = "cross_family"
		r.DefaultWitnessCount = 2
	})

	s1 := s0.sprout("w1", "t1", "Lazy Child")
	wantEq(t, len(s1.snap.Members), 1, "no eager verifier copy")
	wantEq(t, s1.snap.Lineage.VerifierPoolSwarmID, s0.id, "VerifierPoolSwarmID")

	s1.spawn("cw1", RoleWorker, "")
	s1.task("c1", "c1", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"x/1.go"} })
	s1.claim("c1", "cw1")
	ls1 := s1.live()
	_, _, hasKey, _ := ls1.vault.Identity(va.Name)
	wantTrue(t, !hasKey, "child vault must not hold pool verifier %s private key", va.Name)

	s1.report("cw1", "c1", "done")
	s1.review(va.ConversationID, "c1", false, "signed via S0 vault")
	s1.review(vg.ConversationID, "c1", false, "signed via S0 vault")
	pr := s1.verifyProofs(false)
	wantTrue(t, pr.AllVerified, "expected pool-signed child proofs verified: %+v", pr)

	h.mgr.latencyTracker = NewLatencyTracker()
	h.mgr.LatencyTracker().Record("anthropic", 3000*time.Millisecond)
	h.mgr.LatencyTracker().Record("google", 500*time.Millisecond)
	models := []string{
		resolveAutoModelWithLatency(RoleVerifier, 4, 0, 3, "", h.mgr.LatencyTracker()),
		resolveAutoModelWithLatency(RoleVerifier, 4, 1, 3, "", h.mgr.LatencyTracker()),
		resolveAutoModelWithLatency(RoleVerifier, 4, 2, 3, "", h.mgr.LatencyTracker()),
	}
	wantStdGoogle := ModelForCostTier(CostTierStandard)
	wantTrue(t, models[0] == "opus-low" && models[1] == "opus-low" && models[2] == wantStdGoogle, "2:1 ratio=%v (want google=%q)", models, wantStdGoogle)

	ls1.mu.Lock()
	mutateMemberForTest(ls1, va.Name, func(member *MemberRecord) { member.ReviewsCompleted = VerifierRotationThreshold - 1 })
	ls1.mu.Unlock()
	s1.task("c2", "c2", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"x/2.go"} })
	s1.claim("c2", "cw1")
	s1.report("cw1", "c2", "done2")
	s1.review(va.ConversationID, "c2", false, "10th review")
	s1Snap := s1.state()
	wantTrue(t, s1Snap.Members[va.Name].NeedsRotation && s1Snap.Members[va.Name].ReviewsCompleted == VerifierRotationThreshold,
		"NeedsRotation=%+v", s1Snap.Members[va.Name])

	h.mgr.QuotaController().UpdateFromModels([]lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_PRO", Label: "Gemini Pro", QuotaKnown: true, QuotaPct: 1.0, Disabled: true},
		{ModelEnum: "MODEL_CLAUDE_OPUS_HIGH", Label: "Claude Opus (High)", QuotaKnown: true, QuotaPct: 90.0},
	})
	ls0 := s0.live()
	ls0.treeTracker.AdjustPoolVerifierInFlight(s0.id, va.Name, 6)
	ls0.treeTracker.AdjustPoolVerifierInFlight(s0.id, vg.Name, 6)
	h.mgr.autoScalePoolVerifierAsync(s0.id, "google")
	h.mgr.autoScalePoolVerifierAsync(s0.id, "anthropic")

	countFamily := func(fam string) int {
		n := 0
		for _, m := range s0.state().Members {
			if m != nil && m.Role == RoleVerifier && m.State != MemberStateKilled && m.ModelFamily == fam {
				n++
			}
		}
		return n
	}
	wantEq(t, countFamily("anthropic"), 2, "auto-scaled anthropic verifiers")
	wantEq(t, countFamily("google"), 1, "skipped frozen google verifier")
	h.mgr.autoScalePoolVerifierAsync(s0.id, "anthropic")
	wantEq(t, countFamily("anthropic"), 2, "30s cooldown skip")
}

// 7. TestMultiSwarmMarkWaitAndStopGuard
func TestMultiSwarmMarkWaitAndStopGuard(t *testing.T) {
	h := newFastHarness(t)
	// Exercise the guard before a delivered wake clears WaitingExplicit.
	// Keep real delivery enabled so we can also verify the parent wake.
	guardChecked := make(chan struct{})
	release := sync.OnceFunc(func() { close(guardChecked) })
	defer release()
	h.mgr.waker.SetObserver(func(o swarmruntime.WakeObservation) {
		if o.MemberName == "w1" && o.Kind == swarmruntime.WakeDelivered {
			<-guardChecked
		}
		h.mgr.onWakeObservation(o)
	})
	s0, w1, va, _ := setupLineageRoot(h, "conv-mw-root", "MW Root", "Multi-swarm wait test", "m/**")
	s1 := s0.sprout("w1", "t1", "MW Child")

	cont, reason := h.mgr.CheckStopGuard(w1.ConversationID)
	wantTrue(t, cont && !strings.Contains(reason, "TaskLease \"t1\""), "cont=%v reason=%q", cont, reason)

	s0.post(RoleCoordinator, "@w1 check parent urgent note")
	wRes, err := h.mgr.MarkWaitMulti(w1.ConversationID, "all", "")
	noErr(t, err, "MarkWaitMulti 1")
	wantTrue(t, !wRes.Parked, "expected refusal on unread @w1 mention")

	wRes, err = h.mgr.MarkWaitMulti(w1.ConversationID, "all", "")
	noErr(t, err, "MarkWaitMulti 2")
	wantTrue(t, wRes.Parked, "expected clean park, got %+v", wRes)
	wantTrue(t, s0.state().Members["w1"].WakeMode == WakeModeMentions && s0.state().Members["w1"].WaitingExplicit, "s0 w1 wake mode")
	wantTrue(t, s1.state().Members[RoleCoordinator].WakeMode == WakeModeEvents && s1.state().Members[RoleCoordinator].WaitingExplicit, "s1 coord wake mode")
	cont, reason = h.mgr.CheckStopGuard(w1.ConversationID)
	wantTrue(t, !cont, "CheckStopGuard while parked: %q", reason)

	s0.post(RoleCoordinator, "@w1 urgent abort")
	cont, reason = h.mgr.CheckStopGuard(w1.ConversationID)
	wantTrue(t, cont && strings.Contains(reason, "urgent abort"), "post-wait mention: cont=%v reason=%q", cont, reason)
	release()

	h.ls.waitSentContains(t, w1.ConversationID, fmt.Sprintf("[Nectere Wake swarm=%s (", s0.id), time.Second)

	cw1 := s1.spawn("cw1", RoleWorker, "")
	s0.post(RoleCoordinator, "@w1 parent delta first")
	s1.post(cw1.ConversationID, "@coordinator child delta second")
	delta := h.mgr.BuildPreInvocationDelta(w1.ConversationID)
	idxP := strings.Index(delta, fmt.Sprintf("swarm_id=%q", s0.id))
	idxC := strings.Index(delta, fmt.Sprintf("swarm_id=%q", s1.id))
	wantTrue(t, idxP >= 0 && idxC >= 0 && idxP < idxC, "expected parent delta before child delta:\n%s", delta)

	for i := 0; i < 10; i++ {
		sub := h.initSwarm(fmt.Sprintf("conv-cap-coord-%d", i), fmt.Sprintf("Cap Root %d", i), "Cap test")
		lsSub, _ := h.mgr.getLiveShallow(sub.id)
		lsSub.mu.Lock()
		members := lsSub.aggregate.Members()
		members[va.Name] = &MemberRecord{
			Name: va.Name, Role: RoleVerifier, ConversationID: va.ConversationID, PublicID: va.PublicID,
			State: MemberStateWaiting, Inherited: true,
		}
		lsSub.aggregate.RestoreMembers(members)
		_, _ = h.mgr.appendBoardLocked(lsSub, BoardEntry{Kind: BoardKindChat, Action: "post", Author: RoleCoordinator, Mentions: []string{va.Name}, Text: "@ver-opus ping"})
		lsSub.mu.Unlock()
		h.mgr.addConvMembership(va.ConversationID, ConvMembership{SwarmID: sub.id, MemberName: va.Name, Role: RoleVerifier, Depth: 1})
	}
	wantTrue(t, strings.Count(h.mgr.BuildPreInvocationDelta(va.ConversationID), "<nectere_board_delta ") <= 8, "8-swarm cap exceeded")
}

// 8. TestWatchdogSkipsDelegatedActiveTask
func TestWatchdogSkipsDelegatedActiveTask(t *testing.T) {
	h := newFastHarness(t)
	wantTrue(t, defaultWitnessStallTimeout == 45*time.Second && defaultWitnessEscalateTimeout == 90*time.Second, "default witness timeouts")

	s0 := h.initSwarm("conv-wd-root", "WD Root", "Watchdog delegation test")
	s0.spawnDualVerifiers()
	s0.spawn("w1", RoleWorker, "")
	w2 := s0.spawn("w2", RoleWorker, "")
	s0.task("t_deleg", "delegated", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"d1/**"} })
	s0.task("t_plain", "plain", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"d2/**"} })
	s0.claim("t_deleg", "w1")
	s0.claim("t_plain", "w2")
	s0.sprout("w1", "t_deleg", "WD Child")

	ls0 := s0.live()
	old := time.Now().UTC().Add(-2 * time.Minute)
	ls0.mu.Lock()
	mutateTaskForTest(ls0, "t_deleg", func(task *TaskRecord) { task.UpdatedAt = old })
	mutateTaskForTest(ls0, "t_plain", func(task *TaskRecord) { task.UpdatedAt = old })
	mutateMemberForTest(ls0, "w1", func(member *MemberRecord) { member.LastActiveAt = old })
	mutateMemberForTest(ls0, "w2", func(member *MemberRecord) { member.LastActiveAt = old })
	ls0.mu.Unlock()

	_, _, _, stalledActive := h.mgr.collectWatchdogState(45*time.Second, 30*time.Second)
	wantTrue(t, !slices.ContainsFunc(stalledActive, func(sa stalledActiveTask) bool { return sa.taskName == "t_deleg" }),
		"watchdog must skip delegated t_deleg")
	wantTrue(t, slices.ContainsFunc(stalledActive, func(sa stalledActiveTask) bool { return sa.taskName == "t_plain" }),
		"watchdog should flag t_plain: %+v", stalledActive)

	ws := lsclient.WaitingStep{
		ConversationID: w2.ConversationID, TrajectoryID: "traj-w2", StepIndex: 7, Kind: "ask_question",
		Questions: []lsclient.AskQuestionEntry{{Question: "Proceed?", Options: []lsclient.AskQuestionOption{{ID: "opt1", Text: "Yes"}}}},
	}
	h.mgr.watchdog.answerWorkerQuestions(h.ctx, watchedMember{swarmID: s0.id, swarmGoal: "test", memberName: "w2", convID: w2.ConversationID}, ws)
	var supMsgID string
	for _, m := range h.ls.sentAll() {
		if strings.HasPrefix(m.ClientMessageID, "nectere-supervise-") {
			supMsgID = m.ClientMessageID
		}
	}
	wantTrue(t, supMsgID != "" && strings.Contains(supMsgID, s0.id) && strings.Contains(supMsgID, "-7-"),
		"deterministic ClientMessageID=%q", supMsgID)
}

// 9. TestIdleTTLResetsOnProgressAndPausesWhileQueued
func TestIdleTTLResetsOnProgressAndPausesWhileQueued(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	h := newFastHarness(t, withStoppedWatchdog(), withClock(t0))

	s0, w1, _, _ := setupLineageRoot(h, "conv-ttl-root", "TTL Root", "Test idle and hard TTL", "ttl/**", func(r *InitSwarmRequest) {
		r.Recursion = &RecursionPolicy{AllowParallelBranch: true, IdleTTLSeconds: 60}
	})

	s1 := s0.sprout("w1", "t1", "Idle Child", func(r *InitSwarmRequest) { r.IdleTTLSeconds = 60 })
	h.advance(40 * time.Second)
	wantEq(t, len(h.mgr.CheckChildSwarmTTLs(h.ctx, h.now())), 0, "40s not expired")

	h.ls.setStepCount(w1.ConversationID, 5)
	h.mgr.touchSubtreeActivity(s1.id, h.now())
	h.advance(40 * time.Second)
	wantEq(t, len(h.mgr.CheckChildSwarmTTLs(h.ctx, h.now())), 0, "idle reset")

	cwVote := s1.spawn("cw-vote", RoleWorker, "", parked)
	ac := s1.openAccord("g_pause", "pause gate", []string{cwVote.Name}, []AccordOptionSpec{{ID: "go", Title: "Go"}, {ID: "stop", Title: "Stop"}})
	s1.task("c_queued", "waiting gate", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"ttl/q.go"}
		r.GateDependencies = []TaskGateDepSpec{{GateID: ac.GateID, RequiredPhase: nex.AccordPhaseDecided, OptionID: "go"}}
	})

	h.advance(120 * time.Second)
	wantEq(t, len(h.mgr.CheckChildSwarmTTLs(h.ctx, h.now())), 0, "idle TTL pauses while queued")

	s1.vote(cwVote.ConversationID, ac.GateID, "go", nex.BallotApprove, "go")
	s1.resolveAccord(ac.GateID, "")
	h.mgr.CheckChildSwarmTTLs(h.ctx, h.now())
	h.advance(65 * time.Second)
	wantTrue(t, slices.Contains(h.mgr.CheckChildSwarmTTLs(h.ctx, h.now()), s1.id), "expected S1 reaped after 65s unqueued idle")
	s1Snap := s1.state()
	wantTrue(t, s1Snap.Status == SwarmStatusPruned && s1Snap.PruneReason == "idle_ttl_expired", "s1=%+v", s1Snap)

	s2 := s0.sprout("w1", "t1", "Hard TTL Child", func(r *InitSwarmRequest) {
		r.TTLSeconds = 30
		r.IdleTTLSeconds = 600
	})
	h.advance(20 * time.Second)
	h.mgr.touchSubtreeActivity(s2.id, h.now())
	h.advance(15 * time.Second)
	wantTrue(t, slices.Contains(h.mgr.CheckChildSwarmTTLs(h.ctx, h.now()), s2.id), "expected S2 hard TTL reap")
	s2Snap := s2.state()
	wantTrue(t, s2Snap.Status == SwarmStatusPruned && s2Snap.PruneReason == "ttl_expired", "s2=%+v", s2Snap)
}

// 10. TestSharedRootTreeBudgetNoDepthDecay
func TestSharedRootTreeBudgetNoDepthDecay(t *testing.T) {
	h := newFastHarness(t, withStoppedWatchdog())
	s0 := h.initSwarm("conv-bud-root", "Budget Root", "Shared root budget pool", func(r *InitSwarmRequest) {
		r.Budget = &TreeBudget{MaxTokens: 1000, MaxWeightedUnits: 100}
		r.Recursion = &RecursionPolicy{AllowParallelBranch: true}
	})
	s0.spawnDualVerifiers()
	w1 := s0.spawn("w1", RoleWorker, "")
	s0.task("t1", "p1", func(r *CreateTaskRequest) { r.CostTier = CostTierCritical; r.OwnedPaths = []string{"b/**"} })
	s0.claim("t1", "w1")

	s1 := s0.sprout("w1", "t1", "D1")
	s1.spawn("w2", RoleWorker, "")
	s1.task("t2", "p2", func(r *CreateTaskRequest) { r.CostTier = CostTierStandard; r.OwnedPaths = []string{"b/2/**"} })
	s1.claim("t2", "w2")

	s2 := s1.sprout("w2", "t2", "D2")
	w3 := s2.spawn("w3", RoleWorker, "")
	s2.task("t3", "p3", func(r *CreateTaskRequest) { r.CostTier = CostTierTrivial; r.OwnedPaths = []string{"b/2/3/**"} })
	s2.claim("t3", "w3")

	s3 := s2.sprout("w3", "t3", "D3")
	wantEq(t, s3.snap.Budget.OptionalCapTokens, uint64(0), "no depth decay")
	wantEq(t, s0.live().treeTracker.BudgetSnapshot().UsedWeightedUnits, 11, "critical+standard+trivial units")

	h.ls.setUsage(w3.ConversationID, 500, 150)
	h.mgr.RecordRemoteTokenUsage(s3.id, "comlink:remote-1", 200)
	h.mgr.pollTreeBudgets(h.ctx)
	h.mgr.pollTreeBudgets(h.ctx)
	entries, _, _ := h.mgr.ReadBoard(s0.id, s0.coordConv, 0, "", "", "", 100)
	warnCount := 0
	for _, e := range entries {
		if e.Action == "budget_warning_80" {
			warnCount++
		}
	}
	wantEq(t, warnCount, 1, "one-shot budget_warning_80")

	h.ls.setUsage(w1.ConversationID, 200, 0)
	h.mgr.pollTreeBudgets(h.ctx)
	s0.task("t_over", "over", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"over/**"} })
	_, err := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.id, CallerConvID: s0.coordConv, TaskName: "t_over", Assignee: "w1"})
	wantErr(t, err)

	r2 := h.initSwarm("conv-bud2-root", "Bud2", "Baseline test", func(r *InitSwarmRequest) {
		r.Budget = &TreeBudget{MaxTokens: 10000}
	})
	r2.spawnDualVerifiers()
	wb := r2.spawn("wb", RoleWorker, "")
	h.ls.setUsage(wb.ConversationID, 4000, 0)
	_ = h.mgr.UsageTracker().Aggregate(h.ctx, h.ls, map[string]string{wb.ConversationID: wb.ConversationID})
	r2.task("tb", "tb", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"z/**"} })
	r2.claim("tb", "wb")
	c2 := r2.sprout("wb", "tb", "CapChild", func(r *InitSwarmRequest) { r.BudgetShare = 1000 })
	wantTrue(t, c2.snap.Budget.BaselineTokens == 4000 && c2.snap.Budget.OptionalCapTokens == 1000, "budget=%+v", c2.snap.Budget)
	lsC2 := c2.live()
	exc, _ := lsC2.treeTracker.IsBudgetExceeded(c2.id, h.mgr.UsageTracker())
	wantTrue(t, !exc, "not exceeded at baseline")
	h.ls.setUsage(wb.ConversationID, 5100, 0)
	_ = h.mgr.UsageTracker().Aggregate(h.ctx, h.ls, map[string]string{wb.ConversationID: wb.ConversationID})
	exc, _ = lsC2.treeTracker.IsBudgetExceeded(c2.id, h.mgr.UsageTracker())
	wantTrue(t, exc, "exceeded once delta >= OptionalCapTokens")
}

// 11. TestUniqueMemberSlotReservationRollback
func TestUniqueMemberSlotReservationRollback(t *testing.T) {
	h := newFastHarness(t)
	s0 := h.initSwarm("conv-slot-root", "Slot Root", "Slot reservation rollback test", func(r *InitSwarmRequest) {
		r.Recursion = &RecursionPolicy{MaxTreeMembers: 3}
	})
	ls0 := s0.live()

	h.ls.locked(func() { h.ls.failStartCascade = true })
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, _ = h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
				SwarmID: s0.id, CallerConvID: s0.coordConv, Name: fmt.Sprintf("fail-%d", idx), Role: RoleWorker, Brief: "fail",
			})
		}(i)
	}
	wg.Wait()
	wantEq(t, ls0.treeTracker.PendingSlotCount(), 0, "PendingSlotCount")
	wantEq(t, ls0.treeTracker.UniqueMemberCount(), 1, "UniqueMemberCount after failures")

	h.ls.locked(func() { h.ls.failStartCascade = false })
	s0.spawn("w1", RoleWorker, "")
	va := s0.spawn("ver-opus", RoleVerifier, "opus-high", parked)
	wantEq(t, ls0.treeTracker.UniqueMemberCount(), 3, "3 unique members")

	_, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{SwarmID: s0.id, CallerConvID: s0.coordConv, Name: "w2", Role: RoleWorker, Brief: "w2"})
	wantErr(t, err)

	s0.task("t1", "p1", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"s/**"} })
	s0.claim("t1", "w1")
	s1 := s0.sprout("w1", "t1", "Slot Child")
	ls0.treeTracker.RegisterExistingMember(s1.id, va.ConversationID)
	wantEq(t, ls0.treeTracker.UniqueMemberCount(), 3, "shared verifier counted once")
	ls0.treeTracker.DetachMember(s1.id, va.ConversationID)
	wantEq(t, ls0.treeTracker.UniqueMemberCount(), 3, "verifier retained in S0")
	_, err = h.mgr.KillMember(h.ctx, s0.id, s0.coordConv, "ver-opus", false)
	noErr(t, err, "KillMember ver-opus")
	wantEq(t, ls0.treeTracker.UniqueMemberCount(), 2, "dropped after S0 kill")
}

// 12. TestRunawayChildBranchBreaker
func TestRunawayChildBranchBreaker(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 13, 0, 0, 0, time.UTC)
	h := newFastHarness(t, withStoppedWatchdog(), withClock(t0))

	s0, _, _, _ := setupLineageRoot(h, "conv-brk-root", "Breaker Root", "Test token bucket and runaway breaker", "r/**", func(r *InitSwarmRequest) {
		r.Recursion = &RecursionPolicy{MaxChildrenPerNode: 20, AllowParallelBranch: true}
	})

	for i := 0; i < RunawayChildFailThreshold; i++ {
		child := s0.sprout("w1", "t1", fmt.Sprintf("Empty Child %d", i))
		child.finish(SwarmStatusCancelled, false)
	}
	_, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{Title: "Blocked Child", GoalPurpose: "trip breaker", CoordinatorConvID: s0.conv("w1")})
	wantErr(t, err, "runaway-branch breaker")

	ls0 := s0.live()
	ls0.treeTracker.RecordChildOutcome(s0.id, 1, h.now())
	noErr(t, ls0.treeTracker.CheckParentBreaker(s0.id, h.now()), "breaker reset")

	for i := 0; i < 10; i++ {
		noErr(t, ls0.treeTracker.AllowChildSpawn(h.now()), "burst token")
	}
	wantErr(t, ls0.treeTracker.AllowChildSpawn(h.now()))
	h.advance(1 * time.Second)
	for i := 0; i < 10; i++ {
		noErr(t, ls0.treeTracker.AllowChildSpawn(h.now()), "refilled token")
	}
}

// 13. TestPruneChildSwarmCascadesAndDrainsRefcount
func TestPruneChildSwarmCascadesAndDrainsRefcount(t *testing.T) {
	h := newFastHarness(t)
	s0, w1, va, _ := setupLineageRoot(h, "conv-prune-root", "Prune Root", "Prune cascade test", "pr/**")

	s1 := s0.sprout("w1", "t1", "Prune S1")
	s1.spawn("cw1", RoleWorker, "")
	s1.task("c1", "c1", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pr/a/**"} })
	s1.claim("c1", "cw1")

	s2 := s1.sprout("cw1", "c1", "Prune S2")
	gw1 := s2.spawn("gw1", RoleWorker, "")
	s2.task("g1", "g1", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pr/a/leaf.go"} })
	s2.claim("g1", "gw1")

	ls1 := s1.live()
	pinnedStores, _, releasePinned, err := ls1.residency.Acquire()
	wantTrue(t, err == nil && pinnedStores != nil, "acquireSwarmStores: %v", err)

	prunedSnap, err := h.mgr.PruneChildSwarm(h.ctx, s0.coordConv, s1.id, "cancelled_by_root", true)
	noErr(t, err, "PruneChildSwarm")
	wantTrue(t, prunedSnap.Status == SwarmStatusPruned && prunedSnap.PruneReason == "cancelled_by_root", "pruned=%+v", prunedSnap)
	stillOpen := ls1.residency.Snapshot().Resident && ls1.residency.Snapshot().Closing && ls1.residency.Snapshot().Borrowers == 1
	wantTrue(t, stillOpen, "ls1.stores should stay open while ref pinned")

	releasePinned()
	closedAfter := !ls1.residency.Snapshot().Resident && ls1.residency.Snapshot().Borrowers == 0
	wantTrue(t, closedAfter, "ls1.stores should close after release")

	s2Snap := s2.state()
	wantTrue(t, s2Snap.Status == SwarmStatusPruned && s2Snap.Tasks["g1"].Status == TaskStatusIncomplete, "s2=%+v", s2Snap)
	cancelled := h.ls.cancelledList()
	wantTrue(t, !slices.Contains(cancelled, va.ConversationID), "inherited verifier must not be cancelled")
	wantTrue(t, slices.Contains(cancelled, gw1.ConversationID), "grandchild worker should be cancelled")
	t1Snap := s0.state().Tasks["t1"]
	wantTrue(t, t1Snap.DelegatedChildSwarmID == "" && slices.Contains(t1Snap.ChildSwarmIDs, s1.id), "t1=%+v", t1Snap)

	waitFor(t, time.Second, "w1 wake after child prune", func() bool { return len(h.ls.sentFor(w1.ConversationID)) > 0 })
	pr1 := s1.verifyProofs(false)
	wantTrue(t, pr1.AllVerified, "VerifySwarmProofs on pruned S1: %+v", pr1)
	reclosed := !ls1.residency.Snapshot().Resident && ls1.residency.Snapshot().Borrowers == 0
	wantTrue(t, reclosed, "expected S1 stores re-closed after VerifySwarmProofs")
}

// 14. TestVerifySwarmTreeSignedAndRemoteArchive
func TestVerifySwarmTreeSignedAndRemoteArchive(t *testing.T) {
	lh := newFastHarness(t)
	rh := newFastHarness(t)

	s0 := lh.initSwarm("conv-vt-root", "VT Root", "Offline remote verify")
	va, vg := s0.spawnDualVerifiers()
	s0.spawn("w-rem", RoleWorker, "")
	s0.task("t_rem", "remote subwork", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"rem/**"} })
	tClaimed := s0.claim("t_rem", "w-rem", func(r *ClaimTaskRequest) { r.Witnesses = []string{va.Name, vg.Name} })

	ls0 := s0.live()
	wRemID, wRemPub, ok, err := ls0.vault.Identity("w-rem")
	wantTrue(t, err == nil && ok, "w-rem identity")
	remoteChildID := "swm-remote-child-001"
	signedGrant, _, err := signDelegationGrant(ls0.vault, RoleCoordinator, DelegationGrant{
		Version: 1, RootSwarmID: s0.id, ParentSwarmID: s0.id, ParentGoalID: s0.snap.NexumGoalID,
		ParentTaskID: tClaimed.TaskID, ParentGeneration: tClaimed.Generation, DelegatePubID: wRemPub.ID(),
		ChildSwarmID: remoteChildID, Depth: 1, PathEnvelope: []string{"rem/**"},
		Policy: defaultRecursionPolicy(), RemoteMemberQuota: 10,
	})
	noErr(t, err, "signDelegationGrant")

	remoteCoord := "conv-remote-coord"
	_, err = rh.mgr.InitRemoteChildSwarm(rh.ctx, InitRemoteChildSwarmRequest{
		Grant: signedGrant, GrantChain: []DelegationGrant{signedGrant}, RootAuthorityPub: &signedGrant.ParentAuthorityPub,
		ParentTaskName: "t_rem", Title: "Remote Child", GoalPurpose: "Execute remote task",
		CoordinatorConvID: remoteCoord, CoordinatorIdentity: &wRemID,
		AncestorWitnessIDs: []string{va.ConversationID, va.PublicID, vg.ConversationID, vg.PublicID},
	})
	noErr(t, err, "InitRemoteChildSwarm")
	rf := &swarmFixture{
		t: t, h: rh, mgr: rh.mgr, ls: rh.ls, id: remoteChildID, coordConv: remoteCoord,
		convs: map[string]string{RoleCoordinator: remoteCoord},
	}
	rVer := rf.spawn("r-ver", RoleVerifier, "opus-high", parked)
	rf.spawn("r-w1", RoleWorker, "")
	rf.task("rc1", "remote leaf", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"rem/leaf.go"} })
	rf.claim("rc1", "r-w1", func(r *ClaimTaskRequest) { r.Witness = rVer.Name })
	rf.complete("rc1", "r-w1", "r-ver", "remote output")
	rf.finish(SwarmStatusCompleted, true)

	rollupJSON, archGz, _, err := rh.mgr.ExportRemoteChildProofBundle(remoteChildID)
	noErr(t, err, "ExportRemoteChildProofBundle")
	rh.mgr.Close()

	_, _, err = lh.mgr.AttachRemoteChildRollup(s0.id, "t_rem", remoteChildID, rollupJSON, archGz)
	noErr(t, err, "AttachRemoteChildRollup")
	s0.report("w-rem", "t_rem", "Integrated remote child output", func(r *ReportWorkRequest) { r.Summary = "remote integrated" })
	s0.review(va.ConversationID, "t_rem", false, "ok")
	s0.review(vg.ConversationID, "t_rem", false, "ok")
	s0.resolve("t_rem", "accept", "ok")

	rep := s0.verifyTree(false)
	wantTrue(t, rep.AllVerified && rep.DelegationVerified && rep.CrossTreeIndependent && len(rep.Children) == 1 && rep.Children[0].AllVerified,
		"offline remote verify: %+v", rep)

	arch, err := decodeRemoteChildProofArchive(archGz)
	noErr(t, err, "decodeRemoteChildProofArchive")
	arch.Rollup.DescendantWorkerConvIDs = append(arch.Rollup.DescendantWorkerConvIDs, va.ConversationID)
	var tamBuf bytes.Buffer
	gzw := gzip.NewWriter(&tamBuf)
	_ = json.NewEncoder(gzw).Encode(arch)
	_ = gzw.Close()
	tamperedRef, err := ls0.artifacts.Put(tamBuf.Bytes(), "application/gzip")
	noErr(t, err, "put tampered archive")
	vctx := &treeVerifyContext{
		rootAuthorityPub: &signedGrant.ParentAuthorityPub,
		ancestorWitPubs:  map[string]bool{va.PublicID: true},
		ancestorWitConvs: map[string]bool{va.ConversationID: true},
		visited:          make(map[string]bool),
	}
	tamRep := verifyRemoteChildProofArchiveOffline(remoteChildID, nil, nil, "", tamperedRef.Digest, ls0.artifacts, nil, vctx)
	wantTrue(t, !tamRep.AllVerified, "tampered remote archive must fail")
}

// 15. TestRecursionGuardrailsCycleAndDepth10
func TestRecursionGuardrailsCycleAndDepth10(t *testing.T) {
	parentPol := RecursionPolicy{
		MaxDepth: 5, MaxChildrenPerNode: 4, MaxActiveSwarms: 50, MaxTreeMembers: 200, MaxConcurrentActive: 100,
		MaxCostTierRank: 2, DefaultChildShareBps: 2500, IdleTTLSeconds: 300, TTLSeconds: 600,
	}
	narrowed := narrowRecursionPolicy(parentPol, RecursionPolicy{
		MaxDepth: 10, MaxChildrenPerNode: 20, MaxActiveSwarms: 500, MaxTreeMembers: 1000, MaxConcurrentActive: 1000,
		MaxCostTierRank: 4, DefaultChildShareBps: 8000, IdleTTLSeconds: 900, TTLSeconds: 3600, AllowParallelBranch: true,
	})
	wantEq(t, narrowed, parentPol, "narrowRecursionPolicy clamp")

	h := newFastHarness(t)
	rootCoord := "conv-d10-root"
	cur := h.initSwarm(rootCoord, "Depth 0", "Fractal depth 10 chain", func(r *InitSwarmRequest) {
		r.Recursion = &RecursionPolicy{MaxDepth: HardMaxRecursionDepth, MaxChildrenPerNode: 2}
	})
	cur.spawnDualVerifiers()

	for depth := 1; depth <= HardMaxRecursionDepth; depth++ {
		wName, tName := fmt.Sprintf("w-d%d", depth), fmt.Sprintf("t-d%d", depth)
		w := cur.spawn(wName, RoleWorker, "")
		cur.task(tName, "go deeper", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"chain/**"} })
		cur.claim(tName, wName)
		child := cur.sprout(wName, tName, fmt.Sprintf("Depth %d", depth))
		wantEq(t, child.snap.Lineage.Depth, depth, "depth")
		if depth == 1 {
			_, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{Title: "Parallel Rejected", GoalPurpose: "fail", ParentSwarmID: cur.id, ParentTaskName: tName, CoordinatorConvID: w.ConversationID})
			wantErr(t, err)
			_, err = h.mgr.InitSwarm(h.ctx, InitSwarmRequest{Title: "Cycle Attempt", GoalPurpose: "cycle", ParentSwarmID: child.id, CoordinatorConvID: rootCoord})
			wantErr(t, err)
		}
		cur = child
	}

	w11 := cur.spawn("w-d11", RoleWorker, "")
	cur.task("t-d11", "too deep", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"chain/deep.go"} })
	cur.claim("t-d11", "w-d11")
	_, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{Title: "Depth 11", GoalPurpose: "too deep", CoordinatorConvID: w11.ConversationID})
	wantErr(t, err, "max_depth")
}

// 16. TestLocalActiveCapSeparateFromTreeCap
func TestLocalActiveCapSeparateFromTreeCap(t *testing.T) {
	h := newFastHarness(t, withStoppedWatchdog(), withFed())
	h.mgr.SetMaxLocalActiveForTests(2)
	autoDisp := true
	s0 := h.initSwarm("conv-localcap-root", "Local Cap Root", "Separate NECTERE_MAX_LOCAL_ACTIVE from MaxTreeMembers", func(r *InitSwarmRequest) {
		r.AutoDispatch = &autoDisp
		r.Recursion = &RecursionPolicy{MaxTreeMembers: 100, MaxConcurrentActive: 100}
	})
	s0.spawnDualVerifiers()
	s0.spawn("w1", RoleWorker, "pro")
	s0.spawn("w2", RoleWorker, "pro")
	w3 := s0.spawn("w3", RoleWorker, "pro", parked)
	s0.spawn("w-comlink", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-cap"
		r.StartParked = true
	})

	for i := 1; i <= 4; i++ {
		s0.task(fmt.Sprintf("t%d", i), "work")
	}
	s0.claim("t1", "w1")
	s0.claim("t2", "w2")
	_, err := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: s0.id, CallerConvID: s0.coordConv, TaskName: "t3", Assignee: "w3"})
	wantErr(t, err, EnvMaxLocalActive)
	s0.claim("t4", "w-comlink")

	frozenModels := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_PRO", Label: "Gemini Pro", QuotaKnown: true, QuotaPct: 1.0, Disabled: true},
		{ModelEnum: "MODEL_CLAUDE_OPUS_HIGH", Label: "Claude Opus (High)", QuotaKnown: true, QuotaPct: 95.0},
	}
	h.ls.setModels(frozenModels)
	h.mgr.QuotaController().UpdateFromModels(frozenModels)
	s0.report("w1", "t1", "t1 done")
	h.mgr.triggerDeferredDispatches(h.ctx)

	snap := s0.state()
	wantTrue(t, snap.Tasks["t3"].Status == TaskStatusActive && snap.Tasks["t3"].Assignee == w3.Name, "t3=%+v", snap.Tasks["t3"])
	wantEq(t, snap.Members[w3.Name].ModelFamily, "anthropic", "spillover family")

	var okCnt atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			cid := fmt.Sprintf("race-conv-%d", idx)
			if h.mgr.localActive.TryAcquire(s0.id, cid, "k", 2) {
				okCnt.Add(1)
				h.mgr.localActive.Release(s0.id, cid, "k")
			}
		}(i)
	}
	wg.Wait()
	_ = okCnt.Load()
}

// 17. TestReportWorkRejectsUnrelatedChildSwarmID
func TestReportWorkRejectsUnrelatedChildSwarmID(t *testing.T) {
	h := newFastHarness(t)
	s0 := h.initSwarm("conv-root-launder", "Root S0", "Reject unrelated child_swarm_ids", func(r *InitSwarmRequest) {
		r.Recursion = &RecursionPolicy{MaxDepth: 5, MaxChildrenPerNode: 5, MaxActiveSwarms: 20}
	})
	s0.spawnDualVerifiers()
	w1 := s0.spawn("w1", RoleWorker, "")
	s0.spawn("w2", RoleWorker, "")
	s0.task("t1", "task 1", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/t1/**"} })
	s0.task("t2", "task 2", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/t2/**"} })
	t1Claimed := s0.claim("t1", "w1")
	t2Claimed := s0.claim("t2", "w2")

	s2 := s0.sprout("w2", "t2", "Legit Child S2")
	s2.spawn("cw", RoleWorker, "")
	s2.task("ct1", "child leaf", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/t2/leaf.go"} })
	ctClaimed := s2.claim("ct1", "cw")
	s2.report("cw", "ct1", "child leaf done")
	for _, wn := range ctClaimed.RequiredWitnesses {
		s2.review(wn, "ct1", false, "ok")
	}
	s2.resolve("ct1", "accept", "ok")
	s2.finish(SwarmStatusCompleted, true)

	sOther := h.initSwarm("conv-other-root", "Unrelated Root", "Unrelated swarm")
	sOther.finish(SwarmStatusCompleted, true)

	s0ArtDir := filepath.Join(h.mgr.dataDir, "swarms", s0.id, "artifacts")
	artBefore := countFilesInDir(t, s0ArtDir)

	for _, bogusID := range []string{s2.id, sOther.id, "swm-nonexistent-999"} {
		_, err := h.mgr.ReportWork(ReportWorkRequest{
			SwarmID: s0.id, CallerConvID: w1.ConversationID, TaskName: "t1", Content: "launder", ChildSwarmIDs: []string{bogusID},
		})
		wantErr(t, err)
	}
	t1Snap := s0.state().Tasks["t1"]
	wantEq(t, t1Snap.Status, TaskStatusActive, "t1 stays active")
	wantTrue(t, len(t1Snap.ChildSwarmIDs) == 0 && len(t1Snap.Artifacts) == 0, "t1 children/arts=%+v", t1Snap)
	wantEq(t, countFilesInDir(t, s0ArtDir), artBefore, "zero rollup artifacts written")

	for _, tc := range []struct {
		pSwarm, pTask, pTID string
		gen                 uint64
		child               string
	}{
		{s0.id, "t1", t1Claimed.TaskID, t1Claimed.Generation, s2.id},
		{"swm-wrong-parent", "t2", t2Claimed.TaskID, t2Claimed.Generation, s2.id},
		{s0.id, "t1", t1Claimed.TaskID, t1Claimed.Generation, sOther.id},
	} {
		_, _, err := h.mgr.buildChildSwarmProofRollup(tc.pSwarm, tc.pTask, tc.pTID, tc.gen, tc.child)
		wantErr(t, err)
	}
	legitRollup, legitRaw, err := h.mgr.buildChildSwarmProofRollup("", "", "", 0, s2.id)
	noErr(t, err, "buildChildSwarmProofRollup empty parent")
	wantTrue(t, legitRollup.ParentSwarmID == s0.id && legitRollup.ParentTaskID == t2Claimed.TaskID &&
		legitRollup.ParentTaskName == "t2" && legitRollup.ParentGeneration == t2Claimed.Generation, "rollup=%+v", legitRollup)

	_, _, err = h.mgr.AttachRemoteChildRollup(s0.id, "t1", s2.id, legitRaw, nil)
	wantErr(t, err)
	wrongParent := *legitRollup
	wrongParent.ParentSwarmID = "swm-wrong-parent"
	wrongRaw, _ := json.Marshal(wrongParent)
	_, _, err = h.mgr.AttachRemoteChildRollup(s0.id, "t2", s2.id, wrongRaw, nil)
	wantErr(t, err)
	wantEq(t, countFilesInDir(t, s0ArtDir), artBefore, "AttachRemoteChildRollup rejects before write")

	ls0 := s0.live()
	forgedCID := "swm-remote-forged-001"
	forgedRollup := *legitRollup
	forgedRollup.ChildSwarmID = forgedCID
	forgedRaw, _ := json.Marshal(forgedRollup)
	forgedRef, err := ls0.artifacts.Put(forgedRaw, "application/json")
	noErr(t, err, "Put forged rollup")
	ls0.mu.Lock()
	mutateTaskForTest(ls0, "t1", func(task *TaskRecord) {
		task.ChildSwarmIDs = []string{forgedCID}
		task.Artifacts["child_rollup:"+forgedCID] = forgedRef
	})
	ls0.mu.Unlock()

	_, err = h.mgr.ReportWork(ReportWorkRequest{SwarmID: s0.id, CallerConvID: w1.ConversationID, TaskName: "t1", Content: "forged"})
	wantErr(t, err)
	wantEq(t, s0.state().Tasks["t1"].Status, TaskStatusActive, "t1 after forged remote rollup")
}

// 18. TestLineageHardeningGlobEnvelopeRootKeyAndDepth1Grant
func TestLineageHardeningGlobEnvelopeRootKeyAndDepth1Grant(t *testing.T) {
	h := newFastHarness(t)
	s0 := h.initSwarm("conv-root-harden", "Hardening S0", "Test glob owned_paths, nil rootPub fail-closed, depth-1 Parent==Root", func(r *InitSwarmRequest) {
		r.Recursion = &RecursionPolicy{MaxDepth: 5, MaxChildrenPerNode: 5, MaxActiveSwarms: 20}
	})
	s0.spawnDualVerifiers()
	s0.spawn("w1", RoleWorker, "")
	s0.spawn("w2", RoleWorker, "")

	s0.task("t_glob", "glob owned", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/*_test.go"} })
	s0.claim("t_glob", "w1")
	sGlob1 := s0.sprout("w1", "t_glob", "Glob Child 1")
	wantTrue(t, slices.Equal(sGlob1.snap.Lineage.PathEnvelope, []string{"pkg"}), "sGlob1=%v", sGlob1.snap.Lineage.PathEnvelope)

	s0.task("t_raw_glob", "raw glob", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"mod/sub"} })
	s0.claim("t_raw_glob", "w2")
	ls0 := s0.live()
	ls0.mu.Lock()
	mutateTaskForTest(ls0, "t_raw_glob", func(task *TaskRecord) { task.OwnedPaths = []string{"mod/sub/*_test.go"} })
	ls0.mu.Unlock()

	_, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title: "Bad Glob Envelope", GoalPurpose: "fail", CoordinatorConvID: s0.conv("w2"),
		ParentSwarmID: s0.id, ParentTaskName: "t_raw_glob", PathEnvelope: []string{"mod/sub/*.go"},
	})
	wantErr(t, err)
	sGlob2 := s0.sprout("w2", "t_raw_glob", "Glob Child 2")
	wantTrue(t, slices.Equal(sGlob2.snap.Lineage.PathEnvelope, []string{"mod/sub"}), "sGlob2=%v", sGlob2.snap.Lineage.PathEnvelope)

	narrowed, err := deriveParentBaseEnvelope([]string{"*.go"}, []string{"pkg/sub"})
	wantTrue(t, err == nil && slices.Equal(narrowed, []string{"pkg/sub"}), "narrowed=%v err=%v", narrowed, err)

	_, delPub, ok, err := ls0.vault.Identity("w1")
	wantTrue(t, err == nil && ok, "w1 identity")
	badDepth1, _, err := signDelegationGrant(ls0.vault, RoleCoordinator, DelegationGrant{
		Version: 1, RootSwarmID: "swm-root-expected", ParentSwarmID: "swm-parent-different", ParentGoalID: s0.snap.NexumGoalID,
		ParentTaskID: "task-1", ParentGeneration: 1, DelegatePubID: delPub.ID(), ChildSwarmID: "swm-child-bad-d1",
		Depth: 1, Policy: defaultRecursionPolicy(),
	})
	noErr(t, err, "sign bad depth-1 grant")
	wantErr(t, VerifyDelegationGrant(&badDepth1, &badDepth1.ParentAuthorityPub, time.Time{}))
	wantErr(t, VerifyGrantChain([]DelegationGrant{badDepth1}, &badDepth1, &badDepth1.ParentAuthorityPub, time.Time{}))

	emptyVault, err := OpenKeyVault(filepath.Join(t.TempDir(), "empty_vault.enc"), s0.id, h.mgr.vaultKey)
	noErr(t, err, "OpenKeyVault empty")
	origVault := ls0.vault
	swVault := func(v *KeyVault) {
		ls0.mu.Lock()
		ls0.vault = v
		ls0.mu.Unlock()
	}
	swVault(emptyVault)
	_, err = h.mgr.VerifySwarmTree(s0.id, false)
	wantErr(t, err)
	swVault(origVault)
}

// 19. TestAutoScalePoolVerifierNaming
func TestAutoScalePoolVerifierNaming(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"google", "google"}, {"anthropic", "anthropic"}, {"openai", "openai"},
		{"other", "other"}, {"", "other"}, {"  Google ", "google"}, {"customfamilyname", "customfami"},
	} {
		wantEq(t, autoScaleFamilyPrefix(tc.in), tc.want, tc.in)
	}

	h := newFastHarness(t)
	s0 := h.initSwarm("conv-autoscale-name-root", "AutoScale Naming", "Verify canonical family prefix and collision bump")
	s0.spawnDualVerifiers()

	h.mgr.autoScalePoolVerifierAsync(s0.id, "google")
	s0Snap := s0.state()
	m := s0Snap.Members["ver-google-auto-2"]
	wantTrue(t, m != nil && m.Role == RoleVerifier && m.State != MemberStateKilled, "expected ver-google-auto-2, got %+v", s0Snap.Members)
	wantTrue(t, s0Snap.Members["ver-googl-auto-2"] == nil, "unexpected truncated name ver-googl-auto-2")

	s0.spawn("ver-anthropic-auto-2", RoleWorker, "")
	h.mgr.autoScalePoolVerifierAsync(s0.id, "anthropic")
	m2 := s0.state().Members["ver-anthropic-auto-3"]
	wantTrue(t, m2 != nil && m2.Role == RoleVerifier && m2.State != MemberStateKilled, "expected ver-anthropic-auto-3")
}

// 20. TestVerifySwarmTreePrunedUnclaimedChildRollup
func TestVerifySwarmTreePrunedUnclaimedChildRollup(t *testing.T) {
	h := newFastHarness(t)
	s0 := h.initSwarm("conv-prune-rollup-root", "Pruned Unclaimed Rollup Root", "Verify pruned child with unclaimed task passes and status mismatch fails")
	va, vg := s0.spawnDualVerifiers()
	s0.spawn("w1", RoleWorker, "")
	s0.task("t1", "p1", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/**"}
		r.Witnesses = []string{va.Name, vg.Name}
	})
	s0.claim("t1", "w1")

	s1 := s0.sprout("w1", "t1", "Pruned Child")
	s1.task("c_unclaimed", "never claimed", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/unclaimed.go"} })

	prunedSnap, err := h.mgr.PruneChildSwarm(h.ctx, s0.coordConv, s1.id, "cancelled_by_root", true)
	noErr(t, err, "PruneChildSwarm")
	wantEq(t, prunedSnap.Status, SwarmStatusPruned, "s1 status")

	s0.report("w1", "t1", "Parent t1 completed after child prune.", func(r *ReportWorkRequest) { r.Summary = "t1 done"; r.AutoFinishChildren = true })
	s0.review(va.ConversationID, "t1", false, "Verified t1.")
	s0.review(vg.ConversationID, "t1", false, "Verified t1.")
	s0.resolve("t1", "accept", "accepted")

	rep := s0.verifyTree(false)
	wantTrue(t, rep.AllVerified && rep.GoalPlanVerified && rep.DelegationVerified, "VerifySwarmTree(pruned): %+v", rep)

	ls1 := s1.live()
	stores1, _, release1, err := ls1.residency.Acquire()
	noErr(t, err, "acquireSwarmStores s1")
	plan1, err := stores1.Goals.View(s1.snap.NexumGoalID)
	release1()
	noErr(t, err, "Goals.View s1")
	wantErr(t, verifyRollupGoalPlanCoverage(plan1, &ChildSwarmProofRollup{ChildStatus: SwarmStatusCompleted}))

	ls1.mu.Lock()
	mutateMetadataForTest(ls1, func(st *SwarmSnapshot) { st.Status = SwarmStatusCompleted })
	ls1.mu.Unlock()
	mismatchRep, err := h.mgr.VerifySwarmTree(s0.id, false)
	ls1.mu.Lock()
	mutateMetadataForTest(ls1, func(st *SwarmSnapshot) { st.Status = SwarmStatusPruned })
	ls1.mu.Unlock()
	wantTrue(t, err != nil || !mismatchRep.AllVerified, "expected fail closed on ChildStatus != snap.Status")
}

// 21. TestAutoScalePoolVerifierStopsAt3PFloorAndCascadedFallback
func TestAutoScalePoolVerifierStopsAt3PFloorAndCascadedFallback(t *testing.T) {
	t0 := time.Date(2026, 12, 19, 8, 0, 0, 0, time.UTC)
	h := newFastHarness(t, withStoppedWatchdog(), withClock(t0))
	s0 := h.initSwarm("conv-autoscale-3pfloor-root", "AutoScale 3P Floor Guard", "Prevent infinite ver-anthropic-auto-* loop when 3P <= verifier floor or cascaded")
	s0.spawnDualVerifiers()

	countAutoAnthropic := func() int {
		n := 0
		for name, mem := range s0.state().Members {
			if mem != nil && mem.Role == RoleVerifier && mem.State != MemberStateKilled && strings.HasPrefix(name, "ver-anthropic-auto-") {
				n++
			}
		}
		return n
	}

	// Part A: 3P bucket is at or below Verifier3PFloorPct (14% <= 15%) while Google is healthy.
	// SpawnMember would cascade anthropic verifier requests onto Google, so auto-scaling must
	// refuse to spawn instead of looping ver-anthropic-auto-2, -3, -4, ... forever.
	floorModels := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_CLAUDE_OPUS_LOW", Label: "Claude Opus (Low)", QuotaKnown: true, QuotaPct: 14.0, BucketID: "3p-wtu-daily"},
		{ModelEnum: "MODEL_CLAUDE_OPUS_HIGH", Label: "Claude Opus (High)", QuotaKnown: true, QuotaPct: 14.0, BucketID: "3p-wtu-daily"},
		{ModelEnum: "MODEL_GEMINI_PRO", Label: "Gemini Pro", QuotaKnown: true, QuotaPct: 95.0, BucketID: "google-pro"},
		{ModelEnum: "MODEL_GEMINI_FLASH", Label: "Gemini Flash", QuotaKnown: true, QuotaPct: 95.0, BucketID: "google-flash"},
	}
	h.ls.setModels(floorModels)
	h.mgr.BucketController().UpdateFromModels(floorModels)
	h.mgr.QuotaController().UpdateFromModels(floorModels)

	for i := 0; i < 4; i++ {
		h.advance(time.Minute)
		h.mgr.autoScalePoolVerifierAsync(s0.id, "anthropic")
	}
	wantEq(t, countAutoAnthropic(), 0, "must not spawn any ver-anthropic-auto-* when 3P <= verifier floor")

	// Part B: Even when 3P quota later looks healthy (90%), if an existing ver-anthropic-auto-*
	// member already cascaded onto Google (FallbackFrom3P=true / ModelFamily="google"),
	// poolAutoScaleCappedOrCascadedLocked must halt further anthropic auto-scaling until restored.
	healthyModels := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_CLAUDE_OPUS_LOW", Label: "Claude Opus (Low)", QuotaKnown: true, QuotaPct: 90.0, BucketID: "3p-wtu-daily"},
		{ModelEnum: "MODEL_CLAUDE_OPUS_HIGH", Label: "Claude Opus (High)", QuotaKnown: true, QuotaPct: 90.0, BucketID: "3p-wtu-daily"},
		{ModelEnum: "MODEL_GEMINI_PRO", Label: "Gemini Pro", QuotaKnown: true, QuotaPct: 95.0, BucketID: "google-pro"},
		{ModelEnum: "MODEL_GEMINI_FLASH", Label: "Gemini Flash", QuotaKnown: true, QuotaPct: 95.0, BucketID: "google-flash"},
	}
	h.ls.setModels(healthyModels)
	h.mgr.BucketController().UpdateFromModels(healthyModels)
	h.mgr.QuotaController().UpdateFromModels(healthyModels)

	ls0 := s0.live()
	ls0.mu.Lock()
	members := ls0.aggregate.Members()
	members["ver-anthropic-auto-2"] = &MemberRecord{
		Name:           "ver-anthropic-auto-2",
		Role:           RoleVerifier,
		ConversationID: "conv-cascaded-auto-2",
		ModelRequested: "pro",
		OriginalModel:  "opus-low",
		ModelEnum:      "MODEL_GEMINI_PRO",
		ModelLabel:     "Gemini Pro",
		ModelFamily:    "google",
		FallbackFrom3P: true,
		State:          MemberStateWaiting,
		CreatedAt:      h.now(),
		LastActiveAt:   h.now(),
	}
	ls0.aggregate.RestoreMembers(members)
	ls0.snapshots.storePublished(nil)
	wantTrue(t, poolAutoScaleCappedOrCascadedLocked(ls0.snapshotLocked(), "anthropic"), "cascaded ver-anthropic-auto-2 must gate anthropic auto-scale")
	ls0.mu.Unlock()

	for i := 0; i < 3; i++ {
		h.advance(time.Minute)
		h.mgr.autoScalePoolVerifierAsync(s0.id, "anthropic")
	}
	wantEq(t, countAutoAnthropic(), 1, "must not spawn additional ver-anthropic-auto-* while cascaded fallback exists")

	// Part C: Once the cascaded auto verifier is restored back to Anthropic, auto-scaling
	// resumes cleanly (spawning ver-anthropic-auto-3 with ModelFamily="anthropic").
	ls0.mu.Lock()
	mutateMemberForTest(ls0, "ver-anthropic-auto-2", func(member *MemberRecord) {
		member.ModelFamily = "anthropic"
		member.ModelEnum = "MODEL_CLAUDE_OPUS_LOW"
		member.ModelLabel = "Claude Opus (Low)"
		member.FallbackFrom3P = false
	})
	ls0.snapshots.storePublished(nil)
	wantTrue(t, !poolAutoScaleCappedOrCascadedLocked(ls0.snapshotLocked(), "anthropic"), "restored verifier should unblock auto-scale")
	ls0.mu.Unlock()

	h.advance(time.Minute)
	h.mgr.autoScalePoolVerifierAsync(s0.id, "anthropic")
	snap := s0.state()
	m3 := snap.Members["ver-anthropic-auto-3"]
	wantTrue(t, m3 != nil && m3.Role == RoleVerifier && m3.ModelFamily == "anthropic" && !m3.FallbackFrom3P,
		"expected restored pool to scale cleanly to ver-anthropic-auto-3 on anthropic, got %+v", m3)
}
