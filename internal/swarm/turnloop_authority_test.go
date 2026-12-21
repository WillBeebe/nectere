package swarm

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/brokeradapter"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

func newTestLocalRunAuthResolver(t *testing.T, roots []string, defaultBounded *brokeradapter.BoundedLocalRunDefaults) brokeradapter.AuthResolver {
	t.Helper()
	verifyProfile := contract.ResourceProfile{
		ProfileID:       "local-verify-default",
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassTest,
		Vector:          contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024},
		MaxRuntime:      5 * time.Minute,
	}
	res, err := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
		PoolID:                  "pool-auth-test",
		PoolIncarnation:         "inc-auth-test-1",
		ExpectedRunnerID:        "runner-auth-test",
		OperatorPrincipal:       "local:tester",
		DefaultRootSwarmID:      "local-root-default",
		DefaultProfileID:        verifyProfile.ProfileID,
		Profiles:                map[string]contract.ResourceProfile{verifyProfile.ProfileID: verifyProfile},
		PermittedWorkspaceRoots: roots,
		DefaultBoundedLocalRun:  defaultBounded,
	})
	if err != nil {
		t.Fatalf("NewLocalRunAuthResolver: %v", err)
	}
	return res
}

func TestResolveVerifyAuthority_WorkerVerifierCoordinatorAndTransitions(t *testing.T) {
	ctx := context.Background()
	mgr, _, _ := newTurnLoopTestManager(t, 16)
	iss, err := execauth.NewIssuer("test-verify-authority-hmac-32bytes!!")
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	mgr.SetExecAuthIssuer(iss)

	parentRoot := t.TempDir()
	wsA := filepath.Join(parentRoot, "ws-a")
	wsB := filepath.Join(parentRoot, "ws-b")
	wsAPrefixEvil := filepath.Join(parentRoot, "ws-a-evil")
	for _, d := range []string{wsA, wsB, wsAPrefixEvil} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	coordA := "conv-coord-auth-a"
	ad := false
	snapA, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Swarm A",
		GoalPurpose:       "Verify server-side authority derivation",
		CoordinatorConvID: coordA,
		AutoDispatch:      &ad,
		AutoSettle:        false,
		WorkspaceURIs:     []string{wsA},
	})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	coordB := "conv-coord-auth-b"
	snapB, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Swarm B",
		GoalPurpose:       "Foreign swarm isolation",
		CoordinatorConvID: coordB,
		AutoDispatch:      &ad,
		AutoSettle:        false,
		WorkspaceURIs:     []string{wsB},
	})
	if err != nil {
		t.Fatalf("InitSwarm B: %v", err)
	}

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "w1", Role: RoleWorker, Brief: "worker 1"})
	if err != nil {
		t.Fatalf("SpawnMember w1: %v", err)
	}
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "w2", Role: RoleWorker, Brief: "worker 2"})
	if err != nil {
		t.Fatalf("SpawnMember w2: %v", err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "v1", Role: RoleVerifier, Brief: "verifier 1", StartParked: true})
	if err != nil {
		t.Fatalf("SpawnMember v1: %v", err)
	}
	v2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "v2", Role: RoleVerifier, Brief: "verifier 2", StartParked: true})
	if err != nil {
		t.Fatalf("SpawnMember v2: %v", err)
	}
	if _, err := mgr.CreateTasksBatch(snapA.SwarmID, coordA, []CreateTaskRequest{
		{Name: "t1", Purpose: "Task 1", Witnesses: []string{"v1"}},
		{Name: "t2", Purpose: "Task 2", Witnesses: []string{"v1"}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	strictResolver := newTestLocalRunAuthResolver(t, []string{parentRoot}, nil)

	// 1. Before ClaimTask (idle worker & idle verifier): denied.
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    w1.ConversationID,
		ExplicitSwarmID: snapA.SwarmID,
		WorkspaceDir:    wsA,
	}); err == nil || res.Authorized {
		t.Fatalf("expected idle worker without task lease to be denied, got res=%+v err=%v", res, err)
	} else if !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("expected ErrAuthorityDenied for idle worker, got %v", err)
	}
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    v1.ConversationID,
		ExplicitSwarmID: snapA.SwarmID,
		WorkspaceDir:    wsA,
	}); err == nil || res.Authorized {
		t.Fatalf("expected idle verifier without pending review to be denied, got res=%+v err=%v", res, err)
	}

	// 2. After ClaimTask(t1 -> w1): w1 gets valid AuthTaskLease accepted by strict NewLocalRunAuthResolver.
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snapA.SwarmID, CallerConvID: coordA, TaskName: "t1", Assignee: "w1"}); err != nil {
		t.Fatalf("ClaimTask(t1): %v", err)
	}
	w1Res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    w1.ConversationID,
		ExplicitSwarmID: snapA.SwarmID,
		TaskName:        "t1",
		WorkspaceDir:    wsA,
	})
	if err != nil || !w1Res.Authorized || w1Res.AuthKind != contract.AuthTaskLease {
		t.Fatalf("expected authorized AuthTaskLease for w1, got res=%+v err=%v", w1Res, err)
	}
	w1Auth, err := strictResolver(ctx, buildbroker.ManagedAuthorizeRequest{
		RunnerID:     "runner-auth-test",
		WorkspaceDir: wsA,
		CallerMeta:   w1Res.CallerMeta,
	})
	if err != nil {
		t.Fatalf("strict NewLocalRunAuthResolver rejected worker CallerMeta: %v (meta=%+v)", err, w1Res.CallerMeta)
	}
	if w1Auth.Authority.AuthKind != contract.AuthTaskLease || w1Auth.Authority.SwarmID != snapA.SwarmID {
		t.Fatalf("unexpected resolved worker authority: %+v", w1Auth.Authority)
	}

	// 3. Negative checks while w1 holds t1:
	// 3a. w2 trying to verify w1's task_name -> HardDeny ErrAuthorityDenied.
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    w2.ConversationID,
		ExplicitSwarmID: snapA.SwarmID,
		TaskName:        "t1",
		WorkspaceDir:    wsA,
	}); !errors.Is(err, contract.ErrAuthorityDenied) || !res.HardDeny {
		t.Fatalf("expected HardDeny ErrAuthorityDenied for unowned task_name, got res=%+v err=%v", res, err)
	}
	// 3b. w1 targeting foreign swarm B -> HardDeny ErrAuthorityDenied.
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    w1.ConversationID,
		ExplicitSwarmID: snapB.SwarmID,
		WorkspaceDir:    wsB,
	}); !errors.Is(err, contract.ErrAuthorityDenied) || !res.HardDeny {
		t.Fatalf("expected HardDeny ErrAuthorityDenied for foreign swarm, got res=%+v err=%v", res, err)
	}
	// 3c. w1 targeting wsB or prefix-collision ws-a-evil (both inside parentRoot!) -> HardDeny ErrAuthorityDenied (no scope broadening!).
	for _, badDir := range []string{wsB, wsAPrefixEvil} {
		if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
			CallerConvID:    w1.ConversationID,
			ExplicitSwarmID: snapA.SwarmID,
			WorkspaceDir:    badDir,
		}); !errors.Is(err, contract.ErrAuthorityDenied) || !res.HardDeny {
			t.Fatalf("expected HardDeny workspace scope denial for %q, got res=%+v err=%v", badDir, res, err)
		}
	}

	// 4. Visibility transition: ReportWork(t1) revokes w1's lease and authorizes assigned witness v1!
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      snapA.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "t1",
		Content:      "completed work report",
		Summary:      "ready for witness review",
	}); err != nil {
		t.Fatalf("ReportWork(t1): %v", err)
	}

	// 4a. Immediately after ReportWork, w1 loses task lease authority.
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    w1.ConversationID,
		ExplicitSwarmID: snapA.SwarmID,
		TaskName:        "t1",
		WorkspaceDir:    wsA,
	}); !errors.Is(err, contract.ErrStaleAuthority) || !res.HardDeny {
		t.Fatalf("expected HardDeny ErrStaleAuthority for w1 after report, got res=%+v err=%v", res, err)
	}

	// 4b. Unassigned verifier v2 is denied on t1.
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    v2.ConversationID,
		ExplicitSwarmID: snapA.SwarmID,
		TaskName:        "t1",
		WorkspaceDir:    wsA,
	}); !errors.Is(err, contract.ErrAuthorityDenied) || !res.HardDeny {
		t.Fatalf("expected HardDeny ErrAuthorityDenied for unassigned verifier v2, got res=%+v err=%v", res, err)
	}

	// 4c. Assigned verifier v1 gets AuthBoundedLocalRun (NOT AuthTaskLease) with non-sliding expiry anchored to ReportedAt.
	t0 := time.Now().UTC()
	v1Res1, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    v1.ConversationID,
		ExplicitSwarmID: snapA.SwarmID,
		WorkspaceDir:    wsA,
		Now:             t0,
	})
	if err != nil || !v1Res1.Authorized || v1Res1.AuthKind != contract.AuthBoundedLocalRun {
		t.Fatalf("expected AuthBoundedLocalRun for assigned verifier v1, got res=%+v err=%v", v1Res1, err)
	}
	v1Res2, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    v1.ConversationID,
		ExplicitSwarmID: snapA.SwarmID,
		WorkspaceDir:    wsA,
		Now:             t0.Add(30 * time.Second),
	})
	if err != nil || !v1Res2.Authorized {
		t.Fatalf("expected v1 still authorized at t0+30s: res=%+v err=%v", v1Res2, err)
	}
	if !v1Res1.ExpiresAt.Equal(v1Res2.ExpiresAt) {
		t.Fatalf("verifier bounded expiry must not slide forward: first=%s second=%s", v1Res1.ExpiresAt, v1Res2.ExpiresAt)
	}

	// 4d. Strict NewLocalRunAuthResolver accepts v1's CallerMeta and matches worker's scope & profile (coalescing compatibility!).
	v1Auth, err := strictResolver(ctx, buildbroker.ManagedAuthorizeRequest{
		RunnerID:     "runner-auth-test",
		WorkspaceDir: wsA,
		CallerMeta:   v1Res1.CallerMeta,
	})
	if err != nil {
		t.Fatalf("strict NewLocalRunAuthResolver rejected verifier CallerMeta: %v", err)
	}
	if v1Auth.PermittedScope != w1Auth.PermittedScope || v1Auth.Profile.ProfileID != w1Auth.Profile.ProfileID {
		t.Fatalf("worker/verifier scope or profile diverged (breaks coalescing): worker=(%q,%q) verifier=(%q,%q)",
			w1Auth.PermittedScope, w1Auth.Profile.ProfileID, v1Auth.PermittedScope, v1Auth.Profile.ProfileID)
	}

	// 4e. ExecClaims TTL ceiling MUST NEVER be extended!
	shortTTL := 45 * time.Second
	_, shortClaims, err := iss.Mint(execauth.MintRequest{
		SwarmID:        snapA.SwarmID,
		MemberName:     v1.Name,
		Role:           v1.Role,
		PublicID:       v1.PublicID,
		ConversationID: v1.ConversationID,
		TTL:            shortTTL,
	})
	if err != nil {
		t.Fatalf("Mint short verifier token: %v", err)
	}
	wantCap := time.Unix(shortClaims.ExpiresAt, 0).UTC()
	v1ExecRes, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		ExecClaims:   &shortClaims,
		WorkspaceDir: wsA,
		Now:          time.Unix(shortClaims.IssuedAt, 0).UTC().Add(time.Second),
	})
	if err != nil || !v1ExecRes.Authorized {
		t.Fatalf("expected authorized exec verifier: res=%+v err=%v", v1ExecRes, err)
	}
	if v1ExecRes.ExpiresAt.After(wantCap) {
		t.Fatalf("verifier run_expires_at %s extended past exec token expiry %s", v1ExecRes.ExpiresAt, wantCap)
	}
	// Expired exec token fails closed with ErrStaleAuthority.
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		ExecClaims:   &shortClaims,
		WorkspaceDir: wsA,
		Now:          wantCap.Add(time.Second),
	}); !errors.Is(err, contract.ErrStaleAuthority) || !res.HardDeny {
		t.Fatalf("expected HardDeny ErrStaleAuthority for expired exec token, got res=%+v err=%v", res, err)
	}
	// Expired review window fails closed with ErrStaleAuthority.
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    v1.ConversationID,
		ExplicitSwarmID: snapA.SwarmID,
		WorkspaceDir:    wsA,
		Now:             v1Res1.ExpiresAt.Add(time.Second),
	}); !errors.Is(err, contract.ErrStaleAuthority) || !res.HardDeny {
		t.Fatalf("expected HardDeny ErrStaleAuthority past review window, got res=%+v err=%v", res, err)
	}

	// 5. After v1 submits WitnessReview, v1 immediately loses review authority on t1!
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      snapA.SwarmID,
		CallerConvID: v1.ConversationID,
		TaskName:     "t1",
		Assessment:   "verified ok",
	}); err != nil {
		t.Fatalf("WitnessReview(t1): %v", err)
	}
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    v1.ConversationID,
		ExplicitSwarmID: snapA.SwarmID,
		TaskName:        "t1",
		WorkspaceDir:    wsA,
	}); !errors.Is(err, contract.ErrStaleAuthority) || !res.HardDeny {
		t.Fatalf("expected HardDeny ErrStaleAuthority after v1 reviewed t1, got res=%+v err=%v", res, err)
	}

	// 6. Lease height expiry fails closed with ErrStaleAuthority.
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snapA.SwarmID, CallerConvID: coordA, TaskName: "t2", Assignee: "w2"}); err != nil {
		t.Fatalf("ClaimTask(t2): %v", err)
	}
	lsA, err := mgr.getLive(snapA.SwarmID)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}
	lsA.mu.Lock()
	t2Rec := lsA.aggregate.Task("t2")
	leaseUntil := t2Rec.Lease.LeaseUntilHeight
	lsA.aggregate.AdvanceCommitmentHeight(leaseUntil)
	lsA.mu.Unlock()
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    w2.ConversationID,
		ExplicitSwarmID: snapA.SwarmID,
		WorkspaceDir:    wsA,
	}); !errors.Is(err, contract.ErrStaleAuthority) || !res.HardDeny {
		t.Fatalf("expected HardDeny ErrStaleAuthority when lease height expired, got res=%+v err=%v", res, err)
	}

	// 7. Active coordinator gets bounded local run anchored to UpdatedAt (does not slide, expires past idle window).
	coordRes, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    coordA,
		ExplicitSwarmID: snapA.SwarmID,
		WorkspaceDir:    wsA,
	})
	if err != nil || !coordRes.Authorized || coordRes.AuthKind != contract.AuthBoundedLocalRun {
		t.Fatalf("expected bounded local run for active coordinator, got res=%+v err=%v", coordRes, err)
	}
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    coordA,
		ExplicitSwarmID: snapA.SwarmID,
		WorkspaceDir:    wsA,
		Now:             coordRes.ExpiresAt.Add(time.Second),
	}); !errors.Is(err, contract.ErrStaleAuthority) || !res.HardDeny {
		t.Fatalf("expected expired coordinator window to fail closed, got res=%+v err=%v", res, err)
	}

	// 8. Killed member & finished swarm fail closed.
	if _, err := mgr.KillMember(ctx, snapA.SwarmID, coordA, "w1", true); err != nil {
		t.Fatalf("KillMember(w1): %v", err)
	}
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    w1.ConversationID,
		ExplicitSwarmID: snapA.SwarmID,
		WorkspaceDir:    wsA,
	}); !errors.Is(err, contract.ErrAuthorityDenied) || !res.HardDeny {
		t.Fatalf("expected HardDeny ErrAuthorityDenied for killed member, got res=%+v err=%v", res, err)
	}
	if _, err := mgr.FinishSwarm(snapA.SwarmID, coordA, SwarmStatusCancelled); err != nil {
		t.Fatalf("FinishSwarm: %v", err)
	}
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    coordA,
		ExplicitSwarmID: snapA.SwarmID,
		WorkspaceDir:    wsA,
	}); !errors.Is(err, contract.ErrStaleAuthority) || !res.HardDeny {
		t.Fatalf("expected HardDeny ErrStaleAuthority on finished swarm, got res=%+v err=%v", res, err)
	}
}

func TestResolveVerifyAuthority_WorktreeContainmentForgedArgsAndDeniedMarker(t *testing.T) {
	ctx := context.Background()
	mgr, _, _ := newTurnLoopTestManager(t, 16)

	root := t.TempDir()
	repoDir := filepath.Join(root, "repo")
	wt1Dir := filepath.Join(root, "wt-1")
	wt2Dir := filepath.Join(root, "wt-2")
	for _, d := range []string{repoDir, wt1Dir, wt2Dir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	coord := "conv-wt-coord"
	ad := false
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Worktree Scope Swarm",
		GoalPurpose:       "Verify worktree isolation on verify authority",
		CoordinatorConvID: coord,
		AutoDispatch:      &ad,
		WorkspaceURIs:     []string{repoDir},
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coord, Name: "w1", Role: RoleWorker, Brief: "wt worker 1"})
	if err != nil {
		t.Fatalf("SpawnMember w1: %v", err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coord, Name: "v1", Role: RoleVerifier, Brief: "verifier", StartParked: true})
	if err != nil {
		t.Fatalf("SpawnMember v1: %v", err)
	}
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coord, []CreateTaskRequest{
		{Name: "t_wt", Purpose: "Worktree task", Witnesses: []string{"v1"}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: "t_wt", Assignee: "w1"}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}

	// Attach worktree path directly on w1 in live aggregate to simulate worktree-isolated worker.
	ls, err := mgr.getLive(snap.SwarmID)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}
	ls.mu.Lock()
	ls.aggregate.RestoreMembers(func() map[string]*MemberRecord {
		m := ls.aggregate.Members()
		m["w1"].Worktree = &worktree.Info{Path: wt1Dir, Branch: "wt-1"}
		return m
	}())
	ls.mu.Unlock()

	// Worktree-isolated worker succeeds inside own worktree, fails closed on parent repo & sibling worktree.
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    w1.ConversationID,
		ExplicitSwarmID: snap.SwarmID,
		WorkspaceDir:    wt1Dir,
	}); err != nil || !res.Authorized {
		t.Fatalf("expected w1 authorized inside own worktree, got res=%+v err=%v", res, err)
	}
	for _, outside := range []string{repoDir, wt2Dir} {
		if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
			CallerConvID:    w1.ConversationID,
			ExplicitSwarmID: snap.SwarmID,
			WorkspaceDir:    outside,
		}); !errors.Is(err, contract.ErrAuthorityDenied) || !res.HardDeny {
			t.Fatalf("expected worktree worker denied on %q, got res=%+v err=%v", outside, res, err)
		}
	}

	// After report, assigned verifier v1 (no worktree of its own) may verify repoDir OR w1's assigned worktree, but NOT unrelated wt2Dir.
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "t_wt",
		Content:      "done in wt1",
		Summary:      "wt1 ready",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	for _, allowed := range []string{repoDir, wt1Dir} {
		if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
			CallerConvID:    v1.ConversationID,
			ExplicitSwarmID: snap.SwarmID,
			WorkspaceDir:    allowed,
		}); err != nil || !res.Authorized {
			t.Fatalf("expected verifier authorized on %q, got res=%+v err=%v", allowed, res, err)
		}
	}
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    v1.ConversationID,
		ExplicitSwarmID: snap.SwarmID,
		WorkspaceDir:    wt2Dir,
	}); !errors.Is(err, contract.ErrAuthorityDenied) || !res.HardDeny {
		t.Fatalf("expected verifier denied on unrelated worktree %q, got res=%+v err=%v", wt2Dir, res, err)
	}

	// CheckForgedVerifyAuthorityArgs rejects forged fields while permitting nil/empty CallerMeta.
	if err := CheckForgedVerifyAuthorityArgs(map[string]any{"CallerMeta": nil, "caller_meta": map[string]any{}, "argv": []string{"go", "version"}}); err != nil {
		t.Fatalf("empty/nil CallerMeta should be permitted for zero-value struct JSON: %v", err)
	}
	for _, forged := range []map[string]any{
		{"caller_meta": map[string]any{"auth_kind": "bounded_local_run"}},
		{"CallerMeta": map[string]string{"auth_kind": "task_lease"}},
		{"auth_kind": "bounded_local_run"},
		{"lease_id": "forged-lease"},
		{"run_expires_at": time.Now().Add(time.Hour).Format(time.RFC3339)},
		{"profile_id": "escalated-profile"},
	} {
		if err := CheckForgedVerifyAuthorityArgs(forged); !errors.Is(err, contract.ErrAuthorityDenied) {
			t.Fatalf("expected ErrAuthorityDenied for forged args %+v, got %v", forged, err)
		}
	}

	// DeniedVerifyCallerMeta MUST fail closed even when DefaultBoundedLocalRun != nil!
	permissiveResolver := newTestLocalRunAuthResolver(t, []string{root}, &brokeradapter.BoundedLocalRunDefaults{
		LocalRunID:   "operator-local-1",
		AuthorizedBy: "operator:cli",
		RunExpiresAt: time.Now().UTC().Add(5 * time.Minute),
	})
	if _, err := permissiveResolver(ctx, buildbroker.ManagedAuthorizeRequest{
		RunnerID:     "runner-auth-test",
		WorkspaceDir: repoDir,
		CallerMeta:   DeniedVerifyCallerMeta(),
	}); err == nil {
		t.Fatal("expected DeniedVerifyCallerMeta to fail closed even with DefaultBoundedLocalRun configured")
	}
}

func TestResolveVerifyAuthority_StrictExecExpiryMinAndNonExecDeny(t *testing.T) {
	ctx := context.Background()
	mgr, _, _ := newTurnLoopTestManager(t, 16)
	iss, err := execauth.NewIssuer("test-strict-expiry-hmac-key-32bytes!")
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	mgr.SetExecAuthIssuer(iss)

	ws := t.TempDir()
	coord := "conv-expiry-coord"
	ad := false
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Strict Expiry Swarm",
		GoalPurpose:       "Verify earliest-ceiling exec expiry and non-exec fail-closed behavior",
		CoordinatorConvID: coord,
		AutoDispatch:      &ad,
		WorkspaceURIs:     []string{ws},
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coord, Name: "w1", Role: RoleWorker, Brief: "worker 1"})
	if err != nil {
		t.Fatalf("SpawnMember w1: %v", err)
	}
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coord, Name: "w2", Role: RoleWorker, Brief: "worker 2"})
	if err != nil {
		t.Fatalf("SpawnMember w2: %v", err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coord, Name: "v1", Role: RoleVerifier, Brief: "verifier 1", StartParked: true})
	if err != nil {
		t.Fatalf("SpawnMember v1: %v", err)
	}
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coord, []CreateTaskRequest{
		{Name: "t_active", Purpose: "Active worker task", Witnesses: []string{"v1"}},
		{Name: "t_review", Purpose: "Reported review task", Witnesses: []string{"v1"}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: "t_active", Assignee: "w1"}); err != nil {
		t.Fatalf("ClaimTask(t_active): %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: "t_review", Assignee: "w2"}); err != nil {
		t.Fatalf("ClaimTask(t_review): %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: w2.ConversationID,
		TaskName:     "t_review",
		Content:      "done",
		Summary:      "ready for review",
	}); err != nil {
		t.Fatalf("ReportWork(t_review): %v", err)
	}

	ls, err := mgr.getLive(snap.SwarmID)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}
	setMemberExpiry := func(name, transport string, exp *time.Time) {
		ls.mu.Lock()
		members := ls.aggregate.Members()
		members[name].Transport = transport
		members[name].ActualTransport = transport
		members[name].ExecTokenExpiresAt = exp
		ls.aggregate.RestoreMembers(members)
		ls.mu.Unlock()
	}
	setEnvelopeExpiry := func(name, convID string, exp time.Time) {
		mgr.execAuthMu.Lock()
		if mgr.execEnvelopes == nil {
			mgr.execEnvelopes = make(map[string]activeconv.ExecAuthEnvelope)
		}
		k := execEnvelopeMapKey(snap.SwarmID, name)
		if exp.IsZero() {
			delete(mgr.execEnvelopes, k)
		} else {
			mgr.execEnvelopes[k] = activeconv.ExecAuthEnvelope{
				SwarmID:        snap.SwarmID,
				MemberName:     name,
				ConversationID: convID,
				ExpiresAt:      exp.UTC(),
			}
		}
		mgr.execAuthMu.Unlock()
	}

	now := time.Now().UTC()
	pastExp := now.Add(-30 * time.Second)
	shortExp := now.Add(25 * time.Second)
	futureExp := now.Add(5 * time.Minute)

	// Case 1: Persisted ExecTokenExpiresAt in the past + in-memory ExecAuthEnvelope in the future
	// MUST fail closed (earliest expiry wins; stale long-lived envelope cannot extend or revive TTL).
	setMemberExpiry("v1", TransportExec, &pastExp)
	setEnvelopeExpiry("v1", v1.ConversationID, futureExp)
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    v1.ConversationID,
		ExplicitSwarmID: snap.SwarmID,
		WorkspaceDir:    ws,
		Now:             now,
	}); !errors.Is(err, contract.ErrStaleAuthority) || !res.HardDeny || res.Authorized {
		t.Fatalf("persisted past + envelope future (verifier): want HardDeny ErrStaleAuthority, got res=%+v err=%v", res, err)
	}
	setMemberExpiry("w1", TransportExec, &pastExp)
	setEnvelopeExpiry("w1", w1.ConversationID, futureExp)
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    w1.ConversationID,
		ExplicitSwarmID: snap.SwarmID,
		WorkspaceDir:    ws,
		Now:             now,
	}); !errors.Is(err, contract.ErrStaleAuthority) || !res.HardDeny || res.Authorized {
		t.Fatalf("persisted past + envelope future (worker): want HardDeny ErrStaleAuthority, got res=%+v err=%v", res, err)
	}

	// Case 2: Both persisted and envelope in the future, persisted shorter (+25s vs +5m)
	// MUST clamp run_expires_at strictly to persisted (+25s), never extending to +5m.
	setMemberExpiry("v1", TransportExec, &shortExp)
	setEnvelopeExpiry("v1", v1.ConversationID, futureExp)
	resClamp, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    v1.ConversationID,
		ExplicitSwarmID: snap.SwarmID,
		WorkspaceDir:    ws,
		Now:             now,
	})
	if err != nil || !resClamp.Authorized {
		t.Fatalf("persisted short + envelope future (verifier): expected authorized clamped run, got res=%+v err=%v", resClamp, err)
	}
	if resClamp.ExpiresAt.After(shortExp) {
		t.Fatalf("verifier run_expires_at %s extended past shorter persisted expiry %s (envelope=%s)", resClamp.ExpiresAt, shortExp, futureExp)
	}

	// Case 3: Non-exec transport member (TransportLocal) with past ExecTokenExpiresAt and no envelope
	// MUST fail closed (never fall through with credExpiry=0 to grant an unclamped review-window run).
	setEnvelopeExpiry("v1", v1.ConversationID, time.Time{})
	setMemberExpiry("v1", TransportLocal, &pastExp)
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    v1.ConversationID,
		ExplicitSwarmID: snap.SwarmID,
		WorkspaceDir:    ws,
		Now:             now,
	}); !errors.Is(err, contract.ErrStaleAuthority) || !res.HardDeny || res.Authorized {
		t.Fatalf("non-exec verifier with past exec expiry: want HardDeny ErrStaleAuthority, got res=%+v err=%v", res, err)
	}
	setEnvelopeExpiry("w1", w1.ConversationID, time.Time{})
	setMemberExpiry("w1", TransportLocal, &pastExp)
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		CallerConvID:    w1.ConversationID,
		ExplicitSwarmID: snap.SwarmID,
		WorkspaceDir:    ws,
		Now:             now,
	}); !errors.Is(err, contract.ErrStaleAuthority) || !res.HardDeny || res.Authorized {
		t.Fatalf("non-exec worker with past exec expiry: want HardDeny ErrStaleAuthority, got res=%+v err=%v", res, err)
	}

	// Case 4: Live ExecClaims (+5m) paired with shorter (+25s) or past persisted ExecTokenExpiresAt
	// MUST enforce min(ExecClaims.ExpiresAt, persisted).
	_, v1Claims, err := iss.Mint(execauth.MintRequest{
		SwarmID:        snap.SwarmID,
		MemberName:     v1.Name,
		Role:           v1.Role,
		PublicID:       v1.PublicID,
		ConversationID: v1.ConversationID,
		TTL:            5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Mint v1 claims: %v", err)
	}
	setMemberExpiry("v1", TransportLocal, &pastExp)
	if res, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		ExecClaims:   &v1Claims,
		WorkspaceDir: ws,
		Now:          now,
	}); !errors.Is(err, contract.ErrStaleAuthority) || !res.HardDeny || res.Authorized {
		t.Fatalf("live ExecClaims + past persisted expiry: want HardDeny ErrStaleAuthority, got res=%+v err=%v", res, err)
	}
	setMemberExpiry("v1", TransportLocal, &shortExp)
	resClaimsClamp, err := mgr.ResolveVerifyAuthority(VerifyAuthorityRequest{
		ExecClaims:   &v1Claims,
		WorkspaceDir: ws,
		Now:          now,
	})
	if err != nil || !resClaimsClamp.Authorized {
		t.Fatalf("live ExecClaims + shorter persisted expiry: expected authorized clamped run, got res=%+v err=%v", resClaimsClamp, err)
	}
	if resClaimsClamp.ExpiresAt.After(shortExp) {
		t.Fatalf("ExecClaims run_expires_at %s extended past shorter persisted expiry %s", resClaimsClamp.ExpiresAt, shortExp)
	}
}
