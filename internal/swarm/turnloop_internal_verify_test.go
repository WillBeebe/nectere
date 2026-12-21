package swarm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/admission"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/brokeradapter"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
	"github.com/WillBeebe/nexum/v3/nex"
)

type managedInternalVerifyRig struct {
	mgr     *Manager
	fakeLS  *testFakeLS
	clk     *contract.FakeClock
	coord   *admission.Coordinator
	adapter *brokeradapter.Adapter
	broker  *buildbroker.Broker
	dir     string
}

func newManagedInternalVerifyRig(
	t *testing.T,
	enableTurnLoop bool,
	roots []string,
	defaultBounded *brokeradapter.BoundedLocalRunDefaults,
	customRunner buildbroker.CommandRunner,
) *managedInternalVerifyRig {
	t.Helper()
	if os.Getenv("GOWORK") != "" {
		t.Setenv("GOWORK", "off")
	}

	mgr, fakeLS, dir := newTurnLoopTestManager(t, 16)
	clk := contract.NewFakeClock(time.Now().UTC().Truncate(time.Second), "boot-internal-verify")

	verifyProfile := contract.ResourceProfile{
		ProfileID:       "local-verify-default",
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassTest,
		Vector:          contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024},
		MaxRuntime:      5 * time.Minute,
	}
	profiles := map[string]contract.ResourceProfile{verifyProfile.ProfileID: verifyProfile}

	pgidBackend, err := supervisor.NewProcessGroupBackend(clk, runtime.GOOS, true)
	if err != nil {
		t.Fatalf("NewProcessGroupBackend: %v", err)
	}
	evStore := evidence.NewStore(evidence.Config{Clock: clk})
	envelope := contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096}
	coord, rep, err := admission.OpenAndCutover(context.Background(), admission.Config{
		DBPath:            filepath.Join(t.TempDir(), "commons.db"),
		PoolID:            "pool-internal-verify",
		PoolIncarnation:   "inc-iv-01",
		PolicyRevision:    "pol-iv-1",
		OperatorCaps:      envelope,
		ParentLimits:      envelope,
		EnforcementMode:   pgidBackend.Mode(),
		HostOS:            pgidBackend.HostOS(),
		AllowPGIDFallback: true,
		Clock:             clk,
		Backend:           pgidBackend,
		Profiles:          profiles,
		EvidenceSink:      evStore,
		StartWindow:       30 * time.Second,
		DrainTimeout:      5 * time.Second,
	})
	if err != nil {
		t.Fatalf("admission.OpenAndCutover: %v (report=%+v)", err, rep)
	}
	t.Cleanup(func() { _ = coord.Close(context.Background()) })

	resolver, err := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
		PoolID:                  "pool-internal-verify",
		PoolIncarnation:         "inc-iv-01",
		ExpectedRunnerID:        "runner-internal-verify",
		OperatorPrincipal:       "local:tester",
		DefaultRootSwarmID:      "local-root-default",
		DefaultProfileID:        verifyProfile.ProfileID,
		Profiles:                profiles,
		PermittedWorkspaceRoots: roots,
		DefaultBoundedLocalRun:  defaultBounded,
	})
	if err != nil {
		t.Fatalf("NewLocalRunAuthResolver: %v", err)
	}

	adapter, err := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{
		Clock:        clk,
		AuthResolver: resolver,
	})
	if err != nil {
		t.Fatalf("NewCoordinatorAdapter: %v", err)
	}

	bCfg := buildbroker.Config{
		RunnerID:             "runner-internal-verify",
		HomeDir:              t.TempDir(),
		MaxConcurrent:        2,
		CacheDBPath:          filepath.Join(t.TempDir(), "receipts.db"),
		HostCapacityProvider: adapter.HostCapacityProvider(nil),
		Runner:               customRunner,
	}
	if customRunner != nil {
		bCfg.TreeHashProvider = func(context.Context, string) (string, string, error) {
			return strings.Repeat("1", 40), strings.Repeat("a", 64), nil
		}
		bCfg.PkgClosureProvider = func(context.Context, string, []string) (string, error) {
			return strings.Repeat("b", 64), nil
		}
	}
	broker, err := brokeradapter.NewManagedBroker(adapter, bCfg)
	if err != nil {
		t.Fatalf("NewManagedBroker: %v", err)
	}
	t.Cleanup(func() { _ = broker.Close() })

	if enableTurnLoop {
		if _, err := mgr.EnableTurnLoop(context.Background(), TurnLoopConfig{
			DBPath:           filepath.Join(dir, "turnloop.sqlite"),
			PoolOwner:        coord,
			PoolID:           "pool-internal-verify",
			Clock:            clk,
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		}); err != nil {
			t.Fatalf("EnableTurnLoop: %v", err)
		}
	}

	mgr.SetBuildBroker(broker)
	t.Cleanup(func() { mgr.SetBuildBroker(nil) })

	return &managedInternalVerifyRig{
		mgr:     mgr,
		fakeLS:  fakeLS,
		clk:     clk,
		coord:   coord,
		adapter: adapter,
		broker:  broker,
		dir:     dir,
	}
}

func makeTempGoVerifyWorkspace(t *testing.T, pkgRel, fileName, src, testSrc string) string {
	t.Helper()
	wsDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(wsDir, "go.mod"), []byte("module example.com/internalverify\n\ngo 1.24.0\n"), 0o644); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}
	pkgDir := filepath.Join(wsDir, filepath.FromSlash(pkgRel))
	if err := os.MkdirAll(pkgDir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", pkgDir, err)
	}
	if err := os.WriteFile(filepath.Join(pkgDir, fileName), []byte(src), 0o644); err != nil {
		t.Fatalf("write %s: %v", fileName, err)
	}
	if testSrc != "" {
		if err := os.WriteFile(filepath.Join(pkgDir, "svc_test.go"), []byte(testSrc), 0o644); err != nil {
			t.Fatalf("write svc_test.go: %v", err)
		}
	}
	return wsDir
}

func countStoredArtifactFiles(t *testing.T, dir string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0
		}
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	return len(entries)
}

func ensureTaskLeasedToWorker(t *testing.T, mgr *Manager, fakeLS *testFakeLS, swarmID string, worker *MemberRecord, taskName string) uint64 {
	t.Helper()
	st, ok := mgr.GetSwarm(swarmID)
	wantTrue(t, ok, "GetSwarm(%s)", swarmID)
	if tk := st.Tasks[taskName]; tk != nil && tk.Status == TaskStatusActive && tk.Assignee == worker.Name {
		// TurnLoop auto-dispatch already leased this task to worker; let its
		// initial dispatch wake settle so it does not race a subsequent MarkWait.
		waitUntil(t, 2*time.Second, "turnloop dispatch wake settled for "+worker.Name, func() bool {
			return len(fakeLS.sentFor(worker.ConversationID)) > 0
		})
		return tk.Generation
	}
	res, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      swarmID,
		CallerConvID: worker.ConversationID,
		TaskName:     taskName,
	})
	noErr(t, err, "self-ClaimTask "+taskName)
	return res.Generation
}

func TestInternalVerifyCallers_AutoVerifyOnReport_ManagedStrictDefault(t *testing.T) {
	t.Setenv(AutoVerifyOnReportEnv, "")
	wsDir := makeTempGoVerifyWorkspace(
		t,
		"internal/svc",
		"svc.go",
		"package svc\n\nfunc Value() int { return 42 }\n",
		"package svc\n\nimport \"testing\"\n\nfunc TestValue(t *testing.T) {\n\tif Value() != 42 { t.Fatal(\"bad\") }\n}\n",
	)

	// Default strict TTL: DefaultBoundedLocalRun == nil, real ProcessGroupBackend + real `go test`.
	rig := newManagedInternalVerifyRig(t, true, []string{wsDir}, nil, nil)
	ctx := context.Background()

	ad := false
	coordConv := "conv-coord-iv-report-1"
	snap, err := rig.mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Managed Auto-Verify Report",
		GoalPurpose:       "Verify ReportWork auto-verify routes through strict managed admission",
		CoordinatorConvID: coordConv,
		AutoDispatch:      &ad,
		AutoSettle:        false,
		WorkspaceURIs:     []string{"file://" + wsDir},
	})
	noErr(t, err, "InitSwarm")

	w1, err := rig.mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "worker 1"})
	noErr(t, err, "SpawnMember w1")
	_, err = rig.mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "verifier 1", StartParked: true})
	noErr(t, err, "SpawnMember v1")
	_, err = rig.mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{{
		Name:       "t_svc",
		Purpose:    "Update internal/svc/svc.go",
		OwnedPaths: []string{"internal/svc/svc.go"},
		Witnesses:  []string{"v1"},
	}})
	noErr(t, err, "CreateTasksBatch")
	ensureTaskLeasedToWorker(t, rig.mgr, rig.fakeLS, snap.SwarmID, w1, "t_svc")

	rec, err := rig.mgr.ReportWork(ReportWorkRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "t_svc",
		Content:      "Implemented Value() returning 42.",
		Summary:      "Implemented Value()",
	})
	noErr(t, err, "ReportWork")

	ref, ok := rec.Artifacts[VerifyReceiptSlotName]
	wantTrue(t, ok && ref.Digest != "", "expected managed auto-verify verify_receipt attached on ReportWork")

	artRes, err := rig.mgr.ReadArtifact(ReadArtifactRequest{
		SwarmID:  snap.SwarmID,
		TaskName: "t_svc",
		Slot:     VerifyReceiptSlotName,
	})
	noErr(t, err, "ReadArtifact verify_receipt")
	wantEq(t, artRes.Digest, ref.Digest, "verify_receipt digest mismatch")
	vr, err := ParseReportVerifyReceipt([]byte(artRes.Content))
	noErr(t, err, "ParseReportVerifyReceipt")
	noErr(t, VerifyReportReceipt(vr), "offline VerifyReportReceipt")
	wantEq(t, vr.Status, "pass", "expected PASS verify_receipt")
	wantEq(t, vr.ExitCode, 0, "expected exit code 0")

	st := rig.adapter.Stats()
	wantTrue(t, st.AuthorizedCalls >= 1 && st.GrantsIssued >= 1 && st.CommandsExecuted >= 1,
		"expected real managed admission execution, got stats=%+v", st)
	wantEq(t, st.AuthDeniedCalls, int64(0), "expected zero auth denials on legitimate worker lease")
}

func TestInternalVerifyCallers_AutoVerifyOnReport_RejectionsAndStaleEvidence(t *testing.T) {
	t.Setenv(AutoVerifyOnReportEnv, "")
	parentDir := t.TempDir()
	wsDir := filepath.Join(parentDir, "ws-main")
	foreignDir := filepath.Join(parentDir, "ws-foreign")
	wtA := filepath.Join(parentDir, "wt-a")
	wtB := filepath.Join(parentDir, "wt-b")
	for _, d := range []string{wsDir, foreignDir, wtA, wtB} {
		alphaDir := filepath.Join(d, "internal", "alpha")
		betaDir := filepath.Join(d, "internal", "beta")
		gammaDir := filepath.Join(d, "internal", "gamma")
		for _, pd := range []string{alphaDir, betaDir, gammaDir} {
			noErr(t, os.MkdirAll(pd, 0o755), "mkdir "+pd)
		}
		writeTestFile(t, filepath.Join(d, "go.mod"), "module example.com/test\n\ngo 1.24.0\n")
		writeTestFile(t, filepath.Join(alphaDir, "a.go"), "package alpha\nfunc A() int { return 1 }\n")
		writeTestFile(t, filepath.Join(betaDir, "b.go"), "package beta\nfunc B() int { return 2 }\n")
		writeTestFile(t, filepath.Join(gammaDir, "g.go"), "package gamma\nfunc G() int { return 3 }\n")
	}

	var (
		runnerCalls atomic.Int32
		runnerMu    sync.Mutex
		runnerHook  func(ctx context.Context, spec buildbroker.ExecSpec)
	)
	customRunner := func(ctx context.Context, spec buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
		runnerCalls.Add(1)
		runnerMu.Lock()
		hook := runnerHook
		runnerMu.Unlock()
		if hook != nil {
			hook(ctx, spec)
		}
		out := "ok  \texample.com/test/internal/alpha\t0.004s\n"
		return buildbroker.ExecOutput{
			ExitCode:     0,
			StdoutSHA256: sha256HexString(out),
			StdoutTail:   out,
			StdoutBytes:  int64(len(out)),
			DurationMs:   4,
		}, nil
	}

	rig := newManagedInternalVerifyRig(t, true, []string{parentDir}, nil, customRunner)
	iss, err := execauth.NewIssuer("internal-verify-test-hmac-secret-32b!!")
	noErr(t, err, "NewIssuer")
	rig.mgr.SetExecAuthIssuer(iss)

	ctx := context.Background()
	ad := false
	coordConv := "conv-coord-iv-neg"
	snap, err := rig.mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Auto-Verify Negative Cases",
		GoalPurpose:       "Verify strict fail-closed rejection and zero stale evidence",
		CoordinatorConvID: coordConv,
		AutoDispatch:      &ad,
		AutoSettle:        false,
		WorkspaceURIs:     []string{"file://" + wsDir},
	})
	noErr(t, err, "InitSwarm")

	w1, err := rig.mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "worker 1"})
	noErr(t, err, "SpawnMember w1")
	_, err = rig.mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "verifier 1", StartParked: true})
	noErr(t, err, "SpawnMember v1")
	_, err = rig.mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{{
		Name:       "t_neg",
		Purpose:    "Edit alpha",
		OwnedPaths: []string{"internal/alpha/a.go"},
		Witnesses:  []string{"v1"},
	}})
	noErr(t, err, "CreateTasksBatch")
	ensureTaskLeasedToWorker(t, rig.mgr, rig.fakeLS, snap.SwarmID, w1, "t_neg")

	ls, err := rig.mgr.getLive(snap.SwarmID)
	noErr(t, err, "getLive")

	t.Run("foreign_workspace_and_worktree_escape_rejected", func(t *testing.T) {
		before := runnerCalls.Load()
		_, _, err := rig.mgr.maybeAutoVerifyOnReport(ls.artifacts, snap.SwarmID, "t_neg", 1, nex.WorkCompleted, false, foreignDir, []string{"internal/alpha/a.go"})
		wantTrue(t, errors.Is(err, contract.ErrAuthorityDenied), "expected ErrAuthorityDenied for foreign workspace, got %v", err)
		wantEq(t, runnerCalls.Load(), before, "broker must not execute on foreign workspace")

		// Confine w1 to wtA; attempting auto-verify in wsDir or wtB must fail closed.
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) {
			m.Worktree = &worktree.Info{Path: wtA, Branch: "wt-a"}
		})
		ls.mu.Unlock()
		defer func() {
			ls.mu.Lock()
			mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.Worktree = nil })
			ls.mu.Unlock()
		}()

		_, _, err = rig.mgr.maybeAutoVerifyOnReport(ls.artifacts, snap.SwarmID, "t_neg", 1, nex.WorkCompleted, false, wsDir, []string{"internal/alpha/a.go"})
		wantTrue(t, errors.Is(err, contract.ErrAuthorityDenied), "expected ErrAuthorityDenied when worktree worker targets parent wsDir, got %v", err)
		_, _, err = rig.mgr.maybeAutoVerifyOnReport(ls.artifacts, snap.SwarmID, "t_neg", 1, nex.WorkCompleted, false, wtB, []string{"internal/alpha/a.go"})
		wantTrue(t, errors.Is(err, contract.ErrAuthorityDenied), "expected ErrAuthorityDenied when worktree worker targets peer wtB, got %v", err)
		wantEq(t, runnerCalls.Load(), before, "broker must not execute on worktree escape")
	})

	t.Run("wrong_generation_missing_identity_and_reviewer_boundary", func(t *testing.T) {
		before := runnerCalls.Load()

		// Wrong generation.
		_, _, err := rig.mgr.maybeAutoVerifyOnReport(ls.artifacts, snap.SwarmID, "t_neg", 99, nex.WorkCompleted, false, wsDir, []string{"internal/alpha/a.go"})
		wantTrue(t, errors.Is(err, contract.ErrStaleAuthority), "expected ErrStaleAuthority for wrong generation, got %v", err)

		// Missing conversation identity.
		origConv := w1.ConversationID
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.ConversationID = "" })
		ls.mu.Unlock()
		_, _, err = rig.mgr.maybeAutoVerifyOnReport(ls.artifacts, snap.SwarmID, "t_neg", 1, nex.WorkCompleted, false, wsDir, []string{"internal/alpha/a.go"})
		wantTrue(t, errors.Is(err, contract.ErrAuthorityDenied), "expected ErrAuthorityDenied for missing ConversationID, got %v", err)
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.ConversationID = origConv })
		ls.mu.Unlock()

		// Verifier role boundary: task assigned to RoleVerifier must never obtain worker AuthTaskLease.
		ls.mu.Lock()
		mutateTaskForTest(ls, "t_neg", func(tk *TaskRecord) { tk.Assignee = "v1" })
		ls.mu.Unlock()
		_, _, err = rig.mgr.maybeAutoVerifyOnReport(ls.artifacts, snap.SwarmID, "t_neg", 1, nex.WorkCompleted, false, wsDir, []string{"internal/alpha/a.go"})
		wantTrue(t, errors.Is(err, contract.ErrAuthorityDenied), "expected ErrAuthorityDenied for RoleVerifier assignee, got %v", err)
		ls.mu.Lock()
		mutateTaskForTest(ls, "t_neg", func(tk *TaskRecord) { tk.Assignee = "w1" })
		ls.mu.Unlock()

		// Coordinator role boundary: RoleCoordinator cannot masquerade as worker lease holder.
		ls.mu.Lock()
		mutateTaskForTest(ls, "t_neg", func(tk *TaskRecord) { tk.Assignee = RoleCoordinator })
		ls.mu.Unlock()
		_, _, err = rig.mgr.maybeAutoVerifyOnReport(ls.artifacts, snap.SwarmID, "t_neg", 1, nex.WorkCompleted, false, wsDir, []string{"internal/alpha/a.go"})
		wantTrue(t, errors.Is(err, contract.ErrAuthorityDenied), "expected ErrAuthorityDenied for RoleCoordinator assignee, got %v", err)
		ls.mu.Lock()
		mutateTaskForTest(ls, "t_neg", func(tk *TaskRecord) { tk.Assignee = "w1" })
		ls.mu.Unlock()

		wantEq(t, runnerCalls.Load(), before, "broker must not execute for any rejected identity/role/generation")
	})

	t.Run("expired_lease_height_exec_expiry_revocation_and_deadline", func(t *testing.T) {
		before := runnerCalls.Load()

		// 1. Expired LeaseUntilHeight.
		ls.mu.Lock()
		origUntil := ls.aggregate.Task("t_neg").Lease.LeaseUntilHeight
		mutateTaskForTest(ls, "t_neg", func(tk *TaskRecord) { tk.Lease.LeaseUntilHeight = ls.aggregate.Height() })
		ls.mu.Unlock()
		_, _, err := rig.mgr.maybeAutoVerifyOnReport(ls.artifacts, snap.SwarmID, "t_neg", 1, nex.WorkCompleted, false, wsDir, []string{"internal/alpha/a.go"})
		wantTrue(t, errors.Is(err, contract.ErrStaleAuthority), "expected ErrStaleAuthority on expired lease height, got %v", err)
		ls.mu.Lock()
		mutateTaskForTest(ls, "t_neg", func(tk *TaskRecord) { tk.Lease.LeaseUntilHeight = origUntil })
		ls.mu.Unlock()

		// 2. Non-exec member with expired persisted ExecTokenExpiresAt + future envelope -> earliest wins (fail closed).
		past := rig.clk.NowUTC().Add(-2 * time.Minute)
		future := rig.clk.NowUTC().Add(30 * time.Minute)
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.ExecTokenExpiresAt = &past })
		ls.mu.Unlock()
		rig.mgr.execAuthMu.Lock()
		if rig.mgr.execEnvelopes == nil {
			rig.mgr.execEnvelopes = make(map[string]activeconv.ExecAuthEnvelope)
		}
		rig.mgr.execEnvelopes[execEnvelopeMapKey(snap.SwarmID, "w1")] = activeconv.ExecAuthEnvelope{
			Version:        activeconv.ExecAuthEnvelopeVersion,
			SwarmID:        snap.SwarmID,
			MemberName:     "w1",
			Role:           RoleWorker,
			ConversationID: w1.ConversationID,
			ExpiresAt:      future,
		}
		rig.mgr.execAuthMu.Unlock()
		_, _, err = rig.mgr.maybeAutoVerifyOnReport(ls.artifacts, snap.SwarmID, "t_neg", 1, nex.WorkCompleted, false, wsDir, []string{"internal/alpha/a.go"})
		wantTrue(t, errors.Is(err, contract.ErrStaleAuthority), "expected ErrStaleAuthority when persisted expiry is past and envelope is future, got %v", err)
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.ExecTokenExpiresAt = nil })
		ls.mu.Unlock()
		rig.mgr.execAuthMu.Lock()
		delete(rig.mgr.execEnvelopes, execEnvelopeMapKey(snap.SwarmID, "w1"))
		rig.mgr.execAuthMu.Unlock()

		// 3. TransportExec member with real minted token succeeds while valid, fails closed after revocation.
		pubID := ls.aggregate.Member("w1").PublicID
		env, execClaims, err := rig.mgr.mintExecAuthForMember(snap.SwarmID, "w1", RoleWorker, pubID, w1.ConversationID, wsDir, 5*time.Minute, 0, false)
		noErr(t, err, "mintExecAuthForMember")
		expTime := env.ExpiresAt.UTC()
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) {
			m.Transport = TransportExec
			m.ExecTokenGeneration = execClaims.Generation
			m.ExecTokenExpiresAt = &expTime
		})
		ls.mu.Unlock()
		vrOK, refOK, err := rig.mgr.maybeAutoVerifyOnReport(ls.artifacts, snap.SwarmID, "t_neg", 1, nex.WorkCompleted, false, wsDir, []string{"internal/alpha/a.go"})
		noErr(t, err, "valid TransportExec member should auto-verify")
		wantTrue(t, vrOK != nil && refOK.Digest != "", "expected signed receipt for valid TransportExec member")
		afterValid := runnerCalls.Load()
		wantEq(t, afterValid, before+1, "expected exactly 1 run for valid TransportExec")

		// Revoke exec token -> must fail closed immediately even though persisted ExecTokenExpiresAt is still in the future.
		rig.mgr.revokeExecMember(snap.SwarmID, "w1")
		_, _, err = rig.mgr.maybeAutoVerifyOnReport(ls.artifacts, snap.SwarmID, "t_neg", 1, nex.WorkCompleted, false, wsDir, []string{"internal/alpha/a.go"})
		wantTrue(t, errors.Is(err, contract.ErrStaleAuthority), "expected ErrStaleAuthority after TransportExec token revocation, got %v", err)
		wantEq(t, runnerCalls.Load(), afterValid, "broker must not run after TransportExec revocation")

		// Simulated daemon restart (persisted ExecTokenGeneration > 0 with nil in-memory execAuth issuer/envelope) -> must fail closed.
		rig.mgr.SetExecAuthIssuer(nil)
		_, _, err = rig.mgr.maybeAutoVerifyOnReport(ls.artifacts, snap.SwarmID, "t_neg", 1, nex.WorkCompleted, false, wsDir, []string{"internal/alpha/a.go"})
		wantTrue(t, errors.Is(err, contract.ErrStaleAuthority), "expected ErrStaleAuthority for persisted TransportExec without live issuer/envelope, got %v", err)
		wantEq(t, runnerCalls.Load(), afterValid, "broker must not run without live exec auth issuer after restart")
		rig.mgr.SetExecAuthIssuer(iss)

		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) {
			m.Transport = ""
			m.ExecTokenGeneration = 0
			m.ExecTokenExpiresAt = nil
		})
		ls.mu.Unlock()
	})

	t.Run("timeout_clamped_to_authority_deadline_no_ttl_extension", func(t *testing.T) {
		shortExpiry := rig.clk.NowUTC().Add(1500 * time.Millisecond)
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.ExecTokenExpiresAt = &shortExpiry })
		ls.mu.Unlock()
		defer func() {
			ls.mu.Lock()
			mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.ExecTokenExpiresAt = nil })
			ls.mu.Unlock()
		}()

		var observedRemaining time.Duration
		runnerMu.Lock()
		runnerHook = func(ctx context.Context, _ buildbroker.ExecSpec) {
			if dl, ok := ctx.Deadline(); ok {
				observedRemaining = time.Until(dl)
			}
		}
		runnerMu.Unlock()
		defer func() {
			runnerMu.Lock()
			runnerHook = nil
			runnerMu.Unlock()
		}()

		// Distinct package ./internal/beta guarantees cache miss so customRunner observes clamped ctx.Deadline.
		vr, ref, err := rig.mgr.maybeAutoVerifyOnReport(ls.artifacts, snap.SwarmID, "t_neg", 1, nex.WorkCompleted, false, wsDir, []string{"internal/beta/b.go"})
		noErr(t, err, "auto-verify within tight authority window")
		wantTrue(t, vr != nil && ref.Digest != "", "expected receipt")
		wantTrue(t, observedRemaining > 0 && observedRemaining <= 2500*time.Millisecond,
			"expected run deadline strictly clamped to remaining authority window (<=2.5s), got %v", observedRemaining)
	})

	t.Run("mid_flight_invalidation_stores_zero_stale_evidence", func(t *testing.T) {
		freshArtsDir := t.TempDir()
		freshArts, err := OpenArtifactStore(freshArtsDir)
		noErr(t, err, "OpenArtifactStore")

		ls.mu.Lock()
		origUntil := ls.aggregate.Task("t_neg").Lease.LeaseUntilHeight
		ls.mu.Unlock()

		// While broker.Run is in flight, expire the task lease before Receipt storage.
		var hookRan atomic.Bool
		runnerMu.Lock()
		runnerHook = func(_ context.Context, _ buildbroker.ExecSpec) {
			hookRan.Store(true)
			ls.mu.Lock()
			mutateTaskForTest(ls, "t_neg", func(tk *TaskRecord) {
				tk.Lease.LeaseUntilHeight = ls.aggregate.Height()
			})
			ls.mu.Unlock()
		}
		runnerMu.Unlock()
		defer func() {
			runnerMu.Lock()
			runnerHook = nil
			runnerMu.Unlock()
			ls.mu.Lock()
			mutateTaskForTest(ls, "t_neg", func(tk *TaskRecord) {
				tk.Lease.LeaseUntilHeight = origUntil
			})
			ls.mu.Unlock()
		}()

		// Distinct package ./internal/gamma guarantees cache miss so runnerHook mutates lease mid-flight.
		vr, ref, err := rig.mgr.maybeAutoVerifyOnReport(freshArts, snap.SwarmID, "t_neg", 1, nex.WorkCompleted, false, wsDir, []string{"internal/gamma/g.go"})
		wantTrue(t, hookRan.Load(), "expected runnerHook to execute on cache miss")
		wantTrue(t, errors.Is(err, contract.ErrStaleAuthority), "expected ErrStaleAuthority when lease expires mid-flight, got %v", err)
		wantTrue(t, vr == nil && ref.Digest == "", "stale auto-verify must return nil receipt and empty ref")
		wantEq(t, countStoredArtifactFiles(t, freshArtsDir), 0, "zero stale verify_receipt artifacts may be persisted in ArtifactStore")
	})

	t.Run("no_shadow_fallback_when_managed_broker_missing", func(t *testing.T) {
		rig.mgr.SetBuildBroker(nil)
		defer rig.mgr.SetBuildBroker(rig.broker)

		vr, ref, err := rig.mgr.maybeAutoVerifyOnReport(ls.artifacts, snap.SwarmID, "t_neg", 1, nex.WorkCompleted, false, wsDir, []string{"internal/alpha/a.go"})
		wantTrue(t, errors.Is(err, contract.ErrAuthorityDenied), "managed mode with nil broker must explicitly defer/fail closed, got %v", err)
		wantTrue(t, vr == nil && ref.Digest == "", "must not produce synthetic receipt when managed broker is missing")
	})
}

func TestInternalVerifyCallers_PkgRecoveryProbe_ManagedStrictDefault(t *testing.T) {
	wsDir := makeTempGoVerifyWorkspace(
		t,
		"pkg/b",
		"b.go",
		"package b\n\nfunc Broken() int { return undefinedSymbol }\n",
		"",
	)
	srcPath := filepath.Join(wsDir, "pkg", "b", "b.go")

	// Real managed BuildBroker with strict default TTL (DefaultBoundedLocalRun == nil), real `go build ./pkg/b`.
	rig := newManagedInternalVerifyRig(t, true, []string{wsDir}, nil, nil)
	ctx := context.Background()

	ad := false
	coordConv := "conv-coord-iv-probe-1"
	snap, err := rig.mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Managed Pkg Recovery Probe",
		GoalPurpose:       "Verify watchdog package recovery probes use scoped AuthTaskLease through managed admission",
		CoordinatorConvID: coordConv,
		AutoDispatch:      &ad,
		AutoSettle:        false,
		WorkspaceURIs:     []string{"file://" + wsDir},
	})
	noErr(t, err, "InitSwarm")

	wBlocked, err := rig.mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-blocked", Role: RoleWorker, Brief: "blocked worker"})
	noErr(t, err, "SpawnMember w-blocked")
	_, err = rig.mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "verifier", StartParked: true})
	noErr(t, err, "SpawnMember v1")
	_, err = rig.mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{{
		Name:      "t_consumer",
		Purpose:   "Consume pkg/b",
		Witnesses: []string{"v1"},
	}})
	noErr(t, err, "CreateTasksBatch")
	gen := ensureTaskLeasedToWorker(t, rig.mgr, rig.fakeLS, snap.SwarmID, wBlocked, "t_consumer")

	_, err = rig.mgr.MarkWaitWithOptions(snap.SwarmID, wBlocked.ConversationID, WakeModeMentions, WaitOptions{
		AllowParkWithActiveLease: true,
		BlockedOnPkg:             "./pkg/b",
		MaxWaitSec:               1,
	})
	noErr(t, err, "MarkWaitWithOptions")

	sa := stalledActiveTask{
		swarmID:         snap.SwarmID,
		taskName:        "t_consumer",
		generation:      gen,
		assignee:        "w-blocked",
		assigneeConvID:  wBlocked.ConversationID,
		coordConvID:     coordConv,
		waitingExplicit: true,
	}

	// Probe 1: broken package -> real managed `go build ./pkg/b` exits non-zero, records RedProbeFailures=1.
	handledRed := rig.mgr.runWaitingPkgProbeDecision(sa, false)
	wantTrue(t, handledRed, "expected red probe handled")
	stAfterRed, okRed := rig.mgr.GetSwarm(snap.SwarmID)
	wantTrue(t, okRed, "GetSwarm after red")
	wantEq(t, stAfterRed.Members["w-blocked"].RedProbeFailures, 1, "expected RedProbeFailures=1 on real red build")
	wantTrue(t, stAfterRed.Members["w-blocked"].WaitingExplicit, "worker must stay parked on red build")

	adStats1 := rig.adapter.Stats()
	wantEq(t, adStats1.AuthorizedCalls, int64(1), "expected 1 authorized managed broker probe")
	wantEq(t, adStats1.GrantsIssued, int64(1), "expected 1 managed admission grant")
	wantEq(t, adStats1.AuthDeniedCalls, int64(0), "expected 0 auth denials")

	// Fix pkg/b and run Probe 2 -> real managed `go build ./pkg/b` exits 0 and wakes w-blocked.
	writeTestFile(t, srcPath, "package b\n\nfunc Fixed() int { return 7 }\n")
	beforeWakes := len(rig.fakeLS.sentFor(wBlocked.ConversationID))
	handledGreen := rig.mgr.runWaitingPkgProbeDecision(sa, false)
	wantTrue(t, handledGreen, "expected green probe handled")

	stAfterGreen, okGreen := rig.mgr.GetSwarm(snap.SwarmID)
	wantTrue(t, okGreen, "GetSwarm after green")
	wantTrue(t, !stAfterGreen.Members["w-blocked"].WaitingExplicit, "WaitingExplicit cleared after managed green probe")
	wantEq(t, stAfterGreen.Members["w-blocked"].BlockedOnPkg, "", "BlockedOnPkg cleared after managed green probe")

	waitUntil(t, 2*time.Second, "w-blocked woken after managed green probe", func() bool {
		for _, msg := range rig.fakeLS.sentFor(wBlocked.ConversationID)[beforeWakes:] {
			if strings.Contains(msg.Prompt, "[PACKAGE BUILD RECOVERED]") {
				return true
			}
		}
		return false
	})

	adStats2 := rig.adapter.Stats()
	wantEq(t, adStats2.AuthorizedCalls, int64(2), "expected 2 authorized managed broker probes")
	wantEq(t, adStats2.GrantsIssued, int64(2), "expected 2 managed admission grants")
}

func TestInternalVerifyCallers_PkgRecoveryProbe_DeferralBoundariesAndNoFallback(t *testing.T) {
	parentDir := t.TempDir()
	wsDir := filepath.Join(parentDir, "ws-main")
	foreignDir := filepath.Join(parentDir, "ws-foreign")
	wtA := filepath.Join(parentDir, "wt-a")
	wtB := filepath.Join(parentDir, "wt-b")
	for _, d := range []string{wsDir, foreignDir, wtA, wtB} {
		pkgDir := filepath.Join(d, "pkg", "b")
		noErr(t, os.MkdirAll(pkgDir, 0o755), "mkdir "+pkgDir)
		writeTestFile(t, filepath.Join(d, "go.mod"), "module example.com/probeb\n\ngo 1.24.0\n")
		// Valid compiling Go package so any unintended shadow fallback would report GREEN!
		writeTestFile(t, filepath.Join(pkgDir, "b.go"), "package b\n\nfunc OK() int { return 1 }\n")
	}

	setupParkedWorker := func(t *testing.T, enableTurnLoop bool, defaultBounded *brokeradapter.BoundedLocalRunDefaults, customRunner buildbroker.CommandRunner) (*managedInternalVerifyRig, string, string, *MemberRecord, *liveSwarm, stalledActiveTask) {
		t.Helper()
		rig := newManagedInternalVerifyRig(t, enableTurnLoop, []string{parentDir}, defaultBounded, customRunner)
		ctx := context.Background()
		ad := false
		coordConv := "conv-coord-probe-def-" + sanitizeTurnLoopToken(t.Name(), 24)
		snap, err := rig.mgr.InitSwarm(ctx, InitSwarmRequest{
			Title:             "Probe Deferral " + t.Name(),
			GoalPurpose:       "Verify explicit deferral and zero shadow fallback",
			CoordinatorConvID: coordConv,
			AutoDispatch:      &ad,
			AutoSettle:        false,
			WorkspaceURIs:     []string{"file://" + wsDir},
		})
		noErr(t, err, "InitSwarm")
		w1, err := rig.mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "worker"})
		noErr(t, err, "SpawnMember w1")
		_, err = rig.mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "verifier", StartParked: true})
		noErr(t, err, "SpawnMember v1")
		_, err = rig.mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{{
			Name:      "t_wait",
			Purpose:   "Wait on pkg/b",
			Witnesses: []string{"v1"},
		}})
		noErr(t, err, "CreateTasksBatch")
		gen := ensureTaskLeasedToWorker(t, rig.mgr, rig.fakeLS, snap.SwarmID, w1, "t_wait")
		_, err = rig.mgr.MarkWaitWithOptions(snap.SwarmID, w1.ConversationID, WakeModeMentions, WaitOptions{
			AllowParkWithActiveLease: true,
			BlockedOnPkg:             "./pkg/b",
			MaxWaitSec:               1,
		})
		noErr(t, err, "MarkWaitWithOptions")
		ls, err := rig.mgr.getLive(snap.SwarmID)
		noErr(t, err, "getLive")
		sa := stalledActiveTask{
			swarmID:         snap.SwarmID,
			taskName:        "t_wait",
			generation:      gen,
			assignee:        "w1",
			assigneeConvID:  w1.ConversationID,
			coordConvID:     coordConv,
			waitingExplicit: true,
		}
		return rig, snap.SwarmID, coordConv, w1, ls, sa
	}

	countBoardAction := func(t *testing.T, mgr *Manager, swarmID, coordConv, action string) int {
		t.Helper()
		entries, _, err := mgr.ReadBoard(swarmID, coordConv, 0, "", "", "", 500)
		noErr(t, err, "ReadBoard")
		n := 0
		for _, e := range entries {
			if e.Action == action {
				n++
			}
		}
		return n
	}

	t.Run("managed_missing_broker_no_shadow_fallback_to_default_broker", func(t *testing.T) {
		rig, sid, coordConv, w1, _, sa := setupParkedWorker(t, true, nil, nil)
		// Clear BuildBroker while TurnLoop is active: must NEVER fall back to getDefaultPkgProbeBroker().
		rig.mgr.SetBuildBroker(nil)
		beforeWakes := len(rig.fakeLS.sentFor(w1.ConversationID))

		handled := rig.mgr.runWaitingPkgProbeDecision(sa, false)
		wantTrue(t, handled, "expected explicit deferral handled")
		// Second tick must remain deduped (not spam package_probe_deferred).
		handled2 := rig.mgr.runWaitingPkgProbeDecision(sa, true)
		wantTrue(t, handled2, "expected second tick deferral handled")

		st, ok := rig.mgr.GetSwarm(sid)
		wantTrue(t, ok, "GetSwarm")
		wantTrue(t, st.Members["w1"].WaitingExplicit, "must remain parked (shadow fallback would have compiled green and woken w1)")
		wantEq(t, st.Members["w1"].RedProbeFailures, 0, "deferral must not count as red build failure")
		wantEq(t, len(rig.fakeLS.sentFor(w1.ConversationID)), beforeWakes, "no false wake on deferred probe")
		wantEq(t, countBoardAction(t, rig.mgr, sid, coordConv, "package_probe_deferred"), 1, "expected exactly 1 deduped package_probe_deferred board entry")
		wantEq(t, countBoardAction(t, rig.mgr, sid, coordConv, "package_probe_failed"), 0, "deferral must not emit package_probe_failed")
		wantEq(t, countBoardAction(t, rig.mgr, sid, coordConv, "package_probe_escalated"), 0, "deferral must not emit package_probe_escalated")

		// Direct unscoped runPkgBuildProbe in managed mode must also fail closed without default broker fallback.
		unscoped := rig.mgr.runPkgBuildProbe(context.Background(), wsDir, "./pkg/b")
		wantTrue(t, !unscoped.Green && errors.Is(unscoped.Err, contract.ErrAuthorityDenied),
			"expected unscoped runPkgBuildProbe to fail closed in managed mode, got %+v", unscoped)
	})

	t.Run("expired_lease_height_and_exec_expiry_defer_explicitly", func(t *testing.T) {
		var calls atomic.Int32
		rig, sid, coordConv, w1, ls, sa := setupParkedWorker(t, true, nil, nil)
		rig.mgr.SetPkgBuildProbe(func(context.Context, string, string) swarmruntime.PkgProbeResult {
			calls.Add(1)
			return swarmruntime.PkgProbeResult{Green: true}
		})

		// Expire lease height.
		ls.mu.Lock()
		origUntil := ls.aggregate.Task("t_wait").Lease.LeaseUntilHeight
		mutateTaskForTest(ls, "t_wait", func(tk *TaskRecord) { tk.Lease.LeaseUntilHeight = ls.aggregate.Height() })
		ls.mu.Unlock()

		wantTrue(t, rig.mgr.runWaitingPkgProbeDecision(sa, false), "expired lease must be explicitly deferred")
		wantEq(t, calls.Load(), int32(0), "probe must not execute when lease height expired")
		st, ok := rig.mgr.GetSwarm(sid)
		wantTrue(t, ok, "GetSwarm")
		wantEq(t, st.Members["w1"].RedProbeFailures, 0, "expired lease deferral must not increment RedProbeFailures")
		wantTrue(t, st.Members["w1"].WaitingExplicit, "worker stays parked on expired lease deferral")
		wantEq(t, countBoardAction(t, rig.mgr, sid, coordConv, "package_probe_deferred"), 1, "expected package_probe_deferred entry")

		// Restore lease height, expire non-exec ExecTokenExpiresAt.
		past := rig.clk.NowUTC().Add(-time.Minute)
		ls.mu.Lock()
		mutateTaskForTest(ls, "t_wait", func(tk *TaskRecord) { tk.Lease.LeaseUntilHeight = origUntil })
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.ExecTokenExpiresAt = &past })
		ls.mu.Unlock()
		out := rig.mgr.runScopedPkgBuildProbe(context.Background(), sid, "t_wait", 1, w1.Name, wsDir, "./pkg/b")
		wantTrue(t, out.Deferred && errors.Is(out.DeferErr, contract.ErrStaleAuthority),
			"expected ErrStaleAuthority deferral for expired exec credential, got %+v", out)
		wantEq(t, calls.Load(), int32(0), "probe must not execute when exec credential expired")
	})

	t.Run("foreign_assignee_foreign_workspace_and_verifier_boundary_rejected", func(t *testing.T) {
		var calls atomic.Int32
		rig, sid, coordConv, _, ls, sa := setupParkedWorker(t, true, nil, nil)
		rig.mgr.SetPkgBuildProbe(func(context.Context, string, string) swarmruntime.PkgProbeResult {
			calls.Add(1)
			return swarmruntime.PkgProbeResult{Green: true}
		})

		// Foreign assignee.
		out := rig.mgr.runScopedPkgBuildProbe(context.Background(), sid, "t_wait", 1, "foreign-worker", wsDir, "./pkg/b")
		wantTrue(t, out.Deferred && errors.Is(out.DeferErr, contract.ErrAuthorityDenied), "expected foreign assignee denied, got %+v", out)

		// Foreign workspace directory outside WorkspaceURIs.
		out = rig.mgr.runScopedPkgBuildProbe(context.Background(), sid, "t_wait", 1, "w1", foreignDir, "./pkg/b")
		wantTrue(t, out.Deferred && errors.Is(out.DeferErr, contract.ErrAuthorityDenied), "expected foreign workspace denied, got %+v", out)

		// Worktree escape.
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) {
			m.Worktree = &worktree.Info{Path: wtA, Branch: "wt-a"}
		})
		ls.mu.Unlock()
		out = rig.mgr.runScopedPkgBuildProbe(context.Background(), sid, "t_wait", 1, "w1", wtB, "./pkg/b")
		wantTrue(t, out.Deferred && errors.Is(out.DeferErr, contract.ErrAuthorityDenied), "expected peer worktree denied, got %+v", out)
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.Worktree = nil })
		ls.mu.Unlock()

		// Verifier role boundary: verifier parked on BlockedOnPkg must defer with ErrAuthorityDenied.
		ls.mu.Lock()
		mutateMemberForTest(ls, "w1", func(m *MemberRecord) { m.Role = RoleVerifier })
		ls.mu.Unlock()
		wantTrue(t, rig.mgr.runWaitingPkgProbeDecision(sa, false), "verifier role must be deferred")
		wantEq(t, countBoardAction(t, rig.mgr, sid, coordConv, "package_probe_deferred"), 1, "verifier boundary deferral recorded")
		wantEq(t, calls.Load(), int32(0), "probe must never execute for foreign/verifier boundaries")
	})

	t.Run("mid_flight_invalidation_rejects_stale_green_and_stale_red_evidence", func(t *testing.T) {
		// Part A: lease expires during a GREEN probe -> must NOT wake member with stale green evidence.
		rigA, sidA, coordConvA, wA, lsA, saA := setupParkedWorker(t, true, nil, nil)
		beforeWakes := len(rigA.fakeLS.sentFor(wA.ConversationID))
		rigA.mgr.SetPkgBuildProbe(func(context.Context, string, string) swarmruntime.PkgProbeResult {
			lsA.mu.Lock()
			mutateTaskForTest(lsA, "t_wait", func(tk *TaskRecord) {
				tk.Lease.LeaseUntilHeight = lsA.aggregate.Height()
			})
			lsA.mu.Unlock()
			return swarmruntime.PkgProbeResult{Green: true, ExitCode: 0, ReceiptHash: "stale-green-hash"}
		})
		wantTrue(t, rigA.mgr.runWaitingPkgProbeDecision(saA, false), "mid-flight stale green handled via deferral")
		stA, okA := rigA.mgr.GetSwarm(sidA)
		wantTrue(t, okA, "GetSwarm A")
		wantTrue(t, stA.Members["w1"].WaitingExplicit, "must NOT clear WaitingExplicit on stale green probe")
		wantEq(t, len(rigA.fakeLS.sentFor(wA.ConversationID)), beforeWakes, "must NOT wake worker on stale green probe")
		wantEq(t, countBoardAction(t, rigA.mgr, sidA, coordConvA, "package_build_recovered"), 0, "must NOT emit package_build_recovered on stale green probe")
		wantEq(t, countBoardAction(t, rigA.mgr, sidA, coordConvA, "package_probe_deferred"), 1, "expected package_probe_deferred for stale green probe")

		// Part B: lease expires during a RED probe -> must NOT increment RedProbeFailures or blame peers.
		rigB, sidB, coordConvB, _, lsB, saB := setupParkedWorker(t, true, nil, nil)
		rigB.mgr.SetPkgBuildProbe(func(context.Context, string, string) swarmruntime.PkgProbeResult {
			lsB.mu.Lock()
			mutateTaskForTest(lsB, "t_wait", func(tk *TaskRecord) {
				tk.Lease.LeaseUntilHeight = lsB.aggregate.Height()
			})
			lsB.mu.Unlock()
			return swarmruntime.PkgProbeResult{Green: false, ExitCode: 2, StdoutTail: "compile error"}
		})
		wantTrue(t, rigB.mgr.runWaitingPkgProbeDecision(saB, false), "mid-flight stale red handled via deferral")
		stB, okB := rigB.mgr.GetSwarm(sidB)
		wantTrue(t, okB, "GetSwarm B")
		wantEq(t, stB.Members["w1"].RedProbeFailures, 0, "must NOT count stale red probe toward RedProbeFailures")
		wantEq(t, countBoardAction(t, rigB.mgr, sidB, coordConvB, "package_probe_failed"), 0, "must NOT emit package_probe_failed on stale red probe")
		wantEq(t, countBoardAction(t, rigB.mgr, sidB, coordConvB, "package_probe_deferred"), 1, "expected package_probe_deferred for stale red probe")
	})

	t.Run("standalone_managed_broker_with_permissive_default_never_falls_back_on_expired_authority", func(t *testing.T) {
		permissiveDefault := &brokeradapter.BoundedLocalRunDefaults{
			LocalRunID:   "operator-local-run-1",
			AuthorizedBy: "local:tester",
			RunExpiresAt: time.Now().UTC().Add(time.Hour),
		}
		var runnerCalls atomic.Int32
		customRunner := func(_ context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
			runnerCalls.Add(1)
			out := "ok\n"
			return buildbroker.ExecOutput{ExitCode: 0, StdoutSHA256: sha256HexString(out), StdoutTail: out, StdoutBytes: int64(len(out)), DurationMs: 2}, nil
		}
		// Unmanaged Manager (TurnLoop disabled), attached to a managed BuildBroker with permissive DefaultBoundedLocalRun.
		rig, sid, _, _, ls, sa := setupParkedWorker(t, false, permissiveDefault, customRunner)

		// Expire lease height: neither pkg probe nor auto-verify may fall back to DefaultBoundedLocalRun.
		ls.mu.Lock()
		mutateTaskForTest(ls, "t_wait", func(tk *TaskRecord) {
			tk.Lease.LeaseUntilHeight = ls.aggregate.Height()
		})
		ls.mu.Unlock()

		wantTrue(t, rig.mgr.runWaitingPkgProbeDecision(sa, false), "expired probe deferred")
		_, _, avErr := rig.mgr.maybeAutoVerifyOnReport(ls.artifacts, sid, "t_wait", 1, nex.WorkCompleted, false, wsDir, []string{"pkg/b/b.go"})
		wantTrue(t, errors.Is(avErr, contract.ErrStaleAuthority), "expected ErrStaleAuthority on expired auto-verify, got %v", avErr)
		wantEq(t, runnerCalls.Load(), int32(0), "neither caller may fall back to DefaultBoundedLocalRun on expired authority")
		wantEq(t, rig.adapter.Stats().AuthorizedCalls, int64(0), "zero adapter authorizations on expired authority")
	})
}

func TestInternalVerifyCallers_ConcurrentNoLockRecursionUnderRace(t *testing.T) {
	t.Setenv(AutoVerifyOnReportEnv, "")
	wsDir := makeTempGoVerifyWorkspace(
		t,
		"internal/conc",
		"c.go",
		"package conc\n\nfunc C() int { return 1 }\n",
		"package conc\n\nimport \"testing\"\n\nfunc TestC(t *testing.T) { _ = C() }\n",
	)
	var runnerCalls atomic.Int32
	customRunner := func(_ context.Context, spec buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
		runnerCalls.Add(1)
		out := fmt.Sprintf("ok %s\n", strings.Join(spec.Argv, " "))
		return buildbroker.ExecOutput{
			ExitCode:     0,
			StdoutSHA256: sha256HexString(out),
			StdoutTail:   out,
			StdoutBytes:  int64(len(out)),
			DurationMs:   3,
		}, nil
	}

	rig := newManagedInternalVerifyRig(t, true, []string{wsDir}, nil, customRunner)
	ctx := context.Background()
	ad := false
	coordConv := "conv-coord-iv-race"
	snap, err := rig.mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Concurrent Internal Verify Race Test",
		GoalPurpose:       "Prove zero lock recursion under concurrent ReportWork, pkg probes, and status reads",
		CoordinatorConvID: coordConv,
		AutoDispatch:      &ad,
		AutoSettle:        false,
		WorkspaceURIs:     []string{"file://" + wsDir},
	})
	noErr(t, err, "InitSwarm")

	wReport, err := rig.mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-rep", Role: RoleWorker, Brief: "reporter"})
	noErr(t, err, "SpawnMember w-rep")
	_, err = rig.mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "verifier", StartParked: true})
	noErr(t, err, "SpawnMember v1")
	_, err = rig.mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{Name: "t_rep", Purpose: "Report task", OwnedPaths: []string{"internal/conc/c.go"}, Witnesses: []string{"v1"}},
	})
	noErr(t, err, "CreateTasksBatch t_rep")
	ensureTaskLeasedToWorker(t, rig.mgr, rig.fakeLS, snap.SwarmID, wReport, "t_rep")

	wProbe, err := rig.mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-probe", Role: RoleWorker, Brief: "prober"})
	noErr(t, err, "SpawnMember w-probe")
	_, err = rig.mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{Name: "t_probe", Purpose: "Probe task", Witnesses: []string{"v1"}},
	})
	noErr(t, err, "CreateTasksBatch t_probe")
	probeGen := ensureTaskLeasedToWorker(t, rig.mgr, rig.fakeLS, snap.SwarmID, wProbe, "t_probe")
	_, err = rig.mgr.MarkWaitWithOptions(snap.SwarmID, wProbe.ConversationID, WakeModeMentions, WaitOptions{
		AllowParkWithActiveLease: true,
		BlockedOnPkg:             "./internal/conc",
		MaxWaitSec:               1,
	})
	noErr(t, err, "MarkWaitWithOptions")

	sa := stalledActiveTask{
		swarmID:         snap.SwarmID,
		taskName:        "t_probe",
		generation:      probeGen,
		assignee:        "w-probe",
		assigneeConvID:  wProbe.ConversationID,
		coordConvID:     coordConv,
		waitingExplicit: true,
	}

	var wg sync.WaitGroup
	var repRec *TaskRecord
	var repErr error
	wg.Add(3)
	go func() {
		defer wg.Done()
		repRec, repErr = rig.mgr.ReportWork(ReportWorkRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: wReport.ConversationID,
			TaskName:     "t_rep",
			Content:      "Concurrent report deliverable",
		})
	}()
	go func() {
		defer wg.Done()
		_ = rig.mgr.runWaitingPkgProbeDecision(sa, false)
	}()
	go func() {
		defer wg.Done()
		for range 8 {
			_, _ = rig.mgr.GetSwarm(snap.SwarmID)
		}
	}()
	wg.Wait()

	noErr(t, repErr, "concurrent ReportWork")
	_, hasVR := repRec.Artifacts[VerifyReceiptSlotName]
	wantTrue(t, hasVR, "expected verify_receipt on concurrent ReportWork")
	st, ok := rig.mgr.GetSwarm(snap.SwarmID)
	wantTrue(t, ok, "GetSwarm final")
	wantTrue(t, !st.Members["w-probe"].WaitingExplicit, "expected concurrent managed pkg probe to wake w-probe")
	wantTrue(t, runnerCalls.Load() >= 2 && rig.adapter.Stats().AuthorizedCalls >= 2,
		"expected both ReportWork and pkg probe to authorize through managed adapter, calls=%d stats=%+v", runnerCalls.Load(), rig.adapter.Stats())
}
