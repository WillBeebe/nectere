package admission

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/commons"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// --- Shared Test Fixtures (real F + real G + real E + real H + FakeClock) ---

func testProfile(id string, cpuMilli, memMiB int64, maxDur time.Duration) contract.ResourceProfile {
	return contract.ResourceProfile{
		ProfileID:       id,
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassTest,
		Vector:          contract.ResourceVector{CPUMilli: cpuMilli, MemoryMiB: memMiB},
		MaxRuntime:      maxDur,
	}
}

func testLeaseAuth(poolID, inc, runnerID, rootSwarm, swarmID, taskID, leaseID string) contract.CallerAuthority {
	return contract.CallerAuthority{
		PoolID:            poolID,
		PoolIncarnation:   inc,
		OperatorPrincipal: "principal-local",
		RunnerID:          runnerID,
		RootSwarmID:       rootSwarm,
		SwarmID:           swarmID,
		AuthKind:          contract.AuthTaskLease,
		TaskID:            taskID,
		LeaseID:           leaseID,
		LeaseGeneration:   1,
		ProtocolID:        "nexum/v2",
		WorkerID:          "worker-" + runnerID,
		GrantDigest:       strings.Repeat("c", 64),
	}
}

func testBoundedAuth(poolID, inc, runnerID, rootSwarm, localRunID string, expires time.Time) contract.CallerAuthority {
	return contract.CallerAuthority{
		PoolID:            poolID,
		PoolIncarnation:   inc,
		OperatorPrincipal: "principal-local",
		RunnerID:          runnerID,
		RootSwarmID:       rootSwarm,
		SwarmID:           rootSwarm,
		AuthKind:          contract.AuthBoundedLocalRun,
		LocalRunID:        localRunID,
		RunExpiresAt:      expires,
		AuthorizedBy:      "operator-cli",
		ScopeDigest:       strings.Repeat("d", 64),
	}
}

func testLeaseSpec(workDir string, cpuPct int, memBytes int64, timeoutSec int) leaseworker.Spec {
	return leaseworker.Spec{
		Command:        []string{"/bin/true"},
		Workspace:      workDir,
		WriteDirs:      []string{"out"},
		CPUPercent:     cpuPct,
		MemoryBytes:    memBytes,
		TimeoutSeconds: timeoutSec,
	}
}

type recordingLegacyGate struct {
	mu           sync.Mutex
	calls        []string
	pauseErr     error
	drainErr     error
	restoreErr   error
	onRestore    func(ctx context.Context) error
	restoreCount int
}

func (g *recordingLegacyGate) PauseLegacyStarts(_ context.Context) error {
	g.mu.Lock()
	g.calls = append(g.calls, "pause")
	err := g.pauseErr
	g.mu.Unlock()
	return err
}

func (g *recordingLegacyGate) DrainAndVerifyEmpty(_ context.Context) error {
	g.mu.Lock()
	g.calls = append(g.calls, "drain")
	err := g.drainErr
	g.mu.Unlock()
	return err
}

func (g *recordingLegacyGate) RestoreLegacyGate(ctx context.Context) error {
	g.mu.Lock()
	g.calls = append(g.calls, "restore")
	g.restoreCount++
	hook := g.onRestore
	err := g.restoreErr
	g.mu.Unlock()
	if hook != nil {
		if hErr := hook(ctx); hErr != nil {
			return hErr
		}
	}
	return err
}

func (g *recordingLegacyGate) snapshotCalls() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	cp := make([]string, len(g.calls))
	copy(cp, g.calls)
	return cp
}

type recordingTurnObserver struct {
	mu     sync.Mutex
	events []contract.TurnEvent
	notify chan contract.TurnEvent
}

func newRecordingTurnObserver() *recordingTurnObserver {
	return &recordingTurnObserver{
		notify: make(chan contract.TurnEvent, 128),
	}
}

func (o *recordingTurnObserver) ObserveTurn(_ context.Context, ev contract.TurnEvent) error {
	if err := ev.Validate(); err != nil {
		return err
	}
	o.mu.Lock()
	o.events = append(o.events, ev)
	o.mu.Unlock()
	select {
	case o.notify <- ev:
	default:
	}
	return nil
}

func (o *recordingTurnObserver) DriverCoverage() []contract.DriverCoverageStatus {
	return nil
}

func (o *recordingTurnObserver) snapshot() []contract.TurnEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	cp := make([]contract.TurnEvent, len(o.events))
	copy(cp, o.events)
	return cp
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func openTestCoordinator(t *testing.T, mutate func(*Config)) (*Coordinator, *supervisor.TestDoubleBackend, *contract.FakeClock, string) {
	t.Helper()
	dir := t.TempDir()
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC), "boot-adm-1")
	backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})
	p1 := testProfile("p-1c-2g", 1000, 2048, 2*time.Minute)
	p2 := testProfile("p-2c-4g", 2000, 4096, 2*time.Minute)
	pBig := testProfile("p-4c-6g", 4000, 6144, 2*time.Minute)

	cfg := Config{
		DBPath:          filepath.Join(dir, "pool.db"),
		PoolID:          "pool-local",
		PoolIncarnation: "inc-1",
		OperatorCaps:    contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		ParentLimits:    contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 16384},
		EnforcementMode: contract.EnforcementTestDouble,
		HostOS:          "linux",
		Clock:           clk,
		Backend:         backend,
		Profiles: map[string]contract.ResourceProfile{
			p1.ProfileID:   p1,
			p2.ProfileID:   p2,
			pBig.ProfileID: pBig,
		},
		StartWindow:          30 * time.Second,
		DrainTimeout:         5 * time.Second,
		RollbackDrainTimeout: 5 * time.Second,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	coord, rep, err := OpenAndCutover(context.Background(), cfg)
	if err != nil {
		t.Fatalf("OpenAndCutover failed: %v (report=%+v)", err, rep)
	}
	t.Cleanup(func() {
		_ = coord.Close(context.Background())
	})
	return coord, backend, clk, dir
}

// --- 1. Strict Enforcement Only & Single-Gate Cutover Preflight ---

func TestStrictEnforcementAndCutoverPreflight(t *testing.T) {
	dir := t.TempDir()
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC), "boot-1")
	backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})

	base := Config{
		DBPath:          filepath.Join(dir, "strict.db"),
		PoolID:          "pool-strict",
		PoolIncarnation: "inc-1",
		OperatorCaps:    contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
		ParentLimits:    contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		EnforcementMode: contract.EnforcementTestDouble,
		HostOS:          "linux",
		Clock:           clk,
		Backend:         backend,
	}

	// Nil backend rejected (no passive/unmanaged fallback).
	noBackend := base
	noBackend.Backend = nil
	if _, _, err := OpenAndCutover(context.Background(), noBackend); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for nil Backend, got %v", err)
	}

	// Nil clock rejected.
	noClock := base
	noClock.Clock = nil
	if _, _, err := OpenAndCutover(context.Background(), noClock); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for nil Clock, got %v", err)
	}

	// Non-Linux cgroup_v2_systemd_bwrap rejected fail-closed by Fari.
	darwinCgroup := base
	darwinCgroup.EnforcementMode = contract.EnforcementCgroupV2SystemdBwrap
	darwinCgroup.HostOS = "darwin"
	if _, _, err := OpenAndCutover(context.Background(), darwinCgroup); err == nil {
		t.Fatal("expected non-Linux cgroup_v2_systemd_bwrap to fail closed")
	}

	// Backend mode mismatch rejected.
	mismatch := base
	mismatch.EnforcementMode = contract.EnforcementProcessGroupBounded
	mismatch.AllowPGIDFallback = true
	if _, _, err := OpenAndCutover(context.Background(), mismatch); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for mode mismatch, got %v", err)
	}

	// Legacy gate preflight failure aborts cutover WITHOUT opening Commons DB
	// or allowing mixed dual-gate admission.
	failingGate := &recordingLegacyGate{drainErr: errors.New("legacy worker still running")}
	failCfg := base
	failCfg.LegacyGate = failingGate
	if _, rep, err := OpenAndCutover(context.Background(), failCfg); !errors.Is(err, ErrCutoverPreflightFailed) {
		t.Fatalf("expected ErrCutoverPreflightFailed, got %v", err)
	} else if !rep.LegacyPaused || rep.LegacyDrained || rep.Phase != PhaseCutoverPreflight {
		t.Fatalf("unexpected failed preflight report: %+v", rep)
	}
	if _, statErr := os.Stat(failCfg.DBPath); !os.IsNotExist(statErr) {
		t.Fatalf("Commons DB must NOT be created when legacy drain fails; stat err=%v", statErr)
	}
	if calls := failingGate.snapshotCalls(); strings.Join(calls, ",") != "pause,drain" {
		t.Fatalf("unexpected legacy gate calls on failed cutover: %v", calls)
	}

	// Clean cutover: pause -> drain -> open Commons + reconcile -> PhaseActive.
	cleanGate := &recordingLegacyGate{}
	cleanCfg := base
	cleanCfg.LegacyGate = cleanGate
	coord, rep, err := OpenAndCutover(context.Background(), cleanCfg)
	if err != nil {
		t.Fatalf("clean OpenAndCutover failed: %v", err)
	}
	defer coord.Close(context.Background())

	if rep.Phase != PhaseActive || !rep.LegacyPaused || !rep.LegacyDrained || rep.OwnerEpoch != 1 {
		t.Fatalf("unexpected clean cutover report: %+v", rep)
	}
	if calls := cleanGate.snapshotCalls(); strings.Join(calls, ",") != "pause,drain" {
		t.Fatalf("expected pause,drain only on cutover, got %v", calls)
	}
}

// --- 2. Two Independent Runners over Real Private 0600 UDS + Isolation + Coalescing ---

func TestTwoIndependentRunnersOverUDS(t *testing.T) {
	ctx := context.Background()
	coord, backend, clk, dir := openTestCoordinator(t, func(c *Config) {
		c.SocketPath = filepath.Join(filepath.Dir(c.DBPath), "c.sock")
	})

	sockPath := coord.SocketPath()
	fi, err := os.Stat(sockPath)
	if err != nil {
		t.Fatalf("stat UDS socket: %v", err)
	}
	if perm := fi.Mode().Perm(); perm != 0o600 {
		t.Fatalf("expected 0600 UDS socket permissions, got %#o", perm)
	}

	// Create two independent RunnerClients talking over the real UDS socket.
	supOwnerA := commons.DialLocalClient(sockPath, contract.CallerSupervisor, "sup-shared")
	defer supOwnerA.CloseIdleConnections()
	supShared, err := supervisor.NewSupervisor(supervisor.Config{
		Owner:             supOwnerA,
		Backend:           backend,
		Clock:             clk,
		InitialOwnerEpoch: coord.Owner().OwnerEpoch(),
		HostOS:            "linux",
		DrainTimeout:      5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewSupervisor over UDS: %v", err)
	}

	runnerA, err := NewRunnerClient(RunnerClientConfig{
		SocketPath: sockPath,
		RunnerID:   "runner-a",
		Supervisor: supShared,
		Clock:      clk,
	})
	if err != nil {
		t.Fatalf("NewRunnerClient A: %v", err)
	}
	defer runnerA.Close()

	runnerB, err := NewRunnerClient(RunnerClientConfig{
		SocketPath: sockPath,
		RunnerID:   "runner-b",
		Supervisor: supShared,
		Clock:      clk,
	})
	if err != nil {
		t.Fatalf("NewRunnerClient B: %v", err)
	}
	defer runnerB.Close()

	p1 := testProfile("p-1c-2g", 1000, 2048, 2*time.Minute)
	authA := testLeaseAuth("pool-local", "inc-1", "runner-a", "swm-a", "swm-a", "task-a1", "lease-a1")
	authB := testBoundedAuth("pool-local", "inc-1", "runner-b", "swm-b", "local-b1", clk.NowUTC().Add(5*time.Minute))

	// A. Run Runner A (LeaseWorker) held at a barrier while Runner B attempts
	// cross-runner cancellation (both normal and forged AuthorizedBy:"pool_owner").
	aStarted := make(chan contract.PreparedScope, 1)
	releaseA := make(chan struct{})
	var releaseAOnce sync.Once
	defer releaseAOnce.Do(func() { close(releaseA) })
	aDone := make(chan LeaseWorkerRunResult, 1)
	aErrCh := make(chan error, 1)

	go func() {
		res, runErr := runnerA.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
			Authority:    authA,
			InvocationID: "inv-a1",
			Attempt:      1,
			Profile:      p1,
			Spec:         testLeaseSpec(dir, 100, 2048*1024*1024, 60),
			Workspace:    dir,
			WorkloadOverride: &supervisor.WorkloadPayload{
				CustomRun: func(runCtx context.Context, scope contract.PreparedScope, _ contract.StartAuthorization) (supervisor.ExecutionOutcome, error) {
					aStarted <- scope
					select {
					case <-releaseA:
						return supervisor.ExecutionOutcome{Output: "runner-a-ok"}, nil
					case <-runCtx.Done():
						return supervisor.ExecutionOutcome{ExitCode: 1}, runCtx.Err()
					}
				},
			},
		})
		aDone <- res
		aErrCh <- runErr
	}()

	var scopeA contract.PreparedScope
	select {
	case scopeA = <-aStarted:
	case err := <-aErrCh:
		t.Fatalf("runner-a RunLeaseWorker failed before starting: %v", err)
	}
	keyA := scopeA.Grant.Key

	// Cross-runner cancel #1: normal runner-b authority -> ErrAuthorityDenied.
	if _, err := runnerB.CancelExecution(ctx, authB, keyA, contract.ReasonSponsorRevoked); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("expected ErrAuthorityDenied on runner-b cancelling runner-a, got %v", err)
	}
	// Cross-runner cancel #2: forged AuthorizedBy:"pool_owner" -> ErrAuthorityDenied.
	forgedAuth := authB
	forgedAuth.AuthorizedBy = "pool_owner"
	if _, err := runnerB.CancelExecution(ctx, forgedAuth, keyA, contract.ReasonSponsorRevoked); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("expected ErrAuthorityDenied on forged pool_owner cancel over runner-b UDS, got %v", err)
	}
	// Runner A's launch gate must NOT have been sealed by the denied cancel attempts!
	if supShared.Gate().IsScopeSealed(scopeA.ScopeName) {
		t.Fatalf("denied cross-runner cancel must NOT seal runner-a's launch gate")
	}

	// While Runner A holds 1000m/2048MiB, Runner B runs BuildBroker concurrently
	// with zero overcommit via pure-stdlib ZeroDepBrokerHooks.
	hooksB := runnerB.ZeroDepBrokerHooks(
		func(_ context.Context, _, _, _ string, _ []string) (contract.CallerAuthority, contract.ResourceProfile, string, error) {
			return authB, p1, dir, nil
		},
		func(_ context.Context, _ string, _ uint64) (contract.CallerAuthority, error) {
			return authB, nil
		},
	)
	snap1 := strings.Repeat("1", 64)
	fromCache, coalesced, rcptRef, _, exitCode, _, err := hooksB.Run(ctx, "ck-shared-key", dir, []string{"/usr/bin/go", "test", "./..."}, []string{"out"}, 30*time.Second, snap1, p1.ProfileID)
	if err != nil || fromCache || coalesced || exitCode != 0 || rcptRef == "" {
		t.Fatalf("runner-b first BuildBroker run unexpected: fromCache=%v coalesced=%v rcpt=%q exit=%d err=%v", fromCache, coalesced, rcptRef, exitCode, err)
	}
	chargesAfterB1, err := coord.Owner().ListCharges(ctx)
	if err != nil {
		t.Fatalf("ListCharges: %v", err)
	}

	// Same-runner cache hit on Runner B -> fromCache=true, ZERO new reservation charges!
	fromCache2, _, _, _, exitCode2, _, err := hooksB.Run(ctx, "ck-shared-key", dir, []string{"/usr/bin/go", "test", "./..."}, []string{"out"}, 30*time.Second, snap1, p1.ProfileID)
	if err != nil || !fromCache2 || exitCode2 != 0 {
		t.Fatalf("runner-b cache hit expected: fromCache=%v exit=%d err=%v", fromCache2, exitCode2, err)
	}
	chargesAfterBHit, _ := coord.Owner().ListCharges(ctx)
	if len(chargesAfterBHit) != len(chargesAfterB1) {
		t.Fatalf("cache hit must make 0 reservations: before=%d after=%d", len(chargesAfterB1), len(chargesAfterBHit))
	}

	// Release Runner A and verify clean completion.
	releaseAOnce.Do(func() { close(releaseA) })
	resA := <-aDone
	if err := <-aErrCh; err != nil {
		t.Fatalf("runner-a RunLeaseWorker failed: %v", err)
	}
	if resA.Output != "runner-a-ok" || resA.TerminalReceipt == nil || resA.TerminalReceipt.FinalState != contract.ExecClosed {
		t.Fatalf("unexpected runner-a result: %+v", resA)
	}

	// Cross-runner BuildBroker cache isolation (v1): Runner A running the EXACT same
	// cacheKey/inputDigest MUST NOT hit Runner B's cache (runs fresh in Runner A's scope).
	authABroker := testLeaseAuth("pool-local", "inc-1", "runner-a", "swm-a", "swm-a", "task-ab", "lease-ab")
	hooksA := runnerA.ZeroDepBrokerHooks(
		func(_ context.Context, _, _, _ string, _ []string) (contract.CallerAuthority, contract.ResourceProfile, string, error) {
			return authABroker, p1, dir, nil
		},
		func(_ context.Context, _ string, _ uint64) (contract.CallerAuthority, error) {
			return authABroker, nil
		},
	)
	fromCacheA, _, _, _, _, _, err := hooksA.Run(ctx, "ck-shared-key", dir, []string{"/usr/bin/go", "test", "./..."}, []string{"out"}, 30*time.Second, snap1, p1.ProfileID)
	if err != nil || fromCacheA {
		t.Fatalf("cross-runner cache sharing MUST NOT occur in v1: fromCache=%v err=%v", fromCacheA, err)
	}

	// Same-runner single-flight coalescing + follower-only detach + sponsor revocation!
	sfStarted := make(chan struct{}, 1)
	sfRelease := make(chan struct{})
	var sfReleaseOnce sync.Once
	defer sfReleaseOnce.Do(func() { close(sfRelease) })
	backend.SetFaults(supervisor.TestDoubleFaults{
		OnExecuteStart: func(runCtx context.Context, _ contract.PreparedScope) {
			select {
			case sfStarted <- struct{}{}:
			default:
			}
			select {
			case <-sfRelease:
			case <-runCtx.Done():
			}
		},
	})
	execsBeforeSF := backend.TotalExecCount()
	chargesBeforeSF, _ := coord.Owner().ListCharges(ctx)

	type sfOutcome struct {
		fromCache bool
		coalesced bool
		err       error
	}
	sponsorCh := make(chan sfOutcome, 1)
	follower1Ch := make(chan sfOutcome, 1)
	follower2Ch := make(chan sfOutcome, 1)
	snapSF := strings.Repeat("2", 64)

	go func() {
		fc, co, _, _, _, _, rErr := hooksA.Run(ctx, "ck-sf-1", dir, []string{"/usr/bin/go", "test", "./sf"}, []string{"out"}, 30*time.Second, snapSF, p1.ProfileID)
		sponsorCh <- sfOutcome{fc, co, rErr}
	}()
	select {
	case <-sfStarted:
	case sp := <-sponsorCh:
		t.Fatalf("single-flight sponsor failed before starting: %+v", sp)
	}

	// Follower 1 joins single-flight then cancels itself -> ONLY follower 1 detaches; sponsor keeps running!
	f1Ctx, f1Cancel := context.WithCancel(ctx)
	go func() {
		fc, co, _, _, _, _, rErr := hooksA.Run(f1Ctx, "ck-sf-1", dir, []string{"/usr/bin/go", "test", "./sf"}, []string{"out"}, 30*time.Second, snapSF, p1.ProfileID)
		follower1Ch <- sfOutcome{fc, co, rErr}
	}()
	// Follower 2 joins single-flight and waits for completion.
	go func() {
		fc, co, _, _, _, _, rErr := hooksA.Run(ctx, "ck-sf-1", dir, []string{"/usr/bin/go", "test", "./sf"}, []string{"out"}, 30*time.Second, snapSF, p1.ProfileID)
		follower2Ch <- sfOutcome{fc, co, rErr}
	}()

	time.Sleep(40 * time.Millisecond)
	f1Cancel()
	f1Out := <-follower1Ch
	if !errors.Is(f1Out.err, context.Canceled) {
		t.Fatalf("expected cancelled follower 1 to return context.Canceled, got %v", f1Out.err)
	}

	// Release sponsor -> sponsor + follower 2 both succeed with exactly 1 OS exec & 1 charge!
	sfReleaseOnce.Do(func() { close(sfRelease) })
	spOut := <-sponsorCh
	f2Out := <-follower2Ch
	if spOut.err != nil || spOut.coalesced {
		t.Fatalf("sponsor unexpected outcome: %+v", spOut)
	}
	if f2Out.err != nil || !f2Out.coalesced {
		t.Fatalf("follower 2 expected coalesced success, got %+v", f2Out)
	}
	if got := backend.TotalExecCount() - execsBeforeSF; got != 1 {
		t.Fatalf("same-runner single-flight must launch exactly 1 OS exec, got %d", got)
	}
	chargesAfterSF, _ := coord.Owner().ListCharges(ctx)
	if got := len(chargesAfterSF) - len(chargesBeforeSF); got != 1 {
		t.Fatalf("same-runner single-flight must create exactly 1 reservation charge, got %d", got)
	}

	// Sponsor revocation stops flight and wakes attached followers with ErrSponsorRevoked!
	revStarted := make(chan struct{}, 1)
	backend.SetFaults(supervisor.TestDoubleFaults{
		OnExecuteStart: func(runCtx context.Context, _ contract.PreparedScope) {
			select {
			case revStarted <- struct{}{}:
			default:
			}
			<-runCtx.Done()
		},
	})
	revSpCh := make(chan error, 1)
	revFolCh := make(chan error, 1)
	snapRev := strings.Repeat("3", 64)
	go func() {
		_, _, _, _, _, _, rErr := hooksA.Run(ctx, "ck-sf-revoke", dir, []string{"/usr/bin/go", "test", "./rev"}, []string{"out"}, 30*time.Second, snapRev, p1.ProfileID)
		revSpCh <- rErr
	}()
	select {
	case <-revStarted:
	case rErr := <-revSpCh:
		t.Fatalf("revoke sponsor failed before starting: %v", rErr)
	}
	go func() {
		_, _, _, _, _, _, rErr := hooksA.Run(ctx, "ck-sf-revoke", dir, []string{"/usr/bin/go", "test", "./rev"}, []string{"out"}, 30*time.Second, snapRev, p1.ProfileID)
		revFolCh <- rErr
	}()
	time.Sleep(40 * time.Millisecond)

	if revoked := hooksA.RevokeLease(authABroker.LeaseID); revoked != 1 {
		t.Fatalf("expected RevokeLease to revoke 1 flight, got %d", revoked)
	}
	spRevErr := <-revSpCh
	folRevErr := <-revFolCh
	if !IsSponsorRevoked(spRevErr) {
		t.Fatalf("expected sponsor error wrapping ErrSponsorRevoked, got %v", spRevErr)
	}
	if !IsSponsorRevoked(folRevErr) {
		t.Fatalf("expected follower error wrapping ErrSponsorRevoked, got %v", folRevErr)
	}

	st, err := runnerA.Status(ctx)
	if err != nil {
		t.Fatalf("runnerA.Status: %v", err)
	}
	if st.HeldCount != 0 || st.RunningCount != 0 || st.DrainingCount != 0 || st.Capacity.Free.CPUMilli != 4000 {
		t.Fatalf("expected 100%% capacity restored after multi-runner tests, got %+v", st)
	}
}

// --- 3. Zero-Internal-Dependency Closure Purity & End-to-End Test ---

func TestZeroDepBrokerHooksPureStdlibAndEndToEnd(t *testing.T) {
	// Programmatically assert ZeroDepRunFn and EVERY field of ZeroDepBrokerHooks
	// reference zero internal Nectere or Fabrica types (preserving buildbroker's
	// TestZeroInternalDeps boundary).
	var checkType func(rt reflect.Type, path string)
	checkType = func(rt reflect.Type, path string) {
		if rt == nil {
			return
		}
		if pkg := rt.PkgPath(); pkg != "" {
			if strings.Contains(pkg, "github.com/WillBeebe/nectere/v2") || strings.Contains(pkg, "github.com/WillBeebe/fabrica") {
				t.Fatalf("ZeroDepBrokerHooks boundary violation at %s: references internal/external package %q (%s)", path, pkg, rt)
			}
		}
		switch rt.Kind() {
		case reflect.Func:
			for i := 0; i < rt.NumIn(); i++ {
				checkType(rt.In(i), fmt.Sprintf("%s.in[%d]", path, i))
			}
			for i := 0; i < rt.NumOut(); i++ {
				checkType(rt.Out(i), fmt.Sprintf("%s.out[%d]", path, i))
			}
		case reflect.Struct:
			for i := 0; i < rt.NumField(); i++ {
				f := rt.Field(i)
				checkType(f.Type, path+"."+f.Name)
			}
		case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Chan:
			checkType(rt.Elem(), path+"[]")
		case reflect.Map:
			checkType(rt.Key(), path+".key")
			checkType(rt.Elem(), path+".val")
		}
	}
	// Check every field of ZeroDepBrokerHooks (the struct itself lives in package admission,
	// so inspect each field's type directly).
	hooksType := reflect.TypeOf(ZeroDepBrokerHooks{})
	for i := 0; i < hooksType.NumField(); i++ {
		f := hooksType.Field(i)
		if f.Type == reflect.TypeOf(ZeroDepRunFn(nil)) {
			// Inspect underlying func signature of ZeroDepRunFn.
			for j := 0; j < f.Type.NumIn(); j++ {
				checkType(f.Type.In(j), fmt.Sprintf("ZeroDepBrokerHooks.%s.in[%d]", f.Name, j))
			}
			for j := 0; j < f.Type.NumOut(); j++ {
				checkType(f.Type.Out(j), fmt.Sprintf("ZeroDepBrokerHooks.%s.out[%d]", f.Name, j))
			}
			continue
		}
		checkType(f.Type, "ZeroDepBrokerHooks."+f.Name)
	}

	ctx := context.Background()
	coord, _, clk, dir := openTestCoordinator(t, nil)
	p1 := testProfile("p-1c-2g", 1000, 2048, 2*time.Minute)
	auth := testBoundedAuth("pool-local", "inc-1", "runner-local", "swm-local", "local-1", clk.NowUTC().Add(5*time.Minute))

	// Fail closed when resolveAuth / cancelAuth are nil.
	nilHooks := coord.ZeroDepBrokerHooks(nil, nil)
	if _, _, _, _, _, _, err := nilHooks.Run(ctx, "k", dir, []string{"/usr/bin/go", "vet"}, []string{"out"}, 10*time.Second, strings.Repeat("9", 64), p1.ProfileID); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("expected ErrAuthorityDenied for nil resolveAuth, got %v", err)
	}
	if _, _, err := nilHooks.Cancel(ctx, "inv-x", 1, ""); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("expected ErrAuthorityDenied for nil cancelAuth, got %v", err)
	}

	// End-to-end Run + ReadCapacity + Cancel + AdaptBrokerRun.
	hooks := coord.ZeroDepBrokerHooks(
		func(_ context.Context, _, _, _ string, _ []string) (contract.CallerAuthority, contract.ResourceProfile, string, error) {
			return auth, p1, dir, nil
		},
		func(_ context.Context, _ string, _ uint64) (contract.CallerAuthority, error) {
			return auth, nil
		},
	)
	cpuFree, memFree, cordoned, err := hooks.ReadCapacity(ctx)
	if err != nil || cpuFree != 4000 || memFree != 8192 || cordoned {
		t.Fatalf("unexpected ReadCapacity: cpu=%d mem=%d cordoned=%v err=%v", cpuFree, memFree, cordoned, err)
	}
	snapZ1 := strings.Repeat("4", 64)
	fromCache, coalesced, rcpt, _, exitCode, _, err := hooks.Run(ctx, "ck-z1", dir, []string{"/usr/bin/go", "test"}, []string{"out"}, 20*time.Second, snapZ1, p1.ProfileID)
	if err != nil || fromCache || coalesced || exitCode != 0 || rcpt == "" {
		t.Fatalf("ZeroDepBrokerHooks.Run failed: fromCache=%v coalesced=%v rcpt=%q exit=%d err=%v", fromCache, coalesced, rcpt, exitCode, err)
	}
	sealed, _, err := hooks.Cancel(ctx, "inv-absent", 1, string(contract.ReasonSponsorRevoked))
	if err != nil || !sealed {
		t.Fatalf("expected idempotent Cancel on absent key to seal cleanly, got sealed=%v err=%v", sealed, err)
	}

	// Also verify AdaptBrokerRun (Package G ZeroDepBrokerRunRequest seam).
	adapted := coord.AdaptBrokerRun(func(_ context.Context, _ supervisor.ZeroDepBrokerRunRequest) (contract.CallerAuthority, contract.ResourceProfile, string, error) {
		return auth, p1, dir, nil
	})
	zres, err := adapted(ctx, supervisor.ZeroDepBrokerRunRequest{
		CacheKey:            "ck-z1",
		WorkDir:             dir,
		Command:             []string{"/usr/bin/go", "test"},
		WriteDirs:           []string{"out"},
		Timeout:             20 * time.Second,
		InputSnapshotDigest: snapZ1,
		ProfileID:           p1.ProfileID,
	})
	if err != nil || !zres.FromCache {
		t.Fatalf("expected AdaptBrokerRun cache hit on shared broker cache, got %+v err=%v", zres, err)
	}
}

// --- 4. LeaseWorker Non-Widening & Real Package H Evidence Recording ---

func TestLeaseWorkerNonWideningAndEvidenceRecording(t *testing.T) {
	ctx := context.Background()
	evStore := evidence.NewStore(evidence.Config{})
	coord, backend, _, dir := openTestCoordinator(t, func(c *Config) {
		c.EvidenceSink = evStore
	})

	p1 := testProfile("p-1c-2g", 1000, 2048, 2*time.Minute)
	auth := testLeaseAuth("pool-local", "inc-1", "runner-lw", "swm-lw", "swm-lw", "task-lw-1", "lease-lw-1")

	// Valid bounded LeaseWorker run records TerminalReceipt & PhaseLatencySample.
	res, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    auth,
		InvocationID: "inv-lw-ok",
		Attempt:      1,
		Profile:      p1,
		Spec:         testLeaseSpec(dir, 100, 2048*1024*1024, 60),
		Workspace:    dir,
	})
	if err != nil {
		t.Fatalf("RunLeaseWorker valid spec failed: %v", err)
	}
	if res.TerminalReceipt == nil || res.TerminalReceipt.FinalState != contract.ExecClosed || res.ScopeEvidence == nil || !res.ScopeEvidence.ProvesSafeReuse() {
		t.Fatalf("unexpected valid RunLeaseWorker result: %+v", res)
	}
	ov := evStore.Overview(0, 10)
	if ov.Metrics.Latencies.AdmissionLatency.Count != 1 || ov.Metrics.Latencies.StartToUsefulResult.Count != 1 {
		t.Fatalf("expected 1 recorded phase latency sample in evidence.Store, got %+v", ov.Metrics.Latencies)
	}

	// Widened LeaseWorker spec (200% CPU > 1000m grant!) MUST be rejected with
	// ErrWorkloadLimitExceeded, ZERO OS executions started, and ZERO leaked capacity!
	execsBefore := backend.TotalExecCount()
	wideAuth := testLeaseAuth("pool-local", "inc-1", "runner-lw", "swm-lw", "swm-lw", "task-lw-wide", "lease-lw-wide")
	wideRes, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    wideAuth,
		InvocationID: "inv-lw-wide",
		Attempt:      1,
		Profile:      p1,
		Spec:         testLeaseSpec(dir, 200, 2048*1024*1024, 60), // 200% > 1000m!
		Workspace:    dir,
	})
	if !errors.Is(err, supervisor.ErrWorkloadLimitExceeded) {
		t.Fatalf("expected ErrWorkloadLimitExceeded for widened LeaseWorker spec, got %v", err)
	}
	if backend.TotalExecCount() != execsBefore {
		t.Fatalf("widened spec must NEVER execute: before=%d after=%d", execsBefore, backend.TotalExecCount())
	}
	if wideRes.TerminalReceipt == nil || wideRes.TerminalReceipt.FinalState != contract.ExecClosed {
		t.Fatalf("widened spec hold must settle closed immediately, got %+v", wideRes.TerminalReceipt)
	}
	st, err := coord.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.HeldCount != 0 || st.Capacity.Free.CPUMilli != 4000 || st.Capacity.Free.MemoryMiB != 8192 {
		t.Fatalf("widened spec leaked capacity: %+v", st)
	}
}

// --- 5. Release After Drain Only (Including Expired Fabrica TTL While Draining/Quarantined) ---

func TestReleaseAfterDrainOnlyAndQuarantine(t *testing.T) {
	ctx := context.Background()
	coord, backend, clk, dir := openTestCoordinator(t, func(c *Config) {
		// Tight 1-slot pool so Run B MUST wait until Run A truly frees physical capacity.
		c.OperatorCaps = contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}
		c.ParentLimits = contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}
	})

	p2 := testProfile("p-2c-4g", 2000, 4096, 2*time.Minute)
	drainGate := make(chan struct{})
	inDrain := make(chan string, 1)

	// Run A stalls inside Drain AND leaves 2 escaped processes on drain completion!
	backend.SetFaults(supervisor.TestDoubleFaults{
		EscapeCleanupProcs: 2,
		OnDrain: func(scopeName string) {
			select {
			case inDrain <- scopeName:
			default:
			}
			<-drainGate
		},
	})

	authA := testLeaseAuth("pool-local", "inc-1", "runner-a", "swm-a", "swm-a", "task-a", "lease-a")
	authB := testLeaseAuth("pool-local", "inc-1", "runner-b", "swm-b", "swm-b", "task-b", "lease-b")

	aDone := make(chan LeaseWorkerRunResult, 1)
	aErrCh := make(chan error, 1)
	go func() {
		res, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
			Authority:    authA,
			InvocationID: "inv-drain-a",
			Attempt:      1,
			Profile:      p2,
			Spec:         testLeaseSpec(dir, 200, 4096*1024*1024, 60),
			Workspace:    dir,
		})
		aDone <- res
		aErrCh <- err
	}()

	var scopeA string
	select {
	case scopeA = <-inDrain:
	case err := <-aErrCh:
		t.Fatalf("Run A failed before entering drain: %v", err)
	}

	// Submit Run B while Run A is STILL DRAINING -> must stay queued with 0 free capacity!
	bDone := make(chan LeaseWorkerRunResult, 1)
	bErrCh := make(chan error, 1)
	go func() {
		res, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
			Authority:    authB,
			InvocationID: "inv-drain-b",
			Attempt:      1,
			Profile:      p2,
			Spec:         testLeaseSpec(dir, 200, 4096*1024*1024, 60),
			Workspace:    dir,
		})
		bDone <- res
		bErrCh <- err
	}()

	waitUntil(t, 2*time.Second, "Run B queued while Run A draining", func() bool {
		st, _ := coord.Status(ctx)
		return st.QueuedCount == 1
	})
	stDraining, _ := coord.Status(ctx)
	if stDraining.Capacity.Free.CPUMilli != 0 || stDraining.Capacity.Free.MemoryMiB != 0 {
		t.Fatalf("capacity MUST NOT release while scope A is draining: %+v", stDraining.Capacity)
	}

	// Let Run A's drain complete with 2 escaped procs -> enters ExecQuarantined!
	close(drainGate)
	resA := <-aDone
	errA := <-aErrCh
	if !errors.Is(errA, contract.ErrScopeNotEmpty) {
		t.Fatalf("expected ErrScopeNotEmpty on escaped procs, got %v", errA)
	}
	if resA.TerminalReceipt == nil || resA.TerminalReceipt.FinalState != contract.ExecQuarantined {
		t.Fatalf("expected quarantined receipt, got %+v", resA.TerminalReceipt)
	}

	// Advance clock past Run A's 2-minute Fabrica TTL -> Fabrica expires A's lease
	// (Used drops to 0), yet union admission MUST STILL retain A's capacity in
	// HeldUnsettled and block any waiting job!
	clk.Advance(4 * time.Minute)
	if grants, err := coord.AdmitNext(ctx); err != nil {
		t.Fatalf("AdmitNext while quarantined: %v", err)
	} else if len(grants) != 0 {
		t.Fatalf("quarantined hold MUST block admission even after Fabrica TTL expiry; got grants=%+v", grants)
	}
	// Run B's queued deadline expired during the 4m quarantine stall -> returns cleanly.
	<-bDone
	<-bErrCh

	stQuar, _ := coord.Status(ctx)
	if stQuar.QuarantinedCount != 1 || stQuar.Capacity.Used.CPUMilli != 0 || stQuar.Capacity.HeldUnsettled.CPUMilli != 2000 || stQuar.Capacity.Free.CPUMilli != 0 {
		t.Fatalf("expected quarantined hold retaining all capacity after Fabrica TTL expiry: %+v", stQuar)
	}

	// Queue fresh Run B2 while A's Fabrica lease is EXPIRED but scope A is STILL quarantined ->
	// B2 MUST remain queued with 0 free capacity until scope A is proven empty!
	b2Done := make(chan LeaseWorkerRunResult, 1)
	b2ErrCh := make(chan error, 1)
	go func() {
		authB2 := testLeaseAuth("pool-local", "inc-1", "runner-b", "swm-b", "swm-b", "task-b2", "lease-b2")
		res, rErr := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
			Authority:    authB2,
			InvocationID: "inv-drain-b2",
			Attempt:      1,
			Profile:      p2,
			Spec:         testLeaseSpec(dir, 200, 4096*1024*1024, 60),
			Workspace:    dir,
		})
		b2Done <- res
		b2ErrCh <- rErr
	}()
	waitUntil(t, 2*time.Second, "Run B2 queued while expired-TTL Run A remains quarantined", func() bool {
		st, _ := coord.Status(ctx)
		return st.QueuedCount == 1 && st.QuarantinedCount == 1 && st.Capacity.Free.CPUMilli == 0
	})
	select {
	case <-b2Done:
		t.Fatal("Run B2 started before quarantined scope A was proven empty!")
	default:
	}

	// Clear escaped procs on scope A and run CleanupAndClose -> proves ScopeEmptyEvidence,
	// frees union capacity, and IMMEDIATELY wakes and executes queued Run B2!
	backend.SetFaults(supervisor.TestDoubleFaults{})
	backend.ClearEscapedProcs(scopeA)
	rcptClosed, err := coord.CleanupAndClose(ctx, resA.Grant, contract.TerminationQuarantined)
	if err != nil {
		t.Fatalf("CleanupAndClose after clearing escaped procs failed: %v", err)
	}
	if rcptClosed.FinalState != contract.ExecClosed || rcptClosed.ScopeEvidence == nil || !rcptClosed.ScopeEvidence.ProvesSafeReuse() {
		t.Fatalf("expected closed receipt with safe reuse proof, got %+v", rcptClosed)
	}

	resB2 := <-b2Done
	if err := <-b2ErrCh; err != nil || resB2.TerminalReceipt == nil || resB2.TerminalReceipt.FinalState != contract.ExecClosed {
		t.Fatalf("queued Run B2 failed to wake and complete after quarantined scope cleared: res=%+v err=%v", resB2, err)
	}
}

// --- 6. Target Contraction, Non-Polling Blocked Re-Evaluation & Mixed-Resource Non-Withholding ---

func TestTargetContractionAndBlockedReevaluationNoPolling(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	turnObs := newRecordingTurnObserver()
	coord, _, clk, dir := openTestCoordinator(t, func(c *Config) {
		c.TurnObserver = turnObs
		c.EventRuntime = contract.RuntimeLeaseWorker
	})

	bridge := coord.EventBridge()
	bridge.RegisterWaitingSwarm("swm-b", "swm-b")

	var reevalCount atomic.Int64
	bridge.OnBlockedReeval(func(_ context.Context, ev BlockedReevalEvent) error {
		if err := ev.TurnEvent.Validate(); err != nil {
			return err
		}
		reevalCount.Add(1)
		return nil
	})

	// Run non-polling EventBridge pump in background (uses WaitForEvent, zero polling).
	pumpErrCh := make(chan error, 1)
	go func() {
		pumpErrCh <- bridge.RunPump(ctx)
	}()

	p1 := testProfile("p-1c-2g", 1000, 2048, 2*time.Minute)

	// Swarm A requests 4 slots (fills entire 4000m / 8192MiB pool).
	if out, err := coord.PublishDemand(ctx, contract.DemandSpec{
		PoolID:        "pool-local",
		RootSwarmID:   "swm-a",
		SwarmID:       "swm-a",
		DemandRev:     1,
		DesiredSlots:  4,
		ProfileCounts: map[string]int{p1.ProfileID: 4},
		PriorityBand:  contract.PriorityNormal,
		UpdatedAt:     clk.NowUTC(),
	}); err != nil || out.Status != contract.DemandApplied {
		t.Fatalf("PublishDemand swm-a rev 1 failed: out=%+v err=%v", out, err)
	}

	// Start 4 barrier-held Swarm A LeaseWorkers.
	aStarted := make(chan int, 4)
	aRelease := make([]chan struct{}, 4)
	var aWG sync.WaitGroup
	for i := 0; i < 4; i++ {
		aRelease[i] = make(chan struct{})
		idx := i
		aWG.Add(1)
		go func() {
			defer aWG.Done()
			auth := testLeaseAuth("pool-local", "inc-1", "runner-a", "swm-a", "swm-a", fmt.Sprintf("task-a-%d", idx), fmt.Sprintf("lease-a-%d", idx))
			_, _ = coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
				Authority:    auth,
				InvocationID: fmt.Sprintf("inv-a-%d", idx),
				Attempt:      1,
				Profile:      p1,
				Spec:         testLeaseSpec(dir, 100, 2048*1024*1024, 60),
				Workspace:    dir,
				WorkloadOverride: &supervisor.WorkloadPayload{
					CustomRun: func(_ context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (supervisor.ExecutionOutcome, error) {
						aStarted <- idx
						<-aRelease[idx]
						return supervisor.ExecutionOutcome{Output: "a-done"}, nil
					},
				},
			})
		}()
	}
	for i := 0; i < 4; i++ {
		<-aStarted
	}

	// Swarm B submits 3 blocked LeaseWorkers waiting on capacity.
	if _, err := coord.PublishDemand(ctx, contract.DemandSpec{
		PoolID:        "pool-local",
		RootSwarmID:   "swm-b",
		SwarmID:       "swm-b",
		DemandRev:     1,
		DesiredSlots:  3,
		ProfileCounts: map[string]int{p1.ProfileID: 3},
		PriorityBand:  contract.PriorityHigh,
		UpdatedAt:     clk.NowUTC(),
	}); err != nil {
		t.Fatalf("PublishDemand swm-b failed: %v", err)
	}

	bDone := make(chan error, 3)
	for i := 0; i < 3; i++ {
		idx := i
		go func() {
			auth := testLeaseAuth("pool-local", "inc-1", "runner-b", "swm-b", "swm-b", fmt.Sprintf("task-b-%d", idx), fmt.Sprintf("lease-b-%d", idx))
			_, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
				Authority:    auth,
				InvocationID: fmt.Sprintf("inv-b-%d", idx),
				Attempt:      1,
				Profile:      p1,
				Spec:         testLeaseSpec(dir, 100, 2048*1024*1024, 60),
				Workspace:    dir,
			})
			bDone <- err
		}()
	}
	waitUntil(t, 2*time.Second, "3 Swarm B requests queued", func() bool {
		st, _ := coord.Status(ctx)
		return st.QueuedCount == 3 && st.RunningCount == 4
	})

	// Contract Swarm A from 4 -> 1 slot (DemandRev 2)!
	if out, err := coord.PublishDemand(ctx, contract.DemandSpec{
		PoolID:        "pool-local",
		RootSwarmID:   "swm-a",
		SwarmID:       "swm-a",
		DemandRev:     2,
		DesiredSlots:  1,
		ProfileCounts: map[string]int{p1.ProfileID: 1},
		PriorityBand:  contract.PriorityNormal,
		UpdatedAt:     clk.NowUTC(),
	}); err != nil || out.Status != contract.DemandApplied {
		t.Fatalf("contract PublishDemand swm-a rev 2 failed: out=%+v err=%v", out, err)
	}

	// Stale DemandRev 1 MUST be rejected!
	if _, err := coord.PublishDemand(ctx, contract.DemandSpec{
		PoolID:        "pool-local",
		RootSwarmID:   "swm-a",
		SwarmID:       "swm-a",
		DemandRev:     1,
		DesiredSlots:  4,
		ProfileCounts: map[string]int{p1.ProfileID: 4},
		PriorityBand:  contract.PriorityNormal,
		UpdatedAt:     clk.NowUTC(),
	}); !errors.Is(err, contract.ErrStaleDemandRevision) {
		t.Fatalf("expected ErrStaleDemandRevision for stale demand_rev=1, got %v", err)
	}

	// Excess 3 Swarm A jobs are now ExecDraining, and ZERO capacity is free until each actually drains!
	stContracted, _ := coord.Status(ctx)
	if stContracted.DrainingCount != 3 || stContracted.RunningCount != 1 || stContracted.Capacity.Free.CPUMilli != 0 {
		t.Fatalf("contraction must mark 3 draining while holding capacity until drain completes: %+v", stContracted)
	}

	// Release 3 Swarm A jobs (leaving 1 running) -> all 3 blocked Swarm B jobs wake via
	// AwaitGrant and complete cleanly while Swarm A's 4th job continues running!
	for i := 0; i < 3; i++ {
		close(aRelease[i])
	}
	for i := 0; i < 3; i++ {
		if err := <-bDone; err != nil {
			t.Fatalf("blocked Swarm B job %d failed after contraction release: %v", i, err)
		}
	}
	close(aRelease[3])
	aWG.Wait()

	// Exercise pressure change event notification too.
	if err := coord.SetPressure(ctx, contract.ResourcePressure{CPUPressureHigh: true, PauseStarts: true}); err != nil {
		t.Fatalf("SetPressure pause failed: %v", err)
	}
	if err := coord.SetPressure(ctx, contract.ResourcePressure{CPUPressureHigh: false, PauseStarts: false}); err != nil {
		t.Fatalf("SetPressure unpause failed: %v", err)
	}

	// Wait until EventBridge delivers DemandChange + CapacityRelease + PressureChange TurnEvents.
	waitUntil(t, 2*time.Second, "EventBridge TurnEvents delivered", func() bool {
		evs := turnObs.snapshot()
		var hasDemand, hasRelease, hasPressure bool
		for _, e := range evs {
			switch e.Phase {
			case contract.PhaseDemandChange:
				hasDemand = true
			case contract.PhaseCapacityRelease:
				hasRelease = true
			case contract.PhasePressureChange:
				hasPressure = true
			}
		}
		return hasDemand && hasRelease && hasPressure
	})

	evs := turnObs.snapshot()
	if reevalCount.Load() == 0 {
		t.Fatal("expected BlockedReevalHandler to be invoked on non-turn pool events")
	}
	var lastSeq uint64
	seenEventIDs := make(map[string]bool)
	for _, ev := range evs {
		if ev.Source != contract.SourcePoolOwner || ev.SwarmID != "swm-b" || ev.RootSwarmID != "swm-b" {
			t.Fatalf("unexpected TurnEvent routing: %+v", ev)
		}
		if ev.MonotonicSeq <= lastSeq {
			t.Fatalf("TurnEvent MonotonicSeq not strictly monotonic: prev=%d cur=%d", lastSeq, ev.MonotonicSeq)
		}
		lastSeq = ev.MonotonicSeq
		if seenEventIDs[ev.EventID] {
			t.Fatalf("duplicate TurnEvent EventID %q", ev.EventID)
		}
		seenEventIDs[ev.EventID] = true
		if err := ev.Validate(); err != nil {
			t.Fatalf("invalid bridged TurnEvent: %v", err)
		}
	}

	// Verify GapSnapshot resync also emits a validated PhaseCapacityRelease TurnEvent.
	stNow, _ := coord.Status(ctx)
	gapEmitted, err := bridge.processBatch(ctx, contract.WatchBatch{
		NextSeq:     9999,
		GapSnapshot: &stNow,
	})
	if err != nil || len(gapEmitted) != 1 || gapEmitted[0].Phase != contract.PhaseCapacityRelease {
		t.Fatalf("expected GapSnapshot resync to emit 1 PhaseCapacityRelease TurnEvent, got len=%d err=%v", len(gapEmitted), err)
	}

	// Verify mixed-resource non-withholding (no head-of-line blocking):
	// Hold 2000m/4096MiB; queue large 4000m/6144MiB (does not fit) THEN small 1000m/2048MiB (fits!)
	// -> small job MUST execute immediately while large job waits, then large job wakes on release!
	p2 := testProfile("p-2c-4g", 2000, 4096, 2*time.Minute)
	pBig := testProfile("p-4c-6g", 4000, 6144, 2*time.Minute)
	holdStarted := make(chan struct{}, 1)
	holdRelease := make(chan struct{})
	holdDone := make(chan error, 1)
	go func() {
		auth := testLeaseAuth("pool-local", "inc-1", "runner-m", "swm-m1", "swm-m1", "t-hold", "l-hold")
		_, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
			Authority:    auth,
			InvocationID: "inv-hold-m",
			Attempt:      1,
			Profile:      p2,
			Spec:         testLeaseSpec(dir, 200, 4096*1024*1024, 60),
			Workspace:    dir,
			WorkloadOverride: &supervisor.WorkloadPayload{
				CustomRun: func(_ context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (supervisor.ExecutionOutcome, error) {
					holdStarted <- struct{}{}
					<-holdRelease
					return supervisor.ExecutionOutcome{}, nil
				},
			},
		})
		holdDone <- err
	}()
	<-holdStarted

	bigDone := make(chan error, 1)
	go func() {
		auth := testLeaseAuth("pool-local", "inc-1", "runner-m", "swm-big", "swm-big", "t-big", "l-big")
		_, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
			Authority:    auth,
			InvocationID: "inv-big-m",
			Attempt:      1,
			Profile:      pBig,
			Spec:         testLeaseSpec(dir, 400, 6144*1024*1024, 60),
			Workspace:    dir,
		})
		bigDone <- err
	}()
	waitUntil(t, 2*time.Second, "large job queued waiting for headroom", func() bool {
		st, _ := coord.Status(ctx)
		return st.QueuedCount == 1
	})

	// Small job MUST NOT be head-of-line blocked by large job!
	smallAuth := testLeaseAuth("pool-local", "inc-1", "runner-m", "swm-small", "swm-small", "t-small", "l-small")
	if _, err := coord.RunLeaseWorker(ctx, LeaseWorkerRunRequest{
		Authority:    smallAuth,
		InvocationID: "inv-small-m",
		Attempt:      1,
		Profile:      p1,
		Spec:         testLeaseSpec(dir, 100, 2048*1024*1024, 60),
		Workspace:    dir,
	}); err != nil {
		t.Fatalf("smaller fitting job should run without withholding behind large job: %v", err)
	}

	// Release holder -> large job immediately wakes and completes!
	close(holdRelease)
	if err := <-holdDone; err != nil {
		t.Fatalf("holder failed: %v", err)
	}
	if err := <-bigDone; err != nil {
		t.Fatalf("large job failed after release: %v", err)
	}

	cancel()
	if err := <-pumpErrCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected RunPump to exit cleanly with context.Canceled, got %v", err)
	}
}
