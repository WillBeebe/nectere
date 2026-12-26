package brokeradapter_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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

	_ "modernc.org/sqlite" // SQLite driver registration for BuildBroker WAL receipt cache tests

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/admission"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/brokeradapter"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

func makeTempGoModule(t *testing.T, testBody string) string {
	t.Helper()
	if os.Getenv("GOWORK") != "" {
		t.Setenv("GOWORK", "off")
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module example.com/brokeradaptertest\n\ngo 1.21\n"), 0o644); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}
	src := fmt.Sprintf("package brokeradaptertest\n\nimport \"testing\"\n\nfunc TestSample(t *testing.T) {\n%s\n}\n", testBody)
	if err := os.WriteFile(filepath.Join(dir, "sample_test.go"), []byte(src), 0o644); err != nil {
		t.Fatalf("write sample_test.go: %v", err)
	}
	return dir
}

func standardProfiles() map[string]contract.ResourceProfile {
	return map[string]contract.ResourceProfile{
		"build-std": {
			ProfileID:       "build-std",
			ProfileRevision: 1,
			WorkClass:       contract.WorkClassBuild,
			Vector:          contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024},
			MaxRuntime:      2 * time.Minute,
		},
		"build-huge": {
			ProfileID:       "build-huge",
			ProfileRevision: 1,
			WorkClass:       contract.WorkClassBuild,
			Vector:          contract.ResourceVector{CPUMilli: 16000, MemoryMiB: 16384},
			MaxRuntime:      2 * time.Minute,
		},
	}
}

func taskLeaseMeta(swarmID, taskID, leaseID, profileID string) map[string]string {
	return map[string]string{
		brokeradapter.MetaAuthKind:        string(contract.AuthTaskLease),
		brokeradapter.MetaRootSwarmID:     "root-" + swarmID,
		brokeradapter.MetaSwarmID:         swarmID,
		brokeradapter.MetaTaskID:          taskID,
		brokeradapter.MetaLeaseID:         leaseID,
		brokeradapter.MetaLeaseGeneration: "1",
		brokeradapter.MetaProtocolID:      "nexum/v3",
		brokeradapter.MetaWorkerID:        "worker-1",
		brokeradapter.MetaGrantDigest:     supervisor.DigestDomainString("grant", leaseID),
		brokeradapter.MetaProfileID:       profileID,
	}
}

type recordingEvidenceSink struct {
	*evidence.Store
	mu       sync.Mutex
	receipts []contract.TerminalReceipt
}

func (r *recordingEvidenceSink) RecordTerminalReceipt(ctx context.Context, receipt contract.TerminalReceipt) error {
	if err := r.Store.RecordTerminalReceipt(ctx, receipt); err != nil {
		return err
	}
	r.mu.Lock()
	r.receipts = append(r.receipts, receipt)
	r.mu.Unlock()
	return nil
}

func (r *recordingEvidenceSink) TerminalReceipts() []contract.TerminalReceipt {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]contract.TerminalReceipt(nil), r.receipts...)
}

func openTestCoordinator(
	t *testing.T,
	clk contract.Clock,
	backend supervisor.Backend,
	envelope contract.ResourceVector,
	socketPath string,
	legacy admission.LegacyGateController,
) (*admission.Coordinator, *recordingEvidenceSink) {
	t.Helper()
	evStore := &recordingEvidenceSink{Store: evidence.NewStore(evidence.Config{Clock: clk})}
	cfg := admission.Config{
		DBPath:            filepath.Join(t.TempDir(), "commons.db"),
		SocketPath:        socketPath,
		PoolID:            "pool-local",
		PoolIncarnation:   "inc-01",
		PolicyRevision:    "pol-1",
		OperatorCaps:      envelope,
		ParentLimits:      envelope,
		EnforcementMode:   backend.Mode(),
		HostOS:            backend.HostOS(),
		AllowPGIDFallback: backend.Mode() == contract.EnforcementProcessGroupBounded,
		Clock:             clk,
		Backend:           backend,
		Profiles:          standardProfiles(),
		EvidenceSink:      evStore,
		LegacyGate:        legacy,
		StartWindow:       30 * time.Second,
		DrainTimeout:      5 * time.Second,
	}
	coord, rep, err := admission.OpenAndCutover(context.Background(), cfg)
	if err != nil {
		t.Fatalf("admission.OpenAndCutover: %v (report=%+v)", err, rep)
	}
	t.Cleanup(func() { _ = coord.Close(context.Background()) })
	return coord, evStore
}

func TestEndToEnd_RealCommandRoutedThroughAdmission_ReceiptsOutputAndCacheHit(t *testing.T) {
	ctx := context.Background()
	wsDir := makeTempGoModule(t, `t.Log("hello-managed-buildbroker")`)

	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")
	pgidBackend, err := supervisor.NewProcessGroupBackend(clk, runtime.GOOS, true)
	if err != nil {
		t.Fatalf("NewProcessGroupBackend: %v", err)
	}
	coord, evStore := openTestCoordinator(t, clk, pgidBackend, contract.ResourceVector{
		CPUMilli: 4000, MemoryMiB: 4096,
	}, "", nil)

	resolver, err := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
		PoolID:                  "pool-local",
		PoolIncarnation:         "inc-01",
		ExpectedRunnerID:        "dag-runner-1",
		OperatorPrincipal:       "op-local",
		DefaultRootSwarmID:      "local-root",
		DefaultProfileID:        "build-std",
		Profiles:                standardProfiles(),
		PermittedWorkspaceRoots: []string{wsDir},
		DefaultBoundedLocalRun: &brokeradapter.BoundedLocalRunDefaults{
			LocalRunID:   "local-run-1",
			AuthorizedBy: "op-local",
			RunExpiresAt: clk.NowUTC().Add(time.Hour),
		},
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

	// Real BuildBroker with defaultCommandRunner (Runner == nil!) + SQLite WAL cache!
	broker, err := brokeradapter.NewManagedBroker(adapter, buildbroker.Config{
		RunnerID:             "dag-runner-1",
		MaxConcurrent:        1,
		CacheDBPath:          filepath.Join(t.TempDir(), "receipts.db"),
		HostCapacityProvider: adapter.HostCapacityProvider(nil),
	})
	if err != nil {
		t.Fatalf("NewManagedBroker: %v", err)
	}
	defer broker.Close()

	// Run 1: Real `go test -v .` routed through i_admit -> Package F -> Package G!
	res1, err := broker.Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "test", "-v", "."},
	})
	if err != nil {
		t.Fatalf("managed real go test run 1 failed: %v", err)
	}
	if res1.CacheHit || res1.Receipt.ExitCode != 0 {
		t.Fatalf("unexpected run 1 result: hit=%v exit=%d tail=%q", res1.CacheHit, res1.Receipt.ExitCode, res1.Receipt.StdoutTail)
	}
	if !strings.Contains(res1.Receipt.StdoutTail, "hello-managed-buildbroker") {
		t.Fatalf("expected real test output in StdoutTail, got %q", res1.Receipt.StdoutTail)
	}
	if err := buildbroker.VerifyExecutionReceipt(res1.Receipt, broker.PublicKey()); err != nil {
		t.Fatalf("VerifyExecutionReceipt(run 1): %v", err)
	}

	aStats := adapter.Stats()
	if aStats.AuthorizedCalls != 1 || aStats.LaunchAttempts != 1 || aStats.GrantsIssued != 1 || aStats.CommandsExecuted != 1 || aStats.AdmissionDenials != 0 {
		t.Fatalf("unexpected adapter stats after run 1: %+v", aStats)
	}
	bStats := broker.Stats()
	if bStats.Executions != 1 || bStats.PeakConcurrent != 0 || bStats.InFlightSem != 0 {
		t.Fatalf("expected 1 execution and zero hostSemaphore gating, got %+v", bStats)
	}
	poolSt, err := coord.Status(ctx)
	if err != nil {
		t.Fatalf("coord.Status: %v", err)
	}
	if poolSt.HeldCount+poolSt.StartingCount+poolSt.RunningCount+poolSt.DrainingCount+poolSt.QuarantinedCount != 0 {
		t.Fatalf("leaked holds after run 1: %+v", poolSt)
	}
	receipts := evStore.TerminalReceipts()
	if len(receipts) != 1 || receipts[0].FinalState != contract.ExecClosed || receipts[0].TerminationReason != contract.TerminationSucceeded || !receipts[0].ScopeEvidence.ProvesSafeReuse() {
		t.Fatalf("expected 1 closed succeeded TerminalReceipt in EvidenceSink, got %+v", receipts)
	}

	// Run 2: Identical call -> BuildBroker cache hit with ZERO grants and ZERO launches!
	res2, err := broker.Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "test", "-v", "."},
	})
	if err != nil || !res2.CacheHit {
		t.Fatalf("expected cache hit on run 2, got res=%+v err=%v", res2, err)
	}
	if !bytes.Equal(res2.Receipt.Signature, res1.Receipt.Signature) {
		t.Fatalf("cached receipt signature mismatch")
	}
	aStats2 := adapter.Stats()
	if aStats2.AuthorizedCalls != 2 || aStats2.LaunchAttempts != 1 || aStats2.GrantsIssued != 1 || aStats2.CommandsExecuted != 1 {
		t.Fatalf("cache hit must incur 0 grants/launches: %+v", aStats2)
	}

	// Run 3: BypassCache -> fresh monotonic Attempt -> 2nd grant, 2nd execution, clean close!
	res3, err := broker.Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "test", "-v", "."},
		BypassCache:  true,
	})
	if err != nil || res3.CacheHit || res3.Receipt.ExitCode != 0 {
		t.Fatalf("BypassCache run 3 failed: res=%+v err=%v", res3, err)
	}
	aStats3 := adapter.Stats()
	if aStats3.GrantsIssued != 2 || aStats3.CommandsExecuted != 2 {
		t.Fatalf("expected 2 grants + 2 executions after BypassCache, got %+v", aStats3)
	}
}

func TestEndToEnd_CoalescedFollowers_FollowerCancelAndSponsorRevocation(t *testing.T) {
	ctx := context.Background()

	t.Run("1_sponsor_3_followers_1_grant_follower_cancel_detaches", func(t *testing.T) {
		wsDir := t.TempDir()
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")
		backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})
		coord, _ := openTestCoordinator(t, clk, backend, contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}, "", nil)

		resolver, err := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
			PoolID:                  "pool-local",
			PoolIncarnation:         "inc-01",
			ExpectedRunnerID:        "runner-1",
			OperatorPrincipal:       "op-local",
			DefaultProfileID:        "build-std",
			Profiles:                standardProfiles(),
			PermittedWorkspaceRoots: []string{wsDir},
		})
		if err != nil {
			t.Fatalf("resolver: %v", err)
		}
		adapter, err := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{
			Clock: clk, AuthResolver: resolver,
		})
		if err != nil {
			t.Fatalf("adapter: %v", err)
		}

		started := make(chan struct{})
		release := make(chan struct{})
		var runnerCount atomic.Int32
		broker, err := brokeradapter.NewManagedBroker(adapter, buildbroker.Config{
			HomeDir:  t.TempDir(),
			RunnerID: "runner-1",
			Runner: func(rCtx context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
				runnerCount.Add(1)
				close(started)
				select {
				case <-release:
					sum := sha256.Sum256([]byte("shared-pass"))
					return buildbroker.ExecOutput{ExitCode: 0, StdoutSHA256: hex.EncodeToString(sum[:]), StdoutTail: "shared-pass"}, nil
				case <-rCtx.Done():
					return buildbroker.ExecOutput{}, rCtx.Err()
				}
			},
		})
		if err != nil {
			t.Fatalf("NewManagedBroker: %v", err)
		}
		defer broker.Close()

		tree := strings.Repeat("1", 64)
		var wg sync.WaitGroup
		var sRes, f2Res, f3Res buildbroker.RunResult
		var sErr, f1Err, f2Err, f3Err error

		wg.Add(1)
		go func() {
			defer wg.Done()
			sRes, sErr = broker.Run(ctx, buildbroker.RunRequest{
				WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
				CallerMeta: taskLeaseMeta("swm-1", "t-sponsor", "lease-sponsor", "build-std"),
			})
		}()
		<-started

		f1Ctx, cancelF1 := context.WithCancel(ctx)
		wg.Add(3)
		go func() {
			defer wg.Done()
			_, f1Err = broker.Run(f1Ctx, buildbroker.RunRequest{
				WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
				CallerMeta: taskLeaseMeta("swm-1", "t-f1", "lease-f1", "build-std"),
			})
		}()
		go func() {
			defer wg.Done()
			f2Res, f2Err = broker.Run(ctx, buildbroker.RunRequest{
				WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
				CallerMeta: taskLeaseMeta("swm-1", "t-f2", "lease-f2", "build-std"),
			})
		}()
		go func() {
			defer wg.Done()
			f3Res, f3Err = broker.Run(ctx, buildbroker.RunRequest{
				WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
				CallerMeta: taskLeaseMeta("swm-1", "t-f3", "lease-f3", "build-std"),
			})
		}()

		for broker.Stats().CoalescedHits < 3 {
			time.Sleep(time.Millisecond)
		}
		cancelF1()
		time.Sleep(25 * time.Millisecond)
		close(release)
		wg.Wait()

		if !errors.Is(f1Err, context.Canceled) {
			t.Fatalf("follower 1 expected context.Canceled, got %v", f1Err)
		}
		if sErr != nil || f2Err != nil || f3Err != nil {
			t.Fatalf("sponsor/followers failed: s=%v f2=%v f3=%v", sErr, f2Err, f3Err)
		}
		if !f2Res.Coalesced || !f3Res.Coalesced || !bytes.Equal(sRes.Receipt.Signature, f2Res.Receipt.Signature) || !bytes.Equal(sRes.Receipt.Signature, f3Res.Receipt.Signature) {
			t.Fatalf("coalesced receipts mismatch: s=%+v f2=%+v f3=%+v", sRes, f2Res, f3Res)
		}
		if err := buildbroker.VerifyExecutionReceipt(f2Res.Receipt, broker.PublicKey()); err != nil {
			t.Fatalf("follower receipt verification failed: %v", err)
		}
		st := adapter.Stats()
		if st.GrantsIssued != 1 || st.CommandsExecuted != 1 || runnerCount.Load() != 1 {
			t.Fatalf("expected exactly 1 grant & 1 command across 4 callers: stats=%+v runner=%d", st, runnerCount.Load())
		}
		poolSt, _ := coord.Status(ctx)
		if poolSt.HeldCount+poolSt.RunningCount+poolSt.QuarantinedCount != 0 {
			t.Fatalf("leaked holds after coalesced run: %+v", poolSt)
		}
	})

	t.Run("sponsor_cancel_and_external_lease_revocation_stop_flight_and_drain", func(t *testing.T) {
		for _, mode := range []string{"sponsor_ctx_cancel", "external_lease_revoke"} {
			t.Run(mode, func(t *testing.T) {
				wsDir := t.TempDir()
				clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")
				backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})
				coord, _ := openTestCoordinator(t, clk, backend, contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}, "", nil)

				resolver, err := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
					PoolID:                  "pool-local",
					PoolIncarnation:         "inc-01",
					ExpectedRunnerID:        "runner-1",
					OperatorPrincipal:       "op-local",
					DefaultProfileID:        "build-std",
					Profiles:                standardProfiles(),
					PermittedWorkspaceRoots: []string{wsDir},
				})
				if err != nil {
					t.Fatalf("resolver: %v", err)
				}
				adapter, err := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{
					Clock: clk, AuthResolver: resolver,
				})
				if err != nil {
					t.Fatalf("adapter: %v", err)
				}

				started := make(chan struct{})
				var runNum atomic.Int32
				broker, err := brokeradapter.NewManagedBroker(adapter, buildbroker.Config{
					HomeDir:  t.TempDir(),
					RunnerID: "runner-1",
					Runner: func(rCtx context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
						if runNum.Add(1) == 1 {
							close(started)
							<-rCtx.Done()
							return buildbroker.ExecOutput{}, rCtx.Err()
						}
						sum := sha256.Sum256([]byte("follower-own-run"))
						return buildbroker.ExecOutput{ExitCode: 0, StdoutSHA256: hex.EncodeToString(sum[:]), StdoutTail: "follower-own-run"}, nil
					},
				})
				if err != nil {
					t.Fatalf("NewManagedBroker: %v", err)
				}
				defer broker.Close()

				tree := strings.Repeat("2", 64)
				sponsorCtx, cancelSponsor := context.WithCancel(ctx)
				defer cancelSponsor()

				var wg sync.WaitGroup
				var sErr, fErr error
				wg.Add(1)
				go func() {
					defer wg.Done()
					_, sErr = broker.Run(sponsorCtx, buildbroker.RunRequest{
						WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
						CallerMeta: taskLeaseMeta("swm-1", "t-sponsor", "lease-sponsor", "build-std"),
					})
				}()
				<-started

				wg.Add(1)
				go func() {
					defer wg.Done()
					_, fErr = broker.Run(ctx, buildbroker.RunRequest{
						WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
						CallerMeta: taskLeaseMeta("swm-1", "t-follower", "lease-follower", "build-std"),
					})
				}()

				for broker.Stats().CoalescedHits < 1 {
					time.Sleep(time.Millisecond)
				}

				if mode == "sponsor_ctx_cancel" {
					cancelSponsor()
				} else {
					if n := adapter.RevokeLease("lease-sponsor"); n != 1 {
						t.Fatalf("expected 1 revoked flight, got %d", n)
					}
				}
				wg.Wait()

				if mode == "sponsor_ctx_cancel" {
					if !errors.Is(sErr, context.Canceled) {
						t.Fatalf("sponsor expected context.Canceled, got %v", sErr)
					}
					if !errors.Is(fErr, buildbroker.ErrSponsorCancelled) {
						t.Fatalf("follower expected ErrSponsorCancelled, got %v", fErr)
					}
				} else {
					if !admission.IsSponsorRevoked(sErr) || !admission.IsSponsorRevoked(fErr) {
						t.Fatalf("expected ErrSponsorRevoked for both sponsor and follower, got sErr=%v fErr=%v", sErr, fErr)
					}
				}
				if broker.Stats().Cache.Entries != 0 {
					t.Fatalf("cancelled/revoked flight must NOT cache: %+v", broker.Stats().Cache)
				}
				// Wait briefly for runFlight cleanup & verify 0 leaked holds on Coordinator!
				poolSt, _ := coord.Status(ctx)
				if poolSt.HeldCount+poolSt.StartingCount+poolSt.RunningCount+poolSt.DrainingCount+poolSt.QuarantinedCount != 0 {
					t.Fatalf("leaked capacity after %s: %+v", mode, poolSt)
				}

				// Follower resubmits under its OWN authority and succeeds cleanly!
				resub, err := broker.Run(ctx, buildbroker.RunRequest{
					WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
					CallerMeta: taskLeaseMeta("swm-1", "t-follower", "lease-follower", "build-std"),
				})
				if err != nil || resub.Receipt.StdoutTail != "follower-own-run" {
					t.Fatalf("follower resubmit failed: res=%+v err=%v", resub, err)
				}
			})
		}
	})
}

func TestEndToEnd_RealAdmissionDenial_NoFallbackNoExecution(t *testing.T) {
	ctx := context.Background()
	wsDir := t.TempDir()
	outsideDir := t.TempDir()
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")
	backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})
	coord, _ := openTestCoordinator(t, clk, backend, contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 2048}, "", nil)

	resolver, err := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
		PoolID:                  "pool-local",
		PoolIncarnation:         "inc-01",
		ExpectedRunnerID:        "runner-1",
		OperatorPrincipal:       "op-local",
		DefaultRootSwarmID:      "local-root",
		DefaultProfileID:        "build-std",
		Profiles:                standardProfiles(),
		PermittedWorkspaceRoots: []string{wsDir},
	})
	if err != nil {
		t.Fatalf("resolver: %v", err)
	}
	adapter, err := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{
		Clock: clk, AuthResolver: resolver,
	})
	if err != nil {
		t.Fatalf("adapter: %v", err)
	}
	var runnerCalls atomic.Int32
	broker, err := brokeradapter.NewManagedBroker(adapter, buildbroker.Config{
		HomeDir:  t.TempDir(),
		RunnerID: "runner-1",
		Runner: func(_ context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
			runnerCalls.Add(1)
			sum := sha256.Sum256([]byte("should-only-run-when-admitted"))
			return buildbroker.ExecOutput{ExitCode: 0, StdoutSHA256: hex.EncodeToString(sum[:]), StdoutTail: "ok"}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewManagedBroker: %v", err)
	}
	defer broker.Close()

	tree := strings.Repeat("3", 64)

	// 1. Seed one valid cached receipt for wsDir first so we can verify unauthorized
	// callers are rejected BEFORE cache lookup too!
	validMeta := taskLeaseMeta("swm-1", "t-1", "lease-1", "build-std")
	if _, err := broker.Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}, CallerMeta: validMeta,
	}); err != nil {
		t.Fatalf("seed run failed: %v", err)
	}
	if runnerCalls.Load() != 1 {
		t.Fatalf("expected 1 runner call, got %d", runnerCalls.Load())
	}

	// 2. Unauthorized (missing credentials) must fail BEFORE cache lookup!
	if _, err := broker.Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
	}); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("unauthenticated caller expected ErrAuthorityDenied, got %v", err)
	}

	// 3. Workspace outside PermittedWorkspaceRoots fails closed!
	if _, err := broker.Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: outsideDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}, CallerMeta: validMeta,
	}); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("workspace escape expected ErrAuthorityDenied, got %v", err)
	}

	// 4. Expired BoundedLocalRun fails closed!
	expiredMeta := map[string]string{
		brokeradapter.MetaAuthKind:     string(contract.AuthBoundedLocalRun),
		brokeradapter.MetaLocalRunID:   "run-expired",
		brokeradapter.MetaAuthorizedBy: "op-local",
		brokeradapter.MetaRunExpiresAt: clk.NowUTC().Add(-time.Second).Format(time.RFC3339Nano),
		brokeradapter.MetaProfileID:    "build-std",
	}
	if _, err := broker.Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}, CallerMeta: expiredMeta,
	}); !errors.Is(err, contract.ErrStaleAuthority) {
		t.Fatalf("expired local run expected ErrStaleAuthority, got %v", err)
	}

	// 5. Real PoolOwner denial: impossible profile exceeding envelope (16000m > 2000m)!
	hugeMeta := taskLeaseMeta("swm-1", "t-huge", "lease-huge", "build-huge")
	if _, err := broker.Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir, TreeSHA256: strings.Repeat("4", 64), Argv: []string{"go", "test", "./..."}, CallerMeta: hugeMeta,
	}); !errors.Is(err, contract.ErrInvalidProfile) {
		t.Fatalf("impossible profile expected ErrInvalidProfile from PoolOwner, got %v", err)
	}

	// 6. Real PoolOwner denial: cordoned pool fails closed with ZERO execution and NO fallback!
	if err := coord.Owner().Cordon(ctx, contract.ReasonPoolCordoned); err != nil {
		t.Fatalf("Cordon: %v", err)
	}
	if _, err := broker.Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir, Argv: []string{"go", "test", "./cordoned"}, CallerMeta: validMeta,
	}); !errors.Is(err, contract.ErrPoolCordoned) {
		t.Fatalf("cordoned pool expected ErrPoolCordoned, got %v", err)
	}

	// Runner must NEVER have been invoked for any denied request (still == 1 from seed run)!
	if runnerCalls.Load() != 1 || broker.Stats().Executions != 1 || broker.Stats().PeakConcurrent != 0 {
		t.Fatalf("denied requests fell back to execution! runnerCalls=%d stats=%+v", runnerCalls.Load(), broker.Stats())
	}
}

func TestEndToEnd_TerminalFailureAndCleanup(t *testing.T) {
	ctx := context.Background()

	t.Run("real_failing_go_test_signs_failure_receipt_skips_cache_frees_capacity", func(t *testing.T) {
		wsDir := makeTempGoModule(t, `t.Fatal("intentional-test-boom")`)
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")
		pgidBackend, err := supervisor.NewProcessGroupBackend(clk, runtime.GOOS, true)
		if err != nil {
			t.Fatalf("NewProcessGroupBackend: %v", err)
		}
		coord, evStore := openTestCoordinator(t, clk, pgidBackend, contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096}, "", nil)

		resolver, _ := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
			PoolID: "pool-local", PoolIncarnation: "inc-01", ExpectedRunnerID: "runner-1",
			OperatorPrincipal: "op-local", DefaultRootSwarmID: "local-root", DefaultProfileID: "build-std",
			Profiles: standardProfiles(), PermittedWorkspaceRoots: []string{wsDir},
			DefaultBoundedLocalRun: &brokeradapter.BoundedLocalRunDefaults{
				LocalRunID: "lr-fail", AuthorizedBy: "op-local", RunExpiresAt: clk.NowUTC().Add(time.Hour),
			},
		})
		adapter, _ := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{Clock: clk, AuthResolver: resolver})
		broker, err := brokeradapter.NewManagedBroker(adapter, buildbroker.Config{
			RunnerID: "runner-1",
		})
		if err != nil {
			t.Fatalf("NewManagedBroker: %v", err)
		}
		defer broker.Close()

		res, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, Argv: []string{"go", "test", "-v", "."},
		})
		if err != nil {
			t.Fatalf("non-zero test exit should return signed failure receipt, got err=%v", err)
		}
		if res.Receipt.ExitCode == 0 || !strings.Contains(res.Receipt.StdoutTail, "intentional-test-boom") {
			t.Fatalf("expected non-zero failure receipt with boom output, got %+v", res.Receipt)
		}
		if err := buildbroker.VerifyExecutionReceipt(res.Receipt, broker.PublicKey()); err != nil {
			t.Fatalf("VerifyExecutionReceipt(failure): %v", err)
		}
		if broker.Stats().Cache.Entries != 0 {
			t.Fatalf("non-zero exit must not be cached when CacheNonZeroExit=false")
		}
		poolSt, _ := coord.Status(ctx)
		if poolSt.HeldCount+poolSt.QuarantinedCount != 0 {
			t.Fatalf("pool capacity not freed after failure: %+v", poolSt)
		}
		recs := evStore.TerminalReceipts()
		if len(recs) != 1 || recs[0].FinalState != contract.ExecClosed || recs[0].TerminationReason != contract.TerminationFailed {
			t.Fatalf("expected closed TerminationFailed receipt in EvidenceSink, got %+v", recs)
		}
	})

	t.Run("escaped_cleanup_quarantines_and_blocks_reuse_until_recovered", func(t *testing.T) {
		wsDir := t.TempDir()
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")
		backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{EscapeCleanupProcs: 2})
		// Exact 1-slot pool envelope so quarantined hold blocks Run 2!
		coord, _ := openTestCoordinator(t, clk, backend, contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}, "", nil)

		resolver, _ := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
			PoolID: "pool-local", PoolIncarnation: "inc-01", ExpectedRunnerID: "runner-1",
			OperatorPrincipal: "op-local", DefaultRootSwarmID: "local-root", DefaultProfileID: "build-std",
			Profiles: standardProfiles(), PermittedWorkspaceRoots: []string{wsDir},
			DefaultBoundedLocalRun: &brokeradapter.BoundedLocalRunDefaults{
				LocalRunID: "lr-q", AuthorizedBy: "op-local", RunExpiresAt: clk.NowUTC().Add(time.Hour),
			},
		})
		adapter, _ := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{Clock: clk, AuthResolver: resolver})
		broker, _ := brokeradapter.NewManagedBroker(adapter, buildbroker.Config{
			HomeDir: t.TempDir(), RunnerID: "runner-1",
			Runner: func(_ context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
				sum := sha256.Sum256([]byte("ran"))
				return buildbroker.ExecOutput{ExitCode: 0, StdoutSHA256: hex.EncodeToString(sum[:]), StdoutTail: "ran"}, nil
			},
		})
		defer broker.Close()

		// Run 1 escapes 2 procs during cleanup -> fails closed with ErrScopeNotEmpty,
		// does NOT cache, and quarantines capacity!
		_, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: strings.Repeat("6", 64), Argv: []string{"go", "test", "./a"},
		})
		if !errors.Is(err, contract.ErrScopeNotEmpty) {
			t.Fatalf("expected ErrScopeNotEmpty on escaped cleanup, got %v", err)
		}
		if broker.Stats().Cache.Entries != 0 {
			t.Fatalf("quarantined run must not populate cache")
		}
		st, _ := coord.Status(ctx)
		if st.QuarantinedCount != 1 {
			t.Fatalf("expected QuarantinedCount=1, got %+v", st)
		}

		// Run 2 cannot acquire quarantined capacity (times out waiting for grant)!
		shortCtx, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
		defer cancel()
		if _, err := broker.Run(shortCtx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: strings.Repeat("7", 64), Argv: []string{"go", "test", "./b"},
		}); err == nil {
			t.Fatalf("run 2 must NOT reuse quarantined capacity")
		}

		// Clear escaped procs + Recover -> Quarantined -> Closed -> capacity freed -> Run 2 succeeds!
		scopes, _ := coord.Supervisor().EnumerateScopes(ctx, "pool-local")
		for _, sc := range scopes {
			backend.ClearEscapedProcs(sc.ScopeName)
		}
		recRep, recErr := coord.Recover(ctx)
		if recErr != nil || recRep.ClearedQuarantine != 1 {
			t.Fatalf("Recover expected ClearedQuarantine=1, got rep=%+v err=%v", recRep, recErr)
		}
		res2, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: strings.Repeat("7", 64), Argv: []string{"go", "test", "./b"},
		})
		if err != nil || res2.Receipt.StdoutTail != "ran" {
			t.Fatalf("run 2 after recovery failed: res=%+v err=%v", res2, err)
		}
	})

	t.Run("visibility_boundary_interrupt_after_grant_before_run_managed_settles_cleanly", func(t *testing.T) {
		wsDir := t.TempDir()
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")
		backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})
		coord, _ := openTestCoordinator(t, clk, backend, contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}, "", nil)

		resolver, _ := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
			PoolID: "pool-local", PoolIncarnation: "inc-01", ExpectedRunnerID: "runner-1",
			OperatorPrincipal: "op-local", DefaultRootSwarmID: "local-root", DefaultProfileID: "build-std",
			Profiles: standardProfiles(), PermittedWorkspaceRoots: []string{wsDir},
			DefaultBoundedLocalRun: &brokeradapter.BoundedLocalRunDefaults{
				LocalRunID: "lr-vis", AuthorizedBy: "op-local", RunExpiresAt: clk.NowUTC().Add(time.Hour),
			},
		})

		var failOnce atomic.Bool
		failOnce.Store(true)
		var runnerCalls atomic.Int32
		adapter, _ := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{
			Clock: clk, AuthResolver: resolver,
			OnBeforeRunManaged: func(_ context.Context, _ contract.ComputeGrant) error {
				if failOnce.CompareAndSwap(true, false) {
					return errors.New("injected pre-launch interruption after grant commit")
				}
				return nil
			},
		})
		broker, _ := brokeradapter.NewManagedBroker(adapter, buildbroker.Config{
			HomeDir: t.TempDir(), RunnerID: "runner-1",
			Runner: func(_ context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
				runnerCalls.Add(1)
				sum := sha256.Sum256([]byte("recovered-ok"))
				return buildbroker.ExecOutput{ExitCode: 0, StdoutSHA256: hex.EncodeToString(sum[:]), StdoutTail: "recovered-ok"}, nil
			},
		})
		defer broker.Close()

		// Interrupted right AFTER AwaitGrant committed a grant, BEFORE Supervisor.RunManaged:
		// must execute 0 commands AND settle the hold cleanly so pool has 0 leaked holds!
		if _, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: strings.Repeat("8", 64), Argv: []string{"go", "test", "./..."},
		}); err == nil {
			t.Fatalf("expected injected pre-launch interruption error")
		}
		if runnerCalls.Load() != 0 || adapter.Stats().CleanupSettlements != 1 {
			t.Fatalf("expected 0 runs and 1 cleanup settlement, got runs=%d stats=%+v", runnerCalls.Load(), adapter.Stats())
		}
		st, _ := coord.Status(ctx)
		if st.HeldCount+st.StartingCount+st.RunningCount+st.DrainingCount+st.QuarantinedCount != 0 {
			t.Fatalf("leaked grant on post-grant pre-launch interruption: %+v", st)
		}

		// Subsequent retry acquires the freed single slot cleanly!
		res, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: strings.Repeat("8", 64), Argv: []string{"go", "test", "./..."},
		})
		if err != nil || res.Receipt.StdoutTail != "recovered-ok" || runnerCalls.Load() != 1 {
			t.Fatalf("recovery retry failed: res=%+v err=%v runs=%d", res, err, runnerCalls.Load())
		}
	})

	t.Run("fixed_invocation_id_replay_after_failure_never_duplicates_execution", func(t *testing.T) {
		wsDir := t.TempDir()
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")
		backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})
		coord, _ := openTestCoordinator(t, clk, backend, contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 2048}, "", nil)

		resolver, _ := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
			PoolID: "pool-local", PoolIncarnation: "inc-01", ExpectedRunnerID: "runner-1",
			OperatorPrincipal: "op-local", DefaultRootSwarmID: "local-root", DefaultProfileID: "build-std",
			Profiles: standardProfiles(), PermittedWorkspaceRoots: []string{wsDir},
		})
		adapter, _ := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{Clock: clk, AuthResolver: resolver})
		var runnerCalls atomic.Int32
		broker, _ := brokeradapter.NewManagedBroker(adapter, buildbroker.Config{
			HomeDir: t.TempDir(), RunnerID: "runner-1",
			Runner: func(_ context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
				runnerCalls.Add(1)
				sum := sha256.Sum256([]byte("failed"))
				return buildbroker.ExecOutput{ExitCode: 1, StdoutSHA256: hex.EncodeToString(sum[:]), StdoutTail: "failed"}, nil
			},
		})
		defer broker.Close()

		meta := taskLeaseMeta("swm-1", "t-fixed", "lease-fixed", "build-std")
		meta[brokeradapter.MetaInvocationID] = "fixed-inv-1"
		meta[brokeradapter.MetaAttempt] = "1"

		// Run 1 exits 1 (not cached).
		r1, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: strings.Repeat("9", 64), Argv: []string{"go", "test", "./..."}, CallerMeta: meta,
		})
		if err != nil || r1.Receipt.ExitCode != 1 {
			t.Fatalf("run 1 expected ExitCode=1 receipt, got res=%+v err=%v", r1, err)
		}
		// Replaying the EXACT same (InvocationID, Attempt=1) must hit SubmitExisting terminal
		// and fail closed without re-executing or poisoning cache!
		if _, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: strings.Repeat("9", 64), Argv: []string{"go", "test", "./..."}, CallerMeta: meta,
		}); !errors.Is(err, contract.ErrRequestConflict) {
			t.Fatalf("replayed fixed InvocationID expected ErrRequestConflict, got %v", err)
		}
		if runnerCalls.Load() != 1 || broker.Stats().Cache.Entries != 0 {
			t.Fatalf("replay must NOT re-execute or cache: runnerCalls=%d cache=%d", runnerCalls.Load(), broker.Stats().Cache.Entries)
		}
	})
}

func TestEndToEnd_LinuxSystemdIsolatedStrategy_MultiRunnerUDS_AndLegacyCutover(t *testing.T) {
	ctx := context.Background()

	t.Run("linux_systemd_strategy_isolated_fixture", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("LinuxSystemdBackend isolated fixture requires linux build")
		}
		wsDir := t.TempDir()
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")

		cgRoot := t.TempDir()
		subtree := filepath.Join(cgRoot, "user.slice", "user-1000.slice", "user@1000.service")
		if err := os.MkdirAll(filepath.Join(subtree, "app.slice"), 0o755); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(subtree, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o644)

		var (
			mu         sync.Mutex
			unitStates = make(map[string]string)
			captured   leaseworker.Spec
			runCalls   int
		)
		linuxBackend, err := supervisor.NewLinuxSystemdBackend(clk, &supervisor.LinuxSystemdOps{
			HostOS:         "linux",
			CgroupRoot:     cgRoot,
			GetEUID:        func() int { return 1000 },
			VerifyBinaries: func() error { return nil },
			VerifyCgroupV2: func() error { return nil },
			UserCgroupSubtree: func(context.Context) (string, error) {
				return subtree, nil
			},
			Probe: func(context.Context, leaseworker.Spec) error { return nil },
			RunWithGrant: func(_ context.Context, spec leaseworker.Spec, _ string, _ time.Time, grant leaseworker.RuntimeGrant) (string, error) {
				mu.Lock()
				runCalls++
				captured = spec
				unitStates[grant.Unit] = "LoadState=loaded\nActiveState=active\nSubState=running\nMainPID=5555\n"
				mu.Unlock()
				dir := filepath.Join(subtree, "app.slice", grant.Unit)
				_ = os.MkdirAll(dir, 0o755)
				_ = os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte("populated 1\n"), 0o644)
				_ = os.WriteFile(filepath.Join(dir, "cgroup.procs"), []byte("5555\n"), 0o644)
				return "systemd-bwrap-pass\n", nil
			},
			StopUnit: func(_ context.Context, unit string) error {
				mu.Lock()
				unitStates[unit] = "LoadState=not-found\nActiveState=inactive\nSubState=dead\nMainPID=0\n"
				mu.Unlock()
				dir := filepath.Join(subtree, "app.slice", unit)
				if _, err := os.Stat(dir); err == nil {
					_ = os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte("populated 0\n"), 0o644)
					_ = os.WriteFile(filepath.Join(dir, "cgroup.procs"), []byte(""), 0o644)
				}
				return nil
			},
			ShowUnit: func(_ context.Context, unit string) (string, error) {
				mu.Lock()
				defer mu.Unlock()
				if st, ok := unitStates[unit]; ok {
					return st, nil
				}
				return "LoadState=not-found\nActiveState=inactive\nSubState=dead\nMainPID=0\n", nil
			},
			ListUnits: func(context.Context) ([]string, error) { return nil, nil },
		})
		if err != nil {
			t.Fatalf("NewLinuxSystemdBackend: %v", err)
		}

		coord, _ := openTestCoordinator(t, clk, linuxBackend, contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096}, "", nil)
		resolver, _ := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
			PoolID: "pool-local", PoolIncarnation: "inc-01", ExpectedRunnerID: "runner-linux",
			OperatorPrincipal: "op-local", DefaultRootSwarmID: "local-root", DefaultProfileID: "build-std",
			Profiles: standardProfiles(), PermittedWorkspaceRoots: []string{wsDir},
			DefaultBoundedLocalRun: &brokeradapter.BoundedLocalRunDefaults{
				LocalRunID: "lr-linux", AuthorizedBy: "op-local", RunExpiresAt: clk.NowUTC().Add(time.Hour),
			},
		})
		adapter, err := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{
			Clock: clk, AuthResolver: resolver, Strategy: brokeradapter.StrategyAuto,
		})
		if err != nil {
			t.Fatalf("NewCoordinatorAdapter: %v", err)
		}
		broker, err := brokeradapter.NewManagedBroker(adapter, buildbroker.Config{
			HomeDir: t.TempDir(), RunnerID: "runner-linux",
		})
		if err != nil {
			t.Fatalf("NewManagedBroker: %v", err)
		}
		defer broker.Close()

		res, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: strings.Repeat("a", 64), Argv: []string{"go", "test", "./..."},
		})
		if err != nil {
			t.Fatalf("LinuxSystemdBackend managed broker run failed: %v", err)
		}
		if runCalls != 1 || !filepath.IsAbs(captured.Command[0]) || captured.CPUPercent != 100 || captured.MemoryBytes != 1024*1024*1024 {
			t.Fatalf("unexpected leaseworker spec captured: calls=%d spec=%+v", runCalls, captured)
		}
		if res.Receipt.StdoutTail != "systemd-bwrap-pass\n" || res.Receipt.ExitCode != 0 {
			t.Fatalf("unexpected receipt output: %+v", res.Receipt)
		}
		if err := buildbroker.VerifyExecutionReceipt(res.Receipt, broker.PublicKey()); err != nil {
			t.Fatalf("VerifyExecutionReceipt(linux): %v", err)
		}
	})

	t.Run("multi_runner_uds_no_cross_runner_cache_sharing", func(t *testing.T) {
		wsDir := t.TempDir()
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")
		backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})
		sockDir, err := os.MkdirTemp("/tmp", "ba-*")
		if err != nil {
			t.Fatalf("MkdirTemp /tmp for short UDS path: %v", err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
		sockPath := filepath.Join(sockDir, "p.sock")
		coord, _ := openTestCoordinator(t, clk, backend, contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096}, sockPath, nil)

		makeRunner := func(runnerID, outMsg string) (*buildbroker.Broker, *brokeradapter.Adapter, *admission.RunnerClient) {
			rc, err := admission.NewRunnerClient(admission.RunnerClientConfig{
				SocketPath: coord.SocketPath(),
				RunnerID:   runnerID,
				Supervisor: coord.Supervisor(),
				Clock:      clk,
				Profiles:   standardProfiles(),
			})
			if err != nil {
				t.Fatalf("NewRunnerClient(%s): %v", runnerID, err)
			}
			t.Cleanup(rc.Close)

			res, err := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
				PoolID: "pool-local", PoolIncarnation: "inc-01", ExpectedRunnerID: runnerID,
				OperatorPrincipal: "op-local", DefaultRootSwarmID: "local-root", DefaultProfileID: "build-std",
				Profiles: standardProfiles(), PermittedWorkspaceRoots: []string{wsDir},
				DefaultBoundedLocalRun: &brokeradapter.BoundedLocalRunDefaults{
					LocalRunID: "lr-" + runnerID, AuthorizedBy: "op-local", RunExpiresAt: clk.NowUTC().Add(time.Hour),
				},
			})
			if err != nil {
				t.Fatalf("resolver(%s): %v", runnerID, err)
			}
			ad, err := brokeradapter.NewRunnerClientAdapter(rc, coord.Supervisor(), brokeradapter.Config{
				Clock: clk, AuthResolver: res,
			})
			if err != nil {
				t.Fatalf("NewRunnerClientAdapter(%s): %v", runnerID, err)
			}
			b, err := brokeradapter.NewManagedBroker(ad, buildbroker.Config{
				HomeDir: t.TempDir(), RunnerID: runnerID,
				Runner: func(_ context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
					sum := sha256.Sum256([]byte(outMsg))
					return buildbroker.ExecOutput{ExitCode: 0, StdoutSHA256: hex.EncodeToString(sum[:]), StdoutTail: outMsg}, nil
				},
			})
			if err != nil {
				t.Fatalf("NewManagedBroker(%s): %v", runnerID, err)
			}
			t.Cleanup(func() { _ = b.Close() })
			return b, ad, rc
		}

		bA, adA, _ := makeRunner("runner-A", "out-A")
		bB, adB, _ := makeRunner("runner-B", "out-B")
		tree := strings.Repeat("b", 64)

		rA, err := bA.Run(ctx, buildbroker.RunRequest{WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}})
		if err != nil || rA.Receipt.StdoutTail != "out-A" {
			t.Fatalf("runner-A failed: res=%+v err=%v", rA, err)
		}
		rB, err := bB.Run(ctx, buildbroker.RunRequest{WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}})
		if err != nil || rB.CacheHit || rB.Receipt.StdoutTail != "out-B" {
			t.Fatalf("runner-B failed or shared cache: res=%+v err=%v", rB, err)
		}
		if adA.Stats().GrantsIssued != 1 || adB.Stats().GrantsIssued != 1 {
			t.Fatalf("expected 1 grant per runner, got A=%+v B=%+v", adA.Stats(), adB.Stats())
		}
	})

	t.Run("single_gate_cutover_and_rollback_with_legacy_broker_gate", func(t *testing.T) {
		wsDir := t.TempDir()
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")
		legacyBroker, err := buildbroker.NewBroker(buildbroker.Config{
			HomeDir: t.TempDir(),
			Runner: func(_ context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
				return buildbroker.ExecOutput{StdoutSHA256: strings.Repeat("f", 64)}, nil
			},
		})
		if err != nil {
			t.Fatalf("legacy NewBroker: %v", err)
		}
		defer legacyBroker.Close()

		legacyGate := brokeradapter.NewLegacyGate(legacyBroker)
		backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})
		coord, _ := openTestCoordinator(t, clk, backend, contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 2048}, "", legacyGate)

		// While Commons is active, legacy broker MUST reject starts fail-closed!
		if _, err := legacyBroker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: strings.Repeat("c", 64), Argv: []string{"go", "test", "./..."},
		}); !errors.Is(err, buildbroker.ErrLegacyGatePaused) {
			t.Fatalf("legacy broker must be paused during active Commons cutover, got %v", err)
		}

		// Deliberate rollback proves 0 holds & 0 scopes, closes Commons, and restores legacy broker!
		rb, err := coord.Rollback(ctx)
		if err != nil || !rb.CleanupProven || !rb.LegacyRestored {
			t.Fatalf("Rollback failed: rep=%+v err=%v", rb, err)
		}
		if _, err := legacyBroker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: strings.Repeat("c", 64), Argv: []string{"go", "test", "./..."},
		}); err != nil {
			t.Fatalf("legacy broker should accept work after proven rollback: %v", err)
		}
	})
}

func TestEndToEnd_DissentBlockers_SponsorWaitSameKeyRetryUnstartedStateAndLinuxEnv(t *testing.T) {
	ctx := context.Background()

	t.Run("single_caller_0_followers_sponsor_cancel_waits_for_drain_and_allows_immediate_rollback", func(t *testing.T) {
		wsDir := t.TempDir()
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")
		var drainFinished atomic.Bool
		drainEntered := make(chan struct{})
		releaseDrain := make(chan struct{})
		backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{
			OnDrain: func(string) {
				close(drainEntered)
				<-releaseDrain
				drainFinished.Store(true)
			},
		})
		legacyBroker, err := buildbroker.NewBroker(buildbroker.Config{HomeDir: t.TempDir()})
		if err != nil {
			t.Fatalf("legacy NewBroker: %v", err)
		}
		defer legacyBroker.Close()

		coord, evStore := openTestCoordinator(t, clk, backend, contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}, "", brokeradapter.NewLegacyGate(legacyBroker))
		resolver, _ := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
			PoolID: "pool-local", PoolIncarnation: "inc-01", ExpectedRunnerID: "runner-1",
			OperatorPrincipal: "op-local", DefaultRootSwarmID: "local-root", DefaultProfileID: "build-std",
			Profiles: standardProfiles(), PermittedWorkspaceRoots: []string{wsDir},
			DefaultBoundedLocalRun: &brokeradapter.BoundedLocalRunDefaults{
				LocalRunID: "lr-0f", AuthorizedBy: "op-local", RunExpiresAt: clk.NowUTC().Add(time.Hour),
			},
		})
		adapter, err := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{Clock: clk, AuthResolver: resolver})
		if err != nil {
			t.Fatalf("NewCoordinatorAdapter: %v", err)
		}
		started := make(chan struct{})
		broker, err := brokeradapter.NewManagedBroker(adapter, buildbroker.Config{
			HomeDir: t.TempDir(), RunnerID: "runner-1",
			Runner: func(rCtx context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
				close(started)
				<-rCtx.Done()
				return buildbroker.ExecOutput{}, rCtx.Err()
			},
		})
		if err != nil {
			t.Fatalf("NewManagedBroker: %v", err)
		}
		defer broker.Close()

		sponsorCtx, cancelSponsor := context.WithCancel(ctx)
		runDone := make(chan error, 1)
		go func() {
			_, rErr := broker.Run(sponsorCtx, buildbroker.RunRequest{
				WorkspaceDir: wsDir, TreeSHA256: strings.Repeat("d", 64), Argv: []string{"go", "test", "./..."},
			})
			// Immediately upon Broker.Run return (zero sleep!), drain/close MUST be finished!
			if !drainFinished.Load() {
				t.Errorf("Broker.Run returned before SealAndDrain finished")
			}
			poolSt, stErr := coord.Status(ctx)
			if stErr != nil || poolSt.HeldCount+poolSt.StartingCount+poolSt.RunningCount+poolSt.DrainingCount+poolSt.QuarantinedCount != 0 {
				t.Errorf("expected 0 active holds immediately on return, got st=%+v err=%v", poolSt, stErr)
			}
			scopes, _ := coord.Supervisor().EnumerateScopes(ctx, "pool-local")
			for _, sc := range scopes {
				if sc.Active || sc.RemainingProcs > 0 {
					t.Errorf("expected 0 active scopes immediately on return, got %+v", sc)
				}
			}
			runDone <- rErr
		}()
		<-started
		cancelSponsor()
		<-drainEntered

		// Sponsor must STILL be blocked waiting while drain is in progress!
		time.Sleep(30 * time.Millisecond)
		select {
		case rErr := <-runDone:
			close(releaseDrain)
			t.Fatalf("Broker.Run returned before drain finished: %v", rErr)
		default:
		}

		close(releaseDrain)
		if rErr := <-runDone; !errors.Is(rErr, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", rErr)
		}
		if recs := evStore.TerminalReceipts(); len(recs) != 1 || recs[0].FinalState != contract.ExecClosed {
			t.Fatalf("expected 1 settled ExecClosed receipt on return, got %+v", recs)
		}
		rb, rbErr := coord.Rollback(ctx)
		if rbErr != nil || !rb.CleanupProven || !rb.LegacyRestored {
			t.Fatalf("immediate Rollback after 0-follower sponsor cancel failed: rb=%+v err=%v", rb, rbErr)
		}
	})

	t.Run("same_key_retry_during_cancelled_sponsor_cleanup_serializes_with_zero_overlap", func(t *testing.T) {
		wsDir := t.TempDir()
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")
		backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})
		// Exact 1-slot pool: overlapping flight 2 would fail/queue if flight 1 hadn't settled!
		coord, _ := openTestCoordinator(t, clk, backend, contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}, "", nil)
		resolver, _ := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
			PoolID: "pool-local", PoolIncarnation: "inc-01", ExpectedRunnerID: "runner-1",
			OperatorPrincipal: "op-local", DefaultRootSwarmID: "local-root", DefaultProfileID: "build-std",
			Profiles: standardProfiles(), PermittedWorkspaceRoots: []string{wsDir},
			DefaultBoundedLocalRun: &brokeradapter.BoundedLocalRunDefaults{
				LocalRunID: "lr-retry", AuthorizedBy: "op-local", RunExpiresAt: clk.NowUTC().Add(time.Hour),
			},
		})

		cleanupEntered := make(chan struct{})
		releaseCleanup := make(chan struct{})
		var cleanupCount atomic.Int32
		var cleanupSettled atomic.Bool
		adapter, err := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{
			Clock: clk, AuthResolver: resolver,
			OnAfterRunManaged: func(_ context.Context, _ contract.ComputeGrant, _ supervisor.ManagedRunResult) error {
				if cleanupCount.Add(1) == 1 {
					close(cleanupEntered)
					<-releaseCleanup
					cleanupSettled.Store(true)
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("NewCoordinatorAdapter: %v", err)
		}

		started1 := make(chan struct{})
		var runSeq atomic.Int32
		broker, err := brokeradapter.NewManagedBroker(adapter, buildbroker.Config{
			HomeDir: t.TempDir(), RunnerID: "runner-1",
			Runner: func(rCtx context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
				n := runSeq.Add(1)
				if n == 1 {
					close(started1)
					<-rCtx.Done()
					return buildbroker.ExecOutput{}, rCtx.Err()
				}
				if !cleanupSettled.Load() {
					t.Errorf("run 2 entered before run 1 settled cleanup")
				}
				sum := sha256.Sum256([]byte("serial-after-cancel"))
				return buildbroker.ExecOutput{ExitCode: 0, StdoutSHA256: hex.EncodeToString(sum[:]), StdoutTail: "serial-after-cancel"}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewManagedBroker: %v", err)
		}
		defer broker.Close()

		tree := strings.Repeat("e", 64)
		sponsorCtx, cancelSponsor := context.WithCancel(ctx)
		go func() {
			_, _ = broker.Run(sponsorCtx, buildbroker.RunRequest{
				WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
			})
		}()
		<-started1
		cancelSponsor()
		<-cleanupEntered

		// Start same-key retry while cancelled sponsor is still holding settlement hook.
		type retryOut struct {
			res buildbroker.RunResult
			err error
		}
		retryCh := make(chan retryOut, 1)
		go func() {
			r, e := broker.Run(ctx, buildbroker.RunRequest{
				WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
			})
			retryCh <- retryOut{r, e}
		}()

		time.Sleep(30 * time.Millisecond)
		if runSeq.Load() != 1 || adapter.Stats().GrantsIssued != 1 {
			close(releaseCleanup)
			t.Fatalf("same-key retry overlapped before cleanup settled: runs=%d grants=%d", runSeq.Load(), adapter.Stats().GrantsIssued)
		}
		close(releaseCleanup)

		got := <-retryCh
		if got.err != nil || got.res.Receipt.StdoutTail != "serial-after-cancel" {
			t.Fatalf("serialized retry failed: res=%+v err=%v", got.res, got.err)
		}
		if runSeq.Load() != 2 || adapter.Stats().GrantsIssued != 2 {
			t.Fatalf("expected 2 sequential runs & grants, got runs=%d grants=%d", runSeq.Load(), adapter.Stats().GrantsIssued)
		}
	})

	t.Run("unstarted_quarantine_and_close_errors_and_disposition_preserved", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("LinuxSystemdBackend unstarted quarantine fixture requires linux build")
		}
		wsDir := t.TempDir()
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")
		cgRoot := t.TempDir()
		subtree := filepath.Join(cgRoot, "user.slice", "user-1000.slice", "user@1000.service")
		if err := os.MkdirAll(filepath.Join(subtree, "app.slice"), 0o755); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(subtree, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o644)

		var runnerCalls atomic.Int32
		linuxBackend, err := supervisor.NewLinuxSystemdBackend(clk, &supervisor.LinuxSystemdOps{
			HostOS: "linux", CgroupRoot: cgRoot, GetEUID: func() int { return 1000 },
			VerifyBinaries: func() error { return nil }, VerifyCgroupV2: func() error { return nil },
			UserCgroupSubtree: func(context.Context) (string, error) { return subtree, nil },
			Probe:             func(context.Context, leaseworker.Spec) error { return nil },
			RunWithGrant: func(_ context.Context, _ leaseworker.Spec, _ string, _ time.Time, _ leaseworker.RuntimeGrant) (string, error) {
				t.Errorf("RunWithGrant must not be called when PrepareScope rejects CustomRun")
				return "", nil
			},
			StopUnit: func(context.Context, string) error {
				// Leave pre-seeded escaped process untouched so SealAndDrain quarantines!
				return nil
			},
			ShowUnit: func(context.Context, string) (string, error) {
				return "LoadState=not-found\nActiveState=inactive\nSubState=dead\nMainPID=0\n", nil
			},
			ListUnits: func(context.Context) ([]string, error) { return nil, nil },
		})
		if err != nil {
			t.Fatalf("NewLinuxSystemdBackend: %v", err)
		}

		coord, evStore := openTestCoordinator(t, clk, linuxBackend, contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}, "", nil)
		resolver, _ := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
			PoolID: "pool-local", PoolIncarnation: "inc-01", ExpectedRunnerID: "runner-1",
			OperatorPrincipal: "op-local", DefaultRootSwarmID: "local-root", DefaultProfileID: "build-std",
			Profiles: standardProfiles(), PermittedWorkspaceRoots: []string{wsDir},
			DefaultBoundedLocalRun: &brokeradapter.BoundedLocalRunDefaults{
				LocalRunID: "lr-unstarted", AuthorizedBy: "op-local", RunExpiresAt: clk.NowUTC().Add(time.Hour),
			},
		})

		var observedManaged supervisor.ManagedRunResult
		adapter, err := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{
			Clock: clk, AuthResolver: resolver, Strategy: brokeradapter.StrategyBrokerRunner,
			OnBeforeRunManaged: func(_ context.Context, grant contract.ComputeGrant) error {
				// Seed an active cgroup process under the scope before PrepareScope
				// (which fails on CustomRun) -> settleUnstarted's SealAndDrain must fail
				// with ErrScopeNotEmpty and CloseHold commits ExecQuarantined!
				dir := filepath.Join(subtree, "app.slice", grant.ScopeName)
				if err := os.MkdirAll(dir, 0o755); err != nil {
					return err
				}
				if err := os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte("populated 1\n"), 0o644); err != nil {
					return err
				}
				return os.WriteFile(filepath.Join(dir, "cgroup.procs"), []byte("9999\n"), 0o644)
			},
			OnAfterRunManaged: func(_ context.Context, _ contract.ComputeGrant, m supervisor.ManagedRunResult) error {
				observedManaged = m
				return nil
			},
		})
		if err != nil {
			t.Fatalf("NewCoordinatorAdapter: %v", err)
		}
		broker, err := brokeradapter.NewManagedBroker(adapter, buildbroker.Config{
			HomeDir: t.TempDir(), RunnerID: "runner-1",
			Runner: func(_ context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
				runnerCalls.Add(1)
				return buildbroker.ExecOutput{}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewManagedBroker: %v", err)
		}
		defer broker.Close()

		_, runErr := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: strings.Repeat("1", 64), Argv: []string{"go", "test", "./..."},
		})
		if !errors.Is(runErr, contract.ErrScopeNotEmpty) {
			t.Fatalf("expected ErrScopeNotEmpty when unstarted PrepareScope cleanup quarantines, got %v", runErr)
		}
		if runnerCalls.Load() != 0 {
			t.Fatalf("expected 0 runner calls on PrepareScope failure, got %d", runnerCalls.Load())
		}
		if observedManaged.ScopeEvidence == nil || observedManaged.ScopeEvidence.ProvesSafeReuse() {
			t.Fatalf("expected unproven ScopeEvidence preserved in OnAfterRunManaged, got %+v", observedManaged.ScopeEvidence)
		}
		if observedManaged.TerminalReceipt == nil || observedManaged.TerminalReceipt.FinalState != contract.ExecQuarantined {
			t.Fatalf("expected ExecQuarantined TerminalReceipt preserved even when drainErr != nil, got %+v", observedManaged.TerminalReceipt)
		}
		if recs := evStore.TerminalReceipts(); len(recs) != 1 || recs[0].FinalState != contract.ExecQuarantined {
			t.Fatalf("expected 1 ExecQuarantined receipt in EvidenceSink, got %+v", recs)
		}
	})

	t.Run("unstarted_close_hold_lost_ack_preserves_pending_close_and_error", func(t *testing.T) {
		wsDir := t.TempDir()
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")
		// PrepareScope fails (FailVerifyControls) while Scope is empty, THEN coord's owner
		// is closed inside OnBeforeRunManaged so CompletePendingClose fails -> must retain
		// BOTH closeErr (ErrOwnerUnavailable) AND ScopeEvidence + PendingClose!
		backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{
			FailVerifyControls: fmt.Errorf("%w: injected verify error", supervisor.ErrUnsupportedEnforcement),
		})
		coord, _ := openTestCoordinator(t, clk, backend, contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}, "", nil)
		resolver, _ := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
			PoolID: "pool-local", PoolIncarnation: "inc-01", ExpectedRunnerID: "runner-1",
			OperatorPrincipal: "op-local", DefaultRootSwarmID: "local-root", DefaultProfileID: "build-std",
			Profiles: standardProfiles(), PermittedWorkspaceRoots: []string{wsDir},
			DefaultBoundedLocalRun: &brokeradapter.BoundedLocalRunDefaults{
				LocalRunID: "lr-pending", AuthorizedBy: "op-local", RunExpiresAt: clk.NowUTC().Add(time.Hour),
			},
		})

		var observedManaged supervisor.ManagedRunResult
		adapter, err := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{
			Clock: clk, AuthResolver: resolver,
			OnBeforeRunManaged: func(_ context.Context, _ contract.ComputeGrant) error {
				return coord.Owner().Close()
			},
			OnAfterRunManaged: func(_ context.Context, _ contract.ComputeGrant, m supervisor.ManagedRunResult) error {
				observedManaged = m
				return nil
			},
		})
		if err != nil {
			t.Fatalf("NewCoordinatorAdapter: %v", err)
		}
		broker, _ := brokeradapter.NewManagedBroker(adapter, buildbroker.Config{
			HomeDir: t.TempDir(), RunnerID: "runner-1",
			Runner: func(_ context.Context, _ buildbroker.ExecSpec) (buildbroker.ExecOutput, error) {
				return buildbroker.ExecOutput{}, nil
			},
		})
		defer broker.Close()

		_, runErr := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: strings.Repeat("2", 64), Argv: []string{"go", "test", "./..."},
		})
		if !errors.Is(runErr, contract.ErrOwnerUnavailable) || !errors.Is(runErr, supervisor.ErrUnsupportedEnforcement) {
			t.Fatalf("expected joined ErrUnsupportedEnforcement + ErrOwnerUnavailable, got %v", runErr)
		}
		if observedManaged.ScopeEvidence == nil || !observedManaged.ScopeEvidence.ProvesSafeReuse() {
			t.Fatalf("expected clean ScopeEvidence preserved on CloseHold error, got %+v", observedManaged.ScopeEvidence)
		}
		if observedManaged.PendingClose == nil || observedManaged.PendingClose.Disposition != contract.ReasonNoChange {
			t.Fatalf("expected PendingClose with ReasonNoChange disposition, got %+v", observedManaged.PendingClose)
		}
	})

	t.Run("linux_systemd_env_override_rejected_and_cache_key_binds_sanitized_env", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("LinuxSystemdBackend isolated fixture requires linux build")
		}
		wsDir := t.TempDir()
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")
		cgRoot := t.TempDir()
		subtree := filepath.Join(cgRoot, "user.slice", "user-1000.slice", "user@1000.service")
		if err := os.MkdirAll(filepath.Join(subtree, "app.slice"), 0o755); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(subtree, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o644)

		var (
			mu         sync.Mutex
			unitStates = make(map[string]string)
			runCalls   int
			lastSpec   leaseworker.Spec
		)
		linuxBackend, err := supervisor.NewLinuxSystemdBackend(clk, &supervisor.LinuxSystemdOps{
			HostOS: "linux", CgroupRoot: cgRoot, GetEUID: func() int { return 1000 },
			VerifyBinaries: func() error { return nil }, VerifyCgroupV2: func() error { return nil },
			UserCgroupSubtree: func(context.Context) (string, error) { return subtree, nil },
			Probe:             func(context.Context, leaseworker.Spec) error { return nil },
			RunWithGrant: func(_ context.Context, spec leaseworker.Spec, _ string, _ time.Time, grant leaseworker.RuntimeGrant) (string, error) {
				mu.Lock()
				runCalls++
				lastSpec = spec.Clone()
				unitStates[grant.Unit] = "LoadState=loaded\nActiveState=active\nSubState=running\nMainPID=6666\n"
				mu.Unlock()
				dir := filepath.Join(subtree, "app.slice", grant.Unit)
				_ = os.MkdirAll(dir, 0o755)
				_ = os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte("populated 1\n"), 0o644)
				_ = os.WriteFile(filepath.Join(dir, "cgroup.procs"), []byte("6666\n"), 0o644)
				return "linux-sanitized-ok\n", nil
			},
			StopUnit: func(_ context.Context, unit string) error {
				mu.Lock()
				unitStates[unit] = "LoadState=not-found\nActiveState=inactive\nSubState=dead\nMainPID=0\n"
				mu.Unlock()
				dir := filepath.Join(subtree, "app.slice", unit)
				if _, err := os.Stat(dir); err == nil {
					_ = os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte("populated 0\n"), 0o644)
					_ = os.WriteFile(filepath.Join(dir, "cgroup.procs"), []byte(""), 0o644)
				}
				return nil
			},
			ShowUnit: func(_ context.Context, unit string) (string, error) {
				mu.Lock()
				defer mu.Unlock()
				if st, ok := unitStates[unit]; ok {
					return st, nil
				}
				return "LoadState=not-found\nActiveState=inactive\nSubState=dead\nMainPID=0\n", nil
			},
			ListUnits: func(context.Context) ([]string, error) { return nil, nil },
		})
		if err != nil {
			t.Fatalf("NewLinuxSystemdBackend: %v", err)
		}

		coord, evStore := openTestCoordinator(t, clk, linuxBackend, contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096}, "", nil)
		resolver, _ := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
			PoolID: "pool-local", PoolIncarnation: "inc-01", ExpectedRunnerID: "runner-linux",
			OperatorPrincipal: "op-local", DefaultRootSwarmID: "local-root", DefaultProfileID: "build-std",
			Profiles: standardProfiles(), PermittedWorkspaceRoots: []string{wsDir},
			DefaultBoundedLocalRun: &brokeradapter.BoundedLocalRunDefaults{
				LocalRunID: "lr-env", AuthorizedBy: "op-local", RunExpiresAt: clk.NowUTC().Add(time.Hour),
			},
		})
		// Deliberately set StrategyAuto + EnforcementMode up front (and also test
		// resolveAbsoluteExecutable failure on missing tool in PATH!).
		adapter, err := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{
			Clock:           clk,
			AuthResolver:    resolver,
			Strategy:        brokeradapter.StrategyAuto,
			EnforcementMode: contract.EnforcementCgroupV2SystemdBwrap,
		})
		if err != nil {
			t.Fatalf("NewCoordinatorAdapter: %v", err)
		}
		broker, err := brokeradapter.NewManagedBroker(adapter, buildbroker.Config{
			HomeDir: t.TempDir(), RunnerID: "runner-linux",
		})
		if err != nil {
			t.Fatalf("NewManagedBroker: %v", err)
		}
		defer broker.Close()

		tree := strings.Repeat("f", 64)
		// 1. Caller env override (e.g. CGO_ENABLED=0 or CUSTOM_VAR=1) MUST be rejected
		// BEFORE cache lookup, BEFORE admission, and BEFORE RunWithGrant!
		for _, badEnv := range []map[string]string{
			{"CGO_ENABLED": "0"},
			{"GOOS": "darwin"},
			{"GOFLAGS": "-tags=foo"},
			{"LANG": "en_US.UTF-8"},
			{"CUSTOM_UNSUPPORTED": "1"},
		} {
			if _, err := broker.Run(ctx, buildbroker.RunRequest{
				WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}, Env: badEnv,
			}); !errors.Is(err, buildbroker.ErrUnsupportedManagedEnv) {
				t.Fatalf("env %v expected ErrUnsupportedManagedEnv, got %v", badEnv, err)
			}
		}
		if runCalls != 0 || adapter.Stats().GrantsIssued != 0 || broker.Stats().Cache.Entries != 0 {
			t.Fatalf("rejected env overrides must issue 0 grants/runs/cache entries, got runs=%d stats=%+v", runCalls, adapter.Stats())
		}

		// 2. Normal CPU-only managed command runs cleanly and binds signed CacheKey
		// to LinuxSandboxEnvSubset()!
		res1, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
		})
		if err != nil || res1.CacheHit || runCalls != 1 {
			t.Fatalf("CPU-only managed command failed: res=%+v err=%v calls=%d", res1, err, runCalls)
		}
		// Compute expected scoped cache key using LinuxSandboxEnvSubset().
		scopeDigest := supervisor.DigestDomainString("nectere/permitted-scope/v1", wsDir)
		profDigest, _ := standardProfiles()["build-std"].CanonicalDigest()
		rawScope, _ := json.Marshal(struct {
			Domain          string `json:"domain"`
			RunnerID        string `json:"runner_id"`
			PoolID          string `json:"pool_id"`
			PoolIncarnation string `json:"pool_incarnation"`
			Principal       string `json:"principal"`
			ScopeDigest     string `json:"scope_digest"`
			ProfileDigest   string `json:"profile_digest"`
		}{
			Domain:          "nectere/brokeradapter-auth-scope/v1",
			RunnerID:        "runner-linux",
			PoolID:          "pool-local",
			PoolIncarnation: "inc-01",
			Principal:       "op-local",
			ScopeDigest:     scopeDigest,
			ProfileDigest:   profDigest,
		})
		sumScope := sha256.Sum256(rawScope)
		wantCacheKey := buildbroker.ComputeScopedCacheKey(
			buildbroker.ComputeCacheKey(res1.Receipt.TreeSHA256, res1.Receipt.PkgClosureHash, res1.Receipt.CommandArgv, brokeradapter.LinuxSandboxEnvSubset()),
			hex.EncodeToString(sumScope[:]),
		)
		if res1.CacheKey != wantCacheKey || res1.Receipt.CacheKey != wantCacheKey {
			t.Fatalf("cache key must hash LinuxSandboxEnvSubset(): got res=%s receipt=%s, want=%s",
				res1.CacheKey, res1.Receipt.CacheKey, wantCacheKey)
		}

		// 3. Repeat hits cache with ZERO launches or grants.
		res2, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
		})
		if err != nil || !res2.CacheHit || runCalls != 1 {
			t.Fatalf("expected cache hit on repeat CPU-only Linux command: res=%+v err=%v calls=%d", res2, err, runCalls)
		}

		// 3b. Allowlisted safe Go env overrides (GOWORK=off, GOPROXY=off, GOMAXPROCS=2)
		// pass through into leaseworker.Spec.Env, produce a distinct CacheKey, and
		// reuse cache on repeat.
		resGoEnv, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir,
			TreeSHA256:   tree,
			Argv:         []string{"go", "test", "./..."},
			Env:          map[string]string{"GOWORK": "off", "GOPROXY": "off", "GOMAXPROCS": "2"},
		})
		if err != nil || resGoEnv.CacheHit || runCalls != 2 {
			t.Fatalf("allowlisted Go env run failed: res=%+v err=%v calls=%d", resGoEnv, err, runCalls)
		}
		if resGoEnv.CacheKey == res1.CacheKey {
			t.Fatalf("GOWORK=off/GOPROXY=off must produce a distinct CacheKey from default env")
		}
		mu.Lock()
		gotSpec := lastSpec.Clone()
		mu.Unlock()
		if gotSpec.Env["GOWORK"] != "off" || gotSpec.Env["GOPROXY"] != "off" || gotSpec.Env["GOMAXPROCS"] != "2" {
			t.Fatalf("expected allowlisted env plumbed into leaseworker.Spec.Env, got %+v", gotSpec.Env)
		}
		if gotSpec.GoBuildCacheDir == "" {
			t.Fatalf("expected GoBuildCacheDir plumbed into leaseworker.Spec for go command")
		}
		resGoEnvHit, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir,
			TreeSHA256:   tree,
			Argv:         []string{"go", "test", "./..."},
			Env:          map[string]string{"GOWORK": "off", "GOPROXY": "off", "GOMAXPROCS": "2"},
		})
		if err != nil || !resGoEnvHit.CacheHit || runCalls != 2 {
			t.Fatalf("expected cache hit on repeat GOWORK=off/GOPROXY=off run: res=%+v err=%v calls=%d", resGoEnvHit, err, runCalls)
		}

		// 4. resolveAbsoluteExecutable failure settles cleanly without leaking holds.
		t.Setenv("PATH", t.TempDir())
		if _, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"antigravity", "--help"},
		}); !errors.Is(err, contract.ErrInvalidGrant) {
			t.Fatalf("missing executable expected ErrInvalidGrant, got %v", err)
		}
		st, _ := coord.Status(ctx)
		if st.HeldCount+st.StartingCount+st.RunningCount+st.DrainingCount+st.QuarantinedCount != 0 {
			t.Fatalf("leaked hold on resolveAbsoluteExecutable failure: %+v", st)
		}
		// Should have 3 closed receipts: 2 succeeded runs + 1 NoStart cleanup settlement (with ReasonNoChange).
		recs := evStore.TerminalReceipts()
		if len(recs) != 3 || recs[2].TerminationReason != contract.TerminationNoStart || recs[2].Disposition != contract.ReasonNoChange {
			t.Fatalf("expected TerminationNoStart/ReasonNoChange cleanup receipt, got %+v", recs)
		}
	})

	t.Run("linux_systemd_fari_wire_validation_cache_keys_and_stderr_surfacing", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("LinuxSystemdBackend isolated fixture requires linux build")
		}
		multiParent := t.TempDir()
		wsDir := filepath.Join(multiParent, "nectere")
		wsWireDir := filepath.Join(wsDir, "wire")
		sibWireDir := filepath.Join(multiParent, "fari", "wire")
		sibAltWireDir := filepath.Join(multiParent, "fari-alt", "wire")
		outsideDir := t.TempDir()
		for _, d := range []string{wsDir, wsWireDir, sibWireDir, sibAltWireDir, outsideDir} {
			if err := os.MkdirAll(d, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		wsFile := filepath.Join(wsDir, "regular.txt")
		sibFile := filepath.Join(multiParent, "fari", "file.txt")
		for _, f := range []string{wsFile, sibFile} {
			if err := os.WriteFile(f, []byte("x"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Symlink(outsideDir, filepath.Join(wsDir, "ws-escape-link")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outsideDir, filepath.Join(multiParent, "fari", "sib-escape-link")); err != nil {
			t.Fatal(err)
		}

		// Ensure Resolve/LookPath finds sh/go cleanly regardless of previous subtests.
		clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-01")
		cgRoot := t.TempDir()
		subtree := filepath.Join(cgRoot, "user.slice", "user-1000.slice", "user@1000.service")
		if err := os.MkdirAll(filepath.Join(subtree, "app.slice"), 0o755); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(subtree, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o644)

		var (
			mu         sync.Mutex
			unitStates = make(map[string]string)
			runCalls   int
			lastSpec   leaseworker.Spec
			nextOut    = "ok\n"
			nextErr    error
		)
		linuxBackend, err := supervisor.NewLinuxSystemdBackend(clk, &supervisor.LinuxSystemdOps{
			HostOS: "linux", CgroupRoot: cgRoot, GetEUID: func() int { return 1000 },
			VerifyBinaries: func() error { return nil }, VerifyCgroupV2: func() error { return nil },
			UserCgroupSubtree: func(context.Context) (string, error) { return subtree, nil },
			Probe:             func(context.Context, leaseworker.Spec) error { return nil },
			RunWithGrant: func(_ context.Context, spec leaseworker.Spec, _ string, _ time.Time, grant leaseworker.RuntimeGrant) (string, error) {
				mu.Lock()
				runCalls++
				lastSpec = spec.Clone()
				out, rErr := nextOut, nextErr
				unitStates[grant.Unit] = "LoadState=loaded\nActiveState=active\nSubState=running\nMainPID=6767\n"
				mu.Unlock()
				dir := filepath.Join(subtree, "app.slice", grant.Unit)
				_ = os.MkdirAll(dir, 0o755)
				_ = os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte("populated 1\n"), 0o644)
				_ = os.WriteFile(filepath.Join(dir, "cgroup.procs"), []byte("6767\n"), 0o644)
				return out, rErr
			},
			StopUnit: func(_ context.Context, unit string) error {
				mu.Lock()
				unitStates[unit] = "LoadState=not-found\nActiveState=inactive\nSubState=dead\nMainPID=0\n"
				mu.Unlock()
				dir := filepath.Join(subtree, "app.slice", unit)
				if _, err := os.Stat(dir); err == nil {
					_ = os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte("populated 0\n"), 0o644)
					_ = os.WriteFile(filepath.Join(dir, "cgroup.procs"), []byte(""), 0o644)
				}
				return nil
			},
			ShowUnit: func(_ context.Context, unit string) (string, error) {
				mu.Lock()
				defer mu.Unlock()
				if st, ok := unitStates[unit]; ok {
					return st, nil
				}
				return "LoadState=not-found\nActiveState=inactive\nSubState=dead\nMainPID=0\n", nil
			},
			ListUnits: func(context.Context) ([]string, error) { return nil, nil },
		})
		if err != nil {
			t.Fatalf("NewLinuxSystemdBackend: %v", err)
		}

		coord, _ := openTestCoordinator(t, clk, linuxBackend, contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096}, "", nil)
		resolver, _ := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
			PoolID: "pool-local", PoolIncarnation: "inc-01", ExpectedRunnerID: "runner-linux",
			OperatorPrincipal: "op-local", DefaultRootSwarmID: "local-root", DefaultProfileID: "build-std",
			Profiles: standardProfiles(), PermittedWorkspaceRoots: []string{wsDir},
			DefaultBoundedLocalRun: &brokeradapter.BoundedLocalRunDefaults{
				LocalRunID: "lr-wire", AuthorizedBy: "op-local", RunExpiresAt: clk.NowUTC().Add(time.Hour),
			},
		})
		adapter, err := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{
			Clock:           clk,
			AuthResolver:    resolver,
			Strategy:        brokeradapter.StrategyAuto,
			EnforcementMode: contract.EnforcementCgroupV2SystemdBwrap,
		})
		if err != nil {
			t.Fatalf("NewCoordinatorAdapter: %v", err)
		}
		broker, err := brokeradapter.NewManagedBroker(adapter, buildbroker.Config{
			HomeDir: t.TempDir(), RunnerID: "runner-linux",
		})
		if err != nil {
			t.Fatalf("NewManagedBroker: %v", err)
		}
		defer broker.Close()

		tree := strings.Repeat("e", 64)
		envSubset := adapter.EnvSubsetFunc()

		// 1. Reject unsafe/missing/non-dir/escaping FARI_WIRE paths fail-closed before execution.
		for _, badWire := range []string{
			"",
			"   ",
			"wire\x00evil",
			"wire\nline",
			"wire\x7f",
			"..",
			"../..",
			"../../etc",
			"../fari/../../etc",
			"/etc",
			outsideDir,
			"missing-wire",
			"../fari/missing-wire",
			"regular.txt",
			"../fari/file.txt",
			"ws-escape-link",
			"../fari/sib-escape-link",
		} {
			if _, eErr := envSubset(ctx, buildbroker.ManagedAuthorizeRequest{
				WorkspaceDir: wsDir,
				CallerEnv:    map[string]string{"FARI_WIRE": badWire},
			}); !errors.Is(eErr, buildbroker.ErrUnsupportedManagedEnv) {
				t.Fatalf("EnvSubsetFunc FARI_WIRE=%q expected ErrUnsupportedManagedEnv, got %v", badWire, eErr)
			}
			if badWire != "wire\x00evil" {
				if _, rErr := broker.Run(ctx, buildbroker.RunRequest{
					WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
					Env: map[string]string{"FARI_WIRE": badWire},
				}); !errors.Is(rErr, buildbroker.ErrUnsupportedManagedEnv) {
					t.Fatalf("broker.Run FARI_WIRE=%q expected ErrUnsupportedManagedEnv, got %v", badWire, rErr)
				}
			}
		}
		if runCalls != 0 {
			t.Fatalf("rejected FARI_WIRE values must never invoke RunWithGrant, got %d", runCalls)
		}

		// 2. Valid in-workspace FARI_WIRE maps to /workspace/wire, includes FARI_WIRE in cache key, and deduplicates rel vs abs.
		resWSRel, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
			Env: map[string]string{"FARI_WIRE": "wire"},
		})
		if err != nil || resWSRel.CacheHit || runCalls != 1 {
			t.Fatalf("in-workspace relative FARI_WIRE run failed: res=%+v err=%v calls=%d", resWSRel, err, runCalls)
		}
		mu.Lock()
		gotWSSpec := lastSpec.Clone()
		mu.Unlock()
		if gotWSSpec.FariWireDir != "" || gotWSSpec.Env["FARI_WIRE"] != "/workspace/wire" {
			t.Fatalf("expected in-workspace FARI_WIRE in Spec.Env without FariWireDir, got %+v", gotWSSpec)
		}
		resWSAbs, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
			Env: map[string]string{"FARI_WIRE": wsWireDir},
		})
		if err != nil || !resWSAbs.CacheHit || resWSAbs.CacheKey != resWSRel.CacheKey || runCalls != 1 {
			t.Fatalf("absolute in-workspace FARI_WIRE must hit same cache key: res=%+v err=%v calls=%d", resWSAbs, err, runCalls)
		}

		// 3. Valid immediate sibling FARI_WIRE (../fari/wire and abs sibWireDir) populates FariWireDir, excludes Spec.Env spoofing, and isolates cache keys per sibling.
		resSibRel, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
			Env: map[string]string{"FARI_WIRE": "../fari/wire"},
		})
		if err != nil || resSibRel.CacheHit || runCalls != 2 {
			t.Fatalf("sibling relative FARI_WIRE failed: res=%+v err=%v calls=%d", resSibRel, err, runCalls)
		}
		if resSibRel.CacheKey == resWSRel.CacheKey {
			t.Fatal("sibling FARI_WIRE cache key must differ from in-workspace FARI_WIRE")
		}
		mu.Lock()
		gotSibSpec := lastSpec.Clone()
		mu.Unlock()
		if gotSibSpec.FariWireDir != sibWireDir {
			t.Fatalf("expected FariWireDir=%q, got %q", sibWireDir, gotSibSpec.FariWireDir)
		}
		if _, has := gotSibSpec.Env["FARI_WIRE"]; has {
			t.Fatalf("Spec.Env must not duplicate FARI_WIRE when FariWireDir is set: %+v", gotSibSpec.Env)
		}
		resSibAbs, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
			Env: map[string]string{"FARI_WIRE": sibWireDir},
		})
		if err != nil || !resSibAbs.CacheHit || resSibAbs.CacheKey != resSibRel.CacheKey || runCalls != 2 {
			t.Fatalf("absolute sibling FARI_WIRE must hit same cache key: res=%+v err=%v calls=%d", resSibAbs, err, runCalls)
		}
		resSibAlt, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
			Env: map[string]string{"FARI_WIRE": "../fari-alt/wire"},
		})
		if err != nil || resSibAlt.CacheHit || resSibAlt.CacheKey == resSibRel.CacheKey || runCalls != 3 {
			t.Fatalf("different sibling FARI_WIRE must miss cache with distinct key: res=%+v err=%v calls=%d", resSibAlt, err, runCalls)
		}

		// 4. Non-zero exit with empty RunWithGrant stdout must surface bounded stderr diagnostic in failure receipt.
		mu.Lock()
		nextOut = ""
		nextErr = errors.New("lease worker service: exit status 1: \"lease worker: worker command exited with status 1: \\\"faric: unknown wire file\\\"\"")
		mu.Unlock()
		resFail, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./fail"},
			Env: map[string]string{"FARI_WIRE": "../fari/wire"},
		})
		if err != nil {
			t.Fatalf("TerminationFailed Linux command expected signed failure receipt, got err=%v", err)
		}
		if resFail.Receipt.ExitCode == 0 || !strings.Contains(resFail.Receipt.StdoutTail, "faric: unknown wire file") {
			t.Fatalf("expected non-zero receipt with non-empty stderr diagnostic tail, got %+v", resFail.Receipt)
		}

		// 5. Non-zero exit with BOTH stdout and stderr preserves both in failure receipt.
		mu.Lock()
		nextOut = "partial stdout line\n"
		nextErr = errors.New("lease worker service: exit status 1: \"lease worker: worker command exited with status 1: \\\"stderr detail\\\"\"")
		mu.Unlock()
		resFailBoth, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./failboth"},
			Env: map[string]string{"FARI_WIRE": "../fari/wire"},
		})
		if err != nil {
			t.Fatalf("TerminationFailed (both) expected signed failure receipt, got err=%v", err)
		}
		if resFailBoth.Receipt.ExitCode == 0 || !strings.Contains(resFailBoth.Receipt.StdoutTail, "partial stdout line") || !strings.Contains(resFailBoth.Receipt.StdoutTail, "stderr detail") {
			t.Fatalf("expected non-zero receipt with both stdout and stderr diagnostic, got %+v", resFailBoth.Receipt)
		}

		// 6. When AuthResolution grants WriteDirs=["out"], in-workspace FARI_WIRE overlapping
		// WriteDirs (equal, descendant, ancestor ".", or symlink into out) is rejected fail-closed
		// without executing RunWithGrant, while disjoint in-workspace "wire" succeeds.
		wsOutWire := filepath.Join(wsDir, "out", "wire")
		if err := os.MkdirAll(wsOutWire, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(wsOutWire, filepath.Join(wsDir, "link-to-out-wire")); err != nil {
			t.Fatal(err)
		}
		wdResolver := func(rCtx context.Context, req buildbroker.ManagedAuthorizeRequest) (brokeradapter.AuthResolution, error) {
			ar, rErr := resolver(rCtx, req)
			if rErr != nil {
				return ar, rErr
			}
			ar.WriteDirs = []string{"out"}
			return ar, nil
		}
		wdAdapter, err := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{
			Clock:           clk,
			AuthResolver:    wdResolver,
			Strategy:        brokeradapter.StrategyAuto,
			EnforcementMode: contract.EnforcementCgroupV2SystemdBwrap,
		})
		if err != nil {
			t.Fatalf("NewCoordinatorAdapter(wd): %v", err)
		}
		wdBroker, err := brokeradapter.NewManagedBroker(wdAdapter, buildbroker.Config{
			HomeDir: t.TempDir(), RunnerID: "runner-linux",
		})
		if err != nil {
			t.Fatalf("NewManagedBroker(wd): %v", err)
		}
		defer wdBroker.Close()
		mu.Lock()
		nextOut, nextErr = "ok-disjoint\n", nil
		callsBeforeWD := runCalls
		mu.Unlock()
		for _, overlapWire := range []string{"out", "out/wire", ".", "link-to-out-wire"} {
			if _, oErr := wdBroker.Run(ctx, buildbroker.RunRequest{
				WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
				Env: map[string]string{"FARI_WIRE": overlapWire},
			}); !errors.Is(oErr, contract.ErrInvalidGrant) {
				t.Fatalf("WriteDirs=[out] FARI_WIRE=%q expected ErrInvalidGrant, got %v", overlapWire, oErr)
			}
		}
		mu.Lock()
		callsAfterOverlap := runCalls
		mu.Unlock()
		if callsAfterOverlap != callsBeforeWD {
			t.Fatalf("overlapping FARI_WIRE with WriteDirs must not execute RunWithGrant: before=%d after=%d", callsBeforeWD, callsAfterOverlap)
		}
		resDisjoint, err := wdBroker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
			Env: map[string]string{"FARI_WIRE": "wire"},
		})
		if err != nil || resDisjoint.Receipt.ExitCode != 0 {
			t.Fatalf("WriteDirs=[out] disjoint FARI_WIRE=wire failed: res=%+v err=%v", resDisjoint, err)
		}
		if st, _ := coord.Status(ctx); st.HeldCount+st.StartingCount+st.RunningCount+st.DrainingCount+st.QuarantinedCount != 0 {
			t.Fatalf("leaked pool hold after WriteDirs overlap rejection: %+v", st)
		}
	})
}
