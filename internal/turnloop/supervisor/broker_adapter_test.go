package supervisor

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func brokerTestAuthority(runnerID, leaseID string, baseUTC time.Time) contract.CallerAuthority {
	return contract.CallerAuthority{
		PoolID:            "pool-local",
		PoolIncarnation:   "inc-01",
		RunnerID:          runnerID,
		OperatorPrincipal: "op-alice",
		RootSwarmID:       "swm-root-1",
		SwarmID:           "swm-1",
		AuthKind:          contract.AuthTaskLease,
		TaskID:            "task-build",
		LeaseID:           leaseID,
		LeaseGeneration:   1,
		ProtocolID:        "nexum/v3",
		WorkerID:          "worker-1",
		GrantDigest:       DigestDomainString("grant", leaseID),
	}
}

func brokerTestProfile() contract.ResourceProfile {
	return contract.ResourceProfile{
		ProfileID:       "build-go-std",
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassBuild,
		Vector: contract.ResourceVector{
			CPUMilli:  1000,
			MemoryMiB: 1024,
		},
		MaxRuntime: 2 * time.Minute,
	}
}

func setupBrokerTestHarness(t *testing.T, faults TestDoubleFaults) (*CoalescedBrokerAdapter, *inMemoryPoolOwner, *TestDoubleBackend, *contract.FakeClock, *MemoryBuildCache) {
	t.Helper()
	baseUTC := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	clk := contract.NewFakeClock(baseUTC, "boot-01")
	owner := newInMemoryPoolOwner(clk, "pool-local", contract.ResourceVector{
		CPUMilli:  4000,
		MemoryMiB: 4096,
	}, contract.EnforcementTestDouble)
	backend := NewTestDoubleBackend(faults)
	sup, err := NewSupervisor(Config{
		Owner:             owner,
		Backend:           backend,
		Clock:             clk,
		InitialOwnerEpoch: 1,
	})
	if err != nil {
		t.Fatalf("NewSupervisor: %v", err)
	}
	cache := NewMemoryBuildCache()
	adapter, err := NewCoalescedBrokerAdapter(BrokerAdapterConfig{
		Owner:      owner,
		Supervisor: sup,
		Clock:      clk,
		Cache:      cache,
	})
	if err != nil {
		t.Fatalf("NewCoalescedBrokerAdapter: %v", err)
	}
	return adapter, owner, backend, clk, cache
}

func TestBrokerAdapter_AuthFirstAndFailClosed(t *testing.T) {
	ctx := context.Background()
	adapter, owner, backend, clk, _ := setupBrokerTestHarness(t, TestDoubleFaults{})
	prof := brokerTestProfile()

	// Unauthenticated (empty AuthKind) fails closed before cache or admission.
	_, err := adapter.Run(ctx, BrokerRunRequest{
		Authority:           contract.CallerAuthority{PoolID: "pool-local", PoolIncarnation: "inc-01", RunnerID: "runner-a"},
		CacheKey:            "go-test-pkg-a",
		RecipeDigest:        DigestDomainString("recipe", "a"),
		InputSnapshotDigest: DigestDomainString("input", "a"),
		PermittedScope:      "/repo",
		Profile:             prof,
	})
	if !errors.Is(err, contract.ErrInvalidExecutionKey) {
		t.Fatalf("expected ErrInvalidExecutionKey for unauthenticated caller, got %v", err)
	}

	// Expired AuthBoundedLocalRun fails closed before admission.
	expiredLocal := contract.CallerAuthority{
		PoolID:            "pool-local",
		PoolIncarnation:   "inc-01",
		RunnerID:          "runner-a",
		OperatorPrincipal: "op-alice",
		RootSwarmID:       "local-root",
		AuthKind:          contract.AuthBoundedLocalRun,
		LocalRunID:        "run-expired",
		AuthorizedBy:      "op-alice",
		RunExpiresAt:      clk.NowUTC().Add(-time.Second),
		ScopeDigest:       DigestDomainString("scope", "/repo"),
	}
	_, err = adapter.Run(ctx, BrokerRunRequest{
		Authority:           expiredLocal,
		CacheKey:            "go-test-pkg-a",
		RecipeDigest:        DigestDomainString("recipe", "a"),
		InputSnapshotDigest: DigestDomainString("input", "a"),
		PermittedScope:      "/repo",
		Profile:             prof,
	})
	if !errors.Is(err, contract.ErrStaleAuthority) {
		t.Fatalf("expected ErrStaleAuthority for expired bounded_local_run, got %v", err)
	}
	if owner.submitCalls != 0 || backend.TotalExecCount() != 0 {
		t.Fatalf("unauthenticated/expired calls must never touch PoolOwner or Backend: submit=%d exec=%d", owner.submitCalls, backend.TotalExecCount())
	}
}

func TestBrokerAdapter_CacheHitZeroReservations(t *testing.T) {
	ctx := context.Background()
	adapter, owner, backend, clk, _ := setupBrokerTestHarness(t, TestDoubleFaults{})
	req := BrokerRunRequest{
		Authority:           brokerTestAuthority("runner-a", "lease-1", clk.NowUTC()),
		InvocationID:        "inv-1",
		Attempt:             1,
		CacheKey:            "cache-key-1",
		RecipeDigest:        DigestDomainString("recipe", "build-1"),
		InputSnapshotDigest: DigestDomainString("input", "tree-1"),
		PermittedScope:      "/repo",
		Profile:             brokerTestProfile(),
		Workload: WorkloadPayload{
			CustomRun: func(_ context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (ExecutionOutcome, error) {
				return ExecutionOutcome{ExitCode: 0, Output: "build-ok", ExecutionReceiptRef: "rcpt-build-1"}, nil
			},
		},
	}

	r1, err := adapter.Run(ctx, req)
	if err != nil || r1.FromCache || r1.Output != "build-ok" {
		t.Fatalf("first run failed: res=%+v err=%v", r1, err)
	}
	if owner.submitCalls != 1 || backend.TotalExecCount() != 1 {
		t.Fatalf("expected 1 submit + 1 exec on miss, got submit=%d exec=%d", owner.submitCalls, backend.TotalExecCount())
	}

	// Second call hits cache with ZERO reservations and ZERO launches!
	req2 := req
	req2.InvocationID = "inv-2"
	r2, err := adapter.Run(ctx, req2)
	if err != nil || !r2.FromCache || r2.Disposition != contract.ReasonCacheHit || r2.Output != "build-ok" {
		t.Fatalf("second run expected cache hit, got res=%+v err=%v", r2, err)
	}
	if owner.submitCalls != 1 || backend.TotalExecCount() != 1 {
		t.Fatalf("cache hit must cost ZERO reservations/launches: submit=%d exec=%d", owner.submitCalls, backend.TotalExecCount())
	}
	hits, _, admits := adapter.Stats()
	if hits != 1 || admits != 1 {
		t.Fatalf("unexpected stats hits=%d admits=%d", hits, admits)
	}
}

func TestBrokerAdapter_CoalescingFollowerCancelAndSponsorRevocation(t *testing.T) {
	ctx := context.Background()

	t.Run("coalesce_1_sponsor_3_followers_follower_cancel_detaches_only_follower", func(t *testing.T) {
		adapter, owner, backend, clk, _ := setupBrokerTestHarness(t, TestDoubleFaults{})
		started := make(chan struct{})
		release := make(chan struct{})

		makeReq := func(invID, leaseID string) BrokerRunRequest {
			return BrokerRunRequest{
				Authority:           brokerTestAuthority("runner-a", leaseID, clk.NowUTC()),
				InvocationID:        invID,
				Attempt:             1,
				CacheKey:            "shared-key",
				RecipeDigest:        DigestDomainString("recipe", "shared"),
				InputSnapshotDigest: DigestDomainString("input", "shared"),
				PermittedScope:      "/repo",
				Profile:             brokerTestProfile(),
				Workload: WorkloadPayload{
					CustomRun: func(runCtx context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (ExecutionOutcome, error) {
						close(started)
						select {
						case <-release:
							return ExecutionOutcome{ExitCode: 0, Output: "coalesced-output", ExecutionReceiptRef: "rcpt-shared"}, nil
						case <-runCtx.Done():
							return ExecutionOutcome{ExitCode: 1}, runCtx.Err()
						}
					},
				},
			}
		}

		var wg sync.WaitGroup
		var sponsorRes, f1Res, f2Res, f3Res BrokerRunResult
		var sponsorErr, f1Err, f2Err, f3Err error

		wg.Add(1)
		go func() {
			defer wg.Done()
			sponsorRes, sponsorErr = adapter.Run(ctx, makeReq("sponsor", "lease-sponsor"))
		}()

		<-started

		f1Ctx, cancelF1 := context.WithCancel(ctx)
		wg.Add(3)
		go func() {
			defer wg.Done()
			f1Res, f1Err = adapter.Run(f1Ctx, makeReq("follower-1", "lease-f1"))
		}()
		go func() {
			defer wg.Done()
			f2Res, f2Err = adapter.Run(ctx, makeReq("follower-2", "lease-f2"))
		}()
		go func() {
			defer wg.Done()
			f3Res, f3Err = adapter.Run(ctx, makeReq("follower-3", "lease-f3"))
		}()

		// Wait until all 3 followers have joined the single-flight.
		deadline := time.Now().Add(2 * time.Second)
		for {
			_, joins, _ := adapter.Stats()
			if joins == 3 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for 3 coalesced followers, got %d", joins)
			}
			time.Sleep(5 * time.Millisecond)
		}

		// Cancel follower #1 -> MUST detach ONLY follower #1 without stopping flight!
		cancelF1()
		time.Sleep(25 * time.Millisecond)
		close(release)
		wg.Wait()

		if !errors.Is(f1Err, context.Canceled) || !f1Res.Coalesced {
			t.Fatalf("follower-1 should detach with context.Canceled, got res=%+v err=%v", f1Res, f1Err)
		}
		if sponsorErr != nil || sponsorRes.Output != "coalesced-output" {
			t.Fatalf("sponsor should succeed despite follower cancel, got res=%+v err=%v", sponsorRes, sponsorErr)
		}
		for i, pair := range []struct {
			r BrokerRunResult
			e error
		}{{f2Res, f2Err}, {f3Res, f3Err}} {
			if pair.e != nil || !pair.r.Coalesced || pair.r.Disposition != contract.ReasonCoalescedFollower || pair.r.Output != "coalesced-output" {
				t.Fatalf("follower %d failed: res=%+v err=%v", i+2, pair.r, pair.e)
			}
		}
		// Exactly ONE reservation & ONE launch across 4 callers!
		if owner.submitCalls != 1 || backend.TotalExecCount() != 1 {
			t.Fatalf("expected 1 reservation + 1 launch across 4 coalesced callers, got submit=%d exec=%d", owner.submitCalls, backend.TotalExecCount())
		}
	})

	t.Run("sponsor_cancel_or_lease_revocation_stops_flight_and_followers_resubmit", func(t *testing.T) {
		for _, mode := range []string{"sponsor_ctx_cancel", "external_lease_revoke"} {
			t.Run(mode, func(t *testing.T) {
				adapter, owner, backend, clk, cache := setupBrokerTestHarness(t, TestDoubleFaults{})
				started := make(chan struct{})

				sponsorCtx, cancelSponsor := context.WithCancel(ctx)
				defer cancelSponsor()

				baseReq := func(invID, leaseID string, waitOnCancel bool) BrokerRunRequest {
					return BrokerRunRequest{
						Authority:           brokerTestAuthority("runner-a", leaseID, clk.NowUTC()),
						InvocationID:        invID,
						Attempt:             1,
						CacheKey:            "revocable-key",
						RecipeDigest:        DigestDomainString("recipe", "rev"),
						InputSnapshotDigest: DigestDomainString("input", "rev"),
						PermittedScope:      "/repo",
						Profile:             brokerTestProfile(),
						Workload: WorkloadPayload{
							CustomRun: func(runCtx context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (ExecutionOutcome, error) {
								if waitOnCancel {
									close(started)
									<-runCtx.Done()
									return ExecutionOutcome{ExitCode: 1}, runCtx.Err()
								}
								return ExecutionOutcome{ExitCode: 0, Output: "resubmitted-ok", ExecutionReceiptRef: "rcpt-resub"}, nil
							},
						},
					}
				}

				var wg sync.WaitGroup
				var sRes, fRes BrokerRunResult
				var sErr, fErr error

				wg.Add(1)
				go func() {
					defer wg.Done()
					sRes, sErr = adapter.Run(sponsorCtx, baseReq("sponsor", "lease-sponsor", true))
				}()

				<-started
				wg.Add(1)
				go func() {
					defer wg.Done()
					fRes, fErr = adapter.Run(ctx, baseReq("follower", "lease-follower", false))
				}()

				deadline := time.Now().Add(2 * time.Second)
				for {
					_, joins, _ := adapter.Stats()
					if joins == 1 {
						break
					}
					if time.Now().After(deadline) {
						t.Fatalf("timed out waiting for follower join")
					}
					time.Sleep(5 * time.Millisecond)
				}

				if mode == "sponsor_ctx_cancel" {
					cancelSponsor()
				} else {
					if n := adapter.RevokeSponsorLease("lease-sponsor"); n != 1 {
						t.Fatalf("expected 1 revoked flight, got %d", n)
					}
				}
				wg.Wait()

				if !errors.Is(sErr, ErrSponsorRevoked) || sRes.Disposition != contract.ReasonSponsorRevoked {
					t.Fatalf("expected sponsor ErrSponsorRevoked, got res=%+v err=%v", sRes, sErr)
				}
				if !errors.Is(fErr, ErrSponsorRevoked) || fRes.Disposition != contract.ReasonSponsorRevoked {
					t.Fatalf("expected follower ErrSponsorRevoked, got res=%+v err=%v", fRes, fErr)
				}
				// Cache MUST remain empty (no stale/revoked result published).
				cache.mu.RLock()
				cacheLen := len(cache.entries)
				cache.mu.RUnlock()
				if cacheLen != 0 {
					t.Fatalf("revoked flight must NOT populate cache (got %d entries)", cacheLen)
				}
				// Sponsor hold must be cleanly closed (0 leaked holds).
				status, _ := owner.Status(ctx)
				if status.HeldCount+status.StartingCount+status.RunningCount+status.DrainingCount+status.QuarantinedCount != 0 {
					t.Fatalf("leaked capacity after sponsor revocation: %+v", status)
				}

				// Follower independently resubmits under its OWN authority and succeeds!
				resubRes, resubErr := adapter.Run(ctx, baseReq("follower-resubmit", "lease-follower", false))
				if resubErr != nil || resubRes.Output != "resubmitted-ok" {
					t.Fatalf("follower resubmit under own authority failed: res=%+v err=%v", resubRes, resubErr)
				}
				if backend.TotalExecCount() != 2 {
					t.Fatalf("expected 2 total launches (1 aborted sponsor + 1 follower resubmit), got %d", backend.TotalExecCount())
				}
			})
		}
	})
}

func TestBrokerAdapter_NoCrossRunnerSharingInV1(t *testing.T) {
	ctx := context.Background()
	adapter, owner, backend, clk, _ := setupBrokerTestHarness(t, TestDoubleFaults{})

	makeRunnerReq := func(runnerID, output string) BrokerRunRequest {
		return BrokerRunRequest{
			Authority:           brokerTestAuthority(runnerID, "lease-"+runnerID, clk.NowUTC()),
			InvocationID:        "inv-" + runnerID,
			Attempt:             1,
			CacheKey:            "identical-cache-key",
			RecipeDigest:        DigestDomainString("recipe", "identical"),
			InputSnapshotDigest: DigestDomainString("input", "identical"),
			PermittedScope:      "/repo",
			Profile:             brokerTestProfile(),
			Workload: WorkloadPayload{
				CustomRun: func(_ context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (ExecutionOutcome, error) {
					return ExecutionOutcome{ExitCode: 0, Output: output, ExecutionReceiptRef: "rcpt-" + runnerID}, nil
				},
			},
		}
	}

	rA, err := adapter.Run(ctx, makeRunnerReq("runner-A", "out-A"))
	if err != nil || rA.FromCache || rA.Output != "out-A" {
		t.Fatalf("runner-A run failed: res=%+v err=%v", rA, err)
	}
	// runner-B MUST NOT receive runner-A's cached result in v1!
	rB, err := adapter.Run(ctx, makeRunnerReq("runner-B", "out-B"))
	if err != nil || rB.FromCache || rB.Output != "out-B" {
		t.Fatalf("runner-B must not share runner-A cache in v1: res=%+v err=%v", rB, err)
	}
	if owner.submitCalls != 2 || backend.TotalExecCount() != 2 {
		t.Fatalf("expected 2 separate admissions & launches across runners, got submit=%d exec=%d", owner.submitCalls, backend.TotalExecCount())
	}
}

func TestBrokerAdapter_ZeroDepHookAdapter(t *testing.T) {
	ctx := context.Background()
	adapter, owner, _, clk, _ := setupBrokerTestHarness(t, TestDoubleFaults{})
	ws := t.TempDir()

	hook := adapter.AdaptZeroDepBrokerRun(func(_ context.Context, _ ZeroDepBrokerRunRequest) (contract.CallerAuthority, contract.ResourceProfile, string, error) {
		return brokerTestAuthority("runner-hook", "lease-hook", clk.NowUTC()), brokerTestProfile(), ws, nil
	})

	req := ZeroDepBrokerRunRequest{
		CacheKey:            "zero-dep-key",
		WorkDir:             ws,
		Command:             []string{"/usr/bin/true"},
		Timeout:             30 * time.Second,
		InputSnapshotDigest: DigestDomainString("input", "snap-hook"),
		ProfileID:           "build-go-std",
	}

	res1, err := hook(ctx, req)
	if err != nil || res1.FromCache || res1.ExitCode != 0 {
		t.Fatalf("first zero-dep hook call failed: res=%+v err=%v", res1, err)
	}
	res2, err := hook(ctx, req)
	if err != nil || !res2.FromCache || res2.Disposition != string(contract.ReasonCacheHit) {
		t.Fatalf("second zero-dep hook call expected cache hit: res=%+v err=%v", res2, err)
	}
	if owner.submitCalls != 1 {
		t.Fatalf("expected 1 PoolOwner.Submit across miss + cache hit, got %d", owner.submitCalls)
	}
}

func TestBrokerAdapter_SubmitExistingNonSuccessNeverPoisonsCache(t *testing.T) {
	ctx := context.Background()

	t.Run("zero_dep_retry_after_failed_attempt_returns_error_and_never_caches", func(t *testing.T) {
		adapter, owner, _, clk, cache := setupBrokerTestHarness(t, TestDoubleFaults{ExitCode: 1})
		ws := t.TempDir()

		hook := adapter.AdaptZeroDepBrokerRun(func(_ context.Context, _ ZeroDepBrokerRunRequest) (contract.CallerAuthority, contract.ResourceProfile, string, error) {
			return brokerTestAuthority("runner-fail", "lease-fail", clk.NowUTC()), brokerTestProfile(), ws, nil
		})

		req := ZeroDepBrokerRunRequest{
			CacheKey:            "failing-zero-dep-key",
			WorkDir:             ws,
			Command:             []string{"/usr/bin/false"},
			Timeout:             30 * time.Second,
			InputSnapshotDigest: DigestDomainString("input", "snap-fail"),
			ProfileID:           "build-go-std",
		}

		// Run 1 fails with ExitCode=1 and does not populate cache.
		res1, err1 := hook(ctx, req)
		if err1 == nil || res1.ExitCode == 0 || res1.FromCache {
			t.Fatalf("run 1 expected non-zero failure, got res=%+v err=%v", res1, err1)
		}

		// Run 2 retries identical ZeroDepBrokerRunRequest -> owner.Submit returns SubmitExisting + Terminal(TerminationFailed).
		// Must STILL return ExitCode!=0 + non-nil error and MUST NOT poison cache!
		res2, err2 := hook(ctx, req)
		if err2 == nil || res2.ExitCode == 0 || res2.FromCache {
			t.Fatalf("retry of failed SubmitExisting must fail with ExitCode!=0, got res=%+v err=%v", res2, err2)
		}

		// Cache must remain completely empty so Run 3 never gets a false cached pass!
		cache.mu.RLock()
		cacheLen := len(cache.entries)
		cache.mu.RUnlock()
		if cacheLen != 0 {
			t.Fatalf("failed SubmitExisting replay poisoned BuildCache (%d entries)", cacheLen)
		}

		res3, err3 := hook(ctx, req)
		if err3 == nil || res3.ExitCode == 0 || res3.FromCache {
			t.Fatalf("run 3 expected failure without cache hit, got res=%+v err=%v", res3, err3)
		}
		if owner.submitCalls != 3 {
			t.Fatalf("expected 3 Submit calls (0 false cache hits), got %d", owner.submitCalls)
		}
	})

	t.Run("quarantined_and_timed_out_existing_terminals_return_error_and_never_cache", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			faults TestDoubleFaults
			want   error
		}{
			{
				name:   "quarantined",
				faults: TestDoubleFaults{EscapeCleanupProcs: 2},
				want:   contract.ErrScopeNotEmpty,
			},
			{
				name:   "failed",
				faults: TestDoubleFaults{ExitCode: 2},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				adapter, _, _, clk, cache := setupBrokerTestHarness(t, tc.faults)
				req := BrokerRunRequest{
					Authority:           brokerTestAuthority("runner-q", "lease-"+tc.name, clk.NowUTC()),
					InvocationID:        "inv-" + tc.name,
					Attempt:             1,
					CacheKey:            "key-" + tc.name,
					RecipeDigest:        DigestDomainString("recipe", tc.name),
					InputSnapshotDigest: DigestDomainString("input", tc.name),
					PermittedScope:      "/repo",
					Profile:             brokerTestProfile(),
				}

				// Run 1 commits non-success terminal receipt (quarantined or failed).
				r1, e1 := adapter.Run(ctx, req)
				if e1 == nil {
					t.Fatalf("run 1 expected error, got res=%+v", r1)
				}
				// Retry hits SubmitExisting with non-nil Terminal receipt.
				r2, e2 := adapter.Run(ctx, req)
				if e2 == nil || r2.ExitCode == 0 || r2.FromCache {
					t.Fatalf("retry expected non-zero error and no cache hit, got res=%+v err=%v", r2, e2)
				}
				if tc.want != nil && !errors.Is(e2, tc.want) {
					t.Fatalf("retry expected %v, got %v", tc.want, e2)
				}
				cache.mu.RLock()
				n := len(cache.entries)
				cache.mu.RUnlock()
				if n != 0 {
					t.Fatalf("non-success SubmitExisting poisoned cache (%d entries)", n)
				}
			})
		}
	})

	t.Run("succeeded_existing_terminal_replay_on_cold_cache_succeeds", func(t *testing.T) {
		adapter, _, _, clk, cache := setupBrokerTestHarness(t, TestDoubleFaults{})
		req := BrokerRunRequest{
			Authority:           brokerTestAuthority("runner-ok", "lease-ok", clk.NowUTC()),
			InvocationID:        "inv-ok",
			Attempt:             1,
			CacheKey:            "key-ok",
			RecipeDigest:        DigestDomainString("recipe", "ok"),
			InputSnapshotDigest: DigestDomainString("input", "ok"),
			PermittedScope:      "/repo",
			Profile:             brokerTestProfile(),
		}
		if r1, e1 := adapter.Run(ctx, req); e1 != nil || r1.ExitCode != 0 {
			t.Fatalf("run 1 failed: res=%+v err=%v", r1, e1)
		}
		// Simulate cold/evicted cache and replay same ExecutionKey -> SubmitExisting(ExecClosed, TerminationSucceeded).
		cache.mu.Lock()
		cache.entries = make(map[string]BuildCacheEntry)
		cache.mu.Unlock()

		r2, e2 := adapter.Run(ctx, req)
		if e2 != nil || r2.ExitCode != 0 || r2.TerminalReceipt == nil || r2.TerminalReceipt.TerminationReason != contract.TerminationSucceeded {
			t.Fatalf("succeeded SubmitExisting replay failed: res=%+v err=%v", r2, e2)
		}
	})
}
