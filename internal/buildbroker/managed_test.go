package buildbroker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestManagedFailClosedConfig(t *testing.T) {
	if _, err := NewBroker(Config{
		HomeDir:              t.TempDir(),
		RequireManagedLaunch: true,
	}); !errors.Is(err, ErrManagedLaunchRequired) {
		t.Fatalf("expected ErrManagedLaunchRequired, got %v", err)
	}
	if _, err := NewBroker(Config{
		HomeDir:            t.TempDir(),
		RequireManagedAuth: true,
	}); !errors.Is(err, ErrManagedAuthRequired) {
		t.Fatalf("expected ErrManagedAuthRequired, got %v", err)
	}
}

func TestManagedSeam_LeaderMissOnlyNoDoubleGatingNoFallback(t *testing.T) {
	wsDir := t.TempDir()
	tree := strings.Repeat("a", 64)

	t.Run("cache_hit_zero_launch_and_no_host_semaphore_double_gating", func(t *testing.T) {
		var launchCalls atomic.Int32
		var runnerCalls atomic.Int32
		var concurrentInFlight atomic.Int32
		var maxConcurrentSeen atomic.Int32
		bothEntered := make(chan struct{})
		release := make(chan struct{})

		b, err := NewBroker(Config{
			HomeDir:              t.TempDir(),
			MaxConcurrent:        1, // Would serialize to 1 if hostSemaphore were acquired!
			RequireManagedLaunch: true,
			RequireManagedAuth:   true,
			ManagedAuthorize: func(_ context.Context, req ManagedAuthorizeRequest) (string, error) {
				return "scope:" + req.CallerMeta["scope"], nil
			},
			ManagedLaunch: func(ctx context.Context, req ManagedLaunchRequest, run CommandRunner) (ExecOutput, error) {
				launchCalls.Add(1)
				cur := concurrentInFlight.Add(1)
				for {
					prev := maxConcurrentSeen.Load()
					if cur <= prev || maxConcurrentSeen.CompareAndSwap(prev, cur) {
						break
					}
				}
				if req.CallerMeta["hold"] == "1" {
					if cur >= 2 {
						select {
						case <-bothEntered:
						default:
							close(bothEntered)
						}
					}
					<-release
				}
				defer concurrentInFlight.Add(-1)
				return run(ctx, req.Spec)
			},
			Runner: func(_ context.Context, spec ExecSpec) (ExecOutput, error) {
				runnerCalls.Add(1)
				msg := "ok:" + strings.Join(spec.Argv, " ")
				sum := sha256.Sum256([]byte(msg))
				return ExecOutput{
					ExitCode:     0,
					StdoutSHA256: hex.EncodeToString(sum[:]),
					StdoutTail:   msg,
					StdoutBytes:  int64(len(msg)),
					DurationMs:   2,
				}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewBroker: %v", err)
		}
		defer b.Close()

		// Run two distinct keys concurrently with MaxConcurrent=1 -> both must enter
		// ManagedLaunch concurrently, proving internal hostSemaphore is bypassed!
		var wg sync.WaitGroup
		wg.Add(2)
		errs := make(chan error, 2)
		for _, pkg := range []string{"./pkg1", "./pkg2"} {
			pkg := pkg
			go func() {
				defer wg.Done()
				_, rErr := b.Run(context.Background(), RunRequest{
					WorkspaceDir: wsDir,
					TreeSHA256:   tree,
					Argv:         []string{"go", "test", pkg},
					RunClass:     RunClassPurePinned,
					CallerMeta:   map[string]string{"scope": "s1", "hold": "1"},
				})
				errs <- rErr
			}()
		}

		select {
		case <-bothEntered:
		case <-time.After(2 * time.Second):
			close(release)
			t.Fatalf("expected 2 concurrent ManagedLaunch calls with MaxConcurrent=1 (hostSemaphore should not double-gate)")
		}
		close(release)
		wg.Wait()
		close(errs)
		for e := range errs {
			if e != nil {
				t.Fatalf("concurrent managed run failed: %v", e)
			}
		}

		if maxConcurrentSeen.Load() < 2 {
			t.Fatalf("expected concurrency >=2 in ManagedLaunch, got %d", maxConcurrentSeen.Load())
		}
		st := b.Stats()
		if st.PeakConcurrent != 0 || st.InFlightSem != 0 {
			t.Fatalf("expected hostSemaphore unused in managed mode (peak=0, inFlight=0), got %+v", st)
		}
		if launchCalls.Load() != 2 || runnerCalls.Load() != 2 {
			t.Fatalf("expected 2 launches & 2 runs, got launch=%d runner=%d", launchCalls.Load(), runnerCalls.Load())
		}

		// Repeat ./pkg1 under same scope -> cache hit with ZERO ManagedLaunch calls!
		hitRes, err := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			TreeSHA256:   tree,
			Argv:         []string{"go", "test", "./pkg1"},
			RunClass:     RunClassPurePinned,
			CallerMeta:   map[string]string{"scope": "s1"},
		})
		if err != nil || !hitRes.CacheHit {
			t.Fatalf("expected cache hit on ./pkg1, got res=%+v err=%v", hitRes, err)
		}
		if launchCalls.Load() != 2 || runnerCalls.Load() != 2 {
			t.Fatalf("cache hit must not invoke ManagedLaunch/Runner: launch=%d runner=%d", launchCalls.Load(), runnerCalls.Load())
		}
		if err := VerifyExecutionReceipt(hitRes.Receipt, b.PublicKey()); err != nil {
			t.Fatalf("cached receipt failed verification: %v", err)
		}

		// Repeat ./pkg1 under DIFFERENT auth scope -> MUST miss cache (scope isolation)!
		missRes, err := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			TreeSHA256:   tree,
			Argv:         []string{"go", "test", "./pkg1"},
			RunClass:     RunClassPurePinned,
			CallerMeta:   map[string]string{"scope": "s2"},
		})
		if err != nil || missRes.CacheHit {
			t.Fatalf("different auth scope must not hit s1 cache: res=%+v err=%v", missRes, err)
		}
		if launchCalls.Load() != 3 || runnerCalls.Load() != 3 {
			t.Fatalf("expected 3rd launch for scope s2, got launch=%d runner=%d", launchCalls.Load(), runnerCalls.Load())
		}
	})

	t.Run("denial_never_falls_back_and_duplicate_run_rejected", func(t *testing.T) {
		denyErr := errors.New("pool admission denied")
		var runnerCalls atomic.Int32
		var duplicateMode atomic.Bool
		var authDeny atomic.Bool

		b, err := NewBroker(Config{
			HomeDir:              t.TempDir(),
			RequireManagedLaunch: true,
			RequireManagedAuth:   true,
			ManagedAuthorize: func(_ context.Context, _ ManagedAuthorizeRequest) (string, error) {
				if authDeny.Load() {
					return "", errors.New("unauthorized caller")
				}
				return "scope-fixed", nil
			},
			ManagedLaunch: func(ctx context.Context, req ManagedLaunchRequest, run CommandRunner) (ExecOutput, error) {
				if duplicateMode.Load() {
					if _, e1 := run(ctx, req.Spec); e1 != nil {
						return ExecOutput{}, e1
					}
					return run(ctx, req.Spec) // Duplicate call must fail closed!
				}
				return ExecOutput{}, denyErr
			},
			Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
				runnerCalls.Add(1)
				return ExecOutput{StdoutSHA256: strings.Repeat("b", 64)}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewBroker: %v", err)
		}
		defer b.Close()

		// ManagedLaunch denial must fail closed with 0 runner calls and 0 executions!
		if _, err := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			TreeSHA256:   tree,
			Argv:         []string{"go", "test", "./..."},
		}); !errors.Is(err, denyErr) {
			t.Fatalf("expected denyErr, got %v", err)
		}
		if runnerCalls.Load() != 0 || b.Stats().Executions != 0 || b.Stats().Cache.Entries != 0 {
			t.Fatalf("denial must not fall back or cache: runner=%d stats=%+v", runnerCalls.Load(), b.Stats())
		}

		// Duplicate run inside single ManagedLaunch must be rejected fail-closed.
		duplicateMode.Store(true)
		if _, err := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			TreeSHA256:   tree,
			Argv:         []string{"go", "test", "./..."},
		}); err == nil || !strings.Contains(err.Error(), "duplicate") {
			t.Fatalf("expected duplicate execution rejection, got %v", err)
		}
		if runnerCalls.Load() != 1 || b.Stats().Cache.Entries != 0 {
			t.Fatalf("duplicate run must execute once and cache nothing: runner=%d cache=%d", runnerCalls.Load(), b.Stats().Cache.Entries)
		}

		// ManagedAuthorize failure must reject BEFORE launch or cache.
		authDeny.Store(true)
		if _, err := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			TreeSHA256:   tree,
			Argv:         []string{"go", "test", "./..."},
		}); err == nil {
			t.Fatalf("expected auth error")
		}
	})
}

func TestManagedSeam_CoalescingFollowerDetachVsSponsorCancel(t *testing.T) {
	wsDir := t.TempDir()
	tree := strings.Repeat("c", 64)

	t.Run("follower_cancel_detaches_without_stopping_sponsor", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		var launches atomic.Int32

		b, err := NewBroker(Config{
			HomeDir:              t.TempDir(),
			RequireManagedLaunch: true,
			ManagedLaunch: func(ctx context.Context, req ManagedLaunchRequest, run CommandRunner) (ExecOutput, error) {
				launches.Add(1)
				close(started)
				select {
				case <-release:
					return run(ctx, req.Spec)
				case <-ctx.Done():
					return ExecOutput{}, ctx.Err()
				}
			},
			Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
				sum := sha256.Sum256([]byte("coalesced-ok"))
				return ExecOutput{ExitCode: 0, StdoutSHA256: hex.EncodeToString(sum[:]), StdoutTail: "coalesced-ok"}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewBroker: %v", err)
		}
		defer b.Close()

		var wg sync.WaitGroup
		var sRes, f2Res RunResult
		var sErr, f1Err, f2Err error

		wg.Add(1)
		go func() {
			defer wg.Done()
			sRes, sErr = b.Run(context.Background(), RunRequest{
				WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}, RunClass: RunClassPurePinned,
			})
		}()
		<-started

		f1Ctx, cancelF1 := context.WithCancel(context.Background())
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, f1Err = b.Run(f1Ctx, RunRequest{
				WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}, RunClass: RunClassPurePinned,
			})
		}()
		go func() {
			defer wg.Done()
			f2Res, f2Err = b.Run(context.Background(), RunRequest{
				WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}, RunClass: RunClassPurePinned,
			})
		}()

		for b.Stats().CoalescedHits < 2 {
			time.Sleep(time.Millisecond)
		}
		cancelF1()
		time.Sleep(20 * time.Millisecond)
		close(release)
		wg.Wait()

		if !errors.Is(f1Err, context.Canceled) {
			t.Fatalf("follower 1 expected context.Canceled, got %v", f1Err)
		}
		if sErr != nil || f2Err != nil || launches.Load() != 1 {
			t.Fatalf("sponsor/follower2 failed: sErr=%v f2Err=%v launches=%d", sErr, f2Err, launches.Load())
		}
		if !f2Res.Coalesced || sRes.Receipt.StdoutTail != "coalesced-ok" || f2Res.Receipt.StdoutTail != "coalesced-ok" {
			t.Fatalf("unexpected receipts: sponsor=%+v f2=%+v", sRes, f2Res)
		}
	})

	t.Run("sponsor_cancel_stops_managed_flight_and_follower_gets_sponsor_cancelled", func(t *testing.T) {
		started := make(chan struct{})
		flightCancelled := make(chan struct{})
		var launches atomic.Int32

		b, err := NewBroker(Config{
			HomeDir:              t.TempDir(),
			RequireManagedLaunch: true,
			ManagedLaunch: func(ctx context.Context, req ManagedLaunchRequest, run CommandRunner) (ExecOutput, error) {
				if launches.Add(1) == 1 {
					close(started)
					<-ctx.Done()
					close(flightCancelled)
					return ExecOutput{}, ctx.Err()
				}
				return run(ctx, req.Spec)
			},
			Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
				sum := sha256.Sum256([]byte("resubmitted"))
				return ExecOutput{ExitCode: 0, StdoutSHA256: hex.EncodeToString(sum[:]), StdoutTail: "resubmitted"}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewBroker: %v", err)
		}
		defer b.Close()

		sponsorCtx, cancelSponsor := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		var sErr, fErr error
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, sErr = b.Run(sponsorCtx, RunRequest{
				WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}, RunClass: RunClassPurePinned,
			})
		}()
		<-started

		wg.Add(1)
		go func() {
			defer wg.Done()
			_, fErr = b.Run(context.Background(), RunRequest{
				WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}, RunClass: RunClassPurePinned,
			})
		}()

		for b.Stats().CoalescedHits < 1 {
			time.Sleep(time.Millisecond)
		}
		cancelSponsor()
		<-flightCancelled
		wg.Wait()

		if !errors.Is(sErr, context.Canceled) {
			t.Fatalf("sponsor expected context.Canceled, got %v", sErr)
		}
		if !errors.Is(fErr, ErrSponsorCancelled) {
			t.Fatalf("follower expected ErrSponsorCancelled, got %v", fErr)
		}
		if b.Stats().Cache.Entries != 0 {
			t.Fatalf("cancelled sponsor must not populate cache: %+v", b.Stats().Cache)
		}

		// Follower resubmits cleanly under its own authority and succeeds!
		resub, err := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}, RunClass: RunClassPurePinned,
		})
		if err != nil || resub.Receipt.StdoutTail != "resubmitted" {
			t.Fatalf("resubmit failed: res=%+v err=%v", resub, err)
		}
	})

	t.Run("sponsor_cancel_vs_publish_visibility_boundary_consistent", func(t *testing.T) {
		// Race sponsor cancel directly against receipt publication across 32 iterations:
		// on EVERY iteration, either publish won consistently (valid cached receipt +
		// follower succeeded) OR cancel won consistently (follower got ErrSponsorCancelled
		// and cache stayed empty) — NEVER split-brain!
		for iter := 0; iter < 32; iter++ {
			readyToReturn := make(chan struct{})
			var readyOnce sync.Once
			var launches atomic.Int32
			b, err := NewBroker(Config{
				HomeDir:              t.TempDir(),
				RequireManagedLaunch: true,
				ManagedLaunch: func(ctx context.Context, req ManagedLaunchRequest, run CommandRunner) (ExecOutput, error) {
					launches.Add(1)
					out, rErr := run(ctx, req.Spec)
					readyOnce.Do(func() { close(readyToReturn) })
					return out, rErr
				},
				Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
					sum := sha256.Sum256([]byte("boundary-ok"))
					return ExecOutput{ExitCode: 0, StdoutSHA256: hex.EncodeToString(sum[:]), StdoutTail: "boundary-ok"}, nil
				},
			})
			if err != nil {
				t.Fatalf("iter %d NewBroker: %v", iter, err)
			}

			sponsorCtx, cancelSponsor := context.WithCancel(context.Background())
			var wg sync.WaitGroup
			var fRes RunResult
			var fErr error

			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = b.Run(sponsorCtx, RunRequest{
					WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}, RunClass: RunClassPurePinned,
				})
			}()
			<-readyToReturn

			// Race follower join + sponsor cancel right on the publication boundary.
			wg.Add(1)
			go func() {
				defer wg.Done()
				fRes, fErr = b.Run(context.Background(), RunRequest{
					WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}, RunClass: RunClassPurePinned,
				})
			}()
			cancelSponsor()
			wg.Wait()

			cached := b.Stats().Cache.Entries
			if errors.Is(fErr, ErrSponsorCancelled) {
				if cached != 0 {
					t.Fatalf("iter %d split-brain: follower got ErrSponsorCancelled while cache has %d entries", iter, cached)
				}
			} else if fErr == nil {
				if fRes.Receipt.StdoutTail != "boundary-ok" || VerifyExecutionReceipt(fRes.Receipt, b.PublicKey()) != nil {
					t.Fatalf("iter %d invalid receipt on success: %+v", iter, fRes)
				}
				if cached != 1 {
					t.Fatalf("iter %d expected 1 cached receipt on success, got %d", iter, cached)
				}
			} else {
				t.Fatalf("iter %d unexpected follower error: %v", iter, fErr)
			}
			_ = b.Close()
		}
	})

	t.Run("single_caller_0_followers_sponsor_cancel_waits_for_cleanup_and_serializes_retry", func(t *testing.T) {
		started := make(chan struct{})
		cleanupEntered := make(chan struct{})
		releaseCleanup := make(chan struct{})
		var cleanupFinished atomic.Bool
		var launches atomic.Int32
		var inFlight atomic.Int32
		var maxInFlight atomic.Int32

		b, err := NewBroker(Config{
			HomeDir:              t.TempDir(),
			RequireManagedLaunch: true,
			ManagedLaunch: func(ctx context.Context, req ManagedLaunchRequest, run CommandRunner) (ExecOutput, error) {
				n := launches.Add(1)
				cur := inFlight.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				defer inFlight.Add(-1)

				if n == 1 {
					close(started)
					<-ctx.Done()
					close(cleanupEntered)
					<-releaseCleanup
					cleanupFinished.Store(true)
					return ExecOutput{}, ctx.Err()
				}
				if !cleanupFinished.Load() {
					t.Errorf("launch 2 started before cancelled sponsor cleanup finished")
				}
				return run(ctx, req.Spec)
			},
			Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
				sum := sha256.Sum256([]byte("serialized-retry-ok"))
				return ExecOutput{ExitCode: 0, StdoutSHA256: hex.EncodeToString(sum[:]), StdoutTail: "serialized-retry-ok"}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewBroker: %v", err)
		}
		defer b.Close()

		// 1. Single caller (0 followers!) cancels -> must NOT return until cleanupFinished == true!
		sponsorCtx, cancelSponsor := context.WithCancel(context.Background())
		sDone := make(chan error, 1)
		go func() {
			_, sErr := b.Run(sponsorCtx, RunRequest{
				WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}, RunClass: RunClassPurePinned,
			})
			// Immediately inspect cleanupFinished right at Run return (0 sleep)!
			if !cleanupFinished.Load() {
				t.Errorf("Broker.Run returned prematurely before ManagedLaunch cleanup completed")
			}
			sDone <- sErr
		}()
		<-started
		cancelSponsor()
		<-cleanupEntered

		// 2. While sponsor 1 is STILL draining/cleaning up, launch an overlapping same-key retry:
		// it MUST serialize behind cleanup rather than launching concurrently!
		retryDone := make(chan RunResult, 1)
		retryErrCh := make(chan error, 1)
		go func() {
			res, rErr := b.Run(context.Background(), RunRequest{
				WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}, RunClass: RunClassPurePinned,
			})
			retryErrCh <- rErr
			retryDone <- res
		}()

		// Confirm launch 2 has not started while cleanup is held open.
		time.Sleep(35 * time.Millisecond)
		if got := launches.Load(); got != 1 {
			close(releaseCleanup)
			t.Fatalf("same-key retry overlapped unfinished sponsor cleanup: launches=%d", got)
		}
		select {
		case sErr := <-sDone:
			close(releaseCleanup)
			t.Fatalf("sponsor Run returned prematurely before releaseCleanup: %v", sErr)
		default:
		}

		// Release cleanup -> sponsor returns context.Canceled cleanly, then retry proceeds serially!
		close(releaseCleanup)
		sErr := <-sDone
		if !errors.Is(sErr, context.Canceled) {
			t.Fatalf("expected context.Canceled on sponsor, got %v", sErr)
		}
		retryErr := <-retryErrCh
		retryRes := <-retryDone
		if retryErr != nil || retryRes.Receipt.StdoutTail != "serialized-retry-ok" {
			t.Fatalf("serialized retry failed: res=%+v err=%v", retryRes, retryErr)
		}
		if maxInFlight.Load() != 1 || launches.Load() != 2 {
			t.Fatalf("expected strict serialization (maxInFlight=1, launches=2), got max=%d launches=%d", maxInFlight.Load(), launches.Load())
		}
	})

	t.Run("managed_env_subset_rejects_before_cache_and_binds_effective_env_key", func(t *testing.T) {
		sanitized := map[string]string{"HOME": "/tmp", "LANG": "C", "PATH": "/usr/bin:/bin", "TMPDIR": "/tmp"}
		var cacheGetEnvCount atomic.Int32
		var launches atomic.Int32

		b, err := NewBroker(Config{
			HomeDir:              t.TempDir(),
			RequireManagedLaunch: true,
			ManagedEnvSubset: func(_ context.Context, req ManagedAuthorizeRequest) (map[string]string, error) {
				cacheGetEnvCount.Add(1)
				if _, has := req.CallerEnv["CGO_ENABLED"]; has {
					return nil, ErrUnsupportedManagedEnv
				}
				return sanitized, nil
			},
			ManagedLaunch: func(ctx context.Context, req ManagedLaunchRequest, run CommandRunner) (ExecOutput, error) {
				launches.Add(1)
				out, rErr := run(ctx, req.Spec)
				if rErr == nil {
					out.EffectiveEnvSubset = sanitized
				}
				return out, rErr
			},
			Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
				sum := sha256.Sum256([]byte("sanitized-env-ok"))
				return ExecOutput{ExitCode: 0, StdoutSHA256: hex.EncodeToString(sum[:]), StdoutTail: "sanitized-env-ok"}, nil
			},
		})
		if err != nil {
			t.Fatalf("NewBroker: %v", err)
		}
		defer b.Close()

		// Unsupported caller env rejected BEFORE cache lookup or launch.
		if _, err := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."},
			Env: map[string]string{"CGO_ENABLED": "0"},
		}); !errors.Is(err, ErrUnsupportedManagedEnv) {
			t.Fatalf("expected ErrUnsupportedManagedEnv, got %v", err)
		}
		if launches.Load() != 0 {
			t.Fatalf("rejected env should never enter ManagedLaunch, got %d", launches.Load())
		}

		// Clean request uses sanitized EnvSubset for both CacheKey and Receipt.
		res, err := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./..."}, RunClass: RunClassPurePinned,
		})
		if err != nil {
			t.Fatalf("clean run failed: %v", err)
		}
		wantKey := ComputeCacheKey(res.Receipt.TreeSHA256, res.Receipt.PkgClosureHash, res.Receipt.CommandArgv, sanitized)
		if res.CacheKey != wantKey || res.Receipt.CacheKey != wantKey {
			t.Fatalf("cache key mismatch: got res=%s receipt=%s, want=%s", res.CacheKey, res.Receipt.CacheKey, wantKey)
		}
		if cacheGetEnvCount.Load() != 2 || launches.Load() != 1 {
			t.Fatalf("unexpected counts: env=%d launches=%d", cacheGetEnvCount.Load(), launches.Load())
		}
	})
}

func TestLegacyGatePauseDrainResume(t *testing.T) {
	wsDir := t.TempDir()
	tree := strings.Repeat("d", 64)
	started := make(chan struct{})
	release := make(chan struct{})

	b, err := NewBroker(Config{
		HomeDir: t.TempDir(),
		Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
			select {
			case <-started:
			default:
				close(started)
			}
			<-release
			return ExecOutput{StdoutSHA256: strings.Repeat("e", 64)}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	defer b.Close()

	run1Done := make(chan error, 1)
	go func() {
		_, e := b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./a"},
		})
		run1Done <- e
	}()
	<-started

	b.PauseLegacyStarts()

	// New legacy start must fail closed immediately with ErrLegacyGatePaused.
	if _, err := b.Run(context.Background(), RunRequest{
		WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./b"},
	}); !errors.Is(err, ErrLegacyGatePaused) {
		t.Fatalf("expected ErrLegacyGatePaused while paused, got %v", err)
	}

	// WaitLegacyDrained waits until run1 finishes.
	drainDone := make(chan error, 1)
	go func() {
		drainDone <- b.WaitLegacyDrained(context.Background())
	}()
	select {
	case err := <-drainDone:
		t.Fatalf("WaitLegacyDrained returned prematurely while run1 active: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	close(release)
	if err := <-run1Done; err != nil {
		t.Fatalf("run1 failed: %v", err)
	}
	if err := <-drainDone; err != nil {
		t.Fatalf("WaitLegacyDrained failed: %v", err)
	}

	// Resuming legacy starts allows ./b cleanly.
	b.ResumeLegacyStarts()
	if _, err := b.Run(context.Background(), RunRequest{
		WorkspaceDir: wsDir, TreeSHA256: tree, Argv: []string{"go", "test", "./b"},
	}); err != nil {
		t.Fatalf("post-resume run failed: %v", err)
	}
}
