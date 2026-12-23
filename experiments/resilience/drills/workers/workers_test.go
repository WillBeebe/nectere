package workers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/bridge"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/modeldir"
)

// TestWorkerDrillHelperProcess is the GO_WANT_*-guarded entrypoint executed inside
// isolated ephemeral child subprocesses spawned via exec.CommandContext(ctx, os.Executable(), ...).
func TestWorkerDrillHelperProcess(t *testing.T) {
	if os.Getenv(DefaultHelperEnvVar) != "1" {
		return
	}
	if err := RunHelperProcess(); err != nil {
		fmt.Fprintf(os.Stderr, "worker drill helper error: %v\n", err)
		os.Exit(1)
	}
	// Exit directly so go test never writes "PASS\n" onto the wire stdout pipe.
	os.Exit(0)
}

func testBaseTime() time.Time {
	return time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
}

func testQuery() memread.Query {
	return memread.Query{
		Question: "quorum",
		Rooms:    []string{"alpha"},
		Limit:    2,
	}
}

func assertPIDReaped(t *testing.T, pids []int) {
	t.Helper()
	for _, pid := range pids {
		if pid <= 0 {
			continue
		}
		statPath := filepath.Join("/proc", strconv.Itoa(pid), "stat")
		data, err := os.ReadFile(statPath)
		if err != nil {
			// Process no longer exists in /proc => cleanly reaped.
			continue
		}
		// If /proc/<pid>/stat still exists briefly on another platform/namespace,
		// fail if it is a zombie ('Z').
		fields := strings.Fields(string(data))
		if len(fields) >= 3 && fields[2] == "Z" {
			t.Fatalf("spawned child pid %d left in zombie (Z) state: %s", pid, strings.TrimSpace(string(data)))
		}
	}
}

func TestSpawnSafetyInvariants(t *testing.T) {
	badHelpers := []HelperConfig{
		{EnvGuard: "UNSAFE_GUARD"},
		{EnvGuard: "GO_WANT_BAD=1"},
		{TestName: "NotATestPrefix"},
		{TestName: "TestBad;Cmd"},
		{TransportMode: TransportMode("unix")},
	}
	for i, cfg := range badHelpers {
		if err := cfg.Validate(); err == nil {
			t.Fatalf("case %d (%+v): expected validation error, got nil", i, cfg)
		}
	}
	if err := (HelperConfig{EnvGuard: "GO_WANT_CUSTOM", TestName: "TestWorkerDrillHelperProcess"}).Validate(); err != nil {
		t.Fatalf("valid custom GO_WANT_* helper config failed: %v", err)
	}
	if _, err := NewDrillSupervisor(SupervisorConfig{
		Helper: HelperConfig{EnvGuard: "MISSING_PREFIX"},
	}); !errors.Is(err, ErrUnsafeSpawn) {
		t.Fatalf("expected ErrUnsafeSpawn, got %v", err)
	}
	if _, err := NewDrillSupervisor(SupervisorConfig{
		Budget: BudgetBounds{MaxAttempts: -1},
	}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig on negative budget, got %v", err)
	}
	if err := RunHelperProcess(); !errors.Is(err, ErrUnsafeSpawn) {
		t.Fatalf("expected ErrUnsafeSpawn when calling RunHelperProcess without GO_WANT_* guard, got %v", err)
	}

	fc := NewFakeClock(testBaseTime())
	tm1 := fc.NewTimer(10 * time.Millisecond)
	tm2 := fc.NewTimer(25 * time.Millisecond)
	if fc.PendingTimers() != 2 {
		t.Fatalf("PendingTimers = %d, want 2", fc.PendingTimers())
	}
	if !tm2.Stop() || tm2.Stop() {
		t.Fatalf("expected first Stop true and second Stop false")
	}
	fc.Advance(10 * time.Millisecond)
	select {
	case got := <-tm1.C():
		if !got.Equal(testBaseTime().Add(10 * time.Millisecond)) {
			t.Fatalf("unexpected timer fire time %v", got)
		}
	default:
		t.Fatal("expected tm1 to fire at +10ms")
	}
}

func TestHealthyBaselineStdioAndLoopback(t *testing.T) {
	for _, mode := range []TransportMode{TransportStdio, TransportLoopback} {
		t.Run(string(mode), func(t *testing.T) {
			fc := NewFakeClock(testBaseTime())
			sup, err := NewDrillSupervisor(SupervisorConfig{
				Clock:  fc,
				Helper: HelperConfig{TransportMode: mode},
				Budget: BudgetBounds{
					MaxAttempts:    4,
					AttemptTimeout: 5 * time.Second,
					MaxTokens:      1000,
				},
			})
			if err != nil {
				t.Fatalf("NewDrillSupervisor: %v", err)
			}
			defer func() { _ = sup.Close() }()

			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			res := sup.ExecuteAttempt(ctx, AttemptRequest{
				Query:        testQuery(),
				Fault:        WorkerFaultSpec{Mode: FaultNone},
				CommitWinner: true,
			})
			if res.Err != nil {
				t.Fatalf("healthy %s ExecuteAttempt failed: %v", mode, res.Err)
			}
			if res.Response == nil || len(res.Response.Result.Hits) == 0 {
				t.Fatalf("expected non-empty verified RecallResponse hits, got %+v", res.Response)
			}
			if res.Response.ModelReply == nil || res.Response.ModelReply.ModelID != defaultModelID || res.Response.ModelReply.CardDigest != defaultCardDigest {
				t.Fatalf("unexpected model reply pinning: %+v", res.Response.ModelReply)
			}
			if res.Record.Outcome != OutcomeSucceeded || res.Record.FailureMode != FailureNone {
				t.Fatalf("unexpected record status: %+v", res.Record)
			}
			if !res.Record.Reaped || res.Record.ExitCode != 0 || res.Record.ChildPID <= 0 {
				t.Fatalf("expected cleanly reaped child pid, got %+v", res.Record)
			}
			if len(res.HostAuditEvents) < 2 {
				t.Fatalf("expected bridge Host audit events (recall + finished), got %d", len(res.HostAuditEvents))
			}
			if err := sup.Registry().VerifyZeroZombies(); err != nil {
				t.Fatalf("VerifyZeroZombies: %v", err)
			}
			assertPIDReaped(t, sup.Registry().Stats().PIDs)
		})
	}
}

func TestDrill1_EphemeralHardCrash(t *testing.T) {
	cases := []struct {
		name         string
		fault        WorkerFaultSpec
		wantMode     FailureMode
		wantSignal   string
		wantExitCode int
	}{
		{
			name:       "sigkill_on_query",
			fault:      WorkerFaultSpec{Mode: FaultCrashSIGKILL, Stage: StageOnQuery},
			wantMode:   FailureCrashSIGKILL,
			wantSignal: "killed",
		},
		{
			name:       "sigkill_startup",
			fault:      WorkerFaultSpec{Mode: FaultCrashSIGKILL, Stage: StageStartup},
			wantMode:   FailureCrashSIGKILL,
			wantSignal: "killed",
		},
		{
			name:         "nonzero_exit_on_query",
			fault:        WorkerFaultSpec{Mode: FaultCrashNonZeroExit, Stage: StageOnQuery, ExitCode: 42},
			wantMode:     FailureCrashNonZeroExit,
			wantExitCode: 42,
		},
		{
			name:         "nonzero_exit_startup",
			fault:        WorkerFaultSpec{Mode: FaultCrashNonZeroExit, Stage: StageStartup, ExitCode: 17},
			wantMode:     FailureCrashNonZeroExit,
			wantExitCode: 17,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fc := NewFakeClock(testBaseTime())
			sup, err := NewDrillSupervisor(SupervisorConfig{
				Clock:  fc,
				Budget: BudgetBounds{AttemptTimeout: 5 * time.Second},
			})
			if err != nil {
				t.Fatalf("NewDrillSupervisor: %v", err)
			}
			defer func() { _ = sup.Close() }()

			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			res := sup.ExecuteAttempt(ctx, AttemptRequest{
				Query: testQuery(),
				Fault: tc.fault,
			})
			if !errors.Is(res.Err, ErrWorkerCrash) {
				t.Fatalf("expected ErrWorkerCrash, got %v", res.Err)
			}
			if res.Response != nil {
				t.Fatalf("crashed worker must not yield Response")
			}
			if res.Record.Outcome != OutcomeFailed || res.Record.FailureMode != tc.wantMode {
				t.Fatalf("record got outcome=%s mode=%s, want failed/%s", res.Record.Outcome, res.Record.FailureMode, tc.wantMode)
			}
			if !res.Record.Reaped || res.Record.ChildPID <= 0 {
				t.Fatalf("expected reaped child with valid PID, got %+v", res.Record)
			}
			if tc.wantSignal != "" && res.Record.Signal != tc.wantSignal {
				t.Fatalf("signal = %q, want %q", res.Record.Signal, tc.wantSignal)
			}
			if tc.wantExitCode != 0 && res.Record.ExitCode != tc.wantExitCode {
				t.Fatalf("exit_code = %d, want %d", res.Record.ExitCode, tc.wantExitCode)
			}
			if err := sup.Registry().VerifyZeroZombies(); err != nil {
				t.Fatalf("VerifyZeroZombies: %v", err)
			}
			assertPIDReaped(t, sup.Registry().Stats().PIDs)
		})
	}
}

func TestDrill2_SilentHangBoundedAbortAndCleanup(t *testing.T) {
	for _, stage := range []FaultStage{StageOnQuery, StageStartup} {
		t.Run("fake_clock_"+string(stage), func(t *testing.T) {
			fc := NewFakeClock(testBaseTime())
			spawnedCh := make(chan struct{}, 1)
			inFlightCh := make(chan struct{}, 1)
			sup, err := NewDrillSupervisor(SupervisorConfig{
				Clock:  fc,
				Budget: BudgetBounds{AttemptTimeout: 50 * time.Millisecond},
				OnEvent: func(ev SupervisorEvent) {
					switch ev.Kind {
					case EventChildSpawned:
						select {
						case spawnedCh <- struct{}{}:
						default:
						}
					case EventAttemptInFlight:
						select {
						case inFlightCh <- struct{}{}:
						default:
						}
					}
				},
			})
			if err != nil {
				t.Fatalf("NewDrillSupervisor: %v", err)
			}
			defer func() { _ = sup.Close() }()

			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			resCh := make(chan AttemptResult, 1)
			go func() {
				resCh <- sup.ExecuteAttempt(ctx, AttemptRequest{
					Query: testQuery(),
					Fault: WorkerFaultSpec{Mode: FaultSilentHang, Stage: stage},
				})
			}()

			if stage == StageOnQuery {
				select {
				case <-inFlightCh:
				case <-ctx.Done():
					t.Fatalf("timed out waiting for EventAttemptInFlight: %v", ctx.Err())
				}
			} else {
				select {
				case <-spawnedCh:
				case <-ctx.Done():
					t.Fatalf("timed out waiting for EventChildSpawned: %v", ctx.Err())
				}
			}
			if err := fc.WaitTimers(ctx, 1); err != nil {
				t.Fatalf("WaitTimers: %v", err)
			}
			fc.Advance(50 * time.Millisecond)

			res := <-resCh
			if !errors.Is(res.Err, ErrAttemptTimeout) {
				t.Fatalf("expected ErrAttemptTimeout, got %v", res.Err)
			}
			if res.Record.Outcome != OutcomeAborted || res.Record.FailureMode != FailureTimeoutHang {
				t.Fatalf("unexpected hang record: %+v", res.Record)
			}
			if res.Record.Latency != 50*time.Millisecond || !res.Record.WithinBudget {
				t.Fatalf("expected deterministic 50ms latency within budget, got latency=%s within=%v", res.Record.Latency, res.Record.WithinBudget)
			}
			if !res.Record.Reaped || res.Record.Signal != "killed" {
				t.Fatalf("expected child killed and reaped, got reaped=%v signal=%q", res.Record.Reaped, res.Record.Signal)
			}
			if err := sup.Registry().VerifyZeroZombies(); err != nil {
				t.Fatalf("VerifyZeroZombies: %v", err)
			}
			assertPIDReaped(t, sup.Registry().Stats().PIDs)
		})
	}

	t.Run("real_clock_bounded_abort", func(t *testing.T) {
		sup, err := NewDrillSupervisor(SupervisorConfig{
			Clock: RealClock{},
			Budget: BudgetBounds{
				AttemptTimeout: 80 * time.Millisecond,
				MaxAbortSlack:  2 * time.Second,
			},
		})
		if err != nil {
			t.Fatalf("NewDrillSupervisor: %v", err)
		}
		defer func() { _ = sup.Close() }()

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		wallStart := time.Now()
		res := sup.ExecuteAttempt(ctx, AttemptRequest{
			Query: testQuery(),
			Fault: WorkerFaultSpec{Mode: FaultSilentHang, Stage: StageOnQuery},
		})
		wallElapsed := time.Since(wallStart)

		if !errors.Is(res.Err, ErrAttemptTimeout) {
			t.Fatalf("expected ErrAttemptTimeout, got %v", res.Err)
		}
		if wallElapsed > 3*time.Second {
			t.Fatalf("real clock hang abort took too long: %s", wallElapsed)
		}
		if !res.Record.Reaped || res.Record.Signal != "killed" {
			t.Fatalf("expected killed & reaped child, got %+v", res.Record)
		}
		if err := sup.Registry().VerifyZeroZombies(); err != nil {
			t.Fatalf("VerifyZeroZombies: %v", err)
		}
		assertPIDReaped(t, sup.Registry().Stats().PIDs)
	})
}

func TestDrill3_CrashDuringReplyPartialFrameRejection(t *testing.T) {
	cases := []struct {
		name      string
		transport TransportMode
		fault     WorkerFaultSpec
	}{
		{
			name:      "stdio_partial_frame_header",
			transport: TransportStdio,
			fault:     WorkerFaultSpec{Mode: FaultPartialFrameHeader, ExitCode: 2},
		},
		{
			name:      "loopback_partial_frame_header",
			transport: TransportLoopback,
			fault:     WorkerFaultSpec{Mode: FaultPartialFrameHeader, ExitCode: 2},
		},
		{
			name:      "stdio_partial_signed_envelope",
			transport: TransportStdio,
			fault:     WorkerFaultSpec{Mode: FaultPartialEnvelope, ExitCode: 2},
		},
		{
			name:      "stdio_partial_multipart_continuation",
			transport: TransportStdio,
			fault:     WorkerFaultSpec{Mode: FaultPartialMultipart, ExitCode: 3},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fc := NewFakeClock(testBaseTime())
			sup, err := NewDrillSupervisor(SupervisorConfig{
				Clock:  fc,
				Helper: HelperConfig{TransportMode: tc.transport},
				Budget: BudgetBounds{AttemptTimeout: 5 * time.Second},
			})
			if err != nil {
				t.Fatalf("NewDrillSupervisor: %v", err)
			}
			defer func() { _ = sup.Close() }()

			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()

			res := sup.ExecuteAttempt(ctx, AttemptRequest{
				Query: testQuery(),
				Fault: tc.fault,
			})
			if !errors.Is(res.Err, ErrPartialReply) {
				t.Fatalf("expected ErrPartialReply, got %v", res.Err)
			}
			if res.Response != nil {
				t.Fatalf("partial reply must never produce Response")
			}
			if res.Record.Outcome != OutcomeFailed || res.Record.FailureMode != FailurePartialReply {
				t.Fatalf("unexpected record for partial reply: %+v", res.Record)
			}
			if !res.Record.Reaped || res.Record.ChildPID <= 0 {
				t.Fatalf("expected reaped child, got %+v", res.Record)
			}
			if err := sup.Registry().VerifyZeroZombies(); err != nil {
				t.Fatalf("VerifyZeroZombies: %v", err)
			}
			assertPIDReaped(t, sup.Registry().Stats().PIDs)
		})
	}
}

func TestDrill4_SlowSurvivorFencedByFasterSuccessor(t *testing.T) {
	t.Run("hedged_slow_survivor_fenced_before_ack", func(t *testing.T) {
		fc := NewFakeClock(testBaseTime())

		var child1Mu sync.Mutex
		var child1 *ManagedChild
		inFlightGen1 := make(chan struct{}, 1)
		winnerGen2 := make(chan struct{}, 1)
		survivorFenced := make(chan struct{}, 1)

		sup, err := NewDrillSupervisor(SupervisorConfig{
			Clock:  fc,
			Budget: BudgetBounds{AttemptTimeout: 5 * time.Second, MaxAttempts: 4},
			OnChildSpawned: func(gen uint64, ch *ManagedChild) {
				if gen == 1 {
					child1Mu.Lock()
					child1 = ch
					child1Mu.Unlock()
				}
			},
			OnEvent: func(ev SupervisorEvent) {
				switch ev.Kind {
				case EventAttemptInFlight:
					if ev.Generation == 1 {
						select {
						case inFlightGen1 <- struct{}{}:
						default:
						}
					}
				case EventWinnerCommitted:
					if ev.Generation == 2 {
						select {
						case winnerGen2 <- struct{}{}:
						default:
						}
					}
				case EventSurvivorFenced:
					if ev.Generation == 1 {
						select {
						case survivorFenced <- struct{}{}:
						default:
						}
					}
				}
			},
		})
		if err != nil {
			t.Fatalf("NewDrillSupervisor: %v", err)
		}
		defer func() { _ = sup.Close() }()

		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		outCh := make(chan FailoverResult, 1)
		go func() {
			outCh <- sup.ExecuteWithFailover(ctx, FailoverPlan{
				Query: testQuery(),
				Attempts: []WorkerFaultSpec{
					{Mode: FaultSlowSurvivor, HasBarrierFD: true},
					{Mode: FaultNone},
				},
				HedgeAfter:       50 * time.Millisecond,
				AttemptTimeout:   5 * time.Second,
				WaitForSurvivors: true,
			})
		}()

		// Wait until Gen 1 child is genuinely in flight on OpQuery and timers are armed.
		select {
		case <-inFlightGen1:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for Gen 1 in flight: %v", ctx.Err())
		}
		if err := fc.WaitTimers(ctx, 2); err != nil {
			t.Fatalf("WaitTimers(2): %v", err)
		}

		// Trigger HedgeAfter=50ms while leaving Gen 1 alive and waiting on barrier FD 3.
		fc.Advance(50 * time.Millisecond)

		// Faster successor Gen 2 completes and commits while Gen 1 is still alive.
		select {
		case <-winnerGen2:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for Gen 2 winner: %v", ctx.Err())
		}

		child1Mu.Lock()
		c1 := child1
		child1Mu.Unlock()
		if c1 == nil || c1.Reaped() {
			t.Fatalf("expected Gen 1 slow survivor to still be alive before barrier release")
		}

		// Release Gen 1 so it sends its genuine late signed OpReply for Generation 1.
		c1.ReleaseBarrier()

		select {
		case <-survivorFenced:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for Gen 1 survivor fence event: %v", ctx.Err())
		}

		out := <-outCh
		if out.Err != nil {
			t.Fatalf("ExecuteWithFailover failed: %v", out.Err)
		}
		if out.Winner == nil || out.Winner.Record.Generation != 2 || out.Winner.Response == nil {
			t.Fatalf("expected Gen 2 winner, got %+v", out.Winner)
		}
		if out.Summary.Succeeded != 1 || out.Summary.Fenced != 1 || out.Summary.FailureCounts[FailureFencedStale] != 1 {
			t.Fatalf("unexpected failover summary: %+v", out.Summary)
		}
		if !out.Summary.AllReaped || !out.Summary.ChainValid || out.RegistryStats.Active != 0 {
			t.Fatalf("expected all children reaped and chain valid: %+v reg=%+v", out.Summary, out.RegistryStats)
		}

		// Stale Generation 1 replay must also be rejected fail-closed by AttemptFence / fari.GenerationFence.
		staleRes := sup.ExecuteAttempt(ctx, AttemptRequest{
			AttemptID:  "stale-replay-g1",
			Generation: 1,
			Query:      testQuery(),
		})
		if !errors.Is(staleRes.Err, ErrGenerationFenced) || !errors.Is(staleRes.Err, fari.ErrGenerationFenced) {
			t.Fatalf("expected stale Gen 1 attempt rejected with ErrGenerationFenced, got %v", staleRes.Err)
		}
		assertPIDReaped(t, sup.Registry().Stats().PIDs)
	})

	t.Run("hedged_slow_survivor_immediate_abort_without_wait", func(t *testing.T) {
		fc := NewFakeClock(testBaseTime())
		inFlightGen1 := make(chan struct{}, 1)
		sup, err := NewDrillSupervisor(SupervisorConfig{
			Clock:  fc,
			Budget: BudgetBounds{AttemptTimeout: 5 * time.Second},
			OnEvent: func(ev SupervisorEvent) {
				if ev.Kind == EventAttemptInFlight && ev.Generation == 1 {
					select {
					case inFlightGen1 <- struct{}{}:
					default:
					}
				}
			},
		})
		if err != nil {
			t.Fatalf("NewDrillSupervisor: %v", err)
		}
		defer func() { _ = sup.Close() }()

		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		outCh := make(chan FailoverResult, 1)
		go func() {
			outCh <- sup.ExecuteWithFailover(ctx, FailoverPlan{
				Query: testQuery(),
				Attempts: []WorkerFaultSpec{
					{Mode: FaultSlowSurvivor, HasBarrierFD: true},
					{Mode: FaultNone},
				},
				HedgeAfter:       40 * time.Millisecond,
				AttemptTimeout:   5 * time.Second,
				WaitForSurvivors: false,
			})
		}()

		select {
		case <-inFlightGen1:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for Gen 1: %v", ctx.Err())
		}
		if err := fc.WaitTimers(ctx, 2); err != nil {
			t.Fatalf("WaitTimers: %v", err)
		}
		fc.Advance(40 * time.Millisecond)

		out := <-outCh
		if out.Err != nil || out.Winner == nil || out.Winner.Record.Generation != 2 {
			t.Fatalf("expected Gen 2 winner, got err=%v winner=%+v", out.Err, out.Winner)
		}
		if err := sup.Registry().VerifyZeroZombies(); err != nil {
			t.Fatalf("VerifyZeroZombies: %v", err)
		}
		assertPIDReaped(t, sup.Registry().Stats().PIDs)
	})

	t.Run("sequential_failover_crash_partial_then_success", func(t *testing.T) {
		fc := NewFakeClock(testBaseTime())
		sup, err := NewDrillSupervisor(SupervisorConfig{
			Clock:  fc,
			Budget: BudgetBounds{AttemptTimeout: 5 * time.Second, MaxAttempts: 5},
		})
		if err != nil {
			t.Fatalf("NewDrillSupervisor: %v", err)
		}
		defer func() { _ = sup.Close() }()

		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		out := sup.ExecuteWithFailover(ctx, FailoverPlan{
			Query: testQuery(),
			Attempts: []WorkerFaultSpec{
				{Mode: FaultCrashSIGKILL, Stage: StageOnQuery},
				{Mode: FaultPartialFrameHeader, ExitCode: 2},
				{Mode: FaultNone},
			},
			AttemptTimeout: 5 * time.Second,
		})
		if out.Err != nil || out.Winner == nil || out.Winner.Record.Generation != 3 {
			t.Fatalf("expected Gen 3 sequential failover winner, got err=%v winner=%+v", out.Err, out.Winner)
		}
		if out.Summary.TotalAttempts != 3 || out.Summary.Succeeded != 1 || out.Summary.Failed != 2 {
			t.Fatalf("unexpected sequential summary: %+v", out.Summary)
		}
		if out.Summary.FailureCounts[FailureCrashSIGKILL] != 1 || out.Summary.FailureCounts[FailurePartialReply] != 1 {
			t.Fatalf("unexpected failure counts: %+v", out.Summary.FailureCounts)
		}
		if err := sup.Registry().VerifyZeroZombies(); err != nil {
			t.Fatalf("VerifyZeroZombies: %v", err)
		}
		assertPIDReaped(t, sup.Registry().Stats().PIDs)
	})
}

func TestDrill5_AttemptAccountingLedgerAndBudgets(t *testing.T) {
	t.Run("hash_chain_tamper_detection_and_summary", func(t *testing.T) {
		fc := NewFakeClock(testBaseTime())
		sup, err := NewDrillSupervisor(SupervisorConfig{
			Clock: fc,
			Budget: BudgetBounds{
				MaxAttempts:     5,
				AttemptTimeout:  5 * time.Second,
				MaxTotalLatency: 10 * time.Second,
				MaxTokens:       1000,
				MaxBytes:        1 << 20,
			},
		})
		if err != nil {
			t.Fatalf("NewDrillSupervisor: %v", err)
		}
		defer func() { _ = sup.Close() }()

		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		out := sup.ExecuteWithFailover(ctx, FailoverPlan{
			Query: testQuery(),
			Attempts: []WorkerFaultSpec{
				{Mode: FaultCrashNonZeroExit, ExitCode: 9},
				{Mode: FaultNone},
			},
			AttemptTimeout: 5 * time.Second,
		})
		if out.Err != nil {
			t.Fatalf("ExecuteWithFailover: %v", out.Err)
		}
		if err := sup.Ledger().Verify(); err != nil {
			t.Fatalf("Ledger.Verify failed on valid chain: %v", err)
		}
		sum := sup.Ledger().Summary()
		if !sum.ChainValid || !sum.AllReaped || !sum.AllWithinBudget || sum.UnreapedCount != 0 {
			t.Fatalf("unexpected ledger summary: %+v", sum)
		}
		if sum.TotalTokens == 0 || sum.TotalBytesSent == 0 || sum.TotalBytesRecv == 0 {
			t.Fatalf("expected non-zero token and wire byte accounting: %+v", sum)
		}

		// Tamper with an immutable ledger record and verify fail-closed detection.
		sup.Ledger().mu.Lock()
		sup.Ledger().records[0].Error = "tampered-error"
		sup.Ledger().mu.Unlock()
		if err := sup.Ledger().Verify(); !errors.Is(err, ErrLedgerTampered) {
			t.Fatalf("expected ErrLedgerTampered after record mutation, got %v", err)
		}
		if sup.Ledger().Summary().ChainValid {
			t.Fatal("expected Summary().ChainValid == false after tamper")
		}
	})

	t.Run("budget_bounds_enforcement", func(t *testing.T) {
		fc := NewFakeClock(testBaseTime())
		sup, err := NewDrillSupervisor(SupervisorConfig{
			Clock: fc,
			Budget: BudgetBounds{
				MaxAttempts:    2,
				AttemptTimeout: 5 * time.Second,
				MaxTokens:      25, // Deterministic model charges 20 tokens/call -> 2nd healthy call exceeds 25.
			},
		})
		if err != nil {
			t.Fatalf("NewDrillSupervisor: %v", err)
		}
		defer func() { _ = sup.Close() }()

		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		res1 := sup.ExecuteAttempt(ctx, AttemptRequest{Query: testQuery()})
		if res1.Err != nil || !res1.Record.WithinBudget {
			t.Fatalf("attempt 1 should succeed within 25 token budget: err=%v rec=%+v", res1.Err, res1.Record)
		}

		// Attempt 2 executes (20+20 = 40 > 25), ledger marks WithinBudget=false.
		res2 := sup.ExecuteAttempt(ctx, AttemptRequest{Query: testQuery()})
		if res2.Err != nil {
			t.Fatalf("attempt 2 failed unexpectedly: %v", res2.Err)
		}
		if res2.Record.WithinBudget || sup.Ledger().Summary().AllWithinBudget {
			t.Fatalf("expected token budget overshoot flagged in ledger: rec=%+v sum=%+v", res2.Record, sup.Ledger().Summary())
		}

		// Attempt 3 fails closed pre-dispatch with ErrBudgetExceeded (MaxAttempts=2 and MaxTokens=25).
		res3 := sup.ExecuteAttempt(ctx, AttemptRequest{Query: testQuery()})
		if !errors.Is(res3.Err, ErrBudgetExceeded) {
			t.Fatalf("expected ErrBudgetExceeded pre-dispatch, got %v", res3.Err)
		}
		if err := sup.Registry().VerifyZeroZombies(); err != nil {
			t.Fatalf("VerifyZeroZombies: %v", err)
		}
		assertPIDReaped(t, sup.Registry().Stats().PIDs)
	})
}

func TestVirtualFariFaultCrossCheck(t *testing.T) {
	now := testBaseTime()
	clock := func() time.Time { return now }
	fence := NewAttemptFence()

	var dropReply atomic.Bool
	epA, epB, err := fari.NewVirtualPair("call-virtual-drill", fari.WithVirtualHook(func(_ context.Context, dir fari.Direction, raw []byte) ([]byte, error) {
		if dir == fari.DirResponderToInitiator && dropReply.Load() {
			// Truncate signed wire frame in flight to simulate crash-during-reply corruption.
			return raw[:len(raw)/2], nil
		}
		return raw, nil
	}))
	if err != nil {
		t.Fatalf("NewVirtualPair: %v", err)
	}
	defer epA.Close()
	defer epB.Close()

	b1 := fari.ControlBinding{
		Protocol:      fari.Protocol,
		Principal:     "drill-supervisor",
		PeerPrincipal: "virtual-worker",
		SessionID:     "sess-virt-1",
		Generation:    1,
		Parent: fari.ParentRef{
			ParentSwarmID:   "swm-virt",
			ParentTaskName:  "n09-drill",
			ParentSessionID: "sess-parent",
		},
		Expiry: now.Add(5 * time.Minute),
		Limits: fari.Limits{
			MaxCalls:      8,
			MaxFrames:     64,
			MaxBytes:      1 << 20,
			MaxTokens:     16 << 10,
			AllowedScopes: []string{defaultScope},
		},
	}

	sessA, err := fari.NewSession(epA, fari.RoleInitiator, fari.Config{Binding: b1, Clock: clock, GenerationFence: fence.FariFence()})
	if err != nil {
		t.Fatalf("NewSession A: %v", err)
	}
	sessB, err := fari.NewSession(epB, fari.RoleResponder, fari.Config{Binding: b1.PeerBinding(), Clock: clock})
	if err != nil {
		t.Fatalf("NewSession B: %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	bindCh := make(chan error, 1)
	go func() { bindCh <- sessB.AcceptBind(ctx) }()
	if err := sessA.Bind(ctx); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	if err := <-bindCh; err != nil {
		t.Fatalf("AcceptBind: %v", err)
	}

	adapter, _ := modeldir.NewDeterministicAdapter(modeldir.DeterministicConfig{
		ModelID:    defaultModelID,
		Provider:   "virtual",
		CardDigest: defaultCardDigest,
		Clock:      clock,
		FallbackRule: &modeldir.ScriptedRule{
			Name:      "virt",
			ModelID:   defaultModelID,
			ReplyText: "ok",
		},
	})
	peer, err := bridge.NewMemoriaPeer(bridge.PeerConfig{
		Scope: defaultScope,
		Grant: defaultDrillGrant(defaultScope),
		Search: func(_ context.Context, req memread.Request) ([]memread.Hit, error) {
			return []memread.Hit{{ID: req.IDs[0], Text: "alpha quorum"}}, nil
		},
		Model:    adapter,
		ModelPin: bridge.ModelPin{ModelID: defaultModelID, CardDigest: defaultCardDigest},
	})
	if err != nil {
		t.Fatalf("NewMemoriaPeer: %v", err)
	}
	go func() { _ = peer.Serve(ctx, sessB) }()

	// Truncate reply in flight -> fencedLiveBackend rejects with ErrPartialReply.
	dropReply.Store(true)
	backend := &fencedLiveBackend{
		sess:    sessA,
		scope:   defaultScope,
		rooms:   peer.Rooms(),
		pin:     bridge.ModelPin{ModelID: defaultModelID, CardDigest: defaultCardDigest},
		fence:   fence,
		callSeq: &atomic.Uint64{},
	}
	host, _ := bridge.NewHost("virt-host", clock, nil)
	run, err := host.OpenMemoria(backend, []bridge.MemoriaGrant{{Agent: defaultAgent, Rooms: []string{"alpha"}}}, bridge.RunConfig{
		Scope:   defaultScope,
		Binding: b1,
	})
	if err != nil {
		t.Fatalf("OpenMemoria: %v", err)
	}
	defer run.Close()
	reader, _ := run.Reader(defaultAgent)
	if _, err := reader.Recall(ctx, testQuery()); !errors.Is(err, ErrPartialReply) {
		t.Fatalf("expected ErrPartialReply on truncated virtual reply, got %v", err)
	}

	// Verify fence rejection after retiring generation 1.
	fence.Supersede(1, b1)
	if err := fence.AdmitSession(b1); !errors.Is(err, ErrGenerationFenced) {
		t.Fatalf("expected ErrGenerationFenced for retired gen 1, got %v", err)
	}
	if _, err := io.ReadFull(strings.NewReader(""), make([]byte, 0)); err != nil {
		t.Fatalf("unexpected io error: %v", err)
	}
}
