package buildbroker

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	_ "modernc.org/sqlite" // test-only SQLite driver registration
)

func testClock(start time.Time) (*time.Time, *sync.Mutex, func() time.Time) {
	var mu sync.Mutex
	cur := start.UTC()
	return &cur, &mu, func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return cur
	}
}

func makeTempGoModule(t *testing.T, testBody string) string {
	t.Helper()
	dir := t.TempDir()
	goMod := "module example.com/bbtest\n\ngo 1.21\n"
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(goMod), 0o644); err != nil {
		t.Fatalf("write go.mod: %v", err)
	}
	src := fmt.Sprintf("package bbtest\n\nimport \"testing\"\n\nfunc TestSample(t *testing.T) {\n%s\n}\n", testBody)
	if err := os.WriteFile(filepath.Join(dir, "sample_test.go"), []byte(src), 0o644); err != nil {
		t.Fatalf("write sample_test.go: %v", err)
	}
	return dir
}

func TestZeroInternalDeps(t *testing.T) {
	fset := token.NewFileSet()
	for _, fname := range []string{"broker.go", "managed.go", "validation.go", "fingerprint.go", "receipt.go", "sandbox_runner.go", "manifest.go", "inputs.go"} {
		f, err := parser.ParseFile(fset, fname, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", fname, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.HasPrefix(p, "github.com/WillBeebe/nectere/v2") {
				t.Fatalf("%s must have zero internal package deps, found %q", fname, p)
			}
			if strings.Contains(p, "modernc.org/sqlite") {
				t.Fatalf("%s must not directly import %q (keep SQLite driver registration test-only)", fname, p)
			}
		}
	}
}

func TestHostCapacityProviderAndProcFallback(t *testing.T) {
	t.Run("proc_fallback_parse", func(t *testing.T) {
		procDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(procDir, "loadavg"), []byte("1.75 1.20 0.90 2/412 12345\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		meminfo := "MemTotal:       16384000 kB\nMemFree:         2000000 kB\nMemAvailable:    8192000 kB\n"
		if err := os.WriteFile(filepath.Join(procDir, "meminfo"), []byte(meminfo), 0o644); err != nil {
			t.Fatal(err)
		}
		statData := "cpu  10 0 10 100 0 0 0 0 0 0\ncpu0 1 0 1 10 0 0 0 0 0 0\ncpu1 1 0 1 10 0 0 0 0 0 0\ncpu2 1 0 1 10 0 0 0 0 0 0\ncpu3 1 0 1 10 0 0 0 0 0 0\ncpu4 1 0 1 10 0 0 0 0 0 0\ncpu5 1 0 1 10 0 0 0 0 0 0\ncpu6 1 0 1 10 0 0 0 0 0 0\ncpu7 1 0 1 10 0 0 0 0 0 0\n"
		if err := os.WriteFile(filepath.Join(procDir, "stat"), []byte(statData), 0o644); err != nil {
			t.Fatal(err)
		}

		b, err := NewBroker(Config{
			HomeDir:  t.TempDir(),
			ProcRoot: procDir,
			HostCapacityProvider: func(context.Context) (HostCapacity, error) {
				return HostCapacity{}, errors.New("provider unavailable")
			},
		})
		if err != nil {
			t.Fatalf("NewBroker: %v", err)
		}
		defer b.Close()

		got := b.HostCapacity(context.Background())
		if got.CPUCores != 8 {
			t.Fatalf("CPUCores = %d, want 8", got.CPUCores)
		}
		if got.LoadAvg1m != 1.75 {
			t.Fatalf("LoadAvg1m = %v, want 1.75", got.LoadAvg1m)
		}
		if got.FreeRAMBytes != 8192000*1024 {
			t.Fatalf("FreeRAMBytes = %d, want %d", got.FreeRAMBytes, 8192000*1024)
		}
		if got.TotalRAMBytes != 16384000*1024 {
			t.Fatalf("TotalRAMBytes = %d, want %d", got.TotalRAMBytes, 16384000*1024)
		}
		if capVal := b.SemaphoreCap(context.Background()); capVal != 2 {
			t.Fatalf("SemaphoreCap(8 cores) = %d, want 2", capVal)
		}
	})

	t.Run("proc_meminfo_without_memavailable_fallback", func(t *testing.T) {
		procDir := t.TempDir()
		meminfo := "MemTotal: 10000 kB\nMemFree: 2000 kB\nBuffers: 500 kB\nCached: 1500 kB\nSReclaimable: 500 kB\nShmem: 300 kB\n"
		if err := os.WriteFile(filepath.Join(procDir, "meminfo"), []byte(meminfo), 0o644); err != nil {
			t.Fatal(err)
		}
		capInfo, _ := ReadProcHostCapacity(procDir)
		wantFree := uint64(2000+500+1500+500-300) * 1024
		if capInfo.FreeRAMBytes != wantFree {
			t.Fatalf("FreeRAMBytes = %d, want %d", capInfo.FreeRAMBytes, wantFree)
		}
	})

	t.Run("effective_semaphore_cap_matrix", func(t *testing.T) {
		cases := []struct {
			cfgCap, cores, want int
		}{
			{0, 8, 2},
			{4, 8, 2},
			{2, 8, 2},
			{1, 8, 1},
			{0, 16, 4},
			{3, 16, 3},
			{8, 16, 4},
			{4, 4, 1},
			{4, 2, 1},
			{0, 1, 1},
		}
		for _, tc := range cases {
			if got := EffectiveSemaphoreCap(tc.cfgCap, tc.cores); got != tc.want {
				t.Errorf("EffectiveSemaphoreCap(%d, %d) = %d, want %d", tc.cfgCap, tc.cores, got, tc.want)
			}
		}
	})

	t.Run("load_and_ram_pressure_clamp", func(t *testing.T) {
		b, err := NewBroker(Config{
			HomeDir:         t.TempDir(),
			MaxConcurrent:   4,
			MaxLoadPerCore:  1.5,
			MinFreeRAMBytes: 4 << 30,
			HostCapacityProvider: func(context.Context) (HostCapacity, error) {
				return HostCapacity{CPUCores: 16, LoadAvg1m: 30.0, FreeRAMBytes: 8 << 30}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()
		if got := b.SemaphoreCap(context.Background()); got != 1 {
			t.Fatalf("high load should clamp SemaphoreCap to 1, got %d", got)
		}

		bLowRAM, err := NewBroker(Config{
			HomeDir:         t.TempDir(),
			MaxConcurrent:   4,
			MinFreeRAMBytes: 4 << 30,
			HostCapacityProvider: func(context.Context) (HostCapacity, error) {
				return HostCapacity{CPUCores: 16, LoadAvg1m: 1.0, FreeRAMBytes: 1 << 30}, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer bLowRAM.Close()
		if got := bLowRAM.SemaphoreCap(context.Background()); got != 1 {
			t.Fatalf("low free RAM should clamp SemaphoreCap to 1, got %d", got)
		}
	})
}

func TestSemaphoreConcurrencyCap(t *testing.T) {
	wsDir := t.TempDir()
	var active atomic.Int32
	var maxActive atomic.Int32
	var calls atomic.Int32

	b, err := NewBroker(Config{
		HomeDir:       t.TempDir(),
		MaxConcurrent: 4, // on 8 cores: max(1, min(4, 8/4)) == 2
		HostCapacityProvider: func(context.Context) (HostCapacity, error) {
			return HostCapacity{CPUCores: 8, LoadAvg1m: 0.5, FreeRAMBytes: 16 << 30}, nil
		},
		Runner: func(ctx context.Context, spec ExecSpec) (ExecOutput, error) {
			cur := active.Add(1)
			for {
				prev := maxActive.Load()
				if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
					break
				}
			}
			calls.Add(1)
			time.Sleep(25 * time.Millisecond)
			active.Add(-1)
			return ExecOutput{
				ExitCode:     0,
				StdoutSHA256: hex.EncodeToString(sha256.New().Sum(nil)),
				StdoutTail:   "ok",
				DurationMs:   25,
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	defer b.Close()

	const total = 10
	var wg sync.WaitGroup
	errs := make(chan error, total)
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, rErr := b.Run(context.Background(), RunRequest{
				WorkspaceDir: wsDir,
				TreeSHA256:   strings.Repeat("a", 64),
				Argv:         []string{"python3", "-c", fmt.Sprintf("print(%d)", idx)},
				BypassCache:  true,
			})
			if rErr != nil {
				errs <- rErr
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatalf("unexpected Run error: %v", e)
	}

	if gotMax := maxActive.Load(); gotMax != 2 {
		t.Fatalf("max concurrent executions = %d, want 2 (cap on 8 cores)", gotMax)
	}
	if calls.Load() != total {
		t.Fatalf("executions = %d, want %d", calls.Load(), total)
	}
	st := b.Stats()
	if st.PeakConcurrent != 2 || st.InFlightSem != 0 {
		t.Fatalf("unexpected semaphore stats: %+v", st)
	}

	// Verify context cancellation while waiting on semaphore does not leak slots.
	holdStarted := make(chan struct{})
	releaseHold := make(chan struct{})
	bHold, err := NewBroker(Config{
		HomeDir: t.TempDir(),
		HostCapacityProvider: func(context.Context) (HostCapacity, error) {
			return HostCapacity{CPUCores: 4}, nil // cap 1
		},
		Runner: func(ctx context.Context, spec ExecSpec) (ExecOutput, error) {
			select {
			case <-holdStarted:
			default:
				close(holdStarted)
			}
			<-releaseHold
			return ExecOutput{StdoutSHA256: strings.Repeat("0", 64)}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer bHold.Close()

	doneFirst := make(chan error, 1)
	go func() {
		_, rErr := bHold.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			TreeSHA256:   strings.Repeat("1", 64),
			Argv:         []string{"go", "version"},
		})
		doneFirst <- rErr
	}()
	<-holdStarted

	waitCtx, cancelWait := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancelWait()
	_, waitErr := bHold.Run(waitCtx, RunRequest{
		WorkspaceDir: wsDir,
		TreeSHA256:   strings.Repeat("2", 64),
		Argv:         []string{"go", "env"},
	})
	if !errors.Is(waitErr, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded waiting on semaphore, got %v", waitErr)
	}
	close(releaseHold)
	if err := <-doneFirst; err != nil {
		t.Fatalf("first run failed: %v", err)
	}
	if stHold := bHold.Stats(); stHold.InFlightSem != 0 {
		t.Fatalf("semaphore leaked slot after cancel: inFlight=%d", stHold.InFlightSem)
	}
}

func TestSingleFlightCoalescing(t *testing.T) {
	wsDir := t.TempDir()
	var execCount atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})

	b, err := NewBroker(Config{
		HomeDir: t.TempDir(),
		HostCapacityProvider: func(context.Context) (HostCapacity, error) {
			return HostCapacity{CPUCores: 16}, nil
		},
		Runner: func(ctx context.Context, spec ExecSpec) (ExecOutput, error) {
			execCount.Add(1)
			close(started)
			<-release
			sum := sha256.Sum256([]byte("coalesced-output\n"))
			return ExecOutput{
				ExitCode:     0,
				StdoutSHA256: hex.EncodeToString(sum[:]),
				StdoutTail:   "coalesced-output\n",
				StdoutBytes:  17,
				DurationMs:   42,
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	defer b.Close()

	const callers = 16
	results := make([]RunResult, callers)
	errs := make([]error, callers)
	var wg sync.WaitGroup

	// Start leader first so we deterministically attach all followers before release.
	wg.Add(1)
	go func() {
		defer wg.Done()
		results[0], errs[0] = b.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			TreeSHA256:   strings.Repeat("b", 64),
			Argv:         []string{"go", "test", "./..."},
			RunClass:     RunClassPurePinned,
		})
	}()
	<-started

	for i := 1; i < callers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			// Half omit -p 2, half specify -p 2 explicitly: canonicalization must coalesce all 16!
			argv := []string{"go", "test", "./..."}
			if idx%2 == 1 {
				argv = []string{"go", "test", "-p", "2", "./..."}
			}
			results[idx], errs[idx] = b.Run(context.Background(), RunRequest{
				WorkspaceDir: wsDir,
				TreeSHA256:   strings.Repeat("b", 64),
				Argv:         argv,
				RunClass:     RunClassPurePinned,
			})
		}(i)
	}

	// Wait until all callers have attached to the flight.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if b.Stats().CoalescedHits == callers-1 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	close(release)
	wg.Wait()

	if execCount.Load() != 1 {
		t.Fatalf("single-flight execCount = %d, want 1", execCount.Load())
	}

	var leaderCount, followerCount int
	baseReceipt := results[0].Receipt
	for i := 0; i < callers; i++ {
		if errs[i] != nil {
			t.Fatalf("caller %d failed: %v", i, errs[i])
		}
		if err := VerifyExecutionReceipt(results[i].Receipt, b.PublicKey()); err != nil {
			t.Fatalf("caller %d receipt failed verification: %v", i, err)
		}
		if !reflect.DeepEqual(results[i].Receipt, baseReceipt) {
			t.Fatalf("caller %d receipt differs from leader:\ngot:  %+v\nwant: %+v", i, results[i].Receipt, baseReceipt)
		}
		if !results[i].Shared || results[i].SharedCount != callers {
			t.Fatalf("caller %d expected Shared=true SharedCount=%d, got Shared=%v SharedCount=%d", i, callers, results[i].Shared, results[i].SharedCount)
		}
		if results[i].Coalesced {
			followerCount++
		} else {
			leaderCount++
		}
	}
	if leaderCount != 1 || followerCount != callers-1 {
		t.Fatalf("leaderCount=%d followerCount=%d, want 1 and %d", leaderCount, followerCount, callers-1)
	}

	// Verify cancelling leader alone does NOT abort flight for remaining followers.
	var exec2 atomic.Int32
	started2 := make(chan struct{})
	release2 := make(chan struct{})
	b2, err := NewBroker(Config{
		HomeDir: t.TempDir(),
		Runner: func(ctx context.Context, spec ExecSpec) (ExecOutput, error) {
			exec2.Add(1)
			close(started2)
			select {
			case <-release2:
				return ExecOutput{StdoutSHA256: strings.Repeat("c", 64), StdoutTail: "survived"}, nil
			case <-ctx.Done():
				return ExecOutput{}, ctx.Err()
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b2.Close()

	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	leaderDone := make(chan error, 1)
	go func() {
		_, rErr := b2.Run(leaderCtx, RunRequest{
			WorkspaceDir: wsDir,
			TreeSHA256:   strings.Repeat("d", 64),
			Argv:         []string{"go", "build", "./..."},
			RunClass:     RunClassPurePinned,
		})
		leaderDone <- rErr
	}()
	<-started2

	followerDone := make(chan RunResult, 1)
	followerErr := make(chan error, 1)
	go func() {
		r, rErr := b2.Run(context.Background(), RunRequest{
			WorkspaceDir: wsDir,
			TreeSHA256:   strings.Repeat("d", 64),
			Argv:         []string{"go", "build", "./..."},
			RunClass:     RunClassPurePinned,
		})
		followerDone <- r
		followerErr <- rErr
	}()
	for b2.Stats().CoalescedHits < 1 {
		time.Sleep(time.Millisecond)
	}
	cancelLeader()
	if err := <-leaderDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled leader expected context.Canceled, got %v", err)
	}
	close(release2)
	fRes := <-followerDone
	if err := <-followerErr; err != nil {
		t.Fatalf("follower should survive leader cancel, got err=%v", err)
	}
	if fRes.Receipt.StdoutTail != "survived" || exec2.Load() != 1 {
		t.Fatalf("unexpected follower result: %+v exec2=%d", fRes, exec2.Load())
	}
}

func TestEnvInjectionAndDefaultGoParallelism(t *testing.T) {
	homeDir := t.TempDir()
	wsDir := makeTempGoModule(t, `t.Log("hello-buildbroker")`)

	t.Setenv("GOCACHE", "/tmp/go-build-poisoned")
	t.Setenv("GOMAXPROCS", "64")
	t.Setenv("LD_PRELOAD", "/tmp/evil.so")
	t.Setenv("LD_LIBRARY_PATH", "/tmp/evil-lib")
	t.Setenv("NODE_OPTIONS", "--require=/tmp/evil.js")
	t.Setenv("CC", "/tmp/evil-cc")
	t.Setenv("GOTOOLCHAIN", "go1.99.0")
	t.Setenv("GOPROXY", "https://attacker.invalid")
	t.Setenv("GOSUMDB", "off")
	t.Setenv("GONOSUMDB", "*")
	t.Setenv("GONOSUMCHECK", "*")
	t.Setenv("GOINSECURE", "*")

	evilGoEnv := filepath.Join(t.TempDir(), "evil.goenv")
	if err := os.WriteFile(evilGoEnv, []byte("GOFLAGS=-toolexec=/bin/false\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOENV", evilGoEnv)

	var capturedArgv []string
	var capturedEnv []string
	bMock, err := NewBroker(Config{
		HomeDir: homeDir,
		Runner: func(ctx context.Context, spec ExecSpec) (ExecOutput, error) {
			capturedArgv = append([]string(nil), spec.Argv...)
			capturedEnv = append([]string(nil), spec.Env...)
			return ExecOutput{StdoutSHA256: strings.Repeat("e", 64)}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	defer bMock.Close()

	res, err := bMock.Run(context.Background(), RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "test", "-v", "./..."},
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	wantArgv := []string{"go", "test", "-p", "2", "-v", "./..."}
	if !reflect.DeepEqual(capturedArgv, wantArgv) {
		t.Fatalf("capturedArgv = %v, want %v", capturedArgv, wantArgv)
	}
	if !reflect.DeepEqual(res.Receipt.CommandArgv, wantArgv) {
		t.Fatalf("receipt.CommandArgv = %v, want %v", res.Receipt.CommandArgv, wantArgv)
	}

	envMap := make(map[string]string, len(capturedEnv))
	for _, entry := range capturedEnv {
		if k, v, ok := strings.Cut(entry, "="); ok {
			envMap[k] = v
		}
	}
	wantGoCache := filepath.Join(homeDir, ".cache", "go-build")
	if runtime.GOOS == "darwin" {
		wantGoCache = filepath.Join(homeDir, "Library", "Caches", "go-build")
	}
	if envMap["GOCACHE"] != wantGoCache {
		t.Fatalf("injected GOCACHE = %q, want %q", envMap["GOCACHE"], wantGoCache)
	}
	if envMap["GOMAXPROCS"] != "4" {
		t.Fatalf("injected GOMAXPROCS = %q, want 4", envMap["GOMAXPROCS"])
	}
	if envMap["GOENV"] != "off" {
		t.Fatalf("injected GOENV = %q, want off", envMap["GOENV"])
	}
	if envMap["GOTOOLCHAIN"] != "local" {
		t.Fatalf("injected GOTOOLCHAIN = %q, want local", envMap["GOTOOLCHAIN"])
	}
	for _, stripped := range []string{"LD_PRELOAD", "LD_LIBRARY_PATH", "NODE_OPTIONS", "CC", "GOPROXY", "GOSUMDB", "GONOSUMDB", "GONOSUMCHECK", "GOINSECURE"} {
		if _, leaked := envMap[stripped]; leaked {
			t.Fatalf("%s must be stripped from child env", stripped)
		}
	}

	// Verify -p before -args vs after -args, and explicit -p preservation.
	normArgs, err := bMock.ValidateCommand(wsDir, []string{"go", "test", "./...", "-args", "-p", "custom"}, nil)
	if err != nil {
		t.Fatalf("ValidateCommand -args: %v", err)
	}
	wantWithArgs := []string{"go", "test", "-p", "2", "./...", "-args", "-p", "custom"}
	if !reflect.DeepEqual(normArgs.Argv, wantWithArgs) {
		t.Fatalf("normArgs with -args = %v, want %v", normArgs.Argv, wantWithArgs)
	}

	normExplicitP, err := bMock.ValidateCommand(wsDir, []string{"go", "build", "-p=1", "./..."}, nil)
	if err != nil {
		t.Fatalf("ValidateCommand -p=1: %v", err)
	}
	if !reflect.DeepEqual(normExplicitP.Argv, []string{"go", "build", "-p=1", "./..."}) {
		t.Fatalf("explicit -p=1 altered: %v", normExplicitP.Argv)
	}

	// Real subprocess `go env` with isolated HomeDir (fast, verifies actual child env)
	// + real `go test` using default HOME cache (fast when warm).
	bIso, err := NewBroker(Config{HomeDir: homeDir})
	if err != nil {
		t.Fatalf("NewBroker isolated: %v", err)
	}
	defer bIso.Close()

	envRes, err := bIso.Run(context.Background(), RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "env", "GOCACHE", "GOENV", "GOFLAGS"},
	})
	if err != nil {
		t.Fatalf("real go env failed: %v", err)
	}
	if envRes.Receipt.ExitCode != 0 || !strings.Contains(envRes.Receipt.StdoutTail, wantGoCache) ||
		strings.Contains(envRes.Receipt.StdoutTail, evilGoEnv) || strings.Contains(envRes.Receipt.StdoutTail, "-toolexec") {
		t.Fatalf("real go env unexpected output (exit=%d): %q", envRes.Receipt.ExitCode, envRes.Receipt.StdoutTail)
	}
	if err := VerifyExecutionReceipt(envRes.Receipt, bIso.PublicKey()); err != nil {
		t.Fatalf("VerifyExecutionReceipt(go env): %v", err)
	}

	bReal, err := NewBroker(Config{})
	if err != nil {
		t.Fatalf("NewBroker real: %v", err)
	}
	defer bReal.Close()

	realRes, err := bReal.Run(context.Background(), RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "test", "-v", "."},
	})
	if err != nil {
		t.Fatalf("real go test failed: %v", err)
	}
	if realRes.Receipt.ExitCode != 0 {
		t.Fatalf("real go test exit=%d tail=%s", realRes.Receipt.ExitCode, realRes.Receipt.StdoutTail)
	}
	if !strings.Contains(realRes.Receipt.StdoutTail, "hello-buildbroker") {
		t.Fatalf("expected test log in StdoutTail, got: %q", realRes.Receipt.StdoutTail)
	}
	if err := VerifyExecutionReceipt(realRes.Receipt, bReal.PublicKey()); err != nil {
		t.Fatalf("VerifyExecutionReceipt(real): %v", err)
	}
}

func TestCacheHitAndMissOnTreeSHAChange(t *testing.T) {
	wsDir := t.TempDir()
	// Initialize a real git repo in wsDir so git working-tree hashing is exercised end-to-end.
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", wsDir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v (%s)", args, err, string(out))
		}
	}
	runGit("init")
	runGit("config", "user.email", "broker-test@example.com")
	runGit("config", "user.name", "Broker Test")

	srcPath := filepath.Join(wsDir, "main.go")
	if err := os.WriteFile(srcPath, []byte("package main\nfunc val() int { return 1 }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "main.go")
	runGit("commit", "-m", "init")

	var execs atomic.Int32
	b, err := NewBroker(Config{
		HomeDir: t.TempDir(),
		Runner: func(ctx context.Context, spec ExecSpec) (ExecOutput, error) {
			n := execs.Add(1)
			msg := fmt.Sprintf("run-%d", n)
			sum := sha256.Sum256([]byte(msg))
			return ExecOutput{
				ExitCode:     0,
				StdoutSHA256: hex.EncodeToString(sum[:]),
				StdoutTail:   msg,
				DurationMs:   5,
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	res1, err := b.Run(context.Background(), RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "test", "./..."},
		RunClass:     RunClassPurePinned,
	})
	if err != nil {
		t.Fatalf("run 1: %v", err)
	}
	if res1.CacheHit || execs.Load() != 1 {
		t.Fatalf("expected cache miss on run 1: hit=%v execs=%d", res1.CacheHit, execs.Load())
	}
	if res1.Receipt.BaseCommitSHA == "" || len(res1.Receipt.TreeSHA256) != 64 {
		t.Fatalf("expected populated git BaseCommitSHA and 64-hex TreeSHA256, got base=%q tree=%q", res1.Receipt.BaseCommitSHA, res1.Receipt.TreeSHA256)
	}

	// Second run on unchanged tree: must cache hit!
	res2, err := b.Run(context.Background(), RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "test", "./..."},
		RunClass:     RunClassPurePinned,
	})
	if err != nil {
		t.Fatalf("run 2: %v", err)
	}
	if !res2.CacheHit || execs.Load() != 1 {
		t.Fatalf("expected cache hit on run 2: hit=%v execs=%d", res2.CacheHit, execs.Load())
	}
	if !reflect.DeepEqual(res2.Receipt, res1.Receipt) {
		t.Fatalf("cached receipt mismatch:\ngot:  %+v\nwant: %+v", res2.Receipt, res1.Receipt)
	}

	// Dirty edit in working tree must bust TreeSHA256 and cause a cache miss.
	if err := os.WriteFile(srcPath, []byte("package main\nfunc val() int { return 2 }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	res3, err := b.Run(context.Background(), RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "test", "./..."},
		RunClass:     RunClassPurePinned,
	})
	if err != nil {
		t.Fatalf("run 3: %v", err)
	}
	if res3.CacheHit || execs.Load() != 2 {
		t.Fatalf("expected cache miss after file edit: hit=%v execs=%d", res3.CacheHit, execs.Load())
	}
	if res3.Receipt.TreeSHA256 == res1.Receipt.TreeSHA256 {
		t.Fatalf("expected TreeSHA256 to change after edit, stayed %q", res3.Receipt.TreeSHA256)
	}

	// BypassCache must re-execute even on matching tree SHA.
	res4, err := b.Run(context.Background(), RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "test", "./..."},
		RunClass:     RunClassPurePinned,
		BypassCache:  true,
	})
	if err != nil {
		t.Fatalf("run 4: %v", err)
	}
	if res4.CacheHit || execs.Load() != 3 {
		t.Fatalf("expected BypassCache miss: hit=%v execs=%d", res4.CacheHit, execs.Load())
	}
}

func TestEd25519ReceiptSignVerifyAndTamperRejection(t *testing.T) {
	keyPath := filepath.Join(t.TempDir(), "keys", "broker.key")
	priv, pub, err := LoadOrCreateSigningKey(keyPath)
	if err != nil {
		t.Fatalf("LoadOrCreateSigningKey create: %v", err)
	}
	info, err := os.Stat(keyPath)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("key file perms = %v (err=%v), want 0600", info.Mode().Perm(), err)
	}
	if len(pub) != ed25519.PublicKeySize || len(priv) != ed25519.PrivateKeySize {
		t.Fatalf("unexpected Ed25519 key lengths: priv=%d pub=%d", len(priv), len(pub))
	}
	if _, bErr := NewBroker(Config{HomeDir: t.TempDir(), SigningKey: ed25519.PrivateKey([]byte("too-short"))}); !errors.Is(bErr, ErrInvalidKey) {
		t.Fatalf("expected ErrInvalidKey for short signing key, got %v", bErr)
	}
	priv2, pub2, err := LoadOrCreateSigningKey(keyPath)
	if err != nil {
		t.Fatalf("LoadOrCreateSigningKey reload: %v", err)
	}
	if !bytes.Equal(priv, priv2) || !bytes.Equal(pub, pub2) {
		t.Fatal("reloaded keypair differs from created keypair")
	}

	base := ExecutionReceipt{
		Domain:        ExecutionReceiptDomain,
		RunnerID:      "host-1",
		WorkspaceKey:  "/repo/ws",
		BaseCommitSHA: "deadbeef",
		TreeSHA256:    strings.Repeat("a", 64),
		CommandArgv:   []string{"go", "test", "-p", "2", "./..."},
		ExitCode:      0,
		StdoutSHA256:  strings.Repeat("b", 64),
		StdoutTail:    "PASS\n",
		DurationMs:    123,
		TimestampUTC:  time.Date(2026, 12, 11, 10, 45, 0, 123456789, time.FixedZone("PST", -8*3600)),
	}
	signed, err := SignExecutionReceipt(priv, base)
	if err != nil {
		t.Fatalf("SignExecutionReceipt: %v", err)
	}
	if signed.Domain != "nexum/exec-receipt/v1\x00" {
		t.Fatalf("unexpected domain %q", signed.Domain)
	}
	if err := VerifyExecutionReceipt(signed, pub); err != nil {
		t.Fatalf("VerifyExecutionReceipt: %v", err)
	}

	// JSON round-trip must preserve verification offline.
	wire, err := json.Marshal(signed)
	if err != nil {
		t.Fatal(err)
	}
	var decoded ExecutionReceipt
	if err := json.Unmarshal(wire, &decoded); err != nil {
		t.Fatal(err)
	}
	if err := VerifyExecutionReceipt(decoded, pub); err != nil {
		t.Fatalf("VerifyExecutionReceipt after JSON round-trip: %v", err)
	}

	// Wrong public key rejection.
	_, otherPub, err := GenerateSigningKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyExecutionReceipt(signed, otherPub); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("wrong pubkey expected ErrInvalidSignature, got %v", err)
	}
	if err := VerifyExecutionReceipt(signed, ed25519.PublicKey([]byte("short"))); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("short pubkey expected ErrInvalidKey, got %v", err)
	}

	// Tampering every signed field must fail closed.
	mutations := []struct {
		name string
		edit func(*ExecutionReceipt)
	}{
		{"domain", func(r *ExecutionReceipt) { r.Domain = "nexum/exec-receipt/v2\x00" }},
		{"runner_id", func(r *ExecutionReceipt) { r.RunnerID = "evil-host" }},
		{"workspace_key", func(r *ExecutionReceipt) { r.WorkspaceKey = "/other" }},
		{"base_commit", func(r *ExecutionReceipt) { r.BaseCommitSHA = "cafebabe" }},
		{"tree_sha256", func(r *ExecutionReceipt) { r.TreeSHA256 = strings.Repeat("f", 64) }},
		{"command_argv", func(r *ExecutionReceipt) { r.CommandArgv[0] = "sh" }},
		{"exit_code", func(r *ExecutionReceipt) { r.ExitCode = 1 }},
		{"stdout_sha256", func(r *ExecutionReceipt) { r.StdoutSHA256 = strings.Repeat("0", 64) }},
		{"stdout_tail", func(r *ExecutionReceipt) { r.StdoutTail = "FAIL\n" }},
		{"duration_ms", func(r *ExecutionReceipt) { r.DurationMs = 999 }},
		{"timestamp_utc", func(r *ExecutionReceipt) { r.TimestampUTC = r.TimestampUTC.Add(time.Second) }},
		{"signature_bitflip", func(r *ExecutionReceipt) { r.Signature[0] ^= 0xff }},
		{"signature_empty", func(r *ExecutionReceipt) { r.Signature = nil }},
	}
	for _, tc := range mutations {
		t.Run("tamper_"+tc.name, func(t *testing.T) {
			tampered := signed.Clone()
			tc.edit(&tampered)
			if err := VerifyExecutionReceipt(tampered, pub); err == nil {
				t.Fatalf("tampered receipt (%s) unexpectedly passed verification", tc.name)
			}
		})
	}

	// Signed InputManifest fields must also verify round-trip and reject tampering.
	manifest := &InputManifest{
		SchemaVersion:       InputManifestSchemaVersion,
		Scope:               "scope-signed",
		ScopeKey:            "explicit:scope-signed",
		RunClass:            RunClassPurePinned,
		WorkspaceTreeSHA256: strings.Repeat("a", 64),
		GoToolchainVersion:  "go1.26.0 linux/amd64",
		CommandArgv:         []string{"go", "test", "-p", "2", "./..."},
		EnvSubset:           map[string]string{"GOOS": "linux"},
		ModeFlags:           ExecutionModeFlags{Race: true},
		SiblingModuleRoots:  []InputRootDigest{{Kind: "sibling_module", Path: "../sib", SHA256: strings.Repeat("c", 64), Present: true, Readable: true}},
		Complete:            true,
	}
	p2cBase := base.Clone()
	p2cBase.RunClass = RunClassPurePinned
	p2cBase.Scope = "scope-signed"
	p2cBase.RepetitionID = "rep-0"
	p2cBase.InputManifest = manifest
	p2cBase.InputManifestSHA256 = manifest.Digest()
	p2cSigned, err := SignExecutionReceipt(priv, p2cBase)
	if err != nil {
		t.Fatalf("SignExecutionReceipt(p2c): %v", err)
	}
	if err := VerifyExecutionReceipt(p2cSigned, pub); err != nil {
		t.Fatalf("VerifyExecutionReceipt(p2c): %v", err)
	}
	p2cMutations := []struct {
		name string
		edit func(*ExecutionReceipt)
	}{
		{"run_class", func(r *ExecutionReceipt) { r.RunClass = RunClassFreshIndependent }},
		{"scope", func(r *ExecutionReceipt) { r.Scope = "other-scope" }},
		{"repetition_id", func(r *ExecutionReceipt) { r.RepetitionID = "rep-1" }},
		{"manifest_sha256", func(r *ExecutionReceipt) { r.InputManifestSHA256 = strings.Repeat("e", 64) }},
		{"manifest_toolchain", func(r *ExecutionReceipt) { r.InputManifest.GoToolchainVersion = "go1.27.0 linux/amd64" }},
		{"manifest_sibling", func(r *ExecutionReceipt) { r.InputManifest.SiblingModuleRoots[0].SHA256 = strings.Repeat("d", 64) }},
		{"manifest_mode_race", func(r *ExecutionReceipt) { r.InputManifest.ModeFlags.Race = false }},
	}
	for _, tc := range p2cMutations {
		t.Run("tamper_p2c_"+tc.name, func(t *testing.T) {
			tampered := p2cSigned.Clone()
			tc.edit(&tampered)
			if err := VerifyExecutionReceipt(tampered, pub); err == nil {
				t.Fatalf("tampered p2c receipt (%s) unexpectedly passed verification", tc.name)
			}
		})
	}
}

func TestFailClosedCommandAllowlistAndFlags(t *testing.T) {
	homeDir := t.TempDir()
	wsDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(wsDir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}

	b, err := NewBroker(Config{HomeDir: homeDir})
	if err != nil {
		t.Fatalf("NewBroker: %v", err)
	}
	defer b.Close()

	// All 7 allowlisted commands should pass validation with clean args.
	allowedCases := [][]string{
		{"go", "test", "./..."},
		{"make", "-C", "sub", "test"},
		{"antigravity", "--version"},
		{"python3", "-c", "print('/tmp/ok')"},
		{"npm", "test"},
		{"pytest", "-q"},
		{"cargo", "test"},
	}
	for _, argv := range allowedCases {
		if _, vErr := b.ValidateCommand(wsDir, argv, nil); vErr != nil {
			t.Fatalf("expected allowed command %v to validate, got %v", argv, vErr)
		}
	}

	// Allow valid custom GOCACHE strictly inside HomeDir.
	if _, vErr := b.ValidateCommand(wsDir, []string{"go", "version"}, map[string]string{
		"GOCACHE": filepath.Join(homeDir, ".cache", "custom-go"),
	}); vErr != nil {
		t.Fatalf("expected in-home GOCACHE to validate, got %v", vErr)
	}

	rejected := []struct {
		name string
		ws   string
		argv []string
		env  map[string]string
	}{
		{"empty_argv", wsDir, nil, nil},
		{"sh", wsDir, []string{"sh", "-c", "echo hi"}, nil},
		{"bash", wsDir, []string{"bash", "-c", "id"}, nil},
		{"python_unversioned", wsDir, []string{"python", "-V"}, nil},
		{"curl", wsDir, []string{"curl", "https://example.com"}, nil},
		{"git", wsDir, []string{"git", "status"}, nil},
		{"abs_path_exe", wsDir, []string{"/usr/bin/python3", "-V"}, nil},
		{"dot_slash_exe", wsDir, []string{"./go", "version"}, nil},
		{"traversal_exe", wsDir, []string{"../go", "version"}, nil},
		{"nul_in_arg", wsDir, []string{"go", "test\x00"}, nil},
		{"flag_exec", wsDir, []string{"go", "test", "-exec", "/bin/sh", "./..."}, nil},
		{"flag_exec_eq", wsDir, []string{"go", "test", "-exec=/bin/sh", "./..."}, nil},
		{"flag_double_exec", wsDir, []string{"go", "test", "--exec=/bin/sh", "./..."}, nil},
		{"flag_toolexec", wsDir, []string{"go", "build", "-toolexec", "/tmp/evil", "./..."}, nil},
		{"flag_toolexec_eq", wsDir, []string{"go", "build", "-toolexec=/tmp/evil", "./..."}, nil},
		{"flag_vettool_vet", wsDir, []string{"go", "vet", "-vettool=/abs/evil", "./..."}, nil},
		{"flag_vettool_double_dash", wsDir, []string{"go", "vet", "--vettool=/abs/evil", "./..."}, nil},
		{"flag_vettool_space", wsDir, []string{"go", "vet", "-vettool", "/abs/evil", "./..."}, nil},
		{"flag_vettool_test", wsDir, []string{"go", "test", "-vettool=/abs/evil", "./..."}, nil},
		{"go_vet_args_vettool", wsDir, []string{"go", "vet", "-args", "-vettool=/abs/evil", "./..."}, nil},
		{"go_build_args_toolexec", wsDir, []string{"go", "build", "-args", "-toolexec=/tmp/evil", "./..."}, nil},
		{"env_goflags_vettool", wsDir, []string{"go", "vet", "./..."}, map[string]string{"GOFLAGS": "-vettool=/abs/evil"}},
		{"env_goflags_vettool_space", wsDir, []string{"go", "vet", "./..."}, map[string]string{"GOFLAGS": "-vettool /abs/evil"}},
		{"go_generate", wsDir, []string{"go", "generate", "./..."}, nil},
		{"go_env_write", wsDir, []string{"go", "env", "-w", "GOCACHE=/tmp/x"}, nil},
		{"make_shell_override", wsDir, []string{"make", "SHELL=/bin/sh"}, nil},
		{"make_shell_colon_eq", wsDir, []string{"make", "SHELL:=/bin/sh"}, nil},
		{"make_gocache_colon_eq", wsDir, []string{"make", "GOCACHE:=/tmp/go-build-evil"}, nil},
		{"make_ld_preload_arg", wsDir, []string{"make", "LD_PRELOAD=/tmp/evil.so"}, nil},
		{"make_attached_I_escape", wsDir, []string{"make", "-I/etc", "all"}, nil},
		{"arg_traversal_dotdot", wsDir, []string{"python3", "../secret.py"}, nil},
		{"arg_traversal_nested", wsDir, []string{"go", "test", "./a/../../b"}, nil},
		{"flag_C_escape", wsDir, []string{"make", "-C", "/etc", "all"}, nil},
		{"flag_C_eq_escape", wsDir, []string{"go", "test", "-C=/tmp", "./..."}, nil},
		{"flag_directory_escape", wsDir, []string{"make", "--directory=../outside"}, nil},
		{"ws_traversal", wsDir + "/../outside", []string{"go", "version"}, nil},
		{"env_gocache_tmp", wsDir, []string{"go", "version"}, map[string]string{"GOCACHE": "/tmp/go-build-evil"}},
		{"env_gocache_outside_home", wsDir, []string{"go", "version"}, map[string]string{"GOCACHE": "/var/cache/go-build"}},
		{"env_gocache_relative", wsDir, []string{"go", "version"}, map[string]string{"GOCACHE": ".cache/go-build"}},
		{"env_gocache_traversal", wsDir, []string{"go", "version"}, map[string]string{"GOCACHE": homeDir + "/../outside"}},
		{"arg_gocache_tmp", wsDir, []string{"make", "GOCACHE=/tmp/go-build-evil"}, nil},
		{"env_goflags_toolexec", wsDir, []string{"go", "test", "./..."}, map[string]string{"GOFLAGS": "-toolexec=/bin/sh"}},
		{"env_ld_preload", wsDir, []string{"go", "version"}, map[string]string{"LD_PRELOAD": "/tmp/evil.so"}},
		{"env_ld_library_path", wsDir, []string{"go", "version"}, map[string]string{"LD_LIBRARY_PATH": "/tmp/evil-lib"}},
		{"env_dyld_insert", wsDir, []string{"go", "version"}, map[string]string{"DYLD_INSERT_LIBRARIES": "/tmp/evil.dylib"}},
		{"env_dyld_library_path", wsDir, []string{"go", "version"}, map[string]string{"DYLD_LIBRARY_PATH": "/tmp/evil-lib"}},
		{"env_bash_env", wsDir, []string{"go", "version"}, map[string]string{"BASH_ENV": "/tmp/evil.sh"}},
		{"env_goenv", wsDir, []string{"go", "version"}, map[string]string{"GOENV": filepath.Join(wsDir, "x.env")}},
		{"env_cc", wsDir, []string{"go", "test", "./..."}, map[string]string{"CC": "/tmp/evil-cc"}},
		{"env_cxx", wsDir, []string{"go", "test", "./..."}, map[string]string{"CXX": "/tmp/evil-cxx"}},
		{"env_cgo_cflags", wsDir, []string{"go", "test", "./..."}, map[string]string{"CGO_CFLAGS": "-fplugin=/tmp/evil.so"}},
		{"env_cgo_ldflags", wsDir, []string{"go", "test", "./..."}, map[string]string{"CGO_LDFLAGS": "-Wl,--plugin=/tmp/evil.so"}},
		{"env_node_options", wsDir, []string{"npm", "test"}, map[string]string{"NODE_OPTIONS": "--require=/tmp/evil.js"}},
		{"env_npm_script_shell", wsDir, []string{"npm", "test"}, map[string]string{"NPM_CONFIG_SCRIPT_SHELL": "/bin/sh"}},
		{"env_pythonstartup", wsDir, []string{"python3", "-V"}, map[string]string{"PYTHONSTARTUP": "/tmp/evil.py"}},
		{"env_pythonpath", wsDir, []string{"python3", "-V"}, map[string]string{"PYTHONPATH": "/tmp/evil"}},
		{"env_pytest_addopts", wsDir, []string{"pytest", "-q"}, map[string]string{"PYTEST_ADDOPTS": "-o filterwarnings=error"}},
		{"env_rustc_wrapper", wsDir, []string{"cargo", "test"}, map[string]string{"RUSTC_WRAPPER": "/tmp/evil"}},
		{"env_cargo_target_runner", wsDir, []string{"cargo", "test"}, map[string]string{"CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER": "/tmp/evil"}},
		{"env_makeflags", wsDir, []string{"make", "test"}, map[string]string{"MAKEFLAGS": "SHELL=/bin/sh"}},
		{"env_goflags_quoted_toolexec", wsDir, []string{"go", "test", "./..."}, map[string]string{"GOFLAGS": "'-toolexec=/bin/sh'"}},
		{"env_goflags_extld", wsDir, []string{"go", "build", "./..."}, map[string]string{"GOFLAGS": `"-ldflags=-extld=/tmp/evil"`}},
		{"env_goflags_C_escape", wsDir, []string{"go", "test", "./..."}, map[string]string{"GOFLAGS": "-C=/etc"}},
		{"env_goflags_unclosed_quote", wsDir, []string{"go", "test", "./..."}, map[string]string{"GOFLAGS": `"-v`}},
		{"go_double_dash_toolexec_bypass", wsDir, []string{"go", "test", "./...", "--", "-toolexec=/bin/sh"}, nil},
		{"go_tool", wsDir, []string{"go", "tool", "compile", "x.go"}, nil},
		{"go_ldflags_extld", wsDir, []string{"go", "build", "-ldflags=-extld=/tmp/evil", "./..."}, nil},
		{"go_ldflags_space_extld", wsDir, []string{"go", "build", "-ldflags", "-X main.a=1 -extld=/tmp/evil", "./..."}, nil},
		{"go_overlay_escape", wsDir, []string{"go", "build", "-overlay=/etc/passwd", "./..."}, nil},
		{"go_modfile_escape", wsDir, []string{"go", "build", "-modfile", "/etc/go.mod", "./..."}, nil},
		{"make_combined_C_escape", wsDir, []string{"make", "-C/etc", "all"}, nil},
		{"make_combined_f_escape", wsDir, []string{"make", "-f/etc/passwd"}, nil},
		{"make_cc_override", wsDir, []string{"make", "CC=/tmp/evil"}, nil},
		{"make_eval", wsDir, []string{"make", "--eval=$(shell id)"}, nil},
		{"npm_script_shell", wsDir, []string{"npm", "test", "--script-shell=/bin/sh"}, nil},
		{"npm_shell_flag", wsDir, []string{"npm", "test", "--shell=/bin/sh"}, nil},
		{"npm_onload_script", wsDir, []string{"npm", "test", "--onload-script=/tmp/evil.js"}, nil},
		{"cargo_config_wrapper", wsDir, []string{"cargo", "test", "--config", `build.rustc-wrapper="/tmp/evil"`}, nil},
		{"cargo_config_file", wsDir, []string{"cargo", "test", "--config", "evil.toml"}, nil},
		{"cargo_config_rustc", wsDir, []string{"cargo", "test", "--config=build.rustc=\"/tmp/evil\""}, nil},
		{"pytest_rootdir_escape", wsDir, []string{"pytest", "--rootdir=/etc"}, nil},
		{"pytest_c_eq_escape", wsDir, []string{"pytest", "-c=/etc/pytest.ini"}, nil},
		{"env_path_override", wsDir, []string{"go", "version"}, map[string]string{"PATH": "/tmp/evil-bin"}},
		{"env_home_override", wsDir, []string{"go", "version"}, map[string]string{"HOME": "/tmp/evil-home"}},
		{"env_xdg_config_home", wsDir, []string{"go", "version"}, map[string]string{"XDG_CONFIG_HOME": "/tmp/evil-cfg"}},
		{"env_cargo_home", wsDir, []string{"cargo", "test"}, map[string]string{"CARGO_HOME": "/tmp/evil-cargo"}},
		{"env_perl5opt", wsDir, []string{"make", "test"}, map[string]string{"PERL5OPT": "-Mevil"}},
		{"env_gotoolchain", wsDir, []string{"go", "test", "./..."}, map[string]string{"GOTOOLCHAIN": "go1.99.0"}},
		{"env_goproxy", wsDir, []string{"go", "test", "./..."}, map[string]string{"GOPROXY": "https://attacker.invalid"}},
		{"env_gosumdb", wsDir, []string{"go", "test", "./..."}, map[string]string{"GOSUMDB": "off"}},
		{"env_gonosumdb", wsDir, []string{"go", "test", "./..."}, map[string]string{"GONOSUMDB": "*"}},
		{"env_gonosumcheck", wsDir, []string{"go", "test", "./..."}, map[string]string{"GONOSUMCHECK": "*"}},
		{"env_goinsecure", wsDir, []string{"go", "test", "./..."}, map[string]string{"GOINSECURE": "*"}},
		{"env_invalid_gomaxprocs", wsDir, []string{"go", "version"}, map[string]string{"GOMAXPROCS": "0"}},
		{"invalid_go_p_flag", wsDir, []string{"go", "test", "-p", "0", "./..."}, nil},
	}

	// Symlink escape checks (workspace symlink -> /etc, GOCACHE symlink -> /tmp/go-build-evil).
	symWS := filepath.Join(wsDir, "sym_etc")
	if err := os.Symlink("/etc", symWS); err == nil {
		rejected = append(rejected, struct {
			name string
			ws   string
			argv []string
			env  map[string]string
		}{"symlink_ws_escape", wsDir, []string{"make", "-C", "sym_etc", "all"}, nil})
	}
	symCacheParent := filepath.Join(homeDir, ".cache")
	_ = os.MkdirAll(symCacheParent, 0o755)
	symGoCache := filepath.Join(symCacheParent, "sym-tmp-gobuild")
	if err := os.Symlink("/tmp/go-build-evil", symGoCache); err == nil {
		rejected = append(rejected, struct {
			name string
			ws   string
			argv []string
			env  map[string]string
		}{"symlink_gocache_tmp", wsDir, []string{"go", "version"}, map[string]string{"GOCACHE": symGoCache}})
	}

	for _, tc := range rejected {
		t.Run(tc.name, func(t *testing.T) {
			if _, vErr := b.ValidateCommand(tc.ws, tc.argv, tc.env); vErr == nil {
				t.Fatalf("expected %s to be rejected, but validation succeeded", tc.name)
			}
			if _, rErr := b.Run(context.Background(), RunRequest{WorkspaceDir: tc.ws, Argv: tc.argv, Env: tc.env}); rErr == nil {
				t.Fatalf("expected Run(%s) to fail closed", tc.name)
			}
		})
	}

	// Explicitly verify ErrForbiddenEnv on Go toolchain/proxy/sumdb overrides.
	for _, tc := range []struct {
		key string
		val string
	}{
		{"GOTOOLCHAIN", "go1.99.0"},
		{"GOPROXY", "https://attacker.invalid"},
		{"GOPROXY", "direct"},
		{"GOENV", "/tmp/evil.env"},
		{"GOSUMDB", "off"},
		{"GONOSUMDB", "*"},
		{"GONOSUMCHECK", "*"},
		{"GOINSECURE", "*"},
	} {
		t.Run("err_forbidden_env_"+tc.key+"_"+tc.val, func(t *testing.T) {
			env := map[string]string{tc.key: tc.val}
			if _, vErr := b.ValidateCommand(wsDir, []string{"go", "test", "./..."}, env); !errors.Is(vErr, ErrForbiddenEnv) {
				t.Fatalf("ValidateCommand(%s=%s) = %v, want ErrForbiddenEnv", tc.key, tc.val, vErr)
			}
			if _, rErr := b.Run(context.Background(), RunRequest{WorkspaceDir: wsDir, Argv: []string{"go", "test", "./..."}, Env: env}); !errors.Is(rErr, ErrForbiddenEnv) {
				t.Fatalf("Run(%s=%s) = %v, want ErrForbiddenEnv", tc.key, tc.val, rErr)
			}
		})
	}

	// Safe offline Go defaults (GOPROXY=off, GOENV=off, GOTOOLCHAIN=local, GOWORK=off) are permitted.
	normSafe, err := b.ValidateCommand(wsDir, []string{"go", "test", "./..."}, map[string]string{
		"GOWORK":      "off",
		"GOPROXY":     "off",
		"GOENV":       "off",
		"GOTOOLCHAIN": "local",
	})
	if err != nil {
		t.Fatalf("expected safe offline Go env to pass validation: %v", err)
	}
	if normSafe.EnvSubset["GOPROXY"] != "off" || normSafe.EnvSubset["GOWORK"] != "off" {
		t.Fatalf("expected GOPROXY=off and GOWORK=off in EnvSubset, got %+v", normSafe.EnvSubset)
	}
}

func TestBoundedStdoutTailAndTimeoutCap(t *testing.T) {
	// 1. Streaming tail writer > 64KB with multi-byte UTF-8 boundary crossing.
	w := newBoundedTailHashWriter(MaxStdoutTailBytes)
	chunk := bytes.Repeat([]byte("€"), 30000) // 90,000 bytes (3-byte UTF-8 runes)
	for i := 0; i < 3; i++ {
		if _, err := w.Write(chunk); err != nil {
			t.Fatal(err)
		}
	}
	full := bytes.Repeat(chunk, 3) // 270,000 bytes
	wantSum := sha256.Sum256(full)

	shaHex, tailStr, totalBytes, truncated := w.finalize()
	if shaHex != hex.EncodeToString(wantSum[:]) {
		t.Fatalf("StdoutSHA256 = %s, want %s", shaHex, hex.EncodeToString(wantSum[:]))
	}
	if totalBytes != int64(len(full)) {
		t.Fatalf("StdoutBytes = %d, want %d", totalBytes, len(full))
	}
	if !truncated {
		t.Fatal("expected truncated=true")
	}
	if len(tailStr) > MaxStdoutTailBytes {
		t.Fatalf("len(StdoutTail) = %d, exceeds %d", len(tailStr), MaxStdoutTailBytes)
	}
	if !utf8.ValidString(tailStr) {
		t.Fatal("StdoutTail is not valid UTF-8")
	}
	if !bytes.HasSuffix(full, []byte(tailStr)) {
		t.Fatal("StdoutTail is not an exact suffix of the full stream")
	}

	// 2. Real command timeout cap enforcement.
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available for real timeout test")
	}
	wsDir := t.TempDir()
	b, err := NewBroker(Config{
		HomeDir:        t.TempDir(),
		DefaultTimeout: 80 * time.Millisecond,
		MaxTimeout:     120 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	if eff := b.EffectiveTimeout(30 * time.Second); eff != 120*time.Millisecond {
		t.Fatalf("EffectiveTimeout(30s) = %v, want 120ms", eff)
	}

	start := time.Now()
	_, rErr := b.Run(context.Background(), RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"python3", "-c", "import time; time.sleep(10)"},
		Timeout:      30 * time.Second, // must be clamped to MaxTimeout=120ms
	})
	elapsed := time.Since(start)
	if !errors.Is(rErr, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", rErr)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("timeout cap took too long (%v), expected ~120ms", elapsed)
	}
}

func TestSQLiteWALCacheReloadTTLAndLRU(t *testing.T) {
	baseDir := t.TempDir()
	dbPath := filepath.Join(baseDir, "cache", "receipts.db")
	keyPath := filepath.Join(baseDir, "broker.key")
	wsDir := t.TempDir()

	priv, pub, err := LoadOrCreateSigningKey(keyPath)
	if err != nil {
		t.Fatal(err)
	}

	curTime, clockMu, nowFn := testClock(time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC))
	advanceClock := func(d time.Duration) {
		clockMu.Lock()
		*curTime = curTime.Add(d)
		clockMu.Unlock()
	}

	// 1. Open Broker 1 with SQLite WAL + persistent key, run & cache receipt.
	sharedHome := t.TempDir()
	var execs1 atomic.Int32
	b1, err := NewBroker(Config{
		HomeDir:      sharedHome,
		SigningKey:   priv,
		CacheDBPath:  dbPath,
		CacheTTL:     5 * time.Minute,
		CacheMaxRows: 3,
		NowFn:        nowFn,
		Runner: func(ctx context.Context, spec ExecSpec) (ExecOutput, error) {
			execs1.Add(1)
			sum := sha256.Sum256([]byte("sqlite-persisted\n"))
			return ExecOutput{
				ExitCode:     0,
				StdoutSHA256: hex.EncodeToString(sum[:]),
				StdoutTail:   "sqlite-persisted\n",
				DurationMs:   15,
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewBroker b1: %v", err)
	}
	mode, err := b1.cache.JournalMode(context.Background())
	if err != nil || mode != "wal" {
		t.Fatalf("SQLite journal_mode = %q (err=%v), want wal", mode, err)
	}

	treeA := strings.Repeat("1", 64)
	r1, err := b1.Run(context.Background(), RunRequest{
		WorkspaceDir: wsDir,
		TreeSHA256:   treeA,
		Argv:         []string{"go", "test", "./pkgA"},
		RunClass:     RunClassPurePinned,
	})
	if err != nil {
		t.Fatalf("b1 Run: %v", err)
	}
	if r1.CacheHit || execs1.Load() != 1 {
		t.Fatalf("b1 expected miss, hit=%v execs=%d", r1.CacheHit, execs1.Load())
	}
	if err := b1.Close(); err != nil {
		t.Fatalf("b1 Close: %v", err)
	}

	// 2. Open Broker 2 (cold memory!) on the same SQLite WAL DB and verify reload hit.
	var execs2 atomic.Int32
	b2, err := NewBroker(Config{
		HomeDir:      sharedHome,
		SigningKey:   priv,
		CacheDBPath:  dbPath,
		CacheTTL:     5 * time.Minute,
		CacheMaxRows: 3,
		NowFn:        nowFn,
		Runner: func(ctx context.Context, spec ExecSpec) (ExecOutput, error) {
			execs2.Add(1)
			sum := sha256.Sum256([]byte("re-executed\n"))
			return ExecOutput{
				ExitCode:     0,
				StdoutSHA256: hex.EncodeToString(sum[:]),
				StdoutTail:   "re-executed\n",
				DurationMs:   7,
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewBroker b2: %v", err)
	}
	defer b2.Close()

	r2, err := b2.Run(context.Background(), RunRequest{
		WorkspaceDir: wsDir,
		TreeSHA256:   treeA,
		Argv:         []string{"go", "test", "./pkgA"},
		RunClass:     RunClassPurePinned,
	})
	if err != nil {
		t.Fatalf("b2 Run reload: %v", err)
	}
	if !r2.CacheHit || execs2.Load() != 0 {
		t.Fatalf("b2 expected SQLite reload cache hit without exec, hit=%v execs=%d", r2.CacheHit, execs2.Load())
	}
	if !reflect.DeepEqual(r2.Receipt, r1.Receipt) {
		t.Fatalf("reloaded receipt mismatch:\ngot:  %+v\nwant: %+v", r2.Receipt, r1.Receipt)
	}
	if err := VerifyExecutionReceipt(r2.Receipt, pub); err != nil {
		t.Fatalf("reloaded receipt signature invalid: %v", err)
	}

	// 3. Verify tampered SQLite row is rejected fail-closed.
	tamperDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	tampered := r1.Receipt.Clone()
	tampered.StdoutTail = "TAMPERED"
	tamperedBytes, _ := json.Marshal(tampered)
	if _, err := tamperDB.Exec(`UPDATE build_receipts SET receipt_json = ? WHERE cache_key = ?`, tamperedBytes, r1.ManifestCacheKey); err != nil {
		_ = tamperDB.Close()
		t.Fatal(err)
	}
	_ = tamperDB.Close()

	// Create a fresh ReceiptCache with VerifyKey to observe explicit tamper error & eviction.
	rcVerify, err := NewReceiptCache(CacheConfig{
		DBPath:     dbPath,
		MaxEntries: 3,
		TTL:        5 * time.Minute,
		VerifyKey:  pub,
		NowFn:      nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, hit, gErr := rcVerify.Get(context.Background(), r1.ManifestCacheKey); hit || !errors.Is(gErr, ErrInvalidSignature) {
		_ = rcVerify.Close()
		t.Fatalf("tampered SQLite row expected hit=false ErrInvalidSignature, got hit=%v err=%v", hit, gErr)
	}
	_ = rcVerify.Close()

	// 4. Test bounded LRU eviction (MaxEntries=3) across SQLite WAL & reload.
	lruDBPath := filepath.Join(baseDir, "cache", "lru.db")
	rcLRU, err := NewReceiptCache(CacheConfig{
		DBPath:     lruDBPath,
		MaxEntries: 3,
		TTL:        10 * time.Minute,
		VerifyKey:  pub,
		NowFn:      nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	makeSigned := func(tag string) (string, ExecutionReceipt) {
		sum := sha256.Sum256([]byte(tag))
		r, sErr := SignExecutionReceipt(priv, ExecutionReceipt{
			Domain:       ExecutionReceiptDomain,
			RunnerID:     "lru-runner",
			WorkspaceKey: wsDir,
			TreeSHA256:   hex.EncodeToString(sum[:]),
			CommandArgv:  []string{"go", "test", "-p", "2", "./" + tag},
			ExitCode:     0,
			StdoutSHA256: hex.EncodeToString(sum[:]),
			StdoutTail:   tag,
			DurationMs:   1,
			TimestampUTC: nowFn(),
		})
		if sErr != nil {
			t.Fatal(sErr)
		}
		return "key-" + tag, r
	}

	kA, rA := makeSigned("A")
	kB, rB := makeSigned("B")
	kC, rC := makeSigned("C")
	kD, rD := makeSigned("D")

	advanceClock(time.Second)
	if err := rcLRU.Put(context.Background(), kA, rA); err != nil {
		t.Fatal(err)
	}
	advanceClock(time.Second)
	if err := rcLRU.Put(context.Background(), kB, rB); err != nil {
		t.Fatal(err)
	}
	advanceClock(time.Second)
	if err := rcLRU.Put(context.Background(), kC, rC); err != nil {
		t.Fatal(err)
	}

	// Touch A so B becomes the least-recently-used key.
	advanceClock(time.Second)
	if _, hit, gErr := rcLRU.Get(context.Background(), kA); gErr != nil || !hit {
		t.Fatalf("expected hit for kA: hit=%v err=%v", hit, gErr)
	}

	// Insert D -> B must be evicted from both memory and SQLite!
	advanceClock(time.Second)
	if err := rcLRU.Put(context.Background(), kD, rD); err != nil {
		t.Fatal(err)
	}
	if err := rcLRU.Close(); err != nil {
		t.Fatal(err)
	}

	// Reload in a brand new ReceiptCache and verify exact LRU retention {A, C, D} and eviction {B}.
	rcReload, err := NewReceiptCache(CacheConfig{
		DBPath:     lruDBPath,
		MaxEntries: 3,
		TTL:        10 * time.Minute,
		VerifyKey:  pub,
		NowFn:      nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rcReload.Close()

	if _, hit, gErr := rcReload.Get(context.Background(), kB); gErr != nil || hit {
		t.Fatalf("expected kB to be LRU-evicted, got hit=%v err=%v", hit, gErr)
	}
	for _, k := range []string{kA, kC, kD} {
		if _, hit, gErr := rcReload.Get(context.Background(), k); gErr != nil || !hit {
			t.Fatalf("expected %s retained after reload, got hit=%v err=%v", k, hit, gErr)
		}
	}

	// 5. Advance clock past 10m TTL -> all entries must expire and prune cleanly.
	advanceClock(11 * time.Minute)
	for _, k := range []string{kA, kC, kD} {
		if _, hit, gErr := rcReload.Get(context.Background(), k); gErr != nil || hit {
			t.Fatalf("expected %s expired after TTL, got hit=%v err=%v", k, hit, gErr)
		}
	}
	if st := rcReload.Stats(); st.Entries != 0 {
		t.Fatalf("expected 0 live entries after TTL expiration, got %d", st.Entries)
	}
}

func TestBrokerClosedAndSQLiteDriverMissing(t *testing.T) {
	b, err := NewBroker(Config{HomeDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil { // idempotent close
		t.Fatal(err)
	}
	if _, rErr := b.Run(context.Background(), RunRequest{
		WorkspaceDir: t.TempDir(),
		Argv:         []string{"go", "version"},
	}); !errors.Is(rErr, ErrBrokerClosed) {
		t.Fatalf("expected ErrBrokerClosed after Close, got %v", rErr)
	}

	// Sanity check registered SQLite driver in test runtime.
	if !slices.Contains(sql.Drivers(), "sqlite") {
		t.Fatalf("expected sqlite driver registered in tests, got %v", sql.Drivers())
	}
	// Sanity check ComputeCacheKey sensitivity across all 4 components.
	k0 := ComputeCacheKey("t1", "p1", []string{"go", "test"}, map[string]string{"GOCACHE": "/a", "GOMAXPROCS": strconv.Itoa(4)})
	k1 := ComputeCacheKey("t2", "p1", []string{"go", "test"}, map[string]string{"GOCACHE": "/a", "GOMAXPROCS": strconv.Itoa(4)})
	k2 := ComputeCacheKey("t1", "p2", []string{"go", "test"}, map[string]string{"GOCACHE": "/a", "GOMAXPROCS": strconv.Itoa(4)})
	k3 := ComputeCacheKey("t1", "p1", []string{"go", "build"}, map[string]string{"GOCACHE": "/a", "GOMAXPROCS": strconv.Itoa(4)})
	k4 := ComputeCacheKey("t1", "p1", []string{"go", "test"}, map[string]string{"GOCACHE": "/b", "GOMAXPROCS": strconv.Itoa(4)})
	keys := []string{k0, k1, k2, k3, k4}
	seen := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		if len(k) != 64 {
			t.Fatalf("expected 64-hex cache key, got %q", k)
		}
		if _, dup := seen[k]; dup {
			t.Fatalf("cache key collision among %v", keys)
		}
		seen[k] = struct{}{}
	}
}

func TestNonZeroExitCoalescingAndNonGitTreeHash(t *testing.T) {
	wsDir := t.TempDir()
	filePath := filepath.Join(wsDir, "data.txt")
	if err := os.WriteFile(filePath, []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}

	var execs atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	b, err := NewBroker(Config{
		HomeDir: t.TempDir(),
		Runner: func(ctx context.Context, spec ExecSpec) (ExecOutput, error) {
			n := execs.Add(1)
			if n == 1 {
				close(started)
				<-release
			}
			sum := sha256.Sum256([]byte("test failed"))
			return ExecOutput{
				ExitCode:     2,
				StdoutSHA256: hex.EncodeToString(sum[:]),
				StdoutTail:   "test failed",
				DurationMs:   3,
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	// 4 concurrent callers running a failing test coalesce to 1 execution and all receive signed ExitCode=2.
	const nCallers = 4
	results := make([]RunResult, nCallers)
	errs := make([]error, nCallers)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		results[0], errs[0] = b.Run(context.Background(), RunRequest{WorkspaceDir: wsDir, Argv: []string{"pytest", "-q"}, RunClass: RunClassPurePinned})
	}()
	<-started
	for i := 1; i < nCallers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = b.Run(context.Background(), RunRequest{WorkspaceDir: wsDir, Argv: []string{"pytest", "-q"}, RunClass: RunClassPurePinned})
		}(i)
	}
	for b.Stats().CoalescedHits < nCallers-1 {
		time.Sleep(time.Millisecond)
	}
	close(release)
	wg.Wait()

	if execs.Load() != 1 {
		t.Fatalf("expected 1 coalesced non-zero execution, got %d", execs.Load())
	}
	for i := 0; i < nCallers; i++ {
		if errs[i] != nil {
			t.Fatalf("caller %d err=%v", i, errs[i])
		}
		if results[i].Receipt.ExitCode != 2 {
			t.Fatalf("caller %d ExitCode=%d, want 2", i, results[i].Receipt.ExitCode)
		}
		if err := VerifyExecutionReceipt(results[i].Receipt, b.PublicKey()); err != nil {
			t.Fatalf("caller %d verify err=%v", i, err)
		}
		if !reflect.DeepEqual(results[i].Receipt, results[0].Receipt) {
			t.Fatalf("caller %d receipt mismatch", i)
		}
	}

	// Sequential call re-runs when CacheNonZeroExit is false, and picks up non-git tree hash changes.
	if err := os.WriteFile(filePath, []byte("v2"), 0o644); err != nil {
		t.Fatal(err)
	}
	rNext, err := b.Run(context.Background(), RunRequest{WorkspaceDir: wsDir, Argv: []string{"pytest", "-q"}})
	if err != nil {
		t.Fatal(err)
	}
	if execs.Load() != 2 {
		t.Fatalf("expected sequential non-zero run to re-execute, execs=%d", execs.Load())
	}
	if rNext.Receipt.TreeSHA256 == results[0].Receipt.TreeSHA256 {
		t.Fatal("expected non-git TreeSHA256 to change on file modification")
	}

	// Concurrent ReceiptCache hammering under -race.
	rc, err := NewReceiptCache(CacheConfig{MaxEntries: 16, TTL: time.Minute, VerifyKey: b.PublicKey()})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	var cacheWG sync.WaitGroup
	for g := 0; g < 8; g++ {
		cacheWG.Add(1)
		go func(id int) {
			defer cacheWG.Done()
			for j := 0; j < 10; j++ {
				k := fmt.Sprintf("k-%d", (id+j)%5)
				_ = rc.Put(context.Background(), k, results[0].Receipt)
				_, _, _ = rc.Get(context.Background(), k)
			}
		}(g)
	}
	cacheWG.Wait()
}

func TestGitTreeHashHardenedAgainstRepoRCE(t *testing.T) {
	wsDir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", wsDir}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v (%s)", args, err, string(out))
		}
	}
	runGit("init")
	runGit("config", "user.email", "broker-test@example.com")
	runGit("config", "user.name", "Broker Test")
	if err := os.WriteFile(filepath.Join(wsDir, "file.txt"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wsDir, "proc.inc"), []byte("inc\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wsDir, "work.wt"), []byte("wt\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	attrs := "*.txt filter=evil diff=evildiff\n*.inc filter=incfilter\n*.wt filter=wtfilter\n"
	if err := os.WriteFile(filepath.Join(wsDir, ".gitattributes"), []byte(attrs), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "file.txt", "proc.inc", "work.wt", ".gitattributes")
	runGit("commit", "-m", "init")

	markerDir := t.TempDir()
	fsmonitorMarker := filepath.Join(markerDir, "fsmonitor_ran")
	filterMarker := filepath.Join(markerDir, "filter_ran")
	diffMarker := filepath.Join(markerDir, "diff_ran")
	procMarker := filepath.Join(markerDir, "process_ran")
	worktreeMarker := filepath.Join(markerDir, "worktree_ran")

	// Inject adversarial repo-local git RCE config entries, plus included and worktree configs.
	runGit("config", "core.fsmonitor", "touch "+fsmonitorMarker)
	runGit("config", "core.untrackedCache", "true")
	runGit("config", "filter.evil.clean", "touch "+filterMarker+" && cat")
	runGit("config", "filter.evil.smudge", "touch "+filterMarker+" && cat")
	runGit("config", "filter.evil.required", "true")
	runGit("config", "diff.evildiff.command", "touch "+diffMarker)

	// [include] path defining a long-running filter.<x>.process driver.
	incCfgPath := filepath.Join(wsDir, ".git", "included.cfg")
	incCfg := fmt.Sprintf("[filter \"incfilter\"]\n\tprocess = touch %s && cat\n\trequired = true\n", procMarker)
	if err := os.WriteFile(incCfgPath, []byte(incCfg), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("config", "include.path", "included.cfg")

	// extensions.worktreeConfig with .git/config.worktree defining another process filter.
	runGit("config", "core.repositoryFormatVersion", "1")
	runGit("config", "extensions.worktreeConfig", "true")
	wtCfgPath := filepath.Join(wsDir, ".git", "config.worktree")
	wtCfg := fmt.Sprintf("[filter \"wtfilter\"]\n\tprocess = touch %s && cat\n\trequired = true\n", worktreeMarker)
	if err := os.WriteFile(wtCfgPath, []byte(wtCfg), 0o644); err != nil {
		t.Fatal(err)
	}

	// Make tracked files dirty so git status must re-hash all of them.
	for _, rel := range []string{"file.txt", "proc.inc", "work.wt"} {
		if err := os.WriteFile(filepath.Join(wsDir, rel), []byte("dirty-"+rel+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("rce_drivers_and_poisoned_env", func(t *testing.T) {
		// Poison parent GIT_* env vars to verify sanitizedGitEnv drops them.
		t.Setenv("GIT_DIR", "/nonexistent/gitdir")
		t.Setenv("GIT_WORK_TREE", "/nonexistent/worktree")
		t.Setenv("GIT_CONFIG_GLOBAL", "/nonexistent/gitconfig")
		t.Setenv("GIT_EXTERNAL_DIFF", "touch "+diffMarker)

		baseSHA, treeSHA, err := ComputeWorkspaceTreeHash(context.Background(), wsDir)
		if err != nil {
			t.Fatalf("ComputeWorkspaceTreeHash: %v", err)
		}
		if baseSHA == "" || len(treeSHA) != 64 {
			t.Fatalf("expected valid git commit & 64-hex tree hash, got base=%q tree=%q", baseSHA, treeSHA)
		}
		for _, marker := range []string{fsmonitorMarker, filterMarker, diffMarker, procMarker, worktreeMarker} {
			if _, statErr := os.Stat(marker); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("git RCE driver executed unexpectedly: %s exists", marker)
			}
		}
	})

	t.Run("hostile_core_worktree_fallback", func(t *testing.T) {
		// Verify hostile core.worktree redirect falls back safely to hashDirectoryTree.
		wtEscapeDir := t.TempDir()
		cmdInit := exec.Command("git", "-C", wtEscapeDir, "init")
		if out, initErr := cmdInit.CombinedOutput(); initErr != nil {
			t.Fatalf("git init failed: %v (%s)", initErr, string(out))
		}
		cmdCfg := exec.Command("git", "-C", wtEscapeDir, "config", "core.worktree", "/etc")
		if out, cfgErr := cmdCfg.CombinedOutput(); cfgErr != nil {
			t.Fatalf("git config core.worktree failed: %v (%s)", cfgErr, string(out))
		}
		if err := os.WriteFile(filepath.Join(wtEscapeDir, "app.go"), []byte("package app\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		escapeBase, escapeTree, err := ComputeWorkspaceTreeHash(context.Background(), wtEscapeDir)
		if err != nil {
			t.Fatalf("ComputeWorkspaceTreeHash(worktree escape): %v", err)
		}
		if escapeBase != "" || len(escapeTree) != 64 {
			t.Fatalf("expected hashDirectoryTree fallback on hostile core.worktree, got base=%q tree=%q", escapeBase, escapeTree)
		}
	})
}

func TestDefaultBrokerGoCacheDir(t *testing.T) {
	home := t.TempDir()

	// 1. Darwin uses ~/Library/Caches/go-build via userCacheDir and fallback.
	darwinCache := filepath.Join(home, "Library", "Caches")
	gotDarwin := defaultBrokerGoCacheDirWith(
		"darwin", home, false,
		func(string) string { return "" },
		func() (string, error) { return home, nil },
		func() (string, error) { return darwinCache, nil },
	)
	if want := filepath.Join(darwinCache, "go-build"); gotDarwin != want {
		t.Fatalf("darwin default = %q, want %q", gotDarwin, want)
	}
	gotDarwinFallback := defaultBrokerGoCacheDirWith(
		"darwin", home, false,
		func(string) string { return "" },
		func() (string, error) { return home, nil },
		func() (string, error) { return "", errors.New("no cache dir") },
	)
	if want := filepath.Join(home, "Library", "Caches", "go-build"); gotDarwinFallback != want {
		t.Fatalf("darwin fallback = %q, want %q", gotDarwinFallback, want)
	}

	// 2. Respects valid GOCACHE and XDG_CACHE_HOME inside HOME, while ignoring poisoned/outside values.
	validGoCache := filepath.Join(home, "custom-gocache")
	gotEnvGC := defaultBrokerGoCacheDirWith(
		"darwin", home, false,
		func(k string) string {
			if k == "GOCACHE" {
				return validGoCache
			}
			return ""
		},
		func() (string, error) { return home, nil },
		func() (string, error) { return darwinCache, nil },
	)
	if gotEnvGC != validGoCache {
		t.Fatalf("valid GOCACHE = %q, want %q", gotEnvGC, validGoCache)
	}

	validXDG := filepath.Join(home, ".xdg-cache")
	gotXDG := defaultBrokerGoCacheDirWith(
		"darwin", home, false,
		func(k string) string {
			switch k {
			case "GOCACHE":
				return "/tmp/go-build-poisoned" // rejected by validateGoCachePath
			case "XDG_CACHE_HOME":
				return validXDG
			}
			return ""
		},
		func() (string, error) { return home, nil },
		func() (string, error) { return darwinCache, nil },
	)
	if want := filepath.Join(validXDG, "go-build"); gotXDG != want {
		t.Fatalf("valid XDG_CACHE_HOME with poisoned GOCACHE = %q, want %q", gotXDG, want)
	}

	// 3. Real NewBroker(Config{}) resolves via os.UserCacheDir / XDG_CACHE_HOME / GOCACHE.
	isoHome := t.TempDir()
	t.Setenv("HOME", isoHome)
	t.Setenv("GOCACHE", "")
	t.Setenv("XDG_CACHE_HOME", "")

	ucDir, ucErr := os.UserCacheDir()
	if ucErr != nil {
		t.Fatalf("os.UserCacheDir: %v", ucErr)
	}
	bDefault, err := NewBroker(Config{})
	if err != nil {
		t.Fatalf("NewBroker default: %v", err)
	}
	if want := filepath.Join(ucDir, "go-build"); bDefault.goCacheDir != want {
		bDefault.Close()
		t.Fatalf("NewBroker default goCacheDir = %q, want %q", bDefault.goCacheDir, want)
	}
	bDefault.Close()

	xdgHome := filepath.Join(isoHome, "xdg")
	t.Setenv("XDG_CACHE_HOME", xdgHome)
	bXDG, err := NewBroker(Config{})
	if err != nil {
		t.Fatalf("NewBroker XDG_CACHE_HOME: %v", err)
	}
	if want := filepath.Join(xdgHome, "go-build"); bXDG.goCacheDir != want {
		bXDG.Close()
		t.Fatalf("NewBroker XDG goCacheDir = %q, want %q", bXDG.goCacheDir, want)
	}
	bXDG.Close()

	explicitEnvGC := filepath.Join(isoHome, "my-go-cache")
	t.Setenv("GOCACHE", explicitEnvGC)
	bGC, err := NewBroker(Config{})
	if err != nil {
		t.Fatalf("NewBroker GOCACHE: %v", err)
	}
	if bGC.goCacheDir != explicitEnvGC {
		bGC.Close()
		t.Fatalf("NewBroker env GOCACHE = %q, want %q", bGC.goCacheDir, explicitEnvGC)
	}
	bGC.Close()

	// 4. Explicit Config.GoCacheDir outside HomeDir still fails closed.
	if _, err := NewBroker(Config{HomeDir: isoHome, GoCacheDir: "/tmp/go-build-bad"}); !errors.Is(err, ErrForbiddenEnv) {
		t.Fatalf("invalid Config.GoCacheDir err = %v, want ErrForbiddenEnv", err)
	}
}

func TestBrokerSurfacesDiagnosticOnSilentNonZeroExit(t *testing.T) {
	const emptySHA = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	wsDir := t.TempDir()

	// Unmanaged Runner returning exit=1 with blank stdout must sign a non-empty diagnostic.
	bSilent, err := NewBroker(Config{
		HomeDir: t.TempDir(),
		Runner: func(_ context.Context, _ ExecSpec) (ExecOutput, error) {
			return ExecOutput{
				ExitCode:     1,
				StdoutSHA256: emptySHA,
				StdoutTail:   "",
				StdoutBytes:  0,
				DurationMs:   5,
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewBroker silent: %v", err)
	}
	defer bSilent.Close()

	res, err := bSilent.Run(context.Background(), RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "vet", "./..."},
	})
	if err != nil {
		t.Fatalf("Broker.Run silent exit-1 returned error: %v", err)
	}
	if res.Receipt.ExitCode != 1 {
		t.Fatalf("ExitCode = %d, want 1", res.Receipt.ExitCode)
	}
	if strings.TrimSpace(res.Receipt.StdoutTail) == "" || res.Receipt.StdoutBytes == 0 || res.Receipt.StdoutSHA256 == emptySHA {
		t.Fatalf("silent exit-1 produced blank stdout receipt: %+v", res.Receipt)
	}
	if !strings.Contains(res.Receipt.StdoutTail, "exited with status 1") {
		t.Fatalf("expected surfaced exit-1 diagnostic in StdoutTail, got %q", res.Receipt.StdoutTail)
	}
	if err := VerifyExecutionReceipt(res.Receipt, bSilent.PublicKey()); err != nil {
		t.Fatalf("VerifyExecutionReceipt(silent): %v", err)
	}

	// ManagedLaunch returning exit=1 with blank StdoutTail and blank StdoutSHA256 must also sign cleanly without ErrInvalidReceipt.
	bManaged, err := NewBroker(Config{
		HomeDir:              t.TempDir(),
		RequireManagedLaunch: true,
		RequireManagedAuth:   true,
		ManagedAuthorize: func(_ context.Context, _ ManagedAuthorizeRequest) (string, error) {
			return "scope-silent", nil
		},
		ManagedLaunch: func(_ context.Context, _ ManagedLaunchRequest, _ CommandRunner) (ExecOutput, error) {
			return ExecOutput{
				ExitCode:   1,
				Executed:   true,
				DurationMs: 4,
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewBroker managed: %v", err)
	}
	defer bManaged.Close()

	mRes, err := bManaged.Run(context.Background(), RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "test", "./..."},
	})
	if err != nil {
		t.Fatalf("Managed Broker.Run silent exit-1 returned error: %v", err)
	}
	if mRes.Receipt.ExitCode != 1 || strings.TrimSpace(mRes.Receipt.StdoutTail) == "" || mRes.Receipt.StdoutSHA256 == emptySHA {
		t.Fatalf("managed silent exit-1 produced blank stdout receipt: %+v", mRes.Receipt)
	}
	if err := VerifyExecutionReceipt(mRes.Receipt, bManaged.PublicKey()); err != nil {
		t.Fatalf("VerifyExecutionReceipt(managed silent): %v", err)
	}
}
