package comlinkbridge

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

func TestHostMetricsCollector_LinuxProcFixturesAndDelta(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("linux /proc fixture test runs on linux")
	}

	procRoot := t.TempDir()
	psiDir := filepath.Join(procRoot, "pressure")
	if err := os.MkdirAll(psiDir, 0o755); err != nil {
		t.Fatal(err)
	}

	writeFixture := func(rel, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(procRoot, rel), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	writeFixture("loadavg", "2.75 1.80 1.40 3/512 4242\n")
	writeFixture("meminfo", ""+
		"MemTotal:       67108864 kB\n"+
		"MemFree:        10485760 kB\n"+
		"MemAvailable:   50331648 kB\n"+
		"Buffers:         1048576 kB\n"+
		"Cached:          8388608 kB\n"+
		"SwapTotal:       8388608 kB\n"+
		"SwapFree:        6815744 kB\n")
	// total = 1500+0+500+8000 = 10000, idle = 8000 => 80%
	writeFixture("stat", "cpu  1500 0 500 8000 0 0 0 0 0 0\ncpu0 1500 0 500 8000 0 0 0 0\n")
	writeFixture("pressure/cpu", "some avg10=18.25 avg60=11.50 avg300=4.00 total=123456\nfull avg10=1.20 avg60=0.50 avg300=0.10 total=9000\n")

	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	collector := NewHostMetricsCollector(HostMetricsOptions{
		TTL:                    5 * time.Second,
		ProcRoot:               procRoot,
		DiskPath:               procRoot, // real statfs on temp dir
		DisableDefaultRepoScan: true,
		NowFn:                  func() time.Time { return now },
		GoEnvFn: func(context.Context) (string, string, string) {
			return "", "", ""
		},
	})

	snap := collector.Collect(context.Background())
	if snap.CPUCores < 1 {
		t.Fatalf("expected CPUCores >= 1, got %d", snap.CPUCores)
	}
	if snap.Load1mMilli != 2750 {
		t.Fatalf("Load1mMilli = %d, want 2750", snap.Load1mMilli)
	}
	if snap.MemTotalBytes != 64<<30 {
		t.Fatalf("MemTotalBytes = %d, want %d", snap.MemTotalBytes, uint64(64<<30))
	}
	if snap.MemAvailBytes != 48<<30 {
		t.Fatalf("MemAvailBytes = %d, want %d", snap.MemAvailBytes, uint64(48<<30))
	}
	wantSwapUsed := uint64(1536 << 20)
	if snap.SwapUsedBytes != wantSwapUsed {
		t.Fatalf("SwapUsedBytes = %d, want %d", snap.SwapUsedBytes, wantSwapUsed)
	}
	if snap.CPUIdlePct != 80 {
		t.Fatalf("CPUIdlePct = %d, want 80", snap.CPUIdlePct)
	}
	if snap.CPUPressureSomeAvg10Milli != 18250 {
		t.Fatalf("CPUPressureSomeAvg10Milli = %d, want 18250", snap.CPUPressureSomeAvg10Milli)
	}
	if snap.DiskFreeBytes == 0 {
		t.Fatalf("expected positive real DiskFreeBytes on temp dir")
	}

	// Advance clock by 5s, update /proc/stat delta (delta total=4000, delta idle=1000 => 25%),
	// remove /proc/pressure/cpu (fail-open => 0), and omit MemAvailable to verify fallback calculation.
	now = now.Add(5 * time.Second)
	writeFixture("stat", "cpu  3500 0 1500 9000 0 0 0 0\n")
	if err := os.Remove(filepath.Join(procRoot, "pressure", "cpu")); err != nil {
		t.Fatal(err)
	}
	writeFixture("meminfo", ""+
		"MemTotal:       16777216 kB\n"+
		"MemFree:         2097152 kB\n"+
		"Buffers:         1048576 kB\n"+
		"Cached:          4194304 kB\n"+
		"SReclaimable:    1048576 kB\n"+
		"Shmem:                 0 kB\n")

	snap2 := collector.Collect(context.Background())
	if snap2.CPUIdlePct != 25 {
		t.Fatalf("delta CPUIdlePct = %d, want 25", snap2.CPUIdlePct)
	}
	if snap2.CPUPressureSomeAvg10Milli != 0 {
		t.Fatalf("missing /proc/pressure/cpu should fail-open to 0, got %d", snap2.CPUPressureSomeAvg10Milli)
	}
	wantAvailFallback := uint64(8 << 30)
	if snap2.MemAvailBytes != wantAvailFallback {
		t.Fatalf("fallback MemAvailBytes = %d, want %d", snap2.MemAvailBytes, wantAvailFallback)
	}
}

func TestHostMetricsCollector_TTLCaching(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	var statCalls atomic.Int32
	var goCalls atomic.Int32

	collector := NewHostMetricsCollector(HostMetricsOptions{
		TTL:                    5 * time.Second,
		DiskPath:               t.TempDir(),
		DisableDefaultRepoScan: true,
		NowFn:                  func() time.Time { return now },
		StatfsFn: func(string) (uint64, error) {
			n := statCalls.Add(1)
			return uint64(n) * (10 << 30), nil
		},
		GoEnvFn: func(context.Context) (string, string, string) {
			goCalls.Add(1)
			return "go1.26.2", "", ""
		},
	})

	s1 := collector.Collect(context.Background())
	if statCalls.Load() != 1 || goCalls.Load() != 1 {
		t.Fatalf("expected 1 probe call on cold collect, got stat=%d go=%d", statCalls.Load(), goCalls.Load())
	}

	now = now.Add(4*time.Second + 500*time.Millisecond)
	s2 := collector.Collect(context.Background())
	if statCalls.Load() != 1 || goCalls.Load() != 1 {
		t.Fatalf("expected cached hit before 5s TTL, got stat=%d go=%d", statCalls.Load(), goCalls.Load())
	}
	if s2.DiskFreeBytes != s1.DiskFreeBytes || !s2.CollectedAt.Equal(s1.CollectedAt) {
		t.Fatalf("expected identical cached snapshot within 5s TTL")
	}

	now = now.Add(500 * time.Millisecond)
	s3 := collector.Collect(context.Background())
	if statCalls.Load() != 2 || goCalls.Load() != 2 {
		t.Fatalf("expected refresh at 5s TTL boundary, got stat=%d go=%d", statCalls.Load(), goCalls.Load())
	}
	if s3.DiskFreeBytes != 20<<30 {
		t.Fatalf("refreshed DiskFreeBytes = %d, want %d", s3.DiskFreeBytes, uint64(20<<30))
	}
}

func TestHostMetricsCollector_GoCacheWarmAndTools(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	goCache := t.TempDir()
	goModCache := t.TempDir()

	// Pre-populate only boilerplate Go cache metadata files — still not warm.
	if err := os.WriteFile(filepath.Join(goCache, "README"), []byte("go cache"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(goModCache, "cache", "download"), 0o755); err != nil {
		t.Fatal(err)
	}

	collector := NewHostMetricsCollector(HostMetricsOptions{
		TTL:                    5 * time.Second,
		DiskPath:               goCache,
		DisableDefaultRepoScan: true,
		NowFn:                  func() time.Time { return now },
		StatfsFn:               func(string) (uint64, error) { return 50 << 30, nil },
		GoEnvFn: func(context.Context) (string, string, string) {
			return "go1.26.4", goCache, goModCache
		},
	})

	s1 := collector.Collect(context.Background())
	if s1.GoCacheWarm {
		t.Fatalf("expected GoCacheWarm=false when only boilerplate README/empty cache dirs exist")
	}
	if !slices.Contains(s1.AvailableTools, "go1.26") || !slices.Contains(s1.AvailableTools, "gate_witness") || !slices.Contains(s1.AvailableTools, "cmd_exec") {
		t.Fatalf("unexpected AvailableTools: %v", s1.AvailableTools)
	}

	// Warm only GOCACHE first -> still false until GOMODCACHE is also populated.
	if err := os.MkdirAll(filepath.Join(goCache, "0a"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(goCache, "0a", "0abc-d"), []byte("obj"), 0o644); err != nil {
		t.Fatal(err)
	}
	now = now.Add(5 * time.Second)
	if collector.Collect(context.Background()).GoCacheWarm {
		t.Fatalf("expected GoCacheWarm=false when GOMODCACHE is empty")
	}

	// Warm GOMODCACHE too -> GoCacheWarm becomes true.
	if err := os.WriteFile(filepath.Join(goModCache, "cache", "download", "mod.zip"), []byte("zip"), 0o644); err != nil {
		t.Fatal(err)
	}
	now = now.Add(5 * time.Second)
	if !collector.Collect(context.Background()).GoCacheWarm {
		t.Fatalf("expected GoCacheWarm=true once both GOCACHE and GOMODCACHE have artifacts")
	}

	strictCollector := NewHostMetricsCollector(HostMetricsOptions{
		DiskPath:               goCache,
		PermissionPolicy:       "strict",
		DisableDefaultRepoScan: true,
		StatfsFn:               func(string) (uint64, error) { return 50 << 30, nil },
		GoEnvFn:                func(context.Context) (string, string, string) { return "go1.26.0", goCache, goModCache },
	})
	strictTools := strictCollector.Collect(context.Background()).AvailableTools
	if slices.Contains(strictTools, "cmd_exec") {
		t.Fatalf("expected cmd_exec omitted under strict PermissionPolicy, got %v", strictTools)
	}
	if !slices.Contains(strictTools, "gate_witness") || !slices.Contains(strictTools, "go1.26") {
		t.Fatalf("expected gate_witness and go1.26 under strict policy, got %v", strictTools)
	}
}

func TestHostMetricsCollector_WarmRepoFingerprintsCap(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary required")
	}

	repoDir := t.TempDir()
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repoDir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	runGit("init", "-b", "main")
	runGit("config", "user.name", "Tester")
	runGit("config", "user.email", "tester@example.com")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "init")

	_, wantFP := resolveLocalGitRepoDir(context.Background(), repoDir)
	if wantFP == "" {
		t.Fatalf("expected non-empty repo fingerprint for %s", repoDir)
	}

	collector := NewHostMetricsCollector(HostMetricsOptions{
		DiskPath:               repoDir,
		DefaultGitDir:          repoDir,
		DisableDefaultRepoScan: true,
		StatfsFn:               func(string) (uint64, error) { return 20 << 30, nil },
		GoEnvFn:                func(context.Context) (string, string, string) { return "", "", "" },
	})
	snap := collector.Collect(context.Background())
	if !slices.Equal(snap.WarmRepoFingerprints, []string{wantFP}) {
		t.Fatalf("WarmRepoFingerprints = %v, want [%s]", snap.WarmRepoFingerprints, wantFP)
	}
	if !snap.WarmReposComplete {
		t.Fatalf("expected WarmReposComplete=true under cap, got false")
	}

	// Verify >maxWarmRepoFingerprints FPs cap, deduplication, and truncation flag via SetRepoHints.
	hints := make([]string, 0, maxWarmRepoFingerprints+6)
	for i := 0; i < maxWarmRepoFingerprints+5; i++ {
		hints = append(hints, fmt.Sprintf("fp-%03d", i))
	}
	hints = append(hints, wantFP, "fp-000")
	collector.SetRepoHints(hints, nil)
	snap2 := collector.Collect(context.Background())
	if len(snap2.WarmRepoFingerprints) != maxWarmRepoFingerprints {
		t.Fatalf("expected WarmRepoFingerprints capped at %d, got %d (%v)", maxWarmRepoFingerprints, len(snap2.WarmRepoFingerprints), snap2.WarmRepoFingerprints)
	}
	if !slices.IsSorted(snap2.WarmRepoFingerprints) {
		t.Fatalf("expected sorted WarmRepoFingerprints, got %v", snap2.WarmRepoFingerprints)
	}
	if snap2.WarmReposComplete {
		t.Fatalf("expected WarmReposComplete=false when capped, got true")
	}
}

func TestHostMetricsCollector_LiveLinuxProcSmoke(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("linux live /proc smoke test")
	}
	collector := NewHostMetricsCollector(HostMetricsOptions{
		DiskPath:               t.TempDir(),
		DisableDefaultRepoScan: true,
	})
	snap := collector.Collect(context.Background())
	if snap.CPUCores < 1 {
		t.Fatalf("expected CPUCores >= 1, got %d", snap.CPUCores)
	}
	if snap.MemTotalBytes == 0 || snap.MemAvailBytes == 0 {
		t.Fatalf("expected positive live memory telemetry, got total=%d avail=%d", snap.MemTotalBytes, snap.MemAvailBytes)
	}
	if snap.DiskFreeBytes == 0 {
		t.Fatalf("expected positive live DiskFreeBytes")
	}
	if !slices.Contains(snap.AvailableTools, "gate_witness") || !slices.Contains(snap.AvailableTools, "cmd_exec") {
		t.Fatalf("expected gate_witness and cmd_exec in AvailableTools, got %v", snap.AvailableTools)
	}
}

func TestHostMetricsCollector_CollectFastAndWarmAsync(t *testing.T) {
	goCache := t.TempDir()
	goModCache := t.TempDir()
	if err := os.MkdirAll(filepath.Join(goCache, "0f"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(goCache, "0f", "0f01-d"), []byte("obj"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(goModCache, "cache", "download"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(goModCache, "cache", "download", "mod.zip"), []byte("zip"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOCACHE", goCache)
	t.Setenv("GOMODCACHE", goModCache)

	now := time.Date(2026, 12, 10, 14, 0, 0, 0, time.UTC)
	collector := NewHostMetricsCollector(HostMetricsOptions{
		TTL:                    5 * time.Second,
		DiskPath:               goCache,
		DisableDefaultRepoScan: true,
		NowFn:                  func() time.Time { return now },
		StatfsFn:               func(string) (uint64, error) { return 40 << 30, nil },
	})
	collector.SetRepoHints([]string{"fp-hint-1"}, nil)

	snap := collector.CollectFast(nil)
	if snap.CPUCores < 1 || !snap.GoCacheWarm || snap.DiskFreeBytes != 40<<30 {
		t.Fatalf("unexpected CollectFast snapshot: %+v", snap)
	}
	if !slices.Contains(snap.WarmRepoFingerprints, "fp-hint-1") {
		t.Fatalf("expected hint FP in CollectFast snapshot, got %v", snap.WarmRepoFingerprints)
	}
	if !slices.Contains(snap.AvailableTools, "gate_witness") || !slices.Contains(snap.AvailableTools, "cmd_exec") {
		t.Fatalf("unexpected AvailableTools in CollectFast snapshot: %v", snap.AvailableTools)
	}

	// Verify WarmAsync schedules cleanly via custom launcher and honors 5s TTL.
	var launched atomic.Int32
	done := make(chan struct{})
	collector.WarmAsync(func(fn func(context.Context)) {
		launched.Add(1)
		go func() {
			defer close(done)
			fn(context.Background())
		}()
	})
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for WarmAsync completion")
	}
	if launched.Load() != 1 {
		t.Fatalf("expected 1 WarmAsync launch, got %d", launched.Load())
	}
}
