package comlinkbridge

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge/internal/fedw5"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

func metricsTTLExpired(lastAt, now time.Time, ttl time.Duration) bool {
	res, err := fedw5.TryCheckMetricsTtl(!lastAt.IsZero(), int64(now.Sub(lastAt)), int64(ttl))
	if err != nil {
		return lastAt.IsZero() || now.Sub(lastAt) < 0 || now.Sub(lastAt) >= ttl
	}
	return res != 0
}

const (
	defaultHostMetricsTTL   = 5 * time.Second
	defaultHostRepoTTL      = 60 * time.Second
	defaultGoEnvTTL         = 5 * time.Minute
	defaultHostRepoTimeout  = 3 * time.Second
	maxWarmRepoFingerprints = 64
	maxHostMetricRepoScan   = 128
)

type osHostMetrics struct {
	CPUCores                  int
	Load1mMilli               int64
	CPUIdlePct                int
	CPUPressureSomeAvg10Milli int64
	MemTotalBytes             uint64
	MemAvailBytes             uint64
	SwapUsedBytes             uint64
	DiskFreeBytes             uint64
}

type procStatCPUSample struct {
	valid bool
	total uint64
	idle  uint64
}

// HostMetricsSnapshot captures OS resource telemetry, unified Go cache health,
// advertised execution tools, and warm repository fingerprints.
type HostMetricsSnapshot struct {
	CPUCores                  int
	Load1mMilli               int64
	CPUIdlePct                int
	CPUPressureSomeAvg10Milli int64
	MemTotalBytes             uint64
	MemAvailBytes             uint64
	SwapUsedBytes             uint64
	DiskFreeBytes             uint64
	GoCacheWarm               bool
	WarmRepoFingerprints      []string
	WarmReposComplete         bool
	AvailableTools            []string
	CollectedAt               time.Time
}

// HostMetricsOptions configures HostMetricsCollector TTL caching and test probes.
type HostMetricsOptions struct {
	TTL                    time.Duration // defaults to 5s
	RepoTTL                time.Duration // defaults to 60s
	DiskPath               string
	DefaultGitDir          string
	ExtraRepoDirs          []string
	RepoSearchRoots        []string
	DisableDefaultRepoScan bool
	PermissionPolicy       string
	ProcRoot               string // Linux procfs root override (defaults to "/proc")
	NowFn                  func() time.Time
	StatfsFn               func(path string) (uint64, error)
	GoEnvFn                func(ctx context.Context) (goVersion, goCacheDir, goModCacheDir string)
	RepoFPFn               func(ctx context.Context) []string
}

// HostMetricsCollector gathers and caches local host telemetry (5s TTL) for
// HostCapacity advertisements and ScoreHost local-vs-remote decisions.
type HostMetricsCollector struct {
	opts HostMetricsOptions

	collectMu sync.Mutex
	mu        sync.Mutex

	extraRepoDirs         []string
	extraRepoFPs          []string
	extraRepoFPsTruncated bool
	lastAt                time.Time
	lastSnap              HostMetricsSnapshot
	prevCPU               procStatCPUSample
	lastIdlePct           int
	hasIdlePct            bool

	lastRepoAt           time.Time
	lastRepoFPs          []string
	lastRepoScanComplete bool

	checkedGoBin   bool
	hasGoBin       bool
	lastGoEnvAt    time.Time
	cachedGoVer    string
	cachedGoDir    string
	cachedModDir   string
	warmupInFlight bool
}

// NewHostMetricsCollector creates a 5s-TTL host telemetry collector.
func NewHostMetricsCollector(opts HostMetricsOptions) *HostMetricsCollector {
	if opts.TTL <= 0 {
		opts.TTL = defaultHostMetricsTTL
	}
	if opts.RepoTTL <= 0 {
		opts.RepoTTL = defaultHostRepoTTL
	}
	if !opts.DisableDefaultRepoScan && len(opts.RepoSearchRoots) == 0 {
		opts.RepoSearchRoots = RepoSearchRootsFromEnv()
	}
	return &HostMetricsCollector{
		opts:          opts,
		extraRepoDirs: append([]string(nil), opts.ExtraRepoDirs...),
	}
}

// SetRepoHints records known repository fingerprints and extra candidate dirs
// discovered dynamically by InboundDaemonHandler without invalidating OS TTL.
func (c *HostMetricsCollector) SetRepoHints(knownFPs, extraDirs []string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(knownFPs) == 0 && len(c.extraRepoFPs) == 0 {
		// fast path: avoid empty map/slice alloc
	} else if len(knownFPs) == 0 {
		c.extraRepoFPs = nil
		c.extraRepoFPsTruncated = false
	} else {
		c.extraRepoFPs, c.extraRepoFPsTruncated = normalizeRepoFingerprintListBounded(knownFPs)
	}
	if len(extraDirs) == 0 && len(c.extraRepoDirs) == 0 {
		return
	}
	if len(extraDirs) == 1 && len(c.extraRepoDirs) == 1 && filepath.Clean(strings.TrimSpace(extraDirs[0])) == c.extraRepoDirs[0] {
		return
	}
	if len(extraDirs) == len(c.extraRepoDirs) {
		same := true
		for i := range extraDirs {
			if extraDirs[i] != c.extraRepoDirs[i] {
				same = false
				break
			}
		}
		if same {
			return
		}
	}
	c.extraRepoDirs = normalizeUniquePaths(extraDirs)
}

func (c *HostMetricsCollector) now() time.Time {
	if c != nil && c.opts.NowFn != nil {
		return c.opts.NowFn().UTC()
	}
	return time.Now().UTC()
}

// Collect returns cached OS and toolchain metrics if within TTL (5s), otherwise
// refreshes OS metrics (and Go cache / warm repos lazily).
func (c *HostMetricsCollector) Collect(ctx context.Context) HostMetricsSnapshot {
	if c == nil {
		return HostMetricsSnapshot{CPUCores: maxInt(runtime.NumCPU(), 1)}
	}
	if ctx == nil {
		ctx = context.Background()
	}

	now := c.now()
	c.mu.Lock()
	if !metricsTTLExpired(c.lastAt, now, c.opts.TTL) && !c.lastRepoAt.IsZero() {
		snap := cloneHostMetricsSnapshot(c.lastSnap)
		if len(c.extraRepoFPs) > 0 || c.extraRepoFPsTruncated {
			merged, trunc := mergeRepoFingerprintsBounded(c.extraRepoFPs, c.lastRepoFPs, maxWarmRepoFingerprints)
			snap.WarmRepoFingerprints = merged
			snap.WarmReposComplete = c.lastRepoScanComplete && !c.extraRepoFPsTruncated && !trunc
		}
		c.mu.Unlock()
		return snap
	}
	c.mu.Unlock()

	c.collectMu.Lock()
	defer c.collectMu.Unlock()

	now = c.now()
	c.mu.Lock()
	if !metricsTTLExpired(c.lastAt, now, c.opts.TTL) && !c.lastRepoAt.IsZero() {
		snap := cloneHostMetricsSnapshot(c.lastSnap)
		if len(c.extraRepoFPs) > 0 || c.extraRepoFPsTruncated {
			merged, trunc := mergeRepoFingerprintsBounded(c.extraRepoFPs, c.lastRepoFPs, maxWarmRepoFingerprints)
			snap.WarmRepoFingerprints = merged
			snap.WarmReposComplete = c.lastRepoScanComplete && !c.extraRepoFPsTruncated && !trunc
		}
		c.mu.Unlock()
		return snap
	}
	opts := c.opts
	prevCPU := c.prevCPU
	prevIdle := c.lastIdlePct
	hasPrevIdle := c.hasIdlePct
	extraDirs := append([]string(nil), c.extraRepoDirs...)
	extraFPs := append([]string(nil), c.extraRepoFPs...)
	extraTrunc := c.extraRepoFPsTruncated
	needRepoRefresh := metricsTTLExpired(c.lastRepoAt, now, c.opts.RepoTTL)
	cachedRepoFPs := append([]string(nil), c.lastRepoFPs...)
	cachedRepoComplete := c.lastRepoScanComplete
	checkedGoBin := c.checkedGoBin
	hasGoBin := c.hasGoBin
	needGoEnv := opts.GoEnvFn != nil || metricsTTLExpired(c.lastGoEnvAt, now, defaultGoEnvTTL)
	goVer := c.cachedGoVer
	goCacheDir := c.cachedGoDir
	goModCacheDir := c.cachedModDir
	c.mu.Unlock()

	osSample, nextCPU, nextIdle, nextHasIdle := collectOSHostMetrics(opts, prevCPU, prevIdle, hasPrevIdle)

	if opts.GoEnvFn != nil {
		probeCtx, cancel := boundedProbeContext(ctx, 2*time.Second)
		goVer, goCacheDir, goModCacheDir = opts.GoEnvFn(probeCtx)
		cancel()
		goVer = formatGoMinorToolTag(goVer)
		hasGoBin = goVer != ""
		checkedGoBin = true
	} else {
		if !checkedGoBin {
			_, err := exec.LookPath("go")
			hasGoBin = err == nil
			checkedGoBin = true
		}
		if hasGoBin {
			goVer = formatGoMinorToolTag(runtime.Version())
		} else {
			goVer = ""
		}
		envGoCache := strings.TrimSpace(os.Getenv("GOCACHE"))
		envModCache := strings.TrimSpace(os.Getenv("GOMODCACHE"))
		if envGoCache != "" && envModCache != "" {
			goCacheDir = envGoCache
			goModCacheDir = envModCache
			needGoEnv = false
		} else if needGoEnv && hasGoBin {
			probeCtx, cancel := boundedProbeContext(ctx, 2*time.Second)
			qCache, qMod := probeGoEnvDirs(probeCtx)
			cancel()
			if envGoCache != "" {
				qCache = envGoCache
			}
			if envModCache != "" {
				qMod = envModCache
			}
			goCacheDir = qCache
			goModCacheDir = qMod
		} else {
			if envGoCache != "" {
				goCacheDir = envGoCache
			}
			if envModCache != "" {
				goModCacheDir = envModCache
			}
		}
	}

	goCacheWarm := isGoCacheWarm(goCacheDir, goModCacheDir)
	tools := collectAvailableTools(goVer, opts.PermissionPolicy)

	repoFPs := cachedRepoFPs
	repoComplete := cachedRepoComplete
	repoRefreshed := false
	if needRepoRefresh {
		probeCtx, cancel := boundedProbeContext(ctx, defaultHostRepoTimeout)
		if opts.RepoFPFn != nil {
			var trunc bool
			repoFPs, trunc = normalizeRepoFingerprintListBounded(opts.RepoFPFn(probeCtx))
			repoComplete = !trunc && probeCtx.Err() == nil
		} else {
			repoFPs, repoComplete = collectWarmRepoFingerprints(probeCtx, opts.DefaultGitDir, extraDirs, opts.RepoSearchRoots, maxWarmRepoFingerprints)
		}
		cancel()
		repoRefreshed = true
	}
	mergedFPs, mergedTrunc := mergeRepoFingerprintsBounded(extraFPs, repoFPs, maxWarmRepoFingerprints)

	snap := HostMetricsSnapshot{
		CPUCores:                  osSample.CPUCores,
		Load1mMilli:               osSample.Load1mMilli,
		CPUIdlePct:                osSample.CPUIdlePct,
		CPUPressureSomeAvg10Milli: osSample.CPUPressureSomeAvg10Milli,
		MemTotalBytes:             osSample.MemTotalBytes,
		MemAvailBytes:             osSample.MemAvailBytes,
		SwapUsedBytes:             osSample.SwapUsedBytes,
		DiskFreeBytes:             osSample.DiskFreeBytes,
		GoCacheWarm:               goCacheWarm,
		WarmRepoFingerprints:      mergedFPs,
		WarmReposComplete:         repoComplete && !extraTrunc && !mergedTrunc,
		AvailableTools:            tools,
		CollectedAt:               now,
	}

	c.mu.Lock()
	c.prevCPU = nextCPU
	c.lastIdlePct = nextIdle
	c.hasIdlePct = nextHasIdle
	c.checkedGoBin = checkedGoBin
	c.hasGoBin = hasGoBin
	if opts.GoEnvFn == nil && (needGoEnv || (goCacheDir != "" && goModCacheDir != "")) {
		c.lastGoEnvAt = now
		c.cachedGoVer = goVer
		c.cachedGoDir = goCacheDir
		c.cachedModDir = goModCacheDir
	}
	if repoRefreshed {
		c.lastRepoAt = now
		c.lastRepoFPs = append([]string(nil), repoFPs...)
		c.lastRepoScanComplete = repoComplete
	}
	c.lastAt = now
	c.lastSnap = cloneHostMetricsSnapshot(snap)
	c.mu.Unlock()
	return snap
}

// WarmAsync schedules non-blocking background probing of Go env caches and warm
// repository fingerprints so handshake LocalCapacity() calls never block on subprocesses.
func (c *HostMetricsCollector) WarmAsync(launch func(func(context.Context))) {
	if c == nil || launch == nil {
		return
	}
	now := c.now()
	c.mu.Lock()
	if c.warmupInFlight || c.opts.GoEnvFn != nil || c.opts.RepoFPFn != nil {
		c.mu.Unlock()
		return
	}
	needRepo := c.lastRepoAt.IsZero() || now.Sub(c.lastRepoAt) >= c.opts.RepoTTL || now.Sub(c.lastRepoAt) < 0
	needGoEnv := c.lastGoEnvAt.IsZero() || now.Sub(c.lastGoEnvAt) >= defaultGoEnvTTL || now.Sub(c.lastGoEnvAt) < 0
	if !needRepo && !needGoEnv {
		c.mu.Unlock()
		return
	}
	c.warmupInFlight = true
	opts := c.opts
	extraDirs := append([]string(nil), c.extraRepoDirs...)
	c.mu.Unlock()

	launch(func(ctx context.Context) {
		defer func() {
			c.mu.Lock()
			c.warmupInFlight = false
			c.mu.Unlock()
		}()
		if ctx == nil || ctx.Err() != nil {
			return
		}
		var (
			goVer    string
			goCache  string
			goMod    string
			gotGoEnv bool
			repoFPs  []string
			gotRepos bool
			probeNow = c.now()
		)
		if needGoEnv {
			envGoCache := strings.TrimSpace(os.Getenv("GOCACHE"))
			envModCache := strings.TrimSpace(os.Getenv("GOMODCACHE"))
			_, err := exec.LookPath("go")
			hasGo := err == nil
			if hasGo {
				goVer = formatGoMinorToolTag(runtime.Version())
			}
			if envGoCache != "" && envModCache != "" {
				goCache = envGoCache
				goMod = envModCache
				gotGoEnv = true
			} else if hasGo {
				pCtx, cancel := boundedProbeContext(ctx, 2*time.Second)
				qCache, qMod := probeGoEnvDirs(pCtx)
				cancel()
				if envGoCache != "" {
					qCache = envGoCache
				}
				if envModCache != "" {
					qMod = envModCache
				}
				goCache = qCache
				goMod = qMod
				gotGoEnv = true
			}
		}
		repoComplete := false
		if needRepo && ctx.Err() == nil {
			pCtx, cancel := boundedProbeContext(ctx, defaultHostRepoTimeout)
			repoFPs, repoComplete = collectWarmRepoFingerprints(pCtx, opts.DefaultGitDir, extraDirs, opts.RepoSearchRoots, maxWarmRepoFingerprints)
			cancel()
			gotRepos = true
		}

		c.mu.Lock()
		if gotGoEnv {
			c.checkedGoBin = true
			c.hasGoBin = goVer != ""
			c.cachedGoVer = goVer
			c.cachedGoDir = goCache
			c.cachedModDir = goMod
			c.lastGoEnvAt = probeNow
		}
		if gotRepos {
			c.lastRepoFPs = append([]string(nil), repoFPs...)
			c.lastRepoScanComplete = repoComplete
			c.lastRepoAt = probeNow
		}
		if !c.lastAt.IsZero() {
			if gotGoEnv {
				c.lastSnap.GoCacheWarm = isGoCacheWarm(c.cachedGoDir, c.cachedModDir)
				c.lastSnap.AvailableTools = collectAvailableTools(c.cachedGoVer, opts.PermissionPolicy)
			}
			if gotRepos {
				merged, trunc := mergeRepoFingerprintsBounded(c.extraRepoFPs, c.lastRepoFPs, maxWarmRepoFingerprints)
				c.lastSnap.WarmRepoFingerprints = merged
				c.lastSnap.WarmReposComplete = c.lastRepoScanComplete && !c.extraRepoFPsTruncated && !trunc
			}
		}
		c.mu.Unlock()
	})
}

// CollectFast collects OS /proc + Statfs telemetry synchronously (<1ms) and triggers
// background warmup for Go env / git repo scans when cold or expired so handshake
// paths (OpHostHello) never stall waiting for external subprocesses.
func (c *HostMetricsCollector) CollectFast(launch func(func(context.Context))) HostMetricsSnapshot {
	if c == nil {
		return HostMetricsSnapshot{CPUCores: maxInt(runtime.NumCPU(), 1)}
	}
	now := c.now()
	c.mu.Lock()
	if !metricsTTLExpired(c.lastAt, now, c.opts.TTL) {
		snap := cloneHostMetricsSnapshot(c.lastSnap)
		if len(c.extraRepoFPs) > 0 || c.extraRepoFPsTruncated {
			merged, trunc := mergeRepoFingerprintsBounded(c.extraRepoFPs, c.lastRepoFPs, maxWarmRepoFingerprints)
			snap.WarmRepoFingerprints = merged
			snap.WarmReposComplete = c.lastRepoScanComplete && !c.extraRepoFPsTruncated && !trunc
		}
		c.mu.Unlock()
		return snap
	}
	opts := c.opts
	prevCPU := c.prevCPU
	prevIdle := c.lastIdlePct
	hasPrevIdle := c.hasIdlePct
	extraFPs := append([]string(nil), c.extraRepoFPs...)
	extraTrunc := c.extraRepoFPsTruncated
	cachedRepoFPs := append([]string(nil), c.lastRepoFPs...)
	cachedRepoComplete := c.lastRepoScanComplete
	checkedGoBin := c.checkedGoBin
	hasGoBin := c.hasGoBin
	goVer := c.cachedGoVer
	goCacheDir := c.cachedGoDir
	goModCacheDir := c.cachedModDir
	needRepo := metricsTTLExpired(c.lastRepoAt, now, c.opts.RepoTTL)
	needGoEnv := metricsTTLExpired(c.lastGoEnvAt, now, defaultGoEnvTTL)
	c.mu.Unlock()

	osSample, nextCPU, nextIdle, nextHasIdle := collectOSHostMetrics(opts, prevCPU, prevIdle, hasPrevIdle)

	if !checkedGoBin {
		_, err := exec.LookPath("go")
		hasGoBin = err == nil
		checkedGoBin = true
	}
	if hasGoBin {
		goVer = formatGoMinorToolTag(runtime.Version())
	} else {
		goVer = ""
	}
	if envGoCache := strings.TrimSpace(os.Getenv("GOCACHE")); envGoCache != "" {
		goCacheDir = envGoCache
	} else if goCacheDir == "" {
		if uc, err := os.UserCacheDir(); err == nil && uc != "" {
			goCacheDir = filepath.Join(uc, "go-build")
		}
	}
	if envModCache := strings.TrimSpace(os.Getenv("GOMODCACHE")); envModCache != "" {
		goModCacheDir = envModCache
	} else if goModCacheDir == "" {
		if gp := strings.TrimSpace(os.Getenv("GOPATH")); gp != "" {
			goModCacheDir = filepath.Join(gp, "pkg", "mod")
		} else if home, err := os.UserHomeDir(); err == nil && home != "" {
			goModCacheDir = filepath.Join(home, "go", "pkg", "mod")
		}
	}

	mergedFastFPs, mergedFastTrunc := mergeRepoFingerprintsBounded(extraFPs, cachedRepoFPs, maxWarmRepoFingerprints)
	snap := HostMetricsSnapshot{
		CPUCores:                  osSample.CPUCores,
		Load1mMilli:               osSample.Load1mMilli,
		CPUIdlePct:                osSample.CPUIdlePct,
		CPUPressureSomeAvg10Milli: osSample.CPUPressureSomeAvg10Milli,
		MemTotalBytes:             osSample.MemTotalBytes,
		MemAvailBytes:             osSample.MemAvailBytes,
		SwapUsedBytes:             osSample.SwapUsedBytes,
		DiskFreeBytes:             osSample.DiskFreeBytes,
		GoCacheWarm:               isGoCacheWarm(goCacheDir, goModCacheDir),
		WarmRepoFingerprints:      mergedFastFPs,
		WarmReposComplete:         cachedRepoComplete && !extraTrunc && !mergedFastTrunc,
		AvailableTools:            collectAvailableTools(goVer, opts.PermissionPolicy),
		CollectedAt:               now,
	}

	c.mu.Lock()
	c.prevCPU = nextCPU
	c.lastIdlePct = nextIdle
	c.hasIdlePct = nextHasIdle
	c.checkedGoBin = checkedGoBin
	c.hasGoBin = hasGoBin
	if goVer != "" {
		c.cachedGoVer = goVer
	}
	c.lastAt = now
	c.lastSnap = cloneHostMetricsSnapshot(snap)
	c.mu.Unlock()

	if (needRepo || needGoEnv) && launch != nil {
		c.WarmAsync(launch)
	}
	return snap
}

func cloneHostMetricsSnapshot(s HostMetricsSnapshot) HostMetricsSnapshot {
	out := s
	if len(s.WarmRepoFingerprints) > 0 {
		out.WarmRepoFingerprints = append([]string(nil), s.WarmRepoFingerprints...)
	}
	if len(s.AvailableTools) > 0 {
		out.AvailableTools = append([]string(nil), s.AvailableTools...)
	}
	return out
}

func boundedProbeContext(parent context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if parent == nil {
		return context.WithTimeout(context.Background(), d)
	}
	if dl, ok := parent.Deadline(); ok && time.Until(dl) < d {
		return parent, func() {}
	}
	return context.WithTimeout(parent, d)
}

func formatGoMinorToolTag(raw string) string {
	s := strings.TrimSpace(strings.ToLower(raw))
	if len(s) <= 128 && utf8.ValidString(s) {
		if out, err := fedw5.TryFormatGoMinorToolTag(s); err == nil {
			return out
		}
	}
	s = strings.TrimPrefix(s, "go")
	if s == "" {
		return ""
	}
	readDigits := func(in string) (string, string) {
		i := 0
		for i < len(in) && in[i] >= '0' && in[i] <= '9' {
			i++
		}
		return in[:i], in[i:]
	}
	major, rest := readDigits(s)
	if major == "" || !strings.HasPrefix(rest, ".") {
		return ""
	}
	minor, _ := readDigits(rest[1:])
	if minor == "" {
		return ""
	}
	return "go" + major + "." + minor
}

func probeGoEnvDirs(ctx context.Context) (string, string) {
	cmd := exec.CommandContext(ctx, "go", "env", "-json", "GOCACHE", "GOMODCACHE")
	raw, err := cmd.Output()
	if err != nil {
		return "", ""
	}
	var parsed struct {
		GoCache    string `json:"GOCACHE"`
		GoModCache string `json:"GOMODCACHE"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", ""
	}
	return strings.TrimSpace(parsed.GoCache), strings.TrimSpace(parsed.GoModCache)
}

func isTwoHexName(name string) bool {
	if len(name) > 64 {
		return false
	}
	ok, err := fedw5.TryIsTwoHexName([]byte(name))
	if err != nil {
		return false
	}
	return ok
}

func dirHasContent(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		name := e.Name()
		if name == "" || strings.HasPrefix(name, ".") {
			continue
		}
		return true
	}
	return false
}

func isGoCacheWarm(goCacheDir, goModCacheDir string) bool {
	return isGoBuildCacheWarm(goCacheDir) && isGoModCacheWarm(goModCacheDir)
}

func isGoBuildCacheWarm(dir string) bool {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return false
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	hexChecks := 0
	for _, e := range entries {
		name := e.Name()
		if name == "" || strings.HasPrefix(name, ".") || name == "README" || name == "trim.txt" || name == "CACHEDIR.TAG" {
			continue
		}
		if !e.IsDir() {
			return true
		}
		if isTwoHexName(name) {
			if hexChecks < 32 {
				hexChecks++
				if dirHasContent(filepath.Join(dir, name)) {
					return true
				}
			}
			continue
		}
		if dirHasContent(filepath.Join(dir, name)) {
			return true
		}
	}
	return false
}

func isGoModCacheWarm(dir string) bool {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return false
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		name := e.Name()
		if name == "" || strings.HasPrefix(name, ".") || name == "lock" {
			continue
		}
		if !e.IsDir() {
			return true
		}
		if name == "cache" {
			dlDir := filepath.Join(dir, "cache", "download")
			if dirHasContent(dlDir) {
				return true
			}
			continue
		}
		if dirHasContent(filepath.Join(dir, name)) {
			return true
		}
	}
	return false
}

func collectAvailableTools(goMinorTag, permPolicy string) []string {
	tools := make([]string, 0, 4)
	if strings.TrimSpace(goMinorTag) != "" {
		tools = append(tools, strings.TrimSpace(goMinorTag))
	}
	tools = append(tools, "gate_witness")
	lowPerm := strings.ToLower(strings.TrimSpace(permPolicy))
	allowExec := true
	if len(lowPerm) <= 64 && utf8.ValidString(lowPerm) {
		if ok, err := fedw5.TryCollectToolPermAllowsExec(lowPerm); err == nil {
			allowExec = ok
		}
	}
	if allowExec {
		tools = append(tools, "cmd_exec")
	}
	if worktree.ResolveBackendMode() != worktree.BackendWorktree && worktree.ProbeOverlaySupport(context.Background()).Supported {
		tools = append(tools, "fuse_overlayfs")
	}
	return tools
}

func collectWarmRepoFingerprints(ctx context.Context, defaultGitDir string, extraDirs, searchRoots []string, maxCount int) ([]string, bool) {
	if maxCount <= 0 {
		return nil, false
	}
	seenDirs := make(map[string]struct{}, 32)
	seenFPs := make(map[string]struct{}, maxCount)
	out := make([]string, 0, min(maxCount, 32))
	complete := true
	addRepo := func(raw string) bool {
		if ctx != nil && ctx.Err() != nil {
			complete = false
			return false
		}
		raw = strings.TrimSpace(raw)
		if raw == "" {
			return true
		}
		clean := filepath.Clean(raw)
		if _, dup := seenDirs[clean]; dup {
			return true
		}
		seenDirs[clean] = struct{}{}
		perCtx, cancel := boundedProbeContext(ctx, 500*time.Millisecond)
		top, fp := resolveLocalGitRepoDir(perCtx, clean)
		if perCtx.Err() != nil {
			complete = false
		}
		cancel()
		if fp == "" {
			return true
		}
		if top != "" {
			seenDirs[filepath.Clean(top)] = struct{}{}
		}
		if _, ok := seenFPs[fp]; !ok {
			if len(out) >= maxCount {
				complete = false
				return false
			}
			seenFPs[fp] = struct{}{}
			out = append(out, fp)
		}
		return true
	}

	if !addRepo(defaultGitDir) {
		sort.Strings(out)
		return out, complete
	}
	for _, d := range extraDirs {
		if !addRepo(d) {
			sort.Strings(out)
			return out, complete
		}
	}
	scanned := 0
	scanDirs := append(append([]string(nil), searchRoots...), collectRepoContainerDirs(searchRoots)...)
	for _, root := range scanDirs {
		if ctx != nil && ctx.Err() != nil {
			complete = false
			break
		}
		entries, err := os.ReadDir(root)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if !e.IsDir() && e.Type()&os.ModeSymlink == 0 {
				continue
			}
			name := e.Name()
			if name == "" || strings.HasPrefix(name, ".") {
				continue
			}
			cand := filepath.Join(root, name)
			if _, err := os.Stat(filepath.Join(cand, ".git")); err != nil {
				continue
			}
			if _, dup := seenDirs[filepath.Clean(cand)]; dup {
				continue
			}
			if scanned >= maxHostMetricRepoScan {
				complete = false
				sort.Strings(out)
				return out, complete
			}
			scanned++
			if !addRepo(cand) {
				sort.Strings(out)
				return out, complete
			}
		}
	}
	sort.Strings(out)
	return out, complete
}

func normalizeAndCapStringsFedW5(xs []string, capLimit int) []string {
	fit := len(xs) <= 256
	for i := 0; fit && i < len(xs); i++ {
		if len(xs[i]) > 256 || !utf8.ValidString(xs[i]) {
			fit = false
		}
	}
	if fit {
		if out, err := fedw5.TryNormalizeAndCapStrings(xs, int64(capLimit)); err == nil {
			if out == nil {
				return []string{}
			}
			return out
		}
	}
	seen := make(map[string]struct{}, len(xs))
	out := make([]string, 0, len(xs))
	for _, s := range xs {
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	sort.Strings(out)
	if capLimit > 0 && len(out) > capLimit {
		out = out[:capLimit]
	}
	return out
}

func normalizeUniquePaths(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	cleaned := make([]string, 0, len(in))
	for _, raw := range in {
		if raw = strings.TrimSpace(raw); raw != "" {
			cleaned = append(cleaned, filepath.Clean(raw))
		}
	}
	return normalizeAndCapStringsFedW5(cleaned, -1)
}

func normalizeRepoFingerprintListBounded(in []string) ([]string, bool) {
	if len(in) == 0 {
		return nil, false
	}
	trimmed := make([]string, 0, len(in))
	for _, fp := range in {
		if fp = strings.TrimSpace(fp); fp != "" {
			trimmed = append(trimmed, fp)
		}
	}
	dedup := normalizeAndCapStringsFedW5(trimmed, -1)
	if len(dedup) > maxWarmRepoFingerprints {
		return dedup[:maxWarmRepoFingerprints], true
	}
	return dedup, false
}

func mergeRepoFingerprints(primary, secondary []string, capLimit int) []string {
	merged, _ := mergeRepoFingerprintsBounded(primary, secondary, capLimit)
	return merged
}

func mergeRepoFingerprintsBounded(primary, secondary []string, capLimit int) ([]string, bool) {
	if capLimit <= 0 {
		return nil, len(primary) > 0 || len(secondary) > 0
	}
	merged := make([]string, 0, len(primary)+len(secondary))
	for _, src := range [][]string{primary, secondary} {
		for _, fp := range src {
			if fp = strings.TrimSpace(fp); fp != "" {
				merged = append(merged, fp)
			}
		}
	}
	dedup := normalizeAndCapStringsFedW5(merged, -1)
	if len(dedup) > capLimit {
		return dedup[:capLimit], true
	}
	return dedup, false
}

func resolveDiskStatPath(diskPath, defaultGitDir string) string {
	for _, p := range []string{diskPath, defaultGitDir} {
		p = strings.TrimSpace(p)
		if p != "" {
			return filepath.Clean(p)
		}
	}
	if cwd, err := os.Getwd(); err == nil && cwd != "" {
		return cwd
	}
	return string(filepath.Separator)
}

func findExistingStatPath(raw string) string {
	p := filepath.Clean(strings.TrimSpace(raw))
	if p == "" || p == "." {
		if cwd, err := os.Getwd(); err == nil && cwd != "" {
			p = cwd
		} else {
			return string(filepath.Separator)
		}
	}
	for {
		if _, err := os.Stat(p); err == nil {
			return p
		}
		parent := filepath.Dir(p)
		if parent == p {
			return string(filepath.Separator)
		}
		p = parent
	}
}

func clampIntRange(v, lo, hi int) int {
	pick, err := DecideClampIntRange(DecideClampIntRangeInput{
		V:  fariEncodeSignedInt(v),
		Lo: fariEncodeSignedInt(lo),
		Hi: fariEncodeSignedInt(hi),
	})
	if err != nil {
		return v
	}
	switch pick {
	case "lo":
		return lo
	case "hi":
		return hi
	default:
		return v
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
