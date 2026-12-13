package buildbroker

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"
)

const (
	// DefaultGOMAXPROCS is the bounded GOMAXPROCS injected into brokered commands.
	DefaultGOMAXPROCS = 4

	// DefaultGoParallelism is the default `-p` value injected for `go test` and `go build`.
	DefaultGoParallelism = 2

	// DefaultTimeout is applied when RunRequest.Timeout is omitted.
	DefaultTimeout = 5 * time.Minute

	// DefaultMaxTimeout is the hard upper timeout cap per command execution.
	DefaultMaxTimeout = 15 * time.Minute
)

var (
	// ErrBrokerClosed is returned when operations run on a closed Broker.
	ErrBrokerClosed = errors.New("buildbroker: broker is closed")
	// ErrInvalidCommand indicates an empty, malformed, or disallowed command.
	ErrInvalidCommand = errors.New("buildbroker: invalid or disallowed command")
	// ErrForbiddenFlag indicates a disallowed flag such as -exec or -toolexec.
	ErrForbiddenFlag = errors.New("buildbroker: forbidden command flag")
	// ErrPathTraversal indicates path traversal (..) or escaping workspace bounds.
	ErrPathTraversal = errors.New("buildbroker: path traversal rejected")
	// ErrForbiddenEnv indicates an unsafe or disallowed environment variable override.
	ErrForbiddenEnv = errors.New("buildbroker: forbidden environment override")
)

var allowedCommands = map[string]struct{}{
	"go":          {},
	"make":        {},
	"antigravity": {},
	"python3":     {},
	"npm":         {},
	"pytest":      {},
	"cargo":       {},
}

const gitCommandTimeout = 30 * time.Second

var forbiddenEnvKeys = map[string]struct{}{
	// Dynamic linker / loader hijack.
	"LD_PRELOAD":                 {},
	"LD_AUDIT":                   {},
	"LD_LIBRARY_PATH":            {},
	"LD_DEBUG":                   {},
	"LD_PROFILE":                 {},
	"DYLD_INSERT_LIBRARIES":      {},
	"DYLD_LIBRARY_PATH":          {},
	"DYLD_FRAMEWORK_PATH":        {},
	"DYLD_FALLBACK_LIBRARY_PATH": {},
	// Shell startup / interpolation hijack.
	"BASH_ENV":  {},
	"ENV":       {},
	"IFS":       {},
	"CDPATH":    {},
	"SHELLOPTS": {},
	"BASHOPTS":  {},
	"PS4":       {},
	"ZDOTDIR":   {},
	"SHELL":     {},
	// Go toolchain / cgo / config-file bypasses.
	"GOENV":              {},
	"GOTOOLCHAIN":        {},
	"GOPROXY":            {},
	"GOSUMDB":            {},
	"GONOSUMDB":          {},
	"GONOSUMCHECK":       {},
	"GOINSECURE":         {},
	"GOROOT":             {},
	"CC":                 {},
	"CXX":                {},
	"FC":                 {},
	"AR":                 {},
	"AS":                 {},
	"LD":                 {},
	"PKG_CONFIG":         {},
	"SWIG":               {},
	"CGO_CFLAGS":         {},
	"CGO_CXXFLAGS":       {},
	"CGO_CPPFLAGS":       {},
	"CGO_FFLAGS":         {},
	"CGO_LDFLAGS":        {},
	"CGO_CFLAGS_ALLOW":   {},
	"CGO_CXXFLAGS_ALLOW": {},
	"CGO_LDFLAGS_ALLOW":  {},
	// Node / npm / Python / pytest / Rust / Make / Git code-exec env vectors.
	"NODE_OPTIONS":              {},
	"NPM_CONFIG_SCRIPT_SHELL":   {},
	"NPM_CONFIG_ONLOAD_SCRIPT":  {},
	"NPM_CONFIG_PREFIX":         {},
	"NPM_EXECPATH":              {},
	"PYTHONSTARTUP":             {},
	"PYTHONPATH":                {},
	"PYTHONHOME":                {},
	"PYTHONUSERBASE":            {},
	"PYTHONEXECUTABLE":          {},
	"PYTEST_ADDOPTS":            {},
	"PYTEST_PLUGINS":            {},
	"RUSTC_WRAPPER":             {},
	"RUSTC_WORKSPACE_WRAPPER":   {},
	"RUSTC":                     {},
	"RUSTFLAGS":                 {},
	"CARGO_ENCODED_RUSTFLAGS":   {},
	"CARGO_BUILD_RUSTC":         {},
	"CARGO_BUILD_RUSTFLAGS":     {},
	"CARGO_BUILD_RUSTDOC":       {},
	"CARGO_BUILD_RUSTDOCFLAGS":  {},
	"CARGO_BUILD_RUSTC_WRAPPER": {},
	"CARGO_HOME":                {},
	"MAKE":                      {},
	"MAKEFLAGS":                 {},
	"MFLAGS":                    {},
	"GNUMAKEFLAGS":              {},
	"MAKEFILES":                 {},
	"PERL5OPT":                  {},
	"RUBYOPT":                   {},
	"JAVA_TOOL_OPTIONS":         {},
	"_JAVA_OPTIONS":             {},
	"DOTNET_STARTUP_HOOKS":      {},
	"GIT_EXTERNAL_DIFF":         {},
	"GIT_EXEC_PATH":             {},
	"GIT_SSH":                   {},
	"GIT_SSH_COMMAND":           {},
	"GIT_ASKPASS":               {},
	"GIT_PROXY_COMMAND":         {},
	"GIT_CONFIG":                {},
	"GIT_CONFIG_GLOBAL":         {},
	"GIT_CONFIG_SYSTEM":         {},
	"GIT_CONFIG_PARAMETERS":     {},
	"GIT_CONFIG_COUNT":          {},
	"GIT_TEMPLATE_DIR":          {},
}

func isForbiddenEnvKey(upper string) bool {
	if _, banned := forbiddenEnvKeys[upper]; banned {
		return true
	}
	if strings.HasPrefix(upper, "GIT_") {
		return true
	}
	if strings.HasPrefix(upper, "CGO_") && upper != "CGO_ENABLED" {
		return true
	}
	if strings.HasPrefix(upper, "CARGO_TARGET_") && (strings.HasSuffix(upper, "_RUNNER") || strings.HasSuffix(upper, "_LINKER") || strings.HasSuffix(upper, "_RUSTFLAGS")) {
		return true
	}
	if strings.HasPrefix(upper, "NPM_CONFIG_") && (strings.Contains(upper, "SCRIPT") || strings.Contains(upper, "SHELL") || strings.Contains(upper, "CONFIG")) {
		return true
	}
	return false
}

var trackedSubsetEnvKeys = []string{
	"GOMAXPROCS",
	"GOCACHE",
	"GOENV",
	"GOOS",
	"GOARCH",
	"CGO_ENABLED",
	"GOFLAGS",
	"GOMODCACHE",
	"GOTOOLCHAIN",
	"VIRTUAL_ENV",
	"NODE_ENV",
	"CARGO_TARGET_DIR",
}

// HostCapacity describes live host CPU and memory headroom used to size the
// host-wide build/test semaphore.
type HostCapacity struct {
	CPUCores      int     `json:"cpu_cores"`
	LoadAvg1m     float64 `json:"load_avg_1m"`
	FreeRAMBytes  uint64  `json:"free_ram_bytes"`
	TotalRAMBytes uint64  `json:"total_ram_bytes,omitempty"`
}

// HostCapacityProvider returns live host capacity telemetry. When nil or failing,
// BuildBroker falls back to Linux /proc inspection + runtime.NumCPU().
type HostCapacityProvider func(ctx context.Context) (HostCapacity, error)

// TreeHashProvider computes (baseCommitSHA, treeSHA256) for a workspace directory.
type TreeHashProvider func(ctx context.Context, workspaceDir string) (baseCommitSHA, treeSHA256 string, err error)

// PkgClosureProvider computes a package-closure digest for a workspace + canonical argv.
type PkgClosureProvider func(ctx context.Context, workspaceDir string, canonicalArgv []string) (string, error)

// ExecSpec describes a validated, normalized command ready for direct exec.CommandContext.
type ExecSpec struct {
	Dir    string
	Argv   []string
	Env    []string
	Stdout *boundedTailHashWriter
}

// ExecOutput captures the result of running ExecSpec.
type ExecOutput struct {
	ExitCode        int
	StdoutSHA256    string
	StdoutTail      string
	StdoutBytes     int64
	StdoutTruncated bool
	DurationMs      int64
}

// CommandRunner executes a validated ExecSpec (defaults to direct exec.CommandContext).
type CommandRunner func(ctx context.Context, spec ExecSpec) (ExecOutput, error)

// Config configures a BuildBroker instance.
type Config struct {
	RunnerID             string
	SigningKey           ed25519.PrivateKey
	MaxConcurrent        int // configuredCap; effective = max(1, min(configuredCap, nproc/4))
	MaxLoadPerCore       float64
	MinFreeRAMBytes      uint64
	GOMAXPROCS           int
	HomeDir              string
	GoCacheDir           string
	DefaultTimeout       time.Duration
	MaxTimeout           time.Duration
	CacheDBPath          string
	CacheTTL             time.Duration
	CacheMaxRows         int
	CacheNonZeroExit     bool
	HostCapacityProvider HostCapacityProvider
	ProcRoot             string
	TreeHashProvider     TreeHashProvider
	PkgClosureProvider   PkgClosureProvider
	Runner               CommandRunner
	NowFn                func() time.Time
}

// NormalizedCommand is the validated, canonicalized execution plan for a request.
type NormalizedCommand struct {
	WorkspaceDir string
	Argv         []string
	GoCacheDir   string
	GOMAXPROCS   int
	Env          []string
	EnvSubset    map[string]string
}

// RunRequest specifies a command to run (or coalesce/cache-serve) in WorkspaceDir.
type RunRequest struct {
	WorkspaceDir   string
	WorkspaceKey   string
	BaseCommitSHA  string
	TreeSHA256     string
	PkgClosureHash string
	Argv           []string
	Env            map[string]string
	Timeout        time.Duration
	BypassCache    bool
}

// RunResult is the outcome returned to each caller of Broker.Run.
type RunResult struct {
	Receipt      ExecutionReceipt `json:"receipt"`
	CacheKey     string           `json:"cache_key"`
	CacheHit     bool             `json:"cache_hit"`
	Coalesced    bool             `json:"coalesced"`
	Shared       bool             `json:"shared"`
	SharedCount  int              `json:"shared_count"`
	Capacity     HostCapacity     `json:"capacity"`
	EffectiveCap int              `json:"effective_cap"`
}

// BrokerStats summarizes broker execution, coalescing, concurrency, and cache metrics.
type BrokerStats struct {
	Executions     int64      `json:"executions"`
	CoalescedHits  int64      `json:"coalesced_hits"`
	CacheHits      int64      `json:"cache_hits"`
	RejectedCmds   int64      `json:"rejected_cmds"`
	PeakConcurrent int        `json:"peak_concurrent"`
	InFlightSem    int        `json:"in_flight_sem"`
	ActiveFlights  int        `json:"active_flights"`
	Cache          CacheStats `json:"cache"`
}

type execFlight struct {
	key          string
	done         chan struct{}
	cancel       context.CancelFunc
	refs         int
	totalCallers int
	finished     bool

	receipt      ExecutionReceipt
	capacity     HostCapacity
	effectiveCap int
	cacheHit     bool
	err          error
}

type hostSemaphore struct {
	mu       sync.Mutex
	inFlight int
	peak     int
	closed   bool
	notifyCh chan struct{}
}

func newHostSemaphore() *hostSemaphore {
	return &hostSemaphore{
		notifyCh: make(chan struct{}),
	}
}

func (s *hostSemaphore) acquire(ctx context.Context, limitFn func(context.Context) int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for {
		limit := max(1, limitFn(ctx))
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return ErrBrokerClosed
		}
		if s.inFlight < limit {
			s.inFlight++
			if s.inFlight > s.peak {
				s.peak = s.inFlight
			}
			s.mu.Unlock()
			return nil
		}
		ch := s.notifyCh
		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (s *hostSemaphore) release() {
	s.mu.Lock()
	if s.inFlight > 0 {
		s.inFlight--
	}
	close(s.notifyCh)
	s.notifyCh = make(chan struct{})
	s.mu.Unlock()
}

func (s *hostSemaphore) close() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.notifyCh)
		s.notifyCh = make(chan struct{})
	}
	s.mu.Unlock()
}

func (s *hostSemaphore) stats() (inFlight, peak int) {
	s.mu.Lock()
	inFlight, peak = s.inFlight, s.peak
	s.mu.Unlock()
	return inFlight, peak
}

// Broker coordinates host-gated, single-flight coalesced, Ed25519-receipted
// build and test executions.
type Broker struct {
	cfg            Config
	runnerID       string
	privKey        ed25519.PrivateKey
	pubKey         ed25519.PublicKey
	homeDir        string
	goCacheDir     string
	gomaxprocs     int
	defaultTimeout time.Duration
	maxTimeout     time.Duration
	procRoot       string
	nowFn          func() time.Time
	runner         CommandRunner

	cache *ReceiptCache
	sem   *hostSemaphore

	baseCtx    context.Context
	baseCancel context.CancelFunc

	flightsMu sync.Mutex
	flights   map[string]*execFlight
	closed    bool

	statsMu       sync.Mutex
	executions    int64
	coalescedHits int64
	cacheHits     int64
	rejectedCmds  int64
}

// NewBroker constructs a fail-closed BuildBroker.
func NewBroker(cfg Config) (*Broker, error) {
	var (
		priv ed25519.PrivateKey
		pub  ed25519.PublicKey
		err  error
	)
	if len(cfg.SigningKey) > 0 {
		if len(cfg.SigningKey) != ed25519.PrivateKeySize {
			return nil, fmt.Errorf("%w: expected %d-byte signing key, got %d", ErrInvalidKey, ed25519.PrivateKeySize, len(cfg.SigningKey))
		}
		priv = append(ed25519.PrivateKey(nil), cfg.SigningKey...)
		pub, _ = priv.Public().(ed25519.PublicKey)
	} else {
		priv, pub, err = GenerateSigningKeyPair()
		if err != nil {
			return nil, err
		}
	}

	homeDir, err := resolveHomeDir(cfg.HomeDir)
	if err != nil {
		return nil, err
	}

	goCacheDir := strings.TrimSpace(cfg.GoCacheDir)
	if goCacheDir == "" {
		goCacheDir = filepath.Join(homeDir, ".cache", "go-build")
	}
	cleanGoCache, err := validateGoCachePath(homeDir, goCacheDir)
	if err != nil {
		return nil, err
	}

	gomaxprocs := cfg.GOMAXPROCS
	if gomaxprocs <= 0 {
		gomaxprocs = DefaultGOMAXPROCS
	}

	maxTimeout := cfg.MaxTimeout
	if maxTimeout <= 0 {
		maxTimeout = DefaultMaxTimeout
	}
	defaultTimeout := cfg.DefaultTimeout
	if defaultTimeout <= 0 {
		defaultTimeout = DefaultTimeout
	}
	if defaultTimeout > maxTimeout {
		defaultTimeout = maxTimeout
	}

	procRoot := strings.TrimSpace(cfg.ProcRoot)
	if procRoot == "" {
		procRoot = "/proc"
	}

	nowFn := cfg.NowFn
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}

	runnerID := strings.TrimSpace(cfg.RunnerID)
	if runnerID == "" {
		host, _ := os.Hostname()
		host = strings.TrimSpace(host)
		if host == "" {
			host = "local"
		}
		runnerID = host + "-" + publicKeyFingerprint(pub)
	}

	cache, err := NewReceiptCache(CacheConfig{
		DBPath:     cfg.CacheDBPath,
		MaxEntries: cfg.CacheMaxRows,
		TTL:        cfg.CacheTTL,
		VerifyKey:  pub,
		NowFn:      nowFn,
	})
	if err != nil {
		return nil, err
	}

	runner := cfg.Runner
	if runner == nil {
		runner = defaultCommandRunner
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())

	return &Broker{
		cfg:            cfg,
		runnerID:       runnerID,
		privKey:        priv,
		pubKey:         pub,
		homeDir:        homeDir,
		goCacheDir:     cleanGoCache,
		gomaxprocs:     gomaxprocs,
		defaultTimeout: defaultTimeout,
		maxTimeout:     maxTimeout,
		procRoot:       procRoot,
		nowFn:          nowFn,
		runner:         runner,
		cache:          cache,
		sem:            newHostSemaphore(),
		baseCtx:        baseCtx,
		baseCancel:     baseCancel,
		flights:        make(map[string]*execFlight),
	}, nil
}

// PublicKey returns the Ed25519 public key used to verify ExecutionReceipts from this Broker.
func (b *Broker) PublicKey() ed25519.PublicKey {
	if b == nil {
		return nil
	}
	return bytes.Clone(b.pubKey)
}

// RunnerID returns the broker's stable RunnerID embedded in signed receipts.
func (b *Broker) RunnerID() string {
	if b == nil {
		return ""
	}
	return b.runnerID
}

// Close shuts down the broker, cancels active flights, and closes the ReceiptCache.
func (b *Broker) Close() error {
	if b == nil {
		return nil
	}
	b.flightsMu.Lock()
	if b.closed {
		b.flightsMu.Unlock()
		return nil
	}
	b.closed = true
	cancels := make([]context.CancelFunc, 0, len(b.flights))
	for _, fl := range b.flights {
		if fl.cancel != nil {
			cancels = append(cancels, fl.cancel)
		}
	}
	b.flightsMu.Unlock()

	for _, c := range cancels {
		c()
	}
	b.baseCancel()
	b.sem.close()
	return b.cache.Close()
}

// IsAllowedCommand reports whether exe is an exact bare allowlisted command name.
func IsAllowedCommand(exe string) bool {
	if exe == "" || strings.ContainsAny(exe, "/\\") || strings.Contains(exe, "..") {
		return false
	}
	_, ok := allowedCommands[exe]
	return ok
}

// EffectiveSemaphoreCap computes max(1, min(configuredCap, cpuCores/4)).
// When configuredCap <= 0, it defaults to max(1, cpuCores/4) (2 on 8 cores).
func EffectiveSemaphoreCap(configuredCap, cpuCores int) int {
	if cpuCores < 1 {
		cpuCores = 1
	}
	hostCap := max(1, cpuCores/4)
	if configuredCap <= 0 {
		return hostCap
	}
	return max(1, min(configuredCap, cpuCores/4))
}

// HostCapacity returns the current host capacity via HostCapacityProvider or /proc fallback.
func (b *Broker) HostCapacity(ctx context.Context) HostCapacity {
	if b == nil {
		c, _ := ReadProcHostCapacity("/proc")
		return c
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if b.cfg.HostCapacityProvider != nil {
		if capInfo, err := b.cfg.HostCapacityProvider(ctx); err == nil && capInfo.CPUCores > 0 {
			return capInfo
		}
	}
	capInfo, _ := ReadProcHostCapacity(b.procRoot)
	return capInfo
}

// SemaphoreCap returns the current effective concurrency limit for the host semaphore.
func (b *Broker) SemaphoreCap(ctx context.Context) int {
	capInfo := b.HostCapacity(ctx)
	return b.effectiveCapFor(capInfo)
}

func (b *Broker) effectiveCapFor(capInfo HostCapacity) int {
	cores := capInfo.CPUCores
	if cores < 1 {
		cores = max(1, runtime.NumCPU())
	}
	limit := EffectiveSemaphoreCap(b.cfg.MaxConcurrent, cores)
	if b.cfg.MaxLoadPerCore > 0 && capInfo.LoadAvg1m > 0 && capInfo.LoadAvg1m > float64(cores)*b.cfg.MaxLoadPerCore {
		return 1
	}
	if b.cfg.MinFreeRAMBytes > 0 && capInfo.FreeRAMBytes > 0 && capInfo.FreeRAMBytes < b.cfg.MinFreeRAMBytes {
		return 1
	}
	return limit
}

// ValidateCommand performs fail-closed validation and normalization on workspaceDir, argv, and env.
func (b *Broker) ValidateCommand(workspaceDir string, argv []string, env map[string]string) (NormalizedCommand, error) {
	if b == nil {
		return NormalizedCommand{}, ErrBrokerClosed
	}
	wsDir, err := validateWorkspaceDir(workspaceDir)
	if err != nil {
		b.recordRejected()
		return NormalizedCommand{}, err
	}
	normArgv, err := validateAndNormalizeArgv(wsDir, b.homeDir, argv)
	if err != nil {
		b.recordRejected()
		return NormalizedCommand{}, err
	}
	childEnv, envSubset, effGoCache, effProcs, err := b.validateAndBuildEnv(wsDir, env)
	if err != nil {
		b.recordRejected()
		return NormalizedCommand{}, err
	}
	return NormalizedCommand{
		WorkspaceDir: wsDir,
		Argv:         normArgv,
		GoCacheDir:   effGoCache,
		GOMAXPROCS:   effProcs,
		Env:          childEnv,
		EnvSubset:    envSubset,
	}, nil
}

// Run validates, checks cache, coalesces concurrent identical requests via single-flight,
// enforces the host-wide CPU semaphore, executes the command directly via exec.CommandContext
// (zero shell interpolation), and returns an Ed25519-signed ExecutionReceipt.
func (b *Broker) Run(ctx context.Context, req RunRequest) (RunResult, error) {
	if b == nil {
		return RunResult{}, ErrBrokerClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RunResult{}, err
	}

	b.flightsMu.Lock()
	closed := b.closed
	b.flightsMu.Unlock()
	if closed {
		return RunResult{}, ErrBrokerClosed
	}

	norm, err := b.ValidateCommand(req.WorkspaceDir, req.Argv, req.Env)
	if err != nil {
		return RunResult{}, err
	}

	wsKey := strings.TrimSpace(req.WorkspaceKey)
	if wsKey == "" {
		wsKey = norm.WorkspaceDir
	}

	baseCommitSHA := strings.TrimSpace(req.BaseCommitSHA)
	treeSHA256 := strings.TrimSpace(req.TreeSHA256)
	if treeSHA256 == "" {
		var detectedBase, detectedTree string
		if b.cfg.TreeHashProvider != nil {
			detectedBase, detectedTree, err = b.cfg.TreeHashProvider(ctx, norm.WorkspaceDir)
		} else {
			detectedBase, detectedTree, err = ComputeWorkspaceTreeHash(ctx, norm.WorkspaceDir)
		}
		if err != nil {
			return RunResult{}, err
		}
		if baseCommitSHA == "" {
			baseCommitSHA = detectedBase
		}
		treeSHA256 = detectedTree
	}

	pkgClosureHash := strings.TrimSpace(req.PkgClosureHash)
	if pkgClosureHash == "" {
		if b.cfg.PkgClosureProvider != nil {
			pkgClosureHash, err = b.cfg.PkgClosureProvider(ctx, norm.WorkspaceDir, norm.Argv)
		} else {
			pkgClosureHash, err = ComputePkgClosureHash(ctx, norm.WorkspaceDir, norm.Argv)
		}
		if err != nil {
			return RunResult{}, err
		}
	}

	cacheKey := ComputeCacheKey(treeSHA256, pkgClosureHash, norm.Argv, norm.EnvSubset)

	if !req.BypassCache && b.cache != nil {
		if cached, hit, gErr := b.cache.Get(ctx, cacheKey); gErr == nil && hit {
			b.statsMu.Lock()
			b.cacheHits++
			b.statsMu.Unlock()
			capInfo := b.HostCapacity(ctx)
			return RunResult{
				Receipt:      cached,
				CacheKey:     cacheKey,
				CacheHit:     true,
				SharedCount:  1,
				Capacity:     capInfo,
				EffectiveCap: b.effectiveCapFor(capInfo),
			}, nil
		}
	}

	b.flightsMu.Lock()
	if b.closed {
		b.flightsMu.Unlock()
		return RunResult{}, ErrBrokerClosed
	}
	fl, exists := b.flights[cacheKey]
	isLeader := !exists
	if !exists {
		flightCtx, cancelFlight := context.WithCancel(b.baseCtx)
		fl = &execFlight{
			key:          cacheKey,
			done:         make(chan struct{}),
			cancel:       cancelFlight,
			refs:         1,
			totalCallers: 1,
		}
		b.flights[cacheKey] = fl
		b.flightsMu.Unlock()

		go b.runFlight(flightCtx, fl, norm, wsKey, baseCommitSHA, treeSHA256, pkgClosureHash, cacheKey, req.Timeout, req.BypassCache)
	} else {
		fl.refs++
		fl.totalCallers++
		b.flightsMu.Unlock()
		b.statsMu.Lock()
		b.coalescedHits++
		b.statsMu.Unlock()
	}

	select {
	case <-fl.done:
		b.flightsMu.Lock()
		sharedCount := fl.totalCallers
		b.flightsMu.Unlock()
		if fl.err != nil {
			return RunResult{}, fl.err
		}
		return RunResult{
			Receipt:      fl.receipt.Clone(),
			CacheKey:     cacheKey,
			CacheHit:     fl.cacheHit,
			Coalesced:    !isLeader,
			Shared:       sharedCount > 1,
			SharedCount:  sharedCount,
			Capacity:     fl.capacity,
			EffectiveCap: fl.effectiveCap,
		}, nil
	case <-ctx.Done():
		b.releaseFlightRef(fl)
		return RunResult{}, ctx.Err()
	}
}

func (b *Broker) releaseFlightRef(fl *execFlight) {
	b.flightsMu.Lock()
	if fl.refs > 0 {
		fl.refs--
	}
	shouldCancel := fl.refs == 0 && !fl.finished
	b.flightsMu.Unlock()
	if shouldCancel && fl.cancel != nil {
		fl.cancel()
	}
}

// EffectiveTimeout clamps reqTimeout to [1ns, MaxTimeout], defaulting to DefaultTimeout.
func (b *Broker) EffectiveTimeout(reqTimeout time.Duration) time.Duration {
	if b == nil {
		return DefaultTimeout
	}
	t := reqTimeout
	if t <= 0 {
		t = b.defaultTimeout
	}
	if t > b.maxTimeout {
		t = b.maxTimeout
	}
	return t
}

func (b *Broker) runFlight(
	flightCtx context.Context,
	fl *execFlight,
	norm NormalizedCommand,
	wsKey, baseCommitSHA, treeSHA256, pkgClosureHash, cacheKey string,
	reqTimeout time.Duration,
	bypassCache bool,
) {
	defer fl.cancel()

	var (
		receipt  ExecutionReceipt
		capInfo  HostCapacity
		effCap   int
		cacheHit bool
		runErr   error
	)

	defer func() {
		b.flightsMu.Lock()
		fl.receipt = receipt
		fl.capacity = capInfo
		fl.effectiveCap = effCap
		fl.cacheHit = cacheHit
		fl.err = runErr
		fl.finished = true
		if cur, ok := b.flights[fl.key]; ok && cur == fl {
			delete(b.flights, fl.key)
		}
		b.flightsMu.Unlock()
		close(fl.done)
	}()

	// Re-check cache before acquiring semaphore in case a concurrent earlier
	// flight populated it right before this flight entered.
	if !bypassCache && b.cache != nil {
		if cached, hit, gErr := b.cache.Get(flightCtx, cacheKey); gErr == nil && hit {
			capInfo = b.HostCapacity(flightCtx)
			effCap = b.effectiveCapFor(capInfo)
			receipt = cached
			cacheHit = true
			return
		}
	}

	if err := b.sem.acquire(flightCtx, func(c context.Context) int {
		return b.SemaphoreCap(c)
	}); err != nil {
		runErr = err
		return
	}
	defer b.sem.release()

	capInfo = b.HostCapacity(flightCtx)
	effCap = b.effectiveCapFor(capInfo)

	timeout := b.EffectiveTimeout(reqTimeout)
	execCtx, cancelTimeout := context.WithTimeout(flightCtx, timeout)
	defer cancelTimeout()

	if norm.GoCacheDir != "" {
		_ = os.MkdirAll(norm.GoCacheDir, 0o755)
	}

	b.statsMu.Lock()
	b.executions++
	b.statsMu.Unlock()

	writer := newBoundedTailHashWriter(MaxStdoutTailBytes)
	out, err := b.runner(execCtx, ExecSpec{
		Dir:    norm.WorkspaceDir,
		Argv:   append([]string(nil), norm.Argv...),
		Env:    append([]string(nil), norm.Env...),
		Stdout: writer,
	})
	if err != nil {
		runErr = err
		return
	}

	unsigned := ExecutionReceipt{
		Domain:          ExecutionReceiptDomain,
		RunnerID:        b.runnerID,
		WorkspaceKey:    wsKey,
		BaseCommitSHA:   baseCommitSHA,
		TreeSHA256:      treeSHA256,
		PkgClosureHash:  pkgClosureHash,
		CacheKey:        cacheKey,
		CommandArgv:     norm.Argv,
		ExitCode:        out.ExitCode,
		StdoutSHA256:    out.StdoutSHA256,
		StdoutTail:      out.StdoutTail,
		StdoutBytes:     out.StdoutBytes,
		StdoutTruncated: out.StdoutTruncated,
		DurationMs:      out.DurationMs,
		TimestampUTC:    b.nowFn().UTC(),
	}
	signed, err := SignExecutionReceipt(b.privKey, unsigned)
	if err != nil {
		runErr = err
		return
	}
	receipt = signed

	if b.cache != nil && (signed.ExitCode == 0 || b.cfg.CacheNonZeroExit) {
		_ = b.cache.Put(flightCtx, cacheKey, signed)
	}
}

// Stats returns live broker execution, coalescing, concurrency, and cache statistics.
func (b *Broker) Stats() BrokerStats {
	if b == nil {
		return BrokerStats{}
	}
	b.statsMu.Lock()
	execs := b.executions
	coal := b.coalescedHits
	hits := b.cacheHits
	rej := b.rejectedCmds
	b.statsMu.Unlock()

	inFlight, peak := b.sem.stats()

	b.flightsMu.Lock()
	activeFlights := len(b.flights)
	b.flightsMu.Unlock()

	return BrokerStats{
		Executions:     execs,
		CoalescedHits:  coal,
		CacheHits:      hits,
		RejectedCmds:   rej,
		PeakConcurrent: peak,
		InFlightSem:    inFlight,
		ActiveFlights:  activeFlights,
		Cache:          b.cache.Stats(),
	}
}

func (b *Broker) recordRejected() {
	b.statsMu.Lock()
	b.rejectedCmds++
	b.statsMu.Unlock()
}

func defaultCommandRunner(ctx context.Context, spec ExecSpec) (ExecOutput, error) {
	writer := spec.Stdout
	if writer == nil {
		writer = newBoundedTailHashWriter(MaxStdoutTailBytes)
	}
	cmd := exec.CommandContext(ctx, spec.Argv[0], spec.Argv[1:]...)
	cmd.Dir = spec.Dir
	cmd.Env = spec.Env
	cmd.Stdout = writer
	cmd.Stderr = writer
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process != nil && cmd.Process.Pid > 0 {
			return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		return nil
	}
	cmd.WaitDelay = 2 * time.Second

	start := time.Now()
	err := cmd.Run()
	durMs := max(int64(0), time.Since(start).Milliseconds())

	shaHex, tailStr, totalBytes, truncated := writer.finalize()

	if ctxErr := ctx.Err(); ctxErr != nil {
		return ExecOutput{}, ctxErr
	}
	exitCode := 0
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			return ExecOutput{}, fmt.Errorf("buildbroker: exec %q: %w", spec.Argv[0], err)
		}
	}
	return ExecOutput{
		ExitCode:        exitCode,
		StdoutSHA256:    shaHex,
		StdoutTail:      tailStr,
		StdoutBytes:     totalBytes,
		StdoutTruncated: truncated,
		DurationMs:      durMs,
	}, nil
}

// ComputeCacheKey computes SHA-256(workspace_tree_sha256 || pkg_closure_hash || canonical_argv || env_subset)
// with length-prefixed canonical framing.
func ComputeCacheKey(treeSHA256, pkgClosureHash string, canonicalArgv []string, envSubset map[string]string) string {
	h := sha256.New()
	writeLenField(h, "nexum/buildbroker-key/v1")
	writeLenField(h, treeSHA256)
	writeLenField(h, pkgClosureHash)
	writeUint32(h, uint32(len(canonicalArgv)))
	for _, arg := range canonicalArgv {
		writeLenField(h, arg)
	}
	keys := make([]string, 0, len(envSubset))
	for k := range envSubset {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	writeUint32(h, uint32(len(keys)))
	for _, k := range keys {
		writeLenField(h, k)
		writeLenField(h, envSubset[k])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func writeUint32(h hash.Hash, v uint32) {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], v)
	_, _ = h.Write(buf[:])
}

func writeLenField(h hash.Hash, s string) {
	writeUint32(h, uint32(len(s)))
	_, _ = h.Write([]byte(s))
}

func resolveHomeDir(explicit string) (string, error) {
	raw := strings.TrimSpace(explicit)
	if raw == "" {
		var err error
		raw, err = os.UserHomeDir()
		if err != nil || strings.TrimSpace(raw) == "" {
			raw = strings.TrimSpace(os.Getenv("HOME"))
		}
	}
	if raw == "" {
		return "", fmt.Errorf("%w: unable to resolve HOME directory", ErrForbiddenEnv)
	}
	if hasDotDotSegment(raw) {
		return "", fmt.Errorf("%w: HOME directory contains path traversal: %q", ErrPathTraversal, raw)
	}
	abs, err := filepath.Abs(raw)
	if err != nil {
		return "", fmt.Errorf("%w: invalid HOME directory %q: %v", ErrForbiddenEnv, raw, err)
	}
	return filepath.Clean(abs), nil
}

func validateGoCachePath(homeDir, raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", fmt.Errorf("%w: GOCACHE cannot be empty", ErrForbiddenEnv)
	}
	if strings.IndexByte(raw, 0) >= 0 {
		return "", fmt.Errorf("%w: GOCACHE contains NUL byte", ErrForbiddenEnv)
	}
	if hasDotDotSegment(raw) {
		return "", fmt.Errorf("%w: GOCACHE contains path traversal: %q", ErrPathTraversal, raw)
	}
	if !filepath.IsAbs(raw) {
		return "", fmt.Errorf("%w: GOCACHE must be an absolute path inside HOME (%s): %q", ErrForbiddenEnv, homeDir, raw)
	}
	clean := filepath.Clean(raw)
	if strings.HasPrefix(clean, "/tmp/go-build") || strings.HasPrefix(clean, "/var/tmp/go-build") {
		return "", fmt.Errorf("%w: /tmp/go-build* is prohibited for GOCACHE (%q)", ErrForbiddenEnv, clean)
	}
	rel, err := filepath.Rel(homeDir, clean)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: GOCACHE %q must reside strictly inside HOME %q", ErrForbiddenEnv, clean, homeDir)
	}
	evalHome, hErr := evalPathWithMissingLeaf(homeDir)
	if hErr != nil {
		return "", fmt.Errorf("%w: invalid HOME symlink %q: %v", ErrPathTraversal, homeDir, hErr)
	}
	evalClean, cErr := evalPathWithMissingLeaf(clean)
	if cErr != nil {
		return "", fmt.Errorf("%w: invalid GOCACHE symlink %q: %v", ErrPathTraversal, clean, cErr)
	}
	if strings.HasPrefix(evalClean, "/tmp/go-build") || strings.HasPrefix(evalClean, "/var/tmp/go-build") {
		return "", fmt.Errorf("%w: GOCACHE symlink target %q resolves to /tmp/go-build*", ErrForbiddenEnv, evalClean)
	}
	evalRel, evalErr := filepath.Rel(evalHome, evalClean)
	if evalErr != nil || evalRel == "." || evalRel == ".." || strings.HasPrefix(evalRel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: GOCACHE target %q escapes HOME %q", ErrForbiddenEnv, evalClean, evalHome)
	}
	return clean, nil
}

func validateWorkspaceDir(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("%w: workspace_dir is required", ErrInvalidCommand)
	}
	if strings.IndexByte(trimmed, 0) >= 0 {
		return "", fmt.Errorf("%w: workspace_dir contains NUL byte", ErrPathTraversal)
	}
	if hasDotDotSegment(trimmed) {
		return "", fmt.Errorf("%w: workspace_dir contains traversal: %q", ErrPathTraversal, raw)
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return "", fmt.Errorf("%w: invalid workspace_dir %q: %v", ErrInvalidCommand, raw, err)
	}
	clean := filepath.Clean(abs)
	info, err := os.Stat(clean)
	if err != nil {
		return "", fmt.Errorf("%w: stat workspace_dir %q: %v", ErrInvalidCommand, clean, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: workspace_dir %q is not a directory", ErrInvalidCommand, clean)
	}
	return clean, nil
}

func hasDotDotSegment(raw string) bool {
	if raw == ".." {
		return true
	}
	parts := strings.FieldsFunc(raw, func(r rune) bool {
		return r == '/' || r == '\\'
	})
	return slices.Contains(parts, "..")
}

func validateArgTraversal(wsDir, arg string) error {
	checkVal := func(v string) error {
		if hasDotDotSegment(v) {
			return fmt.Errorf("%w: traversal segment '..' rejected in %q", ErrPathTraversal, arg)
		}
		return nil
	}
	if err := checkVal(arg); err != nil {
		return err
	}
	if eq := strings.IndexByte(arg, '='); eq >= 0 {
		val := arg[eq+1:]
		if err := checkVal(val); err != nil {
			return err
		}
		flag := strings.TrimSpace(arg[:eq])
		if flag == "-C" || strings.EqualFold(flag, "--directory") || strings.EqualFold(flag, "--manifest-path") {
			if err := ensureInsideWorkspace(wsDir, val); err != nil {
				return err
			}
		}
	}
	return nil
}

func evalPathWithMissingLeaf(p string) (string, error) {
	clean := filepath.Clean(p)
	for depth := 0; depth < 32; depth++ {
		if resolved, err := filepath.EvalSymlinks(clean); err == nil {
			return resolved, nil
		}
		var tail []string
		cur := clean
		followedLink := false
		for {
			if resolved, err := filepath.EvalSymlinks(cur); err == nil {
				for i := len(tail) - 1; i >= 0; i-- {
					resolved = filepath.Join(resolved, tail[i])
				}
				return resolved, nil
			}
			if info, lErr := os.Lstat(cur); lErr == nil && info.Mode()&os.ModeSymlink != 0 {
				if target, rErr := os.Readlink(cur); rErr == nil {
					if !filepath.IsAbs(target) {
						target = filepath.Join(filepath.Dir(cur), target)
					}
					for i := len(tail) - 1; i >= 0; i-- {
						target = filepath.Join(target, tail[i])
					}
					clean = filepath.Clean(target)
					followedLink = true
					break
				}
			}
			parent := filepath.Dir(cur)
			if parent == cur {
				return clean, nil
			}
			tail = append(tail, filepath.Base(cur))
			cur = parent
		}
		if !followedLink {
			return clean, nil
		}
	}
	return "", errors.New("symlink resolution depth exceeded")
}

func ensureInsideWorkspace(wsDir, target string) error {
	target = strings.TrimSpace(target)
	if target == "" {
		return fmt.Errorf("%w: empty directory flag target", ErrPathTraversal)
	}
	if hasDotDotSegment(target) {
		return fmt.Errorf("%w: traversal in directory target %q", ErrPathTraversal, target)
	}
	resolved := target
	if !filepath.IsAbs(resolved) {
		resolved = filepath.Join(wsDir, resolved)
	}
	clean := filepath.Clean(resolved)
	rel, err := filepath.Rel(wsDir, clean)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%w: path %q escapes workspace %q", ErrPathTraversal, target, wsDir)
	}
	evalWS, wErr := evalPathWithMissingLeaf(wsDir)
	if wErr != nil {
		return fmt.Errorf("%w: invalid workspace symlink %q: %v", ErrPathTraversal, wsDir, wErr)
	}
	evalTarget, tErr := evalPathWithMissingLeaf(clean)
	if tErr != nil {
		return fmt.Errorf("%w: invalid target symlink %q: %v", ErrPathTraversal, target, tErr)
	}
	evalRel, evalErr := filepath.Rel(evalWS, evalTarget)
	if evalErr != nil || evalRel == ".." || strings.HasPrefix(evalRel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%w: path %q resolves via symlink outside workspace %q", ErrPathTraversal, target, wsDir)
	}
	return nil
}

func isForbiddenFlagToken(tok string) bool {
	lower := strings.ToLower(strings.TrimSpace(tok))
	switch {
	case lower == "-exec", lower == "--exec", strings.HasPrefix(lower, "-exec="), strings.HasPrefix(lower, "--exec="):
		return true
	case lower == "-toolexec", lower == "--toolexec", strings.HasPrefix(lower, "-toolexec="), strings.HasPrefix(lower, "--toolexec="):
		return true
	case lower == "-vettool", lower == "--vettool", strings.HasPrefix(lower, "-vettool="), strings.HasPrefix(lower, "--vettool="):
		return true
	default:
		return false
	}
}

func hasForbiddenLinkerFlag(val string) bool {
	lower := strings.ToLower(val)
	return strings.Contains(lower, "-extld") || strings.Contains(lower, "-plugin")
}

func validateAndNormalizeArgv(wsDir, homeDir string, argv []string) ([]string, error) {
	if len(argv) == 0 {
		return nil, fmt.Errorf("%w: argv cannot be empty", ErrInvalidCommand)
	}
	exe := argv[0]
	if !IsAllowedCommand(exe) {
		return nil, fmt.Errorf("%w: executable %q is not in allowlist", ErrInvalidCommand, exe)
	}
	for i, arg := range argv {
		if strings.IndexByte(arg, 0) >= 0 {
			return nil, fmt.Errorf("%w: NUL byte in argv[%d]", ErrForbiddenFlag, i)
		}
		if i == 0 {
			continue
		}
		if err := validateArgTraversal(wsDir, arg); err != nil {
			return nil, err
		}
	}

	out := append([]string(nil), argv...)

	goSubIdx, goSubCmd := -1, ""
	if exe == "go" {
		goSubIdx, goSubCmd = findGoSubcommand(out)
	}

	// For `go test`, only `-args` (after the subcommand) stops cmd/go flag parsing;
	// `--` never stops `-toolexec`/`-exec`/`-vettool`.
	pastToolFlags := false
	for i := 1; i < len(out); i++ {
		arg := out[i]
		if (exe == "go" && goSubCmd == "test" && i > goSubIdx && arg == "-args") || (exe != "go" && arg == "--") {
			pastToolFlags = true
			continue
		}
		if !pastToolFlags && isForbiddenFlagToken(arg) {
			return nil, fmt.Errorf("%w: %q is forbidden", ErrForbiddenFlag, arg)
		}
		lower := strings.ToLower(arg)
		if !pastToolFlags && (arg == "-C" || lower == "--directory" || lower == "--manifest-path") {
			if i+1 >= len(out) {
				return nil, fmt.Errorf("%w: missing path value for %s", ErrPathTraversal, arg)
			}
			if err := ensureInsideWorkspace(wsDir, out[i+1]); err != nil {
				return nil, err
			}
		}
		if eq := strings.IndexByte(arg, '='); eq > 0 {
			lhs := strings.TrimSpace(strings.TrimRight(arg[:eq], ":+?!"))
			if strings.EqualFold(lhs, "GOCACHE") {
				val := arg[eq+1:]
				if _, err := validateGoCachePath(homeDir, val); err != nil {
					return nil, err
				}
			}
		}
		if !pastToolFlags {
			if err := validateCommandSpecificArg(wsDir, exe, out, i); err != nil {
				return nil, err
			}
		}
	}

	if exe == "go" {
		subIdx, subCmd := goSubIdx, goSubCmd
		switch subCmd {
		case "generate", "tool":
			return nil, fmt.Errorf("%w: 'go %s' is forbidden", ErrForbiddenFlag, subCmd)
		case "env":
			for i := subIdx + 1; i < len(out); i++ {
				if out[i] == "-w" || strings.HasPrefix(out[i], "-w=") {
					return nil, fmt.Errorf("%w: 'go env -w' is forbidden", ErrForbiddenFlag)
				}
			}
		case "test", "build":
			hasP := false
			for i := subIdx + 1; i < len(out); i++ {
				a := out[i]
				if a == "--" || a == "-args" {
					break
				}
				if a == "-p" || a == "--p" {
					if i+1 >= len(out) {
						return nil, fmt.Errorf("%w: %s requires a positive integer", ErrInvalidCommand, a)
					}
					n, err := strconv.Atoi(out[i+1])
					if err != nil || n < 1 {
						return nil, fmt.Errorf("%w: invalid %s value %q", ErrInvalidCommand, a, out[i+1])
					}
					hasP = true
					i++
					continue
				}
				if strings.HasPrefix(a, "-p=") || strings.HasPrefix(a, "--p=") {
					val := a[strings.IndexByte(a, '=')+1:]
					n, err := strconv.Atoi(val)
					if err != nil || n < 1 {
						return nil, fmt.Errorf("%w: invalid -p value %q", ErrInvalidCommand, val)
					}
					hasP = true
				}
			}
			if !hasP {
				injected := make([]string, 0, len(out)+2)
				injected = append(injected, out[:subIdx+1]...)
				injected = append(injected, "-p", strconv.Itoa(DefaultGoParallelism))
				injected = append(injected, out[subIdx+1:]...)
				out = injected
			}
		}
	}

	return out, nil
}

func validateCommandSpecificArg(wsDir, exe string, args []string, idx int) error {
	arg := args[idx]
	lower := strings.ToLower(arg)

	switch exe {
	case "go":
		switch {
		case lower == "-ldflags" || lower == "--ldflags":
			if idx+1 < len(args) && hasForbiddenLinkerFlag(args[idx+1]) {
				return fmt.Errorf("%w: external linker/plugin flags in %s are forbidden", ErrForbiddenFlag, arg)
			}
		case strings.HasPrefix(lower, "-ldflags=") || strings.HasPrefix(lower, "--ldflags="):
			if hasForbiddenLinkerFlag(arg[strings.IndexByte(arg, '=')+1:]) {
				return fmt.Errorf("%w: external linker/plugin flags in %q are forbidden", ErrForbiddenFlag, arg)
			}
		case lower == "-overlay" || lower == "--overlay" || lower == "-modfile" || lower == "--modfile":
			if idx+1 >= len(args) {
				return fmt.Errorf("%w: missing path value for %s", ErrPathTraversal, arg)
			}
			return ensureInsideWorkspace(wsDir, args[idx+1])
		case strings.HasPrefix(lower, "-overlay=") || strings.HasPrefix(lower, "--overlay=") || strings.HasPrefix(lower, "-modfile=") || strings.HasPrefix(lower, "--modfile="):
			return ensureInsideWorkspace(wsDir, arg[strings.IndexByte(arg, '=')+1:])
		}
	case "make":
		if eq := strings.IndexByte(arg, '='); eq > 0 {
			lhs := strings.TrimSpace(strings.TrimRight(arg[:eq], ":+?!"))
			lhsUpper := strings.ToUpper(lhs)
			switch lhsUpper {
			case "SHELL", "MAKESHELL", ".SHELLFLAGS", "MAKE", "PATH", "HOME", "XDG_CONFIG_HOME", "CC", "CXX", "FC", "LD", "AS", "AR", "GOFLAGS", "GOENV":
				return fmt.Errorf("%w: overriding make %s is forbidden", ErrForbiddenFlag, lhs)
			default:
				if isForbiddenEnvKey(lhsUpper) {
					return fmt.Errorf("%w: overriding make %s is forbidden", ErrForbiddenFlag, lhs)
				}
			}
		}
		if lower == "--eval" || strings.HasPrefix(lower, "--eval=") || lower == "-e" || lower == "--environment-overrides" {
			return fmt.Errorf("%w: make flag %q is forbidden", ErrForbiddenFlag, arg)
		}
		if strings.HasPrefix(arg, "-C") && arg != "-C" && !strings.HasPrefix(arg, "-C=") {
			return ensureInsideWorkspace(wsDir, arg[2:])
		}
		if strings.HasPrefix(arg, "-f") && arg != "-f" && !strings.HasPrefix(arg, "-f=") {
			return ensureInsideWorkspace(wsDir, arg[2:])
		}
		if strings.HasPrefix(arg, "-I") && arg != "-I" && !strings.HasPrefix(arg, "-I=") {
			return ensureInsideWorkspace(wsDir, arg[2:])
		}
		if arg == "-f" || lower == "--file" || lower == "--makefile" || arg == "-I" || lower == "--include-dir" {
			if idx+1 >= len(args) {
				return fmt.Errorf("%w: missing path value for %s", ErrPathTraversal, arg)
			}
			return ensureInsideWorkspace(wsDir, args[idx+1])
		}
		if strings.HasPrefix(lower, "-f=") || strings.HasPrefix(lower, "--file=") || strings.HasPrefix(lower, "--makefile=") || strings.HasPrefix(lower, "--include-dir=") {
			return ensureInsideWorkspace(wsDir, arg[strings.IndexByte(arg, '=')+1:])
		}
	case "npm":
		if lower == "--script-shell" || strings.HasPrefix(lower, "--script-shell=") ||
			lower == "--shell" || strings.HasPrefix(lower, "--shell=") ||
			lower == "--onload-script" || strings.HasPrefix(lower, "--onload-script=") ||
			lower == "--userconfig" || strings.HasPrefix(lower, "--userconfig=") ||
			lower == "--globalconfig" || strings.HasPrefix(lower, "--globalconfig=") {
			return fmt.Errorf("%w: npm flag %q is forbidden", ErrForbiddenFlag, arg)
		}
		if lower == "--prefix" && idx+1 < len(args) {
			return ensureInsideWorkspace(wsDir, args[idx+1])
		}
		if strings.HasPrefix(lower, "--prefix=") {
			return ensureInsideWorkspace(wsDir, arg[len("--prefix="):])
		}
	case "cargo":
		checkCargoCfg := func(v string) error {
			lv := strings.ToLower(strings.TrimSpace(v))
			if !strings.Contains(lv, "=") {
				return fmt.Errorf("%w: cargo --config file path %q is forbidden", ErrForbiddenFlag, v)
			}
			if strings.Contains(lv, "rustc") || strings.Contains(lv, "linker") || strings.Contains(lv, "runner") || strings.Contains(lv, "env.") || strings.Contains(lv, "script") {
				return fmt.Errorf("%w: cargo --config override %q is forbidden", ErrForbiddenFlag, v)
			}
			return nil
		}
		if lower == "--config" {
			if idx+1 >= len(args) {
				return fmt.Errorf("%w: missing value for %s", ErrForbiddenFlag, arg)
			}
			return checkCargoCfg(args[idx+1])
		}
		if strings.HasPrefix(lower, "--config=") {
			return checkCargoCfg(arg[len("--config="):])
		}
	case "pytest":
		if arg == "-c" || lower == "--rootdir" || lower == "--confcutdir" || lower == "--basetemp" {
			if idx+1 >= len(args) {
				return fmt.Errorf("%w: missing path value for %s", ErrPathTraversal, arg)
			}
			return ensureInsideWorkspace(wsDir, args[idx+1])
		}
		if strings.HasPrefix(lower, "-c=") || strings.HasPrefix(lower, "--rootdir=") || strings.HasPrefix(lower, "--confcutdir=") || strings.HasPrefix(lower, "--basetemp=") {
			return ensureInsideWorkspace(wsDir, arg[strings.IndexByte(arg, '=')+1:])
		}
	}
	return nil
}

func findGoSubcommand(argv []string) (int, string) {
	for i := 1; i < len(argv); i++ {
		a := argv[i]
		if a == "-C" {
			i++
			continue
		}
		if strings.HasPrefix(a, "-C=") || strings.HasPrefix(a, "-") {
			continue
		}
		return i, a
	}
	return -1, ""
}

func (b *Broker) validateAndBuildEnv(wsDir string, reqEnv map[string]string) (childEnv []string, envSubset map[string]string, effGoCache string, effProcs int, err error) {
	effGoCache = b.goCacheDir
	effProcs = b.gomaxprocs

	validatedCustom := make(map[string]string, len(reqEnv))
	for k, v := range reqEnv {
		if k == "" || strings.ContainsAny(k, "=\x00\r\n \t") {
			return nil, nil, "", 0, fmt.Errorf("%w: invalid environment variable key %q", ErrForbiddenEnv, k)
		}
		if strings.IndexByte(v, 0) >= 0 {
			return nil, nil, "", 0, fmt.Errorf("%w: NUL byte in environment variable %q", ErrForbiddenEnv, k)
		}
		upper := strings.ToUpper(k)
		if isForbiddenEnvKey(upper) || upper == "PATH" || upper == "HOME" || upper == "XDG_CONFIG_HOME" {
			return nil, nil, "", 0, fmt.Errorf("%w: forbidden environment variable %q", ErrForbiddenEnv, k)
		}
		switch upper {
		case "GOCACHE":
			cleanGC, gErr := validateGoCachePath(b.homeDir, v)
			if gErr != nil {
				return nil, nil, "", 0, gErr
			}
			effGoCache = cleanGC
		case "GOMAXPROCS":
			n, pErr := strconv.Atoi(strings.TrimSpace(v))
			if pErr != nil || n < 1 {
				return nil, nil, "", 0, fmt.Errorf("%w: invalid GOMAXPROCS %q", ErrForbiddenEnv, v)
			}
			if n > b.gomaxprocs {
				n = b.gomaxprocs
			}
			effProcs = n
		case "GOFLAGS":
			if err := validateGOFLAGS(wsDir, v); err != nil {
				return nil, nil, "", 0, err
			}
			validatedCustom["GOFLAGS"] = v
		default:
			validatedCustom[k] = v
		}
	}

	envMap := make(map[string]string)
	for _, entry := range os.Environ() {
		eq := strings.IndexByte(entry, '=')
		if eq <= 0 {
			continue
		}
		k, v := entry[:eq], entry[eq+1:]
		upper := strings.ToUpper(k)
		if isForbiddenEnvKey(upper) {
			continue
		}
		if upper == "GOCACHE" || upper == "GOMAXPROCS" {
			continue
		}
		if upper == "GOFLAGS" {
			if validateGOFLAGS(wsDir, v) != nil {
				continue
			}
		}
		envMap[k] = v
	}

	envMap["HOME"] = b.homeDir
	envMap["GOCACHE"] = effGoCache
	envMap["GOMAXPROCS"] = strconv.Itoa(effProcs)
	envMap["GOENV"] = "off"
	envMap["GOTOOLCHAIN"] = "local"
	for k, v := range validatedCustom {
		envMap[k] = v
	}

	envSubset = make(map[string]string, len(trackedSubsetEnvKeys)+len(validatedCustom))
	for _, k := range trackedSubsetEnvKeys {
		if v, ok := envMap[k]; ok {
			envSubset[k] = v
		}
	}
	for k, v := range validatedCustom {
		envSubset[k] = v
	}

	keys := make([]string, 0, len(envMap))
	for k := range envMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	childEnv = make([]string, 0, len(keys))
	for _, k := range keys {
		childEnv = append(childEnv, k+"="+envMap[k])
	}
	return childEnv, envSubset, effGoCache, effProcs, nil
}

func splitQuotedFields(raw string) ([]string, error) {
	var args []string
	var cur strings.Builder
	inToken := false
	var quote byte
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if quote != 0 {
			if c == quote {
				quote = 0
				continue
			}
			if quote == '"' && c == '\\' && i+1 < len(raw) {
				i++
				cur.WriteByte(raw[i])
				continue
			}
			cur.WriteByte(c)
			continue
		}
		switch c {
		case ' ', '\t', '\r', '\n':
			if inToken {
				args = append(args, cur.String())
				cur.Reset()
				inToken = false
			}
		case '\'', '"':
			quote = c
			inToken = true
		case '\\':
			inToken = true
			if i+1 < len(raw) {
				i++
				cur.WriteByte(raw[i])
			}
		default:
			inToken = true
			cur.WriteByte(c)
		}
	}
	if quote != 0 {
		return nil, fmt.Errorf("%w: unclosed quote in GOFLAGS", ErrForbiddenEnv)
	}
	if inToken {
		args = append(args, cur.String())
	}
	return args, nil
}

func validateGOFLAGS(wsDir, raw string) error {
	toks, err := splitQuotedFields(raw)
	if err != nil {
		return err
	}
	for i := 0; i < len(toks); i++ {
		tok := toks[i]
		if isForbiddenFlagToken(tok) {
			return fmt.Errorf("%w: GOFLAGS contains forbidden flag %q", ErrForbiddenFlag, tok)
		}
		if hasDotDotSegment(tok) {
			return fmt.Errorf("%w: GOFLAGS contains traversal %q", ErrPathTraversal, tok)
		}
		lower := strings.ToLower(tok)
		if (lower == "-ldflags" || lower == "--ldflags") && i+1 < len(toks) && hasForbiddenLinkerFlag(toks[i+1]) {
			return fmt.Errorf("%w: GOFLAGS external linker/plugin flag is forbidden", ErrForbiddenFlag)
		}
		if (strings.HasPrefix(lower, "-ldflags=") || strings.HasPrefix(lower, "--ldflags=")) && hasForbiddenLinkerFlag(tok[strings.IndexByte(tok, '=')+1:]) {
			return fmt.Errorf("%w: GOFLAGS external linker/plugin flag is forbidden", ErrForbiddenFlag)
		}
		if tok == "-C" || lower == "--directory" || lower == "-overlay" || lower == "--overlay" || lower == "-modfile" || lower == "--modfile" {
			if i+1 >= len(toks) {
				return fmt.Errorf("%w: GOFLAGS missing path value for %s", ErrPathTraversal, tok)
			}
			if err := ensureInsideWorkspace(wsDir, toks[i+1]); err != nil {
				return err
			}
		}
		if strings.HasPrefix(tok, "-C=") || strings.HasPrefix(lower, "--directory=") ||
			strings.HasPrefix(lower, "-overlay=") || strings.HasPrefix(lower, "--overlay=") ||
			strings.HasPrefix(lower, "-modfile=") || strings.HasPrefix(lower, "--modfile=") {
			if err := ensureInsideWorkspace(wsDir, tok[strings.IndexByte(tok, '=')+1:]); err != nil {
				return err
			}
		}
		if tok == "-p" || lower == "--p" {
			if i+1 >= len(toks) {
				return fmt.Errorf("%w: GOFLAGS -p requires positive integer", ErrInvalidCommand)
			}
			if n, pErr := strconv.Atoi(toks[i+1]); pErr != nil || n < 1 {
				return fmt.Errorf("%w: GOFLAGS invalid -p value %q", ErrInvalidCommand, toks[i+1])
			}
			i++
		} else if strings.HasPrefix(lower, "-p=") || strings.HasPrefix(lower, "--p=") {
			if n, pErr := strconv.Atoi(tok[strings.IndexByte(tok, '=')+1:]); pErr != nil || n < 1 {
				return fmt.Errorf("%w: GOFLAGS invalid -p value %q", ErrInvalidCommand, tok)
			}
		}
	}
	return nil
}

// ReadProcHostCapacity reads CPU core count, 1m load average, and free RAM from
// procRoot (defaulting to "/proc"), degrading gracefully on non-Linux hosts.
func ReadProcHostCapacity(procRoot string) (HostCapacity, error) {
	procRoot = strings.TrimSpace(procRoot)
	if procRoot == "" {
		procRoot = "/proc"
	}
	out := HostCapacity{
		CPUCores: max(1, runtime.NumCPU()),
	}

	var errs []error
	if procRoot != "/proc" {
		if raw, err := os.ReadFile(filepath.Join(procRoot, "stat")); err == nil {
			if cores := countProcStatCores(string(raw)); cores > 0 {
				out.CPUCores = cores
			}
		}
	}
	if raw, err := os.ReadFile(filepath.Join(procRoot, "loadavg")); err == nil {
		if load1m, pErr := parseProcLoadavg(string(raw)); pErr == nil {
			out.LoadAvg1m = load1m
		} else {
			errs = append(errs, pErr)
		}
	} else {
		errs = append(errs, err)
	}
	if raw, err := os.ReadFile(filepath.Join(procRoot, "meminfo")); err == nil {
		if totalB, freeB, pErr := parseProcMeminfo(string(raw)); pErr == nil {
			out.TotalRAMBytes = totalB
			out.FreeRAMBytes = freeB
		} else {
			errs = append(errs, pErr)
		}
	} else {
		errs = append(errs, err)
	}
	return out, errors.Join(errs...)
}

func countProcStatCores(raw string) int {
	cores := 0
	for _, line := range strings.Split(raw, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		tok := fields[0]
		if len(tok) > 3 && strings.HasPrefix(tok, "cpu") {
			if _, err := strconv.Atoi(tok[3:]); err == nil {
				cores++
			}
		}
	}
	return cores
}

func parseProcLoadavg(raw string) (float64, error) {
	fields := strings.Fields(raw)
	if len(fields) == 0 {
		return 0, errors.New("empty /proc/loadavg")
	}
	v, err := strconv.ParseFloat(fields[0], 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("invalid /proc/loadavg 1m value %q", fields[0])
	}
	if v < 0 {
		return 0, nil
	}
	return v, nil
}

func parseProcMeminfo(raw string) (totalBytes, freeBytes uint64, err error) {
	var (
		hasTotal, hasAvail                    bool
		totalKiB, availKiB, freeKiB           uint64
		buffersKiB, cachedKiB, reclaimableKiB uint64
		shmemKiB                              uint64
	)
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		colon := strings.IndexByte(line, ':')
		if colon <= 0 {
			continue
		}
		key := strings.TrimSpace(line[:colon])
		fields := strings.Fields(line[colon+1:])
		if len(fields) == 0 {
			continue
		}
		val, pErr := strconv.ParseUint(fields[0], 10, 64)
		if pErr != nil {
			continue
		}
		switch key {
		case "MemTotal":
			totalKiB = val
			hasTotal = true
		case "MemAvailable":
			availKiB = val
			hasAvail = true
		case "MemFree":
			freeKiB = val
		case "Buffers":
			buffersKiB = val
		case "Cached":
			cachedKiB = val
		case "SReclaimable":
			reclaimableKiB = val
		case "Shmem":
			shmemKiB = val
		}
	}
	if !hasTotal {
		return 0, 0, errors.New("missing MemTotal in /proc/meminfo")
	}
	totalBytes = totalKiB * 1024
	if hasAvail {
		freeBytes = availKiB * 1024
	} else {
		est := freeKiB + buffersKiB + cachedKiB + reclaimableKiB
		if est > shmemKiB {
			est -= shmemKiB
		} else {
			est = freeKiB
		}
		freeBytes = est * 1024
	}
	if freeBytes > totalBytes {
		freeBytes = totalBytes
	}
	return totalBytes, freeBytes, nil
}

// ComputeWorkspaceTreeHash computes a deterministic SHA-256 over the current
// working tree state of dir (using git HEAD^{tree} + dirty/untracked file hashes
// when inside a git repo, or a deterministic file walk otherwise).
func ComputeWorkspaceTreeHash(ctx context.Context, dir string) (baseCommitSHA, treeSHA256 string, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanDir, err := validateWorkspaceDir(dir)
	if err != nil {
		return "", "", err
	}

	topRaw, topErr := gitOutNoLock(ctx, cleanDir, "rev-parse", "--show-toplevel")
	if topErr == nil && strings.TrimSpace(topRaw) != "" {
		topDir := filepath.Clean(strings.TrimSpace(topRaw))
		if isDirWithinRoot(topDir, cleanDir) {
			if driverFlags, driversOK := gitDisabledDriverFlags(ctx, topDir); driversOK {
				baseCommitSHA, _ = gitOutNoLock(ctx, topDir, "rev-parse", "--verify", "HEAD")
				baseCommitSHA = strings.TrimSpace(baseCommitSHA)
				baseTreeOID, _ := gitOutNoLock(ctx, topDir, "rev-parse", "--verify", "HEAD^{tree}")
				baseTreeOID = strings.TrimSpace(baseTreeOID)

				statusArgs := append(driverFlags, "status", "--porcelain=v1", "-z", "-uall", "--ignored=no", "--no-renames")
				statusRaw, sErr := gitRawNoLock(ctx, topDir, statusArgs...)
				if sErr == nil {
					treeSHA256, err = hashGitStatusTree(topDir, baseTreeOID, statusRaw)
					if err == nil {
						return baseCommitSHA, treeSHA256, nil
					}
				}
			}
		}
	}

	treeSHA256, err = hashDirectoryTree(cleanDir)
	return "", treeSHA256, err
}

func isDirWithinRoot(rootDir, targetDir string) bool {
	evalRoot, err := filepath.EvalSymlinks(rootDir)
	if err != nil {
		evalRoot = filepath.Clean(rootDir)
	}
	evalTarget, err := filepath.EvalSymlinks(targetDir)
	if err != nil {
		evalTarget = filepath.Clean(targetDir)
	}
	rel, err := filepath.Rel(evalRoot, evalTarget)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// gitDisabledDriverFlags disables any filter/diff external command configured in
// repository-local, included, or worktree git config. System and global configs
// are already isolated via sanitizedGitEnv; if config probing fails with any error
// other than "no matches" (exit code 1), it fails closed (ok=false) so callers
// skip git status and fall back to hashDirectoryTree.
func gitDisabledDriverFlags(ctx context.Context, topDir string) ([]string, bool) {
	raw, err := gitRawNoLock(ctx, topDir, "config", "--includes", "--name-only", "--get-regexp", `^(filter\..*\.(clean|smudge|process)|diff\..*\.(command|textconv))$`)
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 1 && len(bytes.TrimSpace(raw)) == 0 {
			return nil, true
		}
		return nil, false
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, true
	}
	var flags []string
	seenRequired := make(map[string]struct{})
	for _, line := range strings.Split(string(raw), "\n") {
		key := strings.TrimSpace(line)
		if key == "" {
			continue
		}
		flags = append(flags, "-c", key+"=")
		lowerKey := strings.ToLower(key)
		if strings.HasPrefix(lowerKey, "filter.") {
			if lastDot := strings.LastIndexByte(key, '.'); lastDot > len("filter.") {
				reqKey := key[:lastDot] + ".required"
				if _, seen := seenRequired[reqKey]; !seen {
					seenRequired[reqKey] = struct{}{}
					flags = append(flags, "-c", reqKey+"=false")
				}
			}
		}
	}
	return flags, true
}

func sanitizedGitEnv() []string {
	env := make([]string, 0, len(os.Environ())+5)
	for _, entry := range os.Environ() {
		eq := strings.IndexByte(entry, '=')
		if eq <= 0 {
			continue
		}
		upper := strings.ToUpper(entry[:eq])
		if strings.HasPrefix(upper, "GIT_") ||
			strings.HasPrefix(upper, "LD_") ||
			strings.HasPrefix(upper, "DYLD_") ||
			upper == "SSH_ASKPASS" ||
			isForbiddenEnvKey(upper) {
			continue
		}
		env = append(env, entry)
	}
	env = append(env,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_ATTR_NOSYSTEM=1",
		"GIT_TERMINAL_PROMPT=0",
		"GIT_OPTIONAL_LOCKS=0",
	)
	return env
}

func gitOutNoLock(ctx context.Context, dir string, args ...string) (string, error) {
	raw, err := gitRawNoLock(ctx, dir, args...)
	return string(raw), err
}

func gitRawNoLock(ctx context.Context, dir string, args ...string) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	gitCtx, cancel := context.WithTimeout(ctx, gitCommandTimeout)
	defer cancel()

	fullArgs := make([]string, 0, 15+len(args))
	fullArgs = append(fullArgs,
		"-C", dir,
		"-c", "core.fsmonitor=false",
		"-c", "core.untrackedCache=false",
		"-c", "core.hooksPath=/dev/null",
		"-c", "core.attributesFile=/dev/null",
		"-c", "protocol.ext.allow=never",
		"-c", "diff.external=",
		"-c", "core.pager=cat",
		"-c", "status.submoduleSummary=false",
		"--no-optional-locks",
	)
	fullArgs = append(fullArgs, args...)
	cmd := exec.CommandContext(gitCtx, "git", fullArgs...)
	cmd.Env = sanitizedGitEnv()
	return cmd.Output()
}

func hashGitStatusTree(topDir, baseTreeOID string, statusZ []byte) (string, error) {
	type dirtyEntry struct {
		status string
		path   string
	}
	tokens := bytes.Split(statusZ, []byte{0})
	var entries []dirtyEntry
	for i := 0; i < len(tokens); i++ {
		tok := tokens[i]
		if len(tok) < 4 {
			continue
		}
		xy := string(tok[:2])
		rel := string(tok[3:])
		entries = append(entries, dirtyEntry{status: xy, path: rel})
		if xy[0] == 'R' || xy[0] == 'C' || xy[1] == 'R' || xy[1] == 'C' {
			if i+1 < len(tokens) && len(tokens[i+1]) > 0 {
				i++
				entries = append(entries, dirtyEntry{status: "SRC:" + xy, path: string(tokens[i])})
			}
		}
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].path != entries[j].path {
			return entries[i].path < entries[j].path
		}
		return entries[i].status < entries[j].status
	})

	h := sha256.New()
	writeLenField(h, "git-worktree-v1")
	writeLenField(h, baseTreeOID)
	writeUint32(h, uint32(len(entries)))
	for _, ent := range entries {
		writeLenField(h, ent.status)
		writeLenField(h, filepath.ToSlash(ent.path))
		fullPath := filepath.Join(topDir, ent.path)
		writePathContentDigest(h, fullPath)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func hashDirectoryTree(root string) (string, error) {
	h := sha256.New()
	writeLenField(h, "dir-walk-v1")
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if p == root {
			return nil
		}
		name := d.Name()
		if d.IsDir() && (name == ".git" || name == "node_modules") {
			return filepath.SkipDir
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		writeLenField(h, filepath.ToSlash(rel))
		if d.IsDir() {
			writeLenField(h, "DIR")
			return nil
		}
		writePathContentDigest(h, p)
		return nil
	})
	if err != nil {
		return "", fmt.Errorf("buildbroker: walk workspace %q: %w", root, err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func writePathContentDigest(h hash.Hash, fullPath string) {
	info, err := os.Lstat(fullPath)
	if err != nil {
		writeLenField(h, "MISSING")
		return
	}
	if info.Mode()&os.ModeSymlink != 0 {
		target, rErr := os.Readlink(fullPath)
		if rErr != nil {
			writeLenField(h, "SYMLINK_ERR")
			return
		}
		writeLenField(h, "SYMLINK")
		writeLenField(h, target)
		return
	}
	if info.IsDir() {
		writeLenField(h, "DIR")
		return
	}
	writeLenField(h, fmt.Sprintf("FILE:%o:%d", info.Mode().Perm(), info.Size()))
	data, rErr := os.ReadFile(fullPath)
	if rErr != nil {
		writeLenField(h, "READ_ERR")
		return
	}
	sum := sha256.Sum256(data)
	_, _ = h.Write(sum[:])
}

// ComputePkgClosureHash computes a deterministic SHA-256 over workspace build
// manifest files and target package arguments in canonicalArgv.
func ComputePkgClosureHash(_ context.Context, workspaceDir string, canonicalArgv []string) (string, error) {
	h := sha256.New()
	writeLenField(h, "pkg-closure-v1")

	manifests := []string{"go.mod", "go.sum", "go.work", "go.work.sum", "package.json", "Cargo.toml", "Cargo.lock", "pyproject.toml", "Makefile"}
	for _, name := range manifests {
		p := filepath.Join(workspaceDir, name)
		if raw, err := os.ReadFile(p); err == nil {
			writeLenField(h, name)
			sum := sha256.Sum256(raw)
			_, _ = h.Write(sum[:])
		}
	}

	writeUint32(h, uint32(len(canonicalArgv)))
	for _, arg := range canonicalArgv {
		writeLenField(h, arg)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

type boundedTailHashWriter struct {
	mu      sync.Mutex
	maxTail int
	hasher  hash.Hash
	total   int64
	tail    []byte
}

func newBoundedTailHashWriter(maxTail int) *boundedTailHashWriter {
	if maxTail <= 0 {
		maxTail = MaxStdoutTailBytes
	}
	return &boundedTailHashWriter{
		maxTail: maxTail,
		hasher:  sha256.New(),
	}
}

func (w *boundedTailHashWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	_, _ = w.hasher.Write(p)
	w.total += int64(len(p))

	if len(p) >= w.maxTail {
		w.tail = append(w.tail[:0], p[len(p)-w.maxTail:]...)
		return len(p), nil
	}
	w.tail = append(w.tail, p...)
	if len(w.tail) > 2*w.maxTail {
		copy(w.tail, w.tail[len(w.tail)-w.maxTail:])
		w.tail = w.tail[:w.maxTail]
	}
	return len(p), nil
}

func (w *boundedTailHashWriter) finalize() (shaHex, tailStr string, totalBytes int64, truncated bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	shaHex = hex.EncodeToString(w.hasher.Sum(nil))
	totalBytes = w.total
	truncated = totalBytes > int64(w.maxTail)
	raw := w.tail
	if len(raw) > w.maxTail {
		raw = raw[len(raw)-w.maxTail:]
	}
	if truncated {
		// Trim partial leading UTF-8 continuation bytes so tail stays clean UTF-8.
		for trim := 0; trim < 3 && len(raw) > 0 && !utf8.RuneStart(raw[0]); trim++ {
			raw = raw[1:]
		}
	}
	tailStr = strings.ToValidUTF8(string(raw), "\ufffd")
	for len(tailStr) > w.maxTail {
		_, size := utf8.DecodeRuneInString(tailStr)
		if size <= 0 {
			tailStr = tailStr[1:]
		} else {
			tailStr = tailStr[size:]
		}
	}
	return shaHex, tailStr, totalBytes, truncated
}
