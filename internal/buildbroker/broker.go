package buildbroker

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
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
		goCacheDir = defaultBrokerGoCacheDir(homeDir, strings.TrimSpace(cfg.HomeDir) != "")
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
	env := append([]string(nil), norm.Env...)
	if scratch, cleanup, sErr := newRunScratch(); sErr == nil {
		// Go's work dir and t.TempDir() land here, so a killed run leaves nothing in /tmp.
		// Neither variable is in the receipt env subset, so cache keys do not change.
		env = append(env, "TMPDIR="+scratch, "GOTMPDIR="+scratch)
		defer cleanup()
	}
	out, err := b.runner(execCtx, ExecSpec{
		Dir:    norm.WorkspaceDir,
		Argv:   append([]string(nil), norm.Argv...),
		Env:    env,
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

func defaultBrokerGoCacheDir(homeDir string, explicitHome bool) string {
	return defaultBrokerGoCacheDirWith(runtime.GOOS, homeDir, explicitHome, os.Getenv, os.UserHomeDir, os.UserCacheDir)
}

func defaultBrokerGoCacheDirWith(
	goos, homeDir string,
	explicitHome bool,
	getenv func(string) string,
	userHomeDir, userCacheDir func() (string, error),
) string {
	sameAsEnvHome := !explicitHome
	if explicitHome && userHomeDir != nil {
		if envHome, err := userHomeDir(); err == nil && strings.TrimSpace(envHome) != "" {
			if absEnvHome, err := filepath.Abs(envHome); err == nil {
				sameAsEnvHome = filepath.Clean(absEnvHome) == filepath.Clean(homeDir)
			}
		}
	}
	if sameAsEnvHome {
		if getenv != nil {
			if v := strings.TrimSpace(getenv("GOCACHE")); v != "" && v != "off" {
				if clean, err := validateGoCachePath(homeDir, v); err == nil {
					return clean
				}
			}
			if v := strings.TrimSpace(getenv("XDG_CACHE_HOME")); v != "" {
				if clean, err := validateGoCachePath(homeDir, filepath.Join(v, "go-build")); err == nil {
					return clean
				}
			}
		}
		if userCacheDir != nil {
			if uc, err := userCacheDir(); err == nil && strings.TrimSpace(uc) != "" {
				if clean, err := validateGoCachePath(homeDir, filepath.Join(uc, "go-build")); err == nil {
					return clean
				}
			}
		}
	}
	if goos == "darwin" {
		return filepath.Join(homeDir, "Library", "Caches", "go-build")
	}
	return filepath.Join(homeDir, ".cache", "go-build")
}
