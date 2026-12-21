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
	"sync/atomic"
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
	// Executed reports that a managed direct-OS backend (which does not invoke
	// BuildBroker's CommandRunner) physically started the workload, even when
	// returning a non-nil terminal error, so BrokerStats.Executions matches
	// actual physical starts.
	Executed bool
	// EffectiveEnvSubset optionally overrides the environment subset hashed into
	// the signed ExecutionReceipt.CacheKey and ReceiptCache entry key when a
	// managed backend enforces a stricter sanitized execution environment (such
	// as a Linux --clearenv sandbox) than the pre-flight normalized EnvSubset.
	EffectiveEnvSubset map[string]string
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

	// ManagedAuthorize optionally authenticates caller authority and scope BEFORE
	// ReceiptCache lookup or single-flight coalescing. Pure stdlib callback.
	ManagedAuthorize ManagedAuthorizeFunc

	// ManagedEnvSubset optionally validates caller environment overrides and
	// binds the effective sanitized sandbox environment into ReceiptCache and
	// single-flight keys BEFORE cache lookup. Pure stdlib callback.
	ManagedEnvSubset ManagedEnvSubsetFunc

	// ManagedLaunch optionally routes single-flight leader cache-miss execution
	// through external resource admission (skipping internal hostSemaphore to
	// avoid double gating). Pure stdlib callback.
	ManagedLaunch ManagedLaunchFunc

	// RequireManagedLaunch fails closed in NewBroker if ManagedLaunch is nil,
	// ensuring managed callers cannot silently fall back to legacy hostSemaphore.
	RequireManagedLaunch bool

	// RequireManagedAuth fails closed in NewBroker if ManagedAuthorize is nil.
	RequireManagedAuth bool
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
	// CallerMeta carries optional opaque caller metadata (e.g. swarm_id,
	// task_id, lease_id, local_run_id, profile_id) forwarded to ManagedAuthorize
	// and ManagedLaunch without introducing internal package dependencies.
	CallerMeta map[string]string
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
	key              string
	done             chan struct{}
	cancel           context.CancelFunc
	refs             int
	totalCallers     int
	managed          bool
	sponsorCancelled bool
	publishing       bool
	finished         bool

	receipt       ExecutionReceipt
	finalCacheKey string
	capacity      HostCapacity
	effectiveCap  int
	cacheHit      bool
	err           error
}

type hostSemaphore struct {
	mu       sync.Mutex
	inFlight int
	peak     int
	paused   bool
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
		if s.paused {
			s.mu.Unlock()
			return ErrLegacyGatePaused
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

func (s *hostSemaphore) pause() {
	s.mu.Lock()
	if !s.paused {
		s.paused = true
		close(s.notifyCh)
		s.notifyCh = make(chan struct{})
	}
	s.mu.Unlock()
}

func (s *hostSemaphore) resume() {
	s.mu.Lock()
	if s.paused {
		s.paused = false
		close(s.notifyCh)
		s.notifyCh = make(chan struct{})
	}
	s.mu.Unlock()
}

func (s *hostSemaphore) waitDrained(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		s.mu.Lock()
		if s.inFlight == 0 {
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
	if cfg.RequireManagedLaunch && cfg.ManagedLaunch == nil {
		return nil, ErrManagedLaunchRequired
	}
	if cfg.RequireManagedAuth && cfg.ManagedAuthorize == nil {
		return nil, ErrManagedAuthRequired
	}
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

// PauseLegacyStarts pauses new legacy hostSemaphore admissions fail-closed
// (ErrLegacyGatePaused) during cutover to external pool admission.
func (b *Broker) PauseLegacyStarts() {
	if b == nil {
		return
	}
	b.sem.pause()
}

// WaitLegacyDrained blocks until all in-flight legacy hostSemaphore executions
// complete or ctx expires.
func (b *Broker) WaitLegacyDrained(ctx context.Context) error {
	if b == nil {
		return nil
	}
	return b.sem.waitDrained(ctx)
}

// ResumeLegacyStarts re-enables legacy hostSemaphore admission after a proven
// clean rollback of external pool admission.
func (b *Broker) ResumeLegacyStarts() {
	if b == nil {
		return
	}
	b.sem.resume()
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

	callerMeta := cloneStringMap(req.CallerMeta)
	callerEnv := cloneStringMap(req.Env)
	effectiveEnvSubset := cloneStringMap(norm.EnvSubset)
	var authScopeKey string
	if b.cfg.ManagedAuthorize != nil {
		var authErr error
		authScopeKey, authErr = b.cfg.ManagedAuthorize(ctx, ManagedAuthorizeRequest{
			RunnerID:     b.runnerID,
			WorkspaceDir: norm.WorkspaceDir,
			WorkspaceKey: wsKey,
			Argv:         append([]string(nil), norm.Argv...),
			EnvSubset:    cloneStringMap(effectiveEnvSubset),
			CallerEnv:    cloneStringMap(callerEnv),
			CallerMeta:   cloneStringMap(callerMeta),
		})
		if authErr != nil {
			b.recordRejected()
			return RunResult{}, authErr
		}
	}

	if b.cfg.ManagedEnvSubset != nil {
		overrideSubset, envErr := b.cfg.ManagedEnvSubset(ctx, ManagedAuthorizeRequest{
			RunnerID:     b.runnerID,
			WorkspaceDir: norm.WorkspaceDir,
			WorkspaceKey: wsKey,
			Argv:         append([]string(nil), norm.Argv...),
			EnvSubset:    cloneStringMap(effectiveEnvSubset),
			CallerEnv:    cloneStringMap(callerEnv),
			CallerMeta:   cloneStringMap(callerMeta),
		})
		if envErr != nil {
			b.recordRejected()
			return RunResult{}, envErr
		}
		if overrideSubset != nil {
			effectiveEnvSubset = cloneStringMap(overrideSubset)
		}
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

	cacheKey := ComputeScopedCacheKey(
		ComputeCacheKey(treeSHA256, pkgClosureHash, norm.Argv, effectiveEnvSubset),
		authScopeKey,
	)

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

	managedMode := b.cfg.ManagedLaunch != nil
	var (
		fl       *execFlight
		isLeader bool
	)
	for {
		b.flightsMu.Lock()
		if b.closed {
			b.flightsMu.Unlock()
			return RunResult{}, ErrBrokerClosed
		}
		existing, exists := b.flights[cacheKey]
		if exists && managedMode && existing.sponsorCancelled {
			// A prior sponsor cancelled this managed flight and it is still
			// draining/settling its pool hold. Serialize behind drain completion
			// so same-key retries never overlap an unsettled execution.
			drainDone := existing.done
			b.flightsMu.Unlock()
			select {
			case <-drainDone:
				continue
			case <-ctx.Done():
				return RunResult{}, ctx.Err()
			}
		}
		if !exists {
			isLeader = true
			flightCtx, cancelFlight := context.WithCancel(b.baseCtx)
			fl = &execFlight{
				key:          cacheKey,
				done:         make(chan struct{}),
				cancel:       cancelFlight,
				refs:         1,
				totalCallers: 1,
				managed:      managedMode,
			}
			b.flights[cacheKey] = fl
			b.flightsMu.Unlock()

			go b.runFlight(flightCtx, fl, norm, effectiveEnvSubset, callerEnv, wsKey, baseCommitSHA, treeSHA256, pkgClosureHash, cacheKey, authScopeKey, req.Timeout, req.BypassCache, callerMeta)
			break
		}
		isLeader = false
		fl = existing
		fl.refs++
		fl.totalCallers++
		b.flightsMu.Unlock()
		b.statsMu.Lock()
		b.coalescedHits++
		b.statsMu.Unlock()
		break
	}

	select {
	case <-fl.done:
		b.flightsMu.Lock()
		sharedCount := fl.totalCallers
		b.flightsMu.Unlock()
		if fl.err != nil {
			return RunResult{}, fl.err
		}
		finalKey := fl.finalCacheKey
		if finalKey == "" {
			finalKey = cacheKey
		}
		return RunResult{
			Receipt:      fl.receipt.Clone(),
			CacheKey:     finalKey,
			CacheHit:     fl.cacheHit,
			Coalesced:    !isLeader,
			Shared:       sharedCount > 1,
			SharedCount:  sharedCount,
			Capacity:     fl.capacity,
			EffectiveCap: fl.effectiveCap,
		}, nil
	case <-ctx.Done():
		if managedMode {
			if isLeader {
				b.cancelManagedSponsor(fl)
				// Wait for managed cleanup (SealAndDrain + CloseHold) to finish
				// before returning so callers never observe leaked holds or race
				// rollback/retry against an active draining scope.
				<-fl.done
				if !isPureCancelErr(fl.err) {
					return RunResult{}, errors.Join(ctx.Err(), fl.err)
				}
				return RunResult{}, ctx.Err()
			}
			b.detachManagedFollower(fl)
		} else {
			b.releaseFlightRef(fl)
		}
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

func (b *Broker) cancelManagedSponsor(fl *execFlight) {
	b.flightsMu.Lock()
	if fl.refs > 0 {
		fl.refs--
	}
	if fl.finished || fl.publishing {
		b.flightsMu.Unlock()
		return
	}
	fl.sponsorCancelled = true
	// Retain fl in b.flights[fl.key] until runFlight finishes cleanup and closes
	// fl.done so concurrent same-key callers serialize behind drain completion.
	b.flightsMu.Unlock()
	if fl.cancel != nil {
		fl.cancel()
	}
}

func isPureCancelErr(err error) bool {
	if err == nil {
		return true
	}
	if err == context.Canceled || err == context.DeadlineExceeded || err == ErrSponsorCancelled {
		return true
	}
	if u, ok := err.(interface{ Unwrap() []error }); ok {
		parts := u.Unwrap()
		if len(parts) == 0 {
			return true
		}
		for _, p := range parts {
			if !isPureCancelErr(p) {
				return false
			}
		}
		return true
	}
	if u, ok := err.(interface{ Unwrap() error }); ok {
		if inner := u.Unwrap(); inner != nil {
			return isPureCancelErr(inner)
		}
	}
	return false
}

func (b *Broker) detachManagedFollower(fl *execFlight) {
	b.flightsMu.Lock()
	if fl.refs > 0 {
		fl.refs--
	}
	b.flightsMu.Unlock()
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
	effectiveEnvSubset, callerEnv map[string]string,
	wsKey, baseCommitSHA, treeSHA256, pkgClosureHash, cacheKey, authScopeKey string,
	reqTimeout time.Duration,
	bypassCache bool,
	callerMeta map[string]string,
) {
	defer fl.cancel()

	var (
		receipt       ExecutionReceipt
		finalCacheKey = cacheKey
		capInfo       HostCapacity
		effCap        int
		cacheHit      bool
		runErr        error
	)

	defer func() {
		b.flightsMu.Lock()
		if fl.managed && fl.sponsorCancelled && !fl.publishing {
			receipt = ExecutionReceipt{}
			cacheHit = false
			if isPureCancelErr(runErr) {
				runErr = ErrSponsorCancelled
			} else if !errors.Is(runErr, ErrSponsorCancelled) {
				runErr = errors.Join(ErrSponsorCancelled, runErr)
			}
		}
		fl.receipt = receipt
		fl.finalCacheKey = finalCacheKey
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

	// Re-check cache before acquiring semaphore or calling ManagedLaunch in case
	// a concurrent earlier flight populated it right before this flight entered.
	if !bypassCache && b.cache != nil {
		if cached, hit, gErr := b.cache.Get(flightCtx, cacheKey); gErr == nil && hit {
			b.statsMu.Lock()
			b.cacheHits++
			b.statsMu.Unlock()
			capInfo = b.HostCapacity(flightCtx)
			effCap = b.effectiveCapFor(capInfo)
			receipt = cached
			cacheHit = true
			return
		}
	}

	timeout := b.EffectiveTimeout(reqTimeout)
	if norm.GoCacheDir != "" {
		_ = os.MkdirAll(norm.GoCacheDir, 0o755)
	}

	writer := newBoundedTailHashWriter(MaxStdoutTailBytes)
	env := append([]string(nil), norm.Env...)
	if scratch, cleanup, sErr := newRunScratch(); sErr == nil {
		// Go's work dir and t.TempDir() land here, so a killed run leaves nothing in /tmp.
		// Neither variable is in the receipt env subset, so cache keys do not change.
		env = append(env, "TMPDIR="+scratch, "GOTMPDIR="+scratch)
		defer cleanup()
	}

	spec := ExecSpec{
		Dir:    norm.WorkspaceDir,
		Argv:   append([]string(nil), norm.Argv...),
		Env:    env,
		Stdout: writer,
	}

	var (
		out ExecOutput
		err error
	)
	if b.cfg.ManagedLaunch != nil {
		// Managed mode: skip internal hostSemaphore completely (zero double gating
		// or lock-order inversion) and route single-flight leader execution strictly
		// through ManagedLaunch with zero fallback on error.
		capInfo = b.HostCapacity(flightCtx)
		effCap = b.effectiveCapFor(capInfo)

		execCtx, cancelTimeout := context.WithTimeout(flightCtx, timeout)
		defer cancelTimeout()

		var runnerCalled atomic.Bool
		trackedRun := func(rCtx context.Context, rSpec ExecSpec) (ExecOutput, error) {
			if !runnerCalled.CompareAndSwap(false, true) {
				return ExecOutput{}, errors.New("buildbroker: duplicate command execution within single managed launch rejected")
			}
			b.statsMu.Lock()
			b.executions++
			b.statsMu.Unlock()
			return b.runner(rCtx, rSpec)
		}

		out, err = b.cfg.ManagedLaunch(execCtx, ManagedLaunchRequest{
			RunnerID:       b.runnerID,
			WorkspaceDir:   norm.WorkspaceDir,
			WorkspaceKey:   wsKey,
			BaseCommitSHA:  baseCommitSHA,
			TreeSHA256:     treeSHA256,
			PkgClosureHash: pkgClosureHash,
			CacheKey:       cacheKey,
			AuthScopeKey:   authScopeKey,
			Argv:           append([]string(nil), norm.Argv...),
			EnvSubset:      cloneStringMap(effectiveEnvSubset),
			CallerEnv:      cloneStringMap(callerEnv),
			Timeout:        timeout,
			BypassCache:    bypassCache,
			Spec:           spec,
			CallerMeta:     cloneStringMap(callerMeta),
		}, trackedRun)
		// If a managed OS backend (e.g. Linux systemd+bwrap) executed directly
		// without invoking trackedRun, account for the 1 physical execution even
		// if a post-start error (such as cancellation or quarantine) occurred.
		if !runnerCalled.Load() && (err == nil || out.Executed) {
			b.statsMu.Lock()
			b.executions++
			b.statsMu.Unlock()
		}
		if err != nil {
			runErr = err
			return
		}
		if out.EffectiveEnvSubset != nil {
			finalCacheKey = ComputeScopedCacheKey(
				ComputeCacheKey(treeSHA256, pkgClosureHash, norm.Argv, out.EffectiveEnvSubset),
				authScopeKey,
			)
		}
	} else {
		if b.cfg.RequireManagedLaunch {
			runErr = ErrManagedLaunchRequired
			return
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

		execCtx, cancelTimeout := context.WithTimeout(flightCtx, timeout)
		defer cancelTimeout()

		b.statsMu.Lock()
		b.executions++
		b.statsMu.Unlock()

		out, err = b.runner(execCtx, spec)
		if err != nil {
			runErr = err
			return
		}
	}

	if flightCtx.Err() != nil {
		runErr = flightCtx.Err()
		return
	}

	unsigned := ExecutionReceipt{
		Domain:          ExecutionReceiptDomain,
		RunnerID:        b.runnerID,
		WorkspaceKey:    wsKey,
		BaseCommitSHA:   baseCommitSHA,
		TreeSHA256:      treeSHA256,
		PkgClosureHash:  pkgClosureHash,
		CacheKey:        finalCacheKey,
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

	// Visibility boundary for managed flights: atomically verify sponsor was NOT
	// cancelled or revoked before committing receipt publication & cache store.
	if fl.managed {
		b.flightsMu.Lock()
		if fl.sponsorCancelled {
			b.flightsMu.Unlock()
			runErr = ErrSponsorCancelled
			return
		}
		fl.publishing = true
		b.flightsMu.Unlock()
	}

	receipt = signed
	if b.cache != nil && (signed.ExitCode == 0 || b.cfg.CacheNonZeroExit) {
		_ = b.cache.Put(context.Background(), finalCacheKey, signed)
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
