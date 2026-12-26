// Package brokeradapter bridges internal/buildbroker's zero-internal-dependency
// managed launch seam (ManagedAuthorizeFunc + ManagedLaunchFunc) onto approved
// Package I resource admission (internal/turnloop/admission Coordinator and
// RunnerClient) with strict fail-closed enforcement and zero double gating.
//
// Invariant at the visibility boundaries:
//   1. Authorization runs BEFORE ReceiptCache lookup or single-flight coalescing;
//      cache hits incur zero pool reservations.
//   2. Single-flight leader cache misses submit at most one ExecutionRequest,
//      acquire at most one ComputeGrant, and invoke BuildBroker's CommandRunner
//      at most once inside Supervisor.RunManaged (never acquiring BuildBroker's
//      legacy hostSemaphore and never falling back to unmanaged execution).
//   3. Cancellation, sponsor revocation, admission denial, or cleanup failure
//      (quarantine / unsettled close) fails closed: no stale receipt is signed or
//      cached, and unstarted or interrupted grants are sealed, drained, and closed.
package brokeradapter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/admission"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

var (
	// ErrInvalidConfig indicates missing or invalid brokeradapter configuration.
	ErrInvalidConfig = errors.New("brokeradapter: invalid configuration")

	// ErrAuthFailed wraps caller authorization/scope validation failures.
	ErrAuthFailed = fmt.Errorf("%w: buildbroker caller authorization failed", contract.ErrAuthorityDenied)

	// ErrAdmissionDenied wraps pool owner submission or grant denial failures.
	ErrAdmissionDenied = fmt.Errorf("%w: buildbroker admission denied", contract.ErrAuthorityDenied)
)

// ExecutionStrategy controls how ManagedLaunch executes the command inside
// Supervisor.RunManaged.
type ExecutionStrategy string

const (
	// StrategyAuto routes EnforcementCgroupV2SystemdBwrap through
	// supervisor.CommandPayload (strict Linux systemd+bwrap confinement via
	// internal/leaseworker) and routes EnforcementTestDouble /
	// EnforcementProcessGroupBounded through BuildBroker's CommandRunner inside
	// Supervisor.RunManaged.
	StrategyAuto ExecutionStrategy = "auto"

	// StrategyBrokerRunner invokes BuildBroker's CommandRunner (defaultCommandRunner
	// or custom Runner) inside Supervisor.RunManaged. Rejected fail-closed by
	// strict production LinuxSystemdBackend unless AllowCustomRun is enabled.
	StrategyBrokerRunner ExecutionStrategy = "broker_runner"

	// StrategyLinuxSystemdCommand always converts the validated command into a
	// supervisor.CommandPayload executed via LinuxSystemdBackend / leaseworker.
	StrategyLinuxSystemdCommand ExecutionStrategy = "linux_systemd_command"
)

// AuthResolution maps a BuildBroker request to a validated CallerAuthority,
// operator-reviewed ResourceProfile, and permitted workspace scope.
type AuthResolution struct {
	Authority           contract.CallerAuthority
	Profile             contract.ResourceProfile
	PermittedScope      string
	InvocationID        string
	Attempt             uint64
	PriorityBand        contract.PriorityBand
	DependencyUnlocking bool
	StartWindow         time.Duration
	WriteDirs           []string
}

// AuthResolver authenticates and resolves caller authority and profile bounds
// from pure-stdlib BuildBroker request metadata.
type AuthResolver func(ctx context.Context, req buildbroker.ManagedAuthorizeRequest) (AuthResolution, error)

// Config configures an Adapter bridging BuildBroker to approved i_admit.
type Config struct {
	// Clock supplies UTC wall time, BootID, and suspend-inclusive BootElapsed.
	// Required; constructors fail closed when Clock is nil.
	Clock contract.Clock

	// AuthResolver authenticates every BuildBroker request before cache lookup,
	// single-flight coalescing, and admission. Required (fail closed if nil).
	AuthResolver AuthResolver

	// Strategy selects how commands execute inside Supervisor.RunManaged.
	// Defaults to StrategyAuto.
	Strategy ExecutionStrategy

	// EnforcementMode optionally declares the pool's enforcement mode up front
	// (for example, contract.EnforcementCgroupV2SystemdBwrap on Linux production
	// pools) so EnvSubsetFunc rejects unsupported caller env overrides and binds
	// the sanitized --clearenv sandbox environment into cache keys before the
	// first cache lookup or pool admission. When omitted under StrategyAuto, the
	// adapter also learns and enforces the mode from ComputeGrant.EnforcementMode.
	EnforcementMode contract.EnforcementMode

	// DrainTimeout bounds fail-closed pre-start cleanup settlement. Defaults to
	// admission.DefaultDrainTimeout.
	DrainTimeout time.Duration

	// OnBeforeRunManaged is an optional instrumentation/test hook called right
	// after AwaitGrant returns a ComputeGrant and BEFORE Supervisor.RunManaged
	// starts, enabling interruption tests on both sides of grant visibility.
	OnBeforeRunManaged func(ctx context.Context, grant contract.ComputeGrant) error

	// OnAfterRunManaged is an optional instrumentation/test hook called right
	// after Supervisor.RunManaged completes and BEFORE ManagedLaunch returns.
	OnAfterRunManaged func(ctx context.Context, grant contract.ComputeGrant, managed supervisor.ManagedRunResult) error
}

// Stats summarizes adapter authorization, admission, execution, and cleanup counters.
type Stats struct {
	AuthorizedCalls    int64 `json:"authorized_calls"`
	AuthDeniedCalls    int64 `json:"auth_denied_calls"`
	LaunchAttempts     int64 `json:"launch_attempts"`
	GrantsIssued       int64 `json:"grants_issued"`
	AdmissionDenials   int64 `json:"admission_denials"`
	CommandsExecuted   int64 `json:"commands_executed"`
	TerminalFailures   int64 `json:"terminal_failures"`
	SponsorRevocations int64 `json:"sponsor_revocations"`
	CleanupSettlements int64 `json:"cleanup_settlements"`
}

type activeFlight struct {
	canonKey string
	key      contract.ExecutionKey
	auth     contract.CallerAuthority
	cancel   context.CancelFunc

	mu      sync.Mutex
	revoked bool
	grant   *contract.ComputeGrant
}

func (f *activeFlight) markRevoked() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.revoked {
		return false
	}
	f.revoked = true
	return true
}

func (f *activeFlight) isRevoked() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.revoked
}

func (f *activeFlight) setGrant(g contract.ComputeGrant) {
	f.mu.Lock()
	gCopy := g
	f.grant = &gCopy
	f.mu.Unlock()
}

// Adapter wires real buildbroker.Broker onto approved i_admit Coordinator or
// RunnerClient via pure-stdlib callbacks (zero internal deps in buildbroker).
type Adapter struct {
	owner        contract.PoolOwner
	sup          *supervisor.Supervisor
	clock        contract.Clock
	authResolver AuthResolver
	strategy     ExecutionStrategy
	drainTimeout time.Duration
	cancelFn     func(ctx context.Context, auth contract.CallerAuthority, key contract.ExecutionKey, reason contract.ReasonCode) (contract.CancelReceipt, error)
	onBeforeRun  func(ctx context.Context, grant contract.ComputeGrant) error
	onAfterRun   func(ctx context.Context, grant contract.ComputeGrant, managed supervisor.ManagedRunResult) error

	mu              sync.Mutex
	enforcementMode contract.EnforcementMode
	attempts        map[string]uint64        // cacheKey -> monotonic attempt counter
	active          map[string]*activeFlight // canonKey -> active managed flight
	authorized  atomic.Int64
	authDenied  atomic.Int64
	launches    atomic.Int64
	grants      atomic.Int64
	denials     atomic.Int64
	executed    atomic.Int64
	failures    atomic.Int64
	revocations atomic.Int64
	cleanups    atomic.Int64
}

// NewCoordinatorAdapter binds a BuildBroker adapter directly to an in-process
// approved i_admit *admission.Coordinator.
func NewCoordinatorAdapter(coord *admission.Coordinator, cfg Config) (*Adapter, error) {
	if coord == nil {
		return nil, fmt.Errorf("%w: non-nil admission.Coordinator is required", ErrInvalidConfig)
	}
	if coord.Supervisor() == nil {
		return nil, fmt.Errorf("%w: coordinator has nil Supervisor", ErrInvalidConfig)
	}
	return newAdapter(
		coord,
		coord.Supervisor(),
		coord.CancelExecution,
		cfg,
	)
}

// NewRunnerClientAdapter binds a BuildBroker adapter to an independent
// multi-runner *admission.RunnerClient communicating over a private UDS socket.
func NewRunnerClientAdapter(client *admission.RunnerClient, sup *supervisor.Supervisor, cfg Config) (*Adapter, error) {
	if client == nil {
		return nil, fmt.Errorf("%w: non-nil admission.RunnerClient is required", ErrInvalidConfig)
	}
	if sup == nil {
		return nil, fmt.Errorf("%w: non-nil supervisor.Supervisor is required", ErrInvalidConfig)
	}
	return newAdapter(
		client.Owner(),
		sup,
		client.CancelExecution,
		cfg,
	)
}

func newAdapter(
	owner contract.PoolOwner,
	sup *supervisor.Supervisor,
	cancelFn func(context.Context, contract.CallerAuthority, contract.ExecutionKey, contract.ReasonCode) (contract.CancelReceipt, error),
	cfg Config,
) (*Adapter, error) {
	if owner == nil {
		return nil, fmt.Errorf("%w: non-nil PoolOwner is required", ErrInvalidConfig)
	}
	if sup == nil {
		return nil, fmt.Errorf("%w: non-nil Supervisor is required", ErrInvalidConfig)
	}
	if cfg.Clock == nil {
		return nil, fmt.Errorf("%w: non-nil contract.Clock is required", ErrInvalidConfig)
	}
	if cfg.AuthResolver == nil {
		return nil, fmt.Errorf("%w: non-nil AuthResolver is required", ErrInvalidConfig)
	}
	strategy := cfg.Strategy
	if strategy == "" {
		strategy = StrategyAuto
	}
	switch strategy {
	case StrategyAuto, StrategyBrokerRunner, StrategyLinuxSystemdCommand:
	default:
		return nil, fmt.Errorf("%w: unsupported ExecutionStrategy %q", ErrInvalidConfig, strategy)
	}
	if cfg.EnforcementMode != "" && !cfg.EnforcementMode.Valid() {
		return nil, fmt.Errorf("%w: unsupported EnforcementMode %q", ErrInvalidConfig, cfg.EnforcementMode)
	}
	drainTimeout := cfg.DrainTimeout
	if drainTimeout <= 0 {
		drainTimeout = admission.DefaultDrainTimeout
	}
	if cancelFn == nil {
		cancelFn = owner.Cancel
	}
	return &Adapter{
		owner:           owner,
		sup:             sup,
		clock:           cfg.Clock,
		authResolver:    cfg.AuthResolver,
		strategy:        strategy,
		enforcementMode: cfg.EnforcementMode,
		drainTimeout:    drainTimeout,
		cancelFn:        cancelFn,
		onBeforeRun:     cfg.OnBeforeRunManaged,
		onAfterRun:      cfg.OnAfterRunManaged,
		attempts:        make(map[string]uint64),
		active:          make(map[string]*activeFlight),
	}, nil
}

// ConfigureBroker wires strict fail-closed managed authorization, sanitized
// environment cache binding, and managed launch seams onto cfg (zero internal
// deps inside internal/buildbroker).
func (a *Adapter) ConfigureBroker(cfg *buildbroker.Config) error {
	if a == nil {
		return fmt.Errorf("%w: nil Adapter", ErrInvalidConfig)
	}
	if cfg == nil {
		return fmt.Errorf("%w: nil buildbroker.Config", ErrInvalidConfig)
	}
	cfg.ManagedAuthorize = a.AuthorizeFunc()
	cfg.ManagedEnvSubset = a.EnvSubsetFunc()
	cfg.ManagedLaunch = a.LaunchFunc()
	cfg.RequireManagedLaunch = true
	cfg.RequireManagedAuth = true
	return nil
}

// NewManagedBroker applies strict fail-closed managed wiring onto baseCfg and
// constructs a *buildbroker.Broker ready for dag-runner / nex_verify_run use.
func NewManagedBroker(adapter *Adapter, baseCfg buildbroker.Config) (*buildbroker.Broker, error) {
	if err := adapter.ConfigureBroker(&baseCfg); err != nil {
		return nil, err
	}
	return buildbroker.NewBroker(baseCfg)
}

// Stats returns live adapter counters.
func (a *Adapter) Stats() Stats {
	if a == nil {
		return Stats{}
	}
	return Stats{
		AuthorizedCalls:    a.authorized.Load(),
		AuthDeniedCalls:    a.authDenied.Load(),
		LaunchAttempts:     a.launches.Load(),
		GrantsIssued:       a.grants.Load(),
		AdmissionDenials:   a.denials.Load(),
		CommandsExecuted:   a.executed.Load(),
		TerminalFailures:   a.failures.Load(),
		SponsorRevocations: a.revocations.Load(),
		CleanupSettlements: a.cleanups.Load(),
	}
}

// HostCapacityProvider returns a pure-stdlib buildbroker.HostCapacityProvider
// reflecting read-only pool capacity from PoolOwner.Status (for RunResult
// telemetry; gating is performed strictly by PoolOwner, never hostSemaphore).
func (a *Adapter) HostCapacityProvider(fallback buildbroker.HostCapacityProvider) buildbroker.HostCapacityProvider {
	return func(ctx context.Context) (buildbroker.HostCapacity, error) {
		if a != nil && a.owner != nil {
			if st, err := a.owner.Status(ctx); err == nil {
				cores := int(st.Capacity.Envelope.CPUMilli / 1000)
				if st.Capacity.Envelope.CPUMilli > 0 && cores < 1 {
					cores = 1
				} else if cores < 1 {
					cores = max(1, runtime.NumCPU())
				}
				freeRAM := uint64(max(int64(0), st.Capacity.Free.MemoryMiB)) * 1024 * 1024
				totalRAM := uint64(max(int64(0), st.Capacity.Envelope.MemoryMiB)) * 1024 * 1024
				return buildbroker.HostCapacity{
					CPUCores:      cores,
					FreeRAMBytes:  freeRAM,
					TotalRAMBytes: totalRAM,
				}, nil
			}
		}
		if fallback != nil {
			return fallback(ctx)
		}
		return buildbroker.HostCapacity{}, errors.New("brokeradapter: host capacity unavailable")
	}
}

// LinuxSandboxEnvSubset returns the exact fixed environment subset enforced by
// internal/leaseworker's Linux bwrap --clearenv sandbox for CPU-only commands
// (PATH=/usr/bin:/bin, HOME=/tmp, TMPDIR=/tmp, LANG=C).
func LinuxSandboxEnvSubset() map[string]string {
	return map[string]string{
		"HOME":   "/tmp",
		"LANG":   "C",
		"PATH":   "/usr/bin:/bin",
		"TMPDIR": "/tmp",
	}
}

func (a *Adapter) usesLinuxSandboxEnv() bool {
	if a == nil {
		return false
	}
	if a.strategy == StrategyLinuxSystemdCommand {
		return true
	}
	if a.strategy != StrategyAuto {
		return false
	}
	a.mu.Lock()
	mode := a.enforcementMode
	a.mu.Unlock()
	return mode == contract.EnforcementCgroupV2SystemdBwrap
}

func (a *Adapter) noteEnforcementMode(mode contract.EnforcementMode) {
	if a == nil || !mode.Valid() {
		return
	}
	a.mu.Lock()
	if a.enforcementMode == "" {
		a.enforcementMode = mode
	}
	a.mu.Unlock()
}

// EnvSubsetFunc returns the pure-stdlib buildbroker.ManagedEnvSubsetFunc invoked
// BEFORE ComputeCacheKey and ReceiptCache lookup. When Linux systemd+bwrap
// --clearenv confinement applies, it rejects unsupported caller env overrides
// fail-closed and binds cache identity strictly to the effective sandbox env.
func (a *Adapter) EnvSubsetFunc() buildbroker.ManagedEnvSubsetFunc {
	return func(_ context.Context, req buildbroker.ManagedAuthorizeRequest) (map[string]string, error) {
		if !a.usesLinuxSandboxEnv() {
			return nil, nil
		}
		resolved, err := resolveLinuxSandboxEnv(req.WorkspaceDir, req.CallerEnv)
		if err != nil {
			return nil, err
		}
		return resolved.effectiveSubset, nil
	}
}

// AuthorizeFunc returns the pure-stdlib buildbroker.ManagedAuthorizeFunc invoked
// BEFORE ReceiptCache lookup and single-flight coalescing.
func (a *Adapter) AuthorizeFunc() buildbroker.ManagedAuthorizeFunc {
	return func(ctx context.Context, req buildbroker.ManagedAuthorizeRequest) (string, error) {
		_, scopeKey, err := a.resolveAndValidateAuth(ctx, req)
		if err != nil {
			a.authDenied.Add(1)
			return "", err
		}
		a.authorized.Add(1)
		return scopeKey, nil
	}
}

// LaunchFunc returns the pure-stdlib buildbroker.ManagedLaunchFunc invoked ONLY
// on a single-flight leader cache miss.
func (a *Adapter) LaunchFunc() buildbroker.ManagedLaunchFunc {
	return func(ctx context.Context, req buildbroker.ManagedLaunchRequest, run buildbroker.CommandRunner) (buildbroker.ExecOutput, error) {
		a.launches.Add(1)
		if ctx == nil {
			ctx = context.Background()
		}
		if err := ctx.Err(); err != nil {
			return buildbroker.ExecOutput{}, err
		}

		// Re-authenticate & validate authority/expiry right at launch boundary.
		res, scopeKey, err := a.resolveAndValidateAuth(ctx, buildbroker.ManagedAuthorizeRequest{
			RunnerID:     req.RunnerID,
			WorkspaceDir: req.WorkspaceDir,
			WorkspaceKey: req.WorkspaceKey,
			Argv:         req.Argv,
			EnvSubset:    req.EnvSubset,
			CallerEnv:    req.CallerEnv,
			CallerMeta:   req.CallerMeta,
		})
		if err != nil {
			a.authDenied.Add(1)
			return buildbroker.ExecOutput{}, err
		}
		if req.AuthScopeKey != "" && scopeKey != req.AuthScopeKey {
			a.authDenied.Add(1)
			return buildbroker.ExecOutput{}, fmt.Errorf("%w: authorization scope changed between authorize and launch", ErrAuthFailed)
		}

		execKey, err := a.buildExecutionKey(req.CacheKey, res)
		if err != nil {
			a.authDenied.Add(1)
			return buildbroker.ExecOutput{}, err
		}
		canonKey, err := execKey.CanonicalKey()
		if err != nil {
			a.authDenied.Add(1)
			return buildbroker.ExecOutput{}, err
		}

		recipeDigest, err := supervisor.DigestRecipe(struct {
			Argv      []string          `json:"argv"`
			EnvSubset map[string]string `json:"env_subset,omitempty"`
			ProfileID string            `json:"profile_id"`
		}{
			Argv:      req.Argv,
			EnvSubset: req.EnvSubset,
			ProfileID: res.Profile.ProfileID,
		})
		if err != nil {
			return buildbroker.ExecOutput{}, err
		}
		inputDigest := supervisor.DigestDomainString(
			"nectere/buildbroker-input/v1",
			req.TreeSHA256+"\x00"+req.PkgClosureHash,
		)

		execReq, err := supervisor.NewExecutionRequest(supervisor.ExecutionRequestParams{
			Key:                 execKey,
			Profile:             res.Profile,
			RecipeDigest:        recipeDigest,
			InputSnapshotDigest: inputDigest,
			PermittedScope:      res.PermittedScope,
			PriorityBand:        res.PriorityBand,
			DependencyUnlocking: res.DependencyUnlocking,
			CacheEligible:       !req.BypassCache,
			SingleFlightKey:     req.CacheKey,
			StartWindow:         res.StartWindow,
			Clock:               a.clock,
		})
		if err != nil {
			a.denials.Add(1)
			return buildbroker.ExecOutput{}, err
		}

		flightCtx, cancelFlight := context.WithCancel(ctx)
		defer cancelFlight()

		af := &activeFlight{
			canonKey: canonKey,
			key:      execKey,
			auth:     res.Authority,
			cancel:   cancelFlight,
		}
		a.registerFlight(af)
		defer a.unregisterFlight(canonKey, af)

		// Step 1: Submit to PoolOwner (Coordinator or RunnerClient).
		sub, err := a.owner.Submit(flightCtx, execReq)
		if err != nil {
			a.denials.Add(1)
			return buildbroker.ExecOutput{}, err
		}
		if sub.Status == contract.SubmitDenied {
			a.denials.Add(1)
			return buildbroker.ExecOutput{}, fmt.Errorf("%w: pool owner denied submission (%s)", ErrAdmissionDenied, sub.Reason)
		}
		if sub.Terminal != nil || sub.State == contract.ExecClosed || sub.State == contract.ExecQuarantined {
			// Never re-execute an already-terminated canonical ExecutionKey.
			a.failures.Add(1)
			return buildbroker.ExecOutput{}, errorForExistingTerminal(sub.Terminal, sub.State)
		}

		// Step 2: Await single ComputeGrant (zero-polling on Coordinator;
		// visibility-boundary cancel cleanup inside admission.AwaitGrant).
		grant, err := admission.AwaitGrant(flightCtx, a.owner, a.sup, execReq, sub)
		if err != nil {
			if af.isRevoked() {
				return buildbroker.ExecOutput{}, supervisor.ErrSponsorRevoked
			}
			a.denials.Add(1)
			return buildbroker.ExecOutput{}, err
		}
		a.grants.Add(1)
		af.setGrant(grant)
		a.noteEnforcementMode(grant.EnforcementMode)

		// Visibility boundary check: sponsor revoked or hook aborted right after grant commit.
		if af.isRevoked() {
			_, _, _, closeErr := a.settleUnstarted(grant, contract.TerminationRevoked)
			return buildbroker.ExecOutput{}, joinErr(supervisor.ErrSponsorRevoked, closeErr)
		}
		if a.onBeforeRun != nil {
			if hookErr := a.onBeforeRun(flightCtx, grant); hookErr != nil {
				_, _, _, closeErr := a.settleUnstarted(grant, contract.TerminationNoStart)
				return buildbroker.ExecOutput{}, joinErr(hookErr, closeErr)
			}
		}
		if err := flightCtx.Err(); err != nil {
			term := contract.TerminationCancelled
			primary := err
			if af.isRevoked() {
				term = contract.TerminationRevoked
				primary = supervisor.ErrSponsorRevoked
			}
			_, _, _, closeErr := a.settleUnstarted(grant, term)
			return buildbroker.ExecOutput{}, joinErr(primary, closeErr)
		}

		// Step 3: Build supervised workload and execute through Supervisor.RunManaged.
		useLinuxCommand := a.strategy == StrategyLinuxSystemdCommand ||
			(a.strategy == StrategyAuto && grant.EnforcementMode == contract.EnforcementCgroupV2SystemdBwrap)

		var (
			workload             supervisor.WorkloadPayload
			capturedOut          buildbroker.ExecOutput
			capturedErr          error
			runnerRan            atomic.Bool
			linuxEffectiveEnvSub map[string]string
		)
		if useLinuxCommand {
			resolvedEnv, envErr := resolveLinuxSandboxEnv(req.Spec.Dir, req.CallerEnv)
			if envErr != nil {
				_, _, _, closeErr := a.settleUnstarted(grant, contract.TerminationNoStart)
				a.failures.Add(1)
				return buildbroker.ExecOutput{}, joinErr(envErr, closeErr)
			}
			linuxEffectiveEnvSub = resolvedEnv.effectiveSubset
			absExe, lookErr := resolveAbsoluteExecutable(req.Spec.Argv)
			if lookErr != nil {
				_, _, _, closeErr := a.settleUnstarted(grant, contract.TerminationNoStart)
				a.failures.Add(1)
				return buildbroker.ExecOutput{}, joinErr(lookErr, closeErr)
			}
			goModCacheDir, goBuildCacheDir := resolveLinuxSandboxGoCaches(req.Spec.Dir, req.Spec.Argv, req.Spec.Env)
			cmdArgv := append([]string{absExe}, req.Spec.Argv[1:]...)
			workload = supervisor.WorkloadPayload{
				Command: &supervisor.CommandPayload{
					Workspace:       req.Spec.Dir,
					Command:         cmdArgv,
					WriteDirs:       append([]string(nil), res.WriteDirs...),
					Env:             resolvedEnv.extraEnv,
					GoModCacheDir:   goModCacheDir,
					GoBuildCacheDir: goBuildCacheDir,
					FariWireDir:     resolvedEnv.fariWireDir,
					Timeout:         req.Timeout,
				},
			}
		} else {
			if run == nil {
				_, _, _, closeErr := a.settleUnstarted(grant, contract.TerminationNoStart)
				return buildbroker.ExecOutput{}, joinErr(fmt.Errorf("%w: nil buildbroker CommandRunner", ErrInvalidConfig), closeErr)
			}
			workload = supervisor.WorkloadPayload{
				CustomRun: func(runCtx context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (supervisor.ExecutionOutcome, error) {
					runnerRan.Store(true)
					a.executed.Add(1)
					out, rErr := run(runCtx, req.Spec)
					capturedOut = out
					capturedErr = rErr
					if rErr != nil {
						exitCode := out.ExitCode
						if exitCode == 0 {
							exitCode = 1
						}
						return supervisor.ExecutionOutcome{
							ExitCode: exitCode,
							Output:   out.StdoutTail,
						}, rErr
					}
					return supervisor.ExecutionOutcome{
						ExitCode:            out.ExitCode,
						Output:              out.StdoutTail,
						ExecutionReceiptRef: "sha256:" + out.StdoutSHA256,
					}, nil
				},
			}
		}

		managed, runErr := a.sup.RunManaged(flightCtx, supervisor.ManagedRunRequest{
			Grant:    grant,
			Workload: workload,
		})

		// If PrepareScope failed before RunManaged's internal pre-start settlement
		// ran, seal, drain, and close the committed grant while preserving
		// ScopeEvidence, PendingClose, any ExecQuarantined TerminalReceipt, and
		// cleanup errors for OnAfterRunManaged and callers.
		if runErr != nil && managed.TerminalReceipt == nil && managed.PendingClose == nil {
			rcpt, scopeEv, pendingClose, closeErr := a.settleUnstarted(grant, contract.TerminationNoStart)
			if managed.ScopeEvidence == nil && scopeEv != nil {
				managed.ScopeEvidence = scopeEv
			}
			if rcpt.ReceiptID != "" {
				rcptCopy := rcpt
				managed.TerminalReceipt = &rcptCopy
			}
			if pendingClose != nil {
				managed.PendingClose = pendingClose
			}
			runErr = joinErr(runErr, closeErr)
		}

		if a.onAfterRun != nil {
			if hookErr := a.onAfterRun(flightCtx, grant, managed); hookErr != nil && runErr == nil {
				runErr = hookErr
			}
		}

		directExecuted := useLinuxCommand && managed.Launch.Started
		if directExecuted {
			a.executed.Add(1)
			durMs := max(int64(0), managed.Launch.Usage.WallDuration.Milliseconds())
			rawOutput := managed.Output
			if runErr != nil && managed.Launch.ExitCode != 0 && strings.TrimSpace(rawOutput) == "" {
				rawOutput = boundedDiagnosticString(runErr.Error())
			}
			capturedOut = buildbroker.ExecOutputFromBytes(managed.Launch.ExitCode, []byte(rawOutput), durMs)
			capturedOut.Executed = true
			if linuxEffectiveEnvSub != nil {
				capturedOut.EffectiveEnvSubset = linuxEffectiveEnvSub
			} else {
				capturedOut.EffectiveEnvSubset = LinuxSandboxEnvSubset()
			}
		}
		errOut := buildbroker.ExecOutput{Executed: directExecuted}

		// Fail closed on sponsor revocation (never publish stale output/receipt),
		// while still preserving quarantine or unsettled CloseHold errors.
		if af.isRevoked() {
			if managed.TerminalReceipt != nil && managed.TerminalReceipt.FinalState == contract.ExecQuarantined {
				return errOut, joinErr(supervisor.ErrSponsorRevoked, wrapScopeNotEmpty(runErr, "execution scope quarantined during cleanup"))
			}
			if managed.PendingClose != nil {
				return errOut, joinErr(supervisor.ErrSponsorRevoked, runErr)
			}
			if managed.ScopeEvidence != nil && !managed.ScopeEvidence.ProvesSafeReuse() {
				return errOut, joinErr(supervisor.ErrSponsorRevoked, wrapScopeNotEmpty(runErr, "scope cleanup unproven"))
			}
			return errOut, supervisor.ErrSponsorRevoked
		}

		// Fail closed on quarantine, unproven cleanup, or unsettled CloseHold!
		if managed.TerminalReceipt != nil && managed.TerminalReceipt.FinalState == contract.ExecQuarantined {
			a.failures.Add(1)
			return errOut, wrapScopeNotEmpty(runErr, "execution scope quarantined during cleanup")
		}
		if managed.PendingClose != nil {
			a.failures.Add(1)
			if runErr != nil {
				return errOut, runErr
			}
			return errOut, fmt.Errorf("%w: hold close pending settlement", contract.ErrOwnerUnavailable)
		}
		if managed.ScopeEvidence != nil && !managed.ScopeEvidence.ProvesSafeReuse() {
			a.failures.Add(1)
			return errOut, wrapScopeNotEmpty(runErr, "scope cleanup unproven")
		}

		if runErr != nil {
			a.failures.Add(1)
			// Under Linux systemd Command mode, leaseworker.RunWithGrant returns an
			// error for a normal non-zero exit code. When the scope was cleanly
			// drained and closed with TerminationFailed (not cancelled/timed-out/
			// revoked/quarantined), surface ExecOutput{ExitCode: N} so BuildBroker
			// signs the failure receipt while skipping cache (matching defaultCommandRunner).
			if useLinuxCommand &&
				managed.Launch.Started &&
				managed.Launch.ExitCode != 0 &&
				managed.TerminalReceipt != nil &&
				managed.TerminalReceipt.FinalState == contract.ExecClosed &&
				managed.TerminalReceipt.TerminationReason == contract.TerminationFailed &&
				flightCtx.Err() == nil &&
				!errors.Is(runErr, contract.ErrScopeNotEmpty) &&
				!errors.Is(runErr, contract.ErrOwnerUnavailable) {
				return capturedOut, nil
			}
			return errOut, runErr
		}

		if capturedErr != nil {
			a.failures.Add(1)
			return errOut, capturedErr
		}
		if !useLinuxCommand && !runnerRan.Load() {
			a.failures.Add(1)
			return errOut, fmt.Errorf("%w: managed launch returned without executing command", contract.ErrOwnerUnavailable)
		}
		if capturedOut.ExitCode != 0 {
			a.failures.Add(1)
		}
		return capturedOut, nil
	}
}

// RevokeLease immediately stops, seals, cancels on PoolOwner, and drains any
// active managed BuildBroker flight sponsored by leaseID.
func (a *Adapter) RevokeLease(leaseID string) int {
	if a == nil || strings.TrimSpace(leaseID) == "" {
		return 0
	}
	return a.revokeMatching(func(auth contract.CallerAuthority) bool {
		return auth.AuthKind == contract.AuthTaskLease && auth.LeaseID == leaseID
	}, contract.ReasonSponsorRevoked)
}

// RevokeLocalRun immediately stops, seals, cancels on PoolOwner, and drains any
// active managed BuildBroker flight sponsored by localRunID.
func (a *Adapter) RevokeLocalRun(localRunID string) int {
	if a == nil || strings.TrimSpace(localRunID) == "" {
		return 0
	}
	return a.revokeMatching(func(auth contract.CallerAuthority) bool {
		return auth.AuthKind == contract.AuthBoundedLocalRun && auth.LocalRunID == localRunID
	}, contract.ReasonSponsorRevoked)
}

// CancelAll cancels all currently active managed BuildBroker flights and seals
// their launch gates (for orderly shutdown or rollback).
func (a *Adapter) CancelAll(_ context.Context, reason contract.ReasonCode) int {
	if a == nil {
		return 0
	}
	if reason == "" {
		reason = contract.ReasonPoolCordoned
	}
	return a.revokeMatching(func(contract.CallerAuthority) bool { return true }, reason)
}

func (a *Adapter) revokeMatching(match func(contract.CallerAuthority) bool, reason contract.ReasonCode) int {
	a.mu.Lock()
	var victims []*activeFlight
	for _, af := range a.active {
		if match(af.auth) {
			victims = append(victims, af)
		}
	}
	a.mu.Unlock()

	revoked := 0
	for _, af := range victims {
		if !af.markRevoked() {
			continue
		}
		revoked++
		a.revocations.Add(1)
		bgCtx, bgCancel := context.WithTimeout(context.Background(), a.drainTimeout)
		_, _, _ = a.sup.Gate().CancelOrSeal(bgCtx, af.key, contract.TerminationRevoked)
		_, _ = a.cancelFn(bgCtx, af.auth, af.key, reason)
		bgCancel()
		if af.cancel != nil {
			af.cancel()
		}
	}
	return revoked
}

func (a *Adapter) registerFlight(af *activeFlight) {
	a.mu.Lock()
	a.active[af.canonKey] = af
	a.mu.Unlock()
}

func (a *Adapter) unregisterFlight(canonKey string, af *activeFlight) {
	a.mu.Lock()
	if cur, ok := a.active[canonKey]; ok && cur == af {
		delete(a.active, canonKey)
	}
	a.mu.Unlock()
}

func (a *Adapter) buildExecutionKey(cacheKey string, res AuthResolution) (contract.ExecutionKey, error) {
	invID := strings.TrimSpace(res.InvocationID)
	attempt := res.Attempt
	if invID == "" {
		prefix := cacheKey
		if len(prefix) > 16 {
			prefix = prefix[:16]
		}
		invID = "bb-" + prefix
		if attempt == 0 {
			a.mu.Lock()
			a.attempts[cacheKey]++
			attempt = a.attempts[cacheKey]
			a.mu.Unlock()
		}
	} else if attempt == 0 {
		attempt = 1
	}
	key := contract.ExecutionKey{
		Authority:    res.Authority,
		InvocationID: invID,
		Attempt:      attempt,
	}
	if err := key.Validate(); err != nil {
		return contract.ExecutionKey{}, err
	}
	return key, nil
}

func (a *Adapter) resolveAndValidateAuth(ctx context.Context, req buildbroker.ManagedAuthorizeRequest) (AuthResolution, string, error) {
	res, err := a.authResolver(ctx, req)
	if err != nil {
		return AuthResolution{}, "", fmt.Errorf("%w: %w", ErrAuthFailed, err)
	}
	if err := res.Authority.Validate(); err != nil {
		return AuthResolution{}, "", fmt.Errorf("%w: %w", ErrAuthFailed, err)
	}
	if res.Authority.AuthKind == contract.AuthBoundedLocalRun {
		nowUTC := a.clock.NowUTC()
		if !nowUTC.Before(res.Authority.RunExpiresAt) {
			return AuthResolution{}, "", fmt.Errorf("%w: bounded_local_run %q expired at %s", contract.ErrStaleAuthority, res.Authority.LocalRunID, res.Authority.RunExpiresAt)
		}
	}
	if err := res.Profile.Validate(); err != nil {
		return AuthResolution{}, "", err
	}
	profileDigest, err := res.Profile.CanonicalDigest()
	if err != nil {
		return AuthResolution{}, "", err
	}
	if strings.TrimSpace(res.PermittedScope) == "" {
		return AuthResolution{}, "", fmt.Errorf("%w: empty permitted scope", ErrAuthFailed)
	}
	scopeDigest := supervisor.DigestDomainString("nectere/permitted-scope/v1", res.PermittedScope)
	scopeKey := canonicalAuthScopeKey(
		res.Authority.RunnerID,
		res.Authority.PoolID,
		res.Authority.PoolIncarnation,
		res.Authority.OperatorPrincipal,
		scopeDigest,
		profileDigest,
	)
	return res, scopeKey, nil
}

func (a *Adapter) settleUnstarted(
	grant contract.ComputeGrant,
	term contract.TerminationReason,
) (contract.TerminalReceipt, *contract.ScopeEmptyEvidence, *contract.CloseHoldRequest, error) {
	a.cleanups.Add(1)
	drainCtx, drainCancel := context.WithTimeout(context.Background(), a.drainTimeout)
	defer drainCancel()

	if !term.Valid() || term == contract.TerminationQuarantined {
		term = contract.TerminationNoStart
	}

	_, _, _ = a.sup.Gate().CancelOrSeal(drainCtx, grant.Key, term)
	_ = a.sup.Gate().SealScope(grant.ScopeName, term)

	ps := contract.PreparedScope{
		ScopeName:       grant.ScopeName,
		PoolID:          grant.Key.Authority.PoolID,
		PoolIncarnation: grant.Key.Authority.PoolIncarnation,
		BootID:          grant.BootID,
		EnforcementMode: grant.EnforcementMode,
		VerifiedLimits:  grant.GrantedVector.Clone(),
		Grant:           grant,
	}
	ev, drainErr := a.sup.SealAndDrain(drainCtx, ps, term)
	evCopy := ev
	closeReq := contract.CloseHoldRequest{
		Caller:            contract.CallerSupervisor,
		Key:               grant.Key,
		OwnerEpoch:        grant.OwnerEpoch,
		ReservationID:     grant.ReservationID,
		FenceToken:        grant.FenceToken,
		TerminationReason: term,
		Disposition:       dispositionForTermination(term),
		Usage:             contract.ObservedResourceUsage{Known: false},
	}
	if drainErr == nil && ev.ProvesSafeReuse() {
		closeReq.ScopeEvidence = &evCopy
	} else {
		evCopy.ScopeEmpty = false
		closeReq.ScopeEvidence = &evCopy
		closeReq.TerminationReason = contract.TerminationQuarantined
		closeReq.Disposition = contract.ReasonScopeNotEmpty
	}
	rcpt, closeErr := a.sup.CompletePendingClose(drainCtx, closeReq)
	if closeErr != nil {
		reqCopy := closeReq
		return contract.TerminalReceipt{}, &evCopy, &reqCopy, joinErr(drainErr, closeErr)
	}
	if drainErr != nil {
		return rcpt, &evCopy, nil, drainErr
	}
	return rcpt, &evCopy, nil, nil
}

func dispositionForTermination(term contract.TerminationReason) contract.ReasonCode {
	switch term {
	case contract.TerminationSucceeded, contract.TerminationFailed:
		return contract.ReasonOK
	case contract.TerminationTimeout:
		return contract.ReasonDeadlineUnreachable
	case contract.TerminationRevoked:
		return contract.ReasonSponsorRevoked
	case contract.TerminationCancelled, contract.TerminationNoStart:
		return contract.ReasonNoChange
	case contract.TerminationResultUnknown:
		return contract.ReasonUnknownResult
	case contract.TerminationQuarantined:
		return contract.ReasonScopeNotEmpty
	default:
		return contract.ReasonUnknownResult
	}
}

func joinErr(primary, secondary error) error {
	if secondary == nil {
		return primary
	}
	if primary == nil {
		return secondary
	}
	return errors.Join(primary, secondary)
}

func wrapScopeNotEmpty(runErr error, fallbackMsg string) error {
	if runErr != nil {
		if errors.Is(runErr, contract.ErrScopeNotEmpty) {
			return runErr
		}
		return fmt.Errorf("%w: %w", contract.ErrScopeNotEmpty, runErr)
	}
	return fmt.Errorf("%w: %s", contract.ErrScopeNotEmpty, fallbackMsg)
}

func canonicalAuthScopeKey(runnerID, poolID, poolIncarnation, principal, scopeDigest, profileDigest string) string {
	b, _ := json.Marshal(struct {
		Domain          string `json:"domain"`
		RunnerID        string `json:"runner_id"`
		PoolID          string `json:"pool_id"`
		PoolIncarnation string `json:"pool_incarnation"`
		Principal       string `json:"principal"`
		ScopeDigest     string `json:"scope_digest"`
		ProfileDigest   string `json:"profile_digest"`
	}{
		Domain:          "nectere/brokeradapter-auth-scope/v1",
		RunnerID:        runnerID,
		PoolID:          poolID,
		PoolIncarnation: poolIncarnation,
		Principal:       principal,
		ScopeDigest:     scopeDigest,
		ProfileDigest:   profileDigest,
	})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func resolveAbsoluteExecutable(argv []string) (string, error) {
	if len(argv) == 0 || strings.TrimSpace(argv[0]) == "" {
		return "", fmt.Errorf("%w: empty command argv", contract.ErrInvalidGrant)
	}
	exe := argv[0]
	if !filepath.IsAbs(exe) {
		found, err := exec.LookPath(exe)
		if err != nil {
			return "", fmt.Errorf("%w: resolve executable %q: %v", contract.ErrInvalidGrant, exe, err)
		}
		exe = found
	}
	abs, err := filepath.Abs(exe)
	if err != nil {
		return "", fmt.Errorf("%w: abs executable %q: %v", contract.ErrInvalidGrant, exe, err)
	}
	return filepath.Clean(abs), nil
}

func errorForExistingTerminal(term *contract.TerminalReceipt, state contract.ExecutionState) error {
	if term == nil {
		if state == contract.ExecQuarantined {
			return fmt.Errorf("%w: existing execution key is quarantined", contract.ErrScopeNotEmpty)
		}
		return fmt.Errorf("%w: existing execution key already closed", contract.ErrRequestConflict)
	}
	switch term.TerminationReason {
	case contract.TerminationTimeout:
		return fmt.Errorf("%w: existing execution timed out (receipt=%s)", context.DeadlineExceeded, term.ReceiptID)
	case contract.TerminationRevoked:
		return fmt.Errorf("%w: existing execution revoked (receipt=%s)", supervisor.ErrSponsorRevoked, term.ReceiptID)
	case contract.TerminationCancelled, contract.TerminationNoStart:
		return fmt.Errorf("%w: existing execution cancelled before completion (receipt=%s)", context.Canceled, term.ReceiptID)
	case contract.TerminationQuarantined:
		return fmt.Errorf("%w: existing execution quarantined (receipt=%s)", contract.ErrScopeNotEmpty, term.ReceiptID)
	default:
		if term.FinalState == contract.ExecQuarantined {
			return fmt.Errorf("%w: existing execution quarantined (receipt=%s)", contract.ErrScopeNotEmpty, term.ReceiptID)
		}
		return fmt.Errorf("%w: existing execution key already settled (state=%s termination=%s receipt=%s)",
			contract.ErrRequestConflict, term.FinalState, term.TerminationReason, term.ReceiptID)
	}
}

// ParseOptionalAttempt parses a positive uint64 attempt from CallerMeta.
func ParseOptionalAttempt(meta map[string]string, key string) (uint64, error) {
	if len(meta) == 0 {
		return 0, nil
	}
	raw := strings.TrimSpace(meta[key])
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || v == 0 {
		return 0, fmt.Errorf("%w: invalid positive attempt %q", contract.ErrInvalidExecutionKey, raw)
	}
	return v, nil
}

func boundedDiagnosticString(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	const maxBytes = 4096
	if len(s) > maxBytes {
		b := []byte(s[:maxBytes])
		for i := max(0, len(b)-utf8.UTFMax+1); i < len(b); i++ {
			if utf8.RuneStart(b[i]) && !utf8.FullRune(b[i:]) {
				b = b[:i]
				break
			}
		}
		s = string(b) + "..."
	}
	return s + "\n"
}
