// Package bootstrap composes Catena Revision 5's real production native
// reasoning loop (internal/swarm TurnLoopController + internal/turnloop/runtime),
// strict single-owner CPU/RAM resource economy (internal/turnloop/admission +
// commons + supervisor + elastic), strict zero-internal-dep BuildBroker wiring
// (internal/turnloop/brokeradapter), and redacted AuxPane decision-card UI
// hooks into one fail-closed lifecycle controller for cmd/dag-runner.
//
// Invariant at the visibility boundary:
//  1. Default production posture on main is authoritative live activation
//     (Revision 5 §8.4, NO shadow mode): provisioned Linux hosts with cgroup v2
//     + systemd-run + bwrap activate full managed compute + every-turn native
//     reasoning by default; hosts without Linux confinement default to
//     authoritative every-turn reasoning-only mode with zero fake compute
//     claims. Operators retain explicit single-gate rollback via
//     NECTERE_TURNLOOP_ENABLE=0.
//  2. When enabled, bootstrap is 100% authoritative for managed local work:
//     shadow mode, advisory fallback, production test doubles, unsupported GPU
//     advertising, unbounded envelopes, and overlapping legacy fabricaadmit or
//     compute exchange inventories are rejected fail-closed before any state
//     becomes visible.
//  3. Startup is all-or-nothing: any error or interruption before full Stack
//     visibility tears down every initialized subsystem (pump, managed broker,
//     TurnLoopController, admission Coordinator, UDS listener, SQLite lock) so
//     recovery leaves one consistent state.
package bootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/admission"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/brokeradapter"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/commons"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// Explicit operator environment controls for cmd/dag-runner TurnLoop &
// Fabrica Commons activation. On main, authoritative activation is live by
// default (set NECTERE_TURNLOOP_ENABLE=0 for deliberate emergency rollback).
const (
	EnvEnable                = "NECTERE_TURNLOOP_ENABLE"
	EnvReasoningEnable       = "NECTERE_TURNLOOP_REASONING_ENABLE"
	EnvPoolID                = "NECTERE_TURNLOOP_POOL_ID"
	EnvPoolIncarnation       = "NECTERE_TURNLOOP_POOL_INCARNATION"
	EnvPolicyRevision        = "NECTERE_TURNLOOP_POLICY_REVISION"
	EnvCPUMilli              = "NECTERE_TURNLOOP_CPU_MILLI"
	EnvMemoryMiB             = "NECTERE_TURNLOOP_MEMORY_MIB"
	EnvParentCPUMilli        = "NECTERE_TURNLOOP_PARENT_CPU_MILLI"
	EnvParentMemoryMiB       = "NECTERE_TURNLOOP_PARENT_MEMORY_MIB"
	EnvGPUCaps               = "NECTERE_TURNLOOP_GPU_CAPS"
	EnvAccelerators          = "NECTERE_TURNLOOP_ACCELERATORS"
	EnvEnforcementMode       = "NECTERE_TURNLOOP_ENFORCEMENT_MODE"
	EnvAllowPGIDFallback     = "NECTERE_TURNLOOP_ALLOW_PGID_FALLBACK"
	EnvSocketPath            = "NECTERE_TURNLOOP_SOCKET_PATH"
	EnvWorkspaces            = "NECTERE_TURNLOOP_WORKSPACES"
	EnvOperatorPrincipal     = "NECTERE_TURNLOOP_OPERATOR_PRINCIPAL"
	EnvMaxMemberSlots        = "NECTERE_TURNLOOP_MAX_MEMBER_SLOTS"
	EnvProfilesFile          = "NECTERE_TURNLOOP_PROFILES_FILE"
	EnvDefaultProfile        = "NECTERE_TURNLOOP_DEFAULT_PROFILE"
	EnvLocalRunTTL           = "NECTERE_TURNLOOP_LOCAL_RUN_TTL"
	EnvPublishBoardDecisions = "NECTERE_TURNLOOP_PUBLISH_BOARD_DECISIONS"
	EnvAllowDisjointExchange = "NECTERE_TURNLOOP_ALLOW_DISJOINT_EXCHANGE"
	EnvShadowMode            = "NECTERE_TURNLOOP_SHADOW_MODE"
	EnvDisableDeliberation   = "NECTERE_TURNLOOP_DISABLE_DELIBERATION"
	EnvStarterMemoria        = "NECTERE_STARTER_MEMORIA"
)

const (
	DefaultPoolID          = "local-default"
	DefaultPoolIncarnation = "inc-local-v1"
	DefaultPolicyRevision  = "policy-v1"

	DefaultVerifyProfileID = "local-verify-default"
	DefaultWorkerProfileID = "local-worker-default"
	DefaultReviewProfileID = "local-review-default"

	MaxBoundedLocalRunTTL = 24 * time.Hour
	maxUnixSocketPathLen  = 96
)

// Fail-closed sentinel errors emitted by bootstrap validation, overlap checks,
// and lifecycle management.
var (
	ErrInvalidConfig                 = errors.New("turnloop/bootstrap: invalid configuration")
	ErrDisabled                      = errors.New("turnloop/bootstrap: native turn-loop bootstrap is disabled")
	ErrShadowModeForbidden           = errors.New("turnloop/bootstrap: shadow/advisory rollout mode is forbidden (Revision 5 §8.4)")
	ErrProductionTestDoubleForbidden = errors.New("turnloop/bootstrap: test_double enforcement backend is forbidden in production bootstrap")
	ErrUnsupportedGPUAdvertising     = fmt.Errorf("%w: unsupported GPU/accelerator advertising rejected (CPU/RAM-only strict pool)", contract.ErrInvalidEnvelope)
	ErrInventoryOverlap              = errors.New("turnloop/bootstrap: overlapping local compute inventory rejected fail-closed")
	ErrStackClosed                   = errors.New("turnloop/bootstrap: stack is closed")
	ErrStartupFaultInjected          = errors.New("turnloop/bootstrap: injected startup visibility-boundary fault")
	ErrManagedComputeNotEnrolled     = errors.New("turnloop/bootstrap: managed compute pool is not enrolled (reasoning-only mode)")
)

// EnvOptions supplies host context from cmd/dag-runner when reading operator
// environment controls via ConfigFromEnv.
type EnvOptions struct {
	DataDir                    string
	PluginDataDir              string
	HostKind                   string
	RunnerID                   string
	LegacyFabricaInventoryPath string
	LegacyFabricaStateEnvPath  string
	ComputeConfigPath          string
	DriverHooksWired           bool
	Getenv                     func(string) string
	// ProbeConfinement optionally overrides ProbeLinuxConfinement for
	// deterministic unit tests of default live cutover behavior.
	ProbeConfinement func(context.Context) error
}

// StartFaultHooks provides deterministic interruption points on both sides of
// each startup visibility boundary for isolated recovery testing. Always nil
// in production.
type StartFaultHooks struct {
	BeforeCutover              func(ctx context.Context) error
	AfterCutoverBeforeTurnLoop func(ctx context.Context, coord *admission.Coordinator) error
	AfterTurnLoopBeforeBroker  func(ctx context.Context, coord *admission.Coordinator) error
	AfterBrokerBeforeEventPump func(ctx context.Context, coord *admission.Coordinator) error
	AfterTurnLoopBeforeVisible func(ctx context.Context) error
}

// Config parameterizes strict production bootstrap of the native turn loop and
// Fabrica Commons admission stack.
type Config struct {
	// Enabled must be explicitly true to activate full Revision 5 managed
	// compute enrollment (Fabrica Commons + strict managed BuildBroker) AND
	// every-turn native reasoning. Default false preserves zero live activation.
	Enabled bool

	// ReasoningOnly explicitly activates every-turn Cogito/Cogitamus native
	// reasoning across supported drivers and interactive hooks WITHOUT enrolling
	// local machine compute into Fabrica Commons (zero commons.sqlite, zero UDS
	// socket, zero managed BuildBroker, zero local compute grants). Mutually
	// exclusive with Enabled=true.
	ReasoningOnly bool

	// DefaultConfinementNote records why an unset default live boot selected
	// ReasoningOnly on a host lacking strict Linux systemd+bwrap confinement.
	DefaultConfinementNote string

	// ShadowMode is rejected fail-closed whenever true (Revision 5 §8.4).
	ShadowMode bool

	// DataDir is the durable sidecar data directory. TurnLoop and Commons
	// SQLite WAL files are placed under filepath.Join(DataDir, "turnloop")
	// unless explicit paths are provided.
	DataDir string

	// Explicit durable SQLite paths (optional; derived from DataDir when empty).
	CommonsDBPath      string
	TurnLoopDBPath     string
	ActionLedgerDBPath string
	SocketPath         string
	PoolID             string
	PoolIncarnation    string
	PolicyRevision     string
	SessionIncarnation string
	RunnerID           string
	OperatorPrincipal  string
	HostRuntime        contract.RuntimeKind
	DriverHooksWired   bool
	// WiredDriverRuntimes optionally enumerates the live model driver runtimes
	// whose spawned RoleWorker and RoleVerifier sessions have real TurnObserver
	// hooks wired (ModeDriver). Interactive RoleCoordinator sessions always stay
	// ModeHookInteractive (CoverageGap=true), and Antigravity always retains its
	// honest SupportsFailure=false / CoverageGap=true boundary. When empty and
	// DriverHooksWired is true, defaults to [HostRuntime].
	WiredDriverRuntimes  []contract.RuntimeKind
	MaxMemberSlots       int
	MaxAutoSpawnPerBatch int

	// Explicit CPU/RAM-only operator caps and parent limits (never unbounded,
	// never inferred from a free-memory sample, zero accelerators permitted).
	OperatorCaps contract.ResourceVector
	ParentLimits contract.ResourceVector

	// Strict enforcement controls. Production defaults to
	// EnforcementCgroupV2SystemdBwrap on Linux; EnforcementTestDouble is
	// unconditionally rejected.
	EnforcementMode   contract.EnforcementMode
	HostOS            string
	AllowPGIDFallback bool

	// Fixed operator-reviewed CPU/RAM-only profiles. When nil, defaults are
	// derived bounded strictly within the effective pool envelope.
	Profiles               map[string]contract.ResourceProfile
	DefaultProfileID       string
	DefaultWorkerProfileID string
	DefaultReviewProfileID string

	// PermittedWorkspaceRoots constrains BuildBroker managed execution scopes.
	// Required (at least one absolute root) whenever Enabled is true.
	PermittedWorkspaceRoots []string

	// DefaultBoundedLocalRun optionally authorizes standalone local BuildBroker
	// runs without per-call CallerMeta under an explicit bounded expiry. When
	// nil (the strict default), every BuildBroker call must supply valid
	// TaskLease or BoundedLocalRun CallerMeta.
	DefaultBoundedLocalRun *brokeradapter.BoundedLocalRunDefaults

	// BrokerConfig carries base BuildBroker settings (signing key, cache DB
	// path, optional fallback HostCapacityProvider, and test-only deterministic
	// tree/package hash providers). ManagedAuthorize, ManagedEnvSubset,
	// ManagedLaunch, RequireManagedLaunch, and RequireManagedAuth are always
	// forced strictly by bootstrap.
	BrokerConfig buildbroker.Config

	// BrokerStrategy selects brokeradapter execution mode (defaults to
	// brokeradapter.StrategyAuto).
	BrokerStrategy brokeradapter.ExecutionStrategy

	// Optional inventory-overlap check inputs (auto-populated by ConfigFromEnv).
	LegacyFabricaInventoryPath string
	LegacyFabricaStateEnvPath  string
	LegacyFabricaStateDiskPath string
	ComputeConfigPath          string
	AllowDisjointExchange      bool

	// Optional legacy admission gate for Revision 5 §8.4 atomic cutover &
	// deliberate single-gate rollback.
	LegacyGate admission.LegacyGateController

	// Operational timing and storage bounds.
	StartWindow          time.Duration
	DrainTimeout         time.Duration
	RollbackDrainTimeout time.Duration
	WatchdogPollInterval time.Duration
	StorageLimits        commons.StorageLimits

	// Optional dependency overrides (must still satisfy strict production
	// invariants; Backend must NEVER be EnforcementTestDouble).
	Clock    contract.Clock
	Backend  supervisor.Backend
	LinuxOps *supervisor.LinuxSystemdOps

	// UI / board integration controls.
	OnDecision            func(swarmID string, detail evidence.TurnDetail)
	PublishBoardDecisions bool
	DisableAutoHooks      bool

	// Adaptive Reasoning Depth & Starter Memoria controls forwarded to TurnLoop.
	StarterEnabled       *bool
	StarterBundle        *startermemoria.StarterBundle
	StarterBlendConfig   *startermemoria.BlendConfig
	DeliberationMode     taperpolicy.ModelMode
	StarterMemoriaMode   taperpolicy.ModelMode
	StarterPriorWeight   int
	ChallengeDeadline    time.Duration
	MaxDeliberationDepth int
	DisableDeliberation  bool
	ProbeAllWakes        bool

	// StartFaults injects deterministic pre/post-visibility startup errors in tests.
	StartFaults *StartFaultHooks
}

// Active reports whether either full managed-compute+reasoning mode (Enabled)
// or every-turn reasoning-only mode (ReasoningOnly) is requested.
func (c Config) Active() bool {
	return c.Enabled || c.ReasoningOnly
}

// ManagedComputeEnrolled reports whether local machine compute is enrolled
// under Fabrica Commons (Enabled=true) rather than reasoning-only or disabled.
func (c Config) ManagedComputeEnrolled() bool {
	return c.Enabled
}

// DefaultOperatorCapsFromParent derives strictly bounded CPU/RAM-only default
// operator caps (75% of bounded physical/cgroup parent limits, leaving 25% host
// headroom, never sampling MemAvailable/MemFree, zero accelerators).
func DefaultOperatorCapsFromParent(parent contract.ResourceVector) (contract.ResourceVector, error) {
	if parent.CPUMilli <= 0 || parent.MemoryMiB <= 0 {
		return contract.ResourceVector{}, fmt.Errorf("%w: parent limits must declare positive CPU and memory", contract.ErrUnboundedEnvelope)
	}
	if len(parent.Accelerators) > 0 {
		return contract.ResourceVector{}, fmt.Errorf("%w: parent limits refuse accelerator pools", ErrUnsupportedGPUAdvertising)
	}
	cpu := (parent.CPUMilli * 3) / 4
	if cpu < 1000 {
		cpu = min(int64(1000), parent.CPUMilli)
	}
	if cpu > parent.CPUMilli {
		cpu = parent.CPUMilli
	}
	mem := (parent.MemoryMiB * 3) / 4
	if mem < 1024 {
		mem = min(int64(1024), parent.MemoryMiB)
	}
	if mem > parent.MemoryMiB {
		mem = parent.MemoryMiB
	}
	return contract.ResourceVector{CPUMilli: cpu, MemoryMiB: mem}, nil
}

// ConfigFromEnv resolves Revision 5 production bootstrap controls for
// dag-runner. Default posture on main (when both NECTERE_TURNLOOP_ENABLE and
// NECTERE_TURNLOOP_REASONING_ENABLE are unset) is authoritative live
// activation: full managed compute + every-turn native reasoning on provisioned
// Linux hosts (cgroup v2 + systemd-run + bwrap), or authoritative every-turn
// reasoning-only on hosts without Linux confinement. Setting
// NECTERE_TURNLOOP_ENABLE=0 performs explicit emergency rollback (disabled).
// Shadow mode, unsupported GPU advertising, and test_double are always rejected
// fail-closed.
func ConfigFromEnv(opts EnvOptions) (Config, error) {
	getenv := opts.Getenv
	if getenv == nil {
		getenv = os.Getenv
	}
	get := func(k string) string { return strings.TrimSpace(getenv(k)) }

	// Reject shadow mode explicitly even before checking other settings if enabled.
	shadowSet, shadowErr := parseOptionalBool(get(EnvShadowMode))
	if shadowErr != nil {
		return Config{}, fmt.Errorf("%w: %s: %v", ErrInvalidConfig, EnvShadowMode, shadowErr)
	}
	if shadowSet {
		return Config{}, fmt.Errorf("%w: %s=true is prohibited", ErrShadowModeForbidden, EnvShadowMode)
	}

	rawEnable := get(EnvEnable)
	enableSet := rawEnable != ""
	enabledFlag, err := parseOptionalBool(rawEnable)
	if err != nil {
		return Config{}, fmt.Errorf("%w: %s: %v", ErrInvalidConfig, EnvEnable, err)
	}
	reasoningOnly, err := parseOptionalBool(get(EnvReasoningEnable))
	if err != nil {
		return Config{}, fmt.Errorf("%w: %s: %v", ErrInvalidConfig, EnvReasoningEnable, err)
	}

	// Explicit opt-out rollback: NECTERE_TURNLOOP_ENABLE=0 (without reasoning_only).
	if enableSet && !enabledFlag && !reasoningOnly {
		return Config{Enabled: false, ReasoningOnly: false}, nil
	}
	// Explicit mutual exclusion: cannot enable both managed compute and reasoning-only.
	if enableSet && enabledFlag && reasoningOnly {
		return Config{}, fmt.Errorf("%w: %s and %s are mutually exclusive (cannot combine managed compute enrollment with reasoning-only mode)", ErrInvalidConfig, EnvEnable, EnvReasoningEnable)
	}

	// Reject any GPU/accelerator advertising environment variables fail-closed.
	if rawGPU := get(EnvGPUCaps); rawGPU != "" {
		return Config{}, fmt.Errorf("%w: %s=%q is not supported on CPU/RAM-only strict pools", ErrUnsupportedGPUAdvertising, EnvGPUCaps, rawGPU)
	}
	if rawAcc := get(EnvAccelerators); rawAcc != "" {
		return Config{}, fmt.Errorf("%w: %s=%q is not supported on CPU/RAM-only strict pools", ErrUnsupportedGPUAdvertising, EnvAccelerators, rawAcc)
	}

	rawEnforcement := contract.EnforcementMode(get(EnvEnforcementMode))
	if rawEnforcement == contract.EnforcementTestDouble {
		return Config{}, fmt.Errorf("%w: enforcement_mode=%s", ErrProductionTestDoubleForbidden, rawEnforcement)
	}

	publishBoard, err := parseOptionalBool(get(EnvPublishBoardDecisions))
	if err != nil {
		return Config{}, fmt.Errorf("%w: %s: %v", ErrInvalidConfig, EnvPublishBoardDecisions, err)
	}
	cogitoCfg := decisions.CogitoConfigWithGetenv(get)

	rawDisableDelib := strings.TrimSpace(get(EnvDisableDeliberation))
	disableDelibEnv, err := parseOptionalBool(rawDisableDelib)
	if err != nil {
		return Config{}, fmt.Errorf("%w: %s: %v", ErrInvalidConfig, EnvDisableDeliberation, err)
	}
	delibMode := cogitoCfg.DeliberationMode
	disableDelib := disableDelibEnv
	if rawDisableDelib != "" {
		if disableDelibEnv {
			delibMode = taperpolicy.ModelModeOff
		} else {
			delibMode = taperpolicy.ModelModeActive
		}
	} else {
		if delibMode == "" {
			delibMode = taperpolicy.ModelModeActive
		}
		disableDelib = delibMode != taperpolicy.ModelModeActive
	}

	starterMode, starterEnabledPtr, sErr := resolveStarterMemoriaConfigEnv(get(EnvStarterMemoria), cogitoCfg.StarterMemoriaMode)
	if sErr != nil {
		return Config{}, fmt.Errorf("%w: %s: %v", ErrInvalidConfig, EnvStarterMemoria, sErr)
	}

	poolID := get(EnvPoolID)
	if poolID == "" {
		poolID = DefaultPoolID
	}
	poolInc := get(EnvPoolIncarnation)
	if poolInc == "" {
		poolInc = DefaultPoolIncarnation
	}
	policyRev := get(EnvPolicyRevision)
	if policyRev == "" {
		policyRev = DefaultPolicyRevision
	}

	runnerID := strings.TrimSpace(opts.RunnerID)
	if runnerID == "" {
		runnerID = comlinkbridge.DefaultHostLabel()
	}
	principal := get(EnvOperatorPrincipal)
	if principal == "" {
		principal = defaultOperatorPrincipal(runnerID)
	}

	var maxSlots int
	if rawSlots := get(EnvMaxMemberSlots); rawSlots != "" {
		v, pErr := strconv.Atoi(rawSlots)
		if pErr != nil || v <= 0 {
			return Config{}, fmt.Errorf("%w: %s=%q must be a positive integer", ErrInvalidConfig, EnvMaxMemberSlots, rawSlots)
		}
		maxSlots = v
	}

	hostRT, hostKnown := ParseRuntimeKind(opts.HostKind)
	if !hostKnown {
		hostRT = contract.RuntimeAntigravity
	}
	driverHooksWired := opts.DriverHooksWired && hostKnown && hostRT != contract.RuntimeExec
	var wiredRuntimes []contract.RuntimeKind
	if driverHooksWired {
		wiredRuntimes = []contract.RuntimeKind{hostRT}
	}

	allowPGID, err := parseOptionalBool(get(EnvAllowPGIDFallback))
	if err != nil {
		return Config{}, fmt.Errorf("%w: %s: %v", ErrInvalidConfig, EnvAllowPGIDFallback, err)
	}

	// Default live posture when NECTERE_TURNLOOP_ENABLE is unset and
	// NECTERE_TURNLOOP_REASONING_ENABLE is not explicitly set: activate full
	// managed compute + reasoning when strict Linux confinement (or explicit
	// PGID fallback) is available; otherwise activate authoritative
	// reasoning-only without fabricating compute enforcement.
	var confinementNote string
	if !enableSet && !reasoningOnly {
		if rawEnforcement != contract.EnforcementProcessGroupBounded && !allowPGID {
			probeFn := opts.ProbeConfinement
			if probeFn == nil {
				probeFn = ProbeLinuxConfinement
			}
			probeCtx, probeCancel := context.WithTimeout(context.Background(), 3*time.Second)
			probeErr := probeFn(probeCtx)
			probeCancel()
			if probeErr != nil {
				reasoningOnly = true
				confinementNote = probeErr.Error()
			}
		}
	}

	if reasoningOnly {
		return Config{
			Enabled:                false,
			ReasoningOnly:          true,
			DefaultConfinementNote: confinementNote,
			ShadowMode:             false,
			DataDir:                strings.TrimSpace(opts.DataDir),
			PoolID:                 poolID,
			PoolIncarnation:        poolInc,
			PolicyRevision:         policyRev,
			RunnerID:               runnerID,
			OperatorPrincipal:      principal,
			HostRuntime:            hostRT,
			DriverHooksWired:       driverHooksWired,
			WiredDriverRuntimes:    wiredRuntimes,
			MaxMemberSlots:         maxSlots,
			HostOS:                 runtime.GOOS,
			PublishBoardDecisions:  publishBoard,
			StarterEnabled:         starterEnabledPtr,
			DeliberationMode:       delibMode,
			StarterMemoriaMode:     starterMode,
			StarterPriorWeight:     cogitoCfg.StarterPriorWeight,
			MaxDeliberationDepth:   cogitoCfg.MaxDeliberationDepth,
			DisableDeliberation:    disableDelib,
		}, nil
	}

	parentCPU, hasParentCPU, err := parseOptionalPosInt64(get(EnvParentCPUMilli), EnvParentCPUMilli)
	if err != nil {
		return Config{}, err
	}
	parentMem, hasParentMem, err := parseOptionalPosInt64(get(EnvParentMemoryMiB), EnvParentMemoryMiB)
	if err != nil {
		return Config{}, err
	}

	var parentLimits contract.ResourceVector
	if hasParentCPU && hasParentMem {
		parentLimits = contract.ResourceVector{CPUMilli: parentCPU, MemoryMiB: parentMem}
	} else {
		detected, dErr := DetectParentLimits(context.Background())
		if dErr != nil {
			return Config{}, fmt.Errorf("%w: cannot determine host parent limits (%v); set %s and %s explicitly",
				ErrInvalidConfig, dErr, EnvParentCPUMilli, EnvParentMemoryMiB)
		}
		parentLimits = detected
		if hasParentCPU {
			parentLimits.CPUMilli = min(parentLimits.CPUMilli, parentCPU)
		}
		if hasParentMem {
			parentLimits.MemoryMiB = min(parentLimits.MemoryMiB, parentMem)
		}
	}

	rawCPU := get(EnvCPUMilli)
	rawMem := get(EnvMemoryMiB)
	var cpuMilli, memMiB int64
	if rawCPU != "" || rawMem != "" || enableSet {
		// Explicit NECTERE_TURNLOOP_ENABLE=1 or explicit partial cap config:
		// when both are omitted under explicit enable, still require bounded
		// explicit caps if operator requested explicit enable without defaults,
		// EXCEPT if neither is set on default live boot (!enableSet).
		if enableSet {
			cpuMilli, err = parseRequiredPosInt64(rawCPU, EnvCPUMilli)
			if err != nil {
				return Config{}, err
			}
			memMiB, err = parseRequiredPosInt64(rawMem, EnvMemoryMiB)
			if err != nil {
				return Config{}, err
			}
		} else {
			defCaps, cErr := DefaultOperatorCapsFromParent(parentLimits)
			if cErr != nil {
				return Config{}, cErr
			}
			cpuMilli = defCaps.CPUMilli
			memMiB = defCaps.MemoryMiB
			if rawCPU != "" {
				cpuMilli, err = parseRequiredPosInt64(rawCPU, EnvCPUMilli)
				if err != nil {
					return Config{}, err
				}
			}
			if rawMem != "" {
				memMiB, err = parseRequiredPosInt64(rawMem, EnvMemoryMiB)
				if err != nil {
					return Config{}, err
				}
			}
		}
	} else {
		defCaps, cErr := DefaultOperatorCapsFromParent(parentLimits)
		if cErr != nil {
			return Config{}, cErr
		}
		cpuMilli = defCaps.CPUMilli
		memMiB = defCaps.MemoryMiB
	}

	allowDisjointExchange, err := parseOptionalBool(get(EnvAllowDisjointExchange))
	if err != nil {
		return Config{}, fmt.Errorf("%w: %s: %v", ErrInvalidConfig, EnvAllowDisjointExchange, err)
	}

	mode := rawEnforcement
	if mode == "" {
		if allowPGID && runtime.GOOS != "linux" {
			mode = contract.EnforcementProcessGroupBounded
		} else {
			mode = contract.EnforcementCgroupV2SystemdBwrap
		}
	}

	var profiles map[string]contract.ResourceProfile
	if pf := get(EnvProfilesFile); pf != "" {
		loaded, lErr := loadProfilesFile(pf)
		if lErr != nil {
			return Config{}, lErr
		}
		profiles = loaded
	}

	var workspaceRoots []string
	if rawWS := get(EnvWorkspaces); rawWS != "" {
		for _, p := range filepath.SplitList(rawWS) {
			p = strings.TrimSpace(p)
			if p != "" {
				workspaceRoots = append(workspaceRoots, p)
			}
		}
	} else {
		workspaceRoots = defaultWorkspaceRoots(opts.PluginDataDir, opts.DataDir)
	}

	var localRunDefaults *brokeradapter.BoundedLocalRunDefaults
	if rawTTL := get(EnvLocalRunTTL); rawTTL != "" {
		ttl, pErr := time.ParseDuration(rawTTL)
		if pErr != nil || ttl <= 0 || ttl > MaxBoundedLocalRunTTL {
			return Config{}, fmt.Errorf("%w: %s=%q must be a duration in (0, %s]", ErrInvalidConfig, EnvLocalRunTTL, rawTTL, MaxBoundedLocalRunTTL)
		}
		now := time.Now().UTC()
		localRunDefaults = &brokeradapter.BoundedLocalRunDefaults{
			LocalRunID:   fmt.Sprintf("local-run-%s-%d", sanitizeToken(runnerID, 24), now.UnixNano()),
			AuthorizedBy: principal,
			RunExpiresAt: now.Add(ttl),
		}
	}

	cfg := Config{
		Enabled:                    true,
		ReasoningOnly:              false,
		ShadowMode:                 false,
		DataDir:                    strings.TrimSpace(opts.DataDir),
		SocketPath:                 get(EnvSocketPath),
		PoolID:                     poolID,
		PoolIncarnation:            poolInc,
		PolicyRevision:             policyRev,
		RunnerID:                   runnerID,
		OperatorPrincipal:          principal,
		HostRuntime:                hostRT,
		DriverHooksWired:           driverHooksWired,
		WiredDriverRuntimes:        wiredRuntimes,
		OperatorCaps:               contract.ResourceVector{CPUMilli: cpuMilli, MemoryMiB: memMiB},
		ParentLimits:               parentLimits,
		EnforcementMode:            mode,
		HostOS:                     runtime.GOOS,
		AllowPGIDFallback:          allowPGID,
		Profiles:                   profiles,
		DefaultProfileID:           get(EnvDefaultProfile),
		PermittedWorkspaceRoots:    workspaceRoots,
		DefaultBoundedLocalRun:     localRunDefaults,
		MaxMemberSlots:             maxSlots,
		LegacyFabricaInventoryPath: strings.TrimSpace(opts.LegacyFabricaInventoryPath),
		LegacyFabricaStateEnvPath:  strings.TrimSpace(opts.LegacyFabricaStateEnvPath),
		ComputeConfigPath:          strings.TrimSpace(opts.ComputeConfigPath),
		AllowDisjointExchange:      allowDisjointExchange,
		PublishBoardDecisions:      publishBoard,
		StarterEnabled:             starterEnabledPtr,
		DeliberationMode:           delibMode,
		StarterMemoriaMode:         starterMode,
		StarterPriorWeight:         cogitoCfg.StarterPriorWeight,
		MaxDeliberationDepth:       cogitoCfg.MaxDeliberationDepth,
		DisableDeliberation:        disableDelib,
	}
	return cfg, nil
}

// DefaultCPUOnlyProfiles returns operator-reviewed CPU/RAM-only fixed profiles
// bounded strictly within effective (zero accelerators).
func DefaultCPUOnlyProfiles(effective contract.ResourceVector) (map[string]contract.ResourceProfile, error) {
	if effective.CPUMilli <= 0 || effective.MemoryMiB <= 0 {
		return nil, fmt.Errorf("%w: effective envelope must declare positive CPU and memory", contract.ErrUnboundedEnvelope)
	}
	if len(effective.Accelerators) > 0 {
		return nil, fmt.Errorf("%w: default profiles refuse accelerator envelopes", ErrUnsupportedGPUAdvertising)
	}

	verifyCPU := min(int64(2000), effective.CPUMilli)
	verifyMem := min(int64(2048), effective.MemoryMiB)
	workerCPU := min(int64(1000), effective.CPUMilli)
	workerMem := min(int64(1024), effective.MemoryMiB)

	profiles := map[string]contract.ResourceProfile{
		DefaultVerifyProfileID: {
			ProfileID:       DefaultVerifyProfileID,
			ProfileRevision: 1,
			WorkClass:       contract.WorkClassVerification,
			Vector:          contract.ResourceVector{CPUMilli: verifyCPU, MemoryMiB: verifyMem},
			MaxRuntime:      10 * time.Minute,
			ZeroPriced:      true,
		},
		DefaultWorkerProfileID: {
			ProfileID:       DefaultWorkerProfileID,
			ProfileRevision: 1,
			WorkClass:       contract.WorkClassLeaseWorker,
			Vector:          contract.ResourceVector{CPUMilli: workerCPU, MemoryMiB: workerMem},
			MaxRuntime:      15 * time.Minute,
			ZeroPriced:      true,
		},
		DefaultReviewProfileID: {
			ProfileID:       DefaultReviewProfileID,
			ProfileRevision: 1,
			WorkClass:       contract.WorkClassVerification,
			Vector:          contract.ResourceVector{CPUMilli: workerCPU, MemoryMiB: workerMem},
			MaxRuntime:      10 * time.Minute,
			ZeroPriced:      true,
		},
	}
	for id, prof := range profiles {
		if err := prof.Validate(); err != nil {
			return nil, fmt.Errorf("%w: default profile %q invalid: %v", ErrInvalidConfig, id, err)
		}
	}
	return profiles, nil
}

// resolvedConfig holds validated, normalized startup settings ready for
// all-or-nothing Stack initialization.
type resolvedConfig struct {
	cfg                    Config
	managedCompute         bool
	turnloopDir            string
	commonsDBPath          string
	turnloopDBPath         string
	actionLedgerDBPath     string
	socketPath             string
	hostOS                 string
	enforcementMode        contract.EnforcementMode
	envelope               contract.PoolEnvelope
	profiles               map[string]contract.ResourceProfile
	defaultProfileID       string
	defaultWorkerProfileID string
	defaultReviewProfileID string
	inventoryReport        InventoryCheckReport
	wiredDriverRuntimes    []contract.RuntimeKind
	hostDriverWired        bool
}

// Validate performs complete fail-closed preflight validation without creating
// files, acquiring locks, or mutating any runtime state.
func Validate(cfg Config) (contract.PoolEnvelope, InventoryCheckReport, error) {
	res, err := resolveAndValidate(cfg)
	if err != nil {
		return contract.PoolEnvelope{}, InventoryCheckReport{}, err
	}
	return res.envelope, res.inventoryReport, nil
}

func resolveDriverWiring(cfg Config) ([]contract.RuntimeKind, bool, error) {
	if cfg.HostRuntime != "" && !cfg.HostRuntime.Valid() {
		return nil, false, fmt.Errorf("%w: invalid host_runtime %q", ErrInvalidConfig, cfg.HostRuntime)
	}
	if len(cfg.WiredDriverRuntimes) > 0 && !cfg.DriverHooksWired {
		return nil, false, fmt.Errorf("%w: wired_driver_runtimes requires driver_hooks_wired=true", ErrInvalidConfig)
	}
	if !cfg.DriverHooksWired {
		return nil, false, nil
	}

	raw := cfg.WiredDriverRuntimes
	if len(raw) == 0 {
		if cfg.HostRuntime == "" {
			return nil, false, fmt.Errorf("%w: driver_hooks_wired=true requires explicit host_runtime or wired_driver_runtimes", ErrInvalidConfig)
		}
		if cfg.HostRuntime != contract.RuntimeExec {
			raw = []contract.RuntimeKind{cfg.HostRuntime}
		}
	}

	seen := make(map[contract.RuntimeKind]struct{}, len(raw))
	wired := make([]contract.RuntimeKind, 0, len(raw))
	for _, rt := range raw {
		if !rt.Valid() {
			return nil, false, fmt.Errorf("%w: invalid wired_driver_runtime %q", ErrInvalidConfig, rt)
		}
		if rt == contract.RuntimeExec {
			continue
		}
		if _, dup := seen[rt]; !dup {
			seen[rt] = struct{}{}
			wired = append(wired, rt)
		}
	}
	slices.Sort(wired)
	hostWired := cfg.HostRuntime != "" && cfg.HostRuntime != contract.RuntimeExec && slices.Contains(wired, cfg.HostRuntime)
	return wired, hostWired, nil
}

func resolveAndValidate(cfg Config) (resolvedConfig, error) {
	if cfg.ShadowMode {
		return resolvedConfig{}, ErrShadowModeForbidden
	}
	if !cfg.Enabled && !cfg.ReasoningOnly {
		return resolvedConfig{}, ErrDisabled
	}
	if cfg.Enabled && cfg.ReasoningOnly {
		return resolvedConfig{}, fmt.Errorf("%w: ReasoningOnly cannot be combined with Enabled=true (managed compute enrollment)", ErrInvalidConfig)
	}
	if cfg.MaxMemberSlots < 0 {
		return resolvedConfig{}, fmt.Errorf("%w: max_member_slots cannot be negative", ErrInvalidConfig)
	}

	dataDir := strings.TrimSpace(cfg.DataDir)
	if dataDir == "" || !filepath.IsAbs(dataDir) {
		return resolvedConfig{}, fmt.Errorf("%w: absolute DataDir is required", ErrInvalidConfig)
	}
	cfg.DataDir = filepath.Clean(dataDir)

	if strings.TrimSpace(cfg.PoolID) == "" {
		cfg.PoolID = DefaultPoolID
	}
	if strings.TrimSpace(cfg.PoolIncarnation) == "" {
		cfg.PoolIncarnation = DefaultPoolIncarnation
	}
	if strings.TrimSpace(cfg.PolicyRevision) == "" {
		cfg.PolicyRevision = DefaultPolicyRevision
	}
	if strings.TrimSpace(cfg.RunnerID) == "" {
		cfg.RunnerID = comlinkbridge.DefaultHostLabel()
	}
	if strings.TrimSpace(cfg.OperatorPrincipal) == "" {
		cfg.OperatorPrincipal = defaultOperatorPrincipal(cfg.RunnerID)
	}

	wiredRuntimes, hostDriverWired, err := resolveDriverWiring(cfg)
	if err != nil {
		return resolvedConfig{}, err
	}

	hostOS := strings.TrimSpace(cfg.HostOS)
	if hostOS == "" && cfg.Backend != nil {
		hostOS = strings.TrimSpace(cfg.Backend.HostOS())
	}
	if hostOS == "" {
		hostOS = runtime.GOOS
	}

	turnloopDir := filepath.Join(cfg.DataDir, "turnloop")
	turnloopDBPath := strings.TrimSpace(cfg.TurnLoopDBPath)
	if turnloopDBPath == "" {
		turnloopDBPath = filepath.Join(turnloopDir, "turnloop.sqlite")
	}
	actionLedgerDBPath := strings.TrimSpace(cfg.ActionLedgerDBPath)
	if actionLedgerDBPath == "" {
		actionLedgerDBPath = filepath.Join(turnloopDir, "turnloop_actions.sqlite")
	}

	// Reasoning-only mode: every-turn Cogito/Cogitamus reasoning WITHOUT
	// enrolling local machine compute into Fabrica Commons. Still rejects
	// shadow mode, test doubles, and unsupported GPU advertising fail-closed.
	if cfg.ReasoningOnly {
		if cfg.EnforcementMode == contract.EnforcementTestDouble {
			return resolvedConfig{}, fmt.Errorf("%w: enforcement_mode=%s", ErrProductionTestDoubleForbidden, cfg.EnforcementMode)
		}
		if cfg.Backend != nil && cfg.Backend.Mode() == contract.EnforcementTestDouble {
			return resolvedConfig{}, fmt.Errorf("%w: backend mode=%s", ErrProductionTestDoubleForbidden, cfg.Backend.Mode())
		}
		if err := ValidateCPUOnlyVectors(cfg.OperatorCaps, cfg.ParentLimits); err != nil {
			return resolvedConfig{}, err
		}
		return resolvedConfig{
			cfg:                 cfg,
			managedCompute:      false,
			turnloopDir:         turnloopDir,
			turnloopDBPath:      turnloopDBPath,
			actionLedgerDBPath:  actionLedgerDBPath,
			hostOS:              hostOS,
			inventoryReport:     InventoryCheckReport{CPUOnlyVerified: true},
			wiredDriverRuntimes: wiredRuntimes,
			hostDriverWired:     hostDriverWired,
		}, nil
	}

	mode := cfg.EnforcementMode
	if mode == "" {
		if cfg.Backend != nil {
			mode = cfg.Backend.Mode()
		} else {
			mode = contract.EnforcementCgroupV2SystemdBwrap
		}
	}
	if mode == contract.EnforcementTestDouble {
		return resolvedConfig{}, fmt.Errorf("%w: enforcement_mode=%s", ErrProductionTestDoubleForbidden, mode)
	}
	if cfg.Backend != nil && cfg.Backend.Mode() == contract.EnforcementTestDouble {
		return resolvedConfig{}, fmt.Errorf("%w: backend mode=%s", ErrProductionTestDoubleForbidden, cfg.Backend.Mode())
	}
	if cfg.Backend != nil && cfg.Backend.Mode() != mode {
		return resolvedConfig{}, fmt.Errorf("%w: config enforcement_mode %s != backend mode %s", ErrInvalidConfig, mode, cfg.Backend.Mode())
	}
	if err := contract.CheckEnforcementAllowed(mode, hostOS, cfg.AllowPGIDFallback); err != nil {
		return resolvedConfig{}, fmt.Errorf("%w: %w", supervisor.ErrUnsupportedEnforcement, err)
	}

	// Hard fail-closed CPU/RAM-only enforcement: zero unsupported GPU advertising.
	if err := ValidateCPUOnlyVectors(cfg.OperatorCaps, cfg.ParentLimits); err != nil {
		return resolvedConfig{}, err
	}
	env, err := contract.DerivePoolEnvelope(cfg.PoolID, cfg.PoolIncarnation, cfg.OperatorCaps, cfg.ParentLimits)
	if err != nil {
		return resolvedConfig{}, err
	}

	var profiles map[string]contract.ResourceProfile
	if len(cfg.Profiles) == 0 {
		profiles, err = DefaultCPUOnlyProfiles(env.Effective)
		if err != nil {
			return resolvedConfig{}, err
		}
	} else {
		profiles = maps.Clone(cfg.Profiles)
	}
	if err := ValidateCPUOnlyProfiles(profiles, env.Effective); err != nil {
		return resolvedConfig{}, err
	}

	defaultProfID := strings.TrimSpace(cfg.DefaultProfileID)
	if defaultProfID == "" {
		if _, ok := profiles[DefaultVerifyProfileID]; ok {
			defaultProfID = DefaultVerifyProfileID
		} else {
			keys := make([]string, 0, len(profiles))
			for k := range profiles {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			defaultProfID = keys[0]
		}
	}
	if _, ok := profiles[defaultProfID]; !ok {
		return resolvedConfig{}, fmt.Errorf("%w: default_profile_id %q not found in profiles", ErrInvalidConfig, defaultProfID)
	}

	workerProfID := strings.TrimSpace(cfg.DefaultWorkerProfileID)
	if workerProfID == "" {
		if _, ok := profiles[DefaultWorkerProfileID]; ok {
			workerProfID = DefaultWorkerProfileID
		} else {
			workerProfID = defaultProfID
		}
	}
	if _, ok := profiles[workerProfID]; !ok {
		return resolvedConfig{}, fmt.Errorf("%w: default_worker_profile_id %q not found in profiles", ErrInvalidConfig, workerProfID)
	}

	reviewProfID := strings.TrimSpace(cfg.DefaultReviewProfileID)
	if reviewProfID == "" {
		if _, ok := profiles[DefaultReviewProfileID]; ok {
			reviewProfID = DefaultReviewProfileID
		} else {
			reviewProfID = defaultProfID
		}
	}
	if _, ok := profiles[reviewProfID]; !ok {
		return resolvedConfig{}, fmt.Errorf("%w: default_review_profile_id %q not found in profiles", ErrInvalidConfig, reviewProfID)
	}

	if len(cfg.PermittedWorkspaceRoots) == 0 {
		return resolvedConfig{}, fmt.Errorf("%w: at least one absolute PermittedWorkspaceRoot is required (set %s)", ErrInvalidConfig, EnvWorkspaces)
	}
	cleanRoots := make([]string, 0, len(cfg.PermittedWorkspaceRoots))
	seenRoots := make(map[string]struct{}, len(cfg.PermittedWorkspaceRoots))
	for _, root := range cfg.PermittedWorkspaceRoots {
		r := strings.TrimSpace(root)
		if r == "" || !filepath.IsAbs(r) {
			return resolvedConfig{}, fmt.Errorf("%w: permitted workspace root %q must be an absolute path", ErrInvalidConfig, root)
		}
		clean := filepath.Clean(r)
		if _, dup := seenRoots[clean]; !dup {
			seenRoots[clean] = struct{}{}
			cleanRoots = append(cleanRoots, clean)
		}
	}
	cfg.PermittedWorkspaceRoots = cleanRoots

	if cfg.DefaultBoundedLocalRun != nil {
		if strings.TrimSpace(cfg.DefaultBoundedLocalRun.LocalRunID) == "" ||
			strings.TrimSpace(cfg.DefaultBoundedLocalRun.AuthorizedBy) == "" ||
			cfg.DefaultBoundedLocalRun.RunExpiresAt.IsZero() {
			return resolvedConfig{}, fmt.Errorf("%w: DefaultBoundedLocalRun requires non-empty LocalRunID, AuthorizedBy, and RunExpiresAt", ErrInvalidConfig)
		}
	}

	commonsDBPath := strings.TrimSpace(cfg.CommonsDBPath)
	if commonsDBPath == "" {
		commonsDBPath = filepath.Join(turnloopDir, "commons.sqlite")
	}

	socketPath := strings.TrimSpace(cfg.SocketPath)
	if socketPath != "" {
		if !filepath.IsAbs(socketPath) {
			return resolvedConfig{}, fmt.Errorf("%w: socket_path %q must be absolute", ErrInvalidConfig, socketPath)
		}
		socketPath = filepath.Clean(socketPath)
		if len(socketPath) > maxUnixSocketPathLen {
			return resolvedConfig{}, fmt.Errorf("%w: socket_path %q length %d exceeds safe Unix socket limit (%d)", ErrInvalidConfig, socketPath, len(socketPath), maxUnixSocketPathLen)
		}
	}

	invReport, err := ValidateInventoryNonOverlap(cfg, mode, env, commonsDBPath)
	if err != nil {
		return resolvedConfig{}, err
	}

	return resolvedConfig{
		cfg:                    cfg,
		managedCompute:         true,
		turnloopDir:            turnloopDir,
		commonsDBPath:          commonsDBPath,
		turnloopDBPath:         turnloopDBPath,
		actionLedgerDBPath:     actionLedgerDBPath,
		socketPath:             socketPath,
		hostOS:                 hostOS,
		enforcementMode:        mode,
		envelope:               env,
		profiles:               profiles,
		defaultProfileID:       defaultProfID,
		defaultWorkerProfileID: workerProfID,
		defaultReviewProfileID: reviewProfID,
		inventoryReport:        invReport,
		wiredDriverRuntimes:    wiredRuntimes,
		hostDriverWired:        hostDriverWired,
	}, nil
}

func loadProfilesFile(path string) (map[string]contract.ResourceProfile, error) {
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("%w: %s %q must be an absolute path", ErrInvalidConfig, EnvProfilesFile, path)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("%w: read %s %q: %v", ErrInvalidConfig, EnvProfilesFile, path, err)
	}
	var profiles map[string]contract.ResourceProfile
	if err := json.Unmarshal(raw, &profiles); err != nil {
		return nil, fmt.Errorf("%w: parse %s %q: %v", ErrInvalidConfig, EnvProfilesFile, path, err)
	}
	if len(profiles) == 0 {
		return nil, fmt.Errorf("%w: %s %q defines zero profiles", ErrInvalidConfig, EnvProfilesFile, path)
	}
	return profiles, nil
}

func defaultWorkspaceRoots(pluginDataDir, dataDir string) []string {
	roots := comlinkbridge.RepoSearchRootsFromEnv()
	if p := strings.TrimSpace(pluginDataDir); p != "" && filepath.IsAbs(p) {
		wtRoot := filepath.Join(filepath.Clean(p), "worktrees")
		if !slices.Contains(roots, wtRoot) {
			roots = append(roots, wtRoot)
		}
	}
	if len(roots) == 0 {
		if d := strings.TrimSpace(dataDir); d != "" && filepath.IsAbs(d) {
			roots = append(roots, filepath.Clean(d))
		}
	}
	return roots
}

func defaultOperatorPrincipal(runnerID string) string {
	if u, err := user.Current(); err == nil && strings.TrimSpace(u.Username) != "" {
		return "local:" + sanitizeToken(u.Username, 32)
	}
	if s := strings.TrimSpace(os.Getenv("USER")); s != "" {
		return "local:" + sanitizeToken(s, 32)
	}
	return "local:" + sanitizeToken(runnerID, 32)
}

// ParseRuntimeKind maps a supported TurnLoop host kind string or built-in
// harness alias to a canonical Catena RuntimeKind. Returns ("", false) for
// unrecognized or meta-host ("agent-plugins") values so callers never
// fabricate DriverHooksWired.
func ParseRuntimeKind(hk string) (contract.RuntimeKind, bool) {
	switch strings.ToLower(strings.TrimSpace(hk)) {
	case "claude", "claude-code", "claude_code", "claude-cli":
		return contract.RuntimeClaude, true
	case "codex", "openai-codex":
		return contract.RuntimeCodex, true
	case "cursor", "cursor-cli", "cursor-agent":
		return contract.RuntimeCursor, true
	case "opencode", "opencode-cli":
		return contract.RuntimeOpenCode, true
	case "vertex-maas", "vertexmaas", "vertex_maas", "vertex-ai-maas":
		return contract.RuntimeVertexMaaS, true
	case "antigravity", "agy", strings.ToLower(activeconv.AntigravityHostID):
		return contract.RuntimeAntigravity, true
	case "exec":
		return contract.RuntimeExec, true
	default:
		return "", false
	}
}

// HostKindToRuntime maps a host kind string to its canonical RuntimeKind,
// conservatively defaulting to RuntimeAntigravity when unrecognized.
func HostKindToRuntime(hk string) contract.RuntimeKind {
	if rt, ok := ParseRuntimeKind(hk); ok {
		return rt
	}
	return contract.RuntimeAntigravity
}

func hostKindToRuntime(hk string) contract.RuntimeKind {
	return HostKindToRuntime(hk)
}

func parseOptionalBool(raw string) (bool, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	switch s {
	case "", "0", "false", "no", "off":
		return false, nil
	case "1", "true", "yes", "on":
		return true, nil
	default:
		return false, fmt.Errorf("invalid boolean %q (want true|false|1|0)", raw)
	}
}

func parseRequiredPosInt64(raw, envName string) (int64, error) {
	if raw == "" {
		return 0, fmt.Errorf("%w: %s is required and must be a positive integer", contract.ErrUnboundedEnvelope, envName)
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("%w: %s=%q must be a positive integer", contract.ErrUnboundedEnvelope, envName, raw)
	}
	return v, nil
}

func parseOptionalPosInt64(raw, envName string) (int64, bool, error) {
	if raw == "" {
		return 0, false, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v <= 0 {
		return 0, false, fmt.Errorf("%w: %s=%q must be a positive integer", ErrInvalidConfig, envName, raw)
	}
	return v, true, nil
}

func sanitizeToken(raw string, maxLen int) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "local"
	}
	var b strings.Builder
	for i := 0; i < len(raw) && b.Len() < maxLen; i++ {
		c := raw[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-_")
	if out == "" {
		return "local"
	}
	return out
}

func resolveStarterMemoriaConfigEnv(raw string, fariMode taperpolicy.ModelMode) (taperpolicy.ModelMode, *bool, error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed != "" {
		switch trimmed {
		case "active":
			v := true
			return taperpolicy.ModelModeActive, &v, nil
		case "shadow":
			v := false
			return taperpolicy.ModelModeShadow, &v, nil
		default:
			v, err := parseOptionalBool(trimmed)
			if err != nil {
				return "", nil, err
			}
			if v {
				return taperpolicy.ModelModeActive, &v, nil
			}
			return taperpolicy.ModelModeOff, &v, nil
		}
	}
	if fariMode == "" {
		fariMode = taperpolicy.ModelModeActive
	}
	if fariMode != taperpolicy.ModelModeActive {
		v := false
		return fariMode, &v, nil
	}
	return fariMode, nil, nil
}
