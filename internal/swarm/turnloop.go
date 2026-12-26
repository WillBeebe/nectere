package swarm

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	turnloopruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
)

// Sentinel errors returned by Manager's native turn-loop integration.
var (
	ErrTurnLoopDisabled         = errors.New("swarm/turnloop: native turn-loop is not enabled on this Manager")
	ErrTurnLoopAlreadyEnabled   = errors.New("swarm/turnloop: native turn-loop is already enabled on this Manager")
	ErrTurnLoopFaultInjected    = errors.New("swarm/turnloop: injected visibility-boundary fault")
	ErrTurnLoopInvalidConfig    = errors.New("swarm/turnloop: invalid turn-loop configuration")
	ErrTurnLoopSwarmInactive    = fmt.Errorf("swarm/turnloop: %w", turnloopruntime.ErrSwarmInactive)
	ErrTurnLoopRecursionGuarded = errors.New("swarm/turnloop: recursive re-entry suppressed during actuation")
)

const (
	defaultTurnLoopPoolID         = "local-default"
	defaultTurnLoopProfileID      = "local-worker-default"
	defaultTurnLoopReviewProfile  = "local-review-default"
	defaultTurnLoopCPUMilli       = int64(1000)
	defaultTurnLoopMemMiB         = int64(1024)
	defaultTurnLoopSessionPrefix  = "mgr-session"
	defaultTurnLoopHookTimeout    = 30 * time.Second
	defaultTurnLoopMaxAutoSpawn   = 64
	defaultTurnLoopActionLedgerDB = "turnloop_actions.sqlite"
)

// TurnLoopFaultHooks exposes deterministic interruption points on BOTH sides of
// the Manager actuator visibility boundary alongside runtime.FaultHooks so tests
// can prove crash/retry recovery converges to one consistent result.
type TurnLoopFaultHooks struct {
	// Runtime faults pass straight through to internal/turnloop/runtime.Service.
	Runtime *turnloopruntime.FaultHooks

	// BeforeActuatorCommit fires AFTER the Manager action ledger records an
	// in-flight intent with deterministic entity IDs and strictly BEFORE the
	// Manager state mutation becomes visible (SpawnMemberBatch, ClaimTask,
	// SplitTask, SwitchModel, KillMember, PostBoard).
	BeforeActuatorCommit func(ctx context.Context, swarmID, decisionID string, action contract.Action) error

	// AfterActuatorVisibleBeforeLedger fires strictly AFTER the Manager state
	// mutation has become visible on liveSwarm/Manager and BEFORE the Manager
	// action ledger seals the settled ActionResult row.
	AfterActuatorVisibleBeforeLedger func(ctx context.Context, swarmID, decisionID string, action contract.Action, res contract.ActionResult) error

	// AfterLedgerBeforeReturn fires strictly AFTER the Manager action ledger
	// durably seals the settled ActionResult and BEFORE ExecuteAction returns
	// to runtime.Service (simulating a lost reply).
	AfterLedgerBeforeReturn func(ctx context.Context, swarmID, decisionID string, action contract.Action, res contract.ActionResult) error
}

// TurnLoopConfig configures Manager.EnableTurnLoop (the production bootstrap
// seam consumed by cmd/dag-runner / i_bootstrap and tests).
type TurnLoopConfig struct {
	// DBPath is the durable SQLite WAL path for runtime.Service's outbox.
	// Defaults to filepath.Join(m.dataDir, "turnloop.sqlite").
	DBPath string

	// ActionLedgerPath is the durable SQLite WAL path for Manager-owned action
	// idempotency records. Defaults to filepath.Join(filepath.Dir(DBPath), "turnloop_actions.sqlite").
	ActionLedgerPath string

	// PoolOwner optionally binds a live contract.PoolOwner (such as i_admit's
	// *admission.Coordinator or Package F's *commons.Service). When nil,
	// Manager derives a bounded explicit local capacity envelope from
	// DefaultPoolEnvelope (or MaxMemberSlots * DefaultTaskVector) and never
	// infers capacity from free-memory samples.
	PoolOwner contract.PoolOwner

	// PoolID identifies the local managed pool. Defaults to "local-default".
	PoolID string

	// SessionIncarnation pins this daemon/manager process incarnation for
	// monotonic stream keys. Defaults to a deterministic boot-scoped ID.
	SessionIncarnation string

	// HostRuntime declares the primary host model driver mounted on Manager.ls
	// (e.g. antigravity, claude, codex, cursor, opencode). When empty, Manager
	// detects it conservatively (defaulting to antigravity with honest gaps).
	HostRuntime contract.RuntimeKind

	// DriverHooksWired indicates whether the mounted HostRuntime driver adapter
	// delivers real Go driver-level turn boundaries (ModeDriver) for spawned
	// RoleWorker and RoleVerifier sessions rather than relying only on
	// interactive hooks / Manager MCP boundaries. Interactive RoleCoordinator
	// sessions stay ModeHookInteractive (CoverageGap=true) unless explicitly
	// registered via RegisterRuntimeCoverage.
	DriverHooksWired bool

	// MaxMemberSlots caps active + starting non-coordinator member slots for
	// turn-loop decisions. Defaults to Manager.maxLocalActiveLimit() (clamped to
	// HardMaxLocalActive). When explicitly raised above m.maxLocalActive within
	// HardMaxLocalActive, Manager aligns its local-active cap so dispatch honors
	// the configured concurrency ceiling (e.g. 65 for the 5+60 fixture).
	MaxMemberSlots int

	// MaxAutoSpawnPerBatch caps workers/reviewers spawned in a single action.
	// Defaults to 64 (and never exceeds MaxBatchSpawnMembers).
	MaxAutoSpawnPerBatch int

	// Explicit local profile defaults used when PoolOwner profiles or task
	// annotations do not override them.
	DefaultProfileID       string
	DefaultReviewProfileID string
	DefaultTaskVector      contract.ResourceVector
	DefaultReviewVector    contract.ResourceVector
	DefaultPoolEnvelope    *contract.ResourceVector

	// Clock supplies UTC wall time and boot-scoped monotonic elapsed time.
	Clock contract.Clock

	// ActorRole sets the authority role enforced by i_loop. Defaults to
	// contract.RoleCoordinator.
	ActorRole contract.MemberRole

	// Optional Package B/C/D/E/H overrides forwarded directly into i_loop.
	ContentionPolicy     *contract.ContentionPolicy
	CogitoEvaluator      contract.CogitoEvaluator
	Coverage             *cogito.CoverageRegistry
	Evaluator            contract.NativeLoopEvaluator
	EligibilityProber    contract.EligibilityProber
	WorkforceArbitrator  contract.WorkforceArbitrator
	GraphValidator       contract.GraphMutationValidator
	InferenceModel       collective.InferenceModel
	Evidence             *evidence.Store
	Authorizer           turnloopruntime.ActionAuthorizer
	StarterBundle        *startermemoria.StarterBundle
	StarterEnv           *startermemoria.CompatEnv
	StarterBlendConfig   *startermemoria.BlendConfig
	StarterLocalCounts   collective.StarterLocalCountsFunc
	StarterEnabled       *bool
	PolicyVersion        string
	MinConfidence        float64
	InferenceTimeout     time.Duration
	ChallengeDeadline    time.Duration
	MaxDeliberationDepth int
	MaxRebases           int
	DisableCoalescing    bool
	DisableDeliberation  bool
	ProbeAllWakes        bool
	OnGap                func(ctx context.Context, notice cogito.GapNotice)

	// OnDecision receives a redacted, public-safe evidence.TurnDetail after each
	// committed decision so internal/server can push SSE updates to AuxPane
	// without polling or touching private state.
	OnDecision func(swarmID string, detail evidence.TurnDetail)

	// PublishBoardDecisions, when true, appends a strictly redacted system
	// decision card summary onto the swarm board (never triggering recursion).
	PublishBoardDecisions bool

	// DisableAutoHooks disables automatic lifecycle hook invocation when true
	// (useful for deterministic step-by-step replay tests). Default false means
	// real Manager lifecycle paths invoke i_loop automatically.
	DisableAutoHooks bool

	// Faults injects deterministic pre/post-visibility faults for recovery tests.
	Faults *TurnLoopFaultHooks
}

// RuntimeCoverageEntry enumerates truthful per-runtime turn boundary coverage
// and explicit missing boundaries for operators, i_bootstrap, and tests.
type RuntimeCoverageEntry struct {
	Runtime           contract.RuntimeKind          `json:"runtime"`
	Role              contract.MemberRole           `json:"role"`
	AdapterMode       cogito.AdapterMode            `json:"adapter_mode"`
	Status            contract.DriverCoverageStatus `json:"status"`
	WiredBoundaries   []string                      `json:"wired_boundaries,omitempty"`
	MissingBoundaries []string                      `json:"missing_boundaries,omitempty"`
}

type swarmTurnLoopState struct {
	workforceRev     uint64
	workforceFP      string
	demandRev        uint64
	desiredTarget    *int
	poolRev          uint64
	poolFP           string
	quotaRev         uint64
	quotaFP          string
	starting         int
	drainingMembers  map[string]bool
	yielded          bool
	lastYieldTag     string
	lastContractTag  string
	withinScope      *bool
	quotaOverride    *contract.QuotaSnapshot
	memoryPin        *contract.MemoriaPin
	candidateSplits  []contract.SplitSpec
	candidateMerges  []contract.MergeSpec
	profileContext   *cogito.StreamProfileContext
	dispatchedReview map[string]int // "task:gen" -> count of dispatched assigned witnesses
	// dispatchedWitness records "task:gen:witness" so one assigned witness is
	// dispatched at most once per task generation by this controller.
	dispatchedWitness map[string]bool
	// deferredWitness records "task:gen:witness" when ReportWork suppressed the
	// direct local verifier wake because TurnLoop was active, so snapshot
	// building knows that witness has not yet been notified for task@gen even
	// if it is currently MemberStateWorking on an earlier task.
	deferredWitness map[string]bool
	// invokedHelpers records "decisionID|actionID" -> exec helper name so
	// post-visibility retries before ledger seal never double-wake an exec helper.
	invokedHelpers          map[string]string
	waitSinceBoot           map[string]time.Duration
	lastAgingTrig           time.Duration
	expandGateAnchorUTC     time.Time
	expandGraceDeadline     time.Time
	expandGraceTimerDue     time.Time
	expandGraceLastEarlyUTC time.Time
	expandGraceEarlyStreak  int
	expandGracePending      bool
	expandGraceTimer        *time.Timer
	expandGraceGen          uint64
}

type defaultManagerClock struct {
	start  time.Time
	bootID string
}

func newDefaultManagerClock(incarnation string) contract.Clock {
	id := strings.TrimSpace(incarnation)
	if id == "" {
		id = defaultTurnLoopSessionPrefix
	}
	return defaultManagerClock{
		start:  time.Now(),
		bootID: "boot-" + sanitizeTurnLoopToken(id, 32),
	}
}

func (c defaultManagerClock) Now() time.Time             { return time.Now().UTC() }
func (c defaultManagerClock) NowUTC() time.Time          { return time.Now().UTC() }
func (c defaultManagerClock) BootID() string             { return c.bootID }
func (c defaultManagerClock) BootElapsed() time.Duration { return time.Since(c.start) }

// TurnLoopController binds a live *Manager to accepted Package I runtime.Service
// (i_loop) with real live snapshots, normalized turn/between-turn events,
// authorized Manager actuation, Manager-owned durable action idempotency, safe
// graph revision validation, and redacted decision publication.
type TurnLoopController struct {
	mgr      *Manager
	cfg      TurnLoopConfig
	clk      contract.Clock
	poolID   string
	incID    string
	hostRT   contract.RuntimeKind
	svc      *turnloopruntime.Service
	ledger   *managerActionLedger
	coverage *cogito.CoverageRegistry

	mu            sync.Mutex
	swarms        map[string]*swarmTurnLoopState
	poolOverride  *contract.PoolCapacitySnapshot
	poolOverRev   uint64
	adapters      map[contract.TurnStreamKey]cogito.RuntimeAdapter
	actuating     map[string]int // per-swarm recursion guard depth
	lastBoardPub  map[string]string
	lastRateLimit map[string]time.Time
	closed        atomic.Bool

	// streamLocksMu is a strict leaf lock protecting streamLocks lookup/insert.
	// Each *sync.Mutex serializes {LookupTurnObservation -> NextStreamMonotonicSeq
	// -> Adapt/build -> ObserveTurnWithResult/TriggerNonTurn} for one TurnStreamKey
	// across ObserveDriverEvent, ObserveLogicalTurn, and TriggerBetweenTurnEvent.
	streamLocksMu sync.Mutex
	streamLocks   map[contract.TurnStreamKey]*sync.Mutex

	// Bounded FIFO background ingestion for non-blocking harness.TurnEventSink callbacks.
	ingestCh            chan driverIngestItem
	ingestStop          chan struct{}
	ingestCancel        context.CancelFunc
	ingestWG            sync.WaitGroup
	droppedDriverEvents atomic.Uint64

	// Cancellable background execution for elastic-expand startup grace wake timers.
	graceCtx    context.Context
	graceCancel context.CancelFunc
	graceWG     sync.WaitGroup
}

// EnableTurnLoop initializes and attaches the production native reasoning loop
// controller to m, runs startup SQLite WAL outbox recovery across any
// interrupted prior decisions, and exposes read-only redacted decision/metrics
// APIs on m.
//
// This is the primary bootstrap seam for cmd/dag-runner (i_bootstrap).
func (m *Manager) EnableTurnLoop(ctx context.Context, cfg TurnLoopConfig) (*TurnLoopController, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: nil Manager", ErrTurnLoopInvalidConfig)
	}
	if m.closing.Load() {
		return nil, fmt.Errorf("%w: Manager is closing", ErrTurnLoopDisabled)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	normCfg, err := m.normalizeTurnLoopConfig(cfg)
	if err != nil {
		return nil, err
	}

	ledger, err := openManagerActionLedger(ctx, normCfg.ActionLedgerPath)
	if err != nil {
		return nil, fmt.Errorf("open manager action ledger: %w", err)
	}

	ingestCtx, ingestCancel := context.WithCancel(context.Background())
	graceCtx, graceCancel := context.WithCancel(context.Background())
	ctrl := &TurnLoopController{
		mgr:           m,
		cfg:           normCfg,
		clk:           normCfg.Clock,
		poolID:        normCfg.PoolID,
		incID:         normCfg.SessionIncarnation,
		hostRT:        normCfg.HostRuntime,
		ledger:        ledger,
		coverage:      normCfg.Coverage,
		swarms:        make(map[string]*swarmTurnLoopState),
		adapters:      make(map[contract.TurnStreamKey]cogito.RuntimeAdapter),
		actuating:     make(map[string]int),
		lastBoardPub:  make(map[string]string),
		lastRateLimit: make(map[string]time.Time),
		streamLocks:   make(map[contract.TurnStreamKey]*sync.Mutex),
		ingestCh:      make(chan driverIngestItem, 512),
		ingestStop:    make(chan struct{}),
		ingestCancel:  ingestCancel,
		graceCtx:      graceCtx,
		graceCancel:   graceCancel,
	}

	var rtFaults *turnloopruntime.FaultHooks
	if normCfg.Faults != nil {
		rtFaults = normCfg.Faults.Runtime
	}

	prober := normCfg.EligibilityProber
	if prober == nil {
		prober = ctrl
	}
	starterOn := starterMemoriaEnabled()
	if normCfg.StarterEnabled != nil {
		starterOn = *normCfg.StarterEnabled
	}
	starterBundle := normCfg.StarterBundle
	if starterOn && starterBundle == nil {
		if m.memory != nil && m.memory.starterBundle != nil {
			starterBundle = m.memory.starterBundle
		} else if b, bErr := startermemoria.LoadEmbeddedStarterBundle(); bErr == nil {
			starterBundle = b
		}
	}

	svc, err := turnloopruntime.OpenService(ctx, turnloopruntime.Config{
		DBPath:               normCfg.DBPath,
		StateProvider:        ctrl,
		Actuator:             ctrl,
		SwarmLister:          ctrl,
		PoolOwner:            normCfg.PoolOwner,
		Clock:                normCfg.Clock,
		ActorRole:            normCfg.ActorRole,
		ContentionPolicy:     normCfg.ContentionPolicy,
		CogitoEvaluator:      normCfg.CogitoEvaluator,
		Coverage:             normCfg.Coverage,
		Evaluator:            normCfg.Evaluator,
		EligibilityProber:    prober,
		WorkforceArbitrator:  normCfg.WorkforceArbitrator,
		GraphValidator:       normCfg.GraphValidator,
		InferenceModel:       normCfg.InferenceModel,
		Evidence:             normCfg.Evidence,
		Authorizer:           ctrl,
		StarterBundle:        starterBundle,
		StarterEnv:           normCfg.StarterEnv,
		StarterBlendConfig:   normCfg.StarterBlendConfig,
		StarterLocalCounts:   normCfg.StarterLocalCounts,
		StarterEnabled:       starterOn,
		PolicyVersion:        normCfg.PolicyVersion,
		MinConfidence:        normCfg.MinConfidence,
		InferenceTimeout:     normCfg.InferenceTimeout,
		ChallengeDeadline:    normCfg.ChallengeDeadline,
		MaxDeliberationDepth: normCfg.MaxDeliberationDepth,
		DisableDeliberation:  normCfg.DisableDeliberation,
		ProbeAllWakes:        normCfg.ProbeAllWakes,
		MaxRebases:           normCfg.MaxRebases,
		DisableCoalescing:    normCfg.DisableCoalescing,
		OnGap:                normCfg.OnGap,
		Faults:               rtFaults,
	})
	if err != nil {
		ingestCancel()
		graceCancel()
		_ = ledger.Close()
		return nil, fmt.Errorf("open turnloop runtime service: %w", err)
	}
	ctrl.svc = svc
	if evStore := svc.Evidence(); evStore != nil {
		var blendOpts []startermemoria.BlendConfig
		if normCfg.StarterBlendConfig != nil {
			blendOpts = append(blendOpts, *normCfg.StarterBlendConfig)
		}
		st := buildStarterMemoriaStatusForEvidence(starterOn, starterBundle, nil, experience.DualPin{}, normCfg.Clock.NowUTC(), blendOpts...)
		_, _ = evStore.RecordStarterMemoriaStatus(ctx, st)
	}

	if !m.turnLoop.CompareAndSwap(nil, ctrl) {
		ingestCancel()
		graceCancel()
		_ = svc.Close()
		_ = ledger.Close()
		return nil, ErrTurnLoopAlreadyEnabled
	}

	// Align local active ceiling when operator/bootstrap explicitly configures
	// a higher bounded member-slot envelope (e.g. 65 for Revision 5 §1.1).
	if normCfg.MaxMemberSlots > m.maxLocalActiveLimit() && normCfg.MaxMemberSlots <= HardMaxLocalActive {
		m.maxLocalActive.Store(int64(normCfg.MaxMemberSlots))
	}

	// Reconcile any incomplete durable outbox decisions left by a prior crash.
	if _, recErr := svc.RecoverAll(ctx); recErr != nil {
		// Recovery errors on startup should not leave an unattached leaked controller.
		m.turnLoop.CompareAndSwap(ctrl, nil)
		ingestCancel()
		graceCancel()
		_ = svc.Close()
		_ = ledger.Close()
		return nil, fmt.Errorf("recover turnloop outbox on startup: %w", recErr)
	}

	ctrl.startDriverIngestLoop(ingestCtx)
	m.syncActiveConvsIndex()

	return ctrl, nil
}

func (m *Manager) normalizeTurnLoopConfig(cfg TurnLoopConfig) (TurnLoopConfig, error) {
	if strings.TrimSpace(cfg.DBPath) == "" {
		if strings.TrimSpace(m.dataDir) == "" {
			return TurnLoopConfig{}, fmt.Errorf("%w: DBPath is required when Manager dataDir is empty", ErrTurnLoopInvalidConfig)
		}
		cfg.DBPath = filepath.Join(m.dataDir, "turnloop.sqlite")
	}
	if strings.TrimSpace(cfg.ActionLedgerPath) == "" {
		cfg.ActionLedgerPath = filepath.Join(filepath.Dir(cfg.DBPath), defaultTurnLoopActionLedgerDB)
	}
	if strings.TrimSpace(cfg.PoolID) == "" {
		cfg.PoolID = defaultTurnLoopPoolID
	}
	if strings.TrimSpace(cfg.SessionIncarnation) == "" {
		cfg.SessionIncarnation = fmt.Sprintf("%s-%d", defaultTurnLoopSessionPrefix, time.Now().UTC().UnixNano())
	}
	if cfg.Clock == nil {
		cfg.Clock = newDefaultManagerClock(cfg.SessionIncarnation)
	}
	if cfg.ActorRole == "" {
		cfg.ActorRole = contract.RoleCoordinator
	} else if !cfg.ActorRole.Valid() {
		return TurnLoopConfig{}, fmt.Errorf("%w: invalid actor_role %q", ErrTurnLoopInvalidConfig, cfg.ActorRole)
	}
	if cfg.MaxMemberSlots < 0 {
		return TurnLoopConfig{}, fmt.Errorf("%w: max_member_slots cannot be negative", ErrTurnLoopInvalidConfig)
	}
	if cfg.MaxMemberSlots > HardMaxLocalActive {
		return TurnLoopConfig{}, fmt.Errorf("%w: max_member_slots %d exceeds hard limit %d", ErrTurnLoopInvalidConfig, cfg.MaxMemberSlots, HardMaxLocalActive)
	}
	if cfg.MaxAutoSpawnPerBatch <= 0 {
		cfg.MaxAutoSpawnPerBatch = defaultTurnLoopMaxAutoSpawn
	}
	if cfg.MaxAutoSpawnPerBatch > MaxBatchSpawnMembers {
		cfg.MaxAutoSpawnPerBatch = MaxBatchSpawnMembers
	}
	if strings.TrimSpace(cfg.DefaultProfileID) == "" {
		cfg.DefaultProfileID = defaultTurnLoopProfileID
	}
	if strings.TrimSpace(cfg.DefaultReviewProfileID) == "" {
		cfg.DefaultReviewProfileID = defaultTurnLoopReviewProfile
	}
	if cfg.DefaultTaskVector.CPUMilli == 0 && cfg.DefaultTaskVector.MemoryMiB == 0 {
		cfg.DefaultTaskVector = contract.ResourceVector{
			CPUMilli:  defaultTurnLoopCPUMilli,
			MemoryMiB: defaultTurnLoopMemMiB,
		}
	}
	if err := cfg.DefaultTaskVector.Validate(); err != nil || cfg.DefaultTaskVector.CPUMilli <= 0 || cfg.DefaultTaskVector.MemoryMiB <= 0 {
		return TurnLoopConfig{}, fmt.Errorf("%w: invalid default_task_vector", ErrTurnLoopInvalidConfig)
	}
	if cfg.DefaultReviewVector.CPUMilli == 0 && cfg.DefaultReviewVector.MemoryMiB == 0 {
		cfg.DefaultReviewVector = cfg.DefaultTaskVector.Clone()
	}
	if err := cfg.DefaultReviewVector.Validate(); err != nil || cfg.DefaultReviewVector.CPUMilli <= 0 || cfg.DefaultReviewVector.MemoryMiB <= 0 {
		return TurnLoopConfig{}, fmt.Errorf("%w: invalid default_review_vector", ErrTurnLoopInvalidConfig)
	}
	if cfg.DefaultPoolEnvelope != nil {
		if err := cfg.DefaultPoolEnvelope.Validate(); err != nil || cfg.DefaultPoolEnvelope.CPUMilli <= 0 || cfg.DefaultPoolEnvelope.MemoryMiB <= 0 {
			return TurnLoopConfig{}, fmt.Errorf("%w: invalid default_pool_envelope", ErrTurnLoopInvalidConfig)
		}
	}
	if cfg.HostRuntime == "" {
		cfg.HostRuntime = detectManagerHostRuntime(m)
	} else if !cfg.HostRuntime.Valid() {
		return TurnLoopConfig{}, fmt.Errorf("%w: invalid host_runtime %q", ErrTurnLoopInvalidConfig, cfg.HostRuntime)
	}
	if cfg.Coverage == nil {
		cfg.Coverage = buildManagerCoverageRegistry(cfg.HostRuntime, cfg.DriverHooksWired)
	}
	return cfg, nil
}

// DisableTurnLoop detaches and closes the active TurnLoopController on m.
func (m *Manager) DisableTurnLoop() error {
	if m == nil {
		return nil
	}
	ctrl := m.turnLoop.Swap(nil)
	if ctrl == nil {
		return nil
	}
	err := ctrl.Close()
	m.syncActiveConvsIndex()
	return err
}

func (m *Manager) closeTurnLoop() {
	_ = m.DisableTurnLoop()
}

// TurnLoop returns the attached TurnLoopController, or nil if disabled.
func (m *Manager) TurnLoop() *TurnLoopController {
	if m == nil {
		return nil
	}
	return m.turnLoop.Load()
}

// TurnLoopService exposes the underlying accepted runtime.Service (which
// implements contract.TurnObserver directly) so i_bootstrap can wire it into
// i_admit's admission.Config.TurnObserver and EventBridge.
func (m *Manager) TurnLoopService() *turnloopruntime.Service {
	if ctrl := m.TurnLoop(); ctrl != nil {
		return ctrl.Service()
	}
	return nil
}

// TurnLoopEvidence exposes the composed Package H evidence.Store (which
// implements contract.EvidenceSink directly) so i_bootstrap can share one
// evidence store across i_loop, i_admit, and internal/server AuxPane views.
func (m *Manager) TurnLoopEvidence() *evidence.Store {
	if ctrl := m.TurnLoop(); ctrl != nil {
		return ctrl.Evidence()
	}
	return nil
}

// --- Read-Only Redacted Decision UI & Telemetry API on *Manager (for internal/server) ---

// TurnLoopRevision returns the monotonic evidence revision for HTTP ETag / 304 checks.
func (m *Manager) TurnLoopRevision() uint64 {
	if ev := m.TurnLoopEvidence(); ev != nil {
		return ev.Revision()
	}
	return 0
}

// TurnLoopOverview returns the redacted AuxPane overview and delta turn cards.
func (m *Manager) TurnLoopOverview(sinceSeq uint64, maxCards int) (evidence.UIOverview, bool) {
	ev := m.TurnLoopEvidence()
	if ev == nil {
		return evidence.UIOverview{}, false
	}
	return ev.Overview(sinceSeq, maxCards), true
}

// TurnLoopCards returns paginated redacted turn card summaries since sinceSeq.
func (m *Manager) TurnLoopCards(sinceSeq uint64, limit int) ([]evidence.CardSummary, uint64, bool, bool) {
	ev := m.TurnLoopEvidence()
	if ev == nil {
		return nil, 0, false, false
	}
	cards, latest, trunc := ev.ListCards(sinceSeq, limit)
	return cards, latest, trunc, true
}

// TurnLoopDecisionDetail returns the lazy-hydrated redacted TurnDetail for one decision.
func (m *Manager) TurnLoopDecisionDetail(decisionID string) (evidence.TurnDetail, bool) {
	ev := m.TurnLoopEvidence()
	if ev == nil {
		return evidence.TurnDetail{}, false
	}
	return ev.TurnDetail(decisionID)
}

// TurnLoopTimeline returns bounded sparkline points for AuxPane active/pending/draining charts.
func (m *Manager) TurnLoopTimeline(sinceSeq uint64, limit int) ([]evidence.TimelinePoint, uint64, bool, bool) {
	ev := m.TurnLoopEvidence()
	if ev == nil {
		return nil, 0, false, false
	}
	pts, latest, trunc := ev.Timeline(sinceSeq, limit)
	return pts, latest, trunc, true
}

// TurnLoopMetrics returns PII-free operational metrics for /api/telemetry.
func (m *Manager) TurnLoopMetrics() (evidence.OperationalMetricsSnapshot, bool) {
	ev := m.TurnLoopEvidence()
	if ev == nil {
		return evidence.OperationalMetricsSnapshot{}, false
	}
	return ev.MetricsSnapshot(), true
}

// TurnLoopMissedParallelism returns jointly-feasible missed task-seconds and latent splits.
func (m *Manager) TurnLoopMissedParallelism() (evidence.MissedParallelismSummary, bool) {
	ev := m.TurnLoopEvidence()
	if ev == nil {
		return evidence.MissedParallelismSummary{}, false
	}
	return ev.MissedParallelismSnapshot(), true
}

// TurnLoopCoverage returns the active DriverCoverageStatus entries from Package C.
func (m *Manager) TurnLoopCoverage() []contract.DriverCoverageStatus {
	if ctrl := m.TurnLoop(); ctrl != nil {
		return ctrl.DriverCoverage()
	}
	return nil
}

// TurnLoopCoverageMatrix enumerates honest boundary coverage and explicit
// missing boundaries across all six Catena runtimes (antigravity, claude,
// codex, cursor, opencode, exec).
func (m *Manager) TurnLoopCoverageMatrix() []RuntimeCoverageEntry {
	if ctrl := m.TurnLoop(); ctrl != nil {
		return ctrl.CoverageMatrix()
	}
	return buildCoverageMatrixEntries(detectManagerHostRuntime(m), false, nil)
}

// TurnLoopRoleCoverageMatrix enumerates honest boundary coverage across every
// (runtime, role) pair (five model runtimes x {coordinator, worker, verifier}
// plus (exec, exec)), keeping interactive coordinators ModeHookInteractive
// unless explicitly upgraded.
func (m *Manager) TurnLoopRoleCoverageMatrix() []RuntimeCoverageEntry {
	if ctrl := m.TurnLoop(); ctrl != nil {
		return ctrl.RoleCoverageMatrix()
	}
	return buildRoleCoverageMatrixEntries(detectManagerHostRuntime(m), false, nil)
}

// ObserveDriverEvent adapts and evaluates one raw runtime-specific driver or
// hook event on m's active TurnLoopController. Returns ErrTurnLoopDisabled
// when native TurnLoop is disabled.
func (m *Manager) ObserveDriverEvent(
	ctx context.Context,
	id cogito.StreamIdentity,
	raw any,
) (cogito.NormalizeResult, turnloopruntime.TurnCycleResult, error) {
	if m == nil {
		return cogito.NormalizeResult{}, turnloopruntime.TurnCycleResult{}, ErrTurnLoopDisabled
	}
	ctrl := m.TurnLoop()
	if ctrl == nil {
		return cogito.NormalizeResult{}, turnloopruntime.TurnCycleResult{}, ErrTurnLoopDisabled
	}
	return ctrl.ObserveDriverEvent(ctx, id, raw)
}

// TurnLoopStats returns runtime.Service counters (ExtraInferenceCalls == 0).
func (m *Manager) TurnLoopStats() (turnloopruntime.ServiceStats, bool) {
	if ctrl := m.TurnLoop(); ctrl != nil {
		return ctrl.Service().Stats(), true
	}
	return turnloopruntime.ServiceStats{}, false
}

// --- TurnLoopController Accessors & Operational Controls ---

// Close closes the underlying runtime.Service and Manager action ledger cleanly.
func (c *TurnLoopController) Close() error {
	if c == nil || !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	if c.graceCancel != nil {
		c.graceCancel()
	}
	c.mu.Lock()
	for _, st := range c.swarms {
		clearElasticExpandGraceLocked(st)
	}
	c.mu.Unlock()
	c.graceWG.Wait()
	if c.ingestStop != nil {
		close(c.ingestStop)
	}
	if c.ingestCancel != nil {
		c.ingestCancel()
	}
	c.ingestWG.Wait()
	var errs []error
	if c.svc != nil {
		if err := c.svc.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if c.ledger != nil {
		if err := c.ledger.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// DroppedDriverEvents reports how many async harness.DriverTurnEvent items
// were dropped because the bounded non-blocking ingestion queue was saturated.
func (c *TurnLoopController) DroppedDriverEvents() uint64 {
	if c == nil {
		return 0
	}
	return c.droppedDriverEvents.Load()
}

// FlushDriverEvents waits until all async ObserveHarnessTurnEvent items
// enqueued before this call have finished processing (or until ctx / Close).
func (c *TurnLoopController) FlushDriverEvents(ctx context.Context) error {
	if c == nil || c.closed.Load() {
		return ErrTurnLoopDisabled
	}
	if ctx == nil {
		ctx = context.Background()
	}
	done := make(chan struct{})
	select {
	case c.ingestCh <- driverIngestItem{barrier: done}:
	case <-c.ingestStop:
		return ErrTurnLoopDisabled
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-done:
		return nil
	case <-c.ingestStop:
		return ErrTurnLoopDisabled
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Service returns the composed i_loop runtime.Service.
func (c *TurnLoopController) Service() *turnloopruntime.Service {
	if c == nil {
		return nil
	}
	return c.svc
}

// Evidence returns the composed Package H evidence.Store.
func (c *TurnLoopController) Evidence() *evidence.Store {
	if c == nil || c.svc == nil {
		return nil
	}
	return c.svc.Evidence()
}

// PoolID returns the configured local pool ID.
func (c *TurnLoopController) PoolID() string {
	if c == nil {
		return ""
	}
	return c.poolID
}

// DriverCoverage returns the live Package C coverage status slice.
func (c *TurnLoopController) DriverCoverage() []contract.DriverCoverageStatus {
	if c == nil || c.svc == nil {
		return nil
	}
	return c.svc.DriverCoverage()
}

// RegisterRuntimeCoverage lets i_bootstrap update truthful coverage for a
// runtime/role pair once a concrete driver adapter is attached.
func (c *TurnLoopController) RegisterRuntimeCoverage(st contract.DriverCoverageStatus) {
	if c == nil || c.coverage == nil {
		return
	}
	c.coverage.Set(st)
	if c.svc != nil && c.svc.Evidence() != nil {
		c.svc.Evidence().RecordDriverCoverage(c.svc.DriverCoverage())
	}
}

// RegisterDriverCoverage registers honest per-(runtime, role) coverage for a
// concrete driver/hook attachment (e.g. ModeDriver for spawned workers and
// verifiers, ModeHookInteractive for interactive coordinators) and updates the
// shared evidence store.
func (c *TurnLoopController) RegisterDriverCoverage(rt contract.RuntimeKind, roles []contract.MemberRole, mode cogito.AdapterMode) {
	if c == nil || c.coverage == nil || len(roles) == 0 {
		return
	}
	for _, role := range roles {
		c.coverage.Set(cogito.HonestCoverageStatus(rt, role, mode))
	}
	if c.svc != nil && c.svc.Evidence() != nil {
		c.svc.Evidence().RecordDriverCoverage(c.svc.DriverCoverage())
	}
}

// harness.DriverTurnEvent compile-time reference guard.
var _ harness.DriverTurnEvent

// Reconcile recovers any incomplete outbox decisions across all swarms.
func (c *TurnLoopController) Reconcile(ctx context.Context) (turnloopruntime.RecoverySummary, error) {
	if c == nil || c.closed.Load() || c.svc == nil {
		return turnloopruntime.RecoverySummary{}, ErrTurnLoopDisabled
	}
	return c.svc.RecoverAll(ctx)
}

// PollPoolOnce consumes new PoolEvents from the attached contract.PoolOwner
// without polling model turns or waking stalled reviewers unnecessarily.
func (c *TurnLoopController) PollPoolOnce(ctx context.Context) (turnloopruntime.PoolPollResult, error) {
	if c == nil || c.closed.Load() || c.svc == nil {
		return turnloopruntime.PoolPollResult{}, ErrTurnLoopDisabled
	}
	res, err := c.svc.PollPoolOnce(ctx, c.poolID)
	if err == nil {
		for _, cyc := range res.TriggeredCycles {
			c.publishCycleDecision(cyc)
		}
	}
	return res, err
}

// SetDesiredTarget updates a swarm's desired concurrency target with a
// monotonic DemandRev (Revision 5 §5:228) and immediately evaluates a
// PhaseDemandChange non-turn cycle (e.g. 64 -> 10 contraction).
func (c *TurnLoopController) SetDesiredTarget(ctx context.Context, swarmID string, targetSlots int) (turnloopruntime.TurnCycleResult, error) {
	if c == nil || c.closed.Load() || c.svc == nil {
		return turnloopruntime.TurnCycleResult{}, ErrTurnLoopDisabled
	}
	if targetSlots < 0 {
		return turnloopruntime.TurnCycleResult{}, fmt.Errorf("%w: desired target cannot be negative", ErrTurnLoopInvalidConfig)
	}
	c.mu.Lock()
	st := c.ensureSwarmStateLocked(swarmID)
	t := targetSlots
	st.desiredTarget = &t
	st.demandRev++
	rev := st.demandRev
	c.mu.Unlock()

	if c.cfg.PoolOwner != nil {
		if rootID := c.rootSwarmIDFor(swarmID); rootID != "" {
			_, _ = c.cfg.PoolOwner.PublishDemand(ctx, contract.DemandSpec{
				PoolID:       c.poolID,
				SwarmID:      swarmID,
				RootSwarmID:  rootID,
				DemandRev:    rev,
				DesiredSlots: targetSlots,
				PriorityBand: contract.PriorityNormal,
				UpdatedAt:    c.clk.NowUTC(),
			})
		}
	}

	return c.TriggerBetweenTurnEvent(ctx, swarmID, contract.PhaseDemandChange, "", 0, []contract.EvidenceRef{
		{Kind: "demand_rev", RefID: fmt.Sprintf("rev-%d-target-%d", rev, targetSlots)},
	})
}

// SetSwarmScope sets whether delegated actions for swarmID sit within approved scope.
func (c *TurnLoopController) SetSwarmScope(swarmID string, withinScope bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	st := c.ensureSwarmStateLocked(swarmID)
	v := withinScope
	st.withinScope = &v
	c.mu.Unlock()
}

// SetSwarmQuota configures an explicit QuotaSnapshot override for swarmID (used
// by external quota bridges or deterministic tests).
func (c *TurnLoopController) SetSwarmQuota(swarmID string, quota contract.QuotaSnapshot) {
	if c == nil {
		return
	}
	c.mu.Lock()
	st := c.ensureSwarmStateLocked(swarmID)
	cp := quota
	cp.PinnedMembers = slices.Clone(quota.PinnedMembers)
	cp.AvailableHelpers = slices.Clone(quota.AvailableHelpers)
	st.quotaOverride = &cp
	st.quotaRev++
	c.mu.Unlock()
}

// SetSwarmCandidateSplits registers validated split proposals for evaluation on
// the next turn cycle (children are never counted before commit).
func (c *TurnLoopController) SetSwarmCandidateSplits(swarmID string, splits []contract.SplitSpec) {
	if c == nil {
		return
	}
	c.mu.Lock()
	st := c.ensureSwarmStateLocked(swarmID)
	st.candidateSplits = slices.Clone(splits)
	c.mu.Unlock()
}

// SetSwarmCandidateMerges registers merge proposals for evaluation on the next
// turn cycle.
func (c *TurnLoopController) SetSwarmCandidateMerges(swarmID string, merges []contract.MergeSpec) {
	if c == nil {
		return
	}
	c.mu.Lock()
	st := c.ensureSwarmStateLocked(swarmID)
	st.candidateMerges = slices.Clone(merges)
	c.mu.Unlock()
}

// SetSwarmMemoriaPin pins a read-only SHA-256 Memoria advisory snapshot.
func (c *TurnLoopController) SetSwarmMemoriaPin(swarmID string, pin *contract.MemoriaPin) {
	if c == nil {
		return
	}
	c.mu.Lock()
	st := c.ensureSwarmStateLocked(swarmID)
	if pin != nil {
		cp := *pin
		st.memoryPin = &cp
	} else {
		st.memoryPin = nil
	}
	c.mu.Unlock()
}

// SetSwarmProfileContext attaches local resource profile metadata for Cogito.
func (c *TurnLoopController) SetSwarmProfileContext(swarmID string, pc *cogito.StreamProfileContext) {
	if c == nil {
		return
	}
	c.mu.Lock()
	st := c.ensureSwarmStateLocked(swarmID)
	if pc != nil {
		cp := *pc
		cp.ActiveVector = pc.ActiveVector.Clone()
		cp.AvailableProfiles = slices.Clone(pc.AvailableProfiles)
		if pc.ObservedPeakUsage != nil {
			u := *pc.ObservedPeakUsage
			cp.ObservedPeakUsage = &u
		}
		st.profileContext = &cp
	} else {
		st.profileContext = nil
	}
	c.mu.Unlock()
}

// SetPoolCapacityOverride supplies an explicit local PoolCapacitySnapshot when
// no external contract.PoolOwner is wired (or clears it when nil).
func (c *TurnLoopController) SetPoolCapacityOverride(snap *contract.PoolCapacitySnapshot) error {
	if c == nil {
		return ErrTurnLoopDisabled
	}
	if snap != nil {
		if err := snap.Validate(); err != nil {
			return err
		}
	}
	c.mu.Lock()
	if snap == nil {
		c.poolOverride = nil
	} else {
		cp := *snap
		cp.Envelope = snap.Envelope.Clone()
		cp.Used = snap.Used.Clone()
		cp.HeldUnsettled = snap.HeldUnsettled.Clone()
		cp.Free = snap.Free.Clone()
		c.poolOverride = &cp
		c.poolOverRev++
	}
	c.mu.Unlock()
	return nil
}

// SetFaultHooks installs or clears deterministic visibility-boundary fault hooks.
func (c *TurnLoopController) SetFaultHooks(faults *TurnLoopFaultHooks) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.cfg.Faults = faults
	c.mu.Unlock()
}

func (c *TurnLoopController) currentFaults() *TurnLoopFaultHooks {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cfg.Faults
}

func (c *TurnLoopController) ensureSwarmStateLocked(swarmID string) *swarmTurnLoopState {
	st, ok := c.swarms[swarmID]
	if !ok {
		st = &swarmTurnLoopState{
			workforceRev:      1,
			demandRev:         1,
			poolRev:           1,
			quotaRev:          1,
			drainingMembers:   make(map[string]bool),
			dispatchedReview:  make(map[string]int),
			dispatchedWitness: make(map[string]bool),
			deferredWitness:   make(map[string]bool),
			invokedHelpers:    make(map[string]string),
			waitSinceBoot:     make(map[string]time.Duration),
		}
		c.swarms[swarmID] = st
	}
	return st
}

func (c *TurnLoopController) enterActuation(swarmID string) func() {
	c.mu.Lock()
	c.actuating[swarmID]++
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		if c.actuating[swarmID] > 1 {
			c.actuating[swarmID]--
		} else {
			delete(c.actuating, swarmID)
		}
		c.mu.Unlock()
	}
}

func (c *TurnLoopController) isActuating(swarmID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.actuating[swarmID] > 0
}

func (c *TurnLoopController) rootSwarmIDFor(swarmID string) string {
	if c == nil || c.mgr == nil {
		return swarmID
	}
	ls, err := c.mgr.getLiveShallow(swarmID)
	if err != nil || ls == nil {
		return swarmID
	}
	if ls.rootSwarmID != "" {
		return ls.rootSwarmID
	}
	return swarmID
}

func (m *Manager) hasActiveTurnLoop() bool {
	if m == nil || m.closing.Load() {
		return false
	}
	ctrl := m.turnLoop.Load()
	return ctrl != nil && !ctrl.closed.Load()
}

func redactedSwarmTag(swarmID string) string {
	return "s" + shortSHA256Hex(strings.TrimSpace(swarmID))[:12]
}

func sanitizeTurnLoopToken(raw string, maxLen int) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "tok"
	}
	var b strings.Builder
	for i := 0; i < len(raw) && b.Len() < maxLen; i++ {
		ch := raw[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' {
			b.WriteByte(ch)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-_")
	if out == "" {
		return "tok"
	}
	return out
}

func shortSHA256Hex(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		_, _ = h.Write([]byte(p))
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// --- Manager-Owned Durable Action Idempotency Ledger (SQLite WAL) ---

const managerActionLedgerSchema = `
CREATE TABLE IF NOT EXISTS manager_action_executions (
	swarm_id      TEXT NOT NULL,
	decision_id   TEXT NOT NULL,
	action_id     TEXT NOT NULL,
	action_kind   TEXT NOT NULL,
	status        TEXT NOT NULL,
	plan_json     TEXT NOT NULL DEFAULT '{}',
	result_json   TEXT NOT NULL DEFAULT '',
	updated_at_ns INTEGER NOT NULL,
	PRIMARY KEY (swarm_id, decision_id, action_id)
);
`

const (
	ledgerStatusInFlight = "in_flight"
	ledgerStatusSettled  = "settled"
)

// actionExecPlan captures the deterministic planned Manager mutations persisted
// BEFORE crossing the Manager visibility point so LookupActionResult can
// prove whether an interrupted execution became visible on liveSwarm state.
type actionExecPlan struct {
	SpawnBaseName         string   `json:"spawn_base_name,omitempty"`
	SpawnNames            []string `json:"spawn_names,omitempty"`
	SpawnRole             string   `json:"spawn_role,omitempty"`
	ClaimTasks            []string `json:"claim_tasks,omitempty"`
	WakeMembers           []string `json:"wake_members,omitempty"`
	ReviewTasks           []string `json:"review_tasks,omitempty"`
	SplitParent           string   `json:"split_parent,omitempty"`
	SplitChildren         []string `json:"split_children,omitempty"`
	SplitJoinTask         string   `json:"split_join_task,omitempty"`
	SwitchMember          string   `json:"switch_member,omitempty"`
	SwitchTarget          string   `json:"switch_target,omitempty"`
	RetireMember          string   `json:"retire_member,omitempty"`
	HelperMember          string   `json:"helper_member,omitempty"`
	TargetSlots           int      `json:"target_slots,omitempty"`
	ContractTargetSet     bool     `json:"contract_target_set,omitempty"`
	ContractRetireMembers []string `json:"contract_retire_members,omitempty"`
	ContractDrainMembers  []string `json:"contract_drain_members,omitempty"`
	ProposalTag           string   `json:"proposal_tag,omitempty"`
	MergeSources          []string `json:"merge_sources,omitempty"`
	MergeTarget           string   `json:"merge_target,omitempty"`
}

type ledgerRow struct {
	SwarmID    string
	DecisionID string
	ActionID   string
	ActionKind contract.ActionKind
	Status     string
	Plan       actionExecPlan
	Result     *contract.ActionResult
}

type managerActionLedger struct {
	mu     sync.Mutex
	db     *sql.DB
	closed bool
}

func openManagerActionLedger(ctx context.Context, dbPath string) (*managerActionLedger, error) {
	cleanPath := strings.TrimSpace(dbPath)
	if cleanPath == "" || cleanPath == ":memory:" || strings.HasPrefix(cleanPath, "file::memory:") {
		return nil, fmt.Errorf("%w: durable action ledger path is required", ErrTurnLoopInvalidConfig)
	}
	if err := os.MkdirAll(filepath.Dir(cleanPath), 0o700); err != nil {
		return nil, fmt.Errorf("mkdir action ledger dir: %w", err)
	}
	dsn := "file:" + (&url.URL{Path: cleanPath}).EscapedPath() + "?_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=busy_timeout(5000)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if _, err := db.ExecContext(ctx, managerActionLedgerSchema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init manager action ledger schema: %w", err)
	}
	return &managerActionLedger{db: db}, nil
}

func (l *managerActionLedger) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	return l.db.Close()
}

func (l *managerActionLedger) Get(ctx context.Context, swarmID, decisionID, actionID string) (ledgerRow, bool, error) {
	if l == nil {
		return ledgerRow{}, false, ErrTurnLoopDisabled
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ledgerRow{}, false, ErrTurnLoopDisabled
	}
	var kindStr, status, planJSON, resJSON string
	err := l.db.QueryRowContext(ctx,
		`SELECT action_kind, status, plan_json, result_json FROM manager_action_executions WHERE swarm_id=? AND decision_id=? AND action_id=?`,
		swarmID, decisionID, actionID,
	).Scan(&kindStr, &status, &planJSON, &resJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return ledgerRow{}, false, nil
	}
	if err != nil {
		return ledgerRow{}, false, err
	}
	row := ledgerRow{
		SwarmID:    swarmID,
		DecisionID: decisionID,
		ActionID:   actionID,
		ActionKind: contract.ActionKind(kindStr),
		Status:     status,
	}
	if planJSON != "" {
		_ = json.Unmarshal([]byte(planJSON), &row.Plan)
	}
	if resJSON != "" {
		var r contract.ActionResult
		if err := json.Unmarshal([]byte(resJSON), &r); err == nil {
			row.Result = &r
		}
	}
	return row, true, nil
}

func (l *managerActionLedger) RecordInFlight(ctx context.Context, swarmID, decisionID string, action contract.Action, plan actionExecPlan, nowUTC time.Time) error {
	if l == nil {
		return ErrTurnLoopDisabled
	}
	planBytes, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrTurnLoopDisabled
	}
	_, err = l.db.ExecContext(ctx,
		`INSERT INTO manager_action_executions (swarm_id, decision_id, action_id, action_kind, status, plan_json, result_json, updated_at_ns)
		 VALUES (?, ?, ?, ?, ?, ?, '', ?)
		 ON CONFLICT(swarm_id, decision_id, action_id) DO UPDATE SET
		   plan_json=excluded.plan_json,
		   updated_at_ns=excluded.updated_at_ns
		 WHERE manager_action_executions.status != ?`,
		swarmID, decisionID, action.ActionID, string(action.Kind), ledgerStatusInFlight, string(planBytes), nowUTC.UnixNano(), ledgerStatusSettled,
	)
	return err
}

func (l *managerActionLedger) SealResult(ctx context.Context, swarmID, decisionID string, actionKind contract.ActionKind, res contract.ActionResult, nowUTC time.Time) error {
	if l == nil {
		return ErrTurnLoopDisabled
	}
	resBytes, err := json.Marshal(res)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrTurnLoopDisabled
	}
	_, err = l.db.ExecContext(ctx,
		`INSERT INTO manager_action_executions (swarm_id, decision_id, action_id, action_kind, status, plan_json, result_json, updated_at_ns)
		 VALUES (?, ?, ?, ?, ?, '{}', ?, ?)
		 ON CONFLICT(swarm_id, decision_id, action_id) DO UPDATE SET
		   status=excluded.status,
		   result_json=excluded.result_json,
		   updated_at_ns=excluded.updated_at_ns`,
		swarmID, decisionID, res.ActionID, string(actionKind), ledgerStatusSettled, string(resBytes), nowUTC.UnixNano(),
	)
	return err
}

// recordDeferredReviewWitnesses marks assigned local verifiers whose direct
// ReportWork wake was deferred to TurnLoop for task@gen.
func (c *TurnLoopController) recordDeferredReviewWitnesses(swarmID, taskName string, gen uint64, witnesses []string) {
	if c == nil || len(witnesses) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.ensureSwarmStateLocked(swarmID)
	if st.deferredWitness == nil {
		st.deferredWitness = make(map[string]bool)
	}
	for _, w := range witnesses {
		wKey := fmt.Sprintf("%s:%d:%s", taskName, gen, w)
		if !st.dispatchedWitness[wKey] {
			st.deferredWitness[wKey] = true
		}
	}
}

// markReviewWitnessDispatched records that witness was dispatched for
// task@gen. It returns false (and changes nothing) when that exact assigned
// witness was already dispatched for this task generation.
func (c *TurnLoopController) markReviewWitnessDispatched(swarmID, taskName string, gen uint64, witness string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.ensureSwarmStateLocked(swarmID)
	if st.dispatchedWitness == nil {
		st.dispatchedWitness = make(map[string]bool)
	}
	wKey := fmt.Sprintf("%s:%d:%s", taskName, gen, witness)
	if st.dispatchedWitness[wKey] {
		return false
	}
	delete(st.deferredWitness, wKey)
	st.dispatchedWitness[wKey] = true
	st.dispatchedReview[fmt.Sprintf("%s:%d", taskName, gen)]++
	return true
}

func (c *TurnLoopController) reviewWitnessDispatched(swarmID, taskName string, gen uint64, witness string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.swarms[swarmID]
	return ok && st.dispatchedWitness[fmt.Sprintf("%s:%d:%s", taskName, gen, witness)]
}

func (c *TurnLoopController) markHelperInvoked(swarmID, decisionID, actionID, helperName string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.ensureSwarmStateLocked(swarmID)
	if st.invokedHelpers == nil {
		st.invokedHelpers = make(map[string]string)
	}
	st.invokedHelpers[decisionID+"|"+actionID] = helperName
}

func (c *TurnLoopController) helperInvoked(swarmID, decisionID, actionID string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.swarms[swarmID]
	if !ok || st.invokedHelpers == nil {
		return "", false
	}
	name, found := st.invokedHelpers[decisionID+"|"+actionID]
	return name, found && name != ""
}

func (c *TurnLoopController) contractApplied(swarmID string, plan actionExecPlan) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.swarms[swarmID]
	if !ok {
		return false
	}
	if plan.ProposalTag != "" && st.lastContractTag == plan.ProposalTag {
		return true
	}
	if !plan.ContractTargetSet || st.desiredTarget == nil || *st.desiredTarget != plan.TargetSlots {
		return false
	}
	for _, dm := range plan.ContractDrainMembers {
		if !st.drainingMembers[dm] {
			return false
		}
	}
	return len(plan.ContractDrainMembers) > 0 || len(plan.ContractRetireMembers) == 0
}

func (c *TurnLoopController) yieldApplied(swarmID, proposalTag string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.swarms[swarmID]
	if !ok || !st.yielded {
		return false
	}
	return proposalTag != "" && st.lastYieldTag == proposalTag
}

// isTurnLoopManagedLocalVerifier reports whether wm is a live local RoleVerifier
// whose review wakes are managed by TurnLoop (as opposed to non-verifier,
// Comlink, or exec witnesses woken directly by ReportWork).
func isTurnLoopManagedLocalVerifier(wm *MemberRecord) bool {
	if wm == nil || wm.State == MemberStateKilled || wm.Role != RoleVerifier {
		return false
	}
	return wm.Transport != TransportComlink && wm.Transport != TransportExec && !activeconv.IsExecConvID(wm.ConversationID)
}

func normalizeModelSwitchQuery(kind contract.ActionKind, raw string) string {
	modelQuery := strings.TrimSpace(raw)
	switch strings.ToLower(modelQuery) {
	case "", "taper-down":
		if kind == contract.ActionTaperModel {
			return "flash-next"
		}
		return "pro-max"
	case "escalate":
		return "pro-max"
	default:
		return modelQuery
	}
}

func pickUnpinnedWorkerLocked(ls *liveSwarm) string {
	var names []string
	for _, m := range ls.aggregate.Members() {
		if m != nil && m.State != MemberStateKilled && IsDispatchableWorkerRole(m.Role) && !isMemberHardPinnedFromTaper(m) {
			names = append(names, m.Name)
		}
	}
	if len(names) == 0 {
		return ""
	}
	slices.Sort(names)
	return names[0]
}

func (c *TurnLoopController) availableOpeningsNow(swarmID string) int {
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return 0
	}
	if err := c.mgr.lockHydrated(ls); err != nil {
		return 0
	}
	defer ls.mu.Unlock()
	maxSlots := c.effectiveMaxMemberSlotsLocked(ls)
	busy := collectBusyWorkersLocked(ls)
	active := 0
	for name, mem := range ls.aggregate.Members() {
		if mem == nil || mem.State == MemberStateKilled || mem.Role == RoleCoordinator {
			continue
		}
		if mem.State == MemberStateWorking || busy[name] {
			active++
		}
	}
	c.mu.Lock()
	starting := c.ensureSwarmStateLocked(swarmID).starting
	c.mu.Unlock()
	return max(0, maxSlots-(active+starting))
}

func (c *TurnLoopController) adjustStarting(swarmID string, delta int) {
	c.mu.Lock()
	st := c.ensureSwarmStateLocked(swarmID)
	st.starting = max(0, st.starting+delta)
	c.mu.Unlock()
}

func (c *TurnLoopController) bumpWorkforceRev(swarmID string) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.ensureSwarmStateLocked(swarmID)
	st.workforceRev++
	st.workforceFP = ""
	st.poolFP = ""
	return st.workforceRev
}

func (c *TurnLoopController) recordDemandTarget(ctx context.Context, swarmID string, target int, pinDesired bool) uint64 {
	c.mu.Lock()
	st := c.ensureSwarmStateLocked(swarmID)
	if pinDesired {
		t := max(0, target)
		st.desiredTarget = &t
	}
	st.demandRev++
	rev := st.demandRev
	c.mu.Unlock()

	if c.cfg.PoolOwner != nil && target >= 0 {
		if rootID := c.rootSwarmIDFor(swarmID); rootID != "" {
			_, _ = c.cfg.PoolOwner.PublishDemand(ctx, contract.DemandSpec{
				PoolID:       c.poolID,
				SwarmID:      swarmID,
				RootSwarmID:  rootID,
				DemandRev:    rev,
				DesiredSlots: target,
				PriorityBand: contract.PriorityNormal,
				UpdatedAt:    c.clk.NowUTC(),
			})
		}
	}
	return rev
}

func (c *TurnLoopController) removeAppliedCandidateSplit(swarmID, parentName string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.swarms[swarmID]
	if !ok || len(st.candidateSplits) == 0 {
		return
	}
	filtered := st.candidateSplits[:0]
	for _, sp := range st.candidateSplits {
		if sp.ParentTaskName != parentName {
			filtered = append(filtered, sp)
		}
	}
	st.candidateSplits = filtered
}

func (c *TurnLoopController) appendRedactedBoardNotice(swarmID, action, text string, meta map[string]string) error {
	if c == nil || c.mgr == nil {
		return ErrTurnLoopDisabled
	}
	ls, err := c.mgr.getLive(swarmID)
	if err != nil {
		return err
	}
	if err := c.mgr.lockHydrated(ls); err != nil {
		return err
	}
	if !ls.active.Load() || ls.aggregate.Status() != SwarmStatusActive {
		ls.mu.Unlock()
		return ErrTurnLoopSwarmInactive
	}
	_, bErr := c.mgr.appendBoardLocked(ls, BoardEntry{
		Kind:   BoardKindSystem,
		Action: action,
		Author: RoleCoordinator,
		Text:   text,
		Meta:   meta,
	})
	if bErr == nil {
		c.mgr.scheduleDirtyFlushLocked(ls)
	}
	ls.mu.Unlock()
	return bErr
}
