package swarm

import (
	"context"
	"crypto/cipher"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/codevents"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/execruntime"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/impact"
	"github.com/WillBeebe/nectere/v2/internal/latent"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/obligations"
	"github.com/WillBeebe/nectere/v2/internal/swarm/resources"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/swarm/runtime/host"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	defaultDirtyFlushInterval     = 15 * time.Millisecond
	maxHistoricalSnapshotLRU      = 24
	defaultArchiveWorkerPoolCount = 2
	archiveWorkerIdleTimeout      = 5 * time.Second
	boardCacheRingSlack           = 128
	maxBootConcurrency            = 4
	maxAttentionEvents            = lifecycle.MaxAttentionEvents
	maxSpawnBoardTextLen          = 240
	maxReviewBoardTextLen         = 400
	maxDissentReviewBoardTextLen  = 8192
	maxReworkDissentAssessmentLen = 8192
	defaultCompactBoardCap        = 240
	defaultReadOptionsLimit       = 50
	maxWakeTaskTextLen            = 2000
	wakeTaskTextTruncatedSuffix   = "...[truncated; call nex_artifact_read or inspect nex_swarm_status structuredContent for full task]"
	MemberStateMCPDetached        = "mcp_detached"
)

type memberActKeyPair struct {
	swarmID    string
	memberName string
}

type stopGuardState struct {
	strikes    int
	lastMCPSeq uint64
	signature  string
}

// ErrQueueEmpty is returned by ClaimTask(NextReady=true) when no ready unclaimed task is available.
var ErrQueueEmpty = errors.New("no ready unclaimed tasks available")

var stateTmpSeq atomic.Uint64

type liveSwarm struct {
	taskMemory   *experience.Model // immutable at registration
	memoryArm    string            // root assignment, immutable after registration
	graphLaunch  time.Time         // immutable before registration; zero for restored swarms
	promptSubmit time.Time         // immutable before registration; zero when unset or future
	graphAcks    uint8             // guarded by mu
	// Pointer-containing fields first so Go GC skips the scalar/mutex/atomic tail.
	swarmID     string
	rootSwarmID string
	dir         string

	// Residency owns store handles and borrower lifetimes; its lock is a leaf below ls.mu.
	residency *statebackend.Residency

	vault      *KeyVault
	artifacts  *ArtifactStore
	stateStore SwarmStateStore
	// sqlState is strictly immutable once initialized in InitSwarm/loadExistingSwarms
	// before ls is published into Manager.swarms, so unlocked/RLock nil checks are race-free.
	sqlState       *sqlStateStore
	dirtySet       SwarmDirtySet
	flushQueue     []*dirtyFlushTicket // ordered FIFO flush tickets, guarded by flushQueueMu
	boardPath      string
	statePath      string
	boardCache     []BoardEntry
	boardBuf       []BoardEntry
	boardChanged   chan struct{} // guarded by mu; shared by waiters at the current board head
	readyCache     []string
	readyCacheKey  string
	readyCacheMeta readyTasksCacheKey

	// Per-task inFlightOp serialization, provisional witness load reservations, and
	// last auto-dispatch failure/block reasons (guarded by ls.mu.Lock()).
	aggregate               lifecycle.Aggregate
	readyDispatchErr        map[string]string
	inFlightClaimByAssignee map[string]string // memberName -> taskName while ClaimTask unlocks for I/O
	inFlightWitnessClaims   map[string]int    // witnessName -> active count while ClaimTask unlocks for I/O

	// Fractal lineage tracker, lazy verifier pool vault reference, and post-unlock effect queue.
	treeTracker           *rootTreeTracker
	verifierPoolVault     *KeyVault
	verifierPoolFloor     map[string]int
	verifierPlaceInFlight map[string]string // memberName -> chosen peer ("local" or peer number); guarded by verifierPlaceMu
	pendingEffects        postUnlockEffects

	// Leaf-locked typed blackboard store and Track 4.2 thread/rate-limit state.
	blackboard *BlackboardStore
	discussion *collaboration.Discussion
	scriptum   *scriptumSession            // one optional in-memory edit session, guarded by mu
	codex      *codexSession               // independent signed swarm memory, guarded by mu
	fari       map[fariScope]*conversation // private pair streams, guarded by mu
	fariAEAD   cipher.AEAD                 // seals stored threads; nil unless durable threads are on, guarded by mu
	localCoord localCoordination           // shared in-memory Comlink call for local signed operations
	fariState  *fariProjection             // optional, detached replay projection guarded by mu

	// Nexum v3 runtime state: sharded store selection, authority cluster tracking,
	// CausalSoD graph, ProtocolSpecV3 sessions, and sealed StreamingWorkReports.
	shardedOpts        ShardedGoalStoreOptions
	v3ClusterID        string
	v3AuthorityMembers []string
	v3CausalSoD        *V3CausalSoDManager
	v3Specs            map[string]nex.ProtocolSpecV3
	v3Sessions         map[string]*V3ProtocolSession
	reviewSlotSessions map[string]*nex.ReviewSlotSession
	v3Streaming        map[string]*nex.StreamingWorkReport
	latentTaint        *latent.TaintRegistry // guarded by mu on init; internally thread-safe
	latentKV           *latent.KVBroker      // same-host ephemeral KV slices; cleared on close

	cachedEffStats EffectiveTaskStats
	lightView      atomic.Pointer[swarmLightView]
	snapshots      snapshotCache

	// Pointer-free scalar, mutex, and atomic tail (zero GC scan overhead).
	mu                   sync.RWMutex
	dispatchMu           sync.Mutex // serializes off-lock auto-dispatch passes strictly outside mu; never nested across swarms
	verifierPlaceMu      sync.Mutex // serializes verifier placement selection strictly outside mu; never nested across swarms
	bbMu                 sync.Mutex
	v3Mu                 sync.Mutex
	fariSyncMu           sync.Mutex // serializes restoring or removing stored threads strictly outside mu
	flushMu              sync.Mutex // serializes SaveDirty SQLite writes per swarm; never acquires mu while held
	flushQueueMu         sync.Mutex // leaf lock guarding flushQueue
	witnessRR            uint64
	fariSeq              uint64
	cachedEffSeq         uint64
	flushSeq             uint64 // monotonic flush sequence assigned under ls.mu
	lastFlushedSeq       atomic.Uint64
	lastActivityUnixNano atomic.Int64
	taskMutationSeq      atomic.Uint64
	flushPendingCount    atomic.Int32
	batchFlushDepth      atomic.Int32
	depth                int
	fariReserved         int
	boardHead            int
	cachedPendingAtt     int
	boardLoadedAtomic    atomic.Bool
	active               atomic.Bool
	dirty                atomic.Bool
	idxDirty             atomic.Bool
	fariSynced           atomic.Int32 // durable thread setting last applied to this swarm
	boardLoaded          bool
	cachedEffValid       bool
	cachedHasOwnedPaths  bool
}

type swarmLightView struct {
	Summary            SwarmSummary
	Lineage            *SwarmLineage
	Budget             *TreeBudget
	CoordConvID        string
	WorkspaceKeys      []string
	HasOwnedPaths      bool
	HasOwnedPathsKnown bool
}

type archiveTranscriptJob struct {
	swarmID    string
	memberName string
	srcPath    string
	dstPath    string
	done       chan string
}

// Manager owns all live and historical Two-Plane Nexum Swarms, their encrypted
// Nexum stores, member key vaults, content-addressed artifacts, git worktrees,
// event-driven wake router, coalesced async persistence flusher, and Zero-HITL watchdog.
type Manager struct {
	memory         *swarmMemory
	handoffs       *swarmHandoffStore
	waitQueue      *swarmWaitQueue
	chainer        *swarmFollowUpChainer
	plannerLessons *cogitamus.LessonStore

	childCreationRetired atomic.Bool

	// Pointer-containing fields first so Go GC skips the scalar/mutex/atomic tail.
	v3Accords                 atomic.Pointer[v3.V3AccordManager]
	localAuthoritySharesOwner atomic.Pointer[v3.LocalAuthorityShares]
	v3AuthorityLogs           atomic.Pointer[v3.V3AuthorityLogManager]
	ls                        lsclient.API
	hostRuntime               *host.Adapter
	dataDir                   string
	pluginDataDir             string
	brainDir                  string
	vaultKey                  []byte
	backend                   StoreBackend
	operationJournal          *statebackend.OperationJournal
	obligations               *obligations.Holder
	wt                        *worktree.Manager
	waker                     *wakeRouter
	promptSupervisor          *swarmPromptSupervisor
	stranded                  *strandedSwarmTracker
	recovery                  *quotaGhostRecoveryState
	pathIndex                 *pathLeaseIndex
	wsBus                     *workspaceBus
	usageTracker              *UsageTracker
	storeRegistry             *statebackend.Registry

	flushStop  chan struct{}
	flushDone  chan struct{}
	dirtyCh    chan struct{}
	idxSyncCh  chan struct{}
	deliveries swarmruntime.Deliveries

	histLRU   []*liveSwarm
	archiveCh chan archiveTranscriptJob

	writtenActiveConv         map[string]uint64                               // convID -> FNV-1a 64-bit hash of normalized activeconv.Meta
	swarmConvEntries          map[string]map[string]activeconv.SwarmMetaEntry // swarmID -> convID -> entry (protected by syncIdxMu)
	swarms                    map[string]*liveSwarm
	byConv                    map[string][]ConvMembership // conversationID -> memberships sorted by (Depth asc, SwarmID asc)
	treeTrackers              map[string]*rootTreeTracker // rootSwarmID -> leaf-locked tree tracker (active trees only)
	localActive               *localActiveIndex           // per-host NECTERE_MAX_LOCAL_ACTIVE tracker
	quotaCtrl                 *FamilyQuotaController
	bucketCtrl                *BucketQuotaController
	congestion                atomic.Pointer[CongestionLoader]
	agentRegistry             atomic.Pointer[AgentRegistry]
	routing                   *routingLedger
	latencyTracker            *LatencyTracker
	lineageClockNow           func() time.Time
	lineageClockAtomic        atomic.Pointer[func() time.Time]
	taskResources             *resources.TaskReservations
	remoteTaskSlots           map[string]string // "swarmID:taskName" -> remote comlink peer
	escalationNotifier        EscalationNotifier
	federationDispatcher      FederationDispatcher
	federationLifecycleStatus func() FederationLifecycleStatus
	wsMeshDispatcher          atomic.Pointer[WorkspaceMeshDispatcher]
	placementPolicyProvider   atomic.Pointer[func() string]
	wsDebounceTimers          map[string]*time.Timer
	onChange                  atomic.Pointer[func(swarmID string, boardSeq uint64)]
	onReviewPortEvent         atomic.Pointer[func(swarmID string)]
	onProvenanceEvent         atomic.Pointer[func(swarmID string)]
	reviewPort                *reviewPortStore
	metricNotify              atomic.Pointer[func(string)]
	execProcesses             atomic.Pointer[execruntime.Pool]
	execAuth                  *execauth.Issuer
	sidecarURL                string
	execEnvelopes             map[string]activeconv.ExecAuthEnvelope
	execEnvelopesByConv       map[string]activeconv.ExecAuthEnvelope
	effects                   *effectManagerState
	memberActivityNano        sync.Map // interned "conv:<cid>" | "mem:<sid>|<name>" -> *atomic.Int64
	mcpSuccessSeq             sync.Map // convID -> *atomic.Uint64
	convActKeyBox             map[string]any
	memActKeyBox              map[memberActKeyPair]any
	stopGuard                 map[string]*stopGuardState
	summaries                 summariesCacheOwner
	jevRunner                 atomic.Pointer[decisions.ShadowRunner]
	jevState                  atomic.Pointer[jevHookState]
	experiments               atomic.Pointer[experimentTracker]
	schedWakes                atomic.Pointer[scheduledWakeManager]
	banditModel               atomic.Pointer[decisions.BanditModel]
	onPostRetrain             atomic.Pointer[func(context.Context, string)]
	codifiableSink            atomic.Pointer[codevents.Sink]
	dynamicModel              *dynamicModelController
	contextCompact            *contextCompactController
	fariPool                  *fari.Pool
	fariRecorder              atomic.Pointer[farirecord.Recorder]
	impactRecorder            atomic.Pointer[impact.Recorder]
	turnLoop                  atomic.Pointer[TurnLoopController]
	latentProbes              *latent.ProbeStore
	sessionEvaluations        sync.Map // convID -> struct{}; serialize taper and compact inspection through continuation
	rootInitializations       sync.Map // coordinator conversation -> completion channel

	// Pointer-free scalar, mutex, waitgroup, and atomic tail (zero GC scan overhead).
	mu                   sync.RWMutex
	fariPoolMu           sync.Mutex
	fariRecorderMu       sync.Mutex // serializes recorder and federation bridge replacement
	execAuthMu           sync.RWMutex
	actKeyMu             sync.RWMutex
	flushCloseMu         sync.Mutex
	catalogObservationMu sync.Mutex // orders bucket and family sequence allocation before host I/O
	histLRUMu            sync.Mutex
	archiveMu            sync.Mutex
	syncIdxMu            sync.Mutex
	remoteSlotsMu        sync.Mutex
	wsDebounceMu         sync.Mutex
	stopGuardMu          sync.Mutex
	asyncMu              sync.Mutex
	jevLifecycleMu       sync.Mutex
	expLifecycleMu       sync.Mutex
	asyncWG              sync.WaitGroup
	archiveWG            sync.WaitGroup
	flushInterval        time.Duration
	peerWakeWindow       time.Duration
	archiveIdleTimeout   time.Duration
	dispatchRootCursor   atomic.Uint64
	waitingPathCursor    atomic.Uint64
	idxSyncLockedSwarms  atomic.Int64
	maxLocalActive       atomic.Int64
	peerWakeCap          int
	archiveWorkers       int
	lastSyncedSwarmCount int
	brainDirDenied       atomic.Bool
	closing              atomic.Bool
	fariDurable          atomic.Bool
	flushStopped         bool
	archiveClosed        bool
	fariPoolClosed       bool
}

// launchAsync starts fn in a tracked goroutine guarded by asyncMu so
// Manager.Close cannot race asyncWG.Wait() against concurrent asyncWG.Add(1).
func (m *Manager) launchAsync(fn func()) bool {
	if m == nil || fn == nil {
		return false
	}
	m.asyncMu.Lock()
	if m.closing.Load() {
		m.asyncMu.Unlock()
		return false
	}
	m.asyncWG.Add(1)
	m.asyncMu.Unlock()
	go func() {
		defer m.asyncWG.Done()
		fn()
	}()
	return true
}

func (m *Manager) touchMemberActivityAtomic(swarmID, memberName, convID string, now time.Time) {
	if m == nil {
		return
	}
	if now.IsZero() {
		now = m.nowForLineage().UTC()
	}
	ns := now.UnixNano()
	bump := func(key any) {
		if key == nil {
			return
		}
		raw, ok := m.memberActivityNano.Load(key)
		if !ok {
			cand := &atomic.Int64{}
			cand.Store(ns)
			actual, loaded := m.memberActivityNano.LoadOrStore(key, cand)
			if !loaded {
				return
			}
			raw = actual
		}
		atomicMaxInt64(raw.(*atomic.Int64), ns)
	}
	if cid := strings.TrimSpace(convID); cid != "" {
		bump(m.getOrInternConvActKey(cid))
	}
	if sid, mn := strings.TrimSpace(swarmID), normalizeMemberName(memberName); sid != "" && mn != "" {
		bump(m.getOrInternMemActKey(sid, mn))
	}
	if m.wsBus != nil {
		m.wsBus.touchMemberActivityAtomic(swarmID, memberName, convID, now)
	}
}

func (m *Manager) getMemberAtomicLastActiveAt(swarmID, memberName, convID string) time.Time {
	if m == nil {
		return time.Time{}
	}
	var bestNs int64
	checkMap := func(sm *sync.Map, key any) {
		if key == nil {
			return
		}
		if raw, ok := sm.Load(key); ok {
			if ns := raw.(*atomic.Int64).Load(); ns > bestNs {
				bestNs = ns
			}
		}
	}
	if cid := strings.TrimSpace(convID); cid != "" {
		convBox := m.getOrInternConvActKey(cid)
		checkMap(&m.memberActivityNano, convBox)
		if m.wsBus != nil {
			if ns := m.wsBus.LoadMemberActivityNano(convBox); ns > bestNs {
				bestNs = ns
			}
		}
	}
	if sid := strings.TrimSpace(swarmID); sid != "" && memberName != "" {
		if mn := normalizeMemberName(memberName); mn != "" {
			memBox := m.getOrInternMemActKey(sid, mn)
			checkMap(&m.memberActivityNano, memBox)
			if m.wsBus != nil {
				if ns := m.wsBus.LoadMemberActivityNano(memBox); ns > bestNs {
					bestNs = ns
				}
			}
		}
	}
	if bestNs > 0 {
		return time.Unix(0, bestNs).UTC()
	}
	return time.Time{}
}

func (m *Manager) mcpSuccessCount(convID string) uint64 {
	cid := strings.TrimSpace(convID)
	if m == nil || cid == "" {
		return 0
	}
	if raw, ok := m.mcpSuccessSeq.Load(cid); ok {
		return raw.(*atomic.Uint64).Load()
	}
	return 0
}

// RecordMCPActivity advances the lock-free atomic LastActiveAt timestamp and successful
// MCP call sequence counter for convID (resetting any pending StopGuard strikes).
func (m *Manager) RecordMCPActivity(convID string) {
	cid := strings.TrimSpace(convID)
	if m == nil || cid == "" {
		return
	}
	raw, ok := m.mcpSuccessSeq.Load(cid)
	if !ok {
		cand := &atomic.Uint64{}
		cand.Store(1)
		actual, loaded := m.mcpSuccessSeq.LoadOrStore(cid, cand)
		if loaded {
			actual.(*atomic.Uint64).Add(1)
		}
	} else {
		raw.(*atomic.Uint64).Add(1)
	}

	now := m.nowForLineage().UTC()
	m.touchMemberActivityAtomic("", "", cid, now)
	for _, cm := range m.MembershipsForConversation(cid) {
		m.touchMemberActivityAtomic(cm.SwarmID, cm.MemberName, cid, now)
	}

	m.stopGuardMu.Lock()
	delete(m.stopGuard, cid)
	m.stopGuardMu.Unlock()

	for _, cm := range m.MembershipsForConversation(cid) {
		ls, err := m.getLiveShallow(cm.SwarmID)
		if err != nil || ls == nil || !ls.active.Load() {
			continue
		}
		if m.rlockHydrated(ls) != nil {
			continue
		}
		mem := ls.aggregate.Member(cm.MemberName)
		needsRecovery := mem != nil && mem.State == MemberStateMCPDetached
		if !needsRecovery {
			for _, ev := range ls.aggregate.Attention() {
				if ev.Pending && ev.Kind == "mcp_detached" && ev.MemberName == cm.MemberName {
					needsRecovery = true
					break
				}
			}
		}
		ls.mu.RUnlock()
		if !needsRecovery {
			continue
		}
		m.refreshChildEligibilitySnapshot(ls)
		if m.lockHydrated(ls) != nil {
			continue
		}
		if !ls.active.Load() || ls.aggregate.Status() != SwarmStatusActive {
			ls.mu.Unlock()
			continue
		}
		changed := false
		if mem = ls.aggregate.Member(cm.MemberName); mem != nil && mem.State != MemberStateKilled && mem.ConversationID == cid {
			resumedOK := true
			if mem.State == MemberStateMCPDetached {
				guard := ls.memberCursorGuardLocked(mem, "", mem.Role == RoleVerifier)
				if _, rErr := ls.aggregate.ResumeMemberForWorkGuarded(lifecycle.ObserveEnrollment(mem), false, now, guard); rErr == nil {
					changed = true
				} else {
					resumedOK = false
				}
			}
			if resumedOK {
				for _, ev := range ls.aggregate.Attention() {
					if ev.Pending && ev.Kind == "mcp_detached" && ev.MemberName == mem.Name {
						if _, rErr := ls.aggregate.ResolveAttention(ev, " [auto-resolved: member MCP activity resumed]"); rErr == nil {
							changed = true
						}
					}
				}
			}
		}
		if changed {
			ls.aggregate.Touch(now)
			m.markDirtyLocked(ls)
		}
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
		if changed {
			m.scheduleActiveConvsSync()
		}
	}
}

// RemoteTaskReworkDispatcher is an optional backward-compatible extension of
// FederationDispatcher allowing ClaimTask to forward rework notes / latest
// witness dissent rationales into remote task_dispatch frames without changing
// the FederationDispatcher interface.
type RemoteTaskReworkDispatcher interface {
	DispatchRemoteTaskWithNotes(ctx context.Context, swarmID string, mem *MemberRecord, task *TaskRecord, witnessNames []string, reworkNotes string) error
}

// LS returns the Manager's Language Server API client (nil-safe).
func (m *Manager) LS() lsclient.API {
	if m == nil {
		return nil
	}
	return m.ls
}

// BucketController returns the Manager's per-bucket AIMD quota controller.
func (m *Manager) BucketController() *BucketQuotaController {
	if m == nil {
		return nil
	}
	return m.bucketCtrl
}

// CongestionSnapshot returns the latest fail-open fleet congestion snapshot.
func (m *Manager) CongestionSnapshot() CongestionSnapshot {
	if m == nil {
		return CongestionSnapshot{Available: false}
	}
	if loader := m.congestion.Load(); loader != nil {
		return loader.Snapshot()
	}
	return CongestionSnapshot{Available: false}
}

// EnrichedModels fetches the live Language Server model catalog, refreshes bucket
// quota state, and returns models enriched with virtual bucket and congestion metadata.
func (m *Manager) EnrichedModels(ctx context.Context) ([]EnrichedModelInfo, error) {
	if m == nil || m.ls == nil {
		return nil, errors.New("language server client unavailable")
	}
	obs := m.beginCatalogObservation()
	models, err := m.ls.GetModels(ctx)
	if err != nil {
		return nil, err
	}
	models = obs.apply(models)
	return ModelMetadataForAPI(models, m.bucketCtrl, m.CongestionSnapshot()), nil
}

// UsageTracker returns the Manager's shared singleflight UsageTracker for token
// aggregation across TreeBudget polling and HTTP usage endpoints.
func (m *Manager) UsageTracker() *UsageTracker {
	if m == nil {
		return nil
	}
	return m.usageTracker
}

// SetAgentRegistry attaches a data-driven AgentRegistry to the swarm manager.
func (m *Manager) SetAgentRegistry(reg *AgentRegistry) {
	if m == nil {
		return
	}
	m.agentRegistry.Store(reg)
}

// AgentRegistry returns the attached data-driven AgentRegistry (may be nil if not loaded).
func (m *Manager) AgentRegistry() *AgentRegistry {
	if m == nil {
		return nil
	}
	return m.agentRegistry.Load()
}

// Impact returns the Manager's in-process Memoria impact recorder, or nil when
// none is attached (the default for tests and offline replay). Safe on a nil
// Manager and never acquires Manager locks.
func (m *Manager) Impact() *impact.Recorder {
	if m == nil {
		return nil
	}
	return m.impactRecorder.Load()
}

// SetImpactRecorder attaches or clears the Manager's Memoria impact recorder.
// Intended for live daemon initialization; tests and replay leave it nil by default.
func (m *Manager) SetImpactRecorder(rec *impact.Recorder) {
	if m == nil {
		return
	}
	m.impactRecorder.Store(rec)
}

// LoadAgentRegistry loads agents/*/{agent.json,config.yaml,agent.md} from pluginRoot/agents
// (or directly from pluginRoot if it already ends in "agents") and attaches the registry.
func (m *Manager) LoadAgentRegistry(pluginRoot string) error {
	if m == nil {
		return nil
	}
	dir := strings.TrimSpace(pluginRoot)
	if dir == "" {
		return nil
	}
	agentsDir := filepath.Join(dir, "agents")
	if _, err := os.Stat(agentsDir); err != nil {
		if filepath.Base(dir) == "agents" {
			agentsDir = dir
		}
	}
	reg, err := LoadAgentRegistry(agentsDir)
	if err != nil {
		return err
	}
	m.agentRegistry.Store(reg)
	return nil
}

// maxLocalActiveLimit returns the configured per-host NECTERE_MAX_LOCAL_ACTIVE cap race-safely.
func (m *Manager) maxLocalActiveLimit() int {
	if m == nil {
		return DefaultMaxLocalActive
	}
	return int(m.maxLocalActive.Load())
}

// SetPlacementPolicyProvider registers a dynamic provider (for example backed by
// UIPrefs) supplying the default Mode A mesh placement policy.
func (m *Manager) SetPlacementPolicyProvider(fn func() string) {
	if m == nil {
		return
	}
	if fn == nil {
		m.placementPolicyProvider.Store(nil)
		return
	}
	m.placementPolicyProvider.Store(&fn)
}

// DefaultPlacementPolicy returns the effective manager-level Mode A placement policy:
// live placementPolicyProvider -> NECTERE_MESH_PLACEMENT_POLICY -> auto_resource.
func (m *Manager) DefaultPlacementPolicy() string {
	if m != nil {
		if fn := m.placementPolicyProvider.Load(); fn != nil && *fn != nil {
			if raw := strings.TrimSpace((*fn)()); raw != "" {
				return NormalizePlacementPolicy(raw)
			}
		}
	}
	if raw := strings.TrimSpace(os.Getenv(EnvMeshPlacementPolicy)); raw != "" {
		return NormalizePlacementPolicy(raw)
	}
	return PlacementPolicyAutoResource
}

// SetChangeListener registers a lightweight non-blocking observer notified
// whenever a swarm snapshot is dirtied or a new board entry is appended.
func (m *Manager) SetChangeListener(fn func(swarmID string, boardSeq uint64)) {
	if m == nil {
		return
	}
	if fn == nil {
		m.onChange.Store(nil)
		return
	}
	m.onChange.Store(&fn)
}

func (m *Manager) notifyChange(swarmID string, boardSeq uint64) {
	if m == nil || swarmID == "" {
		return
	}
	if m.routing != nil && m.AgentRegistry() != nil && !m.closing.Load() {
		select {
		case m.routing.jobs <- swarmID:
		default:
			m.routing.dropped.Add(1)
		}
	}
	if fn := m.onChange.Load(); fn != nil && *fn != nil {
		(*fn)(swarmID, boardSeq)
	}
}

// NewManager creates or reloads the Nexum Swarm Manager.
// pluginDataDir may equal dataDir; sharded active_convs/<sha256>.json files are written there for fast-path hooks.
// When backend is nil, DefaultStoreBackendFromEnv selects sqlite (default), local, or postgres via NECTERE_STORE_BACKEND.
func NewManager(ls lsclient.API, dataDir, pluginDataDir string, backend StoreBackend) (*Manager, error) {
	if err := modelguide.Err(); err != nil {
		return nil, fmt.Errorf("model guides: %w", err)
	}
	if err := modeltaper.Err(); err != nil {
		return nil, fmt.Errorf("model tapers: %w", err)
	}
	fariDurable, err := fariDurableFromEnv()
	if err != nil {
		return nil, err
	}
	obHolder, err := obligations.Open(dataDir)
	if err != nil {
		return nil, err
	}
	journalStarted := false
	defer func() {
		if !journalStarted {
			obHolder.Close()
		}
	}()
	journalPermit, err := statebackend.ConfiguredJournal(context.Background(), dataDir)
	if err != nil {
		return nil, err
	}
	if pluginDataDir == "" {
		pluginDataDir = dataDir
	}
	swarmsRoot := filepath.Join(dataDir, "swarms")
	if err := os.MkdirAll(swarmsRoot, 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(pluginDataDir, 0o700); err != nil {
		return nil, err
	}
	key, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dataDir, "vault.key"))
	if err != nil {
		return nil, err
	}
	var operationJournal *statebackend.OperationJournal
	if journalPermit != nil {
		operationJournal, err = statebackend.OpenOperationJournal(dataDir, key, journalPermit)
		if err != nil {
			return nil, err
		}
		defer func() {
			if !journalStarted {
				_ = operationJournal.Close()
			}
		}()
	}
	if backend == nil {
		backend, err = DefaultStoreBackendFromEnv(swarmsRoot, key)
		if err != nil {
			return nil, err
		}
	}
	var home string
	if strings.TrimSpace(pluginDataDir) == "" && strings.TrimSpace(dataDir) == "" {
		home, _ = os.UserHomeDir()
	}
	brainDir := ""
	if strings.TrimSpace(os.Getenv("NECTERE_DISABLE_TRANSCRIPT_ARCHIVE")) != "1" {
		brainDir = activeconv.ResolveBrainDir(pluginDataDir, dataDir, home)
	}

	maxLocal := MaxLocalActiveFromEnv()
	m := &Manager{
		memory:            newSwarmMemory(dataDir),
		handoffs:          newSwarmHandoffStore(dataDir),
		waitQueue:         newSwarmWaitQueue(dataDir),
		chainer:           newSwarmFollowUpChainer(),
		plannerLessons:    cogitamus.NewLessonStore(dataDir),
		ls:                ls,
		hostRuntime:       host.New(ls),
		dataDir:           dataDir,
		pluginDataDir:     pluginDataDir,
		brainDir:          brainDir,
		vaultKey:          key,
		backend:           backend,
		operationJournal:  operationJournal,
		obligations:       obHolder,
		wt:                worktree.NewManager(filepath.Join(pluginDataDir, "worktrees")),
		pathIndex:         newPathLeaseIndex(),
		stranded:          newStrandedSwarmTracker(),
		recovery:          newQuotaGhostRecoveryState(),
		usageTracker:      NewUsageTracker(),
		routing:           newRoutingLedger(pluginDataDir),
		storeRegistry:     statebackend.NewRegistry(backend, statebackend.RegistryOptions{PerSwarmCacheBytes: nexumCacheBudgetBytesFromEnv(), TotalCacheBytes: nexumTotalCacheBudgetBytesFromEnv()}),
		flushInterval:     defaultDirtyFlushInterval,
		flushStop:         make(chan struct{}),
		flushDone:         make(chan struct{}),
		dirtyCh:           make(chan struct{}, 1),
		idxSyncCh:         make(chan struct{}, 1),
		writtenActiveConv: make(map[string]uint64),
		swarmConvEntries:  make(map[string]map[string]activeconv.SwarmMetaEntry),
		swarms:            make(map[string]*liveSwarm),
		byConv:            make(map[string][]ConvMembership),
		treeTrackers:      make(map[string]*rootTreeTracker),
		localActive:       newLocalActiveIndex(),
		quotaCtrl:         NewFamilyQuotaController(maxLocal),
		bucketCtrl:        NewBucketQuotaController(maxLocal),
		latencyTracker:    NewLatencyTracker(),
		taskResources:     resources.NewTaskReservations(),
		remoteTaskSlots:   make(map[string]string),
		wsDebounceTimers:  make(map[string]*time.Timer),
	}
	defer func() {
		if !journalStarted {
			m.closeFailedStartup()
		}
	}()
	m.dynamicModel = newDynamicModelController(m)
	m.contextCompact = newContextCompactController(m)
	m.latentProbes = latent.NewProbeStore(latent.ProbeGateConfig{})
	m.maxLocalActive.Store(int64(maxLocal))
	m.fariDurable.Store(fariDurable)
	m.bucketCtrl.SetModelProfile(driverModelProfile(ls))
	m.congestion.Store(DefaultCongestionLoader())
	m.effects = newEffectManagerState(m)
	m.wsBus = newWorkspaceBus(m)
	m.reviewPort = newReviewPortStore(m, dataDir)
	if hookSetter, ok := ls.(lsclient.RateLimitHookSetter); ok {
		hookSetter.SetOnRateLimit(func(path string, status int) {
			if m.closing.Load() {
				return
			}
			if inv, ok := m.ls.(lsclient.ModelsCacheInvalidator); ok {
				inv.InvalidateModelsCache()
			}
		})
	}
	m.waker = newWakeRouter(ls, defaultWakeDebounce, nil)
	m.waker.SetCallbacks(nil, m.isMemberWaitingExplicit, m.buildStartParkedKickoffPrefix)
	m.waker.SetObserver(m.onWakeObservation)
	if m.operationJournal != nil {
		m.waker.SetHostDelivery(m.journalHostWake)
	}
	m.waker.SetSwarmPrefixCallback(m.buildMultiSwarmWakePrefix)
	m.waker.SetSteeringPrefixCallback(m.buildMemberSteeringWakeContext)
	m.waker.SetCancelRemoteCallback(m.cancelRemoteTask)
	m.waker.SetScheduleGuard(m.checkWakeEligibility)
	m.waker.SetPreSendGuard(m.CheckWakeSendEligibility)
	m.promptSupervisor = newSwarmPromptSupervisor(m, ls, m.hostRuntime, 800*time.Millisecond)

	if err := m.loadExistingSwarms(); err != nil {
		return nil, err
	}
	m.seedSwarmMemory()
	if err := m.reconcileClaimOperationsOnStartup(); err != nil {
		return nil, err
	}
	if err := m.reconcileReportOperationsOnStartup(); err != nil {
		return nil, err
	}
	if err := m.reconcileReviewOperationsOnStartup(); err != nil {
		return nil, err
	}
	if err := m.reconcileSettlementOperationsOnStartup(); err != nil {
		return nil, err
	}
	if err := m.reconcileChildrenOnStartup(); err != nil {
		return nil, err
	}
	m.reconcilePendingEffectsOnStartup()
	m.reconcileActiveConvsOnStartup()
	if err := m.recoverLoadedSwarmCustodyAndAccords(); err != nil {
		m.ShutdownCustodyHost()
		return nil, err
	}
	m.startDirtyFlusher()
	if m.routing != nil {
		go m.runRoutingObserver()
	}
	m.promptSupervisor.Start()
	journalStarted = true
	m.resumeJournaledReworkOnStartup()
	m.ReconcilePendingReviewSlotWakes()
	if m.operationJournal != nil && m.ls != nil {
		m.deliveries.Go(func(ctx context.Context) {
			if err := m.resumeHostWakes(ctx); err != nil && ctx.Err() == nil {
				log.Printf("[swarm] resume host wake: %v", err)
			}
		})
	}
	return m, nil
}

func (m *Manager) recoverLoadedSwarmCustodyAndAccords() error {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	var targets []*liveSwarm
	for _, ls := range m.swarms {
		if ls == nil || !ls.active.Load() || !ls.aggregate.Hydrated() {
			continue
		}
		ls.mu.RLock()
		hasOpen := ls.hasOpenAccordsLocked()
		ls.mu.RUnlock()
		if hasOpen {
			targets = append(targets, ls)
		}
	}
	m.mu.RUnlock()
	for _, ls := range targets {
		if err := m.RecoverSwarmCustodyAndAccords(ls); err != nil {
			return err
		}
	}
	return nil
}

func (m *Manager) signalDirtyFlush() {
	if m == nil || m.closing.Load() || m.dirtyCh == nil {
		return
	}
	select {
	case m.dirtyCh <- struct{}{}:
	default:
	}
}

func (m *Manager) startDirtyFlusher() {
	coalesce := m.flushInterval
	if coalesce <= 0 {
		coalesce = defaultDirtyFlushInterval
	}
	go func() {
		defer close(m.flushDone)
		var timer *time.Timer
		var timerC <-chan time.Time
		stopTimer := func() {
			if timer != nil {
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timerC = nil
			}
		}
		defer stopTimer()
		for {
			select {
			case <-m.flushStop:
				return
			case <-m.idxSyncCh:
				m.syncActiveConvsIndex()
			case <-m.dirtyCh:
				if timerC == nil {
					if timer == nil {
						timer = time.NewTimer(coalesce)
					} else {
						timer.Reset(coalesce)
					}
					timerC = timer.C
				}
			case <-timerC:
				timerC = nil
				m.FlushDirty()
			}
		}
	}()
}

// FlushDirty persists any swarms with coalesced cursor, wake, or attention updates.
// By default snapshots are taken under ls.mu and SaveDirty executes off-lock under
// per-swarm flushMu with monotonic flushSeq ordering; set NECTERE_SYNC_FLUSH=1 to
// force legacy in-lock flushing.
func (m *Manager) FlushDirty() {
	m.mu.RLock()
	list := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls.dirty.Load() || ls.idxDirty.Load() || ls.flushPendingCount.Load() > 0 {
			list = append(list, ls)
		}
	}
	m.mu.RUnlock()

	if len(list) == 0 {
		return
	}
	anyIdxDirty := false
	for _, ls := range list {
		if ls.dirty.Load() || ls.flushPendingCount.Load() > 0 {
			if err := ls.flushDirtyIfNeeded(false); err != nil && !m.closing.Load() {
				m.signalDirtyFlush()
			}
			if ls.active.Load() {
				anyIdxDirty = true
			}
		}
		if ls.idxDirty.Load() {
			anyIdxDirty = true
		}
	}
	if anyIdxDirty {
		m.syncActiveConvsIndex()
	}
}

// Close stops background watchdog, wakeRouter, and dirty-flusher goroutines cleanly,
// flushes all pending dirty state, releases resident store leases, and closes any
// closeable StoreBackend (such as SQLStoreBackend).
func (m *Manager) Close() {
	if m.obligations != nil {
		defer m.obligations.Close()
	}
	m.asyncMu.Lock()
	m.closing.Store(true)
	m.asyncMu.Unlock()
	m.deliveries.Stop()
	if pool := m.execProcesses.Load(); pool != nil {
		pool.Close()
	}
	m.closeFariPool()
	m.SetFariRecorder(nil)
	m.stopScheduledWakes()
	if m.waker != nil {
		m.waker.Stop()
	}
	if m.promptSupervisor != nil {
		m.promptSupervisor.Stop()
	}
	m.stopWorkspaceDebounceTimers()
	if m.wsBus != nil {
		m.wsBus.close()
	}
	m.flushCloseMu.Lock()
	if !m.flushStopped {
		m.flushStopped = true
		close(m.flushStop)
	}
	m.flushCloseMu.Unlock()
	<-m.flushDone
	if m.routing != nil {
		<-m.routing.done
	}
	m.asyncWG.Wait()
	m.dynamicModel.close()
	m.contextCompact.close()
	m.closeExperiments()
	m.stopJevHooks()
	m.closeTurnLoop()
	m.stopArchivePool()
	m.FlushDirty()
	m.ShutdownCustodyHost()

	m.mu.RLock()
	allSwarms := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		allSwarms = append(allSwarms, ls)
	}
	m.mu.RUnlock()
	for _, ls := range allSwarms {
		ls.mu.Lock()
		ls.closeFariLocked("")
		ls.localCoord.close()
		ls.closeCodexLocked()
		draft := ls.detachScriptumLocked()
		ls.mu.Unlock()
		draft.close()
	}
	if len(allSwarms) > 0 {
		workers := min(8, len(allSwarms))
		if workers <= 1 {
			for _, ls := range allSwarms {
				UnregisterBlackboardPutHook(ls.swarmID)
				_ = ls.residency.MarkClosing()
			}
		} else {
			jobs := make(chan *liveSwarm, len(allSwarms))
			for _, ls := range allSwarms {
				jobs <- ls
			}
			close(jobs)
			var closeWG sync.WaitGroup
			for i := 0; i < workers; i++ {
				closeWG.Add(1)
				go func() {
					defer closeWG.Done()
					for ls := range jobs {
						UnregisterBlackboardPutHook(ls.swarmID)
						_ = ls.residency.MarkClosing()
					}
				}()
			}
			closeWG.Wait()
		}
	}
	_ = m.storeRegistry.Close()
	m.closeEffectOutboxes()
	if m.wt != nil {
		_ = m.wt.Close()
	}
	_ = m.CloseCoW(context.Background())
	if closer, ok := m.backend.(io.Closer); ok {
		_ = closer.Close()
	}
	if m.operationJournal != nil {
		if err := m.operationJournal.Close(); err != nil {
			log.Printf("[swarm] close operation journal: %v", err)
		}
	}
	m.clearRuntimeCachesOnClose()
}

// SetTimingForTests overrides prompt supervisor poll interval and wake debounce for fast hermetic tests.
func (m *Manager) SetTimingForTests(pollInterval, wakeDebounce time.Duration) {
	if strings.TrimSpace(os.Getenv(EnvCongestionPickerPath)) == "" {
		// Insulate hermetic tests from live host congestion picker shifts.
		m.congestion.Store(nil)
	}
	if m.waker != nil && wakeDebounce > 0 {
		m.waker.SetDebounce(wakeDebounce)
	}
	if m.promptSupervisor != nil && pollInterval > 0 {
		m.promptSupervisor.Stop()
		m.promptSupervisor = newSwarmPromptSupervisor(m, m.ls, m.hostRuntime, pollInterval)
		m.promptSupervisor.Start()
	}
}

// SetCongestionLoaderForTests overrides (or disables when nil) the fleet congestion
// loader for hermetic tests.
func (m *Manager) SetCongestionLoaderForTests(loader *CongestionLoader) {
	if m == nil {
		return
	}
	m.congestion.Store(loader)
}

// SetStrandedSwarmTimingForTests overrides the stranded-swarm re-wake and auto-cancel
// ladder timing for tests.
func (m *Manager) SetStrandedSwarmTimingForTests(rewakeInterval, failTimeout time.Duration, rewakeEnabled, failEnabled bool) {
	if m == nil {
		return
	}
	if m.stranded == nil {
		m.stranded = newStrandedSwarmTracker()
	}
	m.stranded.setTiming(rewakeInterval, failTimeout, rewakeEnabled, failEnabled)
}

// CheckStrandedSwarmsForTests runs a single stranded-swarm evaluation pass at now.
func (m *Manager) CheckStrandedSwarmsForTests(ctx context.Context, now time.Time) {
	if m != nil {
		m.checkStrandedSwarms(ctx, now)
	}
}

// SetWakeRetryBackoffsForTests overrides RUNNING-wake retry backoff delays for tests.
func (m *Manager) SetWakeRetryBackoffsForTests(backoffs []time.Duration) {
	if m.waker != nil {
		m.waker.SetRetryBackoffs(backoffs)
	}
}

// SetBrainDirForTests overrides the Antigravity brain directory used for transcript archival on kill.
func (m *Manager) SetBrainDirForTests(dir string) {
	m.brainDir = dir
	m.brainDirDenied.Store(false)
}

func (m *Manager) executionHost() *host.Adapter {
	if m.hostRuntime != nil {
		return m.hostRuntime
	}
	return host.New(m.ls)
}
