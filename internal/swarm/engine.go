package swarm

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/nexumledger"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/worktree"
	"github.com/WillBeebe/nexum/v2/nex"
)

const (
	defaultDirtyFlushInterval   = 250 * time.Millisecond
	maxAttentionEvents          = 200
	maxSpawnBoardTextLen          = 240
	maxReviewBoardTextLen         = 400
	maxReworkDissentAssessmentLen = 1600
	defaultCompactBoardCap        = 240
	defaultReadOptionsLimit     = 50
	maxWakeTaskTextLen          = 2000
	wakeTaskTextTruncatedSuffix = "...[truncated; call nex_swarm_status for full task]"
)

// ErrQueueEmpty is returned by ClaimTask(NextReady=true) when no ready unclaimed task is available.
var ErrQueueEmpty = errors.New("no ready unclaimed tasks available")

var stateTmpSeq atomic.Uint64

type liveSwarm struct {
	mu      sync.RWMutex
	swarmID string
	depth   int
	dir     string
	state   *SwarmSnapshot

	// Leaf-locked store handle lifecycle (strictly below Manager.mu and ls.mu).
	storesMu       sync.Mutex
	stores         *NexumStores
	storesLease    *SwarmDBLease
	storesRefs     int
	storesClosing  bool
	releaseOnIdle  bool
	storesCapBytes int64

	vault      *KeyVault
	artifacts  *ArtifactStore
	stateStore SwarmStateStore
	// sqlState is strictly immutable once initialized in InitSwarm/loadExistingSwarms
	// before ls is published into Manager.swarms, so unlocked/RLock nil checks are race-free.
	sqlState      *sqlStateStore
	dirtySet      SwarmDirtySet
	boardPath     string
	statePath     string
	boardCache    []BoardEntry
	boardLoaded   bool
	readyCacheKey string
	readyCache    []string
	witnessRR     uint64

	// Per-task inFlightOp serialization and provisional witness load reservations (guarded by ls.mu.Lock()).
	inFlightOps          map[string]uint64
	provisionalWitnesses map[string][]string
	nextOpSeq            uint64

	// Fractal lineage tracker, lazy verifier pool vault reference, and post-unlock effect queue.
	treeTracker       *rootTreeTracker
	verifierPoolVault *KeyVault
	verifierPoolFloor map[string]int
	pendingEffects    postUnlockEffects

	// Leaf-locked typed blackboard store and Track 4.2 thread/rate-limit state.
	bbMu        sync.Mutex
	blackboard  *BlackboardStore
	threadTTL   map[string]int
	peerWakeLog map[string][]time.Time

	boardLoadedAtomic     atomic.Bool
	lastCheckedCacheBytes atomic.Int64
	lastActivityUnixNano  atomic.Int64
	active                atomic.Bool
	dirty                 atomic.Bool
	idxDirty              atomic.Bool
	mgr                   *Manager
}

// Manager owns all live and historical Two-Plane Nexum Swarms, their encrypted
// Nexum stores, member key vaults, content-addressed artifacts, git worktrees,
// event-driven wake router, coalesced async persistence flusher, and Zero-HITL watchdog.
type Manager struct {
	ls            lsclient.API
	dataDir       string
	pluginDataDir string
	brainDir       string
	brainDirDenied atomic.Bool
	vaultKey      []byte
	backend       StoreBackend
	wt            *worktree.Manager
	waker         *wakeRouter
	watchdog      *swarmWatchdog
	pathIndex     *pathLeaseIndex
	wsBus         *workspaceBus
	usageTracker  *UsageTracker

	nexumCacheBytesPerSwarm int64
	nexumTotalCacheCapBytes int64
	rebalanceInFlight       atomic.Bool
	rebalanceMu             sync.Mutex
	lastCacheTrimAt         time.Time
	cacheClockNow           func() time.Time

	flushInterval time.Duration
	flushStop     chan struct{}
	flushDone     chan struct{}
	idxSyncCh     chan struct{}
	flushCloseMu  sync.Mutex
	flushStopped  bool
	asyncWG       sync.WaitGroup
	closing       atomic.Bool

	mu                   sync.RWMutex
	syncIdxMu            sync.Mutex
	writtenActiveConv    map[string]string // convID -> marshaled normalized activeconv.Meta JSON
	swarms               map[string]*liveSwarm
	byConv               map[string][]ConvMembership // conversationID -> memberships sorted by (Depth asc, SwarmID asc)
	treeTrackers         map[string]*rootTreeTracker // rootSwarmID -> leaf-locked tree tracker
	localActive          *localActiveIndex           // per-host NECTERE_MAX_LOCAL_ACTIVE tracker
	maxLocalActive       int
	quotaCtrl            *FamilyQuotaController
	bucketCtrl           *BucketQuotaController
	congestion           *CongestionLoader
	latencyTracker       *LatencyTracker
	lineageClockNow      func() time.Time
	aimdSlotsMu          sync.Mutex
	aimdTaskSlots        map[string]aimdTaskSlot // "swarmID:taskName" -> family/bucket/429 tracking
	peerWakeCap          int
	peerWakeWindow       time.Duration
	escalationNotifier   EscalationNotifier
	federationDispatcher FederationDispatcher
	wsMeshDispatcher     atomic.Pointer[WorkspaceMeshDispatcher]
	wsDebounceMu         sync.Mutex
	wsDebounceTimers     map[string]*time.Timer
	onChange             atomic.Pointer[func(swarmID string, boardSeq uint64)]
}

type aimdTaskSlot struct {
	family   string
	bucketID string
	had429   bool
}

// RemoteTaskReworkDispatcher is an optional backward-compatible extension of
// FederationDispatcher allowing ClaimTask to forward rework notes / latest
// witness dissent rationales into remote task_dispatch frames without changing
// the FederationDispatcher interface.
type RemoteTaskReworkDispatcher interface {
	DispatchRemoteTaskWithNotes(ctx context.Context, swarmID string, mem *MemberRecord, task *TaskRecord, witnessNames []string, reworkNotes string) error
}

// buildClaimReworkNotes constructs rework guidance for a claimed task from
// wakeReasonOverride and (on gen > 1) any prior rejection reason / witness
// dissent rationales before claimTaskLocked resets rec.Reviews and rec.ResolutionReason.
func buildClaimReworkNotes(wakeReasonOverride string, nextGen uint64, resolutionReason string, priorReviews []ReviewRecord) string {
	var dissentNotes []string
	if nextGen > 1 {
		for _, rev := range priorReviews {
			if rev.Dissent && strings.TrimSpace(rev.Assessment) != "" {
				dissentNotes = append(dissentNotes, fmt.Sprintf("@%s: %s", rev.Witness, truncateText(strings.TrimSpace(rev.Assessment), maxReworkDissentAssessmentLen)))
			}
		}
	}
	if notes := strings.TrimSpace(wakeReasonOverride); notes != "" {
		if len(dissentNotes) > 0 && !strings.Contains(notes, "Dissent:") {
			notes += " | Dissent: " + strings.Join(dissentNotes, "; ")
		}
		return notes
	}
	if nextGen <= 1 {
		return ""
	}
	var parts []string
	if reason := strings.TrimSpace(resolutionReason); reason != "" {
		parts = append(parts, reason)
	}
	if len(dissentNotes) > 0 {
		parts = append(parts, "Dissent: "+strings.Join(dissentNotes, "; "))
	}
	return strings.Join(parts, " | ")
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
	if m == nil || m.congestion == nil {
		return CongestionSnapshot{Available: false}
	}
	return m.congestion.Snapshot()
}

// EnrichedModels fetches the live Language Server model catalog, refreshes bucket
// quota state, and returns models enriched with virtual bucket and congestion metadata.
func (m *Manager) EnrichedModels(ctx context.Context) ([]EnrichedModelInfo, error) {
	if m == nil || m.ls == nil {
		return nil, errors.New("language server client unavailable")
	}
	models, err := m.ls.GetModels(ctx)
	if err != nil {
		return nil, err
	}
	if m.bucketCtrl != nil {
		m.bucketCtrl.UpdateFromModels(models)
	}
	if m.quotaCtrl != nil {
		m.quotaCtrl.UpdateFromModels(models)
	}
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
	if fn := m.onChange.Load(); fn != nil && *fn != nil {
		(*fn)(swarmID, boardSeq)
	}
}

// NewManager creates or reloads the Nexum Swarm Manager.
// pluginDataDir may equal dataDir; sharded active_convs/<sha256>.json files are written there for fast-path hooks.
// When backend is nil, DefaultStoreBackendFromEnv selects sqlite (default), local, or postgres via NECTERE_STORE_BACKEND.
func NewManager(ls lsclient.API, dataDir, pluginDataDir string, backend StoreBackend) (*Manager, error) {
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
		ls:                      ls,
		dataDir:                 dataDir,
		pluginDataDir:           pluginDataDir,
		brainDir:                brainDir,
		vaultKey:                key,
		backend:                 backend,
		wt:                      worktree.NewManager(filepath.Join(pluginDataDir, "worktrees")),
		pathIndex:               newPathLeaseIndex(),
		usageTracker:            NewUsageTracker(),
		nexumCacheBytesPerSwarm: nexumCacheBudgetBytesFromEnv(),
		nexumTotalCacheCapBytes: nexumTotalCacheBudgetBytesFromEnv(),
		flushInterval:           defaultDirtyFlushInterval,
		flushStop:               make(chan struct{}),
		flushDone:               make(chan struct{}),
		idxSyncCh:               make(chan struct{}, 1),
		writtenActiveConv:       make(map[string]string),
		swarms:                  make(map[string]*liveSwarm),
		byConv:                  make(map[string][]ConvMembership),
		treeTrackers:            make(map[string]*rootTreeTracker),
		localActive:             newLocalActiveIndex(),
		maxLocalActive:          maxLocal,
		quotaCtrl:               NewFamilyQuotaController(maxLocal),
		bucketCtrl:              NewBucketQuotaController(maxLocal),
		congestion:              DefaultCongestionLoader(),
		latencyTracker:          NewLatencyTracker(),
		aimdTaskSlots:           make(map[string]aimdTaskSlot),
		wsDebounceTimers:        make(map[string]*time.Timer),
	}
	m.wsBus = newWorkspaceBus(pluginDataDir, m.nowForLineage)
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
	m.waker = newWakeRouter(ls, defaultWakeDebounce, m.onMemberWoken)
	m.waker.SetCallbacks(m.onWakeDeferred, m.isMemberWaitingExplicit, m.buildStartParkedKickoffPrefix)
	m.waker.SetSwarmPrefixCallback(m.buildMultiSwarmWakePrefix)
	m.waker.SetModelResolverCallback(m.resolveWakePlanModel)
	m.waker.SetRateLimitCallback(m.onWakeRateLimit)
	m.watchdog = newSwarmWatchdog(m, ls, 800*time.Millisecond)

	if err := m.loadExistingSwarms(); err != nil {
		return nil, err
	}
	m.reconcileActiveConvsOnStartup()
	m.startDirtyFlusher()
	m.watchdog.Start()
	return m, nil
}

func (m *Manager) startDirtyFlusher() {
	interval := m.flushInterval
	if interval <= 0 {
		interval = defaultDirtyFlushInterval
	}
	go func() {
		defer close(m.flushDone)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-m.flushStop:
				return
			case <-m.idxSyncCh:
				m.syncActiveConvsIndex()
			case <-ticker.C:
				m.FlushDirty()
			}
		}
	}()
}

// FlushDirty persists any swarms with coalesced cursor, wake, or attention updates.
func (m *Manager) FlushDirty() {
	m.mu.RLock()
	list := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls.dirty.Load() || ls.idxDirty.Load() {
			list = append(list, ls)
		}
	}
	m.mu.RUnlock()

	if len(list) == 0 {
		return
	}
	anyActiveFlushed := false
	for _, ls := range list {
		ls.mu.Lock()
		if ls.dirty.Load() {
			_ = ls.flushDirtyLocked()
			if ls.active.Load() {
				anyActiveFlushed = true
			}
		}
		if ls.idxDirty.Swap(false) && ls.active.Load() {
			anyActiveFlushed = true
		}
		ls.mu.Unlock()
	}
	if anyActiveFlushed {
		m.syncActiveConvsIndex()
	}
}

// Close stops background watchdog, wakeRouter, and dirty-flusher goroutines cleanly,
// flushes all pending dirty state, releases resident store leases, and closes any
// closeable StoreBackend (such as SQLStoreBackend).
func (m *Manager) Close() {
	m.closing.Store(true)
	if m.waker != nil {
		m.waker.Stop()
	}
	if m.watchdog != nil {
		m.watchdog.Stop()
	}
	m.stopWorkspaceDebounceTimers()
	m.flushCloseMu.Lock()
	if !m.flushStopped {
		m.flushStopped = true
		close(m.flushStop)
	}
	m.flushCloseMu.Unlock()
	<-m.flushDone
	m.asyncWG.Wait()
	m.FlushDirty()

	m.mu.RLock()
	allSwarms := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		allSwarms = append(allSwarms, ls)
	}
	m.mu.RUnlock()
	for _, ls := range allSwarms {
		_ = m.markSwarmStoresClosing(ls)
	}
	if closer, ok := m.backend.(io.Closer); ok {
		_ = closer.Close()
	}
}

// SetTimingForTests overrides watchdog poll interval and wake debounce for fast hermetic tests.
func (m *Manager) SetTimingForTests(pollInterval, wakeDebounce time.Duration) {
	if m.waker != nil && wakeDebounce > 0 {
		m.waker.SetDebounce(wakeDebounce)
	}
	if m.watchdog != nil && pollInterval > 0 {
		stall := m.watchdog.witnessStallTimeout
		escalate := m.watchdog.witnessEscalateTimeout
		activeStall := m.watchdog.activeStallTimeout
		m.watchdog.Stop()
		m.watchdog = newSwarmWatchdog(m, m.ls, pollInterval)
		if stall > 0 {
			m.watchdog.SetWitnessStallTimeout(stall)
		}
		if escalate > 0 {
			m.watchdog.SetWitnessEscalateTimeout(escalate)
		}
		if activeStall > 0 {
			m.watchdog.SetActiveStallTimeout(activeStall)
		}
		m.watchdog.Start()
	}
}

// SetWitnessStallTimeoutForTests overrides the 90s witness liveness fallback threshold for tests.
func (m *Manager) SetWitnessStallTimeoutForTests(d time.Duration) {
	if m.watchdog != nil && d > 0 {
		m.watchdog.SetWitnessStallTimeout(d)
	}
}

// SetActiveStallTimeoutForTests overrides the active-lease IDLE recovery threshold for tests.
func (m *Manager) SetActiveStallTimeoutForTests(d time.Duration) {
	if m.watchdog != nil && d > 0 {
		m.watchdog.SetActiveStallTimeout(d)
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

func (m *Manager) loadExistingSwarms() error {
	swarmsRoot := filepath.Join(m.dataDir, "swarms")
	entries, err := os.ReadDir(swarmsRoot)
	if err != nil {
		return nil
	}
	var historical []*liveSwarm
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join(swarmsRoot, e.Name())
		statePath := filepath.Join(dir, "state.json")

		// Resolve backend mode fail-closed and load from SQLite nexum.db BEFORE falling back to state.json.
		stateStore, sErr := NewSwarmStateStore(dir, e.Name(), 0, m.backend)
		if sErr != nil {
			continue
		}
		st, loadErr := stateStore.LoadSnapshot()
		if loadErr != nil && errors.Is(loadErr, os.ErrNotExist) && stateStore.BackendMode() == StoreBackendSQLite {
			// Fallback to legacy state.json only when nexum.db has no swarm_meta row.
			ff := newFlatFileStateStore(dir)
			if ffSnap, ffErr := ff.LoadSnapshot(); ffErr == nil && ffSnap != nil && ffSnap.SwarmID != "" {
				st = ffSnap
				loadErr = nil
				stateStore = ff
			}
		}
		if loadErr != nil || st == nil || st.SwarmID == "" {
			_ = closeBackendSwarmDB(m.backend, e.Name())
			continue
		}
		normalizeLoadedSnapshot(st)
		depth := 0
		if st.Lineage != nil && st.Lineage.Depth > 0 {
			depth = st.Lineage.Depth
			if stateStore.BackendMode() == StoreBackendSQLite {
				if reStore, rErr := NewSwarmStateStore(dir, st.SwarmID, depth, m.backend); rErr == nil {
					stateStore = reStore
				}
			}
		}
		sqlSt, _ := stateStore.(*sqlStateStore)

		ls := &liveSwarm{
			swarmID:     st.SwarmID,
			depth:       depth,
			dir:         dir,
			state:       st,
			stateStore:  stateStore,
			sqlState:    sqlSt,
			boardPath:   filepath.Join(dir, "board.jsonl"),
			statePath:   statePath,
			inFlightOps: make(map[string]uint64),
			mgr:         m,
		}
		if !st.UpdatedAt.IsZero() {
			ls.lastActivityUnixNano.Store(st.UpdatedAt.UnixNano())
		} else {
			ls.lastActivityUnixNano.Store(time.Now().UnixNano())
		}

		// Eagerly open NexumStores, KeyVault, and ArtifactStore ONLY for active swarms.
		// Terminal (completed/cancelled/pruned) historical swarms stay lazy until accessed via getLive/VerifySwarmProofs.
		if st.Status == SwarmStatusActive {
			stores, lease, err := openSwarmStoresWithLeaseAtDepth(m.backend, st.SwarmID, depth)
			if err != nil {
				continue
			}
			if m.nexumCacheBytesPerSwarm != 0 {
				applyNexumCacheBudget(stores, m.nexumCacheBytesPerSwarm)
			}
			vault, err := OpenKeyVault(filepath.Join(dir, "vault.enc"), st.SwarmID, m.vaultKey)
			if err != nil {
				if lease != nil {
					_ = lease.Release()
				}
				continue
			}
			arts, err := OpenArtifactStore(filepath.Join(dir, "artifacts"))
			if err != nil {
				if lease != nil {
					_ = lease.Release()
				}
				continue
			}
			ls.stores = stores
			ls.storesLease = lease
			if m.nexumCacheBytesPerSwarm > 0 {
				ls.storesCapBytes = m.nexumCacheBytesPerSwarm
			}
			ls.vault = vault
			ls.artifacts = arts
			ls.active.Store(true)
			m.swarms[st.SwarmID] = ls
			parentID := ""
			parentTask := ""
			if st.Lineage != nil {
				parentID = st.Lineage.ParentSwarmID
				parentTask = st.Lineage.ParentTaskName
			}
			if st.CoordinatorConvID != "" {
				m.addConvMembershipLocked(st.CoordinatorConvID, ConvMembership{
					SwarmID:        st.SwarmID,
					MemberName:     RoleCoordinator,
					Role:           RoleCoordinator,
					Depth:          depth,
					ParentSwarmID:  parentID,
					ParentTaskName: parentTask,
				})
			}
			for _, mem := range st.Members {
				if mem != nil && mem.ConversationID != "" && mem.State != MemberStateKilled {
					m.addConvMembershipLocked(mem.ConversationID, ConvMembership{
						SwarmID:        st.SwarmID,
						MemberName:     mem.Name,
						Role:           mem.Role,
						Depth:          depth,
						ParentSwarmID:  parentID,
						ParentTaskName: parentTask,
					})
					if mem.Worktree != nil {
						m.registerWorktreeWorkspace(st.SwarmID, mem.Worktree)
					}
				}
			}
			if m.pathIndex != nil {
				m.pathIndex.RegisterSwarmWorkspaces(st.SwarmID, st.WorkspaceURIs)
				m.restoreSwarmPathLeasesLocked(ls)
			}
			m.registerSwarmWorkspace(st.SwarmID, st.Title, st.GoalPurpose, st.WorkspaceURIs)
		} else {
			ls.active.Store(false)
			ls.releaseOnIdle = true
			// Release any temporary SQLite handle opened by LoadSnapshot so historical swarms stay lazy.
			_ = closeBackendSwarmDB(m.backend, st.SwarmID)
			m.swarms[st.SwarmID] = ls
			historical = append(historical, ls)
		}
	}

	// Pass 2: Initialize per-root treeTrackers, pool verifier mirrors, and active execution slots
	// in strictly ascending (Depth, SwarmID) order so root vaults & trackers exist before children attach.
	loaded := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		loaded = append(loaded, ls)
	}
	sort.Slice(loaded, func(i, j int) bool {
		if loaded[i].depth != loaded[j].depth {
			return loaded[i].depth < loaded[j].depth
		}
		return loaded[i].swarmID < loaded[j].swarmID
	})
	for _, ls := range loaded {
		st := ls.state
		rootID := st.SwarmID
		parentID := ""
		poolID := ""
		if st.Lineage != nil {
			if st.Lineage.RootSwarmID != "" {
				rootID = st.Lineage.RootSwarmID
			}
			parentID = st.Lineage.ParentSwarmID
			poolID = st.Lineage.VerifierPoolSwarmID
		}
		pol := effectiveRecursionPolicy(st.Recursion)
		var b TreeBudget
		if st.Budget != nil {
			b = *st.Budget
		}
		tr := m.treeTrackers[rootID]
		if tr == nil {
			tr = newRootTreeTracker(rootID, pol, b, m.nowForLineage())
			m.treeTrackers[rootID] = tr
		}
		ls.treeTracker = tr
		isAct := ls.active.Load()
		actTime := st.UpdatedAt
		if actTime.IsZero() {
			actTime = m.nowForLineage().UTC()
		}
		tr.RegisterSwarm(st.SwarmID, parentID, &ls.lastActivityUnixNano, isAct, actTime)
		if isAct && ls.depth > 0 && st.Budget != nil {
			tr.RegisterChildBudget(st.SwarmID, *st.Budget)
		}
		if isAct && ls.vault != nil {
			tr.SetPoolVault(st.SwarmID, ls.vault, st.CoordinatorConvID)
		}
		if poolID != "" {
			ls.verifierPoolVault = tr.PoolVault(poolID)
		}
		if isAct {
			for _, mem := range st.Members {
				if mem == nil || mem.State == MemberStateKilled {
					continue
				}
				if mem.ConversationID != "" {
					tr.RegisterExistingMember(st.SwarmID, mem.ConversationID)
				}
				if mem.Role == RoleVerifier && !mem.Inherited {
					tr.UpsertPoolVerifier(st.SwarmID, poolVerifierInfo{
						Name:             mem.Name,
						ConvID:           mem.ConversationID,
						PublicID:         mem.PublicID,
						ModelEnum:        mem.ModelEnum,
						ModelLabel:       mem.ModelLabel,
						ModelRequested:   mem.ModelRequested,
						ModelFamily:      nonEmpty(mem.ModelFamily, inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)),
						CostTier:         mem.CostTier,
						Transport:        mem.Transport,
						ComlinkPeer:      mem.ComlinkPeer,
						ComlinkCallID:    mem.ComlinkCallID,
						ReviewsCompleted: mem.ReviewsCompleted,
					})
				}
			}
			for _, t := range st.Tasks {
				if t != nil && t.Status == TaskStatusActive && t.Assignee != "" {
					if am := st.Members[t.Assignee]; am != nil && am.State != MemberStateKilled && am.ConversationID != "" {
						tr.TryAcquireConcurrentActive(st.SwarmID, am.ConversationID, t.Name)
						if isLocalActiveConvEligible(am.ConversationID, am.Transport) && m.localActive != nil {
							m.localActive.TryAcquire(st.SwarmID, am.ConversationID, t.Name, m.maxLocalActive)
						}
					}
				}
			}
		}
	}

	// Populate historical memberships into byConv so post-finish read-only calls stay backward-compatible.
	for _, ls := range historical {
		st := ls.state
		parentID := ""
		parentTask := ""
		if st.Lineage != nil {
			parentID = st.Lineage.ParentSwarmID
			parentTask = st.Lineage.ParentTaskName
		}
		if st.CoordinatorConvID != "" && len(m.byConv[st.CoordinatorConvID]) == 0 {
			m.addConvMembershipLocked(st.CoordinatorConvID, ConvMembership{
				SwarmID:        st.SwarmID,
				MemberName:     RoleCoordinator,
				Role:           RoleCoordinator,
				Depth:          ls.depth,
				ParentSwarmID:  parentID,
				ParentTaskName: parentTask,
			})
		}
		for _, mem := range st.Members {
			if mem != nil && mem.ConversationID != "" && len(m.byConv[mem.ConversationID]) == 0 {
				m.addConvMembershipLocked(mem.ConversationID, ConvMembership{
					SwarmID:        st.SwarmID,
					MemberName:     mem.Name,
					Role:           mem.Role,
					Depth:          ls.depth,
					ParentSwarmID:  parentID,
					ParentTaskName: parentTask,
				})
			}
		}
	}
	return nil
}

func (m *Manager) restoreSwarmPathLeasesLocked(ls *liveSwarm) {
	if m == nil || m.pathIndex == nil || ls == nil || ls.state == nil {
		return
	}
	for _, tn := range ls.state.TaskOrder {
		t := ls.state.Tasks[tn]
		if t == nil {
			continue
		}
		switch t.Status {
		case TaskStatusActive, TaskStatusReported, TaskStatusReviewed, TaskStatusWaitingPaths:
		default:
			continue
		}
		if t.Assignee != "" {
			if am := ls.state.Members[t.Assignee]; am != nil && am.WorkspaceMode == WorkspaceWorktree {
				continue
			}
		}
		if len(t.OwnedPaths) == 0 && len(t.ReadPaths) == 0 {
			continue
		}
		req := ls.buildPathLeaseReqLocked(t, t.Assignee)
		m.pathIndex.RestoreTaskLease(ls.state.WorkspaceURIs, req, t.Status, ls.state.PathLeaseMode)
	}
}

// ensureHydrated lazily opens NexumStores, KeyVault, and ArtifactStore for historical swarms on demand.
func (m *Manager) ensureHydrated(ls *liveSwarm) error {
	if ls == nil {
		return errors.New("nil swarm")
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()

	ls.storesMu.Lock()
	needStores := ls.stores == nil
	ls.storesMu.Unlock()
	if needStores {
		stores, lease, err := openSwarmStoresWithLeaseAtDepth(m.backend, ls.swarmID, ls.depth)
		if err != nil {
			return fmt.Errorf("lazy open nexum stores for %q: %w", ls.swarmID, err)
		}
		if m.nexumCacheBytesPerSwarm != 0 {
			applyNexumCacheBudget(stores, m.nexumCacheBytesPerSwarm)
		}
		ls.storesMu.Lock()
		if ls.stores == nil {
			ls.stores = stores
			ls.storesLease = lease
			if m.nexumCacheBytesPerSwarm > 0 {
				ls.storesCapBytes = m.nexumCacheBytesPerSwarm
			}
		} else if lease != nil {
			_ = lease.Release()
		}
		ls.storesMu.Unlock()
	}
	if ls.vault == nil {
		vault, err := OpenKeyVault(filepath.Join(ls.dir, "vault.enc"), ls.state.SwarmID, m.vaultKey)
		if err != nil {
			return fmt.Errorf("lazy open keyvault for %q: %w", ls.state.SwarmID, err)
		}
		ls.vault = vault
	}
	if ls.artifacts == nil {
		arts, err := OpenArtifactStore(filepath.Join(ls.dir, "artifacts"))
		if err != nil {
			return fmt.Errorf("lazy open artifact store for %q: %w", ls.state.SwarmID, err)
		}
		ls.artifacts = arts
	}
	return nil
}

func (m *Manager) ensureArtifacts(ls *liveSwarm) (*ArtifactStore, error) {
	if ls == nil {
		return nil, errors.New("nil swarm")
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	if ls.artifacts == nil {
		arts, err := OpenArtifactStore(filepath.Join(ls.dir, "artifacts"))
		if err != nil {
			return nil, err
		}
		ls.artifacts = arts
	}
	return ls.artifacts, nil
}

func allRequiredWitnessesReviewed(t *TaskRecord) bool {
	if t == nil {
		return false
	}
	for _, rw := range t.RequiredWitnesses {
		if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == rw }) {
			return false
		}
	}
	return true
}

func missingRequiredWitnesses(t *TaskRecord) []string {
	if t == nil {
		return nil
	}
	var missing []string
	for _, rw := range t.RequiredWitnesses {
		if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == rw }) {
			missing = append(missing, "@"+rw)
		}
	}
	return missing
}

func (ls *liveSwarm) hasPendingActionLocked(mem *MemberRecord) bool {
	if mem == nil || mem.State == MemberStateKilled {
		return false
	}
	if mem.PendingWakeSeq > mem.LastReadSeq {
		return true
	}
	for _, tn := range ls.state.TaskOrder {
		t := ls.state.Tasks[tn]
		if t == nil {
			continue
		}
		if (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) && slices.Contains(t.RequiredWitnesses, mem.Name) {
			if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name }) {
				return true
			}
		}
		if mem.Name == RoleCoordinator && t.Status == TaskStatusReviewed && (allRequiredWitnessesReviewed(t) || isFastRejectReady(t)) {
			return true
		}
	}
	for _, gid := range ls.state.AccordOrder {
		ac := ls.state.Accords[gid]
		if ac != nil && ac.Phase == nex.AccordPhaseOpen && slices.Contains(ac.Voters, mem.Name) {
			if !slices.ContainsFunc(ac.Ballots, func(b AccordBallotRecord) bool { return b.Voter == mem.Name }) {
				return true
			}
		}
	}
	return false
}

// scheduleActiveConvsSync coalesces high-frequency active_convs.json updates
// onto the background flusher goroutine without blocking concurrent worker RPCs.
func (m *Manager) scheduleActiveConvsSync() {
	if m == nil || m.idxSyncCh == nil {
		return
	}
	select {
	case m.idxSyncCh <- struct{}{}:
	default:
	}
}

func (m *Manager) collectActiveConvMetas() map[string]activeconv.Meta {
	m.mu.RLock()
	activeList := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		// Fast-path skip completed/cancelled/pruned swarms without acquiring ls.mu.
		if ls.active.Load() {
			activeList = append(activeList, ls)
		}
	}
	m.mu.RUnlock()

	// Sort by (depth asc, swarmID asc) to maintain strict global lock order.
	sort.Slice(activeList, func(i, j int) bool {
		if activeList[i].depth != activeList[j].depth {
			return activeList[i].depth < activeList[j].depth
		}
		return activeList[i].swarmID < activeList[j].swarmID
	})

	byConvEntries := make(map[string][]activeconv.SwarmMetaEntry)
	for _, ls := range activeList {
		ls.mu.Lock()
		ls.idxDirty.Store(false)
		if ls.state.Status == SwarmStatusActive {
			boardSeq := ls.state.BoardSeq
			parentID := ""
			depth := ls.depth
			if ls.state.Lineage != nil {
				parentID = ls.state.Lineage.ParentSwarmID
				if ls.state.Lineage.Depth > depth {
					depth = ls.state.Lineage.Depth
				}
			}
			for _, mem := range ls.state.Members {
				if mem == nil || mem.State == MemberStateKilled || activeconv.IsSyntheticConvID(mem.ConversationID) {
					continue
				}
				entry := activeconv.SwarmMetaEntry{
					SwarmID:          ls.state.SwarmID,
					MemberName:       mem.Name,
					Role:             mem.Role,
					Status:           mem.State,
					Depth:            depth,
					ParentSwarmID:    parentID,
					RelevantBoardSeq: mem.RelevantBoardSeq,
					BoardSeq:         boardSeq,
					LastSeenSeq:      mem.LastSeenPromptSeq,
					HasPendingAction: ls.hasPendingActionLocked(mem),
				}
				byConvEntries[mem.ConversationID] = append(byConvEntries[mem.ConversationID], entry)
			}
		}
		ls.mu.Unlock()
	}

	out := make(map[string]activeconv.Meta, len(byConvEntries))
	for convID, entries := range byConvEntries {
		sort.Slice(entries, func(i, j int) bool {
			if entries[i].Depth != entries[j].Depth {
				return entries[i].Depth < entries[j].Depth
			}
			return entries[i].SwarmID < entries[j].SwarmID
		})
		out[convID] = activeconv.NormalizeMeta(convID, activeconv.Meta{
			ConversationID: convID,
			Swarms:         entries,
		})
	}
	return out
}

func (m *Manager) reconcileActiveConvsOnStartup() {
	m.syncIdxMu.Lock()
	defer m.syncIdxMu.Unlock()

	cur := m.collectActiveConvMetas()
	activeSet := make(map[string]struct{}, len(cur))
	for convID, meta := range cur {
		activeSet[convID] = struct{}{}
		dirtyKey := activeConvDirtyKey(meta)
		if dirtyKey == "" {
			if raw, err := json.Marshal(meta); err == nil {
				dirtyKey = string(raw)
			}
		}
		if err := activeconv.WriteConvMeta(m.pluginDataDir, convID, meta); err == nil {
			m.writtenActiveConv[convID] = dirtyKey
		}
	}
	_ = activeconv.ReconcileShards(m.pluginDataDir, activeSet)
	if m.wsBus != nil {
		m.wsBus.ReconcileMarkersOnStartup()
	}
}

func (m *Manager) syncActiveConvsIndex() {
	m.syncIdxMu.Lock()
	defer m.syncIdxMu.Unlock()

	cur := m.collectActiveConvMetas()

	// Dirty-tracked per-conversation shard writes (zero O(N) monolithic rewrites; skips comlink: IDs
	// and unaffected members whose RelevantBoardSeq/LastSeenSeq/HasPendingAction did not change).
	for convID, meta := range cur {
		dirtyKey := activeConvDirtyKey(meta)
		if dirtyKey == "" {
			raw, err := json.Marshal(meta)
			if err != nil {
				continue
			}
			dirtyKey = string(raw)
		}
		if prev, ok := m.writtenActiveConv[convID]; ok && prev == dirtyKey {
			continue
		}
		if err := activeconv.WriteConvMeta(m.pluginDataDir, convID, meta); err == nil {
			m.writtenActiveConv[convID] = dirtyKey
		}
	}
	for convID := range m.writtenActiveConv {
		if _, alive := cur[convID]; alive {
			continue
		}
		_ = activeconv.RemoveConvMeta(m.pluginDataDir, convID)
		delete(m.writtenActiveConv, convID)
	}
}

func (m *Manager) getLiveShallow(swarmID string) (*liveSwarm, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	m.mu.RLock()
	ls, ok := m.swarms[swarmID]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("swarm %q not found", swarmID)
	}
	return ls, nil
}

// getLive returns liveSwarm and guarantees its NexumStores, KeyVault, and ArtifactStore are hydrated.
func (m *Manager) getLive(swarmID string) (*liveSwarm, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.ensureHydrated(ls); err != nil {
		return nil, err
	}
	return ls, nil
}

// ResolveCaller maps a conversationID (or explicit swarmID + memberName fallback) to hydrated liveSwarm + memberName.
func (m *Manager) resolveSwarmAndMember(swarmID, callerConvID string) (*liveSwarm, string, error) {
	if strings.TrimSpace(callerConvID) == "" {
		return nil, "", errors.New("caller_conv_id is required")
	}
	if swarmID == "" {
		swarmID, _ = m.SwarmIDForConversation(callerConvID)
	}
	if swarmID == "" {
		return nil, "", errors.New("swarm_id not found for conversation (call nex_swarm_init first)")
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return nil, "", err
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	for _, mem := range ls.state.Members {
		if mem.ConversationID == callerConvID {
			return ls, mem.Name, nil
		}
	}
	return nil, "", fmt.Errorf("conversation %q is not an enrolled member of swarm %q", callerConvID, swarmID)
}

// SwarmIDForConversation performs a lock-minimal, zero-clone lookup of the primary swarm ID for convID
// (picking the deepest active membership when multi-enrolled, falling back to the last historical entry).
func (m *Manager) SwarmIDForConversation(convID string) (string, bool) {
	if convID == "" {
		return "", false
	}
	m.mu.RLock()
	list := m.byConv[convID]
	var chosen string
	for i := len(list) - 1; i >= 0; i-- {
		if ls := m.swarms[list[i].SwarmID]; ls != nil && ls.active.Load() {
			chosen = list[i].SwarmID
			break
		}
	}
	if chosen == "" && len(list) > 0 {
		chosen = list[len(list)-1].SwarmID
	}
	m.mu.RUnlock()
	return chosen, chosen != ""
}

// TaskArtifactDigest returns the deterministic artifact digest and resolved slot for taskName
// in O(1) without deep-cloning SwarmSnapshot or relying on Go map iteration order.
func (m *Manager) TaskArtifactDigest(swarmID, taskName, slot string) (digest string, resolvedSlot string, ok bool) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return "", "", false
	}
	cleanTask := sanitizeName(taskName)
	cleanSlot := sanitizeName(slot)
	ls.mu.Lock()
	defer ls.mu.Unlock()
	t := ls.state.Tasks[cleanTask]
	if t == nil {
		// Fallback to raw key if caller passed unsanitized name.
		t = ls.state.Tasks[strings.TrimSpace(taskName)]
	}
	if t == nil || len(t.Artifacts) == 0 {
		return "", "", false
	}
	if cleanSlot != "" {
		if ref, exists := t.Artifacts[cleanSlot]; exists && ref.Digest != "" {
			return ref.Digest, cleanSlot, true
		}
		return "", "", false
	}
	return primaryTaskArtifact(t)
}

// primaryTaskArtifact deterministically picks a task's primary artifact (t.Outputs[0] -> "output" -> sorted keys).
func primaryTaskArtifact(t *TaskRecord) (digest string, slot string, ok bool) {
	if t == nil || len(t.Artifacts) == 0 {
		return "", "", false
	}
	for _, outSlot := range t.Outputs {
		if ref, exists := t.Artifacts[outSlot]; exists && ref.Digest != "" {
			return ref.Digest, outSlot, true
		}
	}
	if ref, exists := t.Artifacts["output"]; exists && ref.Digest != "" {
		return ref.Digest, "output", true
	}
	keys := make([]string, 0, len(t.Artifacts))
	for k := range t.Artifacts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if ref := t.Artifacts[k]; ref.Digest != "" {
			return ref.Digest, k, true
		}
	}
	return "", "", false
}

// ResolveByConversation returns a deep snapshot of the swarm containing convID and the member's name.
func (m *Manager) ResolveByConversation(convID string) (*SwarmSnapshot, string, bool) {
	sid, ok := m.SwarmIDForConversation(convID)
	if !ok {
		return nil, "", false
	}
	ls, err := m.getLiveShallow(sid)
	if err != nil || ls == nil {
		return nil, "", false
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	member := ""
	for _, mem := range ls.state.Members {
		if mem.ConversationID == convID {
			member = mem.Name
			break
		}
	}
	return cloneSwarmSnapshot(ls.state), member, true
}

// ListSwarms returns deep-cloned snapshots of all swarms sorted newest first.
func (m *Manager) ListSwarms() []*SwarmSnapshot {
	m.mu.RLock()
	list := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		list = append(list, ls)
	}
	m.mu.RUnlock()

	out := make([]*SwarmSnapshot, 0, len(list))
	for _, ls := range list {
		ls.mu.Lock()
		out = append(out, cloneSwarmSnapshot(ls.state))
		ls.mu.Unlock()
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	return out
}

// ListSwarmSummaries returns lightweight metadata summaries for all swarms sorted newest first,
// avoiding full SwarmSnapshot deep-clones on UI polling endpoints.
func (m *Manager) ListSwarmSummaries() []SwarmSummary {
	m.mu.RLock()
	list := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		list = append(list, ls)
	}
	m.mu.RUnlock()

	out := make([]SwarmSummary, 0, len(list))
	for _, ls := range list {
		ls.mu.Lock()
		st := ls.state
		activeMembers := 0
		for _, mem := range st.Members {
			if mem != nil && mem.State != MemberStateKilled {
				activeMembers++
			}
		}
		acceptedTasks := 0
		for _, t := range st.Tasks {
			if t != nil && t.Status == TaskStatusAccepted {
				acceptedTasks++
			}
		}
		openAccords := 0
		for _, ac := range st.Accords {
			if ac != nil && ac.Phase == nex.AccordPhaseOpen {
				openAccords++
			}
		}
		pendingAtt := 0
		for _, ev := range st.Attention {
			if ev.Pending {
				pendingAtt++
			}
		}
		parentSwarmID := ""
		parentTaskName := ""
		if st.Lineage != nil {
			parentSwarmID = st.Lineage.ParentSwarmID
			parentTaskName = st.Lineage.ParentTaskName
		}
		out = append(out, SwarmSummary{
			SwarmID:           st.SwarmID,
			Title:             st.Title,
			GoalPurpose:       st.GoalPurpose,
			Status:            st.Status,
			PermissionPolicy:  st.PermissionPolicy,
			CoordinatorConvID: st.CoordinatorConvID,
			NexumGoalID:       st.NexumGoalID,
			NexumPlanHead:     st.NexumPlanHead,
			BoardSeq:          st.BoardSeq,
			MemberCount:       len(st.Members),
			ActiveMembers:     activeMembers,
			TaskCount:         len(st.Tasks),
			AcceptedTasks:     acceptedTasks,
			OpenAccords:       openAccords,
			TotalAccords:      len(st.Accords),
			PendingAttention:  pendingAtt,
			Depth:             ls.depth,
			ParentSwarmID:     parentSwarmID,
			ParentTaskName:    parentTaskName,
			PruneReason:       st.PruneReason,
			CreatedAt:         st.CreatedAt,
			UpdatedAt:         st.UpdatedAt,
		})
		ls.mu.Unlock()
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	return out
}

// SwarmCounts returns active/completed/cancelled/total swarm counts without deep-cloning snapshots.
func (m *Manager) SwarmCounts() SwarmCounts {
	m.mu.RLock()
	list := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		list = append(list, ls)
	}
	m.mu.RUnlock()

	var c SwarmCounts
	for _, ls := range list {
		ls.mu.Lock()
		st := ls.state.Status
		ls.mu.Unlock()
		c.Total++
		switch st {
		case SwarmStatusActive:
			c.Active++
		case SwarmStatusCancelled:
			c.Cancelled++
		default:
			c.Completed++
		}
	}
	return c
}

// GetSwarm returns a deep-cloned snapshot of swarmID without hydrating historical Nexum stores.
func (m *Manager) GetSwarm(swarmID string) (*SwarmSnapshot, bool) {
	if m == nil {
		return nil, false
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, false
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	return cloneSwarmSnapshot(ls.state), true
}

// InitSwarmRequest configures creation of a new Nexum Swarm anchored on CoordinatorConvID
// (or a nested child swarm when sprouted by an active parent worker).
type InitSwarmRequest struct {
	Title                    string           `json:"title"`
	GoalPurpose              string           `json:"goal_purpose"`
	Constraints              string           `json:"constraints,omitempty"`
	PermissionPolicy         string           `json:"permission_policy,omitempty"`
	AutoSettle               bool             `json:"auto_settle,omitempty"`
	AutoDispatch             *bool            `json:"auto_dispatch,omitempty"`
	AutoEscalate             *bool            `json:"auto_escalate,omitempty"`
	EscalationLadder         []string         `json:"escalation_ladder,omitempty"`
	MaxAutoRework            int              `json:"max_auto_rework,omitempty"`
	DefaultWitnessStrategy   string           `json:"default_witness_strategy,omitempty"`
	DefaultWitnessCount      int              `json:"default_witness_count,omitempty"`
	RequireStrictCrossFamily bool             `json:"require_strict_cross_family,omitempty"`
	PathLeaseMode            string           `json:"path_lease_mode,omitempty"`
	WorkspaceURIs            []string         `json:"workspace_uris,omitempty"`
	CoordinatorConvID        string           `json:"coordinator_conversation_id"`
	CoordinatorModel         string           `json:"coordinator_model,omitempty"`
	ParentSwarmID            string           `json:"parent_swarm_id,omitempty"`
	ParentTaskName           string           `json:"parent_task_name,omitempty"`
	BudgetShare              uint16           `json:"budget_share,omitempty"`
	InheritVerifiers         *bool            `json:"inherit_verifiers,omitempty"`
	IdleTTLSeconds           int              `json:"idle_ttl_seconds,omitempty"`
	TTLSeconds               int              `json:"ttl_seconds,omitempty"`
	PathEnvelope             []string         `json:"path_envelope,omitempty"`
	Recursion                *RecursionPolicy `json:"recursion,omitempty"`
	Budget                   *TreeBudget      `json:"budget,omitempty"`
}

// InitSwarm creates a fresh encrypted Nexum GoalSpec and enrolls the caller conversation as @coordinator
// (or sprouts a nested child swarm when called by an active leased parent RoleWorker).
func (m *Manager) InitSwarm(ctx context.Context, req InitSwarmRequest) (*SwarmSnapshot, error) {
	if strings.TrimSpace(req.GoalPurpose) == "" {
		return nil, errors.New("goal_purpose is required")
	}
	if strings.TrimSpace(req.CoordinatorConvID) == "" {
		return nil, errors.New("coordinator_conversation_id is required")
	}
	pathLeaseMode, err := NormalizePathLeaseMode(req.PathLeaseMode)
	if err != nil {
		return nil, err
	}
	if req.Title == "" {
		req.Title = truncateText(req.GoalPurpose, 64)
	}
	policy := normalizePolicy(req.PermissionPolicy)

	// Detect nested child swarm sprouting before root idempotency check.
	if parentID, isNested, nErr := m.detectNestedParentSwarm(req); nErr != nil {
		return nil, nErr
	} else if isNested {
		return m.initNestedChildSwarm(ctx, req, parentID, pathLeaseMode, policy)
	}

	// Idempotent check: if this conversation already coordinates an active root swarm, return it.
	if existing, member, ok := m.ResolveByConversation(req.CoordinatorConvID); ok && member == RoleCoordinator && existing.Status == SwarmStatusActive {
		return existing, nil
	}

	swarmID := newSwarmID()
	dir := filepath.Join(m.dataDir, "swarms", swarmID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	stores, lease, err := openSwarmStoresWithLeaseAtDepth(m.backend, swarmID, 0)
	if err != nil {
		return nil, err
	}
	if m.nexumCacheBytesPerSwarm != 0 {
		applyNexumCacheBudget(stores, m.nexumCacheBytesPerSwarm)
	}
	stateStore, err := NewSwarmStateStore(dir, swarmID, 0, m.backend)
	if err != nil {
		if lease != nil {
			_ = lease.Release()
		}
		return nil, err
	}
	sqlSt, _ := stateStore.(*sqlStateStore)
	vault, err := OpenKeyVault(filepath.Join(dir, "vault.enc"), swarmID, m.vaultKey)
	if err != nil {
		if lease != nil {
			_ = lease.Release()
		}
		return nil, err
	}
	arts, err := OpenArtifactStore(filepath.Join(dir, "artifacts"))
	if err != nil {
		if lease != nil {
			_ = lease.Release()
		}
		return nil, err
	}

	_, coordPub, err := vault.EnsureIdentity(RoleCoordinator)
	if err != nil {
		if lease != nil {
			_ = lease.Release()
		}
		return nil, fmt.Errorf("create coordinator identity: %w", err)
	}

	constraints := nonEmpty(req.Constraints, fmt.Sprintf("Two-Plane Nexum Swarm; permission_policy=%s; independent witness verification required", policy))
	completionPolicy := "Finalize every committed task via ProtocolVersionV2 witness review or explicit incomplete closeout"
	goalID, err := stores.Goals.Create(nex.GoalSpec{
		Nonce:                sanitizeName(swarmID),
		Purpose:              truncateText(req.GoalPurpose, 240),
		ConstraintsHash:      nex.Hash(constraints),
		CompletionPolicyHash: nex.Hash(completionPolicy),
		Planners:             []nex.Public{coordPub},
	})
	if err != nil {
		if lease != nil {
			_ = lease.Release()
		}
		return nil, fmt.Errorf("create nexum GoalSpec: %w", err)
	}

	now := m.nowForLineage().UTC()
	rootPolicy := defaultRecursionPolicy()
	if req.Recursion != nil {
		rootPolicy = clampRecursionPolicy(*req.Recursion)
	}
	if req.IdleTTLSeconds > 0 {
		rootPolicy.IdleTTLSeconds = req.IdleTTLSeconds
	}
	if req.TTLSeconds > 0 {
		rootPolicy.TTLSeconds = req.TTLSeconds
	}
	rootBudget := TreeBudget{
		IdleTTLSeconds: rootPolicy.IdleTTLSeconds,
	}
	if req.Budget != nil {
		rootBudget = *req.Budget
		if rootBudget.IdleTTLSeconds == 0 {
			rootBudget.IdleTTLSeconds = rootPolicy.IdleTTLSeconds
		}
	}
	if rootPolicy.TTLSeconds > 0 && rootBudget.DeadlineAtUTC == "" {
		rootBudget.DeadlineAtUTC = now.Add(time.Duration(rootPolicy.TTLSeconds) * time.Second).Format(time.RFC3339Nano)
	}
	var rootEnvelope []string
	if len(req.PathEnvelope) > 0 {
		rootEnvelope, err = ValidatePathEnvelope(req.PathEnvelope, nil)
		if err != nil {
			if lease != nil {
				_ = lease.Release()
			}
			return nil, fmt.Errorf("invalid root path_envelope: %w", err)
		}
	}
	autoDispatch := req.AutoSettle
	if req.AutoDispatch != nil {
		autoDispatch = *req.AutoDispatch
	}
	autoEscalate := req.AutoSettle
	if req.AutoEscalate != nil {
		autoEscalate = *req.AutoEscalate
	}
	var escalationLadder []string
	for _, rung := range req.EscalationLadder {
		if r := strings.TrimSpace(rung); r != "" {
			escalationLadder = append(escalationLadder, r)
		}
	}
	if len(escalationLadder) > 0 && req.AutoEscalate == nil {
		autoEscalate = true
	}
	if autoEscalate && len(escalationLadder) == 0 {
		escalationLadder = slices.Clone(DefaultEscalationLadder)
	}
	maxAutoRework := req.MaxAutoRework
	if req.AutoSettle && maxAutoRework <= 0 {
		maxAutoRework = 2
	}
	st := &SwarmSnapshot{
		SwarmID:                  swarmID,
		Title:                    req.Title,
		GoalPurpose:              req.GoalPurpose,
		Constraints:              constraints,
		Status:                   SwarmStatusActive,
		PermissionPolicy:         policy,
		AutoSettle:               req.AutoSettle,
		AutoDispatch:             autoDispatch,
		AutoEscalate:             autoEscalate,
		EscalationLadder:         escalationLadder,
		MaxAutoRework:            maxAutoRework,
		DefaultWitnessStrategy:   strings.ToLower(strings.TrimSpace(req.DefaultWitnessStrategy)),
		DefaultWitnessCount:      req.DefaultWitnessCount,
		RequireStrictCrossFamily: req.RequireStrictCrossFamily,
		PathLeaseMode:            pathLeaseMode,
		WorkspaceURIs:            slices.Clone(req.WorkspaceURIs),
		Lineage: &SwarmLineage{
			RootSwarmID:    swarmID,
			Depth:          0,
			PathEnvelope:   rootEnvelope,
			LastActivityAt: now,
		},
		Recursion:         &rootPolicy,
		Budget:            &rootBudget,
		CoordinatorConvID: req.CoordinatorConvID,
		NexumGoalID:       goalID,
		NexumPlanHead:     goalID,
		Height:            2,
		Members: map[string]*MemberRecord{
			RoleCoordinator: {
				Name:             RoleCoordinator,
				Role:             RoleCoordinator,
				Agent:            "coordinator",
				ConversationID:   req.CoordinatorConvID,
				PublicID:         coordPub.ID(),
				ModelLabel:       req.CoordinatorModel,
				PermissionPolicy: policy,
				WorkspaceMode:    WorkspaceInherit,
				State:            MemberStateWorking,
				WakeMode:         WakeModeEvents,
				Subscriptions:    defaultMemberSubscriptions(),
				CreatedAt:        now,
				LastActiveAt:     now,
			},
		},
		Tasks:     make(map[string]*TaskRecord),
		Accords:   make(map[string]*AccordRecord),
		CreatedAt: now,
		UpdatedAt: now,
	}

	var initCap int64
	if m.nexumCacheBytesPerSwarm > 0 {
		initCap = m.nexumCacheBytesPerSwarm
	}
	tracker := m.getOrCreateTreeTracker(swarmID, rootPolicy, rootBudget)
	ls := &liveSwarm{
		swarmID:        swarmID,
		depth:          0,
		dir:            dir,
		state:          st,
		stores:         stores,
		storesLease:    lease,
		storesCapBytes: initCap,
		vault:          vault,
		artifacts:      arts,
		stateStore:     stateStore,
		sqlState:       sqlSt,
		boardPath:      filepath.Join(dir, "board.jsonl"),
		statePath:      filepath.Join(dir, "state.json"),
		boardLoaded:    true,
		inFlightOps:    make(map[string]uint64),
		treeTracker:    tracker,
		mgr:            m,
	}
	ls.boardLoadedAtomic.Store(true)
	ls.lastActivityUnixNano.Store(now.UnixNano())
	ls.active.Store(true)
	tracker.RegisterSwarm(swarmID, "", &ls.lastActivityUnixNano, true, now)
	tracker.RegisterExistingMember(swarmID, req.CoordinatorConvID)
	tracker.SetPoolVault(swarmID, vault, req.CoordinatorConvID)
	if m.pathIndex != nil {
		m.pathIndex.RegisterSwarmWorkspaces(swarmID, st.WorkspaceURIs)
	}
	m.registerSwarmWorkspace(swarmID, st.Title, st.GoalPurpose, st.WorkspaceURIs)

	ls.mu.Lock()
	sampleMemberOccupancyLocked(ls.state, now)
	_, _ = ls.appendBoardLocked(BoardEntry{
		Kind:   BoardKindCommitment,
		Action: "goal_created",
		Author: RoleCoordinator,
		Text:   fmt.Sprintf("Initialized Nexum Swarm %q — Goal: %s", req.Title, req.GoalPurpose),
		Head:   goalID,
		Meta:   map[string]string{"goal_id": goalID, "policy": policy},
	})
	ls.dirtySet.MarkAll()
	_ = ls.flushDirtyLocked()
	snap := cloneSwarmSnapshot(ls.state)
	ls.mu.Unlock()

	m.mu.Lock()
	m.swarms[swarmID] = ls
	m.addConvMembershipLocked(req.CoordinatorConvID, ConvMembership{
		SwarmID:    swarmID,
		MemberName: RoleCoordinator,
		Role:       RoleCoordinator,
		Depth:      0,
	})
	m.mu.Unlock()
	m.syncActiveConvsIndex()

	return snap, nil
}

// SpawnMemberRequest defines a new worker, verifier, or planner to spawn into a live swarm.
type SpawnMemberRequest struct {
	SwarmID            string   `json:"swarm_id"`
	CallerConvID       string   `json:"caller_conv_id"`
	Name               string   `json:"name"`
	Role               string   `json:"role,omitempty"` // worker (default) | verifier | planner
	Agent              string   `json:"agent,omitempty"`
	Model              string   `json:"model,omitempty"`
	Workspace          string   `json:"workspace,omitempty"`    // inherit (default) | worktree
	Transport          string   `json:"transport,omitempty"`    // local (default) | comlink
	ComlinkPeer        string   `json:"comlink_peer,omitempty"` // 128-char Comlink number or contact name when transport=comlink
	ForkFrom           string   `json:"fork_from,omitempty"`    // optional existing member name to fork
	PermissionPolicy   string   `json:"permission_policy,omitempty"`
	Brief              string   `json:"brief"`
	TaskPrefix         string   `json:"task_prefix,omitempty"` // optional task name prefix bound to this worker/integrator pool for auto-dispatch
	TaskName           string   `json:"task_name,omitempty"`   // optional task to claim immediately
	Witness            string   `json:"witness,omitempty"`     // optional witness if TaskName is claimed
	Witnesses          []string `json:"witnesses,omitempty"`   // optional plural witnesses if TaskName is claimed
	WitnessStrategy    string   `json:"witness_strategy,omitempty"`
	WitnessCount       int      `json:"witness_count,omitempty"`
	StartParked        bool     `json:"start_parked,omitempty"`        // skip cold kickoff LLM turn; defaults true for verifiers when no task is reported yet
	StartImmediate     bool     `json:"start_immediate,omitempty"`     // explicitly force immediate kickoff even for verifiers
	AllowSpillover     bool     `json:"allow_spillover,omitempty"`     // allow automatic cross-bucket/cross-model quota & congestion spillover even for explicit model pins
	Subscriptions      []string `json:"subscriptions,omitempty"`       // optional scoped channel subscriptions (auto-merged with contracts, hazards)
	ScopedPaths        []string `json:"scoped_paths,omitempty"`        // optional relative paths for scoped dirty snapshot / disjoint worktree creation
	IncludeDirtyPaths  bool     `json:"include_dirty_paths,omitempty"` // include matching dirty files in ScopedPaths via temporary GIT_INDEX_FILE snapshot
	AllowDisjointDirty bool     `json:"allow_disjoint_dirty,omitempty"`
}

// UnmarshalJSON detects explicit `"start_parked": false` in JSON payloads and sets StartImmediate=true
// so callers can override the verifier start_parked default via JSON without changing StartParked's bool type.
func (r *SpawnMemberRequest) UnmarshalJSON(data []byte) error {
	type alias SpawnMemberRequest
	var tmp alias
	if err := json.Unmarshal(data, &tmp); err != nil {
		return err
	}
	*r = SpawnMemberRequest(tmp)
	var raw map[string]json.RawMessage
	if json.Unmarshal(data, &raw) == nil {
		if spRaw, ok := raw["start_parked"]; ok {
			var sp bool
			if json.Unmarshal(spRaw, &sp) == nil && !sp {
				r.StartImmediate = true
			}
		}
	}
	return nil
}

// formatRoleKickoff builds a concise, role-specific kickoff prompt with exact MCP signatures
// so spawned agents can call Nectere tools immediately without wasting turns reading schema files.
func formatRoleKickoff(name, role, swarmTitle, swarmID, swarmGoal, wsNote, claimedNote string, boardSeq uint64, caller, brief string) string {
	var rules string
	switch role {
	case RoleVerifier:
		rules = `## Verifier Protocol Rules (Strictly Read-Only Independent Adversarial Witness)
- MCP server: ` + "`ServerName=\"nectere_nectere\"`" + `. Do NOT waste turns reading MCP ` + "`.json`" + ` schema files; use the exact tool signatures below directly.
- Audit reported deliverables with ` + "`nex_artifact_read(task_name=\"...\")`" + ` (or batch ` + "`nex_artifact_read(task_names=[\"...\", \"...\"])`" + `) AND directly inspect primary target files on disk (` + "`read_file`" + `).
- Adversarial Falsification Mandate: NEVER rubber-stamp. Actively hunt for (1) spec/goal completeness gaps or carved-out exceptions, (2) logic/math/parser/edge-case/concurrency bugs, and (3) contradictions between artifact claims and actual files on disk.
- Record signed reviews via ` + "`nex_witness_review(task_name=\"...\", dissent=false|true, assessment=\"...\", park=true)`" + ` (or batch ` + "`nex_witness_review(reviews=[{\"task_name\":\"...\",\"dissent\":false,\"assessment\":\"...\"}], park=true)`" + ` for multiple pending tasks in ONE call). When approving, cite >=2 specific failure hypotheses you tested and falsified; if ANY blocking defect exists, set ` + "`dissent=true`" + ` with exact file/line citations and a 1-turn fix.
- Cast Accord votes via ` + "`nex_accord_vote(gate_id=\"...\", option_id=\"...\", rationale=\"...\", park=true)`" + ` (optional ` + "`veto_option_id`" + ` / ` + "`veto_evidence_ids`" + `).
- Coordinate succinctly on the board with ` + "`nex_board_post(text=\"...\", silent=true)`" + `; call ` + "`nex_board_read(unread_only=true, format=\"compact\")`" + ` only when extra context is needed.
- Never edit repo files. When no pending reviews/ballots remain (if you did not pass ` + "`park: true`" + `), call ` + "`nex_wait(wake_mode=\"mentions\")`" + ` and end your turn.`
	case RolePlanner:
		rules = `## Planner Protocol Rules
- MCP server: ` + "`ServerName=\"nectere_nectere\"`" + `. Do NOT waste turns reading MCP ` + "`.json`" + ` schema files.
- Decompose work with ` + "`nex_task_create(tasks=[...])`" + `, spawn teammates with ` + "`nex_worker_spawn`" + `, and assign leases with ` + "`nex_task_claim`" + `.
- Post concise 1-line coordination notes via ` + "`nex_board_post(text=\"...\", silent=true)`" + ` and call ` + "`nex_wait(wake_mode=\"mentions\")`" + ` when paused.`
	default:
		rules = `## Worker Protocol Rules
- MCP server: ` + "`ServerName=\"nectere_nectere\"`" + `. Do NOT waste turns reading MCP ` + "`.json`" + ` schema files; use the exact tool signatures below directly.
- Keep deliverables crisp and evidence-backed (target <=200 lines unless the brief requires more).
- Post a 1-line check-in on the board (` + "`nex_board_post(text=\"...\", silent=true)`" + ` or ` + "`notify=[\"peer\"]`" + `) when coordinating shared interfaces or discoveries (never spam idle peers).
- Submit your deliverable via ` + "`nex_work_report(task_name=\"...\", content=\"...\", summary=\"...\", outcome=\"completed\", park=true)`" + ` (or pass ` + "`claim_next_ready: true, park: true`" + ` to immediately steal the next ready task in the same turn) -- prose alone never completes a task.
- Claim additional ready tasks via ` + "`nex_task_claim(next_ready=true)`" + ` if instructed; vote on open Accords via ` + "`nex_accord_vote(gate_id=\"...\", option_id=\"...\", rationale=\"...\", park=true)`" + `.
- When finished or waiting on teammates (if you did not pass ` + "`park: true`" + `), call ` + "`nex_wait(wake_mode=\"mentions\")`" + ` and end your turn to park at 0 tokens.`
	}

	return fmt.Sprintf(`You are **@%s** (role: %s) in Nexum Swarm %q (%s).
Swarm Goal: %s
Workspace: %s%s

## Assignment Brief (Board #%d from @%s)
%s

%s`,
		name, role, swarmTitle, swarmID, swarmGoal, wsNote, claimedNote, boardSeq, caller, brief, rules)
}

// inferModelFamily classifies a member's model into "anthropic", "google", "openai", or "other"
// for cross-family witness pooling (e.g., guaranteeing >=1 Anthropic + >=1 Google reviewer per task).
func inferModelFamily(label, enum, requested string) string {
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	switch {
	case strings.Contains(joined, "claude") ||
		strings.Contains(joined, "anthropic") ||
		strings.Contains(joined, "opus") ||
		strings.Contains(joined, "sonnet") ||
		strings.Contains(joined, "haiku"):
		return "anthropic"
	case strings.Contains(joined, "gemini") ||
		strings.Contains(joined, "hydrogen") ||
		strings.Contains(joined, "neon") ||
		strings.Contains(joined, "carbon") ||
		strings.Contains(joined, "argon") ||
		strings.Contains(joined, "flash"):
		return "google"
	case strings.Contains(joined, "openai") ||
		strings.Contains(joined, "gpt") ||
		strings.Contains(joined, "o1-") ||
		strings.Contains(joined, "o3-") ||
		strings.Contains(joined, "o4-") ||
		strings.Contains(joined, "codex"):
		return "openai"
	default:
		return "other"
	}
}

// resolveAutoModel applies task-tier and width-aware automatic model tiering when model=="auto":
//   - verifiers: alternate opus-high (Anthropic) and hydrogen-high (Google) for balanced dual-family coverage
//   - workers/planners: honor explicit/inferred taskCostTier (trivial->flash-lite, standard->hydrogen-medium,
//     critical->neon-xhigh, complex->hydrogen-high if width>=6 else neon-high); when unset, fall back to
//     width-aware tiering (hydrogen-high for wide >=6 workers, neon-xhigh for narrow deep <=5 workers).
func resolveAutoModel(role string, effectiveWorkerWidth, verifierSlot int, taskCostTier string) string {
	return resolveAutoModelWithLatency(role, effectiveWorkerWidth, verifierSlot, 0, taskCostTier, nil)
}

// resolveAutoModelWithLatency extends resolveAutoModel with latency-weighted VerifierRatio:
// when spawning >=3 auto verifiers and observed Anthropic EMA > 1.8x Google EMA, allocates
// 2:1 Anthropic:Google instead of flat 1:1.
func resolveAutoModelWithLatency(role string, effectiveWorkerWidth, verifierSlot, totalVerifiers int, taskCostTier string, lt *LatencyTracker) string {
	if role == RoleVerifier {
		if lt != nil && lt.VerifierFamilyForSlot(verifierSlot, totalVerifiers) == "google" {
			return "hydrogen-high"
		}
		if lt != nil && lt.PreferTwoToOneAnthropic(totalVerifiers) {
			return "opus-high"
		}
		if verifierSlot%2 == 0 {
			return "opus-high"
		}
		return "hydrogen-high"
	}
	switch NormalizeCostTier(taskCostTier) {
	case CostTierTrivial:
		return "flash-lite"
	case CostTierStandard:
		return "hydrogen-medium"
	case CostTierCritical:
		return "neon-xhigh"
	case CostTierComplex:
		if effectiveWorkerWidth >= 6 {
			return "hydrogen-high"
		}
		return "neon-high"
	default:
		if effectiveWorkerWidth >= 6 {
			return "hydrogen-high"
		}
		return "neon-xhigh"
	}
}

// activeWorkerCheckpointsLocked returns Google checkpoints currently used by active
// workers (or bound task's assignee) so 3P-exhausted verifiers prefer checkpoint-diverse
// Google fallback models. Falls back to existing Google verifiers' checkpoints when no
// workers are enrolled yet. Caller MUST hold ls.mu.
func (ls *liveSwarm) activeWorkerCheckpointsLocked(taskName string) []string {
	if ls == nil || ls.state == nil {
		return nil
	}
	var avoid []string
	addCP := func(cp string) {
		cp = strings.TrimSpace(cp)
		if cp == "" || cp == "other" || slices.Contains(avoid, cp) {
			return
		}
		avoid = append(avoid, cp)
	}
	if rawTask := strings.TrimSpace(taskName); rawTask != "" {
		t := ls.state.Tasks[sanitizeName(rawTask)]
		if t == nil {
			t = ls.state.Tasks[rawTask]
		}
		if t != nil && t.Assignee != "" {
			if am := ls.state.Members[t.Assignee]; am != nil && am.State != MemberStateKilled {
				fam := nonEmpty(am.ModelFamily, inferModelFamily(am.ModelLabel, am.ModelEnum, am.ModelRequested))
				if fam == "google" {
					addCP(InferModelCheckpoint(am.ModelLabel, am.ModelEnum, am.ModelRequested))
				}
			}
		}
	}
	counts := make(map[string]int)
	totalGoogleWorkers := 0
	for _, mem := range ls.state.Members {
		if mem == nil || mem.State == MemberStateKilled || mem.Role != RoleWorker {
			continue
		}
		fam := nonEmpty(mem.ModelFamily, inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested))
		if fam != "google" {
			continue
		}
		cp := InferModelCheckpoint(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
		if cp != "" && cp != "other" {
			counts[cp]++
			totalGoogleWorkers++
		}
	}
	if totalGoogleWorkers > 0 {
		type cpCount struct {
			cp  string
			cnt int
		}
		var ranked []cpCount
		for cp, cnt := range counts {
			ranked = append(ranked, cpCount{cp: cp, cnt: cnt})
		}
		sort.Slice(ranked, func(i, j int) bool {
			if ranked[i].cnt != ranked[j].cnt {
				return ranked[i].cnt > ranked[j].cnt
			}
			return ranked[i].cp < ranked[j].cp
		})
		for _, rc := range ranked {
			if len(ranked) == 1 || rc.cnt*2 >= totalGoogleWorkers {
				addCP(rc.cp)
			}
		}
	}
	if len(avoid) == 0 {
		var verCPs []string
		for _, mem := range ls.state.Members {
			if mem == nil || mem.State == MemberStateKilled || mem.Role != RoleVerifier {
				continue
			}
			fam := nonEmpty(mem.ModelFamily, inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested))
			if fam != "google" {
				continue
			}
			cp := InferModelCheckpoint(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
			if cp != "" && cp != "other" && !slices.Contains(verCPs, cp) {
				verCPs = append(verCPs, cp)
			}
		}
		sort.Strings(verCPs)
		for _, cp := range verCPs {
			addCP(cp)
		}
	}
	return avoid
}

// inferSpawnCostTierLocked infers the cost tier for an auto-modeled worker spawn:
// exact task CostTier when taskName is set; otherwise the unanimous non-empty CostTier
// across registered unclaimed tasks sharing taskPrefix ("" when empty or mixed).
// Caller MUST hold ls.mu; performs no RPCs.
func (ls *liveSwarm) inferSpawnCostTierLocked(taskName, taskPrefix string) string {
	if ls == nil || ls.state == nil {
		return ""
	}
	if rawTask := strings.TrimSpace(taskName); rawTask != "" {
		t := ls.state.Tasks[sanitizeName(rawTask)]
		if t == nil {
			t = ls.state.Tasks[rawTask]
		}
		if t != nil {
			return NormalizeCostTier(t.CostTier)
		}
		return ""
	}
	pfx := sanitizeName(taskPrefix)
	if pfx == "" {
		return ""
	}
	unanimous := ""
	matched := 0
	for _, t := range ls.state.Tasks {
		if t == nil || t.Assignee != "" || !strings.HasPrefix(t.Name, pfx) {
			continue
		}
		switch t.Status {
		case TaskStatusUnclaimed, TaskStatusWaitingDeps, TaskStatusWaitingGate, TaskStatusWaitingPaths:
		default:
			continue
		}
		tier := NormalizeCostTier(t.CostTier)
		if tier == "" {
			return ""
		}
		matched++
		if unanimous == "" {
			unanimous = tier
		} else if unanimous != tier {
			return ""
		}
	}
	if matched == 0 {
		return ""
	}
	return unanimous
}

type hoistedForkTarget struct {
	convID        string
	stepIndex     int32
	workspaceMode string
}

// resolveForkTarget resolves forkFromName ONCE outside batch spawn goroutines,
// enforcing worktree-mismatch rejection and mid-RUNNING fork rejection while
// reusing fresh IDLE trajectory summary step counts when available.
func (m *Manager) resolveForkTarget(ctx context.Context, ls *liveSwarm, forkFromName, targetWSMode string) (*hoistedForkTarget, error) {
	normFrom := normalizeMemberName(forkFromName)
	if normFrom == "" {
		return nil, nil
	}
	if targetWSMode == "" {
		targetWSMode = WorkspaceInherit
	}

	ls.mu.RLock()
	fm := ls.state.Members[normFrom]
	if fm == nil {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("fork_from member %q not found", forkFromName)
	}
	forkConvID := fm.ConversationID
	srcWSMode := fm.WorkspaceMode
	if srcWSMode == "" {
		srcWSMode = WorkspaceInherit
	}
	ls.mu.RUnlock()

	// Reject cross-worktree forks (a newly spawned worktree or a worktree source
	// operates on a distinct working tree whose relative file paths/HEAD diverge).
	if srcWSMode == WorkspaceWorktree || targetWSMode == WorkspaceWorktree {
		return nil, fmt.Errorf("fork_from @%s (workspace=%s) cannot fork into different worktree workspace (workspace=%s)", normFrom, srcWSMode, targetWSMode)
	}

	var stepIdx int32
	if forkConvID != "" && m.ls != nil {
		usedSummary := false
		var summaries map[string]lsclient.TrajectorySummary
		var sumErr error
		if m.waker != nil {
			summaries, sumErr = m.waker.cachedSummaries(ctx, false)
		} else {
			summaries, sumErr = m.ls.GetAllCascadeTrajectories(ctx)
		}
		if sumErr == nil {
			if sum, ok := summaries[forkConvID]; ok {
				upper := strings.ToUpper(sum.Status)
				if strings.Contains(upper, "RUNNING") {
					// Confirm against fresh trajectories so a stale 50ms cache entry never spuriously rejects an already-IDLE parent.
					if m.waker != nil {
						if fresh, fErr := m.waker.cachedSummaries(ctx, true); fErr == nil {
							if fSum, fOK := fresh[forkConvID]; fOK {
								sum = fSum
								upper = strings.ToUpper(sum.Status)
							}
						}
					}
				}
				if strings.Contains(upper, "RUNNING") {
					return nil, fmt.Errorf("cannot fork_from @%s (%s) while conversation is RUNNING; wait until IDLE", normFrom, forkConvID)
				}
				if !sum.NotFullyIdle && strings.Contains(upper, "IDLE") && sum.StepCount > 0 {
					stepIdx = int32(sum.StepCount - 1)
					usedSummary = true
				}
			}
		}
		if !usedSummary {
			snap, err := m.ls.GetCascadeTrajectory(ctx, forkConvID)
			if err == nil && snap != nil {
				if strings.Contains(strings.ToUpper(snap.Status), "RUNNING") {
					return nil, fmt.Errorf("cannot fork_from @%s (%s) while conversation is RUNNING; wait until IDLE", normFrom, forkConvID)
				}
				if snap.StepCount > 0 {
					stepIdx = snap.StepCount - 1
				}
			}
		}
	}
	return &hoistedForkTarget{
		convID:        forkConvID,
		stepIndex:     stepIdx,
		workspaceMode: srcWSMode,
	}, nil
}

// SpawnMember mints a persistent Nexum identity, optionally provisions an isolated
// git worktree, starts a first-class Antigravity conversation, and delivers its role-specific brief
// (or enrolls start_parked at zero cold-start LLM tokens until first wake).
func (m *Manager) SpawnMember(ctx context.Context, req SpawnMemberRequest) (*MemberRecord, error) {
	return m.spawnMemberInternal(ctx, req, false, nil)
}

func (m *Manager) spawnMemberInternal(ctx context.Context, req SpawnMemberRequest, deferPersist bool, hoistedFork *hoistedForkTarget) (*MemberRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	name := normalizeMemberName(req.Name)
	if name == "" || name == RoleCoordinator || name == "all" {
		return nil, fmt.Errorf("invalid member name %q", req.Name)
	}
	role := strings.ToLower(strings.TrimSpace(req.Role))
	if role == "" {
		role = RoleWorker
	}
	switch role {
	case RoleWorker, RoleVerifier, RolePlanner:
	default:
		return nil, fmt.Errorf("invalid member role %q (want worker, verifier, or planner)", req.Role)
	}
	wsMode := strings.ToLower(strings.TrimSpace(req.Workspace))
	if wsMode == "" {
		wsMode = WorkspaceInherit
	}
	if wsMode != WorkspaceInherit && wsMode != WorkspaceWorktree {
		return nil, fmt.Errorf("invalid workspace mode %q (want inherit or worktree)", req.Workspace)
	}
	transportMode := strings.ToLower(strings.TrimSpace(req.Transport))
	if transportMode == "" {
		transportMode = TransportLocal
	}
	if transportMode != TransportLocal && transportMode != TransportComlink {
		return nil, fmt.Errorf("invalid transport %q (want local or comlink)", req.Transport)
	}
	comlinkPeer := strings.TrimSpace(req.ComlinkPeer)
	if transportMode == TransportComlink && comlinkPeer == "" {
		return nil, errors.New("comlink_peer is required when transport=comlink")
	}
	if strings.TrimSpace(req.Brief) == "" {
		return nil, errors.New("brief is required when spawning a member")
	}

	ls.mu.Lock()
	callerRec := ls.state.Members[caller]
	if callerRec == nil || (callerRec.Role != RoleCoordinator && callerRec.Role != RolePlanner) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("only coordinator or planner may spawn members (caller=%q)", caller)
	}
	if existing, dup := ls.state.Members[name]; dup && existing.State != MemberStateKilled {
		ls.mu.Unlock()
		return nil, fmt.Errorf("member @%s already exists in swarm %s", name, ls.state.SwarmID)
	}
	swarmID := ls.state.SwarmID
	swarmTitle := ls.state.Title
	swarmGoal := ls.state.GoalPurpose
	baseWS := slices.Clone(ls.state.WorkspaceURIs)
	policy := normalizePolicy(nonEmpty(req.PermissionPolicy, ls.state.PermissionPolicy))
	requireStrictCrossFamily := ls.state.RequireStrictCrossFamily
	var avoidCheckpoints []string
	if role == RoleVerifier {
		avoidCheckpoints = ls.activeWorkerCheckpointsLocked(req.TaskName)
	}
	var forkConvID string
	var forkStep int32
	if hoistedFork != nil {
		if hoistedFork.workspaceMode == WorkspaceWorktree || wsMode == WorkspaceWorktree {
			ls.mu.Unlock()
			return nil, fmt.Errorf("fork_from %q (workspace=%s) cannot fork into different worktree workspace (workspace=%s)", req.ForkFrom, hoistedFork.workspaceMode, wsMode)
		}
		forkConvID = hoistedFork.convID
		forkStep = hoistedFork.stepIndex
	} else if strings.TrimSpace(req.ForkFrom) != "" {
		if fm := ls.state.Members[normalizeMemberName(req.ForkFrom)]; fm == nil {
			ls.mu.Unlock()
			return nil, fmt.Errorf("fork_from member %q not found", req.ForkFrom)
		}
	}
	anyTaskReported := false
	for _, t := range ls.state.Tasks {
		if t != nil && t.Status == TaskStatusReported {
			anyTaskReported = true
			break
		}
	}
	ls.mu.Unlock()

	if hoistedFork == nil && strings.TrimSpace(req.ForkFrom) != "" && transportMode != TransportComlink {
		ft, fErr := m.resolveForkTarget(ctx, ls, req.ForkFrom, wsMode)
		if fErr != nil {
			return nil, fErr
		}
		if ft != nil {
			forkConvID = ft.convID
			forkStep = ft.stepIndex
		}
	}

	shouldStartParked := req.StartParked
	if !shouldStartParked && !req.StartImmediate && role == RoleVerifier && strings.TrimSpace(req.TaskName) == "" && !anyTaskReported {
		shouldStartParked = true
	}
	if strings.TrimSpace(req.TaskName) != "" {
		// Members assigned an immediate task must execute it immediately.
		shouldStartParked = false
	}

	agentName := strings.TrimSpace(req.Agent)
	if agentName == "" {
		if role == RoleVerifier {
			agentName = "nexum-verifier"
		} else {
			agentName = "nexum-worker"
		}
	}

	var modelEnum, modelLabel, cascadeNote, cascadeWarn, bucketID, originalModel string
	var fallbackFrom3P bool
	requestedModel := strings.TrimSpace(req.Model)
	isAuto := false
	inferredTier := ""
	effectiveWorkerWidth := 1
	if strings.HasPrefix(strings.ToLower(requestedModel), "auto:") {
		isAuto = true
		tierSpec := strings.TrimPrefix(strings.ToLower(requestedModel), "auto:")
		inferredTier = NormalizeCostTier(tierSpec)
		if mAlias := ModelForCostTier(tierSpec); mAlias != "" {
			requestedModel = mAlias
		}
	}
	if strings.EqualFold(requestedModel, "auto") {
		isAuto = true
		ls.mu.Lock()
		liveWorkers := 0
		liveVerifiers := 0
		for _, mem := range ls.state.Members {
			if mem == nil || mem.State == MemberStateKilled {
				continue
			}
			if mem.Role == RoleVerifier {
				liveVerifiers++
			} else if mem.Role == RoleWorker || mem.Role == RolePlanner {
				liveWorkers++
			}
		}
		inferredTier = ls.inferSpawnCostTierLocked(req.TaskName, req.TaskPrefix)
		ls.mu.Unlock()
		effectiveWorkerWidth = liveWorkers + 1
		requestedModel = resolveAutoModelWithLatency(role, effectiveWorkerWidth, liveVerifiers, liveVerifiers+1, inferredTier, m.latencyTracker)
	}
	if requestedModel != "" && m.ls != nil {
		// Fetch live catalog once outside ls.mu and refresh BucketQuotaController + FamilyQuotaController.
		liveModels, mErr := m.ls.GetModels(ctx)
		if mErr == nil && len(liveModels) > 0 {
			if m.bucketCtrl != nil {
				m.bucketCtrl.UpdateFromModels(liveModels)
			}
			if m.quotaCtrl != nil {
				m.quotaCtrl.UpdateFromModels(liveModels)
			}
			allowSpill := req.AllowSpillover || isAuto || IsLiteCascadeQuery(requestedModel) || role == RoleVerifier
			if !allowSpill && inferModelFamily("", "", requestedModel) == "anthropic" &&
				m.bucketCtrl != nil && m.bucketCtrl.IsFamilyExhausted("anthropic") && !requireStrictCrossFamily {
				allowSpill = true
			}
			dec, cErr := ResolveModelWithCascadeFromModels(liveModels, CascadeRequest{
				Requested:                requestedModel,
				Role:                     role,
				CostTier:                 inferredTier,
				WorkerWidth:              effectiveWorkerWidth,
				AllowSpillover:           allowSpill,
				RequireStrictCrossFamily: requireStrictCrossFamily,
				IsAuto:                   false,
				AvoidCheckpoints:         avoidCheckpoints,
				Buckets:                  m.bucketCtrl,
				Congestion:               m.CongestionSnapshot(),
			})
			if cErr != nil {
				if errors.Is(cErr, ErrStrictCrossFamilyExhausted) {
					return nil, fmt.Errorf("resolve model %q: %w", requestedModel, cErr)
				}
				res, rErr := m.ls.ResolveModel(ctx, requestedModel)
				if rErr != nil {
					return nil, fmt.Errorf("resolve model %q: %w", requestedModel, rErr)
				}
				modelEnum = res.Enum
				modelLabel = res.Label
				cascadeWarn = res.Warning
			} else {
				modelEnum = dec.Resolved.Enum
				modelLabel = dec.Resolved.Label
				bucketID = dec.BucketID
				cascadeWarn = dec.Warning
				if dec.FallbackFrom3P {
					originalModel = requestedModel
					fallbackFrom3P = true
				}
				if dec.Cascaded && dec.Alias != "" {
					requestedModel = dec.Alias
				}
				if dec.Note != "" {
					cascadeNote = dec.Note
				}
				if dec.FallbackFrom3P {
					noteSuffix := " (Nexum witness identity separation workers ∩ reviewers = ∅ remains strictly enforced)"
					if cascadeNote == "" {
						cascadeNote = fmt.Sprintf("3P quota exhausted -> automatic Google fallback %s (%s)%s", modelLabel, requestedModel, noteSuffix)
					} else if !strings.Contains(cascadeNote, "workers ∩ reviewers") {
						cascadeNote += noteSuffix
					}
				}
			}
		} else {
			if IsLiteCascadeQuery(requestedModel) {
				res, resolvedAlias, cNote, rErr := ResolveLiteWithCascade(ctx, m.ls, requestedModel)
				if rErr != nil {
					return nil, fmt.Errorf("resolve model %q: %w", requestedModel, rErr)
				}
				modelEnum = res.Enum
				modelLabel = res.Label
				if cNote != "" {
					requestedModel = resolvedAlias
					cascadeNote = cNote
				}
			} else {
				res, rErr := m.ls.ResolveModel(ctx, requestedModel)
				if rErr != nil {
					return nil, fmt.Errorf("resolve model %q: %w", requestedModel, rErr)
				}
				modelEnum = res.Enum
				modelLabel = res.Label
				cascadeWarn = res.Warning
			}
		}
	}
	modelFamily := inferModelFamily(modelLabel, modelEnum, requestedModel)
	if bucketID == "" && m.bucketCtrl != nil && (modelEnum != "" || modelLabel != "" || requestedModel != "") {
		bucketID = m.bucketCtrl.BucketForModel(nonEmpty(modelEnum, requestedModel), modelLabel)
	}
	modelRank := InferModelCostRank(modelLabel, modelEnum, requestedModel)
	costTier := CostTierFromRank(modelRank)

	ls.mu.RLock()
	maxRankCap := ls.maxCostTierRankLocked()
	tracker := ls.treeTracker
	depth := ls.depth
	parentSwarmID := ""
	parentTaskName := ""
	if ls.state.Lineage != nil {
		parentSwarmID = ls.state.Lineage.ParentSwarmID
		parentTaskName = ls.state.Lineage.ParentTaskName
	}
	blockedFork := (role == RoleWorker || role == RolePlanner) && forkConvID != "" && ls.isBlockedAncestorWitnessLocked(forkConvID, "")
	ls.mu.RUnlock()
	if err := checkModelRankCap(modelRank, maxRankCap); err != nil {
		return nil, err
	}
	if blockedFork {
		return nil, fmt.Errorf("cross-tree witness independence violation: cannot fork ancestor witness %q as %s", forkConvID, role)
	}

	// Atomically reserve 1 unique tree-member slot BEFORE worktree / StartCascade / RegisterRemoteMember.
	// Deferred Release() rolls back pendingSlots on every error exit!
	slotRes, slotErr := tracker.reserveTreeMemberSlots(1)
	if slotErr != nil {
		return nil, slotErr
	}
	defer slotRes.Release()

	workerWS := baseWS
	var wtInfo *worktree.Info
	if wsMode == WorkspaceWorktree {
		if len(baseWS) == 0 {
			return nil, errors.New("workspace=worktree requires an active git workspace on the swarm")
		}
		var (
			info *worktree.Info
			err  error
		)
		if len(req.ScopedPaths) > 0 || req.IncludeDirtyPaths || req.AllowDisjointDirty {
			info, err = m.wt.CreateWithOptions(ctx, baseWS[0], swarmID, name, worktree.CreateOptions{
				ScopedPaths:        req.ScopedPaths,
				IncludeDirtyPaths:  req.IncludeDirtyPaths,
				AllowDisjointDirty: req.AllowDisjointDirty || len(req.ScopedPaths) > 0,
			})
		} else {
			info, err = m.wt.Create(ctx, baseWS[0], swarmID, name)
		}
		if err != nil {
			return nil, err
		}
		wtInfo = info
		workerWS = []string{info.URI}
	}

	_, pub, err := ls.vault.EnsureIdentity(name)
	if err != nil {
		if wtInfo != nil {
			_, _ = m.wt.Remove(context.Background(), wtInfo.RepoRoot, wtInfo.Path, wtInfo.BaseCommit, true)
		}
		return nil, fmt.Errorf("create identity for @%s: %w", name, err)
	}
	if role == RoleWorker || role == RolePlanner {
		ls.mu.RLock()
		blockedPub := ls.isBlockedAncestorWitnessLocked("", pub.ID())
		ls.mu.RUnlock()
		if blockedPub {
			if wtInfo != nil {
				_, _ = m.wt.Remove(context.Background(), wtInfo.RepoRoot, wtInfo.Path, wtInfo.BaseCommit, true)
			}
			return nil, fmt.Errorf("cross-tree witness independence violation: public_id %s is an ancestor witness", pub.ID())
		}
	}

	var convID string
	var comlinkCallID string
	if transportMode == TransportComlink {
		convID = "comlink:" + swarmID + ":" + name
		if disp := m.getFederationDispatcher(); disp != nil {
			cid, rerr := disp.RegisterRemoteMember(ctx, swarmID, &MemberRecord{
				Name:           name,
				Role:           role,
				ConversationID: convID,
				PublicID:       pub.ID(),
				Transport:      TransportComlink,
				ComlinkPeer:    comlinkPeer,
				ModelRequested: requestedModel,
				ModelEnum:      modelEnum,
				ModelLabel:     modelLabel,
				ModelFamily:    modelFamily,
				CostTier:       costTier,
				Brief:          req.Brief,
			})
			if rerr != nil {
				if wtInfo != nil {
					_, _ = m.wt.Remove(context.Background(), wtInfo.RepoRoot, wtInfo.Path, wtInfo.BaseCommit, true)
				}
				return nil, fmt.Errorf("connect federated comlink peer %q for @%s: %w", comlinkPeer, name, rerr)
			}
			comlinkCallID = cid
		}
	} else {
		if m.ls != nil {
			convID, err = m.ls.StartCascade(ctx, lsclient.StartCascadeParams{
				AgentName:      agentName,
				RequestedModel: modelEnum,
				WorkspaceURIs:  workerWS,
				Tags:           []string{"nectere", "nexum-swarm:" + swarmID, "member:" + name},
				ForkFromID:     forkConvID,
				ForkStepIndex:  forkStep,
				Title:          fmt.Sprintf("[Nectere @%s] %s", name, truncateText(swarmTitle, 42)),
			})
			if err != nil {
				if lsclient.IsRateLimitErr(err) {
					m.recordBucket429(bucketID, modelFamily)
				}
				if wtInfo != nil {
					_, _ = m.wt.Remove(context.Background(), wtInfo.RepoRoot, wtInfo.Path, wtInfo.BaseCommit, true)
				}
				return nil, fmt.Errorf("start conversation for @%s: %w", name, err)
			}
		} else {
			convID = "offline-" + swarmID + "-" + name
		}
	}
	if role == RoleWorker || role == RolePlanner {
		ls.mu.RLock()
		blockedConv := ls.isBlockedAncestorWitnessLocked(convID, pub.ID())
		ls.mu.RUnlock()
		if blockedConv {
			if transportMode != TransportComlink && m.ls != nil && convID != "" {
				cCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = m.ls.CancelCascadeInvocation(cCtx, convID, true)
				cancel()
			}
			if wtInfo != nil {
				_, _ = m.wt.Remove(context.Background(), wtInfo.RepoRoot, wtInfo.Path, wtInfo.BaseCommit, true)
			}
			return nil, fmt.Errorf("cross-tree witness independence violation: conversation %q is an ancestor witness and cannot spawn as %s", convID, role)
		}
	}

	now := time.Now().UTC()
	initState := MemberStateWorking
	waitingExplicit := false
	kickoffDelivered := true
	if shouldStartParked {
		initState = MemberStateWaiting
		waitingExplicit = true
		kickoffDelivered = false
	}
	rec := &MemberRecord{
		Name:             name,
		Role:             role,
		Agent:            agentName,
		ConversationID:   convID,
		PublicID:         pub.ID(),
		ModelRequested:   requestedModel,
		ModelEnum:        modelEnum,
		ModelLabel:       modelLabel,
		ModelFamily:      modelFamily,
		CostTier:         costTier,
		BucketID:         bucketID,
		OriginalModel:    originalModel,
		FallbackFrom3P:   fallbackFrom3P,
		Transport:        transportMode,
		ComlinkPeer:      comlinkPeer,
		ComlinkCallID:    comlinkCallID,
		PermissionPolicy: policy,
		WorkspaceMode:    wsMode,
		Worktree:         wtInfo,
		State:            initState,
		WakeMode:         WakeModeMentions,
		WaitingExplicit:  waitingExplicit,
		StartParked:      shouldStartParked,
		KickoffDelivered: kickoffDelivered,
		Brief:            req.Brief,
		TaskPrefix:       sanitizeName(req.TaskPrefix),
		Subscriptions:    defaultMemberSubscriptions(req.Subscriptions...),
		CreatedAt:        now,
		LastActiveAt:     now,
	}

	spawnPrefix := fmt.Sprintf("@%s (%s, model=%s, workspace=%s", name, role, nonEmpty(modelLabel, "agent default"), wsMode)
	if transportMode == TransportComlink {
		spawnPrefix += ", transport=comlink"
	}
	if shouldStartParked {
		spawnPrefix += ", start_parked=true"
	}
	spawnText := truncateText(fmt.Sprintf("%s) -- %s", spawnPrefix, req.Brief), maxSpawnBoardTextLen)

	ls.mu.Lock()
	// Initialize read cursors to current BoardSeq right before emitting the spawn commitment card
	// so late-spawned members skip stale prior entries on their first unread_only board read.
	rec.LastReadSeq = ls.state.BoardSeq
	rec.LastSeenPromptSeq = ls.state.BoardSeq
	rec.RelevantBoardSeq = ls.state.BoardSeq
	sampleMemberOccupancyLocked(ls.state, now)
	ls.state.Members[name] = rec
	sampleMemberOccupancyLocked(ls.state, now)
	ls.state.UpdatedAt = now
	entry, _ := ls.appendBoardLocked(BoardEntry{
		Kind:     BoardKindChat,
		Action:   "member_spawned",
		Author:   caller,
		Mentions: []string{name},
		TaskName: req.TaskName,
		Text:     spawnText,
		Meta: map[string]string{
			"role":            role,
			"public_id":       shortStr(pub.ID(), 16),
			"conversation_id": convID,
			"start_parked":    fmt.Sprintf("%t", shouldStartParked),
		},
	})
	lastSeq := entry.Seq
	if cascadeNote != "" || cascadeWarn != "" {
		noteText := cascadeNote
		if noteText == "" {
			noteText = cascadeWarn
		} else if cascadeWarn != "" && !strings.Contains(noteText, cascadeWarn) {
			noteText = noteText + "; " + cascadeWarn
		}
		cascMeta := map[string]string{
			"to_alias": requestedModel,
			"to_model": modelLabel,
			"to_enum":  modelEnum,
		}
		if bucketID != "" {
			cascMeta["bucket_id"] = bucketID
		}
		if fallbackFrom3P {
			cascMeta["fallback_from_3p"] = "true"
			cascMeta["original_model"] = originalModel
		}
		if cascadeWarn != "" {
			cascMeta["warning"] = cascadeWarn
		}
		cascEntry, _ := ls.appendBoardLocked(BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "model_cascaded",
			Author:   RoleCoordinator,
			Mentions: []string{name},
			TaskName: req.TaskName,
			Text:     fmt.Sprintf("@%s %s", name, noteText),
			Meta:     cascMeta,
		})
		lastSeq = cascEntry.Seq
	}
	if shouldStartParked {
		rec.LastReadSeq = lastSeq
		rec.LastSeenPromptSeq = lastSeq
		rec.RelevantBoardSeq = lastSeq
	}
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkMember(name)
	if !deferPersist {
		_ = ls.flushDirtyLocked()
	}
	ls.mu.Unlock()

	slotRes.Commit(swarmID, convID)
	if wtInfo != nil {
		m.registerWorktreeWorkspace(swarmID, wtInfo)
	}
	if role == RoleVerifier && tracker != nil {
		tracker.UpsertPoolVerifier(swarmID, poolVerifierInfo{
			Name:           name,
			ConvID:         convID,
			PublicID:       pub.ID(),
			ModelEnum:      modelEnum,
			ModelLabel:     modelLabel,
			ModelRequested: requestedModel,
			ModelFamily:    modelFamily,
			CostTier:       costTier,
			Transport:      transportMode,
			ComlinkPeer:    comlinkPeer,
			ComlinkCallID:  comlinkCallID,
		})
	}

	m.addConvMembership(convID, ConvMembership{
		SwarmID:        swarmID,
		MemberName:     name,
		Role:           role,
		Depth:          depth,
		ParentSwarmID:  parentSwarmID,
		ParentTaskName: parentTaskName,
	})
	if !deferPersist {
		m.syncActiveConvsIndex()
	}

	// Optionally claim the named task atomically for this worker (SuppressWake: true avoids duplicate post-spawn wake).
	var claimedNote string
	if strings.TrimSpace(req.TaskName) != "" {
		var taskRec *TaskRecord
		var claimErr error
		if deferPersist {
			ls.mu.Lock()
			taskRec, _, claimErr = ls.claimTaskLocked(caller, ClaimTaskRequest{
				SwarmID:         swarmID,
				CallerConvID:    req.CallerConvID,
				TaskName:        req.TaskName,
				Assignee:        name,
				Witness:         req.Witness,
				Witnesses:       req.Witnesses,
				WitnessStrategy: req.WitnessStrategy,
				WitnessCount:    req.WitnessCount,
				SuppressWake:    true,
			}, true, "", 0, false)
			eff := ls.takePostUnlockEffectsLocked()
			ls.mu.Unlock()
			m.runPostUnlockEffects(eff)
		} else {
			taskRec, claimErr = m.ClaimTask(ClaimTaskRequest{
				SwarmID:         swarmID,
				CallerConvID:    req.CallerConvID,
				TaskName:        req.TaskName,
				Assignee:        name,
				Witness:         req.Witness,
				Witnesses:       req.Witnesses,
				WitnessStrategy: req.WitnessStrategy,
				WitnessCount:    req.WitnessCount,
				SuppressWake:    true,
			})
		}
		if claimErr != nil {
			claimedNote = fmt.Sprintf("\nNote: automatic claim of task %q deferred (%v).", req.TaskName, claimErr)
		} else {
			claimedNote = fmt.Sprintf("\nAssigned Nexum TaskLease: task=%q generation=%d protocol=%s (witness=@%s).\nTask Purpose: %s\nAcceptance Criteria: %s",
				taskRec.Name, taskRec.Generation, shortStr(taskRec.ProtocolID, 12), strings.Join(taskRec.RequiredWitnesses, ",@"),
				taskRec.Purpose, taskRec.AcceptanceCriteria)
			if len(taskRec.OwnedPaths) > 0 {
				claimedNote += fmt.Sprintf("\nOwned Paths (exclusive shared-filesystem lease): %s", strings.Join(taskRec.OwnedPaths, ", "))
			}
			if len(taskRec.ContextRefs) > 0 {
				ls.mu.RLock()
				if curTask := ls.state.Tasks[taskRec.Name]; curTask != nil {
					if ctxNote := ls.formatContextRefsSnippetLocked(curTask); ctxNote != "" {
						claimedNote += "\n" + ctxNote
					}
				}
				ls.mu.RUnlock()
			}
		}
	}

	if transportMode != TransportComlink && m.ls != nil && !shouldStartParked {
		wsNote := "Shared workspace (inherit)."
		if wtInfo != nil {
			wsNote = fmt.Sprintf("Isolated git worktree at `%s` on branch `%s` (base `%s`). Commit your edits to this branch.",
				wtInfo.Path, wtInfo.Branch, shortStr(wtInfo.BaseCommit, 10))
		}
		kickoff := formatRoleKickoff(name, role, swarmTitle, swarmID, swarmGoal, wsNote, claimedNote, entry.Seq, caller, req.Brief)
		if sendErr := m.ls.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
			CascadeID:       convID,
			Prompt:          kickoff,
			PlanModel:       modelEnum,
			ClientMessageID: fmt.Sprintf("nectere-brief-%s-%s", swarmID, name),
		}); sendErr != nil && lsclient.IsRateLimitErr(sendErr) {
			m.handleMemberRateLimit(swarmID, name, modelEnum)
		}
	}

	ls.mu.Lock()
	cp := cloneMember(ls.state.Members[name])
	ls.mu.Unlock()
	return cp, nil
}

// SpawnMemberBatchRequest spawns multiple homogeneous workers (<name>-1..N) or
// sharded per-task workers (<name>-1..len(Tasks)) with bounded LS concurrency.
type SpawnMemberBatchRequest struct {
	SwarmID          string   `json:"swarm_id"`
	CallerConvID     string   `json:"caller_conv_id"`
	Name             string   `json:"name"`
	N                int      `json:"n,omitempty"`
	Tasks            []string `json:"tasks,omitempty"`
	Role             string   `json:"role,omitempty"`
	Agent            string   `json:"agent,omitempty"`
	Model            string   `json:"model,omitempty"`
	Workspace        string   `json:"workspace,omitempty"`
	ForkFrom         string   `json:"fork_from,omitempty"`
	PermissionPolicy string   `json:"permission_policy,omitempty"`
	Brief            string   `json:"brief"`
	TaskPrefix       string   `json:"task_prefix,omitempty"`
	Witness          string   `json:"witness,omitempty"`
	WitnessPool      []string `json:"witness_pool,omitempty"`
	WitnessStrategy  string   `json:"witness_strategy,omitempty"`
	WitnessCount     int      `json:"witness_count,omitempty"`
	StartParked      bool     `json:"start_parked,omitempty"`
	StartImmediate   bool     `json:"start_immediate,omitempty"`
	AllowSpillover   bool     `json:"allow_spillover,omitempty"`
	Subscriptions    []string `json:"subscriptions,omitempty"`
}

// SpawnMemberBatch spawns N or len(Tasks) named members concurrently (max 64 in flight),
// batching KeyVault identity creation, coalescing state persistence, and distributing optional WitnessPool across tasks.
func (m *Manager) SpawnMemberBatch(ctx context.Context, req SpawnMemberBatchRequest) ([]*MemberRecord, error) {
	count := len(req.Tasks)
	if count == 0 {
		count = req.N
	}
	if count <= 1 {
		taskName := ""
		if len(req.Tasks) == 1 {
			taskName = req.Tasks[0]
		}
		wit := req.Witness
		if wit == "" && len(req.WitnessPool) > 0 {
			wit = req.WitnessPool[0]
		}
		mem, err := m.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:          req.SwarmID,
			CallerConvID:     req.CallerConvID,
			Name:             req.Name,
			Role:             req.Role,
			Agent:            req.Agent,
			Model:            req.Model,
			Workspace:        req.Workspace,
			ForkFrom:         req.ForkFrom,
			PermissionPolicy: req.PermissionPolicy,
			Brief:            req.Brief,
			TaskPrefix:       req.TaskPrefix,
			TaskName:         taskName,
			Witness:          wit,
			StartParked:      req.StartParked,
			StartImmediate:   req.StartImmediate,
			AllowSpillover:   req.AllowSpillover,
			Subscriptions:    req.Subscriptions,
		})
		if err != nil {
			return nil, err
		}
		return []*MemberRecord{mem}, nil
	}
	if count > 512 {
		return nil, fmt.Errorf("batch spawn count %d exceeds max 512", count)
	}
	base := normalizeMemberName(req.Name)
	if base == "" || base == RoleCoordinator || base == "all" {
		return nil, fmt.Errorf("invalid base member name %q", req.Name)
	}
	if len(base) > 22 {
		base = strings.TrimRight(base[:22], "-_")
	}

	// Authorize caller BEFORE minting identities in encrypted KeyVault.
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	ls.mu.Lock()
	callerRec := ls.state.Members[caller]
	if callerRec == nil || (callerRec.Role != RoleCoordinator && callerRec.Role != RolePlanner) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("only coordinator or planner may spawn members (caller=%q)", caller)
	}
	existingWorkers := 0
	existingVerifiers := 0
	for _, mem := range ls.state.Members {
		if mem == nil || mem.State == MemberStateKilled {
			continue
		}
		if mem.Role == RoleVerifier {
			existingVerifiers++
		} else if mem.Role == RoleWorker || mem.Role == RolePlanner {
			existingWorkers++
		}
	}
	slotTiers := make([]string, count)
	for i := 0; i < count; i++ {
		tn := ""
		if i < len(req.Tasks) {
			tn = strings.TrimSpace(req.Tasks[i])
		}
		slotTiers[i] = ls.inferSpawnCostTierLocked(tn, req.TaskPrefix)
	}
	ls.mu.Unlock()
	var hoistedFork *hoistedForkTarget
	if strings.TrimSpace(req.ForkFrom) != "" {
		batchWS := strings.ToLower(strings.TrimSpace(req.Workspace))
		if batchWS == "" {
			batchWS = WorkspaceInherit
		}
		hoistedFork, err = m.resolveForkTarget(ctx, ls, req.ForkFrom, batchWS)
		if err != nil {
			return nil, err
		}
	}

	// Pre-mint all member identities in ONE encrypted KeyVault write before parallel spawning.
	names := make([]string, count)
	for i := 0; i < count; i++ {
		names[i] = fmt.Sprintf("%s-%d", base, i+1)
	}
	_, _ = ls.vault.EnsureIdentities(names)

	var normPool []string
	for _, w := range req.WitnessPool {
		if wn := normalizeMemberName(w); wn != "" && !slices.Contains(normPool, wn) {
			normPool = append(normPool, wn)
		}
	}

	// Pre-resolve width-aware auto model tiering across the whole batch before goroutines launch.
	batchRole := strings.ToLower(strings.TrimSpace(req.Role))
	if batchRole == "" {
		batchRole = RoleWorker
	}

	out := make([]*MemberRecord, count)
	errs := make([]error, count)
	sem := make(chan struct{}, 64)
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			memberName := names[idx]
			taskName := ""
			brief := req.Brief
			if idx < len(req.Tasks) {
				taskName = strings.TrimSpace(req.Tasks[idx])
				if taskName != "" {
					brief = fmt.Sprintf("[Shard %d/%d · Task %q]\n%s", idx+1, count, taskName, req.Brief)
				}
			}
			wit := req.Witness
			if wit == "" && len(normPool) > 0 {
				wit = normPool[idx%len(normPool)]
			}
			slotModel := req.Model
			slotAllowSpill := req.AllowSpillover
			if strings.EqualFold(strings.TrimSpace(slotModel), "auto") {
				slotAllowSpill = true
				totalVer := existingVerifiers
				if batchRole == RoleVerifier {
					totalVer += count
				}
				slotModel = resolveAutoModelWithLatency(batchRole, existingWorkers+count, existingVerifiers+idx, totalVer, slotTiers[idx], m.latencyTracker)
			} else if strings.HasPrefix(strings.ToLower(strings.TrimSpace(slotModel)), "auto:") {
				slotAllowSpill = true
			}
			mem, err := m.spawnMemberInternal(ctx, SpawnMemberRequest{
				SwarmID:          req.SwarmID,
				CallerConvID:     req.CallerConvID,
				Name:             memberName,
				Role:             req.Role,
				Agent:            req.Agent,
				Model:            slotModel,
				Workspace:        req.Workspace,
				ForkFrom:         req.ForkFrom,
				PermissionPolicy: req.PermissionPolicy,
				Brief:            brief,
				TaskPrefix:       req.TaskPrefix,
				TaskName:         taskName,
				Witness:          wit,
				WitnessStrategy:  req.WitnessStrategy,
				WitnessCount:     req.WitnessCount,
				StartParked:      req.StartParked,
				StartImmediate:   req.StartImmediate,
				AllowSpillover:   slotAllowSpill,
				Subscriptions:    req.Subscriptions,
			}, true, hoistedFork)
			out[idx] = mem
			errs[idx] = err
		}(i)
	}
	wg.Wait()

	var succeeded []*MemberRecord
	var firstErr error
	for i := 0; i < count; i++ {
		if out[i] != nil {
			succeeded = append(succeeded, out[i])
		}
		if errs[i] != nil && firstErr == nil {
			firstErr = errs[i]
		}
	}
	if len(succeeded) > 0 {
		ls.mu.Lock()
		_ = ls.flushDirtyLocked()
		ls.mu.Unlock()
		m.syncActiveConvsIndex()
	}
	if firstErr != nil {
		return succeeded, fmt.Errorf("spawned %d/%d members; first error: %w", len(succeeded), count, firstErr)
	}
	return succeeded, nil
}

// SpawnMembersMixedRequest spawns a heterogeneous roster of verifiers, workers, and planners
// in one call, enrolling verifiers first (typically start_parked) and then booting workers concurrently.
type SpawnMembersMixedRequest struct {
	SwarmID      string               `json:"swarm_id"`
	CallerConvID string               `json:"caller_conv_id"`
	Members      []SpawnMemberRequest `json:"members"`
	WitnessPool  []string             `json:"witness_pool,omitempty"`
}

// SpawnMembersMixed enrolls all verifiers in req.Members first, then concurrently boots all
// workers/planners (bounded sem=64, coalesced state write), returning members in original request order (preserving partial results on error).
func (m *Manager) SpawnMembersMixed(ctx context.Context, req SpawnMembersMixedRequest) ([]*MemberRecord, error) {
	if len(req.Members) == 0 {
		return nil, errors.New("at least one member is required in members[]")
	}
	if len(req.Members) > 512 {
		return nil, fmt.Errorf("mixed spawn count %d exceeds max 512", len(req.Members))
	}
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	ls.mu.Lock()
	callerRec := ls.state.Members[caller]
	if callerRec == nil || (callerRec.Role != RoleCoordinator && callerRec.Role != RolePlanner) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("only coordinator or planner may spawn members (caller=%q)", caller)
	}
	ls.mu.Unlock()

	// Hoist ForkFrom trajectory resolution ONCE per distinct fork_from target outside goroutines.
	hoistedForks := make(map[string]*hoistedForkTarget)
	for _, mr := range req.Members {
		if strings.TrimSpace(mr.ForkFrom) == "" {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(mr.Transport), TransportComlink) {
			continue
		}
		normFrom := normalizeMemberName(mr.ForkFrom)
		wsMode := strings.ToLower(strings.TrimSpace(mr.Workspace))
		if wsMode == "" {
			wsMode = WorkspaceInherit
		}
		if existing, ok := hoistedForks[normFrom]; ok {
			if existing.workspaceMode == WorkspaceWorktree || wsMode == WorkspaceWorktree {
				return nil, fmt.Errorf("fork_from @%s (workspace=%s) cannot fork into different worktree workspace (workspace=%s)", normFrom, existing.workspaceMode, wsMode)
			}
			continue
		}
		ft, fErr := m.resolveForkTarget(ctx, ls, mr.ForkFrom, wsMode)
		if fErr != nil {
			return nil, fErr
		}
		hoistedForks[normFrom] = ft
	}

	// Pre-mint all identities in a single KeyVault write.
	var allNames []string
	for _, mr := range req.Members {
		if n := normalizeMemberName(mr.Name); n != "" {
			allNames = append(allNames, n)
		}
	}
	_, _ = ls.vault.EnsureIdentities(allNames)

	var normPool []string
	for _, w := range req.WitnessPool {
		if wn := normalizeMemberName(w); wn != "" && !slices.Contains(normPool, wn) {
			normPool = append(normPool, wn)
		}
	}

	var verifierIdxs []int
	var explicitWorkerIdxs []int
	var poolWorkerIdxs []int
	for i, mr := range req.Members {
		role := strings.ToLower(strings.TrimSpace(mr.Role))
		if role == RoleVerifier {
			verifierIdxs = append(verifierIdxs, i)
		} else if strings.TrimSpace(mr.TaskName) != "" {
			explicitWorkerIdxs = append(explicitWorkerIdxs, i)
		} else {
			poolWorkerIdxs = append(poolWorkerIdxs, i)
		}
	}

	ls.mu.Lock()
	existingWorkers := 0
	existingVerifiers := 0
	for _, mem := range ls.state.Members {
		if mem == nil || mem.State == MemberStateKilled {
			continue
		}
		if mem.Role == RoleVerifier {
			existingVerifiers++
		} else if mem.Role == RoleWorker || mem.Role == RolePlanner {
			existingWorkers++
		}
	}
	memberTiers := make([]string, len(req.Members))
	for i, mr := range req.Members {
		memberTiers[i] = ls.inferSpawnCostTierLocked(mr.TaskName, mr.TaskPrefix)
	}
	ls.mu.Unlock()
	totalWorkerWidth := existingWorkers + len(explicitWorkerIdxs) + len(poolWorkerIdxs)

	out := make([]*MemberRecord, len(req.Members))
	errs := make([]error, len(req.Members))

	runGroup := func(idxs []int, applyPool bool) {
		if len(idxs) == 0 {
			return
		}
		sem := make(chan struct{}, 64)
		var wg sync.WaitGroup
		for pos, origIdx := range idxs {
			wg.Add(1)
			go func(p, idx int) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				sub := req.Members[idx]
				sub.SwarmID = req.SwarmID
				sub.CallerConvID = req.CallerConvID
				subRole := strings.ToLower(strings.TrimSpace(sub.Role))
				if subRole == "" {
					subRole = RoleWorker
				}
				if strings.EqualFold(strings.TrimSpace(sub.Model), "auto") {
					sub.AllowSpillover = true
					sub.Model = resolveAutoModelWithLatency(subRole, totalWorkerWidth, existingVerifiers+p, existingVerifiers+len(verifierIdxs), memberTiers[idx], m.latencyTracker)
				} else if strings.HasPrefix(strings.ToLower(strings.TrimSpace(sub.Model)), "auto:") {
					sub.AllowSpillover = true
				}
				if applyPool && sub.Witness == "" && len(sub.Witnesses) == 0 && len(normPool) > 0 {
					sub.Witness = normPool[p%len(normPool)]
				}
				var ft *hoistedForkTarget
				if strings.TrimSpace(sub.ForkFrom) != "" {
					ft = hoistedForks[normalizeMemberName(sub.ForkFrom)]
				}
				mem, sErr := m.spawnMemberInternal(ctx, sub, true, ft)
				out[idx] = mem
				errs[idx] = sErr
			}(pos, origIdx)
		}
		wg.Wait()
	}

	// Phase 1: enroll verifiers first so their identities and records exist before workers claim tasks.
	runGroup(verifierIdxs, false)
	// Phase 2a: concurrently boot workers with explicit TaskName leases BEFORE parked/pool workers
	// so AutoDispatch watchdog ticks never steal an explicitly assigned task during mixed spawn.
	runGroup(explicitWorkerIdxs, true)
	// Phase 2b: concurrently boot remaining pool/parked workers and planners.
	runGroup(poolWorkerIdxs, true)

	var succeeded []*MemberRecord
	var firstErr error
	for i := range req.Members {
		if out[i] != nil {
			succeeded = append(succeeded, out[i])
		}
		if errs[i] != nil && firstErr == nil {
			firstErr = errs[i]
		}
	}
	if len(succeeded) > 0 {
		ls.mu.Lock()
		_ = ls.flushDirtyLocked()
		ls.mu.Unlock()
		m.syncActiveConvsIndex()
	}
	if firstErr != nil {
		return succeeded, fmt.Errorf("spawned %d/%d mixed members; first error: %w", len(succeeded), len(req.Members), firstErr)
	}
	return succeeded, nil
}

// SwitchModel updates a member's pinned model for subsequent turns without killing its conversation.
func (m *Manager) SwitchModel(ctx context.Context, swarmID, callerConvID, targetName, modelQuery string) (*MemberRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	target := normalizeMemberName(targetName)
	if target == "" {
		target = caller
	}
	if strings.TrimSpace(modelQuery) == "" {
		return nil, errors.New("model is required")
	}

	var enum, label string
	if m.ls != nil {
		res, err := m.ls.ResolveModel(ctx, modelQuery)
		if err != nil {
			return nil, err
		}
		enum, label = res.Enum, res.Label
	} else {
		if _, cLabel, _, _, ok := CanonicalModelSpec(modelQuery); ok {
			label = cLabel
		} else {
			label = modelQuery
		}
		if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(modelQuery)), "MODEL_") {
			enum = strings.TrimSpace(modelQuery)
		}
	}

	ls.mu.Lock()
	unlocked := false
	defer func() {
		if !unlocked {
			ls.mu.Unlock()
		}
	}()
	callerRec := ls.state.Members[caller]
	if caller != target && (callerRec == nil || callerRec.Role != RoleCoordinator) {
		return nil, fmt.Errorf("only @coordinator or @%s itself can switch @%s's model", target, target)
	}
	mem, ok := ls.state.Members[target]
	if !ok {
		return nil, fmt.Errorf("member @%s not found", target)
	}
	if mem.State == MemberStateKilled {
		return nil, fmt.Errorf("member @%s is killed and cannot switch models", target)
	}
	newFamily := inferModelFamily(label, enum, modelQuery)
	newRank := InferModelCostRank(label, enum, modelQuery)
	if err := checkModelRankCap(newRank, ls.maxCostTierRankLocked()); err != nil {
		return nil, err
	}
	if (callerRec == nil || callerRec.Role != RoleCoordinator) && mem.ModelFamily != "" && newFamily != mem.ModelFamily {
		for _, t := range ls.state.Tasks {
			if t == nil {
				continue
			}
			if t.Status == TaskStatusAccepted || t.Status == TaskStatusRejected || t.Status == TaskStatusIncomplete {
				continue
			}
			if slices.Contains(t.RequiredWitnesses, target) {
				return nil, fmt.Errorf("non-coordinator cannot switch @%s model family (%s -> %s) while assigned as active witness on task %q",
					target, mem.ModelFamily, newFamily, t.Name)
			}
		}
	}
	now := time.Now().UTC()
	mem.ModelRequested = modelQuery
	mem.ModelEnum = enum
	mem.ModelLabel = label
	mem.ModelFamily = newFamily
	mem.CostTier = CostTierFromRank(newRank)
	if m.bucketCtrl != nil {
		mem.BucketID = m.bucketCtrl.BucketForModel(nonEmpty(enum, modelQuery), label)
	}
	mem.FallbackFrom3P = false
	mem.OriginalModel = ""
	mem.LastModelSwitchAt = now
	mem.LastActiveAt = now
	switchDisplay := label
	if enum != "" {
		switchDisplay = fmt.Sprintf("%s (%s)", label, enum)
	}
	_, _ = ls.appendBoardLocked(BoardEntry{
		Kind:     BoardKindSystem,
		Action:   "model_switched",
		Author:   caller,
		Mentions: []string{target},
		Text:     fmt.Sprintf("Switched @%s to %s", target, switchDisplay),
	})
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkMember(target)
	_ = ls.flushDirtyLocked()
	if mem.Role == RoleVerifier && !mem.Inherited && ls.treeTracker != nil {
		ls.treeTracker.UpsertPoolVerifier(ls.swarmID, poolVerifierInfo{
			Name:             mem.Name,
			ConvID:           mem.ConversationID,
			PublicID:         mem.PublicID,
			ModelEnum:        mem.ModelEnum,
			ModelLabel:       mem.ModelLabel,
			ModelRequested:   mem.ModelRequested,
			ModelFamily:      mem.ModelFamily,
			CostTier:         mem.CostTier,
			Transport:        mem.Transport,
			ComlinkPeer:      mem.ComlinkPeer,
			ComlinkCallID:    mem.ComlinkCallID,
			ReviewsCompleted: mem.ReviewsCompleted,
		})
	}
	out := cloneMember(mem)
	ls.mu.Unlock()
	unlocked = true
	m.syncActiveConvsIndex()
	return out, nil
}

// isBlockingDissentPolicy returns true when witness dissent blocks acceptance (default "", "block", or "block_fast").
func isBlockingDissentPolicy(p string) bool {
	return p == "" || p == "block" || p == "block_fast"
}

func checkModelRankCap(newRank, maxRank int) error {
	if maxRank > 0 && newRank > maxRank {
		return fmt.Errorf("requested model cost tier rank %d exceeds swarm max_cost_tier_rank %d", newRank, maxRank)
	}
	return nil
}

// maxCostTierRankLocked returns the swarm's Recursion.MaxCostTierRank cap (0 = uncapped).
func (ls *liveSwarm) maxCostTierRankLocked() int {
	if ls == nil || ls.state == nil || ls.state.Recursion == nil {
		return 0
	}
	return ls.state.Recursion.MaxCostTierRank
}

// KillMemberResult summarizes teardown, optional transcript archival, and worktree inspection details.
type KillMemberResult struct {
	Member             *MemberRecord    `json:"member"`
	WorktreeStatus     *worktree.Status `json:"worktree_status,omitempty"`
	ArchivedTranscript string           `json:"archived_transcript,omitempty"`
}

// archiveMemberTranscript best-effort snapshots the Antigravity brain transcript.jsonl
// into data/swarms/<swarmID>/transcripts/<memberName>.jsonl before cancelling/cleaning up the member.
func (m *Manager) archiveMemberTranscript(swarmID, memberName, convID string) string {
	if m.brainDir == "" || m.brainDirDenied.Load() || strings.TrimSpace(convID) == "" || strings.TrimSpace(memberName) == "" {
		return ""
	}
	src := filepath.Join(m.brainDir, convID, ".system_generated", "logs", "transcript.jsonl")
	raw, err := os.ReadFile(src)
	if err != nil {
		if errors.Is(err, os.ErrPermission) {
			if m.brainDirDenied.CompareAndSwap(false, true) {
				fmt.Fprintf(os.Stderr, "[dag-runner] transcript archival disabled (sandbox/permission denied reading %q)\n", m.brainDir)
			}
		}
		return ""
	}
	if len(raw) == 0 {
		return ""
	}
	dstDir := filepath.Join(m.dataDir, "swarms", swarmID, "transcripts")
	if err := os.MkdirAll(dstDir, 0o700); err != nil {
		return ""
	}
	dst := filepath.Join(dstDir, sanitizeName(memberName)+".jsonl")
	tmp := fmt.Sprintf("%s.tmp.%d.%d", dst, os.Getpid(), stateTmpSeq.Add(1))
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		_ = os.Remove(tmp)
		return ""
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return ""
	}
	return dst
}

// KillMember terminates a worker conversation, best-effort archives its transcript.jsonl,
// and cleans up its git worktree (refusing silent discard of unmerged changes unless forceWorktree is true).
// Shared or Inherited verifiers are detached cleanly without cancelling live parent cascades.
func (m *Manager) KillMember(ctx context.Context, swarmID, callerConvID, targetName string, forceWorktree bool) (*KillMemberResult, error) {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil && strings.TrimSpace(swarmID) != "" {
		if cand, cErr := m.getLive(swarmID); cErr == nil && m.isCoordinatorOrAncestor(cand, callerConvID) {
			ls = cand
			caller = RoleCoordinator
			err = nil
		}
	}
	if err != nil {
		return nil, err
	}
	target := normalizeMemberName(targetName)
	if target == "" || target == RoleCoordinator {
		return nil, errors.New("cannot kill @coordinator")
	}

	ls.mu.Lock()
	if caller != RoleCoordinator {
		ls.mu.Unlock()
		return nil, errors.New("only @coordinator may kill workers")
	}
	mem, ok := ls.state.Members[target]
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("member @%s not found", target)
	}
	convID := mem.ConversationID
	inherited := mem.Inherited
	role := mem.Role
	transport := mem.Transport
	memCopy := cloneMember(mem)
	wtInfo := cloneWorktreeInfo(mem.Worktree)
	sid := ls.state.SwarmID
	tracker := ls.treeTracker
	poolSwarmID := ""
	if ls.state.Lineage != nil {
		poolSwarmID = ls.state.Lineage.VerifierPoolSwarmID
	}
	inFlightReviews := 0
	if role == RoleVerifier && poolSwarmID != "" {
		for _, t := range ls.state.Tasks {
			if t != nil && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) &&
				slices.Contains(t.RequiredWitnesses, target) &&
				!slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == target }) {
				inFlightReviews++
			}
		}
	}
	ls.mu.Unlock()

	isShared := inherited || m.activeMembershipCount(convID) > 1
	var archivedPath string
	var wtStatus *worktree.Status

	if !isShared {
		archivedPath = m.archiveMemberTranscript(sid, target, convID)
		if wtInfo != nil {
			st, rmErr := m.wt.Remove(ctx, wtInfo.RepoRoot, wtInfo.Path, wtInfo.BaseCommit, forceWorktree)
			wtStatus = st
			if rmErr != nil {
				ls.mu.Lock()
				cp := cloneMember(mem)
				ls.mu.Unlock()
				return &KillMemberResult{Member: cp, WorktreeStatus: wtStatus, ArchivedTranscript: archivedPath}, rmErr
			}
		}
		if transport == TransportComlink {
			if disp := m.getFederationDispatcher(); disp != nil {
				cCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				_ = disp.CloseRemoteMember(cCtx, sid, memCopy)
				cancel()
			}
		} else if m.ls != nil && convID != "" {
			cCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			_ = m.ls.CancelCascadeInvocation(cCtx, convID, true)
			cancel()
		}
	}

	ls.mu.Lock()
	now := time.Now().UTC()
	setMemberStateLocked(ls.state, mem, MemberStateKilled, now)
	mem.WaitingExplicit = false
	mem.PendingWakeSeq = 0
	mem.LastActiveAt = now
	ls.state.UpdatedAt = now
	action := "member_killed"
	text := fmt.Sprintf("Killed @%s", target)
	if isShared {
		action = "member_detached"
		text = fmt.Sprintf("Detached shared member @%s", target)
	}
	_, _ = ls.appendBoardLocked(BoardEntry{
		Kind:     BoardKindSystem,
		Action:   action,
		Author:   caller,
		Mentions: []string{target},
		Text:     text,
	})
	_ = ls.persistStateLocked()
	cp := cloneMember(mem)
	ls.mu.Unlock()

	m.removeConvMembership(convID, sid)
	if tracker != nil {
		tracker.DetachMember(sid, convID)
		if isShared {
			if poolSwarmID != "" && inFlightReviews > 0 {
				tracker.AdjustPoolVerifierInFlight(poolSwarmID, target, -inFlightReviews)
			}
		} else if role == RoleVerifier {
			tracker.MarkPoolVerifierKilled(sid, target)
		}
	}
	m.syncActiveConvsIndex()
	return &KillMemberResult{Member: cp, WorktreeStatus: wtStatus, ArchivedTranscript: archivedPath}, nil
}

// KillMembersBatchRequest kills multiple swarm members concurrently (bounded sem=8) with transcript archival.
type KillMembersBatchRequest struct {
	SwarmID      string   `json:"swarm_id"`
	CallerConvID string   `json:"caller_conv_id"`
	Names        []string `json:"names,omitempty"`
	KillAll      bool     `json:"kill_all,omitempty"`
	KillRole     string   `json:"kill_role,omitempty"` // worker | verifier | planner
	Force        bool     `json:"force,omitempty"`
}

// KillMembersBatchResult summarizes batch member teardown.
type KillMembersBatchResult struct {
	Killed []*KillMemberResult `json:"killed"`
	Errors []string            `json:"errors,omitempty"`
}

// KillMembersBatch terminates matching non-coordinator members concurrently (sem=8),
// best-effort archiving each transcript.jsonl into data/swarms/<swarmID>/transcripts/<member>.jsonl,
// followed by a single state.json + active_convs.json sync.
// Shared or Inherited verifiers are detached cleanly without cancelling live parent cascades.
func (m *Manager) KillMembersBatch(ctx context.Context, req KillMembersBatchRequest) (*KillMembersBatchResult, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil && strings.TrimSpace(req.SwarmID) != "" {
		if cand, cErr := m.getLive(req.SwarmID); cErr == nil && m.isCoordinatorOrAncestor(cand, req.CallerConvID) {
			ls = cand
			caller = RoleCoordinator
			err = nil
		}
	}
	if err != nil {
		return nil, err
	}
	if caller != RoleCoordinator {
		return nil, errors.New("only @coordinator may kill workers")
	}

	type killTarget struct {
		name            string
		convID          string
		inherited       bool
		role            string
		inFlightReviews int
		wtInfo          *worktree.Info
		member          *MemberRecord
	}

	killRole := strings.ToLower(strings.TrimSpace(req.KillRole))
	ls.mu.Lock()
	sid := ls.state.SwarmID
	tracker := ls.treeTracker
	poolSwarmID := ""
	if ls.state.Lineage != nil {
		poolSwarmID = ls.state.Lineage.VerifierPoolSwarmID
	}
	countInFlightReviews := func(name string) int {
		if poolSwarmID == "" {
			return 0
		}
		cnt := 0
		for _, t := range ls.state.Tasks {
			if t != nil && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) &&
				slices.Contains(t.RequiredWitnesses, name) &&
				!slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == name }) {
				cnt++
			}
		}
		return cnt
	}
	var targets []killTarget
	seen := make(map[string]bool)
	var preErrs []string

	if req.KillAll || killRole != "" {
		names := make([]string, 0, len(ls.state.Members))
		for n := range ls.state.Members {
			names = append(names, n)
		}
		sort.Strings(names)
		for _, n := range names {
			mem := ls.state.Members[n]
			if mem == nil || mem.Name == RoleCoordinator || mem.State == MemberStateKilled {
				continue
			}
			if !req.KillAll && killRole != "" && mem.Role != killRole {
				continue
			}
			seen[n] = true
			targets = append(targets, killTarget{
				name:            n,
				convID:          mem.ConversationID,
				inherited:       mem.Inherited,
				role:            mem.Role,
				inFlightReviews: countInFlightReviews(n),
				wtInfo:          cloneWorktreeInfo(mem.Worktree),
				member:          cloneMember(mem),
			})
		}
	}
	for _, rawName := range req.Names {
		tn := normalizeMemberName(rawName)
		if tn == "" || tn == RoleCoordinator {
			preErrs = append(preErrs, fmt.Sprintf("cannot kill %q", rawName))
			continue
		}
		if seen[tn] {
			continue
		}
		mem, ok := ls.state.Members[tn]
		if !ok {
			preErrs = append(preErrs, fmt.Sprintf("member @%s not found", tn))
			continue
		}
		if mem.State == MemberStateKilled {
			continue
		}
		seen[tn] = true
		targets = append(targets, killTarget{
			name:            tn,
			convID:          mem.ConversationID,
			inherited:       mem.Inherited,
			role:            mem.Role,
			inFlightReviews: countInFlightReviews(tn),
			wtInfo:          cloneWorktreeInfo(mem.Worktree),
			member:          cloneMember(mem),
		})
	}
	ls.mu.Unlock()

	if len(targets) == 0 {
		return &KillMembersBatchResult{Killed: []*KillMemberResult{}, Errors: preErrs}, nil
	}

	type killOutcome struct {
		target   killTarget
		shared   bool
		wtStatus *worktree.Status
		archived string
		err      error
	}
	outcomes := make([]killOutcome, len(targets))
	sem := make(chan struct{}, 32)
	var wg sync.WaitGroup
	for i, tgt := range targets {
		wg.Add(1)
		go func(idx int, t killTarget) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			isShared := t.inherited || m.activeMembershipCount(t.convID) > 1
			if isShared {
				outcomes[idx] = killOutcome{target: t, shared: true}
				return
			}
			archived := m.archiveMemberTranscript(sid, t.name, t.convID)
			var wtSt *worktree.Status
			if t.wtInfo != nil {
				st, rmErr := m.wt.Remove(ctx, t.wtInfo.RepoRoot, t.wtInfo.Path, t.wtInfo.BaseCommit, req.Force)
				wtSt = st
				if rmErr != nil {
					outcomes[idx] = killOutcome{target: t, wtStatus: wtSt, archived: archived, err: fmt.Errorf("@%s: %w", t.name, rmErr)}
					return
				}
			}
			if t.member != nil && t.member.Transport == TransportComlink {
				if disp := m.getFederationDispatcher(); disp != nil {
					cCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
					_ = disp.CloseRemoteMember(cCtx, sid, t.member)
					cancel()
				}
			} else if m.ls != nil && t.convID != "" {
				cCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				_ = m.ls.CancelCascadeInvocation(cCtx, t.convID, true)
				cancel()
			}
			outcomes[idx] = killOutcome{target: t, wtStatus: wtSt, archived: archived}
		}(i, tgt)
	}
	wg.Wait()

	now := time.Now().UTC()
	res := &KillMembersBatchResult{
		Killed: make([]*KillMemberResult, 0, len(targets)),
		Errors: preErrs,
	}
	var terminatedNames []string
	var detachedNames []string
	var removedConvs []string

	ls.mu.Lock()
	for _, oc := range outcomes {
		if oc.err != nil {
			res.Errors = append(res.Errors, oc.err.Error())
			continue
		}
		mem := ls.state.Members[oc.target.name]
		if mem != nil {
			setMemberStateLocked(ls.state, mem, MemberStateKilled, now)
			mem.WaitingExplicit = false
			mem.PendingWakeSeq = 0
			mem.LastActiveAt = now
			res.Killed = append(res.Killed, &KillMemberResult{
				Member:             cloneMember(mem),
				WorktreeStatus:     oc.wtStatus,
				ArchivedTranscript: oc.archived,
			})
			if oc.shared {
				detachedNames = append(detachedNames, oc.target.name)
			} else {
				terminatedNames = append(terminatedNames, oc.target.name)
			}
			if oc.target.convID != "" {
				removedConvs = append(removedConvs, oc.target.convID)
			}
		}
	}
	allAffected := append(append([]string(nil), terminatedNames...), detachedNames...)
	if len(terminatedNames) == 1 && len(detachedNames) == 0 {
		ls.state.UpdatedAt = now
		_, _ = ls.appendBoardLocked(BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "member_killed",
			Author:   caller,
			Mentions: terminatedNames,
			Text:     fmt.Sprintf("Killed @%s", terminatedNames[0]),
		})
		_ = ls.persistStateLocked()
	} else if len(terminatedNames) == 0 && len(detachedNames) == 1 {
		ls.state.UpdatedAt = now
		_, _ = ls.appendBoardLocked(BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "member_detached",
			Author:   caller,
			Mentions: detachedNames,
			Text:     fmt.Sprintf("Detached shared member @%s (active session preserved)", detachedNames[0]),
			Meta:     map[string]string{"detached": detachedNames[0]},
		})
		_ = ls.persistStateLocked()
	} else if len(terminatedNames) == 0 && len(detachedNames) > 1 {
		ls.state.UpdatedAt = now
		_, _ = ls.appendBoardLocked(BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "members_batch_detached",
			Author:   caller,
			Mentions: detachedNames,
			Text:     fmt.Sprintf("Batch detached %d shared members (active sessions preserved): @%s", len(detachedNames), strings.Join(detachedNames, ", @")),
			Meta:     map[string]string{"count": fmt.Sprintf("%d", len(detachedNames)), "detached": strings.Join(detachedNames, ",")},
		})
		_ = ls.persistStateLocked()
	} else if len(allAffected) > 1 {
		ls.state.UpdatedAt = now
		killedNoun := "members"
		if len(terminatedNames) == 1 {
			killedNoun = "member"
		}
		text := fmt.Sprintf("Batch killed %d %s: @%s", len(terminatedNames), killedNoun, strings.Join(terminatedNames, ", @"))
		meta := map[string]string{"count": fmt.Sprintf("%d", len(allAffected)), "killed_count": fmt.Sprintf("%d", len(terminatedNames))}
		if len(detachedNames) > 0 {
			detachedNoun := "shared members"
			if len(detachedNames) == 1 {
				detachedNoun = "shared member"
			}
			text = fmt.Sprintf("Batch killed %d %s (@%s); detached %d %s (@%s, active sessions preserved)",
				len(terminatedNames), killedNoun, strings.Join(terminatedNames, ", @"),
				len(detachedNames), detachedNoun, strings.Join(detachedNames, ", @"))
			meta["detached_count"] = fmt.Sprintf("%d", len(detachedNames))
			meta["detached"] = strings.Join(detachedNames, ",")
		}
		_, _ = ls.appendBoardLocked(BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "members_batch_killed",
			Author:   caller,
			Mentions: allAffected,
			Text:     text,
			Meta:     meta,
		})
		_ = ls.persistStateLocked()
	}
	ls.mu.Unlock()

	if len(removedConvs) > 0 {
		m.removeSwarmFromByConv(sid, removedConvs)
	}
	if tracker != nil {
		for _, oc := range outcomes {
			if oc.err != nil {
				continue
			}
			tracker.DetachMember(sid, oc.target.convID)
			if oc.shared {
				if poolSwarmID != "" && oc.target.inFlightReviews > 0 {
					tracker.AdjustPoolVerifierInFlight(poolSwarmID, oc.target.name, -oc.target.inFlightReviews)
				}
			} else if oc.target.role == RoleVerifier {
				tracker.MarkPoolVerifierKilled(sid, oc.target.name)
			}
		}
	}
	if len(allAffected) > 0 {
		m.syncActiveConvsIndex()
	}
	return res, nil
}

// FinishSwarm marks a swarm completed or cancelled and clears it from active_convs.json.
// Preserved with its original 3-argument signature for full backward compatibility.
func (m *Manager) FinishSwarm(swarmID, callerConvID, status string) (*SwarmSnapshot, error) {
	return m.FinishSwarmWithOptions(context.Background(), swarmID, callerConvID, status, false)
}

// FinishSwarmWithOptions marks a swarm completed or cancelled, optionally killing all
// owned non-coordinator members (detaching inherited/shared verifiers safely), cascading
// to active child swarms bottom-up, and closing terminal child DBs cleanly once inFlight==0.
// Authorized for @coordinator or any ancestor @coordinator.
func (m *Manager) FinishSwarmWithOptions(ctx context.Context, swarmID, callerConvID, status string, killMembers bool) (*SwarmSnapshot, error) {
	return m.finishSwarmCascade(ctx, swarmID, callerConvID, status, killMembers, true)
}

// CreateTaskRequest appends a task to the swarm's GoalPlan (immediately if deps are
// finalized, or automatically upon upstream finalization for upfront multi-stage graphs).
type CreateTaskRequest struct {
	SwarmID            string            `json:"swarm_id"`
	CallerConvID       string            `json:"caller_conv_id"`
	Name               string            `json:"name"`
	Purpose            string            `json:"purpose"`
	AcceptanceCriteria string            `json:"acceptance_criteria,omitempty"`
	Scope              string            `json:"scope,omitempty"`
	CostTier           string            `json:"cost_tier,omitempty"` // trivial | standard | complex | critical
	OwnedPaths         []string          `json:"owned_paths,omitempty"`
	ReadPaths          []string          `json:"read_paths,omitempty"`
	ReadOnly           bool              `json:"read_only,omitempty"`
	Outputs            []string          `json:"outputs,omitempty"`
	FailureOutputs     []string          `json:"failure_outputs,omitempty"`
	DependsOn          []PendingTaskDep  `json:"depends_on,omitempty"`
	ContextRefs        []ContextRef      `json:"context_refs,omitempty"`
	GateDependencies   []TaskGateDepSpec `json:"gate_dependencies,omitempty"`
	Witnesses          []string          `json:"witnesses,omitempty"`
	DissentPolicy      string            `json:"dissent_policy,omitempty"` // block | block_fast (default when >=2 witnesses) | record
}

// CreateTask declares a task and anchors it into Nexum GoalStore once upstream pins exist.
func (m *Manager) CreateTask(req CreateTaskRequest) (*TaskRecord, error) {
	recs, err := m.CreateTasksBatch(req.SwarmID, req.CallerConvID, []CreateTaskRequest{req})
	if err != nil {
		return nil, err
	}
	return recs[0], nil
}

// CreateTasksBatch declares one or more tasks atomically using 2-pass dependency validation
// + DFS cycle detection and chunk-safe rollback preserving already-committed GoalStore chunks.
func (m *Manager) CreateTasksBatch(swarmID, callerConvID string, reqs []CreateTaskRequest) ([]*TaskRecord, error) {
	if len(reqs) == 0 {
		return nil, errors.New("at least one task is required")
	}
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}

	ls.mu.Lock()
	unlocked := false
	defer func() {
		if !unlocked {
			ls.mu.Unlock()
		}
	}()
	if ls.state.Members[caller].Role != RoleCoordinator && ls.state.Members[caller].Role != RolePlanner {
		return nil, fmt.Errorf("only coordinator or planner may create tasks (caller=@%s)", caller)
	}

	// Pass 1: validate names, purposes, path sanitization/envelope, dissent_policy, gate_dependencies, and uniqueness.
	var pathEnvelope []string
	if ls.state.Lineage != nil {
		pathEnvelope = ls.state.Lineage.PathEnvelope
	}
	type preparedTask struct {
		req                   CreateTaskRequest
		name                  string
		ownedPaths            []string
		readPaths             []string
		outputs               []string
		failOutputs           []string
		dissentPolicy         string
		dissentPolicyExplicit bool
		witnesses             []string
		contextRefs           []ContextRef
	}
	prepared := make([]preparedTask, 0, len(reqs))
	batchNames := make(map[string]bool, len(reqs))
	for _, req := range reqs {
		name := sanitizeName(req.Name)
		if name == "" {
			return nil, errors.New("task name is required")
		}
		if strings.TrimSpace(req.Purpose) == "" {
			return nil, fmt.Errorf("task %q purpose is required", name)
		}
		if _, dup := ls.state.Tasks[name]; dup || batchNames[name] {
			return nil, fmt.Errorf("task %q already exists", name)
		}
		cleanOwned, cleanRead, pathErr := ValidateTaskPathsAgainstEnvelope(
			name, req.OwnedPaths, req.ReadPaths, req.ReadOnly, ls.depth, pathEnvelope, "", false,
		)
		if pathErr != nil {
			return nil, pathErr
		}
		dissentPolicy := strings.ToLower(strings.TrimSpace(req.DissentPolicy))
		explicitPolicy := dissentPolicy != ""
		if !explicitPolicy {
			dissentPolicy = "block"
		}
		if dissentPolicy != "block" && dissentPolicy != "block_fast" && dissentPolicy != "record" {
			return nil, fmt.Errorf("invalid dissent_policy %q on task %q (want block, block_fast, or record)", req.DissentPolicy, name)
		}
		for _, gd := range req.GateDependencies {
			if _, ok := ls.state.Accords[sanitizeName(gd.GateID)]; !ok {
				return nil, fmt.Errorf("task %q gate_dependencies references unknown accord gate %q", name, gd.GateID)
			}
		}
		outputs := req.Outputs
		if len(outputs) == 0 {
			outputs = []string{"output"}
		}
		failOutputs := req.FailureOutputs
		if len(failOutputs) == 0 {
			failOutputs = []string{"partial"}
		}
		var witnesses []string
		for _, w := range req.Witnesses {
			wn := normalizeMemberName(w)
			if wn == RoleCoordinator && ls.depth > 0 {
				return nil, fmt.Errorf("nexum independence violation: @coordinator cannot be assigned as witness on nested child swarm task %q (depth=%d)", name, ls.depth)
			}
			if wn != "" && !slices.Contains(witnesses, wn) {
				witnesses = append(witnesses, wn)
			}
		}
		if !explicitPolicy && (len(witnesses) >= 2 || (len(witnesses) == 0 && ls.state.DefaultWitnessCount >= 2)) {
			dissentPolicy = "block_fast"
		}
		batchNames[name] = true
		prepared = append(prepared, preparedTask{
			req:                   req,
			name:                  name,
			ownedPaths:            cleanOwned,
			readPaths:             cleanRead,
			outputs:               outputs,
			failOutputs:           failOutputs,
			dissentPolicy:         dissentPolicy,
			dissentPolicyExplicit: explicitPolicy,
			witnesses:             witnesses,
			contextRefs:           normalizeContextRefs(req.ContextRefs),
		})
	}

	// Pass 2: validate depends_on against both existing tasks and all batch tasks (order-independent!).
	preparedByName := make(map[string]preparedTask, len(prepared))
	for _, pt := range prepared {
		preparedByName[pt.name] = pt
	}
	depGraph := make(map[string][]string, len(ls.state.Tasks)+len(prepared))
	for existingName, existingTask := range ls.state.Tasks {
		for _, d := range existingTask.PendingDeps {
			depGraph[existingName] = append(depGraph[existingName], d.TaskName)
		}
	}
	normDepsList := make([][]PendingTaskDep, len(prepared))
	for idx, pt := range prepared {
		normDeps := make([]PendingTaskDep, 0, len(pt.req.DependsOn))
		for i, d := range pt.req.DependsOn {
			upName := sanitizeName(d.TaskName)
			existingUp, inExisting := ls.state.Tasks[upName]
			batchUp, inBatch := preparedByName[upName]
			if !inExisting && !inBatch {
				return nil, fmt.Errorf("task %q depends_on references unknown task %q", pt.name, d.TaskName)
			}
			if upName == pt.name {
				return nil, fmt.Errorf("task %q cannot depend on itself (dependency cycle)", pt.name)
			}
			inputName := sanitizeName(nonEmpty(d.Input, upName))
			if inputName == "" {
				inputName = fmt.Sprintf("in_%d", i+1)
			}
			outc := d.Outcome
			if outc == "" {
				outc = nex.TaskAccepted
			}
			slot := sanitizeName(d.Slot)
			if slot == "" {
				var upOuts, upFails []string
				if inExisting && existingUp != nil {
					upOuts, upFails = existingUp.Outputs, existingUp.FailureOutputs
				} else if inBatch {
					upOuts, upFails = batchUp.outputs, batchUp.failOutputs
				}
				if outc == nex.TaskAccepted {
					if len(upOuts) > 0 {
						slot = upOuts[0]
					} else {
						slot = "output"
					}
				} else {
					if len(upFails) > 0 {
						slot = upFails[0]
					} else {
						slot = "partial"
					}
				}
			}
			normDeps = append(normDeps, PendingTaskDep{
				Input:    inputName,
				TaskName: upName,
				Outcome:  outc,
				Slot:     slot,
			})
			depGraph[pt.name] = append(depGraph[pt.name], upName)
		}
		normDepsList[idx] = normDeps
	}

	// Pass 3: DFS cycle detection across combined dependency graph before mutating state or GoalStore.
	color := make(map[string]uint8, len(depGraph)) // 0=unvisited, 1=visiting, 2=visited
	var dfs func(node string) error
	dfs = func(node string) error {
		color[node] = 1
		for _, dep := range depGraph[node] {
			if color[dep] == 1 {
				return fmt.Errorf("dependency cycle detected involving task %q -> %q", node, dep)
			}
			if color[dep] == 0 {
				if err := dfs(dep); err != nil {
					return err
				}
			}
		}
		color[node] = 2
		return nil
	}
	for _, pt := range prepared {
		if color[pt.name] == 0 {
			if err := dfs(pt.name); err != nil {
				return nil, err
			}
		}
	}

	now := time.Now().UTC()
	staged := make([]*TaskRecord, 0, len(prepared))
	origOrderLen := len(ls.state.TaskOrder)
	for i, pt := range prepared {
		rec := &TaskRecord{
			Name:                  pt.name,
			Purpose:               pt.req.Purpose,
			AcceptanceCriteria:    nonEmpty(pt.req.AcceptanceCriteria, "Satisfy task purpose with verifiable primary-source evidence"),
			Scope:                 nonEmpty(pt.req.Scope, "swarm/"+pt.name),
			CostTier:              NormalizeCostTier(pt.req.CostTier),
			OwnedPaths:            slices.Clone(pt.ownedPaths),
			ReadPaths:             slices.Clone(pt.readPaths),
			ReadOnly:              pt.req.ReadOnly,
			Outputs:               slices.Clone(pt.outputs),
			FailureOutputs:        slices.Clone(pt.failOutputs),
			PendingDeps:           normDepsList[i],
			ContextRefs:           slices.Clone(pt.contextRefs),
			GateDeps:              slices.Clone(pt.req.GateDependencies),
			RequiredWitnesses:     pt.witnesses,
			DissentPolicy:         pt.dissentPolicy,
			DissentPolicyExplicit: pt.dissentPolicyExplicit,
			Artifacts:             make(map[string]nex.ArtifactRef),
			CreatedAt:             now,
			UpdatedAt:             now,
		}
		initTaskPhaseLocked(rec, TaskStatusWaitingDeps, now)
		ls.state.Tasks[pt.name] = rec
		ls.state.TaskOrder = append(ls.state.TaskOrder, pt.name)
		staged = append(staged, rec)
	}

	// Anchor all ready tasks into Nexum GoalStore in chunked PlanRevisions (<= 256 tasks/rev).
	registered, regErr := ls.tryRegisterTasksInPlanLocked(staged)
	if regErr != nil {
		// Chunk-safe rollback: preserve any tasks ALREADY anchored into GoalStore so persisted state
		// stays 100% consistent with GoalStore, and only roll back uncommitted tasks!
		committedSet := make(map[string]bool, len(registered))
		for _, r := range registered {
			committedSet[r.Name] = true
		}
		newOrder := append([]string(nil), ls.state.TaskOrder[:origOrderLen]...)
		for _, rec := range staged {
			if committedSet[rec.Name] {
				newOrder = append(newOrder, rec.Name)
				ls.dirtySet.MarkTask(rec.Name)
			} else {
				delete(ls.state.Tasks, rec.Name)
			}
		}
		ls.state.TaskOrder = newOrder
		if len(registered) > 0 {
			ls.state.UpdatedAt = now
			ls.dirtySet.MarkMeta()
			_ = ls.flushDirtyLocked()
		}
		return nil, regErr
	}

	if len(staged) == 1 {
		rec := staged[0]
		_, _ = ls.appendBoardLocked(BoardEntry{
			Kind:     BoardKindCommitment,
			Action:   "task_created",
			Author:   caller,
			TaskName: rec.Name,
			Text:     fmt.Sprintf("Task %q declared (%s): %s", rec.Name, rec.Status, truncateText(rec.Purpose, 180)),
			Head:     ls.state.NexumPlanHead,
			Meta:     map[string]string{"task_id": rec.TaskID, "dissent_policy": rec.DissentPolicy},
		})
	} else {
		readyCount := 0
		waitingCount := 0
		gateWaitingCount := 0
		for _, r := range staged {
			switch r.Status {
			case TaskStatusUnclaimed:
				readyCount++
			case TaskStatusWaitingGate, TaskStatusBlocked:
				gateWaitingCount++
			default:
				waitingCount++
			}
		}
		_, _ = ls.appendBoardLocked(BoardEntry{
			Kind:   BoardKindCommitment,
			Action: "tasks_batch_created",
			Author: caller,
			Text: fmt.Sprintf("Batch declared %d Nexum tasks (%d anchored in plan, %d ready, %d waiting_gate, %d waiting_deps): %s .. %s",
				len(staged), len(registered), readyCount, gateWaitingCount, waitingCount, staged[0].Name, staged[len(staged)-1].Name),
			Head: ls.state.NexumPlanHead,
			Meta: map[string]string{
				"count":        fmt.Sprintf("%d", len(staged)),
				"registered":   fmt.Sprintf("%d", len(registered)),
				"ready":        fmt.Sprintf("%d", readyCount),
				"waiting_gate": fmt.Sprintf("%d", gateWaitingCount),
				"waiting":      fmt.Sprintf("%d", waitingCount),
			},
		})
	}
	ls.state.UpdatedAt = now
	ls.dirtySet.MarkMeta()
	for _, rec := range staged {
		ls.dirtySet.MarkTask(rec.Name)
	}
	_ = ls.flushDirtyLocked()

	out := make([]*TaskRecord, len(staged))
	for i, rec := range staged {
		out[i] = cloneTask(rec)
	}
	ls.mu.Unlock()
	unlocked = true
	m.syncActiveConvsIndex()
	return out, nil
}

const maxNexumPlanRevisionTasks = 256

// evaluateGateDepsLocked inspects a task's GateDeps against current AccordRecords.
func (ls *liveSwarm) evaluateGateDepsLocked(rec *TaskRecord) (ready bool, mismatch bool) {
	if rec == nil || len(rec.GateDeps) == 0 {
		return true, false
	}
	for _, gd := range rec.GateDeps {
		gid := sanitizeName(gd.GateID)
		ac, exists := ls.state.Accords[gid]
		if !exists || ac == nil || ac.Phase == nex.AccordPhaseOpen {
			return false, false
		}
		reqPhase := gd.RequiredPhase
		if reqPhase == "" {
			reqPhase = nex.AccordPhaseDecided
		}
		if ac.Phase != reqPhase {
			return false, true
		}
		if reqPhase == nex.AccordPhaseDecided {
			wantOpt := sanitizeName(gd.OptionID)
			if wantOpt != "" {
				if ac.Outcome == nil || ac.Outcome.WinningOptionID != wantOpt {
					return false, true
				}
			}
		}
	}
	return true, false
}

// taskDepsAndGatesReadyLocked verifies that a registered task's dependencies and Accord gates are satisfied.
func (ls *liveSwarm) taskDepsAndGatesReadyLocked(rec *TaskRecord) bool {
	if rec == nil || !rec.PlanRegistered {
		return false
	}
	for _, dep := range rec.PendingDeps {
		up, ok := ls.state.Tasks[dep.TaskName]
		if !ok || up == nil || up.Result == nil || up.Outcome != dep.Outcome {
			return false
		}
	}
	gReady, gMismatch := ls.evaluateGateDepsLocked(rec)
	return gReady && !gMismatch
}

// tryRegisterTaskInPlanLocked anchors a single task into Nexum GoalStore once its upstream pins exist.
func (ls *liveSwarm) tryRegisterTaskInPlanLocked(rec *TaskRecord) error {
	_, err := ls.tryRegisterTasksInPlanLocked([]*TaskRecord{rec})
	return err
}

// resolvePinnedDepsLocked builds concrete TaskDependency pins for rec from finalized
// upstream tasks in ls.state.Tasks. Returns (pinned, true, nil) when every PendingDep
// is finalized with matching outcome and artifact slot, (nil, false, nil) while waiting
// on unfinalized upstreams, or an error if an accepted upstream is missing its slot.
func (ls *liveSwarm) resolvePinnedDepsLocked(rec *TaskRecord) ([]nex.TaskDependency, bool, error) {
	if rec == nil || len(rec.PendingDeps) == 0 {
		return nil, true, nil
	}
	pinned := make([]nex.TaskDependency, 0, len(rec.PendingDeps))
	for i := range rec.PendingDeps {
		dep := rec.PendingDeps[i]
		up, ok := ls.state.Tasks[dep.TaskName]
		if !ok || up == nil || up.Result == nil || up.Outcome != dep.Outcome {
			return nil, false, nil
		}
		var digest string
		slot := dep.Slot
		for _, art := range up.Result.Artifacts {
			if art.Slot == slot {
				digest = art.Digest
				break
			}
		}
		if digest == "" && len(up.Result.Artifacts) > 0 {
			slot = up.Result.Artifacts[0].Slot
			digest = up.Result.Artifacts[0].Digest
		}
		if digest == "" {
			return nil, false, fmt.Errorf("upstream task %q has no finalized artifact for slot %q (needed by %q)", dep.TaskName, dep.Slot, rec.Name)
		}
		pinned = append(pinned, nex.TaskDependency{
			Input:      dep.Input,
			TaskID:     up.TaskID,
			ProtocolID: up.ProtocolID,
			Head:       up.Result.Head,
			Slot:       slot,
			Digest:     digest,
			Outcome:    up.Outcome,
		})
	}
	return pinned, true, nil
}

// tryRegisterTasksInPlanLocked anchors unregistered tasks into Nexum GoalStore in
// topological order and <=256-task PlanRevisions. Tasks whose upstreams are already
// finalized pin concrete TaskDependencies directly; tasks with unfinalized upstreams
// anchor upfront with Nexum PlannedDependencies (binding exact upstream TaskIDs so
// the full multi-layer DAG lands in one PlanRevision and resolves pins at Claim time).
func (ls *liveSwarm) tryRegisterTasksInPlanLocked(recs []*TaskRecord) ([]*TaskRecord, error) {
	type readyItem struct {
		rec     *TaskRecord
		spec    nex.TaskSpec
		pinned  []nex.TaskDependency
		planned bool
	}

	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return nil, fmt.Errorf("missing coordinator identity: %w", err)
	}

	// Sort unregistered candidates topologically so every upstream task gets its
	// deterministic TaskSpec.ID() before any downstream task references it via PlannedDependencies.
	unregByName := make(map[string]*TaskRecord, len(recs))
	var unregOrder []*TaskRecord
	for _, r := range recs {
		if r != nil && !r.PlanRegistered {
			if _, seen := unregByName[r.Name]; !seen {
				unregByName[r.Name] = r
				unregOrder = append(unregOrder, r)
			}
		}
	}
	visited := make(map[string]bool, len(unregOrder))
	topo := make([]*TaskRecord, 0, len(unregOrder))
	var visit func(r *TaskRecord)
	visit = func(r *TaskRecord) {
		if r == nil || visited[r.Name] {
			return
		}
		visited[r.Name] = true
		for _, dep := range r.PendingDeps {
			if up, ok := unregByName[dep.TaskName]; ok {
				visit(up)
			}
		}
		topo = append(topo, r)
	}
	for _, r := range unregOrder {
		visit(r)
	}

	// Track TaskIDs assigned earlier in this same topological pass (before GoalStore.Apply).
	assignedTaskID := make(map[string]string, len(topo))
	var ready []readyItem
	var perTaskErrs []error
	for _, rec := range topo {
		pinned, allFinalized, pinErr := ls.resolvePinnedDepsLocked(rec)
		if pinErr != nil {
			perTaskErrs = append(perTaskErrs, pinErr)
			continue
		}

		var planned []nex.PlannedDependency
		if !allFinalized {
			canPlan := true
			planned = make([]nex.PlannedDependency, 0, len(rec.PendingDeps))
			for _, dep := range rec.PendingDeps {
				upID := assignedTaskID[dep.TaskName]
				if upID == "" {
					if up, exists := ls.state.Tasks[dep.TaskName]; exists && up != nil && up.PlanRegistered && up.TaskID != "" {
						upID = up.TaskID
					}
				}
				if upID == "" {
					canPlan = false
					break
				}
				planned = append(planned, nex.PlannedDependency{
					Input:   dep.Input,
					TaskID:  upID,
					Slot:    dep.Slot,
					Outcome: dep.Outcome,
				})
			}
			if !canPlan {
				setTaskStatusLocked(rec, TaskStatusWaitingDeps, time.Now().UTC())
				continue
			}
			pinned = nil
		}

		var gateDeps []nex.TaskGateDependency
		for _, gd := range rec.GateDeps {
			reqPhase := gd.RequiredPhase
			if reqPhase == "" {
				reqPhase = nex.AccordPhaseDecided
			}
			gateDeps = append(gateDeps, nex.TaskGateDependency{
				GateID:        sanitizeName(gd.GateID),
				RequiredPhase: reqPhase,
				OptionID:      sanitizeName(gd.OptionID),
			})
		}

		taskSpec := nex.TaskSpec{
			GoalID:              ls.state.NexumGoalID,
			Nonce:               sanitizeName("task-" + rec.Name),
			Purpose:             truncateText(rec.Purpose, 240),
			Scope:               rec.Scope,
			Authority:           coordPub,
			SpecificationHash:   nex.Hash(rec.Purpose),
			AcceptanceHash:      nex.Hash(rec.AcceptanceCriteria),
			FailurePolicyHash:   nex.Hash("Preserve partial evidence and close honestly as incomplete or rejected"),
			Outputs:             rec.Outputs,
			FailureOutputs:      rec.FailureOutputs,
			Dependencies:        pinned,
			PlannedDependencies: planned,
			GateDependencies:    gateDeps,
		}
		assignedTaskID[rec.Name] = taskSpec.ID()
		ready = append(ready, readyItem{rec: rec, spec: taskSpec, pinned: pinned, planned: len(planned) > 0})
	}
	if len(ready) == 0 {
		if len(perTaskErrs) > 0 {
			return nil, errors.Join(perTaskErrs...)
		}
		return nil, nil
	}

	stores, _, releaseStores, sErr := ls.mgr.acquireSwarmStores(ls)
	if sErr != nil {
		return nil, fmt.Errorf("acquire swarm stores for plan registration: %w", sErr)
	}
	defer releaseStores()

	var registered []*TaskRecord
	for start := 0; start < len(ready); start += maxNexumPlanRevisionTasks {
		end := start + maxNexumPlanRevisionTasks
		if end > len(ready) {
			end = len(ready)
		}
		chunk := ready[start:end]
		specs := make([]nex.TaskSpec, len(chunk))
		for i, item := range chunk {
			specs[i] = item.spec
		}
		reqID := sanitizeName("add-task-" + chunk[0].rec.Name)
		if len(chunk) > 1 {
			reqID = sanitizeName(fmt.Sprintf("add-tasks-%s-n%d-%d", chunk[0].rec.Name, len(chunk), ls.state.BoardSeq+1))
		}
		rev := nex.PlanRevision{
			GoalID:    ls.state.NexumGoalID,
			Head:      ls.state.NexumPlanHead,
			Planner:   coordPub.ID(),
			RequestID: reqID,
			Tasks:     specs,
		}
		newHead, err := stores.Goals.Apply(rev, nex.Sign(coordID, nex.PlanSignatureDomain, rev))
		if err != nil {
			perTaskErrs = append(perTaskErrs, fmt.Errorf("nexum GoalStore.Apply(batch %d tasks starting %q): %w", len(chunk), chunk[0].rec.Name, err))
			return registered, errors.Join(perTaskErrs...)
		}
		ls.state.NexumPlanHead = newHead
		regNow := time.Now().UTC()
		for _, item := range chunk {
			item.rec.PinnedDeps = item.pinned
			item.rec.TaskID = item.spec.ID()
			item.rec.PlanRegistered = true
			if item.planned {
				setTaskStatusLocked(item.rec, TaskStatusWaitingDeps, regNow)
			} else if len(item.rec.GateDeps) == 0 {
				setTaskStatusLocked(item.rec, TaskStatusUnclaimed, regNow)
			} else {
				gReady, gMismatch := ls.evaluateGateDepsLocked(item.rec)
				switch {
				case gReady:
					setTaskStatusLocked(item.rec, TaskStatusUnclaimed, regNow)
				case gMismatch:
					setTaskStatusLocked(item.rec, TaskStatusBlocked, regNow)
				default:
					setTaskStatusLocked(item.rec, TaskStatusWaitingGate, regNow)
				}
			}
			registered = append(registered, item.rec)
		}
	}
	if len(perTaskErrs) > 0 {
		return registered, errors.Join(perTaskErrs...)
	}
	return registered, nil
}

// ClaimTaskRequest claims a generation-fenced TaskLease and commits a ProtocolVersionV2 attempt.
type ClaimTaskRequest struct {
	SwarmID         string   `json:"swarm_id"`
	CallerConvID    string   `json:"caller_conv_id"`
	TaskName        string   `json:"task_name"`
	Assignee        string   `json:"assignee,omitempty"`
	Witness         string   `json:"witness,omitempty"`
	Witnesses       []string `json:"witnesses,omitempty"`
	WitnessStrategy string   `json:"witness_strategy,omitempty"` // least_loaded (default) | cross_family | round_robin | all_verifiers
	WitnessCount    int      `json:"witness_count,omitempty"`    // desired verifier count (default 2 for cross_family, 1 otherwise)
	SuppressWake    bool     `json:"suppress_wake,omitempty"`
	NextReady       bool     `json:"next_ready,omitempty"`
	TaskPrefix      string   `json:"task_prefix,omitempty"`
}

// ClaimTaskResult wraps ClaimTask/ClaimNextReady with explicit queue-empty telemetry.
type ClaimTaskResult struct {
	Task           *TaskRecord `json:"task,omitempty"`
	Claimed        bool        `json:"claimed"`
	QueueEmpty     bool        `json:"queue_empty,omitempty"`
	RemainingReady int         `json:"remaining_ready,omitempty"`
}

// ClaimBatchResult summarizes a batched ClaimTasksBatch call.
type ClaimBatchResult struct {
	Claimed []*TaskRecord `json:"claimed"`
	Errors  []string      `json:"errors,omitempty"`
}

// selectWitnessesLocked resolves required witnesses without letting singular req.Witness
// clobber a multi-witness rec.RequiredWitnesses.
// Precedence: explicit req.Witnesses (+ union req.Witness) -> preserve rec.RequiredWitnesses (+ union req.Witness)
// -> singular req.Witness -> single least-loaded (default) / round_robin / all_verifiers live verifier -> @coordinator.
func (ls *liveSwarm) selectWitnessesLocked(rec *TaskRecord, assignee string, req ClaimTaskRequest) []string {
	var witnessNames []string
	var explicitPlural []string
	for _, w := range req.Witnesses {
		if wn := normalizeMemberName(w); wn != "" && !slices.Contains(explicitPlural, wn) {
			explicitPlural = append(explicitPlural, wn)
		}
	}
	singular := normalizeMemberName(req.Witness)

	switch {
	case len(explicitPlural) > 0:
		witnessNames = explicitPlural
		if singular != "" && !slices.Contains(witnessNames, singular) {
			witnessNames = append(witnessNames, singular)
		}
	case len(rec.RequiredWitnesses) > 0:
		witnessNames = slices.Clone(rec.RequiredWitnesses)
		if singular != "" && !slices.Contains(witnessNames, singular) {
			witnessNames = append(witnessNames, singular)
		}
	case singular != "":
		witnessNames = []string{singular}
	default:
		assigneeMem := ls.state.Members[assignee]
		var verifiers []string
		for _, mem := range ls.state.Members {
			if mem.Role == RoleVerifier && mem.State != MemberStateKilled && mem.Name != assignee {
				if !ls.isCrossTreeWitnessDisjointLocked(mem.Name, mem.PublicID, mem.ConversationID, assigneeMem) {
					continue
				}
				verifiers = append(verifiers, mem.Name)
			}
		}
		sort.Strings(verifiers)
		if len(verifiers) == 0 {
			if poolPicked := ls.attachLazyPoolVerifiersLocked(assignee, assigneeMem, req); len(poolPicked) > 0 {
				witnessNames = poolPicked
			} else if ls.depth == 0 {
				witnessNames = []string{RoleCoordinator}
			}
		} else {
			strategy := strings.ToLower(strings.TrimSpace(req.WitnessStrategy))
			if strategy == "" {
				strategy = strings.ToLower(strings.TrimSpace(ls.state.DefaultWitnessStrategy))
			}
			wantCount := req.WitnessCount
			if wantCount <= 0 {
				wantCount = ls.state.DefaultWitnessCount
			}
			if wantCount <= 0 {
				if strategy == "cross_family" {
					wantCount = 2
				} else {
					wantCount = 1
				}
			}
			if wantCount > len(verifiers) {
				wantCount = len(verifiers)
			}

			computeLoads := func() map[string]int {
				loads := make(map[string]int, len(verifiers))
				for _, t := range ls.state.Tasks {
					if t == nil {
						continue
					}
					for _, rw := range t.RequiredWitnesses {
						if !slices.Contains(verifiers, rw) {
							continue
						}
						switch t.Status {
						case TaskStatusActive, TaskStatusReported:
							loads[rw]++
						case TaskStatusReviewed:
							if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == rw }) {
								loads[rw]++
							}
						}
					}
				}
				// Include in-flight provisional witness assignments so concurrent claims
				// releasing ls.mu for Nexum I/O remain strictly load-balanced.
				for tn, prov := range ls.provisionalWitnesses {
					if t := ls.state.Tasks[tn]; t != nil && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) {
						continue
					}
					for _, rw := range prov {
						if slices.Contains(verifiers, rw) {
							loads[rw]++
						}
					}
				}
				return loads
			}
			scoreLocalVerifier := func(name string, loads map[string]int) float64 {
				mem := ls.state.Members[name]
				fam := "other"
				revDone := 0
				if mem != nil {
					fam = nonEmpty(mem.ModelFamily, inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested))
					if mem.ReviewsCompleted >= 2 {
						revDone = mem.ReviewsCompleted
					}
				}
				if ls.mgr != nil && ls.mgr.latencyTracker != nil {
					return ls.mgr.latencyTracker.Score(fam, loads[name], revDone)
				}
				return float64(loads[name]+1) * 1000.0 * (1.0 + 0.05*float64(revDone))
			}

			switch strategy {
			case "all_verifiers":
				witnessNames = verifiers
			case "round_robin":
				start := int(ls.witnessRR % uint64(len(verifiers)))
				ls.witnessRR += uint64(wantCount)
				for i := 0; i < wantCount; i++ {
					witnessNames = append(witnessNames, verifiers[(start+i)%len(verifiers)])
				}
			case "cross_family":
				loads := computeLoads()
				byFamily := make(map[string][]string)
				for _, v := range verifiers {
					mem := ls.state.Members[v]
					fam := ""
					if mem != nil {
						fam = mem.ModelFamily
						if fam == "" {
							fam = inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
						}
					}
					if fam == "" {
						fam = "other"
					}
					byFamily[fam] = append(byFamily[fam], v)
				}
				rrOffset := ls.witnessRR
				ls.witnessRR++
				sortWithRR := func(list []string) {
					n := len(list)
					if n <= 1 {
						return
					}
					pos := make(map[string]int, n)
					shift := int(rrOffset % uint64(n))
					for i, v := range list {
						pos[v] = (i - shift + n) % n
					}
					sort.Slice(list, func(i, j int) bool {
						si, sj := scoreLocalVerifier(list[i], loads), scoreLocalVerifier(list[j], loads)
						if si != sj {
							return si < sj
						}
						return pos[list[i]] < pos[list[j]]
					})
				}
				for fam := range byFamily {
					list := byFamily[fam]
					sortWithRR(list)
					byFamily[fam] = list
				}

				anthExhausted := ls.mgr != nil && ls.mgr.bucketCtrl != nil && ls.mgr.bucketCtrl.IsFamilyExhausted("anthropic")
				hasHealthyNonFallbackAnth := false
				for _, v := range byFamily["anthropic"] {
					if vm := ls.state.Members[v]; vm != nil && !vm.FallbackFrom3P {
						hasHealthyNonFallbackAnth = true
						break
					}
				}
				allAnthFallback := len(byFamily["anthropic"]) == 0 && slices.ContainsFunc(verifiers, func(v string) bool {
					vm := ls.state.Members[v]
					return vm != nil && vm.FallbackFrom3P
				})

				if anthExhausted || allAnthFallback {
					if ls.state.RequireStrictCrossFamily && (anthExhausted || !hasHealthyNonFallbackAnth) {
						return nil
					}
					// Checkpoint-diverse selection across available disjoint verifiers:
					// prefer checkpoints distinct from assignee, and for >=2 witnesses prefer distinct checkpoints.
					assigneeCP := ""
					if assigneeMem != nil {
						assigneeCP = InferModelCheckpoint(assigneeMem.ModelLabel, assigneeMem.ModelEnum, assigneeMem.ModelRequested)
					}
					verCP := func(v string) string {
						if vm := ls.state.Members[v]; vm != nil {
							return InferModelCheckpoint(vm.ModelLabel, vm.ModelEnum, vm.ModelRequested)
						}
						return ""
					}
					ordered := slices.Clone(verifiers)
					n := len(ordered)
					pos := make(map[string]int, n)
					shift := int(rrOffset % uint64(n))
					for i, v := range ordered {
						pos[v] = (i - shift + n) % n
					}
					sort.Slice(ordered, func(i, j int) bool {
						cpi, cpj := verCP(ordered[i]), verCP(ordered[j])
						diffI := assigneeCP != "" && cpi != "" && cpi != "other" && cpi != assigneeCP
						diffJ := assigneeCP != "" && cpj != "" && cpj != "other" && cpj != assigneeCP
						if diffI != diffJ {
							return diffI
						}
						si, sj := scoreLocalVerifier(ordered[i], loads), scoreLocalVerifier(ordered[j], loads)
						if si != sj {
							return si < sj
						}
						return pos[ordered[i]] < pos[ordered[j]]
					})
					picked := make(map[string]bool, wantCount)
					usedCPs := make(map[string]bool, wantCount)
					// Pass 1: pick distinct checkpoints first (skipping exhausted anthropic if alternatives exist).
					for _, v := range ordered {
						if len(witnessNames) >= wantCount {
							break
						}
						if anthExhausted && slices.Contains(byFamily["anthropic"], v) {
							continue
						}
						cp := verCP(v)
						if cp != "" && cp != "other" && usedCPs[cp] {
							continue
						}
						witnessNames = append(witnessNames, v)
						picked[v] = true
						if cp != "" && cp != "other" {
							usedCPs[cp] = true
						}
					}
					// Pass 2: fill remaining slots from non-exhausted verifiers.
					for _, v := range ordered {
						if len(witnessNames) >= wantCount {
							break
						}
						if picked[v] || (anthExhausted && slices.Contains(byFamily["anthropic"], v)) {
							continue
						}
						witnessNames = append(witnessNames, v)
						picked[v] = true
					}
					// Pass 3: last resort if only anthropic verifiers exist and RequireStrictCrossFamily==false.
					for _, v := range ordered {
						if len(witnessNames) >= wantCount {
							break
						}
						if picked[v] {
							continue
						}
						witnessNames = append(witnessNames, v)
						picked[v] = true
					}
				} else {
					if ls.state.RequireStrictCrossFamily && !hasHealthyNonFallbackAnth {
						return nil
					}
					// Pass 1: guarantee cross-family representation (Anthropic + Google first, then other families).
					picked := make(map[string]bool, wantCount)
					for _, fam := range []string{"anthropic", "google", "other"} {
						if len(witnessNames) >= wantCount {
							break
						}
						if list := byFamily[fam]; len(list) > 0 {
							witnessNames = append(witnessNames, list[0])
							picked[list[0]] = true
						}
					}
					// Pass 2: fill any remaining slots up to wantCount by global lowest latency-weighted score (RR tie-break).
					if len(witnessNames) < wantCount {
						rem := make([]string, 0, len(verifiers))
						for _, v := range verifiers {
							if !picked[v] {
								rem = append(rem, v)
							}
						}
						sortWithRR(rem)
						for _, v := range rem {
							if len(witnessNames) >= wantCount {
								break
							}
							witnessNames = append(witnessNames, v)
						}
					}
				}
			default: // "least_loaded" with latency-weighted EMA + review bloat factor & RR tie-breaker
				loads := computeLoads()
				sorted := slices.Clone(verifiers)
				n := len(sorted)
				shift := 0
				if n > 0 {
					shift = int(ls.witnessRR % uint64(n))
					ls.witnessRR++
				}
				pos := make(map[string]int, n)
				for i, v := range sorted {
					pos[v] = (i - shift + n) % n
				}
				sort.Slice(sorted, func(i, j int) bool {
					si, sj := scoreLocalVerifier(sorted[i], loads), scoreLocalVerifier(sorted[j], loads)
					if si != sj {
						return si < sj
					}
					return pos[sorted[i]] < pos[sorted[j]]
				})
				witnessNames = sorted[:wantCount]
			}
		}
	}
	return witnessNames
}

func (ls *liveSwarm) acquireTaskOpLocked(taskName string, inheritedTok uint64) (uint64, bool, error) {
	if inheritedTok != 0 {
		if ls.inFlightOps[taskName] != inheritedTok {
			return 0, false, fmt.Errorf("task %q in-flight operation token mismatch", taskName)
		}
		return inheritedTok, false, nil
	}
	if ls.inFlightOps[taskName] != 0 {
		return 0, false, fmt.Errorf("task %q has another operation already in progress", taskName)
	}
	ls.nextOpSeq++
	tok := ls.nextOpSeq
	if ls.inFlightOps == nil {
		ls.inFlightOps = make(map[string]uint64)
	}
	ls.inFlightOps[taskName] = tok
	return tok, true, nil
}

func (ls *liveSwarm) releaseTaskOpLocked(taskName string, tok uint64, owned bool) {
	if owned && tok != 0 && ls.inFlightOps[taskName] == tok {
		delete(ls.inFlightOps, taskName)
	}
}

func (ls *liveSwarm) buildPathLeaseReqLocked(rec *TaskRecord, assignee string) pathLeaseRequest {
	rootID := ls.state.SwarmID
	var anc []TaskRef
	if ls.state.Lineage != nil {
		if ls.state.Lineage.RootSwarmID != "" {
			rootID = ls.state.Lineage.RootSwarmID
		}
		anc = slices.Clone(ls.state.Lineage.AncestorTasks)
	}
	return pathLeaseRequest{
		RootSwarmID:   rootID,
		SwarmID:       ls.state.SwarmID,
		AncestorTasks: anc,
		TaskName:      rec.Name,
		Assignee:      assignee,
		OwnedPaths:    rec.OwnedPaths,
		ReadPaths:     rec.ReadPaths,
	}
}

// findOwnedPathConflictLocked delegates O(P*depth) shared-filesystem path conflict detection
// to Manager's leaf-locked lineage-aware pathLeaseIndex prefix trie, preserving conflict.SwarmID.
// Isolated git worktree workers never conflict with shared-filesystem path leases.
func (ls *liveSwarm) findOwnedPathConflictLocked(candidate *TaskRecord, assigneeWorkspaceMode string) *pathConflict {
	if candidate == nil || assigneeWorkspaceMode == WorkspaceWorktree {
		return nil
	}
	if len(candidate.OwnedPaths) == 0 && len(candidate.ReadPaths) == 0 {
		return nil
	}
	if ls.mgr == nil || ls.mgr.pathIndex == nil {
		return nil
	}
	c, err := ls.mgr.pathIndex.CheckConflict(ls.state.WorkspaceURIs, ls.buildPathLeaseReqLocked(candidate, ""))
	if err != nil {
		return &pathConflict{
			SwarmID:  ls.state.SwarmID,
			TaskName: candidate.Name,
			Path:     err.Error(),
		}
	}
	return c
}

// findNextReadyTaskLocked returns the first TaskStatusUnclaimed task matching optional prefix
// whose deps, AccordGate dependencies, shared-filesystem OwnedPaths leases, and optional
// CostTier rank requirements (when assigneeRank > 0 and task.CostTier != "") are strictly satisfied.
func (ls *liveSwarm) findNextReadyTaskLocked(prefix, assigneeWorkspaceMode string, assigneeRank int) (*TaskRecord, int) {
	cleanPrefix := sanitizeName(prefix)
	var first *TaskRecord
	readyCount := 0
	for _, tn := range ls.state.TaskOrder {
		if cleanPrefix != "" && !strings.HasPrefix(tn, cleanPrefix) {
			continue
		}
		t := ls.state.Tasks[tn]
		if t == nil || !t.PlanRegistered {
			continue
		}
		if t.Status != TaskStatusUnclaimed {
			continue
		}
		if ls.inFlightOps[t.Name] != 0 {
			continue
		}
		if !ls.taskDepsAndGatesReadyLocked(t) {
			continue
		}
		if ls.findOwnedPathConflictLocked(t, assigneeWorkspaceMode) != nil {
			continue
		}
		if normTier := NormalizeCostTier(t.CostTier); normTier != "" && assigneeRank > 0 {
			if reqRank := CostTierRank(normTier); reqRank > 0 && assigneeRank < reqRank {
				continue
			}
		}
		readyCount++
		if first == nil {
			first = t
		}
	}
	return first, readyCount
}

func (ls *liveSwarm) claimTaskLocked(caller string, req ClaimTaskRequest, deferPersist bool, wakeReasonOverride string, inheritedOpTok uint64, leaseAlreadyHeld bool) (*TaskRecord, *wakeRequest, error) {
	assignee := normalizeMemberName(req.Assignee)
	if assignee == "" {
		assignee = caller
	}
	callerRec := ls.state.Members[caller]
	if callerRec == nil {
		return nil, nil, fmt.Errorf("caller @%s not found", caller)
	}
	assigneeMem, ok := ls.state.Members[assignee]
	if !ok || assigneeMem.State == MemberStateKilled {
		return nil, nil, fmt.Errorf("assignee @%s is not an active member", assignee)
	}
	assigneeWSMode := assigneeMem.WorkspaceMode
	if assigneeWSMode == "" {
		assigneeWSMode = WorkspaceInherit
	}
	assigneeTransport := assigneeMem.Transport
	assigneeConvID := assigneeMem.ConversationID
	assigneeModelEnum := assigneeMem.ModelEnum

	var rec *TaskRecord
	var taskName string

	if req.NextReady && strings.TrimSpace(req.TaskName) == "" {
		cand, _ := ls.findNextReadyTaskLocked(req.TaskPrefix, assigneeWSMode, memberCostRank(assigneeMem))
		if cand == nil {
			return nil, nil, ErrQueueEmpty
		}
		rec = cand
		taskName = cand.Name
	} else {
		taskName = sanitizeName(req.TaskName)
		rec, ok = ls.state.Tasks[taskName]
		if !ok {
			return nil, nil, fmt.Errorf("task %q not found", req.TaskName)
		}
		if !rec.PlanRegistered {
			if err := ls.tryRegisterTaskInPlanLocked(rec); err != nil {
				return nil, nil, err
			}
			if !rec.PlanRegistered {
				return nil, nil, fmt.Errorf("task %q is blocked waiting on upstream dependencies", taskName)
			}
		}
		if rec.Status == TaskStatusWaitingDeps {
			pinned, readyDeps, pinErr := ls.resolvePinnedDepsLocked(rec)
			if pinErr != nil {
				return nil, nil, pinErr
			}
			if !readyDeps {
				return nil, nil, fmt.Errorf("task %q is blocked waiting on upstream dependencies", taskName)
			}
			rec.PinnedDeps = pinned
			setTaskStatusLocked(rec, TaskStatusUnclaimed, time.Now().UTC())
		}
		if rec.Status == TaskStatusWaitingGate || rec.Status == TaskStatusBlocked {
			gReady, gMismatch := ls.evaluateGateDepsLocked(rec)
			if !gReady {
				if gMismatch {
					setTaskStatusLocked(rec, TaskStatusBlocked, time.Now().UTC())
					return nil, nil, fmt.Errorf("task %q is blocked by AccordGate outcome mismatch", taskName)
				}
				return nil, nil, fmt.Errorf("task %q is waiting for AccordGate resolution", taskName)
			}
			setTaskStatusLocked(rec, TaskStatusUnclaimed, time.Now().UTC())
		}
	}

	if assignee != caller && callerRec.Role != RoleCoordinator && callerRec.Role != RolePlanner {
		return nil, nil, fmt.Errorf("only coordinator or planner can assign task %q to @%s", taskName, assignee)
	}
	if (strings.TrimSpace(req.Witness) != "" || len(req.Witnesses) > 0) &&
		callerRec.Role != RoleCoordinator && callerRec.Role != RolePlanner {
		// Permit workers ONLY when echoing the exact coordinator-pinned rec.RequiredWitnesses
		// (never allowing workers to choose, add, remove, or substitute witnesses).
		var requestedWits []string
		for _, w := range req.Witnesses {
			if wn := normalizeMemberName(w); wn != "" && !slices.Contains(requestedWits, wn) {
				requestedWits = append(requestedWits, wn)
			}
		}
		if wn := normalizeMemberName(req.Witness); wn != "" && !slices.Contains(requestedWits, wn) {
			requestedWits = append(requestedWits, wn)
		}
		sort.Strings(requestedWits)
		pinnedWits := slices.Clone(rec.RequiredWitnesses)
		sort.Strings(pinnedWits)
		if len(pinnedWits) == 0 || !slices.Equal(requestedWits, pinnedWits) {
			return nil, nil, fmt.Errorf("nexum independence violation: only coordinator or planner may supply witness list on task %q (caller=@%s role=%s)", taskName, caller, callerRec.Role)
		}
	}
	if ls.treeTracker != nil {
		var ut *UsageTracker
		if ls.mgr != nil {
			ut = ls.mgr.usageTracker
		}
		if exceeded, reason := ls.treeTracker.IsBudgetExceeded(ls.swarmID, ut); exceeded {
			return nil, nil, fmt.Errorf("tree budget exceeded: %s", reason)
		}
	}

	// Acquire per-task inFlightOp token (inheriting caller's token on synchronous AutoReclaim).
	opTok, opOwned, opErr := ls.acquireTaskOpLocked(taskName, inheritedOpTok)
	if opErr != nil {
		return nil, nil, opErr
	}
	defer ls.releaseTaskOpLocked(taskName, opTok, opOwned)

	// Fail-closed PathEnvelope and child WorkspaceInherit non-empty OwnedPaths validation.
	var pathEnvelope []string
	if ls.state.Lineage != nil {
		pathEnvelope = ls.state.Lineage.PathEnvelope
	}
	if _, _, pErr := ValidateTaskPathsAgainstEnvelope(
		rec.Name, rec.OwnedPaths, rec.ReadPaths, rec.ReadOnly, ls.depth, pathEnvelope, assigneeWSMode, true,
	); pErr != nil {
		return nil, nil, pErr
	}

	if assignee == RoleCoordinator {
		return nil, nil, errors.New("nexum independence violation: @coordinator is task owner/decider and cannot be the task worker; spawn a named worker")
	}

	// Gate execution on tree-wide MaxConcurrentActive AND per-host NECTERE_MAX_LOCAL_ACTIVE (non-comlink only).
	treeSlotHeld := false
	localSlotHeld := false
	if ls.treeTracker != nil {
		if !ls.treeTracker.TryAcquireConcurrentActive(ls.swarmID, assigneeConvID, taskName) {
			return nil, nil, fmt.Errorf("tree concurrent active limit reached (%d/%d); task %q deferred until capacity frees",
				ls.treeTracker.ConcurrentActiveCount(), ls.treeTracker.maxConcurrentActive, taskName)
		}
		treeSlotHeld = true
	}
	if isLocalActiveConvEligible(assigneeConvID, assigneeTransport) && ls.mgr != nil && ls.mgr.localActive != nil {
		if !ls.mgr.localActive.TryAcquire(ls.swarmID, assigneeConvID, taskName, ls.mgr.maxLocalActive) {
			if treeSlotHeld && ls.treeTracker != nil {
				ls.treeTracker.ReleaseConcurrentActive(ls.swarmID, assigneeConvID, taskName)
			}
			return nil, nil, fmt.Errorf("local active conversation cap reached (%d/%d, %s); task %q queued until local slot frees",
				ls.mgr.localActive.Count(), ls.mgr.maxLocalActive, EnvMaxLocalActive, taskName)
		}
		localSlotHeld = true
	}
	rollbackExecSlots := func() {
		if localSlotHeld && ls.mgr != nil && ls.mgr.localActive != nil {
			ls.mgr.localActive.Release(ls.swarmID, assigneeConvID, taskName)
			localSlotHeld = false
		}
		if treeSlotHeld && ls.treeTracker != nil {
			ls.treeTracker.ReleaseConcurrentActive(ls.swarmID, assigneeConvID, taskName)
			treeSlotHeld = false
		}
	}

	witnessNames := ls.selectWitnessesLocked(rec, assignee, req)
	if len(witnessNames) == 0 {
		rollbackExecSlots()
		return nil, nil, fmt.Errorf("nexum independence violation: no eligible independent witness available for task %q (depth=%d)", taskName, ls.depth)
	}
	for _, wn := range witnessNames {
		if ls.depth > 0 && wn == RoleCoordinator {
			rollbackExecSlots()
			return nil, nil, fmt.Errorf("nexum independence violation: child swarm @coordinator cannot witness task %q (depth=%d)", taskName, ls.depth)
		}
		if wn == assignee {
			rollbackExecSlots()
			return nil, nil, fmt.Errorf("nexum independence violation: worker @%s cannot witness its own task %q", assignee, taskName)
		}
		wm, exists := ls.state.Members[wn]
		if !exists || wm.State == MemberStateKilled {
			rollbackExecSlots()
			return nil, nil, fmt.Errorf("witness @%s is not an active swarm member", wn)
		}
		if !ls.isCrossTreeWitnessDisjointLocked(wn, wm.PublicID, wm.ConversationID, assigneeMem) {
			rollbackExecSlots()
			return nil, nil, fmt.Errorf("nexum independence violation: witness @%s shares PublicID or ConversationID with worker or ancestor identity on task %q", wn, taskName)
		}
	}
	if ls.provisionalWitnesses == nil {
		ls.provisionalWitnesses = make(map[string][]string)
	}
	ls.provisionalWitnesses[taskName] = slices.Clone(witnessNames)
	defer delete(ls.provisionalWitnesses, taskName)

	// Reserve provisional path lease in leaf-locked pathLeaseIndex before releasing ls.mu for I/O.
	provisionalLeaseHeld := leaseAlreadyHeld
	rollbackLeaseOnErr := func() {
		rollbackExecSlots()
		if provisionalLeaseHeld && ls.mgr != nil && ls.mgr.pathIndex != nil {
			ls.mgr.pathIndex.ReleaseTask(ls.state.SwarmID, taskName)
			if leaseAlreadyHeld {
				ls.mgr.notifyWorkspaceLeaseChanged(ls.state.SwarmID, ls.state.WorkspaceURIs)
			}
			provisionalLeaseHeld = false
		}
	}
	if !leaseAlreadyHeld && assigneeWSMode != WorkspaceWorktree && (len(rec.OwnedPaths) > 0 || len(rec.ReadPaths) > 0) && ls.mgr != nil && ls.mgr.pathIndex != nil {
		conflict, pErr := ls.mgr.pathIndex.TryAcquire(ls.state.WorkspaceURIs, ls.buildPathLeaseReqLocked(rec, assignee))
		if pErr != nil {
			rollbackExecSlots()
			return nil, nil, pErr
		}
		if conflict != nil {
			rollbackExecSlots()
			return nil, nil, ls.mgr.formatPathConflictErrorLocked(ls, conflict)
		}
		provisionalLeaseHeld = true
	}

	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		rollbackLeaseOnErr()
		return nil, nil, errors.New("coordinator identity missing")
	}
	workerPub, ok, err := ls.vault.PublicKey(assignee)
	if err != nil || !ok {
		rollbackLeaseOnErr()
		return nil, nil, fmt.Errorf("worker @%s identity missing", assignee)
	}

	type actorPair struct {
		name  string
		vault *KeyVault
		pub   nex.Public
	}
	participants := []nex.Public{coordPub, workerPub}
	admitActors := []actorPair{
		{RoleCoordinator, ls.vault, coordPub},
		{assignee, ls.vault, workerPub},
	}
	type witnessRoleMeta struct {
		name  string
		pubID string
	}
	var witnessMeta []witnessRoleMeta
	var reqWitnessPubIDs []string
	for _, wn := range witnessNames {
		wVault := ls.memberVaultLocked(wn)
		if wVault == nil {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("witness @%s keyvault missing", wn)
		}
		wPub, ok, err := wVault.PublicKey(wn)
		if err != nil || !ok {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("witness @%s identity missing", wn)
		}
		reqWitnessPubIDs = append(reqWitnessPubIDs, wPub.ID())
		witnessMeta = append(witnessMeta, witnessRoleMeta{name: wn, pubID: wPub.ID()})
		if wn != RoleCoordinator {
			participants = append(participants, wPub)
			admitActors = append(admitActors, actorPair{wn, wVault, wPub})
		}
	}

	effectiveDissentPolicy := rec.DissentPolicy
	if effectiveDissentPolicy == "" {
		effectiveDissentPolicy = "block"
	}
	if !rec.DissentPolicyExplicit && effectiveDissentPolicy == "block" && len(reqWitnessPubIDs) >= 2 {
		effectiveDissentPolicy = "block_fast"
	}

	var preResolvedDeps []nex.TaskDependency
	hasPendingDeps := len(rec.PendingDeps) > 0
	if hasPendingDeps {
		pinned, depsReady, pinErr := ls.resolvePinnedDepsLocked(rec)
		if pinErr != nil {
			rollbackLeaseOnErr()
			return nil, nil, pinErr
		}
		if !depsReady {
			rollbackLeaseOnErr()
			return nil, nil, fmt.Errorf("task %q is blocked waiting on upstream dependencies", taskName)
		}
		preResolvedDeps = pinned
	}

	h := ls.state.Height
	if h < 2 {
		h = 2
	}
	ls.state.Height = h + 1
	expectedGen := rec.Generation
	nextGen := expectedGen + 1
	workBy := h + 10000
	returnBy := h + 20000
	leaseUntil := h + 25000

	goalID := ls.state.NexumGoalID
	taskID := rec.TaskID
	vault := ls.vault
	snapGen := rec.Generation
	snapHead := rec.ProtocolHead
	snapStatus := rec.Status

	// Release ls.mu strictly for pure Nexum/Vault I/O while inFlightOps[taskName] + provisional path lease protect the task.
	ls.mu.Unlock()

	var lease nex.TaskLease
	var head string
	var resolvedDeps []nex.TaskDependency
	var ioErr error

	stores, _, releaseStores, sErr := ls.mgr.acquireSwarmStores(ls)
	if sErr != nil {
		ioErr = fmt.Errorf("acquire swarm stores for claim %q: %w", taskName, sErr)
	} else {
		func() {
			defer releaseStores()
			taskSpec, tErr := stores.Goals.Task(goalID, taskID)
			if tErr != nil {
				ioErr = fmt.Errorf("load TaskSpec %q: %w", taskName, tErr)
				return
			}
			roles := []nex.RoleGrant{
				{
					ID:                 "owner",
					Actor:              coordPub.ID(),
					Label:              "owner",
					Scope:              taskSpec.Scope,
					Permissions:        []nex.ProtocolPermission{nex.PermitCommit, nex.PermitDecide, nex.PermitReturn},
					ExpiresAtHeight:    returnBy,
					LimitsHash:         nex.Hash(taskSpec.Scope + ":owner"),
					EvidenceObligation: taskSpec.AcceptanceHash,
				},
				{
					ID:                 "worker",
					Actor:              workerPub.ID(),
					Label:              "worker",
					Scope:              taskSpec.Scope,
					Permissions:        []nex.ProtocolPermission{nex.PermitWork, nex.PermitReturn},
					ExpiresAtHeight:    returnBy,
					LimitsHash:         nex.Hash(taskSpec.Scope + ":worker"),
					EvidenceObligation: taskSpec.AcceptanceHash,
				},
			}
			for _, wm := range witnessMeta {
				roles = append(roles, nex.RoleGrant{
					ID:                 "witness-" + sanitizeName(wm.name),
					Actor:              wm.pubID,
					Label:              "witness",
					Scope:              taskSpec.Scope,
					Permissions:        []nex.ProtocolPermission{nex.PermitReview},
					ExpiresAtHeight:    returnBy,
					LimitsHash:         nex.Hash(taskSpec.Scope + ":witness:" + wm.name),
					EvidenceObligation: taskSpec.AcceptanceHash,
				})
			}

			pSpec := nex.ProtocolSpec{
				Version:           nex.ProtocolVersionV2,
				TaskID:            taskSpec.ID(),
				Generation:        nextGen,
				Nonce:             sanitizeName(fmt.Sprintf("%s-g%d", taskName, nextGen)),
				Purpose:           taskSpec.Purpose,
				IntendedOutcome:   taskSpec.Purpose,
				Scope:             taskSpec.Scope,
				SpecificationHash: taskSpec.SpecificationHash,
				AcceptanceHash:    taskSpec.AcceptanceHash,
				FailurePolicyHash: taskSpec.FailurePolicyHash,
				Initiator:         coordPub.ID(),
				Participants:      participants,
				Roles:             roles,
				WorkByHeight:      workBy,
				ReturnByHeight:    returnBy,
				RequiredWitnesses: reqWitnessPubIDs,
				DissentPolicy:     effectiveDissentPolicy,
				MaxEvents:         32,
				Resources: []nex.ResourceLimit{
					{Resource: "tokens", Maximum: defaultProtocolTokenResourceLimit},
				},
				Return: nex.ReturnRequirements{
					SuccessArtifacts:   taskSpec.Outputs,
					FailureArtifacts:   taskSpec.FailureOutputs,
					AllowedDisposition: []string{"continue", "retry", "renegotiate", "refuse"},
				},
			}
			protoInst, pErr := nex.NewProtocol(pSpec)
			if pErr != nil {
				ioErr = fmt.Errorf("nexum NewProtocol(%q): %w", taskName, pErr)
				return
			}
			if len(taskSpec.PlannedDependencies) > 0 {
				resolvedDeps = preResolvedDeps
			}
			claimReq := nex.ClaimRequest{
				GoalID:               goalID,
				TaskID:               taskSpec.ID(),
				WorkerID:             workerPub.ID(),
				RequestID:            sanitizeName(fmt.Sprintf("claim-%s-g%d", taskName, nextGen)),
				ProtocolID:           protoInst.View().ID,
				ExpectedGeneration:   expectedGen,
				LeaseUntilHeight:     leaseUntil,
				ResolvedDependencies: resolvedDeps,
			}
			claimSig := nex.Sign(coordID, nex.ClaimSignatureDomain, claimReq)
			cLease, cErr := stores.Coordination.Claim(claimReq, claimSig, pSpec, h)
			if cErr != nil {
				ioErr = fmt.Errorf("nexum CoordinationStore.Claim(%q): %w", taskName, cErr)
				return
			}
			if vErr := vault.PutClaim(cLease.ProtocolID, claimReq, claimSig); vErr != nil {
				ioErr = vErr
				return
			}

			steps := make([]nex.ProtocolStep, 0, len(admitActors)+1)
			for _, p := range admitActors {
				actor := p
				steps = append(steps, func(view nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
					cmd := nex.ProtocolCommand{
						ProtocolID: cLease.ProtocolID,
						Head:       view.Head,
						Actor:      actor.pub.ID(),
						GrantID:    "",
						Scope:      "",
						Action:     "admit",
						RequestID:  sanitizeName("admit-" + actor.name),
						Height:     h,
					}
					sig, sErr := actor.vault.SignDomain(actor.name, "protocol", cmd)
					if sErr != nil {
						return cmd, nil, false, sErr
					}
					return cmd, sig, true, nil
				})
			}
			steps = append(steps, func(view nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
				cmd := nex.ProtocolCommand{
					ProtocolID: cLease.ProtocolID,
					Head:       view.Head,
					Actor:      coordPub.ID(),
					GrantID:    "owner",
					Scope:      taskSpec.Scope,
					Action:     "commit",
					RequestID:  sanitizeName(fmt.Sprintf("commit-%s-g%d", taskName, nextGen)),
					Height:     h,
				}
				return cmd, nex.Sign(coordID, "protocol", cmd), true, nil
			})
			transView, tErr := stores.Protocols.Transact(cLease.ProtocolID, h, steps...)
			if tErr != nil {
				ioErr = fmt.Errorf("nexum ProtocolStore.Transact(admit+commit %q): %w", taskName, tErr)
				return
			}
			lease = cLease
			head = transView.Head
		}()
	}

	// Re-acquire ls.mu and re-verify (Generation, ProtocolHead, Status) before committing in-memory state.
	ls.mu.Lock()
	if ioErr != nil {
		rollbackLeaseOnErr()
		return nil, nil, ioErr
	}
	rec = ls.state.Tasks[taskName]
	if rec == nil || rec.Generation != snapGen || rec.ProtocolHead != snapHead || rec.Status != snapStatus {
		rollbackLeaseOnErr()
		return nil, nil, fmt.Errorf("task %q state changed concurrently during claim", taskName)
	}

	now := time.Now().UTC()
	reworkNotes := buildClaimReworkNotes(wakeReasonOverride, nextGen, rec.ResolutionReason, rec.Reviews)
	rec.DissentPolicy = effectiveDissentPolicy
	if len(resolvedDeps) > 0 {
		rec.PinnedDeps = resolvedDeps
	}
	rec.Assignee = assignee
	rec.RequiredWitnesses = witnessNames
	rec.Generation = nextGen
	rec.ProtocolID = lease.ProtocolID
	rec.ProtocolHead = head
	rec.Lease = &lease
	rec.AttemptHeight = h + 1
	rec.WorkByHeight = workBy
	rec.ReturnByHeight = returnBy
	setTaskStatusLocked(rec, TaskStatusActive, now)
	rec.PendingReclaim = nil
	rec.Reviews = nil
	rec.ChallengeCount = 0
	if nextGen > 1 {
		rec.Artifacts = make(map[string]nex.ArtifactRef)
	}
	rec.ReportHash = ""
	rec.ReportOutcome = ""
	rec.ReportSummary = ""
	rec.ReportedAt = nil
	rec.ResolutionOutcome = ""
	rec.ResolutionReason = ""
	rec.UpdatedAt = now
	ls.state.UpdatedAt = now
	ls.syncTaskSubscriptionsOnClaimLocked(rec, assignee, witnessNames)
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	if ls.treeTracker != nil {
		tier := rec.CostTier
		if tier == "" {
			if curMem := ls.state.Members[assignee]; curMem != nil {
				tier = curMem.CostTier
			}
		}
		ls.treeTracker.RecordWeightedUnit(ls.swarmID, tier)
		ls.treeTracker.touchSubtreeActivity(ls.swarmID, now)
	}

	entry, _ := ls.appendBoardLocked(BoardEntry{
		Kind:     BoardKindCommitment,
		Action:   "task_claimed",
		Author:   caller,
		Mentions: []string{assignee},
		TaskName: taskName,
		Text:     fmt.Sprintf("Leased task %q (gen %d) to @%s (witness: @%s)", taskName, nextGen, assignee, strings.Join(witnessNames, ", @")),
		Head:     head,
		Meta: map[string]string{
			"generation":  fmt.Sprintf("%d", nextGen),
			"protocol_id": shortStr(lease.ProtocolID, 16),
			"witnesses":   strings.Join(witnessNames, ","),
		},
	})
	if !deferPersist {
		_ = ls.flushDirtyLocked()
	}
	if provisionalLeaseHeld && ls.mgr != nil {
		ls.mgr.notifyWorkspaceLeaseChanged(ls.state.SwarmID, ls.state.WorkspaceURIs)
	}

	var wake *wakeRequest
	if assigneeTransport == TransportComlink {
		if ls.mgr != nil {
			if disp := ls.mgr.getFederationDispatcher(); disp != nil {
				if curMem := ls.state.Members[assignee]; curMem != nil {
					memCp := cloneMember(curMem)
					taskCp := cloneTask(rec)
					witsCp := slices.Clone(witnessNames)
					sid := ls.state.SwarmID
					notes := reworkNotes
					go func() {
						dCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
						defer cancel()
						var err error
						if rdisp, ok := disp.(RemoteTaskReworkDispatcher); ok {
							err = rdisp.DispatchRemoteTaskWithNotes(dCtx, sid, memCp, taskCp, witsCp, notes)
						} else {
							err = disp.DispatchRemoteTask(dCtx, sid, memCp, taskCp, witsCp)
						}
						if err != nil {
							log.Printf("[swarm] DispatchRemoteTask(swarm=%s member=%s task=%s): %v", sid, memCp.Name, taskCp.Name, err)
						}
					}()
				}
			}
		}
	} else if caller != assignee && !req.SuppressWake {
		reason := wakeReasonOverride
		if reason == "" {
			reason = fmt.Sprintf("leased task %q (gen %d)", taskName, nextGen)
		}
		actionPrompt := fmt.Sprintf("- Task %q (gen=%d, witness=@%s) leased to you. Purpose: %s | Criteria: %s",
			taskName, nextGen, strings.Join(witnessNames, ",@"), truncateWakeTaskText(rec.Purpose, maxWakeTaskTextLen), truncateWakeTaskText(rec.AcceptanceCriteria, maxWakeTaskTextLen))
		if len(rec.OwnedPaths) > 0 {
			actionPrompt += fmt.Sprintf(" | Owned paths: %s", strings.Join(rec.OwnedPaths, ", "))
		}
		if ctxNote := ls.formatContextRefsSnippetLocked(rec); ctxNote != "" {
			actionPrompt += " | " + ctxNote
		}
		actionPrompt += fmt.Sprintf(" -> submit via `nex_work_report(swarm_id=%q, task_name=%q, content=\"...\", summary=\"...\", park=true)`.", ls.state.SwarmID, taskName)
		wake = &wakeRequest{
			swarmID:      ls.state.SwarmID,
			memberName:   assignee,
			convID:       assigneeConvID,
			modelEnum:    assigneeModelEnum,
			seq:          entry.Seq,
			reason:       reason,
			actionPrompt: actionPrompt,
			urgent:       wakeReasonOverride != "",
			commitment:   true,
		}
	}
	return cloneTask(rec), wake, nil
}

// ClaimTask executes CoordinationStore.Claim with ExpectedGeneration CAS and commits ProtocolV2
// via a single ProtocolStore.Transact. Supports NextReady work-stealing, multi-witness preservation,
// least_loaded/round_robin/all_verifiers witness selection, and SuppressWake.
func (m *Manager) ClaimTask(req ClaimTaskRequest) (*TaskRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	ls.mu.Lock()
	cp, wake, err := ls.claimTaskLocked(caller, req, false, "", 0, false)
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if err != nil {
		return nil, err
	}
	m.scheduleActiveConvsSync()
	if wake != nil {
		m.waker.ScheduleEvent(*wake)
	}
	return cp, nil
}

// ClaimNextReady dynamically claims the next ready TaskStatusUnclaimed task (strictly skipping
// waiting_deps, waiting_gate, blocked, unsatisfied GateDeps, tasks whose CostTier exceeds
// memberCostRank, and buckets blocked by freeze/verifier-reserve), returning Claimed=false, QueueEmpty=true cleanly when empty.
func (m *Manager) ClaimNextReady(req ClaimTaskRequest) (*ClaimTaskResult, error) {
	req.NextReady = true
	req.TaskName = ""
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	ls.mu.Lock()
	assignee := normalizeMemberName(req.Assignee)
	if assignee == "" {
		assignee = caller
	}
	am := ls.state.Members[assignee]
	wsMode := WorkspaceInherit
	myRank := 0
	if am != nil {
		if am.WorkspaceMode != "" {
			wsMode = am.WorkspaceMode
		}
		myRank = memberCostRank(am)
	}
	cand, readyTotal := ls.findNextReadyTaskLocked(req.TaskPrefix, wsMode, myRank)
	if cand == nil {
		ls.mu.Unlock()
		return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: 0}, nil
	}

	acquiredFam := ""
	acquiredBucket := ""
	if am != nil && am.Role == RoleWorker && m.bucketCtrl != nil {
		bid, fam, switched, blocked := ls.gateWorkerBucketForDispatchLocked(am, cand.Name)
		if blocked {
			ls.mu.Unlock()
			return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: readyTotal}, nil
		}
		if bid != "" {
			if !m.bucketCtrl.TryAcquireForRole(bid, am.Role) {
				m.bucketCtrl.MarkDeferredBucket(bid)
				if m.quotaCtrl != nil && (fam == "google" || fam == "anthropic") {
					m.quotaCtrl.MarkDeferred(fam)
				}
				ls.mu.Unlock()
				return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: readyTotal}, nil
			}
			acquiredBucket = bid
		}
		if m.quotaCtrl != nil && (fam == "google" || fam == "anthropic") {
			if !m.quotaCtrl.TryAcquire(fam) {
				if acquiredBucket != "" {
					m.bucketCtrl.ReleaseBucket(acquiredBucket, false)
				}
				m.quotaCtrl.MarkDeferred(fam)
				if bid != "" {
					m.bucketCtrl.MarkDeferredBucket(bid)
				}
				ls.mu.Unlock()
				return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: readyTotal}, nil
			}
			acquiredFam = fam
		}
		if !switched && am.HorizontalSwitches != 0 {
			am.HorizontalSwitches = 0
			ls.dirtySet.MarkMember(am.Name)
		}
	}

	cp, wake, err := ls.claimTaskLocked(caller, req, false, "", 0, false)
	eff := ls.takePostUnlockEffectsLocked()
	if err != nil {
		if acquiredBucket != "" {
			m.bucketCtrl.ReleaseBucket(acquiredBucket, false)
		}
		if acquiredFam != "" && m.quotaCtrl != nil {
			m.quotaCtrl.Release(acquiredFam, false)
		}
		if errors.Is(err, ErrQueueEmpty) {
			ls.mu.Unlock()
			m.runPostUnlockEffects(eff)
			return &ClaimTaskResult{Claimed: false, QueueEmpty: true, RemainingReady: 0}, nil
		}
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
		return nil, err
	}
	if acquiredBucket != "" || acquiredFam != "" {
		m.recordAIMDTaskSlot(ls.swarmID, cp.Name, acquiredFam, acquiredBucket)
	}
	if am = ls.state.Members[assignee]; am != nil {
		if am.WorkspaceMode != "" {
			wsMode = am.WorkspaceMode
		}
		myRank = memberCostRank(am)
	}
	_, remaining := ls.findNextReadyTaskLocked(req.TaskPrefix, wsMode, myRank)
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)

	m.scheduleActiveConvsSync()
	if wake != nil {
		m.waker.ScheduleEvent(*wake)
	}
	return &ClaimTaskResult{
		Task:           cp,
		Claimed:        true,
		QueueEmpty:     false,
		RemainingReady: remaining,
	}, nil
}

// ClaimTasksBatch claims multiple tasks in one batched pass with a single state flush.
func (m *Manager) ClaimTasksBatch(swarmID, callerConvID string, reqs []ClaimTaskRequest) (*ClaimBatchResult, error) {
	if len(reqs) == 0 {
		return nil, errors.New("at least one claim request is required")
	}
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	res := &ClaimBatchResult{Claimed: make([]*TaskRecord, 0, len(reqs))}
	var wakes []wakeRequest

	ls.mu.Lock()
	for _, r := range reqs {
		cp, wk, cErr := ls.claimTaskLocked(caller, r, true, "", 0, false)
		if cErr != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("%s: %v", nonEmpty(r.TaskName, "next_ready"), cErr))
			continue
		}
		res.Claimed = append(res.Claimed, cp)
		if wk != nil {
			wakes = append(wakes, *wk)
		}
	}
	if len(res.Claimed) > 0 {
		_ = ls.flushDirtyLocked()
	}
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)

	if len(res.Claimed) > 0 {
		m.scheduleActiveConvsSync()
	}
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	return res, nil
}

// ReportWorkRequest commits a leased worker's deliverable into the content-addressed
// ArtifactStore and signs a ProtocolVersionV2 WorkReport with SHA-256 EvidenceManifest.
type ReportWorkRequest struct {
	SwarmID            string                    `json:"swarm_id"`
	CallerConvID       string                    `json:"caller_conv_id"`
	TaskName           string                    `json:"task_name"`
	Slot               string                    `json:"slot,omitempty"`
	AdditionalSlots    map[string]string         `json:"additional_slots,omitempty"`
	Content            string                    `json:"content"`
	MediaType          string                    `json:"media_type,omitempty"`
	Outcome            nex.WorkOutcome           `json:"outcome,omitempty"` // completed (default) | attempted | failed_safely | specification_defect_reported
	Summary            string                    `json:"summary,omitempty"`
	Attestation        *nex.ExecutionAttestation `json:"attestation,omitempty"`
	ChildSwarmIDs      []string                  `json:"child_swarm_ids,omitempty"`
	AutoFinishChildren bool                      `json:"auto_finish_children,omitempty"`
}

func buildExecutionAttestation(mem *MemberRecord, override *nex.ExecutionAttestation) *nex.ExecutionAttestation {
	return buildExecutionAttestationWithMetadata(mem, override, "")
}

// buildExecutionAttestationWithMetadata builds an ExecutionAttestation while
// preserving server-computed MetadataHash (e.g., ChildSwarmProofRollup SHA-256)
// and stripping any untrusted caller-supplied override.MetadataHash.
func buildExecutionAttestationWithMetadata(mem *MemberRecord, override *nex.ExecutionAttestation, serverMetadataHash string) *nex.ExecutionAttestation {
	serverMetadataHash = truncateText(strings.TrimSpace(serverMetadataHash), 128)
	if override != nil {
		att := *override
		att.ProviderFamily = truncateText(strings.TrimSpace(att.ProviderFamily), 64)
		att.ModelID = truncateText(strings.TrimSpace(att.ModelID), 128)
		att.CostTier = truncateText(strings.TrimSpace(att.CostTier), 32)
		att.MetadataHash = serverMetadataHash
		if att.ProviderFamily != "" || att.ModelID != "" || att.CostTier != "" || att.EscalationRung > 0 || att.MetadataHash != "" {
			return &att
		}
		return nil
	}
	var att nex.ExecutionAttestation
	if mem != nil {
		modelID := nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelLabel, mem.ModelRequested))
		att = nex.ExecutionAttestation{
			ProviderFamily: truncateText(strings.TrimSpace(mem.ModelFamily), 64),
			ModelID:        truncateText(strings.TrimSpace(modelID), 128),
			CostTier:       truncateText(strings.TrimSpace(mem.CostTier), 32),
			EscalationRung: uint32(mem.EscalationRung),
		}
	}
	att.MetadataHash = serverMetadataHash
	if att.ProviderFamily == "" && att.ModelID == "" && att.CostTier == "" && att.EscalationRung == 0 && att.MetadataHash == "" {
		return nil
	}
	return &att
}

// AuthorizeRemoteWorkReportCodeSync authoritatively verifies that memberName is
// an active TransportComlink member holding the live TaskLease for taskName in
// an active swarmID, that the task is writable (!ReadOnly), and that wireGen
// matches the authoritative live TaskRecord.Generation (rejecting any non-zero
// mismatch and rejecting omitted wireGen==0 once Generation > 1). Returns the
// canonical task name and authoritative live generation on success.
func (m *Manager) AuthorizeRemoteWorkReportCodeSync(swarmID, memberName, taskName string, wireGen uint64) (string, uint64, error) {
	ls, err := m.getLive(swarmID)
	if err != nil {
		return "", 0, err
	}
	normMember := normalizeMemberName(memberName)
	normTask := sanitizeName(taskName)
	if normTask == "" {
		return "", 0, errors.New("task_name is required")
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if ls.state == nil || ls.state.Status != SwarmStatusActive {
		return "", 0, fmt.Errorf("swarm %q is not active", swarmID)
	}
	mem := ls.state.Members[normMember]
	if mem == nil || mem.State == MemberStateKilled {
		return "", 0, fmt.Errorf("remote member @%s not found or killed", memberName)
	}
	if mem.Transport != TransportComlink {
		return "", 0, fmt.Errorf("member @%s is not a remote comlink member (transport=%q)", normMember, mem.Transport)
	}
	rec, ok := ls.state.Tasks[normTask]
	if !ok || rec == nil {
		return "", 0, fmt.Errorf("task %q not found", taskName)
	}
	if rec.Status != TaskStatusActive || rec.Lease == nil {
		return "", 0, fmt.Errorf("task %q is not active (status=%s)", normTask, rec.Status)
	}
	if rec.Assignee != normMember {
		return "", 0, fmt.Errorf("only leased worker @%s may apply code_sync on task %q (caller=@%s)", rec.Assignee, normTask, normMember)
	}
	if rec.ReadOnly {
		return "", 0, fmt.Errorf("task %q is read-only and cannot accept reverse code_sync", normTask)
	}
	if rec.Generation == 0 {
		return "", 0, fmt.Errorf("task %q has invalid generation 0", normTask)
	}
	if wireGen > 0 && wireGen != rec.Generation {
		return "", 0, fmt.Errorf("task %q generation mismatch: wire=%d live=%d", normTask, wireGen, rec.Generation)
	}
	if wireGen == 0 && rec.Generation > 1 {
		return "", 0, fmt.Errorf("task %q reverse code_sync requires explicit generation=%d on reworked task", normTask, rec.Generation)
	}
	return normTask, rec.Generation, nil
}

// SubmitRemoteWorkReport commits a work deliverable received from a federated
// transport="comlink" worker through Nectere's standard signed WorkReport path.
func (m *Manager) SubmitRemoteWorkReport(swarmID, memberName, taskName, content, summary, slot string, outcome nex.WorkOutcome, att *nex.ExecutionAttestation) (*TaskRecord, error) {
	return m.SubmitRemoteWorkReportForGeneration(swarmID, memberName, taskName, content, summary, slot, outcome, att, 0)
}

// SubmitRemoteWorkReportForGeneration commits a work deliverable received from
// a federated transport="comlink" worker, atomically fencing to expectedGeneration
// (when > 0) under liveSwarm.mu to eliminate TOCTOU races across generation reclaims.
func (m *Manager) SubmitRemoteWorkReportForGeneration(swarmID, memberName, taskName, content, summary, slot string, outcome nex.WorkOutcome, att *nex.ExecutionAttestation, expectedGeneration uint64) (*TaskRecord, error) {
	ls, err := m.getLive(swarmID)
	if err != nil {
		return nil, err
	}
	ls.mu.Lock()
	mem := ls.state.Members[normalizeMemberName(memberName)]
	if mem == nil || mem.State == MemberStateKilled {
		ls.mu.Unlock()
		return nil, fmt.Errorf("remote member @%s not found or killed", memberName)
	}
	convID := mem.ConversationID
	ls.mu.Unlock()
	return m.reportWorkWithExpectedGen(ReportWorkRequest{
		SwarmID:      swarmID,
		CallerConvID: convID,
		TaskName:     taskName,
		Slot:         slot,
		Content:      content,
		Outcome:      outcome,
		Summary:      summary,
		Attestation:  att,
	}, expectedGeneration)
}

// SubmitRemoteWitnessReview commits an independent review received from a federated
// transport="comlink" verifier through Nectere's standard signed WitnessReview + auto-settle path.
func (m *Manager) SubmitRemoteWitnessReview(swarmID, memberName, taskName string, dissent bool, assessment string, att *nex.ExecutionAttestation) (*TaskRecord, error) {
	ls, err := m.getLive(swarmID)
	if err != nil {
		return nil, err
	}
	ls.mu.Lock()
	mem := ls.state.Members[normalizeMemberName(memberName)]
	if mem == nil || mem.State == MemberStateKilled {
		ls.mu.Unlock()
		return nil, fmt.Errorf("remote verifier @%s not found or killed", memberName)
	}
	convID := mem.ConversationID
	ls.mu.Unlock()
	return m.WitnessReview(WitnessReviewRequest{
		SwarmID:      swarmID,
		CallerConvID: convID,
		TaskName:     taskName,
		Dissent:      dissent,
		Assessment:   assessment,
		Attestation:  att,
	})
}

// ReportWork verifies caller == leased worker, stores content-addressed output,
// handles child swarm proof rollups (before acquiring parentLS.mu), binds verified
// upstream inputs, signs WorkReport, applies Option C3 path-lease transitions,
// and selectively wakes required witnesses.
func (m *Manager) ReportWork(req ReportWorkRequest) (*TaskRecord, error) {
	return m.reportWorkWithExpectedGen(req, 0)
}

func (m *Manager) reportWorkWithExpectedGen(req ReportWorkRequest, expectedGen uint64) (*TaskRecord, error) {
	if req.Attestation != nil && strings.TrimSpace(req.Attestation.MetadataHash) != "" {
		return nil, errors.New("attestation.metadata_hash is server-computed and cannot be supplied by caller")
	}
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	taskName := sanitizeName(req.TaskName)
	if strings.TrimSpace(req.Content) == "" {
		return nil, errors.New("content is required when reporting work")
	}

	// Pre-lock phase: inspect referenced child swarms, auto-finish if requested,
	// reject any still-active child swarm, and build/store signed ChildSwarmProofRollups
	// strictly BEFORE acquiring parentLS.mu.Lock() (zero parent->child->parent deadlock!).
	ls.mu.RLock()
	preRec, preOK := ls.state.Tasks[taskName]
	if !preOK {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	if preRec.Status != TaskStatusActive || preRec.Lease == nil {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("task %q is not active (status=%s)", taskName, preRec.Status)
	}
	if preRec.Assignee != caller {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("only leased worker @%s may report work on task %q (caller=@%s)", preRec.Assignee, taskName, caller)
	}
	if expectedGen > 0 && preRec.Generation != expectedGen {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("task %q generation mismatch: expected=%d live=%d", taskName, expectedGen, preRec.Generation)
	}
	preOutputs := slices.Clone(preRec.Outputs)
	preWorkOutcome := req.Outcome
	if preWorkOutcome == "" {
		preWorkOutcome = nex.WorkCompleted
	}
	preSlot := sanitizeName(req.Slot)
	isStagedSubSlot := preWorkOutcome == nex.WorkCompleted &&
		len(preOutputs) > 1 &&
		preSlot != "" &&
		preSlot != preOutputs[0] &&
		len(req.AdditionalSlots) == 0 &&
		len(req.ChildSwarmIDs) == 0 &&
		!req.AutoFinishChildren
	if isStagedSubSlot {
		if !slices.Contains(preOutputs, preSlot) {
			ls.mu.RUnlock()
			return nil, fmt.Errorf("slot %q is not declared in task %q outputs (%v)", req.Slot, taskName, preOutputs)
		}
		ls.mu.RUnlock()
		return m.stageContributionSubSlot(ls, caller, taskName, preSlot, req)
	}
	parentSwarmID := ls.state.SwarmID
	parentTaskID := preRec.TaskID
	parentGen := preRec.Generation
	parentArts := ls.artifacts
	preWorkerPub, preWorkerPubOK, _ := ls.vault.PublicKey(caller)
	var recordedChildren []string
	recordedSet := make(map[string]bool)
	if preRec.DelegatedChildSwarmID != "" {
		recordedChildren = append(recordedChildren, preRec.DelegatedChildSwarmID)
		recordedSet[preRec.DelegatedChildSwarmID] = true
	}
	for _, cid := range preRec.ChildSwarmIDs {
		if cid != "" && !recordedSet[cid] {
			recordedChildren = append(recordedChildren, cid)
			recordedSet[cid] = true
		}
	}
	for _, cid := range req.ChildSwarmIDs {
		cid = strings.TrimSpace(cid)
		if cid == "" {
			continue
		}
		if !recordedSet[cid] {
			ls.mu.RUnlock()
			return nil, fmt.Errorf("child swarm %q is not a recorded child of task %q (%s)", cid, taskName, parentTaskID)
		}
	}
	mergedChildren := recordedChildren
	preArtifacts := make(map[string]nex.ArtifactRef, len(preRec.Artifacts))
	for k, v := range preRec.Artifacts {
		preArtifacts[k] = v
	}
	ls.mu.RUnlock()

	var serverMetadataHash string
	var rollupDigests []string
	var extraOutputs []nex.NamedArtifact
	var extraEvidence []string
	var manifestClaims []string
	extraTaskArtifacts := make(map[string]nex.ArtifactRef)
	var summedChildTokens uint64

	if len(mergedChildren) > 0 {
		for _, cid := range mergedChildren {
			childLS, localErr := m.getLiveShallow(cid)
			if localErr == nil && childLS != nil {
				if childLS.active.Load() {
					if req.AutoFinishChildren {
						if _, fErr := m.finishSwarmCascade(context.Background(), cid, req.CallerConvID, SwarmStatusCompleted, true, true); fErr != nil {
							return nil, fmt.Errorf("auto_finish_children failed for child swarm %s: %w", cid, fErr)
						}
					} else {
						return nil, fmt.Errorf("child swarm %s is still active; finish/prune it or pass auto_finish_children=true before reporting work", cid)
					}
				}
				rollup, raw, rErr := m.buildChildSwarmProofRollup(parentSwarmID, taskName, parentTaskID, parentGen, cid)
				if rErr != nil {
					return nil, fmt.Errorf("build child proof rollup for %s: %w", cid, rErr)
				}
				rRef, pErr := parentArts.Put(raw, "application/json")
				if pErr != nil {
					return nil, fmt.Errorf("store child proof rollup for %s: %w", cid, pErr)
				}
				slotName := "child_rollup:" + cid
				extraOutputs = append(extraOutputs, nex.NamedArtifact{Name: slotName, Ref: rRef})
				extraEvidence = append(extraEvidence, rRef.Digest)
				extraTaskArtifacts[slotName] = rRef
				rollupDigests = append(rollupDigests, rRef.Digest)
				manifestClaims = append(manifestClaims, rRef.Digest)
				if len(rollup.DelegationGrantHash) == 64 {
					manifestClaims = append(manifestClaims, rollup.DelegationGrantHash)
				}
				if len(rollup.DescendantWorkersDigest) == 64 {
					manifestClaims = append(manifestClaims, rollup.DescendantWorkersDigest)
				}
				summedChildTokens += rollup.ResourceTotals.Used
			} else {
				// Remote Comlink child: verify pre-attached rollup + optional archive exist in parent ArtifactStore.
				slotName := "child_rollup:" + cid
				rRef, hasRollup := preArtifacts[slotName]
				if !hasRollup || rRef.Digest == "" {
					return nil, fmt.Errorf("referenced child swarm %s not found locally and has no attached remote child rollup", cid)
				}
				raw, gErr := parentArts.GetByDigest(rRef.Digest)
				if gErr != nil {
					return nil, fmt.Errorf("verify attached remote rollup for %s: %w", cid, gErr)
				}
				var rollup ChildSwarmProofRollup
				if uErr := json.Unmarshal(raw, &rollup); uErr != nil {
					return nil, fmt.Errorf("decode attached remote rollup for %s: %w", cid, uErr)
				}
				if rollup.ChildSwarmID != cid || rollup.ParentSwarmID != parentSwarmID || rollup.ParentTaskID != parentTaskID {
					return nil, fmt.Errorf("attached remote rollup for %s parent binding mismatch (got child=%q parent_swarm=%q parent_task_id=%q; want child=%q parent_swarm=%q parent_task_id=%q)",
						cid, rollup.ChildSwarmID, rollup.ParentSwarmID, rollup.ParentTaskID, cid, parentSwarmID, parentTaskID)
				}
				if preWorkerPubOK {
					if vErr := verifyChildSwarmProofRollup(&rollup, preWorkerPub); vErr != nil {
						return nil, fmt.Errorf("verify attached remote rollup signature for %s: %w", cid, vErr)
					}
				}
				extraOutputs = append(extraOutputs, nex.NamedArtifact{Name: slotName, Ref: rRef})
				extraEvidence = append(extraEvidence, rRef.Digest)
				extraTaskArtifacts[slotName] = rRef
				rollupDigests = append(rollupDigests, rRef.Digest)
				manifestClaims = append(manifestClaims, rRef.Digest)
				if len(rollup.DelegationGrantHash) == 64 {
					manifestClaims = append(manifestClaims, rollup.DelegationGrantHash)
				}
				if len(rollup.DescendantWorkersDigest) == 64 {
					manifestClaims = append(manifestClaims, rollup.DescendantWorkersDigest)
				}
				if archRef, hasArch := preArtifacts["remote_proof_archive:"+cid]; hasArch && archRef.Digest != "" {
					extraOutputs = append(extraOutputs, nex.NamedArtifact{Name: "remote_proof_archive:" + cid, Ref: archRef})
					extraEvidence = append(extraEvidence, archRef.Digest)
				}
				summedChildTokens += rollup.ResourceTotals.Used
			}
		}
		if len(rollupDigests) == 1 {
			serverMetadataHash = rollupDigests[0]
		} else if len(rollupDigests) > 1 {
			serverMetadataHash = nex.Hash(sortUniqueStrings(rollupDigests))
		}
		manifestClaims = sortUniqueStrings(manifestClaims)
	}

	ls.mu.Lock()
	rec, ok := ls.state.Tasks[taskName]
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	if rec.Status != TaskStatusActive || rec.Lease == nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q is not active (status=%s)", taskName, rec.Status)
	}
	if rec.Assignee != caller {
		ls.mu.Unlock()
		return nil, fmt.Errorf("only leased worker @%s may report work on task %q (caller=@%s)", rec.Assignee, taskName, caller)
	}
	if rec.TaskID != parentTaskID || rec.Generation != parentGen {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q generation changed concurrently during report preparation; retry", taskName)
	}
	if expectedGen > 0 && rec.Generation != expectedGen {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q generation mismatch: expected=%d live=%d", taskName, expectedGen, rec.Generation)
	}
	if rec.DelegatedChildSwarmID != "" && !recordedSet[rec.DelegatedChildSwarmID] {
		ls.mu.Unlock()
		return nil, fmt.Errorf("child swarm %q was sprouted concurrently on task %q during report preparation; retry", rec.DelegatedChildSwarmID, taskName)
	}
	for _, cid := range rec.ChildSwarmIDs {
		if cid != "" && !recordedSet[cid] {
			ls.mu.Unlock()
			return nil, fmt.Errorf("child swarm %q was attached concurrently on task %q during report preparation; retry", cid, taskName)
		}
	}

	opTok, opOwned, opErr := ls.acquireTaskOpLocked(taskName, 0)
	if opErr != nil {
		ls.mu.Unlock()
		return nil, opErr
	}

	workerID, workerPub, ok, err := ls.vault.Identity(caller)
	if err != nil || !ok {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, fmt.Errorf("worker @%s identity missing", caller)
	}

	slot := sanitizeName(req.Slot)
	if slot == "" {
		if len(rec.Outputs) > 0 {
			slot = rec.Outputs[0]
		} else {
			slot = "output"
		}
	}
	workOutcome := req.Outcome
	if workOutcome == "" {
		workOutcome = nex.WorkCompleted
	}
	allowedSlots := rec.Outputs
	if workOutcome != nex.WorkCompleted && len(rec.FailureOutputs) > 0 {
		allowedSlots = rec.FailureOutputs
	}
	if workOutcome == nex.WorkCompleted && len(rec.Outputs) > 1 && req.Slot != "" && !slices.Contains(rec.Outputs, slot) {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, fmt.Errorf("slot %q is not declared in task %q outputs (%v)", req.Slot, taskName, rec.Outputs)
	}
	additionalSlotKeys := make([]string, 0, len(req.AdditionalSlots))
	additionalSlotContent := make(map[string]string, len(req.AdditionalSlots))
	for rawKey, val := range req.AdditionalSlots {
		ck := sanitizeName(rawKey)
		if ck == "" {
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
			return nil, fmt.Errorf("additional_slots contains empty/invalid slot name %q", rawKey)
		}
		if ck == slot {
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
			return nil, fmt.Errorf("additional_slots cannot duplicate primary slot %q", ck)
		}
		if strings.TrimSpace(val) == "" {
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
			return nil, fmt.Errorf("additional_slots[%q] content must not be empty", rawKey)
		}
		if len(allowedSlots) > 0 && !slices.Contains(allowedSlots, ck) {
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
			return nil, fmt.Errorf("additional slot %q is not declared in task %q outputs (%v)", rawKey, taskName, allowedSlots)
		}
		if _, dup := additionalSlotContent[ck]; dup {
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
			return nil, fmt.Errorf("additional_slots contains duplicate normalized slot %q", ck)
		}
		additionalSlotContent[ck] = val
		additionalSlotKeys = append(additionalSlotKeys, ck)
	}
	sort.Strings(additionalSlotKeys)
	stagedArtifacts := make(map[string]nex.ArtifactRef, len(rec.Artifacts))
	for k, v := range rec.Artifacts {
		stagedArtifacts[k] = v
	}
	allowedSlotsCopy := slices.Clone(allowedSlots)
	pinnedDeps := slices.Clone(rec.PinnedDeps)
	callerMem := ls.state.Members[caller]
	callerConvID := ""
	if callerMem != nil {
		callerConvID = callerMem.ConversationID
	}
	workAtt := buildExecutionAttestationWithMetadata(callerMem, req.Attestation, serverMetadataHash)
	h := rec.AttemptHeight
	if h >= rec.WorkByHeight {
		h = rec.WorkByHeight - 1
	}
	protoID := rec.ProtocolID
	scope := rec.Scope
	gen := rec.Generation
	purpose := rec.Purpose
	arts := ls.artifacts
	snapGen := rec.Generation
	snapHead := rec.ProtocolHead
	snapStatus := rec.Status

	var reportTokenTotal uint64 = summedChildTokens
	if m.usageTracker != nil && callerConvID != "" {
		ownTok := m.usageTracker.TotalTokensForConvs([]string{callerConvID})
		if ownTok > reportTokenTotal {
			reportTokenTotal = ownTok
		} else if len(mergedChildren) == 0 {
			reportTokenTotal = ownTok
		}
	}

	// Release ls.mu strictly for pure artifact/Nexum I/O while inFlightOps[taskName] serializes this task.
	ls.mu.Unlock()

	var artRef nex.ArtifactRef
	var report nex.WorkReport
	var head string
	var ioErr error

	artRef, ioErr = arts.Put([]byte(req.Content), req.MediaType)
	if ioErr != nil {
		ioErr = fmt.Errorf("store artifact: %w", ioErr)
	} else {
		for _, addKey := range additionalSlotKeys {
			addRef, putErr := arts.Put([]byte(additionalSlotContent[addKey]), req.MediaType)
			if putErr != nil {
				ioErr = fmt.Errorf("store additional slot %q: %w", addKey, putErr)
				break
			}
			stagedArtifacts[addKey] = addRef
			extraTaskArtifacts[addKey] = addRef
		}
	}
	if ioErr == nil {
		var inputs []nex.NamedArtifact
		for _, dep := range pinnedDeps {
			raw, gErr := arts.GetByDigest(dep.Digest)
			if gErr != nil {
				ioErr = fmt.Errorf("verify pinned upstream input %q (%s): %w", dep.Input, dep.Digest, gErr)
				break
			}
			inRef := nex.ArtifactRef{Digest: dep.Digest, Size: uint64(len(raw)), MediaType: "text/markdown"}
			if vErr := inRef.Verify(strings.NewReader(string(raw))); vErr != nil {
				ioErr = fmt.Errorf("upstream artifact %q digest mismatch: %w", dep.Input, vErr)
				break
			}
			inputs = append(inputs, nex.NamedArtifact{Name: dep.Input, Ref: inRef})
		}
		if ioErr == nil {
			evidenceList := []string{artRef.Digest}
			outputsList := make([]nex.NamedArtifact, 0, 1+len(allowedSlotsCopy)+len(extraOutputs))
			outputsList = append(outputsList, nex.NamedArtifact{Name: slot, Ref: artRef})
			emittedSlots := map[string]bool{slot: true}
			// Bundle all staged and newly provided declared secondary slots deterministically.
			for _, declSlot := range allowedSlotsCopy {
				if emittedSlots[declSlot] {
					continue
				}
				if ref, exists := stagedArtifacts[declSlot]; exists && ref.Digest != "" {
					outputsList = append(outputsList, nex.NamedArtifact{Name: declSlot, Ref: ref})
					if !slices.Contains(evidenceList, ref.Digest) {
						evidenceList = append(evidenceList, ref.Digest)
					}
					emittedSlots[declSlot] = true
				}
			}
			for _, addKey := range additionalSlotKeys {
				if emittedSlots[addKey] {
					continue
				}
				if ref, exists := stagedArtifacts[addKey]; exists && ref.Digest != "" {
					outputsList = append(outputsList, nex.NamedArtifact{Name: addKey, Ref: ref})
					if !slices.Contains(evidenceList, ref.Digest) {
						evidenceList = append(evidenceList, ref.Digest)
					}
					emittedSlots[addKey] = true
				}
			}
			for _, ev := range extraEvidence {
				if ev != "" && !slices.Contains(evidenceList, ev) {
					evidenceList = append(evidenceList, ev)
				}
			}
			outputsList = append(outputsList, extraOutputs...)

			report = nex.WorkReport{
				Outcome:    workOutcome,
				Stage:      "report-" + taskName,
				ReasonHash: nex.Hash(nonEmpty(req.Summary, purpose)),
				Evidence:   evidenceList,
				Manifest: &nex.EvidenceManifest{
					Inputs:     inputs,
					Outputs:    outputsList,
					Claims:     manifestClaims,
					MethodHash: nex.Hash("nectere-swarm-worker"),
				},
				Attestation: workAtt,
			}
			stores, _, releaseStores, sErr := m.acquireSwarmStores(ls)
			if sErr != nil {
				ioErr = fmt.Errorf("acquire swarm stores for report %q: %w", taskName, sErr)
			} else {
				// Populate WorkReport.Resources to match ProtocolSpec.Resources (preserving legacy 0-resource protocols).
				if pBundle, bErr := stores.Protocols.Export(protoID); bErr == nil && len(pBundle.Spec.Resources) > 0 {
					resUse := make([]nex.ResourceUse, 0, len(pBundle.Spec.Resources))
					for _, lim := range pBundle.Spec.Resources {
						used := uint64(0)
						if lim.Resource == "tokens" {
							used = reportTokenTotal
						}
						if used > lim.Maximum {
							used = lim.Maximum
						}
						resUse = append(resUse, nex.ResourceUse{Resource: lim.Resource, Used: used})
					}
					report.Resources = resUse
				}
				cmd, pErr := stores.Protocols.Prepare(protoID, workerPub.ID(), "worker", scope, "report", sanitizeName(fmt.Sprintf("report-%s-g%d", taskName, gen)), h)
				if pErr != nil {
					ioErr = pErr
				} else {
					cmd.Report = &report
					head, ioErr = stores.Protocols.Apply(protoID, cmd, nex.Sign(workerID, "protocol", cmd), h)
					if ioErr != nil {
						ioErr = fmt.Errorf("nexum ProtocolStore.Apply(report): %w", ioErr)
					}
				}
				releaseStores()
			}
		}
	}

	ls.mu.Lock()
	defer func() {
		// Defensive cleanup only if a panic escaped before explicit unlock.
	}()
	if ioErr != nil {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, ioErr
	}
	rec = ls.state.Tasks[taskName]
	if rec == nil || rec.Generation != snapGen || rec.ProtocolHead != snapHead || rec.Status != snapStatus {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q state changed concurrently during work report", taskName)
	}

	now := m.nowForLineage().UTC()
	rec.AttemptHeight = h + 1
	rec.ProtocolHead = head
	rec.ReportHash = nex.Hash(report)
	rec.ReportOutcome = workOutcome
	rec.ReportSummary = nonEmpty(req.Summary, truncateText(req.Content, 240))
	rec.ReportAttestation = workAtt
	rec.ReportedAt = &now
	if rec.Artifacts == nil {
		rec.Artifacts = make(map[string]nex.ArtifactRef)
	}
	rec.Artifacts[slot] = artRef
	for k, v := range extraTaskArtifacts {
		rec.Artifacts[k] = v
	}
	if len(mergedChildren) > 0 {
		rec.ChildSwarmIDs = mergedChildren
		rec.DelegatedChildSwarmID = ""
		rec.ChildRollupDigests = rollupDigests
	}
	setTaskStatusLocked(rec, TaskStatusReported, now)
	rec.UpdatedAt = now
	ls.state.UpdatedAt = now
	if mem := ls.state.Members[caller]; mem != nil {
		mem.LastActiveAt = now
	}
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	ls.dirtySet.MarkMember(caller)
	if ls.treeTracker != nil {
		ls.treeTracker.ReleaseConcurrentActive(ls.swarmID, callerConvID, taskName)
		ls.treeTracker.touchSubtreeActivity(ls.swarmID, now)
	}
	if m.localActive != nil && callerConvID != "" {
		m.localActive.Release(ls.swarmID, callerConvID, taskName)
	}
	m.releaseAIMDTaskSlot(ls.swarmID, taskName, false)

	// Option C3 PathLeaseMode transition on ReportWork (leaf lock pathLeaseIndex.mu under ls.mu).
	var affectedSwarms []string
	assigneeIsWorktree := false
	if mem := ls.state.Members[caller]; mem != nil && mem.WorkspaceMode == WorkspaceWorktree {
		assigneeIsWorktree = true
	}
	if !assigneeIsWorktree && m.pathIndex != nil {
		leaseMode, _ := NormalizePathLeaseMode(ls.state.PathLeaseMode)
		switch leaseMode {
		case PathLeaseModeDowngradeToReadOnReport:
			affectedSwarms = m.pathIndex.DowngradeWriteToReviewPin(ls.state.SwarmID, taskName)
			m.notifyWorkspaceLeaseChanged(ls.state.SwarmID, ls.state.WorkspaceURIs)
		case PathLeaseModeReleaseOnReport:
			affectedSwarms = m.pathIndex.ReleaseTask(ls.state.SwarmID, taskName)
			m.notifyWorkspaceLeaseChanged(ls.state.SwarmID, ls.state.WorkspaceURIs)
		case PathLeaseModeHoldThroughReview:
			// Hold exclusive write lease through review until settlement.
		}
	}

	// Selective @coordinator wake: wake @coordinator ONLY when no independent witnesses exist,
	// @coordinator is explicitly a required witness, or workOutcome != WorkCompleted.
	mentions := slices.Clone(rec.RequiredWitnesses)
	wakeCoord := len(rec.RequiredWitnesses) == 0 ||
		slices.Contains(rec.RequiredWitnesses, RoleCoordinator) ||
		workOutcome != nex.WorkCompleted
	if wakeCoord && !slices.Contains(mentions, RoleCoordinator) {
		mentions = append(mentions, RoleCoordinator)
	}

	entry, _ := ls.appendBoardLocked(BoardEntry{
		Kind:        BoardKindCommitment,
		Action:      "work_reported",
		Author:      caller,
		Mentions:    mentions,
		TaskName:    taskName,
		Channel:     "task:" + taskName,
		Text:        fmt.Sprintf("Reported %s on task %q (slot=%s, %d bytes): %s", workOutcome, taskName, slot, artRef.Size, rec.ReportSummary),
		ReceiptHash: head,
		Digest:      artRef.Digest,
		Head:        head,
		Meta: map[string]string{
			"outcome": string(workOutcome),
			"slot":    slot,
			"size":    fmt.Sprintf("%d", artRef.Size),
			"channel": "task:" + taskName,
		},
	})
	_ = ls.flushDirtyLocked()
	cp := cloneTask(rec)
	swarmID := ls.state.SwarmID
	var wakes []wakeRequest
	var remoteReviews []*MemberRecord
	for _, wn := range mentions {
		if wn == caller {
			continue
		}
		if wm := ls.state.Members[wn]; wm != nil && wm.State != MemberStateKilled {
			if wm.Transport == TransportComlink {
				remoteReviews = append(remoteReviews, cloneMember(wm))
				continue
			}
			actionHint := fmt.Sprintf("- Review task %q (assignee=@%s, outcome=%s, sha256=%s, %d bytes): %s | Criteria: %s -> call `nex_artifact_read(swarm_id=%q, task_name=%q)` then `nex_witness_review(swarm_id=%q, task_name=%q, dissent=false|true, assessment=\"...\")`.",
				taskName, caller, workOutcome, artRef.Digest, artRef.Size, truncateText(rec.ReportSummary, 160), truncateWakeTaskText(rec.AcceptanceCriteria, maxWakeTaskTextLen), swarmID, taskName, swarmID, taskName)
			if cal := ls.formatSplitCalibrationForWitnessLocked(rec, wn); cal != "" {
				actionHint += cal
			}
			if wn == RoleCoordinator && !slices.Contains(rec.RequiredWitnesses, RoleCoordinator) {
				actionHint = fmt.Sprintf("- Task %q reported %s by @%s (sha256=%s, %d bytes): %s -> inspect and decide via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=..., reason=\"...\")`.",
					taskName, workOutcome, caller, artRef.Digest, artRef.Size, truncateText(rec.ReportSummary, 160), swarmID, taskName)
			}
			wakes = append(wakes, wakeRequest{
				swarmID:      swarmID,
				memberName:   wn,
				convID:       wm.ConversationID,
				modelEnum:    wm.ModelEnum,
				seq:          entry.Seq,
				reason:       fmt.Sprintf("review requested on task %q (digest %.12s)", taskName, artRef.Digest),
				actionPrompt: actionHint,
				urgent:       true, // 50ms urgent handoff to witness
				commitment:   true,
			})
		}
	}
	ls.releaseTaskOpLocked(taskName, opTok, opOwned)
	ls.mu.Unlock()

	if len(affectedSwarms) > 0 {
		m.scheduleDrainWaitingPathsAndDispatch(affectedSwarms)
	}
	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	if len(remoteReviews) > 0 {
		if disp := m.getFederationDispatcher(); disp != nil {
			rawBytes := []byte(req.Content)
			for _, rm := range remoteReviews {
				memCp := rm
				go func() {
					dCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
					defer cancel()
					if err := disp.DispatchRemoteReview(dCtx, swarmID, memCp, cp, artRef.Digest, rawBytes); err != nil {
						log.Printf("[swarm] DispatchRemoteReview(swarm=%s member=%s task=%s): %v", swarmID, memCp.Name, cp.Name, err)
					}
				}()
			}
		}
	}
	return cp, nil
}

// stageContributionSubSlot stores a declared non-primary output slot content-addressed while
// keeping the task in TaskStatusActive so the primary ReportWork commit bundles all staged slots
// into WorkReport.Manifest.Outputs and TaskResult.Artifacts.
func (m *Manager) stageContributionSubSlot(ls *liveSwarm, caller, taskName, slot string, req ReportWorkRequest) (*TaskRecord, error) {
	ls.mu.Lock()
	rec, ok := ls.state.Tasks[taskName]
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	if rec.Status != TaskStatusActive || rec.Lease == nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q is not active (status=%s)", taskName, rec.Status)
	}
	if rec.Assignee != caller {
		ls.mu.Unlock()
		return nil, fmt.Errorf("only leased worker @%s may stage slot %q on task %q (caller=@%s)", rec.Assignee, slot, taskName, caller)
	}
	if !slices.Contains(rec.Outputs, slot) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("slot %q is not declared in task %q outputs (%v)", slot, taskName, rec.Outputs)
	}
	opTok, opOwned, opErr := ls.acquireTaskOpLocked(taskName, 0)
	if opErr != nil {
		ls.mu.Unlock()
		return nil, opErr
	}
	arts := ls.artifacts
	snapGen := rec.Generation
	snapStatus := rec.Status
	ls.mu.Unlock()

	artRef, putErr := arts.Put([]byte(req.Content), req.MediaType)

	ls.mu.Lock()
	if putErr != nil {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, fmt.Errorf("store contribution slot %q: %w", slot, putErr)
	}
	rec = ls.state.Tasks[taskName]
	if rec == nil || rec.Generation != snapGen || rec.Status != snapStatus {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q state changed concurrently while staging slot %q", taskName, slot)
	}
	now := m.nowForLineage().UTC()
	if rec.Artifacts == nil {
		rec.Artifacts = make(map[string]nex.ArtifactRef)
	}
	rec.Artifacts[slot] = artRef
	rec.UpdatedAt = now
	ls.state.UpdatedAt = now
	if mem := ls.state.Members[caller]; mem != nil {
		mem.LastActiveAt = now
	}
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	ls.dirtySet.MarkMember(caller)
	if ls.treeTracker != nil {
		ls.treeTracker.touchSubtreeActivity(ls.swarmID, now)
	}
	summary := nonEmpty(req.Summary, truncateText(req.Content, 160))
	_, _ = ls.appendBoardLocked(BoardEntry{
		Kind:     BoardKindCommitment,
		Action:   "slot_contributed",
		Author:   caller,
		TaskName: taskName,
		Channel:  "task:" + taskName,
		Text:     fmt.Sprintf("Staged contribution slot %q on active task %q (%d bytes): %s", slot, taskName, artRef.Size, summary),
		Digest:   artRef.Digest,
		Meta: map[string]string{
			"silent":  "true",
			"channel": "task:" + taskName,
			"slot":    slot,
			"size":    strconv.FormatUint(artRef.Size, 10),
		},
	})
	_ = ls.flushDirtyLocked()
	cp := cloneTask(rec)
	ls.releaseTaskOpLocked(taskName, opTok, opOwned)
	ls.mu.Unlock()

	m.scheduleActiveConvsSync()
	return cp, nil
}

// WitnessReviewRequest records an independent witness review on a reported task.
type WitnessReviewRequest struct {
	SwarmID             string                    `json:"swarm_id"`
	CallerConvID        string                    `json:"caller_conv_id"`
	TaskName            string                    `json:"task_name"`
	Dissent             bool                      `json:"dissent"`
	Assessment          string                    `json:"assessment"`
	ChallengeAssessment string                    `json:"challenge_assessment,omitempty"`
	Attestation         *nex.ExecutionAttestation `json:"attestation,omitempty"`
}

// WitnessReviewBatchRequest submits multiple independent witness reviews in one call.
type WitnessReviewBatchRequest struct {
	SwarmID      string                 `json:"swarm_id"`
	CallerConvID string                 `json:"caller_conv_id"`
	Reviews      []WitnessReviewRequest `json:"reviews"`
}

// WitnessReviewBatchResult summarizes a batched WitnessReviewBatch call.
type WitnessReviewBatchResult struct {
	Reviewed []*TaskRecord `json:"reviewed"`
	Errors   []string      `json:"errors,omitempty"`
}

func (ls *liveSwarm) witnessReviewLocked(caller string, req WitnessReviewRequest, deferPersist bool) (*TaskRecord, []wakeRequest, []string, []siblingWitnessCancel, error) {
	if req.Attestation != nil && strings.TrimSpace(req.Attestation.MetadataHash) != "" {
		return nil, nil, nil, nil, errors.New("attestation.metadata_hash is server-computed and cannot be supplied by caller")
	}
	taskName := sanitizeName(req.TaskName)
	challengeText := strings.TrimSpace(req.ChallengeAssessment)
	rec, ok := ls.state.Tasks[taskName]
	if !ok {
		return nil, nil, nil, nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	if rec.Status != TaskStatusReported && rec.Status != TaskStatusReviewed {
		return nil, nil, nil, nil, fmt.Errorf("task %q has no reported work to review (status=%s)", taskName, rec.Status)
	}
	if rec.Assignee == caller {
		return nil, nil, nil, nil, fmt.Errorf("nexum independence violation: @%s cannot witness-review its own task %q", caller, taskName)
	}
	if !slices.Contains(rec.RequiredWitnesses, caller) {
		return nil, nil, nil, nil, fmt.Errorf("@%s is not an assigned witness for task %q (witnesses: %v)", caller, taskName, rec.RequiredWitnesses)
	}

	existingIdx := slices.IndexFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == caller })
	if existingIdx >= 0 {
		if challengeText == "" {
			return nil, nil, nil, nil, fmt.Errorf("@%s already submitted a WitnessReview for task %q (gen %d)", caller, taskName, rec.Generation)
		}
		hasApprove := slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return !r.Dissent })
		hasDissent := slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent })
		if !(hasApprove && hasDissent) {
			return nil, nil, nil, nil, fmt.Errorf("challenge_assessment is only permitted on split witness verdicts for task %q", taskName)
		}
		if rec.ChallengeCount >= maxWitnessChallengeExchangesPerGen {
			return nil, nil, nil, nil, fmt.Errorf("witness challenge cap (%d exchange per generation) already reached for task %q (gen %d)", maxWitnessChallengeExchangesPerGen, taskName, rec.Generation)
		}
		now := time.Now().UTC()
		if ls.mgr != nil {
			now = ls.mgr.nowForLineage().UTC()
		}
		rec.Reviews[existingIdx].ChallengeAssessment = challengeText
		rec.ChallengeCount++
		rec.UpdatedAt = now
		ls.state.UpdatedAt = now
		if mem := ls.state.Members[caller]; mem != nil {
			mem.LastActiveAt = now
		}
		ls.dirtySet.MarkMeta()
		ls.dirtySet.MarkTask(taskName)
		ls.dirtySet.MarkMember(caller)
		_, _ = ls.appendBoardLocked(BoardEntry{
			Kind:     BoardKindChat,
			Action:   "witness_challenged",
			Author:   caller,
			TaskName: taskName,
			Channel:  "witness:" + taskName,
			Text:     truncateText(fmt.Sprintf("Witness @%s challenge on split verdict for %q (gen %d): %s", caller, taskName, rec.Generation, challengeText), maxReviewBoardTextLen),
			Meta: map[string]string{
				"silent":    "true",
				"channel":   "witness:" + taskName,
				"challenge": "true",
			},
		})
		if !deferPersist {
			_ = ls.flushDirtyLocked()
		}
		return cloneTask(rec), nil, nil, nil, nil
	}

	if strings.TrimSpace(req.Assessment) == "" {
		return nil, nil, nil, nil, errors.New("assessment is required for witness review")
	}
	if challengeText != "" {
		if rec.ChallengeCount >= maxWitnessChallengeExchangesPerGen {
			return nil, nil, nil, nil, fmt.Errorf("witness challenge cap (%d exchange per generation) already reached for task %q (gen %d)", maxWitnessChallengeExchangesPerGen, taskName, rec.Generation)
		}
		if !slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent != req.Dissent }) {
			return nil, nil, nil, nil, fmt.Errorf("challenge_assessment requires a split witness verdict on task %q", taskName)
		}
	}
	callerMem := ls.state.Members[caller]
	assigneeMem := ls.state.Members[rec.Assignee]
	if callerMem == nil || !ls.isCrossTreeWitnessDisjointLocked(caller, callerMem.PublicID, callerMem.ConversationID, assigneeMem) {
		return nil, nil, nil, nil, fmt.Errorf("nexum independence violation: witness @%s overlaps worker or ancestor identity (PublicID/ConversationID) on task %q", caller, taskName)
	}

	opTok, opOwned, opErr := ls.acquireTaskOpLocked(taskName, 0)
	if opErr != nil {
		return nil, nil, nil, nil, opErr
	}
	defer ls.releaseTaskOpLocked(taskName, opTok, opOwned)

	witVault := ls.memberVaultLocked(caller)
	if witVault == nil {
		return nil, nil, nil, nil, fmt.Errorf("witness @%s keyvault missing", caller)
	}
	witPub, ok, err := witVault.PublicKey(caller)
	if err != nil || !ok {
		return nil, nil, nil, nil, fmt.Errorf("witness @%s identity missing", caller)
	}

	h := rec.AttemptHeight
	if h >= rec.ReturnByHeight {
		h = rec.ReturnByHeight - 1
	}
	grantID := "witness-" + sanitizeName(caller)
	assessHash := nex.Hash(req.Assessment)
	revAtt := buildExecutionAttestation(callerMem, req.Attestation)
	protoID := rec.ProtocolID
	scope := rec.Scope
	gen := rec.Generation
	reportHash := rec.ReportHash
	snapGen := rec.Generation
	snapHead := rec.ProtocolHead
	snapStatus := rec.Status

	// Release ls.mu strictly for pure Nexum I/O while inFlightOps[taskName] serializes this task.
	ls.mu.Unlock()
	var head string
	var ioErr error
	stores, _, releaseStores, sErr := ls.mgr.acquireSwarmStores(ls)
	if sErr != nil {
		ioErr = fmt.Errorf("acquire swarm stores for review %q: %w", taskName, sErr)
	} else {
		cmd, pErr := stores.Protocols.Prepare(protoID, witPub.ID(), grantID, scope, "review", sanitizeName(fmt.Sprintf("review-%s-%s-g%d", taskName, caller, gen)), h)
		if pErr != nil {
			ioErr = pErr
		} else {
			cmd.Review = &nex.WitnessReview{
				ReportHash:     reportHash,
				AssessmentHash: assessHash,
				Dissent:        req.Dissent,
				Attestation:    revAtt,
			}
			sig, sErr := witVault.SignDomain(caller, "protocol", cmd)
			if sErr != nil {
				ioErr = fmt.Errorf("sign WitnessReview for @%s: %w", caller, sErr)
			} else {
				head, ioErr = stores.Protocols.Apply(protoID, cmd, sig, h)
				if ioErr != nil {
					ioErr = fmt.Errorf("nexum ProtocolStore.Apply(review): %w", ioErr)
				}
			}
		}
		releaseStores()
	}
	ls.mu.Lock()
	if ioErr != nil {
		return nil, nil, nil, nil, ioErr
	}
	rec = ls.state.Tasks[taskName]
	if rec == nil || rec.Generation != snapGen || rec.ProtocolHead != snapHead || rec.Status != snapStatus {
		return nil, nil, nil, nil, fmt.Errorf("task %q state changed concurrently during witness review", taskName)
	}

	now := time.Now().UTC()
	if ls.mgr != nil {
		now = ls.mgr.nowForLineage().UTC()
	}
	hadPriorBlockingDissent := isBlockingDissentPolicy(rec.DissentPolicy) && slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent })

	rec.AttemptHeight = h + 1
	rec.ProtocolHead = head
	rec.Reviews = append(rec.Reviews, ReviewRecord{
		Witness:             caller,
		WitnessID:           witPub.ID(),
		Dissent:             req.Dissent,
		Assessment:          req.Assessment,
		ChallengeAssessment: challengeText,
		AssessmentHash:      assessHash,
		Attestation:         revAtt,
		ReceiptHash:         head,
		Timestamp:           now,
	})
	if challengeText != "" {
		rec.ChallengeCount++
	}

	// Multi-witness resolution rules:
	// - Under dissent_policy="block": Nexum requires ALL RequiredWitnesses before resolve.
	// - Under dissent_policy="block_fast": Nexum permits immediate reject/breach on the FIRST
	//   required witness dissent without waiting for slower sibling witnesses (accept still requires all).
	allReviewed := allRequiredWitnessesReviewed(rec)
	isBlockPolicy := isBlockingDissentPolicy(rec.DissentPolicy)
	blockingDissent := req.Dissent && isBlockPolicy
	anyBlockingDissent := isBlockPolicy && slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent })
	fastRejectReady := isFastRejectReady(rec)
	if allReviewed || fastRejectReady {
		setTaskStatusLocked(rec, TaskStatusReviewed, now)
	}
	readyForCoord := allReviewed || blockingDissent

	// Detect split verdicts (approver + dissenter) for gen-2 witness calibration and witness:<task> thread.
	hasApprove := false
	hasDissent := false
	var splitApprovers []string
	var splitDissents []string
	for _, r := range rec.Reviews {
		if r.Dissent {
			hasDissent = true
			splitDissents = append(splitDissents, fmt.Sprintf("@%s: %s", r.Witness, truncateText(r.Assessment, 160)))
		} else {
			hasApprove = true
			splitApprovers = append(splitApprovers, r.Witness)
		}
	}
	isSplit := hasApprove && hasDissent
	if isSplit {
		rec.PriorSplitCalibration = truncateText(strings.Join(splitDissents, "; "), 400)
		rec.PriorSplitApprovers = splitApprovers
		rec.PriorSplitGeneration = rec.Generation
	}
	firstBlockFastDissent := req.Dissent && rec.DissentPolicy == "block_fast" && !hadPriorBlockingDissent

	rec.UpdatedAt = now
	ls.state.UpdatedAt = now
	if mem := ls.state.Members[caller]; mem != nil {
		mem.LastActiveAt = now
		mem.ReviewsCompleted++
		if mem.ReviewsCompleted >= VerifierRotationThreshold {
			mem.NeedsRotation = true
		}
		if ls.mgr != nil && ls.mgr.latencyTracker != nil && rec.ReportedAt != nil && !rec.ReportedAt.IsZero() {
			if dur := now.Sub(*rec.ReportedAt); dur > 0 {
				fam := nonEmpty(mem.ModelFamily, inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested))
				ls.mgr.latencyTracker.Record(fam, dur)
			}
		}
		if ls.treeTracker != nil {
			poolID := ls.swarmID
			if mem.Inherited && ls.state.Lineage != nil && ls.state.Lineage.VerifierPoolSwarmID != "" {
				poolID = ls.state.Lineage.VerifierPoolSwarmID
			}
			ls.treeTracker.IncrementPoolVerifierCompleted(poolID, caller)
		}
	}
	if ls.treeTracker != nil {
		ls.treeTracker.touchSubtreeActivity(ls.swarmID, now)
	}
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	ls.dirtySet.MarkMember(caller)

	verdictLabel := "APPROVED"
	if req.Dissent {
		verdictLabel = "DISSENTED (blocking)"
		if !isBlockPolicy {
			verdictLabel = "DISSENTED (recorded)"
		} else if rec.DissentPolicy == "block_fast" && !allReviewed {
			verdictLabel = "DISSENTED (block_fast)"
		}
	}
	// Only @mention @coordinator when manual settlement needs it (avoid inflating coordinator unread counts under AutoSettle).
	var mentions []string
	if readyForCoord && !ls.state.AutoSettle {
		mentions = append(mentions, RoleCoordinator)
	}
	if allReviewed && !anyBlockingDissent && rec.Assignee != "" {
		mentions = append(mentions, rec.Assignee)
	}
	boardText := truncateText(fmt.Sprintf("Witness @%s %s on task %q (%d/%d reviewed): %s",
		caller, verdictLabel, taskName, len(rec.Reviews), len(rec.RequiredWitnesses), req.Assessment), maxReviewBoardTextLen)
	entry, _ := ls.appendBoardLocked(BoardEntry{
		Kind:        BoardKindCommitment,
		Action:      "witness_reviewed",
		Author:      caller,
		Mentions:    mentions,
		TaskName:    taskName,
		Channel:     "task:" + taskName,
		Text:        boardText,
		ReceiptHash: head,
		Head:        head,
		Meta: map[string]string{
			"dissent":      fmt.Sprintf("%t", req.Dissent),
			"all_reviewed": fmt.Sprintf("%t", allReviewed),
			"channel":      "task:" + taskName,
		},
	})

	// Post ONE silent:true witness:<task> summary on first block_fast dissent or split verdict
	// so sibling witnesses receive dissent defects passively without wake storms.
	if firstBlockFastDissent || isSplit {
		wtText := fmt.Sprintf("Witness thread for %q (gen %d): @%s %s — %s",
			taskName, rec.Generation, caller, verdictLabel, truncateText(req.Assessment, 240))
		if isSplit && len(splitDissents) > 0 {
			wtText = fmt.Sprintf("Split verdict on %q (gen %d, approvers=%v): %s",
				taskName, rec.Generation, splitApprovers, strings.Join(splitDissents, "; "))
		}
		if challengeText != "" {
			wtText += " | Challenge: " + truncateText(challengeText, 140)
		}
		_, _ = ls.appendBoardLocked(BoardEntry{
			Kind:     BoardKindChat,
			Action:   "witness_thread",
			Author:   caller,
			TaskName: taskName,
			Channel:  "witness:" + taskName,
			Text:     truncateText(wtText, maxReviewBoardTextLen),
			Meta: map[string]string{
				"silent":     "true",
				"channel":    "witness:" + taskName,
				"split":      fmt.Sprintf("%t", isSplit),
				"block_fast": fmt.Sprintf("%t", firstBlockFastDissent),
			},
		})
	}

	// Collect unreviewed sibling witnesses for safe post-unlock early-cancel / supersede notice on first block_fast dissent.
	var siblingCancels []siblingWitnessCancel
	if firstBlockFastDissent && !allReviewed {
		for _, wn := range rec.RequiredWitnesses {
			if wn == caller || slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == wn }) {
				continue
			}
			if wm := ls.state.Members[wn]; wm != nil && wm.State != MemberStateKilled && wm.ConversationID != "" {
				siblingCancels = append(siblingCancels, siblingWitnessCancel{
					swarmID:    ls.state.SwarmID,
					memberName: wn,
					convID:     wm.ConversationID,
					modelEnum:  wm.ModelEnum,
					taskName:   taskName,
					generation: rec.Generation,
					dissenter:  caller,
					seq:        entry.Seq,
				})
			}
		}
	}

	// Autonomous Nexum settlement (AutoSettle=true): settle reviewed tasks directly
	// using @coordinator's Ed25519 key in vault, inheriting opTok seamlessly.
	if ls.state.AutoSettle {
		if !allReviewed && !fastRejectReady {
			if !deferPersist {
				_ = ls.flushDirtyLocked()
			}
			return cloneTask(rec), nil, nil, siblingCancels, nil
		}
		if !anyBlockingDissent {
			resolvedRec, _, resWakes, resAffected, resErr := ls.resolveTaskLocked(RoleCoordinator, ResolveTaskRequest{
				SwarmID:     ls.state.SwarmID,
				TaskName:    taskName,
				Outcome:     "accept",
				Reason:      "auto-settled on unanimous verified witness approval",
				AutoSettled: true,
			}, false, false, deferPersist, opTok)
			if resErr == nil {
				if ls.allTasksTerminalLocked() {
					if coordMem := ls.state.Members[RoleCoordinator]; coordMem != nil && coordMem.State != MemberStateKilled && coordMem.ConversationID != "" {
						resWakes = append(resWakes, wakeRequest{
							swarmID:      ls.state.SwarmID,
							memberName:   RoleCoordinator,
							convID:       coordMem.ConversationID,
							modelEnum:    coordMem.ModelEnum,
							seq:          ls.state.BoardSeq,
							reason:       fmt.Sprintf("all %d/%d tasks auto-settled", len(ls.state.TaskOrder), len(ls.state.TaskOrder)),
							actionPrompt: fmt.Sprintf("- SWARM COMPLETE: all %d tasks are now terminal (latest auto-accepted: %q). Inspect outputs and close via `nex_worker_manage(action=\"finish\", status=\"completed\", kill_members=true)`.", len(ls.state.TaskOrder), taskName),
							urgent:       true,
							commitment:   true,
						})
					}
				}
				return resolvedRec, resWakes, resAffected, siblingCancels, nil
			}
			// Fall through to urgent coordinator wake on unexpected resolution error.
		} else {
			maxRework := ls.state.MaxAutoRework
			if maxRework <= 0 {
				maxRework = 2
			}
			if int(rec.Generation) <= maxRework {
				escNote := ""
				if ls.state.AutoEscalate && rec.Assignee != "" {
					if newLabel, escalated := ls.escalateMemberLocked(rec.Assignee, fmt.Sprintf("blocking witness dissent on %q (gen %d->%d)", taskName, rec.Generation, rec.Generation+1)); escalated {
						escNote = fmt.Sprintf(" [auto-escalated @%s -> %s]", rec.Assignee, newLabel)
						ls.dirtySet.MarkMember(rec.Assignee)
					}
				}
				reclaimedRec, _, resWakes, resAffected, resErr := ls.resolveTaskLocked(RoleCoordinator, ResolveTaskRequest{
					SwarmID:     ls.state.SwarmID,
					TaskName:    taskName,
					Outcome:     "reject",
					Reason:      fmt.Sprintf("auto-rework gen %d->%d after blocking witness dissent%s", rec.Generation, rec.Generation+1, escNote),
					AutoReclaim: true,
					AutoSettled: true,
				}, false, false, deferPersist, opTok)
				if resErr == nil {
					return reclaimedRec, resWakes, resAffected, siblingCancels, nil
				}
			} else if ls.mgr != nil {
				// Rework budget exhausted even after escalation: surface a real human blocker.
				evID := fmt.Sprintf("rework-exhausted-%s-g%d-%d", taskName, rec.Generation, ls.state.BoardSeq)
				summary := fmt.Sprintf("Task %q exhausted max_auto_rework=%d after blocking dissent from @%s", taskName, maxRework, caller)
				ls.state.Attention = append(ls.state.Attention, AttentionEvent{
					ID:         evID,
					Timestamp:  now,
					MemberName: rec.Assignee,
					Kind:       "rework_exhausted",
					Summary:    summary,
					Detail:     truncateText(req.Assessment, 400),
					Pending:    true,
				})
				if len(ls.state.Attention) > maxAttentionEvents {
					ls.state.Attention = ls.state.Attention[len(ls.state.Attention)-maxAttentionEvents:]
				}
				ls.mgr.notifyEscalation(EscalationEvent{
					SwarmID:    ls.state.SwarmID,
					EventID:    evID,
					Kind:       "rework_exhausted",
					MemberName: rec.Assignee,
					TaskName:   taskName,
					Summary:    summary,
					Detail:     truncateText(req.Assessment, 400),
				})
			}
		}
	}

	if !deferPersist {
		_ = ls.flushDirtyLocked()
	}

	// Never wake rec.Assignee prematurely on dissent (causes status=reviewed errors before coordinator rejects).
	// Wake @coordinator when all RequiredWitnesses have reviewed OR on early blocking dissent escalation.
	var wakes []wakeRequest
	if readyForCoord && caller != RoleCoordinator {
		if coordMem := ls.state.Members[RoleCoordinator]; coordMem != nil && coordMem.State != MemberStateKilled && coordMem.ConversationID != "" {
			var actionHint string
			urgentWake := false
			switch {
			case fastRejectReady && !allReviewed:
				urgentWake = true
				prefix := "BLOCK_FAST DISSENT"
				if ls.state.AutoSettle {
					prefix = fmt.Sprintf("ESCALATED BLOCK_FAST DISSENT (exceeded max_auto_rework=%d)", ls.state.MaxAutoRework)
				}
				actionHint = fmt.Sprintf("- %s on %q (gen=%d, %d/%d reviewed; @%s dissented under block_fast): %s -> resolve immediately via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"reject\", auto_reclaim=true, reason=\"...\")` (no need to wait for remaining witnesses).",
					prefix, taskName, rec.Generation, len(rec.Reviews), len(rec.RequiredWitnesses), caller, truncateText(req.Assessment, 180), ls.state.SwarmID, taskName)
			case allReviewed && anyBlockingDissent:
				urgentWake = true
				prefix := "BLOCKING DISSENT"
				if ls.state.AutoSettle {
					prefix = fmt.Sprintf("ESCALATED BLOCKING DISSENT (exceeded max_auto_rework=%d)", ls.state.MaxAutoRework)
				}
				actionHint = fmt.Sprintf("- %s on %q (gen=%d, %d/%d witness reviews complete; latest @%s %s): %s -> resolve via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"reject\", auto_reclaim=true, reason=\"...\")`.",
					prefix, taskName, rec.Generation, len(rec.Reviews), len(rec.RequiredWitnesses), caller, verdictLabel, truncateText(req.Assessment, 180), ls.state.SwarmID, taskName)
			case allReviewed:
				actionHint = fmt.Sprintf("- Task %q ready to finalize (%d/%d witness reviews complete, latest @%s APPROVED) -> resolve via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"accept\", reason=\"...\")` (or batch `accept_all_reviewed=true`).",
					taskName, len(rec.Reviews), len(rec.RequiredWitnesses), caller, ls.state.SwarmID, taskName)
			default: // blockingDissent && !allReviewed (dissent_policy="block")
				urgentWake = true
				missing := missingRequiredWitnesses(rec)
				actionHint = fmt.Sprintf("- EARLY BLOCKING DISSENT by @%s on %q (gen=%d, %d/%d reviewed; still awaiting %s): %s -> wait for remaining witness(es) before `nex_task_resolve(swarm_id=%q, outcome=\"reject\")` (Nexum requires all RequiredWitnesses before resolve), or abort early via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"incomplete\", reason=\"...\")`.",
					caller, taskName, rec.Generation, len(rec.Reviews), len(rec.RequiredWitnesses), strings.Join(missing, ", "), truncateText(req.Assessment, 160), ls.state.SwarmID, ls.state.SwarmID, taskName)
			}
			wakes = append(wakes, wakeRequest{
				swarmID:      ls.state.SwarmID,
				memberName:   RoleCoordinator,
				convID:       coordMem.ConversationID,
				modelEnum:    coordMem.ModelEnum,
				seq:          entry.Seq,
				reason:       fmt.Sprintf("witness @%s %s on task %q", caller, verdictLabel, taskName),
				actionPrompt: actionHint,
				urgent:       urgentWake,  // 50ms urgent escalation on blocking dissent
				fanIn:        !urgentWake, // 800ms fan-in debounce coalescing multi-task approval bursts
				commitment:   true,
			})
		}
	}
	return cloneTask(rec), wakes, nil, siblingCancels, nil
}

// WitnessReview signs a Nexum WitnessReview as the caller's persistent identity.
// Flips status to TaskStatusReviewed and wakes @coordinator (or auto-settles under AutoSettle=true)
// only when all RequiredWitnesses have reviewed or on blocking dissent.
func (m *Manager) WitnessReview(req WitnessReviewRequest) (*TaskRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	ls.mu.Lock()
	cp, wakes, affectedSwarms, siblingCancels, err := ls.witnessReviewLocked(caller, req, false)
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if err != nil {
		return nil, err
	}
	if len(siblingCancels) > 0 {
		m.executeSiblingWitnessCancels(siblingCancels)
	}
	if len(affectedSwarms) > 0 {
		m.scheduleDrainWaitingPathsAndDispatch(affectedSwarms)
	}
	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	return cp, nil
}

// WitnessReviewBatch commits multiple signed WitnessReviews in one batched pass with a single
// state persistence, optional AutoSettle/AutoDispatch, and coalesced coordinator wakes.
func (m *Manager) WitnessReviewBatch(req WitnessReviewBatchRequest) (*WitnessReviewBatchResult, error) {
	if len(req.Reviews) == 0 {
		return nil, errors.New("at least one review is required")
	}
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}

	res := &WitnessReviewBatchResult{Reviewed: make([]*TaskRecord, 0, len(req.Reviews))}
	var wakes []wakeRequest
	var affectedSwarms []string
	var siblingCancels []siblingWitnessCancel

	ls.mu.Lock()
	for _, r := range req.Reviews {
		cp, wks, aff, cancels, rErr := ls.witnessReviewLocked(caller, r, true)
		if rErr != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("%s: %v", r.TaskName, rErr))
			continue
		}
		res.Reviewed = append(res.Reviewed, cp)
		wakes = append(wakes, wks...)
		affectedSwarms = append(affectedSwarms, aff...)
		siblingCancels = append(siblingCancels, cancels...)
	}
	if len(res.Reviewed) > 0 {
		_ = ls.flushDirtyLocked()
	}
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)

	if len(siblingCancels) > 0 {
		m.executeSiblingWitnessCancels(siblingCancels)
	}
	if len(affectedSwarms) > 0 {
		m.scheduleDrainWaitingPathsAndDispatch(affectedSwarms)
	}
	if len(res.Reviewed) > 0 {
		m.scheduleActiveConvsSync()
	}
	// Coalesce coordinator wakes into one event while dispatching worker/integrator wakes directly.
	var coordWakes []wakeRequest
	for _, wk := range wakes {
		if wk.memberName == RoleCoordinator {
			coordWakes = append(coordWakes, wk)
		} else {
			m.waker.ScheduleEvent(wk)
		}
	}
	if len(coordWakes) == 1 {
		m.waker.ScheduleEvent(coordWakes[0])
	} else if len(coordWakes) > 1 {
		merged := coordWakes[0]
		var reasons []string
		var prompts []string
		for _, wk := range coordWakes {
			if wk.seq > merged.seq {
				merged.seq = wk.seq
			}
			if wk.urgent {
				merged.urgent = true
				merged.fanIn = false
			}
			if wk.reason != "" && !slices.Contains(reasons, wk.reason) {
				reasons = append(reasons, wk.reason)
			}
			if wk.actionPrompt != "" && !slices.Contains(prompts, wk.actionPrompt) {
				prompts = append(prompts, wk.actionPrompt)
			}
		}
		merged.reason = strings.Join(reasons, "; ")
		merged.actionPrompt = strings.Join(prompts, "\n")
		m.waker.ScheduleEvent(merged)
	}
	return res, nil
}

// ActiveTasksForMember returns names of TaskStatusActive tasks currently leased to caller.
func (m *Manager) ActiveTasksForMember(swarmID, callerConvID string) []string {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	var active []string
	for _, tn := range ls.state.TaskOrder {
		t := ls.state.Tasks[tn]
		if t != nil && t.Status == TaskStatusActive && t.Assignee == caller {
			active = append(active, tn)
		}
	}
	return active
}

// PendingReviewsForMember returns names of reported/partially-reviewed tasks currently awaiting caller's WitnessReview.
func (m *Manager) PendingReviewsForMember(swarmID, callerConvID string) []string {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	var pending []string
	for _, tn := range ls.state.TaskOrder {
		t := ls.state.Tasks[tn]
		if t == nil {
			continue
		}
		if (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) && slices.Contains(t.RequiredWitnesses, caller) {
			if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == caller }) {
				pending = append(pending, tn)
			}
		}
	}
	return pending
}

// ResolveTaskRequest finalizes a reported & reviewed task (accept | reject | breach)
// or closes it honestly as incomplete, with optional atomic AutoReclaim/ReassignTo on reject.
type ResolveTaskRequest struct {
	SwarmID      string `json:"swarm_id"`
	CallerConvID string `json:"caller_conv_id"`
	TaskName     string `json:"task_name"`
	Outcome      string `json:"outcome"` // accept | reject | breach | incomplete
	Reason       string `json:"reason"`
	PartialNote  string `json:"partial_content,omitempty"` // optional partial artifact for incomplete closeout
	AutoReclaim  bool   `json:"auto_reclaim,omitempty"`    // when reject, atomically claim gen+1 and wake assignee
	ReassignTo   string `json:"reassign_to,omitempty"`     // optional new assignee when AutoReclaim is true
	WakeAssignee bool   `json:"wake_assignee,omitempty"`   // when reject without AutoReclaim, optionally notify assignee
	AutoSettled  bool   `json:"-"`                         // internal marker for engine auto-settlement board metadata
}

// ResolveTasksBatchRequest finalizes multiple tasks in one batched operation (and/or all clean reviewed tasks).
type ResolveTasksBatchRequest struct {
	SwarmID           string               `json:"swarm_id"`
	CallerConvID      string               `json:"caller_conv_id"`
	Tasks             []ResolveTaskRequest `json:"tasks,omitempty"`
	AcceptAllReviewed bool                 `json:"accept_all_reviewed,omitempty"`
	Reason            string               `json:"reason,omitempty"`
}

// ResolveBatchResult summarizes a ResolveTasksBatch call.
type ResolveBatchResult struct {
	Resolved      []*TaskRecord `json:"resolved"`
	UnlockedTasks []string      `json:"unlocked_tasks,omitempty"`
	Errors        []string      `json:"errors,omitempty"`
}

func (ls *liveSwarm) resolveTaskLocked(caller string, req ResolveTaskRequest, deferUnlock, deferBoard, deferPersist bool, inheritedOpTok uint64) (cp *TaskRecord, unlocked []string, wakes []wakeRequest, affectedSwarms []string, err error) {
	taskName := sanitizeName(req.TaskName)
	outcome := strings.ToLower(strings.TrimSpace(req.Outcome))

	rec, ok := ls.state.Tasks[taskName]
	if !ok {
		return nil, nil, nil, nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	if rec.Lease == nil || rec.ProtocolID == "" {
		return nil, nil, nil, nil, fmt.Errorf("task %q has no active lease to resolve", taskName)
	}
	if outcome != "incomplete" {
		if outcome != "accept" && outcome != "reject" && outcome != "breach" {
			return nil, nil, nil, nil, fmt.Errorf("invalid resolve outcome %q (want accept, reject, breach, or incomplete)", req.Outcome)
		}
		if rec.ReportHash == "" {
			return nil, nil, nil, nil, fmt.Errorf("task %q has no WorkReport yet (use outcome=incomplete to close without a report)", taskName)
		}
	}

	opTok, opOwned, opErr := ls.acquireTaskOpLocked(taskName, inheritedOpTok)
	if opErr != nil {
		return nil, nil, nil, nil, opErr
	}
	defer ls.releaseTaskOpLocked(taskName, opTok, opOwned)

	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return nil, nil, nil, nil, errors.New("coordinator identity missing")
	}
	priorAssignee := rec.Assignee
	workerID, workerPub, ok, err := ls.vault.Identity(priorAssignee)
	if err != nil || !ok {
		return nil, nil, nil, nil, fmt.Errorf("worker @%s identity missing", priorAssignee)
	}

	// Pre-validate AutoReclaim target & independent witnesses BEFORE committing resolve+return in Nexum.
	var autoReclaimAssignee string
	var autoReclaimWitnesses []string
	if outcome == "reject" && req.AutoReclaim {
		autoReclaimAssignee = normalizeMemberName(req.ReassignTo)
		if autoReclaimAssignee == "" {
			autoReclaimAssignee = priorAssignee
		}
		am, exists := ls.state.Members[autoReclaimAssignee]
		if !exists {
			return nil, nil, nil, nil, fmt.Errorf("auto_reclaim assignee @%s not found", autoReclaimAssignee)
		}
		if am.State == MemberStateKilled {
			return nil, nil, nil, nil, fmt.Errorf("auto_reclaim assignee @%s is killed", autoReclaimAssignee)
		}
		if _, _, hasID, idErr := ls.vault.Identity(autoReclaimAssignee); idErr != nil || !hasID {
			return nil, nil, nil, nil, fmt.Errorf("auto_reclaim assignee @%s identity missing", autoReclaimAssignee)
		}
		for _, wn := range rec.RequiredWitnesses {
			if wn != autoReclaimAssignee {
				if wm := ls.state.Members[wn]; wm != nil && wm.State != MemberStateKilled {
					autoReclaimWitnesses = append(autoReclaimWitnesses, wn)
				}
			}
		}
		if len(autoReclaimWitnesses) == 0 {
			autoReclaimWitnesses = ls.selectWitnessesLocked(&TaskRecord{}, autoReclaimAssignee, ClaimTaskRequest{})
		}
		if slices.Contains(autoReclaimWitnesses, autoReclaimAssignee) {
			return nil, nil, nil, nil, fmt.Errorf("auto_reclaim cannot satisfy Nexum witness independence for assignee @%s", autoReclaimAssignee)
		}
	}

	// Snapshot inputs for pure Nexum/Artifact I/O outside ls.mu.
	protoID := rec.ProtocolID
	scope := rec.Scope
	gen := rec.Generation
	taskID := rec.TaskID
	leaseCopy := *rec.Lease
	reportHash := rec.ReportHash
	attemptH := rec.AttemptHeight
	returnByH := rec.ReturnByHeight
	outputsCopy := slices.Clone(rec.Outputs)
	failOutputsCopy := slices.Clone(rec.FailureOutputs)
	artifactsCopy := make(map[string]nex.ArtifactRef, len(rec.Artifacts))
	for k, v := range rec.Artifacts {
		artifactsCopy[k] = v
	}
	primaryDigestSnap, _, _ := primaryTaskArtifact(rec)
	artsStore := ls.artifacts
	vault := ls.vault
	snapGen := rec.Generation
	snapHead := rec.ProtocolHead
	snapStatus := rec.Status

	ls.mu.Unlock()

	var finalHead string
	var finalizeH uint64
	var incompleteObligations []string
	var addedPartialSlot string
	var addedPartialRef nex.ArtifactRef
	var result nex.TaskResult
	var ioErr error

	stores, _, releaseStores, sErr := ls.mgr.acquireSwarmStores(ls)
	if sErr != nil {
		ioErr = fmt.Errorf("acquire swarm stores for resolve %q: %w", taskName, sErr)
	} else {
		func() {
			defer releaseStores()
			if outcome == "incomplete" {
				finalizeH = returnByH
				var arts []nex.NamedArtifact
				var ev []string
				slotKeys := make([]string, 0, len(artifactsCopy))
				for k := range artifactsCopy {
					slotKeys = append(slotKeys, k)
				}
				sort.Strings(slotKeys)
				for _, slot := range slotKeys {
					ref := artifactsCopy[slot]
					arts = append(arts, nex.NamedArtifact{Name: slot, Ref: ref})
					ev = append(ev, ref.Digest)
				}
				if len(arts) == 0 && strings.TrimSpace(req.PartialNote) != "" {
					ref, putErr := artsStore.Put([]byte(req.PartialNote), "text/markdown")
					if putErr != nil {
						ioErr = putErr
						return
					}
					slot := "partial"
					if len(failOutputsCopy) > 0 {
						slot = failOutputsCopy[0]
					}
					addedPartialSlot = slot
					addedPartialRef = ref
					arts = append(arts, nex.NamedArtifact{Name: slot, Ref: ref})
					ev = append(ev, ref.Digest)
				}
				incPayload := &nex.IncompleteReturn{
					ReasonHash: nex.Hash(nonEmpty(req.Reason, "closed incomplete at deadline")),
					Evidence:   ev,
					Artifacts:  arts,
				}
				transView, tErr := stores.Protocols.Transact(protoID, finalizeH, func(view nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
					cmd := nex.ProtocolCommand{
						ProtocolID: protoID,
						Head:       view.Head,
						Actor:      coordPub.ID(),
						GrantID:    "owner",
						Scope:      scope,
						Action:     "incomplete",
						RequestID:  sanitizeName(fmt.Sprintf("incomplete-%s-g%d", taskName, gen)),
						Height:     finalizeH,
						Incomplete: incPayload,
					}
					return cmd, nex.Sign(coordID, "protocol", cmd), true, nil
				})
				if tErr != nil {
					ioErr = fmt.Errorf("nexum ProtocolStore.Transact(incomplete): %w", tErr)
					return
				}
				finalHead = transView.Head
				if transView.Incomplete != nil {
					incompleteObligations = slices.Clone(transView.Incomplete.MissingObligations)
				} else if pView, vErr := stores.Protocols.View(protoID); vErr == nil && pView.Incomplete != nil {
					incompleteObligations = slices.Clone(pView.Incomplete.MissingObligations)
				}
			} else {
				h := attemptH
				if h >= returnByH {
					h = returnByH - 1
				}
				resPayload := &nex.Resolution{
					ReportHash: reportHash,
					Outcome:    outcome,
					ReasonHash: nex.Hash(nonEmpty(req.Reason, "coordinator resolution")),
				}
				targetSlots := outputsCopy
				disposition := "continue"
				if outcome != "accept" {
					targetSlots = failOutputsCopy
					disposition = "retry"
				}
				evDigests := make([]string, 0, len(artifactsCopy))
				for _, ref := range artifactsCopy {
					evDigests = append(evDigests, ref.Digest)
				}
				sort.Strings(evDigests)

				var retArts []nex.ReturnArtifact
				for _, slot := range targetSlots {
					d := primaryDigestSnap
					if ref, exists := artifactsCopy[slot]; exists {
						d = ref.Digest
					}
					if d != "" {
						restrict := "Verify SHA-256 digest before downstream reuse"
						if outcome != "accept" {
							restrict = "Rejected attempt partial evidence only"
						}
						retArts = append(retArts, nex.ReturnArtifact{
							ID:                slot,
							Commitment:        d,
							ReuseRestrictions: restrict,
						})
					}
				}
				transView, tErr := stores.Protocols.Transact(protoID, h,
					func(view nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
						cmd := nex.ProtocolCommand{
							ProtocolID: protoID,
							Head:       view.Head,
							Actor:      coordPub.ID(),
							GrantID:    "owner",
							Scope:      scope,
							Action:     "resolve",
							RequestID:  sanitizeName(fmt.Sprintf("resolve-%s-g%d", taskName, gen)),
							Height:     h,
							Resolution: resPayload,
						}
						return cmd, nex.Sign(coordID, "protocol", cmd), true, nil
					},
					func(view nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
						mergedEv := slices.Clone(evDigests)
						var retResources []nex.ResourceUse
						if view.Report != nil {
							for _, d := range view.Report.Evidence {
								if d != "" && !slices.Contains(mergedEv, d) {
									mergedEv = append(mergedEv, d)
								}
							}
							retResources = slices.Clone(view.Report.Resources)
						}
						mergedEv = sortUniqueStrings(mergedEv)
						cmd := nex.ProtocolCommand{
							ProtocolID: protoID,
							Head:       view.Head,
							Actor:      workerPub.ID(),
							GrantID:    "worker",
							Scope:      scope,
							Action:     "return",
							RequestID:  sanitizeName(fmt.Sprintf("return-%s-g%d", taskName, gen)),
							Height:     h,
							Return: &nex.ReturnManifest{
								ResolutionHash:  nex.Hash(resPayload),
								ReviewsHash:     nex.Hash(view.Reviews),
								Evidence:        mergedEv,
								Artifacts:       retArts,
								Resources:       retResources,
								Uncertainty:     truncateText(nonEmpty(req.Reason, "resolved under Nectere Nexum Swarm"), 180),
								SafeAssumptions: []string{"Executed under Nectere Two-Plane Nexum kernel"},
								Disposition:     disposition,
							},
						}
						return cmd, nex.Sign(workerID, "protocol", cmd), true, nil
					},
				)
				if tErr != nil {
					ioErr = fmt.Errorf("nexum ProtocolStore.Transact(resolve+return): %w", tErr)
					return
				}
				finalHead = transView.Head
				finalizeH = h
			}

			var fErr error
			result, fErr = stores.Coordination.Finalize(leaseCopy, finalHead, finalizeH)
			if fErr != nil {
				ioErr = fmt.Errorf("nexum CoordinationStore.Finalize(%q): %w", taskName, fErr)
				return
			}
			if claimReq, claimSig, ok := vault.Claim(protoID); ok {
				handoff, hErr := stores.Coordination.ExportHandoffRaw(claimReq, claimSig)
				if hErr != nil {
					ioErr = fmt.Errorf("nexum ExportHandoffRaw(%q): %w", taskName, hErr)
					return
				}
				if handoff.Task.ID() != taskID || nex.Hash(handoff.Result) != nex.Hash(result) {
					ioErr = fmt.Errorf("nexum ExportHandoffRaw(%q) pin mismatch", taskName)
					return
				}
			}
		}()
	}

	ls.mu.Lock()
	if ioErr != nil {
		return nil, nil, nil, nil, ioErr
	}
	rec = ls.state.Tasks[taskName]
	if rec == nil || rec.Generation != snapGen || rec.ProtocolHead != snapHead || rec.Status != snapStatus {
		return nil, nil, nil, nil, fmt.Errorf("task %q state changed concurrently during resolve", taskName)
	}
	if addedPartialSlot != "" {
		if rec.Artifacts == nil {
			rec.Artifacts = make(map[string]nex.ArtifactRef)
		}
		rec.Artifacts[addedPartialSlot] = addedPartialRef
	}

	// Capture witness dissent summaries before potential AutoReclaim clears rec.Reviews.
	var dissentNotes []string
	for _, rev := range rec.Reviews {
		if rev.Dissent {
			dissentNotes = append(dissentNotes, fmt.Sprintf("@%s: %s", rev.Witness, truncateText(rev.Assessment, 160)))
		}
	}

	now := time.Now().UTC()
	rec.ProtocolHead = finalHead
	rec.Outcome = result.Outcome
	rec.Result = &result
	rec.ResultHash = nex.Hash(result)
	rec.ResolutionOutcome = outcome
	rec.ResolutionReason = req.Reason
	if outcome == "incomplete" {
		rec.MissingObligations = incompleteObligations
	} else {
		rec.MissingObligations = nil
	}
	switch result.Outcome {
	case nex.TaskAccepted:
		setTaskStatusLocked(rec, TaskStatusAccepted, now)
	case nex.TaskRejected:
		setTaskStatusLocked(rec, TaskStatusRejected, now)
	default:
		setTaskStatusLocked(rec, TaskStatusIncomplete, now)
	}
	rec.UpdatedAt = now
	if outcome != "incomplete" && finalizeH >= ls.state.Height {
		ls.state.Height = finalizeH + 1
	}
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	if ls.treeTracker != nil {
		ls.treeTracker.touchSubtreeActivity(ls.swarmID, now)
		if pm := ls.state.Members[priorAssignee]; pm != nil && pm.ConversationID != "" {
			ls.treeTracker.ReleaseConcurrentActive(ls.swarmID, pm.ConversationID, taskName)
			if ls.mgr != nil && ls.mgr.localActive != nil {
				ls.mgr.localActive.Release(ls.swarmID, pm.ConversationID, taskName)
			}
		}
		if ls.state.Lineage != nil && ls.state.Lineage.VerifierPoolSwarmID != "" {
			poolID := ls.state.Lineage.VerifierPoolSwarmID
			for _, wn := range rec.RequiredWitnesses {
				if !slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == wn }) {
					ls.treeTracker.AdjustPoolVerifierInFlight(poolID, wn, -1)
				}
			}
		}
	}
	if ls.mgr != nil {
		ls.mgr.releaseAIMDTaskSlot(ls.swarmID, taskName, false)
	}

	if !deferUnlock {
		unlocked = ls.unlockDownstreamTasksLocked()
		for _, u := range unlocked {
			ls.dirtySet.MarkTask(u)
		}
	}

	var primaryDigest string
	if len(result.Artifacts) > 0 {
		primaryDigest = result.Artifacts[0].Digest
	}
	if !deferBoard {
		msg := fmt.Sprintf("Finalized task %q -> %s (handoff verified offline)", taskName, strings.ToUpper(string(result.Outcome)))
		if len(unlocked) > 0 {
			msg += fmt.Sprintf("; unlocked downstream task(s): %s", strings.Join(unlocked, ", "))
		}
		if outcome == "reject" && !req.AutoReclaim {
			msg += " (call nex_task_claim or resolve with auto_reclaim=true to issue gen+1)"
		}
		meta := map[string]string{
			"outcome":     string(result.Outcome),
			"result_hash": shortStr(rec.ResultHash, 16),
			"channel":     "task:" + taskName,
		}
		if req.AutoSettled {
			meta["auto_settled"] = "true"
		}
		_, _ = ls.appendBoardLocked(BoardEntry{
			Kind:        BoardKindCommitment,
			Action:      "task_finalized",
			Author:      caller,
			Mentions:    []string{priorAssignee},
			TaskName:    taskName,
			Channel:     "task:" + taskName,
			Text:        msg,
			ReceiptHash: finalHead,
			Digest:      primaryDigest,
			Head:        finalHead,
			Meta:        meta,
		})
	}

	// AutoReclaim on reject: atomically drop own review_pin first and either claim gen+1
	// immediately OR park cleanly in TaskStatusWaitingPaths with PendingReclaim (Option C3)!
	if outcome == "reject" && req.AutoReclaim {
		reclaimReason := fmt.Sprintf("task %q rejected (gen %d) and re-leased as gen %d: %s",
			taskName, rec.Generation, rec.Generation+1, nonEmpty(req.Reason, "revise per witness feedback"))
		if len(dissentNotes) > 0 {
			reclaimReason += " | Dissent: " + strings.Join(dissentNotes, "; ")
		}

		am := ls.state.Members[autoReclaimAssignee]
		amWSMode := WorkspaceInherit
		if am != nil && am.WorkspaceMode != "" {
			amWSMode = am.WorkspaceMode
		}

		leaseHeld := false
		if amWSMode != WorkspaceWorktree && ls.mgr != nil && ls.mgr.pathIndex != nil && (len(rec.OwnedPaths) > 0 || len(rec.ReadPaths) > 0) {
			acquired, conflict, aff, pErr := ls.mgr.pathIndex.ReclaimOrQueueWrite(ls.state.WorkspaceURIs, ls.buildPathLeaseReqLocked(rec, autoReclaimAssignee))
			affectedSwarms = append(affectedSwarms, aff...)
			ls.mgr.notifyWorkspaceLeaseChanged(ls.state.SwarmID, ls.state.WorkspaceURIs)
			if pErr != nil {
				return nil, unlocked, wakes, affectedSwarms, fmt.Errorf("resolved %q as reject, but auto_reclaim path validation failed: %w", taskName, pErr)
			}
			if !acquired {
				// Park cleanly in TaskStatusWaitingPaths with writer preference (pendingWriters already registered).
				setTaskStatusLocked(rec, TaskStatusWaitingPaths, now)
				rec.PendingReclaim = &PendingReclaimSpec{
					Caller:    caller,
					Assignee:  autoReclaimAssignee,
					Witnesses: slices.Clone(autoReclaimWitnesses),
					Reason:    reclaimReason,
					QueuedAt:  now,
				}
				rec.UpdatedAt = now
				ls.state.UpdatedAt = now
				ls.dirtySet.MarkMeta()
				ls.dirtySet.MarkTask(taskName)
				conflictDesc := "active path lease"
				if conflict != nil {
					conflictDesc = fmt.Sprintf("%q held by @%s on %q", conflict.TaskName, conflict.Assignee, conflict.Path)
				}
				_, _ = ls.appendBoardLocked(BoardEntry{
					Kind:     BoardKindCommitment,
					Action:   "task_waiting_paths",
					Author:   caller,
					TaskName: taskName,
					Text:     fmt.Sprintf("Queued gen %d rework for %q (assignee=@%s) in waiting_paths pending %s", rec.Generation+1, taskName, autoReclaimAssignee, conflictDesc),
					Head:     finalHead,
					Meta: map[string]string{
						"assignee": autoReclaimAssignee,
						"status":   TaskStatusWaitingPaths,
					},
				})
				if !deferPersist {
					_ = ls.flushDirtyLocked()
				}
				return cloneTask(rec), unlocked, wakes, affectedSwarms, nil
			}
			leaseHeld = true
		} else if ls.mgr != nil && ls.mgr.pathIndex != nil {
			affectedSwarms = append(affectedSwarms, ls.mgr.pathIndex.ReleaseTask(ls.state.SwarmID, taskName)...)
			ls.mgr.notifyWorkspaceLeaseChanged(ls.state.SwarmID, ls.state.WorkspaceURIs)
		}

		// Clear stale RequiredWitnesses so claimTaskLocked uses the pre-validated independent autoReclaimWitnesses.
		rec.RequiredWitnesses = nil
		reclaimed, wk, claimErr := ls.claimTaskLocked(caller, ClaimTaskRequest{
			SwarmID:   ls.state.SwarmID,
			TaskName:  taskName,
			Assignee:  autoReclaimAssignee,
			Witnesses: autoReclaimWitnesses,
		}, deferPersist, reclaimReason, opTok, leaseHeld)
		if claimErr != nil {
			return nil, unlocked, wakes, affectedSwarms, fmt.Errorf("resolved %q as reject, but auto_reclaim failed: %w", taskName, claimErr)
		}
		if wk != nil {
			wakes = append(wakes, *wk)
		}
		if autoReclaimAssignee != "" && autoReclaimAssignee != priorAssignee {
			ls.pruneTaskSubscriptionsLocked(taskName)
		}
		ls.state.UpdatedAt = now
		if !deferPersist {
			_ = ls.flushDirtyLocked()
		}
		return reclaimed, unlocked, wakes, affectedSwarms, nil
	} else {
		rec.PendingReclaim = nil
		if ls.mgr != nil && ls.mgr.pathIndex != nil {
			affectedSwarms = append(affectedSwarms, ls.mgr.pathIndex.ReleaseTask(ls.state.SwarmID, taskName)...)
			ls.mgr.notifyWorkspaceLeaseChanged(ls.state.SwarmID, ls.state.WorkspaceURIs)
		}
		if outcome == "reject" && req.WakeAssignee && priorAssignee != "" {
			if am := ls.state.Members[priorAssignee]; am != nil && am.State != MemberStateKilled && am.ConversationID != "" {
				wakes = append(wakes, wakeRequest{
					swarmID:    ls.state.SwarmID,
					memberName: priorAssignee,
					convID:     am.ConversationID,
					modelEnum:  am.ModelEnum,
					seq:        ls.state.BoardSeq,
					reason:     fmt.Sprintf("task %q rejected: %s", taskName, nonEmpty(req.Reason, "awaiting re-lease")),
					commitment: true,
				})
			}
		}
	}

	// Auto-attest any open Accord with a deferred EvidenceSlot referencing this finalized task,
	// prune completed task:<name> / witness:<name> subscriptions, and clear split calibration.
	if outcome != "reject" {
		rec.PriorSplitCalibration = ""
		rec.PriorSplitApprovers = nil
		rec.PriorSplitGeneration = 0
		ls.pruneTaskSubscriptionsLocked(taskName)
		_, _ = ls.attestDeferredAccordsForTaskLocked(taskName)
	}

	// Drain any same-swarm waiting_paths reclaims first (writer preference), then auto-dispatch unlocked tasks.
	if !deferUnlock && (outcome == "accept" || outcome == "incomplete" || outcome == "breach") {
		wakes = append(wakes, ls.drainWaitingPathsLocked(deferPersist)...)
		if ls.state.AutoDispatch && (outcome == "accept" || outcome == "incomplete") {
			wakes = append(wakes, ls.autoDispatchUnlockedLocked(deferPersist)...)
		}
	}

	ls.state.UpdatedAt = now
	if !deferPersist {
		_ = ls.flushDirtyLocked()
	}
	return cloneTask(rec), unlocked, wakes, affectedSwarms, nil
}

func (ls *liveSwarm) allTasksTerminalLocked() bool {
	if len(ls.state.TaskOrder) == 0 {
		return false
	}
	for _, tn := range ls.state.TaskOrder {
		t := ls.state.Tasks[tn]
		if t == nil {
			continue
		}
		switch t.Status {
		case TaskStatusAccepted, TaskStatusIncomplete, TaskStatusBlocked:
		default:
			return false
		}
	}
	return true
}

// escalateMemberLocked promotes memberName one rung up ls.state.EscalationLadder
// (default: flash-lite -> hydrogen-medium -> hydrogen-high -> neon-xhigh) without killing its conversation.
// escalateMemberLocked promotes memberName one rung up the capability ladder
// via SelectNextVerticalRung (enforcing maxCostTierRankLocked, skipping frozen/disabled/degraded
// rungs, and cascading exhausted 3P verifiers to checkpoint-diverse Google models unless
// RequireStrictCrossFamily is set) without killing its conversation.
// When the resolved rung has an empty wire enum, mem.ModelEnum is cleared so the wake router
// resolves mem.ModelRequested live via the Language Server outside ls.mu before wake delivery.
func (ls *liveSwarm) escalateMemberLocked(memberName, reason string) (string, bool) {
	mem := ls.state.Members[memberName]
	if mem == nil || mem.State == MemberStateKilled {
		return "", false
	}
	maxRank := ls.maxCostTierRankLocked()
	var (
		models           []lsclient.ModelInfo
		bc               *BucketQuotaController
		cong             CongestionSnapshot
		avoidCheckpoints []string
	)
	if ls.mgr != nil {
		bc = ls.mgr.bucketCtrl
		if bc != nil {
			models = bc.ModelsSnapshot()
		}
		cong = ls.mgr.CongestionSnapshot()
	}
	if mem.Role == RoleVerifier {
		avoidCheckpoints = ls.activeWorkerCheckpointsLocked("")
	}
	var customLadder []string
	if len(ls.state.EscalationLadder) > 0 && !slices.Equal(ls.state.EscalationLadder, DefaultEscalationLadder) {
		customLadder = ls.state.EscalationLadder
	}

	hasLiveCatalog := false
	for _, m := range models {
		if m.QuotaKnown || m.Disabled || strings.TrimSpace(m.BucketID) != "" {
			hasLiveCatalog = true
			break
		}
	}
	var evalModels []lsclient.ModelInfo
	if hasLiveCatalog {
		evalModels = models
		// If a sparse mock catalog omits the next Google ladder rung's model and bucket entirely
		// (neither present in models nor tracked in BucketQuotaController), synthesize a neutral
		// entry so SelectNextVerticalRung still honors the canonical ladder while enforcing
		// MaxRank and skipping any actually-frozen/disabled catalog rungs.
		if mem.Role != RoleVerifier {
			if defAlias, defEnum, defLabel, defFam, defOK := NextEscalationTarget(mem.ModelEnum, mem.ModelLabel, mem.ModelRequested, ls.state.EscalationLadder); defOK && defFam == "google" {
				_, _, defInModels := matchModelInCatalog(models, nonEmpty(defEnum, nonEmpty(defAlias, defLabel)))
				defBucketTracked := false
				if bc != nil {
					if defBid := bc.BucketForModel(nonEmpty(defEnum, defAlias), defLabel); defBid != "" {
						_, defBucketTracked = bc.Status(defBid)
					}
				}
				if !defInModels && !defBucketTracked {
					evalModels = append(slices.Clone(models), lsclient.ModelInfo{
						ModelEnum: defEnum,
						Label:     defLabel,
					})
				}
			}
		}
	}

	alias, nextEnum, nextLabel, nextFam, escNote, fallbackFrom3P, ok := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum:              mem.ModelEnum,
		CurrentLabel:             mem.ModelLabel,
		CurrentRequested:         mem.ModelRequested,
		Role:                     mem.Role,
		MaxRank:                  maxRank,
		RequireStrictCrossFamily: ls.state.RequireStrictCrossFamily,
		AvoidCheckpoints:         avoidCheckpoints,
		CustomLadder:             customLadder,
		Models:                   evalModels,
		Buckets:                  bc,
		Congestion:               cong,
	})
	if !ok {
		if strings.Contains(escNote, ErrStrictCrossFamilyExhausted.Error()) {
			return "", false
		}
		// Offline/sparse-catalog fallback clamped strictly to maxCostTierRankLocked().
		a2, e2, l2, f2, ok2 := NextEscalationTarget(mem.ModelEnum, mem.ModelLabel, mem.ModelRequested, ls.state.EscalationLadder)
		if !ok2 {
			return "", false
		}
		if maxRank > 0 && InferModelCostRank(l2, e2, a2) > maxRank {
			return "", false
		}
		if hasLiveCatalog {
			if _, _, inCatalog := matchModelInCatalog(models, nonEmpty(e2, nonEmpty(a2, l2))); inCatalog {
				// Model was present in live catalog and rejected by SelectNextVerticalRung (frozen/disabled/reserve).
				return "", false
			}
			if bc != nil {
				candBid := bc.BucketForModel(nonEmpty(e2, a2), l2)
				if candBid != "" && (bc.IsBucketFrozen(candBid) || (!isVerifierRole(mem.Role) && bc.IsVerifierReserveActive(candBid))) {
					return "", false
				}
			}
		}
		alias, nextEnum, nextLabel, nextFam, ok = a2, e2, l2, f2, true
	}
	if !ok {
		return "", false
	}

	prevLabel := nonEmpty(mem.ModelLabel, nonEmpty(mem.ModelRequested, "default"))
	prevReq := nonEmpty(mem.ModelRequested, prevLabel)
	mem.ModelRequested = alias
	mem.ModelEnum = nextEnum
	mem.ModelLabel = nextLabel
	mem.ModelFamily = nextFam
	mem.CostTier = CostTierFromRank(InferModelCostRank(nextLabel, nextEnum, alias))
	if bc != nil {
		mem.BucketID = bc.BucketForModel(nonEmpty(nextEnum, alias), nextLabel)
	}
	if fallbackFrom3P {
		if mem.OriginalModel == "" {
			mem.OriginalModel = prevReq
		}
		mem.FallbackFrom3P = true
	}
	mem.EscalationRung++
	now := time.Now().UTC()
	if ls.mgr != nil {
		now = ls.mgr.nowForLineage().UTC()
	}
	mem.LastModelSwitchAt = now
	mem.LastActiveAt = now
	ls.state.UpdatedAt = now
	ls.dirtySet.MarkMember(memberName)
	toDisplay := nextLabel
	if nextEnum != "" {
		toDisplay = fmt.Sprintf("%s (%s)", nextLabel, nextEnum)
	}
	meta := map[string]string{
		"from_model": prevLabel,
		"to_model":   nextLabel,
		"to_alias":   alias,
	}
	if nextEnum != "" {
		meta["to_enum"] = nextEnum
	}
	if mem.BucketID != "" {
		meta["bucket_id"] = mem.BucketID
	}
	if fallbackFrom3P {
		meta["fallback_from_3p"] = "true"
		meta["original_model"] = mem.OriginalModel
	}
	if escNote != "" {
		meta["note"] = escNote
	}
	_, _ = ls.appendBoardLocked(BoardEntry{
		Kind:     BoardKindSystem,
		Action:   "model_escalated",
		Author:   RoleCoordinator,
		Mentions: []string{memberName},
		Text:     fmt.Sprintf("Auto-escalated @%s from %s -> %s: %s", memberName, prevLabel, toDisplay, reason),
		Meta:     meta,
	})
	ls.state.Attention = append(ls.state.Attention, AttentionEvent{
		ID:         fmt.Sprintf("escalate-%s-%d", memberName, ls.state.BoardSeq),
		Timestamp:  now,
		MemberName: memberName,
		Kind:       "model_escalated",
		Summary:    fmt.Sprintf("Auto-escalated @%s: %s -> %s", memberName, prevLabel, nextLabel),
		Detail:     reason,
	})
	if len(ls.state.Attention) > maxAttentionEvents {
		ls.state.Attention = ls.state.Attention[len(ls.state.Attention)-maxAttentionEvents:]
	}
	return nextLabel, true
}

// tryCascadeMemberModelLocked performs lock-safe horizontal spillover / congestion rerouting
// using BucketQuotaController.ModelsSnapshot() (zero network RPCs under ls.mu).
func (ls *liveSwarm) tryCascadeMemberModelLocked(mem *MemberRecord, taskName string) (bool, string) {
	if ls == nil || ls.mgr == nil || ls.mgr.bucketCtrl == nil || mem == nil || mem.State == MemberStateKilled {
		return false, ""
	}
	models := ls.mgr.bucketCtrl.ModelsSnapshot()
	if len(models) == 0 {
		return false, ""
	}
	var avoidCheckpoints []string
	if mem.Role == RoleVerifier {
		avoidCheckpoints = ls.activeWorkerCheckpointsLocked(taskName)
	}
	reqModel := nonEmpty(mem.ModelRequested, nonEmpty(mem.ModelEnum, mem.ModelLabel))
	if reqModel == "" {
		return false, ""
	}
	dec, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested:                reqModel,
		Role:                     mem.Role,
		CostTier:                 mem.CostTier,
		AllowSpillover:           true,
		RequireStrictCrossFamily: ls.state.RequireStrictCrossFamily,
		IsAuto:                   false,
		WarmLease:                mem.KickoffDelivered,
		AvoidCheckpoints:         avoidCheckpoints,
		CurrentEnum:              mem.ModelEnum,
		CurrentLabel:             mem.ModelLabel,
		LastSwitchAt:             mem.LastModelSwitchAt,
		HorizontalSwitches:       mem.HorizontalSwitches,
		Buckets:                  ls.mgr.bucketCtrl,
		Congestion:               ls.mgr.CongestionSnapshot(),
	})
	if err != nil || dec.Resolved.Enum == "" || strings.EqualFold(dec.Resolved.Enum, mem.ModelEnum) {
		return false, ""
	}
	newAlias := nonEmpty(dec.Alias, dec.Resolved.Enum)
	newRank := InferModelCostRank(dec.Resolved.Label, dec.Resolved.Enum, newAlias)
	if err := checkModelRankCap(newRank, ls.maxCostTierRankLocked()); err != nil {
		return false, ""
	}
	newBid := nonEmpty(dec.BucketID, ls.mgr.bucketCtrl.BucketForModel(dec.Resolved.Enum, dec.Resolved.Label))
	if newBid != "" {
		if ls.mgr.bucketCtrl.IsBucketFrozen(newBid) {
			return false, ""
		}
		if !isVerifierRole(mem.Role) && ls.mgr.bucketCtrl.IsVerifierReserveActive(newBid) {
			return false, ""
		}
	}

	prevLabel := nonEmpty(mem.ModelLabel, nonEmpty(mem.ModelRequested, "default"))
	prevReq := nonEmpty(mem.ModelRequested, prevLabel)
	mem.ModelRequested = newAlias
	mem.ModelEnum = dec.Resolved.Enum
	mem.ModelLabel = dec.Resolved.Label
	mem.ModelFamily = nonEmpty(dec.Family, inferModelFamily(dec.Resolved.Label, dec.Resolved.Enum, newAlias))
	mem.CostTier = CostTierFromRank(newRank)
	mem.BucketID = newBid
	now := ls.mgr.nowForLineage().UTC()
	mem.LastModelSwitchAt = now
	mem.LastActiveAt = now
	mem.HorizontalSwitches++
	if dec.FallbackFrom3P {
		if mem.OriginalModel == "" {
			mem.OriginalModel = prevReq
		}
		mem.FallbackFrom3P = true
	}
	ls.state.UpdatedAt = now
	ls.dirtySet.MarkMember(mem.Name)
	note := nonEmpty(dec.Note, fmt.Sprintf("horizontal cascade (%s)", nonEmpty(dec.Operator, "spillover")))
	meta := map[string]string{
		"from_model": prevLabel,
		"to_model":   mem.ModelLabel,
		"to_enum":    mem.ModelEnum,
		"to_alias":   mem.ModelRequested,
		"operator":   dec.Operator,
	}
	if mem.BucketID != "" {
		meta["bucket_id"] = mem.BucketID
	}
	if dec.FallbackFrom3P {
		meta["fallback_from_3p"] = "true"
		meta["original_model"] = mem.OriginalModel
	}
	_, _ = ls.appendBoardLocked(BoardEntry{
		Kind:     BoardKindSystem,
		Action:   "model_cascaded",
		Author:   RoleCoordinator,
		Mentions: []string{mem.Name},
		TaskName: taskName,
		Text:     fmt.Sprintf("Quota-cascaded @%s from %s -> %s (%s): %s", mem.Name, prevLabel, mem.ModelLabel, mem.ModelEnum, note),
		Meta:     meta,
	})
	return true, note
}

// gateWorkerBucketForDispatchLocked checks whether chosen's bucket/family is frozen,
// verifier-reserve-blocked, degraded, or congested, attempting lock-safe horizontal
// spillover from cached models before reporting whether dispatch must be deferred.
func (ls *liveSwarm) gateWorkerBucketForDispatchLocked(chosen *MemberRecord, taskName string) (bid, fam string, switched, blocked bool) {
	if ls == nil || ls.mgr == nil || chosen == nil {
		return "", "", false, false
	}
	fam = nonEmpty(chosen.ModelFamily, inferModelFamily(chosen.ModelLabel, chosen.ModelEnum, chosen.ModelRequested))
	bid = chosen.BucketID
	if bid == "" && ls.mgr.bucketCtrl != nil && (chosen.ModelEnum != "" || chosen.ModelLabel != "" || chosen.ModelRequested != "") {
		bid = ls.mgr.bucketCtrl.BucketForModel(nonEmpty(chosen.ModelEnum, chosen.ModelRequested), chosen.ModelLabel)
		chosen.BucketID = bid
	}

	bucketFrozen := ls.mgr.bucketCtrl != nil && bid != "" && ls.mgr.bucketCtrl.IsBucketFrozen(bid)
	reserveBlocked := ls.mgr.bucketCtrl != nil && bid != "" && !isVerifierRole(chosen.Role) && ls.mgr.bucketCtrl.IsVerifierReserveActive(bid)
	quotaDegraded := ls.mgr.bucketCtrl != nil && bid != "" && ls.mgr.bucketCtrl.IsBucketDegradedQuota(bid)
	recent429s := 0
	if ls.mgr.bucketCtrl != nil && bid != "" {
		recent429s = ls.mgr.bucketCtrl.Recent429Count(bid)
	}
	congDegraded := ls.mgr.CongestionSnapshot().IsDegraded(chosen.ModelEnum, chosen.ModelLabel)
	famFrozen := ls.mgr.quotaCtrl != nil && (fam == "google" || fam == "anthropic") && ls.mgr.quotaCtrl.IsFrozen(fam)

	if bucketFrozen || reserveBlocked || quotaDegraded || recent429s >= 2 || congDegraded || famFrozen {
		if ok, _ := ls.tryCascadeMemberModelLocked(chosen, taskName); ok {
			switched = true
			fam = nonEmpty(chosen.ModelFamily, inferModelFamily(chosen.ModelLabel, chosen.ModelEnum, chosen.ModelRequested))
			bid = chosen.BucketID
		}

		// Legacy SpilloverModel fallback for sparse test catalogs where only 1 model per family exists,
		// strictly enforcing BucketQuotaController freeze & verifier reserve gates.
		stillBucketBlocked := ls.mgr.bucketCtrl != nil && bid != "" &&
			(ls.mgr.bucketCtrl.IsBucketFrozen(bid) || (!isVerifierRole(chosen.Role) && ls.mgr.bucketCtrl.IsVerifierReserveActive(bid)))
		stillFamFrozen := ls.mgr.quotaCtrl != nil && (fam == "google" || fam == "anthropic") && ls.mgr.quotaCtrl.IsFrozen(fam)
		if (stillBucketBlocked || stillFamFrozen) && ls.mgr.quotaCtrl != nil {
			spillAlias := SpilloverModel(nonEmpty(chosen.ModelRequested, nonEmpty(chosen.ModelEnum, chosen.ModelLabel)), "", ls.mgr.quotaCtrl)
			if spillAlias != "" {
				if sEnum, sLabel, sFam, sRank, known := CanonicalModelSpec(spillAlias); known {
					if checkModelRankCap(sRank, ls.maxCostTierRankLocked()) == nil {
						if ls.mgr.bucketCtrl != nil {
							if m, _, ok := matchModelInCatalog(ls.mgr.bucketCtrl.ModelsSnapshot(), spillAlias); ok {
								if m.ModelEnum != "" {
									sEnum = m.ModelEnum
								}
								if m.Label != "" {
									sLabel = m.Label
								}
							}
						}
						sBid := ""
						if ls.mgr.bucketCtrl != nil {
							sBid = ls.mgr.bucketCtrl.BucketForModel(nonEmpty(sEnum, spillAlias), sLabel)
						}
						targetBlocked := ls.mgr.bucketCtrl != nil && sBid != "" &&
							(ls.mgr.bucketCtrl.IsBucketFrozen(sBid) || (!isVerifierRole(chosen.Role) && ls.mgr.bucketCtrl.IsVerifierReserveActive(sBid)))
						if !targetBlocked {
							prevLabel := nonEmpty(chosen.ModelLabel, nonEmpty(chosen.ModelRequested, "default"))
							chosen.ModelRequested = spillAlias
							chosen.ModelEnum = sEnum
							chosen.ModelLabel = sLabel
							chosen.ModelFamily = sFam
							chosen.CostTier = CostTierFromRank(sRank)
							chosen.BucketID = sBid
							now := ls.mgr.nowForLineage().UTC()
							chosen.LastModelSwitchAt = now
							chosen.LastActiveAt = now
							chosen.HorizontalSwitches++
							ls.dirtySet.MarkMember(chosen.Name)
							toDisplay := sLabel
							if sEnum != "" {
								toDisplay = fmt.Sprintf("%s (%s)", sLabel, sEnum)
							}
							meta := map[string]string{
								"from_model": prevLabel,
								"to_model":   sLabel,
								"to_alias":   spillAlias,
							}
							if sEnum != "" {
								meta["to_enum"] = sEnum
							}
							if sBid != "" {
								meta["bucket_id"] = sBid
							}
							_, _ = ls.appendBoardLocked(BoardEntry{
								Kind:     BoardKindSystem,
								Action:   "model_cascaded",
								Author:   RoleCoordinator,
								Mentions: []string{chosen.Name},
								TaskName: taskName,
								Text:     fmt.Sprintf("Quota-cascaded @%s from %s -> %s: family spillover", chosen.Name, prevLabel, toDisplay),
								Meta:     meta,
							})
							fam = sFam
							bid = sBid
							switched = true
						}
					}
				}
			}
		}

		// Re-check hard blocks after spillover attempt.
		if ls.mgr.bucketCtrl != nil && bid != "" &&
			(ls.mgr.bucketCtrl.IsBucketFrozen(bid) || (!isVerifierRole(chosen.Role) && ls.mgr.bucketCtrl.IsVerifierReserveActive(bid))) {
			ls.mgr.bucketCtrl.MarkDeferredBucket(bid)
			if ls.mgr.quotaCtrl != nil && (fam == "google" || fam == "anthropic") {
				ls.mgr.quotaCtrl.MarkDeferred(fam)
			}
			return bid, fam, switched, true
		}
		if ls.mgr.quotaCtrl != nil && (fam == "google" || fam == "anthropic") && ls.mgr.quotaCtrl.IsFrozen(fam) {
			ls.mgr.quotaCtrl.MarkDeferred(fam)
			if ls.mgr.bucketCtrl != nil && bid != "" {
				ls.mgr.bucketCtrl.MarkDeferredBucket(bid)
			}
			return bid, fam, switched, true
		}
	}
	return bid, fam, switched, false
}

func memberCostRank(mem *MemberRecord) int {
	if mem == nil {
		return 3
	}
	if r := CostTierRank(mem.CostTier); r > 0 {
		return r
	}
	return InferModelCostRank(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
}

// findAutoDispatchTaskForWorkerLocked returns the best unclaimed ready, non-conflicting task
// eligible for mem (honoring mem.TaskPrefix, dedicated prefix pools, and cost-optimal tier matching
// so cheap tasks route to cheap workers and critical tasks stay reserved for capable tiers).
func (ls *liveSwarm) findAutoDispatchTaskForWorkerLocked(mem *MemberRecord) *TaskRecord {
	if mem == nil || mem.Role != RoleWorker || mem.State == MemberStateKilled {
		return nil
	}
	myRank := memberCostRank(mem)
	var allLiveWorkerPrefixes []string
	maxLiveRank := 0
	busyWorkers := make(map[string]bool)
	for _, t := range ls.state.Tasks {
		if t != nil && t.Status == TaskStatusActive && t.Assignee != "" {
			busyWorkers[t.Assignee] = true
		}
	}
	for _, other := range ls.state.Members {
		if other != nil && other.Role == RoleWorker && other.State != MemberStateKilled {
			if other.TaskPrefix != "" && !slices.Contains(allLiveWorkerPrefixes, other.TaskPrefix) {
				allLiveWorkerPrefixes = append(allLiveWorkerPrefixes, other.TaskPrefix)
			}
			if r := memberCostRank(other); r > maxLiveRank {
				maxLiveRank = r
			}
		}
	}

	var bestTask *TaskRecord
	bestGap := 999
	for _, tn := range ls.state.TaskOrder {
		t := ls.state.Tasks[tn]
		if t == nil || !t.PlanRegistered || t.Status != TaskStatusUnclaimed {
			continue
		}
		if !ls.taskDepsAndGatesReadyLocked(t) {
			continue
		}
		if ls.findOwnedPathConflictLocked(t, mem.WorkspaceMode) != nil {
			continue
		}
		if mem.TaskPrefix != "" {
			if !strings.HasPrefix(t.Name, mem.TaskPrefix) {
				continue
			}
		} else {
			hasDedicatedPool := false
			for _, pfx := range allLiveWorkerPrefixes {
				if strings.HasPrefix(t.Name, pfx) {
					hasDedicatedPool = true
					break
				}
			}
			if hasDedicatedPool {
				continue
			}
		}

		reqRank := CostTierRank(t.CostTier)
		if reqRank > 0 {
			// Do not let an under-tiered worker steal a task when a live higher-tier worker exists.
			if myRank < reqRank && maxLiveRank >= reqRank {
				continue
			}
			// Avoid burning an expensive worker on a lower-tier task if a strictly cheaper idle worker can handle it.
			if myRank > reqRank {
				cheaperIdleExists := false
				for _, other := range ls.state.Members {
					if other == nil || other.Name == mem.Name || other.Role != RoleWorker || other.State != MemberStateWaiting || busyWorkers[other.Name] {
						continue
					}
					if other.TaskPrefix != "" && !strings.HasPrefix(t.Name, other.TaskPrefix) {
						continue
					}
					oRank := memberCostRank(other)
					if oRank >= reqRank && oRank < myRank {
						cheaperIdleExists = true
						break
					}
				}
				if cheaperIdleExists {
					continue
				}
			}
			gap := myRank - reqRank
			if gap < 0 {
				gap = 100 - gap
			}
			if bestTask == nil || gap < bestGap {
				bestTask = t
				bestGap = gap
			}
		} else if bestTask == nil {
			bestTask = t
			bestGap = 50
		}
	}
	return bestTask
}

// autoDispatchUnlockedLocked matches unclaimed ready tasks to idle parked workers/integrators,
// honoring longest TaskPrefix matches, OwnedPaths exclusivity, TreeBudget limits,
// MaxConcurrentActive, NECTERE_MAX_LOCAL_ACTIVE, AIMD family windows + worker-only spillover,
// and cost-optimal routing (cheapest qualifying idle worker with rank >= task.CostTier, preferring warm before cold).
func (ls *liveSwarm) autoDispatchUnlockedLocked(deferPersist bool) []wakeRequest {
	if ls.treeTracker != nil {
		var ut *UsageTracker
		if ls.mgr != nil {
			ut = ls.mgr.usageTracker
		}
		if exceeded, _ := ls.treeTracker.IsBudgetExceeded(ls.swarmID, ut); exceeded {
			return nil
		}
	}
	busyWorkers := make(map[string]bool)
	for _, t := range ls.state.Tasks {
		if t != nil && t.Status == TaskStatusActive && t.Assignee != "" {
			busyWorkers[t.Assignee] = true
		}
	}

	var allLiveWorkerPrefixes []string
	var idleWorkers []*MemberRecord
	maxLiveRank := 0
	for _, mem := range ls.state.Members {
		if mem == nil || mem.Role != RoleWorker || mem.State == MemberStateKilled {
			continue
		}
		if mem.TaskPrefix != "" && !slices.Contains(allLiveWorkerPrefixes, mem.TaskPrefix) {
			allLiveWorkerPrefixes = append(allLiveWorkerPrefixes, mem.TaskPrefix)
		}
		if r := memberCostRank(mem); r > maxLiveRank {
			maxLiveRank = r
		}
		if mem.State == MemberStateWaiting && !busyWorkers[mem.Name] {
			idleWorkers = append(idleWorkers, mem)
		}
	}
	if len(idleWorkers) == 0 {
		return nil
	}
	// Sort idle workers cheapest-first, then warm (KickoffDelivered=true) before cold, then name.
	sort.Slice(idleWorkers, func(i, j int) bool {
		ri, rj := memberCostRank(idleWorkers[i]), memberCostRank(idleWorkers[j])
		if ri != rj {
			return ri < rj
		}
		if idleWorkers[i].KickoffDelivered != idleWorkers[j].KickoffDelivered {
			return idleWorkers[i].KickoffDelivered
		}
		return idleWorkers[i].Name < idleWorkers[j].Name
	})

	var wakes []wakeRequest
	taskOrder := slices.Clone(ls.state.TaskOrder)
	for _, tn := range taskOrder {
		t := ls.state.Tasks[tn]
		if t == nil || !t.PlanRegistered || t.Status != TaskStatusUnclaimed {
			continue
		}
		if ls.inFlightOps[t.Name] != 0 {
			continue
		}
		if !ls.taskDepsAndGatesReadyLocked(t) {
			continue
		}
		// Does any live worker pool explicitly claim this task's prefix?
		hasDedicatedPool := false
		for _, pfx := range allLiveWorkerPrefixes {
			if strings.HasPrefix(t.Name, pfx) {
				hasDedicatedPool = true
				break
			}
		}
		reqRank := CostTierRank(t.CostTier)
		requireQualifying := reqRank > 0 && maxLiveRank >= reqRank

		var chosen *MemberRecord
		bestPrefixLen := -1
		bestRank := 999
		for _, w := range idleWorkers {
			if busyWorkers[w.Name] {
				continue
			}
			curW := ls.state.Members[w.Name]
			if curW == nil || curW.State == MemberStateKilled {
				continue
			}
			if ls.findOwnedPathConflictLocked(t, curW.WorkspaceMode) != nil {
				continue
			}
			wRank := memberCostRank(curW)
			if requireQualifying && wRank < reqRank {
				continue
			}
			pfxLen := -1
			if curW.TaskPrefix != "" {
				if !strings.HasPrefix(t.Name, curW.TaskPrefix) {
					continue
				}
				pfxLen = len(curW.TaskPrefix)
			} else if hasDedicatedPool {
				continue
			}
			// Prefer longest matching TaskPrefix, then cheapest qualifying CostRank, then warm before cold.
			better := false
			switch {
			case chosen == nil:
				better = true
			case pfxLen != bestPrefixLen:
				better = pfxLen > bestPrefixLen
			case wRank != bestRank:
				better = wRank < bestRank
			case curW.KickoffDelivered != chosen.KickoffDelivered:
				better = curW.KickoffDelivered
			}
			if better {
				chosen = curW
				bestPrefixLen = pfxLen
				bestRank = wRank
			}
		}
		if chosen == nil {
			continue
		}
		chosenName := chosen.Name
		// Enforce per-host NECTERE_MAX_LOCAL_ACTIVE and tree-wide MaxConcurrentActive before claiming.
		if ls.treeTracker != nil && ls.treeTracker.ConcurrentActiveCount() >= ls.treeTracker.maxConcurrentActive {
			if ls.mgr != nil {
				if ls.mgr.quotaCtrl != nil {
					ls.mgr.quotaCtrl.MarkDeferred("")
				}
				if ls.mgr.bucketCtrl != nil {
					ls.mgr.bucketCtrl.MarkDeferredBucket("")
				}
			}
			continue
		}
		if isLocalActiveConvEligible(chosen.ConversationID, chosen.Transport) && ls.mgr != nil && ls.mgr.localActive != nil &&
			ls.mgr.localActive.Count() >= ls.mgr.maxLocalActive {
			if ls.mgr.quotaCtrl != nil {
				ls.mgr.quotaCtrl.MarkDeferred(chosen.ModelFamily)
			}
			if ls.mgr.bucketCtrl != nil {
				ls.mgr.bucketCtrl.MarkDeferredBucket(chosen.BucketID)
			}
			continue
		}

		// Per-bucket AIMD quota gating (plus legacy FamilyQuotaController lockstep) + horizontal spillover.
		aimdFam := ""
		aimdBucket := ""
		if ls.mgr != nil && chosen.Role == RoleWorker && (ls.mgr.bucketCtrl != nil || ls.mgr.quotaCtrl != nil) {
			bid, fam, switched, blocked := ls.gateWorkerBucketForDispatchLocked(chosen, t.Name)
			if blocked {
				continue
			}
			if ls.mgr.bucketCtrl != nil && bid != "" {
				if !ls.mgr.bucketCtrl.TryAcquireForRole(bid, chosen.Role) {
					ls.mgr.bucketCtrl.MarkDeferredBucket(bid)
					if ls.mgr.quotaCtrl != nil && (fam == "google" || fam == "anthropic") {
						ls.mgr.quotaCtrl.MarkDeferred(fam)
					}
					continue
				}
				aimdBucket = bid
			}
			if ls.mgr.quotaCtrl != nil && (fam == "google" || fam == "anthropic") {
				if !ls.mgr.quotaCtrl.TryAcquire(fam) {
					if aimdBucket != "" && ls.mgr.bucketCtrl != nil {
						ls.mgr.bucketCtrl.ReleaseBucket(aimdBucket, false)
					}
					ls.mgr.quotaCtrl.MarkDeferred(fam)
					if ls.mgr.bucketCtrl != nil && bid != "" {
						ls.mgr.bucketCtrl.MarkDeferredBucket(bid)
					}
					continue
				}
				aimdFam = fam
			}
			if aimdBucket != "" || aimdFam != "" {
				ls.mgr.recordAIMDTaskSlot(ls.swarmID, t.Name, aimdFam, aimdBucket)
			}
			if !switched && chosen.HorizontalSwitches != 0 {
				chosen.HorizontalSwitches = 0
				ls.dirtySet.MarkMember(chosenName)
			}
		}

		_, wk, err := ls.claimTaskLocked(RoleCoordinator, ClaimTaskRequest{
			SwarmID:  ls.state.SwarmID,
			TaskName: t.Name,
			Assignee: chosenName,
		}, deferPersist, fmt.Sprintf("auto-dispatched newly unlocked task %q", t.Name), 0, false)
		if err != nil {
			if (aimdFam != "" || aimdBucket != "") && ls.mgr != nil {
				ls.mgr.releaseAIMDTaskSlot(ls.swarmID, t.Name, false)
			}
			continue
		}
		busyWorkers[chosenName] = true
		if wk != nil {
			wakes = append(wakes, *wk)
		}
	}
	return wakes
}

// drainWaitingPathsLocked attempts to reclaim any TaskStatusWaitingPaths tasks in
// ls (writer-preferred) whose conflicting readers/writers have released.
func (ls *liveSwarm) drainWaitingPathsLocked(deferPersist bool) []wakeRequest {
	if ls == nil || ls.state == nil || ls.state.Status != SwarmStatusActive {
		return nil
	}
	var wakes []wakeRequest
	taskOrder := slices.Clone(ls.state.TaskOrder)
	for _, tn := range taskOrder {
		t := ls.state.Tasks[tn]
		if t == nil || t.Status != TaskStatusWaitingPaths || t.PendingReclaim == nil {
			continue
		}
		if ls.inFlightOps[tn] != 0 {
			continue
		}
		pr := *t.PendingReclaim
		am := ls.state.Members[pr.Assignee]
		if am == nil || am.State == MemberStateKilled {
			now := time.Now().UTC()
			setTaskStatusLocked(t, TaskStatusRejected, now)
			t.PendingReclaim = nil
			t.UpdatedAt = now
			ls.dirtySet.MarkMeta()
			ls.dirtySet.MarkTask(tn)
			if ls.mgr != nil && ls.mgr.pathIndex != nil {
				ls.mgr.pathIndex.ReleaseTask(ls.state.SwarmID, tn)
				ls.mgr.notifyWorkspaceLeaseChanged(ls.state.SwarmID, ls.state.WorkspaceURIs)
			}
			continue
		}
		amWSMode := am.WorkspaceMode
		if amWSMode == "" {
			amWSMode = WorkspaceInherit
		}
		leaseHeld := false
		if amWSMode != WorkspaceWorktree && ls.mgr != nil && ls.mgr.pathIndex != nil && (len(t.OwnedPaths) > 0 || len(t.ReadPaths) > 0) {
			conflict, pErr := ls.mgr.pathIndex.TryAcquire(ls.state.WorkspaceURIs, ls.buildPathLeaseReqLocked(t, pr.Assignee))
			if pErr != nil || conflict != nil {
				continue
			}
			leaseHeld = true
			ls.mgr.notifyWorkspaceLeaseChanged(ls.state.SwarmID, ls.state.WorkspaceURIs)
		}
		t.RequiredWitnesses = nil
		_, wk, cErr := ls.claimTaskLocked(RoleCoordinator, ClaimTaskRequest{
			SwarmID:   ls.state.SwarmID,
			TaskName:  tn,
			Assignee:  pr.Assignee,
			Witnesses: pr.Witnesses,
		}, deferPersist, pr.Reason, 0, leaseHeld)
		if cErr != nil {
			continue
		}
		if wk != nil {
			wakes = append(wakes, *wk)
		}
	}
	return wakes
}

// DrainWaitingPathsForSwarms drains TaskStatusWaitingPaths reclaims (first) and
// AutoDispatch tasks across swarmIDs without holding any parent/child lock nesting.
// Exported for t6b's PruneChildSwarm and deterministic tests.
func (m *Manager) DrainWaitingPathsForSwarms(swarmIDs []string) {
	if m == nil || len(swarmIDs) == 0 || m.closing.Load() {
		return
	}
	seen := make(map[string]struct{}, len(swarmIDs))
	targets := make([]*liveSwarm, 0, len(swarmIDs))
	m.mu.RLock()
	for _, sid := range swarmIDs {
		if sid == "" {
			continue
		}
		if _, dup := seen[sid]; dup {
			continue
		}
		seen[sid] = struct{}{}
		if ls := m.swarms[sid]; ls != nil && ls.active.Load() {
			targets = append(targets, ls)
		}
	}
	m.mu.RUnlock()

	sort.Slice(targets, func(i, j int) bool {
		if targets[i].depth != targets[j].depth {
			return targets[i].depth < targets[j].depth
		}
		return targets[i].swarmID < targets[j].swarmID
	})

	var allWakes []wakeRequest
	anyChanged := false
	for _, ls := range targets {
		if m.closing.Load() {
			return
		}
		ls.mu.Lock()
		if ls.state.Status == SwarmStatusActive {
			w1 := ls.drainWaitingPathsLocked(false)
			allWakes = append(allWakes, w1...)
			if len(w1) > 0 {
				anyChanged = true
			}
			if ls.state.AutoDispatch {
				w2 := ls.autoDispatchUnlockedLocked(false)
				allWakes = append(allWakes, w2...)
				if len(w2) > 0 {
					anyChanged = true
				}
			}
		}
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
	}
	if anyChanged {
		m.scheduleActiveConvsSync()
	}
	for _, wk := range allWakes {
		m.waker.ScheduleEvent(wk)
	}
}

// scheduleDrainWaitingPathsAndDispatch runs DrainWaitingPathsForSwarms asynchronously
// AFTER releasing both pathLeaseIndex.mu and ls.mu (preventing cross-swarm lock inversion).
func (m *Manager) scheduleDrainWaitingPathsAndDispatch(swarmIDs []string) {
	if m == nil || len(swarmIDs) == 0 || m.closing.Load() {
		return
	}
	cp := slices.Clone(swarmIDs)
	m.asyncWG.Add(1)
	go func() {
		defer m.asyncWG.Done()
		m.DrainWaitingPathsForSwarms(cp)
	}()
}

func (ls *liveSwarm) unlockDownstreamTasksLocked() []string {
	var legacyCandidates []*TaskRecord
	var unlocked []string
	for _, tn := range ls.state.TaskOrder {
		other := ls.state.Tasks[tn]
		if other == nil {
			continue
		}
		if !other.PlanRegistered {
			legacyCandidates = append(legacyCandidates, other)
			continue
		}
		// Upfront-registered PlannedDependencies tasks unlock locally with ZERO extra GoalStore.Apply writes!
		if other.Status == TaskStatusWaitingDeps {
			pinned, depsReady, pinErr := ls.resolvePinnedDepsLocked(other)
			if pinErr != nil || !depsReady {
				continue
			}
			other.PinnedDeps = pinned
			now := time.Now().UTC()
			if len(other.GateDeps) == 0 {
				setTaskStatusLocked(other, TaskStatusUnclaimed, now)
			} else {
				gReady, gMismatch := ls.evaluateGateDepsLocked(other)
				switch {
				case gReady:
					setTaskStatusLocked(other, TaskStatusUnclaimed, now)
				case gMismatch:
					setTaskStatusLocked(other, TaskStatusBlocked, now)
				default:
					setTaskStatusLocked(other, TaskStatusWaitingGate, now)
				}
			}
			unlocked = append(unlocked, other.Name)
		}
	}
	if len(legacyCandidates) > 0 {
		reg, _ := ls.tryRegisterTasksInPlanLocked(legacyCandidates)
		for _, r := range reg {
			unlocked = append(unlocked, r.Name)
		}
	}
	return unlocked
}

// ResolveTask executes ProtocolVersionV2 resolve+return via ProtocolStore.Transact,
// CoordinationStore.Finalize, ExportHandoff (verified), optional AutoReclaim on reject,
// and anchors any downstream tasks.
func (m *Manager) ResolveTask(req ResolveTaskRequest) (*TaskRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	if caller != RoleCoordinator {
		return nil, errors.New("only @coordinator may resolve or close tasks")
	}
	ls.mu.Lock()
	cp, _, wakes, affectedSwarms, err := ls.resolveTaskLocked(caller, req, false, false, false, 0)
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if err != nil {
		return nil, err
	}
	if len(affectedSwarms) > 0 {
		m.scheduleDrainWaitingPathsAndDispatch(affectedSwarms)
	}
	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	return cp, nil
}

// ResolveTasksBatch resolves multiple tasks (and/or all clean reviewed tasks when AcceptAllReviewed=true)
// with one batched downstream plan registration, one board card, and one state.json write.
func (m *Manager) ResolveTasksBatch(req ResolveTasksBatchRequest) (*ResolveBatchResult, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	if caller != RoleCoordinator {
		return nil, errors.New("only @coordinator may resolve or close tasks")
	}

	ls.mu.Lock()
	items := make([]ResolveTaskRequest, 0, len(req.Tasks))
	seen := make(map[string]bool, len(req.Tasks))
	for _, item := range req.Tasks {
		tn := sanitizeName(item.TaskName)
		if tn == "" || seen[tn] {
			continue
		}
		seen[tn] = true
		if item.Reason == "" {
			item.Reason = req.Reason
		}
		items = append(items, item)
	}
	if req.AcceptAllReviewed {
		for _, tn := range ls.state.TaskOrder {
			if seen[tn] {
				continue
			}
			t := ls.state.Tasks[tn]
			if t == nil || t.Status != TaskStatusReviewed {
				continue
			}
			// Only auto-accept tasks where every required witness reviewed with no blocking dissent.
			hasBlockingDissent := false
			for _, rv := range t.Reviews {
				if rv.Dissent && isBlockingDissentPolicy(t.DissentPolicy) {
					hasBlockingDissent = true
					break
				}
			}
			if hasBlockingDissent {
				continue
			}
			allRev := true
			for _, rw := range t.RequiredWitnesses {
				if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == rw }) {
					allRev = false
					break
				}
			}
			if !allRev {
				continue
			}
			seen[tn] = true
			items = append(items, ResolveTaskRequest{
				TaskName: tn,
				Outcome:  "accept",
				Reason:   nonEmpty(req.Reason, "batch accepted after independent witness approval"),
			})
		}
	}
	if len(items) == 0 {
		ls.mu.Unlock()
		return &ResolveBatchResult{Resolved: []*TaskRecord{}}, nil
	}

	res := &ResolveBatchResult{Resolved: make([]*TaskRecord, 0, len(items))}
	var wakes []wakeRequest
	var affectedSwarms []string
	single := len(items) == 1
	for _, item := range items {
		cp, ul, wks, aff, rErr := ls.resolveTaskLocked(caller, item, !single, !single, true, 0)
		if rErr != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("%s: %v", item.TaskName, rErr))
			continue
		}
		res.Resolved = append(res.Resolved, cp)
		res.UnlockedTasks = append(res.UnlockedTasks, ul...)
		wakes = append(wakes, wks...)
		affectedSwarms = append(affectedSwarms, aff...)
	}

	if len(res.Resolved) > 0 {
		if !single {
			res.UnlockedTasks = ls.unlockDownstreamTasksLocked()
			for _, u := range res.UnlockedTasks {
				ls.dirtySet.MarkTask(u)
			}
			wakes = append(wakes, ls.drainWaitingPathsLocked(true)...)
			if ls.state.AutoDispatch {
				wakes = append(wakes, ls.autoDispatchUnlockedLocked(true)...)
			}
			var summaryParts []string
			for _, r := range res.Resolved {
				outLabel := string(r.Outcome)
				if r.Status == TaskStatusActive && r.Generation > 1 {
					outLabel = fmt.Sprintf("rejected->reclaimed(g%d)", r.Generation)
				}
				summaryParts = append(summaryParts, fmt.Sprintf("%s=%s", r.Name, outLabel))
			}
			msg := fmt.Sprintf("Batch finalized %d tasks: %s", len(res.Resolved), strings.Join(summaryParts, ", "))
			if len(res.UnlockedTasks) > 0 {
				msg += fmt.Sprintf("; unlocked: %s", strings.Join(res.UnlockedTasks, ", "))
			}
			_, _ = ls.appendBoardLocked(BoardEntry{
				Kind:   BoardKindCommitment,
				Action: "tasks_batch_finalized",
				Author: caller,
				Text:   truncateText(msg, 400),
				Head:   ls.state.NexumPlanHead,
				Meta: map[string]string{
					"count":    fmt.Sprintf("%d", len(res.Resolved)),
					"unlocked": fmt.Sprintf("%d", len(res.UnlockedTasks)),
				},
			})
		}
		_ = ls.flushDirtyLocked()
	}
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)

	if len(affectedSwarms) > 0 {
		m.scheduleDrainWaitingPathsAndDispatch(affectedSwarms)
	}
	if len(res.Resolved) > 0 {
		m.scheduleActiveConvsSync()
	}
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	return res, nil
}

// PostBoardRequest appends a Discussion Plane message with optional @mentions,
// scoped channel/thread/intent routing, server-monotonic ttl_hops,
// Silent (no wakes), and explicit Notify target filtering.
type PostBoardRequest struct {
	SwarmID      string   `json:"swarm_id"`
	CallerConvID string   `json:"caller_conv_id"`
	Text         string   `json:"text"`
	TaskName     string   `json:"task_name,omitempty"`
	AccordGateID string   `json:"accord_gate_id,omitempty"`
	Channel      string   `json:"channel,omitempty"`
	ThreadID     string   `json:"thread_id,omitempty"`
	Intent       string   `json:"intent,omitempty"` // fyi | contract | request_reply | critique
	TTLHops      *int     `json:"ttl_hops,omitempty"`
	Silent       bool     `json:"silent,omitempty"`
	Notify       []string `json:"notify,omitempty"`
}

// PostBoard records a Discussion Plane message with server-authoritative monotonic ttl_hops
// and per-(sender, recipient) peer wake rate limiting, waking mentioned / notified / WakeModeAny
// idle members (unless effectiveSilent=true, which skips all wakes).
func (m *Manager) PostBoard(req PostBoardRequest) (*BoardEntry, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.Text) == "" {
		return nil, errors.New("message text is required")
	}
	intent, err := validateBoardIntent(req.Intent)
	if err != nil {
		return nil, err
	}
	channel := normalizeChannelName(req.Channel)
	if intent == BoardIntentContract && channel == "" {
		channel = DefaultChannelContracts
	}
	threadID := normalizeThreadID(req.ThreadID)

	proseMentions := extractMentions(req.Text)
	var effectiveMentions []string
	if len(req.Notify) > 0 && !req.Silent {
		for _, n := range req.Notify {
			if nn := normalizeMemberName(n); nn != "" && !slices.Contains(effectiveMentions, nn) {
				effectiveMentions = append(effectiveMentions, nn)
			}
		}
	} else {
		effectiveMentions = proseMentions
	}

	ls.mu.Lock()
	now := m.nowForLineage().UTC()
	effectiveTTL, recordTTL, downgradeSilent := ls.resolveThreadTTLLocked(threadID, req.TTLHops, req.Silent, intent)
	effectiveSilent := req.Silent || downgradeSilent
	urgentPeer := !effectiveSilent && (intent == BoardIntentRequestReply || intent == BoardIntentCritique) && effectiveTTL > 0

	if effectiveSilent && len(req.Notify) > 0 {
		// When auto-downgraded to silent (ttl_hops == 0), preserve prose mentions on the record but skip wakes.
		effectiveMentions = proseMentions
	}

	var meta map[string]string
	setMeta := func(k, v string) {
		if v == "" {
			return
		}
		if meta == nil {
			meta = make(map[string]string)
		}
		meta[k] = v
	}
	setMeta("channel", channel)
	setMeta("thread_id", threadID)
	setMeta("intent", intent)
	if recordTTL {
		setMeta("ttl_hops", strconv.Itoa(effectiveTTL))
	}
	if effectiveSilent {
		setMeta("silent", "true")
		if downgradeSilent && !req.Silent {
			setMeta("ttl_exhausted", "true")
		}
	} else if len(req.Notify) > 0 {
		setMeta("notify", strings.Join(effectiveMentions, ","))
	}

	if mem := ls.state.Members[caller]; mem != nil {
		mem.PostCount++
		mem.LastActiveAt = now
		setMemberStateLocked(ls.state, mem, MemberStateWorking, now)
		mem.WaitingExplicit = false
	}

	swarmID := ls.state.SwarmID
	nextSeq := ls.state.BoardSeq + 1
	var wakes []wakeRequest
	rateLimitedAny := false
	if !effectiveSilent {
		broadcast := slices.Contains(effectiveMentions, "all")
		for _, mem := range ls.state.Members {
			if mem == nil || mem.Name == caller || mem.State == MemberStateKilled {
				continue
			}
			var shouldWake bool
			if len(req.Notify) > 0 {
				shouldWake = broadcast || slices.Contains(effectiveMentions, mem.Name)
			} else {
				mentioned := broadcast || slices.Contains(effectiveMentions, mem.Name)
				shouldWake = mentioned || mem.WakeMode == WakeModeAny
			}
			if !shouldWake {
				continue
			}
			if !ls.allowPeerWakeLocked(caller, mem.Name, now) {
				rateLimitedAny = true
				continue
			}
			wakes = append(wakes, wakeRequest{
				swarmID:    swarmID,
				memberName: mem.Name,
				convID:     mem.ConversationID,
				modelEnum:  mem.ModelEnum,
				seq:        nextSeq,
				reason:     fmt.Sprintf("@%s posted #%d: %s", caller, nextSeq, truncateText(req.Text, 120)),
				urgentPeer: urgentPeer,
			})
		}
	}
	if rateLimitedAny {
		setMeta("wake_rate_limited", "true")
	}

	entryTTLHops := 0
	if recordTTL {
		entryTTLHops = effectiveTTL
	}
	entry, err := ls.appendBoardLocked(BoardEntry{
		Kind:         BoardKindChat,
		Action:       "post",
		Author:       caller,
		Mentions:     effectiveMentions,
		TaskName:     sanitizeName(req.TaskName),
		AccordGateID: sanitizeName(req.AccordGateID),
		Channel:      channel,
		ThreadID:     threadID,
		Intent:       intent,
		TTLHops:      entryTTLHops,
		Text:         req.Text,
		Meta:         meta,
	})
	if err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	for i := range wakes {
		wakes[i].seq = entry.Seq
	}
	ls.state.UpdatedAt = now
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkMember(caller)
	_ = ls.flushDirtyLocked()
	ls.mu.Unlock()

	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	return &entry, nil
}

// ReadBoardOptions configures filtered, unread-aware, compact/full/digest Two-Plane Board reads.
type ReadBoardOptions struct {
	SwarmID          string   `json:"swarm_id"`
	CallerConvID     string   `json:"caller_conv_id"`
	SinceSeq         uint64   `json:"since_seq,omitempty"`
	SinceSeqExplicit bool     `json:"-"`
	UnreadOnly       *bool    `json:"unread_only,omitempty"`
	Tail             *bool    `json:"tail,omitempty"`
	Author           string   `json:"author,omitempty"`
	TaskName         string   `json:"task_name,omitempty"`
	AccordGateID     string   `json:"accord_gate_id,omitempty"`
	Channel          string   `json:"channel,omitempty"`
	ThreadID         string   `json:"thread_id,omitempty"`
	Intent           string   `json:"intent,omitempty"`
	Kinds            []string `json:"kinds,omitempty"`   // chat | commitment | system
	Actions          []string `json:"actions,omitempty"` // post | work_reported | witness_reviewed | ...
	Mention          string   `json:"mention,omitempty"` // "me" or member name
	Format           string   `json:"format,omitempty"`  // compact (default) | full | digest
	IncludePreview   int      `json:"include_preview,omitempty"`
	Limit            int      `json:"limit,omitempty"` // default 50, max 1000
}

// BoardWindowResult describes a bounded slice of Two-Plane board entries along
// with pagination, truncation, format/digest, and read-cursor advancement metadata.
type BoardWindowResult struct {
	Entries          []BoardEntry `json:"entries"`
	HeadSeq          uint64       `json:"head_seq"`
	Mode             string       `json:"mode"` // "tail" | "forward"
	Format           string       `json:"format,omitempty"`
	UnreadOnly       bool         `json:"unread_only,omitempty"`
	AppliedSinceSeq  uint64       `json:"applied_since_seq,omitempty"`
	TailRequested    bool         `json:"tail_requested"`
	TotalMatching    int          `json:"total_matching"`
	Truncated        bool         `json:"truncated"`
	HasMore          bool         `json:"has_more"`
	OmittedCount     int          `json:"omitted_count"`
	OmittedBeforeSeq uint64       `json:"omitted_before_seq"`
	NextSinceSeq     uint64       `json:"next_since_seq"`
	CursorAdvanced   bool         `json:"cursor_advanced"`
	Digest           *BoardDigest `json:"digest,omitempty"`
}

// ReadBoard returns board entries after sinceSeq (optionally filtered) and advances caller's
// read cursor only on unfiltered reads.
func (m *Manager) ReadBoard(swarmID, callerConvID string, sinceSeq uint64, filterAuthor, filterTask, filterAccord string, limit int) ([]BoardEntry, uint64, error) {
	return m.ReadBoardWindow(swarmID, callerConvID, sinceSeq, filterAuthor, filterTask, filterAccord, limit, false)
}

// ReadBoardWindow returns board entries after sinceSeq (or the latest `limit` matching
// entries when tail=true and sinceSeq==0) as a backward-compatible wrapper around ReadBoardWindowMeta.
func (m *Manager) ReadBoardWindow(swarmID, callerConvID string, sinceSeq uint64, filterAuthor, filterTask, filterAccord string, limit int, tail bool) ([]BoardEntry, uint64, error) {
	res, err := m.ReadBoardWindowMeta(swarmID, callerConvID, sinceSeq, filterAuthor, filterTask, filterAccord, limit, tail)
	if err != nil {
		var head uint64
		if res != nil {
			head = res.HeadSeq
		}
		return nil, head, err
	}
	return res.Entries, res.HeadSeq, nil
}

// ReadBoardWindowMeta preserves exact 8-argument backward compatibility (default limit=200, format="full", unread_only=false).
func (m *Manager) ReadBoardWindowMeta(swarmID, callerConvID string, sinceSeq uint64, filterAuthor, filterTask, filterAccord string, limit int, tail bool) (*BoardWindowResult, error) {
	if limit <= 0 {
		limit = 200
	}
	unreadFalse := false
	tailCopy := tail
	return m.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID:          swarmID,
		CallerConvID:     callerConvID,
		SinceSeq:         sinceSeq,
		SinceSeqExplicit: true,
		UnreadOnly:       &unreadFalse,
		Tail:             &tailCopy,
		Author:           filterAuthor,
		TaskName:         filterTask,
		AccordGateID:     filterAccord,
		Format:           "full",
		Limit:            limit,
	})
}

// ReadBoardWithOptions provides the upgraded Two-Plane Board query engine supporting
// unread_only defaults (when caller LastReadSeq > 0), kind/action/mention filters,
// format=compact|full|digest, and optional verified artifact previews on work_reported cards.
func (m *Manager) ReadBoardWithOptions(opts ReadBoardOptions) (*BoardWindowResult, error) {
	ls, err := m.getLiveShallow(opts.SwarmID)
	if err != nil {
		return nil, err
	}
	limit := opts.Limit
	if limit <= 0 {
		limit = defaultReadOptionsLimit
	} else if limit > 1000 {
		limit = 1000
	}
	format := strings.ToLower(strings.TrimSpace(opts.Format))
	if format == "" {
		format = "compact"
	}
	switch format {
	case "compact", "full", "digest":
	default:
		return nil, fmt.Errorf("invalid board format %q (want compact, full, or digest)", opts.Format)
	}

	filterAuthor := strings.TrimSpace(opts.Author)
	filterTask := strings.TrimSpace(opts.TaskName)
	filterAccord := strings.TrimSpace(opts.AccordGateID)
	filterChannel := normalizeChannelName(opts.Channel)
	filterThread := normalizeThreadID(opts.ThreadID)
	filterIntent := strings.ToLower(strings.TrimSpace(opts.Intent))
	filterMention := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(opts.Mention), "@"))
	var filterKinds []string
	for _, k := range opts.Kinds {
		if ck := strings.ToLower(strings.TrimSpace(k)); ck != "" {
			filterKinds = append(filterKinds, ck)
		}
	}
	var filterActions []string
	for _, a := range opts.Actions {
		if ca := strings.ToLower(strings.TrimSpace(a)); ca != "" {
			filterActions = append(filterActions, ca)
		}
	}
	unfiltered := filterAuthor == "" && filterTask == "" && filterAccord == "" &&
		filterChannel == "" && filterThread == "" && filterIntent == "" &&
		len(filterKinds) == 0 && len(filterActions) == 0 && filterMention == ""

	// Take RLock ONLY when we will not advance caller cursor AND (SQLite-backed || boardCache already hydrated);
	// otherwise take write Lock to safely hydrate boardCache or advance caller cursor.
	// ls.sqlState is immutable after construction (set before ls is published to Manager.swarms).
	canUseRLock := (!unfiltered || opts.CallerConvID == "") && (ls.sqlState != nil || ls.boardLoadedAtomic.Load())
	usedRLock := false
	if canUseRLock {
		ls.mu.RLock()
		if ls.sqlState == nil && !ls.boardLoaded {
			ls.mu.RUnlock()
			ls.mu.Lock()
		} else {
			usedRLock = true
		}
	} else {
		ls.mu.Lock()
	}
	unlockBoard := func() {
		if usedRLock {
			ls.mu.RUnlock()
		} else {
			ls.mu.Unlock()
		}
	}

	headSeq := ls.state.BoardSeq

	var callerMem *MemberRecord
	if opts.CallerConvID != "" {
		for _, mem := range ls.state.Members {
			if mem.ConversationID == opts.CallerConvID {
				callerMem = mem
				break
			}
		}
	}
	if filterMention == "me" && callerMem != nil {
		filterMention = callerMem.Name
	}

	unreadOnly := false
	if opts.UnreadOnly != nil {
		unreadOnly = *opts.UnreadOnly
	} else if !opts.SinceSeqExplicit && opts.SinceSeq == 0 && opts.Tail == nil && callerMem != nil && callerMem.LastReadSeq > 0 {
		unreadOnly = true
	}

	sinceSeq := opts.SinceSeq
	if unreadOnly && callerMem != nil && callerMem.LastReadSeq > sinceSeq {
		sinceSeq = callerMem.LastReadSeq
	}

	var all []BoardEntry
	if usedRLock {
		all, err = ls.readBoardRLocked(sinceSeq)
	} else {
		all, err = ls.readBoardLocked()
	}
	if err != nil {
		unlockBoard()
		return &BoardWindowResult{HeadSeq: headSeq}, err
	}

	tailRequested := false
	if opts.Tail != nil {
		tailRequested = *opts.Tail
	} else if !unreadOnly && sinceSeq == 0 && !opts.SinceSeqExplicit {
		tailRequested = true
	}

	mode := "forward"
	if tailRequested && sinceSeq == 0 && !unreadOnly {
		mode = "tail"
	}

	matches := func(e BoardEntry) bool {
		if e.Seq <= sinceSeq {
			return false
		}
		if filterAuthor != "" && !strings.EqualFold(e.Author, filterAuthor) {
			return false
		}
		if filterTask != "" && !strings.EqualFold(e.TaskName, filterTask) {
			return false
		}
		if filterAccord != "" && !strings.EqualFold(e.AccordGateID, filterAccord) {
			return false
		}
		if filterChannel != "" && entryChannel(e) != filterChannel {
			return false
		}
		if filterThread != "" && entryThreadID(e) != filterThread {
			return false
		}
		if filterIntent != "" && entryIntent(e) != filterIntent {
			return false
		}
		if len(filterKinds) > 0 && !slices.Contains(filterKinds, strings.ToLower(e.Kind)) {
			return false
		}
		if len(filterActions) > 0 && !slices.Contains(filterActions, strings.ToLower(e.Action)) {
			return false
		}
		if filterMention != "" {
			if !slices.Contains(e.Mentions, filterMention) && !slices.Contains(e.Mentions, "all") {
				return false
			}
		}
		return true
	}

	var out []BoardEntry
	var digest *BoardDigest
	totalMatching := 0
	var lastMatchedSeq uint64

	if format == "digest" {
		digest = &BoardDigest{
			KindCounts:   make(map[string]int),
			ActionCounts: make(map[string]int),
		}
		startIdx := 0
		if sinceSeq > 0 && len(all) > 0 {
			startIdx = sort.Search(len(all), func(i int) bool { return all[i].Seq > sinceSeq })
		}
		for i := startIdx; i < len(all); i++ {
			e := all[i]
			if !matches(e) {
				continue
			}
			totalMatching++
			lastMatchedSeq = e.Seq
			digest.KindCounts[e.Kind]++
			actKey := e.Kind
			if e.Action != "" {
				actKey += "/" + e.Action
			}
			digest.ActionCounts[actKey]++
			if callerMem != nil && e.Author != callerMem.Name &&
				(slices.Contains(e.Mentions, callerMem.Name) || slices.Contains(e.Mentions, "all")) {
				cp := cloneBoardEntry(e)
				cp.Text = truncateText(cp.Text, defaultCompactBoardCap)
				digest.MentionsForMe = append(digest.MentionsForMe, cp)
			}
		}
		if len(digest.MentionsForMe) > limit {
			digest.MentionsForMe = digest.MentionsForMe[len(digest.MentionsForMe)-limit:]
		}
		if callerMem != nil {
			digest.PendingActions = ls.describePendingActionsLocked(callerMem)
		}
		out = []BoardEntry{}
	} else if mode == "tail" {
		for i := len(all) - 1; i >= 0; i-- {
			if matches(all[i]) {
				totalMatching++
				if len(out) < limit {
					out = append(out, cloneBoardEntry(all[i]))
				}
			}
		}
		slices.Reverse(out)
	} else {
		startIdx := 0
		if sinceSeq > 0 && len(all) > 0 {
			startIdx = sort.Search(len(all), func(i int) bool { return all[i].Seq > sinceSeq })
		}
		for i := startIdx; i < len(all); i++ {
			if matches(all[i]) {
				totalMatching++
				if len(out) < limit {
					out = append(out, cloneBoardEntry(all[i]))
				}
			}
		}
	}
	if out == nil {
		out = []BoardEntry{}
	}
	if format == "compact" {
		for i := range out {
			out[i].Text = truncateText(out[i].Text, defaultCompactBoardCap)
		}
	}

	omittedCount := totalMatching - len(out)
	if format == "digest" {
		omittedCount = 0
	}
	if omittedCount < 0 {
		omittedCount = 0
	}
	truncated := omittedCount > 0
	hasMore := mode == "forward" && truncated

	var omittedBeforeSeq uint64
	if mode == "tail" && truncated && len(out) > 0 {
		omittedBeforeSeq = out[0].Seq
	}

	nextSinceSeq := sinceSeq
	if format == "digest" && lastMatchedSeq > nextSinceSeq {
		nextSinceSeq = lastMatchedSeq
	} else if len(out) > 0 {
		nextSinceSeq = out[len(out)-1].Seq
	}

	cursorAdvanced := false
	if !usedRLock && unfiltered && callerMem != nil {
		var targetSeq uint64
		switch {
		case mode == "tail":
			targetSeq = headSeq
		case format == "digest":
			if lastMatchedSeq > 0 {
				targetSeq = lastMatchedSeq
			} else if sinceSeq >= headSeq {
				targetSeq = headSeq
			}
		case len(out) > 0:
			targetSeq = out[len(out)-1].Seq
		case sinceSeq >= headSeq:
			targetSeq = headSeq
		}
		if targetSeq > 0 {
			changed := false
			pendingCleared := false
			if targetSeq > callerMem.LastReadSeq {
				callerMem.LastReadSeq = targetSeq
				changed = true
			}
			if targetSeq > callerMem.LastSeenPromptSeq {
				callerMem.LastSeenPromptSeq = targetSeq
				changed = true
			}
			if callerMem.PendingWakeSeq > 0 && callerMem.PendingWakeSeq <= callerMem.LastReadSeq {
				callerMem.PendingWakeSeq = 0
				changed = true
				pendingCleared = true
			}
			if changed {
				cursorAdvanced = true
				// Coalesced async dirty flush (cursor-only SQLite UPDATE when only read/seen seqs changed).
				if pendingCleared {
					ls.markDirtyMemberLocked(callerMem.Name)
				} else {
					ls.markDirtyCursorLocked(callerMem.Name)
				}
			}
		}
	}
	unlockBoard()

	// Optional verified artifact preview on work_reported cards (lock-free disk read).
	if opts.IncludePreview > 0 && len(out) > 0 {
		if arts, aErr := m.ensureArtifacts(ls); aErr == nil && arts != nil {
			for i := range out {
				if out[i].Action == "work_reported" && out[i].Digest != "" {
					if raw, rErr := arts.GetByDigest(out[i].Digest); rErr == nil {
						preview := utf8Prefix(string(raw), opts.IncludePreview)
						if out[i].Meta == nil {
							out[i].Meta = make(map[string]string)
						}
						out[i].Meta["artifact_preview"] = preview
					}
				}
			}
		}
	}

	return &BoardWindowResult{
		Entries:          out,
		HeadSeq:          headSeq,
		Mode:             mode,
		Format:           format,
		UnreadOnly:       unreadOnly,
		AppliedSinceSeq:  sinceSeq,
		TailRequested:    tailRequested,
		TotalMatching:    totalMatching,
		Truncated:        truncated,
		HasMore:          hasMore,
		OmittedCount:     omittedCount,
		OmittedBeforeSeq: omittedBeforeSeq,
		NextSinceSeq:     nextSinceSeq,
		CursorAdvanced:   cursorAdvanced,
		Digest:           digest,
	}, nil
}

func (ls *liveSwarm) describePendingActionsLocked(mem *MemberRecord) []string {
	var actions []string
	for _, tn := range ls.state.TaskOrder {
		t := ls.state.Tasks[tn]
		if t == nil {
			continue
		}
		if t.Status == TaskStatusActive && t.Assignee == mem.Name {
			actions = append(actions, fmt.Sprintf("active_lease:%s(g%d)", t.Name, t.Generation))
		}
		if (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) && slices.Contains(t.RequiredWitnesses, mem.Name) {
			if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name }) {
				actions = append(actions, fmt.Sprintf("pending_review:%s", t.Name))
			}
		}
		if mem.Name == RoleCoordinator && t.Status == TaskStatusReviewed && (allRequiredWitnessesReviewed(t) || isFastRejectReady(t)) {
			actions = append(actions, fmt.Sprintf("pending_resolve:%s", t.Name))
		}
	}
	for _, gid := range ls.state.AccordOrder {
		ac := ls.state.Accords[gid]
		if ac != nil && ac.Phase == nex.AccordPhaseOpen && slices.Contains(ac.Voters, mem.Name) {
			if !slices.ContainsFunc(ac.Ballots, func(b AccordBallotRecord) bool { return b.Voter == mem.Name }) {
				actions = append(actions, fmt.Sprintf("open_accord:%s", ac.GateID))
			}
		}
	}
	return actions
}

// collectPendingWorkLocked inspects all pending actionable work for mem under ls.mu.Lock().
func (ls *liveSwarm) collectPendingWorkLocked(mem *MemberRecord) (*PendingWork, uint64) {
	pw := &PendingWork{}
	for _, tn := range ls.state.TaskOrder {
		t := ls.state.Tasks[tn]
		if t == nil {
			continue
		}
		if t.Status == TaskStatusActive && t.Assignee == mem.Name {
			pw.ActiveTasks = append(pw.ActiveTasks, t.Name)
		}
		if (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) && slices.Contains(t.RequiredWitnesses, mem.Name) {
			if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name }) {
				dig, slot, _ := primaryTaskArtifact(t)
				var sz uint64
				if ref, ok := t.Artifacts[slot]; ok {
					sz = ref.Size
				}
				pw.PendingReviews = append(pw.PendingReviews, PendingReviewItem{
					TaskName:           t.Name,
					Assignee:           t.Assignee,
					Digest:             dig,
					Size:               sz,
					Summary:            truncateText(t.ReportSummary, 160),
					AcceptanceCriteria: truncateWakeTaskText(t.AcceptanceCriteria, maxWakeTaskTextLen),
				})
			}
		}
		if mem.Name == RoleCoordinator && t.Status == TaskStatusReviewed && (allRequiredWitnessesReviewed(t) || isFastRejectReady(t)) {
			pw.PendingResolves = append(pw.PendingResolves, t.Name)
		}
	}
	for _, gid := range ls.state.AccordOrder {
		ac := ls.state.Accords[gid]
		if ac != nil && ac.Phase == nex.AccordPhaseOpen && slices.Contains(ac.Voters, mem.Name) {
			if !slices.ContainsFunc(ac.Ballots, func(b AccordBallotRecord) bool { return b.Voter == mem.Name }) {
				optIDs := make([]string, 0, len(ac.Options))
				for _, o := range ac.Options {
					optIDs = append(optIDs, o.ID)
				}
				pw.OpenAccords = append(pw.OpenAccords, PendingAccordItem{
					GateID:  ac.GateID,
					Privacy: string(ac.Privacy),
					Purpose: truncateText(ac.Purpose, 160),
					Options: optIDs,
				})
			}
		}
	}

	var maxMentionSeq uint64
	if ls.state.BoardSeq > mem.LastReadSeq {
		if entries, err := ls.readBoardLocked(); err == nil {
			startIdx := 0
			if mem.LastReadSeq > 0 && len(entries) > 0 {
				startIdx = sort.Search(len(entries), func(i int) bool { return entries[i].Seq > mem.LastReadSeq })
			}
			for i := startIdx; i < len(entries); i++ {
				e := entries[i]
				if e.Seq <= mem.LastReadSeq || e.Author == mem.Name {
					continue
				}
				if e.Meta != nil && e.Meta["silent"] == "true" {
					continue
				}
				// Check actionable direct @caller chat mentions (ignoring member_spawned/task_claimed/task_finalized).
				if e.Kind == BoardKindChat && e.Action == "post" {
					if slices.Contains(e.Mentions, mem.Name) || slices.Contains(e.Mentions, "all") {
						pw.UnreadMentions = append(pw.UnreadMentions, PendingMentionItem{
							Seq:      e.Seq,
							Kind:     e.Kind,
							Action:   e.Action,
							Author:   e.Author,
							TaskName: e.TaskName,
							Text:     truncateText(e.Text, 240),
						})
						if e.Seq > maxMentionSeq {
							maxMentionSeq = e.Seq
						}
					}
				}
			}
		}
	}
	return pw, maxMentionSeq
}

// MarkWait atomically checks for blocking pending actionable work (reported/partially-reviewed
// witness tasks, settleable coordinator resolves, uncast open Accord ballots, or unread direct
// @caller mentions). If blocking pending work exists, it refuses to park (leaving WaitingExplicit=false)
// and returns structured PendingWork on WaitResult. ActiveTasks are treated as advisory so a blocked
// lease-holder can park cleanly at zero tokens (setting WaitingExplicit=true) and resume when woken.
func (m *Manager) MarkWait(swarmID, callerConvID, wakeMode string) (*WaitResult, error) {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	mode := strings.ToLower(strings.TrimSpace(wakeMode))
	if mode == "" {
		if caller == RoleCoordinator {
			mode = WakeModeEvents
		} else {
			mode = WakeModeMentions
		}
	}
	if mode != WakeModeMentions && mode != WakeModeEvents && mode != WakeModeAny {
		return nil, fmt.Errorf("invalid wake_mode %q (want mentions, events, or any)", wakeMode)
	}

	ls.mu.Lock()
	mem := ls.state.Members[caller]
	pending, maxMentionSeq := ls.collectPendingWorkLocked(mem)
	now := time.Now().UTC()
	if pending.HasBlocking() {
		// Refuse to park! Never set WaitingExplicit=true and never swallow unread entries beyond what we return.
		setMemberStateLocked(ls.state, mem, MemberStateWorking, now)
		mem.WaitingExplicit = false
		mem.WakeMode = mode
		if maxMentionSeq > mem.LastReadSeq {
			mem.LastReadSeq = maxMentionSeq
		}
		if maxMentionSeq > mem.LastSeenPromptSeq {
			mem.LastSeenPromptSeq = maxMentionSeq
		}
		mem.LastActiveAt = now
		ls.markDirtyLocked()
		cp := cloneMember(mem)
		ls.mu.Unlock()

		var parts []string
		if len(pending.PendingReviews) > 0 {
			names := make([]string, len(pending.PendingReviews))
			for i, pr := range pending.PendingReviews {
				names[i] = pr.TaskName
			}
			parts = append(parts, fmt.Sprintf("%d pending witness review(s): %s", len(names), strings.Join(names, ", ")))
		}
		if len(pending.PendingResolves) > 0 {
			parts = append(parts, fmt.Sprintf("%d reviewed task(s) ready to resolve: %s", len(pending.PendingResolves), strings.Join(pending.PendingResolves, ", ")))
		}
		if len(pending.OpenAccords) > 0 {
			gids := make([]string, len(pending.OpenAccords))
			for i, oa := range pending.OpenAccords {
				gids[i] = oa.GateID
			}
			parts = append(parts, fmt.Sprintf("%d open Accord ballot(s): %s", len(gids), strings.Join(gids, ", ")))
		}
		if len(pending.UnreadMentions) > 0 {
			parts = append(parts, fmt.Sprintf("%d unread @%s mention(s)", len(pending.UnreadMentions), caller))
		}
		return &WaitResult{
			MemberRecord: cp,
			Parked:       false,
			Reason:       "refused to park — pending actionable work exists: " + strings.Join(parts, "; "),
			PendingWork:  pending,
		}, nil
	}

	// Prevent @coordinator from parking forever if all tasks already reached terminal state under AutoSettle.
	if caller == RoleCoordinator && ls.state.AutoSettle && ls.allTasksTerminalLocked() {
		setMemberStateLocked(ls.state, mem, MemberStateWorking, now)
		mem.WaitingExplicit = false
		mem.WakeMode = mode
		mem.LastReadSeq = ls.state.BoardSeq
		mem.LastSeenPromptSeq = ls.state.BoardSeq
		mem.PendingWakeSeq = 0
		mem.LastActiveAt = now
		ls.markDirtyLocked()
		cp := cloneMember(mem)
		total := len(ls.state.TaskOrder)
		ls.mu.Unlock()
		return &WaitResult{
			MemberRecord: cp,
			Parked:       false,
			Reason:       fmt.Sprintf("SWARM COMPLETE: all %d/%d tasks are already terminal -- inspect outputs and close via nex_worker_manage(action=\"finish\", status=\"completed\", kill_members=true)", total, total),
			PendingWork:  pending,
		}, nil
	}

	// Under AutoDispatch, a free worker attempting to park immediately steals any ready,
	// non-conflicting task matching its pool in the same tool call (zero park/wake latency).
	if ls.state.AutoDispatch && mem.Role == RoleWorker && len(pending.ActiveTasks) == 0 {
		if cand := ls.findAutoDispatchTaskForWorkerLocked(mem); cand != nil {
			claimed, _, claimErr := ls.claimTaskLocked(RoleCoordinator, ClaimTaskRequest{
				SwarmID:      ls.state.SwarmID,
				TaskName:     cand.Name,
				Assignee:     mem.Name,
				SuppressWake: true,
			}, false, "", 0, false)
			if claimErr == nil && claimed != nil {
				if curMem := ls.state.Members[caller]; curMem != nil {
					mem = curMem
				}
				setMemberStateLocked(ls.state, mem, MemberStateWorking, now)
				mem.WaitingExplicit = false
				mem.WakeMode = mode
				mem.LastReadSeq = ls.state.BoardSeq
				mem.LastSeenPromptSeq = ls.state.BoardSeq
				mem.PendingWakeSeq = 0
				mem.LastActiveAt = now
				ls.dirtySet.MarkMeta()
				ls.markDirtyMemberLocked(mem.Name)
				ctxSnippet := ls.formatContextRefsSnippetLocked(claimed)
				cp := cloneMember(mem)
				eff := ls.takePostUnlockEffectsLocked()
				ls.mu.Unlock()
				m.runPostUnlockEffects(eff)
				m.scheduleActiveConvsSync()
				reason := fmt.Sprintf("auto-dispatched next ready task %q (gen=%d, witness=@%s) -- Purpose: %s | Criteria: %s",
					claimed.Name, claimed.Generation, strings.Join(claimed.RequiredWitnesses, ",@"),
					truncateWakeTaskText(claimed.Purpose, maxWakeTaskTextLen), truncateWakeTaskText(claimed.AcceptanceCriteria, maxWakeTaskTextLen))
				if len(claimed.OwnedPaths) > 0 {
					reason += fmt.Sprintf(" | Owned paths: %s", strings.Join(claimed.OwnedPaths, ", "))
				}
				if ctxSnippet != "" {
					reason += " | " + ctxSnippet
				}
				return &WaitResult{
					MemberRecord: cp,
					Parked:       false,
					Reason:       reason,
					PendingWork:  &PendingWork{ActiveTasks: []string{claimed.Name}},
				}, nil
			}
		}
	}

	setMemberStateLocked(ls.state, mem, MemberStateWaiting, now)
	mem.WaitingExplicit = true
	mem.WakeMode = mode
	mem.LastReadSeq = ls.state.BoardSeq
	mem.LastSeenPromptSeq = ls.state.BoardSeq
	mem.PendingWakeSeq = 0
	mem.LastActiveAt = now
	ls.markDirtyLocked()
	cp := cloneMember(mem)
	parkedSwarmID := ls.state.SwarmID
	parkedSeq := mem.LastReadSeq
	ls.mu.Unlock()

	m.waker.CancelStale(parkedSwarmID, caller, parkedSeq)
	m.scheduleActiveConvsSync()
	res := &WaitResult{
		MemberRecord: cp,
		Parked:       true,
	}
	if len(pending.ActiveTasks) > 0 {
		res.Reason = fmt.Sprintf("parked while holding active lease(s) (%s); resume and submit via nex_work_report once unblocked", strings.Join(pending.ActiveTasks, ", "))
		res.PendingWork = pending
	}
	return res, nil
}

// GetArtifact reads and cryptographically verifies a stored task artifact by full 64-char SHA-256 digest
// or unique 12+ char hex prefix.
func (m *Manager) GetArtifact(swarmID, digest string) ([]byte, error) {
	_, raw, err := m.GetArtifactResolved(swarmID, digest)
	return raw, err
}

// GetArtifactResolved resolves a full digest or unique 12+ char hex prefix and returns (fullDigest, raw, nil).
func (m *Manager) GetArtifactResolved(swarmID, digestOrPrefix string) (string, []byte, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return "", nil, err
	}
	arts, err := m.ensureArtifacts(ls)
	if err != nil {
		return "", nil, err
	}
	return arts.GetByDigestResolved(digestOrPrefix)
}

// ReadyTasks returns tasks currently unlocked according to Nexum CoordinationStore.ReadyTasks,
// memoized by (NexumPlanHead, Height, BoardSeq) so UI polling avoids repeated full-goal disk decrypts.
func (m *Manager) ReadyTasks(swarmID string) ([]string, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	cacheKey := fmt.Sprintf("%s|%d|%d", ls.state.NexumPlanHead, ls.state.Height, ls.state.BoardSeq)
	if ls.readyCacheKey == cacheKey {
		return slices.Clone(ls.readyCache), nil
	}
	stores, _, releaseStores, err := m.acquireSwarmStores(ls)
	if err != nil {
		return nil, err
	}
	defer releaseStores()
	specs, err := stores.Coordination.ReadyTasks(ls.state.NexumGoalID, ls.state.Height)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]string, len(ls.state.Tasks))
	for _, t := range ls.state.Tasks {
		if t.TaskID != "" {
			byID[t.TaskID] = t.Name
		}
	}
	var names []string
	for _, sp := range specs {
		if n, ok := byID[sp.ID()]; ok {
			names = append(names, n)
		}
	}
	ls.readyCacheKey = cacheKey
	ls.readyCache = slices.Clone(names)
	return names, nil
}

// DiscoverSwarmGoal wraps Nexum v2.3.1 CoordinationStore.DiscoverGoal to report per-task
// reclaimable, DependenciesMismatch, and GatesMismatch telemetry mapped to swarm task names.
func (m *Manager) DiscoverSwarmGoal(swarmID string) (*SwarmGoalDiscovery, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	ls.mu.RLock()
	goalID := ls.state.NexumGoalID
	height := ls.state.Height
	if height < 1 {
		height = 1
	}
	byID := make(map[string]string, len(ls.state.Tasks))
	for _, t := range ls.state.Tasks {
		if t != nil && t.TaskID != "" {
			byID[t.TaskID] = t.Name
		}
	}
	ls.mu.RUnlock()

	stores, _, releaseStores, err := m.acquireSwarmStores(ls)
	if err != nil {
		return nil, err
	}
	defer releaseStores()

	discovered, cacheMisses, err := stores.Coordination.DiscoverGoal(goalID, height)
	if err != nil {
		return nil, err
	}
	out := &SwarmGoalDiscovery{
		SwarmID:              swarmID,
		GoalID:               goalID,
		Height:               height,
		CacheMissValidations: cacheMisses,
		Tasks:                make([]TaskDiscoveryInfo, 0, len(discovered)),
	}
	for _, d := range discovered {
		name := byID[d.TaskID]
		if name == "" {
			name = d.Task.Nonce
		}
		info := TaskDiscoveryInfo{
			TaskName:             name,
			TaskID:               d.TaskID,
			Status:               d.Status,
			Generation:           d.Generation,
			LeaseUntilHeight:     d.LeaseUntilHeight,
			DependenciesReady:    d.DependenciesReady,
			DependenciesMismatch: d.DependenciesMismatch,
			GatesReady:           d.GatesReady,
			GatesMismatch:        d.GatesMismatch,
		}
		out.Tasks = append(out.Tasks, info)
		if d.Status == "reclaimable" {
			out.Reclaimable = append(out.Reclaimable, name)
		}
		if d.DependenciesMismatch {
			out.DependenciesMismatch = append(out.DependenciesMismatch, name)
		}
		if d.GatesMismatch {
			out.GatesMismatch = append(out.GatesMismatch, name)
		}
	}
	return out, nil
}

// SwarmStoreStats aggregates Nexum Store.Stats() across Goal, Protocol, Coordination, and Accord stores.
func (m *Manager) SwarmStoreStats(swarmID string) (*SwarmStoreStats, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	stores, _, releaseStores, err := m.acquireSwarmStores(ls)
	if err != nil {
		return nil, err
	}
	defer releaseStores()
	stats := stores.Stats(swarmID)
	return &stats, nil
}

// AggregateStoreStats sums Store.Stats() across all currently resident swarms without hydrating historical swarms.
func (m *Manager) AggregateStoreStats() SwarmStoreStats {
	m.mu.RLock()
	list := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		list = append(list, ls)
	}
	m.mu.RUnlock()

	var agg SwarmStoreStats
	for _, ls := range list {
		stores, _, releaseStores, ok := m.tryAcquireResidentStores(ls)
		if !ok {
			continue
		}
		s := stores.Stats(ls.swarmID)
		releaseStores()
		agg.Goals = addStoreStats(agg.Goals, s.Goals)
		agg.Protocols = addStoreStats(agg.Protocols, s.Protocols)
		agg.Coordination = addStoreStats(agg.Coordination, s.Coordination)
		agg.Accords = addStoreStats(agg.Accords, s.Accords)
		agg.Total = addStoreStats(agg.Total, s.Total)
	}
	return agg
}

// SwarmSettled reports whether every non-coordinator worker in swarmID is either killed or waiting.
func (m *Manager) SwarmSettled(swarmID string) bool {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return true
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	for _, mem := range ls.state.Members {
		if mem.Name == RoleCoordinator || mem.State == MemberStateKilled {
			continue
		}
		if mem.State == MemberStateWorking {
			return false
		}
	}
	return true
}

// BuildSessionStartContext returns a concise briefing injected by cmd/nectere-hook SessionStart,
// iterating all active memberships in ascending (Depth, SwarmID) order.
func (m *Manager) BuildSessionStartContext(convID string) string {
	mems := m.MembershipsForConversation(convID)
	if len(mems) == 0 {
		return ""
	}
	var blocks []string
	for _, cm := range mems {
		ls, err := m.getLiveShallow(cm.SwarmID)
		if err != nil || ls == nil || !ls.active.Load() {
			continue
		}
		ls.mu.RLock()
		if ls.state.Status == SwarmStatusActive {
			if mem := ls.state.Members[cm.MemberName]; mem != nil && mem.State != MemberStateKilled {
				blocks = append(blocks, fmt.Sprintf("<nectere_member swarm_id=%q name=%q role=%q goal=%q public_id=%q>\nYou are enrolled in an active Nectere Nexum Swarm. Use `nectere` MCP tools (`nex_board_read`, `nex_work_report`, `nex_witness_review`, `nex_accord_vote`, `nex_wait`). Call `nex_wait` when pausing for teammates.\n</nectere_member>",
					ls.state.SwarmID, mem.Name, mem.Role, truncateText(ls.state.GoalPurpose, 160), shortStr(mem.PublicID, 16)))
			}
		}
		ls.mu.RUnlock()
	}
	return strings.Join(blocks, "\n")
}

// BuildSessionStartContextWithWorkspace returns the standard swarm membership
// SessionStart context plus any active Peer Workspace Bus briefing for wsPaths.
func (m *Manager) BuildSessionStartContextWithWorkspace(convID, rootConvID string, wsPaths []string) string {
	var parts []string
	if s := m.BuildSessionStartContext(convID); s != "" {
		parts = append(parts, s)
	}
	if ws := m.BuildWorkspaceContextForHook(convID, rootConvID, wsPaths, "session-start", 0); ws != "" {
		parts = append(parts, ws)
	}
	return strings.Join(parts, "\n")
}

// BuildPreInvocationDelta returns recipient-routed unread board/Nexum deltas for PreInvocation hook injection
// across all active memberships in ascending Depth order (parent urgent/abort/mention deltas FIRST),
// capped at at most 8 swarms per turn prioritizing pending reviews/ballots -> unread mentions -> passive subscribed deltas,
// advancing LastSeenPromptSeq ONLY on emitted swarms and embedding explicit swarm_id in MCP snippets.
func (m *Manager) BuildPreInvocationDelta(convID string) string {
	mems := m.MembershipsForConversation(convID)
	if len(mems) == 0 {
		return ""
	}
	const maxDeltaSwarms = 8
	const maxDeltaEntries = 8

	type swarmDeltaBlock struct {
		ls         *liveSwarm
		memberName string
		depth      int
		swarmID    string
		newSeenSeq uint64
		block      string
	}
	var reviewBallotBlocks []swarmDeltaBlock
	var mentionBlocks []swarmDeltaBlock
	var passiveBlocks []swarmDeltaBlock
	anyCursorAdvanced := false

	for _, cm := range mems {
		// Once we already collected 8 tier-1 review/ballot blocks in ascending depth order,
		// stop scanning so a 200-swarm lazy verifier never locks 200 swarms or injects 1,600 lines.
		if len(reviewBallotBlocks) >= maxDeltaSwarms {
			break
		}
		ls, err := m.getLiveShallow(cm.SwarmID)
		if err != nil || ls == nil || !ls.active.Load() {
			continue
		}
		ls.mu.Lock()
		if ls.state.Status != SwarmStatusActive {
			ls.mu.Unlock()
			continue
		}
		mem := ls.state.Members[cm.MemberName]
		if mem == nil {
			for _, cand := range ls.state.Members {
				if cand != nil && cand.ConversationID == convID {
					mem = cand
					break
				}
			}
		}
		if mem == nil || mem.State == MemberStateKilled {
			ls.mu.Unlock()
			continue
		}

		sid := ls.state.SwarmID
		memberName := mem.Name
		var lines []string
		hasReviewOrBallot := false
		hasMention := false
		var candidateSeenSeq uint64

		if mem.RelevantBoardSeq > mem.LastSeenPromptSeq {
			entries, rErr := ls.readBoardLocked()
			if rErr == nil {
				var relevant []BoardEntry
				var highPri []BoardEntry
				var lowPri []BoardEntry
				for i := len(entries) - 1; i >= 0; i-- {
					e := entries[i]
					if e.Seq <= mem.LastSeenPromptSeq {
						break
					}
					if !ls.isEntryRelevantLocked(mem, e) {
						continue
					}
					relevant = append(relevant, e)
					isDirectMention := !isSilentEntry(e) && (slices.Contains(e.Mentions, mem.Name) || slices.Contains(e.Mentions, "all"))
					if isDirectMention {
						hasMention = true
					}
					eIntent := entryIntent(e)
					isHighSignal := isDirectMention ||
						eIntent == BoardIntentRequestReply ||
						eIntent == BoardIntentCritique ||
						eIntent == BoardIntentContract ||
						(e.Kind == BoardKindChat && e.Action == "post") ||
						e.Action == "work_reported" ||
						e.Action == "witness_reviewed" ||
						e.Action == "witness_thread" ||
						e.Action == "witness_challenged" ||
						e.Action == "accord_opened" ||
						e.Action == "accord_resolved" ||
						e.Action == "child_swarm_pruned" ||
						e.Action == "workspace_peer_message"
					if isHighSignal {
						highPri = append(highPri, e)
					} else {
						lowPri = append(lowPri, e)
					}
				}
				selected := make([]BoardEntry, 0, maxDeltaEntries)
				selectedSeqs := make(map[uint64]bool, maxDeltaEntries)
				for i := 0; i < len(highPri) && len(selected) < maxDeltaEntries; i++ {
					selected = append(selected, highPri[i])
					selectedSeqs[highPri[i].Seq] = true
				}
				for i := 0; i < len(lowPri) && len(selected) < maxDeltaEntries; i++ {
					selected = append(selected, lowPri[i])
					selectedSeqs[lowPri[i].Seq] = true
				}
				sort.Slice(selected, func(i, j int) bool { return selected[i].Seq < selected[j].Seq })

				for _, e := range selected {
					chTag := ""
					if ch := entryChannel(e); ch != "" {
						chTag = " [#" + ch + "]"
					}
					silentTag := ""
					if isSilentEntry(e) {
						silentTag = " (silent)"
					}
					line := fmt.Sprintf("- #%d [%s/%s]%s%s @%s: %s", e.Seq, e.Kind, e.Action, chTag, silentTag, e.Author, truncateText(e.Text, 160))
					if e.Digest != "" {
						line += fmt.Sprintf(" [sha256:%s]", e.Digest)
					}
					lines = append(lines, line)
				}
				if omitted := len(relevant) - len(selected); omitted > 0 {
					var oldestOmitted uint64
					for _, e := range relevant {
						if selectedSeqs[e.Seq] {
							continue
						}
						if oldestOmitted == 0 || e.Seq < oldestOmitted {
							oldestOmitted = e.Seq
						}
					}
					sinceCursor := uint64(0)
					if oldestOmitted > 0 {
						sinceCursor = oldestOmitted - 1
					}
					lines = append(lines, fmt.Sprintf("- (+%d relevant omitted; call `nex_board_read(swarm_id=%q, since_seq=%d)`)", omitted, sid, sinceCursor))
				}
			}
			candidateSeenSeq = ls.state.BoardSeq
		}

		// Highlight pending witness reviews (including partially-reviewed TaskStatusReviewed, excluding fast-rejected!)
		// with digest, criteria, split calibration, & explicit swarm_id.
		for _, tn := range ls.state.TaskOrder {
			t := ls.state.Tasks[tn]
			if t == nil {
				continue
			}
			if (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) && slices.Contains(t.RequiredWitnesses, mem.Name) {
				alreadyReviewed := slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name })
				if !alreadyReviewed {
					hasReviewOrBallot = true
					dig, slot, _ := primaryTaskArtifact(t)
					var sz uint64
					if ref, ok := t.Artifacts[slot]; ok {
						sz = ref.Size
					}
					cal := ls.formatSplitCalibrationForWitnessLocked(t, mem.Name)
					lines = append(lines, fmt.Sprintf("- [ACTION NEEDED] Task %q (assignee=@%s, sha256=%s, %d bytes) awaits your WitnessReview. Criteria: %s -> call `nex_artifact_read(swarm_id=%q, task_name=%q)` then `nex_witness_review(swarm_id=%q, task_name=%q, dissent=false|true, assessment=\"...\")`.%s",
						t.Name, t.Assignee, dig, sz, truncateWakeTaskText(t.AcceptanceCriteria, maxWakeTaskTextLen), sid, t.Name, sid, t.Name, cal))
				}
			}
		}
		for _, gid := range ls.state.AccordOrder {
			ac := ls.state.Accords[gid]
			if ac != nil && ac.Phase == nex.AccordPhaseOpen && slices.Contains(ac.Voters, mem.Name) {
				alreadyVoted := slices.ContainsFunc(ac.Ballots, func(b AccordBallotRecord) bool { return b.Voter == mem.Name })
				if !alreadyVoted {
					hasReviewOrBallot = true
					var optIDs []string
					for _, o := range ac.Options {
						optIDs = append(optIDs, o.ID)
					}
					lines = append(lines, fmt.Sprintf("- [BALLOT NEEDED] Accord %q (%s, options=[%s]) awaits your vote -> call `nex_accord_vote(swarm_id=%q, gate_id=%q, option_id=\"<id>\", rationale=\"...\")`.",
						ac.GateID, ac.Privacy, strings.Join(optIDs, ", "), sid, ac.GateID))
				}
			}
		}
		headSeq := ls.state.BoardSeq
		depth := ls.depth
		if len(lines) == 0 && candidateSeenSeq > mem.LastSeenPromptSeq {
			mem.LastSeenPromptSeq = candidateSeenSeq
			ls.markDirtyCursorLocked(memberName)
			anyCursorAdvanced = true
		}
		ls.mu.Unlock()

		if len(lines) == 0 {
			continue
		}
		blk := swarmDeltaBlock{
			ls:         ls,
			memberName: memberName,
			depth:      depth,
			swarmID:    sid,
			newSeenSeq: candidateSeenSeq,
			block:      fmt.Sprintf("<nectere_board_delta swarm_id=%q head_seq=%d>\n%s\n</nectere_board_delta>", sid, headSeq, strings.Join(lines, "\n")),
		}
		switch {
		case hasReviewOrBallot:
			reviewBallotBlocks = append(reviewBallotBlocks, blk)
		case hasMention:
			mentionBlocks = append(mentionBlocks, blk)
		default:
			passiveBlocks = append(passiveBlocks, blk)
		}
	}

	if len(reviewBallotBlocks) == 0 && len(mentionBlocks) == 0 && len(passiveBlocks) == 0 {
		if anyCursorAdvanced {
			m.scheduleActiveConvsSync()
		}
		return ""
	}
	chosen := make([]swarmDeltaBlock, 0, maxDeltaSwarms)
	for i := 0; i < len(reviewBallotBlocks) && len(chosen) < maxDeltaSwarms; i++ {
		chosen = append(chosen, reviewBallotBlocks[i])
	}
	for i := 0; i < len(mentionBlocks) && len(chosen) < maxDeltaSwarms; i++ {
		chosen = append(chosen, mentionBlocks[i])
	}
	for i := 0; i < len(passiveBlocks) && len(chosen) < maxDeltaSwarms; i++ {
		chosen = append(chosen, passiveBlocks[i])
	}
	// Preserve ascending (Depth, SwarmID) order so parent urgent/abort deltas appear FIRST.
	sort.Slice(chosen, func(i, j int) bool {
		if chosen[i].depth != chosen[j].depth {
			return chosen[i].depth < chosen[j].depth
		}
		return chosen[i].swarmID < chosen[j].swarmID
	})
	// Advance LastSeenPromptSeq ONLY on the <=8 actually emitted swarms so unemitted passive
	// swarms retain their unread cursors for subsequent turns.
	for _, c := range chosen {
		if c.newSeenSeq == 0 || c.ls == nil {
			continue
		}
		c.ls.mu.Lock()
		if mem := c.ls.state.Members[c.memberName]; mem != nil && c.newSeenSeq > mem.LastSeenPromptSeq {
			mem.LastSeenPromptSeq = c.newSeenSeq
			c.ls.markDirtyCursorLocked(c.memberName)
			anyCursorAdvanced = true
		}
		c.ls.mu.Unlock()
	}
	if anyCursorAdvanced {
		m.scheduleActiveConvsSync()
	}

	out := make([]string, len(chosen))
	for i, c := range chosen {
		out[i] = c.block
	}
	return strings.Join(out, "\n")
}

// BuildPreInvocationDeltaWithWorkspace returns the standard swarm PreInvocation
// delta plus any version-gated Peer Workspace Bus delta for wsPaths.
func (m *Manager) BuildPreInvocationDeltaWithWorkspace(convID, rootConvID string, wsPaths []string, invocationNum int) string {
	var parts []string
	if s := m.BuildPreInvocationDelta(convID); s != "" {
		parts = append(parts, s)
	}
	if ws := m.BuildWorkspaceContextForHook(convID, rootConvID, wsPaths, "pre-invocation", invocationNum); ws != "" {
		parts = append(parts, ws)
	}
	return strings.Join(parts, "\n")
}

// CheckStopGuard implements the swarm_park_guard equivalent for Nexum Swarms across
// all active memberships in ascending (Depth, SwarmID) order:
// prevents a member from exiting silently while holding an unreturned non-delegated
// TaskLease, pending WitnessReview/Accord ballot, active workers, OR when a new unread
// targeted event arrived after MarkWait set WaitingExplicit=true.
// Exempts delegated parent tasks (TaskStatusActive with an active child swarm in
// DelegatedChildSwarmID/ChildSwarmIDs) while requiring WaitingExplicit across active child swarms.
func (m *Manager) CheckStopGuard(convID string) (bool, string) {
	mems := m.MembershipsForConversation(convID)
	if len(mems) == 0 {
		return false, ""
	}

	hasActiveChildCoord := false
	for _, cm := range mems {
		if cm.Depth > 0 && cm.Role == RoleCoordinator {
			hasActiveChildCoord = true
			break
		}
	}

	for _, cm := range mems {
		ls, err := m.getLiveShallow(cm.SwarmID)
		if err != nil || ls == nil || !ls.active.Load() {
			continue
		}
		ls.mu.Lock()
		if ls.state.Status != SwarmStatusActive {
			ls.mu.Unlock()
			continue
		}
		mem := ls.state.Members[cm.MemberName]
		if mem == nil {
			for _, cand := range ls.state.Members {
				if cand != nil && cand.ConversationID == convID {
					mem = cand
					break
				}
			}
		}
		if mem == nil || mem.State == MemberStateKilled {
			ls.mu.Unlock()
			continue
		}

		// Post-wait race guard: even when WaitingExplicit==true, if BoardSeq > LastReadSeq AND
		// a new unread mention, review, finalization, or Accord ballot targets mem, clear
		// WaitingExplicit and return continue so the turn handles it immediately!
		if mem.WaitingExplicit {
			if ls.state.BoardSeq > mem.LastReadSeq {
				if reason := ls.checkPostWaitEventTargetingLocked(mem); reason != "" {
					mem.WaitingExplicit = false
					setMemberStateLocked(ls.state, mem, MemberStateWorking, time.Now().UTC())
					ls.markDirtyLocked()
					ls.mu.Unlock()
					return true, reason
				}
			}
			ls.mu.Unlock()
			continue
		}

		// 1. Worker holding an active (unreported, non-delegated) TaskLease, or witness with unreviewed Reported/Reviewed task.
		for _, tn := range ls.state.TaskOrder {
			t := ls.state.Tasks[tn]
			if t == nil {
				continue
			}
			if t.Status == TaskStatusActive && t.Assignee == mem.Name {
				if ls.hasActiveChildSwarmLocked(t) {
					continue
				}
				reason := fmt.Sprintf("You still hold active Nexum TaskLease %q (gen %d). Submit your deliverable with `nex_work_report` (or call `nex_wait` if blocked on a teammate).", t.Name, t.Generation)
				ls.mu.Unlock()
				return true, reason
			}
			if (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) && slices.Contains(t.RequiredWitnesses, mem.Name) {
				if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name }) {
					reason := fmt.Sprintf("Task %q is awaiting your independent WitnessReview. Call `nex_witness_review(swarm_id=%q, task_name=%q, dissent=false|true, assessment=\"...\")` before stopping.", t.Name, ls.state.SwarmID, t.Name)
					ls.mu.Unlock()
					return true, reason
				}
			}
		}

		// 2. Voter with an uncast ballot on an open Accord.
		for _, gid := range ls.state.AccordOrder {
			ac := ls.state.Accords[gid]
			if ac != nil && ac.Phase == nex.AccordPhaseOpen && slices.Contains(ac.Voters, mem.Name) {
				if !slices.ContainsFunc(ac.Ballots, func(b AccordBallotRecord) bool { return b.Voter == mem.Name }) {
					reason := fmt.Sprintf("Open Accord %q (%s) is awaiting your ballot. Cast it with `nex_accord_vote(swarm_id=%q, gate_id=%q, option_id=\"<id>\", rationale=\"...\")` before stopping.", ac.GateID, ac.Privacy, ls.state.SwarmID, ac.GateID)
					ls.mu.Unlock()
					return true, reason
				}
			}
		}

		// 3. Coordinator ending turn with unreported/unresolved active workers without calling nex_wait.
		if mem.Name == RoleCoordinator {
			var working []string
			for _, other := range ls.state.Members {
				if other.Name != RoleCoordinator && other.State == MemberStateWorking {
					working = append(working, "@"+other.Name)
				}
			}
			if len(working) > 0 && ls.state.BoardSeq > mem.LastReadSeq {
				reason := fmt.Sprintf("Unread Nexum board updates exist through #%d while workers (%s) are active. Call `nex_board_read` or `nex_wait`.", ls.state.BoardSeq, strings.Join(working, ", "))
				ls.mu.Unlock()
				return true, reason
			}
			// Dual-enrolled parent worker coordinating an active child swarm MUST explicitly park on child swarm via nex_wait.
			if hasActiveChildCoord && cm.Depth > 0 && !mem.WaitingExplicit {
				reason := fmt.Sprintf("You are coordinating active child swarm %s without parking. Call `nex_wait(swarm_id=\"all\")` before stopping.", ls.state.SwarmID)
				ls.mu.Unlock()
				return true, reason
			}
		}
		ls.mu.Unlock()
	}

	return false, ""
}

// checkPostWaitEventTargetingLocked inspects entries > mem.LastReadSeq after MarkWait to catch
// race-window mentions, review requests, witness completions, task finalizations, or Accord ballots.
func (ls *liveSwarm) checkPostWaitEventTargetingLocked(mem *MemberRecord) string {
	entries, err := ls.readBoardLocked()
	if err != nil {
		return ""
	}
	startIdx := 0
	if mem.LastReadSeq > 0 && len(entries) > 0 {
		startIdx = sort.Search(len(entries), func(i int) bool { return entries[i].Seq > mem.LastReadSeq })
	}
	for i := startIdx; i < len(entries); i++ {
		e := entries[i]
		if e.Seq <= mem.LastReadSeq {
			continue
		}
		if e.Meta != nil && e.Meta["silent"] == "true" {
			continue
		}
		mentioned := slices.Contains(e.Mentions, mem.Name) || slices.Contains(e.Mentions, "all")
		switch {
		case e.Kind == BoardKindChat && e.Action == "post" && e.Author != mem.Name && mentioned:
			return fmt.Sprintf("New @%s board mention arrived at #%d from @%s after nex_wait: %s", mem.Name, e.Seq, e.Author, truncateText(e.Text, 140))
		case e.Action == "work_reported" && e.Author != mem.Name && mentioned:
			t := ls.state.Tasks[e.TaskName]
			if t == nil || ((t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) &&
				!slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name })) {
				return fmt.Sprintf("New work_reported arrived at #%d on task %q targeting @%s. Review it before parking.", e.Seq, e.TaskName, mem.Name)
			}
		case e.Action == "witness_reviewed" && e.Author != mem.Name && mem.Name == RoleCoordinator:
			if t := ls.state.Tasks[e.TaskName]; t != nil && t.Status == TaskStatusReviewed && (allRequiredWitnessesReviewed(t) || isFastRejectReady(t)) {
				return fmt.Sprintf("Witness review completed on task %q at #%d after nex_wait. Resolve it with `nex_task_resolve`.", e.TaskName, e.Seq)
			}
		case e.Action == "task_finalized" && e.Author != mem.Name && mentioned:
			return fmt.Sprintf("Task %q was finalized at #%d after nex_wait. Inspect the outcome via `nex_board_read(unread_only=true)`.", e.TaskName, e.Seq)
		case e.Action == "accord_opened" && e.Author != mem.Name && mentioned:
			return fmt.Sprintf("Open Accord %q arrived at #%d targeting @%s. Cast your ballot with `nex_accord_vote`.", e.AccordGateID, e.Seq, mem.Name)
		case e.Action == "accord_resolved" && (mentioned || mem.Name == RoleCoordinator):
			return fmt.Sprintf("Accord %q resolved at #%d after nex_wait. Inspect the decision via `nex_board_read(unread_only=true)`.", e.AccordGateID, e.Seq)
		}
	}
	return ""
}

// ResolvePendingAttention lets a human approve/deny a strict-mode pending permission
// or answer a pending ask_question directly from the Nectere AuxPane UI.
func (m *Manager) ResolvePendingAttention(ctx context.Context, swarmID, eventID string, allow bool, answerText string) error {
	ls, err := m.getLive(swarmID)
	if err != nil {
		return err
	}
	ls.mu.Lock()
	idx := -1
	for i := range ls.state.Attention {
		if ls.state.Attention[i].ID == eventID && ls.state.Attention[i].Pending {
			idx = i
			break
		}
	}
	if idx < 0 {
		ls.mu.Unlock()
		return fmt.Errorf("pending attention event %q not found", eventID)
	}
	ev := ls.state.Attention[idx]
	ls.mu.Unlock()

	if m.ls == nil {
		return errors.New("language server unavailable")
	}
	switch ev.Kind {
	case "pending_permission":
		deny := ""
		if !allow {
			deny = nonEmpty(answerText, "Denied from Nectere UI")
		}
		if err := m.ls.HandlePermission(ctx, ev.ConversationID, ev.TrajectoryID, ev.StepIndex, allow, "PERMISSION_SCOPE_CONVERSATION", deny); err != nil {
			return err
		}
	case "pending_question":
		var qs []lsclient.AskQuestionEntry
		_ = json.Unmarshal([]byte(ev.Detail), &qs)
		for i := range qs {
			qs[i].WriteInResponse = nonEmpty(answerText, "Proceed with recommended approach")
		}
		if err := m.ls.HandleAskQuestion(ctx, ev.ConversationID, ev.TrajectoryID, ev.StepIndex, qs); err != nil {
			return err
		}
	default:
		return fmt.Errorf("event %q is not actionable", eventID)
	}

	ls.mu.Lock()
	ls.state.Attention[idx].Pending = false
	ls.state.Attention[idx].Summary += " [RESOLVED BY USER]"
	_ = ls.persistStateLocked()
	boardSeq := ls.state.BoardSeq
	ls.mu.Unlock()
	m.notifyChange(swarmID, boardSeq)
	return nil
}

// ResolvePendingAttentionAnswers submits validated per-question responses
// (single-select, multi-select, write-in, or skipped) for a pending ask_question event.
func (m *Manager) ResolvePendingAttentionAnswers(ctx context.Context, swarmID, eventID string, answers []AttentionQuestionAnswer) error {
	if len(answers) == 0 {
		return errors.New("at least one question answer is required")
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return err
	}
	ls.mu.Lock()
	idx := -1
	for i := range ls.state.Attention {
		if ls.state.Attention[i].ID == eventID && ls.state.Attention[i].Pending {
			idx = i
			break
		}
	}
	if idx < 0 {
		ls.mu.Unlock()
		return fmt.Errorf("pending attention event %q not found", eventID)
	}
	ev := ls.state.Attention[idx]
	ls.mu.Unlock()

	if ev.Kind != "pending_question" {
		return fmt.Errorf("event %q is not a pending question", eventID)
	}
	if m.ls == nil {
		return errors.New("language server unavailable")
	}

	var qs []lsclient.AskQuestionEntry
	if len(ev.Questions) > 0 {
		qs = make([]lsclient.AskQuestionEntry, len(ev.Questions))
		copy(qs, ev.Questions)
	} else if trimmed := strings.TrimSpace(ev.Detail); strings.HasPrefix(trimmed, "[") {
		if err := json.Unmarshal([]byte(trimmed), &qs); err != nil {
			return fmt.Errorf("invalid stored question payload: %w", err)
		}
	} else {
		qs = []lsclient.AskQuestionEntry{{Question: nonEmpty(trimmed, ev.Summary)}}
	}
	if len(qs) == 0 {
		return errors.New("pending question contains no entries")
	}

	seen := make(map[int]bool, len(answers))
	for _, ans := range answers {
		qi := ans.QuestionIndex
		if qi < 0 || qi >= len(qs) {
			return fmt.Errorf("question_index %d out of range (0..%d)", qi, len(qs)-1)
		}
		if seen[qi] {
			return fmt.Errorf("duplicate answer for question_index %d", qi)
		}
		seen[qi] = true

		if ans.Skipped {
			qs[qi].SelectedOptionIDs = nil
			qs[qi].WriteInResponse = ""
			qs[qi].Skipped = true
			continue
		}

		validIDs := make(map[string]bool, len(qs[qi].Options))
		for _, opt := range qs[qi].Options {
			validIDs[opt.ID] = true
		}
		dedup := make([]string, 0, len(ans.SelectedOptionIDs))
		picked := make(map[string]bool, len(ans.SelectedOptionIDs))
		for _, rawID := range ans.SelectedOptionIDs {
			id := strings.TrimSpace(rawID)
			if id == "" || picked[id] {
				continue
			}
			if !validIDs[id] {
				return fmt.Errorf("question %d: unknown option %q", qi+1, id)
			}
			picked[id] = true
			dedup = append(dedup, id)
		}
		if !qs[qi].IsMultiSelect && len(dedup) > 1 {
			return fmt.Errorf("question %d allows only one selected option", qi+1)
		}
		writeIn := strings.TrimSpace(ans.WriteInResponse)
		if len(dedup) == 0 && writeIn == "" {
			return fmt.Errorf("question %d requires a selection, write-in response, or skip", qi+1)
		}
		qs[qi].SelectedOptionIDs = dedup
		qs[qi].WriteInResponse = writeIn
		qs[qi].Skipped = false
	}
	for i := range qs {
		if !seen[i] {
			return fmt.Errorf("missing answer for question %d", i+1)
		}
	}

	if err := m.ls.HandleAskQuestion(ctx, ev.ConversationID, ev.TrajectoryID, ev.StepIndex, qs); err != nil {
		return err
	}

	noun := "questions"
	if len(qs) == 1 {
		noun = "question"
	}
	ls.mu.Lock()
	ls.state.Attention[idx].Pending = false
	ls.state.Attention[idx].Questions = qs
	ls.state.Attention[idx].Summary = fmt.Sprintf("Answered %d %s [RESOLVED BY USER]", len(qs), noun)
	_ = ls.persistStateLocked()
	boardSeq := ls.state.BoardSeq
	ls.mu.Unlock()
	m.notifyChange(swarmID, boardSeq)
	return nil
}

// --- Internal watchdog & wakeRouter callbacks ---

func (m *Manager) collectWatchedMembers() []watchedMember {
	watched, _, _, _ := m.collectWatchdogState(defaultWitnessStallTimeout, defaultActiveStallTimeout)
	return watched
}

func (m *Manager) collectWatchdogState(stallTimeout, activeTimeout time.Duration) ([]watchedMember, []pendingWakeMember, []stalledReviewTask, []stalledActiveTask) {
	m.mu.RLock()
	list := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls.active.Load() {
			list = append(list, ls)
		}
	}
	m.mu.RUnlock()

	now := time.Now().UTC()
	var watched []watchedMember
	var pendingWakes []pendingWakeMember
	var stalledReviews []stalledReviewTask
	var stalledActive []stalledActiveTask

	for _, ls := range list {
		ls.mu.Lock()
		if ls.state.Status != SwarmStatusActive {
			ls.mu.Unlock()
			continue
		}
		var coordConv, coordModel string
		if cm := ls.state.Members[RoleCoordinator]; cm != nil && cm.State != MemberStateKilled {
			coordConv = cm.ConversationID
			coordModel = cm.ModelEnum
		}
		for _, mem := range ls.state.Members {
			if mem == nil || mem.State == MemberStateKilled || mem.ConversationID == "" {
				continue
			}
			// Missed-wake reconciliation applies to ALL active members including @coordinator.
			if mem.PendingWakeSeq > mem.LastReadSeq && mem.PendingWakeSeq > mem.LastWokenSeq {
				pendingWakes = append(pendingWakes, pendingWakeMember{
					swarmID:        ls.state.SwarmID,
					memberName:     mem.Name,
					convID:         mem.ConversationID,
					modelEnum:      mem.ModelEnum,
					pendingWakeSeq: mem.PendingWakeSeq,
					lastReadSeq:    mem.LastReadSeq,
				})
			}
			// Never hijack the user's own @coordinator conversation; supervise spawned workers/verifiers.
			if mem.Name == RoleCoordinator {
				continue
			}
			watched = append(watched, watchedMember{
				swarmID:          ls.state.SwarmID,
				swarmGoal:        ls.state.GoalPurpose,
				memberName:       mem.Name,
				convID:           mem.ConversationID,
				permissionPolicy: normalizePolicy(nonEmpty(mem.PermissionPolicy, ls.state.PermissionPolicy)),
				workspaceURIs:    slices.Clone(ls.state.WorkspaceURIs),
			})
		}

		// Collect reported tasks exceeding witness stallTimeout for 90s witness liveness fallback.
		if stallTimeout > 0 {
			for _, tn := range ls.state.TaskOrder {
				t := ls.state.Tasks[tn]
				if t == nil || t.Status != TaskStatusReported || len(t.RequiredWitnesses) == 0 {
					continue
				}
				repAt := t.UpdatedAt
				if t.ReportedAt != nil && !t.ReportedAt.IsZero() {
					repAt = *t.ReportedAt
				}
				if now.Sub(repAt) < stallTimeout {
					continue
				}
				var unreviewed []stalledWitnessInfo
				for _, wn := range t.RequiredWitnesses {
					if slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == wn }) {
						continue
					}
					wm := ls.state.Members[wn]
					if wm == nil || wm.State == MemberStateKilled {
						unreviewed = append(unreviewed, stalledWitnessInfo{name: wn, killed: true})
					} else {
						unreviewed = append(unreviewed, stalledWitnessInfo{
							name:      wn,
							convID:    wm.ConversationID,
							modelEnum: wm.ModelEnum,
							killed:    false,
						})
					}
				}
				if len(unreviewed) > 0 {
					dig, _, _ := primaryTaskArtifact(t)
					stalledReviews = append(stalledReviews, stalledReviewTask{
						swarmID:             ls.state.SwarmID,
						taskName:            t.Name,
						generation:          t.Generation,
						assignee:            t.Assignee,
						digest:              dig,
						summary:             t.ReportSummary,
						criteria:            t.AcceptanceCriteria,
						boardSeq:            ls.state.BoardSeq,
						reportedAt:          repAt,
						coordConvID:         coordConv,
						coordModel:          coordModel,
						unreviewedWitnesses: unreviewed,
					})
				}
			}
		}
		// Collect active tasks whose assigned worker has been idle past activeTimeout,
		// skipping delegated parent tasks while any child swarm in ChildSwarmIDs is active.
		if activeTimeout > 0 {
			for _, tn := range ls.state.TaskOrder {
				t := ls.state.Tasks[tn]
				if t == nil || t.Status != TaskStatusActive || t.Assignee == "" || t.Assignee == RoleCoordinator {
					continue
				}
				if ls.hasActiveChildSwarmLocked(t) {
					continue
				}
				am := ls.state.Members[t.Assignee]
				lastActivity := t.UpdatedAt
				if am != nil && am.LastActiveAt.After(lastActivity) {
					lastActivity = am.LastActiveAt
				}
				if now.Sub(lastActivity) < activeTimeout {
					continue
				}
				item := stalledActiveTask{
					swarmID:     ls.state.SwarmID,
					taskName:    t.Name,
					generation:  t.Generation,
					assignee:    t.Assignee,
					purpose:     t.Purpose,
					criteria:    t.AcceptanceCriteria,
					boardSeq:    ls.state.BoardSeq,
					coordConvID: coordConv,
					coordModel:  coordModel,
				}
				if am == nil || am.State == MemberStateKilled {
					item.assigneeKilled = true
				} else {
					item.assigneeConvID = am.ConversationID
					item.assigneeModel = am.ModelEnum
					item.assigneeRequested = am.ModelRequested
					item.assigneeLabel = am.ModelLabel
				}
				stalledActive = append(stalledActive, item)
			}
		}
		ls.mu.Unlock()
	}
	return watched, pendingWakes, stalledReviews, stalledActive
}

func (m *Manager) recoverStalledActiveTask(sa stalledActiveTask) {
	modelEnum := sa.assigneeModel
	escNote := ""

	// Check horizontal quota/congestion/429 spillover BEFORE acquiring ls.mu.Lock() so no
	// Language Server RPC is ever executed while holding swarm state locks.
	var cascadedRes lsclient.ResolvedModel
	var cascadedAlias, cascadeNote, cascadedBucket string
	var cascadedFallbackFrom3P bool
	if m.ls != nil {
		cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if InferModelCostRank(sa.assigneeLabel, sa.assigneeModel, sa.assigneeRequested) == 1 {
			res, rAlias, cNote, cErr := ResolveLiteWithCascade(cctx, m.ls, "flash-lite")
			if cErr == nil && cNote != "" && res.Enum != "" {
				cascadedRes = res
				cascadedAlias = rAlias
				cascadeNote = cNote
			}
		}
		if cascadeNote == "" {
			if liveModels, mErr := m.ls.GetModels(cctx); mErr == nil && len(liveModels) > 0 {
				if m.bucketCtrl != nil {
					m.bucketCtrl.UpdateFromModels(liveModels)
				}
				if m.quotaCtrl != nil {
					m.quotaCtrl.UpdateFromModels(liveModels)
				}
				bid := ""
				if m.bucketCtrl != nil {
					bid = m.bucketCtrl.BucketForModel(sa.assigneeModel, sa.assigneeLabel)
				}
				needHorizontal := false
				if m.bucketCtrl != nil && bid != "" {
					needHorizontal = m.bucketCtrl.IsBucketFrozen(bid) ||
						m.bucketCtrl.Recent429Count(bid) >= 2 ||
						m.bucketCtrl.IsVerifierReserveActive(bid) ||
						m.bucketCtrl.IsBucketDegradedQuota(bid)
				}
				if !needHorizontal && m.CongestionSnapshot().IsDegraded(sa.assigneeModel, sa.assigneeLabel) {
					needHorizontal = true
				}
				if needHorizontal {
					if ls, lErr := m.getLiveShallow(sa.swarmID); lErr == nil {
						ls.mu.RLock()
						var memSnap MemberRecord
						hasMem := false
						strictCF := ls.state.RequireStrictCrossFamily
						if am := ls.state.Members[sa.assignee]; am != nil {
							memSnap = *am
							hasMem = true
						}
						ls.mu.RUnlock()
						if hasMem {
							reqModel := nonEmpty(memSnap.ModelRequested, nonEmpty(memSnap.ModelEnum, memSnap.ModelLabel))
							if dec, dErr := ResolveModelWithCascadeFromModels(liveModels, CascadeRequest{
								Requested:                reqModel,
								Role:                     memSnap.Role,
								CostTier:                 memSnap.CostTier,
								AllowSpillover:           true,
								RequireStrictCrossFamily: strictCF,
								WarmLease:                memSnap.KickoffDelivered,
								CurrentEnum:              memSnap.ModelEnum,
								CurrentLabel:             memSnap.ModelLabel,
								LastSwitchAt:             memSnap.LastModelSwitchAt,
								HorizontalSwitches:       memSnap.HorizontalSwitches,
								Buckets:                  m.bucketCtrl,
								Congestion:               m.CongestionSnapshot(),
							}); dErr == nil && dec.Resolved.Enum != "" && !strings.EqualFold(dec.Resolved.Enum, memSnap.ModelEnum) {
								cascadedRes = dec.Resolved
								cascadedAlias = nonEmpty(dec.Alias, dec.Resolved.Enum)
								cascadeNote = nonEmpty(dec.Note, fmt.Sprintf("horizontal cascade (%s)", nonEmpty(dec.Operator, "op_a")))
								cascadedBucket = dec.BucketID
								cascadedFallbackFrom3P = dec.FallbackFrom3P
							}
						}
					}
				}
			}
		}
		cancel()
	}

	if ls, err := m.getLiveShallow(sa.swarmID); err == nil {
		ls.mu.Lock()
		if cascadeNote != "" {
			if am := ls.state.Members[sa.assignee]; am != nil && am.State != MemberStateKilled {
				prevLabel := nonEmpty(am.ModelLabel, nonEmpty(am.ModelRequested, "default"))
				prevReq := nonEmpty(am.ModelRequested, prevLabel)
				nextFam := inferModelFamily(cascadedRes.Label, cascadedRes.Enum, cascadedAlias)
				am.ModelRequested = cascadedAlias
				am.ModelEnum = cascadedRes.Enum
				am.ModelLabel = cascadedRes.Label
				am.ModelFamily = nextFam
				am.CostTier = CostTierFromRank(InferModelCostRank(cascadedRes.Label, cascadedRes.Enum, cascadedAlias))
				if cascadedBucket != "" {
					am.BucketID = cascadedBucket
				} else if m.bucketCtrl != nil {
					am.BucketID = m.bucketCtrl.BucketForModel(cascadedRes.Enum, cascadedRes.Label)
				}
				if cascadedFallbackFrom3P {
					if am.OriginalModel == "" {
						am.OriginalModel = prevReq
					}
					am.FallbackFrom3P = true
				}
				now := m.nowForLineage().UTC()
				am.LastModelSwitchAt = now
				am.LastActiveAt = now
				am.HorizontalSwitches++
				ls.state.UpdatedAt = now
				meta := map[string]string{
					"from_model": prevLabel,
					"to_model":   cascadedRes.Label,
					"to_enum":    cascadedRes.Enum,
					"to_alias":   cascadedAlias,
				}
				if am.BucketID != "" {
					meta["bucket_id"] = am.BucketID
				}
				if cascadedFallbackFrom3P {
					meta["fallback_from_3p"] = "true"
					meta["original_model"] = am.OriginalModel
				}
				_, _ = ls.appendBoardLocked(BoardEntry{
					Kind:     BoardKindSystem,
					Action:   "model_cascaded",
					Author:   RoleCoordinator,
					Mentions: []string{sa.assignee},
					TaskName: sa.taskName,
					Text:     fmt.Sprintf("Quota-cascaded @%s from %s -> %s (%s): %s", sa.assignee, prevLabel, cascadedRes.Label, cascadedRes.Enum, cascadeNote),
					Meta:     meta,
				})
				ls.state.Attention = append(ls.state.Attention, AttentionEvent{
					ID:         fmt.Sprintf("cascade-%s-%d", sa.assignee, ls.state.BoardSeq),
					Timestamp:  now,
					MemberName: sa.assignee,
					Kind:       "model_cascaded",
					Summary:    fmt.Sprintf("Quota-cascaded @%s: %s -> %s", sa.assignee, prevLabel, cascadedRes.Label),
					Detail:     cascadeNote,
				})
				if len(ls.state.Attention) > maxAttentionEvents {
					ls.state.Attention = ls.state.Attention[len(ls.state.Attention)-maxAttentionEvents:]
				}
				modelEnum = am.ModelEnum
				escNote = fmt.Sprintf(" (quota-cascaded to %s)", cascadedRes.Label)
				ls.markDirtyLocked()
			}
		} else if ls.state.AutoEscalate {
			if newLabel, ok := ls.escalateMemberLocked(sa.assignee, fmt.Sprintf("active lease %q stayed IDLE past recovery threshold", sa.taskName)); ok {
				escNote = fmt.Sprintf(" (auto-escalated to %s)", newLabel)
				if am := ls.state.Members[sa.assignee]; am != nil {
					modelEnum = am.ModelEnum
				}
				ls.markDirtyLocked()
			}
		}
		ls.mu.Unlock()
	}
	actionHint := fmt.Sprintf("- [ACTIVE LEASE RECOVERY%s] Task %q (gen=%d) is still ACTIVE and leased to you (Purpose: %s | Criteria: %s). Do NOT call nex_wait until you have submitted your deliverable via `nex_work_report(task_name=%q, content=\"...\", summary=\"...\", park=true)` using exact lowercase snake_case keys.",
		escNote, sa.taskName, sa.generation, truncateWakeTaskText(sa.purpose, maxWakeTaskTextLen), truncateWakeTaskText(sa.criteria, maxWakeTaskTextLen), sa.taskName)
	m.waker.ScheduleEvent(wakeRequest{
		swarmID:      sa.swarmID,
		memberName:   sa.assignee,
		convID:       sa.assigneeConvID,
		modelEnum:    modelEnum,
		seq:          sa.boardSeq,
		reason:       fmt.Sprintf("active lease recovery on task %q%s", sa.taskName, escNote),
		actionPrompt: actionHint,
		urgent:       true,
		commitment:   true,
	})
}

func (m *Manager) escalateStalledActiveTask(sa stalledActiveTask, cause string) {
	m.recordAttention(sa.swarmID, AttentionEvent{
		ID:         fmt.Sprintf("active-stall-%s-%d-%s", sa.taskName, sa.generation, sa.assignee),
		MemberName: sa.assignee,
		Kind:       "system",
		Summary:    fmt.Sprintf("Worker @%s stalled on active task %q (%s)", sa.assignee, sa.taskName, cause),
		Detail:     fmt.Sprintf("Escalated to @coordinator for active task %q (gen=%d)", sa.taskName, sa.generation),
	})
	if sa.coordConvID == "" {
		return
	}
	actionHint := fmt.Sprintf("- [ACTIVE LEASE ESCALATION] Task %q (gen=%d) has stalled because assignee @%s is %s. Re-assign via `nex_task_resolve(task_name=%q, outcome=\"incomplete\", reason=\"...\")` or switch @%s's model via `nex_worker_manage(action=\"switch_model\", name=%q, model=\"neon-xhigh\")`.",
		sa.taskName, sa.generation, sa.assignee, cause, sa.taskName, sa.assignee, sa.assignee)
	m.waker.ScheduleEvent(wakeRequest{
		swarmID:      sa.swarmID,
		memberName:   RoleCoordinator,
		convID:       sa.coordConvID,
		modelEnum:    sa.coordModel,
		seq:          sa.boardSeq,
		reason:       fmt.Sprintf("worker @%s stalled on active task %q (%s)", sa.assignee, sa.taskName, cause),
		actionPrompt: actionHint,
		urgent:       true,
		commitment:   true,
	})
}

func (m *Manager) reconcilePendingWake(pw pendingWakeMember) {
	m.waker.ScheduleEvent(wakeRequest{
		swarmID:    pw.swarmID,
		memberName: pw.memberName,
		convID:     pw.convID,
		modelEnum:  pw.modelEnum,
		seq:        pw.pendingWakeSeq,
		reason:     fmt.Sprintf("reconciled missed wake through #%d while IDLE", pw.pendingWakeSeq),
		urgent:     true,
		commitment: true,
	})
}

func (m *Manager) rewakeStalledWitness(sr stalledReviewTask, uw stalledWitnessInfo) {
	actionHint := fmt.Sprintf("- [LIVENESS RE-WAKE] Task %q (assignee=@%s, sha256=%s) has been awaiting your independent WitnessReview -> call `nex_artifact_read(swarm_id=%q, task_name=%q)` then `nex_witness_review(swarm_id=%q, task_name=%q, dissent=false|true, assessment=\"...\")`.",
		sr.taskName, sr.assignee, sr.digest, sr.swarmID, sr.taskName, sr.swarmID, sr.taskName)
	m.waker.ScheduleEvent(wakeRequest{
		swarmID:      sr.swarmID,
		memberName:   uw.name,
		convID:       uw.convID,
		modelEnum:    uw.modelEnum,
		seq:          sr.boardSeq,
		reason:       fmt.Sprintf("liveness re-wake: pending witness review on task %q", sr.taskName),
		actionPrompt: actionHint,
		urgent:       true,
		commitment:   true,
	})
}

func (m *Manager) escalateStalledWitness(sr stalledReviewTask, witnessName, cause string) {
	m.recordAttention(sr.swarmID, AttentionEvent{
		ID:         fmt.Sprintf("witness-stall-%s-%d-%s", sr.taskName, sr.generation, witnessName),
		MemberName: witnessName,
		Kind:       "system",
		Summary:    fmt.Sprintf("Witness @%s stalled on task %q (%s)", witnessName, sr.taskName, cause),
		Detail:     fmt.Sprintf("Escalated to @coordinator for task %q (gen=%d)", sr.taskName, sr.generation),
	})
	if sr.coordConvID == "" {
		return
	}
	actionHint := fmt.Sprintf("- [WITNESS LIVENESS ESCALATION] Task %q (gen=%d, assignee=@%s) has waited past liveness grace because required witness @%s is %s. Re-assign or resolve via `nex_task_resolve` / spawn replacement verifier.",
		sr.taskName, sr.generation, sr.assignee, witnessName, cause)
	m.waker.ScheduleEvent(wakeRequest{
		swarmID:      sr.swarmID,
		memberName:   RoleCoordinator,
		convID:       sr.coordConvID,
		modelEnum:    sr.coordModel,
		seq:          sr.boardSeq,
		reason:       fmt.Sprintf("witness @%s unavailable on reported task %q (%s)", witnessName, sr.taskName, cause),
		actionPrompt: actionHint,
		urgent:       true,
		commitment:   true,
	})
}

func (m *Manager) isMemberWaitingExplicit(swarmID, memberName string) bool {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return false
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	if mem := ls.state.Members[memberName]; mem != nil {
		return mem.WaitingExplicit
	}
	return false
}

func (m *Manager) onWakeDeferred(swarmID, memberName string, seq uint64, reason string) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return
	}
	ls.mu.Lock()
	if mem := ls.state.Members[memberName]; mem != nil && mem.State != MemberStateKilled {
		if seq > mem.PendingWakeSeq {
			mem.PendingWakeSeq = seq
		}
		ls.markDirtyLocked()
	}
	ls.mu.Unlock()
}

func (m *Manager) recordBucket429(bucketID, family string) int {
	if m == nil {
		return 0
	}
	count := 0
	if m.bucketCtrl != nil && strings.TrimSpace(bucketID) != "" {
		count = m.bucketCtrl.RecordBucket429(bucketID)
	}
	if m.quotaCtrl != nil && (family == "google" || family == "anthropic") {
		m.quotaCtrl.Record429(family)
	}
	return count
}

func (m *Manager) recordModel429(modelEnum, modelLabel string) int {
	if m == nil {
		return 0
	}
	fam := inferModelFamily(modelLabel, modelEnum, "")
	bid := ""
	if m.bucketCtrl != nil {
		bid = m.bucketCtrl.BucketForModel(modelEnum, modelLabel)
	}
	return m.recordBucket429(bid, fam)
}

func (m *Manager) onWakeRateLimit(swarmID, memberName, modelEnum string) {
	m.handleMemberRateLimit(swarmID, memberName, modelEnum)
}

// handleMemberRateLimit records a real HTTP 429 for memberName's bucket and family,
// flags any active leased tasks so releaseAIMDTaskSlot passes was429=true, and when
// Recent429Count(bucketID) >= 2 on an active lease triggers horizontal Op A spillover
// before vertical escalation.
func (m *Manager) handleMemberRateLimit(swarmID, memberName, modelEnum string) {
	if m == nil || swarmID == "" || memberName == "" {
		return
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		if modelEnum != "" {
			m.recordModel429(modelEnum, "")
		}
		return
	}
	ls.mu.Lock()
	mem := ls.state.Members[memberName]
	var bid, fam string
	if mem != nil {
		bid = mem.BucketID
		if bid == "" && m.bucketCtrl != nil {
			bid = m.bucketCtrl.BucketForModel(nonEmpty(modelEnum, mem.ModelEnum), mem.ModelLabel)
			mem.BucketID = bid
		}
		fam = nonEmpty(mem.ModelFamily, inferModelFamily(mem.ModelLabel, nonEmpty(modelEnum, mem.ModelEnum), mem.ModelRequested))
	} else if modelEnum != "" {
		fam = inferModelFamily("", modelEnum, "")
		if m.bucketCtrl != nil {
			bid = m.bucketCtrl.BucketForModel(modelEnum, "")
		}
	}

	var activeTasks []string
	for _, tn := range ls.state.TaskOrder {
		if t := ls.state.Tasks[tn]; t != nil && t.Status == TaskStatusActive && t.Assignee == memberName {
			activeTasks = append(activeTasks, t.Name)
		}
	}
	for _, tn := range activeTasks {
		m.markAIMDTaskSlot429(swarmID, tn)
	}
	recent429s := m.recordBucket429(bid, fam)
	if recent429s >= 2 && mem != nil && mem.State != MemberStateKilled && len(activeTasks) > 0 {
		if switched, _ := ls.tryCascadeMemberModelLocked(mem, activeTasks[0]); switched {
			ls.markDirtyLocked()
		}
	}
	ls.mu.Unlock()
}

func (m *Manager) buildStartParkedKickoffPrefix(swarmID, memberName string) string {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return ""
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	mem := ls.state.Members[memberName]
	if mem == nil || !mem.StartParked || mem.KickoffDelivered {
		return ""
	}
	wsNote := "Shared workspace (inherit)."
	if mem.Worktree != nil {
		wsNote = fmt.Sprintf("Isolated git worktree at `%s` on branch `%s` (base `%s`). Commit your edits to this branch.",
			mem.Worktree.Path, mem.Worktree.Branch, shortStr(mem.Worktree.BaseCommit, 10))
	}
	return formatRoleKickoff(mem.Name, mem.Role, ls.state.Title, ls.state.SwarmID, ls.state.GoalPurpose, wsNote, "", mem.LastReadSeq, RoleCoordinator, mem.Brief)
}

func isCanonicalAliasOrLabel(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || strings.HasPrefix(strings.ToUpper(trimmed), "MODEL_") {
		return false
	}
	_, _, _, _, ok := CanonicalModelSpec(trimmed)
	return ok
}

// resolveWakePlanModel refreshes a member's wire ModelEnum live via the Language Server
// (strictly outside ls.mu) right before wake delivery. Whenever mem.ModelEnum is empty
// (e.g. after escalation or cross-family spillover) and mem.ModelRequested is set, it
// resolves mem.ModelRequested live, persists the resolved wire Enum/Label back onto mem,
// and returns the wire enum. Never returns a raw alias slug as PlanModel.
func (m *Manager) resolveWakePlanModel(ctx context.Context, swarmID, memberName, fallbackEnum string) string {
	sanitizeFallback := func(s string) string {
		trimmed := strings.TrimSpace(s)
		if trimmed == "" || isCanonicalAliasOrLabel(trimmed) {
			return ""
		}
		return trimmed
	}
	if m == nil {
		return sanitizeFallback(fallbackEnum)
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return sanitizeFallback(fallbackEnum)
	}

	ls.mu.RLock()
	mem := ls.state.Members[memberName]
	if mem == nil {
		ls.mu.RUnlock()
		return sanitizeFallback(fallbackEnum)
	}
	curEnum := strings.TrimSpace(mem.ModelEnum)
	curReq := strings.TrimSpace(mem.ModelRequested)
	ls.mu.RUnlock()

	if curEnum != "" && !isCanonicalAliasOrLabel(curEnum) {
		return curEnum
	}
	if curReq == "" || m.ls == nil {
		return ""
	}

	var (
		res           lsclient.ResolvedModel
		resolvedAlias = curReq
		cascadeNote   string
		rErr          error
	)
	if IsLiteCascadeQuery(curReq) {
		res, resolvedAlias, cascadeNote, rErr = ResolveLiteWithCascade(ctx, m.ls, curReq)
	} else {
		res, rErr = m.ls.ResolveModel(ctx, curReq)
	}
	if rErr != nil {
		return ""
	}
	wireEnum := strings.TrimSpace(res.Enum)
	if wireEnum == "" || isCanonicalAliasOrLabel(wireEnum) {
		return ""
	}
	if strings.EqualFold(wireEnum, curReq) && !strings.HasPrefix(strings.ToUpper(wireEnum), "MODEL_") {
		return ""
	}

	ls.mu.Lock()
	if curMem := ls.state.Members[memberName]; curMem != nil && curMem.State != MemberStateKilled &&
		strings.TrimSpace(curMem.ModelRequested) == curReq && strings.TrimSpace(curMem.ModelEnum) == "" {
		curMem.ModelEnum = wireEnum
		if cascadeNote != "" && resolvedAlias != "" {
			curMem.ModelRequested = resolvedAlias
		}
		if lbl := strings.TrimSpace(res.Label); lbl != "" {
			curMem.ModelLabel = lbl
		}
		curMem.ModelFamily = inferModelFamily(curMem.ModelLabel, curMem.ModelEnum, curMem.ModelRequested)
		curMem.CostTier = CostTierFromRank(InferModelCostRank(curMem.ModelLabel, curMem.ModelEnum, curMem.ModelRequested))
		if m.bucketCtrl != nil {
			curMem.BucketID = m.bucketCtrl.BucketForModel(wireEnum, curMem.ModelLabel)
		}
		ls.dirtySet.MarkMember(memberName)
		ls.markDirtyLocked()
	}
	ls.mu.Unlock()
	return wireEnum
}

func (m *Manager) setSupervisorConv(swarmID, convID string) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return
	}
	ls.mu.Lock()
	ls.state.SupervisorConvID = convID
	_ = ls.persistStateLocked()
	ls.mu.Unlock()
}

func (m *Manager) recordAttention(swarmID string, ev AttentionEvent) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	ls.mu.Lock()
	ls.state.Attention = append(ls.state.Attention, ev)
	if len(ls.state.Attention) > maxAttentionEvents {
		ls.state.Attention = ls.state.Attention[len(ls.state.Attention)-maxAttentionEvents:]
	}
	ls.state.UpdatedAt = ev.Timestamp
	ls.markDirtyLocked()
	ls.mu.Unlock()
	if ev.Pending && (ev.Kind == "pending_permission" || ev.Kind == "pending_question") {
		m.notifyEscalation(EscalationEvent{
			SwarmID:    swarmID,
			EventID:    ev.ID,
			Kind:       ev.Kind,
			MemberName: ev.MemberName,
			Summary:    ev.Summary,
			Detail:     ev.Detail,
		})
	}
}

func (m *Manager) recordWorkerResolution(swarmID, memberName string, isPerm, isQuestion bool, ev AttentionEvent) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	ls.mu.Lock()
	if mem := ls.state.Members[memberName]; mem != nil {
		if isPerm {
			mem.PermissionsSolved++
		}
		if isQuestion {
			mem.QuestionsAnswered++
		}
		mem.LastActiveAt = ev.Timestamp
	}
	ls.state.Attention = append(ls.state.Attention, ev)
	if len(ls.state.Attention) > maxAttentionEvents {
		ls.state.Attention = ls.state.Attention[len(ls.state.Attention)-maxAttentionEvents:]
	}
	ls.state.UpdatedAt = ev.Timestamp
	ls.markDirtyLocked()
	ls.mu.Unlock()
	if ev.Pending && (ev.Kind == "pending_permission" || ev.Kind == "pending_question") {
		m.notifyEscalation(EscalationEvent{
			SwarmID:    swarmID,
			EventID:    ev.ID,
			Kind:       ev.Kind,
			MemberName: ev.MemberName,
			Summary:    ev.Summary,
			Detail:     ev.Detail,
		})
	}
}

func (m *Manager) onMemberWoken(swarmID, memberName string, seq uint64, reason string) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return
	}
	now := time.Now().UTC()
	ls.mu.Lock()
	if mem := ls.state.Members[memberName]; mem != nil && mem.State != MemberStateKilled {
		setMemberStateLocked(ls.state, mem, MemberStateWorking, now)
		mem.WaitingExplicit = false
		if seq > mem.LastWokenSeq {
			mem.LastWokenSeq = seq
		}
		if mem.PendingWakeSeq > 0 && mem.PendingWakeSeq <= seq {
			mem.PendingWakeSeq = 0
		}
		if mem.StartParked && !mem.KickoffDelivered {
			mem.KickoffDelivered = true
		}
		mem.LastActiveAt = now
	}
	ls.state.Attention = append(ls.state.Attention, AttentionEvent{
		ID:         fmt.Sprintf("wake-%s-%d", memberName, seq),
		Timestamp:  now,
		MemberName: memberName,
		Kind:       "wake",
		Summary:    fmt.Sprintf("Woke @%s at #%d", memberName, seq),
		Detail:     reason,
	})
	if len(ls.state.Attention) > maxAttentionEvents {
		ls.state.Attention = ls.state.Attention[len(ls.state.Attention)-maxAttentionEvents:]
	}
	ls.markDirtyLocked()
	ls.mu.Unlock()
}

func (ls *liveSwarm) markDirtyLocked() {
	ls.dirtySet.MarkAll()
	ls.dirty.Store(true)
	ls.lastActivityUnixNano.Store(time.Now().UnixNano())
	if ls.mgr != nil && ls.state != nil {
		ls.mgr.notifyChange(ls.state.SwarmID, ls.state.BoardSeq)
	}
}

func (ls *liveSwarm) markDirtyCursorLocked(memberName string) {
	ls.dirtySet.MarkMemberCursor(memberName)
	ls.dirty.Store(true)
	if ls.mgr != nil && ls.state != nil {
		ls.mgr.notifyChange(ls.state.SwarmID, ls.state.BoardSeq)
	}
}

func (ls *liveSwarm) markDirtyMemberLocked(memberName string) {
	ls.dirtySet.MarkMember(memberName)
	ls.dirty.Store(true)
	ls.lastActivityUnixNano.Store(time.Now().UnixNano())
	if ls.mgr != nil && ls.state != nil {
		ls.mgr.notifyChange(ls.state.SwarmID, ls.state.BoardSeq)
	}
}

func (ls *liveSwarm) ensureStateStoreLocked() SwarmStateStore {
	if ls.stateStore != nil {
		return ls.stateStore
	}
	ls.stateStore = newFlatFileStateStore(ls.dir)
	return ls.stateStore
}

func (ls *liveSwarm) appendBoardLocked(e BoardEntry) (BoardEntry, error) {
	stStore := ls.ensureStateStoreLocked()
	if ls.sqlState == nil && !ls.boardLoaded {
		_, _ = ls.readBoardLocked()
	}
	ls.state.BoardSeq++
	e.Seq = ls.state.BoardSeq
	if e.Timestamp.IsZero() {
		e.Timestamp = time.Now().UTC()
	}
	if err := stStore.AppendBoard(e); err != nil {
		return e, err
	}
	ls.lastActivityUnixNano.Store(e.Timestamp.UnixNano())
	if ls.treeTracker != nil {
		ls.treeTracker.touchSubtreeActivity(ls.swarmID, e.Timestamp)
	}
	if ls.boardLoaded || ls.sqlState == nil {
		ls.boardCache = append(ls.boardCache, e)
		ls.boardLoaded = true
		ls.boardLoadedAtomic.Store(true)
	}
	anyRelevant := ls.advanceRelevantBoardSeqLocked(e)
	if anyRelevant || ls.state.BoardSeq == 1 {
		ls.idxDirty.Store(true)
		if ls.mgr != nil && ls.mgr.idxSyncCh != nil {
			select {
			case ls.mgr.idxSyncCh <- struct{}{}:
			default:
			}
		}
	}
	if ls.mgr != nil && ls.state != nil {
		ls.mgr.notifyChange(ls.state.SwarmID, ls.state.BoardSeq)
	}
	return e, nil
}

// readBoardRLocked reads board entries under ls.mu.RLock() without mutating boardCache.
// Caller MUST guarantee either ls.sqlState != nil or ls.boardLoaded == true.
func (ls *liveSwarm) readBoardRLocked(sinceSeq uint64) ([]BoardEntry, error) {
	if ls.boardLoaded {
		return ls.boardCache, nil
	}
	if ls.sqlState != nil {
		return ls.sqlState.ReadBoard(sinceSeq, 0)
	}
	return ls.boardCache, nil
}

func (ls *liveSwarm) readBoardLocked() ([]BoardEntry, error) {
	if ls.boardLoaded {
		return ls.boardCache, nil
	}
	stStore := ls.ensureStateStoreLocked()
	out, err := stStore.ReadBoard(0, 0)
	if err != nil {
		return out, err
	}
	ls.boardCache = out
	ls.boardLoaded = true
	ls.boardLoadedAtomic.Store(true)
	return out, nil
}

// flushDirtyLocked persists accumulated row-level dirty entities via SwarmStateStore.
func (ls *liveSwarm) flushDirtyLocked() error {
	stStore := ls.ensureStateStoreLocked()
	dirty := ls.dirtySet
	if dirty.Empty() {
		dirty = SwarmDirtySet{All: true}
	}
	if err := stStore.SaveDirty(ls.state, dirty); err != nil {
		return err
	}
	ls.dirtySet.Reset()
	ls.dirty.Store(false)
	ls.lastActivityUnixNano.Store(time.Now().UnixNano())
	return nil
}

// persistStateLocked flushes full swarm state via SwarmStateStore (safe for legacy callers such as accords.go).
func (ls *liveSwarm) persistStateLocked() error {
	ls.dirtySet.MarkAll()
	return ls.flushDirtyLocked()
}

func normalizePolicy(p string) string {
	switch strings.ToLower(strings.TrimSpace(p)) {
	case schema.PermissionPolicyBoundedResearch:
		return schema.PermissionPolicyBoundedResearch
	case schema.PermissionPolicyStrict:
		return schema.PermissionPolicyStrict
	default:
		return schema.PermissionPolicyYOLO
	}
}

func normalizeMemberName(s string) string {
	s = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(s), "@"))
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		}
	}
	out := strings.Trim(b.String(), "-_")
	if len(out) > 28 {
		out = out[:28]
	}
	return out
}

func sanitizeName(s string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(s) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if len(out) > 60 {
		out = out[:60]
	}
	return out
}

func newSwarmID() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("swm-%s-%s", time.Now().UTC().Format("20060102-150405"), hex.EncodeToString(b[:]))
}

func truncateText(s string, maxLen int) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	return utf8Prefix(s, maxLen)
}

func truncateWakeTaskText(s string, maxLen int) string {
	s = strings.TrimSpace(strings.ReplaceAll(s, "\n", " "))
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	if maxLen <= len(wakeTaskTextTruncatedSuffix) {
		return utf8Prefix(s, maxLen)
	}
	return utf8Prefix(s, maxLen-len(wakeTaskTextTruncatedSuffix)) + wakeTaskTextTruncatedSuffix
}

func utf8Prefix(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func shortStr(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}

// --- Explicit deep struct clones (replacing expensive JSON marshal/unmarshal round-trips) ---

func cloneWorktreeInfo(wt *worktree.Info) *worktree.Info {
	if wt == nil {
		return nil
	}
	cp := *wt
	return &cp
}

func cloneBoardEntry(e BoardEntry) BoardEntry {
	cp := e
	cp.Mentions = slices.Clone(e.Mentions)
	if e.Meta != nil {
		cp.Meta = make(map[string]string, len(e.Meta))
		for k, v := range e.Meta {
			cp.Meta[k] = v
		}
	}
	return cp
}

func cloneMember(m *MemberRecord) *MemberRecord {
	if m == nil {
		return nil
	}
	cp := *m
	cp.Worktree = cloneWorktreeInfo(m.Worktree)
	cp.Subscriptions = slices.Clone(m.Subscriptions)
	return &cp
}

func clonePendingReclaimSpec(pr *PendingReclaimSpec) *PendingReclaimSpec {
	if pr == nil {
		return nil
	}
	cp := *pr
	cp.Witnesses = slices.Clone(pr.Witnesses)
	return &cp
}

func cloneTask(t *TaskRecord) *TaskRecord {
	if t == nil {
		return nil
	}
	cp := *t
	cp.OwnedPaths = slices.Clone(t.OwnedPaths)
	cp.ReadPaths = slices.Clone(t.ReadPaths)
	cp.ChildSwarmIDs = slices.Clone(t.ChildSwarmIDs)
	cp.ChildRollupDigests = slices.Clone(t.ChildRollupDigests)
	cp.PendingReclaim = clonePendingReclaimSpec(t.PendingReclaim)
	cp.Outputs = slices.Clone(t.Outputs)
	cp.FailureOutputs = slices.Clone(t.FailureOutputs)
	cp.PendingDeps = slices.Clone(t.PendingDeps)
	cp.PinnedDeps = slices.Clone(t.PinnedDeps)
	cp.GateDeps = slices.Clone(t.GateDeps)
	cp.ContextRefs = slices.Clone(t.ContextRefs)
	cp.PriorSplitApprovers = slices.Clone(t.PriorSplitApprovers)
	cp.RequiredWitnesses = slices.Clone(t.RequiredWitnesses)
	cp.Reviews = slices.Clone(t.Reviews)
	for i := range cp.Reviews {
		if cp.Reviews[i].Attestation != nil {
			attCp := *cp.Reviews[i].Attestation
			cp.Reviews[i].Attestation = &attCp
		}
	}
	if t.ReportAttestation != nil {
		attCp := *t.ReportAttestation
		cp.ReportAttestation = &attCp
	}
	cp.MissingObligations = slices.Clone(t.MissingObligations)
	if t.Lease != nil {
		leaseCp := *t.Lease
		cp.Lease = &leaseCp
	}
	if t.ReportedAt != nil {
		rt := *t.ReportedAt
		cp.ReportedAt = &rt
	}
	if t.ClaimedAt != nil {
		ca := *t.ClaimedAt
		cp.ClaimedAt = &ca
	}
	if t.FirstReadyAt != nil {
		fr := *t.FirstReadyAt
		cp.FirstReadyAt = &fr
	}
	if t.PhaseEnteredAt != nil {
		pe := *t.PhaseEnteredAt
		cp.PhaseEnteredAt = &pe
	}
	if t.PhaseDurationsMs != nil {
		cp.PhaseDurationsMs = make(map[string]int64, len(t.PhaseDurationsMs))
		for k, v := range t.PhaseDurationsMs {
			cp.PhaseDurationsMs[k] = v
		}
	}
	if t.Artifacts != nil {
		cp.Artifacts = make(map[string]nex.ArtifactRef, len(t.Artifacts))
		for k, v := range t.Artifacts {
			cp.Artifacts[k] = v
		}
	}
	if t.Result != nil {
		resCp := *t.Result
		resCp.Artifacts = slices.Clone(t.Result.Artifacts)
		cp.Result = &resCp
	}
	return &cp
}

func cloneAccordOptionSpec(o AccordOptionSpec) AccordOptionSpec {
	cp := o
	cp.RequireEvidenceTasks = slices.Clone(o.RequireEvidenceTasks)
	cp.ExtraMandatoryRoles = slices.Clone(o.ExtraMandatoryRoles)
	return cp
}

func cloneOptionTally(t nex.OptionTally) nex.OptionTally {
	out := t
	out.SatisfiedEvidenceIDs = slices.Clone(t.SatisfiedEvidenceIDs)
	out.FailedPredicates = slices.Clone(t.FailedPredicates)
	out.Approvers = slices.Clone(t.Approvers)
	out.Dissenters = slices.Clone(t.Dissenters)
	out.Abstainers = slices.Clone(t.Abstainers)
	out.MissingRoles = slices.Clone(t.MissingRoles)
	out.Vetoers = slices.Clone(t.Vetoers)
	out.DisqualificationReasons = slices.Clone(t.DisqualificationReasons)
	return out
}

func cloneAccordOutcome(o *nex.AccordOutcome) *nex.AccordOutcome {
	if o == nil {
		return nil
	}
	cp := *o
	if o.WinningBinding != nil {
		wb := *o.WinningBinding
		if wb.ProtocolSpec != nil {
			ps := *wb.ProtocolSpec
			ps.Resources = slices.Clone(ps.Resources)
			ps.RequiredWitnesses = slices.Clone(ps.RequiredWitnesses)
			ps.Return.SuccessArtifacts = slices.Clone(ps.Return.SuccessArtifacts)
			ps.Return.FailureArtifacts = slices.Clone(ps.Return.FailureArtifacts)
			ps.Return.AllowedDisposition = slices.Clone(ps.Return.AllowedDisposition)
			wb.ProtocolSpec = &ps
		}
		if wb.TaskSpec != nil {
			ts := *wb.TaskSpec
			ts.Outputs = slices.Clone(ts.Outputs)
			ts.FailureOutputs = slices.Clone(ts.FailureOutputs)
			ts.Dependencies = slices.Clone(ts.Dependencies)
			ts.GateDependencies = slices.Clone(ts.GateDependencies)
			wb.TaskSpec = &ts
		}
		cp.WinningBinding = &wb
	}
	if o.Tallies != nil {
		cp.Tallies = make([]nex.OptionTally, len(o.Tallies))
		for i, tl := range o.Tallies {
			cp.Tallies[i] = cloneOptionTally(tl)
		}
	}
	if o.WinningOptionDissents != nil {
		cp.WinningOptionDissents = make([]nex.RecordedVote, len(o.WinningOptionDissents))
		for i, v := range o.WinningOptionDissents {
			vCp := v
			vCp.DomainRoles = slices.Clone(v.DomainRoles)
			cp.WinningOptionDissents[i] = vCp
		}
	}
	if o.WinningOptionVetoes != nil {
		cp.WinningOptionVetoes = make([]nex.RecordedVeto, len(o.WinningOptionVetoes))
		for i, v := range o.WinningOptionVetoes {
			vCp := v
			vCp.DomainRoles = slices.Clone(v.DomainRoles)
			vCp.EvidenceIDs = slices.Clone(v.EvidenceIDs)
			cp.WinningOptionVetoes[i] = vCp
		}
	}
	if o.EvidenceSummary != nil {
		cp.EvidenceSummary = make([]nex.VerifiedEvidenceFact, len(o.EvidenceSummary))
		for i, f := range o.EvidenceSummary {
			fCp := f
			fCp.DissentingWitnesses = slices.Clone(f.DissentingWitnesses)
			fCp.ReviewingWitnesses = slices.Clone(f.ReviewingWitnesses)
			fCp.MissingWitnesses = slices.Clone(f.MissingWitnesses)
			fCp.Participants = slices.Clone(f.Participants)
			fCp.Artifacts = slices.Clone(f.Artifacts)
			fCp.ArtifactRefs = slices.Clone(f.ArtifactRefs)
			cp.EvidenceSummary[i] = fCp
		}
	}
	cp.TiedOptionIDs = slices.Clone(o.TiedOptionIDs)
	return &cp
}

func cloneAccord(a *AccordRecord) *AccordRecord {
	if a == nil {
		return nil
	}
	cp := *a
	cp.Voters = slices.Clone(a.Voters)
	cp.SubcommitteeMembers = slices.Clone(a.SubcommitteeMembers)
	cp.DeriveFromTasks = slices.Clone(a.DeriveFromTasks)
	cp.ReleasedRationales = slices.Clone(a.ReleasedRationales)
	if a.Weights != nil {
		cp.Weights = make(map[string]uint64, len(a.Weights))
		for k, v := range a.Weights {
			cp.Weights[k] = v
		}
	}
	if a.VoterRoles != nil {
		cp.VoterRoles = make(map[string][]string, len(a.VoterRoles))
		for k, v := range a.VoterRoles {
			cp.VoterRoles[k] = slices.Clone(v)
		}
	}
	cp.MandatoryRoles = slices.Clone(a.MandatoryRoles)
	cp.EvidenceTasks = slices.Clone(a.EvidenceTasks)
	if a.Options != nil {
		cp.Options = make([]AccordOptionSpec, len(a.Options))
		for i, o := range a.Options {
			cp.Options[i] = cloneAccordOptionSpec(o)
		}
	}
	cp.Ballots = slices.Clone(a.Ballots)
	if a.Vetoes != nil {
		cp.Vetoes = make([]AccordVetoRecord, len(a.Vetoes))
		for i, v := range a.Vetoes {
			vCp := v
			vCp.EvidenceIDs = slices.Clone(v.EvidenceIDs)
			cp.Vetoes[i] = vCp
		}
	}
	cp.Outcome = cloneAccordOutcome(a.Outcome)
	if a.GateResolution != nil {
		grCp := *a.GateResolution
		cp.GateResolution = &grCp
	}
	return &cp
}

func cloneDelegationGrant(g *DelegationGrant) *DelegationGrant {
	if g == nil {
		return nil
	}
	cp := *g
	cp.PathEnvelope = slices.Clone(g.PathEnvelope)
	return &cp
}

func cloneSwarmLineage(l *SwarmLineage) *SwarmLineage {
	if l == nil {
		return nil
	}
	cp := *l
	cp.AncestorTasks = slices.Clone(l.AncestorTasks)
	cp.AncestorWitnessIDs = slices.Clone(l.AncestorWitnessIDs)
	cp.PathEnvelope = slices.Clone(l.PathEnvelope)
	cp.DelegationGrant = cloneDelegationGrant(l.DelegationGrant)
	if len(l.GrantChain) > 0 {
		cp.GrantChain = make([]DelegationGrant, len(l.GrantChain))
		for i := range l.GrantChain {
			g := l.GrantChain[i]
			g.PathEnvelope = slices.Clone(g.PathEnvelope)
			cp.GrantChain[i] = g
		}
	}
	cp.LineageConvIDs = slices.Clone(l.LineageConvIDs)
	cp.ChildSwarmIDs = slices.Clone(l.ChildSwarmIDs)
	return &cp
}

func cloneRecursionPolicy(r *RecursionPolicy) *RecursionPolicy {
	if r == nil {
		return nil
	}
	cp := *r
	return &cp
}

func cloneTreeBudget(b *TreeBudget) *TreeBudget {
	if b == nil {
		return nil
	}
	cp := *b
	return &cp
}

func cloneSwarmSnapshot(st *SwarmSnapshot) *SwarmSnapshot {
	if st == nil {
		return nil
	}
	cp := *st
	cp.EscalationLadder = slices.Clone(st.EscalationLadder)
	cp.WorkspaceURIs = slices.Clone(st.WorkspaceURIs)
	cp.Lineage = cloneSwarmLineage(st.Lineage)
	cp.Recursion = cloneRecursionPolicy(st.Recursion)
	cp.Budget = cloneTreeBudget(st.Budget)
	if st.PrunedAt != nil {
		pt := *st.PrunedAt
		cp.PrunedAt = &pt
	}
	if st.RuntimeMetrics != nil {
		rm := *st.RuntimeMetrics
		if st.RuntimeMetrics.LastSampleAt != nil {
			lsAt := *st.RuntimeMetrics.LastSampleAt
			rm.LastSampleAt = &lsAt
		}
		cp.RuntimeMetrics = &rm
	}
	cp.TaskOrder = slices.Clone(st.TaskOrder)
	cp.AccordOrder = slices.Clone(st.AccordOrder)
	cp.Attention = slices.Clone(st.Attention)
	if len(st.SeededBlackboard) > 0 {
		cp.SeededBlackboard = make([]BlackboardEntry, len(st.SeededBlackboard))
		for i := range st.SeededBlackboard {
			eb := st.SeededBlackboard[i]
			eb.Files = slices.Clone(eb.Files)
			cp.SeededBlackboard[i] = eb
		}
	}
	if st.Members != nil {
		cp.Members = make(map[string]*MemberRecord, len(st.Members))
		for k, v := range st.Members {
			cp.Members[k] = cloneMember(v)
		}
	}
	if st.Tasks != nil {
		cp.Tasks = make(map[string]*TaskRecord, len(st.Tasks))
		for k, v := range st.Tasks {
			cp.Tasks[k] = cloneTask(v)
		}
	}
	if st.Accords != nil {
		cp.Accords = make(map[string]*AccordRecord, len(st.Accords))
		for k, v := range st.Accords {
			cp.Accords[k] = cloneAccord(v)
		}
	}
	return &cp
}
