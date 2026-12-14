package comlinkbridge

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"runtime/metrics"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nectere/internal/worktree"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	defaultChildCompletionPollInterval = 200 * time.Millisecond
	defaultChildCompletionIdleInterval = 30 * time.Second
	activeSwarmStatsCacheTTL           = 2 * time.Second
)

func readProcessTotalMemBytes() uint64 {
	var samples [1]metrics.Sample
	samples[0].Name = "/memory/classes/total:bytes"
	metrics.Read(samples[:])
	if samples[0].Value.Kind() == metrics.KindUint64 {
		return samples[0].Value.Uint64()
	}
	return 0
}

type activeSwarmStatsCache struct {
	hasMutationSeq bool
	mutationSeq    uint64
	counts         swarm.SwarmCounts
	fingerprint    uint64
	activeCount    int
	activeWorkers  int
	allConvs       []string
	workspaceDirs  []string
	capturedAt     time.Time
}

type swarmMutationSeqProvider interface {
	MutationSeq() uint64
}

// InboundDaemonOptions configures how InboundDaemonHandler binds Comlink v2
// protocol frames onto a local *swarm.Manager and optional git/task handlers.
type InboundDaemonOptions struct {
	DataDir                string
	DefaultGitDir          string
	GitRemote              string
	PermissionPolicy       string
	MaxTransferBytes       int64
	CompletionPollInterval time.Duration // <= 0 uses 200ms; < 0 disables background watcher
	Clock                  func() time.Time

	// LS is the local Antigravity Language Server client used by the default async
	// inbound task and review execution runners when custom hooks are nil.
	LS lsclient.API
	// TaskTimeout bounds one inbound remote worker/verifier execution (default
	// NECTERE_COMLINK_INBOUND_TIMEOUT_SEC or 20m).
	TaskTimeout time.Duration
	// WaitPollInterval controls WaitingSteps polling cadence during inbound execution
	// (default 500ms; lower values allow fast deterministic tests).
	WaitPollInterval time.Duration
	// TaskProgressInterval controls periodic OpTaskProgress emission cadence during
	// inbound worker execution (default 2s; lower values allow fast deterministic tests).
	TaskProgressInterval time.Duration

	// AllowedRootAuthorityPubs optionally maps a verified 128-char peer number to
	// the expected 64-hex Ed25519 root swarm authority public ID (distinct from
	// NECTERE_COMLINK_ALLOWED_PARENTS's host_hello transport daemon key pin, since
	// each swarm generates its own coordinator keypair in vault.enc).
	AllowedRootAuthorityPubs map[string]string

	// ChildCoordinatorIdentityFn optionally supplies the Ed25519 identity for a
	// delegated remote child swarm coordinator when it differs from this daemon's
	// own DaemonIdentity.
	ChildCoordinatorIdentityFn func(grant swarm.DelegationGrant) *nex.Identity

	// RepoDirForSwarmFn optionally resolves the local git repository/worktree
	// directory for hybrid code sync on dispatch or return.
	RepoDirForSwarmFn func(swarmID, parentTaskName, childSwarmID, repoFingerprint string) string

	OnInboundTaskDispatch      func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnInboundReviewRequest     func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnInboundTaskCancel        func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnInboundMidTaskTaper      func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnTaskProgress             func(ctx context.Context, meta InboundMessageContext, progress RemoteTaskProgress)
	OnRemoteTokenUsageDetail   func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, taskName string, generation uint64, usage lsclient.TokenUsage)
	OnInboundAccordVoteRequest func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, gateID string, payload json.RawMessage) error
	OnInboundBoardDelta        func(ctx context.Context, meta InboundMessageContext, swarmID string, deltaRaw json.RawMessage) error
	OnRemoteArtifactReceived   func(ctx context.Context, peerNumber, transferID, kind, sha256Hex string, data []byte)
	OnPeerProfile              func(ctx context.Context, peerNumber string, profile IntroductionProfile, verified bool)

	// Optional Track 2 remote control / OpSwarmRPC / OpMemberWake callback seams.
	RemoteControlHandler *RemoteControlHandler
	SwarmRPCHandler      SwarmRPCHandler

	// AuthProbeFunc optionally performs a local-only authentication health probe
	// during LocalCapacity() to populate HostCapacity.AuthOK, AuthCheckedAt, and
	// AuthExpiresAt. When nil and NECTERE_COMLINK_AUTH_PROBE_CMD is unset, auth
	// fields remain zero for backwards compatibility with older peers.
	AuthProbeFunc AuthProbeFunc
	// AuthProbeTimeout optionally overrides DefaultAuthProbeTimeout (2s) when
	// executing NECTERE_COMLINK_AUTH_PROBE_CMD.
	AuthProbeTimeout time.Duration
}

// SwarmRPCHandler handles verified inbound OpSwarmRPC invocations routed
// through InboundDaemonHandler.
type SwarmRPCHandler = RemoteControlRPCHandler

// RemoteControlHandler configures optional callback overrides on
// InboundDaemonHandler for verified inbound OpSwarmList, OpSwarmInit,
// OpSwarmJoin, OpSwarmRPC, and OpMemberWake operations. Any nil field falls
// back to the attached *swarm.Manager and default handlers.
type RemoteControlHandler struct {
	OnSwarmList    func(ctx context.Context, req swarm.RemoteSwarmListRequest) ([]swarm.SwarmSummary, error)
	OnSwarmInit    func(ctx context.Context, req swarm.InitSwarmRequest) (*swarm.SwarmSnapshot, error)
	OnSwarmJoin    func(ctx context.Context, req swarm.JoinExternalMemberRequest) (*swarm.JoinExternalMemberResult, error)
	OnSwarmRPC     SwarmRPCHandler
	OnOperatorRead OperatorReadHandler
	OnMemberWake   RemoteControlWakeHandler
}

// RemoteChildDispatchPayload is the optional structured wrapper carried in
// remoteOpMessage.DelegationGrantRaw. Raw swarm.DelegationGrant JSON is also
// accepted directly for backward compatibility.
type RemoteChildDispatchPayload struct {
	Grant              *swarm.DelegationGrant  `json:"grant,omitempty"`
	GrantChain         []swarm.DelegationGrant `json:"grant_chain,omitempty"`
	RootAuthorityPub   *nex.Public             `json:"root_authority_pub,omitempty"`
	Title              string                  `json:"title,omitempty"`
	GoalPurpose        string                  `json:"goal_purpose,omitempty"`
	Constraints        string                  `json:"constraints,omitempty"`
	PermissionPolicy   string                  `json:"permission_policy,omitempty"`
	AutoSettle         bool                    `json:"auto_settle,omitempty"`
	AutoDispatch       *bool                   `json:"auto_dispatch,omitempty"`
	WorkspaceURIs      []string                `json:"workspace_uris,omitempty"`
	CoordinatorConvID  string                  `json:"coordinator_conversation_id,omitempty"`
	AncestorWitnessIDs []string                `json:"ancestor_witness_ids,omitempty"`
	RepoDir            string                  `json:"repo_dir,omitempty"`
}

// InboundDaemonHandler wires concrete *swarm.Manager nested child swarms,
// DelegationGrant + GrantChain verification, anti-replay nonces, typed
// blackboard seed/promote, RemoteChildProofArchive streaming, hybrid code sync,
// and HostCapacity.TokenUsage budget forwarding onto a FederationBridge.
type InboundDaemonHandler struct {
	swarms               *swarm.Manager
	fed                  *FederationBridge
	opts                 InboundDaemonOptions
	maxTransferBytes     int64
	gitRemote            string
	clock                func() time.Time
	taskTimeout          time.Duration
	waitPollInterval     time.Duration
	taskProgressInterval time.Duration
	execSem              chan struct{}
	hostMetrics          *HostMetricsCollector
	authProbeFunc        AuthProbeFunc
	authProbeTimeout     time.Duration

	execCtx    context.Context
	execCancel context.CancelFunc
	execWG     sync.WaitGroup

	rcMu                     sync.RWMutex
	remoteControlHandler     *RemoteControlHandler
	swarmRPCHandler          SwarmRPCHandler
	operatorReadHandler      OperatorReadHandler
	onTaskProgress           func(ctx context.Context, meta InboundMessageContext, progress RemoteTaskProgress)
	onRemoteTokenUsageDetail func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, taskName string, generation uint64, usage lsclient.TokenUsage)

	mu                sync.Mutex
	seenLocalNonces   map[string]time.Time
	localChildren     map[string]*RemoteChildRecord
	returning         map[string]bool
	inFlightExecs     map[inboundExecKey]bool
	activeRuns        map[inboundExecKey]*inboundRunHandle
	completedExecs    map[inboundExecKey]time.Time
	activeCascades    map[string]struct{}
	activeWorktrees   map[string]activeRemoteWorktree
	overlayBaseCache  *worktree.OverlayBaseCache
	roWorktreeCache   *roWorktreeCache
	memberLocksMu     sync.Mutex
	memberLocks       map[inboundMemberLockKey]*inboundMemberLockEntry
	commitImportMu    sync.Mutex
	commitImports     map[roWorktreeKey]*inboundCommitImport
	commitImportCh    chan struct{}
	repoDirCache      map[string]string
	lastModelWarmAt   time.Time
	modelWarmInFlight bool
	activeStatsCache  activeSwarmStatsCache
	execParentStop    func() bool
	watchCancel       context.CancelFunc
	watchNotify       chan struct{}
	watchPollCount    atomic.Int64
	watchWG           sync.WaitGroup
	closed            bool
}

type activeRemoteWorktree struct {
	repoDir     string
	wtPath      string
	backend     string
	slotDir     string
	releaseBase func()
}

func (h *InboundDaemonHandler) getOverlayBaseCache() *worktree.OverlayBaseCache {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.overlayBaseCache == nil {
		h.overlayBaseCache = worktree.NewOverlayBaseCache(filepath.Join(h.remoteWorktreesBaseDir(), "bases"))
	}
	return h.overlayBaseCache
}

func (h *InboundDaemonHandler) getROWorktreeCache() *roWorktreeCache {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.roWorktreeCache == nil {
		h.roWorktreeCache = newROWorktreeCache(filepath.Join(h.remoteWorktreesBaseDir(), "ro-cache"))
	}
	return h.roWorktreeCache
}

// NewInboundDaemonHandler constructs an InboundDaemonHandler wired to swarms and fed.
// Call AttachToFederation (or AttachInboundDaemonHandler on a *Bridge) to bind hooks
// and start the terminal child completion watcher.
func NewInboundDaemonHandler(swarms *swarm.Manager, fed *FederationBridge, opts InboundDaemonOptions) (*InboundDaemonHandler, error) {
	if swarms == nil {
		return nil, errors.New("comlinkbridge: swarm.Manager is required for InboundDaemonHandler")
	}
	maxXfer := opts.MaxTransferBytes
	if maxXfer <= 0 {
		if fed != nil && fed.maxTransferBytes > 0 {
			maxXfer = fed.maxTransferBytes
		} else {
			maxXfer = MaxTransferBytesFromEnv()
		}
	}
	gitRemote := strings.TrimSpace(opts.GitRemote)
	if len(opts.AllowedRootAuthorityPubs) == 0 {
		if rawRoots := strings.TrimSpace(os.Getenv(EnvAllowedRootPubs)); rawRoots != "" {
			if parsedRoots, rErr := ParseAllowedRootPubs(rawRoots); rErr == nil && len(parsedRoots) > 0 {
				opts.AllowedRootAuthorityPubs = parsedRoots
			} else if rErr != nil {
				log.Printf("[comlinkbridge/daemon] invalid %s (%v); continuing with empty root authority pins", EnvAllowedRootPubs, rErr)
			}
		}
	}
	clock := opts.Clock
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	maxActive := swarm.MaxLocalActiveFromEnv()
	if maxActive < 1 {
		maxActive = 1
	}
	execCtx, execCancel := context.WithCancel(context.Background())
	diskPath := strings.TrimSpace(opts.DataDir)
	if diskPath == "" {
		diskPath = strings.TrimSpace(opts.DefaultGitDir)
	}
	metrics := NewHostMetricsCollector(HostMetricsOptions{
		DiskPath:         diskPath,
		DefaultGitDir:    strings.TrimSpace(opts.DefaultGitDir),
		RepoSearchRoots:  RepoSearchRootsFromEnv(),
		PermissionPolicy: strings.TrimSpace(opts.PermissionPolicy),
		NowFn:            clock,
	})
	authProbeTimeout := opts.AuthProbeTimeout
	if authProbeTimeout <= 0 {
		authProbeTimeout = DefaultAuthProbeTimeout
	}
	h := &InboundDaemonHandler{
		swarms:                   swarms,
		fed:                      fed,
		opts:                     opts,
		maxTransferBytes:         maxXfer,
		gitRemote:                gitRemote,
		clock:                    clock,
		taskTimeout:              inboundTaskTimeoutFromEnv(opts.TaskTimeout),
		waitPollInterval:         inboundWaitPollInterval(opts.WaitPollInterval),
		taskProgressInterval:     inboundTaskProgressInterval(opts.TaskProgressInterval),
		execSem:                  make(chan struct{}, maxActive),
		hostMetrics:              metrics,
		authProbeFunc:            opts.AuthProbeFunc,
		authProbeTimeout:         authProbeTimeout,
		execCtx:                  execCtx,
		execCancel:               execCancel,
		remoteControlHandler:     cloneRemoteControlHandler(opts.RemoteControlHandler),
		swarmRPCHandler:          opts.SwarmRPCHandler,
		onTaskProgress:           opts.OnTaskProgress,
		onRemoteTokenUsageDetail: opts.OnRemoteTokenUsageDetail,
		seenLocalNonces:          make(map[string]time.Time),
		localChildren:            make(map[string]*RemoteChildRecord),
		returning:                make(map[string]bool),
		inFlightExecs:            make(map[inboundExecKey]bool),
		activeRuns:               make(map[inboundExecKey]*inboundRunHandle),
		completedExecs:           make(map[inboundExecKey]time.Time),
		activeCascades:           make(map[string]struct{}),
		activeWorktrees:          make(map[string]activeRemoteWorktree),
		watchNotify:              make(chan struct{}, 1),
	}
	if fed != nil && strings.TrimSpace(opts.DataDir) != "" && fed.StatePath() == "" {
		if err := fed.SetStateDir(opts.DataDir); err != nil {
			execCancel()
			return nil, fmt.Errorf("configure federation state dir: %w", err)
		}
	}
	metrics.WarmAsync(h.launchAsync)
	if worktree.ResolveBackendMode() != worktree.BackendWorktree && strings.TrimSpace(opts.DataDir) != "" {
		sweepRoot := h.remoteWorktreesBaseDir()
		h.launchAsync(func(parentCtx context.Context) {
			sCtx, cancel := context.WithTimeout(parentCtx, 10*time.Second)
			defer cancel()
			if res, sErr := worktree.SweepOrphanOverlays(sCtx, []string{sweepRoot}, nil); sErr == nil && res != nil && len(res.Unmounted) > 0 {
				log.Printf("[comlinkbridge/overlay] startup orphan sweep unmounted %d stale overlay(s) under %s", len(res.Unmounted), sweepRoot)
			}
		})
	}
	return h, nil
}

// AttachInboundDaemonHandler creates (or reuses) an InboundDaemonHandler, attaches its
// concrete FederationHooks + LocalCapacityProvider onto b.Federation, binds b.Federation
// onto swarms, and starts the terminal remote child watcher.
func AttachInboundDaemonHandler(b *Bridge, swarms *swarm.Manager, opts InboundDaemonOptions) (*InboundDaemonHandler, error) {
	if b == nil || b.Federation == nil {
		return nil, errors.New("comlinkbridge: non-nil Bridge with Federation is required")
	}
	h, err := NewInboundDaemonHandler(swarms, b.Federation, opts)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	oldHandler := b.DaemonHandler
	b.DaemonHandler = h
	b.mu.Unlock()
	if oldHandler != nil {
		oldHandler.Close()
	}

	swarms.SetFederationDispatcher(b.Federation)
	swarms.SetWorkspaceMeshDispatcher(b.Federation)
	swarms.SetRemoteControlBridge(b.Federation)
	swarms.SetRemoteDecisionEvaluator(b.Federation)
	swarms.SetRemoteMidTaskTaperFunc(NewRemoteMidTaskTaperFunc(b.Federation))
	if r := swarms.DecisionsRunner(); r != nil && b.Federation.DecisionsRunner() == nil {
		b.Federation.SetDecisionsRunner(r)
	}
	h.AttachToFederation(b.ctx)
	return h, nil
}

// AttachToFederation installs FederationHooks + LocalCapacityProvider onto h.fed
// and starts the terminal remote child proof return watcher.
func (h *InboundDaemonHandler) AttachToFederation(ctx context.Context) {
	if h == nil || h.fed == nil {
		return
	}
	if ctx != nil {
		h.mu.Lock()
		if !h.closed && h.execCancel != nil {
			if h.execParentStop != nil {
				h.execParentStop()
			}
			cancelExec := h.execCancel
			h.execParentStop = context.AfterFunc(ctx, cancelExec)
		}
		h.mu.Unlock()
	}
	h.fed.SetInboundHooks(h.FederationHooks())
	h.fed.SetLocalCapacityProvider(h.LocalCapacity)
	h.fed.SetRemoteControlSwarmAPI(&daemonRemoteControlAPI{h: h})
	h.fed.SetRemoteControlWakeHandler(h.HandleMemberWake)
	if h.hasExplicitSwarmRPCHandler() {
		h.fed.SetRemoteControlRPCHandler(h.HandleSwarmRPC)
	}
	if h.hasExplicitOperatorReadHandler() {
		h.fed.SetOperatorReadHandler(h.HandleOperatorRead)
	}
	h.StartWatcher(ctx)
}

// notifyWatcher wakes the event-driven child completion watcher immediately.
func (h *InboundDaemonHandler) notifyWatcher() {
	if h == nil || h.watchNotify == nil {
		return
	}
	select {
	case h.watchNotify <- struct{}{}:
	default:
	}
}

// StartWatcher launches the event-driven background watcher that streams
// RemoteChildProofArchive + child_rollup_return back to the parent peer when an
// inbound remote child swarm reaches a terminal status (completed / cancelled / pruned).
// When zero active inbound children exist, the watcher parks on watchNotify with a
// 30s safety sweep instead of polling at 5Hz.
func (h *InboundDaemonHandler) StartWatcher(parent context.Context) {
	if h == nil || h.opts.CompletionPollInterval < 0 {
		return
	}
	interval := h.opts.CompletionPollInterval
	if interval == 0 {
		interval = defaultChildCompletionPollInterval
	}
	if parent == nil {
		parent = context.Background()
	}
	h.mu.Lock()
	if h.closed || h.watchCancel != nil {
		h.mu.Unlock()
		return
	}
	if h.watchNotify == nil {
		h.watchNotify = make(chan struct{}, 1)
	}
	notifyCh := h.watchNotify
	ctx, cancel := context.WithCancel(parent)
	h.watchCancel = cancel
	h.watchWG.Add(1)
	h.mu.Unlock()

	go func() {
		defer h.watchWG.Done()
		activeCount := h.pollCompletedInboundChildren(ctx)
		nextWait := defaultChildCompletionIdleInterval
		if activeCount > 0 {
			nextWait = interval
		}
		timer := time.NewTimer(nextWait)
		defer func() {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}()
		resetTimer := func(d time.Duration) {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(d)
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-notifyCh:
				activeCount = h.pollCompletedInboundChildren(ctx)
				if activeCount > 0 {
					resetTimer(interval)
				} else {
					resetTimer(defaultChildCompletionIdleInterval)
				}
			case <-timer.C:
				activeCount = h.pollCompletedInboundChildren(ctx)
				if activeCount > 0 {
					timer.Reset(interval)
				} else {
					timer.Reset(defaultChildCompletionIdleInterval)
				}
			}
		}
	}()
}

// Close stops the background completion watcher, cancels in-flight inbound remote
// executions and active remote cascades with a bounded timeout, and waits for clean drain.
func (h *InboundDaemonHandler) Close() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.closed = true
	watchCancel := h.watchCancel
	h.watchCancel = nil
	execCancel := h.execCancel
	parentStop := h.execParentStop
	h.execParentStop = nil
	cascades := make([]string, 0, len(h.activeCascades))
	for cid := range h.activeCascades {
		cascades = append(cascades, cid)
	}
	h.mu.Unlock()

	if parentStop != nil {
		parentStop()
	}
	if watchCancel != nil {
		watchCancel()
	}
	if execCancel != nil {
		execCancel()
	}
	if len(cascades) > 0 {
		cancelCascadesBounded(h.opts.LS, cascades)
	}
	h.watchWG.Wait()
	h.execWG.Wait()

	h.mu.Lock()
	remainingWTs := make([]activeRemoteWorktree, 0, len(h.activeWorktrees))
	for k, rec := range h.activeWorktrees {
		remainingWTs = append(remainingWTs, rec)
		delete(h.activeWorktrees, k)
	}
	ovCache := h.overlayBaseCache
	roCache := h.roWorktreeCache
	h.roWorktreeCache = nil
	h.mu.Unlock()
	for _, rec := range remainingWTs {
		cleanupRemoteWorktreeRecord(rec)
	}
	if roCache != nil {
		roCache.Close()
	}
	if ovCache != nil {
		ovCache.DrainUnused()
	}
}

// FederationHooks returns the complete FederationHooks struct wired to h.
func (h *InboundDaemonHandler) FederationHooks() FederationHooks {
	return FederationHooks{
		OnTaskDispatch:           h.HandleTaskDispatch,
		OnReviewRequest:          h.HandleReviewRequest,
		OnTaskCancel:             h.HandleTaskCancel,
		OnTaskProgress:           h.HandleTaskProgress,
		OnMidTaskTaper:           h.HandleMidTaskTaper,
		OnWorkReportCodeSync:     h.HandleWorkReportCodeSync,
		OnChildSwarmDispatch:     h.HandleChildSwarmDispatch,
		OnChildSwarmPrune:        h.HandleChildSwarmPrune,
		OnChildRollupReturn:      h.HandleChildRollupReturn,
		OnBlackboardPromote:      h.HandleBlackboardPromote,
		OnAccordVoteRequest:      h.HandleAccordVoteRequest,
		OnAccordVoteSubmit:       h.HandleAccordVoteSubmit,
		OnBoardDelta:             h.HandleBoardDelta,
		OnHostCapacity:           h.HandleHostCapacity,
		OnRemoteTokenUsage:       h.HandleRemoteTokenUsage,
		OnRemoteTokenUsageDetail: h.HandleRemoteTokenUsageDetail,
		OnRepoSyncProbe:          h.HandleRepoSyncProbe,
		OnRepoSyncProbeWithURIs:  h.HandleRepoSyncProbeWithURIs,
		OnTransferComplete:       h.opts.OnRemoteArtifactReceived,
		OnWorkspaceAnnounce:      h.HandleWorkspaceAnnounce,
		OnWorkspaceLeaseDelta:    h.HandleWorkspaceLeaseDelta,
		OnWorkspaceMessage:       h.HandleWorkspaceMessage,
		OnWorkspaceBlackboard:    h.HandleWorkspaceBlackboard,
		OnWorkspacePeerOnline:    h.HandleWorkspacePeerOnline,
		OnWorkspacePeerOffline:   h.HandleWorkspacePeerOffline,
		OnPeerProfile:            h.HandlePeerProfile,
	}
}

// HandlePeerProfile forwards verified introduction.Profile updates from FederationBridge's
// peer capability directory to any registered daemon hook.
func (h *InboundDaemonHandler) HandlePeerProfile(ctx context.Context, peerNumber string, profile IntroductionProfile, verified bool) {
	if h == nil || h.opts.OnPeerProfile == nil {
		return
	}
	h.opts.OnPeerProfile(ctx, peerNumber, profile, verified)
}

func cloneRemoteControlHandler(rc *RemoteControlHandler) *RemoteControlHandler {
	if rc == nil {
		return nil
	}
	cp := *rc
	return &cp
}

func (h *InboundDaemonHandler) snapshotRemoteControlSeams() (*RemoteControlHandler, SwarmRPCHandler) {
	if h == nil {
		return nil, nil
	}
	h.rcMu.RLock()
	rc := cloneRemoteControlHandler(h.remoteControlHandler)
	rpcFn := h.swarmRPCHandler
	h.rcMu.RUnlock()
	return rc, rpcFn
}

func (h *InboundDaemonHandler) hasExplicitSwarmRPCHandler() bool {
	rc, rpcFn := h.snapshotRemoteControlSeams()
	return rpcFn != nil || (rc != nil && rc.OnSwarmRPC != nil)
}

func (h *InboundDaemonHandler) snapshotOperatorReadHandler() (*RemoteControlHandler, OperatorReadHandler) {
	if h == nil {
		return nil, nil
	}
	h.rcMu.RLock()
	rc := cloneRemoteControlHandler(h.remoteControlHandler)
	opFn := h.operatorReadHandler
	h.rcMu.RUnlock()
	return rc, opFn
}

func (h *InboundDaemonHandler) hasExplicitOperatorReadHandler() bool {
	rc, opFn := h.snapshotOperatorReadHandler()
	return opFn != nil || (rc != nil && rc.OnOperatorRead != nil)
}

// SetRemoteControlHandler installs or clears optional remote control callbacks
// on h (for OpSwarmList, OpSwarmInit, OpSwarmJoin, OpSwarmRPC, OpOperatorRead, OpMemberWake).
func (h *InboundDaemonHandler) SetRemoteControlHandler(rc *RemoteControlHandler) {
	if h == nil {
		return
	}
	h.rcMu.Lock()
	prevHasRPC := h.swarmRPCHandler != nil || (h.remoteControlHandler != nil && h.remoteControlHandler.OnSwarmRPC != nil)
	prevHasOpRead := h.operatorReadHandler != nil || (h.remoteControlHandler != nil && h.remoteControlHandler.OnOperatorRead != nil)
	h.remoteControlHandler = cloneRemoteControlHandler(rc)
	hasRPC := h.swarmRPCHandler != nil || (h.remoteControlHandler != nil && h.remoteControlHandler.OnSwarmRPC != nil)
	hasOpRead := h.operatorReadHandler != nil || (h.remoteControlHandler != nil && h.remoteControlHandler.OnOperatorRead != nil)
	h.rcMu.Unlock()
	if h.fed != nil {
		h.fed.SetRemoteControlSwarmAPI(&daemonRemoteControlAPI{h: h})
		h.fed.SetRemoteControlWakeHandler(h.HandleMemberWake)
		if hasRPC {
			h.fed.SetRemoteControlRPCHandler(h.HandleSwarmRPC)
		} else if prevHasRPC {
			h.fed.SetRemoteControlRPCHandler(nil)
		}
		if hasOpRead {
			h.fed.SetOperatorReadHandler(h.HandleOperatorRead)
		} else if prevHasOpRead {
			h.fed.SetOperatorReadHandler(nil)
		}
	}
}

// SetSwarmRPCHandler installs or clears the OpSwarmRPC callback on h and keeps
// the underlying FederationBridge callback synchronized.
func (h *InboundDaemonHandler) SetSwarmRPCHandler(fn SwarmRPCHandler) {
	if h == nil {
		return
	}
	h.rcMu.Lock()
	h.swarmRPCHandler = fn
	hasRPC := h.swarmRPCHandler != nil || (h.remoteControlHandler != nil && h.remoteControlHandler.OnSwarmRPC != nil)
	h.rcMu.Unlock()
	if h.fed != nil {
		if hasRPC {
			h.fed.SetRemoteControlRPCHandler(h.HandleSwarmRPC)
		} else {
			h.fed.SetRemoteControlRPCHandler(nil)
		}
	}
}

// SetOperatorReadHandler installs or clears the OpOperatorRead callback on h and keeps
// the underlying FederationBridge callback synchronized.
func (h *InboundDaemonHandler) SetOperatorReadHandler(fn OperatorReadHandler) {
	if h == nil {
		return
	}
	h.rcMu.Lock()
	h.operatorReadHandler = fn
	hasOpRead := h.operatorReadHandler != nil || (h.remoteControlHandler != nil && h.remoteControlHandler.OnOperatorRead != nil)
	h.rcMu.Unlock()
	if h.fed != nil {
		if hasOpRead {
			h.fed.SetOperatorReadHandler(h.HandleOperatorRead)
		} else {
			h.fed.SetOperatorReadHandler(nil)
		}
	}
}

// SetRemoteControlWakeHandler installs or clears a custom OpMemberWake callback on h.
func (h *InboundDaemonHandler) SetRemoteControlWakeHandler(fn RemoteControlWakeHandler) {
	if h == nil {
		return
	}
	h.rcMu.Lock()
	if fn == nil {
		if h.remoteControlHandler != nil {
			h.remoteControlHandler.OnMemberWake = nil
		}
	} else {
		if h.remoteControlHandler == nil {
			h.remoteControlHandler = &RemoteControlHandler{}
		}
		h.remoteControlHandler.OnMemberWake = fn
	}
	h.rcMu.Unlock()
	if h.fed != nil {
		h.fed.SetRemoteControlWakeHandler(h.HandleMemberWake)
	}
}

// SetAuthProbeFunc installs or clears the local-only auth probe callback used by LocalCapacity.
func (h *InboundDaemonHandler) SetAuthProbeFunc(fn AuthProbeFunc) {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.authProbeFunc = fn
	h.mu.Unlock()
}

func (h *InboundDaemonHandler) runLocalAuthProbe() (checked bool, authOK bool, expiresAt time.Time, checkedAt time.Time) {
	var (
		probeFn   AuthProbeFunc
		parentCtx context.Context
		timeout   time.Duration
		clock     func() time.Time
	)
	if h != nil {
		h.mu.Lock()
		probeFn = h.authProbeFunc
		parentCtx = h.execCtx
		timeout = h.authProbeTimeout
		clock = h.clock
		h.mu.Unlock()
	}
	now := func() time.Time {
		if clock != nil {
			return clock().UTC()
		}
		return time.Now().UTC()
	}
	if probeFn != nil {
		ok, exp := probeFn()
		if !exp.IsZero() {
			exp = exp.UTC()
		}
		return true, ok, exp, now()
	}
	rawCmd := strings.TrimSpace(os.Getenv(EnvComlinkAuthProbeCmd))
	if rawCmd == "" {
		return false, false, time.Time{}, time.Time{}
	}
	ok, exp := runAuthProbeCommand(parentCtx, rawCmd, timeout, clock)
	if !exp.IsZero() {
		exp = exp.UTC()
	}
	return true, ok, exp, now()
}

// HandleSwarmRPC routes verified OpSwarmRPC requests to the registered
// SwarmRPCHandler or RemoteControlHandler.OnSwarmRPC callback, falling back to
// PeerSessions default swarm status/list RPC handling.
func (h *InboundDaemonHandler) HandleSwarmRPC(ctx context.Context, meta InboundMessageContext, req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error) {
	if h == nil {
		return swarm.RemoteSwarmRPCResult{}, errors.New("comlinkbridge: daemon handler unavailable")
	}
	rc, rpcFn := h.snapshotRemoteControlSeams()
	if rpcFn != nil {
		return rpcFn(ctx, meta, req)
	}
	if rc != nil && rc.OnSwarmRPC != nil {
		return rc.OnSwarmRPC(ctx, meta, req)
	}
	if h.fed != nil {
		return h.fed.handleDefaultSwarmRPC(req)
	}
	return swarm.RemoteSwarmRPCResult{}, errors.New("comlinkbridge: federation bridge unavailable for OpSwarmRPC")
}

// HandleOperatorRead routes an authenticated, allowlisted inbound OpOperatorRead request
// to the registered OperatorReadHandler.
func (h *InboundDaemonHandler) HandleOperatorRead(ctx context.Context, meta InboundMessageContext, req OperatorReadRequest) (OperatorReadResult, error) {
	if h == nil {
		return OperatorReadResult{}, errors.New("comlinkbridge: daemon handler unavailable")
	}
	if !IsAllowedOperatorRead(req.Method, req.Params) {
		return OperatorReadResult{}, fmt.Errorf("%w: method %q is not allowlisted", ErrOperatorReadDenied, req.Method)
	}
	rc, opFn := h.snapshotOperatorReadHandler()
	if opFn != nil {
		return opFn(ctx, meta, req)
	}
	if rc != nil && rc.OnOperatorRead != nil {
		return rc.OnOperatorRead(ctx, meta, req)
	}
	return OperatorReadResult{}, errors.New("comlinkbridge: operator read handler unavailable")
}

// HandleRemoteControlOp validates and dispatches an inbound Track 2 remote
// control operation through the attached FederationBridge and h's callbacks.
func (h *InboundDaemonHandler) HandleRemoteControlOp(ctx context.Context, peerNum, callID string, rawFrameLen int, op remoteOpMessage) error {
	if h == nil || h.fed == nil {
		return errors.New("comlinkbridge: federation bridge unavailable")
	}
	return h.fed.HandleRemoteControlOp(ctx, peerNum, callID, rawFrameLen, op)
}

type daemonRemoteControlAPI struct {
	h *InboundDaemonHandler
}

func (a *daemonRemoteControlAPI) ListSwarmsSummary(req swarm.RemoteSwarmListRequest) []swarm.SwarmSummary {
	if a == nil || a.h == nil {
		return nil
	}
	rc, _ := a.h.snapshotRemoteControlSeams()
	if rc != nil && rc.OnSwarmList != nil {
		if list, err := rc.OnSwarmList(context.Background(), req); err == nil {
			return list
		}
	}
	if a.h.swarms != nil {
		return a.h.swarms.ListSwarmsSummary(req)
	}
	return nil
}

func (a *daemonRemoteControlAPI) InitSwarm(ctx context.Context, req swarm.InitSwarmRequest) (*swarm.SwarmSnapshot, error) {
	if a == nil || a.h == nil {
		return nil, errors.New("comlinkbridge: daemon handler unavailable")
	}
	rc, _ := a.h.snapshotRemoteControlSeams()
	if rc != nil && rc.OnSwarmInit != nil {
		return rc.OnSwarmInit(ctx, req)
	}
	if a.h.swarms == nil {
		return nil, errors.New("comlinkbridge: swarm manager unavailable")
	}
	return a.h.swarms.InitSwarm(ctx, req)
}

func (a *daemonRemoteControlAPI) JoinExternalMember(ctx context.Context, req swarm.JoinExternalMemberRequest) (*swarm.JoinExternalMemberResult, error) {
	if a == nil || a.h == nil {
		return nil, errors.New("comlinkbridge: daemon handler unavailable")
	}
	rc, _ := a.h.snapshotRemoteControlSeams()
	if rc != nil && rc.OnSwarmJoin != nil {
		return rc.OnSwarmJoin(ctx, req)
	}
	if a.h.swarms == nil {
		return nil, errors.New("comlinkbridge: swarm manager unavailable")
	}
	return a.h.swarms.JoinExternalMember(ctx, req)
}

func (a *daemonRemoteControlAPI) WakeExternalMember(wake swarm.MemberWakeNotification) error {
	if a == nil || a.h == nil {
		return errors.New("comlinkbridge: daemon handler unavailable")
	}
	return a.h.HandleMemberWake(context.Background(), InboundMessageContext{PeerNumber: wake.Peer}, wake)
}

func (a *daemonRemoteControlAPI) RemoteAttachmentStore() (*swarm.RemoteAttachmentStore, error) {
	if a == nil || a.h == nil || a.h.swarms == nil {
		return nil, errors.New("comlinkbridge: swarm manager unavailable")
	}
	return a.h.swarms.RemoteAttachmentStore()
}

// HandleMemberWake handles verified inbound OpMemberWake notifications by
// delegating to any registered OnMemberWake callback, updating the conversation's
// sharded active_convs metadata with wake unread/pending state, and waking the
// attached local swarm member or thread/session.
func (h *InboundDaemonHandler) HandleMemberWake(ctx context.Context, meta InboundMessageContext, wake swarm.MemberWakeNotification) error {
	if h == nil {
		return errors.New("comlinkbridge: daemon handler unavailable")
	}
	rc, _ := h.snapshotRemoteControlSeams()
	if rc != nil && rc.OnMemberWake != nil {
		return rc.OnMemberWake(ctx, meta, wake)
	}

	convID := strings.TrimSpace(wake.ConvID)
	swarmID := strings.TrimSpace(wake.SwarmID)
	memberName := normalizeMember(wake.MemberName)
	peerNum := nonEmptyString(meta.PeerNumber, wake.Peer)
	role := ""

	if h.swarms != nil {
		if store, sErr := h.swarms.RemoteAttachmentStore(); sErr == nil && store != nil {
			var att swarm.RemoteAttachment
			var found bool
			if peerNum != "" || swarmID != "" {
				att, found = store.FindByRemote(peerNum, swarmID, wake.MemberName)
			}
			if !found && convID != "" && swarmID != "" {
				att, found = store.Get(convID, swarmID)
			}
			if found {
				if convID == "" {
					convID = strings.TrimSpace(att.LocalConvID)
				}
				if swarmID == "" {
					swarmID = nonEmptyString(att.RemoteSwarmID, att.SwarmID)
				}
				if memberName == "" {
					memberName = normalizeMember(att.MemberName)
				}
				role = strings.TrimSpace(att.Role)
			}
		}
	}

	if convID != "" && swarmID != "" {
		if baseDir := h.resolveConvMetaDir(); baseDir != "" {
			if err := updateActiveConvWakeShard(baseDir, convID, swarmID, memberName, role, wake.Seq); err != nil {
				log.Printf("[comlinkbridge/daemon_handler] update active_convs wake shard (conv=%s swarm=%s): %v", convID, swarmID, err)
			}
		}
	}

	localSwarm := false
	if h.swarms != nil && swarmID != "" {
		if _, ok := h.swarms.GetSwarmReadOnly(swarmID); ok {
			localSwarm = true
		}
	}
	if localSwarm {
		if wake.ConvID == "" {
			wake.ConvID = convID
		}
		if wake.SwarmID == "" {
			wake.SwarmID = swarmID
		}
		if wake.MemberName == "" {
			wake.MemberName = memberName
		}
		return h.swarms.WakeExternalMember(wake)
	}

	if convID == "" {
		return fmt.Errorf("comlinkbridge: cannot wake remote member %q in swarm %s without local conversation_id", wake.MemberName, swarmID)
	}
	if !isNilLS(h.opts.LS) && !h.isClosing() {
		prompt := strings.TrimSpace(wake.ActionPrompt)
		if prompt == "" {
			prompt = fmt.Sprintf("[Nectere Remote Wake] Swarm %s (@%s, seq=%d, reason=%s): check remote swarm status/board and continue.",
				swarmID, nonEmptyString(memberName, "member"), wake.Seq, nonEmptyString(wake.Reason, "wake"))
		}
		msgToken := sanitizeIDToken(meta.MsgID)
		if msgToken == "" {
			msgToken = generateRandomHex(6)
		}
		msgID := fmt.Sprintf("comlink-wake-%s-%s-%d-%s", sanitizeIDToken(swarmID), sanitizeIDToken(memberName), wake.Seq, msgToken)
		sendCtx, cancel := boundedDetachedSendContext(ctx, h.execCtx, defaultInboundReportSendTimeout)
		defer cancel()
		if err := h.opts.LS.SendUserCascadeMessage(sendCtx, lsclient.SendMessageParams{
			CascadeID:       convID,
			Prompt:          prompt,
			ClientMessageID: msgID,
		}); err != nil {
			return fmt.Errorf("comlinkbridge: wake attached session %q: %w", convID, err)
		}
	}
	return nil
}

func (h *InboundDaemonHandler) resolveConvMetaDir() string {
	if h == nil {
		return ""
	}
	for _, candidate := range []string{
		h.opts.DataDir,
		os.Getenv("PLUGIN_DATA"),
		os.Getenv("NECTERE_DATA_DIR"),
	} {
		if trimmed := strings.TrimSpace(candidate); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func updateActiveConvWakeShard(baseDir, convID, swarmID, memberName, role string, seq uint64) error {
	prev, _, err := activeconv.ReadConvMeta(baseDir, convID)
	if err != nil {
		prev = activeconv.Meta{}
	}
	prev.ConversationID = convID
	prev.AnyUnread = true
	prev.AnyPendingAction = true

	member := nonEmptyString(memberName, prev.MemberName)
	resolvedRole := nonEmptyString(role, nonEmptyString(prev.Role, swarm.RoleWorker))
	updatedEntry := false
	for i := range prev.Swarms {
		if prev.Swarms[i].SwarmID != swarmID {
			continue
		}
		if member != "" {
			prev.Swarms[i].MemberName = member
		}
		if prev.Swarms[i].Role == "" {
			prev.Swarms[i].Role = resolvedRole
		}
		if prev.Swarms[i].Status == "" {
			prev.Swarms[i].Status = swarm.SwarmStatusActive
		}
		if seq > prev.Swarms[i].BoardSeq {
			prev.Swarms[i].BoardSeq = seq
		}
		if seq > prev.Swarms[i].RelevantBoardSeq {
			prev.Swarms[i].RelevantBoardSeq = seq
		}
		prev.Swarms[i].HasPendingAction = true
		updatedEntry = true
		break
	}
	if !updatedEntry {
		prev.Swarms = append(prev.Swarms, activeconv.SwarmMetaEntry{
			SwarmID:          swarmID,
			MemberName:       member,
			Role:             resolvedRole,
			Status:           swarm.SwarmStatusActive,
			RelevantBoardSeq: seq,
			BoardSeq:         seq,
			HasPendingAction: true,
		})
	}
	return activeconv.WriteConvMeta(baseDir, convID, prev)
}

func boundedDetachedSendContext(reqCtx, execCtx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	base := context.Background()
	if reqCtx != nil && reqCtx.Err() == nil {
		base = reqCtx
	} else if execCtx != nil && execCtx.Err() == nil {
		base = execCtx
	}
	return context.WithTimeout(base, timeout)
}

// ListFederationPeers exposes FederationBridge's ranked live peer capability directory safely.
func (h *InboundDaemonHandler) ListFederationPeers(ctx context.Context, req swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	if h == nil || h.fed == nil {
		return []swarm.FederationPeerInfo{}, nil
	}
	return h.fed.ListFederationPeers(ctx, req)
}

const (
	defaultHostMetricsTTL   = 5 * time.Second
	defaultHostRepoTTL      = 60 * time.Second
	defaultGoEnvTTL         = 5 * time.Minute
	maxWarmRepoFingerprints = 8
	maxHostMetricRepoScan   = 16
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

	extraRepoDirs []string
	extraRepoFPs  []string
	lastAt        time.Time
	lastSnap      HostMetricsSnapshot
	prevCPU       procStatCPUSample
	lastIdlePct   int
	hasIdlePct    bool

	lastRepoAt  time.Time
	lastRepoFPs []string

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
	} else {
		c.extraRepoFPs = normalizeRepoFingerprintList(knownFPs)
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
	if !c.lastAt.IsZero() {
		age := now.Sub(c.lastAt)
		if age >= 0 && age < c.opts.TTL {
			snap := cloneHostMetricsSnapshot(c.lastSnap)
			if len(c.extraRepoFPs) > 0 {
				snap.WarmRepoFingerprints = mergeRepoFingerprints(c.extraRepoFPs, snap.WarmRepoFingerprints, maxWarmRepoFingerprints)
			}
			c.mu.Unlock()
			return snap
		}
	}
	c.mu.Unlock()

	c.collectMu.Lock()
	defer c.collectMu.Unlock()

	now = c.now()
	c.mu.Lock()
	if !c.lastAt.IsZero() {
		age := now.Sub(c.lastAt)
		if age >= 0 && age < c.opts.TTL {
			snap := cloneHostMetricsSnapshot(c.lastSnap)
			if len(c.extraRepoFPs) > 0 {
				snap.WarmRepoFingerprints = mergeRepoFingerprints(c.extraRepoFPs, snap.WarmRepoFingerprints, maxWarmRepoFingerprints)
			}
			c.mu.Unlock()
			return snap
		}
	}
	opts := c.opts
	prevCPU := c.prevCPU
	prevIdle := c.lastIdlePct
	hasPrevIdle := c.hasIdlePct
	extraDirs := append([]string(nil), c.extraRepoDirs...)
	extraFPs := append([]string(nil), c.extraRepoFPs...)
	needRepoRefresh := c.lastRepoAt.IsZero() || now.Sub(c.lastRepoAt) >= c.opts.RepoTTL || now.Sub(c.lastRepoAt) < 0
	cachedRepoFPs := append([]string(nil), c.lastRepoFPs...)
	checkedGoBin := c.checkedGoBin
	hasGoBin := c.hasGoBin
	needGoEnv := opts.GoEnvFn != nil || c.lastGoEnvAt.IsZero() || now.Sub(c.lastGoEnvAt) >= defaultGoEnvTTL || now.Sub(c.lastGoEnvAt) < 0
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
	repoRefreshed := false
	if needRepoRefresh {
		probeCtx, cancel := boundedProbeContext(ctx, 1500*time.Millisecond)
		if opts.RepoFPFn != nil {
			repoFPs = normalizeRepoFingerprintList(opts.RepoFPFn(probeCtx))
		} else {
			repoFPs = collectWarmRepoFingerprints(probeCtx, opts.DefaultGitDir, extraDirs, opts.RepoSearchRoots, maxWarmRepoFingerprints)
		}
		cancel()
		repoRefreshed = true
	}
	mergedFPs := mergeRepoFingerprints(extraFPs, repoFPs, maxWarmRepoFingerprints)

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
		if needRepo && ctx.Err() == nil {
			pCtx, cancel := boundedProbeContext(ctx, 1500*time.Millisecond)
			repoFPs = collectWarmRepoFingerprints(pCtx, opts.DefaultGitDir, extraDirs, opts.RepoSearchRoots, maxWarmRepoFingerprints)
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
			c.lastRepoAt = probeNow
		}
		if !c.lastAt.IsZero() {
			if gotGoEnv {
				c.lastSnap.GoCacheWarm = isGoCacheWarm(c.cachedGoDir, c.cachedModDir)
				c.lastSnap.AvailableTools = collectAvailableTools(c.cachedGoVer, opts.PermissionPolicy)
			}
			if gotRepos {
				c.lastSnap.WarmRepoFingerprints = mergeRepoFingerprints(c.extraRepoFPs, c.lastRepoFPs, maxWarmRepoFingerprints)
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
	if !c.lastAt.IsZero() {
		age := now.Sub(c.lastAt)
		if age >= 0 && age < c.opts.TTL {
			snap := cloneHostMetricsSnapshot(c.lastSnap)
			if len(c.extraRepoFPs) > 0 {
				snap.WarmRepoFingerprints = mergeRepoFingerprints(c.extraRepoFPs, snap.WarmRepoFingerprints, maxWarmRepoFingerprints)
			}
			c.mu.Unlock()
			return snap
		}
	}
	opts := c.opts
	prevCPU := c.prevCPU
	prevIdle := c.lastIdlePct
	hasPrevIdle := c.hasIdlePct
	extraFPs := append([]string(nil), c.extraRepoFPs...)
	cachedRepoFPs := append([]string(nil), c.lastRepoFPs...)
	checkedGoBin := c.checkedGoBin
	hasGoBin := c.hasGoBin
	goVer := c.cachedGoVer
	goCacheDir := c.cachedGoDir
	goModCacheDir := c.cachedModDir
	needRepo := c.lastRepoAt.IsZero() || now.Sub(c.lastRepoAt) >= c.opts.RepoTTL || now.Sub(c.lastRepoAt) < 0
	needGoEnv := c.lastGoEnvAt.IsZero() || now.Sub(c.lastGoEnvAt) >= defaultGoEnvTTL || now.Sub(c.lastGoEnvAt) < 0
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
		WarmRepoFingerprints:      mergeRepoFingerprints(extraFPs, cachedRepoFPs, maxWarmRepoFingerprints),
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
	if len(name) != 2 {
		return false
	}
	for i := 0; i < 2; i++ {
		c := name[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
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
	switch strings.ToLower(strings.TrimSpace(permPolicy)) {
	case "strict", "deny", "read_only", "readonly":
		// Fail closed on arbitrary shell execution when daemon runs under strict/read-only policy.
	default:
		tools = append(tools, "cmd_exec")
	}
	if worktree.ResolveBackendMode() != worktree.BackendWorktree && worktree.ProbeOverlaySupport(context.Background()).Supported {
		tools = append(tools, "fuse_overlayfs")
	}
	return tools
}

func collectWarmRepoFingerprints(ctx context.Context, defaultGitDir string, extraDirs, searchRoots []string, maxCount int) []string {
	if maxCount <= 0 {
		return nil
	}
	seenDirs := make(map[string]struct{}, 16)
	seenFPs := make(map[string]struct{}, maxCount)
	out := make([]string, 0, maxCount)
	addRepo := func(raw string) bool {
		if ctx != nil && ctx.Err() != nil {
			return len(out) < maxCount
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
		cancel()
		if fp == "" {
			return true
		}
		if top != "" {
			seenDirs[filepath.Clean(top)] = struct{}{}
		}
		if _, ok := seenFPs[fp]; !ok {
			seenFPs[fp] = struct{}{}
			out = append(out, fp)
		}
		return len(out) < maxCount
	}

	if !addRepo(defaultGitDir) {
		sort.Strings(out)
		return out
	}
	for _, d := range extraDirs {
		if !addRepo(d) {
			sort.Strings(out)
			return out
		}
	}
	scanned := 0
	for _, root := range searchRoots {
		if ctx != nil && ctx.Err() != nil {
			break
		}
		entries, err := os.ReadDir(root)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if scanned >= maxHostMetricRepoScan || len(out) >= maxCount {
				sort.Strings(out)
				return out
			}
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
			scanned++
			if !addRepo(cand) {
				sort.Strings(out)
				return out
			}
		}
	}
	sort.Strings(out)
	return out
}

func normalizeUniquePaths(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, raw := range in {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		clean := filepath.Clean(raw)
		if _, ok := seen[clean]; ok {
			continue
		}
		seen[clean] = struct{}{}
		out = append(out, clean)
	}
	sort.Strings(out)
	return out
}

func normalizeRepoFingerprintList(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, minInt(len(in), maxWarmRepoFingerprints))
	for _, fp := range in {
		fp = strings.TrimSpace(fp)
		if fp == "" {
			continue
		}
		if _, ok := seen[fp]; ok {
			continue
		}
		seen[fp] = struct{}{}
		out = append(out, fp)
	}
	sort.Strings(out)
	if len(out) > maxWarmRepoFingerprints {
		out = out[:maxWarmRepoFingerprints]
	}
	return out
}

func mergeRepoFingerprints(primary, secondary []string, capLimit int) []string {
	if capLimit <= 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(primary)+len(secondary))
	out := make([]string, 0, minInt(capLimit, len(primary)+len(secondary)))
	for _, src := range [][]string{primary, secondary} {
		for _, fp := range src {
			fp = strings.TrimSpace(fp)
			if fp == "" {
				continue
			}
			if _, ok := seen[fp]; ok {
				continue
			}
			seen[fp] = struct{}{}
			out = append(out, fp)
		}
	}
	sort.Strings(out)
	if len(out) > capLimit {
		out = out[:capLimit]
	}
	return out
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
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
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

func (h *InboundDaemonHandler) launchAsync(fn func(context.Context)) {
	if h == nil || fn == nil {
		return
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	ctx := h.execCtx
	if ctx == nil {
		ctx = context.Background()
	}
	h.execWG.Add(1)
	h.mu.Unlock()

	go func() {
		defer h.execWG.Done()
		fn(ctx)
	}()
}

// collectActiveSwarmStats summarizes active swarms without deep-cloning
// completed/cancelled swarms. It short-circuits BEFORE ListSwarmSummaries() using an
// atomic Manager.MutationSeq() + TTL cache (0 B/op on hit), falling back to a SwarmCounts()
// + TTL pre-check before touching ListSwarmSummaries() or GetSwarm().
func (h *InboundDaemonHandler) collectActiveSwarmStats() (activeSwarms int, activeWorkers int, allConvs []string, workspaceDirs []string) {
	if h == nil || h.swarms == nil {
		return 0, 0, nil, nil
	}
	now := h.clock()
	var (
		hasMutSeq bool
		mutSeq    uint64
	)
	if mp, ok := any(h.swarms).(swarmMutationSeqProvider); ok {
		hasMutSeq = true
		mutSeq = mp.MutationSeq()
		h.mu.Lock()
		if h.activeStatsCache.hasMutationSeq &&
			h.activeStatsCache.mutationSeq == mutSeq &&
			!h.activeStatsCache.capturedAt.IsZero() &&
			now.Sub(h.activeStatsCache.capturedAt) < activeSwarmStatsCacheTTL {
			cached := h.activeStatsCache
			h.mu.Unlock()
			return cached.activeCount, cached.activeWorkers, cached.allConvs, cached.workspaceDirs
		}
		h.mu.Unlock()
	}

	counts := h.swarms.SwarmCounts()
	if counts.Active == 0 {
		h.mu.Lock()
		h.activeStatsCache = activeSwarmStatsCache{
			hasMutationSeq: hasMutSeq,
			mutationSeq:    mutSeq,
			counts:         counts,
			capturedAt:     now,
		}
		h.mu.Unlock()
		return 0, 0, nil, nil
	}
	if !hasMutSeq {
		h.mu.Lock()
		if !h.activeStatsCache.hasMutationSeq &&
			h.activeStatsCache.counts == counts &&
			!h.activeStatsCache.capturedAt.IsZero() &&
			now.Sub(h.activeStatsCache.capturedAt) < activeSwarmStatsCacheTTL {
			cached := h.activeStatsCache
			h.mu.Unlock()
			return cached.activeCount, cached.activeWorkers, cached.allConvs, cached.workspaceDirs
		}
		h.mu.Unlock()
	}

	summaries := h.swarms.ListSwarmSummaries()
	activeIDs := make([]string, 0, counts.Active)
	hasher := fnv.New64a()
	var buf [8]byte
	for _, sum := range summaries {
		if sum.Status != swarm.SwarmStatusActive {
			continue
		}
		activeIDs = append(activeIDs, sum.SwarmID)
		_, _ = hasher.Write([]byte(sum.SwarmID))
		_, _ = hasher.Write([]byte{0})
		binary.LittleEndian.PutUint64(buf[:], sum.BoardSeq)
		_, _ = hasher.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(sum.MemberCount))
		_, _ = hasher.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(sum.ActiveMembers))
		_, _ = hasher.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(sum.UpdatedAt.UnixNano()))
		_, _ = hasher.Write(buf[:])
	}
	if len(activeIDs) == 0 {
		return 0, 0, nil, nil
	}
	fp := hasher.Sum64()

	h.mu.Lock()
	if h.activeStatsCache.fingerprint == fp &&
		h.activeStatsCache.activeCount == len(activeIDs) &&
		!h.activeStatsCache.capturedAt.IsZero() &&
		now.Sub(h.activeStatsCache.capturedAt) < activeSwarmStatsCacheTTL {
		h.activeStatsCache.hasMutationSeq = hasMutSeq
		h.activeStatsCache.mutationSeq = mutSeq
		h.activeStatsCache.counts = counts
		cached := h.activeStatsCache
		h.mu.Unlock()
		return cached.activeCount, cached.activeWorkers, cached.allConvs, cached.workspaceDirs
	}
	h.mu.Unlock()

	seenConv := make(map[string]struct{})
	seenDir := make(map[string]struct{})
	for _, sid := range activeIDs {
		snap, ok := h.swarms.GetSwarm(sid)
		if !ok || snap == nil || snap.Status != swarm.SwarmStatusActive {
			continue
		}
		activeSwarms++
		for _, u := range snap.WorkspaceURIs {
			if p := workspaceURIToLocalPath(u); p != "" {
				if _, ok := seenDir[p]; !ok {
					seenDir[p] = struct{}{}
					workspaceDirs = append(workspaceDirs, p)
				}
			}
		}
		for _, mem := range snap.Members {
			if mem == nil || mem.State == swarm.MemberStateKilled {
				continue
			}
			if mem.Transport != swarm.TransportComlink && mem.Role == swarm.RoleWorker && mem.State == swarm.MemberStateWorking {
				activeWorkers++
			}
			if mem.ConversationID != "" && !strings.HasPrefix(mem.ConversationID, "comlink:") {
				if _, ok := seenConv[mem.ConversationID]; !ok {
					seenConv[mem.ConversationID] = struct{}{}
					allConvs = append(allConvs, mem.ConversationID)
				}
			}
		}
	}

	h.mu.Lock()
	h.activeStatsCache = activeSwarmStatsCache{
		hasMutationSeq: hasMutSeq,
		mutationSeq:    mutSeq,
		counts:         counts,
		fingerprint:    fp,
		activeCount:    activeSwarms,
		activeWorkers:  activeWorkers,
		allConvs:       allConvs,
		workspaceDirs:  workspaceDirs,
		capturedAt:     now,
	}
	h.mu.Unlock()
	return activeSwarms, activeWorkers, allConvs, workspaceDirs
}

// LocalCapacity computes live daemon HostCapacity from OS telemetry (5s TTL),
// *swarm.Manager BucketQuotaController / ModelsSnapshot, and inbound execSem occupancy.
func (h *InboundDaemonHandler) LocalCapacity() HostCapacity {
	maxLocal := swarm.MaxLocalActiveFromEnv()
	rssBytes := readProcessTotalMemBytes()

	hostLabel := ""
	dualLaneReady := comlinkDualLaneFromEnv()
	acceptsSelf := false
	if h != nil && h.fed != nil {
		// hostLabel, dualLane, and hasAllowedParents are lock-free on FederationBridge,
		// so reading them directly never acquires f.mu inside LocalCapacity().
		hostLabel = strings.TrimSpace(h.fed.hostLabel)
		dualLaneReady = dualLaneReady || h.fed.dualLane
		acceptsSelf = h.fed.hasAllowedParents.Load()
	}
	if hostLabel == "" {
		hostLabel = DefaultHostLabel()
	}

	var knownFPs []string
	var extraDirs []string
	activeSwarms := 0
	activeWorkers := 0
	inboundActive := 0
	var allConvs []string
	if h != nil {
		h.mu.Lock()
		inboundActive = len(h.inFlightExecs)
		if n := len(h.activeRuns); n > inboundActive {
			inboundActive = n
		}
		for fp, dir := range h.repoDirCache {
			if strings.TrimSpace(fp) != "" {
				knownFPs = append(knownFPs, fp)
			}
			if strings.TrimSpace(dir) != "" {
				extraDirs = append(extraDirs, dir)
			}
		}
		h.mu.Unlock()
		if n := len(h.execSem); n > inboundActive {
			inboundActive = n
		}
		if defaultDir := strings.TrimSpace(h.opts.DefaultGitDir); defaultDir != "" {
			extraDirs = append(extraDirs, defaultDir)
		}
		var activeDirs []string
		activeSwarms, activeWorkers, allConvs, activeDirs = h.collectActiveSwarmStats()
		activeWorkers += inboundActive
		if len(activeDirs) > 0 {
			if len(extraDirs) == 0 {
				extraDirs = activeDirs
			} else if len(extraDirs) == 1 && len(activeDirs) == 1 && extraDirs[0] == activeDirs[0] {
				// already present, avoid allocating a 2-element duplicate slice
			} else {
				extraDirs = append(extraDirs, activeDirs...)
			}
		}
	}

	var metricsSnap HostMetricsSnapshot
	if h != nil && h.hostMetrics != nil {
		h.hostMetrics.SetRepoHints(knownFPs, extraDirs)
		metricsSnap = h.hostMetrics.CollectFast(h.launchAsync)
	} else {
		metricsSnap = NewHostMetricsCollector(HostMetricsOptions{
			DiskPath:               strings.TrimSpace(h.opts.DefaultGitDir),
			DefaultGitDir:          strings.TrimSpace(h.opts.DefaultGitDir),
			ExtraRepoDirs:          extraDirs,
			PermissionPolicy:       strings.TrimSpace(h.opts.PermissionPolicy),
			DisableDefaultRepoScan: true,
			NowFn:                  h.clock,
		}).CollectFast(nil)
	}

	freeSlots := maxLocal - activeWorkers
	if freeSlots < 0 {
		freeSlots = 0
	}
	capInfo := HostCapacity{
		MaxLocalWorkers:           maxLocal,
		ActiveSwarms:              activeSwarms,
		ActiveWorkers:             activeWorkers,
		FreeSlots:                 freeSlots,
		RSSBytes:                  rssBytes,
		WakeP95Ms:                 estimateDurationHistP95Ms(telemetry.Default().Wake.Snapshot().WakeToStep),
		RoleHint:                  strings.TrimSpace(os.Getenv(EnvHostRoleHint)),
		HostLabel:                 hostLabel,
		AcceptsSelf:               acceptsSelf,
		DualLaneReady:             dualLaneReady,
		NexumVersion:              NexumProtocolVersion,
		AgreementProtocol:         ComlinkAgreementV3,
		Capabilities:              DefaultFederationCapabilities(),
		CPUCores:                  metricsSnap.CPUCores,
		Load1mMilli:               metricsSnap.Load1mMilli,
		CPUIdlePct:                metricsSnap.CPUIdlePct,
		CPUPressureSomeAvg10Milli: metricsSnap.CPUPressureSomeAvg10Milli,
		MemTotalBytes:             metricsSnap.MemTotalBytes,
		MemAvailBytes:             metricsSnap.MemAvailBytes,
		SwapUsedBytes:             metricsSnap.SwapUsedBytes,
		DiskFreeBytes:             metricsSnap.DiskFreeBytes,
		InboundActive:             inboundActive,
		InboundMax:                cap(h.execSem),
		WarmRepoFingerprints:      metricsSnap.WarmRepoFingerprints,
		GoCacheWarm:               metricsSnap.GoCacheWarm,
		AvailableTools:            metricsSnap.AvailableTools,
		UpdatedAt:                 time.Now().UTC(),
	}
	if checked, authOK, authExp, authCheckedAt := h.runLocalAuthProbe(); checked {
		capInfo.AuthOK = authOK
		capInfo.AuthCheckedAt = authCheckedAt
		capInfo.AuthExpiresAt = authExp
	}
	if h != nil && h.fed != nil && h.fed.PacketMeshFetcher() != nil && !capabilitySliceContains(capInfo.Capabilities, ComlinkCapPacketMesh) {
		capInfo.Capabilities = append(capInfo.Capabilities, ComlinkCapPacketMesh)
	}
	var decRunner *decisions.ShadowRunner
	if h != nil {
		if h.fed != nil {
			decRunner = h.fed.DecisionsRunner()
		}
		if decRunner == nil && h.swarms != nil {
			decRunner = h.swarms.DecisionsRunner()
		}
	}
	if isHealthyDecisionsRunner(decRunner) && !capabilitySliceContains(capInfo.Capabilities, CapabilityDecisionsAPI) {
		capInfo.Capabilities = append(capInfo.Capabilities, CapabilityDecisionsAPI)
	}
	if h != nil && h.fed != nil && h.fed.FabricaAdmitter() != nil && !capabilitySliceContains(capInfo.Capabilities, CapabilityFabricaCompute) {
		capInfo.Capabilities = append(capInfo.Capabilities, CapabilityFabricaCompute)
	}
	if h.gitRemote != "" || strings.TrimSpace(h.opts.GitRemote) != "" {
		capInfo.SupportsGitRefRemote = true
	}
	if h.swarms == nil {
		capInfo.HostKinds = localHostKinds(h.opts.LS, nil)
		return capInfo
	}

	var famPct map[string]int
	if bc := h.swarms.BucketController(); bc != nil {
		var bucketPct map[string]int
		bucketPct, famPct = bc.AdvertisedBucketQuotas()
		if len(bucketPct) > 0 {
			capInfo.BucketQuotaPct = bucketPct
		}
		models := bc.ModelsSnapshot()
		if len(models) > 0 {
			seenModels := make(map[string]struct{}, len(models))
			enabledModels := make([]string, 0, len(models))
			for _, m := range models {
				if m.Disabled {
					continue
				}
				id := strings.TrimSpace(m.ModelEnum)
				if id == "" {
					id = strings.TrimSpace(m.Label)
				}
				if id == "" {
					continue
				}
				if _, ok := seenModels[id]; !ok {
					seenModels[id] = struct{}{}
					enabledModels = append(enabledModels, id)
					if len(enabledModels) >= 32 {
						break
					}
				}
			}
			if len(enabledModels) > 0 {
				capInfo.Models = enabledModels
			}
		} else if h.opts.LS != nil {
			h.maybeWarmModelCatalogAsync()
		}
	}

	capInfo.HostKinds = localHostKinds(h.opts.LS, capInfo.Models)
	if qc := h.swarms.QuotaController(); qc != nil {
		for _, fam := range []string{"google", "anthropic", "openai", "composer"} {
			_, exists := famPct[fam]
			if qc.IsFrozen(fam) {
				if famPct == nil {
					famPct = make(map[string]int, 2)
				}
				famPct[fam] = 0
				continue
			}
			if !exists && qc.Window(fam) > 0 {
				advertise := fam == "google" || fam == "anthropic" ||
					(fam == "openai" && (sliceContainsFold(capInfo.HostKinds, "codex") || sliceContainsFold(capInfo.HostKinds, "opencode") || sliceContainsFold(capInfo.HostKinds, "openai")))
				if advertise {
					if famPct == nil {
						famPct = make(map[string]int, 2)
					}
					famPct[fam] = 100
				}
			}
		}
	}
	if len(famPct) > 0 {
		capInfo.FamilyQuotaPct = famPct
	}

	capInfo.ActiveSwarms = activeSwarms
	capInfo.ActiveWorkers = activeWorkers
	if activeWorkers < maxLocal {
		capInfo.FreeSlots = maxLocal - activeWorkers
	} else {
		capInfo.FreeSlots = 0
	}
	if ut := h.swarms.UsageTracker(); ut != nil && len(allConvs) > 0 {
		if total := ut.TotalTokensForConvs(allConvs); total > 0 {
			capInfo.TokenUsage = map[string]uint64{"total": total}
		}
	}
	return capInfo
}

func localHostKinds(ls lsclient.API, modelIDs []string) []string {
	var kinds []string
	addKind := func(raw string) {
		k := strings.ToLower(strings.TrimSpace(raw))
		if k == "" || sliceContainsFold(kinds, k) {
			return
		}
		kinds = append(kinds, k)
	}
	if ls != nil {
		v := reflect.ValueOf(ls)
		if v.IsValid() && !(v.Kind() == reflect.Ptr && v.IsNil()) {
			if fn := v.MethodByName("DriverMeta"); fn.IsValid() && fn.Type().NumIn() == 0 && fn.Type().NumOut() >= 1 {
				out := fn.Call(nil)
				if len(out) > 0 && out[0].IsValid() {
					meta := out[0]
					if meta.Kind() == reflect.Ptr && !meta.IsNil() {
						meta = meta.Elem()
					}
					if meta.Kind() == reflect.Struct {
						if nf := meta.FieldByName("Name"); nf.IsValid() && nf.Kind() == reflect.String {
							addKind(nf.String())
						}
						caps := meta.FieldByName("Capabilities")
						if caps.IsValid() && caps.Kind() == reflect.Struct {
							if mpField := caps.FieldByName("ModelProfile"); mpField.IsValid() && mpField.Kind() == reflect.String {
								addKind(mpField.String())
							}
						}
					}
				}
			}
		}
	}
	if len(kinds) == 0 && len(modelIDs) > 0 {
		hasPlaceholder := false
		hasOpenCode := false
		hasCursor := false
		hasCodex := false
		nonEmptyCount := 0
		claudeCount := 0
		for _, raw := range modelIDs {
			id := strings.TrimSpace(raw)
			if id == "" || strings.EqualFold(id, "auto") {
				continue
			}
			nonEmptyCount++
			up := strings.ToUpper(id)
			if strings.Contains(up, "MODEL_PLACEHOLDER_") || strings.Contains(up, "MODEL_CLAUDE_") {
				hasPlaceholder = true
			}
			if swarm.IsOpenCodeModelID(id) {
				hasOpenCode = true
			}
			if swarm.IsClaudeModelID(id) {
				claudeCount++
			}
			if swarm.IsCursorModelID(id) {
				hasCursor = true
			}
			if swarm.IsCodexModelID(id) {
				hasCodex = true
			}
		}
		if !hasPlaceholder && nonEmptyCount > 0 {
			switch {
			case hasOpenCode:
				addKind("opencode")
			case claudeCount == nonEmptyCount:
				addKind("claude")
			case hasCursor:
				addKind("cursor")
			case hasCodex:
				addKind("codex")
			}
		}
	}
	return kinds
}

func (h *InboundDaemonHandler) maybeWarmModelCatalogAsync() {
	if h == nil || h.swarms == nil || h.opts.LS == nil {
		return
	}
	now := h.clock()
	h.mu.Lock()
	if h.closed || h.modelWarmInFlight || (!h.lastModelWarmAt.IsZero() && now.Sub(h.lastModelWarmAt) < 60*time.Second) {
		h.mu.Unlock()
		return
	}
	h.modelWarmInFlight = true
	h.lastModelWarmAt = now
	parentCtx := h.execCtx
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	h.execWG.Add(1)
	h.mu.Unlock()

	go func() {
		defer h.execWG.Done()
		defer func() {
			h.mu.Lock()
			h.modelWarmInFlight = false
			h.mu.Unlock()
		}()
		ctx, cancel := context.WithTimeout(parentCtx, 10*time.Second)
		defer cancel()
		_, _ = h.swarms.EnrichedModels(ctx)
	}()
}

func (h *InboundDaemonHandler) requireAllowedParent(meta InboundMessageContext) error {
	if h.fed != nil {
		if !h.fed.IsAllowedParent(meta.PeerNumber, meta.PeerPubID) {
			return fmt.Errorf("%w: peer %.16s", ErrPeerNotAllowed, meta.PeerNumber)
		}
		return nil
	}
	return fmt.Errorf("%w: no federation bridge allowlist", ErrPeerNotAllowed)
}

func (h *InboundDaemonHandler) requireWorkspacePeer(meta InboundMessageContext) error {
	if meta.ProtoVersion != ComlinkProtoV2 {
		return ErrRemoteParentUnsupported
	}
	if h.fed != nil {
		if !h.fed.IsWorkspacePeer(meta.PeerNumber, meta.PeerPubID) {
			return fmt.Errorf("%w: peer %.16s", ErrWorkspacePeerNotAllowed, meta.PeerNumber)
		}
		return nil
	}
	return fmt.Errorf("%w: no federation bridge workspace peer allowlist", ErrWorkspacePeerNotAllowed)
}

// HandleWorkspaceAnnounce ingests a full remote workspace peer snapshot authorized
// strictly by NECTERE_COMLINK_WORKSPACE_PEERS (disjoint from allowedParents).
func (h *InboundDaemonHandler) HandleWorkspaceAnnounce(_ context.Context, meta InboundMessageContext, announce swarm.RemoteWorkspaceAnnounce) bool {
	if h == nil || h.swarms == nil {
		return false
	}
	if err := h.requireWorkspacePeer(meta); err != nil {
		return false
	}
	return h.swarms.IngestRemoteWorkspaceAnnounce(meta.PeerNumber, meta.PeerPubID, announce)
}

// HandleWorkspaceLeaseDelta ingests an incremental monotonic remote lease delta
// authorized strictly by NECTERE_COMLINK_WORKSPACE_PEERS.
func (h *InboundDaemonHandler) HandleWorkspaceLeaseDelta(_ context.Context, meta InboundMessageContext, delta swarm.RemoteWorkspaceLeaseDelta) bool {
	if h == nil || h.swarms == nil {
		return false
	}
	if err := h.requireWorkspacePeer(meta); err != nil {
		return false
	}
	return h.swarms.IngestRemoteWorkspaceLeaseDelta(meta.PeerNumber, meta.PeerPubID, delta)
}

// HandleWorkspaceMessage ingests a signed cross-host workspace message authorized
// strictly by NECTERE_COMLINK_WORKSPACE_PEERS. For intent=="handoff" carrying a
// validated commit_sha on a matching local repo, branch/SHA are surfaced directly
// while leaving code pull strictly opt-in (never mutating local checkouts).
func (h *InboundDaemonHandler) HandleWorkspaceMessage(ctx context.Context, meta InboundMessageContext, ev swarm.WorkspaceEvent) error {
	if h == nil || h.swarms == nil {
		return errors.New("comlinkbridge: swarm manager unavailable")
	}
	if err := h.requireWorkspacePeer(meta); err != nil {
		return err
	}
	sha := strings.TrimSpace(ev.CommitSHA)
	if ev.Intent == "handoff" && sha != "" && ValidateGitSHA(sha) == nil && h.hasLocalRepoFingerprint(ctx, ev.RepoFingerprint) {
		branch := strings.TrimSpace(ev.Branch)
		if branch == "" {
			branch = "(detached)"
		}
		if !strings.Contains(ev.Body, sha) {
			handoffNote := fmt.Sprintf("[handoff branch=%s commit=%s; code pull is opt-in via repo_sync_probe/ApplyCodeSync]", branch, sha)
			if strings.TrimSpace(ev.Body) == "" {
				ev.Body = handoffNote
			} else {
				ev.Body = strings.TrimSpace(ev.Body) + " " + handoffNote
			}
		}
	}
	return h.swarms.IngestRemoteWorkspaceMessage(meta.PeerNumber, meta.PeerPubID, ev)
}

// HandleWorkspaceBlackboard ingests a signed cross-host workspace note authorized
// strictly by NECTERE_COMLINK_WORKSPACE_PEERS.
func (h *InboundDaemonHandler) HandleWorkspaceBlackboard(_ context.Context, meta InboundMessageContext, ev swarm.WorkspaceEvent) error {
	if h == nil || h.swarms == nil {
		return errors.New("comlinkbridge: swarm manager unavailable")
	}
	if err := h.requireWorkspacePeer(meta); err != nil {
		return err
	}
	return h.swarms.IngestRemoteWorkspaceBlackboard(meta.PeerNumber, meta.PeerPubID, ev)
}

// HandleWorkspacePeerOnline exports local workspace announcements and transmits them
// to peerNumber (or broadcasts to all online workspace peers when peerNumber=="").
// When mode=="digest" (periodic announce tick), changed workspaces transmit compact
// workspace_digest frames instead of full workspace_announce payloads.
func (h *InboundDaemonHandler) HandleWorkspacePeerOnline(ctx context.Context, peerNumber, mode string) {
	if h == nil || h.swarms == nil || h.fed == nil {
		return
	}
	if peerNumber == "" && !h.fed.HasOnlineWorkspacePeers() {
		return
	}
	announces := h.swarms.ExportLocalWorkspaceAnnounces()
	for _, ann := range announces {
		if peerNumber != "" {
			_ = h.fed.SendWorkspaceAnnounceToPeer(ctx, peerNumber, ann)
		} else if mode == "digest" {
			_ = h.fed.BroadcastWorkspaceDigestIfChanged(ctx, ann)
		} else {
			_ = h.fed.BroadcastWorkspaceAnnounce(ctx, ann)
		}
	}
}

// HandleWorkspacePeerOffline clears remote workspace projections belonging to peerNumber.
func (h *InboundDaemonHandler) HandleWorkspacePeerOffline(peerNumber string) {
	if h == nil || h.swarms == nil {
		return
	}
	h.swarms.ClearRemoteWorkspacePeer(peerNumber)
}

func (h *InboundDaemonHandler) hasLocalRepoFingerprint(ctx context.Context, repoFP string) bool {
	if h == nil || h.swarms == nil || strings.TrimSpace(repoFP) == "" {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	reports, err := h.swarms.ListActiveWorkspaces(ctx)
	if err != nil {
		return false
	}
	for _, rep := range reports {
		if rep != nil && rep.RepoFingerprint == repoFP {
			return true
		}
	}
	return false
}

func (h *InboundDaemonHandler) checkAndRecordNonce(nonceKey string, expiresAt, now time.Time) bool {
	if h.fed != nil {
		return h.fed.CheckAndRecordGrantNonce(nonceKey, expiresAt, now)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for k, exp := range h.seenLocalNonces {
		if !exp.IsZero() && now.After(exp.Add(1*time.Hour)) {
			delete(h.seenLocalNonces, k)
		}
	}
	if _, exists := h.seenLocalNonces[nonceKey]; exists {
		return true
	}
	h.seenLocalNonces[nonceKey] = expiresAt
	return false
}

func (h *InboundDaemonHandler) upsertChildRecord(rec RemoteChildRecord) {
	if h.fed != nil {
		h.fed.UpsertRemoteChild(rec)
	} else {
		now := h.clock()
		if rec.CreatedAt.IsZero() {
			rec.CreatedAt = now
		}
		rec.UpdatedAt = now
		h.mu.Lock()
		cp := rec
		h.localChildren[rec.ChildSwarmID] = &cp
		h.mu.Unlock()
	}
	if rec.Direction == "inbound" {
		h.notifyWatcher()
	}
}

func (h *InboundDaemonHandler) getChildRecord(childSwarmID string) (RemoteChildRecord, bool) {
	if h.fed != nil {
		return h.fed.GetRemoteChild(childSwarmID)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	rec := h.localChildren[childSwarmID]
	if rec == nil {
		return RemoteChildRecord{}, false
	}
	return *rec, true
}

func (h *InboundDaemonHandler) listChildRecords() []RemoteChildRecord {
	if h.fed != nil {
		return h.fed.ListRemoteChildren()
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]RemoteChildRecord, 0, len(h.localChildren))
	for _, rec := range h.localChildren {
		if rec != nil {
			out = append(out, *rec)
		}
	}
	return out
}

// DispatchRemoteChildSwarm registers the active delegated child lease on parentSwarmID,
// snapshots parent contract/hazard blackboard entries if blackboardSeedRaw is nil,
// streams optional git_bundle CodeSync + child_swarm_dispatch over FederationBridge, and
// persists the outbound RemoteChildRecord in daemon-wide comlink_federation.json.
func (h *InboundDaemonHandler) DispatchRemoteChildSwarm(
	ctx context.Context,
	peer string,
	parentSwarmID, parentTaskName, childSwarmID string,
	payload RemoteChildDispatchPayload,
	codeSync *PreparedCodeSync,
) error {
	if h == nil || h.swarms == nil || h.fed == nil {
		return errors.New("comlinkbridge: daemon handler not fully initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if payload.Grant == nil {
		return errors.New("comlinkbridge: delegation grant is required")
	}
	if childSwarmID == "" {
		childSwarmID = payload.Grant.ChildSwarmID
	}
	peerNum, protoVer, err := h.fed.resolvePeerCircuit(ctx, peer)
	if err != nil {
		return err
	}
	if protoVer == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	var seedRaw json.RawMessage
	if seed, err := h.swarms.SnapshotBlackboardForRemoteChild(parentSwarmID); err == nil && len(seed) > 0 {
		seedRaw, _ = json.Marshal(seed)
	}
	payloadRaw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	var csMode, csBase string
	if codeSync != nil {
		csMode = codeSync.Spec.Mode
		csBase = codeSync.Spec.BaseSHA
		if csBase == "" {
			csBase = codeSync.Spec.CommitSHA
		}
	}
	prev, hadPrior := h.getChildRecord(childSwarmID)
	if hadPrior && (prev.Direction != "outbound" || (prev.ChildPeerNumber != "" && prev.ChildPeerNumber != peerNum)) {
		return fmt.Errorf("comlinkbridge: child swarm %q already registered with conflicting ownership (direction=%s peer=%.16s)", childSwarmID, prev.Direction, prev.ChildPeerNumber)
	}
	h.upsertChildRecord(RemoteChildRecord{
		ChildSwarmID:        childSwarmID,
		ParentSwarmID:       parentSwarmID,
		ParentTaskName:      parentTaskName,
		ParentTaskID:        payload.Grant.ParentTaskID,
		ChildPeerNumber:     peerNum,
		DelegatePubID:       payload.Grant.DelegatePubID,
		DelegationGrantHash: swarm.DelegationGrantHash(*payload.Grant),
		RemoteMemberQuota:   payload.Grant.RemoteMemberQuota,
		Direction:           "outbound",
		Status:              "active",
		CodeSyncMode:        csMode,
		CodeSyncRepoDir:     h.resolveRepoDir(parentSwarmID, parentTaskName, childSwarmID, "", nil),
		CodeSyncBaseSHA:     csBase,
	})
	if parentTaskName != "" {
		if err := h.swarms.RegisterRemoteDelegatedChild(parentSwarmID, parentTaskName, childSwarmID); err != nil {
			if !hadPrior {
				h.fed.deleteRemoteChild(childSwarmID)
			}
			return err
		}
	}
	if err := h.fed.DispatchChildSwarmWithSync(ctx, peerNum, parentSwarmID, parentTaskName, childSwarmID, payloadRaw, seedRaw, codeSync); err != nil {
		if !hadPrior && isNonQueuedDispatchError(err) {
			h.fed.deleteRemoteChild(childSwarmID)
		}
		return err
	}
	return nil
}

// HandleTaskDispatch processes an inbound task_dispatch frame strictly fail-closed
// against NECTERE_COMLINK_ALLOWED_PARENTS. When running via the built-in LS inbound
// runner (OnInboundTaskDispatch == nil && !isNilLS(h.opts.LS)), any attached
// CodeSyncSpec is deferred into the task's isolated detached git worktree so the
// remote host's base checkout is never modified.
func (h *InboundDaemonHandler) HandleTaskDispatch(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) (retErr error) {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	attempt, complete, err := h.admitInboundAction(meta, op)
	if err != nil {
		return err
	}
	if complete {
		return nil
	}
	if attempt != nil {
		defer func() {
			if retErr != nil {
				retErr = attempt.failed(retErr)
			} else {
				retErr = attempt.accepted()
			}
		}()
	}

	if h.opts.OnInboundTaskDispatch != nil {
		if op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone {
			repoDir := h.resolveRepoDirForSwarm(ctx, op.SwarmID, op.TaskName, "", "", op.CodeSync)
			gen := int(op.Generation)
			if gen <= 0 {
				gen = 1
			}
			if err := h.applyCodeSyncSpec(ctx, meta.PeerNumber, repoDir, op.SwarmID, op.TaskName, gen, op.CodeSync); err != nil {
				return fmt.Errorf("apply task_dispatch code_sync: %w", err)
			}
		}
		return h.opts.OnInboundTaskDispatch(ctx, meta, op)
	}
	if !isNilLS(h.opts.LS) {
		return h.dispatchInboundTaskAsync(meta, op)
	}
	if op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone {
		repoDir := h.resolveRepoDirForSwarm(ctx, op.SwarmID, op.TaskName, "", "", op.CodeSync)
		gen := int(op.Generation)
		if gen <= 0 {
			gen = 1
		}
		if err := h.applyCodeSyncSpec(ctx, meta.PeerNumber, repoDir, op.SwarmID, op.TaskName, gen, op.CodeSync); err != nil {
			return fmt.Errorf("apply task_dispatch code_sync: %w", err)
		}
	}
	return nil
}

// HandleWorkReportCodeSync verifies and applies a remote worker's reverse CodeSyncSpec
// onto the parent repository's disjoint local staging ref
// refs/nectere/<swarmID>/<taskName>/g<gen>/out WITHOUT checking out over or modifying
// the parent working tree, index, or HEAD.
func (h *InboundDaemonHandler) HandleWorkReportCodeSync(
	ctx context.Context,
	meta InboundMessageContext,
	swarmID, memberName, taskName string,
	gen int,
	codeSync *CodeSyncSpec,
) error {
	if codeSync == nil || codeSync.Mode == "" || codeSync.Mode == CodeSyncModeNone {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if gen <= 0 {
		return fmt.Errorf("%w: invalid reverse code_sync generation %d", ErrInvalidGitSpec, gen)
	}
	stagingRef, err := BuildDisjointRefName(swarmID, taskName, gen, CodeSyncDirectionOut)
	if err != nil {
		return fmt.Errorf("comlinkbridge: invalid reverse code_sync staging ref: %w", err)
	}
	if err := ValidateGitSHA(codeSync.CommitSHA); err != nil {
		return fmt.Errorf("comlinkbridge: invalid reverse code_sync commit_sha: %w", err)
	}
	repoDir := h.resolveRepoDirForSwarm(ctx, swarmID, taskName, "", "", codeSync)
	if repoDir == "" {
		return fmt.Errorf("comlinkbridge: cannot resolve parent git repo for reverse code_sync (%s/%s g%d)", swarmID, taskName, gen)
	}
	if fp := strings.TrimSpace(codeSync.RepoFingerprint); fp != "" {
		localFP, fpErr := ComputeRepoFingerprint(ctx, repoDir)
		if fpErr != nil {
			return fmt.Errorf("comlinkbridge: compute parent repo fingerprint: %w", fpErr)
		}
		if localFP != fp {
			return fmt.Errorf("comlinkbridge: reverse code_sync repo fingerprint mismatch: parent=%s remote=%s", localFP, fp)
		}
	}
	// ApplyCodeSync with empty TargetBranch fetches and verifies CommitSHA strictly into
	// the object store / isolated fetch ref without touching HEAD, index, or working tree.
	if err := h.applyCodeSyncSpec(ctx, meta.PeerNumber, repoDir, swarmID, taskName, gen, codeSync); err != nil {
		return fmt.Errorf("comlinkbridge: apply reverse work_report code_sync (%s/%s g%d): %w", swarmID, taskName, gen, err)
	}

	unlock, err := lockGitCommonDir(ctx, repoDir)
	if err != nil {
		return fmt.Errorf("comlinkbridge: lock parent git dir for staging ref: %w", err)
	}
	defer unlock()

	verifiedSHA, err := resolveCommitSHA(ctx, repoDir, codeSync.CommitSHA)
	if err != nil {
		return fmt.Errorf("comlinkbridge: verify reverse code_sync commit %s: %w", codeSync.CommitSHA, err)
	}
	if verifiedSHA != codeSync.CommitSHA {
		return fmt.Errorf("%w: resolved reverse commit %s != expected %s", ErrInvalidGitSpec, verifiedSHA, codeSync.CommitSHA)
	}
	if _, err := runHardenedGit(ctx, repoDir, "update-ref", "--", stagingRef, verifiedSHA); err != nil {
		return fmt.Errorf("comlinkbridge: update parent staging ref %s: %w", stagingRef, err)
	}
	if isolatedRef, refErr := buildIsolatedBundleFetchRef(swarmID, taskName, gen); refErr == nil && isolatedRef != "" && isolatedRef != stagingRef {
		_, _ = runHardenedGit(ctx, repoDir, "update-ref", "-d", "--", isolatedRef)
	}
	return nil
}

// HandleReviewRequest processes an inbound review_request frame fail-closed.
func (h *InboundDaemonHandler) HandleReviewRequest(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) (retErr error) {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	attempt, complete, err := h.admitInboundAction(meta, op)
	if err != nil {
		return err
	}
	if complete {
		return nil
	}
	if attempt != nil {
		defer func() {
			if retErr != nil {
				retErr = attempt.failed(retErr)
			} else {
				retErr = attempt.accepted()
			}
		}()
	}

	if h.opts.OnInboundReviewRequest != nil {
		return h.opts.OnInboundReviewRequest(ctx, meta, op)
	}
	if !isNilLS(h.opts.LS) {
		return h.dispatchInboundReviewAsync(meta, op)
	}
	return nil
}

// HandleTaskCancel processes an inbound task_cancel frame fail-closed against
// NECTERE_COMLINK_ALLOWED_PARENTS, cancels matching active inbound execution
// contexts, and invokes ls.CancelCascadeInvocation safely.
func (h *InboundDaemonHandler) HandleTaskCancel(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	if h == nil {
		return nil
	}
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if h.opts.OnInboundTaskCancel != nil {
		if err := h.opts.OnInboundTaskCancel(ctx, meta, op); err != nil {
			return err
		}
	}

	swarmID := strings.TrimSpace(op.SwarmID)
	normMem := normalizeMember(op.MemberName)
	taskName := strings.TrimSpace(op.TaskName)
	convID := strings.TrimSpace(op.ConvID)
	if (swarmID == "" || normMem == "") && strings.HasPrefix(convID, "comlink:") {
		parts := strings.SplitN(strings.TrimPrefix(convID, "comlink:"), ":", 2)
		if len(parts) == 2 {
			if swarmID == "" {
				swarmID = strings.TrimSpace(parts[0])
			}
			if normMem == "" {
				normMem = normalizeMember(parts[1])
			}
		}
	}
	if swarmID == "" || (taskName == "" && normMem == "") {
		return nil
	}

	var cancels []context.CancelFunc
	var cascadeIDs []string
	h.mu.Lock()
	for k, run := range h.activeRuns {
		if run == nil {
			continue
		}
		if k.peerNumber != meta.PeerNumber {
			continue
		}
		if k.swarmID != swarmID {
			continue
		}
		if normMem != "" && k.memberName != normMem {
			continue
		}
		if taskName != "" && k.taskName != taskName {
			continue
		}
		if op.Generation > 0 && k.generation != op.Generation {
			continue
		}
		run.canceled = true
		if run.cancel != nil {
			cancels = append(cancels, run.cancel)
		}
		if !h.closed && run.cascadeID != "" && !run.cascadeCanceled {
			run.cascadeCanceled = true
			cascadeIDs = append(cascadeIDs, run.cascadeID)
		}
	}
	h.mu.Unlock()

	for _, cancelFn := range cancels {
		cancelFn()
	}
	if len(cascadeIDs) > 0 {
		cancelCascadesBounded(h.opts.LS, cascadeIDs)
	}
	return nil
}

// HandleChildSwarmDispatch verifies allowlist, Ed25519 key pin, DelegationGrant +
// GrantChain + RemoteMemberQuota + Nonce anti-replay + ExpiresAtUTC, unpacks
// optional CodeSyncSpec, initializes the isolated local child swarm, binds
// RemoteParentPeer, seeds parent contract/hazard blackboard entries, and persists
// the remote child record into daemon-wide comlink_federation.json.
func (h *InboundDaemonHandler) HandleChildSwarmDispatch(
	ctx context.Context,
	meta InboundMessageContext,
	swarmID, parentTaskName, childSwarmID string,
	grantRaw, blackboardSeedRaw json.RawMessage,
	codeSync *CodeSyncSpec,
) (retErr error) {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if meta.ProtoVersion == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	if len(grantRaw) == 0 {
		return errors.New("comlinkbridge: missing delegation_grant_raw in child_swarm_dispatch")
	}

	payload, grant, err := parseChildDispatchPayload(grantRaw)
	if err != nil {
		return err
	}
	if childSwarmID == "" {
		childSwarmID = grant.ChildSwarmID
	}
	if swarmID == "" {
		swarmID = grant.ParentSwarmID
	}
	if grant.ChildSwarmID == "" || grant.ChildSwarmID != childSwarmID {
		return fmt.Errorf("comlinkbridge: delegation grant child_swarm_id %q != %q", grant.ChildSwarmID, childSwarmID)
	}
	if grant.ParentSwarmID == "" || grant.ParentSwarmID != swarmID {
		return fmt.Errorf("comlinkbridge: delegation grant parent_swarm_id %q != %q", grant.ParentSwarmID, swarmID)
	}
	if grant.RemoteMemberQuota < 0 || grant.RemoteMemberQuota > swarm.HardMaxTreeMembers {
		return fmt.Errorf("comlinkbridge: invalid remote_member_quota %d", grant.RemoteMemberQuota)
	}

	if h.completedChildDelivery(meta, grant, parentTaskName, grantRaw, blackboardSeedRaw, codeSync) {
		return nil
	}
	now := h.clock().UTC()
	var expAt time.Time
	if grant.ExpiresAtUTC != "" {
		parsedExp, pErr := time.Parse(time.RFC3339Nano, grant.ExpiresAtUTC)
		if pErr != nil {
			return fmt.Errorf("comlinkbridge: invalid delegation grant expires_at_utc: %w", pErr)
		}
		expAt = parsedExp
		if !now.Before(expAt) {
			return fmt.Errorf("comlinkbridge: delegation grant expired at %s", grant.ExpiresAtUTC)
		}
	}

	var rootPub *nex.Public
	if payload.RootAuthorityPub != nil {
		rootPub = payload.RootAuthorityPub
	} else if grant.Depth == 1 {
		pubCopy := grant.ParentAuthorityPub
		rootPub = &pubCopy
	}
	if len(h.opts.AllowedRootAuthorityPubs) > 0 {
		if expectedRoot := strings.ToLower(strings.TrimSpace(h.opts.AllowedRootAuthorityPubs[meta.PeerNumber])); expectedRoot != "" {
			actualRoot := ""
			if rootPub != nil {
				actualRoot = rootPub.ID()
			} else if len(payload.GrantChain) > 0 {
				actualRoot = payload.GrantChain[0].ParentAuthorityPub.ID()
			}
			if actualRoot == "" || actualRoot != expectedRoot {
				return fmt.Errorf("comlinkbridge: delegation grant root authority %q does not match allowed root pin %q", actualRoot, expectedRoot)
			}
		}
	}
	if err := swarm.VerifyGrantChain(payload.GrantChain, &grant, rootPub, now); err != nil {
		return fmt.Errorf("comlinkbridge: delegation grant verification failed: %w", err)
	}

	if prev, hasRec := h.getChildRecord(childSwarmID); hasRec && (prev.Direction != "inbound" || prev.ParentPeerNumber != meta.PeerNumber) {
		return fmt.Errorf("comlinkbridge: child swarm %q already registered with conflicting ownership (direction=%s peer=%.16s)", childSwarmID, prev.Direction, nonEmptyString(prev.ParentPeerNumber, prev.ChildPeerNumber))
	}
	seedEntries, err := parseBlackboardSeedRaw(blackboardSeedRaw)
	if err != nil {
		return err
	}
	attempt, complete, err := h.admitChild(meta, grant, parentTaskName, grantRaw, blackboardSeedRaw, codeSync, expAt, now)
	if err != nil {
		return err
	}
	if complete {
		return nil
	}
	if attempt != nil {
		defer attempt.release()
		defer func() {
			if retErr != nil {
				retErr = attempt.failed(retErr)
			}
		}()
	} else {
		nonceKey := grant.RootSwarmID + ":" + grant.ParentSwarmID + ":" + grant.Nonce
		if h.checkAndRecordNonce(nonceKey, expAt, now) {
			return fmt.Errorf("comlinkbridge: replayed delegation grant nonce %q", grant.Nonce)
		}
	}
	repoDir := h.resolveRepoDir(swarmID, parentTaskName, childSwarmID, payload.RepoDir, codeSync)
	csMode := CodeSyncModeNone
	csBaseSHA := ""
	if (attempt == nil || !attempt.resume) && codeSync != nil && codeSync.Mode != "" && codeSync.Mode != CodeSyncModeNone {
		gen := int(grant.ParentGeneration)
		if gen <= 0 {
			gen = 1
		}
		if err := h.applyCodeSyncSpec(ctx, meta.PeerNumber, repoDir, childSwarmID, nonEmptyString(parentTaskName, "child_dispatch"), gen, codeSync); err != nil {
			return fmt.Errorf("comlinkbridge: apply child_swarm_dispatch code_sync: %w", err)
		}
		csMode = codeSync.Mode
		csBaseSHA = codeSync.CommitSHA
	}

	coordConvID := strings.TrimSpace(payload.CoordinatorConvID)
	if attempt != nil && attempt.record.CoordinatorConvID != "" {
		coordConvID = attempt.record.CoordinatorConvID
	}
	if attempt != nil && attempt.resume && coordConvID == "" {
		return errors.New("existing child lacks recorded coordinator identity")
	}
	autoBootCoord := false
	var resolvedCoordModel lsclient.ResolvedModel
	var coordWorkspaces []string
	if coordConvID == "" {
		if !isNilLS(h.opts.LS) {
			if h.isClosing() {
				return errors.New("comlinkbridge: inbound daemon handler is closed")
			}
			resolvedCoordModel = resolveInboundModel(ctx, h.opts.LS, remoteOpMessage{}, false)
			coordWorkspaces = filterLocalWorkspaceURIs(payload.WorkspaceURIs, repoDir)
			coordTitle := strings.TrimSpace(payload.Title)
			if coordTitle == "" {
				coordTitle = childSwarmID
			}
			startedCID, startErr := h.opts.LS.StartCascade(ctx, lsclient.StartCascadeParams{
				RequestedModel: resolvedCoordModel.Enum,
				WorkspaceURIs:  coordWorkspaces,
				Tags:           BuildRemoteChildCoordinatorTags(childSwarmID, swarmID),
				Title:          fmt.Sprintf("[Nectere Child Coordinator] %s", truncateRunes(coordTitle, 48)),
			})
			if startErr != nil {
				return fmt.Errorf("comlinkbridge: auto-boot remote child coordinator StartCascade failed: %w", startErr)
			}
			startedCID = strings.TrimSpace(startedCID)
			if startedCID == "" {
				return errors.New("comlinkbridge: auto-boot remote child coordinator StartCascade returned empty conversation ID")
			}
			coordConvID = startedCID
			autoBootCoord = true
		} else {
			coordConvID = "comlink-child:" + childSwarmID + ":coordinator"
		}
	}
	if err := attempt.checkpoint("coordinator_known", coordConvID); err != nil {
		return err
	}
	var coordIdentity *nex.Identity
	if h.opts.ChildCoordinatorIdentityFn != nil {
		coordIdentity = h.opts.ChildCoordinatorIdentityFn(grant)
	}
	if coordIdentity == nil && h.fed != nil && h.fed.DaemonPublic().ID() == grant.DelegatePubID {
		idCopy := h.fed.daemonIdentity()
		coordIdentity = &idCopy
	}

	goalPurpose := strings.TrimSpace(payload.GoalPurpose)
	if goalPurpose == "" {
		goalPurpose = fmt.Sprintf("Execute delegated remote child swarm %s for parent task %s", childSwarmID, nonEmptyString(parentTaskName, grant.ParentTaskID))
	}
	permPolicy := nonEmptyString(payload.PermissionPolicy, h.opts.PermissionPolicy)
	if permPolicy == "" {
		permPolicy = "strict"
	}

	initWorkspaces := payload.WorkspaceURIs
	if autoBootCoord && len(coordWorkspaces) > 0 {
		initWorkspaces = coordWorkspaces
	}
	if attempt == nil || !attempt.resume {
		if err := attempt.checkpoint("child_init_attempted", coordConvID); err != nil {
			return err
		}
		_, err = h.swarms.InitRemoteChildSwarm(ctx, swarm.InitRemoteChildSwarmRequest{
			Grant:               grant,
			GrantChain:          payload.GrantChain,
			RootAuthorityPub:    rootPub,
			ParentTaskName:      parentTaskName,
			Title:               payload.Title,
			GoalPurpose:         goalPurpose,
			Constraints:         payload.Constraints,
			PermissionPolicy:    permPolicy,
			AutoSettle:          payload.AutoSettle,
			AutoDispatch:        payload.AutoDispatch,
			WorkspaceURIs:       initWorkspaces,
			CoordinatorConvID:   coordConvID,
			CoordinatorIdentity: coordIdentity,
			AncestorWitnessIDs:  payload.AncestorWitnessIDs,
		})
		if err != nil {
			if autoBootCoord {
				cancelCascadeBounded(h.opts.LS, coordConvID)
			}
			return err
		}

	}
	if err := attempt.checkpoint("child_initialized", coordConvID); err != nil {
		return err
	}
	if err := h.swarms.SetRemoteParentPeer(childSwarmID, meta.PeerNumber); err != nil {
		if autoBootCoord {
			cancelCascadeBounded(h.opts.LS, coordConvID)
		}
		return fmt.Errorf("bind remote parent peer: %w", err)
	}
	if _, tokErr := EnsureChildCoordinatorExecToken(h.swarms, childSwarmID, coordConvID, 0); tokErr != nil {
		if errors.Is(tokErr, execauth.ErrMissingKey) {
			log.Printf("[comlinkbridge/daemon_handler] skipping child coordinator exec token for %s: %v", childSwarmID, tokErr)
		} else {
			if autoBootCoord {
				cancelCascadeBounded(h.opts.LS, coordConvID)
			}
			return fmt.Errorf("ensure child coordinator exec token: %w", tokErr)
		}
	}
	if len(seedEntries) > 0 {
		if err := h.swarms.SeedBlackboardSnapshot(childSwarmID, seedEntries); err != nil {
			if autoBootCoord {
				cancelCascadeBounded(h.opts.LS, coordConvID)
			}
			return fmt.Errorf("seed remote child blackboard: %w", err)
		}
	}

	h.upsertChildRecord(RemoteChildRecord{
		ChildSwarmID:        childSwarmID,
		ParentSwarmID:       swarmID,
		ParentTaskName:      parentTaskName,
		ParentTaskID:        grant.ParentTaskID,
		ParentPeerNumber:    meta.PeerNumber,
		DelegatePubID:       grant.DelegatePubID,
		DelegationGrantHash: swarm.DelegationGrantHash(grant),
		RemoteMemberQuota:   grant.RemoteMemberQuota,
		Direction:           "inbound",
		Status:              "active",
		CoordinatorConvID:   coordConvID,
		CodeSyncMode:        csMode,
		CodeSyncRepoDir:     repoDir,
		CodeSyncBaseSHA:     csBaseSHA,
		CreatedAt:           now,
	})
	if attempt != nil {
		rec, _ := h.getChildRecord(childSwarmID)
		if err := attempt.finish(rec); err != nil {
			return err
		}
	}
	if autoBootCoord {
		prompt := buildRemoteChildCoordinatorPrompt(
			childSwarmID, swarmID, parentTaskName, payload.Title, goalPurpose, payload.Constraints, permPolicy, grant, seedEntries,
		)
		msgID := fmt.Sprintf("comlink-child-boot-%s", sanitizeIDToken(childSwarmID))
		h.kickoffRemoteChildCoordinatorAsync(childSwarmID, coordConvID, resolvedCoordModel.Enum, prompt, msgID)
	}
	return nil
}

// HandleChildSwarmPrune authorizes an inbound child_swarm_prune fail-closed against
// the verified parent peer, persisted inbound RemoteChildRecord, and DelegationGrant
// lineage (refusing to prune local nested children or children owned by another peer),
// then invokes PruneChildSwarm.
func (h *InboundDaemonHandler) HandleChildSwarmPrune(ctx context.Context, meta InboundMessageContext, swarmID, childSwarmID, reason string) error {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if meta.ProtoVersion == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	if meta.ProtoVersion != ComlinkProtoV2 {
		return fmt.Errorf("comlinkbridge: child_swarm_prune requires protocol v2 (got %d)", meta.ProtoVersion)
	}
	if strings.TrimSpace(childSwarmID) == "" || strings.TrimSpace(swarmID) == "" {
		return errors.New("comlinkbridge: swarm_id and child_swarm_id are required for prune")
	}
	rec, hasRec := h.getChildRecord(childSwarmID)
	if !hasRec || rec.Direction != "inbound" || rec.ParentPeerNumber == "" || rec.ParentPeerNumber != meta.PeerNumber || rec.ParentSwarmID != swarmID {
		return fmt.Errorf("comlinkbridge: peer %.16s unauthorized to prune child swarm %q (no matching inbound remote child record)", meta.PeerNumber, childSwarmID)
	}
	snap, ok := h.swarms.GetSwarm(childSwarmID)
	if !ok || snap == nil || snap.Lineage == nil || snap.Lineage.DelegationGrant == nil {
		return fmt.Errorf("comlinkbridge: child swarm %q not found or lacks DelegationGrant lineage", childSwarmID)
	}
	if snap.Lineage.ParentSwarmID != swarmID {
		return fmt.Errorf("comlinkbridge: prune parent mismatch: got %q want %q", swarmID, snap.Lineage.ParentSwarmID)
	}
	if snap.Lineage.RemoteParentPeer == "" || snap.Lineage.RemoteParentPeer != meta.PeerNumber {
		return fmt.Errorf("comlinkbridge: peer %.16s does not own remote child %q", meta.PeerNumber, childSwarmID)
	}

	if _, err := h.swarms.PruneChildSwarm(ctx, snap.CoordinatorConvID, childSwarmID, reason, true); err != nil {
		return err
	}
	rec.Status = "pruned"
	h.upsertChildRecord(rec)
	return nil
}

// HandleBlackboardPromote processes an inbound blackboard_promote frame fail-closed,
// requiring a persisted outbound RemoteChildRecord binding childSwarmID to meta.PeerNumber
// and parentSwarmID before appending to parentSwarmID's blackboard.
func (h *InboundDaemonHandler) HandleBlackboardPromote(ctx context.Context, meta InboundMessageContext, swarmID string, entryRaw json.RawMessage) error {
	if meta.ProtoVersion == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	if meta.ProtoVersion != ComlinkProtoV2 {
		return fmt.Errorf("comlinkbridge: blackboard_promote requires protocol v2 (got %d)", meta.ProtoVersion)
	}
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" || strings.TrimSpace(meta.PeerNumber) == "" {
		return errors.New("comlinkbridge: blackboard_promote requires swarm_id and authenticated peer_number")
	}
	var entry swarm.BlackboardEntry
	if err := json.Unmarshal(entryRaw, &entry); err != nil {
		return fmt.Errorf("comlinkbridge: decode blackboard_promote entry: %w", err)
	}
	childSwarmID := strings.TrimSpace(meta.ChildSwarmID)
	if childSwarmID == "" {
		if idx := strings.IndexByte(entry.ID, ':'); idx > 0 {
			childSwarmID = entry.ID[:idx]
		}
	}
	if childSwarmID == "" {
		if idx := strings.LastIndexByte(entry.Author, '@'); idx >= 0 && idx+1 < len(entry.Author) {
			childSwarmID = entry.Author[idx+1:]
		}
	}
	if childSwarmID == "" {
		return errors.New("comlinkbridge: blackboard_promote missing child_swarm_id")
	}
	rec, hasRec := h.getChildRecord(childSwarmID)
	if !hasRec || rec.Direction != "outbound" || rec.ChildPeerNumber == "" || rec.ChildPeerNumber != meta.PeerNumber || rec.ParentSwarmID == "" || rec.ParentSwarmID != swarmID {
		return fmt.Errorf("comlinkbridge: peer %.16s unauthorized to promote blackboard for child %q", meta.PeerNumber, childSwarmID)
	}
	_, err := h.swarms.ReceiveRemoteBlackboardPromote(swarmID, childSwarmID, entry)
	return err
}

// HandleChildRollupReturn verifies fail-closed that childSwarmID is an outbound remote
// child owned by meta.PeerNumber (matching swarmID and ParentTaskName), checks the
// gzipped RemoteChildProofArchive SHA-256, applies any reverse git_bundle/git_ref
// CodeSyncSpec, and invokes AttachRemoteChildRollup so parent VerifySwarmTree passes
// 100% offline.
func (h *InboundDaemonHandler) HandleChildRollupReturn(
	ctx context.Context,
	meta InboundMessageContext,
	swarmID, parentTaskName, childSwarmID string,
	rollupRaw json.RawMessage,
	proofArchive []byte,
	codeSync *CodeSyncSpec,
) error {
	if meta.ProtoVersion == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	if meta.ProtoVersion != ComlinkProtoV2 {
		return fmt.Errorf("comlinkbridge: child_rollup_return requires protocol v2 (got %d)", meta.ProtoVersion)
	}
	if strings.TrimSpace(meta.PeerNumber) == "" || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(parentTaskName) == "" || strings.TrimSpace(childSwarmID) == "" {
		return errors.New("comlinkbridge: child_rollup_return missing peer_number, swarm_id, parent_task_name, or child_swarm_id")
	}
	rec, hasRec := h.getChildRecord(childSwarmID)
	if !hasRec || rec.Direction != "outbound" || rec.ChildPeerNumber == "" || rec.ChildPeerNumber != meta.PeerNumber || rec.ParentSwarmID == "" || rec.ParentSwarmID != swarmID {
		return fmt.Errorf("comlinkbridge: peer %.16s unauthorized to return rollup for child %q", meta.PeerNumber, childSwarmID)
	}
	if rec.ParentTaskName != "" && rec.ParentTaskName != parentTaskName {
		return fmt.Errorf("comlinkbridge: rollup parent_task_name mismatch %q != %q", parentTaskName, rec.ParentTaskName)
	}
	if len(proofArchive) == 0 {
		return fmt.Errorf("comlinkbridge: child_rollup_return for %s missing RemoteChildProofArchive payload", childSwarmID)
	}
	if meta.ProofArchiveSHA256 != "" {
		sum := sha256.Sum256(proofArchive)
		gotSHA := hex.EncodeToString(sum[:])
		if gotSHA != meta.ProofArchiveSHA256 {
			return fmt.Errorf("comlinkbridge: proof archive sha256 %s != %s", gotSHA, meta.ProofArchiveSHA256)
		}
	}
	if codeSync != nil && codeSync.Mode != "" && codeSync.Mode != CodeSyncModeNone {
		repoDir := h.resolveRepoDir(swarmID, parentTaskName, childSwarmID, "", codeSync)
		if err := h.applyCodeSyncSpec(ctx, meta.PeerNumber, repoDir, childSwarmID, parentTaskName, 1, codeSync); err != nil {
			return fmt.Errorf("comlinkbridge: apply reverse code_sync: %w", err)
		}
	}

	if _, _, err := h.swarms.AttachRemoteChildRollup(swarmID, parentTaskName, childSwarmID, rollupRaw, proofArchive); err != nil {
		return err
	}
	rec.Status = "completed"
	h.upsertChildRecord(rec)
	return nil
}

// CompleteAndReturnRemoteChild finishes childSwarmID (if still active), exports its
// signed ChildSwarmProofRollup + gzipped RemoteChildProofArchive + referenced output
// artifacts + optional reverse git_bundle/git_ref, and streams them to the parent peer.
func (h *InboundDaemonHandler) CompleteAndReturnRemoteChild(
	ctx context.Context,
	childSwarmID string,
	status string,
	codeSyncReq *PrepareCodeSyncRequest,
) error {
	if h == nil || h.swarms == nil || h.fed == nil {
		return errors.New("comlinkbridge: daemon handler not fully initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !h.acquireReturning(childSwarmID) {
		return nil
	}
	defer h.releaseReturning(childSwarmID)

	snap, ok := h.swarms.GetSwarm(childSwarmID)
	if !ok || snap == nil {
		return fmt.Errorf("comlinkbridge: child swarm %q not found", childSwarmID)
	}
	if snap.Status == swarm.SwarmStatusActive {
		if status == "" {
			status = swarm.SwarmStatusCompleted
		}
		var err error
		snap, err = h.swarms.FinishSwarmWithOptions(ctx, childSwarmID, snap.CoordinatorConvID, status, true)
		if err != nil {
			return fmt.Errorf("finish remote child swarm %q: %w", childSwarmID, err)
		}
	}
	return h.returnRemoteChildRollupLocked(ctx, childSwarmID, codeSyncReq)
}

func (h *InboundDaemonHandler) acquireReturning(childSwarmID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.returning[childSwarmID] {
		return false
	}
	h.returning[childSwarmID] = true
	return true
}

func (h *InboundDaemonHandler) releaseReturning(childSwarmID string) {
	h.mu.Lock()
	delete(h.returning, childSwarmID)
	h.mu.Unlock()
}

// ReturnRemoteChildRollup exports and streams a terminal child swarm's
// RemoteChildProofArchive, referenced output artifacts, optional reverse code sync,
// and signed ChildSwarmProofRollup to its parent Comlink peer.
func (h *InboundDaemonHandler) ReturnRemoteChildRollup(
	ctx context.Context,
	childSwarmID string,
	codeSyncReq *PrepareCodeSyncRequest,
) error {
	if h == nil || h.swarms == nil || h.fed == nil {
		return errors.New("comlinkbridge: daemon handler not fully initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !h.acquireReturning(childSwarmID) {
		return nil
	}
	defer h.releaseReturning(childSwarmID)
	return h.returnRemoteChildRollupLocked(ctx, childSwarmID, codeSyncReq)
}

func (h *InboundDaemonHandler) returnRemoteChildRollupLocked(
	ctx context.Context,
	childSwarmID string,
	codeSyncReq *PrepareCodeSyncRequest,
) error {

	rec, hasRec := h.getChildRecord(childSwarmID)
	if hasRec && rec.Status == "returned" {
		return nil
	}

	snap, ok := h.swarms.GetSwarm(childSwarmID)
	if !ok || snap == nil || snap.Lineage == nil {
		return fmt.Errorf("comlinkbridge: child swarm %q or lineage not found", childSwarmID)
	}
	if snap.Status == swarm.SwarmStatusActive {
		return fmt.Errorf("comlinkbridge: child swarm %q is still active", childSwarmID)
	}
	parentPeer := strings.TrimSpace(snap.Lineage.RemoteParentPeer)
	if parentPeer == "" && hasRec {
		parentPeer = rec.ParentPeerNumber
	}
	if parentPeer == "" {
		return fmt.Errorf("comlinkbridge: remote parent peer unknown for child swarm %q", childSwarmID)
	}
	parentSwarmID := snap.Lineage.ParentSwarmID
	parentTaskName := snap.Lineage.ParentTaskName
	if parentTaskName == "" && hasRec {
		parentTaskName = rec.ParentTaskName
	}

	rollupJSON, archiveGzip, _, err := h.swarms.ExportRemoteChildProofBundle(childSwarmID)
	if err != nil {
		return err
	}

	// Collect referenced output artifacts from finalized child tasks (bounded by maxTransferBytes).
	var extraArts []OutboundArtifactTransfer
	seenDigest := make(map[string]bool)
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil || t.Result == nil {
			continue
		}
		for _, art := range t.Result.Artifacts {
			if art.Digest == "" || seenDigest[art.Digest] {
				continue
			}
			seenDigest[art.Digest] = true
			if data, gErr := h.swarms.GetArtifact(childSwarmID, art.Digest); gErr == nil && len(data) > 0 && int64(len(data)) <= h.maxTransferBytes {
				extraArts = append(extraArts, OutboundArtifactTransfer{
					Kind:    ChunkKindArtifact,
					Payload: data,
				})
			}
		}
	}

	// Optional reverse git_bundle / git_ref sync.
	var preparedCS *PreparedCodeSync
	if codeSyncReq != nil && codeSyncReq.Mode != "" && codeSyncReq.Mode != CodeSyncModeNone {
		req := *codeSyncReq
		if req.Direction == "" {
			req.Direction = CodeSyncDirectionOut
		}
		if req.SwarmID == "" {
			req.SwarmID = childSwarmID
		}
		if req.TaskName == "" {
			req.TaskName = nonEmptyString(parentTaskName, "child_return")
		}
		if req.Generation <= 0 {
			req.Generation = max(int(snap.Lineage.ParentGeneration), 1)
		}
		if len(req.PeerTips) == 0 && hasRec && rec.CodeSyncBaseSHA != "" {
			req.PeerTips = []string{rec.CodeSyncBaseSHA}
		}
		preparedCS, err = PrepareCodeSync(ctx, req)
		if err != nil {
			return fmt.Errorf("prepare reverse code sync: %w", err)
		}
	} else if hasRec && rec.CodeSyncMode != "" && rec.CodeSyncMode != CodeSyncModeNone && rec.CodeSyncRepoDir != "" && rec.CodeSyncBaseSHA != "" {
		preparedCS, err = PrepareCodeSync(ctx, PrepareCodeSyncRequest{
			Mode:           rec.CodeSyncMode,
			RepoDir:        rec.CodeSyncRepoDir,
			SwarmID:        childSwarmID,
			TaskName:       nonEmptyString(parentTaskName, "child_return"),
			Generation:     max(int(snap.Lineage.ParentGeneration), 1),
			Direction:      CodeSyncDirectionOut,
			PeerTips:       []string{rec.CodeSyncBaseSHA},
			MaxBundleBytes: h.maxTransferBytes,
			LocalGitRemote: h.gitRemote,
		})
		if err != nil {
			return fmt.Errorf("prepare default reverse code sync: %w", err)
		}
	}

	if err := h.fed.ReturnChildRollupWithSync(ctx, parentPeer, parentSwarmID, parentTaskName, childSwarmID, rollupJSON, archiveGzip, preparedCS, extraArts...); err != nil {
		return err
	}
	if hasRec {
		rec.Status = "returned"
		h.upsertChildRecord(rec)
	}
	return nil
}

func (h *InboundDaemonHandler) pollCompletedInboundChildren(ctx context.Context) int {
	h.watchPollCount.Add(1)
	recs := h.listChildRecords()
	activeRemaining := 0
	for _, rec := range recs {
		if rec.Direction != "inbound" || rec.Status != "active" {
			continue
		}
		snap, ok := h.swarms.GetSwarm(rec.ChildSwarmID)
		if !ok || snap == nil || snap.Status == swarm.SwarmStatusActive {
			activeRemaining++
			continue
		}
		if err := h.ReturnRemoteChildRollup(ctx, rec.ChildSwarmID, nil); err != nil {
			activeRemaining++
			log.Printf("[comlinkbridge/daemon_handler] auto-return remote child %s failed: %v", rec.ChildSwarmID, err)
		}
	}
	return activeRemaining
}

// HandleAccordVoteRequest processes an inbound accord_vote_request fail-closed.
func (h *InboundDaemonHandler) HandleAccordVoteRequest(ctx context.Context, meta InboundMessageContext, swarmID, memberName, gateID string, payload json.RawMessage) error {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if h.opts.OnInboundAccordVoteRequest != nil {
		return h.opts.OnInboundAccordVoteRequest(ctx, meta, swarmID, memberName, gateID, payload)
	}
	return nil
}

// HandleAccordVoteSubmit forwards an authenticated remote accord_vote_submit
// frame into *swarm.Manager.CastAccordBallot.
func (h *InboundDaemonHandler) HandleAccordVoteSubmit(_ context.Context, _ InboundMessageContext, swarmID, memberName, gateID, optionID, rationale string, payload json.RawMessage) error {
	if h.swarms == nil {
		return nil
	}
	snap, ok := h.swarms.GetSwarm(swarmID)
	if !ok || snap == nil {
		return fmt.Errorf("comlinkbridge: swarm %q not found for accord vote", swarmID)
	}
	mem := snap.Members[normalizeMember(memberName)]
	if mem == nil {
		for k, m := range snap.Members {
			if strings.EqualFold(k, memberName) {
				mem = m
				break
			}
		}
	}
	if mem == nil || mem.ConversationID == "" {
		return fmt.Errorf("comlinkbridge: member @%s not found in swarm %q", memberName, swarmID)
	}
	var extra struct {
		Position        nex.BallotPosition            `json:"position,omitempty"`
		Choices         map[string]nex.BallotPosition `json:"choices,omitempty"`
		VetoOptionID    string                        `json:"veto_option_id,omitempty"`
		VetoEvidenceIDs []string                      `json:"veto_evidence_ids,omitempty"`
		VetoReason      string                        `json:"veto_reason,omitempty"`
	}
	if len(payload) > 0 {
		_ = json.Unmarshal(payload, &extra)
	}
	_, err := h.swarms.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID:         swarmID,
		CallerConvID:    mem.ConversationID,
		GateID:          gateID,
		OptionID:        optionID,
		Position:        extra.Position,
		Choices:         extra.Choices,
		Rationale:       rationale,
		VetoOptionID:    extra.VetoOptionID,
		VetoEvidenceIDs: extra.VetoEvidenceIDs,
		VetoReason:      extra.VetoReason,
	})
	return err
}

// HandleBoardDelta processes an inbound board_delta frame fail-closed.
func (h *InboundDaemonHandler) HandleBoardDelta(ctx context.Context, meta InboundMessageContext, swarmID string, deltaRaw json.RawMessage) error {
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if h.opts.OnInboundBoardDelta != nil {
		return h.opts.OnInboundBoardDelta(ctx, meta, swarmID, deltaRaw)
	}
	return nil
}

// HandleHostCapacity forwards HostCapacity.TokenUsage deltas from host_hello and
// host_heartbeat pings into swarm.Manager's rootTreeTracker shared budget accounting.
func (h *InboundDaemonHandler) HandleHostCapacity(_ context.Context, peerNumber string, capInfo HostCapacity) {
	if h == nil || h.swarms == nil || len(capInfo.TokenUsage) == 0 {
		return
	}
	h.forwardTokenUsage(peerNumber, "", "", capInfo.TokenUsage)
}

// HandleRemoteTokenUsage forwards HostCapacity.TokenUsage deltas carried on work_report
// frames into swarm.Manager's rootTreeTracker shared budget accounting.
func (h *InboundDaemonHandler) HandleRemoteTokenUsage(_ context.Context, meta InboundMessageContext, swarmID, memberName string, tokenUsage map[string]uint64) {
	if h == nil || h.swarms == nil || len(tokenUsage) == 0 {
		return
	}
	h.forwardTokenUsage(meta.PeerNumber, swarmID, memberName, tokenUsage)
}

// SetOnTaskProgress installs or clears the OpTaskProgress callback on h.
func (h *InboundDaemonHandler) SetOnTaskProgress(fn func(ctx context.Context, meta InboundMessageContext, progress RemoteTaskProgress)) {
	if h == nil {
		return
	}
	h.rcMu.Lock()
	h.onTaskProgress = fn
	h.rcMu.Unlock()
}

// SetOnRemoteTokenUsageDetail installs or clears the split-usage callback for OpWorkReport frames.
func (h *InboundDaemonHandler) SetOnRemoteTokenUsageDetail(fn func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, taskName string, generation uint64, usage lsclient.TokenUsage)) {
	if h == nil {
		return
	}
	h.rcMu.Lock()
	h.onRemoteTokenUsageDetail = fn
	h.rcMu.Unlock()
}

// NewRemoteMidTaskTaperFunc builds the decoupled swarm.RemoteMidTaskTaperFunc
// callback that dispatches parent-driven mid-task taper commands over fed with
// fail-open semantics (Applied==true ONLY when remote Switched==true and err==nil).
func NewRemoteMidTaskTaperFunc(fed *FederationBridge) swarm.RemoteMidTaskTaperFunc {
	if fed == nil {
		return nil
	}
	return func(ctx context.Context, req swarm.RemoteMidTaskTaperRequest) (swarm.RemoteMidTaskTaperResult, error) {
		ack, err := fed.SendMidTaskTaper(ctx, req.Peer, MidTaskTaperRequest{
			SwarmID:          req.SwarmID,
			MemberName:       req.MemberName,
			TaskName:         req.TaskName,
			Action:           req.Action,
			FromModel:        nonEmptyString(req.FromModelEnum, req.FromModelLabel),
			TargetModelEnum:  req.TargetModelEnum,
			TargetModelLabel: req.TargetModelLabel,
			TargetModelAlias: req.TargetModelAlias,
			ClientMessageID:  req.ClientMessageID,
			DecisionID:       req.DecisionID,
			Reason:           req.Reason,
			Generation:       req.Generation,
		})
		var stepCount uint32
		if ack.StepCount > 0 {
			stepCount = uint32(ack.StepCount)
		}
		return swarm.RemoteMidTaskTaperResult{
			Reason:              nonEmptyString(ack.Reason, ack.Error),
			ActualModelEnum:     ack.AppliedModelEnum,
			ActualModelLabel:    ack.AppliedModelLabel,
			Usage:               cloneTokenUsage(ack.Usage),
			InterruptOverheadMs: ack.InterruptOverheadMs,
			StepCount:           stepCount,
			Applied:             ack.Switched && err == nil,
		}, err
	}
}

func remoteTaskProgressToSwarmSnapshot(peer string, progress RemoteTaskProgress) swarm.RemoteTaskProgressSnapshot {
	snap := swarm.RemoteTaskProgressSnapshot{
		SwarmID:            progress.SwarmID,
		MemberName:         progress.MemberName,
		TaskName:           progress.TaskName,
		ConvID:             progress.CascadeID,
		Peer:               peer,
		Status:             progress.Status,
		CurrentModelEnum:   progress.CurrentModel,
		LastReplyExcerpt:   progress.LastReplyExcerpt,
		LastError:          progress.LastError,
		RecentSteps:        slices.Clone(progress.RecentSteps),
		Usage:              cloneTokenUsage(progress.Usage),
		Generation:         progress.Generation,
		StepCount:          progress.StepCount,
		ReadSteps:          progress.ReadSteps,
		EditSteps:          progress.EditSteps,
		CommandSteps:       progress.CommandSteps,
		MCPSteps:           progress.MCPSteps,
		ErrorSteps:         progress.ErrorSteps,
		RecentErrors:       progress.RecentErrors,
		WaitingStepCount:   progress.WaitingStepCount,
		ActiveMutatingTool: progress.ActiveMutatingTool,
		ReportingWork:      progress.ReportingWork,
		ContractToolCalled: progress.ContractToolCalled,
	}
	if progress.ObservedAtUnixMs > 0 {
		snap.ObservedAt = time.UnixMilli(progress.ObservedAtUnixMs).UTC()
	}
	return snap
}

// HandleTaskProgress ingests periodic best-effort OpTaskProgress snapshots from remote
// workers, updates monotonic tree token accounting, forwards progress to the parent
// swarm's dynamic model controller, and invokes any registered OnTaskProgress hook.
func (h *InboundDaemonHandler) HandleTaskProgress(ctx context.Context, meta InboundMessageContext, progress RemoteTaskProgress) {
	if h == nil {
		return
	}
	if h.swarms != nil && progress.SwarmID != "" && progress.MemberName != "" {
		if progress.Usage != nil {
			if usageMap := tokenUsageDetailToMap(progress.Usage); len(usageMap) > 0 {
				h.forwardTokenUsage(meta.PeerNumber, progress.SwarmID, progress.MemberName, usageMap)
			}
		}
		h.swarms.RecordRemoteTaskProgress(remoteTaskProgressToSwarmSnapshot(meta.PeerNumber, progress))
	}
	h.rcMu.RLock()
	fn := h.onTaskProgress
	h.rcMu.RUnlock()
	if fn != nil {
		fn(ctx, meta, progress)
	}
}

// HandleRemoteTokenUsageDetail forwards split TokenUsage counters carried on OpWorkReport frames
// to the parent swarm's dynamic model controller and any registered OnRemoteTokenUsageDetail hook.
func (h *InboundDaemonHandler) HandleRemoteTokenUsageDetail(ctx context.Context, meta InboundMessageContext, swarmID, memberName, taskName string, generation uint64, usage lsclient.TokenUsage) {
	if h == nil {
		return
	}
	if h.swarms != nil && swarmID != "" && memberName != "" {
		uCopy := usage
		h.swarms.RecordRemoteTaskProgress(swarm.RemoteTaskProgressSnapshot{
			SwarmID:    swarmID,
			MemberName: memberName,
			TaskName:   taskName,
			Peer:       meta.PeerNumber,
			Generation: generation,
			Usage:      &uCopy,
		})
	}
	h.rcMu.RLock()
	fn := h.onRemoteTokenUsageDetail
	h.rcMu.RUnlock()
	if fn != nil {
		fn(ctx, meta, swarmID, memberName, taskName, generation, usage)
	}
}

// SendMidTaskTaper dispatches a correlated OpMidTaskTaper command to peerNum through
// the attached FederationBridge with bounded fail-open semantics.
func (h *InboundDaemonHandler) SendMidTaskTaper(ctx context.Context, peerNum string, req MidTaskTaperRequest) (MidTaskTaperAck, error) {
	if h == nil || h.fed == nil {
		return (*PeerSessions)(nil).SendMidTaskTaper(ctx, peerNum, req)
	}
	return h.fed.SendMidTaskTaper(ctx, peerNum, req)
}

func (h *InboundDaemonHandler) forwardTokenUsage(peerNumber, explicitSwarmID, explicitMember string, tokenUsage map[string]uint64) {
	for rawKey, tokens := range tokenUsage {
		if tokens == 0 {
			continue
		}
		key := strings.TrimSpace(rawKey)
		if explicitSwarmID != "" {
			convID := key
			if strings.HasPrefix(key, "comlink:") {
				parts := strings.SplitN(key, ":", 3)
				if len(parts) >= 2 && parts[1] != "" {
					h.swarms.RecordRemoteTokenUsage(parts[1], key, tokens)
					continue
				}
			}
			if convID == "" || convID == "total" || len(h.swarms.MembershipsForConversation(convID)) == 0 {
				if explicitMember != "" {
					convID = "comlink:" + explicitSwarmID + ":" + normalizeMember(explicitMember)
					if key != "" && key != "total" {
						convID += ":" + key
					}
				} else {
					convID = "comlink-peer:" + peerNumber + ":" + nonEmptyString(key, "total")
				}
			}
			h.swarms.RecordRemoteTokenUsage(explicitSwarmID, convID, tokens)
			continue
		}

		// Explicit comlink:<swarmID>:<member> conversation token key.
		if strings.HasPrefix(key, "comlink:") {
			parts := strings.SplitN(key, ":", 3)
			if len(parts) >= 2 && parts[1] != "" {
				h.swarms.RecordRemoteTokenUsage(parts[1], key, tokens)
				continue
			}
		}
		// Existing enrolled conversation ID.
		if mems := h.swarms.MembershipsForConversation(key); len(mems) > 0 {
			for _, cm := range mems {
				h.swarms.RecordRemoteTokenUsage(cm.SwarmID, key, tokens)
			}
			continue
		}
		// Family or aggregate bucket (e.g. "google", "anthropic", "total"): attribute
		// to every active swarm using this peer circuit or outbound remote child.
		targetSwarms := make(map[string]struct{})
		if h.fed != nil {
			for _, sk := range h.fed.PeekCircuitStreams(peerNumber) {
				if sk.SwarmID != "" {
					targetSwarms[sk.SwarmID] = struct{}{}
				}
			}
			for _, rc := range h.fed.ListRemoteChildren() {
				if rc.Direction == "outbound" && rc.ChildPeerNumber == peerNumber && rc.ParentSwarmID != "" {
					targetSwarms[rc.ParentSwarmID] = struct{}{}
				}
			}
		}
		synthConv := "comlink-peer:" + peerNumber + ":" + nonEmptyString(key, "total")
		for sid := range targetSwarms {
			h.swarms.RecordRemoteTokenUsage(sid, synthConv, tokens)
		}
	}
}

// HandleRepoSyncProbe responds to on-demand repo_sync_probe requests with <= 16
// tips for the matching repoFingerprint.
func (h *InboundDaemonHandler) HandleRepoSyncProbe(ctx context.Context, peerNumber, repoFingerprint string) ([]string, error) {
	return h.HandleRepoSyncProbeWithURIs(ctx, peerNumber, repoFingerprint, nil)
}

// HandleRepoSyncProbeWithURIs responds to on-demand repo_sync_probe requests with
// <= 16 tips for the local git repository strictly matching repoFingerprint.
// Optional workspaceURIs are treated strictly as untrusted path/basename hints and
// never return tips unless ComputeRepoFingerprint matches repoFingerprint.
func (h *InboundDaemonHandler) HandleRepoSyncProbeWithURIs(ctx context.Context, _ string, repoFingerprint string, workspaceURIs []string) ([]string, error) {
	wantFP := strings.TrimSpace(repoFingerprint)
	repoDir := h.resolveRepoDirForProbe(ctx, wantFP, workspaceURIs)
	if repoDir == "" {
		return nil, nil
	}
	fp, tips, err := RepoTips(ctx, repoDir, MaxRepoSyncTipsFromEnv())
	if err != nil {
		return nil, err
	}
	if wantFP != "" && fp != wantFP {
		return nil, fmt.Errorf("repo fingerprint mismatch: got %s want %s", fp, wantFP)
	}
	return tips, nil
}

func (h *InboundDaemonHandler) rememberRepoDir(wantFP, dir string) string {
	wantFP = strings.TrimSpace(wantFP)
	dir = strings.TrimSpace(dir)
	if h == nil || wantFP == "" || dir == "" {
		return dir
	}
	h.mu.Lock()
	if h.repoDirCache == nil {
		h.repoDirCache = make(map[string]string, 8)
	}
	if len(h.repoDirCache) >= 128 {
		if _, exists := h.repoDirCache[wantFP]; !exists {
			for k := range h.repoDirCache {
				delete(h.repoDirCache, k)
				break
			}
		}
	}
	h.repoDirCache[wantFP] = dir
	h.mu.Unlock()
	return dir
}

func (h *InboundDaemonHandler) lookupCachedRepoDir(ctx context.Context, wantFP string) string {
	wantFP = strings.TrimSpace(wantFP)
	if h == nil || wantFP == "" {
		return ""
	}
	h.mu.Lock()
	cached := h.repoDirCache[wantFP]
	h.mu.Unlock()
	if cached == "" {
		return ""
	}
	if dir, fp := resolveLocalGitRepoDir(ctx, cached); dir != "" && fp == wantFP {
		return dir
	}
	h.mu.Lock()
	if h.repoDirCache[wantFP] == cached {
		delete(h.repoDirCache, wantFP)
	}
	h.mu.Unlock()
	return ""
}

func (h *InboundDaemonHandler) resolveRepoDirForProbe(ctx context.Context, wantFP string, workspaceURIs []string) string {
	if h == nil {
		return ""
	}
	if ctx == nil {
		ctx = context.Background()
	}
	wantFP = strings.TrimSpace(wantFP)
	// Respect explicit test/host override hook before cache lookup.
	if h.opts.RepoDirForSwarmFn != nil {
		if cand := strings.TrimSpace(h.opts.RepoDirForSwarmFn("", "", "", wantFP)); cand != "" {
			if wantFP == "" {
				return cand
			}
			if dir, fp := resolveLocalGitRepoDir(ctx, cand); dir != "" && fp == wantFP {
				return h.rememberRepoDir(wantFP, dir)
			}
		}
	}
	// Check repoDirCache BEFORE touching swarms or scanning filesystem roots.
	if wantFP != "" {
		if dir := h.lookupCachedRepoDir(ctx, wantFP); dir != "" {
			return dir
		}
	}
	if cand := h.resolveRepoDirForSwarm(ctx, "", "", "", "", &CodeSyncSpec{RepoFingerprint: wantFP}); cand != "" {
		if wantFP == "" {
			return cand
		}
		if dir, fp := resolveLocalGitRepoDir(ctx, cand); dir != "" && fp == wantFP {
			return h.rememberRepoDir(wantFP, dir)
		}
	}
	// Never scan untrusted URI hints or filesystem roots without a pinned fingerprint.
	if wantFP == "" {
		return ""
	}
	if h.swarms != nil {
		if reports, err := h.swarms.ListActiveWorkspaces(ctx); err == nil {
			for _, rep := range reports {
				if rep == nil || strings.TrimSpace(rep.RepoFingerprint) != wantFP {
					continue
				}
				commonDir := strings.TrimSpace(rep.GitCommonDir)
				if commonDir == "" {
					continue
				}
				parent := filepath.Dir(filepath.Clean(commonDir))
				if dir, fp := resolveLocalGitRepoDir(ctx, parent); dir != "" && fp == wantFP {
					return h.rememberRepoDir(wantFP, dir)
				}
			}
		}
	}
	if len(workspaceURIs) > 0 {
		hints := workspaceURIs
		if len(hints) > maxProbeWorkspaceURIs {
			hints = hints[:maxProbeWorkspaceURIs]
		}
		if dir, fp := resolveLocalGitRepoFromURIsMatchingFP(ctx, hints, wantFP); dir != "" && fp == wantFP {
			return h.rememberRepoDir(wantFP, dir)
		}
	}
	if dir := resolveRepoByFingerprintInSearchRoots(ctx, wantFP, workspaceURIs, RepoSearchRootsFromEnv()); dir != "" {
		return h.rememberRepoDir(wantFP, dir)
	}
	return ""
}

func (h *InboundDaemonHandler) resolveRepoDirForSwarm(ctx context.Context, swarmID, parentTaskName, childSwarmID, explicit string, cs *CodeSyncSpec) string {
	if strings.TrimSpace(explicit) != "" {
		return strings.TrimSpace(explicit)
	}
	if h == nil {
		return ""
	}
	wantFP := ""
	if cs != nil {
		wantFP = strings.TrimSpace(cs.RepoFingerprint)
	}
	if h.opts.RepoDirForSwarmFn != nil {
		if dir := strings.TrimSpace(h.opts.RepoDirForSwarmFn(swarmID, parentTaskName, childSwarmID, wantFP)); dir != "" {
			return dir
		}
	}
	if childSwarmID != "" {
		if rec, ok := h.getChildRecord(childSwarmID); ok && rec.CodeSyncRepoDir != "" {
			return rec.CodeSyncRepoDir
		}
	}
	defaultDir := strings.TrimSpace(h.opts.DefaultGitDir)
	if ctx == nil {
		ctx = context.Background()
	}
	if wantFP != "" {
		if dir := h.lookupCachedRepoDir(ctx, wantFP); dir != "" {
			return dir
		}
		if defaultDir != "" {
			if dir, fp := resolveLocalGitRepoDir(ctx, defaultDir); dir != "" && fp == wantFP {
				return h.rememberRepoDir(wantFP, defaultDir)
			}
		}
		if h != nil && h.swarms != nil {
			if sid := strings.TrimSpace(swarmID); sid != "" {
				if snap, ok := h.swarms.GetSwarm(sid); ok && snap != nil && len(snap.WorkspaceURIs) > 0 {
					if dir, fp := resolveLocalGitRepoFromURIsMatchingFP(ctx, snap.WorkspaceURIs, wantFP); dir != "" && fp == wantFP {
						return h.rememberRepoDir(wantFP, dir)
					}
				}
			}
			// Fast path: check active workspace reports without deep-cloning swarms.
			if reports, err := h.swarms.ListActiveWorkspaces(ctx); err == nil {
				for _, rep := range reports {
					if rep == nil || strings.TrimSpace(rep.RepoFingerprint) != wantFP {
						continue
					}
					commonDir := strings.TrimSpace(rep.GitCommonDir)
					if commonDir == "" {
						continue
					}
					parent := filepath.Dir(filepath.Clean(commonDir))
					if dir, fp := resolveLocalGitRepoDir(ctx, parent); dir != "" && fp == wantFP {
						return h.rememberRepoDir(wantFP, dir)
					}
				}
			}
			// Fallback: inspect active swarm summaries first, then recent summaries,
			// deduplicating WorkspaceURIs without deep-cloning all historical swarms at once.
			seenURI := make(map[string]struct{})
			summaries := h.swarms.ListSwarmSummaries()
			checkSwarmID := func(sid string) string {
				snap, ok := h.swarms.GetSwarm(sid)
				if !ok || snap == nil || len(snap.WorkspaceURIs) == 0 {
					return ""
				}
				var unseen []string
				for _, u := range snap.WorkspaceURIs {
					if _, dup := seenURI[u]; dup {
						continue
					}
					seenURI[u] = struct{}{}
					unseen = append(unseen, u)
				}
				if len(unseen) == 0 {
					return ""
				}
				if dir, fp := resolveLocalGitRepoFromURIsMatchingFP(ctx, unseen, wantFP); dir != "" && fp == wantFP {
					return h.rememberRepoDir(wantFP, dir)
				}
				return ""
			}
			for _, sum := range summaries {
				if sum.Status != swarm.SwarmStatusActive {
					continue
				}
				if dir := checkSwarmID(sum.SwarmID); dir != "" {
					return dir
				}
			}
			const maxFallbackInactiveSwarms = 16
			checked := 0
			for _, sum := range summaries {
				if sum.Status == swarm.SwarmStatusActive {
					continue
				}
				if checked >= maxFallbackInactiveSwarms {
					break
				}
				checked++
				if dir := checkSwarmID(sum.SwarmID); dir != "" {
					return dir
				}
			}
		}
		return defaultDir
	}
	if defaultDir != "" {
		return defaultDir
	}
	if h != nil && h.swarms != nil {
		if sid := strings.TrimSpace(swarmID); sid != "" {
			if snap, ok := h.swarms.GetSwarm(sid); ok && snap != nil && len(snap.WorkspaceURIs) > 0 {
				if dir, _ := resolveLocalGitRepoFromURIsMatchingFP(ctx, snap.WorkspaceURIs, ""); dir != "" {
					return dir
				}
			}
		}
	}
	return ""
}

const EnvRemoteWorktreesDir = "NECTERE_REMOTE_WORKTREES_DIR"

// isProtectedAgentConfigPath reports whether dir lies inside a ~/.gemini/ agent
// configuration subtree where Antigravity's hardcoded system protection boundary
// denies read_file/edit_file access for LLM workers and read-only verifiers.
func isProtectedAgentConfigPath(dir string) bool {
	slashed := filepath.ToSlash(filepath.Clean(dir))
	return strings.Contains(slashed, "/.gemini/") || strings.HasSuffix(slashed, "/.gemini")
}

func (h *InboundDaemonHandler) remoteWorktreesBaseDir() string {
	if envDir := strings.TrimSpace(os.Getenv(EnvRemoteWorktreesDir)); envDir != "" {
		return filepath.Clean(envDir)
	}
	dataDir := strings.TrimSpace(h.opts.DataDir)
	if dataDir == "" && h.fed != nil {
		if sp := strings.TrimSpace(h.fed.StatePath()); sp != "" {
			dataDir = filepath.Dir(sp)
		}
	}
	// Production DataDir lives under ~/.gemini/antigravity/sidecar_data/... which trips
	// Antigravity's hardcoded system protection boundary on read_file for read-only
	// remote verifiers. Place production remote worktrees under an isolated
	// owner-only directory in os.TempDir() outside ~/.gemini/ (preserving
	// non-protected custom/test temp DataDirs unchanged).
	if dataDir == "" || isProtectedAgentConfigPath(dataDir) {
		return filepath.Join(os.TempDir(), fmt.Sprintf("nectere-remote-worktrees-%d", os.Getuid()))
	}
	return filepath.Join(dataDir, "remote-worktrees")
}

func (h *InboundDaemonHandler) resolveRepoDir(swarmID, parentTaskName, childSwarmID, explicit string, cs *CodeSyncSpec) string {
	if strings.TrimSpace(explicit) != "" {
		return strings.TrimSpace(explicit)
	}
	fp := ""
	if cs != nil {
		fp = cs.RepoFingerprint
	}
	if h.opts.RepoDirForSwarmFn != nil {
		if dir := strings.TrimSpace(h.opts.RepoDirForSwarmFn(swarmID, parentTaskName, childSwarmID, fp)); dir != "" {
			return dir
		}
	}
	if childSwarmID != "" {
		if rec, ok := h.getChildRecord(childSwarmID); ok && rec.CodeSyncRepoDir != "" {
			return rec.CodeSyncRepoDir
		}
	}
	return strings.TrimSpace(h.opts.DefaultGitDir)
}

func (h *InboundDaemonHandler) applyCodeSyncSpec(ctx context.Context, peerNumber, repoDir, swarmID, taskName string, gen int, cs *CodeSyncSpec) error {
	if cs == nil || cs.Mode == "" || cs.Mode == CodeSyncModeNone {
		return nil
	}
	var bundleBytes []byte
	if cs.TransferID != "" && h.fed != nil {
		kind, _, data, ok := h.fed.TakeCompletedTransfer(peerNumber, cs.TransferID)
		if !ok {
			return fmt.Errorf("missing completed git_bundle transfer %q from peer %.16s", cs.TransferID, peerNumber)
		}
		if kind != "" && kind != ChunkKindGitBundle {
			return fmt.Errorf("transfer %q has kind %q, want %q", cs.TransferID, kind, ChunkKindGitBundle)
		}
		bundleBytes = data
	}
	var packetMesh PacketMeshFetcher
	if h.fed != nil {
		packetMesh = h.fed.PacketMeshFetcher()
	}
	return ApplyCodeSync(ctx, ApplyCodeSyncRequest{
		RepoDir:        repoDir,
		SwarmID:        swarmID,
		TaskName:       taskName,
		Generation:     gen,
		Spec:           *cs,
		BundleBytes:    bundleBytes,
		MaxBundleBytes: h.maxTransferBytes,
		LocalGitRemote: h.gitRemote,
		PacketMesh:     packetMesh,
	})
}

func isHealthyDecisionsRunner(r *decisions.ShadowRunner) bool {
	if r == nil {
		return false
	}
	if strings.TrimSpace(r.TransportName()) == "" {
		return false
	}
	return r.Stats().QueueCap > 0
}

func parseChildDispatchPayload(raw json.RawMessage) (RemoteChildDispatchPayload, swarm.DelegationGrant, error) {
	var env RemoteChildDispatchPayload
	if err := json.Unmarshal(raw, &env); err == nil && env.Grant != nil {
		return env, *env.Grant, nil
	}
	var grant swarm.DelegationGrant
	if err := json.Unmarshal(raw, &grant); err != nil {
		return RemoteChildDispatchPayload{}, swarm.DelegationGrant{}, fmt.Errorf("comlinkbridge: invalid delegation_grant_raw: %w", err)
	}
	return env, grant, nil
}

func parseBlackboardSeedRaw(raw json.RawMessage) ([]swarm.BlackboardEntry, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil, nil
	}
	var entries []swarm.BlackboardEntry
	if err := json.Unmarshal(raw, &entries); err != nil {
		var wrap struct {
			Entries []swarm.BlackboardEntry `json:"entries"`
		}
		if err2 := json.Unmarshal(raw, &wrap); err2 != nil {
			return nil, fmt.Errorf("comlinkbridge: invalid blackboard_seed_raw: %w", err)
		}
		entries = wrap.Entries
	}
	for i := range entries {
		kind := strings.ToLower(strings.TrimSpace(entries[i].Kind))
		if err := swarm.ValidateBlackboardKind(kind); err != nil {
			return nil, fmt.Errorf("comlinkbridge: invalid blackboard seed entry[%d]: %w", i, err)
		}
		entries[i].Kind = kind
		status := strings.ToLower(strings.TrimSpace(entries[i].Status))
		if status == "" {
			status = swarm.BlackboardStatusOpen
		}
		if err := swarm.ValidateBlackboardStatus(status); err != nil {
			return nil, fmt.Errorf("comlinkbridge: invalid blackboard seed entry[%d]: %w", i, err)
		}
		entries[i].Status = status
	}
	return entries, nil
}

func nonEmptyString(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return strings.TrimSpace(a)
	}
	return strings.TrimSpace(b)
}
