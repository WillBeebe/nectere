package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime/metrics"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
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

	// PeerPolicies optionally supplies the parsed per-peer inbound policy set
	// (defaults to loading NECTERE_COMLINK_PEER_POLICIES when nil).
	PeerPolicies *PeerPolicySet
	// AllowCrossOwnerDispatch explicitly overrides NECTERE_ALLOW_CROSS_OWNER_DISPATCH=1
	// when non-nil; when nil, NECTERE_ALLOW_CROSS_OWNER_DISPATCH=1 is checked dynamically.
	AllowCrossOwnerDispatch *bool
	// ColdBootstrapRepos explicitly overrides NECTERE_COMLINK_COLD_BOOTSTRAP_REPOS=1
	// when non-nil; when nil, NECTERE_COMLINK_COLD_BOOTSTRAP_REPOS is checked dynamically.
	ColdBootstrapRepos *bool
	// RepoCacheDir optionally overrides NECTERE_COMLINK_REPO_CACHE_DIR for managed
	// first-dispatch repository bootstrap caches.
	RepoCacheDir string
	// RepoCacheMaxBytes optionally overrides NECTERE_COMLINK_REPO_CACHE_MAX_BYTES
	// (defaults to DefaultRepoCacheMaxBytes = 10 GiB; < 0 disables eviction quota).
	RepoCacheMaxBytes int64

	// RoleHint optionally overrides NECTERE_HOST_ROLE_HINT for this daemon
	// (e.g. "verifier_farm"). When effective RoleHint is "verifier_farm" and
	// execSem capacity >= 2, dedicated verifier slots are reserved so worker
	// traffic cannot starve verifier execution.
	RoleHint string
	// VerifierReservedSlots optionally overrides the number of execSem slots
	// reserved exclusively for inbound verifiers (clamped to [0, maxActive-1]
	// when maxActive >= 2). When 0 and effective RoleHint == "verifier_farm",
	// defaults to max(1, maxActive/2).
	VerifierReservedSlots int

	// PactumBoundary optionally supplies a custom Pactum cross-host boundary
	// negotiator/verifier; when nil and fed != nil, defaults to fed.PactumBoundary().
	PactumBoundary PactumBoundary
	// LocalPactumPolicy optionally pins this host's Pactum policy for child swarm
	// attenuation and inbound verification.
	LocalPactumPolicy *pactum.Policy
	// SpeculumExecHandler optionally serves verified inbound OpSpeculumExecReq frames.
	SpeculumExecHandler SpeculumExecHandler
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
	Grant              *swarm.DelegationGrant     `json:"grant,omitempty"`
	GrantChain         []swarm.DelegationGrant    `json:"grant_chain,omitempty"`
	RootAuthorityPub   *nex.Public                `json:"root_authority_pub,omitempty"`
	ProtectedScope     *modelguide.ProtectedScope `json:"protected_scope,omitempty"`
	PolicySHA          string                     `json:"policy_sha256,omitempty"`
	Title              string                     `json:"title,omitempty"`
	GoalPurpose        string                     `json:"goal_purpose,omitempty"`
	Constraints        string                     `json:"constraints,omitempty"`
	PermissionPolicy   string                     `json:"permission_policy,omitempty"`
	AutoDispatch       *bool                      `json:"auto_dispatch,omitempty"`
	WorkspaceURIs      []string                   `json:"workspace_uris,omitempty"`
	CoordinatorConvID  string                     `json:"coordinator_conversation_id,omitempty"`
	AncestorWitnessIDs []string                   `json:"ancestor_witness_ids,omitempty"`
	RepoDir            string                     `json:"repo_dir,omitempty"`
	PactumAgreement    *pactum.Agreement          `json:"pactum_agreement,omitempty"`

	// Pointer-free scalar tail.
	AutoSettle bool `json:"auto_settle,omitempty"`
}

// InboundDaemonHandler wires concrete *swarm.Manager nested child swarms,
// DelegationGrant + GrantChain verification, anti-replay nonces, typed
// blackboard seed/promote, RemoteChildProofArchive streaming, hybrid code sync,
// and HostCapacity.TokenUsage budget forwarding onto a FederationBridge.
type InboundDaemonHandler struct {
	swarms                *swarm.Manager
	fed                   *FederationBridge
	opts                  InboundDaemonOptions
	maxTransferBytes      int64
	gitRemote             string
	clock                 func() time.Time
	taskTimeout           time.Duration
	waitPollInterval      time.Duration
	taskProgressInterval  time.Duration
	execSem               chan struct{}
	workerExecSem         chan struct{}
	verifierReservedSlots int
	hostMetrics           *HostMetricsCollector
	authProbeFunc         AuthProbeFunc
	authProbeTimeout      time.Duration
	peerPolicies          *PeerPolicySet
	pactumBoundary        PactumBoundary
	localPactumPolicy     *pactum.Policy
	allowCrossOwner       *bool
	coldBootstrapRepos    *bool
	repoCacheDir          string
	repoCacheMaxBytes     int64
	peerSlotMu            sync.Mutex
	peerActive            map[string]int
	crossOwnerActive      int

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
	bootstrapLocksMu  sync.Mutex
	bootstrapLocks    map[string]chan struct{}
	bootstrapActive   map[string]int
	bootstrapStats    coldBootstrapStats
	repoDirCache      map[string]string
	repoDirVerifiedAt map[string]time.Time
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
	effectiveRoleHint := strings.TrimSpace(opts.RoleHint)
	if effectiveRoleHint == "" {
		effectiveRoleHint = strings.TrimSpace(os.Getenv(EnvHostRoleHint))
	}
	verifierReserved := resolveVerifierReservedSlots(effectiveRoleHint, opts.VerifierReservedSlots, maxActive)
	var workerExecSem chan struct{}
	if verifierReserved > 0 {
		workerExecSem = make(chan struct{}, maxActive-verifierReserved)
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
	var peerPolicies *PeerPolicySet
	if opts.PeerPolicies != nil {
		if ppErr := opts.PeerPolicies.Validate(); ppErr != nil {
			execCancel()
			return nil, ppErr
		}
		peerPolicies = opts.PeerPolicies.Clone()
	} else {
		var ppErr error
		peerPolicies, ppErr = LoadPeerPoliciesFromEnv()
		if ppErr != nil {
			execCancel()
			return nil, ppErr
		}
	}
	var allowCrossOwner *bool
	if opts.AllowCrossOwnerDispatch != nil {
		v := *opts.AllowCrossOwnerDispatch
		allowCrossOwner = &v
	}
	var coldBootstrapRepos *bool
	if opts.ColdBootstrapRepos != nil {
		v := *opts.ColdBootstrapRepos
		coldBootstrapRepos = &v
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
		workerExecSem:            workerExecSem,
		verifierReservedSlots:    verifierReserved,
		hostMetrics:              metrics,
		authProbeFunc:            opts.AuthProbeFunc,
		authProbeTimeout:         authProbeTimeout,
		peerPolicies:             peerPolicies,
		pactumBoundary:           opts.PactumBoundary,
		localPactumPolicy:        clonePactumPolicy(opts.LocalPactumPolicy),
		allowCrossOwner:          allowCrossOwner,
		coldBootstrapRepos:       coldBootstrapRepos,
		repoCacheDir:             strings.TrimSpace(opts.RepoCacheDir),
		repoCacheMaxBytes:        opts.RepoCacheMaxBytes,
		peerActive:               make(map[string]int),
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

func resolveVerifierReservedSlots(roleHint string, explicitReserved, maxActive int) int {
	if maxActive < 2 {
		return 0
	}
	reserved := explicitReserved
	if reserved <= 0 && strings.EqualFold(strings.TrimSpace(roleHint), "verifier_farm") {
		reserved = maxActive / 2
		if reserved < 1 {
			reserved = 1
		}
	}
	if reserved <= 0 {
		return 0
	}
	if reserved >= maxActive {
		reserved = maxActive - 1
	}
	return reserved
}

// VerifierReservedSlots reports the number of execSem slots reserved exclusively
// for inbound verifier reviews so worker traffic cannot starve verification.
func (h *InboundDaemonHandler) VerifierReservedSlots() int {
	if h == nil {
		return 0
	}
	return h.verifierReservedSlots
}

// acquireExecSlot acquires an inbound execution slot on h.execSem.
// When verifier slots are reserved (workerExecSem != nil), worker tasks
// (!isVerifier) acquire workerExecSem before execSem so workers can occupy at
// most (cap(execSem) - verifierReservedSlots) slots, guaranteeing dedicated
// unstarvable capacity for verifiers while letting verifiers burst up to cap(execSem).
func (h *InboundDaemonHandler) acquireExecSlot(ctx context.Context, isVerifier bool) (func(), bool) {
	if h == nil || h.execSem == nil {
		return func() {}, true
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, false
	}
	acquireWorkerSem := !isVerifier && h.workerExecSem != nil
	if acquireWorkerSem {
		if ctx == nil {
			h.workerExecSem <- struct{}{}
		} else {
			select {
			case h.workerExecSem <- struct{}{}:
			case <-ctx.Done():
				return nil, false
			}
		}
		if ctx != nil && ctx.Err() != nil {
			<-h.workerExecSem
			return nil, false
		}
	}
	if ctx == nil {
		h.execSem <- struct{}{}
	} else {
		select {
		case h.execSem <- struct{}{}:
		case <-ctx.Done():
			if acquireWorkerSem {
				<-h.workerExecSem
			}
			return nil, false
		}
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			<-h.execSem
			if acquireWorkerSem {
				<-h.workerExecSem
			}
		})
	}, true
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
	h.fed.SetPeerCapacityFn(h.CapacityForPeer)
	h.fed.SetRemoteControlSwarmAPI(&daemonRemoteControlAPI{h: h})
	h.fed.SetRemoteControlWakeHandler(h.HandleMemberWake)
	if h.hasExplicitSwarmRPCHandler() {
		h.fed.SetRemoteControlRPCHandler(h.HandleSwarmRPC)
	}
	if h.hasExplicitOperatorReadHandler() {
		h.fed.SetOperatorReadHandler(h.HandleOperatorRead)
	}
	if h.opts.SpeculumExecHandler != nil {
		h.fed.SetSpeculumExecHandler(h.opts.SpeculumExecHandler)
	}
	if h.localPactumPolicy != nil && h.fed.LocalPactumPolicy() == nil {
		h.fed.SetLocalPactumPolicy(h.localPactumPolicy)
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
		OnTaskDispatch:             h.HandleTaskDispatch,
		OnReviewRequest:            h.HandleReviewRequest,
		OnTaskCancel:               h.HandleTaskCancel,
		OnTaskProgress:             h.HandleTaskProgress,
		OnMidTaskTaper:             h.HandleMidTaskTaper,
		OnWorkReportCodeSync:       h.HandleWorkReportCodeSync,
		OnChildSwarmDispatch:       h.HandleChildSwarmDispatch,
		OnChildSwarmPrune:          h.HandleChildSwarmPrune,
		OnChildRollupReturn:        h.HandleChildRollupReturn,
		OnBlackboardPromote:        h.HandleBlackboardPromote,
		OnAccordVoteRequest:        h.HandleAccordVoteRequest,
		OnAccordVoteSubmit:         h.HandleAccordVoteSubmit,
		OnBoardDelta:               h.HandleBoardDelta,
		OnHostCapacity:             h.HandleHostCapacity,
		OnRemoteTokenUsage:         h.HandleRemoteTokenUsage,
		OnRemoteTokenUsageDetail:   h.HandleRemoteTokenUsageDetail,
		OnRepoSyncProbe:            h.HandleRepoSyncProbe,
		OnRepoSyncProbeWithURIs:    h.HandleRepoSyncProbeWithURIs,
		OnRepoSyncBootstrapAllowed: h.HandleRepoSyncBootstrapAllowed,
		OnTransferComplete:         h.opts.OnRemoteArtifactReceived,
		OnWorkspaceAnnounce:        h.HandleWorkspaceAnnounce,
		OnWorkspaceLeaseDelta:      h.HandleWorkspaceLeaseDelta,
		OnWorkspaceMessage:         h.HandleWorkspaceMessage,
		OnWorkspaceBlackboard:      h.HandleWorkspaceBlackboard,
		OnWorkspacePeerOnline:      h.HandleWorkspacePeerOnline,
		OnWorkspacePeerOffline:     h.HandleWorkspacePeerOffline,
		OnPeerProfile:              h.HandlePeerProfile,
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
