package comlinkbridge

import (
	"container/list"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v2/nex"
)

const (
	ComlinkProtoV1 = 1
	ComlinkProtoV2 = 2

	EnvAllowedParents           = "NECTERE_COMLINK_ALLOWED_PARENTS"
	FederationStateFilename     = "comlink_federation.json"
	DefaultHelloTimeout         = 2 * time.Second
	DefaultHeartbeatInterval    = 15 * time.Second
	DefaultRemoteLeaseTimeout   = 5 * time.Minute
	DefaultMsgIDCacheMax        = 65536
	DefaultMsgIDCacheTTL        = 15 * time.Minute
	DefaultRedialBaseDelay      = 1 * time.Second
	DefaultRedialMaxDelay       = 30 * time.Second
	MaxQueuedOutboundPerCircuit = 512
	MaxQueuedChunksPerCircuit   = 1024

	helloSignDomain = "nectere/comlink-hello/v2"

	// Expanded v2 wire protocol verbs (Plan Track 3.6).
	OpHostHello          = "host_hello"
	OpHostHeartbeat      = "host_heartbeat"
	OpHostCapacity       = "host_capacity"
	OpRepoSyncProbe      = "repo_sync_probe"
	OpRepoSyncHeads      = "repo_sync_heads"
	OpTaskDispatch       = "task_dispatch"
	OpReviewRequest      = "review_request"
	OpWorkReport         = "work_report"
	OpWitnessReview      = "witness_review"
	OpAccordVoteRequest  = "accord_vote_request"
	OpAccordVoteSubmit   = "accord_vote_submit"
	OpBoardDelta         = "board_delta"
	OpBlackboardPromote  = "blackboard_promote"
	OpChildSwarmDispatch = "child_swarm_dispatch"
	OpChildSwarmPrune    = "child_swarm_prune"
	OpChildRollupReturn  = "child_rollup_return"
	OpArtifactChunk      = "artifact_chunk"
	OpArtifactAck        = "artifact_ack"
	OpBackpressure       = "backpressure"
)

var (
	// ErrV1MultiplexUnsupported is returned when attempting to multiplex >1 virtual
	// member stream onto a peer circuit pinned to legacy protocol v1.
	ErrV1MultiplexUnsupported = errors.New("comlinkbridge: cannot multiplex >1 member onto protocol v1 circuit")
	// ErrRemoteParentUnsupported is returned when a v2-only parent/blackboard/child-swarm
	// operation targets a peer pinned to protocol v1.
	ErrRemoteParentUnsupported = errors.New("comlinkbridge: remote parent operation unsupported on protocol v1 peer")
	// ErrPeerNotAllowed is returned when an inbound peer is absent from NECTERE_COMLINK_ALLOWED_PARENTS.
	ErrPeerNotAllowed = errors.New("comlinkbridge: peer not in NECTERE_COMLINK_ALLOWED_PARENTS allowlist")
	// ErrPeerKeyPinMismatch is returned when a peer's Ed25519 daemon key fails its allowlist pin.
	ErrPeerKeyPinMismatch = errors.New("comlinkbridge: peer Ed25519 key does not match allowlist pin")
	// ErrUnauthorizedStream is returned when an inbound message targets an unauthorized (swarm, member) stream.
	ErrUnauthorizedStream = errors.New("comlinkbridge: inbound message targets unauthorized stream")
	// ErrOutboundQueueFull is returned when a reconnecting/handshaking circuit's bounded outbound queue is full.
	ErrOutboundQueueFull = errors.New("comlinkbridge: outbound circuit queue full")

	fedPersistTmpSeq atomic.Uint64
)

// SwarmFederationAPI is the narrow subset of *swarm.Manager used by FederationBridge.
type SwarmFederationAPI interface {
	SubmitRemoteWorkReport(swarmID, memberName, taskName, content, summary, slot string, outcome nex.WorkOutcome, att *nex.ExecutionAttestation) (*swarm.TaskRecord, error)
	SubmitRemoteWitnessReview(swarmID, memberName, taskName string, dissent bool, assessment string, att *nex.ExecutionAttestation) (*swarm.TaskRecord, error)
}

// HostCapacity advertises a remote Nectere host daemon's live worker slots,
// per-family quota health, live token deltas, and git_ref capability via host_hello
// and 15s host_heartbeat pings (intentionally excluding repo tips).
type HostCapacity struct {
	MaxLocalWorkers      int               `json:"max_local_workers"`
	ActiveWorkers        int               `json:"active_workers"`
	FreeSlots            int               `json:"free_slots"`
	FamilyQuotaPct       map[string]int    `json:"family_quota_pct,omitempty"`
	Models               []string          `json:"models,omitempty"`
	TokenUsage           map[string]uint64 `json:"token_usage,omitempty"`
	SupportsGitRefRemote bool              `json:"supports_git_ref_remote,omitempty"`
	RTTMs                int64             `json:"rtt_ms,omitempty"`
	UpdatedAt            time.Time         `json:"updated_at,omitempty"`
}

func cloneHostCapacity(c HostCapacity) HostCapacity {
	out := c
	if len(c.FamilyQuotaPct) > 0 {
		out.FamilyQuotaPct = make(map[string]int, len(c.FamilyQuotaPct))
		for k, v := range c.FamilyQuotaPct {
			out.FamilyQuotaPct[k] = v
		}
	}
	if len(c.Models) > 0 {
		out.Models = append([]string(nil), c.Models...)
	}
	if len(c.TokenUsage) > 0 {
		out.TokenUsage = make(map[string]uint64, len(c.TokenUsage))
		for k, v := range c.TokenUsage {
			out.TokenUsage[k] = v
		}
	}
	return out
}

// CircuitState represents the lifecycle state of a multiplexed hostCircuit.
type CircuitState string

const (
	CircuitDialing      CircuitState = "dialing"
	CircuitHandshaking  CircuitState = "handshaking"
	CircuitOnline       CircuitState = "online"
	CircuitReconnecting CircuitState = "reconnecting"
	CircuitClosed       CircuitState = "closed"
)

type streamKey struct {
	SwarmID    string `json:"swarm_id"`
	MemberName string `json:"member_name"`
}

type virtualStream struct {
	SwarmID      string    `json:"swarm_id"`
	MemberName   string    `json:"member_name"`
	Role         string    `json:"role"`
	RegisteredAt time.Time `json:"registered_at"`
}

type queuedOutbound struct {
	MsgID         string         `json:"msg_id"`
	Op            string         `json:"op"`
	SwarmID       string         `json:"swarm_id,omitempty"`
	MemberName    string         `json:"member_name,omitempty"`
	TaskName      string         `json:"task_name,omitempty"`
	FrameJSON     string         `json:"frame_json"`
	EnqueuedAt    time.Time      `json:"enqueued_at"`
	Ephemeral     bool           `json:"-"` // chunk frames live in outboundTransfers; excluded from comlink_federation.json
	AgreementArgs map[string]any `json:"-"` // optional ProtocolV2 agreement_open args for queued task_dispatch
}

// RemoteDispatchRecord tracks an active remote task dispatch for persistence and lease reaping.
type RemoteDispatchRecord struct {
	SwarmID      string    `json:"swarm_id"`
	MemberName   string    `json:"member_name"`
	TaskName     string    `json:"task_name"`
	PeerNumber   string    `json:"peer_number"`
	DispatchedAt time.Time `json:"dispatched_at"`
}

type hostCircuit struct {
	peerNumber     string
	peerSpec       string
	callID         string
	state          CircuitState
	inbound        bool
	answered       bool
	protoVersion   int // 0 = handshaking, 1 = legacy v1 (max 1 stream), 2 = multiplexed v2
	peerPub        *nex.Public
	peerPubID      string
	helloCallID    string
	helloNonce     string
	peerNonce      string
	echoedPeer     bool
	helloVerified  bool
	helloSentAt    time.Time
	helloTimer     *time.Timer
	capacity       HostCapacity
	streams        map[streamKey]*virtualStream
	queuedOutbound []queuedOutbound
	protocols      map[string]string // comlink agreement_id -> taskName
	lastActivity   time.Time
	lastHeartbeat  time.Time
	redialCancel   context.CancelFunc
	redialing      bool
}

// remoteOpMessage is the v2 Comlink JSON frame envelope.
// DelegationGrantRaw, RollupRaw, BlackboardSeedRaw, and BlackboardEntryRaw remain
// json.RawMessage in Wave 1 so comlinkbridge compiles cleanly independent of Wave 2
// swarm structs; Wave 3 (t7b) binds concrete *swarm types via FederationHooks.
type remoteOpMessage struct {
	NectereOp    string                    `json:"nectere_op"`
	ProtoVersion int                       `json:"nectere_proto,omitempty"`
	MsgID        string                    `json:"msg_id,omitempty"`
	SwarmID      string                    `json:"swarm_id,omitempty"`
	MemberName   string                    `json:"member_name,omitempty"`
	TaskName     string                    `json:"task_name,omitempty"`
	TaskID       string                    `json:"task_id,omitempty"`
	Generation   uint64                    `json:"generation,omitempty"`
	Slot         string                    `json:"slot,omitempty"`
	Content      string                    `json:"content,omitempty"`
	Summary      string                    `json:"summary,omitempty"`
	Outcome      nex.WorkOutcome           `json:"outcome,omitempty"`
	Dissent      bool                      `json:"dissent,omitempty"`
	Assessment   string                    `json:"assessment,omitempty"`
	Attestation  *nex.ExecutionAttestation `json:"attestation,omitempty"`

	// Task & review dispatch fields
	Purpose            string   `json:"purpose,omitempty"`
	AcceptanceCriteria string   `json:"acceptance_criteria,omitempty"`
	Outputs            []string `json:"outputs,omitempty"`
	DissentPolicy      string   `json:"dissent_policy,omitempty"`
	Witnesses          []string `json:"witnesses,omitempty"`
	Assignee           string   `json:"assignee,omitempty"`
	ReportSummary      string   `json:"report_summary,omitempty"`
	ArtifactDigest     string   `json:"artifact_digest,omitempty"`
	ArtifactPreview    string   `json:"artifact_preview,omitempty"`
	ArtifactTransferID string   `json:"artifact_transfer_id,omitempty"`
	ArtifactSHA256     string   `json:"artifact_sha256,omitempty"`

	// Signed host_hello challenge & heartbeat/capacity fields
	DaemonPub        *nex.Public   `json:"daemon_pub,omitempty"`
	HelloNonce       string        `json:"hello_nonce,omitempty"`
	EchoNonce        string        `json:"echo_nonce,omitempty"`
	HelloSig         []byte        `json:"hello_sig,omitempty"`
	TargetNumber     string        `json:"target_number,omitempty"`
	Capacity         *HostCapacity `json:"capacity,omitempty"`
	SentAtUnixMs     int64         `json:"sent_at_unix_ms,omitempty"`
	EchoSentAtUnixMs int64         `json:"echo_sent_at_unix_ms,omitempty"`
	HeartbeatAck     bool          `json:"heartbeat_ack,omitempty"`

	// On-demand repo sync probe / heads
	RepoFingerprint string   `json:"repo_fingerprint,omitempty"`
	RepoTips        []string `json:"repo_tips,omitempty"`
	ProbeID         string   `json:"probe_id,omitempty"`

	// Remote Accords
	GateID    string          `json:"gate_id,omitempty"`
	OptionID  string          `json:"option_id,omitempty"`
	Rationale string          `json:"rationale,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`

	// Nested child swarms & cross-host blackboard (Wave 1 raw envelopes)
	ChildSwarmID           string          `json:"child_swarm_id,omitempty"`
	ParentTaskName         string          `json:"parent_task_name,omitempty"`
	Reason                 string          `json:"reason,omitempty"`
	DelegationGrantRaw     json.RawMessage `json:"delegation_grant_raw,omitempty"`
	RollupRaw              json.RawMessage `json:"rollup_raw,omitempty"`
	BlackboardSeedRaw      json.RawMessage `json:"blackboard_seed_raw,omitempty"`
	BlackboardEntryRaw     json.RawMessage `json:"blackboard_entry_raw,omitempty"`
	ProofArchiveTransferID string          `json:"proof_archive_transfer_id,omitempty"`
	ProofArchiveSHA256     string          `json:"proof_archive_sha256,omitempty"`

	// Hybrid code sync, chunking & backpressure
	CodeSync   *CodeSyncSpec   `json:"code_sync,omitempty"`
	Chunk      *ChunkFrame     `json:"chunk,omitempty"`
	Ack        *ChunkAck       `json:"ack,omitempty"`
	QueueDepth int             `json:"queue_depth,omitempty"`
	Dropped    uint64          `json:"dropped,omitempty"`
	BoardDelta json.RawMessage `json:"board_delta,omitempty"`
}

type signedHelloPayload struct {
	SenderNumber string `json:"sender_number"`
	PeerNumber   string `json:"peer_number,omitempty"`
	Nonce        string `json:"nonce"`
	EchoNonce    string `json:"echo_nonce,omitempty"`
	ProtoVersion int    `json:"proto_version"`
}

// InboundMessageContext carries authenticated circuit & key-pinning context
// into Wave-3 InboundDaemonHandler callbacks.
type InboundMessageContext struct {
	PeerNumber   string
	PeerPub      *nex.Public
	PeerPubID    string
	CallID       string
	ProtoVersion int
	MsgID        string
}

// FederationHooks exposes clean raw-JSON callbacks on FederationBridge for
// Wave-3 InboundDaemonHandler wiring (t7b_comlink_daemon_wiring).
type FederationHooks struct {
	OnTaskDispatch       func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnReviewRequest      func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnChildSwarmDispatch func(ctx context.Context, meta InboundMessageContext, swarmID, parentTaskName, childSwarmID string, grantRaw, blackboardSeedRaw json.RawMessage, codeSync *CodeSyncSpec) error
	OnChildSwarmPrune    func(ctx context.Context, meta InboundMessageContext, swarmID, childSwarmID, reason string) error
	OnChildRollupReturn  func(ctx context.Context, meta InboundMessageContext, swarmID, parentTaskName, childSwarmID string, rollupRaw json.RawMessage, proofArchive []byte, codeSync *CodeSyncSpec) error
	OnBlackboardPromote  func(ctx context.Context, meta InboundMessageContext, swarmID string, entryRaw json.RawMessage) error
	OnAccordVoteRequest  func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, gateID string, payload json.RawMessage) error
	OnAccordVoteSubmit   func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, gateID, optionID, rationale string, payload json.RawMessage) error
	OnBoardDelta         func(ctx context.Context, meta InboundMessageContext, swarmID string, deltaRaw json.RawMessage) error
	OnHostCapacity       func(ctx context.Context, peerNumber string, cap HostCapacity)
	OnRepoSyncProbe      func(ctx context.Context, peerNumber, repoFingerprint string) ([]string, error)
	OnTransferComplete   func(ctx context.Context, peerNumber, transferID, kind, sha256Hex string, data []byte)
	OnBackpressure       func(ctx context.Context, peerNumber string, queueDepth int, dropped uint64)
	OnLeaseExpired       func(rec RemoteDispatchRecord)
}

// FederationOptions configures optional FederationBridge v2 behavior.
type FederationOptions struct {
	DataDir            string
	SelfNumber         string
	AllowedParentsRaw  string        // defaults to os.Getenv(NECTERE_COMLINK_ALLOWED_PARENTS)
	DaemonIdentity     *nex.Identity // auto-generated when nil
	HelloTimeout       time.Duration // default 2s
	HeartbeatInterval  time.Duration // default 15s
	RemoteLeaseTimeout time.Duration // default 5m
	MsgIDCacheMax      int           // default 65536
	MsgIDCacheTTL      time.Duration // default 15m
	RedialBaseDelay    time.Duration // default 1s
	RedialMaxDelay     time.Duration // default 30s
	MaxTransferBytes   int64         // default NECTERE_COMLINK_MAX_TRANSFER_MB (32 MiB)
	ChunkTempDir       string
	LocalCapacityFn    func() HostCapacity
	Hooks              FederationHooks
}

// ParseAllowedParents parses NECTERE_COMLINK_ALLOWED_PARENTS:
// comma-separated "<peerBase36>" or "<peerBase36>=<rootPubID>" entries.
// Empty input returns an empty map (fail-closed default).
func ParseAllowedParents(raw string) (map[string]string, error) {
	out := make(map[string]string)
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return out, nil
	}
	for _, part := range strings.Split(raw, ",") {
		entry := strings.TrimSpace(part)
		if entry == "" {
			continue
		}
		peerNum := entry
		pubPin := ""
		if idx := strings.IndexByte(entry, '='); idx >= 0 {
			peerNum = strings.TrimSpace(entry[:idx])
			pubPin = strings.ToLower(strings.TrimSpace(entry[idx+1:]))
			if !sha256HexRegex.MatchString(pubPin) {
				return nil, fmt.Errorf("invalid Ed25519 key pin %q for peer %q (want 64 lowercase hex)", pubPin, peerNum)
			}
		}
		if !numberBase36Regex.MatchString(peerNum) {
			return nil, fmt.Errorf("invalid Comlink peer number %q in %s (want 128-char base36)", peerNum, EnvAllowedParents)
		}
		out[peerNum] = pubPin
	}
	return out, nil
}

// msgIDCache is a bounded LRU + TTL deduplication cache for v2 MsgID replay safety.
type msgIDCache struct {
	mu         sync.Mutex
	maxEntries int
	ttl        time.Duration
	nowFunc    func() time.Time
	ll         *list.List
	items      map[string]*list.Element
}

type msgIDEntry struct {
	key    string
	seenAt time.Time
}

func newMsgIDCache(maxEntries int, ttl time.Duration) *msgIDCache {
	if maxEntries <= 0 {
		maxEntries = DefaultMsgIDCacheMax
	}
	if ttl <= 0 {
		ttl = DefaultMsgIDCacheTTL
	}
	return &msgIDCache{
		maxEntries: maxEntries,
		ttl:        ttl,
		nowFunc:    time.Now,
		ll:         list.New(),
		items:      make(map[string]*list.Element, min(maxEntries, 1024)),
	}
}

func (c *msgIDCache) SetNowFunc(fn func() time.Time) {
	c.mu.Lock()
	if fn == nil {
		c.nowFunc = time.Now
	} else {
		c.nowFunc = fn
	}
	c.mu.Unlock()
}

// CheckAndRecord returns true if key was already seen within TTL; otherwise records it
// (evicting expired entries and LRU tail if at maxEntries) and returns false.
func (c *msgIDCache) CheckAndRecord(key string) bool {
	if key == "" {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.nowFunc()

	// Evict expired entries from the oldest tail.
	for back := c.ll.Back(); back != nil; {
		prev := back.Prev()
		ent := back.Value.(*msgIDEntry)
		if now.Sub(ent.seenAt) > c.ttl {
			c.ll.Remove(back)
			delete(c.items, ent.key)
			back = prev
			continue
		}
		break
	}

	if elem, ok := c.items[key]; ok {
		ent := elem.Value.(*msgIDEntry)
		if now.Sub(ent.seenAt) <= c.ttl {
			c.ll.MoveToFront(elem)
			return true
		}
		c.ll.Remove(elem)
		delete(c.items, key)
	}

	for c.ll.Len() >= c.maxEntries {
		back := c.ll.Back()
		if back == nil {
			break
		}
		ent := back.Value.(*msgIDEntry)
		c.ll.Remove(back)
		delete(c.items, ent.key)
	}
	elem := c.ll.PushFront(&msgIDEntry{key: key, seenAt: now})
	c.items[key] = elem
	return false
}

func (c *msgIDCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}

type completedTransferEntry struct {
	kind       string
	sha256Hex  string
	data       []byte
	receivedAt time.Time
}

type pendingTransferOp struct {
	peerNumber string
	callID     string
	op         remoteOpMessage
	receivedAt time.Time
}

type persistedCircuit struct {
	PeerNumber     string           `json:"peer_number"`
	PeerSpec       string           `json:"peer_spec,omitempty"`
	ProtoVersion   int              `json:"proto_version,omitempty"`
	PeerPubID      string           `json:"peer_pub_id,omitempty"`
	Inbound        bool             `json:"inbound,omitempty"`
	State          CircuitState     `json:"state"`
	Streams        []virtualStream  `json:"streams,omitempty"`
	QueuedOutbound []queuedOutbound `json:"queued_outbound,omitempty"`
	UpdatedAt      time.Time        `json:"updated_at"`
}

type persistedFederationState struct {
	Version          int                    `json:"version"`
	DaemonPubID      string                 `json:"daemon_pub_id,omitempty"`
	UpdatedAt        time.Time              `json:"updated_at"`
	Circuits         []persistedCircuit     `json:"circuits,omitempty"`
	ActiveDispatches []RemoteDispatchRecord `json:"active_dispatches,omitempty"`
}

// FederationBridge implements swarm.FederationDispatcher (and swarm.FederationRawHookDispatcher)
// over host-multiplexed E2EE Comlink circuits (1 callID per remote Nectere host daemon
// supporting arbitrary concurrent (swarmID, memberName) virtual streams).
type FederationBridge struct {
	swarms SwarmFederationAPI

	daemonID  nex.Identity
	daemonPub nex.Public

	statePath          string
	helloTimeout       time.Duration
	heartbeatInterval  time.Duration
	remoteLeaseTimeout time.Duration
	redialBaseDelay    time.Duration
	redialMaxDelay     time.Duration
	maxTransferBytes   int64

	reassembler       *ChunkReassembler
	outboundTransfers *outboundTransferCache
	msgDedup          *msgIDCache

	mu                sync.Mutex
	client            *Client
	selfNumber        string
	allowedParents    map[string]string // peerBase36 -> optional 64-hex Ed25519 rootPubID pin
	localCapacityFn   func() HostCapacity
	hooks             FederationHooks
	circuits          map[string]*hostCircuit           // peerNumber -> hostCircuit
	callToPeer        map[string]string                 // callID -> peerNumber
	memberToPeer      map[string]string                 // memberKey(swarmID, memberName) -> peerNumber
	authorizedStreams map[string]map[streamKey]struct{} // peerNumber -> authorized (swarmID, memberName)
	activeDispatches  map[string]*RemoteDispatchRecord  // dispatchKey -> record
	completedXfers    map[string]*completedTransferEntry
	pendingXferOps    map[string][]pendingTransferOp
	repoProbes        map[string]chan []string // probeID -> tips channel
	stateSeq          uint64
	bgCancel          context.CancelFunc
	bgDone            chan struct{}
	redialWG          sync.WaitGroup
	closed            bool

	persistMu        sync.Mutex
	lastPersistedSeq uint64
}

// NewFederationBridge builds a federated Comlink worker/verifier dispatcher with default options.
func NewFederationBridge(client *Client, swarms SwarmFederationAPI) *FederationBridge {
	return NewFederationBridgeWithOptions(client, swarms, FederationOptions{
		AllowedParentsRaw: strings.TrimSpace(os.Getenv(EnvAllowedParents)),
	})
}

// NewFederationBridgeWithOptions builds a FederationBridge with explicit persistence,
// allowlist, timeout, and hook configuration.
func NewFederationBridgeWithOptions(client *Client, swarms SwarmFederationAPI, opts FederationOptions) *FederationBridge {
	var id nex.Identity
	var pub nex.Public
	if opts.DaemonIdentity != nil {
		id = *opts.DaemonIdentity
		pub, _ = id.Public()
	} else {
		var err error
		id, err = nex.NewIdentity()
		if err == nil {
			pub, _ = id.Public()
		}
	}

	helloTimeout := opts.HelloTimeout
	if helloTimeout <= 0 {
		helloTimeout = DefaultHelloTimeout
	}
	hbInterval := opts.HeartbeatInterval
	if hbInterval <= 0 {
		hbInterval = DefaultHeartbeatInterval
	}
	leaseTimeout := opts.RemoteLeaseTimeout
	if leaseTimeout <= 0 {
		leaseTimeout = DefaultRemoteLeaseTimeout
	}
	redialBase := opts.RedialBaseDelay
	if redialBase <= 0 {
		redialBase = DefaultRedialBaseDelay
	}
	redialMax := opts.RedialMaxDelay
	if redialMax <= 0 {
		redialMax = DefaultRedialMaxDelay
	}
	maxXfer := opts.MaxTransferBytes
	if maxXfer <= 0 {
		maxXfer = MaxTransferBytesFromEnv()
	}

	allowed, err := ParseAllowedParents(opts.AllowedParentsRaw)
	if err != nil {
		log.Printf("[comlinkbridge/federation] invalid %s (%v); failing closed with empty allowlist", EnvAllowedParents, err)
		allowed = make(map[string]string)
	}

	reassembler, err := NewChunkReassembler(opts.ChunkTempDir, maxXfer, DefaultTransferTTL)
	if err != nil {
		log.Printf("[comlinkbridge/federation] warning: chunk reassembler init failed: %v", err)
	}

	statePath := ""
	if strings.TrimSpace(opts.DataDir) != "" {
		statePath = filepath.Join(strings.TrimSpace(opts.DataDir), FederationStateFilename)
	}

	selfNum := strings.TrimSpace(opts.SelfNumber)
	if selfNum == "" && client != nil {
		selfNum = client.SelfNumber()
	}

	f := &FederationBridge{
		swarms:             swarms,
		daemonID:           id,
		daemonPub:          pub,
		statePath:          statePath,
		helloTimeout:       helloTimeout,
		heartbeatInterval:  hbInterval,
		remoteLeaseTimeout: leaseTimeout,
		redialBaseDelay:    redialBase,
		redialMaxDelay:     redialMax,
		maxTransferBytes:   maxXfer,
		reassembler:        reassembler,
		outboundTransfers:  newOutboundTransferCache(DefaultTransferTTL),
		msgDedup:           newMsgIDCache(opts.MsgIDCacheMax, opts.MsgIDCacheTTL),
		client:             client,
		selfNumber:         selfNum,
		allowedParents:     allowed,
		localCapacityFn:    opts.LocalCapacityFn,
		hooks:              opts.Hooks,
		circuits:           make(map[string]*hostCircuit),
		callToPeer:         make(map[string]string),
		memberToPeer:       make(map[string]string),
		authorizedStreams:  make(map[string]map[streamKey]struct{}),
		activeDispatches:   make(map[string]*RemoteDispatchRecord),
		completedXfers:     make(map[string]*completedTransferEntry),
		pendingXferOps:     make(map[string][]pendingTransferOp),
		repoProbes:         make(map[string]chan []string),
	}
	if statePath != "" {
		if err := f.LoadState(); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("[comlinkbridge/federation] warning: load persisted state %q: %v", statePath, err)
		}
	}
	return f
}

// DaemonPublic returns this daemon's Ed25519/X25519 Nexum public identity used in host_hello.
func (f *FederationBridge) DaemonPublic() nex.Public { return f.daemonPub }

// SetSelfNumber records the registered 128-char Comlink number of this local handset.
func (f *FederationBridge) SetSelfNumber(num string) {
	f.mu.Lock()
	f.selfNumber = strings.TrimSpace(num)
	f.mu.Unlock()
}

// SetAllowedParents updates the inbound parent allowlist from a comma-separated spec string.
func (f *FederationBridge) SetAllowedParents(raw string) error {
	parsed, err := ParseAllowedParents(raw)
	if err != nil {
		return err
	}
	f.mu.Lock()
	f.allowedParents = parsed
	f.mu.Unlock()
	return nil
}

// SetInboundHooks installs Wave-3 InboundDaemonHandler callbacks.
func (f *FederationBridge) SetInboundHooks(h FederationHooks) {
	f.mu.Lock()
	f.hooks = h
	f.mu.Unlock()
}

// SetLocalCapacityProvider configures the callback supplying live local HostCapacity.
func (f *FederationBridge) SetLocalCapacityProvider(fn func() HostCapacity) {
	f.mu.Lock()
	f.localCapacityFn = fn
	f.mu.Unlock()
}

// SetStateDir configures atomic circuit persistence at <dir>/comlink_federation.json and loads existing state.
func (f *FederationBridge) SetStateDir(dir string) error {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return nil
	}
	f.mu.Lock()
	f.statePath = filepath.Join(dir, FederationStateFilename)
	f.mu.Unlock()
	err := f.LoadState()
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// SwapClient atomically replaces the underlying handset Client after reconnect.
func (f *FederationBridge) SwapClient(client *Client) {
	f.mu.Lock()
	f.client = client
	f.mu.Unlock()
}

// StartBackground launches the periodic 15s host_heartbeat, remoteLeaseTimeout reaper,
// and chunk TTL sweeper goroutine.
func (f *FederationBridge) StartBackground(parent context.Context) {
	f.mu.Lock()
	if f.bgCancel != nil {
		f.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	f.bgCancel = cancel
	f.bgDone = done
	hbInterval := f.heartbeatInterval
	f.mu.Unlock()

	go func() {
		defer close(done)
		hbTicker := time.NewTicker(hbInterval)
		reapTicker := time.NewTicker(min(hbInterval, 30*time.Second))
		defer hbTicker.Stop()
		defer reapTicker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-hbTicker.C:
				f.SendHeartbeats(ctx)
			case <-reapTicker.C:
				f.ReapExpiredRemoteLeases(time.Now())
				if f.reassembler != nil {
					f.reassembler.EvictExpired()
				}
				f.evictStaleTransfers()
			}
		}
	}()
}

// Close stops background goroutines, redialers, timers, and cleans up temp reassembly files.
func (f *FederationBridge) Close() {
	if f == nil {
		return
	}
	f.mu.Lock()
	f.closed = true
	cancel := f.bgCancel
	done := f.bgDone
	f.bgCancel = nil
	f.bgDone = nil
	for _, c := range f.circuits {
		if c.helloTimer != nil {
			c.helloTimer.Stop()
			c.helloTimer = nil
		}
		if c.redialCancel != nil {
			c.redialCancel()
			c.redialCancel = nil
		}
		c.redialing = false
	}
	f.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	f.redialWG.Wait()
	if f.reassembler != nil {
		f.reassembler.Close()
	}
}

func memberKey(swarmID, memberName string) string {
	return swarmID + ":" + normalizeMember(memberName)
}

func normalizeMember(name string) string {
	return strings.ToLower(strings.TrimSpace(name))
}

func dispatchKey(swarmID, taskName, memberName string) string {
	return swarmID + ":" + taskName + ":" + normalizeMember(memberName)
}

func newMsgID() string {
	return "msg-" + generateRandomHex(12)
}

func (f *FederationBridge) localCapacityLocked() HostCapacity {
	var capInfo HostCapacity
	if f.localCapacityFn != nil {
		capInfo = cloneHostCapacity(f.localCapacityFn())
	} else {
		capInfo = HostCapacity{
			MaxLocalWorkers: 64,
			FreeSlots:       64,
		}
	}
	if !capInfo.SupportsGitRefRemote && strings.TrimSpace(os.Getenv(EnvComlinkGitRemote)) != "" {
		capInfo.SupportsGitRefRemote = true
	}
	capInfo.UpdatedAt = time.Now().UTC()
	return capInfo
}

// CircuitSnapshot describes the public observable state of one hostCircuit (for diagnostics & tests).
type CircuitSnapshot struct {
	PeerNumber    string
	CallID        string
	State         CircuitState
	ProtoVersion  int
	PeerPubID     string
	HelloVerified bool
	Inbound       bool
	StreamCount   int
	QueuedCount   int
	Capacity      HostCapacity
	ActiveStreams []string
}

// CircuitInfo returns a point-in-time snapshot of the circuit for peerNumber.
func (f *FederationBridge) CircuitInfo(peerNumber string) (CircuitSnapshot, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.circuits[peerNumber]
	if c == nil {
		return CircuitSnapshot{}, false
	}
	streams := make([]string, 0, len(c.streams))
	for k := range c.streams {
		streams = append(streams, k.SwarmID+":"+k.MemberName)
	}
	sort.Strings(streams)
	return CircuitSnapshot{
		PeerNumber:    c.peerNumber,
		CallID:        c.callID,
		State:         c.state,
		ProtoVersion:  c.protoVersion,
		PeerPubID:     c.peerPubID,
		HelloVerified: c.helloVerified,
		Inbound:       c.inbound,
		StreamCount:   len(c.streams),
		QueuedCount:   len(c.queuedOutbound),
		Capacity:      cloneHostCapacity(c.capacity),
		ActiveStreams: streams,
	}, true
}

// PickHostForTask selects the online circuit with highest FreeSlots and healthy
// FamilyQuotaPct for modelFamily (ties broken by highest quota, lowest RTTMs, peerNumber).
func (f *FederationBridge) PickHostForTask(modelFamily string) (string, HostCapacity, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	fam := strings.ToLower(strings.TrimSpace(modelFamily))
	var bestPeer string
	var bestCap HostCapacity
	bestScoreQuota := -1

	for peerNum, c := range f.circuits {
		if c.state != CircuitOnline || c.capacity.FreeSlots <= 0 {
			continue
		}
		// Enforce allowlist for inbound circuits or whenever allowlist pins exist.
		if c.inbound {
			if _, allowed := f.allowedParents[peerNum]; !allowed {
				continue
			}
		}
		quota := 100
		if fam != "" && len(c.capacity.FamilyQuotaPct) > 0 {
			if pct, known := c.capacity.FamilyQuotaPct[fam]; known {
				if pct < 15 {
					// Unhealthy/exhausted family quota (matches Track 3.4 <15% threshold).
					continue
				}
				quota = pct
			}
		}
		if bestPeer == "" ||
			c.capacity.FreeSlots > bestCap.FreeSlots ||
			(c.capacity.FreeSlots == bestCap.FreeSlots && quota > bestScoreQuota) ||
			(c.capacity.FreeSlots == bestCap.FreeSlots && quota == bestScoreQuota && c.capacity.RTTMs < bestCap.RTTMs) ||
			(c.capacity.FreeSlots == bestCap.FreeSlots && quota == bestScoreQuota && c.capacity.RTTMs == bestCap.RTTMs && peerNum < bestPeer) {
			bestPeer = peerNum
			bestCap = cloneHostCapacity(c.capacity)
			bestScoreQuota = quota
		}
	}
	if bestPeer == "" {
		return "", HostCapacity{}, false
	}
	return bestPeer, bestCap, true
}

// RegisterRemoteMember resolves the peer number and attaches a virtual (swarmID, memberName)
// stream onto the multiplexed hostCircuit for that peer (reusing a single E2EE callID across
// arbitrary concurrent workers/verifiers on v2 peers, while refusing >1 stream on v1 peers).
func (f *FederationBridge) RegisterRemoteMember(ctx context.Context, swarmID string, mem *swarm.MemberRecord) (string, error) {
	if f == nil {
		return "", errors.New("comlink federation bridge unavailable")
	}
	f.mu.Lock()
	client := f.client
	f.mu.Unlock()
	if client == nil {
		return "", errors.New("comlink federation bridge unavailable")
	}
	if mem == nil || strings.TrimSpace(mem.ComlinkPeer) == "" {
		return "", errors.New("comlink_peer is required")
	}
	peerNum, err := client.ResolvePeerNumber(ctx, mem.ComlinkPeer)
	if err != nil {
		return "", err
	}

	normMem := normalizeMember(mem.Name)
	sk := streamKey{SwarmID: swarmID, MemberName: normMem}
	mk := memberKey(swarmID, mem.Name)

	// Fast-path: reuse existing live hostCircuit for peerNum!
	f.mu.Lock()
	if existing := f.circuits[peerNum]; existing != nil && existing.state != CircuitClosed {
		_, alreadyStream := existing.streams[sk]
		if existing.protoVersion == ComlinkProtoV1 && !alreadyStream && len(existing.streams) >= 1 {
			f.mu.Unlock()
			return "", fmt.Errorf("%w: peer %.16s already hosts %d v1 stream", ErrV1MultiplexUnsupported, peerNum, len(existing.streams))
		}
		existing.streams[sk] = &virtualStream{
			SwarmID:      swarmID,
			MemberName:   normMem,
			Role:         mem.Role,
			RegisteredAt: time.Now().UTC(),
		}
		if f.authorizedStreams[peerNum] == nil {
			f.authorizedStreams[peerNum] = make(map[streamKey]struct{})
		}
		f.authorizedStreams[peerNum][sk] = struct{}{}
		f.memberToPeer[mk] = peerNum
		callID := existing.callID
		snap, seq := f.buildPersistSnapshotLocked()
		f.mu.Unlock()
		f.persistSnapshot(snap, seq)
		return callID, nil
	}
	f.mu.Unlock()

	// No existing circuit for peerNum: verify presence and dial a single host circuit.
	online, err := client.Whois(ctx, peerNum)
	if err != nil {
		return "", fmt.Errorf("whois %q: %w", mem.ComlinkPeer, err)
	}
	if !online {
		return "", fmt.Errorf("remote comlink peer %q is offline", mem.ComlinkPeer)
	}
	callID, err := client.Dial(ctx, peerNum)
	if err != nil {
		return "", fmt.Errorf("dial remote comlink peer %q: %w", mem.ComlinkPeer, err)
	}

	now := time.Now().UTC()
	f.mu.Lock()
	// Handle concurrent RegisterRemoteMember racing to dial the same peer.
	if existing := f.circuits[peerNum]; existing != nil && existing.state != CircuitClosed {
		_, alreadyStream := existing.streams[sk]
		if existing.protoVersion == ComlinkProtoV1 && !alreadyStream && len(existing.streams) >= 1 {
			f.mu.Unlock()
			_ = client.Hangup(ctx, callID)
			return "", fmt.Errorf("%w: peer %.16s already hosts %d v1 stream", ErrV1MultiplexUnsupported, peerNum, len(existing.streams))
		}
		existing.streams[sk] = &virtualStream{SwarmID: swarmID, MemberName: normMem, Role: mem.Role, RegisteredAt: now}
		if f.authorizedStreams[peerNum] == nil {
			f.authorizedStreams[peerNum] = make(map[streamKey]struct{})
		}
		f.authorizedStreams[peerNum][sk] = struct{}{}
		f.memberToPeer[mk] = peerNum
		existingCall := existing.callID
		snap, seq := f.buildPersistSnapshotLocked()
		f.mu.Unlock()
		f.persistSnapshot(snap, seq)
		_ = client.Hangup(ctx, callID)
		return existingCall, nil
	}

	c := &hostCircuit{
		peerNumber:   peerNum,
		peerSpec:     strings.TrimSpace(mem.ComlinkPeer),
		callID:       callID,
		state:        CircuitDialing,
		streams:      map[streamKey]*virtualStream{sk: {SwarmID: swarmID, MemberName: normMem, Role: mem.Role, RegisteredAt: now}},
		protocols:    make(map[string]string),
		lastActivity: now,
	}
	f.circuits[peerNum] = c
	f.callToPeer[callID] = peerNum
	f.memberToPeer[mk] = peerNum
	if f.authorizedStreams[peerNum] == nil {
		f.authorizedStreams[peerNum] = make(map[streamKey]struct{})
	}
	f.authorizedStreams[peerNum][sk] = struct{}{}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	f.persistSnapshot(snap, seq)
	return callID, nil
}

// DispatchRemoteTask opens a ProtocolVersionV2 agreement over the peer's hostCircuit
// and delivers task instructions via fail-closed SayFrame (chunking if >56000 B).
func (f *FederationBridge) DispatchRemoteTask(ctx context.Context, swarmID string, mem *swarm.MemberRecord, task *swarm.TaskRecord, witnessNames []string) error {
	if f == nil || mem == nil || task == nil {
		return nil
	}
	f.mu.Lock()
	client := f.client
	peerNum := f.memberToPeer[memberKey(swarmID, mem.Name)]
	c := f.circuits[peerNum]
	if client == nil || c == nil {
		f.mu.Unlock()
		return fmt.Errorf("no comlink circuit for remote worker @%s", mem.Name)
	}
	callID := c.callID
	canSendNow := c.answered && c.state == CircuitOnline && c.protoVersion != 0 && (c.protoVersion == ComlinkProtoV2 || len(c.streams) <= 1)
	protoVer := c.protoVersion
	if protoVer == 0 {
		protoVer = ComlinkProtoV2
	}
	normMem := normalizeMember(mem.Name)
	dKey := dispatchKey(swarmID, task.Name, mem.Name)
	f.activeDispatches[dKey] = &RemoteDispatchRecord{
		SwarmID:      swarmID,
		MemberName:   normMem,
		TaskName:     task.Name,
		PeerNumber:   peerNum,
		DispatchedAt: time.Now().UTC(),
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	f.persistSnapshot(snap, seq)

	op := remoteOpMessage{
		NectereOp:          OpTaskDispatch,
		ProtoVersion:       protoVer,
		MsgID:              newMsgID(),
		SwarmID:            swarmID,
		MemberName:         normMem,
		TaskName:           task.Name,
		TaskID:             task.TaskID,
		Generation:         task.Generation,
		Purpose:            task.Purpose,
		AcceptanceCriteria: task.AcceptanceCriteria,
		Outputs:            append([]string(nil), task.Outputs...),
		DissentPolicy:      task.DissentPolicy,
		Witnesses:          append([]string(nil), witnessNames...),
	}
	payload, err := json.Marshal(op)
	if err != nil {
		return err
	}

	dissentPolicy := task.DissentPolicy
	if dissentPolicy == "" {
		dissentPolicy = "block"
	}
	if len(witnessNames) > 1 && dissentPolicy == "block" {
		dissentPolicy = "block_fast"
	}
	agreeArgs := map[string]any{
		"call":    callID,
		"purpose": task.Purpose,
		"outcome": task.AcceptanceCriteria,
		"scope":   task.Scope,
		"nonce":   fmt.Sprintf("nectere-%s-%s-g%d", swarmID, task.Name, task.Generation),
		"terms": map[string]any{
			"version":           nex.ProtocolVersionV2,
			"task_id":           task.TaskID,
			"generation":        task.Generation,
			"dissent_policy":    dissentPolicy,
			"success_artifacts": task.Outputs,
			"failure_artifacts": task.FailureOutputs,
		},
	}

	if !canSendNow {
		return f.enqueueOutboundItem(peerNum, queuedOutbound{
			MsgID:         op.MsgID,
			Op:            op.NectereOp,
			SwarmID:       swarmID,
			MemberName:    normMem,
			TaskName:      task.Name,
			FrameJSON:     string(payload),
			AgreementArgs: agreeArgs,
		})
	}

	f.openProtocolAgreement(ctx, client, peerNum, callID, task.Name, agreeArgs)
	return f.sendFrameOrQueue(ctx, peerNum, callID, op, payload)
}

func (f *FederationBridge) openProtocolAgreement(ctx context.Context, client *Client, peerNum, callID, taskName string, agreeArgs map[string]any) {
	if client == nil || callID == "" || len(agreeArgs) == 0 {
		return
	}
	argsCopy := make(map[string]any, len(agreeArgs))
	for k, v := range agreeArgs {
		argsCopy[k] = v
	}
	argsCopy["call"] = callID
	raw, err := client.AgreementOpen(ctx, argsCopy)
	if err == nil {
		var openResp struct {
			Agreement struct {
				AgreementID string `json:"agreement_id"`
			} `json:"agreement"`
		}
		if json.Unmarshal(raw, &openResp) == nil && openResp.Agreement.AgreementID != "" {
			f.mu.Lock()
			if cur := f.circuits[peerNum]; cur != nil {
				cur.protocols[openResp.Agreement.AgreementID] = taskName
			}
			f.mu.Unlock()
		}
	}
}

// DispatchRemoteReview delivers a reported task digest and full artifact bytes to a
// remote transport="comlink" verifier via SayFrame (zero 32,000 B truncation; automatically
// switches to 40 KiB SHA-256 chunked transfer whenever the marshaled JSON frame exceeds 56,000 B).
func (f *FederationBridge) DispatchRemoteReview(ctx context.Context, swarmID string, mem *swarm.MemberRecord, task *swarm.TaskRecord, artifactDigest string, artifactBytes []byte) error {
	if f == nil || mem == nil || task == nil {
		return nil
	}
	f.mu.Lock()
	client := f.client
	peerNum := f.memberToPeer[memberKey(swarmID, mem.Name)]
	c := f.circuits[peerNum]
	if client == nil || c == nil {
		f.mu.Unlock()
		return fmt.Errorf("no comlink circuit for remote verifier @%s", mem.Name)
	}
	callID := c.callID
	canSendNow := c.answered && c.state == CircuitOnline && c.protoVersion != 0 && (c.protoVersion == ComlinkProtoV2 || len(c.streams) <= 1)
	protoVer := c.protoVersion
	if protoVer == 0 {
		protoVer = ComlinkProtoV2
	}
	f.mu.Unlock()

	normMem := normalizeMember(mem.Name)
	op := remoteOpMessage{
		NectereOp:          OpReviewRequest,
		ProtoVersion:       protoVer,
		MsgID:              newMsgID(),
		SwarmID:            swarmID,
		MemberName:         normMem,
		TaskName:           task.Name,
		TaskID:             task.TaskID,
		Generation:         task.Generation,
		Assignee:           task.Assignee,
		AcceptanceCriteria: task.AcceptanceCriteria,
		ReportSummary:      task.ReportSummary,
		ArtifactDigest:     artifactDigest,
		ArtifactPreview:    string(artifactBytes),
	}
	payload, err := json.Marshal(op)
	if err != nil {
		return err
	}

	// Trigger 40 KiB chunking whenever the marshaled JSON frame exceeds 56,000 B.
	if ShouldChunkFrame(payload) {
		transferID, totalSHA, err := f.SendTransfer(ctx, peerNum, swarmID, normMem, task.Name, ChunkKindArtifact, artifactBytes)
		if err != nil {
			return err
		}
		op.ArtifactPreview = ""
		op.ArtifactTransferID = transferID
		op.ArtifactSHA256 = totalSHA
		payload, err = json.Marshal(op)
		if err != nil {
			return err
		}
	}

	if !canSendNow {
		return f.enqueueOutboundItem(peerNum, queuedOutbound{
			MsgID:      op.MsgID,
			Op:         op.NectereOp,
			SwarmID:    swarmID,
			MemberName: normMem,
			TaskName:   task.Name,
			FrameJSON:  string(payload),
		})
	}
	return f.sendFrameOrQueue(ctx, peerNum, callID, op, payload)
}

// SendTransfer splits payload into 40 KiB raw (<= 54,616 B base64) chunks and transmits
// them via SayFrame (or queues them ephemerally in memory if handshaking/reconnecting,
// avoiding O(n^2) disk fsyncs), retaining chunks in outboundTransfers for resumable acks.
func (f *FederationBridge) SendTransfer(ctx context.Context, peerNumber, swarmID, memberName, taskName, kind string, payload []byte) (string, string, error) {
	frames, totalSHA, err := SplitIntoChunks("", kind, payload, f.maxTransferBytes)
	if err != nil {
		return "", "", err
	}
	transferID := frames[0].TransferID
	f.outboundTransfers.Put(transferID, &outboundTransfer{
		peerNumber: peerNumber,
		swarmID:    swarmID,
		memberName: memberName,
		taskName:   taskName,
		frames:     frames,
	})

	f.mu.Lock()
	c := f.circuits[peerNumber]
	callID := ""
	canSendNow := false
	if c != nil {
		callID = c.callID
		canSendNow = c.answered && c.state == CircuitOnline && c.protoVersion != 0
	}
	f.mu.Unlock()

	if !canSendNow {
		batch := make([]queuedOutbound, 0, len(frames))
		now := time.Now().UTC()
		for i := range frames {
			fr := frames[i]
			msg := remoteOpMessage{
				NectereOp:    OpArtifactChunk,
				ProtoVersion: ComlinkProtoV2,
				MsgID:        newMsgID(),
				SwarmID:      swarmID,
				MemberName:   memberName,
				TaskName:     taskName,
				Chunk:        &fr,
			}
			raw, mErr := json.Marshal(msg)
			if mErr != nil {
				return "", "", mErr
			}
			batch = append(batch, queuedOutbound{
				MsgID:      msg.MsgID,
				Op:         msg.NectereOp,
				SwarmID:    swarmID,
				MemberName: memberName,
				TaskName:   taskName,
				FrameJSON:  string(raw),
				EnqueuedAt: now,
				Ephemeral:  true,
			})
		}
		if err := f.enqueueOutboundChunks(peerNumber, batch); err != nil {
			return "", "", err
		}
		return transferID, totalSHA, nil
	}

	for i := range frames {
		fr := frames[i]
		msg := remoteOpMessage{
			NectereOp:    OpArtifactChunk,
			ProtoVersion: ComlinkProtoV2,
			MsgID:        newMsgID(),
			SwarmID:      swarmID,
			MemberName:   memberName,
			TaskName:     taskName,
			Chunk:        &fr,
		}
		raw, err := json.Marshal(msg)
		if err != nil {
			return "", "", err
		}
		if err := f.sendFrameOrQueue(ctx, peerNumber, callID, msg, raw); err != nil {
			return "", "", err
		}
	}
	return transferID, totalSHA, nil
}

// DispatchChildSwarmRaw implements swarm.FederationRawHookDispatcher (v2 only).
func (f *FederationBridge) DispatchChildSwarmRaw(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, grantRaw, blackboardSeedRaw json.RawMessage) error {
	return f.sendV2RawOp(ctx, peer, remoteOpMessage{
		NectereOp:          OpChildSwarmDispatch,
		ProtoVersion:       ComlinkProtoV2,
		MsgID:              newMsgID(),
		SwarmID:            swarmID,
		ParentTaskName:     parentTaskName,
		ChildSwarmID:       childSwarmID,
		DelegationGrantRaw: grantRaw,
		BlackboardSeedRaw:  blackboardSeedRaw,
	}, true)
}

// PruneChildSwarmRaw implements swarm.FederationRawHookDispatcher (v2 only).
func (f *FederationBridge) PruneChildSwarmRaw(ctx context.Context, peer, swarmID, childSwarmID, reason string) error {
	return f.sendV2RawOp(ctx, peer, remoteOpMessage{
		NectereOp:    OpChildSwarmPrune,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        newMsgID(),
		SwarmID:      swarmID,
		ChildSwarmID: childSwarmID,
		Reason:       reason,
	}, true)
}

// ReturnChildRollupRaw implements swarm.FederationRawHookDispatcher (v2 only),
// streaming optional proofArchive via 40 KiB Kind="proof_archive" chunks.
func (f *FederationBridge) ReturnChildRollupRaw(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, rollupRaw json.RawMessage, proofArchive []byte) error {
	peerNum, protoVer, err := f.resolvePeerCircuit(ctx, peer)
	if err != nil {
		return err
	}
	if protoVer == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	var xferID, xferSHA string
	if len(proofArchive) > 0 {
		xferID, xferSHA, err = f.SendTransfer(ctx, peerNum, swarmID, "", parentTaskName, ChunkKindProofArchive, proofArchive)
		if err != nil {
			return err
		}
	}
	return f.sendV2RawOp(ctx, peerNum, remoteOpMessage{
		NectereOp:              OpChildRollupReturn,
		ProtoVersion:           ComlinkProtoV2,
		MsgID:                  newMsgID(),
		SwarmID:                swarmID,
		ParentTaskName:         parentTaskName,
		ChildSwarmID:           childSwarmID,
		RollupRaw:              rollupRaw,
		ProofArchiveTransferID: xferID,
		ProofArchiveSHA256:     xferSHA,
	}, true)
}

// PromoteBlackboardRaw implements swarm.FederationRawHookDispatcher (v2 only;
// returns ErrRemoteParentUnsupported on v1 peers).
func (f *FederationBridge) PromoteBlackboardRaw(ctx context.Context, peer, swarmID string, entryRaw json.RawMessage) error {
	return f.sendV2RawOp(ctx, peer, remoteOpMessage{
		NectereOp:          OpBlackboardPromote,
		ProtoVersion:       ComlinkProtoV2,
		MsgID:              newMsgID(),
		SwarmID:            swarmID,
		BlackboardEntryRaw: entryRaw,
	}, true)
}

// RequestAccordVoteRaw implements swarm.FederationRawHookDispatcher.
func (f *FederationBridge) RequestAccordVoteRaw(ctx context.Context, peer, swarmID, memberName, gateID string, payload json.RawMessage) error {
	return f.sendV2RawOp(ctx, peer, remoteOpMessage{
		NectereOp:    OpAccordVoteRequest,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        newMsgID(),
		SwarmID:      swarmID,
		MemberName:   normalizeMember(memberName),
		GateID:       gateID,
		Payload:      payload,
	}, false)
}

// SendRawOp sends an arbitrary v2 remoteOpMessage to peerNum (used by Wave 3 daemon_handler & tests).
func (f *FederationBridge) SendRawOp(ctx context.Context, peer string, op remoteOpMessage) error {
	return f.sendV2RawOp(ctx, peer, op, false)
}

func (f *FederationBridge) resolvePeerCircuit(ctx context.Context, peer string) (string, int, error) {
	f.mu.Lock()
	client := f.client
	c := f.circuits[peer]
	if c != nil {
		pv := c.protoVersion
		f.mu.Unlock()
		return peer, pv, nil
	}
	f.mu.Unlock()
	if client == nil {
		return "", 0, errors.New("comlink federation bridge unavailable")
	}
	peerNum, err := client.ResolvePeerNumber(ctx, peer)
	if err != nil {
		return "", 0, err
	}
	f.mu.Lock()
	c = f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return "", 0, fmt.Errorf("no comlink circuit for peer %q", peer)
	}
	pv := c.protoVersion
	f.mu.Unlock()
	return peerNum, pv, nil
}

func (f *FederationBridge) sendV2RawOp(ctx context.Context, peer string, op remoteOpMessage, requireV2 bool) error {
	peerNum, _, err := f.resolvePeerCircuit(ctx, peer)
	if err != nil {
		return err
	}
	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return fmt.Errorf("no comlink circuit for peer %q", peer)
	}
	if requireV2 && c.protoVersion == ComlinkProtoV1 {
		f.mu.Unlock()
		return ErrRemoteParentUnsupported
	}
	callID := c.callID
	canSendNow := c.answered && c.state == CircuitOnline && c.protoVersion != 0 && (!requireV2 || c.protoVersion == ComlinkProtoV2)
	f.mu.Unlock()

	if op.MsgID == "" {
		op.MsgID = newMsgID()
	}
	if op.ProtoVersion == 0 {
		op.ProtoVersion = ComlinkProtoV2
	}
	raw, err := json.Marshal(op)
	if err != nil {
		return err
	}
	if ShouldChunkFrame(raw) {
		return fmt.Errorf("%w: frame %s size %d exceeds chunk trigger %d (use SendTransfer)", ErrFrameTooLarge, op.NectereOp, len(raw), FrameChunkTriggerBytes)
	}
	if !canSendNow {
		return f.enqueueOutboundItem(peerNum, queuedOutbound{
			MsgID:      op.MsgID,
			Op:         op.NectereOp,
			SwarmID:    op.SwarmID,
			MemberName: op.MemberName,
			TaskName:   op.TaskName,
			FrameJSON:  string(raw),
		})
	}
	return f.sendFrameOrQueue(ctx, peerNum, callID, op, raw)
}

func (f *FederationBridge) sendFrameOrQueue(ctx context.Context, peerNum, callID string, op remoteOpMessage, raw []byte) error {
	f.mu.Lock()
	client := f.client
	f.mu.Unlock()
	item := queuedOutbound{
		MsgID:      op.MsgID,
		Op:         op.NectereOp,
		SwarmID:    op.SwarmID,
		MemberName: op.MemberName,
		TaskName:   op.TaskName,
		FrameJSON:  string(raw),
		Ephemeral:  op.NectereOp == OpArtifactChunk,
	}
	if client == nil || callID == "" {
		return f.enqueueOutboundItem(peerNum, item)
	}
	err := client.SayFrame(ctx, callID, string(raw))
	if err != nil {
		if errors.Is(err, ErrFrameTooLarge) {
			return err
		}
		// Transient transport error: queue for replay after redial.
		_ = f.enqueueOutboundItem(peerNum, item)
		return err
	}
	return nil
}

func (f *FederationBridge) enqueueOutboundItem(peerNum string, item queuedOutbound) error {
	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return fmt.Errorf("no comlink circuit for peer %.16s", peerNum)
	}
	if item.Op == OpArtifactChunk {
		item.Ephemeral = true
	}
	nonEph, eph := 0, 0
	for _, q := range c.queuedOutbound {
		if q.Ephemeral || q.Op == OpArtifactChunk {
			eph++
		} else {
			nonEph++
		}
	}
	if item.Ephemeral {
		if eph >= MaxQueuedChunksPerCircuit {
			f.mu.Unlock()
			return fmt.Errorf("%w: chunk queue cap %d reached for peer %.16s", ErrOutboundQueueFull, MaxQueuedChunksPerCircuit, peerNum)
		}
	} else if nonEph >= MaxQueuedOutboundPerCircuit {
		f.mu.Unlock()
		return fmt.Errorf("%w: control queue cap %d reached for peer %.16s", ErrOutboundQueueFull, MaxQueuedOutboundPerCircuit, peerNum)
	}
	if item.EnqueuedAt.IsZero() {
		item.EnqueuedAt = time.Now().UTC()
	}
	c.queuedOutbound = append(c.queuedOutbound, item)
	if item.Ephemeral {
		// Ephemeral chunk frames are retained in outboundTransfers and excluded from comlink_federation.json.
		f.mu.Unlock()
		return nil
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	f.persistSnapshot(snap, seq)
	return nil
}

func (f *FederationBridge) enqueueOutboundChunks(peerNum string, items []queuedOutbound) error {
	if len(items) == 0 {
		return nil
	}
	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return fmt.Errorf("no comlink circuit for peer %.16s", peerNum)
	}
	eph := 0
	for _, q := range c.queuedOutbound {
		if q.Ephemeral || q.Op == OpArtifactChunk {
			eph++
		}
	}
	if eph+len(items) > MaxQueuedChunksPerCircuit {
		f.mu.Unlock()
		return fmt.Errorf("%w: chunk queue cap %d exceeded (%d+%d) for peer %.16s", ErrOutboundQueueFull, MaxQueuedChunksPerCircuit, eph, len(items), peerNum)
	}
	c.queuedOutbound = append(c.queuedOutbound, items...)
	f.mu.Unlock()
	return nil
}

func (f *FederationBridge) flushQueuedItems(ctx context.Context, client *Client, peerNum, callID string, items []queuedOutbound) {
	if client == nil || callID == "" || len(items) == 0 {
		return
	}
	for _, q := range items {
		if q.Op == OpTaskDispatch && len(q.AgreementArgs) > 0 {
			f.openProtocolAgreement(ctx, client, peerNum, callID, q.TaskName, q.AgreementArgs)
		}
		if err := client.SayFrame(ctx, callID, q.FrameJSON); err != nil {
			_ = f.enqueueOutboundItem(peerNum, q)
		}
	}
}

// ProbeRepoHeads sends an on-demand repo_sync_probe for repoFingerprint and awaits
// the peer's repo_sync_heads reply (capped at <= 16 validated commit SHAs).
func (f *FederationBridge) ProbeRepoHeads(ctx context.Context, peerNumber, repoFingerprint string) ([]string, error) {
	probeID := "probe-" + generateRandomHex(8)
	ch := make(chan []string, 1)

	f.mu.Lock()
	c := f.circuits[peerNumber]
	if c == nil || !c.answered || c.callID == "" {
		f.mu.Unlock()
		return nil, fmt.Errorf("comlink peer %.16s not online for repo_sync_probe", peerNumber)
	}
	callID := c.callID
	client := f.client
	f.repoProbes[probeID] = ch
	f.mu.Unlock()

	defer func() {
		f.mu.Lock()
		delete(f.repoProbes, probeID)
		f.mu.Unlock()
	}()

	msg := remoteOpMessage{
		NectereOp:       OpRepoSyncProbe,
		ProtoVersion:    ComlinkProtoV2,
		MsgID:           newMsgID(),
		RepoFingerprint: repoFingerprint,
		ProbeID:         probeID,
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}
	if err := client.SayFrame(ctx, callID, string(raw)); err != nil {
		return nil, err
	}

	select {
	case tips := <-ch:
		return tips, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// SendHeartbeats transmits host_heartbeat pings carrying HostCapacity (and NO repo tips)
// to all online v2 hostCircuits.
func (f *FederationBridge) SendHeartbeats(ctx context.Context) {
	f.mu.Lock()
	client := f.client
	if client == nil || f.closed {
		f.mu.Unlock()
		return
	}
	capInfo := f.localCapacityLocked()
	type target struct {
		peerNum string
		callID  string
	}
	var targets []target
	for peerNum, c := range f.circuits {
		if c.state == CircuitOnline && c.protoVersion == ComlinkProtoV2 && c.callID != "" {
			targets = append(targets, target{peerNum: peerNum, callID: c.callID})
		}
	}
	f.mu.Unlock()

	nowMs := time.Now().UnixMilli()
	for _, t := range targets {
		msg := remoteOpMessage{
			NectereOp:    OpHostHeartbeat,
			ProtoVersion: ComlinkProtoV2,
			MsgID:        newMsgID(),
			Capacity:     &capInfo,
			SentAtUnixMs: nowMs,
		}
		raw, err := json.Marshal(msg)
		if err != nil {
			continue
		}
		hbCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_ = client.SayFrame(hbCtx, t.callID, string(raw))
		cancel()
	}
}

// CloseRemoteMember detaches a single virtual (swarmID, memberName) stream from its hostCircuit,
// hanging up the underlying E2EE call only when the last stream on that peer closes.
func (f *FederationBridge) CloseRemoteMember(ctx context.Context, swarmID string, mem *swarm.MemberRecord) error {
	if f == nil || mem == nil {
		return nil
	}
	normMem := normalizeMember(mem.Name)
	sk := streamKey{SwarmID: swarmID, MemberName: normMem}
	mk := memberKey(swarmID, mem.Name)

	f.mu.Lock()
	client := f.client
	peerNum := f.memberToPeer[mk]
	delete(f.memberToPeer, mk)

	var hangupCallID string
	if peerNum != "" {
		if authSet := f.authorizedStreams[peerNum]; authSet != nil {
			delete(authSet, sk)
			if len(authSet) == 0 {
				delete(f.authorizedStreams, peerNum)
			}
		}
		for k, rec := range f.activeDispatches {
			if rec.SwarmID == swarmID && rec.MemberName == normMem {
				delete(f.activeDispatches, k)
			}
		}
		if c := f.circuits[peerNum]; c != nil {
			delete(c.streams, sk)
			if len(c.streams) == 0 && !c.inbound {
				c.state = CircuitClosed
				if c.helloTimer != nil {
					c.helloTimer.Stop()
					c.helloTimer = nil
				}
				if c.redialCancel != nil {
					c.redialCancel()
					c.redialCancel = nil
				}
				c.redialing = false
				hangupCallID = c.callID
				if c.callID != "" {
					delete(f.callToPeer, c.callID)
				}
				delete(f.circuits, peerNum)
			}
		}
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	f.persistSnapshot(snap, seq)

	if hangupCallID != "" && client != nil {
		_ = client.Hangup(ctx, hangupCallID)
	}
	return nil
}

// HandleEvent processes live Comlink events belonging to federated hostCircuits.
func (f *FederationBridge) HandleEvent(ctx context.Context, ev Event) bool {
	if f == nil {
		return false
	}
	switch ev.Type {
	case "ring":
		return f.handleRing(ctx, ev)
	case "answer":
		return f.handleAnswer(ctx, ev)
	case "say":
		return f.handleSay(ctx, ev)
	case "agreement":
		f.mu.Lock()
		_, ok := f.callToPeer[ev.Call]
		f.mu.Unlock()
		return ok
	case "reject", "hangup", "closed":
		return f.handleCircuitDrop(ev)
	case "disconnected":
		f.MarkAllReconnecting()
		return false
	}
	return false
}

func (f *FederationBridge) handleRing(ctx context.Context, ev Event) bool {
	if !numberBase36Regex.MatchString(ev.From) {
		return false
	}
	f.mu.Lock()
	client := f.client
	_, allowed := f.allowedParents[ev.From]
	if !allowed {
		f.mu.Unlock()
		log.Printf("[comlinkbridge/federation] rejected inbound ring on call %s from non-allowlisted peer %.16s", ev.Call, ev.From)
		if client != nil {
			_ = client.Reject(ctx, ev.Call)
		}
		return true
	}
	f.mu.Unlock()

	if client == nil {
		return true
	}
	if err := client.Answer(ctx, ev.Call); err != nil {
		log.Printf("[comlinkbridge/federation] failed to answer allowlisted ring %s: %v", ev.Call, err)
		return true
	}

	nonce := generateRandomHex(32)
	now := time.Now().UTC()

	f.mu.Lock()
	c := f.circuits[ev.From]
	if c == nil {
		c = &hostCircuit{
			peerNumber: ev.From,
			streams:    make(map[streamKey]*virtualStream),
			protocols:  make(map[string]string),
		}
		f.circuits[ev.From] = c
	} else {
		if c.callID != "" && c.callID != ev.Call {
			delete(f.callToPeer, c.callID)
		}
		if c.helloTimer != nil {
			c.helloTimer.Stop()
		}
		if c.redialCancel != nil {
			c.redialCancel()
			c.redialCancel = nil
		}
		c.redialing = false
	}
	c.callID = ev.Call
	c.inbound = true
	c.answered = true
	c.state = CircuitHandshaking
	c.protoVersion = 0
	c.helloCallID = ev.Call
	c.helloNonce = nonce
	c.peerNonce = ""
	c.echoedPeer = false
	c.helloVerified = false
	c.helloSentAt = now
	c.lastActivity = now
	f.callToPeer[ev.Call] = ev.From
	f.startHelloTimerLocked(c, ev.Call)
	helloRaw := f.buildSignedHelloLocked(ev.From, nonce, "")
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()

	f.persistSnapshot(snap, seq)
	if len(helloRaw) > 0 {
		_ = client.SayFrame(ctx, ev.Call, string(helloRaw))
	}
	return true
}

func (f *FederationBridge) handleAnswer(ctx context.Context, ev Event) bool {
	f.mu.Lock()
	peerNum, ok := f.callToPeer[ev.Call]
	var c *hostCircuit
	if ok {
		c = f.circuits[peerNum]
	} else if ev.From != "" {
		// Handle race where an early "answer" notification arrives before Dial()'s RPC
		// reply finishes recording callToPeer[callID] in startRedialLocked/RegisterRemoteMember.
		if cand := f.circuits[ev.From]; cand != nil && !cand.inbound &&
			(cand.state == CircuitReconnecting || cand.state == CircuitDialing) &&
			(cand.callID == "" || cand.callID == ev.Call) {
			peerNum = ev.From
			c = cand
			c.callID = ev.Call
			f.callToPeer[ev.Call] = peerNum
			if c.redialCancel != nil {
				c.redialCancel()
				c.redialCancel = nil
			}
			c.redialing = false
		}
	}
	if c == nil {
		f.mu.Unlock()
		return false
	}
	// If an early peer host_hello already started or finished handshake for THIS exact callID,
	// do NOT overwrite c.helloNonce (which would invalidate an in-flight peer echo).
	if c.helloCallID == ev.Call && (c.helloVerified || c.helloNonce != "") {
		c.answered = true
		f.mu.Unlock()
		return true
	}
	client := f.client
	nonce := generateRandomHex(32)
	now := time.Now().UTC()

	c.answered = true
	c.state = CircuitHandshaking
	c.protoVersion = 0
	c.helloCallID = ev.Call
	c.helloNonce = nonce
	c.peerNonce = ""
	c.echoedPeer = false
	c.helloVerified = false
	c.helloSentAt = now
	c.lastActivity = now
	if c.helloTimer != nil {
		c.helloTimer.Stop()
	}
	f.startHelloTimerLocked(c, ev.Call)
	helloRaw := f.buildSignedHelloLocked(peerNum, nonce, "")

	// Do NOT flush queued outbound frames before protocol negotiation completes:
	// key-pinned v2 peers reject inbound parent ops until signed host_hello echo finishes,
	// and handleHostHello / onHelloTimeout flush queued frames once protoVersion is resolved.
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()

	f.persistSnapshot(snap, seq)
	if client != nil && len(helloRaw) > 0 {
		_ = client.SayFrame(ctx, ev.Call, string(helloRaw))
	}
	return true
}

func (f *FederationBridge) startHelloTimerLocked(c *hostCircuit, expectedCallID string) {
	peerNum := c.peerNumber
	timeout := f.helloTimeout
	c.helloTimer = time.AfterFunc(timeout, func() {
		f.onHelloTimeout(peerNum, expectedCallID)
	})
}

func (f *FederationBridge) onHelloTimeout(peerNum, expectedCallID string) {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return
	}
	c := f.circuits[peerNum]
	if c == nil || c.callID != expectedCallID || c.protoVersion != 0 || !c.answered {
		f.mu.Unlock()
		return
	}
	client := f.client

	// On inbound circuits, refuse v1 fallback if peer is not allowlisted OR has an Ed25519 key pin
	// (legacy v1 cannot prove Ed25519 ownership).
	if c.inbound {
		pin, allowed := f.allowedParents[peerNum]
		if !allowed || pin != "" {
			c.state = CircuitClosed
			delete(f.callToPeer, expectedCallID)
			delete(f.circuits, peerNum)
			snap, seq := f.buildPersistSnapshotLocked()
			f.mu.Unlock()
			f.persistSnapshot(snap, seq)
			log.Printf("[comlinkbridge/federation] rejected v1 fallback for inbound peer %.16s (allowed=%v pinned=%v)", peerNum, allowed, pin != "")
			if client != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = client.Hangup(ctx, expectedCallID)
				cancel()
			}
			return
		}
	}

	c.protoVersion = ComlinkProtoV1
	c.state = CircuitOnline
	c.helloTimer = nil

	// If >1 streams registered optimistically during the 2s handshake window, keep ONLY the
	// earliest stream by RegisteredAt, evict all others (refusing v1 multiplexing per Plan L727),
	// drop their queued frames & active dispatches, and notify hooks.OnLeaseExpired.
	evictedStreams := make(map[streamKey]struct{})
	var expiredLeases []RemoteDispatchRecord
	if len(c.streams) > 1 {
		ordered := make([]*virtualStream, 0, len(c.streams))
		for _, st := range c.streams {
			ordered = append(ordered, st)
		}
		sort.Slice(ordered, func(i, j int) bool {
			if !ordered[i].RegisteredAt.Equal(ordered[j].RegisteredAt) {
				return ordered[i].RegisteredAt.Before(ordered[j].RegisteredAt)
			}
			if ordered[i].SwarmID != ordered[j].SwarmID {
				return ordered[i].SwarmID < ordered[j].SwarmID
			}
			return ordered[i].MemberName < ordered[j].MemberName
		})
		for _, st := range ordered[1:] {
			ek := streamKey{SwarmID: st.SwarmID, MemberName: st.MemberName}
			evictedStreams[ek] = struct{}{}
			delete(c.streams, ek)
			if authSet := f.authorizedStreams[peerNum]; authSet != nil {
				delete(authSet, ek)
			}
			delete(f.memberToPeer, memberKey(ek.SwarmID, ek.MemberName))
			log.Printf("[comlinkbridge/federation] %v: evicted extra stream (%s, %s) on v1 fallback peer %.16s",
				ErrV1MultiplexUnsupported, ek.SwarmID, ek.MemberName, peerNum)
		}
		for k, rec := range f.activeDispatches {
			if rec.PeerNumber == peerNum {
				if _, dropped := evictedStreams[streamKey{SwarmID: rec.SwarmID, MemberName: normalizeMember(rec.MemberName)}]; dropped {
					expiredLeases = append(expiredLeases, *rec)
					delete(f.activeDispatches, k)
				}
			}
		}
	}

	var flushNow []queuedOutbound
	for _, q := range c.queuedOutbound {
		// Drop v2-only ops and frames targeting evicted streams on v1 circuits.
		switch q.Op {
		case OpChildSwarmDispatch, OpChildSwarmPrune, OpChildRollupReturn, OpBlackboardPromote:
			continue
		}
		if len(evictedStreams) > 0 && (q.SwarmID != "" || q.MemberName != "") {
			if _, dropped := evictedStreams[streamKey{SwarmID: q.SwarmID, MemberName: normalizeMember(q.MemberName)}]; dropped {
				continue
			}
		}
		flushNow = append(flushNow, q)
	}
	c.queuedOutbound = nil
	onLeaseExpired := f.hooks.OnLeaseExpired
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()

	f.persistSnapshot(snap, seq)
	log.Printf("[comlinkbridge/federation] host_hello timeout (%s) for peer %.16s; pinned protoVersion=1 (no multiplexing)", f.helloTimeout, peerNum)
	for _, rec := range expiredLeases {
		if onLeaseExpired != nil {
			onLeaseExpired(rec)
		}
	}
	if client != nil && len(flushNow) > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		f.flushQueuedItems(ctx, client, peerNum, expectedCallID, flushNow)
		cancel()
	}
}

func (f *FederationBridge) buildSignedHelloLocked(peerNum, nonce, echoNonce string) []byte {
	capInfo := f.localCapacityLocked()
	signPayload := signedHelloPayload{
		SenderNumber: f.selfNumber,
		PeerNumber:   peerNum,
		Nonce:        nonce,
		EchoNonce:    echoNonce,
		ProtoVersion: ComlinkProtoV2,
	}
	var sig []byte
	if len(f.daemonID.Signing) > 0 {
		sig = nex.Sign(f.daemonID, helloSignDomain, signPayload)
	}
	pubCopy := f.daemonPub
	msg := remoteOpMessage{
		NectereOp:    OpHostHello,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        newMsgID(),
		DaemonPub:    &pubCopy,
		HelloNonce:   nonce,
		EchoNonce:    echoNonce,
		HelloSig:     sig,
		TargetNumber: peerNum,
		Capacity:     &capInfo,
	}
	raw, _ := json.Marshal(msg)
	return raw
}

func (f *FederationBridge) handleSay(ctx context.Context, ev Event) bool {
	f.mu.Lock()
	peerNum, ok := f.callToPeer[ev.Call]
	if !ok {
		f.mu.Unlock()
		return false
	}
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return false
	}
	f.mu.Unlock()

	// Strict peer authentication: ignore any spoofed sender.
	if ev.From != peerNum {
		log.Printf("[comlinkbridge/federation] ignored unauthorized say on call %s from %q (want %.16s)", ev.Call, ev.From, peerNum)
		return true
	}

	var op remoteOpMessage
	if err := json.Unmarshal([]byte(strings.TrimSpace(ev.Text)), &op); err != nil || op.NectereOp == "" {
		return true
	}

	f.mu.Lock()
	if cur := f.circuits[peerNum]; cur != nil {
		cur.lastActivity = time.Now().UTC()
	}
	f.mu.Unlock()

	switch op.NectereOp {
	case OpHostHello:
		f.handleHostHello(ctx, peerNum, ev.Call, ev.From, op)
	case OpHostHeartbeat, OpHostCapacity:
		f.handleHeartbeatOrCapacity(ctx, peerNum, ev.Call, op)
	case OpRepoSyncProbe:
		f.handleRepoSyncProbe(ctx, peerNum, ev.Call, op)
	case OpRepoSyncHeads:
		f.handleRepoSyncHeads(op)
	case OpArtifactChunk:
		f.handleArtifactChunk(ctx, peerNum, ev.Call, op)
	case OpArtifactAck:
		f.handleArtifactAck(ctx, peerNum, ev.Call, op)
	case OpBackpressure:
		f.mu.Lock()
		fn := f.hooks.OnBackpressure
		f.mu.Unlock()
		if fn != nil {
			fn(ctx, peerNum, op.QueueDepth, op.Dropped)
		}
	case OpWorkReport:
		f.handleWorkReport(ctx, peerNum, ev.Call, op)
	case OpWitnessReview:
		f.handleWitnessReview(ctx, peerNum, ev.Call, op)
	case OpAccordVoteSubmit:
		f.handleAccordVoteSubmit(ctx, peerNum, ev.Call, op)
	case OpTaskDispatch, OpReviewRequest, OpChildSwarmDispatch, OpChildSwarmPrune,
		OpBlackboardPromote, OpAccordVoteRequest, OpBoardDelta:
		f.handleInboundParentOp(ctx, peerNum, ev.Call, op)
	case OpChildRollupReturn:
		f.handleChildRollupReturn(ctx, peerNum, ev.Call, op)
	}
	return true
}

func (f *FederationBridge) handleHostHello(ctx context.Context, peerNum, callID, evFrom string, op remoteOpMessage) {
	if op.ProtoVersion != ComlinkProtoV2 || op.DaemonPub == nil || op.DaemonPub.Validate() != nil || len(op.HelloNonce) < 16 {
		log.Printf("[comlinkbridge/federation] rejected malformed host_hello from %.16s", peerNum)
		return
	}
	pubID := op.DaemonPub.ID()

	// Verify signed nonce challenge binding peerNumber to peer's Ed25519 DaemonPub.
	// Accept either explicit sender binding or self-matching TargetNumber.
	f.mu.Lock()
	selfNum := f.selfNumber
	c := f.circuits[peerNum]
	if c == nil || c.callID != callID {
		f.mu.Unlock()
		return
	}
	pin, hasAllowEntry := f.allowedParents[peerNum]
	client := f.client
	f.mu.Unlock()

	if hasAllowEntry && pin != "" && pubID != pin {
		log.Printf("[comlinkbridge/federation] rejected host_hello key pin mismatch for %.16s: got %s want %s", peerNum, pubID, pin)
		f.rejectCircuitOnAuthError(ctx, peerNum, callID)
		return
	}

	targetInSig := op.TargetNumber
	if targetInSig == "" {
		targetInSig = selfNum
	}
	verifyPayload := signedHelloPayload{
		SenderNumber: evFrom,
		PeerNumber:   targetInSig,
		Nonce:        op.HelloNonce,
		EchoNonce:    op.EchoNonce,
		ProtoVersion: ComlinkProtoV2,
	}
	if err := nex.Verify(*op.DaemonPub, helloSignDomain, verifyPayload, op.HelloSig); err != nil {
		// Also accept PeerNumber="" when remote did not know our number prior to handshake.
		verifyPayload.PeerNumber = ""
		if err2 := nex.Verify(*op.DaemonPub, helloSignDomain, verifyPayload, op.HelloSig); err2 != nil {
			log.Printf("[comlinkbridge/federation] rejected host_hello invalid Ed25519 signature from %.16s: %v", peerNum, err)
			f.rejectCircuitOnAuthError(ctx, peerNum, callID)
			return
		}
	}

	var replyRaw []byte
	var flushQueue []queuedOutbound
	var onCap func(context.Context, string, HostCapacity)
	var capSnap HostCapacity
	var hasCap bool

	f.mu.Lock()
	c = f.circuits[peerNum]
	if c == nil || c.callID != callID {
		f.mu.Unlock()
		return
	}
	// If already pinned to another key on this circuit, fail closed.
	if c.peerPubID != "" && c.peerPubID != pubID {
		f.mu.Unlock()
		log.Printf("[comlinkbridge/federation] rejected mid-circuit Ed25519 key change for %.16s", peerNum)
		f.rejectCircuitOnAuthError(ctx, peerNum, callID)
		return
	}

	// If peer's host_hello arrived slightly ahead of the local "answer" notification
	// (or on a newly redialed callID), initialize a fresh per-call CSPRNG challenge nonce and timer.
	if c.helloCallID != callID || c.helloNonce == "" {
		c.answered = true
		c.state = CircuitHandshaking
		c.protoVersion = 0
		c.helloCallID = callID
		c.helloNonce = generateRandomHex(32)
		c.peerNonce = ""
		c.echoedPeer = false
		c.helloVerified = false
		c.helloSentAt = time.Now().UTC()
		if c.helloTimer != nil {
			c.helloTimer.Stop()
		}
		f.startHelloTimerLocked(c, callID)
	}

	// If we haven't echoed their nonce yet, send our signed response echoing op.HelloNonce.
	if !c.echoedPeer || c.peerNonce != op.HelloNonce {
		c.peerNonce = op.HelloNonce
		c.echoedPeer = true
		replyRaw = f.buildSignedHelloLocked(peerNum, c.helloNonce, op.HelloNonce)
	}

	// Challenge completes once peer signs OUR fresh c.helloNonce!
	if op.EchoNonce != "" && op.EchoNonce == c.helloNonce {
		pubCopy := *op.DaemonPub
		c.peerPub = &pubCopy
		c.peerPubID = pubID
		c.helloVerified = true
		c.protoVersion = ComlinkProtoV2
		c.state = CircuitOnline
		if c.helloTimer != nil {
			c.helloTimer.Stop()
			c.helloTimer = nil
		}
		if !c.helloSentAt.IsZero() {
			rtt := time.Since(c.helloSentAt).Milliseconds()
			if rtt < 0 {
				rtt = 0
			}
			c.capacity.RTTMs = rtt
		}
		if len(c.queuedOutbound) > 0 {
			flushQueue = append([]queuedOutbound(nil), c.queuedOutbound...)
			c.queuedOutbound = nil
		}
	}
	if op.Capacity != nil {
		rtt := c.capacity.RTTMs
		c.capacity = cloneHostCapacity(*op.Capacity)
		if c.capacity.RTTMs == 0 {
			c.capacity.RTTMs = rtt
		}
		c.capacity.UpdatedAt = time.Now().UTC()
		capSnap = cloneHostCapacity(c.capacity)
		onCap = f.hooks.OnHostCapacity
		hasCap = true
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()

	f.persistSnapshot(snap, seq)
	if hasCap && onCap != nil {
		onCap(ctx, peerNum, capSnap)
	}
	if client != nil {
		if len(replyRaw) > 0 {
			_ = client.SayFrame(ctx, callID, string(replyRaw))
		}
		if len(flushQueue) > 0 {
			f.flushQueuedItems(ctx, client, peerNum, callID, flushQueue)
		}
	}
}

func (f *FederationBridge) rejectCircuitOnAuthError(ctx context.Context, peerNum, callID string) {
	f.mu.Lock()
	client := f.client
	if c := f.circuits[peerNum]; c != nil && c.callID == callID {
		if c.helloTimer != nil {
			c.helloTimer.Stop()
			c.helloTimer = nil
		}
		c.state = CircuitClosed
		delete(f.callToPeer, callID)
		delete(f.circuits, peerNum)
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	f.persistSnapshot(snap, seq)
	if client != nil {
		_ = client.Hangup(ctx, callID)
	}
}

func (f *FederationBridge) handleHeartbeatOrCapacity(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	now := time.Now().UTC()
	var onCap func(context.Context, string, HostCapacity)
	var capSnap HostCapacity
	var client *Client
	var sendAck bool
	var localCap HostCapacity

	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil || c.callID != callID {
		f.mu.Unlock()
		return
	}
	client = f.client
	c.lastHeartbeat = now
	if op.Capacity != nil {
		prevRTT := c.capacity.RTTMs
		c.capacity = cloneHostCapacity(*op.Capacity)
		if c.capacity.RTTMs == 0 {
			c.capacity.RTTMs = prevRTT
		}
		c.capacity.UpdatedAt = now
		capSnap = cloneHostCapacity(c.capacity)
		onCap = f.hooks.OnHostCapacity
	}
	if op.EchoSentAtUnixMs > 0 {
		rtt := time.Now().UnixMilli() - op.EchoSentAtUnixMs
		if rtt >= 0 {
			c.capacity.RTTMs = rtt
			capSnap.RTTMs = rtt
		}
	}
	if op.NectereOp == OpHostHeartbeat && op.SentAtUnixMs > 0 && !op.HeartbeatAck {
		sendAck = true
		localCap = f.localCapacityLocked()
	}
	f.mu.Unlock()

	if onCap != nil && op.Capacity != nil {
		onCap(ctx, peerNum, capSnap)
	}
	if sendAck && client != nil {
		ackMsg := remoteOpMessage{
			NectereOp:        OpHostHeartbeat,
			ProtoVersion:     ComlinkProtoV2,
			MsgID:            newMsgID(),
			Capacity:         &localCap,
			EchoSentAtUnixMs: op.SentAtUnixMs,
			HeartbeatAck:     true,
		}
		if raw, err := json.Marshal(ackMsg); err == nil {
			_ = client.SayFrame(ctx, callID, string(raw))
		}
	}
}

func (f *FederationBridge) handleRepoSyncProbe(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.mu.Lock()
	probeFn := f.hooks.OnRepoSyncProbe
	client := f.client
	f.mu.Unlock()

	var tips []string
	if probeFn != nil {
		t, err := probeFn(ctx, peerNum, op.RepoFingerprint)
		if err == nil {
			for _, sha := range t {
				if ValidateGitSHA(sha) == nil {
					tips = append(tips, sha)
					if len(tips) >= MaxRepoSyncTips {
						break
					}
				}
			}
		}
	}
	if client == nil {
		return
	}
	resp := remoteOpMessage{
		NectereOp:       OpRepoSyncHeads,
		ProtoVersion:    ComlinkProtoV2,
		MsgID:           newMsgID(),
		RepoFingerprint: op.RepoFingerprint,
		RepoTips:        tips,
		ProbeID:         op.ProbeID,
	}
	if raw, err := json.Marshal(resp); err == nil {
		_ = client.SayFrame(ctx, callID, string(raw))
	}
}

func (f *FederationBridge) handleRepoSyncHeads(op remoteOpMessage) {
	var valid []string
	for _, sha := range op.RepoTips {
		if ValidateGitSHA(sha) == nil {
			valid = append(valid, sha)
			if len(valid) >= MaxRepoSyncTips {
				break
			}
		}
	}
	f.mu.Lock()
	ch := f.repoProbes[op.ProbeID]
	f.mu.Unlock()
	if ch != nil {
		select {
		case ch <- valid:
		default:
		}
	}
}

func scopedTransferKey(peerNum, transferID string) string {
	return peerNum + ":" + transferID
}

func (f *FederationBridge) isDuplicateMsg(peerNum, msgID string) bool {
	if msgID == "" {
		return false
	}
	return f.msgDedup.CheckAndRecord(peerNum + ":" + msgID)
}

func (f *FederationBridge) handleArtifactChunk(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	if op.Chunk == nil || f.reassembler == nil {
		return
	}
	ack, data, complete, err := f.reassembler.ReceiveScoped(peerNum, *op.Chunk)
	xferKey := scopedTransferKey(peerNum, op.Chunk.TransferID)
	f.mu.Lock()
	client := f.client
	onComplete := f.hooks.OnTransferComplete
	var pendingOps []pendingTransferOp
	if complete {
		f.completedXfers[xferKey] = &completedTransferEntry{
			kind:       op.Chunk.Kind,
			sha256Hex:  op.Chunk.TotalSHA256,
			data:       data,
			receivedAt: time.Now(),
		}
		pendingOps = f.pendingXferOps[xferKey]
		delete(f.pendingXferOps, xferKey)
	}
	f.mu.Unlock()

	if err != nil {
		log.Printf("[comlinkbridge/federation] chunk receive failed peer=%.16s transfer=%s: %v", peerNum, op.Chunk.TransferID, err)
	}
	if client != nil {
		ackFrame := remoteOpMessage{
			NectereOp:    OpArtifactAck,
			ProtoVersion: ComlinkProtoV2,
			MsgID:        newMsgID(),
			SwarmID:      op.SwarmID,
			MemberName:   op.MemberName,
			TaskName:     op.TaskName,
			Ack:          &ack,
		}
		if raw, mErr := json.Marshal(ackFrame); mErr == nil {
			_ = client.SayFrame(ctx, callID, string(raw))
		}
	}
	if complete {
		if onComplete != nil {
			onComplete(ctx, peerNum, op.Chunk.TransferID, op.Chunk.Kind, op.Chunk.TotalSHA256, data)
		}
		for _, p := range pendingOps {
			switch p.op.NectereOp {
			case OpWorkReport:
				f.handleWorkReport(ctx, p.peerNumber, p.callID, p.op)
			case OpChildRollupReturn:
				f.handleChildRollupReturn(ctx, p.peerNumber, p.callID, p.op)
			case OpReviewRequest:
				f.handleInboundParentOp(ctx, p.peerNumber, p.callID, p.op)
			}
		}
	}
}

func (f *FederationBridge) handleArtifactAck(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	if op.Ack == nil || op.Ack.TransferID == "" {
		return
	}
	if op.Ack.Complete {
		f.outboundTransfers.Delete(op.Ack.TransferID)
		return
	}
	if len(op.Ack.Missing) == 0 {
		return
	}
	xfer, ok := f.outboundTransfers.Get(op.Ack.TransferID)
	if !ok || xfer.peerNumber != peerNum {
		return
	}
	f.mu.Lock()
	client := f.client
	f.mu.Unlock()
	if client == nil {
		return
	}
	for _, idx := range op.Ack.Missing {
		if idx < 0 || idx >= len(xfer.frames) {
			continue
		}
		fr := xfer.frames[idx]
		msg := remoteOpMessage{
			NectereOp:    OpArtifactChunk,
			ProtoVersion: ComlinkProtoV2,
			MsgID:        newMsgID(),
			SwarmID:      xfer.swarmID,
			MemberName:   xfer.memberName,
			TaskName:     xfer.taskName,
			Chunk:        &fr,
		}
		if raw, err := json.Marshal(msg); err == nil {
			_ = client.SayFrame(ctx, callID, string(raw))
		}
	}
}

func (f *FederationBridge) resolveAuthorizedStreamLocked(peerNum string, op remoteOpMessage) (swarmID, memberName string, ok bool) {
	c := f.circuits[peerNum]
	if c == nil {
		return "", "", false
	}
	authSet := f.authorizedStreams[peerNum]
	if op.SwarmID != "" && op.MemberName != "" {
		sk := streamKey{SwarmID: op.SwarmID, MemberName: normalizeMember(op.MemberName)}
		if _, authorized := authSet[sk]; authorized {
			return sk.SwarmID, sk.MemberName, true
		}
		return "", "", false
	}
	// Legacy v1 compatibility: omit swarm_id/member_name only when the circuit hosts exactly 1 authorized stream.
	if len(c.streams) == 1 {
		for sk := range c.streams {
			if op.SwarmID != "" && op.SwarmID != sk.SwarmID {
				return "", "", false
			}
			if op.MemberName != "" && normalizeMember(op.MemberName) != sk.MemberName {
				return "", "", false
			}
			if _, authorized := authSet[sk]; authorized {
				return sk.SwarmID, sk.MemberName, true
			}
		}
	}
	return "", "", false
}

func (f *FederationBridge) handleWorkReport(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.mu.Lock()
	swarmID, memberName, authorized := f.resolveAuthorizedStreamLocked(peerNum, op)
	if !authorized {
		f.mu.Unlock()
		log.Printf("[comlinkbridge/federation] rejected unauthorized work_report from %.16s for (%q, %q)", peerNum, op.SwarmID, op.MemberName)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	content := op.Content
	if op.ArtifactTransferID != "" && content == "" {
		xferKey := scopedTransferKey(peerNum, op.ArtifactTransferID)
		if xfer, ok := f.completedXfers[xferKey]; ok {
			if op.ArtifactSHA256 != "" && xfer.sha256Hex != op.ArtifactSHA256 {
				f.mu.Unlock()
				log.Printf("[comlinkbridge/federation] rejected work_report artifact digest mismatch from %.16s: got %s want %s", peerNum, xfer.sha256Hex, op.ArtifactSHA256)
				return
			}
			content = string(xfer.data)
			delete(f.completedXfers, xferKey)
		} else {
			queuedOp := op
			queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
			f.pendingXferOps[xferKey] = append(f.pendingXferOps[xferKey], pendingTransferOp{
				peerNumber: peerNum,
				callID:     callID,
				op:         queuedOp,
				receivedAt: time.Now(),
			})
			f.mu.Unlock()
			return
		}
	}
	delete(f.activeDispatches, dispatchKey(swarmID, op.TaskName, memberName))
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()

	f.persistSnapshot(snap, seq)
	if f.swarms != nil {
		if _, err := f.swarms.SubmitRemoteWorkReport(swarmID, memberName, op.TaskName, content, op.Summary, op.Slot, op.Outcome, op.Attestation); err != nil {
			log.Printf("[comlinkbridge/federation] SubmitRemoteWorkReport(%s/%s): %v", memberName, op.TaskName, err)
		}
	}
}

func (f *FederationBridge) handleWitnessReview(_ context.Context, peerNum, _ string, op remoteOpMessage) {
	f.mu.Lock()
	swarmID, memberName, authorized := f.resolveAuthorizedStreamLocked(peerNum, op)
	f.mu.Unlock()
	if !authorized {
		log.Printf("[comlinkbridge/federation] rejected unauthorized witness_review from %.16s for (%q, %q)", peerNum, op.SwarmID, op.MemberName)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		return
	}
	if f.swarms != nil {
		if _, err := f.swarms.SubmitRemoteWitnessReview(swarmID, memberName, op.TaskName, op.Dissent, op.Assessment, op.Attestation); err != nil {
			log.Printf("[comlinkbridge/federation] SubmitRemoteWitnessReview(%s/%s): %v", memberName, op.TaskName, err)
		}
	}
}

func (f *FederationBridge) handleAccordVoteSubmit(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.mu.Lock()
	swarmID, memberName, authorized := f.resolveAuthorizedStreamLocked(peerNum, op)
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	hook := f.hooks.OnAccordVoteSubmit
	f.mu.Unlock()
	if !authorized {
		log.Printf("[comlinkbridge/federation] rejected unauthorized accord_vote_submit from %.16s for (%q, %q)", peerNum, op.SwarmID, op.MemberName)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		return
	}
	if hook != nil {
		if err := hook(ctx, meta, swarmID, memberName, op.GateID, op.OptionID, op.Rationale, op.Payload); err != nil {
			log.Printf("[comlinkbridge/federation] OnAccordVoteSubmit(%s/%s): %v", memberName, op.GateID, err)
		}
	}
}

func (f *FederationBridge) handleInboundParentOp(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.mu.Lock()
	pin, allowed := f.allowedParents[peerNum]
	c := f.circuits[peerNum]
	if !allowed || c == nil {
		f.mu.Unlock()
		log.Printf("[comlinkbridge/federation] rejected inbound %s from non-allowlisted peer %.16s", op.NectereOp, peerNum)
		return
	}
	if pin != "" && (!c.helloVerified || c.peerPubID != pin) {
		f.mu.Unlock()
		log.Printf("[comlinkbridge/federation] rejected inbound %s from peer %.16s lacking verified Ed25519 key pin", op.NectereOp, peerNum)
		return
	}
	if (op.NectereOp == OpChildSwarmDispatch || op.NectereOp == OpChildSwarmPrune || op.NectereOp == OpBlackboardPromote) && c.protoVersion == ComlinkProtoV1 {
		f.mu.Unlock()
		log.Printf("[comlinkbridge/federation] rejected v2-only op %s on v1 circuit %.16s", op.NectereOp, peerNum)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	if op.NectereOp == OpReviewRequest && op.ArtifactTransferID != "" && op.ArtifactPreview == "" {
		xferKey := scopedTransferKey(peerNum, op.ArtifactTransferID)
		if xfer, ok := f.completedXfers[xferKey]; ok {
			if op.ArtifactSHA256 != "" && xfer.sha256Hex != op.ArtifactSHA256 {
				f.mu.Unlock()
				log.Printf("[comlinkbridge/federation] rejected review_request artifact digest mismatch from %.16s: got %s want %s", peerNum, xfer.sha256Hex, op.ArtifactSHA256)
				return
			}
			op.ArtifactPreview = string(xfer.data)
			delete(f.completedXfers, xferKey)
		} else {
			queuedOp := op
			queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
			f.pendingXferOps[xferKey] = append(f.pendingXferOps[xferKey], pendingTransferOp{
				peerNumber: peerNum,
				callID:     callID,
				op:         queuedOp,
				receivedAt: time.Now(),
			})
			f.mu.Unlock()
			return
		}
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	hooks := f.hooks
	f.mu.Unlock()

	switch op.NectereOp {
	case OpTaskDispatch:
		if hooks.OnTaskDispatch != nil {
			_ = hooks.OnTaskDispatch(ctx, meta, op)
		}
	case OpReviewRequest:
		if hooks.OnReviewRequest != nil {
			_ = hooks.OnReviewRequest(ctx, meta, op)
		}
	case OpChildSwarmDispatch:
		if hooks.OnChildSwarmDispatch != nil {
			_ = hooks.OnChildSwarmDispatch(ctx, meta, op.SwarmID, op.ParentTaskName, op.ChildSwarmID, op.DelegationGrantRaw, op.BlackboardSeedRaw, op.CodeSync)
		}
	case OpChildSwarmPrune:
		if hooks.OnChildSwarmPrune != nil {
			_ = hooks.OnChildSwarmPrune(ctx, meta, op.SwarmID, op.ChildSwarmID, op.Reason)
		}
	case OpBlackboardPromote:
		if hooks.OnBlackboardPromote != nil {
			_ = hooks.OnBlackboardPromote(ctx, meta, op.SwarmID, op.BlackboardEntryRaw)
		}
	case OpAccordVoteRequest:
		if hooks.OnAccordVoteRequest != nil {
			_ = hooks.OnAccordVoteRequest(ctx, meta, op.SwarmID, op.MemberName, op.GateID, op.Payload)
		}
	case OpBoardDelta:
		if hooks.OnBoardDelta != nil {
			_ = hooks.OnBoardDelta(ctx, meta, op.SwarmID, op.BoardDelta)
		}
	}
}

func (f *FederationBridge) handleChildRollupReturn(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	var archiveBytes []byte
	if op.ProofArchiveTransferID != "" {
		xferKey := scopedTransferKey(peerNum, op.ProofArchiveTransferID)
		if xfer, ok := f.completedXfers[xferKey]; ok {
			if op.ProofArchiveSHA256 != "" && xfer.sha256Hex != op.ProofArchiveSHA256 {
				f.mu.Unlock()
				log.Printf("[comlinkbridge/federation] rejected child_rollup_return archive digest mismatch from %.16s", peerNum)
				return
			}
			archiveBytes = xfer.data
			delete(f.completedXfers, xferKey)
		} else {
			queuedOp := op
			queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
			f.pendingXferOps[xferKey] = append(f.pendingXferOps[xferKey], pendingTransferOp{
				peerNumber: peerNum,
				callID:     callID,
				op:         queuedOp,
				receivedAt: time.Now(),
			})
			f.mu.Unlock()
			return
		}
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	hook := f.hooks.OnChildRollupReturn
	f.mu.Unlock()

	if hook != nil {
		if err := hook(ctx, meta, op.SwarmID, op.ParentTaskName, op.ChildSwarmID, op.RollupRaw, archiveBytes, op.CodeSync); err != nil {
			log.Printf("[comlinkbridge/federation] OnChildRollupReturn(%s): %v", op.ChildSwarmID, err)
		}
	}
}

func (f *FederationBridge) buildMetaLocked(peerNum, callID, msgID string) InboundMessageContext {
	meta := InboundMessageContext{
		PeerNumber: peerNum,
		CallID:     callID,
		MsgID:      msgID,
	}
	if c := f.circuits[peerNum]; c != nil {
		if c.peerPub != nil {
			cp := *c.peerPub
			meta.PeerPub = &cp
		}
		meta.PeerPubID = c.peerPubID
		meta.ProtoVersion = c.protoVersion
	}
	return meta
}

func resetHandshakeStateLocked(c *hostCircuit) {
	c.answered = false
	c.helloVerified = false
	c.helloCallID = ""
	c.helloNonce = ""
	c.peerNonce = ""
	c.echoedPeer = false
	c.protoVersion = 0
	c.helloSentAt = time.Time{}
}

func (f *FederationBridge) handleCircuitDrop(ev Event) bool {
	f.mu.Lock()
	peerNum, ok := f.callToPeer[ev.Call]
	if !ok {
		f.mu.Unlock()
		return false
	}
	delete(f.callToPeer, ev.Call)
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return true
	}
	if c.helloTimer != nil {
		c.helloTimer.Stop()
		c.helloTimer = nil
	}
	c.callID = ""
	resetHandshakeStateLocked(c)

	hasActiveWork := len(c.streams) > 0 || len(c.queuedOutbound) > 0
	if !hasActiveWork && c.inbound {
		delete(f.circuits, peerNum)
		snap, seq := f.buildPersistSnapshotLocked()
		f.mu.Unlock()
		f.persistSnapshot(snap, seq)
		return true
	}
	if !hasActiveWork {
		c.state = CircuitClosed
		delete(f.circuits, peerNum)
		snap, seq := f.buildPersistSnapshotLocked()
		f.mu.Unlock()
		f.persistSnapshot(snap, seq)
		return true
	}

	c.state = CircuitReconnecting
	shouldRedial := !c.inbound && !f.closed && !c.redialing
	if shouldRedial {
		f.startRedialLocked(c)
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	f.persistSnapshot(snap, seq)
	return true
}

// MarkAllReconnecting transitions all active circuits to CircuitReconnecting on
// handset disconnect instead of wiping persisted circuit metadata.
func (f *FederationBridge) MarkAllReconnecting() {
	if f == nil {
		return
	}
	f.mu.Lock()
	f.callToPeer = make(map[string]string)
	for _, c := range f.circuits {
		if c.state == CircuitClosed {
			continue
		}
		if c.helloTimer != nil {
			c.helloTimer.Stop()
			c.helloTimer = nil
		}
		if c.redialCancel != nil {
			c.redialCancel()
			c.redialCancel = nil
		}
		c.redialing = false
		c.callID = ""
		resetHandshakeStateLocked(c)
		c.state = CircuitReconnecting
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	f.persistSnapshot(snap, seq)
}

// TriggerRedialAll launches exponential-backoff redial loops for every outbound
// circuit currently in CircuitReconnecting state (e.g. after daemon restart or client swap).
func (f *FederationBridge) TriggerRedialAll() {
	if f == nil {
		return
	}
	f.mu.Lock()
	if f.closed || f.client == nil {
		f.mu.Unlock()
		return
	}
	for _, c := range f.circuits {
		if c.state == CircuitReconnecting && !c.inbound && !c.redialing {
			f.startRedialLocked(c)
		}
	}
	f.mu.Unlock()
}

func (f *FederationBridge) startRedialLocked(c *hostCircuit) {
	if c.redialCancel != nil {
		c.redialCancel()
	}
	rCtx, cancel := context.WithCancel(context.Background())
	c.redialCancel = cancel
	c.redialing = true
	peerNum := c.peerNumber
	baseDelay := f.redialBaseDelay
	maxDelay := f.redialMaxDelay

	f.redialWG.Add(1)
	go func() {
		defer f.redialWG.Done()
		delay := baseDelay
		for {
			wait := jitterDuration(delay)
			timer := time.NewTimer(wait)
			select {
			case <-rCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}

			f.mu.Lock()
			if f.closed {
				f.mu.Unlock()
				return
			}
			cur := f.circuits[peerNum]
			client := f.client
			if cur == nil || cur.state != CircuitReconnecting {
				if cur != nil {
					cur.redialing = false
				}
				f.mu.Unlock()
				return
			}
			f.mu.Unlock()

			if client != nil {
				dialCtx, dCancel := context.WithTimeout(rCtx, 10*time.Second)
				online, wErr := client.Whois(dialCtx, peerNum)
				if wErr == nil && online {
					newCallID, dErr := client.Dial(dialCtx, peerNum)
					dCancel()
					if dErr == nil && newCallID != "" {
						f.mu.Lock()
						if cur := f.circuits[peerNum]; cur != nil && cur.state == CircuitReconnecting {
							resetHandshakeStateLocked(cur)
							cur.callID = newCallID
							cur.state = CircuitDialing
							cur.redialing = false
							cur.redialCancel = nil
							f.callToPeer[newCallID] = peerNum
							snap, seq := f.buildPersistSnapshotLocked()
							f.mu.Unlock()
							f.persistSnapshot(snap, seq)
							return
						} else if cur != nil {
							cur.redialing = false
							cur.redialCancel = nil
						}
						f.mu.Unlock()
						return
					}
				} else {
					dCancel()
				}
			}

			delay *= 2
			if delay > maxDelay {
				delay = maxDelay
			}
		}
	}()
}

func jitterDuration(d time.Duration) time.Duration {
	if d <= 0 {
		return time.Millisecond
	}
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return d
	}
	// Uniform jitter in [0.8x, 1.2x].
	frac := float64(binary.LittleEndian.Uint64(b[:])%401) / 1000.0 // 0.000 .. 0.400
	jittered := time.Duration(float64(d) * (0.8 + frac))
	if jittered <= 0 {
		return time.Millisecond
	}
	return jittered
}

// ReapExpiredRemoteLeases reaps active remote task dispatches that exceeded
// remoteLeaseTimeout on unrecovered/disconnected/stale circuits.
func (f *FederationBridge) ReapExpiredRemoteLeases(now time.Time) []RemoteDispatchRecord {
	if f == nil {
		return nil
	}
	if now.IsZero() {
		now = time.Now()
	}
	f.mu.Lock()
	var expired []RemoteDispatchRecord
	for key, rec := range f.activeDispatches {
		if now.Sub(rec.DispatchedAt) <= f.remoteLeaseTimeout {
			continue
		}
		c := f.circuits[rec.PeerNumber]
		if c == nil || c.state != CircuitOnline {
			expired = append(expired, *rec)
			delete(f.activeDispatches, key)
		}
	}
	hook := f.hooks.OnLeaseExpired
	var snap persistedFederationState
	var seq uint64
	if len(expired) > 0 {
		snap, seq = f.buildPersistSnapshotLocked()
	}
	f.mu.Unlock()

	if len(expired) > 0 {
		f.persistSnapshot(snap, seq)
		for _, rec := range expired {
			log.Printf("[comlinkbridge/federation] reaped unrecovered remote lease swarm=%s task=%s member=%s peer=%.16s",
				rec.SwarmID, rec.TaskName, rec.MemberName, rec.PeerNumber)
			if hook != nil {
				hook(rec)
			}
		}
	}
	return expired
}

func (f *FederationBridge) evictStaleTransfers() {
	now := time.Now()
	f.mu.Lock()
	for id, entry := range f.completedXfers {
		if now.Sub(entry.receivedAt) > DefaultTransferTTL {
			delete(f.completedXfers, id)
		}
	}
	for id, list := range f.pendingXferOps {
		var kept []pendingTransferOp
		for _, p := range list {
			if now.Sub(p.receivedAt) <= DefaultTransferTTL {
				kept = append(kept, p)
			}
		}
		if len(kept) == 0 {
			delete(f.pendingXferOps, id)
		} else {
			f.pendingXferOps[id] = kept
		}
	}
	f.mu.Unlock()
}

// ClearAll wipes all in-memory circuit bindings and cancels active redial loops
// (used on explicit Bridge.Close(), NOT on transient handset disconnects).
func (f *FederationBridge) ClearAll() {
	if f == nil {
		return
	}
	f.mu.Lock()
	for _, c := range f.circuits {
		if c.helloTimer != nil {
			c.helloTimer.Stop()
			c.helloTimer = nil
		}
		if c.redialCancel != nil {
			c.redialCancel()
			c.redialCancel = nil
		}
		c.redialing = false
	}
	f.circuits = make(map[string]*hostCircuit)
	f.callToPeer = make(map[string]string)
	f.memberToPeer = make(map[string]string)
	f.authorizedStreams = make(map[string]map[streamKey]struct{})
	f.mu.Unlock()
}

func (f *FederationBridge) buildPersistSnapshotLocked() (persistedFederationState, uint64) {
	f.stateSeq++
	seq := f.stateSeq
	snap := persistedFederationState{
		Version:     1,
		DaemonPubID: f.daemonPub.ID(),
		UpdatedAt:   time.Now().UTC(),
	}
	for _, c := range f.circuits {
		if c.state == CircuitClosed {
			continue
		}
		var persistedQueue []queuedOutbound
		for _, q := range c.queuedOutbound {
			if q.Ephemeral || q.Op == OpArtifactChunk {
				continue
			}
			persistedQueue = append(persistedQueue, q)
		}
		pc := persistedCircuit{
			PeerNumber:     c.peerNumber,
			PeerSpec:       c.peerSpec,
			ProtoVersion:   c.protoVersion,
			PeerPubID:      c.peerPubID,
			Inbound:        c.inbound,
			State:          c.state,
			QueuedOutbound: persistedQueue,
			UpdatedAt:      c.lastActivity,
		}
		for _, st := range c.streams {
			pc.Streams = append(pc.Streams, *st)
		}
		snap.Circuits = append(snap.Circuits, pc)
	}
	for _, rec := range f.activeDispatches {
		snap.ActiveDispatches = append(snap.ActiveDispatches, *rec)
	}
	return snap, seq
}

func (f *FederationBridge) persistSnapshot(snap persistedFederationState, seq uint64) {
	f.mu.Lock()
	path := f.statePath
	f.mu.Unlock()
	if path == "" {
		return
	}
	f.persistMu.Lock()
	defer f.persistMu.Unlock()
	if seq < f.lastPersistedSeq {
		return
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		log.Printf("[comlinkbridge/federation] mkdir state dir failed: %v", err)
		return
	}
	raw, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", path, os.Getpid(), fedPersistTmpSeq.Add(1))
	fp, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		log.Printf("[comlinkbridge/federation] write state tmp failed: %v", err)
		return
	}
	if _, err := fp.Write(raw); err != nil {
		_ = fp.Close()
		_ = os.Remove(tmp)
		return
	}
	if err := fp.Sync(); err != nil {
		_ = fp.Close()
		_ = os.Remove(tmp)
		return
	}
	if err := fp.Close(); err != nil {
		_ = os.Remove(tmp)
		return
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		log.Printf("[comlinkbridge/federation] rename state file failed: %v", err)
		return
	}
	f.lastPersistedSeq = seq
}

// LoadState restores persisted daemon-wide hostCircuits, authorizedStreams, queued outbound
// frames, and active remote dispatch records from <dataDir>/comlink_federation.json.
func (f *FederationBridge) LoadState() error {
	f.mu.Lock()
	path := f.statePath
	f.mu.Unlock()
	if path == "" {
		return nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var snap persistedFederationState
	if err := json.Unmarshal(raw, &snap); err != nil {
		return fmt.Errorf("decode %s: %w", path, err)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	for _, pc := range snap.Circuits {
		if !numberBase36Regex.MatchString(pc.PeerNumber) {
			continue
		}
		if _, exists := f.circuits[pc.PeerNumber]; exists {
			continue
		}
		c := &hostCircuit{
			peerNumber:     pc.PeerNumber,
			peerSpec:       pc.PeerSpec,
			state:          CircuitReconnecting,
			inbound:        pc.Inbound,
			protoVersion:   pc.ProtoVersion,
			peerPubID:      pc.PeerPubID,
			streams:        make(map[streamKey]*virtualStream, len(pc.Streams)),
			queuedOutbound: append([]queuedOutbound(nil), pc.QueuedOutbound...),
			protocols:      make(map[string]string),
			lastActivity:   pc.UpdatedAt,
		}
		for i := range pc.Streams {
			st := pc.Streams[i]
			norm := normalizeMember(st.MemberName)
			st.MemberName = norm
			sk := streamKey{SwarmID: st.SwarmID, MemberName: norm}
			c.streams[sk] = &st
			if f.authorizedStreams[pc.PeerNumber] == nil {
				f.authorizedStreams[pc.PeerNumber] = make(map[streamKey]struct{})
			}
			f.authorizedStreams[pc.PeerNumber][sk] = struct{}{}
			f.memberToPeer[memberKey(st.SwarmID, norm)] = pc.PeerNumber
		}
		f.circuits[pc.PeerNumber] = c
	}
	for i := range snap.ActiveDispatches {
		rec := snap.ActiveDispatches[i]
		key := dispatchKey(rec.SwarmID, rec.TaskName, rec.MemberName)
		if _, exists := f.activeDispatches[key]; !exists {
			cp := rec
			f.activeDispatches[key] = &cp
		}
	}
	return nil
}
