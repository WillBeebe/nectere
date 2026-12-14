package comlinkbridge

import (
	"container/list"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/WillBeebe/nectere/internal/compute"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/swarm/state"
	statebackend "github.com/WillBeebe/nectere/internal/swarm/state/backend"
	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	ComlinkProtoV1         = 1
	ComlinkProtoV2         = 2
	ComlinkProtoV3         = 3
	NexumProtocolVersion   = "v3.0.0"
	ComlinkAgreementV2     = "comlink-agreement-v2"
	ComlinkAgreementV3     = "comlink-agreement-v3"
	ComlinkCapROCommitSync = "comlink/ro-commit-sync-v1"
	ComlinkCapPacketMesh   = "packet_mesh"
	ComlinkCapMidTaskTaper = "comlink/mid-task-taper-v1"

	defaultSyncedCommitTTL = 15 * time.Minute
	defaultBundleCacheTTL  = 2 * time.Minute
	maxSyncedCommitEntries = 512
	maxBundleCacheEntries  = 32

	EnvAllowedParents                = "NECTERE_COMLINK_ALLOWED_PARENTS"
	EnvAllowedWorkers                = "NECTERE_COMLINK_ALLOWED_WORKERS"
	FederationStateFilename          = "comlink_federation.json"
	FederationDaemonKeyFilename      = "comlink_daemon.key"
	DefaultHelloTimeout              = 2 * time.Second
	DefaultHeartbeatInterval         = 15 * time.Second
	DefaultWorkspaceAnnounceInterval = 30 * time.Second
	DefaultRemoteLeaseTimeout        = 5 * time.Minute
	DefaultMsgIDCacheMax             = 65536
	DefaultMsgIDCacheTTL             = 15 * time.Minute
	DefaultRedialBaseDelay           = 1 * time.Second
	DefaultRedialMaxDelay            = 5 * time.Minute
	MaxQueuedOutboundPerCircuit      = 512
	MaxQueuedChunksPerCircuit        = 1024

	helloSignDomain        = "nectere/comlink-hello/v2"
	workspaceMsgSignDomain = "nectere/workspace-msg/v1"

	// Expanded v2 wire protocol verbs (Plan Track 3.6 + Peer Workspace Bus §4).
	OpHostHello           = "host_hello"
	OpHostHeartbeat       = "host_heartbeat"
	OpHostCapacity        = "host_capacity"
	OpRepoSyncProbe       = "repo_sync_probe"
	OpRepoSyncHeads       = "repo_sync_heads"
	OpTaskDispatch        = "task_dispatch"
	OpReviewRequest       = "review_request"
	OpTaskCancel          = "task_cancel"
	OpTaskProgress        = "task_progress"
	OpMidTaskTaper        = "mid_task_taper"
	OpMidTaskTaperAck     = "mid_task_taper_ack"
	OpWorkReport          = "work_report"
	OpWitnessReview       = "witness_review"
	OpAccordVoteRequest   = "accord_vote_request"
	OpAccordVoteSubmit    = "accord_vote_submit"
	OpBoardDelta          = "board_delta"
	OpBlackboardPromote   = "blackboard_promote"
	OpChildSwarmDispatch  = "child_swarm_dispatch"
	OpChildSwarmPrune     = "child_swarm_prune"
	OpChildRollupReturn   = "child_rollup_return"
	OpArtifactChunk       = "artifact_chunk"
	OpArtifactAck         = "artifact_ack"
	OpBackpressure        = "backpressure"
	OpWorkspaceAnnounce   = "workspace_announce"
	OpWorkspaceLeaseDelta = "workspace_lease_delta"
	OpWorkspaceMessage    = "workspace_message"
	OpWorkspaceBlackboard = "workspace_blackboard"
	OpWorkspaceDigest     = "workspace_digest"
	OpWorkspaceDigestReq  = "workspace_digest_req"
	OpCustodyApply        = "custody_apply"
	OpCustodyApplyReply   = "custody_apply_reply"
	OpCustodyStatus       = "custody_status"
	OpCustodyStatusReply  = "custody_status_reply"

	// EnvComlinkDualLane enables an optional second Comlink callID per peer circuit
	// dedicated to bulk OpArtifactChunk / OpArtifactAck frames (up to 64 peers per 128-call handset).
	EnvComlinkDualLane = "NECTERE_COMLINK_DUAL_LANE"
	// EnvHostRoleHint sets the advertised HostCapacity.RoleHint ("general", "worker", "verifier_farm", "edge").
	EnvHostRoleHint = "NECTERE_HOST_ROLE_HINT"
	// EnvComlinkAuthProbeCmd optionally configures a local-only executable probe command
	// used during HostCapacity construction to populate AuthOK/AuthCheckedAt/AuthExpiresAt.
	// Output is parsed solely for status/expiry metadata and is never logged or relayed.
	EnvComlinkAuthProbeCmd = "NECTERE_COMLINK_AUTH_PROBE_CMD"
)

// IsDecisionEvalOp reports whether op is one of the Track 4 cross-host decision
// evaluation wire ops (OpDecisionEval / OpDecisionEvalResp).
func IsDecisionEvalOp(op string) bool {
	return op == OpDecisionEval || op == OpDecisionEvalResp
}

// IsKnownFederationOp reports whether op is a registered Comlink wire op across
// core execution, workspace bus, packet mesh, custody, remote control (Track 2),
// or remote decision evaluation (Track 4).
func IsKnownFederationOp(op string) bool {
	switch op {
	case OpHostHello,
		OpHostHeartbeat,
		OpHostCapacity,
		OpRepoSyncProbe,
		OpRepoSyncHeads,
		OpTaskDispatch,
		OpTaskDispatchBatch,
		OpReviewRequest,
		OpTaskCancel,
		OpTaskProgress,
		OpMidTaskTaper,
		OpMidTaskTaperAck,
		OpWorkReport,
		OpWitnessReview,
		OpAccordVoteRequest,
		OpAccordVoteSubmit,
		OpBoardDelta,
		OpBlackboardPromote,
		OpChildSwarmDispatch,
		OpChildSwarmPrune,
		OpChildRollupReturn,
		OpArtifactChunk,
		OpArtifactAck,
		OpBackpressure,
		OpWorkspaceAnnounce,
		OpWorkspaceLeaseDelta,
		OpWorkspaceMessage,
		OpWorkspaceBlackboard,
		OpWorkspaceDigest,
		OpWorkspaceDigestReq,
		OpCustodyApply,
		OpCustodyApplyReply,
		OpCustodyStatus,
		OpCustodyStatusReply:
		return true
	default:
		return IsRemoteControlOp(op) || IsDecisionEvalOp(op) || IsComputeOp(op) || IsFabricaOp(op) || IsPacketOp(op)
	}
}

func parseEnvTruthy(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func comlinkDualLaneFromEnv() bool {
	return parseEnvTruthy(os.Getenv(EnvComlinkDualLane))
}

// DefaultFederationCapabilities returns the canonical Nexum v3.0.0 and Comlink
// agreement capability identifiers advertised by this host on federation handshakes.
func DefaultFederationCapabilities() []string {
	return []string{
		"nexum/" + NexumProtocolVersion,
		ComlinkAgreementV3,
		ComlinkAgreementV2,
		ComlinkCapROCommitSync,
		ComlinkCapDataLanes,
		ComlinkCapTaskBatch,
		ComlinkCapMidTaskTaper,
	}
}

func capabilitySliceContains(caps []string, want string) bool {
	for _, capTag := range caps {
		if capTag == want {
			return true
		}
	}
	return false
}

func mergeCapabilities(primary []string, secondary []string) []string {
	if len(primary) == 0 && len(secondary) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(primary)+len(secondary))
	out := make([]string, 0, len(primary)+len(secondary))
	for _, list := range [][]string{primary, secondary} {
		for _, tag := range list {
			trimmed := strings.TrimSpace(tag)
			if trimmed == "" {
				continue
			}
			if _, ok := seen[trimmed]; ok {
				continue
			}
			seen[trimmed] = struct{}{}
			out = append(out, trimmed)
		}
	}
	return out
}

var (
	// ErrV1MultiplexUnsupported is returned when attempting to multiplex >1 virtual
	// member stream onto a peer circuit pinned to legacy protocol v1.
	ErrV1MultiplexUnsupported = errors.New("comlinkbridge: cannot multiplex >1 member onto protocol v1 circuit")
	// ErrRemoteParentUnsupported is returned when a v2-only parent/blackboard/child-swarm
	// operation targets a peer pinned to protocol v1. Shares sentinel identity with swarm.ErrRemoteParentUnsupported.
	ErrRemoteParentUnsupported = swarm.ErrRemoteParentUnsupported
	// ErrPeerNotAllowed is returned when an inbound peer is absent from NECTERE_COMLINK_ALLOWED_PARENTS.
	ErrPeerNotAllowed = errors.New("comlinkbridge: peer not in NECTERE_COMLINK_ALLOWED_PARENTS allowlist")
	// ErrWorkspacePeerNotAllowed is returned when a peer is absent from NECTERE_COMLINK_WORKSPACE_PEERS.
	ErrWorkspacePeerNotAllowed = errors.New("comlinkbridge: peer not in NECTERE_COMLINK_WORKSPACE_PEERS allowlist")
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

// remoteReviewOverflowArchiver is an optional capability interface satisfied by
// *swarm.Manager. It stores the complete text of a remote witness assessment that
// exceeds Nexum's 4096-byte review cap in the swarm's content-addressed ArtifactStore
// and returns its SHA-256 hex digest, so the truncated inline review can reference a
// durable copy (readable with nex_artifact_read digests=[...]).
type remoteReviewOverflowArchiver interface {
	ArchiveRemoteReviewOverflow(swarmID, fullAssessment string) (digest string, err error)
}

// swarmSnapshotGetter is an optional capability interface satisfied by *swarm.Manager
// (and omitted safely by minimal mock SwarmFederationAPI implementations in tests)
// to fetch parent swarm workspace URIs and default permission policy during dispatch.
type swarmSnapshotGetter interface {
	GetSwarm(swarmID string) (*swarm.SwarmSnapshot, bool)
}

// remoteWorkReportAuthorizer is satisfied by *swarm.Manager to enforce authoritative
// fail-closed swarm/member/lease/assignee/read-only/generation verification strictly
// BEFORE OnWorkReportCodeSync can apply remote code into the parent repository.
type remoteWorkReportAuthorizer interface {
	AuthorizeRemoteWorkReportCodeSync(swarmID, memberName, taskName string, wireGen uint64) (canonicalTask string, liveGen uint64, err error)
}

// remoteWorkReportGenSubmitter is satisfied by *swarm.Manager to atomically fence
// SubmitRemoteWorkReport against expectedGeneration under liveSwarm.mu.
type remoteWorkReportGenSubmitter interface {
	SubmitRemoteWorkReportForGeneration(swarmID, memberName, taskName, content, summary, slot string, outcome nex.WorkOutcome, att *nex.ExecutionAttestation, expectedGeneration uint64) (*swarm.TaskRecord, error)
}

// HostCapacity advertises a remote Nectere host daemon's live worker slots,
// per-family quota health, live token deltas, and git_ref capability via host_hello
// and 15s host_heartbeat pings (intentionally excluding repo tips).
type HostCapacity struct {
	MaxLocalWorkers           int               `json:"max_local_workers"`
	ActiveWorkers             int               `json:"active_workers"`
	ActiveSwarms              int               `json:"active_swarms,omitempty"`
	FreeSlots                 int               `json:"free_slots"`
	RSSBytes                  uint64            `json:"rss_bytes,omitempty"`
	WakeP95Ms                 int64             `json:"wake_p95_ms,omitempty"`
	FamilyQuotaPct            map[string]int    `json:"family_quota_pct,omitempty"`
	BucketQuotaPct            map[string]int    `json:"bucket_quota_pct,omitempty"`
	RoleHint                  string            `json:"role_hint,omitempty"`
	Models                    []string          `json:"models,omitempty"`
	TokenUsage                map[string]uint64 `json:"token_usage,omitempty"`
	SupportsGitRefRemote      bool              `json:"supports_git_ref_remote,omitempty"`
	NexumVersion              string            `json:"nexum_version,omitempty"`
	AgreementProtocol         string            `json:"agreement_protocol,omitempty"`
	Capabilities              []string          `json:"capabilities,omitempty"`
	HostKinds                 []string          `json:"host_kinds,omitempty"`
	RTTMs                     int64             `json:"rtt_ms,omitempty"`
	UpdatedAt                 time.Time         `json:"updated_at,omitempty"`
	HostLabel                 string            `json:"host_label,omitempty"`
	AcceptsSelf               bool              `json:"accepts_self,omitempty"`
	DualLaneReady             bool              `json:"dual_lane_ready,omitempty"`
	CPUCores                  int               `json:"cpu_cores,omitempty"`
	Load1mMilli               int64             `json:"load_1m_milli,omitempty"`
	CPUIdlePct                int               `json:"cpu_idle_pct,omitempty"`
	CPUPressureSomeAvg10Milli int64             `json:"cpu_psi_avg10_milli,omitempty"`
	MemTotalBytes             uint64            `json:"mem_total_bytes,omitempty"`
	MemAvailBytes             uint64            `json:"mem_avail_bytes,omitempty"`
	SwapUsedBytes             uint64            `json:"swap_used_bytes,omitempty"`
	DiskFreeBytes             uint64            `json:"disk_free_bytes,omitempty"`
	InboundActive             int               `json:"inbound_active,omitempty"`
	InboundMax                int               `json:"inbound_max,omitempty"`
	WarmRepoFingerprints      []string          `json:"warm_repo_fps,omitempty"`
	GoCacheWarm               bool              `json:"gocache_warm,omitempty"`
	AvailableTools            []string          `json:"available_tools,omitempty"`
	ComputeQuote              *compute.Quote    `json:"compute_quote,omitempty"`
	AuthExpiresAt             time.Time         `json:"auth_expires_at,omitempty,omitzero"`
	AuthCheckedAt             time.Time         `json:"auth_checked_at,omitempty,omitzero"`
	AuthOK                    bool              `json:"auth_ok,omitempty"`
}

// AuthProbeFunc performs a local-only authentication health check and returns
// whether local inference auth is healthy along with an optional expiry timestamp.
// Implementations must never log, return, or relay credential bytes or tokens.
type AuthProbeFunc func() (ok bool, expiresAt time.Time)

func cloneHostCapacity(c HostCapacity) HostCapacity {
	out := c
	if len(c.FamilyQuotaPct) > 0 {
		out.FamilyQuotaPct = make(map[string]int, len(c.FamilyQuotaPct))
		for k, v := range c.FamilyQuotaPct {
			out.FamilyQuotaPct[k] = v
		}
	}
	if len(c.BucketQuotaPct) > 0 {
		out.BucketQuotaPct = make(map[string]int, len(c.BucketQuotaPct))
		for k, v := range c.BucketQuotaPct {
			out.BucketQuotaPct[k] = v
		}
	}
	if len(c.Models) > 0 {
		out.Models = append([]string(nil), c.Models...)
	}
	if len(c.Capabilities) > 0 {
		out.Capabilities = append([]string(nil), c.Capabilities...)
	}
	if len(c.HostKinds) > 0 {
		out.HostKinds = append([]string(nil), c.HostKinds...)
	}
	if len(c.WarmRepoFingerprints) > 0 {
		out.WarmRepoFingerprints = append([]string(nil), c.WarmRepoFingerprints...)
	}
	if len(c.AvailableTools) > 0 {
		out.AvailableTools = append([]string(nil), c.AvailableTools...)
	}
	if len(c.TokenUsage) > 0 {
		out.TokenUsage = make(map[string]uint64, len(c.TokenUsage))
		for k, v := range c.TokenUsage {
			out.TokenUsage[k] = v
		}
	}
	if c.ComputeQuote != nil {
		q := *c.ComputeQuote
		out.ComputeQuote = &q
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
	Generation   uint64    `json:"generation,omitempty"`
	PeerNumber   string    `json:"peer_number"`
	DispatchedAt time.Time `json:"dispatched_at"`
}

type hostCircuit struct {
	peerNumber                 string
	peerSpec                   string
	callID                     string
	bulkCallID                 string // optional secondary lane dedicated to OpArtifactChunk / OpArtifactAck when DualLane is enabled
	bulkInbound                bool   // true when bulkCallID was accepted from an inbound ring
	bulkAnswered               bool   // true once bulkCallID has been answered (inbound Answer() or outbound "answer" event)
	bulkConfirmed              bool   // true once bulk traffic (OpArtifactChunk / OpArtifactAck) arrived on bulkCallID
	bulkDialing                bool
	bulkDialDone               chan struct{}
	bulkAnswerCh               chan struct{} // closed when outbound bulkCallID receives "answer" or is cleared
	earlyBulkAnswerCallID      string        // records early "answer" callID arriving before EnsureDualLaneBulkCall binds bulkCallID
	bulkDropAt                 time.Time     // cooldown marker after bulk lane drop/dial error so SendTransfer avoids immediate redial loops
	dataLanes                  []*dataLane
	dataLaneByCall             map[string]*dataLane
	pendingInboundLanes        map[string]time.Time
	earlyDataAnswers           map[string]bool
	dataDialing                bool
	dataDropAt                 time.Time
	dialing                    bool
	dialDone                   chan struct{}
	peerHelloSeen              bool     // true once a signed v2/v3 OpHostHello was verified on this circuit
	peerDualLane               bool     // peer advertised DualLane=true in its signed OpHostHello
	peerAcceptsSelf            bool     // explicit bilateral allowlist bit advertised by peer in OpHostHello / heartbeat
	peerAcceptsSelfKnown       bool     // true once peer explicitly reported AcceptsSelf in wire frame
	hasCapacitySample          bool     // true once initial capacity sample seeded EMA smoothing
	peerNexumVersion           string   // advertised peer Nexum version (e.g. v3.0.0)
	peerAgreementProtocol      string   // advertised peer agreement protocol (e.g. comlink-agreement-v3)
	peerCapabilities           []string // advertised peer capability tags
	state                      CircuitState
	inbound                    bool
	answered                   bool
	protoVersion               int // 0 = handshaking, 1 = legacy v1 (max 1 stream), 2 = multiplexed v2
	peerPub                    *nex.Public
	peerPubID                  string
	helloCallID                string
	helloNonce                 string
	peerNonce                  string
	echoedPeer                 bool
	helloVerified              bool
	helloSentAt                time.Time
	helloTimer                 *time.Timer
	capacity                   HostCapacity
	computeQuoteUpdatedAt      time.Time
	lastComputeCapAdvertisedAt time.Time
	boundClient                *Client
	streams                    map[streamKey]*virtualStream
	queuedOutbound             []queuedOutbound
	transferSem                chan struct{}     // per-peer cap on concurrent outbound SendTransfer loops
	seenArtifactAck            atomic.Bool       // true once peer has sent at least one OpArtifactAck (enables ACK-paced release)
	protocols                  map[string]string // comlink agreement_id -> taskName
	lastActivity               time.Time
	lastHeartbeat              time.Time
	disconnectedAt             time.Time
	lastDropReason             string
	redialCancel               context.CancelFunc
	redialing                  bool
}

// remoteOpMessage is the v2 Comlink JSON frame envelope.
// DelegationGrantRaw, RollupRaw, BlackboardSeedRaw, and BlackboardEntryRaw remain
// json.RawMessage in Wave 1 so comlinkbridge compiles cleanly independent of Wave 2
// swarm structs; Wave 3 (t7b) binds concrete *swarm types via FederationHooks.
type remoteOpMessage struct {
	NectereOp    string                    `json:"nectere_op"`
	ProtoVersion int                       `json:"nectere_proto,omitempty"`
	MsgID        string                    `json:"msg_id,omitempty"`
	OperationID  string                    `json:"operation_id,omitempty"`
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
	Brief              string   `json:"brief,omitempty"`
	Agent              string   `json:"agent,omitempty"`
	ModelRequested     string   `json:"model_requested,omitempty"`
	ModelEnum          string   `json:"model_enum,omitempty"`
	ModelLabel         string   `json:"model_label,omitempty"`
	CostTier           string   `json:"cost_tier,omitempty"`
	PermissionPolicy   string   `json:"permission_policy,omitempty"`
	WorkspaceURIs      []string `json:"workspace_uris,omitempty"`
	OwnedPaths         []string `json:"owned_paths,omitempty"`
	ReadPaths          []string `json:"read_paths,omitempty"`
	ReadOnly           bool     `json:"read_only,omitempty"`
	ReworkNotes        string   `json:"rework_notes,omitempty"`
	ConvID             string   `json:"conv_id,omitempty"`
	Dissenter          string   `json:"dissenter,omitempty"`

	// Signed host_hello challenge & heartbeat/capacity fields
	DaemonPub         *nex.Public       `json:"daemon_pub,omitempty"`
	HelloNonce        string            `json:"hello_nonce,omitempty"`
	EchoNonce         string            `json:"echo_nonce,omitempty"`
	HelloSig          []byte            `json:"hello_sig,omitempty"`
	TargetNumber      string            `json:"target_number,omitempty"`
	Capacity          *HostCapacity     `json:"capacity,omitempty"`
	NexumVersion      string            `json:"nexum_version,omitempty"`
	AgreementProtocol string            `json:"agreement_protocol,omitempty"`
	Capabilities      []string          `json:"capabilities,omitempty"`
	SentAtUnixMs      int64             `json:"sent_at_unix_ms,omitempty"`
	LaneKind          string            `json:"lane_kind,omitempty"`
	LaneIndex         int               `json:"lane_index,omitempty"`
	BatchOps          []remoteOpMessage `json:"batch_ops,omitempty"`
	EchoSentAtUnixMs  int64             `json:"echo_sent_at_unix_ms,omitempty"`
	HeartbeatAck      bool              `json:"heartbeat_ack,omitempty"`
	DualLane          bool              `json:"dual_lane,omitempty"`
	AcceptsSelf       *bool             `json:"accepts_self,omitempty"`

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
	CodeSync        *CodeSyncSpec        `json:"code_sync,omitempty"`
	CodeSyncSHA256  string               `json:"code_sync_sha256,omitempty"`
	CodeSyncs       []CodeSyncSpec       `json:"code_syncs,omitempty"`
	CodeSyncSHA256s map[string]string    `json:"code_sync_sha256s,omitempty"`
	Chunk           *ChunkFrame          `json:"chunk,omitempty"`
	Ack             *ChunkAck            `json:"ack,omitempty"`
	QueueDepth      int                  `json:"queue_depth,omitempty"`
	Dropped         uint64               `json:"dropped,omitempty"`
	BoardDelta      json.RawMessage      `json:"board_delta,omitempty"`
	TokenUsage      map[string]uint64    `json:"token_usage,omitempty"`
	UsageDetail     *lsclient.TokenUsage `json:"usage_detail,omitempty"`
	TaskProgress    *RemoteTaskProgress  `json:"task_progress,omitempty"`
	MidTaskTaper    *MidTaskTaperRequest `json:"mid_task_taper,omitempty"`
	MidTaskTaperAck *MidTaskTaperAck     `json:"mid_task_taper_ack,omitempty"`

	// Peer Workspace Bus mesh envelopes (v2 only; strictly authorized by NECTERE_COMLINK_WORKSPACE_PEERS)
	WorkspaceAnnounceRaw   json.RawMessage   `json:"workspace_announce_raw,omitempty"`
	WorkspaceLeaseDeltaRaw json.RawMessage   `json:"workspace_lease_delta_raw,omitempty"`
	WorkspaceEventRaw      json.RawMessage   `json:"workspace_event_raw,omitempty"`
	RequestFullSync        bool              `json:"request_full_sync,omitempty"`
	WorkspaceDigests       map[string]string `json:"workspace_digests,omitempty"`
	WorkspacePrefixes      []string          `json:"workspace_prefixes,omitempty"`

	// External custody RPC envelopes (OpCustodyApply / OpCustodyStatus)
	CustodyRequestID string          `json:"custody_request_id,omitempty"`
	CustodyPayload   json.RawMessage `json:"custody_payload,omitempty"`

	// Track 3 verified packet_mesh artifact handoff reference (PacketKindWork / PacketKindReview / PacketKindBundle / PacketKindReplLog)
	ArtifactPacketRef *RemoteArtifactPacketRef `json:"artifact_packet_ref,omitempty"`
}

type signedWorkspaceEventPayload struct {
	OriginMsgID     string                      `json:"origin_msg_id"`
	OriginPubID     string                      `json:"origin_pub_id"`
	RepoFingerprint string                      `json:"repo_fingerprint"`
	Kind            string                      `json:"kind"`
	Intent          string                      `json:"intent,omitempty"`
	Title           string                      `json:"title,omitempty"`
	Status          string                      `json:"status,omitempty"`
	SupersedesID    string                      `json:"supersedes_id,omitempty"`
	ID              string                      `json:"id,omitempty"`
	FromSession     string                      `json:"from_session"`
	FromLabel       string                      `json:"from_label,omitempty"`
	ToSession       string                      `json:"to_session,omitempty"`
	ToMember        string                      `json:"to_member,omitempty"`
	ThreadID        string                      `json:"thread_id,omitempty"`
	TTLHops         int                         `json:"ttl_hops,omitempty"`
	Silent          bool                        `json:"silent,omitempty"`
	Paths           []string                    `json:"paths,omitempty"`
	Body            string                      `json:"body"`
	Branch          string                      `json:"branch,omitempty"`
	CommitSHA       string                      `json:"commit_sha,omitempty"`
	ArtifactRef     *swarm.WorkspaceArtifactRef `json:"artifact_ref,omitempty"`
	TimestampUTC    string                      `json:"timestamp_utc,omitempty"`
}

func canonicalWorkspaceEventPayload(ev swarm.WorkspaceEvent) signedWorkspaceEventPayload {
	var paths []string
	if len(ev.Paths) > 0 {
		paths = append([]string(nil), ev.Paths...)
	}
	ts := ""
	if !ev.Timestamp.IsZero() {
		ts = ev.Timestamp.UTC().Format(time.RFC3339Nano)
	}
	var artRef *swarm.WorkspaceArtifactRef
	if ev.ArtifactRef != nil {
		cp := *ev.ArtifactRef
		artRef = &cp
	}
	return signedWorkspaceEventPayload{
		OriginMsgID:     ev.OriginMsgID,
		OriginPubID:     ev.OriginPubID,
		RepoFingerprint: ev.RepoFingerprint,
		Kind:            ev.Kind,
		Intent:          ev.Intent,
		Title:           ev.Title,
		Status:          ev.Status,
		SupersedesID:    ev.SupersedesID,
		ID:              ev.ID,
		FromSession:     ev.FromSession,
		FromLabel:       ev.FromLabel,
		ToSession:       ev.ToSession,
		ToMember:        ev.ToMember,
		ThreadID:        ev.ThreadID,
		TTLHops:         ev.TTLHops,
		Silent:          ev.Silent,
		Paths:           paths,
		Body:            ev.Body,
		Branch:          ev.Branch,
		CommitSHA:       ev.CommitSHA,
		ArtifactRef:     artRef,
		TimestampUTC:    ts,
	}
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
	PeerNumber         string
	PeerPub            *nex.Public
	PeerPubID          string
	CallID             string
	ProtoVersion       int
	MsgID              string
	ChildSwarmID       string
	ProofArchiveSHA256 string
}

// FederationHooks exposes clean raw-JSON callbacks on FederationBridge for
// Wave-3 InboundDaemonHandler wiring (t7b_comlink_daemon_wiring).
type FederationHooks struct {
	OnTaskDispatch           func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnReviewRequest          func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnTaskCancel             func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnTaskProgress           func(ctx context.Context, meta InboundMessageContext, progress RemoteTaskProgress)
	OnMidTaskTaper           func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnWorkReportCodeSync     func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, taskName string, gen int, codeSync *CodeSyncSpec) error
	OnChildSwarmDispatch     func(ctx context.Context, meta InboundMessageContext, swarmID, parentTaskName, childSwarmID string, grantRaw, blackboardSeedRaw json.RawMessage, codeSync *CodeSyncSpec) error
	OnChildSwarmPrune        func(ctx context.Context, meta InboundMessageContext, swarmID, childSwarmID, reason string) error
	OnChildRollupReturn      func(ctx context.Context, meta InboundMessageContext, swarmID, parentTaskName, childSwarmID string, rollupRaw json.RawMessage, proofArchive []byte, codeSync *CodeSyncSpec) error
	OnBlackboardPromote      func(ctx context.Context, meta InboundMessageContext, swarmID string, entryRaw json.RawMessage) error
	OnAccordVoteRequest      func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, gateID string, payload json.RawMessage) error
	OnAccordVoteSubmit       func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, gateID, optionID, rationale string, payload json.RawMessage) error
	OnBoardDelta             func(ctx context.Context, meta InboundMessageContext, swarmID string, deltaRaw json.RawMessage) error
	OnHostCapacity           func(ctx context.Context, peerNumber string, cap HostCapacity)
	OnRemoteTokenUsage       func(ctx context.Context, meta InboundMessageContext, swarmID, memberName string, tokenUsage map[string]uint64)
	OnRemoteTokenUsageDetail func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, taskName string, generation uint64, usage lsclient.TokenUsage)
	OnRepoSyncProbe          func(ctx context.Context, peerNumber, repoFingerprint string) ([]string, error)
	OnRepoSyncProbeWithURIs  func(ctx context.Context, peerNumber, repoFingerprint string, workspaceURIs []string) ([]string, error)
	OnTransferComplete       func(ctx context.Context, peerNumber, transferID, kind, sha256Hex string, data []byte)
	OnBackpressure           func(ctx context.Context, peerNumber string, queueDepth int, dropped uint64)
	OnLeaseExpired           func(rec RemoteDispatchRecord)
	OnWorkspaceAnnounce      func(ctx context.Context, meta InboundMessageContext, announce swarm.RemoteWorkspaceAnnounce) (needFullSync bool)
	OnWorkspaceLeaseDelta    func(ctx context.Context, meta InboundMessageContext, delta swarm.RemoteWorkspaceLeaseDelta) (needFullSync bool)
	OnWorkspaceMessage       func(ctx context.Context, meta InboundMessageContext, ev swarm.WorkspaceEvent) error
	OnWorkspaceBlackboard    func(ctx context.Context, meta InboundMessageContext, ev swarm.WorkspaceEvent) error
	OnWorkspacePeerOnline    func(ctx context.Context, peerNumber, peerPubID string)
	OnWorkspacePeerOffline   func(peerNumber string)
	OnPeerProfile            func(ctx context.Context, peerNumber string, profile IntroductionProfile, verified bool)
}

// FederationOptions configures optional FederationBridge v2 behavior.
type FederationOptions struct {
	DataDir                   string
	SelfNumber                string
	AllowedParentsRaw         string        // defaults to os.Getenv(NECTERE_COMLINK_ALLOWED_PARENTS)
	AllowedWorkersRaw         string        // defaults to os.Getenv(NECTERE_COMLINK_ALLOWED_WORKERS)
	WorkspacePeersRaw         string        // parsed strictly disjoint from AllowedParentsRaw
	HostLabel                 string        // defaults to NECTERE_HOST_LABEL or short os.Hostname()
	DaemonIdentity            *nex.Identity // auto-generated when nil
	HelloTimeout              time.Duration // default 2s
	HeartbeatInterval         time.Duration // default 15s
	WorkspaceAnnounceInterval time.Duration // default 30s
	RemoteLeaseTimeout        time.Duration // default 5m
	MsgIDCacheMax             int           // default 65536
	MsgIDCacheTTL             time.Duration // default 15m
	RedialBaseDelay           time.Duration // default 1s
	RedialMaxDelay            time.Duration // default 30s
	MaxTransferBytes          int64         // default NECTERE_COMLINK_MAX_TRANSFER_MB (32 MiB)
	ChunkTempDir              string
	StoreBackend              string        // "sqlite" (default) or "json" (defaults to NECTERE_FEDERATION_STORE)
	DualLane                  bool          // opt-in secondary bulk callID per peer (or NECTERE_COMLINK_DUAL_LANE=true)
	DataLaneCount             int           // optional striped secondary data callIDs per peer (0 disables in unit tests; Start wires DataLanesFromEnv())
	TaskBatchWindow           time.Duration // optional micro-batch coalescing window for OpTaskDispatchBatch (0 disables in unit tests; Start wires TaskBatchWindowFromEnv())
	AutoCheckpointWorkspace   bool          // opt-in workspace dirty snapshot (ScopedPaths=["."], never mutates HEAD)
	MaxCalls                  int           // negotiated handset max_calls (1..128, defaults to DefaultMaxCalls)
	LocalCapacityFn           func() HostCapacity
	Hooks                     FederationHooks
}

// ParseAllowedParents parses NECTERE_COMLINK_ALLOWED_PARENTS:
// comma-separated "<peerBase36>" or "<peerBase36>=<rootPubID>" entries.
// Empty input returns an empty map (fail-closed default).
func ParseAllowedParents(raw string) (map[string]string, error) {
	return parsePeerAllowlist(raw, EnvAllowedParents)
}

// ParseAllowedWorkers parses NECTERE_COMLINK_ALLOWED_WORKERS:
// comma-separated "<peerBase36>" or "<peerBase36>=<pubID>" entries for outbound compute workers.
func ParseAllowedWorkers(raw string) (map[string]string, error) {
	return parsePeerAllowlist(raw, EnvAllowedWorkers)
}

func parsePeerAllowlist(raw, envName string) (map[string]string, error) {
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
				return nil, fmt.Errorf("invalid Ed25519 key pin %q for peer %q in %s (want 64 lowercase hex)", pubPin, peerNum, envName)
			}
		}
		if !numberBase36Regex.MatchString(peerNum) {
			return nil, fmt.Errorf("invalid Comlink peer number %q in %s (want 128-char base36)", peerNum, envName)
		}
		out[peerNum] = pubPin
	}
	return out, nil
}

// ParseAllowedRootPubs parses NECTERE_COMLINK_ALLOWED_ROOT_PUBS:
// comma-separated "<peerBase36>=<rootAuthorityPubID64Hex>" entries.
func ParseAllowedRootPubs(raw string) (map[string]string, error) {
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
		idx := strings.IndexByte(entry, '=')
		if idx <= 0 {
			return nil, fmt.Errorf("invalid entry %q in %s (want <peerBase36>=<64hexRootPub>)", entry, EnvAllowedRootPubs)
		}
		peerNum := strings.TrimSpace(entry[:idx])
		rootPin := strings.ToLower(strings.TrimSpace(entry[idx+1:]))
		if !numberBase36Regex.MatchString(peerNum) {
			return nil, fmt.Errorf("invalid Comlink peer number %q in %s (want 128-char base36)", peerNum, EnvAllowedRootPubs)
		}
		if !sha256HexRegex.MatchString(rootPin) {
			return nil, fmt.Errorf("invalid Ed25519 root authority pin %q for peer %q in %s (want 64 lowercase hex)", rootPin, peerNum, EnvAllowedRootPubs)
		}
		out[peerNum] = rootPin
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
	memberName string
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

// RemoteChildRecord tracks an active or completed federated child swarm in
// daemon-wide persistence (<dataDir>/comlink_federation.json, NOT per-swarm nexum.db).
type RemoteChildRecord struct {
	ChildSwarmID        string    `json:"child_swarm_id"`
	ParentSwarmID       string    `json:"parent_swarm_id"`
	ParentTaskName      string    `json:"parent_task_name,omitempty"`
	ParentTaskID        string    `json:"parent_task_id,omitempty"`
	ParentPeerNumber    string    `json:"parent_peer_number,omitempty"`
	ChildPeerNumber     string    `json:"child_peer_number,omitempty"`
	DelegatePubID       string    `json:"delegate_pub_id,omitempty"`
	DelegationGrantHash string    `json:"delegation_grant_hash,omitempty"`
	RemoteMemberQuota   int       `json:"remote_member_quota,omitempty"`
	Direction           string    `json:"direction"` // "inbound" | "outbound"
	Status              string    `json:"status"`    // "active" | "completed" | "pruned" | "returned"
	CoordinatorConvID   string    `json:"coordinator_conv_id,omitempty"`
	CodeSyncMode        string    `json:"code_sync_mode,omitempty"`
	CodeSyncRepoDir     string    `json:"code_sync_repo_dir,omitempty"`
	CodeSyncBaseSHA     string    `json:"code_sync_base_sha,omitempty"`
	CreatedAt           time.Time `json:"created_at"`
	UpdatedAt           time.Time `json:"updated_at"`
}

// SeenGrantNonce persists DelegationGrant anti-replay nonces across daemon restarts.
type SeenGrantNonce struct {
	Key       string    `json:"key"`
	ExpiresAt time.Time `json:"expires_at,omitempty"`
	SeenAt    time.Time `json:"seen_at"`
}

type persistedFederationState struct {
	Compatibility    *state.CompatibilityMetadata `json:"compatibility,omitempty"`
	Operations       []RemoteOperationRecord      `json:"operations,omitempty"`
	Version          int                          `json:"version"`
	DaemonPubID      string                       `json:"daemon_pub_id,omitempty"`
	UpdatedAt        time.Time                    `json:"updated_at"`
	Circuits         []persistedCircuit           `json:"circuits,omitempty"`
	ActiveDispatches []RemoteDispatchRecord       `json:"active_dispatches,omitempty"`
	RemoteChildren   []RemoteChildRecord          `json:"remote_children,omitempty"`
	SeenGrantNonces  []SeenGrantNonce             `json:"seen_grant_nonces,omitempty"`
}

// trackingMutex wraps sync.Mutex and increments gen on external Unlock() calls that
// did not publish a fresh peerDirectorySnapshot, so lock-free readers detect direct
// whitebox test mutations under f.mu.Lock()/Unlock() without ever acquiring f.mu on
// the read hot path.
type trackingMutex struct {
	mu              sync.Mutex
	gen             atomic.Uint64
	publishedInHold bool // guarded by mu
}

func (m *trackingMutex) Lock() {
	m.mu.Lock()
	m.publishedInHold = false
}

func (m *trackingMutex) Unlock() {
	if !m.publishedInHold {
		m.gen.Add(1)
	}
	m.publishedInHold = false
	m.mu.Unlock()
}

func (m *trackingMutex) lockInternal() {
	m.mu.Lock()
	m.publishedInHold = false
}

func (m *trackingMutex) unlockInternal() {
	m.publishedInHold = false
	m.mu.Unlock()
}

type cachedWorkspacePrefixesEntry struct {
	raw      string
	prefixes []string
}

var workspacePrefixesCache atomic.Pointer[cachedWorkspacePrefixesEntry]

func refreshWorkspacePrefixesCache() []string {
	raw := os.Getenv(EnvComlinkWorkspacePrefixes)
	if cur := workspacePrefixesCache.Load(); cur != nil && cur.raw == raw {
		return cur.prefixes
	}
	parsed := ParseWorkspacePrefixes(raw)
	workspacePrefixesCache.Store(&cachedWorkspacePrefixesEntry{raw: raw, prefixes: parsed})
	return parsed
}

func cachedWorkspacePrefixes() []string {
	if cur := workspacePrefixesCache.Load(); cur != nil {
		return cur.prefixes
	}
	return refreshWorkspacePrefixesCache()
}

var (
	_ swarm.FederationDispatcher          = (*FederationBridge)(nil)
	_ swarm.RemoteTaskReworkDispatcher    = (*FederationBridge)(nil)
	_ swarm.WorkspaceMeshDispatcher       = (*FederationBridge)(nil)
	_ swarm.FederationPeerDirectory       = (*FederationBridge)(nil)
	_ swarm.FederationBridgeStatus        = (*FederationBridge)(nil)
	_ swarm.RemoteHostTaskProfileSelector = (*FederationBridge)(nil)
	_ swarm.RemoteTaskCanceler            = (*FederationBridge)(nil)
	_ remoteWorkReportAuthorizer          = (*swarm.Manager)(nil)
	_ remoteWorkReportGenSubmitter        = (*swarm.Manager)(nil)
)

func openFederationStoreIfSQLite(dir, legacyJSONPath, explicitBackend string) federationStore {
	if federationStoreBackendFromEnv(explicitBackend) != FederationStoreSQLite {
		return nil
	}
	dbPath := filepath.Join(dir, FederationDBFilename)
	sqlStore, err := newSQLFederationStore(dbPath, legacyJSONPath)
	if err != nil {
		log.Printf("[comlinkbridge/federation] warning: sqlite federation store init failed (%v); falling back to json", err)
		return nil
	}
	return sqlStore
}

// NewFederationBridge builds a federated Comlink worker/verifier dispatcher with default options.
func NewFederationBridge(client *Client, swarms SwarmFederationAPI) *FederationBridge {
	return NewFederationBridgeWithOptions(client, swarms, FederationOptions{
		AllowedParentsRaw:       strings.TrimSpace(os.Getenv(EnvAllowedParents)),
		AllowedWorkersRaw:       strings.TrimSpace(os.Getenv(EnvAllowedWorkers)),
		WorkspacePeersRaw:       strings.TrimSpace(os.Getenv(EnvWorkspacePeers)),
		HostLabel:               DefaultHostLabel(),
		StoreBackend:            strings.TrimSpace(os.Getenv(EnvFederationStore)),
		DualLane:                comlinkDualLaneFromEnv(),
		AutoCheckpointWorkspace: parseEnvTruthy(os.Getenv(EnvAutoCheckpointWorkspace)),
	})
}

// NewFederationBridgeWithOptions builds a FederationBridge with explicit persistence,
// allowlist, timeout, and hook configuration.
func NewFederationBridgeWithOptions(client *Client, swarms SwarmFederationAPI, opts FederationOptions) *FederationBridge {
	dir := strings.TrimSpace(opts.DataDir)
	permit, startupErr := statebackend.ConfiguredJournal(context.Background(), dir)
	if startupErr == nil {
		startupErr = checkFederationWritableCompatibility(dir)
	}
	if startupErr == nil {
		startupErr = checkFederationBackendAuthority(dir, opts.StoreBackend)
	}
	var journalLock *os.File
	if startupErr == nil && permit != nil {
		journalLock, startupErr = openRemoteJournalLock(dir)
	}
	helloTimeout := opts.HelloTimeout
	if helloTimeout <= 0 {
		helloTimeout = DefaultHelloTimeout
	}
	hbInterval := opts.HeartbeatInterval
	if hbInterval <= 0 {
		hbInterval = DefaultHeartbeatInterval
	}
	wsAnnInterval := opts.WorkspaceAnnounceInterval
	if wsAnnInterval <= 0 {
		wsAnnInterval = DefaultWorkspaceAnnounceInterval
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
	workers, err := ParseAllowedWorkers(opts.AllowedWorkersRaw)
	if err != nil {
		log.Printf("[comlinkbridge/federation] invalid %s (%v); failing closed with empty worker allowlist", EnvAllowedWorkers, err)
		workers = make(map[string]string)
	}
	wsPeers, err := ParseAllowedParents(opts.WorkspacePeersRaw)
	if err != nil {
		log.Printf("[comlinkbridge/federation] invalid %s (%v); failing closed with empty workspace peer allowlist", EnvWorkspacePeers, err)
		wsPeers = make(map[string]string)
	}
	// Reject any peer whose Ed25519 key pins conflict across allowlists.
	for peerNum, aPin := range allowed {
		if wPin, ok := wsPeers[peerNum]; ok && aPin != "" && wPin != "" && aPin != wPin {
			log.Printf("[comlinkbridge/federation] rejecting peer %.16s due to conflicting Ed25519 key pins across %s (%s) and %s (%s)",
				peerNum, EnvAllowedParents, aPin, EnvWorkspacePeers, wPin)
			delete(allowed, peerNum)
			delete(wsPeers, peerNum)
		}
		if wkPin, ok := workers[peerNum]; ok && aPin != "" && wkPin != "" && aPin != wkPin {
			log.Printf("[comlinkbridge/federation] rejecting peer %.16s due to conflicting Ed25519 key pins across %s (%s) and %s (%s)",
				peerNum, EnvAllowedParents, aPin, EnvAllowedWorkers, wkPin)
			delete(allowed, peerNum)
			delete(workers, peerNum)
		}
	}
	for peerNum, wkPin := range workers {
		if wPin, ok := wsPeers[peerNum]; ok && wkPin != "" && wPin != "" && wkPin != wPin {
			log.Printf("[comlinkbridge/federation] rejecting peer %.16s due to conflicting Ed25519 key pins across %s (%s) and %s (%s)",
				peerNum, EnvAllowedWorkers, wkPin, EnvWorkspacePeers, wPin)
			delete(workers, peerNum)
			delete(wsPeers, peerNum)
		}
	}

	hostLabel := strings.TrimSpace(opts.HostLabel)
	explicitHostLabel := hostLabel != ""
	if hostLabel == "" {
		hostLabel = DefaultHostLabel()
	}

	reassembler, err := NewChunkReassembler(opts.ChunkTempDir, maxXfer, DefaultTransferTTL)
	if err != nil {
		log.Printf("[comlinkbridge/federation] warning: chunk reassembler init failed: %v", err)
	}

	statePath := ""
	storeBackend := strings.TrimSpace(opts.StoreBackend)
	var store federationStore
	if dir != "" && startupErr == nil {
		statePath = filepath.Join(dir, FederationStateFilename)
		store = openFederationStoreIfSQLite(dir, statePath, storeBackend)
		if store == nil && federationStoreBackendFromEnv(storeBackend) == FederationStoreSQLite && hasFederationDurability(dir) {
			startupErr = errors.New("durable federation store unavailable; refusing JSON fallback")
		}
	}
	var id nex.Identity
	var pub nex.Public
	if opts.DaemonIdentity != nil {
		id = *opts.DaemonIdentity
		pub, _ = id.Public()
	} else {
		identityDir := dir
		if startupErr != nil {
			identityDir = ""
		}
		id, pub = loadOrCreateDaemonIdentity(identityDir)
	}
	dualLane := opts.DualLane || comlinkDualLaneFromEnv()
	autoCheckpointWS := opts.AutoCheckpointWorkspace || parseEnvTruthy(os.Getenv(EnvAutoCheckpointWorkspace))

	selfNum := strings.TrimSpace(opts.SelfNumber)
	if selfNum == "" && client != nil {
		selfNum = client.SelfNumber()
	}
	maxCalls := opts.MaxCalls
	if maxCalls <= 0 {
		maxCalls = DefaultMaxCalls
	}
	if maxCalls > MaxAllowedCalls {
		maxCalls = MaxAllowedCalls
	}

	persistence := newFederationPersistence(statePath, storeBackend, store)
	persistence.journalPermit.Store(permit)
	persistence.journalLock = journalLock
	if startupErr != nil {
		persistence.failInitialization(startupErr)
	}
	f := &PeerSessions{
		daemonID:                  id,
		daemonPub:                 pub,
		dualLane:                  dualLane,
		dataLaneCount:             opts.DataLaneCount,
		taskBatchWindow:           opts.TaskBatchWindow,
		taskBatches:               make(map[string]*peerTaskBatch),
		helloTimeout:              helloTimeout,
		heartbeatInterval:         hbInterval,
		workspaceAnnounceInterval: wsAnnInterval,
		remoteLeaseTimeout:        leaseTimeout,
		redialBaseDelay:           redialBase,
		redialMaxDelay:            redialMax,
		maxTransferBytes:          maxXfer,
		hostLabel:                 hostLabel,
		explicitHostLabel:         explicitHostLabel,
		reassembler:               reassembler,
		outboundTransfers:         newOutboundTransferCache(DefaultTransferTTL),
		msgDedup:                  newMsgIDCache(opts.MsgIDCacheMax, opts.MsgIDCacheTTL),
		client:                    client,
		selfNumber:                selfNum,
		maxCalls:                  maxCalls,
		allowedParents:            allowed,
		allowedWorkers:            workers,
		workspacePeers:            wsPeers,
		localCapacityFn:           opts.LocalCapacityFn,
		hooks:                     opts.Hooks,
		circuits:                  make(map[string]*hostCircuit),
		peerProfiles:              make(map[string]*peerProfileRecord),
		callToPeer:                make(map[string]string),
		memberToPeer:              make(map[string]string),
		authorizedStreams:         make(map[string]map[streamKey]struct{}),
		completedXfers:            make(map[string]*completedTransferEntry),
		pendingXferOps:            make(map[string][]pendingTransferOp),
		repoProbes:                make(map[string]chan []string),
		repoProbeCache:            make(map[string]repoProbeCacheEntry),
		repoProbeFlight:           make(map[string]*repoProbeFlightEntry),
		repoProbeCacheTTL:         defaultRepoProbeCacheTTL,
		syncedCommits:             make(map[syncedCommitKey]syncedCommitEntry),
		syncCommitFlight:          make(map[syncedCommitKey]*syncedCommitFlight),
		syncedCommitTTL:           defaultSyncedCommitTTL,
		bundleCache:               make(map[bundleCreateKey]bundleCacheEntry),
		bundleFlight:              make(map[bundleCreateKey]*bundleCreateFlight),
		lastSentWSDigest:          make(map[string]map[string]string),
		lastPeerWSDigest:          make(map[string]map[string]string),
		localWSAnnounces:          make(map[string]swarm.RemoteWorkspaceAnnounce),
		stickyHosts:               make(map[stickyAffinityKey]stickyHostRecord),
		slotReservations:          make(map[string]map[string]virtualSlotReservation),

		operations:  newRemoteOperations(swarms, persistence),
		persistence: persistence,
	}
	f.authBreaker.Store(NewPeerAuthBreaker(nil))
	f.operations.delivery = f
	f.operations.maxTransferBytes = f.maxTransferBytes
	f.operations.autoCheckpointWorkspace = autoCheckpointWS
	persistence.source = f
	f.hasAllowedParents.Store(len(allowed) > 0)
	_ = refreshWorkspacePrefixesCache()
	if statePath != "" && startupErr == nil {
		if err := f.LoadState(); err != nil && !errors.Is(err, os.ErrNotExist) {
			persistence.failInitialization(err)
			log.Printf("[comlinkbridge/federation] blocked loading persisted state %q: %v", statePath, err)
		}
	}
	if startupErr == nil && persistence.journalPermit.Load() != nil {
		if err := persistence.recoverRemoteJournal(); err != nil {
			persistence.failInitialization(err)
		} else if err := f.ReconcileRemoteCompletions(); err != nil {
			persistence.failInitialization(err)
		}
	}
	f.mu.lockInternal()
	f.publishPeerDirSnapshotLocked()
	f.mu.unlockInternal()
	return &FederationBridge{PeerSessions: f}
}

func isNonQueuedDispatchError(err error) bool {
	return errors.Is(err, ErrFrameTooLarge) || errors.Is(err, ErrOutboundQueueFull) || errors.Is(err, ErrRemoteParentUnsupported)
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

func buildLocalCapacitySnapshot(capFn func() HostCapacity, hostLabel string, dualLane bool) HostCapacity {
	var capInfo HostCapacity
	if capFn != nil {
		capInfo = cloneHostCapacity(capFn())
	} else {
		capInfo = HostCapacity{
			MaxLocalWorkers: 64,
			FreeSlots:       64,
			CPUCores:        maxInt(runtime.NumCPU(), 1),
			RoleHint:        strings.TrimSpace(os.Getenv(EnvHostRoleHint)),
			AvailableTools:  collectAvailableTools(formatGoMinorToolTag(runtime.Version()), ""),
		}
	}
	if strings.TrimSpace(capInfo.HostLabel) == "" {
		capInfo.HostLabel = strings.TrimSpace(hostLabel)
	}
	if strings.TrimSpace(capInfo.HostLabel) == "" {
		capInfo.HostLabel = DefaultHostLabel()
	}
	if !capInfo.DualLaneReady && dualLane {
		capInfo.DualLaneReady = true
	}
	if capInfo.CPUCores <= 0 {
		capInfo.CPUCores = maxInt(runtime.NumCPU(), 1)
	}
	if !capInfo.SupportsGitRefRemote && strings.TrimSpace(os.Getenv(EnvComlinkGitRemote)) != "" {
		capInfo.SupportsGitRefRemote = true
	}
	if capInfo.NexumVersion == "" {
		capInfo.NexumVersion = NexumProtocolVersion
	}
	if capInfo.AgreementProtocol == "" {
		capInfo.AgreementProtocol = ComlinkAgreementV3
	}
	if len(capInfo.Capabilities) == 0 {
		capInfo.Capabilities = DefaultFederationCapabilities()
	}
	if capInfo.UpdatedAt.IsZero() {
		capInfo.UpdatedAt = time.Now().UTC()
	}
	// Generic LocalCapacityFn snapshots never carry compute quotes; per-peer
	// quotes are attached exclusively after circuit verification via SetCompute.
	capInfo.ComputeQuote = nil
	return capInfo
}

// CircuitSnapshot describes the public observable state of one hostCircuit (for diagnostics & tests).
type CircuitSnapshot struct {
	PeerNumber        string
	CallID            string
	BulkCallID        string
	DataLaneCount     int
	State             CircuitState
	ProtoVersion      int
	PeerPubID         string
	HelloVerified     bool
	Inbound           bool
	StreamCount       int
	QueuedCount       int
	NexumVersion      string
	AgreementProtocol string
	Capabilities      []string
	Capacity          HostCapacity
	ActiveStreams     []string
}

// HasCapability reports whether the peer circuit advertised capTag.
func (s CircuitSnapshot) HasCapability(capTag string) bool {
	return capabilitySliceContains(s.Capabilities, capTag) || capabilitySliceContains(s.Capacity.Capabilities, capTag)
}

// SupportsAgreementV3 reports whether the peer advertised comlink-agreement-v3 or Nexum v3.0.0.
func (s CircuitSnapshot) SupportsAgreementV3() bool {
	return s.AgreementProtocol == ComlinkAgreementV3 ||
		s.Capacity.AgreementProtocol == ComlinkAgreementV3 ||
		s.HasCapability(ComlinkAgreementV3) ||
		s.NexumVersion == NexumProtocolVersion ||
		s.Capacity.NexumVersion == NexumProtocolVersion
}

func lookupQuotaPct(m map[string]int, key string) (int, bool) {
	if len(m) == 0 || key == "" {
		return 0, false
	}
	if pct, ok := m[key]; ok {
		return pct, true
	}
	lower := strings.ToLower(key)
	if pct, ok := m[lower]; ok {
		return pct, true
	}
	for k, pct := range m {
		if strings.EqualFold(k, key) {
			return pct, true
		}
	}
	return 0, false
}

func resolveLocalGitRepoFromURIs(ctx context.Context, wsURIs []string) (repoDir, repoFP string) {
	for _, raw := range wsURIs {
		localPath := workspaceURIToLocalPath(raw)
		if localPath == "" {
			continue
		}
		st, err := os.Stat(localPath)
		if err != nil || !st.IsDir() {
			continue
		}
		fp, err := ComputeRepoFingerprint(ctx, localPath)
		if err != nil || strings.TrimSpace(fp) == "" {
			continue
		}
		resolvedDir := filepath.Clean(localPath)
		if topOut, topErr := runHardenedGit(ctx, localPath, "rev-parse", "--path-format=absolute", "--show-toplevel", "--"); topErr == nil {
			lines := strings.Split(topOut, "\n")
			if len(lines) > 0 && strings.TrimSpace(lines[0]) != "" {
				resolvedDir = filepath.Clean(strings.TrimSpace(lines[0]))
			}
		}
		return resolvedDir, strings.TrimSpace(fp)
	}
	return "", ""
}

func verifyCompletedCodeSyncTransfer(xfer *completedTransferEntry, expectedSHA256 string) error {
	if xfer == nil {
		return fmt.Errorf("%w: missing completed code_sync transfer", ErrInvalidChunk)
	}
	if xfer.kind != "" && xfer.kind != ChunkKindGitBundle {
		return fmt.Errorf("%w: unexpected code_sync transfer kind %q (want %q)", ErrInvalidChunk, xfer.kind, ChunkKindGitBundle)
	}
	sum := sha256.Sum256(xfer.data)
	actualHex := hex.EncodeToString(sum[:])
	if xfer.sha256Hex != "" && !strings.EqualFold(xfer.sha256Hex, actualHex) {
		return fmt.Errorf("%w: reassembled code_sync bytes sha256=%s != transfer=%s", ErrTransferChecksumMismatch, actualHex, xfer.sha256Hex)
	}
	if expected := strings.TrimSpace(expectedSHA256); expected != "" && !strings.EqualFold(actualHex, expected) {
		return fmt.Errorf("%w: code_sync sha256=%s != expected=%s", ErrTransferChecksumMismatch, actualHex, expected)
	}
	return nil
}

func isValidRemoteWorkOutcome(o nex.WorkOutcome) bool {
	switch o {
	case "", nex.WorkCompleted, nex.WorkAttempted, nex.WorkFailedSafely, nex.WorkSpecDefect:
		return true
	default:
		return false
	}
}

type resolvedGitRepo struct {
	dir string
	fp  string
}

func pathHasGitAncestor(dir string) bool {
	cur := filepath.Clean(dir)
	for cur != "" {
		if _, err := os.Stat(filepath.Join(cur, ".git")); err == nil {
			return true
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return false
}

func resolveAllLocalGitReposFromURIs(ctx context.Context, wsURIs []string) ([]resolvedGitRepo, error) {
	if len(wsURIs) == 0 {
		return nil, nil
	}
	seenFP := make(map[string]struct{}, len(wsURIs))
	out := make([]resolvedGitRepo, 0, len(wsURIs))
	for _, raw := range wsURIs {
		localPath := workspaceURIToLocalPath(raw)
		if localPath == "" {
			continue
		}
		st, statErr := os.Stat(localPath)
		if statErr != nil || !st.IsDir() {
			continue
		}
		hasGit := pathHasGitAncestor(localPath)
		if ctx != nil && ctx.Err() != nil {
			if hasGit {
				return nil, fmt.Errorf("comlinkbridge: cannot resolve git repo %q: %w", localPath, ctx.Err())
			}
			continue
		}
		dir, fp := resolveLocalGitRepoDir(ctx, localPath)
		if dir == "" || fp == "" {
			if hasGit || (ctx != nil && ctx.Err() != nil) {
				if ctx != nil && ctx.Err() != nil {
					return nil, fmt.Errorf("comlinkbridge: cannot resolve git repo %q: %w", localPath, ctx.Err())
				}
				return nil, fmt.Errorf("comlinkbridge: fail-closed resolving git repo %q", localPath)
			}
			continue
		}
		if _, dup := seenFP[fp]; dup {
			continue
		}
		seenFP[fp] = struct{}{}
		out = append(out, resolvedGitRepo{dir: dir, fp: fp})
	}
	return out, nil
}

func repoHasOwnedPathCandidate(repoDir string, ownedPaths []string) bool {
	for _, raw := range ownedPaths {
		clean, err := sanitizeSyncScopedPattern(raw)
		if err != nil {
			continue
		}
		if clean == "." {
			return true
		}
		if _, statErr := os.Stat(filepath.Join(repoDir, clean)); statErr == nil {
			return true
		}
		parent := filepath.Dir(clean)
		if parent != "." {
			if _, statErr := os.Stat(filepath.Join(repoDir, parent)); statErr == nil {
				return true
			}
		}
	}
	return false
}

// RemoteTaskProgress carries periodic best-effort live execution progress and
// split token usage from a remote worker daemon back to its parent swarm host
// via OpTaskProgress for parent-driven mid-task model tapering.
// Pointer-containing fields are grouped before scalar fields to eliminate padding and cut GC ptrdata.
type RemoteTaskProgress struct {
	SwarmID           string                        `json:"swarm_id"`
	MemberName        string                        `json:"member_name"`
	TaskName          string                        `json:"task_name"`
	CascadeID         string                        `json:"cascade_id,omitempty"`
	Status            string                        `json:"status,omitempty"`
	CurrentModel      string                        `json:"current_model,omitempty"`
	CurrentModelLabel string                        `json:"current_model_label,omitempty"`
	LastReplyExcerpt  string                        `json:"last_reply_excerpt,omitempty"`
	LastError         string                        `json:"last_error,omitempty"`
	RecentSteps       []lsclient.SessionStepSummary `json:"recent_steps,omitempty"`
	Usage             *lsclient.TokenUsage          `json:"usage,omitempty"`

	// Pointer-free scalar tail.
	Generation         uint64 `json:"generation,omitempty"`
	ObservedAtUnixMs   int64  `json:"observed_at_unix_ms,omitempty"`
	StepCount          int    `json:"step_count"`
	UserTurns          int    `json:"user_turns,omitempty"`
	PlannerResponses   int    `json:"planner_responses,omitempty"`
	ReadSteps          int    `json:"read_steps,omitempty"`
	EditSteps          int    `json:"edit_steps,omitempty"`
	CommandSteps       int    `json:"command_steps,omitempty"`
	MCPSteps           int    `json:"mcp_steps,omitempty"`
	ErrorSteps         int    `json:"error_steps,omitempty"`
	RecentErrors       int    `json:"recent_errors,omitempty"`
	WaitingStepCount   int    `json:"waiting_step_count,omitempty"`
	ActiveMutatingTool bool   `json:"active_mutating_tool,omitempty"`
	ReportingWork      bool   `json:"reporting_work,omitempty"`
	ContractToolCalled bool   `json:"contract_tool_called,omitempty"`
}

// MidTaskTaperRequest commands a remote worker daemon to perform a safe-step
// non-destructive pause and model transition on an active inbound task cascade.
// Pointer-containing fields are grouped before scalar fields to eliminate padding and cut GC ptrdata.
type MidTaskTaperRequest struct {
	RequestID          string `json:"request_id,omitempty"`
	SwarmID            string `json:"swarm_id"`
	MemberName         string `json:"member_name"`
	TaskName           string `json:"task_name"`
	Action             string `json:"action,omitempty"`
	FromModel          string `json:"from_model,omitempty"`
	TargetModelEnum    string `json:"target_model_enum"`
	TargetModelLabel   string `json:"target_model_label,omitempty"`
	TargetModelAlias   string `json:"target_model_alias,omitempty"`
	ContinuationPrompt string `json:"continuation_prompt,omitempty"`
	ClientMessageID    string `json:"client_message_id,omitempty"`
	DecisionID         string `json:"decision_id,omitempty"`
	Reason             string `json:"reason,omitempty"`

	// Pointer-free scalar tail.
	Generation        uint64 `json:"generation"`
	SafeStepTimeoutMs int64  `json:"safe_step_timeout_ms,omitempty"`
	WaitIdleTimeoutMs int64  `json:"wait_idle_timeout_ms,omitempty"`
	SwitchIndex       int    `json:"switch_index,omitempty"`
}

// MidTaskTaperAck returns the correlated outcome of an OpMidTaskTaper command
// from a remote worker daemon back to its parent swarm host.
// Pointer-containing fields are grouped before scalar fields to eliminate padding and cut GC ptrdata.
type MidTaskTaperAck struct {
	RequestID         string               `json:"request_id"`
	SwarmID           string               `json:"swarm_id,omitempty"`
	MemberName        string               `json:"member_name,omitempty"`
	TaskName          string               `json:"task_name,omitempty"`
	CascadeID         string               `json:"cascade_id,omitempty"`
	PreviousModelEnum string               `json:"previous_model_enum,omitempty"`
	AppliedModelEnum  string               `json:"applied_model_enum,omitempty"`
	AppliedModelLabel string               `json:"applied_model_label,omitempty"`
	Reason            string               `json:"reason,omitempty"`
	Error             string               `json:"error,omitempty"`
	Usage             *lsclient.TokenUsage `json:"usage,omitempty"`

	// Pointer-free scalar tail.
	Generation          uint64 `json:"generation,omitempty"`
	InterruptOverheadMs int64  `json:"interrupt_overhead_ms,omitempty"`
	StepCount           int    `json:"step_count,omitempty"`
	Switched            bool   `json:"switched"`
	Skipped             bool   `json:"skipped,omitempty"`
}

func cloneTokenUsage(u *lsclient.TokenUsage) *lsclient.TokenUsage {
	if u == nil {
		return nil
	}
	cp := *u
	return &cp
}

func cloneRemoteTaskProgress(p RemoteTaskProgress) RemoteTaskProgress {
	out := p
	if len(p.RecentSteps) > 0 {
		out.RecentSteps = append([]lsclient.SessionStepSummary(nil), p.RecentSteps...)
	}
	out.Usage = cloneTokenUsage(p.Usage)
	return out
}

func cloneMidTaskTaperAck(a MidTaskTaperAck) MidTaskTaperAck {
	out := a
	out.Usage = cloneTokenUsage(a.Usage)
	return out
}

// WorkReportRequest carries the payload sent by a remote worker daemon to its
// parent swarm host via FederationBridge.SendWorkReport.
type WorkReportRequest struct {
	SwarmID     string
	MemberName  string
	TaskName    string
	Generation  uint64
	Slot        string
	Content     string
	Summary     string
	Outcome     nex.WorkOutcome
	Attestation *nex.ExecutionAttestation
	TokenUsage  map[string]uint64
	UsageDetail *lsclient.TokenUsage
	Capacity    *HostCapacity
	CodeSync    *PreparedCodeSync
}

// WitnessReviewRequest carries the payload sent by a remote verifier daemon to
// its parent swarm host via FederationBridge.SendWitnessReview.
type WitnessReviewRequest struct {
	SwarmID     string
	MemberName  string
	TaskName    string
	Dissent     bool
	Assessment  string
	Attestation *nex.ExecutionAttestation
}

// OutboundArtifactTransfer represents an extra chunked transfer sent ahead of child_rollup_return.
type OutboundArtifactTransfer struct {
	Kind    string
	Payload []byte
}

const outboundControlBurstLimit = 8

// prioritizeOutboundQueue orders control/coordination frames ahead of bulk OpArtifactChunk
// slices while interleaving 1 bulk frame after every outboundControlBurstLimit consecutive
// control frames so bulk transfers make steady progress without head-of-line blocking.
func prioritizeOutboundQueue(items []queuedOutbound) []queuedOutbound {
	if len(items) <= 1 {
		return items
	}
	var ctrl, bulk []queuedOutbound
	for _, it := range items {
		if it.Ephemeral || it.Op == OpArtifactChunk {
			bulk = append(bulk, it)
		} else {
			ctrl = append(ctrl, it)
		}
	}
	if len(ctrl) == 0 || len(bulk) == 0 {
		return items
	}
	out := make([]queuedOutbound, 0, len(items))
	ci, bi, burst := 0, 0, 0
	for ci < len(ctrl) && bi < len(bulk) {
		if burst < outboundControlBurstLimit {
			out = append(out, ctrl[ci])
			ci++
			burst++
		} else {
			out = append(out, bulk[bi])
			bi++
			burst = 0
		}
	}
	out = append(out, ctrl[ci:]...)
	out = append(out, bulk[bi:]...)
	return out
}

func closeBulkAnswerChLocked(c *hostCircuit) {
	if c != nil && c.bulkAnswerCh != nil {
		close(c.bulkAnswerCh)
		c.bulkAnswerCh = nil
	}
}

const (
	defaultRepoProbeCacheTTL         = 10 * time.Second
	defaultRepoProbeStaleFallbackTTL = 10 * time.Minute
	defaultRepoSyncProbeTimeout      = 15 * time.Second
)

type repoProbeCacheEntry struct {
	tips      []string
	fetchedAt time.Time
}

type repoProbeFlightEntry struct {
	done chan struct{}
	tips []string
	err  error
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
	c.peerPub = nil
	c.peerPubID = ""
	c.peerHelloSeen = false
	c.peerDualLane = false
	c.capacity.ComputeQuote = nil
	c.computeQuoteUpdatedAt = time.Time{}
	c.lastComputeCapAdvertisedAt = time.Time{}
	c.boundClient = nil
}

func emitCircuitRedial(outcome, reason string, d time.Duration) {
	telemetry.Default().Emit(telemetry.Event{
		Component:  "comlinkbridge",
		Action:     "circuit_redial",
		Outcome:    outcome,
		DurationMs: d.Milliseconds(),
		Extra: map[string]string{
			"reason": normalizeRedialReason(reason),
		},
	})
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

// circuitPointStore and dispatchPointStore are optional point-persistence extensions
// supported by SQLite federation stores to avoid full O(N) SaveSnapshot diffs when present.
type circuitPointStore interface {
	UpsertCircuit(pc persistedCircuit) error
	DeleteCircuit(peerNumber string) error
}

type dispatchPointStore interface {
	UpsertDispatch(rec RemoteDispatchRecord) error
	DeleteDispatch(dispatchKey string) error
}

func persistedCircuitLocked(c *hostCircuit) persistedCircuit {
	if c == nil {
		return persistedCircuit{}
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
	return pc
}

func loadOrCreateDaemonIdentity(dir string) (nex.Identity, nex.Public) {
	if dir != "" {
		keyPath := filepath.Join(dir, FederationDaemonKeyFilename)
		if st, err := os.Lstat(keyPath); err == nil && st.Mode().IsRegular() && st.Mode().Perm()&0o077 == 0 {
			if raw, err := os.ReadFile(keyPath); err == nil {
				var id nex.Identity
				if json.Unmarshal(raw, &id) == nil && len(id.Signing) > 0 {
					if pub, err := id.Public(); err == nil {
						return id, pub
					}
				}
			}
		}
	}
	id, err := nex.NewIdentity()
	if err != nil {
		return nex.Identity{}, nex.Public{}
	}
	pub, _ := id.Public()
	if dir != "" {
		keyPath := filepath.Join(dir, FederationDaemonKeyFilename)
		if err := writePrivateJSONFile(keyPath, id); err != nil {
			log.Printf("[comlinkbridge/federation] warning: persist daemon key %q failed: %v", keyPath, err)
		}
	}
	return id, pub
}

func writePrivateJSONFile(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("mkdir state dir failed: %w", err)
	}
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal state json failed: %w", err)
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", path, os.Getpid(), fedPersistTmpSeq.Add(1))
	fp, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("write state tmp failed: %w", err)
	}
	if _, err := fp.Write(raw); err != nil {
		_ = fp.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("write state tmp body failed: %w", err)
	}
	if err := fp.Sync(); err != nil {
		_ = fp.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("sync state tmp failed: %w", err)
	}
	if err := fp.Close(); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("close state tmp failed: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename state file failed: %w", err)
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func writeFederationStateJSON(path string, snap persistedFederationState) error {
	return writePrivateJSONFile(path, snap)
}

func cloneWorkspaceAnnounce(ann swarm.RemoteWorkspaceAnnounce) swarm.RemoteWorkspaceAnnounce {
	cp := ann
	if len(ann.Sessions) > 0 {
		cp.Sessions = make([]swarm.RemoteWorkspaceSession, len(ann.Sessions))
		for i, s := range ann.Sessions {
			sc := s
			if len(s.WritePaths) > 0 {
				sc.WritePaths = append([]string(nil), s.WritePaths...)
			}
			if len(s.ReadPaths) > 0 {
				sc.ReadPaths = append([]string(nil), s.ReadPaths...)
			}
			if len(s.SoftPaths) > 0 {
				sc.SoftPaths = append([]string(nil), s.SoftPaths...)
			}
			cp.Sessions[i] = sc
		}
	}
	return cp
}

func applyHostLabelToAnnounce(ann swarm.RemoteWorkspaceAnnounce, hostLabel string, explicit bool) swarm.RemoteWorkspaceAnnounce {
	if hostLabel == "" {
		return ann
	}
	cp := cloneWorkspaceAnnounce(ann)
	if explicit || strings.TrimSpace(cp.HostLabel) == "" {
		cp.HostLabel = hostLabel
	}
	for i := range cp.Sessions {
		if explicit || strings.TrimSpace(cp.Sessions[i].HostLabel) == "" {
			cp.Sessions[i].HostLabel = hostLabel
		}
	}
	return cp
}

func truncateStringBytes(s string, maxLen int) string {
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	return s[:maxLen]
}

// fitWorkspaceAnnounceFrame marshals announce into a workspace_announce frame guaranteed
// to stay <= maxFrameBytes (trimming path lists and setting Truncated=true rather than
// failing with ErrFrameTooLarge).
func fitWorkspaceAnnounceFrame(ann swarm.RemoteWorkspaceAnnounce, maxFrameBytes int) ([]byte, error) {
	if maxFrameBytes <= 0 || maxFrameBytes > MaxEventTextBytes {
		maxFrameBytes = FrameChunkTriggerBytes
	}
	work := cloneWorkspaceAnnounce(ann)
	marshalFrame := func(a swarm.RemoteWorkspaceAnnounce) ([]byte, error) {
		annRaw, err := json.Marshal(a)
		if err != nil {
			return nil, err
		}
		return json.Marshal(remoteOpMessage{
			NectereOp:            OpWorkspaceAnnounce,
			ProtoVersion:         ComlinkProtoV2,
			MsgID:                newMsgID(),
			WorkspaceAnnounceRaw: annRaw,
		})
	}

	raw, err := marshalFrame(work)
	if err != nil {
		return nil, err
	}
	if len(raw) <= maxFrameBytes {
		return raw, nil
	}

	// Fold descendant child swarms under RootSwarmID and collapse paths to directory prefixes
	// before falling back to lossy path slicing or dropping sessions.
	for _, prefCap := range []int{4, 2, 1} {
		summarized := SummarizeWorkspaceAnnounce(work, prefCap)
		summarized.Truncated = true
		if sRaw, sErr := marshalFrame(summarized); sErr == nil && len(sRaw) <= maxFrameBytes {
			return sRaw, nil
		}
		work = summarized
	}

	// Progressively trim per-session path slices & metadata until the frame fits.
	work.Truncated = true
	for _, pathCap := range []int{128, 64, 32, 16, 8, 4, 2, 1, 0} {
		for i := range work.Sessions {
			s := &work.Sessions[i]
			if len(s.WritePaths) > pathCap {
				s.WritePaths = s.WritePaths[:pathCap]
			}
			if len(s.ReadPaths) > pathCap {
				s.ReadPaths = s.ReadPaths[:pathCap]
			}
			if len(s.SoftPaths) > pathCap {
				s.SoftPaths = s.SoftPaths[:pathCap]
			}
			if pathCap <= 8 {
				s.Goal = truncateStringBytes(s.Goal, 80)
				s.Title = truncateStringBytes(s.Title, 64)
			}
		}
		raw, err = marshalFrame(work)
		if err != nil {
			return nil, err
		}
		if len(raw) <= maxFrameBytes {
			return raw, nil
		}
	}

	// If still oversized due to high session count, halve Sessions until it fits.
	for len(work.Sessions) > 0 {
		work.Sessions = work.Sessions[:len(work.Sessions)/2]
		raw, err = marshalFrame(work)
		if err != nil {
			return nil, err
		}
		if len(raw) <= maxFrameBytes {
			return raw, nil
		}
	}
	return raw, nil
}

func fitWorkspaceLeaseDeltaFrame(delta swarm.RemoteWorkspaceLeaseDelta, maxFrameBytes int) ([]byte, error) {
	if maxFrameBytes <= 0 || maxFrameBytes > MaxEventTextBytes {
		maxFrameBytes = FrameChunkTriggerBytes
	}
	work := delta
	if len(delta.WritePaths) > 0 {
		work.WritePaths = append([]string(nil), delta.WritePaths...)
	}
	if len(delta.ReadPaths) > 0 {
		work.ReadPaths = append([]string(nil), delta.ReadPaths...)
	}
	if len(delta.SoftPaths) > 0 {
		work.SoftPaths = append([]string(nil), delta.SoftPaths...)
	}
	marshalFrame := func(d swarm.RemoteWorkspaceLeaseDelta) ([]byte, error) {
		deltaRaw, err := json.Marshal(d)
		if err != nil {
			return nil, err
		}
		return json.Marshal(remoteOpMessage{
			NectereOp:              OpWorkspaceLeaseDelta,
			ProtoVersion:           ComlinkProtoV2,
			MsgID:                  newMsgID(),
			WorkspaceLeaseDeltaRaw: deltaRaw,
		})
	}
	raw, err := marshalFrame(work)
	if err != nil {
		return nil, err
	}
	if len(raw) <= maxFrameBytes {
		return raw, nil
	}
	for _, pathCap := range []int{128, 64, 32, 16, 8, 4, 2, 1, 0} {
		if len(work.WritePaths) > pathCap {
			work.WritePaths = work.WritePaths[:pathCap]
		}
		if len(work.ReadPaths) > pathCap {
			work.ReadPaths = work.ReadPaths[:pathCap]
		}
		if len(work.SoftPaths) > pathCap {
			work.SoftPaths = work.SoftPaths[:pathCap]
		}
		if pathCap <= 8 {
			work.Goal = truncateStringBytes(work.Goal, 80)
			work.Title = truncateStringBytes(work.Title, 64)
		}
		raw, err = marshalFrame(work)
		if err != nil {
			return nil, err
		}
		if len(raw) <= maxFrameBytes {
			return raw, nil
		}
	}
	return raw, nil
}

type workspaceTarget struct {
	peerNum string
	callID  string
}

type stickyAffinityKey struct {
	SwarmID       string
	RepoFP        string
	HeavyCompute  bool
	PreferredRole string
}

type stickyHostRecord struct {
	PeerID     string
	SwitchedAt time.Time
	LastUsedAt time.Time
}

type virtualSlotReservation struct {
	CreatedAt time.Time
	ExpiresAt time.Time
}

func emaInt64(prevVal, newVal int64) int64 {
	num := 3*newVal + 7*prevVal
	if num >= 0 {
		return (num + 5) / 10
	}
	return (num - 5) / 10
}

func emaInt(prevVal, newVal int) int {
	return int(emaInt64(int64(prevVal), int64(newVal)))
}

// applyCapacityEMA smooths volatile OS telemetry (Load1mMilli, CPUIdlePct,
// CPUPressureSomeAvg10Milli, RTTMs) with alpha=0.3 while preserving instantaneous
// safety gates (FreeSlots, InboundActive/Max, quota pct, memory/disk/swap).
func applyCapacityEMA(incoming *HostCapacity, prev HostCapacity) {
	if incoming == nil {
		return
	}
	if prev.Load1mMilli > 0 || incoming.Load1mMilli > 0 {
		incoming.Load1mMilli = emaInt64(prev.Load1mMilli, incoming.Load1mMilli)
	}
	if prev.CPUIdlePct > 0 || incoming.CPUIdlePct > 0 {
		incoming.CPUIdlePct = clampIntRange(emaInt(prev.CPUIdlePct, incoming.CPUIdlePct), 0, 100)
	}
	if prev.CPUPressureSomeAvg10Milli > 0 || incoming.CPUPressureSomeAvg10Milli > 0 {
		incoming.CPUPressureSomeAvg10Milli = emaInt64(prev.CPUPressureSomeAvg10Milli, incoming.CPUPressureSomeAvg10Milli)
	}
	if prev.RTTMs > 0 && incoming.RTTMs > 0 {
		incoming.RTTMs = emaInt64(prev.RTTMs, incoming.RTTMs)
	}
}

type inboundCodeSyncTransfer struct {
	transferID string
	wantSHA    string
}

func collectInboundCodeSyncTransfers(op remoteOpMessage) []inboundCodeSyncTransfer {
	seen := make(map[string]struct{}, len(op.CodeSyncs)+1)
	var out []inboundCodeSyncTransfer
	addSpec := func(spec CodeSyncSpec, fallbackSHA string) {
		tid := strings.TrimSpace(spec.TransferID)
		if tid == "" {
			return
		}
		if _, dup := seen[tid]; dup {
			return
		}
		seen[tid] = struct{}{}
		wantSHA := fallbackSHA
		if op.CodeSyncSHA256s != nil {
			if s := strings.TrimSpace(op.CodeSyncSHA256s[tid]); s != "" {
				wantSHA = s
			}
		}
		out = append(out, inboundCodeSyncTransfer{transferID: tid, wantSHA: wantSHA})
	}
	if op.CodeSync != nil {
		addSpec(*op.CodeSync, strings.TrimSpace(op.CodeSyncSHA256))
	}
	for _, spec := range op.CodeSyncs {
		addSpec(spec, strings.TrimSpace(op.CodeSyncSHA256))
	}
	return out
}

const (
	PlacementPolicyLocalOnly    = "local_only"
	PlacementPolicyAutoResource = "auto_resource"
	PlacementPolicyPreferMesh   = "prefer_mesh"
	PlacementPolicyMeshOnly     = "mesh_only"

	TaskKindLLMWorker   = "llm_worker"
	TaskKindVerifier    = "verifier"
	TaskKindBuildTest   = "build_test"
	TaskKindGateWitness = "gate_witness"

	DefaultMinAvailRAMBytes   uint64 = 4 << 30 // 4 GiB
	DefaultMinDiskFreeBytes   uint64 = 4 << 30 // 4 GiB
	DefaultMaxSwapLowRAMBytes uint64 = 2 << 30 // 2 GiB
	DefaultLowRAMSwapCeiling  uint64 = 6 << 30 // 6 GiB

	ScoreHostStickyBonus      int64 = 150
	ScoreHostSwitchMargin     int64 = 150
	ScoreHostSwitchCooldown         = 45 * time.Second
	ScoreHostStickyTTL              = 30 * time.Minute
	VirtualSlotReservationTTL       = 30 * time.Second
	VirtualSlotMinHold              = 8 * time.Second
)

// NormalizePlacementPolicy canonicalizes placement policy names, defaulting to auto_resource.
func NormalizePlacementPolicy(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case PlacementPolicyLocalOnly, "local":
		return PlacementPolicyLocalOnly
	case PlacementPolicyPreferMesh:
		return PlacementPolicyPreferMesh
	case PlacementPolicyMeshOnly, "mesh":
		return PlacementPolicyMeshOnly
	case "", PlacementPolicyAutoResource, "auto":
		return PlacementPolicyAutoResource
	default:
		return PlacementPolicyAutoResource
	}
}

// TaskProfile describes workload resource, quota, and locality demands for ScoreHost.
type TaskProfile struct {
	SwarmID              string
	TaskKind             string // "llm_worker" (default) | "verifier" | "build_test" | "gate_witness"
	HeavyCompute         bool
	PlacementPolicy      string // "local_only" | "auto_resource" (default) | "prefer_mesh" | "mesh_only"
	PreferredRole        string // "general" | "worker" | "verifier_farm" | "edge"
	PreferredHostKind    string
	RequiredHostKind     string
	RequiredCapabilities []string
	ModelFamily          string
	ModelBucket          string
	RepoFP               string
	StickyPeer           string // prior winning PeerID ("local" or 128-char peer number)
	RequireGitRef        bool
	MinFreeSlots         int
	MinAvailRAMBytes     uint64
	MaxStaleness         time.Duration
	LocalUnderPressure   bool
	SpreadBatch          bool   // when true (batch/pool spawns), bypass 45s sticky hold & apply per-slot load spreading
	ReserveSlotKey       string // optional virtual slot reservation key recorded atomically on selection
	Now                  time.Time
}

// HostCandidate represents the local host (IsLocal=true) or a candidate remote peer.
type HostCandidate struct {
	PeerID              string
	IsLocal             bool
	Capacity            HostCapacity
	Online              bool
	ProtoVersion        int
	HelloVerified       bool
	Allowed             bool
	AcceptsSelfKnown    bool
	SupportsAgreementV3 bool
	AuthQuarantined     bool
}

// ScoredHostCandidate is one eligible candidate evaluated by ScoreHost.
type ScoredHostCandidate struct {
	PeerID   string
	IsLocal  bool
	Score    int64
	Degraded bool
	Capacity HostCapacity
}

// RejectedHostCandidate explains why ScoreHost excluded a host fail-closed.
type RejectedHostCandidate struct {
	PeerID  string
	IsLocal bool
	Reason  string
}

// ScoreHostResult captures ranked eligible hosts, rejected peers, and anti-thrash state.
type ScoreHostResult struct {
	Winner          *ScoredHostCandidate
	Ranked          []ScoredHostCandidate
	Rejected        []RejectedHostCandidate
	Switched        bool
	RetainedSticky  bool
	FailClosedError string
}

// IsHostDegraded reports whether a host shows load, PSI stall, swap pressure, or local pressure.
func IsHostDegraded(capInfo HostCapacity, localUnderPressure bool) bool {
	if localUnderPressure {
		return true
	}
	if capInfo.CPUCores > 0 && capInfo.Load1mMilli > int64(capInfo.CPUCores)*1500 {
		return true
	}
	if capInfo.CPUPressureSomeAvg10Milli > 25000 {
		return true
	}
	if capInfo.SwapUsedBytes > DefaultMaxSwapLowRAMBytes {
		return true
	}
	return false
}

// ScoreHost evaluates local and remote peer candidates deterministically using
// demand-saturated CPU/RAM/slot scoring, resource floors, quota health, and sticky hysteresis.
func ScoreHost(local HostCandidate, peers []HostCandidate, profile TaskProfile) ScoreHostResult {
	local.IsLocal = true
	if strings.TrimSpace(local.PeerID) == "" {
		local.PeerID = "local"
	}
	return scoreHostCandidates(local, true, peers, profile)
}

type scoreHostConfig struct {
	policy           string
	taskKind         string
	isZeroTokenModeB bool
	minFree          int
	maxStale         time.Duration
	minRAM           uint64
	now              time.Time
	prefRole         string
	coreCap          int
	ramCapGiB        int
	slotCap          int
}

func prepareScoreHostConfig(profile *TaskProfile) scoreHostConfig {
	policy := NormalizePlacementPolicy(profile.PlacementPolicy)
	taskKind := strings.ToLower(strings.TrimSpace(profile.TaskKind))
	if taskKind == "" {
		taskKind = TaskKindLLMWorker
	}
	minFree := profile.MinFreeSlots
	if minFree <= 0 {
		minFree = 1
	}
	maxStale := profile.MaxStaleness
	if maxStale <= 0 {
		maxStale = 90 * time.Second
	}
	minRAM := profile.MinAvailRAMBytes
	if minRAM == 0 {
		minRAM = DefaultMinAvailRAMBytes
	}
	now := profile.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	coreCap, ramCapGiB, slotCap := 8, 16, 16
	if profile.HeavyCompute {
		coreCap, ramCapGiB, slotCap = 64, 64, 32
	}
	return scoreHostConfig{
		policy:           policy,
		taskKind:         taskKind,
		isZeroTokenModeB: taskKind == TaskKindBuildTest || taskKind == TaskKindGateWitness,
		minFree:          minFree,
		maxStale:         maxStale,
		minRAM:           minRAM,
		now:              now,
		prefRole:         strings.ToLower(strings.TrimSpace(profile.PreferredRole)),
		coreCap:          coreCap,
		ramCapGiB:        ramCapGiB,
		slotCap:          slotCap,
	}
}

func sliceContainsFold(haystack []string, needle string) bool {
	n := strings.TrimSpace(needle)
	if n == "" {
		return false
	}
	for _, item := range haystack {
		if strings.EqualFold(strings.TrimSpace(item), n) {
			return true
		}
	}
	return false
}

func hasAllCapabilitiesFold(caps, required []string) bool {
	for _, req := range required {
		r := strings.TrimSpace(req)
		if r == "" {
			continue
		}
		if !sliceContainsFold(caps, r) {
			return false
		}
	}
	return true
}

// scoreSingleCandidate evaluates one host candidate with zero heap allocations.
// Returns rejectReason != "" when ineligible.
func scoreSingleCandidate(h *HostCandidate, cfg *scoreHostConfig, profile *TaskProfile) (score int64, degraded bool, rejectReason string) {
	capInfo := &h.Capacity
	peerID := strings.TrimSpace(h.PeerID)
	if h.IsLocal && peerID == "" {
		peerID = "local"
	}

	if h.IsLocal {
		if cfg.policy == PlacementPolicyMeshOnly {
			return 0, false, "mesh_only_excludes_local"
		}
		if (capInfo.MaxLocalWorkers > 0 || capInfo.CPUCores > 0) && capInfo.FreeSlots < cfg.minFree {
			return 0, false, "insufficient_free_slots"
		}
	} else {
		if cfg.policy == PlacementPolicyLocalOnly {
			return 0, false, "local_only_policy"
		}
		if !h.Online {
			return 0, false, "offline"
		}
		if h.ProtoVersion != ComlinkProtoV2 && h.ProtoVersion != ComlinkProtoV3 {
			return 0, false, "proto_v2_required"
		}
		if !h.HelloVerified {
			return 0, false, "hello_unverified"
		}
		if !h.Allowed {
			return 0, false, "not_allowlisted"
		}
		if h.AcceptsSelfKnown && !capInfo.AcceptsSelf {
			return 0, false, "peer_rejects_self"
		}
		if !capInfo.UpdatedAt.IsZero() && cfg.now.Sub(capInfo.UpdatedAt) > cfg.maxStale {
			return 0, false, "stale_capacity"
		}
		if h.AuthQuarantined {
			return 0, false, "auth_breaker_quarantined"
		}
		if ok, reason := isPeerAuthHealthy(capInfo, cfg.now); !ok {
			return 0, false, reason
		}
		if capInfo.FreeSlots < cfg.minFree {
			return 0, false, "insufficient_free_slots"
		}
		if profile.RequireGitRef && !capInfo.SupportsGitRefRemote {
			return 0, false, "missing_git_ref_remote"
		}
	}

	if reqHK := strings.TrimSpace(profile.RequiredHostKind); reqHK != "" && !sliceContainsFold(capInfo.HostKinds, reqHK) {
		return 0, false, "host_kind_mismatch"
	}
	if len(profile.RequiredCapabilities) > 0 && !hasAllCapabilitiesFold(capInfo.Capabilities, profile.RequiredCapabilities) {
		return 0, false, "missing_required_capability"
	}

	legacyPreModeARemote := !h.IsLocal && len(capInfo.AvailableTools) == 0 && capInfo.CPUCores == 0 && !h.AcceptsSelfKnown
	if cfg.isZeroTokenModeB {
		if (!h.IsLocal && !(legacyPreModeARemote && cfg.taskKind == TaskKindBuildTest)) || len(capInfo.AvailableTools) > 0 {
			if !hasModeBTool(capInfo.AvailableTools, cfg.taskKind) {
				return 0, false, "missing_mode_b_tool"
			}
		}
		if capInfo.InboundMax > 0 && capInfo.InboundActive >= capInfo.InboundMax {
			return 0, false, "inbound_exec_sem_full"
		}
	}

	hasMemReported := capInfo.MemTotalBytes > 0 || capInfo.MemAvailBytes > 0
	if hasMemReported && capInfo.MemAvailBytes < cfg.minRAM {
		return 0, false, "low_avail_ram"
	}
	if capInfo.DiskFreeBytes > 0 && capInfo.DiskFreeBytes < DefaultMinDiskFreeBytes {
		return 0, false, "low_disk_space"
	}
	if capInfo.SwapUsedBytes > DefaultMaxSwapLowRAMBytes && hasMemReported && capInfo.MemAvailBytes < DefaultLowRAMSwapCeiling {
		return 0, false, "high_swap_low_ram"
	}

	famPct, famKnown := extractHostQuotaPct(capInfo.FamilyQuotaPct, profile.ModelFamily)
	bucketPct, bucketKnown := extractHostQuotaPct(capInfo.BucketQuotaPct, profile.ModelBucket)
	if !cfg.isZeroTokenModeB {
		if famKnown && famPct <= 0 {
			return 0, false, "family_quota_exhausted"
		}
		if bucketKnown && bucketPct <= 2 {
			return 0, false, "bucket_quota_low"
		}
	}

	memAvailGiB := int(capInfo.MemAvailBytes >> 30)
	swapUsedGiB := int64(capInfo.SwapUsedBytes >> 30)
	degraded = IsHostDegraded(*capInfo, h.IsLocal && profile.LocalUnderPressure)

	score = int64(minInt(capInfo.FreeSlots, cfg.slotCap))*4 +
		int64(minInt(capInfo.CPUCores, cfg.coreCap))*4 +
		int64(clampIntRange(capInfo.CPUIdlePct, 0, 100))*3 +
		int64(minInt(memAvailGiB, cfg.ramCapGiB))*4

	swapPen := swapUsedGiB * 80
	if swapPen > 400 {
		swapPen = 400
	}
	psiPen := capInfo.CPUPressureSomeAvg10Milli / 250
	if psiPen < 0 {
		psiPen = 0
	}
	if psiPen > 200 {
		psiPen = 200
	}
	score -= swapPen
	score -= psiPen

	if h.IsLocal {
		if degraded {
			score -= 250
		} else {
			score += 300
		}
		if cfg.policy == PlacementPolicyPreferMesh {
			score -= 500
		}
	}

	role := strings.ToLower(strings.TrimSpace(capInfo.RoleHint))
	switch {
	case cfg.prefRole != "" && role == cfg.prefRole:
		score += 120
	case profile.HeavyCompute && role == "worker":
		score += 80
	case role == "edge" && cfg.prefRole != "edge":
		score -= 200
	}

	if capInfo.SupportsGitRefRemote {
		score += 75
	}
	if prefHK := strings.TrimSpace(profile.PreferredHostKind); prefHK != "" && sliceContainsFold(capInfo.HostKinds, prefHK) {
		score += 140
	}
	if profile.RepoFP != "" && slices.Contains(capInfo.WarmRepoFingerprints, profile.RepoFP) {
		score += 150
	}
	if capInfo.GoCacheWarm {
		score += 50
	}
	if capInfo.DualLaneReady {
		score += 40
	}
	if profile.StickyPeer != "" && peerID == profile.StickyPeer && !(h.IsLocal && (degraded || cfg.policy == PlacementPolicyPreferMesh)) {
		score += ScoreHostStickyBonus
	}

	if !cfg.isZeroTokenModeB {
		score += int64(bucketPct)*3 + int64(famPct)*2
		if capInfo.WakeP95Ms > 0 {
			pen := capInfo.WakeP95Ms / 50
			if pen > 250 {
				pen = 250
			}
			score -= pen
		}
	}
	if capInfo.RTTMs > 0 {
		pen := capInfo.RTTMs / 2
		if pen > 200 {
			pen = 200
		}
		score -= pen
	}
	if profile.SpreadBatch && !h.IsLocal {
		usedSlots := capInfo.ActiveWorkers
		if capInfo.MaxLocalWorkers > 0 && capInfo.MaxLocalWorkers-capInfo.FreeSlots > usedSlots {
			usedSlots = capInfo.MaxLocalWorkers - capInfo.FreeSlots
		}
		if usedSlots > 0 {
			// Keep the per-slot penalty uncapped for SpreadBatch so oversubscribed
			// waves (usedSlots > MaxLocalWorkers) keep spreading evenly across hosts.
			score -= int64(usedSlots) * 18
		}
	}
	return score, degraded, ""
}

func scoreHostCandidates(local HostCandidate, includeLocal bool, peers []HostCandidate, profile TaskProfile) ScoreHostResult {
	cfg := prepareScoreHostConfig(&profile)

	totalCands := len(peers)
	if includeLocal {
		totalCands++
	}
	ranked := make([]ScoredHostCandidate, 0, totalCands)
	var rejected []RejectedHostCandidate

	evalOne := func(h *HostCandidate) {
		peerID := strings.TrimSpace(h.PeerID)
		if h.IsLocal && peerID == "" {
			peerID = "local"
		}
		sc, deg, rej := scoreSingleCandidate(h, &cfg, &profile)
		if rej != "" {
			rejected = append(rejected, RejectedHostCandidate{
				PeerID:  peerID,
				IsLocal: h.IsLocal,
				Reason:  rej,
			})
			return
		}
		ranked = append(ranked, ScoredHostCandidate{
			PeerID:   peerID,
			IsLocal:  h.IsLocal,
			Score:    sc,
			Degraded: deg,
			Capacity: h.Capacity,
		})
	}
	if includeLocal {
		evalOne(&local)
	}
	for i := range peers {
		evalOne(&peers[i])
	}

	if len(ranked) == 0 && profile.SpreadBatch && profile.MinFreeSlots <= 1 && !cfg.isZeroTokenModeB {
		hasFullRemote := false
		for _, r := range rejected {
			if !r.IsLocal && r.Reason == "insufficient_free_slots" {
				hasFullRemote = true
				break
			}
		}
		if hasFullRemote {
			// Remote InboundDaemonHandler bounds live execution via execSem and starts
			// taskTimeout only after acquisition, so oversubscribed batch spawns can queue
			// across otherwise-healthy full peers without relaxing any other safety gate.
			queueCfg := cfg
			queueCfg.minFree = 0
			for i := range peers {
				h := &peers[i]
				sc, deg, rej := scoreSingleCandidate(h, &queueCfg, &profile)
				if rej != "" {
					continue
				}
				ranked = append(ranked, ScoredHostCandidate{
					PeerID:   strings.TrimSpace(h.PeerID),
					IsLocal:  false,
					Score:    sc,
					Degraded: deg,
					Capacity: h.Capacity,
				})
			}
		}
	}

	slices.SortFunc(ranked, func(a, b ScoredHostCandidate) int {
		if a.Score != b.Score {
			if a.Score > b.Score {
				return -1
			}
			return 1
		}
		if a.IsLocal != b.IsLocal {
			if a.IsLocal {
				return -1
			}
			return 1
		}
		if a.PeerID < b.PeerID {
			return -1
		}
		if a.PeerID > b.PeerID {
			return 1
		}
		return 0
	})

	if len(ranked) == 0 {
		errMsg := "no eligible host candidate available"
		if cfg.policy == PlacementPolicyMeshOnly {
			errMsg = "mesh_only placement failed: no eligible Comlink v2 peer available"
		}
		if summary := summarizeRejectedHosts(rejected); summary != "" {
			errMsg += " (" + summary + ")"
		}
		return ScoreHostResult{
			Rejected:        rejected,
			FailClosedError: errMsg,
		}
	}

	winner := ranked[0]
	var switched, retained bool
	if profile.StickyPeer != "" {
		if winner.PeerID == profile.StickyPeer {
			retained = true
		} else {
			for idx := range ranked {
				if ranked[idx].PeerID != profile.StickyPeer {
					continue
				}
				stickyCand := ranked[idx]
				allowStickyHold := !(stickyCand.IsLocal && (stickyCand.Degraded || cfg.policy == PlacementPolicyPreferMesh))
				stickyRawScore := stickyCand.Score - ScoreHostStickyBonus
				if allowStickyHold && (winner.Score-stickyRawScore) < ScoreHostSwitchMargin {
					winner = stickyCand
					retained = true
				} else {
					switched = true
				}
				break
			}
		}
	}

	winnerCopy := winner
	return ScoreHostResult{
		Winner:         &winnerCopy,
		Ranked:         ranked,
		Rejected:       rejected,
		Switched:       switched,
		RetainedSticky: retained,
	}
}

func hasModeBTool(tools []string, taskKind string) bool {
	if len(tools) == 0 {
		return false
	}
	hasCmdExec := slices.Contains(tools, "cmd_exec")
	if taskKind == TaskKindGateWitness {
		return slices.Contains(tools, "gate_witness") || hasCmdExec
	}
	return hasCmdExec
}

func summarizeRejectedHosts(rejected []RejectedHostCandidate) string {
	if len(rejected) == 0 {
		return ""
	}
	counts := make(map[string]int, len(rejected))
	for _, r := range rejected {
		reason := strings.TrimSpace(r.Reason)
		if reason == "" {
			reason = "unknown"
		}
		counts[reason]++
	}
	reasons := make([]string, 0, len(counts))
	for reason := range counts {
		reasons = append(reasons, reason)
	}
	sort.Strings(reasons)
	parts := make([]string, 0, len(reasons))
	for _, reason := range reasons {
		parts = append(parts, fmt.Sprintf("%s=%d", reason, counts[reason]))
	}
	return fmt.Sprintf("rejected %d: %s", len(rejected), strings.Join(parts, ", "))
}

func extractHostQuotaPct(m map[string]int, explicitKey string) (int, bool) {
	if len(m) == 0 {
		return 0, false
	}
	explicitKey = strings.TrimSpace(explicitKey)
	if explicitKey != "" {
		if pct, ok := lookupQuotaPct(m, explicitKey); ok {
			return pct, true
		}
		return 0, false
	}
	best := 0
	for _, v := range m {
		if v > best {
			best = v
		}
	}
	return best, true
}

// PeerSelectionRequest describes target workload constraints for choosing the
// healthiest online, verified v2 remote Comlink host peer.
type PeerSelectionRequest struct {
	TargetFamily         string
	TargetBucket         string
	PreferredRole        string // e.g. "general", "worker", "verifier_farm", "edge"
	PreferredHostKind    string
	RequiredHostKind     string
	RequiredCapabilities []string
	RequireGitRef        bool
	MinFreeSlots         int           // defaults to 1 when <= 0
	MaxStaleness         time.Duration // defaults to 90s when <= 0
	ExcludePeers         map[string]bool
	Now                  time.Time // optional clock override (defaults to time.Now())
	SwarmID              string
	TaskKind             string
	HeavyCompute         bool
	RepoFP               string
	StickyPeer           string
	MinAvailRAMBytes     uint64
}

func collectRemoteCandidatesFromSnapshot(snap *peerDirectorySnapshot, exclude map[string]bool, now time.Time) []HostCandidate {
	if snap == nil || len(snap.entries) == 0 {
		return nil
	}
	peers := make([]HostCandidate, 0, len(snap.entries))
	for i := range snap.entries {
		ent := &snap.entries[i]
		if !ent.hasCircuit || exclude[ent.peerNumber] {
			continue
		}
		capInfo := effectiveCapacityForEntry(ent, now)
		if capInfo.ComputeQuote != nil {
			if capInfo.UpdatedAt.IsZero() || now.Sub(capInfo.UpdatedAt) > defaultComputeQuoteMaxAge || !isFreshComputeQuote(*capInfo.ComputeQuote, now) {
				capInfo.ComputeQuote = nil
			}
		}
		peers = append(peers, HostCandidate{
			PeerID:              ent.peerNumber,
			IsLocal:             false,
			Capacity:            capInfo,
			Online:              ent.online,
			ProtoVersion:        ent.protoVersion,
			HelloVerified:       ent.helloVerified,
			Allowed:             ent.allowedOutbound,
			AcceptsSelfKnown:    ent.acceptsSelfKnown,
			SupportsAgreementV3: ent.supportsAgreementV3,
		})
	}
	return peers
}

func estimateDurationHistP95Ms(snap telemetry.DurationHistSnapshot) int64 {
	if snap.Count == 0 {
		return 0
	}
	target := (snap.Count*95 + 99) / 100
	if target < 1 {
		target = 1
	}
	ordered := []struct {
		label string
		ms    int64
	}{
		{"<=1ms", 1},
		{"<=5ms", 5},
		{"<=25ms", 25},
		{"<=100ms", 100},
		{"<=500ms", 500},
		{"<=2s", 2000},
		{"<=10s", 10000},
		{"<=60s", 60000},
	}
	var cum uint64
	for _, b := range ordered {
		cum += snap.Buckets[b.label]
		if cum >= target {
			return b.ms
		}
	}
	if snap.MaxNs > 0 {
		return int64(snap.MaxNs / uint64(time.Millisecond))
	}
	return 60000
}

func (f *PeerSessions) peerSupportsPacketMesh(peerNum string) bool {
	if f == nil || peerNum == "" {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if c := f.circuits[peerNum]; c != nil {
		return capabilitySliceContains(c.peerCapabilities, ComlinkCapPacketMesh) ||
			capabilitySliceContains(c.capacity.Capabilities, ComlinkCapPacketMesh)
	}
	return false
}

func (f *PeerSessions) peerDaemonPublicKey(peerNum string) ed25519.PublicKey {
	if f == nil || peerNum == "" {
		return nil
	}
	f.mu.Lock()
	c := f.circuits[peerNum]
	var pub ed25519.PublicKey
	if c != nil && c.peerPub != nil && len(c.peerPub.Signing) == ed25519.PublicKeySize {
		pub = slices.Clone(c.peerPub.Signing)
	}
	f.mu.Unlock()
	return pub
}
