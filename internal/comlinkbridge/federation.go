package comlinkbridge

import (
	"container/list"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/comlinkconfig"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
)

const (
	ComlinkProtoV1          = 1
	ComlinkProtoV2          = 2
	ComlinkProtoV3          = 3
	NexumProtocolVersion    = "v3.0.0"
	ComlinkAgreementV2      = "comlink-agreement-v2"
	ComlinkAgreementV3      = "comlink-agreement-v3"
	ComlinkCapROCommitSync  = "comlink/ro-commit-sync-v1"
	ComlinkCapPacketMesh    = "packet_mesh"
	ComlinkCapWorkspaceWake = "comlink/workspace-wake-v1"
	ComlinkCapMidTaskTaper  = "comlink/mid-task-taper-v1"
	ComlinkCapDataChannelV2 = "comlink/data-channel-v2"

	defaultSyncedCommitTTL = 45 * time.Minute
	defaultBundleCacheTTL  = 2 * time.Minute
	maxSyncedCommitEntries = 4096
	maxBundleCacheEntries  = 32

	EnvAllowedParents                = comlinkconfig.EnvAllowedParents
	EnvAllowedWorkers                = comlinkconfig.EnvAllowedWorkers
	FederationStateFilename          = "comlink_federation.json"
	FederationDaemonKeyFilename      = "comlink_daemon.key"
	DefaultHelloTimeout              = 2 * time.Second
	DefaultHeartbeatInterval         = 15 * time.Second
	DefaultWorkspaceAnnounceInterval = 30 * time.Second
	DefaultRemoteLeaseTimeout        = 5 * time.Minute
	DefaultMsgIDCacheMax             = 65536
	DefaultMsgIDCacheTTL             = 15 * time.Minute
	DefaultRedialBaseDelay           = 1 * time.Second
	DefaultRedialMaxDelay            = 45 * time.Second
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
	OpSpeculumExecReq     = "speculum_exec_req"
	OpSpeculumExecResp    = "speculum_exec_resp"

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
// remote decision evaluation (Track 4), or Speculum remote execution (Wave 3).
func IsKnownFederationOp(op string) bool {
	if IsSpeculumExecOp(op) {
		return true
	}
	if !bridgeAPrintableASCII(op) {
		return false
	}
	out, err := DecideBridgeAFederationKnownOp(DecideBridgeAFederationKnownOpInput{Raw: op})
	return err == nil && out.Result
}

func parseEnvTruthy(raw string) bool {
	norm := strings.ToLower(strings.TrimSpace(raw))
	if !bridgeAPrintableASCII(norm) {
		return false
	}
	out, err := DecideBridgeAFederationEnvTruthy(DecideBridgeAFederationEnvTruthyInput{Raw: norm})
	return err == nil && out.Result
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
		ComlinkCapFari,
		ComlinkCapROCommitSync,
		ComlinkCapDataLanes,
		ComlinkCapTaskBatch,
		ComlinkCapMidTaskTaper,
		ComlinkCapWorkspaceWake,
		ComlinkCapArtifactRange,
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
	ErrPeerKeyPinMismatch = comlinkconfig.ErrPeerKeyPinMismatch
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
	WarmReposComplete         bool              `json:"warm_repos_complete,omitempty"`
	SupportsColdRepoBootstrap bool              `json:"supports_cold_repo_bootstrap,omitempty"`
	GoCacheWarm               bool              `json:"gocache_warm,omitempty"`
	AvailableTools            []string          `json:"available_tools,omitempty"`
	SpeculumOperatorID        string            `json:"speculum_operator_id,omitempty"`
	SpeculumPublicKey         string            `json:"speculum_public_key,omitempty"`
	ComputeQuote              *compute.Quote    `json:"compute_quote,omitempty"`
	AuthExpiresAt             time.Time         `json:"auth_expires_at,omitempty,omitzero"`
	AuthCheckedAt             time.Time         `json:"auth_checked_at,omitempty,omitzero"`
	AuthOK                    bool              `json:"auth_ok,omitempty"`
	// Labels / Taints are the host's self-advertised scheduling metadata
	// (NECTERE_NODE_LABELS / NECTERE_NODE_TAINTS). Coordinators merge them with
	// operator overrides and derived nectere.io/* system labels; see node_labels.go.
	Labels map[string]string `json:"labels,omitempty"`
	Taints []NodeTaint       `json:"taints,omitempty"`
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
	if len(c.Labels) > 0 {
		out.Labels = make(map[string]string, len(c.Labels))
		for k, v := range c.Labels {
			out.Labels[k] = v
		}
	}
	if len(c.Taints) > 0 {
		out.Taints = append([]NodeTaint(nil), c.Taints...)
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
	MsgID      string    `json:"msg_id"`
	Op         string    `json:"op"`
	SwarmID    string    `json:"swarm_id,omitempty"`
	MemberName string    `json:"member_name,omitempty"`
	TaskName   string    `json:"task_name,omitempty"`
	FrameJSON  string    `json:"frame_json"`
	EnqueuedAt time.Time `json:"enqueued_at"`
	Ephemeral  bool      `json:"-"` // chunk frames live in outboundTransfers; excluded from comlink_federation.json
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
	fariLink                   *coordinationLink
	fariMembers                map[streamKey]taskEnrollment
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
	dataChannelV2              bool     // true once mutual ComlinkCapDataChannelV2 negotiated and enabled on callID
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
	boundClient                Carrier
	streams                    map[streamKey]*virtualStream
	queuedOutbound             []queuedOutbound
	transferSem                chan struct{} // per-peer cap on concurrent outbound SendTransfer loops
	seenArtifactAck            atomic.Bool   // true once peer has sent at least one OpArtifactAck (enables ACK-paced release)
	lastActivity               time.Time
	lastHeartbeat              time.Time
	disconnectedAt             time.Time
	lastDropReason             string
	redialCancel               context.CancelFunc
	redialWake                 chan struct{} // per-attempt cap-1 wake signal (never closed)
	redialing                  bool
	pactumAgreement            *pactum.Agreement
	pactumPeerPolicy           *pactum.Policy
}

// remoteOpMessage is the v2 Comlink JSON frame envelope.
// DelegationGrantRaw, RollupRaw, BlackboardSeedRaw, and BlackboardEntryRaw remain
// json.RawMessage in Wave 1 so comlinkbridge compiles cleanly independent of Wave 2
// swarm structs; Wave 3 (t7b) binds concrete *swarm types via FederationHooks.
type remoteOpMessage struct {
	// Set only by the verified Fari decoder. Survives code-sync deferral,
	// which clears MsgID after deduplication.
	fariBinding, fariDispatchID string

	NectereOp    string                    `json:"nectere_op"`
	ProtoVersion int                       `json:"nectere_proto,omitempty"`
	MsgID        string                    `json:"msg_id,omitempty"`
	OperationID  string                    `json:"operation_id,omitempty"`
	SwarmID      string                    `json:"swarm_id,omitempty"`
	MemberName   string                    `json:"member_name,omitempty"`
	TaskName     string                    `json:"task_name,omitempty"`
	TaskID       string                    `json:"task_id,omitempty"`
	Generation   uint64                    `json:"generation,omitempty"`
	SpecRevision int                       `json:"spec_revision,omitempty"`
	Slot         string                    `json:"slot,omitempty"`
	Content      string                    `json:"content,omitempty"`
	Summary      string                    `json:"summary,omitempty"`
	Outcome      nex.WorkOutcome           `json:"outcome,omitempty"`
	Dissent      bool                      `json:"dissent,omitempty"`
	Assessment   string                    `json:"assessment,omitempty"`
	Attestation  *nex.ExecutionAttestation `json:"attestation,omitempty"`

	// Task & review dispatch fields
	Purpose            string                       `json:"purpose,omitempty"`
	AcceptanceCriteria string                       `json:"acceptance_criteria,omitempty"`
	Outputs            []string                     `json:"outputs,omitempty"`
	DissentPolicy      string                       `json:"dissent_policy,omitempty"`
	Witnesses          []string                     `json:"witnesses,omitempty"`
	Assignee           string                       `json:"assignee,omitempty"`
	ReportSummary      string                       `json:"report_summary,omitempty"`
	ArtifactDigest     string                       `json:"artifact_digest,omitempty"`
	ArtifactPreview    string                       `json:"artifact_preview,omitempty"`
	ArtifactTransferID string                       `json:"artifact_transfer_id,omitempty"`
	ArtifactSHA256     string                       `json:"artifact_sha256,omitempty"`
	Brief              string                       `json:"brief,omitempty"`
	Agent              string                       `json:"agent,omitempty"`
	ModelRequested     string                       `json:"model_requested,omitempty"`
	GuideID            string                       `json:"guide_id,omitempty"`
	GuideDigest        string                       `json:"guide_sha256,omitempty"`
	GuideRole          string                       `json:"guide_role,omitempty"`
	GuideTier          string                       `json:"guide_tier,omitempty"`
	Eligibility        *modelguide.EligibilityFacts `json:"eligibility,omitempty"`
	ModelEnum          string                       `json:"model_enum,omitempty"`
	ModelLabel         string                       `json:"model_label,omitempty"`
	CostTier           string                       `json:"cost_tier,omitempty"`
	PermissionPolicy   string                       `json:"permission_policy,omitempty"`
	WorkspaceURIs      []string                     `json:"workspace_uris,omitempty"`
	OwnedPaths         []string                     `json:"owned_paths,omitempty"`
	ReadPaths          []string                     `json:"read_paths,omitempty"`
	SiblingScopes      []swarm.SiblingTaskScope     `json:"sibling_scopes,omitempty"`
	ReadOnly           bool                         `json:"read_only,omitempty"`
	ReworkNotes        string                       `json:"rework_notes,omitempty"`
	ConvID             string                       `json:"conv_id,omitempty"`
	Dissenter          string                       `json:"dissenter,omitempty"`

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
	RepoMissing     bool     `json:"repo_missing,omitempty"`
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

	// Resumable Portus pull envelopes (OpArtifactRangeReq / OpArtifactRangeResp / signed WorkReport manifest)
	ArtifactPull      bool                      `json:"artifact_pull,omitempty"`
	SignedWorkReport  *SignedWorkReportManifest `json:"signed_work_report,omitempty"`
	ArtifactRangeReq  *ArtifactRangeRequest     `json:"artifact_range_req,omitempty"`
	ArtifactRangeResp *ArtifactRangeResponse    `json:"artifact_range_resp,omitempty"`

	// Pactum cross-host boundary negotiation & enforcement (Wave 3C)
	PactumPolicy          *pactum.Policy    `json:"pactum_policy,omitempty"`
	PactumApproval        *pactum.Approval  `json:"pactum_approval,omitempty"`
	PactumAgreement       *pactum.Agreement `json:"pactum_agreement,omitempty"`
	PactumAgreementDigest string            `json:"pactum_agreement_digest,omitempty"`
	PactumRevision        int               `json:"pactum_revision,omitempty"`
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
	OnTaskDispatch             func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnReviewRequest            func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnTaskCancel               func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnTaskProgress             func(ctx context.Context, meta InboundMessageContext, progress RemoteTaskProgress)
	OnMidTaskTaper             func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnWorkReportCodeSync       func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, taskName string, gen int, codeSync *CodeSyncSpec) error
	OnChildSwarmDispatch       func(ctx context.Context, meta InboundMessageContext, swarmID, parentTaskName, childSwarmID string, grantRaw, blackboardSeedRaw json.RawMessage, codeSync *CodeSyncSpec) error
	OnChildSwarmPrune          func(ctx context.Context, meta InboundMessageContext, swarmID, childSwarmID, reason string) error
	OnChildRollupReturn        func(ctx context.Context, meta InboundMessageContext, swarmID, parentTaskName, childSwarmID string, rollupRaw json.RawMessage, proofArchive []byte, codeSync *CodeSyncSpec) error
	OnBlackboardPromote        func(ctx context.Context, meta InboundMessageContext, swarmID string, entryRaw json.RawMessage) error
	OnAccordVoteRequest        func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, gateID string, payload json.RawMessage) error
	OnAccordVoteSubmit         func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, gateID, optionID, rationale string, payload json.RawMessage) error
	OnBoardDelta               func(ctx context.Context, meta InboundMessageContext, swarmID string, deltaRaw json.RawMessage) error
	OnHostCapacity             func(ctx context.Context, peerNumber string, cap HostCapacity)
	OnRemoteTokenUsage         func(ctx context.Context, meta InboundMessageContext, swarmID, memberName string, tokenUsage map[string]uint64)
	OnRemoteTokenUsageDetail   func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, taskName string, generation uint64, usage lsclient.TokenUsage)
	OnRepoSyncProbe            func(ctx context.Context, peerNumber, repoFingerprint string) ([]string, error)
	OnRepoSyncProbeWithURIs    func(ctx context.Context, peerNumber, repoFingerprint string, workspaceURIs []string) ([]string, error)
	OnRepoSyncBootstrapAllowed func(ctx context.Context, meta InboundMessageContext, repoFingerprint string) bool
	OnTransferComplete         func(ctx context.Context, peerNumber, transferID, kind, sha256Hex string, data []byte)
	OnBackpressure             func(ctx context.Context, peerNumber string, queueDepth int, dropped uint64)
	OnLeaseExpired             func(rec RemoteDispatchRecord)
	OnWorkspaceAnnounce        func(ctx context.Context, meta InboundMessageContext, announce swarm.RemoteWorkspaceAnnounce) (needFullSync bool)
	OnWorkspaceLeaseDelta      func(ctx context.Context, meta InboundMessageContext, delta swarm.RemoteWorkspaceLeaseDelta) (needFullSync bool)
	OnWorkspaceMessage         func(ctx context.Context, meta InboundMessageContext, ev swarm.WorkspaceEvent) error
	OnWorkspaceBlackboard      func(ctx context.Context, meta InboundMessageContext, ev swarm.WorkspaceEvent) error
	OnWorkspacePeerOnline      func(ctx context.Context, peerNumber, peerPubID string)
	OnWorkspacePeerOffline     func(peerNumber string)
	OnPeerProfile              func(ctx context.Context, peerNumber string, profile IntroductionProfile, verified bool)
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
	RedialMaxDelay            time.Duration // default 45s
	MaxTransferBytes          int64         // default NECTERE_COMLINK_MAX_TRANSFER_MB (32 MiB)
	ChunkTempDir              string
	StoreBackend              string // "sqlite" (default) or "json" (defaults to NECTERE_FEDERATION_STORE)
	DualLane                  bool   // opt-in secondary bulk callID per peer (or NECTERE_COMLINK_DUAL_LANE=true)
	// AllowColdBootstrapSend explicitly overrides NECTERE_COMLINK_COLD_BOOTSTRAP_SEND=1
	// when non-nil; when nil, NECTERE_COMLINK_COLD_BOOTSTRAP_SEND is checked dynamically.
	AllowColdBootstrapSend  *bool
	DataLaneCount           int           // optional striped secondary data callIDs per peer (0 disables in unit tests; Start wires DataLanesFromEnv())
	TaskBatchWindow         time.Duration // optional micro-batch coalescing window for OpTaskDispatchBatch (0 disables in unit tests; Start wires TaskBatchWindowFromEnv())
	AutoCheckpointWorkspace bool          // opt-in workspace dirty snapshot (ScopedPaths=["."], never mutates HEAD)
	MaxCalls                int           // negotiated handset max_calls (1..128, defaults to DefaultMaxCalls)
	LocalCapacityFn         func() HostCapacity
	Hooks                   FederationHooks
}

// ParseAllowedParents parses NECTERE_COMLINK_ALLOWED_PARENTS:
// comma-separated "<peerBase36>" or "<peerBase36>=<rootPubID>" entries.
// Empty input returns an empty map (fail-closed default).
func ParseAllowedParents(raw string) (map[string]string, error) {
	return comlinkconfig.ParsePeerAllowlist(raw, EnvAllowedParents)
}

// ParseAllowedWorkers parses NECTERE_COMLINK_ALLOWED_WORKERS:
// comma-separated "<peerBase36>" or "<peerBase36>=<pubID>" entries for outbound compute workers.
func ParseAllowedWorkers(raw string) (map[string]string, error) {
	return comlinkconfig.ParsePeerAllowlist(raw, EnvAllowedWorkers)
}

// ParseWorkspacePeers parses NECTERE_COMLINK_WORKSPACE_PEERS:
// comma-separated "<peerBase36>" or "<peerBase36>=<rootPubID>" entries for symmetric workspace mesh peers.
func ParseWorkspacePeers(raw string) (map[string]string, error) {
	return comlinkconfig.ParsePeerAllowlist(raw, EnvWorkspacePeers)
}

func parseFederationAllowlists(parentsRaw, workersRaw, wsPeersRaw string) (allowed, workers, wsPeers map[string]string, err error) {
	var errs []error
	parse := func(raw string, fn func(string) (map[string]string, error), envName string) map[string]string {
		m, e := fn(raw)
		if e != nil {
			errs = append(errs, fmt.Errorf("invalid %s: %w", envName, e))
			return make(map[string]string)
		}
		return m
	}
	allowed = parse(parentsRaw, ParseAllowedParents, EnvAllowedParents)
	workers = parse(workersRaw, ParseAllowedWorkers, EnvAllowedWorkers)
	wsPeers = parse(wsPeersRaw, ParseWorkspacePeers, EnvWorkspacePeers)
	return allowed, workers, wsPeers, errors.Join(errs...)
}

func stripConflictingAllowlistPins(allowed, workers, wsPeers map[string]string) {
	lists := []struct {
		name string
		m    map[string]string
	}{{EnvAllowedParents, allowed}, {EnvAllowedWorkers, workers}, {EnvWorkspacePeers, wsPeers}}
	for i := range lists {
		for j := i + 1; j < len(lists); j++ {
			for peerNum, pinA := range lists[i].m {
				if pinB, ok := lists[j].m[peerNum]; ok && pinA != "" && pinB != "" && pinA != pinB {
					log.Printf("[comlinkbridge/federation] rejecting peer %.16s due to conflicting Ed25519 key pins across %s (%s) and %s (%s)",
						peerNum, lists[i].name, pinA, lists[j].name, pinB)
					delete(lists[i].m, peerNum)
					delete(lists[j].m, peerNum)
				}
			}
		}
	}
}

func fallbackDuration(v, d time.Duration) time.Duration {
	if v > 0 {
		return v
	}
	return d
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
	// Per-peer git_ref fetch-failure cooldown, restored on restart.
	GitRefFailures      int       `json:"git_ref_failures,omitempty"`
	GitRefCooldownUntil time.Time `json:"git_ref_cooldown_until,omitzero"`
}

// RemoteChildRecord tracks an active or completed federated child swarm in
// daemon-wide persistence (<dataDir>/comlink_federation.json, NOT per-swarm nexum.db).
type RemoteChildRecord struct {
	ChildSwarmID        string                     `json:"child_swarm_id"`
	ParentSwarmID       string                     `json:"parent_swarm_id"`
	ParentTaskName      string                     `json:"parent_task_name,omitempty"`
	ParentTaskID        string                     `json:"parent_task_id,omitempty"`
	ParentPeerNumber    string                     `json:"parent_peer_number,omitempty"`
	ChildPeerNumber     string                     `json:"child_peer_number,omitempty"`
	DelegatePubID       string                     `json:"delegate_pub_id,omitempty"`
	DelegationGrantHash string                     `json:"delegation_grant_hash,omitempty"`
	Direction           string                     `json:"direction"` // "inbound" | "outbound"
	Status              string                     `json:"status"`    // "active" | "completed" | "pruned" | "returned"
	CoordinatorConvID   string                     `json:"coordinator_conv_id,omitempty"`
	CodeSyncMode        string                     `json:"code_sync_mode,omitempty"`
	CodeSyncRepoDir     string                     `json:"code_sync_repo_dir,omitempty"`
	CodeSyncBaseSHA     string                     `json:"code_sync_base_sha,omitempty"`
	PolicySHA           string                     `json:"policy_sha256,omitempty"`
	ProtectedScope      *modelguide.ProtectedScope `json:"protected_scope,omitempty"`
	CreatedAt           time.Time                  `json:"created_at"`
	UpdatedAt           time.Time                  `json:"updated_at"`

	// Pointer-free scalar tail.
	RemoteMemberQuota int `json:"remote_member_quota,omitempty"`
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
func NewFederationBridge(client Carrier, swarms SwarmFederationAPI) *FederationBridge {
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
func NewFederationBridgeWithOptions(client Carrier, swarms SwarmFederationAPI, opts FederationOptions) *FederationBridge {
	client = normalizeCarrier(client)
	dir := strings.TrimSpace(opts.DataDir)
	allowed, workers, wsPeers, allowErr := parseFederationAllowlists(opts.AllowedParentsRaw, opts.AllowedWorkersRaw, opts.WorkspacePeersRaw)
	stripConflictingAllowlistPins(allowed, workers, wsPeers)
	var startupErr error
	if allowErr != nil {
		startupErr = allowErr
		log.Printf("[comlinkbridge/federation] %v", allowErr)
	} else if cfgErrs := NodeConfigErrors(); len(cfgErrs) > 0 {
		startupErr = fmt.Errorf("invalid node scheduling config: %w", errors.Join(cfgErrs...))
		log.Printf("[comlinkbridge/federation] %v", startupErr)
	}
	var permit *statebackend.JournalPermit
	if startupErr == nil {
		permit, startupErr = statebackend.ConfiguredJournal(context.Background(), dir)
	}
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
	helloTimeout := fallbackDuration(opts.HelloTimeout, DefaultHelloTimeout)
	hbInterval := fallbackDuration(opts.HeartbeatInterval, DefaultHeartbeatInterval)
	wsAnnInterval := fallbackDuration(opts.WorkspaceAnnounceInterval, DefaultWorkspaceAnnounceInterval)
	leaseTimeout := fallbackDuration(opts.RemoteLeaseTimeout, DefaultRemoteLeaseTimeout)
	redialBase := fallbackDuration(opts.RedialBaseDelay, DefaultRedialBaseDelay)
	redialMax := fallbackDuration(opts.RedialMaxDelay, DefaultRedialMaxDelay)
	maxXfer := opts.MaxTransferBytes
	if maxXfer <= 0 {
		maxXfer = MaxTransferBytesFromEnv()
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
	var allowColdSend *bool
	if opts.AllowColdBootstrapSend != nil {
		v := *opts.AllowColdBootstrapSend
		allowColdSend = &v
	}
	f := &PeerSessions{
		daemonID:                  id,
		daemonPub:                 pub,
		dualLane:                  dualLane,
		allowColdBootstrapSend:    allowColdSend,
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
		repoProbes:                make(map[string]repoProbeWaiter),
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
	f.clientSupportsDataChannelV2.Store(client != nil && client.SupportsBinaryDataChannel())
	f.registerDataChannelHandlers(client)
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

// CircuitSnapshot describes the public observable state of one hostCircuit (for diagnostics & tests).
type CircuitSnapshot struct {
	FariActive        bool
	PeerNumber        string
	CallID            string
	BulkCallID        string
	DataLaneCount     int
	DataChannelV2     bool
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

// WorkReportRequest carries the payload sent by a remote worker daemon to its
// parent swarm host via FederationBridge.SendWorkReport.
type WorkReportRequest struct {
	SwarmID          string
	MemberName       string
	TaskName         string
	Generation       uint64
	Slot             string
	Content          string
	Summary          string
	Outcome          nex.WorkOutcome
	Attestation      *nex.ExecutionAttestation
	TokenUsage       map[string]uint64
	UsageDetail      *lsclient.TokenUsage
	Capacity         *HostCapacity
	CodeSync         *PreparedCodeSync
	WorkReport       *StageWorkReport
	SignedWorkReport *SignedWorkReportManifest
}

// WitnessReviewRequest carries the payload sent by a remote verifier daemon to
// its parent swarm host via FederationBridge.SendWitnessReview.
type WitnessReviewRequest struct {
	SwarmID     string
	MemberName  string
	TaskName    string
	Generation  uint64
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

func resetHandshakeStateLocked(c *hostCircuit) {
	c.answered = false
	c.helloVerified = false
	c.helloCallID = ""
	c.helloNonce = ""
	c.fariLink = nil
	c.peerNonce = ""
	c.echoedPeer = false
	c.protoVersion = 0
	c.helloSentAt = time.Time{}
	c.peerPub = nil
	c.peerPubID = ""
	c.peerHelloSeen = false
	c.peerDualLane = false
	c.dataChannelV2 = false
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

// JitterDurationCapped returns jitterDuration(d) capped at maxDelay when
// maxDelay > 0.
func JitterDurationCapped(d, maxDelay time.Duration) time.Duration {
	j := jitterDuration(d)
	if maxDelay > 0 && j > maxDelay {
		return maxDelay
	}
	return j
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
	pc.GitRefFailures, pc.GitRefCooldownUntil = peerGitRefCooldownState(c.peerNumber)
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
