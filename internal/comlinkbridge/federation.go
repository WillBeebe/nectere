package comlinkbridge

import (
	"container/list"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	ComlinkProtoV1       = 1
	ComlinkProtoV2       = 2
	ComlinkProtoV3       = 3
	NexumProtocolVersion = "v3.0.0"
	ComlinkAgreementV2   = "comlink-agreement-v2"
	ComlinkAgreementV3   = "comlink-agreement-v3"

	EnvAllowedParents           = "NECTERE_COMLINK_ALLOWED_PARENTS"
	FederationStateFilename     = "comlink_federation.json"
	FederationDaemonKeyFilename = "comlink_daemon.key"
	DefaultHelloTimeout              = 2 * time.Second
	DefaultHeartbeatInterval         = 15 * time.Second
	DefaultWorkspaceAnnounceInterval = 30 * time.Second
	DefaultRemoteLeaseTimeout        = 5 * time.Minute
	DefaultMsgIDCacheMax             = 65536
	DefaultMsgIDCacheTTL             = 15 * time.Minute
	DefaultRedialBaseDelay           = 1 * time.Second
	DefaultRedialMaxDelay            = 30 * time.Second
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

	// EnvComlinkDualLane enables an optional second Comlink callID per peer circuit
	// dedicated to bulk OpArtifactChunk / OpArtifactAck frames (up to 64 peers per 128-call handset).
	EnvComlinkDualLane = "NECTERE_COMLINK_DUAL_LANE"
	// EnvHostRoleHint sets the advertised HostCapacity.RoleHint ("general", "worker", "verifier_farm", "edge").
	EnvHostRoleHint = "NECTERE_HOST_ROLE_HINT"
)

func comlinkDualLaneFromEnv() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(EnvComlinkDualLane))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// DefaultFederationCapabilities returns the canonical Nexum v3.0.0 and Comlink
// agreement capability identifiers advertised by this host on federation handshakes.
func DefaultFederationCapabilities() []string {
	return []string{
		"nexum/" + NexumProtocolVersion,
		ComlinkAgreementV3,
		ComlinkAgreementV2,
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
	MaxLocalWorkers      int               `json:"max_local_workers"`
	ActiveWorkers        int               `json:"active_workers"`
	ActiveSwarms         int               `json:"active_swarms,omitempty"`
	FreeSlots            int               `json:"free_slots"`
	RSSBytes             uint64            `json:"rss_bytes,omitempty"`
	WakeP95Ms            int64             `json:"wake_p95_ms,omitempty"`
	FamilyQuotaPct       map[string]int    `json:"family_quota_pct,omitempty"`
	BucketQuotaPct       map[string]int    `json:"bucket_quota_pct,omitempty"`
	RoleHint             string            `json:"role_hint,omitempty"`
	Models               []string          `json:"models,omitempty"`
	TokenUsage           map[string]uint64 `json:"token_usage,omitempty"`
	SupportsGitRefRemote bool              `json:"supports_git_ref_remote,omitempty"`
	NexumVersion         string            `json:"nexum_version,omitempty"`
	AgreementProtocol    string            `json:"agreement_protocol,omitempty"`
	Capabilities         []string          `json:"capabilities,omitempty"`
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
	Generation   uint64    `json:"generation,omitempty"`
	PeerNumber   string    `json:"peer_number"`
	DispatchedAt time.Time `json:"dispatched_at"`
}

type hostCircuit struct {
	peerNumber     string
	peerSpec       string
	callID         string
	bulkCallID     string // optional secondary lane dedicated to OpArtifactChunk / OpArtifactAck when DualLane is enabled
	bulkInbound    bool   // true when bulkCallID was accepted from an inbound ring
	bulkConfirmed  bool   // true once bulk traffic (OpArtifactChunk / OpArtifactAck) arrived on bulkCallID
	bulkDialing    bool
	bulkDialDone   chan struct{}
	bulkDropAt     time.Time // cooldown marker after bulk lane drop/dial error so SendTransfer avoids immediate redial loops
	peerHelloSeen         bool     // true once a signed v2/v3 OpHostHello was verified on this circuit
	peerDualLane          bool     // peer advertised DualLane=true in its signed OpHostHello
	peerNexumVersion      string   // advertised peer Nexum version (e.g. v3.0.0)
	peerAgreementProtocol string   // advertised peer agreement protocol (e.g. comlink-agreement-v3)
	peerCapabilities      []string // advertised peer capability tags
	state                 CircuitState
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
	lastDropReason string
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

	// Signed host_hello challenge & heartbeat/capacity fields
	DaemonPub        *nex.Public   `json:"daemon_pub,omitempty"`
	HelloNonce       string        `json:"hello_nonce,omitempty"`
	EchoNonce        string        `json:"echo_nonce,omitempty"`
	HelloSig         []byte        `json:"hello_sig,omitempty"`
	TargetNumber     string        `json:"target_number,omitempty"`
	Capacity          *HostCapacity `json:"capacity,omitempty"`
	NexumVersion      string        `json:"nexum_version,omitempty"`
	AgreementProtocol string        `json:"agreement_protocol,omitempty"`
	Capabilities      []string      `json:"capabilities,omitempty"`
	SentAtUnixMs      int64         `json:"sent_at_unix_ms,omitempty"`
	EchoSentAtUnixMs int64         `json:"echo_sent_at_unix_ms,omitempty"`
	HeartbeatAck     bool          `json:"heartbeat_ack,omitempty"`
	DualLane         bool          `json:"dual_lane,omitempty"`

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
	CodeSync       *CodeSyncSpec     `json:"code_sync,omitempty"`
	CodeSyncSHA256 string            `json:"code_sync_sha256,omitempty"`
	Chunk          *ChunkFrame       `json:"chunk,omitempty"`
	Ack        *ChunkAck         `json:"ack,omitempty"`
	QueueDepth int               `json:"queue_depth,omitempty"`
	Dropped    uint64            `json:"dropped,omitempty"`
	BoardDelta json.RawMessage   `json:"board_delta,omitempty"`
	TokenUsage map[string]uint64 `json:"token_usage,omitempty"`

	// Peer Workspace Bus mesh envelopes (v2 only; strictly authorized by NECTERE_COMLINK_WORKSPACE_PEERS)
	WorkspaceAnnounceRaw   json.RawMessage `json:"workspace_announce_raw,omitempty"`
	WorkspaceLeaseDeltaRaw json.RawMessage `json:"workspace_lease_delta_raw,omitempty"`
	WorkspaceEventRaw      json.RawMessage   `json:"workspace_event_raw,omitempty"`
	RequestFullSync        bool              `json:"request_full_sync,omitempty"`
	WorkspaceDigests       map[string]string `json:"workspace_digests,omitempty"`
	WorkspacePrefixes      []string          `json:"workspace_prefixes,omitempty"`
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
	OnTaskDispatch       func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnReviewRequest      func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error
	OnWorkReportCodeSync func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, taskName string, gen int, codeSync *CodeSyncSpec) error
	OnChildSwarmDispatch func(ctx context.Context, meta InboundMessageContext, swarmID, parentTaskName, childSwarmID string, grantRaw, blackboardSeedRaw json.RawMessage, codeSync *CodeSyncSpec) error
	OnChildSwarmPrune    func(ctx context.Context, meta InboundMessageContext, swarmID, childSwarmID, reason string) error
	OnChildRollupReturn  func(ctx context.Context, meta InboundMessageContext, swarmID, parentTaskName, childSwarmID string, rollupRaw json.RawMessage, proofArchive []byte, codeSync *CodeSyncSpec) error
	OnBlackboardPromote  func(ctx context.Context, meta InboundMessageContext, swarmID string, entryRaw json.RawMessage) error
	OnAccordVoteRequest  func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, gateID string, payload json.RawMessage) error
	OnAccordVoteSubmit   func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, gateID, optionID, rationale string, payload json.RawMessage) error
	OnBoardDelta         func(ctx context.Context, meta InboundMessageContext, swarmID string, deltaRaw json.RawMessage) error
	OnHostCapacity       func(ctx context.Context, peerNumber string, cap HostCapacity)
	OnRemoteTokenUsage   func(ctx context.Context, meta InboundMessageContext, swarmID, memberName string, tokenUsage map[string]uint64)
	OnRepoSyncProbe         func(ctx context.Context, peerNumber, repoFingerprint string) ([]string, error)
	OnRepoSyncProbeWithURIs func(ctx context.Context, peerNumber, repoFingerprint string, workspaceURIs []string) ([]string, error)
	OnTransferComplete     func(ctx context.Context, peerNumber, transferID, kind, sha256Hex string, data []byte)
	OnBackpressure         func(ctx context.Context, peerNumber string, queueDepth int, dropped uint64)
	OnLeaseExpired         func(rec RemoteDispatchRecord)
	OnWorkspaceAnnounce    func(ctx context.Context, meta InboundMessageContext, announce swarm.RemoteWorkspaceAnnounce) (needFullSync bool)
	OnWorkspaceLeaseDelta  func(ctx context.Context, meta InboundMessageContext, delta swarm.RemoteWorkspaceLeaseDelta) (needFullSync bool)
	OnWorkspaceMessage     func(ctx context.Context, meta InboundMessageContext, ev swarm.WorkspaceEvent) error
	OnWorkspaceBlackboard  func(ctx context.Context, meta InboundMessageContext, ev swarm.WorkspaceEvent) error
	OnWorkspacePeerOnline  func(ctx context.Context, peerNumber, peerPubID string)
	OnWorkspacePeerOffline func(peerNumber string)
	OnPeerProfile          func(ctx context.Context, peerNumber string, profile IntroductionProfile, verified bool)
}

// FederationOptions configures optional FederationBridge v2 behavior.
type FederationOptions struct {
	DataDir                   string
	SelfNumber                string
	AllowedParentsRaw         string        // defaults to os.Getenv(NECTERE_COMLINK_ALLOWED_PARENTS)
	WorkspacePeersRaw         string        // parsed strictly disjoint from AllowedParentsRaw
	HostLabel                 string        // defaults to NECTERE_HOST_LABEL or short os.Hostname()
	DaemonIdentity            *nex.Identity // auto-generated when nil
	HelloTimeout              time.Duration // default 2s
	HeartbeatInterval         time.Duration // default 15s
	WorkspaceAnnounceInterval time.Duration // default 30s
	RemoteLeaseTimeout        time.Duration // default 5m
	MsgIDCacheMax      int           // default 65536
	MsgIDCacheTTL      time.Duration // default 15m
	RedialBaseDelay    time.Duration // default 1s
	RedialMaxDelay     time.Duration // default 30s
	MaxTransferBytes   int64         // default NECTERE_COMLINK_MAX_TRANSFER_MB (32 MiB)
	ChunkTempDir       string
	StoreBackend       string // "sqlite" (default) or "json" (defaults to NECTERE_FEDERATION_STORE)
	DualLane           bool   // opt-in secondary bulk callID per peer (or NECTERE_COMLINK_DUAL_LANE=true)
	MaxCalls           int    // negotiated handset max_calls (1..128, defaults to DefaultMaxCalls)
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
	Version          int                    `json:"version"`
	DaemonPubID      string                 `json:"daemon_pub_id,omitempty"`
	UpdatedAt        time.Time              `json:"updated_at"`
	Circuits         []persistedCircuit     `json:"circuits,omitempty"`
	ActiveDispatches []RemoteDispatchRecord `json:"active_dispatches,omitempty"`
	RemoteChildren   []RemoteChildRecord    `json:"remote_children,omitempty"`
	SeenGrantNonces  []SeenGrantNonce       `json:"seen_grant_nonces,omitempty"`
}

// FederationBridge implements swarm.FederationDispatcher (and swarm.FederationRawHookDispatcher)
// over host-multiplexed E2EE Comlink circuits (1 callID per remote Nectere host daemon
// supporting arbitrary concurrent (swarmID, memberName) virtual streams).
type FederationBridge struct {
	swarms SwarmFederationAPI

	daemonID  nex.Identity
	daemonPub nex.Public

	statePath                 string
	storeBackend              string
	store                     federationStore
	dualLane                  bool
	helloTimeout              time.Duration
	heartbeatInterval         time.Duration
	workspaceAnnounceInterval time.Duration
	remoteLeaseTimeout        time.Duration
	redialBaseDelay           time.Duration
	redialMaxDelay            time.Duration
	maxTransferBytes          int64
	hostLabel                 string
	explicitHostLabel         bool

	reassembler       *ChunkReassembler
	outboundTransfers *outboundTransferCache
	msgDedup          *msgIDCache

	mu                sync.Mutex
	client            *Client
	selfNumber        string
	maxCalls          int
	allowedParents    map[string]string // peerBase36 -> optional 64-hex Ed25519 rootPubID pin
	workspacePeers    map[string]string // peerBase36 -> optional 64-hex Ed25519 pubID pin (strictly disjoint from allowedParents)
	localCapacityFn   func() HostCapacity
	hooks             FederationHooks
	circuits          map[string]*hostCircuit           // peerNumber -> hostCircuit
	peerProfiles      map[string]*peerProfileRecord     // peerNumber -> verified introduction.Profile directory entry
	callToPeer        map[string]string                 // callID -> peerNumber
	memberToPeer      map[string]string                 // memberKey(swarmID, memberName) -> peerNumber
	authorizedStreams map[string]map[streamKey]struct{} // peerNumber -> authorized (swarmID, memberName)
	activeDispatches  map[string]*RemoteDispatchRecord  // dispatchKey -> record
	remoteChildren    map[string]*RemoteChildRecord     // childSwarmID -> record
	seenGrantNonces   map[string]SeenGrantNonce         // nonceKey -> anti-replay record
	completedXfers    map[string]*completedTransferEntry
	pendingXferOps    map[string][]pendingTransferOp
	repoProbes        map[string]chan []string                   // probeID -> tips channel
	lastSentWSDigest  map[string]map[string]string               // peerNumber -> repoFP -> sha256
	lastPeerWSDigest  map[string]map[string]string               // peerNumber -> repoFP -> sha256
	localWSAnnounces  map[string]swarm.RemoteWorkspaceAnnounce   // repoFP -> latest summarized announce
	stateSeq          uint64
	hasSQLStore       bool
	bgCancel          context.CancelFunc
	bgDone            chan struct{}
	redialWG          sync.WaitGroup
	closed            bool

	persistMu           sync.Mutex
	lastPersistedSeq    uint64
	lastFullSnapshotSeq uint64
	maxPointPersistSeq  uint64
	childPersistSeq     map[string]uint64
	noncePersistSeq     map[string]uint64
	wsSendMu            sync.Mutex
}

var (
	_ swarm.FederationDispatcher       = (*FederationBridge)(nil)
	_ swarm.RemoteTaskReworkDispatcher = (*FederationBridge)(nil)
	_ swarm.WorkspaceMeshDispatcher    = (*FederationBridge)(nil)
	_ swarm.FederationPeerDirectory    = (*FederationBridge)(nil)
	_ swarm.FederationBridgeStatus     = (*FederationBridge)(nil)
	_ remoteWorkReportAuthorizer       = (*swarm.Manager)(nil)
	_ remoteWorkReportGenSubmitter     = (*swarm.Manager)(nil)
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
		AllowedParentsRaw: strings.TrimSpace(os.Getenv(EnvAllowedParents)),
		WorkspacePeersRaw: strings.TrimSpace(os.Getenv(EnvWorkspacePeers)),
		HostLabel:         defaultHostLabel(),
		StoreBackend:      strings.TrimSpace(os.Getenv(EnvFederationStore)),
		DualLane:          comlinkDualLaneFromEnv(),
	})
}

// NewFederationBridgeWithOptions builds a FederationBridge with explicit persistence,
// allowlist, timeout, and hook configuration.
func NewFederationBridgeWithOptions(client *Client, swarms SwarmFederationAPI, opts FederationOptions) *FederationBridge {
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
	wsPeers, err := ParseAllowedParents(opts.WorkspacePeersRaw)
	if err != nil {
		log.Printf("[comlinkbridge/federation] invalid %s (%v); failing closed with empty workspace peer allowlist", EnvWorkspacePeers, err)
		wsPeers = make(map[string]string)
	}
	// Reject any peer whose Ed25519 key pins conflict across allowedParents and workspacePeers.
	for peerNum, aPin := range allowed {
		if wPin, ok := wsPeers[peerNum]; ok && aPin != "" && wPin != "" && aPin != wPin {
			log.Printf("[comlinkbridge/federation] rejecting peer %.16s due to conflicting Ed25519 key pins across %s (%s) and %s (%s)",
				peerNum, EnvAllowedParents, aPin, EnvWorkspacePeers, wPin)
			delete(allowed, peerNum)
			delete(wsPeers, peerNum)
		}
	}

	hostLabel := strings.TrimSpace(opts.HostLabel)
	explicitHostLabel := hostLabel != ""
	if hostLabel == "" {
		hostLabel = defaultHostLabel()
	}

	reassembler, err := NewChunkReassembler(opts.ChunkTempDir, maxXfer, DefaultTransferTTL)
	if err != nil {
		log.Printf("[comlinkbridge/federation] warning: chunk reassembler init failed: %v", err)
	}

	statePath := ""
	storeBackend := strings.TrimSpace(opts.StoreBackend)
	var store federationStore
	dir := strings.TrimSpace(opts.DataDir)
	if dir != "" {
		statePath = filepath.Join(dir, FederationStateFilename)
		store = openFederationStoreIfSQLite(dir, statePath, storeBackend)
	}
	var id nex.Identity
	var pub nex.Public
	if opts.DaemonIdentity != nil {
		id = *opts.DaemonIdentity
		pub, _ = id.Public()
	} else {
		id, pub = loadOrCreateDaemonIdentity(dir)
	}
	dualLane := opts.DualLane || comlinkDualLaneFromEnv()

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

	f := &FederationBridge{
		swarms:                    swarms,
		daemonID:                  id,
		daemonPub:                 pub,
		statePath:                 statePath,
		storeBackend:              storeBackend,
		store:                     store,
		hasSQLStore:               store != nil,
		dualLane:                  dualLane,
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
		workspacePeers:            wsPeers,
		localCapacityFn:           opts.LocalCapacityFn,
		hooks:                     opts.Hooks,
		circuits:                  make(map[string]*hostCircuit),
		peerProfiles:              make(map[string]*peerProfileRecord),
		callToPeer:                make(map[string]string),
		memberToPeer:              make(map[string]string),
		authorizedStreams:         make(map[string]map[streamKey]struct{}),
		activeDispatches:          make(map[string]*RemoteDispatchRecord),
		remoteChildren:            make(map[string]*RemoteChildRecord),
		seenGrantNonces:           make(map[string]SeenGrantNonce),
		completedXfers:            make(map[string]*completedTransferEntry),
		pendingXferOps:            make(map[string][]pendingTransferOp),
		repoProbes:                make(map[string]chan []string),
		lastSentWSDigest:          make(map[string]map[string]string),
		lastPeerWSDigest:          make(map[string]map[string]string),
		localWSAnnounces:          make(map[string]swarm.RemoteWorkspaceAnnounce),
		childPersistSeq:           make(map[string]uint64),
		noncePersistSeq:           make(map[string]uint64),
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

// SetMaxCalls records the active handset's negotiated max_calls capacity (1..128).
func (f *FederationBridge) SetMaxCalls(maxCalls int) {
	if f == nil || maxCalls <= 0 {
		return
	}
	if maxCalls > MaxAllowedCalls {
		maxCalls = MaxAllowedCalls
	}
	f.mu.Lock()
	f.maxCalls = maxCalls
	f.mu.Unlock()
}

func (f *FederationBridge) daemonIdentity() nex.Identity { return f.daemonID }

// IsAllowedParent verifies fail-closed that peerNumber is in NECTERE_COMLINK_ALLOWED_PARENTS
// and satisfies any configured Ed25519 key pin on its active verified circuit.
func (f *FederationBridge) IsAllowedParent(peerNumber, peerPubID string) bool {
	if f == nil || !numberBase36Regex.MatchString(peerNumber) {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.allowedParents) == 0 {
		return false
	}
	pin, allowed := f.allowedParents[peerNumber]
	if !allowed {
		return false
	}
	if pin != "" {
		if c := f.circuits[peerNumber]; c != nil {
			if !c.helloVerified || c.peerPubID != pin {
				return false
			}
		} else if peerPubID != pin {
			return false
		}
		if peerPubID != "" && peerPubID != pin {
			return false
		}
	}
	return true
}

// IsWorkspacePeer verifies fail-closed that peerNumber is explicitly in
// NECTERE_COMLINK_WORKSPACE_PEERS (disjoint from allowedParents) and satisfies
// any configured Ed25519 key pin on its active verified v2 circuit.
func (f *FederationBridge) IsWorkspacePeer(peerNumber, peerPubID string) bool {
	if f == nil || !numberBase36Regex.MatchString(peerNumber) {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.workspacePeers) == 0 {
		return false
	}
	pin, allowed := f.workspacePeers[peerNumber]
	if !allowed {
		return false
	}
	if c := f.circuits[peerNumber]; c != nil {
		if c.protoVersion != ComlinkProtoV2 || !c.helloVerified {
			return false
		}
		if pin != "" && c.peerPubID != pin {
			return false
		}
	} else if pin != "" && peerPubID != pin {
		return false
	}
	if pin != "" && peerPubID != "" && peerPubID != pin {
		return false
	}
	return true
}

func (f *FederationBridge) isWorkspacePeerLocked(peerNumber string) bool {
	_, ok := f.workspacePeers[peerNumber]
	return ok
}

// CheckAndRecordGrantNonce checks if nonceKey was previously accepted (anti-replay)
// and atomically records and persists it in daemon-wide federation storage.
func (f *FederationBridge) CheckAndRecordGrantNonce(nonceKey string, expiresAt, now time.Time) bool {
	if f == nil || nonceKey == "" {
		return true
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	f.mu.Lock()
	useDirect := f.hasSQLStore
	var prunedKeys []string
	for k, rec := range f.seenGrantNonces {
		if !rec.ExpiresAt.IsZero() && now.After(rec.ExpiresAt.Add(1*time.Hour)) {
			delete(f.seenGrantNonces, k)
			if useDirect {
				prunedKeys = append(prunedKeys, k)
			}
		}
	}
	if _, exists := f.seenGrantNonces[nonceKey]; exists {
		f.mu.Unlock()
		return true
	}
	var evictedKey string
	if len(f.seenGrantNonces) >= DefaultMsgIDCacheMax {
		// Evict oldest entry to keep persisted state bounded.
		var oldestKey string
		var oldestTime time.Time
		for k, rec := range f.seenGrantNonces {
			if oldestKey == "" || rec.SeenAt.Before(oldestTime) {
				oldestKey = k
				oldestTime = rec.SeenAt
			}
		}
		if oldestKey != "" {
			delete(f.seenGrantNonces, oldestKey)
			evictedKey = oldestKey
		}
	}
	gn := SeenGrantNonce{
		Key:       nonceKey,
		ExpiresAt: expiresAt,
		SeenAt:    now,
	}
	f.seenGrantNonces[nonceKey] = gn
	if useDirect {
		f.stateSeq++
		seq := f.stateSeq
		f.mu.Unlock()
		f.persistNonceRecord(gn, evictedKey, prunedKeys, now.Add(-1*time.Hour), seq)
		return false
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	f.persistSnapshot(snap, seq)
	return false
}

// UpsertRemoteChild records or updates a remote child swarm record in daemon-wide
// persistence (<dataDir>/comlink_federation.db or comlink_federation.json, NOT per-swarm nexum.db).
func (f *FederationBridge) UpsertRemoteChild(rec RemoteChildRecord) {
	if f == nil || rec.ChildSwarmID == "" {
		return
	}
	now := time.Now().UTC()
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = now
	}
	rec.UpdatedAt = now
	f.mu.Lock()
	if prev := f.remoteChildren[rec.ChildSwarmID]; prev != nil {
		if rec.CreatedAt.IsZero() || prev.CreatedAt.Before(rec.CreatedAt) {
			rec.CreatedAt = prev.CreatedAt
		}
		if rec.CodeSyncMode == "" {
			rec.CodeSyncMode = prev.CodeSyncMode
		}
		if rec.CodeSyncRepoDir == "" {
			rec.CodeSyncRepoDir = prev.CodeSyncRepoDir
		}
		if rec.CodeSyncBaseSHA == "" {
			rec.CodeSyncBaseSHA = prev.CodeSyncBaseSHA
		}
	}
	cp := rec
	f.remoteChildren[rec.ChildSwarmID] = &cp
	if f.hasSQLStore {
		f.stateSeq++
		seq := f.stateSeq
		f.mu.Unlock()
		f.persistChildUpsert(cp, seq)
		return
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	f.persistSnapshot(snap, seq)
}

func (f *FederationBridge) deleteRemoteChild(childSwarmID string) {
	if f == nil || childSwarmID == "" {
		return
	}
	f.mu.Lock()
	if _, exists := f.remoteChildren[childSwarmID]; !exists {
		f.mu.Unlock()
		return
	}
	delete(f.remoteChildren, childSwarmID)
	if f.hasSQLStore {
		f.stateSeq++
		seq := f.stateSeq
		f.mu.Unlock()
		f.persistChildDelete(childSwarmID, seq)
		return
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	f.persistSnapshot(snap, seq)
}

func isNonQueuedDispatchError(err error) bool {
	return errors.Is(err, ErrFrameTooLarge) || errors.Is(err, ErrOutboundQueueFull) || errors.Is(err, ErrRemoteParentUnsupported)
}

func (f *FederationBridge) recordOutboundChildForDispatch(peerNum, swarmID, parentTaskName, childSwarmID string, grantRaw json.RawMessage, codeSync *CodeSyncSpec) (created bool, err error) {
	if f == nil || strings.TrimSpace(childSwarmID) == "" || strings.TrimSpace(peerNum) == "" {
		return false, nil
	}
	rec := RemoteChildRecord{
		ChildSwarmID:    strings.TrimSpace(childSwarmID),
		ParentSwarmID:   strings.TrimSpace(swarmID),
		ParentTaskName:  strings.TrimSpace(parentTaskName),
		ChildPeerNumber: strings.TrimSpace(peerNum),
		Direction:       "outbound",
		Status:          "active",
	}
	if len(grantRaw) > 0 {
		if _, grant, pErr := parseChildDispatchPayload(grantRaw); pErr == nil && grant.ChildSwarmID != "" {
			rec.ParentTaskID = grant.ParentTaskID
			rec.DelegatePubID = grant.DelegatePubID
			rec.DelegationGrantHash = swarm.DelegationGrantHash(grant)
			rec.RemoteMemberQuota = grant.RemoteMemberQuota
			if rec.ParentSwarmID == "" {
				rec.ParentSwarmID = grant.ParentSwarmID
			}
		}
	}
	if codeSync != nil {
		rec.CodeSyncMode = codeSync.Mode
		rec.CodeSyncBaseSHA = codeSync.BaseSHA
		if rec.CodeSyncBaseSHA == "" {
			rec.CodeSyncBaseSHA = codeSync.CommitSHA
		}
	}
	now := time.Now().UTC()
	rec.CreatedAt = now
	rec.UpdatedAt = now
	f.mu.Lock()
	if prev := f.remoteChildren[rec.ChildSwarmID]; prev != nil {
		if prev.Direction != "outbound" || (prev.ChildPeerNumber != "" && prev.ChildPeerNumber != rec.ChildPeerNumber) {
			f.mu.Unlock()
			return false, fmt.Errorf("comlinkbridge: child swarm %q already registered with conflicting ownership (direction=%s peer=%.16s)", rec.ChildSwarmID, prev.Direction, prev.ChildPeerNumber)
		}
		if !prev.CreatedAt.IsZero() {
			rec.CreatedAt = prev.CreatedAt
		}
		if rec.ParentTaskID == "" {
			rec.ParentTaskID = prev.ParentTaskID
		}
		if rec.DelegatePubID == "" {
			rec.DelegatePubID = prev.DelegatePubID
		}
		if rec.DelegationGrantHash == "" {
			rec.DelegationGrantHash = prev.DelegationGrantHash
		}
		if rec.RemoteMemberQuota == 0 {
			rec.RemoteMemberQuota = prev.RemoteMemberQuota
		}
		if rec.CodeSyncMode == "" {
			rec.CodeSyncMode = prev.CodeSyncMode
		}
		if rec.CodeSyncRepoDir == "" {
			rec.CodeSyncRepoDir = prev.CodeSyncRepoDir
		}
		if rec.CodeSyncBaseSHA == "" {
			rec.CodeSyncBaseSHA = prev.CodeSyncBaseSHA
		}
	} else {
		created = true
	}
	cp := rec
	f.remoteChildren[rec.ChildSwarmID] = &cp
	if f.hasSQLStore {
		f.stateSeq++
		seq := f.stateSeq
		f.mu.Unlock()
		f.persistChildUpsert(cp, seq)
		return created, nil
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	f.persistSnapshot(snap, seq)
	return created, nil
}

// GetRemoteChild returns the persisted RemoteChildRecord for childSwarmID, if any.
func (f *FederationBridge) GetRemoteChild(childSwarmID string) (RemoteChildRecord, bool) {
	if f == nil || childSwarmID == "" {
		return RemoteChildRecord{}, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	rec := f.remoteChildren[childSwarmID]
	if rec == nil {
		return RemoteChildRecord{}, false
	}
	return *rec, true
}

// ListRemoteChildren returns a snapshot slice of all persisted RemoteChildRecords.
func (f *FederationBridge) ListRemoteChildren() []RemoteChildRecord {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]RemoteChildRecord, 0, len(f.remoteChildren))
	for _, rec := range f.remoteChildren {
		if rec != nil {
			out = append(out, *rec)
		}
	}
	return out
}

// TakeCompletedTransfer atomically retrieves and consumes a completed chunked transfer.
func (f *FederationBridge) TakeCompletedTransfer(peerNumber, transferID string) (kind, sha256Hex string, data []byte, ok bool) {
	if f == nil || transferID == "" {
		return "", "", nil, false
	}
	xferKey := scopedTransferKey(peerNumber, transferID)
	f.mu.Lock()
	defer f.mu.Unlock()
	ent, exists := f.completedXfers[xferKey]
	if !exists || ent == nil {
		return "", "", nil, false
	}
	delete(f.completedXfers, xferKey)
	return ent.kind, ent.sha256Hex, ent.data, true
}

// PeekCircuitStreams returns the active virtual (swarmID, memberName) streams for peerNumber.
func (f *FederationBridge) PeekCircuitStreams(peerNumber string) []streamKey {
	if f == nil || peerNumber == "" {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.circuits[peerNumber]
	if c == nil || len(c.streams) == 0 {
		return nil
	}
	out := make([]streamKey, 0, len(c.streams))
	for sk := range c.streams {
		out = append(out, sk)
	}
	return out
}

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
	defer f.mu.Unlock()
	for peerNum, aPin := range parsed {
		if wPin, ok := f.workspacePeers[peerNum]; ok && aPin != "" && wPin != "" && aPin != wPin {
			return fmt.Errorf("%w: conflicting key pins for peer %.16s across %s and %s",
				ErrPeerKeyPinMismatch, peerNum, EnvAllowedParents, EnvWorkspacePeers)
		}
	}
	f.allowedParents = parsed
	return nil
}

// SetWorkspacePeers updates the symmetric workspace peer allowlist from a comma-separated spec string.
func (f *FederationBridge) SetWorkspacePeers(raw string) error {
	parsed, err := ParseAllowedParents(raw)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for peerNum, wPin := range parsed {
		if aPin, ok := f.allowedParents[peerNum]; ok && aPin != "" && wPin != "" && aPin != wPin {
			return fmt.Errorf("%w: conflicting key pins for peer %.16s across %s and %s",
				ErrPeerKeyPinMismatch, peerNum, EnvAllowedParents, EnvWorkspacePeers)
		}
	}
	f.workspacePeers = parsed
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

// SetStateDir configures daemon-wide federation persistence in dir (SQLite WAL
// <dir>/comlink_federation.db by default with one-shot legacy JSON import, or
// atomic 0600 <dir>/comlink_federation.json when NECTERE_FEDERATION_STORE=json)
// and loads existing state.
func (f *FederationBridge) SetStateDir(dir string) error {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return nil
	}
	statePath := filepath.Join(dir, FederationStateFilename)

	f.persistMu.Lock()
	f.mu.Lock()
	closed := f.closed
	f.mu.Unlock()
	if closed {
		f.persistMu.Unlock()
		return nil
	}
	prevStore := f.store
	f.store = nil
	if prevStore != nil {
		_ = prevStore.Close()
	}
	newStore := openFederationStoreIfSQLite(dir, statePath, f.storeBackend)
	f.store = newStore
	f.lastPersistedSeq = 0
	f.lastFullSnapshotSeq = 0
	f.maxPointPersistSeq = 0
	clear(f.childPersistSeq)
	clear(f.noncePersistSeq)
	f.mu.Lock()
	f.statePath = statePath
	f.hasSQLStore = newStore != nil
	f.mu.Unlock()
	f.persistMu.Unlock()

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
	wsInterval := f.workspaceAnnounceInterval
	if wsInterval <= 0 {
		wsInterval = DefaultWorkspaceAnnounceInterval
	}
	f.mu.Unlock()

	go func() {
		defer close(done)
		hbTicker := time.NewTicker(hbInterval)
		reapTicker := time.NewTicker(min(hbInterval, 30*time.Second))
		wsTicker := time.NewTicker(wsInterval)
		defer hbTicker.Stop()
		defer reapTicker.Stop()
		defer wsTicker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-hbTicker.C:
				f.SendHeartbeats(ctx)
			case <-wsTicker.C:
				f.RefreshWorkspaceAnnounces(ctx)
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
	f.hasSQLStore = false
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
	f.persistMu.Lock()
	store := f.store
	f.store = nil
	f.persistMu.Unlock()
	if store != nil {
		_ = store.Close()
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
	if capInfo.NexumVersion == "" {
		capInfo.NexumVersion = NexumProtocolVersion
	}
	if capInfo.AgreementProtocol == "" {
		capInfo.AgreementProtocol = ComlinkAgreementV3
	}
	if len(capInfo.Capabilities) == 0 {
		capInfo.Capabilities = DefaultFederationCapabilities()
	}
	capInfo.UpdatedAt = time.Now().UTC()
	return capInfo
}

// CircuitSnapshot describes the public observable state of one hostCircuit (for diagnostics & tests).
type CircuitSnapshot struct {
	PeerNumber        string
	CallID            string
	BulkCallID        string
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

// PeerSupportsAgreementV3 reports whether peerNumber is online and advertised comlink-agreement-v3 / v3.0.0.
func (f *FederationBridge) PeerSupportsAgreementV3(peerNumber string) bool {
	snap, ok := f.CircuitInfo(peerNumber)
	if !ok {
		return false
	}
	return snap.State == CircuitOnline && snap.HelloVerified && snap.SupportsAgreementV3()
}

// CircuitInfo returns a point-in-time snapshot of the circuit for peerNumber.
func (f *FederationBridge) CircuitInfo(peerNumber string) (CircuitSnapshot, bool) {
	if f == nil {
		return CircuitSnapshot{}, false
	}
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
	nexVer := strings.TrimSpace(c.peerNexumVersion)
	if nexVer == "" {
		nexVer = strings.TrimSpace(c.capacity.NexumVersion)
	}
	agreeProto := strings.TrimSpace(c.peerAgreementProtocol)
	if agreeProto == "" {
		agreeProto = strings.TrimSpace(c.capacity.AgreementProtocol)
	}
	caps := mergeCapabilities(c.peerCapabilities, c.capacity.Capabilities)
	return CircuitSnapshot{
		PeerNumber:        c.peerNumber,
		CallID:            c.callID,
		BulkCallID:        c.bulkCallID,
		State:             c.state,
		ProtoVersion:      c.protoVersion,
		PeerPubID:         c.peerPubID,
		HelloVerified:     c.helloVerified,
		Inbound:           c.inbound,
		StreamCount:       len(c.streams),
		QueuedCount:       len(c.queuedOutbound),
		NexumVersion:      nexVer,
		AgreementProtocol: agreeProto,
		Capabilities:      caps,
		Capacity:          cloneHostCapacity(c.capacity),
		ActiveStreams:     streams,
	}, true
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

// PickHostForTaskFamily implements swarm.RemoteHostPicker.
func (f *FederationBridge) PickHostForTaskFamily(modelFamily string) (string, int, bool) {
	peer, capInfo, ok := f.PickHostForTask(modelFamily)
	if !ok {
		return "", 0, false
	}
	return peer, capInfo.FreeSlots, true
}

// SelectBestRemotePeerForTask implements swarm.RemotePeerSelector.
func (f *FederationBridge) SelectBestRemotePeerForTask(req swarm.RemotePeerSelectionRequest) (string, bool) {
	return f.SelectBestRemotePeer(PeerSelectionRequest{
		TargetFamily:  req.TargetFamily,
		TargetBucket:  req.TargetBucket,
		PreferredRole: req.PreferredRole,
		RequireGitRef: req.RequireGitRef,
		MinFreeSlots:  req.MinFreeSlots,
		MaxStaleness:  req.MaxStaleness,
		ExcludePeers:  req.ExcludePeers,
		Now:           req.Now,
	})
}

// PickHostForTask selects the online circuit with highest FreeSlots and healthy
// FamilyQuotaPct for modelFamily (ties broken by highest quota, lowest RTTMs, peerNumber).
func (f *FederationBridge) PickHostForTask(modelFamily string) (string, HostCapacity, bool) {
	if f == nil {
		return "", HostCapacity{}, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return "", HostCapacity{}, false
	}

	fam := strings.ToLower(strings.TrimSpace(modelFamily))
	var bestPeer string
	var bestCap HostCapacity
	bestScoreQuota := -1

	for peerNum, c := range f.circuits {
		if c == nil || c.state != CircuitOnline || c.capacity.FreeSlots <= 0 {
			continue
		}
		if c.protoVersion == ComlinkProtoV2 && !c.helloVerified {
			continue
		}
		if f.selfNumber != "" && peerNum == f.selfNumber {
			continue
		}
		// Enforce allowlist for inbound circuits and exclude workspace-only outbound circuits
		// unless also explicitly in allowedParents or already hosting delegation streams.
		_, allowedParent := f.allowedParents[peerNum]
		if c.inbound && !allowedParent {
			continue
		}
		if !c.inbound && f.isWorkspacePeerLocked(peerNum) && !allowedParent && len(c.streams) == 0 {
			continue
		}
		quota := 100
		if fam != "" && len(c.capacity.FamilyQuotaPct) > 0 {
			if pct, known := lookupQuotaPct(c.capacity.FamilyQuotaPct, fam); known {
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
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrV1MultiplexUnsupported)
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
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrV1MultiplexUnsupported)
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
		if existingCall != callID {
			_ = client.Hangup(ctx, callID)
		}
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

func (f *FederationBridge) swarmMetadata(swarmID string) (workspaceURIs []string, permissionPolicy string) {
	if f == nil || f.swarms == nil || swarmID == "" {
		return nil, ""
	}
	if rv := reflect.ValueOf(f.swarms); rv.Kind() == reflect.Ptr && rv.IsNil() {
		return nil, ""
	}
	getter, ok := f.swarms.(swarmSnapshotGetter)
	if !ok {
		return nil, ""
	}
	snap, found := getter.GetSwarm(swarmID)
	if !found || snap == nil {
		return nil, ""
	}
	if len(snap.WorkspaceURIs) > 0 {
		workspaceURIs = append([]string(nil), snap.WorkspaceURIs...)
	}
	return workspaceURIs, snap.PermissionPolicy
}

// PeerCapacity returns the latest advertised HostCapacity for peerNumber, if known.
func (f *FederationBridge) PeerCapacity(peerNumber string) (HostCapacity, bool) {
	if f == nil || strings.TrimSpace(peerNumber) == "" {
		return HostCapacity{}, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.circuits[strings.TrimSpace(peerNumber)]
	if c == nil {
		return HostCapacity{}, false
	}
	return cloneHostCapacity(c.capacity), true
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

func (f *FederationBridge) dropCompletedTransferIfOwnedLocked(xferKey, memberName string) {
	if xferKey == "" {
		return
	}
	ent, ok := f.completedXfers[xferKey]
	if !ok || ent == nil {
		return
	}
	if ent.memberName == "" || ent.memberName == normalizeMember(memberName) {
		delete(f.completedXfers, xferKey)
	}
}

func (f *FederationBridge) dropCompletedTransferIfOwned(peerNum, transferID, memberName string) {
	if f == nil || transferID == "" {
		return
	}
	xferKey := scopedTransferKey(peerNum, transferID)
	f.mu.Lock()
	f.dropCompletedTransferIfOwnedLocked(xferKey, memberName)
	f.mu.Unlock()
}

// authorizeWorkReportCodeSync fails closed unless f.swarms authoritatively confirms
// that memberName is an active TransportComlink member holding the live TaskLease
// for taskName in an active swarm, that the task is writable (!ReadOnly), that wireGen
// matches the authoritative live TaskRecord.Generation (never trusting wire over live),
// and that csSpec satisfies reverse code-sync mode/SHA/disjoint-ref constraints.
func (f *FederationBridge) authorizeWorkReportCodeSync(swarmID, memberName, taskName string, wireGen uint64, csSpec *CodeSyncSpec) (string, uint64, error) {
	if f == nil || f.swarms == nil {
		return "", 0, errors.New("swarm manager unavailable for authoritative code_sync authorization")
	}
	if rv := reflect.ValueOf(f.swarms); rv.Kind() == reflect.Ptr && rv.IsNil() {
		return "", 0, errors.New("swarm manager unavailable for authoritative code_sync authorization")
	}
	if csSpec == nil {
		return "", 0, fmt.Errorf("%w: nil code_sync spec", ErrInvalidGitSpec)
	}
	var (
		canonicalTask string
		liveGen       uint64
		err           error
	)
	if auth, ok := f.swarms.(remoteWorkReportAuthorizer); ok {
		canonicalTask, liveGen, err = auth.AuthorizeRemoteWorkReportCodeSync(swarmID, memberName, taskName, wireGen)
		if err != nil {
			return "", 0, err
		}
	} else if getter, ok := f.swarms.(swarmSnapshotGetter); ok {
		snap, found := getter.GetSwarm(swarmID)
		if !found || snap == nil {
			return "", 0, fmt.Errorf("swarm %q not found", swarmID)
		}
		if snap.Status != swarm.SwarmStatusActive {
			return "", 0, fmt.Errorf("swarm %q is not active (status=%s)", swarmID, snap.Status)
		}
		normMem := normalizeMember(memberName)
		mem := snap.Members[normMem]
		if mem == nil || mem.State == swarm.MemberStateKilled {
			return "", 0, fmt.Errorf("remote member @%s not found or killed", memberName)
		}
		if mem.Transport != swarm.TransportComlink {
			return "", 0, fmt.Errorf("member @%s is not a remote comlink member (transport=%q)", normMem, mem.Transport)
		}
		rec := snap.Tasks[strings.TrimSpace(taskName)]
		if rec == nil {
			return "", 0, fmt.Errorf("task %q not found", taskName)
		}
		if rec.Status != swarm.TaskStatusActive || rec.Lease == nil {
			return "", 0, fmt.Errorf("task %q is not active (status=%s)", rec.Name, rec.Status)
		}
		if normalizeMember(rec.Assignee) != normMem {
			return "", 0, fmt.Errorf("only leased worker @%s may apply code_sync on task %q (caller=@%s)", rec.Assignee, rec.Name, normMem)
		}
		if rec.ReadOnly {
			return "", 0, fmt.Errorf("task %q is read-only and cannot accept reverse code_sync", rec.Name)
		}
		if rec.Generation == 0 {
			return "", 0, fmt.Errorf("task %q has invalid generation 0", rec.Name)
		}
		if wireGen > 0 && wireGen != rec.Generation {
			return "", 0, fmt.Errorf("task %q generation mismatch: wire=%d live=%d", rec.Name, wireGen, rec.Generation)
		}
		if wireGen == 0 && rec.Generation > 1 {
			return "", 0, fmt.Errorf("task %q reverse code_sync requires explicit generation=%d on reworked task", rec.Name, rec.Generation)
		}
		canonicalTask = rec.Name
		liveGen = rec.Generation
	} else {
		return "", 0, errors.New("swarm API lacks authoritative lease/generation verification for reverse code_sync")
	}
	if canonicalTask == "" || liveGen == 0 || liveGen > 999999 {
		return "", 0, fmt.Errorf("%w: invalid authoritative task/generation (%q, %d)", ErrInvalidGitSpec, canonicalTask, liveGen)
	}
	switch csSpec.Mode {
	case CodeSyncModeGitBundle:
	case CodeSyncModeGitRef:
		expectedRef, rErr := BuildDisjointRefName(swarmID, canonicalTask, int(liveGen), CodeSyncDirectionOut)
		if rErr != nil {
			return "", 0, rErr
		}
		if csSpec.RefName != expectedRef {
			return "", 0, fmt.Errorf("%w: reverse git_ref %q does not match expected %q", ErrInvalidGitSpec, csSpec.RefName, expectedRef)
		}
	default:
		return "", 0, fmt.Errorf("%w: unsupported reverse code_sync mode %q", ErrInvalidGitSpec, csSpec.Mode)
	}
	if csSpec.CommitSHA != "" {
		if err := ValidateGitSHA(csSpec.CommitSHA); err != nil {
			return "", 0, err
		}
	}
	if csSpec.BaseSHA != "" {
		if err := ValidateGitSHA(csSpec.BaseSHA); err != nil {
			return "", 0, err
		}
	}
	return canonicalTask, liveGen, nil
}

func (f *FederationBridge) prepareTaskForwardCodeSync(
	ctx context.Context,
	peerNum, swarmID, normMem string,
	task *swarm.TaskRecord,
	wsURIs []string,
	peerSupportsGitRef bool,
) (*CodeSyncSpec, string) {
	if f == nil || task == nil || task.ReadOnly {
		return nil, ""
	}
	repoDir, repoFP := resolveLocalGitRepoFromURIs(ctx, wsURIs)
	if repoDir == "" || repoFP == "" {
		return nil, ""
	}
	probeCtx, probeCancel := context.WithTimeout(ctx, 5*time.Second)
	peerTips, probeErr := f.ProbeRepoHeadsWithURIs(probeCtx, peerNum, repoFP, wsURIs)
	probeCancel()
	if probeErr != nil {
		log.Printf("[comlinkbridge/federation] task_dispatch ProbeRepoHeads(peer=%.16s swarm=%s task=%s): %v; skipping code_sync",
			peerNum, swarmID, task.Name, probeErr)
		return nil, ""
	}
	gen := int(task.Generation)
	if gen <= 0 {
		gen = 1
	}
	prepReq := PrepareCodeSyncRequest{
		Mode:                     CodeSyncModeGitBundle,
		RepoDir:                  repoDir,
		SwarmID:                  swarmID,
		TaskName:                 task.Name,
		Generation:               gen,
		Direction:                CodeSyncDirectionIn,
		PeerTips:                 peerTips,
		MaxBundleBytes:           f.maxTransferBytes,
		PeerSupportsGitRefRemote: peerSupportsGitRef,
	}
	if len(task.OwnedPaths) > 0 {
		// ScopedPaths uses worktree.BuildScopedSnapshotCommit (ephemeral temp GIT_INDEX_FILE + commit-tree),
		// NEVER mutating parent HEAD or .git/index.
		prepReq.ScopedPaths = append([]string(nil), task.OwnedPaths...)
		prepReq.AutoCheckpoint = true
	} else {
		// Without ScopedPaths, NEVER enable AutoCheckpoint (which would run git add -A + commit on parent).
		// Dirty parent repos without a safe scoped snapshot skip gracefully.
		prepReq.AutoCheckpoint = false
	}
	prepared, prepErr := PrepareCodeSync(ctx, prepReq)
	if prepErr != nil {
		log.Printf("[comlinkbridge/federation] task_dispatch PrepareCodeSync(peer=%.16s swarm=%s task=%s): %v; skipping code_sync",
			peerNum, swarmID, task.Name, prepErr)
		return nil, ""
	}
	if prepared == nil || prepared.Spec.Mode == "" || prepared.Spec.Mode == CodeSyncModeNone {
		return nil, ""
	}
	specCopy := prepared.Spec
	var csSHA string
	if len(prepared.BundleBytes) > 0 {
		xferID, totalSHA, sErr := f.SendTransfer(ctx, peerNum, swarmID, normMem, task.Name, ChunkKindGitBundle, prepared.BundleBytes)
		if sErr != nil {
			log.Printf("[comlinkbridge/federation] task_dispatch SendTransfer(git_bundle peer=%.16s swarm=%s task=%s): %v; skipping code_sync",
				peerNum, swarmID, task.Name, sErr)
			return nil, ""
		}
		specCopy.TransferID = xferID
		csSHA = totalSHA
	}
	return &specCopy, csSHA
}

// DispatchRemoteTask opens a ProtocolVersionV2 agreement over the peer's hostCircuit
// and delivers task instructions via fail-closed SayFrame (chunking if >56000 B).
func (f *FederationBridge) DispatchRemoteTask(ctx context.Context, swarmID string, mem *swarm.MemberRecord, task *swarm.TaskRecord, witnessNames []string) error {
	return f.DispatchRemoteTaskWithNotes(ctx, swarmID, mem, task, witnessNames, "")
}

// DispatchRemoteTaskWithNotes opens a ProtocolVersionV2 agreement over the peer's
// hostCircuit, optionally prepares and streams forward CodeSync (Direction="in")
// without mutating parent HEAD/.git/index, and delivers task instructions + rework notes.
func (f *FederationBridge) DispatchRemoteTaskWithNotes(ctx context.Context, swarmID string, mem *swarm.MemberRecord, task *swarm.TaskRecord, witnessNames []string, reworkNotes string) error {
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
	peerSupportsGitRef := c.capacity.SupportsGitRefRemote
	normMem := normalizeMember(mem.Name)
	dKey := dispatchKey(swarmID, task.Name, mem.Name)
	f.activeDispatches[dKey] = &RemoteDispatchRecord{
		SwarmID:      swarmID,
		MemberName:   normMem,
		TaskName:     task.Name,
		Generation:   task.Generation,
		PeerNumber:   peerNum,
		DispatchedAt: time.Now().UTC(),
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	f.persistSnapshot(snap, seq)

	wsURIs, swarmPermPolicy := f.swarmMetadata(swarmID)
	costTier := task.CostTier
	if costTier == "" {
		costTier = mem.CostTier
	}
	permPolicy := mem.PermissionPolicy
	if permPolicy == "" {
		permPolicy = swarmPermPolicy
	}

	var codeSyncSpec *CodeSyncSpec
	var codeSyncSHA string
	if canSendNow && protoVer == ComlinkProtoV2 && !task.ReadOnly {
		codeSyncSpec, codeSyncSHA = f.prepareTaskForwardCodeSync(ctx, peerNum, swarmID, normMem, task, wsURIs, peerSupportsGitRef)
	}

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
		Brief:              mem.Brief,
		Agent:              mem.Agent,
		ModelRequested:     mem.ModelRequested,
		ModelEnum:          mem.ModelEnum,
		ModelLabel:         mem.ModelLabel,
		CostTier:           costTier,
		PermissionPolicy:   permPolicy,
		WorkspaceURIs:      wsURIs,
		OwnedPaths:         append([]string(nil), task.OwnedPaths...),
		ReadPaths:          append([]string(nil), task.ReadPaths...),
		ReadOnly:           task.ReadOnly,
		ReworkNotes:        strings.TrimSpace(reworkNotes),
		CodeSync:           codeSyncSpec,
		CodeSyncSHA256:     codeSyncSHA,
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
	normMem := normalizeMember(mem.Name)
	f.mu.Lock()
	client := f.client
	peerNum := f.memberToPeer[memberKey(swarmID, mem.Name)]
	if peerNum == "" && mem.Inherited && strings.TrimSpace(mem.ComlinkPeer) != "" {
		candidate := strings.TrimSpace(mem.ComlinkPeer)
		if cCand := f.circuits[candidate]; cCand != nil && cCand.state != CircuitClosed {
			peerNum = candidate
			sk := streamKey{SwarmID: swarmID, MemberName: normMem}
			if f.authorizedStreams[peerNum] == nil {
				f.authorizedStreams[peerNum] = make(map[streamKey]struct{})
			}
			f.authorizedStreams[peerNum][sk] = struct{}{}
			f.memberToPeer[memberKey(swarmID, mem.Name)] = peerNum
		}
	}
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

	wsURIs, swarmPermPolicy := f.swarmMetadata(swarmID)
	costTier := mem.CostTier
	if costTier == "" {
		costTier = task.CostTier
	}
	permPolicy := mem.PermissionPolicy
	if permPolicy == "" {
		permPolicy = swarmPermPolicy
	}

	op := remoteOpMessage{
		NectereOp:          OpReviewRequest,
		ProtoVersion:       protoVer,
		MsgID:              newMsgID(),
		SwarmID:            swarmID,
		MemberName:         normMem,
		TaskName:           task.Name,
		TaskID:             task.TaskID,
		Generation:         task.Generation,
		Purpose:            task.Purpose,
		Assignee:           task.Assignee,
		AcceptanceCriteria: task.AcceptanceCriteria,
		ReportSummary:      task.ReportSummary,
		ArtifactDigest:     artifactDigest,
		ArtifactPreview:    string(artifactBytes),
		Brief:              mem.Brief,
		Agent:              mem.Agent,
		ModelRequested:     mem.ModelRequested,
		ModelEnum:          mem.ModelEnum,
		ModelLabel:         mem.ModelLabel,
		CostTier:           costTier,
		PermissionPolicy:   permPolicy,
		WorkspaceURIs:      wsURIs,
		OwnedPaths:         append([]string(nil), task.OwnedPaths...),
		ReadPaths:          append([]string(nil), task.ReadPaths...),
		ReadOnly:           task.ReadOnly,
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
	Capacity    *HostCapacity
	CodeSync    *PreparedCodeSync
}

// SendWorkReport transmits an OpWorkReport frame back to peer (auto-chunking
// Content via 40 KiB SendTransfer + ArtifactTransferID + ArtifactSHA256 whenever
// ShouldChunkFrame(payload) is true) and delivers via sendFrameOrQueue.
func (f *FederationBridge) SendWorkReport(ctx context.Context, peer string, req WorkReportRequest) error {
	if f == nil {
		return errors.New("comlink federation bridge unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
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
	callID := c.callID
	protoVer := c.protoVersion
	if protoVer == 0 {
		protoVer = ComlinkProtoV2
	}
	canSendNow := c.answered && c.state == CircuitOnline && c.protoVersion != 0
	var localCapFn func() HostCapacity
	if req.Capacity == nil {
		localCapFn = f.localCapacityFn
	}
	f.mu.Unlock()

	var capPtr *HostCapacity
	if req.Capacity != nil {
		cp := cloneHostCapacity(*req.Capacity)
		capPtr = &cp
	} else if localCapFn != nil {
		localCap := cloneHostCapacity(localCapFn())
		if !localCap.SupportsGitRefRemote && strings.TrimSpace(os.Getenv(EnvComlinkGitRemote)) != "" {
			localCap.SupportsGitRefRemote = true
		}
		localCap.UpdatedAt = time.Now().UTC()
		capPtr = &localCap
	}

	var tokenUsage map[string]uint64
	if len(req.TokenUsage) > 0 {
		tokenUsage = make(map[string]uint64, len(req.TokenUsage))
		for k, v := range req.TokenUsage {
			tokenUsage[k] = v
		}
	}

	normMem := normalizeMember(req.MemberName)
	var codeSyncSpec *CodeSyncSpec
	var codeSyncSHA string
	if req.CodeSync != nil {
		specCopy := req.CodeSync.Spec
		if len(req.CodeSync.BundleBytes) > 0 {
			if specCopy.Mode == "" {
				specCopy.Mode = CodeSyncModeGitBundle
			}
			xferID, totalSHA, sErr := f.SendTransfer(ctx, peerNum, req.SwarmID, normMem, req.TaskName, ChunkKindGitBundle, req.CodeSync.BundleBytes)
			if sErr != nil {
				return sErr
			}
			specCopy.TransferID = xferID
			codeSyncSHA = totalSHA
		}
		if specCopy.Mode != "" && specCopy.Mode != CodeSyncModeNone {
			codeSyncSpec = &specCopy
		}
	}

	op := remoteOpMessage{
		NectereOp:      OpWorkReport,
		ProtoVersion:   protoVer,
		MsgID:          newMsgID(),
		SwarmID:        req.SwarmID,
		MemberName:     normMem,
		TaskName:       req.TaskName,
		Generation:     req.Generation,
		Slot:           req.Slot,
		Content:        req.Content,
		Summary:        req.Summary,
		Outcome:        req.Outcome,
		Attestation:    req.Attestation,
		TokenUsage:     tokenUsage,
		Capacity:       capPtr,
		CodeSync:       codeSyncSpec,
		CodeSyncSHA256: codeSyncSHA,
	}
	payload, err := json.Marshal(op)
	if err != nil {
		return err
	}

	if ShouldChunkFrame(payload) {
		if req.Content == "" {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
			return fmt.Errorf("%w: frame %s size %d exceeds chunk trigger %d with empty content", ErrFrameTooLarge, op.NectereOp, len(payload), FrameChunkTriggerBytes)
		}
		transferID, totalSHA, err := f.SendTransfer(ctx, peerNum, req.SwarmID, normMem, req.TaskName, ChunkKindArtifact, []byte(req.Content))
		if err != nil {
			return err
		}
		op.Content = ""
		op.ArtifactTransferID = transferID
		op.ArtifactSHA256 = totalSHA
		payload, err = json.Marshal(op)
		if err != nil {
			return err
		}
		if ShouldChunkFrame(payload) {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
			return fmt.Errorf("%w: frame %s metadata size %d exceeds chunk trigger %d", ErrFrameTooLarge, op.NectereOp, len(payload), FrameChunkTriggerBytes)
		}
	}

	if !canSendNow {
		return f.enqueueOutboundItem(peerNum, queuedOutbound{
			MsgID:      op.MsgID,
			Op:         op.NectereOp,
			SwarmID:    req.SwarmID,
			MemberName: normMem,
			TaskName:   req.TaskName,
			FrameJSON:  string(payload),
		})
	}
	return f.sendFrameOrQueue(ctx, peerNum, callID, op, payload)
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

// SendWitnessReview transmits an OpWitnessReview frame back to peer via sendFrameOrQueue.
func (f *FederationBridge) SendWitnessReview(ctx context.Context, peer string, req WitnessReviewRequest) error {
	if f == nil {
		return errors.New("comlink federation bridge unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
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
	callID := c.callID
	protoVer := c.protoVersion
	if protoVer == 0 {
		protoVer = ComlinkProtoV2
	}
	canSendNow := c.answered && c.state == CircuitOnline && c.protoVersion != 0
	f.mu.Unlock()

	normMem := normalizeMember(req.MemberName)
	op := remoteOpMessage{
		NectereOp:    OpWitnessReview,
		ProtoVersion: protoVer,
		MsgID:        newMsgID(),
		SwarmID:      req.SwarmID,
		MemberName:   normMem,
		TaskName:     req.TaskName,
		Dissent:      req.Dissent,
		Assessment:   req.Assessment,
		Attestation:  req.Attestation,
	}
	payload, err := json.Marshal(op)
	if err != nil {
		return err
	}
	if ShouldChunkFrame(payload) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return fmt.Errorf("%w: frame %s size %d exceeds chunk trigger %d", ErrFrameTooLarge, op.NectereOp, len(payload), FrameChunkTriggerBytes)
	}

	if !canSendNow {
		return f.enqueueOutboundItem(peerNum, queuedOutbound{
			MsgID:      op.MsgID,
			Op:         op.NectereOp,
			SwarmID:    req.SwarmID,
			MemberName: normMem,
			TaskName:   req.TaskName,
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
		kind:       kind,
		totalBytes: int64(len(payload)),
		frames:     frames,
	})

	f.ensureDualLaneForTransfer(ctx, peerNumber)

	f.mu.Lock()
	c := f.circuits[peerNumber]
	callID := ""
	canSendNow := false
	if c != nil {
		callID = f.circuitCallForOpLocked(c, OpArtifactChunk)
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
			f.outboundTransfers.Delete(transferID)
			observeChunkTransferTelemetry("outbound", kind, 0, int64(len(payload)), len(frames), 0, false, false)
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
	f.outboundTransfers.MarkSendDone(transferID)
	return transferID, totalSHA, nil
}

// DispatchChildSwarmRaw implements swarm.FederationRawHookDispatcher (v2 only) and
// records the outbound RemoteChildRecord before wire emission so inbound
// blackboard_promote and child_rollup_return ownership checks stay fail-closed.
func (f *FederationBridge) DispatchChildSwarmRaw(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, grantRaw, blackboardSeedRaw json.RawMessage) error {
	return f.DispatchChildSwarmWithSync(ctx, peer, swarmID, parentTaskName, childSwarmID, grantRaw, blackboardSeedRaw, nil)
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
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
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

// OutboundArtifactTransfer represents an extra chunked transfer sent ahead of child_rollup_return.
type OutboundArtifactTransfer struct {
	Kind    string
	Payload []byte
}

// DispatchChildSwarmWithSync streams optional git_bundle code-sync chunks and sends
// child_swarm_dispatch (v2 only) to peer.
func (f *FederationBridge) DispatchChildSwarmWithSync(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, grantRaw, blackboardSeedRaw json.RawMessage, codeSync *PreparedCodeSync) error {
	peerNum, protoVer, err := f.resolvePeerCircuit(ctx, peer)
	if err != nil {
		return err
	}
	if protoVer == ComlinkProtoV1 {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		return ErrRemoteParentUnsupported
	}
	var specPtr *CodeSyncSpec
	if codeSync != nil {
		specCopy := codeSync.Spec
		if len(codeSync.BundleBytes) > 0 {
			xferID, _, sErr := f.SendTransfer(ctx, peerNum, swarmID, "", parentTaskName, ChunkKindGitBundle, codeSync.BundleBytes)
			if sErr != nil {
				return sErr
			}
			specCopy.TransferID = xferID
		}
		specPtr = &specCopy
	}
	created, err := f.recordOutboundChildForDispatch(peerNum, swarmID, parentTaskName, childSwarmID, grantRaw, specPtr)
	if err != nil {
		return err
	}
	if err := f.sendV2RawOp(ctx, peerNum, remoteOpMessage{
		NectereOp:          OpChildSwarmDispatch,
		ProtoVersion:       ComlinkProtoV2,
		MsgID:              newMsgID(),
		SwarmID:            swarmID,
		ParentTaskName:     parentTaskName,
		ChildSwarmID:       childSwarmID,
		DelegationGrantRaw: grantRaw,
		BlackboardSeedRaw:  blackboardSeedRaw,
		CodeSync:           specPtr,
	}, true); err != nil {
		if created && isNonQueuedDispatchError(err) {
			f.deleteRemoteChild(childSwarmID)
		}
		return err
	}
	return nil
}

// ReturnChildRollupWithSync streams referenced output artifacts, optional reverse git_bundle
// code sync, and gzipped RemoteChildProofArchive (Kind="proof_archive"), then sends
// child_rollup_return carrying the signed ChildSwarmProofRollup.
func (f *FederationBridge) ReturnChildRollupWithSync(ctx context.Context, peer, swarmID, parentTaskName, childSwarmID string, rollupRaw json.RawMessage, proofArchive []byte, codeSync *PreparedCodeSync, extraArtifacts ...OutboundArtifactTransfer) error {
	peerNum, protoVer, err := f.resolvePeerCircuit(ctx, peer)
	if err != nil {
		return err
	}
	if protoVer == ComlinkProtoV1 {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		return ErrRemoteParentUnsupported
	}
	for _, art := range extraArtifacts {
		if len(art.Payload) == 0 {
			continue
		}
		kind := art.Kind
		if kind == "" {
			kind = ChunkKindArtifact
		}
		if _, _, sErr := f.SendTransfer(ctx, peerNum, swarmID, "", parentTaskName, kind, art.Payload); sErr != nil {
			return sErr
		}
	}
	var specPtr *CodeSyncSpec
	if codeSync != nil {
		specCopy := codeSync.Spec
		if len(codeSync.BundleBytes) > 0 {
			xferID, _, sErr := f.SendTransfer(ctx, peerNum, swarmID, "", parentTaskName, ChunkKindGitBundle, codeSync.BundleBytes)
			if sErr != nil {
				return sErr
			}
			specCopy.TransferID = xferID
		}
		specPtr = &specCopy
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
		CodeSync:               specPtr,
	}, true)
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
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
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
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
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
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrOutboundQueueFull)
			return fmt.Errorf("%w: chunk queue cap %d reached for peer %.16s", ErrOutboundQueueFull, MaxQueuedChunksPerCircuit, peerNum)
		}
	} else if nonEph >= MaxQueuedOutboundPerCircuit {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrOutboundQueueFull)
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
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrOutboundQueueFull)
		return fmt.Errorf("%w: chunk queue cap %d exceeded (%d+%d) for peer %.16s", ErrOutboundQueueFull, MaxQueuedChunksPerCircuit, eph, len(items), peerNum)
	}
	c.queuedOutbound = append(c.queuedOutbound, items...)
	f.mu.Unlock()
	return nil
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

func (f *FederationBridge) isDualLaneEnabledLocked() bool {
	return f.dualLane || comlinkDualLaneFromEnv()
}

// DualLaneEnabled reports whether secondary bulk-lane routing is enabled via
// FederationOptions.DualLane or NECTERE_COMLINK_DUAL_LANE=true.
func (f *FederationBridge) DualLaneEnabled() bool {
	if f == nil {
		return false
	}
	f.mu.Lock()
	enabled := f.isDualLaneEnabledLocked()
	f.mu.Unlock()
	return enabled
}

// BindBulkCall attaches (or clears when bulkCallID == "") a secondary Comlink callID
// dedicated to bulk OpArtifactChunk / OpArtifactAck traffic when DualLane is enabled.
func (f *FederationBridge) BindBulkCall(peerNumber, bulkCallID string) error {
	if f == nil {
		return errors.New("comlinkbridge: federation bridge is nil")
	}
	peerNumber = strings.TrimSpace(peerNumber)
	if peerNumber == "" {
		return errors.New("comlinkbridge: peer_number is required")
	}
	bulkCallID = strings.TrimSpace(bulkCallID)
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.bindBulkCallLocked(peerNumber, bulkCallID)
}

func (f *FederationBridge) bindBulkCallLocked(peerNumber, bulkCallID string) error {
	if f.closed {
		return errors.New("comlinkbridge: federation bridge is closed")
	}
	c := f.circuits[peerNumber]
	if c == nil || c.state == CircuitClosed {
		return fmt.Errorf("comlinkbridge: no active circuit for peer %.16s", peerNumber)
	}
	if bulkCallID != "" {
		if existingPeer, exists := f.callToPeer[bulkCallID]; exists && existingPeer != peerNumber {
			return fmt.Errorf("comlinkbridge: bulk call %q already bound to peer %.16s", bulkCallID, existingPeer)
		}
	}
	if c.bulkCallID != "" && c.bulkCallID != bulkCallID {
		delete(f.callToPeer, c.bulkCallID)
		c.bulkInbound = false
		c.bulkConfirmed = false
	}
	if bulkCallID == c.callID {
		c.bulkCallID = ""
		c.bulkInbound = false
		c.bulkConfirmed = false
		return nil
	}
	c.bulkCallID = bulkCallID
	if bulkCallID != "" {
		f.callToPeer[bulkCallID] = peerNumber
		c.bulkDropAt = time.Time{}
	} else {
		c.bulkInbound = false
		c.bulkConfirmed = false
	}
	return nil
}

// EnsureDualLaneBulkCall ensures a secondary bulk callID is bound for peerNumber when
// DualLane is enabled (via FederationOptions.DualLane or NECTERE_COMLINK_DUAL_LANE=true).
// Fails closed on empty/missing/unverified circuits and fails open to the primary control
// lane callID when DualLane is disabled, protocol is v1, or dialing the bulk lane fails.
func (f *FederationBridge) EnsureDualLaneBulkCall(ctx context.Context, peerNumber string) (string, error) {
	if f == nil {
		return "", errors.New("comlinkbridge: federation bridge is nil")
	}
	peerNumber = strings.TrimSpace(peerNumber)
	if peerNumber == "" {
		return "", errors.New("comlinkbridge: peer_number is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	f.mu.Lock()
	for {
		if f.closed {
			f.mu.Unlock()
			return "", errors.New("comlinkbridge: federation bridge is closed")
		}
		c := f.circuits[peerNumber]
		if c == nil || c.state == CircuitClosed {
			f.mu.Unlock()
			return "", fmt.Errorf("comlinkbridge: no active circuit for peer %.16s", peerNumber)
		}
		if c.state != CircuitOnline || c.callID == "" {
			state := c.state
			f.mu.Unlock()
			return "", fmt.Errorf("comlinkbridge: circuit for peer %.16s is not online (state=%s)", peerNumber, state)
		}
		if c.protoVersion == ComlinkProtoV2 && !c.helloVerified {
			f.mu.Unlock()
			return "", fmt.Errorf("comlinkbridge: circuit for peer %.16s is not verified", peerNumber)
		}
		ctrlCallID := c.callID
		if c.protoVersion == ComlinkProtoV1 || !f.isDualLaneEnabledLocked() {
			f.mu.Unlock()
			return ctrlCallID, nil
		}
		if c.peerHelloSeen && !c.peerDualLane {
			// Remote peer completed v2 host_hello with DualLane disabled; fail open to
			// primary control lane without dialing a second call the peer cannot bind as bulk.
			f.mu.Unlock()
			return ctrlCallID, nil
		}
		if c.bulkCallID != "" {
			bulkID := c.bulkCallID
			f.mu.Unlock()
			return bulkID, nil
		}
		if c.bulkDialing && c.bulkDialDone != nil {
			waitCh := c.bulkDialDone
			f.mu.Unlock()
			select {
			case <-waitCh:
				f.mu.Lock()
				continue
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		client := f.client
		if client == nil {
			f.mu.Unlock()
			return ctrlCallID, nil
		}
		c.bulkDialing = true
		doneCh := make(chan struct{})
		c.bulkDialDone = doneCh
		f.mu.Unlock()

		dialCtx := ctx
		var dialCancel context.CancelFunc
		if _, hasDeadline := dialCtx.Deadline(); !hasDeadline {
			dialCtx, dialCancel = context.WithTimeout(dialCtx, 10*time.Second)
		}
		bulkCallID, dialErr := client.Dial(dialCtx, peerNumber)
		if dialCancel != nil {
			dialCancel()
		}
		bulkCallID = strings.TrimSpace(bulkCallID)

		f.mu.Lock()
		if cur := f.circuits[peerNumber]; cur == c {
			cur.bulkDialing = false
			if cur.bulkDialDone == doneCh {
				cur.bulkDialDone = nil
			}
		}
		cur := f.circuits[peerNumber]
		curOnline := !f.closed && cur != nil && cur.state == CircuitOnline && cur.callID != "" &&
			(cur.protoVersion != ComlinkProtoV2 || cur.helloVerified)
		canBind := curOnline && cur == c && cur.callID == ctrlCallID && cur.protoVersion == ComlinkProtoV2

		if dialErr != nil || bulkCallID == "" {
			fallbackCall := ""
			if curOnline {
				fallbackCall = cur.callID
			}
			f.mu.Unlock()
			close(doneCh)
			if fallbackCall != "" {
				log.Printf("[comlinkbridge/federation] dual-lane bulk dial failed for peer %.16s (%v); failing open to control lane %s", peerNumber, dialErr, fallbackCall)
				return fallbackCall, nil
			}
			if dialErr != nil {
				return "", dialErr
			}
			return "", fmt.Errorf("comlinkbridge: circuit for peer %.16s closed during bulk dial", peerNumber)
		}

		// If the primary circuit dropped to reconnecting, closed, rotated callID, or
		// lost verification mid-dial, do NOT bind bulkCallID into cur.bulkCallID or
		// f.callToPeer; hang up the orphan call cleanly.
		if !canBind {
			fallbackCall := ""
			if curOnline {
				if cur.bulkCallID != "" {
					fallbackCall = cur.bulkCallID
				} else {
					fallbackCall = cur.callID
				}
			}
			_, ownedElsewhere := f.callToPeer[bulkCallID]
			f.mu.Unlock()
			close(doneCh)
			if !ownedElsewhere {
				huCtx, huCancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = client.Hangup(huCtx, bulkCallID)
				huCancel()
			}
			if fallbackCall != "" {
				return fallbackCall, nil
			}
			return "", fmt.Errorf("comlinkbridge: circuit for peer %.16s changed state during bulk dial", peerNumber)
		}

		// Preserve an existing bulk call bound concurrently while Dial was in flight.
		if cur.bulkCallID != "" && cur.bulkCallID != bulkCallID {
			existingBulk := cur.bulkCallID
			_, ownedElsewhere := f.callToPeer[bulkCallID]
			f.mu.Unlock()
			close(doneCh)
			if !ownedElsewhere {
				huCtx, huCancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = client.Hangup(huCtx, bulkCallID)
				huCancel()
			}
			return existingBulk, nil
		}

		// If DualLane was disabled mid-dial, hang up the unused bulk call and stay on control lane.
		if !f.isDualLaneEnabledLocked() {
			fallbackCall := cur.callID
			_, ownedElsewhere := f.callToPeer[bulkCallID]
			f.mu.Unlock()
			close(doneCh)
			if !ownedElsewhere {
				huCtx, huCancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = client.Hangup(huCtx, bulkCallID)
				huCancel()
			}
			return fallbackCall, nil
		}

		bindErr := f.bindBulkCallLocked(peerNumber, bulkCallID)
		if bindErr != nil {
			fallbackCall := cur.callID
			_, ownedElsewhere := f.callToPeer[bulkCallID]
			f.mu.Unlock()
			close(doneCh)
			if !ownedElsewhere {
				huCtx, huCancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = client.Hangup(huCtx, bulkCallID)
				huCancel()
			}
			log.Printf("[comlinkbridge/federation] dual-lane bulk bind failed for peer %.16s (%v); failing open to control lane %s", peerNumber, bindErr, fallbackCall)
			return fallbackCall, nil
		}
		if cur.bulkCallID != "" {
			cur.bulkInbound = false
			cur.bulkConfirmed = false
		}
		bound := cur.bulkCallID
		if bound == "" {
			bound = cur.callID
		}
		f.mu.Unlock()
		close(doneCh)
		return bound, nil
	}
}

func (f *FederationBridge) circuitCallForOpLocked(c *hostCircuit, op string) string {
	if c == nil {
		return ""
	}
	if f.isDualLaneEnabledLocked() && c.bulkCallID != "" && (op == OpArtifactChunk || op == OpArtifactAck) {
		return c.bulkCallID
	}
	return c.callID
}

// ensureDualLaneForTransfer automatically dials and binds a secondary bulk lane
// on verified v2 DualLane-capable circuits before sending OpArtifactChunk traffic,
// applying a brief cooldown if the bulk lane previously dropped or failed to dial.
func (f *FederationBridge) ensureDualLaneForTransfer(ctx context.Context, peerNumber string) {
	if f == nil || peerNumber == "" {
		return
	}
	const bulkAutoCooldown = 5 * time.Second
	f.mu.Lock()
	c := f.circuits[peerNumber]
	needBulkEnsure := c != nil && c.answered && c.state == CircuitOnline &&
		c.protoVersion == ComlinkProtoV2 && c.helloVerified &&
		f.isDualLaneEnabledLocked() && c.bulkCallID == "" &&
		!(c.peerHelloSeen && !c.peerDualLane) &&
		(c.bulkDropAt.IsZero() || time.Since(c.bulkDropAt) >= bulkAutoCooldown)
	f.mu.Unlock()
	if !needBulkEnsure {
		return
	}
	_, _ = f.EnsureDualLaneBulkCall(ctx, peerNumber)
	f.mu.Lock()
	if cur := f.circuits[peerNumber]; cur != nil && cur.bulkCallID == "" && f.isDualLaneEnabledLocked() {
		cur.bulkDropAt = time.Now()
	}
	f.mu.Unlock()
}

func (f *FederationBridge) flushQueuedItems(ctx context.Context, client *Client, peerNum, callID string, items []queuedOutbound) {
	if client == nil || callID == "" || len(items) == 0 {
		return
	}
	for _, q := range items {
		if q.Ephemeral || q.Op == OpArtifactChunk || q.Op == OpArtifactAck {
			f.ensureDualLaneForTransfer(ctx, peerNum)
			break
		}
	}
	bulkCallID := ""
	f.mu.Lock()
	if f.isDualLaneEnabledLocked() {
		if c := f.circuits[peerNum]; c != nil {
			bulkCallID = c.bulkCallID
		}
	}
	f.mu.Unlock()
	flushedChunk := false
	chunkFailed := false
	for _, q := range prioritizeOutboundQueue(items) {
		targetCall := callID
		if bulkCallID != "" && (q.Ephemeral || q.Op == OpArtifactChunk || q.Op == OpArtifactAck) {
			targetCall = bulkCallID
		}
		if q.Op == OpTaskDispatch && len(q.AgreementArgs) > 0 {
			f.openProtocolAgreement(ctx, client, peerNum, callID, q.TaskName, q.AgreementArgs)
		}
		if err := client.SayFrame(ctx, targetCall, q.FrameJSON); err != nil {
			if q.Op == OpArtifactChunk {
				chunkFailed = true
			}
			_ = f.enqueueOutboundItem(peerNum, q)
		} else if q.Op == OpArtifactChunk {
			flushedChunk = true
		}
	}
	if flushedChunk && !chunkFailed {
		f.outboundTransfers.MarkPeerSendDone(peerNum)
	}
}

// ProbeRepoHeads sends an on-demand repo_sync_probe for repoFingerprint and awaits
// the peer's repo_sync_heads reply (capped at <= 16 validated commit SHAs).
func (f *FederationBridge) ProbeRepoHeads(ctx context.Context, peerNumber, repoFingerprint string) ([]string, error) {
	return f.ProbeRepoHeadsWithURIs(ctx, peerNumber, repoFingerprint, nil)
}

// ProbeRepoHeadsWithURIs sends an on-demand repo_sync_probe carrying optional
// workspace URI hints (capped at maxProbeWorkspaceURIs) so idle remote workers
// with no active local swarms can locate the matching repository strictly by
// repoFingerprint.
func (f *FederationBridge) ProbeRepoHeadsWithURIs(ctx context.Context, peerNumber, repoFingerprint string, workspaceURIs []string) ([]string, error) {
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

	var uriHints []string
	for _, raw := range workspaceURIs {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		uriHints = append(uriHints, raw)
		if len(uriHints) >= maxProbeWorkspaceURIs {
			break
		}
	}
	msg := remoteOpMessage{
		NectereOp:       OpRepoSyncProbe,
		ProtoVersion:    ComlinkProtoV2,
		MsgID:           newMsgID(),
		RepoFingerprint: repoFingerprint,
		WorkspaceURIs:   uriHints,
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
	var hangupBulkCallID string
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
			if len(c.streams) == 0 && !c.inbound && !f.isWorkspacePeerLocked(peerNum) {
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
				hangupBulkCallID = c.bulkCallID
				if c.bulkCallID != "" {
					delete(f.callToPeer, c.bulkCallID)
					c.bulkCallID = ""
					c.bulkInbound = false
					c.bulkConfirmed = false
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
	if hangupBulkCallID != "" && client != nil {
		_ = client.Hangup(ctx, hangupBulkCallID)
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

// shouldKeepOutboundOnGlareLocked reports whether an active outbound circuit to peerNum
// wins simultaneous-dial glare over inboundCallID (deterministic tie-break: selfNumber < peerNum).
func (f *FederationBridge) shouldKeepOutboundOnGlareLocked(existing *hostCircuit, peerNum, inboundCallID string) bool {
	return existing != nil &&
		!existing.inbound &&
		existing.callID != "" &&
		existing.callID != inboundCallID &&
		(existing.state == CircuitDialing || existing.state == CircuitHandshaking || existing.state == CircuitOnline) &&
		f.selfNumber != "" &&
		f.selfNumber < peerNum
}

// canAcceptInboundBulkLaneLocked reports whether an inbound ring from an already
// online, Ed25519-verified v2 peer should be bound as the secondary DualLane bulk
// lane without disturbing the primary control circuit.
func (f *FederationBridge) canAcceptInboundBulkLaneLocked(c *hostCircuit, inboundCallID string) bool {
	return f.isDualLaneEnabledLocked() &&
		c != nil &&
		c.state == CircuitOnline &&
		c.protoVersion == ComlinkProtoV2 &&
		c.helloVerified &&
		c.callID != "" &&
		c.callID != inboundCallID
}

// shouldKeepOutboundBulkOnGlareLocked resolves simultaneous DualLane bulk dials:
// lower selfNumber keeps its outbound bulk lane and rejects the duplicate inbound bulk ring.
func (f *FederationBridge) shouldKeepOutboundBulkOnGlareLocked(c *hostCircuit, peerNum, inboundCallID string) bool {
	return c != nil &&
		(c.bulkDialing || (c.bulkCallID != "" && !c.bulkInbound && c.bulkCallID != inboundCallID)) &&
		f.selfNumber != "" &&
		f.selfNumber < peerNum
}

func (f *FederationBridge) handleRing(ctx context.Context, ev Event) bool {
	if !numberBase36Regex.MatchString(ev.From) {
		return false
	}
	f.mu.Lock()
	client := f.client
	_, allowedParent := f.allowedParents[ev.From]
	_, allowedWS := f.workspacePeers[ev.From]
	existing := f.circuits[ev.From]
	bulkCandidate := f.canAcceptInboundBulkLaneLocked(existing, ev.Call)
	bulkOnly := !allowedParent && !allowedWS
	if bulkOnly && !bulkCandidate {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		log.Printf("[comlinkbridge/federation] rejected inbound ring on call %s from non-allowlisted peer %.16s", ev.Call, ev.From)
		if client != nil {
			_ = client.Reject(ctx, ev.Call)
		}
		return true
	}
	if bulkCandidate {
		if f.shouldKeepOutboundBulkOnGlareLocked(existing, ev.From, ev.Call) {
			existingBulk := existing.bulkCallID
			f.mu.Unlock()
			log.Printf("[comlinkbridge/federation] dual-lane bulk glare tie-break: keeping outbound bulk call %s over inbound %s for peer %.16s",
				existingBulk, ev.Call, ev.From)
			if client != nil {
				_ = client.Reject(ctx, ev.Call)
			}
			return true
		}
	} else if f.shouldKeepOutboundOnGlareLocked(existing, ev.From, ev.Call) {
		// Deterministic glare tie-breaking on simultaneous symmetric dials:
		// selfNumber < peerNumber keeps outbound and drops the duplicate inbound ring.
		existingCallID := existing.callID
		f.mu.Unlock()
		log.Printf("[comlinkbridge/federation] glare tie-break: keeping outbound call %s over inbound %s for peer %.16s",
			existingCallID, ev.Call, ev.From)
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

	var replacedCallID string
	var replacedBulkCallID string
	var notifyWSOffline func(string)

	f.mu.Lock()
	c := f.circuits[ev.From]
	// Secondary DualLane bulk lane: bind strictly as c.bulkCallID without touching the
	// online, verified v2 primary control circuit (and re-check bulk glare post-answer).
	if f.canAcceptInboundBulkLaneLocked(c, ev.Call) {
		if f.shouldKeepOutboundBulkOnGlareLocked(c, ev.From, ev.Call) {
			existingBulk := c.bulkCallID
			f.mu.Unlock()
			log.Printf("[comlinkbridge/federation] dual-lane bulk glare tie-break (post-answer): keeping outbound bulk call %s and hanging up duplicate inbound %s for peer %.16s",
				existingBulk, ev.Call, ev.From)
			_ = client.Hangup(ctx, ev.Call)
			return true
		}
		if c.bulkCallID != "" && c.bulkCallID != ev.Call {
			replacedBulkCallID = c.bulkCallID
		}
		if err := f.bindBulkCallLocked(ev.From, ev.Call); err != nil {
			f.mu.Unlock()
			log.Printf("[comlinkbridge/federation] failed to bind inbound bulk call %s for peer %.16s: %v", ev.Call, ev.From, err)
			_ = client.Hangup(ctx, ev.Call)
			return true
		}
		c.bulkInbound = true
		c.bulkConfirmed = false
		c.lastActivity = now
		f.mu.Unlock()
		if replacedBulkCallID != "" {
			_ = client.Hangup(ctx, replacedBulkCallID)
		}
		return true
	}
	// If the peer was only authorized as a bulk lane for an existing outbound circuit that
	// is no longer online/eligible after Answer returned, fail closed and hang up.
	if bulkOnly {
		f.mu.Unlock()
		_ = client.Hangup(ctx, ev.Call)
		return true
	}
	// Re-check simultaneous-dial glare after re-acquiring f.mu across client.Answer:
	// an outbound Dial may have completed while Answer was in flight.
	if f.shouldKeepOutboundOnGlareLocked(c, ev.From, ev.Call) {
		existingCallID := c.callID
		f.mu.Unlock()
		log.Printf("[comlinkbridge/federation] glare tie-break (post-answer): keeping outbound call %s and hanging up duplicate inbound %s for peer %.16s",
			existingCallID, ev.Call, ev.From)
		_ = client.Hangup(ctx, ev.Call)
		return true
	}
	if c == nil {
		c = &hostCircuit{
			peerNumber: ev.From,
			streams:    make(map[streamKey]*virtualStream),
			protocols:  make(map[string]string),
		}
		f.circuits[ev.From] = c
	} else {
		if c.callID != "" && c.callID != ev.Call {
			replacedCallID = c.callID
			delete(f.callToPeer, c.callID)
			if c.state == CircuitOnline && f.isWorkspacePeerLocked(ev.From) {
				notifyWSOffline = f.hooks.OnWorkspacePeerOffline
			}
		}
		if c.bulkCallID != "" && c.bulkCallID != ev.Call {
			replacedBulkCallID = c.bulkCallID
			delete(f.callToPeer, c.bulkCallID)
			c.bulkCallID = ""
			c.bulkInbound = false
			c.bulkConfirmed = false
		}
		if c.callID != ev.Call {
			c.peerPub = nil
			c.peerPubID = ""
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
	c.peerHelloSeen = false
	c.peerDualLane = false
	c.helloSentAt = now
	c.lastActivity = now
	f.callToPeer[ev.Call] = ev.From
	f.startHelloTimerLocked(c, ev.Call)
	helloRaw := f.buildSignedHelloLocked(ev.From, nonce, "")
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()

	if notifyWSOffline != nil {
		notifyWSOffline(ev.From)
	}
	if replacedCallID != "" {
		_ = client.Hangup(ctx, replacedCallID)
	}
	if replacedBulkCallID != "" {
		_ = client.Hangup(ctx, replacedBulkCallID)
	}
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
		// Handle race where an early "answer" arrives for an in-flight DualLane bulk dial
		// before EnsureDualLaneBulkCall finishes binding c.bulkCallID.
		if cand := f.circuits[ev.From]; cand != nil && cand.bulkDialing &&
			cand.state == CircuitOnline && cand.callID != "" && cand.callID != ev.Call {
			f.mu.Unlock()
			return true
		}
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
	// Secondary DualLane bulk call answer must NOT reset primary circuit handshake state.
	if c.bulkCallID != "" && ev.Call == c.bulkCallID {
		f.mu.Unlock()
		return true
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

	// On inbound circuits, refuse v1 fallback if peer is not in allowedParents
	// (workspace-only peers strictly require v2) OR has an Ed25519 key pin in either allowlist
	// (legacy v1 cannot prove Ed25519 ownership).
	if c.inbound {
		pin, allowed := f.allowedParents[peerNum]
		wsPin := f.workspacePeers[peerNum]
		if !allowed || pin != "" || wsPin != "" {
			if c.bulkCallID != "" {
				delete(f.callToPeer, c.bulkCallID)
				c.bulkCallID = ""
				c.bulkInbound = false
				c.bulkConfirmed = false
			}
			c.state = CircuitClosed
			delete(f.callToPeer, expectedCallID)
			delete(f.circuits, peerNum)
			snap, seq := f.buildPersistSnapshotLocked()
			f.mu.Unlock()
			if !allowed {
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
			} else {
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
			}
			telemetry.Default().Comlink.ObserveDisconnect(disconnectReasonHelloTimeout)
			f.persistSnapshot(snap, seq)
			log.Printf("[comlinkbridge/federation] rejected v1 fallback for inbound peer %.16s (allowed=%v pinned=%v)", peerNum, allowed, pin != "" || wsPin != "")
			if client != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = client.Hangup(ctx, expectedCallID)
				cancel()
			}
			return
		}
	}

	if c.bulkCallID != "" {
		delete(f.callToPeer, c.bulkCallID)
		c.bulkCallID = ""
		c.bulkInbound = false
		c.bulkConfirmed = false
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
		case OpChildSwarmDispatch, OpChildSwarmPrune, OpChildRollupReturn, OpBlackboardPromote,
			OpWorkspaceAnnounce, OpWorkspaceLeaseDelta, OpWorkspaceMessage, OpWorkspaceBlackboard,
			OpWorkspaceDigest, OpWorkspaceDigestReq:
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
	evictedCount := len(evictedStreams)
	f.mu.Unlock()

	for i := 0; i < evictedCount; i++ {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrV1MultiplexUnsupported)
	}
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
		NectereOp:         OpHostHello,
		ProtoVersion:      ComlinkProtoV2,
		MsgID:             newMsgID(),
		DaemonPub:         &pubCopy,
		HelloNonce:        nonce,
		EchoNonce:         echoNonce,
		HelloSig:          sig,
		TargetNumber:      peerNum,
		Capacity:          &capInfo,
		NexumVersion:      NexumProtocolVersion,
		AgreementProtocol: ComlinkAgreementV3,
		Capabilities:      DefaultFederationCapabilities(),
		DualLane:          f.isDualLaneEnabledLocked(),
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
	isBulkLane := c.bulkCallID != "" && ev.Call == c.bulkCallID
	bulkConfirmed := c.bulkConfirmed
	f.mu.Unlock()

	// Strict peer authentication: ignore any spoofed sender.
	if ev.From != peerNum {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/federation] ignored unauthorized say on call %s from %q (want %.16s)", ev.Call, ev.From, peerNum)
		return true
	}

	var op remoteOpMessage
	if err := json.Unmarshal([]byte(strings.TrimSpace(ev.Text)), &op); err != nil || op.NectereOp == "" {
		return true
	}

	// Enforce DualLane lane isolation: only OpArtifactChunk and OpArtifactAck are
	// accepted on the dedicated secondary bulk callID (except a cryptographically
	// verified OpHostHello on an unconfirmed inbound bulk call, which indicates a
	// silent-drop primary reconnect from an allowlisted peer).
	if isBulkLane && op.NectereOp != OpArtifactChunk && op.NectereOp != OpArtifactAck {
		if op.NectereOp == OpHostHello && !bulkConfirmed {
			f.tryPromoteUnconfirmedBulkToPrimary(ctx, peerNum, ev.Call, ev.From, op)
			return true
		}
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/federation] ignored non-bulk op %q on DualLane bulk call %s from %.16s", op.NectereOp, ev.Call, peerNum)
		return true
	}

	f.mu.Lock()
	if cur := f.circuits[peerNum]; cur != nil {
		cur.lastActivity = time.Now().UTC()
		if isBulkLane && cur.bulkCallID == ev.Call {
			cur.bulkConfirmed = true
		}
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
		OpAccordVoteRequest, OpBoardDelta:
		f.handleInboundParentOp(ctx, peerNum, ev.Call, op)
	case OpBlackboardPromote:
		f.handleBlackboardPromote(ctx, peerNum, ev.Call, op)
	case OpChildRollupReturn:
		f.handleChildRollupReturn(ctx, peerNum, ev.Call, op)
	case OpWorkspaceAnnounce, OpWorkspaceLeaseDelta, OpWorkspaceMessage, OpWorkspaceBlackboard,
		OpWorkspaceDigest, OpWorkspaceDigestReq:
		f.handleInboundWorkspaceOp(ctx, peerNum, ev.Call, len(ev.Text), op)
	}
	return true
}

func (f *FederationBridge) handleHostHello(ctx context.Context, peerNum, callID, evFrom string, op remoteOpMessage) {
	if (op.ProtoVersion != ComlinkProtoV2 && op.ProtoVersion != ComlinkProtoV3) || op.DaemonPub == nil || op.DaemonPub.Validate() != nil || len(op.HelloNonce) < 16 {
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
	wsPin, hasWSAllow := f.workspacePeers[peerNum]
	isInbound := c.inbound
	client := f.client
	f.mu.Unlock()

	if isInbound && !hasAllowEntry && !hasWSAllow {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		log.Printf("[comlinkbridge/federation] rejected host_hello from unallowlisted inbound peer %.16s", peerNum)
		f.rejectCircuitOnAuthError(ctx, peerNum, callID)
		return
	}
	if hasAllowEntry && pin != "" && pubID != pin {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected host_hello key pin mismatch for %.16s: got %s want %s", peerNum, pubID, pin)
		f.rejectCircuitOnAuthError(ctx, peerNum, callID)
		return
	}
	if hasWSAllow && wsPin != "" && pubID != wsPin {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected host_hello workspace key pin mismatch for %.16s: got %s want %s", peerNum, pubID, wsPin)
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
		ProtoVersion: op.ProtoVersion,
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
	var onWSOnline func(context.Context, string, string)
	var wsOnlinePubID string
	var triggerProfileRefresh bool

	f.mu.Lock()
	c = f.circuits[peerNum]
	if c == nil || c.callID != callID {
		f.mu.Unlock()
		return
	}
	// If already pinned to another key on this circuit, fail closed.
	if c.peerPubID != "" && c.peerPubID != pubID {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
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
	c.peerHelloSeen = true
	c.peerDualLane = op.DualLane
	if nv := strings.TrimSpace(op.NexumVersion); nv != "" {
		c.peerNexumVersion = nv
	} else if op.Capacity != nil && strings.TrimSpace(op.Capacity.NexumVersion) != "" {
		c.peerNexumVersion = strings.TrimSpace(op.Capacity.NexumVersion)
	}
	if ap := strings.TrimSpace(op.AgreementProtocol); ap != "" {
		c.peerAgreementProtocol = ap
	} else if op.Capacity != nil && strings.TrimSpace(op.Capacity.AgreementProtocol) != "" {
		c.peerAgreementProtocol = strings.TrimSpace(op.Capacity.AgreementProtocol)
	}
	if len(op.Capabilities) > 0 || (op.Capacity != nil && len(op.Capacity.Capabilities) > 0) {
		var capCaps []string
		if op.Capacity != nil {
			capCaps = op.Capacity.Capabilities
		}
		c.peerCapabilities = mergeCapabilities(op.Capabilities, capCaps)
	}
	if !c.echoedPeer || c.peerNonce != op.HelloNonce {
		c.peerNonce = op.HelloNonce
		c.echoedPeer = true
		replyRaw = f.buildSignedHelloLocked(peerNum, c.helloNonce, op.HelloNonce)
	}

	// Challenge completes once peer signs OUR fresh c.helloNonce!
	if op.EchoNonce != "" && op.EchoNonce == c.helloNonce {
		becameOnline := !c.helloVerified || c.state != CircuitOnline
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
		if becameOnline && f.isWorkspacePeerLocked(peerNum) && f.hooks.OnWorkspacePeerOnline != nil {
			onWSOnline = f.hooks.OnWorkspacePeerOnline
			wsOnlinePubID = pubID
		}
		if becameOnline && client != nil && client.SupportsOutcomes() {
			if rec := f.peerProfiles[peerNum]; rec == nil || time.Since(rec.UpdatedAt) > 5*time.Minute {
				triggerProfileRefresh = true
			}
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
	if onWSOnline != nil {
		onWSOnline(ctx, peerNum, wsOnlinePubID)
	}
	if triggerProfileRefresh {
		go func(pn string) {
			pCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, _ = f.RefreshPeerProfile(pCtx, pn)
		}(peerNum)
	}
}

func (f *FederationBridge) tryPromoteUnconfirmedBulkToPrimary(ctx context.Context, peerNum, callID, evFrom string, op remoteOpMessage) {
	if (op.ProtoVersion != ComlinkProtoV2 && op.ProtoVersion != ComlinkProtoV3) || op.DaemonPub == nil || op.DaemonPub.Validate() != nil || len(op.HelloNonce) < 16 {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return
	}
	pubID := op.DaemonPub.ID()

	f.mu.Lock()
	selfNum := f.selfNumber
	pin, hasAllowEntry := f.allowedParents[peerNum]
	wsPin, hasWSAllow := f.workspacePeers[peerNum]
	c := f.circuits[peerNum]
	if c == nil || c.bulkCallID != callID || c.bulkConfirmed {
		f.mu.Unlock()
		return
	}
	f.mu.Unlock()

	if !hasAllowEntry && !hasWSAllow {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return
	}
	if (hasAllowEntry && pin != "" && pubID != pin) || (hasWSAllow && wsPin != "" && pubID != wsPin) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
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
		ProtoVersion: op.ProtoVersion,
	}
	if err := nex.Verify(*op.DaemonPub, helloSignDomain, verifyPayload, op.HelloSig); err != nil {
		verifyPayload.PeerNumber = ""
		if err2 := nex.Verify(*op.DaemonPub, helloSignDomain, verifyPayload, op.HelloSig); err2 != nil {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
			return
		}
	}

	var replacedCtrlCallID string
	var notifyWSOffline func(string)
	var client *Client
	f.mu.Lock()
	c = f.circuits[peerNum]
	if c == nil || c.bulkCallID != callID || c.bulkConfirmed {
		f.mu.Unlock()
		return
	}
	client = f.client
	if c.callID != "" && c.callID != callID {
		replacedCtrlCallID = c.callID
		delete(f.callToPeer, c.callID)
		if c.state == CircuitOnline && f.isWorkspacePeerLocked(peerNum) {
			notifyWSOffline = f.hooks.OnWorkspacePeerOffline
		}
	}
	if c.helloTimer != nil {
		c.helloTimer.Stop()
		c.helloTimer = nil
	}
	c.bulkCallID = ""
	c.bulkInbound = false
	c.bulkConfirmed = false
	c.callID = callID
	c.inbound = true
	resetHandshakeStateLocked(c)
	c.answered = true
	c.state = CircuitHandshaking
	f.callToPeer[callID] = peerNum
	f.mu.Unlock()

	if notifyWSOffline != nil {
		notifyWSOffline(peerNum)
	}
	if replacedCtrlCallID != "" && client != nil {
		_ = client.Hangup(ctx, replacedCtrlCallID)
	}
	f.handleHostHello(ctx, peerNum, callID, evFrom, op)
}

func (f *FederationBridge) rejectCircuitOnAuthError(ctx context.Context, peerNum, callID string) {
	f.mu.Lock()
	client := f.client
	if c := f.circuits[peerNum]; c != nil && c.callID == callID {
		if c.helloTimer != nil {
			c.helloTimer.Stop()
			c.helloTimer = nil
		}
		if c.bulkCallID != "" {
			delete(f.callToPeer, c.bulkCallID)
			c.bulkCallID = ""
			c.bulkInbound = false
			c.bulkConfirmed = false
		}
		c.state = CircuitClosed
		delete(f.callToPeer, callID)
		delete(f.circuits, peerNum)
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	telemetry.Default().Comlink.ObserveDisconnect(disconnectReasonAuthError)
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
		if c.peerNexumVersion == "" && strings.TrimSpace(op.Capacity.NexumVersion) != "" {
			c.peerNexumVersion = strings.TrimSpace(op.Capacity.NexumVersion)
		}
		if c.peerAgreementProtocol == "" && strings.TrimSpace(op.Capacity.AgreementProtocol) != "" {
			c.peerAgreementProtocol = strings.TrimSpace(op.Capacity.AgreementProtocol)
		}
		if len(op.Capacity.Capabilities) > 0 {
			c.peerCapabilities = mergeCapabilities(c.peerCapabilities, op.Capacity.Capabilities)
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
	probeWithURIsFn := f.hooks.OnRepoSyncProbeWithURIs
	probeFn := f.hooks.OnRepoSyncProbe
	client := f.client
	f.mu.Unlock()

	var tips []string
	var t []string
	var err error
	if probeWithURIsFn != nil {
		t, err = probeWithURIsFn(ctx, peerNum, op.RepoFingerprint, op.WorkspaceURIs)
	} else if probeFn != nil {
		t, err = probeFn(ctx, peerNum, op.RepoFingerprint)
	}
	if err == nil {
		for _, sha := range t {
			if ValidateGitSHA(sha) == nil {
				tips = append(tips, sha)
				if len(tips) >= MaxRepoSyncTipsFromEnv() {
					break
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
			if len(valid) >= MaxRepoSyncTipsFromEnv() {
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
			memberName: normalizeMember(op.MemberName),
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
	// Emit OpArtifactAck only on terminal completion or error during normal streaming;
	// emitting per-chunk Missing lists [receivedUpTo..total-1] triggers O(2^N) retransmit
	// storms on large multi-chunk transfers. Resumable missing-chunk ACKs use BuildAckScoped
	// on circuit reconnect/resume.
	if client != nil && (complete || err != nil) {
		ackCallID := callID
		f.mu.Lock()
		if cur := f.circuits[peerNum]; cur != nil {
			if target := f.circuitCallForOpLocked(cur, OpArtifactAck); target != "" {
				ackCallID = target
			}
		}
		f.mu.Unlock()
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
			_ = client.SayFrame(ctx, ackCallID, string(raw))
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
			case OpReviewRequest, OpChildSwarmDispatch, OpTaskDispatch:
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
		if sum, ok := f.outboundTransfers.Complete(op.Ack.TransferID, peerNum); ok {
			observeChunkTransferTelemetry("outbound", sum.kind, sum.duration, sum.totalBytes, sum.chunkCount, sum.retransmitCount, sum.resumed, true)
		}
		return
	}
	if len(op.Ack.Missing) == 0 {
		if op.Ack.Error != "" {
			if sum, ok := f.outboundTransfers.Complete(op.Ack.TransferID, peerNum); ok {
				observeChunkTransferTelemetry("outbound", sum.kind, sum.duration, sum.totalBytes, sum.chunkCount, sum.retransmitCount, sum.resumed, false)
			}
		}
		return
	}
	frames, swarmID, memberName, taskName, ok := f.outboundTransfers.TakeRetransmitFrames(op.Ack.TransferID, peerNum, op.Ack.ReceivedUpTo, op.Ack.Missing)
	if !ok || len(frames) == 0 {
		return
	}
	f.mu.Lock()
	client := f.client
	closed := f.closed
	if client == nil || closed {
		f.mu.Unlock()
		return
	}
	f.redialWG.Add(1)
	f.mu.Unlock()

	// Stream retransmissions asynchronously so large ACKs never block NextEvent() draining.
	go func() {
		defer f.redialWG.Done()
		rCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		defer cancel()
		for i := range frames {
			f.mu.Lock()
			isClosed := f.closed
			targetCall := callID
			if cur := f.circuits[peerNum]; cur != nil {
				if resolved := f.circuitCallForOpLocked(cur, OpArtifactChunk); resolved != "" {
					targetCall = resolved
				}
			}
			f.mu.Unlock()
			if isClosed || rCtx.Err() != nil {
				return
			}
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
			if raw, err := json.Marshal(msg); err == nil {
				if err := client.SayFrame(rCtx, targetCall, string(raw)); err != nil {
					return
				}
			}
		}
	}()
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
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/federation] rejected unauthorized work_report from %.16s for (%q, %q)", peerNum, op.SwarmID, op.MemberName)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	content := op.Content
	var artXferKey string
	if op.ArtifactTransferID != "" && content == "" {
		artXferKey = scopedTransferKey(peerNum, op.ArtifactTransferID)
		if xfer, ok := f.completedXfers[artXferKey]; ok {
			if op.ArtifactSHA256 != "" && xfer.sha256Hex != op.ArtifactSHA256 {
				f.mu.Unlock()
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
				log.Printf("[comlinkbridge/federation] rejected work_report artifact digest mismatch from %.16s: got %s want %s", peerNum, xfer.sha256Hex, op.ArtifactSHA256)
				return
			}
			content = string(xfer.data)
		} else {
			queuedOp := op
			queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
			f.pendingXferOps[artXferKey] = append(f.pendingXferOps[artXferKey], pendingTransferOp{
				peerNumber: peerNum,
				callID:     callID,
				op:         queuedOp,
				receivedAt: time.Now(),
			})
			f.mu.Unlock()
			return
		}
	}
	var csXferKey string
	var csSpec *CodeSyncSpec
	var onCodeSync func(context.Context, InboundMessageContext, string, string, string, int, *CodeSyncSpec) error
	if op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone {
		if op.CodeSync.TransferID != "" {
			csXferKey = scopedTransferKey(peerNum, op.CodeSync.TransferID)
			csXfer, ok := f.completedXfers[csXferKey]
			if !ok {
				queuedOp := op
				queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
				f.pendingXferOps[csXferKey] = append(f.pendingXferOps[csXferKey], pendingTransferOp{
					peerNumber: peerNum,
					callID:     callID,
					op:         queuedOp,
					receivedAt: time.Now(),
				})
				f.mu.Unlock()
				return
			}
			if csXfer.memberName != "" && csXfer.memberName != memberName {
				f.mu.Unlock()
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
				log.Printf("[comlinkbridge/federation] rejected work_report cross-member code_sync transfer from %.16s (report=%s transfer=%s)", peerNum, memberName, csXfer.memberName)
				return
			}
			if err := verifyCompletedCodeSyncTransfer(csXfer, op.CodeSyncSHA256); err != nil {
				f.dropCompletedTransferIfOwnedLocked(csXferKey, memberName)
				f.dropCompletedTransferIfOwnedLocked(artXferKey, memberName)
				f.mu.Unlock()
				if errors.Is(err, ErrInvalidChunk) {
					telemetry.Default().Comlink.ObserveSentinelError(sentinelErrInvalidChunk)
				} else {
					telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
				}
				log.Printf("[comlinkbridge/federation] rejected work_report code_sync transfer from %.16s (task=%s): %v", peerNum, op.TaskName, err)
				return
			}
		}
		cp := *op.CodeSync
		csSpec = &cp
		onCodeSync = f.hooks.OnWorkReportCodeSync
	}
	if artXferKey != "" {
		f.dropCompletedTransferIfOwnedLocked(artXferKey, memberName)
	}
	if csXferKey != "" && onCodeSync == nil {
		f.dropCompletedTransferIfOwnedLocked(csXferKey, memberName)
	}
	var capSnap *HostCapacity
	var onCap func(context.Context, string, HostCapacity)
	var onTokenUsage func(context.Context, InboundMessageContext, string, string, map[string]uint64)
	var tokenUsage map[string]uint64
	if op.Capacity != nil {
		cp := cloneHostCapacity(*op.Capacity)
		capSnap = &cp
		onCap = f.hooks.OnHostCapacity
		if len(cp.TokenUsage) > 0 {
			tokenUsage = cp.TokenUsage
		}
	}
	if len(op.TokenUsage) > 0 {
		merged := make(map[string]uint64, len(tokenUsage)+len(op.TokenUsage))
		for k, v := range tokenUsage {
			merged[k] = v
		}
		for k, v := range op.TokenUsage {
			if v > merged[k] {
				merged[k] = v
			}
		}
		tokenUsage = merged
	}
	if len(tokenUsage) > 0 {
		onTokenUsage = f.hooks.OnRemoteTokenUsage
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	f.mu.Unlock()

	targetTask := op.TaskName
	expectedGen := op.Generation
	if csSpec != nil && onCodeSync != nil {
		var preErr error
		if strings.TrimSpace(content) == "" {
			preErr = errors.New("content is required when reporting work with code_sync")
		} else if op.Attestation != nil && strings.TrimSpace(op.Attestation.MetadataHash) != "" {
			preErr = errors.New("attestation.metadata_hash is server-computed and cannot be supplied by caller")
		} else if !isValidRemoteWorkOutcome(op.Outcome) {
			preErr = fmt.Errorf("invalid work outcome %q", op.Outcome)
		}
		var canonicalTask string
		var liveGen uint64
		if preErr == nil {
			canonicalTask, liveGen, preErr = f.authorizeWorkReportCodeSync(swarmID, memberName, op.TaskName, op.Generation, csSpec)
		}
		if preErr != nil {
			if csSpec.TransferID != "" {
				f.dropCompletedTransferIfOwned(peerNum, csSpec.TransferID, memberName)
			}
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
			log.Printf("[comlinkbridge/federation] rejected unauthorized/stale work_report code_sync from %.16s (%s/%s wire_gen=%d): %v",
				peerNum, memberName, op.TaskName, op.Generation, preErr)
			return
		}
		targetTask = canonicalTask
		expectedGen = liveGen
		if err := onCodeSync(ctx, meta, swarmID, memberName, canonicalTask, int(liveGen), csSpec); err != nil {
			if csSpec.TransferID != "" {
				f.dropCompletedTransferIfOwned(peerNum, csSpec.TransferID, memberName)
			}
			log.Printf("[comlinkbridge/federation] OnWorkReportCodeSync(%s/%s gen=%d): %v", memberName, canonicalTask, liveGen, err)
			return
		}
	}

	if capSnap != nil {
		f.mu.Lock()
		if c := f.circuits[peerNum]; c != nil {
			prevRTT := c.capacity.RTTMs
			c.capacity = cloneHostCapacity(*capSnap)
			if c.capacity.RTTMs == 0 {
				c.capacity.RTTMs = prevRTT
			}
			c.capacity.UpdatedAt = time.Now().UTC()
		}
		f.mu.Unlock()
	}
	if onCap != nil && capSnap != nil {
		onCap(ctx, peerNum, *capSnap)
	}
	if onTokenUsage != nil && len(tokenUsage) > 0 {
		onTokenUsage(ctx, meta, swarmID, memberName, tokenUsage)
	}
	submitted := true
	if f.swarms != nil {
		var subErr error
		if genSub, ok := f.swarms.(remoteWorkReportGenSubmitter); ok && expectedGen > 0 {
			_, subErr = genSub.SubmitRemoteWorkReportForGeneration(swarmID, memberName, targetTask, content, op.Summary, op.Slot, op.Outcome, op.Attestation, expectedGen)
		} else {
			_, subErr = f.swarms.SubmitRemoteWorkReport(swarmID, memberName, targetTask, content, op.Summary, op.Slot, op.Outcome, op.Attestation)
		}
		if subErr != nil {
			submitted = false
			log.Printf("[comlinkbridge/federation] SubmitRemoteWorkReport(%s/%s): %v", memberName, targetTask, subErr)
		}
	}
	if submitted {
		f.mu.Lock()
		cleared := false
		for _, tn := range []string{op.TaskName, targetTask} {
			if tn == "" {
				continue
			}
			dk := dispatchKey(swarmID, tn, memberName)
			if cur := f.activeDispatches[dk]; cur != nil && (cur.Generation == 0 || expectedGen == 0 || cur.Generation == expectedGen) {
				delete(f.activeDispatches, dk)
				cleared = true
			}
		}
		var snap persistedFederationState
		var seq uint64
		if cleared {
			snap, seq = f.buildPersistSnapshotLocked()
		}
		f.mu.Unlock()
		if cleared {
			f.persistSnapshot(snap, seq)
		}
	}
}

func (f *FederationBridge) handleWitnessReview(_ context.Context, peerNum, _ string, op remoteOpMessage) {
	f.mu.Lock()
	swarmID, memberName, authorized := f.resolveAuthorizedStreamLocked(peerNum, op)
	f.mu.Unlock()
	if !authorized {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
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
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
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
		if !allowed {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		}
		log.Printf("[comlinkbridge/federation] rejected inbound %s from non-allowlisted peer %.16s", op.NectereOp, peerNum)
		return
	}
	if pin != "" && (!c.helloVerified || c.peerPubID != pin) {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected inbound %s from peer %.16s lacking verified Ed25519 key pin", op.NectereOp, peerNum)
		return
	}
	if (op.NectereOp == OpChildSwarmDispatch || op.NectereOp == OpChildSwarmPrune) && c.protoVersion == ComlinkProtoV1 {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		log.Printf("[comlinkbridge/federation] rejected v2-only op %s on v1 circuit %.16s", op.NectereOp, peerNum)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	if (op.NectereOp == OpChildSwarmDispatch || op.NectereOp == OpTaskDispatch) && op.CodeSync != nil && op.CodeSync.TransferID != "" {
		xferKey := scopedTransferKey(peerNum, op.CodeSync.TransferID)
		csXfer, ok := f.completedXfers[xferKey]
		if !ok {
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
		if err := verifyCompletedCodeSyncTransfer(csXfer, op.CodeSyncSHA256); err != nil {
			delete(f.completedXfers, xferKey)
			f.mu.Unlock()
			if errors.Is(err, ErrInvalidChunk) {
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrInvalidChunk)
			} else {
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
			}
			log.Printf("[comlinkbridge/federation] rejected %s code_sync transfer from %.16s: %v", op.NectereOp, peerNum, err)
			return
		}
	}
	if op.NectereOp == OpReviewRequest && op.ArtifactTransferID != "" && op.ArtifactPreview == "" {
		xferKey := scopedTransferKey(peerNum, op.ArtifactTransferID)
		if xfer, ok := f.completedXfers[xferKey]; ok {
			if op.ArtifactSHA256 != "" && xfer.sha256Hex != op.ArtifactSHA256 {
				f.mu.Unlock()
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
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
			if err := hooks.OnTaskDispatch(ctx, meta, op); err != nil {
				log.Printf("[comlinkbridge/federation] OnTaskDispatch(peer=%.16s swarm=%s member=%s task=%s): %v", peerNum, op.SwarmID, op.MemberName, op.TaskName, err)
			}
		}
	case OpReviewRequest:
		if hooks.OnReviewRequest != nil {
			if err := hooks.OnReviewRequest(ctx, meta, op); err != nil {
				log.Printf("[comlinkbridge/federation] OnReviewRequest(peer=%.16s swarm=%s member=%s task=%s): %v", peerNum, op.SwarmID, op.MemberName, op.TaskName, err)
			}
		}
	case OpChildSwarmDispatch:
		if hooks.OnChildSwarmDispatch != nil {
			if err := hooks.OnChildSwarmDispatch(ctx, meta, op.SwarmID, op.ParentTaskName, op.ChildSwarmID, op.DelegationGrantRaw, op.BlackboardSeedRaw, op.CodeSync); err != nil {
				log.Printf("[comlinkbridge/federation] OnChildSwarmDispatch(peer=%.16s swarm=%s child=%s): %v", peerNum, op.SwarmID, op.ChildSwarmID, err)
			}
		}
	case OpChildSwarmPrune:
		if hooks.OnChildSwarmPrune != nil {
			if err := hooks.OnChildSwarmPrune(ctx, meta, op.SwarmID, op.ChildSwarmID, op.Reason); err != nil {
				log.Printf("[comlinkbridge/federation] OnChildSwarmPrune(peer=%.16s swarm=%s child=%s): %v", peerNum, op.SwarmID, op.ChildSwarmID, err)
			}
		}
	case OpAccordVoteRequest:
		if hooks.OnAccordVoteRequest != nil {
			if err := hooks.OnAccordVoteRequest(ctx, meta, op.SwarmID, op.MemberName, op.GateID, op.Payload); err != nil {
				log.Printf("[comlinkbridge/federation] OnAccordVoteRequest(peer=%.16s swarm=%s member=%s gate=%s): %v", peerNum, op.SwarmID, op.MemberName, op.GateID, err)
			}
		}
	case OpBoardDelta:
		if hooks.OnBoardDelta != nil {
			if err := hooks.OnBoardDelta(ctx, meta, op.SwarmID, op.BoardDelta); err != nil {
				log.Printf("[comlinkbridge/federation] OnBoardDelta(peer=%.16s swarm=%s): %v", peerNum, op.SwarmID, err)
			}
		}
	}
}

func (f *FederationBridge) handleBlackboardPromote(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return
	}
	if c.protoVersion != ComlinkProtoV2 {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		log.Printf("[comlinkbridge/federation] rejected v2-only op %s on protoVersion=%d circuit %.16s", op.NectereOp, c.protoVersion, peerNum)
		return
	}
	pin, allowed := f.allowedParents[peerNum]
	if c.inbound && !allowed {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		log.Printf("[comlinkbridge/federation] rejected inbound %s from non-allowlisted peer %.16s", op.NectereOp, peerNum)
		return
	}
	if pin != "" && (!c.helloVerified || c.peerPubID != pin) {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected %s from peer %.16s lacking verified Ed25519 key pin", op.NectereOp, peerNum)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	meta.ChildSwarmID = op.ChildSwarmID
	hook := f.hooks.OnBlackboardPromote
	f.mu.Unlock()

	if hook != nil {
		if err := hook(ctx, meta, op.SwarmID, op.BlackboardEntryRaw); err != nil {
			log.Printf("[comlinkbridge/federation] OnBlackboardPromote(%s): %v", op.SwarmID, err)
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
	if c.protoVersion != ComlinkProtoV2 {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		log.Printf("[comlinkbridge/federation] rejected v2-only op %s on protoVersion=%d circuit %.16s", op.NectereOp, c.protoVersion, peerNum)
		return
	}
	pin, allowed := f.allowedParents[peerNum]
	if c.inbound && !allowed {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		log.Printf("[comlinkbridge/federation] rejected inbound %s from non-allowlisted peer %.16s", op.NectereOp, peerNum)
		return
	}
	if pin != "" && (!c.helloVerified || c.peerPubID != pin) {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected %s from peer %.16s lacking verified Ed25519 key pin", op.NectereOp, peerNum)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	var archiveBytes []byte
	var archiveXferKey string
	if op.ProofArchiveTransferID != "" {
		archiveXferKey = scopedTransferKey(peerNum, op.ProofArchiveTransferID)
		if xfer, ok := f.completedXfers[archiveXferKey]; ok {
			if op.ProofArchiveSHA256 != "" && xfer.sha256Hex != op.ProofArchiveSHA256 {
				f.mu.Unlock()
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
				log.Printf("[comlinkbridge/federation] rejected child_rollup_return archive digest mismatch from %.16s", peerNum)
				return
			}
			archiveBytes = xfer.data
		} else {
			queuedOp := op
			queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
			f.pendingXferOps[archiveXferKey] = append(f.pendingXferOps[archiveXferKey], pendingTransferOp{
				peerNumber: peerNum,
				callID:     callID,
				op:         queuedOp,
				receivedAt: time.Now(),
			})
			f.mu.Unlock()
			return
		}
	}
	if op.CodeSync != nil && op.CodeSync.TransferID != "" {
		csKey := scopedTransferKey(peerNum, op.CodeSync.TransferID)
		if _, ok := f.completedXfers[csKey]; !ok {
			queuedOp := op
			queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
			f.pendingXferOps[csKey] = append(f.pendingXferOps[csKey], pendingTransferOp{
				peerNumber: peerNum,
				callID:     callID,
				op:         queuedOp,
				receivedAt: time.Now(),
			})
			f.mu.Unlock()
			return
		}
	}
	if archiveXferKey != "" {
		delete(f.completedXfers, archiveXferKey)
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	meta.ChildSwarmID = op.ChildSwarmID
	meta.ProofArchiveSHA256 = op.ProofArchiveSHA256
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
	c.peerPub = nil
	c.peerPubID = ""
	c.peerHelloSeen = false
	c.peerDualLane = false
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
	// If only the optional bulk lane dropped, fall back gracefully to single-lane primary callID.
	if c.bulkCallID != "" && ev.Call == c.bulkCallID {
		c.bulkCallID = ""
		c.bulkInbound = false
		c.bulkConfirmed = false
		c.bulkDropAt = time.Now()
		f.mu.Unlock()
		return true
	}
	if c.bulkCallID != "" {
		delete(f.callToPeer, c.bulkCallID)
		c.bulkCallID = ""
		c.bulkInbound = false
		c.bulkConfirmed = false
	}
	if c.helloTimer != nil {
		c.helloTimer.Stop()
		c.helloTimer = nil
	}
	c.callID = ""
	resetHandshakeStateLocked(c)

	isWSPeer := f.isWorkspacePeerLocked(peerNum)
	var onWSOffline func(string)
	if isWSPeer {
		onWSOffline = f.hooks.OnWorkspacePeerOffline
	}

	hasActiveWork := len(c.streams) > 0 || len(c.queuedOutbound) > 0 || isWSPeer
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
	c.lastDropReason = normalizeDisconnectReason(ev.Type)
	shouldRedial := (!c.inbound || isWSPeer) && !f.closed && !c.redialing
	if shouldRedial {
		f.startRedialLocked(c)
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	if onWSOffline != nil {
		onWSOffline(peerNum)
	}
	if f.reassembler != nil {
		f.reassembler.MarkScopeResumed(peerNum)
	}
	f.outboundTransfers.MarkPeerResumed(peerNum)
	f.persistSnapshot(snap, seq)
	return true
}

// MarkAllReconnecting transitions all active circuits to CircuitReconnecting on
// handset disconnect instead of wiping persisted circuit metadata.
func (f *FederationBridge) MarkAllReconnecting() {
	if f == nil {
		return
	}
	var offlineWSPeers []string
	var onWSOffline func(string)
	f.mu.Lock()
	f.callToPeer = make(map[string]string)
	onWSOffline = f.hooks.OnWorkspacePeerOffline
	for peerNum, c := range f.circuits {
		if c.state == CircuitClosed {
			continue
		}
		if f.isWorkspacePeerLocked(peerNum) {
			offlineWSPeers = append(offlineWSPeers, peerNum)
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
		c.bulkCallID = ""
		c.bulkInbound = false
		c.bulkConfirmed = false
		resetHandshakeStateLocked(c)
		c.state = CircuitReconnecting
		c.lastDropReason = disconnectReasonDisconnected
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	if onWSOffline != nil {
		for _, p := range offlineWSPeers {
			onWSOffline(p)
		}
	}
	if f.reassembler != nil {
		f.reassembler.MarkAllResumed()
	}
	f.outboundTransfers.MarkAllResumed()
	f.persistSnapshot(snap, seq)
}

// TriggerRedialAll launches exponential-backoff redial loops for every outbound
// circuit currently in CircuitReconnecting state (e.g. after daemon restart or client swap)
// and auto-dials all configured NECTERE_COMLINK_WORKSPACE_PEERS.
func (f *FederationBridge) TriggerRedialAll() {
	if f == nil {
		return
	}
	f.mu.Lock()
	if f.closed || f.client == nil {
		f.mu.Unlock()
		return
	}
	now := time.Now().UTC()
	for peerNum := range f.workspacePeers {
		if peerNum == "" || (f.selfNumber != "" && peerNum == f.selfNumber) {
			continue
		}
		if _, exists := f.circuits[peerNum]; !exists {
			f.circuits[peerNum] = &hostCircuit{
				peerNumber:     peerNum,
				peerSpec:       peerNum,
				state:          CircuitReconnecting,
				streams:        make(map[streamKey]*virtualStream),
				protocols:      make(map[string]string),
				lastActivity:   now,
				lastDropReason: redialReasonRestored,
			}
		}
	}
	for peerNum, c := range f.circuits {
		if c.state == CircuitReconnecting && (!c.inbound || f.isWorkspacePeerLocked(peerNum)) && !c.redialing {
			f.startRedialLocked(c)
		}
	}
	f.mu.Unlock()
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

func (f *FederationBridge) startRedialLocked(c *hostCircuit) {
	if c.redialCancel != nil {
		c.redialCancel()
	}
	rCtx, cancel := context.WithCancel(context.Background())
	c.redialCancel = cancel
	c.redialing = true
	peerNum := c.peerNumber
	dropReason := normalizeRedialReason(c.lastDropReason)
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

			attemptStart := time.Now()
			telemetry.Default().Comlink.ObserveRedial("")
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
							cur.inbound = false
							cur.callID = newCallID
							cur.state = CircuitDialing
							cur.lastDropReason = ""
							cur.redialing = false
							cur.redialCancel = nil
							f.callToPeer[newCallID] = peerNum
							snap, seq := f.buildPersistSnapshotLocked()
							f.mu.Unlock()
							f.persistSnapshot(snap, seq)
							emitCircuitRedial("ok", dropReason, time.Since(attemptStart))
							return
						} else if cur != nil && !f.closed && cur.state != CircuitClosed && cur.callID == newCallID {
							// Early "answer" notification already adopted newCallID while Dial was in flight.
							cur.lastDropReason = ""
							cur.redialing = false
							cur.redialCancel = nil
							f.mu.Unlock()
							emitCircuitRedial("ok", dropReason, time.Since(attemptStart))
							return
						} else if cur != nil {
							cur.redialing = false
							cur.redialCancel = nil
						}
						f.mu.Unlock()
						huCtx, huCancel := context.WithTimeout(context.Background(), 5*time.Second)
						_ = client.Hangup(huCtx, newCallID)
						huCancel()
						emitCircuitRedial("ok", dropReason, time.Since(attemptStart))
						return
					}
					outcome := "dial_error"
					if rCtx.Err() != nil {
						outcome = "canceled"
					}
					emitCircuitRedial(outcome, dropReason, time.Since(attemptStart))
				} else {
					dCancel()
					outcome := "offline"
					if wErr != nil {
						outcome = "whois_error"
						if rCtx.Err() != nil {
							outcome = "canceled"
						}
					}
					emitCircuitRedial(outcome, dropReason, time.Since(attemptStart))
				}
			} else {
				emitCircuitRedial("no_client", dropReason, time.Since(attemptStart))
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
	for _, rc := range f.remoteChildren {
		if rc != nil {
			snap.RemoteChildren = append(snap.RemoteChildren, *rc)
		}
	}
	for _, gn := range f.seenGrantNonces {
		snap.SeenGrantNonces = append(snap.SeenGrantNonces, gn)
	}
	return snap, seq
}

// Persistence ordering invariant (lock order: persistMu -> mu; NEVER mu -> persistMu):
// Point SQLite ops skip only when seq <= lastFullSnapshotSeq || seq <= keySeq[k], so distinct-key
// concurrent writes are never dropped while stale same-key ops cannot overwrite newer state.
// Full snapshots skip when seq <= lastFullSnapshotSeq, and rebuild fresh under f.mu if seq < maxPointPersistSeq.
func (f *FederationBridge) persistSnapshot(snap persistedFederationState, seq uint64) {
	f.persistMu.Lock()
	defer f.persistMu.Unlock()
	if seq <= f.lastFullSnapshotSeq {
		return
	}
	if f.store != nil {
		if seq < f.maxPointPersistSeq {
			f.mu.Lock()
			snap, seq = f.buildPersistSnapshotLocked()
			f.mu.Unlock()
		}
		if err := f.store.SaveSnapshot(snap); err != nil {
			log.Printf("[comlinkbridge/federation] persist sqlite snapshot failed: %v", err)
			return
		}
		f.recordFullSnapshotLocked(seq)
		return
	}
	f.mu.Lock()
	path := f.statePath
	f.mu.Unlock()
	if path == "" {
		return
	}
	if err := writeFederationStateJSON(path, snap); err != nil {
		log.Printf("[comlinkbridge/federation] %v", err)
		return
	}
	f.recordFullSnapshotLocked(seq)
}

func (f *FederationBridge) recordFullSnapshotLocked(seq uint64) {
	if seq > f.lastFullSnapshotSeq {
		f.lastFullSnapshotSeq = seq
	}
	if seq > f.lastPersistedSeq {
		f.lastPersistedSeq = seq
	}
	for k, v := range f.childPersistSeq {
		if v <= f.lastFullSnapshotSeq {
			delete(f.childPersistSeq, k)
		}
	}
	for k, v := range f.noncePersistSeq {
		if v <= f.lastFullSnapshotSeq {
			delete(f.noncePersistSeq, k)
		}
	}
}

func (f *FederationBridge) persistFallbackJSONLocked() {
	f.mu.Lock()
	if f.closed || f.statePath == "" {
		f.mu.Unlock()
		return
	}
	path := f.statePath
	snap, freshSeq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	if err := writeFederationStateJSON(path, snap); err != nil {
		log.Printf("[comlinkbridge/federation] %v", err)
		return
	}
	f.recordFullSnapshotLocked(freshSeq)
}

func (f *FederationBridge) persistChildUpsert(rec RemoteChildRecord, seq uint64) {
	f.persistMu.Lock()
	defer f.persistMu.Unlock()
	if seq <= f.lastFullSnapshotSeq || seq <= f.childPersistSeq[rec.ChildSwarmID] {
		return
	}
	if f.store == nil {
		f.persistFallbackJSONLocked()
		return
	}
	if err := f.store.UpsertChild(rec); err != nil {
		log.Printf("[comlinkbridge/federation] persist sqlite child upsert %q failed: %v", rec.ChildSwarmID, err)
		return
	}
	if f.childPersistSeq == nil {
		f.childPersistSeq = make(map[string]uint64)
	}
	f.childPersistSeq[rec.ChildSwarmID] = seq
	if seq > f.maxPointPersistSeq {
		f.maxPointPersistSeq = seq
	}
	if seq > f.lastPersistedSeq {
		f.lastPersistedSeq = seq
	}
}

func (f *FederationBridge) persistChildDelete(childSwarmID string, seq uint64) {
	f.persistMu.Lock()
	defer f.persistMu.Unlock()
	if seq <= f.lastFullSnapshotSeq || seq <= f.childPersistSeq[childSwarmID] {
		return
	}
	if f.store == nil {
		f.persistFallbackJSONLocked()
		return
	}
	if err := f.store.DeleteChild(childSwarmID); err != nil {
		log.Printf("[comlinkbridge/federation] persist sqlite child delete %q failed: %v", childSwarmID, err)
		return
	}
	if f.childPersistSeq == nil {
		f.childPersistSeq = make(map[string]uint64)
	}
	f.childPersistSeq[childSwarmID] = seq
	if seq > f.maxPointPersistSeq {
		f.maxPointPersistSeq = seq
	}
	if seq > f.lastPersistedSeq {
		f.lastPersistedSeq = seq
	}
}

func (f *FederationBridge) persistNonceRecord(gn SeenGrantNonce, evictedKey string, prunedKeys []string, pruneBefore time.Time, seq uint64) {
	f.persistMu.Lock()
	defer f.persistMu.Unlock()
	if seq <= f.lastFullSnapshotSeq {
		return
	}
	if f.store == nil {
		f.persistFallbackJSONLocked()
		return
	}
	if f.noncePersistSeq == nil {
		f.noncePersistSeq = make(map[string]uint64)
	}
	updated := false
	if len(prunedKeys) > 0 {
		if len(prunedKeys) > 32 && !pruneBefore.IsZero() && seq >= f.maxPointPersistSeq {
			if _, err := f.store.PruneExpiredNonces(pruneBefore); err != nil {
				log.Printf("[comlinkbridge/federation] persist sqlite prune expired nonces failed: %v", err)
			} else {
				for _, pk := range prunedKeys {
					if seq > f.noncePersistSeq[pk] {
						f.noncePersistSeq[pk] = seq
					}
				}
				updated = true
			}
		} else {
			for _, pk := range prunedKeys {
				if seq <= f.noncePersistSeq[pk] {
					continue
				}
				if err := f.store.DeleteNonce(pk); err != nil {
					log.Printf("[comlinkbridge/federation] persist sqlite nonce prune delete %q failed: %v", pk, err)
					continue
				}
				f.noncePersistSeq[pk] = seq
				updated = true
			}
		}
	}
	if evictedKey != "" && seq > f.noncePersistSeq[evictedKey] {
		if err := f.store.DeleteNonce(evictedKey); err != nil {
			log.Printf("[comlinkbridge/federation] persist sqlite nonce evict %q failed: %v", evictedKey, err)
		} else {
			f.noncePersistSeq[evictedKey] = seq
			updated = true
		}
	}
	if seq > f.noncePersistSeq[gn.Key] {
		if err := f.store.RecordNonce(gn); err != nil {
			log.Printf("[comlinkbridge/federation] persist sqlite nonce record %q failed: %v", gn.Key, err)
		} else {
			f.noncePersistSeq[gn.Key] = seq
			updated = true
		}
	}
	if updated {
		if seq > f.maxPointPersistSeq {
			f.maxPointPersistSeq = seq
		}
		if seq > f.lastPersistedSeq {
			f.lastPersistedSeq = seq
		}
	}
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
	return nil
}

func writeFederationStateJSON(path string, snap persistedFederationState) error {
	return writePrivateJSONFile(path, snap)
}

// LoadState restores persisted daemon-wide hostCircuits, authorizedStreams, queued outbound
// frames, and active remote dispatch records from <dataDir>/comlink_federation.json.
func (f *FederationBridge) LoadState() error {
	f.mu.Lock()
	path := f.statePath
	f.mu.Unlock()
	var snap persistedFederationState
	f.persistMu.Lock()
	store := f.store
	f.persistMu.Unlock()
	if store != nil {
		loaded, err := store.LoadAll()
		if err != nil {
			return err
		}
		snap = loaded
	} else {
		if path == "" {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(raw, &snap); err != nil {
			return fmt.Errorf("decode %s: %w", path, err)
		}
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
			streams:        make(map[streamKey]*virtualStream, len(pc.Streams)),
			queuedOutbound: append([]queuedOutbound(nil), pc.QueuedOutbound...),
			protocols:      make(map[string]string),
			lastActivity:   pc.UpdatedAt,
			lastDropReason: redialReasonRestored,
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
	for i := range snap.RemoteChildren {
		rc := snap.RemoteChildren[i]
		if rc.ChildSwarmID == "" {
			continue
		}
		if _, exists := f.remoteChildren[rc.ChildSwarmID]; !exists {
			cp := rc
			f.remoteChildren[rc.ChildSwarmID] = &cp
		}
	}
	for i := range snap.SeenGrantNonces {
		gn := snap.SeenGrantNonces[i]
		if gn.Key == "" {
			continue
		}
		if _, exists := f.seenGrantNonces[gn.Key]; !exists {
			f.seenGrantNonces[gn.Key] = gn
		}
	}
	return nil
}

// handleInboundWorkspaceOp processes v2 Peer Workspace Bus frames strictly
// authorized against NECTERE_COMLINK_WORKSPACE_PEERS (disjoint from allowedParents).
func (f *FederationBridge) handleInboundWorkspaceOp(ctx context.Context, peerNum, callID string, rawFrameLen int, op remoteOpMessage) {
	if rawFrameLen > MaxEventTextBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		log.Printf("[comlinkbridge/federation] rejected oversized workspace op %s (%d bytes > %d) from %.16s",
			op.NectereOp, rawFrameLen, MaxEventTextBytes, peerNum)
		return
	}

	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil || c.callID != callID || c.protoVersion != ComlinkProtoV2 || !c.helloVerified {
		wasV1 := c != nil && c.protoVersion == ComlinkProtoV1
		f.mu.Unlock()
		if wasV1 {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		}
		log.Printf("[comlinkbridge/federation] rejected workspace op %s on unverified/non-v2 circuit %.16s", op.NectereOp, peerNum)
		return
	}
	wsPin, allowed := f.workspacePeers[peerNum]
	if !allowed {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		log.Printf("[comlinkbridge/federation] rejected workspace op %s from non-workspace peer %.16s", op.NectereOp, peerNum)
		return
	}
	if wsPin != "" && c.peerPubID != wsPin {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected workspace op %s from peer %.16s lacking verified Ed25519 key pin", op.NectereOp, peerNum)
		return
	}
	if op.MsgID == "" || f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	hooks := f.hooks
	client := f.client
	f.mu.Unlock()

	switch op.NectereOp {
	case OpWorkspaceAnnounce:
		if len(op.WorkspaceAnnounceRaw) > 0 {
			var ann swarm.RemoteWorkspaceAnnounce
			if err := json.Unmarshal(op.WorkspaceAnnounceRaw, &ann); err == nil {
				ann = FilterWorkspaceAnnounceByPrefixes(ann, WorkspacePrefixesFromEnv())
				if digests := ComputeWorkspaceDigest(ann); len(digests) > 0 {
					f.mu.Lock()
					if f.lastPeerWSDigest == nil {
						f.lastPeerWSDigest = make(map[string]map[string]string)
					}
					if f.lastPeerWSDigest[peerNum] == nil {
						f.lastPeerWSDigest[peerNum] = make(map[string]string)
					}
					for fp, d := range digests {
						f.lastPeerWSDigest[peerNum][fp] = d
					}
					f.mu.Unlock()
				}
				if hooks.OnWorkspaceAnnounce != nil {
					_ = hooks.OnWorkspaceAnnounce(ctx, meta, ann)
				}
			} else {
				log.Printf("[comlinkbridge/federation] malformed workspace_announce from %.16s: %v", peerNum, err)
			}
		}
		if op.RequestFullSync && hooks.OnWorkspacePeerOnline != nil {
			hooks.OnWorkspacePeerOnline(ctx, peerNum, meta.PeerPubID)
		}

	case OpWorkspaceDigest:
		if len(op.WorkspaceDigests) == 0 || client == nil {
			return
		}
		f.mu.Lock()
		known := f.lastPeerWSDigest[peerNum]
		matched := true
		for fp, want := range op.WorkspaceDigests {
			if known == nil || known[fp] != want {
				matched = false
				break
			}
		}
		f.mu.Unlock()
		if !matched {
			reqMsg := remoteOpMessage{
				NectereOp:         OpWorkspaceDigestReq,
				ProtoVersion:      ComlinkProtoV2,
				MsgID:             newMsgID(),
				WorkspacePrefixes: WorkspacePrefixesFromEnv(),
			}
			if raw, err := json.Marshal(reqMsg); err == nil {
				_ = f.sendWorkspaceOrderedFrame(ctx, client, callID, string(raw))
			}
		}

	case OpWorkspaceDigestReq:
		f.mu.Lock()
		cached := make([]swarm.RemoteWorkspaceAnnounce, 0, len(f.localWSAnnounces))
		for _, ann := range f.localWSAnnounces {
			cached = append(cached, cloneWorkspaceAnnounce(ann))
		}
		f.mu.Unlock()
		if len(cached) == 0 {
			if hooks.OnWorkspacePeerOnline != nil {
				hooks.OnWorkspacePeerOnline(ctx, peerNum, meta.PeerPubID)
			}
			return
		}
		for _, ann := range cached {
			if len(op.WorkspacePrefixes) > 0 {
				ann = FilterWorkspaceAnnounceByPrefixes(ann, op.WorkspacePrefixes)
			}
			_ = f.SendWorkspaceAnnounceToPeer(ctx, peerNum, ann)
		}

	case OpWorkspaceLeaseDelta:
		var delta swarm.RemoteWorkspaceLeaseDelta
		if err := json.Unmarshal(op.WorkspaceLeaseDeltaRaw, &delta); err != nil {
			log.Printf("[comlinkbridge/federation] malformed workspace_lease_delta from %.16s: %v", peerNum, err)
			return
		}
		if hooks.OnWorkspaceLeaseDelta != nil {
			if hooks.OnWorkspaceLeaseDelta(ctx, meta, delta) && client != nil {
				f.sendWorkspaceFullSyncRequest(ctx, client, callID)
			}
		}

	case OpWorkspaceMessage, OpWorkspaceBlackboard:
		var ev swarm.WorkspaceEvent
		if err := json.Unmarshal(op.WorkspaceEventRaw, &ev); err != nil {
			log.Printf("[comlinkbridge/federation] malformed %s from %.16s: %v", op.NectereOp, peerNum, err)
			return
		}
		if meta.PeerPub == nil || meta.PeerPubID == "" || len(ev.OriginSig) == 0 || strings.TrimSpace(ev.RepoFingerprint) == "" {
			log.Printf("[comlinkbridge/federation] rejected unsigned or incomplete %s from %.16s", op.NectereOp, peerNum)
			return
		}
		if ev.OriginPubID != meta.PeerPubID {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
			log.Printf("[comlinkbridge/federation] rejected %s from %.16s: origin_pub_id %q != circuit peer %q",
				op.NectereOp, peerNum, ev.OriginPubID, meta.PeerPubID)
			return
		}
		if err := nex.Verify(*meta.PeerPub, workspaceMsgSignDomain, canonicalWorkspaceEventPayload(ev), ev.OriginSig); err != nil {
			log.Printf("[comlinkbridge/federation] rejected %s from %.16s: invalid Ed25519 origin_sig: %v", op.NectereOp, peerNum, err)
			return
		}
		if ev.OriginMsgID != "" && f.isDuplicateMsg(peerNum, "wsev:"+ev.OriginMsgID) {
			return
		}
		ev.WSKey = ""
		if op.NectereOp == OpWorkspaceMessage {
			if hooks.OnWorkspaceMessage != nil {
				if err := hooks.OnWorkspaceMessage(ctx, meta, ev); err != nil {
					log.Printf("[comlinkbridge/federation] OnWorkspaceMessage(%.16s): %v", peerNum, err)
				}
			}
		} else {
			if hooks.OnWorkspaceBlackboard != nil {
				if err := hooks.OnWorkspaceBlackboard(ctx, meta, ev); err != nil {
					log.Printf("[comlinkbridge/federation] OnWorkspaceBlackboard(%.16s): %v", peerNum, err)
				}
			}
		}
	}
}

func (f *FederationBridge) sendWorkspaceFullSyncRequest(ctx context.Context, client *Client, callID string) {
	if client == nil || callID == "" {
		return
	}
	msg := remoteOpMessage{
		NectereOp:       OpWorkspaceAnnounce,
		ProtoVersion:    ComlinkProtoV2,
		MsgID:           newMsgID(),
		RequestFullSync: true,
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return
	}
	_ = f.sendWorkspaceOrderedFrame(ctx, client, callID, string(raw))
}

func (f *FederationBridge) sendWorkspaceOrderedFrame(ctx context.Context, client *Client, callID, frameJSON string) error {
	if client == nil || callID == "" {
		return errors.New("comlinkbridge: circuit unavailable for workspace frame")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	f.wsSendMu.Lock()
	defer f.wsSendMu.Unlock()
	return client.SayFrame(ctx, callID, frameJSON)
}

func (f *FederationBridge) signWorkspaceEvent(ev swarm.WorkspaceEvent) (swarm.WorkspaceEvent, error) {
	if len(f.daemonID.Signing) == 0 {
		return swarm.WorkspaceEvent{}, errors.New("comlinkbridge: daemon Ed25519 signing key unavailable")
	}
	out := ev
	out.WSKey = ""
	out.Seq = 0
	out.PrevSHA256 = ""
	out.EntrySHA256 = ""
	if out.OriginMsgID == "" {
		out.OriginMsgID = newMsgID()
	}
	out.OriginPubID = f.daemonPub.ID()
	if len(out.Paths) == 0 {
		out.Paths = nil
	} else {
		out.Paths = append([]string(nil), out.Paths...)
	}
	out.OriginSig = nex.Sign(f.daemonID, workspaceMsgSignDomain, canonicalWorkspaceEventPayload(out))
	return out, nil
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

func (f *FederationBridge) onlineWorkspaceTargetsLocked() (*Client, []workspaceTarget) {
	if f.closed || f.client == nil || len(f.workspacePeers) == 0 {
		return nil, nil
	}
	var targets []workspaceTarget
	for peerNum := range f.workspacePeers {
		c := f.circuits[peerNum]
		if c == nil || c.state != CircuitOnline || c.protoVersion != ComlinkProtoV2 || !c.helloVerified || c.callID == "" {
			continue
		}
		targets = append(targets, workspaceTarget{peerNum: peerNum, callID: c.callID})
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i].peerNum < targets[j].peerNum })
	return f.client, targets
}

func (f *FederationBridge) resolveWorkspacePeerByPrefixLocked(peerPrefix string) (string, error) {
	pfx := strings.ToLower(strings.TrimSpace(peerPrefix))
	if strings.HasPrefix(pfx, "peer:") {
		parts := strings.SplitN(pfx, ":", 3)
		if len(parts) >= 2 {
			pfx = strings.TrimSpace(parts[1])
		}
	}
	if pfx == "" {
		return "", fmt.Errorf("%w: empty workspace peer prefix", ErrWorkspacePeerNotAllowed)
	}
	if _, exact := f.workspacePeers[pfx]; exact {
		return pfx, nil
	}
	var matches []string
	for peerNum := range f.workspacePeers {
		if strings.HasPrefix(peerNum, pfx) {
			matches = append(matches, peerNum)
		}
	}
	sort.Strings(matches)
	if len(matches) == 0 {
		return "", fmt.Errorf("%w: no workspace peer matching prefix %q", ErrWorkspacePeerNotAllowed, peerPrefix)
	}
	if len(matches) > 1 {
		return "", fmt.Errorf("comlinkbridge: ambiguous workspace peer prefix %q matches %d peers", peerPrefix, len(matches))
	}
	return matches[0], nil
}

// SendWorkspaceAnnounceToPeer transmits a sized workspace_announce frame to a single
// online verified v2 workspace peer on the ordered workspace circuit send path.
func (f *FederationBridge) SendWorkspaceAnnounceToPeer(ctx context.Context, peerNum string, announce swarm.RemoteWorkspaceAnnounce) error {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	if !f.isWorkspacePeerLocked(peerNum) {
		f.mu.Unlock()
		return fmt.Errorf("%w: peer %.16s", ErrWorkspacePeerNotAllowed, peerNum)
	}
	c := f.circuits[peerNum]
	if f.closed || f.client == nil || c == nil || c.state != CircuitOnline || c.protoVersion != ComlinkProtoV2 || !c.helloVerified || c.callID == "" {
		f.mu.Unlock()
		return nil
	}
	client := f.client
	callID := c.callID
	hostLabel := f.hostLabel
	explicitHost := f.explicitHostLabel
	f.mu.Unlock()

	announce = FilterWorkspaceAnnounceByPrefixes(announce, WorkspacePrefixesFromEnv())
	announce = applyHostLabelToAnnounce(announce, hostLabel, explicitHost)
	raw, err := fitWorkspaceAnnounceFrame(announce, FrameChunkTriggerBytes)
	if err != nil {
		return err
	}
	if err := f.sendWorkspaceOrderedFrame(ctx, client, callID, string(raw)); err != nil {
		return err
	}
	f.mu.Lock()
	f.recordSentWorkspaceAnnounceLocked(peerNum, announce)
	f.mu.Unlock()
	return nil
}

// BroadcastWorkspaceAnnounce implements swarm.WorkspaceMeshDispatcher, sending a sized
// workspace_announce frame to all online verified v2 peers in NECTERE_COMLINK_WORKSPACE_PEERS.
func (f *FederationBridge) BroadcastWorkspaceAnnounce(ctx context.Context, announce swarm.RemoteWorkspaceAnnounce) error {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	client, targets := f.onlineWorkspaceTargetsLocked()
	hostLabel := f.hostLabel
	explicitHost := f.explicitHostLabel
	f.mu.Unlock()
	if client == nil || len(targets) == 0 {
		return nil
	}
	announce = FilterWorkspaceAnnounceByPrefixes(announce, WorkspacePrefixesFromEnv())
	announce = applyHostLabelToAnnounce(announce, hostLabel, explicitHost)
	var firstErr error
	for _, t := range targets {
		raw, err := fitWorkspaceAnnounceFrame(announce, FrameChunkTriggerBytes)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if err := f.sendWorkspaceOrderedFrame(ctx, client, t.callID, string(raw)); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		f.mu.Lock()
		f.recordSentWorkspaceAnnounceLocked(t.peerNum, announce)
		f.mu.Unlock()
	}
	return firstErr
}

// BroadcastWorkspaceLeaseDelta implements swarm.WorkspaceMeshDispatcher, sending a sized
// incremental lease delta on the same ordered circuit send path as workspace_announce.
func (f *FederationBridge) BroadcastWorkspaceLeaseDelta(ctx context.Context, delta swarm.RemoteWorkspaceLeaseDelta) error {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	client, targets := f.onlineWorkspaceTargetsLocked()
	hostLabel := f.hostLabel
	explicitHost := f.explicitHostLabel
	f.mu.Unlock()
	if client == nil || len(targets) == 0 {
		return nil
	}
	if hostLabel != "" && (explicitHost || strings.TrimSpace(delta.HostLabel) == "") {
		delta.HostLabel = hostLabel
	}
	var firstErr error
	for _, t := range targets {
		raw, err := fitWorkspaceLeaseDeltaFrame(delta, FrameChunkTriggerBytes)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if err := f.sendWorkspaceOrderedFrame(ctx, client, t.callID, string(raw)); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// SendWorkspaceMessage implements swarm.WorkspaceMeshDispatcher, resolving peerPrefix
// strictly within NECTERE_COMLINK_WORKSPACE_PEERS and signing ev with this daemon's Ed25519 key.
func (f *FederationBridge) SendWorkspaceMessage(ctx context.Context, peerPrefix string, ev swarm.WorkspaceEvent) error {
	if f == nil {
		return errors.New("comlinkbridge: federation bridge unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	signed, err := f.signWorkspaceEvent(ev)
	if err != nil {
		return err
	}
	evRaw, err := json.Marshal(signed)
	if err != nil {
		return err
	}
	op := remoteOpMessage{
		NectereOp:         OpWorkspaceMessage,
		ProtoVersion:      ComlinkProtoV2,
		MsgID:             newMsgID(),
		WorkspaceEventRaw: evRaw,
	}
	raw, err := json.Marshal(op)
	if err != nil {
		return err
	}
	if len(raw) > MaxEventTextBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return fmt.Errorf("%w: workspace_message size %d > %d", ErrFrameTooLarge, len(raw), MaxEventTextBytes)
	}

	f.mu.Lock()
	peerNum, err := f.resolveWorkspacePeerByPrefixLocked(peerPrefix)
	if err != nil {
		f.mu.Unlock()
		return err
	}
	c := f.circuits[peerNum]
	if c == nil || c.state == CircuitClosed {
		f.mu.Unlock()
		return fmt.Errorf("comlinkbridge: no active circuit for workspace peer %.16s", peerNum)
	}
	if c.protoVersion == ComlinkProtoV1 {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		return ErrRemoteParentUnsupported
	}
	callID := c.callID
	canSendNow := c.state == CircuitOnline && c.protoVersion == ComlinkProtoV2 && c.helloVerified && callID != ""
	f.mu.Unlock()

	if !canSendNow {
		return f.enqueueOutboundItem(peerNum, queuedOutbound{
			MsgID:     op.MsgID,
			Op:        op.NectereOp,
			FrameJSON: string(raw),
		})
	}
	return f.sendFrameOrQueue(ctx, peerNum, callID, op, raw)
}

// BroadcastWorkspaceBlackboard implements swarm.WorkspaceMeshDispatcher, signing ev with
// this daemon's Ed25519 key and transmitting to all configured NECTERE_COMLINK_WORKSPACE_PEERS.
func (f *FederationBridge) BroadcastWorkspaceBlackboard(ctx context.Context, ev swarm.WorkspaceEvent) error {
	if f == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	signed, err := f.signWorkspaceEvent(ev)
	if err != nil {
		return err
	}
	evRaw, err := json.Marshal(signed)
	if err != nil {
		return err
	}
	type bbPeer struct {
		peerNum    string
		callID     string
		canSendNow bool
	}
	f.mu.Lock()
	var peers []bbPeer
	for peerNum := range f.workspacePeers {
		c := f.circuits[peerNum]
		if c == nil || c.state == CircuitClosed || c.protoVersion == ComlinkProtoV1 {
			continue
		}
		peers = append(peers, bbPeer{
			peerNum:    peerNum,
			callID:     c.callID,
			canSendNow: c.state == CircuitOnline && c.protoVersion == ComlinkProtoV2 && c.helloVerified && c.callID != "",
		})
	}
	f.mu.Unlock()
	if len(peers) == 0 {
		return nil
	}
	sort.Slice(peers, func(i, j int) bool { return peers[i].peerNum < peers[j].peerNum })

	var firstErr error
	for _, p := range peers {
		op := remoteOpMessage{
			NectereOp:         OpWorkspaceBlackboard,
			ProtoVersion:      ComlinkProtoV2,
			MsgID:             newMsgID(),
			WorkspaceEventRaw: evRaw,
		}
		raw, mErr := json.Marshal(op)
		if mErr != nil {
			if firstErr == nil {
				firstErr = mErr
			}
			continue
		}
		if len(raw) > MaxEventTextBytes {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
			return fmt.Errorf("%w: workspace_blackboard size %d > %d", ErrFrameTooLarge, len(raw), MaxEventTextBytes)
		}
		var sendErr error
		if !p.canSendNow {
			sendErr = f.enqueueOutboundItem(p.peerNum, queuedOutbound{
				MsgID:     op.MsgID,
				Op:        op.NectereOp,
				FrameJSON: string(raw),
			})
		} else {
			sendErr = f.sendFrameOrQueue(ctx, p.peerNum, p.callID, op, raw)
		}
		if sendErr != nil && firstErr == nil {
			firstErr = sendErr
		}
	}
	return firstErr
}

// RefreshWorkspaceAnnounces triggers a periodic full workspace_announce refresh across
// all online verified v2 workspace peers (no-op when no workspace peers are online).
func (f *FederationBridge) RefreshWorkspaceAnnounces(ctx context.Context) {
	if f == nil {
		return
	}
	f.mu.Lock()
	_, targets := f.onlineWorkspaceTargetsLocked()
	onOnline := f.hooks.OnWorkspacePeerOnline
	f.mu.Unlock()
	if len(targets) == 0 || onOnline == nil {
		return
	}
	onOnline(ctx, "", "")
}

// PeerSelectionRequest describes target workload constraints for choosing the
// healthiest online, verified v2 remote Comlink host peer.
type PeerSelectionRequest struct {
	TargetFamily  string
	TargetBucket  string
	PreferredRole string // e.g. "general", "worker", "verifier_farm", "edge"
	RequireGitRef bool
	MinFreeSlots  int           // defaults to 1 when <= 0
	MaxStaleness  time.Duration // defaults to 90s when <= 0
	ExcludePeers  map[string]bool
	Now           time.Time // optional clock override (defaults to time.Now())
}

// SelectBestRemotePeer scores online, verified, non-stale v2 peer circuits using
// HostCapacity (free slots, bucket/family quota headroom, role hint, git_ref support,
// wake p95 latency, and circuit RTT) with deterministic peer-number tie breaking.
func (f *FederationBridge) SelectBestRemotePeer(req PeerSelectionRequest) (string, bool) {
	if f == nil {
		return "", false
	}
	minFree := req.MinFreeSlots
	if minFree <= 0 {
		minFree = 1
	}
	maxStale := req.MaxStaleness
	if maxStale <= 0 {
		maxStale = 90 * time.Second
	}
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	targetFamily := strings.ToLower(strings.TrimSpace(req.TargetFamily))
	targetBucket := strings.TrimSpace(req.TargetBucket)
	prefRole := strings.ToLower(strings.TrimSpace(req.PreferredRole))

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return "", false
	}

	bestPeer := ""
	bestScore := int64(0)
	found := false
	for peerNum, c := range f.circuits {
		if c == nil || c.state != CircuitOnline || c.protoVersion != ComlinkProtoV2 || !c.helloVerified {
			continue
		}
		if f.selfNumber != "" && peerNum == f.selfNumber {
			continue
		}
		if req.ExcludePeers[peerNum] {
			continue
		}
		_, allowedParent := f.allowedParents[peerNum]
		if c.inbound && !allowedParent {
			continue
		}
		if !c.inbound && f.isWorkspacePeerLocked(peerNum) && !allowedParent && len(c.streams) == 0 {
			continue
		}
		capInfo := c.capacity
		if capInfo.FreeSlots < minFree {
			continue
		}
		if req.RequireGitRef && !capInfo.SupportsGitRefRemote {
			continue
		}
		if !capInfo.UpdatedAt.IsZero() && now.Sub(capInfo.UpdatedAt) > maxStale {
			continue
		}
		if targetFamily != "" && capInfo.FamilyQuotaPct != nil {
			if pct, ok := lookupQuotaPct(capInfo.FamilyQuotaPct, targetFamily); ok && pct <= 0 {
				continue
			}
		}
		if targetBucket != "" && capInfo.BucketQuotaPct != nil {
			if pct, ok := lookupQuotaPct(capInfo.BucketQuotaPct, targetBucket); ok && pct <= 2 {
				continue
			}
		}

		slots := capInfo.FreeSlots
		if slots > 64 {
			slots = 64
		}
		score := int64(slots) * 6
		if targetBucket != "" && capInfo.BucketQuotaPct != nil {
			if pct, ok := lookupQuotaPct(capInfo.BucketQuotaPct, targetBucket); ok {
				score += int64(pct) * 3
			}
		}
		if targetFamily != "" && capInfo.FamilyQuotaPct != nil {
			if pct, ok := lookupQuotaPct(capInfo.FamilyQuotaPct, targetFamily); ok {
				score += int64(pct) * 2
			}
		}
		role := strings.ToLower(strings.TrimSpace(capInfo.RoleHint))
		if prefRole != "" && role == prefRole {
			score += 300
		} else if role == "edge" && prefRole != "edge" {
			score -= 200
		}
		if capInfo.SupportsGitRefRemote {
			score += 50
		}
		if capInfo.WakeP95Ms > 0 {
			pen := capInfo.WakeP95Ms / 50
			if pen > 250 {
				pen = 250
			}
			score -= pen
		}
		if capInfo.RTTMs > 0 {
			pen := capInfo.RTTMs / 2
			if pen > 200 {
				pen = 200
			}
			score -= pen
		}
		if !found || score > bestScore || (score == bestScore && peerNum < bestPeer) {
			bestPeer = peerNum
			bestScore = score
			found = true
		}
	}
	return bestPeer, found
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

