package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nexum/v3/pactum"
	"log"
	"os"
	"strings"
	"time"
)

// Standard attention and escalation kinds. Coordinator-only kinds stay internal
// to the engine and @coordinator (informational history only); the remaining
// human-actionable kinds may raise pending attention items and Comlink cards.
const (
	EscalationKindPendingPermission     = "pending_permission"
	EscalationKindPendingQuestion       = "pending_question"
	EscalationKindAccordDeadlocked      = "accord_deadlocked"
	EscalationKindReworkExhausted       = "rework_exhausted"
	EscalationKindEffectQuarantined     = "effect_quarantined"
	EscalationKindBudgetThreshold       = "budget_threshold"
	EscalationKindSpecDefect            = "spec_defect"
	EscalationKindSpecDefectReported    = "spec_defect_reported"
	EscalationKindSpecDefectRenegotiate = "spec_defect_renegotiate"
	EscalationKindAccordRefused         = "accord_refused"
	EscalationKindAccordHold            = "accord_hold"
	EscalationKindAccordRenegotiate     = "accord_renegotiate"
	EscalationKindCustom                = "custom"
)

// IsCoordinatorOnlyAttentionKind reports whether an AttentionEvent kind represents
// an autonomous coordinator-handled outcome rather than a human-actionable blocker.
func IsCoordinatorOnlyAttentionKind(kind string) bool {
	res, err := AttentionCoordinatorOnly(AttentionCoordinatorOnlyInput{Kind: faritext.Keyword(kind)})
	return err == nil && res.Ruling == "grant" && res.Value
}

// IsEscalatableAttentionKind reports whether a pending AttentionEvent kind represents
// a genuine human-actionable escalation (filtering out routine autonomous and
// coordinator-only events).
func IsEscalatableAttentionKind(kind string) bool {
	res, err := AttentionEscalatable(AttentionEscalatableInput{Kind: faritext.Keyword(kind)})
	return err == nil && res.Ruling == "grant" && res.Value
}

// EscalationEvent describes a genuine human-required blocker surfaced to an escalation bridge.
type EscalationEvent struct {
	Revision   string `json:"revision,omitempty"`
	SwarmID    string `json:"swarm_id"`
	EventID    string `json:"event_id"`
	Kind       string `json:"kind"`
	MemberName string `json:"member_name,omitempty"`
	TaskName   string `json:"task_name,omitempty"`
	GateID     string `json:"gate_id,omitempty"`
	Summary    string `json:"summary"`
	Detail     string `json:"detail,omitempty"`
}

// EscalationNotifier receives genuine blocker events when Zero-HITL supervision needs human action.
type EscalationNotifier interface {
	NotifyEscalation(ev EscalationEvent)
}

// FederationDispatcher bridges transport="comlink" remote members onto E2EE Comlink circuits.
type FederationDispatcher = swarmruntime.FederationDispatcher

// RemotePeerSelectionRequest mirrors comlinkbridge.PeerSelectionRequest without a reverse dependency.
type RemotePeerSelectionRequest struct {
	TargetFamily         string
	TargetBucket         string
	PreferredRole        string
	PreferredHostKind    string
	RequiredHostKind     string
	RequiredCapabilities []string
	RequireGitRef        bool
	MinFreeSlots         int
	MaxStaleness         time.Duration
	ExcludePeers         map[string]bool
	Now                  time.Time
	// NodeSelector / PreferredNodeSelector / Tolerations schedule onto labeled
	// and tainted Comlink nodes (Kubernetes-style selector syntax).
	NodeSelector          string
	PreferredNodeSelector string
	Tolerations           string
}

// RemotePeerSelector is an optional extension of FederationDispatcher exposing SelectBestRemotePeerForTask.
type RemotePeerSelector interface {
	SelectBestRemotePeerForTask(req RemotePeerSelectionRequest) (peer string, ok bool)
}

// ErrPactumConflict indicates two hosts' Pactum policies have no mutually feasible intersection.
var ErrPactumConflict = errors.New("pactum policy conflict")

// RemoteSpeculumExecRequest carries a data-only Speculum execution request
// (speculum/execution-request/v1 JSON) to a verified Comlink peer host.
type RemoteSpeculumExecRequest struct {
	RequestID       string          `json:"request_id,omitempty"`
	SwarmID         string          `json:"swarm_id,omitempty"`
	TaskName        string          `json:"task_name,omitempty"`
	SourceRevision  string          `json:"source_revision,omitempty"`
	RecipeDigest    string          `json:"recipe_digest,omitempty"`
	ExecutionReqRaw json.RawMessage `json:"execution_req_raw"`
	TimeoutMs       int64           `json:"timeout_ms,omitempty"`
}

// RemoteSpeculumExecResult carries the remote peer's Speculum execution result
// (speculum/execution-result/v1 JSON) and signer/operator metadata.
type RemoteSpeculumExecResult struct {
	RequestID        string          `json:"request_id,omitempty"`
	PeerNumber       string          `json:"peer_number,omitempty"`
	OperatorID       string          `json:"operator_id,omitempty"`
	PublicKey        string          `json:"public_key,omitempty"`
	ExecutionRespRaw json.RawMessage `json:"execution_resp_raw,omitempty"`
	Error            string          `json:"error,omitempty"`
}

// RemoteSpeculumExecutor is an optional extension of FederationDispatcher that
// executes data-only Speculum requests over OpSpeculumExecReq / OpSpeculumExecResp.
type RemoteSpeculumExecutor interface {
	ExecuteSpeculumRemote(ctx context.Context, peer string, req RemoteSpeculumExecRequest) (RemoteSpeculumExecResult, error)
}

// RemoteHostPicker is an optional extension of FederationDispatcher exposing PickHostForTaskFamily.
type RemoteHostPicker interface {
	PickHostForTaskFamily(modelFamily string) (peer string, freeSlots int, ok bool)
}

// RemoteHostProfileRequest mirrors comlinkbridge.TaskProfile without introducing a reverse dependency.
type RemoteHostProfileRequest struct {
	SwarmID               string         `json:"swarm_id,omitempty"`
	TaskName              string         `json:"task_name,omitempty"`
	TaskPrefix            string         `json:"task_prefix,omitempty"`
	TaskKind              string         `json:"task_kind,omitempty"` // llm_worker | verifier | build_test | gate_witness
	HeavyCompute          bool           `json:"heavy_compute,omitempty"`
	ExplicitLightOverride bool           `json:"explicit_light_override,omitempty"`
	PlacementPolicy       string         `json:"placement_policy,omitempty"` // local_only | auto_resource | prefer_mesh | mesh_only
	PreferredRole         string         `json:"preferred_role,omitempty"`   // general | worker | verifier_farm | edge
	PreferredHostKind     string         `json:"preferred_host_kind,omitempty"`
	RequiredHostKind      string         `json:"required_host_kind,omitempty"`
	RequiredCapabilities  []string       `json:"required_capabilities,omitempty"`
	ModelFamily           string         `json:"model_family,omitempty"`
	ModelBucket           string         `json:"model_bucket,omitempty"`
	RepoFP                string         `json:"repo_fp,omitempty"`
	StickyPeer            string         `json:"sticky_peer,omitempty"`
	RequireGitRef         bool           `json:"require_git_ref,omitempty"`
	MinFreeSlots          int            `json:"min_free_slots,omitempty"`
	MinAvailRAMBytes      uint64         `json:"min_avail_ram_bytes,omitempty"`
	MaxStaleness          time.Duration  `json:"max_staleness,omitempty"`
	LocalUnderPressure    bool           `json:"local_under_pressure,omitempty"`
	ReserveSlotKey        string         `json:"reserve_slot_key,omitempty"`
	SpreadBatch           bool           `json:"spread_batch,omitempty"`
	AntiAffinity          string         `json:"anti_affinity,omitempty"`
	AvoidPeerCounts       map[string]int `json:"avoid_peer_counts,omitempty"`
	// PeerStandingDeltas carries advisory Fides standing deltas keyed by peer ID
	// (clamped to [-150..+150]; soft ranking only — never blocks mesh_only or hard selectors).
	PeerStandingDeltas map[string]int64 `json:"peer_standing_deltas,omitempty"`
	// Optional Fabrica / exchange compute quote & credit gates (fail-closed when active).
	RequireComputeQuote     bool             `json:"require_compute_quote,omitempty"`
	ComputeProfile          string           `json:"compute_profile,omitempty"`
	ComputeCreditsRemaining int64            `json:"compute_credits_remaining,omitempty"`
	PeerCredits             map[string]int64 `json:"peer_credits,omitempty"`
	// NodeSelector hard-filters hosts by merged node labels; PreferredNodeSelector
	// boosts matching hosts; Tolerations admit tainted hosts.
	NodeSelector          string    `json:"node_selector,omitempty"`
	PreferredNodeSelector string    `json:"preferred_node_selector,omitempty"`
	Tolerations           string    `json:"tolerations,omitempty"`
	Now                   time.Time `json:"now,omitempty"`
}

// RemoteHostProfileSelection captures a unified ScoreHost placement outcome (local vs remote peer).
type RemoteHostProfileSelection struct {
	Local           bool     `json:"local"`
	Peer            string   `json:"peer,omitempty"`
	RankedPeers     []string `json:"ranked_peers,omitempty"`
	Score           int64    `json:"score"`
	Degraded        bool     `json:"degraded,omitempty"`
	Reason          string   `json:"reason"`
	Switched        bool     `json:"switched,omitempty"`
	RetainedSticky  bool     `json:"retained_sticky,omitempty"`
	EligibleCount   int      `json:"eligible_count,omitempty"`
	FailClosedError string   `json:"fail_closed_error,omitempty"`
}

// RemoteHostProfileSelector is an optional extension of FederationDispatcher exposing
// unified Mode A ScoreHost-based local-vs-remote host selection.
type RemoteHostProfileSelector interface {
	SelectHostForProfile(req RemoteHostProfileRequest) RemoteHostProfileSelection
}

// RemoteHostTaskProfileSelector is a companion optional interface for dispatchers whose
// existing SelectHostForProfile takes package-local types (e.g. comlinkbridge.FederationBridge).
type RemoteHostTaskProfileSelector interface {
	SelectHostForTaskProfile(req RemoteHostProfileRequest) RemoteHostProfileSelection
}

// RemoteTaskCancelRequest identifies an in-flight remote task or witness review generation to cancel
// on a Comlink worker host (e.g. when block_fast fast-reject supersedes a comlink:* sibling witness).
type RemoteTaskCancelRequest = swarmruntime.RemoteTaskCancelRequest

// RemoteTaskCanceler is an optional extension of FederationDispatcher that cancels
// in-flight remote tasks or sibling witness reviews over Comlink.
type RemoteTaskCanceler = swarmruntime.RemoteTaskCanceler

// FederationPeerQuery filters and ranks live Comlink federation peers for nex_federation_peers.
type FederationPeerQuery struct {
	TargetFamily           string        `json:"target_family,omitempty"`
	TargetBucket           string        `json:"target_bucket,omitempty"`
	PreferredRole          string        `json:"preferred_role,omitempty"`
	PreferredHostKind      string        `json:"preferred_host_kind,omitempty"`
	RequiredHostKind       string        `json:"required_host_kind,omitempty"`
	RequiredCapabilities   []string      `json:"required_capabilities,omitempty"`
	RequireGitRef          bool          `json:"require_git_ref,omitempty"`
	RequireOnline          bool          `json:"require_online,omitempty"`
	RequireVerifiedProfile bool          `json:"require_verified_profile,omitempty"`
	MinFreeSlots           int           `json:"min_free_slots,omitempty"`
	MaxStaleness           time.Duration `json:"max_staleness,omitempty"`
	IncludeOffline         bool          `json:"include_offline,omitempty"`
	RefreshProfiles        bool          `json:"refresh_profiles,omitempty"`
	Limit                  int           `json:"limit,omitempty"`
	// NodeSelector filters peers by merged node labels; ShowLabels includes the
	// full merged label set (system + operator + self) in FederationPeerInfo.
	NodeSelector string `json:"node_selector,omitempty"`
	Tolerations  string `json:"tolerations,omitempty"`
	ShowLabels   bool   `json:"show_labels,omitempty"`
}

// FederationPeerInfo describes one live Comlink peer combining capacity, profile, and DualLane status.
type FederationPeerInfo struct {
	PeerNumber           string         `json:"peer_number"`
	PeerShortID          string         `json:"peer_short_id"`
	PeerPubID            string         `json:"peer_pub_id,omitempty"`
	State                string         `json:"state"`
	Online               bool           `json:"online"`
	ProtoVersion         int            `json:"proto_version"`
	HelloVerified        bool           `json:"hello_verified"`
	Inbound              bool           `json:"inbound,omitempty"`
	AllowedParent        bool           `json:"allowed_parent,omitempty"`
	WorkspacePeer        bool           `json:"workspace_peer,omitempty"`
	CallID               string         `json:"call_id,omitempty"`
	DualLaneLocal        bool           `json:"dual_lane_local,omitempty"`
	DualLanePeer         bool           `json:"dual_lane_peer,omitempty"`
	DualLaneActive       bool           `json:"dual_lane_active,omitempty"`
	BulkCallID           string         `json:"bulk_call_id,omitempty"`
	DataLaneCount        int            `json:"data_lane_count,omitempty"`
	StreamCount          int            `json:"stream_count"`
	QueuedCount          int            `json:"queued_count,omitempty"`
	Score                int64          `json:"score"`
	Eligible             bool           `json:"eligible"`
	IneligibleReason     string         `json:"ineligible_reason,omitempty"`
	MaxLocalWorkers      int            `json:"max_local_workers,omitempty"`
	ActiveWorkers        int            `json:"active_workers,omitempty"`
	ActiveSwarms         int            `json:"active_swarms,omitempty"`
	FreeSlots            int            `json:"free_slots"`
	RoleHint             string         `json:"role_hint,omitempty"`
	HostKinds            []string       `json:"host_kinds,omitempty"`
	Models               []string       `json:"models,omitempty"`
	FamilyQuotaPct       map[string]int `json:"family_quota_pct,omitempty"`
	BucketQuotaPct       map[string]int `json:"bucket_quota_pct,omitempty"`
	SupportsGitRefRemote bool           `json:"supports_git_ref_remote,omitempty"`
	WakeP95Ms            int64          `json:"wake_p95_ms,omitempty"`
	RTTMs                int64          `json:"rtt_ms,omitempty"`
	CapacityUpdatedAt    time.Time      `json:"capacity_updated_at,omitempty"`
	ProfileName          string         `json:"profile_name,omitempty"`
	ProfileBio           string         `json:"profile_bio,omitempty"`
	ProfileVerified      bool           `json:"profile_verified,omitempty"`
	ProfileSelfDescribed bool           `json:"profile_self_described,omitempty"`
	ProfileUpdatedAt     time.Time      `json:"profile_updated_at,omitempty"`
	ProfileTags          []string       `json:"profile_tags,omitempty"`
	// NodeLabels / NodeTaints are the merged scheduling labels and taints.
	NodeLabels map[string]string `json:"node_labels,omitempty"`
	NodeTaints []string          `json:"node_taints,omitempty"`

	// 16 additive Mode A HostCapacity telemetry fields (mirroring comlinkbridge.HostCapacity).
	HostLabel                 string   `json:"host_label,omitempty"`
	AcceptsSelf               bool     `json:"accepts_self,omitempty"`
	DualLaneReady             bool     `json:"dual_lane_ready,omitempty"`
	CPUCores                  int      `json:"cpu_cores,omitempty"`
	Load1mMilli               int64    `json:"load_1m_milli,omitempty"`
	CPUIdlePct                int      `json:"cpu_idle_pct,omitempty"`
	CPUPressureSomeAvg10Milli int64    `json:"cpu_psi_avg10_milli,omitempty"`
	MemTotalBytes             uint64   `json:"mem_total_bytes,omitempty"`
	MemAvailBytes             uint64   `json:"mem_avail_bytes,omitempty"`
	SwapUsedBytes             uint64   `json:"swap_used_bytes,omitempty"`
	DiskFreeBytes             uint64   `json:"disk_free_bytes,omitempty"`
	InboundActive             int      `json:"inbound_active,omitempty"`
	InboundMax                int      `json:"inbound_max,omitempty"`
	WarmRepoFingerprints      []string `json:"warm_repo_fps,omitempty"`
	GoCacheWarm               bool     `json:"gocache_warm,omitempty"`
	AvailableTools            []string `json:"available_tools,omitempty"`
	SpeculumOperatorID        string   `json:"speculum_operator_id,omitempty"`
	SpeculumPublicKey         string   `json:"speculum_public_key,omitempty"`
}

// FederationStatusSnapshot summarizes the local Comlink bridge capabilities and status.
type FederationStatusSnapshot struct {
	Configured         bool   `json:"configured"`
	SelfNumber         string `json:"self_number,omitempty"`
	HostLabel          string `json:"host_label,omitempty"`
	DualLaneEnabled    bool   `json:"dual_lane_enabled"`
	OutcomesNegotiated bool   `json:"outcomes_negotiated"`
	MaxCalls           int    `json:"max_calls,omitempty"`
}

// FederationLifecycleStatus summarizes the Comlink federation bridge lifecycle state.
type FederationLifecycleStatus struct {
	Configured  bool   `json:"configured"`
	State       string `json:"state,omitempty"`
	Attempt     int    `json:"attempt,omitempty"`
	LastError   string `json:"last_error,omitempty"`
	NextRetryAt string `json:"next_retry_at,omitempty"`
}

// FederationPeersSnapshot is the structured result returned by Manager.ListFederationPeers.
type FederationPeersSnapshot struct {
	Configured         bool                 `json:"configured"`
	SelfNumber         string               `json:"self_number,omitempty"`
	HostLabel          string               `json:"host_label,omitempty"`
	DualLaneEnabled    bool                 `json:"dual_lane_enabled"`
	OutcomesNegotiated bool                 `json:"outcomes_negotiated"`
	MaxCalls           int                  `json:"max_calls,omitempty"`
	LocalActiveWorkers int                  `json:"local_active_workers"`
	LocalMaxWorkers    int                  `json:"local_max_workers,omitempty"`
	LocalFreeSlots     int                  `json:"local_free_slots"`
	Count              int                  `json:"count"`
	EligibleCount      int                  `json:"eligible_count"`
	Peers              []FederationPeerInfo `json:"peers"`
	BridgeState        string               `json:"bridge_state,omitempty"`
	ReconnectAttempt   int                  `json:"reconnect_attempt,omitempty"`
	LastError          string               `json:"last_error,omitempty"`
	NextRetryAt        string               `json:"next_retry_at,omitempty"`
}

// FederationPeerDirectory serves ranked live peers for nex_federation_peers.
type FederationPeerDirectory interface {
	ListFederationPeersForSwarm(ctx context.Context, req FederationPeerQuery) ([]FederationPeerInfo, error)
}

// FederationBridgeStatus exposes daemon-wide Comlink bridge metadata.
type FederationBridgeStatus interface {
	FederationStatus() FederationStatusSnapshot
}

// FederationRawHookDispatcher is the v2 extension carrying json.RawMessage envelopes across Wave boundaries.
type FederationRawHookDispatcher interface {
	DispatchChildSwarmRaw(ctx context.Context, peer string, swarmID, parentTaskName, childSwarmID string, grantRaw, blackboardSeedRaw json.RawMessage) error
	PruneChildSwarmRaw(ctx context.Context, peer string, swarmID, childSwarmID, reason string) error
	ReturnChildRollupRaw(ctx context.Context, peer string, swarmID, parentTaskName, childSwarmID string, rollupRaw json.RawMessage, proofArchive []byte) error
	PromoteBlackboardRaw(ctx context.Context, peer string, swarmID string, entryRaw json.RawMessage) error
	RequestAccordVoteRaw(ctx context.Context, peer string, swarmID, memberName, gateID string, payload json.RawMessage) error
}

// WorkspaceMeshDispatcher bridges Peer Workspace Bus gossip and signed events onto Comlink v2 circuits.
type WorkspaceMeshDispatcher interface {
	BroadcastWorkspaceAnnounce(ctx context.Context, announce RemoteWorkspaceAnnounce) error
	BroadcastWorkspaceLeaseDelta(ctx context.Context, delta RemoteWorkspaceLeaseDelta) error
	SendWorkspaceMessage(ctx context.Context, peerPrefix string, ev WorkspaceEvent) error
	BroadcastWorkspaceBlackboard(ctx context.Context, ev WorkspaceEvent) error
}

// SetEscalationNotifier attaches an optional mobile escalation bridge.
func (m *Manager) SetEscalationNotifier(n EscalationNotifier) {
	m.mu.Lock()
	m.escalationNotifier = n
	m.mu.Unlock()
}

type fariRecordingBridge interface {
	SetFariRecorder(*farirecord.Recorder)
}

// SetFariRecorder installs a manager-owned recorder. Only swarms explicitly
// started on that recorder can capture signed coordination deliveries.
func (m *Manager) SetFariRecorder(r *farirecord.Recorder) {
	m.fariRecorderMu.Lock()
	defer m.fariRecorderMu.Unlock()
	if m.closing.Load() && r != nil {
		r.Close()
		return
	}
	old := m.fariRecorder.Swap(r)
	if bridge, ok := m.getFederationDispatcher().(fariRecordingBridge); ok {
		bridge.SetFariRecorder(r)
	}
	if old != nil && old != r {
		old.Close()
	}
}

func (m *Manager) stopFariRecording(swarmID string) {
	if r := m.fariRecorder.Load(); r != nil {
		r.StopWithReason(swarmID, "swarm ended")
	}
}

// SetFederationDispatcher attaches an optional remote Comlink federation bridge.
func (m *Manager) SetFederationDispatcher(d FederationDispatcher) {
	m.fariRecorderMu.Lock()
	m.mu.Lock()
	old := m.federationDispatcher
	m.federationDispatcher = d
	m.mu.Unlock()
	if previous, ok := old.(fariRecordingBridge); ok {
		previous.SetFariRecorder(nil)
	}
	if bridge, ok := d.(fariRecordingBridge); ok {
		bridge.SetFariRecorder(m.fariRecorder.Load())
	}
	m.fariRecorderMu.Unlock()
	if m != nil {
		if m.RemoteControlBridge() == nil {
			if rb, ok := d.(RemoteControlBridge); ok {
				m.SetRemoteControlBridge(rb)
			}
		}
		m.ensureExternalWakeHook()
	}
}

// SetFederationLifecycleStatusProvider attaches an optional lifecycle status provider
// for the Comlink federation bridge (guarded by the same lock as SetFederationDispatcher).
func (m *Manager) SetFederationLifecycleStatusProvider(fn func() FederationLifecycleStatus) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.federationLifecycleStatus = fn
	m.mu.Unlock()
}

// HasProfileHostSelector reports whether the attached federation dispatcher
// supports profile-based host selection (SpreadBatch and virtual slot
// reservations), allowing callers to keep comlink_peer="auto" instead of
// pinning every member of a batch to one peer ahead of enrollment.
func (m *Manager) HasProfileHostSelector() bool {
	disp := m.getFederationDispatcher()
	if disp == nil {
		return false
	}
	if _, ok := disp.(RemoteHostProfileSelector); ok {
		return true
	}
	_, ok := disp.(RemoteHostTaskProfileSelector)
	return ok
}

// SetWorkspaceMeshDispatcher attaches an optional Comlink v2 Peer Workspace Bus mesh dispatcher.
func (m *Manager) SetWorkspaceMeshDispatcher(d WorkspaceMeshDispatcher) {
	if m == nil {
		return
	}
	if d == nil {
		m.wsMeshDispatcher.Store(nil)
		return
	}
	m.wsMeshDispatcher.Store(&d)
}

func (m *Manager) getWorkspaceMeshDispatcher() WorkspaceMeshDispatcher {
	if m == nil {
		return nil
	}
	if p := m.wsMeshDispatcher.Load(); p != nil {
		return *p
	}
	return nil
}

const workspaceLeaseBroadcastDebounce = 150 * time.Millisecond

// scheduleWorkspaceLeaseBroadcast coalesces rapid local lease transitions (~150ms per (wsKey, sessionID)).
func (m *Manager) scheduleWorkspaceLeaseBroadcast(wsKey, sessionID string) {
	if m == nil || m.closing.Load() || m.getWorkspaceMeshDispatcher() == nil {
		return
	}
	wsKey = normalizeSingleWorkspaceURI(wsKey)
	sessionID = strings.TrimSpace(sessionID)
	if wsKey == "" || sessionID == "" {
		return
	}
	key := wsKey + "|" + sessionID
	m.wsDebounceMu.Lock()
	defer m.wsDebounceMu.Unlock()
	if m.closing.Load() {
		return
	}
	if m.wsDebounceTimers == nil {
		m.wsDebounceTimers = make(map[string]*time.Timer)
	}
	if t, ok := m.wsDebounceTimers[key]; ok {
		t.Reset(workspaceLeaseBroadcastDebounce)
		return
	}
	m.wsDebounceTimers[key] = time.AfterFunc(workspaceLeaseBroadcastDebounce, func() {
		m.wsDebounceMu.Lock()
		delete(m.wsDebounceTimers, key)
		if m.closing.Load() {
			m.wsDebounceMu.Unlock()
			return
		}
		m.asyncWG.Add(1)
		m.wsDebounceMu.Unlock()
		defer m.asyncWG.Done()

		disp := m.getWorkspaceMeshDispatcher()
		if disp == nil {
			return
		}
		delta, ok := m.buildLocalWorkspaceLeaseDelta(wsKey, sessionID)
		if !ok {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = disp.BroadcastWorkspaceLeaseDelta(ctx, delta)
	})
}

func (m *Manager) stopWorkspaceDebounceTimers() {
	if m == nil {
		return
	}
	m.wsDebounceMu.Lock()
	for k, t := range m.wsDebounceTimers {
		t.Stop()
		delete(m.wsDebounceTimers, k)
	}
	m.wsDebounceMu.Unlock()
}

func (m *Manager) notifyEscalation(ev EscalationEvent) {
	if m == nil {
		return
	}
	m.mu.RLock()
	n := m.escalationNotifier
	m.mu.RUnlock()
	if n != nil {
		// Several producers notify while holding the swarm lock. Re-read
		// after unlock so a superseded event can never be sent as current.
		go func() {
			ls, err := m.getLive(ev.SwarmID)
			if err != nil {
				return
			}
			ls.mu.RLock()
			current, ok := ls.aggregate.PendingAttention(ev.EventID)
			ls.mu.RUnlock()
			if !ok || current.DecisionState != "" || (ev.Revision != "" && ev.Revision != current.Revision) || !IsEscalatableAttentionKind(current.Kind) {
				return
			}
			ev.Revision, ev.Kind, ev.Summary, ev.Detail = current.Revision, current.Kind, current.Summary, current.Detail
			ev.MemberName, ev.TaskName, ev.GateID = current.MemberName, current.TaskName, current.GateID
			n.NotifyEscalation(ev)
		}()
	}
}

func (m *Manager) getFederationDispatcher() FederationDispatcher {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	d := m.federationDispatcher
	m.mu.RUnlock()
	return d
}

func (m *Manager) getFederationRawDispatcher() FederationRawHookDispatcher {
	d := m.getFederationDispatcher()
	if d == nil {
		return nil
	}
	rd, _ := d.(FederationRawHookDispatcher)
	return rd
}

// selectAutoRemotePeer resolves the healthiest verified v2 remote Comlink peer fail-closed.
func (m *Manager) selectAutoRemotePeer(role, modelFamily, bucketID string, requireGitRef bool) (string, bool) {
	if m == nil {
		return "", false
	}
	disp := m.getFederationDispatcher()
	if disp == nil {
		return "", false
	}
	prefRole := "worker"
	if strings.EqualFold(strings.TrimSpace(role), RoleVerifier) {
		prefRole = "verifier_farm"
	}
	if sel, ok := disp.(RemotePeerSelector); ok {
		peer, found := sel.SelectBestRemotePeerForTask(RemotePeerSelectionRequest{
			TargetFamily:  modelFamily,
			TargetBucket:  bucketID,
			PreferredRole: prefRole,
			RequireGitRef: requireGitRef,
			MinFreeSlots:  1,
		})
		if found && strings.TrimSpace(peer) != "" {
			return strings.TrimSpace(peer), true
		}
		return "", false
	}
	if picker, ok := disp.(RemoteHostPicker); ok {
		if peer, _, found := picker.PickHostForTaskFamily(modelFamily); found && strings.TrimSpace(peer) != "" {
			return strings.TrimSpace(peer), true
		}
	}
	return "", false
}

func (m *Manager) remoteFreeSlotsForSchedule(disp FederationDispatcher) int {
	if disp == nil {
		return 0
	}
	dir, ok := disp.(FederationPeerDirectory)
	if !ok || isNilPeerDirectory(dir) {
		return 0
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	peers, err := dir.ListFederationPeersForSwarm(ctx, FederationPeerQuery{})
	if err != nil {
		return 0
	}
	sum := 0
	for _, p := range peers {
		if (p.Online || strings.EqualFold(strings.TrimSpace(p.State), "online")) && p.FreeSlots > 0 {
			sum += p.FreeSlots
		}
	}
	return sum
}

func mergeAvoidPeerCounts(existing, extra map[string]int) map[string]int {
	if len(extra) == 0 {
		return existing
	}
	merged := make(map[string]int, len(existing)+len(extra))
	for k, v := range existing {
		if v > 0 {
			merged[k] = v
		}
	}
	for k, v := range extra {
		if v > 0 {
			merged[k] += v
		}
	}
	if len(merged) == 0 {
		return nil
	}
	return merged
}

// selectHostForTaskProfile evaluates unified Mode A host placement (local vs remote peer)
// via RemoteHostProfileSelector / RemoteHostTaskProfileSelector, normalizing placement policy
// and HeavyCompute defaults from SwarmSnapshot/TaskRecord and suppressing legacy PickHostForTask
// fallbacks whenever a profile selector is present.
func (m *Manager) selectHostForTaskProfile(req RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
	if m == nil {
		return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "swarm_manager_nil"}, errors.New("swarm manager unavailable")
	}
	return m.selectHostForTaskProfileWithDispatcher(m.getFederationDispatcher(), req)
}

func (m *Manager) selectHostForTaskProfileWithDispatcher(disp FederationDispatcher, req RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
	if m == nil {
		return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "swarm_manager_nil"}, errors.New("swarm manager unavailable")
	}

	rawPolicy := strings.TrimSpace(req.PlacementPolicy)
	taskName := strings.TrimSpace(req.TaskName)
	taskPrefix := strings.TrimSpace(req.TaskPrefix)
	var taskSnap *TaskRecord
	if req.SwarmID != "" && (rawPolicy == "" || taskName != "" || taskPrefix != "") {
		if ls, err := m.getLiveShallow(req.SwarmID); err == nil && ls != nil {
			ls.mu.RLock()
			if rawPolicy == "" && ls.aggregate.Hydrated() {
				rawPolicy = strings.TrimSpace(ls.aggregate.PlacementPolicy())
			}
			if taskName != "" && ls.aggregate.Hydrated() {
				if t := lookupComlinkTaskLocked(ls, taskName); t != nil {
					taskSnap = snapshotTaskForSchedule(t)
				}
			}
			if taskSnap == nil && taskPrefix != "" && ls.aggregate.Hydrated() {
				taskSnap, _ = resolveTaskPrefixScheduleSnapLocked(ls, taskPrefix)
			}
			ls.mu.RUnlock()
		}
	}
	if rawPolicy == "" {
		rawPolicy = strings.TrimSpace(os.Getenv(EnvMeshPlacementPolicy))
	}
	policy := NormalizePlacementPolicy(rawPolicy)
	req.PlacementPolicy = policy
	if req.MinFreeSlots <= 0 {
		req.MinFreeSlots = 1
	}

	if disp == nil {
		if policy == PlacementPolicyMeshOnly {
			errMsg := "mesh_only placement failed: Comlink federation dispatcher unavailable"
			return RemoteHostProfileSelection{Reason: "mesh_only_no_federation_dispatcher", FailClosedError: errMsg}, errors.New(errMsg)
		}
		if strings.TrimSpace(req.NodeSelector) != "" {
			errMsg := "node_selector placement failed: Comlink federation dispatcher unavailable"
			return RemoteHostProfileSelection{Reason: "node_selector_no_federation_dispatcher", FailClosedError: errMsg}, errors.New(errMsg)
		}
		return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "no_federation_dispatcher"}, nil
	}

	taskKindLow := strings.ToLower(strings.TrimSpace(req.TaskKind))
	isVerifierOrGate := taskKindLow == TaskKindVerifier || taskKindLow == TaskKindGateWitness
	if !isVerifierOrGate {
		schedIn := TaskScheduleInput{
			PlacementPolicy: policy,
			LocalBusyRatio:  m.localBusyRatio(),
		}
		if req.ExplicitLightOverride {
			v := false
			schedIn.ExplicitHeavyCompute = &v
		} else if taskSnap != nil {
			schedIn.ReadOnly = taskSnap.ReadOnly
			schedIn.OwnedPaths = taskSnap.OwnedPaths
			schedIn.Name = taskSnap.Name
			schedIn.Purpose = taskSnap.Purpose
			schedIn.CapabilityTags = taskSnap.CapabilityTags
			if taskSnap.HeavyComputeExplicit {
				v := taskSnap.HeavyCompute || req.HeavyCompute
				schedIn.ExplicitHeavyCompute = &v
			} else if req.HeavyCompute || taskSnap.HeavyCompute {
				v := true
				schedIn.ExplicitHeavyCompute = &v
			} else if !taskSnap.ReadOnly && InferHeavyCompute(taskSnap.Name, taskSnap.Purpose, taskSnap.CapabilityTags) {
				v := false
				schedIn.ExplicitHeavyCompute = &v
			}
		} else if req.HeavyCompute || taskKindLow == TaskKindBuildTest {
			v := true
			schedIn.ExplicitHeavyCompute = &v
		} else if taskName != "" {
			schedIn.Name = taskName
		} else if taskPrefix != "" {
			schedIn.Name = taskPrefix
		}

		sched := EvaluateTaskSchedule(schedIn)
		if sched.HeavyCompute && policy == PlacementPolicyAutoResource &&
			(clampLocalBusyPct(schedIn.LocalBusyRatio) >= 50 || sched.OwnedPathsCount >= 3) {
			if freeSlots := m.remoteFreeSlotsForSchedule(disp); freeSlots > 0 {
				schedIn.RemoteFreeSlots = freeSlots
				sched = EvaluateTaskSchedule(schedIn)
			}
		}
		if sched.HeavyCompute {
			req.HeavyCompute = true
			if taskKindLow == "" || taskKindLow == TaskKindLLMWorker {
				req.TaskKind = TaskKindBuildTest
			}
			req.SpreadBatch = sched.SpreadBatch
			req.AntiAffinity = sched.AntiAffinity
			if sched.PreferMesh && req.PlacementPolicy == PlacementPolicyAutoResource {
				req.PlacementPolicy = PlacementPolicyPreferMesh
				policy = PlacementPolicyPreferMesh
			}
			req.AvoidPeerCounts = mergeAvoidPeerCounts(req.AvoidPeerCounts, m.snapshotActiveHeavyPeerCounts())
		}
	}

	finishSelector := func(res RemoteHostProfileSelection) (RemoteHostProfileSelection, error) {
		if res.FailClosedError != "" {
			return res, errors.New(res.FailClosedError)
		}
		if !res.Local && strings.TrimSpace(res.Peer) == "" {
			if policy == PlacementPolicyMeshOnly {
				res.FailClosedError = "mesh_only placement failed: profile selector returned empty peer"
				return res, errors.New(res.FailClosedError)
			}
			return RemoteHostProfileSelection{
				Local:  true,
				Peer:   "local",
				Score:  res.Score,
				Reason: nonEmpty(strings.TrimSpace(res.Reason), "selector_empty_peer_fallback_local"),
			}, nil
		}
		if res.Local && strings.TrimSpace(res.Peer) == "" {
			res.Peer = "local"
		}
		return res, nil
	}

	if len(req.PeerStandingDeltas) == 0 {
		req.PeerStandingDeltas = m.standingPlacementDeltasForSwarm(req.SwarmID)
	}

	if sel, ok := disp.(RemoteHostProfileSelector); ok {
		return finishSelector(m.applyMemroutingHostPartnerSelection(req, sel.SelectHostForProfile(req)))
	}
	if sel, ok := disp.(RemoteHostTaskProfileSelector); ok {
		return finishSelector(m.applyMemroutingHostPartnerSelection(req, sel.SelectHostForTaskProfile(req)))
	}

	// Legacy fallbacks apply only when the dispatcher implements neither profile selector.
	if policy == PlacementPolicyLocalOnly {
		return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "local_only_policy"}, nil
	}
	if sel, ok := disp.(RemotePeerSelector); ok {
		peer, found := sel.SelectBestRemotePeerForTask(RemotePeerSelectionRequest{
			TargetFamily:          req.ModelFamily,
			TargetBucket:          req.ModelBucket,
			PreferredRole:         req.PreferredRole,
			PreferredHostKind:     req.PreferredHostKind,
			RequiredHostKind:      req.RequiredHostKind,
			RequiredCapabilities:  req.RequiredCapabilities,
			RequireGitRef:         req.RequireGitRef,
			MinFreeSlots:          req.MinFreeSlots,
			MaxStaleness:          req.MaxStaleness,
			Now:                   req.Now,
			NodeSelector:          req.NodeSelector,
			PreferredNodeSelector: req.PreferredNodeSelector,
			Tolerations:           req.Tolerations,
		})
		if found && strings.TrimSpace(peer) != "" {
			p := strings.TrimSpace(peer)
			return RemoteHostProfileSelection{Local: false, Peer: p, RankedPeers: []string{p}, Reason: "legacy_remote_peer_selector"}, nil
		}
		if policy == PlacementPolicyMeshOnly {
			errMsg := "mesh_only placement failed: no eligible Comlink v2 peer available"
			return RemoteHostProfileSelection{Reason: "mesh_only_no_eligible_peer", FailClosedError: errMsg}, errors.New(errMsg)
		}
		return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "fallback_local_no_eligible_peer"}, nil
	}
	if picker, ok := disp.(RemoteHostPicker); ok {
		if peer, freeSlots, found := picker.PickHostForTaskFamily(req.ModelFamily); found && strings.TrimSpace(peer) != "" {
			p := strings.TrimSpace(peer)
			return RemoteHostProfileSelection{Local: false, Peer: p, RankedPeers: []string{p}, Score: int64(freeSlots), Reason: "legacy_host_picker"}, nil
		}
	}
	if policy == PlacementPolicyMeshOnly {
		errMsg := "mesh_only placement failed: no eligible Comlink v2 peer available"
		return RemoteHostProfileSelection{Reason: "mesh_only_no_eligible_peer", FailClosedError: errMsg}, errors.New(errMsg)
	}
	return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "fallback_local_no_remote_peer"}, nil
}

// cancelRemoteTask forwards a task/review cancellation to an optional RemoteTaskCanceler dispatcher.
func (m *Manager) cancelRemoteTask(ctx context.Context, req RemoteTaskCancelRequest) error {
	if m == nil {
		return errors.New("swarm manager unavailable")
	}
	disp := m.getFederationDispatcher()
	if disp == nil {
		return nil
	}
	canceler, ok := disp.(RemoteTaskCanceler)
	if !ok {
		return nil
	}
	if strings.TrimSpace(req.Peer) == "" && strings.TrimSpace(req.SwarmID) != "" && strings.TrimSpace(req.MemberName) != "" {
		if ls, err := m.getLiveShallow(req.SwarmID); err == nil && ls != nil {
			ls.mu.RLock()
			if ls.aggregate.Hydrated() {
				if wm := ls.aggregate.Member(req.MemberName); wm != nil && wm.State != MemberStateKilled {
					req.Peer = strings.TrimSpace(wm.ComlinkPeer)
				}
			}
			ls.mu.RUnlock()
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return canceler.CancelRemoteTask(ctx, req)
}

// cancelRemoteMemberRuns tells a Comlink member's host to stop every in-flight task and
// review run for that member. Call it before CloseRemoteMember: closing only detaches
// the local stream, so without an explicit task_cancel the peer keeps running the
// member's LLM turns to completion and its late work_report / witness_review frames
// are then rejected as unauthorized. An empty TaskName with Generation 0 matches all
// of the member's runs on the receiving side. Best effort: an offline peer or a
// dispatcher without cancel support is a no-op.
func (m *Manager) cancelRemoteMemberRuns(ctx context.Context, swarmID string, mem *MemberRecord, reason string) {
	if m == nil || mem == nil || mem.Transport != TransportComlink {
		return
	}
	swarmID = strings.TrimSpace(swarmID)
	name := strings.TrimSpace(mem.Name)
	if swarmID == "" || name == "" {
		return
	}
	_ = m.cancelRemoteTask(ctx, RemoteTaskCancelRequest{
		SwarmID:    swarmID,
		Peer:       strings.TrimSpace(mem.ComlinkPeer),
		MemberName: name,
		Reason:     reason,
	})
}

func normalizeComlinkV1Error(err error) error {
	if err == nil {
		return nil
	}
	lower := strings.ToLower(err.Error())
	if errors.Is(err, ErrRemoteParentUnsupported) || strings.Contains(lower, "protocol v1") || strings.Contains(lower, "v1 peer") {
		return fmt.Errorf("%w: %v", ErrRemoteParentUnsupported, err)
	}
	return err
}

// isNonRetryableRemoteDispatchErr reports whether a remote DispatchRemoteTask error is
// permanently non-transient (e.g. dirty worktree, invalid git spec, oversized bundle/frame,
// or peer policy/pin rejection) so the caller fails fast instead of hammering 3x retries.
func isNonRetryableRemoteDispatchErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrRemoteParentUnsupported) || errors.Is(err, ErrPactumConflict) || errors.Is(err, pactum.ErrStaleAmendment) {
		return true
	}
	var perm interface{ Permanent() bool }
	if errors.As(err, &perm) && perm.Permanent() {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, needle := range []string{
		"git worktree has uncommitted or untracked changes",
		"invalid git sync specification",
		"git bundle exceeds",
		"transfer exceeds",
		"exceeds maxeventtextbytes",
		"frame exceeds",
		"git_ref requires",
		"no common git base",
		"key pin",
		"not allowlisted",
		"not in allowed",
		"pactum policy conflict",
		"pactum conflict",
		"stale amendment",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

func dispatchComlinkRaw[Req, Resp any](
	m *Manager,
	ctx context.Context,
	label string,
	req *Req,
	normalizeV1 bool,
	fn func(context.Context, FederationRawHookDispatcher, json.RawMessage) (Resp, error),
) (Resp, error) {
	var zero Resp
	if m == nil {
		return zero, errors.New("swarm manager unavailable")
	}
	rd := m.getFederationRawDispatcher()
	if rd == nil {
		return zero, ErrRemoteParentUnsupported
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var raw json.RawMessage
	if req != nil {
		b, err := json.Marshal(*req)
		if err != nil {
			return zero, fmt.Errorf("marshal %s: %w", label, err)
		}
		raw = b
	}
	resp, err := fn(ctx, rd, raw)
	if normalizeV1 {
		err = normalizeComlinkV1Error(err)
	}
	return resp, err
}

// PromoteBlackboardToRemoteParent sends a child blackboard entry to a remote v2 Comlink parent.
func (m *Manager) PromoteBlackboardToRemoteParent(ctx context.Context, peer, parentSwarmID string, entry BlackboardEntry) error {
	if m != nil && strings.TrimSpace(peer) == "" {
		return ErrRemoteParentUnsupported
	}
	_, err := dispatchComlinkRaw[BlackboardEntry, struct{}](m, ctx, "blackboard entry", &entry, true, func(c context.Context, rd FederationRawHookDispatcher, raw json.RawMessage) (struct{}, error) {
		return struct{}{}, rd.PromoteBlackboardRaw(c, peer, parentSwarmID, raw)
	})
	return err
}

func lookupComlinkTaskLocked(ls *liveSwarm, name string) *TaskRecord {
	if t := ls.aggregate.Task(sanitizeName(name)); t != nil {
		return t
	}
	return ls.aggregate.Task(strings.TrimSpace(name))
}

// ValidateRemoteGuidedReview checks outbound creation requests. Peers do not
// yet negotiate guided review, and older peers can ignore an unknown field.
func ValidateRemoteGuidedReview(requested bool) error {
	if requested || guidedReviewEnabled() {
		return errors.New("guided_review requires a local swarm because remote hosts (host_peer) and delegated child swarms cannot confirm enforcement")
	}
	return nil
}

// ValidateRemoteChildReview also covers dispatches with no parent task name,
// which do not go through RegisterRemoteDelegatedChild.
func (m *Manager) ValidateRemoteChildReview(parentSwarmID string) error {
	if m.ChildCreationRetired() {
		return ErrChildCreationRetired
	}
	parent, err := m.getLiveRaw(parentSwarmID)
	if err != nil {
		return err
	}
	if err := m.rlockHydrated(parent); err != nil {
		return err
	}
	defer parent.mu.RUnlock()
	return ValidateRemoteGuidedReview(parent.aggregate.GuidedReview())
}

func (m *Manager) setComlinkDelegatedChild(parentSwarmID, parentTaskName, childID string, attach bool) error {
	ls, err := m.getLive(parentSwarmID)
	if err != nil {
		return err
	}
	if err := m.lockHydrated(ls); err != nil {
		return err
	}
	defer ls.mu.Unlock()
	if attach {
		if err := ValidateRemoteGuidedReview(ls.aggregate.GuidedReview()); err != nil {
			return err
		}
	}
	t := lookupComlinkTaskLocked(ls, parentTaskName)
	if t == nil {
		return fmt.Errorf("parent task %q not found in %s", parentTaskName, parentSwarmID)
	}
	// Child membership is part of the report/resolve input. Reject a concurrent
	// off-lock commitment before changing the child binding or persisting.
	token, owned, err := ls.acquireTaskOpLocked(t.Name, 0)
	if err != nil {
		return err
	}
	defer ls.releaseTaskOpLocked(t.Name, token, owned)

	changed, err := ls.aggregate.SetDelegatedChild(t.Name, lifecycle.VersionOf(t), token, childID, attach, time.Now().UTC())
	if err != nil || !changed {
		return err
	}
	ls.dirtySet.MarkTask(t.Name)
	return ls.flushDirtyLocked()
}

// RegisterRemoteDelegatedChild binds an active remote Comlink child swarm ID onto parentTaskName.
func (m *Manager) RegisterRemoteDelegatedChild(parentSwarmID, parentTaskName, childSwarmID string) error {
	if m.ChildCreationRetired() {
		return ErrChildCreationRetired
	}
	if m == nil {
		return errors.New("swarm manager unavailable")
	}
	childSwarmID = strings.TrimSpace(childSwarmID)
	if childSwarmID == "" {
		return errors.New("child_swarm_id is required")
	}
	return m.setComlinkDelegatedChild(parentSwarmID, parentTaskName, childSwarmID, true)
}

func (m *Manager) unregisterRemoteDelegatedChild(parentSwarmID, parentTaskName, childSwarmID string) {
	if m == nil || childSwarmID == "" || parentTaskName == "" {
		return
	}
	_ = m.setComlinkDelegatedChild(parentSwarmID, parentTaskName, childSwarmID, false)
}

// DispatchRemoteChildSwarm dispatches a signed DelegationGrant and parent blackboard seed to a v2 peer.
func (m *Manager) DispatchRemoteChildSwarm(ctx context.Context, peer, parentSwarmID, parentTaskName, childSwarmID string, grant DelegationGrant, seed []BlackboardEntry) error {
	if err := m.ValidateRemoteChildReview(parentSwarmID); err != nil {
		return err
	}
	env, err := m.prepareRemoteChildDelegation(peer, parentSwarmID, parentTaskName, grant)
	if err != nil {
		return err
	}
	_, err = dispatchComlinkRaw[remoteChildGrantEnvelope, struct{}](m, ctx, "delegation grant", &env, true, func(c context.Context, rd FederationRawHookDispatcher, grantRaw json.RawMessage) (struct{}, error) {
		var seedRaw json.RawMessage
		if len(seed) > 0 {
			b, err := json.Marshal(seed)
			if err != nil {
				return struct{}{}, fmt.Errorf("marshal blackboard seed: %w", err)
			}
			seedRaw = b
		}
		if parentTaskName != "" {
			if err := m.RegisterRemoteDelegatedChild(parentSwarmID, parentTaskName, childSwarmID); err != nil {
				return struct{}{}, err
			}
		}
		if err := rd.DispatchChildSwarmRaw(c, peer, parentSwarmID, parentTaskName, childSwarmID, grantRaw, seedRaw); err != nil {
			if errors.Is(normalizeComlinkV1Error(err), ErrRemoteParentUnsupported) {
				m.unregisterRemoteDelegatedChild(parentSwarmID, parentTaskName, childSwarmID)
			}
			return struct{}{}, err
		}
		return struct{}{}, nil
	})
	return err
}

// PruneRemoteChildSwarm instructs a remote v2 Comlink peer daemon to prune childSwarmID.
func (m *Manager) PruneRemoteChildSwarm(ctx context.Context, peer, parentSwarmID, childSwarmID, reason string) error {
	_, err := dispatchComlinkRaw[struct{}, struct{}](m, ctx, "", nil, true, func(c context.Context, rd FederationRawHookDispatcher, _ json.RawMessage) (struct{}, error) {
		return struct{}{}, rd.PruneChildSwarmRaw(c, peer, parentSwarmID, childSwarmID, reason)
	})
	return err
}

// ReturnRemoteChildRollup exports a terminal child swarm's rollup + proof archive to the v2 parent peer.
func (m *Manager) ReturnRemoteChildRollup(ctx context.Context, peer, parentSwarmID, parentTaskName, childSwarmID string) error {
	_, err := dispatchComlinkRaw[struct{}, struct{}](m, ctx, "", nil, true, func(c context.Context, rd FederationRawHookDispatcher, _ json.RawMessage) (struct{}, error) {
		rollupJSON, archiveGzip, _, err := m.ExportRemoteChildProofBundle(childSwarmID)
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, rd.ReturnChildRollupRaw(c, peer, parentSwarmID, parentTaskName, childSwarmID, rollupJSON, archiveGzip)
	})
	return err
}

// RequestRemoteAccordVote forwards an accord vote request to a remote Comlink member.
func (m *Manager) RequestRemoteAccordVote(ctx context.Context, peer, swarmID, memberName, gateID string, payload any) error {
	var pPtr *any
	if payload != nil {
		pPtr = &payload
	}
	_, err := dispatchComlinkRaw[any, struct{}](m, ctx, "accord vote payload", pPtr, false, func(c context.Context, rd FederationRawHookDispatcher, raw json.RawMessage) (struct{}, error) {
		return struct{}{}, rd.RequestAccordVoteRaw(c, peer, swarmID, memberName, gateID, raw)
	})
	return err
}

// SnapshotBlackboardForRemoteChild exports parent contract and hazard entries for seeding remote children.
func (m *Manager) SnapshotBlackboardForRemoteChild(parentSwarmID string) ([]BlackboardEntry, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	return m.SnapshotBlackboardForChild(parentSwarmID, BlackboardKindContract, BlackboardKindHazard)
}

// ListFederationPeers returns the ranked Comlink peer directory snapshot (cleanly empty if unconfigured).
func (m *Manager) ListFederationPeers(ctx context.Context, req FederationPeerQuery) (FederationPeersSnapshot, error) {
	if m == nil {
		return FederationPeersSnapshot{Peers: []FederationPeerInfo{}}, errors.New("swarm manager unavailable")
	}
	localMax := m.maxLocalActiveLimit()
	if localMax <= 0 {
		localMax = MaxLocalActiveFromEnv()
	}
	localActive := 0
	if m.localActive != nil {
		localActive = m.localActive.Count()
	}
	localFree := localMax - localActive
	if localFree < 0 {
		localFree = 0
	}
	m.mu.RLock()
	disp := m.federationDispatcher
	lifecycleFn := m.federationLifecycleStatus
	m.mu.RUnlock()
	if disp == nil {
		snap := FederationPeersSnapshot{
			Configured:         false,
			LocalActiveWorkers: localActive,
			LocalMaxWorkers:    localMax,
			LocalFreeSlots:     localFree,
			Peers:              []FederationPeerInfo{},
		}
		if lifecycleFn != nil {
			if st := lifecycleFn(); st.Configured {
				snap.Configured = true
				snap.BridgeState = st.State
				snap.ReconnectAttempt = st.Attempt
				snap.LastError = st.LastError
				snap.NextRetryAt = st.NextRetryAt
			}
		}
		return snap, nil
	}
	applyLifecycleOverlay := func(dst *FederationPeersSnapshot) {
		if lifecycleFn == nil {
			return
		}
		st := lifecycleFn()
		if st.State == "reconnecting" || st.State == "unavailable" {
			dst.BridgeState = st.State
			dst.ReconnectAttempt = st.Attempt
			dst.LastError = st.LastError
			dst.NextRetryAt = st.NextRetryAt
		}
	}
	snap := FederationPeersSnapshot{
		Configured:         true,
		LocalActiveWorkers: localActive,
		LocalMaxWorkers:    localMax,
		LocalFreeSlots:     localFree,
		Peers:              []FederationPeerInfo{},
	}
	if st, ok := disp.(FederationBridgeStatus); ok {
		info := st.FederationStatus()
		snap.Configured, snap.SelfNumber, snap.HostLabel = info.Configured, info.SelfNumber, info.HostLabel
		snap.DualLaneEnabled, snap.OutcomesNegotiated, snap.MaxCalls = info.DualLaneEnabled, info.OutcomesNegotiated, info.MaxCalls
	}
	dir, ok := disp.(FederationPeerDirectory)
	if !ok {
		applyLifecycleOverlay(&snap)
		return snap, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	peers, err := dir.ListFederationPeersForSwarm(ctx, req)
	if err != nil {
		applyLifecycleOverlay(&snap)
		return snap, err
	}
	if peers == nil {
		peers = []FederationPeerInfo{}
	}
	for _, p := range peers {
		if p.Eligible {
			snap.EligibleCount++
		}
	}
	snap.Count, snap.Peers = len(peers), peers
	applyLifecycleOverlay(&snap)
	return snap, nil
}

// EmitEscalation records a pending human-actionable AttentionEvent and notifies EscalationNotifier.
func (m *Manager) EmitEscalation(swarmID string, ev AttentionEvent) error {
	if m == nil {
		return errors.New("swarm manager unavailable")
	}
	if !IsEscalatableAttentionKind(ev.Kind) {
		return fmt.Errorf("attention kind %q is not escalatable", ev.Kind)
	}
	if _, err := m.getLiveShallow(swarmID); err != nil {
		return err
	}
	if strings.TrimSpace(ev.ID) == "" {
		ev.ID = fmt.Sprintf("esc-%s-%d", strings.ToLower(strings.TrimSpace(ev.Kind)), time.Now().UTC().UnixNano())
	}
	ev.Pending = true
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	m.recordAttention(swarmID, ev)
	return nil
}

func (m *Manager) ensureExternalWakeHook() {
	if m == nil || m.waker == nil {
		return
	}
	m.waker.EnsureExternalWakeCallback(m.dispatchExternalWakeRequest)
}

func (m *Manager) remoteControlBridgeOrFederation() RemoteControlBridge {
	if m == nil {
		return nil
	}
	if bridge := m.RemoteControlBridge(); bridge != nil {
		return bridge
	}
	if bridge, ok := m.getFederationDispatcher().(RemoteControlBridge); ok {
		return bridge
	}
	return nil
}

// WakeRemoteMember delivers an OpMemberWake notification to peer via the attached RemoteControlBridge.
func (m *Manager) WakeRemoteMember(ctx context.Context, peer string, wake MemberWakeNotification) error {
	if m == nil {
		return errors.New("swarm manager unavailable")
	}
	bridge := m.remoteControlBridgeOrFederation()
	if bridge == nil {
		return ErrRemoteControlUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return bridge.WakeRemoteMember(ctx, strings.TrimSpace(peer), wake)
}

// dispatchExternalWakeRequest forwards wakes for non-synthetic TransportComlink
// members through the remote control bridge (or federation dispatcher).
// Callers MUST NOT hold any liveSwarm.mu (read or write lock) or Manager.mu,
// because getLiveShallow and member lookup acquire Manager.mu.RLock and
// liveSwarm.mu.RLock (and may acquire liveSwarm.mu.Lock during hydration),
// deadlocking on recursive read locking if a writer waits on liveSwarm.mu.Lock.
func (m *Manager) dispatchExternalWakeRequest(r wakeRequest) bool {
	convID := strings.TrimSpace(r.convID)
	if convID == "" || isComlinkConvID(convID) {
		return false
	}
	if m == nil || m.closing.Load() {
		return r.cancelRemote
	}
	swarmID := strings.TrimSpace(r.swarmID)
	if swarmID == "" {
		return r.cancelRemote
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || ls == nil {
		return r.cancelRemote
	}
	if !r.cancelRemote {
		m.refreshChildEligibilitySnapshot(ls)
	}
	ls.mu.RLock()
	if !ls.aggregate.Hydrated() {
		ls.mu.RUnlock()
		return r.cancelRemote
	}
	if r.cancelRemote {
		cancelReq, reason, ok := validateNonSyntheticRemoteCancelLocked(ls, swarmID, r, convID)
		ls.mu.RUnlock()
		if !ok {
			log.Printf("[nectere/wake] external_cancel_blocked swarm=%s member=%s seq=%d err=%s", swarmID, r.memberName, r.seq, reason)
			return true
		}
		if _, ok := m.getFederationDispatcher().(RemoteTaskCanceler); !ok {
			log.Printf("[nectere/wake] external_cancel_dropped swarm=%s member=%s seq=%d err=remote task canceler unavailable", cancelReq.SwarmID, cancelReq.MemberName, r.seq)
			return true
		}
		if !m.launchAsync(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = m.cancelRemoteTask(ctx, cancelReq)
		}) {
			log.Printf("[nectere/wake] external_cancel_dropped swarm=%s member=%s seq=%d err=manager closing", cancelReq.SwarmID, cancelReq.MemberName, r.seq)
		}
		return true
	}
	mem := lookupExternalWakeMemberLocked(ls, r.memberName, convID)
	if mem == nil || mem.Transport != TransportComlink || isComlinkConvID(mem.ConversationID) {
		ls.mu.RUnlock()
		return false
	}
	if mem.State == MemberStateKilled {
		ls.mu.RUnlock()
		log.Printf("[nectere/wake] external_wake_blocked swarm=%s member=%s seq=%d err=member is killed", swarmID, mem.Name, r.seq)
		return true
	}
	if eligErr := m.checkWakeEligibilityLocked(ls, wakeEligibilityOptions{
		swarmID:               swarmID,
		memberName:            mem.Name,
		convID:                convID,
		destCascadeID:         strings.TrimSpace(mem.ConversationID),
		modelEnum:             r.modelEnum,
		tasks:                 wakeTaskIdentitiesForRequest(r, false),
		requireConvMatch:      true,
		requirePlanModelMatch: strings.TrimSpace(r.modelEnum) != "",
		requireAssignment:     true,
	}); eligErr != nil {
		ls.mu.RUnlock()
		log.Printf("[nectere/wake] external_wake_blocked swarm=%s member=%s seq=%d err=%v", swarmID, mem.Name, r.seq, eligErr)
		return true
	}
	if reqPeer, livePeer := strings.TrimSpace(r.peer), strings.TrimSpace(mem.ComlinkPeer); reqPeer != "" && livePeer != "" && reqPeer != livePeer {
		ls.mu.RUnlock()
		log.Printf("[nectere/wake] external_wake_blocked swarm=%s member=%s seq=%d err=peer mismatch (%q != %q)", swarmID, mem.Name, r.seq, reqPeer, livePeer)
		return true
	}
	peer := nonEmpty(strings.TrimSpace(r.peer), strings.TrimSpace(mem.ComlinkPeer))
	if peer == "" {
		ls.mu.RUnlock()
		return false
	}
	notif := MemberWakeNotification{
		SwarmID:      nonEmpty(ls.aggregate.SwarmID(), swarmID),
		MemberName:   nonEmpty(mem.Name, normalizeMemberName(r.memberName)),
		ConvID:       nonEmpty(strings.TrimSpace(mem.ConversationID), convID),
		Peer:         peer,
		HostKind:     strings.TrimSpace(mem.HostKind),
		Seq:          r.seq,
		Reason:       nonEmpty(strings.TrimSpace(r.reason), "external_member_wake"),
		ActionPrompt: strings.TrimSpace(r.actionPrompt),
		Urgent:       r.urgent,
	}
	ls.mu.RUnlock()

	if m.remoteControlBridgeOrFederation() == nil {
		return false
	}
	return m.launchAsync(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = m.WakeRemoteMember(ctx, peer, notif)
	})
}

// EscalationPending revalidates an interruption at delivery time, including
// delayed retries. The authenticated destination is owned by its bridge.
func (m *Manager) EscalationPending(ev EscalationEvent) bool {
	if m == nil || m.closing.Load() || ev.Revision == "" || !IsEscalatableAttentionKind(ev.Kind) {
		return false
	}
	ls, err := m.getLive(ev.SwarmID)
	if err != nil {
		return false
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	current, ok := ls.aggregate.PendingAttention(ev.EventID)
	return ok && current.Revision == ev.Revision && current.Kind == ev.Kind && current.DecisionState == "" && ls.aggregate.AttentionCurrent(current)
}

// remoteCandidatePeers builds the deduplicated ordered list of non-local remote
// peer candidates from primaryPeer (or sel.Peer) followed by sel.RankedPeers.
func remoteCandidatePeers(primaryPeer string, sel RemoteHostProfileSelection) []string {
	var out []string
	add := func(raw string) {
		p := strings.TrimSpace(raw)
		if p == "" || strings.EqualFold(p, "local") {
			return
		}
		for _, existing := range out {
			if existing == p {
				return
			}
		}
		out = append(out, p)
	}
	add(primaryPeer)
	if !sel.Local {
		add(sel.Peer)
	}
	for _, p := range sel.RankedPeers {
		add(p)
	}
	return out
}

func (ls *liveSwarm) setInFlightVerifierPeer(name, peer string) {
	if ls == nil || name == "" {
		return
	}
	p := strings.TrimSpace(peer)
	if p == "" {
		p = "local"
	}
	ls.verifierPlaceMu.Lock()
	if ls.verifierPlaceInFlight == nil {
		ls.verifierPlaceInFlight = make(map[string]string)
	}
	ls.verifierPlaceInFlight[name] = p
	ls.verifierPlaceMu.Unlock()
}

// selectVerifierHostWithReservation snapshots verifier anti-affinity counts under
// ls.verifierPlaceMu, releases the mutex BEFORE invoking selectSpawnHostForProfile,
// and re-acquires ls.verifierPlaceMu to record the in-flight reservation safely.
// If another concurrent verifier claimed the chosen peer while unlocked, it retries
// optimistically with the updated snapshot so concurrent batch spreads stay balanced.
func (m *Manager) selectVerifierHostWithReservation(
	ctx context.Context,
	ls *liveSwarm,
	disp FederationDispatcher,
	name string,
	profileReq RemoteHostProfileRequest,
	explicitLightOverride bool,
	localAllowed bool,
) (sel RemoteHostProfileSelection, selErr error, reserved bool) {
	const maxOptimisticAttempts = 32
	for attempt := 0; attempt < maxOptimisticAttempts; attempt++ {
		if ctx != nil && ctx.Err() != nil {
			return RemoteHostProfileSelection{}, ctx.Err(), false
		}
		ls.verifierPlaceMu.Lock()
		avoidBefore := ls.snapshotVerifierPeerCountsLocked()
		ls.verifierPlaceMu.Unlock()

		reqCopy := profileReq
		if len(avoidBefore) > 0 {
			reqCopy.AvoidPeerCounts = make(map[string]int, len(avoidBefore))
			for k, v := range avoidBefore {
				reqCopy.AvoidPeerCounts[k] = v
			}
		} else {
			reqCopy.AvoidPeerCounts = nil
		}

		// Execute host selection strictly without holding ls.verifierPlaceMu.
		sel, selErr = m.selectSpawnHostForProfile(disp, reqCopy, explicitLightOverride)
		if ctx != nil && ctx.Err() != nil {
			return RemoteHostProfileSelection{}, ctx.Err(), false
		}
		remoteChosen := selErr == nil && !sel.Local && strings.TrimSpace(sel.Peer) != ""
		if !remoteChosen && !localAllowed {
			return sel, selErr, false
		}
		chosenPeer := "local"
		if remoteChosen {
			chosenPeer = strings.TrimSpace(sel.Peer)
		}

		ls.verifierPlaceMu.Lock()
		if selErr != nil {
			if ls.verifierPlaceInFlight == nil {
				ls.verifierPlaceInFlight = make(map[string]string)
			}
			ls.verifierPlaceInFlight[name] = chosenPeer
			ls.verifierPlaceMu.Unlock()
			return sel, selErr, true
		}
		avoidNow := ls.snapshotVerifierPeerCountsLocked()
		if avoidNow[chosenPeer] <= avoidBefore[chosenPeer] || attempt+1 == maxOptimisticAttempts {
			if ls.verifierPlaceInFlight == nil {
				ls.verifierPlaceInFlight = make(map[string]string)
			}
			ls.verifierPlaceInFlight[name] = chosenPeer
			ls.verifierPlaceMu.Unlock()
			return sel, selErr, true
		}
		ls.verifierPlaceMu.Unlock()
	}
	return sel, selErr, false
}
