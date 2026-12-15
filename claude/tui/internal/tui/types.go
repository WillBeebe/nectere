package tui

import (
	"encoding/json"
	"time"
)

// RuntimeInfo mirrors Nectere runtime.json metadata.
type RuntimeInfo struct {
	Port          int       `json:"port"`
	Token         string    `json:"token"`
	PreviousToken string    `json:"previous_token,omitempty"`
	HMACKey       string    `json:"hmac_key,omitempty"`
	Host          string    `json:"host,omitempty"`
	PID           int       `json:"pid"`
	PIDNamespaced bool      `json:"pid_namespaced,omitempty"`
	StartedAt     time.Time `json:"started_at"`
}

// EnsureDaemonResponse mirrors `dag-ctl daemon ensure --json` stdout payload.
type EnsureDaemonResponse struct {
	Running      bool         `json:"running"`
	Started      bool         `json:"started"`
	Host         string       `json:"host"`
	PID          int          `json:"pid"`
	Port         int          `json:"port"`
	URL          string       `json:"url"`
	DashboardURL string       `json:"dashboard_url"`
	DataDir      string       `json:"data_dir"`
	Runtime      *RuntimeInfo `json:"runtime"`
}

// HealthResponse mirrors GET /api/health.
type HealthResponse struct {
	Status               string `json:"status"`
	UptimeSeconds        int    `json:"uptime_seconds"`
	LSConnected          bool   `json:"ls_connected"`
	ModelCount           int    `json:"model_count"`
	ActiveRuns           int    `json:"active_runs"`
	TotalRuns            int    `json:"total_runs"`
	ActiveSwarms         int    `json:"active_swarms"`
	TotalSwarms          int    `json:"total_swarms"`
	ActiveSSESubscribers int    `json:"active_sse_subscribers"`
	PluginRoot           string `json:"plugin_root"`
	DataDir              string `json:"data_dir"`
}

// DriverCapabilities mirrors GET /api/driver capabilities.
type DriverCapabilities struct {
	SupportsAuxPane           bool   `json:"supports_aux_pane"`
	SupportsProactiveQuota    bool   `json:"supports_proactive_quota"`
	SupportsStreamableHTTPMCP bool   `json:"supports_streamable_http_mcp"`
	SupportsThreadFork        bool   `json:"supports_thread_fork"`
	SupportsTranscriptRead    bool   `json:"supports_transcript_read"`
	CrossFamilyNative         bool   `json:"cross_family_native"`
	ModelProfile              string `json:"model_profile,omitempty"`
}

// DriverMeta mirrors GET /api/driver.
type DriverMeta struct {
	Name         string             `json:"name"`
	DisplayName  string             `json:"display_name,omitempty"`
	Endpoint     string             `json:"endpoint,omitempty"`
	Connected    bool               `json:"connected"`
	Capabilities DriverCapabilities `json:"capabilities"`
}

// SwarmSummary mirrors GET /api/swarms items.
type SwarmSummary struct {
	Outcome            string    `json:"outcome,omitempty"`
	SwarmID            string    `json:"swarm_id"`
	Title              string    `json:"title"`
	GoalPurpose        string    `json:"goal_purpose"`
	Status             string    `json:"status"`
	PermissionPolicy   string    `json:"permission_policy"`
	CoordinatorConvID  string    `json:"coordinator_conversation_id"`
	BoardSeq           uint64    `json:"board_seq"`
	MemberCount        int       `json:"member_count"`
	ActiveMembers      int       `json:"active_members"`
	TaskCount          int       `json:"task_count"`
	AcceptedTasks      int       `json:"accepted_tasks"`
	OpenAccords        int       `json:"open_accords"`
	TotalAccords       int       `json:"total_accords"`
	PendingAttention   int       `json:"pending_attention"`
	EffectiveTaskCount int       `json:"effective_task_count"`
	SkippedTasks       int       `json:"skipped_tasks"`
	ActiveTasks        int       `json:"active_tasks"`
	BlockedTasks       int       `json:"blocked_tasks"`
	FailedTasks        int       `json:"failed_tasks"`
	IssueCount         int       `json:"issue_count"`
	BlackboardCount    int       `json:"blackboard_count"`
	Archived           bool      `json:"archived"`
	Paused             bool      `json:"paused"`
	TaskBuckets        []string  `json:"task_buckets,omitempty"`
	UpdatedAt          time.Time `json:"updated_at"`
}

// EffectiveTaskStats mirrors swarm.EffectiveTaskStats.
type EffectiveTaskStats struct {
	TotalTasks     int               `json:"total_tasks"`
	EffectiveTotal int               `json:"effective_total"`
	Accepted       int               `json:"accepted"`
	Active         int               `json:"active"`
	Pending        int               `json:"pending"`
	Held           int               `json:"held,omitempty"`
	Blocked        int               `json:"blocked"`
	Failed         int               `json:"failed"`
	Skipped        int               `json:"skipped"`
	IssueCount     int               `json:"issue_count"`
	TaskBuckets    []string          `json:"task_buckets,omitempty"`
	AllTaskBuckets map[string]string `json:"all_task_buckets,omitempty"`
}

// OrphanTaskHint mirrors swarm.OrphanTaskHint.
type OrphanTaskHint struct {
	TaskName       string   `json:"task_name"`
	Status         string   `json:"status"`
	CoveredByTasks []string `json:"covered_by_tasks"`
	CoveredPaths   []string `json:"covered_paths"`
}

// WorktreeInfo mirrors worktree.Info.
type WorktreeInfo struct {
	Path     string `json:"path,omitempty"`
	Branch   string `json:"branch,omitempty"`
	RepoRoot string `json:"repo_root,omitempty"`
}

// MemberRecord mirrors swarm.MemberRecord.
type MemberRecord struct {
	Name           string        `json:"name"`
	Role           string        `json:"role"`
	Agent          string        `json:"agent,omitempty"`
	ConversationID string        `json:"conversation_id"`
	ModelRequested string        `json:"model_requested,omitempty"`
	ModelEnum      string        `json:"model_enum,omitempty"`
	ModelLabel     string        `json:"model_label,omitempty"`
	Transport      string        `json:"transport,omitempty"`
	HostKind       string        `json:"host_kind,omitempty"`
	ComlinkPeer    string        `json:"comlink_peer,omitempty"`
	WorkspaceMode  string        `json:"workspace_mode"`
	Worktree       *WorktreeInfo `json:"worktree,omitempty"`
	State          string        `json:"state"`
	WakeMode       string        `json:"wake_mode"`
	LastActiveAt   time.Time     `json:"last_active_at"`
	TasksCompleted int           `json:"tasks_completed,omitempty"`
	HasLeasedTask  bool          `json:"has_leased_task,omitempty"`
}

// ReviewRecord mirrors swarm.ReviewRecord.
type ReviewRecord struct {
	Witness    string `json:"witness"`
	Assessment string `json:"assessment"`
	Dissent    bool   `json:"dissent"`
}

// TaskRecord mirrors swarm.TaskRecord.
type TaskRecord struct {
	Name               string         `json:"name"`
	Purpose            string         `json:"purpose"`
	AcceptanceCriteria string         `json:"acceptance_criteria"`
	Scope              string         `json:"scope"`
	CostTier           string         `json:"cost_tier,omitempty"`
	OwnedPaths         []string       `json:"owned_paths,omitempty"`
	RequiredWitnesses  []string       `json:"required_witnesses,omitempty"`
	Status             string         `json:"status"`
	Assignee           string         `json:"assignee,omitempty"`
	ReportSummary      string         `json:"report_summary,omitempty"`
	HoldReason         string         `json:"hold_reason,omitempty"`
	ResolutionReason   string         `json:"resolution_reason,omitempty"`
	Generation         uint64         `json:"generation"`
	Reviews            []ReviewRecord `json:"reviews,omitempty"`
}

// AccordOptionSpec mirrors swarm.AccordOptionSpec.
type AccordOptionSpec struct {
	ID          string `json:"id"`
	Title       string `json:"title"`
	Disposition string `json:"disposition,omitempty"`
}

// AccordBallotRecord mirrors swarm.AccordBallotRecord.
type AccordBallotRecord struct {
	Voter     string `json:"voter"`
	Sealed    bool   `json:"sealed"`
	OptionID  string `json:"option_id,omitempty"`
	Rationale string `json:"rationale,omitempty"`
}

// AccordVetoRecord mirrors swarm.AccordVetoRecord.
type AccordVetoRecord struct {
	Voter    string `json:"voter"`
	OptionID string `json:"option_id"`
	Reason   string `json:"reason"`
}

// AccordOutcome mirrors nex.AccordOutcome.
type AccordOutcome struct {
	WinningOptionID string `json:"winning_option_id,omitempty"`
}

// AccordRecord mirrors swarm.AccordRecord.
type AccordRecord struct {
	GateID   string               `json:"gate_id"`
	AccordID string               `json:"accord_id"`
	Purpose  string               `json:"purpose"`
	Domain   string               `json:"domain,omitempty"`
	Privacy  string               `json:"privacy"`
	Voters   []string             `json:"voters"`
	Options  []AccordOptionSpec   `json:"options"`
	Phase    string               `json:"phase"`
	Head     string               `json:"head"`
	Ballots  []AccordBallotRecord `json:"ballots,omitempty"`
	Vetoes   []AccordVetoRecord   `json:"vetoes,omitempty"`
	Outcome  *AccordOutcome       `json:"outcome,omitempty"`
}

// AttentionQuestionOption mirrors lsclient.AskQuestionOption.
type AttentionQuestionOption struct {
	ID   string `json:"id"`
	Text string `json:"text"`
}

// AttentionQuestion mirrors lsclient.AskQuestionEntry.
type AttentionQuestion struct {
	Question      string                    `json:"question"`
	Options       []AttentionQuestionOption `json:"options,omitempty"`
	IsMultiSelect bool                      `json:"isMultiSelect,omitempty"`
}

// AttentionQuestionAnswer mirrors swarm.AttentionQuestionAnswer.
type AttentionQuestionAnswer struct {
	SelectedOptionIDs []string `json:"selected_option_ids,omitempty"`
	WriteInResponse   string   `json:"write_in_response,omitempty"`
	QuestionIndex     int      `json:"question_index"`
	Skipped           bool     `json:"skipped,omitempty"`
}

// AttentionEvent mirrors swarm.AttentionEvent.
type AttentionEvent struct {
	Revision       string              `json:"revision,omitempty"`
	DecisionState  string              `json:"decision_state,omitempty"`
	ID             string              `json:"id"`
	Timestamp      time.Time           `json:"timestamp"`
	MemberName     string              `json:"member_name"`
	ConversationID string              `json:"conversation_id"`
	TaskName       string              `json:"task_name,omitempty"`
	GateID         string              `json:"gate_id,omitempty"`
	Kind           string              `json:"kind"`
	Summary        string              `json:"summary"`
	Detail         string              `json:"detail,omitempty"`
	Questions      []AttentionQuestion `json:"questions,omitempty"`
	Pending        bool                `json:"pending,omitempty"`
}

// TreeBudget mirrors swarm.TreeBudget.
type TreeBudget struct {
	MaxTokens  uint64 `json:"max_tokens,omitempty"`
	UsedTokens uint64 `json:"used_tokens,omitempty"`
}

// SwarmLineage mirrors swarm.SwarmLineage.
type SwarmLineage struct {
	RootSwarmID    string   `json:"root_swarm_id,omitempty"`
	ParentSwarmID  string   `json:"parent_swarm_id,omitempty"`
	ParentTaskName string   `json:"parent_task_name,omitempty"`
	ChildSwarmIDs  []string `json:"child_swarm_ids,omitempty"`
}

// SwarmSnapshot mirrors swarm.SwarmSnapshot.
type SwarmSnapshot struct {
	SwarmID           string                   `json:"swarm_id"`
	Title             string                   `json:"title"`
	GoalPurpose       string                   `json:"goal_purpose"`
	Status            string                   `json:"status"`
	PermissionPolicy  string                   `json:"permission_policy"`
	PlacementPolicy   string                   `json:"placement_policy,omitempty"`
	ConsensusMode     string                   `json:"consensus_mode,omitempty"`
	ProtocolVersion   int                      `json:"protocol_version,omitempty"`
	Lineage           *SwarmLineage            `json:"lineage,omitempty"`
	Budget            *TreeBudget              `json:"budget,omitempty"`
	WorkspaceURIs     []string                 `json:"workspace_uris,omitempty"`
	CoordinatorConvID string                   `json:"coordinator_conversation_id"`
	Members           map[string]*MemberRecord `json:"members"`
	Tasks             map[string]*TaskRecord   `json:"tasks"`
	TaskOrder         []string                 `json:"task_order,omitempty"`
	Accords           map[string]*AccordRecord `json:"accords,omitempty"`
	AccordOrder       []string                 `json:"accord_order,omitempty"`
	Attention         []AttentionEvent         `json:"attention,omitempty"`
	BoardSeq          uint64                   `json:"board_seq"`
	Paused            bool                     `json:"paused,omitempty"`
	Archived          bool                     `json:"archived,omitempty"`
	UpdatedAt         time.Time                `json:"updated_at"`
}

// SwarmOutcome uses the same bounded plain text as MCP and dag-ctl.
type SwarmOutcome struct {
	Version        int    `json:"version"`
	ViewRevision   uint64 `json:"view_revision"`
	Text           string `json:"text"`
	AttentionCount int    `json:"attention_count"`
}

// SwarmDetailResponse mirrors GET /api/swarms/{id} and GET /api/conversations/{convId}/swarm.
type SwarmDetailResponse struct {
	Outcome         *SwarmOutcome       `json:"outcome,omitempty"`
	Swarm           *SwarmSnapshot      `json:"swarm"`
	Member          json.RawMessage     `json:"member,omitempty"` // member name or legacy object
	ReadyTasks      []string            `json:"ready_tasks"`
	EffectiveStats  *EffectiveTaskStats `json:"effective_stats,omitempty"`
	OrphanHints     []OrphanTaskHint    `json:"orphan_hints,omitempty"`
	BlackboardCount int                 `json:"blackboard_count"`
}

// BoardEntry mirrors swarm.BoardEntry.
type BoardEntry struct {
	Kind         string            `json:"kind"`
	Action       string            `json:"action,omitempty"`
	Author       string            `json:"author"`
	Mentions     []string          `json:"mentions,omitempty"`
	TaskName     string            `json:"task_name,omitempty"`
	AccordGateID string            `json:"accord_gate_id,omitempty"`
	Channel      string            `json:"channel,omitempty"`
	ThreadID     string            `json:"thread_id,omitempty"`
	Intent       string            `json:"intent,omitempty"`
	Text         string            `json:"text"`
	Digest       string            `json:"digest,omitempty"`
	Meta         map[string]string `json:"meta,omitempty"`
	Timestamp    time.Time         `json:"timestamp"`
	Seq          uint64            `json:"seq"`
}

// BoardWindowResult mirrors swarm.BoardWindowResult.
type BoardWindowResult struct {
	Entries   []BoardEntry `json:"entries"`
	HeadSeq   uint64       `json:"head_seq"`
	Mode      string       `json:"mode"`
	HasMore   bool         `json:"has_more"`
	Truncated bool         `json:"truncated"`
}

// BlackboardEntry mirrors swarm.BlackboardEntry.
type BlackboardEntry struct {
	SwarmID   string    `json:"swarm_id"`
	Seq       uint64    `json:"seq"`
	ID        string    `json:"id"`
	Kind      string    `json:"kind"`
	Domain    string    `json:"domain"`
	Files     []string  `json:"files,omitempty"`
	Title     string    `json:"title"`
	Body      string    `json:"body"`
	Status    string    `json:"status"`
	Author    string    `json:"author"`
	CreatedAt time.Time `json:"created_at"`
}

// TranscriptItem mirrors server.transcriptItem.
type TranscriptItem struct {
	ID        string `json:"id,omitempty"`
	Role      string `json:"role,omitempty"`
	Kind      string `json:"kind,omitempty"`
	Text      string `json:"text,omitempty"`
	ToolName  string `json:"tool_name,omitempty"`
	Status    string `json:"status,omitempty"`
	Timestamp string `json:"timestamp,omitempty"`
}

// TranscriptPayload mirrors server.transcriptPayload.
type TranscriptPayload struct {
	ConversationID string           `json:"conversation_id"`
	Driver         string           `json:"driver,omitempty"`
	Title          string           `json:"title,omitempty"`
	Status         string           `json:"status,omitempty"`
	UpdatedAt      string           `json:"updated_at,omitempty"`
	Items          []TranscriptItem `json:"items"`
}

// FederationPeerInfo mirrors swarm.FederationPeerInfo.
type FederationPeerInfo struct {
	PeerNumber       string   `json:"peer_number"`
	PeerShortID      string   `json:"peer_short_id"`
	HostLabel        string   `json:"host_label,omitempty"`
	State            string   `json:"state"`
	Online           bool     `json:"online"`
	Eligible         bool     `json:"eligible"`
	IneligibleReason string   `json:"ineligible_reason,omitempty"`
	Score            int64    `json:"score"`
	FreeSlots        int      `json:"free_slots"`
	MaxLocalWorkers  int      `json:"max_local_workers,omitempty"`
	ActiveWorkers    int      `json:"active_workers,omitempty"`
	ActiveSwarms     int      `json:"active_swarms,omitempty"`
	RoleHint         string   `json:"role_hint,omitempty"`
	HostKinds        []string `json:"host_kinds,omitempty"`
	DualLaneActive   bool     `json:"dual_lane_active,omitempty"`
	CPUCores         int      `json:"cpu_cores,omitempty"`
	CPUIdlePct       int      `json:"cpu_idle_pct,omitempty"`
	MemAvailBytes    uint64   `json:"mem_avail_bytes,omitempty"`
	MemTotalBytes    uint64   `json:"mem_total_bytes,omitempty"`
	RTTMs            int64    `json:"rtt_ms,omitempty"`
}

// FederationPeersSnapshot mirrors swarm.FederationPeersSnapshot.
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
}

// WorkspaceGraphSwarm mirrors server.WorkspaceGraphSwarm.
type WorkspaceGraphSwarm struct {
	SwarmID       string `json:"swarm_id"`
	Title         string `json:"title"`
	Status        string `json:"status"`
	Branch        string `json:"branch"`
	ActiveAgents  int    `json:"active_agents"`
	TotalAgents   int    `json:"total_agents"`
	EffectivePct  int    `json:"effective_pct"`
	DoneTasks     int    `json:"done_tasks"`
	TotalTasks    int    `json:"total_tasks"`
	DominantModel string `json:"dominant_model"`
}

// WorkspaceGraphSolo mirrors server.WorkspaceGraphSolo.
type WorkspaceGraphSolo struct {
	SessionID    string   `json:"session_id"`
	ConvID       string   `json:"conv_id"`
	Label        string   `json:"label"`
	Branch       string   `json:"branch"`
	ClaimedPaths []string `json:"claimed_paths"`
}

// WorkspaceGraphRemote mirrors server.WorkspaceGraphRemote.
type WorkspaceGraphRemote struct {
	SessionID  string `json:"session_id"`
	PeerPrefix string `json:"peer_prefix"`
	HostLabel  string `json:"host_label"`
	Title      string `json:"title"`
	Branch     string `json:"branch"`
	Kind       string `json:"kind"`
}

// WorkspaceGraphLink mirrors server.WorkspaceGraphLink.
type WorkspaceGraphLink struct {
	From   string   `json:"from"`
	To     string   `json:"to"`
	Kind   string   `json:"kind"`
	Intent string   `json:"intent,omitempty"`
	Label  string   `json:"label,omitempty"`
	Paths  []string `json:"paths,omitempty"`
	Body   string   `json:"body,omitempty"`
}

// WorkspaceGraphOverlap mirrors server.WorkspaceGraphOverlap.
type WorkspaceGraphOverlap struct {
	Path   string   `json:"path"`
	Owners []string `json:"owners"`
	Body   string   `json:"body"`
}

// WorkspaceGraphResponse mirrors server.WorkspaceGraphResponse.
type WorkspaceGraphResponse struct {
	WSKey         string                  `json:"ws_key"`
	RepoName      string                  `json:"repo_name"`
	Branch        string                  `json:"branch"`
	HeadSHA       string                  `json:"head_sha"`
	Version       uint64                  `json:"version"`
	BusSeq        uint64                  `json:"bus_seq"`
	DirtyUnmerged bool                    `json:"dirty_unmerged"`
	Swarms        []WorkspaceGraphSwarm   `json:"swarms"`
	Solos         []WorkspaceGraphSolo    `json:"solos"`
	Remotes       []WorkspaceGraphRemote  `json:"remotes"`
	Links         []WorkspaceGraphLink    `json:"links"`
	Overlaps      []WorkspaceGraphOverlap `json:"overlaps"`
}

// ProofVerificationItem mirrors swarm.ProofVerificationItem.
type ProofVerificationItem struct {
	Kind            string `json:"kind"`
	Name            string `json:"name"`
	ID              string `json:"id"`
	Head            string `json:"head"`
	Outcome         string `json:"outcome"`
	Verified        bool   `json:"verified"`
	Artifacts       int    `json:"artifacts_verified,omitempty"`
	Sealed          bool   `json:"sealed,omitempty"`
	ProtocolVersion int    `json:"protocol_version,omitempty"`
	Error           string `json:"error,omitempty"`
}

// SwarmProofReport mirrors swarm.SwarmProofReport.
type SwarmProofReport struct {
	SwarmID              string                  `json:"swarm_id"`
	GoalID               string                  `json:"goal_id"`
	PlanHead             string                  `json:"plan_head"`
	ProtocolVersion      int                     `json:"protocol_version,omitempty"`
	ConsensusMode        string                  `json:"consensus_mode,omitempty"`
	GoalPlanVerified     bool                    `json:"goal_plan_verified"`
	CausalSoDVerified    bool                    `json:"causal_sod_verified,omitempty"`
	EpochChainVerified   bool                    `json:"epoch_chain_verified,omitempty"`
	DelegationVerified   bool                    `json:"delegation_verified,omitempty"`
	CrossTreeIndependent bool                    `json:"cross_tree_independent,omitempty"`
	AllVerified          bool                    `json:"all_verified"`
	TotalChecked         int                     `json:"total_checked"`
	Items                []ProofVerificationItem `json:"items"`
	Children             []*SwarmProofReport     `json:"children,omitempty"`
	VerifiedAtUTC        time.Time               `json:"verified_at_utc"`
}

// TaskSurgeryResponse mirrors server.finishTaskSurgeryResponse.
type TaskSurgeryResponse struct {
	Outcome        *SwarmOutcome       `json:"outcome,omitempty"`
	Task           *TaskRecord         `json:"task,omitempty"`
	Swarm          *SwarmSnapshot      `json:"swarm,omitempty"`
	ReadyTasks     []string            `json:"ready_tasks,omitempty"`
	EffectiveStats *EffectiveTaskStats `json:"effective_stats,omitempty"`
	OrphanHints    []OrphanTaskHint    `json:"orphan_hints,omitempty"`
}

// ResolveAttentionRequest mirrors server.resolveAttnReq.
type ResolveAttentionRequest struct {
	ExpectedRevision string                    `json:"expected_revision"`
	RequestID        string                    `json:"request_id"`
	Allow            bool                      `json:"allow"`
	Answer           string                    `json:"answer,omitempty"`
	Answers          []AttentionQuestionAnswer `json:"answers,omitempty"`
}

// ResolveAttentionResponse mirrors POST /api/swarms/{id}/attention/{eventId}.
type ResolveAttentionResponse struct {
	Outcome        *SwarmOutcome       `json:"outcome,omitempty"`
	EffectiveStats *EffectiveTaskStats `json:"effective_stats,omitempty"`
	Resolved       bool                `json:"resolved"`
	Swarm          *SwarmSnapshot      `json:"swarm,omitempty"`
}

// HookToolCall mirrors server.hookPostToolReq.ToolCall.
type HookToolCall struct {
	ID   string         `json:"id"`
	Name string         `json:"name"`
	Args map[string]any `json:"args"`
}

// PostToolUseRequest mirrors server.hookPostToolReq.
type PostToolUseRequest struct {
	ConversationID     string        `json:"conversationId"`
	RootConversationID string        `json:"rootConversationId,omitempty"`
	WorkspacePaths     []string      `json:"workspacePaths,omitempty"`
	StepIdx            int           `json:"stepIdx,omitempty"`
	Result             string        `json:"result,omitempty"`
	Error              string        `json:"error,omitempty"`
	ToolCall           *HookToolCall `json:"toolCall,omitempty"`
}

// PostToolUseResponse mirrors POST /api/hooks/post-tool-use.
type PostToolUseResponse struct {
	OverwriteResult string `json:"overwriteResult,omitempty"`
}

// StopGuardResponse mirrors POST /api/hooks/stop.
type StopGuardResponse struct {
	Decision string `json:"decision,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

// MCPCallResult mirrors mcp.CallResult returned by POST /api/mcp/call.
type MCPCallResult struct {
	IsError bool `json:"isError"`
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	StructuredContent json.RawMessage `json:"structuredContent,omitempty"`
	Meta              map[string]any  `json:"_meta,omitempty"`
}

// SSEEvent represents a parsed frame from GET /api/events?include_new=1.
type SSEEvent struct {
	Event string
	ID    string
	Data  json.RawMessage
}

// WakeEvent represents an idle push-wake delivered over GET /api/sessions/{conv_id}/wakes.
type WakeEvent struct {
	ID              string    `json:"id,omitempty"`
	WakeID          string    `json:"wake_id,omitempty"`
	ClientMessageID string    `json:"client_message_id,omitempty"`
	ConversationID  string    `json:"conversation_id,omitempty"`
	SwarmID         string    `json:"swarm_id,omitempty"`
	MemberName      string    `json:"member_name,omitempty"`
	Reason          string    `json:"reason,omitempty"`
	Prompt          string    `json:"prompt,omitempty"`
	Message         string    `json:"message,omitempty"`
	Text            string    `json:"text,omitempty"`
	Urgent          bool      `json:"urgent,omitempty"`
	Seq             uint64    `json:"seq,omitempty"`
	CreatedAt       time.Time `json:"created_at,omitempty"`
}

// EffectiveID returns the canonical wake identifier used for acks.
func (w WakeEvent) EffectiveID() string {
	return firstNonEmptyStr(w.ID, w.WakeID)
}

// DedupKey returns the deduplication key prioritizing client_message_id.
func (w WakeEvent) DedupKey() string {
	if k := firstNonEmptyStr(w.ClientMessageID, w.ID, w.WakeID); k != "" {
		return k
	}
	return w.SwarmID + "|" + w.MemberName + "|" + w.EffectivePrompt()
}

// EffectivePrompt returns the prompt text to display/inject for this wake.
func (w WakeEvent) EffectivePrompt() string {
	return firstNonEmptyStr(w.Prompt, w.Message, w.Text, w.Reason)
}

func firstNonEmptyStr(vals ...string) string {
	for _, s := range vals {
		if t := trimSpace(s); t != "" {
			return t
		}
	}
	return ""
}
