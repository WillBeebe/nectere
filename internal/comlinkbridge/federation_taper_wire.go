package comlinkbridge

import (
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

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
	PolicySHA         string                        `json:"policy_sha,omitempty"`
	ModelAttestation  string                        `json:"model_attestation,omitempty"`
	IneligibleReason  string                        `json:"ineligible_reason,omitempty"`
	RecentSteps       []lsclient.SessionStepSummary `json:"recent_steps,omitempty"`
	Usage             *lsclient.TokenUsage          `json:"usage,omitempty"`

	// Pointer-free scalar tail.
	Generation            uint64 `json:"generation,omitempty"`
	ObservedAtUnixMs      int64  `json:"observed_at_unix_ms,omitempty"`
	StepCount             int    `json:"step_count"`
	UserTurns             int    `json:"user_turns,omitempty"`
	PlannerResponses      int    `json:"planner_responses,omitempty"`
	ReadSteps             int    `json:"read_steps,omitempty"`
	EditSteps             int    `json:"edit_steps,omitempty"`
	CommandSteps          int    `json:"command_steps,omitempty"`
	MCPSteps              int    `json:"mcp_steps,omitempty"`
	ErrorSteps            int    `json:"error_steps,omitempty"`
	RecentErrors          int    `json:"recent_errors,omitempty"`
	WaitingStepCount      int    `json:"waiting_step_count,omitempty"`
	CheckpointCount       int    `json:"checkpoint_count,omitempty"`
	LastCheckpointStep    int    `json:"last_checkpoint_step,omitempty"`
	StepsSinceCheckpoint  int    `json:"steps_since_checkpoint,omitempty"`
	ActiveMutatingTool    bool   `json:"active_mutating_tool,omitempty"`
	ActivePlannerResponse bool   `json:"active_planner_response,omitempty"`
	ReportingWork         bool   `json:"reporting_work,omitempty"`
	ContractToolCalled    bool   `json:"contract_tool_called,omitempty"`
	MixedChain            bool   `json:"mixed_chain,omitempty"`
	EligibilityStale      bool   `json:"eligibility_stale,omitempty"`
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
	CheckpointModel    string `json:"checkpoint_model,omitempty"`
	ContinuationPrompt string `json:"continuation_prompt,omitempty"`
	ClientMessageID    string `json:"client_message_id,omitempty"`
	DecisionID         string `json:"decision_id,omitempty"`
	Reason             string `json:"reason,omitempty"`
	TaperID            string `json:"taper_id,omitempty"`
	TaperDigest        string `json:"taper_sha256,omitempty"`
	PolicySHA          string `json:"policy_sha,omitempty"`
	ModelAttestation   string `json:"model_attestation,omitempty"`
	IneligibleReason   string `json:"ineligible_reason,omitempty"`
	ActualEffort       string `json:"actual_effort,omitempty"`

	// Pointer-free scalar tail.
	Generation        uint64 `json:"generation"`
	SafeStepTimeoutMs int64  `json:"safe_step_timeout_ms,omitempty"`
	WaitIdleTimeoutMs int64  `json:"wait_idle_timeout_ms,omitempty"`
	SwitchIndex       int    `json:"switch_index,omitempty"`
	Compact           bool   `json:"compact,omitempty"`
	MixedChain        bool   `json:"mixed_chain,omitempty"`
	EligibilityStale  bool   `json:"eligibility_stale,omitempty"`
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
	ActualEffort      string               `json:"actual_effort,omitempty"`
	PolicySHA         string               `json:"policy_sha,omitempty"`
	ModelAttestation  string               `json:"model_attestation,omitempty"`
	IneligibleReason  string               `json:"ineligible_reason,omitempty"`
	Reason            string               `json:"reason,omitempty"`
	Error             string               `json:"error,omitempty"`
	Usage             *lsclient.TokenUsage `json:"usage,omitempty"`

	// Pointer-free scalar tail.
	Generation          uint64 `json:"generation,omitempty"`
	InterruptOverheadMs int64  `json:"interrupt_overhead_ms,omitempty"`
	StepCount           int    `json:"step_count,omitempty"`
	Switched            bool   `json:"switched"`
	Skipped             bool   `json:"skipped,omitempty"`
	CompactSkipped      bool   `json:"compact_skipped,omitempty"`
	MixedChain          bool   `json:"mixed_chain,omitempty"`
	EligibilityStale    bool   `json:"eligibility_stale,omitempty"`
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
