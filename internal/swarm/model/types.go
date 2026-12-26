// Package model defines stable swarm records and their wire encoding.
// It owns no runtime state, storage handles, or host clients.
package model

import (
	"bytes"
	"encoding/json"
	lsclient "github.com/WillBeebe/nectere/v2/internal/lsclient/model"
	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	worktree "github.com/WillBeebe/nectere/v2/internal/worktree/model"
	"github.com/WillBeebe/nexum/v3/nex"
	"strings"
	"time"
)

const (
	SwarmStatusActive                           = "active"
	SwarmStatusCompleted                        = "completed"
	SwarmStatusCancelled                        = "cancelled"
	SwarmStatusPruned                           = "pruned"
	MemberStateWorking                          = "working"
	MemberStateWaiting                          = "waiting"
	MemberStateKilled                           = "killed"
	RoleCoordinator                             = "coordinator"
	RoleWorker                                  = "worker"
	RoleVerifier                                = "verifier"
	RolePlanner                                 = "planner"
	RoleBroker                                  = "broker"
	RoleHealer                                  = "healer"
	RoleOperator                                = "operator"
	RoleAccordCompiler                          = "accord_compiler"
	RoleActuator                                = "actuator"
	PermitAssignWitnesses                       = "assign_witnesses" // coordinator-delegated RequiredWitnesses override grant
	PermitExternalEffects                       = "external_effects" // coordinator-delegated nex_external_effect grant
	PermitSteer                                 = "steer_l3_l5"      // coordinator-delegated L3..L5 operator steering grant
	TaskKindLLMWorker                           = "llm_worker"
	TaskKindVerifier                            = "verifier"
	TaskKindBuildTest                           = "build_test"
	TaskKindGateWitness                         = "gate_witness"
	QuotaClassZeroToken                         = "zero_token"
	QuotaClassTrivial                           = "trivial"
	QuotaClassStandard                          = "standard"
	QuotaClassComplex                           = "complex"
	QuotaClassCritical                          = "critical"
	QuotaClassVerifier                          = "verifier"
	QuotaClassWorker                            = "worker"
	WakeModeMentions                            = "mentions"
	WakeModeEvents                              = "events"
	WakeModeAny                                 = "any"
	WorkspaceInherit                            = "inherit"
	WorkspaceWorktree                           = "worktree"
	WorkspaceCoW                                = "cow"
	TransportLocal                              = "local"
	TransportComlink                            = "comlink"
	TransportExec                               = "exec"
	TransportAuto                               = "auto"
	EnvMeshPlacementPolicy                      = "NECTERE_MESH_PLACEMENT_POLICY"
	PlacementPolicyLocalOnly                    = "local_only"
	PlacementPolicyAutoResource                 = "auto_resource"
	PlacementPolicyPreferMesh                   = "prefer_mesh"
	PlacementPolicyMeshOnly                     = "mesh_only"
	TaskStatusWaitingDeps                       = "waiting_deps"
	TaskStatusWaitingGate                       = "waiting_gate"
	TaskStatusWaitingPaths                      = "waiting_paths"
	TaskStatusWaitingHold                       = "waiting_hold"
	TaskStatusBlocked                           = "blocked"
	TaskStatusUnclaimed                         = "unclaimed"
	TaskStatusActive                            = "active"
	TaskStatusReported                          = "reported"
	TaskStatusReviewed                          = "reviewed"
	TaskStatusAccepted                          = "accepted"
	TaskStatusRejected                          = "rejected"
	TaskStatusIncomplete                        = "incomplete"
	TaskStatusSkipped                           = "skipped"
	TaskStatusCancelled                         = "cancelled"
	TaskStatusSuperseded                        = "superseded"
	TaskStatusBypassed                          = "bypassed"
	TaskLifecycleReceiptDomain                  = "nectere.task_lifecycle.v1"
	PathLeaseModeDowngradeToReadOnReport        = "downgrade_to_read_on_report"
	PathLeaseModeHoldThroughReview              = "hold_through_review"
	PathLeaseModeReleaseOnReport                = "release_on_report"
	ProtocolVersionV3                           = nex.ProtocolVersionV3
	ConsensusModeSingle                         = "single"
	ConsensusModeMajority                       = string(nex.QuorumMajority)
	ConsensusModeBFT                            = string(nex.QuorumBFT)
	EnvMaxLocalActive                           = "NECTERE_MAX_LOCAL_ACTIVE"
	DefaultMaxLocalActive                       = 64
	HardMaxLocalActive                          = 1000
	DefaultMaxRecursionDepth                    = 10
	HardMaxRecursionDepth                       = 10
	DefaultMaxChildrenPerNode                   = 20
	HardMaxChildrenPerNode                      = 20
	DefaultMaxActiveSwarmsPerTree               = 250
	HardMaxActiveSwarmsPerTree                  = 500
	DefaultMaxTreeMembers                       = 2048
	HardMaxTreeMembers                          = 4096
	DefaultMaxConcurrentActive                  = 2048
	HardMaxConcurrentActive                     = 4096
	MaxBatchSpawnMembers                        = 2048
	DefaultChildBudgetShareBps           uint16 = 0 // 0 = shared root pool (bps 0..10000)
	DefaultIdleTTLSeconds                       = 900
	DefaultChildTTLSeconds                      = 0
	DefaultChildSpawnBurst                      = 20
	DefaultChildSpawnRefillPerSec               = 10
	RunawayChildFailThreshold                   = 10
	RunawayChildFailWindow                      = 10 * time.Second
	PruneDispositionTournamentEliminated        = "tournament_eliminated"
	MaxBoardCacheEntries                        = 512
	DefaultMaxAutoRework                        = 3
	DefaultInfraRetryBudget                     = 3
	LazyVerifierAutoScaleQueue                  = 4
	LazyVerifierAutoScaleCooldown               = 30 * time.Second
	MaxPoolVerifiersPerFamily                   = 8
	BoardKindChat                               = "chat"
	BoardKindCommitment                         = "commitment"
	BoardKindSystem                             = "system"
	BoardIntentFYI                              = "fyi"
	BoardIntentContract                         = "contract"
	BoardIntentRequestReply                     = "request_reply"
	BoardIntentCritique                         = "critique"
)

type ActiveConvMeta struct {
	SwarmID          string `json:"swarm_id"`
	MemberName       string `json:"member_name"`
	Role             string `json:"role"`
	Status           string `json:"status"`
	BoardSeq         uint64 `json:"board_seq"`
	LastSeenSeq      uint64 `json:"last_seen_seq"`
	HasPendingAction bool   `json:"has_pending_action"`
}

// PinFacts is the complete input to the enrollment pin classifier. No model
// names, task content, or user-supplied text belongs in this record.
type PinFacts struct {
	RawEmpty        bool `json:"raw_empty"`
	AutoRequest     bool `json:"auto_request"`
	ExplicitFlag    bool `json:"explicit_flag"`
	StrictFlag      bool `json:"strict_flag"`
	AllowSpill      bool `json:"allow_spill"`
	WorkerLike      bool `json:"worker_like"`
	VerifierReserve bool `json:"verifier_reserve"`
}

// PinDecision records the initial model pin, before placement and any cascade.
type PinDecision struct {
	SourceSHA256 string   `json:"source_sha256"`
	Rule         string   `json:"rule"`
	Outcome      string   `json:"outcome"`
	Reason       string   `json:"reason"`
	Facts        PinFacts `json:"facts"`
}

type MemberRecord struct {
	// Pointer-containing fields first (strings, slices, pointers, time.Time) so GC skips scalar tail.
	Name               string         `json:"name"`
	Role               string         `json:"role"`
	Agent              string         `json:"agent,omitempty"`
	QuotaClass         string         `json:"quota_class,omitempty"`
	Permissions        []string       `json:"permissions,omitempty"`
	CapabilityTags     []string       `json:"capability_tags,omitempty"`
	ConversationID     string         `json:"conversation_id"`
	ForkSourceConvID   string         `json:"fork_source_conv_id,omitempty"`
	ForkRootConvID     string         `json:"fork_root_conv_id,omitempty"`
	PublicID           string         `json:"public_id"`
	ModelRequested     string         `json:"model_requested,omitempty"`
	PinDecision        PinDecision    `json:"pin_decision,omitzero"`
	ModelEnum          string         `json:"model_enum,omitempty"`
	ModelLabel         string         `json:"model_label,omitempty"`
	ModelFamily        string         `json:"model_family,omitempty"`
	ProviderFamily     string         `json:"provider_family,omitempty"`
	CostTier           string         `json:"cost_tier,omitempty"`
	BucketID           string         `json:"bucket_id,omitempty"`
	OriginalModel      string         `json:"original_model,omitempty"`
	AnnealingMode      string         `json:"annealing_mode,omitempty"`
	InitialModel       string         `json:"initial_model,omitempty"`
	AnnealedFrom       string         `json:"annealed_from,omitempty"`
	Transport          string         `json:"transport,omitempty"`
	ActualTransport    string         `json:"actual_transport,omitempty"`
	HostKind           string         `json:"host_kind,omitempty"`
	PreferredHostKind  string         `json:"preferred_host_kind,omitempty"`
	ComlinkPeer        string         `json:"comlink_peer,omitempty"`
	ComlinkCallID      string         `json:"comlink_call_id,omitempty"`
	ExecTokenID        string         `json:"exec_token_id,omitempty"`
	ExecTokenExpiresAt *time.Time     `json:"exec_token_expires_at,omitempty"`
	PermissionPolicy   string         `json:"permission_policy,omitempty"`
	WorkspaceMode      string         `json:"workspace_mode"`
	Worktree           *worktree.Info `json:"worktree,omitempty"`
	State              string         `json:"state"`
	WakeMode           string         `json:"wake_mode"`
	Brief              string         `json:"brief,omitempty"`
	TaskPrefix         string         `json:"task_prefix,omitempty"`
	Subscriptions      []string       `json:"subscriptions,omitempty"`
	BlockedOnPkg       string         `json:"blocked_on_pkg,omitempty"`
	BlockedOnTask      string         `json:"blocked_on_task,omitempty"`
	BlockedOnMember    string         `json:"blocked_on_member,omitempty"`
	ParkedSince        time.Time      `json:"parked_since,omitzero"`
	LastPkgProbeAt     time.Time      `json:"last_pkg_probe_at,omitzero"`
	LastModelSwitchAt  time.Time      `json:"last_model_switch_at,omitempty"`
	CreatedAt          time.Time      `json:"created_at"`
	LastActiveAt       time.Time      `json:"last_active_at"`

	// Pointer-free scalar tail (8-byte aligned then 1-byte bools; zero GC scan overhead).
	AnnealBlockedGen    uint64 `json:"anneal_blocked_gen,omitempty"`
	ExecTokenGeneration uint64 `json:"exec_token_generation,omitempty"`
	LastReadSeq         uint64 `json:"last_read_seq"`
	LastSeenPromptSeq   uint64 `json:"last_seen_prompt_seq"`
	LastWokenSeq        uint64 `json:"last_woken_seq"`
	PendingWakeSeq      uint64 `json:"pending_wake_seq,omitempty"`
	RelevantBoardSeq    uint64 `json:"relevant_board_seq,omitempty"`
	HorizontalSwitches  int    `json:"horizontal_switches,omitempty"`
	EscalationRung      int    `json:"escalation_rung,omitempty"`
	AnnealStep          int    `json:"anneal_step,omitempty"`
	TaperSwitches       int    `json:"taper_switches,omitempty"`
	TasksCompleted      int    `json:"tasks_completed,omitempty"`
	ReviewsCompleted    int    `json:"reviews_completed,omitempty"`
	PostCount           int    `json:"post_count"`
	QuestionsAnswered   int    `json:"questions_answered,omitempty"`
	PermissionsSolved   int    `json:"permissions_solved,omitempty"`
	MaxWaitSec          int    `json:"max_wait_sec,omitempty"`
	RedProbeFailures    int    `json:"red_probe_failures,omitempty"`
	FallbackFrom3P      bool   `json:"fallback_from_3p,omitempty"`
	TransportFallback   bool   `json:"transport_fallback,omitempty"`
	AllowSpillover      bool   `json:"allow_spillover,omitempty"`
	ContractPosted      bool   `json:"contract_posted,omitempty"`
	StepAnnealEligible  bool   `json:"step_anneal_eligible,omitempty"`
	ExplicitModelPin    bool   `json:"explicit_model_pin,omitempty"`
	WaitingExplicit     bool   `json:"waiting_explicit,omitempty"`
	StartParked         bool   `json:"start_parked,omitempty"`
	KickoffDelivered    bool   `json:"kickoff_delivered,omitempty"`
	Inherited           bool   `json:"inherited,omitempty"`
	NeedsRotation       bool   `json:"needs_rotation,omitempty"`
	LastTaskReadOnly    bool   `json:"last_task_read_only,omitempty"`
	HasLeasedTask       bool   `json:"has_leased_task,omitempty"`
}

type PendingTaskDep struct {
	Input    string          `json:"input"`
	TaskName string          `json:"task_name"`
	Outcome  nex.TaskOutcome `json:"outcome"`
	Slot     string          `json:"slot"`
	OnSkip   string          `json:"on_skip,omitempty"` // "" (strict) | "continue" (unlocks if upstream is skipped/cancelled/superseded/bypassed)
}

func (d *PendingTaskDep) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) > 0 && trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		d.TaskName = strings.TrimSpace(s)
		return nil
	}
	type alias PendingTaskDep
	var tmp alias
	if err := json.Unmarshal(trimmed, &tmp); err != nil {
		return err
	}
	*d = PendingTaskDep(tmp)
	return nil
}

type TaskGateDepSpec struct {
	GateID        string          `json:"gate_id"`
	RequiredPhase nex.AccordPhase `json:"required_phase"`
	OptionID      string          `json:"option_id,omitempty"`
}

type ContextRef struct {
	TaskName     string `json:"task_name,omitempty"`
	Slot         string `json:"slot,omitempty"`
	BlackboardID string `json:"blackboard_id,omitempty"`
	Note         string `json:"note,omitempty"`
}

type ReviewRecord struct {
	ModelGuide policy.Advice `json:"model_guide,omitzero"`
	// Pointer-containing fields first.
	Witness             string                    `json:"witness"`
	WitnessID           string                    `json:"witness_id"`
	Assessment          string                    `json:"assessment"`
	AssessmentHash      string                    `json:"assessment_hash"`
	ChallengeAssessment string                    `json:"challenge_assessment,omitempty"`
	Attestation         *nex.ExecutionAttestation `json:"attestation,omitempty"`
	ReviewSeverity      nex.ReviewSeverity        `json:"review_severity,omitempty"`
	ModelFamily         string                    `json:"model_family,omitempty"`
	ChallengeDigest     string                    `json:"challenge_digest,omitempty"`
	SlotID              string                    `json:"slot_id,omitempty"`
	SlotVerdictDigest   string                    `json:"slot_verdict_digest,omitempty"`
	ReceiptHash         string                    `json:"receipt_hash"`
	Timestamp           time.Time                 `json:"timestamp"`
	// Pointer-free scalar tail.
	AssignmentEpoch uint64  `json:"assignment_epoch,omitempty"`
	ReviewScore     float64 `json:"review_score,omitempty"`
	ProtocolVersion int     `json:"protocol_version,omitempty"`
	Dissent         bool    `json:"dissent"`
}

// ReviewSlotAssignmentRef maps one logical review slot (e.g. "slot-1") to its
// current assigned member, epoch, and historical transitions for durable recovery.
type ReviewSlotAssignmentRef struct {
	SlotID               string `json:"slot_id"`
	CurrentMember        string `json:"current_member"`
	CurrentPrincipalID   string `json:"current_principal_id"`
	CurrentEpoch         uint64 `json:"current_epoch"`
	CurrentAssignmentDig string `json:"current_assignment_digest"`
	RequiredModelFamily  string `json:"required_model_family,omitempty"`
	PinnedPrincipalID    string `json:"pinned_principal_id,omitempty"`
	GuidedPin            bool   `json:"guided_pin,omitempty"`
}

// ReviewSlotVerdictRef persists the exact canonical ReviewSlotVerdict JSON bytes
// recorded for a slot so sibling replacement NEVER alters its bytes or digest.
type ReviewSlotVerdictRef struct {
	SlotID          string `json:"slot_id"`
	MemberName      string `json:"member_name"`
	PrincipalID     string `json:"principal_id"`
	AssignmentEpoch uint64 `json:"assignment_epoch"`
	VerdictDigest   string `json:"verdict_digest"`
	CanonicalJSON   []byte `json:"canonical_json"`
	Approve         bool   `json:"approve"`
	LateAudit       bool   `json:"late_audit,omitempty"`
}

// ReviewSlotTaskState persists Nexum P2A review-slot state for one task report
// generation so restart recovery reconstructs ReviewSlotSession byte-identically.
type ReviewSlotTaskState struct {
	SubjectDigest         string                    `json:"subject_digest"`
	SubjectCanonicalJSON  []byte                    `json:"subject_canonical_json"`
	AuthorityPub          nex.Public                `json:"authority_pub"`
	StageID               string                    `json:"stage_id"`
	SelectedReportDigest  string                    `json:"selected_report_digest"`
	Slots                 []ReviewSlotAssignmentRef `json:"slots,omitempty"`
	TransitionHistoryJSON [][]byte                  `json:"transition_history_json,omitempty"`
	MemberByPrincipalID   map[string]string         `json:"member_by_principal_id,omitempty"`
	CountedVerdicts       []ReviewSlotVerdictRef    `json:"counted_verdicts,omitempty"`
	LateAuditVerdicts     []ReviewSlotVerdictRef    `json:"late_audit_verdicts,omitempty"`
	SafetyHoldReason      string                    `json:"safety_hold_reason,omitempty"`
	SettlementDigest      string                    `json:"settlement_digest,omitempty"`
	SettlementArtifactDig string                    `json:"settlement_artifact_digest,omitempty"`
	SafetyHold            bool                      `json:"safety_hold,omitempty"`
}

type WitnessReviewRecord = ReviewRecord

// VerificationInstructions tells the assignee how to submit evidence for a
// method-bound task. Plain tasks retain their existing prompts.
func (t *TaskRecord) VerificationInstructions() string {
	switch {
	case t.ReproductionSHA256 != "":
		return " Use exactly sha256:<owner digest> as content for Testis policy " + t.ReproductionSHA256 + ". Reporting publishes the verified binary and reproduction proof to this swarm."
	case t.AggregationSHA256 != "":
		return " Submit the complete approved Concordia input JSON as content for policy " + t.AggregationSHA256 + ". Reporting publishes the aggregate and signed summaries to this swarm."
	case t.CounterexampleSHA256 != "":
		return " Submit the complete signed Instantia evidence JSON as content for claim " + t.CounterexampleSHA256 + ". The installed calendar runner must find no counterexample in the approved suite. Reporting shares the proof and result with this swarm."
	default:
		return ""
	}
}

type TaskRecord struct {
	// Pointer-containing fields first (strings, slices, maps, pointers, time.Time).
	ModelGuide                 policy.Advice              `json:"model_guide,omitzero"`
	ClaimModelSHA256           string                     `json:"claim_model_sha256,omitempty"`
	Name                       string                     `json:"name"`
	Purpose                    string                     `json:"purpose"`
	AcceptanceCriteria         string                     `json:"acceptance_criteria"`
	ReproductionSHA256         string                     `json:"reproduction_sha256,omitempty"`
	AggregationSHA256          string                     `json:"aggregation_sha256,omitempty"`
	CounterexampleSHA256       string                     `json:"counterexample_sha256,omitempty"`
	Scope                      string                     `json:"scope"`
	CostTier                   string                     `json:"cost_tier,omitempty"`
	RequiredAgent              string                     `json:"required_agent,omitempty"`
	CapabilityTags             []string                   `json:"capability_tags,omitempty"`
	OwnedPaths                 []string                   `json:"owned_paths,omitempty"`
	ReadPaths                  []string                   `json:"read_paths,omitempty"`
	DelegatedChildSwarmID      string                     `json:"delegated_child_swarm_id,omitempty"`
	ChildSwarmIDs              []string                   `json:"child_swarm_ids,omitempty"`
	ChildRollupDigests         []string                   `json:"child_rollup_digests,omitempty"`
	PendingReclaim             *PendingReclaimSpec        `json:"pending_reclaim,omitempty"`
	Outputs                    []string                   `json:"outputs"`
	FailureOutputs             []string                   `json:"failure_outputs"`
	PendingDeps                []PendingTaskDep           `json:"pending_deps,omitempty"`
	PinnedDeps                 []nex.TaskDependency       `json:"pinned_deps,omitempty"`
	ContextRefs                []ContextRef               `json:"context_refs,omitempty"`
	GateDeps                   []TaskGateDepSpec          `json:"gate_deps,omitempty"`
	RequiredWitnesses          []string                   `json:"required_witnesses,omitempty"`
	DissentPolicy              string                     `json:"dissent_policy"`
	Status                     string                     `json:"status"`
	Outcome                    nex.TaskOutcome            `json:"outcome,omitempty"`
	Assignee                   string                     `json:"assignee,omitempty"`
	TaskID                     string                     `json:"task_id,omitempty"`
	ProtocolID                 string                     `json:"protocol_id,omitempty"`
	ProtocolHead               string                     `json:"protocol_head,omitempty"`
	Lease                      *nex.TaskLease             `json:"lease,omitempty"`
	ReportHash                 string                     `json:"report_hash,omitempty"`
	ReportOutcome              nex.WorkOutcome            `json:"report_outcome,omitempty"`
	ReportSummary              string                     `json:"report_summary,omitempty"`
	ReportAttestation          *nex.ExecutionAttestation  `json:"report_attestation,omitempty"`
	ReportedAt                 *time.Time                 `json:"reported_at,omitempty"`
	ClaimedAt                  *time.Time                 `json:"claimed_at,omitempty"`
	FirstReadyAt               *time.Time                 `json:"first_ready_at,omitempty"`
	PhaseEnteredAt             *time.Time                 `json:"phase_entered_at,omitempty"`
	PhaseDurationsMs           map[string]int64           `json:"phase_durations_ms,omitempty"`
	Artifacts                  map[string]nex.ArtifactRef `json:"artifacts,omitempty"`
	Reviews                    []ReviewRecord             `json:"reviews,omitempty"`
	PriorSplitCalibration      string                     `json:"prior_split_calibration,omitempty"`
	PriorSplitApprovers        []string                   `json:"prior_split_approvers,omitempty"`
	ResolutionOutcome          string                     `json:"resolution_outcome,omitempty"`
	ResolutionDisposition      string                     `json:"resolution_disposition,omitempty"`
	ResolutionReason           string                     `json:"resolution_reason,omitempty"`
	SuccessorSpecs             []string                   `json:"successor_specs,omitempty"`
	MissingObligations         []string                   `json:"missing_obligations,omitempty"`
	Result                     *nex.TaskResult            `json:"result,omitempty"`
	ResultHash                 string                     `json:"result_hash,omitempty"`
	StreamingRootDigest        string                     `json:"streaming_root_digest,omitempty"`
	SpeculativeGroup           string                     `json:"speculative_group,omitempty"`
	SpeculativeAttemptID       string                     `json:"speculative_attempt_id,omitempty"`
	CausalStageID              string                     `json:"causal_stage_id,omitempty"`
	SupersededBy               []string                   `json:"superseded_by,omitempty"`
	SupersededFrom             string                     `json:"superseded_from,omitempty"`
	BypassedByTask             string                     `json:"bypassed_by_task,omitempty"`
	BypassedByGate             string                     `json:"bypassed_by_gate,omitempty"`
	HoldReason                 string                     `json:"hold_reason,omitempty"`
	PreHoldStatus              string                     `json:"pre_hold_status,omitempty"`
	PriorTaskIDs               []string                   `json:"prior_task_ids,omitempty"`
	LifecycleReceipt           *TaskLifecycleReceipt      `json:"lifecycle_receipt,omitempty"`
	ReviewSubjectDigest        string                     `json:"review_subject_digest,omitempty"`
	ReviewSlotSettlementDigest string                     `json:"review_slot_settlement_digest,omitempty"`
	ReviewSlotState            *ReviewSlotTaskState       `json:"review_slot_state,omitempty"`
	RecheckTargetClaimID       string                     `json:"recheck_target_claim_id,omitempty"`
	RecheckRepairKey           string                     `json:"recheck_repair_key,omitempty"`
	CreatedAt                  time.Time                  `json:"created_at"`
	UpdatedAt                  time.Time                  `json:"updated_at"`

	// Pointer-free scalar tail (8-byte aligned then 1-byte bools; zero GC scan overhead).
	Generation            uint64 `json:"generation"`
	AttemptHeight         uint64 `json:"attempt_height,omitempty"`
	WorkByHeight          uint64 `json:"work_by_height,omitempty"`
	ReturnByHeight        uint64 `json:"return_by_height,omitempty"`
	PriorSplitGeneration  uint64 `json:"prior_split_generation,omitempty"`
	EpochHeight           uint64 `json:"epoch_height,omitempty"`
	ChallengeCount        int    `json:"challenge_count,omitempty"`
	InfraRetryCount       int    `json:"infra_retry_count,omitempty"`
	CodeReworkCount       int    `json:"code_rework_count,omitempty"`
	ProtocolVersion       int    `json:"protocol_version,omitempty"`
	StreamingChunks       int    `json:"streaming_chunks,omitempty"`
	SpecRevision          int    `json:"spec_revision,omitempty"`
	GraphDifficultyPrior  int    `json:"graph_difficulty_prior,omitempty"`
	HeavyCompute          bool   `json:"heavy_compute,omitempty"`
	HeavyComputeExplicit  bool   `json:"heavy_compute_explicit,omitempty"`
	ReadOnly              bool   `json:"read_only,omitempty"`
	DissentPolicyExplicit bool   `json:"dissent_policy_explicit,omitempty"`
	PlanRegistered        bool   `json:"plan_registered"`
	SpeculativeWinner     bool   `json:"speculative_winner,omitempty"`
	WitnessWakeSkipped    bool   `json:"witness_wake_skipped,omitempty"` // current infra failed_safely report did not wake witnesses (cleared on claim)
	FinalReheatGranted    bool   `json:"final_reheat_granted,omitempty"`
	ReportModelStable     bool   `json:"report_model_stable,omitempty"` // Only reports from one unchanged lease model may inform tuning.
}

// TaskLifecycleReceipt is a coordinator-signed Ed25519 audit record emitted on
// skip, cancel, supersede, and bypass lifecycle transitions.
type TaskLifecycleReceipt struct {
	Version        int        `json:"version"`
	SwarmID        string     `json:"swarm_id"`
	TaskName       string     `json:"task_name"`
	TaskID         string     `json:"task_id,omitempty"`
	FromStatus     string     `json:"from_status"`
	ToStatus       string     `json:"to_status"` // skipped | cancelled | superseded | bypassed
	Reason         string     `json:"reason,omitempty"`
	SupersededBy   []string   `json:"superseded_by,omitempty"`
	BypassedByTask string     `json:"bypassed_by_task,omitempty"`
	BypassedByGate string     `json:"bypassed_by_gate,omitempty"`
	Actor          string     `json:"actor"`
	AuthorityPubID string     `json:"authority_pub_id"`
	AuthorityPub   nex.Public `json:"authority_pub"`
	Timestamp      time.Time  `json:"timestamp"`
	Signature      string     `json:"signature"` // hex Ed25519 over unsigned payload under TaskLifecycleReceiptDomain
}

// EffectiveTaskStats captures unified lineage-aware task progress counts and buckets.
type EffectiveTaskStats struct {
	TotalTasks     int               `json:"total_tasks"`
	EffectiveTotal int               `json:"effective_total"`
	Accepted       int               `json:"accepted"`
	Active         int               `json:"active"`
	Pending        int               `json:"pending"`
	Held           int               `json:"held,omitempty"`
	Blocked        int               `json:"blocked"`
	Failed         int               `json:"failed"`
	Skipped        int               `json:"skipped"` // skipped + cancelled + superseded + bypassed
	IssueCount     int               `json:"issue_count"`
	TaskBuckets    []string          `json:"task_buckets,omitempty"`     // active/effective tasks only (in TaskOrder)
	AllTaskBuckets map[string]string `json:"all_task_buckets,omitempty"` // per-task effective bucket
}

// OrphanTaskHint flags an unclaimed or waiting task whose non-empty owned_paths
// are 100% covered by already-accepted sibling tasks in the same swarm.
type OrphanTaskHint struct {
	TaskName       string   `json:"task_name"`
	Status         string   `json:"status"`
	CoveredByTasks []string `json:"covered_by_tasks"`
	CoveredPaths   []string `json:"covered_paths"`
}

type AccordOptionSpec struct {
	ID                      string   `json:"id"`
	Title                   string   `json:"title"`
	Disposition             string   `json:"disposition,omitempty"`
	RequireEvidenceTasks    []string `json:"require_evidence_tasks,omitempty"`
	RequireAccepted         bool     `json:"require_accepted,omitempty"`
	RequireNoWitnessDissent bool     `json:"require_no_witness_dissent,omitempty"`
	ExtraMandatoryRoles     []string `json:"extra_mandatory_roles,omitempty"`
}

type AccordBallotRecord struct {
	Voter       string    `json:"voter"`
	Sealed      bool      `json:"sealed"`
	OptionID    string    `json:"option_id,omitempty"`
	Position    string    `json:"position,omitempty"`
	Rationale   string    `json:"rationale,omitempty"`
	Finalized   bool      `json:"finalized,omitempty"`
	ReceiptHash string    `json:"receipt_hash"`
	Timestamp   time.Time `json:"timestamp"`
}

type AccordProposalPolicy struct {
	RequireClose           bool                    `json:"require_close,omitempty"`
	MinProposals           int                     `json:"min_proposals,omitempty"`
	Deadline               time.Time               `json:"deadline,omitempty"`
	GenesisOptions         int                     `json:"genesis_options,omitempty"`
	Closed                 bool                    `json:"closed,omitempty"`
	FreezePhase            nex.TwoPhaseAccordPhase `json:"freeze_phase,omitempty"`
	FreezeCommitmentDigest string                  `json:"freeze_commitment_digest,omitempty"`
	ThresholdT             int                     `json:"threshold_t,omitempty"`
	ThresholdN             int                     `json:"threshold_n,omitempty"`
}

type AccordVetoRecord struct {
	Voter       string    `json:"voter"`
	OptionID    string    `json:"option_id"`
	Reason      string    `json:"reason"`
	EvidenceIDs []string  `json:"evidence_ids,omitempty"`
	ReceiptHash string    `json:"receipt_hash"`
	Timestamp   time.Time `json:"timestamp"`
}

type ReleasedRationale struct {
	Author        string `json:"author,omitempty"`
	Text          string `json:"text"`
	RationaleHash string `json:"rationale_hash,omitempty"`
	Salt          string `json:"salt,omitempty"`
	Verified      bool   `json:"verified"`
}

type ResourceUse struct {
	Resource string `json:"resource,omitempty"`
	Used     uint64 `json:"used"`
}

type CustodyProviderIdentity struct {
	ID       string `json:"id"`
	Revision string `json:"revision"`
	Profile  string `json:"profile"`
}

type CustodyGatePin struct {
	RuntimeMode    string                  `json:"runtime_mode"`
	CustodyABI     string                  `json:"custody_abi"`
	CustodyProfile string                  `json:"custody_profile"`
	SourceSHA256   string                  `json:"source_sha256"`
	Privacy        nex.BallotPrivacy       `json:"privacy"`
	LocalCustody   bool                    `json:"local_custody"`
	Provider       CustodyProviderIdentity `json:"provider,omitempty"`
}

type AccordOutcome struct {
	Phase                 nex.AccordPhase            `json:"phase"`
	WinningOptionID       string                     `json:"winning_option_id,omitempty"`
	WinningBinding        *nex.OptionBinding         `json:"winning_binding,omitempty"`
	WinningCommitment     string                     `json:"winning_commitment,omitempty"`
	ParticipatingCount    uint64                     `json:"participating_count"`
	ParticipatingWeight   uint64                     `json:"participating_weight"`
	Tallies               []nex.OptionTally          `json:"tallies,omitempty"`
	WinningOptionDissents []nex.RecordedVote         `json:"winning_option_dissents,omitempty"`
	WinningOptionVetoes   []nex.RecordedVeto         `json:"winning_option_vetoes,omitempty"`
	EvidenceSummary       []nex.VerifiedEvidenceFact `json:"evidence_summary,omitempty"`
	DeadlockReason        nex.DeadlockReason         `json:"deadlock_reason,omitempty"`
	TiedOptionIDs         []string                   `json:"tied_option_ids,omitempty"`
	ResolvedAtHeight      uint64                     `json:"resolved_at_height,omitempty"`
	OutcomeHash           string                     `json:"outcome_hash,omitempty"`
	Head                  string                     `json:"head,omitempty"`
}

func (o *AccordOutcome) Hash() string {
	if o == nil {
		return ""
	}
	return nex.Hash(o)
}

type AccordRecord struct {
	// Pointer-containing fields first (strings, slices, maps, pointers, time.Time).
	GateID                           string                  `json:"gate_id"`
	AccordID                         string                  `json:"accord_id"`
	Purpose                          string                  `json:"purpose"`
	Domain                           string                  `json:"domain,omitempty"`
	SubcommitteeMembers              []string                `json:"subcommittee_members,omitempty"`
	DeriveFromTasks                  []string                `json:"derive_from_tasks,omitempty"`
	Privacy                          nex.BallotPrivacy       `json:"privacy"`
	BallotMode                       nex.BallotMode          `json:"ballot_mode"`
	GatePin                          *CustodyGatePin         `json:"gate_pin,omitempty"`
	ProposalPolicy                   *AccordProposalPolicy   `json:"proposal_policy,omitempty"`
	PolicyHash                       string                  `json:"policy_hash,omitempty"`
	PromotedFromGateID               string                  `json:"promoted_from_gate_id,omitempty"`
	PromotedFromAccordID             string                  `json:"promoted_from_accord_id,omitempty"`
	PromotedFromHead                 string                  `json:"promoted_from_head,omitempty"`
	PromotedFromOutcomeHash          string                  `json:"promoted_from_outcome_hash,omitempty"`
	Voters                           []string                `json:"voters"`
	Weights                          map[string]uint64       `json:"weights,omitempty"`
	VoterRoles                       map[string][]string     `json:"voter_roles,omitempty"`
	MandatoryRoles                   []nex.RoleRequirement   `json:"mandatory_roles,omitempty"`
	EvidenceTasks                    []string                `json:"evidence_tasks,omitempty"`
	EvidenceProtocols                []EvidenceProtocolSpec  `json:"evidence_protocols,omitempty"`
	SuccessorSpecs                   []nex.ProtocolSpecV3    `json:"successor_specs,omitempty"`
	Options                          []AccordOptionSpec      `json:"options"`
	GuardStatuses                    []nex.OptionGuardStatus `json:"guard_statuses,omitempty"`
	ActuatedResults                  []AccordActuationResult `json:"actuated_results,omitempty"`
	Phase                            nex.AccordPhase         `json:"phase"`
	Head                             string                  `json:"head"`
	Ballots                          []AccordBallotRecord    `json:"ballots,omitempty"`
	FinalizedVoters                  map[string]bool         `json:"finalized_voters,omitempty"`
	Vetoes                           []AccordVetoRecord      `json:"vetoes,omitempty"`
	ReleasedRationales               []ReleasedRationale     `json:"released_rationales,omitempty"`
	RationaleReleaseSuppressedReason string                  `json:"rationale_release_suppressed_reason,omitempty"`
	Outcome                          *AccordOutcome          `json:"outcome,omitempty"`
	GateResolution                   *nex.GateResolution     `json:"gate_resolution,omitempty"`
	ConsensusMode                    string                  `json:"consensus_mode,omitempty"`
	FreezePhase                      nex.TwoPhaseAccordPhase `json:"freeze_phase,omitempty"`
	FreezeCommitmentDigest           string                  `json:"freeze_commitment_digest,omitempty"`
	EpochHead                        string                  `json:"epoch_head,omitempty"`
	// Engine fallback selection metadata recorded on deadlocked Accords (does not
	// alter signed deadlocked tallies, AccordBundle, Outcome, or GateResolution).
	FallbackWinner string    `json:"fallback_winner,omitempty"`
	FallbackReason string    `json:"fallback_reason,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`

	// Pointer-free scalar tail (8-byte aligned then 1-byte bools; zero GC scan overhead).
	Height                 uint64 `json:"height"`
	ProposalByHeight       uint64 `json:"proposal_by_height,omitempty"`
	VoteByHeight           uint64 `json:"vote_by_height"`
	ResolveByHeight        uint64 `json:"resolve_by_height"`
	EpochHeight            uint64 `json:"epoch_height,omitempty"`
	TamperedRationales     int    `json:"tampered_rationales,omitempty"`
	ProtocolVersion        int    `json:"protocol_version,omitempty"`
	ThresholdT             int    `json:"threshold_t,omitempty"`
	ThresholdN             int    `json:"threshold_n,omitempty"`
	MinProposals           int    `json:"min_proposals,omitempty"`
	AllowProposals         bool   `json:"allow_proposals"`
	AllowVeto              bool   `json:"allow_veto"`
	AutoResolve            bool   `json:"auto_resolve"`
	RevealRationaleAuthors bool   `json:"reveal_rationale_authors,omitempty"`
	AutoActuateBinding     bool   `json:"auto_actuate_binding,omitempty"`
	AllowSuccessors        bool   `json:"allow_successors,omitempty"`
	SealedProofOK          bool   `json:"sealed_proof_ok,omitempty"`
}

type BoardEntry struct {
	// Pointer-containing fields first.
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
	ReceiptHash  string            `json:"receipt_hash,omitempty"`
	Digest       string            `json:"digest,omitempty"`
	Head         string            `json:"head,omitempty"`
	Meta         map[string]string `json:"meta,omitempty"`
	Timestamp    time.Time         `json:"timestamp"`
	// Pointer-free scalar tail.
	Seq     uint64 `json:"seq"`
	TTLHops int    `json:"ttl_hops,omitempty"`
}

type AttentionQuestionAnswer struct {
	SelectedOptionIDs []string `json:"selected_option_ids,omitempty"`
	WriteInResponse   string   `json:"write_in_response,omitempty"`
	QuestionIndex     int      `json:"question_index"`
	Skipped           bool     `json:"skipped,omitempty"`
}

type AttentionQuestion = lsclient.AskQuestionEntry

type AttentionEvent struct {
	// Revision binds an occurrence to its original action and enrollment.
	// Digests let the daemon replay an acknowledgement without storing answers
	// or client request IDs separately. They are not authorization credentials.
	Revision       string `json:"revision,omitempty"`
	RequestDigest  string `json:"request_digest,omitempty"`
	DecisionDigest string `json:"decision_digest,omitempty"`
	DecisionState  string `json:"decision_state,omitempty"`

	// Pointer-containing fields first.
	ID             string                      `json:"id"`
	Timestamp      time.Time                   `json:"timestamp"`
	MemberName     string                      `json:"member_name"`
	ConversationID string                      `json:"conversation_id"`
	TaskName       string                      `json:"task_name,omitempty"`
	GateID         string                      `json:"gate_id,omitempty"`
	Kind           string                      `json:"kind"`
	Summary        string                      `json:"summary"`
	Detail         string                      `json:"detail,omitempty"`
	Questions      []lsclient.AskQuestionEntry `json:"questions,omitempty"`
	TrajectoryID   string                      `json:"trajectory_id,omitempty"`
	// Pointer-free scalar tail.
	StepIndex uint32 `json:"step_index,omitempty"`
	Pending   bool   `json:"pending,omitempty"`
}

// DeliveryTarget records local presentation intent only. No endpoint address,
// payload, execution permission or signing material belongs in the snapshot.
type DeliveryTarget struct {
	Namespace           string `json:"namespace"`
	TargetSHA256        string `json:"target_sha256"`
	ExpectedInputSHA256 string `json:"expected_input_sha256,omitempty"`
	Required            bool   `json:"required"`
}

type SwarmSnapshot struct {
	// Pointer-containing fields first (strings, slices, maps, pointers, time.Time).
	SwarmID                string                    `json:"swarm_id"`
	Title                  string                    `json:"title"`
	GoalPurpose            string                    `json:"goal_purpose"`
	Constraints            string                    `json:"constraints,omitempty"`
	Status                 string                    `json:"status"`
	PermissionPolicy       string                    `json:"permission_policy"`
	PlacementPolicy        string                    `json:"placement_policy,omitempty"`
	EscalationLadder       []string                  `json:"escalation_ladder,omitempty"`
	AnnealingMode          string                    `json:"annealing_mode,omitempty"`
	DefaultWitnessStrategy string                    `json:"default_witness_strategy,omitempty"`
	PathLeaseMode          string                    `json:"path_lease_mode,omitempty"`
	ConstitutionalL0       string                    `json:"constitutional_l0,omitempty"`
	ConstitutionalL0Hash   string                    `json:"constitutional_l0_hash,omitempty"`
	SteeringDirectives     []PersistedSteerDirective `json:"steering_directives,omitempty"`
	Lineage                *SwarmLineage             `json:"lineage,omitempty"`
	Recursion              *RecursionPolicy          `json:"recursion,omitempty"`
	Budget                 *TreeBudget               `json:"budget,omitempty"`
	AutoPausePolicy        *AutoPausePolicy          `json:"auto_pause_policy,omitempty"`
	DynamicModelPolicy     *DynamicModelPolicy       `json:"dynamic_model_policy,omitempty"`
	PruneReason            string                    `json:"prune_reason,omitempty"`
	PruneDisposition       string                    `json:"prune_disposition,omitempty"`
	PrunedAt               *time.Time                `json:"pruned_at,omitempty"`
	WorkspaceURIs          []string                  `json:"workspace_uris,omitempty"`
	DeliveryTargets        []DeliveryTarget          `json:"delivery_targets,omitempty"`
	Planner                string                    `json:"planner,omitempty"`
	CoordinatorConvID      string                    `json:"coordinator_conversation_id"`
	SupervisorConvID       string                    `json:"supervisor_conversation_id,omitempty"`
	NexumGoalID            string                    `json:"nexum_goal_id"`
	NexumPlanHead          string                    `json:"nexum_plan_head"`
	Members                map[string]*MemberRecord  `json:"members"`
	Tasks                  map[string]*TaskRecord    `json:"tasks"`
	TaskOrder              []string                  `json:"task_order,omitempty"`
	Accords                map[string]*AccordRecord  `json:"accords,omitempty"`
	AccordOrder            []string                  `json:"accord_order,omitempty"`
	SeededBlackboard       []BlackboardEntry         `json:"seeded_blackboard,omitempty"`
	Attention              []AttentionEvent          `json:"attention,omitempty"`
	RuntimeMetrics         *SwarmRuntimeMetrics      `json:"runtime_metrics,omitempty"`
	MetricOutcome          *MetricRootOutcome        `json:"metric_root_outcome,omitempty"`
	GoalStoreMode          string                    `json:"goal_store_mode,omitempty"`
	ConsensusMode          string                    `json:"consensus_mode,omitempty"`
	EpochHead              string                    `json:"epoch_head,omitempty"`
	StateRoot              string                    `json:"state_root,omitempty"`
	CreatedAt              time.Time                 `json:"created_at"`
	UpdatedAt              time.Time                 `json:"updated_at"`

	// Pointer-free scalar tail (8-byte aligned then 1-byte bools; zero GC scan overhead).
	SteeringEpoch            uint64 `json:"steering_epoch,omitempty"`
	Height                   uint64 `json:"height"`
	BoardSeq                 uint64 `json:"board_seq"`
	EpochHeight              uint64 `json:"epoch_height,omitempty"`
	MaxAutoRework            int    `json:"max_auto_rework,omitempty"`
	InfraRetryBudget         int    `json:"infra_retry_budget,omitempty"`
	WTUOffloadCtxTokens      int    `json:"wtu_offload_ctx_tokens,omitempty"`
	DefaultWitnessCount      int    `json:"default_witness_count,omitempty"`
	RefinementPasses         int    `json:"refinement_passes,omitempty"`
	AllowPrefixStealAfterSec int    `json:"allow_prefix_steal_after_sec,omitempty"`
	ProtocolVersion          int    `json:"protocol_version,omitempty"`
	ThresholdT               int    `json:"threshold_t,omitempty"`
	ThresholdN               int    `json:"threshold_n,omitempty"`
	AutoSettle               bool   `json:"auto_settle,omitempty"`
	AutoDispatch             bool   `json:"auto_dispatch,omitempty"`
	AutoDispatchExplicit     bool   `json:"auto_dispatch_explicit,omitempty"`
	AutoEscalate             bool   `json:"auto_escalate,omitempty"`
	AutoDepthDecay           bool   `json:"auto_depth_decay,omitempty"`
	RequireStrictCrossFamily bool   `json:"require_strict_cross_family,omitempty"`
	GuidedReview             bool   `json:"guided_review,omitempty"`
	RefinePlan               bool   `json:"refine_plan,omitempty"`
	Archived                 bool   `json:"archived,omitempty"`
	Paused                   bool   `json:"paused,omitempty"`
}

type SwarmRuntimeMetrics struct {
	PeakConcurrentWorking int        `json:"peak_concurrent_working,omitempty"`
	PeakConcurrentWaiting int        `json:"peak_concurrent_waiting,omitempty"`
	PeakTotalMembers      int        `json:"peak_total_members,omitempty"`
	WorkingMemberMs       int64      `json:"working_member_ms,omitempty"`
	WaitingMemberMs       int64      `json:"waiting_member_ms,omitempty"`
	LastSampleAt          *time.Time `json:"last_sample_at,omitempty"`
}

// MetricRootOutcome holds the frozen, numeric-only outcome projection persisted
// atomically with terminal root metadata when local metrics history is opted in.
// Presence (Version == 1) is the durable eligibility evidence for recovery.
type MetricRootOutcome struct {
	Version  int       `json:"version"`
	EndMS    int64     `json:"end_ms"`
	Tasks    uint64    `json:"tasks"`
	Accepted uint64    `json:"accepted"`
	Elapsed  [4]uint64 `json:"elapsed"`
	Rework   [4]uint64 `json:"rework"`
}

// AutoPausePolicy defines opt-in deterministic circuit-breaker thresholds checked
// atomically in autoDispatchUnlockedLocked (zero-value fields disable each check).
type AutoPausePolicy struct {
	MaxFailedTasks           int     `json:"max_failed_tasks,omitempty"`
	MaxIssueRatio            float64 `json:"max_issue_ratio,omitempty"`
	PauseOnTamperedRationale bool    `json:"pause_on_tampered_rationale,omitempty"`
}

// DynamicModelPolicy configures bounded dynamic thinking-effort and model-tier
// tapering with deterministic A/B arm assignment and confidence/cooldown gates.
// Pointer-containing fields are grouped first so Go's GC skips the scalar tail.
type DynamicModelPolicy struct {
	// Pointer-containing fields first.
	Mode         string `json:"mode,omitempty"`
	ExperimentID string `json:"experiment_id,omitempty"`

	// Pointer-free scalar tail (float64/int first, 1-byte bools last; zero GC scan overhead).
	MinConfThinking             float64 `json:"min_conf_thinking,omitempty"`
	MinConfModel                float64 `json:"min_conf_model,omitempty"`
	MinConfEscalate             float64 `json:"min_conf_escalate,omitempty"`
	MinModelCallsBeforeTaper    int     `json:"min_model_calls_before_taper,omitempty"`
	MinStepsBeforeTaper         int     `json:"min_steps_before_taper,omitempty"`
	CheckIntervalCalls          int     `json:"check_interval_calls,omitempty"`
	CheckIntervalSteps          int     `json:"check_interval_steps,omitempty"`
	SwitchCooldownSec           int     `json:"switch_cooldown_sec,omitempty"`
	MaxSwitchesPerGen           int     `json:"max_switches_per_gen,omitempty"`
	SyncDecisionTimeoutMs       int     `json:"sync_decision_timeout_ms,omitempty"`
	TreatmentPct                int     `json:"treatment_pct,omitempty"`
	SafeStepGate                bool    `json:"safe_step_gate,omitempty"`
	StartRoutingEnabled         bool    `json:"start_routing_enabled,omitempty"`
	GraphPropagationEnabled     bool    `json:"graph_propagation_enabled,omitempty"`
	AllowLiteTail               bool    `json:"allow_lite_tail,omitempty"`
	ParentMidTaskComlinkEnabled bool    `json:"parent_mid_task_comlink_enabled,omitempty"`
	CacheBreakEvenGate          bool    `json:"cache_break_even_gate,omitempty"`
	SingleJumpOnCacheBust       bool    `json:"single_jump_on_cache_bust,omitempty"`
	CrossTierEscalation         bool    `json:"cross_tier_escalation,omitempty"`
	EscalationAllRoles          bool    `json:"escalation_all_roles,omitempty"`
}

type ProofVerificationItem struct {
	Kind                   string                               `json:"kind"`
	Name                   string                               `json:"name"`
	ID                     string                               `json:"id"`
	Head                   string                               `json:"head"`
	Outcome                string                               `json:"outcome"`
	Verified               bool                                 `json:"verified"`
	Artifacts              int                                  `json:"artifacts_verified,omitempty"`
	Sealed                 bool                                 `json:"sealed,omitempty"`
	ProtocolVersion        int                                  `json:"protocol_version,omitempty"`
	ReviewSeverity         nex.ReviewSeverity                   `json:"review_severity,omitempty"`
	ReviewScore            float64                              `json:"review_score,omitempty"`
	EpochHeight            uint64                               `json:"epoch_height,omitempty"`
	Anchored               bool                                 `json:"anchored,omitempty"`
	Attestations           map[string]*nex.ExecutionAttestation `json:"attestations,omitempty"`
	FallbackWinner         string                               `json:"fallback_winner,omitempty"`
	FallbackReason         string                               `json:"fallback_reason,omitempty"`
	EngineFallbackNonTally bool                                 `json:"engine_fallback_non_tally,omitempty"`
	Error                  string                               `json:"error,omitempty"`
	ExportJSON             string                               `json:"export_json,omitempty"`
}

type SwarmProofReport struct {
	SwarmID              string                  `json:"swarm_id"`
	GoalID               string                  `json:"goal_id"`
	PlanHead             string                  `json:"plan_head"`
	ProtocolVersion      int                     `json:"protocol_version,omitempty"`
	GoalStoreMode        string                  `json:"goal_store_mode,omitempty"`
	ConsensusMode        string                  `json:"consensus_mode,omitempty"`
	GoalPlanVerified     bool                    `json:"goal_plan_verified"`
	CausalSoDVerified    bool                    `json:"causal_sod_verified,omitempty"`
	EpochChainVerified   bool                    `json:"epoch_chain_verified,omitempty"`
	EpochHeight          uint64                  `json:"epoch_height,omitempty"`
	EpochHead            string                  `json:"epoch_head,omitempty"`
	StateRoot            string                  `json:"state_root,omitempty"`
	ShardCount           int                     `json:"shard_count,omitempty"`
	DelegationVerified   bool                    `json:"delegation_verified,omitempty"`
	CrossTreeIndependent bool                    `json:"cross_tree_independent,omitempty"`
	AllVerified          bool                    `json:"all_verified"`
	TotalChecked         int                     `json:"total_checked"`
	Items                []ProofVerificationItem `json:"items"`
	Children             []*SwarmProofReport     `json:"children,omitempty"`
	VerifiedAtUTC        time.Time               `json:"verified_at_utc"`
}

type TaskRef struct {
	SwarmID  string `json:"swarm_id"`
	TaskName string `json:"task_name"`
}

type PendingReclaimSpec struct {
	Caller    string    `json:"caller"`
	Assignee  string    `json:"assignee"`
	Witnesses []string  `json:"witnesses,omitempty"`
	Reason    string    `json:"reason,omitempty"`
	QueuedAt  time.Time `json:"queued_at,omitempty"`
}

type SwarmLineage struct {
	RootSwarmID         string                  `json:"root_swarm_id,omitempty"`
	ParentSwarmID       string                  `json:"parent_swarm_id,omitempty"`
	ParentTaskName      string                  `json:"parent_task_name,omitempty"`
	ParentTaskID        string                  `json:"parent_task_id,omitempty"`
	ParentGeneration    uint64                  `json:"parent_generation,omitempty"`
	ParentMember        string                  `json:"parent_member,omitempty"`
	ParentCoordinatorID string                  `json:"parent_coordinator_pub_id,omitempty"`
	ParentCoordConvID   string                  `json:"parent_coordinator_conv_id,omitempty"`
	VerifierPoolSwarmID string                  `json:"verifier_pool_swarm_id,omitempty"`
	AncestorTasks       []TaskRef               `json:"ancestor_tasks,omitempty"`
	AncestorWitnessIDs  []string                `json:"ancestor_witness_conv_ids,omitempty"`
	Depth               int                     `json:"depth,omitempty"`
	PathEnvelope        []string                `json:"path_envelope,omitempty"`
	ParentLease         *nex.ParentLeaseRef     `json:"parent_lease,omitempty"`
	SubLeaseEnvelope    *nex.AttenuatedEnvelope `json:"sublease_envelope,omitempty"`
	DelegationGrant     *DelegationGrant        `json:"delegation_grant,omitempty"`
	DelegationGrantHash string                  `json:"delegation_grant_hash,omitempty"`
	GrantChain          []DelegationGrant       `json:"grant_chain,omitempty"`
	LineageConvIDs      []string                `json:"lineage_conv_ids,omitempty"`
	ChildSwarmIDs       []string                `json:"child_swarm_ids,omitempty"`
	RemoteParentPeer    string                  `json:"remote_parent_peer,omitempty"`
	LastActivityAt      time.Time               `json:"last_activity_at,omitempty"`
}

type DelegationGrant struct {
	Version            int             `json:"version"`
	Nonce              string          `json:"nonce"`
	RootSwarmID        string          `json:"root_swarm_id"`
	ParentSwarmID      string          `json:"parent_swarm_id"`
	ParentGoalID       string          `json:"parent_goal_id"`
	ParentTaskID       string          `json:"parent_task_id"`
	ParentGeneration   uint64          `json:"parent_generation"`
	ParentAuthority    string          `json:"parent_authority_pub_id"`
	ParentAuthorityPub nex.Public      `json:"parent_authority_pub"`
	DelegatePubID      string          `json:"delegate_pub_id"`
	ChildSwarmID       string          `json:"child_swarm_id"`
	Depth              int             `json:"depth"`
	RemoteMemberQuota  int             `json:"remote_member_quota,omitempty"`
	PathEnvelope       []string        `json:"path_envelope,omitempty"`
	Policy             RecursionPolicy `json:"policy"`
	Budget             TreeBudget      `json:"budget"`
	IssuedAtUTC        string          `json:"issued_at_utc"`
	ExpiresAtUTC       string          `json:"expires_at_utc,omitempty"`
	SignatureHex       string          `json:"signature_hex"`
}

type RecursionPolicy struct {
	MaxDepth             int    `json:"max_depth"`
	MaxChildrenPerNode   int    `json:"max_children_per_node"`
	MaxActiveSwarms      int    `json:"max_active_swarms"`
	MaxTreeMembers       int    `json:"max_tree_members"`
	MaxConcurrentActive  int    `json:"max_concurrent_active"`
	MaxCostTierRank      int    `json:"max_cost_tier_rank,omitempty"`
	IdleTTLSeconds       int    `json:"idle_ttl_seconds,omitempty"`
	TTLSeconds           int    `json:"ttl_seconds,omitempty"`
	DefaultChildShareBps uint16 `json:"default_child_share_bps,omitempty"`
	AllowParallelBranch  bool   `json:"allow_parallel_branches,omitempty"`
}

type TreeBudget struct {
	// Pointer-containing fields first.
	LedgerReceiptHead string `json:"ledger_receipt_head,omitempty"`
	LedgerStateRoot   string `json:"ledger_state_root,omitempty"`
	DeadlineAtUTC     string `json:"deadline_at_utc,omitempty"`
	// Pointer-free scalar tail.
	MaxTokens         uint64 `json:"max_tokens,omitempty"`
	UsedTokens        uint64 `json:"used_tokens,omitempty"`
	MaxWeightedUnits  uint64 `json:"max_weighted_units,omitempty"`
	UsedWeightedUnits uint64 `json:"used_weighted_units,omitempty"`
	BaselineTokens    uint64 `json:"baseline_tokens,omitempty"`
	OptionalCapTokens uint64 `json:"optional_cap_tokens,omitempty"`
	OptionalCapUnits  uint64 `json:"optional_cap_units,omitempty"`
	AllocatedTokens   uint64 `json:"allocated_tokens,omitempty"`
	LedgerSeq         uint64 `json:"ledger_seq,omitempty"`
	IdleTTLSeconds    int    `json:"idle_ttl_seconds,omitempty"`
	Warned80          bool   `json:"warned_80,omitempty"`
}

type RollupHandoffRef struct {
	TaskName      string          `json:"task_name"`
	TaskID        string          `json:"task_id"`
	ProtocolID    string          `json:"protocol_id"`
	Generation    uint64          `json:"generation"`
	Head          string          `json:"head"`
	Outcome       nex.TaskOutcome `json:"outcome"`
	ResultHash    string          `json:"result_hash"`
	WorkerPubID   string          `json:"worker_pub_id,omitempty"`
	WitnessPubIDs []string        `json:"witness_pub_ids,omitempty"`
}

type RollupAccordRef struct {
	GateID          string          `json:"gate_id"`
	AccordID        string          `json:"accord_id"`
	Head            string          `json:"head"`
	Phase           nex.AccordPhase `json:"phase"`
	WinningOptionID string          `json:"winning_option_id,omitempty"`
	Sealed          bool            `json:"sealed,omitempty"`
}

type ChildRollupRef struct {
	ChildSwarmID            string      `json:"child_swarm_id"`
	ChildGoalID             string      `json:"child_goal_id"`
	ChildPlanHead           string      `json:"child_plan_head"`
	ChildStatus             string      `json:"child_status"`
	RollupArtifactSHA256    string      `json:"rollup_artifact_sha256"`
	RemoteProofBundleSHA256 string      `json:"remote_proof_bundle_sha256,omitempty"`
	LeafCount               int         `json:"leaf_count"`
	ResourceTotals          ResourceUse `json:"resource_totals"`
}

type ChildSwarmProofRollup struct {
	Version                         int                `json:"version"`
	ParentSwarmID                   string             `json:"parent_swarm_id"`
	ParentTaskName                  string             `json:"parent_task_name"`
	ParentTaskID                    string             `json:"parent_task_id"`
	ParentGeneration                uint64             `json:"parent_generation"`
	DelegationGrantHash             string             `json:"delegation_grant_hash"`
	ChildSwarmID                    string             `json:"child_swarm_id"`
	ChildGoalID                     string             `json:"child_goal_id"`
	ChildPlanHead                   string             `json:"child_plan_head"`
	ChildStatus                     string             `json:"child_status"`
	DirectLeafHandoffs              []RollupHandoffRef `json:"direct_leaf_handoffs"`
	DirectChildRollups              []ChildRollupRef   `json:"direct_child_rollups,omitempty"`
	AccordBundles                   []RollupAccordRef  `json:"accord_bundles,omitempty"`
	DescendantWorkerPubIDs          []string           `json:"descendant_worker_pub_ids,omitempty"`
	DescendantWorkersArtifactSHA256 string             `json:"descendant_workers_artifact_sha256,omitempty"`
	DescendantWorkersEncoding       string             `json:"descendant_workers_encoding,omitempty"`
	DescendantWorkerConvIDs         []string           `json:"descendant_worker_conv_ids"`
	DescendantWorkersDigest         string             `json:"descendant_workers_digest"`
	DescendantWorkerCount           int                `json:"descendant_worker_count"`
	ResourceTotals                  ResourceUse        `json:"resource_totals"`
	SealedAtUTC                     string             `json:"sealed_at_utc"`
	SignatureHex                    string             `json:"signature_hex"`
}

type RemoteChildProofArchive struct {
	Version                  int                                 `json:"version"`
	ProtocolVersion          int                                 `json:"protocol_version,omitempty"`
	ConsensusMode            string                              `json:"consensus_mode,omitempty"`
	ChildSwarmID             string                              `json:"child_swarm_id"`
	DelegationGrant          *DelegationGrant                    `json:"delegation_grant,omitempty"`
	GrantChain               []DelegationGrant                   `json:"grant_chain,omitempty"`
	Rollup                   *ChildSwarmProofRollup              `json:"rollup,omitempty"`
	GoalPlan                 *nex.GoalPlan                       `json:"goal_plan,omitempty"`
	TaskHandoffs             []nex.TaskHandoffV3                 `json:"task_handoffs,omitempty"`
	AccordBundles            []nex.V3AccordExportBundle          `json:"accord_bundles,omitempty"`
	CausalSoDBundles         []nex.CausalSoDProofBundle          `json:"causal_sod_bundles,omitempty"`
	TwoPhaseSealedAccords    []nex.TwoPhaseSealedAccordBundle    `json:"two_phase_sealed_accords,omitempty"`
	TwoPhaseThresholdAccords []nex.TwoPhaseThresholdAccordBundle `json:"two_phase_threshold_accords,omitempty"`
	StreamingWorkReports     []nex.StreamingWorkReport           `json:"streaming_work_reports,omitempty"`
	ProtocolV3Transcripts    []nex.ProtocolV3Transcript          `json:"protocol_v3_transcripts,omitempty"`
	EpochCommits             []nex.EpochCommit                   `json:"epoch_commits,omitempty"`
	CertifiedCheckpoints     []nex.CertifiedCheckpoint           `json:"certified_checkpoints,omitempty"`
	DescendantWorkerPubIDs   []string                            `json:"descendant_worker_pub_ids,omitempty"`
	DescendantWorkerConvIDs  []string                            `json:"descendant_worker_conv_ids,omitempty"`
	NestedArchives           map[string]RemoteChildProofArchive  `json:"nested_archives,omitempty"`
}

type ConvMembership struct {
	SwarmID        string `json:"swarm_id"`
	MemberName     string `json:"member_name"`
	Role           string `json:"role"`
	Depth          int    `json:"depth"`
	ParentSwarmID  string `json:"parent_swarm_id,omitempty"`
	ParentTaskName string `json:"parent_task_name,omitempty"`
}

type PendingReviewItem struct {
	TaskName           string `json:"task_name"`
	Assignee           string `json:"assignee"`
	Digest             string `json:"digest,omitempty"`
	Size               uint64 `json:"size,omitempty"`
	Summary            string `json:"summary,omitempty"`
	AcceptanceCriteria string `json:"acceptance_criteria,omitempty"`
}

type PendingAccordItem struct {
	GateID  string   `json:"gate_id"`
	Privacy string   `json:"privacy"`
	Purpose string   `json:"purpose,omitempty"`
	Options []string `json:"options,omitempty"`
}

type PendingMentionItem struct {
	Seq      uint64 `json:"seq"`
	Kind     string `json:"kind"`
	Action   string `json:"action,omitempty"`
	Author   string `json:"author"`
	TaskName string `json:"task_name,omitempty"`
	Text     string `json:"text"`
}

type PendingWork struct {
	ActiveTasks         []string             `json:"active_tasks,omitempty"`
	BlockingActiveTasks []string             `json:"blocking_active_tasks,omitempty"`
	PendingReviews      []PendingReviewItem  `json:"pending_reviews,omitempty"`
	PendingResolves     []string             `json:"pending_resolves,omitempty"`
	OpenAccords         []PendingAccordItem  `json:"open_accords,omitempty"`
	UnreadMentions      []PendingMentionItem `json:"unread_mentions,omitempty"`
}

func (p *PendingWork) HasBlocking() bool {
	return p != nil && (len(p.BlockingActiveTasks) > 0 || len(p.PendingReviews) > 0 || len(p.PendingResolves) > 0 || len(p.OpenAccords) > 0 || len(p.UnreadMentions) > 0)
}

func (p *PendingWork) Empty() bool {
	return p == nil || (!p.HasBlocking() && len(p.ActiveTasks) == 0)
}

// DefaultMaxWaitActiveLeaseSec bounds explicit AllowParkWithActiveLease waits unless overridden.
const DefaultMaxWaitActiveLeaseSec = 180

type WaitOptions struct {
	AllowParkWithActiveLease bool   `json:"allow_park_with_active_lease,omitempty"`
	BlockedOnPkg             string `json:"blocked_on_pkg,omitempty"`
	BlockedOnTask            string `json:"blocked_on_task,omitempty"`
	BlockedOnMember          string `json:"blocked_on_member,omitempty"`
	MaxWaitSec               int    `json:"max_wait_sec,omitempty"`
}

// WaitRequest aliases WaitOptions for typed wait barriers and TTL enforcement.
type WaitRequest = WaitOptions

type WaitResult struct {
	*MemberRecord
	Parked      bool         `json:"parked"`
	Reason      string       `json:"reason,omitempty"`
	PendingWork *PendingWork `json:"pending_work,omitempty"`
}

type BoardDigest struct {
	KindCounts     map[string]int `json:"kind_counts"`
	ActionCounts   map[string]int `json:"action_counts"`
	PendingActions []string       `json:"pending_actions,omitempty"`
	MentionsForMe  []BoardEntry   `json:"mentions_for_me,omitempty"`
}

type SwarmSummary struct {
	// Pointer-containing fields first (strings, slice, time.Time).
	Outcome           string    `json:"outcome,omitempty"`
	SwarmID           string    `json:"swarm_id"`
	Title             string    `json:"title"`
	GoalPurpose       string    `json:"goal_purpose"`
	Status            string    `json:"status"`
	PermissionPolicy  string    `json:"permission_policy"`
	CoordinatorConvID string    `json:"coordinator_conversation_id"`
	NexumGoalID       string    `json:"nexum_goal_id"`
	NexumPlanHead     string    `json:"nexum_plan_head"`
	ParentSwarmID     string    `json:"parent_swarm_id,omitempty"`
	ParentTaskName    string    `json:"parent_task_name,omitempty"`
	PruneReason       string    `json:"prune_reason,omitempty"`
	PruneDisposition  string    `json:"prune_disposition,omitempty"`
	GoalStoreMode     string    `json:"goal_store_mode,omitempty"`
	ConsensusMode     string    `json:"consensus_mode,omitempty"`
	TaskBuckets       []string  `json:"task_buckets,omitempty"`
	CreatedAt         time.Time `json:"created_at"`
	UpdatedAt         time.Time `json:"updated_at"`

	// Pointer-free scalar tail (8-byte aligned then 1-byte bools; cuts GC ptrdata ~33%).
	BoardSeq         uint64 `json:"board_seq"`
	EpochHeight      uint64 `json:"epoch_height,omitempty"`
	MemberCount      int    `json:"member_count"`
	ActiveMembers    int    `json:"active_members"`
	TaskCount        int    `json:"task_count"`
	AcceptedTasks    int    `json:"accepted_tasks"`
	OpenAccords      int    `json:"open_accords"`
	TotalAccords     int    `json:"total_accords"`
	PendingAttention int    `json:"pending_attention"`
	// PendingActions counts only pending items a person can act on in the UI
	// (permission requests and questions). Autonomous notices are excluded.
	PendingActions     int  `json:"pending_actions"`
	Depth              int  `json:"depth,omitempty"`
	ProtocolVersion    int  `json:"protocol_version,omitempty"`
	EffectiveTaskCount int  `json:"effective_task_count,omitempty"`
	SkippedTasks       int  `json:"skipped_tasks,omitempty"`
	ActiveTasks        int  `json:"active_tasks,omitempty"`
	BlockedTasks       int  `json:"blocked_tasks,omitempty"`
	FailedTasks        int  `json:"failed_tasks,omitempty"`
	IssueCount         int  `json:"issue_count,omitempty"`
	Archived           bool `json:"archived,omitempty"`
	Paused             bool `json:"paused,omitempty"`
}

type SwarmTreeNode struct {
	Summary   SwarmSummary     `json:"summary"`
	Lineage   *SwarmLineage    `json:"lineage,omitempty"`
	Budget    *TreeBudget      `json:"budget,omitempty"`
	BudgetPct float64          `json:"budget_pct"`
	Children  []*SwarmTreeNode `json:"children,omitempty"`
}

type SwarmCounts struct {
	Active    int `json:"active"`
	Completed int `json:"completed"`
	Cancelled int `json:"cancelled"`
	Total     int `json:"total"`
}

type TaskDiscoveryInfo struct {
	TaskName             string `json:"task_name"`
	TaskID               string `json:"task_id"`
	Status               string `json:"status"`
	Generation           uint64 `json:"generation"`
	LeaseUntilHeight     uint64 `json:"lease_until_height,omitempty"`
	DependenciesReady    bool   `json:"dependencies_ready"`
	DependenciesMismatch bool   `json:"dependencies_mismatch,omitempty"`
	GatesReady           bool   `json:"gates_ready"`
	GatesMismatch        bool   `json:"gates_mismatch,omitempty"`
}

type SwarmGoalDiscovery struct {
	SwarmID              string              `json:"swarm_id"`
	GoalID               string              `json:"goal_id"`
	Height               uint64              `json:"height"`
	CacheMissValidations int                 `json:"cache_miss_validations"`
	Tasks                []TaskDiscoveryInfo `json:"tasks"`
	Reclaimable          []string            `json:"reclaimable,omitempty"`
	DependenciesMismatch []string            `json:"dependencies_mismatch,omitempty"`
	GatesMismatch        []string            `json:"gates_mismatch,omitempty"`
}

type SwarmStoreStats struct {
	SwarmID              string             `json:"swarm_id,omitempty"`
	Goals                nex.StoreStats     `json:"goals"`
	Protocols            nex.StoreStats     `json:"protocols"`
	Coordination         nex.StoreStats     `json:"coordination"`
	Accords              nex.StoreStats     `json:"accords"`
	Total                nex.StoreStats     `json:"total"`
	SQLitePageCacheBytes int64              `json:"sqlite_page_cache_bytes,omitempty"`
	SQLiteCacheCapBytes  int64              `json:"sqlite_cache_cap_bytes,omitempty"`
	SQLiteOpenConns      int                `json:"sqlite_open_conns,omitempty"`
	CombinedCacheBytes   int64              `json:"combined_cache_bytes,omitempty"`
	GoalStoreMode        string             `json:"goal_store_mode,omitempty"`
	ShardCount           int                `json:"shard_count,omitempty"`
	ShardedTasks         int                `json:"sharded_tasks,omitempty"`
	ShardedBytes         int64              `json:"sharded_bytes,omitempty"`
	Sharded              *ShardedStoreStats `json:"sharded,omitempty"`
	ConsensusMode        string             `json:"consensus_mode,omitempty"`
	EpochHeight          uint64             `json:"epoch_height,omitempty"`
	EpochHead            string             `json:"epoch_head,omitempty"`
	StateRoot            string             `json:"state_root,omitempty"`
}
