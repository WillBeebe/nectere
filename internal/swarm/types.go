package swarm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/worktree"
	"github.com/WillBeebe/nexum/v3/nex"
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
	ProtocolVersionV2                           = nex.ProtocolVersionV2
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
	DefaultMaxTreeMembers                       = 1000
	HardMaxTreeMembers                          = 1000
	DefaultMaxConcurrentActive                  = 1000
	HardMaxConcurrentActive                     = 1000
	DefaultChildBudgetShareBps           uint16 = 0 // 0 = shared root pool (bps 0..10000)
	DefaultIdleTTLSeconds                       = 900
	DefaultChildTTLSeconds                      = 0
	DefaultChildSpawnBurst                      = 20
	DefaultChildSpawnRefillPerSec               = 10
	RunawayChildFailThreshold                   = 10
	RunawayChildFailWindow                      = 10 * time.Second
	PruneDispositionTournamentEliminated        = "tournament_eliminated"
	MaxBoardCacheEntries                        = 512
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

type MemberRecord struct {
	Name                string         `json:"name"`
	Role                string         `json:"role"`
	Agent               string         `json:"agent,omitempty"`
	QuotaClass          string         `json:"quota_class,omitempty"`
	Permissions         []string       `json:"permissions,omitempty"`
	CapabilityTags      []string       `json:"capability_tags,omitempty"`
	ConversationID      string         `json:"conversation_id"`
	ForkSourceConvID    string         `json:"fork_source_conv_id,omitempty"`
	ForkRootConvID      string         `json:"fork_root_conv_id,omitempty"`
	PublicID            string         `json:"public_id"`
	ModelRequested      string         `json:"model_requested,omitempty"`
	ModelEnum           string         `json:"model_enum,omitempty"`
	ModelLabel          string         `json:"model_label,omitempty"`
	ModelFamily         string         `json:"model_family,omitempty"`
	CostTier            string         `json:"cost_tier,omitempty"`
	BucketID            string         `json:"bucket_id,omitempty"`
	OriginalModel       string         `json:"original_model,omitempty"`
	FallbackFrom3P      bool           `json:"fallback_from_3p,omitempty"`
	LastModelSwitchAt   time.Time      `json:"last_model_switch_at,omitempty"`
	HorizontalSwitches  int            `json:"horizontal_switches,omitempty"`
	EscalationRung      int            `json:"escalation_rung,omitempty"`
	AllowSpillover      bool           `json:"allow_spillover,omitempty"`
	AnnealingMode       string         `json:"annealing_mode,omitempty"`
	InitialModel        string         `json:"initial_model,omitempty"`
	AnnealStep          int            `json:"anneal_step,omitempty"`
	AnnealedFrom        string         `json:"annealed_from,omitempty"`
	AnnealBlockedGen    uint64         `json:"anneal_blocked_gen,omitempty"`
	TasksCompleted      int            `json:"tasks_completed,omitempty"`
	ContractPosted      bool           `json:"contract_posted,omitempty"`
	StepAnnealEligible  bool           `json:"step_anneal_eligible,omitempty"`
	ExplicitModelPin    bool           `json:"explicit_model_pin,omitempty"`
	Transport           string         `json:"transport,omitempty"`
	ComlinkPeer         string         `json:"comlink_peer,omitempty"`
	ComlinkCallID       string         `json:"comlink_call_id,omitempty"`
	ExecTokenID         string         `json:"exec_token_id,omitempty"`
	ExecTokenExpiresAt  *time.Time     `json:"exec_token_expires_at,omitempty"`
	ExecTokenGeneration uint64         `json:"exec_token_generation,omitempty"`
	PermissionPolicy    string         `json:"permission_policy,omitempty"`
	WorkspaceMode       string         `json:"workspace_mode"`
	Worktree            *worktree.Info `json:"worktree,omitempty"`
	State               string         `json:"state"`
	WakeMode            string         `json:"wake_mode"`
	WaitingExplicit     bool           `json:"waiting_explicit,omitempty"`
	StartParked         bool           `json:"start_parked,omitempty"`
	KickoffDelivered    bool           `json:"kickoff_delivered,omitempty"`
	Brief               string         `json:"brief,omitempty"`
	TaskPrefix          string         `json:"task_prefix,omitempty"`
	LastReadSeq         uint64         `json:"last_read_seq"`
	LastSeenPromptSeq   uint64         `json:"last_seen_prompt_seq"`
	LastWokenSeq        uint64         `json:"last_woken_seq"`
	PendingWakeSeq      uint64         `json:"pending_wake_seq,omitempty"`
	Inherited           bool           `json:"inherited,omitempty"`
	RelevantBoardSeq    uint64         `json:"relevant_board_seq,omitempty"`
	Subscriptions       []string       `json:"subscriptions,omitempty"`
	ReviewsCompleted    int            `json:"reviews_completed,omitempty"`
	NeedsRotation       bool           `json:"needs_rotation,omitempty"`
	PostCount           int            `json:"post_count"`
	QuestionsAnswered   int            `json:"questions_answered,omitempty"`
	PermissionsSolved   int            `json:"permissions_solved,omitempty"`
	CreatedAt           time.Time      `json:"created_at"`
	LastActiveAt        time.Time      `json:"last_active_at"`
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
	Witness             string                    `json:"witness"`
	WitnessID           string                    `json:"witness_id"`
	Dissent             bool                      `json:"dissent"`
	Assessment          string                    `json:"assessment"`
	AssessmentHash      string                    `json:"assessment_hash"`
	ChallengeAssessment string                    `json:"challenge_assessment,omitempty"`
	Attestation         *nex.ExecutionAttestation `json:"attestation,omitempty"`
	ProtocolVersion     int                       `json:"protocol_version,omitempty"`
	ReviewSeverity      nex.ReviewSeverity        `json:"review_severity,omitempty"`
	ReviewScore         float64                   `json:"review_score,omitempty"`
	ModelFamily         string                    `json:"model_family,omitempty"`
	ChallengeDigest     string                    `json:"challenge_digest,omitempty"`
	ReceiptHash         string                    `json:"receipt_hash"`
	Timestamp           time.Time                 `json:"timestamp"`
}

type WitnessReviewRecord = ReviewRecord

type TaskRecord struct {
	Name                  string                     `json:"name"`
	Purpose               string                     `json:"purpose"`
	AcceptanceCriteria    string                     `json:"acceptance_criteria"`
	Scope                 string                     `json:"scope"`
	CostTier              string                     `json:"cost_tier,omitempty"`
	HeavyCompute          bool                       `json:"heavy_compute,omitempty"`
	RequiredAgent         string                     `json:"required_agent,omitempty"`
	CapabilityTags        []string                   `json:"capability_tags,omitempty"`
	OwnedPaths            []string                   `json:"owned_paths,omitempty"`
	ReadPaths             []string                   `json:"read_paths,omitempty"`
	ReadOnly              bool                       `json:"read_only,omitempty"`
	DelegatedChildSwarmID string                     `json:"delegated_child_swarm_id,omitempty"`
	ChildSwarmIDs         []string                   `json:"child_swarm_ids,omitempty"`
	ChildRollupDigests    []string                   `json:"child_rollup_digests,omitempty"`
	PendingReclaim        *PendingReclaimSpec        `json:"pending_reclaim,omitempty"`
	Outputs               []string                   `json:"outputs"`
	FailureOutputs        []string                   `json:"failure_outputs"`
	PendingDeps           []PendingTaskDep           `json:"pending_deps,omitempty"`
	PinnedDeps            []nex.TaskDependency       `json:"pinned_deps,omitempty"`
	ContextRefs           []ContextRef               `json:"context_refs,omitempty"`
	GateDeps              []TaskGateDepSpec          `json:"gate_deps,omitempty"`
	RequiredWitnesses     []string                   `json:"required_witnesses,omitempty"`
	DissentPolicy         string                     `json:"dissent_policy"`
	DissentPolicyExplicit bool                       `json:"dissent_policy_explicit,omitempty"`
	Status                string                     `json:"status"`
	Outcome               nex.TaskOutcome            `json:"outcome,omitempty"`
	Assignee              string                     `json:"assignee,omitempty"`
	TaskID                string                     `json:"task_id,omitempty"`
	PlanRegistered        bool                       `json:"plan_registered"`
	Generation            uint64                     `json:"generation"`
	ProtocolID            string                     `json:"protocol_id,omitempty"`
	ProtocolHead          string                     `json:"protocol_head,omitempty"`
	Lease                 *nex.TaskLease             `json:"lease,omitempty"`
	AttemptHeight         uint64                     `json:"attempt_height,omitempty"`
	WorkByHeight          uint64                     `json:"work_by_height,omitempty"`
	ReturnByHeight        uint64                     `json:"return_by_height,omitempty"`
	ReportHash            string                     `json:"report_hash,omitempty"`
	ReportOutcome         nex.WorkOutcome            `json:"report_outcome,omitempty"`
	ReportSummary         string                     `json:"report_summary,omitempty"`
	ReportAttestation     *nex.ExecutionAttestation  `json:"report_attestation,omitempty"`
	ReportedAt            *time.Time                 `json:"reported_at,omitempty"`
	ClaimedAt             *time.Time                 `json:"claimed_at,omitempty"`
	FirstReadyAt          *time.Time                 `json:"first_ready_at,omitempty"`
	PhaseEnteredAt        *time.Time                 `json:"phase_entered_at,omitempty"`
	PhaseDurationsMs      map[string]int64           `json:"phase_durations_ms,omitempty"`
	Artifacts             map[string]nex.ArtifactRef `json:"artifacts,omitempty"`
	Reviews               []ReviewRecord             `json:"reviews,omitempty"`
	ChallengeCount        int                        `json:"challenge_count,omitempty"`
	PriorSplitCalibration string                     `json:"prior_split_calibration,omitempty"`
	PriorSplitApprovers   []string                   `json:"prior_split_approvers,omitempty"`
	PriorSplitGeneration  uint64                     `json:"prior_split_generation,omitempty"`
	ResolutionOutcome     string                     `json:"resolution_outcome,omitempty"`
	ResolutionDisposition string                     `json:"resolution_disposition,omitempty"`
	ResolutionReason      string                     `json:"resolution_reason,omitempty"`
	SuccessorSpecs        []string                   `json:"successor_specs,omitempty"`
	MissingObligations    []string                   `json:"missing_obligations,omitempty"`
	Result                *nex.TaskResult            `json:"result,omitempty"`
	ResultHash            string                     `json:"result_hash,omitempty"`
	ProtocolVersion       int                        `json:"protocol_version,omitempty"`
	StreamingChunks       int                        `json:"streaming_chunks,omitempty"`
	StreamingRootDigest   string                     `json:"streaming_root_digest,omitempty"`
	SpeculativeGroup      string                     `json:"speculative_group,omitempty"`
	SpeculativeAttemptID  string                     `json:"speculative_attempt_id,omitempty"`
	SpeculativeWinner     bool                       `json:"speculative_winner,omitempty"`
	CausalStageID         string                     `json:"causal_stage_id,omitempty"`
	EpochHeight           uint64                     `json:"epoch_height,omitempty"`
	SupersededBy          []string                   `json:"superseded_by,omitempty"`
	SupersededFrom        string                     `json:"superseded_from,omitempty"`
	BypassedByTask        string                     `json:"bypassed_by_task,omitempty"`
	BypassedByGate        string                     `json:"bypassed_by_gate,omitempty"`
	HoldReason            string                     `json:"hold_reason,omitempty"`
	PreHoldStatus         string                     `json:"pre_hold_status,omitempty"`
	SpecRevision          int                        `json:"spec_revision,omitempty"`
	PriorTaskIDs          []string                   `json:"prior_task_ids,omitempty"`
	LifecycleReceipt      *TaskLifecycleReceipt      `json:"lifecycle_receipt,omitempty"`
	CreatedAt             time.Time                  `json:"created_at"`
	UpdatedAt             time.Time                  `json:"updated_at"`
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

type AccordRecord struct {
	GateID                           string                  `json:"gate_id"`
	AccordID                         string                  `json:"accord_id"`
	Purpose                          string                  `json:"purpose"`
	Domain                           string                  `json:"domain,omitempty"`
	SubcommitteeMembers              []string                `json:"subcommittee_members,omitempty"`
	DeriveFromTasks                  []string                `json:"derive_from_tasks,omitempty"`
	Privacy                          nex.BallotPrivacy       `json:"privacy"`
	BallotMode                       nex.BallotMode          `json:"ballot_mode"`
	AllowProposals                   bool                    `json:"allow_proposals"`
	ProposalPolicy                   *AccordProposalPolicy   `json:"proposal_policy,omitempty"`
	AllowVeto                        bool                    `json:"allow_veto"`
	AutoResolve                      bool                    `json:"auto_resolve"`
	RevealRationaleAuthors           bool                    `json:"reveal_rationale_authors,omitempty"`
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
	AutoActuateBinding               bool                    `json:"auto_actuate_binding,omitempty"`
	AllowSuccessors                  bool                    `json:"allow_successors,omitempty"`
	SuccessorSpecs                   []nex.ProtocolSpec      `json:"successor_specs,omitempty"`
	Options                          []AccordOptionSpec      `json:"options"`
	GuardStatuses                    []nex.OptionGuardStatus `json:"guard_statuses,omitempty"`
	ActuatedResults                  []AccordActuationResult `json:"actuated_results,omitempty"`
	Phase                            nex.AccordPhase         `json:"phase"`
	Head                             string                  `json:"head"`
	Height                           uint64                  `json:"height"`
	ProposalByHeight                 uint64                  `json:"proposal_by_height,omitempty"`
	VoteByHeight                     uint64                  `json:"vote_by_height"`
	ResolveByHeight                  uint64                  `json:"resolve_by_height"`
	Ballots                          []AccordBallotRecord    `json:"ballots,omitempty"`
	FinalizedVoters                  map[string]bool         `json:"finalized_voters,omitempty"`
	Vetoes                           []AccordVetoRecord      `json:"vetoes,omitempty"`
	ReleasedRationales               []ReleasedRationale     `json:"released_rationales,omitempty"`
	TamperedRationales               int                     `json:"tampered_rationales,omitempty"`
	RationaleReleaseSuppressedReason string                  `json:"rationale_release_suppressed_reason,omitempty"`
	Outcome                          *nex.AccordOutcome      `json:"outcome,omitempty"`
	GateResolution                   *nex.GateResolution     `json:"gate_resolution,omitempty"`
	SealedProofOK                    bool                    `json:"sealed_proof_ok,omitempty"`
	ProtocolVersion                  int                     `json:"protocol_version,omitempty"`
	ConsensusMode                    string                  `json:"consensus_mode,omitempty"`
	ThresholdT                       int                     `json:"threshold_t,omitempty"`
	ThresholdN                       int                     `json:"threshold_n,omitempty"`
	MinProposals                     int                     `json:"min_proposals,omitempty"`
	FreezePhase                      nex.TwoPhaseAccordPhase `json:"freeze_phase,omitempty"`
	FreezeCommitmentDigest           string                  `json:"freeze_commitment_digest,omitempty"`
	EpochHeight                      uint64                  `json:"epoch_height,omitempty"`
	EpochHead                        string                  `json:"epoch_head,omitempty"`
	CreatedAt                        time.Time               `json:"created_at"`
	UpdatedAt                        time.Time               `json:"updated_at"`
}

type BoardEntry struct {
	Seq          uint64            `json:"seq"`
	Kind         string            `json:"kind"`
	Action       string            `json:"action,omitempty"`
	Author       string            `json:"author"`
	Mentions     []string          `json:"mentions,omitempty"`
	TaskName     string            `json:"task_name,omitempty"`
	AccordGateID string            `json:"accord_gate_id,omitempty"`
	Channel      string            `json:"channel,omitempty"`
	ThreadID     string            `json:"thread_id,omitempty"`
	Intent       string            `json:"intent,omitempty"`
	TTLHops      int               `json:"ttl_hops,omitempty"`
	Text         string            `json:"text"`
	ReceiptHash  string            `json:"receipt_hash,omitempty"`
	Digest       string            `json:"digest,omitempty"`
	Head         string            `json:"head,omitempty"`
	Meta         map[string]string `json:"meta,omitempty"`
	Timestamp    time.Time         `json:"timestamp"`
}

type AttentionQuestionAnswer struct {
	QuestionIndex     int      `json:"question_index"`
	SelectedOptionIDs []string `json:"selected_option_ids,omitempty"`
	WriteInResponse   string   `json:"write_in_response,omitempty"`
	Skipped           bool     `json:"skipped,omitempty"`
}

type AttentionEvent struct {
	ID             string                      `json:"id"`
	Timestamp      time.Time                   `json:"timestamp"`
	MemberName     string                      `json:"member_name"`
	ConversationID string                      `json:"conversation_id"`
	StepIndex      uint32                      `json:"step_index,omitempty"`
	TaskName       string                      `json:"task_name,omitempty"`
	GateID         string                      `json:"gate_id,omitempty"`
	Kind           string                      `json:"kind"`
	Summary        string                      `json:"summary"`
	Detail         string                      `json:"detail,omitempty"`
	Questions      []lsclient.AskQuestionEntry `json:"questions,omitempty"`
	Pending        bool                        `json:"pending,omitempty"`
	TrajectoryID   string                      `json:"trajectory_id,omitempty"`
}

type SwarmSnapshot struct {
	SwarmID                  string                    `json:"swarm_id"`
	Title                    string                    `json:"title"`
	GoalPurpose              string                    `json:"goal_purpose"`
	Constraints              string                    `json:"constraints,omitempty"`
	Status                   string                    `json:"status"`
	PermissionPolicy         string                    `json:"permission_policy"`
	PlacementPolicy          string                    `json:"placement_policy,omitempty"`
	AutoSettle               bool                      `json:"auto_settle,omitempty"`
	AutoDispatch             bool                      `json:"auto_dispatch,omitempty"`
	AutoEscalate             bool                      `json:"auto_escalate,omitempty"`
	EscalationLadder         []string                  `json:"escalation_ladder,omitempty"`
	MaxAutoRework            int                       `json:"max_auto_rework,omitempty"`
	AnnealingMode            string                    `json:"annealing_mode,omitempty"`
	AutoDepthDecay           bool                      `json:"auto_depth_decay,omitempty"`
	WTUOffloadCtxTokens      int                       `json:"wtu_offload_ctx_tokens,omitempty"`
	DefaultWitnessStrategy   string                    `json:"default_witness_strategy,omitempty"`
	DefaultWitnessCount      int                       `json:"default_witness_count,omitempty"`
	RequireStrictCrossFamily bool                      `json:"require_strict_cross_family,omitempty"`
	AllowPrefixStealAfterSec int                       `json:"allow_prefix_steal_after_sec,omitempty"`
	PathLeaseMode            string                    `json:"path_lease_mode,omitempty"`
	ConstitutionalL0         string                    `json:"constitutional_l0,omitempty"`
	ConstitutionalL0Hash     string                    `json:"constitutional_l0_hash,omitempty"`
	SteeringDirectives       []PersistedSteerDirective `json:"steering_directives,omitempty"`
	SteeringEpoch            uint64                    `json:"steering_epoch,omitempty"`
	Lineage                  *SwarmLineage             `json:"lineage,omitempty"`
	Recursion                *RecursionPolicy          `json:"recursion,omitempty"`
	Budget                   *TreeBudget               `json:"budget,omitempty"`
	PruneReason              string                    `json:"prune_reason,omitempty"`
	PruneDisposition         string                    `json:"prune_disposition,omitempty"`
	PrunedAt                 *time.Time                `json:"pruned_at,omitempty"`
	WorkspaceURIs            []string                  `json:"workspace_uris,omitempty"`
	CoordinatorConvID        string                    `json:"coordinator_conversation_id"`
	SupervisorConvID         string                    `json:"supervisor_conversation_id,omitempty"`
	NexumGoalID              string                    `json:"nexum_goal_id"`
	NexumPlanHead            string                    `json:"nexum_plan_head"`
	Height                   uint64                    `json:"height"`
	BoardSeq                 uint64                    `json:"board_seq"`
	Members                  map[string]*MemberRecord  `json:"members"`
	Tasks                    map[string]*TaskRecord    `json:"tasks"`
	TaskOrder                []string                  `json:"task_order,omitempty"`
	Accords                  map[string]*AccordRecord  `json:"accords,omitempty"`
	AccordOrder              []string                  `json:"accord_order,omitempty"`
	SeededBlackboard         []BlackboardEntry         `json:"seeded_blackboard,omitempty"`
	Attention                []AttentionEvent          `json:"attention,omitempty"`
	RuntimeMetrics           *SwarmRuntimeMetrics      `json:"runtime_metrics,omitempty"`
	GoalStoreMode            string                    `json:"goal_store_mode,omitempty"`
	ConsensusMode            string                    `json:"consensus_mode,omitempty"`
	ProtocolVersion          int                       `json:"protocol_version,omitempty"`
	ThresholdT               int                       `json:"threshold_t,omitempty"`
	ThresholdN               int                       `json:"threshold_n,omitempty"`
	EpochHeight              uint64                    `json:"epoch_height,omitempty"`
	EpochHead                string                    `json:"epoch_head,omitempty"`
	StateRoot                string                    `json:"state_root,omitempty"`
	Archived                 bool                      `json:"archived,omitempty"`
	Paused                   bool                      `json:"paused,omitempty"`
	CreatedAt                time.Time                 `json:"created_at"`
	UpdatedAt                time.Time                 `json:"updated_at"`
}

type SwarmRuntimeMetrics struct {
	PeakConcurrentWorking int        `json:"peak_concurrent_working,omitempty"`
	PeakConcurrentWaiting int        `json:"peak_concurrent_waiting,omitempty"`
	PeakTotalMembers      int        `json:"peak_total_members,omitempty"`
	WorkingMemberMs       int64      `json:"working_member_ms,omitempty"`
	WaitingMemberMs       int64      `json:"waiting_member_ms,omitempty"`
	LastSampleAt          *time.Time `json:"last_sample_at,omitempty"`
}

type ProofVerificationItem struct {
	Kind            string                               `json:"kind"`
	Name            string                               `json:"name"`
	ID              string                               `json:"id"`
	Head            string                               `json:"head"`
	Outcome         string                               `json:"outcome"`
	Verified        bool                                 `json:"verified"`
	Artifacts       int                                  `json:"artifacts_verified,omitempty"`
	Sealed          bool                                 `json:"sealed,omitempty"`
	ProtocolVersion int                                  `json:"protocol_version,omitempty"`
	ReviewSeverity  nex.ReviewSeverity                   `json:"review_severity,omitempty"`
	ReviewScore     float64                              `json:"review_score,omitempty"`
	EpochHeight     uint64                               `json:"epoch_height,omitempty"`
	Anchored        bool                                 `json:"anchored,omitempty"`
	Attestations    map[string]*nex.ExecutionAttestation `json:"attestations,omitempty"`
	Error           string                               `json:"error,omitempty"`
	ExportJSON      string                               `json:"export_json,omitempty"`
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
	DefaultChildShareBps uint16 `json:"default_child_share_bps,omitempty"`
	IdleTTLSeconds       int    `json:"idle_ttl_seconds,omitempty"`
	TTLSeconds           int    `json:"ttl_seconds,omitempty"`
	AllowParallelBranch  bool   `json:"allow_parallel_branches,omitempty"`
}

type TreeBudget struct {
	MaxTokens         uint64 `json:"max_tokens,omitempty"`
	UsedTokens        uint64 `json:"used_tokens,omitempty"`
	MaxWeightedUnits  uint64 `json:"max_weighted_units,omitempty"`
	UsedWeightedUnits uint64 `json:"used_weighted_units,omitempty"`
	BaselineTokens    uint64 `json:"baseline_tokens,omitempty"`
	OptionalCapTokens uint64 `json:"optional_cap_tokens,omitempty"`
	OptionalCapUnits  uint64 `json:"optional_cap_units,omitempty"`
	Warned80          bool   `json:"warned_80,omitempty"`
	AllocatedTokens   uint64 `json:"allocated_tokens,omitempty"`
	LedgerSeq         uint64 `json:"ledger_seq,omitempty"`
	LedgerReceiptHead string `json:"ledger_receipt_head,omitempty"`
	LedgerStateRoot   string `json:"ledger_state_root,omitempty"`
	IdleTTLSeconds    int    `json:"idle_ttl_seconds,omitempty"`
	DeadlineAtUTC     string `json:"deadline_at_utc,omitempty"`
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
	ChildSwarmID            string          `json:"child_swarm_id"`
	ChildGoalID             string          `json:"child_goal_id"`
	ChildPlanHead           string          `json:"child_plan_head"`
	ChildStatus             string          `json:"child_status"`
	RollupArtifactSHA256    string          `json:"rollup_artifact_sha256"`
	RemoteProofBundleSHA256 string          `json:"remote_proof_bundle_sha256,omitempty"`
	LeafCount               int             `json:"leaf_count"`
	ResourceTotals          nex.ResourceUse `json:"resource_totals"`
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
	ResourceTotals                  nex.ResourceUse    `json:"resource_totals"`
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
	TaskHandoffs             []nex.TaskHandoff                   `json:"task_handoffs,omitempty"`
	AccordBundles            []nex.AccordBundle                  `json:"accord_bundles,omitempty"`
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
	ActiveTasks     []string             `json:"active_tasks,omitempty"`
	PendingReviews  []PendingReviewItem  `json:"pending_reviews,omitempty"`
	PendingResolves []string             `json:"pending_resolves,omitempty"`
	OpenAccords     []PendingAccordItem  `json:"open_accords,omitempty"`
	UnreadMentions  []PendingMentionItem `json:"unread_mentions,omitempty"`
}

func (p *PendingWork) HasBlocking() bool {
	return p != nil && (len(p.PendingReviews) > 0 || len(p.PendingResolves) > 0 || len(p.OpenAccords) > 0 || len(p.UnreadMentions) > 0)
}

func (p *PendingWork) Empty() bool {
	return p == nil || (!p.HasBlocking() && len(p.ActiveTasks) == 0)
}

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
	SwarmID            string    `json:"swarm_id"`
	Title              string    `json:"title"`
	GoalPurpose        string    `json:"goal_purpose"`
	Status             string    `json:"status"`
	PermissionPolicy   string    `json:"permission_policy"`
	CoordinatorConvID  string    `json:"coordinator_conversation_id"`
	NexumGoalID        string    `json:"nexum_goal_id"`
	NexumPlanHead      string    `json:"nexum_plan_head"`
	BoardSeq           uint64    `json:"board_seq"`
	MemberCount        int       `json:"member_count"`
	ActiveMembers      int       `json:"active_members"`
	TaskCount          int       `json:"task_count"`
	AcceptedTasks      int       `json:"accepted_tasks"`
	OpenAccords        int       `json:"open_accords"`
	TotalAccords       int       `json:"total_accords"`
	PendingAttention   int       `json:"pending_attention"`
	Depth              int       `json:"depth,omitempty"`
	ParentSwarmID      string    `json:"parent_swarm_id,omitempty"`
	ParentTaskName     string    `json:"parent_task_name,omitempty"`
	PruneReason        string    `json:"prune_reason,omitempty"`
	PruneDisposition   string    `json:"prune_disposition,omitempty"`
	GoalStoreMode      string    `json:"goal_store_mode,omitempty"`
	ConsensusMode      string    `json:"consensus_mode,omitempty"`
	ProtocolVersion    int       `json:"protocol_version,omitempty"`
	EpochHeight        uint64    `json:"epoch_height,omitempty"`
	Archived           bool      `json:"archived,omitempty"`
	Paused             bool      `json:"paused,omitempty"`
	EffectiveTaskCount int       `json:"effective_task_count,omitempty"`
	SkippedTasks       int       `json:"skipped_tasks,omitempty"`
	ActiveTasks        int       `json:"active_tasks,omitempty"`
	BlockedTasks       int       `json:"blocked_tasks,omitempty"`
	FailedTasks        int       `json:"failed_tasks,omitempty"`
	IssueCount         int       `json:"issue_count,omitempty"`
	TaskBuckets        []string  `json:"task_buckets,omitempty"`
	CreatedAt          time.Time `json:"created_at"`
	UpdatedAt          time.Time `json:"updated_at"`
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

const (
	roleValid uint8 = 1 << iota
	roleSpawnable
	roleAttenuated
	roleWorkerLike
	roleDispatchable
)

var roleFlags = map[string]uint8{
	RoleCoordinator:    roleValid,
	RoleVerifier:       roleValid | roleSpawnable,
	RolePlanner:        roleValid | roleSpawnable | roleWorkerLike,
	RoleWorker:         roleValid | roleSpawnable | roleWorkerLike | roleDispatchable,
	RoleBroker:         roleValid | roleSpawnable | roleAttenuated | roleWorkerLike | roleDispatchable,
	RoleHealer:         roleValid | roleSpawnable | roleAttenuated | roleWorkerLike,
	RoleOperator:       roleValid | roleSpawnable | roleAttenuated | roleWorkerLike | roleDispatchable,
	RoleAccordCompiler: roleValid | roleSpawnable | roleAttenuated | roleWorkerLike | roleDispatchable,
	RoleActuator:       roleValid | roleSpawnable | roleAttenuated | roleWorkerLike | roleDispatchable,
}

func hasRoleFlag(role string, flag uint8) bool {
	return (roleFlags[strings.ToLower(strings.TrimSpace(role))] & flag) != 0
}

func IsValidMemberRole(role string) bool        { return hasRoleFlag(role, roleValid) }
func IsSpawnableMemberRole(role string) bool    { return hasRoleFlag(role, roleSpawnable) }
func IsAttenuatedSubRole(role string) bool      { return hasRoleFlag(role, roleAttenuated) }
func IsWorkerLikeRole(role string) bool         { return hasRoleFlag(role, roleWorkerLike) }
func IsDispatchableWorkerRole(role string) bool { return hasRoleFlag(role, roleDispatchable) }

// NormalizeMemberPermissions validates and deduplicates explicit member permission grants.
func NormalizeMemberPermissions(perms []string) ([]string, error) {
	var out []string
	for _, raw := range perms {
		p := strings.ToLower(strings.TrimSpace(raw))
		if p == "" {
			continue
		}
		if p != PermitAssignWitnesses && p != PermitExternalEffects {
			return nil, fmt.Errorf("unknown member permission %q (valid: %s, %s)", raw, PermitAssignWitnesses, PermitExternalEffects)
		}
		if !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	return out, nil
}

// MemberCanAssignWitnesses reports whether mem may set or override TaskRecord.RequiredWitnesses.
func MemberCanAssignWitnesses(mem *MemberRecord) bool {
	return mem != nil && (mem.Role == RoleCoordinator || slices.Contains(mem.Permissions, PermitAssignWitnesses))
}

// MemberCanInvokeExternalEffect reports whether mem may invoke nex_external_effect for namespace.
func MemberCanInvokeExternalEffect(mem *MemberRecord, namespace string) bool {
	if mem == nil || mem.State == MemberStateKilled || mem.Role == RoleVerifier {
		return false
	}
	if mem.Role == RoleCoordinator {
		return true
	}
	ns := strings.ToLower(strings.TrimSpace(namespace))
	var hasScoped, matched, wildcard bool
	for _, rawTag := range mem.CapabilityTags {
		tag := strings.ToLower(strings.TrimSpace(rawTag))
		if tag == "external_effect" || tag == "external_effects" || tag == "effect:*" {
			wildcard = true
		} else if scoped, ok := strings.CutPrefix(tag, "effect:"); ok {
			if scoped = strings.TrimSpace(scoped); scoped != "" {
				hasScoped, matched = true, matched || ns == "" || scoped == ns
			}
		}
	}
	if slices.Contains(mem.Permissions, PermitExternalEffects) || mem.Role == RoleActuator {
		return !(hasScoped && !wildcard && ns != "") || matched
	}
	return IsWorkerLikeRole(mem.Role) && (wildcard || (hasScoped && matched))
}

func boolSet(words string) map[string]bool {
	m := map[string]bool{}
	for _, w := range strings.Fields(words) {
		m[w] = true
	}
	return m
}

var (
	quotaClassAliases = map[string]string{
		"zero_token": QuotaClassZeroToken, "zero-token": QuotaClassZeroToken, "zerotoken": QuotaClassZeroToken, "executable": QuotaClassZeroToken, "deterministic": QuotaClassZeroToken,
		"trivial": QuotaClassTrivial, "lite": QuotaClassTrivial, "flash_lite": QuotaClassTrivial, "flash-lite": QuotaClassTrivial, "scout": QuotaClassTrivial,
		"standard": QuotaClassStandard, "std": QuotaClassStandard, "broker": QuotaClassStandard, "healer": QuotaClassStandard, "operator": QuotaClassStandard, "actuator": QuotaClassStandard,
		"complex": QuotaClassComplex, "accord_compiler": QuotaClassComplex, "accord-compiler": QuotaClassComplex,
		"critical": QuotaClassCritical, "orchestrator": QuotaClassCritical,
		"verifier": QuotaClassVerifier, "witness": QuotaClassVerifier, "auditor": QuotaClassVerifier,
		"worker": QuotaClassWorker, "default": QuotaClassWorker,
	}
	roleQuotaFallback = map[string]string{
		RoleVerifier: QuotaClassVerifier, RoleBroker: QuotaClassStandard, RoleHealer: QuotaClassStandard,
		RoleOperator: QuotaClassStandard, RoleActuator: QuotaClassStandard, RoleAccordCompiler: QuotaClassComplex,
	}
	placementPolicyAliases = map[string]string{
		"": PlacementPolicyAutoResource, "auto": PlacementPolicyAutoResource, PlacementPolicyAutoResource: PlacementPolicyAutoResource,
		"local": PlacementPolicyLocalOnly, PlacementPolicyLocalOnly: PlacementPolicyLocalOnly,
		PlacementPolicyPreferMesh: PlacementPolicyPreferMesh, "mesh": PlacementPolicyMeshOnly, PlacementPolicyMeshOnly: PlacementPolicyMeshOnly,
	}
	heavyTagSet       = boolSet("heavy heavy_compute heavy-compute build_test build-test build compile race test-race test_race benchmark bench fuzz soak integration cross_compile cross-compile dist make bazel blaze cargo")
	heavyNameTokenSet = boolSet("heavy build compile rebuild bench benchmark fuzz race soak integration dist tests testsuite")
	heavyPhrases      = strings.Split("heavy_compute|heavy compute|heavy-compute|build_test|build-test|go test|go build|go vet|-race|test-race|test_race|test ./...|make all|make build|make test|make dist|dist-darwin|blaze test|blaze build|bazel test|bazel build|cargo build|cargo test|cargo check|docker build|npm run build|pytest|ctest|full test|full suite|test suite|integration test|integration_test|e2e test|soak test|soak gate|soak_gate|run tests|run all tests|build binary|build binaries|build and test|build & test|cross-compile|cross compile|compile|rebuild|benchmark|fuzz", "|")
)

// NormalizeQuotaClass canonicalizes a quota_class token (unknown returns "").
func NormalizeQuotaClass(qc string) string {
	return quotaClassAliases[strings.ToLower(strings.TrimSpace(qc))]
}

// EffectiveQuotaClass returns the normalized quota_class or derives it from role.
func EffectiveQuotaClass(quotaClass, role string) string {
	if norm := NormalizeQuotaClass(quotaClass); norm != "" {
		return norm
	}
	if fallback, ok := roleQuotaFallback[strings.ToLower(strings.TrimSpace(role))]; ok {
		return fallback
	}
	return QuotaClassWorker
}

// UsesVerifierReserve reports whether a member draws from the 40% VerifierReservePct reserve.
func UsesVerifierReserve(quotaClass, role string) bool {
	return EffectiveQuotaClass(quotaClass, role) == QuotaClassVerifier
}

// NormalizePlacementPolicy canonicalizes a mesh placement policy string (default: auto_resource).
func NormalizePlacementPolicy(raw string) string {
	if p, ok := placementPolicyAliases[strings.ToLower(strings.TrimSpace(raw))]; ok {
		return p
	}
	return PlacementPolicyAutoResource
}

// InferHeavyCompute reports whether name, purpose, or tags indicate CPU/RAM/disk-heavy build/test work.
func InferHeavyCompute(name, purpose string, tags []string) bool {
	nameLow := strings.ToLower(strings.TrimSpace(name))
	combined := nameLow + "\n" + strings.ToLower(strings.TrimSpace(purpose))
	return slices.ContainsFunc(tags, func(t string) bool { return heavyTagSet[strings.ToLower(strings.TrimSpace(t))] }) ||
		slices.ContainsFunc(strings.FieldsFunc(nameLow, func(r rune) bool { return strings.ContainsRune("_-. /\t", r) }), func(tok string) bool { return heavyNameTokenSet[tok] }) ||
		slices.ContainsFunc(heavyPhrases, func(p string) bool { return strings.Contains(combined, p) })
}
