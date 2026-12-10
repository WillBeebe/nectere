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
	SwarmStatusActive    = "active"
	SwarmStatusCompleted = "completed"
	SwarmStatusCancelled = "cancelled"
	SwarmStatusPruned    = "pruned"

	MemberStateWorking = "working"
	MemberStateWaiting = "waiting"
	MemberStateKilled  = "killed"

	RoleCoordinator    = "coordinator"
	RoleWorker         = "worker"
	RoleVerifier       = "verifier"
	RolePlanner        = "planner"
	RoleBroker         = "broker"
	RoleHealer         = "healer"
	RoleOperator       = "operator"
	RoleAccordCompiler = "accord_compiler"
	RoleActuator       = "actuator"

	// PermitAssignWitnesses is an explicit permission grant allowing a non-coordinator
	// member (when delegated by @coordinator) to set or override TaskRecord.RequiredWitnesses.
	PermitAssignWitnesses = "assign_witnesses"

	// PermitExternalEffects is an explicit coordinator-delegated permission grant
	// authorizing a non-verifier member to invoke capability-fenced nex_external_effect.
	PermitExternalEffects = "external_effects"

	// Canonical quota_class routing classes (orthogonal to Flash Next standard routing).
	QuotaClassZeroToken = "zero_token"
	QuotaClassTrivial   = "trivial"
	QuotaClassStandard  = "standard"
	QuotaClassComplex   = "complex"
	QuotaClassCritical  = "critical"
	QuotaClassVerifier  = "verifier"
	QuotaClassWorker    = "worker"

	WakeModeMentions = "mentions"
	WakeModeEvents   = "events"
	WakeModeAny      = "any"

	WorkspaceInherit  = "inherit"
	WorkspaceWorktree = "worktree"

	TransportLocal   = "local"
	TransportComlink = "comlink"
	TransportExec    = "exec"
	TransportAuto    = "auto"

	TaskStatusWaitingDeps  = "waiting_deps"
	TaskStatusWaitingGate  = "waiting_gate"
	TaskStatusWaitingPaths = "waiting_paths"
	TaskStatusBlocked      = "blocked"
	TaskStatusUnclaimed    = "unclaimed"
	TaskStatusActive       = "active"
	TaskStatusReported     = "reported"
	TaskStatusReviewed     = "reviewed"
	TaskStatusAccepted     = "accepted"
	TaskStatusRejected     = "rejected"
	TaskStatusIncomplete   = "incomplete"

	// PathLeaseMode constants govern shared-filesystem (workspace=inherit) path lease
	// transitions on ReportWork (Option C3).
	PathLeaseModeDowngradeToReadOnReport = "downgrade_to_read_on_report"
	PathLeaseModeHoldThroughReview       = "hold_through_review"
	PathLeaseModeReleaseOnReport         = "release_on_report"

	// Nexum v3.0.0 protocol & multi-authority consensus constants.
	ProtocolVersionV2 = nex.ProtocolVersionV2
	ProtocolVersionV3 = nex.ProtocolVersionV3

	ConsensusModeSingle   = "single"
	ConsensusModeMajority = string(nex.QuorumMajority)
	ConsensusModeBFT      = string(nex.QuorumBFT)

	EnvMaxLocalActive     = "NECTERE_MAX_LOCAL_ACTIVE"
	DefaultMaxLocalActive = 64
	HardMaxLocalActive    = 1000

	DefaultMaxRecursionDepth                    = 10
	HardMaxRecursionDepth                       = 10
	DefaultMaxChildrenPerNode                   = 20
	HardMaxChildrenPerNode                      = 20
	DefaultMaxActiveSwarmsPerTree               = 250
	HardMaxActiveSwarmsPerTree                  = 500
	DefaultMaxTreeMembers                       = 1000
	HardMaxTreeMembers                          = 1000
	DefaultMaxConcurrentActive                  = 1000 // tree-wide (local + federated)
	HardMaxConcurrentActive                     = 1000
	DefaultChildBudgetShareBps           uint16 = 0   // 0 = draw freely from shared root TreeBudget pool (basis points 0..10000; avoids float64 non-canonical JSON)
	DefaultIdleTTLSeconds                       = 900 // 15m without commitment or LS StepCount progress (paused while admission-queued)
	DefaultChildTTLSeconds                      = 0   // 0 = no hard wall-clock cutoff unless explicitly requested
	DefaultChildSpawnBurst                      = 20
	DefaultChildSpawnRefillPerSec               = 10
	RunawayChildFailThreshold                   = 10
	RunawayChildFailWindow                      = 10 * time.Second
	PruneDispositionTournamentEliminated        = "tournament_eliminated"
	MaxBoardCacheEntries                        = 512
	LazyVerifierAutoScaleQueue                  = 4
	LazyVerifierAutoScaleCooldown               = 30 * time.Second
	MaxPoolVerifiersPerFamily                   = 8

	BoardKindChat       = "chat"
	BoardKindCommitment = "commitment"
	BoardKindSystem     = "system"

	BoardIntentFYI          = "fyi"
	BoardIntentContract     = "contract"
	BoardIntentRequestReply = "request_reply"
	BoardIntentCritique     = "critique"
)

// ActiveConvMeta is the lightweight record written to active_convs.json so
// cmd/nectere-hook can decide in <5ms whether a conversation belongs to a
// live Nectere swarm and skip quiet PreInvocation HTTP calls.
type ActiveConvMeta struct {
	SwarmID          string `json:"swarm_id"`
	MemberName       string `json:"member_name"`
	Role             string `json:"role"`
	Status           string `json:"status"`
	BoardSeq         uint64 `json:"board_seq"`
	LastSeenSeq      uint64 `json:"last_seen_seq"`
	HasPendingAction bool   `json:"has_pending_action"`
}

// MemberRecord tracks one named member of a Nexum Swarm.
type MemberRecord struct {
	Name                string         `json:"name"`
	Role                string         `json:"role"` // coordinator | worker | verifier | planner | broker | healer | operator | accord_compiler | actuator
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
	ModelFamily         string         `json:"model_family,omitempty"` // anthropic | google | openai | deterministic | other
	CostTier            string         `json:"cost_tier,omitempty"`    // trivial | standard | complex | critical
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
	Transport           string         `json:"transport,omitempty"` // local (default) | comlink | exec | auto
	ComlinkPeer         string         `json:"comlink_peer,omitempty"`
	ComlinkCallID       string         `json:"comlink_call_id,omitempty"`
	ExecTokenID         string         `json:"exec_token_id,omitempty"`
	ExecTokenExpiresAt  *time.Time     `json:"exec_token_expires_at,omitempty"`
	ExecTokenGeneration uint64         `json:"exec_token_generation,omitempty"`
	PermissionPolicy    string         `json:"permission_policy,omitempty"`
	WorkspaceMode       string         `json:"workspace_mode"` // inherit | worktree
	Worktree            *worktree.Info `json:"worktree,omitempty"`
	State               string         `json:"state"` // working | waiting | killed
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

// PendingTaskDep captures a declared dependency on an upstream task before that
// upstream task has finalized its exact ProtocolID/Head/Digest.
type PendingTaskDep struct {
	Input    string          `json:"input"`
	TaskName string          `json:"task_name"`
	Outcome  nex.TaskOutcome `json:"outcome"`
	Slot     string          `json:"slot"`
}

// UnmarshalJSON accepts either a shorthand task name string ("t0_01") or a full object.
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

// TaskGateDepSpec binds a task to a terminal AccordGate outcome.
type TaskGateDepSpec struct {
	GateID        string          `json:"gate_id"`
	RequiredPhase nex.AccordPhase `json:"required_phase"`
	OptionID      string          `json:"option_id,omitempty"`
}

// ContextRef attaches non-blocking advisory upstream context (another task's
// artifact slot or a blackboard entry ID) to a task without blocking readiness.
type ContextRef struct {
	TaskName     string `json:"task_name,omitempty"`
	Slot         string `json:"slot,omitempty"`
	BlackboardID string `json:"blackboard_id,omitempty"`
	Note         string `json:"note,omitempty"`
}

// ReviewRecord captures one witness review committed via ProtocolVersionV2.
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

// WitnessReviewRecord aliases ReviewRecord for callers referencing the witness review schema name.
type WitnessReviewRecord = ReviewRecord

// TaskRecord tracks one task across its Nexum GoalStore / ProtocolV2 / CoordinationStore lifecycle.
type TaskRecord struct {
	Name                  string                     `json:"name"`
	Purpose               string                     `json:"purpose"`
	AcceptanceCriteria    string                     `json:"acceptance_criteria"`
	Scope                 string                     `json:"scope"`
	CostTier              string                     `json:"cost_tier,omitempty"`       // trivial | standard | complex | critical
	RequiredAgent         string                     `json:"required_agent,omitempty"`  // restricts auto-dispatch & next_ready steals to matching member Agent
	CapabilityTags        []string                   `json:"capability_tags,omitempty"` // optional capability tags required on assigned worker
	OwnedPaths            []string                   `json:"owned_paths,omitempty"`     // shared-filesystem path leases preventing concurrent overlap
	ReadPaths             []string                   `json:"read_paths,omitempty"`      // shared-filesystem read path leases (compatible with review_pin & other readers)
	ReadOnly              bool                       `json:"read_only,omitempty"`       // explicitly allows empty OwnedPaths on WorkspaceInherit child tasks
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
	DissentPolicy         string                     `json:"dissent_policy"` // block | block_fast | record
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
	CreatedAt             time.Time                  `json:"created_at"`
	UpdatedAt             time.Time                  `json:"updated_at"`
}

// AccordOptionSpec describes one competing option in an Accord.
type AccordOptionSpec struct {
	ID                      string   `json:"id"`
	Title                   string   `json:"title"`
	Disposition             string   `json:"disposition,omitempty"`
	RequireEvidenceTasks    []string `json:"require_evidence_tasks,omitempty"`
	RequireAccepted         bool     `json:"require_accepted,omitempty"`
	RequireNoWitnessDissent bool     `json:"require_no_witness_dissent,omitempty"`
	ExtraMandatoryRoles     []string `json:"extra_mandatory_roles,omitempty"`
}

// AccordBallotRecord tracks public voter metadata (for sealed Accords, Position
// is intentionally omitted until homomorphic tallying!).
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

// AccordProposalPolicy persists dynamic proposal-window guardrails for an
// AllowProposals Accord across SQLite and state.json restarts so voting windows
// never fail open after a daemon restart.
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

// AccordVetoRecord tracks a bounded evidence-cited veto.
type AccordVetoRecord struct {
	Voter       string    `json:"voter"`
	OptionID    string    `json:"option_id"`
	Reason      string    `json:"reason"`
	EvidenceIDs []string  `json:"evidence_ids,omitempty"`
	ReceiptHash string    `json:"receipt_hash"`
	Timestamp   time.Time `json:"timestamp"`
}

// ReleasedRationale carries one decrypted & salted-hash-verified rationale
// released after a sealed_paillier Accord reaches a terminal decided/deadlocked
// outcome with ParticipatingCount >= 2. When RevealRationaleAuthors is false
// (the default), Author, RationaleHash, and Salt MUST remain omitted and the
// slice is CSPRNG-shuffled so arrival order cannot correlate voter identity.
type ReleasedRationale struct {
	Author        string `json:"author,omitempty"`
	Text          string `json:"text"`
	RationaleHash string `json:"rationale_hash,omitempty"`
	Salt          string `json:"salt,omitempty"`
	Verified      bool   `json:"verified"`
}

// AccordRecord tracks one live or terminal Nexum Accord + AccordGate.
type AccordRecord struct {
	GateID                           string                  `json:"gate_id"`
	AccordID                         string                  `json:"accord_id"`
	Purpose                          string                  `json:"purpose"`
	Domain                           string                  `json:"domain,omitempty"`
	SubcommitteeMembers              []string                `json:"subcommittee_members,omitempty"`
	DeriveFromTasks                  []string                `json:"derive_from_tasks,omitempty"`
	Privacy                          nex.BallotPrivacy       `json:"privacy"` // public | sealed_paillier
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

// BoardEntry is one line in the Two-Plane board feed (board.jsonl / board_entries).
type BoardEntry struct {
	Seq          uint64            `json:"seq"`
	Kind         string            `json:"kind"` // chat | commitment | system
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

// AttentionQuestionAnswer carries one structured user response for a pending ask_question item.
type AttentionQuestionAnswer struct {
	QuestionIndex     int      `json:"question_index"`
	SelectedOptionIDs []string `json:"selected_option_ids,omitempty"`
	WriteInResponse   string   `json:"write_in_response,omitempty"`
	Skipped           bool     `json:"skipped,omitempty"`
}

// AttentionEvent records Zero-HITL autonomous interventions or pending human escalations.
type AttentionEvent struct {
	ID             string                      `json:"id"`
	Timestamp      time.Time                   `json:"timestamp"`
	MemberName     string                      `json:"member_name"`
	ConversationID string                      `json:"conversation_id"`
	StepIndex      uint32                      `json:"step_index,omitempty"`
	TaskName       string                      `json:"task_name,omitempty"`
	GateID         string                      `json:"gate_id,omitempty"`
	Kind           string                      `json:"kind"` // permission_resolved | question_answered | pending_permission | pending_question | accord_deadlocked | rework_exhausted | effect_quarantined | budget_threshold | spec_defect | custom | model_escalated | model_cascaded | wake | system
	Summary        string                      `json:"summary"`
	Detail         string                      `json:"detail,omitempty"`
	Questions      []lsclient.AskQuestionEntry `json:"questions,omitempty"`
	Pending        bool                        `json:"pending,omitempty"`
	TrajectoryID   string                      `json:"trajectory_id,omitempty"`
}

// SwarmSnapshot is the complete durable state of one Nexum Swarm.
type SwarmSnapshot struct {
	SwarmID                  string                   `json:"swarm_id"`
	Title                    string                   `json:"title"`
	GoalPurpose              string                   `json:"goal_purpose"`
	Constraints              string                   `json:"constraints,omitempty"`
	Status                   string                   `json:"status"`
	PermissionPolicy         string                   `json:"permission_policy"`
	AutoSettle               bool                     `json:"auto_settle,omitempty"`
	AutoDispatch             bool                     `json:"auto_dispatch,omitempty"`
	AutoEscalate             bool                     `json:"auto_escalate,omitempty"`
	EscalationLadder         []string                 `json:"escalation_ladder,omitempty"`
	MaxAutoRework            int                      `json:"max_auto_rework,omitempty"`
	AnnealingMode            string                   `json:"annealing_mode,omitempty"`
	AutoDepthDecay           bool                     `json:"auto_depth_decay,omitempty"`
	WTUOffloadCtxTokens      int                      `json:"wtu_offload_ctx_tokens,omitempty"`
	DefaultWitnessStrategy   string                   `json:"default_witness_strategy,omitempty"`
	DefaultWitnessCount      int                      `json:"default_witness_count,omitempty"`
	RequireStrictCrossFamily bool                      `json:"require_strict_cross_family,omitempty"`
	AllowPrefixStealAfterSec int                       `json:"allow_prefix_steal_after_sec,omitempty"`
	PathLeaseMode            string                    `json:"path_lease_mode,omitempty"` // downgrade_to_read_on_report (default) | hold_through_review | release_on_report
	ConstitutionalL0         string                    `json:"constitutional_l0,omitempty"`
	ConstitutionalL0Hash     string                    `json:"constitutional_l0_hash,omitempty"`
	SteeringDirectives       []PersistedSteerDirective `json:"steering_directives,omitempty"`
	SteeringEpoch            uint64                    `json:"steering_epoch,omitempty"`
	Lineage                  *SwarmLineage            `json:"lineage,omitempty"`
	Recursion                *RecursionPolicy         `json:"recursion,omitempty"`
	Budget                   *TreeBudget              `json:"budget,omitempty"`
	PruneReason              string                   `json:"prune_reason,omitempty"`
	PruneDisposition         string                   `json:"prune_disposition,omitempty"`
	PrunedAt                 *time.Time               `json:"pruned_at,omitempty"`
	WorkspaceURIs            []string                 `json:"workspace_uris,omitempty"`
	CoordinatorConvID        string                   `json:"coordinator_conversation_id"`
	SupervisorConvID         string                   `json:"supervisor_conversation_id,omitempty"`
	NexumGoalID              string                   `json:"nexum_goal_id"`
	NexumPlanHead            string                   `json:"nexum_plan_head"`
	Height                   uint64                   `json:"height"`
	BoardSeq                 uint64                   `json:"board_seq"`
	Members                  map[string]*MemberRecord `json:"members"`
	Tasks                    map[string]*TaskRecord   `json:"tasks"`
	TaskOrder                []string                 `json:"task_order,omitempty"`
	Accords                  map[string]*AccordRecord `json:"accords,omitempty"`
	AccordOrder              []string                 `json:"accord_order,omitempty"`
	SeededBlackboard         []BlackboardEntry        `json:"seeded_blackboard,omitempty"`
	Attention                []AttentionEvent         `json:"attention,omitempty"`
	RuntimeMetrics           *SwarmRuntimeMetrics     `json:"runtime_metrics,omitempty"`
	GoalStoreMode            string                   `json:"goal_store_mode,omitempty"` // default | sharded
	ConsensusMode            string                   `json:"consensus_mode,omitempty"`  // single | majority | bft
	ProtocolVersion          int                      `json:"protocol_version,omitempty"`
	ThresholdT               int                      `json:"threshold_t,omitempty"`
	ThresholdN               int                      `json:"threshold_n,omitempty"`
	EpochHeight              uint64                   `json:"epoch_height,omitempty"`
	EpochHead                string                   `json:"epoch_head,omitempty"`
	StateRoot                string                   `json:"state_root,omitempty"`
	CreatedAt                time.Time                `json:"created_at"`
	UpdatedAt                time.Time                `json:"updated_at"`
}

// SwarmRuntimeMetrics tracks peak member concurrency and cumulative duty-cycle
// occupancy durations for a Nexum Swarm.
type SwarmRuntimeMetrics struct {
	PeakConcurrentWorking int        `json:"peak_concurrent_working,omitempty"`
	PeakConcurrentWaiting int        `json:"peak_concurrent_waiting,omitempty"`
	PeakTotalMembers      int        `json:"peak_total_members,omitempty"`
	WorkingMemberMs       int64      `json:"working_member_ms,omitempty"`
	WaitingMemberMs       int64      `json:"waiting_member_ms,omitempty"`
	LastSampleAt          *time.Time `json:"last_sample_at,omitempty"`
}

// ProofVerificationItem reports offline verification of one TaskHandoff or AccordBundle.
type ProofVerificationItem struct {
	Kind            string                               `json:"kind"` // task_handoff | accord_bundle | causal_sod | two_phase_sealed_accord | two_phase_threshold_accord | streaming_work_report | protocol_v3_transcript | epoch_chain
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

// SwarmProofReport is returned by VerifySwarmProofs.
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

// TaskRef uniquely identifies a task across nested swarms without holding locks.
type TaskRef struct {
	SwarmID  string `json:"swarm_id"`
	TaskName string `json:"task_name"`
}

// PendingReclaimSpec stores deferred gen+1 reclaim parameters while a rejected
// task waits in TaskStatusWaitingPaths for conflicting readers/writers to drain.
type PendingReclaimSpec struct {
	Caller    string    `json:"caller"`
	Assignee  string    `json:"assignee"`
	Witnesses []string  `json:"witnesses,omitempty"`
	Reason    string    `json:"reason,omitempty"`
	QueuedAt  time.Time `json:"queued_at,omitempty"`
}

// SwarmLineage captures immutable fractal nesting metadata, signed delegation
// provenance, and direct child pointers for a nested Nexum Swarm.
type SwarmLineage struct {
	RootSwarmID         string            `json:"root_swarm_id,omitempty"`
	ParentSwarmID       string            `json:"parent_swarm_id,omitempty"`
	ParentTaskName      string            `json:"parent_task_name,omitempty"`
	ParentTaskID        string            `json:"parent_task_id,omitempty"`
	ParentGeneration    uint64            `json:"parent_generation,omitempty"`
	ParentMember        string            `json:"parent_member,omitempty"`
	ParentCoordinatorID string            `json:"parent_coordinator_pub_id,omitempty"`  // 64-hex Ed25519 ID of parent worker W
	ParentCoordConvID   string            `json:"parent_coordinator_conv_id,omitempty"` // convID parity check across isolated per-swarm KeyVaults
	VerifierPoolSwarmID string            `json:"verifier_pool_swarm_id,omitempty"`     // lazy ancestor pool; attached only on task assignment
	AncestorTasks       []TaskRef         `json:"ancestor_tasks,omitempty"`             // immutable (max len = MaxDepth), lock-free AllowParallelBranch-safe exemption
	AncestorWitnessIDs  []string          `json:"ancestor_witness_conv_ids,omitempty"`  // ancestor RequiredWitnesses forbidden as workers/coordinators in subtree
	Depth               int               `json:"depth,omitempty"`
	PathEnvelope        []string                `json:"path_envelope,omitempty"` // narrowed from parent task OwnedPaths (relative, no "..", no non-trailing globs)
	ParentLease         *nex.ParentLeaseRef     `json:"parent_lease,omitempty"`
	SubLeaseEnvelope    *nex.AttenuatedEnvelope `json:"sublease_envelope,omitempty"`
	DelegationGrant     *DelegationGrant        `json:"delegation_grant,omitempty"`
	DelegationGrantHash string            `json:"delegation_grant_hash,omitempty"` // ALSO committed inside child GoalSpec.ConstraintsHash
	GrantChain          []DelegationGrant `json:"grant_chain,omitempty"`           // ancestor chain back to root for remote offline verification
	LineageConvIDs      []string          `json:"lineage_conv_ids,omitempty"`      // ancestor coordinator convIDs for cycle rejection (max len = MaxDepth)
	ChildSwarmIDs       []string          `json:"child_swarm_ids,omitempty"`
	RemoteParentPeer    string            `json:"remote_parent_peer,omitempty"` // Comlink parent peer number for remote blackboard_promote
	// Live inactivity timestamp is tracked atomically via rootTreeTracker.lastActivityUnixNano[swarmID]
	// (persisted periodically as LastActivityAt without acquiring parent ls.mu on touch).
	LastActivityAt time.Time `json:"last_activity_at,omitempty"`
}

// DelegationGrant is the parent authority's signed Ed25519 grant authorizing a
// leased worker to sprout a child Nexum swarm with bounded scope and policy.
type DelegationGrant struct {
	Version            int             `json:"version"` // 1
	Nonce              string          `json:"nonce"`   // 32-hex CSPRNG anti-replay nonce
	RootSwarmID        string          `json:"root_swarm_id"`
	ParentSwarmID      string          `json:"parent_swarm_id"`
	ParentGoalID       string          `json:"parent_goal_id"`
	ParentTaskID       string          `json:"parent_task_id"`
	ParentGeneration   uint64          `json:"parent_generation"`
	ParentAuthority    string          `json:"parent_authority_pub_id"` // must equal ParentAuthorityPub.ID()
	ParentAuthorityPub nex.Public      `json:"parent_authority_pub"`    // full Ed25519 pubkey bytes for remote verification
	DelegatePubID      string          `json:"delegate_pub_id"`         // worker W's Ed25519 key in child swarm (and sole Planner in child GoalSpec)
	ChildSwarmID       string          `json:"child_swarm_id"`
	Depth              int             `json:"depth"`
	RemoteMemberQuota  int             `json:"remote_member_quota,omitempty"` // bounded MaxTreeMembers sub-quota for remote Comlink hosts
	PathEnvelope       []string        `json:"path_envelope,omitempty"`
	Policy             RecursionPolicy `json:"policy"`
	Budget             TreeBudget      `json:"budget"`
	IssuedAtUTC        string          `json:"issued_at_utc"`            // RFC3339Nano canonical string (no time.Time serializer drift)
	ExpiresAtUTC       string          `json:"expires_at_utc,omitempty"` // optional RFC3339Nano hard grant expiry
	SignatureHex       string          `json:"signature_hex"`            // Ed25519 over deterministic canonical preimage sans signature_hex with domain "nectere/delegation/v1"
}

// RecursionPolicy bounds fractal nesting depth, fan-out, members, concurrency,
// cost tier rank, and child TTLs across a swarm tree.
type RecursionPolicy struct {
	MaxDepth             int    `json:"max_depth"`
	MaxChildrenPerNode   int    `json:"max_children_per_node"`
	MaxActiveSwarms      int    `json:"max_active_swarms"`
	MaxTreeMembers       int    `json:"max_tree_members"`
	MaxConcurrentActive  int    `json:"max_concurrent_active"`             // tree-wide; local host also bounded by NECTERE_MAX_LOCAL_ACTIVE
	MaxCostTierRank      int    `json:"max_cost_tier_rank,omitempty"`      // 1..4 (cost.go)
	DefaultChildShareBps uint16 `json:"default_child_share_bps,omitempty"` // 0..10000; 0 = shared root pool (no exponential decay, canonical integer)
	IdleTTLSeconds       int    `json:"idle_ttl_seconds,omitempty"`        // default 900; reap subtree after inactivity (paused while queued)
	TTLSeconds           int    `json:"ttl_seconds,omitempty"`             // default 0; optional hard wall-clock cutoff
	AllowParallelBranch  bool   `json:"allow_parallel_branches,omitempty"`
}

// TreeBudget anchors authoritative token/unit ceilings in a shared monotonic
// root tracker (highWaterByConv[convID] inside internal/swarm/usage_tracker.go).
// CostTier -> weight multipliers: trivial/tier1=1, standard/tier2=2, complex/tier3=4, critical/tier4=8.
type TreeBudget struct {
	MaxTokens         uint64 `json:"max_tokens,omitempty"`
	UsedTokens        uint64 `json:"used_tokens,omitempty"`
	MaxWeightedUnits  uint64 `json:"max_weighted_units,omitempty"`
	UsedWeightedUnits uint64 `json:"used_weighted_units,omitempty"`
	BaselineTokens    uint64 `json:"baseline_tokens,omitempty"` // parent conv snapshot at child sprout for OptionalCapTokens
	OptionalCapTokens uint64 `json:"optional_cap_tokens,omitempty"`
	OptionalCapUnits  uint64 `json:"optional_cap_units,omitempty"`
	Warned80          bool   `json:"warned_80,omitempty"`
	AllocatedTokens   uint64 `json:"allocated_tokens,omitempty"`
	LedgerSeq         uint64 `json:"ledger_seq,omitempty"`
	LedgerReceiptHead string `json:"ledger_receipt_head,omitempty"`
	LedgerStateRoot   string `json:"ledger_state_root,omitempty"`
	IdleTTLSeconds    int    `json:"idle_ttl_seconds,omitempty"`
	DeadlineAtUTC     string `json:"deadline_at_utc,omitempty"` // empty unless hard TTLSeconds > 0 was configured
}

// RollupHandoffRef pins a direct child leaf TaskHandoff inside ChildSwarmProofRollup.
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

// RollupAccordRef pins a terminal AccordBundle inside ChildSwarmProofRollup.
type RollupAccordRef struct {
	GateID          string          `json:"gate_id"`
	AccordID        string          `json:"accord_id"`
	Head            string          `json:"head"`
	Phase           nex.AccordPhase `json:"phase"`
	WinningOptionID string          `json:"winning_option_id,omitempty"`
	Sealed          bool            `json:"sealed,omitempty"`
}

// ChildRollupRef keeps ChildSwarmProofRollup Merkle-shallow (O(direct children)).
// For remote Comlink child swarms, RemoteProofBundleSHA256 pins a gzipped JSON
// RemoteChildProofArchive stored in the parent ArtifactStore (DelegationGrant,
// GoalPlan, exported TaskHandoffs, AccordBundles, sorted DescendantWorkerPubIDs,
// and nested remote archives) so root VerifySwarmTree works 100% offline.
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

// ChildSwarmProofRollup is the signed Merkle-shallow cryptographic summary of a
// child swarm pinned into its parent task's ExecutionAttestation.MetadataHash
// and WorkReport.Manifest.Outputs.
type ChildSwarmProofRollup struct {
	Version                         int                `json:"version"` // 1 (inline pub IDs <= 64 KiB) or 2 (gzip+json artifact in ArtifactStore)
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
	DescendantWorkerPubIDs          []string           `json:"descendant_worker_pub_ids,omitempty"`          // Version 1: sorted, deduped, <=MaxTreeMembers (<=64 KiB) inline for offline disjointness checks
	DescendantWorkersArtifactSHA256 string             `json:"descendant_workers_artifact_sha256,omitempty"` // Version 2: SHA-256 of gzip+json sorted unique pub IDs stored in ArtifactStore
	DescendantWorkersEncoding       string             `json:"descendant_workers_encoding,omitempty"`        // Version 2: "gzip+json"
	DescendantWorkerConvIDs         []string           `json:"descendant_worker_conv_ids"`                   // sorted, deduped cross-vault identity parity
	DescendantWorkersDigest         string             `json:"descendant_workers_digest"`                    // SHA-256 of canonical sorted DescendantWorkerPubIDs
	DescendantWorkerCount           int                `json:"descendant_worker_count"`
	ResourceTotals                  nex.ResourceUse    `json:"resource_totals"`
	SealedAtUTC                     string             `json:"sealed_at_utc"`
	SignatureHex                    string             `json:"signature_hex"` // Ed25519 signed by child @coordinator over domain "nectere/rollup/v1"
}

// RemoteChildProofArchive is a self-contained proof bundle stored as gzipped
// JSON in the parent ArtifactStore (pinned by RemoteProofBundleSHA256) so root
// VerifySwarmTree can verify remote Comlink child subtrees 100% offline.
type RemoteChildProofArchive struct {
	Version                  int                                 `json:"version"` // 1 (backward-compatible with optional v3 proof slices)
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

// ConvMembership identifies one active or historical swarm membership for a conversation.
type ConvMembership struct {
	SwarmID        string `json:"swarm_id"`
	MemberName     string `json:"member_name"`
	Role           string `json:"role"`
	Depth          int    `json:"depth"`
	ParentSwarmID  string `json:"parent_swarm_id,omitempty"`
	ParentTaskName string `json:"parent_task_name,omitempty"`
}

// PendingReviewItem summarizes one reported/partially-reviewed task awaiting the caller's WitnessReview.
type PendingReviewItem struct {
	TaskName           string `json:"task_name"`
	Assignee           string `json:"assignee"`
	Digest             string `json:"digest,omitempty"`
	Size               uint64 `json:"size,omitempty"`
	Summary            string `json:"summary,omitempty"`
	AcceptanceCriteria string `json:"acceptance_criteria,omitempty"`
}

// PendingAccordItem summarizes an open Accord awaiting the caller's ballot.
type PendingAccordItem struct {
	GateID  string   `json:"gate_id"`
	Privacy string   `json:"privacy"`
	Purpose string   `json:"purpose,omitempty"`
	Options []string `json:"options,omitempty"`
}

// PendingMentionItem summarizes one unread board mention targeting the caller.
type PendingMentionItem struct {
	Seq      uint64 `json:"seq"`
	Kind     string `json:"kind"`
	Action   string `json:"action,omitempty"`
	Author   string `json:"author"`
	TaskName string `json:"task_name,omitempty"`
	Text     string `json:"text"`
}

// PendingWork enumerates blocking actionable work preventing a member from parking via MarkWait
// (PendingReviews, PendingResolves, OpenAccords, UnreadMentions) plus advisory ActiveTasks.
type PendingWork struct {
	ActiveTasks     []string             `json:"active_tasks,omitempty"`
	PendingReviews  []PendingReviewItem  `json:"pending_reviews,omitempty"`
	PendingResolves []string             `json:"pending_resolves,omitempty"`
	OpenAccords     []PendingAccordItem  `json:"open_accords,omitempty"`
	UnreadMentions  []PendingMentionItem `json:"unread_mentions,omitempty"`
}

// HasBlocking reports whether actionable unread work exists that prevents parking.
// ActiveTasks are advisory (a blocked lease-holder may park via MarkWait and resume when woken).
func (p *PendingWork) HasBlocking() bool {
	if p == nil {
		return false
	}
	return len(p.PendingReviews) > 0 ||
		len(p.PendingResolves) > 0 ||
		len(p.OpenAccords) > 0 ||
		len(p.UnreadMentions) > 0
}

// Empty reports whether neither blocking actionable work nor advisory ActiveTasks exist.
func (p *PendingWork) Empty() bool {
	if p == nil {
		return true
	}
	return !p.HasBlocking() && len(p.ActiveTasks) == 0
}

// WaitResult is returned by MarkWait. It embeds *MemberRecord for backward
// compatibility with callers accessing MemberRecord fields directly, while
// reporting whether parking succeeded or was refused due to PendingWork.
type WaitResult struct {
	*MemberRecord
	Parked      bool         `json:"parked"`
	Reason      string       `json:"reason,omitempty"`
	PendingWork *PendingWork `json:"pending_work,omitempty"`
}

// BoardDigest summarizes a window of board entries grouped by kind/action along
// with the caller's immediate pending actions and mentions.
type BoardDigest struct {
	KindCounts     map[string]int `json:"kind_counts"`
	ActionCounts   map[string]int `json:"action_counts"`
	PendingActions []string       `json:"pending_actions,omitempty"`
	MentionsForMe  []BoardEntry   `json:"mentions_for_me,omitempty"`
}

// SwarmSummary is a lightweight, zero-deep-clone metadata view of one swarm for UI lists.
type SwarmSummary struct {
	SwarmID           string    `json:"swarm_id"`
	Title             string    `json:"title"`
	GoalPurpose       string    `json:"goal_purpose"`
	Status            string    `json:"status"`
	PermissionPolicy  string    `json:"permission_policy"`
	CoordinatorConvID string    `json:"coordinator_conversation_id"`
	NexumGoalID       string    `json:"nexum_goal_id"`
	NexumPlanHead     string    `json:"nexum_plan_head"`
	BoardSeq          uint64    `json:"board_seq"`
	MemberCount       int       `json:"member_count"`
	ActiveMembers     int       `json:"active_members"`
	TaskCount         int       `json:"task_count"`
	AcceptedTasks     int       `json:"accepted_tasks"`
	OpenAccords       int       `json:"open_accords"`
	TotalAccords      int       `json:"total_accords"`
	PendingAttention  int       `json:"pending_attention"`
	Depth             int       `json:"depth,omitempty"`
	ParentSwarmID     string    `json:"parent_swarm_id,omitempty"`
	ParentTaskName    string    `json:"parent_task_name,omitempty"`
	PruneReason       string    `json:"prune_reason,omitempty"`
	PruneDisposition  string    `json:"prune_disposition,omitempty"`
	GoalStoreMode     string    `json:"goal_store_mode,omitempty"`
	ConsensusMode     string    `json:"consensus_mode,omitempty"`
	ProtocolVersion   int       `json:"protocol_version,omitempty"`
	EpochHeight       uint64    `json:"epoch_height,omitempty"`
	CreatedAt         time.Time `json:"created_at"`
	UpdatedAt         time.Time `json:"updated_at"`
}

// SwarmTreeNode is the nested tree projection returned by BuildSwarmTreeSummary
// for GET /api/swarms/{id}/tree and `dag-ctl swarm tree <id>`.
type SwarmTreeNode struct {
	Summary   SwarmSummary     `json:"summary"`
	Lineage   *SwarmLineage    `json:"lineage,omitempty"`
	Budget    *TreeBudget      `json:"budget,omitempty"`
	BudgetPct float64          `json:"budget_pct"`
	Children  []*SwarmTreeNode `json:"children,omitempty"`
}

// SwarmCounts summarizes active, completed, cancelled, and total swarm counts without cloning snapshots.
type SwarmCounts struct {
	Active    int `json:"active"`
	Completed int `json:"completed"`
	Cancelled int `json:"cancelled"`
	Total     int `json:"total"`
}

// TaskDiscoveryInfo maps a Nexum CoordinationStore.DiscoverGoal entry back to swarm task names.
type TaskDiscoveryInfo struct {
	TaskName             string `json:"task_name"`
	TaskID               string `json:"task_id"`
	Status               string `json:"status"` // unclaimed | active | reclaimable | accepted
	Generation           uint64 `json:"generation"`
	LeaseUntilHeight     uint64 `json:"lease_until_height,omitempty"`
	DependenciesReady    bool   `json:"dependencies_ready"`
	DependenciesMismatch bool   `json:"dependencies_mismatch,omitempty"`
	GatesReady           bool   `json:"gates_ready"`
	GatesMismatch        bool   `json:"gates_mismatch,omitempty"`
}

// SwarmGoalDiscovery wraps CoordinationStore.DiscoverGoal telemetry for a swarm.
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

// SwarmStoreStats aggregates Nexum v2.3.1 Store.Stats() across all 4 stores (Goal, Protocol, Coordination, Accord)
// along with optional SQLite page-cache accounting.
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

// IsValidMemberRole reports whether role is a recognized Nectere swarm member role.
func IsValidMemberRole(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case RoleCoordinator, RoleWorker, RoleVerifier, RolePlanner,
		RoleBroker, RoleHealer, RoleOperator, RoleAccordCompiler, RoleActuator:
		return true
	default:
		return false
	}
}

// IsSpawnableMemberRole reports whether role may be assigned to a spawned non-coordinator member.
func IsSpawnableMemberRole(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case RoleWorker, RoleVerifier, RolePlanner,
		RoleBroker, RoleHealer, RoleOperator, RoleAccordCompiler, RoleActuator:
		return true
	default:
		return false
	}
}

// IsAttenuatedSubRole reports whether role is one of the 5 NC-1 attenuated operational sub-roles.
func IsAttenuatedSubRole(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case RoleBroker, RoleHealer, RoleOperator, RoleAccordCompiler, RoleActuator:
		return true
	default:
		return false
	}
}

// IsWorkerLikeRole reports whether role represents a non-verifier, non-coordinator execution/planning
// or attenuated operational member (used for cross-tree witness independence & worker-width counting).
func IsWorkerLikeRole(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case RoleWorker, RolePlanner,
		RoleBroker, RoleHealer, RoleOperator, RoleAccordCompiler, RoleActuator:
		return true
	default:
		return false
	}
}

// IsDispatchableWorkerRole reports whether a member with this role may auto-claim/execute leased tasks.
// RoleHealer is excluded because liveness healers only execute attenuated recovery verbs and never claim tasks.
func IsDispatchableWorkerRole(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case RoleWorker, RoleBroker, RoleOperator, RoleAccordCompiler, RoleActuator:
		return true
	default:
		return false
	}
}

// NormalizeMemberPermissions validates and deduplicates explicit member permission grants.
// Unknown permission tokens are rejected fail-closed.
func NormalizeMemberPermissions(perms []string) ([]string, error) {
	if len(perms) == 0 {
		return nil, nil
	}
	var out []string
	for _, raw := range perms {
		p := strings.ToLower(strings.TrimSpace(raw))
		if p == "" {
			continue
		}
		switch p {
		case PermitAssignWitnesses, PermitExternalEffects:
			if !slices.Contains(out, p) {
				out = append(out, p)
			}
		default:
			return nil, fmt.Errorf("unknown member permission %q (valid: %s, %s)", raw, PermitAssignWitnesses, PermitExternalEffects)
		}
	}
	return out, nil
}

// MemberCanAssignWitnesses reports whether mem is authorized to set or override
// TaskRecord.RequiredWitnesses. Strictly restricted to RoleCoordinator or members
// holding an explicit coordinator-delegated PermitAssignWitnesses grant.
func MemberCanAssignWitnesses(mem *MemberRecord) bool {
	if mem == nil {
		return false
	}
	if mem.Role == RoleCoordinator {
		return true
	}
	return slices.Contains(mem.Permissions, PermitAssignWitnesses)
}

// MemberCanInvokeExternalEffect reports whether mem is authorized to invoke
// capability-fenced nex_external_effect for namespace (empty namespace checks
// general/status/list/reconcile eligibility). Strictly denies RoleVerifier and
// killed members fail-closed.
func MemberCanInvokeExternalEffect(mem *MemberRecord, namespace string) bool {
	if mem == nil || mem.State == MemberStateKilled {
		return false
	}
	if mem.Role == RoleVerifier {
		return false
	}
	if mem.Role == RoleCoordinator {
		return true
	}
	ns := strings.ToLower(strings.TrimSpace(namespace))
	hasExplicitNamespaceTags := false
	namespaceMatched := false
	hasWildcardTag := false
	for _, rawTag := range mem.CapabilityTags {
		tag := strings.ToLower(strings.TrimSpace(rawTag))
		switch {
		case tag == "external_effect" || tag == "external_effects" || tag == "effect:*":
			hasWildcardTag = true
		case strings.HasPrefix(tag, "effect:"):
			scopedNS := strings.TrimSpace(strings.TrimPrefix(tag, "effect:"))
			if scopedNS != "" {
				hasExplicitNamespaceTags = true
				if ns == "" || scopedNS == ns {
					namespaceMatched = true
				}
			}
		}
	}
	if slices.Contains(mem.Permissions, PermitExternalEffects) {
		if hasExplicitNamespaceTags && !hasWildcardTag && ns != "" {
			return namespaceMatched
		}
		return true
	}
	if mem.Role == RoleActuator {
		if hasExplicitNamespaceTags && !hasWildcardTag && ns != "" {
			return namespaceMatched
		}
		return true
	}
	if !IsWorkerLikeRole(mem.Role) {
		return false
	}
	if hasWildcardTag {
		return true
	}
	if hasExplicitNamespaceTags {
		return namespaceMatched
	}
	return false
}

// NormalizeQuotaClass canonicalizes a quota_class token into one of the known classes
// (zero_token, trivial, standard, complex, critical, verifier, worker). Unknown values return "".
func NormalizeQuotaClass(qc string) string {
	switch strings.ToLower(strings.TrimSpace(qc)) {
	case "zero_token", "zero-token", "zerotoken", "executable", "deterministic":
		return QuotaClassZeroToken
	case "trivial", "lite", "flash_lite", "flash-lite", "scout":
		return QuotaClassTrivial
	case "standard", "std", "broker", "healer", "operator", "actuator":
		return QuotaClassStandard
	case "complex", "accord_compiler", "accord-compiler":
		return QuotaClassComplex
	case "critical", "orchestrator":
		return QuotaClassCritical
	case "verifier", "witness", "auditor":
		return QuotaClassVerifier
	case "worker", "default":
		return QuotaClassWorker
	default:
		return ""
	}
}

// EffectiveQuotaClass returns the normalized quota_class when explicitly set, or derives
// the canonical fallback quota_class from role (preserving backward-compatible verifier/worker behavior).
func EffectiveQuotaClass(quotaClass, role string) string {
	if norm := NormalizeQuotaClass(quotaClass); norm != "" {
		return norm
	}
	switch strings.ToLower(strings.TrimSpace(role)) {
	case RoleVerifier:
		return QuotaClassVerifier
	case RoleBroker, RoleHealer, RoleOperator, RoleActuator:
		return QuotaClassStandard
	case RoleAccordCompiler:
		return QuotaClassComplex
	default:
		return QuotaClassWorker
	}
}

// UsesVerifierReserve reports whether a member's quota_class/role is permitted to draw
// from the 40% VerifierReservePct bottom reserve on single-bucket 3P families.
func UsesVerifierReserve(quotaClass, role string) bool {
	return EffectiveQuotaClass(quotaClass, role) == QuotaClassVerifier
}
