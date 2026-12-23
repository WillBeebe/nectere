// Package training implements Pillar 3's clean exposure-graded training
// contract, operational-retry vs. witness-defect separation, explicit
// root weighting, 5,000-resample root-clustered paired bootstrap evaluation,
// and deterministic pure-Go L2 + temperature/Platt calibration fitters for
// targeted Cogito models.
package training

import (
	"errors"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training/internal/trainingf5"
)

const (
	// SchemaVersion identifies the clean exposure-graded training dataset schema.
	SchemaVersion = "nectere/cogitamus-training/v1"

	// ArtifactSchemaVersion identifies the trained targeted-cogitos bundle JSON schema.
	ArtifactSchemaVersion = 1

	// DefaultBootstrapResamples is the standard paired root-clustered resample count.
	DefaultBootstrapResamples = 5000

	// DefaultBootstrapSeed provides a deterministic PRNG seed for bootstrap replay.
	DefaultBootstrapSeed uint64 = 20261222

	// MaxFeatureDim caps feature vectors accepted by exposure records and fitters.
	MaxFeatureDim = 64

	// MaxFariTextBytes caps text normalized before compiled Fari policy evaluation.
	MaxFariTextBytes = 2048
)

var (
	// ErrInvalidRecord indicates malformed, non-finite, or out-of-range training record fields.
	ErrInvalidRecord = errors.New("cogitamus/training: invalid exposure record")
	// ErrMissingChainStage indicates one of Proposal -> Arbitration -> ActualExposure -> IndependentOutcome is missing.
	ErrMissingChainStage = errors.New("cogitamus/training: missing required Proposal->Arbitration->ActualExposure->IndependentOutcome stage")
	// ErrHindsightSelfCredit indicates rejected post-hoc or unapplied self-credit labels (e.g. keep->escalate).
	ErrHindsightSelfCredit = errors.New("cogitamus/training: hindsight self-credit label rejected")
	// ErrSelfCertifiedOutcome indicates the task author or predictor self-certified an outcome without an independent witness.
	ErrSelfCertifiedOutcome = errors.New("cogitamus/training: self-certified outcome rejected")
	// ErrHeldOutLeak indicates held-out or hidden-test reference answers leaked into training data.
	ErrHeldOutLeak = errors.New("cogitamus/training: held-out reference leak rejected")
	// ErrDuplicateTaskGrade indicates more than one graded record for the same task.
	ErrDuplicateTaskGrade = errors.New("cogitamus/training: duplicate grade for single task rejected")
	// ErrInvalidRootWeight indicates missing, non-finite, non-positive, or conflicting root weights.
	ErrInvalidRootWeight = errors.New("cogitamus/training: invalid root weight")
	// ErrInfraRetryMislabel indicates an operational/infra retry was mislabeled as a witness defect.
	ErrInfraRetryMislabel = errors.New("cogitamus/training: operational/infra retry cannot be labeled as witness defect")
	// ErrBootstrapMismatch indicates paired bootstrap arms differ in task/root keys or sample size.
	ErrBootstrapMismatch = errors.New("cogitamus/training: paired bootstrap arms mismatch")
	// ErrPublicSafetyViolation indicates raw paths, emails, raw swarm IDs, or private transcript markers.
	ErrPublicSafetyViolation = errors.New("cogitamus/training: unsafe path, email, swarm id, or transcript text")
	// ErrArtifactDigest indicates a corrupt or mismatched trained parameter artifact digest.
	ErrArtifactDigest = errors.New("cogitamus/training: artifact digest mismatch")
)

// CogitoKind identifies the specialist predictor whose exposure is logged.
type CogitoKind string

const (
	CogitoReworkV2        CogitoKind = "rework_v2"
	CogitoEvidenceCritic  CogitoKind = "evidence_critic"
	CogitoDuration        CogitoKind = "duration"
	CogitoTaperCache      CogitoKind = "taper_cache"
	CogitoEligibilityWake CogitoKind = "eligibility_wake"
)

// Valid reports whether k is a supported targeted Cogito kind.
func (k CogitoKind) Valid() bool {
	if len(k) > 32 || !utf8.ValidString(string(k)) {
		return false
	}
	return trainingf5.CogitoKindValid(string(k))
}

// RetryReason separates operational/infrastructure recoveries (which never
// count as rework defects) from true independent witness defect rejections.
type RetryReason string

const (
	RetryNone RetryReason = "none"

	// Operational / infrastructure retries (never counted as model/worker defects).
	RetryInfraLeaseExpiry   RetryReason = "infra_lease_expiry"
	RetryWorkerCrash        RetryReason = "worker_crash"
	RetryDaemonRestart      RetryReason = "daemon_restart"
	RetryQuotaPreemption    RetryReason = "quota_preemption"
	RetryWitnessReplacement RetryReason = "witness_replacement"
	RetryCancellation       RetryReason = "cancellation"
	RetryNetworkTimeout     RetryReason = "network_timeout"

	// True witness defect rejections.
	RetryWitnessDissent     RetryReason = "witness_dissent"
	RetryWitnessIncomplete  RetryReason = "witness_incomplete"
	RetryEvidenceDefect     RetryReason = "evidence_defect"
	RetryVerificationFailed RetryReason = "verification_failed"
)

// IsOperationalRetry reports whether r reflects operational or infrastructure
// recovery rather than a true artifact/verification defect.
func (r RetryReason) IsOperationalRetry() bool {
	if len(r) > 64 || !utf8.ValidString(string(r)) {
		return false
	}
	return trainingf5.RetryReasonIsOperational(string(r))
}

// IsWitnessDefect reports whether r represents a true independent witness rejection.
func (r RetryReason) IsWitnessDefect() bool {
	if len(r) > 64 || !utf8.ValidString(string(r)) {
		return false
	}
	return trainingf5.RetryReasonIsWitnessDefect(string(r))
}

// Valid reports whether r is a closed RetryReason value.
func (r RetryReason) Valid() bool {
	if len(r) > 64 || !utf8.ValidString(string(r)) {
		return false
	}
	return trainingf5.RetryReasonValid(string(r))
}

// RootWeightScheme controls how task weights sum across each root swarm.
type RootWeightScheme string

const (
	// RootWeightEqualPerRoot assigns total weight 1.0 to each distinct root swarm,
	// dividing uniformly across that root's graded tasks so large roots cannot drown small ones.
	RootWeightEqualPerRoot RootWeightScheme = "equal_per_root"
	// RootWeightExplicitMap assigns total weight Dataset.RootWeights[rootID] to each root.
	RootWeightExplicitMap RootWeightScheme = "explicit_root_map"
	// RootWeightUniformTask assigns explicit finite weight 1.0 per graded task.
	RootWeightUniformTask RootWeightScheme = "uniform_task"
)

// Valid reports whether s is a supported explicit root weighting scheme.
func (s RootWeightScheme) Valid() bool {
	if len(s) > 32 || !utf8.ValidString(string(s)) {
		return false
	}
	return trainingf5.RootWeightSchemeValid(string(s))
}

// ProposalStage captures the strictly pre-arbitration model prediction.
// Pointer-bearing fields precede scalar fields for compact GC pointer bitmaps.
type ProposalStage struct {
	ProposalID     string     `json:"proposal_id"`
	Cogito         CogitoKind `json:"cogito"`
	ModelVersion   string     `json:"model_version,omitempty"`
	ProposedAction string     `json:"proposed_action"`
	AbstainReason  string     `json:"abstain_reason,omitempty"`
	Features       []float64  `json:"features"`

	RawProbability float64 `json:"raw_probability"`
	CalibratedProb float64 `json:"calibrated_probability"`
	RiskBPS        uint64  `json:"risk_bps"`
	ContextIndex   int     `json:"context_index,omitempty"`
	DurationBucket int     `json:"duration_bucket,omitempty"`
	PreClaimOnly   bool    `json:"pre_claim_only"`
	Abstained      bool    `json:"abstained,omitempty"`
}

// ArbitrationStage records deterministic Fari / coordinator gate arbitration
// applied to ProposalStage before execution.
type ArbitrationStage struct {
	ArbitrationID    string `json:"arbitration_id"`
	ArbitratedAction string `json:"arbitrated_action"`
	OverrideReason   string `json:"override_reason,omitempty"`
	GateBasis        string `json:"gate_basis,omitempty"`
	ArbitratedEffort string `json:"arbitrated_effort,omitempty"`

	Permitted  bool `json:"permitted"`
	Overridden bool `json:"overridden,omitempty"`
	Abstained  bool `json:"abstained,omitempty"`
}

// ActualExposureStage records what intervention actually ran at execution time.
type ActualExposureStage struct {
	ExposureID          string `json:"exposure_id"`
	AppliedAction       string `json:"applied_action"`
	AppliedEffort       string `json:"applied_effort,omitempty"`
	StarterBundleSHA256 string `json:"starter_bundle_sha256,omitempty"`

	AttemptCount      int   `json:"attempt_count"`
	DurationMS        int64 `json:"duration_ms,omitempty"`
	AppliedPrediction bool  `json:"applied_prediction"`
	ChecklistApplied  bool  `json:"checklist_applied,omitempty"`
	EffortEscalated   bool  `json:"effort_escalated,omitempty"`
	StarterApplied    bool  `json:"starter_applied,omitempty"`
	StarterAbstained  bool  `json:"starter_abstained,omitempty"`
}

// IndependentOutcomeStage records the single independent witness outcome for
// the task, separating operational retries from true witness defects.
type IndependentOutcomeStage struct {
	OutcomeID         string      `json:"outcome_id"`
	WitnessID         string      `json:"witness_id"`
	WitnessRole       string      `json:"witness_role"`
	LabelSource       string      `json:"label_source"`
	TargetActionClaim string      `json:"target_action_claim,omitempty"`
	RetryReason       RetryReason `json:"retry_reason"`

	FirstGenAccepted     bool `json:"first_gen_accepted"`
	AcceptedGeneration   int  `json:"accepted_generation"`
	IndependentApproved  bool `json:"independent_approved"`
	IndependentRejected  bool `json:"independent_rejected"`
	DefectObserved       bool `json:"defect_observed"`
	ReworkObserved       bool `json:"rework_observed"`
	ActualDurationBucket int  `json:"actual_duration_bucket,omitempty"`
	HeldOutReferenced    bool `json:"held_out_referenced,omitempty"`
	HindsightSynthesized bool `json:"hindsight_synthesized,omitempty"`
}

// ExposureRecord binds one task grade through the full uncontaminated chain:
// Proposal -> Arbitration -> ActualExposure -> IndependentOutcome.
type ExposureRecord struct {
	RootID       string                   `json:"root_id"`
	TaskID       string                   `json:"task_id"`
	TaskAuthorID string                   `json:"task_author_id,omitempty"`
	CostTier     string                   `json:"cost_tier,omitempty"`
	Proposal     *ProposalStage           `json:"proposal"`
	Arbitration  *ArbitrationStage        `json:"arbitration"`
	Exposure     *ActualExposureStage     `json:"actual_exposure"`
	Outcome      *IndependentOutcomeStage `json:"independent_outcome"`

	ExplicitRootWeight float64 `json:"explicit_root_weight,omitempty"`
	ReadOnly           bool    `json:"read_only,omitempty"`
}

// TaskKey uniquely identifies one graded task within a root swarm.
type TaskKey struct {
	RootID string `json:"root_id"`
	TaskID string `json:"task_id"`
}

// Clone returns a deep copy of r.
func (r ExposureRecord) Clone() ExposureRecord {
	cp := r
	if r.Proposal != nil {
		p := *r.Proposal
		if r.Proposal.Features != nil {
			p.Features = slices.Clone(r.Proposal.Features)
		}
		cp.Proposal = &p
	}
	if r.Arbitration != nil {
		a := *r.Arbitration
		cp.Arbitration = &a
	}
	if r.Exposure != nil {
		e := *r.Exposure
		cp.Exposure = &e
	}
	if r.Outcome != nil {
		o := *r.Outcome
		cp.Outcome = &o
	}
	return cp
}

// Dataset holds a cohort of exposure-graded records with explicit root weighting.
type Dataset struct {
	SchemaVersion string             `json:"schema_version"`
	DatasetID     string             `json:"dataset_id"`
	WeightScheme  RootWeightScheme   `json:"weight_scheme"`
	RootWeights   map[string]float64 `json:"root_weights,omitempty"`
	Records       []ExposureRecord   `json:"records"`
}

// OutcomeClassification is the compiled Fari classification separating true
// witness defects from operational retries and clean first-gen completions.
type OutcomeClassification struct {
	Category       string `json:"category"`
	Basis          string `json:"basis"`
	CountsAsDefect bool   `json:"counts_as_defect"`
}

// WeightedRecord pairs a validated ExposureRecord with its explicit root and
// task weights and Fari-verified defect label.
type WeightedRecord struct {
	Classification OutcomeClassification `json:"classification"`
	Record         ExposureRecord        `json:"record"`

	TaskWeight    float64 `json:"task_weight"`
	RootWeight    float64 `json:"root_weight"`
	DefectTarget  float64 `json:"defect_target"`
	RootTaskCount int     `json:"root_task_count"`
}

// RootSummary aggregates explicit weighting and defect vs. operational-retry
// counts per root cluster.
type RootSummary struct {
	RootID                string  `json:"root_id"`
	RootWeight            float64 `json:"root_weight"`
	TaskCount             int     `json:"task_count"`
	WitnessDefectCount    int     `json:"witness_defect_count"`
	OperationalRetryCount int     `json:"operational_retry_count"`
	CleanFirstGenCount    int     `json:"clean_first_gen_count"`
}

// TrainingSet is the validated, deduplicated, root-weighted exposure dataset
// produced by PrepareTrainingSet.
type TrainingSet struct {
	DatasetID     string           `json:"dataset_id"`
	PolicySHA256  string           `json:"policy_sha256"`
	WeightScheme  RootWeightScheme `json:"weight_scheme"`
	Records       []WeightedRecord `json:"records"`
	RootSummaries []RootSummary    `json:"root_summaries"`

	TotalWeight             float64 `json:"total_weight"`
	TotalDefectWeight       float64 `json:"total_defect_weight"`
	TotalWitnessDefects     int     `json:"total_witness_defects"`
	TotalOperationalRetries int     `json:"total_operational_retries"`
}

// PolicySourceSHA256 returns the SHA-256 hex digest of training/policy.fari
// compiled into policy_gen.go.
func PolicySourceSHA256() string {
	return (TrainingPolicyExposureRecordAdmissibleResult{}).SourceSHA256()
}

// DefaultDatasetID returns a canonical clean dataset identifier when empty.
func DefaultDatasetID(id string) string {
	trimmed := strings.TrimSpace(id)
	if len(trimmed) > 1024 || !utf8.ValidString(trimmed) {
		return trimmed
	}
	return trainingf5.DefaultDatasetId(trimmed)
}

func isInvalidFloat(v float64) bool {
	return trainingf5.IsInvalidFloat(v)
}

func exactASCII(s string) string {
	if len(s) > MaxFariTextBytes || !utf8.ValidString(s) {
		return "!"
	}
	return trainingf5.ExactAscii(s)
}

func fitTrainUTF8(s string, maxBytes int) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
