// Package critic implements the Pillar 3 targeted Evidence Critic Cogito:
// a strictly read-only, zero-LLM pre-submission and pre-review advisory critic
// that compares acceptance_criteria clauses against reported EvidenceRefs,
// BuildBroker receipts, and artifact headings using a deterministic checklist
// baseline, a calibrated learned critic, compiled Fari 2 gating, and
// conditional 2-of-3 panel voting.
//
// Authority invariants:
//   - The critic NEVER accepts tasks and NEVER replaces independent witnesses.
//   - The critic NEVER invokes language models, network calls, or filesystem writes.
//   - The critic NEVER consumes held-out or hidden-test answers (fail-closed abstention).
//   - The 3rd panel reader is invoked ONLY on material disagreement between readers 0 and 1.
package critic

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic/internal/criticf5"
)

const (
	// SchemaVersion identifies the embedded PanelModel JSON schema.
	SchemaVersion = 1

	// AuthorityModeAdvisoryOnly is the sole authority mode permitted by critic.fari.
	AuthorityModeAdvisoryOnly = "advisory_only"

	// DefaultCheckThresholdBPS is the default calibrated risk threshold (in basis points)
	// above which the critic recommends a permitted verification check.
	DefaultCheckThresholdBPS uint64 = 4500

	// DefaultDisagreeDeltaBPS is the default risk-BPS delta between reader 0 and reader 1
	// that constitutes material disagreement even when both emit the same non-abstain verdict.
	DefaultDisagreeDeltaBPS uint64 = 1500

	// FeatureCount is the fixed bounded feature dimension for the learned evidence critic.
	FeatureCount = 16

	// Bounded scanning caps to keep pure-Go execution deterministic and sub-millisecond.
	MaxCriteriaBytes = 16384
	MaxBodyBytes     = 65536
	MaxSummaryBytes  = 8192
	MaxClauses       = 32
	MaxHeadings      = 64
	MaxReceipts      = 64
	MaxEvidenceRefs  = 128
)

var (
	// ErrInvalidPanel indicates a misconfigured panel (e.g., nil reader).
	ErrInvalidPanel = errors.New("critic: invalid reader panel")
	// ErrInvalidModel indicates invalid or non-finite learned critic weights.
	ErrInvalidModel = errors.New("critic: invalid learned critic model")
)

// Verdict is the strictly advisory output of the Evidence Critic.
// No Verdict value ever accepts a task or overrides an independent witness.
type Verdict string

const (
	// VerdictPassAdvisory indicates no missing acceptance evidence was detected.
	// This is strictly advisory and NEVER accepts a task or replaces witness review.
	VerdictPassAdvisory Verdict = "pass_advisory"
	// VerdictRequestCheck indicates missing/weak acceptance evidence or elevated
	// defect risk, accompanied by permitted read-only check recommendations.
	VerdictRequestCheck Verdict = "request_check"
	// VerdictAbstain indicates fail-closed abstention (invalid input, held-out
	// reference detected, no criteria, panel error, or unresolved 3-way split).
	VerdictAbstain Verdict = "abstain"
)

// Valid reports whether v is one of the three known advisory verdicts.
func (v Verdict) Valid() bool {
	if len(v) > 32 || !utf8.ValidString(string(v)) {
		return false
	}
	return criticf5.VerdictValid(string(v))
}

// ReviewStage identifies where the strictly read-only critic ran.
type ReviewStage string

const (
	StagePreSubmission ReviewStage = "pre_submission"
	StagePreReview     ReviewStage = "pre_review"
)

// ReaderKind classifies a reader in the 2-of-3 panel.
type ReaderKind string

const (
	ReaderKindChecklist  ReaderKind = "checklist"
	ReaderKindLearned    ReaderKind = "learned"
	ReaderKindTieBreaker ReaderKind = "tiebreaker"
	ReaderKindCustom     ReaderKind = "custom"
)

// ClauseCategory classifies a parsed acceptance_criteria clause.
type ClauseCategory string

const (
	ClauseCategoryTest     ClauseCategory = "test_verification"
	ClauseCategoryFari     ClauseCategory = "fari_codegen"
	ClauseCategoryHygiene  ClauseCategory = "hygiene_security"
	ClauseCategoryBuild    ClauseCategory = "build_compilation"
	ClauseCategoryArtifact ClauseCategory = "artifact_section"
	ClauseCategoryBehavior ClauseCategory = "behavioral_contract"
	ClauseCategoryGeneral  ClauseCategory = "general"
)

// ClauseStatus reports whether a parsed acceptance clause is supported by evidence.
type ClauseStatus string

const (
	ClauseSupported    ClauseStatus = "supported"
	ClauseWeakEvidence ClauseStatus = "weak_evidence"
	ClauseMissing      ClauseStatus = "missing"
)

// GapReason classifies why an acceptance clause lacks complete supporting evidence.
type GapReason string

const (
	GapNone                       GapReason = ""
	GapFailedReceipt              GapReason = "failed_receipt"
	GapUnverifiedReceiptSignature GapReason = "unverified_receipt_signature"
	GapMissingTestReceipt         GapReason = "missing_test_receipt"
	GapMissingRaceFlag            GapReason = "missing_race_flag"
	GapMissingFariCheck           GapReason = "missing_fari_check"
	GapMissingHygieneCheck        GapReason = "missing_hygiene_check"
	GapMissingBuildReceipt        GapReason = "missing_build_receipt"
	GapMissingDigest              GapReason = "missing_digest"
	GapMissingEvidenceRef         GapReason = "missing_evidence_ref"
	GapMissingArtifactHeading     GapReason = "missing_artifact_heading"
	GapUnmatchedClause            GapReason = "unmatched_clause"
)

// CheckKind names a permitted read-only verification check the critic may recommend.
// Every CheckKind is validated against critic.fari's check_permitted allowlist.
type CheckKind string

const (
	CheckRunTests               CheckKind = "run_tests"
	CheckRunRaceTests           CheckKind = "run_race_tests"
	CheckVerifyFariCodegen      CheckKind = "verify_fari_codegen"
	CheckHygieneLeaks           CheckKind = "check_hygiene_leaks"
	CheckAttachBuildReceipt     CheckKind = "attach_build_receipt"
	CheckVerifyReceiptSignature CheckKind = "verify_receipt_signature"
	CheckCiteEvidenceRef        CheckKind = "cite_evidence_ref"
	CheckAddReportSection       CheckKind = "add_report_section"
	CheckVerifySchemaDigest     CheckKind = "verify_schema_digest"
	CheckVerifyBuild            CheckKind = "verify_build"
)

// DefaultPermittedChecks returns a fresh slice of all Fari-permitted read-only checks.
func DefaultPermittedChecks() []CheckKind {
	return []CheckKind{
		CheckRunTests,
		CheckRunRaceTests,
		CheckVerifyFariCodegen,
		CheckHygieneLeaks,
		CheckAttachBuildReceipt,
		CheckVerifyReceiptSignature,
		CheckCiteEvidenceRef,
		CheckAddReportSection,
		CheckVerifySchemaDigest,
		CheckVerifyBuild,
	}
}

// IsCheckPermitted evaluates the compiled Fari 2 check_permitted decision.
func IsCheckPermitted(kind CheckKind) bool {
	res, err := CriticPolicyCheckPermitted(CriticPolicyCheckPermittedInput{
		CheckKind: string(kind),
	})
	return err == nil && res.Ruling == "grant" && res.Value == "permitted"
}

// EvidenceRef is a privacy-safe reference to a reported artifact, receipt, or checkpoint.
// Pointer-containing fields precede scalar fields for compact GC bitmaps.
type EvidenceRef struct {
	Kind   string `json:"kind"`
	RefID  string `json:"ref_id"`
	Digest string `json:"digest,omitempty"`
	Slot   string `json:"slot,omitempty"`
	Note   string `json:"note,omitempty"`
}

// ReceiptSummary is a read-only summary of a BuildBroker ExecutionReceipt.
// Pointer-containing fields precede scalar fields for compact GC bitmaps.
type ReceiptSummary struct {
	ReceiptID         string   `json:"receipt_id,omitempty"`
	Scope             string   `json:"scope,omitempty"`
	TreeSHA256        string   `json:"tree_sha256,omitempty"`
	StdoutSHA256      string   `json:"stdout_sha256,omitempty"`
	StdoutTail        string   `json:"stdout_tail,omitempty"`
	CommandArgv       []string `json:"command_argv,omitempty"`
	ExitCode          int      `json:"exit_code"`
	SignatureVerified bool     `json:"signature_verified"`
	StdoutTruncated   bool     `json:"stdout_truncated,omitempty"`
	Cached            bool     `json:"cached,omitempty"`
}

// SubmissionInput captures strictly read-only pre-submission or pre-review data.
// Held-out or hidden-test answers must never be supplied; if detected, the critic
// fails closed to VerdictAbstain.
// Pointer-containing fields precede scalar fields for compact GC bitmaps.
type SubmissionInput struct {
	TaskName           string           `json:"task_name,omitempty"`
	Purpose            string           `json:"purpose,omitempty"`
	AcceptanceCriteria string           `json:"acceptance_criteria"`
	ArtifactBody       string           `json:"artifact_body,omitempty"`
	Summary            string           `json:"summary,omitempty"`
	CostTier           string           `json:"cost_tier,omitempty"`
	Stage              ReviewStage      `json:"stage,omitempty"`
	Outcome            string           `json:"outcome,omitempty"`
	ArtifactHeadings   []string         `json:"artifact_headings,omitempty"`
	EvidenceRefs       []EvidenceRef    `json:"evidence_refs,omitempty"`
	Receipts           []ReceiptSummary `json:"receipts,omitempty"`
	OwnedPaths         []string         `json:"owned_paths,omitempty"`
	PermittedChecks    []CheckKind      `json:"permitted_checks,omitempty"`

	Generation          uint64 `json:"generation,omitempty"`
	CheckThresholdBPS   uint64 `json:"check_threshold_bps,omitempty"`
	DisagreeDeltaBPS    uint64 `json:"disagree_delta_bps,omitempty"`
	PriorReworkCount    int    `json:"prior_rework_count,omitempty"`
	ReadOnly            bool   `json:"read_only,omitempty"`
	HasHeldOutReference bool   `json:"has_held_out_reference,omitempty"`
	Abstain             bool   `json:"abstain,omitempty"`
}

// AcceptanceClause is a single parsed requirement from AcceptanceCriteria.
// Pointer-containing fields precede scalar fields.
type AcceptanceClause struct {
	ID               string         `json:"id"`
	Text             string         `json:"text"`
	Category         ClauseCategory `json:"category"`
	Keywords         []string       `json:"keywords,omitempty"`
	RequiredCommands []string       `json:"required_commands,omitempty"`
	RequiredTests    []string       `json:"required_tests,omitempty"`
	Index            int            `json:"index"`
	RequiresReceipt  bool           `json:"requires_receipt"`
	RequiresRace     bool           `json:"requires_race"`
	RequiresFari     bool           `json:"requires_fari"`
	RequiresHygiene  bool           `json:"requires_hygiene"`
	RequiresDigest   bool           `json:"requires_digest"`
}

// MissingClause identifies an acceptance clause lacking complete supporting evidence.
// Pointer-containing fields precede scalar fields.
type MissingClause struct {
	ClauseID         string         `json:"clause_id"`
	ClauseText       string         `json:"clause_text"`
	Category         ClauseCategory `json:"category"`
	Status           ClauseStatus   `json:"status"`
	GapReason        GapReason      `json:"gap_reason"`
	RecommendedCheck CheckKind      `json:"recommended_check"`
	SeverityBPS      uint64         `json:"severity_bps"`
	ClauseIndex      int            `json:"clause_index"`
}

// CheckRecommendation is a Fari-validated, strictly read-only verification check suggestion.
// Pointer-containing fields precede scalar fields.
type CheckRecommendation struct {
	Kind        CheckKind `json:"kind"`
	ClauseID    string    `json:"clause_id,omitempty"`
	Reason      string    `json:"reason"`
	CommandHint string    `json:"command_hint,omitempty"`
	Priority    int       `json:"priority"`
	Permitted   bool      `json:"permitted"`
}

// ReaderVote records one panel reader's independent advisory vote.
// Pointer-containing fields precede scalar fields.
type ReaderVote struct {
	ReaderID          string          `json:"reader_id"`
	Kind              ReaderKind      `json:"kind"`
	Verdict           Verdict         `json:"verdict"`
	Basis             string          `json:"basis,omitempty"`
	MissingClauses    []MissingClause `json:"missing_clauses,omitempty"`
	RecommendedChecks []CheckKind     `json:"recommended_checks,omitempty"`
	RawProbability    float64         `json:"raw_probability,omitempty"`
	CalibratedProb    float64         `json:"calibrated_prob,omitempty"`
	RiskBPS           uint64          `json:"risk_bps"`
	ConfidenceBPS     uint64          `json:"confidence_bps"`
}

// ParsedSnapshot is the immutable, pre-parsed read-only view handed to panel readers.
// Pointer-containing fields precede scalar fields.
type ParsedSnapshot struct {
	Input            SubmissionInput    `json:"input"`
	Clauses          []AcceptanceClause `json:"clauses"`
	Headings         []string           `json:"headings"`
	PermittedSet     map[CheckKind]bool `json:"-"`
	Checklist        ChecklistResult    `json:"checklist"`
	Features         Features           `json:"features"`
	CheckThreshold   uint64             `json:"check_threshold_bps"`
	DisagreeDeltaBPS uint64             `json:"disagree_delta_bps"`
	HeldOutDetected  bool               `json:"held_out_detected"`
}

// ChecklistResult is the deterministic checklist baseline's structured assessment.
// Pointer-containing fields precede scalar fields.
type ChecklistResult struct {
	Verdict           Verdict               `json:"verdict"`
	Basis             string                `json:"basis"`
	MissingClauses    []MissingClause       `json:"missing_clauses,omitempty"`
	RecommendedChecks []CheckRecommendation `json:"recommended_checks,omitempty"`
	RiskBPS           uint64                `json:"risk_bps"`
	CoverageBPS       uint64                `json:"coverage_bps"`
	ClauseCount       int                   `json:"clause_count"`
	SupportedCount    int                   `json:"supported_count"`
	WeakCount         int                   `json:"weak_count"`
	MissingCount      int                   `json:"missing_count"`
	PassingReceipts   int                   `json:"passing_receipts"`
	FailedReceipts    int                   `json:"failed_receipts"`
	UnverifiedReceipt int                   `json:"unverified_receipts"`
	ValidEvidenceRefs int                   `json:"valid_evidence_refs"`
	InvalidDigestRefs int                   `json:"invalid_digest_refs"`
}

// Result is the complete advisory Evidence Critic report.
// Pointer-containing fields precede scalar fields for compact GC bitmaps.
type Result struct {
	TaskName           string                `json:"task_name,omitempty"`
	Stage              ReviewStage           `json:"stage"`
	Verdict            Verdict               `json:"verdict"`
	Basis              string                `json:"basis"`
	DisagreementReason string                `json:"disagreement_reason,omitempty"`
	QuorumBasis        string                `json:"quorum_basis,omitempty"`
	ModelVersion       string                `json:"model_version"`
	PolicySHA256       string                `json:"policy_sha256"`
	Clauses            []AcceptanceClause    `json:"clauses,omitempty"`
	MissingClauses     []MissingClause       `json:"missing_clauses,omitempty"`
	RecommendedChecks  []CheckRecommendation `json:"recommended_checks,omitempty"`
	ReaderVotes        []ReaderVote          `json:"reader_votes,omitempty"`

	RiskBPS            uint64  `json:"risk_bps"`
	ChecklistRiskBPS   uint64  `json:"checklist_risk_bps"`
	LearnedRiskBPS     uint64  `json:"learned_risk_bps"`
	CoverageBPS        uint64  `json:"coverage_bps"`
	CheckThresholdBPS  uint64  `json:"check_threshold_bps"`
	DisagreeDeltaBPS   uint64  `json:"disagree_delta_bps"`
	RawProbability     float64 `json:"raw_probability"`
	CalibratedProb     float64 `json:"calibrated_prob"`
	ClauseCount        int     `json:"clause_count"`
	SupportedCount     int     `json:"supported_count"`
	WeakCount          int     `json:"weak_count"`
	MissingCount       int     `json:"missing_count"`
	ReaderCalls        int     `json:"reader_calls"`
	ThirdReaderInvoked bool    `json:"third_reader_invoked"`
	MaterialDisagree   bool    `json:"material_disagree"`
	Abstained          bool    `json:"abstained"`
	HeldOutRejected    bool    `json:"held_out_rejected"`

	// Explicit authority boundary assertions — always false by construction.
	CanAcceptTask     bool `json:"can_accept_task"`
	CanReplaceWitness bool `json:"can_replace_witness"`
	UsedLLM           bool `json:"used_llm"`
}

// Validate checks structural invariants on SubmissionInput without mutating it.
func (in SubmissionInput) Validate() error {
	stage := string(in.Stage)
	if len(stage) > 32 || !utf8.ValidString(stage) {
		stage = "invalid_stage"
	}
	switch criticf5.ValidateSubmissionInput(int64(in.PriorReworkCount), in.CheckThresholdBPS, in.DisagreeDeltaBPS, stage) {
	case 1:
		return fmt.Errorf("critic: prior_rework_count must be non-negative (%d)", in.PriorReworkCount)
	case 2:
		return fmt.Errorf("critic: check_threshold_bps %d exceeds 10000", in.CheckThresholdBPS)
	case 3:
		return fmt.Errorf("critic: disagree_delta_bps %d exceeds 10000", in.DisagreeDeltaBPS)
	case 4:
		return fmt.Errorf("critic: unsupported review stage %q", in.Stage)
	}
	return nil
}

// DetectHeldOutInput reports whether SubmissionInput attempts to pass held-out
// or hidden-test answer material into the Evidence Critic.
func DetectHeldOutInput(in SubmissionInput) bool {
	if in.HasHeldOutReference {
		return true
	}
	for _, ref := range in.EvidenceRefs {
		if containsHeldOutMarker(ref.Kind) ||
			containsHeldOutMarker(ref.RefID) ||
			containsHeldOutMarker(ref.Slot) ||
			containsHeldOutMarker(ref.Note) {
			return true
		}
	}
	for _, r := range in.Receipts {
		if containsHeldOutMarker(r.ReceiptID) || containsHeldOutMarker(r.Scope) {
			return true
		}
		for _, arg := range r.CommandArgv {
			if containsHeldOutMarker(arg) {
				return true
			}
		}
	}
	return false
}

func containsHeldOutMarker(s string) bool {
	low := strings.ToLower(strings.TrimSpace(s))
	if low == "" {
		return false
	}
	if !utf8.ValidString(low) {
		low = strings.ToValidUTF8(low, "\uFFFD")
	}
	for off := 0; off < len(low); {
		chunk := capUTF8(low[off:], 4096)
		if criticf5.ContainsHeldOutMarker(chunk) {
			return true
		}
		if off+len(chunk) >= len(low) {
			break
		}
		// Advance with overlap so no marker spanning a chunk boundary is missed.
		step := len(chunk) - 64
		if step <= 0 {
			step = len(chunk)
		}
		off += step
		for off < len(low) && !utf8.RuneStart(low[off]) {
			off++
		}
	}
	return false
}

// isLowerHex64 reports whether s is a canonical 64-character lowercase SHA-256 hex digest.
func isLowerHex64(s string) bool {
	if len(s) != 64 || !utf8.ValidString(s) {
		return false
	}
	return criticf5.IsLowerHex64(s)
}

func resolveStage(s ReviewStage) ReviewStage {
	if len(s) > 32 || !utf8.ValidString(string(s)) {
		return StagePreSubmission
	}
	return ReviewStage(criticf5.ResolveStage(string(s)))
}

func fitCriticUTF8(s string, maxBytes int) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	return capUTF8(s, maxBytes)
}

func resolvePermittedSet(requested []CheckKind) map[CheckKind]bool {
	out := make(map[CheckKind]bool, 10)
	if len(requested) == 0 {
		for _, ck := range DefaultPermittedChecks() {
			if IsCheckPermitted(ck) {
				out[ck] = true
			}
		}
		return out
	}
	for _, ck := range requested {
		// Every requested check MUST pass the Fari check_permitted allowlist.
		if IsCheckPermitted(ck) {
			out[ck] = true
		}
	}
	return out
}
