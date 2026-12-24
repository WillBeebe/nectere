package htmlexport

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

func fitF5UTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

const (
	// SchemaVersion is the required schema identifier for ecosystem reports.
	SchemaVersion = "agent-report/v1"

	// ProjectName is Legatus's own project identifier for self-reports.
	ProjectName = "legatus"

	// GeneratorID identifies this tool in dashboard provenance metadata.
	GeneratorID = "github.com/WillBeebe/nectere/v2/internal/htmlexport"

	// DefaultTitle is the default dashboard heading when no custom title is supplied.
	DefaultTitle = "Legatus — Local Operator Console"

	// DefaultMaxInputBytes caps single report file ingestion to guard against
	// accidental memory exhaustion on untrusted inputs (10 MiB).
	DefaultMaxInputBytes int64 = 10 << 20

	// DefaultMaxJSONDepth caps nested JSON objects/arrays during strict parsing
	// to prevent pathological indentation and stack/memory amplification.
	DefaultMaxJSONDepth = 32

	// DefaultMaxPrettyBytes caps indented JSON evidence output per report before
	// falling back to compact JSON.
	DefaultMaxPrettyBytes = 16 << 10

	// DefaultMaxFieldPrettyBytes caps indented JSON output for an individual
	// complex top-level evidence field before falling back to compact JSON.
	DefaultMaxFieldPrettyBytes = 4 << 10

	// maxSnippetBytes caps raw excerpts stored for invalid input diagnostics.
	maxSnippetBytes = 512

	// maxSearchIndexRunes caps per-card client-side search index attribute length.
	maxSearchIndexRunes = 4096

	// maxPreviewFields caps top-level summary chips shown on collapsed report cards.
	maxPreviewFields = 6
)

// Status represents the allowed health states of an agent-report/v1 report.
type Status string

const (
	StatusOK        Status = "ok"
	StatusAttention Status = "attention"
	StatusError     Status = "error"
)

// Valid reports whether s is one of the allowed agent-report/v1 status values.
func (s Status) Valid() bool {
	return StatusValid(fitF5UTF8(string(s), 64))
}

// Label returns a concise uppercase display label for the status.
func (s Status) Label() string {
	return StatusLabel(fitF5UTF8(string(s), 64))
}

// Symbol returns a non-color visual indicator paired with the status label.
func (s Status) Symbol() string {
	return StatusSymbol(fitF5UTF8(string(s), 64))
}

// DedupePolicy controls how duplicate project reports are handled during ingestion.
type DedupePolicy string

const (
	// DedupeKeep retains all valid reports and annotates duplicates explicitly.
	DedupeKeep DedupePolicy = "keep"
	// DedupeFirst retains only the first valid report per project and records
	// subsequent duplicates in SkippedDuplicates.
	DedupeFirst DedupePolicy = "first"
	// DedupeLast retains only the last valid report per project and records
	// earlier duplicates in SkippedDuplicates.
	DedupeLast DedupePolicy = "last"
)

// ParseDedupePolicy validates and parses a dedupe policy flag value.
func ParseDedupePolicy(raw string) (DedupePolicy, error) {
	if !DedupePolicyValid(fitF5UTF8(raw, 64)) {
		return "", fmt.Errorf("invalid dedupe policy %q (allowed: keep, first, last)", raw)
	}
	return DedupePolicy(NormalizeDedupePolicy(fitF5UTF8(raw, 64))), nil
}

// DuplicateKind classifies how a valid report duplicates another report.
type DuplicateKind string

const (
	DuplicateNone     DuplicateKind = ""
	DuplicateExact    DuplicateKind = "exact"
	DuplicateConflict DuplicateKind = "conflict"
)

// Report is the canonical agent-report/v1 wire structure shared across the ecosystem.
type Report struct {
	Schema  string          `json:"schema"`
	Project string          `json:"project"`
	Status  Status          `json:"status"`
	Summary string          `json:"summary"`
	Result  json.RawMessage `json:"result"`
}

// Input represents a single raw report source to ingest.
// Verification is an optional trusted local process input supplied by an
// independent verifier; Legatus never reads verification claims from Data.
type Input struct {
	Source       string
	Data         []byte
	Err          error // Optional pre-existing read error (e.g., unreadable path)
	Verification *ReportVerification
}

// Options configures report ingestion and dashboard generation.
type Options struct {
	Title            string
	Dedupe           DedupePolicy
	MaxInputBytes    int64
	MaxJSONDepth     int
	MaxPrettyBytes   int
	SkipFormatting   bool
	SpeculumInputs   []Input
	VerificationMaps []VerificationMap
	Now              func() time.Time
}

func (o Options) normalized() Options {
	out := o
	if out.Title == "" {
		out.Title = DefaultTitle
	}
	if out.Dedupe == "" {
		out.Dedupe = DedupeKeep
	}
	if out.MaxInputBytes <= 0 {
		out.MaxInputBytes = DefaultMaxInputBytes
	}
	if out.MaxJSONDepth <= 0 {
		out.MaxJSONDepth = DefaultMaxJSONDepth
	}
	if out.MaxPrettyBytes <= 0 {
		out.MaxPrettyBytes = DefaultMaxPrettyBytes
	}
	if out.Now == nil {
		out.Now = time.Now
	}
	return out
}

// Provenance records immutable origin and integrity metadata for an ingested input.
type Provenance struct {
	Source          string `json:"source"`
	InputIndex      int    `json:"input_index"`
	RawSHA256       string `json:"raw_sha256,omitempty"`
	CanonicalSHA256 string `json:"canonical_sha256,omitempty"`
	SizeBytes       int64  `json:"size_bytes"`
	IngestedAt      string `json:"ingested_at"`
}

// ShortRawSHA returns the first 12 hex characters of the raw file digest.
func (p Provenance) ShortRawSHA() string {
	if len(p.RawSHA256) <= 12 {
		return p.RawSHA256
	}
	return p.RawSHA256[:12]
}

// ShortCanonicalSHA returns the first 12 hex characters of the canonical payload digest.
func (p Provenance) ShortCanonicalSHA() string {
	if len(p.CanonicalSHA256) <= 12 {
		return p.CanonicalSHA256
	}
	return p.CanonicalSHA256[:12]
}

// EvidenceField is a single deterministic top-level entry extracted from report.result.
type EvidenceField struct {
	Key        string `json:"key"`
	Value      string `json:"value"`
	IsComplex  bool   `json:"is_complex"`
	SummaryVal string `json:"summary_val"`
}

// IngestedReport combines a validated Report with provenance, cryptographic
// verification state (strictly separate from Report.Status), duplicate metadata,
// and structured evidence prepared for safe rendering.
type IngestedReport struct {
	Report            Report             `json:"report"`
	Provenance        Provenance         `json:"provenance"`
	Verification      ReportVerification `json:"verification"`
	NormalizedProject string             `json:"normalized_project"`
	DuplicateKind     DuplicateKind      `json:"duplicate_kind,omitempty"`
	DuplicateOfIndex  int                `json:"duplicate_of_index,omitempty"`
	DuplicateOfSource string             `json:"duplicate_of_source,omitempty"`
	HasLaterDuplicate bool               `json:"has_later_duplicate,omitempty"`
	EvidenceFields    []EvidenceField    `json:"evidence_fields,omitempty"`
	PreviewFields     []EvidenceField    `json:"preview_fields,omitempty"`
	ResultPrettyJSON  string             `json:"result_pretty_json"`
	ResultKeyCount    int                `json:"result_key_count"`
	ExtraTopKeys      []string           `json:"extra_top_keys,omitempty"`
	SearchIndex       string             `json:"-"`
}

// IsDuplicate reports whether this report duplicates an earlier input.
func (r IngestedReport) IsDuplicate() bool {
	return r.DuplicateKind != DuplicateNone
}

// DuplicateFilterTag returns the normalized filter attribute for client-side filtering.
func (r IngestedReport) DuplicateFilterTag() string {
	return DuplicateFilterTag(fitF5UTF8(string(r.DuplicateKind), 32), r.HasLaterDuplicate)
}

// DuplicateBadge returns a concise human label for duplicate annotations.
func (r IngestedReport) DuplicateBadge() string {
	return DuplicateBadgeLabel(
		fitF5UTF8(string(r.DuplicateKind), 32),
		strconv.Itoa(r.DuplicateOfIndex),
		r.HasLaterDuplicate,
	)
}

// InvalidCode classifies why an input failed validation or ingestion.
type InvalidCode string

const (
	InvalidCodeReadError      InvalidCode = "read_error"
	InvalidCodeUnsafeFile     InvalidCode = "unsafe_file"
	InvalidCodeTooLarge       InvalidCode = "too_large"
	InvalidCodeTooDeep        InvalidCode = "max_depth_exceeded"
	InvalidCodeInvalidUTF8    InvalidCode = "invalid_utf8"
	InvalidCodeDuplicateKey   InvalidCode = "duplicate_key"
	InvalidCodeEmpty          InvalidCode = "empty_input"
	InvalidCodeInvalidJSON    InvalidCode = "invalid_json"
	InvalidCodeTrailingData   InvalidCode = "trailing_data"
	InvalidCodeInvalidType    InvalidCode = "invalid_type"
	InvalidCodeInvalidSchema  InvalidCode = "invalid_schema"
	InvalidCodeInvalidStatus  InvalidCode = "invalid_status"
	InvalidCodeMissingField   InvalidCode = "missing_field"
	InvalidCodeInvalidResult  InvalidCode = "invalid_result"
	InvalidCodeInvalidCapsule InvalidCode = "invalid_capsule"
)

// InvalidReport captures structured diagnostics for an input that failed ingestion.
type InvalidReport struct {
	Provenance Provenance  `json:"provenance"`
	Code       InvalidCode `json:"code"`
	Message    string      `json:"message"`
	RawSnippet string      `json:"raw_snippet,omitempty"`
}

// SkippedDuplicate records a valid report omitted from the active card list due
// to a non-keep deduplication policy (first or last).
type SkippedDuplicate struct {
	Project         string        `json:"project"`
	Status          Status        `json:"status"`
	Provenance      Provenance    `json:"provenance"`
	DuplicateKind   DuplicateKind `json:"duplicate_kind"`
	RetainedIndex   int           `json:"retained_index"`
	RetainedSource  string        `json:"retained_source"`
	DedupePolicyHit DedupePolicy  `json:"dedupe_policy"`
}

// Counts aggregates health, duplicate, and invalid-input tallies across a dashboard.
type Counts struct {
	TotalInputs           int `json:"total_inputs"`
	Valid                 int `json:"valid"`
	Displayed             int `json:"displayed"`
	OK                    int `json:"ok"`
	Attention             int `json:"attention"`
	Error                 int `json:"error"`
	UniqueProjects        int `json:"unique_projects"`
	Duplicates            int `json:"duplicates"`
	ExactDuplicates       int `json:"exact_duplicates"`
	ConflictingDuplicates int `json:"conflicting_duplicates"`
	SkippedDuplicates     int `json:"skipped_duplicates"`
	Invalid               int `json:"invalid"`
}

// FleetStatus summarizes overall dashboard status: "ok", "attention", "error", or "empty".
type FleetStatus string

const (
	FleetEmpty     FleetStatus = "empty"
	FleetOK        FleetStatus = "ok"
	FleetAttention FleetStatus = "attention"
	FleetError     FleetStatus = "error"
)

// Label returns a human-readable fleet health badge label.
func (f FleetStatus) Label() string {
	return FleetStatusLabel(fitF5UTF8(string(f), 64))
}

// ReproductionRecord captures a normalized Speculum reproduction, quorum, or
// capsule verification outcome extracted from an agent-report/v1 payload or
// ingested directly from a standalone Speculum JSON report or .speculum capsule.
type ReproductionRecord struct {
	Source            string   `json:"source"`
	Project           string   `json:"project"`
	IngestedAt        string   `json:"ingested_at"`
	ArtifactName      string   `json:"artifact_name,omitempty"`
	ArtifactSHA256    string   `json:"artifact_sha256,omitempty"`
	SourceRevision    string   `json:"source_revision,omitempty"`
	RecipeDigest      string   `json:"recipe_digest,omitempty"`
	Method            string   `json:"method,omitempty"`
	Verdict           string   `json:"verdict"`
	QuorumK           int      `json:"quorum_k,omitempty"`
	QuorumN           int      `json:"quorum_n,omitempty"`
	DistinctOperators int      `json:"distinct_operators,omitempty"`
	DistinctHosts     int      `json:"distinct_hosts,omitempty"`
	CapsuleSHA256     string   `json:"capsule_sha256,omitempty"`
	Signers           []string `json:"signers,omitempty"`
	TimestampUTC      string   `json:"timestamp_utc,omitempty"`

	// Additive omitempty metadata for mode, independence, disclosure, capsule & history diffing.
	ReportKind                 string   `json:"report_kind,omitempty"`
	MethodPolicySHA256         string   `json:"method_policy_sha256,omitempty"`
	ValidCount                 int      `json:"valid_count,omitempty"`
	AgreeingCount              int      `json:"agreeing_count,omitempty"`
	MinDistinctOperators       int      `json:"min_distinct_operators,omitempty"`
	MinDistinctHosts           int      `json:"min_distinct_hosts,omitempty"`
	DistinctSigners            int      `json:"distinct_signers,omitempty"`
	IndependenceStatus         string   `json:"independence_status,omitempty"`
	DisclosureMode             string   `json:"disclosure_mode,omitempty"`
	DisclosurePolicyMode       string   `json:"disclosure_policy_mode,omitempty"`
	RedactedCount              int      `json:"redacted_count,omitempty"`
	EncryptedCount             int      `json:"encrypted_count,omitempty"`
	EntryCount                 int      `json:"entry_count,omitempty"`
	CapsuleID                  string   `json:"capsule_id,omitempty"`
	ParentCapsuleSHA256        string   `json:"parent_capsule_sha256,omitempty"`
	TreeSHA256                 string   `json:"tree_sha256,omitempty"`
	SealSignerID               string   `json:"seal_signer_id,omitempty"`
	SealVerified               bool     `json:"seal_verified,omitempty"`
	ExpiresAtUTC               string   `json:"expires_at_utc,omitempty"`
	EnvironmentDigest          string   `json:"environment_digest,omitempty"`
	EnvironmentSummary         string   `json:"environment_summary,omitempty"`
	SecondarySHA256            string   `json:"secondary_sha256,omitempty"`
	ReasonCodes                []string `json:"reason_codes,omitempty"`
	Summary                    string   `json:"summary,omitempty"`
	InputIndex                 int      `json:"input_index,omitempty"`
	VerdictTransition          string   `json:"verdict_transition,omitempty"`
	DigestFlippedFromPrev      bool     `json:"digest_flipped_from_prev,omitempty"`
	MethodChangedFromPrev      bool     `json:"method_changed_from_prev,omitempty"`
	EnvironmentChangedFromPrev bool     `json:"environment_changed_from_prev,omitempty"`
	SearchIndex                string   `json:"-"`
}

// ReproductionSummary aggregates tallies across all 8 Speculum lifecycle states
// and records how many multi-builder quorum evaluations satisfied quorum.
type ReproductionSummary struct {
	Total          int `json:"total"`
	Reproduced     int `json:"reproduced"`
	SignedMismatch int `json:"signed_mismatch"`
	Unverifiable   int `json:"unverifiable"`
	Unavailable    int `json:"unavailable"`
	Inconclusive   int `json:"inconclusive"`
	Stale          int `json:"stale"`
	Expired        int `json:"expired"`
	Revoked        int `json:"revoked"`
	QuorumMet      int `json:"quorum_met"`
}

// HistoricalComparison groups reproduction runs for the same (ArtifactName, SourceRevision)
// chronologically to highlight digest flips, state regressions, and method/environment drift.
type HistoricalComparison struct {
	ArtifactName        string               `json:"artifact_name"`
	SourceRevision      string               `json:"source_revision"`
	LatestVerdict       string               `json:"latest_verdict"`
	PreviousVerdict     string               `json:"previous_verdict,omitempty"`
	Transition          string               `json:"transition"` // new|unchanged|improved|regressed
	RunCount            int                  `json:"run_count"`
	Records             []ReproductionRecord `json:"records"`
	LatestSHA256        string               `json:"latest_sha256,omitempty"`
	PreviousSHA256      string               `json:"previous_sha256,omitempty"`
	DigestFlip          bool                 `json:"digest_flip,omitempty"`
	DigestFlipCount     int                  `json:"digest_flip_count,omitempty"`
	StateRegression     bool                 `json:"state_regression,omitempty"`
	RegressionCount     int                  `json:"regression_count,omitempty"`
	MethodChanged       bool                 `json:"method_changed,omitempty"`
	LatestMethod        string               `json:"latest_method,omitempty"`
	PreviousMethod      string               `json:"previous_method,omitempty"`
	EnvironmentChanged  bool                 `json:"environment_changed,omitempty"`
	LatestEnvironment   string               `json:"latest_environment,omitempty"`
	PreviousEnvironment string               `json:"previous_environment,omitempty"`
	Changes             []string             `json:"changes,omitempty"`
}

// DashboardData is the complete immutable model rendered into the standalone HTML dashboard.
type DashboardData struct {
	Title                 string                 `json:"title"`
	Generator             string                 `json:"generator"`
	Schema                string                 `json:"schema"`
	GeneratedAt           string                 `json:"generated_at"`
	DedupePolicy          DedupePolicy           `json:"dedupe_policy"`
	FleetStatus           FleetStatus            `json:"fleet_status"`
	Counts                Counts                 `json:"counts"`
	VerificationCounts    VerificationCounts     `json:"verification_counts"`
	Reports               []IngestedReport       `json:"reports"`
	SkippedDuplicates     []SkippedDuplicate     `json:"skipped_duplicates,omitempty"`
	Invalid               []InvalidReport        `json:"invalid,omitempty"`
	Projects              []string               `json:"projects,omitempty"`
	Reproductions         []ReproductionRecord   `json:"reproductions,omitempty"`
	ReproductionSummary   *ReproductionSummary   `json:"reproduction_summary,omitempty"`
	HistoricalComparisons []HistoricalComparison `json:"historical_comparisons,omitempty"`
	CSP                   string                 `json:"-"`
}
