package critic

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic/internal/criticf5"
)

//go:embed weights.json
var embeddedWeightsJSON []byte

var frozenModel = func() PanelModel {
	m, err := LoadModelJSON(embeddedWeightsJSON)
	if err != nil {
		panic(err)
	}
	return m
}()

var embeddedModelVersion = fmt.Sprintf("%x", sha256.Sum256(embeddedWeightsJSON))

var featureNames = [FeatureCount]string{
	"bias",
	"missing_clause_ratio",
	"weak_clause_ratio",
	"receipt_coverage_gap",
	"failed_receipt_signal",
	"unverified_signature_ratio",
	"evidence_ref_deficit",
	"invalid_digest_signal",
	"heading_coverage_gap",
	"race_gap_signal",
	"fari_gap_signal",
	"hygiene_gap_signal",
	"mutating_complexity",
	"prior_rework_norm",
	"non_completed_outcome",
	"sparse_report_signal",
}

// Features holds the fixed 16-dimensional read-only feature vector extracted from
// acceptance criteria, EvidenceRefs, BuildBroker receipts, and artifact headings.
type Features [FeatureCount]float64

// FeatureNames returns the ordered feature names matching Features indices.
func FeatureNames() [FeatureCount]string {
	return featureNames
}

// HeadModel stores a single calibrated logistic evidence critic head.
// Pointer-containing fields precede scalar fields.
type HeadModel struct {
	Name              string   `json:"name"`
	Weights           Features `json:"weights"`
	Temperature       float64  `json:"temperature"`
	CalibrationBias   float64  `json:"calibration_bias"`
	CheckThresholdBPS uint64   `json:"check_threshold_bps"`
	Samples           int      `json:"samples"`
	Defects           int      `json:"defects"`
}

// PanelModel bundles the primary calibrated learned critic head and the
// independent tie-breaker head used only on conditional 2-of-3 disagreement.
type PanelModel struct {
	Primary          HeadModel `json:"primary"`
	TieBreaker       HeadModel `json:"tiebreaker"`
	DisagreeDeltaBPS uint64    `json:"disagree_delta_bps"`
	SchemaVersion    int       `json:"schema_version"`
}

// DefaultModel returns a copy of the frozen embedded PanelModel.
func DefaultModel() PanelModel {
	return frozenModel
}

// Version returns the SHA-256 hex digest of the embedded weights.json artifact.
func Version() string {
	return embeddedModelVersion
}

// PolicySHA256 returns the compiled Fari 2 source digest for critic.fari.
func PolicySHA256() string {
	return (CriticPolicyGateResult{}).SourceSHA256()
}

// LoadModelJSON parses and validates a PanelModel JSON payload.
func LoadModelJSON(raw []byte) (PanelModel, error) {
	var m PanelModel
	if err := json.Unmarshal(raw, &m); err != nil {
		return PanelModel{}, fmt.Errorf("%w: %v", ErrInvalidModel, err)
	}
	if err := m.Validate(); err != nil {
		return PanelModel{}, err
	}
	return m, nil
}

// Validate checks that a HeadModel has finite parameters and valid threshold bounds.
func (h HeadModel) Validate() error {
	chk := criticf5.ValidateHeadModel(h.Weights[:], h.Temperature, h.CalibrationBias, h.CheckThresholdBPS, int64(h.Samples), int64(h.Defects))
	switch chk.Code {
	case 1:
		return fmt.Errorf("%w: head %q weight[%d] is non-finite", ErrInvalidModel, h.Name, chk.BadWeightIdx)
	case 2:
		return fmt.Errorf("%w: head %q temperature must be finite and > 0", ErrInvalidModel, h.Name)
	case 3:
		return fmt.Errorf("%w: head %q calibration_bias must be finite", ErrInvalidModel, h.Name)
	case 4:
		return fmt.Errorf("%w: head %q check_threshold_bps must be in [1, 10000]", ErrInvalidModel, h.Name)
	case 5:
		return fmt.Errorf("%w: head %q invalid sample/defect counts (%d/%d)", ErrInvalidModel, h.Name, h.Defects, h.Samples)
	}
	return nil
}

// Validate checks that PanelModel schema, heads, and disagreement bounds are valid.
func (m PanelModel) Validate() error {
	if m.SchemaVersion != SchemaVersion {
		return fmt.Errorf("%w: unsupported schema_version %d (want %d)", ErrInvalidModel, m.SchemaVersion, SchemaVersion)
	}
	if err := m.Primary.Validate(); err != nil {
		return err
	}
	if err := m.TieBreaker.Validate(); err != nil {
		return err
	}
	if m.DisagreeDeltaBPS > 10000 {
		return fmt.Errorf("%w: disagree_delta_bps %d exceeds 10000", ErrInvalidModel, m.DisagreeDeltaBPS)
	}
	return nil
}

// ExtractFeatures computes the strictly read-only, held-out-free 16-feature vector
// from a ParsedSnapshot.
func ExtractFeatures(snap ParsedSnapshot) Features {
	clauses := snap.Clauses
	ch := snap.Checklist
	in := snap.Input
	if len(clauses) == 0 {
		return Features{1.0}
	}

	cn := min(len(clauses), MaxClauses)
	cFlags := make([]criticf5.ClauseFlagsIn, cn)
	for i := 0; i < cn; i++ {
		cFlags[i] = criticf5.ClauseFlagsIn{
			RequiresReceipt: clauses[i].RequiresReceipt,
			RequiresRace:    clauses[i].RequiresRace,
			RequiresFari:    clauses[i].RequiresFari,
			RequiresHygiene: clauses[i].RequiresHygiene,
		}
	}
	mn := min(len(ch.MissingClauses), MaxClauses)
	mGaps := make([]criticf5.MissingGapIn, mn)
	for i := 0; i < mn; i++ {
		mGaps[i] = criticf5.MissingGapIn{
			Status:      fitCriticUTF8(string(ch.MissingClauses[i].Status), 32),
			GapReason:   fitCriticUTF8(string(ch.MissingClauses[i].GapReason), 64),
			ClauseIndex: int64(ch.MissingClauses[i].ClauseIndex),
		}
	}
	tally := criticf5.TallyMissingClauseGaps(cFlags, mGaps)

	headingsLower := make([]string, len(snap.Headings))
	for i, h := range snap.Headings {
		headingsLower[i] = strings.ToLower(h)
	}
	unheaded := 0
	for _, cl := range clauses {
		if !hasHeadingMatch(headingsLower, cl.Keywords, nil) {
			unheaded++
		}
	}
	totalReceipts := min(len(in.Receipts), MaxReceipts)
	vec := criticf5.ExtractLearnedFeatures(
		int64(len(clauses)),
		int64(ch.MissingCount),
		int64(ch.WeakCount),
		tally.ReqReceiptTotal,
		tally.UnmetReceipt,
		int64(ch.FailedReceipts),
		int64(totalReceipts),
		int64(ch.UnverifiedReceipt),
		int64(ch.ValidEvidenceRefs),
		int64(ch.InvalidDigestRefs),
		tally.HasMissingDigestGap,
		int64(unheaded),
		tally.HeadingGapCount,
		tally.RaceGap,
		tally.FariGap,
		tally.HygieneGap,
		in.ReadOnly,
		fitCriticUTF8(strings.ToLower(strings.TrimSpace(in.CostTier)), 64),
		int64(len(in.OwnedPaths)),
		int64(in.PriorReworkCount),
		fitCriticUTF8(strings.ToLower(strings.TrimSpace(in.Outcome)), 64),
		int64(len(snap.Headings)),
		int64(len(strings.TrimSpace(in.Summary))),
	)
	var out Features
	copy(out[:], vec)
	return out
}

// Score computes raw logistic probability, temperature+Platt calibrated probability,
// and bounded RiskBPS in [0, 10000].
func (h HeadModel) Score(x Features) (rawProb, calProb float64, riskBPS uint64) {
	zRaw := dotFeatures(h.Weights, x)
	rawProb = sigmoid(zRaw)
	zCal := (zRaw / h.Temperature) + h.CalibrationBias
	calProb = sigmoid(zCal)
	riskBPS = probToBPS(calProb)
	return rawProb, calProb, riskBPS
}

// LearnedReader evaluates a ParsedSnapshot with a calibrated HeadModel and
// Fari 2 CriticPolicyGate. Strictly read-only, zero LLM calls.
type LearnedReader struct {
	id   string
	kind ReaderKind
	head HeadModel
}

// NewLearnedReader constructs a validated calibrated learned critic Reader.
func NewLearnedReader(id string, kind ReaderKind, head HeadModel) (LearnedReader, error) {
	if err := head.Validate(); err != nil {
		return LearnedReader{}, err
	}
	if strings.TrimSpace(id) == "" {
		id = head.Name
	}
	if strings.TrimSpace(id) == "" {
		id = "learned_critic"
	}
	if kind == "" {
		kind = ReaderKindLearned
	}
	return LearnedReader{
		id:   id,
		kind: kind,
		head: head,
	}, nil
}

func (r LearnedReader) ID() string       { return r.id }
func (r LearnedReader) Kind() ReaderKind { return r.kind }

func (r LearnedReader) Evaluate(ctx context.Context, snap ParsedSnapshot) (ReaderVote, error) {
	if err := ctx.Err(); err != nil {
		return ReaderVote{}, err
	}
	if err := r.head.Validate(); err != nil {
		return ReaderVote{}, err
	}

	rawProb, calProb, riskBPS := r.head.Score(snap.Features)
	threshold := r.head.CheckThresholdBPS
	if snap.Input.CheckThresholdBPS > 0 {
		threshold = snap.Input.CheckThresholdBPS
	}

	// Learned critic routes its own calibrated RiskBPS through Fari CriticPolicyGate.
	// Hard safety/receipt failures (failed_receipts > 0, held_out, zero clauses) remain
	// enforced by Fari; missing_clauses is left 0 so the learned model's calibrated
	// probability can genuinely agree or disagree with the deterministic checklist.
	gateRes, err := CriticPolicyGate(CriticPolicyGateInput{
		AuthorityMode:     AuthorityModeAdvisoryOnly,
		HeldOutDetected:   snap.HeldOutDetected,
		FailClosed:        snap.Input.Abstain,
		ClauseCount:       uint64(len(snap.Clauses)),
		RiskBps:           riskBPS,
		CheckThresholdBps: threshold,
		MissingClauses:    0,
		FailedReceipts:    uint64(snap.Checklist.FailedReceipts),
	})

	verdict := VerdictAbstain
	basis := "policy_error_fail_closed"
	if err == nil && Verdict(gateRes.Verdict).Valid() {
		verdict = Verdict(gateRes.Verdict)
		basis = gateRes.Basis
	}

	var recChecks []CheckKind
	var missing []MissingClause
	if verdict == VerdictRequestCheck {
		missing = slices.Clone(snap.Checklist.MissingClauses)
		recChecks = learnedRecommendedChecks(snap)
	}

	return ReaderVote{
		ReaderID:          r.id,
		Kind:              r.kind,
		Verdict:           verdict,
		Basis:             basis,
		MissingClauses:    missing,
		RecommendedChecks: recChecks,
		RawProbability:    rawProb,
		CalibratedProb:    calProb,
		RiskBPS:           riskBPS,
		ConfidenceBPS:     confidenceFromRisk(riskBPS, threshold),
	}, nil
}

func learnedRecommendedChecks(snap ParsedSnapshot) []CheckKind {
	var checks []CheckKind
	add := func(ck CheckKind) {
		if snap.PermittedSet[ck] && IsCheckPermitted(ck) && !slices.Contains(checks, ck) {
			checks = append(checks, ck)
		}
	}
	for _, rec := range snap.Checklist.RecommendedChecks {
		add(rec.Kind)
	}
	// Surface structural/integrity checks when the learned critic flags risk even
	// if deterministic keyword checklist found zero missing clauses.
	if len(checks) == 0 {
		if snap.Checklist.UnverifiedReceipt > 0 {
			add(CheckVerifyReceiptSignature)
		}
		if snap.Checklist.InvalidDigestRefs > 0 {
			add(CheckVerifySchemaDigest)
		}
		if snap.Checklist.ValidEvidenceRefs < len(snap.Clauses) {
			add(CheckCiteEvidenceRef)
		}
		if len(snap.Headings) == 0 {
			add(CheckAddReportSection)
		}
		if len(checks) == 0 {
			add(CheckAttachBuildReceipt)
		}
	}
	return checks
}

func costTierNorm(tier string) float64 {
	return criticf5.CostTierNorm(fitCriticUTF8(strings.ToLower(strings.TrimSpace(tier)), 64))
}

func dotFeatures(w, x Features) float64 {
	return criticf5.DotFeatures16(w[:], x[:])
}

func sigmoid(z float64) float64 {
	if z >= 0 {
		e := math.Exp(-z)
		return 1.0 / (1.0 + e)
	}
	e := math.Exp(z)
	return e / (1.0 + e)
}

func probToBPS(p float64) uint64 {
	return criticf5.ProbToBps(p)
}

func clamp01(v float64) float64 {
	return criticf5.Clamp01(v)
}

func isInvalidFloat(v float64) bool {
	return criticf5.IsInvalidFloat(v)
}
