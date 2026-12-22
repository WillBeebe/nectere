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
	for i, w := range h.Weights {
		if isInvalidFloat(w) {
			return fmt.Errorf("%w: head %q weight[%d] is non-finite", ErrInvalidModel, h.Name, i)
		}
	}
	if isInvalidFloat(h.Temperature) || h.Temperature <= 0 {
		return fmt.Errorf("%w: head %q temperature must be finite and > 0", ErrInvalidModel, h.Name)
	}
	if isInvalidFloat(h.CalibrationBias) {
		return fmt.Errorf("%w: head %q calibration_bias must be finite", ErrInvalidModel, h.Name)
	}
	if h.CheckThresholdBPS == 0 || h.CheckThresholdBPS > 10000 {
		return fmt.Errorf("%w: head %q check_threshold_bps must be in [1, 10000]", ErrInvalidModel, h.Name)
	}
	if h.Samples < 0 || h.Defects < 0 || h.Defects > h.Samples {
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

	n := float64(len(clauses))
	if n == 0 {
		return Features{1.0}
	}

	missingRatio := clamp01(float64(ch.MissingCount) / n)
	weakRatio := clamp01(float64(ch.WeakCount) / n)

	// Count receipt-requiring clauses and specific category gaps from missing clauses.
	reqReceiptTotal := 0
	for _, cl := range clauses {
		if cl.RequiresReceipt {
			reqReceiptTotal++
		}
	}
	unmetReceipt := 0
	raceGap := 0.0
	fariGap := 0.0
	hygieneGap := 0.0
	headingGapCount := 0

	for _, mc := range ch.MissingClauses {
		switch mc.GapReason {
		case GapMissingTestReceipt, GapMissingBuildReceipt, GapFailedReceipt, GapMissingFariCheck, GapMissingHygieneCheck:
			unmetReceipt++
		case GapMissingRaceFlag:
			unmetReceipt++
			raceGap = 1.0
		case GapUnverifiedReceiptSignature:
			unmetReceipt++
		case GapMissingArtifactHeading:
			headingGapCount++
		}
		if mc.GapReason == GapMissingFariCheck {
			fariGap = 1.0
		}
		if mc.GapReason == GapMissingHygieneCheck {
			hygieneGap = 1.0
		}
		if mc.Status != ClauseSupported && mc.ClauseIndex >= 0 && mc.ClauseIndex < len(clauses) {
			cl := clauses[mc.ClauseIndex]
			if cl.RequiresRace {
				raceGap = 1.0
			}
			if cl.RequiresFari {
				fariGap = 1.0
			}
			if cl.RequiresHygiene {
				hygieneGap = 1.0
			}
		}
	}
	receiptGap := 0.0
	if reqReceiptTotal > 0 {
		receiptGap = clamp01(float64(unmetReceipt) / float64(reqReceiptTotal))
	}

	failedSig := 0.0
	if ch.FailedReceipts > 0 {
		failedSig = 1.0
	}

	totalReceipts := len(in.Receipts)
	if totalReceipts > MaxReceipts {
		totalReceipts = MaxReceipts
	}
	unverifiedRatio := 0.0
	if totalReceipts > 0 {
		unverifiedRatio = clamp01(float64(ch.UnverifiedReceipt) / float64(totalReceipts))
	}

	refDeficit := clamp01(1.0 - float64(ch.ValidEvidenceRefs)/n)

	invalidDigestSig := 0.0
	if ch.InvalidDigestRefs > 0 {
		invalidDigestSig = 1.0
	} else {
		for _, mc := range ch.MissingClauses {
			if mc.GapReason == GapMissingDigest {
				invalidDigestSig = 1.0
				break
			}
		}
	}

	// Heading coverage gap across all clauses.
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
	if headingGapCount > unheaded {
		unheaded = headingGapCount
	}
	headingGap := clamp01(float64(unheaded) / n)

	mutatingComplexity := 0.0
	if !in.ReadOnly {
		costNorm := costTierNorm(in.CostTier)
		ownedNorm := clamp01(float64(len(in.OwnedPaths)) / 5.0)
		clauseNorm := clamp01(float64(len(clauses)) / 8.0)
		mutatingComplexity = clamp01(0.25*costNorm + 0.35*ownedNorm + 0.40*clauseNorm)
	}

	priorReworkNorm := 0.0
	if in.PriorReworkCount > 0 {
		priorReworkNorm = clamp01(float64(in.PriorReworkCount) / 3.0)
	}

	nonCompleted := 0.0
	outcomeLower := strings.ToLower(strings.TrimSpace(in.Outcome))
	if outcomeLower != "" && outcomeLower != "completed" {
		nonCompleted = 1.0
	}

	sparseReport := 0.0
	if len(snap.Headings) == 0 && len(strings.TrimSpace(in.Summary)) < 20 {
		sparseReport = 1.0
	}

	return Features{
		1.0,
		missingRatio,
		weakRatio,
		receiptGap,
		failedSig,
		unverifiedRatio,
		refDeficit,
		invalidDigestSig,
		headingGap,
		raceGap,
		fariGap,
		hygieneGap,
		mutatingComplexity,
		priorReworkNorm,
		nonCompleted,
		sparseReport,
	}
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
	switch strings.ToLower(strings.TrimSpace(tier)) {
	case "trivial":
		return 0.15
	case "standard":
		return 0.40
	case "complex":
		return 0.75
	case "critical":
		return 1.00
	default:
		return 0.35
	}
}

func dotFeatures(w, x Features) float64 {
	sum := 0.0
	for i := 0; i < FeatureCount; i++ {
		sum += w[i] * x[i]
	}
	return sum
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
	if isInvalidFloat(p) || p <= 0 {
		return 0
	}
	if p >= 1 {
		return 10000
	}
	v := uint64(math.Round(p * 10000.0))
	if v > 10000 {
		return 10000
	}
	return v
}

func clamp01(v float64) float64 {
	if isInvalidFloat(v) || v <= 0 {
		return 0
	}
	if v >= 1 {
		return 1
	}
	return v
}

func isInvalidFloat(v float64) bool {
	return math.IsNaN(v) || math.IsInf(v, 0)
}
