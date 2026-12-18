package decisions

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const banditSnapshotsSchema = `
CREATE TABLE IF NOT EXISTS jev_bandit_snapshots (
	snapshot_id INTEGER PRIMARY KEY AUTOINCREMENT,
	algorithm TEXT NOT NULL,
	runtime_epoch INTEGER NOT NULL,
	total_trials INTEGER NOT NULL,
	experiment_count INTEGER NOT NULL,
	weights_sha256 TEXT NOT NULL,
	weights_json TEXT NOT NULL,
	reason TEXT NOT NULL DEFAULT '',
	trained_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jev_bandit_snapshots_ts ON jev_bandit_snapshots(trained_at_ns DESC);
`

// Contextual bandit constants and defaults.
const (
	// BanditFeatureDim is the fixed one-hot feature vector dimension:
	// 1 bias + 4 cost_tier + 4 role + 4 headroom_bin + 4 ttr_bin + 4 ctx_bin = 21.
	BanditFeatureDim = 21

	BanditAlgorithmLinUCB   = "linucb"
	BanditAlgorithmThompson = "thompson"

	DefaultBanditAlpha              = 0.25
	DefaultBanditBeta               = 0.10
	DefaultBanditGamma              = 0.50
	DefaultBanditUCBAlpha           = 0.8
	DefaultBanditLambda             = 1.0
	DefaultBanditColdStartMinPerArm = 5

	MaxBanditRetrainTrials = 50_000

	banditWeightsHashDomainV1 = "nectere.bandit.weights.v1\x00"
	banditSPDDenomFloor       = 1e-9
	banditRewardMin           = -2.0
	banditRewardMax           = 1.0
	banditWTUNormScale        = 1_000_000.0
	banditCostNormScale       = 0.50
	banditDurNormScaleMs      = 120_000.0
	banditNormCap             = 2.0

	// Feature bin labels.
	banditCostTierTrivial  = "trivial"
	banditCostTierStandard = "standard"
	banditCostTierComplex  = "complex"
	banditCostTierCritical = "critical"

	banditRoleWorker      = "worker"
	banditRoleVerifier    = "verifier"
	banditRoleCoordinator = "coordinator"
	banditRoleOther       = "other"

	banditHeadroomBin0_15   = "0-15"
	banditHeadroomBin15_40  = "15-40"
	banditHeadroomBin40_75  = "40-75"
	banditHeadroomBin75_100 = "75-100"

	banditTTRBin0_1h  = "0-1h"
	banditTTRBin1_3h  = "1-3h"
	banditTTRBin3_8h  = "3-8h"
	banditTTRBin8_20h = "8-20h"

	banditCtxBin0_16k  = "0-16k"
	banditCtxBin16_48k = "16-48k"
	banditCtxBin48_96k = "48-96k"
	banditCtxBin96kP   = "96k+"
)

// Sentinel errors returned by contextual bandit snapshot operations.
var (
	ErrBanditSnapshotTampered = errors.New("decisions: bandit snapshot sha256 mismatch")
	ErrInvalidBanditAlgorithm = errors.New("decisions: invalid bandit algorithm")

	banditSchemaReady sync.Map // map[string]struct{} keyed by fmt.Sprintf("%p|%s", writeDB, dbPath)
)

// BanditContext holds the binned categorical features for contextual bandit routing.
// All fields are strings (pointer-containing) for GC layout consistency.
type BanditContext struct {
	CostTier          string `json:"cost_tier"`
	Role              string `json:"role"`
	BucketHeadroomBin string `json:"bucket_headroom_bin"`
	HoursToResetBin   string `json:"hours_to_reset_bin"`
	CtxBin            string `json:"ctx_bin"`
}

// BanditArmState holds the full d x d Sherman-Morrison LinUCB ridge-regression
// parameters for a single arm (control or treatment).
// Pointer-containing fields precede scalar fields for GC efficiency.
type BanditArmState struct {
	AInv       []float64 `json:"a_inv"`
	B          []float64 `json:"b"`
	Theta      []float64 `json:"theta"`
	SumReward  float64   `json:"sum_reward"`
	MeanReward float64   `json:"mean_reward"`
	Count      int       `json:"count"`
}

// BanditExperimentState holds control and treatment arm states for one experiment.
// Pointer-containing fields precede scalar fields for GC efficiency.
type BanditExperimentState struct {
	Control      *BanditArmState `json:"control"`
	Treatment    *BanditArmState `json:"treatment"`
	ExperimentID string          `json:"experiment_id"`
}

// BanditDecision records the selected arm, selection reason, and diagnostic scores
// returned by BanditModel.SelectArm.
// Pointer-containing fields precede scalar fields for GC efficiency.
type BanditDecision struct {
	ExperimentID         string  `json:"experiment_id"`
	Arm                  string  `json:"arm"`
	Reason               string  `json:"reason"`
	Algorithm            string  `json:"algorithm"`
	SnapshotID           int64   `json:"snapshot_id,omitempty"`
	ControlMean          float64 `json:"control_mean,omitempty"`
	TreatmentMean        float64 `json:"treatment_mean,omitempty"`
	ControlUncertainty   float64 `json:"control_uncertainty,omitempty"`
	TreatmentUncertainty float64 `json:"treatment_uncertainty,omitempty"`
	ControlScore         float64 `json:"control_score,omitempty"`
	TreatmentScore       float64 `json:"treatment_score,omitempty"`
	ControlCount         int     `json:"control_count,omitempty"`
	TreatmentCount       int     `json:"treatment_count,omitempty"`
}

// BanditSnapshotMeta summarizes a persisted row in jev_bandit_snapshots.
// Pointer-containing fields precede scalar fields for GC efficiency.
type BanditSnapshotMeta struct {
	Algorithm       string `json:"algorithm"`
	WeightsSHA256   string `json:"weights_sha256"`
	Reason          string `json:"reason,omitempty"`
	SnapshotID      int64  `json:"snapshot_id"`
	RuntimeEpoch    int64  `json:"runtime_epoch"`
	TrainedAtNs     int64  `json:"trained_at_ns"`
	TotalTrials     int    `json:"total_trials"`
	ExperimentCount int    `json:"experiment_count"`
}

// BanditModel holds thread-safe in-memory LinUCB / Thompson Sampling weights
// across experiments, backed by SHA-256 verified SQLite snapshots.
// Pointer-containing fields precede scalar fields for GC efficiency.
type BanditModel struct {
	Experiments   map[string]*BanditExperimentState `json:"experiments"`
	WeightsSHA256 string                            `json:"weights_sha256"`
	Algorithm     string                            `json:"algorithm"`
	SnapshotID    int64                             `json:"snapshot_id"`
	RuntimeEpoch  int64                             `json:"runtime_epoch"`
	TrainedAtNs   int64                             `json:"trained_at_ns"`
	UCBAlpha      float64                           `json:"ucb_alpha"`
	Lambda        float64                           `json:"lambda"`
	TotalTrials   int                               `json:"total_trials"`
	MinColdStart  int                               `json:"min_cold_start"`
	seed          uint64
	mu            sync.RWMutex
	drawSeq       atomic.Uint64
	coldStartSeq  atomic.Uint64
}

type banditWeightsPayload struct {
	Experiments  map[string]*BanditExperimentState `json:"experiments"`
	Algorithm    string                            `json:"algorithm"`
	RuntimeEpoch int64                             `json:"runtime_epoch"`
	UCBAlpha     float64                           `json:"ucb_alpha"`
	Lambda       float64                           `json:"lambda"`
	FeatureDim   int                               `json:"feature_dim"`
	TotalTrials  int                               `json:"total_trials"`
	MinColdStart int                               `json:"min_cold_start"`
}

type banditModelJSONView struct {
	Experiments   map[string]*BanditExperimentState `json:"experiments"`
	WeightsSHA256 string                            `json:"weights_sha256"`
	Algorithm     string                            `json:"algorithm"`
	SnapshotID    int64                             `json:"snapshot_id"`
	RuntimeEpoch  int64                             `json:"runtime_epoch"`
	TrainedAtNs   int64                             `json:"trained_at_ns"`
	UCBAlpha      float64                           `json:"ucb_alpha"`
	Lambda        float64                           `json:"lambda"`
	TotalTrials   int                               `json:"total_trials"`
	MinColdStart  int                               `json:"min_cold_start"`
}

// NormalizeBanditAlgorithm validates and canonicalizes an algorithm name.
// Empty defaults to BanditAlgorithmLinUCB.
func NormalizeBanditAlgorithm(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", BanditAlgorithmLinUCB:
		return BanditAlgorithmLinUCB, nil
	case BanditAlgorithmThompson:
		return BanditAlgorithmThompson, nil
	default:
		return "", fmt.Errorf("%w: %q (want %q or %q)", ErrInvalidBanditAlgorithm, raw, BanditAlgorithmLinUCB, BanditAlgorithmThompson)
	}
}

func normalizeBanditCostTier(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case banditCostTierTrivial:
		return banditCostTierTrivial
	case banditCostTierComplex:
		return banditCostTierComplex
	case banditCostTierCritical:
		return banditCostTierCritical
	default:
		return banditCostTierStandard
	}
}

func normalizeBanditRole(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case banditRoleWorker:
		return banditRoleWorker
	case banditRoleVerifier:
		return banditRoleVerifier
	case banditRoleCoordinator:
		return banditRoleCoordinator
	default:
		return banditRoleOther
	}
}

func binBanditHeadroom(quotaPct float64) string {
	if math.IsNaN(quotaPct) || math.IsInf(quotaPct, 0) || quotaPct < 0 {
		// Unknown quota (-1 in jev_experiment_trials) maps to the neutral mid-range bin.
		return banditHeadroomBin40_75
	}
	switch {
	case quotaPct < 15.0:
		return banditHeadroomBin0_15
	case quotaPct < 40.0:
		return banditHeadroomBin15_40
	case quotaPct < 75.0:
		return banditHeadroomBin40_75
	default:
		return banditHeadroomBin75_100
	}
}

func binBanditHoursToReset(hoursToReset float64) string {
	if math.IsNaN(hoursToReset) || math.IsInf(hoursToReset, 0) || hoursToReset < 0 {
		// Unknown time-to-reset maps to the neutral mid-range bin.
		return banditTTRBin3_8h
	}
	switch {
	case hoursToReset < 1.0:
		return banditTTRBin0_1h
	case hoursToReset < 3.0:
		return banditTTRBin1_3h
	case hoursToReset < 8.0:
		return banditTTRBin3_8h
	default:
		return banditTTRBin8_20h
	}
}

func binBanditCtxTokens(ctxTokens int64) string {
	switch {
	case ctxTokens < 16_000:
		return banditCtxBin0_16k
	case ctxTokens < 48_000:
		return banditCtxBin16_48k
	case ctxTokens < 96_000:
		return banditCtxBin48_96k
	default:
		return banditCtxBin96kP
	}
}

// BinBanditContext converts raw routing telemetry inputs into a canonical
// categorical BanditContext. Negative or non-finite quotaPct / hoursToReset
// values map to neutral mid-range bins.
func BinBanditContext(costTier, role string, quotaPct, hoursToReset float64, ctxTokens int64) BanditContext {
	return BanditContext{
		CostTier:          normalizeBanditCostTier(costTier),
		Role:              normalizeBanditRole(role),
		BucketHeadroomBin: binBanditHeadroom(quotaPct),
		HoursToResetBin:   binBanditHoursToReset(hoursToReset),
		CtxBin:            binBanditCtxTokens(ctxTokens),
	}
}

// EncodeBanditContext maps bctx into a fixed d=21 one-hot feature vector with a
// leading bias term:
//   - [0]: bias (1.0)
//   - [1..4]: cost_tier (trivial, standard, complex, critical)
//   - [5..8]: role (worker, verifier, coordinator, other)
//   - [9..12]: bucket_headroom_bin (0-15, 15-40, 40-75, 75-100)
//   - [13..16]: hours_to_reset_bin (0-1h, 1-3h, 3-8h, 8-20h)
//   - [17..20]: ctx_bin (0-16k, 16-48k, 48-96k, 96k+)
func EncodeBanditContext(bctx BanditContext) [BanditFeatureDim]float64 {
	var x [BanditFeatureDim]float64
	x[0] = 1.0

	switch strings.ToLower(strings.TrimSpace(bctx.CostTier)) {
	case banditCostTierTrivial:
		x[1] = 1.0
	case banditCostTierComplex:
		x[3] = 1.0
	case banditCostTierCritical:
		x[4] = 1.0
	default:
		x[2] = 1.0 // standard
	}

	switch strings.ToLower(strings.TrimSpace(bctx.Role)) {
	case banditRoleWorker:
		x[5] = 1.0
	case banditRoleVerifier:
		x[6] = 1.0
	case banditRoleCoordinator:
		x[7] = 1.0
	default:
		x[8] = 1.0 // other
	}

	switch strings.ToLower(strings.TrimSpace(bctx.BucketHeadroomBin)) {
	case banditHeadroomBin0_15:
		x[9] = 1.0
	case banditHeadroomBin15_40:
		x[10] = 1.0
	case banditHeadroomBin75_100:
		x[12] = 1.0
	default:
		x[11] = 1.0 // 40-75
	}

	switch strings.ToLower(strings.TrimSpace(bctx.HoursToResetBin)) {
	case banditTTRBin0_1h:
		x[13] = 1.0
	case banditTTRBin1_3h:
		x[14] = 1.0
	case banditTTRBin8_20h:
		x[16] = 1.0
	default:
		x[15] = 1.0 // 3-8h
	}

	switch strings.ToLower(strings.TrimSpace(bctx.CtxBin)) {
	case banditCtxBin16_48k:
		x[18] = 1.0
	case banditCtxBin48_96k:
		x[19] = 1.0
	case banditCtxBin96kP:
		x[20] = 1.0
	default:
		x[17] = 1.0 // 0-16k
	}

	return x
}

// ComputeBanditReward computes the scalar reward clamped to [-2, 1] for trial tr:
//
//	r = acceptedFloat - alpha*wtuNorm - beta*durNorm - gamma*errFloat
//
// where wtuNorm = min(2.0, wtuEst / 1_000_000.0) (falling back to
// min(2.0, costUSD / 0.50) when wtuEst == 0 && costValid) and
// durNorm = min(2.0, float64(durationMs) / 120_000.0).
func ComputeBanditReward(tr ExperimentTrial) float64 {
	var acceptedFloat float64
	if tr.Accepted {
		acceptedFloat = 1.0
	}

	var wtuNorm float64
	if tr.WTUConsumedEst > 0 && !math.IsNaN(tr.WTUConsumedEst) && !math.IsInf(tr.WTUConsumedEst, 0) {
		wtuNorm = math.Min(banditNormCap, tr.WTUConsumedEst/banditWTUNormScale)
	} else if tr.CostValid && tr.CostUSD > 0 && !math.IsNaN(tr.CostUSD) && !math.IsInf(tr.CostUSD, 0) {
		wtuNorm = math.Min(banditNormCap, tr.CostUSD/banditCostNormScale)
	}

	var durNorm float64
	if tr.DurationMs > 0 {
		durNorm = math.Min(banditNormCap, float64(tr.DurationMs)/banditDurNormScaleMs)
	}

	var errFloat float64
	if tr.ErrorCount > 0 {
		errFloat = 1.0
	}

	r := acceptedFloat - DefaultBanditAlpha*wtuNorm - DefaultBanditBeta*durNorm - DefaultBanditGamma*errFloat
	return clampBanditReward(r)
}

func clampBanditReward(r float64) float64 {
	if math.IsNaN(r) {
		return 0
	}
	if r < banditRewardMin {
		return banditRewardMin
	}
	if r > banditRewardMax {
		return banditRewardMax
	}
	return r
}

func newBanditArmState(lambda float64) *BanditArmState {
	if math.IsNaN(lambda) || math.IsInf(lambda, 0) || lambda <= 0 {
		lambda = DefaultBanditLambda
	}
	invLambda := 1.0 / lambda
	aInv := make([]float64, BanditFeatureDim*BanditFeatureDim)
	for i := range BanditFeatureDim {
		aInv[i*BanditFeatureDim+i] = invLambda
	}
	return &BanditArmState{
		AInv:  aInv,
		B:     make([]float64, BanditFeatureDim),
		Theta: make([]float64, BanditFeatureDim),
	}
}

func newBanditExperimentState(experimentID string, lambda float64) *BanditExperimentState {
	return &BanditExperimentState{
		ExperimentID: experimentID,
		Control:      newBanditArmState(lambda),
		Treatment:    newBanditArmState(lambda),
	}
}

func (a *BanditArmState) updateShermanMorrison(x [BanditFeatureDim]float64, reward float64, recompute bool) {
	var v [BanditFeatureDim]float64
	var quad float64
	for i := range BanditFeatureDim {
		rowOff := i * BanditFeatureDim
		var sum float64
		for j := range BanditFeatureDim {
			if x[j] != 0 {
				sum += a.AInv[rowOff+j] * x[j]
			}
		}
		v[i] = sum
		quad += x[i] * sum
	}
	denom := 1.0 + quad
	if denom < banditSPDDenomFloor {
		denom = banditSPDDenomFloor
	}
	invDenom := 1.0 / denom
	for i := range BanditFeatureDim {
		vi := v[i] * invDenom
		rowOff := i * BanditFeatureDim
		for j := i; j < BanditFeatureDim; j++ {
			val := a.AInv[rowOff+j] - vi*v[j]
			a.AInv[rowOff+j] = val
			if j != i {
				a.AInv[j*BanditFeatureDim+i] = val
			}
		}
	}
	for i := range BanditFeatureDim {
		if x[i] != 0 {
			a.B[i] += reward * x[i]
		}
	}
	a.Count++
	a.SumReward += reward
	a.MeanReward = a.SumReward / float64(a.Count)
	if recompute {
		a.recomputeTheta()
	}
}

func (a *BanditArmState) recomputeTheta() {
	for i := range BanditFeatureDim {
		rowOff := i * BanditFeatureDim
		var sum float64
		for j := range BanditFeatureDim {
			sum += a.AInv[rowOff+j] * a.B[j]
		}
		a.Theta[i] = sum
	}
}

func (a *BanditArmState) meanAndStd(x [BanditFeatureDim]float64) (mean, std float64) {
	var quad float64
	for i := range BanditFeatureDim {
		xi := x[i]
		if xi == 0 {
			continue
		}
		mean += a.Theta[i] * xi
		rowOff := i * BanditFeatureDim
		var rowDot float64
		for j := range BanditFeatureDim {
			if x[j] != 0 {
				rowDot += a.AInv[rowOff+j] * x[j]
			}
		}
		quad += xi * rowDot
	}
	if quad < 0 || math.IsNaN(quad) {
		quad = 0
	}
	return mean, math.Sqrt(quad)
}

func validateBanditArmState(a *BanditArmState) error {
	if a == nil {
		return errors.New("nil arm state")
	}
	if len(a.AInv) != BanditFeatureDim*BanditFeatureDim {
		return fmt.Errorf("a_inv length %d != %d", len(a.AInv), BanditFeatureDim*BanditFeatureDim)
	}
	if len(a.B) != BanditFeatureDim {
		return fmt.Errorf("b length %d != %d", len(a.B), BanditFeatureDim)
	}
	if len(a.Theta) != BanditFeatureDim {
		return fmt.Errorf("theta length %d != %d", len(a.Theta), BanditFeatureDim)
	}
	if a.Count < 0 {
		return fmt.Errorf("negative arm count %d", a.Count)
	}
	for _, v := range a.AInv {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return errors.New("non-finite value in a_inv")
		}
	}
	for _, v := range a.B {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return errors.New("non-finite value in b")
		}
	}
	for _, v := range a.Theta {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return errors.New("non-finite value in theta")
		}
	}
	return nil
}

// NewBanditModel allocates an empty thread-safe BanditModel with default
// ridge prior lambda=1.0, ucbAlpha=0.8, and cold-start threshold=5 per arm.
// Unknown/empty algorithm falls back to BanditAlgorithmLinUCB.
func NewBanditModel(algorithm string) *BanditModel {
	algo, err := NormalizeBanditAlgorithm(algorithm)
	if err != nil {
		algo = BanditAlgorithmLinUCB
	}
	return &BanditModel{
		Experiments:  map[string]*BanditExperimentState{},
		Algorithm:    algo,
		UCBAlpha:     DefaultBanditUCBAlpha,
		Lambda:       DefaultBanditLambda,
		MinColdStart: DefaultBanditColdStartMinPerArm,
		seed:         1,
	}
}

// SetAlgorithm updates the model's selection algorithm ("linucb" or "thompson").
func (m *BanditModel) SetAlgorithm(algorithm string) error {
	if m == nil {
		return errors.New("decisions: nil bandit model")
	}
	algo, err := NormalizeBanditAlgorithm(algorithm)
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.Algorithm = algo
	m.mu.Unlock()
	return nil
}

// SetSeed sets the deterministic seed used for Thompson Sampling draws and
// resets the draw sequence counter.
func (m *BanditModel) SetSeed(seed uint64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.seed = seed
	m.drawSeq.Store(0)
	m.mu.Unlock()
}

// ExperimentIDs returns the sorted experiment IDs currently present in the model.
func (m *BanditModel) ExperimentIDs() []string {
	if m == nil {
		return []string{}
	}
	m.mu.RLock()
	ids := make([]string, 0, len(m.Experiments))
	for id := range m.Experiments {
		ids = append(ids, id)
	}
	m.mu.RUnlock()
	slices.Sort(ids)
	return ids
}

// Observe applies one online Sherman-Morrison update for (experimentID, arm, bctx, reward).
// Rewards are clamped to [-2, 1]. Unknown arms or empty experiment IDs are ignored.
func (m *BanditModel) Observe(experimentID, arm string, bctx BanditContext, reward float64) {
	if m == nil {
		return
	}
	expID := strings.TrimSpace(experimentID)
	normArm := strings.ToLower(strings.TrimSpace(arm))
	if expID == "" || (normArm != ArmControl && normArm != ArmTreatment) {
		return
	}
	x := EncodeBanditContext(bctx)
	r := clampBanditReward(reward)

	m.mu.Lock()
	defer m.mu.Unlock()
	m.observeLocked(expID, normArm, x, r, true)
}

func (m *BanditModel) observeLocked(expID, normArm string, x [BanditFeatureDim]float64, r float64, recompute bool) {
	if m.Experiments == nil {
		m.Experiments = map[string]*BanditExperimentState{}
	}
	lambda := m.Lambda
	if lambda <= 0 {
		lambda = DefaultBanditLambda
	}
	exp, ok := m.Experiments[expID]
	if !ok || exp == nil {
		exp = newBanditExperimentState(expID, lambda)
		m.Experiments[expID] = exp
	}
	switch normArm {
	case ArmControl:
		exp.Control.updateShermanMorrison(x, r, recompute)
	case ArmTreatment:
		exp.Treatment.updateShermanMorrison(x, r, recompute)
	default:
		return
	}
	m.TotalTrials++
}

func trialToBanditContext(tr ExperimentTrial) BanditContext {
	ctxTokens := tr.PeakCtxTokens
	if ctxTokens <= 0 && tr.InputTokens > 0 {
		ctxTokens = tr.InputTokens
	}
	// jev_experiment_trials does not persist hours_to_reset, so pass -1 (neutral bin).
	return BinBanditContext(tr.CostTier, tr.Role, tr.QuotaPctAtClaim, -1, ctxTokens)
}

// ObserveTrial extracts context features and reward from tr and applies one
// online update to m.
func (m *BanditModel) ObserveTrial(tr ExperimentTrial) {
	if m == nil {
		return
	}
	m.Observe(tr.ExperimentID, tr.Arm, trialToBanditContext(tr), ComputeBanditReward(tr))
}

// SelectArm selects control or treatment for experimentID under the outer
// experiment-lifecycle safety boundary:
//   - killed / rolled_back -> control (reason="guardrail_blocked")
//   - graduated -> treatment (reason="graduated")
//   - any state other than running -> control (reason="inactive")
//   - either arm Count < MinColdStart (default 5) -> balanced round-robin explore (reason="cold_start")
//   - otherwise -> LinUCB or Thompson Sampling over the d=21 context vector.
func (m *BanditModel) SelectArm(experimentID string, specState ExperimentState, bctx BanditContext) BanditDecision {
	expID := strings.TrimSpace(experimentID)
	state := strings.ToLower(strings.TrimSpace(specState))

	algo := BanditAlgorithmLinUCB
	var snapID int64
	if m != nil {
		m.mu.RLock()
		if m.Algorithm != "" {
			algo = m.Algorithm
		}
		snapID = m.SnapshotID
		m.mu.RUnlock()
	}

	// Outer safety guardrails take unconditional precedence over bandit weights.
	switch state {
	case ExperimentStateKilled, ExperimentStateRolledBack:
		return BanditDecision{
			ExperimentID: expID,
			Arm:          ArmControl,
			Reason:       "guardrail_blocked",
			Algorithm:    algo,
			SnapshotID:   snapID,
		}
	case ExperimentStateGraduated:
		return BanditDecision{
			ExperimentID: expID,
			Arm:          ArmTreatment,
			Reason:       "graduated",
			Algorithm:    algo,
			SnapshotID:   snapID,
		}
	}
	if state != ExperimentStateRunning {
		return BanditDecision{
			ExperimentID: expID,
			Arm:          ArmControl,
			Reason:       "inactive",
			Algorithm:    algo,
			SnapshotID:   snapID,
		}
	}

	if m == nil {
		return BanditDecision{
			ExperimentID: expID,
			Arm:          ArmControl,
			Reason:       "cold_start",
			Algorithm:    algo,
		}
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	if m.Algorithm != "" {
		algo = m.Algorithm
	}
	snapID = m.SnapshotID
	minCold := m.MinColdStart
	if minCold <= 0 {
		minCold = DefaultBanditColdStartMinPerArm
	}
	ucbAlpha := m.UCBAlpha
	if ucbAlpha <= 0 || math.IsNaN(ucbAlpha) || math.IsInf(ucbAlpha, 0) {
		ucbAlpha = DefaultBanditUCBAlpha
	}

	exp := m.Experiments[expID]
	var ctrlCount, treatCount int
	if exp != nil {
		if exp.Control != nil {
			ctrlCount = exp.Control.Count
		}
		if exp.Treatment != nil {
			treatCount = exp.Treatment.Count
		}
	}

	if exp == nil || exp.Control == nil || exp.Treatment == nil || ctrlCount < minCold || treatCount < minCold {
		var chosen string
		switch {
		case ctrlCount < treatCount:
			chosen = ArmControl
		case treatCount < ctrlCount:
			chosen = ArmTreatment
		default:
			if m.coldStartSeq.Add(1)%2 == 1 {
				chosen = ArmControl
			} else {
				chosen = ArmTreatment
			}
		}
		return BanditDecision{
			ExperimentID:   expID,
			Arm:            chosen,
			Reason:         "cold_start",
			Algorithm:      algo,
			SnapshotID:     snapID,
			ControlCount:   ctrlCount,
			TreatmentCount: treatCount,
		}
	}

	x := EncodeBanditContext(bctx)
	ctrlMean, ctrlStd := exp.Control.meanAndStd(x)
	treatMean, treatStd := exp.Treatment.meanAndStd(x)

	var ctrlScore, treatScore float64
	reason := BanditAlgorithmLinUCB
	if algo == BanditAlgorithmThompson {
		seq := m.drawSeq.Add(1)
		rng := rand.New(rand.NewPCG(m.seed^0x9e3779b97f4a7c15, seq))
		zCtrl := rng.NormFloat64()
		zTreat := rng.NormFloat64()
		ctrlScore = ctrlMean + zCtrl*ucbAlpha*ctrlStd
		treatScore = treatMean + zTreat*ucbAlpha*treatStd
		reason = BanditAlgorithmThompson
	} else {
		ctrlScore = ctrlMean + ucbAlpha*ctrlStd
		treatScore = treatMean + ucbAlpha*treatStd
	}

	chosen := ArmControl
	if !math.IsNaN(treatScore) && !math.IsInf(treatScore, 0) &&
		(math.IsNaN(ctrlScore) || math.IsInf(ctrlScore, 0) || treatScore > ctrlScore) {
		chosen = ArmTreatment
	}

	return BanditDecision{
		ExperimentID:         expID,
		Arm:                  chosen,
		Reason:               reason,
		Algorithm:            algo,
		SnapshotID:           snapID,
		ControlMean:          ctrlMean,
		TreatmentMean:        treatMean,
		ControlUncertainty:   ctrlStd,
		TreatmentUncertainty: treatStd,
		ControlScore:         ctrlScore,
		TreatmentScore:       treatScore,
		ControlCount:         ctrlCount,
		TreatmentCount:       treatCount,
	}
}

// Meta returns a lock-safe BanditSnapshotMeta summary of m.
func (m *BanditModel) Meta() BanditSnapshotMeta {
	if m == nil {
		return BanditSnapshotMeta{}
	}
	m.mu.RLock()
	meta := BanditSnapshotMeta{
		Algorithm:       m.Algorithm,
		WeightsSHA256:   m.WeightsSHA256,
		SnapshotID:      m.SnapshotID,
		RuntimeEpoch:    m.RuntimeEpoch,
		TrainedAtNs:     m.TrainedAtNs,
		TotalTrials:     m.TotalTrials,
		ExperimentCount: len(m.Experiments),
	}
	m.mu.RUnlock()
	return meta
}

// MarshalJSON safely serializes m while holding its read lock.
func (m *BanditModel) MarshalJSON() ([]byte, error) {
	if m == nil {
		return []byte("null"), nil
	}
	m.mu.RLock()
	exps := m.Experiments
	if exps == nil {
		exps = map[string]*BanditExperimentState{}
	}
	view := banditModelJSONView{
		Experiments:   exps,
		WeightsSHA256: m.WeightsSHA256,
		Algorithm:     m.Algorithm,
		SnapshotID:    m.SnapshotID,
		RuntimeEpoch:  m.RuntimeEpoch,
		TrainedAtNs:   m.TrainedAtNs,
		UCBAlpha:      m.UCBAlpha,
		Lambda:        m.Lambda,
		TotalTrials:   m.TotalTrials,
		MinColdStart:  m.MinColdStart,
	}
	data, err := json.Marshal(view)
	m.mu.RUnlock()
	return data, err
}

func computeBanditWeightsSHA256(weightsJSON []byte) string {
	h := sha256.New()
	_, _ = h.Write([]byte(banditWeightsHashDomainV1))
	_, _ = h.Write(weightsJSON)
	return hex.EncodeToString(h.Sum(nil))
}

func seedFromSHA256Hex(shaHex string) uint64 {
	raw, err := hex.DecodeString(strings.TrimSpace(shaHex))
	if err != nil || len(raw) < 8 {
		return 1
	}
	return binary.BigEndian.Uint64(raw[:8])
}

func (s *Store) ensureBanditSchema(ctx context.Context) error {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	key := fmt.Sprintf("%p|%s", s.writeDB, s.dbPath)
	if _, ok := banditSchemaReady.Load(key); ok {
		return nil
	}
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, banditSnapshotsSchema)
		return execErr
	}); err != nil {
		return fmt.Errorf("decisions: init jev_bandit_snapshots schema: %w", err)
	}
	banditSchemaReady.Store(key, struct{}{})
	return nil
}

func (s *Store) prepareBanditOp(ctx context.Context, needRead bool) (context.Context, error) {
	if s == nil || s.closed.Load() || s.writeDB == nil || (needRead && s.readDB == nil) {
		return ctx, errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return ctx, s.ensureBanditSchema(ctx)
}

// RetrainBanditFromStore fits a fresh LinUCB BanditModel from up to 50,000
// newest rows in jev_experiment_trials, computes its canonical SHA-256 digest,
// persists a snapshot row in jev_bandit_snapshots, and returns the model and metadata.
func (s *Store) RetrainBanditFromStore(ctx context.Context, now time.Time, reason string) (*BanditModel, BanditSnapshotMeta, error) {
	return s.RetrainBanditFromStoreWithAlgorithm(ctx, now, reason, BanditAlgorithmLinUCB)
}

// RetrainBanditFromStoreWithAlgorithm behaves like RetrainBanditFromStore with
// an explicit algorithm selection ("linucb" or "thompson").
func (s *Store) RetrainBanditFromStoreWithAlgorithm(ctx context.Context, now time.Time, reason, algorithm string) (*BanditModel, BanditSnapshotMeta, error) {
	ctx, err := s.prepareBanditOp(ctx, true)
	if err != nil {
		return nil, BanditSnapshotMeta{}, err
	}
	algo, err := NormalizeBanditAlgorithm(algorithm)
	if err != nil {
		return nil, BanditSnapshotMeta{}, err
	}
	if err := s.ensureExperimentTrialsSchema(ctx); err != nil {
		return nil, BanditSnapshotMeta{}, err
	}
	if err := s.ensureExperimentSchema(ctx); err != nil {
		return nil, BanditSnapshotMeta{}, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	nowNs := now.UnixNano()

	epochRow, err := s.CurrentRuntimeEpoch(ctx)
	if err != nil {
		return nil, BanditSnapshotMeta{}, err
	}
	runtimeEpoch := epochRow.Epoch
	if runtimeEpoch <= 0 {
		runtimeEpoch = 1
	}

	trials, err := s.ListExperimentTrials(ctx, ExperimentTrialFilter{Limit: MaxBanditRetrainTrials})
	if err != nil {
		return nil, BanditSnapshotMeta{}, err
	}

	model := NewBanditModel(algo)
	model.RuntimeEpoch = runtimeEpoch
	model.TrainedAtNs = nowNs

	// Process oldest -> newest (ListExperimentTrials returns newest first).
	for i := len(trials) - 1; i >= 0; i-- {
		tr := trials[i]
		expID := strings.TrimSpace(tr.ExperimentID)
		arm := strings.ToLower(strings.TrimSpace(tr.Arm))
		if expID == "" || (arm != ArmControl && arm != ArmTreatment) {
			continue
		}
		x := EncodeBanditContext(trialToBanditContext(tr))
		r := ComputeBanditReward(tr)
		model.observeLocked(expID, arm, x, r, false)
	}
	for _, exp := range model.Experiments {
		exp.Control.recomputeTheta()
		exp.Treatment.recomputeTheta()
	}

	payload := banditWeightsPayload{
		Experiments:  model.Experiments,
		Algorithm:    model.Algorithm,
		RuntimeEpoch: model.RuntimeEpoch,
		UCBAlpha:     model.UCBAlpha,
		Lambda:       model.Lambda,
		FeatureDim:   BanditFeatureDim,
		TotalTrials:  model.TotalTrials,
		MinColdStart: model.MinColdStart,
	}
	weightsBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, BanditSnapshotMeta{}, fmt.Errorf("decisions: marshal bandit weights: %w", err)
	}
	shaHex := computeBanditWeightsSHA256(weightsBytes)
	model.WeightsSHA256 = shaHex
	model.seed = seedFromSHA256Hex(shaHex)

	cleanReason := strings.TrimSpace(reason)
	expCount := len(model.Experiments)
	var snapshotID int64

	if err := retrySQLiteBusy(ctx, func() error {
		tx, txErr := s.writeDB.BeginTx(ctx, nil)
		if txErr != nil {
			return txErr
		}
		res, execErr := tx.ExecContext(ctx, `
			INSERT INTO jev_bandit_snapshots (
				algorithm, runtime_epoch, total_trials, experiment_count,
				weights_sha256, weights_json, reason, trained_at_ns
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		`, model.Algorithm, model.RuntimeEpoch, model.TotalTrials, expCount,
			shaHex, string(weightsBytes), cleanReason, nowNs)
		if execErr != nil {
			_ = tx.Rollback()
			return execErr
		}
		id, idErr := res.LastInsertId()
		if idErr != nil {
			_ = tx.Rollback()
			return idErr
		}
		if commitErr := tx.Commit(); commitErr != nil {
			return commitErr
		}
		snapshotID = id
		return nil
	}); err != nil {
		return nil, BanditSnapshotMeta{}, fmt.Errorf("decisions: persist bandit snapshot: %w", err)
	}

	model.SnapshotID = snapshotID
	s.maybeMaintain(ctx)

	meta := BanditSnapshotMeta{
		SnapshotID:      snapshotID,
		Algorithm:       model.Algorithm,
		RuntimeEpoch:    model.RuntimeEpoch,
		TotalTrials:     model.TotalTrials,
		ExperimentCount: expCount,
		WeightsSHA256:   shaHex,
		Reason:          cleanReason,
		TrainedAtNs:     nowNs,
	}
	return model, meta, nil
}

// LoadLatestBanditSnapshot loads the most recent snapshot from jev_bandit_snapshots,
// verifies its SHA-256 integrity and structural invariants, and returns the
// hydrated BanditModel and metadata. When no snapshot exists yet, it returns
// (nil, nil, nil). Any digest or metadata tamper returns ErrBanditSnapshotTampered.
func (s *Store) LoadLatestBanditSnapshot(ctx context.Context) (*BanditModel, *BanditSnapshotMeta, error) {
	ctx, err := s.prepareBanditOp(ctx, true)
	if err != nil {
		return nil, nil, err
	}
	var (
		meta        BanditSnapshotMeta
		weightsJSON string
	)
	err = retrySQLiteBusy(ctx, func() error {
		return s.readDB.QueryRowContext(ctx, `
			SELECT snapshot_id, algorithm, runtime_epoch, total_trials, experiment_count,
			       weights_sha256, weights_json, reason, trained_at_ns
			FROM jev_bandit_snapshots
			ORDER BY snapshot_id DESC LIMIT 1
		`).Scan(
			&meta.SnapshotID, &meta.Algorithm, &meta.RuntimeEpoch, &meta.TotalTrials,
			&meta.ExperimentCount, &meta.WeightsSHA256, &weightsJSON, &meta.Reason, &meta.TrainedAtNs,
		)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("decisions: load latest bandit snapshot: %w", err)
	}

	actualSHA := computeBanditWeightsSHA256([]byte(weightsJSON))
	expectedSHA := strings.ToLower(strings.TrimSpace(meta.WeightsSHA256))
	if len(actualSHA) != len(expectedSHA) || subtle.ConstantTimeCompare([]byte(actualSHA), []byte(expectedSHA)) != 1 {
		return nil, nil, fmt.Errorf("%w: snapshot %d expected %s computed %s",
			ErrBanditSnapshotTampered, meta.SnapshotID, expectedSHA, actualSHA)
	}

	var payload banditWeightsPayload
	if err := json.Unmarshal([]byte(weightsJSON), &payload); err != nil {
		return nil, nil, fmt.Errorf("%w: decode snapshot %d payload: %v", ErrBanditSnapshotTampered, meta.SnapshotID, err)
	}
	if payload.FeatureDim != BanditFeatureDim {
		return nil, nil, fmt.Errorf("%w: snapshot %d feature_dim %d != %d",
			ErrBanditSnapshotTampered, meta.SnapshotID, payload.FeatureDim, BanditFeatureDim)
	}
	algo, err := NormalizeBanditAlgorithm(payload.Algorithm)
	if err != nil || algo != strings.ToLower(strings.TrimSpace(meta.Algorithm)) {
		return nil, nil, fmt.Errorf("%w: snapshot %d algorithm mismatch (row=%q payload=%q)",
			ErrBanditSnapshotTampered, meta.SnapshotID, meta.Algorithm, payload.Algorithm)
	}
	if payload.RuntimeEpoch != meta.RuntimeEpoch ||
		payload.TotalTrials != meta.TotalTrials ||
		len(payload.Experiments) != meta.ExperimentCount {
		return nil, nil, fmt.Errorf("%w: snapshot %d metadata mismatch", ErrBanditSnapshotTampered, meta.SnapshotID)
	}
	if payload.Experiments == nil {
		payload.Experiments = map[string]*BanditExperimentState{}
	}
	for id, exp := range payload.Experiments {
		if exp == nil {
			return nil, nil, fmt.Errorf("%w: snapshot %d nil experiment %q", ErrBanditSnapshotTampered, meta.SnapshotID, id)
		}
		if err := validateBanditArmState(exp.Control); err != nil {
			return nil, nil, fmt.Errorf("%w: snapshot %d experiment %q control: %v", ErrBanditSnapshotTampered, meta.SnapshotID, id, err)
		}
		if err := validateBanditArmState(exp.Treatment); err != nil {
			return nil, nil, fmt.Errorf("%w: snapshot %d experiment %q treatment: %v", ErrBanditSnapshotTampered, meta.SnapshotID, id, err)
		}
	}

	ucbAlpha := payload.UCBAlpha
	if ucbAlpha <= 0 || math.IsNaN(ucbAlpha) || math.IsInf(ucbAlpha, 0) {
		ucbAlpha = DefaultBanditUCBAlpha
	}
	lambda := payload.Lambda
	if lambda <= 0 || math.IsNaN(lambda) || math.IsInf(lambda, 0) {
		lambda = DefaultBanditLambda
	}
	minCold := payload.MinColdStart
	if minCold <= 0 {
		minCold = DefaultBanditColdStartMinPerArm
	}

	model := &BanditModel{
		Experiments:   payload.Experiments,
		WeightsSHA256: expectedSHA,
		Algorithm:     algo,
		SnapshotID:    meta.SnapshotID,
		RuntimeEpoch:  meta.RuntimeEpoch,
		TrainedAtNs:   meta.TrainedAtNs,
		UCBAlpha:      ucbAlpha,
		Lambda:        lambda,
		TotalTrials:   meta.TotalTrials,
		MinColdStart:  minCold,
		seed:          seedFromSHA256Hex(expectedSHA),
	}
	return model, &meta, nil
}

// ListBanditSnapshots returns metadata for persisted snapshots ordered newest first.
func (s *Store) ListBanditSnapshots(ctx context.Context, limit int) ([]BanditSnapshotMeta, error) {
	ctx, err := s.prepareBanditOp(ctx, true)
	if err != nil {
		return nil, err
	}
	q := `SELECT snapshot_id, algorithm, runtime_epoch, total_trials, experiment_count,
	             weights_sha256, reason, trained_at_ns
	      FROM jev_bandit_snapshots
	      ORDER BY snapshot_id DESC`
	var args []any
	if limit > 0 {
		q += ` LIMIT ?`
		args = append(args, limit)
	}
	var rows *sql.Rows
	if err := retrySQLiteBusy(ctx, func() error {
		var qErr error
		rows, qErr = s.readDB.QueryContext(ctx, q, args...)
		return qErr
	}); err != nil {
		return nil, fmt.Errorf("decisions: list bandit snapshots: %w", err)
	}
	defer rows.Close()

	out := []BanditSnapshotMeta{}
	for rows.Next() {
		var meta BanditSnapshotMeta
		if err := rows.Scan(
			&meta.SnapshotID, &meta.Algorithm, &meta.RuntimeEpoch, &meta.TotalTrials,
			&meta.ExperimentCount, &meta.WeightsSHA256, &meta.Reason, &meta.TrainedAtNs,
		); err != nil {
			return nil, err
		}
		out = append(out, meta)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate bandit snapshots: %w", err)
	}
	return out, nil
}

// RetrainBanditFromStore delegates to Store.RetrainBanditFromStore.
func (r *ExperimentRegistry) RetrainBanditFromStore(ctx context.Context, now time.Time, reason string) (*BanditModel, BanditSnapshotMeta, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, BanditSnapshotMeta{}, err
	}
	return st.RetrainBanditFromStore(ctx, now, reason)
}

// RetrainBanditFromStoreWithAlgorithm delegates to Store.RetrainBanditFromStoreWithAlgorithm.
func (r *ExperimentRegistry) RetrainBanditFromStoreWithAlgorithm(ctx context.Context, now time.Time, reason, algorithm string) (*BanditModel, BanditSnapshotMeta, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, BanditSnapshotMeta{}, err
	}
	return st.RetrainBanditFromStoreWithAlgorithm(ctx, now, reason, algorithm)
}

// LoadLatestBanditSnapshot delegates to Store.LoadLatestBanditSnapshot.
func (r *ExperimentRegistry) LoadLatestBanditSnapshot(ctx context.Context) (*BanditModel, *BanditSnapshotMeta, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, nil, err
	}
	return st.LoadLatestBanditSnapshot(ctx)
}

// ListBanditSnapshots delegates to Store.ListBanditSnapshots.
func (r *ExperimentRegistry) ListBanditSnapshots(ctx context.Context, limit int) ([]BanditSnapshotMeta, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.ListBanditSnapshots(ctx, limit)
}
