package decisions

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

const (
	// ArmControl is the baseline experiment arm (feature disabled / fail-closed).
	ArmControl = "control"
	// ArmTreatment is the active experiment arm (feature enabled).
	ArmTreatment = "treatment"

	// LayerModeOrthogonal evaluates each experiment independently over [0, 100)
	// using its own salt (defaulting to experiment_id).
	LayerModeOrthogonal = "orthogonal"
	// LayerModeExclusive partitions [0, 100) across mutually exclusive active
	// experiments sharing a layer salt (defaulting to "layer:" + layer).
	LayerModeExclusive = "exclusive"

	// DefaultExperimentLayer is used when an ExperimentSpec omits Layer.
	DefaultExperimentLayer = "default"
	// DefaultExperimentPrimaryMetric is used when an ExperimentSpec omits PrimaryMetric.
	DefaultExperimentPrimaryMetric = "trimmed_mean_cost_usd"

	// MaxExperimentIDLen bounds experiment_id, flag_key, and layer identifiers.
	MaxExperimentIDLen = 128
	// MaxExperimentSaltLen bounds explicit hash salt strings.
	MaxExperimentSaltLen = 256

	experimentArmV2DomainPrefix = "nectere.taper.arm.v2\x00"
)

// Sentinel errors returned by the layered experiment registry.
var (
	ErrExperimentNotFound          = errors.New("decisions: experiment not found")
	ErrExperimentBucketOverlap     = errors.New("decisions: experiment exclusive layer bucket overlap")
	ErrExperimentLayerModeConflict = errors.New("decisions: experiment layer mode conflict")
	ErrInvalidExperiment           = errors.New("decisions: invalid experiment")

	errNilStore              = errors.New("decisions: nil store")
	errNilExperimentRegistry = errors.New("decisions: nil experiment registry")
)

// ExperimentState represents the lifecycle state of a registered experiment.
type ExperimentState = string

// Valid ExperimentState lifecycle values.
const (
	ExperimentStateDraft                      ExperimentState = "draft"
	ExperimentStateRunning                    ExperimentState = "running"
	ExperimentStatePaused                     ExperimentState = "paused"
	ExperimentStateBaking                     ExperimentState = "baking"
	ExperimentStateAwaitingGraduationApproval ExperimentState = "awaiting_graduation_approval"
	ExperimentStateGraduated                  ExperimentState = "graduated"
	ExperimentStateRolledBack                 ExperimentState = "rolled_back"
	ExperimentStateKilled                     ExperimentState = "killed"
)

// IsValidExperimentState reports whether state is a supported lifecycle state.
func IsValidExperimentState(state string) bool {
	ok, err := TryF5IsValidExperimentState(decFariNorm(state, 64))
	return err == nil && ok
}

// IsOccupyingExperimentState reports whether an experiment reserves its
// exclusive-layer bucket slice against concurrent overlaps and honors existing
// sticky unit assignments.
func IsOccupyingExperimentState(state string) bool {
	ok, err := TryF5IsOccupyingExperimentState(decFariNorm(state, 64))
	return err == nil && ok
}

// IsActiveExperimentState reports whether an experiment actively enrolls new
// units into sticky assignments and participates in automated evaluation.
func IsActiveExperimentState(state string) bool {
	ok, err := TryF5IsActiveExperimentState(decFariNorm(state, 64))
	return err == nil && ok
}

// IsValidLayerMode reports whether mode is orthogonal or exclusive.
func IsValidLayerMode(mode string) bool {
	ok, err := TryF5IsValidLayerMode(decFariNorm(mode, 32))
	return err == nil && ok
}

// ExperimentConfig stores automated evaluation, guardrail, ramp, and bake
// parameters serialized into jev_experiments.config_json.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentConfig struct {
	RequireApprovalForGraduate *bool   `json:"require_approval_for_graduate,omitempty"`
	RampSteps                  []int   `json:"ramp_steps,omitempty"`
	CooldownSec                int64   `json:"cooldown_sec,omitempty"`
	BakeHours                  float64 `json:"bake_hours,omitempty"`
	SRMAlpha                   float64 `json:"srm_alpha,omitempty"`
	MSPRTAlpha                 float64 `json:"msprt_alpha,omitempty"`
	MSPRTTau                   float64 `json:"msprt_tau,omitempty"`
	HardAcceptDropPP           float64 `json:"hard_accept_drop_pp,omitempty"`
	HardErrorSpikePP           float64 `json:"hard_error_spike_pp,omitempty"`
	SoftGen1DropPP             float64 `json:"soft_gen1_drop_pp,omitempty"`
	SoftCostIncreasePct        float64 `json:"soft_cost_increase_pct,omitempty"`
	SoftP95DurationIncreasePct float64 `json:"soft_p95_duration_increase_pct,omitempty"`
	MinWinCostSavedPct         float64 `json:"min_win_cost_saved_pct,omitempty"`
	MinWinAcceptLiftPP         float64 `json:"min_win_accept_lift_pp,omitempty"`
	// MinWTUValidRatio is the minimum fraction of trials with wtu_valid=true
	// required before a WTU-primary experiment may promote or graduate (Q12: default 0.80).
	MinWTUValidRatio float64 `json:"min_wtu_valid_ratio,omitempty"`
	BakeMinTrials    int     `json:"bake_min_trials,omitempty"`
	MinTrialsPerArm  int     `json:"min_trials_per_arm,omitempty"`
}

// DefaultExperimentMinWTUValidRatio enforces Q12: WTU-primary experiments must
// achieve at least 80% valid WTU telemetry coverage before promoting or graduating.
const DefaultExperimentMinWTUValidRatio = 0.80

func defaultExperimentRampSteps() []int { return []int{10, 25, 50, 75, 100} }

func normalizePositiveFloat(v, def float64) float64 {
	r, err := TryF5NormPosF64(v, def)
	if err != nil {
		return def
	}
	return r
}

func normalizeUnitOpenFloat(v, def float64) float64 {
	r, err := TryF5NormUnitOpenF64(v, def)
	if err != nil {
		return def
	}
	return r
}

func toF5ExperimentConfig(c ExperimentConfig) F5ExperimentConfigData {
	steps := c.RampSteps
	if len(steps) > 128 {
		cleaned := make([]int, 0, 100)
		for _, s := range steps {
			if s >= 1 && s <= 100 {
				cleaned = append(cleaned, s)
			}
		}
		slices.Sort(cleaned)
		steps = slices.Compact(cleaned)
	}
	rs := make([]int64, len(steps))
	for i, s := range steps {
		rs[i] = int64(s)
	}
	return F5ExperimentConfigData{
		RequireApprovalForGraduate: decFariOptBool(c.RequireApprovalForGraduate),
		RampSteps: rs, CooldownSec: c.CooldownSec, BakeHours: c.BakeHours, SrmAlpha: c.SRMAlpha,
		MsprtAlpha: c.MSPRTAlpha, MsprtTau: c.MSPRTTau, HardAcceptDropPp: c.HardAcceptDropPP,
		HardErrorSpikePp: c.HardErrorSpikePP, SoftGen1DropPp: c.SoftGen1DropPP,
		SoftCostIncreasePct: c.SoftCostIncreasePct, SoftP95DurationIncreasePct: c.SoftP95DurationIncreasePct,
		MinWinCostSavedPct: c.MinWinCostSavedPct, MinWinAcceptLiftPp: c.MinWinAcceptLiftPP,
		MinWtuValidRatio: c.MinWTUValidRatio, BakeMinTrials: int64(c.BakeMinTrials), MinTrialsPerArm: int64(c.MinTrialsPerArm),
	}
}

// DefaultExperimentConfig returns the default ExperimentConfig thresholds.
func DefaultExperimentConfig() ExperimentConfig { return (ExperimentConfig{}).Normalize() }

// Normalize returns a detached copy of c with sensible defaults applied to
// zero/invalid fields. RampSteps are sorted ascending and deduplicated within
// [1, 100]; nil RequireApprovalForGraduate defaults to true.
func (c ExperimentConfig) Normalize() ExperimentConfig {
	o, err := TryF5NormalizeExperimentConfig(toF5ExperimentConfig(c))
	if err != nil {
		req := true
		return ExperimentConfig{
			RequireApprovalForGraduate: &req, RampSteps: defaultExperimentRampSteps(), CooldownSec: 1800,
			BakeHours: 6, SRMAlpha: 0.001, MSPRTAlpha: 0.05, MSPRTTau: 0.1, HardAcceptDropPP: 0.10,
			HardErrorSpikePP: 0.08, SoftGen1DropPP: 0.05, SoftCostIncreasePct: 10.0, SoftP95DurationIncreasePct: 25.0,
			MinWinCostSavedPct: 2.0, MinWinAcceptLiftPP: 0.02, MinWTUValidRatio: DefaultExperimentMinWTUValidRatio,
			BakeMinTrials: 20, MinTrialsPerArm: 20,
		}
	}
	steps := make([]int, len(o.RampSteps))
	for i, s := range o.RampSteps {
		steps[i] = int(s)
	}
	reqApproval := o.RequireApprovalForGraduate.UnwrapOr(true)
	return ExperimentConfig{
		RequireApprovalForGraduate: &reqApproval, RampSteps: steps, CooldownSec: o.CooldownSec,
		BakeHours: o.BakeHours, SRMAlpha: o.SrmAlpha, MSPRTAlpha: o.MsprtAlpha, MSPRTTau: o.MsprtTau,
		HardAcceptDropPP: o.HardAcceptDropPp, HardErrorSpikePP: o.HardErrorSpikePp,
		SoftGen1DropPP: o.SoftGen1DropPp, SoftCostIncreasePct: o.SoftCostIncreasePct,
		SoftP95DurationIncreasePct: o.SoftP95DurationIncreasePct, MinWinCostSavedPct: o.MinWinCostSavedPct,
		MinWinAcceptLiftPP: o.MinWinAcceptLiftPp, MinWTUValidRatio: o.MinWtuValidRatio,
		BakeMinTrials: int(o.BakeMinTrials), MinTrialsPerArm: int(o.MinTrialsPerArm),
	}
}

// RequireApproval reports whether graduation requires manual approval
// (defaults to true when RequireApprovalForGraduate is nil).
func (c ExperimentConfig) RequireApproval() bool {
	return c.RequireApprovalForGraduate == nil || *c.RequireApprovalForGraduate
}

// ExperimentSpec defines a registered experiment row in jev_experiments.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentSpec struct {
	ID                 string           `json:"experiment_id"`
	FlagKey            string           `json:"flag_key"`
	Layer              string           `json:"layer"`
	LayerMode          string           `json:"layer_mode"`
	Salt               string           `json:"salt,omitempty"`
	State              ExperimentState  `json:"state"`
	Description        string           `json:"description,omitempty"`
	Owner              string           `json:"owner,omitempty"`
	PrimaryMetric      string           `json:"primary_metric"`
	Config             ExperimentConfig `json:"config"`
	RuntimeEpoch       int64            `json:"runtime_epoch"`
	BakeStartedAtNs    int64            `json:"bake_started_at_ns,omitempty"`
	LastTransitionAtNs int64            `json:"last_transition_at_ns,omitempty"`
	CreatedAtNs        int64            `json:"created_at_ns"`
	UpdatedAtNs        int64            `json:"updated_at_ns"`
	BucketStart        int              `json:"bucket_start"`
	BucketEnd          int              `json:"bucket_end"`
	TreatmentPct       int              `json:"treatment_pct"`
}

// ExperimentFilter scopes Store.ListExperiments queries.
type ExperimentFilter struct {
	State   string `json:"state,omitempty"`
	Layer   string `json:"layer,omitempty"`
	FlagKey string `json:"flag_key,omitempty"`
}

// ExperimentAssignment records a persisted sticky unit-to-arm assignment in
// jev_experiment_assignments.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentAssignment struct {
	ExperimentID string `json:"experiment_id"`
	UnitKey      string `json:"unit_key"`
	FlagKey      string `json:"flag_key"`
	Layer        string `json:"layer"`
	Arm          string `json:"arm"`
	RuntimeEpoch int64  `json:"runtime_epoch"`
	AssignedAtNs int64  `json:"assigned_at_ns"`
	StageAtNs    int64  `json:"stage_at_ns"`   // LastTransitionAtNs at enrollment, -1 for legacy assignments.
	TreatmentPct int    `json:"treatment_pct"` // Allocation at enrollment, -1 for legacy assignments.
	Bucket       int    `json:"bucket"`
}

// RuntimeEpoch records a monotonically increasing runtime baseline version in
// jev_runtime_epochs (seeded at epoch 1).
// Pointer-containing fields precede scalar fields for GC efficiency.
type RuntimeEpoch struct {
	RuntimeVersion        string `json:"runtime_version,omitempty"`
	GitSHA                string `json:"git_sha,omitempty"`
	Reason                string `json:"reason,omitempty"`
	GraduatedExperimentID string `json:"graduated_experiment_id,omitempty"`
	Actor                 string `json:"actor,omitempty"`
	Epoch                 int64  `json:"epoch"`
	CreatedAtNs           int64  `json:"created_at_ns"`
}

// ExperimentEvalResult is returned by EvalExperiment and EvalAllExperiments.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentEvalResult struct {
	ExperimentID string          `json:"experiment_id,omitempty"`
	FlagKey      string          `json:"flag_key"`
	Layer        string          `json:"layer,omitempty"`
	Arm          string          `json:"arm"`
	State        ExperimentState `json:"state,omitempty"`
	RuntimeEpoch int64           `json:"runtime_epoch,omitempty"`
	StageAtNs    int64           `json:"stage_at_ns"`
	TreatmentPct int             `json:"treatment_pct"`
	Bucket       int             `json:"bucket"`
	Enabled      bool            `json:"enabled"`
	Sticky       bool            `json:"sticky"`
	InSlice      bool            `json:"in_slice"`
}

func clampExperimentPct(v int) int {
	c, err := TryF5ClampExperimentPct(int64(v))
	if err != nil {
		return 0
	}
	return int(c)
}

func effectiveExperimentLayer(layer string) string {
	if l := strings.TrimSpace(layer); l != "" {
		return l
	}
	return DefaultExperimentLayer
}

func validateBoundedNoControl(raw string, maxBytes int) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if len(trimmed) > maxBytes {
		return "", fmt.Errorf("must be at most %d bytes (got %d)", maxBytes, len(trimmed))
	}
	for _, r := range trimmed {
		if unicode.IsControl(r) {
			return "", fmt.Errorf("must not contain control characters (got %q)", trimmed)
		}
	}
	return trimmed, nil
}

// ValidateOptionalExperimentID trims raw and rejects values exceeding
// MaxExperimentIDLen bytes or containing Unicode control characters.
// An empty string is permitted (callers interpret empty as "use default").
func ValidateOptionalExperimentID(raw string) (string, error) {
	return validateBoundedNoControl(raw, MaxExperimentIDLen)
}

func validateRequiredIdentifier(field, raw string) (string, error) {
	clean, err := ValidateOptionalExperimentID(raw)
	if err != nil {
		return "", fmt.Errorf("%w: %s %s", ErrInvalidExperiment, field, err.Error())
	}
	if clean == "" {
		return "", fmt.Errorf("%w: %s is required", ErrInvalidExperiment, field)
	}
	return clean, nil
}

func normalizeAndValidateExperimentSpec(in ExperimentSpec) (ExperimentSpec, error) {
	var err error
	out := in
	if out.ID, err = validateRequiredIdentifier("experiment_id", in.ID); err != nil {
		return ExperimentSpec{}, err
	}
	if out.FlagKey, err = validateRequiredIdentifier("flag_key", in.FlagKey); err != nil {
		return ExperimentSpec{}, err
	}
	if strings.TrimSpace(in.Layer) == "" {
		out.Layer = DefaultExperimentLayer
	} else if out.Layer, err = validateRequiredIdentifier("layer", in.Layer); err != nil {
		return ExperimentSpec{}, err
	}
	if out.Salt, err = validateBoundedNoControl(in.Salt, MaxExperimentSaltLen); err != nil {
		return ExperimentSpec{}, fmt.Errorf("%w: salt %s", ErrInvalidExperiment, err.Error())
	}
	sc, ferr := TryF5NormalizeExperimentSpecScalars(
		decFariNorm(in.LayerMode, 32), decFariNorm(in.State, 64), decFariUtf8(strings.TrimSpace(in.PrimaryMetric), 128),
		int64(in.TreatmentPct), int64(in.BucketStart), int64(in.BucketEnd),
	)
	if ferr != nil || !sc.Ok {
		switch sc.ErrCode {
		case "invalid_layer_mode":
			return ExperimentSpec{}, fmt.Errorf("%w: layer_mode must be %q or %q (got %q)", ErrInvalidExperiment, LayerModeOrthogonal, LayerModeExclusive, in.LayerMode)
		case "invalid_state":
			return ExperimentSpec{}, fmt.Errorf("%w: invalid state %q", ErrInvalidExperiment, in.State)
		case "invalid_treatment_pct":
			return ExperimentSpec{}, fmt.Errorf("%w: treatment_pct must be in [0, 100] (got %d)", ErrInvalidExperiment, in.TreatmentPct)
		default:
			return ExperimentSpec{}, fmt.Errorf("%w: bucket range [%d, %d) must satisfy 0 <= bucket_start <= bucket_end <= 100", ErrInvalidExperiment, sc.BucketStart, sc.BucketEnd)
		}
	}
	out.LayerMode, out.State, out.PrimaryMetric = sc.LayerMode, sc.State, sc.PrimaryMetric
	out.BucketStart, out.BucketEnd = int(sc.BucketStart), int(sc.BucketEnd)
	out.Description, out.Owner = strings.TrimSpace(in.Description), strings.TrimSpace(in.Owner)
	out.Config = in.Config.Normalize()
	return out, nil
}

// HashExperimentBucket deterministically maps (salt, unitKey) to a bucket in
// [0, 100) using the v2 length-prefixed salted SHA-256 domain formula:
//
//	"nectere.taper.arm.v2\x00" + strconv.Itoa(len(salt)) + ":" + salt + "\x00" + unitKey
//
// Both salt and unitKey are trimmed of leading/trailing whitespace before
// hashing so outputs match swarm.AssignExperimentArmForExperiment bit-for-bit.
func HashExperimentBucket(salt, unitKey string) int {
	s := strings.TrimSpace(salt)
	u := strings.TrimSpace(unitKey)
	payload := experimentArmV2DomainPrefix + strconv.Itoa(len(s)) + ":" + s + "\x00" + u
	sum := sha256.Sum256([]byte(payload))
	return int(binary.BigEndian.Uint64(sum[:8]) % 100)
}

// AssignExperimentArm deterministically maps (salt, unitKey) to a bucket in
// [0, 100) via HashExperimentBucket and returns ArmTreatment when
// bucket < clamped(treatmentPct), otherwise ArmControl.
func AssignExperimentArm(salt, unitKey string, treatmentPct int) (arm string, bucket int) {
	bucket = HashExperimentBucket(salt, unitKey)
	if bucket < clampExperimentPct(treatmentPct) {
		return ArmTreatment, bucket
	}
	return ArmControl, bucket
}

// EffectiveExperimentSalt returns the hash salt used to bucket unit keys for exp:
// explicit exp.Salt if non-empty, "layer:" + layer for exclusive layers, or
// exp.ID for orthogonal layers.
func EffectiveExperimentSalt(exp ExperimentSpec) string {
	s, err := TryF5EffectiveExperimentSalt(
		decFariUtf8(strings.TrimSpace(exp.Salt), 256),
		decFariNorm(exp.LayerMode, 32),
		decFariUtf8(strings.TrimSpace(exp.Layer), 128),
		decFariUtf8(strings.TrimSpace(exp.ID), 128),
	)
	if err != nil {
		return strings.TrimSpace(exp.ID)
	}
	return s
}

func AssignExperimentForSpec(exp ExperimentSpec, unitKey string) (arm string, bucket int, inSlice, assigned bool) {
	bucket = HashExperimentBucket(EffectiveExperimentSalt(exp), unitKey)
	armBucket := bucket
	lm := decFariNorm(exp.LayerMode, 32)
	if lm == LayerModeExclusive && bucket >= exp.BucketStart && bucket < exp.BucketEnd {
		armBucket = HashExperimentBucket(strings.TrimSpace(exp.ID)+":arm", unitKey)
	}
	res, err := TryF5AssignExperimentBucket(lm, int64(bucket), int64(armBucket), int64(exp.BucketStart), int64(exp.BucketEnd), int64(exp.TreatmentPct))
	if err != nil {
		return ArmControl, bucket, false, false
	}
	return res.Arm, bucket, res.InSlice, res.Assigned
}
