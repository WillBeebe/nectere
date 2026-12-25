// Package difficulty implements a compact, pure-Go + Fari pre-dispatch task
// difficulty predictor (zero LLM tokens, sub-100us inference) combining an
// 18-feature normalized MLP with a checked Fari 2 policy guard.
package difficulty

import (
	"crypto/sha256"
	_ "embed"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
)

//go:embed difficulty_v1.f32
var embeddedDifficultyV1 []byte

//go:embed policy.fari
var embeddedPolicyFari []byte

const (
	// NumFeatures is the fixed numeric input dimensionality expected by the MLP.
	NumFeatures = 18

	// DefaultH1 and DefaultH2 define the canonical 2-hidden-layer MLP architecture.
	DefaultH1 = 24
	DefaultH2 = 16

	modelMagic              = "NECDIF01"
	modelFormatVersion      = uint32(1)
	modelHeaderBytes        = 24
	fallbackDifficultyModel = "cogitamus-difficulty-fallback-v1"

	TierTrivial  = "trivial"
	TierStandard = "standard"
	TierComplex  = "complex"
	TierCritical = "critical"

	DurationFast  = "fast"
	DurationMed   = "med"
	DurationHeavy = "heavy"
)

var (
	// ErrInvalidWeights reports missing, truncated, malformed, or non-finite .f32 weights.
	ErrInvalidWeights = errors.New("cogitamus/difficulty: invalid model weights")

	featureNames = [NumFeatures]string{
		"owned_paths_count",
		"distinct_subrepos_count",
		"estimated_loc_bucket",
		"touches_go_files",
		"touches_fari_files",
		"touches_tests",
		"touches_gomod_or_ci",
		"read_only",
		"dep_fan_in",
		"dep_fan_out",
		"is_articulation_point",
		"graph_depth",
		"ddp_prior",
		"repo_median_compile_ms",
		"repo_rework_rate",
		"path_churn_rate",
		"peer_dirty_overlap_count",
		"witness_count",
	}

	embeddedSHA256Once = sync.OnceValue(func() string {
		sum := sha256.Sum256(embeddedDifficultyV1)
		return hex.EncodeToString(sum[:])
	})

	policySHA256Once = sync.OnceValue(func() string {
		sum := sha256.Sum256(embeddedPolicyFari)
		return hex.EncodeToString(sum[:])
	})

	embeddedModelOnce = sync.OnceValues(func() (*Model, error) {
		return DecodeModel(embeddedDifficultyV1)
	})

	difficultyReloadMu sync.Mutex
	activeDifficulty   atomic.Pointer[runtimeDifficultyState]
)

const (
	// RuntimeModelFilename is the Layer 3 runtime override filename checked in
	// $NECTERE_MODEL_DIR / ~/.config/nectere/models/.
	RuntimeModelFilename = "difficulty_v1.f32"
)

type runtimeDifficultyState struct {
	model  *Model
	status overlay.F32LoadStatus
	sha256 string
}

func init() {
	overlay.RegisterF32Reloader(RuntimeModelFilename, Reload)
}

// FeatureNames returns the canonical ordered names of the 18 input features.
func FeatureNames() [NumFeatures]string { return featureNames }

// EmbeddedModelSHA256 returns the lowercase hex SHA-256 digest of the compiled-in weights.
func EmbeddedModelSHA256() string { return embeddedSHA256Once() }

// ModelSHA256 returns the lowercase hex SHA-256 digest of the currently active weights.
func ModelSHA256() string {
	if st := activeState(); st != nil && st.sha256 != "" {
		return st.sha256
	}
	return embeddedSHA256Once()
}

// ModelID returns a stable identifier binding format version and active weight digest.
func ModelID() string { return "cogitamus-difficulty-v1-" + ModelSHA256()[:12] }

// RuntimeStatus returns redacted provenance telemetry for the active difficulty model.
func RuntimeStatus() overlay.F32LoadStatus {
	if st := activeState(); st != nil {
		return st.status
	}
	return overlay.F32LoadStatus{
		ModelName: RuntimeModelFilename,
		Source:    overlay.SourceEmbeddedPinned,
		SHA256:    embeddedSHA256Once(),
		Verified:  true,
	}
}

func activeState() *runtimeDifficultyState {
	if s := activeDifficulty.Load(); s != nil {
		if s.status.UsingOverride && s.status.ExpiresAtUnix > 0 && overlay.CurrentNowUnix() >= s.status.ExpiresAtUnix {
			difficultyReloadMu.Lock()
			defer difficultyReloadMu.Unlock()
			if cur := activeDifficulty.Load(); cur != nil && cur.status.UsingOverride && cur.status.ExpiresAtUnix > 0 && overlay.CurrentNowUnix() >= cur.status.ExpiresAtUnix {
				emb := buildEmbeddedState("expired")
				activeDifficulty.Store(emb)
				return emb
			}
			return activeDifficulty.Load()
		}
		return s
	}
	difficultyReloadMu.Lock()
	defer difficultyReloadMu.Unlock()
	if s := activeDifficulty.Load(); s != nil {
		return s
	}
	_, _ = reloadLocked()
	return activeDifficulty.Load()
}

func buildEmbeddedState(fallbackReason string) *runtimeDifficultyState {
	m, _ := embeddedModelOnce()
	embSHA := embeddedSHA256Once()
	return &runtimeDifficultyState{
		model:  m,
		sha256: embSHA,
		status: overlay.F32LoadStatus{
			ModelName:      RuntimeModelFilename,
			Source:         overlay.SourceEmbeddedPinned,
			SHA256:         embSHA,
			FallbackReason: fallbackReason,
			UsingOverride:  false,
			Verified:       true,
		},
	}
}

// Reload resolves $NECTERE_MODEL_DIR / ~/.config/nectere/models/difficulty_v1.f32,
// verifies trust anchors and DecodeModel structure, and atomically swaps the
// active difficulty model (failing closed onto embedded weights on any error).
func Reload(opts ...overlay.VerifyOption) (overlay.F32LoadStatus, error) {
	difficultyReloadMu.Lock()
	defer difficultyReloadMu.Unlock()
	return reloadLocked(opts...)
}

func reloadLocked(opts ...overlay.VerifyOption) (overlay.F32LoadStatus, error) {
	raw, st, loadErr := overlay.LoadF32Model(RuntimeModelFilename, opts...)
	if loadErr != nil {
		emb := buildEmbeddedState(st.FallbackReason)
		activeDifficulty.Store(emb)
		return emb.status, loadErr
	}
	if !st.UsingOverride || len(raw) == 0 {
		emb := buildEmbeddedState(st.FallbackReason)
		activeDifficulty.Store(emb)
		return emb.status, nil
	}
	m, decErr := DecodeModel(raw)
	if decErr != nil {
		emb := buildEmbeddedState("decode_invalid")
		activeDifficulty.Store(emb)
		return emb.status, decErr
	}
	next := &runtimeDifficultyState{
		model:  m,
		status: st,
		sha256: m.SHA256,
	}
	activeDifficulty.Store(next)
	return next.status, nil
}

// PolicySourceSHA256 returns the SHA-256 digest of the checked Fari policy source.
func PolicySourceSHA256() string { return policySHA256Once() }

// Features captures the 18 numeric structural, graph, and historical priors
// for a single task before dispatch. Raw prose fields are excluded by design.
type Features struct {
	// Scope (8)
	OwnedPathsCount       int
	DistinctSubreposCount int
	EstimatedLOCBucket    int // 0=tiny, 1=small, 2=medium, 3=large, 4=xl
	TouchesGoFiles        bool
	TouchesFariFiles      bool
	TouchesTests          bool
	TouchesGoModOrCI      bool
	ReadOnly              bool

	// Graph topology (5)
	DepFanIn            int
	DepFanOut           int
	IsArticulationPoint bool
	GraphDepth          int
	DDPPrior            float64 // typically [-2, +2], 0 = neutral prior

	// Historical priors (5)
	RepoMedianCompileMS   float64 // milliseconds (0..120000+)
	RepoReworkRate        float64 // [0, 1]
	PathChurnRate         float64 // [0, 1]
	PeerDirtyOverlapCount int
	WitnessCount          int
}

// EncodeFeatures maps all 18 numeric inputs deterministically into [0, 1].
func (f Features) EncodeFeatures() [NumFeatures]float32 {
	var ddp float64
	if !math.IsNaN(f.DDPPrior) && !math.IsInf(f.DDPPrior, 0) {
		ddp = f.DDPPrior
	}
	ddpNorm := clamp01((ddp + 2.0) / 4.0)

	return [NumFeatures]float32{
		// Scope (8)
		normCount(f.OwnedPathsCount, 10),
		normCount(f.DistinctSubreposCount, 6),
		normCount(f.EstimatedLOCBucket, 4),
		boolF32(f.TouchesGoFiles),
		boolF32(f.TouchesFariFiles),
		boolF32(f.TouchesTests),
		boolF32(f.TouchesGoModOrCI),
		boolF32(f.ReadOnly),
		// Graph topology (5)
		normCount(f.DepFanIn, 8),
		normCount(f.DepFanOut, 8),
		boolF32(f.IsArticulationPoint),
		normCount(f.GraphDepth, 6),
		float32(ddpNorm),
		// Historical priors (5)
		float32(clamp01(f.RepoMedianCompileMS / 120000.0)),
		float32(clamp01(f.RepoReworkRate)),
		float32(clamp01(f.PathChurnRate)),
		normCount(f.PeerDirtyOverlapCount, 6),
		normCount(f.WitnessCount, 4),
	}
}

func normCount(v, scale int) float32 {
	if v <= 0 || scale <= 0 {
		return 0
	}
	if v >= scale {
		return 1
	}
	return float32(float64(v) / float64(scale))
}

func boolF32(b bool) float32 {
	if b {
		return 1
	}
	return 0
}

func clamp01(v float64) float64 {
	if math.IsNaN(v) || v <= 0 {
		return 0
	}
	if math.IsInf(v, 1) || v >= 1 {
		return 1
	}
	return v
}

// Result holds the calibrated prediction plus policy-enforced invariants.
type Result struct {
	DifficultyScore       float64
	ClampedScore          int
	Tier                  string
	TierIndex             int
	Confidence            float64
	PredictedCompileHeavy bool
	CompileHeavyProb      float64
	DurationBucket        string
	SplitCandidate        bool
	SplitProb             float64
	ModelID               string
	PolicySHA256          string
	FallbackUsed          bool
	FallbackReason        string
}

// Model stores the unpacked 2-hidden-layer MLP weights and SHA-256 identity.
type Model struct {
	InDim  int
	H1Dim  int
	H2Dim  int
	W1     []float32 // H1 * In
	B1     []float32 // H1
	W2     []float32 // H2 * H1
	B2     []float32 // H2
	WScore []float32 // 1 * H2
	BScore [1]float32
	WTier  []float32 // 4 * H2
	BTier  [4]float32
	WHeavy []float32 // 1 * H2
	BHeavy [1]float32
	WDur   []float32 // 3 * H2
	BDur   [3]float32
	WSplit []float32 // 1 * H2
	BSplit [1]float32
	SHA256 string
}

func expectedFloatCount(in, h1, h2 int) int {
	return h1*in + h1 + h2*h1 + h2 + h2 + 1 + 4*h2 + 4 + h2 + 1 + 3*h2 + 3 + h2 + 1
}

// EncodeModel serializes m using safe little-endian binary encoding (no unsafe).
func EncodeModel(m *Model) ([]byte, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: nil model", ErrInvalidWeights)
	}
	if m.InDim != NumFeatures || m.H1Dim <= 0 || m.H2Dim <= 0 || m.H1Dim > 256 || m.H2Dim > 256 {
		return nil, fmt.Errorf("%w: unsupported dimensions (%d->%d->%d)", ErrInvalidWeights, m.InDim, m.H1Dim, m.H2Dim)
	}
	if len(m.W1) != m.H1Dim*m.InDim || len(m.B1) != m.H1Dim ||
		len(m.W2) != m.H2Dim*m.H1Dim || len(m.B2) != m.H2Dim ||
		len(m.WScore) != m.H2Dim || len(m.WTier) != 4*m.H2Dim ||
		len(m.WHeavy) != m.H2Dim || len(m.WDur) != 3*m.H2Dim ||
		len(m.WSplit) != m.H2Dim {
		return nil, fmt.Errorf("%w: tensor length mismatch", ErrInvalidWeights)
	}

	nFloats := expectedFloatCount(m.InDim, m.H1Dim, m.H2Dim)
	out := make([]byte, modelHeaderBytes+nFloats*4)
	copy(out[:8], modelMagic)
	binary.LittleEndian.PutUint32(out[8:12], modelFormatVersion)
	binary.LittleEndian.PutUint32(out[12:16], uint32(m.InDim))
	binary.LittleEndian.PutUint32(out[16:20], uint32(m.H1Dim))
	binary.LittleEndian.PutUint32(out[20:24], uint32(m.H2Dim))

	off := modelHeaderBytes
	writeSlice := func(src []float32) error {
		for _, v := range src {
			f := float64(v)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return fmt.Errorf("%w: non-finite weight", ErrInvalidWeights)
			}
			binary.LittleEndian.PutUint32(out[off:off+4], math.Float32bits(v))
			off += 4
		}
		return nil
	}
	for _, s := range [][]float32{
		m.W1, m.B1, m.W2, m.B2,
		m.WScore, m.BScore[:],
		m.WTier, m.BTier[:],
		m.WHeavy, m.BHeavy[:],
		m.WDur, m.BDur[:],
		m.WSplit, m.BSplit[:],
	} {
		if err := writeSlice(s); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// DecodeModel parses binary little-endian .f32 weights safely without unsafe.
func DecodeModel(data []byte) (*Model, error) {
	if len(data) < modelHeaderBytes {
		return nil, fmt.Errorf("%w: buffer too short (%d bytes)", ErrInvalidWeights, len(data))
	}
	if string(data[:8]) != modelMagic {
		return nil, fmt.Errorf("%w: bad magic header", ErrInvalidWeights)
	}
	ver := binary.LittleEndian.Uint32(data[8:12])
	inDim := int(binary.LittleEndian.Uint32(data[12:16]))
	h1Dim := int(binary.LittleEndian.Uint32(data[16:20]))
	h2Dim := int(binary.LittleEndian.Uint32(data[20:24]))
	if ver != modelFormatVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrInvalidWeights, ver)
	}
	if inDim != NumFeatures || h1Dim <= 0 || h2Dim <= 0 || h1Dim > 256 || h2Dim > 256 {
		return nil, fmt.Errorf("%w: invalid dimensions (%d->%d->%d)", ErrInvalidWeights, inDim, h1Dim, h2Dim)
	}
	wantLen := modelHeaderBytes + expectedFloatCount(inDim, h1Dim, h2Dim)*4
	if len(data) != wantLen {
		return nil, fmt.Errorf("%w: size %d != expected %d", ErrInvalidWeights, len(data), wantLen)
	}

	off := modelHeaderBytes
	readSlice := func(dst []float32) error {
		for i := range dst {
			bits := binary.LittleEndian.Uint32(data[off : off+4])
			off += 4
			v := math.Float32frombits(bits)
			f := float64(v)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return fmt.Errorf("%w: non-finite weight", ErrInvalidWeights)
			}
			dst[i] = v
		}
		return nil
	}

	sum := sha256.Sum256(data)
	m := &Model{
		InDim:  inDim,
		H1Dim:  h1Dim,
		H2Dim:  h2Dim,
		W1:     make([]float32, h1Dim*inDim),
		B1:     make([]float32, h1Dim),
		W2:     make([]float32, h2Dim*h1Dim),
		B2:     make([]float32, h2Dim),
		WScore: make([]float32, h2Dim),
		WTier:  make([]float32, 4*h2Dim),
		WHeavy: make([]float32, h2Dim),
		WDur:   make([]float32, 3*h2Dim),
		WSplit: make([]float32, h2Dim),
		SHA256: hex.EncodeToString(sum[:]),
	}
	for _, s := range [][]float32{
		m.W1, m.B1, m.W2, m.B2,
		m.WScore, m.BScore[:],
		m.WTier, m.BTier[:],
		m.WHeavy, m.BHeavy[:],
		m.WDur, m.BDur[:],
		m.WSplit, m.BSplit[:],
	} {
		if err := readSlice(s); err != nil {
			return nil, err
		}
	}
	return m, nil
}

// Predict evaluates pre-dispatch task difficulty using the active runtime
// difficulty_v1.f32 override (when verified and valid) or embedded weights and
// the checked Fari policy guard, falling back deterministically if weights are
// corrupt or absent.
func Predict(f Features) (Result, error) {
	st := activeState()
	if st == nil || st.model == nil {
		return predictFallback(f, "missing embedded weights"), nil
	}
	return PredictWithModel(st.model, f)
}

// PredictFromBytes decodes raw .f32 weights and evaluates Features with
// deterministic fallback if decoding fails.
func PredictFromBytes(weights []byte, f Features) (Result, error) {
	m, err := DecodeModel(weights)
	if err != nil {
		return predictFallback(f, err.Error()), nil
	}
	return PredictWithModel(m, f)
}

// PredictWithModel runs fast in-process inference for m and enforces Fari policy rules.
func PredictWithModel(m *Model, f Features) (Result, error) {
	if m == nil || m.InDim != NumFeatures || m.H1Dim <= 0 || m.H2Dim <= 0 {
		return predictFallback(f, "nil or malformed model"), nil
	}
	x := f.EncodeFeatures()

	var h1Buf [256]float32
	var h2Buf [256]float32
	h1 := h1Buf[:m.H1Dim]
	h2 := h2Buf[:m.H2Dim]

	for i := 0; i < m.H1Dim; i++ {
		sum := m.B1[i]
		row := m.W1[i*NumFeatures : (i+1)*NumFeatures]
		for j := 0; j < NumFeatures; j++ {
			sum += row[j] * x[j]
		}
		if sum < 0 {
			sum = 0
		}
		h1[i] = sum
	}

	for i := 0; i < m.H2Dim; i++ {
		sum := m.B2[i]
		row := m.W2[i*m.H1Dim : (i+1)*m.H1Dim]
		for j := 0; j < m.H1Dim; j++ {
			sum += row[j] * h1[j]
		}
		if sum < 0 {
			sum = 0
		}
		h2[i] = sum
	}

	scoreProb := sigmoid64(float64(dotSlice(m.WScore, h2, m.BScore[0])))
	heavyProb := sigmoid64(float64(dotSlice(m.WHeavy, h2, m.BHeavy[0])))
	splitProb := sigmoid64(float64(dotSlice(m.WSplit, h2, m.BSplit[0])))

	var tierLogits [4]float64
	for c := 0; c < 4; c++ {
		row := m.WTier[c*m.H2Dim : (c+1)*m.H2Dim]
		tierLogits[c] = float64(dotSlice(row, h2, m.BTier[c]))
	}
	tierProbs := softmax4(tierLogits)

	var durLogits [3]float64
	for c := 0; c < 3; c++ {
		row := m.WDur[c*m.H2Dim : (c+1)*m.H2Dim]
		durLogits[c] = float64(dotSlice(row, h2, m.BDur[c]))
	}
	durProbs := softmax3(durLogits)

	rawScoreFloat := clamp01(scoreProb) * 100.0
	rawScoreInt := uint64(math.Round(rawScoreFloat))
	durIdx := argmax3(durProbs)
	durName := durationNameFromIndex(durIdx)

	pol, err := DecideDifficultyPolicy(DecideDifficultyPolicyInput{
		RawScore:          rawScoreInt,
		ReadOnly:          f.ReadOnly,
		OwnedPathsCount:   nonNegUint64(f.OwnedPathsCount),
		ModelCompileHeavy: heavyProb >= 0.5,
		ModelDuration:     durName,
		ModelSplitFlag:    splitProb >= 0.5,
	})
	if err != nil {
		return predictFallback(f, "policy error: "+err.Error()), nil
	}

	finalTierIdx := tierIndexFromName(pol.Tier)
	conf := clamp01(tierProbs[finalTierIdx])

	modelID := fallbackDifficultyModel
	if len(m.SHA256) >= 12 {
		modelID = "cogitamus-difficulty-v1-" + m.SHA256[:12]
	}

	clampedScore := int(rawScoreInt)
	if clampedScore > 100 {
		clampedScore = 100
	}

	return Result{
		DifficultyScore:       rawScoreFloat,
		ClampedScore:          clampedScore,
		Tier:                  pol.Tier,
		TierIndex:             finalTierIdx,
		Confidence:            conf,
		PredictedCompileHeavy: pol.PredictedCompileHeavy,
		CompileHeavyProb:      heavyProb,
		DurationBucket:        pol.DurationBucket,
		SplitCandidate:        pol.SplitCandidate,
		SplitProb:             splitProb,
		ModelID:               modelID,
		PolicySHA256:          PolicySourceSHA256(),
	}, nil
}

func predictFallback(f Features, reason string) Result {
	score := 15.0
	if !f.ReadOnly {
		score += float64(min(f.OwnedPathsCount, 10)) * 3.5
		score += float64(min(f.DistinctSubreposCount, 6)) * 5.0
		score += float64(min(f.EstimatedLOCBucket, 4)) * 4.0
		if f.TouchesGoFiles {
			score += 10
		}
		if f.TouchesFariFiles {
			score += 8
		}
		if f.TouchesTests {
			score += 6
		}
		if f.TouchesGoModOrCI {
			score += 10
		}
	} else {
		score += float64(min(f.DistinctSubreposCount, 4)) * 2.0
	}
	if f.IsArticulationPoint {
		score += 12
	}
	score += float64(min(f.DepFanIn+f.DepFanOut, 12)) * 1.5
	score += float64(min(f.GraphDepth, 6)) * 1.5
	if !math.IsNaN(f.DDPPrior) && !math.IsInf(f.DDPPrior, 0) {
		score += f.DDPPrior * 8.0
	}
	score += clamp01(f.RepoReworkRate)*12.0 + clamp01(f.PathChurnRate)*8.0
	if score < 0 {
		score = 0
	}
	if score > 100 {
		score = 100
	}
	rawInt := uint64(math.Round(score))
	compileHeavy := !f.ReadOnly && (f.TouchesGoFiles || f.TouchesFariFiles || f.TouchesGoModOrCI || f.TouchesTests || f.RepoMedianCompileMS >= 30000)
	durName := DurationFast
	if compileHeavy || score >= 75 {
		durName = DurationHeavy
	} else if score >= 35 {
		durName = DurationMed
	}
	pol, err := DecideDifficultyPolicy(DecideDifficultyPolicyInput{
		RawScore:          rawInt,
		ReadOnly:          f.ReadOnly,
		OwnedPathsCount:   nonNegUint64(f.OwnedPathsCount),
		ModelCompileHeavy: compileHeavy,
		ModelDuration:     durName,
		ModelSplitFlag:    !f.ReadOnly && f.OwnedPathsCount >= 4 && score >= 70,
	})
	if err != nil {
		// Deterministic pure-Go emergency clamp matching policy.fari.
		tier := tierFromScore(int(rawInt))
		heavy := !f.ReadOnly && compileHeavy
		split := !f.ReadOnly && f.OwnedPathsCount >= 4 && rawInt >= 70
		dur := DurationFast
		if f.ReadOnly {
			if rawInt >= 70 {
				dur = DurationMed
			}
		} else if heavy || rawInt >= 75 {
			dur = DurationHeavy
		} else if rawInt >= 35 {
			dur = DurationMed
		}
		return Result{
			DifficultyScore:       score,
			ClampedScore:          int(min(rawInt, 100)),
			Tier:                  tier,
			TierIndex:             tierIndexFromName(tier),
			Confidence:            0.55,
			PredictedCompileHeavy: heavy,
			CompileHeavyProb:      boolF64(heavy, 0.75, 0.15),
			DurationBucket:        dur,
			SplitCandidate:        split,
			SplitProb:             boolF64(split, 0.75, 0.15),
			ModelID:               fallbackDifficultyModel,
			PolicySHA256:          PolicySourceSHA256(),
			FallbackUsed:          true,
			FallbackReason:        reason,
		}
	}
	return Result{
		DifficultyScore:       score,
		ClampedScore:          int(min(rawInt, 100)),
		Tier:                  pol.Tier,
		TierIndex:             tierIndexFromName(pol.Tier),
		Confidence:            0.55,
		PredictedCompileHeavy: pol.PredictedCompileHeavy,
		CompileHeavyProb:      boolF64(pol.PredictedCompileHeavy, 0.75, 0.15),
		DurationBucket:        pol.DurationBucket,
		SplitCandidate:        pol.SplitCandidate,
		SplitProb:             boolF64(pol.SplitCandidate, 0.75, 0.15),
		ModelID:               fallbackDifficultyModel,
		PolicySHA256:          PolicySourceSHA256(),
		FallbackUsed:          true,
		FallbackReason:        reason,
	}
}

func dotSlice(w, x []float32, b float32) float32 {
	sum := b
	for i := range x {
		sum += w[i] * x[i]
	}
	return sum
}

func sigmoid64(x float64) float64 {
	if x >= 0 {
		return 1.0 / (1.0 + math.Exp(-x))
	}
	z := math.Exp(x)
	return z / (1.0 + z)
}

func softmax4(logits [4]float64) [4]float64 {
	m := logits[0]
	for _, v := range logits[1:] {
		if v > m {
			m = v
		}
	}
	var out [4]float64
	var sum float64
	for i, v := range logits {
		e := math.Exp(v - m)
		out[i] = e
		sum += e
	}
	if sum > 0 {
		for i := range out {
			out[i] /= sum
		}
	}
	return out
}

func softmax3(logits [3]float64) [3]float64 {
	m := logits[0]
	for _, v := range logits[1:] {
		if v > m {
			m = v
		}
	}
	var out [3]float64
	var sum float64
	for i, v := range logits {
		e := math.Exp(v - m)
		out[i] = e
		sum += e
	}
	if sum > 0 {
		for i := range out {
			out[i] /= sum
		}
	}
	return out
}

func argmax3(p [3]float64) int {
	best := 0
	if p[1] > p[best] {
		best = 1
	}
	if p[2] > p[best] {
		best = 2
	}
	return best
}

func tierIndexFromName(tier string) int {
	switch tier {
	case TierTrivial:
		return 0
	case TierStandard:
		return 1
	case TierComplex:
		return 2
	case TierCritical:
		return 3
	default:
		return 1
	}
}

func tierFromScore(score int) string {
	switch {
	case score >= 85:
		return TierCritical
	case score >= 70:
		return TierComplex
	case score >= 25:
		return TierStandard
	default:
		return TierTrivial
	}
}

func durationNameFromIndex(idx int) string {
	switch idx {
	case 0:
		return DurationFast
	case 1:
		return DurationMed
	case 2:
		return DurationHeavy
	default:
		return DurationFast
	}
}

func nonNegUint64(v int) uint64 {
	if v <= 0 {
		return 0
	}
	return uint64(v)
}

func boolF64(b bool, t, f float64) float64 {
	if b {
		return t
	}
	return f
}
