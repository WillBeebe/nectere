package latent

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	// ProbeWeightsDomain binds probe SHA-256 digests, mirroring jev_bandit_snapshots.
	ProbeWeightsDomain = "nectere.latent.probe.weights.v1\x00"
	ProbeHeads         = 3 // 0: uncertainty, 1: stall, 2: defect_risk
	MaxProbeDim        = 512
	MaxProbeHistory    = 256
	DefaultMinSamples  = 12
)

// AllowedAdvisoryActions is the exhaustive set of actions probe_advisory may emit.
// "approve" and "skip_witness" are deliberately absent.
var AllowedAdvisoryActions = map[string]bool{
	"escalate_witness":  true,
	"escalate_model":    true,
	"compact_candidate": true,
	"taper_candidate":   true,
	"hold":              true,
}

// ProbeMeta identifies the model checkpoint, layer, and calibration history of a probe.
type ProbeMeta struct {
	ModelFingerprint string    `json:"model_fingerprint"`
	LayerIndex       uint16    `json:"layer_index"`
	Samples          uint64    `json:"samples"`
	Lambda           float64   `json:"lambda"`
	TrainedAt        time.Time `json:"trained_at"`
}

// ProbeModel is a 3-head linear ridge probe mapping a hidden-state vector (dim <= 512)
// to bounded (uncertainty, stall, defect_risk) probabilities in [0, 1].
type ProbeModel struct {
	Meta          ProbeMeta       `json:"meta"`
	Dim           int             `json:"dim"`
	Weights       [3][]float64    `json:"weights"`
	Bias          [3]float64      `json:"bias"`
	WeightsSHA256 string          `json:"weights_sha256"`
}

// ProbeScores holds calibrated probabilities in [0, 1] for the three advisory heads.
type ProbeScores struct {
	Uncertainty float64 `json:"uncertainty"`
	Stall       float64 `json:"stall"`
	DefectRisk  float64 `json:"defect_risk"`
}

// ProbeGateConfig controls how probe readings enter the compiled Fari 2 probe_advisory gate.
type ProbeGateConfig struct {
	Mode       string `json:"mode"`        // "off" | "shadow" (default) | "advisory"
	MinSamples uint64 `json:"min_samples"` // default 12
}

// Normalize fills defaults for zero-valued fields.
func (c ProbeGateConfig) Normalize() ProbeGateConfig {
	if strings.TrimSpace(c.Mode) == "" {
		c.Mode = "shadow"
	}
	if c.MinSamples == 0 {
		c.MinSamples = DefaultMinSamples
	}
	return c
}

// ProbeEvalInput is the telemetry record sent by an MLX/vLLM/SGLang sidecar.
type ProbeEvalInput struct {
	SwarmID          string       `json:"swarm_id"`
	MemberName       string       `json:"member_name"`
	TaskName         string       `json:"task_name,omitempty"`
	ModelFingerprint string       `json:"model_fingerprint,omitempty"`
	LayerIndex       uint16       `json:"layer_index,omitempty"`
	Scores           *ProbeScores `json:"scores,omitempty"`
	Hidden           []float64    `json:"hidden,omitempty"`
	CtxFill          float64      `json:"ctx_fill"` // [0, 1]
	CallsElapsed     uint64       `json:"calls_elapsed"`
	SampleCount      uint64       `json:"sample_count,omitempty"`
}

// ProbeAdvisory is the recorded output of evaluating a probe reading via Fari 2.
type ProbeAdvisory struct {
	SwarmID          string      `json:"swarm_id"`
	MemberName       string      `json:"member_name"`
	TaskName         string      `json:"task_name,omitempty"`
	ModelFingerprint string      `json:"model_fingerprint,omitempty"`
	Scores           ProbeScores `json:"scores"`
	CtxFillPct       uint64      `json:"ctx_fill_pct"`
	CallsElapsed     uint64      `json:"calls_elapsed"`
	SampleCount      uint64      `json:"sample_count"`
	Mode             string      `json:"mode"`
	Ruling           string      `json:"ruling"` // "grant" (advisory), "defer" (shadow/warmup), "deny" (off/invalid)
	Action           string      `json:"action"` // one of AllowedAdvisoryActions
	Shadow           bool        `json:"shadow"`
	Reason           string      `json:"reason"`
	PolicySHA256     string      `json:"policy_sha256"`
	RecordedAt       time.Time   `json:"recorded_at"`
}

func computeProbeWeightsDigest(m *ProbeModel) string {
	h := sha256.New()
	_, _ = h.Write([]byte(ProbeWeightsDomain))
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(m.Dim))
	_, _ = h.Write(b[:])
	for head := 0; head < ProbeHeads; head++ {
		for _, w := range m.Weights[head] {
			binary.BigEndian.PutUint64(b[:], math.Float64bits(w))
			_, _ = h.Write(b[:])
		}
		binary.BigEndian.PutUint64(b[:], math.Float64bits(m.Bias[head]))
		_, _ = h.Write(b[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}

// VerifyWeights checks structural bounds and the SHA-256 digest of m.
func (m *ProbeModel) VerifyWeights() error {
	if m == nil {
		return errors.New("latent: nil probe model")
	}
	if m.Dim <= 0 || m.Dim > MaxProbeDim {
		return fmt.Errorf("latent: probe dim %d out of range 1..%d", m.Dim, MaxProbeDim)
	}
	for head := 0; head < ProbeHeads; head++ {
		if len(m.Weights[head]) != m.Dim {
			return fmt.Errorf("latent: head %d weight length %d != dim %d", head, len(m.Weights[head]), m.Dim)
		}
		for _, w := range m.Weights[head] {
			if math.IsNaN(w) || math.IsInf(w, 0) {
				return errors.New("latent: non-finite probe weight")
			}
		}
		if math.IsNaN(m.Bias[head]) || math.IsInf(m.Bias[head], 0) {
			return errors.New("latent: non-finite probe bias")
		}
	}
	want := computeProbeWeightsDigest(m)
	if subtle.ConstantTimeCompare([]byte(want), []byte(strings.ToLower(strings.TrimSpace(m.WeightsSHA256)))) != 1 {
		return errors.New("latent: probe weights SHA-256 mismatch")
	}
	return nil
}

func sigmoid(x float64) float64 {
	if x >= 0 {
		z := math.Exp(-x)
		return 1.0 / (1.0 + z)
	}
	z := math.Exp(x)
	return z / (1.0 + z)
}

func clamp01(x float64) float64 {
	if math.IsNaN(x) || x <= 0 {
		return 0
	}
	if x >= 1 {
		return 1
	}
	return x
}

func probToPct(x float64) uint64 {
	return uint64(math.Round(clamp01(x) * 100.0))
}

// FitRidge fits a 3-head linear ridge regression (with unpenalized bias) onto targets
// y in [0, 1] (mapped via clamped logit so Score's sigmoid recovers probabilities).
func FitRidge(xs [][]float64, ys [][3]float64, lambda float64, meta ProbeMeta) (*ProbeModel, error) {
	if len(xs) == 0 || len(xs) != len(ys) {
		return nil, errors.New("latent: xs and ys must be non-empty and equal length")
	}
	dim := len(xs[0])
	if dim == 0 || dim > MaxProbeDim {
		return nil, fmt.Errorf("latent: probe dim %d out of range 1..%d", dim, MaxProbeDim)
	}
	if lambda <= 0 || math.IsNaN(lambda) || math.IsInf(lambda, 0) {
		return nil, errors.New("latent: ridge lambda must be finite and > 0")
	}
	p := dim + 1 // last column is bias
	xtx := make([]float64, p*p)
	xty := make([]float64, p*ProbeHeads)
	const eps = 1e-3
	for i, x := range xs {
		if len(x) != dim {
			return nil, fmt.Errorf("latent: row %d length %d != %d", i, len(x), dim)
		}
		var ty [ProbeHeads]float64
		for h := 0; h < ProbeHeads; h++ {
			v := math.Min(1-eps, math.Max(eps, ys[i][h]))
			ty[h] = math.Log(v / (1 - v))
		}
		for r := 0; r < p; r++ {
			xr := 1.0
			if r < dim {
				xr = x[r]
				if math.IsNaN(xr) || math.IsInf(xr, 0) {
					return nil, fmt.Errorf("latent: non-finite feature at [%d,%d]", i, r)
				}
			}
			rowOff := r * p
			for c := r; c < p; c++ {
				xc := 1.0
				if c < dim {
					xc = x[c]
				}
				xtx[rowOff+c] += xr * xc
			}
			for h := 0; h < ProbeHeads; h++ {
				xty[r*ProbeHeads+h] += xr * ty[h]
			}
		}
	}
	for r := 0; r < p; r++ {
		for c := 0; c < r; c++ {
			xtx[r*p+c] = xtx[c*p+r]
		}
		if r < dim {
			xtx[r*p+r] += lambda
		} else {
			xtx[r*p+r] += 1e-9 // numerical guard on bias
		}
	}

	sol, err := solveLinearMulti(xtx, xty, p, ProbeHeads)
	if err != nil {
		return nil, err
	}
	meta.Samples = uint64(len(xs))
	meta.Lambda = lambda
	if meta.TrainedAt.IsZero() {
		meta.TrainedAt = time.Now().UTC()
	}
	m := &ProbeModel{Meta: meta, Dim: dim}
	for h := 0; h < ProbeHeads; h++ {
		w := make([]float64, dim)
		for j := 0; j < dim; j++ {
			w[j] = sol[j*ProbeHeads+h]
		}
		m.Weights[h] = w
		m.Bias[h] = sol[dim*ProbeHeads+h]
	}
	m.WeightsSHA256 = computeProbeWeightsDigest(m)
	return m, nil
}

func solveLinearMulti(a, b []float64, n, rhs int) ([]float64, error) {
	for col := 0; col < n; col++ {
		pivot := col
		maxAbs := math.Abs(a[col*n+col])
		for r := col + 1; r < n; r++ {
			if v := math.Abs(a[r*n+col]); v > maxAbs {
				maxAbs = v
				pivot = r
			}
		}
		if maxAbs < 1e-12 {
			return nil, errors.New("latent: singular ridge system")
		}
		if pivot != col {
			for c := col; c < n; c++ {
				a[col*n+c], a[pivot*n+c] = a[pivot*n+c], a[col*n+c]
			}
			for h := 0; h < rhs; h++ {
				b[col*rhs+h], b[pivot*rhs+h] = b[pivot*rhs+h], b[col*rhs+h]
			}
		}
		diag := a[col*n+col]
		for r := col + 1; r < n; r++ {
			f := a[r*n+col] / diag
			if f == 0 {
				continue
			}
			for c := col; c < n; c++ {
				a[r*n+c] -= f * a[col*n+c]
			}
			for h := 0; h < rhs; h++ {
				b[r*rhs+h] -= f * b[col*rhs+h]
			}
		}
	}
	x := make([]float64, n*rhs)
	for r := n - 1; r >= 0; r-- {
		diag := a[r*n+r]
		for h := 0; h < rhs; h++ {
			sum := b[r*rhs+h]
			for c := r + 1; c < n; c++ {
				sum -= a[r*n+c] * x[c*rhs+h]
			}
			x[r*rhs+h] = sum / diag
		}
	}
	return x, nil
}

// Score runs the 3-head linear probe on hidden and returns sigmoid probabilities.
func (m *ProbeModel) Score(hidden []float64) (ProbeScores, error) {
	if m == nil {
		return ProbeScores{}, errors.New("latent: nil probe model")
	}
	if len(hidden) != m.Dim {
		return ProbeScores{}, fmt.Errorf("latent: hidden dim %d != probe dim %d", len(hidden), m.Dim)
	}
	var out [ProbeHeads]float64
	for h := 0; h < ProbeHeads; h++ {
		acc := m.Bias[h]
		w := m.Weights[h]
		for j, x := range hidden {
			if math.IsNaN(x) || math.IsInf(x, 0) {
				return ProbeScores{}, fmt.Errorf("latent: non-finite hidden[%d]", j)
			}
			acc += w[j] * x
		}
		out[h] = sigmoid(acc)
	}
	return ProbeScores{Uncertainty: out[0], Stall: out[1], DefectRisk: out[2]}, nil
}

// EvaluateProbe routes scores through the compiled Fari 2 probe_advisory decision.
func EvaluateProbe(in ProbeEvalInput, scores ProbeScores, cfg ProbeGateConfig) (ProbeAdvisory, error) {
	cfg = cfg.Normalize()
	if in.CtxFill < 0 || in.CtxFill > 1 || math.IsNaN(in.CtxFill) {
		return ProbeAdvisory{}, errors.New("latent: ctx_fill must be in [0, 1]")
	}
	clean := ProbeScores{
		Uncertainty: clamp01(scores.Uncertainty),
		Stall:       clamp01(scores.Stall),
		DefectRisk:  clamp01(scores.DefectRisk),
	}
	ctxPct := probToPct(in.CtxFill)
	res, err := LatentPolicyProbeAdvisory(LatentPolicyProbeAdvisoryInput{
		UncertaintyPct: probToPct(clean.Uncertainty),
		StallPct:       probToPct(clean.Stall),
		DefectRiskPct:  probToPct(clean.DefectRisk),
		CtxFillPct:     ctxPct,
		CallsElapsed:   in.CallsElapsed,
		SampleCount:    in.SampleCount,
		MinSamples:     cfg.MinSamples,
		Mode:           cfg.Mode,
	})
	if err != nil {
		return ProbeAdvisory{}, fmt.Errorf("latent: probe_advisory: %w", err)
	}
	action := res.Value
	if res.Ruling == "deny" {
		action = "hold"
	} else if !AllowedAdvisoryActions[action] {
		return ProbeAdvisory{}, fmt.Errorf("latent: unexpected probe action %q", action)
	}
	return ProbeAdvisory{
		SwarmID:          strings.TrimSpace(in.SwarmID),
		MemberName:       strings.TrimSpace(in.MemberName),
		TaskName:         strings.TrimSpace(in.TaskName),
		ModelFingerprint: strings.TrimSpace(in.ModelFingerprint),
		Scores:           clean,
		CtxFillPct:       ctxPct,
		CallsElapsed:     in.CallsElapsed,
		SampleCount:      in.SampleCount,
		Mode:             cfg.Mode,
		Ruling:           res.Ruling,
		Action:           action,
		Shadow:           cfg.Mode != "advisory" || res.Ruling != "grant",
		Reason:           res.Reason,
		PolicySHA256:     PolicySourceSHA256(),
		RecordedAt:       time.Now().UTC(),
	}, nil
}

// ProbeStore holds the latest probe advisories, aggregate counts, and an optional
// SHA-256-verified ProbeModel for raw hidden-state scoring.
type ProbeStore struct {
	mu      sync.RWMutex
	cfg     ProbeGateConfig
	model   *ProbeModel
	latest  map[string]ProbeAdvisory
	history []ProbeAdvisory
	counts  map[string]uint64
}

// ProbeStoreSnapshot is the JSON telemetry view returned by GET /api/telemetry/jev/latent/probe.
type ProbeStoreSnapshot struct {
	Config        ProbeGateConfig `json:"config"`
	PolicySHA256  string          `json:"policy_sha256"`
	ModelMeta     *ProbeMeta      `json:"model_meta,omitempty"`
	ModelDim      int             `json:"model_dim,omitempty"`
	WeightsSHA256 string          `json:"weights_sha256,omitempty"`
	TotalRecorded uint64          `json:"total_recorded"`
	ActionCounts  map[string]uint64 `json:"action_counts"`
	Recent        []ProbeAdvisory `json:"recent"`
}

// NewProbeStore creates a ProbeStore defaulting to shadow mode.
func NewProbeStore(cfg ProbeGateConfig) *ProbeStore {
	return &ProbeStore{
		cfg:    cfg.Normalize(),
		latest: make(map[string]ProbeAdvisory),
		counts: make(map[string]uint64),
	}
}

// SetConfig replaces the active probe gate configuration (off | shadow | advisory).
func (s *ProbeStore) SetConfig(cfg ProbeGateConfig) error {
	cfg = cfg.Normalize()
	if cfg.Mode != "off" && cfg.Mode != "shadow" && cfg.Mode != "advisory" {
		return fmt.Errorf("latent: invalid probe mode %q (want off, shadow, or advisory)", cfg.Mode)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cfg = cfg
	return nil
}

// SetModel installs a SHA-256-verified ridge probe model.
func (s *ProbeStore) SetModel(m *ProbeModel) error {
	if err := m.VerifyWeights(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.model = m
	return nil
}

// Ingest scores (if Hidden is provided and Scores is nil) and records a ProbeAdvisory.
func (s *ProbeStore) Ingest(in ProbeEvalInput) (ProbeAdvisory, error) {
	if strings.TrimSpace(in.SwarmID) == "" || strings.TrimSpace(in.MemberName) == "" {
		return ProbeAdvisory{}, errors.New("latent: swarm_id and member_name are required")
	}
	s.mu.RLock()
	cfg := s.cfg
	model := s.model
	s.mu.RUnlock()

	var scores ProbeScores
	switch {
	case in.Scores != nil:
		scores = *in.Scores
		if scores.Uncertainty < 0 || scores.Uncertainty > 1 ||
			scores.Stall < 0 || scores.Stall > 1 ||
			scores.DefectRisk < 0 || scores.DefectRisk > 1 ||
			math.IsNaN(scores.Uncertainty) || math.IsNaN(scores.Stall) || math.IsNaN(scores.DefectRisk) {
			return ProbeAdvisory{}, errors.New("latent: scores must be in [0, 1]")
		}
	case len(in.Hidden) > 0:
		if model == nil {
			return ProbeAdvisory{}, errors.New("latent: no probe model loaded to score hidden vector")
		}
		if in.ModelFingerprint != "" && model.Meta.ModelFingerprint != "" &&
			strings.TrimSpace(in.ModelFingerprint) != strings.TrimSpace(model.Meta.ModelFingerprint) {
			return ProbeAdvisory{}, errors.New("latent: hidden vector model_fingerprint mismatches loaded probe model")
		}
		var err error
		scores, err = model.Score(in.Hidden)
		if err != nil {
			return ProbeAdvisory{}, err
		}
		if in.SampleCount == 0 {
			in.SampleCount = model.Meta.Samples
		}
		if in.ModelFingerprint == "" {
			in.ModelFingerprint = model.Meta.ModelFingerprint
		}
	default:
		return ProbeAdvisory{}, errors.New("latent: either scores or hidden vector is required")
	}

	adv, err := EvaluateProbe(in, scores, cfg)
	if err != nil {
		return ProbeAdvisory{}, err
	}
	key := adv.SwarmID + ":" + adv.MemberName
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.latest == nil {
		s.latest = make(map[string]ProbeAdvisory)
		s.counts = make(map[string]uint64)
	}
	s.latest[key] = adv
	s.counts[adv.Action]++
	if len(s.history) >= MaxProbeHistory {
		copy(s.history, s.history[1:])
		s.history = s.history[:len(s.history)-1]
	}
	s.history = append(s.history, adv)
	return adv, nil
}

// Latest returns the most recent ProbeAdvisory recorded for (swarmID, memberName).
func (s *ProbeStore) Latest(swarmID, memberName string) (ProbeAdvisory, bool) {
	if s == nil {
		return ProbeAdvisory{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	adv, ok := s.latest[swarmID+":"+memberName]
	return adv, ok
}

// Snapshot returns a JSON-safe summary with at most limit recent entries (0 = all buffered).
func (s *ProbeStore) Snapshot(swarmID string, limit int) ProbeStoreSnapshot {
	if s == nil {
		return ProbeStoreSnapshot{
			Config:       (ProbeGateConfig{}).Normalize(),
			PolicySHA256: PolicySourceSHA256(),
			ActionCounts: map[string]uint64{},
			Recent:       []ProbeAdvisory{},
		}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	counts := make(map[string]uint64, len(s.counts))
	var total uint64
	for k, v := range s.counts {
		counts[k] = v
		total += v
	}
	recent := make([]ProbeAdvisory, 0, len(s.history))
	for i := len(s.history) - 1; i >= 0; i-- {
		ev := s.history[i]
		if swarmID != "" && ev.SwarmID != swarmID {
			continue
		}
		recent = append(recent, ev)
		if limit > 0 && len(recent) >= limit {
			break
		}
	}
	snap := ProbeStoreSnapshot{
		Config:        s.cfg,
		PolicySHA256:  PolicySourceSHA256(),
		TotalRecorded: total,
		ActionCounts:  counts,
		Recent:        slices.Clone(recent),
	}
	if s.model != nil {
		meta := s.model.Meta
		snap.ModelMeta = &meta
		snap.ModelDim = s.model.Dim
		snap.WeightsSHA256 = s.model.WeightsSHA256
	}
	return snap
}
