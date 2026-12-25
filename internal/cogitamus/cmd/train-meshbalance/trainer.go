package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/meshbalance"
)

const (
	// DefaultTrainSeed fixes deterministic weight initialization and data splits.
	DefaultTrainSeed uint64 = 0x6d65736862616c31 // "meshbal1"

	// DefaultTrainEpochs sets the deterministic pure-Go Adam training horizon.
	DefaultTrainEpochs = 160

	defaultTrainLR      = 0.014
	defaultTrainL2      = 1e-4
	defaultTrainBatchSz = 48
	maxObservationBytes = 16 << 20
)

var errSymlink = errors.New("train-meshbalance: symlink refused")

// Sample represents one labeled observation for the 3-head Mesh Balancing Ensemble.
type Sample struct {
	Features    meshbalance.Features `json:"features"`
	FillAction  int                  `json:"fill_action"`  // 0=skip, 1=local_fill, 2=remote_mesh_fill
	FillUrgency float64              `json:"fill_urgency"` // [0, 1]
	HedgeTarget bool                 `json:"hedge_target"`
	HedgeArms   int                  `json:"hedge_arms"` // 0, 1, 2
	ShedScore   float64              `json:"shed_score"` // [0, 1]
	EvictTier   int                  `json:"evict_tier"` // 0=retain_unique, 1=shed_low_prio, 2=shed_duplicate_hedge
	Source      string               `json:"source,omitempty"`
}

// TrainConfig parameterizes deterministic pure-Go Adam training.
type TrainConfig struct {
	Seed         uint64
	Epochs       int
	LearningRate float64
	L2Reg        float64
	BatchSize    int
}

// TrainReport summarizes dataset splits, per-head held-out evaluation accuracy,
// and cryptographic artifact receipts.
type TrainReport struct {
	Samples           int     `json:"samples"`
	TrainSamples      int     `json:"train_samples"`
	EvalSamples       int     `json:"eval_samples"`
	Epochs            int     `json:"epochs"`
	Seed              uint64  `json:"seed"`
	FinalLoss         float64 `json:"final_loss"`
	FillAccuracy      float64 `json:"fill_accuracy"`
	FillUrgencyMAE    float64 `json:"fill_urgency_mae"`
	HedgeAccuracy     float64 `json:"hedge_accuracy"`
	HedgeArmsAccuracy float64 `json:"hedge_arms_accuracy"`
	EvictTierAccuracy float64 `json:"evict_tier_accuracy"`
	ShedScoreMAE      float64 `json:"shed_score_mae"`
	ModelSHA256       string  `json:"model_sha256"`
	ArtifactBytes     int     `json:"artifact_bytes"`
	OutputPath        string  `json:"output_path,omitempty"`
	SHA256Path        string  `json:"sha256_path,omitempty"`
	LocalRuntime      bool    `json:"local_runtime,omitempty"`
	Verified          bool    `json:"verified,omitempty"`
}

type splitMix64 struct{ state uint64 }

func newSplitMix64(seed uint64) *splitMix64 {
	if seed == 0 {
		seed = DefaultTrainSeed
	}
	return &splitMix64{state: seed}
}

func (r *splitMix64) nextU64() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (r *splitMix64) f64() float64 {
	return float64(r.nextU64()>>11) * (1.0 / (1 << 53))
}

func (r *splitMix64) normal() float64 {
	u1 := r.f64()
	if u1 < 1e-12 {
		u1 = 1e-12
	}
	u2 := r.f64()
	return math.Sqrt(-2*math.Log(u1)) * math.Cos(2*math.Pi*u2)
}

func (r *splitMix64) intn(n int) int { return int(r.nextU64() % uint64(n)) }

func (r *splitMix64) shuffle(n int) []int {
	idx := make([]int, n)
	for i := range idx {
		idx[i] = i
	}
	for i := n - 1; i > 0; i-- {
		j := r.intn(i + 1)
		idx[i], idx[j] = idx[j], idx[i]
	}
	return idx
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

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func (s Sample) normalized() Sample {
	s.FillAction = clampInt(s.FillAction, 0, 2)
	s.FillUrgency = clamp01(s.FillUrgency)
	s.HedgeArms = clampInt(s.HedgeArms, 0, 2)
	if !s.HedgeTarget {
		s.HedgeArms = 0
	} else if s.HedgeArms == 0 {
		s.HedgeArms = 1
	}
	s.ShedScore = clamp01(s.ShedScore)
	s.EvictTier = clampInt(s.EvictTier, 0, 2)
	return s
}

// DefaultBootstrapSamples generates a deterministic stratified pure-Go synthetic
// training set across all 3 heads (Eager Capacity Filler, Speculative Speed-Hedge,
// and Conflict-Aware Space-Maker).
func DefaultBootstrapSamples() []Sample {
	rng := newSplitMix64(0x6d65736864617461) // "meshdata"
	out := make([]Sample, 0, 720)

	labelFromFeatures := func(f meshbalance.Features, slotKindHint int) Sample {
		fillAct := 0
		fillUrg := 0.0
		if f.ReadyTasks > 0 && f.IdleMeshSlots > 0 {
			fillUrg = clamp01(0.35 + 0.65*float64(min(f.ReadyTasks, f.IdleMeshSlots))/8.0)
			if f.RemoteFreeSlots > 0 && f.PeerHealthScore >= 0.55 && f.PeerRTTMS < 1400 &&
				((f.CompileHeavy && (f.LocalBusyRatio >= 0.35 || f.PeerCapacityNorm >= 0.55)) || f.LocalBusyRatio >= 0.80) {
				fillAct = 2
			} else {
				fillAct = 1
			}
		}

		surplus := max(0, f.IdleMeshSlots-f.ReadyTasks)
		hedge := false
		arms := 0
		if surplus > 0 && f.PathOverlapRatio < 0.2 && (f.IsArticulationPoint || f.DownstreamFanout >= 2 || f.DifficultyScore >= 65 || (f.CompileHeavy && f.DifficultyScore >= 55)) {
			hedge = true
			arms = 1
			if surplus >= 2 && (f.IsArticulationPoint || f.DifficultyScore >= 78 || f.DownstreamFanout >= 3) {
				arms = 2
			}
		}

		evictTier := slotKindHint
		var shedScore float64
		if f.PathOverlapRatio > 0.2 || evictTier == meshbalance.SlotUniquePrimary {
			evictTier = meshbalance.SlotUniquePrimary
			shedScore = clamp01(0.04 + (1.0-f.SlotPriority)*0.08)
		} else if evictTier == meshbalance.SlotDuplicateHedge {
			shedScore = clamp01(0.84 + (1.0-f.SlotPriority)*0.14)
		} else {
			evictTier = meshbalance.SlotLowPrioSaturation
			shedScore = clamp01(0.50 + (1.0-f.SlotPriority)*0.22)
		}

		return Sample{
			Features:    f,
			FillAction:  fillAct,
			FillUrgency: fillUrg,
			HedgeTarget: hedge,
			HedgeArms:   arms,
			ShedScore:   shedScore,
			EvictTier:   evictTier,
			Source:      "bootstrap",
		}
	}

	// 1. No-capacity / zero-ready skip regimes (90 samples).
	for i := 0; i < 90; i++ {
		ready := 0
		idle := 1 + i%6
		if i%2 == 0 {
			ready = 1 + i%5
			idle = 0
		}
		f := meshbalance.Features{
			ReadyTasks:          ready,
			IdleMeshSlots:       idle,
			RemoteFreeSlots:     idle / 2,
			LocalBusyRatio:      float64(i%10) * 0.1,
			PeerHealthScore:     0.2 + float64(i%4)*0.2,
			PeerCapacityNorm:    0.5,
			PeerRTTMS:           float64(100 + (i%5)*120),
			DifficultyScore:     float64(20 + (i%7)*10),
			CompileHeavy:        i%2 == 0,
			IsArticulationPoint: i%3 == 0,
			DownstreamFanout:    i % 4,
			ReworkRisk:          float64(i%5) * 0.1,
			ActiveHedges:        i % 3,
			IncomingAsyncDemand: i % 4,
			PathOverlapRatio:    0,
			SlotPriority:        0.85,
		}
		out = append(out, labelFromFeatures(f, meshbalance.SlotUniquePrimary))
	}

	// 2. Local eager fill (light tasks, cool local, or unhealthy/slow remote) (160 samples).
	for i := 0; i < 160; i++ {
		unhealthyRemote := i%4 == 0
		remoteFree := i % 4
		peerHealth := 0.85
		peerRTT := 80.0 + float64(i%4)*40.0
		if unhealthyRemote {
			peerHealth = 0.25
			peerRTT = 1650.0
		}
		f := meshbalance.Features{
			ReadyTasks:          1 + i%6,
			IdleMeshSlots:       1 + i%8,
			RemoteFreeSlots:     remoteFree,
			LocalBusyRatio:      0.05 + float64(i%4)*0.08,
			PeerHealthScore:     peerHealth,
			PeerCapacityNorm:    0.35 + float64(i%3)*0.1,
			PeerRTTMS:           peerRTT,
			DifficultyScore:     15 + float64(i%4)*10 + rng.f64()*4,
			CompileHeavy:        unhealthyRemote && i%2 == 0,
			IsArticulationPoint: false,
			DownstreamFanout:    i % 2,
			ReworkRisk:          0.05 + float64(i%4)*0.04,
			ActiveHedges:        0,
			IncomingAsyncDemand: 1 + i%3,
			PathOverlapRatio:    0.0,
			SlotPriority:        0.75 + float64(i%3)*0.08,
		}
		out = append(out, labelFromFeatures(f, meshbalance.SlotUniquePrimary))
	}

	// 3. Remote mesh Turn-1 eager fill (compile-heavy / busy local + healthy high-cap remote) (170 samples).
	for i := 0; i < 170; i++ {
		ready := 2 + i%8
		remoteFree := 2 + i%8
		idle := remoteFree + (1 + i%4)
		f := meshbalance.Features{
			ReadyTasks:          ready,
			IdleMeshSlots:       idle,
			RemoteFreeSlots:     remoteFree,
			LocalBusyRatio:      0.40 + float64(i%6)*0.10,
			PeerHealthScore:     0.78 + float64(i%4)*0.05,
			PeerCapacityNorm:    0.65 + float64(i%4)*0.09,
			PeerRTTMS:           35 + float64(i%6)*60,
			DifficultyScore:     55 + float64(i%5)*9,
			CompileHeavy:        true,
			IsArticulationPoint: i%3 == 0,
			DownstreamFanout:    1 + i%4,
			ReworkRisk:          0.12 + float64(i%4)*0.08,
			ActiveHedges:        i % 2,
			IncomingAsyncDemand: i % 3,
			PathOverlapRatio:    0.0,
			SlotPriority:        0.70 + float64(i%4)*0.08,
		}
		out = append(out, labelFromFeatures(f, meshbalance.SlotUniquePrimary))
	}

	// 4. Speculative speed-hedge candidates (surplus > 0 + critical/high-difficulty) (150 samples).
	for i := 0; i < 150; i++ {
		ready := 1 + i%3
		surplus := 1 + i%5
		idle := ready + surplus
		art := i%3 != 0
		diff := 66.0 + float64(i%5)*7.0
		if !art {
			diff = 74.0 + float64(i%4)*6.0
		}
		f := meshbalance.Features{
			ReadyTasks:          ready,
			IdleMeshSlots:       idle,
			RemoteFreeSlots:     1 + surplus/2,
			LocalBusyRatio:      0.25 + float64(i%5)*0.12,
			PeerHealthScore:     0.85,
			PeerCapacityNorm:    0.70 + float64(i%3)*0.1,
			PeerRTTMS:           40 + float64(i%4)*50,
			DifficultyScore:     diff,
			CompileHeavy:        i%2 == 0,
			IsArticulationPoint: art,
			DownstreamFanout:    2 + i%4,
			ReworkRisk:          0.25 + float64(i%5)*0.10,
			ActiveHedges:        i % 2,
			IncomingAsyncDemand: 0,
			PathOverlapRatio:    0.0,
			SlotPriority:        0.70,
		}
		out = append(out, labelFromFeatures(f, meshbalance.SlotUniquePrimary))
	}

	// 5. Conflict-Aware Space-Maker slots (duplicate hedges vs low-prio vs unique/colliding) (150 samples).
	for i := 0; i < 150; i++ {
		var slotKind int
		var slotPrio, overlap float64
		var activeHedges int
		switch i % 3 {
		case 0: // Duplicate speculative hedge -> shed FIRST (Tier 2)
			slotKind = meshbalance.SlotDuplicateHedge
			slotPrio = 0.05 + float64(i%4)*0.04
			overlap = 0.0
			activeHedges = 2 + i%5
		case 1: // Low-priority saturation slot -> shed SECOND (Tier 1)
			slotKind = meshbalance.SlotLowPrioSaturation
			slotPrio = 0.30 + float64(i%4)*0.06
			overlap = 0.0
			activeHedges = i % 2
		default: // Unique primary or conflicting -> retain (Tier 0)
			slotKind = meshbalance.SlotUniquePrimary
			slotPrio = 0.72 + float64(i%4)*0.07
			if i%6 == 5 {
				overlap = 0.75
			}
			activeHedges = i % 2
		}
		f := meshbalance.Features{
			ReadyTasks:          2 + i%4,
			IdleMeshSlots:       2 + i%6,
			RemoteFreeSlots:     1 + i%4,
			LocalBusyRatio:      0.45 + float64(i%4)*0.12,
			PeerHealthScore:     0.85,
			PeerCapacityNorm:    0.65,
			PeerRTTMS:           60 + float64(i%4)*50,
			DifficultyScore:     40 + float64(i%5)*10,
			CompileHeavy:        i%2 == 0,
			IsArticulationPoint: slotKind == meshbalance.SlotUniquePrimary && i%2 == 0,
			DownstreamFanout:    i % 3,
			ReworkRisk:          0.1 + float64(i%4)*0.1,
			ActiveHedges:        activeHedges,
			IncomingAsyncDemand: 2 + i%6,
			PathOverlapRatio:    overlap,
			SlotPriority:        slotPrio,
		}
		out = append(out, labelFromFeatures(f, slotKind))
	}

	return out
}

// LoadSamplesFromJSON reads Samples from a JSON array or NDJSON stream, refusing symlinks.
func LoadSamplesFromJSON(path string) ([]Sample, error) {
	clean := filepath.Clean(path)
	fi, err := os.Lstat(clean)
	if err != nil {
		return nil, fmt.Errorf("stat json %q: %w", clean, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: %s", errSymlink, clean)
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("json %q is not a regular file", clean)
	}
	if fi.Size() > maxObservationBytes {
		return nil, fmt.Errorf("json %q exceeds %d bytes", clean, maxObservationBytes)
	}
	data, err := os.ReadFile(clean)
	if err != nil {
		return nil, fmt.Errorf("read json %q: %w", clean, err)
	}
	return ParseSamplesJSON(data)
}

// ParseSamplesJSON parses either a JSON array or NDJSON lines into Samples.
func ParseSamplesJSON(data []byte) ([]Sample, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, nil
	}
	var out []Sample
	if trimmed[0] == '[' {
		if err := json.Unmarshal(trimmed, &out); err != nil {
			return nil, fmt.Errorf("decode sample array: %w", err)
		}
	} else {
		sc := bufio.NewScanner(bytes.NewReader(trimmed))
		sc.Buffer(make([]byte, 64*1024), maxObservationBytes)
		lineNo := 0
		for sc.Scan() {
			lineNo++
			line := bytes.TrimSpace(sc.Bytes())
			if len(line) == 0 {
				continue
			}
			var s Sample
			if err := json.Unmarshal(line, &s); err != nil {
				return nil, fmt.Errorf("decode ndjson line %d: %w", lineNo, err)
			}
			out = append(out, s)
		}
		if err := sc.Err(); err != nil {
			return nil, fmt.Errorf("scan ndjson: %w", err)
		}
	}
	for i := range out {
		out[i] = out[i].normalized()
	}
	return out, nil
}

type denseLayer struct {
	in, out        int
	w, b, gw, gb   []float64
	mw, vw, mb, vb []float64
}

func newDenseLayer(in, out int, r *splitMix64) *denseLayer {
	scale := math.Sqrt(2.0 / float64(in))
	w := make([]float64, out*in)
	for i := range w {
		w[i] = r.normal() * scale
	}
	return &denseLayer{
		in: in, out: out, w: w, b: make([]float64, out),
		gw: make([]float64, out*in), gb: make([]float64, out),
		mw: make([]float64, out*in), vw: make([]float64, out*in),
		mb: make([]float64, out), vb: make([]float64, out),
	}
}

func (l *denseLayer) zeroGrad() { clear(l.gw); clear(l.gb) }

func (l *denseLayer) stepAdam(lr, l2, invBatch float64, step int) {
	const b1, b2, eps = 0.9, 0.999, 1e-8
	c1 := 1.0 - math.Pow(b1, float64(step))
	c2 := 1.0 - math.Pow(b2, float64(step))
	for i := range l.w {
		g := l.gw[i]*invBatch + l2*l.w[i]
		l.mw[i] = b1*l.mw[i] + (1-b1)*g
		l.vw[i] = b2*l.vw[i] + (1-b2)*g*g
		l.w[i] -= lr * (l.mw[i] / c1) / (math.Sqrt(l.vw[i]/c2) + eps)
	}
	for i := range l.b {
		g := l.gb[i] * invBatch
		l.mb[i] = b1*l.mb[i] + (1-b1)*g
		l.vb[i] = b2*l.vb[i] + (1-b2)*g*g
		l.b[i] -= lr * (l.mb[i] / c1) / (math.Sqrt(l.vb[i]/c2) + eps)
	}
}

func toF32Slice(src []float64) []float32 {
	out := make([]float32, len(src))
	for i, v := range src {
		out[i] = float32(v)
	}
	return out
}

func sigmoid64(x float64) float64 {
	if x >= 0 {
		return 1.0 / (1.0 + math.Exp(-x))
	}
	z := math.Exp(x)
	return z / (1.0 + z)
}

func softmax3(logits [3]float64) [3]float64 {
	m := logits[0]
	for _, v := range logits[1:] {
		if v > m {
			m = v
		}
	}
	var p [3]float64
	var sum float64
	for i, v := range logits {
		p[i] = math.Exp(v - m)
		sum += p[i]
	}
	if sum > 0 {
		for i := range p {
			p[i] /= sum
		}
	}
	return p
}

// TrainModel deterministically trains the 16->24->16 3-head Mesh Balancing MLP
// with L2-regularized Adam in pure Go and exports meshbalance_v1.f32 bytes.
func TrainModel(samples []Sample, cfg TrainConfig) ([]byte, TrainReport, error) {
	if len(samples) < 8 {
		return nil, TrainReport{}, fmt.Errorf("need at least 8 samples, got %d", len(samples))
	}
	if cfg.Seed == 0 {
		cfg.Seed = DefaultTrainSeed
	}
	if cfg.Epochs <= 0 {
		cfg.Epochs = DefaultTrainEpochs
	}
	if cfg.LearningRate <= 0 {
		cfg.LearningRate = defaultTrainLR
	}
	if cfg.L2Reg <= 0 {
		cfg.L2Reg = defaultTrainL2
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultTrainBatchSz
	}

	norm := make([]Sample, len(samples))
	encodedX := make([][meshbalance.NumFeatures]float64, len(samples))
	for i, s := range samples {
		ns := s.normalized()
		norm[i] = ns
		x32 := ns.Features.EncodeFeatures()
		for j := 0; j < meshbalance.NumFeatures; j++ {
			encodedX[i][j] = float64(x32[j])
		}
	}

	rng := newSplitMix64(cfg.Seed)
	perm := rng.shuffle(len(norm))
	nHold := len(norm) / 5
	var trainIdx, evalIdx []int
	if nHold >= 10 && len(norm)-nHold >= 20 {
		evalIdx = perm[:nHold]
		trainIdx = perm[nHold:]
	} else {
		trainIdx = perm
		evalIdx = perm
	}

	const inDim, h1Dim, h2Dim = meshbalance.NumFeatures, meshbalance.DefaultH1, meshbalance.DefaultH2
	l1 := newDenseLayer(inDim, h1Dim, rng)
	l2 := newDenseLayer(h1Dim, h2Dim, rng)
	hFiller := newDenseLayer(h2Dim, 3, rng)
	hFillUrg := newDenseLayer(h2Dim, 1, rng)
	hHedge := newDenseLayer(h2Dim, 1, rng)
	hHedgeArms := newDenseLayer(h2Dim, 3, rng)
	hShed := newDenseLayer(h2Dim, 1, rng)
	hEvict := newDenseLayer(h2Dim, 3, rng)
	layers := []*denseLayer{l1, l2, hFiller, hFillUrg, hHedge, hHedgeArms, hShed, hEvict}

	h1 := make([]float64, h1Dim)
	h2 := make([]float64, h2Dim)
	dh1 := make([]float64, h1Dim)
	dh2 := make([]float64, h2Dim)

	adamStep := 0
	var lastEpochLoss float64

	for ep := 0; ep < cfg.Epochs; ep++ {
		order := rng.shuffle(len(trainIdx))
		progress := float64(ep) / float64(max(1, cfg.Epochs-1))
		lr := cfg.LearningRate * (0.15 + 0.85*0.5*(1.0+math.Cos(math.Pi*progress)))

		var epochLoss float64
		for start := 0; start < len(order); start += cfg.BatchSize {
			end := min(len(order), start+cfg.BatchSize)
			for _, ly := range layers {
				ly.zeroGrad()
			}

			for bi := start; bi < end; bi++ {
				idx := trainIdx[order[bi]]
				s := norm[idx]
				x := encodedX[idx][:]

				for i := 0; i < h1Dim; i++ {
					sum := l1.b[i]
					row := l1.w[i*inDim : (i+1)*inDim]
					for j := 0; j < inDim; j++ {
						sum += row[j] * x[j]
					}
					if sum < 0 {
						sum = 0
					}
					h1[i] = sum
				}
				for i := 0; i < h2Dim; i++ {
					sum := l2.b[i]
					row := l2.w[i*h1Dim : (i+1)*h1Dim]
					for j := 0; j < h1Dim; j++ {
						sum += row[j] * h1[j]
					}
					if sum < 0 {
						sum = 0
					}
					h2[i] = sum
				}

				// Head 1a: FillAction 3-class softmax CE.
				var zFill [3]float64
				for c := 0; c < 3; c++ {
					sum := hFiller.b[c]
					row := hFiller.w[c*h2Dim : (c+1)*h2Dim]
					for j := 0; j < h2Dim; j++ {
						sum += row[j] * h2[j]
					}
					zFill[c] = sum
				}
				pFill := softmax3(zFill)
				epochLoss += -math.Log(math.Max(pFill[s.FillAction], 1e-12))
				var dzFill [3]float64
				for c := 0; c < 3; c++ {
					t := 0.0
					if c == s.FillAction {
						t = 1.0
					}
					g := pFill[c] - t
					dzFill[c] = g
					hFiller.gb[c] += g
					row := hFiller.gw[c*h2Dim : (c+1)*h2Dim]
					for j := 0; j < h2Dim; j++ {
						row[j] += g * h2[j]
					}
				}

				// Head 1b: FillUrgency sigmoid MSE.
				zUrg := hFillUrg.b[0]
				for j := 0; j < h2Dim; j++ {
					zUrg += hFillUrg.w[j] * h2[j]
				}
				pUrg := sigmoid64(zUrg)
				dUrg := pUrg - s.FillUrgency
				epochLoss += 3.0 * dUrg * dUrg
				dzUrg := 6.0 * dUrg * pUrg * (1.0 - pUrg)
				hFillUrg.gb[0] += dzUrg
				for j := 0; j < h2Dim; j++ {
					hFillUrg.gw[j] += dzUrg * h2[j]
				}

				// Head 2a: Hedge probability BCE.
				zHedge := hHedge.b[0]
				for j := 0; j < h2Dim; j++ {
					zHedge += hHedge.w[j] * h2[j]
				}
				pHedge := sigmoid64(zHedge)
				yHedge := 0.0
				if s.HedgeTarget {
					yHedge = 1.0
				}
				epochLoss += -(yHedge*math.Log(math.Max(pHedge, 1e-12)) + (1-yHedge)*math.Log(math.Max(1-pHedge, 1e-12)))
				dzHedge := pHedge - yHedge
				hHedge.gb[0] += dzHedge
				for j := 0; j < h2Dim; j++ {
					hHedge.gw[j] += dzHedge * h2[j]
				}

				// Head 2b: Hedge arms (0, 1, 2) softmax CE.
				var zArms [3]float64
				for c := 0; c < 3; c++ {
					sum := hHedgeArms.b[c]
					row := hHedgeArms.w[c*h2Dim : (c+1)*h2Dim]
					for j := 0; j < h2Dim; j++ {
						sum += row[j] * h2[j]
					}
					zArms[c] = sum
				}
				pArms := softmax3(zArms)
				epochLoss += -math.Log(math.Max(pArms[s.HedgeArms], 1e-12))
				var dzArms [3]float64
				for c := 0; c < 3; c++ {
					t := 0.0
					if c == s.HedgeArms {
						t = 1.0
					}
					g := pArms[c] - t
					dzArms[c] = g
					hHedgeArms.gb[c] += g
					row := hHedgeArms.gw[c*h2Dim : (c+1)*h2Dim]
					for j := 0; j < h2Dim; j++ {
						row[j] += g * h2[j]
					}
				}

				// Head 3a: Shed score sigmoid MSE.
				zShed := hShed.b[0]
				for j := 0; j < h2Dim; j++ {
					zShed += hShed.w[j] * h2[j]
				}
				pShed := sigmoid64(zShed)
				dShed := pShed - s.ShedScore
				epochLoss += 3.0 * dShed * dShed
				dzShed := 6.0 * dShed * pShed * (1.0 - pShed)
				hShed.gb[0] += dzShed
				for j := 0; j < h2Dim; j++ {
					hShed.gw[j] += dzShed * h2[j]
				}

				// Head 3b: Eviction tier 3-class softmax CE.
				var zEv [3]float64
				for c := 0; c < 3; c++ {
					sum := hEvict.b[c]
					row := hEvict.w[c*h2Dim : (c+1)*h2Dim]
					for j := 0; j < h2Dim; j++ {
						sum += row[j] * h2[j]
					}
					zEv[c] = sum
				}
				pEv := softmax3(zEv)
				epochLoss += -math.Log(math.Max(pEv[s.EvictTier], 1e-12))
				var dzEv [3]float64
				for c := 0; c < 3; c++ {
					t := 0.0
					if c == s.EvictTier {
						t = 1.0
					}
					g := pEv[c] - t
					dzEv[c] = g
					hEvict.gb[c] += g
					row := hEvict.gw[c*h2Dim : (c+1)*h2Dim]
					for j := 0; j < h2Dim; j++ {
						row[j] += g * h2[j]
					}
				}

				// Backprop through trunk l2 -> l1.
				for j := 0; j < h2Dim; j++ {
					if h2[j] <= 0 {
						dh2[j] = 0
						continue
					}
					g := hFillUrg.w[j]*dzUrg + hHedge.w[j]*dzHedge + hShed.w[j]*dzShed
					for c := 0; c < 3; c++ {
						g += hFiller.w[c*h2Dim+j]*dzFill[c] +
							hHedgeArms.w[c*h2Dim+j]*dzArms[c] +
							hEvict.w[c*h2Dim+j]*dzEv[c]
					}
					dh2[j] = g
				}

				clear(dh1)
				for i := 0; i < h2Dim; i++ {
					if h2[i] <= 0 {
						continue
					}
					g := dh2[i]
					l2.gb[i] += g
					wRow := l2.w[i*h1Dim : (i+1)*h1Dim]
					gwRow := l2.gw[i*h1Dim : (i+1)*h1Dim]
					for j := 0; j < h1Dim; j++ {
						gwRow[j] += g * h1[j]
						dh1[j] += g * wRow[j]
					}
				}

				for i := 0; i < h1Dim; i++ {
					if h1[i] <= 0 {
						continue
					}
					g := dh1[i]
					l1.gb[i] += g
					gwRow := l1.gw[i*inDim : (i+1)*inDim]
					for j := 0; j < inDim; j++ {
						gwRow[j] += g * x[j]
					}
				}
			}

			adamStep++
			invBatch := 1.0 / float64(end-start)
			for _, ly := range layers {
				ly.stepAdam(lr, cfg.L2Reg, invBatch, adamStep)
			}
		}
		lastEpochLoss = epochLoss / float64(len(trainIdx))
	}

	mdl := &meshbalance.Model{
		InDim:        inDim,
		H1Dim:        h1Dim,
		H2Dim:        h2Dim,
		W1:           toF32Slice(l1.w),
		B1:           toF32Slice(l1.b),
		W2:           toF32Slice(l2.w),
		B2:           toF32Slice(l2.b),
		WFiller:      toF32Slice(hFiller.w),
		BFiller:      [3]float32{float32(hFiller.b[0]), float32(hFiller.b[1]), float32(hFiller.b[2])},
		WFillUrgency: toF32Slice(hFillUrg.w),
		BFillUrgency: [1]float32{float32(hFillUrg.b[0])},
		WHedge:       toF32Slice(hHedge.w),
		BHedge:       [1]float32{float32(hHedge.b[0])},
		WHedgeArms:   toF32Slice(hHedgeArms.w),
		BHedgeArms:   [3]float32{float32(hHedgeArms.b[0]), float32(hHedgeArms.b[1]), float32(hHedgeArms.b[2])},
		WShed:        toF32Slice(hShed.w),
		BShed:        [1]float32{float32(hShed.b[0])},
		WEvictTier:   toF32Slice(hEvict.w),
		BEvictTier:   [3]float32{float32(hEvict.b[0]), float32(hEvict.b[1]), float32(hEvict.b[2])},
	}

	rawBytes, err := meshbalance.EncodeModel(mdl)
	if err != nil {
		return nil, TrainReport{}, err
	}
	decoded, err := meshbalance.DecodeModel(rawBytes)
	if err != nil {
		return nil, TrainReport{}, fmt.Errorf("verify round-trip decode: %w", err)
	}

	sum := sha256.Sum256(rawBytes)
	digest := hex.EncodeToString(sum[:])

	var fillOK, hedgeOK, armsOK, evictOK int
	var urgMAE, shedMAE float64
	for _, idx := range evalIdx {
		s := norm[idx]
		pred, pErr := meshbalance.PredictWithModel(decoded, s.Features)
		if pErr != nil {
			return nil, TrainReport{}, fmt.Errorf("eval predict: %w", pErr)
		}
		if pred.FillActionIdx == s.FillAction {
			fillOK++
		}
		if (pred.HedgeProb >= 0.5) == s.HedgeTarget {
			hedgeOK++
		}
		if pred.ExtraHedgeArms == s.HedgeArms {
			armsOK++
		}
		if pred.EvictTierIdx == s.EvictTier {
			evictOK++
		}
		urgMAE += math.Abs(pred.FillUrgency - s.FillUrgency)
		shedMAE += math.Abs(pred.ShedScore - s.ShedScore)
	}

	nEval := float64(max(1, len(evalIdx)))
	return rawBytes, TrainReport{
		Samples:           len(norm),
		TrainSamples:      len(trainIdx),
		EvalSamples:       len(evalIdx),
		Epochs:            cfg.Epochs,
		Seed:              cfg.Seed,
		FinalLoss:         lastEpochLoss,
		FillAccuracy:      float64(fillOK) / nEval,
		FillUrgencyMAE:    urgMAE / nEval,
		HedgeAccuracy:     float64(hedgeOK) / nEval,
		HedgeArmsAccuracy: float64(armsOK) / nEval,
		EvictTierAccuracy: float64(evictOK) / nEval,
		ShedScoreMAE:      shedMAE / nEval,
		ModelSHA256:       digest,
		ArtifactBytes:     len(rawBytes),
	}, nil
}
