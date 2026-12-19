// Command train-cost-taper deterministically trains and verifies the embedded
// float32 neural models for Nectere's in-process Fari cost-control and model
// tapering suite:
//   - taper_v2.f32   (mid-task taper specialist, 3 heads)
//   - start_v2.f32   (task-start router specialist, 3 heads)
//   - cost_v2.f32    (cost-tier lexical+structural fusion specialist, 3 heads)
//   - arbiter.f32    (top-level cost & taper coordinator/arbiter, 2 heads)
//
// Zero external dependencies; bit-for-bit reproducible IEEE-754 float32 output.
// Run: go run ./internal/cogitamus/cmd/train-cost-taper [--verify]
package main

import (
	"bytes"
	"encoding/binary"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"runtime"
)

// deterministic SplitMix64 PRNG so training is 100% reproducible across platforms.
type rng struct {
	state uint64
}

func newRNG(seed uint64) *rng { return &rng{state: seed} }

func (r *rng) nextU64() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (r *rng) float64() float64 {
	return float64(r.nextU64()>>11) / (1 << 53)
}

func (r *rng) normal() float64 {
	u1 := r.float64()
	if u1 < 1e-12 {
		u1 = 1e-12
	}
	u2 := r.float64()
	return math.Sqrt(-2*math.Log(u1)) * math.Cos(2*math.Pi*u2)
}

func (r *rng) intn(n int) int {
	return int(r.nextU64() % uint64(n))
}

func (r *rng) shuffle(n int) []int {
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

type linear struct {
	in, out int
	w       []float64 // [out][in]
	b       []float64 // [out]
	gw, gb  []float64
	mw, vw  []float64
	mb, vb  []float64
}

func newLinear(in, out int, r *rng) *linear {
	scale := math.Sqrt(2.0 / float64(in))
	w := make([]float64, out*in)
	for i := range w {
		w[i] = r.normal() * scale
	}
	return &linear{
		in: in, out: out,
		w: w, b: make([]float64, out),
		gw: make([]float64, out*in), gb: make([]float64, out),
		mw: make([]float64, out*in), vw: make([]float64, out*in),
		mb: make([]float64, out), vb: make([]float64, out),
	}
}

func (l *linear) zeroGrad() {
	clear(l.gw)
	clear(l.gb)
}

func (l *linear) forward(x []float64, out []float64, relu bool) {
	for o := 0; o < l.out; o++ {
		s := l.b[o]
		row := l.w[o*l.in : (o+1)*l.in]
		for i, v := range x {
			s += row[i] * v
		}
		if relu && s < 0 {
			s = 0
		}
		out[o] = s
	}
}

func (l *linear) backward(x, y, dy, dx []float64, relu bool) {
	for o := 0; o < l.out; o++ {
		g := dy[o]
		if relu && y[o] <= 0 {
			g = 0
		}
		if g == 0 {
			continue
		}
		l.gb[o] += g
		rowW := l.w[o*l.in : (o+1)*l.in]
		rowG := l.gw[o*l.in : (o+1)*l.in]
		for i, v := range x {
			rowG[i] += g * v
			if dx != nil {
				dx[i] += g * rowW[i]
			}
		}
	}
}

func (l *linear) stepAdamW(lr, wd, invBatch float64, step int) {
	const b1, b2, eps = 0.9, 0.999, 1e-8
	bc1 := 1.0 - math.Pow(b1, float64(step))
	bc2 := 1.0 - math.Pow(b2, float64(step))
	for i := range l.w {
		g := l.gw[i] * invBatch
		l.mw[i] = b1*l.mw[i] + (1-b1)*g
		l.vw[i] = b2*l.vw[i] + (1-b2)*g*g
		mh := l.mw[i] / bc1
		vh := l.vw[i] / bc2
		l.w[i] -= lr * (mh/(math.Sqrt(vh)+eps) + wd*l.w[i])
	}
	for i := range l.b {
		g := l.gb[i] * invBatch
		l.mb[i] = b1*l.mb[i] + (1-b1)*g
		l.vb[i] = b2*l.vb[i] + (1-b2)*g*g
		mh := l.mb[i] / bc1
		vh := l.vb[i] / bc2
		l.b[i] -= lr * (mh / (math.Sqrt(vh) + eps))
	}
}

func (l *linear) writeF32(buf *bytes.Buffer) {
	for _, v := range l.w {
		_ = binary.Write(buf, binary.LittleEndian, float32(v))
	}
	for _, v := range l.b {
		_ = binary.Write(buf, binary.LittleEndian, float32(v))
	}
}

func softmax(logits []float64) []float64 {
	m := logits[0]
	for _, v := range logits[1:] {
		if v > m {
			m = v
		}
	}
	p := make([]float64, len(logits))
	var sum float64
	for i, v := range logits {
		p[i] = math.Exp(v - m)
		sum += p[i]
	}
	for i := range p {
		p[i] /= sum
	}
	return p
}

func sigmoid(x float64) float64 {
	if x >= 0 {
		z := math.Exp(-x)
		return 1 / (1 + z)
	}
	z := math.Exp(x)
	return z / (1 + z)
}

func argmax(v []float64) int {
	best := 0
	for i := 1; i < len(v); i++ {
		if v[i] > v[best] {
			best = i
		}
	}
	return best
}

// ============================================================================
// 1. Mid-Task Taper Specialist (taper_v2.f32)
// ============================================================================

type taperSample struct {
	tok       [15]uint16
	x         [34]float64
	action    int
	stillHard float64
	remDiff   int
	weight    float64
}

func encodeTaperV2(t [15]uint16) [34]float64 {
	var x [34]float64
	x[0] = float64(t[0])
	x[1] = float64(t[1]) / 4.0
	x[2+t[2]] = 1.0
	x[6] = float64(t[3] & 1)
	x[7] = float64((t[3] >> 1) & 1)
	x[8] = float64(t[4]) / 3.0
	x[9+t[5]] = 1.0
	x[12+t[6]] = 1.0
	x[17] = float64(t[7]) / 2.0
	x[18] = float64(t[8]) / 3.0
	x[19] = float64(t[9]) / 3.0
	x[20+t[10]] = 1.0
	x[26] = float64(t[11]) / 3.0
	x[27] = float64(t[12]-1) / 3.0
	x[28] = (float64(t[13]) - 2.0) / 2.0
	for b := 0; b < 5; b++ {
		x[29+b] = float64((t[14] >> b) & 1)
	}
	return x
}

func taperOracle(t [15]uint16) (action int, stillHard float64, remDiff int) {
	cat := int(t[0])
	progress := int(t[1])
	errBin := int(t[2])
	genRework := (t[3] & 1) != 0
	graphRework := (t[3] & 2) != 0
	cacheState := int(t[5])
	kvEcon := int(t[6])
	remCalls := int(t[7])
	priorSw := int(t[8])
	thinkBurn := int(t[9])
	budget := int(t[10])
	quota := int(t[11])
	costRank := int(t[12])
	prior := int(t[13])
	canThink := (t[14] & 1) != 0
	canModel := (t[14] & 2) != 0
	canEsc := (t[14] & 4) != 0
	readOnly := (t[14] & 8) != 0
	startTaper := (t[14] & 16) != 0

	tight := budget >= 3 || quota >= 2
	crit := budget >= 4 || quota >= 3

	// Head 2: still_hard
	hard := errBin >= 2 ||
		(genRework && errBin >= 1) ||
		(errBin >= 1 && prior >= 3) ||
		(prior >= 4 && progress <= 1) ||
		(graphRework && errBin >= 1 && progress <= 2)
	if hard {
		stillHard = 1.0
	}

	// Head 3: remaining_difficulty (0..4)
	rd := prior
	if readOnly {
		rd--
	}
	if progress >= 3 {
		rd--
	}
	if progress >= 4 {
		rd--
	}
	if errBin >= 1 {
		rd++
	}
	if errBin >= 2 {
		rd++
	}
	if genRework {
		rd++
	}
	if rd < 0 {
		rd = 0
	}
	if rd > 4 {
		rd = 4
	}
	remDiff = rd

	// Head 1: action (0=keep, 1=taper_thinking, 2=taper_model, 3=escalate)
	// 1. Escalation always has top priority and is never blocked by KV-cache or budget.
	if canEsc && (errBin >= 2 ||
		(genRework && errBin >= 1) ||
		(errBin >= 1 && costRank <= 2 && prior >= 3) ||
		(graphRework && errBin >= 1 && progress <= 2)) {
		return 3, stillHard, remDiff
	}

	// 2. Do not step down under errors, rework, or excessive churn.
	if errBin > 0 || genRework || (graphRework && progress >= 2) {
		return 0, stillHard, remDiff
	}
	if priorSw >= 2 && !crit {
		return 0, stillHard, remDiff
	}

	// 3. Category-specific cache-aware & budget-aware step-down.
	if cat == 0 && canThink {
		if cacheState == 0 { // warm_bust_risk: 0/61 empirical survival on thinking switches
			if kvEcon == 1 {
				return 0, stillHard, remDiff
			}
			if remCalls == 0 && !crit {
				return 0, stillHard, remDiff
			}
			econOK := kvEcon >= 3 || (kvEcon == 2 && thinkBurn >= 2 && remCalls == 2) || (kvEcon == 0 && thinkBurn >= 2 && remCalls == 2)
			progOK := progress >= 2 || (progress >= 1 && (startTaper || readOnly || tight))
			if econOK && progOK {
				return 1, stillHard, remDiff
			}
			return 0, stillHard, remDiff
		}
		// cold or warm_preserved: no warm KV-cache rewrite penalty
		if progress >= 2 || (progress >= 1 && (startTaper || readOnly || tight || thinkBurn >= 2)) {
			return 1, stillHard, remDiff
		}
		return 0, stillHard, remDiff
	}

	if cat == 1 && canModel {
		if kvEcon == 1 && cacheState == 0 {
			if crit && costRank >= 3 && remCalls >= 1 && progress >= 2 {
				return 2, stillHard, remDiff
			}
			return 0, stillHard, remDiff
		}
		if cacheState == 0 && remCalls == 0 && kvEcon <= 2 && !tight {
			return 0, stillHard, remDiff
		}
		econOK := kvEcon >= 3 || cacheState != 0 || kvEcon == 0 || (kvEcon == 2 && (tight || remCalls >= 1))
		progOK := progress >= 2 || (progress >= 1 && (startTaper || readOnly || tight || kvEcon == 4))
		if econOK && progOK {
			return 2, stillHard, remDiff
		}
		return 0, stillHard, remDiff
	}

	return 0, stillHard, remDiff
}

func trainTaperV2() ([]byte, error) {
	r := newRNG(10901)
	const nTotal = 26000
	samples := make([]taperSample, 0, nTotal)

	// Stratified sampling across clean tapering (50%), distress/rework (25%),
	// and full uniform stress coverage (25%) so clean cache/cost boundaries
	// have dense support instead of being starved by 75% random error/rework rows.
	for i := 0; i < nTotal; i++ {
		cat := uint16(r.intn(2))
		prog := uint16(r.intn(5))
		var errBin, rework, priorSw uint16
		switch {
		case i < nTotal/2:
			// Clean execution regime (most real mid-task evaluations).
			errBin = 0
			rework = 0
			if r.float64() < 0.85 {
				priorSw = uint16(r.intn(2))
			} else {
				priorSw = uint16(2 + r.intn(2))
			}
		case i < 3*nTotal/4:
			// Error / rework / graph-rework distress regime.
			errBin = uint16(r.intn(4))
			rework = uint16(r.intn(4))
			if errBin == 0 && rework == 0 {
				errBin = uint16(1 + r.intn(3))
			}
			priorSw = uint16(r.intn(4))
		default:
			// Full uniform random coverage across all cells.
			errBin = uint16(r.intn(4))
			rework = uint16(r.intn(4))
			priorSw = uint16(r.intn(4))
		}
		ctxBin := uint16(r.intn(4))
		cacheState := uint16(r.intn(3))
		kvEcon := uint16(r.intn(5))
		remCalls := uint16(r.intn(3))
		thinkBurn := uint16(r.intn(4))
		budget := uint16(r.intn(6))
		quota := uint16(r.intn(4))
		costRank := uint16(1 + r.intn(4))
		prior := uint16(r.intn(5))

		// Respect category-aligned transition masks with occasional unavailable cases.
		var flags uint16
		if cat == 0 {
			if r.float64() < 0.90 {
				flags |= 1 // can_taper_thinking
			}
		} else {
			if r.float64() < 0.90 {
				flags |= 2 // can_taper_model
			}
		}
		if r.float64() < 0.82 {
			flags |= 4 // can_escalate
		}
		if r.float64() < 0.25 {
			flags |= 8 // read_only
		}
		if r.float64() < 0.30 {
			flags |= 16 // start_expected_taper
		}
		tok := [15]uint16{cat, prog, errBin, rework, ctxBin, cacheState, kvEcon, remCalls, priorSw, thinkBurn, budget, quota, costRank, prior, flags}
		act, hard, rd := taperOracle(tok)
		samples = append(samples, taperSample{tok: tok, x: encodeTaperV2(tok), action: act, stillHard: hard, remDiff: rd, weight: 1.0})
	}

	// Split 85/15 train/holdout.
	perm := r.shuffle(len(samples))
	nHold := len(samples) * 15 / 100
	holdIdx := perm[:nHold]
	trainIdx := perm[nHold:]

	// Inverse-sqrt class weighting for balanced action accuracy.
	var counts [4]int
	for _, i := range trainIdx {
		counts[samples[i].action]++
	}
	var clsW [4]float64
	for c := range counts {
		clsW[c] = math.Sqrt(float64(len(trainIdx)) / float64(4*max(1, counts[c])))
	}

	l1 := newLinear(34, 48, r)
	l2 := newLinear(48, 32, r)
	hAct := newLinear(32, 4, r)
	hHard := newLinear(32, 1, r)
	hRem := newLinear(32, 5, r)
	layers := []*linear{l1, l2, hAct, hHard, hRem}

	const epochs = 75
	const batchSize = 128
	step := 0
	h1 := make([]float64, 48)
	h2 := make([]float64, 32)
	oAct := make([]float64, 4)
	oHard := make([]float64, 1)
	oRem := make([]float64, 5)
	dAct := make([]float64, 4)
	dHard := make([]float64, 1)
	dRem := make([]float64, 5)
	dh2 := make([]float64, 32)
	dh1 := make([]float64, 48)

	for ep := 0; ep < epochs; ep++ {
		lr := 0.008 * (0.1 + 0.9*0.5*(1+math.Cos(math.Pi*float64(ep)/float64(epochs))))
		order := r.shuffle(len(trainIdx))
		for start := 0; start < len(order); start += batchSize {
			end := min(len(order), start+batchSize)
			for _, l := range layers {
				l.zeroGrad()
			}
			for _, oi := range order[start:end] {
				s := &samples[trainIdx[oi]]
				l1.forward(s.x[:], h1, true)
				l2.forward(h1, h2, true)
				hAct.forward(h2, oAct, false)
				hHard.forward(h2, oHard, false)
				hRem.forward(h2, oRem, false)

				pAct := softmax(oAct)
				wAct := clsW[s.action] * s.weight
				for c := 0; c < 4; c++ {
					t := 0.0
					if c == s.action {
						t = 1.0
					}
					dAct[c] = (pAct[c] - t) * wAct
				}
				pHard := sigmoid(oHard[0])
				dHard[0] = (pHard - s.stillHard) * 0.6

				pRem := softmax(oRem)
				for c := 0; c < 5; c++ {
					t := 0.0
					if c == s.remDiff {
						t = 1.0
					}
					dRem[c] = (pRem[c] - t) * 0.5
				}

				clear(dh2)
				hAct.backward(h2, oAct, dAct, dh2, false)
				hHard.backward(h2, oHard, dHard, dh2, false)
				hRem.backward(h2, oRem, dRem, dh2, false)
				clear(dh1)
				l2.backward(h1, h2, dh2, dh1, true)
				l1.backward(s.x[:], h1, dh1, nil, true)
			}
			step++
			invB := 1.0 / float64(end-start)
			for _, l := range layers {
				l.stepAdamW(lr, 1e-4, invB, step)
			}
		}
	}

	// Evaluate on holdout split.
	actOK, hardOK, remOK := 0, 0, 0
	for _, idx := range holdIdx {
		s := &samples[idx]
		l1.forward(s.x[:], h1, true)
		l2.forward(h1, h2, true)
		hAct.forward(h2, oAct, false)
		hHard.forward(h2, oHard, false)
		hRem.forward(h2, oRem, false)
		if argmax(oAct) == s.action {
			actOK++
		}
		if (sigmoid(oHard[0]) >= 0.5) == (s.stillHard >= 0.5) {
			hardOK++
		}
		if argmax(oRem) == s.remDiff {
			remOK++
		}
	}
	fmt.Printf("taper_v2 holdout (%d): action=%.2f%% still_hard=%.2f%% rem_diff=%.2f%%\n",
		len(holdIdx),
		100*float64(actOK)/float64(len(holdIdx)),
		100*float64(hardOK)/float64(len(holdIdx)),
		100*float64(remOK)/float64(len(holdIdx)),
	)
	if float64(actOK)/float64(len(holdIdx)) < 0.985 || float64(hardOK)/float64(len(holdIdx)) < 0.985 {
		return nil, fmt.Errorf("taper_v2 holdout accuracy below 98.5%% threshold")
	}

	var buf bytes.Buffer
	for _, l := range layers {
		l.writeF32(&buf)
	}
	return buf.Bytes(), nil
}

// ============================================================================
// 2. Task-Start Router Specialist (start_v2.f32)
// ============================================================================

type startSample struct {
	tok         [11]uint16
	x           [26]float64
	profile     int
	expectTaper float64
	initDiff    int
}

func encodeStartV2(t [11]uint16) [26]float64 {
	var x [26]float64
	x[t[0]] = 1.0
	x[5] = (float64(t[1]) - 2.0) / 2.0
	x[6] = float64(t[2]) / 4.0
	x[7] = float64(t[3]) / 4.0
	x[8] = float64(t[4]) / 4.0
	x[9] = float64(t[5])
	x[10] = float64(t[6])
	x[11] = float64(t[7])
	x[12] = float64(t[8]) / 3.0
	x[13+t[9]] = 1.0
	x[19+t[10]] = 1.0
	if t[1] == 4 {
		x[23] = 1.0
	}
	if t[0] == 4 {
		x[24] = 1.0
	}
	if t[9] >= 3 || t[10] >= 2 {
		x[25] = 1.0
	}
	return x
}

func startOracle(t [11]uint16) (profile int, expectTaper float64, initDiff int) {
	rank := int(t[0])
	prior := int(t[1]) - 2 // -2..+2
	owned := int(t[2])
	up := int(t[3])
	down := int(t[4])
	ro := t[5] != 0
	rework := t[6] != 0
	critPath := t[7] != 0
	depth := int(t[8])
	budget := int(t[9])
	quota := int(t[10])

	floor := 1
	if rank > 0 {
		floor = rank - 1
	}
	if rework && floor < 2 {
		floor = 2
	}

	if prior == 2 {
		profile = 3
	} else {
		load := 2*owned + up + down + 3*prior
		if !ro {
			load += 2
		}
		if critPath {
			load += 2
		}
		if rework {
			load += 4
		}
		if depth >= 3 {
			load++
		}
		p := 0
		if load >= 4 {
			p++
		}
		if load >= 9 {
			p++
		}
		if load >= 16 {
			p++
		}
		profile = max(floor, p)
	}

	// Cost-control pressure step-down (never downgrades critical rank, rework, or max DDP prior).
	if !rework && rank < 4 && prior < 2 {
		if budget >= 4 || quota >= 3 {
			minFloor := 1
			if ro || rank == 1 {
				minFloor = 0
			}
			if profile > minFloor {
				profile--
			}
		} else if (budget == 3 || quota == 2) && !critPath && profile >= 2 {
			minFloor := max(1, floor)
			if profile > minFloor {
				profile--
			}
		}
	}

	// Expect mid-task taper when starting strong on a non-rework writable task with follow-through scope.
	if profile >= 2 && !ro && !rework && rank < 4 && (owned >= 1 || down >= 1) {
		expectTaper = 1.0
	}

	initDiff = [4]int{0, 1, 3, 4}[profile]
	if profile == 2 && ro && !rework {
		initDiff = 2
	} else if profile == 1 && (owned >= 2 || critPath) {
		initDiff = 2
	}
	return profile, expectTaper, initDiff
}

func trainStartV2() ([]byte, error) {
	r := newRNG(10902)
	const nTotal = 14000
	samples := make([]startSample, 0, nTotal)
	for len(samples) < nTotal {
		tok := [11]uint16{
			uint16(r.intn(5)),
			uint16(r.intn(5)),
			uint16(r.intn(5)),
			uint16(r.intn(5)),
			uint16(r.intn(5)),
			uint16(r.intn(2)),
			uint16(r.intn(2)),
			uint16(r.intn(2)),
			uint16(r.intn(4)),
			uint16(r.intn(6)),
			uint16(r.intn(4)),
		}
		p, et, id := startOracle(tok)
		samples = append(samples, startSample{tok: tok, x: encodeStartV2(tok), profile: p, expectTaper: et, initDiff: id})
	}

	perm := r.shuffle(len(samples))
	nHold := len(samples) * 15 / 100
	holdIdx := perm[:nHold]
	trainIdx := perm[nHold:]

	var counts [4]int
	for _, i := range trainIdx {
		counts[samples[i].profile]++
	}
	var clsW [4]float64
	for c := range counts {
		clsW[c] = math.Sqrt(float64(len(trainIdx)) / float64(4*max(1, counts[c])))
	}

	l1 := newLinear(26, 32, r)
	l2 := newLinear(32, 24, r)
	hProf := newLinear(24, 4, r)
	hTap := newLinear(24, 1, r)
	hDiff := newLinear(24, 5, r)
	layers := []*linear{l1, l2, hProf, hTap, hDiff}

	const epochs = 75
	const batchSize = 128
	step := 0
	h1 := make([]float64, 32)
	h2 := make([]float64, 24)
	oProf := make([]float64, 4)
	oTap := make([]float64, 1)
	oDiff := make([]float64, 5)
	dProf := make([]float64, 4)
	dTap := make([]float64, 1)
	dDiff := make([]float64, 5)
	dh2 := make([]float64, 24)
	dh1 := make([]float64, 32)

	for ep := 0; ep < epochs; ep++ {
		lr := 0.008 * (0.1 + 0.9*0.5*(1+math.Cos(math.Pi*float64(ep)/float64(epochs))))
		order := r.shuffle(len(trainIdx))
		for start := 0; start < len(order); start += batchSize {
			end := min(len(order), start+batchSize)
			for _, l := range layers {
				l.zeroGrad()
			}
			for _, oi := range order[start:end] {
				s := &samples[trainIdx[oi]]
				l1.forward(s.x[:], h1, true)
				l2.forward(h1, h2, true)
				hProf.forward(h2, oProf, false)
				hTap.forward(h2, oTap, false)
				hDiff.forward(h2, oDiff, false)

				pProf := softmax(oProf)
				wProf := clsW[s.profile]
				for c := 0; c < 4; c++ {
					t := 0.0
					if c == s.profile {
						t = 1.0
					}
					dProf[c] = (pProf[c] - t) * wProf
				}
				dTap[0] = (sigmoid(oTap[0]) - s.expectTaper) * 0.7
				pDiff := softmax(oDiff)
				for c := 0; c < 5; c++ {
					t := 0.0
					if c == s.initDiff {
						t = 1.0
					}
					dDiff[c] = (pDiff[c] - t) * 0.5
				}

				clear(dh2)
				hProf.backward(h2, oProf, dProf, dh2, false)
				hTap.backward(h2, oTap, dTap, dh2, false)
				hDiff.backward(h2, oDiff, dDiff, dh2, false)
				clear(dh1)
				l2.backward(h1, h2, dh2, dh1, true)
				l1.backward(s.x[:], h1, dh1, nil, true)
			}
			step++
			invB := 1.0 / float64(end-start)
			for _, l := range layers {
				l.stepAdamW(lr, 1e-4, invB, step)
			}
		}
	}

	profOK, tapOK, diffOK := 0, 0, 0
	for _, idx := range holdIdx {
		s := &samples[idx]
		l1.forward(s.x[:], h1, true)
		l2.forward(h1, h2, true)
		hProf.forward(h2, oProf, false)
		hTap.forward(h2, oTap, false)
		hDiff.forward(h2, oDiff, false)
		if argmax(oProf) == s.profile {
			profOK++
		}
		if (sigmoid(oTap[0]) >= 0.5) == (s.expectTaper >= 0.5) {
			tapOK++
		}
		if argmax(oDiff) == s.initDiff {
			diffOK++
		}
	}
	fmt.Printf("start_v2 holdout (%d): profile=%.2f%% expect_taper=%.2f%% init_diff=%.2f%%\n",
		len(holdIdx),
		100*float64(profOK)/float64(len(holdIdx)),
		100*float64(tapOK)/float64(len(holdIdx)),
		100*float64(diffOK)/float64(len(holdIdx)),
	)
	if float64(profOK)/float64(len(holdIdx)) < 0.985 || float64(tapOK)/float64(len(holdIdx)) < 0.99 {
		return nil, fmt.Errorf("start_v2 holdout accuracy below threshold")
	}

	var buf bytes.Buffer
	for _, l := range layers {
		l.writeF32(&buf)
	}
	return buf.Bytes(), nil
}

// ============================================================================
// 3. Cost-Tier Structural + Lexical Fusion Specialist (cost_v2.f32)
// ============================================================================

type costSample struct {
	tok        [9]uint16
	x          [25]float64
	tierDist   [4]float64
	tierClass  int
	ambiguous  bool
	needsEsc   float64
	complexity int
}

func encodeCostV2(t [9]uint16) [25]float64 {
	var x [25]float64
	x[t[0]] = 1.0
	x[4+t[1]] = 1.0
	x[12] = float64(t[2]) / 3.0
	x[13+t[3]] = 1.0
	x[17] = float64(t[4])
	x[18] = float64(t[5]) / 4.0
	x[19] = float64(t[6]) / 3.0
	for b := 0; b < 3; b++ {
		x[20+b] = float64((t[7] >> b) & 1)
	}
	x[23] = float64(t[8]) / 3.0
	if t[5] >= 3 {
		x[24] = 1.0
	}
	return x
}

func costOracle(t [9]uint16) (dist [4]float64, cls int, ambiguous bool, needsEsc float64, complexity int) {
	nbBest := int(t[0])
	nbConf := int(t[1])
	nbHits := int(t[2])
	nbRun := int(t[3])
	ro := t[4] != 0
	owned := int(t[5])
	deps := int(t[6])
	sigConc := (t[7] & 1) != 0
	sigSec := (t[7] & 2) != 0
	sigRecon := (t[7] & 4) != 0

	// Strong structural or lexical evidence?
	strongStruct := sigSec || (!ro && owned >= 3 && sigConc) || (!ro && owned >= 4 && deps >= 2) || (ro && sigRecon && !sigSec && !sigConc && owned == 0 && deps == 0 && nbHits >= 1)
	weakLex := nbHits == 0 || nbConf <= 2

	if weakLex && !strongStruct {
		// Calibrated abstention target: softmax confidence stays below CostMinConfidence (0.60).
		ambiguous = true
		cls = nbBest
		if nbHits == 0 {
			dist = [4]float64{0.25, 0.25, 0.25, 0.25}
		} else {
			dist = [4]float64{0.10, 0.10, 0.10, 0.10}
			dist[nbBest] += 0.32
			if nbRun == nbBest {
				nbRun = (nbBest + 1) % 4
			}
			dist[nbRun] += 0.28
		}
		return dist, cls, ambiguous, 0.0, 1
	}

	// Determine intrinsic tier from fused lexical + structural signals.
	tier := nbBest
	if nbHits == 0 {
		tier = 1
	}
	if sigSec && (nbBest == 3 || !ro || nbConf >= 3 || nbHits == 0) {
		tier = 3
	} else if !ro && owned >= 3 && sigConc && tier < 2 {
		tier = 2
	} else if !ro && owned >= 4 && deps >= 2 && tier < 2 {
		tier = 2
	} else if ro && sigRecon && !sigSec && !sigConc && owned == 0 && deps == 0 && nbBest <= 1 {
		tier = 0
	} else if !ro && owned >= 3 && tier == 0 {
		tier = 1
	}

	cls = tier
	dist[tier] = 0.94
	for c := 0; c < 4; c++ {
		if c != tier {
			dist[c] = 0.02
		}
	}
	if tier >= 3 || (tier == 2 && sigConc && owned >= 3) {
		needsEsc = 1.0
	}
	complexity = [4]int{0, 1, 3, 4}[tier]
	if tier == 1 && (owned >= 2 || deps >= 2) {
		complexity = 2
	}
	return dist, cls, false, needsEsc, complexity
}

func trainCostV2() ([]byte, error) {
	r := newRNG(10903)
	const nTotal = 14000
	samples := make([]costSample, 0, nTotal)
	for len(samples) < nTotal {
		nbBest := uint16(r.intn(4))
		nbConf := uint16(r.intn(8))
		nbHits := uint16(r.intn(4))
		if nbHits == 0 {
			nbConf = 0
		} else if nbConf == 0 {
			nbConf = uint16(1 + r.intn(7))
		}
		nbRun := uint16(r.intn(4))
		if nbRun == nbBest {
			nbRun = (nbBest + 1) % 4
		}
		tok := [9]uint16{
			nbBest, nbConf, nbHits, nbRun,
			uint16(r.intn(2)),
			uint16(r.intn(5)),
			uint16(r.intn(4)),
			uint16(r.intn(8)),
			uint16(r.intn(4)),
		}
		dist, cls, amb, esc, comp := costOracle(tok)
		samples = append(samples, costSample{tok: tok, x: encodeCostV2(tok), tierDist: dist, tierClass: cls, ambiguous: amb, needsEsc: esc, complexity: comp})
	}

	perm := r.shuffle(len(samples))
	nHold := len(samples) * 15 / 100
	holdIdx := perm[:nHold]
	trainIdx := perm[nHold:]

	l1 := newLinear(25, 32, r)
	l2 := newLinear(32, 24, r)
	hTier := newLinear(24, 4, r)
	hEsc := newLinear(24, 1, r)
	hComp := newLinear(24, 5, r)
	layers := []*linear{l1, l2, hTier, hEsc, hComp}

	const epochs = 75
	const batchSize = 128
	step := 0
	h1 := make([]float64, 32)
	h2 := make([]float64, 24)
	oTier := make([]float64, 4)
	oEsc := make([]float64, 1)
	oComp := make([]float64, 5)
	dTier := make([]float64, 4)
	dEsc := make([]float64, 1)
	dComp := make([]float64, 5)
	dh2 := make([]float64, 24)
	dh1 := make([]float64, 32)

	for ep := 0; ep < epochs; ep++ {
		lr := 0.008 * (0.1 + 0.9*0.5*(1+math.Cos(math.Pi*float64(ep)/float64(epochs))))
		order := r.shuffle(len(trainIdx))
		for start := 0; start < len(order); start += batchSize {
			end := min(len(order), start+batchSize)
			for _, l := range layers {
				l.zeroGrad()
			}
			for _, oi := range order[start:end] {
				s := &samples[trainIdx[oi]]
				l1.forward(s.x[:], h1, true)
				l2.forward(h1, h2, true)
				hTier.forward(h2, oTier, false)
				hEsc.forward(h2, oEsc, false)
				hComp.forward(h2, oComp, false)

				pTier := softmax(oTier)
				for c := 0; c < 4; c++ {
					dTier[c] = pTier[c] - s.tierDist[c]
				}
				dEsc[0] = (sigmoid(oEsc[0]) - s.needsEsc) * 0.6
				pComp := softmax(oComp)
				for c := 0; c < 5; c++ {
					t := 0.0
					if c == s.complexity {
						t = 1.0
					}
					dComp[c] = (pComp[c] - t) * 0.5
				}

				clear(dh2)
				hTier.backward(h2, oTier, dTier, dh2, false)
				hEsc.backward(h2, oEsc, dEsc, dh2, false)
				hComp.backward(h2, oComp, dComp, dh2, false)
				clear(dh1)
				l2.backward(h1, h2, dh2, dh1, true)
				l1.backward(s.x[:], h1, dh1, nil, true)
			}
			step++
			invB := 1.0 / float64(end-start)
			for _, l := range layers {
				l.stepAdamW(lr, 1e-4, invB, step)
			}
		}
	}

	clearN, clearOK, ambN, ambOK := 0, 0, 0, 0
	for _, idx := range holdIdx {
		s := &samples[idx]
		l1.forward(s.x[:], h1, true)
		l2.forward(h1, h2, true)
		hTier.forward(h2, oTier, false)
		p := softmax(oTier)
		best := argmax(p)
		if s.ambiguous {
			ambN++
			if p[best] < 0.60 {
				ambOK++
			}
		} else {
			clearN++
			if best == s.tierClass && p[best] >= 0.60 {
				clearOK++
			}
		}
	}
	fmt.Printf("cost_v2 holdout (%d): clear=%.2f%% (%d/%d) abstain_cal=%.2f%% (%d/%d)\n",
		len(holdIdx),
		100*float64(clearOK)/float64(max(1, clearN)), clearOK, clearN,
		100*float64(ambOK)/float64(max(1, ambN)), ambOK, ambN,
	)
	if float64(clearOK)/float64(max(1, clearN)) < 0.985 || float64(ambOK)/float64(max(1, ambN)) < 0.98 {
		return nil, fmt.Errorf("cost_v2 holdout accuracy/calibration below threshold")
	}

	var buf bytes.Buffer
	for _, l := range layers {
		l.writeF32(&buf)
	}
	return buf.Bytes(), nil
}

// ============================================================================
// 4. Top-Level Cost & Taper Coordinator / Arbiter (arbiter.f32)
// ============================================================================

type arbiterSample struct {
	tok       [9]uint16
	x         [35]float64
	directive int // 0=accept, 1=conserve, 2=hold_kv, 3=rescue_escalate
	tierCap   int // 0..3 -> rank cap 1..4
}

func encodeArbiter(t [9]uint16) [35]float64 {
	var x [35]float64
	x[t[0]] = 1.0
	x[3+t[1]] = 1.0
	x[7] = float64(t[2]) / 7.0
	x[8+t[3]] = 1.0
	x[14+t[4]] = 1.0
	x[18+t[5]] = 1.0
	x[23+t[6]] = 1.0
	x[27+t[7]] = 1.0
	x[31+t[8]] = 1.0
	return x
}

func arbiterOracle(t [9]uint16) (directive int, tierCapIdx int) {
	stage := int(t[0])    // 0=cost, 1=start, 2=taper
	prop := int(t[1])     // 0..3
	budget := int(t[3])   // 0=unlimited, 1=abundant, 2=normal, 3=tight, 4=critical, 5=exhausted
	quota := int(t[4])    // 0=healthy, 1=soft, 2=tight, 3=critical/429
	kvEcon := int(t[5])   // 0=n/a, 1=net_loss, 2=marginal, 3=clear_win, 4=huge_win
	distress := int(t[6]) // 0=clean, 1=minor_err, 2=rework_or_streak, 3=severe
	stakes := int(t[7])   // 0=trivial/ro, 1=standard, 2=complex, 3=critical
	fariHint := int(t[8]) // 0=neutral, 1=step_or_single_jump, 2=keep_or_deny, 3=escalate

	tight := budget >= 3 || quota >= 2
	crit := budget >= 4 || quota >= 3

	// Compute dynamic cost-tier cap (index 0..3 -> rank 1..4).
	capRank := 4
	if stakes < 3 && distress < 2 {
		switch {
		case budget == 5:
			if stakes == 0 {
				capRank = 1
			} else {
				capRank = 2
			}
		case crit:
			if stakes <= 1 {
				capRank = 2
			} else {
				capRank = 3
			}
		case tight:
			if stakes == 0 {
				capRank = 2
			} else {
				capRank = 3
			}
		}
	}
	tierCapIdx = capRank - 1

	// 1. Quality / distress rescue always takes precedence over cost conservation.
	if stage == 2 && (distress >= 2 || fariHint == 3) {
		if prop == 3 {
			return 0, tierCapIdx
		}
		return 3, tierCapIdx
	}
	if stage == 1 && distress >= 2 && prop < 2 {
		return 3, tierCapIdx
	}
	if stage == 0 && stakes == 3 && prop < 2 {
		return 3, tierCapIdx
	}

	// 2. KV-cache preservation on downward mid-task taper when cache economics lose or Fari rule says keep.
	if stage == 2 && (prop == 1 || prop == 2) && (kvEcon == 1 || fariHint == 2) {
		emergencyCrossTier := budget == 5 && stakes <= 1 && prop == 2 && kvEcon != 1
		if !emergencyCrossTier {
			return 2, tierCapIdx
		}
	}

	// 3. Budget/quota conservation on non-critical, non-distressed work.
	if stakes < 3 && distress == 0 {
		switch stage {
		case 0: // cost_tier
			if (crit && prop >= 2) || (tight && prop >= 3) || (budget == 5 && prop >= 1 && stakes == 0) {
				return 1, tierCapIdx
			}
		case 1: // task_start
			if (crit && prop >= 2) || (tight && prop >= 3) {
				return 1, tierCapIdx
			}
		case 2: // mid-task taper
			if prop == 0 && tight && kvEcon >= 3 && fariHint != 2 {
				return 1, tierCapIdx
			}
		}
	}

	return 0, tierCapIdx
}

func trainArbiter() ([]byte, error) {
	r := newRNG(10904)
	const nTotal = 18000
	samples := make([]arbiterSample, 0, nTotal)
	for len(samples) < nTotal {
		stage := uint16(r.intn(3))
		kv := uint16(0)
		fari := uint16(0)
		if stage == 2 {
			kv = uint16(r.intn(5))
			fari = uint16(r.intn(4))
		}
		tok := [9]uint16{
			stage,
			uint16(r.intn(4)),
			uint16(r.intn(8)),
			uint16(r.intn(6)),
			uint16(r.intn(4)),
			kv,
			uint16(r.intn(4)),
			uint16(r.intn(4)),
			fari,
		}
		dir, capIdx := arbiterOracle(tok)
		samples = append(samples, arbiterSample{tok: tok, x: encodeArbiter(tok), directive: dir, tierCap: capIdx})
	}

	perm := r.shuffle(len(samples))
	nHold := len(samples) * 15 / 100
	holdIdx := perm[:nHold]
	trainIdx := perm[nHold:]

	var counts [4]int
	for _, i := range trainIdx {
		counts[samples[i].directive]++
	}
	var clsW [4]float64
	for c := range counts {
		clsW[c] = math.Sqrt(float64(len(trainIdx)) / float64(4*max(1, counts[c])))
	}

	l1 := newLinear(35, 48, r)
	l2 := newLinear(48, 32, r)
	hDir := newLinear(32, 4, r)
	hCap := newLinear(32, 4, r)
	layers := []*linear{l1, l2, hDir, hCap}

	const epochs = 75
	const batchSize = 128
	step := 0
	h1 := make([]float64, 48)
	h2 := make([]float64, 32)
	oDir := make([]float64, 4)
	oCap := make([]float64, 4)
	dDir := make([]float64, 4)
	dCap := make([]float64, 4)
	dh2 := make([]float64, 32)
	dh1 := make([]float64, 48)

	for ep := 0; ep < epochs; ep++ {
		lr := 0.008 * (0.1 + 0.9*0.5*(1+math.Cos(math.Pi*float64(ep)/float64(epochs))))
		order := r.shuffle(len(trainIdx))
		for start := 0; start < len(order); start += batchSize {
			end := min(len(order), start+batchSize)
			for _, l := range layers {
				l.zeroGrad()
			}
			for _, oi := range order[start:end] {
				s := &samples[trainIdx[oi]]
				l1.forward(s.x[:], h1, true)
				l2.forward(h1, h2, true)
				hDir.forward(h2, oDir, false)
				hCap.forward(h2, oCap, false)

				pDir := softmax(oDir)
				wDir := clsW[s.directive]
				for c := 0; c < 4; c++ {
					t := 0.0
					if c == s.directive {
						t = 1.0
					}
					dDir[c] = (pDir[c] - t) * wDir
				}
				pCap := softmax(oCap)
				for c := 0; c < 4; c++ {
					t := 0.0
					if c == s.tierCap {
						t = 1.0
					}
					dCap[c] = (pCap[c] - t) * 0.8
				}

				clear(dh2)
				hDir.backward(h2, oDir, dDir, dh2, false)
				hCap.backward(h2, oCap, dCap, dh2, false)
				clear(dh1)
				l2.backward(h1, h2, dh2, dh1, true)
				l1.backward(s.x[:], h1, dh1, nil, true)
			}
			step++
			invB := 1.0 / float64(end-start)
			for _, l := range layers {
				l.stepAdamW(lr, 1e-4, invB, step)
			}
		}
	}

	dirOK, capOK := 0, 0
	for _, idx := range holdIdx {
		s := &samples[idx]
		l1.forward(s.x[:], h1, true)
		l2.forward(h1, h2, true)
		hDir.forward(h2, oDir, false)
		hCap.forward(h2, oCap, false)
		if argmax(oDir) == s.directive {
			dirOK++
		}
		if argmax(oCap) == s.tierCap {
			capOK++
		}
	}
	fmt.Printf("arbiter holdout (%d): directive=%.2f%% tier_cap=%.2f%%\n",
		len(holdIdx),
		100*float64(dirOK)/float64(len(holdIdx)),
		100*float64(capOK)/float64(len(holdIdx)),
	)
	if float64(dirOK)/float64(len(holdIdx)) < 0.99 || float64(capOK)/float64(len(holdIdx)) < 0.995 {
		return nil, fmt.Errorf("arbiter holdout accuracy below threshold")
	}

	var buf bytes.Buffer
	for _, l := range layers {
		l.writeF32(&buf)
	}
	return buf.Bytes(), nil
}

func main() {
	verify := flag.Bool("verify", false, "refit and compare against embedded .f32 checkpoints without writing")
	flag.Parse()

	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		log.Fatal("unable to locate trainer directory")
	}
	cogDir := filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", ".."))

	jobs := []struct {
		name  string
		train func() ([]byte, error)
	}{
		{"taper_v2.f32", trainTaperV2},
		{"start_v2.f32", trainStartV2},
		{"cost_v2.f32", trainCostV2},
		{"arbiter.f32", trainArbiter},
	}

	for _, job := range jobs {
		data, err := job.train()
		if err != nil {
			log.Fatalf("%s: %v", job.name, err)
		}
		dest := filepath.Join(cogDir, job.name)
		if *verify {
			got, err := os.ReadFile(dest)
			if err != nil {
				log.Fatalf("read %s: %v", dest, err)
			}
			if !bytes.Equal(got, data) {
				log.Fatalf("%s differs from refit (%d vs %d bytes)", job.name, len(got), len(data))
			}
			fmt.Printf("verified %s (%d bytes)\n", job.name, len(data))
		} else {
			if err := os.WriteFile(dest, data, 0o644); err != nil {
				log.Fatalf("write %s: %v", dest, err)
			}
			fmt.Printf("wrote %s (%d bytes)\n", job.name, len(data))
		}
	}
}
