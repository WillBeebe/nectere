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

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/cmd/internal/trainerf5"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/routingf5"
)

type rng struct{ state uint64 }

func newRNG(seed uint64) *rng { return &rng{state: seed} }

func mustF5[T any](v T, err error) T {
	if err != nil {
		log.Fatalf("trainerf5: %v", err)
	}
	return v
}

func (r *rng) nextU64() uint64 {
	o := mustF5(trainerf5.TrySplitmix64Next(r.state))
	r.state = o.State
	return o.Val
}

func (r *rng) float64() float64 {
	o := mustF5(trainerf5.TrySplitmix64Next(r.state))
	r.state = o.State
	return o.F64
}

func (r *rng) normal() float64 {
	u1 := r.float64()
	if u1 < 1e-12 {
		u1 = 1e-12
	}
	u2 := r.float64()
	return math.Sqrt(-2*math.Log(u1)) * math.Cos(2*math.Pi*u2)
}

func (r *rng) intn(n int) int { return int(r.nextU64() % uint64(n)) }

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

func (r *rng) sampleTokens(kind int64, i, nTotal int) []uint16 {
	o := mustF5(trainerf5.TryGenSampleTokens(kind, r.state, int64(i), int64(nTotal)))
	r.state = o.State
	return o.Tokens
}

type linear struct {
	in, out          int
	w, b, gw, gb     []float64
	mw, vw, mb, vb   []float64
}

func newLinear(in, out int, r *rng) *linear {
	scale := math.Sqrt(2.0 / float64(in))
	w := make([]float64, out*in)
	for i := range w {
		w[i] = r.normal() * scale
	}
	return &linear{
		in: in, out: out, w: w, b: make([]float64, out),
		gw: make([]float64, out*in), gb: make([]float64, out),
		mw: make([]float64, out*in), vw: make([]float64, out*in),
		mb: make([]float64, out), vb: make([]float64, out),
	}
}

func (l *linear) zeroGrad() { clear(l.gw); clear(l.gb) }

func (l *linear) forward(x, out []float64, relu bool) {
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
		rowW, rowG := l.w[o*l.in:(o+1)*l.in], l.gw[o*l.in:(o+1)*l.in]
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
	bc1, bc2 := 1.0-math.Pow(b1, float64(step)), 1.0-math.Pow(b2, float64(step))
	for i := range l.w {
		g := l.gw[i] * invBatch
		l.mw[i] = b1*l.mw[i] + (1-b1)*g
		l.vw[i] = b2*l.vw[i] + (1-b2)*g*g
		l.w[i] -= lr * ((l.mw[i]/bc1)/(math.Sqrt(l.vw[i]/bc2)+eps) + wd*l.w[i])
	}
	for i := range l.b {
		g := l.gb[i] * invBatch
		l.mb[i] = b1*l.mb[i] + (1-b1)*g
		l.vb[i] = b2*l.vb[i] + (1-b2)*g*g
		l.b[i] -= lr * ((l.mb[i] / bc1) / (math.Sqrt(l.vb[i]/bc2) + eps))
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
		return 1 / (1 + math.Exp(-x))
	}
	z := math.Exp(x)
	return z / (1 + z)
}

func argmax(v []float64) int { return int(mustF5(trainerf5.TryArgmaxF64(v))) }

type headSpec struct {
	name      string
	dim       int
	isSigmoid bool
	softDist  bool
	weighted  bool
	lossScale float64
	minAcc    float64
}

type trainSample struct {
	x         []float64
	classes   []int
	targets   []float64
	softDist  []float64
	ambiguous bool
}

func fitCostTaperMLP(
	modelName string,
	inDim, h1Dim, h2Dim int,
	specs []headSpec,
	samples []trainSample,
	r *rng,
	checkCostCal bool,
) ([]byte, error) {
	perm := r.shuffle(len(samples))
	nHold := len(samples) * 15 / 100
	holdIdx, trainIdx := perm[:nHold], perm[nHold:]

	classWeights := make([][]float64, len(specs))
	for h, sp := range specs {
		if !sp.isSigmoid && sp.weighted {
			counts := make([]int, sp.dim)
			for _, idx := range trainIdx {
				counts[samples[idx].classes[h]]++
			}
			cw := make([]float64, sp.dim)
			for c := range counts {
				cw[c] = math.Sqrt(float64(len(trainIdx)) / float64(sp.dim*max(1, counts[c])))
			}
			classWeights[h] = cw
		}
	}

	l1, l2 := newLinear(inDim, h1Dim, r), newLinear(h1Dim, h2Dim, r)
	heads := make([]*linear, len(specs))
	layers := append(make([]*linear, 0, 2+len(specs)), l1, l2)
	outs, dOuts := make([][]float64, len(specs)), make([][]float64, len(specs))
	for h, sp := range specs {
		heads[h] = newLinear(h2Dim, sp.dim, r)
		layers = append(layers, heads[h])
		outs[h], dOuts[h] = make([]float64, sp.dim), make([]float64, sp.dim)
	}

	const epochs, batchSize = 75, 128
	step := 0
	h1, h2 := make([]float64, h1Dim), make([]float64, h2Dim)
	dh2, dh1 := make([]float64, h2Dim), make([]float64, h1Dim)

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
				l1.forward(s.x, h1, true)
				l2.forward(h1, h2, true)
				clear(dh2)
				for h, sp := range specs {
					heads[h].forward(h2, outs[h], false)
					if sp.isSigmoid {
						dOuts[h][0] = (sigmoid(outs[h][0]) - s.targets[h]) * sp.lossScale
					} else if sp.softDist {
						p := softmax(outs[h])
						for c := 0; c < sp.dim; c++ {
							dOuts[h][c] = p[c] - s.softDist[c]
						}
					} else {
						p := softmax(outs[h])
						w := sp.lossScale
						if classWeights[h] != nil {
							w *= classWeights[h][s.classes[h]]
						}
						for c := 0; c < sp.dim; c++ {
							t := 0.0
							if c == s.classes[h] {
								t = 1.0
							}
							dOuts[h][c] = (p[c] - t) * w
						}
					}
					heads[h].backward(h2, outs[h], dOuts[h], dh2, false)
				}
				clear(dh1)
				l2.backward(h1, h2, dh2, dh1, true)
				l1.backward(s.x, h1, dh1, nil, true)
			}
			step++
			invB := 1.0 / float64(end-start)
			for _, l := range layers {
				l.stepAdamW(lr, 1e-4, invB, step)
			}
		}
	}

	if checkCostCal {
		clearN, clearOK, ambN, ambOK := 0, 0, 0, 0
		for _, idx := range holdIdx {
			s := &samples[idx]
			l1.forward(s.x, h1, true)
			l2.forward(h1, h2, true)
			heads[0].forward(h2, outs[0], false)
			p := softmax(outs[0])
			best := argmax(p)
			if s.ambiguous {
				ambN++
				if p[best] < 0.60 {
					ambOK++
				}
			} else {
				clearN++
				if best == s.classes[0] && p[best] >= 0.60 {
					clearOK++
				}
			}
		}
		fmt.Printf("cost_v2 holdout (%d): clear=%.2f%% (%d/%d) abstain_cal=%.2f%% (%d/%d)\n",
			len(holdIdx), 100*float64(clearOK)/float64(max(1, clearN)), clearOK, clearN,
			100*float64(ambOK)/float64(max(1, ambN)), ambOK, ambN)
		if float64(clearOK)/float64(max(1, clearN)) < 0.985 || float64(ambOK)/float64(max(1, ambN)) < 0.98 {
			return nil, fmt.Errorf("cost_v2 holdout accuracy/calibration below threshold")
		}
	} else {
		okCounts := make([]int, len(specs))
		for _, idx := range holdIdx {
			s := &samples[idx]
			l1.forward(s.x, h1, true)
			l2.forward(h1, h2, true)
			for h, sp := range specs {
				heads[h].forward(h2, outs[h], false)
				if sp.isSigmoid {
					if (sigmoid(outs[h][0]) >= 0.5) == (s.targets[h] >= 0.5) {
						okCounts[h]++
					}
				} else if argmax(outs[h]) == s.classes[h] {
					okCounts[h]++
				}
			}
		}
		fmt.Printf("%s holdout (%d):", modelName, len(holdIdx))
		for h, sp := range specs {
			acc := float64(okCounts[h]) / float64(len(holdIdx))
			fmt.Printf(" %s=%.2f%%", sp.name, 100*acc)
			if sp.minAcc > 0 && acc < sp.minAcc {
				fmt.Println()
				return nil, fmt.Errorf("%s holdout %s accuracy below threshold", modelName, sp.name)
			}
		}
		fmt.Println()
	}

	var buf bytes.Buffer
	for _, l := range layers {
		l.writeF32(&buf)
	}
	return buf.Bytes(), nil
}

func trainTaperV2() ([]byte, error) {
	r, nTotal := newRNG(10901), 26000
	samples := make([]trainSample, 0, nTotal)
	for i := 0; i < nTotal; i++ {
		tok := r.sampleTokens(0, i, nTotal)
		o := mustF5(trainerf5.TryTaperOracle(tok))
		samples = append(samples, trainSample{
			x: routingf5.EncodeTaperV2Tokens(tok), classes: []int{int(o.Action), 0, int(o.RemDiff)},
			targets: []float64{0, o.StillHard, 0},
		})
	}
	return fitCostTaperMLP("taper_v2", 34, 48, 32, []headSpec{
		{name: "action", dim: 4, weighted: true, lossScale: 1.0, minAcc: 0.985},
		{name: "still_hard", dim: 1, isSigmoid: true, lossScale: 0.6, minAcc: 0.985},
		{name: "rem_diff", dim: 5, lossScale: 0.5},
	}, samples, r, false)
}

func trainStartV2() ([]byte, error) {
	r, nTotal := newRNG(10902), 14000
	samples := make([]trainSample, 0, nTotal)
	for i := 0; i < nTotal; i++ {
		tok := r.sampleTokens(1, i, nTotal)
		o := mustF5(trainerf5.TryStartOracle(tok))
		samples = append(samples, trainSample{
			x: routingf5.EncodeStartV2Tokens(tok), classes: []int{int(o.Prof), 0, int(o.InitDiff)},
			targets: []float64{0, o.ExpectTaper, 0},
		})
	}
	return fitCostTaperMLP("start_v2", 26, 32, 24, []headSpec{
		{name: "profile", dim: 4, weighted: true, lossScale: 1.0, minAcc: 0.985},
		{name: "expect_taper", dim: 1, isSigmoid: true, lossScale: 0.7, minAcc: 0.99},
		{name: "init_diff", dim: 5, lossScale: 0.5},
	}, samples, r, false)
}

func trainCostV2() ([]byte, error) {
	r, nTotal := newRNG(10903), 14000
	samples := make([]trainSample, 0, nTotal)
	for i := 0; i < nTotal; i++ {
		tok := r.sampleTokens(2, i, nTotal)
		o := mustF5(trainerf5.TryCostOracle(tok))
		samples = append(samples, trainSample{
			x: routingf5.EncodeCostV2Tokens(tok), classes: []int{int(o.Cls), 0, int(o.Complexity)},
			targets: []float64{0, o.NeedsEsc, 0}, softDist: []float64{o.D0, o.D1, o.D2, o.D3},
			ambiguous: o.Ambiguous,
		})
	}
	return fitCostTaperMLP("cost_v2", 25, 32, 24, []headSpec{
		{name: "tier", dim: 4, softDist: true, lossScale: 1.0},
		{name: "esc", dim: 1, isSigmoid: true, lossScale: 0.6},
		{name: "comp", dim: 5, lossScale: 0.5},
	}, samples, r, true)
}

func trainArbiter() ([]byte, error) {
	r, nTotal := newRNG(10904), 18000
	samples := make([]trainSample, 0, nTotal)
	for i := 0; i < nTotal; i++ {
		tok := r.sampleTokens(3, i, nTotal)
		o := mustF5(trainerf5.TryArbiterOracle(tok))
		samples = append(samples, trainSample{
			x: routingf5.EncodeArbiterTokens(tok), classes: []int{int(o.Directive), int(o.TierCapIdx)},
		})
	}
	return fitCostTaperMLP("arbiter", 35, 48, 32, []headSpec{
		{name: "directive", dim: 4, weighted: true, lossScale: 1.0, minAcc: 0.99},
		{name: "tier_cap", dim: 4, lossScale: 0.8, minAcc: 0.995},
	}, samples, r, false)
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
