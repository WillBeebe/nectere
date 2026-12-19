// Package cogitamus runs the frozen seed-109 two-axis lesson listener.
// See experiments/latent-coordination/cogito/lessons/model.py.
package cogitamus

import (
	_ "embed"
	"encoding/binary"
	"errors"
	"math"
	"sync"
)

//go:embed listener.f32
var checkpoint []byte

type network struct {
	Encode1 [32][9]float32
	Bias1   [32]float32
	Encode2 [24][32]float32
	Bias2   [24]float32
	Decide1 [48][24]float32
	Bias3   [48]float32
	Decide2 [3][48]float32
	Bias4   [3]float32
}

// Load each frozen, float32-only checkpoint once. A malformed model must
// leave the host's current routing intact, including during graph visits.
func taperWeights[T any](raw []byte) *T {
	var model T
	if len(raw) != binary.Size(model) || len(raw)%4 != 0 {
		return nil
	}
	nonzero := false
	for i := 0; i < len(raw); i += 4 {
		v := math.Float32frombits(binary.LittleEndian.Uint32(raw[i:]))
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return nil
		}
		nonzero = nonzero || v != 0
	}
	if _, err := binary.Decode(raw, binary.LittleEndian, &model); err != nil || !nonzero {
		return nil
	}
	return &model
}

var listener = sync.OnceValue(func() *network { return taperWeights[network](checkpoint) })

func dot(w, x []float32, bias float32) float32 {
	for i, v := range w {
		bias += v * x[i]
	}
	return bias
}

// The archived explorer heads were fit to this encoder with fused
// multiply-adds. Make each step explicit so refits and live reads see
// the same features even when the compiler does not fuse float32 ops.
func encoderDot(w, x []float32, bias float32) float32 {
	for i, v := range w {
		bias = float32(math.FMA(float64(v), float64(x[i]), float64(bias)))
	}
	return bias
}

// A pair of (x, y, label) triples in the Cogitamus Fari teach vocabulary.
type lessonPair [2][3]uint16

var (
	firstAxis = lessonPair{{3, 0, 0}, {4, 0, 1}}
	caution   = lessonPair{{0, 3, 0}, {0, 4, 1}}
	pressure  = lessonPair{{0, 3, 0}, {0, 4, 2}}
)

// Listener.forward shares the encoder across axes. It reads two coordinate
// differences, two one-hot labels and the presence of the teacher's lessons.
func (n *network) encode(coord int, examples lessonPair, sum *[24]float32) {
	var x [9]float32
	for i, lesson := range examples {
		x[i] = float32(coord-int(lesson[0]+lesson[1])) / 3
		x[2+3*i+int(lesson[2])] = 1
	}
	x[8] = 1
	var hidden [32]float32
	for i, w := range n.Encode1 {
		hidden[i] = max(0, encoderDot(w[:], x[:], n.Bias1[i]))
	}
	for i, w := range n.Encode2 {
		sum[i] += max(0, encoderDot(w[:], hidden[:], n.Bias2[i]))
	}
}

func (n *network) logits(x, y int, first, second lessonPair) [3]float32 {
	var sum [24]float32
	n.encode(x, first, &sum)
	n.encode(y, second, &sum)
	var hidden [48]float32
	for i, w := range n.Decide1 {
		hidden[i] = max(0, dot(w[:], sum[:], n.Bias3[i]))
	}
	var out [3]float32
	for i, w := range n.Decide2 {
		out[i] = dot(w[:], hidden[:], n.Bias4[i])
	}
	return out
}

func predict(x, y int, secondAxis lessonPair) (int, float64, error) {
	n := listener()
	if n == nil {
		return 0, 0, errors.New("cogitamus: invalid embedded listener")
	}
	scores := n.logits(x, y, firstAxis, secondAxis)
	return classify(scores[:])
}

func classify(scores []float32) (int, float64, error) {
	best := 0
	for i, score := range scores {
		if math.IsNaN(float64(score)) || math.IsInf(float64(score), 0) {
			return 0, 0, errors.New("cogitamus: non-finite model score")
		}
		if score > scores[best] {
			best = i
		}
	}
	var denom float64
	for _, score := range scores {
		denom += math.Exp(float64(score - scores[best]))
	}
	return best, 1 / denom, nil
}

// Taper decodes labels 0=keep, 1=down, 2=up. Conflicting lessons favor keep.
func Taper(progress, errorPressure int) (int, float64, string, error) {
	return policyReply(taperOp, progress, errorPressure)
}

// HoldPromotion decodes two cumulative caution signals. Bins range from 1 to 7.
func HoldPromotion(qualityRisk, latencyRisk int) (bool, string, error) {
	label, _, receipt, err := policyReply(promoteOp, qualityRisk, latencyRisk)
	return label == 2, receipt, err
}
