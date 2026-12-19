// Package cogitamus runs the frozen seed-109 two-axis lesson listener.
// See experiments/latent-coordination/cogito/lessons/model.py.
package cogitamus

import (
	"bytes"
	_ "embed"
	"encoding/binary"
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

var listener = sync.OnceValue(func() *network {
	var n network
	if len(checkpoint) != binary.Size(n) {
		panic("invalid embedded Cogitamus listener size")
	}
	if err := binary.Read(bytes.NewReader(checkpoint), binary.LittleEndian, &n); err != nil {
		panic(err)
	}
	return &n
})

func dot(w, x []float32, bias float32) float32 {
	for i, v := range w {
		bias += v * x[i]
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
		hidden[i] = max(0, dot(w[:], x[:], n.Bias1[i]))
	}
	for i, w := range n.Encode2 {
		sum[i] += max(0, dot(w[:], hidden[:], n.Bias2[i]))
	}
}

func logits(x, y int, secondAxis lessonPair) [3]float32 {
	n := listener()
	var sum [24]float32
	n.encode(x, firstAxis, &sum)
	n.encode(y, secondAxis, &sum)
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

func predict(x, y int, secondAxis lessonPair) (int, float64) {
	scores := logits(x, y, secondAxis)
	best := 0
	for i, score := range scores {
		if score > scores[best] {
			best = i
		}
	}
	var denom float64
	for _, score := range scores {
		denom += math.Exp(float64(score - scores[best]))
	}
	return best, 1 / denom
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
