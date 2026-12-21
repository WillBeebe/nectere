package main

import (
	"math"
	"math/rand/v2"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
)

// Exploratory readout. Two one-hot triples, eight tanh units, three logits.
// Biases included, there are 8*7 + 3*9 = 83 fitted coefficients.
type network struct {
	hidden [8][7]float64
	output [3][9]float64
}

func (n *network) forward(a, b int) (h [8]float64, p [3]float64) {
	for j, w := range n.hidden {
		h[j] = math.Tanh(w[a] + w[3+b] + w[6])
	}
	for k, w := range n.output {
		p[k] = w[8]
		for j, v := range h {
			p[k] += w[j] * v
		}
	}
	peak := max(p[0], p[1], p[2])
	sum := 0.
	for i := range p {
		p[i] = math.Exp(p[i] - peak)
		sum += p[i]
	}
	for i := range p {
		p[i] /= sum
	}
	return
}

// Fit only from the nine pinned histograms. The gradient is the same as
// repeating each context once for each original example of its class.
func fitNeural(m *experience.Model) func(a, b int) [3]float64 {
	var n network
	size := m.Forecast(0, 0).Samples
	if size > 0 {
		rng := rand.New(rand.NewPCG(109, 263))
		for j := range n.hidden {
			for i := range 6 {
				n.hidden[j][i] = .5 * (rng.Float64() - .5)
			}
		}
		for range 200 {
			var grad network
			for a := range 3 {
				for b := range 3 {
					f := m.Forecast(a, b)
					if f.Evidence == 0 {
						continue
					}
					h, p := n.forward(a, b)
					for k, prob := range p {
						dz := (float64(f.Evidence)*prob - float64(f.Counts[k])) / float64(size)
						grad.output[k][8] += dz
						for j, v := range h {
							grad.output[k][j] += dz * v
							dh := dz * n.output[k][j] * (1 - v*v)
							grad.hidden[j][a] += dh
							grad.hidden[j][3+b] += dh
							grad.hidden[j][6] += dh
						}
					}
				}
			}
			update := func(w, g []float64) {
				for i := range w {
					w[i] -= .25 * (g[i] + .01*w[i])
				}
			}
			for j := range n.hidden {
				update(n.hidden[j][:], grad.hidden[j][:])
			}
			for k := range n.output {
				update(n.output[k][:], grad.output[k][:])
			}
		}
	}
	return func(a, b int) [3]float64 { _, p := n.forward(a, b); return p }
}
