package lookahead

import (
	"math"
	"math/rand/v2"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead/internal/policy"
)

// Outcome is a completed rollout. Distance includes the next paid read.
// Zero means the route never yielded proof. No target enters Observed.
type Outcome struct {
	Prefix   Observed
	Distance int
}

// Rollouts explores each root to termination on training snapshots only.
// Labels come from the same validated transitions used in deployment.
func (p Problem) Rollouts() []Outcome {
	destinations := p.targets()
	var out []Outcome
	for _, root := range p.Roots {
		begin := len(out)
		r := path{root: root, head: root}
		for len(r.facts) < MaxHops {
			out = append(out, Outcome{Prefix: r.stats})
			step := p.read(&r, destinations)
			if step == policy.DecisionExtend {
				continue
			}
			if step == policy.DecisionAnswer {
				for i := begin; i < len(out); i++ {
					out[i].Distance = len(out) - i
				}
			}
			break
		}
	}
	return out
}

const inputs = 10
const hidden = 12

type features [inputs]float64

// Network learns discounted probability of reaching a complete answer
// within the remaining read horizon. Search uses only the ordering.
type Network struct {
	W    [hidden]features `json:"w"`
	B    [hidden]float64  `json:"b"`
	Head [hidden]float64  `json:"head"`
	Bias float64          `json:"bias"`
}

func encode(o Observed, remaining int) features {
	d := float64(max(1, o.Depth))
	return features{
		float64(min(remaining, 8)) / 8, float64(min(o.Depth, 5)) / 5, min(1, float64(o.Depth)),
		o.Recency / d, o.Revised / d, o.Peer / d, o.On / d, o.With / d, o.Inside / d, o.LastRecency,
	}
}
func (n *Network) forward(x features) (float64, [hidden]float64) {
	y := n.Bias
	var z [hidden]float64
	for i := range n.W {
		a := n.B[i]
		for j, w := range n.W[i] {
			a += w * x[j]
		}
		z[i] = math.Tanh(a)
		y += z[i] * n.Head[i]
	}
	return 1 / (1 + math.Exp(-y)), z
}

func (n *Network) Rank(o Observed, remaining int) float64 {
	p, _ := n.forward(encode(o, remaining))
	return p
}

// Fit trains the same network either to recognize immediate success only
// (oneStep) or to predict eventual success within a sampled horizon.
func Fit(data []Outcome, seed uint64, oneStep bool) Network {
	rng := rand.New(rand.NewPCG(seed, 19))
	n := Network{Bias: -1.5}
	for i := range n.W {
		n.Head[i] = 0.2 * rng.NormFloat64()
		for j := range n.W[i] {
			n.W[i][j] = 0.3 * rng.NormFloat64()
		}
	}
	for _, rate := range []float64{0.025, 0.012, 0.005, 0.002} {
		for _, idx := range rng.Perm(len(data)) {
			sample := data[idx]
			budget := 1 + rng.IntN(8)
			x := encode(sample.Prefix, budget)
			target := 0.0
			if d := sample.Distance; d > 0 && d <= budget && (!oneStep || d == 1) {
				target = math.Pow(0.82, float64(d-1))
			}
			p, z := n.forward(x)
			step := rate * (target - p)
			n.Bias += step
			for i, a := range z {
				g := step * n.Head[i] * (1 - a*a)
				n.Head[i] += step * a
				n.B[i] += g
				for j, val := range x {
					n.W[i][j] += g * val
				}
			}
		}
	}
	return n
}
