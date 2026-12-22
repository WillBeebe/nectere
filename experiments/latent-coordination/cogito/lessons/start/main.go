// Command start trains a new task-start model on authored dispatch lessons.
// It never writes the embedded checkpoint and never launches a worker.
package main

import (
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"slices"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/lessons/start/labels"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
)

const (
	inputs  = 11
	hidden  = 16
	classes = 4
	// start.f32 stores a row-major matrix followed by its bias for each layer.
	bias1  = inputs * hidden
	layer2 = bias1 + hidden
	bias2  = layer2 + classes*hidden
	params = bias2 + classes
	epochs = 500
)

type row struct {
	in cogitamus.StartInput
	x  [inputs]float64
	y  int
}

func examples() (train, holdout []row, err error) {
	// Decode the same finite dispatch grid as the original authored study.
	data := make([]row, 12500)
	for i := range data {
		retry, ro := i%2, i/2%2
		down, up, owned := i/4%5, i/20%5, i/100%5
		prior, rank := i/500%5-2, i/2500
		in := cogitamus.StartInput{
			CostRank: rank, Prior: prior, Owned: owned, Upstream: up,
			Downstream: down, ReadOnly: ro == 1, Rework: retry == 1,
		}
		load := 2*owned + up + down + 3*prior + 2*(1-ro) + 4*retry
		var pressure uint64
		for _, threshold := range [...]int{4, 8, 16} {
			if load >= threshold {
				pressure++
			}
		}
		y, err := labels.Label(uint64(rank), uint64(prior+2), in.Rework, pressure)
		if err != nil {
			return nil, nil, err
		}
		var x [inputs]float64
		x[rank] = 1
		x[5], x[6], x[7], x[8] = float64(prior)/2, float64(owned)/4, float64(up)/4, float64(down)/4
		x[9], x[10] = float64(ro), float64(retry)
		data[i] = row{in, x, int(y)}
	}
	// A new reproducible split, independent from initialization and different
	// from the historical torch.randperm permutation.
	rand.New(rand.NewPCG(109, 1)).Shuffle(len(data), func(i, j int) { data[i], data[j] = data[j], data[i] })
	return data[2500:], data[:2500:2500], nil
}

type network[T float32 | float64] [params]T

func (w *network[T]) forward(x *[inputs]float64) (h [hidden]T, z [classes]T) {
	for i := range h {
		s := w[bias1+i]
		for j, v := range x {
			s += w[i*inputs+j] * T(v)
		}
		h[i] = max(0, s)
	}
	for i := range z {
		z[i] = w[bias2+i]
		for j, v := range h {
			z[i] += w[layer2+i*hidden+j] * v
		}
	}
	return h, z
}

func initialize() (w network[float64]) {
	rng := rand.New(rand.NewPCG(109, 2))
	for i := range w {
		fan := inputs
		if i >= layer2 {
			fan = hidden
		}
		w[i] = (2*rng.Float64() - 1) / math.Sqrt(float64(fan))
	}
	return w
}

// Add one weighted softmax cross-entropy gradient to the batch.
func accumulate(w, g *network[float64], r *row, weight float64) {
	h, z := w.forward(&r.x)
	top := slices.Max(z[:])
	var scale float64
	for i, v := range z {
		z[i] = math.Exp(v - top)
		scale += z[i]
	}
	var dh [hidden]float64
	for k, e := range z {
		d := e / scale
		if k == r.y {
			d--
		}
		d *= weight
		g[bias2+k] += d
		for j, a := range h {
			idx := layer2 + k*hidden + j
			g[idx] += d * a
			dh[j] += d * w[idx]
		}
	}
	for i, d := range dh {
		if h[i] <= 0 {
			continue
		}
		g[bias1+i] += d
		for j, v := range r.x {
			g[i*inputs+j] += d * v
		}
	}
}

func fit(train []row, steps int) (network[float32], error) {
	var counts, weights [classes]float64
	for i := range train {
		counts[train[i].y]++
	}
	// Sum of example weights is sum_c n_c / sqrt(n_c).
	var sum float64
	for _, n := range counts {
		if n == 0 {
			return network[float32]{}, errors.New("missing training class")
		}
		sum += math.Sqrt(n)
	}
	for i, n := range counts {
		weights[i] = 1 / (sum * math.Sqrt(n))
	}
	w := initialize()
	const lr, decay, b1, b2, eps = 0.04, 0.01, 0.9, 0.999, 1e-8
	var m, v network[float64]
	for step := 1; step <= steps; step++ {
		var grad network[float64]
		for i := range train {
			accumulate(&w, &grad, &train[i], weights[train[i].y])
		}
		// Full-batch AdamW with bias correction and decoupled decay.
		cm, cv := 1-math.Pow(b1, float64(step)), 1-math.Pow(b2, float64(step))
		for j, g := range grad {
			m[j] = b1*m[j] + (1-b1)*g
			v[j] = b2*v[j] + (1-b2)*g*g
			w[j] = (1-lr*decay)*w[j] - lr*(m[j]/cm)/(math.Sqrt(v[j]/cv)+eps)
		}
	}
	var result network[float32]
	for i, v := range w {
		if math.IsNaN(v) || math.Abs(v) > math.MaxFloat32 {
			return result, errors.New("nonfinite model")
		}
		result[i] = float32(v)
	}
	return result, nil
}

// Fari replies carry the selected profile and a 16-bit confidence value.
// Equal profiles alone do not guarantee identical routing at every threshold.
func confidence(z [classes]float32, best int) float64 {
	var sum float64
	for _, v := range z {
		sum += math.Exp(float64(v - z[best]))
	}
	return math.Round(65535*(1/sum)) / 65535
}

func evaluate(w network[float32], train, holdout []row) error {
	same, frozen, n := 0, 0, 0
	var maxDiff float64
	var changed int
	// Snapshot of the two distinct default minimums in model_taper_policy.go.
	// Compare eligibility alone, before any host or catalogue restrictions.
	thresholds := [...]float64{0.68, 0.75}
	var gained, lost [len(thresholds)]int
	for split, rows := range [][]row{train, holdout} {
		hits := 0
		for i := range rows {
			r := &rows[i]
			_, z := w.forward(&r.x)
			y := slices.Index(z[:], slices.Max(z[:]))
			live, conf, receipt, err := cogitamus.Start(r.in)
			if err != nil {
				return err
			}
			if receipt == "" {
				return errors.New("missing signed start receipt")
			}
			candidate := confidence(z, y)
			if diff := math.Abs(conf - candidate); diff > 0 {
				changed++
				maxDiff = max(maxDiff, diff)
			}
			for j, threshold := range thresholds {
				switch {
				case candidate >= threshold && conf < threshold:
					gained[j]++
				case candidate < threshold && conf >= threshold:
					lost[j]++
				}
			}
			if y == r.y {
				hits++
			}
			if live == r.y {
				frozen++
			}
			if live == y {
				same++
			}
			n++
		}
		fmt.Printf("%s policy agreement %d/%d\n", []string{"train", "holdout"}[split], hits, len(rows))
	}
	fmt.Printf("full grid, frozen vs policy %d/%d\nfull grid, candidate vs frozen %d/%d\n", frozen, n, same, n)
	fmt.Printf("confidence changed %d/%d, maximum absolute change %.6f\n", changed, n, maxDiff)
	for j, threshold := range thresholds {
		fmt.Printf("threshold %.2f, newly eligible %d, newly ineligible %d\n", threshold, gained[j], lost[j])
	}
	if same != n || frozen != n {
		return errors.New("profile choices differ from the published policy replay")
	}
	return nil
}

func run(out string) error {
	train, holdout, err := examples()
	if err != nil {
		return err
	}
	w, err := fit(train, epochs)
	if err != nil {
		return err
	}
	if err := evaluate(w, train, holdout); err != nil {
		return err
	}
	if out == "" {
		return nil
	}
	return save(out, w)
}

func save(out string, w network[float32]) error {
	f, err := os.OpenFile(out, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	err = binary.Write(f, binary.LittleEndian, w)
	return errors.Join(err, f.Close())
}

func main() {
	out := flag.String("out", "", "save candidate to a new .f32 file")
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(*out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
