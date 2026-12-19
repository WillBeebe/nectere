package main

import (
	"encoding/binary"
	"math"
	"math/rand/v2"
	"os"
)

const D, H = 12, 32

type input [D]float32
type weights [H*(D+2) + 1]float32

func flag(b bool) float32 {
	if b {
		return 1
	}
	return 0
}

func features(m move) input {
	p := m.next
	actor := -p.side
	dst := int(m.path[max(1, m.jumps)])
	y, x := dst/8, dst%8
	if actor < 0 {
		y = 7 - y
	}
	f := input{float32(m.jumps) / 3, flag(m.crown), flag(p.b[dst] == actor*2),
		float32(y) / 7, flag(x == 0 || x == 7), flag(x >= 2 && x <= 5 && y >= 2 && y <= 5)}
	for i, v := range p.b {
		switch v * actor {
		case 1:
			f[6] += 1. / 12
		case 2:
			f[7] += 1. / 12
		case -1:
			f[8] += 1. / 12
		case -2:
			f[9] += 1. / 12
		}
		if v*actor >= 1 && (i == dst-9 || i == dst-7 || i == dst+7 || i == dst+9) && i%8 >= x-1 && i%8 <= x+1 {
			f[10] += .25
		}
	}
	// Can the opponent jump the landing piece immediately?
	for _, dx := range []int{-1, 1} {
		for _, dy := range []int{-1, 1} {
			if x == 0 || x == 7 || dst/8 == 0 || dst/8 == 7 {
				continue
			}
			step := dy*8 + dx
			attacker := p.b[dst-step]
			if (attacker == 2*p.side || attacker == p.side && dy == int(p.side)) && p.b[dst+step] == 0 {
				f[11] = 1
			}
		}
	}
	return f
}

func teacher(x input) float32 {
	return .95*x[0] + .48*x[1] + .04*x[2] + .13*x[3]*(1-x[2]) + .09*x[5] + .06*x[10] - .35*x[11] + .12*(x[6]+1.6*x[7]-x[8]-1.6*x[9])
}

func (w *weights) step(x input, lr float32) float32 {
	var activation [H]float32
	y := w[len(w)-1]
	for h := range H {
		base := h * (D + 2)
		z := w[base+D]
		for j, v := range x {
			z += w[base+j] * v
		}
		activation[h] = max(0, z)
		y += activation[h] * w[base+D+1]
	}
	err := y - teacher(x)
	if lr > 0 {
		update := lr * err
		w[len(w)-1] -= update
		for h, z := range activation {
			if z <= 0 {
				continue
			}
			base := h * (D + 2)
			grad := w[base+D+1] * update
			w[base+D+1] -= update * z
			w[base+D] -= grad
			for j, v := range x {
				w[base+j] -= grad * v
			}
		}
	}
	return err * err
}

func fit() (weights, map[string]any) {
	rng := rand.New(rand.NewPCG(444, 123))
	var train, test []input
	for game := range 600 {
		p := start()
		for range 80 {
			ms := legal(p)
			if len(ms) == 0 {
				break
			}
			m := ms[rng.IntN(len(ms))]
			if game < 500 {
				train = append(train, features(m))
			} else {
				test = append(test, features(m))
			}
			p = m.next
		}
	}
	var w weights
	for i := range w {
		w[i] = (rng.Float32() - .5) * .48
	}
	rmse := func() float64 {
		sum := 0.
		for _, x := range test {
			sum += float64(w.step(x, 0))
		}
		return math.Sqrt(sum / float64(len(test)))
	}
	before := rmse()
	for epoch := range 5 {
		rng.Shuffle(len(train), func(i, j int) { train[i], train[j] = train[j], train[i] })
		for _, x := range train {
			w.step(x, .008/float32(1+epoch))
		}
	}
	f, e := os.Create("weights.f32")
	must(e)
	must(binary.Write(f, binary.LittleEndian, w))
	must(f.Close())
	return w, map[string]any{"parameters": len(w), "train": len(train), "held_out": len(test), "initial_rmse": before, "final_rmse": rmse()}
}
