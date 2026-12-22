package main

import (
	"crypto/sha256"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/lessons/start/labels"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
)

func TestPolicyGrid(t *testing.T) {
	src, err := os.ReadFile("labels.fari")
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprintf("%x", sha256.Sum256(src)) != labels.SourceSHA256 {
		t.Fatal("Fari label source changed")
	}
	train, holdout, err := examples()
	if err != nil {
		t.Fatal(err)
	}
	if len(train) != 10000 || len(holdout) != 2500 {
		t.Fatal("wrong split")
	}
	seen := make(map[cogitamus.StartInput]bool)
	// Independent translation of the authored training policy.
	for _, r := range slices.Concat(train, holdout) {
		in := r.in
		if seen[in] {
			t.Fatalf("duplicate input %+v", in)
		}
		seen[in] = true
		floor := in.CostRank - 1
		if in.CostRank == 0 {
			floor = 1
		}
		load := 2*in.Owned + in.Upstream + in.Downstream + 3*in.Prior
		if !in.ReadOnly {
			load += 2
		}
		if in.Rework {
			floor = max(floor, 2)
			load += 4
		}
		want := floor
		switch {
		case in.Prior == 2 || load >= 16:
			want = 3
		case load >= 8:
			want = max(want, 2)
		case load >= 4:
			want = max(want, 1)
		}
		if r.y != want {
			t.Fatalf("%+v got %d, want %d", in, r.y, want)
		}
	}
}

func TestWeightedGradient(t *testing.T) {
	train, _, err := examples()
	if err != nil {
		t.Fatal(err)
	}
	w := initialize()
	var g network[float64]
	const weight = 0.31
	r := &train[0]
	accumulate(&w, &g, r, weight)
	// Finite differences use a separate loss implementation.
	loss := func() float64 {
		_, z := w.forward(&r.x)
		sum := 0.0
		for _, v := range z {
			sum += math.Exp(v)
		}
		return weight * (math.Log(sum) - z[r.y])
	}
	for i, v := range w {
		const eps = 1e-6
		w[i] = v + eps
		hi := loss()
		w[i] = v - eps
		lo := loss()
		w[i] = v
		want := (hi - lo) / (2 * eps)
		if !(math.Abs(want-g[i]) < 1e-7) {
			t.Fatalf("gradient %d got %g, want %g", i, g[i], want)
		}
	}
}

func TestConfidence(t *testing.T) {
	if confidence([classes]float32{}, 0) != 16384.0/65535 || confidence([classes]float32{0, 1000, 0, 0}, 1) != 1 {
		t.Fatal("confidence must use the same quantization as a signed reply")
	}
}

func TestCandidate(t *testing.T) {
	train, _, err := examples()
	if err != nil {
		t.Fatal(err)
	}
	w, err := fit(train, 2)
	if err != nil {
		t.Fatal(err)
	}
	again, err := fit(train, 2)
	if err != nil || again != w {
		t.Fatalf("nonreproducible fit: %v", err)
	}
	path := filepath.Join(t.TempDir(), "candidate.f32")
	if err := save(path, w); err != nil {
		t.Fatal(err)
	}
	if err := save(path, network[float32]{}); !os.IsExist(err) {
		t.Fatalf("replacement error %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil || len(data) != 1040 {
		t.Fatalf("%d bytes, %v", len(data), err)
	}
}
