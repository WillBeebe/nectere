package cogitamus

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"flag"
	"math"
	"os"
	"slices"
	"testing"
)

// Keep the offline refit out of the host and use the exact serving encoder.
var explorerOutput = flag.String("explorer-out", "", "write verified reader weights to a new file")

func readLesson(t *testing.T, name string, target any) {
	t.Helper()
	data, err := os.ReadFile("../../experiments/latent-coordination/cogito/lessons/" + name)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, target); err != nil {
		t.Fatal(err)
	}
}

// Both fits need a regularized system with 24 encoder outputs and a bias.
// Each occupied cell contributes n*x*x^T and sum(reward)*x, exactly as if
// every visit had been retained. The logistic fit uses curvature and residual.
type readerSystem struct {
	a [25][25]float64
	b [25]float64
}

func (s *readerSystem) add(x [25]float64, n, total float64) {
	for i, v := range x {
		for j := 0; j <= i; j++ {
			s.a[i][j] += n * v * x[j]
		}
		s.b[i] += total * v
	}
}

func (s *readerSystem) solve(penalty float64) [25]float64 {
	// Both penalties are positive. Factor A = L*L^T in place, then solve
	// Ly=b and L^T w=y.
	a, b := &s.a, s.b
	for i := range a {
		a[i][i] += penalty
		for j := 0; j <= i; j++ {
			for k := 0; k < j; k++ {
				a[i][j] -= a[i][k] * a[j][k]
			}
			if i == j {
				a[i][i] = math.Sqrt(a[i][i])
			} else {
				a[i][j] /= a[j][j]
				b[i] -= a[i][j] * b[j]
			}
		}
		b[i] /= a[i][i]
	}
	for i := len(a) - 1; i >= 0; i-- {
		for j := i + 1; j < len(a); j++ {
			b[i] -= a[j][i] * b[j]
		}
		b[i] /= a[i][i]
	}
	return b
}

func readerWeights(w [25]float64) (f [25]float32) {
	for i, v := range w {
		f[i] = float32(v)
	}
	return f
}

func TestExplorerRefit(t *testing.T) {
	var memory struct {
		Seeds  []int
		Graphs int `json:"train_graphs_per_reader"`
		Cells  [][][]int
	}
	readLesson(t, "explorer_memory.json", &memory)
	var shadow struct {
		Candidates []struct {
			Seed    int
			Visits  int       `json:"additional_visits"`
			Delta   [][]int   `json:"delta_cells"`
			Weights []float32 `json:"weights_f32"`
		} `json:"graph_reader_candidates"`
		Cells   [][]int
		Weights []float32 `json:"weights_f32"`
	}
	readLesson(t, "shadow_round2.json", &shadow)
	if !slices.Equal(memory.Seeds, []int{109, 263, 587}) || memory.Graphs != 512 || len(memory.Cells) != 3 || len(shadow.Candidates) != 3 {
		t.Fatal("unexpected study dimensions")
	}
	var grid [49][25]float64
	for i := range grid {
		var f [24]float32
		listener().encode(1+i/7, firstAxis, &f)
		listener().encode(1+i%7, pressure, &f)
		for j, v := range f {
			grid[i][j] = float64(v)
		}
		grid[i][24] = 1
	}
	var heads [3][25]float32
	for reader, cells := range memory.Cells {
		// The shadow trial used the original training statistics plus
		// a reward for a rejected dependency. Keep that readout offline.
		fit := readerStatistics(t, &grid, cells, memory.Graphs*MaxBranches)
		updated := fit
		heads[reader] = readerWeights(fit.solve(0.05))
		candidate := shadow.Candidates[reader]
		visits := 0
		for _, c := range candidate.Delta {
			if len(c) != 3 || c[0] < 0 || c[0] >= len(grid) || c[0]%7 > c[0]/7 || c[1] <= 0 || c[2] < 0 {
				t.Fatalf("invalid delta %v", c)
			}
			visits += c[1]
			updated.add(grid[c[0]], float64(c[1]), float64(c[2]))
		}
		w := readerWeights(updated.solve(0.05))
		if candidate.Seed != memory.Seeds[reader] || candidate.Visits != visits || !slices.Equal(candidate.Weights, w[:]) {
			t.Fatalf("reader %d shadow weights changed", reader)
		}
	}
	encoded, err := binary.Append(nil, binary.LittleEndian, heads)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encoded, graphWeights) {
		t.Fatal("reader checkpoint changed")
	}
	outcome := fitShadowOutcome(t, &grid, shadow.Cells)
	if !slices.Equal(outcome[:], shadow.Weights) {
		t.Fatal("shadow outcome weights changed")
	}
	checks := checkReaderChoices(t, heads, memory.Cells)
	t.Logf("Matched %d checkpoint bytes, four shadow readouts and %d signed Fari choices", len(encoded), checks)
	if *explorerOutput != "" {
		f, err := os.OpenFile(*explorerOutput, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			t.Fatal(err)
		}
		_, err = f.Write(encoded)
		closeErr := f.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("writing explorer weights: %v %v", err, closeErr)
		}
	}
}

func readerStatistics(t *testing.T, grid *[49][25]float64, cells [][]int, expected int) readerSystem {
	t.Helper()
	var fit readerSystem
	visits, last := 0, -1
	for _, c := range cells {
		if len(c) != 4 {
			t.Fatalf("expected [degree, known, visits, reward], got %v", c)
		}
		degree, known, n, total := c[0], c[1], c[2], c[3]
		index := 7*degree + known
		if degree < 0 || degree > MaxNeighbors || known < 0 || known > degree ||
			n < 1 || n > expected || total != (degree-known)*n || index <= last {
			t.Fatalf("invalid or unordered reader cell %v", c)
		}
		last = index
		visits += n
		fit.add(grid[index], float64(n), float64(total))
	}
	if len(cells) != 28 || visits != expected {
		t.Fatalf("incomplete reader with %d cells and %d visits", len(cells), visits)
	}
	return fit
}

func fitShadowOutcome(t *testing.T, grid *[49][25]float64, cells [][]int) [25]float32 {
	t.Helper()
	// Newton steps on the compact first-pass success counts. The training
	// rows alone enter this fit. Holdout outcomes stay hidden.
	var beta [25]float64
	for range 50 {
		var sys readerSystem
		for _, c := range cells {
			if len(c) != 3 || c[0] < 0 || c[0] >= len(grid) || c[1] < 1 || c[2] < 0 || c[2] > c[1] {
				t.Fatalf("invalid shadow cell %v", c)
			}
			x := grid[c[0]]
			z := 0.0
			for i, v := range x {
				z += beta[i] * v
			}
			p := 1 / (1 + math.Exp(-max(-40, min(40, z))))
			sys.add(x, float64(c[1])*p*(1-p), float64(c[2])-float64(c[1])*p)
		}
		for i, v := range beta {
			sys.b[i] -= v
		}
		step := sys.solve(1)
		change := 0.0
		for i, v := range step {
			beta[i] += v
			change = max(change, math.Abs(v))
		}
		if change < 1e-10 {
			break
		}
	}
	return readerWeights(beta)
}

func checkReaderChoices(t *testing.T, heads [3][25]float32, cells [][][]int) int {
	t.Helper()
	// Pairwise order, including ties, determines every bounded frontier.
	checks := 0
	for reader, head := range heads {
		for _, a := range cells[reader] {
			for _, b := range cells[reader] {
				req := []uint16{exploreOp, uint16(a[0]), uint16(a[1]), uint16(b[0]), uint16(b[1])}
				choice, err := rankWithHead(head, req[1:])
				if err != nil {
					t.Fatal(err)
				}
				frame, err := consult(reader+1, req)
				if err != nil || !slices.Equal(frame.Tokens, []uint16{exploreOp, uint16(choice)}) {
					t.Fatalf("reader %d request %v candidate %d Fari %v error %v", reader, req, choice, frame.Tokens, err)
				}
				checks++
			}
		}
	}
	return checks
}
