package frames

import (
	"bytes"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// A single impulse moves in both directions through one active block.
// Every other block has zero output, so the expected positions and
// softmax can be computed directly without a second network implementation.
func checkpoint(t *testing.T, active int) []byte {
	t.Helper()
	var buf bytes.Buffer
	write := func(v any) {
		t.Helper()
		if err := binary.Write(&buf, binary.LittleEndian, v); err != nil {
			t.Fatal(err)
		}
	}
	write([8]uint32{0x31474f43, 3, 4, 2, 8, 15, 5, 32})
	write([]float32{9, 9, 9, 9, 0, 0, 0, 0, 3, 4, 0, 0})
	for i := range 8 {
		if i != active {
			write([22]float32{})
			continue
		}
		write([]float32{1, 0, 0, 0, 0, 1, 0, 0})
		write([]float32{0.25, -0.25})
		write([]float32{0, 0, 0, 0, 1, 0, 0, 1})
		write([]float32{0, 0, -0.25, 0})
	}
	var op [15][4]float32
	op[14][0] = 1
	write(op)
	write([15]float32{14: 0.1})
	var tag [5][4]float32
	tag[1][2], tag[2][3] = 1, 1
	// If the ReLU is skipped, even the zero input will predict role 3.
	tag[3][3] = -1
	write(tag)
	write([5]float32{0.1})
	return buf.Bytes()
}

func loadBytes(t *testing.T, data []byte) (*Model, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "checkpoint.bin")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	return Load(path)
}

func TestImpulse(t *testing.T) {
	for layer, gap := range []int{1, 1, 2, 4, 1, 2, 4, 8} {
		m, err := loadBytes(t, checkpoint(t, layer))
		if err != nil {
			t.Fatal(err)
		}
		if m.Parameters() != 288 {
			t.Fatalf("unexpected parameter count %d", m.Parameters())
		}
		for _, n := range []int{1, 3, 13, 32} {
			for _, pos := range []int{0, n / 2, n - 1} {
				ids := slices.Repeat([]int{1}, n)
				ids[pos] = 2
				want := make([]int, n)
				if pos >= gap {
					want[pos-gap] = 2
				}
				if pos+gap < n {
					want[pos+gap] = 1
				}
				op, tags, p, err := m.Predict(ids)
				logit := 0.1 + 3/math.Sqrt(6.25+1e-5)/float64(n)
				wantP := 1 / (1 + 14*math.Exp(-logit))
				if err != nil || op != 14 || !slices.Equal(tags, want) || math.Abs(p-wantP) > 1e-7 {
					t.Fatalf("layer %d, input %v: got (%d, %v, %g, %v), want (14, %v, %g, nil)",
						layer, ids, op, tags, p, err, want, wantP)
				}
			}
		}
	}
}

func TestInvalidInput(t *testing.T) {
	m, err := loadBytes(t, checkpoint(t, 0))
	if err != nil {
		t.Fatal(err)
	}
	for _, ids := range [][]int{nil, {0}, {1, -1}, {3}, {math.MaxInt}, slices.Repeat([]int{1}, 33)} {
		if _, _, _, err := m.Predict(ids); err == nil {
			t.Errorf("accepted invalid input %v", ids)
		}
	}
}

func TestInvalidCheckpoint(t *testing.T) {
	valid := checkpoint(t, 0)
	bad := [][]byte{nil, valid[:31], valid[:len(valid)-1], append(slices.Clone(valid), 0)}
	for index, field := range []uint32{0, 1, 6, math.MaxUint32, 7, 14, 3, 64, math.Float32bits(float32(math.NaN())), math.Float32bits(float32(math.Inf(-1)))} {
		corrupt := slices.Clone(valid)
		binary.LittleEndian.PutUint32(corrupt[index*4:], field)
		bad = append(bad, corrupt)
	}
	for i, data := range bad {
		if _, err := loadBytes(t, data); err == nil {
			t.Errorf("accepted corrupt checkpoint %d", i)
		}
	}
}

func TestBillionBounds(t *testing.T) {
	// Exercise the full-size metadata check without materializing the payload.
	header := [8]uint32{0x31474f43, 529, 3584, 17408, 8, 15, 5, 32}
	const size int64 = 4_001_519_728
	n, err := parameterCount(header, size, true)
	if math.MaxInt < size {
		if err == nil {
			t.Fatal("accepted 4 GB weights for a 32-bit process")
		}
	} else if err != nil || n != 1_000_379_924 {
		t.Fatalf("unexpected parameter count %d, error %v", n, err)
	}
	if _, err := parameterCount(header, size, false); err == nil {
		t.Fatal("ordinary loader accepted the billion-parameter model")
	}
	for _, length := range []int64{32, size - 1, size + 1} {
		if _, err := parameterCount(header, length, true); err == nil {
			t.Fatalf("accepted incorrect length %d", length)
		}
	}
	// This architecture yields the same total number of parameters.
	other := header
	other[1], other[3] = 7698, 16960
	if _, err := parameterCount(other, size, true); err == nil {
		t.Fatal("accepted a different architecture with equal parameter count")
	}
	for i := range header {
		bad := header
		bad[i] = math.MaxUint32
		if _, err := parameterCount(bad, size, true); err == nil {
			t.Fatalf("accepted invalid field %d", i)
		}
	}

	var buf bytes.Buffer
	if err := binary.Write(&buf, binary.LittleEndian, header); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "model.bin")
	for i, data := range [][]byte{nil, buf.Bytes(), checkpoint(t, 0)} {
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadBillion(path); err == nil {
			t.Fatalf("accepted invalid billion-parameter checkpoint %d", i)
		}
	}
}

func TestRejectOverflow(t *testing.T) {
	data := checkpoint(t, 0)
	// A finite weight can still overflow when multiplied by the signal.
	binary.LittleEndian.PutUint32(data[32+12*4:], math.Float32bits(math.MaxFloat32))
	m, err := loadBytes(t, data)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err = m.Predict([]int{2, 1}); err == nil {
		t.Fatal("accepted non-finite model output")
	}
}

func TestDot(t *testing.T) {
	// Exercise whole groups and every possible tail after unrolling.
	var w, x [33]float32
	var want float32
	for i := range w {
		w[i], x[i] = float32(i-3), float32(i%5+1)
		want += w[i] * x[i]
		if got := dot(w[:i+1], x[:i+1]); got != want {
			t.Fatalf("dot length %d: got %g, want %g", i+1, got, want)
		}
	}
}

// BenchmarkPredict isolates arithmetic and scheduling cost on synthetic
// weights. It excludes tokenization, loading and the memory operation.
func BenchmarkPredict(b *testing.B) {
	for name, d := range map[string]int{"small": 96, "large": 512} {
		b.Run(name, func(b *testing.B) {
			h := d * 9 / 2
			projection := func(in, out int) linear {
				l := linear{weights: make([]float32, in*out), bias: make([]float32, out)}
				for i := range l.weights {
					l.weights[i] = float32(i%73-36) * 0.001
				}
				return l
			}
			m := &Model{width: d, hidden: h, embedding: projection(d, 16).weights}
			for i := range m.blocks {
				m.blocks[i] = block{up: projection(d, h), down: projection(h, d)}
			}
			m.op = projection(d, classes)
			m.tag = projection(d, roles)
			ids := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
			b.ReportAllocs()
			for b.Loop() {
				if _, _, _, err := m.Predict(ids); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
