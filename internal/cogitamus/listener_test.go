package cogitamus

import (
	"encoding/binary"
	"math"
	"slices"
	"testing"
)

func TestEncoderDotKeepsProductResidual(t *testing.T) {
	// Rounding the product to float32 before adding the bias loses the
	// entire residual on targets without implicit multiply-add fusion.
	const epsilon = 0x1p-23
	got := encoderDot([]float32{1 + epsilon}, []float32{1 - epsilon}, -1)
	if got != -epsilon*epsilon {
		t.Fatalf("encoder residual = %g, want %g", got, -epsilon*epsilon)
	}
}

func TestListenerReference(t *testing.T) {
	// Reference logits from lessons/export_listener.py, before softmax.
	for _, tc := range []struct {
		x, y   int
		second lessonPair
		want   [3]float32
	}{
		{1, 1, caution, [3]float32{3.898451, -2.775218, -2.816552}},
		{4, 4, caution, [3]float32{-1.706625, -0.626959, 2.449984}},
		{4, 1, pressure, [3]float32{-0.904108, 2.805151, -1.635607}},
		{1, 4, pressure, [3]float32{-0.972987, -1.755360, 2.374140}},
		{7, 7, pressure, [3]float32{4.598826, -2.867307, -1.776648}},
	} {
		got := listener().logits(tc.x, tc.y, firstAxis, tc.second)
		for i := range got {
			if math.Abs(float64(got[i]-tc.want[i])) > 1e-4 {
				t.Fatalf("%+v: got %v", tc, got)
			}
		}
	}
}

func TestListenerDecisionGrid(t *testing.T) {
	for x := 1; x <= 7; x++ {
		for y := 1; y <= 7; y++ {
			want := 0
			if x >= 4 {
				want++
			}
			if y >= 4 {
				want += 2
			}
			if label, _, _, err := Taper(x, y); err != nil || label != want%3 {
				t.Fatalf("taper(%d,%d) = %d, want %d", x, y, label, want%3)
			}
			if hold, _, err := HoldPromotion(x, y); err != nil || hold != (x >= 4 && y >= 4) {
				t.Fatalf("incorrect promotion at (%d,%d)", x, y)
			}
		}
	}
}

// Reproduce model.py's held-out split with the actual embedded seed-109
// weights. Only four labeled examples specify the task. These examples
// are sufficient for an exact rule as well.
func TestListenerHeldOutCompositions(t *testing.T) {
	n := listener()
	if n == nil {
		t.Fatal("listener missing")
	}
	var total, correct, keep int
	for a := 2; a <= 7; a++ {
		b := 9 - a
		for base := range uint16(3) {
			for dx := uint16(1); dx <= 2; dx++ {
				for dy := uint16(1); dy <= 2; dy++ {
					first := lessonPair{{uint16(a - 1), 0, base}, {uint16(a), 0, (base + dx) % 3}}
					second := lessonPair{{0, uint16(b - 1), base}, {0, uint16(b), (base + dy) % 3}}
					for x := 1; x <= 7; x++ {
						for y := 1; y <= 7; y++ {
							scores := n.logits(x, y, first, second)
							label, _, err := classify(scores[:])
							if err != nil {
								t.Fatal(err)
							}
							want := base
							if x >= a {
								want += dx
							}
							if y >= b {
								want += dy
							}
							total++
							if want%3 == 0 {
								keep++
							}
							if label == int(want%3) {
								correct++
							}
						}
					}
				}
			}
		}
	}
	t.Logf("72 held-out synthetic worlds: listener %d/%d, exact rule %d/%d, always keep %d/%d", correct, total, total, total, keep, total)
	if total != 3528 || correct != total || keep != total/3 {
		t.Fatal("unexpected transfer on the held-out grid")
	}
}

func TestTaperRejectsMalformedEvidence(t *testing.T) {
	for _, x := range []int{-65535, -1, 0, 8, 65537} {
		for _, pair := range [][2]int{{x, 1}, {1, x}} {
			if _, _, id, err := Taper(pair[0], pair[1]); err == nil || id != "" {
				t.Fatal("accepted invalid coordinate", pair)
			}
		}
	}
	if taperWeights[network](checkpoint[:len(checkpoint)-1]) != nil ||
		taperWeights[startNetwork](make([]byte, len(startCheckpoint))) != nil {
		t.Fatal("accepted incomplete or empty weights")
	}
	for _, bad := range []float32{float32(math.NaN()), float32(math.Inf(1)), float32(math.Inf(-1))} {
		raw := slices.Clone(graphWeights)
		binary.LittleEndian.PutUint32(raw[len(raw)-4:], math.Float32bits(bad))
		if taperWeights[[3][25]float32](raw) != nil {
			t.Fatal("accepted non-finite graph checkpoint")
		}
		if _, _, err := classify([]float32{1, 2, bad}); err == nil {
			t.Fatal("accepted non-finite score")
		}
	}
}

func BenchmarkListener(b *testing.B) {
	listener()
	b.ReportAllocs()
	for b.Loop() {
		predict(4, 3, pressure)
	}
}

func BenchmarkFariTaper(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if _, _, _, err := Taper(4, 3); err != nil {
			b.Fatal(err)
		}
	}
}
