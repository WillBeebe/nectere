package cogitamus

import (
	"math"
	"testing"
)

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
		got := logits(tc.x, tc.y, tc.second)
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
