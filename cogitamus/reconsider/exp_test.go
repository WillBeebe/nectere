package reconsider

import (
	"math"
	"testing"
)

func TestModelExpReplay(t *testing.T) {
	// Reference bits from the original arm64 training environment. In
	// particular -7.4 and 1.5 differ by one bit with amd64 math.Exp.
	for _, tc := range []struct {
		x    float64
		want uint64
	}{
		{math.Inf(-1), 0},
		{-746, 0},
		{-740, 0x55},
		{-7.4, 0x3f44078f4f2fa2a1},
		{-1e-12, 0x3fefffffffffdcd1},
		{0, 0x3ff0000000000000},
		{1.5, 0x4011ed3fe64fc541},
		{300, 0x5afc05c0a7166b4a},
		{710, 0x7ff0000000000000},
		{math.Inf(1), 0x7ff0000000000000},
	} {
		if got := math.Float64bits(modelExp(tc.x)); got != tc.want {
			t.Errorf("modelExp(%g) bits = %016x, want %016x", tc.x, got, tc.want)
		}
	}
	if !math.IsNaN(modelExp(math.NaN())) {
		t.Error("NaN must propagate to the decision guard")
	}
}
