package experience

import (
	"math"
	"os"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

func TestDurationClass(t *testing.T) {
	for _, tc := range []struct {
		elapsed time.Duration
		want    int
	}{
		{0, 0},
		{time.Minute - time.Nanosecond, 0},
		{time.Minute, 1},
		{time.Minute + time.Nanosecond, 1},
		{5*time.Minute - time.Nanosecond, 1},
		{5 * time.Minute, 2},
		{5*time.Minute + time.Nanosecond, 2},
		{math.MaxInt64, 2},
	} {
		got, err := DurationClass(tc.elapsed)
		if err != nil || got != tc.want {
			t.Errorf("DurationClass(%v) = %d, %v, want %d, nil", tc.elapsed, got, err, tc.want)
		}
	}
	for _, elapsed := range []time.Duration{-time.Nanosecond, math.MinInt64} {
		if _, err := DurationClass(elapsed); err == nil {
			t.Errorf("DurationClass(%v) accepted negative duration", elapsed)
		}
	}
}

func TestDurationSourcePin(t *testing.T) {
	source, err := os.ReadFile("time.fari")
	if err != nil {
		t.Fatal(err)
	}
	generated, err := os.ReadFile("time_gen.go")
	if err != nil {
		t.Fatal(err)
	}
	if err := faribuild.CheckGenerated("experience", source, generated); err != nil {
		t.Fatal(err)
	}
}
