package cogitamus

import (
	"math"
	"testing"
)

func TestStartSignedProfiles(t *testing.T) {
	before := Stats().Operations["start"]
	cases := []struct {
		in   StartInput
		want int
	}{
		{StartInput{CostRank: 1, ReadOnly: true}, 0},
		{StartInput{}, 1},
		{StartInput{CostRank: 2, Owned: 1}, 1},
		{StartInput{CostRank: 2, Rework: true}, 2},
		{StartInput{CostRank: 2, Owned: 2, Downstream: 2}, 2},
		{StartInput{CostRank: 3, Prior: -2}, 2},
		{StartInput{CostRank: 4, ReadOnly: true}, 3},
		{StartInput{CostRank: 1, Prior: 2}, 3},
		{StartInput{Owned: math.MaxInt, Upstream: math.MaxInt, Downstream: math.MaxInt}, 3},
	}
	seen := make(map[string]bool)
	for _, tc := range cases {
		label, confidence, receipt, err := Start(tc.in)
		if err != nil || receipt == "" || seen[receipt] || label != tc.want || !(confidence >= 0.75 && confidence <= 1) {
			t.Fatalf("%+v: label=%d, want %d, confidence=%f, receipt=%q, err=%v", tc.in, label, tc.want, confidence, receipt, err)
		}
		seen[receipt] = true
	}
	s := Stats()
	after := s.Operations["start"]
	if s.StartWeightBytes != 1040 || after.SignedRoundTrip.Count-before.SignedRoundTrip.Count != uint64(len(cases)) ||
		after.Inference.Count-before.Inference.Count != uint64(len(cases)) || after.Errors != before.Errors {
		t.Fatalf("unexpected task-start telemetry %+v", after)
	}
}

// Check every possible encoded task, including the held-out combinations.
// A refit may change profile boundaries but must preserve these invariants.
func TestStartProfileFloors(t *testing.T) {
	for rank := range uint16(5) {
		for owned := range uint16(5) {
			for up := range uint16(5) {
				for down := range uint16(5) {
					for ro := range uint16(2) {
						var previous [2]int
						for prior := range uint16(5) {
							for rework := range uint16(2) {
								x := []uint16{rank, prior, owned, up, down, ro, rework}
								label, conf, err := predictStart(x)
								if err != nil || !(conf >= 0.25 && conf <= 1) || label < int(rank)-1 ||
									(rank == 0 && label == 0) || (prior == 4 && label != 3) ||
									label < previous[rework] || (rework != 0 && label < max(2, previous[0])) {
									t.Fatalf("task-start %v: label=%d confidence=%f prior labels=%v err=%v", x, label, conf, previous, err)
								}
								previous[rework] = label
							}
						}
					}
				}
			}
		}
	}
}

func TestStartInvalidInputs(t *testing.T) {
	for _, in := range []StartInput{{CostRank: -1}, {CostRank: 1 << 16}, {Prior: 3}, {Prior: -3},
		{Owned: -1}, {Upstream: -1}, {Downstream: -1}} {
		if _, _, receipt, err := Start(in); err == nil || receipt != "" {
			t.Fatalf("accepted invalid input %+v", in)
		}
	}
	for _, query := range [][]uint16{
		{startOp, 1, 2}, {startOp, 1, 2, 0, 0, 0, 0, 0, 1},
		{startOp, 5, 2, 0, 0, 0, 0, 0}, {startOp, 1, 2, 0, 0, 0, 0, 2},
	} {
		if _, err := infer(0, query); err == nil {
			t.Fatalf("accepted invalid query %v", query)
		}
	}
	if _, err := infer(1, []uint16{startOp, 1, 2, 0, 0, 0, 0, 0}); err == nil {
		t.Fatal("graph reader accepted task-start query")
	}
}

func BenchmarkStartInference(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := predictStart([]uint16{2, 2, 1, 0, 2, 0, 0}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFariStart(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if _, _, _, err := Start(StartInput{CostRank: 2, Owned: 1, Downstream: 2}); err != nil {
			b.Fatal(err)
		}
	}
}
