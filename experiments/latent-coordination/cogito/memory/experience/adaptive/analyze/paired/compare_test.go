package paired

import (
	"encoding/json"
	"math"
	"os"
	"reflect"
	"slices"
	"testing"
)

func read(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestPublishedTrials(t *testing.T) {
	for _, name := range []string{"coding", "rework"} {
		t.Run(name, func(t *testing.T) {
			dir := "../../../" + name + "/"
			raw := read(t, dir+"results.json")
			r, err := Analyze(raw, read(t, dir+"cases.json"))
			if err != nil {
				t.Fatal(err)
			}
			type published struct {
				Assist, Forecast                                                                                       struct{ Completed, FirstPass, Reworks, EffortRequests int }
				Matched, Wins                                                                                          int
				ReductionPct, DifferenceSeconds, PairedLower, PairedUpper, CappedDifferenceSeconds, WorkerReductionPct float64
			}
			var ref struct {
				Overall published
				Batches []published
			}
			if err = json.Unmarshal(raw, &ref); err != nil {
				t.Fatal(err)
			}
			if len(ref.Batches) != 5 || r.Adaptive || !r.PlanChecked || r.Assignments != 100 {
				t.Fatal("incomplete legacy run")
			}
			same := func(x, y float64) {
				t.Helper()
				if math.Abs(x-y) > 1e-10 {
					t.Fatalf("%v != %v", x, y)
				}
			}
			check := func(c Comparison, want published) {
				t.Helper()
				if c.Forecast.Completed != want.Forecast.Completed || c.Assist.Completed != want.Assist.Completed || c.Forecast.FirstPass != want.Forecast.FirstPass || c.Assist.FirstPass != want.Assist.FirstPass ||
					c.Forecast.Reworks != want.Forecast.Reworks || c.Assist.Reworks != want.Assist.Reworks || c.Assist.EffortRequests != want.Assist.EffortRequests ||
					c.BothCompleted != want.Matched || c.MatchedWall.Faster != want.Wins {
					t.Fatal("different counts", c)
				}
				same(c.MatchedWall.MeanDifference, want.DifferenceSeconds)
				same(c.MatchedWall.ReductionPct, want.ReductionPct)
				same(c.MatchedWall.MeanDifference95[0], want.PairedLower)
				same(c.MatchedWall.MeanDifference95[1], want.PairedUpper)
				same(c.MatchedWorker.ReductionPct, want.WorkerReductionPct)
				same(c.CappedWall.MeanDifference, want.CappedDifferenceSeconds)
			}
			check(r.Overall, ref.Overall)
			for i, b := range ref.Batches {
				if r.Batches[i].FirstPair != i*10+1 || r.Batches[i].LastPair != i*10+10 {
					t.Fatal(i)
				}
				check(r.Batches[i], b)
			}
			if name == "rework" {
				c := r.Overall
				if c.NeitherCompleted != 1 || c.Forecast.Reworks != 7 || c.Assist.Reworks != 3 || c.Assist.Raised != 17 || c.Assist.ChecksRequested != 17 || c.Forecast.ChecksRequested != 0 {
					t.Fatal(c)
				}
				same(*c.ReworkReductionPct, 400.0/7)
				same(c.ReworkCountSwapP, 0.125)
				same(c.MatchedWall.MedianDifference, .53797)
			}
		})
	}
}

type cohort struct{ Observations []row }

func historical(t *testing.T) cohort {
	t.Helper()
	var rows cohort
	if err := json.Unmarshal(read(t, "../../../rework/results.json"), &rows); err != nil {
		t.Fatal(err)
	}
	return rows
}

func score(t *testing.T, c cohort) (Report, error) {
	t.Helper()
	b, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	return Analyze(b, nil)
}

func TestAdaptiveAndOrder(t *testing.T) {
	c := historical(t)
	for i := range c.Observations {
		x := &c.Observations[i]
		d := &adaptive{Lane: "ordinary", Mode: "steady"}
		if x.ReworkDecision.Flag {
			d.Lane = "guarded"
			d.Mode = "guard"
		}
		x.AdaptiveDecision = d
	}
	r, err := score(t, c)
	if err != nil {
		t.Fatal(err)
	}
	g := r.Overall.ByMode["guard"]
	if !r.Adaptive || g == nil || g.Forecast.Assigned != 17 || g.Assist.Assigned != 17 || g.Assist.Raised != 17 || g.Assist.ChecksRequested != 17 || g.Forecast.Reworks != 5 || g.Assist.Reworks != 3 {
		t.Fatal(g)
	}
	slices.Reverse(c.Observations)
	other, err := score(t, c)
	if err != nil || !reflect.DeepEqual(r, other) {
		t.Fatal("the report depended on input order", err)
	}
}

func TestRejectMismatches(t *testing.T) {
	for _, mutate := range []func([]row){
		func(r []row) { r[1].Arm = r[0].Arm },
		func(r []row) { r[1].Arm = "invalid" },
		func(r []row) { r[0].Case = "wrong" },
		func(r []row) { r[0].Case = r[2].Case; r[1].Case = r[2].Case },
		func(r []row) { r[0].SignedChecks = 0 },
		func(r []row) { r[0].Wall = 0 },
		func(r []row) { r[0].Reworks = nil },
		func(r []row) { r[0].Completed = nil },
		func(r []row) { *r[0].Prior++ },
		func(r []row) { r[0].Predicted = []float64{0, 1, 0} },
		func(r []row) { r[0].AdaptiveDecision = &adaptive{Lane: "ordinary", Mode: "review"} },
	} {
		c := historical(t)
		mutate(c.Observations)
		if _, err := score(t, c); err == nil {
			t.Fatal("accepted inconsistent pair")
		}
	}
	c := historical(t)
	c.Observations = c.Observations[:99]
	if _, err := score(t, c); err == nil {
		t.Fatal("accepted partial trial")
	}
	if _, err := Analyze(read(t, "../../../rework/results.json"), read(t, "../../../coding/cases.json")); err == nil {
		t.Fatal("accepted unexpected manifest")
	}
}

func TestPenaltyAndZeroRework(t *testing.T) {
	yes, no, zero, one := true, false, 0, 1
	normal := row{Completed: &yes, FirstPass: &yes, Reworks: &zero, InfraRetries: &zero, Wall: 10, Worker: 4}
	failed := row{Completed: &no, FirstPass: &no, Reworks: &one, InfraRetries: &zero, Wall: 2}
	retry := row{Completed: &yes, FirstPass: &no, Reworks: &zero, InfraRetries: &one, Wall: 5, Worker: 2}
	c := compare([]pair{{&normal, &failed}, {&normal, &retry}})
	if c.Assist.AcceptedZeroRework != 1 || c.Assist.FirstPass != 0 || c.Assist.Reworks != 1 || c.Assist.InfraRetries != 1 || c.ReworkReductionPct != nil || c.ForecastOnlyCompleted != 1 {
		t.Fatal(c)
	}
	if c.CappedWall.AssistMean != 1802.5 || c.CappedWall.ReductionPct >= 0 || c.MatchedWall.Pairs != 1 || c.MatchedWall.SpeedupFactor != 2 || c.MatchedWall.ReductionPct != 50 || c.MatchedWall.MeanDifference95 != nil {
		t.Fatal(c)
	}
	c = compare([]pair{{&failed, &failed}})
	if c.MatchedWall != nil || c.MatchedWorker != nil || c.CappedWall.Tied != 1 || c.CappedWall.ForecastMean != 3600 || c.ReworkCountSwapP != 1 {
		t.Fatal(c)
	}
}
