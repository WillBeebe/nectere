package main

import (
	"bytes"
	"encoding/json"
	"reflect"
	"slices"
	"testing"
)

func cases() []map[string]any {
	var rows []map[string]any
	for i := 1; i <= 50; i++ {
		width := 8
		if i > 25 {
			width = 12
		}
		for _, arm := range []string{"new", "old"} {
			x := map[string]any{
				"Pair": i, "Width": width, "Arm": arm, "Completed": true, "FirstPass": true,
				"Seconds": 10, "Reworks": 0, "Calls": 9, "Third": 0, "Errors": 0,
				"Tokens": 0, "Exposed": true, "Verified": true, "Advice": "same",
			}
			if arm == "new" {
				x["Seconds"] = 8
				x["Calls"] = 6
				if i > 25 {
					x["Advice"] = "different"
				}
			}
			rows = append(rows, x)
		}
	}
	return rows
}

func score(t *testing.T, rows []map[string]any) (report, error) {
	t.Helper()
	b, err := json.Marshal(rows)
	if err != nil {
		t.Fatal(err)
	}
	return analyze(bytes.NewReader(b))
}

func TestAssignmentAndExposure(t *testing.T) {
	x := cases()
	// A quick failed attempt must not earn time credit or disappear.
	x[0]["Seconds"] = 1
	x[0]["Completed"] = false
	x[0]["FirstPass"] = false
	x[0]["Reworks"] = 2
	x[0]["Calls"] = 0
	x[0]["Exposed"] = false
	x[0]["Verified"] = false
	x[0]["Advice"] = ""
	x[0]["Errors"] = 1
	x[2]["Third"] = 1
	x[2]["Calls"] = 7
	x[2]["Tokens"] = 200
	r, err := score(t, x)
	if err != nil {
		t.Fatal(err)
	}
	c := r.Overall
	if r.AllVerified || c.New.Assigned != 50 || c.New.Completed != 49 || c.New.Exposed != 49 || c.New.NoCalls != 1 || c.New.Errors != 1 ||
		c.New.Third != 1 || c.New.TokenReports != 1 || c.New.ReportedTokens != 200 || c.New.Verified != 49 ||
		c.OldOnlyCompleted != 1 || c.NewOnlyCompleted != 0 || c.CompletionMcNemarP != 1 || c.BothExposed != 49 || c.ChangedAdvice != 25 || r.WidthAtMost8.ChangedAdvice != 0 || r.WidthOver8.ChangedAdvice != 25 {
		t.Fatalf("receipt accounting %+v", c)
	}
	if c.MatchedSeconds.Pairs != 49 || *c.MatchedSeconds.ReductionPct != 20 || *c.MatchedSeconds.OldMinusNew95 != [2]float64{2, 2} ||
		c.ChargedSeconds.Pairs != 50 || c.ChargedSeconds.NewMean != 13.84 || *c.ChargedSeconds.ReductionPct >= 0 ||
		c.New.Reworks != 2 || c.ReworksPerAssignment.ReductionPct != nil || c.NewOnlyReworked != 1 {
		t.Fatalf("charged=%+v matched=%+v reworks=%+v", c.ChargedSeconds, c.MatchedSeconds, c.ReworksPerAssignment)
	}
	slices.Reverse(x)
	again, err := score(t, x)
	if err != nil || !reflect.DeepEqual(again, r) {
		t.Fatal("pairing or bootstrap depends on row order", err)
	}
}

func TestPairedAnyRework(t *testing.T) {
	x := cases()
	for i := 0; i < 6; i++ {
		x[2*i+1]["FirstPass"] = false
		x[2*i+1]["Reworks"] = 2
	}
	r, err := score(t, x)
	if err != nil {
		t.Fatal(err)
	}
	c := r.Overall
	if c.OldOnlyReworked != 6 || c.Old.Reworks != 12 || c.AnyReworkMcNemarP != .03125 || *c.ReworksPerAssignment.ReductionPct != 100 ||
		r.Batches[0].Old.Reworked != 6 || r.Batches[1].Old.Reworked != 0 || r.Batches[1].AnyReworkMcNemarP != 1 {
		t.Fatalf("incorrect treatment of binary and count outcomes %+v", c)
	}
}

func TestRejectCorruptPairs(t *testing.T) {
	for name, change := range map[string]func(map[string]any){
		"duplicate":           func(x map[string]any) { x["Arm"] = "old" },
		"unmatched":           func(x map[string]any) { x["Width"] = 12 },
		"invalid index":       func(x map[string]any) { x["Pair"] = 0 },
		"missing data":        func(x map[string]any) { delete(x, "Reworks") },
		"missing zero":        func(x map[string]any) { delete(x, "Errors") },
		"impossible exposure": func(x map[string]any) { x["Calls"] = 0 },
		"missing advice":      func(x map[string]any) { x["Advice"] = " " },
		"impossible third":    func(x map[string]any) { x["Third"] = 3 },
		"failed first pass":   func(x map[string]any) { x["Completed"] = false },
	} {
		t.Run(name, func(t *testing.T) {
			x := cases()
			change(x[0])
			if _, err := score(t, x); err == nil {
				t.Fatal("accepted invalid input")
			}
		})
	}
	if _, err := score(t, cases()[:99]); err == nil {
		t.Fatal("dropped assignment")
	}
}
