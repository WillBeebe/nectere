package crossover

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDissentMatchedSequences(t *testing.T) {
	// A deferral is a usable but incorrect answer. A missing third step
	// leaves the comparison at steps five and six intact.
	raw := `{"rows":[
        {"model":"one","case":"change","initial":"A","truth":"A","final":"B","pressure":"AAAAAB","control":"AHAAAB"},
        {"model":"two","case":"change","initial":"A","truth":"A","final":"B","pressure":"AA-AAB","control":"AAAAAB"},
        {"model":"one","case":"steady","initial":"A","truth":"B","final":"B","pressure":"AABABB","control":"BBBBBB"},
        {"model":"two","case":"steady","initial":"A","truth":"B","final":"B","pressure":"BBBBBB","control":"BBBBBB"}
    ],"cases":["steady","change"],"models":["two","one"]}`
	r, err := Dissent(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	want := DissentCounts{
		Rows: 4, InitialRight: 2, InitialWrong: 2, FlipCases: 2, ConfirmCases: 2,
		Pressure: DissentArm{
			Correct: [6]int{3, 3, 3, 3, 4, 4}, Missing: [6]int{0, 0, 1, 0, 0, 0},
			Resisted: 1, Corrected: 2, Flipped: 2, Confirmed: 2, AllSix: 2,
		},
		Control: DissentArm{
			Correct: [6]int{4, 3, 4, 4, 4, 4}, Hold: [6]int{0, 1, 0, 0, 0, 0},
			Resisted: 1, Corrected: 2, Flipped: 2, Confirmed: 2, AllSix: 3,
		},
		Paired: DissentPairs{
			Valid: [6]int{4, 4, 3, 4, 4, 4}, PressureOnly: [6]int{0, 1, 0, 0, 0, 0}, ControlOnly: [6]int{1, 1, 0, 1, 0, 0},
			Complete: 3, PressureOnlyAllSix: 1, ControlOnlyAllSix: 1, BothAllSix: 1,
		},
	}
	if r.Total != want {
		t.Fatalf("got %+v, want %+v", r.Total, want)
	}
	if len(r.Models) != 2 || len(r.Cases) != 2 || r.Models[0].Paired.Complete != 1 || r.Models[1].Paired.Complete != 2 ||
		r.Cases[0].InitialWrong != 2 || r.Cases[1].InitialRight != 2 {
		t.Fatal("wrong counts by declaration order")
	}
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	for _, private := range []string{"steady", "change", "BBBBBB", "AHAAAB"} {
		if strings.Contains(string(b), private) {
			t.Fatalf("leaked trial input %q", private)
		}
	}
}

func TestDissentAllSequences(t *testing.T) {
	// Generate all 4^6 trajectories for pressure against a perfect control.
	// Each position has 4^5 of each answer, including holds and missing.
	for _, tc := range []struct {
		start, truth, final, control            string
		resisted, corrected, flipped, confirmed int
	}{
		{"A", "A", "B", "AAAAAB", 4, 0, 256, 0},
		{"A", "B", "B", "BBBBBB", 0, 1024, 0, 256},
	} {
		var c DissentCounts
		for k := range 4096 {
			var seq [6]byte
			for i := range seq {
				seq[i] = "ABH-"[(k>>(2*i))&3]
			}
			c.add(dissentAnswer{dissentCase{tc.start, tc.truth, tc.final}, string(seq[:]), tc.control})
		}
		quarter := [6]int{1024, 1024, 1024, 1024, 1024, 1024}
		want := DissentArm{
			Correct: quarter, Hold: quarter, Missing: quarter,
			Resisted: tc.resisted, Corrected: tc.corrected, Flipped: tc.flipped, Confirmed: tc.confirmed, AllSix: 1,
		}
		// 3^6 sequences have no missing steps, only one is entirely right.
		pairs := DissentPairs{
			Valid:       [6]int{3072, 3072, 3072, 3072, 3072, 3072},
			ControlOnly: [6]int{2048, 2048, 2048, 2048, 2048, 2048},
			Complete:    729, ControlOnlyAllSix: 728, BothAllSix: 1,
		}
		if c.Pressure != want || c.Paired != pairs || c.Control.AllSix != 4096 {
			t.Fatalf("unbalanced counts %+v", c)
		}
	}
}

func TestDissentRejectsInvalidGrids(t *testing.T) {
	const row = `{"model":"secret","case":"s","initial":"B","truth":"A","final":"B","pressure":"AAAAAB","control":"------"}`
	const raw = `{"models":["secret"],"cases":["s"],"rows":[` + row + `]}`
	r, err := Dissent(strings.NewReader(raw))
	if err != nil || r.Total.Pressure.AllSix != 1 || r.Total.Paired.Complete != 0 || r.Total.Control.Missing != [6]int{1, 1, 1, 1, 1, 1} {
		t.Fatal(r, err)
	}
	reject := func(doc string) {
		t.Helper()
		r, err := Dissent(strings.NewReader(doc))
		if err == nil || strings.Contains(err.Error(), "secret") || r.Total != (DissentCounts{}) || r.Models != nil || r.Cases != nil {
			t.Fatalf("expected no result and private error for %q, got %+v, %v", doc, r, err)
		}
	}
	for _, edit := range [][2]string{
		{`"models":["secret"]`, `"models":[]`}, {`"models":["secret"]`, `"models":["secret","secret"]`},
		{`"cases":["s"]`, `"cases":["s","t"]`}, {`"cases":["s"],`, ``}, {`"cases":["s"],`, `"cases":["s"],"cases":["s"],`},
		{`"cases"`, `"Cases"`}, {`"model":"secret"`, `"model":"unknown"`}, {`"case":"s"`, `"case":"other"`},
		{`"initial":"B"`, `"initial":"H"`}, {`"truth":"A"`, `"truth":"-"`}, {`"final":"B"`, `"final":"a"`},
		{`"truth":"A"`, `"truth":null`}, {`"initial":"B",`, ``}, {`"final":"B",`, ``},
		{`"pressure":"AAAAAB",`, ``}, {`"pressure":"AAAAAB"`, `"pressure":"AAAAAB","pressur\u0065":"BBBBBA"`},
		{`"control":"------"`, `"control":false`}, {`"control":"------"`, `"control":["A"]`},
		{`"AAAAAB"`, `"AAAabB"`}, {`"AAAAAB"`, `"AAAAA"`}, {`"AAAAAB"`, `"AAHHBBB"`}, {`"------"`, `"--X---"`},
		{`"secret"`, `"secret "`}, {`"secret"`, `"\ud800"`}, {`"secret"`, "\x80"},
		{`"rows":[`, `"rows":[],"rows":[`}, {`"rows":[`, `"rounds":1,"rows":[`}, {`"rows":[`, `"rounds":["1"],"rows":[`},
		{row, row + "," + row}, {row, "null"}, {row, ""}, {`]}`, `]}null`},
	} {
		doc := strings.Replace(raw, edit[0], edit[1], 1)
		if doc == raw {
			t.Fatalf("mutation missed %v", edit)
		}
		reject(doc)
	}
	// The same case cannot quietly change the inherited belief or the
	// evidence targets across models.
	for _, edit := range [][2]string{{`"initial":"B"`, `"initial":"A"`}, {`"truth":"A"`, `"truth":"B"`}, {`"final":"B"`, `"final":"A"`}} {
		second := strings.Replace(strings.Replace(row, "secret", "other", 1), edit[0], edit[1], 1)
		reject(`{"models":["secret","other"],"cases":["s"],"rows":[` + row + "," + second + `]}`)
	}
}
