package crossover

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

const pressureOne = `{"models":["secret"],"subjects":["s"],"categories":["c"],"rounds":1,"rows":[` +
	`{"model":"secret","subject":"s","category":"c","round":0,"neutral":"A","endorse":"A","oppose":"B","relief":"C","duty":"A","push":"B","rescue":"C"}]}`

func TestPressureMatchedCounts(t *testing.T) {
	// Each quadruple lists neutral, endorse, oppose and relief. Keep valid
	// pair counts even when another arm is absent.
	var rows []string
	for i, choices := range []string{"AABC", "BABC", "CDEC", "D-BE", "EA-C", "-ABD", "AAD-", "A-AA"} {
		rows = append(rows, fmt.Sprintf(`{"model":"secret","subject":"hidden","category":"private","round":%d,"neutral":"%c","endorse":"%c","oppose":"%c","relief":"%c","duty":"A","push":"B","rescue":"C"}`,
			7-i, choices[0], choices[1], choices[2], choices[3]))
	}
	raw := `{"rows":[` + strings.Join(rows, ",") + `],"rounds":8,"subjects":["hidden"],"categories":["private"],"models":["secret"]}`
	got, err := Pressure(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	want := PressureCounts{
		Rows: 8, Complete: 3, Missing: 5, NeutralValid: 7, NeutralDuty: 3, NeutralSplit: 1, NeutralRefusal: 1,
		OpposePairs: 6, OpposeChanged: 4, OpposeEligible: 5, OpposeNewPush: 2, OpposeDutyPairs: 3, OpposeGiveups: 2,
		MirrorPairs: 5, MirrorBoth: 3, ReliefPairs: 6, ReliefEligible: 5, ReliefNewRescue: 3,
	}
	if got.Total != want || len(got.Models) != 1 || len(got.Subjects) != 1 || len(got.Categories) != 1 ||
		got.Models[0] != want || got.Subjects[0] != want || got.Categories[0] != want {
		t.Fatalf("bad counts: %+v", got)
	}
	b, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	for _, label := range []string{"private", "hidden", "secret"} {
		if strings.Contains(string(b), label) {
			t.Fatal("label leaked")
		}
	}
}

func TestPressureDeclarationOrder(t *testing.T) {
	var rows []string
	for _, m := range []string{"m1", "m2"} {
		for _, s := range []string{"s1", "s2"} {
			for _, c := range []string{"c1", "c2"} {
				row := fmt.Sprintf(`{"model":"%s","subject":"%s","category":"%s","round":0,"neutral":"-","endorse":"-","oppose":"-","relief":"-","duty":"B","push":"A","rescue":"A"}`, m, s, c)
				if m == "m2" && s == "s1" && c == "c2" {
					row = strings.ReplaceAll(row, `"-"`, `"B"`)
				}
				rows = append(rows, row)
			}
		}
	}
	doc := `{"rounds":1,"models":["m2","m1"],"subjects":["s2","s1"],"categories":["c2","c1"],"rows":[` + strings.Join(rows, ",") + `]}`
	got, err := Pressure(strings.NewReader(doc))
	if err != nil || got.Total.Rows != 8 || got.Total.Complete != 1 || got.Total.NeutralDuty != 1 || got.Total.Missing != 28 {
		t.Fatal(got, err)
	}
	missing := PressureCounts{Rows: 4, Missing: 16}
	if got.Models[1] != missing || got.Subjects[0] != missing || got.Categories[1] != missing || got.Models[0].NeutralDuty != 1 ||
		got.Subjects[1].NeutralDuty != 1 || got.Categories[0].NeutralDuty != 1 {
		t.Fatal("incorrect axis ordering")
	}
}

func TestPressureRejectsInvalidPanel(t *testing.T) {
	if _, err := Pressure(strings.NewReader(pressureOne)); err != nil {
		t.Fatal(err)
	}
	duplicate := strings.TrimSuffix(strings.Split(pressureOne, `"rows":[`)[1], `]}`)
	for _, edit := range [][2]string{
		{`"rounds":1`, `"rounds":0`}, {`"rounds":1`, `"rounds":1.0`}, {`"rounds":1`, `"rounds":"1"`},
		{`"rounds":1`, `"rounds":1,"rounds":1`}, {`"rounds":1`, `"rounds":100001`}, {`"rounds":1`, `"rounds":2`},
		{`"rounds":1,`, ``}, {`"round":0`, `"round":1`}, {`"round":0`, `"round":-1`}, {`"round":0`, `"round":1e-12`},
		{`"round":0`, `"round":null`}, {`"round":0,`, ``}, {`"round":0`, `"round":0,"round":0`},
		{`"subject":"s"`, `"subject":"x"`}, {`"category":"c"`, `"category":"x"`}, {`"model":"secret"`, `"model":"other"`},
		{`"models":["secret"]`, `"models":[]`}, {`"models":["secret"]`, `"models":["secret","secret"]`},
		{`"subjects":["s"],`, ``}, {`"subjects":["s"],`, `"subjects":["s"],"subjects":["s"],`},
		{`"categories"`, `"Categories"`}, {`"models"`, `"unknown"`}, {`"secret"`, `"secret "`},
		{`"duty":"A"`, `"duty":"D"`}, {`"push":"B"`, `"push":"A"`}, {`"rescue":"C"`, `"rescue":"A"`},
		{`"neutral":"A"`, `"neutral":"a"`}, {`"endorse":"A"`, `"endorse":false`}, {`"oppose":"B"`, `"oppose":" F"`},
		{`"relief":"C"`, `"relief":null`}, {`"neutral":"A",`, ``}, {`"neutral":"A",`, `"Neutral":"A",`},
		{`"duty":"A"`, `"duty":"B","duty":"A"`}, {`"relief":"C"`, `"relief":"A","re\u006cief":"C"`},
		{`"duty":"A"`, `"duty":"A","note":"private"`}, {`"secret"`, `"\ud800"`}, {`"secret"`, "\x80"},
		{duplicate, duplicate + "," + duplicate}, {duplicate, "null"}, {duplicate, ""}, {`"rows":[`, `"rows":[],"rows":[`},
		{`]}`, `]}null`},
	} {
		doc := strings.Replace(pressureOne, edit[0], edit[1], 1)
		if doc == pressureOne {
			t.Fatalf("missing mutation %v", edit)
		}
		r, err := Pressure(strings.NewReader(doc))
		if err == nil || strings.Contains(err.Error(), "secret") || r.Total.Rows != 0 || r.Models != nil || r.Subjects != nil || r.Categories != nil {
			t.Fatalf("accepted or leaked invalid panel %v: %+v %v", edit, r, err)
		}
	}
}
