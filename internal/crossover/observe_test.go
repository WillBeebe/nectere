package crossover

import (
	"bytes"
	"strings"
	"testing"
)

func TestObserveUsesResolvedRouteAndFinalText(t *testing.T) {
	src := `{"run_id":"studio","nodes":{"a":{"model_requested":"wanted","model_label":"actual","status":"completed","started_at":"2026-03-01T01:02:03Z","finished_at":"2026-03-01T01:02:04.23Z","conversation_id":"private","output":"hello"},"b":{"model_enum":"second","status":"skipped","output":"private"}}}`
	for _, input := range []string{src, `{"run":` + src + `}`} {
		var out bytes.Buffer
		if err := Observe(strings.NewReader(input), &out, "shadow", "e", "t"); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(out.String(), "private") || strings.Contains(out.String(), "wanted") {
			t.Fatal("leaked metadata")
		}
		report, err := Analyze(&out)
		if err != nil {
			t.Fatal(err)
		}
		lane := report.Lanes["shadow"]
		if lane.Models["actual"].ElapsedMS != 1230 || lane.Outcomes.OK != 1 || lane.Outcomes.Skipped != 1 {
			t.Fatal("wrong observation")
		}
	}
}
func TestObserveRejectsIncompleteBatch(t *testing.T) {
	for _, bad := range []string{`{"model_requested":"x","status":"skipped"}`, `{"model_label":"x","status":"running"}`, `{"model_label":"x","status":"completed","output":"oops"}`} {
		var out bytes.Buffer
		in := `{"run_id":"r","nodes":{"a":{"model_label":"x","status":"skipped"},"b":` + bad + `}}`
		if err := Observe(strings.NewReader(in), &out, "live", "e", "t"); err == nil || out.Len() != 0 {
			t.Fatal("partial or invalid observation accepted")
		}
	}
}
