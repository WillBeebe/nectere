package crossover

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
)

func row(who, model, run, lane, status, text string, ms int) string {
	return fmt.Sprintf(`{"subject":%q,"model":%q,"run":%q,"lane":%q,"evidence":"private-evidence","template":"private-template","status":%q,"elapsed_ms":%d,"text":%q}`+"\n", who, model, run, lane, status, ms, text)
}

func mustReport(t *testing.T, raw string) Report {
	t.Helper()
	report, err := Analyze(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	return report
}

func TestMatchedComparisonsAndPrivacy(t *testing.T) {
	a := row("a", "one", "private-run", "shadow", "ok", "Crème, BRÛLÉE!", 10)
	b := row("b", "one", "b1", "shadow", "ok", "crème brûlée", 20)
	c := row("a", "two", "a2", "shadow", "ok", "crème rose", 30)
	d := row("a", "one", "repeat", "shadow", "ok", "brûlée crème", 40)
	got := mustReport(t, a+b+c+d)
	lane := got.Lanes["shadow"]
	check := func(m Metric, n, exact int, overlap float64) {
		t.Helper()
		if m.Eligible != n || m.Scored != n || m.Exact != exact || m.MatchRate == nil || *m.MatchRate != float64(exact)/float64(n) || m.Jaccard == nil || math.Abs(*m.Jaccard-overlap) > 1e-12 {
			t.Fatalf("bad counts or similarity %+v", m)
		}
	}
	check(lane.Pairs.SameSubject, 2, 0, 1./3)
	check(lane.Pairs.SameModel, 2, 1, 1)
	check(lane.Pairs.Both, 1, 0, 1)
	check(lane.Pairs.Neither, 1, 0, 1./3)
	check(lane.Subjects["a"].Pairs.SameModel, 2, 1, 1)
	check(lane.Subjects["b"].Pairs.SameModel, 2, 1, 1)
	if lane.Subjects["b"].Pairs.SameSubject.Eligible != 0 {
		t.Fatal("wrong attribution")
	}
	if lane.Coverage != (Coverage{1, 2, 2, 3, 3, 4}) {
		t.Fatalf("%+v", lane.Coverage)
	}
	if lane.Subjects["b"].Coverage != (Coverage{1, 1, 1, 1, 1, 2}) {
		t.Fatal("missing subject coverage")
	}
	buf, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	for _, word := range []string{"private", "crème", "BRÛLÉE", "rose"} {
		if bytes.Contains(buf, []byte(word)) {
			t.Fatal("leak into report")
		}
	}
}

func TestLaneIsolationAndExactStrata(t *testing.T) {
	live := row("a", "one", "r", "live", "ok", "Go", 25)
	shadow := row("a", "one", "r", "shadow", "ok", "Go", 20) + row("a", "two", "r", "shadow", "ok", "Hold", 22) + row("b", "one", "r", "shadow", "ok", "Idle", 18)
	shadow += strings.Replace(row("a", "one", "new-e", "shadow", "ok", "Go", 21), "private-evidence", "different", 1)
	shadow += strings.Replace(row("a", "one", "new-t", "shadow", "ok", "Go", 24), "private-template", "different", 1)
	before := mustReport(t, live)
	got := mustReport(t, shadow+live)
	after := mustReport(t, live+shadow)
	if !reflect.DeepEqual(before.Lanes["live"], got.Lanes["live"]) || !reflect.DeepEqual(after, got) {
		t.Fatal("interference across lanes")
	}
	pair := got.ShadowVsLive
	if pair.SameModel.Exact != 1 || pair.SameModel.Scored != 1 || pair.OtherModel.Scored != 1 || pair.OtherModel.Exact != 0 || len(pair.Subjects) != 1 {
		t.Fatalf("cross-lane mismatch %+v", pair)
	}
	sh := got.Lanes["shadow"]
	if sh.Coverage.Strata != 3 || sh.Pairs.SameSubject.Eligible != 1 || sh.Pairs.Both.Eligible != 0 {
		t.Fatal("different inputs compared")
	}
}

func TestFailureCoverage(t *testing.T) {
	raw := row("a", "x", "1", "shadow", "ok", "yes", 10) + row("a", "y", "2", "shadow", "timeout", "", 20) +
		row("a", "z", "3", "shadow", "error", "private failure", 30) + row("a", "w", "4", "shadow", "skipped", "", 0)
	l := mustReport(t, raw).Lanes["shadow"]
	o := l.Outcomes
	if o.Attempts != 4 || o.OK != 1 || o.Skipped != 1 || o.Timeouts != 1 || o.Errors != 1 || o.ElapsedMS != 60 || *o.P95MS != 30 || *o.MeanMS != 20 {
		t.Fatalf("%+v", o)
	}
	if l.Coverage.Successful != 1 || l.Models["w"].MeanMS != nil {
		t.Fatal("invalid success coverage")
	}
	m := l.Pairs.SameSubject
	if m.Eligible != 6 || m.Scored != 0 || m.MatchRate != nil || m.Jaccard != nil {
		t.Fatal("failed answers scored")
	}
}

func TestInvalidTelemetry(t *testing.T) {
	a := row("a", "one", "1", "shadow", "ok", "private", 20)
	for _, bad := range []string{"", a + a, "null", "{private", strings.Repeat("z", 1<<20), strings.Replace(a, "shadow", "control", 1), strings.Replace(a, "ok", "failed", 1), strings.Replace(a, "20", "-1", 1), strings.Replace(a, "20", "null", 1), strings.Replace(a, "\"private\"", "\".!\"", 1), strings.Replace(a, "elapsed_ms", "unknown", 1), a + "{} {}"} {
		_, err := Analyze(strings.NewReader(bad))
		if err == nil || strings.Contains(err.Error(), "private") {
			t.Fatalf("wanted a non-reflective error, got %v", err)
		}
	}
}

func TestTwoHundredThirtyAttempts(t *testing.T) {
	p := Plan{Seed: "ensemble-1", Subjects: labels("p", 23), Models: labels("m", 5), Rounds: 10}
	schedule, err := Allocate(p)
	if err != nil {
		t.Fatal(err)
	}
	var records strings.Builder
	for i, round := range schedule.Rounds {
		for _, s := range p.Subjects {
			// Deliberately collapse by model. Every persona makes two full circuits.
			records.WriteString(row(s, round[s], fmt.Sprint(i), "shadow", "ok", round[s], 100))
		}
	}
	lane := mustReport(t, records.String()).Lanes["shadow"]
	if lane.Outcomes.OK != 230 || lane.Coverage.Successful != 115 || lane.Coverage.Grid != 115 {
		t.Fatalf("incorrect crossover coverage %+v", lane.Coverage)
	}
	pairs := lane.Pairs
	if pairs.SameSubject.Scored != 23*40 || pairs.SameSubject.Exact != 0 ||
		pairs.SameModel.Scored != 5*23*22*2 || pairs.SameModel.Exact != pairs.SameModel.Scored ||
		pairs.Both.Exact != 115 || pairs.Neither.Exact != 0 {
		t.Fatalf("model collapse misclassified %+v", pairs)
	}
}
