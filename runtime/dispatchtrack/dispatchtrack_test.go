package dispatchtrack_test

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	d "github.com/WillBeebe/nectere/runtime/dispatchtrack"
)

var start = time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)

func TestReferenceContract(t *testing.T) {
	const want = "2e0a3cecb553b9bb61cef4cbbb3fc0b7a7fd25f8d3547cbd82c0d6f86fc65433"
	if d.ID("abc", "ø") != want || d.ID("ab", "cø") == want {
		t.Fatal("identifier bytes changed")
	}
	if !d.ValidID(want) || d.ValidID(strings.ToUpper(want)) || d.ValidID(want[:63]) {
		t.Fatal("invalid identifier handling")
	}
	lines := []string{d.Ref(want, 2), d.Ref(want, 0), d.Ref(d.ID("other"), 3), "quoted " + d.Ref(d.ID("third"), 1)}
	if got := d.References(strings.Join(lines, "\n")); !reflect.DeepEqual(got, map[string]int{want: 2}) {
		t.Fatal(got)
	}
	r := d.Receipt{ID: want, Attempt: 1, Status: "done", Evidence: "ok", At: start, Session: "s"}
	raw, err := json.Marshal(r)
	if err != nil || string(raw) != `{"id":"`+want+`","attempt":1,"status":"done","evidence":"ok","at":"2025-01-02T03:04:05Z","session":"s"}` || r.Filename() != want+"-1.json" {
		t.Fatal(string(raw), err)
	}
}

func TestNewWork(t *testing.T) {
	req := d.Request{Seat: "node", WakeKey: "event", RequiredReceiptID: "invalid", Body: "verify", Timeout: -1}
	w := d.NewWork(req, start)
	if w.ID != d.ID(req.Seat, req.WakeKey) || w.Timeout != 16*time.Hour || w.Deadline != start.Add(w.Timeout) || w.Status != "pending" || w.Dispatch() != "verify\nDISPATCH_REF: "+w.ID+":0" {
		t.Fatal(w)
	}
	req.RequiredReceiptID = d.ID("bound")
	req.Priority = "now"
	if w = d.NewWork(req, start); w.ID != req.RequiredReceiptID || w.Timeout != 4*time.Hour {
		t.Fatal(w)
	}
	req.Timeout = time.Minute
	if d.NewWork(req, start).Timeout != time.Minute {
		t.Fatal("short timeout extended")
	}
}

func TestReceiptBinding(t *testing.T) {
	w := d.NewWork(d.Request{Seat: "source", WakeKey: "one"}, start)
	ok := d.Receipt{ID: w.ID, Status: "done", At: start.Add(time.Minute), Evidence: "sample", Session: "s"}
	if !ok.Matches(w, start) {
		t.Fatal("allowed clock skew rejected")
	}
	for _, alter := range []func(*d.Receipt){
		func(r *d.Receipt) { r.Session = "" },
		func(r *d.Receipt) { r.ID = d.ID("other") },
		func(r *d.Receipt) { r.Status = "unknown" },
		func(r *d.Receipt) { r.Evidence = " " },
		func(r *d.Receipt) { r.Evidence = strings.Repeat("x", 2001) },
		func(r *d.Receipt) { r.Attempt++ },
		func(r *d.Receipt) { r.At = start.Add(-time.Nanosecond) },
		func(r *d.Receipt) { r.At = r.At.Add(time.Nanosecond) },
	} {
		r := ok
		alter(&r)
		n, e, f := d.Advance(w, &r, nil, start)
		if r.Matches(w, start) || n != w || e != nil || f != nil {
			t.Fatal(r)
		}
	}
}

func TestBoundedRetriesAndLateCompletion(t *testing.T) {
	w := d.NewWork(d.Request{WakeKey: "entry", Priority: "now", Body: "count events", Family: "counter"}, start)
	r := d.Receipt{ID: w.ID, Status: "running", Evidence: "started", Session: "s", At: start}
	n, e, f := d.Advance(w, &r, nil, start.Add(time.Hour))
	if n.Status != "running" || n.Deadline != w.Deadline || e != nil || f != nil {
		t.Fatal(n, e, f)
	}
	for i := 0; i < 3; i++ {
		before := n
		n, e, f = d.Advance(before, nil, nil, before.Deadline)
		if len(e) != 1 || f == nil || f.ID != d.ID(n.ID, fmt.Sprint(i)) || f.Reason != "completion_timeout" || f.Family != "counter:completion_timeout" {
			t.Fatal(n, e, f)
		}
		if i < 2 {
			if n.Attempt != i+1 || n.Terminal() || n.Status != "pending" || n.Deadline != before.Deadline.Add(w.Timeout) || e[0].ID != d.ID(w.ID, fmt.Sprint(i+1), "retry") || !strings.HasSuffix(e[0].Body, n.Dispatch()) || e[0].Priority != "now" {
				t.Fatal(n, e)
			}
		} else if !n.Terminal() || n.Status != "escalated" || e[0].ID != d.ID(w.ID, "escalated") || e[0].Priority != "" {
			t.Fatal(n, e)
		}
		replay, e2, f2 := d.Advance(n, nil, nil, before.Deadline)
		if replay != n || e2 != nil || f2 != nil {
			t.Fatal("replay repeated an effect")
		}
	}
	r.Attempt = n.Attempt
	r.Status = "done"
	r.At = n.Deadline
	r.Evidence = "count checked"
	n, e, f = d.Advance(n, &r, nil, r.At)
	if n.Status != "done" || e != nil || f != nil {
		t.Fatal(n, e, f)
	}
	if done, _, _ := d.Advance(n, nil, nil, r.At.Add(time.Hour)); done != n {
		t.Fatal(done)
	}
}

func TestFaultRecovery(t *testing.T) {
	w := d.NewWork(d.Request{FaultKind: "meter", FaultSubject: "inlet"}, start)
	r := d.Receipt{ID: w.ID, Status: "done", Evidence: "reset", At: start, Session: "test"}
	verify, _, _ := d.Advance(w, &r, nil, start)
	if verify.Status != "verifying" || verify.VerifyAfter != start.Add(d.RecoveryGrace) {
		t.Fatal(verify)
	}
	for reason, observations := range map[string][]d.Observation{
		"recovery_unobserved": {{Kind: "meter", Subject: "other", Severity: "info"}},
		"recovery_failed":     {{Kind: "meter", Subject: "inlet", Severity: "unknown"}},
	} {
		n, _, f := d.Advance(verify, &r, observations, verify.VerifyAfter)
		if f == nil || f.Reason != reason || n.Attempt != 1 {
			t.Fatal(n, f)
		}
	}
	healthy := []d.Observation{{Kind: "meter", Subject: "inlet", Severity: "info"}}
	v, _, _ := d.Advance(verify, &r, healthy, start)
	v, _, _ = d.Advance(v, nil, nil, start.Add(time.Minute))
	if !v.HealthySince.IsZero() {
		t.Fatal("missing evidence preserved a streak")
	}
	v, _, _ = d.Advance(v, &r, healthy, start.Add(2*time.Minute))
	check := v.HealthySince.Add(d.RecoverySpacing)
	v, _, _ = d.Advance(v, &r, healthy, check.Add(-time.Nanosecond))
	if v.Status != "verifying" || v.VerifyAfter != verify.VerifyAfter {
		t.Fatal(v)
	}
	v, _, _ = d.Advance(v, &r, healthy, check)
	if v.Status != "recovered" {
		t.Fatal(v)
	}
	r.Status = "blocked"
	v, e, f := d.Advance(w, &r, nil, start)
	if v.Attempt != 1 || f == nil || f.Reason != "blocked" || len(e) != 1 {
		t.Fatal(v, e, f)
	}
}

func TestProposalWindowAndSnapshot(t *testing.T) {
	var fs []d.Failure
	for i := 7; i >= 0; i-- {
		id := fmt.Sprint(i)
		fs = append(fs, d.Failure{ID: id, WorkID: id, Reason: "delay", Family: "work:delay", Evidence: strings.Repeat("x", 501), At: start.Add(time.Duration(i) * time.Hour)})
	}
	if len(d.Proposals([]d.Failure{fs[0], fs[1], fs[1]}, nil, start.Add(8*time.Hour))) != 0 {
		t.Fatal("counted the same attempt twice")
	}
	ps := d.Proposals(fs, nil, start.Add(8*time.Hour))
	if len(ps) != 1 || strings.Count(ps[0].Evidence, "…") != 6 || !strings.HasPrefix(ps[0].Evidence, "- dispatch=2 ") {
		t.Fatal(ps)
	}
	if len(d.Proposals(fs, ps, start.Add(14*24*time.Hour))) != 0 || len(d.Proposals(fs, nil, start.Add(d.LearningWindow+8*time.Hour))) != 0 {
		t.Fatal("stale proposal")
	}
	works := []d.Work{{Status: "escalated", Deadline: start.Add(time.Hour)}, {Status: "done"}, {Status: "recovered"}, {Status: "pending", Deadline: start}}
	for i := 0; i < 22; i++ {
		ps = append(ps, d.Proposal{Created: start.Add(time.Duration(i) * 24 * time.Hour)})
	}
	view := d.NewSnapshot(works, ps)
	if len(view.Open) != 2 || view.Open[0].Status != "pending" || view.Open[1].Status != "escalated" || len(view.Proposals) != 20 || view.Proposals[0] != ps[22] || ps[0].ID == "" || works[0].Status != "escalated" {
		t.Fatal(view)
	}
}
