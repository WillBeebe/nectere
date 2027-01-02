package runtime

import (
	c "github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"testing"
	"time"
)

func adviceFixture() (CommittedDecision, c.Action, c.ActionResult) {
	a := c.Action{ActionID: "a", Kind: c.ActionTaperModel}
	d := CommittedDecision{DecisionID: "d", Snapshot: c.DecisionSnapshot{SwarmID: "s", PlanHead: "p", WorkforceRev: 1, ObservedAt: time.Unix(100, 0)}, Batch: c.DecisionBatch{Actions: []c.Action{a}}}
	return d, a, c.ActionResult{Status: c.ApplyRejected, Reason: c.ReasonUnknownResult}
}
func TestReceiptAdviceScope(t *testing.T) {
	var r receiptAdvice
	d, a, result := adviceFixture()
	then := d.Snapshot.ObservedAt.Add(time.Second)
	r.observe(d)
	r.record(d, a, result, then)
	d.Snapshot.ObservedAt = then
	r.observe(d)
	d.Snapshot.ObservedAt = then.Add(time.Second)
	d.DecisionID = "other"
	r.observe(d)
	r.record(d, a, c.ActionResult{Status: c.ApplyApplied}, then.Add(2*time.Second))
	d.Snapshot.ObservedAt = then.Add(3 * time.Second)
	r.observe(d)
	st := r.snapshot()
	if st.Reconcile != 1 || st.FlaggedApplied != 1 || st.Actions != 4 || st.Lookups != 6 {
		t.Fatalf("%+v", st)
	}
	result.Reason = c.ReasonPinProtected
	r.record(d, a, result, then.Add(4*time.Second))
	d.Snapshot.ObservedAt = then.Add(5 * time.Second)
	d.Snapshot.WorkforceRev++
	r.observe(d)
	d.Snapshot.SwarmID = "another"
	r.observe(d)
	d.Snapshot.SwarmID = "s"
	d.Snapshot.ObservedAt = then.Add(35 * time.Second)
	r.observe(d)
	st = r.snapshot()
	if st.ChangedScope != 1 || st.Recheck != 0 || st.Reconcile != 1 {
		t.Fatalf("%+v", st)
	}
}

func BenchmarkReceiptAdvice(b *testing.B) {
	var r receiptAdvice
	d, a, result := adviceFixture()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		r.observe(d)
		r.record(d, a, result, d.Snapshot.ObservedAt.Add(time.Millisecond))
		d.Snapshot.ObservedAt = d.Snapshot.ObservedAt.Add(2 * time.Millisecond)
	}
}
