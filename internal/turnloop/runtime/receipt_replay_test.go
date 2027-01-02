package runtime

import (
	"database/sql"
	"encoding/json"
	"net/url"
	"os"
	"sort"
	"testing"
	"time"

	c "github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	_ "modernc.org/sqlite"
)

// TestReplayReceiptAdvice feeds immutable snapshots and a chronological stream
// of terminal outcomes through the same observer used by the host. Only
// aggregate counts leave the test. The recovery arm is a negative control.
func TestReplayReceiptAdvice(t *testing.T) {
	path := os.Getenv("DECISION_REPLAY_DB")
	if path == "" {
		t.Skip("set DECISION_REPLAY_DB for private replay")
	}
	u := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(`select d.snapshot_json,d.batch_json,a.action_json,a.updated_at_ns,a.status,a.reason
 from decisions d join action_outbox a using(decision_id)
 where d.policy_version='cogitamus-deliberative/v1' and d.seq_order between 1045 and 1093
 order by d.seq_order,a.seq_order`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	type event struct {
		at      time.Time
		d       CommittedDecision
		a       c.Action
		result  c.ActionResult
		outcome bool
	}
	var events []event
	seen := map[string]bool{}
	for rows.Next() {
		var s, b, a []byte
		var ns int64
		var e event
		if err = rows.Scan(&s, &b, &a, &ns, &e.result.Status, &e.result.Reason); err != nil {
			t.Fatal(err)
		}
		if err = json.Unmarshal(s, &e.d.Snapshot); err != nil {
			t.Fatal(err)
		}
		if err = json.Unmarshal(b, &e.d.Batch); err != nil {
			t.Fatal(err)
		}
		if err = json.Unmarshal(a, &e.a); err != nil {
			t.Fatal(err)
		}
		e.d.DecisionID = e.d.Batch.DecisionID
		e.at = e.d.Snapshot.ObservedAt
		if !seen[e.d.DecisionID] {
			events = append(events, e)
			seen[e.d.DecisionID] = true
		}
		e.at = time.Unix(0, ns)
		e.outcome = true
		if !e.at.After(e.d.Snapshot.ObservedAt) {
			t.Fatal("invalid receipt ordering")
		}
		events = append(events, e)
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(events) == 0 {
		t.Fatal("no observations")
	}
	sort.SliceStable(events, func(i, j int) bool {
		if events[i].at.Equal(events[j].at) {
			return !events[i].outcome && events[j].outcome
		}
		return events[i].at.Before(events[j].at)
	})
	reports := map[string]ReceiptAdviceStats{}
	for _, mode := range []string{"observed", "synthetic_every_third_unknown_applies", "synthetic_all_unknowns_apply"} {
		var r receiptAdvice
		count := 0
		for _, e := range events {
			if !e.outcome {
				r.observe(e.d)
				continue
			}
			if e.result.Reason == c.ReasonUnknownResult {
				count++
				if mode == "synthetic_all_unknowns_apply" || mode == "synthetic_every_third_unknown_applies" && count%3 == 0 {
					e.result.Status = c.ApplyApplied
					e.result.Reason = c.ReasonOK
				}
			}
			r.record(e.d, e.a, e.result, e.at)
		}
		reports[mode] = r.snapshot()
	}
	if reports["synthetic_all_unknowns_apply"].Reconcile != 0 {
		t.Fatal("invented ambiguity")
	}
	raw, err := json.MarshalIndent(reports, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	t.Log(string(raw))
	if out := os.Getenv("RECEIPT_REPORT"); out != "" {
		if err = os.WriteFile(out, append(raw, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
	}
}
