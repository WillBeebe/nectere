package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"net/url"
	"os"
	"reflect"
	"testing"
	"time"
)

// TestDepth runs the real one- and two-pass evaluators on the same snapshot.
// No live eligibility calls, journal writes, providers or dispatches.
func TestDepth(t *testing.T) {
	path := os.Getenv("DECISION_REPLAY_DB")
	if path == "" {
		t.Skip("set DECISION_REPLAY_DB for private replay")
	}
	u := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", u.String())
	check(err)
	defer db.Close()
	q, err := db.Query(`select snapshot_json,batch_json from decisions where policy_version='cogitamus-deliberative/v1' and seq_order between 1045 and 1093 order by seq_order`)
	check(err)
	defer q.Close()
	var snaps []contract.DecisionSnapshot
	var recorded []contract.DecisionBatch
	for q.Next() {
		var x, y []byte
		check(q.Scan(&x, &y))
		var s contract.DecisionSnapshot
		var b contract.DecisionBatch
		check(json.Unmarshal(x, &s))
		check(json.Unmarshal(y, &b))
		snaps = append(snaps, s)
		recorded = append(recorded, b)
	}
	check(q.Err())
	if len(snaps) == 0 {
		t.Fatal("no snapshots")
	}
	var result struct {
		Snapshots, SecondPasses, ChangedActions, ChangedDispositions, MatchesRecordedActions int
		OnePassNS, TwoPassNS                                                                 int64
	}
	result.Snapshots = len(snaps)
	// Fresh indexes. Alternate order to reduce warm-cache bias.
	ctx := context.Background()
	for rep := 0; rep < 11; rep++ {
		var batches [2][]contract.DecisionBatch
		var ns [2]int64
		for i := 0; i < 2; i++ {
			idx := (i + rep) % 2
			ev := collective.NewDeliberativeEvaluator(collective.DeliberativeConfig{MaxDepth: idx + 1})
			for _, s := range snaps {
				start := time.Now()
				b, err := ev.Evaluate(ctx, s)
				ns[idx] += time.Since(start).Nanoseconds()
				if err != nil {
					t.Fatal(err)
				}
				if err = b.Validate(); err != nil {
					t.Fatal(err)
				}
				batches[idx] = append(batches[idx], b)
			}
		}
		if rep == 0 {
			for i, b := range batches[1] {
				a := batches[0][i]
				if b.Deliberation.Depth > 1 {
					result.SecondPasses++
				}
				if !reflect.DeepEqual(a.Dispositions, b.Dispositions) {
					result.ChangedDispositions++
				}
				if !sameActions(a.Actions, b.Actions) {
					result.ChangedActions++
				}
				if sameActions(b.Actions, recorded[i].Actions) {
					result.MatchesRecordedActions++
				}
			}
		} else {
			result.OnePassNS += ns[0]
			result.TwoPassNS += ns[1]
		}
	}
	result.OnePassNS /= int64(10 * len(snaps))
	result.TwoPassNS /= int64(10 * len(snaps))
	raw, err := json.MarshalIndent(result, "", "  ")
	check(err)
	t.Log(string(raw))
	if f := os.Getenv("DEPTH_REPORT"); f != "" {
		check(os.WriteFile(f, append(raw, '\n'), 0600))
	}
}

func sameActions(a, b []contract.Action) bool {
	if len(a) != len(b) {
		return false
	}
	for i, x := range a {
		y := b[i]
		x.ActionID, y.ActionID = "", ""
		x.Reason, y.Reason = "", ""
		x.EvidenceRefs, y.EvidenceRefs = nil, nil
		if !reflect.DeepEqual(x, y) {
			return false
		}
	}
	return true
}
