// Command decisiondag scores advisory routes against already persisted receipts.
// It has no dispatcher and never writes to the source database.
package main

import (
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"time"

	c "github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	_ "modernc.org/sqlite"
)

type scope struct {
	Swarm, Plan, Intent string
	Rev                 uint64
}
type proposal struct {
	Key   scope
	At    int64
	Depth int
}
type receipt struct {
	At             int64
	Status, Reason string
}
type row struct {
	Kind string
	P    proposal
	R    receipt
}
type counts struct {
	Checked, Flagged, Applied, Pin, Unknown, Stale, Other int
	Roots                                                 map[string]int `json:"-"`
	RootsFlagged                                          int
	Routes                                                map[string]int
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func read(path string, lo, hi int) ([]row, map[string]int) {
	path, err := filepath.Abs(path)
	check(err)
	u := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", u.String())
	check(err)
	defer db.Close()
	rs, err := db.Query(`select d.snapshot_json,d.batch_json,a.action_json,a.updated_at_ns,a.status,a.reason
 from decisions d left join action_outbox a using(decision_id)
 where d.policy_version='cogitamus-deliberative/v1'
 and d.seq_order between ? and ? order by d.seq_order,a.seq_order`, lo, hi)
	check(err)
	defer rs.Close()
	var rows []row
	totals := map[string]int{}
	seen, roots := map[string]bool{}, map[string]bool{}
	for rs.Next() {
		var rawS, rawB, rawA []byte
		var t sql.NullInt64
		var status, reason sql.NullString
		check(rs.Scan(&rawS, &rawB, &rawA, &t, &status, &reason))
		var s c.DecisionSnapshot
		var b c.DecisionBatch
		check(json.Unmarshal(rawS, &s))
		check(json.Unmarshal(rawB, &b))
		if b.Deliberation == nil || s.ObservedAt.IsZero() || b.SnapshotID != s.SnapshotID || b.SwarmID != s.SwarmID {
			panic("missing or inconsistent snapshot")
		}
		if !seen[b.DecisionID] {
			seen[b.DecisionID] = true
			roots[s.RootSwarmID] = true
			totals[fmt.Sprintf("depth_%d", b.Deliberation.Depth)]++
			totals["proposed"] += len(b.Actions)
		}
		if rawA == nil {
			continue
		}
		var a c.Action
		check(json.Unmarshal(rawA, &a))
		check(a.Validate())
		totals[string(a.Kind)+"/"+status.String]++
		intent, err := json.Marshal([]any{a.Kind, a.Subject, a.Params, a.AuthorityMode})
		check(err)
		key := scope{s.SwarmID, s.PlanHead, string(intent), s.WorkforceRev}
		rows = append(rows, row{string(a.Kind), proposal{key, s.ObservedAt.UnixNano(), b.Deliberation.Depth}, receipt{t.Int64, status.String, reason.String}})
		totals[status.String+"/"+reason.String]++
	}
	check(rs.Err())
	totals["roots"] = len(roots)
	totals["outbox"] = len(rows)
	if len(rows) == 0 || len(rows) != totals["proposed"] {
		panic("empty or incomplete outbox")
	}
	return rows, totals
}

// A recent receipt can justify a question, never a refusal or a retry.
func route(p proposal, prior receipt, linear bool) string {
	if linear && p.Depth < 2 {
		return ""
	}
	age := p.At - prior.At
	if prior.At <= 0 || age <= 0 || age > int64(30*time.Second) || prior.Status != "rejected" {
		return ""
	}
	switch prior.Reason {
	case "pin_protected":
		return "check_current_eligibility"
	case "unknown_result":
		return "reconcile_delivery"
	}
	return ""
}
func score(rows []row, linear, strict bool) counts {
	out := counts{Roots: map[string]int{}, Routes: map[string]int{}}
	// Project receipts into an event stream. Only completed, strictly earlier
	// events are visible to the router, even when dispatch finished out of order.
	events := append([]row(nil), rows...)
	sort.SliceStable(events, func(i, j int) bool { return events[i].R.At < events[j].R.At })
	rows = append([]row(nil), rows...)
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].P.At < rows[j].P.At })
	last := map[scope]receipt{}
	key := func(s scope) scope {
		if !strict {
			s.Plan = ""
			s.Rev = 0
		}
		return s
	}
	for _, r := range rows {
		for len(events) > 0 && events[0].R.At < r.P.At {
			e := events[0]
			events = events[1:]
			if e.R.At > e.P.At {
				last[key(e.P.Key)] = e.R
			}
		}
		if !linear || r.P.Depth == 2 {
			out.Checked++
		}
		branch := route(r.P, last[key(r.P.Key)], linear)
		if branch == "" {
			continue
		}
		out.Routes[branch]++
		out.Flagged++
		out.Roots[r.P.Key.Swarm]++
		switch {
		case r.R.Status == "applied":
			out.Applied++
		case r.R.Status == "stale":
			out.Stale++
		case r.R.Reason == "pin_protected":
			out.Pin++
		case r.R.Reason == "unknown_result":
			out.Unknown++
		default:
			out.Other++
		}
	}
	out.RootsFlagged = len(out.Roots)
	return out
}
func main() {
	lo := flag.Int("first", 1, "first decision sequence, inclusive")
	hi := flag.Int("last", 1<<60, "last decision sequence, inclusive")
	flag.Parse()
	if flag.NArg() != 1 {
		panic("usage: decisiondag [-first N -last N] PATH_TO_TURNLOOP_SQLITE")
	}
	rows, totals := read(flag.Arg(0), *lo, *hi)
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	check(enc.Encode(map[string]any{"recorded": totals, "after_second_pass": score(rows, true, true), "independent_branch": score(rows, false, true), "relaxed_scope_control": score(rows, false, false)}))
}
