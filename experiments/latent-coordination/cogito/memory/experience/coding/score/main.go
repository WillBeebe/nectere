// Score closed pairs against their actual claim events and test receipts.
package main

import (
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	_ "modernc.org/sqlite"
)

type root struct {
	Key, Arm string
	Started  time.Time
	Samples  int
	Members  map[string]experience.Outcome
}
type obs struct {
	FinalSpecificationDefect                                                           bool              `json:",omitempty"`
	AdaptiveDecision                                                                   *adaptiveDecision `json:",omitempty"`
	ReworkDecision                                                                     *decision         `json:",omitempty"`
	Pair                                                                               int
	Case, Arm                                                                          string
	Prior                                                                              int
	Completed, FirstPass                                                               bool
	Reworks, InfraRetries, Generations, EffortRequests, Lowered, Switches, FailedTests int
	SignedChecks                                                                       int
	Wall, FirstReport, Worker, Review                                                  float64
	Predicted                                                                          [3]float64
	RollingBrier, FrozenBrier                                                          float64
}

type adaptiveDecision struct {
	Lane                                  string
	Checks, RiskPPM, FourBPS, AdaptiveBPS int
	Mode                                  string
}

// Optional first-claim receipt for the subsequent rework campaign.
type decision struct {
	Version             string
	BasisPoints         int
	Flag, Check, Effort bool
}
type summary struct {
	N, Completed, FirstPass, Reworks, FailedTests, EffortRequests                            int
	MeanSeconds, WorkerSeconds, MedianSeconds, FirstReportSeconds, RollingBrier, FrozenBrier float64
}
type summaryPair struct {
	Forecast, Assist                            summary
	Matched, Wins                               int
	CappedDifferenceSeconds                     float64
	ReductionPct, WorkerReductionPct            float64
	DifferenceSeconds, PairedLower, PairedUpper float64
}

func check(e error) {
	if e != nil {
		panic(e)
	}
}
func require(ok bool, msg string) {
	if !ok {
		panic(msg)
	}
}
func read(p string, v any)                   { b, e := os.ReadFile(p); check(e); check(json.Unmarshal(b, v)) }
func brier(p [3]float64, actual int) float64 { p[actual]--; return p[0]*p[0] + p[1]*p[1] + p[2]*p[2] }
func record(n int, r root, frozen *[3]float64, verify bool) obs {
	var meta struct{ ID, Task string }
	dir := fmt.Sprintf("trials/%03d/", n)
	read(dir+"root.json", &meta)
	require(fmt.Sprintf("%x", sha256.Sum256([]byte(meta.ID))) == r.Key, "unexpected assignment order")
	o := r.Members[r.Key]
	x := obs{Pair: (n + 1) / 2, Case: meta.Task, Arm: r.Arm, Prior: r.Samples, Completed: o.Completed, FirstPass: o.FirstPass == 1, Reworks: o.Reworks, InfraRetries: o.InfraRetries, EffortRequests: o.EffortRequested, Lowered: o.Lowered, Switches: o.Switched, Wall: o.Finished.Sub(r.Started).Seconds()}
	dbfile := "data/swarms/" + meta.ID + "/nexum.db"
	if st, e := os.Stat(dbfile + "-wal"); e == nil && st.Size() > 0 {
		panic("wait for database checkpoint")
	}
	db, e := sql.Open("sqlite", "file:"+dbfile+"?mode=ro&immutable=1")
	check(e)
	defer db.Close()
	var task struct {
		Status     string
		Generation int
		Claimed    time.Time `json:"claimed_at"`
		Reported   time.Time `json:"reported_at"`
		Reviews    []struct {
			Witness   string
			Dissent   bool
			Timestamp time.Time
		}
	}
	var b []byte
	check(db.QueryRow("SELECT task_json FROM swarm_tasks WHERE name='repair'").Scan(&b))
	check(json.Unmarshal(b, &task))
	x.Generations = task.Generation
	var event struct {
		Meta      map[string]string
		Timestamp time.Time
	}
	check(db.QueryRow("SELECT entry_json FROM board_entries WHERE action='task_claimed' ORDER BY seq LIMIT 1").Scan(&b))
	check(json.Unmarshal(b, &event))
	require(event.Meta["duration_arm"] == r.Arm && event.Meta["duration_memoria_total_n"] == strconv.Itoa(r.Samples), "claim does not match ledger")
	if v := event.Meta["rework_model"]; v != "" {
		p, err := strconv.Atoi(event.Meta["rework_risk_bps"])
		check(err)
		flag, err := strconv.ParseBool(event.Meta["rework_flag"])
		check(err)
		x.ReworkDecision = &decision{v, p, flag, event.Meta["rework_check"] == "true", event.Meta["rework_effort_requested"] == "true"}
	}
	if mode := event.Meta["adaptive_mode"]; mode != "" {
		number := func(name string) int {
			n, err := strconv.Atoi(event.Meta[name])
			check(err)
			return n
		}
		require((event.Meta["adaptive_focus"] == "true") == (r.Arm == experience.AssistArm), "incorrect focus exposure")
		require(o.RepairLane == event.Meta["adaptive_lane"] && o.RepairLane != "", "missing lane")
		x.AdaptiveDecision = &adaptiveDecision{o.RepairLane, number("adaptive_n"), number("adaptive_risk_ppm"), number("adaptive_four_bps"), number("adaptive_hazard_bps"), mode}
	}
	for i, k := range []string{"under_60s", "60_to_299s", "300s_or_more"} {
		x.Predicted[i], e = strconv.ParseFloat(event.Meta["duration_p_"+k], 64)
		check(e)
	}
	if n == 1 {
		*frozen = x.Predicted
	}
	receipts, _ := filepath.Glob(dir + "*.score")
	var score struct{ Pass bool }
	for _, f := range receipts {
		read(f, &score)
		if !score.Pass {
			x.FailedTests++
		}
	}
	if verify {
		var proof struct {
			All   bool `json:"all_verified"`
			Plan  bool `json:"goal_plan_verified"`
			Count int  `json:"total_checked"`
		}
		read(dir+"verified.json", &proof)
		require(proof.All && proof.Plan && proof.Count > 0, "verification did not pass")
		x.SignedChecks = proof.Count
	}
	if !x.Completed {
		if x.AdaptiveDecision != nil && len(receipts) != x.Generations {
			// A final specification objection can replace a code submission.
			// It cannot earn acceptance or count as a failed regression test.
			var last struct{ Meta map[string]string }
			check(db.QueryRow("SELECT entry_json FROM board_entries WHERE action='work_reported' ORDER BY seq DESC LIMIT 1").Scan(&b))
			check(json.Unmarshal(b, &last))
			require(len(receipts) == x.Generations-1 && x.Generations == 3 && last.Meta["outcome"] == "specification_defect_reported" &&
				last.Meta["slot"] == "partial" && len(task.Reviews) == 1 && task.Reviews[0].Witness == "witness" && task.Reviews[0].Dissent, "unexplained missing grade")
			x.FinalSpecificationDefect = true
		}
		return x
	}
	require(len(receipts) == x.Generations && score.Pass && o.Accepted == 1 && task.Status == "accepted", "missing acceptance or passing grade")
	require(len(task.Reviews) == 1 && !task.Reviews[0].Dissent && task.Reviews[0].Witness == "witness", "missing independent approval")
	read(dir+strconv.Itoa(x.Generations)+".score", &score)
	require(score.Pass, "failed final test")
	// Swarm time starts before assignment. The duration learner uses the
	// original claim, including any intermediate review and rework.
	require(!event.Timestamp.IsZero() && event.Timestamp.Sub(task.Claimed).Abs() < time.Second, "first claim differs from training origin")
	var first struct{ Timestamp time.Time }
	check(db.QueryRow("SELECT entry_json FROM board_entries WHERE action='work_reported' ORDER BY seq LIMIT 1").Scan(&b))
	check(json.Unmarshal(b, &first))
	x.FirstReport = first.Timestamp.Sub(event.Timestamp).Seconds()
	require(x.FirstReport > 0, "missing first report")
	dt := task.Reported.Sub(task.Claimed)
	class, e := experience.DurationClass(dt)
	check(e)
	x.Worker = dt.Seconds()
	x.Review = task.Reviews[0].Timestamp.Sub(task.Reported).Seconds()
	x.RollingBrier = brier(x.Predicted, class)
	x.FrozenBrier = brier(*frozen, class)
	return x
}
func median(xs []float64) float64 {
	slices.Sort(xs)
	n := len(xs)
	if n == 0 {
		return 0
	}
	return (xs[n/2] + xs[(n-1)/2]) / 2
}
func sum(rows []obs, arm string) summary {
	var s summary
	var walls []float64
	for _, r := range rows {
		if r.Arm != arm {
			continue
		}
		s.N++
		s.EffortRequests += r.EffortRequests
		s.Reworks += r.Reworks
		s.FailedTests += r.FailedTests
		if !r.Completed {
			continue
		}
		s.Completed++
		if r.FirstPass {
			s.FirstPass++
		}
		s.MeanSeconds += r.Wall
		s.FirstReportSeconds += r.FirstReport
		walls = append(walls, r.Wall)
		s.WorkerSeconds += r.Worker
		s.RollingBrier += r.RollingBrier
		s.FrozenBrier += r.FrozenBrier
	}
	n := float64(max(1, s.Completed))
	s.MeanSeconds /= n
	s.FirstReportSeconds /= n
	s.WorkerSeconds /= n
	s.MedianSeconds = median(walls)
	s.RollingBrier /= n
	s.FrozenBrier /= n
	return s
}
func capped(x obs) float64 {
	if x.Completed {
		return min(3600, x.Wall)
	}
	return 3600
}
func paired(rows []obs) summaryPair {
	s := summaryPair{Forecast: sum(rows, "forecast"), Assist: sum(rows, "assist")}
	var ctl, work, dwork float64
	var diffs []float64
	for i := 0; i < len(rows); i += 2 {
		a, b := rows[i], rows[i+1]
		if a.Arm == "assist" {
			a, b = b, a
		}
		require(a.Case == b.Case && a.Arm == "forecast" && b.Arm == "assist" && a.Prior == b.Prior && a.Predicted == b.Predicted, "not matched")
		s.CappedDifferenceSeconds += (capped(b) - capped(a)) / float64(len(rows)/2)
		if !a.Completed || !b.Completed {
			continue
		}
		diffs = append(diffs, b.Wall-a.Wall)
		ctl += a.Wall
		work += a.Worker
		dwork += b.Worker - a.Worker
		if b.Wall < a.Wall {
			s.Wins++
		}
		s.DifferenceSeconds += b.Wall - a.Wall
	}
	s.Matched = len(diffs)
	if s.Matched == 0 {
		return s
	}
	s.ReductionPct = -100 * s.DifferenceSeconds / ctl
	s.WorkerReductionPct = -100 * dwork / work
	s.DifferenceSeconds /= float64(s.Matched)
	rng := rand.New(rand.NewPCG(71, 911))
	draws := make([]float64, 10000)
	for i := range draws {
		for range diffs {
			draws[i] += diffs[rng.IntN(len(diffs))] / float64(len(diffs))
		}
	}
	slices.Sort(draws)
	s.PairedLower = draws[250]
	s.PairedUpper = draws[9749]
	return s
}
func main() {
	verify := len(os.Args) == 2 && os.Args[1] == "--verified"
	var roots []root
	read("data/memoria/"+experience.Room+"/"+experience.TrialID+".json", &roots)
	var rows []obs
	var frozen [3]float64
	for i, r := range roots {
		if _, ok := r.Members[r.Key]; !ok {
			break
		}
		rows = append(rows, record(i+1, r, &frozen, verify))
	}
	if verify {
		require(len(rows) == 100 && len(roots) == 100, "expected exactly 100 terminal assignments")
	}
	rows = rows[:len(rows)/2*2]
	var groups []summaryPair
	for i := 0; i+20 <= len(rows); i += 20 {
		groups = append(groups, paired(rows[i:i+20]))
	}
	out := map[string]any{"Batches": groups, "Overall": paired(rows), "Observations": rows}
	if len(rows) > 20 {
		out["AfterSetupBatch"] = paired(rows[20:])
	}
	if len(rows) > 10 {
		out["AfterSetupWave"] = paired(rows[10:])
	}
	if len(rows) == 100 {
		// Sensitivity to the first wave's coordinator delay and a cold
		// build cache in the last wave. Preserve all rows in Overall.
		out["WithoutLastWave"] = paired(rows[:90])
		out["MiddleWaves"] = paired(rows[10:90])
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	check(enc.Encode(out))
}
