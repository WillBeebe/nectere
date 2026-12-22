package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/memory/experience/readers/evidence"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/memory/experience/readers/frontier"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	_ "modernc.org/sqlite"
)

// Only aggregate measurements and case indices leave the private study.
type row struct {
	Pair, Width                             int
	Arm                                     string
	Completed, FirstPass, Exposed, Verified bool
	Seconds                                 float64
	Reworks, Calls, Third, Errors           int
	Tokens                                  int64
	Advice                                  string
}
type task struct {
	Name, Status, Assignee, Purpose string
	Generation                      int
	Reviews                         []struct {
		Witness string
		Dissent bool
	}
	Pins   []struct{ Input, Slot, Digest string } `json:"pinned_deps"`
	Result struct {
		Artifacts []struct{ Slot, Digest string }
	}
}

func require(ok bool, reason string) {
	if !ok {
		panic(reason)
	}
}
func required(path string, v any) { require(load(path, v), "missing "+path) }
func output(t task) string {
	for _, a := range t.Result.Artifacts {
		if a.Slot == "output" {
			return a.Digest
		}
	}
	return ""
}

var swarmID = regexp.MustCompile("^swm-[a-zA-Z0-9-]+$")

func audit(plan []assignment, cases []problem) {
	var rows []row
	var details []evidence.Detail
	seen := map[string]bool{}
	for i, a := range plan {
		dir := fmt.Sprintf("trials/%03d/", i+1)
		var r record
		var root struct{ ID, Task string }
		required(dir+"observation.json", &r)
		required(dir+"root.json", &root)
		require(a == r.assignment && a.Case == root.Task && swarmID.MatchString(root.ID) && !seen[root.ID], "assignment mismatch in "+dir)
		seen[root.ID] = true
		x, d := auditRoot(dir, root.ID, r, cases[i/2], seen)
		rows = append(rows, x)
		details = append(details, d)
	}
	write("details.json", details)
	write("rows.json", rows)
	fmt.Printf("audited %d independent roots\n", len(rows))
}

func auditRoot(dir, id string, r record, t problem, seen map[string]bool) (row, evidence.Detail) {
	require(!r.Started.IsZero() && r.Ended.After(r.Started), "incomplete "+dir)
	var v struct {
		All    bool `json:"all_verified"`
		Plan   bool `json:"goal_plan_verified"`
		Checks int  `json:"total_checked"`
	}
	var usage struct {
		Input         int64 `json:"input_tokens"`
		Cached        int64 `json:"cache_tokens"`
		Output        int64 `json:"output_tokens"`
		Calls         int64 `json:"model_calls"`
		Items         int64
		Conversations int
		DirectSeeds   int `json:"direct_seed_count"`
		Partial       *bool
	}
	required(dir+"verified.json", &v)
	required(dir+"usage.json", &usage)
	receipt := r.Receipt
	x := row{Pair: r.Pair, Width: r.Width, Arm: r.Arm, Completed: r.Completed, Seconds: r.Ended.Sub(r.Started).Seconds(), Calls: receipt.Calls, Third: receipt.Third, Errors: receipt.Errors, Advice: r.Advice, Tokens: usage.Input + usage.Output}
	d := evidence.Detail{Pair: r.Pair, Arm: r.Arm, Considered: receipt.Considered, Rounds: receipt.Rounds, Divided: receipt.Divided, Priorities: len(receipt.Focus), ReaderMicros: r.Micros, Checks: v.Checks, Input: usage.Input, Cached: usage.Cached, Output: usage.Output, ModelCalls: usage.Calls, UsageRows: usage.Items}
	d.Conversations, d.DirectSeeds = usage.Conversations, usage.DirectSeeds
	d.UsagePartial = usage.Partial == nil || *usage.Partial || usage.Calls == 0 || usage.Items < 4
	x.Verified = v.All && v.Plan && (!x.Completed || v.Checks >= 4)
	graph, hints, err := frontier.Build(t.Broken, t.Brief, r.Width)
	check(err)
	require(r.Graph == digest(graph), "input graph changed")
	for _, frame := range receipt.Frames {
		require(frame != "" && !seen[frame], "duplicate signed frame")
		seen[frame] = true
	}
	var choices []string
	if receipt.Calls > 0 && receipt.Errors == 0 {
		replay, err := cogitamus.ReviewWithReceipt(context.Background(), graph, r.Arm == "new")
		check(err)
		require(receipt.Calls == len(receipt.Frames) && receipt.Calls == replay.Calls && receipt.Third == replay.Third && receipt.Considered == replay.Considered && receipt.Rounds == replay.Rounds && receipt.Divided == replay.Divided && slices.Equal(receipt.Focus, replay.Focus), "reader replay mismatch")
		for _, k := range receipt.Focus {
			choices = append(choices, hints[k])
		}
		if len(choices) > 0 {
			require(r.Advice == digest(strings.Join(choices, "\n")), "selected advice changed")
		}
	}

	file := filepath.Join(os.Getenv("NECTERE_DATA_DIR"), "swarms", id, "nexum.db")
	if s, e := os.Stat(file + "-wal"); e == nil {
		require(s.Size() == 0, "pending journal")
	} else {
		require(os.IsNotExist(e), "journal error")
	}
	db, err := sql.Open("sqlite", "file:"+file+"?mode=ro&immutable=1")
	check(err)
	defer db.Close()
	var models int
	check(db.QueryRow("select count(*) from swarm_members where name in ('coder','inspect','probe','witness') and json_extract(member_json,'$.model_enum')=?", r.Model).Scan(&models))
	require(models == 4, "unexpected model in "+dir)
	var terminal string
	check(db.QueryRow("select action from board_entries where action in ('swarm_completed','swarm_cancelled') order by seq desc limit 1").Scan(&terminal))
	require((terminal == "swarm_completed") == r.Completed, "terminal mismatch")
	inputs := map[string]string{}
	for _, name := range tasks {
		var raw []byte
		err := db.QueryRow("select task_json from swarm_tasks where name=?", name).Scan(&raw)
		if err == sql.ErrNoRows && !x.Completed && r.Generations[name] == 0 {
			continue
		}
		check(err)
		var task task
		check(json.Unmarshal(raw, &task))
		require(task.Name == name && task.Generation == r.Generations[name], "generation mismatch in "+dir+name)
		retries := max(0, task.Generation-1)
		x.Reworks += retries
		if x.Completed {
			require(task.Status == "accepted" && len(task.Reviews) == 1 && !task.Reviews[0].Dissent && task.Reviews[0].Witness == "witness" && output(task) != "", "missing witnessed result in "+dir)
		}
		if name != "repair" {
			inputs[name] = output(task)
			d.UpstreamRetries += retries
			continue
		}
		d.RepairRetries = retries
		reports, dissent := repairReports(db)
		d.Dissent = dissent
		require(len(reports) <= task.Generation, "extra submissions")
		if x.Completed {
			require(len(reports) == task.Generation, "missing submitted generation")
		}
		if task.Generation > 0 {
			var ts string
			check(db.QueryRow("select json_extract(entry_json,'$.timestamp') from board_entries where action='task_claimed' and json_extract(entry_json,'$.task_name')='repair' order by seq limit 1").Scan(&ts))
			start, err := time.Parse(time.RFC3339Nano, ts)
			check(err)
			d.RepairSeconds = r.Ended.Sub(start).Seconds()
			require(d.RepairSeconds > 0, "negative repair time")
			require(len(task.Pins) == 2 && task.Assignee == "coder" && digest(task.Purpose) == r.Prompt, "wrong repair lease")
			for _, pin := range task.Pins {
				require(pin.Digest != "" && pin.Slot == "output" && inputs[pin.Input] == pin.Digest, "input pin mismatch")
				delete(inputs, pin.Input)
			}
			require(len(inputs) == 0, "missing upstream output")
			x.Exposed = len(reports) > 0 && r.Delivered && r.Reported && len(choices) > 0 && strings.Contains(task.Purpose, "Prioritize these checks:\n"+strings.Join(choices, "\n")+"\n")
		}
		for g := 1; g <= task.Generation; g++ {
			var grade struct{ Pass *bool }
			base := fmt.Sprintf("%s%d", dir, g)
			if !load(base+".score", &grade) {
				require(!x.Completed && g == task.Generation, "missing grade "+base)
				continue
			}
			require(grade.Pass != nil && len(reports) >= g && len(dissent) >= g, "grade missing verdict, witness or report")
			if g < task.Generation {
				require(dissent[g-1] || !*grade.Pass, "retry without a rejection")
			}
			data, err := os.ReadFile(base + ".go.txt")
			check(err)
			require(fmt.Sprintf("%x", sha256.Sum256(data)) == reports[g-1], "grade input differs from submission")
			if g == 1 {
				d.FirstGradePassed = *grade.Pass
			}
			if !*grade.Pass {
				d.FailedGrades++
			}
			if g == task.Generation && x.Completed {
				require(*grade.Pass && !dissent[g-1] && reports[g-1] == output(task), "ungraded final artifact")
			}
		}
	}
	x.FirstPass = x.Completed && x.Reworks == 0
	return x, d
}

// Prove a worker returned an artifact after its claim, in generation order.
// A lease by itself cannot establish that the prompt reached the worker.
func repairReports(db *sql.DB) ([]string, []bool) {
	events, err := db.Query(`select action, coalesce(json_extract(entry_json,'$.author'),''),
		coalesce(json_extract(entry_json,'$.digest'),''), coalesce(json_extract(entry_json,'$.meta.dissent'),'')
		from board_entries where json_extract(entry_json,'$.task_name')='repair'
		and action in ('task_claimed','work_reported','witness_reviewed') order by seq`)
	check(err)
	defer events.Close()
	var reports []string
	var dissent []bool
	claimed := false
	for events.Next() {
		var action, author, digest, vote string
		check(events.Scan(&action, &author, &digest, &vote))
		if action == "witness_reviewed" {
			require(author == "witness" && len(dissent)+1 == len(reports) && (vote == "true" || vote == "false"), "invalid reviewer action")
			dissent = append(dissent, vote == "true")
			continue
		}
		if action == "task_claimed" {
			require(!claimed && len(dissent) == len(reports), "repeated repair claim")
			claimed = true
			continue
		}
		require(claimed && author == "coder", "unattributed repair report")
		reports = append(reports, digest)
		claimed = false
	}
	check(events.Err())
	return reports, dissent
}
