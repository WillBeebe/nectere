// Command planquality compares first drafts against a fixed, authored rubric.
package main

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
)

type task = cogitamus.PlanTask
type edge struct{ from, to int }
type objective struct{ role, topic string }
type request struct {
	goal, constraint string
	want             []objective
	edges            []edge
	original         []task
}

//go:embed testdata/requests.tsv
var requests []byte

//go:embed testdata/original.jsonl
var previous []byte

func digest(data []byte) string {
	// Protect the paired panel across LF and CRLF checkouts.
	return fmt.Sprintf("%x", sha256.Sum256(bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n"))))
}

func panel() []request {
	if digest(requests) != "536b03a1625ca5138a6bed864357a7fea2aebf3ad02b466a846373b6b6883fa6" ||
		digest(previous) != "a38e508c949194d35610e3e3bcc3fc591b66f20ea328a4e4947d85db3f40fa46" {
		panic("the paired evaluation fixtures changed")
	}
	tsv := csv.NewReader(bytes.NewReader(requests))
	tsv.Comma = '\t'
	rows, err := tsv.ReadAll()
	if err != nil {
		panic(err)
	}
	var out []request
	dec := json.NewDecoder(bytes.NewReader(previous))
	for _, row := range rows[1:] {
		r := request{goal: row[1], constraint: row[3]}
		for i, field := range strings.Fields(row[2]) {
			fields := strings.Split(field, ":")
			r.want = append(r.want, objective{fields[0], fields[1]})
			if !words(r.goal)[fields[1]] {
				panic("topic absent")
			}
			if len(fields) == 3 {
				for _, d := range fields[2] {
					j := int(d - '1')
					if j < 0 || j >= i {
						panic("invalid rubric edge")
					}
					r.edges = append(r.edges, edge{j, i})
				}
			}
		}
		if err := dec.Decode(&r.original); err != nil {
			panic(err)
		}
		out = append(out, r)
	}
	return out
}

func words(s string) map[string]bool {
	out := map[string]bool{}
	for _, token := range strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }) {
		out[token] = true
	}
	return out
}

// A goal-echoing, fixed fork and join. Same read-only roles as a design request.
func fixed(goal string) []task {
	return []task{
		{Name: "cg_01_survey", Purpose: "Map relevant evidence and dependencies for " + goal},
		{Name: "cg_02_validate", Purpose: "Derive independent acceptance checks for " + goal},
		{Name: "cg_03_design", Purpose: "Propose the smallest workable design for " + goal, DependsOn: []string{"cg_01_survey", "cg_02_validate"}},
	}
}

// Hold node text, role and order fixed, varying only which edges are drawn.
func chain(plan []task) []task {
	out := slices.Clone(plan)
	for i := range out {
		out[i].DependsOn = nil
		if i > 0 {
			out[i].DependsOn = []string{out[i-1].Name}
		}
	}
	return out
}

func direct(plan []task) []edge {
	names := map[string]int{}
	var edges []edge
	for i, t := range plan {
		if _, ok := names[t.Name]; ok || t.Name == "" {
			panic("bad draft ID")
		}
		for _, d := range t.DependsOn {
			j, ok := names[d]
			if !ok || slices.Contains(edges, edge{j, i}) {
				panic("bad draft dependency")
			}
			edges = append(edges, edge{j, i})
		}
		names[t.Name] = i
	}
	return edges
}

func role(t task) string { return t.Name[strings.LastIndex(t.Name, "_")+1:] }

// Match directed topology without labels, pruning incompatible degrees and
// edges to previously mapped vertices before descending.
func sameShape(n int, want, got []edge) bool {
	if len(want) != len(got) {
		return false
	}
	type topology struct {
		degree [12][2]int
		adj    [12][12]bool
	}
	makeGraph := func(es []edge) topology {
		var g topology
		for _, e := range es {
			g.degree[e.from][0]++
			g.degree[e.to][1]++
			g.adj[e.from][e.to] = true
		}
		return g
	}
	a, b := makeGraph(want), makeGraph(got)
	ids := make([]int, n)
	var walk func(int) bool
	walk = func(i int) bool {
		if i == n {
			return true
		}
	candidate:
		for j := range n {
			if a.degree[j] != b.degree[i] || slices.Contains(ids[:i], j) {
				continue
			}
			for k, h := range ids[:i] {
				if a.adj[j][h] != b.adj[i][k] || a.adj[h][j] != b.adj[k][i] {
					continue candidate
				}
			}
			ids[i] = j
			if walk(i + 1) {
				return true
			}
		}
		return false
	}
	return walk(0)
}

type metrics struct {
	single, found, all, shape, exact                               int
	assigned, matched, predicted, requested, hits, links, required int
}

func (m *metrics) add(r request, plan []task) {
	es := direct(plan)
	if len(r.want) == 1 {
		m.single++
		for _, t := range plan {
			if strings.HasSuffix(t.Name, "_"+r.want[0].role) && words(t.Purpose)[r.want[0].topic] {
				m.found++
				break
			}
		}
		return
	}
	m.all++
	remaining := map[string]int{}
	for _, w := range r.want {
		remaining[w.role]++
	}
	for _, t := range plan {
		role := role(t)
		if remaining[role] > 0 {
			m.assigned++
			remaining[role]--
		}
	}
	m.predicted += len(plan)
	m.requested += len(r.want)
	m.required += len(r.edges)
	m.links += len(es)
	if len(plan) == len(r.want) && sameShape(len(plan), r.edges, es) {
		m.shape++
	}
	// A clause needs its own topic. A list of all topics or a pasted goal
	// cannot stand in for every request. Topic alignment ignores the role.
	alignment := make([]int, len(plan))
	count, correct := make([]int, len(r.want)), make([]bool, len(r.want))
	for i, t := range plan {
		tokens := words(t.Purpose)
		id := -1
		for j, w := range r.want {
			if tokens[w.topic] {
				if id != -1 {
					id = -1
					break
				}
				id = j
			}
		}
		alignment[i] = id
		if id >= 0 {
			count[id]++
			if strings.HasSuffix(t.Name, "_"+r.want[id].role) {
				correct[id] = true
			}
		}
	}
	roles, links := 0, 0
	for _, ok := range correct {
		if ok {
			roles++
		}
	}
	for _, e := range es {
		a, b := alignment[e.from], alignment[e.to]
		if a >= 0 && b >= 0 && count[a] == 1 && count[b] == 1 && slices.Contains(r.edges, edge{a, b}) {
			links++
		}
	}
	m.matched += roles
	m.hits += links
	if roles == len(r.want) && len(plan) == len(r.want) && links == len(r.edges) && len(es) == len(r.edges) {
		m.exact++
	}
}

func (m metrics) report(name string) {
	fmt.Printf("%-12s single=%d/%d  role-only=%d/%d  focused=%d/%d predicted=%d F1=%.3f  edges=%d/%d predicted=%d F1=%.3f  shape=%d/%d exact=%d/%d\n",
		name, m.found, m.single, m.assigned, m.requested, m.matched, m.requested, m.predicted, 2*float64(m.matched)/float64(m.requested+m.predicted),
		m.hits, m.required, m.links, 2*float64(m.hits)/float64(m.required+m.links), m.shape, m.all, m.exact, m.all)
}

func draft(goal string) []task {
	tasks, err := cogitamus.Plan(goal)
	if err != nil || len(tasks) < 2 || len(tasks) > 12 {
		panic("planner failed to return a bounded draft")
	}
	return tasks
}

func run(rows []request) {
	var control, original, linear, current metrics
	first := time.Now()
	firstDraft := draft(rows[0].goal)
	firstLatency := time.Since(first)
	for i, r := range rows {
		plan := firstDraft
		if i != 0 {
			plan = draft(r.goal)
		}
		current.add(r, plan)
		linear.add(r, chain(plan))
		original.add(r, r.original)
		control.add(r, fixed(r.goal))
	}
	fmt.Println("Authored diagnostic only. Nodes and direct edges scored on multi-objective goals.")
	control.report("fixed")
	original.report("original")
	linear.report("chain")
	current.report("current")
	var samples []time.Duration
	for range 100 {
		for _, r := range rows {
			start := time.Now()
			draft(r.goal)
			samples = append(samples, time.Since(start))
		}
	}
	slices.Sort(samples)
	fmt.Printf("In-process Plan only. First call %v, warm n=%d p50=%v p95=%v max=%v\n", firstLatency, len(samples), samples[len(samples)/2-1], samples[len(samples)*95/100-1], samples[len(samples)-1])
}

var constrained = cogitamus.PlanWithConstraints

func propagation(rows []request) {
	var present, every int
	for _, r := range rows {
		plan, err := cogitamus.PlanWithConstraints(r.goal, r.constraint)
		if err != nil || len(plan) == 0 {
			panic("constraint-aware planner failed")
		}
		direct(plan)
		visible := 0
		for _, t := range plan {
			if strings.Contains(t.Purpose, r.constraint) || strings.Contains(t.Acceptance, r.constraint) {
				visible++
			}
		}
		if visible > 0 {
			present++
		}
		if visible == len(plan) {
			every++
		}
	}
	fmt.Printf("Literal constraint visible in at least one task=%d/%d, all tasks=%d/%d\n", present, len(rows), every, len(rows))
}

func main() {
	if (len(os.Args) == 3 || len(os.Args) == 4 && os.Args[3] == "-report") && os.Args[1] == "-reference" {
		var export io.Writer
		if len(os.Args) == 4 {
			export = os.Stdout
		}
		if err := references(os.Args[2], export); err != nil {
			fmt.Fprintln(os.Stderr, "cannot score external references")
			os.Exit(1)
		}
		return
	}
	if len(os.Args) > 2 && os.Args[1] == "-saved" {
		if err := saved(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "cannot read saved coordinator projections")
			os.Exit(1)
		}
		return
	}
	if len(os.Args) != 1 {
		fmt.Fprintln(os.Stderr, "usage: planquality [-reference FILE [-report] | -saved SWARMS_DIRECTORY ...]")
		os.Exit(2)
	}
	rows := panel()
	run(rows)
	propagation(rows)
}
