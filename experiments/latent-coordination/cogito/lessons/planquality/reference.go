package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

type referenceTask struct {
	ID         string   `json:"id"`
	Role       string   `json:"role"`
	Purpose    string   `json:"purpose"`
	Acceptance string   `json:"acceptance"`
	DependsOn  []string `json:"depends_on"`
}

type comparison struct {
	Goal, Constraints string
	Tasks             []referenceTask
}

type example struct {
	Alignment   []int           `json:"alignment"`
	Score       map[string]any  `json:"score"`
	Goal        string          `json:"goal"`
	Constraints string          `json:"constraints"`
	Reference   []referenceTask `json:"reference"`
	Planner     []referenceTask `json:"planner"`
}

// References can be listed in any order. Require explicit, unique task IDs
// and a DAG before comparing a single draft.
func (r comparison) graph() ([]task, []edge, bool) {
	if strings.TrimSpace(r.Goal) == "" || len(r.Goal) > 4096 || len(r.Tasks) == 0 || len(r.Tasks) > 12 {
		return nil, nil, false
	}
	ids := map[string]int{}
	var nodes []task
	for i, n := range r.Tasks {
		if _, ok := ids[n.ID]; ok || n.ID == "" || strings.TrimSpace(n.Purpose) == "" {
			return nil, nil, false
		}
		switch n.Role {
		case "scope", "survey", "design", "diagnose", "repair", "measure", "validate", "compare", "explain", "synthesize":
		default:
			return nil, nil, false
		}
		ids[n.ID] = i
		nodes = append(nodes, task{Name: n.ID + "_" + n.Role, Purpose: n.Purpose, Acceptance: n.Acceptance})
	}
	var edges []edge
	var reach [12][12]bool
	for i, n := range r.Tasks {
		for _, id := range n.DependsOn {
			j, ok := ids[id]
			if !ok || reach[j][i] {
				return nil, nil, false
			}
			reach[j][i] = true
			edges = append(edges, edge{j, i})
		}
	}
	for k := range nodes {
		for i := range nodes {
			for j := range nodes {
				reach[i][j] = reach[i][j] || reach[i][k] && reach[k][j]
			}
			if reach[i][i] {
				return nil, nil, false
			}
		}
	}
	return nodes, edges, true
}

type referenceScore struct {
	n, expected, predicted, roles, links, wantEdges, gotEdges, shape, exact int
	purpose, acceptance                                                     float64
}

func (s *referenceScore) add(nodes []task, edges []edge, plan []task) {
	got := direct(plan)
	s.n++
	s.expected += len(nodes)
	s.predicted += len(plan)
	s.wantEdges += len(edges)
	s.gotEdges += len(got)
	// Unrestricted word overlap uses its own matching. Edge scoring aligns
	// equal roles only, resolving repeated roles with purpose, never edges.
	s.purpose += agreement(nodes, plan)
	if len(nodes) == len(plan) && sameShape(len(plan), edges, got) {
		s.shape++
	}
	aligned := match(nodes, plan, true)
	roles, links := 0, 0
	for i, t := range plan {
		if j := aligned.ids[i] - 1; j >= 0 {
			roles++
			s.acceptance += dice(words(nodes[j].Acceptance), words(t.Acceptance))
		}
	}
	for _, e := range got {
		if slices.Contains(edges, edge{aligned.ids[e.from] - 1, aligned.ids[e.to] - 1}) {
			links++
		}
	}
	s.roles += roles
	s.links += links
	if roles == len(plan) && roles == len(nodes) && links == len(edges) && links == len(got) {
		s.exact++
	}
}

func (s referenceScore) report(name string) {
	f1 := func(v float64, total int) string {
		if total == 0 {
			return "n/a"
		}
		return fmt.Sprintf("%.4f", 2*v/float64(total))
	}
	fmt.Printf("%-9s roles=%d/%d predicted=%d F1=%s  purpose=%.4f acceptance=%s  edges=%d/%d predicted=%d F1=%s  shape=%d/%d role+edge exact=%d/%d\n",
		name, s.roles, s.expected, s.predicted, f1(float64(s.roles), s.expected+s.predicted), s.purpose/float64(s.n), f1(s.acceptance, s.expected+s.predicted),
		s.links, s.wantEdges, s.gotEdges, f1(float64(s.links), s.wantEdges+s.gotEdges), s.shape, s.n, s.exact, s.n)
}

func (s referenceScore) summary() map[string]any {
	var edgeF1 any
	if s.wantEdges+s.gotEdges > 0 {
		edgeF1 = 2 * float64(s.links) / float64(s.wantEdges+s.gotEdges)
	}
	return map[string]any{
		"n": s.n, "expected": s.expected, "predicted": s.predicted, "roles": s.roles, "links": s.links,
		"want_edges": s.wantEdges, "got_edges": s.gotEdges, "shape": s.shape, "exact": s.exact,
		"purpose": s.purpose / float64(s.n), "acceptance": 2 * s.acceptance / float64(s.expected+s.predicted),
		"role_f1": 2 * float64(s.roles) / float64(s.expected+s.predicted), "edge_f1": edgeF1,
	}
}

// A non-nil export explicitly opts into the complete supplied reference
// text and model drafts. Never called by saved-database mode.
func references(path string, export io.Writer) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var rows []comparison
	if err := json.Unmarshal(data, &rows); err != nil || len(rows) == 0 {
		return errors.New("invalid references")
	}
	var control, linear, current referenceScore
	var items []example
	for _, r := range rows {
		nodes, edges, ok := r.graph()
		if !ok {
			return errors.New("invalid reference graph")
		}
		plan, err := constrained(r.Goal, r.Constraints)
		if err != nil || len(plan) == 0 || len(plan) > 12 {
			return errors.New("invalid draft")
		}
		control.add(nodes, edges, fixed(r.Goal))
		linear.add(nodes, edges, chain(plan))
		current.add(nodes, edges, plan)
		if export != nil {
			var single referenceScore
			single.add(nodes, edges, plan)
			aligned := match(nodes, plan, true)
			item := example{Goal: r.Goal, Constraints: r.Constraints, Reference: r.Tasks, Alignment: aligned.ids[:len(plan)], Score: single.summary()}
			for i := range item.Reference {
				if item.Reference[i].DependsOn == nil {
					item.Reference[i].DependsOn = []string{}
				}
			}
			for _, t := range plan {
				item.Planner = append(item.Planner, referenceTask{t.Name, role(t), t.Purpose, t.Acceptance, append([]string{}, t.DependsOn...)})
			}
			items = append(items, item)
		}
	}
	if export != nil {
		return json.NewEncoder(export).Encode(map[string]any{"items": items, "scores": map[string]any{
			"fixed": control.summary(), "chain": linear.summary(), "planner": current.summary(),
		}})
	}
	fmt.Println("External reference agreement. Purpose is word overlap. Role-aligned edges use no topology for matching.")
	control.report("fixed")
	linear.report("chain")
	current.report("planner")
	return nil
}
