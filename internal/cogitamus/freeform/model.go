// Package freeform distills an expert's corrected plans into a small,
// read-only proposal model. Training and inference share no mutable state.
package freeform

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	cg "github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/freeform/policy"
)

type Task struct {
	ID         string   `json:"id"`
	Role       string   `json:"role"`
	Purpose    string   `json:"purpose"`
	Acceptance string   `json:"acceptance"`
	Depends    []string `json:"depends_on"`
}
type Lesson struct {
	Goal        string `json:"goal"`
	Constraints string `json:"constraints"`
	Tasks       []Task `json:"tasks"`
}

var roles = []string{"scope", "survey", "design", "diagnose", "repair", "measure", "validate", "compare", "explain", "synthesize"}

const maxNodes = 12

func Decode(r io.Reader) ([]Lesson, error) {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	var examples []Lesson
	if err := dec.Decode(&examples); err != nil {
		return nil, err
	}
	if dec.Decode(new(any)) != io.EOF || len(examples) == 0 {
		return nil, errors.New("expected one nonempty array")
	}
	seen := map[string]bool{}
	for i, l := range examples {
		key := strings.Join(words(l.Goal), " ")
		if seen[key] || key == "" || len(l.Goal) > 4096 {
			return nil, fmt.Errorf("invalid or repeated goal at %d", i)
		}
		seen[key] = true
		if _, err := encode(l.Tasks); err != nil {
			return nil, fmt.Errorf("case %d: %w", i, err)
		}
	}
	return examples, nil
}

func Convert(plan []cg.PlanTask) []Task {
	out := make([]Task, len(plan))
	for i, n := range plan {
		out[i] = Task{n.Name, n.Name[strings.LastIndexByte(n.Name, '_')+1:], n.Purpose, n.Acceptance, slices.Clone(n.DependsOn)}
	}
	return out
}

// Each symbol identifies a role and its occurrence among siblings of that
// role. An arc identifies both ends. Numbers never refer to a past task ID.
type graph struct {
	N    int
	Role [maxNodes]uint8
	In   [maxNodes]uint16
}

func encode(tasks []Task) (graph, error) {
	g := graph{N: len(tasks)}
	if g.N < 2 || g.N > maxNodes {
		return g, errors.New("size outside 2..12")
	}
	ids := map[string]uint16{}
	for i, t := range tasks {
		k := slices.Index(roles, t.Role)
		if k < 0 || ids[t.ID] != 0 || strings.TrimSpace(t.ID) == "" || strings.TrimSpace(t.Purpose) == "" || strings.TrimSpace(t.Acceptance) == "" {
			return g, fmt.Errorf("invalid task %d", i)
		}
		g.Role[i] = uint8(k)
		for _, d := range t.Depends {
			bit := ids[d]
			if bit == 0 || g.In[i]&bit != 0 {
				return g, fmt.Errorf("invalid prerequisite at task %d", i)
			}
			g.In[i] |= bit
		}
		ids[t.ID] = 1 << i
	}
	return g, nil
}

func (g graph) connected() bool {
	if g.N < 2 || g.N > maxNodes {
		return false
	}
	var used uint16
	for i := 0; i < g.N; i++ {
		if int(g.Role[i]) >= len(roles) || g.In[i] >= 1<<i {
			return false
		}
		used |= g.In[i]
	}
	return used == (1<<(g.N-1))-1
}

const width = 10 * maxNodes

type symbols struct {
	Nodes [maxNodes]int
	Arcs  []int
}

func (g graph) tokens() symbols {
	var s symbols
	var counts [10]int
	for i := 0; i < g.N; i++ {
		k := g.Role[i]
		s.Nodes[i] = int(k)*maxNodes + counts[k]
		counts[k]++
		for j := 0; j < i; j++ {
			if g.In[i]&(1<<j) != 0 {
				s.Arcs = append(s.Arcs, s.Nodes[j]*width+s.Nodes[i])
			}
		}
	}
	// Equivalent DAGs can list independent tasks in different orders.
	// Accumulate their evidence in a canonical order so rounding cannot
	// decide which proposal wins a tie. Leave the task order untouched.
	slices.Sort(s.Nodes[:g.N])
	slices.Sort(s.Arcs)
	return s
}

type prototype struct {
	x features
	g graph
	s symbols
}

// Model retains structural tokens and learned feature projections. Briefs
// are generated from the current request. No training purpose is replayed.
type Model struct {
	rows       []prototype
	candidates []prototype
	inv        [][]float64
}

func Train(examples []Lesson) (*Model, error) {
	if len(examples) < 2 || len(examples) > 1024 {
		return nil, errors.New("expected 2..1024 observations")
	}
	m := &Model{}
	known := map[graph]bool{}
	seen := map[string]bool{}
	for i, r := range examples {
		key := strings.Join(words(r.Goal), " ")
		if seen[key] || key == "" {
			return nil, fmt.Errorf("invalid or repeated training example %d", i)
		}
		seen[key] = true
		g, err := encode(r.Tasks)
		if err != nil {
			return nil, err
		}
		base, err := cg.PlanWithConstraints(r.Goal, r.Constraints)
		if err != nil {
			return nil, err
		}
		x := extract(r.Goal, r.Constraints, base)
		x.focus = "" // no raw training requests in the fitted model
		p := prototype{x, g, g.tokens()}
		m.rows = append(m.rows, p)
		if g.connected() && !known[g] {
			m.candidates = append(m.candidates, p)
			known[g] = true
		}
	}
	if len(m.candidates) == 0 {
		return nil, errors.New("no connected graphs")
	}
	m.inv = inverse(m.rows)
	return m, nil
}

// The inverse regularized Gram matrix gives every role and direct-edge
// regression head the same dual basis. Solve once, in float64.
func inverse(rows []prototype) [][]float64 {
	n := len(rows)
	a := make([][]float64, n)
	for i, r := range rows {
		a[i] = make([]float64, 2*n)
		for j, t := range rows {
			a[i][j] = kernel(r.x, t.x)
		}
		a[i][i] += 0.42
		a[i][n+i] = 1
	}
	for i, v := range a {
		pivot := v[i]
		for j := i; j < 2*n; j++ {
			v[j] /= pivot
		}
		for k, row := range a {
			if k == i {
				continue
			}
			f := row[i]
			for j := i; j < 2*n; j++ {
				row[j] -= v[j] * f
			}
		}
	}
	for i := range a {
		a[i] = a[i][n:]
	}
	return a
}

type forecast struct {
	nodes             [width]float64
	arcs              [width * width]float64
	size, links, mass float64
}

func (m *Model) predict(f features, prior bool) forecast {
	var out forecast
	n := len(m.rows)
	sim := make([]float64, n)
	weights := make([]float64, n)
	norm := 0.0
	for i, r := range m.rows {
		sim[i] = kernel(r.x, f)
		weights[i] = math.Exp(7.5 * sim[i])
		norm += weights[i]
	}
	for i, r := range m.rows {
		x := 0.0
		for j, v := range m.inv[i] {
			x += v * sim[j]
		}
		p := 0.45*x + 0.55*weights[i]/norm
		if prior {
			p = 1 / float64(n)
		}
		for _, id := range r.s.Nodes[:r.g.N] {
			out.nodes[id] += p
		}
		for _, id := range r.s.Arcs {
			out.arcs[id] += p
		}
		out.mass += p
		out.size += p * float64(r.g.N)
		out.links += p * float64(len(r.s.Arcs))
	}
	return out
}

func (f *forecast) value(g graph, s symbols) float64 {
	nr, ne := 0.0, 0.0
	for _, id := range s.Nodes[:g.N] {
		nr += f.nodes[id]
	}
	for _, id := range s.Arcs {
		ne += f.arcs[id]
	}
	return nr/(f.size+f.mass*float64(g.N)) + ne/(f.links+f.mass*float64(len(s.Arcs)))
}

// Pool the two sources of evidence in token space. A compact unambiguous
// instruction with an already expanded draft has a higher prior than a
// multi-sentence request or a generic two-task fallback.
func (p *forecast) condition(f features, g graph) {
	s := g.tokens()
	compact := len(words(f.focus)) <= 16 && !strings.ContainsAny(strings.TrimRight(f.focus, ".?!"), ".?!;")
	explanation := roles[g.Role[g.N-1]] == "explain"
	tier, err := policy.SupportFor(f.has("choice") && explanation, compact && (g.N >= 4 || g.N == 2 && explanation), f.has("sequence") && g.N >= 4, compact && g.N == 3)
	if err != nil {
		return
	}
	w := [...]float64{policy.SupportConflict: .03, policy.SupportStrong: .9, policy.SupportModerate: .25, policy.SupportSequence: .38, policy.SupportWeak: .09}[tier]
	p.mass += w
	for _, k := range s.Nodes[:g.N] {
		p.nodes[k] += w
	}
	for _, k := range s.Arcs {
		p.arcs[k] += w
	}
	p.size += w * float64(g.N)
	p.links += w * float64(len(s.Arcs))
}

// When edits differ only in sibling order, surface the less certain role
// first for review. Use support for the role appearing at all (occurrence
// zero). Keep the original tie order for distinct plans.
func (p *forecast) preferUncertainSibling(a, b graph) bool {
	x, y := a.tokens(), b.tokens()
	if x.Nodes != y.Nodes || !slices.Equal(x.Arcs, y.Arcs) {
		return false
	}
	for i := 0; i < a.N; i++ {
		if a.Role[i] != b.Role[i] {
			return p.nodes[int(a.Role[i])*maxNodes] < p.nodes[int(b.Role[i])*maxNodes]
		}
	}
	return false
}

// Two small edit passes let the model recombine evidence from separate
// teachers. An edit must improve the expected score by a margin and keep
// every task on a path to the final deliverable.
func (p *forecast) revise(g graph) graph {
	for range 2 {
		next, best := g, p.value(g, g.tokens())+.012
		consider := func(h graph) {
			if !h.connected() {
				return
			}
			v := p.value(h, h.tokens())
			if v > best || (v == best && next != g && p.preferUncertainSibling(h, next)) {
				best, next = v, h
			}
		}
		for i := 0; i < g.N; i++ {
			for k := range roles {
				h := g
				h.Role[i] = uint8(k)
				consider(h)
			}
			for j := 0; j < i; j++ {
				h := g
				h.In[i] ^= 1 << j
				consider(h)
			}
		}
		if next == g {
			break
		}
		g = next
	}
	return g
}

func (m *Model) decode(f features, prior bool, base []cg.PlanTask) graph {
	pred := m.predict(f, prior)
	var chosen graph
	best := math.Inf(-1)
	if !prior {
		if g, err := encode(Convert(base)); err == nil && g.connected() {
			pred.condition(f, g)
			best, chosen = pred.value(g, g.tokens()), g
		}
	}
	for _, p := range m.candidates {
		if v := pred.value(p.g, p.s); v > best {
			best, chosen = v, p.g
		}
	}
	if prior {
		return chosen
	}
	return pred.revise(chosen)
}

func (m *Model) Plan(goal, limits string) ([]cg.PlanTask, error)  { return m.plan(goal, limits, false) }
func (m *Model) Prior(goal, limits string) ([]cg.PlanTask, error) { return m.plan(goal, limits, true) }

func (m *Model) plan(goal, limits string, prior bool) ([]cg.PlanTask, error) {
	base, err := cg.PlanWithConstraints(goal, limits)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return base, nil
	}
	f := extract(goal, limits, base)
	g := m.decode(f, prior, base)
	original, _ := encode(Convert(base))
	reserved := keepBase(goal, base) || g == original
	choice, err := policy.Choose(!prior && reserved, len(m.rows) > 0, g.connected(), g.N >= 2 && g.N <= maxNodes)
	if err != nil || choice != policy.RouteStudent {
		return base, err
	}
	out := make([]cg.PlanTask, g.N)
	counts := [10]int{}
	for i := range out {
		k := g.Role[i]
		role := roles[k]
		counts[k]++
		p, a := brief(goal, limits, role, counts[k], f)
		t := cg.PlanTask{Name: fmt.Sprintf("cg_%02d_%s", i+1, role), Purpose: p, Acceptance: a}
		for j := 0; j < g.N; j++ {
			action, e := policy.Resolve(g.In[i]&(1<<j) != 0, j < i)
			if e != nil || action == policy.InputInvalid {
				return base, errors.New("invalid decoded edge")
			}
			if action == policy.InputPrerequisite {
				t.DependsOn = append(t.DependsOn, out[j].Name)
			}
		}
		if len(p) > 229 || len(a) > 229 || !utf8.ValidString(p+a) {
			return base, errors.New("invalid assignment")
		}
		out[i] = t
	}
	return out, nil
}
