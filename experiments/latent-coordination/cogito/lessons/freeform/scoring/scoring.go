// Package scoring measures role and direct dependency agreement with a
// reference plan using the planquality matching and pooling conventions.
package scoring

import (
	"math/rand"
	"slices"
	"strings"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/freeform"
)

// Metrics holds counts for one or more prompts. Exact counts whole graphs.
type Metrics struct {
	RoleF1    float64 `json:"role_f1"`
	EdgeF1    float64 `json:"edge_f1"`
	Score     float64 `json:"score"`
	Exact     int     `json:"exact"`
	Roles     int     `json:"roles"`
	Links     int     `json:"links"`
	Expected  int     `json:"expected"`
	Predicted int     `json:"predicted"`
	WantEdges int     `json:"want_edges"`
	GotEdges  int     `json:"got_edges"`
}

func words(s string) map[string]bool {
	out := map[string]bool{}
	for _, w := range strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	}) {
		out[w] = true
	}
	return out
}

func dice(a, b map[string]bool) float64 {
	shared := 0
	for w := range a {
		if b[w] {
			shared++
		}
	}
	return 2 * float64(shared) / float64(max(1, len(a)+len(b)))
}

// The bonus for a role match exceeds the maximum sum of Dice coefficients.
// Preserve planquality's iteration order and first winner for residual ties.
func align(predicted, reference []freeform.Task) []int {
	const limit = 12
	if len(predicted) > limit || len(reference) > limit {
		panic("scoring: graph exceeds 12 tasks")
	}
	type assignment struct {
		score float64
		ids   [limit]int
	}
	bags := make([]map[string]bool, len(reference))
	for i, task := range reference {
		bags[i] = words(task.Purpose)
	}
	var best assignment
	dp := make([]assignment, 1<<len(reference))
	for k, task := range predicted {
		tokens := words(task.Purpose)
		weights := make([]float64, len(reference))
		for i, ref := range reference {
			if task.Role == ref.Role {
				weights[i] = limit + 1 + dice(bags[i], tokens)
			}
		}
		// The mask marks unavailable reference tasks. Descending masks
		// prevent a single prediction from matching multiple references.
		for mask := len(dp) - 1; mask >= 0; mask-- {
			for i, w := range weights {
				next := mask | 1<<i
				if w == 0 || next == mask || dp[next].score >= dp[mask].score+w {
					continue
				}
				a := dp[mask]
				a.score += w
				a.ids[k] = i + 1
				dp[next] = a
				if a.score > best.score {
					best = a
				}
			}
		}
	}
	return best.ids[:len(predicted)]
}

type edge struct{ from, to int }

func direct(tasks []freeform.Task) map[edge]bool {
	ids := make(map[string]int, len(tasks))
	for i, t := range tasks {
		if _, seen := ids[t.ID]; seen || t.ID == "" {
			panic("scoring: invalid task ID")
		}
		ids[t.ID] = i
	}
	edges := map[edge]bool{}
	for i, t := range tasks {
		for _, id := range t.Depends {
			j, ok := ids[id]
			e := edge{j, i}
			if !ok || j == i || edges[e] {
				panic("scoring: invalid task dependency")
			}
			edges[e] = true
		}
	}
	return edges
}

// Compare expects validated graphs with at most 12 tasks. The alignment
// gives a one-based reference index per prediction, or zero when unmatched.
func Compare(predicted, reference []freeform.Task) (Metrics, []int) {
	ids := align(predicted, reference)
	want, got := direct(reference), direct(predicted)
	m := Metrics{Expected: len(reference), Predicted: len(predicted), WantEdges: len(want), GotEdges: len(got)}
	for _, id := range ids {
		if id != 0 {
			m.Roles++
		}
	}
	for e := range got {
		if want[edge{ids[e.from] - 1, ids[e.to] - 1}] {
			m.Links++
		}
	}
	if m.Roles == m.Predicted && m.Roles == m.Expected && m.Links == m.WantEdges && m.Links == m.GotEdges {
		m.Exact = 1
	}
	return m.scored(), ids
}

func (m *Metrics) add(v Metrics) {
	m.Exact += v.Exact
	m.Roles += v.Roles
	m.Links += v.Links
	m.Expected += v.Expected
	m.Predicted += v.Predicted
	m.WantEdges += v.WantEdges
	m.GotEdges += v.GotEdges
}

func (m Metrics) scored() Metrics {
	if m.Expected+m.Predicted == 0 {
		return m
	}
	m.RoleF1 = 2 * float64(m.Roles) / float64(m.Expected+m.Predicted)
	// Two edgeless plans agree on dependencies but contribute no edge
	// counts when pooled with other prompts.
	m.EdgeF1 = 1
	if total := m.WantEdges + m.GotEdges; total != 0 {
		m.EdgeF1 = 2 * float64(m.Links) / float64(total)
	}
	m.Score = (m.RoleF1 + m.EdgeF1) / 2
	return m
}

// Pool computes both F1 scores from summed counts over prompts.
func Pool(rows []Metrics) Metrics {
	var m Metrics
	for _, row := range rows {
		m.add(row)
	}
	return m.scored()
}

// Bootstrap returns 95% percentile intervals for the pooled student score
// and its difference from baseline. Both slices must follow the same prompts.
func Bootstrap(student, baseline []Metrics) (ci, deltaCI [2]float64) {
	if len(student) != len(baseline) {
		panic("scoring: unpaired prompts")
	}
	if len(student) == 0 {
		return
	}
	const draws = 5000
	rng := rand.New(rand.NewSource(1))
	scores, deltas := make([]float64, draws), make([]float64, draws)
	for i := range draws {
		var s, b Metrics
		for range student {
			j := rng.Intn(len(student))
			s.add(student[j])
			b.add(baseline[j])
		}
		scores[i] = s.scored().Score
		deltas[i] = scores[i] - b.scored().Score
	}
	interval := func(values []float64) [2]float64 {
		slices.Sort(values)
		// Nearest ranks at 2.5% and 97.5%.
		return [2]float64{values[draws/40-1], values[39*draws/40-1]}
	}
	return interval(scores), interval(deltas)
}
