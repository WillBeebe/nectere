// Package reconsider ranks alternative readings of a request over an
// authorized item catalog. It never uses location evidence to infer intent.
package reconsider

import (
	"math"
	"math/rand/v2"
	"slices"
	"strconv"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	"github.com/WillBeebe/nectere/v2/cogitamus/reconsider/internal/policy"
)

type Hearing struct {
	Words   []string
	First   meaning.Frame
	Where   float64
	Subject []float64
}
type Example struct {
	Hearing
	Target string // Empty means decline any-instance lookup.
}
type Gate struct {
	Neural  bool               `json:"use_parser_signals"`
	Weights map[string]float64 `json:"weights"`
}
type Decision struct {
	Item  string  `json:"item,omitempty"`
	Score float64 `json:"score"`
	Lead  float64 `json:"lead"`
	Retry bool    `json:"retry,omitempty"`
}

func oneEdit(a, b string) bool {
	if len(a) > len(b) {
		a, b = b, a
	}
	if len(a) < 5 || len(b) > len(a)+1 {
		return false
	}
	for i := 0; i < len(a); i++ {
		if a[i] != b[i] {
			if len(a) == len(b) {
				return a[i+1:] == b[i+1:]
			}
			return a[i:] == b[i+1:]
		}
	}
	return len(b) > len(a)
}

// Names are canonical lower-case words, available before the first read.
// An exact hit takes precedence over a spelling neighbor. Never break
// ambiguous spelling ties by catalog order.
func mentions(words, names []string, fuzzy bool) []string {
	out := make([]string, len(words))
	for i, w := range words {
		if slices.Contains(names, w) {
			out[i] = w
			continue
		}
		if !fuzzy {
			continue
		}
		for _, name := range names {
			if oneEdit(w, name) {
				if out[i] != "" {
					out[i] = ""
					break
				}
				out[i] = name
			}
		}
	}
	return out
}
func Unique(words, names []string) string {
	item := ""
	for _, w := range mentions(words, names, false) {
		if w == "" {
			continue
		}
		if item != "" && w != item {
			return ""
		}
		item = w
	}
	return item
}

// A valid frame belongs to a single kind and contains no extra qualifiers.
func Item(f meaning.Frame, names []string) string {
	if f.Uncertain || f.Op != "where" || f.Time != "" || f.Extra != "" || f.Object != "" || !slices.Contains(names, f.Subject) {
		return ""
	}
	return f.Subject
}

type feature struct {
	key   string
	value float64
}
type candidate struct {
	item     string
	features []feature
}

func (g Gate) candidates(h Hearing, names []string) []candidate {
	if len(h.Words) == 0 || len(h.Words) > 32 || g.Neural && len(h.Subject) != len(h.Words) {
		return nil
	}
	ms := mentions(h.Words, names, true)
	var out []candidate
	for i, item := range ms {
		if item == "" || slices.Contains(ms[:i], item) {
			continue
		}
		seq := slices.Clone(h.Words)
		var f []feature
		add := func(key string) { f = append(f, feature{key, 1}) }
		add("intercept")
		for j, m := range ms {
			if m != "" {
				seq[j] = "OTHER"
			}
			if m == item {
				seq[j] = "THIS"
			}
		}
		for j, w := range seq {
			add("word/" + w)
			if j > 0 {
				add("pair/" + seq[j-1] + " " + w)
			}
			if j != i {
				part := "before/"
				if j > i {
					part = "after/"
				}
				add(part + w)
				if j-i >= -3 && j-i <= 3 {
					add("at/" + strconv.Itoa(j-i) + "/" + w)
				}
			}
		}
		if g.Neural {
			add("op/" + h.First.Op)
			if h.First.Uncertain {
				add("unconfirmed")
			}
			if Item(h.First, names) == item {
				add("match")
			}
			f = append(f, feature{"where", h.Where}, feature{"subject", h.Subject[i]}, feature{"confidence", h.First.Confidence})
		}
		out = append(out, candidate{item, f})
	}
	return out
}
func (g Gate) probability(x candidate) float64 {
	s := 0.0
	for _, f := range x.features {
		s = math.FMA(g.Weights[f.key], f.value, s)
	}
	return 1 / (1 + modelExp(-s))
}

// Fit a binary logistic model for each mentioned item's eligibility.
// The training label is the intended kind, never the existence of a route.
func Fit(rows []Example, names []string, neural bool) Gate {
	g := Gate{neural, map[string]float64{}}
	type sample struct {
		c      candidate
		target float64
	}
	var set []sample
	for _, r := range rows {
		for _, c := range g.candidates(r.Hearing, names) {
			y := 0.0
			if r.Target == c.item {
				y = 1
			}
			set = append(set, sample{c, y})
		}
	}
	random := rand.New(rand.NewPCG(8342, 731))
	for epoch := range 12 {
		rate := .075 / math.Sqrt(float64(epoch+1))
		for _, idx := range random.Perm(len(set)) {
			x := set[idx]
			step := rate * (x.target - g.probability(x.c))
			for _, f := range x.c.features {
				g.Weights[f.key] = math.FMA(step, f.value, g.Weights[f.key])
			}
		}
	}
	return g
}

// Decide selects a single interpretation before search. Retry says to run
// the parser again on a canonical question and require a matching preview.
// Allowed is supplied independently by the caller. A zero Item means stop.
func (g Gate) Decide(h Hearing, names []string, allowed, strict bool) Decision {
	if !allowed || len(g.Weights) == 0 {
		return Decision{}
	}
	var best, second float64
	var item string
	for _, c := range g.candidates(h, names) {
		p := g.probability(c)
		if math.IsNaN(p) {
			return Decision{}
		}
		if p > best {
			item = c.item
			second = best
			best = p
		} else if p > second {
			second = p
		}
	}
	d := Decision{Score: best, Lead: best - second}
	action, err := policy.Choose(allowed, Item(h.First, names) == item, uint64(1000*best), uint64(1000*d.Lead), strict)
	if err != nil || action == policy.ActionClarify || item == "" {
		return d
	}
	d.Item = item
	d.Retry = action == policy.ActionReconsider
	return d
}

func (d Decision) Resolve(first meaning.Frame, retry func(string) meaning.Frame) meaning.Frame {
	if d.Item != "" {
		f := first
		if d.Retry {
			if retry == nil {
				return meaning.Frame{Uncertain: true}
			}
			f = retry(d.Item)
		}
		if Item(f, []string{d.Item}) == d.Item {
			return f
		}
	}
	return meaning.Frame{Uncertain: true}
}
