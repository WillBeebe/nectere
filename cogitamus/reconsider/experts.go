package reconsider

import (
	"math"
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/cogitamus/reconsider/internal/policy"
)

// Experts are text-only proposals. A caller must independently authorize the
// item catalog, settle disagreements and verify a route before answering.
type Experts struct {
	Context  Gate               `json:"context"`
	Contrast map[string]float64 `json:"contrast"`
}

// joinWords considers split ASR tokens only for long names. Require a shared
// first letter and an exact, one-edit or consonant match, allowing an extra h
// at a word boundary. Preserve exact token mentions and reject ambiguous joins.
func joinWords(words, names []string) []string {
	var out []string
	for i := 0; i+1 < len(words); i++ {
		a, b := words[i], words[i+1]
		if len(a) < 3 || len(b) < 2 || slices.Contains(names, a) || slices.Contains(names, b) {
			continue
		}
		match := ""
		for _, name := range names {
			n := len(name)
			if n < 6 || name[0] != a[0] || len(a)+len(b) < n-1 || len(a)+len(b) > n+1 {
				continue
			}
			pair := a + strings.TrimPrefix(b, "h")
			if pair != name && !oneEdit(pair, name) && !sameSkeleton(pair, name) {
				continue
			}
			if match != "" {
				match = ""
				break
			}
			match = name
		}
		if match != "" {
			if out == nil {
				out = slices.Clone(words)
			}
			out[i] = match
			out = append(out[:i+1], out[i+2:]...)
			words = out
		}
	}
	return words
}

func sameSkeleton(a, b string) bool {
	next := func(s string, i int) int {
		for i < len(s) && strings.IndexByte("aeiou", s[i]) >= 0 {
			i++
		}
		return i
	}
	i, j := next(a, 0), next(b, 0)
	count := 0
	for i < len(a) && j < len(b) {
		if a[i] != b[j] {
			return false
		}
		count++
		i, j = next(a, i+1), next(b, j+1)
	}
	return count >= 4 && i == len(a) && j == len(b)
}

// Class features share training signal across synonymous clues. Their signs
// and magnitudes depend on the training examples and candidate position.
func cue(w string) string {
	switch w {
	case "where", "whereabouts", "location", "place", "room", "directions", "nearby", "anywhere", "somewhere":
		return "place"
	case "find", "locate", "looking", "look", "get", "borrow", "grab", "search", "point", "fetch", "track", "seeking", "spot", "lend", "pick", "show", "direct":
		return "seek"
	case "need", "use", "want", "wanting", "after", "like", "require":
		return "desire"
	case "i", "we", "me", "you", "us":
		return "person"
	case "have", "has", "got", "own", "already", "brought", "carrying", "found", "holding":
		return "possess"
	case "my", "mine", "your", "our", "their", "her", "his", "'s", "specific", "particular":
		return "owner"
	case "not", "no", "don't", "never", "without", "didn't", "isn't", "cannot", "can't", "won't", "neither", "avoid", "skip", "except", "excluding":
		return "negative"
	case "cancel", "stop", "ignore", "disregard", "forget", "bother", "nevermind", "withdraw", "hold", "drop", "scratch":
		return "withdraw"
	case "sorry", "actually", "correction", "change", "correct", "mean", "meant", "make", "rephrase", "wait":
		return "repair"
	case "rather", "instead", "than", "opposed", "versus":
		return "contrast"
	case "and", "or", "also", "both", "alongside", "together", "plus", "either":
		return "plural"
	case "what", "who", "whose", "which", "why", "when", "how", "explain":
		return "other"
	case "a", "an", "any", "another", "some":
		return "indef"
	case "said", "asked", "asking", "wondered", "heard", "told":
		return "reported"
	case "remember", "remind", "put", "move", "bring", "left", "stored", "keeping", "placed", "took":
		return "mutation"
	}
	return ""
}

type span struct {
	name string
	keys []string
}

// Score a whole turn relative to one candidate. Treat an intervening item
// as a boundary, preserving which side a correction or contrast came from.
func spans(words, names []string) []span {
	ms := mentions(words, names, true)
	var out []span
	for i, item := range ms {
		if item == "" || slices.Contains(ms[:i], item) {
			continue
		}
		keys := make([]string, 0, len(words)*5+4)
		keys = append(keys, "bias")
		left, right := -1, len(ms)
		for j, m := range ms {
			if m == "" || m == item {
				continue
			}
			if j < i {
				left = j
			} else if j < right {
				right = j
			}
		}
		if left >= 0 {
			keys = append(keys, "later")
		}
		if right < len(ms) {
			keys = append(keys, "earlier")
		}
		for j, w := range words {
			if ms[j] != "" {
				continue
			}
			side := "pre/"
			if j > i {
				side = "post/"
			}
			if left >= 0 && j > left && j < i {
				side = "to/"
			}
			if right < len(ms) && j < right && j > i {
				side = "from/"
			}
			keys = append(keys, side+w)
			if k := cue(w); k != "" {
				keys = append(keys, "all#"+k, side+"#"+k)
				if i-j == 1 {
					keys = append(keys, "adjacent#"+k)
				}
				if j > 0 && ms[j-1] == "" {
					if prev := cue(words[j-1]); prev != "" {
						keys = append(keys, side+prev+"#"+k)
					}
				}
			}
		}
		out = append(out, span{item, keys})
	}
	return out
}

// Conditional softmax. The null decision has fixed logit zero and
// competes with every mentioned item in the same denominator.
func probabilities(weights map[string]float64, options []span, p []float64) float64 {
	high := 0.0
	for i, c := range options {
		p[i] = 0
		for _, k := range c.keys {
			p[i] += weights[k]
		}
		high = max(high, p[i])
	}
	decline := modelExp(-high)
	total := decline
	for i := range options {
		p[i] = modelExp(p[i] - high)
		total += p[i]
	}
	for i := range options {
		p[i] /= total
	}
	return decline / total
}

// FitExperts trains independent binary and joint conditional models. Neither
// reads the original parser's signals, the catalog's locations or any graph.
func FitExperts(rows []Example, names []string) Experts {
	e := Experts{Context: Fit(rows, names, false), Contrast: map[string]float64{}}
	options := make([][]span, len(rows))
	for i, r := range rows {
		if n := len(r.Words); n > 0 && n <= 32 {
			options[i] = spans(r.Words, names)
		}
	}
	rng := rand.New(rand.NewPCG(719, 183))
	var p [32]float64
	for pass := range 10 {
		rate := .06 / math.Sqrt(float64(pass+1))
		for _, i := range rng.Perm(len(rows)) {
			probabilities(e.Contrast, options[i], p[:])
			for j, c := range options[i] {
				grad := -p[j]
				if c.name == rows[i].Target {
					grad++
				}
				for _, k := range c.keys {
					e.Contrast[k] = math.FMA(rate, grad, e.Contrast[k])
				}
			}
		}
	}
	return e
}

// Decide returns a proposed kind or an empty item for abstention.
// Index 0 uses the contextual binary gate and 1 the joint span scorer.
// A caller supplies only authorized catalog names. Neither proposal grants
// access or independently requests an additional parser invocation.
func (e Experts) Decide(index int, words, names []string) Decision {
	if len(words) == 0 || len(words) > 32 || index < 0 || index > 1 {
		return Decision{}
	}
	words = joinWords(words, names)
	if index == 0 {
		if e.Context.Neural {
			return Decision{}
		}
		d := e.Context.Decide(Hearing{Words: words}, names, true, false)
		d.Retry = false
		return d
	}
	if len(e.Contrast) == 0 {
		return Decision{}
	}
	options := spans(words, names)
	var p [32]float64
	decline := probabilities(e.Contrast, options, p[:])
	if math.IsNaN(decline) {
		return Decision{}
	}
	var d Decision
	other := decline
	for j, c := range options {
		if p[j] > d.Score {
			other = max(other, d.Score)
			d.Item, d.Score = c.name, p[j]
		} else {
			other = max(other, p[j])
		}
	}
	d.Lead = max(0, d.Score-other)
	a, err := policy.Choose(true, true, uint64(1000*d.Score), uint64(1000*d.Lead), false)
	if err != nil || a != policy.ActionKeep {
		d.Item = ""
	}
	return d
}
