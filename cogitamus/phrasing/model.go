// Package phrasing proposes bounded interpretations of unfamiliar speech.
// Model scores measure relative preferences, never authority to store facts.
package phrasing

import (
	"bytes"
	"compress/gzip"
	_ "embed"
	"encoding/json"
	"math"
	"regexp"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	"github.com/WillBeebe/nectere/v2/cogitamus/phrasing/internal/policy"
)

//go:embed weights.json.gz
var weights []byte

// One softmax picks a task. Another tags literal spans using that task as context.
type row [4]float32
type table map[string]row
type Model struct {
	Cues           map[string]bool
	Intents, Roles table
}

var frozen = sync.OnceValue(func() *Model {
	m, err := Load(weights)
	if err != nil {
		panic(err)
	}
	return m
})

// Warm eagerly decodes the embedded phrasing weights so the first unfamiliar
// spoken turn incurs zero cold decompression latency.
func Warm() {
	_ = frozen()
}

// Load replays a trusted, archived reader without changing the live one.
func Load(data []byte) (*Model, error) {
	z, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer z.Close()
	var m Model
	if err = json.NewDecoder(z).Decode(&m); err != nil {
		return nil, err
	}
	return &m, nil
}

var word = regexp.MustCompile(`[a-z0-9]+(?:['-][a-z0-9]+)*`)

func tokens(text string) []string {
	return word.FindAllString(strings.ReplaceAll(strings.ToLower(text), "’", "'"), -1)
}

// Replace open-class words by a shared symbol for scoring only. The decoder
// always copies from the original tokens, including unseen names.
func (m *Model) encode(words []string) []string {
	x := make([]string, len(words))
	for i, w := range words {
		x[i] = "*"
		if m.Cues[w] {
			x[i] = w
		}
	}
	return x
}
func intent(x []string) []string {
	f := []string{"bias", "^" + x[0], "$" + x[len(x)-1]}
	for i, w := range x {
		f = append(f, w)
		if i > 0 {
			f = append(f, x[i-1]+" "+w)
		}
	}
	return f
}
func role(x []string, i, op int) []string {
	at := func(j int) string {
		if j < 0 {
			return "^"
		}
		if j >= len(x) {
			return "$"
		}
		return x[j]
	}
	a, b, c, d, e := at(i-2), at(i-1), at(i), at(i+1), at(i+2)
	k := string(rune('0' + op))
	return []string{"bias", k, "w" + c, k + c, "l" + b, "r" + d, "L" + a, "R" + e, "l" + b + " " + c, "r" + c + " " + d,
		k + b + " " + c + " " + d, "x" + b + " " + d, "p" + a + " " + b, "n" + d + " " + e}
}
func (t table) score(f []string, n int) (int, [4]float64) {
	var p [4]float64
	for _, k := range f {
		for i, w := range t[k] {
			p[i] += float64(w)
		}
	}
	best := 0
	for i := 1; i < n; i++ {
		if p[i] > p[best] {
			best = i
		}
	}
	high := p[best]
	var z float64
	for i := range n {
		p[i] = math.Exp(p[i] - high)
		z += p[i]
	}
	for i := range n {
		p[i] /= z
	}
	return best, p
}
func (m *Model) predict(words []string) meaning.Frame {
	x := m.encode(words)
	op, p := m.Intents.score(intent(x), 3)
	if op == 0 {
		return meaning.Frame{}
	}
	var spans [4]string
	weakest := 1.
	prev := 0
	for i, w := range words {
		tag, q := m.Roles.score(role(x, i, op), 4)
		if tag != 0 {
			if spans[tag] != "" && prev != tag {
				return meaning.Frame{}
			}
			if spans[tag] != "" {
				spans[tag] += " "
			}
			spans[tag] += w
		}
		weakest = min(weakest, q[tag])
		prev = tag
	}
	ok, _ := policy.Confident(uint64(1000*p[op]), uint64(1000*weakest))
	if !ok {
		return meaning.Frame{}
	}
	return meaning.Frame{Op: []string{"unknown", "where", "locate"}[op], Subject: spans[1], Object: spans[2], Extra: spans[3], Confidence: p[op], Uncertain: op == 2}
}

// When the original grammar already identified a literal relation, use the
// location head directly to check both copied spans, including their limits.
// The same noun tokens must be selected independently in both readings.
func (m *Model) agrees(words []string, base meaning.Frame) bool {
	x := m.encode(words)
	want := make([]int, len(words))
	for i, span := range []string{base.Subject, base.Object} {
		v := tokens(span)
		for j := 0; j+len(v) <= len(words); j++ {
			if strings.Join(words[j:j+len(v)], " ") == span {
				for k := range v {
					want[j+k] = i + 1
				}
			}
		}
	}
	for i := range x {
		tag, p := m.Roles.score(role(x, i, 2), 4)
		if tag == 3 {
			tag = 0
		}
		if want[i] != tag || (tag != 0 && p[tag] < .5) {
			return false
		}
	}
	return true
}
