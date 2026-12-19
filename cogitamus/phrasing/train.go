package phrasing

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"math/rand"
	"slices"
)

// Example is a labeled utterance, never a conversation or an evaluation result.
type Example struct{ Text, Op, Subject, Object, Extra string }
type sample struct {
	words []string
	op    int
	tags  []int
}

func label(e Example) (sample, error) {
	s := sample{words: tokens(e.Text)}
	s.tags = make([]int, len(s.words))
	if len(s.words) == 0 {
		return s, fmt.Errorf("empty example")
	}
	switch e.Op {
	case "where":
		s.op = 1
	case "locate":
		s.op = 2
	case "unknown":
		return s, nil
	default:
		return s, fmt.Errorf("unsupported operation")
	}
	for i, span := range []string{e.Subject, e.Object, e.Extra} {
		if i > 0 && s.op == 1 {
			break
		}
		v := tokens(span)
		start := -1
		for j := 0; j+len(v) <= len(s.words); j++ {
			if slices.Equal(s.words[j:j+len(v)], v) {
				if start != -1 {
					return s, fmt.Errorf("ambiguous label %q: %q", span, e.Text)
				}
				start = j
			}
		}
		if start < 0 || len(v) == 0 {
			return s, fmt.Errorf("missing label %q: %q", span, e.Text)
		}
		for j := start; j < start+len(v); j++ {
			if s.tags[j] != 0 {
				return s, fmt.Errorf("overlapping label %q: %q", span, e.Text)
			}
			s.tags[j] = i + 1
		}
	}
	return s, nil
}
func (t table) update(f []string, n, y int, rate float64) {
	_, p := t.score(f, n)
	p[y]--
	for _, k := range f {
		a := t[k]
		for i := range n {
			a[i] -= float32(rate * p[i])
		}
		t[k] = a
	}
}

// Fit is deterministic. Only a word's label counts in the training stream
// determine whether it is a cue. No held-out vocabulary is consulted.
func Fit(seed int64, data []Example) ([]byte, error) {
	return fit(seed, data, false)
}

// FitInitial reproduces the stricter cue filter from the first two panels.
func FitInitial(seed int64, data []Example) ([]byte, error) { return fit(seed, data, true) }

func fit(seed int64, data []Example, initial bool) ([]byte, error) {
	m := Model{map[string]bool{}, table{}, table{}}
	count, slots := map[string]int{}, map[string]int{}
	samples := make([]sample, len(data))
	for i, e := range data {
		s, err := label(e)
		if err != nil {
			return nil, err
		}
		samples[i] = s
		for j, w := range s.words {
			count[w]++
			if s.tags[j] == 1 || s.tags[j] == 2 {
				slots[w]++
			}
		}
	}
	for w, n := range count {
		// A rare copied occurrence (e.g. a determiner in a long destination)
		// should not erase a frequent context cue throughout the model.
		if n >= 4 && (slots[w] == 0 || (!initial && slots[w]*100 < n)) {
			m.Cues[w] = true
		}
	}
	for i, s := range samples {
		samples[i].words = m.encode(s.words)
	}
	rng := rand.New(rand.NewSource(seed))
	for _, rate := range []float64{.065, .045, .03, .018, .01} {
		rng.Shuffle(len(samples), func(i, j int) { samples[i], samples[j] = samples[j], samples[i] })
		for _, s := range samples {
			m.Intents.update(intent(s.words), 3, s.op, rate)
			if s.op == 0 {
				continue
			}
			for i, y := range s.tags {
				m.Roles.update(role(s.words, i, s.op), 4, y, rate)
			}
		}
	}
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	if err := json.NewEncoder(z).Encode(m); err != nil {
		return nil, err
	}
	if err := z.Close(); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}
