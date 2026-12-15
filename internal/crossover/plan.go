// Package crossover designs model assignments and measures completed trials.
// Its inputs are data only. It does not consult or change a live scheduler.
package crossover

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

type Plan struct {
	Seed     string   `json:"seed"`
	Subjects []string `json:"subjects"`
	Models   []string `json:"models"`
	Rounds   int      `json:"rounds"`
}

type Schedule struct {
	Rounds []map[string]string `json:"rounds"`
}

func label(s string) bool {
	return s != "" && len(s) <= 256 && utf8.ValidString(s) && strings.TrimSpace(s) == s && strings.IndexFunc(s, unicode.IsControl) < 0
}

func canonical(values []string) ([]string, error) {
	keys := slices.Clone(values)
	slices.Sort(keys)
	for i, key := range keys {
		if !label(key) || i > 0 && keys[i-1] == key {
			return nil, errors.New("subject and model labels must be nonempty, distinct and at most 256 bytes")
		}
	}
	return keys, nil
}

// Allocate makes an independently permuted Latin square for each group of
// len(models) subjects. A final partial square contributes at most one extra
// assignment per model each round. A new random column order each cycle keeps
// the coverage guarantee without repeating the last column at the boundary.
func Allocate(p Plan) (Schedule, error) {
	const maxAssignments = 1_000_000
	n, m := len(p.Subjects), len(p.Models)
	if !label(p.Seed) || n < 1 || n > 10_000 || m < 1 || m > 1_000 || p.Rounds < 1 || p.Rounds > 10_000 || p.Rounds > maxAssignments/n {
		return Schedule{}, errors.New("expected a seed and positive subject, model and round counts within plan limits")
	}
	subjects, err := canonical(p.Subjects)
	if err != nil {
		return Schedule{}, err
	}
	models, err := canonical(p.Models)
	if err != nil {
		return Schedule{}, err
	}
	rng := rand.New(rand.NewChaCha8(sha256.Sum256([]byte("nectere-crossover/v1\x00" + p.Seed))))
	rng.Shuffle(n, func(i, j int) { subjects[i], subjects[j] = subjects[j], subjects[i] })
	// Fix all row and model permutations before drawing round orders. Extending
	// the requested horizon must never disturb an existing schedule prefix.
	labels := make([][]int, (n+m-1)/m)
	for i := range labels {
		labels[i] = rng.Perm(m)
	}
	out := Schedule{Rounds: make([]map[string]string, p.Rounds)}
	for i := range out.Rounds {
		out.Rounds[i] = make(map[string]string, n)
	}
	last := make([]int, len(labels))
	for start := 0; start < p.Rounds; start += m {
		for g, permutation := range labels {
			order := rng.Perm(m)
			if m > 1 && start > 0 && order[0] == last[g] {
				j := 1 + rng.IntN(m-1)
				order[0], order[j] = order[j], order[0]
			}
			last[g] = order[m-1]
			group := subjects[g*m : min(n, (g+1)*m)]
			for r, offset := range order[:min(m, p.Rounds-start)] {
				for i, subject := range group {
					out.Rounds[start+r][subject] = models[permutation[(i+offset)%m]]
				}
			}
		}
	}
	return out, nil
}

// ReadPlan requires exactly one JSON document. Avoid reflecting input values
// into errors, which may be collected as operational logs.
func ReadPlan(r io.Reader) (Schedule, error) {
	const limit = 4 << 20
	input := &io.LimitedReader{R: r, N: limit + 1}
	dec := json.NewDecoder(input)
	dec.DisallowUnknownFields()
	var p Plan
	if dec.Decode(&p) != nil || dec.Decode(new(any)) != io.EOF || input.N == 0 {
		return Schedule{}, errors.New("expected one plan JSON object of at most 4 MiB")
	}
	return Allocate(p)
}
