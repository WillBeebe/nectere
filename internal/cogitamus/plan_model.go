package cogitamus

import (
	"bytes"
	_ "embed"
	"encoding/binary"
	"slices"
	"strings"
	"sync"
	"unicode"
)

// Frozen semantic and dependency heads trained on authored lessons.
// Rebuild with experiments/latent-coordination/cogito/local.sh lessons/train_planner.py.
// Capitalized entries in the header mark possible English imperatives.
//
//go:embed plan.f32
var planCheckpoint []byte

type planWord struct {
	projection [16]float32
	verb       bool
}

type planNetwork struct {
	words      map[string]planWord
	Intent     [roleCount][16]float32
	IntentBias [roleCount]float32
	Pair       [16][2*roleCount + 1]float32
	PairBias   [16]float32
	Order      [2][16]float32
	OrderBias  [2]float32
}

var planDecoder = sync.OnceValue(func() *planNetwork {
	header, weights, ok := bytes.Cut(planCheckpoint, []byte{10})
	if !ok {
		panic("missing Cogitamus planner vocabulary")
	}
	r := bytes.NewReader(weights)
	n := &planNetwork{words: make(map[string]planWord)}
	read := func(v any) {
		if err := binary.Read(r, binary.LittleEndian, v); err != nil {
			panic("invalid Cogitamus planner checkpoint")
		}
	}
	for _, tok := range strings.Fields(string(header)) {
		word := planWord{verb: tok[0] >= 'A' && tok[0] <= 'Z'}
		read(&word.projection)
		n.words[strings.ToLower(tok)] = word
	}
	read(&n.Intent)
	read(&n.IntentBias)
	read(&n.Pair)
	read(&n.PairBias)
	read(&n.Order)
	read(&n.OrderBias)
	if r.Len() != 0 {
		panic("unexpected Cogitamus planner weights")
	}
	return n
})

type prediction struct {
	role                  planRole
	imperative, reference bool
}

// Match the training projection with up to one unit of context distributed
// over known words. Leading polite phrases need no vocabulary entries.
func (n *planNetwork) predictRole(text string) prediction {
	var out prediction
	var cue, context [16]float32
	count := 0
	words := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsNumber(r) })
	for i, w := range words {
		switch w {
		case "it", "them", "these", "those", "that", "its", "their":
			out.reference = true
		}
		token, ok := n.words[w]
		if !ok {
			continue
		}
		if !out.imperative && token.verb && i < 5 && count == 0 {
			cue = token.projection
			out.imperative = true
			continue
		}
		for j, f := range token.projection {
			context[j] += f
		}
		count++
	}
	if count == 0 && !out.imperative {
		// Leave an unknown subject at the conservative scoping role.
		return out
	}
	for i, v := range cue {
		cue[i] = max(0, 3*v+context[i]/float32(max(1, count)))
	}
	var scores [roleCount]float32
	for i, w := range n.Intent {
		scores[i] = dot(w[:], cue[:], n.IntentBias[i])
	}
	out.role = planRole(slices.Index(scores[:], slices.Max(scores[:])))
	return out
}

// The edge head infers whether the next task consumes the previous output
// when a conjunction leaves this open. Explicit user order always wins.
func (n *planNetwork) follows(prev planRole, next prediction) bool {
	var x [2*roleCount + 1]float32
	x[prev], x[roleCount+next.role] = 1, 1
	if next.reference {
		x[2*roleCount] = 1
	}
	var h [16]float32
	for i, w := range n.Pair {
		h[i] = max(0, dot(w[:], x[:], n.PairBias[i]))
	}
	return dot(n.Order[1][:], h[:], n.OrderBias[1]) > dot(n.Order[0][:], h[:], n.OrderBias[0])
}
