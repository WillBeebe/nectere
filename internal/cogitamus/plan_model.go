package cogitamus

import (
	"bytes"
	_ "embed"
	"encoding/binary"
	"errors"
	"slices"
	"strings"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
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

var planSlot = newF32Slot[planNetwork](
	"plan.f32",
	planCheckpoint,
	"nectere/cogitamus/plan/v1: vocab->(intent,pair,order)",
	"cogitamus-plan-v1-",
	decodePlanNetwork,
)

// PlanModelID returns a stable identifier binding the active planner weights.
func PlanModelID() string { return planSlot.modelID() }

// PlanModelStatus returns redacted Layer 3 provenance telemetry for plan.f32.
func PlanModelStatus() overlay.F32LoadStatus { return planSlot.slotStatus() }

func planDecoder() *planNetwork {
	return planSlot.get()
}

func decodePlanNetwork(raw []byte) (*planNetwork, error) {
	header, weights, ok := bytes.Cut(raw, []byte{10})
	if !ok {
		return nil, errors.New("cogitamus: missing planner vocabulary")
	}
	toks := strings.Fields(string(header))
	if len(toks) == 0 || len(toks) > 65535 {
		return nil, errors.New("cogitamus: invalid planner vocabulary size")
	}
	floatCount := len(toks)*16 +
		int(roleCount)*16 + int(roleCount) +
		16*(2*int(roleCount)+1) + 16 +
		2*16 + 2
	if len(weights) != floatCount*4 {
		return nil, errors.New("cogitamus: invalid planner weights size")
	}
	if err := validateFiniteFloat32Slice(weights); err != nil {
		return nil, err
	}

	r := bytes.NewReader(weights)
	n := &planNetwork{words: make(map[string]planWord, len(toks))}
	read := func(v any) error {
		if err := binary.Read(r, binary.LittleEndian, v); err != nil {
			return errors.New("cogitamus: invalid planner checkpoint binary")
		}
		return nil
	}
	for _, tok := range toks {
		word := planWord{verb: tok[0] >= 'A' && tok[0] <= 'Z'}
		if err := read(&word.projection); err != nil {
			return nil, err
		}
		key := strings.ToLower(tok)
		if _, dup := n.words[key]; dup {
			return nil, errors.New("cogitamus: duplicate planner vocab word")
		}
		n.words[key] = word
	}
	for _, dst := range []any{&n.Intent, &n.IntentBias, &n.Pair, &n.PairBias, &n.Order, &n.OrderBias} {
		if err := read(dst); err != nil {
			return nil, err
		}
	}
	if r.Len() != 0 {
		return nil, errors.New("cogitamus: unexpected planner weights")
	}
	return n, nil
}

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
	bestIdx := slices.Index(scores[:], slices.Max(scores[:]))
	if bestIdx < 0 {
		bestIdx = 0
	}
	out.role = planRole(bestIdx)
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
