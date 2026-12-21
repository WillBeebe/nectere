package phrasing

import (
	"context"
	"regexp"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	"github.com/WillBeebe/nectere/v2/cogitamus/phrasing/internal/policy"
)

// Interpreter gets only the current utterance. It has no access to the bank.
type Interpreter interface {
	Interpret(context.Context, string) (meaning.Frame, error)
}

type Decision struct {
	Frame     meaning.Frame
	Source    string
	Consulted bool
	Failed    bool
}

var unsafeTurn = regexp.MustCompile(`\b(?:never|not|no|none|nobody|nothing|neither|nowhere|without|if|unless|instead|or|but|except|imagine|suppose|pretend|hypothetically|forget|undo|delete|erase|cancel|ignore|correction|sorry|wait|maybe|perhaps|possibly|probably|might|yesterday|tomorrow)\b|n't\b|[.!?;]\s+|[\r\n]`)
var asks = regexp.MustCompile(`\?|^(?:is|are|have|has|do|did|does|can|could|will|would|should|where|what|why|who|when|how|which)\b|\b(?:may|might|could|would|should|guess|think|wish|plan|want|going to|please|don't|and|then)\b`)
var invalidName = regexp.MustCompile(`^(?:my|our|your|the|a|an|it|them|they|there|that|this|those|these|something|anything|everything|someone|you|me|i|he|she|we)\b|\b(?:is|are|am|did|does|would|could|should|was|were|and|or|where|what)\b`)

func permitted(text string) bool {
	return len(text) <= 1024 && !unsafeTurn.MatchString(strings.ReplaceAll(strings.ToLower(text), "’", "'"))
}

// All proposed slots must be nonoverlapping literal tokens from this turn.
// Treat the output of either model as untrusted data, even at high confidence.
func grounded(text string, words []string, f meaning.Frame) bool {
	if f.Time != "" || f.Subject == "" {
		return false
	}
	n := 1
	switch f.Op {
	case "where":
		if f.Object != "" || f.Extra != "" {
			return false
		}
	case "locate":
		if asks.MatchString(strings.ToLower(text)) || f.Subject == f.Object {
			return false
		}
		switch f.Extra {
		case "in", "on", "at", "inside", "by", "beside", "under", "over", "near", "behind", "above", "below", "outside", "against", "next to", "in front of":
		default:
			return false
		}
		n = 3
	default:
		return false
	}
	spans := []string{f.Subject, f.Object, f.Extra}
	taken := make([]bool, len(words))
	for i, span := range spans[:n] {
		v := tokens(span)
		if len(v) == 0 || len(v) > 6 || len(span) > 100 || strings.Join(v, " ") != span || i < 2 && invalidName.MatchString(span) {
			return false
		}
		start := -1
		for j := 0; j+len(v) <= len(words); j++ {
			if slices.Equal(v, words[j:j+len(v)]) {
				if start >= 0 {
					return false
				}
				start = j
			}
		}
		if start < 0 {
			return false
		}
		for j := start; j < start+len(v); j++ {
			if taken[j] {
				return false
			}
			taken[j] = true
		}
	}
	return true
}

// Resolve runs once for a final, otherwise unsupported turn. A remote model
// never supplies an answer, a command or a write. Fari decides every route.
func Resolve(ctx context.Context, text string, second Interpreter) Decision {
	return frozen().Resolve(ctx, text, second)
}

func (m *Model) Resolve(ctx context.Context, text string, second Interpreter) Decision {
	return m.resolve(ctx, text, meaning.Frame{}, second)
}

// Check compares a direct parser's location with the learned reader before
// either sees a memory. A disagreement requests an independent interpretation
// of the same words. Neither earlier guess is included in that request.
func Check(ctx context.Context, text string, base meaning.Frame, second Interpreter) Decision {
	if base.Op != "locate" {
		return Decision{}
	}
	return frozen().resolve(ctx, text, base, second)
}

func (m *Model) resolve(ctx context.Context, text string, base meaning.Frame, second Interpreter) Decision {
	words := tokens(text)
	allowed := len(words) >= 3 && len(words) <= 32 && permitted(text)
	var d Decision
	var f meaning.Frame
	if allowed {
		if base.Op == "locate" {
			base.Subject, base.Object = strings.ToLower(base.Subject), strings.ToLower(base.Object)
			f = base
		} else {
			f = m.predict(words)
		}
	}
	for {
		literal := grounded(text, words, f)
		checking := base.Op != "" && !d.Consulted
		agrees := checking && literal && m.agrees(words, base)
		supported, err := policy.Supported(literal, checking, agrees)
		if err != nil {
			return d
		}
		action, err := policy.Route(allowed, supported, f.Op == "where", second != nil && !d.Consulted)
		if err != nil || ctx.Err() != nil {
			return d
		}
		switch action {
		case policy.ActionConsult:
			d.Consulted = true
			f, err = second.Interpret(ctx, text)
			if err != nil {
				d.Failed = true
				return d
			}
		case policy.ActionRead, policy.ActionAsk:
			f.Uncertain = action == policy.ActionAsk
			d.Source = "local"
			if d.Consulted {
				d.Source = "assistant"
				f.Confidence = 0
			}
			d.Frame = f
			return d
		default:
			return d
		}
	}
}
