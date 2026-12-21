package parallel

import (
	"context"
	"errors"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
	"github.com/WillBeebe/nectere/v2/cogitamus/parallel/internal/policy"
	"github.com/WillBeebe/nectere/v2/cogitamus/reconsider"
)

// Votes preserves reader order regardless of completion order. The zero value
// of T can be a legitimate choice, for instance branch zero or an abstention.
type Votes[T comparable] struct {
	Votes [3]T `json:"votes"`
	Calls int  `json:"calls"`
}

func (b Votes[T]) Winner(unanimous bool) (T, bool) {
	var zero T
	a, c, d := b.Votes[0], b.Votes[1], b.Votes[2]
	if b.Calls != 3 && (b.Calls != 2 || unanimous || a != c) {
		return zero, false
	}
	choice, err := policy.Quorum(true, a == c, a == d, c == d, unanimous)
	if err == nil {
		switch choice {
		case policy.ChoiceFirst:
			return a, true
		case policy.ChoiceSecond:
			return c, true
		}
	}
	return zero, false
}

// Collect evaluates an authorized three-reader panel. When deferThird is
// set, the first pair can settle a majority. Never accept partial results
// after cancellation or a reader failure.
func Collect[T comparable](ctx context.Context, allowed, deferThird, concurrent bool, read func(int) (T, error)) (Votes[T], error) {
	var b Votes[T]
	if !allowed {
		return b, nil
	}
	if err := ctx.Err(); err != nil {
		return b, err
	}
	if read == nil {
		return b, errors.New("parallel: missing reader")
	}
	b.Calls = 3
	if deferThird {
		b.Calls = 2
	}
	workers := 1
	if concurrent {
		workers = b.Calls
	}
	var errs [3]error
	lookahead.Wave(b.Calls, workers, func(i int) {
		b.Votes[i], errs[i] = read(i)
	})
	if err := errors.Join(errs[0], errs[1], errs[2], ctx.Err()); err != nil {
		return Votes[T]{}, err
	}
	if deferThird {
		need, err := reconsider.Consult(allowed, b.Votes[0] == b.Votes[1])
		if err != nil {
			return Votes[T]{}, err
		}
		if need {
			b.Votes[2], err = read(2)
			if err = errors.Join(err, ctx.Err()); err != nil {
				return Votes[T]{}, err
			}
			b.Calls++
		}
	}
	return b, nil
}
