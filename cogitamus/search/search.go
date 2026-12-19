package search

import "errors"

// Move identifies a full legal turn in the caller's original tie order.
// Mark captures and promotions as Tactical. Priority only changes move order.
type Move[M comparable] struct {
	Action   M
	Priority int
	Tactical bool
}

// Position is evaluated from the current player's perspective. Supply every
// legal move in stable order. No moves means terminal. Forced disables the
// option to stand pat in a tactical extension (checks, mandatory captures).
type Position[M comparable] struct {
	Score  int32
	Moves  []Move[M]
	Forced bool
}

// Game describes alternating, zero-sum play. After must preserve the parent.
// For staticOnly=true the caller can omit move generation at the final horizon.
type Game[P any, M comparable] struct {
	Inspect func(p P, staticOnly bool) Position[M]
	After   func(p P, m M) P
}

// Plan charges one visit per examined move. Extra specifies the maximum
// tactical plies following Depth. ReuseReply tries a previous reply first
// only if legal here. It never reuses another position's evaluation.
type Plan struct {
	Depth, Extra, Visits int
	ReuseReply           bool
}

// Result returns only a completed root decision. On interruption, Used
// includes the partial pass, and Wasted is the cost of that pass alone.
type Result[M comparable] struct {
	Action              M
	Valid               bool
	Score               int64
	Depth, Used, Wasted int
}

const infinity int64 = 1 << 40

type walker[P any, M comparable] struct {
	game     Game[P, M]
	plan     Plan
	used     int
	reply    M
	hasReply bool
}

func (w *walker[P, M]) visit(p P, ply, depth, extra int, alpha, beta int64) (M, int64, bool) {
	var bestAction M
	horizon := depth == 0 && extra == 0
	node := w.game.Inspect(p, horizon)
	if horizon || len(node.Moves) == 0 {
		return bestAction, int64(node.Score), true
	}
	stand := depth == 0 && !node.Forced
	best := -infinity
	rank := len(node.Moves)
	if stand {
		best = int64(node.Score)
		if best >= beta {
			return bestAction, best, true
		}
		alpha = max(alpha, best)
	}
	// A cached refutation is a move ordering hint only.
	first := 0
	for i, m := range node.Moves {
		if ply == 1 && w.plan.ReuseReply && w.hasReply && w.reply == m.Action {
			first = i
			break
		}
		if m.Priority > node.Moves[first].Priority {
			first = i
		}
	}
	childDepth, childExtra := depth, extra
	if childDepth > 0 {
		childDepth--
	} else {
		childExtra--
	}
	for step := range node.Moves {
		i := step
		if step == 0 {
			i = first
		} else if step == first {
			i = 0
		}
		m := node.Moves[i]
		if stand && !m.Tactical {
			continue
		}
		if w.used == w.plan.Visits {
			return bestAction, 0, false
		}
		w.used++
		bound := alpha
		// Original earlier actions must win a tie. Widen the root window
		// by a single score unit so a cutoff cannot masquerade as a tie.
		if ply == 0 && best != -infinity && i < rank {
			bound--
		}
		_, child, ok := w.visit(w.game.After(p, m.Action), ply+1, childDepth, childExtra, -beta, -bound)
		if !ok {
			return bestAction, 0, false
		}
		score := -child
		if score > best || ply == 0 && score == best && i < rank {
			best, bestAction, rank = score, m.Action, i
		}
		if best >= beta {
			break
		}
		alpha = max(alpha, best)
	}
	if ply == 1 && w.plan.ReuseReply && rank < len(node.Moves) {
		w.reply, w.hasReply = bestAction, true
	}
	return bestAction, best, true
}

// Analyze performs one fixed-depth alpha-beta search. A nil admission
// callback to Iterate instead runs all increasing depths up to the limit.
func (g Game[P, M]) Analyze(root P, p Plan) (Result[M], error) {
	return g.run(root, p, p.Depth, nil)
}

// Iterate deepens from one ply. The optional callback may stop at any
// completed pass. All passes share one visit budget.
func (g Game[P, M]) Iterate(root P, p Plan, admit func(Result[M]) bool) (Result[M], error) {
	return g.run(root, p, 1, admit)
}

func (g Game[P, M]) run(root P, p Plan, start int, admit func(Result[M]) bool) (Result[M], error) {
	var r Result[M]
	if g.After == nil || g.Inspect == nil || p.Depth < 1 || p.Depth > 512 || p.Extra < 0 || p.Extra > 512-p.Depth || p.Visits < 0 {
		return r, errors.New("invalid search plan or game")
	}
	if len(g.Inspect(root, false).Moves) == 0 {
		return r, errors.New("no legal root moves")
	}
	w := walker[P, M]{game: g, plan: p}
	for d := start; d <= p.Depth; d++ {
		action, score, ok := w.visit(root, 0, d, p.Extra, -infinity, infinity)
		if !ok {
			r.Wasted = w.used - r.Used
			r.Used = w.used
			break
		}
		r = Result[M]{Action: action, Valid: true, Score: score, Depth: d, Used: w.used}
		if d == p.Depth || w.used == p.Visits || admit != nil && !admit(r) {
			break
		}
	}
	return r, nil
}
