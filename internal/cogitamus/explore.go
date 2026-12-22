package cogitamus

import (
	"context"
	_ "embed"
	"errors"
	"math"
	"sync"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
	panel "github.com/WillBeebe/nectere/v2/cogitamus/parallel"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

// Three independently fitted readouts share the frozen Cogitamus encoder.
// Each estimates new upstream tasks reachable with one branch visit.
//
//go:embed explorers.f32
var graphWeights []byte

var graphHeads = sync.OnceValue(func() *[3][25]float32 {
	return taperWeights[[3][25]float32](graphWeights)
})

const (
	MaxBranches      = 8 // original replay protocol
	MaxSwarmBranches = lookahead.MaxLanes
	MaxNeighbors     = lookahead.MaxNeighbors
	maxRemembered    = lookahead.MaxRemembered
)

type Branch = lookahead.Branch
type Memory = lookahead.Memory

func rankBranches(reader int, pairs []uint16) (int, error) {
	heads := graphHeads()
	if heads == nil || reader < 0 || reader >= len(heads) {
		return 0, errors.New("cogitamus: invalid graph reader")
	}
	return rankWithHead(heads[reader], pairs)
}

func rankWithHead(head [25]float32, pairs []uint16) (int, error) {
	if len(pairs) == 0 || len(pairs)%2 != 0 || len(pairs) > 2*MaxSwarmBranches {
		return 0, errors.New("cogitamus: invalid graph frontier")
	}
	n := listener()
	if n == nil {
		return 0, errors.New("cogitamus: invalid embedded listener")
	}
	best := 0
	var bestScore float32
	for i := 0; i < len(pairs); i += 2 {
		degree, known := int(pairs[i]), int(pairs[i+1])
		if degree > MaxNeighbors || known > degree {
			return 0, errors.New("cogitamus: invalid graph features")
		}
		var features [24]float32
		n.encode(1+degree, firstAxis, &features)
		n.encode(1+known, pressure, &features)
		score := dot(head[:24], features[:], head[24])
		if math.IsNaN(float64(score)) || math.IsInf(float64(score), 0) {
			return 0, errors.New("cogitamus: non-finite graph score")
		}
		if i == 0 || score > bestScore {
			best, bestScore = i/2, score
		}
	}
	return best, nil
}

// The historical control consults all readers in every contested round.
func chooseBranch(req []uint16, count int) (int, error) {
	return voteBranch(context.Background(), req, count, false, nil)
}

// ReviewReceipt is owned by one invocation, including when other swarms
// vote concurrently. Frames identify verified replies, in reader order.
type ReviewReceipt struct {
	Considered                            int
	Rounds, Calls, Divided, Third, Errors int
	Frames                                []string
	Focus                                 []string
}

func voteBranch(ctx context.Context, req []uint16, count int, adaptive bool, receipt *ReviewReceipt) (int, error) {
	var frames [3]string
	var called [3]bool
	b, err := panel.Collect(ctx, true, adaptive, true, func(i int) (int, error) {
		called[i] = true
		f, err := consult(i+1, req)
		if err != nil {
			return 0, err
		}
		if len(f.Tokens) != 2 || f.Tokens[0] != exploreOp || int(f.Tokens[1]) >= count {
			return 0, errors.New("cogitamus: invalid graph choice")
		}
		frames[i] = f.ID
		return int(f.Tokens[1]), nil
	})
	if receipt != nil {
		receipt.Rounds++
		for i, ok := range called {
			if ok {
				receipt.Calls++
			}
			if frames[i] != "" {
				receipt.Frames = append(receipt.Frames, frames[i])
			}
		}
		if adaptive && called[2] {
			receipt.Third++
		}
		if err == nil && (b.Votes[0] != b.Votes[1] || b.Calls == 3 && b.Votes[1] != b.Votes[2]) {
			receipt.Divided++
		}
	}
	if err != nil {
		return 0, err
	}
	slot, ok := b.Winner(false)
	if !ok {
		// Only graph slots have a stable tie-break. A split does not
		// authorize an ambiguous speech request.
		if b.Calls != 3 || b.Votes[0] == b.Votes[1] || b.Votes[1] == b.Votes[2] || b.Votes[0] == b.Votes[2] {
			return 0, errors.New("cogitamus: invalid graph quorum")
		}
		slot = min(b.Votes[0], b.Votes[1], b.Votes[2])
	}
	if !telemetry.IsDisabled() {
		voteRounds.Add(1)
		if b.Votes[0] != b.Votes[1] || b.Calls == 3 && b.Votes[1] != b.Votes[2] {
			dividedVotes.Add(1)
		}
		if adaptive {
			if b.Calls == 2 {
				settledPairs.Add(1)
			} else {
				thirdReads.Add(1)
			}
		}
	}
	return slot, nil
}

// Explore retains the original eight-branch, three-reader replay protocol.
func Explore(branches []Branch, prior Memory) (Memory, bool, error) {
	if len(branches) > MaxBranches || len(prior.Reworked) > MaxBranches {
		return Memory{}, false, errors.New("cogitamus: graph budget exceeded")
	}
	result, err := traverse(context.Background(), branches, prior, false)
	return result.Memory, len(result.Memory.Reworked) > 0, err
}

// ExploreSwarm considers up to 24 branches with a fixed three-visit budget.
// Agreement of the first two verified frames already determines the majority.
func ExploreSwarm(ctx context.Context, branches []Branch, prior Memory) (Memory, bool, error) {
	result, err := traverse(ctx, branches, prior, true)
	return result.Memory, len(result.Memory.Reworked) > 0, err
}

// ReviewFocus returns advisory review priorities for an already signed plan.
func ReviewFocus(ctx context.Context, branches []Branch) ([]string, error) {
	result, err := traverse(ctx, branches, Memory{}, true)
	return result.Focus, err
}

// ReviewWithReceipt applies the same signed readers as the swarm planner.
// Both arms receive the same ordered graph. The original policy can
// inspect only the first eight branches and always consults all readers.
func ReviewWithReceipt(ctx context.Context, branches []Branch, adaptive bool) (ReviewReceipt, error) {
	limit := MaxBranches
	if adaptive {
		limit = MaxSwarmBranches
	}
	branches = branches[:min(limit, len(branches))]
	r := ReviewReceipt{Considered: len(branches)}
	result, err := traverseWithReceipt(ctx, branches, Memory{}, adaptive, &r)
	if err != nil {
		r.Errors++
		return r, err
	}
	r.Focus = result.Focus
	return r, nil
}

func traverse(ctx context.Context, branches []Branch, prior Memory, adaptive bool) (lookahead.Traversal, error) {
	return traverseWithReceipt(ctx, branches, prior, adaptive, nil)
}

func traverseWithReceipt(ctx context.Context, branches []Branch, prior Memory, adaptive bool, receipt *ReviewReceipt) (lookahead.Traversal, error) {
	result, err := lookahead.Dependencies(ctx, branches, prior, func(pairs []uint16) (int, error) {
		return voteBranch(ctx, append([]uint16{exploreOp}, pairs...), len(pairs)/2, adaptive, receipt)
	})
	if adaptive && err == nil && len(branches) > 0 && !telemetry.IsDisabled() {
		swarmTraversals.Add(1)
		swarmBranches.Add(uint64(len(branches)))
	}
	return result, err
}
