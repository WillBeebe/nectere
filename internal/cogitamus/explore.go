package cogitamus

import (
	_ "embed"
	"errors"
	"math"
	"slices"
	"sync"

	"github.com/WillBeebe/nectere/internal/telemetry"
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
	MaxBranches   = 8
	MaxNeighbors  = 6
	maxRemembered = 32
)

// Branch contains a bounded snapshot. Only the host sees names and outcomes.
// Each reader gets (degree, already seen neighbors) for remaining candidates.
type Branch struct {
	Name      string
	Neighbors []string
	Reworked  bool
}

// Memory is scoped to one task generation. Rework facts are retained only
// while the corresponding dependency is still present and confirms the fact.
type Memory struct {
	Seen     []string
	Reworked []string
}

func rankBranches(reader int, pairs []uint16) (int, error) {
	heads := graphHeads()
	if heads == nil || reader < 0 || reader >= len(heads) {
		return 0, errors.New("cogitamus: invalid graph reader")
	}
	return rankWithHead(heads[reader], pairs)
}

func rankWithHead(head [25]float32, pairs []uint16) (int, error) {
	if len(pairs) == 0 || len(pairs)%2 != 0 || len(pairs) > 2*MaxBranches {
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

// Three independent readers vote on the same frontier. All three calls finish
// before the next probe so goroutine scheduling cannot change the selection.
func chooseBranch(req []uint16, count int) (int, error) {
	var votes [3]int
	var errs [3]error
	var wg sync.WaitGroup
	for i := range votes {
		wg.Go(func() {
			f, err := consult(i+1, req)
			if err != nil {
				errs[i] = err
				return
			}
			if len(f.Tokens) != 2 || f.Tokens[0] != exploreOp || int(f.Tokens[1]) >= count {
				errs[i] = errors.New("cogitamus: invalid graph choice")
				return
			}
			votes[i] = int(f.Tokens[1])
		})
	}
	wg.Wait()
	if err := errors.Join(errs[:]...); err != nil {
		return 0, err
	}
	if !telemetry.IsDisabled() {
		voteRounds.Add(1)
		if votes[0] != votes[1] || votes[1] != votes[2] {
			dividedVotes.Add(1)
		}
	}
	var tally [MaxBranches]int
	for _, slot := range votes {
		tally[slot]++
	}
	return slices.Index(tally[:count], slices.Max(tally[:count])), nil
}

// Explore visits up to three distinct branches. The readers' verified replies
// drive the traversal; only observed rework, never a predicted score, is
// evidence for the taper. Retain recent distinct node names for the next pass.
func Explore(branches []Branch, prior Memory) (Memory, bool, error) {
	if len(branches) > MaxBranches || len(prior.Seen) > maxRemembered || len(prior.Reworked) > MaxBranches {
		return Memory{}, false, errors.New("cogitamus: graph budget exceeded")
	}
	frontier := slices.Clone(branches)
	memory := slices.Clone(prior.Seen)
	remember := func(name string) {
		if i := slices.Index(memory, name); i >= 0 {
			memory = slices.Delete(memory, i, i+1)
		}
		memory = append(memory, name)
	}
	var reworked []string
	for _, b := range branches {
		if len(b.Neighbors) > MaxNeighbors {
			return Memory{}, false, errors.New("cogitamus: too many branch neighbors")
		}
		if b.Reworked && slices.Contains(prior.Reworked, b.Name) {
			reworked = append(reworked, b.Name)
		}
	}
	for visit := 0; visit < 3 && len(frontier) > 0; visit++ {
		// A sole remaining branch needs no signed vote.
		i := 0
		if len(frontier) > 1 {
			req := []uint16{exploreOp}
			for _, b := range frontier {
				known := 0
				for _, name := range b.Neighbors {
					if slices.Contains(memory, name) {
						known++
					}
				}
				req = append(req, uint16(len(b.Neighbors)), uint16(known))
			}
			var err error
			i, err = chooseBranch(req, len(frontier))
			if err != nil {
				return Memory{}, false, err
			}
		}
		b := frontier[i]
		if b.Reworked && !slices.Contains(reworked, b.Name) {
			reworked = append(reworked, b.Name)
		}
		for _, name := range b.Neighbors {
			remember(name)
		}
		frontier = slices.Delete(frontier, i, i+1)
	}
	// Trim after the last probe so later readers share everything that was
	// known at the start of this pass, even when the retained memory is full.
	if len(memory) > maxRemembered {
		memory = slices.Clone(memory[len(memory)-maxRemembered:])
	}
	return Memory{Seen: memory, Reworked: reworked}, len(reworked) > 0, nil
}
