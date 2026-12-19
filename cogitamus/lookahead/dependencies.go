package lookahead

import (
	"context"
	"errors"
	"slices"
)

const (
	MaxNeighbors  = 6
	MaxRemembered = 32
	MaxVisits     = 3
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

// Traversal records only selected evidence. Focus names tasks whose visit
// revealed new upstream names, in visit order.
type Traversal struct {
	Memory Memory
	Focus  []string
}

// Dependencies re-ranks the remaining branches after each visit. Only the
// host reads names and outcomes. The reader sees (degree, known) pairs and
// must select a valid slot. No partial result escapes on failure.
func Dependencies(ctx context.Context, branches []Branch, prior Memory, choose func([]uint16) (int, error)) (Traversal, error) {
	if len(branches) > MaxLanes || len(prior.Seen) > MaxRemembered || len(prior.Reworked) > MaxLanes {
		return Traversal{}, errors.New("cogitamus: graph budget exceeded")
	}
	var focus []string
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
			return Traversal{}, errors.New("cogitamus: too many branch neighbors")
		}
		if b.Reworked && slices.Contains(prior.Reworked, b.Name) {
			reworked = append(reworked, b.Name)
		}
	}
	for visit := 0; visit < MaxVisits && len(frontier) > 0; visit++ {
		if err := ctx.Err(); err != nil {
			return Traversal{}, err
		}
		// A sole remaining branch needs no vote.
		i := 0
		if len(frontier) > 1 {
			if choose == nil {
				return Traversal{}, errors.New("cogitamus: missing graph reader")
			}
			pairs := make([]uint16, 0, 2*len(frontier))
			for _, b := range frontier {
				known := 0
				for _, name := range b.Neighbors {
					if slices.Contains(memory, name) {
						known++
					}
				}
				pairs = append(pairs, uint16(len(b.Neighbors)), uint16(known))
			}
			var err error
			i, err = choose(pairs)
			if err != nil {
				return Traversal{}, err
			}
			if i < 0 || i >= len(frontier) {
				return Traversal{}, errors.New("cogitamus: invalid graph choice")
			}
		}
		b := frontier[i]
		if b.Reworked && !slices.Contains(reworked, b.Name) {
			reworked = append(reworked, b.Name)
		}
		n := len(memory)
		for _, name := range b.Neighbors {
			remember(name)
		}
		if len(memory) > n {
			focus = append(focus, b.Name)
		}
		frontier = slices.Delete(frontier, i, i+1)
	}
	if err := ctx.Err(); err != nil {
		return Traversal{}, err
	}
	// Trim after the last probe so later readers share everything that was
	// known at the start of this pass, even when the retained memory is full.
	if len(memory) > MaxRemembered {
		memory = slices.Clone(memory[len(memory)-MaxRemembered:])
	}

	return Traversal{Memory: Memory{Seen: memory, Reworked: reworked}, Focus: focus}, nil
}
