// Package inquiry schedules bounded, advisory lookups. It has no worker, turn,
// model or actuator dependencies. Each read opens one candidate record.
package inquiry

import "errors"

type Mode string

const (
	Single Mode = "single" // initial three-link proposal only
	Local  Mode = "local"  // three additional narrow rounds at most
	Equal  Mode = "equal"  // escalation, with a private share of the parent cap
	Shared Mode = "shared" // escalation, with unused credits available to siblings
	Blind  Mode = "blind"  // negative control: ignore evidence when admitting reads
)

type Budget struct {
	Reads, Rounds int
}

// Child prepares at most width offers without reading records. Open consumes
// exactly the granted prefix of those offers. Returning zero retires that
// child for the rest of this decision. Only the parent calls Open.
type Child interface {
	Offer(width int, blind bool) int
	Open(grant int)
}

type Usage struct {
	Reads, Rounds, ChildRounds int
	PerChild                   []int
}

// Run executes a deterministic round barrier. No sibling sees another's
// proposal or evidence. Grants for a wave are reserved before any opens.
func Run(children []Child, cap Budget, mode Mode) (Usage, error) {
	var u Usage
	n := len(children)
	if n == 0 || cap.Reads/3 < n || cap.Rounds < 3 {
		return u, errors.New("cannot fund an initial proposal for every child")
	}
	limit := 9
	switch mode {
	case Single:
		limit = 3
	case Local:
		limit = 6
	case Equal, Shared, Blind:
	default:
		return u, errors.New("unknown inquiry mode")
	}
	u.PerChild = make([]int, n)
	demand, grants := make([]int, n), make([]int, n)
	retired := make([]bool, n)
	for round := 0; round < min(limit, cap.Rounds) && u.Reads < cap.Reads; round++ {
		width := 1
		if round >= 6 {
			width = 3
		}
		clear(grants)
		for i, c := range children {
			if retired[i] {
				continue
			}
			if c == nil {
				return u, errors.New("nil child")
			}
			demand[i] = c.Offer(width, mode == Blind)
			if demand[i] < 0 || demand[i] > width || (round < 3 && demand[i] != 1) {
				return u, errors.New("invalid inquiry demand")
			}
			if mode == Equal {
				demand[i] = min(demand[i], cap.Reads/n-u.PerChild[i])
			}
			retired[i] = demand[i] == 0
		}
		before := u.Reads
		// Give everyone a first slot before anyone gets a second.
		for pass := 0; pass < width && u.Reads < cap.Reads; pass++ {
			for j := 0; j < n && u.Reads < cap.Reads; j++ {
				i := (round + j) % n
				if demand[i] > pass {
					grants[i]++
					u.Reads++
				}
			}
		}
		if u.Reads == before {
			break
		}
		u.Rounds++
		for i, k := range grants {
			if k > 0 {
				u.PerChild[i] += k
				u.ChildRounds++
				children[i].Open(k)
			}
		}
	}
	return u, nil
}
