// Package graph transfers four-role path programs between compatible graphs.
// Pin the ordered relation names in the signed vocabulary at both endpoints.
package graph

import (
	"errors"

	"github.com/WillBeebe/nectere/v2/cogitamus/graph/internal/policy"
)

const MaxDepth = 9

// Size and Program include one additional, non-transmissible level to
// reproduce the out-of-vocabulary challenge. IDs are length-first, then lexical.
func Size(depth int) int {
	if depth < 1 || depth > MaxDepth+1 {
		return 0
	}
	return (1<<(2*(depth+1)) - 4) / 3
}

func Program(id int) []int {
	if id < 0 || id >= Size(MaxDepth+1) {
		return nil
	}
	d := 1
	for id >= Size(d) {
		d++
	}
	id -= Size(d - 1)
	out := make([]int, d)
	for i := d - 1; i >= 0; i-- {
		out[i] = id & 3
		id >>= 2
	}
	return out
}

func Encode(id, depth int) ([]uint16, error) {
	if id < 0 || depth < 1 || depth > MaxDepth || id >= Size(depth) {
		return nil, errors.New("invalid path ID or depth")
	}
	if id < 65536 {
		return []uint16{uint16(id)}, nil
	}
	return []uint16{uint16(id >> 16), uint16(id)}, nil
}

func Decode(w []uint16, depth int) (int, error) {
	if len(w) != 1 && (len(w) != 2 || w[0] == 0) {
		return -1, errors.New("noncanonical path ID")
	}
	var id uint32
	for _, v := range w {
		id = (id << 16) + uint32(v)
	}
	if depth < 1 || depth > MaxDepth || id >= uint32(Size(depth)) {
		return -1, errors.New("path ID out of range")
	}
	return int(id), nil
}

type Response = policy.Response

const (
	Follow  = policy.ResponseFollow
	Ask     = policy.ResponseAsk
	Abstain = policy.ResponseAbstain
)

// Resolve decides whether to test a path on independent source examples.
// A unique explanation can still be wrong outside the shared vocabulary.
func Resolve(compatible bool, candidates int) Response {
	if candidates < 0 || candidates > Size(MaxDepth) {
		return Abstain
	}
	decision, err := policy.Resolve(compatible, uint64(min(candidates, 2)))
	if err != nil {
		return Abstain
	}
	return decision
}
