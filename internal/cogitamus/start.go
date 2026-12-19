package cogitamus

import (
	"bytes"
	_ "embed"
	"encoding/binary"
	"errors"
	"math"
	"sync"
)

// StartInput contains only dispatch metadata. CostRank 0 is unknown, 1–4
// are trivial through critical. Prior is graph difficulty in [-2, 2].
// Path and edge counts saturate at four before entering the signed request.
type StartInput struct {
	CostRank, Prior, Owned, Upstream, Downstream int
	ReadOnly, Rework                             bool
}

// Reproduce with local.sh lessons/train_start.py --verify from the Cogito lab.
// The model learns synthetic dispatch examples. Its confidence expresses
// agreement with a profile, not the probability of a successful handoff.
//
//go:embed start.f32
var startCheckpoint []byte

type startNetwork struct {
	Hidden [16][11]float32
	Bias   [16]float32
	Head   [4][16]float32
	Output [4]float32
}

var startRouter = sync.OnceValues(func() (*startNetwork, error) {
	var n startNetwork
	if len(startCheckpoint) != binary.Size(n) {
		return nil, errors.New("cogitamus: invalid task-start weights")
	}
	if err := binary.Read(bytes.NewReader(startCheckpoint), binary.LittleEndian, &n); err != nil {
		return nil, err
	}
	return &n, nil
})

func predictStart(tokens []uint16) (int, float64, error) {
	if len(tokens) != 7 || tokens[0] > 4 || tokens[1] > 4 || tokens[2] > 4 || tokens[3] > 4 ||
		tokens[4] > 4 || tokens[5] > 1 || tokens[6] > 1 {
		return 0, 0, errors.New("cogitamus: invalid task-start tokens")
	}
	n, err := startRouter()
	if err != nil {
		return 0, 0, err
	}
	var x [11]float32
	x[tokens[0]] = 1
	x[5] = (float32(tokens[1]) - 2) / 2
	x[6], x[7], x[8] = float32(tokens[2])/4, float32(tokens[3])/4, float32(tokens[4])/4
	x[9], x[10] = float32(tokens[5]), float32(tokens[6])
	var hidden [16]float32
	for i, w := range n.Hidden {
		hidden[i] = max(0, dot(w[:], x[:], n.Bias[i]))
	}
	var scores [4]float32
	best := 0
	for i, w := range n.Head {
		scores[i] = dot(w[:], hidden[:], n.Output[i])
		if scores[i] > scores[best] {
			best = i
		}
	}
	var sum float64
	for _, score := range scores {
		sum += math.Exp(float64(score - scores[best]))
	}
	return best, 1 / sum, nil
}

// Start recommends a profile, leaving eligibility and model selection to the
// host. Labels 0–3 are lite_mechanical, fast_standard, reasoning_high and
// frontier_heavy. The receipt identifies the verified Fari reply.
func Start(in StartInput) (label int, confidence float64, receipt string, err error) {
	if in.CostRank < 0 || in.CostRank > 4 || in.Prior < -2 || in.Prior > 2 ||
		in.Owned < 0 || in.Upstream < 0 || in.Downstream < 0 {
		return 0, 0, "", errors.New("cogitamus: invalid task-start features")
	}
	query := []uint16{startOp, uint16(in.CostRank), uint16(in.Prior + 2),
		uint16(min(in.Owned, 4)), uint16(min(in.Upstream, 4)), uint16(min(in.Downstream, 4)), 0, 0}
	if in.ReadOnly {
		query[6] = 1
	}
	if in.Rework {
		query[7] = 1
	}
	f, err := consult(0, query)
	if err != nil {
		return 0, 0, "", err
	}
	if len(f.Tokens) != 3 || f.Tokens[0] != startOp || f.Tokens[1] > 3 {
		return 0, 0, "", errors.New("cogitamus: invalid task-start reply")
	}
	return int(f.Tokens[1]), float64(f.Tokens[2]) / 65535, f.ID, nil
}
