package cogitamus

import (
	_ "embed"
	"errors"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/routingf5"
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

var startRouter = sync.OnceValue(func() *startNetwork { return taperWeights[startNetwork](startCheckpoint) })

func predictStart(tokens []uint16) (int, float64, error) {
	if len(tokens) > 20 || !routingf5.ValidateStartV1Tokens(tokens) {
		return 0, 0, errors.New("cogitamus: invalid task-start tokens")
	}
	n := startRouter()
	if n == nil {
		return 0, 0, errors.New("cogitamus: invalid task-start weights")
	}
	x := f64ToF32(routingf5.EncodeStartV1Tokens(tokens))
	var hidden [16]float32
	for i, w := range n.Hidden {
		hidden[i] = max(0, dot(w[:], x, n.Bias[i]))
	}
	var scores [4]float32
	for i, w := range n.Head {
		scores[i] = dot(w[:], hidden[:], n.Output[i])
	}
	return classify(scores[:])
}

// Start recommends a profile, leaving eligibility and model selection to the
// host. Labels 0–3 are lite_mechanical, fast_standard, reasoning_high and
// frontier_heavy. The receipt identifies the verified Fari reply.
func Start(in StartInput) (label int, confidence float64, receipt string, err error) {
	q := routingf5.PackStartV1Query(startOp, int64(in.CostRank), int64(in.Prior), int64(in.Owned), int64(in.Upstream), int64(in.Downstream), in.ReadOnly, in.Rework)
	if !q.Some {
		return 0, 0, "", errors.New("cogitamus: invalid task-start features")
	}
	f, err := consult(0, q.Val)
	if err != nil {
		return 0, 0, "", err
	}
	if len(f.Tokens) != 3 || f.Tokens[0] != startOp || f.Tokens[1] > 3 {
		return 0, 0, "", errors.New("cogitamus: invalid task-start reply")
	}
	return int(f.Tokens[1]), float64(f.Tokens[2]) / 65535, f.ID, nil
}
