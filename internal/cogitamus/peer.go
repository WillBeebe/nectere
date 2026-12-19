package cogitamus

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/faricore/stream"
	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Each inference is a fresh two-turn Fari v1 conversation between the host
// and one model. Only verified uint16 tokens cross the inference boundary.
const (
	taperOp uint16 = 1 + iota
	promoteOp
	exploreOp
	startOp
	costOp
)

var vocabulary = nex.Hash("nectere/cogitamus/v2: taper|promote (x,y)->(class,confidence65535); explore (degree,known)*->slot; start (rank,prior+2,owned,upstream,downstream,readOnly,rework)->(profile,confidence65535)")
var callSequence atomic.Uint64

type participant struct {
	key nex.Identity
	pub nex.Public
}

var participants = sync.OnceValues(func() ([5]participant, error) {
	var peers [5]participant // host, listener, three graph readers
	for i := range peers {
		key, err := nex.NewIdentity()
		if err != nil {
			return peers, err
		}
		pub, err := key.Public()
		if err != nil {
			return peers, err
		}
		peers[i] = participant{key, pub}
	}
	return peers, nil
})

func deliver(sender participant, tx, rx *stream.Stream, tokens []uint16) (stream.Frame, error) {
	packet, _, err := tx.SignAs(sender.pub.ID(), sender.key, "say", tokens, "")
	if err != nil {
		return stream.Frame{}, err
	}
	return rx.Open(sender.pub.ID(), packet)
}

func consult(reader int, request []uint16) (frame stream.Frame, err error) {
	if len(request) == 0 || request[0] < taperOp || request[0] > costOp || reader < 0 || reader > 3 {
		return frame, errors.New("cogitamus: invalid query")
	}
	meter := !telemetry.IsDisabled()
	if meter {
		start := time.Now()
		beginConsult()
		defer func() { endConsult(request[0], start, err) }()
	}
	peers, err := participants()
	if err != nil {
		return stream.Frame{}, err
	}
	host, model := peers[0], peers[reader+1]
	call := fmt.Sprintf("cogitamus-%d", callSequence.Add(1))
	bundle := vocabulary
	if request[0] == costOp {
		bundle = costVocabulary
	}
	hostStream, err := stream.NewV1(call, bundle, host.pub, model.pub)
	if err != nil {
		return stream.Frame{}, err
	}
	modelStream, err := stream.NewV1(call, bundle, host.pub, model.pub)
	if err != nil {
		return stream.Frame{}, err
	}
	in, err := deliver(host, hostStream, modelStream, request)
	if err != nil {
		return stream.Frame{}, err
	}
	var startInference time.Time
	if meter {
		startInference = time.Now()
	}
	reply, err := infer(reader, in.Tokens)
	if meter {
		operations[request[0]].inference.Observe(time.Since(startInference))
	}
	if err != nil {
		return stream.Frame{}, err
	}
	return deliver(model, modelStream, hostStream, reply)
}

func infer(reader int, tokens []uint16) ([]uint16, error) {
	if len(tokens) < 3 {
		return nil, errors.New("cogitamus: incomplete query")
	}
	op := tokens[0]
	if reader == 0 && op == costOp {
		return predictCost(tokens[1:])
	}
	if reader == 0 && op == startOp {
		label, conf, err := predictStart(tokens[1:])
		if err != nil {
			return nil, err
		}
		return []uint16{op, uint16(label), uint16(conf*65535 + 0.5)}, nil
	}
	if reader > 0 && op == exploreOp {
		slot, err := rankBranches(reader-1, tokens[1:])
		if err != nil {
			return nil, err
		}
		return []uint16{op, uint16(slot)}, nil
	}
	if reader != 0 || (op != taperOp && op != promoteOp) || len(tokens) != 3 ||
		tokens[1] < 1 || tokens[1] > 7 || tokens[2] < 1 || tokens[2] > 7 {
		return nil, errors.New("cogitamus: invalid controller query")
	}
	second := pressure
	if op == promoteOp {
		second = caution
	}
	label, conf, err := predict(int(tokens[1]), int(tokens[2]), second)
	if err != nil {
		return nil, err
	}
	return []uint16{op, uint16(label), uint16(conf*65535 + 0.5)}, nil
}

func policyReply(op uint16, x, y int) (int, float64, string, error) {
	if x < 1 || x > 7 || y < 1 || y > 7 {
		return 0, 0, "", errors.New("cogitamus: invalid controller coordinates")
	}
	f, err := consult(0, []uint16{op, uint16(x), uint16(y)})
	if err != nil {
		return 0, 0, "", err
	}
	if len(f.Tokens) != 3 || f.Tokens[0] != op || f.Tokens[1] > 2 {
		return 0, 0, "", errors.New("cogitamus: invalid controller reply")
	}
	return int(f.Tokens[1]), float64(f.Tokens[2]) / 65535, f.ID, nil
}
