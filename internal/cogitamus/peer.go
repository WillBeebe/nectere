package cogitamus

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faricore/stream"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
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
	taperV2Op
	startV2Op
	costV2Op
	arbiterOp
	contextAdmissionOp
	contextValueOp
	contextTaperOp
	contextRestoreOp
	contextAffinityOp
	contextArbiterV2Op
)

var vocabulary = nex.Hash("nectere/cogitamus/v2: taper|promote (x,y)->(class,confidence65535); explore (degree,known)*->slot; start (rank,prior+2,owned,upstream,downstream,readOnly,rework)->(profile,confidence65535)")
var callSequence atomic.Uint64

const (
	numBundleSlots         = 12
	maxPooledPerSlot       = 16
	defaultMaxSessionTurns = 1024
)

var (
	maxSessionTurns atomic.Int64
	poolHits        atomic.Uint64
	poolMisses      atomic.Uint64
	poolDiscards    atomic.Uint64
	poolRotations   atomic.Uint64
	streamPools     [4][numBundleSlots]sessionSlotPool
)

type streamSession struct {
	host  *stream.Stream
	model *stream.Stream
	turns int
}

type sessionSlotPool struct {
	mu       sync.Mutex
	sessions []*streamSession
}

func (p *sessionSlotPool) acquire(bundle string, hostPub, modelPub nex.Public) (*streamSession, error) {
	p.mu.Lock()
	if n := len(p.sessions); n > 0 {
		s := p.sessions[n-1]
		p.sessions[n-1] = nil
		p.sessions = p.sessions[:n-1]
		p.mu.Unlock()
		poolHits.Add(1)
		return s, nil
	}
	p.mu.Unlock()
	poolMisses.Add(1)
	call := fmt.Sprintf("cogitamus-%d", callSequence.Add(1))
	hostStream, err := stream.NewV1(call, bundle, hostPub, modelPub)
	if err != nil {
		return nil, err
	}
	modelStream, err := stream.NewV1(call, bundle, hostPub, modelPub)
	if err != nil {
		return nil, err
	}
	return &streamSession{host: hostStream, model: modelStream}, nil
}

func (p *sessionSlotPool) release(s *streamSession) {
	if s == nil {
		return
	}
	limit := int(maxSessionTurns.Load())
	if limit <= 0 {
		limit = defaultMaxSessionTurns
	}
	if s.turns >= limit {
		poolRotations.Add(1)
		return
	}
	p.mu.Lock()
	if len(p.sessions) < maxPooledPerSlot {
		p.sessions = append(p.sessions, s)
		p.mu.Unlock()
		return
	}
	p.mu.Unlock()
	poolDiscards.Add(1)
}

func resetStreamPoolsForTest() {
	for r := range streamPools {
		for b := range streamPools[r] {
			streamPools[r][b].mu.Lock()
			streamPools[r][b].sessions = nil
			streamPools[r][b].mu.Unlock()
		}
	}
}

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
	if len(request) == 0 || request[0] < taperOp || request[0] > contextArbiterV2Op || reader < 0 || reader > 3 {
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
	slot, bundle := 0, vocabulary
	switch request[0] {
	case costOp:
		slot, bundle = 1, costVocabulary
	case taperV2Op:
		slot, bundle = 2, taperV2Vocabulary
	case startV2Op:
		slot, bundle = 3, startV2Vocabulary
	case costV2Op:
		slot, bundle = 4, costV2Vocabulary
	case arbiterOp:
		slot, bundle = 5, arbiterVocabulary
	case contextAdmissionOp:
		slot, bundle = 6, contextAdmissionVocabulary
	case contextValueOp:
		slot, bundle = 7, contextValueVocabulary
	case contextTaperOp:
		slot, bundle = 8, contextTaperVocabulary
	case contextRestoreOp:
		slot, bundle = 9, contextRestoreVocabulary
	case contextAffinityOp:
		slot, bundle = 10, contextAffinityVocabulary
	case contextArbiterV2Op:
		slot, bundle = 11, contextArbiterV2Vocabulary
	}
	pool := &streamPools[reader][slot]
	sess, err := pool.acquire(bundle, host.pub, model.pub)
	if err != nil {
		return stream.Frame{}, err
	}
	in, err := deliver(host, sess.host, sess.model, request)
	if err != nil {
		poolDiscards.Add(1)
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
		// Discard mid-exchange to avoid leaving unpaired sequence state in sess.
		poolDiscards.Add(1)
		return stream.Frame{}, err
	}
	out, err := deliver(model, sess.model, sess.host, reply)
	if err != nil {
		poolDiscards.Add(1)
		return stream.Frame{}, err
	}
	sess.turns++
	pool.release(sess)
	out.Seq = 2
	return out, nil
}

func infer(reader int, tokens []uint16) ([]uint16, error) {
	if len(tokens) < 3 {
		return nil, errors.New("cogitamus: incomplete query")
	}
	op := tokens[0]
	if reader == 0 {
		switch op {
		case costOp:
			return predictCost(tokens[1:])
		case taperV2Op:
			return predictTaperV2(tokens[1:])
		case startV2Op:
			return predictStartV2(tokens[1:])
		case costV2Op:
			return predictCostV2(tokens[1:])
		case arbiterOp:
			return predictArbiter(tokens[1:])
		case contextAdmissionOp:
			return predictContextAdmission(tokens[1:])
		case contextValueOp:
			return predictContextValue(tokens[1:])
		case contextTaperOp:
			return predictContextTaper(tokens[1:])
		case contextRestoreOp:
			return predictContextRestore(tokens[1:])
		case contextAffinityOp:
			return predictContextAffinity(tokens[1:])
		case contextArbiterV2Op:
			return predictContextArbiterV2(tokens[1:])
		case startOp:
			label, conf, err := predictStart(tokens[1:])
			if err != nil {
				return nil, err
			}
			return []uint16{op, uint16(label), uint16(conf*65535 + 0.5)}, nil
		}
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
