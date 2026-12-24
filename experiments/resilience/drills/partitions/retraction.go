package partitions

import (
	"errors"
	"slices"
	"sync"

	"github.com/WillBeebe/nectere/v2/experiments/resilience/bridge"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
)

// VerifiedAnswer binds a verified bridge.RecallResponse to the Fari control
// sequence and call identifier that produced it.
type VerifiedAnswer struct {
	RefSeq        uint64
	CallID        string
	Scope         string
	ReceiptDigest string
	Response      bridge.RecallResponse
	Retracted     bool
	RetractReason string
}

// RetractionLedger tracks verified recall answers and propagates late
// fari.OpRetract notices by fencing retracted answers while leaving unaffected
// verified answers intact.
type RetractionLedger struct {
	mu      sync.RWMutex
	answers map[uint64]*VerifiedAnswer
	byCall  map[string]uint64
}

// NewRetractionLedger creates an empty RetractionLedger.
func NewRetractionLedger() *RetractionLedger {
	return &RetractionLedger{
		answers: make(map[uint64]*VerifiedAnswer),
		byCall:  make(map[string]uint64),
	}
}

// Record stores a verified recall answer keyed by its Fari sequence number.
func (l *RetractionLedger) Record(refSeq uint64, callID, scope string, resp bridge.RecallResponse) error {
	if l == nil || refSeq == 0 || callID == "" || resp.ReceiptDigest == "" {
		return fari.ErrInvalidMessage
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.answers[refSeq] = &VerifiedAnswer{
		RefSeq:        refSeq,
		CallID:        callID,
		Scope:         scope,
		ReceiptDigest: resp.ReceiptDigest,
		Response:      resp.Clone(),
	}
	l.byCall[callID] = refSeq
	return nil
}

// ApplyRetract processes a verified fari.OpRetract ControlMessage and fences
// the referenced answer without disturbing any other verified answers.
func (l *RetractionLedger) ApplyRetract(msg fari.ControlMessage) error {
	if l == nil || msg.Op != fari.OpRetract {
		return fari.ErrInvalidOpcode
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	ans, ok := l.answers[msg.RefSeq]
	if !ok {
		return fari.ErrUnexpectedReply
	}
	ans.Retracted = true
	ans.RetractReason = string(msg.Payload)
	return nil
}

// Lookup returns the verified answer for callID or fari.ErrRetracted if it has
// been fenced by a late retraction.
func (l *RetractionLedger) Lookup(callID string) (VerifiedAnswer, error) {
	if l == nil {
		return VerifiedAnswer{}, fari.ErrUnexpectedReply
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	seq, ok := l.byCall[callID]
	if !ok {
		return VerifiedAnswer{}, errors.New("partitions: answer not found")
	}
	ans := l.answers[seq]
	if ans.Retracted {
		return VerifiedAnswer{}, fari.ErrRetracted
	}
	cp := *ans
	cp.Response = ans.Response.Clone()
	return cp, nil
}

// ActiveCallIDs returns the sorted list of non-retracted verified call IDs.
func (l *RetractionLedger) ActiveCallIDs() []string {
	if l == nil {
		return nil
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	var ids []string
	for _, ans := range l.answers {
		if !ans.Retracted {
			ids = append(ids, ans.CallID)
		}
	}
	slices.Sort(ids)
	return ids
}
