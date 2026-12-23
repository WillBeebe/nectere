package modeldir

import (
	"bytes"
	"context"
	"fmt"
	"sync"
)

// ReplayArchiveSchemaV1 identifies serialized ReplayAdapter archives.
const ReplayArchiveSchemaV1 = "modeldir.replay-archive/v1"

// ReplayRecord stores a single canonical SHA-256 input-indexed reply.
type ReplayRecord struct {
	InputDigest string        `json:"input_digest"`
	ModelID     string        `json:"model_id,omitempty"`
	CardDigest  string        `json:"card_digest,omitempty"`
	Reply       AttestedReply `json:"reply"`
}

// ReplayArchive is the JSON serialization container for ReplayAdapter fixtures.
type ReplayArchive struct {
	Schema  string         `json:"schema"`
	Records []ReplayRecord `json:"records"`
}

// NewReplayRecord validates inv and reply, fills missing digests, and returns a
// sealed ReplayRecord keyed by InputDigest(inv).
func NewReplayRecord(inv Invocation, reply AttestedReply, cardDigest string) (ReplayRecord, error) {
	if err := inv.Validate(); err != nil {
		return ReplayRecord{}, err
	}
	cp := reply.Clone()
	if cp.ModelID == "" {
		cp.ModelID = inv.ModelID
	} else if inv.ModelID != "" && cp.ModelID != inv.ModelID {
		return ReplayRecord{}, fmt.Errorf("%w: reply model_id %q != invocation %q", ErrReplayMismatch, cp.ModelID, inv.ModelID)
	}
	if cp.Adapter == "" {
		cp.Adapter = "replay"
	}
	if cp.CardDigest == "" {
		cp.CardDigest = cardDigest
	}
	if err := ComputeReplyDigests(inv, &cp); err != nil {
		return ReplayRecord{}, err
	}
	return ReplayRecord{
		InputDigest: cp.InputDigest,
		ModelID:     cp.ModelID,
		CardDigest:  firstNonEmpty(cardDigest, cp.CardDigest),
		Reply:       cp,
	}, nil
}

// ReplayAdapter serves exact SHA-256 archived responses and fails closed on
// archive misses, model/card mismatches, or tampered reply digests.
type ReplayAdapter struct {
	mu                 sync.RWMutex
	records            map[string]ReplayRecord
	expectedCardDigest string
}

// NewReplayAdapter builds a ReplayAdapter preloaded with records, rejecting
// duplicate conflicting digests or internally inconsistent records.
func NewReplayAdapter(records ...ReplayRecord) (*ReplayAdapter, error) {
	a := &ReplayAdapter{
		records: make(map[string]ReplayRecord, len(records)),
	}
	for _, rec := range records {
		if err := a.AddRecord(rec); err != nil {
			return nil, err
		}
	}
	return a, nil
}

// NewReplayAdapterWithCardDigest builds a ReplayAdapter pinned to expectedCardDigest.
func NewReplayAdapterWithCardDigest(expectedCardDigest string, records ...ReplayRecord) (*ReplayAdapter, error) {
	a := &ReplayAdapter{
		records:            make(map[string]ReplayRecord, len(records)),
		expectedCardDigest: expectedCardDigest,
	}
	for _, rec := range records {
		if err := a.AddRecord(rec); err != nil {
			return nil, err
		}
	}
	return a, nil
}

// NewReplayAdapterFromJSON strictly decodes a ReplayArchive JSON payload.
func NewReplayAdapterFromJSON(data []byte, expectedCardDigest string) (*ReplayAdapter, error) {
	var arch ReplayArchive
	if err := decodeStrictJSON(bytes.NewReader(data), &arch); err != nil {
		return nil, fmt.Errorf("%w: decode replay archive: %v", ErrReplayMismatch, err)
	}
	if arch.Schema != ReplayArchiveSchemaV1 {
		return nil, fmt.Errorf("%w: invalid archive schema %q", ErrReplayMismatch, arch.Schema)
	}
	return NewReplayAdapterWithCardDigest(expectedCardDigest, arch.Records...)
}

// AddRecord validates and inserts a ReplayRecord into the archive.
func (a *ReplayAdapter) AddRecord(rec ReplayRecord) error {
	if !isHexSHA256(rec.InputDigest) {
		return fmt.Errorf("%w: invalid record input_digest %q", ErrReplayMismatch, rec.InputDigest)
	}
	if err := rec.Reply.Usage.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrReplayMismatch, err)
	}
	if rec.Reply.InputDigest != rec.InputDigest {
		return fmt.Errorf("%w: record reply.input_digest %q != %q", ErrDigestMismatch, rec.Reply.InputDigest, rec.InputDigest)
	}
	if wantOut := OutputDigest(rec.Reply); rec.Reply.OutputDigest != wantOut {
		return fmt.Errorf("%w: record output_digest %q != %q", ErrDigestMismatch, rec.Reply.OutputDigest, wantOut)
	}
	if wantRec := ReceiptDigest(rec.Reply); rec.Reply.ReceiptDigest != wantRec {
		return fmt.Errorf("%w: record receipt_digest %q != %q", ErrDigestMismatch, rec.Reply.ReceiptDigest, wantRec)
	}
	if a.expectedCardDigest != "" && rec.CardDigest != "" && rec.CardDigest != a.expectedCardDigest {
		return fmt.Errorf("%w: record card_digest %q != expected %q", ErrReplayMismatch, rec.CardDigest, a.expectedCardDigest)
	}
	if rec.ModelID != "" && rec.Reply.ModelID != "" && rec.ModelID != rec.Reply.ModelID {
		return fmt.Errorf("%w: record model_id %q != reply.model_id %q", ErrReplayMismatch, rec.ModelID, rec.Reply.ModelID)
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if existing, exists := a.records[rec.InputDigest]; exists {
		if existing.Reply.ReceiptDigest != rec.Reply.ReceiptDigest {
			return fmt.Errorf("%w: conflicting duplicate archive entry for %s", ErrReplayMismatch, rec.InputDigest)
		}
		return nil
	}
	a.records[rec.InputDigest] = ReplayRecord{
		InputDigest: rec.InputDigest,
		ModelID:     rec.ModelID,
		CardDigest:  rec.CardDigest,
		Reply:       rec.Reply.Clone(),
	}
	return nil
}

// Invoke looks up inv by canonical SHA-256 InputDigest and fails closed on miss or mismatch.
func (a *ReplayAdapter) Invoke(ctx context.Context, inv Invocation) (AttestedReply, error) {
	if ctx == nil {
		return AttestedReply{}, fmt.Errorf("%w: nil context", ErrInvalidInvocation)
	}
	if err := ctx.Err(); err != nil {
		return AttestedReply{}, err
	}
	inDig, err := InputDigest(inv)
	if err != nil {
		return AttestedReply{}, err
	}

	a.mu.RLock()
	rec, ok := a.records[inDig]
	expectedCard := a.expectedCardDigest
	a.mu.RUnlock()

	if !ok {
		return AttestedReply{}, fmt.Errorf("%w: no archived reply for input_digest %s", ErrReplayMiss, inDig)
	}
	if rec.InputDigest != inDig {
		return AttestedReply{}, fmt.Errorf("%w: archive input_digest %q != %q", ErrReplayMismatch, rec.InputDigest, inDig)
	}
	if inv.ModelID != "" {
		if rec.ModelID != "" && rec.ModelID != inv.ModelID {
			return AttestedReply{}, fmt.Errorf("%w: archive model_id %q != invocation %q", ErrReplayMismatch, rec.ModelID, inv.ModelID)
		}
		if rec.Reply.ModelID != "" && rec.Reply.ModelID != inv.ModelID {
			return AttestedReply{}, fmt.Errorf("%w: reply model_id %q != invocation %q", ErrReplayMismatch, rec.Reply.ModelID, inv.ModelID)
		}
	}
	if expectedCard != "" && rec.CardDigest != expectedCard {
		return AttestedReply{}, fmt.Errorf("%w: archive card_digest %q != expected %q", ErrReplayMismatch, rec.CardDigest, expectedCard)
	}
	if err := VerifyReplyDigests(inv, rec.Reply); err != nil {
		return AttestedReply{}, fmt.Errorf("%w: %v", ErrReplayMismatch, err)
	}
	return rec.Reply.Clone(), nil
}
