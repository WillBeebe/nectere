package bridge

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/modeldir"
)

const (
	// WireSchemaV1 identifies bridge RecallRequest/RecallResponse payloads carried
	// inside fari.ControlMessage (OpQuery / OpReply).
	WireSchemaV1 = "nectere.resilience.bridge.recall/v1"

	// MaxQuestionBytes matches cogitamus/memread's 16 KiB question bound.
	MaxQuestionBytes = 16 << 10

	// MaxRecallLimit matches cogitamus/memread's 16-hit limit.
	MaxRecallLimit = 16
)

// ModelPin enforces strict ModelID and CardDigest pinning.
// Whenever ModelID or CardDigest is non-empty, replies MUST carry an exact,
// non-empty match or fail closed with ErrModelPinMismatch.
type ModelPin struct {
	ModelID    string `json:"model_id,omitempty"`
	CardDigest string `json:"card_digest,omitempty"`
}

// Active reports whether either ModelID or CardDigest pinning is enabled.
func (p ModelPin) Active() bool {
	return p.ModelID != "" || p.CardDigest != ""
}

// VerifyReply fails closed if any pinned ModelID or CardDigest is non-empty
// and reply is nil, empty in that field, or mismatched.
func (p ModelPin) VerifyReply(reply *modeldir.AttestedReply) error {
	if !p.Active() {
		return nil
	}
	if reply == nil {
		return fmt.Errorf("%w: missing model reply for active pin", ErrModelPinMismatch)
	}
	if p.ModelID != "" {
		if strings.TrimSpace(reply.ModelID) == "" {
			return fmt.Errorf("%w: empty reply model_id (pinned %q)", ErrModelPinMismatch, p.ModelID)
		}
		if reply.ModelID != p.ModelID {
			return fmt.Errorf("%w: reply model_id %q != pinned %q", ErrModelPinMismatch, reply.ModelID, p.ModelID)
		}
	}
	if p.CardDigest != "" {
		if strings.TrimSpace(reply.CardDigest) == "" {
			return fmt.Errorf("%w: empty reply card_digest (pinned %q)", ErrModelPinMismatch, p.CardDigest)
		}
		if reply.CardDigest != p.CardDigest {
			return fmt.Errorf("%w: reply card_digest %q != pinned %q", ErrModelPinMismatch, reply.CardDigest, p.CardDigest)
		}
	}
	return nil
}

// RecallRequest is the canonical JSON payload sent inside fari OpQuery.
type RecallRequest struct {
	Schema string        `json:"schema"`
	Scope  string        `json:"scope"`
	Agent  string        `json:"agent"`
	Query  memread.Query `json:"query"`
}

// RecallResponse is the canonical JSON payload returned inside fari OpReply.
type RecallResponse struct {
	Schema        string                  `json:"schema"`
	Scope         string                  `json:"scope"`
	Result        memread.Result          `json:"result"`
	ModelReply    *modeldir.AttestedReply `json:"model_reply,omitempty"`
	TokensCharged uint64                  `json:"tokens_charged"`
	ReceiptDigest string                  `json:"receipt_digest"`
	ErrorCode     string                  `json:"error_code,omitempty"`
}

// Clone returns a deep copy of RecallResponse.
func (r RecallResponse) Clone() RecallResponse {
	cp := r
	if r.Result.Hits != nil {
		cp.Result.Hits = slices.Clone(r.Result.Hits)
	}
	if r.ModelReply != nil {
		mr := r.ModelReply.Clone()
		cp.ModelReply = &mr
	}
	return cp
}

// CanonicalRequestDigest returns a deterministic SHA-256 hex digest of a RecallRequest
// with rooms normalized to sorted order.
func CanonicalRequestDigest(scope, agent string, q memread.Query) string {
	rooms := slices.Clone(q.Rooms)
	slices.Sort(rooms)
	norm := RecallRequest{
		Schema: WireSchemaV1,
		Scope:  scope,
		Agent:  agent,
		Query: memread.Query{
			Question: q.Question,
			Rooms:    rooms,
			Flat:     q.Flat,
			Limit:    q.Limit,
		},
	}
	raw, _ := json.Marshal(norm)
	sum := sha256.Sum256(append([]byte("bridge.req.v1\x00"), raw...))
	return hex.EncodeToString(sum[:])
}

// ComputeResponseReceipt returns a deterministic SHA-256 hex receipt over the
// scope, request digest, result hits/candidates, tokens charged, error code,
// and model reply receipt digest (when present).
func ComputeResponseReceipt(scope, reqDigest string, res memread.Result, mr *modeldir.AttestedReply, tokens uint64, errCode string) string {
	type receiptInput struct {
		Scope         string         `json:"scope"`
		RequestDigest string         `json:"request_digest"`
		Result        memread.Result `json:"result"`
		ModelReceipt  string         `json:"model_receipt,omitempty"`
		ModelID       string         `json:"model_id,omitempty"`
		CardDigest    string         `json:"card_digest,omitempty"`
		TokensCharged uint64         `json:"tokens_charged"`
		ErrorCode     string         `json:"error_code,omitempty"`
	}
	in := receiptInput{
		Scope:         scope,
		RequestDigest: reqDigest,
		Result:        res,
		TokensCharged: tokens,
		ErrorCode:     errCode,
	}
	if mr != nil {
		in.ModelReceipt = mr.ReceiptDigest
		in.ModelID = mr.ModelID
		in.CardDigest = mr.CardDigest
	}
	raw, _ := json.Marshal(in)
	sum := sha256.Sum256(append([]byte("bridge.resp.v1\x00"), raw...))
	return hex.EncodeToString(sum[:])
}

// BuildModelInvocation constructs the deterministic modeldir.Invocation used by
// MemoriaPeer (Modes 1 & 2) and ReplayAdapter (Mode 3) so that InputDigest and
// ReceiptDigest match identically across all three modes.
func BuildModelInvocation(scope string, q memread.Query, hits []memread.Hit, modelID string) modeldir.Invocation {
	var b strings.Builder
	b.WriteString("scope=")
	b.WriteString(scope)
	b.WriteString("\nquestion=")
	b.WriteString(q.Question)
	for _, h := range hits {
		b.WriteString("\nhit:")
		b.WriteString(h.ID)
		b.WriteString("=")
		b.WriteString(h.Text)
	}
	return modeldir.Invocation{
		ModelID:      modelID,
		SystemPrompt: "memoria-bridge-assist/v1",
		Messages: []modeldir.Message{
			{Role: "user", Content: b.String()},
		},
	}
}

// EstimateQueryTokens returns a deterministic, non-zero token estimate for a
// query (used when charging tokens fail-closed before contacting the peer or
// when no model reply is attached).
func EstimateQueryTokens(q memread.Query) uint64 {
	n := uint64(len(q.Question)+3) / 4
	if n == 0 {
		n = 1
	}
	return n
}

// ResponseTokenCost returns the token cost to charge for a response.
// Uses ModelReply.Usage.Total() when positive, otherwise EstimateQueryTokens + hits.
func ResponseTokenCost(q memread.Query, res memread.Result, mr *modeldir.AttestedReply) uint64 {
	if mr != nil && mr.Usage.Total() > 0 {
		return uint64(mr.Usage.Total())
	}
	total := EstimateQueryTokens(q)
	for _, h := range res.Hits {
		total += uint64(len(h.Text)+3) / 4
	}
	if total == 0 {
		total = 1
	}
	return total
}
