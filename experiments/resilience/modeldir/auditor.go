package modeldir

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/comlink/forum"
)

const (
	auditLedgerDomain = "modeldir.audit-ledger.v1\x00"
	costEpsilonUSD    = 1e-12
)

// AuditPolicy configures fail-closed execution limits enforced by AuditedInvoker.
type AuditPolicy struct {
	DefaultDeadline           time.Duration `json:"default_deadline,omitempty"`
	MaxDeadline               time.Duration `json:"max_deadline,omitempty"`
	MaxCalls                  int           `json:"max_calls,omitempty"`
	MaxInputTokensPerCall     int64         `json:"max_input_tokens_per_call,omitempty"`
	MaxOutputTokensPerCall    int64         `json:"max_output_tokens_per_call,omitempty"`
	MaxTotalTokens            int64         `json:"max_total_tokens,omitempty"`
	MaxCallCostUSD            float64       `json:"max_call_cost_usd,omitempty"`
	MaxTotalCostUSD           float64       `json:"max_total_cost_usd,omitempty"`
	RequiredCapabilities      []Capability  `json:"required_capabilities,omitempty"`
	RequireJSON               bool          `json:"require_json,omitempty"`
	RequireAdapterAttestation bool          `json:"require_adapter_attestation,omitempty"`
}

// Validate checks that policy bounds are non-negative, finite, and self-consistent.
func (p AuditPolicy) Validate() error {
	if p.DefaultDeadline < 0 || p.MaxDeadline < 0 {
		return fmt.Errorf("%w: deadlines must be >= 0", ErrInvalidAuditPolicy)
	}
	if p.DefaultDeadline > 0 && p.MaxDeadline > 0 && p.DefaultDeadline > p.MaxDeadline {
		return fmt.Errorf("%w: default_deadline (%s) exceeds max_deadline (%s)", ErrInvalidAuditPolicy, p.DefaultDeadline, p.MaxDeadline)
	}
	if p.MaxCalls < 0 || p.MaxInputTokensPerCall < 0 || p.MaxOutputTokensPerCall < 0 || p.MaxTotalTokens < 0 {
		return fmt.Errorf("%w: call and token limits must be >= 0", ErrInvalidAuditPolicy)
	}
	if math.IsNaN(p.MaxCallCostUSD) || math.IsInf(p.MaxCallCostUSD, 0) || p.MaxCallCostUSD < 0 {
		return fmt.Errorf("%w: invalid max_call_cost_usd %v", ErrInvalidAuditPolicy, p.MaxCallCostUSD)
	}
	if math.IsNaN(p.MaxTotalCostUSD) || math.IsInf(p.MaxTotalCostUSD, 0) || p.MaxTotalCostUSD < 0 {
		return fmt.Errorf("%w: invalid max_total_cost_usd %v", ErrInvalidAuditPolicy, p.MaxTotalCostUSD)
	}
	if p.MaxCallCostUSD > 0 && p.MaxTotalCostUSD > 0 && p.MaxCallCostUSD > p.MaxTotalCostUSD {
		return fmt.Errorf("%w: max_call_cost_usd (%v) exceeds max_total_cost_usd (%v)", ErrInvalidAuditPolicy, p.MaxCallCostUSD, p.MaxTotalCostUSD)
	}
	for i, c := range p.RequiredCapabilities {
		norm := c.Normalize()
		if !norm.Valid() {
			return fmt.Errorf("%w: required_capabilities[%d] %q", ErrInvalidCapability, i, c)
		}
	}
	return nil
}

// AuditRecord is one hash-chained entry in AuditedInvoker's SHA-256 ledger.
type AuditRecord struct {
	Seq           uint64        `json:"seq"`
	StartedAt     time.Time     `json:"started_at"`
	FinishedAt    time.Time     `json:"finished_at"`
	Duration      time.Duration `json:"duration"`
	ModelID       string        `json:"model_id"`
	Adapter       string        `json:"adapter,omitempty"`
	CardDigest    string        `json:"card_digest,omitempty"`
	InputDigest   string        `json:"input_digest,omitempty"`
	OutputDigest  string        `json:"output_digest,omitempty"`
	ReceiptDigest string        `json:"receipt_digest,omitempty"`
	Usage         TokenUsage    `json:"usage"`
	CostUSD       float64       `json:"cost_usd"`
	Allowed       bool          `json:"allowed"`
	Error         string        `json:"error,omitempty"`
	PrevDigest    string        `json:"prev_digest"`
	EntryDigest   string        `json:"entry_digest"`
}

// AuditStats summarizes cumulative resource usage tracked by AuditedInvoker.
type AuditStats struct {
	CallsAttempted    int     `json:"calls_attempted"`
	CallsDispatched   int     `json:"calls_dispatched"`
	CallsSucceeded    int     `json:"calls_succeeded"`
	CallsRejected     int     `json:"calls_rejected"`
	TotalInputTokens  int64   `json:"total_input_tokens"`
	TotalOutputTokens int64   `json:"total_output_tokens"`
	TotalTokens       int64   `json:"total_tokens"`
	TotalCostUSD      float64 `json:"total_cost_usd"`
}

// AuditOption customizes an AuditedInvoker.
type AuditOption func(*AuditedInvoker) error

// WithAuditClock overrides the clock used for deadlines, expiry checks, and ledger timestamps.
func WithAuditClock(clock func() time.Time) AuditOption {
	return func(a *AuditedInvoker) error {
		if clock == nil {
			return errors.New("modeldir: nil audit clock")
		}
		a.clock = clock
		return nil
	}
}

// AuditedInvoker wraps a ModelInvoker (Layer 3) to enforce deadlines, call caps,
// token/USD budgets, capability gates, and a tamper-evident SHA-256 ledger.
type AuditedInvoker struct {
	inner      ModelInvoker
	card       *ModelCard
	cardDigest string
	policy     AuditPolicy
	clock      func() time.Time

	mu                sync.Mutex
	callsDispatched   int
	callsAttempted    int
	callsSucceeded    int
	callsRejected     int
	totalInputTokens  int64
	totalOutputTokens int64
	totalTokens       int64
	totalCostUSD      float64
	ledger            []AuditRecord
}

// NewAuditedInvoker builds a fail-closed AuditedInvoker wrapping inner.
// card is optional; when provided, model ID, validity window, capabilities,
// pricing, and CardDigest are bound to every call.
func NewAuditedInvoker(inner ModelInvoker, card *ModelCard, policy AuditPolicy, opts ...AuditOption) (*AuditedInvoker, error) {
	if inner == nil {
		return nil, fmt.Errorf("%w: nil inner ModelInvoker", ErrInvalidAuditPolicy)
	}
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	var cardCopy *ModelCard
	var cardDigest string
	if card != nil {
		c := card.Clone()
		if err := c.Validate(); err != nil {
			return nil, err
		}
		cardCopy = &c
		cardDigest = CardDigest(c)
	}
	policyCopy := policy
	if policy.RequiredCapabilities != nil {
		policyCopy.RequiredCapabilities = normalizeCapabilities(policy.RequiredCapabilities)
	}
	a := &AuditedInvoker{
		inner:      inner,
		card:       cardCopy,
		cardDigest: cardDigest,
		policy:     policyCopy,
		clock:      time.Now,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(a); err != nil {
			return nil, err
		}
	}
	return a, nil
}

// Invoke enforces all policy checks around inner.Invoke and records an
// immutable hash-chained AuditRecord regardless of outcome.
func (a *AuditedInvoker) Invoke(ctx context.Context, inv Invocation) (AttestedReply, error) {
	start := a.clock().UTC()
	invCopy := inv.Clone()
	if a.card != nil && invCopy.ModelID == "" {
		invCopy.ModelID = a.card.Identity.ModelID
	}

	inDig, digErr := InputDigest(invCopy)

	failPre := func(err error) (AttestedReply, error) {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.callsAttempted++
		return a.rejectLocked(AuditRecord{
			StartedAt:   start,
			FinishedAt:  a.clock().UTC(),
			ModelID:     invCopy.ModelID,
			CardDigest:  a.cardDigest,
			InputDigest: inDig,
		}, err)
	}

	if ctx == nil {
		return failPre(fmt.Errorf("%w: nil context", ErrInvalidInvocation))
	}
	if err := ctx.Err(); err != nil {
		return failPre(err)
	}
	if digErr != nil {
		return failPre(digErr)
	}
	if err := invCopy.Validate(); err != nil {
		return failPre(err)
	}

	if a.card != nil {
		if invCopy.ModelID != a.card.Identity.ModelID {
			return failPre(fmt.Errorf("%w: invocation model_id %q != bound card %q", ErrInvalidInvocation, invCopy.ModelID, a.card.Identity.ModelID))
		}
		if err := invCopy.IssuedBeforeCheck(a.card, start); err != nil {
			return failPre(err)
		}
		for _, capReq := range a.policy.RequiredCapabilities {
			if !a.card.HasCapability(capReq) {
				return failPre(fmt.Errorf("%w: card %q lacks policy capability %q", ErrCapabilityMissing, a.card.Identity.ModelID, capReq))
			}
		}
		for _, capReq := range invCopy.RequiredCapabilities {
			if !a.card.HasCapability(capReq) {
				return failPre(fmt.Errorf("%w: card %q lacks invocation capability %q", ErrCapabilityMissing, a.card.Identity.ModelID, capReq))
			}
		}
	} else {
		// Without a bound ModelCard, policy-required capabilities must be declared or checked if impossible.
		for _, capReq := range a.policy.RequiredCapabilities {
			found := false
			for _, invCap := range invCopy.RequiredCapabilities {
				if invCap.Normalize() == capReq {
					found = true
					break
				}
			}
			if !found && len(invCopy.RequiredCapabilities) > 0 {
				return failPre(fmt.Errorf("%w: invocation lacks policy capability %q", ErrCapabilityMissing, capReq))
			}
		}
	}

	if a.policy.MaxOutputTokensPerCall > 0 && int64(invCopy.MaxOutputTokens) > a.policy.MaxOutputTokensPerCall {
		return failPre(fmt.Errorf("%w: requested max_output_tokens %d > policy limit %d",
			ErrTokenBudgetExceeded, invCopy.MaxOutputTokens, a.policy.MaxOutputTokensPerCall))
	}

	// Atomically reserve call slot and verify existing budgets before dispatching.
	a.mu.Lock()
	a.callsAttempted++
	preRec := AuditRecord{
		StartedAt:   start,
		FinishedAt:  a.clock().UTC(),
		ModelID:     invCopy.ModelID,
		CardDigest:  a.cardDigest,
		InputDigest: inDig,
	}
	if a.policy.MaxCalls > 0 && a.callsDispatched >= a.policy.MaxCalls {
		err := fmt.Errorf("%w: %d/%d calls used", ErrCallBudgetExceeded, a.callsDispatched, a.policy.MaxCalls)
		_, _ = a.rejectLocked(preRec, err)
		a.mu.Unlock()
		return AttestedReply{}, err
	}
	if a.policy.MaxTotalTokens > 0 && a.totalTokens >= a.policy.MaxTotalTokens {
		err := fmt.Errorf("%w: %d/%d total tokens spent", ErrTokenBudgetExceeded, a.totalTokens, a.policy.MaxTotalTokens)
		_, _ = a.rejectLocked(preRec, err)
		a.mu.Unlock()
		return AttestedReply{}, err
	}
	if a.policy.MaxTotalCostUSD > 0 && a.totalCostUSD+costEpsilonUSD >= a.policy.MaxTotalCostUSD {
		err := fmt.Errorf("%w: $%.6f/$%.6f spent", ErrCostBudgetExceeded, a.totalCostUSD, a.policy.MaxTotalCostUSD)
		_, _ = a.rejectLocked(preRec, err)
		a.mu.Unlock()
		return AttestedReply{}, err
	}
	a.callsDispatched++
	a.mu.Unlock()

	callCtx, cancel := a.applyDeadlines(ctx, start)
	defer cancel()

	reply, invokeErr := a.inner.Invoke(callCtx, invCopy)
	finished := a.clock().UTC()

	if invokeErr != nil {
		a.mu.Lock()
		a.callsRejected++
		a.appendLedgerLocked(AuditRecord{
			StartedAt:   start,
			FinishedAt:  finished,
			Duration:    finished.Sub(start),
			ModelID:     invCopy.ModelID,
			CardDigest:  a.cardDigest,
			InputDigest: inDig,
			Allowed:     false,
			Error:       invokeErr.Error(),
		})
		a.mu.Unlock()
		return AttestedReply{}, invokeErr
	}

	replyCopy := reply.Clone()
	if replyCopy.ModelID == "" {
		if replyCopy.ReceiptDigest == "" {
			replyCopy.ModelID = invCopy.ModelID
		}
	} else if invCopy.ModelID != "" && replyCopy.ModelID != invCopy.ModelID {
		return a.recordPostFailure(start, finished, invCopy.ModelID, inDig, replyCopy, 0,
			fmt.Errorf("%w: reply model_id %q != %q", ErrInvalidReply, replyCopy.ModelID, invCopy.ModelID))
	}
	if a.cardDigest != "" {
		if replyCopy.CardDigest != "" && replyCopy.CardDigest != a.cardDigest {
			return a.recordPostFailure(start, finished, invCopy.ModelID, inDig, replyCopy, 0,
				fmt.Errorf("%w: reply card_digest %q != %q", ErrDigestMismatch, replyCopy.CardDigest, a.cardDigest))
		}
		if replyCopy.CardDigest == "" && replyCopy.ReceiptDigest == "" {
			replyCopy.CardDigest = a.cardDigest
		}
	}

	if err := replyCopy.Usage.Validate(); err != nil {
		return a.recordPostFailure(start, finished, invCopy.ModelID, inDig, replyCopy, 0, err)
	}

	// If inner omitted EstimatedCostUSD and did not yet compute ReceiptDigest,
	// apply card pricing before sealing digests; otherwise compute callCost for
	// budget/ledger accounting without invalidating an existing ReceiptDigest.
	if replyCopy.Usage.EstimatedCostUSD == 0 && replyCopy.ReceiptDigest == "" && a.card != nil &&
		(a.card.Pricing.InputPerMillionUSD > 0 || a.card.Pricing.OutputPerMillionUSD > 0) {
		replyCopy.Usage.EstimatedCostUSD = a.card.Pricing.EstimateCostUSD(replyCopy.Usage)
	}

	// Verify or populate SHA-256 reply digests before accounting.
	if err := a.verifyOrPopulateDigests(invCopy, inDig, &replyCopy); err != nil {
		return a.recordPostFailure(start, finished, invCopy.ModelID, inDig, replyCopy, replyCopy.Usage.EstimatedCostUSD, err)
	}

	// Enforce JSON/schema requirements if requested by policy or invocation.
	if err := a.validateReplyStructure(invCopy, &replyCopy); err != nil {
		return a.recordPostFailure(start, finished, invCopy.ModelID, inDig, replyCopy, replyCopy.Usage.EstimatedCostUSD, err)
	}

	callCost := replyCopy.Usage.EstimatedCostUSD
	if callCost == 0 && a.card != nil && (a.card.Pricing.InputPerMillionUSD > 0 || a.card.Pricing.OutputPerMillionUSD > 0) {
		callCost = a.card.Pricing.EstimateCostUSD(replyCopy.Usage)
	}

	if a.policy.MaxInputTokensPerCall > 0 && replyCopy.Usage.InputTokens > a.policy.MaxInputTokensPerCall {
		return a.recordPostFailure(start, finished, invCopy.ModelID, inDig, replyCopy, callCost,
			fmt.Errorf("%w: input_tokens %d > max_input_tokens_per_call %d", ErrTokenBudgetExceeded, replyCopy.Usage.InputTokens, a.policy.MaxInputTokensPerCall))
	}
	if a.policy.MaxOutputTokensPerCall > 0 && replyCopy.Usage.OutputTokens > a.policy.MaxOutputTokensPerCall {
		return a.recordPostFailure(start, finished, invCopy.ModelID, inDig, replyCopy, callCost,
			fmt.Errorf("%w: output_tokens %d > max_output_tokens_per_call %d", ErrTokenBudgetExceeded, replyCopy.Usage.OutputTokens, a.policy.MaxOutputTokensPerCall))
	}
	if a.policy.MaxCallCostUSD > 0 && callCost > a.policy.MaxCallCostUSD+costEpsilonUSD {
		return a.recordPostFailure(start, finished, invCopy.ModelID, inDig, replyCopy, callCost,
			fmt.Errorf("%w: call cost $%.6f > max_call_cost_usd $%.6f", ErrCostBudgetExceeded, callCost, a.policy.MaxCallCostUSD))
	}

	callTotalTokens := replyCopy.Usage.Total()

	a.mu.Lock()
	defer a.mu.Unlock()

	a.totalInputTokens += replyCopy.Usage.InputTokens
	a.totalOutputTokens += replyCopy.Usage.OutputTokens
	a.totalTokens += callTotalTokens
	a.totalCostUSD += callCost

	postRec := AuditRecord{
		StartedAt:     start,
		FinishedAt:    finished,
		ModelID:       invCopy.ModelID,
		Adapter:       replyCopy.Adapter,
		CardDigest:    firstNonEmpty(replyCopy.CardDigest, a.cardDigest),
		InputDigest:   replyCopy.InputDigest,
		OutputDigest:  replyCopy.OutputDigest,
		ReceiptDigest: replyCopy.ReceiptDigest,
		Usage:         replyCopy.Usage,
		CostUSD:       callCost,
	}
	if a.policy.MaxTotalTokens > 0 && a.totalTokens > a.policy.MaxTotalTokens {
		err := fmt.Errorf("%w: cumulative tokens %d > max_total_tokens %d", ErrTokenBudgetExceeded, a.totalTokens, a.policy.MaxTotalTokens)
		return a.rejectLocked(postRec, err)
	}
	if a.policy.MaxTotalCostUSD > 0 && a.totalCostUSD > a.policy.MaxTotalCostUSD+costEpsilonUSD {
		err := fmt.Errorf("%w: cumulative cost $%.6f > max_total_cost_usd $%.6f", ErrCostBudgetExceeded, a.totalCostUSD, a.policy.MaxTotalCostUSD)
		return a.rejectLocked(postRec, err)
	}

	a.callsSucceeded++
	postRec.Duration = finished.Sub(start)
	postRec.Allowed = true
	a.appendLedgerLocked(postRec)
	return replyCopy, nil
}

// Ledger returns a copy of all recorded SHA-256 audit entries in sequence order.
func (a *AuditedInvoker) Ledger() []AuditRecord {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]AuditRecord, len(a.ledger))
	copy(out, a.ledger)
	return out
}

// VerifyLedger walks the hash-chained ledger from genesis and fails closed if
// any record has been modified, reordered, or truncated.
func (a *AuditedInvoker) VerifyLedger() error {
	a.mu.Lock()
	defer a.mu.Unlock()

	prev := strings.Repeat("0", 64)
	for i, rec := range a.ledger {
		wantSeq := uint64(i + 1)
		if rec.Seq != wantSeq {
			return fmt.Errorf("%w: record %d seq=%d, want %d", ErrLedgerTampered, i, rec.Seq, wantSeq)
		}
		if rec.PrevDigest != prev {
			return fmt.Errorf("%w: record %d prev_digest %q != %q", ErrLedgerTampered, i, rec.PrevDigest, prev)
		}
		wantEntry := AuditRecordDigest(rec)
		if rec.EntryDigest != wantEntry {
			return fmt.Errorf("%w: record %d entry_digest %q != %q", ErrLedgerTampered, i, rec.EntryDigest, wantEntry)
		}
		prev = rec.EntryDigest
	}
	return nil
}

// Stats returns a point-in-time snapshot of calls, tokens, and USD spend.
func (a *AuditedInvoker) Stats() AuditStats {
	a.mu.Lock()
	defer a.mu.Unlock()
	return AuditStats{
		CallsAttempted:    a.callsAttempted,
		CallsDispatched:   a.callsDispatched,
		CallsSucceeded:    a.callsSucceeded,
		CallsRejected:     a.callsRejected,
		TotalInputTokens:  a.totalInputTokens,
		TotalOutputTokens: a.totalOutputTokens,
		TotalTokens:       a.totalTokens,
		TotalCostUSD:      a.totalCostUSD,
	}
}

func (a *AuditedInvoker) applyDeadlines(ctx context.Context, now time.Time) (context.Context, context.CancelFunc) {
	existing, hasDeadline := ctx.Deadline()
	var target time.Time
	var set bool

	if a.policy.MaxDeadline > 0 {
		capTime := now.Add(a.policy.MaxDeadline)
		if !hasDeadline || existing.After(capTime) {
			target = capTime
			set = true
		}
	}
	if !hasDeadline && a.policy.DefaultDeadline > 0 {
		defTime := now.Add(a.policy.DefaultDeadline)
		if !set || defTime.Before(target) {
			target = defTime
			set = true
		}
	}
	if !set {
		return ctx, func() {}
	}
	return context.WithDeadline(ctx, target)
}

func (a *AuditedInvoker) verifyOrPopulateDigests(inv Invocation, inDig string, reply *AttestedReply) error {
	if a.policy.RequireAdapterAttestation {
		if reply.InputDigest == "" || reply.OutputDigest == "" || reply.ReceiptDigest == "" {
			return fmt.Errorf("%w: inner adapter omitted required attestation digests", ErrDigestMismatch)
		}
	}
	if reply.InputDigest != "" && reply.InputDigest != inDig {
		return fmt.Errorf("%w: input_digest %q != %q", ErrDigestMismatch, reply.InputDigest, inDig)
	}
	wantOut := OutputDigest(*reply)
	if reply.OutputDigest != "" && reply.OutputDigest != wantOut {
		return fmt.Errorf("%w: output_digest %q != %q", ErrDigestMismatch, reply.OutputDigest, wantOut)
	}
	if reply.ReceiptDigest != "" {
		// Check ReceiptDigest against a copy whose InputDigest/OutputDigest are populated if empty.
		tmp := *reply
		if tmp.InputDigest == "" {
			tmp.InputDigest = inDig
		}
		if tmp.OutputDigest == "" {
			tmp.OutputDigest = wantOut
		}
		wantReceipt := ReceiptDigest(tmp)
		if reply.ReceiptDigest != wantReceipt {
			return fmt.Errorf("%w: receipt_digest %q != %q", ErrDigestMismatch, reply.ReceiptDigest, wantReceipt)
		}
	}
	reply.InputDigest = inDig
	reply.OutputDigest = wantOut
	if reply.ReceiptDigest == "" {
		reply.ReceiptDigest = ReceiptDigest(*reply)
	}
	return nil
}

func (a *AuditedInvoker) validateReplyStructure(inv Invocation, reply *AttestedReply) error {
	needsJSON := a.policy.RequireJSON ||
		strings.EqualFold(strings.TrimSpace(inv.ResponseMIMEType), "application/json") ||
		len(inv.ResponseSchema) > 0 ||
		hasInvocationCapability(inv, CapJSON) ||
		hasInvocationCapability(inv, CapSchema)
	if !needsJSON {
		return nil
	}

	raw := bytes.TrimSpace(reply.StructuredJSON)
	if len(raw) == 0 {
		raw = bytes.TrimSpace([]byte(reply.Text))
	}
	if len(raw) == 0 {
		return fmt.Errorf("%w: empty response when JSON output required", ErrSchemaValidation)
	}
	canon, err := canonicalJSONBytes(raw)
	if err != nil {
		return fmt.Errorf("%w: invalid JSON output: %v", ErrSchemaValidation, err)
	}
	if len(inv.ResponseSchema) > 0 {
		if err := ValidateJSONAgainstSchema(canon, inv.ResponseSchema); err != nil {
			return err
		}
	}
	return nil
}

func (a *AuditedInvoker) recordPostFailure(start, finished time.Time, modelID, inDig string, reply AttestedReply, cost float64, err error) (AttestedReply, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.rejectLocked(AuditRecord{
		StartedAt:     start,
		FinishedAt:    finished,
		ModelID:       modelID,
		Adapter:       reply.Adapter,
		CardDigest:    firstNonEmpty(reply.CardDigest, a.cardDigest),
		InputDigest:   firstNonEmpty(reply.InputDigest, inDig),
		OutputDigest:  reply.OutputDigest,
		ReceiptDigest: reply.ReceiptDigest,
		Usage:         reply.Usage,
		CostUSD:       cost,
	}, err)
}

func (a *AuditedInvoker) rejectLocked(rec AuditRecord, err error) (AttestedReply, error) {
	a.callsRejected++
	rec.Duration = rec.FinishedAt.Sub(rec.StartedAt)
	rec.Allowed = false
	rec.Error = err.Error()
	a.appendLedgerLocked(rec)
	return AttestedReply{}, err
}

func (a *AuditedInvoker) appendLedgerLocked(rec AuditRecord) {
	seq := uint64(len(a.ledger) + 1)
	prev := strings.Repeat("0", 64)
	if len(a.ledger) > 0 {
		prev = a.ledger[len(a.ledger)-1].EntryDigest
	}
	rec.Seq = seq
	rec.PrevDigest = prev
	rec.EntryDigest = AuditRecordDigest(rec)
	a.ledger = append(a.ledger, rec)
}

// AuditRecordDigest computes the domain-separated SHA-256 digest of rec
// (excluding EntryDigest itself) chained over rec.PrevDigest.
func AuditRecordDigest(rec AuditRecord) string {
	var buf bytes.Buffer
	buf.WriteString(auditLedgerDomain)
	writeUint64(&buf, rec.Seq)
	writeLenString(&buf, rec.StartedAt.UTC().Format(time.RFC3339Nano))
	writeLenString(&buf, rec.FinishedAt.UTC().Format(time.RFC3339Nano))
	writeUint64(&buf, uint64(rec.Duration))
	writeLenString(&buf, rec.ModelID)
	writeLenString(&buf, rec.Adapter)
	writeLenString(&buf, rec.CardDigest)
	writeLenString(&buf, rec.InputDigest)
	writeLenString(&buf, rec.OutputDigest)
	writeLenString(&buf, rec.ReceiptDigest)
	writeUint64(&buf, uint64(rec.Usage.InputTokens))
	writeUint64(&buf, uint64(rec.Usage.OutputTokens))
	writeUint64(&buf, uint64(rec.Usage.Total()))
	cost := rec.CostUSD
	if cost == 0 {
		cost = 0
	}
	writeUint64(&buf, math.Float64bits(cost))
	if rec.Allowed {
		buf.WriteByte(1)
	} else {
		buf.WriteByte(0)
	}
	writeLenString(&buf, rec.Error)
	writeLenString(&buf, rec.PrevDigest)
	sum := sha256.Sum256(buf.Bytes())
	return hex.EncodeToString(sum[:])
}

// IssuedBeforeCheck validates card validity window [IssuedAt, ExpiresAt) at now.
func (inv Invocation) IssuedBeforeCheck(card *ModelCard, now time.Time) error {
	if card == nil {
		return nil
	}
	nowUTC := now.UTC()
	if card.IssuedAt.After(nowUTC) {
		return fmt.Errorf("%w: card %q issued_at %s is after %s", forum.ErrNotYetValid, card.Identity.ModelID, card.IssuedAt.UTC().Format(time.RFC3339), nowUTC.Format(time.RFC3339))
	}
	if !nowUTC.Before(card.ExpiresAt) {
		return fmt.Errorf("%w: card %q expired at %s", forum.ErrExpired, card.Identity.ModelID, card.ExpiresAt.UTC().Format(time.RFC3339))
	}
	return nil
}

func hasInvocationCapability(inv Invocation, capVal Capability) bool {
	want := capVal.Normalize()
	for _, c := range inv.RequiredCapabilities {
		if c.Normalize() == want {
			return true
		}
	}
	return false
}
