package modeldir

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// ScriptedRule matches an Invocation and yields an attested synthetic reply or fault.
type ScriptedRule struct {
	Name             string
	ModelID          string
	Contains         string
	Match            func(Invocation) bool
	ReplyText        string
	StructuredJSON   json.RawMessage
	FinishReason     string
	SimulatedLatency time.Duration
	Usage            *TokenUsage
	Err              error
}

// DeterministicConfig configures DeterministicAdapter.
type DeterministicConfig struct {
	ModelID        string
	Provider       string
	CardDigest     string
	Pricing        Pricing
	DefaultLatency time.Duration
	Clock          func() time.Time
	Rules          []ScriptedRule
	FallbackRule   *ScriptedRule
}

// DeterministicAdapter implements ModelInvoker using scripted rules, context-aware
// simulated latency, and SHA-256 attested synthetic replies.
type DeterministicAdapter struct {
	cfg          DeterministicConfig
	clock        func() time.Time
	mu           sync.Mutex
	recordedInv  []Invocation
}

// NewDeterministicAdapter constructs a DeterministicAdapter from cfg.
func NewDeterministicAdapter(cfg DeterministicConfig) (*DeterministicAdapter, error) {
	if cfg.DefaultLatency < 0 {
		return nil, fmt.Errorf("%w: default latency must be >= 0", ErrInvalidInvocation)
	}
	for i, r := range cfg.Rules {
		if r.SimulatedLatency < 0 {
			return nil, fmt.Errorf("%w: rules[%d] latency must be >= 0", ErrInvalidInvocation, i)
		}
	}
	if cfg.FallbackRule != nil && cfg.FallbackRule.SimulatedLatency < 0 {
		return nil, fmt.Errorf("%w: fallback rule latency must be >= 0", ErrInvalidInvocation)
	}
	if err := cfg.Pricing.Validate(); err != nil {
		return nil, err
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	cp := cfg
	cp.ModelID = strings.TrimSpace(cfg.ModelID)
	cp.Provider = strings.TrimSpace(cfg.Provider)
	cp.Rules = append([]ScriptedRule(nil), cfg.Rules...)
	if cfg.FallbackRule != nil {
		fb := *cfg.FallbackRule
		cp.FallbackRule = &fb
	}
	return &DeterministicAdapter{
		cfg:   cp,
		clock: clock,
	}, nil
}

// Invoke evaluates scripted rules in order, honors simulated latency + ctx
// cancellation, and returns an attested synthetic reply.
func (a *DeterministicAdapter) Invoke(ctx context.Context, inv Invocation) (AttestedReply, error) {
	if ctx == nil {
		return AttestedReply{}, fmt.Errorf("%w: nil context", ErrInvalidInvocation)
	}
	if err := ctx.Err(); err != nil {
		return AttestedReply{}, err
	}
	if err := inv.Validate(); err != nil {
		return AttestedReply{}, err
	}
	if a.cfg.ModelID != "" && inv.ModelID != "" && inv.ModelID != a.cfg.ModelID {
		return AttestedReply{}, fmt.Errorf("%w: invocation model_id %q != adapter %q", ErrInvalidInvocation, inv.ModelID, a.cfg.ModelID)
	}

	a.mu.Lock()
	a.recordedInv = append(a.recordedInv, inv.Clone())
	a.mu.Unlock()

	rule, matched := a.findRule(inv)
	if !matched {
		return AttestedReply{}, fmt.Errorf("%w: model %q", ErrNoMatchingRule, firstNonEmpty(inv.ModelID, a.cfg.ModelID))
	}

	latency := rule.SimulatedLatency
	if latency == 0 {
		latency = a.cfg.DefaultLatency
	}
	if latency > 0 {
		timer := time.NewTimer(latency)
		select {
		case <-ctx.Done():
			timer.Stop()
			return AttestedReply{}, ctx.Err()
		case <-timer.C:
		}
	}

	if rule.Err != nil {
		return AttestedReply{}, rule.Err
	}

	var usage TokenUsage
	if rule.Usage != nil {
		usage = *rule.Usage
	} else {
		usage = estimateSyntheticUsage(inv, rule.ReplyText, rule.StructuredJSON)
	}
	if usage.EstimatedCostUSD == 0 && (a.cfg.Pricing.InputPerMillionUSD > 0 || a.cfg.Pricing.OutputPerMillionUSD > 0) {
		usage.EstimatedCostUSD = a.cfg.Pricing.EstimateCostUSD(usage)
	}

	modelID := firstNonEmpty(inv.ModelID, a.cfg.ModelID)
	reply := AttestedReply{
		ModelID:        modelID,
		Provider:       a.cfg.Provider,
		Adapter:        "deterministic",
		CardDigest:     a.cfg.CardDigest,
		Text:           rule.ReplyText,
		StructuredJSON: bytes.Clone(rule.StructuredJSON),
		FinishReason:   firstNonEmpty(rule.FinishReason, "stop"),
		Usage:          usage,
		Latency:        latency,
		IssuedAt:       a.clock().UTC(),
	}
	if err := ComputeReplyDigests(inv, &reply); err != nil {
		return AttestedReply{}, err
	}
	return reply, nil
}

// Calls returns a deep-copied snapshot of all invocations received by a.
func (a *DeterministicAdapter) Calls() []Invocation {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]Invocation, len(a.recordedInv))
	for i, inv := range a.recordedInv {
		out[i] = inv.Clone()
	}
	return out
}

func (a *DeterministicAdapter) findRule(inv Invocation) (ScriptedRule, bool) {
	for _, r := range a.cfg.Rules {
		if ruleMatches(r, inv) {
			return r, true
		}
	}
	if a.cfg.FallbackRule != nil {
		return *a.cfg.FallbackRule, true
	}
	return ScriptedRule{}, false
}

func ruleMatches(r ScriptedRule, inv Invocation) bool {
	if r.ModelID != "" && inv.ModelID != "" && r.ModelID != inv.ModelID {
		return false
	}
	if r.Contains != "" {
		needle := strings.ToLower(r.Contains)
		found := strings.Contains(strings.ToLower(inv.SystemPrompt), needle)
		if !found {
			for _, msg := range inv.Messages {
				if strings.Contains(strings.ToLower(msg.Content), needle) {
					found = true
					break
				}
			}
		}
		if !found {
			return false
		}
	}
	if r.Match != nil && !r.Match(inv) {
		return false
	}
	return true
}

func estimateSyntheticUsage(inv Invocation, replyText string, structured json.RawMessage) TokenUsage {
	inChars := len(inv.SystemPrompt)
	for _, msg := range inv.Messages {
		inChars += len(msg.Role) + len(msg.Content)
		for _, med := range msg.Media {
			inChars += len(med.URI) + len(med.Data)/4
		}
	}
	outChars := len(replyText) + len(structured)
	inTok := int64((inChars + 3) / 4)
	if inTok < 1 {
		inTok = 1
	}
	outTok := int64((outChars + 3) / 4)
	if outTok < 1 {
		outTok = 1
	}
	return TokenUsage{
		InputTokens:  inTok,
		OutputTokens: outTok,
		TotalTokens:  inTok + outTok,
	}
}

// ErrSimulatedFault is a convenience sentinel for fault injection in DeterministicAdapter rules.
var ErrSimulatedFault = errors.New("modeldir: simulated adapter fault")
