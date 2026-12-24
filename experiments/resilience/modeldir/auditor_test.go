package modeldir

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/comlink/forum"
)

type countingTestInvoker struct {
	calls atomic.Int64
	fn    func(context.Context, Invocation) (AttestedReply, error)
}

func (c *countingTestInvoker) Invoke(ctx context.Context, inv Invocation) (AttestedReply, error) {
	c.calls.Add(1)
	return c.fn(ctx, inv)
}

func TestAuditedInvokerDeadlines(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	card := makeSampleCard("m-slow", "issuer", 1, now, FailureDomain{
		Provider: "p1", ServiceEndpoint: "https://e1", ModelFamily: "f1", HostCluster: "c1",
	}, nil)

	slowDet, err := NewDeterministicAdapter(DeterministicConfig{
		ModelID:        "m-slow",
		Provider:       "p1",
		CardDigest:     CardDigest(card),
		DefaultLatency: 250 * time.Millisecond,
		FallbackRule:   &ScriptedRule{Name: "slow", ReplyText: "done"},
	})
	if err != nil {
		t.Fatal(err)
	}

	audited, err := NewAuditedInvoker(slowDet, &card, AuditPolicy{
		DefaultDeadline: 25 * time.Millisecond,
		MaxDeadline:     40 * time.Millisecond,
	}, WithAuditClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}

	inv := Invocation{Messages: []Message{{Role: "user", Content: "ping"}}}
	// Unbounded background context gets DefaultDeadline applied and cancels cleanly.
	_, err = audited.Invoke(context.Background(), inv)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded under DefaultDeadline, got %v", err)
	}

	// Overly long caller deadline gets clamped to MaxDeadline.
	longCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = audited.Invoke(longCtx, inv)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded under clamped MaxDeadline, got %v", err)
	}

	// Already cancelled caller context fails before reaching inner invoker.
	counting := &countingTestInvoker{fn: slowDet.Invoke}
	auditedCount, err := NewAuditedInvoker(counting, &card, AuditPolicy{}, WithAuditClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	cancelledCtx, cancel2 := context.WithCancel(context.Background())
	cancel2()
	_, err = auditedCount.Invoke(cancelledCtx, inv)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if counting.calls.Load() != 0 {
		t.Fatalf("cancelled context must not invoke inner, got %d calls", counting.calls.Load())
	}
}

func TestAuditedInvokerCallAndBudgetLimits(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	card := makeSampleCard("m-budget", "issuer", 1, now, FailureDomain{
		Provider: "p1", ServiceEndpoint: "https://e1", ModelFamily: "f1", HostCluster: "c1",
	}, nil)
	card.Pricing = Pricing{InputPerMillionUSD: 1000.0, OutputPerMillionUSD: 2000.0}

	// Test concurrent MaxCalls enforcement.
	inner := &countingTestInvoker{
		fn: func(ctx context.Context, inv Invocation) (AttestedReply, error) {
			rep := AttestedReply{
				ModelID:    inv.ModelID,
				Adapter:    "stub",
				CardDigest: CardDigest(card),
				Text:       "ok",
				Usage:      TokenUsage{InputTokens: 10, OutputTokens: 5, TotalTokens: 15},
				IssuedAt:   now,
			}
			_ = ComputeReplyDigests(inv, &rep)
			return rep, nil
		},
	}

	callCap, err := NewAuditedInvoker(inner, &card, AuditPolicy{MaxCalls: 3}, WithAuditClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}

	inv := Invocation{ModelID: "m-budget", Messages: []Message{{Role: "user", Content: "hi"}}}
	var wg sync.WaitGroup
	var okCount, rejectCount atomic.Int64
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := callCap.Invoke(context.Background(), inv)
			if err == nil {
				okCount.Add(1)
			} else if errors.Is(err, ErrCallBudgetExceeded) {
				rejectCount.Add(1)
			} else {
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()

	if inner.calls.Load() != 3 || okCount.Load() != 3 || rejectCount.Load() != 9 {
		t.Fatalf("MaxCalls race check failed: inner=%d ok=%d rejected=%d", inner.calls.Load(), okCount.Load(), rejectCount.Load())
	}
	if err := callCap.VerifyLedger(); err != nil {
		t.Fatalf("VerifyLedger failed after concurrent calls: %v", err)
	}

	// Token and USD budgets: 10 input @ $1000/1M = $0.01, 5 output @ $2000/1M = $0.01 -> $0.02/call.
	budgetInner := &countingTestInvoker{
		fn: func(ctx context.Context, inv Invocation) (AttestedReply, error) {
			rep := AttestedReply{
				ModelID:    inv.ModelID,
				Adapter:    "stub",
				CardDigest: CardDigest(card),
				Text:       "ok",
				Usage:      TokenUsage{InputTokens: 10, OutputTokens: 5, TotalTokens: 15},
				IssuedAt:   now,
			}
			_ = ComputeReplyDigests(inv, &rep)
			return rep, nil
		},
	}

	// MaxTotalCostUSD = 0.03 allows 1st call ($0.02), rejects 2nd ($0.04 > $0.03), and blocks 3rd pre-call.
	usdBounded, err := NewAuditedInvoker(budgetInner, &card, AuditPolicy{
		MaxTotalCostUSD: 0.03,
	}, WithAuditClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	rep1, err := usdBounded.Invoke(context.Background(), inv)
	if err != nil {
		t.Fatalf("first call failed: %v", err)
	}
	// Verify card pricing didn't break original ReceiptDigest!
	if err := VerifyReplyDigests(inv, rep1); err != nil {
		t.Fatalf("VerifyReplyDigests failed after AuditedInvoker: %v", err)
	}
	if _, err := usdBounded.Invoke(context.Background(), inv); !errors.Is(err, ErrCostBudgetExceeded) {
		t.Fatalf("second call err = %v, want ErrCostBudgetExceeded", err)
	}
	callsBeforeThird := budgetInner.calls.Load()
	if _, err := usdBounded.Invoke(context.Background(), inv); !errors.Is(err, ErrCostBudgetExceeded) {
		t.Fatalf("third call err = %v, want ErrCostBudgetExceeded", err)
	}
	if budgetInner.calls.Load() != callsBeforeThird {
		t.Fatal("exhausted USD budget must fail closed BEFORE calling inner invoker")
	}

	// MaxTotalTokens and MaxOutputTokensPerCall.
	tokBounded, err := NewAuditedInvoker(budgetInner, &card, AuditPolicy{
		MaxOutputTokensPerCall: 10,
		MaxTotalTokens:         20,
	}, WithAuditClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	overInv := inv.Clone()
	overInv.MaxOutputTokens = 100
	if _, err := tokBounded.Invoke(context.Background(), overInv); !errors.Is(err, ErrTokenBudgetExceeded) {
		t.Fatalf("over MaxOutputTokensPerCall err = %v, want ErrTokenBudgetExceeded", err)
	}
	if _, err := tokBounded.Invoke(context.Background(), inv); err != nil {
		t.Fatalf("call 1 under MaxTotalTokens failed: %v", err)
	}
	if _, err := tokBounded.Invoke(context.Background(), inv); !errors.Is(err, ErrTokenBudgetExceeded) {
		t.Fatalf("call 2 over MaxTotalTokens err = %v, want ErrTokenBudgetExceeded", err)
	}
}

func TestAuditedInvokerCapabilitiesSchemaExpiryAndLedger(t *testing.T) {
	clockNow := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	card := makeSampleCard("m-cap", "issuer", 1, clockNow, FailureDomain{
		Provider: "p1", ServiceEndpoint: "https://e1", ModelFamily: "f1", HostCluster: "c1",
	}, nil)
	// Card only supports chat & json (NOT vision or tools).
	card.Capabilities = []Capability{CapChat, CapJSON}

	det, err := NewDeterministicAdapter(DeterministicConfig{
		ModelID:    "m-cap",
		Provider:   "p1",
		CardDigest: CardDigest(card),
		Clock:      func() time.Time { return clockNow },
		Rules: []ScriptedRule{
			{Contains: "bad-json", ReplyText: "not json"},
			{Contains: "bad-schema", ReplyText: `{"status":123}`},
			{Contains: "good", ReplyText: `{"status":"ok"}`, StructuredJSON: json.RawMessage(`{"status":"ok"}`)},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	audited, err := NewAuditedInvoker(det, &card, AuditPolicy{
		RequiredCapabilities: []Capability{CapChat},
		RequireJSON:          true,
	}, WithAuditClock(func() time.Time { return clockNow }))
	if err != nil {
		t.Fatal(err)
	}

	// Unsupported capability fails BEFORE touching inner adapter.
	visionInv := Invocation{
		ModelID:              "m-cap",
		RequiredCapabilities: []Capability{CapVision},
		Messages:             []Message{{Role: "user", Content: "good"}},
	}
	if _, err := audited.Invoke(context.Background(), visionInv); !errors.Is(err, ErrCapabilityMissing) {
		t.Fatalf("missing capability err = %v, want ErrCapabilityMissing", err)
	}
	if len(det.Calls()) != 0 {
		t.Fatal("missing capability must not dispatch to inner adapter")
	}

	// Bad JSON fails closed.
	if _, err := audited.Invoke(context.Background(), Invocation{Messages: []Message{{Role: "user", Content: "bad-json"}}}); !errors.Is(err, ErrSchemaValidation) {
		t.Fatalf("bad JSON err = %v, want ErrSchemaValidation", err)
	}

	// Schema mismatch fails closed.
	schema := json.RawMessage(`{"type":"object","required":["status"],"properties":{"status":{"type":"string"}},"additionalProperties":false}`)
	if _, err := audited.Invoke(context.Background(), Invocation{
		ResponseSchema: schema,
		Messages:       []Message{{Role: "user", Content: "bad-schema"}},
	}); !errors.Is(err, ErrSchemaValidation) {
		t.Fatalf("schema violation err = %v, want ErrSchemaValidation", err)
	}

	// Valid structured call succeeds and increments stats.
	if _, err := audited.Invoke(context.Background(), Invocation{
		ResponseSchema: schema,
		Messages:       []Message{{Role: "user", Content: "good"}},
	}); err != nil {
		t.Fatalf("valid schema call err: %v", err)
	}

	// Card expiry mid-session fails closed!
	clockNow = clockNow.Add(2 * time.Hour)
	if _, err := audited.Invoke(context.Background(), Invocation{
		ResponseSchema: schema,
		Messages:       []Message{{Role: "user", Content: "good"}},
	}); !errors.Is(err, forum.ErrExpired) {
		t.Fatalf("expired card err = %v, want ErrExpired", err)
	}

	// Tampered inner reply digest must fail closed!
	tamperInner := &countingTestInvoker{
		fn: func(ctx context.Context, inv Invocation) (AttestedReply, error) {
			return AttestedReply{
				ModelID:      "m-cap",
				Adapter:      "evil",
				Text:         "hello",
				InputDigest:  "0000000000000000000000000000000000000000000000000000000000000000",
				OutputDigest: "0000000000000000000000000000000000000000000000000000000000000000",
			}, nil
		},
	}
	clockNow = time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	tamperAudited, _ := NewAuditedInvoker(tamperInner, &card, AuditPolicy{}, WithAuditClock(func() time.Time { return clockNow }))
	if _, err := tamperAudited.Invoke(context.Background(), Invocation{Messages: []Message{{Role: "user", Content: "x"}}}); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("tampered digest err = %v, want ErrDigestMismatch", err)
	}

	// Verify hash-chained SHA-256 ledger integrity and tamper detection.
	if err := audited.VerifyLedger(); err != nil {
		t.Fatalf("VerifyLedger: %v", err)
	}
	ledger := audited.Ledger()
	if len(ledger) != 5 {
		t.Fatalf("ledger len = %d, want 5", len(ledger))
	}
	stats := audited.Stats()
	if stats.CallsAttempted != 5 || stats.CallsSucceeded != 1 || stats.CallsRejected != 4 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	// Policy validation rejects negative/inconsistent limits.
	badPolicies := []AuditPolicy{
		{DefaultDeadline: -time.Second},
		{DefaultDeadline: 2 * time.Second, MaxDeadline: time.Second},
		{MaxCalls: -1},
		{MaxTotalCostUSD: -0.1},
		{MaxCallCostUSD: 2.0, MaxTotalCostUSD: 1.0},
	}
	for i, bp := range badPolicies {
		if err := bp.Validate(); !errors.Is(err, ErrInvalidAuditPolicy) {
			t.Fatalf("badPolicies[%d] err = %v, want ErrInvalidAuditPolicy", i, err)
		}
	}

	// Mutating any record in the internal chain must break VerifyLedger.
	audited.mu.Lock()
	audited.ledger[2].CostUSD = 99.0
	audited.mu.Unlock()
	if err := audited.VerifyLedger(); !errors.Is(err, ErrLedgerTampered) {
		t.Fatalf("expected ErrLedgerTampered after ledger mutation, got %v", err)
	}
}

func TestAuditedInvokerPreservesPreSealedEmptyModelIDReceiptDigest(t *testing.T) {
	clockNow := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	card := makeSampleCard("m-sealed", "issuer", 1, clockNow, FailureDomain{
		Provider: "p1", ServiceEndpoint: "https://e1", ModelFamily: "f1", HostCluster: "c1",
	}, nil)

	// Inner seals ReceiptDigest with reply.ModelID == "" while card binds invCopy.ModelID = "m-sealed".
	preSealedEmptyModel := &countingTestInvoker{
		fn: func(ctx context.Context, inv Invocation) (AttestedReply, error) {
			rep := AttestedReply{
				ModelID:  "",
				Adapter:  "stub",
				Text:     "ok",
				Usage:    TokenUsage{InputTokens: 4, OutputTokens: 2, TotalTokens: 6},
				IssuedAt: clockNow,
			}
			if err := ComputeReplyDigests(inv, &rep); err != nil {
				return AttestedReply{}, err
			}
			return rep, nil
		},
	}
	aud, err := NewAuditedInvoker(preSealedEmptyModel, &card, AuditPolicy{RequireAdapterAttestation: true}, WithAuditClock(func() time.Time { return clockNow }))
	if err != nil {
		t.Fatal(err)
	}
	inv := Invocation{Messages: []Message{{Role: "user", Content: "hi"}}}
	rep, err := aud.Invoke(context.Background(), inv)
	if err != nil {
		t.Fatalf("Invoke with pre-sealed empty ModelID failed: %v", err)
	}
	if rep.ModelID != "" {
		t.Fatalf("rep.ModelID mutated post-sealing: got %q, want empty", rep.ModelID)
	}
	expectedInv := inv.Clone()
	expectedInv.ModelID = card.Identity.ModelID
	if err := VerifyReplyDigests(expectedInv, rep); err != nil {
		t.Fatalf("VerifyReplyDigests: %v", err)
	}
	if err := aud.VerifyLedger(); err != nil {
		t.Fatalf("VerifyLedger: %v", err)
	}
	ledger := aud.Ledger()
	if len(ledger) != 1 || ledger[0].ModelID != card.Identity.ModelID {
		t.Fatalf("unexpected ledger entry: %+v", ledger)
	}

	// Unsealed reply with empty ModelID gets ModelID populated before sealing.
	unsealedEmptyModel := &countingTestInvoker{
		fn: func(ctx context.Context, inv Invocation) (AttestedReply, error) {
			return AttestedReply{
				Adapter:  "stub",
				Text:     "ok",
				Usage:    TokenUsage{InputTokens: 4, OutputTokens: 2, TotalTokens: 6},
				IssuedAt: clockNow,
			}, nil
		},
	}
	audUnsealed, err := NewAuditedInvoker(unsealedEmptyModel, &card, AuditPolicy{}, WithAuditClock(func() time.Time { return clockNow }))
	if err != nil {
		t.Fatal(err)
	}
	rep2, err := audUnsealed.Invoke(context.Background(), inv)
	if err != nil {
		t.Fatalf("Invoke unsealed failed: %v", err)
	}
	if rep2.ModelID != card.Identity.ModelID {
		t.Fatalf("rep2.ModelID = %q, want %q", rep2.ModelID, card.Identity.ModelID)
	}
	if err := VerifyReplyDigests(expectedInv, rep2); err != nil {
		t.Fatalf("VerifyReplyDigests(rep2): %v", err)
	}

	// Mismatched non-empty reply ModelID still fails closed.
	wrongModelInner := &countingTestInvoker{
		fn: func(ctx context.Context, inv Invocation) (AttestedReply, error) {
			return AttestedReply{
				ModelID: "m-other",
				Adapter: "stub",
				Text:    "ok",
			}, nil
		},
	}
	audWrong, err := NewAuditedInvoker(wrongModelInner, &card, AuditPolicy{}, WithAuditClock(func() time.Time { return clockNow }))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := audWrong.Invoke(context.Background(), inv); !errors.Is(err, ErrInvalidReply) {
		t.Fatalf("wrong reply ModelID err = %v, want ErrInvalidReply", err)
	}
}
