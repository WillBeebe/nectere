package contextelastic

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"
)

func TestFariBounds_OversizedScorecardMergeParity(t *testing.T) {
	const n = 1500
	outcomes := make([]RootRunOutcome, n)
	for i := range n {
		outcomes[i] = RootRunOutcome{
			Metering:                MeteringToken,
			Gen1Accepted:            i%2 == 0,
			EventualAccepted:        true,
			WitnessDissent:          i%5 == 0,
			ProcessedTokens:         1000 + int64(i),
			EstimatedCostUSD:        0.25,
			CostKnown:               true,
			VisibleInputTokens:      400,
			UniqueFirstIncluded:     200,
			PeakResidentTokens:      int64(5000 + i),
			EligibleOriginalTokens:  300,
			FirstIncludedTokens:     150,
			ShortenedGroups:         1,
			KVRetentionKnown:        true,
			AttributableCacheReads:  100,
			ReusablePrefixTokens:    200,
			EndToEndLatencyMs:       float64(10 + i%100),
			DecisionLatenciesUs:     []float64{50, 100},
			ProjectionLatenciesUs:   []float64{20},
			ProposedActions:         2,
			ConfirmedActions:        1,
			NoOpDecisions:           1,
			NonCompliantDecisions:   0,
			LateConstraintEvaluated: i%3 == 0,
			LateConstraintPassed:    i%3 == 0,
		}
	}
	sc := AggregateScorecard(outcomes)
	if sc.AssignedRoots != n || sc.EventualAcceptedRoots != n {
		t.Fatalf("assigned/accepted mismatch: %+v", sc)
	}
	if sc.Gen1AcceptedRoots != n/2 {
		t.Fatalf("gen1=%d want %d", sc.Gen1AcceptedRoots, n/2)
	}
	if sc.PeakResidentTokens != int64(5000+n-1) {
		t.Fatalf("peak=%d want %d", sc.PeakResidentTokens, 5000+n-1)
	}
	if math.Abs(sc.ContextAmplification-2.0) > 1e-9 || !sc.AmplificationDefined {
		t.Fatalf("amplification=%v defined=%v want 2.0", sc.ContextAmplification, sc.AmplificationDefined)
	}
	if math.Abs(sc.KVRetention.ObservedReuseRatio-0.5) > 1e-9 {
		t.Fatalf("reuse=%v want 0.5", sc.KVRetention.ObservedReuseRatio)
	}
	if math.Abs(sc.Reliability.ActionConfirmRate-0.5) > 1e-9 {
		t.Fatalf("confirm=%v want 0.5", sc.Reliability.ActionConfirmRate)
	}
}

func TestFariBounds_ChunkedParseFailedTestsAndWarnings(t *testing.T) {
	var b strings.Builder
	for i := range 2100 {
		if i == 2047 {
			b.WriteString("    detail_after_boundary\n")
		}
		fmt.Fprintf(&b, "--- PASS: TestOk_%d (0.00s)\n", i)
		if i == 2046 {
			b.WriteString("--- FAIL: TestCrossChunk (0.01s)\n")
			b.WriteString("    detail_before_boundary\n")
		}
	}
	b.WriteString("FAIL\tpkg/cross/chunk\t0.10s\n")
	fails, passed, failed, skipped, parseErr := parseFailedTests(b.String(), 0, 0, 0)
	if parseErr || passed != 2100 || failed != 1 || skipped != 0 || len(fails) != 1 {
		t.Fatalf("got fails=%d passed=%d failed=%d skipped=%d err=%v", len(fails), passed, failed, skipped, parseErr)
	}
	if fails[0].FailureID != "TestCrossChunk" || fails[0].Package != "pkg/cross/chunk" {
		t.Fatalf("unexpected failure metadata: %+v", fails[0])
	}
	if !strings.Contains(fails[0].Excerpt, "detail_before_boundary") || !strings.Contains(fails[0].Excerpt, "detail_after_boundary") {
		t.Fatalf("excerpt lost across chunk boundary: %q", fails[0].Excerpt)
	}

	var wb strings.Builder
	for i := range 2500 {
		fmt.Fprintf(&wb, "build step %d\n", i)
		if i == 10 || i == 2400 {
			wb.WriteString("warning: duplicate across chunks\n")
		}
	}
	warns := extractBuildWarnings(wb.String())
	if len(warns) != 1 || warns[0] != "warning: duplicate across chunks" {
		t.Fatalf("warnings=%v want 1 deduped warning", warns)
	}
}

func TestFariBounds_OversizedLivenessEdges(t *testing.T) {
	idx := NewLivenessIndex()
	now := time.Unix(1700000000, 0).UTC()
	meta := BlockMeta{
		BlockID: "blk_many_edges", SourceKind: "file", SourceVersion: 1, Role: "worker",
		TokenEstimate: 100, TokenProvenance: TokenProvExactProvider,
		FirstSeenTurn: 1, LastSeenTurn: 1, FirstSeenAt: now, LastSeenAt: now,
		Tier: TierL1, Liveness: LivenessLive, Freshness: 1, RestoreAvailable: true, Trust: TrustObserved,
		Scope: ScopeHandle{
			HandleID: "hdl_many", ScopeID: "scope_a", SourceKind: "file", SourceVersion: 1,
			OriginRole: "worker", Purpose: "work", Trust: TrustObserved,
		},
	}
	if err := idx.UpsertBlock(meta, "src_many", "task_prod", 1); err != nil {
		t.Fatalf("UpsertBlock: %v", err)
	}
	for i := range 1100 {
		if err := idx.AddConsumerEdge(ConsumerEdge{
			BlockID: "blk_many_edges", TaskID: fmt.Sprintf("task_c_%d", i), TaskGeneration: 1,
			Active: i%2 == 0, Finished: i%2 != 0, PendingReview: i == 1099,
		}); err != nil {
			t.Fatalf("AddConsumerEdge(%d): %v", i, err)
		}
	}
	e, ok := idx.Entry("blk_many_edges")
	if !ok || e.LiveConsumerCount != 550 || e.OutstandingChallenges != 1 || e.Liveness != LivenessLive {
		t.Fatalf("unexpected liveness entry: %+v", e)
	}
}

func TestFariBounds_UnicodeExpansionAndBoundaryMarkers(t *testing.T) {
	// Turkish dotted capital I (2 bytes -> 3 bytes on strings.ToLower) up to MaxPublicTextBytes.
	bigI := strings.Repeat("\u0130", MaxPublicTextBytes/2)
	if len(bigI) != MaxPublicTextBytes {
		t.Fatalf("len=%d want %d", len(bigI), MaxPublicTextBytes)
	}
	if err := ValidatePublicText("field", bigI); err != nil {
		t.Fatalf("ValidatePublicText on 2048-byte Unicode failed: %v", err)
	}
	if err := ValidatePublicText("field", bigI[:1980]+"prompt: leak"); err == nil {
		t.Fatalf("expected forbidden marker detection near chunk boundary")
	}
	// Straddling forbidden path marker across byte 1984..2048.
	straddle := strings.Repeat("a", 1982) + "/var/log/x" + strings.Repeat("b", 100)
	if !ContainsRawPath(straddle) {
		t.Fatalf("expected ContainsRawPath to detect marker straddling 1984 boundary")
	}
	// Invalid UTF-8 and NaN/Inf into validators must fail cleanly without panic.
	if err := ValidateOpaqueToken("tok", string([]byte{0xff, 0xfe, 'a'}), true); err == nil {
		t.Fatalf("expected invalid UTF-8 opaque token rejection")
	}
	if err := ValidateOpaqueToken("tok", strings.Repeat("\u0130", 64), true); err == nil {
		t.Fatalf("expected non-ASCII 128-byte opaque token rejection")
	}
	if err := (CostEstimate{TotalUnits: math.NaN()}).Validate(); err == nil {
		t.Fatalf("expected NaN cost estimate rejection")
	}
	if err := (CostEstimate{ConservativeSave: math.Inf(1)}).Validate(); err == nil {
		t.Fatalf("expected +Inf conservative_save rejection")
	}
	if err := (ObservedEstimateSplit{EstimatedSavingsUnits: math.NaN()}).Validate(); err == nil {
		t.Fatalf("expected NaN observed split rejection")
	}
	if err := (Candidate{CandidateID: "c1", Action: ActionKeep, FallbackAction: ActionKeep, Confidence: math.NaN()}).Validate(); err == nil {
		t.Fatalf("expected NaN confidence rejection")
	}
}
