package routing_test

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
	"github.com/WillBeebe/nectere/v2/internal/swarm/routing/internal/routew5"
)

func TestWave5PolicyGatesAndInvariants(t *testing.T) {
	// Standing safety invariant: hard pin blocks even "escalate" (including oversized/non-ASCII actions).
	for _, act := range []string{"escalate", "taper_thinking", "", strings.Repeat("a", 128), "escalate\xff"} {
		if routing.CanCommitMidTaskAction(act, 1, 0, true, false) {
			t.Fatalf("CanCommitMidTaskAction(%q) bypassed explicitModelPin!", act)
		}
		if routing.CanCommitMidTaskAction(act, 2, 0, true, false) {
			t.Fatalf("CanCommitMidTaskAction(%q, gen=2) bypassed explicitModelPin!", act)
		}
	}
	if !routing.CanCommitMidTaskAction("escalate", 3, 2, false, false) {
		t.Fatal("unpinned escalation should be permitted across gen>=2")
	}
	if routing.CanCommitMidTaskAction(strings.Repeat(" ", 10)+"escalate", 3, 0, false, false) {
		t.Fatal("escalate match is exact without trim")
	}

	// Case-sensitive arms and categories + length bounds.
	if routing.ShouldActuate("active", "Treatment") {
		t.Fatal("arm must be case-sensitive")
	}
	if routing.StrategyForCategory("Thinking_Effort") != routing.StrategyAuto {
		t.Fatal("category must be case-sensitive")
	}
	if routing.IsEnabledMode("shadow\xff") || routing.IsEnabledMode(strings.Repeat("a", 128)) {
		t.Fatal("invalid/oversized mode must return false")
	}

	// ShouldEmitGraphSplitHint handles negative inputs safely (no uint64 underflow).
	if routing.ShouldEmitGraphSplitHint(-10, -5, 10, 10) {
		t.Fatal("negative churnCount must not wrap uint64 and trigger split hint")
	}
	if !routing.ShouldEmitGraphSplitHint(1, 1, 4, 2) {
		t.Fatal("exact threshold 1/1/4/2 should trigger split hint")
	}

	// ThinkingStartCandidateIndices works natively up to 64 rungs and falls back above 64.
	idx50 := routing.ThinkingStartCandidateIndices(50, 0, routing.ProfileFastStandard, false)
	if len(idx50) == 0 || idx50[0] != 3 || idx50[len(idx50)-1] != 1 {
		t.Fatalf("ThinkingStartCandidateIndices(len=50) unexpected: %v", idx50)
	}
	if idxNeg := routing.ThinkingStartCandidateIndices(4, -1, routing.ProfileFastStandard, false); idxNeg != nil {
		t.Fatalf("ThinkingStartCandidateIndices(curIdx=-1) = %v, want nil", idxNeg)
	}

	// ModelTierStartCandidates > 16 next enums (up to 32 in routew5).
	next20 := make([]string, 20)
	for i := range next20 {
		next20[i] = fmt.Sprintf("tier-%02d", i)
	}
	cands := routing.ModelTierStartCandidates(next20, []string{"lite-0"}, "tier-00", false, true, routing.ProfileFastStandard, false)
	if len(cands) != 19 || cands[0].Enum != "tier-19" {
		t.Fatalf("ModelTierStartCandidates(20 next) unexpected: len=%d first=%+v", len(cands), cands[0])
	}

	// EvaluateMidTaskAction NaN confidence sanitizes to 0 and rejects switch.
	actRes := routing.EvaluateMidTaskAction(routing.MidTaskActionInput{
		Category:         routing.CategoryThinkingEffort,
		RawAction:        routing.ActionTaperThinking,
		Confidence:       math.NaN(),
		MinConfThinking:  0.5,
		HasAction:        true,
		CanTaperThinking: true,
	})
	if actRes.ShouldSwitch || actRes.EffectiveAction != routing.ActionKeep || actRes.RecordedAction != routing.ActionTaperThinking {
		t.Fatalf("NaN confidence EvaluateMidTaskAction = %+v", actRes)
	}

	// ShouldCheckMidTask with prevStep > stepCount must not trap on uint32 underflow, while normal interval blocks.
	if !routing.ShouldCheckMidTask(5, 10, 5, 5, 1, 1, 10, 10, false) {
		t.Fatal("prevStep > stepCount counter reset should cleanly allow without uint32 trap")
	}
	if routing.ShouldCheckMidTask(8, 6, 5, 5, 1, 1, 10, 10, false) {
		t.Fatal("below both intervalSteps and intervalCalls must block")
	}

	// ClampDDPPrior extreme Int64 bounds without signed overflow.
	if next, changed := routing.ClampDDPPrior(math.MaxInt64, 5); next != 2 || !changed {
		t.Fatalf("ClampDDPPrior(MaxInt64, +5) = (%d, %v), want (2, true)", next, changed)
	}
	if next, changed := routing.ClampDDPPrior(math.MinInt64, -5); next != -2 || !changed {
		t.Fatalf("ClampDDPPrior(MinInt64, -5) = (%d, %v), want (-2, true)", next, changed)
	}
}

func TestWave5DAGAndRouteW5Direct(t *testing.T) {
	// Directly verify routew5.TryW5ComputeDagMetrics handles 200-node 594-edge DAG without error or step exhaustion.
	n := 200
	outStart := make([]int64, n+1)
	var outDst []int64
	inDeg := make([]int64, n)
	for u := range n {
		outStart[u] = int64(len(outDst))
		for k := 1; k <= 3 && u+k < n; k++ {
			outDst = append(outDst, int64(u+k))
			inDeg[u+k]++
		}
	}
	outStart[n] = int64(len(outDst))
	direct, err := routew5.TryW5ComputeDagMetrics(int64(n), 0, outStart, outDst, inDeg)
	if err != nil {
		t.Fatalf("TryW5ComputeDagMetrics(200 nodes) err = %v", err)
	}
	if direct.MaxDepth != 200 || direct.CriticalRemain != 199 || direct.FanOut != 3 || direct.TransitiveFanOut != 199 || !direct.OnCriticalPath {
		t.Fatalf("unexpected direct 200-node DAG metrics: %+v", direct)
	}

	// Duplicate node names follow last-writer-wins parity with map[string]int.
	dupNodes := []routing.DAGNode{
		{Key: "k0", Name: "shared"},
		{Key: "k1", Name: "shared", Deps: []routing.DAGDep{{Primary: "k0"}}},
	}
	m := routing.ComputeDAGMetrics(dupNodes, "shared")
	if m.Depth != 2 || m.MaxDepth != 2 || m.CriticalRemain != 0 {
		t.Fatalf("duplicate name last-writer-wins mismatch: %+v", m)
	}

	// Direct empty DAG check.
	emp, err := routew5.TryW5ComputeDagMetrics(0, -1, nil, nil, nil)
	if err != nil || emp.Depth != 1 || emp.MaxDepth != 1 || !emp.OnCriticalPath {
		t.Fatalf("empty TryW5ComputeDagMetrics = (%+v, %v)", emp, err)
	}
}

func TestWave5OutcomesAndPricingBoundaries(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want bool
	}{
		{"accept", false},
		{"reject", false},
		{"incomplete", false},
		{" accept", true},
		{"ACCEPT", true},
		{"accept\xff", true},
		{"accept" + strings.Repeat(" ", 100), true},
		{strings.Repeat("x", 65), true},
	} {
		if got := routing.IsNonWorkTerminalOutcome(tc.in); got != tc.want {
			t.Errorf("IsNonWorkTerminalOutcome(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}

	if got := routing.OutcomeToTrialStatus("  CANCEL "); got != routing.StatusCancelled {
		t.Fatalf("OutcomeToTrialStatus = %q, want %q", got, routing.StatusCancelled)
	}
	if got := routing.OutcomeToTrialStatus("CUSTOM_OUTCOME"); got != "CUSTOM_OUTCOME" {
		t.Fatalf("OutcomeToTrialStatus unknown = %q", got)
	}

	// Negative counters clamp to 0 cleanly; NaN margin defaults cleanly.
	cl := routing.ClampMonotonicTokenUsage(
		routing.TokenUsage{InputTokens: -10, OutputTokens: 50, ModelCalls: -2},
		routing.TokenUsage{InputTokens: 20, OutputTokens: 10, ModelCalls: 3},
	)
	if cl.InputTokens != 20 || cl.OutputTokens != 50 || cl.ModelCalls != 3 {
		t.Fatalf("ClampMonotonicTokenUsage = %+v", cl)
	}

	be := routing.EvaluateTaperCacheBreakEven(routing.CacheBreakEvenInput{
		FromRank: 4, ToRank: 3, ContextTokens: 100_000, ExpectedRemainingCalls: 1, Margin: math.NaN(),
	})
	if be.Margin != routing.DefaultCacheBreakEvenMargin || be.Allow || !be.BlockedByCacheBust {
		t.Fatalf("NaN margin break-even = %+v", be)
	}

	// Direct check of routew5 price rates consistency across ranks.
	for _, r := range []int{-1, 0, 1, 2, 3, 4, 99} {
		pr := routing.PriceRatesForRank(r)
		w5, err := routew5.TryW5PriceRatesForRank(int64(r))
		if err != nil {
			t.Fatalf("TryW5PriceRatesForRank(%d) err = %v", r, err)
		}
		if pr.InputPerM != w5.InputPerM || pr.OutputPerM != w5.OutputPerM || pr.PerCallFloor != w5.PerCallFloor {
			t.Fatalf("rank %d mismatch: %+v vs %+v", r, pr, w5)
		}
	}
	_ = slices.Equal([]int{1}, []int{1})
}
