package decisions

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/decisions/internal/promptsf5"
)

func TestPromptsF5_NonASCIIUTF8AndBoundaries(t *testing.T) {
	const utf8Sample = "catēna — résumé 日本語 🚀"

	// 1. ContextCompact metering_class preserves non-ASCII verbatim while ASCII-lowercasing.
	// Direct Fari check verifies full 17-byte UTF-8 before Go's 16-byte RedactAndCompact field limit.
	ccTpl, err := promptsf5.TryBuildContextCompactTemplate(promptsf5.ContextCompactMeta{
		MeteringClass: "  Catēna-日本語  ",
	})
	if err != nil {
		t.Fatalf("TryBuildContextCompactTemplate: %v", err)
	}
	if got := ccTpl.Fields[8].ComputedValue; got != "catēna-日本語" {
		t.Fatalf("Fari metering_class = %q, want %q", got, "catēna-日本語")
	}
	cc := BuildContextCompactPrompt(ContextCompactInput{
		SwarmID:            utf8Sample,
		TaskName:           "task-" + utf8Sample,
		MeteringClass:      "  Catēna-日本  ",
		BudgetRemainingPct: 82.5,
		CacheHitRatioPct:   91.2,
		Purpose:            utf8Sample,
	})
	ccTxt := cc.Request.Input[0].Text.Text
	for _, want := range []string{
		"swarm_id: " + utf8Sample,
		"metering_class: catēna-日本",
		"budget_remaining: 82.5%",
		"hit=91.2%",
	} {
		if !strings.Contains(ccTxt, want) {
			t.Fatalf("ContextCompact missing %q in:\n%s", want, ccTxt)
		}
	}

	// 2. Oversized >128B MeteringClass still compacts cleanly without trapping or failing.
	ccHuge := BuildContextCompactPrompt(ContextCompactInput{
		MeteringClass: strings.Repeat("WTU-日本語-", 40),
	})
	if !strings.Contains(ccHuge.Request.Input[0].Text.Text, "metering_class: wtu-日本語") {
		t.Fatalf("oversized MeteringClass failed to normalize cleanly:\n%s", ccHuge.Request.Input[0].Text.Text)
	}

	// 3. NaN / +Inf / -Inf percentages format safely without trapping.
	for _, tc := range []struct {
		name string
		pct  float64
		want string
	}{
		{"nan", math.NaN(), "hit=NaN%"},
		{"pos_inf", math.Inf(1), "hit=+Inf%"},
		{"neg_inf", math.Inf(-1), "hit=-Inf%"},
		{"zero", 0.0, "hit=0.0%"},
		{"full", 100.0, "hit=100.0%"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sp := BuildContextCompactPrompt(ContextCompactInput{CacheHitRatioPct: tc.pct})
			if !strings.Contains(sp.Request.Input[0].Text.Text, tc.want) {
				t.Fatalf("CacheHitRatioPct=%v: want %q in:\n%s", tc.pct, tc.want, sp.Request.Input[0].Text.Text)
			}
		})
	}

	// 4. HedgeRound exact cap (63) succeeds and cap+1 (64) fails closed; UTF-8 voices preserved verbatim.
	takes63 := make([]HedgeTake, MaxChoiceOptions)
	for i := range takes63 {
		takes63[i] = HedgeTake{Voice: fmt.Sprintf("v%d-%s", i, utf8Sample), Text: utf8Sample}
	}
	spec63, err := BuildHedgeRoundPrompt(HedgeRoundInput{
		Question: utf8Sample,
		Context:  utf8Sample,
		Takes:    takes63,
	})
	if err != nil {
		t.Fatalf("BuildHedgeRoundPrompt(cap=63): %v", err)
	}
	wantCrit0 := fmt.Sprintf("take_0 (%s) is the strongest, most accurate, and best-supported candidate answer.",
		RedactAndCompact("v0-"+utf8Sample, 64))
	if got := spec63.Request.Questions["best"].Choice.Criteria["take_0"]; got != wantCrit0 {
		t.Fatalf("UTF-8 voice criteria mismatch:\ngot:  %q\nwant: %q", got, wantCrit0)
	}
	takes64 := append(takes63, HedgeTake{Voice: "overflow", Text: "extra"})
	if _, err := BuildHedgeRoundPrompt(HedgeRoundInput{Question: utf8Sample, Takes: takes64}); err == nil {
		t.Fatalf("expected cap+1 (64 takes) to fail closed")
	}

	// 5. Direct Fari cap+1 check on TryBuildHedgeRoundTemplate.
	if res, err := promptsf5.TryBuildHedgeRoundTemplate(promptsf5.HedgeRoundMeta{TakeCount: 64}); err != nil || res.Ok || res.ErrCode != "invalid_take_count" {
		t.Fatalf("TryBuildHedgeRoundTemplate(64) = (%+v, %v), want invalid_take_count", res, err)
	}
}

func TestPromptsF5_FuzzParityAgainstReference(t *testing.T) {
	// Deterministic fuzz verifying TakeOptionID, DAGReflex formatting, and HedgeRound limits/counts.
	for i := -10; i <= 70; i++ {
		wantID := fmt.Sprintf("take_%d", i)
		if got := TakeOptionID(i); got != wantID {
			t.Fatalf("TakeOptionID(%d) = %q, want %q", i, got, wantID)
		}
	}
	for n := 0; n <= 66; n++ {
		takes := make([]HedgeTake, n)
		for j := range takes {
			takes[j] = HedgeTake{Voice: fmt.Sprintf("voice_%d", j), Text: fmt.Sprintf("ans_%d", j)}
		}
		sp, err := BuildHedgeRoundPrompt(HedgeRoundInput{Question: "q?", Takes: takes, Depth: n % 3, Tier: n % 2})
		if n < 1 || n > MaxChoiceOptions {
			if err == nil {
				t.Fatalf("n=%d: expected error", n)
			}
			continue
		}
		if err != nil {
			t.Fatalf("n=%d: unexpected error: %v", n, err)
		}
		wantQ := 2*n + 1
		if len(sp.Request.Questions) != wantQ || len(sp.Request.QuestionOrder) != wantQ {
			t.Fatalf("n=%d: question count=%d order=%d want=%d", n, len(sp.Request.Questions), len(sp.Request.QuestionOrder), wantQ)
		}
		wantPrimary := "best"
		if n == 1 {
			wantPrimary = "any_fit"
		}
		if sp.PrimaryQuestionID != wantPrimary {
			t.Fatalf("n=%d: primary=%q want=%q", n, sp.PrimaryQuestionID, wantPrimary)
		}
	}
	for _, ddp := range []int{-2, -1, 0, 1, 2} {
		sp := BuildDAGReflexPrompt(DAGReflexInput{
			RunID: "r", NodeID: "n", ActiveNodes: 2, TotalNodes: 5, DAGDepth: 1, KahnDepth: ddp + 2,
			GraphDifficultyPrior: ddp, Attempt: 2, MaxRetries: 3, BudgetRemainingPct: 33.3,
		})
		txt := sp.Request.Input[0].Text.Text
		wantDDP := fmt.Sprintf("ddp_prior: %+d", ddp)
		if !strings.Contains(txt, wantDDP) {
			t.Fatalf("ddp=%d: missing %q in:\n%s", ddp, wantDDP, txt)
		}
	}
}

func TestPromptsF5_NaNBudgetDoesNotFormatNaN(t *testing.T) {
	// 1. BuildDAGReflexPrompt with BudgetRemainingPct=NaN must omit budget_remaining (not format "NaN%")
	//    and MaxRetries=MaxInt must not trap or overflow.
	dag := BuildDAGReflexPrompt(DAGReflexInput{
		RunID: "r1", NodeID: "n1", BudgetRemainingPct: math.NaN(),
		Attempt: 1, MaxRetries: math.MaxInt,
	})
	dagTxt := dag.Request.Input[0].Text.Text
	if strings.Contains(dagTxt, "budget_remaining:") {
		t.Fatalf("BuildDAGReflexPrompt(NaN budget) leaked budget_remaining:\n%s", dagTxt)
	}

	// 2. BuildTaskStartRouterPrompt with BudgetRemainingPct=NaN (both unconfigured & configured).
	tsUnconf := BuildTaskStartRouterPrompt(TaskStartRouterInput{
		SwarmID: "s1", TaskName: "t1", BudgetConfigured: false, BudgetRemainingPct: math.NaN(),
	})
	if strings.Contains(tsUnconf.Request.Input[0].Text.Text, "budget_remaining:") {
		t.Fatalf("TaskStartRouter(unconfigured, NaN) leaked budget_remaining:\n%s", tsUnconf.Request.Input[0].Text.Text)
	}
	tsConf := BuildTaskStartRouterPrompt(TaskStartRouterInput{
		SwarmID: "s1", TaskName: "t1", BudgetConfigured: true, BudgetRemainingPct: math.NaN(),
	})
	if strings.Contains(tsConf.Request.Input[0].Text.Text, "exhausted") {
		t.Fatalf("TaskStartRouter(configured, NaN) misclassified NaN as exhausted:\n%s", tsConf.Request.Input[0].Text.Text)
	}

	// 3. BuildContextCompactPrompt with BudgetRemainingPct=NaN must omit budget_remaining.
	cc := BuildContextCompactPrompt(ContextCompactInput{
		SwarmID: "s1", TaskName: "t1", BudgetRemainingPct: math.NaN(),
	})
	if strings.Contains(cc.Request.Input[0].Text.Text, "budget_remaining:") {
		t.Fatalf("ContextCompact(NaN) leaked budget_remaining:\n%s", cc.Request.Input[0].Text.Text)
	}
}
