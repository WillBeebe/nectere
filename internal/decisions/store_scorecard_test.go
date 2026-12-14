package decisions

import (
	"context"
	"fmt"
	"go/parser"
	"go/token"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func boolPtr(b bool) *bool { return &b }

func TestProductionFilesHaveZeroModerncSQLiteImports(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, ent := range entries {
		name := ent.Name()
		if ent.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile(%s): %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.Contains(p, "modernc.org/sqlite") {
				t.Fatalf("production file %s MUST NOT import %q", name, p)
			}
		}
	}
}

func TestStructLayouts_PointerGrouping(t *testing.T) {
	containsPtr := func(rt reflect.Type) bool {
		var walk func(reflect.Type) bool
		walk = func(x reflect.Type) bool {
			switch x.Kind() {
			case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
				return true
			case reflect.Array:
				return x.Len() > 0 && walk(x.Elem())
			case reflect.Struct:
				for i := 0; i < x.NumField(); i++ {
					if walk(x.Field(i).Type) {
						return true
					}
				}
			}
			return false
		}
		return walk(rt)
	}
	lastPtrEnd := func(rt reflect.Type) uintptr {
		var end uintptr
		for i := 0; i < rt.NumField(); i++ {
			f := rt.Field(i)
			if containsPtr(f.Type) {
				if e := f.Offset + f.Type.Size(); e > end {
					end = e
				}
			}
		}
		return end
	}

	for _, tc := range []struct {
		name string
		typ  reflect.Type
	}{
		{"Config", reflect.TypeOf(Config{})},
		{"ShadowRunner", reflect.TypeOf(ShadowRunner{})},
		{"Observation", reflect.TypeOf(Observation{})},
		{"Scorecard", reflect.TypeOf(Scorecard{})},
		{"PlanLintInput", reflect.TypeOf(PlanLintInput{})},
	} {
		sz := tc.typ.Size()
		ptrEnd := lastPtrEnd(tc.typ)
		if ptrEnd >= sz {
			t.Fatalf("%s should have pointer-free scalar tail (size=%d ptrEnd=%d)", tc.name, sz, ptrEnd)
		}
	}
}

func TestStoreSQLiteWAL_ObservationsOutcomesAndUpsertMerge(t *testing.T) {
	dir := t.TempDir()
	st, err := OpenStore(dir)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() { _ = st.Close() }()

	if filepath.Base(st.DBPath()) != ShadowDBFileName {
		t.Fatalf("expected %s, got %s", ShadowDBFileName, st.DBPath())
	}
	ctx := context.Background()
	jm, err := st.JournalMode(ctx)
	if err != nil || jm != "wal" {
		t.Fatalf("expected journal_mode=wal, got (%q, %v)", jm, err)
	}

	now := time.Now().UTC()
	if err := st.RecordObservation(ctx, Observation{
		DecisionID:     "d-wal-1",
		Hook:           HookPlanLint,
		QuestionID:     "plan_sound",
		QuestionType:   string(QuestionTypeNoul),
		Model:          DefaultModel,
		ABGroup:        "v5xs",
		SwarmID:        "swm-1",
		TaskName:       "t1",
		PredictedLabel: "true",
		PredictedBool:  boolPtr(true),
		PredictedProb:  0.94,
		Confidence:     0.94,
		Applicability:  1.0,
		LatencyMs:      45,
		InputTokens:    128,
		CreatedAt:      now,
	}); err != nil {
		t.Fatalf("RecordObservation: %v", err)
	}

	// First record baseline outcome, then update later with actual ground truth.
	if err := st.RecordOutcome(ctx, Outcome{
		DecisionID:    "d-wal-1",
		Hook:          HookPlanLint,
		BaselineLabel: "true",
		BaselineBool:  boolPtr(true),
		CreatedAt:     now,
	}); err != nil {
		t.Fatalf("RecordOutcome baseline: %v", err)
	}
	if err := st.RecordOutcome(ctx, Outcome{
		DecisionID:     "d-wal-1",
		ActualLabel:    "true",
		ActualBool:     boolPtr(true),
		OutcomeSuccess: boolPtr(true),
		CreatedAt:      now.Add(time.Second),
	}); err != nil {
		t.Fatalf("RecordOutcome actual: %v", err)
	}

	joined, err := st.ListJoinedEvaluations(ctx, ScorecardFilter{Hook: HookPlanLint})
	if err != nil {
		t.Fatalf("ListJoinedEvaluations: %v", err)
	}
	if len(joined) != 1 || joined[0].Outcome == nil {
		t.Fatalf("expected 1 joined evaluation, got %+v", joined)
	}
	if joined[0].Outcome.BaselineLabel != "true" || joined[0].Outcome.ActualLabel != "true" {
		t.Fatalf("expected preserved baseline + updated actual, got %+v", joined[0].Outcome)
	}
}

func TestPredictionsMatch_NeverConflatesDistinctChoiceLabels(t *testing.T) {
	// Distinct multi-class Choice action pairs MUST NEVER falsely match, even if
	// stale/erroneous bool pointers are passed alongside non-empty action labels.
	disjointPairs := [][2]string{
		{"retry", "escalate_model"},
		{"skip_continue", "fail_fast"},
		{"normal", "urgent"},
		{"override_accept", "reject_or_abort"},
		{"allow_once", "allow_conversation"},
		{"prune_lost", "prune_stalled"},
	}
	for _, pair := range disjointPairs {
		if predictionsMatch(pair[0], nil, pair[1], nil) {
			t.Fatalf("predictionsMatch(%q, nil, %q, nil) must be false", pair[0], pair[1])
		}
		if predictionsMatch(pair[0], boolPtr(true), pair[1], boolPtr(true)) {
			t.Fatalf("predictionsMatch(%q, true, %q, true) must NOT conflate distinct non-bool labels", pair[0], pair[1])
		}
	}

	// Exact Choice matches ignore case/whitespace.
	if !predictionsMatch("Retry ", nil, "retry", nil) {
		t.Fatalf("expected case-insensitive normalized Choice match")
	}

	// Explicit Noul boolean predictions still map onto polarity labels ("allow"/"deny", etc.).
	if !predictionsMatch("true", boolPtr(true), "allow", nil) {
		t.Fatalf("expected Noul true to match 'allow' baseline")
	}
	if !predictionsMatch("false", boolPtr(false), "deny", nil) {
		t.Fatalf("expected Noul false to match 'deny' baseline")
	}
	if predictionsMatch("true", boolPtr(true), "deny", nil) {
		t.Fatalf("expected Noul true NOT to match 'deny'")
	}
	if !predictionsMatch("", boolPtr(true), "override_accept", nil) {
		t.Fatalf("expected empty predLabel with explicit true to match 'override_accept'")
	}
}

func TestComputeScorecard_MultiClassChoiceDisagreementsNotInflated(t *testing.T) {
	st, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() { _ = st.Close() }()

	ctx := context.Background()
	base := time.Now().UTC().Add(-time.Minute)

	cases := []struct {
		hook   string
		model  string
		abGrp  string
		pred   string
		target string
	}{
		{HookDAGReflex, DefaultModel, "v5xs", "retry", "escalate_model"},
		{HookDAGReflex, DefaultModel, "v5xs", "skip_continue", "fail_fast"},
		{HookBranchPrune, DefaultModel, "v5xs", "keep", "prune_lost"},
		{HookDissentTriage, DefaultModel, "v5xs", "override_accept", "reject_or_abort"},
		{HookDAGReflex, DefaultABModel, "v4xs", "retry", "escalate_model"},
		{HookDAGReflex, DefaultABModel, "v4xs", "skip_continue", "fail_fast"},
		{HookBranchPrune, DefaultABModel, "v4xs", "keep", "prune_lost"},
		{HookDissentTriage, DefaultABModel, "v4xs", "override_accept", "reject_or_abort"},
		{HookDAGReflex, DefaultModel, "v5xs", "retry", "escalate_model"},
		{HookBranchPrune, DefaultModel, "v5xs", "keep", "prune_lost"},
		{HookDissentTriage, DefaultABModel, "v4xs", "override_accept", "reject_or_abort"},
		{HookDAGReflex, DefaultABModel, "v4xs", "skip_continue", "fail_fast"},
	}

	for i, tc := range cases {
		id := fmt.Sprintf("choice-disagree-%02d", i)
		ts := base.Add(time.Duration(i) * time.Second)
		if err := st.RecordObservation(ctx, Observation{
			DecisionID:     id,
			Hook:           tc.hook,
			QuestionID:     "action",
			QuestionType:   string(QuestionTypeChoice),
			Model:          tc.model,
			ABGroup:        tc.abGrp,
			PredictedLabel: tc.pred,
			PredictedBool:  nil,
			Confidence:     0.95,
			Applicability:  1.0,
			LatencyMs:      60,
			InputTokens:    150,
			CreatedAt:      ts,
		}); err != nil {
			t.Fatalf("RecordObservation %d: %v", i, err)
		}
		if err := st.RecordOutcome(ctx, Outcome{
			DecisionID:    id,
			Hook:          tc.hook,
			BaselineLabel: tc.target,
			ActualLabel:   tc.target,
			CreatedAt:     ts,
		}); err != nil {
			t.Fatalf("RecordOutcome %d: %v", i, err)
		}
	}

	sc, err := ComputeScorecard(ctx, st, ScorecardFilter{})
	if err != nil {
		t.Fatalf("ComputeScorecard: %v", err)
	}
	if sc.N != len(cases) {
		t.Fatalf("N=%d want %d", sc.N, len(cases))
	}
	if sc.AgreementPct != 0 || sc.OutcomeAccuracyPct != 0 || sc.PrecisionHiConf != 0 {
		t.Fatalf("distinct multi-class Choice labels must yield 0 agreement/accuracy/hi-conf, got agreement=%.2f acc=%.2f hiConf=%.2f",
			sc.AgreementPct, sc.OutcomeAccuracyPct, sc.PrecisionHiConf)
	}
	if sc.AB.V5XS.AgreementPct != 0 || sc.AB.V4XS.AgreementPct != 0 || sc.AB.Delta.AgreementPct != 0 {
		t.Fatalf("A/B Choice disagreements must not inflate A/B agreement: %+v", sc.AB)
	}
	if len(sc.RecentDisagreements) != len(cases) {
		t.Fatalf("expected all %d disagreements recorded, got %d", len(cases), len(sc.RecentDisagreements))
	}
	if sc.Verdict != VerdictToss {
		t.Fatalf("expected TOSS verdict on 0%% accuracy, got %q (%s)", sc.Verdict, sc.VerdictReason)
	}
}

func TestComputeScorecard_MetricsVerdictsABAndCalibration(t *testing.T) {
	ctx := context.Background()
	st, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer func() { _ = st.Close() }()

	// 1) Insufficient data when N < 10.
	base := time.Now().UTC().Add(-10 * time.Minute)
	for i := 0; i < 4; i++ {
		id := fmt.Sprintf("insuf-%d", i)
		_ = st.RecordObservation(ctx, Observation{
			DecisionID: id, Hook: HookPlanLint, QuestionType: string(QuestionTypeNoul),
			Model: DefaultModel, ABGroup: "v5xs", PredictedLabel: "true", PredictedBool: boolPtr(true),
			Confidence: 0.90, LatencyMs: 40, InputTokens: 100, CreatedAt: base.Add(time.Duration(i) * time.Second),
		})
		_ = st.RecordOutcome(ctx, Outcome{
			DecisionID: id, Hook: HookPlanLint, BaselineLabel: "true", ActualLabel: "true", CreatedAt: base,
		})
	}
	insufSC, err := ComputeScorecard(ctx, st, ScorecardFilter{Hook: HookPlanLint})
	if err != nil {
		t.Fatalf("ComputeScorecard insuf: %v", err)
	}
	if insufSC.Verdict != VerdictInsufficientData {
		t.Fatalf("expected INSUFFICIENT_DATA, got %q", insufSC.Verdict)
	}

	// 2) KEEP scorecard on dissent_triage with calibrated V5XS (better/faster) vs V4XS.
	for i := 0; i < 20; i++ {
		id := fmt.Sprintf("keep-%02d", i)
		model, ab := DefaultModel, "v5xs"
		lat := int64(50 + i)
		tok := int64(100 + i*2)
		conf := 0.96
		pred := "override_accept"
		actual := "override_accept"
		if i%2 == 1 {
			pred = "reject_or_abort"
			actual = "reject_or_abort"
		}
		if i >= 16 { // 4 V4XS samples, 1 wrong
			model, ab = DefaultABModel, "v4xs"
			lat += 100
			if i == 19 {
				actual = "override_accept" // false deny on V4XS
				conf = 0.65
			}
		}
		ts := base.Add(time.Duration(i) * time.Second)
		_ = st.RecordObservation(ctx, Observation{
			DecisionID: id, Hook: HookDissentTriage, QuestionID: "triage_action", QuestionType: string(QuestionTypeChoice),
			Model: model, ABGroup: ab, PredictedLabel: pred, Confidence: conf, Applicability: 1.0,
			LatencyMs: lat, InputTokens: tok, CreatedAt: ts,
		})
		_ = st.RecordOutcome(ctx, Outcome{
			DecisionID: id, Hook: HookDissentTriage, BaselineLabel: pred, ActualLabel: actual, CreatedAt: ts,
		})
	}
	keepSC, err := ComputeScorecard(ctx, st, ScorecardFilter{Hook: HookDissentTriage})
	if err != nil {
		t.Fatalf("ComputeScorecard keep: %v", err)
	}
	if keepSC.Verdict != VerdictKeep {
		t.Fatalf("expected KEEP verdict, got %q (%s)", keepSC.Verdict, keepSC.VerdictReason)
	}
	if len(keepSC.ECEBins) != 10 {
		t.Fatalf("expected 10 ECE bins, got %d", len(keepSC.ECEBins))
	}
	if keepSC.P50LatencyMs <= 0 || keepSC.P95LatencyMs < keepSC.P50LatencyMs {
		t.Fatalf("invalid latency percentiles: p50=%v p95=%v", keepSC.P50LatencyMs, keepSC.P95LatencyMs)
	}
	if keepSC.P50Tokens <= 0 || keepSC.P95Tokens < keepSC.P50Tokens {
		t.Fatalf("invalid token percentiles: p50=%v p95=%v", keepSC.P50Tokens, keepSC.P95Tokens)
	}
	if keepSC.AB.V5XS.N != 16 || keepSC.AB.V4XS.N != 4 {
		t.Fatalf("unexpected A/B counts: %+v", keepSC.AB)
	}
	if keepSC.AB.Delta.P50LatencyMs >= 0 {
		t.Fatalf("expected negative v5xs-v4xs latency delta, got %v", keepSC.AB.Delta.P50LatencyMs)
	}
	if keepSC.FalseDenyCount != 1 || keepSC.FalseAcceptCount != 0 {
		t.Fatalf("expected 1 false deny and 0 false accept, got FA=%d FD=%d", keepSC.FalseAcceptCount, keepSC.FalseDenyCount)
	}
	if keepSC.Brier <= 0 || keepSC.Brier >= 0.15 || keepSC.ECE > 0.10 {
		t.Fatalf("unexpected Brier/ECE: brier=%v ece=%v", keepSC.Brier, keepSC.ECE)
	}

	// 3) TUNE scorecard: decent accuracy (80%), overconfident ECE (>0.08), FalseAccept (1/5=20% > 10% keep, <= 30% toss).
	for i := 0; i < 15; i++ {
		id := fmt.Sprintf("tune-%02d", i)
		pred := "true"
		actual := "allow"
		predBool := true
		actualBool := true
		switch {
		case i >= 8 && i <= 11: // 4 TN
			pred, predBool = "false", false
			actual, actualBool = "deny", false
		case i == 12: // 1 FP
			pred, predBool = "true", true
			actual, actualBool = "deny", false
		case i >= 13: // 2 FN
			pred, predBool = "false", false
			actual, actualBool = "allow", true
		}
		ts := base.Add(time.Duration(i) * time.Second)
		_ = st.RecordObservation(ctx, Observation{
			DecisionID: id, Hook: HookBranchPrune, QuestionType: string(QuestionTypeNoul),
			Model: DefaultModel, ABGroup: "v5xs", PredictedLabel: pred, PredictedBool: &predBool,
			PredictedProb: 0.95, Confidence: 0.95, LatencyMs: 55, InputTokens: 90, CreatedAt: ts,
		})
		_ = st.RecordOutcome(ctx, Outcome{
			DecisionID: id, Hook: HookBranchPrune, BaselineLabel: pred, BaselineBool: &predBool,
			ActualLabel: actual, ActualBool: &actualBool, CreatedAt: ts,
		})
	}
	tuneSC, err := ComputeScorecard(ctx, st, ScorecardFilter{Hook: HookBranchPrune})
	if err != nil {
		t.Fatalf("ComputeScorecard tune: %v", err)
	}
	if tuneSC.Verdict != VerdictTune {
		t.Fatalf("expected TUNE verdict, got %q (%s)", tuneSC.Verdict, tuneSC.VerdictReason)
	}
	if tuneSC.FalseAcceptCount != 1 || math.Abs(tuneSC.FalseAcceptRate-0.20) > 1e-9 {
		t.Fatalf("expected 1 false accept (rate 0.20 over 5 negatives), got count=%d rate=%v", tuneSC.FalseAcceptCount, tuneSC.FalseAcceptRate)
	}
	if len(tuneSC.RecentDisagreements) != 3 {
		t.Fatalf("expected 3 disagreements, got %d", len(tuneSC.RecentDisagreements))
	}

	// 4) Error rate TOSS check.
	for i := 0; i < 12; i++ {
		id := fmt.Sprintf("err-%02d", i)
		errTxt := ""
		if i < 6 {
			errTxt = "deadline exceeded"
		}
		_ = st.RecordObservation(ctx, Observation{
			DecisionID: id, Hook: HookCostRouter, QuestionType: string(QuestionTypeChoice),
			Model: DefaultModel, ErrorText: errTxt, LatencyMs: 100, CreatedAt: base.Add(time.Duration(i) * time.Second),
		})
	}
	errSC, err := ComputeScorecard(ctx, st, ScorecardFilter{Hook: HookCostRouter})
	if err != nil {
		t.Fatalf("ComputeScorecard err: %v", err)
	}
	if errSC.Verdict != VerdictToss || math.Abs(errSC.ErrorRate-0.5) > 1e-9 {
		t.Fatalf("expected TOSS at 50%% error rate, got verdict=%q errRate=%v", errSC.Verdict, errSC.ErrorRate)
	}
}

func TestStore_ConcurrentWritesReadsAndClose(t *testing.T) {
	st, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	ctx := context.Background()

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 8; i++ {
				id := fmt.Sprintf("race-%d-%d", gid, i)
				_ = st.RecordObservation(ctx, Observation{
					DecisionID:   id,
					Hook:         HookDAGReflex,
					QuestionType: string(QuestionTypeChoice),
					Model:        DefaultModel,
					CreatedAt:    time.Now().UTC(),
				})
				_ = st.RecordOutcome(ctx, Outcome{
					DecisionID:    id,
					Hook:          HookDAGReflex,
					BaselineLabel: "retry",
				})
				_, _ = st.ListJoinedEvaluations(ctx, ScorecardFilter{Hook: HookDAGReflex})
			}
		}(g)
	}
	for c := 0; c < 3; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(2 * time.Millisecond)
			_ = st.Close()
		}()
	}
	wg.Wait()
	if err := st.Close(); err != nil {
		t.Fatalf("idempotent post-concurrent Close: %v", err)
	}
}
