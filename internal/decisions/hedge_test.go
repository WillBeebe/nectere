package decisions

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
)

func TestHookHedgeRound_DoesNotMutateAllHooks(t *testing.T) {
	if HookHedgeRound != "hedge_round" {
		t.Fatalf("HookHedgeRound = %q, want %q", HookHedgeRound, "hedge_round")
	}
	if len(AllHooks) != 8 {
		t.Fatalf("AllHooks len = %d, want 8 (%v)", len(AllHooks), AllHooks)
	}
	if slices.Contains(AllHooks, HookHedgeRound) {
		t.Fatalf("AllHooks must not include %q to preserve existing shadow scorecard ordering", HookHedgeRound)
	}
}

func TestBuildHedgeRoundPrompt_ValidationCompactionRedactionAndShapes(t *testing.T) {
	// Empty question fails closed.
	if _, err := BuildHedgeRoundPrompt(HedgeRoundInput{
		Question: "   ",
		Takes:    []HedgeTake{{Text: "a"}},
	}); err == nil {
		t.Fatal("expected error for empty question")
	}

	// Zero takes fails closed.
	if _, err := BuildHedgeRoundPrompt(HedgeRoundInput{
		Question: "Which answer?",
	}); err == nil {
		t.Fatal("expected error for 0 takes")
	}

	// >63 takes fails closed.
	tooMany := make([]HedgeTake, MaxChoiceOptions+1)
	for i := range tooMany {
		tooMany[i] = HedgeTake{Text: fmt.Sprintf("take %d", i)}
	}
	if _, err := BuildHedgeRoundPrompt(HedgeRoundInput{
		Question: "Which answer?",
		Takes:    tooMany,
	}); err == nil {
		t.Fatalf("expected error for %d takes (> %d)", len(tooMany), MaxChoiceOptions)
	}

	// Exactly n==1 emits sound_0, done_0, and any_fit (no best choice), default MaxInputBytes=16384.
	secret := "Authorization: Bearer hedge_secret_tok_99999\napi_key=AIzaSyHedgeDummyKey1234567890\npassword=hunter2_hedge"
	spec1, err := BuildHedgeRoundPrompt(HedgeRoundInput{
		Question: "Summarize findings " + secret,
		Context:  strings.Repeat("ctx ", 4000),
		Takes: []HedgeTake{
			{Voice: "v0", Text: strings.Repeat("single take ", 1500) + " " + secret},
		},
	})
	if err != nil {
		t.Fatalf("BuildHedgeRoundPrompt(n=1): %v", err)
	}
	if spec1.Hook != HookHedgeRound || spec1.PrimaryQuestionID != "any_fit" {
		t.Fatalf("n=1 header mismatch: hook=%q primary=%q", spec1.Hook, spec1.PrimaryQuestionID)
	}
	if len(spec1.Request.Questions) != 3 {
		t.Fatalf("n=1 question count = %d, want 3", len(spec1.Request.Questions))
	}
	for _, qid := range []string{"sound_0", "done_0", "any_fit"} {
		q, ok := spec1.Request.Questions[qid]
		if !ok || q.Type() != QuestionTypeNoul {
			t.Fatalf("n=1 expected noul question %q, got %+v", qid, q)
		}
	}
	if _, hasBest := spec1.Request.Questions["best"]; hasBest {
		t.Fatal("n=1 must not emit best choice question")
	}
	txt1 := spec1.Request.Input[0].Text.Text
	if len(txt1) > DefaultHedgeMaxInputBytes || len(txt1) <= DefaultCompactInputBytes {
		t.Fatalf("n=1 input length = %d, want in (%d, %d]", len(txt1), DefaultCompactInputBytes, DefaultHedgeMaxInputBytes)
	}
	for _, leaked := range []string{"hedge_secret_tok_99999", "AIzaSyHedgeDummyKey1234567890", "hunter2_hedge"} {
		if strings.Contains(txt1, leaked) {
			t.Fatalf("n=1 prompt leaked secret %q", leaked)
		}
	}
	if _, err := MarshalCreateDecisionTextproto(spec1.Request); err != nil {
		t.Fatalf("MarshalCreateDecisionTextproto(n=1): %v", err)
	}

	// n==63 boundary emits sound_0..62, done_0..62, and best choice with IncludeNoneOfAbove=true.
	takes63 := make([]HedgeTake, MaxChoiceOptions)
	for i := range takes63 {
		takes63[i] = HedgeTake{Voice: fmt.Sprintf("v%d", i), Text: fmt.Sprintf("candidate answer %d", i)}
	}
	spec63, err := BuildHedgeRoundPrompt(HedgeRoundInput{
		Question: "Pick best candidate",
		Takes:    takes63,
	})
	if err != nil {
		t.Fatalf("BuildHedgeRoundPrompt(n=63): %v", err)
	}
	if spec63.Hook != HookHedgeRound || spec63.PrimaryQuestionID != "best" {
		t.Fatalf("n=63 header mismatch: hook=%q primary=%q", spec63.Hook, spec63.PrimaryQuestionID)
	}
	if len(spec63.Request.Questions) != 2*MaxChoiceOptions+1 {
		t.Fatalf("n=63 question count = %d, want %d", len(spec63.Request.Questions), 2*MaxChoiceOptions+1)
	}
	bestQ := spec63.Request.Questions["best"]
	if bestQ.Choice == nil || !bestQ.Choice.IncludeNoneOfAbove || len(bestQ.Choice.Criteria) != MaxChoiceOptions {
		t.Fatalf("n=63 best choice invalid: %+v", bestQ.Choice)
	}
	if _, err := MarshalCreateDecisionTextproto(spec63.Request); err != nil {
		t.Fatalf("MarshalCreateDecisionTextproto(n=63): %v", err)
	}
}

func TestParseHedgeRoundResponse_ValidAndNoneKeysAndFailClosed(t *testing.T) {
	// 1) n==1 valid via TrueProbability fallback.
	resp1 := CreateDecisionResponse{
		Answers: map[string]Answer{
			"sound_0": {Confidence: 0.85, Applicability: 1.0, Noul: &NoulAnswer{Value: true, TrueProbability: 0.85}},
			"done_0":  {Confidence: 0.72, Applicability: 1.0, Noul: &NoulAnswer{Value: true, Noul: 0.72}},
			"any_fit": {Confidence: 0.90, Applicability: 1.0, Noul: &NoulAnswer{Value: true, Noul: 0.90}},
		},
	}
	m1, err := ParseHedgeRoundResponse(resp1, 1)
	if err != nil {
		t.Fatalf("ParseHedgeRoundResponse(n=1): %v", err)
	}
	if math.Abs(m1.SoundProbs[0]-0.85) > 1e-9 || math.Abs(m1.DoneProbs[0]-0.72) > 1e-9 ||
		math.Abs(m1.TakeProbs[0]-0.90) > 1e-9 || math.Abs(m1.NoneProb-0.10) > 1e-9 || m1.BestIndex != 0 {
		t.Fatalf("unexpected n=1 marks: %+v", m1)
	}

	// 2) n>=2 with all 5 explicit none keys and residual fallback.
	for _, noneKey := range []string{"none_of_the_above", "none_of_above", "NONE_OF_THE_ABOVE", "NONE_OF_ABOVE", "none"} {
		resp := CreateDecisionResponse{
			Answers: map[string]Answer{
				"sound_0": {Noul: &NoulAnswer{Value: true, Noul: 0.80}},
				"done_0":  {Noul: &NoulAnswer{Value: false, Noul: 0.40}},
				"sound_1": {Noul: &NoulAnswer{Value: true, Noul: 0.65}},
				"done_1":  {Noul: &NoulAnswer{Value: false, Noul: 0.30}},
				"best": {
					Choice: &ChoiceAnswer{
						Choice: "take_0",
						Probabilities: map[string]float64{
							"take_0": 0.55,
							"take_1": 0.25,
							noneKey:  0.20,
						},
					},
				},
			},
		}
		m, err := ParseHedgeRoundResponse(resp, 2)
		if err != nil {
			t.Fatalf("noneKey=%q failed: %v", noneKey, err)
		}
		if math.Abs(m.NoneProb-0.20) > 1e-9 || m.BestIndex != 0 || m.BestIsNone {
			t.Fatalf("noneKey=%q unexpected marks: %+v", noneKey, m)
		}
	}

	// Residual fallback max(0, 1-sumKnown), including clamping >1 sums to 0.
	respResidual := CreateDecisionResponse{
		Answers: map[string]Answer{
			"sound_0": {Noul: &NoulAnswer{Noul: 0.9}},
			"done_0":  {Noul: &NoulAnswer{Noul: 0.8}},
			"sound_1": {Noul: &NoulAnswer{Noul: 0.7}},
			"done_1":  {Noul: &NoulAnswer{Noul: 0.5}},
			"best": {
				Choice: &ChoiceAnswer{
					Choice:        "take_0",
					Probabilities: map[string]float64{"take_0": 0.60, "take_1": 0.25},
				},
			},
		},
	}
	mRes, err := ParseHedgeRoundResponse(respResidual, 2)
	if err != nil {
		t.Fatalf("residual failed: %v", err)
	}
	if math.Abs(mRes.NoneProb-0.15) > 1e-9 {
		t.Fatalf("residual NoneProb = %v, want 0.15", mRes.NoneProb)
	}
	respResidualClamp := CreateDecisionResponse{
		Answers: map[string]Answer{
			"sound_0": {Noul: &NoulAnswer{Noul: 0.9}},
			"done_0":  {Noul: &NoulAnswer{Noul: 0.8}},
			"sound_1": {Noul: &NoulAnswer{Noul: 0.7}},
			"done_1":  {Noul: &NoulAnswer{Noul: 0.5}},
			"best": {
				Choice: &ChoiceAnswer{
					Choice:        "take_0",
					Probabilities: map[string]float64{"take_0": 0.60, "take_1": 0.50},
				},
			},
		},
	}
	mClamp, err := ParseHedgeRoundResponse(respResidualClamp, 2)
	if err != nil || mClamp.NoneProb != 0 {
		t.Fatalf("clamped residual = (%+v, %v), want NoneProb=0", mClamp, err)
	}

	// 3) Fail-closed checks: blocked, missing answers, NaN/Inf, out-of-range.
	failCases := []struct {
		name      string
		takeCount int
		resp      CreateDecisionResponse
	}{
		{
			name:      "blocked",
			takeCount: 1,
			resp: CreateDecisionResponse{
				PromptFeedback: &PromptFeedback{BlockReason: "SAFETY"},
				Answers:        resp1.Answers,
			},
		},
		{
			name:      "missing_answers",
			takeCount: 1,
			resp:      CreateDecisionResponse{},
		},
		{
			name:      "missing_sound",
			takeCount: 1,
			resp: CreateDecisionResponse{
				Answers: map[string]Answer{
					"done_0":  {Noul: &NoulAnswer{Noul: 0.5}},
					"any_fit": {Noul: &NoulAnswer{Noul: 0.5}},
				},
			},
		},
		{
			name:      "missing_done",
			takeCount: 1,
			resp: CreateDecisionResponse{
				Answers: map[string]Answer{
					"sound_0": {Noul: &NoulAnswer{Noul: 0.5}},
					"any_fit": {Noul: &NoulAnswer{Noul: 0.5}},
				},
			},
		},
		{
			name:      "missing_any_fit",
			takeCount: 1,
			resp: CreateDecisionResponse{
				Answers: map[string]Answer{
					"sound_0": {Noul: &NoulAnswer{Noul: 0.5}},
					"done_0":  {Noul: &NoulAnswer{Noul: 0.5}},
				},
			},
		},
		{
			name:      "missing_best",
			takeCount: 2,
			resp: CreateDecisionResponse{
				Answers: map[string]Answer{
					"sound_0": {Noul: &NoulAnswer{Noul: 0.5}},
					"done_0":  {Noul: &NoulAnswer{Noul: 0.5}},
					"sound_1": {Noul: &NoulAnswer{Noul: 0.5}},
					"done_1":  {Noul: &NoulAnswer{Noul: 0.5}},
				},
			},
		},
		{
			name:      "nan_sound",
			takeCount: 1,
			resp: CreateDecisionResponse{
				Answers: map[string]Answer{
					"sound_0": {Noul: &NoulAnswer{Noul: math.NaN()}},
					"done_0":  {Noul: &NoulAnswer{Noul: 0.5}},
					"any_fit": {Noul: &NoulAnswer{Noul: 0.5}},
				},
			},
		},
		{
			name:      "inf_best_prob",
			takeCount: 2,
			resp: CreateDecisionResponse{
				Answers: map[string]Answer{
					"sound_0": {Noul: &NoulAnswer{Noul: 0.5}},
					"done_0":  {Noul: &NoulAnswer{Noul: 0.5}},
					"sound_1": {Noul: &NoulAnswer{Noul: 0.5}},
					"done_1":  {Noul: &NoulAnswer{Noul: 0.5}},
					"best": {Choice: &ChoiceAnswer{
						Choice:        "take_0",
						Probabilities: map[string]float64{"take_0": math.Inf(1), "take_1": 0.2},
					}},
				},
			},
		},
		{
			name:      "negative_noul",
			takeCount: 1,
			resp: CreateDecisionResponse{
				Answers: map[string]Answer{
					"sound_0": {Noul: &NoulAnswer{Noul: -0.01}},
					"done_0":  {Noul: &NoulAnswer{Noul: 0.5}},
					"any_fit": {Noul: &NoulAnswer{Noul: 0.5}},
				},
			},
		},
		{
			name:      "above_one_choice_prob",
			takeCount: 2,
			resp: CreateDecisionResponse{
				Answers: map[string]Answer{
					"sound_0": {Noul: &NoulAnswer{Noul: 0.5}},
					"done_0":  {Noul: &NoulAnswer{Noul: 0.5}},
					"sound_1": {Noul: &NoulAnswer{Noul: 0.5}},
					"done_1":  {Noul: &NoulAnswer{Noul: 0.5}},
					"best": {Choice: &ChoiceAnswer{
						Choice:        "take_0",
						Probabilities: map[string]float64{"take_0": 1.05, "take_1": 0.0},
					}},
				},
			},
		},
		{
			name:      "empty_best_probabilities",
			takeCount: 2,
			resp: CreateDecisionResponse{
				Answers: map[string]Answer{
					"sound_0": {Noul: &NoulAnswer{Noul: 0.5}},
					"done_0":  {Noul: &NoulAnswer{Noul: 0.5}},
					"sound_1": {Noul: &NoulAnswer{Noul: 0.5}},
					"done_1":  {Noul: &NoulAnswer{Noul: 0.5}},
					"best":    {Choice: &ChoiceAnswer{Choice: "take_0"}},
				},
			},
		},
		{
			name:      "invalid_take_count",
			takeCount: 0,
			resp:      resp1,
		},
	}

	for _, tc := range failCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseHedgeRoundResponse(tc.resp, tc.takeCount); err == nil {
				t.Fatalf("case %s: expected error, got nil", tc.name)
			}
		})
	}
}
