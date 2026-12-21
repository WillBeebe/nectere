package mcp_test

import (
	"fmt"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestComposableMeshMCP_DecisionEval_HedgeRoundHook(t *testing.T) {
	t.Parallel()
	h := newMCPExtHarness(t, true, nil)
	deval := &cmRemoteDecisionMock{
		fn: func(peer string, spec decisions.PromptSpec, _ decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
			if spec.Hook != decisions.HookHedgeRound {
				return decisions.SyncDecisionResult{}, "", fmt.Errorf("unexpected hook %q, want %q", spec.Hook, decisions.HookHedgeRound)
			}
			ans := map[string]decisions.Answer{
				"sound_0": {Confidence: 0.9, Applicability: 1.0, Noul: &decisions.NoulAnswer{Value: true, Noul: 0.9}},
				"done_0":  {Confidence: 0.85, Applicability: 1.0, Noul: &decisions.NoulAnswer{Value: true, Noul: 0.85}},
				"sound_1": {Confidence: 0.7, Applicability: 1.0, Noul: &decisions.NoulAnswer{Value: true, Noul: 0.7}},
				"done_1":  {Confidence: 0.5, Applicability: 1.0, Noul: &decisions.NoulAnswer{Value: false, Noul: 0.5}},
				"best": {
					Confidence:    0.72,
					Applicability: 1.0,
					Choice: &decisions.ChoiceAnswer{
						Choice:        "take_0",
						Probabilities: map[string]float64{"take_0": 0.72, "take_1": 0.18, "none_of_the_above": 0.10},
					},
				},
			}
			if _, ok := spec.Request.Questions["decision"]; ok {
				ans = map[string]decisions.Answer{
					"decision": {Confidence: 0.88, Applicability: 1.0, Noul: &decisions.NoulAnswer{Value: true, Noul: 0.88}},
				}
			}
			return decisions.SyncDecisionResult{
				DecisionID: "dec-hedge-mcp-1",
				UsedModel:  decisions.DefaultModel,
				Response:   decisions.CreateDecisionResponse{Answers: ans},
			}, peer, nil
		},
	}
	h.Mgr.SetRemoteDecisionEvaluator(deval)

	const coordConv = "conv-cm-hedge-eval"
	sid := cmInitLocalSwarm(t, h, coordConv, "Hedge Decision Eval MCP")

	// 1. Explicit typed hedge_round questions pass through nex_decision_eval cleanly.
	spec, err := decisions.BuildHedgeRoundPrompt(decisions.HedgeRoundInput{
		SwarmID:  sid,
		Question: "Pick best patch",
		Takes: []decisions.HedgeTake{
			{Voice: "v0", Text: "Use mutex"},
			{Voice: "v1", Text: "Ignore error"},
		},
	})
	if err != nil {
		t.Fatalf("BuildHedgeRoundPrompt: %v", err)
	}
	res := h.mustCall(t, coordConv, "nex_decision_eval", map[string]any{
		"hook":                decisions.HookHedgeRound,
		"swarm_id":            sid,
		"prompt":              spec.Request.Input[0].Text.Text,
		"primary_question_id": spec.PrimaryQuestionID,
		"questions":           spec.Request.Questions,
		"peer":                "peer-hedge-mcp",
	})
	out := res.StructuredContent.(swarm.DecisionEvalResult)
	if !out.OK || out.Hook != decisions.HookHedgeRound || out.PredictedLabel != "take_0" {
		t.Fatalf("unexpected nex_decision_eval(hedge_round) result: %+v", out)
	}
	marks, err := decisions.ParseHedgeRoundResponse(out.Result.Response, 2)
	if err != nil || marks.BestIndex != 0 {
		t.Fatalf("ParseHedgeRoundResponse failed: marks=%+v err=%v", marks, err)
	}

	// 2. Prompt-only call with hook="hedge_round" also succeeds without rejection.
	promptOnly := h.mustCall(t, coordConv, "nex_decision_eval", map[string]any{
		"hook":     decisions.HookHedgeRound,
		"swarm_id": sid,
		"prompt":   "Evaluate single hedge candidate",
		"peer":     "peer-hedge-mcp",
	})
	pOut := promptOnly.StructuredContent.(swarm.DecisionEvalResult)
	if !pOut.OK || pOut.Hook != decisions.HookHedgeRound {
		t.Fatalf("unexpected prompt-only nex_decision_eval(hedge_round) result: %+v", pOut)
	}
}
