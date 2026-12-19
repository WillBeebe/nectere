package decisions

import (
	"context"
	"fmt"
	"os"

	"github.com/WillBeebe/nectere/internal/cogitamus"
)

// CogitamusCostMode is independent of the planner and taper controller.
// Only an explicit opt-out may route task text through legacy transports.
// Unknown settings keep observations local without changing task tiers.
func CogitamusCostMode() string {
	switch os.Getenv("NECTERE_COGITAMUS_COST_ROUTER") {
	case "", "1":
		return "1"
	case "0", "off", "false":
		return ""
	default:
		return "shadow"
	}
}

// EvaluateCogitamusCost uses the same signed prediction and optional local
// persistence path as the start router. The runner is never a transport here.
// Baseline tiers, agent/model identity and eventual outcomes are not features.
func EvaluateCogitamusCost(ctx context.Context, r *ShadowRunner, in CostRouterInput, meta ShadowMeta) (SyncDecisionResult, error) {
	if ctx != nil && ctx.Err() != nil {
		return SyncDecisionResult{}, ctx.Err()
	}
	text := in.Purpose[:min(len(in.Purpose), 1200)] + " " + in.AcceptanceCriteria[:min(len(in.AcceptanceCriteria), 900)] + " " + in.TaskName[:min(len(in.TaskName), 120)]
	if in.MaxInputBytes > 0 {
		text = text[:min(len(text), in.MaxInputBytes)]
	}
	ids, err := cogitamus.CostFeatures(text)
	if err != nil {
		return SyncDecisionResult{}, err
	}
	model := cogitamus.CostModelID()
	spec := PromptSpec{Hook: HookCostRouter, PrimaryQuestionID: "cost_tier", InputDigest: digestText(model, fmt.Sprint(ids))}
	b := TaperBackend{Resident: true, Runner: r}
	return b.predict(ctx, spec, meta, model, func() (CreateDecisionResponse, string, error) {
		label, confidence, receipt, err := cogitamus.Cost(ids)
		if err != nil {
			return CreateDecisionResponse{}, "", err
		}
		tier := [4]string{"trivial", "standard", "complex", "critical"}[label]
		return CreateDecisionResponse{Answers: map[string]Answer{
			"cost_tier": {Choice: &ChoiceAnswer{Choice: tier}, Confidence: confidence, Applicability: 1},
		}}, receipt, nil
	})
}
