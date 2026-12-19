package decisions

import (
	"context"
	"errors"
	"testing"

	"github.com/WillBeebe/nectere/internal/cogitamus"
)

func TestCogitamusCostIndependent(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	for _, mode := range []string{"", "0", "enabled", "1", "shadow"} {
		t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", mode)
		if (CogitamusCostMode() != "") != (mode == "1" || mode == "shadow") {
			t.Fatal("mode", mode)
		}
	}
	in := CostRouterInput{Purpose: "Investigate a worker shutdown race"}
	first, err := EvaluateCogitamusCost(t.Context(), nil, in, ShadowMeta{})
	if err != nil || first.Observation.PredictedLabel != "complex" || first.UsedModel != cogitamus.CostModelID() || first.Observation.InputDigest == "" || first.DecisionID == "" {
		t.Fatal(first, err)
	}
	in.CurrentTier = "critical"
	in.Agent = "secret"
	in.ContextSummary = "review cryptographic safety"
	other, err := EvaluateCogitamusCost(t.Context(), nil, in, ShadowMeta{})
	if err != nil || other.Observation.InputDigest != first.Observation.InputDigest || other.DecisionID == first.DecisionID || first.Observation.Confidence != other.Observation.Confidence {
		t.Fatal(other, err)
	}
	in.MaxInputBytes = 3
	if _, err := EvaluateCogitamusCost(t.Context(), nil, in, ShadowMeta{}); err == nil {
		t.Fatal("read beyond input cap")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := EvaluateCogitamusCost(ctx, nil, in, ShadowMeta{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
