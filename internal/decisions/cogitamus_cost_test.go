package decisions

import (
	"context"
	"errors"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
)

func TestCogitamusCostIndependent(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_CONTROLLER", "1")
	for mode, want := range map[string]string{
		"": "1", "1": "1", "shadow": "shadow", "enabled": "shadow",
		"0": "", "off": "", "false": "",
	} {
		t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", mode)
		if got := CogitamusCostMode(); got != want {
			t.Fatalf("mode %q: got %q, want %q", mode, got, want)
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
