package decisions

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
)

// CogitamusCostMode is independent of the planner and taper controller.
// Explicit env overrides win; otherwise the hot-reloadable Fari 2
// `cost_model_mode` parameter (default "active" -> "1") controls operation.
// Unknown env settings keep observations local in shadow mode.
func CogitamusCostMode() string {
	switch os.Getenv("NECTERE_COGITAMUS_COST_ROUTER") {
	case "":
		return normalizeFariModelMode(modeltaper.ParamsFor("default").CostModelMode)
	case "1":
		return "1"
	case "0", "off", "false":
		return ""
	default:
		return "shadow"
	}
}

func hasTagSignal(tags []string, keywords ...string) bool {
	for _, t := range tags {
		low := strings.ToLower(strings.TrimSpace(t))
		for _, kw := range keywords {
			if strings.Contains(low, kw) {
				return true
			}
		}
	}
	return false
}

// EvaluateCogitamusCost uses the specialized lexical+structural CostV2 model
// over signed Fari v1 tokens, optionally mediated by the top-level Arbiter when
// swarm budget or quota pressure is active. Baseline tiers, agent/model
// identity, and ContextSummary are never features.
func EvaluateCogitamusCost(ctx context.Context, r *ShadowRunner, in CostRouterInput, meta ShadowMeta) (SyncDecisionResult, error) {
	if ctx != nil && ctx.Err() != nil {
		return SyncDecisionResult{}, ctx.Err()
	}
	text := in.Purpose[:min(len(in.Purpose), 1200)] + " " + in.AcceptanceCriteria[:min(len(in.AcceptanceCriteria), 900)] + " " + in.TaskName[:min(len(in.TaskName), 120)]
	if in.MaxInputBytes > 0 {
		text = text[:min(len(text), in.MaxInputBytes)]
	}
	costIn := cogitamus.CostV2Input{
		Text:           text,
		OwnedPathCount: len(in.OwnedPaths),
		DependsOnCount: in.DependsOnCount,
		ReadOnly:       in.ReadOnly,
		HasDirGlob:     in.HasDirGlob,
		HasConcurrency: hasTagSignal(in.CapabilityTags, "concur", "race", "lock", "ha", "consensus", "comlink", "federat"),
		HasSecurity:    hasTagSignal(in.CapabilityTags, "sec", "auth", "crypto", "rbac", "sandbox", "isolation"),
	}
	tokens, err := cogitamus.CostV2Features(costIn)
	if err != nil {
		return SyncDecisionResult{}, err
	}
	fariParams := modeltaper.ParamsFor("default")
	budgetBin := cogitamus.BinBudgetRemaining(in.BudgetConfigured, in.BudgetRemainingPct, fariParams.BudgetTightPct, fariParams.BudgetCriticalPct)
	quotaBin := cogitamus.BinQuotaPressure(in.QuotaConfigured, in.QuotaRemainingPct, in.QuotaRecent429s, in.QuotaCongested, fariParams.QuotaTightPct, fariParams.QuotaCriticalPct)
	model := cogitamus.CostV2ModelID()
	digestInput := fmt.Sprint(tokens)
	if budgetBin > 0 || quotaBin > 0 {
		digestInput = fmt.Sprintf("%s/b%d/q%d", digestInput, budgetBin, quotaBin)
	}
	spec := PromptSpec{Hook: HookCostRouter, PrimaryQuestionID: "cost_tier", InputDigest: digestText(model, digestInput)}
	b := TaperBackend{Resident: true, Runner: r}
	return b.predict(ctx, spec, meta, model, func() (CreateDecisionResponse, string, error) {
		res, err := cogitamus.CostV2FromTokens(tokens)
		if err != nil {
			return CreateDecisionResponse{}, "", err
		}
		tier := res.Tier
		conf := res.Confidence

		// Top-level Cost & Taper Arbiter applies swarm budget/quota cost control
		// without ever capping critical/security stakes.
		if arbMode := CogitamusArbiterMode("default"); arbMode != "" && (budgetBin > 0 || quotaBin > 0) {
			stakes := tier
			if costIn.HasSecurity {
				stakes = 3
			}
			arb, arbErr := cogitamus.Arbitrate(cogitamus.ArbiterInput{
				Stage:          cogitamus.ArbiterStageCost,
				Proposal:       tier,
				ConfidenceBin:  cogitamus.BinConfidence(conf),
				BudgetBin:      budgetBin,
				QuotaBin:       quotaBin,
				KVEconBin:      cogitamus.KVEconUnknown,
				DistressBin:    0,
				StakesBin:      stakes,
				FariPolicyHint: cogitamus.FariHintNeutral,
			})
			if arbErr == nil && arbMode == "1" {
				switch arb.Directive {
				case cogitamus.ArbiterConserve:
					capTier := max(0, arb.TierCap-1)
					if tier > capTier {
						tier = capTier
					}
				case cogitamus.ArbiterRescueEscalate:
					if tier < 2 {
						tier = 2
					}
				}
			}
		}

		tiers := [4]string{"trivial", "standard", "complex", "critical"}
		return CreateDecisionResponse{Answers: map[string]Answer{
			"cost_tier":        {Choice: &ChoiceAnswer{Choice: tiers[tier]}, Confidence: conf, Applicability: 1},
			"needs_escalation": {Noul: noulAnswer(res.NeedsEscalation, res.NeedsEscalationProb), Confidence: conf, Applicability: 1},
			"complexity":       {Score: &ScoreAnswer{Score: float64(res.Complexity), MostLikelyLevel: res.Complexity}, Confidence: conf, Applicability: 1},
		}}, res.Receipt, nil
	})
}
