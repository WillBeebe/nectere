package decisions

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

const (
	cogitamusModel = "cogitamus-listener-109-v1"
)

var (
	cogitamusStartModel = cogitamus.StartV2ModelID()
	cogitamusTaperModel = cogitamus.TaperV2ModelID()
)

func noulAnswer(val bool, trueProb float64) *NoulAnswer {
	if trueProb < 0 {
		trueProb = 0
	}
	if trueProb > 1 {
		trueProb = 1
	}
	return &NoulAnswer{
		Value:            val,
		Noul:             2*trueProb - 1,
		TrueProbability:  trueProb,
		FalseProbability: 1 - trueProb,
	}
}

// CogitamusEnabled reports explicit opt-in for legacy Cogitamus experiment ramp advice.
//
// Deprecated: Ada Tatrix (managed_by=tatrix) is the sole autonomous controller for
// experiment promotion and ramp progression; NECTERE_COGITAMUS_CONTROLLER and
// cogitamusHoldPromotion are bypassed for tatrix-managed experiments.
// NECTERE_COGITAMUS_MEMORIA, StartV2, TaperV2, and the planner .f32 model remain active.
func CogitamusEnabled() bool {
	mode := os.Getenv("NECTERE_COGITAMUS_CONTROLLER")
	return mode == "1" || mode == "shadow"
}

func CogitamusShadowOnly() bool {
	return os.Getenv("NECTERE_COGITAMUS_CONTROLLER") == "shadow"
}

func normalizeFariModelMode(m modeltaper.ModelMode) string {
	switch m {
	case modeltaper.ModelModeActive:
		return "1"
	case modeltaper.ModelModeShadow:
		return "shadow"
	case modeltaper.ModelModeOff:
		return ""
	default:
		return "1"
	}
}

func explicitTaperEnv() (val string, ok bool) {
	for _, key := range []string{"NECTERE_COGITAMUS_TAPER", "NECTERE_COGITAMUS_CONTROLLER"} {
		switch v := os.Getenv(key); v {
		case "1", "shadow", "0", "off", "false":
			return v, true
		}
	}
	return "", false
}

// CogitamusTaperShadowOnly applies to start and mid-task decisions. Selecting
// a backend must never lift the controller's observation-only restriction.
// When no explicit env override is set, the hot-reloadable Fari taper_model_mode
// flag controls whether in-process tapering runs active or shadow.
func CogitamusTaperShadowOnly() bool {
	if CogitamusShadowOnly() || os.Getenv("NECTERE_COGITAMUS_TAPER") == "shadow" {
		return true
	}
	if _, set := explicitTaperEnv(); set {
		return false
	}
	return modeltaper.ParamsFor("default").TaperModelMode == modeltaper.ModelModeShadow
}

// CogitamusArbiterMode resolves the top-level Cost & Taper Arbiter mode from
// explicit env override (NECTERE_COGITAMUS_ARBITER) or the hot-reloadable Fari
// 2 `arbiter_mode` parameter (default ON = "1").
func CogitamusArbiterMode(modelNames ...string) string {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("NECTERE_COGITAMUS_ARBITER"))) {
	case "1", "active", "true", "on":
		return "1"
	case "shadow":
		return "shadow"
	case "0", "off", "false":
		return ""
	}
	if len(modelNames) == 0 {
		modelNames = []string{"default"}
	}
	return normalizeFariModelMode(modeltaper.ParamsFor(modelNames...).ArbiterMode)
}

// TaperBackend is selected once under the swarm lock. For resident inference
// Runner is only an optional observation sink. A failed local prediction must
// never send the task to an external service.
type TaperBackend struct {
	Runner   *ShadowRunner
	Resident bool
}

func (b TaperBackend) Available() bool { return b.Resident || b.Runner != nil }

// UseResidentTaper selects both start routing and mid-task inference without
// changing the planner, cost router, or experiment ramp advice. Explicit env
// overrides win; otherwise the hot-reloadable Fari 2 `taper_model_mode` flag
// (default "active") decides whether resident inference is enabled.
func UseResidentTaper(residentDefault bool) bool {
	for _, key := range []string{"NECTERE_COGITAMUS_TAPER", "NECTERE_COGITAMUS_CONTROLLER"} {
		switch os.Getenv(key) {
		case "1", "shadow":
			return true
		case "0", "off", "false":
			return false
		}
	}
	if modeltaper.ParamsFor("default").TaperModelMode == modeltaper.ModelModeOff {
		return false
	}
	return residentDefault
}

func costRankFromTier(tier string) int {
	return map[string]int{
		"trivial":  1,
		"standard": 2,
		"complex":  3,
		"critical": 4,
	}[strings.ToLower(strings.TrimSpace(tier))]
}

func binDAGDepth(depth, swarmDepth int) int {
	if depth <= 0 {
		return 0
	}
	if swarmDepth <= 1 {
		return min(3, depth)
	}
	frac := float64(depth) / float64(swarmDepth)
	switch {
	case frac < 0.34:
		return 1
	case frac < 0.70:
		return 2
	default:
		return 3
	}
}

func binContextTokens(ctx int64) int {
	switch taperpolicy.BinContext(ctx) {
	case "small":
		return 0
	case "medium":
		return 1
	case "large":
		return 2
	default:
		return 3
	}
}

func binRemainingCalls(calls int) int {
	if calls <= 0 {
		return 1 // medium default when remaining calls are unknown
	}
	switch taperpolicy.BinRemaining(calls) {
	case "short":
		return 0
	case "medium":
		return 1
	default:
		return 2
	}
}

func binThinkBurn(thinking, total int64) int {
	if thinking <= 0 || total <= 0 {
		return 0
	}
	frac := float64(thinking) / float64(total)
	switch {
	case frac < 0.08:
		return 0
	case frac < 0.22:
		return 1
	case frac < 0.40:
		return 2
	default:
		return 3
	}
}

func binMidTaskProgress(in ModelTaperInput) int {
	score := min(2, in.EditCount) + min(2, in.TestRunCount)
	if in.ModelCalls >= 4 || in.StepCount >= 14 {
		score++
	}
	if in.ModelCalls >= 8 || in.StepCount >= 24 {
		score++
	}
	switch {
	case score <= 0:
		return 0
	case score == 1:
		return 1
	case score <= 3:
		return 2
	case score <= 4:
		return 3
	default:
		return 4
	}
}

func fariHintForTaper(modelName, category string, ctxTokens int64, cacheCold bool, remCalls int, proposedAction int) int {
	dir := "down"
	if proposedAction == cogitamus.TaperActionEscalate {
		dir = "up"
	}
	cat := strings.TrimSpace(category)
	if cat != "thinking_effort" && cat != "model_tier" {
		return cogitamus.FariHintNeutral
	}
	effRem := remCalls
	if effRem <= 0 {
		effRem = 4 // medium default
	}
	adv := modeltaper.Evaluate(modelName, modeltaper.State{
		Direction:    dir,
		Category:     cat,
		ContextBin:   taperpolicy.BinContext(ctxTokens),
		CacheState:   taperpolicy.BinCacheState(cacheCold),
		RemainingBin: taperpolicy.BinRemaining(effRem),
	})
	if !adv.Allowed {
		return cogitamus.FariHintKeep
	}
	switch adv.Action {
	case taperpolicy.ActionEscalate:
		return cogitamus.FariHintEscalate
	case taperpolicy.ActionKeep:
		return cogitamus.FariHintKeep
	case taperpolicy.ActionStep, taperpolicy.ActionSingleJump, taperpolicy.ActionPreserveKV:
		return cogitamus.FariHintStep
	default:
		return cogitamus.FariHintNeutral
	}
}

func (b TaperBackend) EvaluateStart(ctx context.Context, in TaskStartRouterInput, rework bool, meta ShadowMeta) (SyncDecisionResult, error) {
	if !b.Resident {
		return b.Runner.EvaluateSync(ctx, BuildTaskStartRouterPrompt(in), meta)
	}
	fariParams := modeltaper.ParamsFor(in.DefaultModel)
	if fariParams.StartModelMode == modeltaper.ModelModeOff && b.Runner != nil {
		return b.Runner.EvaluateSync(ctx, BuildTaskStartRouterPrompt(in), meta)
	}
	rank := costRankFromTier(in.CostTier)
	budgetBin := cogitamus.BinBudgetRemaining(in.BudgetConfigured, in.BudgetRemainingPct, fariParams.BudgetTightPct, fariParams.BudgetCriticalPct)
	quotaBin := cogitamus.BinQuotaPressure(in.QuotaConfigured, in.QuotaRemainingPct, in.QuotaRecent429s, in.QuotaCongested, fariParams.QuotaTightPct, fariParams.QuotaCriticalPct)
	depthBin := binDAGDepth(in.DAGDepth, in.SwarmDepth)
	features := cogitamus.StartV2Input{
		CostRank:       rank,
		Prior:          min(2, max(-2, in.GraphDifficultyPrior)),
		Owned:          min(4, len(in.OwnedPaths)),
		Upstream:       min(4, len(in.DependsOn)),
		Downstream:     min(4, max(0, in.DownstreamCount)),
		DAGDepthBin:    depthBin,
		BudgetBin:      budgetBin,
		QuotaBin:       quotaBin,
		ReadOnly:       in.ReadOnly,
		Rework:         rework,
		OnCriticalPath: in.OnCriticalPath,
	}
	modelID := cogitamus.StartV2ModelID()
	spec := PromptSpec{
		Hook:              HookTaskStartRouter,
		PrimaryQuestionID: "start_profile",
		InputDigest:       digestText(modelID, fmt.Sprint(features)),
	}
	return b.predict(ctx, spec, meta, modelID, func() (CreateDecisionResponse, string, error) {
		res, err := cogitamus.StartV2(features)
		if err != nil {
			return CreateDecisionResponse{}, "", err
		}
		profile := res.Profile
		conf := res.Confidence

		// Top-level Cost & Taper Arbiter mediates budget/quota conservation vs rework safety.
		if arbMode := CogitamusArbiterMode(in.DefaultModel); arbMode != "" {
			distress := 0
			if rework {
				distress = 2
			}
			stakes := 1
			switch {
			case rank == 4 || in.GraphDifficultyPrior >= 2:
				stakes = 3
			case rank == 3 || in.OnCriticalPath || len(in.OwnedPaths) >= 3:
				stakes = 2
			case rank == 1 || in.ReadOnly:
				stakes = 0
			}
			arb, arbErr := cogitamus.Arbitrate(cogitamus.ArbiterInput{
				Stage:          cogitamus.ArbiterStageStart,
				Proposal:       profile,
				ConfidenceBin:  cogitamus.BinConfidence(conf),
				BudgetBin:      budgetBin,
				QuotaBin:       quotaBin,
				KVEconBin:      cogitamus.KVEconUnknown,
				DistressBin:    distress,
				StakesBin:      stakes,
				FariPolicyHint: cogitamus.FariHintNeutral,
			})
			if arbErr == nil && arbMode == "1" {
				switch arb.Directive {
				case cogitamus.ArbiterConserve:
					capProf := max(1, arb.TierCap-1)
					if in.ReadOnly && arb.TierCap == 1 {
						capProf = 0
					}
					if !rework && profile > capProf {
						profile = capProf
					}
				case cogitamus.ArbiterRescueEscalate:
					if profile < 2 {
						profile = 2
					}
				}
			}
		}

		profiles := [...]string{"lite_mechanical", "fast_standard", "reasoning_high", "frontier_heavy"}
		return CreateDecisionResponse{Answers: map[string]Answer{
			"start_profile":         {Choice: &ChoiceAnswer{Choice: profiles[profile]}, Confidence: conf, Applicability: 1},
			"expect_mid_task_taper": {Noul: noulAnswer(res.ExpectMidTaskTaper, res.ExpectTaperProb), Confidence: conf, Applicability: 1},
			"initial_difficulty":    {Score: &ScoreAnswer{Score: float64(res.InitialDifficulty), MostLikelyLevel: res.InitialDifficulty}, Confidence: conf, Applicability: 1},
		}}, res.Receipt, nil
	})
}

func (b TaperBackend) EvaluateTaper(ctx context.Context, in ModelTaperInput, meta ShadowMeta) (SyncDecisionResult, error) {
	if !b.Resident {
		return b.Runner.EvaluateSync(ctx, BuildModelTaperPrompt(in), meta)
	}
	fariParams := modeltaper.ParamsFor(in.CurrentModelLabel, in.CurrentModel)
	features, err := buildTaperV2Input(in, fariParams)
	if err != nil {
		return SyncDecisionResult{}, err
	}
	modelID := cogitamus.TaperV2ModelID()
	spec := PromptSpec{
		Hook:              HookModelTaper,
		PrimaryQuestionID: "taper_action",
		InputDigest:       digestText(modelID, fmt.Sprint(features)),
	}
	return b.predict(ctx, spec, meta, modelID, func() (CreateDecisionResponse, string, error) {
		return evaluateTaperV2AndArbitrate(in, features, fariParams)
	})
}

func buildTaperV2Input(in ModelTaperInput, fariParams modeltaper.Params) (cogitamus.TaperV2Input, error) {
	if in.EditCount < 0 || in.TestRunCount < 0 || in.RecentErrorCount < 0 || in.ContextTokens < 0 || in.ModelCalls < 0 {
		return cogitamus.TaperV2Input{}, errors.New("cogitamus: negative taper counts")
	}
	cat := 0
	if in.ExperimentCategory == "model_tier" || (in.ExperimentCategory == "" && in.CanTaperModel && !in.CanTaperThinking) {
		cat = 1
	}
	cacheState := 0
	switch {
	case in.CachePreserved:
		cacheState = 2
	case in.CacheCold:
		cacheState = 1
	default:
		cacheState = 0
	}
	hasDown := in.CanTaperThinking || in.CanTaperModel
	margin := float64(fariParams.CacheMarginPct) / 100.0
	kvEcon := cogitamus.BinKVEconomics(hasDown, in.CacheCold, in.CachePreserved, in.CacheBustUSD, in.ExpectedSavingsUSD, margin)
	budgetBin := cogitamus.BinBudgetRemaining(in.BudgetConfigured, in.BudgetRemainingPct, fariParams.BudgetTightPct, fariParams.BudgetCriticalPct)
	quotaBin := cogitamus.BinQuotaPressure(in.QuotaConfigured, in.QuotaRemainingPct, in.QuotaRecent429s, in.QuotaCongested, fariParams.QuotaTightPct, fariParams.QuotaCriticalPct)
	costRank := in.FromPricingRank
	if costRank < 1 || costRank > 4 {
		costRank = fariParams.BaseRank
		if costRank < 1 || costRank > 4 {
			costRank = 2
		}
	}
	return cogitamus.TaperV2Input{
		Category:           cat,
		ProgressBin:        binMidTaskProgress(in),
		ErrorBin:           min(3, in.RecentErrorCount),
		GenRework:          in.Generation > 1,
		GraphRework:        in.GraphReworkObserved,
		ContextBin:         binContextTokens(in.ContextTokens),
		CacheState:         cacheState,
		KVEconBin:          kvEcon,
		RemainingCallsBin:  binRemainingCalls(in.EstimatedRemainingCalls),
		PriorSwitches:      min(3, max(0, in.PriorSwitches)),
		ThinkBurnBin:       binThinkBurn(in.ThinkingTokens, in.TotalTokens),
		BudgetBin:          budgetBin,
		QuotaBin:           quotaBin,
		CostRank:           costRank,
		Prior:              min(2, max(-2, in.GraphDifficultyPrior)),
		CanTaperThinking:   in.CanTaperThinking,
		CanTaperModel:      in.CanTaperModel,
		CanEscalate:        in.CanEscalate,
		ReadOnly:           in.ReadOnly,
		StartExpectedTaper: in.StartExpectedTaper,
	}, nil
}

func cogitamusTaper(in ModelTaperInput) (CreateDecisionResponse, string, error) {
	fariParams := modeltaper.ParamsFor(in.CurrentModelLabel, in.CurrentModel)
	features, err := buildTaperV2Input(in, fariParams)
	if err != nil {
		return CreateDecisionResponse{}, "", err
	}
	return evaluateTaperV2AndArbitrate(in, features, fariParams)
}

func evaluateTaperV2AndArbitrate(in ModelTaperInput, features cogitamus.TaperV2Input, fariParams modeltaper.Params) (CreateDecisionResponse, string, error) {
	res, err := cogitamus.TaperV2(features)
	if err != nil {
		return CreateDecisionResponse{}, "", err
	}
	action := res.Action
	conf := res.Confidence

	// Top-level Cost & Taper Arbiter connects TaperV2 with Fari 2 declarative rules,
	// KV-cache break-even economics, budget/quota pressure, and distress rescue.
	if arbMode := CogitamusArbiterMode(in.CurrentModelLabel, in.CurrentModel); arbMode != "" {
		distress := 0
		switch {
		case features.ErrorBin >= 3 || (features.GenRework && features.ErrorBin >= 2):
			distress = 3
		case features.ErrorBin >= 2 || (features.GenRework && features.ErrorBin >= 1):
			distress = 2
		case features.ErrorBin == 1 || features.GenRework:
			distress = 1
		}
		stakes := 1
		taskRank := costRankFromTier(in.TaskCostTier)
		switch {
		case taskRank == 4 || features.Prior >= 2:
			stakes = 3
		case taskRank == 3 || len(in.OwnedPaths) >= 3:
			stakes = 2
		case taskRank == 1 || features.ReadOnly:
			stakes = 0
		}
		modelKey := in.CurrentModelLabel
		if strings.TrimSpace(modelKey) == "" {
			modelKey = in.CurrentModel
		}
		fariHint := fariHintForTaper(modelKey, in.ExperimentCategory, in.ContextTokens, in.CacheCold, in.EstimatedRemainingCalls, action)
		arb, arbErr := cogitamus.Arbitrate(cogitamus.ArbiterInput{
			Stage:          cogitamus.ArbiterStageTaper,
			Proposal:       action,
			ConfidenceBin:  cogitamus.BinConfidence(conf),
			BudgetBin:      features.BudgetBin,
			QuotaBin:       features.QuotaBin,
			KVEconBin:      features.KVEconBin,
			DistressBin:    distress,
			StakesBin:      stakes,
			FariPolicyHint: fariHint,
		})
		if arbErr == nil && arbMode == "1" {
			switch arb.Directive {
			case cogitamus.ArbiterHoldKV:
				if action == cogitamus.TaperActionThinking || action == cogitamus.TaperActionModel {
					action = cogitamus.TaperActionKeep
				}
			case cogitamus.ArbiterConserve:
				if action == cogitamus.TaperActionKeep && features.ErrorBin == 0 && !features.GenRework {
					if features.CanTaperModel && features.KVEconBin >= cogitamus.KVEconClearWin {
						action = cogitamus.TaperActionModel
						conf = max(conf, arb.Confidence)
					} else if features.CanTaperThinking && features.CacheState != 0 {
						action = cogitamus.TaperActionThinking
						conf = max(conf, arb.Confidence)
					}
				}
			case cogitamus.ArbiterRescueEscalate:
				if features.CanEscalate {
					action = cogitamus.TaperActionEscalate
					conf = max(conf, arb.Confidence)
				}
			}
		}
	}

	actionName := cogitamus.TaperV2Result{Action: action}.ActionName()
	return CreateDecisionResponse{Answers: map[string]Answer{
		"taper_action":         {Choice: &ChoiceAnswer{Choice: actionName}, Confidence: conf, Applicability: 1},
		"still_hard":           {Noul: noulAnswer(res.StillHard, res.StillHardProb), Confidence: conf, Applicability: 1},
		"remaining_difficulty": {Score: &ScoreAnswer{Score: float64(res.RemainingDifficulty), MostLikelyLevel: res.RemainingDifficulty}, Confidence: res.RemainingDiffConf, Applicability: 1},
	}}, res.Receipt, nil
}

func (b TaperBackend) predict(ctx context.Context, spec PromptSpec, meta ShadowMeta, model string, infer func() (CreateDecisionResponse, string, error)) (SyncDecisionResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return SyncDecisionResult{}, err
	}
	start := time.Now()
	resp, receipt, err := infer()
	if err != nil {
		return SyncDecisionResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return SyncDecisionResult{}, err
	}
	meta.DecisionID = receipt
	latency := time.Since(start).Milliseconds()
	obs := buildObservation(ShadowRequest{Spec: spec, Meta: meta}, resp, latency, model, "", false, nil, time.Now().UTC())
	if b.Runner != nil {
		b.Runner.enqueueSyncPersist(obs, meta)
		b.Runner.completed.Add(1)
	}
	return SyncDecisionResult{Observation: obs, DecisionID: receipt, Response: resp, UsedModel: model, LatencyMs: latency}, nil
}

// cogitamusHoldPromotion evaluates legacy Cogitamus soft-guardrail hold advice.
//
// Deprecated: Skipped when ExperimentManagementPolicy.ManagedBy == ExperimentManagedByTatrix,
// where Ada Tatrix is the sole promotion controller.
func cogitamusHoldPromotion(eval ExperimentEvaluation, cfg ExperimentConfig) (bool, string, error) {
	// A bin of four represents half the configured soft guardrail.
	bin := func(delta, limit float64) int {
		return 1 + int(math.Floor(min(6, max(0, 6*delta/limit+1e-9))))
	}
	return cogitamus.HoldPromotion(bin(-eval.Gen1AcceptDeltaPP, cfg.SoftGen1DropPP),
		bin(eval.P95DurationDeltaPct, cfg.SoftP95DurationIncreasePct))
}
