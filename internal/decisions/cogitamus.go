package decisions

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/cogitamus"
)

const cogitamusModel = "cogitamus-listener-109-v1"
const cogitamusStartModel = "cogitamus-start-v1"

// CogitamusEnabled reports explicit opt-in for experiment ramp advice.
func CogitamusEnabled() bool {
	mode := os.Getenv("NECTERE_COGITAMUS_CONTROLLER")
	return mode == "1" || mode == "shadow"
}

func CogitamusShadowOnly() bool {
	return os.Getenv("NECTERE_COGITAMUS_CONTROLLER") == "shadow"
}

// CogitamusTaperShadowOnly applies to start and mid-task decisions. Selecting
// a backend must never lift the controller's observation-only restriction.
func CogitamusTaperShadowOnly() bool {
	return CogitamusShadowOnly() || os.Getenv("NECTERE_COGITAMUS_TAPER") == "shadow"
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
// changing the planner, cost router, or experiment ramp advice. Unrecognized
// settings inherit the next default. Only an explicit opt-out can send an
// otherwise resident decision to the legacy transport.
func UseResidentTaper(residentDefault bool) bool {
	for _, key := range []string{"NECTERE_COGITAMUS_TAPER", "NECTERE_COGITAMUS_CONTROLLER"} {
		switch os.Getenv(key) {
		case "1", "shadow":
			return true
		case "0", "off", "false":
			return false
		}
	}
	return residentDefault
}

func (b TaperBackend) EvaluateStart(ctx context.Context, in TaskStartRouterInput, rework bool, meta ShadowMeta) (SyncDecisionResult, error) {
	if !b.Resident {
		return b.Runner.EvaluateSync(ctx, BuildTaskStartRouterPrompt(in), meta)
	}
	rank := map[string]int{"trivial": 1, "standard": 2, "complex": 3, "critical": 4}[strings.ToLower(strings.TrimSpace(in.CostTier))]
	features := cogitamus.StartInput{
		CostRank: rank, Prior: min(2, max(-2, in.GraphDifficultyPrior)), ReadOnly: in.ReadOnly, Rework: rework,
		Owned: min(4, len(in.OwnedPaths)), Upstream: min(4, len(in.DependsOn)), Downstream: min(4, max(0, in.DownstreamCount)),
	}
	spec := PromptSpec{Hook: HookTaskStartRouter, PrimaryQuestionID: "start_profile", InputDigest: digestText(cogitamusStartModel, fmt.Sprint(features))}
	return b.predict(ctx, spec, meta, cogitamusStartModel, func() (CreateDecisionResponse, string, error) {
		label, confidence, receipt, err := cogitamus.Start(features)
		if err != nil {
			return CreateDecisionResponse{}, "", err
		}
		profiles := [...]string{"lite_mechanical", "fast_standard", "reasoning_high", "frontier_heavy"}
		level := [...]int{0, 1, 3, 4}[label]
		return CreateDecisionResponse{Answers: map[string]Answer{
			"start_profile":      {Choice: &ChoiceAnswer{Choice: profiles[label]}, Confidence: confidence, Applicability: 1},
			"initial_difficulty": {Score: &ScoreAnswer{Score: float64(level), MostLikelyLevel: level}, Confidence: confidence, Applicability: 1},
		}}, receipt, nil
	})
}

func (b TaperBackend) EvaluateTaper(ctx context.Context, in ModelTaperInput, meta ShadowMeta) (SyncDecisionResult, error) {
	if !b.Resident {
		return b.Runner.EvaluateSync(ctx, BuildModelTaperPrompt(in), meta)
	}
	// Digest precisely the telemetry and allowed actions seen by this model.
	input := fmt.Sprintf("%d/%d/%d/%d/%t/%t/%t/%t", in.EditCount, in.TestRunCount, in.RecentErrorCount,
		in.Generation, in.CanTaperThinking, in.CanTaperModel, in.CanEscalate, in.GraphReworkObserved)
	spec := PromptSpec{Hook: HookModelTaper, PrimaryQuestionID: "taper_action", InputDigest: digestText(cogitamusModel, input)}
	return b.predict(ctx, spec, meta, cogitamusModel, func() (CreateDecisionResponse, string, error) { return cogitamusTaper(in) })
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

func cogitamusTaper(in ModelTaperInput) (CreateDecisionResponse, string, error) {
	if in.EditCount < 0 || in.TestRunCount < 0 || in.RecentErrorCount < 0 {
		return CreateDecisionResponse{}, "", errors.New("cogitamus: negative taper counts")
	}
	// Edits accompanied by commands indicate execution progress. Recent
	// errors or a rework generation supply the countervailing pressure.
	progress := 1 + min(2, in.EditCount) + min(2, in.TestRunCount)
	pressure := 1 + 3*min(2, in.RecentErrorCount)
	if in.Generation > 1 || (progress >= 4 && in.GraphReworkObserved) {
		pressure = max(4, pressure)
	}
	label, confidence, receipt, err := cogitamus.Taper(progress, pressure)
	if err != nil {
		return CreateDecisionResponse{}, "", err
	}
	action := "keep"
	switch label {
	case 1:
		if in.CanTaperThinking {
			action = "taper_thinking"
		} else if in.CanTaperModel {
			action = "taper_model"
		}
	case 2:
		if in.CanEscalate {
			action = "escalate"
		}
	}
	return CreateDecisionResponse{Answers: map[string]Answer{
		"taper_action": {Choice: &ChoiceAnswer{Choice: action}, Confidence: confidence, Applicability: 1},
	}}, receipt, nil
}

func cogitamusHoldPromotion(eval ExperimentEvaluation, cfg ExperimentConfig) (bool, string, error) {
	// A bin of four represents half the configured soft guardrail.
	bin := func(delta, limit float64) int {
		return 1 + int(math.Floor(min(6, max(0, 6*delta/limit+1e-9))))
	}
	return cogitamus.HoldPromotion(bin(-eval.Gen1AcceptDeltaPP, cfg.SoftGen1DropPP),
		bin(eval.P95DurationDeltaPct, cfg.SoftP95DurationIncreasePct))
}
