package decisions

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"strings"
)

const (
	// HookHedgeRound identifies the hedge round judge decision hook.
	// It is intentionally kept out of AllHooks so existing 8-hook shadow
	// telemetry and scorecard ordering stay unchanged.
	HookHedgeRound = "hedge_round"

	// DefaultHedgeMaxInputBytes bounds compacted/redacted hedge_round prompt input.
	DefaultHedgeMaxInputBytes = 16384
)

// HedgeTake represents one candidate answer produced by a voice in a hedge round.
type HedgeTake struct {
	Voice      string  `json:"voice,omitempty"`
	Text       string  `json:"text"`
	Base       string  `json:"base,omitempty"`
	PriorSound float64 `json:"prior_sound,omitempty"`
}

// HedgeRoundInput summarizes a hedge round's question and candidate takes for
// calibrated judge scoring via BuildHedgeRoundPrompt.
type HedgeRoundInput struct {
	SwarmID       string      `json:"swarm_id,omitempty"`
	TaskName      string      `json:"task_name,omitempty"`
	Question      string      `json:"question"`
	Context       string      `json:"context,omitempty"`
	Takes         []HedgeTake `json:"takes"`
	Depth         int         `json:"depth,omitempty"`
	Tier          int         `json:"tier,omitempty"`
	MaxInputBytes int         `json:"max_input_bytes,omitempty"`
}

// HedgeRoundMarks holds parsed, validated probabilities for one judged round.
type HedgeRoundMarks struct {
	SoundProbs []float64          `json:"sound_probs"`
	DoneProbs  []float64          `json:"done_probs"`
	TakeProbs  []float64          `json:"take_probs"`
	NoneProb   float64            `json:"none_prob"`
	AnyFitProb float64            `json:"any_fit_prob,omitempty"`
	BestIndex  int                `json:"best_index"`
	BestChoice string             `json:"best_choice,omitempty"`
	BestIsNone bool               `json:"best_is_none,omitempty"`
	RawBest    map[string]float64 `json:"raw_best,omitempty"`
}

// TakeOptionID returns the canonical Choice option ID for take index i.
func TakeOptionID(i int) string {
	return fmt.Sprintf("take_%d", i)
}

// BuildHedgeRoundPrompt builds a Beyond Decisions PromptSpec for HookHedgeRound.
// It validates 1..MaxChoiceOptions (63) takes and a non-empty question, compacts
// and redacts input with a default bound of 16384 bytes, and emits sound_<i>
// noul, done_<i> noul, and either best (Choice with IncludeNoneOfAbove=true for
// n>=2) or any_fit (Noul for n==1).
func BuildHedgeRoundPrompt(in HedgeRoundInput) (PromptSpec, error) {
	question := strings.TrimSpace(in.Question)
	if question == "" {
		return PromptSpec{}, errors.New("decisions: hedge_round requires non-empty question")
	}
	n := len(in.Takes)
	if n < 1 || n > MaxChoiceOptions {
		return PromptSpec{}, fmt.Errorf("decisions: hedge_round requires 1..%d takes, got %d", MaxChoiceOptions, n)
	}

	maxBytes := in.MaxInputBytes
	if maxBytes <= 0 {
		maxBytes = DefaultHedgeMaxInputBytes
	}

	// Reserve headroom for header, question, and context while bounding each take.
	perTakeLimit := max(192, (maxBytes-2048)/n)
	questionLimit := min(4096, max(512, maxBytes/4))
	contextLimit := min(4096, max(512, maxBytes/4))

	fields := make([]promptField, 0, 5+n)
	if strings.TrimSpace(in.SwarmID) != "" {
		fields = append(fields, promptField{Key: "swarm_id", Value: in.SwarmID, Limit: 96})
	}
	if strings.TrimSpace(in.TaskName) != "" {
		fields = append(fields, promptField{Key: "task_name", Value: in.TaskName, Limit: 120})
	}
	if in.Depth > 0 || in.Tier > 0 {
		fields = append(fields, promptField{
			Key:   "round",
			Value: fmt.Sprintf("depth=%d tier=%d takes=%d", in.Depth, in.Tier, n),
			Limit: 64,
		})
	}
	fields = append(fields, promptField{Key: "question", Value: question, Limit: questionLimit})
	if strings.TrimSpace(in.Context) != "" {
		fields = append(fields, promptField{Key: "context", Value: in.Context, Limit: contextLimit})
	}

	for i, tk := range in.Takes {
		body := strings.TrimSpace(tk.Text)
		if body == "" {
			body = "(empty)"
		}
		var val string
		voice := strings.TrimSpace(tk.Voice)
		base := strings.TrimSpace(tk.Base)
		switch {
		case voice != "" && base != "":
			val = fmt.Sprintf("[voice=%s base=%s] %s", voice, RedactAndCompact(base, 128), body)
		case voice != "":
			val = fmt.Sprintf("[voice=%s] %s", voice, body)
		case base != "":
			val = fmt.Sprintf("[base=%s] %s", RedactAndCompact(base, 128), body)
		default:
			val = body
		}
		fields = append(fields, promptField{
			Key:   TakeOptionID(i),
			Value: val,
			Limit: perTakeLimit,
		})
	}

	compact, digest := buildCompactInput(HookHedgeRound, maxBytes, fields)

	questions := make(map[string]Question, 2*n+1)
	order := make([]string, 0, 2*n+1)

	for i := range in.Takes {
		optID := TakeOptionID(i)
		soundQID := fmt.Sprintf("sound_%d", i)
		doneQID := fmt.Sprintf("done_%d", i)

		questions[soundQID] = noulQ(
			fmt.Sprintf("Is %s sound, accurate, directly responsive to the question, and worth ranking against other takes?", optID),
			fmt.Sprintf("True if %s directly addresses the question with sound reasoning and no fatal error or fabrication.", optID),
			fmt.Sprintf("False if %s is incorrect, off-topic, empty, contradictory, or too weak to be worth ranking.", optID),
		)
		order = append(order, soundQID)

		questions[doneQID] = noulQ(
			fmt.Sprintf("Is %s complete and strong enough to return as the final answer right now without another round?", optID),
			fmt.Sprintf("True if %s fully resolves the question with high clarity and needs no further refinement or verification.", optID),
			fmt.Sprintf("False if %s has gaps, remaining uncertainty, or could meaningfully improve in another round.", optID),
		)
		order = append(order, doneQID)
	}

	primaryQID := "best"
	if n == 1 {
		primaryQID = "any_fit"
		questions["any_fit"] = noulQ(
			"Does take_0 fit the question well enough that a viable candidate exists in this round rather than none fitting?",
			"True if take_0 is a viable, relevant candidate that fits the question (even if further refinement could help).",
			"False if take_0 does not fit the question or fails so badly that stronger voices are needed.",
		)
		order = append(order, "any_fit")
	} else {
		criteria := make(map[string]string, n)
		choiceOrder := make([]string, 0, n)
		for i, tk := range in.Takes {
			optID := TakeOptionID(i)
			choiceOrder = append(choiceOrder, optID)
			if v := strings.TrimSpace(tk.Voice); v != "" {
				criteria[optID] = fmt.Sprintf("%s (%s) is the strongest, most accurate, and best-supported candidate answer.", optID, RedactAndCompact(v, 64))
			} else {
				criteria[optID] = fmt.Sprintf("%s is the strongest, most accurate, and best-supported candidate answer.", optID)
			}
		}
		questions["best"] = choiceQ(
			"Which candidate take best answers the question, or select none_of_the_above if none of the takes fit?",
			criteria,
			choiceOrder,
			true,
		)
		order = append(order, "best")
	}

	return makePromptSpec(HookHedgeRound, primaryQID, compact, digest, questions, order), nil
}

// ParseHedgeRoundResponse parses and strictly validates a Beyond Decisions
// response for a hedge_round prompt with takeCount takes (1..MaxChoiceOptions).
// It fails closed on safety blocks, missing answers, NaN/Inf, or out-of-range
// probabilities. For n>=2, NoneProb is extracted from explicit
// none_of_the_above/none_of_above/NONE_OF_THE_ABOVE/NONE_OF_ABOVE/none keys or
// falls back to residual max(0, 1-sumKnown).
func ParseHedgeRoundResponse(resp CreateDecisionResponse, takeCount int) (HedgeRoundMarks, error) {
	if takeCount < 1 || takeCount > MaxChoiceOptions {
		return HedgeRoundMarks{}, fmt.Errorf("decisions: hedge_round takeCount %d out of range 1..%d", takeCount, MaxChoiceOptions)
	}
	if resp.PromptFeedback != nil && resp.PromptFeedback.IsBlocked() {
		return HedgeRoundMarks{}, fmt.Errorf("decisions: hedge_round blocked (%s)", strings.TrimSpace(resp.PromptFeedback.BlockReason))
	}
	if len(resp.Answers) == 0 {
		return HedgeRoundMarks{}, errors.New("decisions: hedge_round missing answers")
	}

	soundProbs := make([]float64, takeCount)
	doneProbs := make([]float64, takeCount)
	for i := range takeCount {
		sQID := fmt.Sprintf("sound_%d", i)
		sProb, err := extractValidNoulProb(resp.Answers, sQID)
		if err != nil {
			return HedgeRoundMarks{}, err
		}
		soundProbs[i] = sProb

		dQID := fmt.Sprintf("done_%d", i)
		dProb, err := extractValidNoulProb(resp.Answers, dQID)
		if err != nil {
			return HedgeRoundMarks{}, err
		}
		doneProbs[i] = dProb
	}

	marks := HedgeRoundMarks{
		SoundProbs: soundProbs,
		DoneProbs:  doneProbs,
		TakeProbs:  make([]float64, takeCount),
		BestIndex:  -1,
	}

	if takeCount == 1 {
		fitProb, err := extractValidNoulProb(resp.Answers, "any_fit")
		if err != nil {
			return HedgeRoundMarks{}, err
		}
		marks.TakeProbs[0] = fitProb
		marks.AnyFitProb = fitProb
		marks.NoneProb = math.Max(0, 1.0-fitProb)
		if fitProb >= marks.NoneProb {
			marks.BestIndex = 0
			marks.BestChoice = TakeOptionID(0)
		} else {
			marks.BestIsNone = true
			marks.BestChoice = "none_of_the_above"
		}
		return marks, nil
	}

	ans, ok := resp.Answers["best"]
	if !ok || ans.Choice == nil {
		return HedgeRoundMarks{}, errors.New("decisions: hedge_round missing best choice answer")
	}
	if err := validateUnitOptional("best.confidence", ans.Confidence); err != nil {
		return HedgeRoundMarks{}, err
	}
	if err := validateUnitOptional("best.applicability", ans.Applicability); err != nil {
		return HedgeRoundMarks{}, err
	}
	if len(ans.Choice.Probabilities) == 0 {
		return HedgeRoundMarks{}, errors.New("decisions: hedge_round best choice missing probabilities")
	}

	explicitNone, hasExplicitNone := lookupNoneProbability(ans.Choice.Probabilities)
	var expOpt F5Option[float64]
	if hasExplicitNone {
		expOpt = F5Option[float64]{Some: true, Val: explicitNone}
	}
	if len(ans.Choice.Probabilities) > 128 {
		for k, p := range ans.Choice.Probabilities {
			if err := validateUnitProb("best.probabilities["+k+"]", p); err != nil {
				return HedgeRoundMarks{}, err
			}
		}
	}
	rawChoice := strings.TrimSpace(ans.Choice.Choice)
	capN := min(len(ans.Choice.Probabilities), 128)
	entries := make([]F5HedgeChoiceEntry, 0, capN)
	seen := make(map[string]struct{}, capN)
	addEntry := func(k string, tIdx int64, p float64) {
		if len(entries) >= 128 {
			return
		}
		if _, dup := seen[k]; dup {
			return
		}
		seen[k] = struct{}{}
		entries = append(entries, F5HedgeChoiceEntry{
			KeyRaw: decFariUtf8(k, 128), KeyLower: decFariNorm(k, 128), TakeIdx: tIdx, Prob: p,
		})
	}
	for i := range takeCount {
		k := TakeOptionID(i)
		if p, ok := ans.Choice.Probabilities[k]; ok {
			addEntry(k, int64(i), p)
		}
	}
	for _, k := range explicitNoneOptionKeys {
		if p, ok := ans.Choice.Probabilities[k]; ok {
			addEntry(k, -1, p)
		}
	}
	if rawChoice != "" {
		if p, ok := ans.Choice.Probabilities[rawChoice]; ok {
			addEntry(rawChoice, -1, p)
		}
	}
	for k, p := range ans.Choice.Probabilities {
		if len(entries) >= 128 {
			break
		}
		addEntry(k, -1, p)
	}
	scored, err := TryF5ScoreHedgeRound(int64(takeCount), soundProbs, entries, expOpt, decFariNorm(rawChoice, 128))
	if err != nil {
		return HedgeRoundMarks{}, fmt.Errorf("decisions: hedge_round score error: %w", err)
	}
	if !scored.Ok {
		if scored.ErrCode == "bad_prob" {
			return HedgeRoundMarks{}, fmt.Errorf("decisions: hedge_round best.probabilities[%s] out of range [0,1]: %v", scored.ErrKey, scored.ErrVal)
		}
		return HedgeRoundMarks{}, errors.New("decisions: hedge_round best choice missing take or none probabilities")
	}
	marks.TakeProbs = scored.TakeProbs
	marks.NoneProb = scored.NoneProb
	marks.BestIndex = int(scored.BestIndex)
	marks.BestChoice = rawChoice
	if marks.BestChoice == "" {
		if scored.BestIsNone {
			marks.BestChoice = "none_of_the_above"
		} else {
			marks.BestChoice = TakeOptionID(marks.BestIndex)
		}
	}
	marks.BestIsNone = scored.BestIsNone
	marks.RawBest = maps.Clone(ans.Choice.Probabilities)
	return marks, nil
}

func extractValidNoulProb(answers map[string]Answer, qid string) (float64, error) {
	ans, ok := answers[qid]
	if !ok || ans.Noul == nil {
		return 0, fmt.Errorf("decisions: hedge_round missing noul answer %q", qid)
	}
	if err := validateUnitOptional(qid+".confidence", ans.Confidence); err != nil {
		return 0, err
	}
	if err := validateUnitOptional(qid+".applicability", ans.Applicability); err != nil {
		return 0, err
	}
	if err := validateUnitProb(qid+".noul", ans.Noul.Noul); err != nil {
		return 0, err
	}
	if err := validateUnitProb(qid+".true_probability", ans.Noul.TrueProbability); err != nil {
		return 0, err
	}
	if err := validateUnitProb(qid+".false_probability", ans.Noul.FalseProbability); err != nil {
		return 0, err
	}
	p := ans.Noul.Noul
	if p == 0 && ans.Noul.TrueProbability != 0 {
		p = ans.Noul.TrueProbability
	}
	return p, nil
}

func validateUnitProb(field string, v float64) error {
	if ok, err := TryF5IsValidUnitProb(v); err != nil || !ok {
		return fmt.Errorf("decisions: hedge_round %s out of range [0,1]: %v", field, v)
	}
	return nil
}

func validateUnitOptional(field string, v float64) error {
	return validateUnitProb(field, v)
}

var explicitNoneOptionKeys = []string{
	"none_of_the_above",
	"none_of_above",
	"NONE_OF_THE_ABOVE",
	"NONE_OF_ABOVE",
	"none",
}

func lookupNoneProbability(probs map[string]float64) (float64, bool) {
	for _, key := range explicitNoneOptionKeys {
		if p, ok := probs[key]; ok {
			return p, true
		}
	}
	for k, p := range probs {
		if isNoneOptionKey(k) {
			return p, true
		}
	}
	return 0, false
}

func isNoneOptionKey(raw string) bool {
	ok, err := TryF5IsNoneOptionKey(decFariNorm(raw, 128))
	return err == nil && ok
}
