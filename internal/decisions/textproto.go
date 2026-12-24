package decisions

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/decisions/internal/textprotof5"
)

// TextprotoMapping preserves round-trip mapping when question or option IDs are sanitized.
type TextprotoMapping struct {
	QuestionKeyToOrig  map[string]string
	ChoiceOptionToOrig map[string]map[string]string
}

// MarshalQuotaBucketExtensionTextproto builds the Stubby request_extensions_file
// payload for Beyond's QuotaBucketExtension (e.g. "my-team/my-quota-bucket").
func MarshalQuotaBucketExtensionTextproto(bucket string) (string, error) {
	res, err := textprotof5.TryMarshalQuotaBucketExtension(bucket)
	if err != nil {
		return "", fmt.Errorf("decisions: invalid quota bucket %q: %w", bucket, err)
	}
	if !res.Ok {
		return "", fmt.Errorf("%s: %q", res.ErrMsg, bucket)
	}
	return res.Value, nil
}

// MarshalCreateDecisionTextproto serializes a CreateDecisionRequest into Beyond
// Decisions protobuf text format, sanitizing question keys and option IDs
// (1..128 ASCII chars, <64 options).
func MarshalCreateDecisionTextproto(req CreateDecisionRequest) (string, error) {
	txt, _, err := MarshalCreateDecisionTextprotoWithMapping(req)
	return txt, err
}

// MarshalCreateDecisionTextprotoWithMapping behaves like MarshalCreateDecisionTextproto
// and returns the reverse sanitization mapping for unmapping response keys/options.
func MarshalCreateDecisionTextprotoWithMapping(req CreateDecisionRequest) (string, TextprotoMapping, error) {
	sanReq, mapping, err := prepareCreateDecisionRequest(req)
	if err != nil {
		return "", TextprotoMapping{}, err
	}
	inTexts := make([][]byte, len(sanReq.Input))
	for i, c := range sanReq.Input {
		inTexts[i] = []byte(c.Text.Text)
	}
	tempStr := ""
	if sanReq.Temperature > 0 {
		tempStr = strconv.FormatFloat(sanReq.Temperature, 'g', -1, 64)
	}
	qs := make([]textprotof5.MarshalQuestionIn, len(sanReq.QuestionOrder))
	for i, sKey := range sanReq.QuestionOrder {
		q := sanReq.Questions[sKey]
		insts := make([][]byte, len(q.Instructions))
		for j, inst := range q.Instructions {
			insts[j] = []byte(inst.Text.Text)
		}
		mq := textprotof5.MarshalQuestionIn{
			Key:          []byte(sKey),
			Instructions: insts,
		}
		switch {
		case q.Noul != nil:
			mq.Kind = 1
			if q.Noul.Criteria != nil {
				mq.NoulHasCriteria = true
				mq.NoulTrueDesc = []byte(q.Noul.Criteria.TrueDescription)
				mq.NoulFalseDesc = []byte(q.Noul.Criteria.FalseDescription)
			}
		case q.Choice != nil:
			mq.Kind = 2
			mq.ChoiceIncludeNone = q.Choice.IncludeNoneOfAbove
			mq.ChoiceOpts = make([]textprotof5.MarshalChoiceOptIn, len(q.Choice.OrderedIDs))
			for j, optID := range q.Choice.OrderedIDs {
				mq.ChoiceOpts[j] = textprotof5.MarshalChoiceOptIn{
					Key: []byte(optID),
					Val: []byte(q.Choice.Criteria[optID]),
				}
			}
		case q.Score != nil:
			mq.Kind = 3
			mq.ScoreLevels = make([][]byte, len(q.Score.Criteria))
			for j, lvl := range q.Score.Criteria {
				mq.ScoreLevels[j] = []byte(lvl)
			}
		}
		qs[i] = mq
	}
	res, err := textprotof5.TryMarshalCreateDecisionTextproto(textprotof5.MarshalReqIn{
		Model:         []byte(sanReq.Model),
		InputTexts:    inTexts,
		TempStr:       tempStr,
		ExecutionMode: sanReq.ExecutionMode,
		Questions:     qs,
	})
	if err != nil {
		return "", TextprotoMapping{}, fmt.Errorf("decisions: marshal textproto: %w", err)
	}
	if !res.Ok {
		return "", TextprotoMapping{}, errors.New(res.ErrMsg)
	}
	return res.Value, mapping, nil
}

func prepareCreateDecisionRequest(req CreateDecisionRequest) (CreateDecisionRequest, TextprotoMapping, error) {
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = DefaultModel
	}
	if len(req.Input) == 0 {
		return CreateDecisionRequest{}, TextprotoMapping{}, errors.New("decisions: CreateDecisionRequest requires non-empty input")
	}
	if len(req.Questions) == 0 {
		return CreateDecisionRequest{}, TextprotoMapping{}, errors.New("decisions: CreateDecisionRequest requires at least one question")
	}
	if len(req.Questions) > MaxQuestions {
		return CreateDecisionRequest{}, TextprotoMapping{}, fmt.Errorf("decisions: too many questions (%d > %d)", len(req.Questions), MaxQuestions)
	}
	if req.Temperature < 0 || math.IsNaN(req.Temperature) || math.IsInf(req.Temperature, 0) {
		return CreateDecisionRequest{}, TextprotoMapping{}, fmt.Errorf("decisions: invalid temperature %v", req.Temperature)
	}
	var cleanInput []Content
	for _, c := range req.Input {
		if c.Text == nil || strings.TrimSpace(c.Text.Text) == "" {
			continue
		}
		cleanInput = append(cleanInput, Content{Text: &TextContent{Text: c.Text.Text}})
	}
	if len(cleanInput) == 0 {
		return CreateDecisionRequest{}, TextprotoMapping{}, errors.New("decisions: CreateDecisionRequest input has no non-empty text content")
	}

	qKeys, err := orderedQuestionKeysE(req)
	if err != nil {
		return CreateDecisionRequest{}, TextprotoMapping{}, err
	}
	baseSan := make([]string, len(qKeys))
	for i, origQKey := range qKeys {
		baseSan[i] = SanitizeQuestionID(origQKey)
	}
	uniqueSan, err := textprotof5.TryUniqueSanitizedQuestionIds(baseSan)
	if err != nil {
		return CreateDecisionRequest{}, TextprotoMapping{}, fmt.Errorf("decisions: sanitize question IDs: %w", err)
	}

	mapping := TextprotoMapping{
		QuestionKeyToOrig:  make(map[string]string, len(qKeys)),
		ChoiceOptionToOrig: make(map[string]map[string]string),
	}
	out := CreateDecisionRequest{
		Model:         model,
		Input:         cleanInput,
		ExecutionMode: strings.TrimSpace(req.ExecutionMode),
		Temperature:   req.Temperature,
		Questions:     make(map[string]Question, len(qKeys)),
		QuestionOrder: make([]string, 0, len(qKeys)),
	}
	for idx, origQKey := range qKeys {
		q := req.Questions[origQKey]
		sKey := uniqueSan[idx]
		mapping.QuestionKeyToOrig[sKey] = origQKey

		var cleanInstr []Content
		for _, inst := range q.Instructions {
			if inst.Text == nil || strings.TrimSpace(inst.Text.Text) == "" {
				continue
			}
			cleanInstr = append(cleanInstr, Content{Text: &TextContent{Text: inst.Text.Text}})
		}
		if len(cleanInstr) == 0 {
			return CreateDecisionRequest{}, TextprotoMapping{}, fmt.Errorf("decisions: question %q has no instructions", origQKey)
		}
		kindCount := 0
		if q.Noul != nil {
			kindCount++
		}
		if q.Choice != nil {
			kindCount++
		}
		if q.Score != nil {
			kindCount++
		}
		if kindCount != 1 {
			return CreateDecisionRequest{}, TextprotoMapping{}, fmt.Errorf("decisions: question %q must set exactly one of noul, choice, or score", origQKey)
		}
		cpQ := Question{Instructions: cleanInstr}
		switch {
		case q.Noul != nil:
			nq := &NoulQuestion{}
			if q.Noul.Criteria != nil {
				td := strings.TrimSpace(q.Noul.Criteria.TrueDescription)
				fd := strings.TrimSpace(q.Noul.Criteria.FalseDescription)
				if td != "" || fd != "" {
					nq.Criteria = &NoulCriteria{TrueDescription: td, FalseDescription: fd}
				}
			}
			cpQ.Noul = nq
		case q.Choice != nil:
			if len(q.Choice.Criteria) < 2 {
				return CreateDecisionRequest{}, TextprotoMapping{}, fmt.Errorf("decisions: choice question %q requires >=2 options, got %d", origQKey, len(q.Choice.Criteria))
			}
			sanCrit, optOrder, revOpts := SanitizeChoiceCriteria(q.Choice.Criteria, q.Choice.OrderedIDs)
			mapping.ChoiceOptionToOrig[sKey] = revOpts
			cpQ.Choice = &ChoiceQuestion{
				Criteria:           sanCrit,
				OrderedIDs:         optOrder,
				IncludeNoneOfAbove: q.Choice.IncludeNoneOfAbove,
			}
		case q.Score != nil:
			if len(q.Score.Criteria) < 2 {
				return CreateDecisionRequest{}, TextprotoMapping{}, fmt.Errorf("decisions: score question %q requires >=2 criteria levels, got %d", origQKey, len(q.Score.Criteria))
			}
			levels := make([]string, len(q.Score.Criteria))
			for i, lvl := range q.Score.Criteria {
				trimmed := strings.TrimSpace(lvl)
				if trimmed == "" {
					return CreateDecisionRequest{}, TextprotoMapping{}, fmt.Errorf("decisions: score question %q level %d is empty", origQKey, i)
				}
				levels[i] = trimmed
			}
			cpQ.Score = &ScoreQuestion{Criteria: levels}
		}
		out.Questions[sKey] = cpQ
		out.QuestionOrder = append(out.QuestionOrder, sKey)
	}
	return out, mapping, nil
}

// UnmapResponse restores original question keys and choice option IDs using TextprotoMapping.
func UnmapResponse(resp CreateDecisionResponse, m TextprotoMapping) CreateDecisionResponse {
	if len(resp.Answers) == 0 || (len(m.QuestionKeyToOrig) == 0 && len(m.ChoiceOptionToOrig) == 0) {
		return resp
	}
	out := CreateDecisionResponse{
		Answers:        make(map[string]Answer, len(resp.Answers)),
		PromptFeedback: resp.PromptFeedback,
		Usage:          resp.Usage,
	}
	for sKey, ans := range resp.Answers {
		origKey := sKey
		if mapped, ok := m.QuestionKeyToOrig[sKey]; ok && mapped != "" {
			origKey = mapped
		}
		if ans.Choice != nil {
			if revOpts := m.ChoiceOptionToOrig[sKey]; len(revOpts) > 0 {
				cpChoice := &ChoiceAnswer{Choice: ans.Choice.Choice}
				if origOpt, ok := revOpts[cpChoice.Choice]; ok {
					cpChoice.Choice = origOpt
				}
				if len(ans.Choice.Probabilities) > 0 {
					cpChoice.Probabilities = make(map[string]float64, len(ans.Choice.Probabilities))
					for okKey, p := range ans.Choice.Probabilities {
						dst := okKey
						if origOpt, ok := revOpts[okKey]; ok {
							dst = origOpt
						}
						cpChoice.Probabilities[dst] = p
					}
				}
				if len(ans.Choice.LogLikelihoods) > 0 {
					cpChoice.LogLikelihoods = make(map[string]float64, len(ans.Choice.LogLikelihoods))
					for okKey, ll := range ans.Choice.LogLikelihoods {
						dst := okKey
						if origOpt, ok := revOpts[okKey]; ok {
							dst = origOpt
						}
						cpChoice.LogLikelihoods[dst] = ll
					}
				}
				ans.Choice = cpChoice
			}
		}
		out.Answers[origKey] = ans
	}
	return out
}

func orderedQuestionKeysE(req CreateDecisionRequest) ([]string, error) {
	rawKeys := make([]string, 0, len(req.Questions))
	for k := range req.Questions {
		rawKeys = append(rawKeys, k)
	}
	if len(rawKeys) > MaxQuestions {
		return nil, fmt.Errorf("decisions: too many questions (%d > %d)", len(rawKeys), MaxQuestions)
	}
	slices.Sort(rawKeys)
	proxyToOrig := make(map[string]string, len(rawKeys))
	origToProxy := make(map[string]string, len(rawKeys))
	proxyKeys := make([]string, len(rawKeys))
	for i, orig := range rawKeys {
		// Sanitize before Fari's key bound while preserving exact sorted raw-key rank.
		san := SanitizeQuestionID(orig)
		if len(san) > 48 {
			san = san[:48]
		}
		proxy := fmt.Sprintf("%04d_%s", i, san)
		proxyKeys[i] = proxy
		proxyToOrig[proxy] = orig
		origToProxy[orig] = proxy
	}
	dedupOrder := make([]string, 0, min(len(req.QuestionOrder), len(rawKeys)))
	seenOrder := make(map[string]bool, len(rawKeys))
	for _, k := range req.QuestionOrder {
		if proxy, ok := origToProxy[k]; ok && !seenOrder[proxy] {
			seenOrder[proxy] = true
			dedupOrder = append(dedupOrder, proxy)
		}
	}
	orderedProxies, err := textprotof5.TryOrderedQuestionKeys(proxyKeys, dedupOrder)
	if err != nil {
		return nil, fmt.Errorf("decisions: order question keys: %w", err)
	}
	out := make([]string, len(orderedProxies))
	for i, p := range orderedProxies {
		out[i] = proxyToOrig[p]
	}
	return out, nil
}

func orderedQuestionKeys(req CreateDecisionRequest) []string {
	out, err := orderedQuestionKeysE(req)
	if err != nil {
		return nil
	}
	return out
}

// ParseCreateDecisionTextproto parses a CreateDecisionResponse from protobuf text format.
func ParseCreateDecisionTextproto(raw string) (CreateDecisionResponse, error) {
	res, err := textprotof5.TryParseCreateDecisionTextproto([]byte(raw))
	if err != nil {
		return CreateDecisionResponse{}, fmt.Errorf("textproto: %w", err)
	}
	if !res.Ok {
		return CreateDecisionResponse{}, errors.New(res.ErrMsg)
	}
	var resp CreateDecisionResponse
	if len(res.Answers) > 0 {
		resp.Answers = make(map[string]Answer, len(res.Answers))
		for _, a := range res.Answers {
			ans := Answer{
				Confidence:              a.Confidence,
				Applicability:           a.Applicability,
				AbstentionLogLikelihood: a.AbstentionLl,
			}
			if a.Noul.Present {
				ans.Noul = &NoulAnswer{
					Value:              a.Noul.Value,
					Noul:               a.Noul.Noul,
					TrueProbability:    a.Noul.TrueProb,
					FalseProbability:   a.Noul.FalseProb,
					TrueLogLikelihood:  a.Noul.TrueLl,
					FalseLogLikelihood: a.Noul.FalseLl,
				}
			}
			if a.Choice.Present {
				ca := &ChoiceAnswer{Choice: a.Choice.Choice}
				if len(a.Choice.Probs) > 0 {
					ca.Probabilities = make(map[string]float64, len(a.Choice.Probs))
					for _, e := range a.Choice.Probs {
						ca.Probabilities[e.Key] = e.Val
					}
				}
				if len(a.Choice.Lls) > 0 {
					ca.LogLikelihoods = make(map[string]float64, len(a.Choice.Lls))
					for _, e := range a.Choice.Lls {
						ca.LogLikelihoods[e.Key] = e.Val
					}
				}
				ans.Choice = ca
			}
			if a.Score.Present {
				sa := &ScoreAnswer{
					Score:           a.Score.Score,
					MostLikelyLevel: int(a.Score.MostLikelyLevel),
					Variance:        a.Score.Variance,
				}
				if len(a.Score.Probs) > 0 {
					sa.Probabilities = make(map[int]float64, len(a.Score.Probs))
					for _, e := range a.Score.Probs {
						sa.Probabilities[int(e.Key)] = e.Val
					}
				}
				if len(a.Score.Lls) > 0 {
					sa.LogLikelihoods = make(map[int]float64, len(a.Score.Lls))
					for _, e := range a.Score.Lls {
						sa.LogLikelihoods[int(e.Key)] = e.Val
					}
				}
				if len(a.Score.Legend) > 0 {
					sa.Legend = make(map[int]string, len(a.Score.Legend))
					for _, e := range a.Score.Legend {
						sa.Legend[int(e.Key)] = e.Val
					}
				}
				ans.Score = sa
			}
			resp.Answers[a.Key] = ans
		}
	}
	if res.HasFeedback {
		resp.PromptFeedback = &PromptFeedback{
			BlockReason:        res.BlockReason,
			BlockReasonMessage: res.BlockReasonMsg,
		}
	}
	if res.HasUsage {
		u := &Usage{
			TotalInputTokens:  res.TotalInputTokens,
			TotalOutputTokens: res.TotalOutputTokens,
			TotalTokens:       res.TotalTokens,
		}
		if len(res.InputByModality) > 0 {
			u.InputTokensByModality = make(map[string]int64, len(res.InputByModality))
			for _, e := range res.InputByModality {
				u.InputTokensByModality[e.Key] = e.Val
			}
		}
		resp.Usage = u
	}
	return resp, nil
}
