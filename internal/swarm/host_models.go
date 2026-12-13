package swarm

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

// DefaultCodexEscalationLadder defines the offline cost-optimal progression
// for OpenAI Codex host sessions from compact mini models up to flagship models.
var DefaultCodexEscalationLadder = []string{
	"gpt-5.1-codex-mini",
	"gpt-5.2-codex",
	"gpt-5.3-codex",
	"gpt-5.4",
}

func hasNonCodexModelMarker(s string) bool {
	return hasNonCodexModelMarkerWithProfile(s, nil)
}

func hasNonCodexModelMarkerWithProfile(s string, prof *compiledProfile) bool {
	trimmed := strings.TrimSpace(s)
	low := strings.ToLower(trimmed)
	if low == "" {
		return false
	}
	if strings.Contains(strings.ToUpper(trimmed), "MODEL_") {
		return true
	}
	if containsAny(low,
		"gemini", "claude", "opus", "sonnet", "haiku",
		"flash-lite", "flash lite", "flash-next", "flash next",
		"pro-next", "pro next", "pro-max", "pro max", "pro-high", "pro high",
		"pro-orchestrator", "pro orchestrator",
	) {
		return true
	}
	if prof == nil {
		prof = currentCompiledProfile()
	}
	return prof.hasNonOpenAIMarker(low)
}

// IsCodexModelID reports whether s identifies an OpenAI / Codex model slug
// (e.g. gpt-*, o3*, o4*, codex-*) without Antigravity MODEL_* or
// Google/Anthropic markers.
func IsCodexModelID(s string) bool {
	return isCodexModelIDWithProfile(s, nil)
}

func isCodexModelIDWithProfile(s string, prof *compiledProfile) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || hasNonCodexModelMarkerWithProfile(trimmed, prof) {
		return false
	}
	low := strings.ToLower(trimmed)
	if strings.HasPrefix(low, "gpt-") ||
		strings.HasPrefix(low, "codex-") ||
		strings.HasPrefix(low, "o1-") ||
		strings.HasPrefix(low, "o3-") ||
		strings.HasPrefix(low, "o4-") {
		return true
	}
	tok := tokenizeModelText(low)
	return tok["gpt"] || tok["codex"] || tok["openai"] || tok["o1"] || tok["o3"] || tok["o4"]
}

// IsCodexModelCatalog reports whether models represents a Codex/OpenAI catalog
// (containing gpt-*, o3*, o4*, codex-* models with zero MODEL_* or
// Google/Anthropic catalog entries).
func IsCodexModelCatalog(models []lsclient.ModelInfo) bool {
	return isCodexModelCatalogWithProfile(models, nil)
}

func isCodexModelCatalogWithProfile(models []lsclient.ModelInfo, prof *compiledProfile) bool {
	if len(models) == 0 {
		return false
	}
	if prof == nil {
		prof = currentCompiledProfile()
	}
	hasCodex := false
	for _, m := range models {
		if hasNonCodexModelMarkerWithProfile(m.ModelEnum, prof) || hasNonCodexModelMarkerWithProfile(m.Label, prof) {
			return false
		}
		for _, hint := range m.AliasHints {
			if hasNonCodexModelMarkerWithProfile(hint, prof) {
				return false
			}
		}
		if isCodexModelIDWithProfile(m.ModelEnum, prof) || isCodexModelIDWithProfile(m.Label, prof) ||
			slices.ContainsFunc(m.AliasHints, func(h string) bool { return isCodexModelIDWithProfile(h, prof) }) {
			hasCodex = true
		}
	}
	return hasCodex
}

// InferCodexModelRank maps an OpenAI/Codex model label/enum/query to a 1..4 cost rank.
func InferCodexModelRank(label, enum, requested string) (int, bool) {
	if strings.Contains(strings.ToUpper(enum), "MODEL_") {
		return 0, false
	}
	if !IsCodexModelID(label) && !IsCodexModelID(enum) && !IsCodexModelID(requested) {
		return 0, false
	}
	combined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	tok := tokenizeModelText(combined)
	switch {
	case tok["max"] || tok["xhigh"] || tok["pro"]:
		return 4, true
	case tok["nano"] || tok["mini"] || tok["spark"]:
		return 1, true
	case tok["low"] || tok["medium"] || tok["med"]:
		return 2, true
	case tok["high"]:
		return 3, true
	}
	switch {
	case containsAny(combined, "gpt-5.4", "gpt-6"):
		return 4, true
	case strings.Contains(combined, "gpt-5.2-codex"):
		return 2, true
	case containsAny(combined, "gpt-5.3", "gpt-5.2"):
		return 3, true
	case tok["o3"] || tok["o1"]:
		return 3, true
	case containsAny(combined, "gpt-5.1-codex", "gpt-5-codex", "gpt-5", "gpt-4.1", "gpt-4o") || tok["codex"]:
		return 2, true
	default:
		return 3, true
	}
}

// InferCodexCheckpoint returns a canonical checkpoint family for Codex/OpenAI models.
func InferCodexCheckpoint(label, enum, requested string) string {
	if !IsCodexModelID(label) && !IsCodexModelID(enum) && !IsCodexModelID(requested) {
		return ""
	}
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	tok := tokenizeModelText(joined)
	switch {
	case containsAny(joined, "gpt-5.4-mini", "gpt-5.4-nano", "gpt-5.1-codex-mini", "codex-mini"):
		return "codex-mini"
	case strings.Contains(joined, "o4-mini"):
		return "o4-mini"
	case strings.Contains(joined, "gpt-5.4"):
		return "gpt-5.4"
	case strings.Contains(joined, "gpt-5.3-codex"):
		return "gpt-5.3-codex"
	case strings.Contains(joined, "gpt-5.2-codex"):
		return "gpt-5.2-codex"
	case strings.Contains(joined, "gpt-5.1-codex"):
		return "gpt-5.1-codex"
	case strings.Contains(joined, "gpt-5"):
		return "gpt-5"
	case tok["o3"]:
		return "o3"
	case tok["o1"]:
		return "o1"
	case strings.Contains(joined, "gpt-4.1"):
		return "gpt-4.1"
	case strings.Contains(joined, "gpt-4o"):
		return "gpt-4o"
	default:
		return "openai"
	}
}

// CodexModelRoleTag returns a concise cost/role tag for Codex catalog models.
func CodexModelRoleTag(m lsclient.ModelInfo) (string, bool) {
	if strings.Contains(strings.ToUpper(m.ModelEnum), "MODEL_") {
		return "", false
	}
	if !IsCodexModelID(m.ModelEnum) && !IsCodexModelID(m.Label) {
		return "", false
	}
	rank, ok := InferCodexModelRank(m.Label, m.ModelEnum, "")
	if !ok {
		rank = 3
	}
	switch rank {
	case 1:
		return "trivial · codex mini", true
	case 2:
		return "standard · codex", true
	case 3:
		return "complex · codex", true
	case 4:
		return "critical · openai", true
	default:
		return CostTierFromRank(rank), true
	}
}

func codexCapabilityAffinity(m lsclient.ModelInfo) int {
	s := strings.ToLower(strings.TrimSpace(m.ModelEnum + " " + m.Label))
	score := 0
	switch {
	case strings.Contains(s, "gpt-5.4"):
		score += 80
	case strings.Contains(s, "gpt-5.3-codex"):
		score += 70
	case strings.Contains(s, "gpt-5.2-codex"):
		score += 65
	case strings.Contains(s, "gpt-5.1-codex"):
		score += 60
	case strings.Contains(s, "codex-mini"):
		score += 55
	case strings.Contains(s, "gpt-5"):
		score += 50
	case strings.Contains(s, "o3"):
		score += 45
	case strings.Contains(s, "o4"):
		score += 40
	case strings.Contains(s, "gpt-4.1"):
		score += 30
	case strings.Contains(s, "gpt-4o"):
		score += 20
	}
	if strings.Contains(s, "codex") {
		score += 8
	}
	if m.IsDefault {
		score += 5
	}
	return score
}

func stripCodexEffortSuffix(query string) string {
	q := strings.TrimSpace(query)
	for _, sep := range []string{":", "@"} {
		if idx := strings.LastIndex(q, sep); idx > 0 {
			switch strings.ToLower(strings.TrimSpace(q[idx+1:])) {
			case "none", "minimal", "low", "medium", "med", "high", "xhigh", "max":
				return strings.TrimSpace(q[:idx])
			}
		}
	}
	return q
}

func matchCodexModelInCatalog(models []lsclient.ModelInfo, query string) (lsclient.ModelInfo, bool) {
	q := strings.TrimSpace(query)
	if q == "" {
		return lsclient.ModelInfo{}, false
	}
	base := stripCodexEffortSuffix(q)
	for _, cand := range []string{q, base} {
		if cand == "" {
			continue
		}
		candLow := strings.ToLower(cand)
		for _, pred := range []func(lsclient.ModelInfo) bool{
			func(m lsclient.ModelInfo) bool { return strings.EqualFold(strings.TrimSpace(m.ModelEnum), cand) },
			func(m lsclient.ModelInfo) bool { return strings.EqualFold(strings.TrimSpace(m.Label), cand) },
			func(m lsclient.ModelInfo) bool {
				return slices.ContainsFunc(m.AliasHints, func(h string) bool { return strings.EqualFold(strings.TrimSpace(h), candLow) })
			},
			func(m lsclient.ModelInfo) bool {
				return IsCodexModelID(cand) && strings.Contains(strings.ToLower(m.ModelEnum), candLow)
			},
		} {
			for _, m := range models {
				if pred(m) {
					return m, true
				}
			}
		}
	}
	return lsclient.ModelInfo{}, false
}

func isCodexModelHealthy(eval *cascadeEvalContext, m lsclient.ModelInfo, allowDegraded bool) bool {
	if m.Disabled {
		return false
	}
	if eval != nil {
		if bv := eval.bucketOfModel(m); bv != nil {
			if eval.isBucketFrozenForFloor(bv, DefaultHardQuotaFloorPct) || bv.recent429s >= 2 {
				return false
			}
		}
		if !allowDegraded && eval.cong.IsDegraded(m.ModelEnum, m.Label) {
			return false
		}
	}
	return true
}

func inferCodexTargetTier(requestedTrim string, req CascadeRequest) string {
	if tier := NormalizeCostTier(req.CostTier); tier != "" {
		if req.Role == RoleWorker && tier == CostTierComplex && req.WorkerWidth >= 6 && !req.NoWidthDowngrade {
			return CostTierStandard
		}
		return tier
	}
	low := strings.ToLower(requestedTrim)
	if strings.HasPrefix(low, "auto:") {
		if tier := NormalizeCostTier(strings.TrimPrefix(low, "auto:")); tier != "" {
			return tier
		}
	}
	if IsLiteCascadeQuery(requestedTrim) {
		return CostTierTrivial
	}
	if _, _, _, cRank, ok := CanonicalModelSpec(requestedTrim); ok {
		tier := CostTierFromRank(cRank)
		if req.Role == RoleWorker && tier == CostTierComplex && req.WorkerWidth >= 6 && !req.NoWidthDowngrade {
			return CostTierStandard
		}
		return tier
	}
	if IsCodexModelID(requestedTrim) {
		return CostTierFromRank(InferModelCostRank(requestedTrim, requestedTrim, requestedTrim))
	}
	if tier := quotaClassDefaultTier[EffectiveQuotaClass(req.QuotaClass, req.Role)]; tier != "" {
		if req.Role == RoleWorker && tier == CostTierComplex && req.WorkerWidth >= 6 && !req.NoWidthDowngrade {
			return CostTierStandard
		}
		return tier
	}
	if strings.EqualFold(strings.TrimSpace(req.Role), RoleCoordinator) {
		return CostTierCritical
	}
	if strings.EqualFold(strings.TrimSpace(req.Role), RoleVerifier) {
		return CostTierComplex
	}
	return CostTierStandard
}

func codexRankSearchOrder(tier string) []int {
	switch NormalizeCostTier(tier) {
	case CostTierTrivial:
		return []int{1, 2, 3, 4}
	case CostTierStandard:
		return []int{2, 3, 1, 4}
	case CostTierComplex:
		return []int{3, 4, 2, 1}
	case CostTierCritical:
		return []int{4, 3, 2, 1}
	default:
		return []int{2, 3, 1, 4}
	}
}

func pickBestCodexAtRank(eval *cascadeEvalContext, models []lsclient.ModelInfo, targetRank int, excludeEnum string, avoid map[string]bool, disallowDegraded bool) (lsclient.ModelInfo, bool) {
	var best lsclient.ModelInfo
	found := false
	for _, m := range models {
		if excludeEnum != "" && strings.EqualFold(strings.TrimSpace(m.ModelEnum), excludeEnum) {
			continue
		}
		if InferModelCostRank(m.Label, m.ModelEnum, "") != targetRank {
			continue
		}
		if !isCodexModelHealthy(eval, m, !disallowDegraded) {
			continue
		}
		if len(avoid) > 0 && avoid[InferModelCheckpoint(m.Label, m.ModelEnum, "")] {
			continue
		}
		if !found || compareCodexCandidates(eval, m, best) > 0 {
			best, found = m, true
		}
	}
	return best, found
}

func selectCodexModelForTier(eval *cascadeEvalContext, models []lsclient.ModelInfo, tier string, avoidCheckpoints []string) (lsclient.ModelInfo, bool) {
	avoid := makeAvoidCheckpointSet(avoidCheckpoints)
	rankOrder := codexRankSearchOrder(tier)

	for _, pass := range []struct{ respectAvoid, disallowDegraded bool }{
		{true, true},
		{false, true},
		{false, false},
	} {
		var avoidSet map[string]bool
		if pass.respectAvoid {
			avoidSet = avoid
		}
		for _, rank := range rankOrder {
			if best, ok := pickBestCodexAtRank(eval, models, rank, "", avoidSet, pass.disallowDegraded); ok {
				return best, true
			}
		}
	}
	return lsclient.ModelInfo{}, false
}

func compareCodexCandidates(eval *cascadeEvalContext, a, b lsclient.ModelInfo) int {
	aQuota, bQuota := 100.0, 100.0
	if a.QuotaKnown {
		aQuota = a.QuotaPct
	} else if eval != nil {
		if bv := eval.bucketOfModel(a); bv != nil && bv.quotaKnown {
			aQuota = bv.quotaPct
		}
	}
	if b.QuotaKnown {
		bQuota = b.QuotaPct
	} else if eval != nil {
		if bv := eval.bucketOfModel(b); bv != nil && bv.quotaKnown {
			bQuota = bv.quotaPct
		}
	}
	return cmp.Or(
		cmp.Compare(codexCapabilityAffinity(a), codexCapabilityAffinity(b)),
		cmp.Compare(aQuota, bQuota),
		cmp.Compare(b.ModelEnum, a.ModelEnum),
	)
}

func resolveCodexCascade(models []lsclient.ModelInfo, req CascadeRequest) (CascadeDecision, error) {
	eval := buildCascadeEvalContext(models, req.Buckets, req.Congestion, req.Now)
	requestedTrim := strings.TrimSpace(req.Requested)
	isAuto := req.IsAuto || requestedTrim == "" || strings.EqualFold(requestedTrim, "auto") || strings.HasPrefix(strings.ToLower(requestedTrim), "auto:")

	if !isAuto && !IsLiteCascadeQuery(requestedTrim) && !req.AllowSpillover {
		if m, ok := matchCodexModelInCatalog(models, requestedTrim); ok {
			return decisionFromModel(eval, m, m.ModelEnum, "pinned", false, false, "", ""), nil
		}
		return CascadeDecision{}, fmt.Errorf("model %q not found in live Codex catalog", requestedTrim)
	}

	if !isAuto && !IsLiteCascadeQuery(requestedTrim) && IsCodexModelID(requestedTrim) {
		if m, ok := matchCodexModelInCatalog(models, requestedTrim); ok && isCodexModelHealthy(eval, m, false) {
			avoid := makeAvoidCheckpointSet(req.AvoidCheckpoints)
			if len(avoid) == 0 || !avoid[InferModelCheckpoint(m.Label, m.ModelEnum, "")] {
				return decisionFromModel(eval, m, m.ModelEnum, "primary", false, false, "", ""), nil
			}
		}
	}

	targetTier := inferCodexTargetTier(requestedTrim, req)
	best, ok := selectCodexModelForTier(eval, models, targetTier, req.AvoidCheckpoints)
	if !ok {
		return CascadeDecision{}, fmt.Errorf("no eligible live Codex model found for %q (tier=%s)", req.Requested, targetTier)
	}

	cascaded := !strings.EqualFold(strings.TrimSpace(best.ModelEnum), requestedTrim)
	note := ""
	if !isAuto && !IsLiteCascadeQuery(requestedTrim) && IsCodexModelID(requestedTrim) && cascaded {
		note = fmt.Sprintf("Codex spillover (%s) -> %s", requestedTrim, best.ModelEnum)
	}
	op := "codex_host_tier"
	if !cascaded {
		op = "primary"
	}
	dec := decisionFromModel(eval, best, best.ModelEnum, op, cascaded, false, "", note)
	if req.WarmLease && eval.cong.IsDegraded(req.CurrentEnum, req.CurrentLabel) {
		return dec, nil
	}
	return applyMidLeaseStickiness(eval, req, cascadeProfile{
		name:         "codex-" + targetTier,
		primaryEnum:  best.ModelEnum,
		primaryAlias: best.ModelEnum,
		hardFloorPct: DefaultHardQuotaFloorPct,
	}, dec), nil
}

func nextCodexOfflineLadderTarget(currentEnum, currentLabel, currentRequested string, ladder []string) (alias, enum, label, family string, ok bool) {
	if isDefaultEscalationLadder(ladder) {
		ladder = DefaultCodexEscalationLadder
	}
	curRank := InferModelCostRank(currentLabel, currentEnum, currentRequested)
	curID := nonEmpty(currentEnum, nonEmpty(currentRequested, currentLabel))
	for i, rung := range ladder {
		if strings.EqualFold(strings.TrimSpace(rung), strings.TrimSpace(curID)) ||
			strings.EqualFold(strings.TrimSpace(rung), strings.TrimSpace(currentRequested)) {
			for _, nr := range ladder[i+1:] {
				if r := strings.TrimSpace(nr); r != "" {
					return r, r, r, "openai", true
				}
			}
			return "", "", "", "", false
		}
	}
	for _, nr := range ladder {
		r := strings.TrimSpace(nr)
		if r == "" {
			continue
		}
		if rk, known := InferCodexModelRank(r, r, r); (known && rk > curRank) || (!known && !strings.EqualFold(r, curID)) {
			return r, r, r, "openai", true
		}
	}
	return "", "", "", "", false
}

func selectNextCodexVerticalRung(req VerticalEscalationRequest) (alias, enum, label, family, note string, fallbackFrom3P, ok bool) {
	curEnum := strings.TrimSpace(req.CurrentEnum)
	curLabel := strings.TrimSpace(req.CurrentLabel)
	curReq := strings.TrimSpace(req.CurrentRequested)
	curRank := InferModelCostRank(curLabel, curEnum, curReq)
	maxRank := 4
	if req.MaxRank > 0 && req.MaxRank < maxRank {
		maxRank = req.MaxRank
	}
	if curRank >= maxRank {
		return "", "", "", "", "", false, false
	}

	if len(req.Models) == 0 {
		if req.JumpToCeiling {
			ladder := req.CustomLadder
			if isDefaultEscalationLadder(ladder) {
				ladder = DefaultCodexEscalationLadder
			}
			curID := nonEmpty(curEnum, nonEmpty(curReq, curLabel))
			startIdx := 0
			matchedCur := false
			for i, rung := range ladder {
				if strings.EqualFold(strings.TrimSpace(rung), strings.TrimSpace(curID)) ||
					strings.EqualFold(strings.TrimSpace(rung), strings.TrimSpace(curReq)) {
					startIdx, matchedCur = i+1, true
					break
				}
			}
			for i := len(ladder) - 1; i >= startIdx; i-- {
				r := strings.TrimSpace(ladder[i])
				if r == "" || strings.EqualFold(r, curID) {
					continue
				}
				rk, known := InferCodexModelRank(r, r, r)
				if (!matchedCur && known && rk <= curRank) || (known && rk > maxRank) {
					continue
				}
				if !known && InferModelCostRank(r, r, r) > maxRank {
					continue
				}
				return r, r, r, "openai", "codex jump-to-ceiling escalation -> " + r, false, true
			}
			return "", "", "", "", "", false, false
		}
		al, en, lb, fam, found := nextCodexOfflineLadderTarget(curEnum, curLabel, curReq, req.CustomLadder)
		if !found {
			return "", "", "", "", "", false, false
		}
		if InferModelCostRank(lb, en, al) > maxRank {
			return "", "", "", "", "", false, false
		}
		return al, en, lb, fam, "codex vertical escalation -> " + en, false, true
	}

	eval := buildCascadeEvalContext(req.Models, req.Buckets, req.Congestion, time.Time{})
	avoid := makeAvoidCheckpointSet(req.AvoidCheckpoints)
	if req.JumpToCeiling {
		for _, pass := range []struct{ respectAvoid, disallowDegraded bool }{
			{true, true},
			{false, true},
			{true, false},
			{false, false},
		} {
			for r := maxRank; r >= max(2, curRank+1); r-- {
				var avoidSet map[string]bool
				if pass.respectAvoid {
					avoidSet = avoid
				}
				if best, found := pickBestCodexAtRank(eval, req.Models, r, curEnum, avoidSet, pass.disallowDegraded); found {
					suffix := ""
					if !pass.disallowDegraded {
						suffix = " (degraded fallback)"
					}
					return best.ModelEnum, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), "openai",
						fmt.Sprintf("codex jump-to-ceiling escalation R%d->R%d%s -> %s", curRank, r, suffix, best.ModelEnum), false, true
				}
			}
		}
		return "", "", "", "", "", false, false
	}
	for r := max(2, curRank+1); r <= maxRank; r++ {
		for _, pass := range []struct{ respectAvoid, disallowDegraded bool }{
			{true, true},
			{false, true},
			{false, false},
		} {
			var avoidSet map[string]bool
			if pass.respectAvoid {
				avoidSet = avoid
			}
			if best, found := pickBestCodexAtRank(eval, req.Models, r, curEnum, avoidSet, pass.disallowDegraded); found {
				return best.ModelEnum, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), "openai",
					fmt.Sprintf("codex vertical escalation R%d->R%d -> %s", curRank, r, best.ModelEnum), false, true
			}
		}
	}
	return "", "", "", "", "", false, false
}

func selectNextCodexAnnealRung(req AnnealingRequest, models []lsclient.ModelInfo) (alias, enum, label, family, note string, ok bool) {
	curEnum := strings.TrimSpace(req.CurrentEnum)
	curLabel := strings.TrimSpace(req.CurrentLabel)
	curRank := InferModelCostRank(curLabel, curEnum, "")
	if curRank <= 1 {
		return "", "", "", "", "", false
	}
	curDisplay := nonEmpty(nonEmpty(curLabel, curEnum), nonEmpty(req.InitialModel, "current"))
	taskTier := NormalizeCostTier(req.TaskCostTier)
	allowTrivial := req.AllowLiteFloor || req.ReadOnly || taskTier == CostTierTrivial ||
		(taskTier == "" && EffectiveQuotaClass(req.QuotaClass, req.Role) == QuotaClassTrivial)
	minRank := 2
	if allowTrivial {
		minRank = 1
	}
	if curRank <= minRank {
		return "", "", "", "", "", false
	}

	if len(models) == 0 {
		for i := len(DefaultCodexEscalationLadder) - 1; i >= 0; i-- {
			cand := DefaultCodexEscalationLadder[i]
			rk, _ := InferCodexModelRank(cand, cand, cand)
			if rk < curRank && rk >= minRank && !strings.EqualFold(cand, curEnum) {
				return cand, cand, cand, "openai", fmt.Sprintf("codex top-down anneal R%d->R%d (%s -> %s)", curRank, rk, curDisplay, cand), true
			}
		}
		return "", "", "", "", "", false
	}

	eval := buildCascadeEvalContext(models, req.Buckets, req.Congestion, time.Time{})
	targetRanks := []int{2}
	if curRank >= 4 {
		targetRanks = []int{2, 3}
	}
	if allowTrivial && curRank == 2 {
		targetRanks = []int{1}
	} else if allowTrivial {
		targetRanks = append(targetRanks, 1)
	}
	for _, disallowDeg := range []bool{true, false} {
		for _, r := range targetRanks {
			if r >= curRank || r < minRank {
				continue
			}
			if best, found := pickBestCodexAtRank(eval, models, r, curEnum, nil, disallowDeg); found {
				return best.ModelEnum, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), "openai",
					fmt.Sprintf("codex top-down anneal R%d->R%d (%s -> %s)", curRank, r, curDisplay, best.ModelEnum), true
			}
		}
	}
	return "", "", "", "", "", false
}
