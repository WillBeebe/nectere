package swarm

import (
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/internal/hostw5"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

// DefaultOpenCodeEscalationLadder defines the offline cost-optimal progression
// for OpenCode sessions across providers.
var DefaultOpenCodeEscalationLadder = []string{
	"anthropic/claude-haiku-5-5",
	"google/gemini-3-flash",
	"anthropic/claude-sonnet-5-6",
	"anthropic/claude-opus-5-6",
}

var openCodeKnownProviders = map[string]string{
	"anthropic":        "anthropic",
	"google":           "google",
	"google-vertex":    "google",
	"google-ai-studio": "google",
	"openai":           "openai",
	"openrouter":       "",
	"azure":            "openai",
	"amazon-bedrock":   "",
	"bedrock":          "",
	"deepseek":         "",
	"groq":             "",
	"xai":              "",
	"mistral":          "",
	"together":         "",
	"togetherai":       "",
	"fireworks":        "",
	"fireworks-ai":     "",
	"cohere":           "",
	"perplexity":       "",
	"github-copilot":   "",
	"opencode":         "",
	"ollama":           "",
	"lmstudio":         "",
	"cerebras":         "",
	"moonshotai":       "",
	"qwen":             "",
	"alibaba":          "",
	"minimax":          "",
	"huggingface":      "",
}

func splitOpenCodeProviderModel(s string) (provider, modelSlug string, ok bool) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || strings.ContainsAny(trimmed, " \t\r\n") || hasAntigravityModelMarker(trimmed) {
		return "", "", false
	}
	low := strings.ToLower(trimmed)
	slashIdx := strings.IndexByte(low, '/')
	if slashIdx <= 0 || slashIdx >= len(low)-1 {
		return "", "", false
	}
	provider = low[:slashIdx]
	var provKnown bool
	if len(provider) <= 64 && utf8.ValidString(provider) {
		if info, err := hostw5.TryAppOpencodeProviderFamily(provider); err == nil {
			provKnown = info.Known
		} else {
			_, provKnown = openCodeKnownProviders[provider]
		}
	} else {
		_, provKnown = openCodeKnownProviders[provider]
	}
	if !provKnown {
		return "", "", false
	}
	return provider, trimmed[slashIdx+1:], true
}

// IsOpenCodeModelID reports whether s identifies a provider/model OpenCode slug
// with a known provider prefix (excluding MODEL_* and Antigravity markers).
func IsOpenCodeModelID(s string) bool {
	_, _, ok := splitOpenCodeProviderModel(s)
	return ok
}

func hasNonOpenCodeInternalMarker(s string) bool {
	res, err := HostMarkerNonOpencode(HostMarkerNonOpencodeInput{
		IsAntigravity: hasAntigravityModelMarker(s),
		IsComposer:    isComposerModelID(s),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// IsOpenCodeModelCatalog reports whether models represents an OpenCode catalog.
func IsOpenCodeModelCatalog(models []lsclient.ModelInfo, profile string) bool {
	if len(models) == 0 {
		return false
	}
	prof := strings.ToLower(strings.TrimSpace(profile))
	if prof != "" && prof != "opencode" {
		return false
	}
	hasOpenCode := false
	for _, m := range models {
		if hasNonOpenCodeInternalMarker(m.ModelEnum) || hasNonOpenCodeInternalMarker(m.Label) {
			return false
		}
		for _, hint := range m.AliasHints {
			if hasNonOpenCodeInternalMarker(hint) {
				return false
			}
		}
		if IsOpenCodeModelID(m.ModelEnum) || IsOpenCodeModelID(m.Label) ||
			slices.ContainsFunc(m.AliasHints, IsOpenCodeModelID) {
			hasOpenCode = true
		}
	}
	if len(prof) <= 32 && utf8.ValidString(prof) {
		if ok, err := hostw5.TryAppEvalHostCatalogMatch(prof, "opencode", len(models) > 0, hasOpenCode, false, true); err == nil {
			return ok
		}
	}
	if prof == "opencode" {
		return hasOpenCode || len(models) > 0
	}
	return hasOpenCode
}

func openCodeModelFamily(label, enum, requested string) string {
	for _, cand := range []string{enum, requested, label} {
		if prov, slug, ok := splitOpenCodeProviderModel(cand); ok {
			fam := openCodeKnownProviders[prov]
			if len(prov) <= 64 && utf8.ValidString(prov) {
				if info, err := hostw5.TryAppOpencodeProviderFamily(prov); err == nil && info.Known {
					fam = info.Family
				}
			}
			slugLow := strings.ToLower(slug)
			fbFam := inferModelFamily(slug, slug, "")
			if len(prov) <= 64 && len(slugLow) <= 256 && len(fam) <= 32 && len(fbFam) <= 32 &&
				utf8.ValidString(prov) && utf8.ValidString(slugLow) {
				if res, err := hostw5.TryAppResolveOpencodeSlugFamily(fam, prov, slugLow, fbFam); err == nil {
					return res
				}
			}
			if fam != "" {
				return fam
			}
			if strings.HasPrefix(slugLow, "anthropic/") || strings.Contains(slugLow, "claude") {
				return "anthropic"
			}
			if strings.HasPrefix(slugLow, "google/") || strings.Contains(slugLow, "gemini") {
				return "google"
			}
			if strings.HasPrefix(slugLow, "openai/") || strings.Contains(slugLow, "gpt") {
				return "openai"
			}
			if fbFam != "other" {
				return fbFam
			}
			return prov
		}
	}
	return inferModelFamily(label, enum, requested)
}

func stripOpenCodeSlug(s string) string {
	if _, slug, ok := splitOpenCodeProviderModel(s); ok {
		if idx := strings.IndexByte(slug, '/'); idx > 0 && idx < len(slug)-1 {
			return slug[idx+1:]
		}
		return slug
	}
	return strings.TrimSpace(s)
}

// InferOpenCodeModelRank maps an OpenCode provider/model slug to a 1..4 cost rank.
func InferOpenCodeModelRank(label, enum, requested string) (int, bool) {
	if hasAntigravityModelMarker(label) || hasAntigravityModelMarker(enum) || hasAntigravityModelMarker(requested) {
		return 0, false
	}
	if !IsOpenCodeModelID(label) && !IsOpenCodeModelID(enum) && !IsOpenCodeModelID(requested) {
		return 0, false
	}
	slugEnum := stripOpenCodeSlug(enum)
	slugReq := stripOpenCodeSlug(requested)
	combined := strings.ToLower(strings.TrimSpace(label + " " + slugEnum + " " + slugReq))
	tok := tokenizeModelText(combined)
	codexRank, hasCodexRank := InferCodexModelRank(label, slugEnum, slugReq)
	if res, err := hostw5.TryAppInferOpencodeRank(true, toHostW5ModelTokens(tok), hasCodexRank, int64(codexRank)); err == nil {
		return int(res.Rank), res.Ok
	}
	switch {
	case tok["haiku"] || tok["mini"] || tok["nano"] || tok["lite"] || tok["fast"]:
		return 1, true
	case tok["opus"]:
		if tok["low"] {
			return 2, true
		}
		return 4, true
	case tok["flash"]:
		return 2, true
	case tok["sonnet"]:
		return 3, true
	}
	if hasCodexRank {
		return codexRank, true
	}
	switch {
	case tok["max"] || tok["xhigh"] || tok["ultra"]:
		return 4, true
	case tok["low"] || tok["small"]:
		return 2, true
	case tok["pro"]:
		return 3, true
	default:
		return 3, true
	}
}

// InferOpenCodeCheckpoint returns a canonical checkpoint identifier for OpenCode models.
func InferOpenCodeCheckpoint(label, enum, requested string) string {
	if hasAntigravityModelMarker(label) || hasAntigravityModelMarker(enum) || hasAntigravityModelMarker(requested) {
		return ""
	}
	if !IsOpenCodeModelID(label) && !IsOpenCodeModelID(enum) && !IsOpenCodeModelID(requested) {
		return ""
	}
	slugEnum := stripOpenCodeSlug(enum)
	slugReq := stripOpenCodeSlug(requested)
	joined := strings.ToLower(strings.TrimSpace(label + " " + slugEnum + " " + slugReq))
	tok := tokenizeModelText(joined)
	if cp := inferAnthropicCheckpointSlug(joined, tok); cp != "" {
		return cp
	}
	if cp := InferCodexCheckpoint(label, slugEnum, slugReq); cp != "" {
		return cp
	}
	if len(joined) <= 512 && utf8.ValidString(joined) {
		if gcp, err := hostw5.TryAppInferGeminiCkptSlug(joined, tok["gemini"]); err == nil && gcp != "" {
			return gcp
		}
	}
	if gcp := inferGeminiCheckpointSlugFallback(joined, tok["gemini"]); gcp != "" {
		return gcp
	}
	if slug := strings.ToLower(stripCodexEffortSuffix(nonEmpty(slugEnum, slugReq))); slug != "" {
		return slug
	}
	return "opencode"
}

// OpenCodeModelRoleTag returns a concise cost/role annotation for OpenCode catalog models.
func OpenCodeModelRoleTag(m lsclient.ModelInfo) (string, bool) {
	if hasAntigravityModelMarker(m.ModelEnum) || hasAntigravityModelMarker(m.Label) {
		return "", false
	}
	if !IsOpenCodeModelID(m.ModelEnum) && !IsOpenCodeModelID(m.Label) {
		return "", false
	}
	rank, ok := InferOpenCodeModelRank(m.Label, m.ModelEnum, "")
	if !ok {
		rank = 3
	}
	fb := CostTierFromRank(rank)
	if len(fb) <= 32 && utf8.ValidString(fb) {
		if res, err := hostw5.TryAppOpencodeRoleTag(true, true, int64(rank), fb); err == nil {
			return res.Tag, res.Ok
		}
	}
	switch rank {
	case 1:
		return "trivial · opencode fast", true
	case 2:
		return "standard · opencode", true
	case 3:
		return "complex · opencode", true
	case 4:
		return "critical · opencode", true
	default:
		return fb, true
	}
}

func inferOpenCodeModelRank(m lsclient.ModelInfo) int {
	if rk, ok := InferOpenCodeModelRank(m.Label, m.ModelEnum, ""); ok {
		return rk
	}
	return InferModelCostRank(m.Label, m.ModelEnum, "")
}

func openCodeCapabilityAffinity(m lsclient.ModelInfo) int {
	s := strings.ToLower(strings.TrimSpace(m.ModelEnum + " " + m.Label))
	if len(s) <= 512 && utf8.ValidString(s) {
		if sc, err := hostw5.TryAppOpencodeCapabilityAffinity(s, m.IsDefault); err == nil {
			return int(sc)
		}
	}
	ver := parseModelVersion(s)
	vb := modelVersionBonus(ver)
	score := 0
	switch {
	case strings.Contains(s, "opus"):
		score = 900000 + vb
	case strings.Contains(s, "sonnet"):
		score = 800000 + vb
	case strings.Contains(s, "haiku"):
		score = 680000 + vb
	case strings.Contains(s, "gemini"):
		switch {
		case containsAny(s, "flash-lite", "flash lite"):
			score = 640000 + vb
		case strings.Contains(s, "flash"):
			score = 750000 + vb
		case strings.Contains(s, "pro"):
			score = 720000 + vb
		default:
			score = 700000 + vb
		}
	case strings.Contains(s, "gpt"):
		switch {
		case strings.Contains(s, "gpt-oss"):
			score = 550000
		case containsAny(s, "mini", "nano", "luna", "spark"):
			score = 600000 + vb
		case containsAny(s, "codex", "sol", "terra") && !containsAny(s, "max", "astra", "pro"):
			score = 700000 + vb
		default:
			score = 850000 + vb
		}
	case hasOSeriesToken(s) && ver.found:
		if strings.Contains(s, "mini") {
			score = 550000 + vb
		} else {
			score = 620000 + vb
		}
	default:
		score = vb
	}
	if strings.HasPrefix(s, "anthropic/") {
		score += 2
	}
	if m.IsDefault {
		score += 5
	}
	return score
}

func matchOpenCodeModelInCatalog(models []lsclient.ModelInfo, query string) (lsclient.ModelInfo, bool) {
	return matchHostModelInCatalog(models, query, stripCodexEffortSuffix, func(_ lsclient.ModelInfo, cand string) bool {
		return IsOpenCodeModelID(cand)
	})
}

func openCodeCheckpointBlocked(avoid map[string]bool, m lsclient.ModelInfo) bool {
	if len(avoid) == 0 {
		return false
	}
	if cp := strings.ToLower(InferOpenCodeCheckpoint(m.Label, m.ModelEnum, "")); cp != "" && avoid[cp] {
		return true
	}
	if enumLow := strings.ToLower(strings.TrimSpace(m.ModelEnum)); enumLow != "" && avoid[enumLow] {
		return true
	}
	return avoid[strings.ToLower(InferModelCheckpoint(m.Label, m.ModelEnum, ""))]
}

func inferOpenCodeTargetTier(requestedTrim string, req CascadeRequest) string {
	canonicalRank, hostRank := 0, 0
	if _, _, _, cRank, ok := CanonicalModelSpec(requestedTrim); ok {
		canonicalRank = cRank
	}
	if rk, ok := InferOpenCodeModelRank(requestedTrim, requestedTrim, requestedTrim); ok {
		hostRank = rk
	}
	return placement.InferTargetTier(placement.TargetTierRequest{
		Requested:           requestedTrim,
		CostTier:            req.CostTier,
		Role:                req.Role,
		QuotaClass:          EffectiveQuotaClass(req.QuotaClass, req.Role),
		WorkerWidth:         req.WorkerWidth,
		AllowWidthDowngrade: true,
		CanonicalRank:       canonicalRank,
		HostModelRank:       hostRank,
	})
}

func buildOpenCodeCandidates(eval *cascadeEvalContext, models []lsclient.ModelInfo, excludeEnum string, avoid map[string]bool) []placement.ModelCandidate {
	var avoidFn func(lsclient.ModelInfo) bool
	if len(avoid) > 0 {
		avoidFn = func(m lsclient.ModelInfo) bool { return openCodeCheckpointBlocked(avoid, m) }
	}
	return buildHostCandidates(eval, models, hostCandidateSpec{
		rankFn:     inferOpenCodeModelRank,
		affinityFn: openCodeCapabilityAffinity,
		avoidFn:    avoidFn,
		exclude:    excludeEnum,
	})
}

func selectOpenCodeModelForTier(eval *cascadeEvalContext, models []lsclient.ModelInfo, tier string, avoidCheckpoints []string) (lsclient.ModelInfo, bool) {
	avoid := makeHostAvoidCheckpointSet(avoidCheckpoints, InferOpenCodeCheckpoint)
	cands := buildOpenCodeCandidates(eval, models, "", avoid)
	best, ok := placement.SelectForTier(cands, tier, nil)
	if !ok {
		return lsclient.ModelInfo{}, false
	}
	return models[best.Index], true
}

func openCodeDecisionFromModel(eval *cascadeEvalContext, m lsclient.ModelInfo, alias, operator string, cascaded, fallbackFrom3P bool, warning, note string) CascadeDecision {
	dec := decisionFromModel(eval, m, alias, operator, cascaded, fallbackFrom3P, warning, note)
	if cp := InferOpenCodeCheckpoint(m.Label, m.ModelEnum, alias); cp != "" {
		dec.Checkpoint = cp
	}
	if fam := openCodeModelFamily(m.Label, m.ModelEnum, alias); fam != "" && (dec.Family == "" || dec.Family == "other") {
		dec.Family = fam
	}
	return dec
}

func resolveOpenCodeCascade(models []lsclient.ModelInfo, req CascadeRequest) (CascadeDecision, error) {
	if req.ModelsExplicit && len(models) == 0 {
		return CascadeDecision{}, fmt.Errorf("%w: no eligible live OpenCode model in explicit catalog for %q", errNoGuideModel, req.Requested)
	}
	models = applyGuideFilterToModels(models, req.GuideAllowed)
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), "opencode")
	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, req.Now, effProfile)
	requestedTrim := strings.TrimSpace(req.Requested)
	isAuto, _ := placement.ParseAutoRequest(requestedTrim, req.CostTier, req.IsAuto)

	if placement.ShouldUseStrictPin(requestedTrim, isAuto, req.StrictPin, req.AllowSpillover) {
		if m, ok := matchOpenCodeModelInCatalog(models, requestedTrim); ok {
			if m.Disabled || !guidePermits(req.GuideAllowed, m.ModelEnum, m.Label, m.ModelEnum) {
				return CascadeDecision{}, fmt.Errorf("%w: pinned OpenCode model %q is disabled or ineligible", errNoGuideModel, requestedTrim)
			}
			return openCodeDecisionFromModel(eval, m, m.ModelEnum, "pinned", false, false, "", ""), nil
		}
		return CascadeDecision{}, fmt.Errorf("model %q not found in live OpenCode catalog", requestedTrim)
	}

	if !isAuto && !IsLiteCascadeQuery(requestedTrim) && IsOpenCodeModelID(requestedTrim) {
		if m, ok := matchOpenCodeModelInCatalog(models, requestedTrim); ok && isCodexModelHealthy(eval, m, false) &&
			guidePermits(req.GuideAllowed, m.ModelEnum, m.Label, m.ModelEnum) {
			avoid := makeHostAvoidCheckpointSet(req.AvoidCheckpoints, InferOpenCodeCheckpoint)
			if !openCodeCheckpointBlocked(avoid, m) {
				return openCodeDecisionFromModel(eval, m, m.ModelEnum, "primary", false, false, "", ""), nil
			}
		}
	}

	targetTier := inferOpenCodeTargetTier(requestedTrim, req)
	best, ok := selectOpenCodeModelForTier(eval, models, targetTier, req.AvoidCheckpoints)
	if !ok {
		return CascadeDecision{}, fmt.Errorf("no eligible live OpenCode model found for %q (tier=%s)", req.Requested, targetTier)
	}

	cascaded := !strings.EqualFold(strings.TrimSpace(best.ModelEnum), requestedTrim)
	note := ""
	if !isAuto && !IsLiteCascadeQuery(requestedTrim) && IsOpenCodeModelID(requestedTrim) && cascaded {
		note = fmt.Sprintf("OpenCode spillover (%s) -> %s", requestedTrim, best.ModelEnum)
	}
	op := "opencode_host_tier"
	if !cascaded {
		op = "primary"
	}
	dec := openCodeDecisionFromModel(eval, best, best.ModelEnum, op, cascaded, false, "", note)
	if req.WarmLease && eval.cong.IsDegraded(req.CurrentEnum, req.CurrentLabel) {
		return dec, nil
	}
	stuck := applyMidLeaseStickiness(eval, req, cascadeProfile{
		name:         "opencode-" + targetTier,
		primaryEnum:  best.ModelEnum,
		primaryAlias: best.ModelEnum,
		hardFloorPct: HardQuotaFloorPctForFamily(dec.Family),
		hardFloorSet: true,
		isAnthropic:  placement.Is3PQuotaFamily(dec.Family),
	}, dec)
	if stuck.Operator == "sticky_keep" {
		if cp := InferOpenCodeCheckpoint(stuck.Resolved.Label, stuck.Resolved.Enum, stuck.Alias); cp != "" {
			stuck.Checkpoint = cp
		}
		if fam := openCodeModelFamily(stuck.Resolved.Label, stuck.Resolved.Enum, stuck.Alias); fam != "" && (stuck.Family == "" || stuck.Family == "other") {
			stuck.Family = fam
		}
	}
	return stuck, nil
}

func nextOpenCodeOfflineLadderTarget(currentEnum, currentLabel, currentRequested string, ladder []string) (alias, enum, label, family string, ok bool) {
	return nextOpenCodeOfflineLadderTargetWithGuide(currentEnum, currentLabel, currentRequested, ladder, nil)
}

func nextOpenCodeOfflineLadderTargetWithGuide(currentEnum, currentLabel, currentRequested string, ladder []string, guideAllowed func(enum, label, alias string) bool) (alias, enum, label, family string, ok bool) {
	explicitLadder := len(ladder) > 0 && !isDefaultEscalationLadder(ladder)
	if !explicitLadder {
		ladder = DefaultOpenCodeEscalationLadder
	}
	curRank, _ := InferOpenCodeModelRank(currentLabel, currentEnum, currentRequested)
	if curRank == 0 {
		curRank = InferModelCostRank(currentLabel, currentEnum, currentRequested)
	}
	curID := nonEmpty(currentEnum, nonEmpty(currentRequested, currentLabel))
	for i, rung := range ladder {
		if strings.EqualFold(strings.TrimSpace(rung), strings.TrimSpace(curID)) ||
			strings.EqualFold(strings.TrimSpace(rung), strings.TrimSpace(currentRequested)) {
			for _, nr := range ladder[i+1:] {
				r := strings.TrimSpace(nr)
				if r == "" || !guidePermits(guideAllowed, r, r, r) {
					continue
				}
				return r, r, r, openCodeModelFamily(r, r, r), true
			}
			return "", "", "", "", false
		}
	}
	for _, nr := range ladder {
		r := strings.TrimSpace(nr)
		if r == "" || !guidePermits(guideAllowed, r, r, r) {
			continue
		}
		if rk, known := InferOpenCodeModelRank(r, r, r); (known && rk > curRank) || (!known && !strings.EqualFold(r, curID)) {
			return r, r, r, openCodeModelFamily(r, r, r), true
		}
	}
	return "", "", "", "", false
}

func selectNextOpenCodeVerticalRung(req VerticalEscalationRequest) (alias, enum, label, family, note string, fallbackFrom3P, ok bool) {
	if req.ModelsExplicit && len(req.Models) == 0 {
		return "", "", "", "", "", false, false
	}
	req.Models = applyGuideFilterToModels(req.Models, req.GuideAllowed)
	curEnum := strings.TrimSpace(req.CurrentEnum)
	curLabel := strings.TrimSpace(req.CurrentLabel)
	curReq := strings.TrimSpace(req.CurrentRequested)
	curRank, known := InferOpenCodeModelRank(curLabel, curEnum, curReq)
	if !known {
		curRank = InferModelCostRank(curLabel, curEnum, curReq)
	}
	maxRank := 4
	if req.MaxRank > 0 && req.MaxRank < maxRank {
		maxRank = req.MaxRank
	}

	if len(req.CustomLadder) > 0 && !isDefaultEscalationLadder(req.CustomLadder) {
		if len(req.Models) == 0 {
			al, en, lb, fam, found := nextOpenCodeOfflineLadderTargetWithGuide(curEnum, curLabel, curReq, req.CustomLadder, req.GuideAllowed)
			if !found {
				return "", "", "", "", "", false, false
			}
			rk, rkKnown := InferOpenCodeModelRank(lb, en, al)
			if !rkKnown {
				rk = InferModelCostRank(lb, en, al)
			}
			if rk > maxRank {
				return "", "", "", "", "", false, false
			}
			return al, en, lb, fam, "opencode vertical escalation -> " + en, false, true
		}
		eval := buildCascadeEvalContextWithProfile(req.Models, req.Buckets, req.Congestion, time.Time{}, nonEmpty(strings.TrimSpace(req.ModelProfile), "opencode"))
		avoid := makeHostAvoidCheckpointSet(req.AvoidCheckpoints, InferOpenCodeCheckpoint)
		startIdx := 0
		matchedCur := false
		for i, rung := range req.CustomLadder {
			r := strings.TrimSpace(rung)
			if r == "" {
				continue
			}
			if strings.EqualFold(r, curEnum) || strings.EqualFold(r, curReq) || strings.EqualFold(r, curLabel) {
				startIdx = i + 1
				matchedCur = true
				break
			}
			if cm, cmOK := matchOpenCodeModelInCatalog(req.Models, r); cmOK && curEnum != "" && strings.EqualFold(cm.ModelEnum, curEnum) {
				startIdx = i + 1
				matchedCur = true
				break
			}
		}
		for _, pass := range placement.DefaultTierPasses {
			for _, raw := range req.CustomLadder[startIdx:] {
				rung := strings.TrimSpace(raw)
				if rung == "" {
					continue
				}
				m, found := matchOpenCodeModelInCatalog(req.Models, rung)
				if !found {
					continue
				}
				if curEnum != "" && strings.EqualFold(m.ModelEnum, curEnum) {
					continue
				}
				rk := inferOpenCodeModelRank(m)
				if (!matchedCur && rk <= curRank) || rk > maxRank {
					continue
				}
				if !isCodexModelHealthy(eval, m, !pass.DisallowDegraded) || !guidePermits(req.GuideAllowed, m.ModelEnum, m.Label, m.ModelEnum) {
					continue
				}
				if pass.RespectAvoid && openCodeCheckpointBlocked(avoid, m) {
					continue
				}
				fam := openCodeModelFamily(m.Label, m.ModelEnum, m.ModelEnum)
				return m.ModelEnum, m.ModelEnum, nonEmpty(m.Label, m.ModelEnum), fam,
					fmt.Sprintf("opencode vertical escalation -> %s", m.ModelEnum), false, true
			}
		}
		return "", "", "", "", "", false, false
	}

	if curRank >= maxRank {
		return "", "", "", "", "", false, false
	}

	if len(req.Models) == 0 {
		al, en, lb, fam, found := nextOpenCodeOfflineLadderTargetWithGuide(curEnum, curLabel, curReq, nil, req.GuideAllowed)
		if !found {
			return "", "", "", "", "", false, false
		}
		rk, rkKnown := InferOpenCodeModelRank(lb, en, al)
		if !rkKnown {
			rk = InferModelCostRank(lb, en, al)
		}
		if rk > maxRank {
			return "", "", "", "", "", false, false
		}
		return al, en, lb, fam, "opencode vertical escalation -> " + en, false, true
	}

	eval := buildCascadeEvalContextWithProfile(req.Models, req.Buckets, req.Congestion, time.Time{}, nonEmpty(strings.TrimSpace(req.ModelProfile), "opencode"))
	avoid := makeHostAvoidCheckpointSet(req.AvoidCheckpoints, InferOpenCodeCheckpoint)
	cands := buildOpenCodeCandidates(eval, req.Models, curEnum, avoid)
	if picked, r, _, found := placement.SelectVertical(cands, curRank, maxRank, false, nil); found {
		best := req.Models[picked.Index]
		fam := openCodeModelFamily(best.Label, best.ModelEnum, best.ModelEnum)
		return best.ModelEnum, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), fam,
			fmt.Sprintf("opencode vertical escalation R%d->R%d -> %s", curRank, r, best.ModelEnum), false, true
	}
	return "", "", "", "", "", false, false
}

func selectNextOpenCodeAnnealRung(req AnnealingRequest, models []lsclient.ModelInfo) (alias, enum, label, family, note string, ok bool) {
	if req.ModelsExplicit && len(models) == 0 {
		return "", "", "", "", "", false
	}
	models = applyGuideFilterToModels(models, req.GuideAllowed)
	curEnum := strings.TrimSpace(req.CurrentEnum)
	curLabel := strings.TrimSpace(req.CurrentLabel)
	curRank, known := InferOpenCodeModelRank(curLabel, curEnum, "")
	if !known {
		curRank = InferModelCostRank(curLabel, curEnum, "")
	}
	if curRank <= 1 {
		return "", "", "", "", "", false
	}
	curDisplay := nonEmpty(nonEmpty(curLabel, curEnum), nonEmpty(req.InitialModel, "current"))
	effQC := EffectiveQuotaClass(req.QuotaClass, req.Role)
	targetRanks, minRank := placement.AnnealTargetRanks(curRank, req.TaskCostTier, effQC, req.ReadOnly, req.AllowLiteFloor)
	if len(targetRanks) == 0 {
		return "", "", "", "", "", false
	}

	if len(models) == 0 {
		for i := len(DefaultOpenCodeEscalationLadder) - 1; i >= 0; i-- {
			cand := DefaultOpenCodeEscalationLadder[i]
			rk, _ := InferOpenCodeModelRank(cand, cand, cand)
			if rk < curRank && rk >= minRank && !strings.EqualFold(cand, curEnum) && guidePermits(req.GuideAllowed, cand, cand, cand) {
				fam := openCodeModelFamily(cand, cand, cand)
				return cand, cand, cand, fam, fmt.Sprintf("opencode top-down anneal R%d->R%d (%s -> %s)", curRank, rk, curDisplay, cand), true
			}
		}
		return "", "", "", "", "", false
	}

	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, time.Time{}, nonEmpty(strings.TrimSpace(req.ModelProfile), "opencode"))
	cands := buildOpenCodeCandidates(eval, models, curEnum, nil)
	if picked, r, found := placement.SelectAnneal(cands, curRank, req.TaskCostTier, effQC, req.ReadOnly, req.AllowLiteFloor, nil); found {
		best := models[picked.Index]
		fam := openCodeModelFamily(best.Label, best.ModelEnum, best.ModelEnum)
		return best.ModelEnum, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), fam,
			fmt.Sprintf("opencode top-down anneal R%d->R%d (%s -> %s)", curRank, r, curDisplay, best.ModelEnum), true
	}
	return "", "", "", "", "", false
}
