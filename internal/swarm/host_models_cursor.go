package swarm

import (
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/codexmodel"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/internal/hostw5"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

// DefaultCursorEscalationLadder defines the offline cost-optimal progression
// for Cursor agent sessions from Composer 2 Fast up to Claude Opus Max.
var DefaultCursorEscalationLadder = []string{
	"composer-2-fast",
	"gemini-3-flash",
	"claude-4.6-sonnet",
	"claude-4.6-opus-max",
}

func hasNonCursorInternalMarker(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return false
	}
	hasAGO := hasAntigravityModelMarker(trimmed) || IsOpenCodeModelID(trimmed)
	hasModelUpper := strings.Contains(strings.ToUpper(trimmed), "MODEL_")
	_, _, _, _, isAGCanon := CanonicalModelSpec(trimmed)
	if res, err := hostw5.TryAppHasNonCursorInternalMarker(true, hasAGO, hasModelUpper, isAGCanon); err == nil {
		return res
	}
	return hasAGO || hasModelUpper || isAGCanon
}

func isCursorAutoModelInfo(m lsclient.ModelInfo) bool {
	res, err := HostMarkerCursorAuto(HostMarkerCursorAutoInput{
		Text:  faritext.Keyword(m.ModelEnum),
		Label: faritext.Keyword(m.Label),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// IsCursorModelID reports whether s identifies a uniquely-Cursor model slug
// (e.g. composer-*, claude-*, gemini-* without Antigravity markers or slash-prefixed
// OpenCode provider/model slugs). Bare "auto" and Codex/OpenAI "gpt-*" IDs return
// false unless disambiguated by ModelProfile=="cursor" in IsCursorModelCatalog.
func IsCursorModelID(s string) bool {
	trimmed := strings.TrimSpace(s)
	low := strings.ToLower(trimmed)
	hasSlash := strings.Contains(trimmed, "/")
	isAuto := strings.EqualFold(trimmed, "auto") || strings.HasPrefix(low, "auto:")
	var hasNonCursor, isCodex bool
	var tokComposer, tokClaude, tokSonnet, tokOpus, tokHaiku bool
	if trimmed != "" && !hasSlash && !isAuto {
		hasNonCursor = hasNonCursorInternalMarker(trimmed)
		isCodex = IsCodexModelID(trimmed)
		if !hasNonCursor && !isCodex {
			tok := tokenizeModelText(low)
			tokComposer, tokClaude = tok["composer"], tok["claude"]
			tokSonnet, tokOpus, tokHaiku = tok["sonnet"], tok["opus"], tok["haiku"]
		}
	}
	if len(low) <= 256 && utf8.ValidString(low) {
		if res, err := hostw5.TryAppIsCursorModelId(trimmed != "", hasSlash, isAuto, hasNonCursor, isCodex, low, tokComposer, tokClaude, tokSonnet, tokOpus, tokHaiku); err == nil {
			return res
		}
	}
	if trimmed == "" || hasSlash || isAuto || hasNonCursor || isCodex {
		return false
	}
	if strings.HasPrefix(low, "composer-") || low == "composer" || strings.HasPrefix(low, "claude-") || strings.HasPrefix(low, "gemini-") {
		return true
	}
	return tokComposer || (tokClaude && (tokSonnet || tokOpus || tokHaiku))
}

// IsCursorModelCatalog reports whether models belongs to a Cursor catalog,
// using profile ("cursor") to disambiguate gpt-*-only or "auto"-only enterprise
// Cursor catalogs cleanly from Codex, Claude, OpenCode, or Antigravity catalogs.
func IsCursorModelCatalog(models []lsclient.ModelInfo, profile string) bool {
	if len(models) == 0 {
		return false
	}
	prof := strings.ToLower(strings.TrimSpace(profile))
	if prof != "" && prof != "cursor" {
		return false
	}
	hasUniqueCursor := false
	hasCodexOrAuto := false
	for _, m := range models {
		if strings.Contains(strings.TrimSpace(m.ModelEnum), "/") ||
			hasNonCursorInternalMarker(m.ModelEnum) || hasNonCursorInternalMarker(m.Label) {
			return false
		}
		for _, hint := range m.AliasHints {
			if hasNonCursorInternalMarker(hint) {
				return false
			}
		}
		if IsCursorModelID(m.ModelEnum) || IsCursorModelID(m.Label) ||
			slices.ContainsFunc(m.AliasHints, IsCursorModelID) {
			hasUniqueCursor = true
		}
		if IsCodexModelID(m.ModelEnum) || IsCodexModelID(m.Label) ||
			slices.ContainsFunc(m.AliasHints, IsCodexModelID) || isCursorAutoModelInfo(m) {
			hasCodexOrAuto = true
		}
	}
	if len(prof) <= 32 && utf8.ValidString(prof) {
		if ok, err := hostw5.TryAppEvalHostCatalogMatch(prof, "cursor", len(models) > 0, hasUniqueCursor, hasCodexOrAuto, false); err == nil {
			return ok
		}
	}
	if prof == "cursor" {
		return hasUniqueCursor || hasCodexOrAuto
	}
	return hasUniqueCursor
}

// InferCursorModelRank maps a Cursor model label/enum/query to a 1..4 cost rank.
func InferCursorModelRank(label, enum, requested string) (int, bool) {
	if hasNonCursorInternalMarker(label) || hasNonCursorInternalMarker(enum) || hasNonCursorInternalMarker(requested) {
		return 0, false
	}
	if !IsCursorModelID(label) && !IsCursorModelID(enum) && !IsCursorModelID(requested) {
		return 0, false
	}
	combined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	tok := tokenizeModelText(combined)
	id := strings.ToLower(strings.TrimSpace(nonEmpty(enum, requested)))
	if len(id) <= 256 && utf8.ValidString(id) {
		if res, err := hostw5.TryAppInferCursorRank(true, toHostW5ModelTokens(tok), id); err == nil {
			return int(res.Rank), res.Ok
		}
	}
	switch {
	case tok["max"] || tok["xhigh"] || tok["ultra"]:
		return 4, true
	case tok["opus"]:
		if tok["low"] {
			return 2, true
		}
		return 4, true
	case tok["fast"] || tok["mini"] || tok["nano"] || tok["lite"] || tok["haiku"]:
		return 1, true
	case tok["flash"]:
		return 2, true
	case tok["composer"]:
		if tok["high"] {
			return 3, true
		}
		return 2, true
	case tok["sonnet"] || tok["pro"]:
		return 3, true
	default:
		// This adapter also sees Gemini catalog IDs on mixed hosts. Honor
		// the explicit low effort suffix just as the generic ranker does.
		if strings.HasPrefix(id, "gemini-4-") && strings.HasSuffix(id, "-low") {
			return 2, true
		}
		return 3, true
	}
}

// InferCursorCheckpoint returns a canonical checkpoint identifier for Cursor models.
func InferCursorCheckpoint(label, enum, requested string) string {
	if hasNonCursorInternalMarker(label) || hasNonCursorInternalMarker(enum) || hasNonCursorInternalMarker(requested) {
		return ""
	}
	if !IsCursorModelID(label) && !IsCursorModelID(enum) && !IsCursorModelID(requested) {
		return ""
	}
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	tok := tokenizeModelText(joined)
	if len(joined) <= 512 && utf8.ValidString(joined) {
		if cp, err := hostw5.TryAppInferCursorCkptSlug(joined, toHostW5ModelTokens(tok)); err == nil && cp != "" {
			return cp
		}
	}
	if tok["composer"] || strings.Contains(joined, "composer") {
		ver := parseModelVersion(joined)
		if ver.found && (ver.major >= 2 || (ver.major == 1 && ver.minor > 0)) {
			return "composer-" + formatModelVersion(ver)
		}
		return "composer"
	}
	if anth := inferAnthropicCheckpointSlug(joined, tok); anth != "" {
		return anth
	}
	if g := inferGeminiCheckpointSlugFallback(joined, tok["gemini"]); g != "" {
		return g
	}
	return "cursor"
}

// CursorModelRoleTag returns a concise cost/role annotation for Cursor catalog models.
func CursorModelRoleTag(m lsclient.ModelInfo) (string, bool) {
	if hasNonCursorInternalMarker(m.ModelEnum) || hasNonCursorInternalMarker(m.Label) {
		return "", false
	}
	if isCursorAutoModelInfo(m) {
		return "auto · cursor router", true
	}
	if !IsCursorModelID(m.ModelEnum) && !IsCursorModelID(m.Label) {
		return "", false
	}
	rank, ok := InferCursorModelRank(m.Label, m.ModelEnum, "")
	if !ok {
		rank = 3
	}
	fb := CostTierFromRank(rank)
	if len(fb) <= 32 && utf8.ValidString(fb) {
		if res, err := hostw5.TryAppCursorRoleTag(false, false, true, true, int64(rank), fb); err == nil {
			return res.Tag, res.Ok
		}
	}
	switch rank {
	case 1:
		return "trivial · cursor fast", true
	case 2:
		return "standard · cursor", true
	case 3:
		return "complex · cursor", true
	case 4:
		return "critical · cursor", true
	default:
		return fb, true
	}
}

func inferCursorModelRankForRef(label, enum, requested string) int {
	if rk, ok := InferCursorModelRank(label, enum, requested); ok {
		return rk
	}
	return InferModelCostRank(label, enum, requested)
}

func inferCursorModelRank(m lsclient.ModelInfo) int {
	return inferCursorModelRankForRef(m.Label, m.ModelEnum, "")
}

func cursorCapabilityAffinity(m lsclient.ModelInfo) int {
	s := strings.ToLower(strings.TrimSpace(m.ModelEnum + " " + m.Label))
	isCodex := IsCodexModelID(s)
	if len(s) <= 512 && utf8.ValidString(s) {
		if sc, err := hostw5.TryAppCursorCapabilityAffinity(s, isCodex, m.IsDefault); err == nil {
			return int(sc)
		}
	}
	ver := parseModelVersion(s)
	vb := modelVersionBonus(ver)
	score := 0
	switch {
	case strings.Contains(s, "opus"):
		score = 850000 + vb
		if containsAny(s, "max", "xhigh") {
			score += 6
		}
	case strings.Contains(s, "sonnet"):
		score = 800000 + vb
	case strings.Contains(s, "gemini"):
		switch {
		case containsAny(s, "flash-lite", "flash lite"):
			score = 580000 + vb
		case strings.Contains(s, "flash"):
			score = 750000 + vb
		case strings.Contains(s, "pro"):
			score = 680000 + vb
		default:
			score = 660000 + vb
		}
	case strings.Contains(s, "composer"):
		if strings.Contains(s, "fast") {
			score = 720000 + vb
		} else {
			score = 640000 + vb
		}
	case strings.Contains(s, "haiku"):
		score = 600000 + vb
	case isCodex:
		switch {
		case strings.Contains(s, "gpt-oss"):
			score = 450000
		case containsAny(s, "mini", "nano", "luna", "spark"):
			score = 400000 + vb
		case strings.Contains(s, "gpt"):
			if containsAny(s, "codex", "sol", "terra") && !containsAny(s, "max", "astra", "pro") {
				score = 600000 + vb
			} else {
				score = 650000 + vb
			}
		case hasOSeriesToken(s) && ver.found:
			score = 480000 + vb
		default:
			score = 450000 + vb
		}
	default:
		score = vb
	}
	if m.IsDefault {
		score += 5
	}
	return score
}

func matchCursorModelInCatalog(models []lsclient.ModelInfo, query string) (lsclient.ModelInfo, bool) {
	return matchHostModelInCatalog(models, query, stripCodexEffortSuffix, func(m lsclient.ModelInfo, cand string) bool {
		return !isCursorAutoModelInfo(m) && (IsCursorModelID(cand) || IsCodexModelID(cand))
	})
}

func inferCursorTargetTier(requestedTrim string, req CascadeRequest) string {
	canonicalRank, hostRank := 0, 0
	if _, _, _, cRank, ok := CanonicalModelSpec(requestedTrim); ok {
		canonicalRank = cRank
	}
	if IsCursorModelID(requestedTrim) || IsCodexModelID(requestedTrim) {
		hostRank = inferCursorModelRankForRef(requestedTrim, requestedTrim, requestedTrim)
	}
	return placement.InferTargetTier(placement.TargetTierRequest{
		Requested:           requestedTrim,
		CostTier:            req.CostTier,
		Role:                req.Role,
		QuotaClass:          EffectiveQuotaClass(req.QuotaClass, req.Role),
		WorkerWidth:         req.WorkerWidth,
		AllowWidthDowngrade: !req.NoWidthDowngrade,
		CanonicalRank:       canonicalRank,
		HostModelRank:       hostRank,
	})
}

func cursorExtraCmp(models []lsclient.ModelInfo) func(a, b placement.ModelCandidate) int {
	return func(a, b placement.ModelCandidate) int {
		ma, mb := models[a.Index], models[b.Index]
		if IsCodexModelID(ma.ModelEnum) && IsCodexModelID(mb.ModelEnum) {
			return codexmodel.Compare(ma, mb)
		}
		return 0
	}
}

func buildCursorCandidates(eval *cascadeEvalContext, models []lsclient.ModelInfo, excludeEnum string, avoid map[string]bool) []placement.ModelCandidate {
	var avoidFn func(lsclient.ModelInfo) bool
	if len(avoid) > 0 {
		avoidFn = func(m lsclient.ModelInfo) bool { return avoid[InferModelCheckpoint(m.Label, m.ModelEnum, "")] }
	}
	return buildHostCandidates(eval, models, hostCandidateSpec{
		rankFn:     inferCursorModelRank,
		affinityFn: cursorCapabilityAffinity,
		avoidFn:    avoidFn,
		skipFn:     isCursorAutoModelInfo,
		exclude:    excludeEnum,
	})
}

func selectCursorModelForTier(eval *cascadeEvalContext, models []lsclient.ModelInfo, tier string, avoidCheckpoints []string) (lsclient.ModelInfo, bool) {
	avoid := makeAvoidCheckpointSet(avoidCheckpoints)
	cands := buildCursorCandidates(eval, models, "", avoid)
	best, ok := placement.SelectForTier(cands, tier, cursorExtraCmp(models))
	if !ok {
		return lsclient.ModelInfo{}, false
	}
	return models[best.Index], true
}

func resolveCursorCascade(models []lsclient.ModelInfo, req CascadeRequest) (CascadeDecision, error) {
	if req.ModelsExplicit && len(models) == 0 {
		return CascadeDecision{}, fmt.Errorf("%w: no eligible live Cursor model in explicit catalog for %q", errNoGuideModel, req.Requested)
	}
	models = applyGuideFilterToModels(models, req.GuideAllowed)
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), "cursor")
	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, req.Now, effProfile)
	requestedTrim := strings.TrimSpace(req.Requested)
	isAuto, _ := placement.ParseAutoRequest(requestedTrim, req.CostTier, req.IsAuto)

	concrete := make([]lsclient.ModelInfo, 0, len(models))
	var autoModels []lsclient.ModelInfo
	for _, m := range models {
		if isCursorAutoModelInfo(m) {
			autoModels = append(autoModels, m)
			continue
		}
		concrete = append(concrete, m)
	}

	if placement.ShouldUseStrictPin(requestedTrim, isAuto, req.StrictPin, req.AllowSpillover) {
		if m, ok := matchCursorModelInCatalog(models, requestedTrim); ok {
			if m.Disabled || !guidePermits(req.GuideAllowed, m.ModelEnum, m.Label, m.ModelEnum) {
				return CascadeDecision{}, fmt.Errorf("%w: pinned Cursor model %q is disabled or ineligible", errNoGuideModel, requestedTrim)
			}
			return decisionFromModel(eval, m, m.ModelEnum, "pinned", false, false, "", ""), nil
		}
		return CascadeDecision{}, fmt.Errorf("model %q not found in live Cursor catalog", requestedTrim)
	}

	if !isAuto && !IsLiteCascadeQuery(requestedTrim) && (IsCursorModelID(requestedTrim) || IsCodexModelID(requestedTrim)) {
		if m, ok := matchCursorModelInCatalog(concrete, requestedTrim); ok && isCodexModelHealthy(eval, m, false) &&
			guidePermits(req.GuideAllowed, m.ModelEnum, m.Label, m.ModelEnum) {
			avoid := makeAvoidCheckpointSet(req.AvoidCheckpoints)
			if len(avoid) == 0 || !avoid[InferModelCheckpoint(m.Label, m.ModelEnum, "")] {
				return decisionFromModel(eval, m, m.ModelEnum, "primary", false, false, "", ""), nil
			}
		}
	}

	targetTier := inferCursorTargetTier(requestedTrim, req)
	if best, ok := selectCursorModelForTier(eval, concrete, targetTier, req.AvoidCheckpoints); ok {
		cascaded := !strings.EqualFold(strings.TrimSpace(best.ModelEnum), requestedTrim)
		note := ""
		if !isAuto && !IsLiteCascadeQuery(requestedTrim) && (IsCursorModelID(requestedTrim) || IsCodexModelID(requestedTrim)) && cascaded {
			note = fmt.Sprintf("Cursor spillover (%s) -> %s", requestedTrim, best.ModelEnum)
		}
		op := "cursor_host_tier"
		if !cascaded {
			op = "primary"
		}
		dec := decisionFromModel(eval, best, best.ModelEnum, op, cascaded, false, "", note)
		if req.WarmLease && eval.cong.IsDegraded(req.CurrentEnum, req.CurrentLabel) {
			return dec, nil
		}
		return applyMidLeaseStickiness(eval, req, cascadeProfile{
			name:         "cursor-" + targetTier,
			primaryEnum:  best.ModelEnum,
			primaryAlias: best.ModelEnum,
			hardFloorPct: HardQuotaFloorPctForFamily(dec.Family),
			hardFloorSet: true,
			isAnthropic:  placement.Is3PQuotaFamily(dec.Family),
		}, dec), nil
	}

	for _, disallowDeg := range []bool{true, false} {
		for _, m := range autoModels {
			if isCodexModelHealthy(eval, m, !disallowDeg) && guidePermits(req.GuideAllowed, m.ModelEnum, m.Label, m.ModelEnum) {
				dec := decisionFromModel(eval, m, m.ModelEnum, "cursor_auto_fallback", true, false, "",
					"Cursor fallback -> auto (no enabled concrete models)")
				dec.Family = "auto"
				return dec, nil
			}
		}
	}
	return CascadeDecision{}, fmt.Errorf("no eligible live Cursor model found for %q (tier=%s)", req.Requested, targetTier)
}

func nextCursorOfflineLadderTarget(currentEnum, currentLabel, currentRequested string, ladder []string) (alias, enum, label, family string, ok bool) {
	return nextCursorOfflineLadderTargetWithGuide(currentEnum, currentLabel, currentRequested, ladder, nil)
}

func nextCursorOfflineLadderTargetWithGuide(currentEnum, currentLabel, currentRequested string, ladder []string, guideAllowed func(enum, label, alias string) bool) (alias, enum, label, family string, ok bool) {
	if len(ladder) == 0 || isDefaultEscalationLadder(ladder) {
		ladder = DefaultCursorEscalationLadder
	}
	curRank := inferCursorModelRankForRef(currentLabel, currentEnum, currentRequested)
	curID := nonEmpty(currentEnum, nonEmpty(currentRequested, currentLabel))
	for i, rung := range ladder {
		if strings.EqualFold(strings.TrimSpace(rung), strings.TrimSpace(curID)) ||
			strings.EqualFold(strings.TrimSpace(rung), strings.TrimSpace(currentRequested)) {
			for _, nr := range ladder[i+1:] {
				if r := strings.TrimSpace(nr); r != "" && guidePermits(guideAllowed, r, r, r) {
					return r, r, r, inferModelFamily(r, r, r), true
				}
			}
			return "", "", "", "", false
		}
	}
	for _, nr := range ladder {
		r := strings.TrimSpace(nr)
		if r == "" || !guidePermits(guideAllowed, r, r, r) {
			continue
		}
		if inferCursorModelRankForRef(r, r, r) > curRank && !strings.EqualFold(r, curID) {
			return r, r, r, inferModelFamily(r, r, r), true
		}
	}
	return "", "", "", "", false
}

func selectNextCursorVerticalRung(req VerticalEscalationRequest) (alias, enum, label, family, note string, fallbackFrom3P, ok bool) {
	if req.ModelsExplicit && len(req.Models) == 0 {
		return "", "", "", "", "", false, false
	}
	req.Models = applyGuideFilterToModels(req.Models, req.GuideAllowed)
	curEnum := strings.TrimSpace(req.CurrentEnum)
	curLabel := strings.TrimSpace(req.CurrentLabel)
	curReq := strings.TrimSpace(req.CurrentRequested)
	curRank := inferCursorModelRankForRef(curLabel, curEnum, curReq)
	maxRank := 4
	if req.MaxRank > 0 && req.MaxRank < maxRank {
		maxRank = req.MaxRank
	}
	if curRank >= maxRank {
		return "", "", "", "", "", false, false
	}

	if len(req.Models) == 0 {
		al, en, lb, fam, found := nextCursorOfflineLadderTargetWithGuide(curEnum, curLabel, curReq, req.CustomLadder, req.GuideAllowed)
		if !found || inferCursorModelRankForRef(lb, en, al) > maxRank {
			return "", "", "", "", "", false, false
		}
		return al, en, lb, fam, "cursor vertical escalation -> " + en, false, true
	}

	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), nonEmpty(bucketsModelProfile(req.Buckets), "cursor"))
	eval := buildCascadeEvalContextWithProfile(req.Models, req.Buckets, req.Congestion, time.Time{}, effProfile)
	avoid := makeAvoidCheckpointSet(req.AvoidCheckpoints)
	cands := buildCursorCandidates(eval, req.Models, curEnum, avoid)
	if picked, r, _, found := placement.SelectVertical(cands, curRank, maxRank, false, cursorExtraCmp(req.Models)); found {
		best := req.Models[picked.Index]
		fam := AutoEnrollModel(best).family
		return best.ModelEnum, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), fam,
			fmt.Sprintf("cursor vertical escalation R%d->R%d -> %s", curRank, r, best.ModelEnum), false, true
	}
	return "", "", "", "", "", false, false
}

func selectNextCursorAnnealRung(req AnnealingRequest, models []lsclient.ModelInfo) (alias, enum, label, family, note string, ok bool) {
	if req.ModelsExplicit && len(models) == 0 {
		return "", "", "", "", "", false
	}
	models = applyGuideFilterToModels(models, req.GuideAllowed)
	curEnum := strings.TrimSpace(req.CurrentEnum)
	curLabel := strings.TrimSpace(req.CurrentLabel)
	curRank := inferCursorModelRankForRef(curLabel, curEnum, "")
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
		for i := len(DefaultCursorEscalationLadder) - 1; i >= 0; i-- {
			cand := DefaultCursorEscalationLadder[i]
			rk := inferCursorModelRankForRef(cand, cand, cand)
			if rk < curRank && rk >= minRank && !strings.EqualFold(cand, curEnum) && guidePermits(req.GuideAllowed, cand, cand, cand) {
				fam := inferModelFamily(cand, cand, cand)
				return cand, cand, cand, fam, fmt.Sprintf("cursor top-down anneal R%d->R%d (%s -> %s)", curRank, rk, curDisplay, cand), true
			}
		}
		return "", "", "", "", "", false
	}

	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), nonEmpty(bucketsModelProfile(req.Buckets), "cursor"))
	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, time.Time{}, effProfile)
	cands := buildCursorCandidates(eval, models, curEnum, nil)
	if picked, r, found := placement.SelectAnneal(cands, curRank, req.TaskCostTier, effQC, req.ReadOnly, req.AllowLiteFloor, cursorExtraCmp(models)); found {
		best := models[picked.Index]
		fam := AutoEnrollModel(best).family
		return best.ModelEnum, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), fam,
			fmt.Sprintf("cursor top-down anneal R%d->R%d (%s -> %s)", curRank, r, curDisplay, best.ModelEnum), true
	}
	return "", "", "", "", "", false
}
