package swarm

import (
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/internal/hostw5"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

func toHostW5ModelTokens(tok map[string]bool) hostw5.F5ModelTokensIn {
	return hostw5.F5ModelTokensIn{
		Haiku:    tok["haiku"],
		Sonnet:   tok["sonnet"],
		Opus:     tok["opus"],
		Low:      tok["low"],
		High:     tok["high"],
		Xhigh:    tok["xhigh"],
		MaxTok:   tok["max"],
		Mini:     tok["mini"],
		Nano:     tok["nano"],
		Lite:     tok["lite"],
		Fast:     tok["fast"],
		Flash:    tok["flash"],
		Ultra:    tok["ultra"],
		Small:    tok["small"],
		Pro:      tok["pro"],
		Composer: tok["composer"],
		Gemini:   tok["gemini"],
	}
}

// DefaultClaudeEscalationLadder defines the offline cost-optimal progression
// for Claude Code CLI / Desktop sessions.
var DefaultClaudeEscalationLadder = []string{
	"haiku",
	"sonnet",
	"opus",
}

func stripClaudeEffortSuffix(query string) string {
	q := stripCodexEffortSuffix(query)
	if len(q) <= 256 && utf8.ValidString(q) {
		if res, err := hostw5.TryAppStripClaudeEffortSuffix(q); err == nil {
			return res
		}
	}
	low := strings.ToLower(q)
	for _, suf := range []string{"-low", "-medium", "-med", "-high", "-xhigh", "-max"} {
		if strings.HasSuffix(low, suf) && len(q) > len(suf) {
			return strings.TrimSpace(q[:len(q)-len(suf)])
		}
	}
	return q
}

func isBareClaudeCLIAlias(low string) bool {
	res, err := HostMarkerBareClaude(HostMarkerBareClaudeInput{Text: faritext.Exact(low)})
	return err == nil && res.Ruling == "grant" && res.Value
}

func hasNonClaudeModelMarker(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return false
	}
	hasExt := hasAntigravityModelMarker(trimmed) || IsOpenCodeModelID(trimmed) || IsCodexModelID(trimmed)
	low := strings.ToLower(trimmed)
	bareAlias := isBareClaudeCLIAlias(low)
	var isAGCanon bool
	if !bareAlias {
		_, _, _, _, isAGCanon = CanonicalModelSpec(trimmed)
	}
	if len(low) <= 512 && utf8.ValidString(low) {
		if res, err := hostw5.TryAppHasNonClaudeMarker(hasExt, bareAlias, isAGCanon, low); err == nil {
			return res
		}
	}
	if hasExt || (!bareAlias && isAGCanon) {
		return true
	}
	return containsAny(low, "gemini", "composer", "gpt-", "codex-", "o1-", "o3-", "o4-")
}

// IsClaudeModelID reports whether s identifies a Claude Code model slug or alias
// (haiku, sonnet, opus, sonnet[1m], opus[1m], or claude-*)
// without Antigravity MODEL_* markers, slash-prefixed OpenCode IDs, or non-Claude models.
func IsClaudeModelID(s string) bool {
	trimmed := strings.TrimSpace(s)
	low := strings.ToLower(trimmed)
	hasSlash := strings.Contains(trimmed, "/")
	isAuto := strings.EqualFold(trimmed, "auto") || strings.HasPrefix(low, "auto:")
	hasNonClaude := trimmed != "" && !hasSlash && !isAuto && hasNonClaudeModelMarker(trimmed)
	var tokHaiku, tokSonnet, tokOpus bool
	if trimmed != "" && !hasSlash && !isAuto && !hasNonClaude && !strings.HasPrefix(low, "claude-") {
		tok := tokenizeModelText(low)
		tokHaiku, tokSonnet, tokOpus = tok["haiku"], tok["sonnet"], tok["opus"]
	}
	if res, err := hostw5.TryAppIsClaudeModelId(trimmed != "", hasSlash, isAuto, hasNonClaude, strings.HasPrefix(low, "claude-"), tokHaiku, tokSonnet, tokOpus); err == nil {
		return res
	}
	if trimmed == "" || hasSlash || isAuto || hasNonClaude {
		return false
	}
	if strings.HasPrefix(low, "claude-") {
		return true
	}
	return tokHaiku || tokSonnet || tokOpus
}

// claudeAliasBase strips an effort suffix (`:high`, `@max`, `(medium)`) from a
// model query. Slash-form and MODEL_* ids are not Claude CLI aliases.
func claudeAliasBase(s string) string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || strings.Contains(trimmed, "/") || strings.ContainsAny(trimmed, " \t") || strings.Contains(strings.ToUpper(trimmed), "MODEL_") {
		return ""
	}
	low := strings.ToLower(trimmed)
	if idx := strings.IndexAny(low, ":@["); idx > 0 {
		low = strings.TrimSpace(low[:idx])
	}
	return low
}

// isUnscopedClaudeAliasToken reports a single-token Claude CLI alias that is
// not already a known cross-host ladder name. Hyphenated aliases such as
// opus-high stay on the host that owns that ladder.
func isUnscopedClaudeAliasToken(low string) bool {
	_, _, fam, _, canonOK := CanonicalModelSpec(low)
	hasNonAnth := canonOK && NormalizeProviderFamily(fam) != "anthropic"
	if len(low) <= 64 && utf8.ValidString(low) {
		if res, err := hostw5.TryAppIsUnscopedClaudeAlias(low, hasNonAnth); err == nil {
			return res
		}
	}
	if len(low) < 3 || len(low) > 32 {
		return false
	}
	for i, r := range low {
		if i == 0 {
			if r < 'a' || r > 'z' {
				return false
			}
			continue
		}
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') {
			return false
		}
	}
	if hasNonAnth {
		return false
	}
	switch low {
	case "haiku", "sonnet", "opus", "claude", "pro", "flash", "composer", "codex", "gemini", "gpt", "auto", "default", "inherit", "fast", "lite", "mini", "grok", "openai", "google", "cursor", "opencode":
		return false
	default:
		return true
	}
}

// IsClaudeHostNativeModel reports queries that belong on a Claude Code Comlink
// peer when the local catalog does not contain them: claude-* slugs and
// single-token aliases the CLI documents beyond the shared haiku/sonnet/opus
// ladder. Bare haiku, sonnet, and opus stay on the calling host's own ladder
// so an Antigravity or Cursor swarm is not pulled off its local Claude quota.
func IsClaudeHostNativeModel(s string) bool {
	low := claudeAliasBase(s)
	if low == "" {
		return false
	}
	if len(low) <= 64 && utf8.ValidString(low) {
		_, _, fam, _, canonOK := CanonicalModelSpec(low)
		hasNonAnth := canonOK && NormalizeProviderFamily(fam) != "anthropic"
		if res, err := hostw5.TryAppIsClaudeHostNative(low, hasNonAnth); err == nil {
			return res
		}
	}
	if strings.HasPrefix(low, "claude-") {
		return true
	}
	switch low {
	case "haiku", "sonnet", "opus", "claude", "sonnet[1m]", "opus[1m]":
		return false
	default:
		return isUnscopedClaudeAliasToken(low)
	}
}

// IsClaudeModelCatalog reports whether models represents a Claude Code model catalog.
func IsClaudeModelCatalog(models []lsclient.ModelInfo, profile string) bool {
	if len(models) == 0 {
		return false
	}
	prof := strings.ToLower(strings.TrimSpace(profile))
	if prof != "" && prof != "claude" {
		return false
	}
	hasClaude := false
	for _, m := range models {
		if hasNonClaudeModelMarker(m.ModelEnum) || hasNonClaudeModelMarker(m.Label) {
			return false
		}
		for _, hint := range m.AliasHints {
			if hasNonClaudeModelMarker(hint) {
				return false
			}
		}
		if IsClaudeModelID(m.ModelEnum) || IsClaudeModelID(m.Label) ||
			slices.ContainsFunc(m.AliasHints, IsClaudeModelID) {
			hasClaude = true
		}
	}
	if len(prof) <= 32 && utf8.ValidString(prof) {
		if ok, err := hostw5.TryAppEvalHostCatalogMatch(prof, "claude", len(models) > 0, hasClaude, false, true); err == nil {
			return ok
		}
	}
	if prof == "claude" {
		return hasClaude || len(models) > 0
	}
	return hasClaude
}

// InferClaudeModelRank maps a Claude model label/enum/query to a 1..4 cost rank.
func InferClaudeModelRank(label, enum, requested string) (int, bool) {
	if hasNonClaudeModelMarker(label) || hasNonClaudeModelMarker(enum) || hasNonClaudeModelMarker(requested) {
		return 0, false
	}
	if !IsClaudeModelID(label) && !IsClaudeModelID(enum) && !IsClaudeModelID(requested) {
		return 0, false
	}
	combined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	tok := tokenizeModelText(combined)
	if res, err := hostw5.TryAppInferClaudeRank(true, toHostW5ModelTokens(tok)); err == nil {
		return int(res.Rank), res.Ok
	}
	switch {
	case tok["haiku"]:
		return 1, true
	case tok["sonnet"]:
		if tok["max"] || tok["xhigh"] {
			return 4, true
		}
		if tok["high"] {
			return 3, true
		}
		return 2, true
	case tok["opus"]:
		if tok["low"] {
			return 2, true
		}
		if tok["high"] || tok["xhigh"] || tok["max"] {
			return 4, true
		}
		return 3, true
	default:
		return 2, true
	}
}

func inferAnthropicCheckpointSlug(joined string, tok map[string]bool) string {
	if len(joined) <= 512 && utf8.ValidString(joined) {
		if slug, err := hostw5.TryAppInferAnthropicCkptSlug(joined, tok["opus"], tok["sonnet"], tok["haiku"]); err == nil {
			return slug
		}
	}
	var line string
	switch {
	case tok["opus"] || strings.Contains(joined, "opus"):
		line = "opus"
	case tok["sonnet"] || strings.Contains(joined, "sonnet"):
		line = "sonnet"
	case tok["haiku"] || strings.Contains(joined, "haiku"):
		line = "haiku"
	default:
		return ""
	}
	ver := parseModelVersion(joined)
	if ver.found {
		if ver.major == 4 && ver.hasMinor && (ver.minor == 5 || ver.minor == 6) {
			return "claude-" + formatModelVersion(ver) + "-" + line
		}
		if ver.major >= 5 {
			return "claude-" + line + "-" + formatModelVersion(ver)
		}
	}
	return "claude-" + line
}

// InferClaudeCheckpoint returns a canonical checkpoint identifier for Claude models.
func InferClaudeCheckpoint(label, enum, requested string) string {
	if hasNonClaudeModelMarker(label) || hasNonClaudeModelMarker(enum) || hasNonClaudeModelMarker(requested) {
		return ""
	}
	if !IsClaudeModelID(label) && !IsClaudeModelID(enum) && !IsClaudeModelID(requested) {
		return ""
	}
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if cp := inferAnthropicCheckpointSlug(joined, tokenizeModelText(joined)); cp != "" {
		return cp
	}
	return "claude"
}

// ClaudeModelRoleTag returns a concise cost/role annotation for Claude catalog models.
func ClaudeModelRoleTag(m lsclient.ModelInfo) (string, bool) {
	if hasNonClaudeModelMarker(m.ModelEnum) || hasNonClaudeModelMarker(m.Label) {
		return "", false
	}
	if !IsClaudeModelID(m.ModelEnum) && !IsClaudeModelID(m.Label) {
		return "", false
	}
	rank, ok := InferClaudeModelRank(m.Label, m.ModelEnum, "")
	if !ok {
		rank = 2
	}
	fb := CostTierFromRank(rank)
	if len(fb) <= 32 && utf8.ValidString(fb) {
		if res, err := hostw5.TryAppClaudeRoleTag(true, true, int64(rank), fb); err == nil {
			return res.Tag, res.Ok
		}
	}
	switch rank {
	case 1:
		return "trivial · claude haiku", true
	case 2:
		return "standard · claude sonnet", true
	case 3:
		return "complex · claude opus", true
	case 4:
		return "critical · claude opus", true
	default:
		return fb, true
	}
}

func inferClaudeModelRank(m lsclient.ModelInfo) int {
	if rk, ok := InferClaudeModelRank(m.Label, m.ModelEnum, ""); ok {
		return rk
	}
	return InferModelCostRank(m.Label, m.ModelEnum, "")
}

func claudeCapabilityAffinity(m lsclient.ModelInfo) int {
	s := strings.ToLower(strings.TrimSpace(m.ModelEnum + " " + m.Label))
	tok := tokenizeModelText(s)
	if len(s) <= 512 && utf8.ValidString(s) {
		if sc, err := hostw5.TryAppClaudeCapabilityAffinity(s, tok["opus"], tok["sonnet"], tok["haiku"], m.IsDefault); err == nil {
			return int(sc)
		}
	}
	score := modelVersionBonus(parseModelVersion(s))
	switch {
	case tok["opus"]:
		score += 40
	case tok["sonnet"]:
		score += 30
	case tok["haiku"]:
		score += 20
	}
	if strings.Contains(s, "[1m]") || strings.Contains(s, "(1m)") {
		score -= 5
	}
	if m.IsDefault {
		score += 5
	}
	return score
}

func matchClaudeModelInCatalog(models []lsclient.ModelInfo, query string) (lsclient.ModelInfo, bool) {
	return matchHostModelInCatalog(models, query, stripClaudeEffortSuffix, func(_ lsclient.ModelInfo, cand string) bool {
		return IsClaudeModelID(cand)
	})
}

func claudeCheckpointBlocked(avoid map[string]bool, m lsclient.ModelInfo) bool {
	if len(avoid) == 0 {
		return false
	}
	if cp := strings.ToLower(InferClaudeCheckpoint(m.Label, m.ModelEnum, "")); cp != "" {
		if avoid[cp] {
			return true
		}
		for _, tier := range []string{"opus", "sonnet", "haiku"} {
			if (avoid[tier] || avoid["claude-"+tier]) && strings.Contains(cp, tier) {
				return true
			}
		}
	}
	if enumLow := strings.ToLower(strings.TrimSpace(m.ModelEnum)); enumLow != "" && avoid[enumLow] {
		return true
	}
	return avoid[strings.ToLower(InferModelCheckpoint(m.Label, m.ModelEnum, ""))]
}

func inferClaudeTargetTier(requestedTrim string, req CascadeRequest) string {
	canonicalRank, hostRank := 0, 0
	low := strings.ToLower(requestedTrim)
	if !isBareClaudeCLIAlias(low) {
		if _, _, _, cRank, ok := CanonicalModelSpec(requestedTrim); ok {
			canonicalRank = cRank
		}
	}
	if rk, ok := InferClaudeModelRank(requestedTrim, requestedTrim, requestedTrim); ok {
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

func buildClaudeCandidates(eval *cascadeEvalContext, models []lsclient.ModelInfo, excludeEnum string, avoid map[string]bool) []placement.ModelCandidate {
	var avoidFn func(lsclient.ModelInfo) bool
	if len(avoid) > 0 {
		avoidFn = func(m lsclient.ModelInfo) bool { return claudeCheckpointBlocked(avoid, m) }
	}
	return buildHostCandidates(eval, models, hostCandidateSpec{
		rankFn:     inferClaudeModelRank,
		affinityFn: claudeCapabilityAffinity,
		avoidFn:    avoidFn,
		exclude:    excludeEnum,
	})
}

func selectClaudeModelForTier(eval *cascadeEvalContext, models []lsclient.ModelInfo, tier string, avoidCheckpoints []string) (lsclient.ModelInfo, bool) {
	avoid := makeHostAvoidCheckpointSet(avoidCheckpoints, InferClaudeCheckpoint)
	cands := buildClaudeCandidates(eval, models, "", avoid)
	best, ok := placement.SelectForTier(cands, tier, nil)
	if !ok {
		return lsclient.ModelInfo{}, false
	}
	return models[best.Index], true
}

func claudeDecisionFromModel(eval *cascadeEvalContext, m lsclient.ModelInfo, alias, operator string, cascaded, fallbackFrom3P bool, warning, note string) CascadeDecision {
	dec := decisionFromModel(eval, m, alias, operator, cascaded, fallbackFrom3P, warning, note)
	if cp := InferClaudeCheckpoint(m.Label, m.ModelEnum, alias); cp != "" {
		dec.Checkpoint = cp
	}
	if dec.Family == "" || dec.Family == "other" {
		dec.Family = "anthropic"
	}
	return dec
}

func resolveClaudeCascade(models []lsclient.ModelInfo, req CascadeRequest) (CascadeDecision, error) {
	if req.ModelsExplicit && len(models) == 0 {
		return CascadeDecision{}, fmt.Errorf("%w: no eligible live Claude model in explicit catalog for %q", errNoGuideModel, req.Requested)
	}
	models = applyGuideFilterToModels(models, req.GuideAllowed)
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), "claude")
	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, req.Now, effProfile)
	requestedTrim := strings.TrimSpace(req.Requested)
	isAuto, _ := placement.ParseAutoRequest(requestedTrim, req.CostTier, req.IsAuto)

	if placement.ShouldUseStrictPin(requestedTrim, isAuto, req.StrictPin, req.AllowSpillover) {
		if m, ok := matchClaudeModelInCatalog(models, requestedTrim); ok {
			if m.Disabled || !guidePermits(req.GuideAllowed, m.ModelEnum, m.Label, m.ModelEnum) {
				return CascadeDecision{}, fmt.Errorf("%w: pinned Claude model %q is disabled or ineligible", errNoGuideModel, requestedTrim)
			}
			return claudeDecisionFromModel(eval, m, m.ModelEnum, "pinned", false, false, "", ""), nil
		}
		return CascadeDecision{}, fmt.Errorf("model %q not found in live Claude catalog", requestedTrim)
	}

	if !isAuto && !IsLiteCascadeQuery(requestedTrim) && IsClaudeModelID(requestedTrim) {
		if m, ok := matchClaudeModelInCatalog(models, requestedTrim); ok && isCodexModelHealthy(eval, m, false) &&
			guidePermits(req.GuideAllowed, m.ModelEnum, m.Label, m.ModelEnum) {
			avoid := makeHostAvoidCheckpointSet(req.AvoidCheckpoints, InferClaudeCheckpoint)
			if !claudeCheckpointBlocked(avoid, m) {
				return claudeDecisionFromModel(eval, m, m.ModelEnum, "primary", false, false, "", ""), nil
			}
		}
	}

	// A single-token CLI alias that is not in this catalog (the latest model
	// alias is published by the CLI and changes) must be forwarded as-is.
	// Spilling it onto opus drops the pool request on the floor.
	if !isAuto && !IsLiteCascadeQuery(requestedTrim) && isUnscopedClaudeAliasToken(strings.ToLower(stripClaudeEffortSuffix(requestedTrim))) {
		if m, ok := matchClaudeModelInCatalog(models, requestedTrim); ok {
			if m.Disabled || !guidePermits(req.GuideAllowed, m.ModelEnum, m.Label, m.ModelEnum) {
				return CascadeDecision{}, fmt.Errorf("%w: Claude model %q is disabled or ineligible", errNoGuideModel, requestedTrim)
			}
			if isCodexModelHealthy(eval, m, false) {
				return claudeDecisionFromModel(eval, m, m.ModelEnum, "pinned", false, false, "", ""), nil
			}
		}
		base := stripClaudeEffortSuffix(requestedTrim)
		if req.ModelsExplicit || !guidePermits(req.GuideAllowed, requestedTrim, "Claude "+base, requestedTrim) {
			return CascadeDecision{}, fmt.Errorf("%w: Claude alias %q is unavailable or ineligible", errNoGuideModel, requestedTrim)
		}
		return claudeDecisionFromModel(eval, lsclient.ModelInfo{
			ModelEnum: requestedTrim,
			Label:     "Claude " + base,
		}, requestedTrim, "pinned", false, false, "model alias forwarded to Claude CLI", ""), nil
	}

	targetTier := inferClaudeTargetTier(requestedTrim, req)
	best, ok := selectClaudeModelForTier(eval, models, targetTier, req.AvoidCheckpoints)
	if !ok {
		return CascadeDecision{}, fmt.Errorf("no eligible live Claude model found for %q (tier=%s)", req.Requested, targetTier)
	}

	cascaded := !strings.EqualFold(strings.TrimSpace(best.ModelEnum), requestedTrim)
	note := ""
	if !isAuto && !IsLiteCascadeQuery(requestedTrim) && IsClaudeModelID(requestedTrim) && cascaded {
		note = fmt.Sprintf("Claude spillover (%s) -> %s", requestedTrim, best.ModelEnum)
	}
	op := "claude_host_tier"
	if !cascaded {
		op = "primary"
	}
	dec := claudeDecisionFromModel(eval, best, best.ModelEnum, op, cascaded, false, "", note)
	if req.WarmLease && eval.cong.IsDegraded(req.CurrentEnum, req.CurrentLabel) {
		return dec, nil
	}
	stuck := applyMidLeaseStickiness(eval, req, cascadeProfile{
		name:         "claude-" + targetTier,
		primaryEnum:  best.ModelEnum,
		primaryAlias: best.ModelEnum,
		hardFloorPct: HardQuotaFloorPctForFamily("anthropic"),
		hardFloorSet: true,
		isAnthropic:  true,
	}, dec)
	if stuck.Operator == "sticky_keep" {
		if cp := InferClaudeCheckpoint(stuck.Resolved.Label, stuck.Resolved.Enum, stuck.Alias); cp != "" {
			stuck.Checkpoint = cp
		}
		if stuck.Family == "" || stuck.Family == "other" {
			stuck.Family = "anthropic"
		}
	}
	return stuck, nil
}

func nextClaudeOfflineLadderTarget(currentEnum, currentLabel, currentRequested string, ladder []string) (alias, enum, label, family string, ok bool) {
	return nextClaudeOfflineLadderTargetWithGuide(currentEnum, currentLabel, currentRequested, ladder, nil)
}

func nextClaudeOfflineLadderTargetWithGuide(currentEnum, currentLabel, currentRequested string, ladder []string, guideAllowed func(enum, label, alias string) bool) (alias, enum, label, family string, ok bool) {
	explicitLadder := len(ladder) > 0 && !isDefaultEscalationLadder(ladder)
	if !explicitLadder {
		ladder = DefaultClaudeEscalationLadder
	}
	curRank, _ := InferClaudeModelRank(currentLabel, currentEnum, currentRequested)
	if curRank == 0 {
		curRank = InferModelCostRank(currentLabel, currentEnum, currentRequested)
	}
	curID := nonEmpty(currentEnum, nonEmpty(currentRequested, currentLabel))
	curBase := stripClaudeEffortSuffix(curID)
	curReqBase := stripClaudeEffortSuffix(currentRequested)
	for i, rung := range ladder {
		r := strings.TrimSpace(rung)
		if strings.EqualFold(r, strings.TrimSpace(curID)) ||
			strings.EqualFold(r, strings.TrimSpace(currentRequested)) ||
			(curBase != "" && strings.EqualFold(r, curBase)) ||
			(curReqBase != "" && strings.EqualFold(r, curReqBase)) {
			for _, nr := range ladder[i+1:] {
				cand := strings.TrimSpace(nr)
				if cand == "" || !guidePermits(guideAllowed, cand, cand, cand) {
					continue
				}
				return cand, cand, cand, "anthropic", true
			}
			return "", "", "", "", false
		}
	}
	for _, nr := range ladder {
		r := strings.TrimSpace(nr)
		if r == "" || !guidePermits(guideAllowed, r, r, r) {
			continue
		}
		if rk, known := InferClaudeModelRank(r, r, r); (known && rk > curRank) || (!known && !strings.EqualFold(r, curID)) {
			return r, r, r, "anthropic", true
		}
	}
	return "", "", "", "", false
}

func selectNextClaudeVerticalRung(req VerticalEscalationRequest) (alias, enum, label, family, note string, fallbackFrom3P, ok bool) {
	if req.ModelsExplicit && len(req.Models) == 0 {
		return "", "", "", "", "", false, false
	}
	req.Models = applyGuideFilterToModels(req.Models, req.GuideAllowed)
	curEnum := strings.TrimSpace(req.CurrentEnum)
	curLabel := strings.TrimSpace(req.CurrentLabel)
	curReq := strings.TrimSpace(req.CurrentRequested)
	curRank, known := InferClaudeModelRank(curLabel, curEnum, curReq)
	if !known {
		curRank = InferModelCostRank(curLabel, curEnum, curReq)
	}
	maxRank := 4
	if req.MaxRank > 0 && req.MaxRank < maxRank {
		maxRank = req.MaxRank
	}

	if len(req.CustomLadder) > 0 && !isDefaultEscalationLadder(req.CustomLadder) {
		if len(req.Models) == 0 {
			al, en, lb, fam, found := nextClaudeOfflineLadderTargetWithGuide(curEnum, curLabel, curReq, req.CustomLadder, req.GuideAllowed)
			if !found {
				return "", "", "", "", "", false, false
			}
			rk, rkKnown := InferClaudeModelRank(lb, en, al)
			if !rkKnown {
				rk = InferModelCostRank(lb, en, al)
			}
			if rk > maxRank {
				return "", "", "", "", "", false, false
			}
			return al, en, lb, fam, "claude vertical escalation -> " + en, false, true
		}
		eval := buildCascadeEvalContextWithProfile(req.Models, req.Buckets, req.Congestion, time.Time{}, nonEmpty(strings.TrimSpace(req.ModelProfile), "claude"))
		avoid := makeHostAvoidCheckpointSet(req.AvoidCheckpoints, InferClaudeCheckpoint)
		curBase := stripClaudeEffortSuffix(nonEmpty(curEnum, nonEmpty(curReq, curLabel)))
		startIdx := 0
		matchedCur := false
		for i, rung := range req.CustomLadder {
			r := strings.TrimSpace(rung)
			if r == "" {
				continue
			}
			if strings.EqualFold(r, curEnum) || strings.EqualFold(r, curReq) || strings.EqualFold(r, curLabel) ||
				(curBase != "" && strings.EqualFold(r, curBase)) {
				startIdx = i + 1
				matchedCur = true
				break
			}
			if cm, cmOK := matchClaudeModelInCatalog(req.Models, r); cmOK && curEnum != "" && strings.EqualFold(cm.ModelEnum, curEnum) {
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
				m, found := matchClaudeModelInCatalog(req.Models, rung)
				if !found {
					continue
				}
				if curEnum != "" && strings.EqualFold(m.ModelEnum, curEnum) {
					continue
				}
				rk := inferClaudeModelRank(m)
				if (!matchedCur && rk <= curRank) || rk > maxRank {
					continue
				}
				if !isCodexModelHealthy(eval, m, !pass.DisallowDegraded) || !guidePermits(req.GuideAllowed, m.ModelEnum, m.Label, m.ModelEnum) {
					continue
				}
				if pass.RespectAvoid && claudeCheckpointBlocked(avoid, m) {
					continue
				}
				return m.ModelEnum, m.ModelEnum, nonEmpty(m.Label, m.ModelEnum), "anthropic",
					fmt.Sprintf("claude vertical escalation -> %s", m.ModelEnum), false, true
			}
		}
		return "", "", "", "", "", false, false
	}

	if curRank >= maxRank {
		return "", "", "", "", "", false, false
	}

	if len(req.Models) == 0 {
		al, en, lb, fam, found := nextClaudeOfflineLadderTargetWithGuide(curEnum, curLabel, curReq, nil, req.GuideAllowed)
		if !found {
			return "", "", "", "", "", false, false
		}
		rk, rkKnown := InferClaudeModelRank(lb, en, al)
		if !rkKnown {
			rk = InferModelCostRank(lb, en, al)
		}
		if rk > maxRank {
			return "", "", "", "", "", false, false
		}
		return al, en, lb, fam, "claude vertical escalation -> " + en, false, true
	}

	eval := buildCascadeEvalContextWithProfile(req.Models, req.Buckets, req.Congestion, time.Time{}, nonEmpty(strings.TrimSpace(req.ModelProfile), "claude"))
	avoid := makeHostAvoidCheckpointSet(req.AvoidCheckpoints, InferClaudeCheckpoint)
	cands := buildClaudeCandidates(eval, req.Models, curEnum, avoid)
	if picked, r, _, found := placement.SelectVertical(cands, curRank, maxRank, false, nil); found {
		best := req.Models[picked.Index]
		return best.ModelEnum, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), "anthropic",
			fmt.Sprintf("claude vertical escalation R%d->R%d -> %s", curRank, r, best.ModelEnum), false, true
	}
	return "", "", "", "", "", false, false
}

func selectNextClaudeAnnealRung(req AnnealingRequest, models []lsclient.ModelInfo) (alias, enum, label, family, note string, ok bool) {
	if req.ModelsExplicit && len(models) == 0 {
		return "", "", "", "", "", false
	}
	models = applyGuideFilterToModels(models, req.GuideAllowed)
	curEnum := strings.TrimSpace(req.CurrentEnum)
	curLabel := strings.TrimSpace(req.CurrentLabel)
	curRank, known := InferClaudeModelRank(curLabel, curEnum, "")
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
		for i := len(DefaultClaudeEscalationLadder) - 1; i >= 0; i-- {
			cand := DefaultClaudeEscalationLadder[i]
			rk, _ := InferClaudeModelRank(cand, cand, cand)
			if rk < curRank && rk >= minRank && !strings.EqualFold(cand, curEnum) && guidePermits(req.GuideAllowed, cand, cand, cand) {
				return cand, cand, cand, "anthropic", fmt.Sprintf("claude top-down anneal R%d->R%d (%s -> %s)", curRank, rk, curDisplay, cand), true
			}
		}
		return "", "", "", "", "", false
	}

	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, time.Time{}, nonEmpty(strings.TrimSpace(req.ModelProfile), "claude"))
	cands := buildClaudeCandidates(eval, models, curEnum, nil)
	if picked, r, found := placement.SelectAnneal(cands, curRank, req.TaskCostTier, effQC, req.ReadOnly, req.AllowLiteFloor, nil); found {
		best := models[picked.Index]
		return best.ModelEnum, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), "anthropic",
			fmt.Sprintf("claude top-down anneal R%d->R%d (%s -> %s)", curRank, r, curDisplay, best.ModelEnum), true
	}
	return "", "", "", "", "", false
}
