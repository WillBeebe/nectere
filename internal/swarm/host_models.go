package swarm

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/codexmodel"
	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/lsclient"
)

func (m *Manager) modelHost() harness.Meta {
	if m != nil {
		if host, ok := m.ls.(interface{ DriverMeta() harness.Meta }); ok {
			return host.DriverMeta()
		}
	}
	return harness.Meta{}
}

func (m *Manager) isCodexMember(mem *MemberRecord) bool {
	switch m.modelHost().Name {
	case harness.HostCodex:
		return true
	case harness.HostAntigravity:
		return false
	}
	return mem != nil && isCodexModelRef(mem.ModelEnum, mem.ModelLabel, mem.ModelRequested)
}

// Locked dispatch and annealing paths use the last successful host observation.
// Catalog refreshes run outside the swarm lock.
func (m *Manager) recoveryModelsSnapshot() []lsclient.ModelInfo {
	if m.bucketCtrl == nil {
		return nil
	}
	if host := m.modelHost(); host.Name == harness.HostCodex && !host.Connected {
		return nil
	}
	return m.bucketCtrl.ModelsSnapshot()
}

func (m *Manager) refreshRecoveryModels(ctx context.Context, codex bool) []lsclient.ModelInfo {
	if m.ls == nil {
		return nil
	}
	models, err := m.ls.GetModels(ctx)
	if err != nil || len(models) == 0 {
		if m.bucketCtrl != nil && (codex || IsCodexModelCatalog(m.bucketCtrl.ModelsSnapshot())) {
			m.bucketCtrl.ForgetModelsSnapshot()
		}
		return nil
	}
	if m.bucketCtrl != nil {
		m.bucketCtrl.UpdateFromModels(models)
	}
	if m.quotaCtrl != nil {
		m.quotaCtrl.UpdateFromModels(models)
	}
	return models
}

func (m *Manager) refreshCodexRecoveryModels() []lsclient.ModelInfo {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return m.refreshRecoveryModels(ctx, true)
}

func (m *Manager) refreshCodexRouting() {
	host := m.modelHost().Name
	if host == harness.HostCodex || (host == "" && IsCodexModelCatalog(m.recoveryModelsSnapshot())) {
		m.refreshCodexRecoveryModels()
	}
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

func isCodexModelRef(enum, label, requested string) bool {
	return !hasNonCodexModelMarker(enum) && (IsCodexModelID(enum) || IsCodexModelID(label) || IsCodexModelID(requested))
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

// normalizeCodexModelSlug strips repository path prefixes (e.g. "openai/" or
// "publishers/openai/models/"), trailing "-maas" qualifiers, and effort suffixes.
func normalizeCodexModelSlug(s string) string {
	id := strings.ToLower(strings.TrimSpace(s))
	if idx := strings.LastIndexByte(id, '/'); idx >= 0 {
		id = strings.TrimSpace(id[idx+1:])
	}
	id = strings.TrimSuffix(id, "-maas")
	id = strings.ToLower(strings.TrimSpace(stripCodexEffortSuffix(id)))
	if strings.HasPrefix(id, "gpt-6") || strings.HasPrefix(id, "gpt-oss") {
		for _, eff := range []string{"-xhigh", "-high", "-medium", "-med", "-low", "-max", "-minimal"} {
			if strings.HasSuffix(id, eff) {
				id = strings.TrimSuffix(id, eff)
				break
			}
		}
		id = strings.TrimSuffix(id, "-maas")
	}
	return id
}

func inferGPTOSSRank(joined, slug string) int {
	tok := tokenizeModelText(joined + " " + slug)
	switch {
	case tok["max"] || tok["xhigh"] || tok["pro"] || tok["astra"] || tok["405b"] || tok["400b"]:
		return 4
	case tok["120b"] || tok["70b"] || tok["high"] || tok["sol"]:
		return 3
	case tok["20b"] || tok["mini"] || tok["nano"] || tok["lite"] || tok["low"] || tok["luna"] || tok["7b"] || tok["8b"] || tok["9b"]:
		return 1
	default:
		return 2
	}
}

func inferCodexGPT6Rank(joined, slug string) (int, bool) {
	tok := tokenizeModelText(joined + " " + slug)
	isGPT6 := strings.HasPrefix(slug, "gpt-6") || (tok["gpt"] && tok["6"])
	switch {
	case containsAny(joined, "gpt-6.3-astra", "6.3-astra") || (isGPT6 && tok["astra"]):
		return 4, true
	case containsAny(joined, "gpt-6.2-sol", "6.2-sol") || (isGPT6 && tok["sol"]):
		return 3, true
	case containsAny(joined, "gpt-6.1-terra", "6.1-terra") || (isGPT6 && tok["terra"]):
		return 2, true
	case containsAny(joined, "gpt-6-luna", "gpt-6.0-luna") || (isGPT6 && tok["luna"]):
		return 1, true
	default:
		return 0, false
	}
}

// InferCodexModelRank maps an OpenAI/Codex model label/enum/query to a 1..4 cost rank.
func InferCodexModelRank(label, enum, requested string) (int, bool) {
	if strings.Contains(strings.ToUpper(enum), "MODEL_") {
		return 0, false
	}
	if !IsCodexModelID(label) && !IsCodexModelID(enum) && !IsCodexModelID(requested) {
		return 0, false
	}
	rawID := nonEmpty(enum, requested)
	slug := normalizeCodexModelSlug(rawID)
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if rk, ok := inferCodexGPT6Rank(joined, slug); ok {
		return rk, true
	}
	if strings.HasPrefix(slug, "gpt-oss") || containsAny(joined, "gpt-oss") {
		return inferGPTOSSRank(joined, slug), true
	}
	return codexmodel.Rank(slug, label), true
}

// InferCodexCheckpoint returns a canonical checkpoint family for Codex/OpenAI models.
func InferCodexCheckpoint(label, enum, requested string) string {
	if !IsCodexModelID(label) && !IsCodexModelID(enum) && !IsCodexModelID(requested) {
		return ""
	}
	// Use the normalized model slug for new checkpoints and gpt-oss variants.
	// Keep historical groupings for older GPT models whose variants share an
	// underlying checkpoint.
	slug := normalizeCodexModelSlug(nonEmpty(enum, requested))
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	tok := tokenizeModelText(joined)
	if strings.HasPrefix(slug, "gpt-oss") {
		return slug
	}
	if slug != "" {
		if major, minor := codexmodel.Generation(slug); major > 5 || (major == 5 && minor > 4) {
			return slug
		}
	}
	switch {
	case containsAny(joined, "gpt-6.3-astra", "6.3-astra") || ((tok["gpt"] && tok["6"]) && tok["astra"]):
		return "gpt-6.3-astra"
	case containsAny(joined, "gpt-6.2-sol", "6.2-sol") || ((tok["gpt"] && tok["6"]) && tok["sol"]):
		return "gpt-6.2-sol"
	case containsAny(joined, "gpt-6.1-terra", "6.1-terra") || ((tok["gpt"] && tok["6"]) && tok["terra"]):
		return "gpt-6.1-terra"
	case containsAny(joined, "gpt-6-luna", "gpt-6.0-luna") || ((tok["gpt"] && tok["6"]) && tok["luna"]):
		return "gpt-6-luna"
	case containsAny(joined, "gpt-oss"):
		if tok["120b"] {
			return "gpt-oss-120b"
		}
		if tok["20b"] {
			return "gpt-oss-20b"
		}
		return "gpt-oss"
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
		return "trivial · codex", true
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

func stripCodexEffortSuffix(query string) string {
	base, _ := codexmodel.SplitEffort(query)
	return base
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
	return codexmodel.LatestFamily(models, base)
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

func pickBestCodexAtRank(eval *cascadeEvalContext, models []lsclient.ModelInfo, targetRank int, excludeEnum string, avoid map[string]bool, disallowDegraded bool) (lsclient.ModelInfo, bool) {
	var best lsclient.ModelInfo
	found := false
	for _, m := range models {
		if excludeEnum != "" && strings.EqualFold(strings.TrimSpace(m.ModelEnum), stripCodexEffortSuffix(excludeEnum)) {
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
	rankOrder := codexmodel.RankOrder(NormalizeCostTier(tier))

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
		codexmodel.Compare(a, b),
		cmp.Compare(aQuota, bQuota),
		cmp.Compare(b.ModelEnum, a.ModelEnum),
	)
}

func pinnedCodexDecision(eval *cascadeEvalContext, m lsclient.ModelInfo, requested, operator string) (CascadeDecision, error) {
	dec := decisionFromModel(eval, m, m.ModelEnum, operator, false, false, "", "")
	if _, effort := codexmodel.SplitEffort(requested); effort != "" {
		if len(m.SupportedReasoningEfforts) > 0 && !codexmodel.SupportsEffort(m, effort) {
			return CascadeDecision{}, fmt.Errorf("model %q does not support effort %q", m.ModelEnum, effort)
		}
		dec.Resolved.Enum += ":" + effort
	}
	return dec, nil
}

func resolveCodexCascade(models []lsclient.ModelInfo, req CascadeRequest) (CascadeDecision, error) {
	eval := buildCascadeEvalContext(models, req.Buckets, req.Congestion, req.Now)
	requestedTrim := strings.TrimSpace(req.Requested)
	isAuto := req.IsAuto || requestedTrim == "" || strings.EqualFold(requestedTrim, "auto") || strings.HasPrefix(strings.ToLower(requestedTrim), "auto:")

	if !isAuto && !IsLiteCascadeQuery(requestedTrim) && !req.AllowSpillover {
		if m, ok := matchCodexModelInCatalog(models, requestedTrim); ok {
			return pinnedCodexDecision(eval, m, requestedTrim, "pinned")
		}
		return CascadeDecision{}, fmt.Errorf("model %q not found in live Codex catalog", requestedTrim)
	}

	if !isAuto && !IsLiteCascadeQuery(requestedTrim) {
		if m, ok := matchCodexModelInCatalog(models, requestedTrim); ok && isCodexModelHealthy(eval, m, false) {
			avoid := makeAvoidCheckpointSet(req.AvoidCheckpoints)
			if len(avoid) == 0 || !avoid[InferModelCheckpoint(m.Label, m.ModelEnum, "")] {
				return pinnedCodexDecision(eval, m, requestedTrim, "primary")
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
	if req.WarmLease && !eval.cong.IsDegraded(stripCodexEffortSuffix(req.CurrentEnum), req.CurrentLabel) {
		current := req.CurrentEnum
		req.CurrentEnum = stripCodexEffortSuffix(req.CurrentEnum)
		dec = applyMidLeaseStickiness(eval, req, cascadeProfile{
			name:         "codex-" + targetTier,
			primaryEnum:  best.ModelEnum,
			primaryAlias: best.ModelEnum,
			hardFloorPct: DefaultHardQuotaFloorPct,
		}, dec)
		if dec.Operator == "sticky_keep" {
			if current != req.CurrentEnum {
				dec.Resolved.Enum = current
			}
			return dec, nil
		}
	}
	dec.Resolved.Enum = codexEnumWithTierEffort(best, targetTier)
	return dec, nil
}

func codexEnumWithTierEffort(model lsclient.ModelInfo, tier string) string {
	if effort := codexmodel.TierEffort(tier, model); effort != "" {
		return model.ModelEnum + ":" + effort
	}
	return model.ModelEnum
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

	eval := buildCascadeEvalContext(req.Models, req.Buckets, req.Congestion, time.Time{})
	models := codexRecoveryCandidates(eval, req.Models, req.QuotaClass, req.Role, maxRank)
	if len(req.CustomLadder) > 0 {
		// Custom rungs still have to resolve to an available host model.
		start := slices.IndexFunc(req.CustomLadder, func(rung string) bool {
			base := stripCodexEffortSuffix(rung)
			return strings.EqualFold(base, stripCodexEffortSuffix(curEnum)) ||
				strings.EqualFold(base, stripCodexEffortSuffix(curReq))
		})
		for _, rung := range req.CustomLadder[start+1:] {
			candidate, found := codexRecoveryModel(eval, models, rung, req.QuotaClass, req.Role)
			if found && !strings.EqualFold(stripCodexEffortSuffix(candidate.Enum), stripCodexEffortSuffix(curEnum)) &&
				(start >= 0 || InferModelCostRank(candidate.Label, candidate.Enum, "") > curRank) {
				return stripCodexEffortSuffix(candidate.Enum), candidate.Enum, candidate.Label, "openai", "codex vertical escalation on custom ladder -> " + candidate.Enum, false, true
			}
		}
		return "", "", "", "", "", false, false
	}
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
			if best, found := pickBestCodexAtRank(eval, models, r, curEnum, avoidSet, pass.disallowDegraded); found {
				return best.ModelEnum, codexEnumWithTierEffort(best, CostTierFromRank(r)), nonEmpty(best.Label, best.ModelEnum), "openai",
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

	eval := buildCascadeEvalContext(models, req.Buckets, req.Congestion, time.Time{})
	models = codexRecoveryCandidates(eval, models, req.QuotaClass, req.Role, curRank-1)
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
				return best.ModelEnum, codexEnumWithTierEffort(best, CostTierFromRank(r)), nonEmpty(best.Label, best.ModelEnum), "openai",
					fmt.Sprintf("codex top-down anneal R%d->R%d (%s -> %s)", curRank, r, curDisplay, best.ModelEnum), true
			}
		}
	}
	return "", "", "", "", "", false
}

func codexRecoveryCandidates(eval *cascadeEvalContext, models []lsclient.ModelInfo, quotaClass, role string, maxRank int) []lsclient.ModelInfo {
	var available []lsclient.ModelInfo
	for _, model := range models {
		rank, codex := InferCodexModelRank(model.Label, model.ModelEnum, "")
		if codex && strings.TrimSpace(model.ModelEnum) != "" && (maxRank <= 0 || rank <= maxRank) &&
			eval.isModelAvailableForQuotaClass(model, quotaClass, role, DefaultHardQuotaFloorPct, false, false) {
			available = append(available, model)
		}
	}
	return available
}

func catalogRouteEffort(model lsclient.ModelInfo, query string) (string, bool) {
	base, effort := codexmodel.SplitEffort(query)
	if model.Disabled || !strings.EqualFold(base, model.ModelEnum) {
		return "", false
	}
	return effort, codexmodel.SupportsEffort(model, effort)
}

func codexCatalogSupportsRoute(models []lsclient.ModelInfo, query string) bool {
	return slices.ContainsFunc(models, func(model lsclient.ModelInfo) bool {
		_, ok := catalogRouteEffort(model, query)
		return ok
	})
}

// codexRecoveryModel resolves a saved rung by model ID. A removed model or
// reasoning effort cannot be restored from historical member state.
func codexRecoveryModel(eval *cascadeEvalContext, models []lsclient.ModelInfo, query, quotaClass, role string) (lsclient.ResolvedModel, bool) {
	for _, model := range models {
		effort, ok := catalogRouteEffort(model, query)
		if !ok || eval.cong.IsDegraded(model.ModelEnum, model.Label) ||
			!eval.isModelAvailableForQuotaClass(model, quotaClass, role, DefaultHardQuotaFloorPct, false, false) {
			continue
		}
		enum := codexEnumWithTierEffort(model, CostTierFromRank(InferModelCostRank(model.Label, model.ModelEnum, "")))
		if effort != "" {
			enum = model.ModelEnum + ":" + effort
		}
		return lsclient.ResolvedModel{Enum: enum, Label: nonEmpty(model.Label, model.ModelEnum)}, true
	}
	return lsclient.ResolvedModel{}, false
}
