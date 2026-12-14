package swarm

import (
	"cmp"
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/codexmodel"
	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/lsclient"
)

func driverModelProfile(ls lsclient.API) string {
	if ls == nil {
		return ""
	}
	if host, ok := ls.(interface{ DriverMeta() harness.Meta }); ok {
		return strings.TrimSpace(host.DriverMeta().Capabilities.ModelProfile)
	}
	v := reflect.ValueOf(ls)
	if !v.IsValid() || (v.Kind() == reflect.Ptr && v.IsNil()) {
		return ""
	}
	m := v.MethodByName("DriverMeta")
	if !m.IsValid() || m.Type().NumIn() != 0 || m.Type().NumOut() != 1 {
		return ""
	}
	out := m.Call(nil)[0]
	if out.Kind() == reflect.Ptr {
		if out.IsNil() {
			return ""
		}
		out = out.Elem()
	}
	if out.Kind() != reflect.Struct {
		return ""
	}
	caps := out.FieldByName("Capabilities")
	if !caps.IsValid() {
		return ""
	}
	if caps.Kind() == reflect.Ptr {
		if caps.IsNil() {
			return ""
		}
		caps = caps.Elem()
	}
	if caps.Kind() != reflect.Struct {
		return ""
	}
	mp := caps.FieldByName("ModelProfile")
	if mp.IsValid() && mp.Kind() == reflect.String {
		return strings.TrimSpace(mp.String())
	}
	return ""
}

// driverMetaCaps inspects ls.DriverMeta() directly or via reflection so internal/swarm
// stays compatible with both harness.Driver implementations and test mocks.
func driverMetaCaps(ls lsclient.API) (name, modelProfile string, supportsStreamableHTTP bool, ok bool) {
	if ls == nil {
		return "", "", false, false
	}
	if host, ok := ls.(interface{ DriverMeta() harness.Meta }); ok {
		meta := host.DriverMeta()
		return strings.TrimSpace(meta.Name), strings.TrimSpace(meta.Capabilities.ModelProfile), meta.Capabilities.SupportsStreamableHTTPMCP, true
	}
	v := reflect.ValueOf(ls)
	if !v.IsValid() || (v.Kind() == reflect.Ptr && v.IsNil()) {
		return "", "", false, false
	}
	fn := v.MethodByName("DriverMeta")
	if !fn.IsValid() || fn.Type().NumIn() != 0 || fn.Type().NumOut() < 1 {
		return "", "", false, false
	}
	out := fn.Call(nil)
	if len(out) == 0 || !out[0].IsValid() {
		return "", "", false, false
	}
	meta := out[0]
	if meta.Kind() == reflect.Ptr {
		if meta.IsNil() {
			return "", "", false, false
		}
		meta = meta.Elem()
	}
	if meta.Kind() != reflect.Struct {
		return "", "", false, false
	}
	if nf := meta.FieldByName("Name"); nf.IsValid() && nf.Kind() == reflect.String {
		name = strings.TrimSpace(nf.String())
	}
	caps := meta.FieldByName("Capabilities")
	if caps.IsValid() && caps.Kind() == reflect.Ptr {
		if caps.IsNil() {
			caps = reflect.Value{}
		} else {
			caps = caps.Elem()
		}
	}
	if caps.IsValid() && caps.Kind() == reflect.Struct {
		if mpField := caps.FieldByName("ModelProfile"); mpField.IsValid() && mpField.Kind() == reflect.String {
			modelProfile = strings.TrimSpace(mpField.String())
		}
		if httpField := caps.FieldByName("SupportsStreamableHTTPMCP"); httpField.IsValid() && httpField.Kind() == reflect.Bool {
			supportsStreamableHTTP = httpField.Bool()
		}
	}
	return name, modelProfile, supportsStreamableHTTP, true
}

func driverNeedsHTTPMCPExecAuth(ls lsclient.API) bool {
	name, profile, supportsHTTP, ok := driverMetaCaps(ls)
	if !ok || !supportsHTTP {
		return false
	}
	return !strings.EqualFold(name, harness.HostAntigravity) &&
		!strings.EqualFold(name, "antigravity") &&
		!strings.EqualFold(profile, harness.HostAntigravity) &&
		!strings.EqualFold(profile, "antigravity")
}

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
	if trimmed == "" || strings.Contains(trimmed, "/") || hasNonCodexModelMarkerWithProfile(trimmed, prof) {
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
		if IsOpenCodeModelID(m.ModelEnum) || hasNonCodexModelMarkerWithProfile(m.ModelEnum, prof) || hasNonCodexModelMarkerWithProfile(m.Label, prof) {
			return false
		}
		for _, hint := range m.AliasHints {
			if IsOpenCodeModelID(hint) || hasNonCodexModelMarkerWithProfile(hint, prof) {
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

	if !isAuto && (!IsLiteCascadeQuery(requestedTrim) || req.StrictPin) && !req.AllowSpillover {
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

	eval := buildCascadeEvalContextWithProfile(req.Models, req.Buckets, req.Congestion, time.Time{}, req.ModelProfile)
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

	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, time.Time{}, req.ModelProfile)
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

// DefaultClaudeEscalationLadder defines the offline cost-optimal progression
// for Claude Code CLI / Desktop sessions.
var DefaultClaudeEscalationLadder = []string{
	"haiku",
	"sonnet",
	"opus",
}

// DefaultOpenCodeEscalationLadder defines the offline cost-optimal progression
// for OpenCode sessions across providers.
var DefaultOpenCodeEscalationLadder = []string{
	"anthropic/claude-haiku-5-5",
	"google/gemini-3-flash",
	"anthropic/claude-sonnet-5-5",
	"anthropic/claude-opus-5-5",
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

func stripClaudeEffortSuffix(query string) string {
	q := stripCodexEffortSuffix(query)
	low := strings.ToLower(q)
	for _, suf := range []string{"-low", "-medium", "-med", "-high", "-xhigh", "-max"} {
		if strings.HasSuffix(low, suf) && len(q) > len(suf) {
			return strings.TrimSpace(q[:len(q)-len(suf)])
		}
	}
	return q
}

func hasAntigravityModelMarker(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return false
	}
	up := strings.ToUpper(trimmed)
	if strings.Contains(up, "MODEL_PLACEHOLDER_") || strings.Contains(up, "MODEL_CLAUDE_") || strings.Contains(up, "MODEL_SYNTH_") {
		return true
	}
	low := strings.ToLower(trimmed)
	switch low {
	case "flash-lite", "opus-low", "opus-medium", "opus-med", "opus-high", "opus-xhigh", "opus-max":
		return true
	}
	return containsAny(low,
		"flash-next", "flash next", "pro-next", "pro next", "pro-orchestrator", "pro orchestrator",
		"3.5-flash-lite", "3.5 flash lite", "4.0-flash-lite", "4.0 flash lite", "4-flash-lite", "4 flash lite",
		"opus 5.5 (",
	)
}

func isBareClaudeCLIAlias(low string) bool {
	switch low {
	case "haiku", "sonnet", "opus", "sonnet[1m]", "opus[1m]":
		return true
	default:
		return false
	}
}

func hasNonClaudeModelMarker(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return false
	}
	if hasAntigravityModelMarker(trimmed) || IsOpenCodeModelID(trimmed) || IsCodexModelID(trimmed) {
		return true
	}
	low := strings.ToLower(trimmed)
	if !isBareClaudeCLIAlias(low) {
		if _, _, _, _, isAGCanon := CanonicalModelSpec(trimmed); isAGCanon {
			return true
		}
	}
	return containsAny(low, "gemini", "composer", "gpt-", "codex-", "o1-", "o3-", "o4-")
}

// IsClaudeModelID reports whether s identifies a Claude Code model slug or alias
// (haiku, sonnet, opus, sonnet[1m], opus[1m], or claude-*)
// without Antigravity MODEL_* markers, slash-prefixed OpenCode IDs, or non-Claude models.
func IsClaudeModelID(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || strings.Contains(trimmed, "/") || strings.EqualFold(trimmed, "auto") || strings.HasPrefix(strings.ToLower(trimmed), "auto:") {
		return false
	}
	if hasNonClaudeModelMarker(trimmed) {
		return false
	}
	low := strings.ToLower(trimmed)
	if strings.HasPrefix(low, "claude-") {
		return true
	}
	tok := tokenizeModelText(low)
	return tok["haiku"] || tok["sonnet"] || tok["opus"]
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
	switch {
	case containsAny(joined, "opus-5.5", "opus 5.5", "opus-5-5", "5.5-opus"):
		return "claude-opus-5.5"
	case containsAny(joined, "sonnet-5.5", "sonnet 5.5", "sonnet-5-5", "5.5-sonnet"):
		return "claude-sonnet-5.5"
	case containsAny(joined, "haiku-5.5", "haiku 5.5", "haiku-5-5", "5.5-haiku"):
		return "claude-haiku-5.5"
	case containsAny(joined, "claude-4.6-opus", "claude 4.6 opus", "opus-4.6", "opus 4.6", "opus-4-6"):
		return "claude-4.6-opus"
	case containsAny(joined, "claude-4.6-sonnet", "claude 4.6 sonnet", "sonnet-4.6", "sonnet 4.6", "sonnet-4-6"):
		return "claude-4.6-sonnet"
	case containsAny(joined, "claude-4.5-opus", "claude 4.5 opus", "opus-4.5", "opus 4.5", "opus-4-5"):
		return "claude-4.5-opus"
	case containsAny(joined, "claude-4.5-sonnet", "claude 4.5 sonnet", "sonnet-4.5", "sonnet 4.5", "sonnet-4-5"):
		return "claude-4.5-sonnet"
	case containsAny(joined, "claude-4.5-haiku", "claude 4.5 haiku", "haiku-4.5", "haiku 4.5", "haiku-4-5"):
		return "claude-4.5-haiku"
	case tok["opus"]:
		return "claude-opus"
	case tok["sonnet"]:
		return "claude-sonnet"
	case tok["haiku"]:
		return "claude-haiku"
	default:
		return ""
	}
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
		return CostTierFromRank(rank), true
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
	score := 0
	switch {
	case containsAny(s, "5.5", "5-5"):
		score += 80
	case containsAny(s, "4.6", "4-6"):
		score += 70
	case containsAny(s, "4.5", "4-5"):
		score += 60
	case containsAny(s, "3.7", "3-7"):
		score += 50
	case containsAny(s, "3.5", "3-5"):
		score += 40
	}
	tok := tokenizeModelText(s)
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
	q := strings.TrimSpace(query)
	if q == "" {
		return lsclient.ModelInfo{}, false
	}
	base := stripClaudeEffortSuffix(q)
	for _, cand := range []string{q, base} {
		if cand == "" {
			continue
		}
		candLow := strings.ToLower(cand)
		for _, pred := range []func(lsclient.ModelInfo) bool{
			func(m lsclient.ModelInfo) bool {
				return strings.EqualFold(strings.TrimSpace(m.ModelEnum), cand)
			},
			func(m lsclient.ModelInfo) bool {
				return strings.EqualFold(strings.TrimSpace(m.Label), cand)
			},
			func(m lsclient.ModelInfo) bool {
				return slices.ContainsFunc(m.AliasHints, func(h string) bool { return strings.EqualFold(strings.TrimSpace(h), candLow) })
			},
			func(m lsclient.ModelInfo) bool {
				return IsClaudeModelID(cand) && strings.Contains(strings.ToLower(m.ModelEnum), candLow)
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

func makeHostAvoidCheckpointSet(avoid []string, inferFn func(label, enum, requested string) string) map[string]bool {
	set := makeAvoidCheckpointSet(avoid)
	for _, c := range avoid {
		norm := strings.ToLower(strings.TrimSpace(c))
		if norm == "" {
			continue
		}
		set[norm] = true
		if inferFn != nil {
			if cp := inferFn(norm, norm, norm); cp != "" {
				set[strings.ToLower(cp)] = true
			}
		}
	}
	return set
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
	if tier := NormalizeCostTier(req.CostTier); tier != "" {
		if req.Role == RoleWorker && tier == CostTierComplex && req.WorkerWidth >= 6 {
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
	if !isBareClaudeCLIAlias(low) {
		if _, _, _, cRank, ok := CanonicalModelSpec(requestedTrim); ok {
			tier := CostTierFromRank(cRank)
			if req.Role == RoleWorker && tier == CostTierComplex && req.WorkerWidth >= 6 {
				return CostTierStandard
			}
			return tier
		}
	}
	if rk, ok := InferClaudeModelRank(requestedTrim, requestedTrim, requestedTrim); ok {
		return CostTierFromRank(rk)
	}
	if tier := quotaClassDefaultTier[EffectiveQuotaClass(req.QuotaClass, req.Role)]; tier != "" {
		if req.Role == RoleWorker && tier == CostTierComplex && req.WorkerWidth >= 6 {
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

func compareClaudeCandidates(eval *cascadeEvalContext, a, b lsclient.ModelInfo) int {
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
		cmp.Compare(claudeCapabilityAffinity(a), claudeCapabilityAffinity(b)),
		cmp.Compare(aQuota, bQuota),
		cmp.Compare(b.ModelEnum, a.ModelEnum),
	)
}

func pickBestClaudeAtRank(eval *cascadeEvalContext, models []lsclient.ModelInfo, targetRank int, excludeEnum string, avoid map[string]bool, disallowDegraded bool) (lsclient.ModelInfo, bool) {
	var best lsclient.ModelInfo
	found := false
	for _, m := range models {
		if excludeEnum != "" && strings.EqualFold(strings.TrimSpace(m.ModelEnum), excludeEnum) {
			continue
		}
		if inferClaudeModelRank(m) != targetRank {
			continue
		}
		if !isCodexModelHealthy(eval, m, !disallowDegraded) {
			continue
		}
		if claudeCheckpointBlocked(avoid, m) {
			continue
		}
		if !found || compareClaudeCandidates(eval, m, best) > 0 {
			best, found = m, true
		}
	}
	return best, found
}

func selectClaudeModelForTier(eval *cascadeEvalContext, models []lsclient.ModelInfo, tier string, avoidCheckpoints []string) (lsclient.ModelInfo, bool) {
	avoid := makeHostAvoidCheckpointSet(avoidCheckpoints, InferClaudeCheckpoint)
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
			if best, ok := pickBestClaudeAtRank(eval, models, rank, "", avoidSet, pass.disallowDegraded); ok {
				return best, true
			}
		}
	}
	return lsclient.ModelInfo{}, false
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
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), "claude")
	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, req.Now, effProfile)
	requestedTrim := strings.TrimSpace(req.Requested)
	isAuto := req.IsAuto || requestedTrim == "" || strings.EqualFold(requestedTrim, "auto") || strings.HasPrefix(strings.ToLower(requestedTrim), "auto:")

	if !isAuto && (!IsLiteCascadeQuery(requestedTrim) || req.StrictPin) && !req.AllowSpillover {
		if m, ok := matchClaudeModelInCatalog(models, requestedTrim); ok {
			return claudeDecisionFromModel(eval, m, m.ModelEnum, "pinned", false, false, "", ""), nil
		}
		return CascadeDecision{}, fmt.Errorf("model %q not found in live Claude catalog", requestedTrim)
	}

	if !isAuto && !IsLiteCascadeQuery(requestedTrim) && IsClaudeModelID(requestedTrim) {
		if m, ok := matchClaudeModelInCatalog(models, requestedTrim); ok && isCodexModelHealthy(eval, m, false) {
			avoid := makeHostAvoidCheckpointSet(req.AvoidCheckpoints, InferClaudeCheckpoint)
			if !claudeCheckpointBlocked(avoid, m) {
				return claudeDecisionFromModel(eval, m, m.ModelEnum, "primary", false, false, "", ""), nil
			}
		}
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
		hardFloorPct: DefaultHardQuotaFloorPct,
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
				if cand == "" {
					continue
				}
				return cand, cand, cand, "anthropic", true
			}
			return "", "", "", "", false
		}
	}
	for _, nr := range ladder {
		r := strings.TrimSpace(nr)
		if r == "" {
			continue
		}
		if rk, known := InferClaudeModelRank(r, r, r); (known && rk > curRank) || (!known && !strings.EqualFold(r, curID)) {
			return r, r, r, "anthropic", true
		}
	}
	return "", "", "", "", false
}

func selectNextClaudeVerticalRung(req VerticalEscalationRequest) (alias, enum, label, family, note string, fallbackFrom3P, ok bool) {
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
			al, en, lb, fam, found := nextClaudeOfflineLadderTarget(curEnum, curLabel, curReq, req.CustomLadder)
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
		for _, pass := range []struct{ respectAvoid, disallowDegraded bool }{
			{true, true},
			{false, true},
			{false, false},
		} {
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
				if !isCodexModelHealthy(eval, m, !pass.disallowDegraded) {
					continue
				}
				if pass.respectAvoid && claudeCheckpointBlocked(avoid, m) {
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
		al, en, lb, fam, found := nextClaudeOfflineLadderTarget(curEnum, curLabel, curReq, nil)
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
			if best, found := pickBestClaudeAtRank(eval, req.Models, r, curEnum, avoidSet, pass.disallowDegraded); found {
				return best.ModelEnum, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), "anthropic",
					fmt.Sprintf("claude vertical escalation R%d->R%d -> %s", curRank, r, best.ModelEnum), false, true
			}
		}
	}
	return "", "", "", "", "", false, false
}

func selectNextClaudeAnnealRung(req AnnealingRequest, models []lsclient.ModelInfo) (alias, enum, label, family, note string, ok bool) {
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
		for i := len(DefaultClaudeEscalationLadder) - 1; i >= 0; i-- {
			cand := DefaultClaudeEscalationLadder[i]
			rk, _ := InferClaudeModelRank(cand, cand, cand)
			if rk < curRank && rk >= minRank && !strings.EqualFold(cand, curEnum) {
				return cand, cand, cand, "anthropic", fmt.Sprintf("claude top-down anneal R%d->R%d (%s -> %s)", curRank, rk, curDisplay, cand), true
			}
		}
		return "", "", "", "", "", false
	}

	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, time.Time{}, nonEmpty(strings.TrimSpace(req.ModelProfile), "claude"))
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
			if best, found := pickBestClaudeAtRank(eval, models, r, curEnum, nil, disallowDeg); found {
				return best.ModelEnum, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), "anthropic",
					fmt.Sprintf("claude top-down anneal R%d->R%d (%s -> %s)", curRank, r, curDisplay, best.ModelEnum), true
			}
		}
	}
	return "", "", "", "", "", false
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
	if _, known := openCodeKnownProviders[provider]; !known {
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
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return false
	}
	if hasAntigravityModelMarker(trimmed) {
		return true
	}
	low := strings.ToLower(trimmed)
	return strings.HasPrefix(low, "composer-") || low == "composer"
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
	if prof == "opencode" {
		return hasOpenCode || len(models) > 0
	}
	return hasOpenCode
}

func openCodeModelFamily(label, enum, requested string) string {
	for _, cand := range []string{enum, requested, label} {
		if prov, slug, ok := splitOpenCodeProviderModel(cand); ok {
			if fam := openCodeKnownProviders[prov]; fam != "" {
				return fam
			}
			if strings.HasPrefix(strings.ToLower(slug), "anthropic/") || strings.Contains(strings.ToLower(slug), "claude") {
				return "anthropic"
			}
			if strings.HasPrefix(strings.ToLower(slug), "google/") || strings.Contains(strings.ToLower(slug), "gemini") {
				return "google"
			}
			if strings.HasPrefix(strings.ToLower(slug), "openai/") || strings.Contains(strings.ToLower(slug), "gpt") {
				return "openai"
			}
			if fam := inferModelFamily(slug, slug, ""); fam != "other" {
				return fam
			}
			return prov
		}
	}
	return inferModelFamily(label, enum, requested)
}

func stripOpenCodeSlug(s string) string {
	if _, slug, ok := splitOpenCodeProviderModel(s); ok {
		if idx := strings.IndexByte(slug, '/'); idx > 0 && idx < len(slug)-1 {
			// e.g. openrouter/anthropic/claude-sonnet-4 -> claude-sonnet-4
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
	if rk, ok := InferCodexModelRank(label, slugEnum, slugReq); ok {
		return rk, true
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
	switch {
	case containsAny(joined, "gemini-3.1-pro", "gemini 3.1 pro"):
		return "gemini-3.1-pro"
	case containsAny(joined, "gemini-3-pro", "gemini 3 pro"):
		return "gemini-3-pro"
	case containsAny(joined, "gemini-3-flash", "gemini 3 flash"):
		return "gemini-3-flash"
	case containsAny(joined, "gemini-2.5-pro", "gemini 2.5 pro"):
		return "gemini-2.5-pro"
	case containsAny(joined, "gemini-2.5-flash", "gemini 2.5 flash"):
		return "gemini-2.5-flash"
	case tok["gemini"]:
		return "gemini"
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
		return CostTierFromRank(rank), true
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
	score := 0
	switch {
	case containsAny(s, "claude-opus-5-5", "claude-opus-5.5", "claude-4.6-opus"):
		score += 90
	case containsAny(s, "gpt-5.4"):
		score += 85
	case containsAny(s, "claude-sonnet-5-5", "claude-sonnet-5.5", "claude-4.6-sonnet"):
		score += 80
	case containsAny(s, "gemini-3-flash", "gemini 3 flash"):
		score += 75
	case containsAny(s, "gemini-3.1-pro", "gemini 3.1 pro"):
		score += 72
	case containsAny(s, "gpt-5.3-codex"):
		score += 70
	case containsAny(s, "claude-haiku-5-5", "claude-haiku-5.5", "claude-4.5-haiku"):
		score += 68
	case containsAny(s, "gpt-5.2-codex"):
		score += 65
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
			func(m lsclient.ModelInfo) bool {
				return strings.EqualFold(strings.TrimSpace(m.ModelEnum), cand)
			},
			func(m lsclient.ModelInfo) bool {
				return strings.EqualFold(strings.TrimSpace(m.Label), cand)
			},
			func(m lsclient.ModelInfo) bool {
				return slices.ContainsFunc(m.AliasHints, func(h string) bool { return strings.EqualFold(strings.TrimSpace(h), candLow) })
			},
			func(m lsclient.ModelInfo) bool {
				return IsOpenCodeModelID(cand) && strings.Contains(strings.ToLower(m.ModelEnum), candLow)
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
	if tier := NormalizeCostTier(req.CostTier); tier != "" {
		if req.Role == RoleWorker && tier == CostTierComplex && req.WorkerWidth >= 6 {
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
		if req.Role == RoleWorker && tier == CostTierComplex && req.WorkerWidth >= 6 {
			return CostTierStandard
		}
		return tier
	}
	if rk, ok := InferOpenCodeModelRank(requestedTrim, requestedTrim, requestedTrim); ok {
		return CostTierFromRank(rk)
	}
	if tier := quotaClassDefaultTier[EffectiveQuotaClass(req.QuotaClass, req.Role)]; tier != "" {
		if req.Role == RoleWorker && tier == CostTierComplex && req.WorkerWidth >= 6 {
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

func compareOpenCodeCandidates(eval *cascadeEvalContext, a, b lsclient.ModelInfo) int {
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
		cmp.Compare(openCodeCapabilityAffinity(a), openCodeCapabilityAffinity(b)),
		cmp.Compare(aQuota, bQuota),
		cmp.Compare(b.ModelEnum, a.ModelEnum),
	)
}

func pickBestOpenCodeAtRank(eval *cascadeEvalContext, models []lsclient.ModelInfo, targetRank int, excludeEnum string, avoid map[string]bool, disallowDegraded bool) (lsclient.ModelInfo, bool) {
	var best lsclient.ModelInfo
	found := false
	for _, m := range models {
		if excludeEnum != "" && strings.EqualFold(strings.TrimSpace(m.ModelEnum), excludeEnum) {
			continue
		}
		if inferOpenCodeModelRank(m) != targetRank {
			continue
		}
		if !isCodexModelHealthy(eval, m, !disallowDegraded) {
			continue
		}
		if openCodeCheckpointBlocked(avoid, m) {
			continue
		}
		if !found || compareOpenCodeCandidates(eval, m, best) > 0 {
			best, found = m, true
		}
	}
	return best, found
}

func selectOpenCodeModelForTier(eval *cascadeEvalContext, models []lsclient.ModelInfo, tier string, avoidCheckpoints []string) (lsclient.ModelInfo, bool) {
	avoid := makeHostAvoidCheckpointSet(avoidCheckpoints, InferOpenCodeCheckpoint)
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
			if best, ok := pickBestOpenCodeAtRank(eval, models, rank, "", avoidSet, pass.disallowDegraded); ok {
				return best, true
			}
		}
	}
	return lsclient.ModelInfo{}, false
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
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), "opencode")
	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, req.Now, effProfile)
	requestedTrim := strings.TrimSpace(req.Requested)
	isAuto := req.IsAuto || requestedTrim == "" || strings.EqualFold(requestedTrim, "auto") || strings.HasPrefix(strings.ToLower(requestedTrim), "auto:")

	if !isAuto && (!IsLiteCascadeQuery(requestedTrim) || req.StrictPin) && !req.AllowSpillover {
		if m, ok := matchOpenCodeModelInCatalog(models, requestedTrim); ok {
			return openCodeDecisionFromModel(eval, m, m.ModelEnum, "pinned", false, false, "", ""), nil
		}
		return CascadeDecision{}, fmt.Errorf("model %q not found in live OpenCode catalog", requestedTrim)
	}

	if !isAuto && !IsLiteCascadeQuery(requestedTrim) && IsOpenCodeModelID(requestedTrim) {
		if m, ok := matchOpenCodeModelInCatalog(models, requestedTrim); ok && isCodexModelHealthy(eval, m, false) {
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
		hardFloorPct: DefaultHardQuotaFloorPct,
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
				if r == "" {
					continue
				}
				return r, r, r, openCodeModelFamily(r, r, r), true
			}
			return "", "", "", "", false
		}
	}
	for _, nr := range ladder {
		r := strings.TrimSpace(nr)
		if r == "" {
			continue
		}
		if rk, known := InferOpenCodeModelRank(r, r, r); (known && rk > curRank) || (!known && !strings.EqualFold(r, curID)) {
			return r, r, r, openCodeModelFamily(r, r, r), true
		}
	}
	return "", "", "", "", false
}

func selectNextOpenCodeVerticalRung(req VerticalEscalationRequest) (alias, enum, label, family, note string, fallbackFrom3P, ok bool) {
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
			al, en, lb, fam, found := nextOpenCodeOfflineLadderTarget(curEnum, curLabel, curReq, req.CustomLadder)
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
		for _, pass := range []struct{ respectAvoid, disallowDegraded bool }{
			{true, true},
			{false, true},
			{false, false},
		} {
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
				if !isCodexModelHealthy(eval, m, !pass.disallowDegraded) {
					continue
				}
				if pass.respectAvoid && openCodeCheckpointBlocked(avoid, m) {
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
		al, en, lb, fam, found := nextOpenCodeOfflineLadderTarget(curEnum, curLabel, curReq, nil)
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
			if best, found := pickBestOpenCodeAtRank(eval, req.Models, r, curEnum, avoidSet, pass.disallowDegraded); found {
				fam := openCodeModelFamily(best.Label, best.ModelEnum, best.ModelEnum)
				return best.ModelEnum, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), fam,
					fmt.Sprintf("opencode vertical escalation R%d->R%d -> %s", curRank, r, best.ModelEnum), false, true
			}
		}
	}
	return "", "", "", "", "", false, false
}

func selectNextOpenCodeAnnealRung(req AnnealingRequest, models []lsclient.ModelInfo) (alias, enum, label, family, note string, ok bool) {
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
		for i := len(DefaultOpenCodeEscalationLadder) - 1; i >= 0; i-- {
			cand := DefaultOpenCodeEscalationLadder[i]
			rk, _ := InferOpenCodeModelRank(cand, cand, cand)
			if rk < curRank && rk >= minRank && !strings.EqualFold(cand, curEnum) {
				fam := openCodeModelFamily(cand, cand, cand)
				return cand, cand, cand, fam, fmt.Sprintf("opencode top-down anneal R%d->R%d (%s -> %s)", curRank, rk, curDisplay, cand), true
			}
		}
		return "", "", "", "", "", false
	}

	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, time.Time{}, nonEmpty(strings.TrimSpace(req.ModelProfile), "opencode"))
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
			if best, found := pickBestOpenCodeAtRank(eval, models, r, curEnum, nil, disallowDeg); found {
				fam := openCodeModelFamily(best.Label, best.ModelEnum, best.ModelEnum)
				return best.ModelEnum, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), fam,
					fmt.Sprintf("opencode top-down anneal R%d->R%d (%s -> %s)", curRank, r, curDisplay, best.ModelEnum), true
			}
		}
	}
	return "", "", "", "", "", false
}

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
	if hasAntigravityModelMarker(trimmed) || IsOpenCodeModelID(trimmed) {
		return true
	}
	if strings.Contains(strings.ToUpper(trimmed), "MODEL_") {
		return true
	}
	if _, _, _, _, isAGCanon := CanonicalModelSpec(trimmed); isAGCanon {
		return true
	}
	return false
}

func isCursorAutoModelInfo(m lsclient.ModelInfo) bool {
	e := strings.ToLower(strings.TrimSpace(m.ModelEnum))
	l := strings.ToLower(strings.TrimSpace(m.Label))
	return e == "auto" || (e == "" && l == "auto")
}

// IsCursorModelID reports whether s identifies a uniquely-Cursor model slug
// (e.g. composer-*, claude-*, gemini-* without Antigravity markers or slash-prefixed
// OpenCode provider/model slugs). Bare "auto" and Codex/OpenAI "gpt-*" IDs return
// false unless disambiguated by ModelProfile=="cursor" in IsCursorModelCatalog.
func IsCursorModelID(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || strings.Contains(trimmed, "/") || strings.EqualFold(trimmed, "auto") || strings.HasPrefix(strings.ToLower(trimmed), "auto:") {
		return false
	}
	if hasNonCursorInternalMarker(trimmed) || IsCodexModelID(trimmed) {
		return false
	}
	low := strings.ToLower(trimmed)
	if strings.HasPrefix(low, "composer-") || low == "composer" {
		return true
	}
	if strings.HasPrefix(low, "claude-") || strings.HasPrefix(low, "gemini-") {
		return true
	}
	tok := tokenizeModelText(low)
	if tok["composer"] {
		return true
	}
	return tok["claude"] && (tok["sonnet"] || tok["opus"] || tok["haiku"])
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
	switch {
	case containsAny(joined, "composer-2", "composer 2"):
		return "composer-2"
	case containsAny(joined, "composer-1.5", "composer 1.5"):
		return "composer-1.5"
	case containsAny(joined, "composer-1", "composer 1") || tok["composer"]:
		return "composer"
	case containsAny(joined, "claude-4.6-opus", "claude 4.6 opus", "opus-4.6", "opus 4.6"):
		return "claude-4.6-opus"
	case containsAny(joined, "claude-4.6-sonnet", "claude 4.6 sonnet", "sonnet-4.6", "sonnet 4.6"):
		return "claude-4.6-sonnet"
	case containsAny(joined, "claude-4.5-opus", "claude 4.5 opus", "opus-4.5", "opus 4.5"):
		return "claude-4.5-opus"
	case containsAny(joined, "claude-4.5-sonnet", "claude 4.5 sonnet", "sonnet-4.5", "sonnet 4.5"):
		return "claude-4.5-sonnet"
	case containsAny(joined, "claude-4.5-haiku", "claude 4.5 haiku", "haiku-4.5", "haiku 4.5") || tok["haiku"]:
		return "claude-haiku"
	case tok["opus"]:
		return "claude-opus"
	case tok["sonnet"]:
		return "claude-sonnet"
	case containsAny(joined, "gemini-3.1-pro", "gemini 3.1 pro"):
		return "gemini-3.1-pro"
	case containsAny(joined, "gemini-3-pro", "gemini 3 pro"):
		return "gemini-3-pro"
	case containsAny(joined, "gemini-3-flash", "gemini 3 flash"):
		return "gemini-3-flash"
	case containsAny(joined, "gemini-2.5-pro", "gemini 2.5 pro"):
		return "gemini-2.5-pro"
	case containsAny(joined, "gemini-2.5-flash", "gemini 2.5 flash"):
		return "gemini-2.5-flash"
	case tok["gemini"]:
		return "gemini"
	default:
		return "cursor"
	}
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
		return CostTierFromRank(rank), true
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
	score := 0
	switch {
	case containsAny(s, "claude-4.6-opus-max", "claude 4.6 opus max"):
		score += 90
	case containsAny(s, "claude-4.6-opus", "claude 4.6 opus"):
		score += 85
	case containsAny(s, "claude-4.6-sonnet", "claude 4.6 sonnet"):
		score += 80
	case containsAny(s, "gemini-3-flash", "gemini 3 flash"):
		score += 75
	case containsAny(s, "composer-2-fast", "composer 2 fast"):
		score += 72
	case containsAny(s, "gemini-3.1-pro", "gemini 3.1 pro"):
		score += 68
	case containsAny(s, "composer-2", "composer 2"):
		score += 64
	case containsAny(s, "claude-4.5-haiku", "haiku"):
		score += 60
	case IsCodexModelID(s):
		switch {
		case containsAny(s, "gpt-5.4"):
			score += 65
		case containsAny(s, "gpt-5.3-codex"):
			score += 60
		case containsAny(s, "gpt-5.2-codex"):
			score += 55
		case containsAny(s, "gpt-5.1-codex"):
			score += 50
		case containsAny(s, "o3-pro", "o3"):
			score += 48
		case containsAny(s, "o4-mini", "mini"):
			score += 40
		default:
			score += 45
		}
	}
	if m.IsDefault {
		score += 5
	}
	return score
}

func matchCursorModelInCatalog(models []lsclient.ModelInfo, query string) (lsclient.ModelInfo, bool) {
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
				return !isCursorAutoModelInfo(m) && (IsCursorModelID(cand) || IsCodexModelID(cand)) &&
					strings.Contains(strings.ToLower(m.ModelEnum), candLow)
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

func inferCursorTargetTier(requestedTrim string, req CascadeRequest) string {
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
	if IsCursorModelID(requestedTrim) || IsCodexModelID(requestedTrim) {
		return CostTierFromRank(inferCursorModelRankForRef(requestedTrim, requestedTrim, requestedTrim))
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

func compareCursorCandidates(eval *cascadeEvalContext, a, b lsclient.ModelInfo) int {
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
	codexCmp := 0
	if IsCodexModelID(a.ModelEnum) && IsCodexModelID(b.ModelEnum) {
		codexCmp = codexmodel.Compare(a, b)
	}
	return cmp.Or(
		cmp.Compare(cursorCapabilityAffinity(a), cursorCapabilityAffinity(b)),
		codexCmp,
		cmp.Compare(aQuota, bQuota),
		cmp.Compare(b.ModelEnum, a.ModelEnum),
	)
}

func pickBestCursorAtRank(eval *cascadeEvalContext, models []lsclient.ModelInfo, targetRank int, excludeEnum string, avoid map[string]bool, disallowDegraded bool) (lsclient.ModelInfo, bool) {
	var best lsclient.ModelInfo
	found := false
	for _, m := range models {
		if isCursorAutoModelInfo(m) {
			continue
		}
		if excludeEnum != "" && strings.EqualFold(strings.TrimSpace(m.ModelEnum), excludeEnum) {
			continue
		}
		if inferCursorModelRank(m) != targetRank {
			continue
		}
		if !isCodexModelHealthy(eval, m, !disallowDegraded) {
			continue
		}
		if len(avoid) > 0 && avoid[InferModelCheckpoint(m.Label, m.ModelEnum, "")] {
			continue
		}
		if !found || compareCursorCandidates(eval, m, best) > 0 {
			best, found = m, true
		}
	}
	return best, found
}

func selectCursorModelForTier(eval *cascadeEvalContext, models []lsclient.ModelInfo, tier string, avoidCheckpoints []string) (lsclient.ModelInfo, bool) {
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
			if best, ok := pickBestCursorAtRank(eval, models, rank, "", avoidSet, pass.disallowDegraded); ok {
				return best, true
			}
		}
	}
	return lsclient.ModelInfo{}, false
}

func resolveCursorCascade(models []lsclient.ModelInfo, req CascadeRequest) (CascadeDecision, error) {
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), "cursor")
	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, req.Now, effProfile)
	requestedTrim := strings.TrimSpace(req.Requested)
	isAuto := req.IsAuto || requestedTrim == "" || strings.EqualFold(requestedTrim, "auto") || strings.HasPrefix(strings.ToLower(requestedTrim), "auto:")

	concrete := make([]lsclient.ModelInfo, 0, len(models))
	var autoModels []lsclient.ModelInfo
	for _, m := range models {
		if isCursorAutoModelInfo(m) {
			autoModels = append(autoModels, m)
			continue
		}
		concrete = append(concrete, m)
	}

	if !isAuto && (!IsLiteCascadeQuery(requestedTrim) || req.StrictPin) && !req.AllowSpillover {
		if m, ok := matchCursorModelInCatalog(models, requestedTrim); ok {
			return decisionFromModel(eval, m, m.ModelEnum, "pinned", false, false, "", ""), nil
		}
		return CascadeDecision{}, fmt.Errorf("model %q not found in live Cursor catalog", requestedTrim)
	}

	if !isAuto && !IsLiteCascadeQuery(requestedTrim) && (IsCursorModelID(requestedTrim) || IsCodexModelID(requestedTrim)) {
		if m, ok := matchCursorModelInCatalog(concrete, requestedTrim); ok && isCodexModelHealthy(eval, m, false) {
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
			hardFloorPct: DefaultHardQuotaFloorPct,
		}, dec), nil
	}

	// Only fall back to Cursor virtual "auto" router if no concrete models are enabled/eligible.
	for _, disallowDeg := range []bool{true, false} {
		for _, m := range autoModels {
			if isCodexModelHealthy(eval, m, !disallowDeg) {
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
	if len(ladder) == 0 || isDefaultEscalationLadder(ladder) {
		ladder = DefaultCursorEscalationLadder
	}
	curRank := inferCursorModelRankForRef(currentLabel, currentEnum, currentRequested)
	curID := nonEmpty(currentEnum, nonEmpty(currentRequested, currentLabel))
	for i, rung := range ladder {
		if strings.EqualFold(strings.TrimSpace(rung), strings.TrimSpace(curID)) ||
			strings.EqualFold(strings.TrimSpace(rung), strings.TrimSpace(currentRequested)) {
			for _, nr := range ladder[i+1:] {
				if r := strings.TrimSpace(nr); r != "" {
					return r, r, r, inferModelFamily(r, r, r), true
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
		if inferCursorModelRankForRef(r, r, r) > curRank && !strings.EqualFold(r, curID) {
			return r, r, r, inferModelFamily(r, r, r), true
		}
	}
	return "", "", "", "", false
}

func selectNextCursorVerticalRung(req VerticalEscalationRequest) (alias, enum, label, family, note string, fallbackFrom3P, ok bool) {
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
		al, en, lb, fam, found := nextCursorOfflineLadderTarget(curEnum, curLabel, curReq, req.CustomLadder)
		if !found || inferCursorModelRankForRef(lb, en, al) > maxRank {
			return "", "", "", "", "", false, false
		}
		return al, en, lb, fam, "cursor vertical escalation -> " + en, false, true
	}

	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), nonEmpty(bucketsModelProfile(req.Buckets), "cursor"))
	eval := buildCascadeEvalContextWithProfile(req.Models, req.Buckets, req.Congestion, time.Time{}, effProfile)
	avoid := makeAvoidCheckpointSet(req.AvoidCheckpoints)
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
			if best, found := pickBestCursorAtRank(eval, req.Models, r, curEnum, avoidSet, pass.disallowDegraded); found {
				fam := AutoEnrollModel(best).family
				return best.ModelEnum, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), fam,
					fmt.Sprintf("cursor vertical escalation R%d->R%d -> %s", curRank, r, best.ModelEnum), false, true
			}
		}
	}
	return "", "", "", "", "", false, false
}

func selectNextCursorAnnealRung(req AnnealingRequest, models []lsclient.ModelInfo) (alias, enum, label, family, note string, ok bool) {
	curEnum := strings.TrimSpace(req.CurrentEnum)
	curLabel := strings.TrimSpace(req.CurrentLabel)
	curRank := inferCursorModelRankForRef(curLabel, curEnum, "")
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
		for i := len(DefaultCursorEscalationLadder) - 1; i >= 0; i-- {
			cand := DefaultCursorEscalationLadder[i]
			rk := inferCursorModelRankForRef(cand, cand, cand)
			if rk < curRank && rk >= minRank && !strings.EqualFold(cand, curEnum) {
				fam := inferModelFamily(cand, cand, cand)
				return cand, cand, cand, fam, fmt.Sprintf("cursor top-down anneal R%d->R%d (%s -> %s)", curRank, rk, curDisplay, cand), true
			}
		}
		return "", "", "", "", "", false
	}

	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), nonEmpty(bucketsModelProfile(req.Buckets), "cursor"))
	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, time.Time{}, effProfile)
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
			if best, found := pickBestCursorAtRank(eval, models, r, curEnum, nil, disallowDeg); found {
				fam := AutoEnrollModel(best).family
				return best.ModelEnum, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), fam,
					fmt.Sprintf("cursor top-down anneal R%d->R%d (%s -> %s)", curRank, r, curDisplay, best.ModelEnum), true
			}
		}
	}
	return "", "", "", "", "", false
}
