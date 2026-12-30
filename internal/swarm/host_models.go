package swarm

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/codexmodel"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/internal/hostw5"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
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

func (m *Manager) recoveryModelsSnapshotFiltered(guideAllowed func(enum, label, alias string) bool) []lsclient.ModelInfo {
	return applyGuideFilterToModels(m.recoveryModelsSnapshot(), guideAllowed)
}

// A catalog can outlive its request while peer selection or host I/O is in
// progress. Reserve both sequences in the same order, without holding locks
// across the fetch. A rejected response must never drive model selection.
type catalogObservation struct {
	buckets              *BucketQuotaController
	families             *FamilyQuotaController
	bucketSeq, familySeq uint64
}

func (m *Manager) beginCatalogObservation() catalogObservation {
	m.catalogObservationMu.Lock()
	defer m.catalogObservationMu.Unlock()
	return catalogObservation{
		buckets: m.bucketCtrl, families: m.quotaCtrl,
		bucketSeq: m.bucketCtrl.BeginObservation(),
		familySeq: m.quotaCtrl.BeginObservation(),
	}
}

func (o catalogObservation) current(models []lsclient.ModelInfo) []lsclient.ModelInfo {
	if o.buckets != nil && o.bucketSeq < o.buckets.LastObservationSeq() {
		return o.buckets.ModelsSnapshot()
	}
	if o.families != nil && o.familySeq < o.families.LastObservationSeq() {
		return nil
	}
	return models
}

func (o catalogObservation) apply(models []lsclient.ModelInfo) []lsclient.ModelInfo {
	if len(models) == 0 {
		return nil
	}
	if o.buckets != nil && !o.buckets.UpdateFromModelsSeq(o.bucketSeq, models) {
		return o.buckets.ModelsSnapshot()
	}
	if o.families != nil && !o.families.UpdateFromModelsSeq(o.familySeq, models) {
		return o.buckets.ModelsSnapshot()
	}
	return models
}

func (m *Manager) refreshRecoveryModels(ctx context.Context, codex bool) []lsclient.ModelInfo {
	if m.ls == nil {
		return nil
	}
	obs := m.beginCatalogObservation()
	models, err := m.ls.GetModels(ctx)
	if err != nil || len(models) == 0 {
		if m.bucketCtrl != nil && (codex || IsCodexModelCatalog(m.bucketCtrl.ModelsSnapshot())) {
			m.bucketCtrl.ForgetModelsSnapshotSeq(obs.bucketSeq)
		}
		return obs.current(nil)
	}
	return obs.apply(models)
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

// ============================================================================
// Shared Host-Catalog Candidate & Matching Adapters
// ============================================================================

type hostCandidateSpec struct {
	rankFn     func(lsclient.ModelInfo) int
	affinityFn func(lsclient.ModelInfo) int
	avoidFn    func(lsclient.ModelInfo) bool
	skipFn     func(lsclient.ModelInfo) bool
	exclude    string
}

func buildHostCandidates(eval *cascadeEvalContext, models []lsclient.ModelInfo, spec hostCandidateSpec) []placement.ModelCandidate {
	out := make([]placement.ModelCandidate, len(models))
	for i, m := range models {
		excluded := (spec.skipFn != nil && spec.skipFn(m)) ||
			(spec.exclude != "" && strings.EqualFold(strings.TrimSpace(m.ModelEnum), spec.exclude))
		var bucketFrozen, degraded, quotaKnown bool
		var recent429s int
		quotaPct := 100.0
		if m.QuotaKnown {
			quotaKnown, quotaPct = true, m.QuotaPct
		}
		if eval != nil {
			if bv := eval.bucketOfModel(m); bv != nil {
				bucketFrozen = eval.isBucketFrozenForFloor(bv, HardQuotaFloorPctForFamily(bv.meta.Family)) || isBucketRateLimited429(bv)
				recent429s = bv.recent429s
				if !quotaKnown && bv.quotaKnown {
					quotaKnown, quotaPct = true, bv.quotaPct
				}
			}
			degraded = eval.cong.IsDegraded(m.ModelEnum, m.Label)
		}
		aff := 0
		if spec.affinityFn != nil {
			aff = spec.affinityFn(m)
		}
		avoid := spec.avoidFn != nil && spec.avoidFn(m)
		out[i] = placement.ModelCandidate{
			Index:        i,
			Enum:         m.ModelEnum,
			Rank:         spec.rankFn(m),
			Disabled:     m.Disabled,
			BucketFrozen: bucketFrozen,
			Recent429s:   recent429s,
			Degraded:     degraded,
			QuotaKnown:   quotaKnown,
			QuotaPct:     quotaPct,
			Affinity:     aff,
			Avoid:        avoid,
			Excluded:     excluded,
		}
	}
	return out
}

func matchHostModelInCatalog(models []lsclient.ModelInfo, query string, stripEffort func(string) string, allowSubstring func(m lsclient.ModelInfo, cand string) bool) (lsclient.ModelInfo, bool) {
	q := strings.TrimSpace(query)
	if q == "" {
		return lsclient.ModelInfo{}, false
	}
	base := q
	if stripEffort != nil {
		base = stripEffort(q)
	}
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
				return allowSubstring != nil && allowSubstring(m, cand) && strings.Contains(strings.ToLower(m.ModelEnum), candLow)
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

func hasAntigravityModelMarker(s string) bool {
	// The overlap covers the longest marker. Unicode case conversion can
	// produce different byte lengths, so scan the two windows independently.
	const overlap = 64
	trimmed := strings.TrimSpace(s)
	low := faritext.Windows(faritext.Substring(strings.ToLower(trimmed)), overlap)
	upper := faritext.Windows(faritext.Substring(strings.ToUpper(trimmed)), overlap)
	for i := range max(len(low), len(upper)) {
		in := HostMarkerAntigravityInput{WholeName: len(low) == 1 && i == 0}
		if i < len(low) {
			in.Text = low[i]
		}
		if i < len(upper) {
			in.Upper = upper[i]
		}
		res, err := HostMarkerAntigravity(in)
		if err != nil || res.Ruling != "grant" {
			return false
		}
		if res.Value {
			return true
		}
	}
	return false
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

// ============================================================================
// Codex / OpenAI Host Model Adapter
// ============================================================================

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
		hasOSeriesToken(low) {
		return true
	}
	tok := tokenizeModelText(low)
	return tok["gpt"] || tok["codex"] || tok["openai"]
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
		if hasOSeriesToken(slug) && slug != "" {
			return slug
		}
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
	if m, ok := matchHostModelInCatalog(models, query, stripCodexEffortSuffix, func(_ lsclient.ModelInfo, cand string) bool {
		return IsCodexModelID(cand)
	}); ok {
		return m, true
	}
	return codexmodel.LatestFamily(models, stripCodexEffortSuffix(strings.TrimSpace(query)))
}

func isCodexModelHealthy(eval *cascadeEvalContext, m lsclient.ModelInfo, allowDegraded bool) bool {
	if m.Disabled {
		return false
	}
	var bucketFrozen, degraded bool
	var recent429s int
	if eval != nil {
		if bv := eval.bucketOfModel(m); bv != nil {
			bucketFrozen = eval.isBucketFrozenForFloor(bv, HardQuotaFloorPctForFamily(bv.meta.Family)) || isBucketRateLimited429(bv)
			recent429s = bv.recent429s
		}
		degraded = eval.cong.IsDegraded(m.ModelEnum, m.Label)
	}
	return placement.CandidateHealthy(placement.ModelCandidate{
		Disabled:     m.Disabled,
		BucketFrozen: bucketFrozen,
		Recent429s:   recent429s,
		Degraded:     degraded,
	}, allowDegraded)
}

func inferCodexTargetTier(requestedTrim string, req CascadeRequest) string {
	canonicalRank, hostRank := 0, 0
	if _, _, _, cRank, ok := CanonicalModelSpec(requestedTrim); ok {
		canonicalRank = cRank
	}
	if IsCodexModelID(requestedTrim) {
		hostRank = InferModelCostRank(requestedTrim, requestedTrim, requestedTrim)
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

func codexCapabilityAffinity(m lsclient.ModelInfo) int {
	s := strings.ToLower(strings.TrimSpace(m.ModelEnum + " " + m.Label))
	if len(s) <= 512 && utf8.ValidString(s) {
		if sc, err := hostw5.TryAppCodexCapabilityAffinity(s, m.IsDefault); err == nil {
			return int(sc)
		}
	}
	ver := parseModelVersion(s)
	vb := modelVersionBonus(ver)
	score := 0
	switch {
	case strings.Contains(s, "gpt-oss"):
		score = 100000
	case containsAny(s, "gpt-", "gpt "):
		if ver.found {
			score = 500000 + vb
		} else {
			score = 100000
		}
	case hasOSeriesToken(s) && ver.found:
		score = 200000 + vb
	default:
		score = vb
	}
	if m.IsDefault {
		score += 5
	}
	return score
}

func codexExtraCmp(models []lsclient.ModelInfo) func(a, b placement.ModelCandidate) int {
	return func(a, b placement.ModelCandidate) int {
		return codexmodel.Compare(models[a.Index], models[b.Index])
	}
}

func buildCodexCandidates(eval *cascadeEvalContext, models []lsclient.ModelInfo, excludeEnum string, avoid map[string]bool) []placement.ModelCandidate {
	exclude := ""
	if excludeEnum != "" {
		exclude = stripCodexEffortSuffix(excludeEnum)
	}
	var avoidFn func(lsclient.ModelInfo) bool
	if len(avoid) > 0 {
		avoidFn = func(m lsclient.ModelInfo) bool { return avoid[InferModelCheckpoint(m.Label, m.ModelEnum, "")] }
	}
	return buildHostCandidates(eval, models, hostCandidateSpec{
		rankFn:     func(m lsclient.ModelInfo) int { return InferModelCostRank(m.Label, m.ModelEnum, "") },
		affinityFn: codexCapabilityAffinity,
		avoidFn:    avoidFn,
		exclude:    exclude,
	})
}

func selectCodexModelForTier(eval *cascadeEvalContext, models []lsclient.ModelInfo, tier string, avoidCheckpoints []string) (lsclient.ModelInfo, bool) {
	avoid := makeAvoidCheckpointSet(avoidCheckpoints)
	cands := buildCodexCandidates(eval, models, "", avoid)
	best, ok := placement.SelectForTier(cands, tier, codexExtraCmp(models))
	if !ok {
		return lsclient.ModelInfo{}, false
	}
	return models[best.Index], true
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

func selectCodexEligibleForTier(eval *cascadeEvalContext, models []lsclient.ModelInfo, tier string, avoidCheckpoints []string, guideAllowed func(enum, label, alias string) bool) (lsclient.ModelInfo, string, bool) {
	work := models
	cloned := false
	for range len(models) {
		best, ok := selectCodexModelForTier(eval, work, tier, avoidCheckpoints)
		if !ok {
			return lsclient.ModelInfo{}, "", false
		}
		outEnum := codexEnumWithTierEffort(best, tier)
		if !best.Disabled && guidePermits(guideAllowed, outEnum, nonEmpty(best.Label, best.ModelEnum), best.ModelEnum) {
			return best, outEnum, true
		}
		if !cloned {
			work = slices.Clone(models)
			cloned = true
		}
		disabledAny := false
		for i := range work {
			if !work[i].Disabled && strings.EqualFold(work[i].ModelEnum, best.ModelEnum) {
				work[i].Disabled = true
				disabledAny = true
			}
		}
		if !disabledAny {
			return lsclient.ModelInfo{}, "", false
		}
	}
	return lsclient.ModelInfo{}, "", false
}

func resolveCodexCascade(models []lsclient.ModelInfo, req CascadeRequest) (CascadeDecision, error) {
	if req.ModelsExplicit && len(models) == 0 {
		return CascadeDecision{}, fmt.Errorf("%w: no eligible live Codex model in explicit catalog for %q", errNoGuideModel, req.Requested)
	}
	models = applyGuideFilterToModels(models, req.GuideAllowed)
	eval := buildCascadeEvalContext(models, req.Buckets, req.Congestion, req.Now)
	requestedTrim := strings.TrimSpace(req.Requested)
	isAuto, _ := placement.ParseAutoRequest(requestedTrim, req.CostTier, req.IsAuto)

	if placement.ShouldUseStrictPin(requestedTrim, isAuto, req.StrictPin, req.AllowSpillover) {
		if m, ok := matchCodexModelInCatalog(models, requestedTrim); ok {
			if m.Disabled {
				return CascadeDecision{}, fmt.Errorf("%w: pinned Codex model %q is disabled or ineligible", errNoGuideModel, requestedTrim)
			}
			pinDec, err := pinnedCodexDecision(eval, m, requestedTrim, "pinned")
			if err != nil {
				return CascadeDecision{}, err
			}
			if !guidePermits(req.GuideAllowed, pinDec.Resolved.Enum, pinDec.Resolved.Label, pinDec.Alias) {
				return CascadeDecision{}, fmt.Errorf("%w: pinned Codex model %q is ineligible", errNoGuideModel, pinDec.Resolved.Enum)
			}
			return pinDec, nil
		}
		return CascadeDecision{}, fmt.Errorf("model %q not found in live Codex catalog", requestedTrim)
	}

	if !isAuto && !IsLiteCascadeQuery(requestedTrim) {
		if m, ok := matchCodexModelInCatalog(models, requestedTrim); ok && isCodexModelHealthy(eval, m, false) {
			avoid := makeAvoidCheckpointSet(req.AvoidCheckpoints)
			if len(avoid) == 0 || !avoid[InferModelCheckpoint(m.Label, m.ModelEnum, "")] {
				primDec, err := pinnedCodexDecision(eval, m, requestedTrim, "primary")
				if err != nil {
					return CascadeDecision{}, err
				}
				if guidePermits(req.GuideAllowed, primDec.Resolved.Enum, primDec.Resolved.Label, primDec.Alias) {
					return primDec, nil
				}
			}
		}
	}

	targetTier := inferCodexTargetTier(requestedTrim, req)
	best, bestEnum, ok := selectCodexEligibleForTier(eval, models, targetTier, req.AvoidCheckpoints, req.GuideAllowed)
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
	origDec := dec
	if req.WarmLease && !eval.cong.IsDegraded(stripCodexEffortSuffix(req.CurrentEnum), req.CurrentLabel) {
		current := req.CurrentEnum
		req.CurrentEnum = stripCodexEffortSuffix(req.CurrentEnum)
		dec = applyMidLeaseStickiness(eval, req, cascadeProfile{
			name:         "codex-" + targetTier,
			primaryEnum:  best.ModelEnum,
			primaryAlias: best.ModelEnum,
			hardFloorPct: HardQuotaFloorPctForFamily("openai"),
			hardFloorSet: true,
		}, dec)
		if dec.Operator == "sticky_keep" {
			if current != req.CurrentEnum {
				restoredOK := false
				if curM, found := matchCodexModelInCatalog(models, current); found && !curM.Disabled {
					_, restoredOK = catalogRouteEffort(curM, current)
				}
				if restoredOK && guidePermits(req.GuideAllowed, current, dec.Resolved.Label, dec.Alias) {
					dec.Resolved.Enum = current
					return dec, nil
				}
				dec = origDec
			} else {
				return dec, nil
			}
		}
	}
	dec.Resolved.Enum = bestEnum
	return dec, nil
}

func codexEnumWithTierEffort(model lsclient.ModelInfo, tier string) string {
	if effort := codexmodel.TierEffort(tier, model); effort != "" {
		return model.ModelEnum + ":" + effort
	}
	return model.ModelEnum
}

func selectNextCodexVerticalRung(req VerticalEscalationRequest) (alias, enum, label, family, note string, fallbackFrom3P, ok bool) {
	if req.ModelsExplicit && len(req.Models) == 0 {
		return "", "", "", "", "", false, false
	}
	req.Models = applyGuideFilterToModels(req.Models, req.GuideAllowed)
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
		start := slices.IndexFunc(req.CustomLadder, func(rung string) bool {
			base := stripCodexEffortSuffix(rung)
			return strings.EqualFold(base, stripCodexEffortSuffix(curEnum)) ||
				strings.EqualFold(base, stripCodexEffortSuffix(curReq))
		})
		for _, rung := range req.CustomLadder[start+1:] {
			candidate, found := codexRecoveryModel(eval, models, rung, req.QuotaClass, req.Role)
			if found && !strings.EqualFold(stripCodexEffortSuffix(candidate.Enum), stripCodexEffortSuffix(curEnum)) &&
				(start >= 0 || InferModelCostRank(candidate.Label, candidate.Enum, "") > curRank) &&
				guidePermits(req.GuideAllowed, candidate.Enum, candidate.Label, stripCodexEffortSuffix(candidate.Enum)) {
				return stripCodexEffortSuffix(candidate.Enum), candidate.Enum, candidate.Label, "openai", "codex vertical escalation on custom ladder -> " + candidate.Enum, false, true
			}
		}
		return "", "", "", "", "", false, false
	}
	avoid := makeAvoidCheckpointSet(req.AvoidCheckpoints)
	if req.JumpToCeiling {
		work := req.Models
		cloned := false
		for range len(req.Models) {
			cands := buildCodexCandidates(eval, work, curEnum, avoid)
			picked, r, degraded, found := placement.SelectVertical(cands, curRank, maxRank, true, codexExtraCmp(work))
			if !found {
				break
			}
			best := work[picked.Index]
			if !best.Disabled && guidePermits(req.GuideAllowed, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), best.ModelEnum) {
				suffix := ""
				if degraded {
					suffix = " (degraded fallback)"
				}
				return best.ModelEnum, best.ModelEnum, nonEmpty(best.Label, best.ModelEnum), "openai",
					fmt.Sprintf("codex jump-to-ceiling escalation R%d->R%d%s -> %s", curRank, r, suffix, best.ModelEnum), false, true
			}
			if !cloned {
				work = slices.Clone(req.Models)
				cloned = true
			}
			work[picked.Index].Disabled = true
		}
		return "", "", "", "", "", false, false
	}
	work := models
	cloned := false
	for range len(models) {
		cands := buildCodexCandidates(eval, work, curEnum, avoid)
		picked, r, _, found := placement.SelectVertical(cands, curRank, maxRank, false, codexExtraCmp(work))
		if !found {
			break
		}
		best := work[picked.Index]
		outEnum := codexEnumWithTierEffort(best, CostTierFromRank(r))
		if !best.Disabled && guidePermits(req.GuideAllowed, outEnum, nonEmpty(best.Label, best.ModelEnum), best.ModelEnum) {
			return best.ModelEnum, outEnum, nonEmpty(best.Label, best.ModelEnum), "openai",
				fmt.Sprintf("codex vertical escalation R%d->R%d -> %s", curRank, r, best.ModelEnum), false, true
		}
		if !cloned {
			work = slices.Clone(models)
			cloned = true
		}
		work[picked.Index].Disabled = true
	}
	return "", "", "", "", "", false, false
}

func selectNextCodexAnnealRung(req AnnealingRequest, models []lsclient.ModelInfo) (alias, enum, label, family, note string, ok bool) {
	if req.ModelsExplicit && len(models) == 0 {
		return "", "", "", "", "", false
	}
	models = applyGuideFilterToModels(models, req.GuideAllowed)
	curEnum := strings.TrimSpace(req.CurrentEnum)
	curLabel := strings.TrimSpace(req.CurrentLabel)
	curRank := InferModelCostRank(curLabel, curEnum, "")
	if curRank <= 1 {
		return "", "", "", "", "", false
	}
	curDisplay := nonEmpty(nonEmpty(curLabel, curEnum), nonEmpty(req.InitialModel, "current"))
	effQC := EffectiveQuotaClass(req.QuotaClass, req.Role)
	if ranks, _ := placement.AnnealTargetRanks(curRank, req.TaskCostTier, effQC, req.ReadOnly, req.AllowLiteFloor); len(ranks) == 0 {
		return "", "", "", "", "", false
	}

	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, time.Time{}, req.ModelProfile)
	models = codexRecoveryCandidates(eval, models, req.QuotaClass, req.Role, curRank-1)
	work := models
	cloned := false
	for range len(models) {
		cands := buildCodexCandidates(eval, work, curEnum, nil)
		picked, r, found := placement.SelectAnneal(cands, curRank, req.TaskCostTier, effQC, req.ReadOnly, req.AllowLiteFloor, codexExtraCmp(work))
		if !found {
			break
		}
		best := work[picked.Index]
		outEnum := codexEnumWithTierEffort(best, CostTierFromRank(r))
		if !best.Disabled && guidePermits(req.GuideAllowed, outEnum, nonEmpty(best.Label, best.ModelEnum), best.ModelEnum) {
			return best.ModelEnum, outEnum, nonEmpty(best.Label, best.ModelEnum), "openai",
				fmt.Sprintf("codex top-down anneal R%d->R%d (%s -> %s)", curRank, r, curDisplay, best.ModelEnum), true
		}
		if !cloned {
			work = slices.Clone(models)
			cloned = true
		}
		work[picked.Index].Disabled = true
	}
	return "", "", "", "", "", false
}

func codexRecoveryCandidates(eval *cascadeEvalContext, models []lsclient.ModelInfo, quotaClass, role string, maxRank int) []lsclient.ModelInfo {
	var available []lsclient.ModelInfo
	for _, model := range models {
		rank, codex := InferCodexModelRank(model.Label, model.ModelEnum, "")
		if codex && strings.TrimSpace(model.ModelEnum) != "" && (maxRank <= 0 || rank <= maxRank) &&
			eval.isModelAvailableForQuotaClass(model, quotaClass, role, eval.hardFloorForModel(model), false, false) {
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
			!eval.isModelAvailableForQuotaClass(model, quotaClass, role, eval.hardFloorForModel(model), false, false) {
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
