package swarm

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/costprof"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

func init() {
	modeltaper.SetCheckpointFallback(inferCheckpointForMatch)
	modelguide.SetCheckpointFallback(inferCheckpointForMatch)
}

func inferCheckpointForMatch(names ...string) string {
	parts := make([]string, 0, len(names))
	for _, s := range names {
		if s = strings.TrimSpace(s); s != "" {
			parts = append(parts, s)
		}
	}
	switch len(parts) {
	case 0:
		return ""
	case 1:
		return InferModelCheckpoint(parts[0], parts[0], "")
	default:
		return InferModelCheckpoint(parts[1], parts[0], strings.Join(parts[2:], " "))
	}
}

// ============================================================================
// Declarative ModelProfile Compilation (driven dynamically by modelprofile.Active)
// ============================================================================

type modelCatalogEntry struct {
	enum          string
	alias         string
	label         string
	family        string
	checkpoint    string
	icon          string
	rank          int
	bucketID      string
	wtuWeight     float64
	deprecated    bool
	eligibleRoles []string
}

func (e modelCatalogEntry) allowsRole(role string) bool {
	if len(e.eligibleRoles) == 0 {
		return true
	}
	want := strings.ToLower(strings.TrimSpace(role))
	if want == "" {
		return true
	}
	for _, r := range e.eligibleRoles {
		if strings.EqualFold(strings.TrimSpace(r), want) {
			return true
		}
	}
	return false
}

type anthVerifierStep struct {
	enum  string
	alias string
	rank  int
	think int
	order int
}

type compiledProfile struct {
	raw                      modelprofile.Profile
	models                   []modelprofile.ModelSpec
	catalogByQuery           map[string]modelCatalogEntry
	entryByUpperEnum         map[string]modelCatalogEntry
	canonicalAliasByEnum     map[string]string
	iconAliases              map[string]string
	iconAliasKeys            []string
	enumBucketHints          map[string]string
	bucketHints              map[string]BucketMeta
	bucketSpecByLow          map[string]modelprofile.BucketSpec
	checkpointWTUWeight      map[string]float64
	opAMap                   map[string][]cascadeRung
	opBChainMap              map[string][]string
	opCMap                   map[string][]cascadeRung
	opDSubMap                map[string][]string
	outageFBMap              map[string][]string
	liteMatchers             []string
	nextGenLiteMatchers      []string
	nonGoogleMarkers         []string
	nonOpenAIMarkers         []string
	googleByRank             map[int][]string
	anthPrimaryByRank        map[int][]string
	anthPeerByRank           map[int][]string
	anthVerifierLadder       []anthVerifierStep
	primaryAnthCheckpoint    string
	openaiPrimaryByRank      map[int][]string
	openaiPeerByRank         map[int][]string
	openaiVerifierLadder     []anthVerifierStep
	primaryOpenAICheckpoint  string
	has3POpenAI              bool
	flashTrustRungs          []cascadeRung
	wtuOffloadRungs          []cascadeRung
	r2FlashTrustRungs        []cascadeRung
	r2SecondaryFallbackRungs []cascadeRung
	liteSpilloverCandidates  []modelCatalogEntry
	orchestratorEnums        map[string]bool
	thinkingEffortLadders    map[string][]string
	thinkingCheckpointByEnum map[string]string
	nextModelTierEnums       []string
	defaultLiteModel         modelprofile.ModelSpec
	hasDefaultLiteModel      bool
	f5MatchEntries           []costprof.F5MatchEntryIn
}

var ambiguousSubTokens = map[string]bool{
	"pro": true, "max": true, "min": true, "low": true, "med": true, "medium": true,
	"high": true, "xhigh": true, "mini": true, "nano": true, "spark": true, "other": true,
}

func specEnum(s modelprofile.ModelSpec) string {
	return nonEmpty(strings.TrimSpace(s.Code), strings.TrimSpace(s.Alias))
}
func specAlias(s modelprofile.ModelSpec) string {
	return nonEmpty(strings.TrimSpace(s.Alias), strings.TrimSpace(s.Code))
}

var (
	compiledProfileMu  sync.RWMutex
	compiledProfileCur *compiledProfile
)

func currentCompiledProfile() *compiledProfile {
	p := modelprofile.Active()
	compiledProfileMu.RLock()
	cached := compiledProfileCur
	compiledProfileMu.RUnlock()
	if cached != nil && profilesEqual(cached.raw, p) {
		return cached
	}
	fresh := compileProfile(p)
	compiledProfileMu.Lock()
	compiledProfileCur = fresh
	compiledProfileMu.Unlock()
	return fresh
}

func profilesEqual(a, b modelprofile.Profile) bool {
	if a.Name != b.Name || a.HostBrand != b.HostBrand || a.CongestionROPath != b.CongestionROPath || a.CongestionRWPath != b.CongestionRWPath || a.CongestionAsyncSWR != b.CongestionAsyncSWR ||
		len(a.Models) != len(b.Models) || len(a.Buckets) != len(b.Buckets) || len(a.CascadeProfiles) != len(b.CascadeProfiles) ||
		!slices.Equal(a.DefaultEscalationLadder, b.DefaultEscalationLadder) || !slices.Equal(a.LiteMatchers, b.LiteMatchers) || !slices.Equal(a.NextGenLiteMatchers, b.NextGenLiteMatchers) ||
		!maps.Equal(a.TierDefaults, b.TierDefaults) || !maps.Equal(a.IconAliases, b.IconAliases) {
		return false
	}
	for i, ma := range a.Models {
		mb := b.Models[i]
		if ma.Code != mb.Code || ma.Alias != mb.Alias || ma.Label != mb.Label || ma.Family != mb.Family || ma.Checkpoint != mb.Checkpoint || ma.Icon != mb.Icon ||
			ma.Rank != mb.Rank || ma.BucketID != mb.BucketID || ma.WTUWeight != mb.WTUWeight || ma.Deprecated != mb.Deprecated ||
			!slices.Equal(ma.EligibleRoles, mb.EligibleRoles) || !slices.Equal(ma.Aliases, mb.Aliases) || !slices.Equal(ma.OpA, mb.OpA) ||
			!slices.Equal(ma.OpB, mb.OpB) || !slices.Equal(ma.OpC, mb.OpC) || !slices.Equal(ma.OpD, mb.OpD) || !slices.Equal(ma.OutageFallbacks, mb.OutageFallbacks) {
			return false
		}
	}
	for i, ba := range a.Buckets {
		bb := b.Buckets[i]
		if ba.BucketID != bb.BucketID || ba.Family != bb.Family || ba.Unit != bb.Unit || ba.Window != bb.Window || ba.Capacity != bb.Capacity || ba.Role != bb.Role ||
			!slices.Equal(ba.Families, bb.Families) || !slices.Equal(ba.Roles, bb.Roles) {
			return false
		}
	}
	for k, ca := range a.CascadeProfiles {
		if cb, ok := b.CascadeProfiles[k]; !ok || ca.DefaultPrimary != cb.DefaultPrimary || ca.IsAnthropic != cb.IsAnthropic || ca.Is3P != cb.Is3P || ca.ScoreEligible != cb.ScoreEligible || !slices.Equal(ca.OpA, cb.OpA) || !slices.Equal(ca.OpC, cb.OpC) {
			return false
		}
	}
	return true
}

func compileProfile(p modelprofile.Profile) *compiledProfile {
	nM, nB := len(p.Models), len(p.Buckets)
	cp := &compiledProfile{
		raw: p, models: p.Models, catalogByQuery: make(map[string]modelCatalogEntry, nM*4), entryByUpperEnum: make(map[string]modelCatalogEntry, nM),
		canonicalAliasByEnum: make(map[string]string, nM), iconAliases: make(map[string]string, len(p.IconAliases)), enumBucketHints: make(map[string]string, nM),
		bucketHints: make(map[string]BucketMeta, nB), bucketSpecByLow: make(map[string]modelprofile.BucketSpec, nB), checkpointWTUWeight: make(map[string]float64, nM),
		opAMap: make(map[string][]cascadeRung, nM), opBChainMap: make(map[string][]string, nM), opCMap: make(map[string][]cascadeRung, nM),
		opDSubMap: make(map[string][]string, nM), outageFBMap: make(map[string][]string, nM), googleByRank: map[int][]string{},
		anthPrimaryByRank: map[int][]string{}, anthPeerByRank: map[int][]string{}, openaiPrimaryByRank: map[int][]string{},
		openaiPeerByRank: map[int][]string{}, orchestratorEnums: map[string]bool{}, thinkingEffortLadders: map[string][]string{}, thinkingCheckpointByEnum: map[string]string{},
	}
	for _, b := range p.Buckets {
		if bid := strings.TrimSpace(b.BucketID); bid != "" {
			cp.bucketSpecByLow[strings.ToLower(bid)] = b
			cp.bucketHints[bid] = BucketMeta{BucketID: bid, Family: strings.ToLower(strings.TrimSpace(b.Family)), Families: b.AllFamilies(), Unit: strings.TrimSpace(b.Unit), Window: strings.TrimSpace(b.Window), Capacity: b.Capacity, IsStaticHint: true}
		}
	}
	appendLow := func(items []string) (out []string) {
		for _, item := range items {
			if low := strings.ToLower(strings.TrimSpace(item)); low != "" {
				out = append(out, low)
			}
		}
		return out
	}
	cp.liteMatchers = appendLow(p.LiteMatchers)
	if len(cp.liteMatchers) == 0 {
		cp.liteMatchers = appendLow(modelprofile.PublicDefault().LiteMatchers)
	}
	cp.nextGenLiteMatchers = appendLow(p.NextGenLiteMatchers)
	for k, v := range p.IconAliases {
		if ck, cv := strings.ToLower(strings.TrimSpace(k)), strings.ToLower(strings.TrimSpace(v)); ck != "" && cv != "" {
			cp.iconAliases[ck], cp.iconAliasKeys = cv, append(cp.iconAliasKeys, ck)
		}
	}
	slices.Sort(cp.iconAliasKeys)
	inModels, validSpecs, validEntries := make([]costprof.F5ModelSpecIn, 0, nM), make([]modelprofile.ModelSpec, 0, nM), make([]modelCatalogEntry, 0, nM)
	cp.f5MatchEntries = make([]costprof.F5MatchEntryIn, 0, nM)
	for idx, s := range p.Models {
		enum := specEnum(s)
		if enum == "" {
			continue
		}
		alias, fam, ckpt := specAlias(s), strings.ToLower(strings.TrimSpace(s.Family)), strings.ToLower(strings.TrimSpace(s.Checkpoint))
		label, weight := nonEmpty(strings.TrimSpace(s.Label), alias), s.WTUWeight
		if weight <= 0 {
			weight = 1.0
		}
		entry := modelCatalogEntry{
			enum: enum, alias: alias, label: label, family: fam, checkpoint: ckpt, icon: strings.ToLower(strings.TrimSpace(s.Icon)),
			rank: s.Rank, bucketID: strings.TrimSpace(s.BucketID), wtuWeight: weight, deprecated: s.Deprecated, eligibleRoles: slices.Clone(s.EligibleRoles),
		}
		upperEnum := strings.ToUpper(enum)
		cp.entryByUpperEnum[upperEnum], cp.canonicalAliasByEnum[upperEnum] = entry, alias
		if entry.bucketID != "" {
			cp.enumBucketHints[upperEnum] = entry.bucketID
		}
		for _, key := range append([]string{alias, enum, label}, s.Aliases...) {
			if k := strings.ToLower(strings.TrimSpace(key)); k != "" {
				cp.catalogByQuery[k] = entry
			}
		}
		if ckpt != "" && s.WTUWeight > 0 && cp.checkpointWTUWeight[ckpt] == 0 {
			cp.checkpointWTUWeight[ckpt] = s.WTUWeight
		}
		isOrch := strings.Contains(strings.ToLower(alias+" "+label+" "+enum), "orchestrator")
		if isOrch {
			cp.orchestratorEnums[upperEnum] = true
		}
		for _, m := range []struct {
			src []string
			dst map[string][]cascadeRung
		}{{s.OpA, cp.opAMap}, {s.OpC, cp.opCMap}} {
			if len(m.src) > 0 {
				m.dst[upperEnum] = cp.makeRungs(m.src)
			}
		}
		for _, m := range []struct {
			src []string
			dst map[string][]string
		}{{s.OpB, cp.opBChainMap}, {s.OpD, cp.opDSubMap}, {s.OutageFallbacks, cp.outageFBMap}} {
			if len(m.src) > 0 {
				m.dst[upperEnum] = cp.resolveRefEnums(m.src)
			}
		}
		validSpecs, validEntries = append(validSpecs, s), append(validEntries, entry)
		cp.f5MatchEntries = append(cp.f5MatchEntries, costprof.F5MatchEntryIn{
			LowTok1: f5LowUTF8(s.Code, 128), LowTok2: f5LowUTF8(s.Label, 128), LowTok3: f5LowUTF8(s.Alias, 128), LowTok4: f5LowUTF8(ckpt, 128),
			Rank: int64(s.Rank), Family: f5ClampUTF8(fam, 64), Checkpoint: f5ClampUTF8(ckpt, 128), IsCodexCkpt: ckpt == "codex",
		})
		inModels = append(inModels, costprof.F5ModelSpecIn{
			OrigIdx: int64(idx), EnumStr: f5ClampUTF8(enum, 128), UpperEnum: f5ClampUTF8(upperEnum, 128), AliasStr: f5ClampUTF8(alias, 128), LabelStr: f5ClampUTF8(label, 128),
			LowCkpt: f5ClampUTF8(ckpt, 128), LowFamily: f5ClampUTF8(fam, 64), LowIcon: f5ClampUTF8(entry.icon, 64), Rank: int64(entry.rank),
			BucketId: f5ClampUTF8(entry.bucketID, 128), LowBucketId: f5LowUTF8(entry.bucketID, 128), WtuWeight: f5FiniteOrZero(entry.wtuWeight), Deprecated: entry.deprecated,
			IsOrchestrator: isOrch, IsWtu: cp.isBucketWTU(entry.bucketID), IsNext: cp.isNextModelBucket(entry.bucketID), IsFt: cp.isFlashTrustBucket(entry.bucketID),
			IsProNext: cp.isProNextBucket(entry.bucketID), IsFlashNext: cp.isFlashNextBucket(entry.bucketID), IsLiteBucket: cp.isLiteBucket(entry.bucketID),
			Is3pReserveBucket: cp.bucketHasRole(entry.bucketID, "3p_reserve"), LowAlias: f5LowUTF8(alias, 128),
			ThinkScore: int64(liteThinkingScore(label)), EffortScore: int64(effortLevelScore(alias + " " + label + " " + s.Code)), HasOpC: len(s.OpC) > 0,
		})
	}
	resolveDefaultCkpt := func(targetFam string, profs ...string) string {
		for _, pn := range profs {
			if spec, ok := p.CascadeProfiles[pn]; ok && spec.DefaultPrimary != "" {
				if ms, _, found := p.ResolveModelRef(spec.DefaultPrimary); found && strings.EqualFold(ms.Family, targetFam) && ms.Checkpoint != "" {
					return strings.ToLower(strings.TrimSpace(ms.Checkpoint))
				}
			}
		}
		return ""
	}
	out, compileErr := costprof.TryAppCompileProfile(inModels, f5LowSlice(cp.liteMatchers, 128), f5LowSlice(cp.nextGenLiteMatchers, 128),
		f5ClampUTF8(resolveDefaultCkpt("anthropic", "anthropic-verifier", "3p-worker"), 128), f5ClampUTF8(resolveDefaultCkpt("openai", "openai-verifier", "3p-worker"), 128))
	if compileErr != nil {
		panic(fmt.Sprintf("costprof.TryAppCompileProfile: %v", compileErr))
	}
	cp.has3POpenAI, cp.hasDefaultLiteModel, cp.primaryAnthCheckpoint, cp.primaryOpenAICheckpoint = out.Has3pOpenai, out.HasDefaultLite, out.PrimaryAnthCkpt, out.PrimaryOpenaiCkpt
	cp.nonGoogleMarkers, cp.nonOpenAIMarkers = out.NonGoogleMarkers, out.NonOpenaiMarkers
	if out.HasDefaultLite && int(out.DefaultLiteIdx) >= 0 && int(out.DefaultLiteIdx) < len(validSpecs) {
		cp.defaultLiteModel = validSpecs[out.DefaultLiteIdx]
	}
	toRungs := func(idxs []int64) []cascadeRung {
		rungs := make([]cascadeRung, len(idxs))
		for i, idx := range idxs {
			rungs[i] = cascadeRung{enum: validEntries[idx].enum, alias: validEntries[idx].alias}
		}
		return rungs
	}
	fillByRank := func(idxs []int64, byRank map[int][]string, ladder *[]anthVerifierStep) {
		for _, idx := range idxs {
			e, m := validEntries[idx], inModels[idx]
			byRank[e.rank] = append(byRank[e.rank], e.enum)
			if ladder != nil {
				*ladder = append(*ladder, anthVerifierStep{enum: e.enum, alias: e.alias, rank: e.rank, think: int(m.ThinkScore), order: int(m.OrigIdx)})
			}
		}
	}
	fillByRank(out.GoogleSortedIndices, cp.googleByRank, nil)
	fillByRank(out.AnthLadderIndices, cp.anthPrimaryByRank, &cp.anthVerifierLadder)
	fillByRank(out.AnthPeerIndices, cp.anthPeerByRank, nil)
	fillByRank(out.OpenaiLadderIndices, cp.openaiPrimaryByRank, &cp.openaiVerifierLadder)
	fillByRank(out.OpenaiPeerIndices, cp.openaiPeerByRank, nil)
	cp.flashTrustRungs, cp.r2FlashTrustRungs, cp.r2SecondaryFallbackRungs, cp.wtuOffloadRungs = toRungs(out.FlashTrustIndices), toRungs(out.R2FlashTrustIndices), toRungs(out.R2SecondaryIndices), toRungs(out.WtuOffloadIndices)
	seenSpill := make(map[string]bool)
	addSpill := func(enum string) {
		if u := strings.ToUpper(strings.TrimSpace(enum)); u != "" && !seenSpill[u] {
			if e, ok := cp.entryByUpperEnum[u]; ok && e.rank > 1 && !cp.isBucketWTU(e.bucketID) {
				seenSpill[u], cp.liteSpilloverCandidates = true, append(cp.liteSpilloverCandidates, e)
			}
		}
	}
	for _, idx := range out.LiteSpillBaseIndices {
		addSpill(validEntries[idx].enum)
	}
	if cp.hasDefaultLiteModel {
		for _, r := range cp.opCMap[strings.ToUpper(specEnum(cp.defaultLiteModel))] {
			addSpill(r.enum)
		}
	}
	for _, idx := range out.LiteSpillR3Indices {
		addSpill(validEntries[idx].enum)
	}
	for _, idx := range out.NextTierIndices {
		cp.nextModelTierEnums = append(cp.nextModelTierEnums, validEntries[idx].enum)
	}
	for ci, ck := range out.ThinkingGroupKeys {
		idxs := out.ThinkingGroupIndices[out.ThinkingGroupStarts[ci]:out.ThinkingGroupStarts[ci+1]]
		rungs := make([]string, len(idxs))
		for i, idx := range idxs {
			cp.thinkingCheckpointByEnum[strings.ToUpper(validEntries[idx].enum)], rungs[i] = ck, validEntries[idx].enum
		}
		cp.thinkingEffortLadders[ck] = rungs
	}
	return cp
}

func effortLevelScore(s string) int { return placement.EffortLevelScore(s) }

func (cp *compiledProfile) bucketSpec(bid string) (modelprofile.BucketSpec, bool) {
	b, ok := cp.bucketSpecByLow[strings.ToLower(strings.TrimSpace(bid))]
	return b, ok
}

func (cp *compiledProfile) bucketMetaForID(bid string) (BucketMeta, bool) {
	if b, ok := cp.bucketSpec(bid); ok {
		return BucketMeta{BucketID: b.BucketID, Family: strings.ToLower(strings.TrimSpace(b.Family)), Families: b.AllFamilies(), Unit: strings.TrimSpace(b.Unit), Window: strings.TrimSpace(b.Window), Capacity: b.Capacity, IsStaticHint: true}, true
	}
	return BucketMeta{}, false
}

func pickBy3PFamily[T any](fam string, openai, anth []T) []T {
	if (strings.EqualFold(strings.TrimSpace(fam), "openai") || len(anth) == 0) && len(openai) > 0 {
		return openai
	}
	return anth
}
func (cp *compiledProfile) threePVerifierLadderForFamily(fam string) []anthVerifierStep {
	return pickBy3PFamily(fam, cp.openaiVerifierLadder, cp.anthVerifierLadder)
}
func (cp *compiledProfile) threePPrimaryByRankForFamily(fam string, rank int) []string {
	return pickBy3PFamily(fam, cp.openaiPrimaryByRank[rank], cp.anthPrimaryByRank[rank])
}
func (cp *compiledProfile) threePPeerByRankForFamily(fam string, rank int) []string {
	return pickBy3PFamily(fam, cp.openaiPeerByRank[rank], cp.anthPeerByRank[rank])
}

func ladderArrays(steps []anthVerifierStep) (ranks []int64, aliases []string) {
	ranks, aliases = make([]int64, len(steps)), make([]string, len(steps))
	for i, st := range steps {
		ranks[i], aliases[i] = int64(st.rank), f5ClampUTF8(st.alias, 128)
	}
	return ranks, aliases
}

func (cp *compiledProfile) threePVerifierAliasForTier(fam, tier string) string {
	lowFam, normTier := f5LowUTF8(fam, 64), f5LowUTF8(NormalizeCostTier(tier), 64)
	openRanks, openAliases := ladderArrays(cp.openaiVerifierLadder)
	wantRank := cmp.Or(map[string]int{"complex": 3, "critical": 4}[normTier], 2)
	var peerAliases []string
	for _, en := range cp.openaiPeerByRank[wantRank] {
		if e, ok := cp.entryByUpperEnum[strings.ToUpper(en)]; ok && e.alias != "" {
			peerAliases = append(peerAliases, f5ClampUTF8(e.alias, 128))
		}
	}
	anthRanks, anthAliases := ladderArrays(cp.anthVerifierLadder)
	var opusDep bool
	var repAlias string
	if e, ok := cp.lookup(map[int]string{3: "opus-medium", 4: "opus-high"}[wantRank]); ok && e.deprecated {
		opusDep = true
		if rep := cp.fariReplacementEnums(e.label, e.enum, e.alias); len(rep) > 0 {
			repAlias = f5ClampUTF8(cp.canonicalAliasForEnum(rep[0]), 128)
		}
	}
	alias, err := costprof.TryAppThreePVerifierAlias(lowFam, normTier, openRanks, openAliases, peerAliases, f5ClampUTF8(cp.cascadePrimaryAlias("openai-verifier"), 128), opusDep, anthRanks, anthAliases, repAlias)
	if err != nil {
		return ""
	}
	return alias
}

// fariReplacementEnums resolves Fari-declared checkpoint replacements (from
// `decision param "replacement"` in modeltaper `.fari` files) to concrete
// profile model enums ordered by matching effort level and cost rank.
func (cp *compiledProfile) fariReplacementEnums(label, enum, alias string) []string {
	repID := modeltaper.ReplacementFor(enum, label, alias)
	if repID == "" {
		return nil
	}
	primEff, primRank := effortLevelScore(label+" "+alias+" "+enum), cp.inferCostRank(label, enum, alias)
	var cands []costprof.F5ReplacementCandIn
	var enums []string
	for _, s := range cp.models {
		en, al := specEnum(s), specAlias(s)
		if en == "" || strings.EqualFold(en, enum) || modeltaper.Match(en, s.Label, al, s.Checkpoint) != repID {
			continue
		}
		cands = append(cands, costprof.F5ReplacementCandIn{OrigIdx: int64(len(enums)), EffortScore: int64(effortLevelScore(s.Label + " " + al + " " + en)), Rank: int64(s.Rank)})
		enums = append(enums, en)
	}
	ordered, err := costprof.TryAppRankFariReplacements(int64(primEff), int64(primRank), cands)
	if len(cands) == 0 || err != nil {
		return nil
	}
	out := make([]string, len(ordered))
	for i, idx := range ordered {
		out[i] = enums[idx]
	}
	return out
}

func (cp *compiledProfile) isBucketWTU(bid string) bool {
	if b, ok := cp.bucketSpec(bid); ok && b.Unit != "" {
		return strings.EqualFold(b.Unit, "WTU")
	}
	return strings.Contains(strings.ToLower(strings.TrimSpace(bid)), "wtu")
}

func (cp *compiledProfile) bucketHasRole(bid, role string) bool {
	b, ok := cp.bucketSpec(bid)
	return ok && b.HasRole(role)
}
func (cp *compiledProfile) isFlashTrustBucket(bid string) bool {
	return cp.bucketHasRole(bid, "flash_trust")
}
func (cp *compiledProfile) isNextModelBucket(bid string) bool { return cp.bucketHasRole(bid, "next") }
func (cp *compiledProfile) isSecondaryGoogleBucket(bid string) bool {
	return cp.bucketHasRole(bid, "secondary")
}
func (cp *compiledProfile) isWTUOffloadBucket(bid string) bool {
	return cp.bucketHasRole(bid, "wtu_offload")
}
func (cp *compiledProfile) isLiteBucket(bid string) bool { return cp.bucketHasRole(bid, "lite") }
func (cp *compiledProfile) isProNextBucket(bid string) bool {
	return cp.bucketHasRole(bid, "next") && !cp.bucketHasRole(bid, "flash_trust")
}
func (cp *compiledProfile) isFlashNextBucket(bid string) bool {
	return cp.bucketHasRole(bid, "next") && cp.bucketHasRole(bid, "flash_trust")
}
func (cp *compiledProfile) isOrchestratorModel(enum string) bool {
	return cp.orchestratorEnums[strings.ToUpper(strings.TrimSpace(enum))]
}

func (cp *compiledProfile) findOrchestratorEnum() string {
	for _, s := range cp.models {
		enum := specEnum(s)
		if cp.orchestratorEnums[strings.ToUpper(enum)] {
			return enum
		}
	}
	return ""
}

func (cp *compiledProfile) defaultLiteSpec() (enum, label, alias string) {
	if cp.hasDefaultLiteModel {
		s := cp.defaultLiteModel
		return specEnum(s), nonEmpty(s.Label, "Gemini Flash Lite"), nonEmpty(specAlias(s), "flash-lite")
	}
	return "flash-lite", "Gemini Flash Lite", "flash-lite"
}

func (cp *compiledProfile) modelForTier(tier string) string {
	if m := cp.raw.ModelForTier(tier); m != "" {
		return m
	}
	return modelprofile.PublicDefault().ModelForTier(tier)
}

func (cp *compiledProfile) cascadeProfileSpec(name string) modelprofile.CascadeProfileSpec {
	if spec, ok := cp.raw.CascadeProfiles[name]; ok {
		return spec
	}
	if spec, ok := modelprofile.PublicDefault().CascadeProfiles[name]; ok {
		return spec
	}
	return modelprofile.CascadeProfileSpec{}
}

func (cp *compiledProfile) cascadePrimaryAlias(profileName string) string {
	spec := cp.cascadeProfileSpec(profileName)
	if spec.DefaultPrimary == "" {
		return ""
	}
	if ms, _, ok := cp.raw.ResolveModelRef(spec.DefaultPrimary); ok {
		return specAlias(ms)
	}
	return strings.TrimSpace(spec.DefaultPrimary)
}

func (cp *compiledProfile) resolveRefEnum(ref string) string {
	trimmed := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(ref), "!"))
	if trimmed == "" {
		return ""
	}
	if ms, _, ok := cp.raw.ResolveModelRef(trimmed); ok {
		return specEnum(ms)
	}
	return trimmed
}
func (cp *compiledProfile) resolveRefEnums(refs []string) []string {
	out := make([]string, 0, len(refs))
	for _, r := range refs {
		if en := cp.resolveRefEnum(r); en != "" {
			out = append(out, en)
		}
	}
	return out
}
func (cp *compiledProfile) makeRungs(refs []string) []cascadeRung {
	out := make([]cascadeRung, 0, len(refs))
	for _, ref := range refs {
		trimmed := strings.TrimSpace(ref)
		if trimmed == "" {
			continue
		}
		if ms, ov, ok := cp.raw.ResolveModelRef(trimmed); ok {
			out = append(out, cascadeRung{enum: specEnum(ms), alias: specAlias(ms), overflowOnly: ov})
		} else if rawEn := strings.TrimSpace(strings.TrimPrefix(trimmed, "!")); rawEn != "" {
			out = append(out, cascadeRung{enum: rawEn, alias: cp.canonicalAliasForEnum(rawEn), overflowOnly: strings.HasPrefix(trimmed, "!")})
		}
	}
	return out
}
func (cp *compiledProfile) lookup(q string) (modelCatalogEntry, bool) {
	e, ok := cp.catalogByQuery[strings.ToLower(strings.TrimSpace(q))]
	return e, ok
}
func (cp *compiledProfile) lookupAny(queries ...string) (modelCatalogEntry, bool) {
	for _, q := range queries {
		if e, ok := cp.lookup(q); ok {
			return e, true
		}
	}
	return modelCatalogEntry{}, false
}

func (cp *compiledProfile) lookupModelInfo(m lsclient.ModelInfo) (modelCatalogEntry, bool) {
	if e, ok := cp.lookupAny(m.ModelEnum, m.Label); ok {
		return e, true
	}
	for _, h := range m.AliasHints {
		if e, ok := cp.lookup(h); ok {
			return e, true
		}
	}
	return modelCatalogEntry{}, false
}

func (cp *compiledProfile) bucketIDForModelInfo(m lsclient.ModelInfo) string {
	if bid, ok := cp.enumBucketHints[strings.ToUpper(strings.TrimSpace(m.ModelEnum))]; ok && bid != "" {
		return bid
	}
	if e, ok := cp.lookupModelInfo(m); ok && e.bucketID != "" {
		return e.bucketID
	}
	return ""
}

func canonicalAliasFrom(m lsclient.ModelInfo, enum string, cp *compiledProfile) string {
	if a, ok := cp.canonicalAliasByEnum[strings.ToUpper(strings.TrimSpace(enum))]; ok && a != "" {
		return a
	}
	if m.ModelEnum != "" || m.Label != "" {
		if e, ok := cp.lookupModelInfo(m); ok && e.alias != "" {
			return e.alias
		}
	} else if e, ok := cp.lookup(enum); ok && e.alias != "" {
		return e.alias
	}
	return strings.TrimSpace(enum)
}

func (cp *compiledProfile) canonicalAliasForEnum(enum string) string {
	return canonicalAliasFrom(lsclient.ModelInfo{}, enum, cp)
}

func (cp *compiledProfile) canonicalAliasForModel(m lsclient.ModelInfo) string {
	return canonicalAliasFrom(m, m.ModelEnum, cp)
}

func hasExplicitXAIMarker(joined string) bool { return placement.HasExplicitXAIMarker(joined) }

func (cp *compiledProfile) hasExplicitNonGoogleMarker(joined string) bool {
	if containsAny(joined, "anthropic", "claude", "opus", "sonnet", "haiku", "openai", "gpt", "codex", "o1-", "o3-", "o4-") || hasExplicitXAIMarker(joined) {
		return true
	}
	return len(cp.nonGoogleMarkers) > 0 && containsAny(joined, cp.nonGoogleMarkers...)
}

func (cp *compiledProfile) hasNonOpenAIMarker(low string) bool {
	if hasExplicitXAIMarker(low) {
		return true
	}
	if e, ok := cp.lookup(low); ok && e.family != "" && e.family != "openai" {
		return true
	}
	return len(cp.nonOpenAIMarkers) > 0 && containsAny(low, cp.nonOpenAIMarkers...)
}

func (cp *compiledProfile) inferFamily(label, enum, requested string) string {
	if e, ok := cp.lookupAny(enum, requested, label); ok && e.family != "" {
		return e.family
	}
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if joined == "" {
		return ""
	}
	liteMatch := containsAny(joined, cp.liteMatchers...) || containsAny(joined, cp.nextGenLiteMatchers...)
	if fam, err := costprof.TryAppInferFamily(f5ClampUTF8(joined, 512), cp.hasExplicitNonGoogleMarker(joined), liteMatch, hasExplicitXAIMarker(joined), cp.f5MatchEntries); err == nil {
		return fam
	}
	return ""
}
func (cp *compiledProfile) isNextGenLiteModel(m lsclient.ModelInfo) bool {
	joined := modelSearchText(m, true)
	return joined != "" && !cp.hasExplicitNonGoogleMarker(joined) && len(cp.nextGenLiteMatchers) > 0 && containsAny(joined, cp.nextGenLiteMatchers...)
}
func (cp *compiledProfile) isLiteModel(m lsclient.ModelInfo) bool {
	joined := modelSearchText(m, false)
	e, ok := cp.lookupModelInfo(m)
	res, err := costprof.TryAppEvalIsLiteModel(
		cp.hasExplicitNonGoogleMarker(joined), cp.isNextGenLiteModel(m),
		len(cp.liteMatchers) > 0 && containsAny(strings.ToLower(strings.TrimSpace(m.Label)), cp.liteMatchers...),
		len(cp.liteMatchers) > 0 && containsAny(joined, cp.liteMatchers...),
		ok && e.family == "google" && (e.rank == 1 || cp.isLiteBucket(e.bucketID)),
	)
	return err == nil && res
}

func (cp *compiledProfile) liteFamilyGen(m lsclient.ModelInfo) int {
	low := modelSearchText(m, true)
	var hasNGNonFlash, hasVer bool
	var major, minor int
	for _, ng := range cp.nextGenLiteMatchers {
		if !containsAny(ng, "flash-lite", "flash lite") && strings.Contains(low, ng) {
			hasNGNonFlash = true
			break
		}
	}
	if match := geminiVersionRe.FindStringSubmatch(strings.ToLower(strings.TrimSpace(m.Label))); len(match) >= 2 {
		if mj, err := strconv.Atoi(match[1]); err == nil {
			major, hasVer = mj, true
			if len(match) >= 3 && match[2] != "" {
				minor, _ = strconv.Atoi(match[2])
			}
		}
	}
	v, err := costprof.TryAppEvalLiteFamilyGen(hasNGNonFlash, hasVer, int64(major), int64(minor), len(cp.nextGenLiteMatchers) > 0 && containsAny(low, cp.nextGenLiteMatchers...))
	if err != nil {
		return 300
	}
	return int(v)
}

func inferProviderModelRank(cp *compiledProfile, label, enum, requested string) (int, bool) {
	if isLiteralLiteToken(label, enum, requested) {
		return 1, true
	}
	for _, fn := range []func(string, string, string) (int, bool){InferClaudeModelRank, InferOpenCodeModelRank} {
		if r, ok := fn(label, enum, requested); ok {
			return r, true
		}
	}
	if cp != nil {
		if e, ok := cp.lookupAny(enum, requested, label); ok && e.rank > 0 {
			return e.rank, true
		}
	}
	for _, fn := range []func(string, string, string) (int, bool){InferCodexModelRank, InferCursorModelRank} {
		if r, ok := fn(label, enum, requested); ok {
			return r, true
		}
	}
	return 0, false
}

func (cp *compiledProfile) inferCostRank(label, enum, requested string) int {
	combined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if combined == "" {
		return 3
	}
	if rank, ok := inferProviderModelRank(cp, label, enum, requested); ok {
		return rank
	}
	has := tokenizeModelText(combined)
	liteMatch := containsAny(combined, cp.liteMatchers...) || containsAny(combined, cp.nextGenLiteMatchers...)
	var proHigh int
	if (has["pro"] || has["opus"]) && has["high"] && !has["low"] && !has["medium"] && !has["med"] && !has["opus"] {
		proHigh = cp.profileProHighRank(label, enum, requested)
	}
	rk, err := costprof.TryAppInferCostRank(
		f5ClampUTF8(combined, 512), cp.hasExplicitNonGoogleMarker(combined), liteMatch, cp.f5MatchEntries, int64(proHigh),
		has["max"], has["xhigh"], has["highest"], has["pro"], has["opus"], has["high"], has["low"], has["medium"] || has["med"], has["flash"],
	)
	if err != nil {
		return 3
	}
	return int(rk)
}

func (cp *compiledProfile) profileProHighRank(label, enum, requested string) int {
	e, ok := cp.lookupAny("pro-high", "pro")
	if !ok || e.rank <= 0 || e.rank >= 4 {
		return 0
	}
	top, hasTop := cp.lookupAny("pro-xhigh", "pro-max", "pro-next")
	hasTop = hasTop && top.rank >= 4
	for i := 0; !hasTop && e.checkpoint != "" && i < len(cp.models); i++ {
		hasTop = cp.models[i].Rank >= 4 && strings.EqualFold(cp.models[i].Checkpoint, e.checkpoint)
	}
	if !hasTop {
		return 0
	}
	for _, raw := range []string{label, enum, requested} {
		if stem := strings.TrimPrefix(modelLadderBaseStem(raw), "model "); stem == "pro" || stem == "gemini pro" {
			return e.rank
		}
	}
	return 0
}

func (cp *compiledProfile) inferCheckpoint(label, enum, requested string) string {
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if joined == "" {
		return "other"
	}
	if isLiteralLiteToken(label, enum, requested) {
		return "flash-lite"
	}
	for _, fn := range []func(string, string, string) string{InferClaudeCheckpoint, InferOpenCodeCheckpoint} {
		if ckpt := fn(label, enum, requested); ckpt != "" {
			return ckpt
		}
	}
	if e, ok := cp.lookupAny(enum, requested, label); ok && e.checkpoint != "" {
		return e.checkpoint
	}
	for _, fn := range []func(string, string, string) string{InferCodexCheckpoint, InferCursorCheckpoint} {
		if ckpt := fn(label, enum, requested); ckpt != "" {
			return ckpt
		}
	}
	liteMatch := containsAny(joined, cp.liteMatchers...) || containsAny(joined, cp.nextGenLiteMatchers...)
	ckpt, err := costprof.TryAppInferCheckpoint(f5ClampUTF8(joined, 512), cp.hasExplicitNonGoogleMarker(joined), liteMatch, cp.f5MatchEntries)
	if err != nil {
		return "other"
	}
	return ckpt
}

func (cp *compiledProfile) modelWTUWeight(label, enum, requested string) float64 {
	if e, ok := cp.lookupAny(enum, requested, label); ok && e.wtuWeight > 0 {
		return e.wtuWeight
	}
	if ckpt := cp.inferCheckpoint(label, enum, requested); ckpt != "" && ckpt != "other" {
		if w, ok := cp.checkpointWTUWeight[ckpt]; ok && w > 0 {
			return w
		}
	}
	return 1.0
}

func tokenizeModelText(s string) map[string]bool { return placement.TokenizeModelText(s) }

func containsAny(s string, subs ...string) bool {
	return slices.ContainsFunc(subs, func(sub string) bool { return strings.Contains(s, sub) })
}

func modelSearchText(m lsclient.ModelInfo, includeAliases bool) string {
	base := m.Label + " " + m.ModelEnum
	if includeAliases && len(m.AliasHints) > 0 {
		base += " " + strings.Join(m.AliasHints, " ")
	}
	return strings.ToLower(strings.TrimSpace(base))
}

func isLiteralLiteToken(label, enum, requested string) bool {
	out, err := DecideCostLiteralLite(DecideCostLiteralLiteInput{
		Label:     waveAFoldASCIIExact(strings.TrimSpace(label)),
		EnumName:  waveAFoldASCIIExact(strings.TrimSpace(enum)),
		Requested: waveAFoldASCIIExact(strings.TrimSpace(requested)),
	})
	return err == nil && out == "yes"
}

func resolveModelOrInfer(q string) (enum, label, fam string, rank int, known bool) {
	r := strings.TrimSpace(q)
	if r == "" {
		return "", "", "", 0, false
	}
	if e, l, f, rk, k := CanonicalModelSpec(r); k {
		return e, l, f, rk, true
	}
	return r, r, inferModelFamily(r, r, r), InferModelCostRank(r, r, r), false
}

func (cp *compiledProfile) inferIcon(label, enum, explicit string) string {
	if v := strings.ToLower(strings.TrimSpace(explicit)); v != "" {
		return v
	}
	if len(cp.iconAliasKeys) == 0 {
		return ""
	}
	combined := strings.TrimSpace(label + " " + enum)
	if combined == "" {
		return ""
	}
	tok := tokenizeModelText(combined)
	for _, k := range cp.iconAliasKeys {
		if tok[k] {
			return cp.iconAliases[k]
		}
	}
	return ""
}

// InferModelCostRank maps a member's model enum, label, or alias to a 1..4 cost rank.
// Unspecified models default to rank 3.
func InferModelCostRank(label, enum, requested string) int {
	return currentCompiledProfile().inferCostRank(label, enum, requested)
}

// AutoEnrollModel infers catalog metadata (family and cost rank) for any live model.
func AutoEnrollModel(m lsclient.ModelInfo) modelCatalogEntry {
	return currentCompiledProfile().autoEnrollModel(m)
}

func (cp *compiledProfile) autoEnrollModel(m lsclient.ModelInfo) modelCatalogEntry {
	return cp.autoEnrollModelWithCatalog(m, nil)
}

func (cp *compiledProfile) autoEnrollModelWithCatalog(m lsclient.ModelInfo, catalog []lsclient.ModelInfo) modelCatalogEntry {
	enum, label := strings.TrimSpace(m.ModelEnum), strings.TrimSpace(m.Label)
	isCodexID := isCodexModelIDWithProfile(enum, cp) || isCodexModelIDWithProfile(label, cp)
	isClaudeID, isOCID, isCursorID := IsClaudeModelID(enum) || IsClaudeModelID(label), IsOpenCodeModelID(enum) || IsOpenCodeModelID(label), IsCursorModelID(enum) || IsCursorModelID(label)
	if !(isCodexID || isClaudeID || isOCID || isCursorID) {
		if e, ok := cp.lookupModelInfo(m); ok {
			e.enum, e.label, e.bucketID = nonEmpty(enum, e.enum), nonEmpty(label, e.label), nonEmpty(strings.TrimSpace(m.BucketID), e.bucketID)
			return e
		}
	}
	joined, ocFam := modelSearchText(m, true), ""
	if isOCID {
		ocFam = openCodeModelFamily(label, enum, "")
	}
	family := inferModelFamilyWithProfile(label, enum, "", cp)
	if famOut, fErr := costprof.TryAppResolveEnrollFamily(f5ClampUTF8(family, 64), f5ClampUTF8(joined, 512), hasExplicitXAIMarker(joined), isOCID, f5ClampUTF8(ocFam, 64), isClaudeID, isCodexID); fErr == nil && famOut != "" {
		family = famOut
	}
	opRank, hasOp := InferOpenCodeModelRank(label, enum, "")
	clRank, hasCl := InferClaudeModelRank(label, enum, "")
	cxRank, hasCx := InferCodexModelRank(label, enum, "")
	cuRank, hasCu := InferCursorModelRank(label, enum, "")
	has, isLite, litLite := tokenizeModelText(joined), cp.isLiteModel(m), isLiteralLiteToken(label, enum, "")
	var proHigh, fallbackRank int
	var hasTopEffort bool
	if !hasOp && !hasCl && !(hasCx && family == "openai") && !hasCu && !isLite && !litLite && !has["lite"] && !has["max"] && !has["xhigh"] && !has["highest"] && !has["low"] {
		if has["high"] {
			if proHigh = cp.profileProHighRank(label, enum, ""); proHigh == 0 {
				hasTopEffort = hasTopEffortInCatalog(m, catalog)
			}
		} else if !has["medium"] && !has["med"] {
			fallbackRank = cp.inferCostRank(label, enum, "")
		}
	}
	rankVal, rankErr := costprof.TryAppAutoEnrollRank(costprof.F5ModelEnrollIn{
		Family: f5ClampUTF8(family, 64), HasOpRank: hasOp, OpRank: int64(opRank),
		HasClaudeRank: hasCl, ClaudeRank: int64(clRank), HasCodexRank: hasCx, CodexRank: int64(cxRank),
		HasCursorRank: hasCu, CursorRank: int64(cuRank), IsLite: isLite, IsLiteralLite: litLite, HasLiteTok: has["lite"],
		HasMaxTok: has["max"] || has["xhigh"] || has["highest"], HasLowTok: has["low"], HasHighTok: has["high"], HasMedTok: has["medium"] || has["med"],
		ProHighRank: int64(proHigh), HasTopEffortInCat: hasTopEffort, FallbackInferredRank: int64(fallbackRank),
	})
	if rankErr != nil {
		rankVal = 3
	}
	return modelCatalogEntry{
		enum: enum, alias: nonEmpty(cp.canonicalAliasForModel(m), enum), label: label,
		family: family, checkpoint: cp.inferCheckpoint(label, enum, ""), rank: int(rankVal), bucketID: nonEmpty(strings.TrimSpace(m.BucketID), cp.bucketIDForModelInfo(m)),
	}
}

// InferModelCheckpoint returns the canonical underlying model checkpoint name.
func InferModelCheckpoint(label, enum, requested string) string {
	return currentCompiledProfile().inferCheckpoint(label, enum, requested)
}

// ModelWTUWeight returns the per-token WTU burn multiplier declared by the
// active ModelProfile (default 1.0).
func ModelWTUWeight(label, enum, requested string) float64 {
	return currentCompiledProfile().modelWTUWeight(label, enum, requested)
}

// CanonicalModelSpec resolves a known ladder alias, enum, or label offline from
// the active ModelProfile.
func CanonicalModelSpec(query string) (enum, label, family string, rank int, ok bool) {
	if e, found := currentCompiledProfile().lookup(query); found {
		return e.enum, e.label, e.family, e.rank, true
	}
	return "", "", "", 0, false
}

func canonicalAliasForEnum(enum string) string {
	return currentCompiledProfile().canonicalAliasForEnum(enum)
}

// NextEscalationTarget returns the next higher model rung on ladder above the
// member's current model, up to the top rung.
func NextEscalationTarget(currentEnum, currentLabel, currentRequested string, ladder []string) (alias, enum, label, family string, ok bool) {
	idSeed := nonEmpty(currentEnum, nonEmpty(currentLabel, currentRequested))
	if len(ladder) > 0 && slices.Equal(ladder, DefaultCursorEscalationLadder) {
		return nextCursorOfflineLadderTarget(currentEnum, currentLabel, currentRequested, ladder)
	}
	isDef := len(ladder) == 0 || isDefaultEscalationLadder(ladder)
	switch {
	case (IsClaudeModelID(idSeed) && (isDef || slices.Equal(ladder, DefaultClaudeEscalationLadder) || (slices.ContainsFunc(ladder, IsClaudeModelID) && !slices.ContainsFunc(ladder, hasNonClaudeModelMarker)))) || (len(ladder) > 0 && slices.Equal(ladder, DefaultClaudeEscalationLadder)):
		return nextClaudeOfflineLadderTarget(currentEnum, currentLabel, currentRequested, ladder)
	case (IsOpenCodeModelID(idSeed) && (isDef || slices.Equal(ladder, DefaultOpenCodeEscalationLadder) || slices.ContainsFunc(ladder, IsOpenCodeModelID))) || (len(ladder) > 0 && slices.Equal(ladder, DefaultOpenCodeEscalationLadder)):
		return nextOpenCodeOfflineLadderTarget(currentEnum, currentLabel, currentRequested, ladder)
	case IsCursorModelID(idSeed) && (isDef || slices.Equal(ladder, DefaultCursorEscalationLadder)):
		return nextCursorOfflineLadderTarget(currentEnum, currentLabel, currentRequested, ladder)
	case isCodexModelRef(currentEnum, currentLabel, currentRequested):
		return "", "", "", "", false
	}
	if len(ladder) == 0 {
		ladder = ActiveEscalationLadder()
	}
	curRank, n := InferModelCostRank(currentLabel, currentEnum, currentRequested), len(ladder)
	rEnums, rLabels, rReqs, rRanks, rKnown, rResolved, rFams := make([]string, n), make([]string, n), make([]string, n), make([]int64, n), make([]bool, n), make([]cascadeRung, n), make([]string, n)
	for i, raw := range ladder {
		rq := strings.TrimSpace(raw)
		nEn, nLbl, nFam, nRk, nKn := resolveModelOrInfer(rq)
		rResolved[i], rFams[i] = cascadeRung{enum: nEn, alias: nLbl}, nFam
		rEnums[i], rLabels[i], rReqs[i], rRanks[i], rKnown[i] = f5LowUTF8(nEn, 128), f5LowUTF8(nLbl, 128), f5LowUTF8(rq, 128), int64(nRk), nKn
	}
	if idx, err := costprof.TryAppNextEscalationIdx(f5LowUTF8(currentEnum, 128), f5LowUTF8(currentLabel, 128), f5LowUTF8(currentRequested, 128), int64(curRank), rEnums, rLabels, rReqs, rRanks, rKnown); err == nil && idx >= 0 && int(idx) < len(rResolved) {
		return strings.TrimSpace(ladder[idx]), rResolved[idx].enum, rResolved[idx].alias, rFams[idx], true
	}
	return "", "", "", "", false
}

var geminiVersionRe = regexp.MustCompile(`(?i)\bgemini[\s-]+(\d+)(?:\.(\d+))?\b`)

// IsNextGenLiteModel reports whether m represents a next-generation Google lite
// model declared in the active ModelProfile's NextGenLiteMatchers.
func IsNextGenLiteModel(m lsclient.ModelInfo) bool {
	return currentCompiledProfile().isNextGenLiteModel(m)
}
func isLiteModel(m lsclient.ModelInfo) bool { return currentCompiledProfile().isLiteModel(m) }
func liteThinkingScore(label string) int    { return placement.LiteThinkingScore(label) }

// SelectHighestLiteModel picks the highest-ranked enabled Gemini Flash Lite or
// next-gen lite model with headroom (!QuotaKnown || QuotaPct > floorPct).
func SelectHighestLiteModel(models []lsclient.ModelInfo, floorPct float64) (lsclient.ModelInfo, bool) {
	prof, cands := currentCompiledProfile(), make([]placement.LiteCandidate, len(models))
	for i, m := range models {
		isLite := prof.isLiteModel(m)
		var isNG bool
		var gen, think int
		if isLite && !m.Disabled {
			isNG, gen, think = prof.isNextGenLiteModel(m), prof.liteFamilyGen(m), liteThinkingScore(m.Label)
		}
		cands[i] = placement.LiteCandidate{Index: i, Disabled: m.Disabled, IsLite: isLite, IsNextGen: isNG, FamilyGen: gen, ThinkingScore: think, QuotaKnown: m.QuotaKnown, QuotaPct: m.QuotaPct}
	}
	if best, ok := placement.SelectHighestLite(cands, floorPct); ok {
		return models[best.Index], true
	}
	return lsclient.ModelInfo{}, false
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// ResolveLiteWithCascade resolves a logical Flash Lite request against the live
// Language Server model catalog, auto-promoting next-gen lite or cascading horizontally.
func isExternalHostModelCatalog(models []lsclient.ModelInfo, profile string, prof *compiledProfile) bool {
	if prof == nil {
		prof = currentCompiledProfile()
	}
	return IsClaudeModelCatalog(models, profile) || IsOpenCodeModelCatalog(models, profile) || IsCursorModelCatalog(models, profile) ||
		(!strings.EqualFold(profile, "cursor") && !strings.EqualFold(profile, "claude") && !strings.EqualFold(profile, "opencode") && isCodexModelCatalogWithProfile(models, prof))
}

func (cp *compiledProfile) resolveLiteSpilloverFromCatalog(models []lsclient.ModelInfo, floorPct float64) (hasLiteCat, anyLiteEn, anyLiteQK bool, maxLiteQ float64, winM, winC int) {
	items, spills := make([]costprof.F5LiteCatalogItemIn, len(models)), make([]costprof.F5LiteSpillCandIn, len(cp.liteSpilloverCandidates))
	for i, m := range models {
		items[i] = costprof.F5LiteCatalogItemIn{OrigIdx: int64(i), IsLite: cp.isLiteModel(m), Disabled: m.Disabled, QuotaKnown: m.QuotaKnown, QuotaPct: f5FiniteOrZero(m.QuotaPct), EnumLow: f5LowUTF8(m.ModelEnum, 128), LabelLow: f5LowUTF8(m.Label, 128)}
	}
	for i, cand := range cp.liteSpilloverCandidates {
		spills[i] = costprof.F5LiteSpillCandIn{OrigIdx: int64(i), EnumLow: f5LowUTF8(cand.enum, 128), LabelLow: f5LowUTF8(cand.label, 128)}
	}
	maxLiteQ, winM, winC = -1.0, -1, -1
	for start := 0; start < len(items); start += 256 {
		itChunk := items[start:min(len(items), start+256)]
		for sStart := 0; sStart < max(1, len(spills)); sStart += 64 {
			var spChunk []costprof.F5LiteSpillCandIn
			if sStart < len(spills) {
				spChunk = spills[sStart:min(len(spills), sStart+64)]
			}
			sumOut, sumErr := costprof.TryAppEvalResolveLiteSummary(itChunk, spChunk, f5FiniteOrZero(floorPct))
			if sumErr != nil || sumOut.ErrCode != 0 {
				break
			}
			hasLiteCat, anyLiteEn = hasLiteCat || sumOut.HasLiteCatalog, anyLiteEn || sumOut.AnyLiteEnabled
			if sumOut.AnyLiteQuotaKnown && (!anyLiteQK || sumOut.MaxLiteQuota > maxLiteQ) {
				anyLiteQK, maxLiteQ = true, sumOut.MaxLiteQuota
			}
			if sumOut.SpillModelIdx >= 0 && sumOut.SpillCandIdx >= 0 && (winC < 0 || int(sumOut.SpillCandIdx) < winC) {
				winM, winC = int(sumOut.SpillModelIdx), int(sumOut.SpillCandIdx)
			}
		}
	}
	return
}

func ResolveLiteWithCascade(ctx context.Context, ls lsclient.API, requested string) (lsclient.ResolvedModel, string, string, error) {
	prof := currentCompiledProfile()
	liteEnum, liteLabel, liteAlias := prof.defaultLiteSpec()
	if ls == nil {
		return lsclient.ResolvedModel{Enum: liteEnum, Label: liteLabel}, liteAlias, "", nil
	}
	models, err := ls.GetModels(ctx)
	profile := driverModelProfile(ls)
	if err == nil {
		liteReq := CascadeRequest{Requested: requested, Role: RoleWorker, CostTier: CostTierTrivial, AllowSpillover: true, ModelProfile: profile}
		if dec, note, ok, cErr := resolveExternalHostCascade(models, profile, prof, liteReq, true); ok {
			if cErr != nil {
				return lsclient.ResolvedModel{}, "", "", cErr
			}
			return dec.Resolved, dec.Resolved.Enum, note, nil
		}
	}
	if err != nil || len(models) == 0 {
		res, rErr := ls.ResolveModel(ctx, liteAlias)
		return res, liteAlias, "", rErr
	}
	floorPct := LiteQuotaFloorPct()
	if best, ok := SelectHighestLiteModel(models, floorPct); ok {
		return lsclient.ResolvedModel{Enum: best.ModelEnum, Label: best.Label}, liteAlias, "", nil
	}
	hasLiteCat, anyLiteEn, anyLiteQK, maxLiteQ, winM, winC := prof.resolveLiteSpilloverFromCatalog(models, floorPct)
	if !hasLiteCat {
		res, rErr := ls.ResolveModel(ctx, liteAlias)
		return res, liteAlias, "", rErr
	}
	liteReason := "no eligible Flash Lite model with quota headroom"
	if !anyLiteEn {
		liteReason = "Flash Lite disabled in live model catalog"
	} else if anyLiteQK {
		liteReason = fmt.Sprintf("Flash Lite quota %.0f%% <= %.0f%% floor", maxLiteQ, floorPct)
	}
	if winM >= 0 && winC >= 0 {
		picked, cand := models[winM], prof.liteSpilloverCandidates[winC]
		return lsclient.ResolvedModel{Enum: picked.ModelEnum, Label: picked.Label}, cand.alias, fmt.Sprintf("Flash Lite quota spillover (%s) -> %s (%s)", liteReason, picked.Label, cand.alias), nil
	}
	fallbackAlias := nonEmpty(prof.modelForTier(CostTierComplex), prof.modelForTier(CostTierStandard))
	res, rErr := ls.ResolveModel(ctx, fallbackAlias)
	if rErr != nil {
		return res, fallbackAlias, "", rErr
	}
	return res, fallbackAlias, fmt.Sprintf("Flash Lite quota spillover (%s; standard tier unavailable) -> %s (%s)", liteReason, res.Label, fallbackAlias), nil
}
