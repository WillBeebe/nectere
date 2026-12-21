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
	if a.Name != b.Name ||
		a.HostBrand != b.HostBrand ||
		a.CongestionROPath != b.CongestionROPath ||
		a.CongestionRWPath != b.CongestionRWPath ||
		a.CongestionAsyncSWR != b.CongestionAsyncSWR ||
		len(a.Models) != len(b.Models) ||
		len(a.Buckets) != len(b.Buckets) ||
		len(a.CascadeProfiles) != len(b.CascadeProfiles) ||
		!slices.Equal(a.DefaultEscalationLadder, b.DefaultEscalationLadder) ||
		!slices.Equal(a.LiteMatchers, b.LiteMatchers) ||
		!slices.Equal(a.NextGenLiteMatchers, b.NextGenLiteMatchers) ||
		!maps.Equal(a.TierDefaults, b.TierDefaults) ||
		!maps.Equal(a.IconAliases, b.IconAliases) {
		return false
	}
	for i := range a.Models {
		ma, mb := a.Models[i], b.Models[i]
		if ma.Code != mb.Code || ma.Alias != mb.Alias || ma.Label != mb.Label ||
			ma.Family != mb.Family || ma.Checkpoint != mb.Checkpoint || ma.Icon != mb.Icon ||
			ma.Rank != mb.Rank || ma.BucketID != mb.BucketID || ma.WTUWeight != mb.WTUWeight ||
			ma.Deprecated != mb.Deprecated || !slices.Equal(ma.EligibleRoles, mb.EligibleRoles) ||
			!slices.Equal(ma.Aliases, mb.Aliases) ||
			!slices.Equal(ma.OpA, mb.OpA) || !slices.Equal(ma.OpB, mb.OpB) ||
			!slices.Equal(ma.OpC, mb.OpC) || !slices.Equal(ma.OpD, mb.OpD) ||
			!slices.Equal(ma.OutageFallbacks, mb.OutageFallbacks) {
			return false
		}
	}
	for i := range a.Buckets {
		ba, bb := a.Buckets[i], b.Buckets[i]
		if ba.BucketID != bb.BucketID || ba.Family != bb.Family || !slices.Equal(ba.Families, bb.Families) ||
			ba.Unit != bb.Unit || ba.Window != bb.Window || ba.Capacity != bb.Capacity || ba.Role != bb.Role ||
			!slices.Equal(ba.Roles, bb.Roles) {
			return false
		}
	}
	for k, ca := range a.CascadeProfiles {
		cb, ok := b.CascadeProfiles[k]
		if !ok || ca.DefaultPrimary != cb.DefaultPrimary || ca.IsAnthropic != cb.IsAnthropic ||
			ca.Is3P != cb.Is3P || ca.ScoreEligible != cb.ScoreEligible ||
			!slices.Equal(ca.OpA, cb.OpA) || !slices.Equal(ca.OpC, cb.OpC) {
			return false
		}
	}
	return true
}

func compileProfile(p modelprofile.Profile) *compiledProfile {
	cp := &compiledProfile{
		raw:                      p,
		models:                   p.Models,
		catalogByQuery:           make(map[string]modelCatalogEntry, len(p.Models)*4),
		entryByUpperEnum:         make(map[string]modelCatalogEntry, len(p.Models)),
		canonicalAliasByEnum:     make(map[string]string, len(p.Models)),
		iconAliases:              make(map[string]string, len(p.IconAliases)),
		enumBucketHints:          make(map[string]string, len(p.Models)),
		bucketHints:              make(map[string]BucketMeta, len(p.Buckets)),
		bucketSpecByLow:          make(map[string]modelprofile.BucketSpec, len(p.Buckets)),
		checkpointWTUWeight:      make(map[string]float64, len(p.Models)),
		opAMap:                   make(map[string][]cascadeRung, len(p.Models)),
		opBChainMap:              make(map[string][]string, len(p.Models)),
		opCMap:                   make(map[string][]cascadeRung, len(p.Models)),
		opDSubMap:                make(map[string][]string, len(p.Models)),
		outageFBMap:              make(map[string][]string, len(p.Models)),
		googleByRank:             make(map[int][]string),
		anthPrimaryByRank:        make(map[int][]string),
		anthPeerByRank:           make(map[int][]string),
		openaiPrimaryByRank:      make(map[int][]string),
		openaiPeerByRank:         make(map[int][]string),
		orchestratorEnums:        make(map[string]bool),
		thinkingEffortLadders:    make(map[string][]string),
		thinkingCheckpointByEnum: make(map[string]string),
	}

	for _, b := range p.Buckets {
		if bid := strings.TrimSpace(b.BucketID); bid != "" {
			cp.bucketSpecByLow[strings.ToLower(bid)] = b
			cp.bucketHints[bid] = BucketMeta{BucketID: bid, Family: strings.ToLower(strings.TrimSpace(b.Family)), Families: b.AllFamilies(), Unit: strings.TrimSpace(b.Unit), Window: strings.TrimSpace(b.Window), Capacity: b.Capacity, IsStaticHint: true}
		}
	}

	appendLow := func(dst []string, items []string) []string {
		for _, item := range items {
			if low := strings.ToLower(strings.TrimSpace(item)); low != "" {
				dst = append(dst, low)
			}
		}
		return dst
	}
	cp.liteMatchers = appendLow(cp.liteMatchers, p.LiteMatchers)
	if len(cp.liteMatchers) == 0 {
		cp.liteMatchers = appendLow(cp.liteMatchers, modelprofile.PublicDefault().LiteMatchers)
	}
	cp.nextGenLiteMatchers = appendLow(cp.nextGenLiteMatchers, p.NextGenLiteMatchers)

	addMarker := func(seen map[string]bool, dst *[]string, tok string) {
		if low := strings.ToLower(strings.TrimSpace(tok)); len(low) >= 4 && !ambiguousSubTokens[low] && !seen[low] {
			seen[low] = true
			*dst = append(*dst, low)
		}
	}
	nonGoogleSeen, nonOpenAISeen := make(map[string]bool), make(map[string]bool)
	addNonGoogle := func(tok string) { addMarker(nonGoogleSeen, &cp.nonGoogleMarkers, tok) }
	addNonOpenAI := func(tok string) { addMarker(nonOpenAISeen, &cp.nonOpenAIMarkers, tok) }
	for _, lm := range cp.liteMatchers {
		addNonOpenAI(lm)
	}
	for _, ng := range cp.nextGenLiteMatchers {
		addNonOpenAI(ng)
	}

	for k, v := range p.IconAliases {
		ck := strings.ToLower(strings.TrimSpace(k))
		cv := strings.ToLower(strings.TrimSpace(v))
		if ck != "" && cv != "" {
			cp.iconAliases[ck] = cv
		}
	}
	if len(cp.iconAliases) > 0 {
		cp.iconAliasKeys = make([]string, 0, len(cp.iconAliases))
		for k := range cp.iconAliases {
			cp.iconAliasKeys = append(cp.iconAliasKeys, k)
		}
		slices.Sort(cp.iconAliasKeys)
	}

	// Pass 1: register model specs and primary indices.
	for _, s := range p.Models {
		enum := specEnum(s)
		if enum == "" {
			continue
		}
		alias := specAlias(s)
		fam := strings.ToLower(strings.TrimSpace(s.Family))
		ckpt := strings.ToLower(strings.TrimSpace(s.Checkpoint))
		label := nonEmpty(strings.TrimSpace(s.Label), alias)
		weight := s.WTUWeight
		if weight <= 0 {
			weight = 1.0
		}
		entry := modelCatalogEntry{
			enum:          enum,
			alias:         alias,
			label:         label,
			family:        fam,
			checkpoint:    ckpt,
			icon:          strings.ToLower(strings.TrimSpace(s.Icon)),
			rank:          s.Rank,
			bucketID:      strings.TrimSpace(s.BucketID),
			wtuWeight:     weight,
			deprecated:    s.Deprecated,
			eligibleRoles: slices.Clone(s.EligibleRoles),
		}
		if fam == "openai" && cp.bucketHasRole(entry.bucketID, "3p_reserve") {
			cp.has3POpenAI = true
		}
		upperEnum := strings.ToUpper(enum)
		cp.entryByUpperEnum[upperEnum] = entry
		cp.canonicalAliasByEnum[upperEnum] = alias
		if entry.bucketID != "" {
			cp.enumBucketHints[upperEnum] = entry.bucketID
		}
		for _, key := range []string{alias, enum, label} {
			if k := strings.ToLower(strings.TrimSpace(key)); k != "" {
				cp.catalogByQuery[k] = entry
			}
		}
		for _, a := range s.Aliases {
			if k := strings.ToLower(strings.TrimSpace(a)); k != "" {
				cp.catalogByQuery[k] = entry
			}
		}
		if ckpt != "" && s.WTUWeight > 0 {
			if _, exists := cp.checkpointWTUWeight[ckpt]; !exists {
				cp.checkpointWTUWeight[ckpt] = s.WTUWeight
			}
		}
		if strings.Contains(strings.ToLower(alias+" "+label+" "+enum), "orchestrator") {
			cp.orchestratorEnums[upperEnum] = true
		}
		if fam == "google" && (s.Rank == 1 || cp.isLiteBucket(entry.bucketID)) && !cp.hasDefaultLiteModel {
			cp.defaultLiteModel = s
			cp.hasDefaultLiteModel = true
		}
		if fam != "" && fam != "google" {
			addNonGoogle(ckpt)
			addNonGoogle(alias)
		}
		if fam != "" && fam != "openai" {
			addNonOpenAI(ckpt)
		}
	}

	// Pass 2: resolve Op A/B/C/D and outage fallback chains.
	for _, s := range p.Models {
		upperEnum := strings.ToUpper(specEnum(s))
		if upperEnum == "" {
			continue
		}
		if len(s.OpA) > 0 {
			cp.opAMap[upperEnum] = cp.makeRungs(s.OpA)
		}
		if len(s.OpB) > 0 {
			cp.opBChainMap[upperEnum] = cp.resolveRefEnums(s.OpB)
		}
		if len(s.OpC) > 0 {
			cp.opCMap[upperEnum] = cp.makeRungs(s.OpC)
		}
		if len(s.OpD) > 0 {
			cp.opDSubMap[upperEnum] = cp.resolveRefEnums(s.OpD)
		}
		if len(s.OutageFallbacks) > 0 {
			cp.outageFBMap[upperEnum] = cp.resolveRefEnums(s.OutageFallbacks)
		}
	}

	// Determine primary Anthropic and OpenAI 3P checkpoints from cascade profiles or model order.
	for _, profName := range []string{"anthropic-verifier", "3p-worker"} {
		if spec, ok := p.CascadeProfiles[profName]; ok && spec.DefaultPrimary != "" {
			if ms, _, found := p.ResolveModelRef(spec.DefaultPrimary); found && strings.EqualFold(ms.Family, "anthropic") && ms.Checkpoint != "" {
				cp.primaryAnthCheckpoint = strings.ToLower(strings.TrimSpace(ms.Checkpoint))
				break
			}
		}
	}
	if cp.primaryAnthCheckpoint == "" {
		for _, s := range p.Models {
			if strings.EqualFold(s.Family, "anthropic") && !s.Deprecated && s.Checkpoint != "" {
				cp.primaryAnthCheckpoint = strings.ToLower(strings.TrimSpace(s.Checkpoint))
				break
			}
		}
	}
	if cp.primaryAnthCheckpoint == "" {
		for _, s := range p.Models {
			if strings.EqualFold(s.Family, "anthropic") && s.Checkpoint != "" {
				cp.primaryAnthCheckpoint = strings.ToLower(strings.TrimSpace(s.Checkpoint))
				break
			}
		}
	}
	for _, profName := range []string{"openai-verifier", "3p-worker"} {
		if spec, ok := p.CascadeProfiles[profName]; ok && spec.DefaultPrimary != "" {
			if ms, _, found := p.ResolveModelRef(spec.DefaultPrimary); found && strings.EqualFold(ms.Family, "openai") && ms.Checkpoint != "" {
				cp.primaryOpenAICheckpoint = strings.ToLower(strings.TrimSpace(ms.Checkpoint))
				break
			}
		}
	}
	if cp.primaryOpenAICheckpoint == "" {
		for _, s := range p.Models {
			if strings.EqualFold(s.Family, "openai") && !s.Deprecated && s.Checkpoint != "" && !strings.EqualFold(s.Checkpoint, "codex") {
				cp.primaryOpenAICheckpoint = strings.ToLower(strings.TrimSpace(s.Checkpoint))
				break
			}
		}
	}
	if cp.primaryOpenAICheckpoint == "" {
		for _, s := range p.Models {
			if strings.EqualFold(s.Family, "openai") && s.Checkpoint != "" {
				cp.primaryOpenAICheckpoint = strings.ToLower(strings.TrimSpace(s.Checkpoint))
				break
			}
		}
	}

	// Build rank-indexed Google and Anthropic pools dynamically.
	type rankedGoogle struct {
		enum      string
		alias     string
		bucketID  string
		classPri  int // 0=next non-WTU, 1=secondary call-metered, 2=WTU
		isOrch    int
		think     int
		order     int
		rank      int
		isWTU     bool
		isNext    bool
		isFT      bool
		isProNext bool
		entry     modelCatalogEntry
	}
	var allGoogle []rankedGoogle
	type rankedPeer struct {
		enum   string
		rank   int
		weight float64
		order  int
	}
	var anthPeers []rankedPeer
	var openaiPeers []rankedPeer

	for idx, s := range p.Models {
		enum := specEnum(s)
		if enum == "" {
			continue
		}
		upperEnum := strings.ToUpper(enum)
		entry := cp.entryByUpperEnum[upperEnum]
		switch entry.family {
		case "google":
			isWTU := cp.isBucketWTU(entry.bucketID)
			isNext := cp.isNextModelBucket(entry.bucketID)
			isFT := cp.isFlashTrustBucket(entry.bucketID)
			isProNext := cp.isProNextBucket(entry.bucketID)
			classPri := 1
			switch {
			case isNext && !isWTU:
				classPri = 0
			case isWTU:
				classPri = 2
			}
			isOrch := 0
			if cp.orchestratorEnums[upperEnum] {
				isOrch = 1
			}
			allGoogle = append(allGoogle, rankedGoogle{
				enum: enum, alias: entry.alias, bucketID: entry.bucketID,
				classPri: classPri, isOrch: isOrch, think: liteThinkingScore(entry.label),
				order: idx, rank: entry.rank, isWTU: isWTU, isNext: isNext, isFT: isFT,
				isProNext: isProNext, entry: entry,
			})
		case "anthropic":
			isPrimary := (cp.primaryAnthCheckpoint != "" && strings.EqualFold(entry.checkpoint, cp.primaryAnthCheckpoint)) ||
				(cp.primaryAnthCheckpoint == "" && entry.wtuWeight <= 1.0)
			if isPrimary {
				cp.anthPrimaryByRank[entry.rank] = append(cp.anthPrimaryByRank[entry.rank], enum)
				cp.anthVerifierLadder = append(cp.anthVerifierLadder, anthVerifierStep{
					enum: enum, alias: entry.alias, rank: entry.rank,
					think: liteThinkingScore(entry.label), order: idx,
				})
			} else {
				anthPeers = append(anthPeers, rankedPeer{enum: enum, rank: entry.rank, weight: entry.wtuWeight, order: idx})
			}
		case "openai":
			isPrimary := (cp.primaryOpenAICheckpoint != "" && strings.EqualFold(entry.checkpoint, cp.primaryOpenAICheckpoint)) ||
				(cp.primaryOpenAICheckpoint == "" && entry.wtuWeight <= 1.0)
			if isPrimary {
				cp.openaiPrimaryByRank[entry.rank] = append(cp.openaiPrimaryByRank[entry.rank], enum)
				cp.openaiVerifierLadder = append(cp.openaiVerifierLadder, anthVerifierStep{
					enum: enum, alias: entry.alias, rank: entry.rank,
					think: liteThinkingScore(entry.label), order: idx,
				})
			} else {
				openaiPeers = append(openaiPeers, rankedPeer{enum: enum, rank: entry.rank, weight: entry.wtuWeight, order: idx})
			}
		}
	}

	// Sort Google pools per rank: Next non-WTU first (non-orch before orch),
	// then call-metered secondary (higher thinking first), then WTU (higher thinking first).
	slices.SortFunc(allGoogle, func(a, b rankedGoogle) int {
		return cmp.Or(
			cmp.Compare(a.rank, b.rank),
			cmp.Compare(a.classPri, b.classPri),
			cmp.Compare(a.isOrch, b.isOrch),
			cmp.Compare(b.think, a.think),
			cmp.Compare(a.order, b.order),
		)
	})
	for _, g := range allGoogle {
		cp.googleByRank[g.rank] = append(cp.googleByRank[g.rank], g.enum)
	}

	// Sort Anthropic and OpenAI 3P verifier ladders ascending by rank -> thinking score -> order.
	slices.SortFunc(cp.anthVerifierLadder, func(a, b anthVerifierStep) int {
		return cmp.Or(cmp.Compare(a.rank, b.rank), cmp.Compare(a.think, b.think), cmp.Compare(a.order, b.order))
	})
	slices.SortFunc(anthPeers, func(a, b rankedPeer) int {
		return cmp.Or(cmp.Compare(a.rank, b.rank), cmp.Compare(a.weight, b.weight), cmp.Compare(a.order, b.order))
	})
	for _, peer := range anthPeers {
		cp.anthPeerByRank[peer.rank] = append(cp.anthPeerByRank[peer.rank], peer.enum)
	}
	slices.SortFunc(cp.openaiVerifierLadder, func(a, b anthVerifierStep) int {
		return cmp.Or(cmp.Compare(a.rank, b.rank), cmp.Compare(a.think, b.think), cmp.Compare(a.order, b.order))
	})
	slices.SortFunc(openaiPeers, func(a, b rankedPeer) int {
		return cmp.Or(cmp.Compare(a.rank, b.rank), cmp.Compare(a.weight, b.weight), cmp.Compare(a.order, b.order))
	})
	for _, peer := range openaiPeers {
		cp.openaiPeerByRank[peer.rank] = append(cp.openaiPeerByRank[peer.rank], peer.enum)
	}

	// Build call-metered Flash Trust rungs (best highest-rank model per flash_trust bucket, Next first).
	bestByFTBucket := make(map[string]rankedGoogle)
	bestR2ByFTBucket := make(map[string]rankedGoogle)
	bestByOffloadBucket := make(map[string]rankedGoogle)
	for _, g := range allGoogle {
		if g.isWTU || g.rank <= 1 {
			continue
		}
		bLow := strings.ToLower(g.bucketID)
		if g.isFT {
			prev, ok := bestByFTBucket[bLow]
			if !ok || cmp.Or(cmp.Compare(g.rank, prev.rank), cmp.Compare(g.think, prev.think), cmp.Compare(prev.isOrch, g.isOrch)) > 0 {
				bestByFTBucket[bLow] = g
			}
			if g.rank == 2 {
				prev2, ok2 := bestR2ByFTBucket[bLow]
				if !ok2 || cmp.Or(cmp.Compare(g.think, prev2.think), cmp.Compare(prev2.order, g.order)) > 0 {
					bestR2ByFTBucket[bLow] = g
				}
			}
		}
		if g.isFT || g.isNext {
			prev, ok := bestByOffloadBucket[bLow]
			if !ok || cmp.Or(cmp.Compare(prev.isOrch, g.isOrch), cmp.Compare(g.rank, prev.rank), cmp.Compare(g.think, prev.think)) > 0 {
				bestByOffloadBucket[bLow] = g
			}
		}
	}

	var ftReps []rankedGoogle
	for _, g := range bestByFTBucket {
		ftReps = append(ftReps, g)
	}
	slices.SortFunc(ftReps, func(a, b rankedGoogle) int {
		return cmp.Or(boolInt(b.isNext)-boolInt(a.isNext), cmp.Compare(a.order, b.order))
	})
	for _, g := range ftReps {
		cp.flashTrustRungs = append(cp.flashTrustRungs, cascadeRung{enum: g.enum, alias: g.alias})
	}

	var r2Reps []rankedGoogle
	for _, g := range bestR2ByFTBucket {
		r2Reps = append(r2Reps, g)
	}
	slices.SortFunc(r2Reps, func(a, b rankedGoogle) int {
		return cmp.Or(boolInt(b.isNext)-boolInt(a.isNext), cmp.Compare(a.order, b.order))
	})
	for _, g := range r2Reps {
		r := cascadeRung{enum: g.enum, alias: g.alias}
		cp.r2FlashTrustRungs = append(cp.r2FlashTrustRungs, r)
		if !g.isNext {
			cp.r2SecondaryFallbackRungs = append(cp.r2SecondaryFallbackRungs, r)
		}
	}

	var offloadReps []rankedGoogle
	for _, g := range bestByOffloadBucket {
		offloadReps = append(offloadReps, g)
	}
	offloadClass := func(g rankedGoogle) int {
		switch {
		case g.isNext && g.isFT:
			return 0 // flash-next first
		case g.isNext:
			return 1 // pro-next second
		default:
			return 2 // secondary flash-trust third
		}
	}
	slices.SortFunc(offloadReps, func(a, b rankedGoogle) int {
		return cmp.Or(cmp.Compare(offloadClass(a), offloadClass(b)), cmp.Compare(a.order, b.order))
	})
	for _, g := range offloadReps {
		cp.wtuOffloadRungs = append(cp.wtuOffloadRungs, cascadeRung{enum: g.enum, alias: g.alias})
	}

	// Build lite spillover candidates (call-metered R2 next -> R2 secondary -> lite op_c -> call-metered R3).
	seenSpill := make(map[string]bool)
	addSpill := func(enum string) {
		u := strings.ToUpper(strings.TrimSpace(enum))
		if u == "" || seenSpill[u] {
			return
		}
		if e, ok := cp.entryByUpperEnum[u]; ok && e.rank > 1 && !cp.isBucketWTU(e.bucketID) {
			seenSpill[u] = true
			cp.liteSpilloverCandidates = append(cp.liteSpilloverCandidates, e)
		}
	}
	for _, g := range allGoogle {
		if g.rank == 2 && !g.isWTU {
			addSpill(g.enum)
		}
	}
	if cp.hasDefaultLiteModel {
		for _, r := range cp.opCMap[strings.ToUpper(specEnum(cp.defaultLiteModel))] {
			addSpill(r.enum)
		}
	}
	for _, g := range allGoogle {
		if g.rank == 3 && !g.isWTU {
			addSpill(g.enum)
		}
	}

	// Build profile-driven model_tier ladder (non-orchestrator, non-lite Next-role models, highest rank first).
	var nextTierEntries []rankedGoogle
	nextTierSet := make(map[string]bool)
	for _, g := range allGoogle {
		if g.isNext && g.isOrch == 0 && g.rank > 1 && !cp.isLiteBucket(g.bucketID) {
			nextTierEntries = append(nextTierEntries, g)
		}
	}
	slices.SortFunc(nextTierEntries, func(a, b rankedGoogle) int {
		return cmp.Or(
			cmp.Compare(b.rank, a.rank),
			cmp.Compare(b.think, a.think),
			cmp.Compare(a.order, b.order),
		)
	})
	for _, g := range nextTierEntries {
		u := strings.ToUpper(g.enum)
		if !nextTierSet[u] {
			nextTierSet[u] = true
			cp.nextModelTierEnums = append(cp.nextModelTierEnums, g.enum)
		}
	}

	// Build strictly intra-checkpoint thinking_effort ladders (highest -> lowest effort)
	// for all non-next, non-orchestrator, non-lite checkpoints with >= 2 effort variants.
	type effortEntry struct {
		enum   string
		effort int
		rank   int
		order  int
	}
	byCkpt := make(map[string][]effortEntry)
	for idx, s := range p.Models {
		enum := specEnum(s)
		if enum == "" {
			continue
		}
		upper := strings.ToUpper(enum)
		entry := cp.entryByUpperEnum[upper]
		if nextTierSet[upper] || cp.orchestratorEnums[upper] || entry.rank <= 1 || cp.isLiteBucket(entry.bucketID) {
			continue
		}
		ckpt := strings.ToLower(strings.TrimSpace(entry.checkpoint))
		if ckpt == "" {
			continue
		}
		eff := effortLevelScore(s.Alias + " " + s.Label + " " + s.Code)
		if eff == 0 {
			continue
		}
		byCkpt[ckpt] = append(byCkpt[ckpt], effortEntry{enum: enum, effort: eff, rank: entry.rank, order: idx})
	}
	for ckpt, list := range byCkpt {
		if len(list) < 2 {
			continue
		}
		slices.SortFunc(list, func(a, b effortEntry) int {
			return cmp.Or(
				cmp.Compare(b.effort, a.effort),
				cmp.Compare(b.rank, a.rank),
				cmp.Compare(a.order, b.order),
			)
		})
		rungs := make([]string, 0, len(list))
		seenRung := make(map[string]bool, len(list))
		for _, it := range list {
			u := strings.ToUpper(it.enum)
			if seenRung[u] {
				continue
			}
			seenRung[u] = true
			rungs = append(rungs, it.enum)
			cp.thinkingCheckpointByEnum[u] = ckpt
		}
		if len(rungs) >= 2 {
			cp.thinkingEffortLadders[ckpt] = rungs
		} else {
			for _, en := range rungs {
				delete(cp.thinkingCheckpointByEnum, strings.ToUpper(en))
			}
		}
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

func (cp *compiledProfile) threePVerifierLadderForFamily(fam string) []anthVerifierStep {
	switch strings.ToLower(strings.TrimSpace(fam)) {
	case "openai":
		if len(cp.openaiVerifierLadder) > 0 {
			return cp.openaiVerifierLadder
		}
		return cp.anthVerifierLadder
	default:
		if len(cp.anthVerifierLadder) > 0 {
			return cp.anthVerifierLadder
		}
		return cp.openaiVerifierLadder
	}
}

func (cp *compiledProfile) threePPrimaryByRankForFamily(fam string, rank int) []string {
	switch strings.ToLower(strings.TrimSpace(fam)) {
	case "openai":
		if len(cp.openaiPrimaryByRank[rank]) > 0 {
			return cp.openaiPrimaryByRank[rank]
		}
		return cp.anthPrimaryByRank[rank]
	default:
		if len(cp.anthPrimaryByRank[rank]) > 0 {
			return cp.anthPrimaryByRank[rank]
		}
		return cp.openaiPrimaryByRank[rank]
	}
}

func (cp *compiledProfile) threePPeerByRankForFamily(fam string, rank int) []string {
	switch strings.ToLower(strings.TrimSpace(fam)) {
	case "openai":
		if len(cp.openaiPeerByRank[rank]) > 0 {
			return cp.openaiPeerByRank[rank]
		}
		return cp.anthPeerByRank[rank]
	default:
		if len(cp.anthPeerByRank[rank]) > 0 {
			return cp.anthPeerByRank[rank]
		}
		return cp.openaiPeerByRank[rank]
	}
}

func (cp *compiledProfile) threePVerifierAliasForTier(fam, tier string) string {
	normTier := NormalizeCostTier(tier)
	wantRank := 2
	switch normTier {
	case CostTierComplex:
		wantRank = 3
	case CostTierCritical:
		wantRank = 4
	}
	if strings.EqualFold(strings.TrimSpace(fam), "openai") {
		ladder := cp.openaiVerifierLadder
		// Prefer exact rank match on primary OpenAI 3P checkpoint (e.g. astra-low/medium/xhigh),
		// then peer OpenAI 3P checkpoints (e.g. sol-low/medium/high/xhigh), then openai-verifier primary.
		for _, step := range ladder {
			if step.rank == wantRank {
				return step.alias
			}
		}
		for _, en := range cp.openaiPeerByRank[wantRank] {
			if e, ok := cp.entryByUpperEnum[strings.ToUpper(en)]; ok && e.alias != "" {
				return e.alias
			}
		}
		if len(ladder) > 0 {
			return ladder[0].alias
		}
		if al := cp.cascadePrimaryAlias("openai-verifier"); al != "" {
			return al
		}
		return "codex"
	}
	// Anthropic default: keep canonical opus-{low,medium,high} on profiles without
	// deprecated opus, and prefer active primary Anthropic checkpoint when opus is deprecated.
	defaultOpus := "opus-low"
	switch normTier {
	case CostTierComplex:
		defaultOpus = "opus-medium"
	case CostTierCritical:
		defaultOpus = "opus-high"
	}
	if e, ok := cp.lookup(defaultOpus); ok && e.deprecated {
		for _, step := range cp.anthVerifierLadder {
			if step.rank == wantRank {
				return step.alias
			}
		}
		if rep := cp.fariReplacementEnums(e.label, e.enum, e.alias); len(rep) > 0 {
			return cp.canonicalAliasForEnum(rep[0])
		}
	}
	return defaultOpus
}

// fariReplacementEnums resolves Fari-declared checkpoint replacements (from
// `decision param "replacement"` in modeltaper `.fari` files) to concrete
// profile model enums ordered by matching effort level and cost rank.
func (cp *compiledProfile) fariReplacementEnums(label, enum, alias string) []string {
	repID := modeltaper.ReplacementFor(enum, label, alias)
	if repID == "" {
		return nil
	}
	primEff := effortLevelScore(label + " " + alias + " " + enum)
	primRank := cp.inferCostRank(label, enum, alias)
	type cand struct {
		enum      string
		effDiff   int
		rankDiff  int
		order     int
	}
	var cands []cand
	for idx, s := range cp.models {
		en := specEnum(s)
		if en == "" || strings.EqualFold(en, enum) {
			continue
		}
		al := specAlias(s)
		if modeltaper.Match(en, s.Label, al, s.Checkpoint) != repID {
			continue
		}
		cEff := effortLevelScore(s.Label + " " + al + " " + en)
		// Map max(5) <-> xhigh(4) smoothly when one checkpoint caps at xhigh and the other at max.
		pEff := primEff
		if pEff == 5 && cEff == 4 {
			pEff = 4
		} else if pEff == 4 && cEff == 5 {
			cEff = 4
		}
		effDiff := pEff - cEff
		if effDiff < 0 {
			effDiff = -effDiff
		}
		rankDiff := primRank - s.Rank
		if rankDiff < 0 {
			rankDiff = -rankDiff
		}
		cands = append(cands, cand{enum: en, effDiff: effDiff, rankDiff: rankDiff, order: idx})
	}
	if len(cands) == 0 {
		return nil
	}
	slices.SortFunc(cands, func(a, b cand) int {
		return cmp.Or(cmp.Compare(a.effDiff, b.effDiff), cmp.Compare(a.rankDiff, b.rankDiff), cmp.Compare(a.order, b.order))
	})
	out := make([]string, 0, len(cands))
	for _, c := range cands {
		out = append(out, c.enum)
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
	b, ok := cp.bucketSpec(bid)
	return ok && b.HasRole("next") && !b.HasRole("flash_trust")
}
func (cp *compiledProfile) isFlashNextBucket(bid string) bool {
	b, ok := cp.bucketSpec(bid)
	return ok && b.HasRole("next") && b.HasRole("flash_trust")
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
	if len(refs) == 0 {
		return nil
	}
	out := make([]string, 0, len(refs))
	for _, r := range refs {
		if en := cp.resolveRefEnum(r); en != "" {
			out = append(out, en)
		}
	}
	return out
}

func (cp *compiledProfile) makeRungs(refs []string) []cascadeRung {
	if len(refs) == 0 {
		return nil
	}
	out := make([]cascadeRung, 0, len(refs))
	for _, ref := range refs {
		trimmed := strings.TrimSpace(ref)
		if trimmed == "" {
			continue
		}
		ms, ov, ok := cp.raw.ResolveModelRef(trimmed)
		if ok {
			en := specEnum(ms)
			out = append(out, cascadeRung{enum: en, alias: specAlias(ms), overflowOnly: ov})
			continue
		}
		rawEn := strings.TrimSpace(strings.TrimPrefix(trimmed, "!"))
		if rawEn != "" {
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

func (cp *compiledProfile) canonicalAliasForEnum(enum string) string {
	if a, ok := cp.canonicalAliasByEnum[strings.ToUpper(strings.TrimSpace(enum))]; ok && a != "" {
		return a
	}
	if e, ok := cp.lookup(enum); ok && e.alias != "" {
		return e.alias
	}
	return strings.TrimSpace(enum)
}

func (cp *compiledProfile) canonicalAliasForModel(m lsclient.ModelInfo) string {
	if a, ok := cp.canonicalAliasByEnum[strings.ToUpper(strings.TrimSpace(m.ModelEnum))]; ok && a != "" {
		return a
	}
	if e, ok := cp.lookupModelInfo(m); ok && e.alias != "" {
		return e.alias
	}
	return strings.TrimSpace(m.ModelEnum)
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
	if !cp.hasExplicitNonGoogleMarker(joined) && (containsAny(joined, cp.liteMatchers...) || containsAny(joined, cp.nextGenLiteMatchers...)) {
		return "google"
	}
	if hasExplicitXAIMarker(joined) {
		return "xai"
	}
	bestLen, bestFam := 0, ""
	for _, s := range cp.models {
		fam := strings.ToLower(strings.TrimSpace(s.Family))
		if fam == "" {
			continue
		}
		for _, tok := range []string{s.Code, s.Alias, s.Checkpoint} {
			low := strings.ToLower(strings.TrimSpace(tok))
			if len(low) >= 4 && !ambiguousSubTokens[low] && strings.Contains(joined, low) && len(low) > bestLen {
				bestLen, bestFam = len(low), fam
			}
		}
	}
	return bestFam
}

func (cp *compiledProfile) isNextGenLiteModel(m lsclient.ModelInfo) bool {
	joined := modelSearchText(m, true)
	return joined != "" && !cp.hasExplicitNonGoogleMarker(joined) &&
		len(cp.nextGenLiteMatchers) > 0 && containsAny(joined, cp.nextGenLiteMatchers...)
}

func (cp *compiledProfile) isLiteModel(m lsclient.ModelInfo) bool {
	if cp.isNextGenLiteModel(m) {
		return true
	}
	joined := modelSearchText(m, false)
	if cp.hasExplicitNonGoogleMarker(joined) {
		return false
	}
	if len(cp.liteMatchers) > 0 && (containsAny(strings.ToLower(strings.TrimSpace(m.Label)), cp.liteMatchers...) || containsAny(joined, cp.liteMatchers...)) {
		return true
	}
	if e, ok := cp.lookupModelInfo(m); ok && e.family == "google" && (e.rank == 1 || cp.isLiteBucket(e.bucketID)) {
		return true
	}
	return false
}

func (cp *compiledProfile) liteFamilyGen(m lsclient.ModelInfo) int {
	low := modelSearchText(m, true)
	for _, ng := range cp.nextGenLiteMatchers {
		if !containsAny(ng, "flash-lite", "flash lite") && strings.Contains(low, ng) {
			return 1000
		}
	}
	if match := geminiVersionRe.FindStringSubmatch(strings.ToLower(strings.TrimSpace(m.Label))); len(match) >= 2 {
		if major, err := strconv.Atoi(match[1]); err == nil {
			minor := 0
			if len(match) >= 3 && match[2] != "" {
				minor, _ = strconv.Atoi(match[2])
			}
			return major*100 + minor*10
		}
	}
	if len(cp.nextGenLiteMatchers) > 0 && containsAny(low, cp.nextGenLiteMatchers...) {
		return 400
	}
	return 300
}

func (cp *compiledProfile) inferCostRank(label, enum, requested string) int {
	combined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if combined == "" {
		return 3
	}
	if isLiteralLiteToken(label, enum, requested) {
		return 1
	}
	if rank, ok := InferClaudeModelRank(label, enum, requested); ok {
		return rank
	}
	if rank, ok := InferOpenCodeModelRank(label, enum, requested); ok {
		return rank
	}
	if e, ok := cp.lookupAny(enum, requested, label); ok && e.rank > 0 {
		return e.rank
	}
	if rank, ok := InferCodexModelRank(label, enum, requested); ok {
		return rank
	}
	if rank, ok := InferCursorModelRank(label, enum, requested); ok {
		return rank
	}
	if !cp.hasExplicitNonGoogleMarker(combined) &&
		(containsAny(combined, cp.liteMatchers...) || containsAny(combined, cp.nextGenLiteMatchers...)) {
		return 1
	}
	bestLen, bestRank := 0, 0
	for _, s := range cp.models {
		if s.Rank <= 0 || strings.EqualFold(strings.TrimSpace(s.Checkpoint), "codex") {
			continue
		}
		for _, tok := range []string{s.Code, s.Label, s.Alias} {
			low := strings.ToLower(strings.TrimSpace(tok))
			if len(low) >= 4 && !ambiguousSubTokens[low] && strings.Contains(combined, low) && len(low) > bestLen {
				bestLen, bestRank = len(low), s.Rank
			}
		}
	}
	if bestRank > 0 {
		return bestRank
	}
	for _, r := range publicRankRules {
		if containsAny(combined, r.subs...) {
			return r.rank
		}
	}
	has := tokenizeModelText(combined)
	switch {
	case has["max"] || has["xhigh"] || has["highest"]:
		return 4
	case (has["pro"] || has["opus"]) && has["high"] && !has["low"] && !has["medium"] && !has["med"]:
		if !has["opus"] {
			if rk := cp.profileProHighRank(label, enum, requested); rk > 0 {
				return rk
			}
		}
		return 4
	case has["low"]:
		return 2
	case has["flash"] && !has["pro"] && !has["high"]:
		return 2
	}
	return 3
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
	if ckpt := InferClaudeCheckpoint(label, enum, requested); ckpt != "" {
		return ckpt
	}
	if ckpt := InferOpenCodeCheckpoint(label, enum, requested); ckpt != "" {
		return ckpt
	}
	if e, ok := cp.lookupAny(enum, requested, label); ok && e.checkpoint != "" {
		return e.checkpoint
	}
	if ckpt := InferCodexCheckpoint(label, enum, requested); ckpt != "" {
		return ckpt
	}
	if ckpt := InferCursorCheckpoint(label, enum, requested); ckpt != "" {
		return ckpt
	}
	if !cp.hasExplicitNonGoogleMarker(joined) &&
		(containsAny(joined, cp.liteMatchers...) || containsAny(joined, cp.nextGenLiteMatchers...)) {
		return "flash-lite"
	}
	bestLen, bestCP := 0, ""
	for _, s := range cp.models {
		ckpt := strings.ToLower(strings.TrimSpace(s.Checkpoint))
		if ckpt == "" || strings.EqualFold(ckpt, "codex") {
			continue
		}
		for _, tok := range []string{s.Code, s.Label, s.Alias, ckpt} {
			low := strings.ToLower(strings.TrimSpace(tok))
			if len(low) >= 4 && !ambiguousSubTokens[low] && strings.Contains(joined, low) && len(low) > bestLen {
				bestLen, bestCP = len(low), ckpt
			}
		}
	}
	if bestCP != "" {
		return bestCP
	}
	for _, r := range publicCheckpointRules {
		if containsAny(joined, r.subs...) {
			return r.name
		}
	}
	return "other"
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

var publicRankRules = []struct {
	rank int
	subs []string
}{
	{1, []string{"flash-lite", "flash lite", "flash_lite", "4.0-flash-lite", "4-flash-lite", "4.0 flash lite", "4 flash lite"}},
	{4, []string{"pro-max", "pro max", "pro-next", "pro next", "pro-orchestrator", "pro orchestrator", "opus-high", "opus-max", "opus (high)", "opus (max)"}},
	{2, []string{"flash-next", "flash next", "opus-low", "opus (low)"}},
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
	isHostSpecific := isCodexModelIDWithProfile(enum, cp) || isCodexModelIDWithProfile(label, cp) ||
		IsClaudeModelID(enum) || IsClaudeModelID(label) || IsOpenCodeModelID(enum) || IsOpenCodeModelID(label) ||
		IsCursorModelID(enum) || IsCursorModelID(label)
	if !isHostSpecific {
		if e, ok := cp.lookupModelInfo(m); ok {
			e.enum, e.label = nonEmpty(enum, e.enum), nonEmpty(label, e.label)
			e.bucketID = nonEmpty(strings.TrimSpace(m.BucketID), e.bucketID)
			return e
		}
	}
	joined := modelSearchText(m, true)
	family := inferModelFamilyWithProfile(label, enum, "", cp)
	if family == "other" && hasExplicitXAIMarker(joined) {
		family = "xai"
	}
	if (IsOpenCodeModelID(enum) || IsOpenCodeModelID(label)) && family == "other" {
		if ocFam := openCodeModelFamily(label, enum, ""); ocFam != "" {
			family = ocFam
		}
	}
	if (IsClaudeModelID(enum) || IsClaudeModelID(label)) && family == "other" {
		family = "anthropic"
	}
	if (isCodexModelIDWithProfile(enum, cp) || isCodexModelIDWithProfile(label, cp) || containsAny(joined, "gpt", "o1-", "o3-", "o4-", "codex", "openai")) && family == "other" {
		family = "openai"
	}
	rank := 3
	if rk, ok := InferOpenCodeModelRank(label, enum, ""); ok {
		rank = rk
	} else if rk, ok := InferClaudeModelRank(label, enum, ""); ok {
		rank = rk
	} else if rk, ok := InferCodexModelRank(label, enum, ""); ok && family == "openai" {
		rank = rk
	} else if rk, ok := InferCursorModelRank(label, enum, ""); ok {
		rank = rk
	} else {
		has := tokenizeModelText(joined)
		switch {
		case cp.isLiteModel(m) || isLiteralLiteToken(label, enum, "") || has["lite"]:
			rank = 1
		case has["max"] || has["xhigh"] || has["highest"]:
			rank = 4
		case has["low"]:
			rank = 2
		case has["high"]:
			if rk := cp.profileProHighRank(label, enum, ""); rk > 0 {
				rank = rk
			} else if !hasTopEffortInCatalog(m, catalog) {
				rank = 4
			}
		case !has["medium"] && !has["med"]:
			rank = cp.inferCostRank(label, enum, "")
		}
	}
	bucketID := nonEmpty(strings.TrimSpace(m.BucketID), cp.bucketIDForModelInfo(m))
	return modelCatalogEntry{
		enum: enum, alias: nonEmpty(cp.canonicalAliasForModel(m), enum), label: label,
		family: family, checkpoint: cp.inferCheckpoint(label, enum, ""), rank: rank, bucketID: bucketID,
	}
}

var publicCheckpointRules = []struct {
	name string
	subs []string
}{
	{"flash-lite", []string{"flash-lite", "flash lite"}},
	{"pro", []string{"pro-max", "pro max", "pro-next", "pro next", "pro-high", "pro high", "pro-orchestrator", "pro orchestrator"}},
	{"flash", []string{"flash-next", "flash next", "flash"}},
	{"gpt-6.3-astra", []string{"6.3-astra", "6-3-astra", "6.3 astra", "astra-low", "astra-medium", "astra-high", "astra-xhigh", "astra-max", "astra ("}},
	{"gpt-6.2-sol", []string{"6.2-sol", "6-2-sol", "6.2 sol", "sol-low", "sol-medium", "sol-high", "sol-xhigh", "sol-max", "sol ("}},
	{"opus", []string{"opus"}},
	{"sonnet", []string{"sonnet"}},
	{"haiku", []string{"haiku"}},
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
	if (IsClaudeModelID(idSeed) && (len(ladder) == 0 || isDefaultEscalationLadder(ladder) || slices.Equal(ladder, DefaultClaudeEscalationLadder) ||
		(slices.ContainsFunc(ladder, IsClaudeModelID) && !slices.ContainsFunc(ladder, hasNonClaudeModelMarker)))) ||
		(len(ladder) > 0 && slices.Equal(ladder, DefaultClaudeEscalationLadder)) {
		return nextClaudeOfflineLadderTarget(currentEnum, currentLabel, currentRequested, ladder)
	}
	if (IsOpenCodeModelID(idSeed) && (len(ladder) == 0 || isDefaultEscalationLadder(ladder) || slices.Equal(ladder, DefaultOpenCodeEscalationLadder) ||
		slices.ContainsFunc(ladder, IsOpenCodeModelID))) ||
		(len(ladder) > 0 && slices.Equal(ladder, DefaultOpenCodeEscalationLadder)) {
		return nextOpenCodeOfflineLadderTarget(currentEnum, currentLabel, currentRequested, ladder)
	}
	if IsCursorModelID(idSeed) && (len(ladder) == 0 || isDefaultEscalationLadder(ladder) || slices.Equal(ladder, DefaultCursorEscalationLadder)) {
		return nextCursorOfflineLadderTarget(currentEnum, currentLabel, currentRequested, ladder)
	}
	if isCodexModelRef(currentEnum, currentLabel, currentRequested) {
		return "", "", "", "", false
	}
	if len(ladder) == 0 {
		ladder = ActiveEscalationLadder()
	}
	curRank, curEnum := InferModelCostRank(currentLabel, currentEnum, currentRequested), strings.TrimSpace(currentEnum)
	for i, rung := range ladder {
		rEnum, rLabel, _, _, known := CanonicalModelSpec(rung)
		if !strings.EqualFold(strings.TrimSpace(rung), strings.TrimSpace(currentRequested)) &&
			!(known && ((curEnum != "" && strings.EqualFold(rEnum, curEnum)) || (currentLabel != "" && strings.EqualFold(rLabel, currentLabel)))) {
			continue
		}
		for _, nr := range ladder[i+1:] {
			nEnum, nLabel, nFam, _, nKnown := resolveModelOrInfer(nr)
			if r := strings.TrimSpace(nr); r != "" && (!nKnown || curEnum == "" || !strings.EqualFold(nEnum, curEnum)) {
				return r, nEnum, nLabel, nFam, true
			}
		}
		return "", "", "", "", false
	}
	for _, nr := range ladder {
		nEnum, nLabel, nFam, nRank, nKnown := resolveModelOrInfer(nr)
		if nKnown && nRank > curRank && !strings.EqualFold(nEnum, curEnum) {
			return strings.TrimSpace(nr), nEnum, nLabel, nFam, true
		}
	}
	return "", "", "", "", false
}

var geminiVersionRe = regexp.MustCompile(`(?i)\bgemini[\s-]+(\d+)(?:\.(\d+))?\b`)

// IsNextGenLiteModel reports whether m represents a next-generation Google lite
// model declared in the active ModelProfile's NextGenLiteMatchers.
func IsNextGenLiteModel(m lsclient.ModelInfo) bool {
	return currentCompiledProfile().isNextGenLiteModel(m)
}

func isLiteModel(m lsclient.ModelInfo) bool {
	return currentCompiledProfile().isLiteModel(m)
}

func liteThinkingScore(label string) int { return placement.LiteThinkingScore(label) }

// SelectHighestLiteModel picks the highest-ranked enabled Gemini Flash Lite or
// next-gen lite model with headroom (!QuotaKnown || QuotaPct > floorPct).
func SelectHighestLiteModel(models []lsclient.ModelInfo, floorPct float64) (lsclient.ModelInfo, bool) {
	prof := currentCompiledProfile()
	cands := make([]placement.LiteCandidate, len(models))
	for i, m := range models {
		isLite := prof.isLiteModel(m)
		var isNG bool
		var gen, think int
		if isLite && !m.Disabled {
			isNG, gen, think = prof.isNextGenLiteModel(m), prof.liteFamilyGen(m), liteThinkingScore(m.Label)
		}
		cands[i] = placement.LiteCandidate{Index: i, Disabled: m.Disabled, IsLite: isLite, IsNextGen: isNG, FamilyGen: gen, ThinkingScore: think, QuotaKnown: m.QuotaKnown, QuotaPct: m.QuotaPct}
	}
	best, ok := placement.SelectHighestLite(cands, floorPct)
	if !ok {
		return lsclient.ModelInfo{}, false
	}
	return models[best.Index], true
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// ResolveLiteWithCascade resolves a logical Flash Lite request against the live
// Language Server model catalog, auto-promoting next-gen lite or cascading horizontally.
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
		for _, host := range []struct {
			match   bool
			resolve func([]lsclient.ModelInfo, CascadeRequest) (CascadeDecision, error)
			rank    func(string, string, string) int
			prefix  string
			hardErr bool
		}{
			{IsClaudeModelCatalog(models, profile), resolveClaudeCascade, InferModelCostRank, "Claude haiku spillover", true},
			{IsOpenCodeModelCatalog(models, profile), resolveOpenCodeCascade, InferModelCostRank, "OpenCode lite spillover", true},
			{IsCursorModelCatalog(models, profile), resolveCursorCascade, inferCursorModelRankForRef, "Cursor lite spillover", false},
			{!strings.EqualFold(profile, "cursor") && !strings.EqualFold(profile, "claude") && !strings.EqualFold(profile, "opencode") && IsCodexModelCatalog(models),
				func(m []lsclient.ModelInfo, r CascadeRequest) (CascadeDecision, error) {
					r.ModelProfile = ""
					return resolveCodexCascade(m, r)
				}, InferModelCostRank, "Codex mini/nano spillover", false},
		} {
			if !host.match {
				continue
			}
			dec, cErr := host.resolve(models, liteReq)
			if cErr != nil {
				if host.hardErr {
					return lsclient.ResolvedModel{}, "", "", cErr
				}
				continue
			}
			note := ""
			if host.rank(dec.Resolved.Label, dec.Resolved.Enum, "") > 1 {
				note = fmt.Sprintf("%s -> %s", host.prefix, dec.Resolved.Enum)
			}
			return dec.Resolved, dec.Resolved.Enum, note, nil
		}
	}
	var hasLiteCatalog, anyLiteEnabled, anyLiteQuotaKnown bool
	maxLiteQuota := -1.0
	if err == nil {
		for _, m := range models {
			if !prof.isLiteModel(m) {
				continue
			}
			hasLiteCatalog = true
			if !m.Disabled {
				anyLiteEnabled = true
				if m.QuotaKnown && (!anyLiteQuotaKnown || m.QuotaPct > maxLiteQuota) {
					anyLiteQuotaKnown, maxLiteQuota = true, m.QuotaPct
				}
			}
		}
	}
	if err != nil || !hasLiteCatalog {
		res, rErr := ls.ResolveModel(ctx, liteAlias)
		return res, liteAlias, "", rErr
	}
	floorPct := LiteQuotaFloorPct()
	if best, ok := SelectHighestLiteModel(models, floorPct); ok {
		return lsclient.ResolvedModel{Enum: best.ModelEnum, Label: best.Label}, liteAlias, "", nil
	}
	liteReason := "no eligible Flash Lite model with quota headroom"
	if !anyLiteEnabled {
		liteReason = "Flash Lite disabled in live model catalog"
	} else if anyLiteQuotaKnown {
		liteReason = fmt.Sprintf("Flash Lite quota %.0f%% <= %.0f%% floor", maxLiteQuota, floorPct)
	}
	for _, cand := range prof.liteSpilloverCandidates {
		var picked lsclient.ModelInfo
		var ok bool
		labelLow := strings.ToLower(strings.TrimSpace(cand.label))
		for _, m := range models {
			if !m.Disabled && (!m.QuotaKnown || m.QuotaPct > floorPct) &&
				(strings.EqualFold(strings.TrimSpace(m.ModelEnum), cand.enum) ||
					(labelLow != "" && strings.Contains(strings.ToLower(m.Label), labelLow))) &&
				(!ok || m.QuotaPct > picked.QuotaPct) {
				picked, ok = m, true
			}
		}
		if ok {
			return lsclient.ResolvedModel{Enum: picked.ModelEnum, Label: picked.Label}, cand.alias,
				fmt.Sprintf("Flash Lite quota spillover (%s) -> %s (%s)", liteReason, picked.Label, cand.alias), nil
		}
	}
	fallbackAlias := nonEmpty(prof.modelForTier(CostTierComplex), prof.modelForTier(CostTierStandard))
	res, rErr := ls.ResolveModel(ctx, fallbackAlias)
	if rErr != nil {
		return res, fallbackAlias, "", rErr
	}
	return res, fallbackAlias, fmt.Sprintf("Flash Lite quota spillover (%s; standard tier unavailable) -> %s (%s)", liteReason, res.Label, fallbackAlias), nil
}
