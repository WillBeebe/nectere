package swarm

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/codevents"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
)

// taperCacheEval carries the resolved candidate target, compaction choice, and
// KV-cache break-even evaluation for a mid-task switch.
// Pointer-containing fields precede the scalar tail.
type taperCacheEval struct {
	target          TaperRungDecision
	tgtCat          string
	tgtGroup        string
	checkpointModel string
	fariAdvice      modeltaper.Advice
	breakEven       routing.CacheBreakEvenResult
	ctxTokens       int64
	compactNow      bool
	cacheCold       bool
	cachePreserved  bool
	isSingleJump    bool
	crossTier       bool
}

func kvCachePairKey(fromEnum, toEnum string) string {
	from := strings.ToUpper(strings.TrimSpace(fromEnum))
	to := strings.ToUpper(strings.TrimSpace(toEnum))
	if from == "" || to == "" {
		return ""
	}
	return from + "->" + to
}

func (c *dynamicModelController) seedKVCacheFromCodevents(dataDir string) {
	dir := strings.TrimSpace(dataDir)
	if c == nil || dir == "" {
		return
	}
	localFile := filepath.Join(dir, "events", "events.jsonl")
	remoteFile := filepath.Join(dir, "events", "remote_events.jsonl")
	if _, err := os.Stat(localFile); err != nil {
		if _, rErr := os.Stat(remoteFile); rErr != nil {
			return
		}
	}
	store, err := codevents.OpenStore(dir, nil)
	if err != nil {
		return
	}
	c.seedKVCacheFromCodeventsStore(store)
}

func (c *dynamicModelController) seedKVCacheFromCodeventsStore(store *codevents.Store) {
	if c == nil || store == nil {
		return
	}
	envs, err := store.List(codevents.Filter{
		Component:     "taper",
		Action:        "kv_cache_observed",
		Limit:         4096,
		IncludeRemote: true,
	})
	if err != nil || len(envs) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.kvCachePreserved == nil {
		c.kvCachePreserved = make(map[string]bool)
	}
	for _, env := range envs {
		var preserved bool
		switch strings.ToLower(strings.TrimSpace(env.Record.Outcome)) {
		case "preserve":
			preserved = true
		case "bust":
			preserved = false
		default:
			continue
		}
		recordPair := func(raw string) {
			raw = strings.TrimSpace(raw)
			if raw == "" {
				return
			}
			c.kvCachePreserved[raw] = preserved
			if from, to, ok := strings.Cut(raw, "->"); ok {
				if k := kvCachePairKey(from, to); k != "" {
					c.kvCachePreserved[k] = preserved
				}
				if np := taperpolicy.NormalizePair(from, to); np != "" {
					c.kvCachePreserved[np] = preserved
				}
			}
		}
		if len(env.Record.Attrs) > 0 {
			recordPair(env.Record.Attrs["raw_pair"])
			recordPair(env.Record.Attrs["pair"])
		}
	}
}

func (c *dynamicModelController) kvCacheObservedPreserved(fromEnum, toEnum string) (preserved, known bool) {
	if c == nil {
		return false, false
	}
	k := kvCachePairKey(fromEnum, toEnum)
	np := taperpolicy.NormalizePair(fromEnum, toEnum)
	if k == "" && np == "" {
		return false, false
	}
	c.mu.Lock()
	if k != "" {
		preserved, known = c.kvCachePreserved[k]
	}
	if !known && np != "" {
		preserved, known = c.kvCachePreserved[np]
	}
	c.mu.Unlock()
	return preserved, known
}

// observeSwitchCacheLocked inspects the first post-switch model call's token
// counters to record whether the KV cache was empirically preserved across the
// preceding warm switch, updating both TaperSwitchEvent.CachePreserved and
// c.kvCachePreserved[from->to]. Caller must hold c.mu.
func (c *dynamicModelController) observeSwitchCacheLocked(st *taperTrialState, cur lsclient.TokenUsage, delta routing.UsageDelta) {
	if c == nil || st == nil || !st.HasPendingCacheObservation {
		return
	}
	idx := st.LastSwitchIndex
	if idx < 0 || idx >= len(st.Switches) {
		st.HasPendingCacheObservation = false
		return
	}
	callDelta := cur.ModelCalls - st.LastSwitchAccountedCalls
	if callDelta <= 0 {
		return
	}
	sw := &st.Switches[idx]
	if sw.CachePreserved != nil {
		st.HasPendingCacheObservation = false
		return
	}
	if delta.AggregateOnlyRemote {
		st.HasPendingCacheObservation = false
		return
	}

	var (
		observed  bool
		preserved bool
	)
	if callDelta == 1 {
		lastCacheRead := cur.LastCallCacheReadTokens
		lastIn := cur.LastCallInputTokens
		lastCacheWrite := cur.LastCallCacheWriteTokens
		if lastCacheRead == 0 && lastIn == 0 && lastCacheWrite == 0 && delta.HasDelta {
			lastCacheRead = delta.Delta.CacheReadTokens
			lastIn = delta.Delta.InputTokens
			lastCacheWrite = delta.Delta.CacheWriteTokens
		}
		denom := lastCacheRead + lastIn + lastCacheWrite
		if denom > 0 {
			ref := denom
			if st.LastSwitchPreContextTokens > 0 && st.LastSwitchPreContextTokens < ref {
				ref = st.LastSwitchPreContextTokens
			}
			preserved = lastCacheRead > 0 && lastCacheRead*2 >= ref
			observed = true
		}
	} else if delta.HasDelta && delta.Delta.CacheReadTokens == 0 && (delta.Delta.InputTokens > 0 || delta.Delta.CacheWriteTokens > 0) {
		// Multiple calls elapsed with zero cumulative cache reads -> definite bust.
		preserved = false
		observed = true
	}

	if observed {
		pCopy := preserved
		sw.CachePreserved = &pCopy
		rawPair := kvCachePairKey(sw.FromModel, sw.ToModel)
		if rawPair != "" {
			if c.kvCachePreserved == nil {
				c.kvCachePreserved = make(map[string]bool)
			}
			c.kvCachePreserved[rawPair] = preserved
		}
		if c.mgr != nil {
			if pair := taperpolicy.NormalizePair(sw.FromModel, sw.ToModel); pair != "" && taperpolicy.ValidPair(pair) {
				outcome := "bust"
				if preserved {
					outcome = "preserve"
				}
				c.kvCachePreserved[pair] = preserved
				attrs := map[string]string{
					"pair":     pair,
					"profile":  modeltaper.Match(sw.FromModel, InferModelCheckpoint("", sw.FromModel, "")),
					"category": st.Category,
				}
				if rawPair != "" {
					attrs["raw_pair"] = rawPair
				}
				c.mgr.EmitCodifiableEvent(codevents.Record{
					Attrs:            attrs,
					Component:        "taper",
					Kind:             "kv_cache",
					Action:           "kv_cache_observed",
					Outcome:          outcome,
					CodifyTarget:     codevents.TargetModelTaper,
					SubjectDigest:    codevents.DigestText(st.SwarmID + ":" + st.TaskName),
					ObservedAtUnixMs: time.Now().UTC().UnixMilli(),
					Count:            1,
				})
			}
		}
	}
	st.HasPendingCacheObservation = false
}

// checkpointPricingInputForModel builds a pure, codename-free CheckpointPricingInput
// from the compiled active profile. Each model's own category and checkpoint are
// resolved directly so cross-tier escalations and thinking-effort rungs are
// priced at their true checkpoint base rank without stale trial-category leakage.
func checkpointPricingInputForModel(prof *compiledProfile, fallbackCat, fallbackCPGroup, enum, label, requested string) routing.CheckpointPricingInput {
	if prof == nil {
		prof = currentCompiledProfile()
	}
	fallbackRank := prof.inferCostRank(label, enum, requested)
	in := routing.CheckpointPricingInput{
		Category:     strings.TrimSpace(fallbackCat),
		Checkpoint:   strings.TrimSpace(fallbackCPGroup),
		Model:        nonEmpty(strings.TrimSpace(label), nonEmpty(strings.TrimSpace(enum), strings.TrimSpace(requested))),
		Family:       prof.inferFamily(label, enum, requested),
		FallbackRank: fallbackRank,
	}
	if e, ok := prof.lookupAny(enum, requested, label); ok {
		upper := strings.ToUpper(strings.TrimSpace(e.enum))
		if e.rank > 0 {
			in.FallbackRank = e.rank
		}
		if e.family != "" {
			in.Family = e.family
		}
		if e.label != "" {
			in.Model = e.label
		}
		if e.wtuWeight > 0 {
			in.WTUWeight = e.wtuWeight
		}
		if tcp, isThinking := prof.thinkingCheckpointByEnum[upper]; isThinking {
			in.Category = ModelExpCategoryThinkingEffort
			in.Checkpoint = tcp
		} else if isInNextModelTier(prof, upper) || prof.isLiteBucket(e.bucketID) {
			in.Category = ModelExpCategoryModelTier
			in.Checkpoint = e.checkpoint
		} else if e.checkpoint != "" {
			in.Checkpoint = e.checkpoint
		}
		if e.bucketID != "" {
			if bs, bOK := prof.bucketSpec(e.bucketID); bOK {
				in.BucketUnit = strings.TrimSpace(bs.Unit)
				if len(bs.Roles) > 0 {
					in.BucketRoles = slices.Clone(bs.Roles)
				}
				if r := strings.TrimSpace(bs.Role); r != "" {
					in.BucketRoles = append(in.BucketRoles, r)
				}
			}
		}
	}
	if in.Checkpoint == "" {
		in.Checkpoint = prof.inferCheckpoint(label, enum, requested)
	}
	return in
}

func selectLowestEligibleDownRung(req TaperRungRequest, cat string, curRank, floorRank int) (TaperRungDecision, bool) {
	if EffectiveQuotaClass(req.QuotaClass, req.Role) == QuotaClassZeroToken {
		return TaperRungDecision{}, false
	}
	models, eval, hasCatalog, foreign := taperCatalogAndEval(req)
	if foreign || (!hasCatalog && (req.ModelsExplicit || req.Models != nil)) {
		return TaperRungDecision{}, false
	}
	prof := currentCompiledProfile()
	if eval != nil && eval.prof != nil {
		prof = eval.prof
	}
	curEnum, cp, isLite := resolveCurrentIdentityWithCatalog(prof, req, eval, hasCatalog)

	checkFloor := func(dec TaperRungDecision) bool {
		if floorRank <= 0 {
			return true
		}
		dr := dec.CostRank
		if dr <= 0 {
			dr = prof.inferCostRank(dec.Label, dec.Enum, dec.Alias)
		}
		return routing.PassesRankFloor(curRank, dr, floorRank)
	}

	switch cat {
	case ModelExpCategoryThinkingEffort:
		if cp == "" {
			return TaperRungDecision{}, false
		}
		rungs := prof.thinkingEffortLadders[cp]
		curIdx := slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, curEnum) })
		if curIdx < 0 {
			return TaperRungDecision{}, false
		}
		for idx := len(rungs) - 1; idx > curIdx; idx-- {
			if dec, ok := candidatePassesTaperGuards(prof, req, eval, hasCatalog, rungs[idx], false, ModelExpCategoryThinkingEffort, "thinking single-jump ("+cp+")"); ok && checkFloor(dec) {
				return dec, true
			}
		}
		return TaperRungDecision{}, false

	case ModelExpCategoryModelTier:
		if cp != "" {
			return TaperRungDecision{}, false
		}
		nextEnums := prof.nextModelTierEnums
		allowLite := req.ReadOnly || req.AllowLiteTail
		curIdx := slices.IndexFunc(nextEnums, func(e string) bool { return strings.EqualFold(e, curEnum) })
		if curIdx < 0 {
			if isLite && allowLite {
				return TaperRungDecision{}, false // already at lite tail
			}
			return TaperRungDecision{}, false
		}
		if allowLite {
			for _, liteEnum := range orderedLiteTailCandidates(prof, models, req.ModelsExplicit || req.Models != nil) {
				if dec, ok := candidatePassesTaperGuards(prof, req, eval, hasCatalog, liteEnum, true, ModelExpCategoryModelTier, "model_tier single-jump lite tail"); ok && checkFloor(dec) {
					return dec, true
				}
			}
		}
		for idx := len(nextEnums) - 1; idx > curIdx; idx-- {
			if dec, ok := candidatePassesTaperGuards(prof, req, eval, hasCatalog, nextEnums[idx], false, ModelExpCategoryModelTier, "model_tier single-jump"); ok && checkFloor(dec) {
				return dec, true
			}
		}
		return TaperRungDecision{}, false
	default:
		return TaperRungDecision{}, false
	}
}

type crossTierJumpCandidate struct {
	target         TaperRungDecision
	tgtCat         string
	tgtGroup       string
	checkpoint     string
	breakEven      routing.CacheBreakEvenResult
	compactNow     bool
	cacheCold      bool
	cachePreserved bool
}

func selectCrossTierSingleJumpRung(
	req TaperRungRequest,
	cat, cpGroup, curEnum, curTargetEnum string,
	curRank, floorRank int,
	allowLite, readOnly bool,
	minNetSavingsUSD float64,
	evalTarget func(cand TaperRungDecision, cCat, cGroup string) (compactNow bool, ckptModel string, cacheCold, cachePreserved bool, be routing.CacheBreakEvenResult),
) (crossTierJumpCandidate, bool) {
	if EffectiveQuotaClass(req.QuotaClass, req.Role) == QuotaClassZeroToken {
		return crossTierJumpCandidate{}, false
	}
	models, eval, hasCatalog, foreign := taperCatalogAndEval(req)
	explicit := req.ModelsExplicit || req.Models != nil
	if foreign || (!hasCatalog && explicit) {
		return crossTierJumpCandidate{}, false
	}
	prof := currentCompiledProfile()
	if eval != nil && eval.prof != nil {
		prof = eval.prof
	}
	if curRank <= 1 {
		return crossTierJumpCandidate{}, false
	}

	seen := make(map[string]bool, 16)
	if u := strings.ToUpper(strings.TrimSpace(curEnum)); u != "" {
		seen[u] = true
	}
	if u := strings.ToUpper(strings.TrimSpace(curTargetEnum)); u != "" {
		seen[u] = true
	}

	type candSpec struct {
		enum   string
		isLite bool
	}
	var cands []candSpec
	addCand := func(raw string, isLite bool) {
		en := strings.TrimSpace(raw)
		if en == "" {
			return
		}
		u := strings.ToUpper(en)
		if seen[u] || prof.orchestratorEnums[u] {
			return
		}
		seen[u] = true
		cands = append(cands, candSpec{enum: en, isLite: isLite})
	}

	if allowLite {
		for _, liteEnum := range orderedLiteTailCandidates(prof, models, explicit) {
			addCand(liteEnum, true)
		}
	}
	for i := len(prof.nextModelTierEnums) - 1; i >= 0; i-- {
		addCand(prof.nextModelTierEnums[i], false)
	}
	for _, r := range prof.r2FlashTrustRungs {
		addCand(r.enum, false)
	}
	for _, r := range prof.r2SecondaryFallbackRungs {
		if req.Eligible != nil {
			lbl := ""
			if hasCatalog {
				if mod, ok := eval.modelByEnum(r.enum); ok {
					lbl = mod.Label
				}
			}
			if lbl == "" {
				if e, ok := prof.lookup(r.enum); ok {
					lbl = e.label
				}
			}
			if !req.Eligible(r.enum, lbl, prof.canonicalAliasForEnum(r.enum)) {
				continue
			}
		}
		addCand(r.enum, false)
	}
	for r := 2; r < curRank && r <= 3; r++ {
		for _, en := range prof.googleByRank[r] {
			addCand(en, false)
		}
	}
	for _, m := range models {
		en := strings.TrimSpace(m.ModelEnum)
		if en == "" {
			continue
		}
		enrolled := prof.autoEnrollModelWithCatalog(m, models)
		if !strings.EqualFold(enrolled.family, "google") || enrolled.rank <= 0 || enrolled.rank >= curRank {
			continue
		}
		isL := prof.isLiteModel(m) || enrolled.rank == 1
		if isL && !allowLite {
			continue
		}
		addCand(en, isL)
	}

	var best crossTierJumpCandidate
	found := false
	for _, cs := range cands {
		dec, ok := candidatePassesTaperGuards(prof, req, eval, hasCatalog, cs.enum, cs.isLite, ModelExpCategoryModelTier, "cross-tier single-jump")
		if !ok {
			continue
		}
		if dec.CostRank <= 0 {
			dec.CostRank = prof.inferCostRank(dec.Label, dec.Enum, dec.Alias)
		}
		if dec.CostRank >= curRank || (cs.isLite && !allowLite) {
			continue
		}
		if floorRank > 0 && !routing.PassesRankFloor(curRank, dec.CostRank, floorRank) {
			continue
		}
		cCat, cGroup := classifyTaperCategoryAndGroup(dec.Label, dec.Enum, dec.Alias, readOnly, allowLite)
		if cCat == "" {
			cCat = ModelExpCategoryModelTier
		}
		if cCat == cat && cGroup == cpGroup {
			continue
		}
		compactNow, ckptModel, cacheCold, cachePreserved, be := evalTarget(dec, cCat, cGroup)
		if !be.Allow || be.NetSavingsUSD <= 0 || be.NetSavingsUSD <= minNetSavingsUSD {
			continue
		}
		if !found || be.NetSavingsUSD > best.breakEven.NetSavingsUSD ||
			(be.NetSavingsUSD == best.breakEven.NetSavingsUSD && dec.CostRank < best.target.CostRank) {
			best = crossTierJumpCandidate{
				target:         dec,
				tgtCat:         cCat,
				tgtGroup:       cGroup,
				checkpoint:     ckptModel,
				breakEven:      be,
				compactNow:     compactNow,
				cacheCold:      cacheCold,
				cachePreserved: cachePreserved,
			}
			found = true
		}
	}
	return best, found
}

// SelectCrossTierEscalationRung finds the next strictly higher-tier model when
// a member is already at the top rung of a cheaper checkpoint (or on a lite /
// single-rung model) and needs to escalate. When sameFamilyOnly is true (always
// enforced for verifiers), candidates outside the current provider family are
// skipped. Never crosses on foreign host catalogs or zero-token members.
func SelectCrossTierEscalationRung(req TaperRungRequest, sameFamilyOnly bool) (TaperRungDecision, bool) {
	if EffectiveQuotaClass(req.QuotaClass, req.Role) == QuotaClassZeroToken {
		return TaperRungDecision{}, false
	}
	_, eval, hasCatalog, foreign := taperCatalogAndEval(req)
	if foreign || (!hasCatalog && (req.ModelsExplicit || req.Models != nil)) {
		return TaperRungDecision{}, false
	}
	prof := currentCompiledProfile()
	if eval != nil && eval.prof != nil {
		prof = eval.prof
	}
	curEnum, _, _ := resolveCurrentIdentityWithCatalog(prof, req, eval, hasCatalog)
	if curEnum == "" {
		curEnum = strings.ToUpper(strings.TrimSpace(req.CurrentEnum))
	}
	curFam := strings.ToLower(strings.TrimSpace(prof.inferFamily(req.CurrentLabel, nonEmpty(curEnum, req.CurrentEnum), req.CurrentRequested)))
	if sameFamilyOnly && curFam == "" {
		return TaperRungDecision{}, false
	}
	curPricing := checkpointPricingInputForModel(prof, "", "", curEnum, req.CurrentLabel, req.CurrentRequested)
	curPricingRank := routing.CheckpointPricingRank(curPricing)
	if curPricingRank >= 4 {
		return TaperRungDecision{}, false
	}

	seen := make(map[string]bool, 16)
	if curEnum != "" {
		seen[strings.ToUpper(curEnum)] = true
	}
	var candidates []string
	addCand := func(raw string) {
		en := strings.TrimSpace(raw)
		if en == "" {
			return
		}
		u := strings.ToUpper(en)
		if seen[u] || prof.orchestratorEnums[u] {
			return
		}
		seen[u] = true
		candidates = append(candidates, en)
	}

	// 1. Next-tier models ascending (lowest -> highest, e.g. flash-next -> pro-next).
	for i := len(prof.nextModelTierEnums) - 1; i >= 0; i-- {
		addCand(prof.nextModelTierEnums[i])
	}
	// 2. Profile default escalation ladder.
	for _, ref := range prof.raw.EscalationLadder() {
		addCand(prof.resolveRefEnum(ref))
	}
	// 3. Same-family rank pools strictly above curPricingRank.
	switch {
	case Is3PQuotaFamily(curFam):
		for _, step := range prof.threePVerifierLadderForFamily(curFam) {
			addCand(step.enum)
		}
		for r := curPricingRank + 1; r <= 4; r++ {
			for _, en := range prof.threePPrimaryByRankForFamily(curFam, r) {
				addCand(en)
			}
			for _, en := range prof.threePPeerByRankForFamily(curFam, r) {
				addCand(en)
			}
		}
	default:
		for r := curPricingRank + 1; r <= 4; r++ {
			for _, en := range prof.googleByRank[r] {
				addCand(en)
			}
		}
	}

	for _, candEnum := range candidates {
		dec, ok := candidatePassesTaperGuards(prof, req, eval, hasCatalog, candEnum, false, ModelExpCategoryModelTier, "cross-tier escalation")
		if !ok {
			continue
		}
		candFam := strings.ToLower(strings.TrimSpace(nonEmpty(dec.Family, prof.inferFamily(dec.Label, dec.Enum, dec.Alias))))
		if sameFamilyOnly && candFam != curFam {
			continue
		}
		candPricing := checkpointPricingInputForModel(prof, "", "", dec.Enum, dec.Label, dec.Alias)
		candPricingRank := routing.CheckpointPricingRank(candPricing)
		if candPricingRank <= curPricingRank {
			continue
		}
		return dec, true
	}
	return TaperRungDecision{}, false
}

func estimateRemainingCallsForTaper(remLevel int, hasRem bool) int {
	if !hasRem {
		return 3
	}
	switch {
	case remLevel <= 0:
		return 1
	case remLevel == 1:
		return 3
	case remLevel == 2:
		return 5
	case remLevel == 3:
		return 7
	default:
		return 8
	}
}

func estimateSavedThinkingTokens(prof *compiledProfile, cat, cpGroup, curEnum, curLabel, curReq, targetEnum string, avgThinkPerCall int64, remCalls int) int64 {
	if cat != ModelExpCategoryThinkingEffort || avgThinkPerCall <= 0 || remCalls <= 0 {
		return 0
	}
	if prof == nil {
		prof = currentCompiledProfile()
	}
	rungs := prof.thinkingEffortLadders[cpGroup]
	if len(rungs) < 2 {
		return 0
	}
	ce, _, _ := resolveTaperModelIdentityWithProfile(prof, curLabel, curEnum, curReq)
	if ce == "" {
		ce = strings.ToUpper(strings.TrimSpace(curEnum))
	}
	curIdx := slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, ce) })
	tgtIdx := slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, targetEnum) })
	if curIdx < 0 || tgtIdx <= curIdx {
		return 0
	}
	stepsDown := tgtIdx - curIdx
	frac := float64(stepsDown) * 0.25
	if frac > 0.75 {
		frac = 0.75
	}
	return int64(float64(avgThinkPerCall)*frac) * int64(remCalls)
}

func (c *dynamicModelController) memberIdleSeconds(swarmID, normMem, convID string, memLastActive, now time.Time) int64 {
	lastAct := memLastActive
	if c != nil && c.mgr != nil {
		if atomAct := c.mgr.getMemberAtomicLastActiveAt(swarmID, normMem, convID); atomAct.After(lastAct) {
			lastAct = atomAct
		}
	}
	if lastAct.IsZero() || !now.After(lastAct) {
		return 0
	}
	return int64(now.Sub(lastAct).Seconds())
}

func (c *dynamicModelController) evaluateSwitchCache(
	ctx context.Context,
	pol DynamicModelPolicy,
	key taperTaskKey,
	snapGen uint64,
	tReq TaperRungRequest,
	cat, cpGroup string,
	curEnum, curLabel, curReq string,
	initialTarget TaperRungDecision,
	curRank, floorRank int,
	usage *lsclient.TokenUsage,
	taskUsage lsclient.TokenUsage,
	modelCalls int,
	remCalls int,
	idleSec int64,
	modelsSnap []lsclient.ModelInfo,
	readOnly bool,
	isEscalation bool,
	canCompact bool,
) taperCacheEval {
	prof := currentCompiledProfile()
	fariParams := modeltaper.ParamsFor(curLabel, curEnum, curReq)
	compactPol := DefaultContextCompactPolicy()
	if c != nil && c.mgr != nil {
		compactPol = c.mgr.ContextCompactPolicy()
	}
	coldIdleSec := compactPol.CacheColdIdleSec
	if coldIdleSec <= 0 {
		coldIdleSec = DefaultCompactCacheColdIdleSec
	}
	// Honor per-model Fari KV-cache TTL (e.g. 1800s for Opus vs 300s default)
	// unless an operator explicitly overrode CacheColdIdleSec away from default.
	if fariParams.CacheTTLSec > 0 && coldIdleSec == DefaultCompactCacheColdIdleSec {
		coldIdleSec = int64(fariParams.CacheTTLSec)
	}
	margin := routing.DefaultCacheBreakEvenMargin
	if fariParams.CacheMarginPct >= 100 && fariParams.CacheMarginPct <= 300 {
		margin = float64(fariParams.CacheMarginPct) / 100.0
	}

	ctxTokens := sessionContextTokens(usage)
	var lastCacheRead int64
	if usage != nil {
		lastCacheRead = usage.LastCallCacheReadTokens
	}
	calls := max(1, modelCalls)
	var avgNewIn, avgOut, avgThink int64
	if usage != nil && usage.LastCallInputTokens > 0 {
		avgNewIn = usage.LastCallInputTokens
	} else if taskUsage.InputTokens > 0 {
		avgNewIn = taskUsage.InputTokens / int64(calls)
	}
	if usage != nil && usage.LastCallOutputTokens > 0 {
		avgOut = usage.LastCallOutputTokens
	} else if taskUsage.OutputTokens > 0 {
		avgOut = taskUsage.OutputTokens / int64(calls)
	}
	if taskUsage.ThinkingTokens > 0 {
		avgThink = taskUsage.ThinkingTokens / int64(calls)
	}
	fromKey := nonEmpty(curEnum, curLabel)

	evalTarget := func(cand TaperRungDecision, cCat, cGroup string) (compactNow bool, ckptModel string, cacheCold, cachePreserved bool, be routing.CacheBreakEvenResult) {
		if canCompact {
			compactNow, ckptModel = c.resolveMidTaskSwitchCompact(ctx, key, snapGen, cat, cpGroup, cGroup, curLabel, curEnum, curReq, cand, usage, modelsSnap)
		}
		cacheCold = idleSec >= coldIdleSec || compactNow || lastCacheRead == 0
		var known bool
		cachePreserved, known = c.kvCacheObservedPreserved(fromKey, cand.Enum)
		if !known {
			if stKV, _, found := modeltaper.PairKV(nonEmpty(curLabel, fromKey), nonEmpty(cand.Label, cand.Enum)); found {
				cachePreserved = stKV == taperpolicy.KVPreserve
			}
		}
		savedThink := int64(0)
		if !isEscalation {
			savedThink = estimateSavedThinkingTokens(prof, cat, cpGroup, curEnum, curLabel, curReq, cand.Enum, avgThink, remCalls)
		}
		fromPricing := checkpointPricingInputForModel(prof, cat, cpGroup, curEnum, curLabel, curReq)
		toPricing := checkpointPricingInputForModel(prof, cCat, cGroup, cand.Enum, cand.Label, cand.Alias)
		be = routing.EvaluateTaperCacheBreakEven(routing.CacheBreakEvenInput{
			FromPricing:                 fromPricing,
			ToPricing:                   toPricing,
			Margin:                      margin,
			ContextTokens:               ctxTokens,
			ExpectedInputPerCall:        ctxTokens,
			ExpectedNewInputPerCall:     avgNewIn,
			ExpectedOutputPerCall:       avgOut,
			ExpectedSavedThinkingTokens: savedThink,
			ExpectedRemainingCalls:      remCalls,
			CacheCold:                   cacheCold,
			CachePreserved:              cachePreserved,
			IsEscalation:                isEscalation,
		})
		return compactNow, ckptModel, cacheCold, cachePreserved, be
	}

	target := initialTarget
	tgtCat, tgtGroup := classifyTaperCategoryAndGroup(target.Label, target.Enum, target.Alias, readOnly, pol.AllowLiteTail)
	compactNow, ckptModel, cacheCold, cachePreserved, be := evalTarget(target, tgtCat, tgtGroup)
	isSingleJump := false
	crossTier := false

	// When a warm downward switch would bust an unproven KV cache, jump straight
	// to the lowest eligible rung above floorRank in one switch instead of paying
	// repeated cache busts down a staircase. Unlock cross-tier single jumps when
	// intra-group stepping lacks net-positive economics and a cross-tier target
	// delivers positive NetSavingsUSD.
	if !isEscalation && pol.SingleJumpOnCacheBust && !cacheCold && !cachePreserved && ctxTokens > 0 && target.Enum != "" {
		if jumped, ok := selectLowestEligibleDownRung(tReq, cat, curRank, floorRank); ok &&
			jumped.Enum != "" && !strings.EqualFold(jumped.Enum, target.Enum) {
			jCat, jGroup := classifyTaperCategoryAndGroup(jumped.Label, jumped.Enum, jumped.Alias, readOnly, pol.AllowLiteTail)
			if jCat == cat && jGroup == cpGroup {
				target = jumped
				tgtCat, tgtGroup = jCat, jGroup
				isSingleJump = true
				compactNow, ckptModel, cacheCold, cachePreserved, be = evalTarget(target, tgtCat, tgtGroup)
			}
		}
		if !isSingleJump || !be.Allow || be.NetSavingsUSD <= 0 {
			minSavings := 0.0
			if be.Allow && be.NetSavingsUSD > 0 {
				minSavings = be.NetSavingsUSD
			}
			allowLite := readOnly || pol.AllowLiteTail || tReq.ReadOnly || tReq.AllowLiteTail
			if ct, ok := selectCrossTierSingleJumpRung(tReq, cat, cpGroup, curEnum, target.Enum, curRank, floorRank, allowLite, readOnly, minSavings, evalTarget); ok {
				target = ct.target
				tgtCat, tgtGroup = ct.tgtCat, ct.tgtGroup
				ckptModel = ct.checkpoint
				compactNow = ct.compactNow
				cacheCold = ct.cacheCold
				cachePreserved = ct.cachePreserved
				be = ct.breakEven
				isSingleJump = true
				crossTier = tgtCat != cat || tgtGroup != cpGroup
			}
		}
	}

	var fariAdv modeltaper.Advice
	if cat == ModelExpCategoryThinkingEffort || cat == ModelExpCategoryModelTier {
		dir := "down"
		if isEscalation {
			dir = "up"
		}
		fariAdv = modeltaper.Evaluate(nonEmpty(curLabel, fromKey), modeltaper.State{
			Direction:    dir,
			Category:     cat,
			ContextBin:   taperpolicy.BinContext(ctxTokens),
			CacheState:   taperpolicy.BinCacheState(cacheCold),
			RemainingBin: taperpolicy.BinRemaining(remCalls),
		})
	} else {
		fariAdv.Allowed = true
	}

	return taperCacheEval{
		target:          target,
		tgtCat:          tgtCat,
		tgtGroup:        tgtGroup,
		checkpointModel: ckptModel,
		fariAdvice:      fariAdv,
		breakEven:       be,
		ctxTokens:       ctxTokens,
		compactNow:      compactNow,
		cacheCold:       cacheCold,
		cachePreserved:  cachePreserved,
		isSingleJump:    isSingleJump,
		crossTier:       crossTier,
	}
}

func formatCacheBustWarning(ev taperCacheEval) string {
	if ev.target.Enum == "" || ev.ctxTokens <= 0 {
		return ""
	}
	if ev.cacheCold {
		return fmt.Sprintf("cache_cold (ctx=%d; no warm KV-cache bust)", ev.ctxTokens)
	}
	if ev.cachePreserved {
		return fmt.Sprintf("cache_preserved (ctx=%d; pair empirically preserved KV cache)", ev.ctxTokens)
	}
	if ev.breakEven.CacheBustUSD <= 0 {
		return fmt.Sprintf("warm_ctx=%d bust_usd=0.0000 est_savings=%.4f (target=%s)", ev.ctxTokens, ev.breakEven.ExpectedSavingsUSD, ev.target.Alias)
	}
	return fmt.Sprintf("WARM KV-CACHE BUST: ctx=%d est_bust=$%.4f vs est_savings=$%.4f (target=%s; avoid taper unless savings exceed bust)",
		ev.ctxTokens, ev.breakEven.CacheBustUSD, ev.breakEven.ExpectedSavingsUSD, nonEmpty(ev.target.Alias, ev.target.Enum))
}
