package swarm

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/codevents"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/modeltaper"
	taperpolicy "github.com/WillBeebe/nectere/internal/modeltaper/policy"
	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/routing"
)

// taperCacheEval carries the resolved candidate target, compaction choice, and
// KV-cache break-even evaluation for a mid-task switch.
// Pointer-containing fields precede the scalar tail.
type taperCacheEval struct {
	target          TaperRungDecision
	tgtCat          string
	tgtGroup        string
	checkpointModel string
	breakEven       routing.CacheBreakEvenResult
	ctxTokens       int64
	compactNow      bool
	cacheCold       bool
	cachePreserved  bool
	isSingleJump    bool
}

// midTaskSwitchCommitInput carries all validated parameters needed to execute
// and record an immediate or deferred mid-task model switch.
// Pointer-containing fields precede the scalar tail.
type midTaskSwitchCommitInput struct {
	swarmID            string
	canonTask          string
	normMem            string
	convID             string
	comlinkPeer        string
	action             string
	cat                string
	cpGroup            string
	tgtGroup           string
	arm                string
	decisionID         string
	curEnum            string
	curLabel           string
	curRequested       string
	target             TaperRungDecision
	breakEven          routing.CacheBreakEvenResult
	modelsSnap         []lsclient.ModelInfo
	ss                 *lsclient.SessionState
	pol                DynamicModelPolicy
	snapGen            uint64
	conf               float64
	ctxTokens          int64
	switchesInGen      int
	modelCalls         int
	stepCount          uint32
	isRemote           bool
	isEscalation       bool
	crossTier          bool
	verifierOnly       bool
	cacheColdBefore    bool
	deferredForPlanner bool
	isSingleJump       bool
}

func kvCachePairKey(fromEnum, toEnum string) string {
	from := strings.ToUpper(strings.TrimSpace(fromEnum))
	to := strings.ToUpper(strings.TrimSpace(toEnum))
	if from == "" || to == "" {
		return ""
	}
	return from + "->" + to
}

func (c *dynamicModelController) kvCacheObservedPreserved(fromEnum, toEnum string) (preserved, known bool) {
	if c == nil {
		return false, false
	}
	k := kvCachePairKey(fromEnum, toEnum)
	if k == "" {
		return false, false
	}
	c.mu.Lock()
	preserved, known = c.kvCachePreserved[k]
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
		if k := kvCachePairKey(sw.FromModel, sw.ToModel); k != "" {
			if c.kvCachePreserved == nil {
				c.kvCachePreserved = make(map[string]bool)
			}
			c.kvCachePreserved[k] = preserved
		}
		if c.mgr != nil {
			if pair := taperpolicy.NormalizePair(sw.FromModel, sw.ToModel); pair != "" && taperpolicy.ValidPair(pair) {
				outcome := "bust"
				if preserved {
					outcome = "preserve"
				}
				c.mgr.EmitCodifiableEvent(codevents.Record{
					Attrs: map[string]string{
						"pair":     pair,
						"profile":  modeltaper.Match(sw.FromModel),
						"category": st.Category,
					},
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
	if foreign {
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
			for _, liteEnum := range orderedLiteTailCandidates(prof, models) {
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
	if foreign {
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
	switch curFam {
	case "anthropic":
		for _, step := range prof.anthVerifierLadder {
			addCand(step.enum)
		}
		for r := curPricingRank + 1; r <= 4; r++ {
			for _, en := range prof.anthPrimaryByRank[r] {
				addCand(en)
			}
			for _, en := range prof.anthPeerByRank[r] {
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
	compactPol := DefaultContextCompactPolicy()
	if c != nil && c.mgr != nil {
		compactPol = c.mgr.ContextCompactPolicy()
	}
	coldIdleSec := compactPol.CacheColdIdleSec
	if coldIdleSec <= 0 {
		coldIdleSec = DefaultCompactCacheColdIdleSec
	}

	ctxTokens := sessionContextTokens(usage)
	var lastCacheRead int64
	if usage != nil {
		lastCacheRead = usage.LastCallCacheReadTokens
	}

	fromKey := nonEmpty(curEnum, curLabel)
	target := initialTarget
	tgtCat, tgtGroup := classifyTaperCategoryAndGroup(target.Label, target.Enum, target.Alias, readOnly, pol.AllowLiteTail)
	var (
		compactNow bool
		ckptModel  string
	)
	if canCompact {
		compactNow, ckptModel = c.resolveMidTaskSwitchCompact(ctx, key, snapGen, cat, cpGroup, tgtGroup, curLabel, curEnum, curReq, target, usage, modelsSnap)
	}
	cacheCold := idleSec >= coldIdleSec || compactNow || lastCacheRead == 0
	cachePreserved, knownKV := c.kvCacheObservedPreserved(fromKey, target.Enum)
	if !knownKV {
		if stKV, _, found := modeltaper.PairKV(nonEmpty(curLabel, fromKey), nonEmpty(target.Label, target.Enum)); found {
			cachePreserved = stKV == taperpolicy.KVPreserve
		}
	}
	isSingleJump := false

	// When a warm downward switch would bust an unproven KV cache, jump straight
	// to the lowest eligible rung above floorRank in one switch instead of paying
	// repeated cache busts down a staircase.
	if !isEscalation && pol.SingleJumpOnCacheBust && !cacheCold && !cachePreserved && ctxTokens > 0 && target.Enum != "" {
		if jumped, ok := selectLowestEligibleDownRung(tReq, cat, curRank, floorRank); ok &&
			jumped.Enum != "" && !strings.EqualFold(jumped.Enum, target.Enum) {
			jCat, jGroup := classifyTaperCategoryAndGroup(jumped.Label, jumped.Enum, jumped.Alias, readOnly, pol.AllowLiteTail)
			if jCat == cat && jGroup == cpGroup {
				target = jumped
				tgtCat, tgtGroup = jCat, jGroup
				isSingleJump = true
				compactNow, ckptModel = false, ""
				if canCompact {
					compactNow, ckptModel = c.resolveMidTaskSwitchCompact(ctx, key, snapGen, cat, cpGroup, tgtGroup, curLabel, curEnum, curReq, target, usage, modelsSnap)
				}
				cacheCold = idleSec >= coldIdleSec || compactNow || lastCacheRead == 0
				var knownJ bool
				cachePreserved, knownJ = c.kvCacheObservedPreserved(fromKey, target.Enum)
				if !knownJ {
					if stKV, _, found := modeltaper.PairKV(nonEmpty(curLabel, fromKey), nonEmpty(target.Label, target.Enum)); found {
						cachePreserved = stKV == taperpolicy.KVPreserve
					}
				}
			}
		}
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
	savedThink := int64(0)
	if !isEscalation {
		savedThink = estimateSavedThinkingTokens(prof, cat, cpGroup, curEnum, curLabel, curReq, target.Enum, avgThink, remCalls)
	}

	fromPricing := checkpointPricingInputForModel(prof, cat, cpGroup, curEnum, curLabel, curReq)
	toPricing := checkpointPricingInputForModel(prof, tgtCat, tgtGroup, target.Enum, target.Label, target.Alias)
	be := routing.EvaluateTaperCacheBreakEven(routing.CacheBreakEvenInput{
		FromPricing:                 fromPricing,
		ToPricing:                   toPricing,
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

	return taperCacheEval{
		target:          target,
		tgtCat:          tgtCat,
		tgtGroup:        tgtGroup,
		checkpointModel: ckptModel,
		breakEven:       be,
		ctxTokens:       ctxTokens,
		compactNow:      compactNow,
		cacheCold:       cacheCold,
		cachePreserved:  cachePreserved,
		isSingleJump:    isSingleJump,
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

func hasMemberReviewedTask(rec *TaskRecord, memberName string) bool {
	if rec == nil || memberName == "" {
		return false
	}
	return slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool {
		return normalizeMemberName(r.Witness) == memberName
	})
}

func isCascadeIdleStatus(status string) bool {
	up := strings.ToUpper(strings.TrimSpace(status))
	return up != "" && strings.Contains(up, "IDLE")
}

func (c *dynamicModelController) hasPendingSwitches() bool {
	return c != nil && c.pendingSwitchCount.Load() > 0
}

func (c *dynamicModelController) hasPendingSwitch(scKey string) bool {
	if c == nil || scKey == "" || c.pendingSwitchCount.Load() == 0 {
		return false
	}
	c.mu.Lock()
	_, ok := c.pendingSwitches[scKey]
	c.mu.Unlock()
	return ok
}

func (c *dynamicModelController) queuePendingSwitch(scKey string, p *pendingTaperSwitch) {
	if c == nil || scKey == "" || p == nil {
		return
	}
	c.mu.Lock()
	if c.pendingSwitches == nil {
		c.pendingSwitches = make(map[string]*pendingTaperSwitch)
	}
	c.pendingSwitches[scKey] = p
	c.pendingSwitchCount.Store(int32(len(c.pendingSwitches)))
	c.mu.Unlock()
}

func (c *dynamicModelController) deletePendingSwitchLocked(scKey string) *pendingTaperSwitch {
	if c == nil || len(c.pendingSwitches) == 0 {
		return nil
	}
	p, ok := c.pendingSwitches[scKey]
	if ok {
		delete(c.pendingSwitches, scKey)
		c.pendingSwitchCount.Store(int32(len(c.pendingSwitches)))
	}
	return p
}

func (c *dynamicModelController) clearPendingSwitchForTaskLocked(swarmID, taskName string) {
	if c == nil || len(c.pendingSwitches) == 0 || swarmID == "" || taskName == "" {
		return
	}
	normTask := sanitizeName(taskName)
	changed := false
	for k, p := range c.pendingSwitches {
		if p != nil && p.SwarmID == swarmID && (p.TaskName == taskName || sanitizeName(p.TaskName) == normTask) {
			delete(c.pendingSwitches, k)
			changed = true
		}
	}
	if changed {
		c.pendingSwitchCount.Store(int32(len(c.pendingSwitches)))
	}
}

func (c *dynamicModelController) waitForPendingFlush(ctx context.Context, scKey string) error {
	if c == nil || scKey == "" {
		return nil
	}
	for {
		c.mu.Lock()
		done := c.pendingFlushDone[scKey]
		c.mu.Unlock()
		if done == nil {
			return nil
		}
		if ctx == nil {
			<-done
			continue
		}
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (c *dynamicModelController) maybeFlushPendingSwitches(w *swarmWatchdog) {
	if !c.hasPendingSwitches() || c.closed.Load() {
		return
	}
	now := c.nowUTC()
	var keys []string
	c.mu.Lock()
	for k, p := range c.pendingSwitches {
		if p == nil || (!p.ExpiresAt.IsZero() && now.After(p.ExpiresAt)) {
			delete(c.pendingSwitches, k)
			continue
		}
		if _, busy := c.evalInFlight[k]; busy {
			continue
		}
		keys = append(keys, k)
	}
	c.pendingSwitchCount.Store(int32(len(c.pendingSwitches)))
	c.mu.Unlock()

	for _, k := range keys {
		c.maybeFlushPendingSwitch(w, k)
	}
}

func (c *dynamicModelController) maybeFlushPendingForConv(convID string) {
	if !c.hasPendingSwitches() || c.closed.Load() {
		return
	}
	cid := strings.TrimSpace(convID)
	if cid == "" {
		return
	}
	var keys []string
	c.mu.Lock()
	for k, p := range c.pendingSwitches {
		if p != nil && p.ConvID == cid {
			keys = append(keys, k)
		}
	}
	c.mu.Unlock()
	for _, k := range keys {
		c.maybeFlushPendingSwitch(nil, k)
	}
}

func (c *dynamicModelController) maybeFlushPendingSwitch(w *swarmWatchdog, scKey string) {
	if c == nil || scKey == "" || c.closed.Load() || !c.hasPendingSwitch(scKey) {
		return
	}
	c.mu.Lock()
	if c.pendingSwitches[scKey] == nil {
		c.mu.Unlock()
		return
	}
	if _, busy := c.evalInFlight[scKey]; busy {
		c.mu.Unlock()
		return
	}
	if c.evalInFlight == nil {
		c.evalInFlight = make(map[string]struct{})
	}
	if c.pendingFlushDone == nil {
		c.pendingFlushDone = make(map[string]chan struct{})
	}
	done := make(chan struct{})
	c.evalInFlight[scKey] = struct{}{}
	c.pendingFlushDone[scKey] = done
	c.mu.Unlock()

	c.wg.Add(1)
	run := func(baseCtx context.Context) {
		defer c.wg.Done()
		defer func() {
			c.mu.Lock()
			delete(c.evalInFlight, scKey)
			delete(c.pendingFlushDone, scKey)
			close(done)
			c.mu.Unlock()
		}()
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		fCtx, cancel := context.WithTimeout(baseCtx, 10*time.Second)
		defer cancel()
		_ = c.tryFlushPendingSwitchLockedOwner(fCtx, scKey, nil, false)
	}
	if w != nil && w.Watchdog != nil {
		w.Go(run)
	} else {
		go run(context.Background())
	}
}

func (c *dynamicModelController) flushAllPendingSwitchesSync(ctx context.Context) int {
	if !c.hasPendingSwitches() || c.closed.Load() {
		return 0
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	keys := make([]string, 0, len(c.pendingSwitches))
	for k := range c.pendingSwitches {
		keys = append(keys, k)
	}
	c.mu.Unlock()
	applied := 0
	for _, k := range keys {
		if err := c.waitForPendingFlush(ctx, k); err != nil {
			break
		}
		c.mu.Lock()
		if c.pendingSwitches[k] == nil {
			c.mu.Unlock()
			continue
		}
		if _, busy := c.evalInFlight[k]; busy {
			c.mu.Unlock()
			continue
		}
		if c.evalInFlight == nil {
			c.evalInFlight = make(map[string]struct{})
		}
		c.evalInFlight[k] = struct{}{}
		c.mu.Unlock()
		ok := c.tryFlushPendingSwitchLockedOwner(ctx, k, nil, false)
		c.mu.Lock()
		delete(c.evalInFlight, k)
		c.mu.Unlock()
		if ok {
			applied++
		}
	}
	return applied
}

// tryFlushPendingSwitchLockedOwner attempts a single non-blocking safe-boundary
// check and commit for scKey's pending switch. Caller must hold evalInFlight[scKey].
func (c *dynamicModelController) tryFlushPendingSwitchLockedOwner(ctx context.Context, scKey string, prefetchedSS *lsclient.SessionState, holdsSessionEval bool) bool {
	if c == nil || c.mgr == nil || c.closed.Load() {
		return false
	}
	now := c.nowUTC()
	c.mu.Lock()
	p := c.pendingSwitches[scKey]
	if p == nil {
		c.mu.Unlock()
		return false
	}
	if !p.ExpiresAt.IsZero() && now.After(p.ExpiresAt) {
		c.deletePendingSwitchLocked(scKey)
		c.mu.Unlock()
		return false
	}
	cp := *p
	c.mu.Unlock()

	if !holdsSessionEval && cp.ConvID != "" {
		if _, busy := c.mgr.sessionEvaluations.LoadOrStore(cp.ConvID, struct{}{}); busy {
			return false // keep pending until competing session evaluation finishes
		}
		defer c.mgr.sessionEvaluations.Delete(cp.ConvID)
	}

	ls, err := c.mgr.getLiveShallow(cp.SwarmID)
	if err != nil || ls == nil {
		c.mu.Lock()
		c.deletePendingSwitchLocked(scKey)
		c.mu.Unlock()
		return false
	}

	var (
		pol           DynamicModelPolicy
		modelsSnap    []lsclient.ModelInfo
		stillEligible bool
	)
	ls.mu.RLock()
	if ls.active.Load() && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive && !ls.aggregate.Paused() {
		pol = c.effectivePolicyLocked(ls)
		mem := ls.aggregate.Member(cp.MemberName)
		rec := ls.aggregate.Task(cp.TaskName)
		if isTaperActuatingMode(pol.Mode) && mem != nil && mem.ConversationID == cp.ConvID && mem.State != MemberStateKilled && !mem.WaitingExplicit &&
			!isMemberProtectedFromTaper(mem, pol) && strings.EqualFold(mem.ModelEnum, cp.FromEnum) && !strings.EqualFold(mem.ModelEnum, cp.Target.Enum) {
			if cp.VerifierOnly {
				stillEligible = (cp.TaskName == "" && rec == nil) || (rec != nil && (rec.Status == TaskStatusReported || rec.Status == TaskStatusReviewed) && rec.Generation == cp.Generation && !hasMemberReviewedTask(rec, cp.MemberName))
			} else {
				stillEligible = rec != nil && rec.Status == TaskStatusActive && rec.Generation == cp.Generation && rec.Assignee == cp.MemberName
			}
		}
		if stillEligible && c.mgr.bucketCtrl != nil {
			modelsSnap = c.mgr.bucketCtrl.ModelsSnapshot()
		}
	}
	ls.mu.RUnlock()

	if !stillEligible {
		c.mu.Lock()
		if cur := c.pendingSwitches[scKey]; cur != nil && cur.TaskName == cp.TaskName && cur.Generation == cp.Generation {
			c.deletePendingSwitchLocked(scKey)
		}
		c.mu.Unlock()
		return false
	}

	ss := prefetchedSS
	if ss == nil {
		if cp.IsRemote {
			rSnap, ok := c.latestFreshRemoteProgressForTask(cp.SwarmID, cp.MemberName, cp.TaskName, cp.Generation)
			if !ok {
				return false // wait until fresh progress arrives or TTL expires
			}
			if rSnap.Killed {
				c.mu.Lock()
				c.deletePendingSwitchLocked(scKey)
				c.mu.Unlock()
				return false
			}
			ss = remoteProgressToSessionState(rSnap, cp.ConvID)
		} else {
			curSS, ssErr := c.fetchSessionState(ctx, cp.ConvID)
			if ssErr != nil || curSS == nil {
				return false
			}
			ss = curSS
		}
	}

	reporting, unsafeStep := sessionStateUnsafeToInterrupt(ss)
	if reporting {
		c.mu.Lock()
		c.deletePendingSwitchLocked(scKey)
		c.mu.Unlock()
		return false
	}
	if unsafeStep {
		return false // keep pending until safe boundary or TTL
	}

	if cp.VerifierOnly {
		if !c.isVerifierStillEligible(ls, cp.TaskName, cp.Generation, cp.MemberName, cp.ConvID) {
			c.mu.Lock()
			c.deletePendingSwitchLocked(scKey)
			c.mu.Unlock()
			return false
		}
	} else if !activeWorkerSession(ls, cp.TaskName, cp.MemberName, cp.ConvID, cp.Generation) {
		c.mu.Lock()
		c.deletePendingSwitchLocked(scKey)
		c.mu.Unlock()
		return false
	}

	switchesInGen := 0
	c.mu.Lock()
	if cp.VerifierOnly {
		switchesInGen = c.verifierSwitches[verifierSwitchKey(cp.SwarmID, cp.TaskName, cp.MemberName, cp.Generation)]
	} else if st := c.trials[taperTaskKey{swarmID: cp.SwarmID, taskName: cp.TaskName}]; st != nil && st.Generation == cp.Generation {
		switchesInGen = st.SwitchesThisGen
	}
	c.mu.Unlock()
	if switchesInGen >= pol.MaxSwitchesPerGen {
		c.mu.Lock()
		c.deletePendingSwitchLocked(scKey)
		c.mu.Unlock()
		return false
	}

	// Consume pending before actuating; if remote returns unsafe_step_timeout, re-queue below.
	c.mu.Lock()
	c.deletePendingSwitchLocked(scKey)
	c.mu.Unlock()

	stepCount := cp.StepCount
	if uint32(max(0, ss.StepCount)) > stepCount {
		stepCount = uint32(max(0, ss.StepCount))
	}
	sw, _, _, requeue := c.commitMidTaskSwitch(ctx, ls, midTaskSwitchCommitInput{
		swarmID:            cp.SwarmID,
		canonTask:          cp.TaskName,
		normMem:            cp.MemberName,
		convID:             cp.ConvID,
		comlinkPeer:        cp.ComlinkPeer,
		action:             cp.Action,
		cat:                cp.Category,
		cpGroup:            cp.CheckpointGroup,
		tgtGroup:           cp.TargetGroup,
		arm:                cp.Arm,
		decisionID:         cp.DecisionID,
		curEnum:            cp.FromEnum,
		curLabel:           cp.FromLabel,
		curRequested:       cp.FromRequested,
		target:             cp.Target,
		breakEven:          cp.BreakEven,
		modelsSnap:         modelsSnap,
		ss:                 ss,
		pol:                pol,
		snapGen:            cp.Generation,
		conf:               cp.Confidence,
		ctxTokens:          cp.ContextTokens,
		switchesInGen:      switchesInGen,
		modelCalls:         cp.ModelCalls,
		stepCount:          stepCount,
		isRemote:           cp.IsRemote,
		isEscalation:       cp.IsEscalation,
		crossTier:          cp.CrossTier,
		verifierOnly:       cp.VerifierOnly,
		cacheColdBefore:    cp.CacheColdBefore,
		deferredForPlanner: cp.DeferredForPlanner,
		isSingleJump:       cp.IsSingleJump,
	})
	if !sw && requeue && !c.nowUTC().After(cp.ExpiresAt) {
		c.queuePendingSwitch(scKey, &cp)
	}
	return sw
}

func verifierSwitchKey(swarmID, taskName, memberName string, gen uint64) string {
	return fmt.Sprintf("%s:%s:%s:g%d", swarmID, taskName, memberName, gen)
}

func (c *dynamicModelController) isVerifierStillEligible(ls *liveSwarm, taskName string, gen uint64, memberName, convID string) bool {
	if ls == nil {
		return false
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		return false
	}
	mem := ls.aggregate.Member(memberName)
	if mem == nil || mem.State == MemberStateKilled || mem.WaitingExplicit || (convID != "" && mem.ConversationID != convID) {
		return false
	}
	if taskName == "" {
		return true
	}
	rec := ls.aggregate.Task(taskName)
	return rec != nil && (rec.Status == TaskStatusReported || rec.Status == TaskStatusReviewed) &&
		rec.Generation == gen && !hasMemberReviewedTask(rec, memberName)
}

func (c *dynamicModelController) commitMidTaskSwitch(
	ctx context.Context,
	ls *liveSwarm,
	in midTaskSwitchCommitInput,
) (switched bool, action string, err error, shouldRequeue bool) {
	var (
		remoteRes        RemoteMidTaskTaperResult
		interruptStart   time.Time
		key              = taperTaskKey{swarmID: in.swarmID, taskName: in.canonTask}
		flightKey        = watchdogActiveTaskKey(in.swarmID, in.canonTask, in.snapGen, in.normMem)
		remoteCompactNow bool
		remoteCkptModel  string
		canceledCalls    int
	)
	stillEligible := func() bool {
		if in.verifierOnly {
			return c.isVerifierStillEligible(ls, in.canonTask, in.snapGen, in.normMem, in.convID)
		}
		return activeWorkerSession(ls, in.canonTask, in.normMem, in.convID, in.snapGen)
	}
	ss := in.ss
	if in.isRemote {
		remoteFn := c.remoteMidTaskTaperFunc()
		if remoteFn == nil {
			return false, "", nil, false
		}
		remoteCompactNow, remoteCkptModel = c.resolveMidTaskSwitchCompact(
			ctx, key, in.snapGen, in.cat, in.cpGroup, in.tgtGroup, in.curLabel, in.curEnum, in.curRequested, in.target, ss.Usage, in.modelsSnap,
		)
		if !stillEligible() {
			return false, "", nil, false
		}
		c.setTaperInFlight(flightKey)
		defer c.clearTaperInFlight(flightKey)

		interruptStart = time.Now()
		remoteTimeout := defaultRemoteTaperRPCTimeout
		if c.actionRPCTimeout > remoteTimeout {
			remoteTimeout = c.actionRPCTimeout
		}
		rCtx, rCancel := context.WithTimeout(ctx, remoteTimeout)
		var remoteErr error
		remoteRes, remoteErr = remoteFn(rCtx, RemoteMidTaskTaperRequest{
			SwarmID:          in.swarmID,
			Peer:             in.comlinkPeer,
			MemberName:       in.normMem,
			TaskName:         in.canonTask,
			ConvID:           in.convID,
			Action:           in.action,
			FromModelEnum:    in.curEnum,
			FromModelLabel:   in.curLabel,
			TargetModelEnum:  in.target.Enum,
			TargetModelAlias: in.target.Alias,
			TargetModelLabel: in.target.Label,
			CheckpointModel:  remoteCkptModel,
			Category:         in.cat,
			CheckpointGroup:  in.cpGroup,
			DecisionID:       in.decisionID,
			Reason:           in.target.Note,
			ClientMessageID:  fmt.Sprintf("nectere-taper-%s-%s-g%d-s%d-%s", in.swarmID, sanitizeName(in.canonTask), in.snapGen, in.switchesInGen+1, sanitizeName(in.target.Enum)),
			Generation:       in.snapGen,
			Confidence:       in.conf,
			SafeStepGate:     in.pol.SafeStepGate,
			Compact:          remoteCompactNow,
		})
		rCancel()
		if remoteErr != nil {
			return false, "", remoteErr, false
		}
		if !remoteRes.Applied {
			return false, "", nil, strings.EqualFold(strings.TrimSpace(remoteRes.Reason), "unsafe_step_timeout")
		}
		if remoteRes.CompactSkipped {
			remoteCompactNow, remoteCkptModel = false, ""
		}
	} else {
		// Set taperInFlight BEFORE CancelCascadeInvocation so watchdog 35s IDLE stall
		// recovery NEVER falsely fires while interrupting -> waiting IDLE -> continuing.
		c.setTaperInFlight(flightKey)
		defer c.clearTaperInFlight(flightKey)

		interruptStart = time.Now()
		if !isCascadeIdleStatus(ss.Status) {
			cCtx, cCancel := context.WithTimeout(ctx, c.actionRPCTimeout)
			cancelErr := c.mgr.ls.CancelCascadeInvocation(cCtx, in.convID, false)
			cCancel()
			if cancelErr != nil {
				return false, "", cancelErr, false
			}
			canceledCalls = 1

			waitLimit := c.waitIdleTimeout
			if waitLimit <= 0 || waitLimit > defaultTaperWaitIdleTimeout {
				waitLimit = defaultTaperWaitIdleTimeout
			}
			wCtx, wCancel := context.WithTimeout(ctx, waitLimit)
			timedOut, waitErr := c.mgr.ls.WaitForConversationFullyIdle(wCtx, in.convID, true)
			wCancel()
			if waitErr != nil || timedOut {
				if !c.confirmConversationIdle(ctx, in.convID) {
					return false, "", waitErr, false
				}
			}
		}
	}

	localCompactNow := false
	localCkptModel := ""
	canCompactLocal := !in.isRemote && lsclient.SupportsContextCompact(c.mgr.ls, in.convID)
	if canCompactLocal {
		localCompactNow, localCkptModel = c.resolveMidTaskSwitchCompact(
			ctx, key, in.snapGen, in.cat, in.cpGroup, in.tgtGroup, in.curLabel, in.curEnum, in.curRequested, in.target, ss.Usage, in.modelsSnap,
		)
	}

	// TOCTOU report-race guard: re-verify eligibility under ls.mu.Lock() before
	// committing MemberRecord, board entry, and continuation prompt.
	commitNow := c.nowUTC()
	var (
		prevLabel        string
		prevRawLabel     string
		prevEnum         string
		prevRequested    string
		newTaperSwitches int
		committed        bool
		commitCompactNow bool
		guidePrompt      string
	)
	ls.mu.Lock()
	if ls.active.Load() && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive {
		curPol := c.effectivePolicyLocked(ls)
		curTask := ls.aggregate.Task(in.canonTask)
		curMem := ls.aggregate.Member(in.normMem)
		memOK := curMem != nil && curMem.ConversationID == in.convID && curMem.State != MemberStateKilled && !curMem.WaitingExplicit && !isMemberProtectedFromTaper(curMem, curPol)
		var taskOK bool
		if in.verifierOnly {
			taskOK = in.action == routing.ActionEscalate && ((in.canonTask == "" && curTask == nil) || (curTask != nil && (curTask.Status == TaskStatusReported || curTask.Status == TaskStatusReviewed) && curTask.Generation == in.snapGen && !hasMemberReviewedTask(curTask, in.normMem)))
		} else {
			taskOK = curTask != nil && curTask.Status == TaskStatusActive && curTask.Generation == in.snapGen && curTask.Assignee == in.normMem
		}
		if memOK && taskOK {
			curFam := strings.ToLower(strings.TrimSpace(inferModelFamily(curMem.ModelLabel, curMem.ModelEnum, curMem.ModelRequested)))
			tgtFam := strings.ToLower(strings.TrimSpace(nonEmpty(in.target.Family, inferModelFamily(in.target.Label, in.target.Enum, in.target.Alias))))
			familyOK := !in.verifierOnly || (curFam != "" && tgtFam == curFam)
			genForCommit := in.snapGen
			if curTask != nil {
				genForCommit = curTask.Generation
			}
			var floorRec *TaskRecord
			if !in.verifierOnly {
				floorRec = curTask
			}
			// Snapshot the target's brief before dropping the lease lock. A
			// verifier is reviewing the task, not taking over the worker's lease.
			guideAllowed := true
			if !in.isRemote {
				target := MemberRecord{ModelEnum: in.target.Enum, ModelLabel: in.target.Label, ModelRequested: in.target.Alias}
				if in.verifierOnly {
					target.Role, target.CostTier = RoleVerifier, curMem.CostTier
					if curTask != nil {
						target.CostTier = curTask.CostTier
					}
				}
				advice := guideForTask(&target, floorRec)
				guideAllowed, guidePrompt = advice.Allowed, advice.Prompt()
			}
			if familyOK && guideAllowed &&
				routing.CanCommitMidTaskAction(in.action, genForCommit, curMem.AnnealBlockedGen, curMem.ExplicitModelPin, curMem.AllowSpillover) &&
				c.targetPassesCommitGuardsLocked(ls, floorRec, curMem, in.target) {
				prevLabel = nonEmpty(curMem.ModelLabel, nonEmpty(curMem.ModelRequested, nonEmpty(curMem.ModelEnum, "default")))
				prevRawLabel = curMem.ModelLabel
				prevEnum = curMem.ModelEnum
				prevRequested = curMem.ModelRequested
				prevModelRef := nonEmpty(curMem.ModelRequested, nonEmpty(prevEnum, prevLabel))
				kind := lifecycle.ModelTaperMid
				boardAction := "model_tapered"
				verb := "Tapered"
				var blockGen uint64
				if in.action == routing.ActionEscalate {
					kind = lifecycle.ModelTaperEscalate
					boardAction = "model_escalated_mid_task"
					verb = "Escalated"
					if !in.verifierOnly && curTask != nil {
						blockGen = curTask.Generation
					}
				}
				nextMem, adaptErr := ls.aggregate.AdaptMemberModel(lifecycle.AutomaticModelChange{
					Expected:        lifecycle.ObserveMemberModel(curMem),
					Kind:            kind,
					Requested:       in.target.Alias,
					Enum:            in.target.Enum,
					Label:           in.target.Label,
					Family:          tgtFam,
					CostTier:        CostTierFromRank(in.target.CostRank),
					BucketID:        in.target.BucketID,
					UpdateBucket:    true,
					PreviousModel:   prevModelRef,
					BlockGeneration: blockGen,
					Now:             commitNow,
				})
				if adaptErr == nil && nextMem != nil {
					curMem = nextMem
					newTaperSwitches = curMem.TaperSwitches
					ls.aggregate.Touch(commitNow)
					ls.dirtySet.MarkMember(in.normMem)
					ls.dirtySet.MarkMeta()

					meta := map[string]string{
						"action":           in.action,
						"category":         in.cat,
						"checkpoint_group": in.cpGroup,
						"arm":              in.arm,
						"from_model":       prevLabel,
						"from_enum":        prevEnum,
						"to_model":         in.target.Label,
						"to_enum":          in.target.Enum,
						"to_alias":         in.target.Alias,
						"decision_id":      in.decisionID,
						"confidence":       fmt.Sprintf("%.3f", in.conf),
						"taper_switches":   strconv.Itoa(newTaperSwitches),
					}
					if in.isRemote {
						meta["remote"] = "true"
						if in.comlinkPeer != "" {
							meta["peer"] = in.comlinkPeer
						}
					}
					if in.crossTier {
						meta["cross_tier"] = "true"
					}
					if in.verifierOnly {
						meta["verifier_only"] = "true"
					}
					if in.isSingleJump {
						meta["single_jump"] = "true"
					}
					if in.deferredForPlanner {
						meta["deferred_for_planner"] = "true"
					}
					if in.cacheColdBefore {
						meta["cache_cold_before"] = "true"
					}
					if in.target.BucketID != "" {
						meta["bucket_id"] = in.target.BucketID
					}
					if curMem.AnnealBlockedGen > 0 {
						meta["anneal_blocked_gen"] = strconv.FormatUint(curMem.AnnealBlockedGen, 10)
					}
					boardCompact := localCompactNow
					boardCkpt := localCkptModel
					if in.isRemote {
						boardCompact = remoteCompactNow
						boardCkpt = remoteCkptModel
					}
					if boardCompact {
						meta["compact"] = "true"
					}
					if boardCkpt != "" {
						meta["checkpoint_model"] = boardCkpt
					}
					_, _ = c.mgr.appendBoardLocked(ls, BoardEntry{
						Kind:     BoardKindSystem,
						Action:   boardAction,
						Author:   RoleCoordinator,
						Mentions: []string{in.normMem},
						TaskName: in.canonTask,
						Channel:  "task:" + in.canonTask,
						Text: fmt.Sprintf("%s @%s mid-task on %q (gen %d) from %s -> %s (%s, conf=%.2f): %s",
							verb, in.normMem, in.canonTask, in.snapGen, prevLabel, in.target.Label, in.target.Enum, in.conf, in.target.Note),
						Meta: meta,
					})
					c.mgr.scheduleDirtyFlushLocked(ls)

					if in.action == routing.ActionEscalate && !in.verifierOnly && curTask != nil {
						c.applyDDPDeltaLocked(ls, curTask, +1, "mid_task_escalate", fmt.Sprintf("escalate:%s:%s:g%d", in.swarmID, in.canonTask, in.snapGen))
					}
					committed = true
				}
			}
		}
	}
	ls.mu.Unlock()

	if !committed {
		return false, "", nil, false
	}

	modelCalls := in.modelCalls
	preSwitchCtx := in.ctxTokens
	if !in.isRemote {
		preSwitchUsage, hasPreSwitchUsage := c.snapshotMonotonicUsageOffLock(ctx, in.convID, ss)
		if !in.verifierOnly {
			c.mu.Lock()
			if st := c.trials[key]; st != nil {
				if hasPreSwitchUsage {
					delta := accountUsageDeltaLocked(st, preSwitchUsage, prevEnum, prevRawLabel, prevRequested, st.IsRemote)
					c.observeSwitchCacheLocked(st, preSwitchUsage, delta)
					if preCtx := sessionContextTokens(&preSwitchUsage); preCtx > 0 {
						preSwitchCtx = preCtx
					}
				}
				st.CurrentEnum = in.target.Enum
				st.CurrentLabel = in.target.Label
				st.CurrentRequested = in.target.Alias
				st.FinalModel = in.target.Enum
				modelCalls = max(st.TaskUsage.ModelCalls, st.TotalModelCalls)
			}
			c.mu.Unlock()
		}

		var latestUsage *lsclient.TokenUsage
		if hasPreSwitchUsage {
			latestUsage = &preSwitchUsage
		} else {
			latestUsage = ss.Usage
		}
		compactNow, ckptModel := localCompactNow, localCkptModel
		if canCompactLocal && sessionContextTokens(latestUsage) != sessionContextTokens(ss.Usage) {
			compactNow, ckptModel = c.resolveMidTaskSwitchCompact(
				ctx, key, in.snapGen, in.cat, in.cpGroup, in.tgtGroup, prevRawLabel, prevEnum, prevRequested, in.target, latestUsage, in.modelsSnap,
			)
		}

		// The usage and checkpoint lookups above can outlive the lease.
		if !stillEligible() {
			return false, "", nil, false
		}

		msgID := fmt.Sprintf("nectere-taper-%s-%s-g%d-s%d-%s", in.swarmID, sanitizeName(in.canonTask), in.snapGen, newTaperSwitches, sanitizeName(in.target.Enum))
		var contPrompt string
		if in.verifierOnly {
			contPrompt = fmt.Sprintf(
				"[Dynamic Model Transition: %s -> %s (%s)]\nContinue reviewing task %q (gen %d) from the exact step where you left off without redoing finished work.\nSubmit your witness review via `nex_witness_review`.",
				prevLabel, in.target.Label, in.target.Enum, in.canonTask, in.snapGen,
			)
		} else {
			contPrompt = fmt.Sprintf(
				"[Dynamic Model Transition: %s -> %s (%s)]\nContinue executing your leased task %q (gen %d) from the exact step where you left off without redoing finished work.\nSubmit your completed deliverable via `nex_work_report(swarm_id=%q, task_name=%q, content=\"...\", summary=\"...\", park=true)`.",
				prevLabel, in.target.Label, in.target.Enum, in.canonTask, in.snapGen, in.swarmID, in.canonTask,
			)
		}
		contPrompt += guidePrompt
		sCtx, sCancel := context.WithTimeout(ctx, c.actionRPCTimeout)
		sendErr := c.mgr.ls.SendUserCascadeMessage(sCtx, lsclient.SendMessageParams{
			CascadeID:       in.convID,
			Prompt:          contPrompt,
			PlanModel:       in.target.Enum,
			CheckpointModel: ckptModel,
			Compact:         compactNow,
			ClientMessageID: msgID,
		})
		sCancel()
		if sendErr == nil && compactNow {
			commitCompactNow = true
			if c.mgr.contextCompact != nil && !in.verifierOnly {
				c.mgr.contextCompact.recordPiggybackCompact(in.swarmID, in.canonTask, in.snapGen, sessionContextTokens(latestUsage))
			}
		}
		if sendErr != nil && !lsclient.IsRateLimitErr(sendErr) && (compactNow || ckptModel != "") &&
			ctx.Err() == nil && c.mgr.contextCompact != nil && c.mgr.contextCompact.safeIdle(ctx, in.convID) &&
			stillEligible() {
			// The switch is already committed. A rejected checkpoint must
			// not leave an idle worker stranded on the new model.
			fCtx, cancel := context.WithTimeout(ctx, c.actionRPCTimeout)
			sendErr = c.mgr.ls.SendUserCascadeMessage(fCtx, lsclient.SendMessageParams{
				CascadeID: in.convID, Prompt: contPrompt, PlanModel: in.target.Enum, ClientMessageID: msgID + "-fallback",
			})
			cancel()
		}
		if sendErr != nil && lsclient.IsRateLimitErr(sendErr) {
			c.mgr.handleMemberRateLimit(in.swarmID, in.normMem, in.target.Enum)
		}
	} else {
		commitCompactNow = remoteCompactNow
		if remoteCompactNow && c.mgr.contextCompact != nil && !in.verifierOnly {
			c.mgr.contextCompact.recordPiggybackCompact(in.swarmID, in.canonTask, in.snapGen, sessionContextTokens(ss.Usage))
		}
	}

	postNow := c.nowUTC()
	c.mgr.touchMemberActivityAtomic(in.swarmID, in.normMem, in.convID, postNow)
	c.mgr.touchSubtreeActivity(in.swarmID, postNow)
	overheadMs := time.Since(interruptStart).Milliseconds()
	if in.isRemote && remoteRes.InterruptOverheadMs > 0 {
		overheadMs = remoteRes.InterruptOverheadMs
	}
	stepCount := in.stepCount
	if in.isRemote && remoteRes.StepCount > stepCount {
		stepCount = remoteRes.StepCount
	}

	c.mu.Lock()
	if in.isRemote {
		if rp := c.remoteProgress[remoteMemberKey{swarmID: in.swarmID, memberName: in.normMem}]; rp != nil {
			rp.snap.CurrentModelEnum = in.target.Enum
			if remoteRes.Usage != nil {
				merged := clampMonotonicTokenUsage(*remoteRes.Usage, rp.usage)
				rp.usage = merged
				rp.hasUsage = hasAnyTokenUsage(merged)
				uCopy := merged
				rp.snap.Usage = &uCopy
			}
		}
	}
	if in.verifierOnly {
		if c.verifierSwitches == nil {
			c.verifierSwitches = make(map[string]int)
		}
		c.verifierSwitches[verifierSwitchKey(in.swarmID, in.canonTask, in.normMem, in.snapGen)]++
	} else if st := c.trials[key]; st != nil {
		if in.isRemote && remoteRes.Usage != nil {
			delta := accountUsageDeltaLocked(st, *remoteRes.Usage, in.curEnum, in.curLabel, in.curRequested, true)
			c.observeSwitchCacheLocked(st, *remoteRes.Usage, delta)
			if preCtx := sessionContextTokens(remoteRes.Usage); preCtx > 0 {
				preSwitchCtx = preCtx
			}
			modelCalls = max(st.TaskUsage.ModelCalls, st.TotalModelCalls)
		}
		if in.isRemote {
			st.CurrentEnum = in.target.Enum
			st.CurrentLabel = in.target.Label
			st.CurrentRequested = in.target.Alias
			st.FinalModel = in.target.Enum
		}
		st.LastSwitchAt = postNow
		st.InterruptOverheadMs += overheadMs
		st.SwitchesThisGen++
		if in.action == routing.ActionEscalate {
			st.EscalationCount++
		}
		for i := range st.TaperDecisionIDs {
			if st.TaperDecisionIDs[i].DecisionID == in.decisionID {
				st.TaperDecisionIDs[i].Actuated = true
			}
		}
		fromModel := nonEmpty(prevEnum, prevLabel)
		st.Switches = append(st.Switches, decisions.TaperSwitchEvent{
			At:                  postNow,
			Action:              in.action,
			FromModel:           fromModel,
			ToModel:             in.target.Enum,
			Reason:              in.target.Note,
			DecisionID:          in.decisionID,
			Confidence:          in.conf,
			EstimatedBustUSD:    in.breakEven.CacheBustUSD,
			EstimatedSavingsUSD: in.breakEven.ExpectedSavingsUSD,
			InterruptOverheadMs: overheadMs,
			ContextTokens:       preSwitchCtx,
			CacheBustTokens:     in.breakEven.CacheBustTokens,
			ModelCalls:          modelCalls,
			CanceledCalls:       canceledCalls,
			StepCount:           stepCount,
			CacheColdBefore:     in.cacheColdBefore || commitCompactNow,
			DeferredForPlanner:  in.deferredForPlanner,
			IsSingleJump:        in.isSingleJump,
		})
		if !(in.cacheColdBefore || commitCompactNow) && preSwitchCtx > 0 && fromModel != "" && in.target.Enum != "" && !strings.EqualFold(fromModel, in.target.Enum) {
			st.HasPendingCacheObservation = true
			st.LastSwitchIndex = len(st.Switches) - 1
			st.LastSwitchAccountedCalls = st.LastAccountedUsage.ModelCalls
			st.LastSwitchPreContextTokens = preSwitchCtx
		} else {
			st.HasPendingCacheObservation = false
		}
	}
	c.mu.Unlock()

	return true, in.action, nil, false
}
