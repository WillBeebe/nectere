package swarm

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/cascade"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
	"github.com/WillBeebe/nectere/v2/internal/swarm/resources"
)

// ============================================================================
// Unified Multi-Bucket Cascade Resolver (Op A/B/C/D + 3P Fallback + Annealing)
// ============================================================================

type CascadeRequest struct {
	Requested          string
	Role               string
	QuotaClass         string
	CostTier           string
	DeclaredCostTier   string
	ModelProfile       string
	SwarmID            string
	TaskName           string
	StartV2Profile     string
	Phase2Mode         string
	Phase2ExperimentID string
	Phase2Arm          string
	AvoidCheckpoints   []string
	OwnedPaths         []string
	ReadPaths          []string
	WorkClassStats     []placement.WorkClassStats
	TaskPurpose        string
	TaskAcceptance     string
	CurrentEnum        string
	CurrentLabel       string
	Buckets            *BucketQuotaController
	// GuideAllowed, when non-nil, enforces model eligibility per candidate
	// (enum, label, alias) across stickiness, pins, fallbacks, and offline lookup.
	GuideAllowed             func(enum, label, alias string) bool
	Congestion               CongestionSnapshot
	LastSwitchAt             time.Time
	Now                      time.Time
	Rolling30mBurnPctPerHr   float64
	WorkerWidth              int
	HorizontalSwitches       int
	EstCtxTokens             int
	GraphDifficultyPrior     int
	DownstreamCount          int
	QueueReady               int
	Generation               int
	DistinctPkgs             int
	NoWidthDowngrade         bool
	AllowSpillover           bool
	StrictPin                bool // take the pinned fast-path even for logical lite aliases (when AllowSpillover is false)
	ExplicitConcreteModel    bool // caller passed a concrete non-auto model (preserves reserve Op A/C spillover while skipping Step-7 re-ranking for verifiers)
	AllowWTUForTrivial       bool
	RequireStrictCrossFamily bool
	IsAuto                   bool
	WarmLease                bool
	PaceEnvelopeEnabled      bool
	CallBalanceEnabled       bool
	MidTaskTaper             bool // true only during post-edit mid-task downward tapering
	OnCriticalCutVertex      bool
	IsRework                 bool
	ReadOnly                 bool
	Phase2E1TreatmentGranted bool
	// ModelsExplicit distinguishes an explicit (possibly filtered-to-empty) catalog
	// from an omitted catalog; when true, empty/missing models fail closed without
	// reloading bucket snapshots or synthesizing offline profile/RPC entries.
	ModelsExplicit bool
}

const (
	// EnvComplexDemoteFloorPct configures the primary quota headroom threshold (>=20% by default)
	// above which Headroom x TTR must not demote complex/critical tasks below rank 3.
	EnvComplexDemoteFloorPct     = "NECTERE_COMPLEX_DEMOTE_FLOOR_PCT"
	DefaultComplexDemoteFloorPct = 20.0
)

// ComplexDemoteFloorPct returns the minimum primary quota percentage at or above which
// Headroom x TTR is prevented from demoting complex/critical tasks below rank 3.
func ComplexDemoteFloorPct() float64 {
	return parseEnvPct(EnvComplexDemoteFloorPct, DefaultComplexDemoteFloorPct)
}

type CascadeDecision struct {
	Resolved        lsclient.ResolvedModel
	Alias           string
	BucketID        string
	Family          string
	Checkpoint      string
	Operator        string
	Warning         string
	Note            string
	TelemetryReason string
	BucketPct       float64
	HoursToReset    float64
	TargetPacePct   float64
	WTUWeight       float64
	WTUAvoidedEst   float64
	Cascaded        bool
	FallbackFrom3P  bool
}

func guidePermits(fn func(enum, label, alias string) bool, enum, label, alias string) bool {
	return fn == nil || fn(enum, label, alias)
}

// applyGuideFilterToModels disables entries rejected by guideAllowed on a private
// copy so bucket and external-host catalog detection retain original metadata
// without mutating the caller's slice.
func applyGuideFilterToModels(models []lsclient.ModelInfo, guideAllowed func(enum, label, alias string) bool) []lsclient.ModelInfo {
	if guideAllowed == nil || len(models) == 0 {
		return models
	}
	prof := currentCompiledProfile()
	out := models
	cloned := false
	for i, m := range models {
		if m.Disabled {
			continue
		}
		if !guideAllowed(m.ModelEnum, m.Label, prof.canonicalAliasForModel(m)) {
			if !cloned {
				out = slices.Clone(models)
				cloned = true
			}
			out[i].Disabled = true
		}
	}
	return out
}

type cascadeBucketView struct {
	meta                  BucketMeta
	anyEnabled            bool
	quotaKnown            bool
	quotaPct              float64
	resetAt               time.Time
	expired               bool
	frozen                bool
	freezeFloorPct        float64
	disabledAll           bool
	verifierReservePct    float64
	verifierReserveActive bool
	recent429s            int
}

type cascadeEvalContext struct {
	prof         *compiledProfile
	models       []lsclient.ModelInfo
	byEnum       map[string]lsclient.ModelInfo
	byLabel      map[string]lsclient.ModelInfo
	byAliasHint  map[string]lsclient.ModelInfo
	bucketMeta   map[string]BucketMeta
	buckets      map[string]*cascadeBucketView
	now          time.Time
	cong         CongestionSnapshot
	live3PCount  int
	has3PCatalog bool
}

func bucketsModelProfile(bc *BucketQuotaController) string {
	if bc == nil {
		return ""
	}
	return bc.ModelProfile()
}

func buildCascadeEvalContext(models []lsclient.ModelInfo, bc *BucketQuotaController, cong CongestionSnapshot, now time.Time) *cascadeEvalContext {
	return buildCascadeEvalContextWithProfile(models, bc, cong, now, bucketsModelProfile(bc))
}

func buildCascadeEvalContextWithProfile(models []lsclient.ModelInfo, bc *BucketQuotaController, cong CongestionSnapshot, now time.Time, profile string) *cascadeEvalContext {
	if now.IsZero() {
		now = bc.now()
	}
	prof := currentCompiledProfile()
	agg := aggregateModelBucketsWithProfile(models, now, prof, profile)
	byEnum, byLabel, byAliasHint := make(map[string]lsclient.ModelInfo, len(models)), make(map[string]lsclient.ModelInfo, len(models)), make(map[string]lsclient.ModelInfo, len(models))
	for _, m := range models {
		if enum := strings.TrimSpace(m.ModelEnum); enum != "" {
			byEnum[strings.ToUpper(enum)] = m
		}
		if lbl := strings.ToLower(strings.TrimSpace(m.Label)); lbl != "" && byLabel[lbl].ModelEnum == "" {
			byLabel[lbl] = m
		}
		for _, h := range m.AliasHints {
			if hl := strings.ToLower(strings.TrimSpace(h)); hl != "" && byAliasHint[hl].ModelEnum == "" {
				byAliasHint[hl] = m
			}
		}
	}
	if bc != nil {
		for bid, bv := range agg.byBucket {
			bv.recent429s = bc.Recent429Count(bid)
		}
	}
	return &cascadeEvalContext{prof: prof, models: models, byEnum: byEnum, byLabel: byLabel, byAliasHint: byAliasHint, bucketMeta: agg.metaMap, buckets: agg.byBucket, now: now, cong: cong, live3PCount: agg.live3PCount, has3PCatalog: agg.has3PCatalog}
}

func (e *cascadeEvalContext) modelByEnum(enum string) (lsclient.ModelInfo, bool) {
	u := strings.ToUpper(strings.TrimSpace(enum))
	if u == "" {
		return lsclient.ModelInfo{}, false
	}
	if m, ok := e.byEnum[u]; ok {
		return m, true
	}
	if e.prof != nil {
		if entry, ok := e.prof.entryByUpperEnum[u]; ok {
			if m, ok2 := e.byLabel[strings.ToLower(entry.label)]; ok2 {
				return m, true
			}
			if m, ok2 := e.byAliasHint[strings.ToLower(entry.alias)]; ok2 {
				return m, true
			}
		}
	}
	return lsclient.ModelInfo{}, false
}

func (e *cascadeEvalContext) bucketOfModel(m lsclient.ModelInfo) *cascadeBucketView {
	if meta, ok := e.bucketMeta[strings.TrimSpace(m.ModelEnum)]; ok {
		return e.buckets[meta.BucketID]
	}
	return nil
}

func (e *cascadeEvalContext) is3PExhausted() bool {
	if !e.has3PCatalog {
		return false
	}
	if e.live3PCount == 0 {
		return true
	}
	for _, bv := range e.buckets {
		if bv.meta.Has3PFamily() && !bv.frozen {
			return false
		}
	}
	return true
}

const single429FastFreezeQuotaPct = 1.0

// isBucketRateLimited429 reports whether a bucket's recent 429 burst should
// fast-freeze the bucket: 2+ recent 429s always trigger, and a single 429
// fast-freezes when remaining quota is known, unexpired, and <= 1.0%.
func isBucketRateLimited429(bv *cascadeBucketView) bool {
	return bv != nil && (bv.recent429s >= 2 || (bv.recent429s >= 1 && !bv.expired && bv.quotaKnown && bv.quotaPct <= single429FastFreezeQuotaPct))
}

func (e *cascadeEvalContext) familyOfModel(m lsclient.ModelInfo) string {
	if e != nil {
		if bv := e.bucketOfModel(m); bv != nil && strings.TrimSpace(bv.meta.Family) != "" {
			return bv.meta.Family
		}
		if e.prof != nil {
			return e.prof.autoEnrollModel(m).family
		}
	}
	return inferModelFamily(m.Label, m.ModelEnum, "")
}

func (e *cascadeEvalContext) hardFloorForModel(m lsclient.ModelInfo) float64 {
	return HardQuotaFloorPctForFamily(e.familyOfModel(m))
}

func (e *cascadeEvalContext) isBucketFrozenForFloor(bv *cascadeBucketView, floorPct float64) bool {
	return bv != nil && (bv.disabledAll || bv.frozen || (!bv.expired && bv.quotaKnown && bv.quotaPct <= floorPct))
}

func (e *cascadeEvalContext) isModelAvailableForQuotaClass(m lsclient.ModelInfo, quotaClass, role string, floorPct float64, requireAboveSoft, overflowOnly bool) bool {
	in := cascade.F5CascadeAvailIn{
		Disabled: m.Disabled, FloorPct: f5FiniteOrZero(floorPct), RequireAboveSoft: requireAboveSoft,
		UsesReserve: UsesVerifierReserve(quotaClass, role), OverflowOnly: overflowOnly,
		VerifierReservePct: f5FiniteOrZero(VerifierReservePct()),
	}
	if bv := e.bucketOfModel(m); bv != nil {
		in.HasBucket = true
		in.BucketDisabledAll, in.BucketFrozen, in.Expired = bv.disabledAll, bv.frozen, bv.expired
		in.QuotaKnown, in.QuotaPct = bv.quotaKnown, f5FiniteOrZero(bv.quotaPct)
		in.Recent429s = int64(bv.recent429s)
		in.SoftFloorPct = f5FiniteOrZero(resources.SoftQuotaFloorPctForFamily(bv.meta.Family))
		in.VerifierReserveActive = bv.verifierReserveActive
	}
	ok, err := cascade.TryAppIsModelAvailable(in)
	return err == nil && ok
}

func findModelWhere(models []lsclient.ModelInfo, pred func(lsclient.ModelInfo) bool) (lsclient.ModelInfo, bool) {
	for _, m := range models {
		if pred(m) {
			return m, true
		}
	}
	return lsclient.ModelInfo{}, false
}

func matchModelInCatalogWithProfile(models []lsclient.ModelInfo, query string, prof *compiledProfile) (lsclient.ModelInfo, string, bool) {
	q := strings.TrimSpace(query)
	if q == "" {
		return lsclient.ModelInfo{}, "", false
	}
	hasAlias := func(m lsclient.ModelInfo, target string) bool {
		return slices.ContainsFunc(m.AliasHints, func(h string) bool { return strings.EqualFold(strings.TrimSpace(h), target) })
	}
	if entry, ok := prof.lookup(q); ok {
		if m, hit := findModelWhere(models, func(m lsclient.ModelInfo) bool { return strings.EqualFold(strings.TrimSpace(m.ModelEnum), entry.enum) }); hit {
			return m, prof.canonicalAliasForModel(m), true
		}
		if m, hit := findModelWhere(models, func(m lsclient.ModelInfo) bool {
			return strings.EqualFold(strings.TrimSpace(m.Label), entry.label) || hasAlias(m, entry.alias)
		}); hit {
			return m, entry.alias, true
		}
	}
	qLow := strings.ToLower(q)
	for _, pred := range []func(lsclient.ModelInfo) bool{
		func(m lsclient.ModelInfo) bool { return strings.EqualFold(strings.TrimSpace(m.ModelEnum), q) },
		func(m lsclient.ModelInfo) bool { return strings.EqualFold(strings.TrimSpace(m.Label), q) },
		func(m lsclient.ModelInfo) bool { return hasAlias(m, qLow) },
		func(m lsclient.ModelInfo) bool { return strings.Contains(strings.ToLower(m.Label), qLow) },
	} {
		if m, hit := findModelWhere(models, pred); hit {
			return m, prof.canonicalAliasForModel(m), true
		}
	}
	return lsclient.ModelInfo{}, "", false
}

func decisionFromModel(e *cascadeEvalContext, m lsclient.ModelInfo, alias, operator string, cascaded, fallbackFrom3P bool, warning, note string) CascadeDecision {
	prof := currentCompiledProfile()
	if e != nil && e.prof != nil {
		prof = e.prof
	}
	alias = nonEmpty(alias, prof.canonicalAliasForModel(m))
	enrolled, bid, bucketPct := prof.autoEnrollModel(m), "", -1.0
	if e != nil {
		bid = e.bucketMeta[strings.TrimSpace(m.ModelEnum)].BucketID
	}
	bid = nonEmpty(bid, staticOrUnmappedBucketID(prof, m.ModelEnum, m.Label, enrolled.family))
	var hoursToReset, targetPacePct float64
	if e != nil {
		if bv := e.buckets[bid]; bv != nil {
			if bv.quotaKnown {
				bucketPct = bv.quotaPct
			}
			if !bv.expired && !bv.resetAt.IsZero() {
				hoursToReset = max(0.0, bv.resetAt.Sub(e.now).Hours())
				winH := placement.ResolveWindowHours(bv.meta.Window)
				targetPacePct = placement.TargetPaceRemainingPct(bv.freezeFloorPct, max(0.25, min(winH, hoursToReset)), winH, 10.0)
			}
		}
	} else if m.QuotaKnown {
		bucketPct = m.QuotaPct
	}
	return CascadeDecision{
		Resolved: lsclient.ResolvedModel{Enum: m.ModelEnum, Label: m.Label, Warning: warning}, Alias: alias, BucketID: bid, Family: enrolled.family,
		Checkpoint: prof.inferCheckpoint(m.Label, m.ModelEnum, alias), Operator: operator, Warning: warning, Note: note, TelemetryReason: operator,
		BucketPct: bucketPct, HoursToReset: hoursToReset, TargetPacePct: targetPacePct, WTUWeight: prof.modelWTUWeight(m.Label, m.ModelEnum, alias),
		Cascaded: cascaded, FallbackFrom3P: fallbackFrom3P,
	}
}

func makeAvoidCheckpointSet(avoid []string) map[string]bool {
	prof := currentCompiledProfile()
	set := make(map[string]bool, len(avoid))
	for _, c := range avoid {
		if norm := strings.ToLower(strings.TrimSpace(c)); norm != "" {
			set[norm] = true
			if cp := prof.inferCheckpoint(norm, norm, norm); cp != "other" {
				set[cp] = true
			}
		}
	}
	return set
}

// GoogleFallbackFor3P selects the best healthy equivalent-rank Google model when
// 3P (Anthropic) quota is exhausted (<=2%) or all 3P variants are disabled.
func appendFlashNextRungs(prof *compiledProfile, dst []string) []string {
	for _, r2 := range prof.googleByRank[2] {
		if e2, ok := prof.entryByUpperEnum[strings.ToUpper(r2)]; ok && prof.isFlashNextBucket(e2.bucketID) && !slices.Contains(dst, r2) {
			dst = append(dst, r2)
		}
	}
	return dst
}

func buildFallbackCands(prof *compiledProfile, eval *cascadeEvalContext, avoid map[string]bool, enums []string, resolvedModels *[]lsclient.ModelInfo) []placement.FallbackCandidate {
	out := make([]placement.FallbackCandidate, len(enums))
	for i, enum := range enums {
		m, ok := eval.modelByEnum(enum)
		if !ok {
			out[i] = placement.FallbackCandidate{Index: -1, Disabled: true}
			continue
		}
		*resolvedModels = append(*resolvedModels, m)
		c := placement.FallbackCandidate{Index: len(*resolvedModels) - 1, Rank: prof.inferCostRank(m.Label, m.ModelEnum, ""), Disabled: m.Disabled, Avoid: avoid[prof.inferCheckpoint(m.Label, m.ModelEnum, "")], Degraded: eval.cong.IsDegraded(m.ModelEnum, m.Label)}
		if bv := eval.bucketOfModel(m); bv != nil {
			c.Frozen, c.Recent429s, c.QuotaKnown, c.QuotaPct, c.IsWTU = bv.frozen || bv.disabledAll || isBucketRateLimited429(bv), bv.recent429s, bv.quotaKnown, bv.quotaPct, strings.EqualFold(bv.meta.Unit, "WTU")
		}
		out[i] = c
	}
	return out
}

func GoogleFallbackFor3P(rank int, avoidCheckpoints []string, models []lsclient.ModelInfo, bc *BucketQuotaController, cong CongestionSnapshot) (lsclient.ResolvedModel, string, bool) {
	return googleFallbackFor3PWithGuide(rank, avoidCheckpoints, models, false, bc, cong, nil)
}

func googleFallbackFor3PWithGuide(rank int, avoidCheckpoints []string, models []lsclient.ModelInfo, modelsExplicit bool, bc *BucketQuotaController, cong CongestionSnapshot, guideAllowed func(enum, label, alias string) bool) (lsclient.ResolvedModel, string, bool) {
	prof, avoid, targetRank := currentCompiledProfile(), makeAvoidCheckpointSet(avoidCheckpoints), max(2, min(4, rank))
	primaryEnums := slices.Clone(prof.googleByRank[targetRank])
	if targetRank == 3 {
		var withFlash []string
		inserted := false
		for _, en := range primaryEnums {
			if e := prof.entryByUpperEnum[strings.ToUpper(en)]; !inserted && prof.isBucketWTU(e.bucketID) {
				withFlash, inserted = appendFlashNextRungs(prof, withFlash), true
			}
			withFlash = append(withFlash, en)
		}
		if !inserted {
			withFlash = appendFlashNextRungs(prof, withFlash)
		}
		primaryEnums = withFlash
	}
	if len(models) == 0 {
		if modelsExplicit {
			return lsclient.ResolvedModel{}, "", false
		}
		for _, checkAvoid := range []bool{true, false} {
			for _, enum := range primaryEnums {
				if e, ok := prof.lookup(enum); ok &&
					guidePermits(guideAllowed, e.enum, e.label, e.alias) &&
					(!checkAvoid || !avoid[prof.inferCheckpoint(e.label, e.enum, "")]) {
					return lsclient.ResolvedModel{Enum: e.enum, Label: e.label}, e.alias, true
				}
			}
		}
		return lsclient.ResolvedModel{}, "", false
	}
	models = applyGuideFilterToModels(models, guideAllowed)
	backupEnums := map[int][]string{
		2: slices.Concat(prof.googleByRank[3], prof.googleByRank[4], prof.googleByRank[1]),
		3: slices.Concat(prof.googleByRank[4], prof.googleByRank[2]),
	}[targetRank]
	if backupEnums == nil {
		backupEnums = slices.Concat(prof.googleByRank[3], prof.googleByRank[2])
	}
	eval := buildCascadeEvalContext(models, bc, cong, time.Time{})
	var resolvedModels []lsclient.ModelInfo
	picked, ok := placement.SelectGoogleFallbackFor3P(
		buildFallbackCands(prof, eval, avoid, primaryEnums, &resolvedModels),
		buildFallbackCands(prof, eval, avoid, backupEnums, &resolvedModels),
		targetRank, resources.SoftQuotaFloorPctForFamily("google"),
	)
	if !ok || picked.Index < 0 || picked.Index >= len(resolvedModels) {
		return lsclient.ResolvedModel{}, "", false
	}
	best := resolvedModels[picked.Index]
	bestAlias := prof.canonicalAliasForModel(best)
	if best.Disabled || !guidePermits(guideAllowed, best.ModelEnum, best.Label, bestAlias) {
		return lsclient.ResolvedModel{}, "", false
	}
	return lsclient.ResolvedModel{Enum: best.ModelEnum, Label: best.Label}, bestAlias, true
}

// --- Cascade Profiles (loaded dynamically from active ModelProfile) ---

type cascadeRung struct {
	enum         string
	alias        string
	overflowOnly bool
}

type cascadeProfile struct {
	name          string
	primaryEnum   string
	primaryAlias  string
	hardFloorPct  float64
	opARungs      []cascadeRung
	opCRungs      []cascadeRung
	isTrivial     bool
	isAnthropic   bool
	scoreEligible bool
	hardFloorSet  bool
}

func prependRung(prof *compiledProfile, primEnum string, rungs []cascadeRung) []cascadeRung {
	pe := strings.TrimSpace(primEnum)
	if pe == "" {
		return rungs
	}
	out := make([]cascadeRung, 0, len(rungs)+1)
	out = append(out, cascadeRung{enum: pe, alias: prof.canonicalAliasForEnum(pe)})
	for _, r := range rungs {
		if !strings.EqualFold(r.enum, pe) {
			out = append(out, r)
		}
	}
	return out
}

func resolveCascadeProfile(req CascadeRequest, eval *cascadeEvalContext, isAuto bool, effectiveTier string) cascadeProfile {
	prof, role, requested := eval.prof, strings.TrimSpace(req.Role), strings.TrimSpace(req.Requested)
	qc := EffectiveQuotaClass(req.QuotaClass, role)
	verifier, orchestrator := qc == QuotaClassVerifier, strings.EqualFold(role, "orchestrator")
	var reqEnum, reqLabel, reqFam string
	var reqRank int
	if !isAuto && requested != "" {
		if m, _, ok := matchModelInCatalogWithProfile(eval.models, requested, prof); ok {
			enrolled := prof.autoEnrollModel(m)
			reqEnum, reqLabel, reqFam, reqRank = strings.TrimSpace(m.ModelEnum), strings.TrimSpace(m.Label), enrolled.family, enrolled.rank
		} else {
			reqEnum, reqLabel, reqFam, reqRank, _ = resolveModelOrInfer(requested)
		}
	}
	reqEntry, reqKnown := prof.entryByUpperEnum[strings.ToUpper(strings.TrimSpace(reqEnum))]
	if reqKnown && reqEntry.rank > 0 {
		reqRank = reqEntry.rank
	} else if reqRank <= 0 && reqEnum != "" {
		reqRank = prof.inferCostRank(nonEmpty(reqLabel, requested), reqEnum, requested)
	}
	_, hasOpenAIVer := prof.raw.CascadeProfiles["openai-verifier"]
	profOut, _ := cascade.TryAppEvalResolveCascadeProfile(
		verifier, orchestrator, isAuto, f5LowUTF8(effectiveTier, 32), f5LowUTF8(placement.QuotaClassDefaultTier(qc), 32),
		IsLiteCascadeQuery(requested), reqEnum != "", f5LowUTF8(reqFam, 32), placement.Is3PQuotaFamily(reqFam),
		reqKnown, int64(reqRank), reqKnown && prof.isProNextBucket(reqEntry.bucketID),
		reqKnown && prof.isWTUOffloadBucket(reqEntry.bucketID), hasOpenAIVer, req.NoWidthDowngrade, int64(req.WorkerWidth),
	)
	if profOut.UseTrivial {
		floorPct := LiteQuotaFloorPct()
		primEnum, _, primAlias := prof.defaultLiteSpec()
		if !verifier && !isAuto && !IsLiteCascadeQuery(requested) && reqEnum != "" {
			primEnum, primAlias = reqEnum, nonEmpty(prof.canonicalAliasForEnum(reqEnum), primAlias)
		} else if best, ok := SelectHighestLiteModel(eval.models, floorPct); ok {
			primEnum = strings.TrimSpace(best.ModelEnum)
		}
		var baseOpA, baseOpC []cascadeRung
		if prof.hasDefaultLiteModel {
			u := strings.ToUpper(specEnum(prof.defaultLiteModel))
			baseOpA, baseOpC = slices.Clone(prof.opAMap[u]), slices.Clone(prof.opCMap[u])
		} else {
			for _, c := range prof.liteSpilloverCandidates {
				baseOpA = append(baseOpA, cascadeRung{enum: c.enum, alias: c.alias})
			}
		}
		opA, opC := prependRung(prof, primEnum, baseOpA), baseOpC
		if len(opC) == 0 && len(opA) > 1 {
			opC = slices.Clone(opA[1:])
		}
		if req.AllowWTUForTrivial {
			var extra []cascadeRung
			for _, en := range prof.googleByRank[2] {
				if e, ok := prof.entryByUpperEnum[strings.ToUpper(en)]; ok && prof.isBucketWTU(e.bucketID) {
					extra = append(extra, cascadeRung{enum: e.enum, alias: e.alias})
					break
				}
			}
			if len(prof.anthPrimaryByRank[2]) > 0 {
				en := prof.anthPrimaryByRank[2][0]
				extra = append(extra, cascadeRung{enum: en, alias: prof.canonicalAliasForEnum(en), overflowOnly: true})
			}
			opA, opC = append(opA, extra...), append(slices.Clone(opC), extra...)
		}
		return cascadeProfile{name: "trivial", primaryEnum: primEnum, primaryAlias: primAlias, hardFloorPct: floorPct, hardFloorSet: true, opARungs: opA, opCRungs: opC, isTrivial: true}
	}
	profileName := profOut.ProfileName
	spec := prof.cascadeProfileSpec(profileName)
	defaultPrimEnum := prof.resolveRefEnum(spec.DefaultPrimary)
	prim := nonEmpty(reqEnum, defaultPrimEnum)
	if reqEnum == "" && profileName == "critical" && orchestrator {
		prim = nonEmpty(prof.findOrchestratorEnum(), prim)
	}
	if spec.Uses3P() {
		peers := slices.Clone(prof.opCMap[strings.ToUpper(strings.TrimSpace(prim))])
		if len(peers) == 0 && len(spec.OpC) > 0 {
			peers = prof.makeRungs(spec.OpC)
		} else if len(peers) == 0 && defaultPrimEnum != "" {
			peers = slices.Clone(prof.opCMap[strings.ToUpper(strings.TrimSpace(defaultPrimEnum))])
		}
		primAlias := prof.canonicalAliasForEnum(prim)
		for _, repEnum := range prof.fariReplacementEnums(nonEmpty(reqLabel, primAlias), prim, primAlias) {
			if !slices.ContainsFunc(peers, func(r cascadeRung) bool { return strings.EqualFold(r.enum, repEnum) }) {
				peers = append(peers, cascadeRung{enum: repEnum, alias: prof.canonicalAliasForEnum(repEnum)})
			}
		}
		return cascadeProfile{
			name: profileName, primaryEnum: prim, primaryAlias: primAlias,
			hardFloorPct: HardQuotaFloorPctForFamily(nonEmpty(reqFam, "anthropic")), hardFloorSet: true,
			opARungs: []cascadeRung{{enum: prim, alias: primAlias}}, opCRungs: peers, isAnthropic: true,
		}
	}
	primFam := reqFam
	if primFam == "" || primFam == "other" {
		if pm, ok := eval.modelByEnum(prim); ok {
			primFam = eval.familyOfModel(pm)
		} else if e, ok := prof.lookup(prim); ok {
			primFam = e.family
		}
	}
	return cascadeProfile{
		name: profileName, primaryEnum: prim, primaryAlias: prof.canonicalAliasForEnum(prim),
		hardFloorPct: HardQuotaFloorPctForFamily(primFam), hardFloorSet: true,
		opARungs: prependRung(prof, prim, prof.makeRungs(spec.OpA)), opCRungs: prof.makeRungs(spec.OpC), scoreEligible: spec.ScoreEligible,
	}
}

func fullBucketTasks(e *cascadeEvalContext, m lsclient.ModelInfo, req CascadeRequest) float64 {
	bv := e.bucketOfModel(m)
	if bv == nil {
		return 20000.0 / DefaultEstCallsPerTask
	}
	isWTU, capVal := strings.EqualFold(bv.meta.Unit, "WTU"), bv.meta.Capacity
	if capVal <= 0 {
		capVal = map[bool]float64{false: 20000, true: 50000000}[isWTU]
	}
	if isWTU {
		return capVal / (max(250000.0, float64(req.EstCtxTokens)*2.0) * e.prof.modelWTUWeight(m.Label, m.ModelEnum, ""))
	}
	return capVal / DefaultEstCallsPerTask
}

func scoreCascadeCandidate(e *cascadeEvalContext, m lsclient.ModelInfo, rungIdx int, req CascadeRequest, _ float64, primBid string) float64 {
	prof, bv := e.prof, e.bucketOfModel(m)
	in := placement.CascadeScoreInput{
		Now: e.now, LeadMarginPct: NextLeadMarginPct(), HardFloorPct: e.hardFloorForModel(m), HardFloorSet: true, RungIdx: rungIdx,
		PrimIsNext: prof.isNextModelBucket(primBid), PrimIsProNext: prof.isProNextBucket(primBid), PrimIsFlashNext: prof.isFlashNextBucket(primBid),
		WorkerWidth: req.WorkerWidth, EstCtxTokens: req.EstCtxTokens, CongestionPenalty: e.cong.Penalty(m.ModelEnum, m.Label),
	}
	if bv != nil {
		candBid := bv.meta.BucketID
		in.HasBucket, in.IsWTU, in.QuotaKnown, in.QuotaPct, in.ResetAt = true, strings.EqualFold(bv.meta.Unit, "WTU"), bv.quotaKnown, bv.quotaPct, bv.resetAt
		in.CandIsNext, in.CandIsSecondary, in.CandIsProNext, in.CandIsFlashNext = prof.isNextModelBucket(candBid), prof.isSecondaryGoogleBucket(candBid), prof.isProNextBucket(candBid), prof.isFlashNextBucket(candBid)
	}
	if req.CallBalanceEnabled {
		in.CallBalanceEnabled = true
		if primBV := e.buckets[primBid]; primBV != nil && primBV.quotaKnown {
			in.PrimQuotaPct = primBV.quotaPct
			if !strings.EqualFold(primBV.meta.Unit, "WTU") {
				in.PrimCallsRem = primBV.meta.Capacity * primBV.quotaPct / 100.0
			}
		}
		if bv != nil && bv.quotaKnown && !in.IsWTU {
			in.CandCallsRem = bv.meta.Capacity * bv.quotaPct / 100.0
		}
	}
	return placement.ScoreCascadeCandidate(in)
}

func applyMidLeaseStickiness(e *cascadeEvalContext, req CascadeRequest, profile cascadeProfile, dec CascadeDecision) CascadeDecision {
	if !req.WarmLease || (strings.TrimSpace(req.CurrentEnum) == "" && strings.TrimSpace(req.CurrentLabel) == "") {
		return dec
	}
	curModel, curAlias, curFound := matchModelInCatalogWithProfile(e.models, nonEmpty(req.CurrentEnum, req.CurrentLabel), e.prof)
	if !curFound || strings.EqualFold(strings.TrimSpace(curModel.ModelEnum), strings.TrimSpace(dec.Resolved.Enum)) {
		return dec
	}
	curRawEnum := nonEmpty(strings.TrimSpace(req.CurrentEnum), curModel.ModelEnum)
	curRawLabel := nonEmpty(strings.TrimSpace(req.CurrentLabel), curModel.Label)
	if curModel.Disabled ||
		!guidePermits(req.GuideAllowed, curModel.ModelEnum, curModel.Label, curAlias) ||
		(!strings.EqualFold(curRawEnum, curModel.ModelEnum) && !guidePermits(req.GuideAllowed, curRawEnum, curRawLabel, curAlias)) {
		return dec
	}
	curBV, curFam := e.bucketOfModel(curModel), e.familyOfModel(curModel)
	floorPct := HardQuotaFloorPctForFamily(curFam)
	if profile.hardFloorSet && (profile.isTrivial || placement.Is3PQuotaFamily(curFam) == profile.isAnthropic) {
		floorPct = profile.hardFloorPct
	}
	in := placement.StickinessInput{
		Operator: dec.Operator, UsesVerifierReserve: UsesVerifierReserve(req.QuotaClass, req.Role), CurAlias: curAlias, CurDisabled: curModel.Disabled,
		CurHardUnavailable: curBV != nil && (e.isBucketFrozenForFloor(curBV, floorPct) || isBucketRateLimited429(curBV)),
		HorizontalSwitches: req.HorizontalSwitches, LastSwitchAt: req.LastSwitchAt, Now: e.now, HardFloorPct: floorPct, HardFloorSet: true,
	}
	var curBid string
	if curBV != nil {
		curBid = curBV.meta.BucketID
		in.CurHasBucket, in.CurBucketID, in.CurBucketFamily = true, curBid, curBV.meta.Family
		in.CurBucketFrozen, in.CurBucketDisabledAll, in.CurRecent429s = curBV.frozen, curBV.disabledAll, curBV.recent429s
		in.CurQuotaKnown, in.CurQuotaPct = curBV.quotaKnown, curBV.quotaPct
	}
	if dec.Operator != "3p_google_fallback" && !in.CurDisabled && !in.CurHardUnavailable &&
		in.HorizontalSwitches < MaxHorizontalSwitchesPerLease && (in.LastSwitchAt.IsZero() || in.Now.Sub(in.LastSwitchAt) >= MinSwitchCooldown) {
		if candModel, _, candFound := matchModelInCatalogWithProfile(e.models, dec.Resolved.Enum, e.prof); candFound {
			in.CandFound, in.CurBaseScore, in.CandBaseScore = true, scoreCascadeCandidate(e, curModel, 0, req, 0, curBid), scoreCascadeCandidate(e, candModel, 0, req, 0, curBid)
			in.CurFamily, in.CandFamily = e.prof.autoEnrollModel(curModel).family, e.prof.autoEnrollModel(candModel).family
		}
	}
	if keep, note := placement.EvaluateStickiness(in); keep {
		return decisionFromModel(e, curModel, curAlias, "sticky_keep", false, false, "", note)
	}
	return dec
}

func stickDecision(e *cascadeEvalContext, req CascadeRequest, p cascadeProfile, m lsclient.ModelInfo, alias, op string, cascaded, fb3P bool, note string) CascadeDecision {
	return applyMidLeaseStickiness(e, req, p, decisionFromModel(e, m, alias, op, cascaded, fb3P, "", note))
}

func appendFariRepEnums(prof *compiledProfile, dst []string, label, enum, alias string) []string {
	for _, repEnum := range prof.fariReplacementEnums(label, enum, alias) {
		if !slices.ContainsFunc(dst, func(s string) bool { return strings.EqualFold(s, repEnum) }) {
			dst = append(dst, repEnum)
		}
	}
	return dst
}

func pickFirstOpCandIdx(n int, eligible func(int) bool) int {
	cands := make([]cascade.F5CascadeOpCandIn, n)
	for i := 0; i < n; i++ {
		cands[i] = cascade.F5CascadeOpCandIn{OrigIdx: int64(i), Eligible: eligible(i)}
	}
	for start := 0; start < len(cands); start += 256 {
		end := min(len(cands), start+256)
		if idx, err := cascade.TryAppPickFirstOpCand(cands[start:end]); err == nil && idx >= 0 {
			return int(idx)
		}
	}
	return -1
}

func tryResolve3P(eval *cascadeEvalContext, req CascadeRequest, profile cascadeProfile, primModel lsclient.ModelInfo, primBV *cascadeBucketView) (CascadeDecision, bool, error) {
	if !profile.isAnthropic {
		return CascadeDecision{}, false, nil
	}
	in := cascade.F5Cascade3PIn{
		IsAnthropic: true, Exhausted3p: eval.is3PExhausted(), HasPrimBv: primBV != nil,
		UsesReserve: UsesVerifierReserve(req.QuotaClass, req.Role), StrictCf: req.RequireStrictCrossFamily,
		PaceEnabled: req.PaceEnvelopeEnabled, IsCriticalTier: strings.EqualFold(strings.TrimSpace(req.CostTier), CostTierCritical),
		Rolling30mBurn: f5FiniteOrZero(req.Rolling30mBurnPctPerHr),
	}
	if primBV != nil {
		in.PrimFrozen, in.PrimDisabledAll, in.PrimRecent429s = primBV.frozen, primBV.disabledAll, int64(primBV.recent429s)
		in.PrimExpired, in.PrimQuotaKnown, in.PrimQuotaPct = primBV.expired, primBV.quotaKnown, f5FiniteOrZero(primBV.quotaPct)
		in.PrimHardFloor, in.PrimFreezeFloor = f5FiniteOrZero(HardQuotaFloorPctForFamily(primBV.meta.Family)), f5FiniteOrZero(primBV.freezeFloorPct)
		in.PrimResActive, in.PrimResPct = primBV.verifierReserveActive, f5FiniteOrZero(primBV.verifierReservePct)
		if !primBV.resetAt.IsZero() {
			in.HasReset, in.WindowHours, in.HoursToReset = true, f5FiniteOrZero(placement.ResolveWindowHours(primBV.meta.Window)), f5FiniteOrZero(primBV.resetAt.Sub(eval.now).Hours())
		}
	}
	out, cErr := cascade.TryAppEval3pCascadeDecision(in)
	if cErr != nil || out.Action == "none" {
		return CascadeDecision{}, false, nil
	}
	if out.Action == "strict_err" {
		return CascadeDecision{}, false, ErrStrictCrossFamilyExhausted
	}
	primRank, op, note := eval.prof.inferCostRank(primModel.Label, profile.primaryEnum, profile.primaryAlias), "3p_google_fallback", "3P exhausted/disabled -> automatic equivalent-rank Google fallback"
	switch out.Action {
	case "fb_429":
		note = fmt.Sprintf("3P rate-limited (recent_429s=%d) -> automatic equivalent-rank Google fallback", primBV.recent429s)
	case "fb_verifier_floor":
		note = fmt.Sprintf("%s at %.1f%% <= %.1f%% 3P verifier floor -> automatic equivalent-rank Google fallback", primBV.meta.BucketID, primBV.quotaPct, primBV.freezeFloorPct)
	case "fb_reserve":
		note = fmt.Sprintf("%s at %.1f%% <= %.0f%% verifier reserve -> Google fallback", primBV.meta.BucketID, primBV.quotaPct, primBV.verifierReservePct)
	case "fb_pace_behind":
		op, note = "pace_shed", fmt.Sprintf("%s at %.1f%% < %.1f%% target pace (%.1fh to reset) -> Google fallback", primBV.meta.BucketID, primBV.quotaPct, out.TargetPace, out.HoursLeft)
	case "fb_pace_burn":
		op, note = "pace_shed", fmt.Sprintf("%s burn %.1f%%/h > 2.5x sustainable %.1f%%/h -> Google fallback", primBV.meta.BucketID, req.Rolling30mBurnPctPerHr, out.SustainablePace)
	}
	res, alias, ok := googleFallbackFor3PWithGuide(primRank, req.AvoidCheckpoints, eval.models, req.ModelsExplicit, req.Buckets, req.Congestion, req.GuideAllowed)
	if !ok {
		if strings.HasPrefix(out.Action, "fb_pace") || out.Action == "fb_reserve" {
			return CascadeDecision{}, false, nil
		}
		return CascadeDecision{}, false, fmt.Errorf("3P quota exhausted and no healthy Google fallback model available")
	}
	fbModel, found := eval.modelByEnum(res.Enum)
	if !found {
		if req.ModelsExplicit {
			if strings.HasPrefix(out.Action, "fb_pace") || out.Action == "fb_reserve" {
				return CascadeDecision{}, false, nil
			}
			return CascadeDecision{}, false, fmt.Errorf("3P quota exhausted and no healthy Google fallback model available")
		}
		fbModel = lsclient.ModelInfo{ModelEnum: res.Enum, Label: res.Label}
	}
	dec := stickDecision(eval, req, profile, fbModel, alias, op, true, true, fmt.Sprintf("%s %s (%s)", note, fbModel.Label, alias))
	if op == "pace_shed" && dec.Operator == "pace_shed" {
		dec.TelemetryReason, dec.TargetPacePct, dec.HoursToReset = "pace_shed", cmp.Or(dec.TargetPacePct, out.TargetPace), cmp.Or(dec.HoursToReset, out.HoursLeft)
	}
	return dec, true, nil
}

func resolveExternalHostCascade(models []lsclient.ModelInfo, profile string, prof *compiledProfile, req CascadeRequest, forLite bool) (dec CascadeDecision, note string, matched bool, err error) {
	codexMatch := !strings.EqualFold(profile, "cursor") && !strings.EqualFold(profile, "claude") && !strings.EqualFold(profile, "opencode") && isCodexModelCatalogWithProfile(models, prof)
	for _, h := range []struct {
		ok      bool
		fn      func([]lsclient.ModelInfo, CascadeRequest) (CascadeDecision, error)
		prefix  string
		hardErr bool
		codex   bool
	}{
		{IsClaudeModelCatalog(models, profile), resolveClaudeCascade, "Claude haiku spillover", true, false},
		{IsOpenCodeModelCatalog(models, profile), resolveOpenCodeCascade, "OpenCode lite spillover", true, false},
		{IsCursorModelCatalog(models, profile), resolveCursorCascade, "Cursor lite spillover", false, false},
		{codexMatch, resolveCodexCascade, "Codex mini/nano spillover", false, true},
	} {
		if !h.ok {
			continue
		}
		r := req
		if forLite && h.codex {
			r.ModelProfile = ""
		}
		d, e := h.fn(models, r)
		if !forLite {
			return d, "", true, e
		}
		if e != nil {
			if h.hardErr {
				return CascadeDecision{}, "", true, e
			}
			continue
		}
		rank := InferModelCostRank(d.Resolved.Label, d.Resolved.Enum, "")
		if h.prefix == "Cursor lite spillover" {
			rank = inferCursorModelRankForRef(d.Resolved.Label, d.Resolved.Enum, "")
		}
		if rank > 1 {
			note = fmt.Sprintf("%s -> %s", h.prefix, d.Resolved.Enum)
		}
		return d, note, true, nil
	}
	return CascadeDecision{}, "", false, nil
}

func tryResolveOpD(eval *cascadeEvalContext, req CascadeRequest, profile cascadeProfile, primModel lsclient.ModelInfo, primBV *cascadeBucketView) (CascadeDecision, bool) {
	prof := eval.prof
	primEntry, primKnown := prof.lookupModelInfo(primModel)
	roleDisallowed := primKnown && !req.StrictPin && !primEntry.allowsRole(req.Role)
	if (!primModel.Disabled && !roleDisallowed) || (primBV != nil && (eval.isBucketFrozenForFloor(primBV, profile.hardFloorPct) || isBucketRateLimited429(primBV))) {
		return CascadeDecision{}, false
	}
	primWeight, enumU := prof.modelWTUWeight(primModel.Label, primModel.ModelEnum, ""), strings.ToUpper(strings.TrimSpace(primModel.ModelEnum))
	if primKnown {
		enumU = strings.ToUpper(primEntry.enum)
	}
	pickSub := func(list []string, checkWeight, overflowOnly bool) (lsclient.ModelInfo, bool) {
		idx := pickFirstOpCandIdx(len(list), func(i int) bool {
			cand, ok := eval.modelByEnum(list[i])
			if !ok || cand.Disabled || (checkWeight && prof.modelWTUWeight(cand.Label, cand.ModelEnum, "") > primWeight) {
				return false
			}
			floor := profile.hardFloorPct
			if !checkWeight {
				floor = eval.hardFloorForModel(cand)
			}
			if !eval.isModelAvailableForQuotaClass(cand, req.QuotaClass, req.Role, floor, false, overflowOnly) {
				return false
			}
			se, sKnown := prof.lookupModelInfo(cand)
			return !sKnown || se.allowsRole(req.Role)
		})
		if idx < 0 {
			return lsclient.ModelInfo{}, false
		}
		m, _ := eval.modelByEnum(list[idx])
		return m, true
	}
	subs := appendFariRepEnums(prof, slices.Clone(prof.opDSubMap[enumU]), primModel.Label, primModel.ModelEnum, profile.primaryAlias)
	if sub, ok := pickSub(subs, true, false); ok {
		alias, pfx := prof.canonicalAliasForModel(sub), "Op D disabled substitution"
		if roleDisallowed && !primModel.Disabled {
			pfx = "Op D role-ineligible substitution"
		}
		return stickDecision(eval, req, profile, sub, alias, "op_d", true, false, fmt.Sprintf("%s: %s -> %s (%s)", pfx, primModel.Label, sub.Label, alias)), true
	}
	primCP := prof.inferCheckpoint(primModel.Label, primModel.ModelEnum, "")
	allPrimDis := (prof.primaryAnthCheckpoint != "" && strings.EqualFold(primCP, prof.primaryAnthCheckpoint) && allPrimaryAnthropicDisabled(eval)) ||
		(primCP != "" && primCP != "other" && allCheckpointModelsDisabled(eval, primCP))
	ver := UsesVerifierReserve(req.QuotaClass, req.Role)
	if allPrimDis && (primBV == nil || (ver && !primBV.frozen) || (!ver && !primBV.verifierReserveActive && (!primBV.quotaKnown || primBV.quotaPct > VerifierReservePct()))) {
		fbs := appendFariRepEnums(prof, slices.Clone(prof.outageFBMap[enumU]), primModel.Label, primModel.ModelEnum, profile.primaryAlias)
		if len(fbs) == 0 {
			if defAnth := prof.resolveRefEnum(prof.cascadeProfileSpec("anthropic-verifier").DefaultPrimary); defAnth != "" {
				fbs = prof.outageFBMap[strings.ToUpper(defAnth)]
			}
		}
		if fb, ok := pickSub(fbs, false, !ver); ok {
			alias := prof.canonicalAliasForModel(fb)
			return stickDecision(eval, req, profile, fb, alias, "op_d", true, false, fmt.Sprintf("Op D full primary-3P outage fallback -> %s (%s)", fb.Label, alias)), true
		}
	}
	return CascadeDecision{}, false
}

func tryResolveOpA(eval *cascadeEvalContext, req CascadeRequest, profile cascadeProfile, primModel lsclient.ModelInfo, primFound bool, primBV *cascadeBucketView) (CascadeDecision, bool) {
	reason, visited := "quota/availability spillover", map[string]bool{}
	if primFound && primBV != nil {
		visited[primBV.meta.BucketID] = true
	}
	if primFound && primModel.Disabled {
		reason = primModel.Label + " disabled"
	} else if isBucketRateLimited429(primBV) {
		reason = fmt.Sprintf("%s hit %d recent 429s", primBV.meta.BucketID, primBV.recent429s)
	} else if primBV != nil && primBV.quotaKnown {
		reason = fmt.Sprintf("%s at %.1f%% <= %.0f%% floor", primBV.meta.BucketID, primBV.quotaPct, profile.hardFloorPct)
	}
	idx := pickFirstOpCandIdx(len(profile.opARungs), func(i int) bool {
		rung := profile.opARungs[i]
		m, ok := eval.modelByEnum(rung.enum)
		if !ok || m.Disabled || strings.EqualFold(rung.enum, profile.primaryEnum) {
			return false
		}
		if bv := eval.bucketOfModel(m); bv != nil {
			if visited[bv.meta.BucketID] {
				return false
			}
			visited[bv.meta.BucketID] = true
		}
		return eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, eval.hardFloorForModel(m), false, rung.overflowOnly)
	})
	if idx < 0 {
		return CascadeDecision{}, false
	}
	rung := profile.opARungs[idx]
	m, _ := eval.modelByEnum(rung.enum)
	return stickDecision(eval, req, profile, m, rung.alias, "op_a", true, false, fmt.Sprintf("Op A cross-bucket spillover (%s) -> %s (%s)", reason, m.Label, rung.alias)), true
}

// ResolveModelWithCascadeFromModels runs the pure unified Op D / Op A / Op B / Op C /
// Headroom x TTR / mid-lease stickiness cascade pipeline against models.
func ResolveModelWithCascadeFromModels(models []lsclient.ModelInfo, req CascadeRequest) (CascadeDecision, error) {
	models = applyGuideFilterToModels(models, req.GuideAllowed)
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), bucketsModelProfile(req.Buckets))
	req.ModelProfile = nonEmpty(req.ModelProfile, effProfile)
	eval, requestedTrim := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, req.Now, effProfile), strings.TrimSpace(req.Requested)
	prof := eval.prof
	isAuto, effectiveTier := placement.ParseAutoRequest(requestedTrim, req.CostTier, req.IsAuto)
	quota := resolveMemberQuota(req.QuotaClass, req.Role)
	var startComp TaskStartComplexity
	hasExplicitTaskSignals := len(req.OwnedPaths) >= 3 || countDistinctPathDirs(req.OwnedPaths) >= 2 ||
		req.GraphDifficultyPrior >= 1 || req.DownstreamCount >= DefaultPlanLintCutVertexMinDownstream ||
		strings.TrimSpace(req.TaskPurpose) != "" || strings.TrimSpace(req.TaskAcceptance) != ""
	if !(quota.ZeroTokenExec && isAuto) && !req.MidTaskTaper && !quota.UsesReserve && !strings.EqualFold(strings.TrimSpace(req.Role), "orchestrator") {
		startComp = AssessTaskStartComplexity(TaskStartComplexityInput{
			CostTier: effectiveTier, Role: req.Role, Purpose: req.TaskPurpose, AcceptanceCriteria: req.TaskAcceptance,
			OwnedPaths: req.OwnedPaths, ReadPaths: req.ReadPaths, GraphDifficultyPrior: req.GraphDifficultyPrior, DownstreamCount: req.DownstreamCount,
		})
	}
	prepOut, _ := cascade.TryAppEvalCascadePrep(
		quota.ZeroTokenExec, isAuto, requestedTrim == "", req.StrictPin, req.ExplicitConcreteModel, req.AllowSpillover, quota.UsesReserve,
		f5LowUTF8(NormalizeCostTier(nonEmpty(req.DeclaredCostTier, req.CostTier)), 32), f5LowUTF8(effectiveTier, 32), int64(CostTierRank(effectiveTier)),
		hasExplicitTaskSignals, startComp.HasStrongComplexitySignals, f5LowUTF8(startComp.EffectiveCostTier, 32), int64(CostTierRank(startComp.EffectiveCostTier)),
		startComp.ForceRank3, req.MidTaskTaper, req.NoWidthDowngrade, req.CallBalanceEnabled, false, false, 0, 0, 0,
	)
	if prepOut.ZeroTokenBypass {
		return CascadeDecision{Operator: "zero_token", TelemetryReason: "zero_token", BucketPct: -1, Note: "quota_class=zero_token: executable agent bypasses LLM model cascade"}, nil
	}
	if req.ModelsExplicit && len(models) == 0 {
		return CascadeDecision{}, fmt.Errorf("%w: no eligible live model in explicit catalog for %q", errNoGuideModel, req.Requested)
	}
	origDeclaredTier, origHardPinned := prepOut.OrigDeclaredTier, prepOut.OrigHardPinned
	origNoWidthDowngrade := req.NoWidthDowngrade
	effectiveTier, req.NoWidthDowngrade = prepOut.EffTier, prepOut.SetNoWidthDowngrade
	if len(req.OwnedPaths) > 0 && hasExplicitTaskSignals && !req.MidTaskTaper && !quota.ZeroTokenExec && !quota.UsesReserve && !strings.EqualFold(strings.TrimSpace(req.Role), "orchestrator") {
		diff := AssessTaskDifficulty(TaskDifficultyInput{
			OwnedPaths:            req.OwnedPaths,
			ReadPaths:             req.ReadPaths,
			ReadOnly:              req.ReadOnly,
			DistinctSubreposCount: req.DistinctPkgs,
			DepFanOut:             req.DownstreamCount,
			GraphDifficultyPrior:  req.GraphDifficultyPrior,
		})
		if !req.StrictPin && !origHardPinned && !prepOut.UseStrictPin {
			effNorm := NormalizeCostTier(effectiveTier)
			floorRank := CostTierRank(effNorm)
			if sRank := CostTierRank(NormalizeCostTier(startComp.EffectiveCostTier)); sRank > floorRank {
				floorRank = sRank
			}
			if dRank := CostTierRank(NormalizeCostTier(origDeclaredTier)); dRank > floorRank {
				floorRank = dRank
			}
			candidateTier := ""
			if !startComp.HasStrongComplexitySignals && diff.Confidence >= 0.65 {
				if t := NormalizeCostTier(diff.Tier); CostTierRank(t) > CostTierRank(effNorm) {
					candidateTier = t
				}
			} else if effNorm == CostTierStandard && diff.DifficultyScore >= 70 && diff.Confidence >= 0.70 {
				candidateTier = CostTierComplex
			}
			if candidateTier != "" && CostTierRank(candidateTier) >= floorRank && CostTierRank(candidateTier) > CostTierRank(effNorm) {
				effectiveTier = candidateTier
				if CostTierRank(effectiveTier) >= 3 {
					req.NoWidthDowngrade = true
				}
			}
		}
	}
	if (prepOut.UseCompTier || CostTierRank(effectiveTier) > CostTierRank(req.CostTier)) && (strings.TrimSpace(req.CostTier) == "" || CostTierRank(effectiveTier) > CostTierRank(req.CostTier)) {
		req.CostTier = effectiveTier
	}
	if dec, _, ok, cErr := resolveExternalHostCascade(models, effProfile, prof, req, false); ok {
		return dec, cErr
	}
	var reqEnum, primLabel string
	_ = reqEnum
	if prepOut.UseStrictPin && placement.ShouldUseStrictPin(requestedTrim, isAuto, req.StrictPin, req.AllowSpillover) {
		if m, alias, ok := matchModelInCatalogWithProfile(models, requestedTrim, prof); ok {
			if m.Disabled || !guidePermits(req.GuideAllowed, m.ModelEnum, m.Label, alias) {
				return CascadeDecision{}, fmt.Errorf("%w: pinned model %q is disabled or ineligible", errNoGuideModel, requestedTrim)
			}
			warn := ""
			if bv := eval.bucketOfModel(m); !quota.UsesReserve && bv != nil && bv.verifierReserveActive {
				warn = fmt.Sprintf("explicit worker pin %s targets %s at %.1f%% (<= %.0f%% verifier reserve)", alias, bv.meta.BucketID, bv.quotaPct, bv.verifierReservePct)
			}
			return decisionFromModel(eval, m, alias, "pinned", false, false, warn, ""), nil
		}
		if !req.ModelsExplicit {
			if e, ok := prof.lookup(requestedTrim); ok && guidePermits(req.GuideAllowed, e.enum, e.label, e.alias) {
				return decisionFromModel(eval, lsclient.ModelInfo{ModelEnum: e.enum, Label: e.label}, e.alias, "pinned", false, false, "", ""), nil
			}
		}
		return CascadeDecision{}, fmt.Errorf("model %q not found in live catalog", requestedTrim)
	}
	profile := resolveCascadeProfile(req, eval, isAuto, effectiveTier)
	primModel, primFound := eval.modelByEnum(profile.primaryEnum)
	var primBV *cascadeBucketView
	if primFound {
		primBV, primLabel = eval.bucketOfModel(primModel), primModel.Label
	}
	_ = primLabel
	if dec, ok, cErr := tryResolve3P(eval, req, profile, primModel, primBV); cErr != nil || ok {
		return dec, cErr
	}
	if primFound {
		if dec, ok := tryResolveOpD(eval, req, profile, primModel, primBV); ok {
			return dec, nil
		}
	}
	primHardUnavail := !primFound || primModel.Disabled || (primBV != nil && (eval.isBucketFrozenForFloor(primBV, profile.hardFloorPct) || isBucketRateLimited429(primBV)))
	if primHardUnavail && !profile.isAnthropic {
		if dec, ok := tryResolveOpA(eval, req, profile, primModel, primFound, primBV); ok {
			return dec, nil
		}
	}
	if !primFound {
		if !req.ModelsExplicit {
			if e, ok := prof.lookup(profile.primaryEnum); ok && guidePermits(req.GuideAllowed, e.enum, e.label, profile.primaryAlias) {
				return decisionFromModel(eval, lsclient.ModelInfo{ModelEnum: e.enum, Label: e.label}, profile.primaryAlias, "primary", false, false, "", ""), nil
			}
		}
		return CascadeDecision{}, fmt.Errorf("no eligible live model found for %q", req.Requested)
	}
	var primOffload cascade.F5CascadeOffloadOut
	primDegraded := req.Congestion.IsDegraded(primModel.ModelEnum, primModel.Label) || req.Congestion.Penalty(primModel.ModelEnum, primModel.Label) > 0 || (primBV != nil && primBV.recent429s > 0)
	wtuOffPct, critOffPct, opBFloor := WTUSoftOffloadPct(), CriticalOffloadPct(), WTUOpBFloorPct()
	if primBV != nil {
		primOffload, _ = cascade.TryAppEvalCascadeOffloads(
			primModel.Disabled, primHardUnavail, true, primBV.expired, primBV.quotaKnown, f5FiniteOrZero(primBV.quotaPct),
			!primBV.resetAt.IsZero() && primBV.resetAt.Sub(eval.now) <= DefaultExpiringPrimaryProtectHours*time.Hour,
			wtuOffPct, critOffPct, opBFloor, f5FiniteOrZero(max(profile.hardFloorPct, HardQuotaFloorPctForFamily(primBV.meta.Family))),
			profile.name == "complex-deep", profile.name == "critical",
			prof.isWTUOffloadBucket(primBV.meta.BucketID) || (strings.EqualFold(primBV.meta.Family, "google") && strings.EqualFold(primBV.meta.Unit, "WTU")),
			strings.EqualFold(primBV.meta.Unit, "WTU"), prof.isProNextBucket(primBV.meta.BucketID), prof.isOrchestratorModel(profile.primaryEnum),
			int64(prof.inferCostRank(primModel.Label, primModel.ModelEnum, profile.primaryAlias)), int64(req.EstCtxTokens), int64(DefaultWTUOffloadCtxTokens), primDegraded,
		)
	}
	if primOffload.WtuOffload {
		reason := fmt.Sprintf("est_ctx_tokens %d >= %d", req.EstCtxTokens, DefaultWTUOffloadCtxTokens)
		if primOffload.WtuQuotaLow {
			reason = fmt.Sprintf("%s at %.1f%% <= %.0f%% soft offload", primBV.meta.BucketID, primBV.quotaPct, wtuOffPct)
		}
		if best, alias, ok := selectBestFlashTrustPair(eval, req, prof.wtuOffloadRungs, true); ok {
			return stickDecision(eval, req, profile, best, alias, "wtu_soft_offload", true, false, fmt.Sprintf("WTU soft-offload (%s) -> %s (%s)", reason, best.Label, alias)), nil
		}
	}
	if primOffload.CritOffload {
		if best, alias, ok := selectBestFlashTrustPair(eval, req, prof.flashTrustRungs, true); ok {
			return stickDecision(eval, req, profile, best, alias, "orchestrator_offload", true, false, fmt.Sprintf("Critical offload (%s at %.1f%% <= %.0f%%) -> %s (%s)", primBV.meta.BucketID, primBV.quotaPct, critOffPct, best.Label, alias)), nil
		}
	}
	if primOffload.OpBThrottle {
		primWeight, enumU := prof.modelWTUWeight(primModel.Label, primModel.ModelEnum, ""), strings.ToUpper(strings.TrimSpace(primModel.ModelEnum))
		if e, ok := prof.lookupModelInfo(primModel); ok {
			enumU = strings.ToUpper(e.enum)
		}
		chain := prof.opBChainMap[enumU]
		if idx := pickFirstOpCandIdx(len(chain), func(i int) bool {
			cand, ok := eval.modelByEnum(chain[i])
			return ok && !cand.Disabled && prof.modelWTUWeight(cand.Label, cand.ModelEnum, "") <= primWeight
		}); idx >= 0 {
			cand, _ := eval.modelByEnum(chain[idx])
			alias := prof.canonicalAliasForModel(cand)
			return stickDecision(eval, req, profile, cand, alias, "op_b", true, false, fmt.Sprintf("Op B WTU soft throttle (%s at %.1f%% <= %.0f%%) -> %s (%s)", primBV.meta.BucketID, primBV.quotaPct, opBFloor, cand.Label, alias)), nil
		}
	}
	if req.Congestion.Available && !req.Congestion.Stale && req.Congestion.IsDegraded(primModel.ModelEnum, primModel.Label) {
		if dec, ok := tryResolveOpC(eval, req, profile, primModel); ok {
			return dec, nil
		}
	}
	if profile.scoreEligible && !prepOut.SkipScoreExplicitVerifier && primBV != nil && !primBV.expired && primBV.quotaKnown && !primOffload.ExpiringProtect {
		if dec, ok := tryResolveStep7Score(eval, prof, req, profile, primModel, primBV, quota, isAuto, requestedTrim, effectiveTier, origDeclaredTier, origNoWidthDowngrade, origHardPinned, startComp, prepOut.HasExplicitSignals, primDegraded); ok {
			return dec, nil
		}
	}
	dec := stickDecision(eval, req, profile, primModel, profile.primaryAlias, "primary", false, false, "")
	if dec.Operator != "sticky_keep" && (primModel.Disabled || !guidePermits(req.GuideAllowed, primModel.ModelEnum, primModel.Label, profile.primaryAlias)) {
		return CascadeDecision{}, fmt.Errorf("%w: primary model %q is disabled or ineligible", errNoGuideModel, primModel.ModelEnum)
	}
	return dec, nil
}

func tryResolveOpC(eval *cascadeEvalContext, req CascadeRequest, profile cascadeProfile, primModel lsclient.ModelInfo) (CascadeDecision, bool) {
	primWeight := eval.prof.modelWTUWeight(primModel.Label, primModel.ModelEnum, "")
	idx := pickFirstOpCandIdx(len(profile.opCRungs), func(i int) bool {
		rung := profile.opCRungs[i]
		cand, ok := eval.modelByEnum(rung.enum)
		if !ok || strings.EqualFold(rung.enum, primModel.ModelEnum) ||
			!eval.isModelAvailableForQuotaClass(cand, req.QuotaClass, req.Role, eval.hardFloorForModel(cand), true, rung.overflowOnly) {
			return false
		}
		candBV := eval.bucketOfModel(cand)
		if eval.prof.modelWTUWeight(cand.Label, cand.ModelEnum, "") > primWeight && candBV != nil && !candBV.expired && candBV.quotaKnown && candBV.quotaPct <= DefaultUpWeight3PFloorPct {
			return false
		}
		p, pok := req.Congestion.Lookup(cand.ModelEnum, cand.Label)
		return !(pok && p.DegradedArmShare >= DegradedArmShareThreshold) && req.Congestion.PoolOverlap(primModel.ModelEnum, primModel.Label, cand.ModelEnum, cand.Label) < PoolOverlapThreshold
	})
	if idx < 0 {
		return CascadeDecision{}, false
	}
	rung := profile.opCRungs[idx]
	cand, _ := eval.modelByEnum(rung.enum)
	return stickDecision(eval, req, profile, cand, rung.alias, "op_c", true, false, fmt.Sprintf("Op C congestion reroute (%s degraded) -> %s (%s)", primModel.Label, cand.Label, rung.alias)), true
}

func tryResolveStep7Score(eval *cascadeEvalContext, prof *compiledProfile, req CascadeRequest, profile cascadeProfile, primModel lsclient.ModelInfo, primBV *cascadeBucketView, quota DecideMemberQuotaResult, isAuto bool, requestedTrim, effectiveTier, origDeclaredTier string, origNoWidthDowngrade, origHardPinned bool, startComp TaskStartComplexity, hasExplicitSignals, primDegraded bool) (CascadeDecision, bool) {
	primIsNext, primIsProNext := prof.isNextModelBucket(primBV.meta.BucketID), prof.isProNextBucket(primBV.meta.BucketID)
	bestWinScore, primRank := scoreCascadeCandidate(eval, primModel, 0, req, 0, primBV.meta.BucketID), prof.inferCostRank(primModel.Label, primModel.ModelEnum, profile.primaryAlias)
	leadMargin, softFloor := NextLeadMarginPct(), resources.SoftQuotaFloorPctForFamily(primBV.meta.Family)
	step7Prep, _ := cascade.TryAppEvalCascadePrep(
		quota.ZeroTokenExec, isAuto, requestedTrim == "", req.StrictPin, req.ExplicitConcreteModel, req.AllowSpillover, quota.UsesReserve,
		f5LowUTF8(origDeclaredTier, 32), f5LowUTF8(effectiveTier, 32), int64(CostTierRank(effectiveTier)),
		hasExplicitSignals, startComp.HasStrongComplexitySignals, f5LowUTF8(startComp.EffectiveCostTier, 32), int64(CostTierRank(startComp.EffectiveCostTier)),
		startComp.ForceRank3, req.MidTaskTaper, req.NoWidthDowngrade, req.CallBalanceEnabled,
		primDegraded, primBV.quotaKnown, f5FiniteOrZero(primBV.quotaPct), f5FiniteOrZero(ComplexDemoteFloorPct()), int64(primRank),
	)
	p2Cfg, p2Arm := loadPhase2WindowPolicyConfig(), strings.TrimSpace(req.Phase2Arm)
	if p2Cfg.Mode == placement.Phase2WindowModeCanary && p2Cfg.CanaryPct > 0 && p2Arm == "" {
		p2Arm = p2Cfg.AssignArm(req.SwarmID, req.TaskName).Arm
	}
	cands, e1Reasons := make([]cascade.F5Step7CandIn, 0, max(0, len(profile.opARungs)-1)), make(map[int]string)
	seenBuckets, sameSkipped := map[string]bool{primBV.meta.BucketID: true}, 0
	for idx := 1; idx < len(profile.opARungs); idx++ {
		rung := profile.opARungs[idx]
		cand, ok := eval.modelByEnum(rung.enum)
		candBV, candBid := eval.bucketOfModel(cand), ""
		if ok && candBV != nil {
			candBid = candBV.meta.BucketID
		}
		cIn := cascade.F5Step7CandIn{OrigIdx: int64(idx), BucketId: f5ClampUTF8(candBid, 128), SameAsPrimModel: strings.EqualFold(rung.enum, primModel.ModelEnum), SameAsPrimBucket: candBV != nil && strings.EqualFold(candBid, primBV.meta.BucketID), Disabled: !ok || cand.Disabled, OverflowOnly: rung.overflowOnly}
		if rung.overflowOnly || cIn.SameAsPrimModel || cIn.Disabled || candBid == "" || seenBuckets[candBid] {
			if cIn.SameAsPrimBucket {
				sameSkipped++
			}
			cands = append(cands, cIn)
			continue
		}
		seenBuckets[candBid] = true
		cIn.IsGoogle, cIn.Degraded = strings.EqualFold(candBV.meta.Family, "google"), req.Congestion.IsDegraded(cand.ModelEnum, cand.Label)
		if cIn.IsGoogle && !cIn.Degraded {
			candRank, candIsFlashNext, candIsNext, candIsSec := prof.inferCostRank(cand.Label, cand.ModelEnum, rung.alias), prof.isFlashNextBucket(candBid), prof.isNextModelBucket(candBid), prof.isSecondaryGoogleBucket(candBid)
			var e1Dec placement.E1ReliefDecision
			if primIsProNext && candIsFlashNext {
				e1Dec = evaluatePhase2E1CascadeGrant(eval, req, p2Cfg, p2Arm, origDeclaredTier, origNoWidthDowngrade, origHardPinned, startComp, primModel, primBV, cand, candBV, primRank)
			}
			candFloor, candRequireSoft, effNWD := HardQuotaFloorPctForFamily(candBV.meta.Family), !candIsNext && !candIsSec, req.NoWidthDowngrade
			if candIsSec {
				candFloor = max(candFloor, DefaultSecondaryScoreFloorPct)
			}
			if e1Dec.Granted {
				effNWD, e1Reasons[idx] = false, e1Dec.Reason
			}
			cIn.CandRank, cIn.E1Granted, cIn.Available = int64(candRank), e1Dec.Granted, eval.isModelAvailableForQuotaClass(cand, req.QuotaClass, req.Role, candFloor, candRequireSoft, false)
			cIn.AllowStep7 = placement.AllowStep7Candidate(placement.Step7GuardInput{
				PrimIsNext: primIsNext, PrimIsProNext: primIsProNext, PrimDegraded: primDegraded, PrimQuotaKnown: primBV.quotaKnown, PrimQuotaPct: primBV.quotaPct, PrimResetAt: primBV.resetAt, PrimRank: primRank,
				CandIsSecondary: candIsSec, CandIsFlashNext: candIsFlashNext, CandQuotaKnown: candBV.quotaKnown, CandQuotaPct: candBV.quotaPct, CandResetAt: candBV.resetAt, CandRank: candRank,
				LeadMarginPct: leadMargin, SoftFloorPct: softFloor, NoWidthDowngrade: effNWD, Phase2E1FlashSurplusGrant: e1Dec.Granted, Now: eval.now,
			})
			if (!step7Prep.PreserveComplexRank3 || candRank == 0 || candRank >= 3 || e1Dec.Granted) && cIn.Available && cIn.AllowStep7 {
				cIn.Score = f5FiniteOrZero(scoreCascadeCandidate(eval, cand, max(1, idx-sameSkipped), req, 0, primBV.meta.BucketID))
			}
		}
		cands = append(cands, cIn)
	}
	e1WinnerIdx, bestIdx := -1, -1
	for start := 0; start < len(cands); start += 128 {
		chunk := cands[start:min(len(cands), start+128)]
		out, err := cascade.TryAppEvalStep7Candidates(f5ClampUTF8(primBV.meta.BucketID, 128), step7Prep.PreserveComplexRank3, f5FiniteOrZero(bestWinScore), chunk)
		if err != nil || out.ErrCode != 0 {
			break
		}
		if out.WinnerMode == "e1" && out.WinnerIdx > 0 && e1WinnerIdx < 0 {
			e1WinnerIdx = int(out.WinnerIdx)
			break
		}
		if out.WinnerMode == "score" && int(out.WinnerIdx) > 0 {
			wi := int(out.WinnerIdx)
			for _, ci := range chunk {
				if int(ci.OrigIdx) == wi && ci.Score > bestWinScore {
					bestWinScore, bestIdx = ci.Score, wi
				}
			}
		}
	}
	for _, w := range []struct {
		idx     int
		op, msg string
	}{
		{e1WinnerIdx, "phase2_e1_flash_surplus", "Phase 2 E1 Flash Next surplus relief promoted %s (%s) over %s (%s)"},
		{bestIdx, "score", "Headroom x TTR scoring promoted %s (%s) over %s"},
	} {
		if w.idx > 0 {
			rung := profile.opARungs[w.idx]
			m, _ := eval.modelByEnum(rung.enum)
			note := fmt.Sprintf(w.msg, m.Label, rung.alias, primModel.Label)
			if w.op == "phase2_e1_flash_surplus" {
				note = fmt.Sprintf(w.msg, m.Label, rung.alias, primModel.Label, e1Reasons[w.idx])
			}
			return stickDecision(eval, req, profile, m, rung.alias, w.op, true, false, note), true
		}
	}
	return CascadeDecision{}, false
}

func allPrimaryAnthropicDisabled(e *cascadeEvalContext) bool {
	return e != nil && e.prof != nil && len(e.prof.anthVerifierLadder) > 0 && !slices.ContainsFunc(e.prof.anthVerifierLadder, func(st anthVerifierStep) bool {
		m, ok := e.modelByEnum(st.enum)
		return ok && !m.Disabled
	})
}

func allCheckpointModelsDisabled(e *cascadeEvalContext, cp string) bool {
	if e == nil || e.prof == nil || strings.TrimSpace(cp) == "" {
		return false
	}
	foundAny := false
	for _, s := range e.prof.models {
		if m, ok := e.modelByEnum(specEnum(s)); ok && strings.EqualFold(strings.TrimSpace(s.Checkpoint), cp) {
			if !m.Disabled {
				return false
			}
			foundAny = true
		}
	}
	return foundAny
}

func fetchBucketCatalog(ctx context.Context, ls lsclient.API, buckets *BucketQuotaController, profile string) ([]lsclient.ModelInfo, bool) {
	seq := buckets.BeginObservation()
	models, err := ls.GetModels(ctx)
	if buckets != nil && seq < buckets.LastObservationSeq() {
		return buckets.ModelsSnapshot(), true
	}
	if err != nil || len(models) == 0 {
		return nil, false
	}
	if buckets != nil {
		if profile != "" && buckets.ModelProfile() == "" {
			buckets.SetModelProfile(profile)
		}
		if !buckets.UpdateFromModelsSeq(seq, models) {
			return buckets.ModelsSnapshot(), true
		}
	}
	return models, false
}

// ResolveModelWithCascade resolves a model request through the unified cascade
// pipeline using the live Language Server catalog.
func ResolveModelWithCascade(ctx context.Context, ls lsclient.API, req CascadeRequest) (CascadeDecision, error) {
	if strings.TrimSpace(req.ModelProfile) == "" {
		req.ModelProfile = nonEmpty(driverModelProfile(ls), bucketsModelProfile(req.Buckets))
	}
	if ls != nil {
		models, superseded := fetchBucketCatalog(ctx, ls, req.Buckets, req.ModelProfile)
		if len(models) > 0 {
			return ResolveModelWithCascadeFromModels(models, req)
		}
		if superseded {
			return CascadeDecision{}, fmt.Errorf("model catalog invalidated during refresh")
		}
		if req.ModelsExplicit {
			return CascadeDecision{}, fmt.Errorf("%w: live catalog is empty for %q", errNoGuideModel, req.Requested)
		}
		target := strings.TrimSpace(req.Requested)
		if isAuto, tier := placement.ParseAutoRequest(target, req.CostTier, false); isAuto {
			target = resolveAutoModel(req.Role, req.WorkerWidth, 0, tier)
			if extIdx, xErr := cascade.TryAppResolveExternalAutoIdx(f5LowUTF8(req.ModelProfile, 32), f5LowUTF8(tier, 32)); xErr == nil && extIdx >= 0 {
				if ladder := map[string][]string{"claude": DefaultClaudeEscalationLadder, "opencode": DefaultOpenCodeEscalationLadder, "cursor": DefaultCursorEscalationLadder}[strings.ToLower(strings.TrimSpace(req.ModelProfile))]; int(extIdx) < len(ladder) {
					target = ladder[extIdx]
				}
			}
		}
		res, rErr := ls.ResolveModel(ctx, target)
		if rErr != nil {
			return CascadeDecision{}, rErr
		}
		resAlias := canonicalAliasForEnum(res.Enum)
		if !guidePermits(req.GuideAllowed, res.Enum, res.Label, resAlias) {
			return CascadeDecision{}, fmt.Errorf("%w: fallback_rpc model %q is ineligible", errNoGuideModel, res.Enum)
		}
		return decisionFromModel(nil, lsclient.ModelInfo{ModelEnum: res.Enum, Label: res.Label}, resAlias, "fallback_rpc", false, false, res.Warning, ""), nil
	}
	if req.ModelsExplicit {
		return ResolveModelWithCascadeFromModels(nil, req)
	}
	if req.Buckets != nil {
		if snap := req.Buckets.ModelsSnapshot(); len(snap) > 0 {
			return ResolveModelWithCascadeFromModels(snap, req)
		}
	}
	return ResolveModelWithCascadeFromModels(nil, req)
}
