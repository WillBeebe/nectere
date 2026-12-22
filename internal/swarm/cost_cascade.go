package swarm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
	"github.com/WillBeebe/nectere/v2/internal/swarm/resources"
)

// ============================================================================
// Unified Multi-Bucket Cascade Resolver (Op A/B/C/D + 3P Fallback + Annealing)
// ============================================================================

type CascadeRequest struct {
	Requested                string
	Role                     string
	QuotaClass               string
	CostTier                 string
	DeclaredCostTier         string
	ModelProfile             string
	SwarmID                  string
	TaskName                 string
	StartV2Profile           string
	Phase2Mode               string
	Phase2ExperimentID       string
	Phase2Arm                string
	AvoidCheckpoints         []string
	OwnedPaths               []string
	ReadPaths                []string
	WorkClassStats           []placement.WorkClassStats
	TaskPurpose              string
	TaskAcceptance           string
	CurrentEnum              string
	CurrentLabel             string
	Buckets                  *BucketQuotaController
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
	Phase2E1TreatmentGranted bool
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
		now = time.Now()
		if bc != nil {
			now = bc.now()
		}
	}
	prof := currentCompiledProfile()
	agg := aggregateModelBucketsWithProfile(models, now, prof, profile)
	byEnum := make(map[string]lsclient.ModelInfo, len(models))
	byLabel := make(map[string]lsclient.ModelInfo, len(models))
	byAliasHint := make(map[string]lsclient.ModelInfo, len(models))
	for _, m := range models {
		if enum := strings.TrimSpace(m.ModelEnum); enum != "" {
			byEnum[strings.ToUpper(enum)] = m
		}
		if lbl := strings.ToLower(strings.TrimSpace(m.Label)); lbl != "" {
			if _, exists := byLabel[lbl]; !exists {
				byLabel[lbl] = m
			}
		}
		for _, h := range m.AliasHints {
			if hl := strings.ToLower(strings.TrimSpace(h)); hl != "" {
				if _, exists := byAliasHint[hl]; !exists {
					byAliasHint[hl] = m
				}
			}
		}
	}
	if bc != nil {
		for bid, bv := range agg.byBucket {
			bv.recent429s = bc.Recent429Count(bid)
		}
	}
	return &cascadeEvalContext{
		prof: prof, models: models, byEnum: byEnum, byLabel: byLabel, byAliasHint: byAliasHint,
		bucketMeta: agg.metaMap, buckets: agg.byBucket,
		now: now, cong: cong, live3PCount: agg.live3PCount, has3PCatalog: agg.has3PCatalog,
	}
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
	if m.Disabled {
		return false
	}
	bv := e.bucketOfModel(m)
	if bv == nil {
		return true
	}
	if e.isBucketFrozenForFloor(bv, floorPct) || isBucketRateLimited429(bv) {
		return false
	}
	if requireAboveSoft && !bv.expired && bv.quotaKnown && bv.quotaPct <= resources.SoftQuotaFloorPctForFamily(bv.meta.Family) {
		return false
	}
	if !UsesVerifierReserve(quotaClass, role) && (bv.verifierReserveActive || (overflowOnly && !bv.expired && bv.quotaKnown && bv.quotaPct <= VerifierReservePct())) {
		return false
	}
	return true
}

func matchModelInCatalog(models []lsclient.ModelInfo, query string) (lsclient.ModelInfo, string, bool) {
	return matchModelInCatalogWithProfile(models, query, currentCompiledProfile())
}

func matchModelInCatalogWithProfile(models []lsclient.ModelInfo, query string, prof *compiledProfile) (lsclient.ModelInfo, string, bool) {
	q := strings.TrimSpace(query)
	if q == "" {
		return lsclient.ModelInfo{}, "", false
	}
	if entry, ok := prof.lookup(q); ok {
		for _, m := range models {
			if strings.EqualFold(strings.TrimSpace(m.ModelEnum), entry.enum) {
				return m, prof.canonicalAliasForModel(m), true
			}
		}
		for _, m := range models {
			if strings.EqualFold(strings.TrimSpace(m.Label), entry.label) ||
				slices.ContainsFunc(m.AliasHints, func(h string) bool { return strings.EqualFold(strings.TrimSpace(h), entry.alias) }) {
				return m, entry.alias, true
			}
		}
	}
	qLow := strings.ToLower(q)
	for _, pred := range []func(lsclient.ModelInfo) bool{
		func(m lsclient.ModelInfo) bool { return strings.EqualFold(strings.TrimSpace(m.ModelEnum), q) },
		func(m lsclient.ModelInfo) bool { return strings.EqualFold(strings.TrimSpace(m.Label), q) },
		func(m lsclient.ModelInfo) bool {
			return slices.ContainsFunc(m.AliasHints, func(h string) bool { return strings.EqualFold(strings.TrimSpace(h), qLow) })
		},
		func(m lsclient.ModelInfo) bool { return strings.Contains(strings.ToLower(m.Label), qLow) },
	} {
		for _, m := range models {
			if pred(m) {
				return m, prof.canonicalAliasForModel(m), true
			}
		}
	}
	return lsclient.ModelInfo{}, "", false
}

func decisionFromModel(e *cascadeEvalContext, m lsclient.ModelInfo, alias, operator string, cascaded, fallbackFrom3P bool, warning, note string) CascadeDecision {
	var prof *compiledProfile
	if e != nil && e.prof != nil {
		prof = e.prof
	} else {
		prof = currentCompiledProfile()
	}
	alias = nonEmpty(alias, prof.canonicalAliasForModel(m))
	enrolled := prof.autoEnrollModel(m)
	bid := ""
	if e != nil {
		bid = e.bucketMeta[strings.TrimSpace(m.ModelEnum)].BucketID
	}
	if bid == "" {
		bid = staticOrUnmappedBucketID(prof, m.ModelEnum, m.Label, enrolled.family)
	}
	wtuWeight := prof.modelWTUWeight(m.Label, m.ModelEnum, alias)
	bucketPct := -1.0
	var hoursToReset, targetPacePct float64
	if e != nil {
		if bv := e.buckets[bid]; bv != nil {
			if bv.quotaKnown {
				bucketPct = bv.quotaPct
			}
			if !bv.expired && !bv.resetAt.IsZero() {
				hoursToReset = max(0.0, bv.resetAt.Sub(e.now).Hours())
				windowHours := placement.ResolveWindowHours(bv.meta.Window)
				hoursLeft := max(0.25, min(windowHours, hoursToReset))
				targetPacePct = placement.TargetPaceRemainingPct(bv.freezeFloorPct, hoursLeft, windowHours, 10.0)
			}
		}
	} else if m.QuotaKnown {
		bucketPct = m.QuotaPct
	}
	return CascadeDecision{
		Resolved:        lsclient.ResolvedModel{Enum: m.ModelEnum, Label: m.Label, Warning: warning},
		Alias:           alias,
		BucketID:        bid,
		Family:          enrolled.family,
		Checkpoint:      prof.inferCheckpoint(m.Label, m.ModelEnum, alias),
		Operator:        operator,
		Warning:         warning,
		Note:            note,
		TelemetryReason: operator,
		BucketPct:       bucketPct,
		HoursToReset:    hoursToReset,
		TargetPacePct:   targetPacePct,
		WTUWeight:       wtuWeight,
		Cascaded:        cascaded,
		FallbackFrom3P:  fallbackFrom3P,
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
func GoogleFallbackFor3P(rank int, avoidCheckpoints []string, models []lsclient.ModelInfo, bc *BucketQuotaController, cong CongestionSnapshot) (lsclient.ResolvedModel, string, bool) {
	prof := currentCompiledProfile()
	avoid, targetRank := makeAvoidCheckpointSet(avoidCheckpoints), max(2, min(4, rank))

	primaryEnums := slices.Clone(prof.googleByRank[targetRank])
	if targetRank == 3 {
		var withFlashNext []string
		insertedFlash := false
		for _, en := range primaryEnums {
			e := prof.entryByUpperEnum[strings.ToUpper(en)]
			if !insertedFlash && prof.isBucketWTU(e.bucketID) {
				for _, r2 := range prof.googleByRank[2] {
					if e2, ok := prof.entryByUpperEnum[strings.ToUpper(r2)]; ok && prof.isFlashNextBucket(e2.bucketID) && !slices.Contains(withFlashNext, r2) {
						withFlashNext = append(withFlashNext, r2)
					}
				}
				insertedFlash = true
			}
			withFlashNext = append(withFlashNext, en)
		}
		if !insertedFlash {
			for _, r2 := range prof.googleByRank[2] {
				if e2, ok := prof.entryByUpperEnum[strings.ToUpper(r2)]; ok && prof.isFlashNextBucket(e2.bucketID) && !slices.Contains(withFlashNext, r2) {
					withFlashNext = append(withFlashNext, r2)
				}
			}
		}
		primaryEnums = withFlashNext
	}
	var backupEnums []string
	switch targetRank {
	case 2:
		backupEnums = slices.Concat(prof.googleByRank[3], prof.googleByRank[4], prof.googleByRank[1])
	case 3:
		backupEnums = slices.Concat(prof.googleByRank[4], prof.googleByRank[2])
	default:
		backupEnums = slices.Concat(prof.googleByRank[3], prof.googleByRank[2])
	}

	if len(models) == 0 {
		for _, noAvoid := range []bool{true, false} {
			for _, enum := range primaryEnums {
				if e, ok := prof.lookup(enum); ok && (!noAvoid || !avoid[prof.inferCheckpoint(e.label, e.enum, "")]) {
					return lsclient.ResolvedModel{Enum: e.enum, Label: e.label}, e.alias, true
				}
			}
		}
		return lsclient.ResolvedModel{}, "", false
	}
	eval := buildCascadeEvalContext(models, bc, cong, time.Time{})
	softFloor := resources.SoftQuotaFloorPctForFamily("google")
	var resolvedModels []lsclient.ModelInfo
	buildFallbackCands := func(enums []string) []placement.FallbackCandidate {
		out := make([]placement.FallbackCandidate, len(enums))
		for i, enum := range enums {
			m, ok := eval.modelByEnum(enum)
			if !ok {
				out[i] = placement.FallbackCandidate{Index: -1, Disabled: true}
				continue
			}
			idx := len(resolvedModels)
			resolvedModels = append(resolvedModels, m)
			bv := eval.bucketOfModel(m)
			var frozen, quotaKnown, isWTU bool
			var recent429s int
			var quotaPct float64
			if bv != nil {
				frozen = bv.frozen || bv.disabledAll || isBucketRateLimited429(bv)
				recent429s = bv.recent429s
				quotaKnown = bv.quotaKnown
				quotaPct = bv.quotaPct
				isWTU = strings.EqualFold(bv.meta.Unit, "WTU")
			}
			out[i] = placement.FallbackCandidate{
				Index:      idx,
				Rank:       prof.inferCostRank(m.Label, m.ModelEnum, ""),
				Disabled:   m.Disabled,
				Frozen:     frozen,
				Recent429s: recent429s,
				Avoid:      avoid[prof.inferCheckpoint(m.Label, m.ModelEnum, "")],
				Degraded:   cong.IsDegraded(m.ModelEnum, m.Label),
				QuotaKnown: quotaKnown,
				QuotaPct:   quotaPct,
				IsWTU:      isWTU,
			}
		}
		return out
	}
	primaryCands := buildFallbackCands(primaryEnums)
	backupCands := buildFallbackCands(backupEnums)
	picked, ok := placement.SelectGoogleFallbackFor3P(primaryCands, backupCands, targetRank, softFloor)
	if !ok || picked.Index < 0 || picked.Index >= len(resolvedModels) {
		return lsclient.ResolvedModel{}, "", false
	}
	best := resolvedModels[picked.Index]
	return lsclient.ResolvedModel{Enum: best.ModelEnum, Label: best.Label}, prof.canonicalAliasForModel(best), true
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
	prof := eval.prof
	role := strings.TrimSpace(req.Role)
	qc := EffectiveQuotaClass(req.QuotaClass, role)
	verifier, orchestrator := qc == QuotaClassVerifier, strings.EqualFold(role, "orchestrator")
	requested := strings.TrimSpace(req.Requested)
	if effectiveTier == "" && isAuto {
		effectiveTier = placement.QuotaClassDefaultTier(qc)
	}

	var reqEnum, reqLabel, reqFam string
	reqRank := 0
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

	liteAliasQuery := IsLiteCascadeQuery(requested)
	isConcreteLiteReq := !verifier && !isAuto && !liteAliasQuery && reqEnum != "" && reqRank == 1 && !placement.Is3PQuotaFamily(reqFam)
	if liteAliasQuery || (!verifier && isAuto && effectiveTier == CostTierTrivial) || isConcreteLiteReq {
		floorPct := LiteQuotaFloorPct()
		liteEnum, _, liteAlias := prof.defaultLiteSpec()
		primEnum := liteEnum
		primAlias := liteAlias
		if isConcreteLiteReq {
			primEnum = reqEnum
			if alias := prof.canonicalAliasForEnum(reqEnum); alias != "" {
				primAlias = alias
			}
		} else if best, ok := SelectHighestLiteModel(eval.models, floorPct); ok {
			primEnum = strings.TrimSpace(best.ModelEnum)
		}
		var baseOpA, baseOpC []cascadeRung
		if prof.hasDefaultLiteModel {
			upperLite := strings.ToUpper(specEnum(prof.defaultLiteModel))
			baseOpA = slices.Clone(prof.opAMap[upperLite])
			baseOpC = slices.Clone(prof.opCMap[upperLite])
		}
		if len(baseOpA) == 0 {
			for _, c := range prof.liteSpilloverCandidates {
				baseOpA = append(baseOpA, cascadeRung{enum: c.enum, alias: c.alias})
			}
		}
		opA := prependRung(prof, primEnum, baseOpA)
		opC := baseOpC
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
			opA = append(opA, extra...)
			opC = append(slices.Clone(opC), extra...)
		}
		return cascadeProfile{name: "trivial", primaryEnum: primEnum, primaryAlias: primAlias, hardFloorPct: floorPct, hardFloorSet: true, opARungs: opA, opCRungs: opC, isTrivial: true}
	}

	profileName := "complex-deep"
	switch {
	case verifier && reqFam == "google":
		profileName = "google-verifier"
	case verifier && reqFam == "openai":
		if _, ok := prof.raw.CascadeProfiles["openai-verifier"]; ok {
			profileName = "openai-verifier"
		} else {
			profileName = "anthropic-verifier"
		}
	case verifier && (reqFam == "" || reqFam == "anthropic"):
		profileName = "anthropic-verifier"
	case placement.Is3PQuotaFamily(reqFam):
		profileName = "3p-worker"
	case orchestrator || (isAuto && effectiveTier == CostTierCritical) ||
		(reqKnown && reqRank == 4 && prof.isProNextBucket(reqEntry.bucketID)):
		profileName = "critical"
	case (isAuto && effectiveTier == CostTierStandard) || (reqEnum != "" && reqRank == 2):
		profileName = "standard"
	case (reqKnown && reqRank == 3 && !prof.isWTUOffloadBucket(reqEntry.bucketID) && !prof.isProNextBucket(reqEntry.bucketID) && !req.NoWidthDowngrade) ||
		(isAuto && req.WorkerWidth >= 6 && !req.NoWidthDowngrade):
		profileName = "complex-wide"
	}

	spec := prof.cascadeProfileSpec(profileName)
	defaultPrimEnum := prof.resolveRefEnum(spec.DefaultPrimary)
	prim := nonEmpty(reqEnum, defaultPrimEnum)
	if reqEnum == "" && profileName == "critical" && orchestrator {
		if orchEnum := prof.findOrchestratorEnum(); orchEnum != "" {
			prim = orchEnum
		}
	}
	if spec.Uses3P() {
		peers := slices.Clone(prof.opCMap[strings.ToUpper(strings.TrimSpace(prim))])
		if len(peers) == 0 && len(spec.OpC) > 0 {
			peers = prof.makeRungs(spec.OpC)
		}
		if len(peers) == 0 && defaultPrimEnum != "" {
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
			opARungs: []cascadeRung{{enum: prim, alias: primAlias}},
			opCRungs: peers, isAnthropic: true,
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
	opA := prependRung(prof, prim, prof.makeRungs(spec.OpA))
	return cascadeProfile{
		name: profileName, primaryEnum: prim, primaryAlias: prof.canonicalAliasForEnum(prim),
		hardFloorPct: HardQuotaFloorPctForFamily(primFam), hardFloorSet: true,
		opARungs: opA, opCRungs: prof.makeRungs(spec.OpC),
		scoreEligible: spec.ScoreEligible,
	}
}

func fullBucketTasks(e *cascadeEvalContext, m lsclient.ModelInfo, req CascadeRequest) float64 {
	bv := e.bucketOfModel(m)
	if bv == nil {
		return 20000.0 / DefaultEstCallsPerTask
	}
	isWTU, capVal := strings.EqualFold(bv.meta.Unit, "WTU"), bv.meta.Capacity
	if capVal <= 0 {
		capVal = 20000
		if isWTU {
			capVal = 50000000
		}
	}
	if isWTU {
		baseTokens := max(250000.0, float64(req.EstCtxTokens)*2.0)
		return capVal / (baseTokens * e.prof.modelWTUWeight(m.Label, m.ModelEnum, ""))
	}
	return capVal / DefaultEstCallsPerTask
}

func scoreCascadeCandidate(e *cascadeEvalContext, m lsclient.ModelInfo, rungIdx int, req CascadeRequest, primFullTasks float64, primBid string) float64 {
	_ = primFullTasks
	prof := e.prof
	bv := e.bucketOfModel(m)
	in := placement.CascadeScoreInput{
		Now:               e.now,
		LeadMarginPct:     NextLeadMarginPct(),
		HardFloorPct:      e.hardFloorForModel(m),
		HardFloorSet:      true,
		RungIdx:           rungIdx,
		PrimIsNext:        prof.isNextModelBucket(primBid),
		PrimIsProNext:     prof.isProNextBucket(primBid),
		PrimIsFlashNext:   prof.isFlashNextBucket(primBid),
		WorkerWidth:       req.WorkerWidth,
		EstCtxTokens:      req.EstCtxTokens,
		CongestionPenalty: e.cong.Penalty(m.ModelEnum, m.Label),
	}
	if bv != nil {
		candBid := bv.meta.BucketID
		in.HasBucket = true
		in.IsWTU = strings.EqualFold(bv.meta.Unit, "WTU")
		in.QuotaKnown = bv.quotaKnown
		in.QuotaPct = bv.quotaPct
		in.ResetAt = bv.resetAt
		in.CandIsNext = prof.isNextModelBucket(candBid)
		in.CandIsSecondary = prof.isSecondaryGoogleBucket(candBid)
		in.CandIsProNext = prof.isProNextBucket(candBid)
		in.CandIsFlashNext = prof.isFlashNextBucket(candBid)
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
	curBV := e.bucketOfModel(curModel)
	curFam := e.familyOfModel(curModel)
	floorPct := HardQuotaFloorPctForFamily(curFam)
	if profile.hardFloorSet && (profile.isTrivial || placement.Is3PQuotaFamily(curFam) == profile.isAnthropic) {
		floorPct = profile.hardFloorPct
	}
	in := placement.StickinessInput{
		Operator:            dec.Operator,
		UsesVerifierReserve: UsesVerifierReserve(req.QuotaClass, req.Role),
		CurAlias:            curAlias,
		CurDisabled:         curModel.Disabled,
		CurHardUnavailable:  curBV != nil && (e.isBucketFrozenForFloor(curBV, floorPct) || isBucketRateLimited429(curBV)),
		HorizontalSwitches:  req.HorizontalSwitches,
		LastSwitchAt:        req.LastSwitchAt,
		Now:                 e.now,
		HardFloorPct:        floorPct,
		HardFloorSet:        true,
	}
	if curBV != nil {
		in.CurHasBucket = true
		in.CurBucketID = curBV.meta.BucketID
		in.CurBucketFamily = curBV.meta.Family
		in.CurBucketFrozen = curBV.frozen
		in.CurBucketDisabledAll = curBV.disabledAll
		in.CurRecent429s = curBV.recent429s
		in.CurQuotaKnown = curBV.quotaKnown
		in.CurQuotaPct = curBV.quotaPct
	}
	if dec.Operator != "3p_google_fallback" && !in.CurDisabled && !in.CurHardUnavailable &&
		in.HorizontalSwitches < MaxHorizontalSwitchesPerLease &&
		(in.LastSwitchAt.IsZero() || in.Now.Sub(in.LastSwitchAt) >= MinSwitchCooldown) {
		candModel, _, candFound := matchModelInCatalogWithProfile(e.models, dec.Resolved.Enum, e.prof)
		if candFound {
			in.CandFound = true
			curFull, curBid := fullBucketTasks(e, curModel, req), ""
			if curBV != nil {
				curBid = curBV.meta.BucketID
			}
			in.CurBaseScore = scoreCascadeCandidate(e, curModel, 0, req, curFull, curBid)
			in.CandBaseScore = scoreCascadeCandidate(e, candModel, 0, req, curFull, curBid)
			in.CurFamily = e.prof.autoEnrollModel(curModel).family
			in.CandFamily = e.prof.autoEnrollModel(candModel).family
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

func tryResolve3P(eval *cascadeEvalContext, req CascadeRequest, profile cascadeProfile, primModel lsclient.ModelInfo, primBV *cascadeBucketView) (CascadeDecision, bool, error) {
	if !profile.isAnthropic {
		return CascadeDecision{}, false, nil
	}
	primRank := eval.prof.inferCostRank(primModel.Label, profile.primaryEnum, profile.primaryAlias)
	fb3P := func(op, note string) (CascadeDecision, bool) {
		res, alias, ok := GoogleFallbackFor3P(primRank, req.AvoidCheckpoints, eval.models, req.Buckets, req.Congestion)
		if !ok {
			return CascadeDecision{}, false
		}
		fbModel, found := eval.modelByEnum(res.Enum)
		if !found {
			fbModel = lsclient.ModelInfo{ModelEnum: res.Enum, Label: res.Label}
		}
		return stickDecision(eval, req, profile, fbModel, alias, op, true, true, fmt.Sprintf("%s %s (%s)", note, fbModel.Label, alias)), true
	}
	if eval.is3PExhausted() || (primBV != nil && (primBV.frozen || primBV.disabledAll || isBucketRateLimited429(primBV))) {
		if UsesVerifierReserve(req.QuotaClass, req.Role) && req.RequireStrictCrossFamily {
			return CascadeDecision{}, false, ErrStrictCrossFamilyExhausted
		}
		note := "3P exhausted/disabled -> automatic equivalent-rank Google fallback"
		if primBV != nil && isBucketRateLimited429(primBV) && !eval.is3PExhausted() && !primBV.frozen && !primBV.disabledAll {
			note = fmt.Sprintf("3P rate-limited (recent_429s=%d) -> automatic equivalent-rank Google fallback", primBV.recent429s)
		} else if primBV != nil && !primBV.disabledAll && !primBV.expired && primBV.quotaKnown && primBV.quotaPct > HardQuotaFloorPctForFamily(primBV.meta.Family) {
			note = fmt.Sprintf("%s at %.1f%% <= %.1f%% 3P verifier floor -> automatic equivalent-rank Google fallback", primBV.meta.BucketID, primBV.quotaPct, primBV.freezeFloorPct)
		}
		if dec, ok := fb3P("3p_google_fallback", note); ok {
			return dec, true, nil
		}
		return CascadeDecision{}, false, fmt.Errorf("3P quota exhausted and no healthy Google fallback model available")
	}
	if !UsesVerifierReserve(req.QuotaClass, req.Role) && primBV != nil && primBV.verifierReserveActive {
		if dec, ok := fb3P("3p_google_fallback", fmt.Sprintf("%s at %.1f%% <= %.0f%% verifier reserve -> Google fallback", primBV.meta.BucketID, primBV.quotaPct, primBV.verifierReservePct)); ok {
			return dec, true, nil
		}
	}
	if req.PaceEnvelopeEnabled && !req.RequireStrictCrossFamily &&
		!strings.EqualFold(strings.TrimSpace(req.CostTier), CostTierCritical) &&
		primBV != nil && primBV.quotaKnown && !primBV.expired && !primBV.resetAt.IsZero() {
		windowHours := placement.ResolveWindowHours(primBV.meta.Window)
		hoursLeft := max(0.25, min(windowHours, primBV.resetAt.Sub(eval.now).Hours()))
		targetPace := placement.TargetPaceRemainingPct(primBV.freezeFloorPct, hoursLeft, windowHours, 10.0)
		sustainablePace := primBV.quotaPct / hoursLeft
		behindPace := primBV.quotaPct < targetPace
		burnSpike := req.Rolling30mBurnPctPerHr > 0 && req.Rolling30mBurnPctPerHr > 2.5*sustainablePace
		if behindPace || burnSpike {
			paceNote := fmt.Sprintf("%s at %.1f%% < %.1f%% target pace (%.1fh to reset) -> Google fallback",
				primBV.meta.BucketID, primBV.quotaPct, targetPace, hoursLeft)
			if !behindPace && burnSpike {
				paceNote = fmt.Sprintf("%s burn %.1f%%/h > 2.5x sustainable %.1f%%/h -> Google fallback",
					primBV.meta.BucketID, req.Rolling30mBurnPctPerHr, sustainablePace)
			}
			if dec, ok := fb3P("pace_shed", paceNote); ok {
				if dec.Operator == "pace_shed" {
					dec.TelemetryReason = "pace_shed"
					if dec.TargetPacePct == 0 {
						dec.TargetPacePct = targetPace
					}
					if dec.HoursToReset == 0 {
						dec.HoursToReset = hoursLeft
					}
				}
				return dec, true, nil
			}
		}
	}
	return CascadeDecision{}, false, nil
}

func tryResolveOpD(eval *cascadeEvalContext, req CascadeRequest, profile cascadeProfile, primModel lsclient.ModelInfo, primBV *cascadeBucketView) (CascadeDecision, bool) {
	prof := eval.prof
	primEntry, primKnown := prof.lookupModelInfo(primModel)
	roleDisallowed := primKnown && !req.StrictPin && !primEntry.allowsRole(req.Role)
	if (!primModel.Disabled && !roleDisallowed) || (primBV != nil && (eval.isBucketFrozenForFloor(primBV, profile.hardFloorPct) || isBucketRateLimited429(primBV))) {
		return CascadeDecision{}, false
	}
	primWeight := prof.modelWTUWeight(primModel.Label, primModel.ModelEnum, "")
	enumU := strings.ToUpper(strings.TrimSpace(primModel.ModelEnum))
	if primKnown {
		enumU = strings.ToUpper(primEntry.enum)
	}
	subs := slices.Clone(prof.opDSubMap[enumU])
	for _, repEnum := range prof.fariReplacementEnums(primModel.Label, primModel.ModelEnum, profile.primaryAlias) {
		if !slices.ContainsFunc(subs, func(s string) bool { return strings.EqualFold(s, repEnum) }) {
			subs = append(subs, repEnum)
		}
	}
	reasonPrefix := "Op D disabled substitution"
	if roleDisallowed && !primModel.Disabled {
		reasonPrefix = "Op D role-ineligible substitution"
	}
	for _, subEnum := range subs {
		if sub, ok := eval.modelByEnum(subEnum); ok && !sub.Disabled && prof.modelWTUWeight(sub.Label, sub.ModelEnum, "") <= primWeight &&
			eval.isModelAvailableForQuotaClass(sub, req.QuotaClass, req.Role, profile.hardFloorPct, false, false) {
			if se, sKnown := prof.lookupModelInfo(sub); sKnown && !se.allowsRole(req.Role) {
				continue
			}
			alias := prof.canonicalAliasForModel(sub)
			return stickDecision(eval, req, profile, sub, alias, "op_d", true, false,
				fmt.Sprintf("%s: %s -> %s (%s)", reasonPrefix, primModel.Label, sub.Label, alias)), true
		}
	}
	primCP := prof.inferCheckpoint(primModel.Label, primModel.ModelEnum, "")
	allPrimaryDisabled := (prof.primaryAnthCheckpoint != "" && strings.EqualFold(primCP, prof.primaryAnthCheckpoint) && allPrimaryAnthropicDisabled(eval)) ||
		(primCP != "" && primCP != "other" && allCheckpointModelsDisabled(eval, primCP))
	if allPrimaryDisabled {
		ver := UsesVerifierReserve(req.QuotaClass, req.Role)
		eligible3P := primBV == nil || (ver && !primBV.frozen) || (!ver && !primBV.verifierReserveActive && (!primBV.quotaKnown || primBV.quotaPct > VerifierReservePct()))
		if eligible3P {
			fallbacks := slices.Clone(prof.outageFBMap[enumU])
			for _, repEnum := range prof.fariReplacementEnums(primModel.Label, primModel.ModelEnum, profile.primaryAlias) {
				if !slices.ContainsFunc(fallbacks, func(s string) bool { return strings.EqualFold(s, repEnum) }) {
					fallbacks = append(fallbacks, repEnum)
				}
			}
			if len(fallbacks) == 0 {
				defAnth := prof.resolveRefEnum(prof.cascadeProfileSpec("anthropic-verifier").DefaultPrimary)
				if defAnth != "" {
					fallbacks = prof.outageFBMap[strings.ToUpper(defAnth)]
				}
			}
			for _, fbEnum := range fallbacks {
				if fb, ok := eval.modelByEnum(fbEnum); ok && !fb.Disabled && eval.isModelAvailableForQuotaClass(fb, req.QuotaClass, req.Role, eval.hardFloorForModel(fb), false, !ver) {
					if fe, fKnown := prof.lookupModelInfo(fb); fKnown && !fe.allowsRole(req.Role) {
						continue
					}
					alias := prof.canonicalAliasForModel(fb)
					return stickDecision(eval, req, profile, fb, alias, "op_d", true, false,
						fmt.Sprintf("Op D full primary-3P outage fallback -> %s (%s)", fb.Label, alias)), true
				}
			}
		}
	}
	return CascadeDecision{}, false
}

func tryResolveOpA(eval *cascadeEvalContext, req CascadeRequest, profile cascadeProfile, primModel lsclient.ModelInfo, primFound bool, primBV *cascadeBucketView) (CascadeDecision, bool) {
	visited := map[string]bool{}
	if primFound && primBV != nil {
		visited[primBV.meta.BucketID] = true
	}
	reason := "quota/availability spillover"
	if primFound && primModel.Disabled {
		reason = fmt.Sprintf("%s disabled", primModel.Label)
	} else if isBucketRateLimited429(primBV) {
		reason = fmt.Sprintf("%s hit %d recent 429s", primBV.meta.BucketID, primBV.recent429s)
	} else if primBV != nil && primBV.quotaKnown {
		reason = fmt.Sprintf("%s at %.1f%% <= %.0f%% floor", primBV.meta.BucketID, primBV.quotaPct, profile.hardFloorPct)
	}
	for _, rung := range profile.opARungs {
		if strings.EqualFold(rung.enum, profile.primaryEnum) {
			continue
		}
		m, ok := eval.modelByEnum(rung.enum)
		if !ok || m.Disabled {
			continue
		}
		if bv := eval.bucketOfModel(m); bv != nil {
			if visited[bv.meta.BucketID] {
				continue
			}
			visited[bv.meta.BucketID] = true
		}
		if eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, eval.hardFloorForModel(m), false, rung.overflowOnly) {
			return stickDecision(eval, req, profile, m, rung.alias, "op_a", true, false,
				fmt.Sprintf("Op A cross-bucket spillover (%s) -> %s (%s)", reason, m.Label, rung.alias)), true
		}
	}
	return CascadeDecision{}, false
}

// ResolveModelWithCascadeFromModels runs the pure unified Op D / Op A / Op B / Op C /
// Headroom x TTR / mid-lease stickiness cascade pipeline against models.
func ResolveModelWithCascadeFromModels(models []lsclient.ModelInfo, req CascadeRequest) (CascadeDecision, error) {
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), bucketsModelProfile(req.Buckets))
	if req.ModelProfile == "" && effProfile != "" {
		req.ModelProfile = effProfile
	}
	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, req.Now, effProfile)
	prof := eval.prof
	requestedTrim := strings.TrimSpace(req.Requested)
	isAuto, effectiveTier := placement.ParseAutoRequest(requestedTrim, req.CostTier, req.IsAuto)
	quota := resolveMemberQuota(req.QuotaClass, req.Role)
	if quota.ZeroTokenExec && isAuto {
		return CascadeDecision{
			Operator:        "zero_token",
			TelemetryReason: "zero_token",
			BucketPct:       -1,
			Note:            "quota_class=zero_token: executable agent bypasses LLM model cascade",
		}, nil
	}
	origDeclaredTier := NormalizeCostTier(nonEmpty(req.DeclaredCostTier, req.CostTier))
	if origDeclaredTier == "" && isAuto {
		origDeclaredTier = NormalizeCostTier(effectiveTier)
	}
	origNoWidthDowngrade := req.NoWidthDowngrade
	origHardPinned := req.StrictPin || (req.ExplicitConcreteModel && !req.AllowSpillover)
	// Pre-claim task_start_router complexity evaluation runs BEFORE resolveCascadeProfile
	// and Headroom x TTR scoring so strong complexity signals elevate tier and guard against
	// width/quota demotion below rank 3 whenever primary headroom >= ComplexDemoteFloorPct().
	var startComp TaskStartComplexity
	hasExplicitTaskSignals := len(req.OwnedPaths) >= 3 || countDistinctPathDirs(req.OwnedPaths) >= 2 ||
		req.GraphDifficultyPrior >= 1 || req.DownstreamCount >= DefaultPlanLintCutVertexMinDownstream ||
		strings.TrimSpace(req.TaskPurpose) != "" || strings.TrimSpace(req.TaskAcceptance) != ""
	if !req.MidTaskTaper && !quota.UsesReserve && !strings.EqualFold(strings.TrimSpace(req.Role), "orchestrator") {
		startComp = AssessTaskStartComplexity(TaskStartComplexityInput{
			CostTier:             effectiveTier,
			Role:                 req.Role,
			Purpose:              req.TaskPurpose,
			AcceptanceCriteria:   req.TaskAcceptance,
			OwnedPaths:           req.OwnedPaths,
			ReadPaths:            req.ReadPaths,
			GraphDifficultyPrior: req.GraphDifficultyPrior,
			DownstreamCount:      req.DownstreamCount,
		})
		if (isAuto || requestedTrim == "") && startComp.HasStrongComplexitySignals && CostTierRank(startComp.EffectiveCostTier) > CostTierRank(effectiveTier) {
			effectiveTier = startComp.EffectiveCostTier
			if strings.TrimSpace(req.CostTier) == "" || CostTierRank(effectiveTier) > CostTierRank(req.CostTier) {
				req.CostTier = effectiveTier
			}
		}
		if hasExplicitTaskSignals && startComp.HasStrongComplexitySignals && (effectiveTier == CostTierComplex || effectiveTier == CostTierCritical) {
			req.NoWidthDowngrade = true
		}
	}
	if IsClaudeModelCatalog(models, effProfile) {
		return resolveClaudeCascade(models, req)
	}
	if IsOpenCodeModelCatalog(models, effProfile) {
		return resolveOpenCodeCascade(models, req)
	}
	if IsCursorModelCatalog(models, effProfile) {
		return resolveCursorCascade(models, req)
	}
	if !strings.EqualFold(effProfile, "cursor") && !strings.EqualFold(effProfile, "claude") && !strings.EqualFold(effProfile, "opencode") && isCodexModelCatalogWithProfile(models, prof) {
		return resolveCodexCascade(models, req)
	}
	if placement.ShouldUseStrictPin(requestedTrim, isAuto, req.StrictPin, req.AllowSpillover) {
		if m, alias, ok := matchModelInCatalogWithProfile(models, requestedTrim, prof); ok {
			warn := ""
			if bv := eval.bucketOfModel(m); !quota.UsesReserve && bv != nil && bv.verifierReserveActive {
				warn = fmt.Sprintf("explicit worker pin %s targets %s at %.1f%% (<= %.0f%% verifier reserve)", alias, bv.meta.BucketID, bv.quotaPct, bv.verifierReservePct)
			}
			return decisionFromModel(eval, m, alias, "pinned", false, false, warn, ""), nil
		}
		if e, ok := prof.lookup(requestedTrim); ok {
			return decisionFromModel(eval, lsclient.ModelInfo{ModelEnum: e.enum, Label: e.label}, e.alias, "pinned", false, false, "", ""), nil
		}
		return CascadeDecision{}, fmt.Errorf("model %q not found in live catalog", requestedTrim)
	}

	profile := resolveCascadeProfile(req, eval, isAuto, effectiveTier)
	primModel, primFound := eval.modelByEnum(profile.primaryEnum)
	var primBV *cascadeBucketView
	if primFound {
		primBV = eval.bucketOfModel(primModel)
	}

	if dec, ok, err := tryResolve3P(eval, req, profile, primModel, primBV); err != nil {
		return CascadeDecision{}, err
	} else if ok {
		return dec, nil
	}
	if primFound {
		if dec, ok := tryResolveOpD(eval, req, profile, primModel, primBV); ok {
			return dec, nil
		}
	}
	primHardUnavailable := !primFound || primModel.Disabled || (primBV != nil && (eval.isBucketFrozenForFloor(primBV, profile.hardFloorPct) || isBucketRateLimited429(primBV)))
	if primHardUnavailable && !profile.isAnthropic {
		if dec, ok := tryResolveOpA(eval, req, profile, primModel, primFound, primBV); ok {
			return dec, nil
		}
	}
	if !primFound {
		if e, ok := prof.lookup(profile.primaryEnum); ok {
			return decisionFromModel(eval, lsclient.ModelInfo{ModelEnum: e.enum, Label: e.label}, profile.primaryAlias, "primary", false, false, "", ""), nil
		}
		return CascadeDecision{}, fmt.Errorf("no eligible live model found for %q", req.Requested)
	}

	if !primHardUnavailable && !primModel.Disabled && primBV != nil {
		isGoogleWTUOffload := prof.isWTUOffloadBucket(primBV.meta.BucketID) ||
			(strings.EqualFold(primBV.meta.Family, "google") && strings.EqualFold(primBV.meta.Unit, "WTU"))
		wtuExpiring := !primBV.resetAt.IsZero() && primBV.resetAt.Sub(eval.now) <= DefaultExpiringPrimaryProtectHours*time.Hour
		quotaLow := !primBV.expired && !wtuExpiring && primBV.quotaKnown && primBV.quotaPct <= WTUSoftOffloadPct()
		if profile.name == "complex-deep" && isGoogleWTUOffload && (quotaLow || req.EstCtxTokens >= DefaultWTUOffloadCtxTokens) {
			reason := fmt.Sprintf("est_ctx_tokens %d >= %d", req.EstCtxTokens, DefaultWTUOffloadCtxTokens)
			if quotaLow {
				reason = fmt.Sprintf("%s at %.1f%% <= %.0f%% soft offload", primBV.meta.BucketID, primBV.quotaPct, WTUSoftOffloadPct())
			}
			if best, alias, ok := selectBestFlashTrustPair(eval, req, prof.wtuOffloadRungs, true); ok {
				return stickDecision(eval, req, profile, best, alias, "wtu_soft_offload", true, false, fmt.Sprintf("WTU soft-offload (%s) -> %s (%s)", reason, best.Label, alias)), nil
			}
		}
		primRank := prof.inferCostRank(primModel.Label, primModel.ModelEnum, profile.primaryAlias)
		critOffloadPct := CriticalOffloadPct()
		if (profile.name == "critical" || profile.name == "complex-deep") &&
			primRank == 4 && prof.isProNextBucket(primBV.meta.BucketID) && !prof.isOrchestratorModel(profile.primaryEnum) &&
			!primBV.expired && primBV.quotaKnown && primBV.quotaPct > profile.hardFloorPct && primBV.quotaPct <= critOffloadPct {
			if best, alias, ok := selectBestFlashTrustPair(eval, req, prof.flashTrustRungs, true); ok {
				return stickDecision(eval, req, profile, best, alias, "orchestrator_offload", true, false,
					fmt.Sprintf("Critical offload (%s at %.1f%% <= %.0f%%) -> %s (%s)", primBV.meta.BucketID, primBV.quotaPct, critOffloadPct, best.Label, alias)), nil
			}
		}
		wtuOpBFloor := WTUOpBFloorPct()
		if !primBV.expired && strings.EqualFold(primBV.meta.Unit, "WTU") && primBV.quotaKnown && primBV.quotaPct > HardQuotaFloorPctForFamily(primBV.meta.Family) && primBV.quotaPct <= wtuOpBFloor {
			primWeight := prof.modelWTUWeight(primModel.Label, primModel.ModelEnum, "")
			enumU := strings.ToUpper(strings.TrimSpace(primModel.ModelEnum))
			if e, ok := prof.lookupModelInfo(primModel); ok {
				enumU = strings.ToUpper(e.enum)
			}
			for _, candEnum := range prof.opBChainMap[enumU] {
				if cand, ok := eval.modelByEnum(candEnum); ok && !cand.Disabled && prof.modelWTUWeight(cand.Label, cand.ModelEnum, "") <= primWeight {
					alias := prof.canonicalAliasForModel(cand)
					return stickDecision(eval, req, profile, cand, alias, "op_b", true, false,
						fmt.Sprintf("Op B WTU soft throttle (%s at %.1f%% <= %.0f%%) -> %s (%s)", primBV.meta.BucketID, primBV.quotaPct, wtuOpBFloor, cand.Label, alias)), nil
				}
			}
		}
	}

	if req.Congestion.Available && !req.Congestion.Stale && req.Congestion.IsDegraded(primModel.ModelEnum, primModel.Label) {
		primWeight := prof.modelWTUWeight(primModel.Label, primModel.ModelEnum, "")
		for _, rung := range profile.opCRungs {
			cand, ok := eval.modelByEnum(rung.enum)
			if !ok || strings.EqualFold(rung.enum, primModel.ModelEnum) ||
				!eval.isModelAvailableForQuotaClass(cand, req.QuotaClass, req.Role, eval.hardFloorForModel(cand), true, rung.overflowOnly) {
				continue
			}
			candBV := eval.bucketOfModel(cand)
			if prof.modelWTUWeight(cand.Label, cand.ModelEnum, "") > primWeight && candBV != nil && !candBV.expired && candBV.quotaKnown && candBV.quotaPct <= DefaultUpWeight3PFloorPct {
				continue
			}
			if p, pok := req.Congestion.Lookup(cand.ModelEnum, cand.Label); (pok && p.DegradedArmShare >= DegradedArmShareThreshold) ||
				req.Congestion.PoolOverlap(primModel.ModelEnum, primModel.Label, cand.ModelEnum, cand.Label) >= PoolOverlapThreshold {
				continue
			}
			return stickDecision(eval, req, profile, cand, rung.alias, "op_c", true, false,
				fmt.Sprintf("Op C congestion reroute (%s degraded) -> %s (%s)", primModel.Label, cand.Label, rung.alias)), nil
		}
	}

	skipScoreForExplicitVerifier := req.ExplicitConcreteModel && quota.UsesReserve
	if profile.scoreEligible && !skipScoreForExplicitVerifier && primBV != nil && !primBV.expired && primBV.quotaKnown {
		primDegraded := req.Congestion.IsDegraded(primModel.ModelEnum, primModel.Label) || req.Congestion.Penalty(primModel.ModelEnum, primModel.Label) > 0 || primBV.recent429s > 0
		if !primDegraded && prof.isProNextBucket(primBV.meta.BucketID) && !primBV.resetAt.IsZero() &&
			primBV.resetAt.Sub(eval.now) <= DefaultExpiringPrimaryProtectHours*time.Hour &&
			primBV.quotaPct > CriticalOffloadPct() {
			return stickDecision(eval, req, profile, primModel, profile.primaryAlias, "primary", false, false, ""), nil
		}
		bestModel, bestAlias, bestIdx := primModel, profile.primaryAlias, 0
		primFull := fullBucketTasks(eval, primModel, req)
		bestScore := scoreCascadeCandidate(eval, primModel, 0, req, primFull, primBV.meta.BucketID)
		visited, sameBucketSkipped := map[string]bool{primBV.meta.BucketID: true}, 0
		primIsNext := prof.isNextModelBucket(primBV.meta.BucketID)
		primIsProNext := prof.isProNextBucket(primBV.meta.BucketID)
		primRank := prof.inferCostRank(primModel.Label, primModel.ModelEnum, profile.primaryAlias)
		leadMargin := NextLeadMarginPct()
		softFloor := resources.SoftQuotaFloorPctForFamily(primBV.meta.Family)
		complexDemoteFloor := ComplexDemoteFloorPct()
		isComplexOrCritical := effectiveTier == CostTierComplex || effectiveTier == CostTierCritical || startComp.ForceRank3
		explicitCallBalanceOverride := req.CallBalanceEnabled && !hasExplicitTaskSignals && !req.NoWidthDowngrade
		preserveComplexRank3 := !req.MidTaskTaper && !explicitCallBalanceOverride && isComplexOrCritical && !primDegraded &&
			(!primBV.quotaKnown || primBV.quotaPct >= complexDemoteFloor) && primRank >= 3
		p2Cfg := placement.LoadPhase2WindowPolicyConfig()
		p2Arm := ""
		if p2Cfg.Mode == placement.Phase2WindowModeCanary && p2Cfg.CanaryPct > 0 {
			p2Arm = strings.TrimSpace(req.Phase2Arm)
			if p2Arm == "" {
				p2Arm = p2Cfg.AssignArm(req.SwarmID, req.TaskName).Arm
			}
		}
		e1WinnerIdx, e1WinnerModel, e1WinnerAlias, e1WinnerReason := -1, lsclient.ModelInfo{}, "", ""
		for idx := 1; idx < len(profile.opARungs); idx++ {
			rung := profile.opARungs[idx]
			cand, ok := eval.modelByEnum(rung.enum)
			candBV := eval.bucketOfModel(cand)
			if rung.overflowOnly || strings.EqualFold(rung.enum, primModel.ModelEnum) || !ok || cand.Disabled || candBV == nil || visited[candBV.meta.BucketID] {
				if ok && candBV != nil && strings.EqualFold(candBV.meta.BucketID, primBV.meta.BucketID) {
					sameBucketSkipped++
				}
				continue
			}
			visited[candBV.meta.BucketID] = true
			if !strings.EqualFold(candBV.meta.Family, "google") || req.Congestion.IsDegraded(cand.ModelEnum, cand.Label) {
				continue
			}
			candRank := prof.inferCostRank(cand.Label, cand.ModelEnum, rung.alias)
			candIsFlashNext := prof.isFlashNextBucket(candBV.meta.BucketID)
			var e1Dec placement.E1ReliefDecision
			if primIsProNext && candIsFlashNext {
				e1Dec = evaluatePhase2E1CascadeGrant(eval, req, p2Cfg, p2Arm, origDeclaredTier, origNoWidthDowngrade, origHardPinned, startComp, primModel, primBV, cand, candBV, primRank)
			}
			if preserveComplexRank3 && candRank > 0 && candRank < 3 && !e1Dec.Granted {
				continue
			}
			candIsNext := prof.isNextModelBucket(candBV.meta.BucketID)
			candIsSec := prof.isSecondaryGoogleBucket(candBV.meta.BucketID)
			candFloor, candRequireSoft := HardQuotaFloorPctForFamily(candBV.meta.Family), true
			if candIsNext {
				candRequireSoft = false
			} else if candIsSec {
				candFloor, candRequireSoft = max(HardQuotaFloorPctForFamily(candBV.meta.Family), DefaultSecondaryScoreFloorPct), false
			}
			if !eval.isModelAvailableForQuotaClass(cand, req.QuotaClass, req.Role, candFloor, candRequireSoft, false) {
				continue
			}
			effNoWidthDowngrade := req.NoWidthDowngrade
			if e1Dec.Granted {
				effNoWidthDowngrade = false
			}
			if !placement.AllowStep7Candidate(placement.Step7GuardInput{
				PrimIsNext:                primIsNext,
				PrimIsProNext:             primIsProNext,
				PrimDegraded:              primDegraded,
				PrimQuotaKnown:            primBV.quotaKnown,
				PrimQuotaPct:              primBV.quotaPct,
				PrimResetAt:               primBV.resetAt,
				PrimRank:                  primRank,
				CandIsSecondary:           candIsSec,
				CandIsFlashNext:           candIsFlashNext,
				CandQuotaKnown:            candBV.quotaKnown,
				CandQuotaPct:              candBV.quotaPct,
				CandResetAt:               candBV.resetAt,
				CandRank:                  candRank,
				LeadMarginPct:             leadMargin,
				SoftFloorPct:              softFloor,
				NoWidthDowngrade:          effNoWidthDowngrade,
				Phase2E1FlashSurplusGrant: e1Dec.Granted,
				Now:                       eval.now,
			}) {
				continue
			}
			if e1Dec.Granted && e1WinnerIdx < 0 {
				e1WinnerIdx, e1WinnerModel, e1WinnerAlias, e1WinnerReason = idx, cand, rung.alias, e1Dec.Reason
			}
			if s := scoreCascadeCandidate(eval, cand, max(1, idx-sameBucketSkipped), req, primFull, primBV.meta.BucketID); s > bestScore {
				bestScore, bestModel, bestAlias, bestIdx = s, cand, rung.alias, idx
			}
		}
		if e1WinnerIdx > 0 {
			return stickDecision(eval, req, profile, e1WinnerModel, e1WinnerAlias, "phase2_e1_flash_surplus", true, false,
				fmt.Sprintf("Phase 2 E1 Flash Next surplus relief promoted %s (%s) over %s (%s)", e1WinnerModel.Label, e1WinnerAlias, primModel.Label, e1WinnerReason)), nil
		}
		if bestIdx > 0 {
			return stickDecision(eval, req, profile, bestModel, bestAlias, "score", true, false,
				fmt.Sprintf("Headroom x TTR scoring promoted %s (%s) over %s", bestModel.Label, bestAlias, primModel.Label)), nil
		}
	}
	return stickDecision(eval, req, profile, primModel, profile.primaryAlias, "primary", false, false, ""), nil
}

func allPrimaryAnthropicDisabled(e *cascadeEvalContext) bool {
	if e == nil || e.prof == nil || len(e.prof.anthVerifierLadder) == 0 {
		return false
	}
	return !slices.ContainsFunc(e.prof.anthVerifierLadder, func(step anthVerifierStep) bool {
		m, ok := e.modelByEnum(step.enum)
		return ok && !m.Disabled
	})
}

func allCheckpointModelsDisabled(e *cascadeEvalContext, cp string) bool {
	if e == nil || e.prof == nil || strings.TrimSpace(cp) == "" {
		return false
	}
	foundAny := false
	for _, s := range e.prof.models {
		if !strings.EqualFold(strings.TrimSpace(s.Checkpoint), cp) {
			continue
		}
		if m, ok := e.modelByEnum(specEnum(s)); ok {
			foundAny = true
			if !m.Disabled {
				return false
			}
		}
	}
	return foundAny
}

// fetchBucketCatalog serves callers that refresh bucket availability without
// updating family admission. The second result identifies a superseded fetch
// whose replacement may have explicitly invalidated the catalog.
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
		target := strings.TrimSpace(req.Requested)
		isAuto, tier := placement.ParseAutoRequest(target, req.CostTier, false)
		if isAuto {
			switch strings.ToLower(strings.TrimSpace(req.ModelProfile)) {
			case "claude":
				switch tier {
				case CostTierTrivial:
					target = DefaultClaudeEscalationLadder[0]
				case CostTierComplex, CostTierCritical:
					target = DefaultClaudeEscalationLadder[2]
				default:
					target = DefaultClaudeEscalationLadder[1]
				}
			case "opencode":
				switch tier {
				case CostTierTrivial:
					target = DefaultOpenCodeEscalationLadder[0]
				case CostTierComplex:
					target = DefaultOpenCodeEscalationLadder[2]
				case CostTierCritical:
					target = DefaultOpenCodeEscalationLadder[3]
				default:
					target = DefaultOpenCodeEscalationLadder[1]
				}
			case "cursor":
				switch tier {
				case CostTierTrivial:
					target = DefaultCursorEscalationLadder[0]
				case CostTierComplex:
					target = DefaultCursorEscalationLadder[2]
				case CostTierCritical:
					target = DefaultCursorEscalationLadder[3]
				default:
					target = DefaultCursorEscalationLadder[1]
				}
			default:
				target = resolveAutoModel(req.Role, req.WorkerWidth, 0, tier)
			}
		}
		res, rErr := ls.ResolveModel(ctx, target)
		if rErr != nil {
			return CascadeDecision{}, rErr
		}
		return decisionFromModel(nil, lsclient.ModelInfo{ModelEnum: res.Enum, Label: res.Label}, canonicalAliasForEnum(res.Enum), "fallback_rpc", false, false, res.Warning, ""), nil
	}
	if req.Buckets != nil {
		if snap := req.Buckets.ModelsSnapshot(); len(snap) > 0 {
			return ResolveModelWithCascadeFromModels(snap, req)
		}
	}
	return ResolveModelWithCascadeFromModels(nil, req)
}
