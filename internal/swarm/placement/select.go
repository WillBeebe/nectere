package placement

import (
	"cmp"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/placement/internal/placew5"
)

// TargetTierRequest holds detached request and resolved-rank facts for inferring
// the target cost tier of a host-catalog cascade request.
type TargetTierRequest struct {
	Requested           string
	CostTier            string
	Role                string
	QuotaClass          string // resolved effective quota class
	WorkerWidth         int
	AllowWidthDowngrade bool
	CanonicalRank       int // >0 when Requested resolved via CanonicalModelSpec (and is eligible)
	HostModelRank       int // >0 when Requested matched a host-specific model ID
}

// InferTargetTier resolves the canonical target cost tier via Fari 5.
func InferTargetTier(req TargetTierRequest) string {
	if res, err := TryAppInferTargetTier(F5TargetTierReq{
		RequestedLow:        clampStr(strings.ToLower(strings.TrimSpace(req.Requested)), 128),
		CostTierLow:         clampStr(strings.ToLower(strings.TrimSpace(req.CostTier)), 64),
		RoleLow:             clampStr(strings.ToLower(strings.TrimSpace(req.Role)), 64),
		QuotaClassTier:      clampStr(QuotaClassDefaultTier(req.QuotaClass), 32),
		WorkerWidth:         int64(req.WorkerWidth),
		AllowWidthDowngrade: req.AllowWidthDowngrade,
		IsLiteCascade:       IsLiteCascadeQuery(req.Requested),
		CanonicalRank:       int64(req.CanonicalRank),
		HostModelRank:       int64(req.HostModelRank),
	}); err == nil && res != "" {
		return res
	}
	return CostTierStandard
}

// SelectionPass configures checkpoint-avoidance and congestion-degradation filtering.
type SelectionPass struct {
	RespectAvoid     bool
	DisallowDegraded bool
}

var (
	// DefaultTierPasses prefers non-avoided healthy candidates, then avoided healthy,
	// then degraded fallback candidates.
	DefaultTierPasses = []SelectionPass{
		{RespectAvoid: true, DisallowDegraded: true},
		{RespectAvoid: false, DisallowDegraded: true},
		{RespectAvoid: false, DisallowDegraded: false},
	}

	// JumpToCeilingPasses prefers non-avoided degraded candidates before avoided degraded
	// candidates when jumping straight to the rank ceiling.
	JumpToCeilingPasses = []SelectionPass{
		{RespectAvoid: true, DisallowDegraded: true},
		{RespectAvoid: false, DisallowDegraded: true},
		{RespectAvoid: true, DisallowDegraded: false},
		{RespectAvoid: false, DisallowDegraded: false},
	}
)

// ModelCandidate carries detached, pre-resolved host/profile/quota facts for
// pure candidate selection without importing host or profile adapters.
type ModelCandidate struct {
	Index        int
	Enum         string
	Rank         int
	Disabled     bool
	BucketFrozen bool
	Recent429s   int
	Degraded     bool
	QuotaKnown   bool
	QuotaPct     float64
	Affinity     int
	Avoid        bool
	Excluded     bool
}

// CandidateHealthy reports whether c is enabled, unfrozen, below the 429 burst
// cutoff, and (when !allowDegraded) not congestion-degraded via placew5.
func CandidateHealthy(c ModelCandidate, allowDegraded bool) bool {
	res, err := placew5.TryW5CandidateHealthy(c.Disabled, c.BucketFrozen, int64(max(0, c.Recent429s)), c.Degraded, allowDegraded)
	if err == nil {
		return res
	}
	return !c.Disabled && !c.BucketFrozen && c.Recent429s < 2 && (allowDegraded || !c.Degraded)
}

func effectiveCandidateQuota(c ModelCandidate) float64 {
	if c.QuotaKnown {
		return c.QuotaPct
	}
	return 100.0
}

func toW5ModelCands(candidates []ModelCandidate) ([]placew5.W5ModelCand, bool) {
	if len(candidates) > 128 {
		return nil, false
	}
	out := make([]placew5.W5ModelCand, len(candidates))
	for i, c := range candidates {
		if len(c.Enum) > 128 || !utf8.ValidString(c.Enum) {
			return nil, false
		}
		out[i] = placew5.W5ModelCand{
			Index:           int64(i),
			EnumStr:         c.Enum,
			Rank:            int64(c.Rank),
			HealthyStrict:   CandidateHealthy(c, false),
			HealthyDegraded: CandidateHealthy(c, true),
			QuotaEffective:  effectiveCandidateQuota(c),
			Affinity:        int64(c.Affinity),
			Avoid:           c.Avoid,
			Excluded:        c.Excluded,
		}
	}
	return out, true
}

// CompareModelCandidates compares two candidates by affinity, optional host tie-breaker,
// remaining quota percentage, and lexicographically smaller Enum.
func CompareModelCandidates(a, b ModelCandidate, extraCmp func(a, b ModelCandidate) int) int {
	if extraCmp == nil && len(a.Enum) <= 128 && len(b.Enum) <= 128 && utf8.ValidString(a.Enum) && utf8.ValidString(b.Enum) {
		if res, err := placew5.TryW5CompareModelCandsNoExtra(
			int64(a.Affinity), effectiveCandidateQuota(a), a.Enum,
			int64(b.Affinity), effectiveCandidateQuota(b), b.Enum,
		); err == nil {
			return int(res)
		}
	}
	extra := 0
	if extraCmp != nil {
		extra = extraCmp(a, b)
	}
	return cmp.Or(
		cmp.Compare(a.Affinity, b.Affinity),
		extra,
		cmp.Compare(effectiveCandidateQuota(a), effectiveCandidateQuota(b)),
		cmp.Compare(b.Enum, a.Enum),
	)
}

// PickBestAtRank selects the highest-priority eligible candidate at targetRank via placew5.
func PickBestAtRank(candidates []ModelCandidate, targetRank int, respectAvoid, disallowDegraded bool, extraCmp func(a, b ModelCandidate) int) (ModelCandidate, bool) {
	if extraCmp == nil {
		if w5Cands, ok := toW5ModelCands(candidates); ok {
			if idx, err := placew5.TryW5PickBestAtRank(w5Cands, int64(targetRank), respectAvoid, disallowDegraded); err == nil {
				if idx >= 0 && int(idx) < len(candidates) {
					return candidates[idx], true
				}
				return ModelCandidate{}, false
			}
		}
	}
	var best ModelCandidate
	found := false
	for _, c := range candidates {
		if c.Excluded || c.Rank != targetRank {
			continue
		}
		if !CandidateHealthy(c, !disallowDegraded) {
			continue
		}
		if respectAvoid && c.Avoid {
			continue
		}
		if !found || CompareModelCandidates(c, best, extraCmp) > 0 {
			best, found = c, true
		}
	}
	return best, found
}

// SelectForTier selects the best candidate across TierRankOrder(tier) using DefaultTierPasses via placew5.
func SelectForTier(candidates []ModelCandidate, tier string, extraCmp func(a, b ModelCandidate) int) (ModelCandidate, bool) {
	if extraCmp == nil {
		if w5Cands, ok := toW5ModelCands(candidates); ok {
			norm := clampStr(NormalizeCostTier(tier), 32)
			if idx, err := placew5.TryW5SelectForTier(w5Cands, norm); err == nil {
				if idx >= 0 && int(idx) < len(candidates) {
					return candidates[idx], true
				}
				return ModelCandidate{}, false
			}
		}
	}
	rankOrder := TierRankOrder(tier)
	for _, pass := range DefaultTierPasses {
		for _, rank := range rankOrder {
			if best, ok := PickBestAtRank(candidates, rank, pass.RespectAvoid, pass.DisallowDegraded, extraCmp); ok {
				return best, true
			}
		}
	}
	return ModelCandidate{}, false
}

// SelectVertical selects the next higher-rank candidate up to maxRank via placew5.
// When jumpToCeiling is true, it walks passes outermost and ranks descending from maxRank;
// otherwise it walks ranks ascending from max(2, curRank+1) and DefaultTierPasses innermost.
func SelectVertical(candidates []ModelCandidate, curRank, maxRank int, jumpToCeiling bool, extraCmp func(a, b ModelCandidate) int) (best ModelCandidate, selectedRank int, degradedFallback bool, ok bool) {
	if extraCmp == nil {
		if w5Cands, okC := toW5ModelCands(candidates); okC {
			if res, err := placew5.TryW5SelectVertical(w5Cands, int64(curRank), int64(maxRank), jumpToCeiling); err == nil {
				if res.Ok && res.Index >= 0 && int(res.Index) < len(candidates) {
					return candidates[res.Index], int(res.SelectedRank), res.DegradedFallback, true
				}
				return ModelCandidate{}, 0, false, false
			}
		}
	}
	if maxRank <= 0 || maxRank > 4 {
		maxRank = 4
	}
	if curRank >= maxRank {
		return ModelCandidate{}, 0, false, false
	}
	lowRank := max(2, curRank+1)
	if jumpToCeiling {
		for _, pass := range JumpToCeilingPasses {
			for r := maxRank; r >= lowRank; r-- {
				if c, found := PickBestAtRank(candidates, r, pass.RespectAvoid, pass.DisallowDegraded, extraCmp); found {
					return c, r, !pass.DisallowDegraded, true
				}
			}
		}
		return ModelCandidate{}, 0, false, false
	}
	for r := lowRank; r <= maxRank; r++ {
		for _, pass := range DefaultTierPasses {
			if c, found := PickBestAtRank(candidates, r, pass.RespectAvoid, pass.DisallowDegraded, extraCmp); found {
				return c, r, !pass.DisallowDegraded, true
			}
		}
	}
	return ModelCandidate{}, 0, false, false
}

// AnnealTargetRanks returns the ordered downward target ranks and minimum allowed rank via Fari 5.
func AnnealTargetRanks(curRank int, taskTier, quotaClass string, readOnly, allowLiteFloor bool) (ranks []int, minRank int) {
	res, err := TryAppAnnealTargetRanks(
		int64(curRank),
		clampStr(strings.ToLower(strings.TrimSpace(taskTier)), 64),
		clampStr(strings.ToLower(strings.TrimSpace(quotaClass)), 64),
		readOnly,
		allowLiteFloor,
	)
	if err != nil {
		return nil, 2
	}
	if len(res.F0) > 0 {
		ranks = make([]int, len(res.F0))
		for i, r := range res.F0 {
			ranks[i] = int(r)
		}
	}
	return ranks, int(res.F1)
}

// SelectAnneal selects the best downward anneal candidate across AnnealTargetRanks via placew5.
func SelectAnneal(candidates []ModelCandidate, curRank int, taskTier, quotaClass string, readOnly, allowLiteFloor bool, extraCmp func(a, b ModelCandidate) int) (best ModelCandidate, selectedRank int, ok bool) {
	targetRanks, minRank := AnnealTargetRanks(curRank, taskTier, quotaClass, readOnly, allowLiteFloor)
	if len(targetRanks) == 0 {
		return ModelCandidate{}, 0, false
	}
	if extraCmp == nil && len(targetRanks) <= 4 {
		if w5Cands, okC := toW5ModelCands(candidates); okC {
			tr64 := make([]int64, len(targetRanks))
			for i, r := range targetRanks {
				tr64[i] = int64(r)
			}
			if res, err := placew5.TryW5SelectAnneal(w5Cands, int64(curRank), tr64, int64(minRank)); err == nil {
				if res.Ok && res.Index >= 0 && int(res.Index) < len(candidates) {
					return candidates[res.Index], int(res.SelectedRank), true
				}
				return ModelCandidate{}, 0, false
			}
		}
	}
	for _, disallowDeg := range []bool{true, false} {
		for _, r := range targetRanks {
			if r >= curRank || r < minRank {
				continue
			}
			if c, found := PickBestAtRank(candidates, r, false, disallowDeg, extraCmp); found {
				return c, r, true
			}
		}
	}
	return ModelCandidate{}, 0, false
}

// LiteCandidate carries detached lite-model facts for highest-lite selection.
type LiteCandidate struct {
	Index         int
	Disabled      bool
	IsLite        bool
	IsNextGen     bool
	FamilyGen     int
	ThinkingScore int
	QuotaKnown    bool
	QuotaPct      float64
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// SelectHighestLite picks the highest-ranked enabled lite candidate via placew5.
func SelectHighestLite(candidates []LiteCandidate, floorPct float64) (LiteCandidate, bool) {
	if len(candidates) <= 128 {
		w5Cands := make([]placew5.W5LiteCand, len(candidates))
		for i, c := range candidates {
			w5Cands[i] = placew5.W5LiteCand{
				Index:         int64(i),
				Disabled:      c.Disabled,
				IsLite:        c.IsLite,
				IsNextGen:     c.IsNextGen,
				FamilyGen:     int64(c.FamilyGen),
				ThinkingScore: int64(c.ThinkingScore),
				QuotaKnown:    c.QuotaKnown,
				QuotaPct:      c.QuotaPct,
			}
		}
		if idx, err := placew5.TryW5SelectHighestLite(w5Cands, floorPct); err == nil {
			if idx >= 0 && int(idx) < len(candidates) {
				return candidates[idx], true
			}
			return LiteCandidate{}, false
		}
	}
	var best LiteCandidate
	found := false
	for _, c := range candidates {
		if c.Disabled || !c.IsLite || (c.QuotaKnown && c.QuotaPct <= floorPct) {
			continue
		}
		if !found || cmp.Or(
			boolInt(c.IsNextGen)-boolInt(best.IsNextGen),
			cmp.Compare(c.FamilyGen, best.FamilyGen),
			cmp.Compare(c.ThinkingScore, best.ThinkingScore),
			cmp.Compare(c.QuotaPct, best.QuotaPct),
		) > 0 {
			best, found = c, true
		}
	}
	return best, found
}

// FallbackCandidate carries detached Google fallback candidate facts for 3P exhaustion.
type FallbackCandidate struct {
	Index      int
	Rank       int
	Disabled   bool
	Frozen     bool
	Recent429s int
	Avoid      bool
	Degraded   bool
	QuotaKnown bool
	QuotaPct   float64
	IsWTU      bool
}

// SelectGoogleFallbackFor3P picks the best healthy Google fallback candidate via Fari 5.
func SelectGoogleFallbackFor3P(primary, backup []FallbackCandidate, targetRank int, softFloorPct float64) (FallbackCandidate, bool) {
	toF5 := func(cands []FallbackCandidate, tag int64) []F5FallbackCandidate {
		out := make([]F5FallbackCandidate, 0, min(len(cands), 64))
		for i, c := range cands {
			if len(out) >= 64 {
				break
			}
			out = append(out, F5FallbackCandidate{
				Index:      int64(i) + tag,
				Rank:       int64(c.Rank),
				Disabled:   c.Disabled,
				Frozen:     c.Frozen,
				Recent429s: int64(c.Recent429s),
				Avoid:      c.Avoid,
				Degraded:   c.Degraded,
				QuotaKnown: c.QuotaKnown,
				QuotaPct:   finiteFloat(c.QuotaPct),
				IsWtu:      c.IsWTU,
			})
		}
		return out
	}
	opt, err := TryAppSelectGoogleFallbackFor3p(toF5(primary, 0), toF5(backup, 1000), int64(targetRank), finiteFloat(softFloorPct))
	if err != nil || !opt.Some {
		return FallbackCandidate{}, false
	}
	if opt.Val.Index >= 1000 {
		return backup[opt.Val.Index-1000], true
	}
	return primary[opt.Val.Index], true
}

// SpilloverFamilyInput captures detached family-freeze facts for family spillover.
type SpilloverFamilyInput struct {
	CurrentFamily   string
	PreferredFamily string
	IsFrozen        func(family string) bool
}

// SelectSpilloverFamily chooses an unfrozen alternate family via Fari 5.
func SelectSpilloverFamily(in SpilloverFamilyInput) string {
	isFrozen := func(fam string) bool { return in.IsFrozen != nil && in.IsFrozen(fam) }
	curFam := clampStr(strings.ToLower(strings.TrimSpace(in.CurrentFamily)), 32)
	pref := clampStr(strings.ToLower(strings.TrimSpace(in.PreferredFamily)), 32)
	target, err := TryAppSelectSpilloverTarget(curFam, pref, pref != "" && isFrozen(pref), isFrozen(curFam))
	if err != nil || target == "" || isFrozen(target) {
		return ""
	}
	return target
}

// PreferTwoToOneAnthropic reports whether latency asymmetry warrants a 2:1 Anthropic verifier slot ratio via Fari 5.
func PreferTwoToOneAnthropic(numVerifiers int, hasAnthropic, hasGoogle bool, anthEMAMs, googleEMAMs float64) bool {
	if res, err := TryAppPreferTwoToOneAnthropic(int64(numVerifiers), hasAnthropic, hasGoogle, finiteFloat(anthEMAMs), finiteFloat(googleEMAMs)); err == nil {
		return res
	}
	return numVerifiers >= 3 && hasAnthropic && hasGoogle && anthEMAMs > 1.8*googleEMAMs
}

// VerifierFamilyForSlot assigns alternating or 2:1 Anthropic verifier families via Fari 5.
func VerifierFamilyForSlot(verifierSlot, totalVerifiers int, preferTwoToOne bool) string {
	if res, err := TryAppVerifierFamilyForSlot(int64(verifierSlot), preferTwoToOne); err == nil {
		return res
	}
	if (preferTwoToOne && (verifierSlot%3) != 2) || (!preferTwoToOne && (verifierSlot%2) == 0) {
		return "anthropic"
	}
	return "google"
}
