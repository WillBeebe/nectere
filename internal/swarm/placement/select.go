package placement

import (
	"cmp"
	"strings"

	"github.com/WillBeebe/nectere/internal/swarm/model"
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

// InferTargetTier resolves the canonical target cost tier for host-catalog
// selection (Codex, Claude, OpenCode, Cursor).
func InferTargetTier(req TargetTierRequest) string {
	wideWorker := req.AllowWidthDowngrade && req.Role == model.RoleWorker && req.WorkerWidth >= 6
	if tier := NormalizeCostTier(req.CostTier); tier != "" {
		if wideWorker && tier == CostTierComplex {
			return CostTierStandard
		}
		return tier
	}
	low := strings.ToLower(strings.TrimSpace(req.Requested))
	if strings.HasPrefix(low, "auto:") {
		if tier := NormalizeCostTier(strings.TrimPrefix(low, "auto:")); tier != "" {
			return tier
		}
	}
	if IsLiteCascadeQuery(req.Requested) {
		return CostTierTrivial
	}
	if req.CanonicalRank > 0 {
		tier := CostTierFromRank(req.CanonicalRank)
		if wideWorker && tier == CostTierComplex {
			return CostTierStandard
		}
		return tier
	}
	if req.HostModelRank > 0 {
		return CostTierFromRank(req.HostModelRank)
	}
	if tier := QuotaClassDefaultTier(req.QuotaClass); tier != "" {
		if wideWorker && tier == CostTierComplex {
			return CostTierStandard
		}
		return tier
	}
	if strings.EqualFold(strings.TrimSpace(req.Role), model.RoleCoordinator) {
		return CostTierCritical
	}
	if strings.EqualFold(strings.TrimSpace(req.Role), model.RoleVerifier) {
		return CostTierComplex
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
// cutoff, and (when !allowDegraded) not congestion-degraded.
func CandidateHealthy(c ModelCandidate, allowDegraded bool) bool {
	res, err := DecideCandidateHealthy(DecideCandidateHealthyInput{
		Disabled:      fariBoolGlyph(c.Disabled),
		BucketFrozen:  fariBoolGlyph(c.BucketFrozen),
		Recent429s:    uint64(max(0, c.Recent429s)),
		Degraded:      fariBoolGlyph(c.Degraded),
		AllowDegraded: fariBoolGlyph(allowDegraded),
	})
	return err == nil && res == "yes"
}

func effectiveCandidateQuota(c ModelCandidate) float64 {
	if c.QuotaKnown {
		return c.QuotaPct
	}
	return 100.0
}

// CompareModelCandidates compares two candidates by affinity, optional host tie-breaker,
// remaining quota percentage, and lexicographically smaller Enum.
func CompareModelCandidates(a, b ModelCandidate, extraCmp func(a, b ModelCandidate) int) int {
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

// PickBestAtRank selects the highest-priority eligible candidate at targetRank.
func PickBestAtRank(candidates []ModelCandidate, targetRank int, respectAvoid, disallowDegraded bool, extraCmp func(a, b ModelCandidate) int) (ModelCandidate, bool) {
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

// SelectForTier selects the best candidate across TierRankOrder(tier) using DefaultTierPasses.
func SelectForTier(candidates []ModelCandidate, tier string, extraCmp func(a, b ModelCandidate) int) (ModelCandidate, bool) {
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

// SelectVertical selects the next higher-rank candidate up to maxRank.
// When jumpToCeiling is true, it walks passes outermost and ranks descending from maxRank;
// otherwise it walks ranks ascending from max(2, curRank+1) and DefaultTierPasses innermost.
func SelectVertical(candidates []ModelCandidate, curRank, maxRank int, jumpToCeiling bool, extraCmp func(a, b ModelCandidate) int) (best ModelCandidate, selectedRank int, degradedFallback bool, ok bool) {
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

// AnnealTargetRanks returns the ordered downward target ranks and minimum allowed rank
// for top-down intelligence annealing.
func AnnealTargetRanks(curRank int, taskTier, quotaClass string, readOnly, allowLiteFloor bool) (ranks []int, minRank int) {
	if curRank <= 1 {
		return nil, 1
	}
	normTier := NormalizeCostTier(taskTier)
	allowTrivial := allowLiteFloor || readOnly || normTier == CostTierTrivial ||
		(normTier == "" && strings.EqualFold(strings.TrimSpace(quotaClass), model.QuotaClassTrivial))
	minRank = 2
	if allowTrivial {
		minRank = 1
	}
	if curRank <= minRank {
		return nil, minRank
	}
	targetRanks := []int{2}
	if curRank >= 4 {
		targetRanks = []int{2, 3}
	}
	if allowTrivial && curRank == 2 {
		targetRanks = []int{1}
	} else if allowTrivial {
		targetRanks = append(targetRanks, 1)
	}
	return targetRanks, minRank
}

// SelectAnneal selects the best downward anneal candidate across AnnealTargetRanks.
func SelectAnneal(candidates []ModelCandidate, curRank int, taskTier, quotaClass string, readOnly, allowLiteFloor bool, extraCmp func(a, b ModelCandidate) int) (best ModelCandidate, selectedRank int, ok bool) {
	targetRanks, minRank := AnnealTargetRanks(curRank, taskTier, quotaClass, readOnly, allowLiteFloor)
	if len(targetRanks) == 0 {
		return ModelCandidate{}, 0, false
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

// SelectHighestLite picks the highest-ranked enabled lite candidate with headroom
// (!QuotaKnown || QuotaPct > floorPct).
func SelectHighestLite(candidates []LiteCandidate, floorPct float64) (LiteCandidate, bool) {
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

// SelectGoogleFallbackFor3P picks the best healthy Google fallback candidate
// across the 6-pass preference ladder (primary/backup x avoid x degraded).
func SelectGoogleFallbackFor3P(primary, backup []FallbackCandidate, targetRank int, softFloorPct float64) (FallbackCandidate, bool) {
	pickFrom := func(cands []FallbackCandidate, noAvoid, noDegraded bool) (FallbackCandidate, bool) {
		var best FallbackCandidate
		bestScore, found := -1e9, false
		for idx, c := range cands {
			if c.Disabled || c.Frozen || c.Recent429s >= 2 ||
				(noAvoid && c.Avoid) ||
				(noDegraded && c.Degraded) {
				continue
			}
			quota := 100.0
			if c.QuotaKnown {
				quota = c.QuotaPct
			}
			score := quota - float64(idx)*5.0
			if c.Rank == targetRank {
				score += 25.0
			}
			if c.IsWTU && quota <= softFloorPct {
				score -= 20.0
			}
			if !found || score > bestScore {
				best, bestScore, found = c, score, true
			}
		}
		return best, found
	}
	for _, pass := range []struct {
		cands          []FallbackCandidate
		noAvoid, noDeg bool
	}{
		{primary, true, true},
		{primary, true, false},
		{primary, false, true},
		{backup, true, true},
		{primary, false, false},
		{backup, false, false},
	} {
		if picked, ok := pickFrom(pass.cands, pass.noAvoid, pass.noDeg); ok {
			return picked, true
		}
	}
	return FallbackCandidate{}, false
}

// SpilloverFamilyInput captures detached family-freeze facts for family spillover.
type SpilloverFamilyInput struct {
	CurrentFamily   string
	PreferredFamily string
	IsFrozen        func(family string) bool
}

// SelectSpilloverFamily chooses an unfrozen alternate family when the current or
// preferred family is frozen or differs from the current family.
func SelectSpilloverFamily(in SpilloverFamilyInput) string {
	isFrozen := func(fam string) bool {
		return in.IsFrozen != nil && in.IsFrozen(fam)
	}
	curFam := strings.ToLower(strings.TrimSpace(in.CurrentFamily))
	pref := strings.ToLower(strings.TrimSpace(in.PreferredFamily))
	target := ""
	switch {
	case pref != "" && isFrozen(pref):
		target = crossFamilyPairs[pref]
	case pref != "" && pref != curFam:
		target = pref
	case isFrozen(curFam):
		target = crossFamilyPairs[curFam]
	default:
		return ""
	}
	if target == "" || isFrozen(target) {
		return ""
	}
	return target
}

// PreferTwoToOneAnthropic reports whether latency asymmetry (>= 3 verifiers and
// Anthropic EMA > 1.8x Google EMA) warrants a 2:1 Anthropic verifier slot ratio.
func PreferTwoToOneAnthropic(numVerifiers int, hasAnthropic, hasGoogle bool, anthEMAMs, googleEMAMs float64) bool {
	return numVerifiers >= 3 && hasAnthropic && hasGoogle && anthEMAMs > 1.8*googleEMAMs
}

// VerifierFamilyForSlot assigns alternating ("anthropic"/"google") or 2:1 Anthropic
// verifier families across verifier slots to maintain cross-family diversity.
func VerifierFamilyForSlot(verifierSlot, totalVerifiers int, preferTwoToOne bool) string {
	if (preferTwoToOne && verifierSlot%3 != 2) || (!preferTwoToOne && verifierSlot%2 == 0) {
		return "anthropic"
	}
	return "google"
}
