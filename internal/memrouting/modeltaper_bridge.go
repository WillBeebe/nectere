package memrouting

import (
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/memrouting/internal/rules"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

// CallerPolicy captures authoritative Nectere runtime constraints that Memoria
// advisory routing and tapering can NEVER weaken or override.
type CallerPolicy struct {
	PinnedModel      string
	StrictModelPin   bool
	HasActiveLease   bool
	LeaseID          string
	WitnessFamily    string
	ExcludedFamilies []string
	NodeSelector     map[string]string
}

// CandidateSpec describes an available model candidate and its host placement metadata.
type CandidateSpec struct {
	Model      string
	Family     string
	NodeLabels map[string]string
	Healthy    bool
}

// AdvisoryRouteCandidate holds one scored candidate alongside authoritative guard flags.
type AdvisoryRouteCandidate struct {
	Model        string
	Family       string
	LifetimeRate float64
	RecentRate   float64
	Hits         int64
	Total        int64
	RecentHits   int64
	RecentTotal  int64
	Pooled       bool
	Shifted      bool
	Eligible     bool
	GuardReason  string
	TaperAdvice  modeltaper.Advice
	PairKV       modeltaper.KVStatus
}

// AdvisoryRouteRanking is the complete non-authoritative routing recommendation
// produced by memrouting for a domain and modeltaper.State.
type AdvisoryRouteRanking struct {
	Domain            string
	VersionPin        string
	PreferredModel    string
	ProbeSuggested    bool
	ProbeModel        string
	Shifted           bool
	Abstained         bool
	Reason            string
	OverriddenByGuard bool
	GuardReason       string
	Ranked            []AdvisoryRouteCandidate
}

// AdvisoryTaperHint bridges memrouting domain/shift signals with internal/modeltaper
// read-only catalog evaluations without mutating overlays or overriding strict pins.
type AdvisoryTaperHint struct {
	Domain            string
	CurrentModel      string
	SuggestedModel    string
	VersionPin        string
	TaperAdvice       modeltaper.Advice
	KVStatus          modeltaper.KVStatus
	KVReason          string
	AllowKVReuse      bool
	RecommendHold     bool
	RecommendStep     bool
	Shifted           bool
	Abstained         bool
	OverriddenByGuard bool
	GuardReason       string
	Reason            string
}

func familyExcluded(family string, excluded []string) bool {
	f := strings.ToLower(strings.TrimSpace(family))
	if f == "" {
		return false
	}
	for _, ex := range excluded {
		if strings.ToLower(strings.TrimSpace(ex)) == f {
			return true
		}
	}
	return false
}

func candidateGuard(c CandidateSpec, pol CallerPolicy) (bool, string) {
	if !ValidToken(c.Model) {
		return false, "invalid_model"
	}
	if familyExcluded(c.Family, pol.ExcludedFamilies) {
		return false, "cross_family_witness_separation"
	}
	if !MatchesNodeSelector(c.NodeLabels, pol.NodeSelector) {
		return false, "node_selector"
	}
	if !c.Healthy {
		return false, "unhealthy"
	}
	strict := pol.StrictModelPin && pol.PinnedModel != "" && c.Model != pol.PinnedModel
	allowed, err := rules.GuardAllowsAdvisory(strict, false, true, true)
	if err != nil || !allowed {
		return false, "strict_model_pin"
	}
	return true, ""
}

func evalCatalogReadOnly(cat *modeltaper.Catalog, from, to string, st modeltaper.State) (modeltaper.Advice, modeltaper.KVStatus, string) {
	if cat == nil {
		return modeltaper.Advice{State: st, Reason: "taper catalog unavailable"}, policy.KVUnknown, ""
	}
	adv := cat.Evaluate(to, st)
	kv, kvReason, _ := cat.PairKV(from, to)
	return adv, kv, kvReason
}

// RankRoutes evaluates candidates for domain against pinned/live outcomes and
// internal/modeltaper, strictly obeying strict_model_pin, cross-family witness
// separation, and node_selector constraints.
func (a *Advisor) RankRoutes(domain string, candidates []CandidateSpec, incumbent string, st modeltaper.State, pol CallerPolicy) AdvisoryRouteRanking {
	out := AdvisoryRouteRanking{
		Domain:     domain,
		VersionPin: a.VersionPin(),
	}
	if a == nil || !ValidToken(domain) || len(candidates) == 0 {
		out.Abstained = true
		out.Reason = "invalid_request"
		return out
	}

	okPin, err := rules.AdviseOk(a.IsPinned(), false, a.pinErr != nil, true)
	if err != nil || !okPin {
		out.Abstained = true
		out.Reason = "unpinned_or_tampered_snapshot"
		if pol.StrictModelPin && pol.PinnedModel != "" {
			out.PreferredModel = pol.PinnedModel
			out.OverriddenByGuard = true
			out.GuardReason = "strict_model_pin"
		}
		return out
	}

	ranked := make([]AdvisoryRouteCandidate, 0, len(candidates))
	eligibleNames := make([]string, 0, len(candidates))
	seen := make(map[string]bool, len(candidates))
	anyGuard := ""

	for _, cand := range candidates {
		if seen[cand.Model] {
			continue
		}
		seen[cand.Model] = true
		elig, guard := candidateGuard(cand, pol)
		if !elig && anyGuard == "" {
			anyGuard = guard
		}
		prof, _ := a.Domains.Profile(domain, cand.Model, RecentWindowWidth)
		adv, kv, _ := evalCatalogReadOnly(a.Catalog, incumbent, cand.Model, st)
		ranked = append(ranked, AdvisoryRouteCandidate{
			Model:        cand.Model,
			Family:       cand.Family,
			LifetimeRate: prof.LifetimeRate(),
			RecentRate:   prof.RecentRate(),
			Hits:         prof.Hits,
			Total:        prof.Total,
			RecentHits:   prof.RecentHits,
			RecentTotal:  prof.RecentTotal,
			Pooled:       prof.Pooled,
			Shifted:      prof.Shifted,
			Eligible:     elig,
			GuardReason:  guard,
			TaperAdvice:  adv,
			PairKV:       kv,
		})
		if prof.Shifted && cand.Model == incumbent {
			out.Shifted = true
		}
		if elig {
			eligibleNames = append(eligibleNames, cand.Model)
		}
	}

	slices.SortStableFunc(ranked, func(x, y AdvisoryRouteCandidate) int {
		if x.Eligible != y.Eligible {
			if x.Eligible {
				return -1
			}
			return 1
		}
		xr, yr := x.RecentRate, y.RecentRate
		if x.Pooled || x.RecentTotal == 0 {
			xr = x.LifetimeRate
		}
		if y.Pooled || y.RecentTotal == 0 {
			yr = y.LifetimeRate
		}
		if xr > yr {
			return -1
		}
		if xr < yr {
			return 1
		}
		return strings.Compare(x.Model, y.Model)
	})
	out.Ranked = ranked

	// Strict pin is authoritative: Memoria may rank telemetry, but never overrides it.
	if pol.StrictModelPin && pol.PinnedModel != "" {
		out.PreferredModel = pol.PinnedModel
		out.OverriddenByGuard = true
		out.GuardReason = "strict_model_pin"
		out.Reason = "authoritative strict_model_pin preserved"
		return out
	}

	if len(eligibleNames) == 0 {
		out.Abstained = true
		out.OverriddenByGuard = anyGuard != ""
		out.GuardReason = anyGuard
		out.Reason = "no_eligible_candidates"
		return out
	}

	incForChoose := ""
	margin := 0
	width := RecentWindowWidth
	if incumbent != "" && slices.Contains(eligibleNames, incumbent) {
		if p, perr := a.Domains.Profile(domain, incumbent, RecentWindowWidth); perr == nil && !p.Pooled && p.RecentTotal == RecentWindowWidth {
			incForChoose = incumbent
			margin = 3
		}
	}
	ch, err := a.Domains.Choose(domain, eligibleNames, width, incForChoose, margin)
	if err != nil || ch.Abstained || ch.Source == "" {
		if incumbent != "" && slices.Contains(eligibleNames, incumbent) {
			out.PreferredModel = incumbent
			out.Reason = "baseline_incumbent_retained"
			return out
		}
		out.Abstained = true
		out.Reason = "abstain_cold_or_tied"
		if anyGuard != "" {
			out.OverriddenByGuard = true
			out.GuardReason = anyGuard
		}
		return out
	}

	out.PreferredModel = ch.Source
	out.Shifted = out.Shifted || ch.Shifted
	if anyGuard != "" {
		out.OverriddenByGuard = true
		out.GuardReason = anyGuard
	}
	out.Reason = ch.Reason
	return out
}

// BuildTaperHint produces a read-only AdvisoryTaperHint bridging internal/modeltaper
// evaluations with domain shift signals while honoring strict_model_pin and
// cross-family witness separation.
func (a *Advisor) BuildTaperHint(domain, currentModel, targetModel string, st modeltaper.State, pol CallerPolicy) AdvisoryTaperHint {
	out := AdvisoryTaperHint{
		Domain:         domain,
		CurrentModel:   currentModel,
		SuggestedModel: currentModel,
		VersionPin:     a.VersionPin(),
	}
	if a == nil || !ValidToken(domain) || !ValidToken(currentModel) || !ValidToken(targetModel) || !st.Valid() {
		out.Abstained = true
		out.RecommendHold = true
		out.Reason = "invalid_taper_hint_input"
		return out
	}

	if !a.IsPinned() || a.pinErr != nil {
		out.Abstained = true
		out.RecommendHold = true
		out.Reason = "unpinned_or_tampered_snapshot"
		return out
	}

	adv, kv, kvReason := evalCatalogReadOnly(a.Catalog, currentModel, targetModel, st)
	out.TaperAdvice = adv
	out.KVStatus = kv
	out.KVReason = kvReason
	out.AllowKVReuse = kv == policy.KVPreserve || adv.Action == policy.ActionPreserveKV

	strictConflict := pol.StrictModelPin && targetModel != currentModel
	witnessConflict := familyExcluded(pol.WitnessFamily, pol.ExcludedFamilies)
	allowed, gerr := rules.GuardAllowsAdvisory(strictConflict, witnessConflict, true, true)
	if gerr != nil || !allowed {
		out.OverriddenByGuard = true
		out.RecommendHold = true
		out.SuggestedModel = currentModel
		if pol.PinnedModel != "" && pol.StrictModelPin {
			out.SuggestedModel = pol.PinnedModel
		}
		if witnessConflict {
			out.GuardReason = "cross_family_witness_separation"
		} else {
			out.GuardReason = "strict_model_pin"
		}
		out.Reason = "authoritative guard prevented taper change"
		return out
	}

	if a.Catalog == nil {
		out.Abstained = true
		out.RecommendHold = true
		out.Reason = "taper_catalog_unavailable"
		return out
	}

	shifted, _ := a.Domains.DetectShift(domain, currentModel, DefaultShiftMinRecent)
	out.Shifted = shifted

	if st.Direction == "up" {
		out.SuggestedModel = targetModel
		out.RecommendStep = adv.Allowed
		out.Reason = adv.Reason
		return out
	}

	if !adv.Allowed || adv.Action == policy.ActionKeep {
		out.RecommendHold = true
		out.SuggestedModel = currentModel
		out.Reason = adv.Reason
		return out
	}

	out.RecommendStep = true
	out.SuggestedModel = targetModel
	out.Reason = adv.Reason
	if shifted {
		out.Reason = "shift detected on incumbent; " + adv.Reason
	}
	return out
}
