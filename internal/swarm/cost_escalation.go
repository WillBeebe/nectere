package swarm

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

// Vertical Capability Escalation (SelectNextVerticalRung)
type VerticalEscalationRequest struct {
	CurrentEnum              string
	CurrentLabel             string
	CurrentRequested         string
	Role                     string
	QuotaClass               string
	ModelProfile             string
	MaxRank                  int
	JumpToCeiling            bool
	RequireStrictCrossFamily bool
	AvoidCheckpoints         []string
	CustomLadder             []string
	Models                   []lsclient.ModelInfo
	Buckets                  *BucketQuotaController
	Congestion               CongestionSnapshot
}

// SelectNextVerticalRung picks the next healthy higher-capability model rung.
func SelectNextVerticalRung(req VerticalEscalationRequest) (alias, enum, label, family, note string, fallbackFrom3P, ok bool) {
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), bucketsModelProfile(req.Buckets))
	if req.ModelProfile == "" && effProfile != "" {
		req.ModelProfile = effProfile
	}
	hasCatalog := len(req.Models) > 0
	curEnum, curLabel, curReq := strings.TrimSpace(req.CurrentEnum), strings.TrimSpace(req.CurrentLabel), strings.TrimSpace(req.CurrentRequested)
	idSeed := nonEmpty(curEnum, nonEmpty(curLabel, curReq))
	if len(req.CustomLadder) > 0 && slices.Equal(req.CustomLadder, DefaultClaudeEscalationLadder) {
		return selectNextClaudeVerticalRung(req)
	}
	if len(req.CustomLadder) > 0 && slices.Equal(req.CustomLadder, DefaultOpenCodeEscalationLadder) {
		return selectNextOpenCodeVerticalRung(req)
	}
	if len(req.CustomLadder) > 0 && slices.Equal(req.CustomLadder, DefaultCursorEscalationLadder) {
		return selectNextCursorVerticalRung(req)
	}
	claudeCustom := len(req.CustomLadder) == 0 ||
		isDefaultEscalationLadder(req.CustomLadder) ||
		(!slices.ContainsFunc(req.CustomLadder, hasNonClaudeModelMarker) && slices.ContainsFunc(req.CustomLadder, IsClaudeModelID))
	if claudeCustom && (IsClaudeModelCatalog(req.Models, effProfile) ||
		(!hasCatalog && (strings.EqualFold(effProfile, "claude") || (effProfile == "" && IsClaudeModelID(idSeed))))) {
		return selectNextClaudeVerticalRung(req)
	}
	openCodeCustom := len(req.CustomLadder) == 0 ||
		isDefaultEscalationLadder(req.CustomLadder) ||
		slices.ContainsFunc(req.CustomLadder, IsOpenCodeModelID)
	if openCodeCustom && (IsOpenCodeModelCatalog(req.Models, effProfile) ||
		(!hasCatalog && (strings.EqualFold(effProfile, "opencode") || (effProfile == "" && IsOpenCodeModelID(idSeed))))) {
		return selectNextOpenCodeVerticalRung(req)
	}
	if IsCursorModelCatalog(req.Models, effProfile) ||
		(!hasCatalog && (strings.EqualFold(effProfile, "cursor") || (effProfile == "" && IsCursorModelID(idSeed)))) {
		return selectNextCursorVerticalRung(req)
	}
	if !strings.EqualFold(effProfile, "cursor") && !strings.EqualFold(effProfile, "claude") && !strings.EqualFold(effProfile, "opencode") &&
		(IsCodexModelCatalog(req.Models) || (!hasCatalog && isCodexModelRef(curEnum, curLabel, curReq))) {
		return selectNextCodexVerticalRung(req)
	}
	eval := buildCascadeEvalContextWithProfile(req.Models, req.Buckets, req.Congestion, time.Time{}, effProfile)
	prof := eval.prof
	if curEnum == "" && curReq != "" {
		if e, found := prof.lookup(curReq); found {
			curEnum, curLabel = e.enum, nonEmpty(curLabel, e.label)
		}
	}
	curRank := prof.inferCostRank(curLabel, curEnum, curReq)
	curFam := prof.autoEnrollModel(lsclient.ModelInfo{ModelEnum: curEnum, Label: curLabel}).family
	if curFam == "other" && curReq != "" {
		curFam = inferModelFamily(curLabel, curEnum, curReq)
	}
	maxRank := 4
	if req.MaxRank > 0 && req.MaxRank < maxRank {
		maxRank = req.MaxRank
	}
	isAvailable := func(en string, overflowOnly bool) (lsclient.ModelInfo, bool) {
		if !hasCatalog {
			if e, found := prof.lookup(en); found {
				return lsclient.ModelInfo{ModelEnum: e.enum, Label: e.label}, true
			}
			return lsclient.ModelInfo{}, false
		}
		m, found := eval.modelByEnum(en)
		return m, found && eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, false, overflowOnly)
	}
	isHealthy := func(m lsclient.ModelInfo) bool { return !req.Congestion.IsDegraded(m.ModelEnum, m.Label) }
	pickGoogle := func(enums []string, wantHealthy bool) (lsclient.ModelInfo, string, bool) {
		for _, en := range enums {
			if m, avail := isAvailable(en, false); avail && !strings.EqualFold(en, curEnum) && (!wantHealthy || isHealthy(m)) {
				return m, prof.canonicalAliasForModel(m), true
			}
		}
		return lsclient.ModelInfo{}, "", false
	}
	pickAnthPeers := func(peers []string, overflowOnly, needHealthy bool) (lsclient.ModelInfo, string, bool) {
		for _, en := range peers {
			if m, avail := isAvailable(en, overflowOnly); avail && (!needHealthy || isHealthy(m)) {
				return m, prof.canonicalAliasForModel(m), true
			}
		}
		return lsclient.ModelInfo{}, "", false
	}
	try3PFallback := func(phase string) (string, string, string, string, string, bool, bool) {
		if curFam != "anthropic" || !hasCatalog || !eval.is3PExhausted() {
			return "", "", "", "", "", false, false
		}
		targetRank := min(curRank, maxRank)
		if req.JumpToCeiling {
			targetRank = maxRank
		}
		if res, fbAlias, found := GoogleFallbackFor3P(targetRank, req.AvoidCheckpoints, req.Models, req.Buckets, req.Congestion); found {
			if prof.inferCostRank(res.Label, res.Enum, fbAlias) <= maxRank {
				return fbAlias, res.Enum, res.Label, "google", fmt.Sprintf("3P exhausted during %s -> equivalent-rank Google fallback %s (%s)", phase, res.Label, fbAlias), true, true
			}
		}
		if req.JumpToCeiling && targetRank != min(curRank, maxRank) {
			if res, fbAlias, found := GoogleFallbackFor3P(min(curRank, maxRank), req.AvoidCheckpoints, req.Models, req.Buckets, req.Congestion); found && prof.inferCostRank(res.Label, res.Enum, fbAlias) <= maxRank {
				return fbAlias, res.Enum, res.Label, "google", fmt.Sprintf("3P exhausted during %s -> equivalent-rank Google fallback %s (%s)", phase, res.Label, fbAlias), true, true
			}
		}
		return "", "", "", "", "", false, false
	}

	if len(req.CustomLadder) > 0 {
		startIdx, matchedCur := 0, false
		for i, rung := range req.CustomLadder {
			rEnum, rLabel, _, _, known := CanonicalModelSpec(rung)
			if strings.EqualFold(strings.TrimSpace(rung), curReq) || (known && ((curEnum != "" && strings.EqualFold(rEnum, curEnum)) || (curLabel != "" && strings.EqualFold(rLabel, curLabel)))) {
				startIdx, matchedCur = i+1, true
				break
			}
		}
		var fb *[4]string
		if req.JumpToCeiling {
			for i := len(req.CustomLadder) - 1; i >= startIdx; i-- {
				rung := strings.TrimSpace(req.CustomLadder[i])
				if rung == "" {
					continue
				}
				nEnum, nLabel, nFam, nRank, known := resolveModelOrInfer(rung)
				if (curEnum != "" && strings.EqualFold(nEnum, curEnum)) || (!matchedCur && nRank <= curRank) || (req.MaxRank > 0 && nRank > req.MaxRank) {
					continue
				}
				m, avail := isAvailable(nEnum, !UsesVerifierReserve(req.QuotaClass, req.Role) && nFam == "anthropic")
				if !avail {
					if hasCatalog || known {
						continue
					}
					m = lsclient.ModelInfo{ModelEnum: nEnum, Label: nLabel}
				}
				m.Label = nonEmpty(m.Label, nLabel)
				if isHealthy(m) {
					return rung, m.ModelEnum, m.Label, nFam, "jump-to-ceiling escalation on custom ladder -> " + rung, false, true
				}
				if fb == nil {
					fb = &[4]string{rung, m.ModelEnum, m.Label, nFam}
				}
			}
			if fb != nil {
				return fb[0], fb[1], fb[2], fb[3], "jump-to-ceiling escalation on custom ladder (degraded fallback) -> " + fb[0], false, true
			}
			return "", "", "", "", "", false, false
		}
		for _, raw := range req.CustomLadder[startIdx:] {
			rung := strings.TrimSpace(raw)
			if rung == "" {
				continue
			}
			nEnum, nLabel, nFam, nRank, known := resolveModelOrInfer(rung)
			if (curEnum != "" && strings.EqualFold(nEnum, curEnum)) || (!matchedCur && nRank <= curRank) || (req.MaxRank > 0 && nRank > req.MaxRank) {
				continue
			}
			m, avail := isAvailable(nEnum, !UsesVerifierReserve(req.QuotaClass, req.Role) && nFam == "anthropic")
			if !avail {
				if hasCatalog || known {
					continue
				}
				m = lsclient.ModelInfo{ModelEnum: nEnum, Label: nLabel}
			}
			m.Label = nonEmpty(m.Label, nLabel)
			if isHealthy(m) {
				return rung, m.ModelEnum, m.Label, nFam, "vertical escalation on custom ladder -> " + rung, false, true
			}
			if fb == nil {
				fb = &[4]string{rung, m.ModelEnum, m.Label, nFam}
			}
		}
		if fb != nil {
			return fb[0], fb[1], fb[2], fb[3], "vertical escalation on custom ladder (degraded fallback) -> " + fb[0], false, true
		}
		return "", "", "", "", "", false, false
	}

	if UsesVerifierReserve(req.QuotaClass, req.Role) {
		if curFam == "anthropic" {
			if hasCatalog && eval.is3PExhausted() {
				if req.RequireStrictCrossFamily {
					return "", "", "", "", ErrStrictCrossFamilyExhausted.Error(), false, false
				}
				return try3PFallback("verifier escalation")
			}
			ladder := prof.anthVerifierLadder
			start := len(ladder)
			for i, step := range ladder {
				if strings.EqualFold(step.enum, curEnum) {
					start = i + 1
					break
				}
				if step.rank > curRank && start == len(ladder) {
					start = i
				}
			}
			if req.JumpToCeiling {
				var fb *[4]string
				for i := len(ladder) - 1; i >= start; i-- {
					step := ladder[i]
					if req.MaxRank > 0 && step.rank > req.MaxRank {
						continue
					}
					var peerEnums []string
					for _, p := range prof.opCMap[strings.ToUpper(step.enum)] {
						peerEnums = append(peerEnums, p.enum)
					}
					if m, avail := isAvailable(step.enum, false); avail {
						if isHealthy(m) {
							return step.alias, m.ModelEnum, m.Label, "anthropic", "verifier jump-to-ceiling escalation -> " + step.alias, false, true
						}
						if bv := eval.bucketOfModel(m); bv == nil || !bv.quotaKnown || bv.quotaPct > DefaultUpWeight3PFloorPct {
							if pm, pal, pok := pickAnthPeers(peerEnums, false, true); pok {
								return pal, pm.ModelEnum, pm.Label, "anthropic", "verifier jump-to-ceiling escalation (3P degraded, > 40%) -> " + pal, false, true
							}
						}
						if fb == nil {
							fb = &[4]string{step.alias, m.ModelEnum, m.Label, "verifier jump-to-ceiling escalation (degraded fallback) -> " + step.alias}
						}
						continue
					}
					if hasCatalog && allPrimaryAnthropicDisabled(eval) {
						if pm, pal, pok := pickAnthPeers(peerEnums, false, true); pok {
							return pal, pm.ModelEnum, pm.Label, "anthropic", "verifier jump-to-ceiling escalation (3P primary outage) -> " + pal, false, true
						}
						if fb == nil {
							if pm, pal, pok := pickAnthPeers(peerEnums, false, false); pok {
								fb = &[4]string{pal, pm.ModelEnum, pm.Label, "verifier jump-to-ceiling escalation (3P primary outage, degraded fallback) -> " + pal}
							}
						}
					}
				}
				if fb != nil {
					return fb[0], fb[1], fb[2], "anthropic", fb[3], false, true
				}
				return "", "", "", "", "", false, false
			}
			for _, step := range ladder[start:] {
				if req.MaxRank > 0 && step.rank > req.MaxRank {
					continue
				}
				var peerEnums []string
				for _, p := range prof.opCMap[strings.ToUpper(step.enum)] {
					peerEnums = append(peerEnums, p.enum)
				}
				if m, avail := isAvailable(step.enum, false); avail {
					if bv := eval.bucketOfModel(m); !isHealthy(m) && (bv == nil || !bv.quotaKnown || bv.quotaPct > DefaultUpWeight3PFloorPct) {
						if pm, pal, pok := pickAnthPeers(peerEnums, false, true); pok {
							return pal, pm.ModelEnum, pm.Label, "anthropic", "verifier vertical escalation (3P degraded, > 40%) -> " + pal, false, true
						}
					}
					return step.alias, m.ModelEnum, m.Label, "anthropic", "verifier vertical escalation -> " + step.alias, false, true
				}
				if hasCatalog && allPrimaryAnthropicDisabled(eval) {
					if pm, pal, pok := pickAnthPeers(peerEnums, false, false); pok {
						return pal, pm.ModelEnum, pm.Label, "anthropic", "verifier vertical escalation (3P primary outage) -> " + pal, false, true
					}
				}
			}
			return "", "", "", "", "", false, false
		}
		curEntry, curKnown := prof.lookupAny(curEnum, curLabel, curReq)
		proNextVerifierEnums := func() []string {
			var out []string
			for _, en := range prof.googleByRank[4] {
				if e, ok := prof.entryByUpperEnum[strings.ToUpper(en)]; ok && prof.isProNextBucket(e.bucketID) {
					if prof.isOrchestratorModel(en) {
						out = append([]string{en}, out...)
					} else {
						out = append(out, en)
					}
				}
			}
			return out
		}
		if req.JumpToCeiling {
			proNextEnums := proNextVerifierEnums()
			for _, wh := range []bool{true, false} {
				for r := maxRank; r >= max(2, curRank); r-- {
					if r == 4 && (curRank < 4 || (curKnown && !prof.isProNextBucket(curEntry.bucketID))) {
						if m, al, found := pickGoogle(proNextEnums, wh); found {
							return al, m.ModelEnum, m.Label, "google", "google verifier jump-to-ceiling escalation -> " + al, false, true
						}
					}
					if r <= curRank {
						continue
					}
					if m, al, found := pickGoogle(prof.googleByRank[r], wh); found {
						return al, m.ModelEnum, m.Label, "google", "google verifier jump-to-ceiling escalation -> " + al, false, true
					}
				}
			}
			return "", "", "", "", "", false, false
		}
		if curRank == 4 && curKnown && !prof.isProNextBucket(curEntry.bucketID) && (req.MaxRank == 0 || req.MaxRank >= 4) {
			proNextEnums := proNextVerifierEnums()
			for _, wh := range []bool{true, false} {
				if m, al, found := pickGoogle(proNextEnums, wh); found {
					return al, m.ModelEnum, m.Label, "google", "google verifier escalation -> " + al, false, true
				}
			}
		}
		for _, r := range []int{2, 3, 4} {
			if r <= curRank || r > maxRank {
				continue
			}
			for _, wh := range []bool{true, false} {
				if m, al, found := pickGoogle(prof.googleByRank[r], wh); found {
					return al, m.ModelEnum, m.Label, "google", "google verifier escalation -> " + al, false, true
				}
			}
		}
		return "", "", "", "", "", false, false
	}

	if al, en, lb, fm, nt, fb, found := try3PFallback("worker escalation"); found {
		return al, en, lb, fm, nt, fb, true
	}
	if !req.JumpToCeiling && curRank == 1 && hasCatalog && (req.MaxRank == 0 || req.MaxRank >= 2) {
		if curM, found := eval.modelByEnum(curEnum); found {
			curBV := eval.bucketOfModel(curM)
			if curM.Disabled || (curBV != nil && eval.isBucketFrozenForFloor(curBV, LiteQuotaFloorPct())) {
				if m, al, found2 := pickGoogle(prof.googleByRank[2], true); found2 {
					return al, m.ModelEnum, m.Label, "google", "R1 Flash Lite <=5% quota -> Op A bridge to " + al, false, true
				}
			}
		}
	}
	if req.JumpToCeiling {
		for r := maxRank; r >= max(2, curRank+1); r-- {
			if m, al, found := pickGoogle(prof.googleByRank[r], true); found {
				return al, m.ModelEnum, m.Label, "google", fmt.Sprintf("worker jump-to-ceiling escalation R%d->R%d -> %s", curRank, r, al), false, true
			}
			if hasCatalog {
				if m, al, ok := pickAnthPeers(prof.anthPrimaryByRank[r], true, true); ok {
					return al, m.ModelEnum, m.Label, "anthropic", fmt.Sprintf("worker jump-to-ceiling escalation R%d->R%d (all Google R%d unavailable, 3P > 40%% overflow) -> %s", curRank, r, r, al), false, true
				}
				if _, _, anyAnth := pickAnthPeers(prof.anthPrimaryByRank[r], true, false); anyAnth {
					if fm, al, ok := pickAnthPeers(prof.anthPeerByRank[r], true, true); ok {
						return al, fm.ModelEnum, fm.Label, "anthropic", fmt.Sprintf("worker jump-to-ceiling escalation R%d->R%d (3P > 40%% congestion peer) -> %s", curRank, r, al), false, true
					}
				}
			}
		}
		for r := maxRank; r >= max(2, curRank+1); r-- {
			if m, al, found := pickGoogle(prof.googleByRank[r], false); found {
				return al, m.ModelEnum, m.Label, "google", fmt.Sprintf("worker jump-to-ceiling escalation R%d->R%d (degraded fallback) -> %s", curRank, r, al), false, true
			}
		}
		if curFam == "anthropic" && curRank == 4 && maxRank >= 4 {
			for i, step := range prof.anthVerifierLadder {
				if strings.EqualFold(step.enum, curEnum) && i+1 < len(prof.anthVerifierLadder) {
					var fb struct {
						alias string
						m     lsclient.ModelInfo
					}
					for j := len(prof.anthVerifierLadder) - 1; j > i; j-- {
						next := prof.anthVerifierLadder[j]
						if next.rank > maxRank {
							continue
						}
						if m, avail := isAvailable(next.enum, true); avail {
							if isHealthy(m) {
								return next.alias, m.ModelEnum, m.Label, "anthropic", "worker jump-to-ceiling escalation to " + next.alias + " ceiling", false, true
							}
							if fb.alias == "" {
								fb.alias, fb.m = next.alias, m
							}
						}
					}
					if fb.alias != "" {
						return fb.alias, fb.m.ModelEnum, fb.m.Label, "anthropic", "worker jump-to-ceiling escalation to " + fb.alias + " ceiling (degraded fallback)", false, true
					}
					break
				}
			}
		}
		return "", "", "", "", "", false, false
	}
	for r := max(2, curRank+1); r <= maxRank; r++ {
		if m, al, found := pickGoogle(prof.googleByRank[r], true); found {
			return al, m.ModelEnum, m.Label, "google", fmt.Sprintf("worker vertical escalation R%d->R%d -> %s", curRank, r, al), false, true
		}
		if hasCatalog {
			if m, al, ok := pickAnthPeers(prof.anthPrimaryByRank[r], true, true); ok {
				return al, m.ModelEnum, m.Label, "anthropic", fmt.Sprintf("worker vertical escalation R%d->R%d (all Google R%d unavailable, 3P > 40%% overflow) -> %s", curRank, r, r, al), false, true
			}
			if _, _, anyAnth := pickAnthPeers(prof.anthPrimaryByRank[r], true, false); anyAnth {
				if fm, al, ok := pickAnthPeers(prof.anthPeerByRank[r], true, true); ok {
					return al, fm.ModelEnum, fm.Label, "anthropic", fmt.Sprintf("worker vertical escalation R%d->R%d (3P > 40%% congestion peer) -> %s", curRank, r, al), false, true
				}
			}
		}
		if m, al, found := pickGoogle(prof.googleByRank[r], false); found {
			return al, m.ModelEnum, m.Label, "google", fmt.Sprintf("worker vertical escalation R%d->R%d (degraded fallback) -> %s", curRank, r, al), false, true
		}
	}
	if curFam == "anthropic" && curRank == 4 && maxRank >= 4 {
		for i, step := range prof.anthVerifierLadder {
			if strings.EqualFold(step.enum, curEnum) && i+1 < len(prof.anthVerifierLadder) {
				next := prof.anthVerifierLadder[i+1]
				if m, avail := isAvailable(next.enum, true); avail {
					return next.alias, m.ModelEnum, m.Label, "anthropic", "worker escalation to " + next.alias + " ceiling", false, true
				}
				break
			}
		}
	}
	return "", "", "", "", "", false, false
}

func selectBestFlashTrustPair(eval *cascadeEvalContext, req CascadeRequest, pair []cascadeRung, requireAboveSoft bool) (lsclient.ModelInfo, string, bool) {
	if eval == nil || len(pair) == 0 {
		return lsclient.ModelInfo{}, "", false
	}
	prof := eval.prof
	var primFull float64
	primBid := ""
	for _, r := range pair {
		if m, ok := eval.modelByEnum(r.enum); ok {
			primFull = fullBucketTasks(eval, m, req)
			if bv := eval.bucketOfModel(m); bv != nil {
				primBid = bv.meta.BucketID
			}
			break
		}
	}
	var best lsclient.ModelInfo
	bestAlias, bestScore, found := "", -1e9, false
	for _, r := range pair {
		m, ok := eval.modelByEnum(r.enum)
		if !ok || m.Disabled || req.Congestion.IsDegraded(m.ModelEnum, m.Label) {
			continue
		}
		candFloor, candSoft := DefaultHardQuotaFloorPct, requireAboveSoft
		if bv := eval.bucketOfModel(m); requireAboveSoft && bv != nil {
			if prof.isNextModelBucket(bv.meta.BucketID) {
				candSoft = false
			} else if prof.isSecondaryGoogleBucket(bv.meta.BucketID) {
				candFloor, candSoft = DefaultSecondaryScoreFloorPct, false
			}
		}
		if !eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, candFloor, candSoft, false) {
			continue
		}
		score := scoreCascadeCandidate(eval, m, 0, req, primFull, primBid)
		if bv := eval.bucketOfModel(m); bv != nil && prof.isNextModelBucket(bv.meta.BucketID) {
			score += DefaultSecondaryToNextBonus
		}
		if !found || score > bestScore {
			best, bestAlias, bestScore, found = m, r.alias, score, true
		}
	}
	return best, bestAlias, found
}

// Top-Down Lifecycle Intelligence Annealing (SelectNextAnnealRung)
type AnnealingRequest struct {
	CurrentEnum    string
	CurrentLabel   string
	InitialModel   string
	Role           string
	QuotaClass     string
	ModelProfile   string
	WarmLease      bool
	ReadOnly       bool
	TaskCostTier   string
	EstCtxTokens   int
	AnnealStep     int
	MaxAnnealSteps int
	AllowLiteFloor bool
	Models         []lsclient.ModelInfo
	Buckets        *BucketQuotaController
	Congestion     CongestionSnapshot
}

// SelectNextAnnealRung picks the next downward model rung along the Google
// call-metered Flash Trust ladder while preserving cross-family verifiers and
// enforcing the Rank-2 warm-lease floor.
func SelectNextAnnealRung(req AnnealingRequest) (alias, enum, label, family, note string, ok bool) {
	if EffectiveQuotaClass(req.QuotaClass, req.Role) == QuotaClassZeroToken ||
		UsesVerifierReserve(req.QuotaClass, req.Role) ||
		(req.MaxAnnealSteps > 0 && req.AnnealStep >= req.MaxAnnealSteps) {
		return "", "", "", "", "", false
	}
	models := req.Models
	if len(models) == 0 && req.Buckets != nil {
		models = req.Buckets.ModelsSnapshot()
	}
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), bucketsModelProfile(req.Buckets))
	if req.ModelProfile == "" && effProfile != "" {
		req.ModelProfile = effProfile
	}
	curEnum, curLabel := strings.TrimSpace(req.CurrentEnum), strings.TrimSpace(req.CurrentLabel)
	idSeed := nonEmpty(curEnum, nonEmpty(curLabel, req.InitialModel))
	if IsClaudeModelCatalog(models, effProfile) ||
		(len(models) == 0 && (strings.EqualFold(effProfile, "claude") || (effProfile == "" && IsClaudeModelID(idSeed)))) {
		return selectNextClaudeAnnealRung(req, models)
	}
	if IsOpenCodeModelCatalog(models, effProfile) ||
		(len(models) == 0 && (strings.EqualFold(effProfile, "opencode") || (effProfile == "" && IsOpenCodeModelID(idSeed)))) {
		return selectNextOpenCodeAnnealRung(req, models)
	}
	if IsCursorModelCatalog(models, effProfile) ||
		(len(models) == 0 && (strings.EqualFold(effProfile, "cursor") || (effProfile == "" && IsCursorModelID(idSeed)))) {
		return selectNextCursorAnnealRung(req, models)
	}
	if !strings.EqualFold(effProfile, "cursor") && !strings.EqualFold(effProfile, "claude") && !strings.EqualFold(effProfile, "opencode") &&
		(IsCodexModelCatalog(models) || (len(models) == 0 && isCodexModelRef(curEnum, curLabel, req.InitialModel))) {
		return selectNextCodexAnnealRung(req, models)
	}
	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, time.Time{}, effProfile)
	prof := eval.prof
	if curEnum == "" && curLabel != "" {
		if e, found := prof.lookup(curLabel); found {
			curEnum, curLabel = e.enum, e.label
		}
	}
	curRank := prof.inferCostRank(curLabel, curEnum, "")
	if curRank <= 1 {
		return "", "", "", "", "", false
	}
	cascReq := CascadeRequest{Role: req.Role, QuotaClass: req.QuotaClass, WarmLease: req.WarmLease, EstCtxTokens: req.EstCtxTokens, Buckets: req.Buckets, ModelProfile: effProfile, Congestion: req.Congestion, Now: eval.now}
	curDisplay := nonEmpty(nonEmpty(curLabel, curEnum), nonEmpty(req.InitialModel, "current"))
	pickPool := func(rungs []cascadeRung) (lsclient.ModelInfo, string, bool) {
		if len(rungs) == 0 {
			return lsclient.ModelInfo{}, "", false
		}
		if len(models) == 0 {
			if e, known := prof.lookup(rungs[0].enum); known {
				return lsclient.ModelInfo{ModelEnum: e.enum, Label: e.label}, rungs[0].alias, true
			}
			return lsclient.ModelInfo{}, "", false
		}
		for _, aboveSoft := range []bool{true, false} {
			if m, al, found := selectBestFlashTrustPair(eval, cascReq, rungs, aboveSoft); found {
				return m, al, true
			}
		}
		for _, r := range rungs {
			if m, found := eval.modelByEnum(r.enum); found && !m.Disabled && eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, DefaultHardQuotaFloorPct, false, false) {
				return m, r.alias, true
			}
		}
		return lsclient.ModelInfo{}, "", false
	}

	retModel := func(m lsclient.ModelInfo, al, msg string) (string, string, string, string, string, bool) {
		return al, m.ModelEnum, m.Label, prof.autoEnrollModel(m).family, msg, true
	}

	curBid := ""
	if curM, found := eval.modelByEnum(curEnum); found {
		if bv := eval.bucketOfModel(curM); bv != nil {
			curBid = bv.meta.BucketID
		}
	}
	if curBid == "" {
		if e, found := prof.lookupAny(curEnum, curLabel); found {
			curBid = e.bucketID
		}
	}
	curIsFlashTrust := prof.isFlashTrustBucket(curBid)
	curIsWTURank2 := curRank == 2 && (prof.isWTUOffloadBucket(curBid) || prof.isBucketWTU(curBid))

	if curRank >= 4 && !curIsFlashTrust {
		if m, al, found := pickPool(prof.flashTrustRungs); found && !strings.EqualFold(m.ModelEnum, curEnum) {
			return retModel(m, al, fmt.Sprintf("top-down anneal R4->FlashTrust (%s -> %s)", curDisplay, al))
		}
		if m, al, found := pickPool(prof.r2SecondaryFallbackRungs); found && !strings.EqualFold(m.ModelEnum, curEnum) {
			return retModel(m, al, fmt.Sprintf("top-down anneal fallback (%s -> %s)", curDisplay, al))
		}
		return "", "", "", "", "", false
	}
	if curRank == 3 || (curRank >= 4 && curIsFlashTrust) || curIsWTURank2 {
		if m, al, found := pickPool(prof.r2FlashTrustRungs); found && !strings.EqualFold(m.ModelEnum, curEnum) {
			return retModel(m, al, fmt.Sprintf("top-down anneal -> FlashTrust R2 (%s -> %s)", curDisplay, al))
		}
		if curIsWTURank2 {
			return "", "", "", "", "", false
		}
	}

	taskTier := NormalizeCostTier(req.TaskCostTier)
	allowReadOnlyOrTrivial := req.ReadOnly || taskTier == CostTierTrivial || (taskTier == "" && EffectiveQuotaClass(req.QuotaClass, req.Role) == QuotaClassTrivial)
	if !req.AllowLiteFloor && !allowReadOnlyOrTrivial {
		return "", "", "", "", "", false
	}
	if len(models) == 0 {
		if req.WarmLease && !allowReadOnlyOrTrivial {
			return "", "", "", "", "", false
		}
		liteEnum, liteLabel, liteAlias := prof.defaultLiteSpec()
		return liteAlias, liteEnum, liteLabel, "google", fmt.Sprintf("top-down anneal R2->R1 (%s -> %s)", curDisplay, liteAlias), true
	}
	best, found := SelectHighestLiteModel(models, LiteQuotaFloorPct())
	if !found || (req.WarmLease && !allowReadOnlyOrTrivial && !prof.isNextGenLiteModel(best)) {
		return "", "", "", "", "", false
	}
	al := prof.canonicalAliasForModel(best)
	if !strings.EqualFold(al, "flash-lite") && !IsLiteCascadeQuery(al) {
		al = "flash-lite"
	}
	return retModel(best, al, fmt.Sprintf("top-down anneal R2->R1 (%s -> %s)", curDisplay, best.Label))
}
