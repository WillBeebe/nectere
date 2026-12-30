package swarm

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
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
	GuideAllowed             func(enum, label, alias string) bool
	ModelsExplicit           bool
}

// SelectNextVerticalRung picks the next healthy higher-capability model rung.
func SelectNextVerticalRung(req VerticalEscalationRequest) (alias, enum, label, family, note string, fallbackFrom3P, ok bool) {
	if req.ModelsExplicit && len(req.Models) == 0 {
		return "", "", "", "", "", false, false
	}
	if req.GuideAllowed != nil && len(req.Models) > 0 {
		req.Models = applyGuideFilterToModels(req.Models, req.GuideAllowed)
	}
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), bucketsModelProfile(req.Buckets))
	if req.ModelProfile == "" && effProfile != "" {
		req.ModelProfile = effProfile
	}
	hasCatalog := len(req.Models) > 0
	curEnum, curLabel, curReq := strings.TrimSpace(req.CurrentEnum), strings.TrimSpace(req.CurrentLabel), strings.TrimSpace(req.CurrentRequested)
	idSeed := nonEmpty(curEnum, nonEmpty(curLabel, curReq))
	usesReserve := UsesVerifierReserve(req.QuotaClass, req.Role)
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
			if req.ModelsExplicit {
				return lsclient.ModelInfo{}, false
			}
			if e, found := prof.lookup(en); found && guidePermits(req.GuideAllowed, e.enum, e.label, e.alias) {
				return lsclient.ModelInfo{ModelEnum: e.enum, Label: e.label}, true
			}
			return lsclient.ModelInfo{}, false
		}
		m, found := eval.modelByEnum(en)
		return m, found &&
			guidePermits(req.GuideAllowed, m.ModelEnum, m.Label, prof.canonicalAliasForModel(m)) &&
			eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, eval.hardFloorForModel(m), false, overflowOnly)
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
		if !placement.Is3PQuotaFamily(curFam) || !hasCatalog || !eval.is3PExhausted() {
			return "", "", "", "", "", false, false
		}
		targetRank := min(curRank, maxRank)
		if req.JumpToCeiling {
			targetRank = maxRank
		}
		if res, fbAlias, found := googleFallbackFor3PWithGuide(targetRank, req.AvoidCheckpoints, req.Models, req.ModelsExplicit, req.Buckets, req.Congestion, req.GuideAllowed); found {
			if prof.inferCostRank(res.Label, res.Enum, fbAlias) <= maxRank {
				return fbAlias, res.Enum, res.Label, "google", fmt.Sprintf("3P exhausted during %s -> equivalent-rank Google fallback %s (%s)", phase, res.Label, fbAlias), true, true
			}
		}
		if req.JumpToCeiling && targetRank != min(curRank, maxRank) {
			if res, fbAlias, found := googleFallbackFor3PWithGuide(min(curRank, maxRank), req.AvoidCheckpoints, req.Models, req.ModelsExplicit, req.Buckets, req.Congestion, req.GuideAllowed); found && prof.inferCostRank(res.Label, res.Enum, fbAlias) <= maxRank {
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
				m, avail := isAvailable(nEnum, !usesReserve && placement.Is3PQuotaFamily(nFam))
				if !avail {
					if hasCatalog || known || req.ModelsExplicit || !guidePermits(req.GuideAllowed, nEnum, nLabel, rung) {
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
			m, avail := isAvailable(nEnum, !usesReserve && placement.Is3PQuotaFamily(nFam))
			if !avail {
				if hasCatalog || known || req.ModelsExplicit || !guidePermits(req.GuideAllowed, nEnum, nLabel, rung) {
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

	if usesReserve {
		if placement.Is3PQuotaFamily(curFam) {
			if hasCatalog && eval.is3PExhausted() {
				if req.RequireStrictCrossFamily {
					return "", "", "", "", ErrStrictCrossFamilyExhausted.Error(), false, false
				}
				return try3PFallback("verifier escalation")
			}
			ladder := prof.threePVerifierLadderForFamily(curFam)
			famOf := func(m lsclient.ModelInfo) string {
				return nonEmpty(prof.autoEnrollModel(m).family, curFam)
			}
			peersFor := func(step anthVerifierStep) []string {
				var peerEnums []string
				for _, p := range prof.opCMap[strings.ToUpper(step.enum)] {
					peerEnums = append(peerEnums, p.enum)
				}
				for _, rep := range prof.fariReplacementEnums(step.alias, step.enum, step.alias) {
					if !slices.ContainsFunc(peerEnums, func(s string) bool { return strings.EqualFold(s, rep) }) {
						peerEnums = append(peerEnums, rep)
					}
				}
				return peerEnums
			}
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
			primaryAllDisabled := allPrimaryAnthropicDisabled(eval)
			if strings.EqualFold(curFam, "openai") && prof.primaryOpenAICheckpoint != "" {
				primaryAllDisabled = allCheckpointModelsDisabled(eval, prof.primaryOpenAICheckpoint)
			}
			if req.JumpToCeiling {
				var fb *[5]string
				for i := len(ladder) - 1; i >= start; i-- {
					step := ladder[i]
					if req.MaxRank > 0 && step.rank > req.MaxRank {
						continue
					}
					peerEnums := peersFor(step)
					if m, avail := isAvailable(step.enum, false); avail {
						if isHealthy(m) {
							return step.alias, m.ModelEnum, m.Label, famOf(m), "verifier jump-to-ceiling escalation -> " + step.alias, false, true
						}
						if bv := eval.bucketOfModel(m); bv == nil || !bv.quotaKnown || bv.quotaPct > DefaultUpWeight3PFloorPct {
							if pm, pal, pok := pickAnthPeers(peerEnums, false, true); pok {
								return pal, pm.ModelEnum, pm.Label, famOf(pm), "verifier jump-to-ceiling escalation (3P degraded, > 40%) -> " + pal, false, true
							}
						}
						if fb == nil {
							fb = &[5]string{step.alias, m.ModelEnum, m.Label, famOf(m), "verifier jump-to-ceiling escalation (degraded fallback) -> " + step.alias}
						}
						continue
					}
					if hasCatalog && primaryAllDisabled {
						if pm, pal, pok := pickAnthPeers(peerEnums, false, true); pok {
							return pal, pm.ModelEnum, pm.Label, famOf(pm), "verifier jump-to-ceiling escalation (3P primary outage) -> " + pal, false, true
						}
						if fb == nil {
							if pm, pal, pok := pickAnthPeers(peerEnums, false, false); pok {
								fb = &[5]string{pal, pm.ModelEnum, pm.Label, famOf(pm), "verifier jump-to-ceiling escalation (3P primary outage, degraded fallback) -> " + pal}
							}
						}
					}
				}
				if fb != nil {
					return fb[0], fb[1], fb[2], fb[3], fb[4], false, true
				}
				return "", "", "", "", "", false, false
			}
			for _, step := range ladder[start:] {
				if req.MaxRank > 0 && step.rank > req.MaxRank {
					continue
				}
				peerEnums := peersFor(step)
				if m, avail := isAvailable(step.enum, false); avail {
					if bv := eval.bucketOfModel(m); !isHealthy(m) && (bv == nil || !bv.quotaKnown || bv.quotaPct > DefaultUpWeight3PFloorPct) {
						if pm, pal, pok := pickAnthPeers(peerEnums, false, true); pok {
							return pal, pm.ModelEnum, pm.Label, famOf(pm), "verifier vertical escalation (3P degraded, > 40%) -> " + pal, false, true
						}
					}
					return step.alias, m.ModelEnum, m.Label, famOf(m), "verifier vertical escalation -> " + step.alias, false, true
				}
				if hasCatalog && primaryAllDisabled {
					if pm, pal, pok := pickAnthPeers(peerEnums, false, false); pok {
						return pal, pm.ModelEnum, pm.Label, famOf(pm), "verifier vertical escalation (3P primary outage) -> " + pal, false, true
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
					return al, m.ModelEnum, m.Label, "google", fmt.Sprintf("R1 Flash Lite <=%.0f%% quota -> Op A bridge to %s", LiteQuotaFloorPct(), al), false, true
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
		if placement.Is3PQuotaFamily(curFam) && curRank == 4 && maxRank >= 4 {
			ladder := prof.threePVerifierLadderForFamily(curFam)
			for i, step := range ladder {
				if strings.EqualFold(step.enum, curEnum) && i+1 < len(ladder) {
					var fb struct {
						alias string
						m     lsclient.ModelInfo
					}
					for j := len(ladder) - 1; j > i; j-- {
						next := ladder[j]
						if next.rank > maxRank {
							continue
						}
						if m, avail := isAvailable(next.enum, true); avail {
							fam := nonEmpty(prof.autoEnrollModel(m).family, curFam)
							if isHealthy(m) {
								return next.alias, m.ModelEnum, m.Label, fam, "worker jump-to-ceiling escalation to " + next.alias + " ceiling", false, true
							}
							if fb.alias == "" {
								fb.alias, fb.m = next.alias, m
							}
						}
					}
					if fb.alias != "" {
						fam := nonEmpty(prof.autoEnrollModel(fb.m).family, curFam)
						return fb.alias, fb.m.ModelEnum, fb.m.Label, fam, "worker jump-to-ceiling escalation to " + fb.alias + " ceiling (degraded fallback)", false, true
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
	if placement.Is3PQuotaFamily(curFam) && curRank == 4 && maxRank >= 4 {
		ladder := prof.threePVerifierLadderForFamily(curFam)
		for i, step := range ladder {
			if strings.EqualFold(step.enum, curEnum) && i+1 < len(ladder) {
				next := ladder[i+1]
				if m, avail := isAvailable(next.enum, true); avail {
					fam := nonEmpty(prof.autoEnrollModel(m).family, curFam)
					return next.alias, m.ModelEnum, m.Label, fam, "worker escalation to " + next.alias + " ceiling", false, true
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
		if !ok || m.Disabled || !guidePermits(req.GuideAllowed, m.ModelEnum, m.Label, r.alias) || req.Congestion.IsDegraded(m.ModelEnum, m.Label) {
			continue
		}
		candFloor, candSoft := eval.hardFloorForModel(m), requireAboveSoft
		if bv := eval.bucketOfModel(m); requireAboveSoft && bv != nil {
			if prof.isNextModelBucket(bv.meta.BucketID) {
				candSoft = false
			} else if prof.isSecondaryGoogleBucket(bv.meta.BucketID) {
				candFloor, candSoft = max(eval.hardFloorForModel(m), DefaultSecondaryScoreFloorPct), false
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
	GuideAllowed   func(enum, label, alias string) bool
	ModelsExplicit bool
}

// SelectNextAnnealRung picks the next downward model rung along the Google
// call-metered Flash Trust ladder while preserving cross-family verifiers and
// enforcing the Rank-2 warm-lease floor.
func SelectNextAnnealRung(req AnnealingRequest) (alias, enum, label, family, note string, ok bool) {
	quota := resolveMemberQuota(req.QuotaClass, req.Role)
	if quota.ZeroTokenExec || quota.UsesReserve ||
		(req.MaxAnnealSteps > 0 && req.AnnealStep >= req.MaxAnnealSteps) {
		return "", "", "", "", "", false
	}
	models := req.Models
	if req.ModelsExplicit && len(models) == 0 {
		return "", "", "", "", "", false
	}
	if !req.ModelsExplicit && len(models) == 0 && req.Buckets != nil {
		models = req.Buckets.ModelsSnapshot()
	}
	if req.GuideAllowed != nil && len(models) > 0 {
		models = applyGuideFilterToModels(models, req.GuideAllowed)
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
	curRank := 0
	if curM, found := eval.modelByEnum(curEnum); found {
		curRank = prof.autoEnrollModelWithCatalog(curM, models).rank
	}
	if curRank <= 0 {
		curRank = prof.inferCostRank(curLabel, curEnum, "")
	}
	if curRank <= 1 {
		return "", "", "", "", "", false
	}
	cascReq := CascadeRequest{Role: req.Role, QuotaClass: req.QuotaClass, WarmLease: req.WarmLease, EstCtxTokens: req.EstCtxTokens, Buckets: req.Buckets, ModelProfile: effProfile, Congestion: req.Congestion, Now: eval.now, GuideAllowed: req.GuideAllowed, ModelsExplicit: req.ModelsExplicit || len(models) > 0}
	curDisplay := nonEmpty(nonEmpty(curLabel, curEnum), nonEmpty(req.InitialModel, "current"))
	retModel := func(m lsclient.ModelInfo, al, fam, msg string) (string, string, string, string, string, bool) {
		if fam == "" {
			fam = nonEmpty(prof.autoEnrollModelWithCatalog(m, models).family, "google")
		}
		return al, m.ModelEnum, m.Label, fam, msg, true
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
	curIsWTU := prof.isWTUOffloadBucket(curBid) || prof.isBucketWTU(curBid)
	curIsWTURank2 := curRank == 2 && curIsWTU

	// Preserve step-0 R4->R4 WTU->FlashTrust offload ahead of SelectAnneal when a
	// healthy above-soft, non-degraded call-metered FlashTrust rung wins offload
	// (e.g., primary Flash Next below soft floor).
	if curRank >= 4 && !curIsFlashTrust && curIsWTU && req.AnnealStep == 0 && len(models) > 0 && len(prof.flashTrustRungs) > 0 {
		if m, al, found := selectBestFlashTrustPair(eval, cascReq, prof.flashTrustRungs, true); found &&
			!strings.EqualFold(m.ModelEnum, curEnum) && !req.Congestion.IsDegraded(m.ModelEnum, m.Label) {
			mRank := prof.autoEnrollModelWithCatalog(m, models).rank
			if mRank >= curRank {
				return retModel(m, al, "", fmt.Sprintf("top-down anneal R4->FlashTrust (%s -> %s)", curDisplay, al))
			}
		}
	}

	taskTier := NormalizeCostTier(req.TaskCostTier)
	allowReadOnlyOrTrivial := req.ReadOnly || taskTier == CostTierTrivial || (taskTier == "" && quota.Effective == QuotaClassTrivial)
	if len(models) == 0 {
		return selectOfflineGoogleAnnealRung(prof, req, curEnum, curDisplay, curRank, curIsFlashTrust, curIsWTURank2, allowReadOnlyOrTrivial)
	}

	effQC := EffectiveQuotaClass(req.QuotaClass, req.Role)
	pool, cands, nonWTUR2 := buildGoogleAnnealCandidates(eval, prof, req, cascReq, curEnum, allowReadOnlyOrTrivial)
	extraCmp := func(a, b placement.ModelCandidate) int {
		ma, mb := pool[a.Index], pool[b.Index]
		if a.Rank == 1 && b.Rank == 1 {
			return cmp.Or(
				cmp.Compare(prof.liteFamilyGen(ma), prof.liteFamilyGen(mb)),
				cmp.Compare(liteThinkingScore(ma.Label), liteThinkingScore(mb.Label)),
			)
		}
		return cmp.Or(
			cmp.Compare(liteThinkingScore(ma.Label), liteThinkingScore(mb.Label)),
			cmp.Compare(effortLevelScore(ma.Label+" "+ma.ModelEnum), effortLevelScore(mb.Label+" "+mb.ModelEnum)),
		)
	}

	if curIsWTURank2 {
		if picked, _, found := placement.SelectAnneal(nonWTUR2, 3, req.TaskCostTier, effQC, false, false, extraCmp); found {
			best := pool[picked.Index]
			al := prof.canonicalAliasForModel(best)
			msg := fmt.Sprintf("top-down anneal -> FlashTrust R2 (%s -> %s)", curDisplay, al)
			if picked.Degraded {
				msg += " (degraded fallback)"
			}
			return retModel(best, al, "", msg)
		}
		return "", "", "", "", "", false
	}

	picked, r, found := placement.SelectAnneal(cands, curRank, req.TaskCostTier, effQC, req.ReadOnly, req.AllowLiteFloor, extraCmp)
	if !found {
		return "", "", "", "", "", false
	}
	best := pool[picked.Index]
	al := prof.canonicalAliasForModel(best)
	if r == 1 && !strings.EqualFold(al, "flash-lite") && !IsLiteCascadeQuery(al) {
		al = "flash-lite"
	}
	msg := fmt.Sprintf("top-down anneal R%d->R%d (%s -> %s)", curRank, r, curDisplay, nonEmpty(best.Label, al))
	if r >= 2 && prof.isFlashTrustBucket(func() string {
		if bv := eval.bucketOfModel(best); bv != nil {
			return bv.meta.BucketID
		}
		return prof.autoEnrollModelWithCatalog(best, models).bucketID
	}()) {
		msg = fmt.Sprintf("top-down anneal -> FlashTrust R%d (%s -> %s)", r, curDisplay, al)
	}
	if picked.Degraded {
		msg += " (degraded fallback)"
	}
	return retModel(best, al, "", msg)
}

func buildGoogleAnnealCandidates(
	eval *cascadeEvalContext,
	prof *compiledProfile,
	req AnnealingRequest,
	cascReq CascadeRequest,
	curEnum string,
	allowReadOnlyOrTrivial bool,
) ([]lsclient.ModelInfo, []placement.ModelCandidate, []placement.ModelCandidate) {
	softFloor := SoftQuotaFloorPct()
	var pool []lsclient.ModelInfo
	var cands, nonWTUR2 []placement.ModelCandidate
	for _, m := range eval.models {
		enum := strings.TrimSpace(m.ModelEnum)
		if enum == "" || m.Disabled || strings.EqualFold(enum, curEnum) || prof.isOrchestratorModel(enum) {
			continue
		}
		enrolled := prof.autoEnrollModelWithCatalog(m, eval.models)
		if !strings.EqualFold(enrolled.family, "google") || !guidePermits(req.GuideAllowed, enum, m.Label, enrolled.alias) {
			continue
		}
		rank := enrolled.rank
		if rank <= 0 {
			rank = prof.inferCostRank(m.Label, enum, enrolled.alias)
		}
		isLite := prof.isLiteModel(m) || rank == 1
		if isLite {
			rank = 1
			if req.WarmLease && !allowReadOnlyOrTrivial && !prof.isNextGenLiteModel(m) {
				continue
			}
			if !eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, LiteQuotaFloorPct(), false, false) {
				continue
			}
		} else if !eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, eval.hardFloorForModel(m), false, false) {
			continue
		}

		bid := enrolled.bucketID
		quotaKnown, quotaPct := m.QuotaKnown, m.QuotaPct
		if bv := eval.bucketOfModel(m); bv != nil {
			bid = bv.meta.BucketID
			quotaKnown, quotaPct = bv.quotaKnown, bv.quotaPct
			if bv.frozen || bv.disabledAll || isBucketRateLimited429(bv) {
				continue
			}
		}

		isWTU := prof.isBucketWTU(bid) || prof.isWTUOffloadBucket(bid)
		affinity := 0
		if isLite {
			if prof.isNextGenLiteModel(m) {
				affinity = 1000
			}
		} else {
			if !quotaKnown || quotaPct > softFloor {
				affinity += 100_000
			}
			if !isWTU {
				affinity += 10_000
			}
			if prof.isFlashTrustBucket(bid) {
				affinity += 1_000
			}
			sc := scoreCascadeCandidate(eval, m, 0, cascReq, 0, "")
			if prof.isNextModelBucket(bid) {
				sc += DefaultSecondaryToNextBonus
			}
			affinity += int(math.Round(sc * 1000))
		}

		cand := placement.ModelCandidate{
			Index:      len(pool),
			Enum:       enum,
			Rank:       rank,
			Disabled:   m.Disabled,
			Degraded:   req.Congestion.IsDegraded(enum, m.Label),
			QuotaKnown: quotaKnown,
			QuotaPct:   quotaPct,
			Affinity:   affinity,
		}
		pool = append(pool, m)
		cands = append(cands, cand)
		if !isLite && rank == 2 && !isWTU {
			nonWTUR2 = append(nonWTUR2, cand)
		}
	}
	return pool, cands, nonWTUR2
}

func selectOfflineGoogleAnnealRung(
	prof *compiledProfile,
	req AnnealingRequest,
	curEnum, curDisplay string,
	curRank int,
	curIsFlashTrust, curIsWTURank2, allowReadOnlyOrTrivial bool,
) (alias, enum, label, family, note string, ok bool) {
	if req.ModelsExplicit {
		return "", "", "", "", "", false
	}
	var pool []lsclient.ModelInfo
	var aliases []string
	var cands []placement.ModelCandidate
	seen := make(map[string]bool)
	addRungs := func(rungs []cascadeRung, baseAffinity int) {
		for i, r := range rungs {
			u := strings.ToUpper(strings.TrimSpace(r.enum))
			if u == "" || seen[u] || strings.EqualFold(r.enum, curEnum) {
				continue
			}
			e, known := prof.lookup(r.enum)
			if !known || !strings.EqualFold(e.family, "google") || e.rank <= 0 || !guidePermits(req.GuideAllowed, e.enum, e.label, nonEmpty(r.alias, e.alias)) {
				continue
			}
			seen[u] = true
			idx := len(pool)
			pool = append(pool, lsclient.ModelInfo{ModelEnum: e.enum, Label: e.label})
			aliases = append(aliases, nonEmpty(r.alias, e.alias))
			cands = append(cands, placement.ModelCandidate{
				Index:    idx,
				Enum:     e.enum,
				Rank:     e.rank,
				Degraded: req.Congestion.IsDegraded(e.enum, e.label),
				Affinity: baseAffinity - i,
			})
		}
	}
	if curRank >= 4 && !curIsFlashTrust {
		addRungs(prof.flashTrustRungs, 400)
		addRungs(prof.r2SecondaryFallbackRungs, 200)
	} else {
		addRungs(prof.r2FlashTrustRungs, 400)
	}
	if curIsWTURank2 {
		if picked, _, found := placement.SelectAnneal(cands, 3, req.TaskCostTier, EffectiveQuotaClass(req.QuotaClass, req.Role), false, false, nil); found {
			best := pool[picked.Index]
			al := aliases[picked.Index]
			return al, best.ModelEnum, best.Label, "google", fmt.Sprintf("top-down anneal -> FlashTrust R2 (%s -> %s)", curDisplay, al), true
		}
		return "", "", "", "", "", false
	}
	allowLite := req.AllowLiteFloor && (!req.WarmLease || allowReadOnlyOrTrivial)
	if allowReadOnlyOrTrivial || allowLite {
		liteEnum, liteLabel, liteAlias := prof.defaultLiteSpec()
		if liteEnum != "" && !strings.EqualFold(liteEnum, curEnum) && guidePermits(req.GuideAllowed, liteEnum, liteLabel, liteAlias) {
			idx := len(pool)
			pool = append(pool, lsclient.ModelInfo{ModelEnum: liteEnum, Label: liteLabel})
			aliases = append(aliases, liteAlias)
			cands = append(cands, placement.ModelCandidate{
				Index:    idx,
				Enum:     liteEnum,
				Rank:     1,
				Degraded: req.Congestion.IsDegraded(liteEnum, liteLabel),
			})
		}
	}
	picked, r, found := placement.SelectAnneal(cands, curRank, req.TaskCostTier, EffectiveQuotaClass(req.QuotaClass, req.Role), req.ReadOnly, allowLite, nil)
	if !found {
		return "", "", "", "", "", false
	}
	best := pool[picked.Index]
	al := aliases[picked.Index]
	return al, best.ModelEnum, best.Label, "google", fmt.Sprintf("top-down anneal R%d->R%d (%s -> %s)", curRank, r, curDisplay, al), true
}
