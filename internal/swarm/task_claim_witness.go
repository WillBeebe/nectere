package swarm

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
)

// EnvGuidedReview enables opt-in guided witness safeguards when set to a truthy
// value (e.g. "1" or "true"). When disabled/unset, default selection behavior is
// preserved unchanged.
const EnvGuidedReview = "NECTERE_GUIDED_REVIEW"

// ErrGuidedVerificationBlocked is wrapped by GuidedVerificationBlockedError when
// NECTERE_GUIDED_REVIEW=1 refuses coordinator fallback, silent witness count
// clipping, or strict family/quorum policy weakening.
var ErrGuidedVerificationBlocked = errors.New("guided verification blocked")

// GuidedVerificationBlockedError describes why witness selection was blocked
// under NECTERE_GUIDED_REVIEW=1 and the concrete operator/coordinator action
// needed to unblock verification.
type GuidedVerificationBlockedError struct {
	TaskName       string
	ReasonCode     string
	Reason         string
	ActionRequired string
}

func (e *GuidedVerificationBlockedError) Error() string {
	if e == nil {
		return ErrGuidedVerificationBlocked.Error()
	}
	taskPart := ""
	if e.TaskName != "" {
		taskPart = fmt.Sprintf(" for task %q", e.TaskName)
	}
	if e.ActionRequired != "" {
		return fmt.Sprintf("%s%s [%s]: %s; to unblock: %s", ErrGuidedVerificationBlocked.Error(), taskPart, e.ReasonCode, e.Reason, e.ActionRequired)
	}
	return fmt.Sprintf("%s%s [%s]: %s", ErrGuidedVerificationBlocked.Error(), taskPart, e.ReasonCode, e.Reason)
}

func (e *GuidedVerificationBlockedError) Unwrap() error {
	return ErrGuidedVerificationBlocked
}

func guidedReviewEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(EnvGuidedReview))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func guidedReviewEnabledForSwarm(ls *liveSwarm) bool {
	return guidedReviewEnabled() || (ls != nil && ls.aggregate.GuidedReview())
}

func guidedReviewSource(ls *liveSwarm) string {
	if guidedReviewEnabled() {
		return EnvGuidedReview + "=1"
	}
	if ls != nil && ls.aggregate.GuidedReview() {
		return "guided_review=true"
	}
	return EnvGuidedReview + "=1"
}

func witnessModelFamily(mem *MemberRecord) string {
	fam := ""
	if mem != nil {
		fam = mem.ModelFamily
		if fam == "" {
			fam = inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
		}
	}
	fam = strings.ToLower(strings.TrimSpace(fam))
	if fam == "" {
		fam = "other"
	}
	return fam
}

func guidedUnblockHint(needed int, strategy string, strictCF bool) string {
	if needed < 1 {
		needed = 1
	}
	if strictCF {
		if needed == 1 {
			return `enroll a healthy non-fallback Anthropic independent verifier via nex_worker_spawn(role="verifier", model=...) and ensure at least 2 distinct concrete model families when quorum >= 2, then retry claim`
		}
		return fmt.Sprintf(`enroll at least %d eligible independent verifiers across distinct concrete model families including a healthy non-fallback Anthropic verifier via nex_worker_spawn(role="verifier", model=...) and retry claim`, needed)
	}
	if strategy == "cross_family" {
		return fmt.Sprintf(`enroll at least %d eligible independent verifier(s) pinned to concrete (non-auto) model families via nex_worker_spawn(role="verifier", model=...) and retry claim`, needed)
	}
	return fmt.Sprintf(`enroll at least %d eligible independent verifier(s) via nex_worker_spawn(role="verifier") and retry claim`, needed)
}

func (m *Manager) strictCrossFamilyBlockedError(guidedSource, taskName string, anthExhausted, hasHealthyNonFallbackAnth, allAnthFallback bool, families []string, wantCount int) error {
	if guidedSource == "" {
		guidedSource = EnvGuidedReview + "=1"
	}
	switch {
	case anthExhausted:
		return &GuidedVerificationBlockedError{
			TaskName:       taskName,
			ReasonCode:     "strict_cross_family_unsatisfied",
			Reason:         fmt.Sprintf("require_strict_cross_family is active and 3P (Anthropic/OpenAI) family quota is exhausted (silent fallback is disabled under %s)", guidedSource),
			ActionRequired: "wait for 3P (Anthropic/OpenAI) quota recovery or enroll/restore a healthy non-fallback Anthropic or OpenAI verifier before retrying claim",
		}
	case !hasHealthyNonFallbackAnth:
		detail := "no healthy non-fallback 3P (Anthropic/OpenAI) verifier is available"
		if allAnthFallback {
			detail = "only 3P-fallback verifiers are available and no healthy non-fallback 3P (Anthropic/OpenAI) verifier is enrolled"
		}
		return &GuidedVerificationBlockedError{
			TaskName:       taskName,
			ReasonCode:     "strict_cross_family_unsatisfied",
			Reason:         fmt.Sprintf("require_strict_cross_family is active and %s (strict family rules cannot be weakened under %s)", detail, guidedSource),
			ActionRequired: guidedUnblockHint(wantCount, "cross_family", true),
		}
	default:
		famDesc := "none"
		if len(families) > 0 {
			famDesc = strings.Join(families, ", ")
		}
		return &GuidedVerificationBlockedError{
			TaskName:       taskName,
			ReasonCode:     "strict_cross_family_unsatisfied",
			Reason:         fmt.Sprintf("require_strict_cross_family with quorum %d requires at least 2 distinct concrete (non-auto) model families including 3P (Anthropic/OpenAI) (resolved families: %s)", wantCount, famDesc),
			ActionRequired: `enroll an eligible independent verifier from a second concrete model family (e.g. Google/Anthropic/OpenAI) via nex_worker_spawn(role="verifier", model=...) and retry claim`,
		}
	}
}

func (m *Manager) validateGuidedStrictCrossFamilyLocked(ls *liveSwarm, taskName string, witnessNames []string, requiredQuorum int) error {
	guidedSource := guidedReviewSource(ls)
	threePExhausted := m != nil && m.bucketCtrl != nil && m.bucketCtrl.Is3PExhausted()
	if threePExhausted {
		return m.strictCrossFamilyBlockedError(guidedSource, taskName, true, false, false, nil, requiredQuorum)
	}
	hasHealthyNonFallback3P := false
	hasFallback3P := false
	hasAuto := false
	famSet := make(map[string]struct{}, len(witnessNames))
	for _, wn := range witnessNames {
		mem := ls.aggregate.Member(wn)
		if mem != nil && mem.FallbackFrom3P {
			hasFallback3P = true
		}
		fam := witnessModelFamily(mem)
		if fam == "auto" {
			hasAuto = true
			continue
		}
		famSet[fam] = struct{}{}
		if Is3PQuotaFamily(fam) && mem != nil && !mem.FallbackFrom3P {
			hasHealthyNonFallback3P = true
		}
	}
	families := make([]string, 0, len(famSet))
	for fam := range famSet {
		families = append(families, fam)
	}
	sort.Strings(families)
	if !hasHealthyNonFallback3P {
		return m.strictCrossFamilyBlockedError(guidedSource, taskName, false, false, hasFallback3P, families, requiredQuorum)
	}
	if (requiredQuorum >= 2 || len(witnessNames) >= 2) && (hasAuto || len(families) < 2) {
		return m.strictCrossFamilyBlockedError(guidedSource, taskName, false, true, false, families, max(requiredQuorum, len(witnessNames)))
	}
	return nil
}

// witnessMinimum also feeds the read-only outcome and inherited review
// requirements. An explicit count takes precedence over the strategy default.
func witnessMinimum(count int, strategy string, strict bool) int {
	result, err := SwarmAuthorityWitnessMinimum(SwarmAuthorityWitnessMinimumInput{
		HasCount: count > 0,
		Strategy: faritext.Exact(faritext.FoldASCII(strings.TrimSpace(strategy))),
		Strict:   strict,
	})
	return witnessCountResult(count, result, err)
}

func witnessCountResult(count int, result SwarmAuthorityWitnessMinimumResult, err error) int {
	if err != nil {
		// Never lower a requested quorum when the evaluator cannot decide.
		return max(2, count)
	}
	if result.RequirePair {
		return 2
	}
	return count
}

// standingWitnessFloorLocked queries the local Fides standing index for the
// task assignee (WorkerPubID, bound PrincipalID, and ComlinkPeer) and returns
// the monotonic witness floor. It never lowers baseline quorum or weakens policy.
func (m *Manager) standingWitnessFloorLocked(ls *liveSwarm, assignee string) StandingWitnessFloor {
	if ls == nil || strings.TrimSpace(assignee) == "" {
		return StandingWitnessFloor{}
	}
	var pub, peer string
	var subjects []string
	if mem := ls.aggregate.Member(assignee); mem != nil {
		if pub = strings.TrimSpace(mem.PublicID); pub != "" {
			subjects = append(subjects, pub)
		}
		if peer = strings.TrimSpace(mem.ComlinkPeer); peer != "" {
			subjects = append(subjects, peer)
		}
	}
	if len(subjects) == 0 {
		return StandingWitnessFloor{}
	}
	var floor StandingWitnessFloor
	if m != nil {
		mgrStore := m.StandingStore()
		if pub != "" && peer != "" {
			mgrStore.BindComlinkPeer(pub, peer)
		}
		floor = mergeStandingWitnessFloors(floor, mgrStore.WitnessFloor(subjects...))
		if swarmID := strings.TrimSpace(ls.swarmID); swarmID != "" {
			if existing, ok := swarmStandingStores.Load(swarmID); ok {
				swStore := existing.(*LocalStandingStore)
				if swStore != mgrStore {
					if pub != "" && peer != "" {
						swStore.BindComlinkPeer(pub, peer)
					}
					floor = mergeStandingWitnessFloors(floor, swStore.WitnessFloor(subjects...))
				}
			} else {
				swarmStandingStores.Store(swarmID, mgrStore)
			}
		}
	} else if swarmID := strings.TrimSpace(ls.swarmID); swarmID != "" {
		if existing, ok := swarmStandingStores.Load(swarmID); ok {
			swStore := existing.(*LocalStandingStore)
			if pub != "" && peer != "" {
				swStore.BindComlinkPeer(pub, peer)
			}
			floor = mergeStandingWitnessFloors(floor, swStore.WitnessFloor(subjects...))
		}
	}
	return floor
}

func applyStandingBlockFastUpgrade(rec *TaskRecord, floor StandingWitnessFloor) {
	if !floor.RequireBlockFast || rec == nil || rec.DissentPolicyExplicit {
		return
	}
	if rec.DissentPolicy == "" || rec.DissentPolicy == "block" {
		rec.DissentPolicy = "block_fast"
	}
}

// selectWitnessesLocked keeps the slice-only contract for legacy callers and
// tests. Claim and rework use selectWitnessesWithPolicyLocked to surface the
// actionable error when guided review cannot satisfy the assignment.
func (m *Manager) selectWitnessesLocked(ls *liveSwarm, rec *TaskRecord, assignee string, req ClaimTaskRequest) []string {
	witnessNames, err := m.selectWitnessesWithPolicyLocked(ls, rec, assignee, req)
	if err != nil {
		return nil
	}
	return witnessNames
}

// evalReviewGuide wraps reviewGuide for deterministic unit-test overrides of model-guide exclusions.
var evalReviewGuide = reviewGuide

func (m *Manager) scoreLocalVerifierLocked(ls *liveSwarm, name string, loads, guideScores map[string]int) float64 {
	// Lower cost wins. Keep equal/neutral scores unchanged and let
	// queue pressure outweigh even a strong review preference.
	guideWeight := 1 + float64(50-guideScores[name])/100
	mem := ls.aggregate.Member(name)
	fam := "other"
	revDone := 0
	if mem != nil {
		fam = nonEmpty(mem.ModelFamily, inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested))
		if mem.ReviewsCompleted >= 2 {
			revDone = mem.ReviewsCompleted
		}
	}
	if m != nil && m.latencyTracker != nil {
		return m.latencyTracker.Score(fam, loads[name], revDone) * guideWeight
	}
	return float64(loads[name]+1) * 1000.0 * (1.0 + 0.05*float64(revDone)) * guideWeight
}

func releaseUnusedPoolVerifiersLocked(ls *liveSwarm, poolPicked, selectedWitnesses []string) {
	if len(poolPicked) == 0 || ls.treeTracker == nil || ls.aggregate.Lineage() == nil {
		return
	}
	poolID := ls.aggregate.Lineage().VerifierPoolSwarmID
	if poolID == "" {
		return
	}
	for _, pn := range poolPicked {
		if !slices.Contains(selectedWitnesses, pn) {
			ls.treeTracker.AdjustPoolVerifierInFlight(poolID, pn, -1)
		}
	}
}

// selectWitnessesWithPolicyLocked resolves required witnesses and, when
// NECTERE_GUIDED_REVIEW=1 or swarm guided_review=true is active, returns a
// structured actionable GuidedVerificationBlockedError whenever implicit
// fallback, count clipping, or strict family/quorum weakening would otherwise
// occur.
func (m *Manager) selectWitnessesWithPolicyLocked(ls *liveSwarm, rec *TaskRecord, assignee string, req ClaimTaskRequest) ([]string, error) {
	return m.selectWitnessesWithPolicyOptionsLocked(ls, rec, assignee, req, false)
}

func (m *Manager) selectWitnessesWithPolicyOptionsLocked(ls *liveSwarm, rec *TaskRecord, assignee string, req ClaimTaskRequest, allowGuidedPinExpansion bool) ([]string, error) {
	guided := guidedReviewEnabledForSwarm(ls)
	guidedSource := guidedReviewSource(ls)
	taskName := ""
	var pinnedWitnesses []string
	if rec != nil {
		taskName = rec.Name
		pinnedWitnesses = rec.RequiredWitnesses
	}
	if taskName == "" {
		taskName = strings.TrimSpace(req.TaskName)
	}

	swarmDefaultStrategy := strings.ToLower(strings.TrimSpace(ls.aggregate.DefaultWitnessStrategy()))
	swarmDefaultCount := ls.aggregate.DefaultWitnessCount()
	strictCF := ls.aggregate.RequireStrictCrossFamily()
	swarmMinCount := witnessMinimum(swarmDefaultCount, swarmDefaultStrategy, strictCF)

	var witnessNames []string
	var explicitPlural []string
	for _, w := range req.Witnesses {
		if wn := normalizeMemberName(w); wn != "" && !slices.Contains(explicitPlural, wn) {
			explicitPlural = append(explicitPlural, wn)
		}
	}
	singular := normalizeMemberName(req.Witness)

	switch {
	case len(explicitPlural) > 0:
		witnessNames = explicitPlural
		if singular != "" && !slices.Contains(witnessNames, singular) {
			witnessNames = append(witnessNames, singular)
		}
	case len(pinnedWitnesses) > 0:
		if guided {
			// Named reviewers are requirements. Legacy healing may replace a dead
			// pin, so never invoke it before checking a guided assignment.
			witnessNames = slices.Clone(pinnedWitnesses)
			if singular != "" && !slices.Contains(witnessNames, singular) {
				witnessNames = append(witnessNames, singular)
			}
		} else {
			witnessNames = m.resolvePinnedWitnessesLocked(ls, rec, assignee, singular)
		}
	case singular != "":
		witnessNames = []string{singular}
	default:
		reqStrategy := strings.ToLower(strings.TrimSpace(req.WitnessStrategy))
		strategy := reqStrategy
		if strategy == "" {
			strategy = swarmDefaultStrategy
		}
		if guided {
			if strictCF && reqStrategy != "" && reqStrategy != "cross_family" {
				return nil, &GuidedVerificationBlockedError{
					TaskName:       taskName,
					ReasonCode:     "policy_weakening_blocked",
					Reason:         fmt.Sprintf("witness_strategy=%q cannot weaken swarm require_strict_cross_family policy under %s", reqStrategy, guidedSource),
					ActionRequired: `omit witness_strategy or use witness_strategy="cross_family" with eligible cross-family verifiers including a healthy non-fallback Anthropic verifier`,
				}
			}
			if strictCF && strategy != "" && strategy != "cross_family" {
				return nil, &GuidedVerificationBlockedError{
					TaskName:       taskName,
					ReasonCode:     "policy_weakening_blocked",
					Reason:         fmt.Sprintf("witness_strategy=%q is incompatible with require_strict_cross_family under %s", strategy, guidedSource),
					ActionRequired: `use witness_strategy="cross_family" with eligible cross-family verifiers including a healthy non-fallback Anthropic verifier`,
				}
			}
			if strictCF && strategy == "" {
				strategy = "cross_family"
			}
			if swarmDefaultStrategy == "cross_family" && reqStrategy != "" && reqStrategy != "cross_family" {
				return nil, &GuidedVerificationBlockedError{
					TaskName:       taskName,
					ReasonCode:     "policy_weakening_blocked",
					Reason:         fmt.Sprintf("witness_strategy=%q cannot weaken swarm default_witness_strategy=\"cross_family\" under %s", reqStrategy, guidedSource),
					ActionRequired: `omit witness_strategy or use witness_strategy="cross_family" with at least 2 eligible independent verifiers`,
				}
			}
			if swarmDefaultStrategy == "all_verifiers" && reqStrategy != "" && reqStrategy != "all_verifiers" {
				return nil, &GuidedVerificationBlockedError{
					TaskName:       taskName,
					ReasonCode:     "policy_weakening_blocked",
					Reason:         fmt.Sprintf("witness_strategy=%q cannot weaken swarm default_witness_strategy=\"all_verifiers\" under %s", reqStrategy, guidedSource),
					ActionRequired: `omit witness_strategy or use witness_strategy="all_verifiers" so all eligible independent verifiers review the task`,
				}
			}
			if req.WitnessCount > 0 && swarmMinCount > 0 && req.WitnessCount < swarmMinCount {
				return nil, &GuidedVerificationBlockedError{
					TaskName:       taskName,
					ReasonCode:     "policy_weakening_blocked",
					Reason:         fmt.Sprintf("witness_count=%d cannot weaken swarm required witness quorum (%d) under %s", req.WitnessCount, swarmMinCount, guidedSource),
					ActionRequired: fmt.Sprintf("omit witness_count or request at least %d eligible independent verifiers", swarmMinCount),
				}
			}
		}

		wantCount := req.WitnessCount
		if wantCount <= 0 {
			wantCount = swarmDefaultCount
		}
		if wantCount <= 0 {
			if strategy == "cross_family" {
				wantCount = 2
			} else {
				wantCount = 1
			}
		}
		standingFloor := m.standingWitnessFloorLocked(ls, assignee)
		if standingFloor.MinWitnessCount > wantCount {
			wantCount = standingFloor.MinWitnessCount
		}

		assigneeMem := ls.aggregate.Member(assignee)
		verifiers := eligibleLocalVerifiersForTaskLocked(ls, rec, assignee)
		guideScores := make(map[string]int, len(verifiers))
		verifiers = slices.DeleteFunc(verifiers, func(name string) bool {
			a := evalReviewGuideLocked(ls, ls.aggregate.Member(name), rec)
			guideScores[name] = a.Score
			return !a.Allowed
		})
		var poolPicked []string
		var selectedWitnesses []string
		defer func() {
			releaseUnusedPoolVerifiersLocked(ls, poolPicked, selectedWitnesses)
		}()
		hadLocalVerifiers := len(verifiers) > 0
		if len(verifiers) < wantCount {
			poolReq := req
			poolReq.WitnessStrategy = strategy
			poolReq.WitnessCount = wantCount
			poolPicked = m.attachLazyPoolVerifiersLocked(ls, assignee, assigneeMem, poolReq)
			if hadLocalVerifiers && len(poolPicked) > 0 {
				addedPool := false
				for _, name := range poolPicked {
					if slices.Contains(verifiers, name) {
						continue
					}
					a := evalReviewGuideLocked(ls, ls.aggregate.Member(name), rec)
					guideScores[name] = a.Score
					if a.Allowed {
						verifiers = append(verifiers, name)
						addedPool = true
					}
				}
				if addedPool {
					sort.Strings(verifiers)
				}
			}
		}
		if len(verifiers) == 0 {
			allowedPool := make([]string, 0, len(poolPicked))
			for _, name := range poolPicked {
				if a := evalReviewGuideLocked(ls, ls.aggregate.Member(name), rec); a.Allowed {
					guideScores[name], allowedPool = a.Score, append(allowedPool, name)
				}
			}
			if len(allowedPool) > 0 {
				witnessNames = allowedPool
				if guided {
					if len(witnessNames) < wantCount {
						return nil, &GuidedVerificationBlockedError{
							TaskName:       taskName,
							ReasonCode:     "insufficient_verifiers",
							Reason:         fmt.Sprintf("only %d inherited pool verifier(s) available (%s), fewer than required %d (silent witness count clipping is disabled under %s)", len(witnessNames), strings.Join(witnessNames, ", "), wantCount, guidedSource),
							ActionRequired: guidedUnblockHint(wantCount-len(witnessNames), strategy, strictCF),
						}
					}
					if strictCF {
						if err := m.validateGuidedStrictCrossFamilyLocked(ls, taskName, witnessNames, wantCount); err != nil {
							return nil, err
						}
					}
				}
			} else if guided {
				if ls.depth == 0 {
					return nil, &GuidedVerificationBlockedError{
						TaskName:       taskName,
						ReasonCode:     "coordinator_fallback_blocked",
						Reason:         fmt.Sprintf("no eligible independent verifier is enrolled (implicit fallback to @%s is disabled under %s; required_witnesses=%d)", RoleCoordinator, guidedSource, wantCount),
						ActionRequired: guidedUnblockHint(wantCount, strategy, strictCF),
					}
				}
				return nil, &GuidedVerificationBlockedError{
					TaskName:       taskName,
					ReasonCode:     "no_eligible_verifiers",
					Reason:         fmt.Sprintf("no eligible independent local or inherited pool verifier is available at depth=%d (required_witnesses=%d)", ls.depth, wantCount),
					ActionRequired: guidedUnblockHint(wantCount, strategy, strictCF),
				}
			} else if ls.depth == 0 {
				witnessNames = []string{RoleCoordinator}
			}
		} else {
			if wantCount > len(verifiers) {
				if guided {
					return nil, &GuidedVerificationBlockedError{
						TaskName:       taskName,
						ReasonCode:     "insufficient_verifiers",
						Reason:         fmt.Sprintf("only %d eligible independent verifier(s) available (%s), fewer than required %d (silent witness count clipping is disabled under %s)", len(verifiers), strings.Join(verifiers, ", "), wantCount, guidedSource),
						ActionRequired: guidedUnblockHint(wantCount-len(verifiers), strategy, strictCF),
					}
				}
				wantCount = len(verifiers)
			}

			computeLoads := func() map[string]int {
				return ls.aggregate.WitnessLoads(verifiers)
			}
			scoreLocalVerifier := func(name string, loads map[string]int) float64 {
				return m.scoreLocalVerifierLocked(ls, name, loads, guideScores)
			}

			switch strategy {
			case "all_verifiers":
				witnessNames = verifiers
			case "round_robin":
				start := int(ls.witnessRR % uint64(len(verifiers)))
				ls.witnessRR += uint64(wantCount)
				for i := 0; i < wantCount; i++ {
					witnessNames = append(witnessNames, verifiers[(start+i)%len(verifiers)])
				}
			case "cross_family":
				loads := computeLoads()
				byFamily := make(map[string][]string)
				nonAutoVerifiers := make([]string, 0, len(verifiers))
				for _, v := range verifiers {
					mem := ls.aggregate.Member(v)
					fam := witnessModelFamily(mem)
					if fam == "auto" {
						continue
					}
					nonAutoVerifiers = append(nonAutoVerifiers, v)
					byFamily[fam] = append(byFamily[fam], v)
				}
				if len(nonAutoVerifiers) == 0 {
					if guided {
						return nil, &GuidedVerificationBlockedError{
							TaskName:       taskName,
							ReasonCode:     "cross_family_concrete_required",
							Reason:         fmt.Sprintf("cross_family witness strategy requires concrete non-auto model families, but all %d eligible verifier(s) resolve to \"auto\"", len(verifiers)),
							ActionRequired: guidedUnblockHint(wantCount, strategy, strictCF),
						}
					}
					return nil, nil
				}
				if guided && len(nonAutoVerifiers) < wantCount {
					return nil, &GuidedVerificationBlockedError{
						TaskName:       taskName,
						ReasonCode:     "insufficient_verifiers",
						Reason:         fmt.Sprintf("only %d concrete (non-auto) eligible independent verifier(s) available (%s), fewer than required %d for cross_family (silent witness count clipping is disabled under %s)", len(nonAutoVerifiers), strings.Join(nonAutoVerifiers, ", "), wantCount, guidedSource),
						ActionRequired: guidedUnblockHint(wantCount-len(nonAutoVerifiers), strategy, strictCF),
					}
				}
				rrOffset := ls.witnessRR
				ls.witnessRR++
				sortWithRR := func(list []string) {
					n := len(list)
					if n <= 1 {
						return
					}
					pos := make(map[string]int, n)
					shift := int(rrOffset % uint64(n))
					for i, v := range list {
						pos[v] = (i - shift + n) % n
					}
					sort.Slice(list, func(i, j int) bool {
						si, sj := scoreLocalVerifier(list[i], loads), scoreLocalVerifier(list[j], loads)
						if si != sj {
							return si < sj
						}
						return pos[list[i]] < pos[list[j]]
					})
				}
				for fam := range byFamily {
					list := byFamily[fam]
					sortWithRR(list)
					byFamily[fam] = list
				}

				threePExhausted := m != nil && m.bucketCtrl != nil && m.bucketCtrl.Is3PExhausted()
				var threePVerifiers []string
				for fam, list := range byFamily {
					if Is3PQuotaFamily(fam) {
						threePVerifiers = append(threePVerifiers, list...)
					}
				}
				sortWithRR(threePVerifiers)
				hasHealthyNonFallback3P := false
				for _, v := range threePVerifiers {
					if vm := ls.aggregate.Member(v); vm != nil && !vm.FallbackFrom3P {
						hasHealthyNonFallback3P = true
						break
					}
				}
				all3PFallback := len(threePVerifiers) == 0 && slices.ContainsFunc(verifiers, func(v string) bool {
					vm := ls.aggregate.Member(v)
					return vm != nil && vm.FallbackFrom3P
				})

				if threePExhausted || all3PFallback {
					if strictCF && (threePExhausted || !hasHealthyNonFallback3P) {
						if guided {
							return nil, m.strictCrossFamilyBlockedError(guidedSource, taskName, threePExhausted, hasHealthyNonFallback3P, all3PFallback, nil, wantCount)
						}
						return nil, nil
					}
					// Checkpoint-diverse selection across available disjoint verifiers:
					// prefer checkpoints distinct from assignee, and for >=2 witnesses prefer distinct checkpoints.
					assigneeCP := ""
					if assigneeMem != nil {
						assigneeCP = InferModelCheckpoint(assigneeMem.ModelLabel, assigneeMem.ModelEnum, assigneeMem.ModelRequested)
					}
					verCP := func(v string) string {
						if vm := ls.aggregate.Member(v); vm != nil {
							return InferModelCheckpoint(vm.ModelLabel, vm.ModelEnum, vm.ModelRequested)
						}
						return ""
					}
					ordered := slices.Clone(nonAutoVerifiers)
					n := len(ordered)
					pos := make(map[string]int, n)
					shift := int(rrOffset % uint64(n))
					for i, v := range ordered {
						pos[v] = (i - shift + n) % n
					}
					sort.Slice(ordered, func(i, j int) bool {
						cpi, cpj := verCP(ordered[i]), verCP(ordered[j])
						diffI := assigneeCP != "" && cpi != "" && cpi != "other" && cpi != assigneeCP
						diffJ := assigneeCP != "" && cpj != "" && cpj != "other" && cpj != assigneeCP
						if diffI != diffJ {
							return diffI
						}
						si, sj := scoreLocalVerifier(ordered[i], loads), scoreLocalVerifier(ordered[j], loads)
						if si != sj {
							return si < sj
						}
						return pos[ordered[i]] < pos[ordered[j]]
					})
					picked := make(map[string]bool, wantCount)
					usedCPs := make(map[string]bool, wantCount)
					// Pass 1: pick distinct checkpoints first (skipping exhausted 3P if alternatives exist).
					for _, v := range ordered {
						if len(witnessNames) >= wantCount {
							break
						}
						if threePExhausted && slices.Contains(threePVerifiers, v) {
							continue
						}
						cp := verCP(v)
						if cp != "" && cp != "other" && usedCPs[cp] {
							continue
						}
						witnessNames = append(witnessNames, v)
						picked[v] = true
						if cp != "" && cp != "other" {
							usedCPs[cp] = true
						}
					}
					// Pass 2: fill remaining slots from non-exhausted verifiers.
					for _, v := range ordered {
						if len(witnessNames) >= wantCount {
							break
						}
						if picked[v] || (threePExhausted && slices.Contains(threePVerifiers, v)) {
							continue
						}
						witnessNames = append(witnessNames, v)
						picked[v] = true
					}
					// Pass 3: last resort if only 3P verifiers exist and RequireStrictCrossFamily==false.
					for _, v := range ordered {
						if len(witnessNames) >= wantCount {
							break
						}
						if picked[v] {
							continue
						}
						witnessNames = append(witnessNames, v)
						picked[v] = true
					}
				} else {
					if strictCF && !hasHealthyNonFallback3P {
						if guided {
							return nil, m.strictCrossFamilyBlockedError(guidedSource, taskName, false, false, false, nil, wantCount)
						}
						return nil, nil
					}
					// Experiment #5 (dual_google_verify_std): when strictCF is off on standard-tier
					// cross_family tasks and >=2 checkpoint-diverse Google verifiers exist, prefer
					// 2 Google verifiers (skipping 3P) and emit dual_google_verify telemetry.
					effectiveTier := CostTierStandard
					if rec != nil {
						if nt := NormalizeCostTier(rec.CostTier); nt != "" {
							effectiveTier = nt
						}
					} else if t := ls.aggregate.Task(taskName); t != nil {
						if nt := NormalizeCostTier(t.CostTier); nt != "" {
							effectiveTier = nt
						}
					}
					var usedDualGoogle bool
					if !strictCF && wantCount >= 2 && strings.EqualFold(effectiveTier, CostTierStandard) && len(byFamily["google"]) >= 2 && m != nil {
						unitKey := ls.aggregate.SwarmID() + ":" + taskName
						if dualOn, dualEval := m.IsExperimentEnabledFast("dual_google_verify_std", unitKey); dualOn {
							verCP := func(v string) string {
								if vm := ls.aggregate.Member(v); vm != nil {
									return InferModelCheckpoint(vm.ModelLabel, vm.ModelEnum, vm.ModelRequested)
								}
								return ""
							}
							var diverseGoogle []string
							usedCPs := make(map[string]bool, len(byFamily["google"]))
							for _, gv := range byFamily["google"] {
								cp := verCP(gv)
								if cp == "" || cp == "other" || usedCPs[cp] {
									continue
								}
								diverseGoogle = append(diverseGoogle, gv)
								usedCPs[cp] = true
							}
							if len(diverseGoogle) >= 2 {
								usedDualGoogle = true
								picked := make(map[string]bool, wantCount)
								for _, gv := range diverseGoogle {
									if len(witnessNames) >= wantCount {
										break
									}
									witnessNames = append(witnessNames, gv)
									picked[gv] = true
								}
								if len(witnessNames) < wantCount {
									for _, gv := range byFamily["google"] {
										if len(witnessNames) >= wantCount {
											break
										}
										if !picked[gv] {
											witnessNames = append(witnessNames, gv)
											picked[gv] = true
										}
									}
								}
								if len(witnessNames) < wantCount {
									for _, v := range nonAutoVerifiers {
										if len(witnessNames) >= wantCount {
											break
										}
										if !picked[v] {
											witnessNames = append(witnessNames, v)
											picked[v] = true
										}
									}
								}
								if m.bucketCtrl != nil {
									var bid string
									var bucketPct, hrsToReset, wtuW float64
									if gm := ls.aggregate.Member(witnessNames[0]); gm != nil {
										bid = m.memberBucketID(gm)
										bucketPct, hrsToReset = m.bucketTelemetrySnapshot(bid, m.nowForLineage().UTC())
										wtuW = ModelWTUWeight(gm.ModelLabel, gm.ModelEnum, gm.ModelRequested)
									}
									m.RecordRoutingDecisionTelemetry(ls.aggregate.SwarmID(), taskName, assignee, RoleVerifier, effectiveTier, "", CascadeDecision{
										Alias:           witnessNames[0],
										BucketID:        bid,
										Family:          "google",
										Operator:        "dual_google_verify",
										TelemetryReason: "dual_google_verify",
										BucketPct:       bucketPct,
										HoursToReset:    hrsToReset,
										WTUWeight:       wtuW,
										Cascaded:        true,
									}, dualEval.ExperimentID, dualEval.Arm)
								}
							}
						}
					}

					if !usedDualGoogle {
						// Pass 1: guarantee cross-family representation pairing the best 3P
						// verifier (Anthropic/OpenAI equally) with Google, then remaining distinct families.
						picked := make(map[string]bool, wantCount)
						pickedFam := make(map[string]bool, wantCount)
						if len(witnessNames) < wantCount && len(threePVerifiers) > 0 {
							v := threePVerifiers[0]
							witnessNames = append(witnessNames, v)
							picked[v] = true
							pickedFam[witnessModelFamily(ls.aggregate.Member(v))] = true
						}
						for _, fam := range []string{"google", "anthropic", "openai", "composer", "other"} {
							if len(witnessNames) >= wantCount {
								break
							}
							if pickedFam[fam] {
								continue
							}
							if list := byFamily[fam]; len(list) > 0 {
								witnessNames = append(witnessNames, list[0])
								picked[list[0]] = true
								pickedFam[fam] = true
							}
						}
						// Pass 2: fill any remaining slots up to wantCount by global lowest latency-weighted score (RR tie-break).
						if len(witnessNames) < wantCount {
							rem := make([]string, 0, len(nonAutoVerifiers))
							for _, v := range nonAutoVerifiers {
								if !picked[v] {
									rem = append(rem, v)
								}
							}
							sortWithRR(rem)
							for _, v := range rem {
								if len(witnessNames) >= wantCount {
									break
								}
								witnessNames = append(witnessNames, v)
							}
						}
					}
				}
			default: // "least_loaded" with latency-weighted EMA + review bloat factor & RR tie-breaker
				loads := computeLoads()
				sorted := slices.Clone(verifiers)
				n := len(sorted)
				shift := 0
				if n > 0 {
					shift = int(ls.witnessRR % uint64(n))
					ls.witnessRR++
				}
				pos := make(map[string]int, n)
				scores := make(map[string]float64, n)
				for i, v := range sorted {
					pos[v] = (i - shift + n) % n
					scores[v] = scoreLocalVerifier(v, loads)
				}
				sort.Slice(sorted, func(i, j int) bool {
					if si, sj := scores[sorted[i]], scores[sorted[j]]; si != sj {
						return si < sj
					}
					return pos[sorted[i]] < pos[sorted[j]]
				})
				witnessNames = sorted[:wantCount]
			}

			if guided {
				if len(witnessNames) < wantCount {
					return nil, &GuidedVerificationBlockedError{
						TaskName:       taskName,
						ReasonCode:     "insufficient_verifiers",
						Reason:         fmt.Sprintf("selected only %d eligible independent verifier(s), fewer than required %d (silent witness count clipping is disabled under %s)", len(witnessNames), wantCount, guidedSource),
						ActionRequired: guidedUnblockHint(wantCount-len(witnessNames), strategy, strictCF),
					}
				}
				if strictCF {
					if err := m.validateGuidedStrictCrossFamilyLocked(ls, taskName, witnessNames, wantCount); err != nil {
						return nil, err
					}
				}
			}
		}
		for _, name := range witnessNames {
			if a := evalReviewGuideLocked(ls, ls.aggregate.Member(name), rec); !a.Allowed {
				return nil, fmt.Errorf("model guide excludes reviewer @%s: %s", name, a.Reason)
			}
		}
		applyStandingBlockFastUpgrade(rec, standingFloor)
		selectedWitnesses = witnessNames
		return witnessNames, nil
	}
	standingFloor := m.standingWitnessFloorLocked(ls, assignee)
	if guided {
		// Explicit, pinned and singular requests must satisfy the same policy,
		// regardless of which syntax the caller used to name reviewers.
		for _, pin := range pinnedWitnesses {
			if !slices.Contains(witnessNames, pin) {
				return nil, &GuidedVerificationBlockedError{
					TaskName: taskName, ReasonCode: "policy_weakening_blocked",
					Reason:         fmt.Sprintf("witness list omits @%s from pinned required_witnesses quorum (%d)", pin, len(pinnedWitnesses)),
					ActionRequired: "include every pinned reviewer or omit the witnesses override",
				}
			}
		}
		assigneeMem := ls.aggregate.Member(assignee)
		for _, wn := range witnessNames {
			wm := ls.aggregate.Member(wn)
			if wm == nil || wm.State == MemberStateKilled {
				reasonCode := "killed_pin"
				if wm == nil && !slices.Contains(pinnedWitnesses, wn) {
					reasonCode = "pinned_witness_unavailable"
				}
				return nil, &GuidedVerificationBlockedError{
					TaskName: taskName, ReasonCode: reasonCode,
					Reason:         fmt.Sprintf("required witness @%s is unavailable and cannot be replaced implicitly", wn),
					ActionRequired: fmt.Sprintf("restore @%s or explicitly revise the assignment. %s", wn, guidedUnblockHint(1, swarmDefaultStrategy, strictCF)),
				}
			}
			if wm.Role != RoleVerifier || !ls.isCrossTreeWitnessDisjointLocked(wn, wm.PublicID, wm.ConversationID, assigneeMem) {
				return nil, &GuidedVerificationBlockedError{
					TaskName: taskName, ReasonCode: "ineligible_witness",
					Reason:         fmt.Sprintf("@%s is not an independent verifier for this task", wn),
					ActionRequired: "enroll an independent verifier and revise the assignment",
				}
			}
		}
		minCount := max(swarmMinCount, req.WitnessCount, standingFloor.MinWitnessCount)
		needAllVerifiers := swarmDefaultStrategy == "all_verifiers" || strings.EqualFold(strings.TrimSpace(req.WitnessStrategy), "all_verifiers")
		if allowGuidedPinExpansion && len(explicitPlural) == 0 && singular == "" && len(pinnedWitnesses) > 0 {
			for _, name := range witnessNames {
				if a := evalReviewGuideLocked(ls, ls.aggregate.Member(name), rec); !a.Allowed {
					return nil, &GuidedVerificationBlockedError{
						TaskName:       taskName,
						ReasonCode:     "ineligible_witness",
						Reason:         fmt.Sprintf("model guide excludes reviewer @%s: %s", name, a.Reason),
						ActionRequired: fmt.Sprintf("update the model guide or explicitly revise the assignment to replace @%s", name),
					}
				}
			}
			expanded, expErr := m.expandGuidedPinnedWitnessesLocked(ls, rec, taskName, assignee, assigneeMem, witnessNames, minCount, swarmDefaultStrategy, needAllVerifiers, strictCF, guidedSource)
			if expErr != nil {
				return nil, expErr
			}
			witnessNames = expanded
		}
		if len(witnessNames) < minCount {
			description := fmt.Sprintf("named witnesses (%d)", len(witnessNames))
			if len(explicitPlural) == 0 && len(pinnedWitnesses) == 0 {
				description = "singular witness @" + singular
			}
			return nil, &GuidedVerificationBlockedError{
				TaskName: taskName, ReasonCode: "policy_weakening_blocked",
				Reason:         fmt.Sprintf("%s cannot weaken required witness quorum (%d)", description, minCount),
				ActionRequired: guidedUnblockHint(minCount, swarmDefaultStrategy, strictCF),
			}
		}
		if needAllVerifiers {
			for _, verifier := range eligibleLocalVerifiersForTaskLocked(ls, rec, assignee) {
				if a := evalReviewGuideLocked(ls, ls.aggregate.Member(verifier), rec); !a.Allowed {
					continue
				}
				if !slices.Contains(witnessNames, verifier) {
					return nil, &GuidedVerificationBlockedError{
						TaskName: taskName, ReasonCode: "policy_weakening_blocked",
						Reason:         fmt.Sprintf("all_verifiers requires every eligible verifier, including @%s", verifier),
						ActionRequired: "include all eligible verifiers while preserving the pinned reviewers",
					}
				}
			}
		}
		if strictCF {
			if err := m.validateGuidedStrictCrossFamilyLocked(ls, taskName, witnessNames, max(minCount, len(witnessNames))); err != nil {
				return nil, err
			}
		}
	}
	for _, name := range witnessNames {
		if a := evalReviewGuideLocked(ls, ls.aggregate.Member(name), rec); !a.Allowed {
			return nil, fmt.Errorf("model guide excludes reviewer @%s: %s", name, a.Reason)
		}
	}
	applyStandingBlockFastUpgrade(rec, standingFloor)
	return witnessNames, nil
}

// expandGuidedPinnedWitnessesLocked preserves every validated pinned witness in
// order (never dropping or replacing a pin) and deterministically expands the set
// from eligible independent verifiers during guided auto_reclaim when required
// quorum, all_verifiers, or require_strict_cross_family exceeds the existing pins.
func (m *Manager) expandGuidedPinnedWitnessesLocked(ls *liveSwarm, rec *TaskRecord, taskName, assignee string, assigneeMem *MemberRecord, pinned []string, minCount int, swarmDefaultStrategy string, needAllVerifiers, strictCF bool, guidedSource string) ([]string, error) {
	out := slices.Clone(pinned)
	strategy := swarmDefaultStrategy
	if strictCF && strategy == "" {
		strategy = "cross_family"
	}
	requireConcrete := strictCF || strategy == "cross_family"

	local := eligibleLocalVerifiersForTaskLocked(ls, rec, assignee)
	guideScores := make(map[string]int, len(local))
	allowedLocal := make([]string, 0, len(local))
	for _, name := range local {
		a := evalReviewGuideLocked(ls, ls.aggregate.Member(name), rec)
		guideScores[name] = a.Score
		if a.Allowed {
			allowedLocal = append(allowedLocal, name)
		}
	}
	if needAllVerifiers {
		for _, name := range allowedLocal {
			if !slices.Contains(out, name) {
				out = append(out, name)
			}
		}
	}

	famSet := make(map[string]bool, max(minCount, len(out)))
	hasHealthy3P := false
	hasAuto := false
	recordMember := func(name string) {
		mem := ls.aggregate.Member(name)
		fam := witnessModelFamily(mem)
		if fam == "auto" {
			hasAuto = true
			return
		}
		famSet[fam] = true
		if Is3PQuotaFamily(fam) && mem != nil && !mem.FallbackFrom3P {
			hasHealthy3P = true
		}
	}
	for _, name := range out {
		recordMember(name)
	}

	threePExhausted := m != nil && m.bucketCtrl != nil && m.bucketCtrl.Is3PExhausted()
	if strictCF && threePExhausted {
		return nil, m.validateGuidedStrictCrossFamilyLocked(ls, taskName, out, max(minCount, len(out)))
	}
	needsMore := func() bool {
		if len(out) < minCount {
			return true
		}
		if strictCF && !hasAuto {
			if !hasHealthy3P || (max(minCount, len(out)) >= 2 && len(famSet) < 2) {
				return true
			}
		}
		return false
	}
	if !needsMore() {
		return out, nil
	}

	candidates := make([]string, 0, len(allowedLocal))
	for _, name := range allowedLocal {
		if slices.Contains(out, name) {
			continue
		}
		if requireConcrete && witnessModelFamily(ls.aggregate.Member(name)) == "auto" {
			continue
		}
		candidates = append(candidates, name)
	}

	isHealthy3P := func(name string) bool {
		mem := ls.aggregate.Member(name)
		return mem != nil && !mem.FallbackFrom3P && Is3PQuotaFamily(witnessModelFamily(mem))
	}
	isNewConcreteFam := func(name string) bool {
		fam := witnessModelFamily(ls.aggregate.Member(name))
		return fam != "auto" && !famSet[fam]
	}

	var poolPicked []string
	var selectedWitnesses []string
	defer func() {
		releaseUnusedPoolVerifiersLocked(ls, poolPicked, selectedWitnesses)
	}()
	poolTried := false
	var loads map[string]int
	if len(candidates) > 0 {
		loads = ls.aggregate.WitnessLoads(candidates)
	}

	for needsMore() {
		needPairFam := max(minCount, len(out)+1) >= 2 && len(famSet) < 2
		canAdvanceStrict := !strictCF ||
			(hasHealthy3P || slices.ContainsFunc(candidates, isHealthy3P)) &&
				(!needPairFam || slices.ContainsFunc(candidates, isNewConcreteFam))
		if !poolTried && (len(candidates) == 0 || !canAdvanceStrict) {
			poolTried = true
			poolReq := ClaimTaskRequest{WitnessStrategy: strategy, WitnessCount: max(minCount, len(out)+1)}
			poolPicked = m.attachLazyPoolVerifiersLocked(ls, assignee, assigneeMem, poolReq)
			added := false
			for _, pn := range poolPicked {
				if slices.Contains(out, pn) || slices.Contains(candidates, pn) {
					continue
				}
				a := evalReviewGuideLocked(ls, ls.aggregate.Member(pn), rec)
				guideScores[pn] = a.Score
				if !a.Allowed {
					continue
				}
				if requireConcrete && witnessModelFamily(ls.aggregate.Member(pn)) == "auto" {
					continue
				}
				candidates = append(candidates, pn)
				added = true
			}
			if added {
				sort.Strings(candidates)
				loads = ls.aggregate.WitnessLoads(candidates)
			}
		}
		if len(candidates) == 0 {
			break
		}
		if len(out) >= minCount && strictCF {
			if (!hasHealthy3P && !slices.ContainsFunc(candidates, isHealthy3P)) ||
				(hasHealthy3P && len(famSet) < 2 && !slices.ContainsFunc(candidates, isNewConcreteFam)) {
				break
			}
		}

		sort.Slice(candidates, func(i, j int) bool {
			ci, cj := candidates[i], candidates[j]
			if strictCF {
				hi, hj := isHealthy3P(ci), isHealthy3P(cj)
				ni, nj := isNewConcreteFam(ci), isNewConcreteFam(cj)
				if !hasHealthy3P {
					if needPairFam && (hi && ni) != (hj && nj) {
						return hi && ni
					}
					if hi != hj {
						return hi
					}
				}
				if needPairFam && ni != nj {
					return ni
				}
			} else if strategy == "cross_family" {
				ni, nj := isNewConcreteFam(ci), isNewConcreteFam(cj)
				if len(famSet) < 2 && ni != nj {
					return ni
				}
				if !hasHealthy3P && !threePExhausted {
					if hi, hj := isHealthy3P(ci), isHealthy3P(cj); hi != hj {
						return hi
					}
				}
				mi, mj := ls.aggregate.Member(ci), ls.aggregate.Member(cj)
				fi := mi != nil && mi.FallbackFrom3P
				fj := mj != nil && mj.FallbackFrom3P
				if fi != fj {
					return !fi
				}
			}
			if si, sj := m.scoreLocalVerifierLocked(ls, ci, loads, guideScores), m.scoreLocalVerifierLocked(ls, cj, loads, guideScores); si != sj {
				return si < sj
			}
			return ci < cj
		})

		best := candidates[0]
		candidates = candidates[1:]
		out = append(out, best)
		recordMember(best)
		if loads == nil {
			loads = make(map[string]int)
		}
		loads[best]++
	}

	if len(out) < minCount {
		return nil, &GuidedVerificationBlockedError{
			TaskName:       taskName,
			ReasonCode:     "insufficient_verifiers",
			Reason:         fmt.Sprintf("only %d eligible independent verifier(s) available after preserving pinned witnesses (%s), fewer than required %d (silent witness count clipping is disabled under %s)", len(out), strings.Join(out, ", "), minCount, guidedSource),
			ActionRequired: guidedUnblockHint(minCount-len(out), strategy, strictCF),
		}
	}
	if strictCF {
		if err := m.validateGuidedStrictCrossFamilyLocked(ls, taskName, out, max(minCount, len(out))); err != nil {
			return nil, err
		}
	}
	selectedWitnesses = out
	return out, nil
}

func eligibleLocalVerifiersLocked(ls *liveSwarm, assignee string) []string {
	return eligibleLocalVerifiersForTaskLocked(ls, nil, assignee)
}

func eligibleLocalVerifiersForTaskLocked(ls *liveSwarm, rec *TaskRecord, assignee string) []string {
	assigneeMem := ls.aggregate.Member(assignee)
	var forkTainted map[string]struct{}
	var blockedAncestors map[string]struct{}
	if assigneeMem != nil {
		forkTainted = ls.aggregate.ForkTaintSet(assigneeMem.ConversationID)
		blockedAncestors = ls.aggregate.AssigneeAncestorWorkerPubIDs(assigneeMem.Name)
	}
	refs := ls.aggregate.LiveVerifierRefs(assignee)
	verifiers := make([]string, 0, len(refs))
	for _, ref := range refs {
		forkFlag := nonEmpty(strings.TrimSpace(ref.ForkRootConvID), strings.TrimSpace(ref.ForkSourceConvID))
		if !ls.isCrossTreeWitnessDisjointPreparedLocked(ref.Name, ref.PublicID, ref.ConversationID, assigneeMem, forkTainted, blockedAncestors, true, RoleVerifier, forkFlag) {
			continue
		}
		if !evalReviewGuideLocked(ls, ls.aggregate.Member(ref.Name), rec).Allowed {
			continue
		}
		verifiers = append(verifiers, ref.Name)
	}
	sort.Strings(verifiers)
	return verifiers
}

// resolvePinnedWitnessesLocked preserves live entries in rec.RequiredWitnesses (plus optional
// singular req.Witness) and auto-substitutes any missing or killed pinned witness with a live,
// disjoint verifier (preferring the same ModelFamily and honoring RequireStrictCrossFamily).
// If no valid replacement exists for a dead witness, the dead name is retained so claimTaskLocked
// fails closed rather than silently weakening witness quorum or cross-family SoD.
func (m *Manager) resolvePinnedWitnessesLocked(ls *liveSwarm, rec *TaskRecord, assignee, singular string) []string {
	needsHeal := false
	for _, wn := range rec.RequiredWitnesses {
		wm := ls.aggregate.Member(wn)
		if wm == nil || wm.State == MemberStateKilled {
			needsHeal = true
			break
		}
	}
	if !needsHeal {
		out := slices.Clone(rec.RequiredWitnesses)
		if singular != "" && !slices.Contains(out, singular) {
			out = append(out, singular)
		}
		return out
	}

	out := slices.Clone(rec.RequiredWitnesses)
	used := make(map[string]bool, len(out)+1)
	for _, wn := range out {
		if wm := ls.aggregate.Member(wn); wm != nil && wm.State != MemberStateKilled {
			used[wn] = true
		}
	}
	if singular != "" && !slices.Contains(out, singular) {
		out = append(out, singular)
		if sm := ls.aggregate.Member(singular); sm != nil && sm.State != MemberStateKilled {
			used[singular] = true
		}
	}

	members := ls.aggregate.Members()
	tasks := ls.aggregate.Tasks()
	assigneeMem := members[assignee]
	var verifierNames []string
	for _, mem := range members {
		if mem != nil && mem.Role == RoleVerifier && mem.State != MemberStateKilled {
			verifierNames = append(verifierNames, mem.Name)
		}
	}
	loads := make(map[string]int)
	for _, t := range tasks {
		if t == nil {
			continue
		}
		for _, rw := range t.RequiredWitnesses {
			switch t.Status {
			case TaskStatusActive, TaskStatusReported:
				loads[rw]++
			case TaskStatusReviewed:
				if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == rw }) {
					loads[rw]++
				}
			}
		}
	}
	for rw, count := range ls.aggregate.ProvisionalWitnessLoads(tasks, verifierNames) {
		loads[rw] += count
	}

	strictCF := ls.aggregate.RequireStrictCrossFamily()
	threePExhausted := m != nil && m.bucketCtrl != nil && m.bucketCtrl.Is3PExhausted()

	pickLocalReplacement := func(deadFam string) string {
		var cands []*MemberRecord
		for _, mem := range members {
			if mem == nil || mem.Role != RoleVerifier || mem.State == MemberStateKilled || mem.Name == assignee || used[mem.Name] {
				continue
			}
			if !ls.isCrossTreeWitnessDisjointLocked(mem.Name, mem.PublicID, mem.ConversationID, assigneeMem) {
				continue
			}
			candFam := memberEffectiveFamily(mem)
			if strictCF && Is3PQuotaFamily(deadFam) {
				if threePExhausted || !Is3PQuotaFamily(candFam) || mem.FallbackFrom3P {
					continue
				}
			}
			if !evalReviewGuideLocked(ls, mem, rec).Allowed {
				continue
			}
			cands = append(cands, mem)
		}
		if len(cands) == 0 {
			return ""
		}
		sort.Slice(cands, func(i, j int) bool {
			fi, fj := memberEffectiveFamily(cands[i]), memberEffectiveFamily(cands[j])
			sameI := deadFam != "" && fi == deadFam
			sameJ := deadFam != "" && fj == deadFam
			if sameI != sameJ {
				return sameI
			}
			same3PI := Is3PQuotaFamily(deadFam) && Is3PQuotaFamily(fi)
			same3PJ := Is3PQuotaFamily(deadFam) && Is3PQuotaFamily(fj)
			if same3PI != same3PJ {
				return same3PI
			}
			if cands[i].NeedsRotation != cands[j].NeedsRotation {
				return !cands[i].NeedsRotation
			}
			li, lj := loads[cands[i].Name], loads[cands[j].Name]
			if li != lj {
				return li < lj
			}
			if cands[i].ReviewsCompleted != cands[j].ReviewsCompleted {
				return cands[i].ReviewsCompleted < cands[j].ReviewsCompleted
			}
			return cands[i].Name < cands[j].Name
		})
		return cands[0].Name
	}

	pickPoolReplacement := func(deadFam string) string {
		lin := ls.aggregate.Lineage()
		if lin == nil || ls.treeTracker == nil || lin.VerifierPoolSwarmID == "" {
			return ""
		}
		poolList := ls.treeTracker.ListPoolVerifiers(lin.VerifierPoolSwarmID)
		var eligible []poolVerifierInfo
		for _, pv := range poolList {
			if pv.Name == assignee || used[pv.Name] {
				continue
			}
			if strings.TrimSpace(pv.ForkRootConvID) != "" || strings.TrimSpace(pv.ForkSourceConvID) != "" {
				continue
			}
			if !ls.isCrossTreeWitnessDisjointLocked(pv.Name, pv.PublicID, pv.ConvID, assigneeMem) {
				continue
			}
			pvFam := strings.ToLower(strings.TrimSpace(pv.ModelFamily))
			if pvFam == "" {
				pvFam = inferModelFamily(pv.ModelLabel, pv.ModelEnum, pv.ModelRequested)
			}
			if strictCF && Is3PQuotaFamily(deadFam) {
				if threePExhausted || !Is3PQuotaFamily(pvFam) {
					continue
				}
			}
			// Check review eligibility BEFORE selecting or enrolling a pool verifier
			// so excluded candidates are skipped instead of enrolled and rejected late.
			if !evalReviewGuideLocked(ls, poolVerifierCandidateMemberLocked(ls, pv, pvFam), rec).Allowed {
				continue
			}
			eligible = append(eligible, pv)
		}
		if len(eligible) == 0 {
			return ""
		}
		unitKey := ""
		if rec != nil {
			unitKey = ls.aggregate.SwarmID() + ":" + rec.Name
		}
		poolMemberRot := func(pv poolVerifierInfo) (int, bool) {
			pm := &MemberRecord{
				ConversationID: pv.ConvID,
				ModelRequested: pv.ModelRequested,
				ModelEnum:      pv.ModelEnum,
				ModelLabel:     pv.ModelLabel,
				ModelFamily:    pv.ModelFamily,
			}
			if m != nil && m.bucketCtrl != nil {
				pm.BucketID = m.bucketCtrl.BucketForModel(nonEmpty(pv.ModelEnum, pv.ModelRequested), pv.ModelLabel)
			}
			if m != nil {
				return m.verifierRotationThresholdForTaskLocked(pm, unitKey)
			}
			return verifierRotationThresholdForMember(pm), false
		}
		sort.Slice(eligible, func(i, j int) bool {
			famI := strings.ToLower(strings.TrimSpace(eligible[i].ModelFamily))
			if famI == "" {
				famI = inferModelFamily(eligible[i].ModelLabel, eligible[i].ModelEnum, eligible[i].ModelRequested)
			}
			famJ := strings.ToLower(strings.TrimSpace(eligible[j].ModelFamily))
			if famJ == "" {
				famJ = inferModelFamily(eligible[j].ModelLabel, eligible[j].ModelEnum, eligible[j].ModelRequested)
			}
			sameI := deadFam != "" && famI == deadFam
			sameJ := deadFam != "" && famJ == deadFam
			if sameI != sameJ {
				return sameI
			}
			thI, ctxI := poolMemberRot(eligible[i])
			thJ, ctxJ := poolMemberRot(eligible[j])
			rotI := ctxI || eligible[i].ReviewsCompleted >= thI
			rotJ := ctxJ || eligible[j].ReviewsCompleted >= thJ
			if rotI != rotJ {
				return !rotI
			}
			if eligible[i].InFlight != eligible[j].InFlight {
				return eligible[i].InFlight < eligible[j].InFlight
			}
			if eligible[i].ReviewsCompleted != eligible[j].ReviewsCompleted {
				return eligible[i].ReviewsCompleted < eligible[j].ReviewsCompleted
			}
			return eligible[i].Name < eligible[j].Name
		})
		pv := eligible[0]
		now := time.Now().UTC()
		if m != nil {
			now = m.nowForLineage().UTC()
		}
		existing := ls.aggregate.Member(pv.Name)
		if existing == nil || existing.State == MemberStateKilled {
			thPV, ctxPV := poolMemberRot(pv)
			candRec := &MemberRecord{
				Name:              pv.Name,
				Role:              RoleVerifier,
				Agent:             "nexum-verifier",
				ConversationID:    pv.ConvID,
				ForkSourceConvID:  pv.ForkSourceConvID,
				ForkRootConvID:    pv.ForkRootConvID,
				PublicID:          pv.PublicID,
				ModelRequested:    pv.ModelRequested,
				ModelEnum:         pv.ModelEnum,
				ModelLabel:        pv.ModelLabel,
				ModelFamily:       pv.ModelFamily,
				CostTier:          pv.CostTier,
				Transport:         nonEmpty(pv.Transport, TransportLocal),
				ComlinkPeer:       pv.ComlinkPeer,
				ComlinkCallID:     pv.ComlinkCallID,
				PermissionPolicy:  ls.aggregate.PermissionPolicy(),
				WorkspaceMode:     WorkspaceInherit,
				State:             MemberStateWaiting,
				WakeMode:          WakeModeMentions,
				WaitingExplicit:   true,
				KickoffDelivered:  true,
				Inherited:         true,
				ReviewsCompleted:  pv.ReviewsCompleted,
				NeedsRotation:     ctxPV || pv.ReviewsCompleted >= thPV,
				LastReadSeq:       ls.aggregate.BoardSeq(),
				LastSeenPromptSeq: ls.aggregate.BoardSeq(),
				CreatedAt:         now,
				LastActiveAt:      now,
			}
			if !evalReviewGuideLocked(ls, candRec, rec).Allowed {
				return ""
			}
			enrolled, enrollErr := ls.aggregate.EnrollInheritedVerifier(candRec, now)
			if enrollErr != nil {
				return ""
			}
			members[pv.Name] = enrolled
			ls.dirtySet.MarkMember(pv.Name)
			ls.treeTracker.RegisterExistingMember(ls.swarmID, pv.ConvID)
			ls.queueConvMembershipAddLocked(pv.ConvID, ConvMembership{
				SwarmID:        ls.swarmID,
				MemberName:     pv.Name,
				Role:           RoleVerifier,
				Depth:          ls.depth,
				ParentSwarmID:  lin.ParentSwarmID,
				ParentTaskName: lin.ParentTaskName,
			})
		}
		return pv.Name
	}

	for i := 0; i < len(rec.RequiredWitnesses); i++ {
		wn := out[i]
		wm := members[wn]
		if wm != nil && wm.State != MemberStateKilled {
			continue
		}
		deadFam := memberEffectiveFamily(wm)
		rep := pickLocalReplacement(deadFam)
		if rep == "" {
			rep = pickPoolReplacement(deadFam)
		}
		if rep != "" {
			out[i] = rep
			used[rep] = true
			loads[rep]++
		}
	}
	return out
}
