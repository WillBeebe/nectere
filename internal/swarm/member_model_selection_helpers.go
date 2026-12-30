package swarm

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
)

// isBlockingDissentPolicy returns true when witness dissent blocks acceptance (default "", "block", or "block_fast").
func isBlockingDissentPolicy(p string) bool {
	return reviewpolicy.BlockingDissentPolicy(p)
}

func checkModelRankCap(newRank, maxRank int) error {
	if maxRank > 0 && newRank > maxRank {
		return fmt.Errorf("requested model cost tier rank %d exceeds swarm max_cost_tier_rank %d", newRank, maxRank)
	}
	return nil
}

// maxCostTierRankLocked returns the swarm's Recursion.MaxCostTierRank cap (0 = uncapped).
func (ls *liveSwarm) maxCostTierRankLocked() int {
	if ls == nil || !ls.aggregate.Hydrated() || ls.aggregate.Recursion() == nil {
		return 0
	}
	return ls.aggregate.Recursion().MaxCostTierRank
}

func isWTUMemberModel(mem *MemberRecord) bool {
	if mem == nil {
		return false
	}
	bid := strings.TrimSpace(mem.BucketID)
	if strings.Contains(strings.ToLower(bid), "wtu") {
		return true
	}
	prof := currentCompiledProfile()
	if bid != "" {
		if prof.isWTUOffloadBucket(bid) {
			return true
		}
		if b, ok := prof.bucketSpecByLow[strings.ToLower(bid)]; ok && strings.EqualFold(b.Unit, "WTU") {
			return true
		}
	}
	if entry, ok := prof.lookupAny(mem.ModelEnum, mem.ModelRequested, mem.ModelLabel); ok && entry.bucketID != "" {
		if prof.isWTUOffloadBucket(entry.bucketID) {
			return true
		}
		if b, ok2 := prof.bucketSpecByLow[strings.ToLower(entry.bucketID)]; ok2 && strings.EqualFold(b.Unit, "WTU") {
			return true
		}
	}
	return false
}

func memberTaskIsMultiFileConcurrencyLocked(ls *liveSwarm, mem *MemberRecord, taskName string) bool {
	if ls == nil || !ls.aggregate.Hydrated() || mem == nil {
		return false
	}
	if strings.TrimSpace(taskName) != "" {
		return ls.isTaskNameMultiFileConcurrencyLocked(taskName)
	}
	for _, t := range ls.aggregate.Tasks() {
		if t != nil && t.Assignee == mem.Name && (t.Status == TaskStatusActive || t.Status == TaskStatusReported) {
			return isTaskRecordMultiFileConcurrency(ls.swarmID, t)
		}
	}
	if mem.TaskPrefix != "" {
		_, _, conc := inferPrefixTaskRoutingLocked(ls.swarmID, ls.aggregate.Tasks(), mem.TaskPrefix)
		return conc
	}
	return false
}

func memberAnnealTaskContextLocked(ls *liveSwarm, mem *MemberRecord, taskName string) (readOnly bool, costTier string) {
	if ls == nil || !ls.aggregate.Hydrated() || mem == nil {
		return false, ""
	}
	context := ls.aggregate.MemberTaskContext(mem.Name, taskName, mem.TaskPrefix)
	if context.Selected != nil {
		readOnly, costTier = context.Selected.ReadOnly, NormalizeCostTier(context.Selected.CostTier)
		if context.Requested {
			return readOnly, costTier
		}
	} else if len(context.Prefix) > 0 {
		unanimous, mixed, empty, allReadOnly, nonTrivial := "", false, false, true, false
		for _, task := range context.Prefix {
			allReadOnly = allReadOnly && task.ReadOnly
			tier := NormalizeCostTier(task.CostTier)
			if tier == "" {
				empty = true
				continue
			}
			if tier != CostTierTrivial {
				nonTrivial = true
			}
			if unanimous == "" {
				unanimous = tier
			} else if unanimous != tier {
				mixed = true
			}
		}
		if !mixed && !empty {
			costTier = unanimous
		}
		readOnly = allReadOnly && !nonTrivial
	}
	if costTier == "" && EffectiveQuotaClass(mem.QuotaClass, mem.Role) == QuotaClassTrivial {
		costTier = CostTierTrivial
	}
	return readOnly, costTier
}

// One narrow task-policy query supplies both the threshold and eligibility.
func (m *Manager) memberStepAnnealingPolicyLocked(ls *liveSwarm, mem *MemberRecord) (bool, uint32) {
	if ls == nil || !ls.aggregate.Hydrated() || mem == nil || mem.State == MemberStateKilled {
		return false, 0
	}
	if mem.Name == RoleCoordinator || mem.Role == RoleCoordinator || mem.Role == RoleVerifier || mem.Transport == TransportExec {
		return false, 0
	}
	quota := resolveMemberQuota(mem.QuotaClass, mem.Role)
	if quota.UsesReserve || quota.ZeroTokenExec {
		return false, 0
	}
	if mem.ExplicitModelPin && (!mem.AllowSpillover || m.isCodexMember(mem)) {
		return false, 0
	}
	mode := NormalizeAnnealingMode(nonEmpty(mem.AnnealingMode, ls.aggregate.AnnealingMode()))
	if mode == "" || mode == AnnealingModeOff {
		return false, 0
	}
	readOnly, tier := memberAnnealTaskContextLocked(ls, mem, "")
	if readOnly || tier == CostTierTrivial {
		return memberCostRank(mem) >= 2 || isWTUMemberModel(mem), ReadOnlyAnnealStepThreshold
	}
	return memberCostRank(mem) >= 3 || isWTUMemberModel(mem), DefaultAnnealStepThreshold
}

func estimateConvCtxTokens(ut *UsageTracker, convID string) int {
	if ut == nil || strings.TrimSpace(convID) == "" {
		return 0
	}
	hw := ut.HighWater(convID)
	total := hw.LastCallContextTokens
	if total <= 0 {
		total = hw.InputTokens + hw.CacheReadTokens + hw.CacheWriteTokens
		if total == 0 {
			total = hw.OutputTokens
		}
		if hw.ModelCalls > 1 {
			total /= int64(hw.ModelCalls)
		}
	}
	if total <= 0 {
		return 0
	}
	maxInt := int64(^uint(0) >> 1)
	if total > maxInt {
		return int(maxInt)
	}
	return int(total)
}

func resolveModelSpecForSwarm(query string, models []lsclient.ModelInfo, bc *BucketQuotaController) (alias, enum, label, family, bucketID string, rank int, ok bool) {
	return resolveModelSpecForSwarmWithGuide(query, models, false, bc, nil)
}

func resolveModelSpecForSwarmWithGuide(query string, models []lsclient.ModelInfo, modelsExplicit bool, bc *BucketQuotaController, guideAllowed func(enum, label, alias string) bool) (alias, enum, label, family, bucketID string, rank int, ok bool) {
	q := strings.TrimSpace(query)
	if q == "" {
		return "", "", "", "", "", 0, false
	}
	disabledInCatalog := false
	for _, m := range models {
		cAlias := canonicalAliasForEnum(m.ModelEnum)
		matched := strings.EqualFold(strings.TrimSpace(m.ModelEnum), q) ||
			strings.EqualFold(strings.TrimSpace(m.Label), q) ||
			(cAlias != "" && strings.EqualFold(cAlias, q)) ||
			slices.ContainsFunc(m.AliasHints, func(h string) bool { return strings.EqualFold(strings.TrimSpace(h), q) })
		if !matched {
			continue
		}
		alias = nonEmpty(cAlias, q)
		if m.Disabled || !guidePermits(guideAllowed, m.ModelEnum, m.Label, alias) {
			disabledInCatalog = true
			continue
		}
		enum = m.ModelEnum
		label = m.Label
		family = nonEmpty(AutoEnrollModel(m).family, inferModelFamily(label, enum, alias))
		rank = InferModelCostRank(label, enum, alias)
		if bc != nil {
			bucketID = bc.BucketForModel(nonEmpty(enum, alias), label)
		}
		return alias, enum, label, family, bucketID, rank, true
	}
	if disabledInCatalog || modelsExplicit {
		return "", "", "", "", "", 0, false
	}
	if cEnum, cLabel, cFam, cRank, found := CanonicalModelSpec(q); found {
		for _, m := range models {
			if strings.EqualFold(strings.TrimSpace(m.ModelEnum), strings.TrimSpace(cEnum)) && m.Disabled {
				return "", "", "", "", "", 0, false
			}
		}
		alias = nonEmpty(canonicalAliasForEnum(cEnum), q)
		if !guidePermits(guideAllowed, cEnum, cLabel, alias) {
			return "", "", "", "", "", 0, false
		}
		if bc != nil {
			bucketID = bc.BucketForModel(nonEmpty(cEnum, alias), cLabel)
		}
		return alias, cEnum, cLabel, cFam, bucketID, cRank, true
	}
	return "", "", "", "", "", 0, false
}

func buildVerifiedModelChangeGuardLocked(
	ls *liveSwarm,
	mem *MemberRecord,
	task *TaskRecord,
	enum, label, requested, family, expectedPolicySHA string,
	fallbackFrom3P, clearFallback bool,
) (*modelguide.Advice, string, string, error) {
	if ls == nil || mem == nil {
		return nil, "", "", errors.New("automatic model change requires swarm and member")
	}
	policySHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	if policySHA == "" || modelguide.Err() != nil || modelguide.Active() == nil {
		return nil, "", "", fmt.Errorf("automatic model change blocked: %s (policy unavailable)", modelguide.OutcomeHoldUnresolvedFacts)
	}
	if exp := strings.TrimSpace(expectedPolicySHA); exp != "" && exp != policySHA {
		return nil, "", "", errors.New("automatic model change blocked: eligibility policy_sha256 mismatch")
	}
	cand := candidateMemberWithModel(mem, enum, label, requested)
	if family != "" {
		cand.ModelFamily = family
		cand.ProviderFamily = family
	}
	if clearFallback {
		cand.FallbackFrom3P = false
		cand.OriginalModel = ""
	} else if fallbackFrom3P {
		cand.FallbackFrom3P = true
	}
	dec := memberEligibilityLocked(ls, &cand, task)
	if !dec.Allowed {
		return nil, "", "", checkEligibility(dec, mem.Role)
	}
	if dec.PolicySHA != policySHA {
		return nil, "", "", errors.New("automatic model change blocked: eligibility policy_sha256 mismatch")
	}
	if _, wErr := checkMemberRequiredWitnessesEligibilityLocked(ls, &cand, policySHA); wErr != nil {
		return nil, "", "", wErr
	}
	taskName := ""
	if task != nil {
		taskName = task.Name
	}
	baseMem := *mem
	baseMem.ModelFamily = cand.ModelFamily
	baseMem.ProviderFamily = cand.ProviderFamily
	baseMem.FallbackFrom3P = cand.FallbackFrom3P
	if err := checkMemberModelGuideLocked(ls, &baseMem, taskName, enum, label, requested); err != nil {
		return nil, "", "", err
	}
	adv := eligibilityDecisionToAdvice(dec, dec.Advice.Work, dec.Advice.Model)
	return &adv, dec.PolicySHA, policySHA, nil
}

func prepareAutomaticModelChangeGuardLocked(ls *liveSwarm, mem *MemberRecord, task *TaskRecord, ch *lifecycle.AutomaticModelChange) error {
	if ch == nil {
		return errors.New("automatic model change is required")
	}
	adv, gotSHA, wantSHA, err := buildVerifiedModelChangeGuardLocked(
		ls, mem, task, ch.Enum, ch.Label, ch.Requested, ch.Family, ch.ExpectedPolicySHA,
		ch.FallbackFrom3P, ch.Kind == lifecycle.ModelRestore,
	)
	if err != nil {
		return err
	}
	ch.ModelGuide = adv
	ch.PolicySHA = gotSHA
	ch.ExpectedPolicySHA = wantSHA
	ch.EnforceEligibility = true
	return nil
}

func prepareMemberModelSwitchGuardLocked(ls *liveSwarm, mem *MemberRecord, task *TaskRecord, sw *lifecycle.MemberModelSwitch, clearFallback bool) error {
	if sw == nil {
		return errors.New("member model switch is required")
	}
	adv, gotSHA, wantSHA, err := buildVerifiedModelChangeGuardLocked(
		ls, mem, task, sw.Enum, sw.Label, sw.Requested, sw.Family, sw.ExpectedPolicySHA,
		false, clearFallback,
	)
	if err != nil {
		return err
	}
	sw.ModelGuide = adv
	sw.PolicySHA = gotSHA
	sw.ExpectedPolicySHA = wantSHA
	sw.EnforceEligibility = true
	return nil
}

func (ls *liveSwarm) activeMemberTaskGenLocked(memberName, taskName string) uint64 {
	if ls == nil || !ls.aggregate.Hydrated() {
		return 0
	}
	return ls.aggregate.ActiveMemberTaskGeneration(memberName, taskName)
}

func (m *Manager) resolveMemberQuotaRecovery(mem *MemberRecord, models []lsclient.ModelInfo, maxRank int, req CascadeRequest) (CascadeDecision, error) {
	if isMemberHardPinned(mem) || (req.StrictPin && !req.AllowSpillover) {
		return CascadeDecision{}, nil
	}
	if !m.isCodexMember(mem) {
		if req.Rolling30mBurnPctPerHr == 0 && req.Buckets != nil && mem != nil {
			if bid := m.memberBucketID(mem); bid != "" {
				now := req.Now
				if now.IsZero() {
					now = req.Buckets.now().UTC()
				}
				req.Rolling30mBurnPctPerHr = req.Buckets.RollingBurnPctPerHr(bid, 30*time.Minute, now)
			}
		}
		return ResolveModelWithCascadeFromModels(models, req)
	}
	if (req.ModelsExplicit && len(models) == 0) || !IsCodexModelCatalog(models) {
		return CascadeDecision{}, nil
	}
	models = applyGuideFilterToModels(models, req.GuideAllowed)
	eval := buildCascadeEvalContext(models, req.Buckets, req.Congestion, req.Now)
	tier := inferCodexTargetTier("auto", req)
	current := stripCodexEffortSuffix(nonEmpty(mem.ModelEnum, mem.ModelRequested))
	candidates := codexRecoveryCandidates(eval, models, mem.QuotaClass, mem.Role, maxRank)
	if codexCatalogSupportsRoute(candidates, mem.ModelEnum) {
		candidates = slices.DeleteFunc(candidates, func(candidate lsclient.ModelInfo) bool {
			return strings.EqualFold(current, candidate.ModelEnum)
		})
	}
	best, bestEnum, found := selectCodexEligibleForTier(eval, candidates, tier, req.AvoidCheckpoints, req.GuideAllowed)
	if !found {
		return CascadeDecision{}, nil
	}
	dec := decisionFromModel(eval, best, best.ModelEnum, "codex_host_tier", true, false, "", "")
	dec.Resolved.Enum = bestEnum
	return dec, nil
}

// annealMinRank returns the minimum rank allowed after annealing.
func annealMinRank(costTier string) int {
	rank := CostTierRank(costTier)
	res, err := MemberSelectionAnnealMinRank(MemberSelectionAnnealMinRankInput{Rank: uint64(rank)})
	if err == nil && res.Ruling == "grant" {
		if v, convErr := strconv.Atoi(res.Value); convErr == nil {
			return v
		}
	}
	return rank
}

func (m *Manager) recordBucket429(bucketID, family string) int {
	if m == nil {
		return 0
	}
	count := 0
	if m.bucketCtrl != nil && strings.TrimSpace(bucketID) != "" {
		count = m.bucketCtrl.RecordBucket429(bucketID)
	}
	if m.quotaCtrl != nil && isTrackedQuotaFamily(family) {
		m.quotaCtrl.Record429(family)
	}
	return count
}

func (m *Manager) recordModel429(modelEnum, modelLabel string) int {
	if m == nil {
		return 0
	}
	fam := inferModelFamily(modelLabel, modelEnum, "")
	bid := ""
	if m.bucketCtrl != nil {
		bid = m.bucketCtrl.BucketForModel(modelEnum, modelLabel)
	}
	count := m.recordBucket429(bid, fam)
	m.onTurnLoopRateLimit(modelEnum, modelLabel)
	return count
}

// handleMemberRateLimit records a real HTTP 429 for memberName's bucket and family,
// flags any active leased tasks so releaseAIMDTaskSlot passes was429=true, and when
// Recent429Count(bucketID) >= 2 on an active lease triggers horizontal Op A spillover
// before vertical escalation.
func (m *Manager) handleMemberRateLimitForConversation(swarmID, memberName, expectedConversation, modelEnum string) {
	if m == nil || swarmID == "" || memberName == "" {
		return
	}
	ls, err := m.getLiveShallow(swarmID)
	if err == nil {
		m.refreshChildEligibilitySnapshot(ls)
	}
	if err != nil || m.lockHydrated(ls) != nil {
		if modelEnum != "" {
			m.recordModel429(modelEnum, "")
		}
		return
	}
	mem := ls.aggregate.Member(memberName)
	if expectedConversation != "" && (mem == nil || mem.ConversationID != expectedConversation || mem.State == MemberStateKilled) {
		ls.mu.Unlock()
		return
	}
	if mem != nil && mem.Transport == TransportComlink {
		ls.mu.Unlock()
		return
	}
	if mem != nil && m.isCodexMember(mem) && modelEnum != "" &&
		!strings.EqualFold(stripCodexEffortSuffix(modelEnum), stripCodexEffortSuffix(mem.ModelEnum)) {
		// The failed turn ran on an older route. Charge that model's bucket.
		ls.mu.Unlock()
		m.recordModel429(modelEnum, "")
		return
	}
	var bid, fam string
	if mem != nil {
		bid = mem.BucketID
		if bid == "" && m.bucketCtrl != nil {
			bid = m.bucketCtrl.BucketForModel(nonEmpty(modelEnum, mem.ModelEnum), mem.ModelLabel)
			if next, err := ls.aggregate.SetMemberBucket(lifecycle.ObserveMemberModel(mem), bid); err == nil {
				*mem = *next
			} else {
				ls.mu.Unlock()
				return
			}
		}
		fam = nonEmpty(mem.ModelFamily, inferModelFamily(mem.ModelLabel, nonEmpty(modelEnum, mem.ModelEnum), mem.ModelRequested))
	} else if modelEnum != "" {
		fam = inferModelFamily("", modelEnum, "")
		if m.bucketCtrl != nil {
			bid = m.bucketCtrl.BucketForModel(modelEnum, "")
		}
	}

	var activeTasks []string
	for _, tn := range ls.aggregate.TaskOrder() {
		if t := ls.aggregate.Task(tn); t != nil && t.Status == TaskStatusActive && t.Assignee == memberName {
			activeTasks = append(activeTasks, t.Name)
		}
	}
	for _, tn := range activeTasks {
		m.markAIMDTaskSlot429(swarmID, tn, ls.aggregate.Task(tn).Generation)
	}
	recent429s := m.recordBucket429(bid, fam)
	if recent429s >= 2 && mem != nil && mem.State != MemberStateKilled && !isMemberHardPinned(mem) && len(activeTasks) > 0 {
		taskName := activeTasks[0]
		models := m.recoveryModelsSnapshot()
		if m.isCodexMember(mem) {
			expectedModel := lifecycle.ObserveMemberModel(mem)
			expectedTask := lifecycle.VersionOf(ls.aggregate.Task(taskName))
			ls.mu.Unlock()
			models = m.refreshCodexRecoveryModels()
			if m.lockHydrated(ls) != nil {
				return
			}
			mem = ls.aggregate.Member(memberName)
			task := ls.aggregate.Task(taskName)
			if !expectedModel.Matches(mem) || isMemberHardPinned(mem) || !expectedTask.Matches(task) || task.Assignee != memberName {
				ls.mu.Unlock()
				return
			}
		}
		if switched, _ := m.tryCascadeMemberModelLocked(ls, mem, taskName, models); switched {
			m.markDirtyLocked(ls)
		}
	}
	ls.mu.Unlock()
}

func addCascadeIdentityMeta(meta map[string]string, mem *MemberRecord, prevEnum, prevReq string) {
	if v := strings.TrimSpace(prevEnum); v != "" {
		meta["from_enum"] = v
	}
	if v := strings.TrimSpace(prevReq); v != "" {
		meta["from_requested"] = v
	}
	if mem != nil {
		if v := strings.TrimSpace(mem.PublicID); v != "" {
			meta["member_public_id"] = v
		}
		if v := strings.TrimSpace(mem.ConversationID); v != "" {
			meta["member_conv_id"] = v
		}
		if !mem.CreatedAt.IsZero() {
			meta["member_created_at"] = mem.CreatedAt.UTC().Format(time.RFC3339Nano)
		}
	}
}

func (m *Manager) syncPoolVerifierLocked(ls *liveSwarm, mem *MemberRecord) {
	if ls == nil || mem == nil || mem.Role != RoleVerifier || mem.Inherited || ls.treeTracker == nil {
		return
	}
	ls.treeTracker.UpsertPoolVerifier(ls.swarmID, poolVerifierInfo{
		Name:             mem.Name,
		ConvID:           mem.ConversationID,
		PublicID:         mem.PublicID,
		ModelEnum:        mem.ModelEnum,
		ModelLabel:       mem.ModelLabel,
		ModelRequested:   mem.ModelRequested,
		ModelFamily:      mem.ModelFamily,
		CostTier:         mem.CostTier,
		Transport:        mem.Transport,
		ComlinkPeer:      mem.ComlinkPeer,
		ComlinkCallID:    mem.ComlinkCallID,
		ReviewsCompleted: mem.ReviewsCompleted,
	})
}

func (m *Manager) memberBucketID(mem *MemberRecord) string {
	if m == nil || m.bucketCtrl == nil || mem == nil {
		return ""
	}
	if bid := strings.TrimSpace(mem.BucketID); bid != "" {
		return bid
	}
	return strings.TrimSpace(m.bucketCtrl.BucketForModel(nonEmpty(mem.ModelEnum, mem.ModelRequested), mem.ModelLabel))
}

// recordRemoteBucket429Locked attributes a remote HTTP 429 / ResourceExhausted
// failure to mem's attested bucket (avoiding charging a newly switched bucket
// for a stale late report) and returns the bucket's updated Recent429Count and
// whether the attested model differs from mem's current bucket/model.
func (m *Manager) recordRemoteBucket429Locked(mem *MemberRecord, attestedModelID string) (int, bool) {
	curBid := m.memberBucketID(mem)
	failBid := curBid
	staleModel := false
	if attModel := strings.TrimSpace(attestedModelID); attModel != "" {
		attMatchesCur := strings.EqualFold(attModel, strings.TrimSpace(mem.ModelEnum)) ||
			strings.EqualFold(attModel, strings.TrimSpace(mem.ModelLabel)) ||
			strings.EqualFold(attModel, strings.TrimSpace(mem.ModelRequested))
		if !attMatchesCur {
			attBid := strings.TrimSpace(m.bucketCtrl.BucketForModel(attModel, attModel))
			if attBid == "" {
				failBid = ""
				staleModel = true
			} else if curBid == "" || !strings.EqualFold(attBid, curBid) {
				failBid = attBid
				staleModel = true
			}
		}
	}
	if failBid == "" {
		return 0, staleModel
	}
	return m.bucketCtrl.RecordBucket429(failBid), staleModel
}

// handleRemoteWitnessQuotaExhaustedLocked records a bucket-scoped HTTP 429 / ResourceExhausted
// signal for a remote Comlink verifier fail-closed dissent (without touching local quotaCtrl
// family freeze state) and cascades the verifier off the exhausted bucket once Recent429Count >= 2,
// even when AutoEscalate is disabled. Caller MUST hold ls.mu.
func (m *Manager) handleRemoteWitnessQuotaExhaustedLocked(ls *liveSwarm, memberName, taskName, attestedModelID string) {
	if m == nil || m.bucketCtrl == nil || ls == nil || !ls.aggregate.Hydrated() {
		return
	}
	mem := ls.aggregate.Member(memberName)
	if mem == nil || mem.State == MemberStateKilled || mem.Transport != TransportComlink || mem.Role != RoleVerifier {
		return
	}
	if count, staleModel := m.recordRemoteBucket429Locked(mem, attestedModelID); count >= 2 && !staleModel && !isMemberHardPinned(mem) {
		m.tryCascadeMemberModelLocked(ls, mem, taskName, m.recoveryModelsSnapshot())
	}
}

// handleRemoteWorkerQuotaExhaustedLocked records a bucket-scoped HTTP 429 / ResourceExhausted
// signal for a remote Comlink worker synthetic failed_safely report and cascades non-strictly-pinned
// workers off the exhausted bucket once Recent429Count >= 2 so gen+1 infra retries do not loop
// against an exhausted bucket. Caller MUST hold ls.mu.
func (m *Manager) handleRemoteWorkerQuotaExhaustedLocked(ls *liveSwarm, memberName, taskName, attestedModelID string) {
	if m == nil || m.bucketCtrl == nil || ls == nil || !ls.aggregate.Hydrated() {
		return
	}
	mem := ls.aggregate.Member(memberName)
	if mem == nil || mem.State == MemberStateKilled || mem.Transport != TransportComlink || mem.Role == RoleVerifier {
		return
	}
	if count, staleModel := m.recordRemoteBucket429Locked(mem, attestedModelID); count >= 2 && !staleModel && !isMemberHardPinned(mem) {
		m.tryCascadeMemberModelLocked(ls, mem, taskName, m.recoveryModelsSnapshot())
	}
}

// maybeCascadeRemoteWorkerForDispatchLocked spills a non-strictly-pinned remote Comlink worker
// off a bucket with >=2 recent 429s or a frozen/hard-floor-breached bucket before re-dispatching
// a gen+1 infra retry. Caller MUST hold ls.mu.
func (m *Manager) maybeCascadeRemoteWorkerForDispatchLocked(ls *liveSwarm, mem *MemberRecord, taskName string) bool {
	if m == nil || m.bucketCtrl == nil || ls == nil || !ls.aggregate.Hydrated() {
		return false
	}
	if mem == nil || mem.State == MemberStateKilled || mem.Transport != TransportComlink || mem.Role == RoleVerifier {
		return false
	}
	if isMemberHardPinned(mem) {
		return false
	}
	bid := m.memberBucketID(mem)
	if bid == "" || (m.bucketCtrl.Recent429Count(bid) < 2 && !m.bucketCtrl.IsBucketFrozen(bid)) {
		return false
	}
	switched, _ := m.tryCascadeMemberModelLocked(ls, mem, taskName, m.recoveryModelsSnapshot())
	return switched
}

func (m *Manager) bucketTelemetrySnapshot(bid string, now time.Time) (bucketPct, hoursToReset float64) {
	if m == nil || m.bucketCtrl == nil || strings.TrimSpace(bid) == "" {
		return 0, 0
	}
	st, ok := m.bucketCtrl.Status(bid)
	if !ok {
		return 0, 0
	}
	if st.QuotaKnown {
		bucketPct = st.QuotaPct
	}
	if !st.ResetAt.IsZero() {
		if now.IsZero() {
			now = m.nowForLineage().UTC()
		}
		if d := st.ResetAt.Sub(now); d > 0 {
			hoursToReset = d.Hours()
		}
	}
	return bucketPct, hoursToReset
}

func (m *Manager) classify3POvershootOrigin(mem *MemberRecord, bid string, now time.Time) string {
	if mem != nil && mem.ExplicitModelPin && !mem.AllowSpillover {
		return "explicit_strict_pin"
	}
	if m != nil && m.bucketCtrl != nil && bid != "" && m.bucketCtrl.LastQuotaPollAge(bid, now) > 10*time.Minute {
		return "stale_quota_poll"
	}
	if mem != nil && mem.ReviewsCompleted > 0 {
		return "existing_session_reuse"
	}
	return "in_flight_turn"
}

func (m *Manager) recordVerifierOvershootIf3PFrozenLocked(ls *liveSwarm, mem *MemberRecord, taskName string) {
	if m == nil || m.bucketCtrl == nil || ls == nil || mem == nil || mem.Role != RoleVerifier || mem.FallbackFrom3P {
		return
	}
	fam := nonEmpty(strings.TrimSpace(mem.ModelFamily), inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested))
	if !Is3PQuotaFamily(fam) {
		return
	}
	bid := m.memberBucketID(mem)
	if bid == "" {
		return
	}
	now := m.bucketCtrl.now().UTC()
	origin := m.classify3POvershootOrigin(mem, bid, now)
	wtuEst := ModelWTUWeight(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
	m.Record3POvershootIfBelowFloor(bid, fam, nonEmpty(mem.ModelEnum, mem.ModelLabel), origin, ls.aggregate.SwarmID(), taskName, mem.Name, wtuEst)
}

// maybeApplyVerifierTieringLocked implements Experiment #1 (3p_verifier_tiering, LIVE):
// right-sizes 3P verifier model strength by task tier / retry / prior blocking dissent.
func (m *Manager) maybeApplyVerifierTieringLocked(ls *liveSwarm, mem *MemberRecord, rec *TaskRecord) bool {
	if m == nil || m.bucketCtrl == nil || ls == nil || !ls.aggregate.Hydrated() || mem == nil || mem.State == MemberStateKilled || rec == nil {
		return false
	}
	if ls.aggregate.RequireStrictCrossFamily() || (mem.ExplicitModelPin && !mem.AllowSpillover) || mem.Role != RoleVerifier || mem.FallbackFrom3P {
		return false
	}
	fam := nonEmpty(strings.TrimSpace(mem.ModelFamily), inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested))
	if !Is3PQuotaFamily(fam) {
		return false
	}
	swarmID := ls.aggregate.SwarmID()
	unitKey := swarmID + ":" + rec.Name
	enabled, evalRes := m.IsExperimentEnabledFast("3p_verifier_tiering", unitKey)
	if !enabled {
		return false
	}

	effectiveTier := NormalizeCostTier(rec.CostTier)
	if effectiveTier == "" {
		effectiveTier = NormalizeCostTier(mem.CostTier)
	}
	if effectiveTier == "" {
		effectiveTier = CostTierStandard
	}
	hasPriorDissent := rec.CodeReworkCount > 0 || slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent })

	models := m.recoveryModelsSnapshot()
	codex := m.isCodexMember(mem)
	guideAllowed := memberGuidePredicateLocked(ls, mem, rec, codex, false)
	modelsExplicit := len(models) > 0
	models = applyGuideFilterToModels(models, guideAllowed)
	catalogHasModel := func(enum string) bool {
		if len(models) == 0 {
			return !modelsExplicit
		}
		for _, cand := range models {
			if strings.EqualFold(strings.TrimSpace(cand.ModelEnum), strings.TrimSpace(enum)) && !cand.Disabled {
				return true
			}
		}
		return false
	}

	var (
		newAlias, newEnum, newLabel, newFam, newBid string
		newRank                                     int
		isGoogleFallback, found                     bool
	)
	prof := currentCompiledProfile()
	targetAlias := ""
	switch {
	case rec.Generation > 1 || hasPriorDissent || strings.EqualFold(effectiveTier, CostTierCritical):
		targetAlias = prof.threePVerifierAliasForTier(fam, CostTierCritical)
	case strings.EqualFold(effectiveTier, CostTierTrivial):
		if len(models) > 0 {
			lowRef := prof.threePVerifierAliasForTier(fam, CostTierStandard)
			lowRank := InferModelCostRank(lowRef, lowRef, lowRef)
			if fbRes, fbAlias, fbOk := googleFallbackFor3PWithGuide(lowRank, ls.activeWorkerCheckpointsLocked(rec.Name), models, modelsExplicit, m.bucketCtrl, m.CongestionSnapshot(), guideAllowed); fbOk && fbRes.Enum != "" {
				fbBid := m.bucketCtrl.BucketForModel(nonEmpty(fbRes.Enum, fbAlias), fbRes.Label)
				if fbBid == "" || !m.bucketCtrl.IsBucketFrozen(fbBid) {
					newAlias = nonEmpty(fbAlias, fbRes.Enum)
					newEnum = fbRes.Enum
					newLabel = fbRes.Label
					newFam = inferModelFamily(fbRes.Label, fbRes.Enum, newAlias)
					newBid = fbBid
					newRank = InferModelCostRank(fbRes.Label, fbRes.Enum, newAlias)
					isGoogleFallback = true
					found = true
				}
			}
		}
		if !found {
			targetAlias = prof.threePVerifierAliasForTier(fam, CostTierStandard)
		}
	case strings.EqualFold(effectiveTier, CostTierStandard):
		targetAlias = prof.threePVerifierAliasForTier(fam, CostTierStandard)
	case strings.EqualFold(effectiveTier, CostTierComplex):
		targetAlias = prof.threePVerifierAliasForTier(fam, CostTierComplex)
	default:
		return false
	}

	if !found && targetAlias != "" {
		a, e, l, f, b, r, ok := resolveModelSpecForSwarmWithGuide(targetAlias, models, modelsExplicit, m.bucketCtrl, guideAllowed)
		if !ok || !catalogHasModel(e) {
			return false
		}
		if b != "" && m.bucketCtrl.IsBucketFrozen(b) {
			return false
		}
		newAlias, newEnum, newLabel, newFam, newBid, newRank, found = a, e, l, f, b, r, true
	}
	if !found || newEnum == "" || strings.EqualFold(newEnum, mem.ModelEnum) {
		return false
	}
	cand := buildCandidateMember(mem, newEnum, newLabel, newAlias)
	if checkEligibility(ls.reviewEligibilityLocked(&cand, rec), RoleVerifier) != nil ||
		checkMemberCandidateEligibilityLocked(ls, mem, rec, codex, isGoogleFallback, false, newEnum, newLabel, newAlias) != nil {
		return false
	}

	prevEnumRaw, prevLabelRaw, prevReqRaw := mem.ModelEnum, mem.ModelLabel, mem.ModelRequested
	prevLabel := nonEmpty(mem.ModelLabel, nonEmpty(mem.ModelRequested, "default"))
	prevReq := nonEmpty(mem.ModelRequested, prevLabel)
	now := m.nowForLineage().UTC()
	ch := lifecycle.AutomaticModelChange{
		Expected:       lifecycle.ObserveMemberModel(mem),
		Kind:           lifecycle.ModelCascade,
		Requested:      newAlias,
		Enum:           newEnum,
		Label:          newLabel,
		Family:         nonEmpty(newFam, inferModelFamily(newLabel, newEnum, newAlias)),
		CostTier:       CostTierFromRank(newRank),
		BucketID:       newBid,
		UpdateBucket:   true,
		FallbackFrom3P: isGoogleFallback,
		PreviousModel:  prevReq,
		Now:            now,
	}
	if err := prepareAutomaticModelChangeGuardLocked(ls, mem, rec, &ch); err != nil {
		return false
	}
	next, applyErr := ls.aggregate.AdaptMemberModel(ch)
	if applyErr != nil {
		return false
	}
	*mem = *next
	m.OnExperimentModelSwitchLocked(ls, rec, mem, prevEnumRaw, prevLabelRaw, prevReqRaw, now)
	ls.aggregate.Touch(now)
	ls.dirtySet.MarkMember(mem.Name)
	m.syncPoolVerifierLocked(ls, mem)

	bucketPct, hoursToReset := m.bucketTelemetrySnapshot(newBid, now)
	wtuWeight := ModelWTUWeight(newLabel, newEnum, newAlias)
	m.RecordRoutingDecisionTelemetry(swarmID, rec.Name, mem.Name, mem.Role, effectiveTier, prevReq, CascadeDecision{
		Resolved:        lsclient.ResolvedModel{Enum: newEnum, Label: newLabel},
		Alias:           newAlias,
		BucketID:        newBid,
		Family:          mem.ModelFamily,
		Operator:        "verifier_tiering",
		TelemetryReason: "verifier_tiering",
		BucketPct:       bucketPct,
		HoursToReset:    hoursToReset,
		WTUWeight:       wtuWeight,
		Cascaded:        true,
		FallbackFrom3P:  isGoogleFallback,
	}, evalRes.ExperimentID, evalRes.Arm)

	meta := map[string]string{
		"from_model": prevLabel,
		"to_model":   mem.ModelLabel,
		"to_enum":    mem.ModelEnum,
		"to_alias":   mem.ModelRequested,
		"operator":   "verifier_tiering",
	}
	addCascadeIdentityMeta(meta, mem, prevEnumRaw, prevReqRaw)
	if mem.BucketID != "" {
		meta["bucket_id"] = mem.BucketID
	}
	if isGoogleFallback {
		meta["fallback_from_3p"] = "true"
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindSystem,
		Action:   "model_cascaded",
		Author:   RoleCoordinator,
		Mentions: []string{mem.Name},
		TaskName: rec.Name,
		Text:     fmt.Sprintf("Verifier tiering @%s (%s, gen=%d) from %s -> %s (%s)", mem.Name, effectiveTier, rec.Generation, prevLabel, mem.ModelLabel, mem.ModelEnum),
		Meta:     meta,
	})
	return true
}

// maybeCascadeRemoteVerifierForDispatchLocked spills a remote Comlink verifier off a bucket
// with >=2 recent 429s or a frozen/3P-floor-breached bucket before dispatching a new review,
// reusing cached models under ls.mu.
func (m *Manager) maybeCascadeRemoteVerifierForDispatchLocked(ls *liveSwarm, mem *MemberRecord, taskName string) bool {
	if m == nil || m.bucketCtrl == nil || ls == nil || !ls.aggregate.Hydrated() {
		return false
	}
	if mem == nil || mem.State == MemberStateKilled || mem.Transport != TransportComlink || mem.Role != RoleVerifier {
		return false
	}
	bid := m.memberBucketID(mem)
	if !isMemberHardPinned(mem) && bid != "" && (m.bucketCtrl.Recent429Count(bid) >= 2 || m.bucketCtrl.IsBucketFrozen(bid)) {
		if switched, _ := m.tryCascadeMemberModelLocked(ls, mem, taskName, m.recoveryModelsSnapshot()); switched {
			return true
		}
	}
	m.recordVerifierOvershootIf3PFrozenLocked(ls, mem, taskName)
	return false
}

// maybeCascadeLocalVerifierForDispatchLocked spills a local verifier off a frozen/3P-floor
// or 429-degraded bucket before waking it for a review.
func (m *Manager) maybeCascadeLocalVerifierForDispatchLocked(ls *liveSwarm, mem *MemberRecord, taskName string) bool {
	if m == nil || m.bucketCtrl == nil || ls == nil || !ls.aggregate.Hydrated() {
		return false
	}
	if mem == nil || mem.State == MemberStateKilled || mem.Transport == TransportComlink || mem.Transport == TransportExec || mem.Role != RoleVerifier {
		return false
	}
	switched := false
	bid := m.memberBucketID(mem)
	if !isMemberHardPinned(mem) && bid != "" && (m.bucketCtrl.Recent429Count(bid) >= 2 || m.bucketCtrl.IsBucketFrozen(bid)) {
		if ok, _ := m.tryCascadeMemberModelLocked(ls, mem, taskName, m.recoveryModelsSnapshot()); ok {
			switched = true
		}
	}
	if !switched && taskName != "" {
		if rec := ls.aggregate.Task(taskName); rec != nil {
			if m.maybeApplyVerifierTieringLocked(ls, mem, rec) {
				switched = true
			}
		}
	}
	m.recordVerifierOvershootIf3PFrozenLocked(ls, mem, taskName)
	return switched
}
