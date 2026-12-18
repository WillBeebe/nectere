package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/faritext"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/reviewpolicy"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (m *Manager) registerBlackboardAnnealHook(swarmID string) {
	if m == nil || strings.TrimSpace(swarmID) == "" {
		return
	}
	RegisterBlackboardPutHook(swarmID, func(entry BlackboardEntry) {
		m.jevOnBlackboardPut(entry)
		if m.dynamicModel != nil {
			m.dynamicModel.onBlackboardPut(entry)
		}
		if entry.Kind != BlackboardKindContract && entry.Kind != BlackboardKindInterfaceReservation {
			return
		}
		author := normalizeMemberName(entry.Author)
		if author == "" {
			return
		}
		ls, err := m.getLiveShallow(entry.SwarmID)
		if err != nil {
			return
		}
		ls.mu.Lock()
		if ls.aggregate.ApplyContractPosted(lifecycle.ContractPostedCommand{Author: author, Kind: entry.Kind, CreatedAt: entry.CreatedAt}) {
			ls.snapshots.invalidatePublished()
			ls.dirtySet.MarkMember(author)
			ls.dirty.Store(true)
		}
		ls.mu.Unlock()
	})
}

func (m *Manager) markMemberStepAnnealEligible(swarmID, memberName, expectedConversation string, stepCount uint32) {
	if m == nil || swarmID == "" || memberName == "" || stepCount < ReadOnlyAnnealStepThreshold {
		return
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return
	}
	ls.mu.Lock()
	if ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive {
		if mem := ls.aggregate.Member(memberName); mem != nil && mem.ConversationID == expectedConversation && !mem.StepAnnealEligible {
			eligible, threshold := m.memberStepAnnealingPolicyLocked(ls, mem)
			if eligible && stepCount >= threshold {
				if _, err := ls.aggregate.MarkMemberStepAnnealEligible(lifecycle.ObserveEnrollment(mem)); err == nil {
					ls.snapshots.invalidatePublished()
					ls.dirtySet.MarkMember(memberName)
					ls.dirty.Store(true)
				}
			}
		}
	}
	ls.mu.Unlock()
}

// activeWorkerCheckpointsLocked returns Google checkpoints currently used by active
// workers (or bound task's assignee) so 3P-exhausted verifiers prefer checkpoint-diverse
// Google fallback models. Falls back to existing Google verifiers' checkpoints when no
// workers are enrolled yet. Caller MUST hold ls.mu.
func (ls *liveSwarm) activeWorkerCheckpointsLocked(taskName string) []string {
	if ls == nil || !ls.aggregate.Hydrated() {
		return nil
	}
	var avoid []string
	addCP := func(cp string) {
		cp = strings.TrimSpace(cp)
		if cp == "" || cp == "other" || slices.Contains(avoid, cp) {
			return
		}
		avoid = append(avoid, cp)
	}
	if rawTask := strings.TrimSpace(taskName); rawTask != "" {
		t := ls.aggregate.Task(sanitizeName(rawTask))
		if t == nil {
			t = ls.aggregate.Task(rawTask)
		}
		if t != nil && t.Assignee != "" {
			if am := ls.aggregate.Member(t.Assignee); am != nil && am.State != MemberStateKilled {
				fam := nonEmpty(am.ModelFamily, inferModelFamily(am.ModelLabel, am.ModelEnum, am.ModelRequested))
				if fam == "google" {
					addCP(InferModelCheckpoint(am.ModelLabel, am.ModelEnum, am.ModelRequested))
				}
			}
		}
	}
	counts := make(map[string]int)
	totalGoogleWorkers := 0
	for _, mem := range ls.aggregate.Members() {
		if mem == nil || mem.State == MemberStateKilled || mem.Role != RoleWorker {
			continue
		}
		fam := nonEmpty(mem.ModelFamily, inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested))
		if fam != "google" {
			continue
		}
		cp := InferModelCheckpoint(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
		if cp != "" && cp != "other" {
			counts[cp]++
			totalGoogleWorkers++
		}
	}
	if totalGoogleWorkers > 0 {
		type cpCount struct {
			cp  string
			cnt int
		}
		var ranked []cpCount
		for cp, cnt := range counts {
			ranked = append(ranked, cpCount{cp: cp, cnt: cnt})
		}
		sort.Slice(ranked, func(i, j int) bool {
			if ranked[i].cnt != ranked[j].cnt {
				return ranked[i].cnt > ranked[j].cnt
			}
			return ranked[i].cp < ranked[j].cp
		})
		for _, rc := range ranked {
			if len(ranked) == 1 || rc.cnt*2 >= totalGoogleWorkers {
				addCP(rc.cp)
			}
		}
	}
	if len(avoid) == 0 {
		var verCPs []string
		for _, mem := range ls.aggregate.Members() {
			if mem == nil || mem.State == MemberStateKilled || mem.Role != RoleVerifier {
				continue
			}
			fam := nonEmpty(mem.ModelFamily, inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested))
			if fam != "google" {
				continue
			}
			cp := InferModelCheckpoint(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
			if cp != "" && cp != "other" && !slices.Contains(verCPs, cp) {
				verCPs = append(verCPs, cp)
			}
		}
		sort.Strings(verCPs)
		for _, cp := range verCPs {
			addCP(cp)
		}
	}
	return avoid
}

// inferSpawnCostTierLocked infers the cost tier for an auto-modeled worker spawn:
// exact task CostTier when taskName is set; otherwise the unanimous non-empty CostTier
// across registered unclaimed tasks sharing taskPrefix ("" when empty or mixed).
// Caller MUST hold ls.mu; performs no RPCs.
func (ls *liveSwarm) inferSpawnCostTierLocked(taskName, taskPrefix string) string {
	tier, _ := ls.inferSpawnTaskContextLocked(taskName, taskPrefix)
	return tier
}

// SwitchModel updates a member's pinned model for subsequent turns without killing its conversation.
func (m *Manager) SwitchModel(ctx context.Context, swarmID, callerConvID, targetName, modelQuery string) (*MemberRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	target := normalizeMemberName(targetName)
	if target == "" {
		target = caller
	}
	if strings.TrimSpace(modelQuery) == "" {
		return nil, errors.New("model is required")
	}

	enum, label, err := m.resolveSwitchModel(ctx, ls, caller, target, modelQuery)
	if err != nil {
		return nil, err
	}

	ls.mu.Lock()
	unlocked := false
	defer func() {
		if !unlocked {
			ls.mu.Unlock()
		}
	}()
	mem, err := ls.switchTargetLocked(caller, target, modelQuery)
	if err != nil {
		return nil, err
	}
	if err := checkMemberModelGuideLocked(ls, mem, "", enum, label, modelQuery); err != nil {
		return nil, err
	}
	newFamily := inferModelFamily(label, enum, modelQuery)
	newRank := InferModelCostRank(label, enum, modelQuery)
	if err := checkModelRankCap(newRank, ls.maxCostTierRankLocked()); err != nil {
		return nil, err
	}
	callerRec := ls.aggregate.Member(caller)
	if (callerRec == nil || callerRec.Role != RoleCoordinator) && mem.ModelFamily != "" && newFamily != mem.ModelFamily {
		for _, t := range ls.aggregate.Tasks() {
			if t == nil {
				continue
			}
			if t.Status == TaskStatusAccepted || t.Status == TaskStatusRejected || t.Status == TaskStatusIncomplete {
				continue
			}
			if slices.Contains(t.RequiredWitnesses, target) {
				return nil, fmt.Errorf("non-coordinator cannot switch @%s model family (%s -> %s) while assigned as active witness on task %q",
					target, mem.ModelFamily, newFamily, t.Name)
			}
		}
	}
	now := time.Now().UTC()
	newBucketID := ""
	if m.bucketCtrl != nil {
		newBucketID = m.bucketCtrl.BucketForModel(nonEmpty(enum, modelQuery), label)
	}
	mem, switchErr := ls.aggregate.SwitchMemberModel(lifecycle.MemberModelSwitch{Expected: lifecycle.ObserveEnrollment(mem), Requested: modelQuery, Enum: enum, Label: label, Family: newFamily,
		CostTier: CostTierFromRank(newRank), BucketID: newBucketID, UpdateBucket: m.bucketCtrl != nil, ExplicitPin: m.isCodexMember(mem) || (callerRec != nil && callerRec.Role == RoleCoordinator), Now: now})
	if switchErr != nil {
		return nil, switchErr
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindSystem,
		Action:   "model_switched",
		Author:   caller,
		Mentions: []string{target},
		Text:     fmt.Sprintf("Switched @%s to %s (%s)", target, label, enum),
	})
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkMember(target)
	_ = ls.flushDirtyLocked()
	if mem.Role == RoleVerifier && !mem.Inherited && ls.treeTracker != nil {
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
	out := cloneMember(mem)
	ls.mu.Unlock()
	unlocked = true
	m.syncActiveConvsIndex()
	m.RecordMCPActivity(callerConvID)
	return out, nil
}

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
		if m.Disabled {
			disabledInCatalog = true
			continue
		}
		alias = nonEmpty(cAlias, q)
		enum = m.ModelEnum
		label = m.Label
		family = nonEmpty(AutoEnrollModel(m).family, inferModelFamily(label, enum, alias))
		rank = InferModelCostRank(label, enum, alias)
		if bc != nil {
			bucketID = bc.BucketForModel(nonEmpty(enum, alias), label)
		}
		return alias, enum, label, family, bucketID, rank, true
	}
	if disabledInCatalog {
		return "", "", "", "", "", 0, false
	}
	if cEnum, cLabel, cFam, cRank, found := CanonicalModelSpec(q); found {
		for _, m := range models {
			if strings.EqualFold(strings.TrimSpace(m.ModelEnum), strings.TrimSpace(cEnum)) && m.Disabled {
				return "", "", "", "", "", 0, false
			}
		}
		alias = nonEmpty(canonicalAliasForEnum(cEnum), q)
		if bc != nil {
			bucketID = bc.BucketForModel(nonEmpty(cEnum, alias), cLabel)
		}
		return alias, cEnum, cLabel, cFam, bucketID, cRank, true
	}
	return "", "", "", "", "", 0, false
}

func (ls *liveSwarm) activeMemberTaskGenLocked(memberName, taskName string) uint64 {
	if ls == nil || !ls.aggregate.Hydrated() {
		return 0
	}
	return ls.aggregate.ActiveMemberTaskGeneration(memberName, taskName)
}

// tryAnnealMemberModelLocked steps mem one rung down the Google 40k Flash Trust ladder
// when annealing is enabled, respecting verifiers, ExplicitModelPin, MinSwitchCooldown,
// AnnealBlockedGen anti-thrash, and the Rank-2 warm-lease floor (zero RPCs under ls.mu).
func (m *Manager) tryAnnealMemberModelLocked(ls *liveSwarm, mem *MemberRecord, taskName, trigger string) (bool, string) {
	return m.tryAnnealMemberModelWithMinRankLocked(ls, mem, taskName, trigger, 0)
}

func isTrivialReadOnlyScoutMemberOrTask(mem *MemberRecord, rec *TaskRecord) bool {
	var in MemberSelectionTrivialScoutInput
	if mem != nil {
		in.Agent = faritext.Exact(faritext.FoldASCII(strings.TrimSpace(mem.Agent)))
		in.QuotaClass = faritext.Exact(EffectiveQuotaClass(mem.QuotaClass, mem.Role))
	}
	if rec != nil {
		in.ReadOnly = rec.ReadOnly
		in.Tier = faritext.Exact(faritext.FoldASCII(strings.TrimSpace(rec.CostTier)))
	}
	res, err := MemberSelectionTrivialScout(in)
	return err == nil && res.Ruling == "grant" && res.Value
}

func isSpecDefectOrMissingFileDissent(rec *TaskRecord, assessment string) bool {
	if rec != nil && rec.ReportOutcome == nex.WorkSpecDefect {
		return true
	}
	hasIndicator := func(raw string) bool {
		low := strings.ToLower(raw)
		for _, needle := range []string{
			"spec_defect",
			"specification_defect",
			"specification defect",
			"missing file",
			"missing-file",
			"file not found",
			"no such file",
			"does not exist",
			"path not found",
			"stale checkout",
			"stale remote",
			"nonexistent file",
			"non-existent file",
		} {
			if strings.Contains(low, needle) {
				return true
			}
		}
		return false
	}
	if hasIndicator(assessment) {
		return true
	}
	if rec != nil {
		for _, rev := range rec.Reviews {
			if rev.Dissent && hasIndicator(rev.Assessment) {
				return true
			}
		}
	}
	return false
}

func (m *Manager) tryAnnealMemberModelWithMinRankLocked(ls *liveSwarm, mem *MemberRecord, taskName, trigger string, minRank int) (bool, string) {
	if ls == nil || !ls.aggregate.Hydrated() || mem == nil || mem.State == MemberStateKilled {
		return false, ""
	}
	// Mesh Bug #3: never anneal DOWN on gen>=2 blocking dissent rework.
	if ls.aggregate.IsReworkTaskForMember(mem.Name, taskName) {
		return false, ""
	}
	if mem.Transport == TransportExec || mem.Role == RoleVerifier {
		return false, ""
	}
	quota := resolveMemberQuota(mem.QuotaClass, mem.Role)
	if quota.ZeroTokenExec || quota.UsesReserve {
		return false, ""
	}
	codex := m.isCodexMember(mem)
	if mem.ExplicitModelPin && (!mem.AllowSpillover || codex) {
		return false, ""
	}
	mode := NormalizeAnnealingMode(nonEmpty(mem.AnnealingMode, ls.aggregate.AnnealingMode()))
	if mode == "" || mode == AnnealingModeOff {
		return false, ""
	}
	if m != nil && m.dynamicModel != nil && m.dynamicModel.shouldSuppressLegacyAnnealLocked(ls, mem, taskName) {
		return false, ""
	}

	now := time.Now().UTC()
	if m != nil {
		now = m.nowForLineage().UTC()
	}
	if !mem.LastModelSwitchAt.IsZero() && now.Sub(mem.LastModelSwitchAt) < MinSwitchCooldown {
		return false, ""
	}
	if activeGen := ls.activeMemberTaskGenLocked(mem.Name, taskName); mem.AnnealBlockedGen > 0 && activeGen > 0 && activeGen <= mem.AnnealBlockedGen {
		return false, ""
	}

	var (
		models []lsclient.ModelInfo
		bc     *BucketQuotaController
		cong   CongestionSnapshot
		estCtx int
	)
	if m != nil {
		bc = m.bucketCtrl
		models = m.recoveryModelsSnapshot()
		cong = m.CongestionSnapshot()
		estCtx = estimateConvCtxTokens(m.usageTracker, mem.ConversationID)
	}
	if codex && !IsCodexModelCatalog(models) {
		return false, ""
	}

	wtuThreshold := ls.aggregate.WTUOffloadCtxTokens()
	if wtuThreshold <= 0 {
		if mode == AnnealingModeAggressive {
			wtuThreshold = AggressiveWTUOffloadCtxTokens
		} else {
			wtuThreshold = DefaultWTUOffloadCtxTokens
		}
	}
	wtuTriggered := wtuThreshold > 0 && estCtx >= wtuThreshold
	if !mem.ContractPosted && mem.TasksCompleted < 1 && !mem.StepAnnealEligible && !wtuTriggered {
		return false, ""
	}
	if trigger == "" && wtuTriggered {
		trigger = "wtu_ctx"
	}

	taskReadOnly, taskCostTier := memberAnnealTaskContextLocked(ls, mem, taskName)
	warmLease := mem.KickoffDelivered || mem.TasksCompleted > 0 || mem.ContractPosted || mem.StepAnnealEligible || mem.PostCount > 0
	curLabel := nonEmpty(mem.ModelLabel, mem.ModelRequested)
	alias, nextEnum, nextLabel, nextFam, note, ok := SelectNextAnnealRung(AnnealingRequest{
		CurrentEnum:    mem.ModelEnum,
		CurrentLabel:   curLabel,
		InitialModel:   mem.InitialModel,
		Role:           mem.Role,
		QuotaClass:     mem.QuotaClass,
		WarmLease:      warmLease,
		EstCtxTokens:   estCtx,
		AnnealStep:     mem.AnnealStep,
		AllowLiteFloor: mode == AnnealingModeAggressive || taskReadOnly || taskCostTier == CostTierTrivial,
		ReadOnly:       taskReadOnly,
		TaskCostTier:   taskCostTier,
		Models:         models,
		Buckets:        bc,
		ModelProfile:   driverModelProfile(m.ls),
		Congestion:     cong,
	})
	if !ok || nextEnum == "" || strings.EqualFold(nextEnum, mem.ModelEnum) ||
		checkMemberModelGuideLocked(ls, mem, taskName, nextEnum, nextLabel, alias) != nil {
		return false, ""
	}
	newRank := InferModelCostRank(nextLabel, nextEnum, alias)
	effectiveMinRank := minRank
	if taskReadOnly && effectiveMinRank > 2 {
		effectiveMinRank = 2
	} else if memberTaskIsMultiFileConcurrencyLocked(ls, mem, taskName) && effectiveMinRank < 3 {
		effectiveMinRank = 3
	}
	if effectiveMinRank > 0 && newRank < effectiveMinRank {
		return false, ""
	}
	if err := checkModelRankCap(newRank, ls.maxCostTierRankLocked()); err != nil {
		return false, ""
	}
	newBid := ""
	if bc != nil {
		newBid = bc.BucketForModel(nonEmpty(nextEnum, alias), nextLabel)
		if newBid != "" {
			if bc.IsBucketFrozen(newBid) {
				return false, ""
			}
			if bc.IsVerifierReserveActive(newBid) {
				return false, ""
			}
		}
	}

	prevLabel := nonEmpty(mem.ModelLabel, nonEmpty(mem.ModelRequested, nonEmpty(mem.ModelEnum, "default")))
	prevModelRef := nonEmpty(mem.ModelRequested, nonEmpty(mem.ModelEnum, prevLabel))
	if codex {
		prevModelRef = nonEmpty(mem.ModelEnum, prevModelRef)
	}
	next, err := ls.aggregate.AdaptMemberModel(lifecycle.AutomaticModelChange{
		Expected: lifecycle.ObserveMemberModel(mem), Kind: lifecycle.ModelAnneal,
		Requested: nonEmpty(alias, nextEnum), Enum: nextEnum, Label: nextLabel,
		Family: nonEmpty(nextFam, inferModelFamily(nextLabel, nextEnum, alias)), CostTier: CostTierFromRank(newRank),
		BucketID: newBid, UpdateBucket: true, PreviousModel: prevModelRef, Now: now,
	})
	if err != nil {
		return false, ""
	}
	*mem = *next
	ls.aggregate.Touch(now)
	ls.dirtySet.MarkMember(mem.Name)

	meta := map[string]string{
		"from_model":  prevLabel,
		"to_model":    nextLabel,
		"to_enum":     nextEnum,
		"to_alias":    mem.ModelRequested,
		"trigger":     nonEmpty(trigger, "thermostat"),
		"anneal_step": strconv.Itoa(mem.AnnealStep),
	}
	if newBid != "" {
		meta["bucket_id"] = newBid
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindSystem,
		Action:   "model_annealed",
		Author:   RoleCoordinator,
		Mentions: []string{mem.Name},
		TaskName: taskName,
		Text:     fmt.Sprintf("Thermostat annealed @%s from %s -> %s (%s, trigger=%s, step=%d): %s", mem.Name, prevLabel, nextLabel, nextEnum, nonEmpty(trigger, "thermostat"), mem.AnnealStep, note),
		Meta:     meta,
	})
	return true, note
}

func (m *Manager) maybeAnnealEligibleWorkerLocked(ls *liveSwarm, mem *MemberRecord, taskName string, minRank int) (bool, string) {
	if ls == nil || !ls.aggregate.Hydrated() || mem == nil || mem.State == MemberStateKilled {
		return false, ""
	}
	if mem.Role == RoleVerifier || UsesVerifierReserve(mem.QuotaClass, mem.Role) {
		return false, ""
	}
	mode := NormalizeAnnealingMode(nonEmpty(mem.AnnealingMode, ls.aggregate.AnnealingMode()))
	if mode == "" || mode == AnnealingModeOff {
		return false, ""
	}
	if m != nil && m.dynamicModel != nil && m.dynamicModel.shouldSuppressLegacyAnnealLocked(ls, mem, taskName) {
		return false, ""
	}
	wtuThreshold := ls.aggregate.WTUOffloadCtxTokens()
	if wtuThreshold <= 0 {
		if mode == AnnealingModeAggressive {
			wtuThreshold = AggressiveWTUOffloadCtxTokens
		} else {
			wtuThreshold = DefaultWTUOffloadCtxTokens
		}
	}
	estCtx := 0
	if m != nil && m.usageTracker != nil {
		estCtx = estimateConvCtxTokens(m.usageTracker, mem.ConversationID)
	}
	trigger := ""
	switch {
	case mem.StepAnnealEligible:
		trigger = "step_threshold"
	case mem.ContractPosted:
		trigger = "contract_posted"
	case mem.TasksCompleted >= 1:
		trigger = "tasks_completed"
	case isWTUMemberModel(mem) && estCtx >= wtuThreshold:
		trigger = "wtu_ctx_offload"
	default:
		return false, ""
	}
	return m.tryAnnealMemberModelWithMinRankLocked(ls, mem, taskName, trigger, minRank)
}

// escalateMemberLocked promotes memberName one rung up the capability ladder
// (or symmetrically re-heats an annealed member back toward AnnealedFrom/InitialModel)
// via SelectNextVerticalRung (enforcing maxCostTierRankLocked, skipping frozen/disabled/degraded
// rungs, and cascading exhausted 3P verifiers to checkpoint-diverse Google models unless
// RequireStrictCrossFamily is set) without killing its conversation.
func (manager *Manager) escalateMemberLocked(ls *liveSwarm, memberName, reason string, liveCodexModels []lsclient.ModelInfo) (string, bool) {
	return manager.escalateMemberForTaskWithOptionsLocked(ls, memberName, reason, nil, false, liveCodexModels)
}

func (manager *Manager) escalateMemberForTaskLocked(ls *liveSwarm, memberName, reason string, rec *TaskRecord) (string, bool) {
	return manager.escalateMemberForTaskWithOptionsLocked(ls, memberName, reason, rec, false, nil)
}

// escalateMemberWithOptionsLocked promotes memberName up the capability ladder
// (or symmetrically re-heats an annealed member back toward AnnealedFrom/InitialModel)
// via SelectNextVerticalRung. When jumpToCeiling is true, it jumps directly to the
// highest healthy rung under maxCostTierRankLocked instead of stepping 1 rung at a time.
func (manager *Manager) escalateMemberWithOptionsLocked(ls *liveSwarm, memberName, reason string, jumpToCeiling bool) (string, bool) {
	return manager.escalateMemberForTaskWithOptionsLocked(ls, memberName, reason, nil, jumpToCeiling, nil)
}

func (manager *Manager) escalateMemberForTaskWithOptionsLocked(ls *liveSwarm, memberName, reason string, rec *TaskRecord, jumpToCeiling bool, liveCodexModels []lsclient.ModelInfo) (string, bool) {
	mem := ls.aggregate.Member(memberName)
	if mem == nil || mem.State == MemberStateKilled {
		return "", false
	}
	codex := manager.isCodexMember(mem)
	if (mem.ExplicitModelPin && (!mem.AllowSpillover || codex)) || (codex && !IsCodexModelCatalog(liveCodexModels)) {
		return "", false
	}
	maxRank := ls.maxCostTierRankLocked()
	// Mesh Bug #7: never auto-escalate trivial/read_only micro-shard-scout workers above Rank 2 (Flash Next) into Pro Next.
	if isTrivialReadOnlyScoutMemberOrTask(mem, rec) && (maxRank <= 0 || maxRank > 2) {
		maxRank = 2
	}
	var (
		models           []lsclient.ModelInfo
		bc               *BucketQuotaController
		cong             CongestionSnapshot
		avoidCheckpoints []string
	)
	if manager != nil {
		bc = manager.bucketCtrl
		if codex {
			models = liveCodexModels
		} else if bc != nil {
			models = bc.ModelsSnapshot()
		}
		cong = manager.CongestionSnapshot()
	}
	reheatedLabel := ""
	taskName := ""
	if rec != nil {
		taskName = rec.Name
	}
	if mem.AnnealStep > 0 && (mem.InitialModel != "" || mem.AnnealedFrom != "") {
		reheatQuery := nonEmpty(mem.AnnealedFrom, mem.InitialModel)
		if alias, nextEnum, nextLabel, nextFam, nextBid, nextRank, rOK := resolveMemberReheat(mem, reheatQuery, models, bc, cong, codex); rOK &&
			!strings.EqualFold(nextEnum, mem.ModelEnum) &&
			(maxRank <= 0 || nextRank <= maxRank) {
			bucketBlocked := bc != nil && nextBid != "" &&
				(bc.IsBucketFrozen(nextBid) || (!UsesVerifierReserve(mem.QuotaClass, mem.Role) && bc.IsVerifierReserveActive(nextBid)))
			if !bucketBlocked && checkMemberModelGuideLocked(ls, mem, taskName, nextEnum, nextLabel, alias) == nil {
				prevLabel := nonEmpty(mem.ModelLabel, nonEmpty(mem.ModelRequested, "default"))
				now := time.Now().UTC()
				if manager != nil {
					now = manager.nowForLineage().UTC()
				}
				blockGen := ls.activeMemberTaskGenLocked(memberName, "")
				if rec != nil && rec.Generation > blockGen {
					blockGen = rec.Generation
				}
				next, err := ls.aggregate.AdaptMemberModel(lifecycle.AutomaticModelChange{
					Expected: lifecycle.ObserveMemberModel(mem), Kind: lifecycle.ModelReheat,
					Requested: alias, Enum: nextEnum, Label: nextLabel, Family: nextFam, CostTier: CostTierFromRank(nextRank),
					BucketID: nextBid, UpdateBucket: true, BlockGeneration: blockGen, Now: now,
				})
				if err != nil {
					return "", false
				}
				*mem = *next
				ls.aggregate.Touch(now)
				ls.dirtySet.MarkMember(memberName)
				meta := map[string]string{
					"from_model":           prevLabel,
					"to_model":             nextLabel,
					"to_enum":              nextEnum,
					"reheated_from_anneal": "true",
					"anneal_step":          strconv.Itoa(mem.AnnealStep),
				}
				if alias != "" {
					meta["to_alias"] = alias
				}
				if mem.BucketID != "" {
					meta["bucket_id"] = mem.BucketID
				}
				if mem.AnnealBlockedGen > 0 {
					meta["anneal_blocked_gen"] = strconv.FormatUint(mem.AnnealBlockedGen, 10)
				}
				_, _ = manager.appendBoardLocked(ls, BoardEntry{
					Kind:     BoardKindSystem,
					Action:   "model_escalated",
					Author:   RoleCoordinator,
					Mentions: []string{memberName},
					Text:     fmt.Sprintf("Re-heated @%s from %s -> %s (%s): %s", memberName, prevLabel, nextLabel, nextEnum, reason),
					Meta:     meta,
				})
				ls.aggregate.AppendAttention(AttentionEvent{
					ID:         fmt.Sprintf("escalate-%s-%d", memberName, ls.aggregate.BoardSeq()),
					Timestamp:  now,
					MemberName: memberName,
					Kind:       "model_escalated",
					Summary:    fmt.Sprintf("Re-heated @%s: %s -> %s", memberName, prevLabel, nextLabel),
					Detail:     reason,
				})
				if manager != nil && manager.dynamicModel != nil {
					escTask := rec
					if escTask == nil {
						for _, tn := range ls.aggregate.TaskOrder() {
							if candT := ls.aggregate.Task(tn); candT != nil && candT.Status == TaskStatusActive && candT.Assignee == memberName {
								escTask = candT
								break
							}
						}
					}
					manager.dynamicModel.onTaskEscalatedLocked(ls, escTask, mem, reason)
				}

				ceilingRank := maxRank
				if ceilingRank <= 0 {
					ceilingRank = 4
				}
				if !jumpToCeiling || nextRank >= ceilingRank {
					return nextLabel, true
				}
				reheatedLabel = nextLabel
			}
		}
	}
	if mem.Role == RoleVerifier {
		avoidCheckpoints = ls.activeWorkerCheckpointsLocked("")
	}
	var customLadder []string
	if len(ls.aggregate.EscalationLadder()) > 0 &&
		!isDefaultEscalationLadder(ls.aggregate.EscalationLadder()) &&
		!slices.Equal(ls.aggregate.EscalationLadder(), DefaultCursorEscalationLadder) {
		customLadder = ls.aggregate.EscalationLadder()
	}

	hasLiveCatalog := codex
	for _, m := range models {
		if m.QuotaKnown || m.Disabled || strings.TrimSpace(m.BucketID) != "" {
			hasLiveCatalog = true
			break
		}
	}
	var evalModels []lsclient.ModelInfo
	if hasLiveCatalog {
		evalModels = models
		// If a sparse mock catalog omits the next Google ladder rung's enum and bucket entirely
		// (neither present in models nor tracked in BucketQuotaController), synthesize a neutral
		// entry so SelectNextVerticalRung still honors the canonical ladder while still enforcing
		// MaxRank and skipping any actually-frozen/disabled catalog rungs.
		if !codex && !jumpToCeiling && !UsesVerifierReserve(mem.QuotaClass, mem.Role) {
			if _, defEnum, defLabel, defFam, defOK := NextEscalationTarget(mem.ModelEnum, mem.ModelLabel, mem.ModelRequested, ls.aggregate.EscalationLadder()); defOK && defFam == "google" {
				defInModels := false
				for _, m := range models {
					if strings.EqualFold(strings.TrimSpace(m.ModelEnum), strings.TrimSpace(defEnum)) {
						defInModels = true
						break
					}
				}
				defBucketTracked := false
				if bc != nil {
					if defBid := bc.BucketForModel(defEnum, defLabel); defBid != "" {
						_, defBucketTracked = bc.Status(defBid)
					}
				}
				if !defInModels && !defBucketTracked {
					evalModels = append(slices.Clone(models), lsclient.ModelInfo{
						ModelEnum: defEnum,
						Label:     defLabel,
					})
				}
			}
		}
	}

	alias, nextEnum, nextLabel, nextFam, escNote, fallbackFrom3P, ok := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum:              mem.ModelEnum,
		CurrentLabel:             mem.ModelLabel,
		CurrentRequested:         mem.ModelRequested,
		Role:                     mem.Role,
		QuotaClass:               mem.QuotaClass,
		MaxRank:                  maxRank,
		JumpToCeiling:            jumpToCeiling,
		RequireStrictCrossFamily: ls.aggregate.RequireStrictCrossFamily(),
		AvoidCheckpoints:         avoidCheckpoints,
		CustomLadder:             customLadder,
		Models:                   evalModels,
		Buckets:                  bc,
		ModelProfile:             driverModelProfile(manager.ls),
		Congestion:               cong,
	})
	if !ok {
		if codex || strings.Contains(escNote, ErrStrictCrossFamilyExhausted.Error()) || jumpToCeiling {
			if reheatedLabel != "" {
				return reheatedLabel, true
			}
			return "", false
		}
		// Offline/sparse-catalog fallback clamped strictly to maxCostTierRankLocked().
		a2, e2, l2, f2, ok2 := NextEscalationTarget(mem.ModelEnum, mem.ModelLabel, mem.ModelRequested, ls.aggregate.EscalationLadder())
		if !ok2 {
			if reheatedLabel != "" {
				return reheatedLabel, true
			}
			return "", false
		}
		if maxRank > 0 && InferModelCostRank(l2, e2, a2) > maxRank {
			if reheatedLabel != "" {
				return reheatedLabel, true
			}
			return "", false
		}
		if hasLiveCatalog {
			inCatalog := false
			for _, m := range models {
				if strings.EqualFold(strings.TrimSpace(m.ModelEnum), strings.TrimSpace(e2)) {
					inCatalog = true
					break
				}
			}
			if inCatalog {
				// Model was present in live catalog and rejected by SelectNextVerticalRung (frozen/disabled/reserve).
				return "", false
			}
			if bc != nil {
				candBid := bc.BucketForModel(e2, l2)
				if candBid != "" && (bc.IsBucketFrozen(candBid) || (!UsesVerifierReserve(mem.QuotaClass, mem.Role) && bc.IsVerifierReserveActive(candBid))) {
					return "", false
				}
			}
		}
		alias, nextEnum, nextLabel, nextFam, ok = a2, e2, l2, f2, true
	}
	if !ok || checkMemberModelGuideLocked(ls, mem, taskName, nextEnum, nextLabel, alias) != nil {
		if reheatedLabel != "" {
			return reheatedLabel, true
		}
		return "", false
	}

	prevLabel := nonEmpty(mem.ModelLabel, nonEmpty(mem.ModelRequested, "default"))
	prevReq := nonEmpty(mem.ModelRequested, prevLabel)
	now := time.Now().UTC()
	if manager != nil {
		now = manager.nowForLineage().UTC()
	}
	bucket := mem.BucketID
	if bc != nil {
		bucket = bc.BucketForModel(nonEmpty(nextEnum, alias), nextLabel)
	}
	blockGen := ls.activeMemberTaskGenLocked(memberName, "")
	if rec != nil && rec.Generation > blockGen {
		blockGen = rec.Generation
	}
	next, err := ls.aggregate.AdaptMemberModel(lifecycle.AutomaticModelChange{
		Expected: lifecycle.ObserveMemberModel(mem), Kind: lifecycle.ModelEscalate,
		Requested: alias, Enum: nextEnum, Label: nextLabel, Family: nextFam,
		CostTier: CostTierFromRank(InferModelCostRank(nextLabel, nextEnum, alias)), BucketID: bucket, UpdateBucket: bc != nil,
		FallbackFrom3P: fallbackFrom3P, PreviousModel: prevReq, BlockGeneration: blockGen, Now: now,
	})
	if err != nil {
		if reheatedLabel != "" {
			return reheatedLabel, true
		}
		return "", false
	}
	*mem = *next
	ls.aggregate.Touch(now)
	ls.dirtySet.MarkMember(memberName)
	meta := map[string]string{
		"from_model": prevLabel,
		"to_model":   nextLabel,
		"to_enum":    nextEnum,
	}
	if jumpToCeiling {
		meta["jump_to_ceiling"] = "true"
	}
	if alias != "" {
		meta["to_alias"] = alias
	}
	if mem.BucketID != "" {
		meta["bucket_id"] = mem.BucketID
	}
	if fallbackFrom3P {
		meta["fallback_from_3p"] = "true"
		meta["original_model"] = mem.OriginalModel
	}
	if escNote != "" {
		meta["note"] = escNote
	}
	_, _ = manager.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindSystem,
		Action:   "model_escalated",
		Author:   RoleCoordinator,
		Mentions: []string{memberName},
		Text:     fmt.Sprintf("Auto-escalated @%s from %s -> %s (%s): %s", memberName, prevLabel, nextLabel, nextEnum, reason),
		Meta:     meta,
	})
	ls.aggregate.AppendAttention(AttentionEvent{
		ID:         fmt.Sprintf("escalate-%s-%d", memberName, ls.aggregate.BoardSeq()),
		Timestamp:  now,
		MemberName: memberName,
		Kind:       "model_escalated",
		Summary:    fmt.Sprintf("Auto-escalated @%s: %s -> %s", memberName, prevLabel, nextLabel),
		Detail:     reason,
	})
	if manager != nil && manager.dynamicModel != nil {
		escTask := rec
		if escTask == nil {
			for _, tn := range ls.aggregate.TaskOrder() {
				if candT := ls.aggregate.Task(tn); candT != nil && candT.Status == TaskStatusActive && candT.Assignee == memberName {
					escTask = candT
					break
				}
			}
		}
		manager.dynamicModel.onTaskEscalatedLocked(ls, escTask, mem, reason)
	}

	return nextLabel, true
}

func resolveMemberReheat(mem *MemberRecord, query string, models []lsclient.ModelInfo, bc *BucketQuotaController, cong CongestionSnapshot, codex bool) (alias, enum, label, family, bucketID string, rank int, ok bool) {
	if !codex {
		return resolveModelSpecForSwarm(query, models, bc)
	}
	eval := buildCascadeEvalContext(models, bc, cong, time.Time{})
	res, found := codexRecoveryModel(eval, models, query, mem.QuotaClass, mem.Role)
	if !found || strings.EqualFold(stripCodexEffortSuffix(res.Enum), stripCodexEffortSuffix(mem.ModelEnum)) {
		return "", "", "", "", "", 0, false
	}
	return stripCodexEffortSuffix(res.Enum), res.Enum, res.Label, "openai", bc.BucketForModel(res.Enum, res.Label),
		InferModelCostRank(res.Label, res.Enum, ""), true
}

// tryCascadeMemberModelLocked uses a host catalog observed outside ls.mu.
func (m *Manager) tryCascadeMemberModelLocked(ls *liveSwarm, mem *MemberRecord, taskName string, models []lsclient.ModelInfo) (bool, string) {
	if ls == nil || m == nil || m.bucketCtrl == nil || mem == nil || mem.State == MemberStateKilled {
		return false, ""
	}
	if len(models) == 0 {
		return false, ""
	}
	var avoidCheckpoints []string
	if mem.Role == RoleVerifier {
		avoidCheckpoints = ls.activeWorkerCheckpointsLocked(taskName)
	}
	reqModel := nonEmpty(mem.ModelRequested, nonEmpty(mem.ModelEnum, mem.ModelLabel))
	if reqModel == "" {
		return false, ""
	}
	swarmID := ls.aggregate.SwarmID()
	unitKey := swarmID
	if strings.TrimSpace(taskName) != "" {
		unitKey = swarmID + ":" + strings.TrimSpace(taskName)
	}
	paceOn, paceEval := m.IsExperimentEnabledFast("3p_pace_envelope", unitKey)
	balOn, balEval := m.IsExperimentEnabledFast("gemini_call_balance", unitKey)
	curBid := m.memberBucketID(mem)
	now := m.bucketCtrl.now().UTC()
	burn30m := 0.0
	if curBid != "" {
		burn30m = m.bucketCtrl.RollingBurnPctPerHr(curBid, 30*time.Minute, now)
	}
	costTier := nonEmpty(mem.CostTier, func() string {
		if t := ls.aggregate.Task(taskName); t != nil {
			return t.CostTier
		}
		return ""
	}())
	dec, err := m.resolveMemberQuotaRecovery(mem, models, ls.maxCostTierRankLocked(), CascadeRequest{
		Requested:                reqModel,
		Role:                     mem.Role,
		QuotaClass:               mem.QuotaClass,
		CostTier:                 costTier,
		AllowSpillover:           true,
		RequireStrictCrossFamily: ls.aggregate.RequireStrictCrossFamily(),
		IsAuto:                   false,
		WarmLease:                mem.KickoffDelivered,
		AvoidCheckpoints:         avoidCheckpoints,
		CurrentEnum:              mem.ModelEnum,
		CurrentLabel:             mem.ModelLabel,
		LastSwitchAt:             mem.LastModelSwitchAt,
		Now:                      now,
		HorizontalSwitches:       mem.HorizontalSwitches,
		Rolling30mBurnPctPerHr:   burn30m,
		PaceEnvelopeEnabled:      paceOn,
		CallBalanceEnabled:       balOn,
		Buckets:                  m.bucketCtrl,
		ModelProfile:             driverModelProfile(m.ls),
		Congestion:               m.CongestionSnapshot(),
	})
	if err == nil && dec.Resolved.Enum != "" && (dec.Cascaded || paceEval.ExperimentID != "" || balEval.ExperimentID != "" || dec.TelemetryReason == "pace_shed") {
		var expID, arm string
		switch {
		case dec.TelemetryReason == "pace_shed" && paceEval.ExperimentID != "":
			expID, arm = paceEval.ExperimentID, paceEval.Arm
		case balOn && balEval.ExperimentID != "":
			expID, arm = balEval.ExperimentID, balEval.Arm
		case paceEval.ExperimentID != "":
			expID, arm = paceEval.ExperimentID, paceEval.Arm
		case balEval.ExperimentID != "":
			expID, arm = balEval.ExperimentID, balEval.Arm
		}
		m.RecordRoutingDecisionTelemetry(swarmID, taskName, mem.Name, mem.Role, costTier, reqModel, dec, expID, arm)
	}
	if err != nil || dec.Resolved.Enum == "" || strings.EqualFold(dec.Resolved.Enum, mem.ModelEnum) {
		return false, ""
	}
	newAlias := nonEmpty(dec.Alias, dec.Resolved.Enum)
	if checkMemberModelGuideLocked(ls, mem, taskName, dec.Resolved.Enum, dec.Resolved.Label, newAlias) != nil {
		return false, ""
	}
	newRank := InferModelCostRank(dec.Resolved.Label, dec.Resolved.Enum, newAlias)
	if err := checkModelRankCap(newRank, ls.maxCostTierRankLocked()); err != nil {
		return false, ""
	}
	newBid := nonEmpty(dec.BucketID, m.bucketCtrl.BucketForModel(dec.Resolved.Enum, dec.Resolved.Label))
	if newBid != "" {
		if m.bucketCtrl.IsBucketFrozen(newBid) {
			return false, ""
		}
		if !UsesVerifierReserve(mem.QuotaClass, mem.Role) && m.bucketCtrl.IsVerifierReserveActive(newBid) {
			return false, ""
		}
	}

	prevLabel := nonEmpty(mem.ModelLabel, nonEmpty(mem.ModelRequested, "default"))
	prevReq := nonEmpty(mem.ModelRequested, prevLabel)
	now = m.nowForLineage().UTC()
	next, applyErr := ls.aggregate.AdaptMemberModel(lifecycle.AutomaticModelChange{
		Expected: lifecycle.ObserveMemberModel(mem), Kind: lifecycle.ModelCascade,
		Requested: newAlias, Enum: dec.Resolved.Enum, Label: dec.Resolved.Label,
		Family: nonEmpty(dec.Family, inferModelFamily(dec.Resolved.Label, dec.Resolved.Enum, newAlias)), CostTier: CostTierFromRank(newRank),
		BucketID: newBid, UpdateBucket: true, FallbackFrom3P: dec.FallbackFrom3P, PreviousModel: prevReq, Now: now,
	})
	if applyErr != nil {
		return false, ""
	}
	*mem = *next
	ls.aggregate.Touch(now)
	ls.dirtySet.MarkMember(mem.Name)
	m.syncPoolVerifierLocked(ls, mem)
	note := nonEmpty(dec.Note, fmt.Sprintf("horizontal cascade (%s)", nonEmpty(dec.Operator, "spillover")))
	meta := map[string]string{
		"from_model": prevLabel,
		"to_model":   mem.ModelLabel,
		"to_enum":    mem.ModelEnum,
		"to_alias":   mem.ModelRequested,
		"operator":   dec.Operator,
	}
	if mem.BucketID != "" {
		meta["bucket_id"] = mem.BucketID
	}
	if dec.FallbackFrom3P {
		meta["fallback_from_3p"] = "true"
		meta["original_model"] = mem.OriginalModel
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindSystem,
		Action:   "model_cascaded",
		Author:   RoleCoordinator,
		Mentions: []string{mem.Name},
		TaskName: taskName,
		Text:     fmt.Sprintf("Quota-cascaded @%s from %s -> %s (%s): %s", mem.Name, prevLabel, mem.ModelLabel, mem.ModelEnum, note),
		Meta:     meta,
	})
	return true, note
}

func (m *Manager) resolveMemberQuotaRecovery(mem *MemberRecord, models []lsclient.ModelInfo, maxRank int, req CascadeRequest) (CascadeDecision, error) {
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
	if (mem.ExplicitModelPin && !mem.AllowSpillover) || !IsCodexModelCatalog(models) {
		return CascadeDecision{}, nil
	}
	eval := buildCascadeEvalContext(models, req.Buckets, req.Congestion, req.Now)
	tier := inferCodexTargetTier("auto", req)
	current := stripCodexEffortSuffix(nonEmpty(mem.ModelEnum, mem.ModelRequested))
	candidates := codexRecoveryCandidates(eval, models, mem.QuotaClass, mem.Role, maxRank)
	if codexCatalogSupportsRoute(candidates, mem.ModelEnum) {
		candidates = slices.DeleteFunc(candidates, func(candidate lsclient.ModelInfo) bool {
			return strings.EqualFold(current, candidate.ModelEnum)
		})
	}
	best, found := selectCodexModelForTier(eval, candidates, tier, req.AvoidCheckpoints)
	if !found {
		return CascadeDecision{}, nil
	}
	dec := decisionFromModel(eval, best, best.ModelEnum, "codex_host_tier", true, false, "", "")
	dec.Resolved.Enum = codexEnumWithTierEffort(best, tier)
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
	if m.quotaCtrl != nil && (family == "google" || family == "anthropic") {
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
	return m.recordBucket429(bid, fam)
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
	if recent429s >= 2 && mem != nil && mem.State != MemberStateKilled && len(activeTasks) > 0 {
		taskName := activeTasks[0]
		models := m.recoveryModelsSnapshot()
		if m.isCodexMember(mem) {
			if mem.ExplicitModelPin && !mem.AllowSpillover {
				ls.mu.Unlock()
				return
			}
			expectedModel := lifecycle.ObserveMemberModel(mem)
			expectedTask := lifecycle.VersionOf(ls.aggregate.Task(taskName))
			ls.mu.Unlock()
			models = m.refreshCodexRecoveryModels()
			if m.lockHydrated(ls) != nil {
				return
			}
			mem = ls.aggregate.Member(memberName)
			task := ls.aggregate.Task(taskName)
			if !expectedModel.Matches(mem) || !expectedTask.Matches(task) || task.Assignee != memberName {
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
	if count, staleModel := m.recordRemoteBucket429Locked(mem, attestedModelID); count >= 2 && !staleModel {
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
	if count, staleModel := m.recordRemoteBucket429Locked(mem, attestedModelID); count >= 2 && !staleModel && !(mem.ExplicitModelPin && !mem.AllowSpillover) {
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
	if mem.ExplicitModelPin && !mem.AllowSpillover {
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
	if !strings.EqualFold(fam, "anthropic") {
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
	if !strings.EqualFold(fam, "anthropic") {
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
	catalogHasModel := func(enum string) bool {
		if len(models) == 0 {
			return true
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
	targetAlias := ""
	switch {
	case rec.Generation > 1 || hasPriorDissent || strings.EqualFold(effectiveTier, CostTierCritical):
		targetAlias = "opus-high"
	case strings.EqualFold(effectiveTier, CostTierTrivial):
		if len(models) > 0 {
			lowRank := InferModelCostRank("Claude Opus (Low)", "opus-low", "opus-low")
			if fbRes, fbAlias, fbOk := GoogleFallbackFor3P(lowRank, ls.activeWorkerCheckpointsLocked(rec.Name), models, m.bucketCtrl, m.CongestionSnapshot()); fbOk && fbRes.Enum != "" {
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
			targetAlias = "opus-low"
		}
	case strings.EqualFold(effectiveTier, CostTierStandard):
		targetAlias = "opus-low"
	case strings.EqualFold(effectiveTier, CostTierComplex):
		targetAlias = "opus-medium"
	default:
		return false
	}

	if !found && targetAlias != "" {
		a, e, l, f, b, r, ok := resolveModelSpecForSwarm(targetAlias, models, m.bucketCtrl)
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
	if checkMemberModelGuideLocked(ls, mem, rec.Name, newEnum, newLabel, newAlias) != nil {
		return false
	}

	prevLabel := nonEmpty(mem.ModelLabel, nonEmpty(mem.ModelRequested, "default"))
	prevReq := nonEmpty(mem.ModelRequested, prevLabel)
	now := m.nowForLineage().UTC()
	next, applyErr := ls.aggregate.AdaptMemberModel(lifecycle.AutomaticModelChange{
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
	})
	if applyErr != nil {
		return false
	}
	*mem = *next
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
	if bid != "" && (m.bucketCtrl.Recent429Count(bid) >= 2 || m.bucketCtrl.IsBucketFrozen(bid)) {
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
	if bid != "" && (m.bucketCtrl.Recent429Count(bid) >= 2 || m.bucketCtrl.IsBucketFrozen(bid)) {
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
