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

	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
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

func buildCandidateMember(mem *MemberRecord, names ...string) MemberRecord {
	cand := *mem
	if len(names) > 0 {
		cand.ModelEnum = names[0]
		cand.ModelLabel = ""
		cand.ModelRequested = ""
		if len(names) > 1 {
			cand.ModelLabel = names[1]
		}
		if len(names) > 2 {
			cand.ModelRequested = names[2]
		}
		fam := inferModelFamily(cand.ModelLabel, cand.ModelEnum, cand.ModelRequested)
		if fam == "other" {
			fam = ""
		}
		cand.ModelFamily = fam
		cand.ProviderFamily = fam
	}
	return cand
}

func (ls *liveSwarm) lookupTaskLocked(taskName string) *TaskRecord {
	if ls == nil || !ls.aggregate.Hydrated() {
		return nil
	}
	raw := strings.TrimSpace(taskName)
	if raw == "" {
		return nil
	}
	if t := ls.aggregate.Task(sanitizeName(raw)); t != nil {
		return t
	}
	return ls.aggregate.Task(raw)
}

func (ls *liveSwarm) primaryActiveTaskForMemberLocked(memberName string) *TaskRecord {
	if ls == nil || !ls.aggregate.Hydrated() || strings.TrimSpace(memberName) == "" {
		return nil
	}
	for _, a := range ls.aggregate.ActiveAssignments(memberName) {
		if t := ls.lookupTaskLocked(a.Name); t != nil {
			return t
		}
		return &TaskRecord{
			Name:          a.Name,
			Purpose:       a.Purpose,
			CostTier:      a.CostTier,
			ReadOnly:      a.ReadOnly,
			RequiredAgent: a.RequiredAgent,
		}
	}
	if inFlight := ls.inFlightClaimByAssignee[memberName]; inFlight != "" {
		if t := ls.lookupTaskLocked(inFlight); t != nil {
			return t
		}
	}
	for _, tn := range ls.aggregate.TaskOrder() {
		if t := ls.aggregate.Task(tn); t != nil && !IsTaskTerminalStatus(t.Status) && slices.Contains(t.RequiredWitnesses, memberName) {
			return t
		}
	}
	return nil
}

// checkMemberCandidateEligibilityLocked validates a candidate model for mem
// against fari/model-eligibility/v1 across every active assignment, any
// in-flight ClaimTask lease (inFlightClaimByAssignee), every non-terminal task
// listing mem in RequiredWitnesses (regardless of role), and explicit rec.
func checkMemberCandidateEligibilityLocked(ls *liveSwarm, mem *MemberRecord, rec *TaskRecord, codex, isFallback, clearPriorFallback bool, names ...string) error {
	if mem == nil {
		return nil
	}
	if ls == nil || !ls.aggregate.Hydrated() {
		return checkEligibility(unresolvedEligibilityDecision(modelguide.ProtectedScope{}, "unhydrated swarm"), mem.Role)
	}
	cand := buildCandidateMember(mem, names...)
	if clearPriorFallback {
		cand.FallbackFrom3P = false
	}
	evalOpt := func(t *TaskRecord) eligibilityOptions {
		opt := ls.eligibilityOptionsForTaskLocked(&cand, t)
		applyMemberPinToEligibilityOptions(mem, &opt, codex, isFallback)
		return opt
	}
	checkedWorker := make(map[string]bool)
	checkedReview := make(map[string]bool)
	checkWorker := func(t *TaskRecord, label string) error {
		if t != nil {
			if checkedWorker[t.Name] {
				return nil
			}
			checkedWorker[t.Name] = true
		}
		if err := checkEligibility(eligibilityForTask(&cand, t, evalOpt(t)), RoleWorker); err != nil {
			if t != nil {
				return fmt.Errorf("%s %q: %w", label, t.Name, err)
			}
			return err
		}
		return nil
	}
	checkReview := func(t *TaskRecord) error {
		if t != nil {
			if checkedReview[t.Name] {
				return nil
			}
			checkedReview[t.Name] = true
		}
		if err := checkEligibility(reviewEligibility(&cand, t, evalOpt(t)), RoleVerifier); err != nil {
			if t != nil {
				return fmt.Errorf("review task %q: %w", t.Name, err)
			}
			return err
		}
		return nil
	}
	for _, a := range ls.aggregate.ActiveAssignments(mem.Name) {
		t := ls.lookupTaskLocked(a.Name)
		if t == nil {
			t = &TaskRecord{
				Name:          a.Name,
				Purpose:       a.Purpose,
				CostTier:      a.CostTier,
				ReadOnly:      a.ReadOnly,
				RequiredAgent: a.RequiredAgent,
			}
		}
		if err := checkWorker(t, "task"); err != nil {
			return err
		}
	}
	if inFlight := ls.inFlightClaimByAssignee[mem.Name]; inFlight != "" {
		t := ls.lookupTaskLocked(inFlight)
		if t == nil {
			return checkEligibility(unresolvedEligibilityDecision(modelguide.ProtectedScope{}, fmt.Sprintf("in-flight claim task %q missing", inFlight)), RoleWorker)
		}
		if err := checkWorker(t, "in-flight task"); err != nil {
			return err
		}
	}
	for _, t := range ls.aggregate.Tasks() {
		if t == nil || IsTaskTerminalStatus(t.Status) || !slices.Contains(t.RequiredWitnesses, mem.Name) {
			continue
		}
		if err := checkReview(t); err != nil {
			return err
		}
	}
	if rec != nil {
		if mem.Role == RoleVerifier || slices.Contains(rec.RequiredWitnesses, mem.Name) {
			if err := checkReview(rec); err != nil {
				return err
			}
		} else if err := checkWorker(rec, "task"); err != nil {
			return err
		}
	}
	if len(checkedWorker) == 0 && len(checkedReview) == 0 {
		if mem.Role == RoleVerifier {
			return checkReview(nil)
		}
		return checkEligibility(eligibilityForTask(&cand, nil, evalOpt(nil)), mem.Role)
	}
	return nil
}

func memberGuidePredicateLocked(ls *liveSwarm, mem *MemberRecord, rec *TaskRecord, codex, clearPriorFallback bool) func(enum, label, alias string) bool {
	return func(enum, label, alias string) bool {
		return checkMemberCandidateEligibilityLocked(ls, mem, rec, codex, false, clearPriorFallback, enum, label, alias) == nil
	}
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
	m.refreshChildEligibilitySnapshot(ls)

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
	if err := checkMemberCandidateEligibilityLocked(ls, mem, nil, m.isCodexMember(mem), false, true, enum, label, modelQuery); err != nil {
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
	prevEnum, prevLabel, prevReq := mem.ModelEnum, mem.ModelLabel, mem.ModelRequested
	now := time.Now().UTC()
	newBucketID := ""
	if m.bucketCtrl != nil {
		newBucketID = m.bucketCtrl.BucketForModel(nonEmpty(enum, modelQuery), label)
	}
	sw := lifecycle.MemberModelSwitch{
		Expected: lifecycle.ObserveEnrollment(mem), Requested: modelQuery, Enum: enum, Label: label, Family: newFamily,
		CostTier: CostTierFromRank(newRank), BucketID: newBucketID, UpdateBucket: m.bucketCtrl != nil,
		ExplicitPin: m.isCodexMember(mem) || (callerRec != nil && callerRec.Role == RoleCoordinator), Now: now,
	}
	if guardErr := prepareMemberModelSwitchGuardLocked(ls, mem, ls.primaryActiveTaskForMemberLocked(mem.Name), &sw, true); guardErr != nil {
		return nil, guardErr
	}
	mem, switchErr := ls.aggregate.SwitchMemberModel(sw)
	if switchErr != nil {
		return nil, switchErr
	}
	m.OnExperimentModelSwitchLocked(ls, nil, mem, prevEnum, prevLabel, prevReq, now)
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

	rec := ls.lookupTaskLocked(taskName)
	if rec == nil {
		rec = ls.primaryActiveTaskForMemberLocked(mem.Name)
	}
	guideAllowed := memberGuidePredicateLocked(ls, mem, rec, codex, false)
	modelsExplicit := len(models) > 0 || codex
	models = applyGuideFilterToModels(models, guideAllowed)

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
		GuideAllowed:   guideAllowed,
		ModelsExplicit: modelsExplicit,
	})
	if !ok || nextEnum == "" || strings.EqualFold(nextEnum, mem.ModelEnum) ||
		checkMemberCandidateEligibilityLocked(ls, mem, rec, codex, false, false, nextEnum, nextLabel, alias) != nil {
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

	prevEnumRaw, prevLabelRaw, prevReqRaw := mem.ModelEnum, mem.ModelLabel, mem.ModelRequested
	prevLabel := nonEmpty(mem.ModelLabel, nonEmpty(mem.ModelRequested, nonEmpty(mem.ModelEnum, "default")))
	prevModelRef := nonEmpty(mem.ModelRequested, nonEmpty(mem.ModelEnum, prevLabel))
	if codex {
		prevModelRef = nonEmpty(mem.ModelEnum, prevModelRef)
	}
	ch := lifecycle.AutomaticModelChange{
		Expected: lifecycle.ObserveMemberModel(mem), Kind: lifecycle.ModelAnneal,
		Requested: nonEmpty(alias, nextEnum), Enum: nextEnum, Label: nextLabel,
		Family: nonEmpty(nextFam, inferModelFamily(nextLabel, nextEnum, alias)), CostTier: CostTierFromRank(newRank),
		BucketID: newBid, UpdateBucket: true, PreviousModel: prevModelRef, Now: now,
	}
	if err := prepareAutomaticModelChangeGuardLocked(ls, mem, rec, &ch); err != nil {
		return false, ""
	}
	next, err := ls.aggregate.AdaptMemberModel(ch)
	if err != nil {
		return false, ""
	}
	*mem = *next
	m.OnExperimentModelSwitchLocked(ls, ls.aggregate.Task(taskName), mem, prevEnumRaw, prevLabelRaw, prevReqRaw, now)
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
	return manager.escalateMemberForTaskWithOptionsLocked(ls, memberName, reason, ls.primaryActiveTaskForMemberLocked(memberName), false, liveCodexModels)
}

func (manager *Manager) escalateMemberForTaskLocked(ls *liveSwarm, memberName, reason string, rec *TaskRecord) (string, bool) {
	return manager.escalateMemberForTaskWithOptionsLocked(ls, memberName, reason, rec, false, nil)
}

// escalateMemberWithOptionsLocked promotes memberName up the capability ladder
// (or symmetrically re-heats an annealed member back toward AnnealedFrom/InitialModel)
// via SelectNextVerticalRung. When jumpToCeiling is true, it jumps directly to the
// highest healthy rung under maxCostTierRankLocked instead of stepping 1 rung at a time.
func (manager *Manager) escalateMemberWithOptionsLocked(ls *liveSwarm, memberName, reason string, jumpToCeiling bool) (string, bool) {
	return manager.escalateMemberForTaskWithOptionsLocked(ls, memberName, reason, ls.primaryActiveTaskForMemberLocked(memberName), jumpToCeiling, nil)
}

func (manager *Manager) escalateMemberForTaskWithOptionsLocked(ls *liveSwarm, memberName, reason string, rec *TaskRecord, jumpToCeiling bool, liveCodexModels []lsclient.ModelInfo) (string, bool) {
	mem := ls.aggregate.Member(memberName)
	if mem == nil || mem.State == MemberStateKilled {
		return "", false
	}
	if rec == nil {
		rec = ls.primaryActiveTaskForMemberLocked(memberName)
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
	guideAllowed := memberGuidePredicateLocked(ls, mem, rec, codex, false)
	hasLiveCatalog := codex
	for _, m := range models {
		if m.QuotaKnown || m.Disabled || strings.TrimSpace(m.BucketID) != "" {
			hasLiveCatalog = true
			break
		}
	}
	if mem.AnnealStep > 0 && (mem.InitialModel != "" || mem.AnnealedFrom != "") {
		reheatQuery := nonEmpty(mem.AnnealedFrom, mem.InitialModel)
		if alias, nextEnum, nextLabel, nextFam, nextBid, nextRank, rOK := resolveMemberReheatWithGuide(mem, reheatQuery, models, codex, bc, cong, codex, guideAllowed); rOK &&
			!strings.EqualFold(nextEnum, mem.ModelEnum) &&
			(maxRank <= 0 || nextRank <= maxRank) {
			bucketBlocked := bc != nil && nextBid != "" &&
				(bc.IsBucketFrozen(nextBid) || (!UsesVerifierReserve(mem.QuotaClass, mem.Role) && bc.IsVerifierReserveActive(nextBid)))
			if !bucketBlocked && checkMemberCandidateEligibilityLocked(ls, mem, rec, codex, false, false, nextEnum, nextLabel, alias) == nil {
				prevEnumRaw, prevLabelRaw, prevReqRaw := mem.ModelEnum, mem.ModelLabel, mem.ModelRequested
				prevLabel := nonEmpty(mem.ModelLabel, nonEmpty(mem.ModelRequested, "default"))
				now := time.Now().UTC()
				if manager != nil {
					now = manager.nowForLineage().UTC()
				}
				blockGen := ls.activeMemberTaskGenLocked(memberName, "")
				if rec != nil && rec.Generation > blockGen {
					blockGen = rec.Generation
				}
				ch := lifecycle.AutomaticModelChange{
					Expected: lifecycle.ObserveMemberModel(mem), Kind: lifecycle.ModelReheat,
					Requested: alias, Enum: nextEnum, Label: nextLabel, Family: nextFam, CostTier: CostTierFromRank(nextRank),
					BucketID: nextBid, UpdateBucket: true, BlockGeneration: blockGen, Now: now,
				}
				if err := prepareAutomaticModelChangeGuardLocked(ls, mem, rec, &ch); err != nil {
					return "", false
				}
				next, err := ls.aggregate.AdaptMemberModel(ch)
				if err != nil {
					return "", false
				}
				*mem = *next
				if manager != nil {
					manager.OnExperimentModelSwitchLocked(ls, rec, mem, prevEnumRaw, prevLabelRaw, prevReqRaw, now)
				}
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

	var evalModels []lsclient.ModelInfo
	if hasLiveCatalog {
		evalModels = models
		// If a sparse mock catalog omits the next Google ladder rung's enum and bucket entirely
		// (neither present in models nor tracked in BucketQuotaController), synthesize a neutral
		// entry so SelectNextVerticalRung still honors the canonical ladder while still enforcing
		// MaxRank and skipping any actually-frozen/disabled catalog rungs.
		if !codex && !jumpToCeiling && !UsesVerifierReserve(mem.QuotaClass, mem.Role) {
			if defAlias, defEnum, defLabel, defFam, defOK := NextEscalationTarget(mem.ModelEnum, mem.ModelLabel, mem.ModelRequested, ls.aggregate.EscalationLadder()); defOK && defFam == "google" &&
				guidePermits(guideAllowed, defEnum, defLabel, defAlias) {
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
		evalModels = applyGuideFilterToModels(evalModels, guideAllowed)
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
		GuideAllowed:             guideAllowed,
		ModelsExplicit:           hasLiveCatalog,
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
		if !ok2 || !guidePermits(guideAllowed, e2, l2, a2) {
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
	if !ok || checkMemberCandidateEligibilityLocked(ls, mem, rec, codex, fallbackFrom3P, false, nextEnum, nextLabel, alias) != nil {
		if reheatedLabel != "" {
			return reheatedLabel, true
		}
		return "", false
	}

	prevEnumRaw, prevLabelRaw, prevReqRaw := mem.ModelEnum, mem.ModelLabel, mem.ModelRequested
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
	ch := lifecycle.AutomaticModelChange{
		Expected: lifecycle.ObserveMemberModel(mem), Kind: lifecycle.ModelEscalate,
		Requested: alias, Enum: nextEnum, Label: nextLabel, Family: nextFam,
		CostTier: CostTierFromRank(InferModelCostRank(nextLabel, nextEnum, alias)), BucketID: bucket, UpdateBucket: bc != nil,
		FallbackFrom3P: fallbackFrom3P, PreviousModel: prevReq, BlockGeneration: blockGen, Now: now,
	}
	if err := prepareAutomaticModelChangeGuardLocked(ls, mem, rec, &ch); err != nil {
		if reheatedLabel != "" {
			return reheatedLabel, true
		}
		return "", false
	}
	next, err := ls.aggregate.AdaptMemberModel(ch)
	if err != nil {
		if reheatedLabel != "" {
			return reheatedLabel, true
		}
		return "", false
	}
	*mem = *next
	if manager != nil {
		manager.OnExperimentModelSwitchLocked(ls, rec, mem, prevEnumRaw, prevLabelRaw, prevReqRaw, now)
	}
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
	return resolveMemberReheatWithGuide(mem, query, models, false, bc, cong, codex, nil)
}

func resolveMemberReheatWithGuide(mem *MemberRecord, query string, models []lsclient.ModelInfo, modelsExplicit bool, bc *BucketQuotaController, cong CongestionSnapshot, codex bool, guideAllowed func(enum, label, alias string) bool) (alias, enum, label, family, bucketID string, rank int, ok bool) {
	if !codex {
		return resolveModelSpecForSwarmWithGuide(query, models, modelsExplicit, bc, guideAllowed)
	}
	models = applyGuideFilterToModels(models, guideAllowed)
	eval := buildCascadeEvalContext(models, bc, cong, time.Time{})
	res, found := codexRecoveryModel(eval, models, query, mem.QuotaClass, mem.Role)
	baseAlias := stripCodexEffortSuffix(res.Enum)
	if !found || strings.EqualFold(baseAlias, stripCodexEffortSuffix(mem.ModelEnum)) ||
		!guidePermits(guideAllowed, res.Enum, res.Label, baseAlias) {
		return "", "", "", "", "", 0, false
	}
	return baseAlias, res.Enum, res.Label, "openai", bc.BucketForModel(res.Enum, res.Label),
		InferModelCostRank(res.Label, res.Enum, ""), true
}

// tryCascadeMemberModelLocked uses a host catalog observed outside ls.mu.
func (m *Manager) tryCascadeMemberModelLocked(ls *liveSwarm, mem *MemberRecord, taskName string, models []lsclient.ModelInfo) (bool, string) {
	if ls == nil || m == nil || m.bucketCtrl == nil || mem == nil || mem.State == MemberStateKilled {
		return false, ""
	}
	hardPinned := isMemberHardPinned(mem)
	if hardPinned || len(models) == 0 {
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
	taskCtx := captureCascadeTaskContextLocked(ls, taskName, mem)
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
	rec := ls.lookupTaskLocked(taskName)
	if rec == nil {
		rec = ls.primaryActiveTaskForMemberLocked(mem.Name)
	}
	codex := m.isCodexMember(mem)
	guideAllowed := memberGuidePredicateLocked(ls, mem, rec, codex, false)
	curEligible := checkMemberCandidateEligibilityLocked(ls, mem, rec, codex, false, false) == nil
	filteredModels := applyGuideFilterToModels(models, guideAllowed)
	costTier := nonEmpty(mem.CostTier, taskCtx.DeclaredCostTier)
	prevModel := nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelRequested, mem.ModelLabel))
	recoveryReq := CascadeRequest{
		Requested:                reqModel,
		Role:                     mem.Role,
		QuotaClass:               mem.QuotaClass,
		CostTier:                 costTier,
		AllowSpillover:           !hardPinned && (mem.AllowSpillover || !mem.ExplicitModelPin),
		StrictPin:                hardPinned,
		RequireStrictCrossFamily: ls.aggregate.RequireStrictCrossFamily(),
		IsAuto:                   false,
		WarmLease:                mem.KickoffDelivered && curEligible,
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
		GuideAllowed:             guideAllowed,
		ModelsExplicit:           true,
	}
	populateCascadePhase2Fields(&recoveryReq, m, swarmID, costTier, taskCtx)
	dec, err := m.resolveMemberQuotaRecovery(mem, filteredModels, ls.maxCostTierRankLocked(), recoveryReq)
	var expID, arm string
	if err == nil && dec.Resolved.Enum != "" {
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
		if dec.Cascaded || paceEval.ExperimentID != "" || balEval.ExperimentID != "" || dec.TelemetryReason == "pace_shed" {
			m.RecordRoutingDecisionTelemetry(swarmID, taskName, mem.Name, mem.Role, costTier, reqModel, dec, expID, arm)
		}
		if m.resolveTelemetryStore() != nil {
			m.RecordRouteDecisionSnapshot(m.captureRecoveryRouteSnapshotLocked(ls, mem, taskName, models, recoveryReq, dec, prevModel, curBid, paceOn, balOn, expID, arm))
		}
	}
	if err != nil || dec.Resolved.Enum == "" || strings.EqualFold(dec.Resolved.Enum, mem.ModelEnum) {
		return false, ""
	}
	newAlias := nonEmpty(dec.Alias, dec.Resolved.Enum)
	isFallback := dec.FallbackFrom3P || dec.Cascaded || !strings.EqualFold(dec.Resolved.Enum, mem.ModelEnum)
	if checkMemberCandidateEligibilityLocked(ls, mem, rec, codex, isFallback, false, dec.Resolved.Enum, dec.Resolved.Label, newAlias) != nil {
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

	prevEnumRaw, prevLabelRaw, prevReqRaw := mem.ModelEnum, mem.ModelLabel, mem.ModelRequested
	prevLabel := nonEmpty(mem.ModelLabel, nonEmpty(mem.ModelRequested, "default"))
	prevReq := nonEmpty(mem.ModelRequested, prevLabel)
	now = m.nowForLineage().UTC()
	ch := lifecycle.AutomaticModelChange{
		Expected: lifecycle.ObserveMemberModel(mem), Kind: lifecycle.ModelCascade,
		Requested: newAlias, Enum: dec.Resolved.Enum, Label: dec.Resolved.Label,
		Family: nonEmpty(dec.Family, inferModelFamily(dec.Resolved.Label, dec.Resolved.Enum, newAlias)), CostTier: CostTierFromRank(newRank),
		BucketID: newBid, UpdateBucket: true, FallbackFrom3P: dec.FallbackFrom3P, PreviousModel: prevReq, Now: now,
	}
	if err := prepareAutomaticModelChangeGuardLocked(ls, mem, rec, &ch); err != nil {
		return false, ""
	}
	next, applyErr := ls.aggregate.AdaptMemberModel(ch)
	if applyErr != nil {
		return false, ""
	}
	*mem = *next
	m.OnExperimentModelSwitchLocked(ls, ls.aggregate.Task(taskName), mem, prevEnumRaw, prevLabelRaw, prevReqRaw, now)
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
	addCascadeIdentityMeta(meta, mem, prevEnumRaw, prevReqRaw)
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
