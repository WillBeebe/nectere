package swarm

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lineage"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

// --- Verifier Pool & Cross-Tree Witness Independence ---

// attachLazyVerifierPoolLocked wires childLS to inherit parentLS's verifier pool
// lazily (storing VerifierPoolSwarmID + pool vault reference without copying any
// verifier MemberRecords or private keys).
func attachLazyVerifierPoolLocked(parentLS, childLS *liveSwarm) {
	if parentLS == nil || childLS == nil || !childLS.aggregate.Hydrated() || childLS.aggregate.Lineage() == nil {
		return
	}
	poolID := parentLS.swarmID
	if parentLS.aggregate.Hydrated() && parentLS.aggregate.Lineage() != nil && parentLS.aggregate.Lineage().VerifierPoolSwarmID != "" {
		poolID = parentLS.aggregate.Lineage().VerifierPoolSwarmID
	}
	childLS.aggregate.SetVerifierPool(poolID)
	if parentLS.treeTracker != nil {
		childLS.verifierPoolVault = parentLS.treeTracker.PoolVault(poolID)
	}
	if childLS.verifierPoolVault == nil {
		if poolID == parentLS.swarmID {
			childLS.verifierPoolVault = parentLS.vault
		} else {
			childLS.verifierPoolVault = parentLS.verifierPoolVault
		}
	}
}

// isCrossTreeWitnessDisjointLocked verifies witness (pubID, convID) is strictly
// disjoint from assignee AND from all ancestor coordinator/worker identities,
// rejects forked witnesses (non-empty ForkRootConvID / ForkSourceConvID), and
// bans RolePlanner from serving as an independent witness.
func (ls *liveSwarm) isCrossTreeWitnessDisjointLocked(witnessName, witnessPubID, witnessConvID string, assigneeMem *MemberRecord) bool {
	var forkTainted map[string]struct{}
	var blockedAncestors map[string]struct{}
	if ls != nil && ls.aggregate.Hydrated() && assigneeMem != nil {
		if witnessConvID != "" {
			forkTainted = ls.aggregate.ForkTaintSet(assigneeMem.ConversationID)
		}
		if witnessPubID != "" {
			blockedAncestors = ls.aggregate.AssigneeAncestorWorkerPubIDs(assigneeMem.Name)
		}
	}
	return ls.isCrossTreeWitnessDisjointPreparedLocked(witnessName, witnessPubID, witnessConvID, assigneeMem, forkTainted, blockedAncestors, false, "", "")
}

func (ls *liveSwarm) isCrossTreeWitnessDisjointPreparedLocked(witnessName, witnessPubID, witnessConvID string, assigneeMem *MemberRecord, forkTainted, blockedAncestors map[string]struct{}, hasWitnessSummary bool, witnessRole, witnessForkFlag string) bool {
	if !hasWitnessSummary && ls != nil && ls.aggregate.Hydrated() {
		if ws, ok := ls.aggregate.LookupMemberIdentity(witnessName); ok {
			witnessRole, witnessForkFlag = ws.Role, nonEmpty(strings.TrimSpace(ws.ForkRootConvID), strings.TrimSpace(ws.ForkSourceConvID))
		} else if witnessConvID != "" || witnessPubID != "" {
			if ws, ok := ls.aggregate.FindMemberIdentityByConvOrPub(witnessConvID, witnessPubID); ok {
				witnessRole, witnessForkFlag = ws.Role, nonEmpty(strings.TrimSpace(ws.ForkRootConvID), strings.TrimSpace(ws.ForkSourceConvID))
			}
		}
	}
	if witnessForkFlag != "" || witnessRole == RolePlanner || IsAttenuatedSubRole(witnessRole) {
		return false
	}
	if assigneeMem != nil {
		if witnessName == assigneeMem.Name ||
			(witnessPubID != "" && witnessPubID == assigneeMem.PublicID) ||
			(witnessConvID != "" && (witnessConvID == assigneeMem.ConversationID || witnessConvID == assigneeMem.ForkRootConvID || witnessConvID == assigneeMem.ForkSourceConvID)) {
			return false
		}
		if witnessConvID != "" && len(forkTainted) > 0 {
			if _, tainted := forkTainted[strings.TrimSpace(witnessConvID)]; tainted {
				return false
			}
		}
		if witnessPubID != "" && len(blockedAncestors) > 0 {
			if _, blocked := blockedAncestors[witnessPubID]; blocked {
				return false
			}
		}
	}
	if ls.depth > 0 {
		coordPubID := ""
		if cm, ok := ls.aggregate.LookupMemberIdentity(RoleCoordinator); ok {
			coordPubID = cm.PublicID
		}
		if !lineage.IsLineageWitnessDisjoint(ls.depth, ls.aggregate.CoordinatorConvID(), coordPubID, ls.aggregate.Lineage(), witnessName, witnessPubID, witnessConvID) {
			return false
		}
	}
	return true
}

// isBlockedAncestorWitnessLocked returns true if convID or pubID appears in
// Lineage.AncestorWitnessIDs (forbidding ancestor witnesses from becoming workers
// or coordinators in descendant swarms).
func (ls *liveSwarm) isBlockedAncestorWitnessLocked(convID, pubID string) bool {
	if ls == nil || !ls.aggregate.Hydrated() {
		return false
	}
	return lineage.IsBlockedAncestorWitness(ls.aggregate.Lineage(), convID, pubID)
}

func poolVerifierMemberRecord(pv poolVerifierInfo) MemberRecord {
	fam := strings.TrimSpace(pv.ModelFamily)
	if fam == "" {
		fam = inferModelFamily(pv.ModelLabel, pv.ModelEnum, pv.ModelRequested)
	}
	return MemberRecord{
		Name:             pv.Name,
		Role:             RoleVerifier,
		Agent:            "nexum-verifier",
		ConversationID:   pv.ConvID,
		ForkSourceConvID: pv.ForkSourceConvID,
		ForkRootConvID:   pv.ForkRootConvID,
		PublicID:         pv.PublicID,
		ModelRequested:   pv.ModelRequested,
		ModelEnum:        pv.ModelEnum,
		ModelLabel:       pv.ModelLabel,
		ModelFamily:      fam,
		ProviderFamily:   fam,
		CostTier:         pv.CostTier,
		Transport:        nonEmpty(pv.Transport, TransportLocal),
		ComlinkPeer:      pv.ComlinkPeer,
		ComlinkCallID:    pv.ComlinkCallID,
		Inherited:        true,
	}
}

// attachLazyPoolVerifiersLocked lazily selects and attaches eligible verifiers from
// VerifierPoolSwarmID via leaf-locked verifierPoolState (NEVER acquires S0.mu or Manager.mu!).
// Returns chosen witness names and queues Manager.byConv adds + async auto-scale checks.
func (m *Manager) attachLazyPoolVerifiersLocked(ls *liveSwarm, assignee string, assigneeMem *MemberRecord, req ClaimTaskRequest) []string {
	if ls == nil || !ls.aggregate.Hydrated() || ls.aggregate.Lineage() == nil || ls.treeTracker == nil {
		return nil
	}
	poolID := ls.aggregate.Lineage().VerifierPoolSwarmID
	if poolID == "" {
		return nil
	}
	poolList := ls.treeTracker.ListPoolVerifiers(poolID)
	if len(poolList) == 0 {
		return nil
	}

	var taskRec *TaskRecord
	if tn := sanitizeName(req.TaskName); tn != "" {
		taskRec = ls.aggregate.Task(tn)
	}

	// Filter pool verifiers for cross-tree independence and fari/model-eligibility/v1.
	eligible := make([]poolVerifierInfo, 0, len(poolList))
	for _, pv := range poolList {
		if ls.aggregate.EnrollmentReserved(pv.Name) {
			continue
		}
		if strings.TrimSpace(pv.ForkRootConvID) != "" || strings.TrimSpace(pv.ForkSourceConvID) != "" {
			continue
		}
		if !ls.isCrossTreeWitnessDisjointLocked(pv.Name, pv.PublicID, pv.ConvID, assigneeMem) {
			continue
		}
		pvMem := poolVerifierMemberRecord(pv)
		if !ls.reviewEligibilityLocked(&pvMem, taskRec).Allowed {
			continue
		}
		eligible = append(eligible, pv)
	}
	if len(eligible) == 0 {
		return nil
	}

	strategy := strings.ToLower(strings.TrimSpace(req.WitnessStrategy))
	if strategy == "" {
		strategy = strings.ToLower(strings.TrimSpace(ls.aggregate.DefaultWitnessStrategy()))
	}
	wantCount := req.WitnessCount
	if wantCount <= 0 {
		wantCount = ls.aggregate.DefaultWitnessCount()
	}
	if wantCount <= 0 {
		if strategy == "cross_family" {
			wantCount = 2
		} else {
			wantCount = 1
		}
	}
	if wantCount > len(eligible) {
		wantCount = len(eligible)
	}

	scoreVerifier := func(pv poolVerifierInfo) float64 {
		if m != nil && m.latencyTracker != nil {
			return m.latencyTracker.Score(pv.ModelFamily, pv.InFlight, pv.ReviewsCompleted)
		}
		wear := 1.0 + 0.015*float64(max(0, pv.ReviewsCompleted))
		if wear > 1.15 {
			wear = 1.15
		}
		return float64(pv.InFlight+1) * 1000.0 * wear
	}

	rrOffset := ls.witnessRR
	ls.witnessRR++
	sortPool := func(list []poolVerifierInfo) {
		n := len(list)
		if n <= 1 {
			return
		}
		pos := make(map[string]int, n)
		shift := int(rrOffset % uint64(n))
		for i, v := range list {
			pos[v.Name] = (i - shift + n) % n
		}
		sort.Slice(list, func(i, j int) bool {
			si, sj := scoreVerifier(list[i]), scoreVerifier(list[j])
			if si != sj {
				return si < sj
			}
			return pos[list[i].Name] < pos[list[j].Name]
		})
	}

	var chosen []poolVerifierInfo
	switch strategy {
	case "all_verifiers":
		chosen = eligible
	case "round_robin":
		start := int(rrOffset % uint64(len(eligible)))
		for i := 0; i < wantCount; i++ {
			chosen = append(chosen, eligible[(start+i)%len(eligible)])
		}
	case "cross_family":
		byFam := make(map[string][]poolVerifierInfo)
		nonAutoEligible := make([]poolVerifierInfo, 0, len(eligible))
		for _, pv := range eligible {
			fam := strings.ToLower(strings.TrimSpace(pv.ModelFamily))
			if fam == "" {
				fam = inferModelFamily(pv.ModelLabel, pv.ModelEnum, pv.ModelRequested)
			}
			if fam == "" {
				fam = "other"
			}
			if fam == "auto" {
				continue
			}
			nonAutoEligible = append(nonAutoEligible, pv)
			byFam[fam] = append(byFam[fam], pv)
		}
		for fam := range byFam {
			sortPool(byFam[fam])
		}
		picked := make(map[string]bool, wantCount)
		for _, fam := range []string{"anthropic", "google", "openai", "composer", "other"} {
			if len(chosen) >= wantCount {
				break
			}
			if list := byFam[fam]; len(list) > 0 {
				chosen = append(chosen, list[0])
				picked[list[0].Name] = true
			}
		}
		if len(chosen) < wantCount {
			var rem []poolVerifierInfo
			for _, pv := range nonAutoEligible {
				if !picked[pv.Name] {
					rem = append(rem, pv)
				}
			}
			sortPool(rem)
			for _, pv := range rem {
				if len(chosen) >= wantCount {
					break
				}
				chosen = append(chosen, pv)
			}
		}
	default:
		sorted := slices.Clone(eligible)
		sortPool(sorted)
		chosen = sorted[:wantCount]
	}

	now := m.nowForLineage().UTC()
	parentSwarmID := ""
	parentTaskName := ""
	if ls.aggregate.Lineage() != nil {
		parentSwarmID = ls.aggregate.Lineage().ParentSwarmID
		parentTaskName = ls.aggregate.Lineage().ParentTaskName
	}

	var names []string
	famCount := make(map[string]int)
	famInFlight := make(map[string]int)
	for _, pv := range poolList {
		fam := pv.ModelFamily
		if fam == "" {
			fam = "other"
		}
		famCount[fam]++
		famInFlight[fam] += pv.InFlight
	}

	for _, pv := range chosen {
		existing := ls.aggregate.Member(pv.Name)
		if existing != nil && existing.State != MemberStateKilled && !ls.reviewEligibilityLocked(existing, taskRec).Allowed {
			continue
		}
		if existing == nil || existing.State == MemberStateKilled {
			_, enrollErr := ls.aggregate.EnrollInheritedVerifier(&MemberRecord{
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
				NeedsRotation:     pv.ReviewsCompleted >= verifierRotationThresholdForModel(pv.ModelLabel, pv.ModelEnum, pv.ModelRequested),
				LastReadSeq:       ls.aggregate.BoardSeq(),
				LastSeenPromptSeq: ls.aggregate.BoardSeq(),
				CreatedAt:         now,
				LastActiveAt:      now,
			}, now)
			if enrollErr != nil {
				continue
			}
			ls.dirtySet.MarkMember(pv.Name)
			ls.treeTracker.RegisterExistingMember(ls.swarmID, pv.ConvID)
			ls.queueConvMembershipAddLocked(pv.ConvID, ConvMembership{
				SwarmID:        ls.swarmID,
				MemberName:     pv.Name,
				Role:           RoleVerifier,
				Depth:          ls.depth,
				ParentSwarmID:  parentSwarmID,
				ParentTaskName: parentTaskName,
			})
		}
		names = append(names, pv.Name)
		ls.treeTracker.AdjustPoolVerifierInFlight(poolID, pv.Name, 1)
		fam := pv.ModelFamily
		if fam == "" {
			fam = "other"
		}
		famInFlight[fam]++
	}

	// Auto-scale pool verifiers asynchronously when queue depth per pool verifier > LazyVerifierAutoScaleQueue (4).
	poolSnap := ls.snapshotLocked()
	for fam, cnt := range famCount {
		if cnt > 0 && cnt < MaxPoolVerifiersPerFamily && famInFlight[fam] > cnt*LazyVerifierAutoScaleQueue {
			if !poolAutoScaleCappedOrCascadedLocked(poolSnap, fam) {
				ls.queuePoolAutoScaleLocked(poolID, fam)
			}
		}
	}
	return names
}

func (m *Manager) isLocalVerifierAutoScaleBlocked(family, modelAlias, bucketID string, liveModels []lsclient.ModelInfo) bool {
	return m.isLocalVerifierAutoScaleBlockedForSwarm(nil, family, modelAlias, bucketID, liveModels)
}

func (m *Manager) buildLocalVerifierAutoScaleCascadeRequest(alias string, reviewWork modelguide.Work, eligOpts eligibilityOptions) CascadeRequest {
	guideAllowed := func(enum, label, candAlias string) bool {
		postFam := inferModelFamily(label, enum, candAlias)
		postMem := &MemberRecord{
			Role: RoleVerifier, ModelEnum: enum, ModelLabel: label,
			ModelRequested: nonEmpty(candAlias, enum), ModelFamily: postFam, ProviderFamily: postFam,
		}
		return evaluateEligibilityDecision(reviewWork, postMem, nil, eligOpts, enum, label, candAlias).Allowed
	}
	return CascadeRequest{
		Requested:      alias,
		Role:           RoleVerifier,
		AllowSpillover: true,
		Buckets:        m.bucketCtrl,
		ModelProfile:   driverModelProfile(m.ls),
		Congestion:     m.CongestionSnapshot(),
		Now:            m.nowForLineage().UTC(),
		GuideAllowed:   guideAllowed,
		ModelsExplicit: true,
	}
}

func (m *Manager) buildDeferredRestoreCascadeRequestLocked(ls *liveSwarm, mem *MemberRecord, congSnap CongestionSnapshot) CascadeRequest {
	return CascadeRequest{
		Requested:                mem.OriginalModel,
		Role:                     RoleVerifier,
		AllowSpillover:           true,
		RequireStrictCrossFamily: true,
		Buckets:                  m.bucketCtrl,
		ModelProfile:             driverModelProfile(m.ls),
		Congestion:               congSnap,
		GuideAllowed:             memberGuidePredicateLocked(ls, mem, nil, false, true),
		ModelsExplicit:           true,
	}
}

func (m *Manager) isLocalVerifierAutoScaleBlockedForSwarm(poolLS *liveSwarm, family, modelAlias, bucketID string, liveModels []lsclient.ModelInfo) bool {
	if m == nil {
		return true
	}
	if m.quotaCtrl != nil && m.quotaCtrl.IsFrozen(family) {
		return true
	}
	if m.bucketCtrl != nil {
		if m.bucketCtrl.IsFamilyExhausted(family) || m.bucketCtrl.IsFamilyFrozenForRole(family, RoleVerifier) {
			return true
		}
		if bucketID != "" {
			if m.bucketCtrl.IsBucketFrozen(bucketID) {
				return true
			}
			if st, ok := m.bucketCtrl.Status(bucketID); ok && (st.Frozen || st.DisabledAll ||
				(st.QuotaKnown && Is3PQuotaFamily(family) && st.QuotaPct <= Verifier3PFloorPct())) {
				return true
			}
		}
	}
	var eligOpts eligibilityOptions
	if poolLS != nil {
		poolLS.mu.RLock()
		if poolLS.aggregate.Hydrated() {
			eligOpts = poolLS.eligibilityOptionsLocked(nil)
		}
		poolLS.mu.RUnlock()
	}
	reviewWork := modelGuideWork(RoleVerifier, "", true)
	if strings.EqualFold(strings.TrimSpace(family), "anthropic") &&
		isMLInvolvedScope(inheritedProtectedScope(eligOpts.Lineage, eligOpts.ParentScope)) {
		return true
	}
	alias := strings.TrimSpace(modelAlias)
	if len(liveModels) > 0 && alias != "" {
		eligibleModels, _, gErr := guidedCatalogForEligibility(liveModels, reviewWork, eligOpts, nil, nil)
		if gErr != nil || len(eligibleModels) == 0 {
			return true
		}
		dec, cErr := ResolveModelWithCascadeFromModels(eligibleModels, m.buildLocalVerifierAutoScaleCascadeRequest(alias, reviewWork, eligOpts))
		if cErr != nil || dec.Resolved.Enum == "" {
			return true
		}
		if dec.FallbackFrom3P || (dec.Family != "" && !strings.EqualFold(dec.Family, family)) {
			return true
		}
		if dec.Cascaded && !strings.EqualFold(alias, dec.Resolved.Enum) && !strings.EqualFold(alias, dec.Alias) {
			knownAlias := false
			for _, md := range liveModels {
				if strings.EqualFold(strings.TrimSpace(md.ModelEnum), alias) || strings.EqualFold(strings.TrimSpace(md.Label), alias) ||
					slices.ContainsFunc(md.AliasHints, func(h string) bool { return strings.EqualFold(strings.TrimSpace(h), alias) }) {
					knownAlias = true
					break
				}
			}
			if !knownAlias {
				_, _, _, _, knownAlias = CanonicalModelSpec(alias)
			}
			if !knownAlias {
				return true
			}
		}
		postOpt := eligOpts
		postOpt.IsFallback = dec.FallbackFrom3P
		postFam := nonEmpty(dec.Family, inferModelFamily(dec.Resolved.Label, dec.Resolved.Enum, nonEmpty(dec.Alias, alias)))
		postMem := &MemberRecord{
			Role: RoleVerifier, ModelEnum: dec.Resolved.Enum, ModelLabel: dec.Resolved.Label,
			ModelRequested: nonEmpty(dec.Alias, alias), ModelFamily: postFam, ProviderFamily: postFam,
			FallbackFrom3P: dec.FallbackFrom3P,
		}
		if !evaluateEligibilityDecision(reviewWork, postMem, nil, postOpt, dec.Resolved.Enum, dec.Resolved.Label, dec.Alias).Allowed {
			return true
		}
		if !strings.EqualFold(alias, dec.Resolved.Enum) && !strings.EqualFold(alias, dec.Alias) {
			reqMem := &MemberRecord{
				Role: RoleVerifier, ModelRequested: alias,
				ModelFamily: family, ProviderFamily: family,
			}
			if !evaluateEligibilityDecision(reviewWork, reqMem, nil, eligOpts, alias).Allowed {
				return true
			}
		}
	} else if alias != "" {
		candMem := &MemberRecord{
			Role: RoleVerifier, ModelRequested: alias,
			ModelFamily: family, ProviderFamily: family,
		}
		if !evaluateEligibilityDecision(reviewWork, candMem, nil, eligOpts, alias).Allowed {
			return true
		}
	}
	return false
}

// poolAutoScaleCappedOrCascadedLocked reports whether poolSwarm already has at
// least MaxPoolVerifiersPerFamily active verifiers for family OR has any active
// auto-scaled verifier for family that cascaded away from family (for example,
// when 3p-wtu-daily <= 3P verifier floor caused ver-anthropic-auto-* to land on
// Google so the Anthropic family count never incremented).
func poolAutoScaleCappedOrCascadedLocked(st *SwarmSnapshot, family string) bool {
	if st == nil || len(st.Members) == 0 {
		return false
	}
	wantFam := strings.ToLower(strings.TrimSpace(family))
	prefix := fmt.Sprintf("ver-%s-auto-", autoScaleFamilyPrefix(wantFam))
	effectiveCount := 0
	for _, mem := range st.Members {
		if mem == nil || mem.Role != RoleVerifier || mem.State == MemberStateKilled || mem.Inherited {
			continue
		}
		fam := strings.ToLower(strings.TrimSpace(nonEmpty(mem.ModelFamily, inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested))))
		if strings.HasPrefix(mem.Name, prefix) {
			if mem.FallbackFrom3P || (fam != "" && fam != wantFam) {
				return true
			}
			effectiveCount++
			continue
		}
		if fam == wantFam {
			effectiveCount++
		}
	}
	return effectiveCount >= MaxPoolVerifiersPerFamily
}

// autoScalePoolVerifierAsync spawns a fresh parked verifier of the lagging family
// on poolSwarmID using S0.CoordinatorConvID, guarded by atomic inFlight gate,
// 30s cooldown, MaxPoolVerifiersPerFamily=8 cap, 3P verifier floor cascade guard,
// and AIMD freeze check.
func (m *Manager) autoScalePoolVerifierAsync(poolSwarmID, family string) {
	if m == nil || poolSwarmID == "" || family == "" || m.closing.Load() {
		return
	}
	poolLS, err := m.getLiveShallow(poolSwarmID)
	if err != nil || !poolLS.active.Load() || poolLS.treeTracker == nil {
		return
	}
	modelAlias := nonEmpty(ModelForCostTier(CostTierComplex), "pro")
	if Is3PQuotaFamily(family) {
		modelAlias = currentCompiledProfile().threePVerifierAliasForTier(family, CostTierStandard)
	}
	m.refreshChildEligibilitySnapshot(poolLS)
	poolPlacementPolicy := ""
	alreadyCappedOrCascaded := false
	poolLS.mu.RLock()
	// Inherit the pool's existing requested model alias for this family (e.g. opus-low)
	// and swarm PlacementPolicy before deciding host placement.
	if poolLS.aggregate.Hydrated() {
		snap := poolLS.snapshotLocked()
		poolPlacementPolicy = poolLS.aggregate.PlacementPolicy()
		if poolAutoScaleCappedOrCascadedLocked(snap, family) {
			alreadyCappedOrCascaded = true
		} else if inherited := dominantPoolFamilyModelLocked(snap, family); inherited != "" {
			modelAlias = inherited
		}
	}
	poolLS.mu.RUnlock()
	if alreadyCappedOrCascaded {
		return
	}

	var liveModels []lsclient.ModelInfo
	if m.ls != nil {
		probeCtx, probeCancel := context.WithTimeout(context.Background(), 3*time.Second)
		if freshModels, gErr := m.ls.GetModels(probeCtx); gErr == nil && len(freshModels) > 0 {
			liveModels = freshModels
			if m.bucketCtrl != nil {
				m.bucketCtrl.UpdateFromModels(freshModels)
			}
		}
		probeCancel()
	}
	if len(liveModels) == 0 && m.bucketCtrl != nil {
		liveModels = m.bucketCtrl.ModelsSnapshot()
	}

	bucketID := ""
	routingBucketID := ""
	if m.bucketCtrl != nil {
		bucketID = m.bucketCtrl.BucketForModel(modelAlias, modelAlias)
		routingBucketID = m.bucketCtrl.CanonicalBucketForModel(modelAlias, modelAlias)
	}
	localQuotaBlocked := m.isLocalVerifierAutoScaleBlockedForSwarm(poolLS, family, modelAlias, bucketID, liveModels)
	policyForScale := m.resolveEffectivePlacementPolicy("", poolPlacementPolicy)
	sel, selErr := m.selectHostForTaskProfile(RemoteHostProfileRequest{
		SwarmID:            poolSwarmID,
		TaskKind:           "verifier",
		HeavyCompute:       false,
		PlacementPolicy:    policyForScale,
		PreferredRole:      "verifier_farm",
		ModelFamily:        family,
		ModelBucket:        routingBucketID,
		LocalUnderPressure: localQuotaBlocked || m.isLocalUnderPressure(family, bucketID, RoleVerifier, poolLS.treeTracker),
		SpreadBatch:        true,
		AvoidPeerCounts:    poolLS.snapshotVerifierPeerCounts(),
	})
	var remotePeers []string
	if selErr == nil && !sel.Local {
		remotePeers = remoteCandidatePeers(sel.Peer, sel)
	}
	transport := TransportLocal
	if len(remotePeers) > 0 {
		transport = TransportComlink
	} else if localQuotaBlocked || policyForScale == PlacementPolicyMeshOnly {
		return
	}

	ok, release, coordConv, famCount := poolLS.treeTracker.TryBeginPoolAutoScale(poolSwarmID, family, m.nowForLineage())
	if !ok || coordConv == "" {
		return
	}
	defer release()

	prefix := autoScaleFamilyPrefix(family)
	idx := famCount + 1
	poolLS.mu.RLock()
	if poolLS.aggregate.Hydrated() && poolAutoScaleCappedOrCascadedLocked(poolLS.snapshotLocked(), family) {
		poolLS.mu.RUnlock()
		return
	}
	for poolLS.aggregate.Hydrated() && poolLS.aggregate.Members() != nil {
		candidate := fmt.Sprintf("ver-%s-auto-%d", prefix, idx)
		existing := poolLS.aggregate.Member(candidate)
		if !poolLS.aggregate.EnrollmentReserved(candidate) && (existing == nil || existing.State == MemberStateKilled) {
			break
		}
		idx++
	}
	poolLS.mu.RUnlock()
	name := fmt.Sprintf("ver-%s-auto-%d", prefix, idx)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	spawnReq := SpawnMemberRequest{
		SwarmID:         poolSwarmID,
		CallerConvID:    coordConv,
		Name:            name,
		Role:            RoleVerifier,
		Model:           modelAlias,
		Transport:       transport,
		PlacementPolicy: policyForScale,
		StartParked:     true,
		Brief:           fmt.Sprintf("Auto-scaled %s pool verifier for nested swarm tree %s", family, poolSwarmID),
	}
	logCascaded := func(spawned *MemberRecord) {
		if spawned != nil && (spawned.FallbackFrom3P || (spawned.ModelFamily != "" && !strings.EqualFold(spawned.ModelFamily, family))) {
			log.Printf("[swarm] pool auto-scale verifier @%s cascaded from %s to %s (fallback_from_3p=%v); pausing further %s auto-scaling until quota recovers",
				spawned.Name, family, spawned.ModelFamily, spawned.FallbackFrom3P, family)
		}
	}
	if transport == TransportComlink {
		var spawnErr error
		for idx, peer := range remotePeers {
			if ctx.Err() != nil {
				spawnErr = ctx.Err()
				break
			}
			spawnReq.ComlinkPeer = peer
			var spawned *MemberRecord
			spawned, spawnErr = m.SpawnMember(ctx, spawnReq)
			if spawnErr == nil {
				logCascaded(spawned)
				return
			}
			if idx+1 < len(remotePeers) {
				log.Printf("[swarm] pool auto-scale verifier @%s failed on peer %q (%v); retrying ranked peer %q", name, peer, spawnErr, remotePeers[idx+1])
			}
		}
		if spawnErr != nil && !localQuotaBlocked && policyForScale != PlacementPolicyMeshOnly && ctx.Err() == nil {
			spawnReq.Transport = TransportLocal
			spawnReq.ComlinkPeer = ""
			if spawned, lErr := m.SpawnMember(ctx, spawnReq); lErr == nil {
				logCascaded(spawned)
			}
		}
		return
	}
	if spawned, sErr := m.SpawnMember(ctx, spawnReq); sErr == nil {
		logCascaded(spawned)
	}
}

func dominantPoolFamilyModelLocked(st *SwarmSnapshot, family string) string {
	if st == nil || len(st.Members) == 0 {
		return ""
	}
	wantFam := strings.ToLower(strings.TrimSpace(family))
	counts := make(map[string]int)
	var names []string
	for name := range st.Members {
		names = append(names, name)
	}
	sort.Strings(names)
	// Prefer non-killed pool verifiers first; fall back to killed ones if the whole family just rotated.
	for _, includeKilled := range []bool{false, true} {
		for _, name := range names {
			mem := st.Members[name]
			if mem == nil || mem.Role != RoleVerifier || mem.Inherited {
				continue
			}
			if !includeKilled && mem.State == MemberStateKilled {
				continue
			}
			fam := strings.ToLower(strings.TrimSpace(nonEmpty(mem.ModelFamily, inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested))))
			if fam != wantFam {
				continue
			}
			req := strings.TrimSpace(mem.ModelRequested)
			if mem.FallbackFrom3P && strings.TrimSpace(mem.OriginalModel) != "" {
				req = strings.TrimSpace(mem.OriginalModel)
			}
			if req != "" && !strings.EqualFold(req, "auto") && !strings.HasPrefix(strings.ToLower(req), "auto:") {
				counts[req]++
			}
		}
		if len(counts) > 0 {
			best := ""
			bestCnt := 0
			for alias, cnt := range counts {
				if cnt > bestCnt || (cnt == bestCnt && alias < best) {
					best = alias
					bestCnt = cnt
				}
			}
			return best
		}
	}
	return ""
}

func autoScaleFamilyPrefix(family string) string {
	clean := strings.ToLower(strings.TrimSpace(family))
	switch clean {
	case "google", "anthropic", "openai", "other":
		return clean
	case "":
		return "other"
	default:
		return shortStr(clean, 10)
	}
}

// --- Multi-Swarm MarkWaitMulti ---

// MarkWaitMulti parks a conversation across one explicit swarm or all active swarms
// when swarmScope is "" or "all". When dual-enrolled (e.g., parent worker + child
// @coordinator), atomically refuses to park if ANY active membership has blocking
// pending work; otherwise parks child swarm(s) with WakeModeEvents and parent
// swarm(s) with WakeModeMentions (keeping delegated parent task T1 active).
func (m *Manager) MarkWaitMulti(convID, swarmScope, wakeMode string) (*WaitResult, error) {
	return m.MarkWaitMultiWithOptions(convID, swarmScope, wakeMode, WaitOptions{})
}

type stagedMultiWait struct {
	ls             *liveSwarm
	memSnap        *MemberRecord
	pending        *PendingWork
	status         string
	policySHA      string
	effMode        string
	inFlightClaim  string
	decision       lifecycle.WaitDecision
	obs            lifecycle.EnrollmentObservation
	cm             ConvMembership
	eligFP         swarmEligibilityFingerprint
	depth          int
	boardSeq       uint64
	taskMutSeq     uint64
	maxMentionSeq  uint64
	paused         bool
	autoSettle     bool
	hasOpenAccords bool
	hasDecision    bool
}

func memberMultiWaitUnchanged(a, b *MemberRecord) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Name == b.Name &&
		a.Role == b.Role &&
		a.PublicID == b.PublicID &&
		a.ConversationID == b.ConversationID &&
		a.State == b.State &&
		a.WaitingExplicit == b.WaitingExplicit &&
		a.LastReadSeq == b.LastReadSeq &&
		a.LastSeenPromptSeq == b.LastSeenPromptSeq &&
		a.PendingWakeSeq == b.PendingWakeSeq &&
		a.WakeMode == b.WakeMode &&
		a.LastActiveAt.Equal(b.LastActiveAt) &&
		a.ModelEnum == b.ModelEnum &&
		a.ModelLabel == b.ModelLabel &&
		a.ModelRequested == b.ModelRequested &&
		a.ModelFamily == b.ModelFamily &&
		a.ProviderFamily == b.ProviderFamily &&
		a.FallbackFrom3P == b.FallbackFrom3P &&
		a.QuotaClass == b.QuotaClass &&
		a.CostTier == b.CostTier &&
		a.Transport == b.Transport &&
		a.ComlinkPeer == b.ComlinkPeer &&
		a.Agent == b.Agent &&
		a.Brief == b.Brief &&
		slices.Equal(a.CapabilityTags, b.CapabilityTags)
}

func (m *Manager) MarkWaitMultiWithOptions(convID, swarmScope, wakeMode string, opts WaitOptions) (*WaitResult, error) {
	return m.markWaitMultiWithOptions(convID, swarmScope, wakeMode, opts, nil)
}

func (m *Manager) markWaitMultiWithOptions(convID, swarmScope, wakeMode string, opts WaitOptions, beforeCommit func(attempt int)) (*WaitResult, error) {
	scope := strings.TrimSpace(swarmScope)
	if scope != "" && !strings.EqualFold(scope, "all") {
		res, err := m.MarkWaitWithOptions(scope, convID, wakeMode, opts)
		if err == nil {
			m.RecordMCPActivity(convID)
		}
		return res, err
	}
	modeOverride := strings.ToLower(strings.TrimSpace(wakeMode))
	if modeOverride != "" && modeOverride != WakeModeMentions && modeOverride != WakeModeEvents && modeOverride != WakeModeAny {
		return nil, fmt.Errorf("invalid wake_mode %q (want mentions, events, or any)", wakeMode)
	}

	type parkedTarget struct {
		swarmID     string
		member      string
		convID      string
		modelEnum   string
		seq         uint64
		prevReadSeq uint64
		flushSeq    uint64
	}

	const maxCommitAttempts = 4
	for attempt := 0; attempt < maxCommitAttempts; attempt++ {
		activeMems := m.MembershipsForConversation(convID)
		if len(activeMems) == 0 {
			return nil, errors.New("swarm_id not found for conversation (call nex_swarm_init first)")
		}
		if len(activeMems) == 1 {
			res, err := m.MarkWaitWithOptions(activeMems[0].SwarmID, convID, wakeMode, opts)
			if err == nil {
				m.RecordMCPActivity(convID)
			}
			return res, err
		}

		// Pre-refresh all child eligibility snapshots off-lock before staging so
		// refreshing a later child does not perturb an earlier parent's snapshot.
		seen := make(map[string]bool, len(activeMems))
		resolved := make([]struct {
			ls *liveSwarm
			cm ConvMembership
		}, 0, len(activeMems))
		for _, cm := range activeMems {
			if seen[cm.SwarmID] {
				continue
			}
			seen[cm.SwarmID] = true
			ls, err := m.getLiveShallow(cm.SwarmID)
			if err != nil {
				continue
			}
			m.refreshChildEligibilitySnapshot(ls)
			resolved = append(resolved, struct {
				ls *liveSwarm
				cm ConvMembership
			}{ls: ls, cm: cm})
		}

		// Phase 1: Stage and guard every active membership read-only in ascending
		// (Depth, SwarmID) order (single lock at a time so parent-hop TryRLock
		// checks never contend and zero cursors mutate if any member is denied).
		mergedPending := &PendingWork{}
		var refusalReasons []string
		hasChildCoord := false
		for _, cm := range activeMems {
			if cm.Depth > 0 && cm.Role == RoleCoordinator {
				hasChildCoord = true
			}
		}
		staged := make([]stagedMultiWait, 0, len(resolved))
		for _, item := range resolved {
			cm, ls := item.cm, item.ls
			if err := m.lockHydrated(ls); err != nil {
				continue
			}
			mem := ls.aggregate.Member(cm.MemberName)
			if mem == nil || mem.State == MemberStateKilled {
				ls.mu.Unlock()
				continue
			}
			guard := ls.cursorGuardLocked(mem, "", mem.Role == RoleVerifier)
			if gErr := checkMemberCursorGuard(mem.Name, "apply wait transition", guard); gErr != nil {
				ls.mu.Unlock()
				return nil, gErr
			}
			pending, maxMentionSeq := ls.collectPendingWorkLocked(mem)
			paused := ls.aggregate.Paused()
			if !opts.AllowParkWithActiveLease && !paused {
				pending.BlockingActiveTasks = ls.nonDelegatedActiveTasksLocked(pending.ActiveTasks)
			}
			autoSettle := ls.aggregate.AutoSettle()
			hasOpenAccords := ls.hasOpenAccordsLocked()
			var (
				decision    lifecycle.WaitDecision
				hasDecision bool
			)
			if pending.HasBlocking() {
				decision = lifecycle.WaitBlocked
				hasDecision = true
				mergedPending.BlockingActiveTasks = append(mergedPending.BlockingActiveTasks, pending.BlockingActiveTasks...)
				mergedPending.PendingReviews = append(mergedPending.PendingReviews, pending.PendingReviews...)
				mergedPending.PendingResolves = append(mergedPending.PendingResolves, pending.PendingResolves...)
				mergedPending.OpenAccords = append(mergedPending.OpenAccords, pending.OpenAccords...)
				mergedPending.UnreadMentions = append(mergedPending.UnreadMentions, pending.UnreadMentions...)
				if len(pending.BlockingActiveTasks) > 0 {
					refusalReasons = append(refusalReasons, fmt.Sprintf("swarm %s has non-delegated active lease(s): %s (submit via nex_work_report or pass allow_park_with_active_lease=true)", cm.SwarmID, strings.Join(pending.BlockingActiveTasks, ", ")))
				} else {
					refusalReasons = append(refusalReasons, fmt.Sprintf("swarm %s has pending actionable work", cm.SwarmID))
				}
			} else if cm.MemberName == RoleCoordinator && autoSettle && !hasOpenAccords {
				var multiReason string
				if ls.allTasksTerminalLocked() {
					multiReason = fmt.Sprintf("SWARM COMPLETE on %s: all %d tasks terminal", cm.SwarmID, len(ls.aggregate.TaskOrder()))
				} else if rejected, _ := ls.unresolvedRejectedOnlyLocked(); len(rejected) > 0 {
					multiReason = fmt.Sprintf("SWARM NEEDS ATTENTION on %s: %d rejected task(s) remain (%s)", cm.SwarmID, len(rejected), strings.Join(rejected, ", "))
				}
				if multiReason != "" {
					decision = lifecycle.WaitWorkReady
					hasDecision = true
					refusalReasons = append(refusalReasons, multiReason)
				}
			}
			mergedPending.ActiveTasks = append(mergedPending.ActiveTasks, pending.ActiveTasks...)
			staged = append(staged, stagedMultiWait{
				ls:             ls,
				memSnap:        cloneMember(mem),
				pending:        pending,
				status:         ls.aggregate.Status(),
				policySHA:      strings.TrimSpace(guard.PolicySHA),
				effMode:        lineage.ResolveMultiSwarmWakeMode(cm, hasChildCoord, modeOverride),
				inFlightClaim:  ls.inFlightClaimByAssignee[cm.MemberName],
				decision:       decision,
				obs:            lifecycle.ObserveEnrollment(mem),
				cm:             cm,
				eligFP:         currentSwarmEligibilityFingerprint(cm.SwarmID),
				depth:          ls.depth,
				boardSeq:       ls.aggregate.BoardSeq(),
				taskMutSeq:     ls.taskMutationSeq.Load(),
				maxMentionSeq:  maxMentionSeq,
				paused:         paused,
				autoSettle:     autoSettle,
				hasOpenAccords: hasOpenAccords,
				hasDecision:    hasDecision,
			})
			ls.mu.Unlock()
		}

		if beforeCommit != nil {
			beforeCommit(attempt)
		}

		if len(staged) == 0 {
			if len(refusalReasons) > 0 {
				return &WaitResult{
					Parked:      false,
					Reason:      "refused to park — " + strings.Join(refusalReasons, "; "),
					PendingWork: mergedPending,
				}, nil
			}
			return &WaitResult{Parked: true}, nil
		}

		// Phase 2: Acquire all staged swarm locks in canonical ascending (depth, SwarmID)
		// order (parent before child), revalidate every staged snapshot before mutating
		// any aggregate, and retry from Phase 1 if any swarm drifted.
		sort.Slice(staged, func(i, j int) bool {
			if staged[i].depth != staged[j].depth {
				return staged[i].depth < staged[j].depth
			}
			return staged[i].cm.SwarmID < staged[j].cm.SwarmID
		})
		curPolicySHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
		for i := range staged {
			staged[i].ls.mu.Lock()
		}
		releaseAll := func() {
			for i := len(staged) - 1; i >= 0; i-- {
				staged[i].ls.mu.Unlock()
			}
		}

		drifted := curPolicySHA == ""
		for i := range staged {
			if drifted {
				break
			}
			s := &staged[i]
			if !s.ls.active.Load() || !s.ls.aggregate.Hydrated() || s.ls.aggregate.Metadata() == nil || s.ls.depth != s.depth {
				drifted = true
				break
			}
			if s.policySHA != curPolicySHA ||
				s.ls.aggregate.BoardSeq() != s.boardSeq ||
				s.ls.taskMutationSeq.Load() != s.taskMutSeq ||
				s.ls.aggregate.Status() != s.status ||
				s.ls.aggregate.Paused() != s.paused ||
				s.ls.aggregate.AutoSettle() != s.autoSettle ||
				s.ls.hasOpenAccordsLocked() != s.hasOpenAccords ||
				s.ls.inFlightClaimByAssignee[s.cm.MemberName] != s.inFlightClaim {
				drifted = true
				break
			}
			if !currentSwarmEligibilityFingerprint(s.cm.SwarmID).equal(s.eligFP) {
				drifted = true
				break
			}
			cur := s.ls.aggregate.Member(s.cm.MemberName)
			if cur == nil || cur.State == MemberStateKilled || !s.obs.Matches(cur) || !memberMultiWaitUnchanged(s.memSnap, cur) {
				drifted = true
				break
			}
			if !opts.AllowParkWithActiveLease && !s.paused && !slices.Equal(s.ls.nonDelegatedActiveTasksLocked(s.pending.ActiveTasks), s.pending.BlockingActiveTasks) {
				drifted = true
				break
			}
		}
		if drifted {
			releaseAll()
			continue
		}

		now := m.nowForLineage().UTC()
		if now.IsZero() {
			now = time.Now().UTC()
		}
		var lastMem *MemberRecord
		if len(refusalReasons) > 0 {
			for i := range staged {
				s := &staged[i]
				if !s.hasDecision {
					continue
				}
				updated, err := s.ls.aggregate.ApplyMultiSwarmWait(lifecycle.MultiSwarmWait{
					Expected:   s.obs,
					Decision:   s.decision,
					MentionSeq: s.maxMentionSeq,
					Now:        now,
				})
				if err != nil {
					releaseAll()
					return nil, err
				}
				m.markDirtyLocked(s.ls)
				lastMem = cloneMember(updated)
			}
			releaseAll()
			return &WaitResult{
				MemberRecord: lastMem,
				Parked:       false,
				Reason:       "refused to park — " + strings.Join(refusalReasons, "; "),
				PendingWork:  mergedPending,
			}, nil
		}

		parkedList := make([]parkedTarget, 0, len(staged))
		for i := range staged {
			s := &staged[i]
			prevReadSeq := s.memSnap.LastReadSeq
			var flushSeq uint64
			if s.memSnap.PendingWakeSeq > prevReadSeq && s.memSnap.ConversationID != "" {
				flushSeq = s.memSnap.PendingWakeSeq
			}
			updated, err := s.ls.aggregate.ApplyMultiSwarmWait(lifecycle.MultiSwarmWait{
				Expected: s.obs,
				Decision: lifecycle.WaitPark,
				FlushSeq: flushSeq,
				WakeMode: s.effMode,
				Now:      now,
			})
			if err != nil {
				releaseAll()
				return nil, err
			}
			m.markDirtyLocked(s.ls)
			lastMem = cloneMember(updated)
			parkedList = append(parkedList, parkedTarget{
				swarmID:     s.cm.SwarmID,
				member:      s.cm.MemberName,
				seq:         updated.LastReadSeq,
				prevReadSeq: prevReadSeq,
				flushSeq:    flushSeq,
				convID:      updated.ConversationID,
				modelEnum:   updated.ModelEnum,
			})
		}
		releaseAll()

		for _, pt := range parkedList {
			if pt.flushSeq > 0 && pt.convID != "" {
				if pt.prevReadSeq > 0 && pt.prevReadSeq < pt.flushSeq {
					m.waker.CancelStale(pt.swarmID, pt.member, pt.prevReadSeq)
				}
				if !m.waker.FlushDeferredForMember(pt.swarmID, pt.member) {
					m.scheduleEligibleWake(wakeRequest{
						swarmID:     pt.swarmID,
						memberName:  pt.member,
						convID:      pt.convID,
						modelEnum:   pt.modelEnum,
						seq:         pt.flushSeq,
						reason:      fmt.Sprintf("flushed raced wake #%d on multi-swarm park (prev_read=#%d)", pt.flushSeq, pt.prevReadSeq),
						urgent:      true,
						commitment:  true,
						freshStatus: true,
					})
				}
				continue
			}
			m.waker.CancelStale(pt.swarmID, pt.member, pt.seq)
		}
		m.scheduleActiveConvsSync()
		res := &WaitResult{
			MemberRecord: lastMem,
			Parked:       true,
		}
		if len(mergedPending.ActiveTasks) > 0 {
			res.Reason = fmt.Sprintf("parked across %d active swarms (keeping delegated/active tasks %v open)", len(parkedList), mergedPending.ActiveTasks)
			res.PendingWork = mergedPending
		} else {
			res.Reason = fmt.Sprintf("parked across %d active swarms", len(parkedList))
		}
		m.RecordMCPActivity(convID)
		return res, nil
	}
	return nil, fmt.Errorf("multi-swarm wait aborted after %d concurrent state updates; retry", maxCommitAttempts)
}

// --- Watchdog TTL Reaping, Periodic TreeBudget Polling, AIMD Re-Dispatch & Verifier Rotation ---

// isSwarmPurelyAdmissionQueuedLocked reports whether a child swarm currently has
// zero actively running local tasks AND at least one task waiting strictly on
// admission/capacity limits (NECTERE_MAX_LOCAL_ACTIVE, MaxConcurrentActive, AIMD,
// waiting_gate, or waiting_paths). Caller holds ls.mu.RLock().
func (m *Manager) isSwarmPurelyAdmissionQueuedLocked(ls *liveSwarm) bool {
	if ls == nil || !ls.aggregate.Hydrated() {
		return false
	}
	var state lineage.AdmissionQueueState
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		switch t.Status {
		case TaskStatusActive:
			state.HasActiveTask = true
		case TaskStatusWaitingGate, TaskStatusWaitingPaths:
			state.HasQueuedTask = true
		case TaskStatusUnclaimed:
			if t.PlanRegistered && ls.taskDepsAndGatesReadyLocked(t) {
				state.HasReadyUnclaimed = true
			}
		}
	}
	if !state.HasActiveTask && !state.HasQueuedTask && state.HasReadyUnclaimed {
		for _, mem := range ls.aggregate.Members() {
			if mem != nil && mem.State == MemberStateWaiting && mem.Transport == TransportComlink && IsDispatchableWorkerRole(mem.Role) {
				state.HasIdleComlinkWorker = true
				break
			}
		}
		state.TreeAtConcurrentCap = ls.treeTracker != nil && ls.treeTracker.ConcurrentActiveLimit() > 0 && ls.treeTracker.ConcurrentActiveCount() >= ls.treeTracker.ConcurrentActiveLimit()
		maxLoc := m.maxLocalActiveLimit()
		state.LocalAtActiveCap = m.localActive != nil && maxLoc > 0 && m.localActive.Count() >= maxLoc
		state.QuotaConstrained = m.quotaCtrl != nil && (m.quotaCtrl.HasWaiters() || m.quotaCtrl.IsFrozen("google") || m.quotaCtrl.IsFrozen("anthropic") || m.quotaCtrl.IsFrozen("openai"))
		state.BucketHasWaiters = m.bucketCtrl != nil && m.bucketCtrl.HasWaiters()
	}
	return lineage.IsPurelyAdmissionQueued(state)
}

// CheckChildSwarmTTLs evaluates both hard wall-clock deadlines (Budget.DeadlineAtUTC -> "ttl_expired")
// and pause-aware inactivity timeouts (IdleTTLSeconds -> "idle_ttl_expired") across all active
// child swarms, pruning expired branches cleanly outside Manager.mu and ls.mu.
func (m *Manager) CheckChildSwarmTTLs(ctx context.Context, now time.Time) []string {
	if m == nil || m.closing.Load() {
		return nil
	}
	if now.IsZero() {
		now = m.nowForLineage().UTC()
	}

	m.mu.RLock()
	candidates := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			candidates = append(candidates, ls)
		}
	}
	m.mu.RUnlock()

	type childItem struct {
		ls          *liveSwarm
		depth       int
		deadlineStr string
		idleTTLSec  int
		paused      bool
		tracker     *rootTreeTracker
	}
	var children []childItem
	for _, ls := range candidates {
		if !ls.active.Load() {
			continue
		}
		ls.mu.RLock()
		if !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.depth <= 0 {
			ls.mu.RUnlock()
			continue
		}
		var deadlineStr string
		idleTTLSec := 0
		if ls.aggregate.Budget() != nil {
			deadlineStr = ls.aggregate.Budget().DeadlineAtUTC
			idleTTLSec = ls.aggregate.Budget().IdleTTLSeconds
		}
		if idleTTLSec == 0 && ls.aggregate.Recursion() != nil {
			idleTTLSec = ls.aggregate.Recursion().IdleTTLSeconds
		}
		children = append(children, childItem{
			ls:          ls,
			depth:       ls.depth,
			deadlineStr: deadlineStr,
			idleTTLSec:  idleTTLSec,
			paused:      ls.aggregate.Paused() || m.isSwarmPurelyAdmissionQueuedLocked(ls),
			tracker:     ls.treeTracker,
		})
		ls.mu.RUnlock()
	}

	// Sort descending by depth so expired leaves prune cleanly before parents.
	lineage.OrderByDepthDesc(children, func(c childItem) int { return c.depth }, func(c childItem) string { return c.ls.swarmID })

	type expireAction struct {
		ls     *liveSwarm
		reason string
	}
	var toPrune []expireAction

	for _, item := range children {
		if !item.ls.active.Load() {
			continue
		}
		var checkIdle func(time.Duration) bool
		if item.tracker != nil {
			it := item
			checkIdle = func(idleTTL time.Duration) bool {
				expired, _ := it.tracker.AdvanceIdleAndCheckExpired(it.ls.swarmID, now, idleTTL, it.paused)
				return expired
			}
		}
		if reason, expired := lineage.EvaluateChildTTLExpiration(item.deadlineStr, item.idleTTLSec, now, checkIdle); expired {
			toPrune = append(toPrune, expireAction{ls: item.ls, reason: reason})
		}
	}

	var pruned []string
	for _, act := range toPrune {
		if !act.ls.active.Load() {
			continue
		}
		if _, err := m.pruneChildSwarmInternal(ctx, act.ls, act.reason, "", true); err == nil {
			pruned = append(pruned, act.ls.swarmID)
		}
	}
	return pruned
}

// pollTreeBudgets runs on the 10s periodic watchdog tick to refresh shared-root
// TreeBudget token usage from UsageTracker and emit a one-shot 80% budget warning.
func (m *Manager) pollTreeBudgets(ctx context.Context) {
	if m == nil || m.closing.Load() {
		return
	}
	m.mu.RLock()
	candidates := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() && ls.treeTracker != nil {
			candidates = append(candidates, ls)
		}
	}
	m.mu.RUnlock()

	var roots []*liveSwarm
	for _, ls := range candidates {
		ls.mu.RLock()
		isRoot := ls.depth == 0
		ls.mu.RUnlock()
		if isRoot {
			roots = append(roots, ls)
		}
	}

	for _, rootLS := range roots {
		tracker := rootLS.treeTracker
		rb := tracker.BudgetSnapshot()
		if rb.MaxTokens == 0 && rb.MaxWeightedUnits == 0 {
			continue
		}
		if m.ls != nil && m.usageTracker != nil {
			// Refresh live UsageTracker high-water marks for this tree's local conversations.
			convs := tracker.Conversations()
			seeds := make(map[string]string, len(convs))
			for _, cid := range convs {
				if !activeconv.IsSyntheticConvID(cid) {
					seeds[cid] = cid
				}
			}
			if len(seeds) > 0 {
				_ = m.usageTracker.Aggregate(ctx, m.ls, seeds)
			}
		}
		used, maxTok, crossed80, _ := tracker.SyncUsageTokens(m.usageTracker)
		rootLS.mu.Lock()
		if rootLS.aggregate.Budget() != nil {
			cur := tracker.BudgetSnapshot()
			rootLS.aggregate.RecordBudgetUsage(cur.UsedTokens, cur.UsedWeightedUnits, cur.Warned80)
		}
		if crossed80 {
			now := m.nowForLineage().UTC()
			msg, _ := lineage.BuildBudgetWarning80(rootLS.swarmID, rootLS.aggregate.BoardSeq(), used, maxTok, now)
			_, _ = m.appendBoardLocked(rootLS, BoardEntry{
				Kind:   BoardKindSystem,
				Action: "budget_warning_80",
				Author: RoleCoordinator,
				Text:   msg,
			})
			_, attn := lineage.BuildBudgetWarning80(rootLS.swarmID, rootLS.aggregate.BoardSeq(), used, maxTok, now)
			rootLS.aggregate.AppendBudgetAttention(attn)
			rootLS.dirtySet.MarkMeta()
			rootLS.dirty.Store(true)
		}
		rootLS.mu.Unlock()
	}
}

// triggerDeferredDispatches re-runs autoDispatch across active swarms when AIMD
// quota resets or local/tree concurrency headroom opens, restores idle fallback
// verifiers once 3P quota recovers (>2% and not disabled), and checks verifier
// context-bloat rotation (reviews_completed >= 10 with 0 in-flight reviews).
func (m *Manager) triggerDeferredDispatches(ctx context.Context) {
	if m == nil || m.closing.Load() {
		return
	}
	var refreshedModels []lsclient.ModelInfo
	if m.ls != nil && (m.quotaCtrl != nil || m.bucketCtrl != nil) {
		qCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		refreshedModels = m.refreshRecoveryModels(qCtx, m.isCodexMember(nil))
		cancel()
	}
	if len(refreshedModels) == 0 && m.bucketCtrl != nil {
		refreshedModels = m.bucketCtrl.ModelsSnapshot()
	}
	canRestore3P := m.bucketCtrl != nil && !m.bucketCtrl.Is3PExhausted() && len(refreshedModels) > 0
	if canRestore3P {
		hasHealthy3P := false
		for _, md := range refreshedModels {
			if md.Disabled {
				continue
			}
			if Is3PQuotaFamily(inferModelFamily(md.Label, md.ModelEnum, "")) {
				if !md.QuotaKnown || md.QuotaPct > DefaultHardQuotaFloorPct {
					hasHealthy3P = true
					break
				}
			}
		}
		if !hasHealthy3P {
			canRestore3P = false
		}
	}

	m.mu.RLock()
	candidates := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			candidates = append(candidates, ls)
		}
	}
	m.mu.RUnlock()

	type activeItem struct {
		ls     *liveSwarm
		rootID string
		depth  int
	}
	active := make([]activeItem, 0, len(candidates))
	for _, ls := range candidates {
		ls.mu.RLock()
		d := ls.depth
		rid := ls.swarmID
		if ls.aggregate.Hydrated() && ls.aggregate.Lineage() != nil && ls.aggregate.Lineage().RootSwarmID != "" {
			rid = ls.aggregate.Lineage().RootSwarmID
		}
		ls.mu.RUnlock()
		active = append(active, activeItem{ls: ls, rootID: rid, depth: d})
	}

	// Rotate root-tree dispatch starting cursor for cross-tree fairness under NECTERE_MAX_LOCAL_ACTIVE;
	// under >=75% local saturation, prioritize deeper unwind work (depth desc) so branches finish
	// and release slots before shallow roots spawn additional breadth.
	preferDeep := m.isLocalActiveUnderPressure()
	ordered := make([]*liveSwarm, len(active))
	rootBySwarm := make(map[string]string, len(active))
	depthBySwarm := make(map[string]int, len(active))
	for i, it := range active {
		ordered[i] = it.ls
		rootBySwarm[it.ls.swarmID] = it.rootID
		depthBySwarm[it.ls.swarmID] = it.depth
	}
	orderSwarmsFairlyWithMeta(ordered, rootBySwarm, depthBySwarm, m.dispatchRootCursor.Add(1)-1, preferDeep)
	for i, ls := range ordered {
		active[i] = activeItem{ls: ls, rootID: rootBySwarm[ls.swarmID], depth: depthBySwarm[ls.swarmID]}
	}

	congSnap := m.CongestionSnapshot()
	var allWakes []wakeRequest
	var retireTargets []struct {
		swarmID   string
		coordConv string
		name      string
	}
	anyDispatched := false
	for _, item := range active {
		if m.closing.Load() {
			break
		}
		ls := item.ls
		m.refreshChildEligibilitySnapshot(ls)
		if m.dynamicModel != nil {
			m.preEvaluateWaitingPaths(ls)
			m.dynamicModel.preEvaluateReadyTasks(ls)
		}
		ls.dispatchMu.Lock()
		ls.mu.Lock()
		if ls.aggregate.Status() == SwarmStatusActive {
			// Auto-restore idle/parked fallback verifiers to their original 3P model once 3P quota recovers (>2% and not disabled).
			if canRestore3P {
				for _, mem := range ls.aggregate.Members() {
					if mem == nil || mem.Role != RoleVerifier || mem.State != MemberStateWaiting || !mem.FallbackFrom3P || mem.OriginalModel == "" || m.isCodexMember(mem) {
						continue
					}
					inFlightRev := false
					for _, t := range ls.aggregate.Tasks() {
						if t != nil && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) &&
							slices.Contains(t.RequiredWitnesses, mem.Name) &&
							!slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name }) {
							inFlightRev = true
							break
						}
					}
					if inFlightRev {
						continue
					}
					eligibleModels, _, gErr := filterModelsForMemberLocked(ls, mem, nil, refreshedModels)
					if gErr != nil || len(eligibleModels) == 0 {
						continue
					}
					dec, rErr := ResolveModelWithCascadeFromModels(eligibleModels, m.buildDeferredRestoreCascadeRequestLocked(ls, mem, congSnap))
					if rErr != nil || dec.Resolved.Enum == "" || !Is3PQuotaFamily(dec.Family) || dec.FallbackFrom3P {
						continue
					}
					if !memberGuidePredicateLocked(ls, mem, nil, false, true)(mem.OriginalModel, "", mem.OriginalModel) {
						continue
					}
					policySHA := modelguide.EligibilityPolicySHA()
					if policySHA == "" || modelguide.Err() != nil || modelguide.Active() == nil {
						continue
					}
					prevEnumRaw, prevLabelRaw, prevReqRaw := mem.ModelEnum, mem.ModelLabel, mem.ModelRequested
					prevLabel := nonEmpty(mem.ModelLabel, nonEmpty(mem.ModelRequested, "fallback"))
					origModel := mem.OriginalModel
					now := m.nowForLineage().UTC()
					requested := nonEmpty(dec.Alias, origModel)
					cand := candidateMemberWithModel(mem, dec.Resolved.Enum, dec.Resolved.Label, requested)
					cand.ModelFamily, cand.ProviderFamily = dec.Family, dec.Family
					cand.FallbackFrom3P, cand.OriginalModel = false, ""
					revDec := ls.reviewEligibilityLocked(&cand, nil)
					baseMem := *mem
					baseMem.ModelFamily, baseMem.ProviderFamily, baseMem.FallbackFrom3P = dec.Family, dec.Family, false
					if !revDec.Allowed || revDec.PolicySHA != policySHA ||
						checkMemberModelGuideLocked(ls, &baseMem, "", dec.Resolved.Enum, dec.Resolved.Label, requested) != nil {
						continue
					}
					revAdv := eligibilityDecisionToAdvice(revDec, revDec.Advice.Work, revDec.Advice.Model)
					updated, err := ls.aggregate.AdaptMemberModel(lifecycle.AutomaticModelChange{Expected: lifecycle.ObserveMemberModel(mem), Kind: lifecycle.ModelRestore,
						ModelGuide: &revAdv, PolicySHA: revDec.PolicySHA, ExpectedPolicySHA: policySHA, EnforceEligibility: true,
						Requested: requested, Enum: dec.Resolved.Enum, Label: dec.Resolved.Label, Family: dec.Family, CostTier: CostTierFromRank(InferModelCostRank(dec.Resolved.Label, dec.Resolved.Enum, requested)),
						BucketID: nonEmpty(dec.BucketID, m.bucketCtrl.BucketForModel(dec.Resolved.Enum, dec.Resolved.Label)), UpdateBucket: true, Now: now})
					if err != nil {
						continue
					}
					mem = updated
					m.OnExperimentModelSwitchLocked(ls, nil, mem, prevEnumRaw, prevLabelRaw, prevReqRaw, now)
					ls.aggregate.Touch(now)
					_, _ = m.appendBoardLocked(ls, BoardEntry{
						Kind:   BoardKindSystem,
						Action: "model_switched",
						Author: RoleCoordinator,
						Text:   fmt.Sprintf("Auto-restored @%s from %s -> %s (%s) after 3P quota recovery", mem.Name, prevLabel, mem.ModelLabel, mem.ModelEnum),
						Meta: map[string]string{
							"silent":        "true",
							"restored_from": prevLabel,
							"to_model":      mem.ModelLabel,
							"to_enum":       mem.ModelEnum,
							"to_alias":      mem.ModelRequested,
							"bucket_id":     mem.BucketID,
						},
					})
					ls.dirtySet.MarkMeta()
					ls.dirtySet.MarkMember(mem.Name)
					ls.dirty.Store(true)
					if !mem.Inherited && ls.treeTracker != nil {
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
				}
			}
			// Defense-in-depth periodic backstop: sweep any waiting_paths tasks on
			// low-frequency periodic ticks so no waiter can starve even if a trie
			// notification were ever missed.
			if ls.hasWaitingPathTasksLocked() {
				if wWait := m.drainWaitingPathsLocked(ls, false); len(wWait) > 0 {
					allWakes = append(allWakes, wWait...)
					anyDispatched = true
				}
			}
			if ls.aggregate.AutoDispatch() {
				wakes := m.autoDispatchUnlockedLocked(ls, false)
				if len(wakes) > 0 {
					allWakes = append(allWakes, wakes...)
					anyDispatched = true
				}
			}
			// Check verifier context-bloat rotation (reviews_completed >= 10) for autonomous swarms:
			// perform 1-for-1 rolling replacement per family (preserving initial family pool floor
			// so multiple bloated verifiers never collapse the pool to 1), and skip verifiers with
			// in-flight reviews or active open Accord voting assignments.
			if ls.aggregate.AutoDispatch() || ls.aggregate.AutoSettle() {
				activeByFam := make(map[string]int)
				healthyByFam := make(map[string]int)
				bloatedByFam := make(map[string]int)
				for _, mem := range ls.aggregate.Members() {
					if mem != nil && mem.Role == RoleVerifier && mem.State != MemberStateKilled && !mem.Inherited {
						fam := nonEmpty(mem.ModelFamily, "other")
						activeByFam[fam]++
						if mem.NeedsRotation {
							bloatedByFam[fam]++
						} else {
							healthyByFam[fam]++
						}
					}
				}
				for fam := range ls.verifierPoolFloor {
					if bloatedByFam[fam] == 0 {
						delete(ls.verifierPoolFloor, fam)
					}
				}
				retiringByFam := make(map[string]int)
				for _, mem := range ls.aggregate.Members() {
					if mem == nil || mem.Role != RoleVerifier || mem.State == MemberStateKilled || mem.Inherited || !mem.NeedsRotation {
						continue
					}
					fam := nonEmpty(mem.ModelFamily, "other")
					if ls.verifierPoolFloor == nil {
						ls.verifierPoolFloor = make(map[string]int)
					}
					if ls.verifierPoolFloor[fam] == 0 {
						ls.verifierPoolFloor[fam] = activeByFam[fam]
					}
					floor := ls.verifierPoolFloor[fam]
					if healthyByFam[fam] < floor && !poolAutoScaleCappedOrCascadedLocked(ls.snapshotLocked(), fam) {
						ls.queuePoolAutoScaleLocked(ls.swarmID, fam)
					}
					if healthyByFam[fam] == 0 || activeByFam[fam]-retiringByFam[fam] <= floor {
						continue
					}
					// Check if bloated verifier has 0 in-flight reviews/claims/accords on this swarm before retiring.
					if ls.verifierHasInFlightAssignmentLocked(mem.Name) {
						continue
					}
					if ls.aggregate.CoordinatorConvID() != "" {
						// Before retiring mem, rewrite any pre-claim tasks pinned to mem so they never
						// strand behind a killed verifier. healthyByFam[fam] > 0 guarantees a live
						// same-family non-bloated replacement exists.
						if repName := ls.pickHealthyFamilyVerifierLocked(fam, mem.Name); repName != "" {
							if rewrittenTasks := m.rewritePreClaimWitnessLocked(ls, mem.Name, repName, m.nowForLineage().UTC()); len(rewrittenTasks) > 0 {
								m.scheduleDirtyFlushLocked(ls)
							}
						}
						retiringByFam[fam]++
						retireTargets = append(retireTargets, struct {
							swarmID   string
							coordConv string
							name      string
						}{swarmID: ls.swarmID, coordConv: ls.aggregate.CoordinatorConvID(), name: mem.Name})
					}
				}
			}
		}
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		ls.dispatchMu.Unlock()
		m.runPostUnlockEffects(eff)
	}
	if len(retireTargets) > 0 {
		retireSem := make(chan struct{}, 8)
		var retireWG sync.WaitGroup
		for _, rt := range retireTargets {
			if m.closing.Load() {
				break
			}
			target := rt
			retireWG.Add(1)
			go func() {
				defer retireWG.Done()
				select {
				case retireSem <- struct{}{}:
					defer func() { <-retireSem }()
				case <-ctx.Done():
					return
				}
				kCtx, kCancel := context.WithTimeout(ctx, 10*time.Second)
				defer kCancel()
				_, _ = m.retireIdleVerifier(kCtx, target.swarmID, target.coordConv, target.name)
			}()
		}
		retireWG.Wait()
	}
	if anyDispatched {
		if m.quotaCtrl != nil {
			m.quotaCtrl.ClearDeferred("")
		}
		if m.bucketCtrl != nil {
			m.bucketCtrl.ClearDeferredBucket("")
		}
		m.scheduleActiveConvsSync()
	}
	for _, wk := range allWakes {
		m.scheduleEligibleWake(wk)
	}
}

func (m *Manager) isLocalActiveUnderPressure() bool {
	if m == nil || m.localActive == nil {
		return false
	}
	limit := m.maxLocalActiveLimit()
	if limit <= 0 {
		limit = DefaultMaxLocalActive
	}
	return m.localActive.Count()*4 >= limit*3
}

func (m *Manager) localBusyRatio() float64 {
	if m == nil || m.localActive == nil {
		return 0
	}
	limit := m.maxLocalActiveLimit()
	if limit <= 0 {
		limit = DefaultMaxLocalActive
	}
	if limit <= 0 {
		return 0
	}
	return float64(m.localActive.Count()) / float64(limit)
}

// snapshotActiveHeavyPeerCounts aggregates active HeavyCompute leases per host
// ("local" and remote Comlink peers) across ALL active swarms on the daemon.
// It copies active *liveSwarm pointers under m.mu.RLock() and releases m.mu
// before acquiring ls.mu.RLock() to avoid nested lock inversion.
func (m *Manager) snapshotActiveHeavyPeerCounts() map[string]int {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	candidates := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			candidates = append(candidates, ls)
		}
	}
	m.mu.RUnlock()

	var counts map[string]int
	for _, ls := range candidates {
		if !ls.active.Load() {
			continue
		}
		ls.mu.RLock()
		if ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive {
			for _, t := range ls.aggregate.Tasks() {
				if t == nil || t.Status != TaskStatusActive || t.Assignee == "" {
					continue
				}
				if !taskRecordHeavyDecision(t, "", 0, 0).HeavyCompute {
					continue
				}
				mem := ls.aggregate.Member(t.Assignee)
				if mem == nil || mem.State == MemberStateKilled {
					continue
				}
				peer := memberPlacementPeerKey(mem.Transport, mem.ComlinkPeer)
				if counts == nil {
					counts = make(map[string]int)
				}
				counts[peer]++
			}
		}
		ls.mu.RUnlock()
	}
	return counts
}

func orderSwarmsFairly(targets []*liveSwarm, cursor uint64, preferDeep bool) {
	if len(targets) <= 1 {
		return
	}
	rootBySwarm := make(map[string]string, len(targets))
	depthBySwarm := make(map[string]int, len(targets))
	for _, ls := range targets {
		rid := ls.swarmID
		ls.mu.RLock()
		d := ls.depth
		if ls.aggregate.Hydrated() && ls.aggregate.Lineage() != nil && ls.aggregate.Lineage().RootSwarmID != "" {
			rid = ls.aggregate.Lineage().RootSwarmID
		}
		ls.mu.RUnlock()
		rootBySwarm[ls.swarmID] = rid
		depthBySwarm[ls.swarmID] = d
	}
	orderSwarmsFairlyWithMeta(targets, rootBySwarm, depthBySwarm, cursor, preferDeep)
}

func orderSwarmsFairlyWithMeta(targets []*liveSwarm, rootBySwarm map[string]string, depthBySwarm map[string]int, cursor uint64, preferDeep bool) {
	if len(targets) <= 1 {
		return
	}
	facts := make([]placement.Candidate, len(targets))
	for i, ls := range targets {
		facts[i] = placement.Candidate{SwarmID: ls.swarmID, RootID: rootBySwarm[ls.swarmID], Depth: depthBySwarm[ls.swarmID]}
	}
	order := placement.FairOrder(facts, cursor, preferDeep)
	old := slices.Clone(targets)
	for i, j := range order {
		targets[i] = old[j]
	}
}
