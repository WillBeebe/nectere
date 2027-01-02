package swarm

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lineage"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// --- Nested Child Swarm Creation (Local & Remote Comlink) ---

// detectNestedParentSwarm inspects req and active memberships to determine whether
// InitSwarm should sprout a nested child swarm vs create/return a root swarm.
func (m *Manager) detectNestedParentSwarm(req InitSwarmRequest) (parentSwarmID string, isNested bool, err error) {
	if strings.TrimSpace(req.ParentSwarmID) != "" {
		return strings.TrimSpace(req.ParentSwarmID), true, nil
	}
	return lineage.DetectNestedParent(req.ParentSwarmID, req.ParentTaskName, m.MembershipsForConversation(req.CoordinatorConvID))
}

// deriveParentBaseEnvelope computes the canonical literal-prefix PathEnvelope
// baseline for a nested child swarm from parentTask.OwnedPaths (falling back to
// parentEnvelope when empty). Any glob patterns present on parentTask.OwnedPaths
// are sanitized via SanitizePathList into their literal directory prefixes and
// intersected with parentEnvelope so globs neither block child sprouting nor
// widen the parent swarm's PathEnvelope.
func deriveParentBaseEnvelope(parentOwned, parentEnvelope []string) ([]string, error) {
	return lineage.DeriveParentBaseEnvelope(parentOwned, parentEnvelope)
}

func (m *Manager) createNestedChild(_ context.Context, req InitSwarmRequest, parentSwarmID, pathLeaseMode, policy, childSwarmID string, creation *childCreation) (*SwarmSnapshot, error) {
	parentLS, err := m.getLive(parentSwarmID)
	if err != nil {
		return nil, fmt.Errorf("parent swarm %q not found: %w", parentSwarmID, err)
	}

	now := m.nowForLineage().UTC()

	// Phase 1: Validate parent lease, recursion guardrails, path envelope, token bucket,
	// runaway breaker, active swarm slot, and sign DelegationGrant under parentLS.mu.
	parentLS.mu.Lock()
	prepared, prepErr := lineage.PrepareParent(parentLS.snapshotLocked(), parentSwarmID, lineage.ChildParentRequest{CoordinatorConvID: req.CoordinatorConvID, ParentTaskName: req.ParentTaskName})
	if prepErr != nil {
		parentLS.mu.Unlock()
		return nil, prepErr
	}
	parentWorker, parentTask, parentLineage, ancWitnesses := prepared.Worker, prepared.Task, prepared.Lineage, prepared.AncestorWitnesses
	parentVersion := lifecycle.VersionOf(parentTask)

	// Enforce depth, policy narrowing, parallel branch, children/node, breaker, token bucket, and active swarm caps.
	explicitReqMaxRank := req.Recursion != nil && req.Recursion.MaxCostTierRank > 0
	parentPolicy := effectiveRecursionPolicy(parentLS.aggregate.Recursion())
	childPolicy := lineage.ResolveChildPolicy(parentPolicy, req.Recursion, req.IdleTTLSeconds, req.TTLSeconds)

	childDepth, depthErr := lineage.ValidateChildDepth(parentLS.depth, parentPolicy)
	if depthErr != nil {
		parentLS.mu.Unlock()
		return nil, depthErr
	}
	childAnnealMode, childAutoDepthDecay, childWTUCtx, annealErr := resolveSwarmAnnealingConfig(
		req.AutoSettle,
		req.AnnealingMode,
		req.AutoDepthDecay,
		req.WTUOffloadCtxTokens,
		parentLS.aggregate.AnnealingMode(),
		parentLS.aggregate.AnnealingMode() != "" || parentLS.aggregate.AutoDepthDecay(),
		parentLS.aggregate.AutoDepthDecay(),
		parentLS.aggregate.WTUOffloadCtxTokens(),
	)
	if annealErr != nil {
		parentLS.mu.Unlock()
		return nil, annealErr
	}
	if !explicitReqMaxRank && parentLS.aggregate.AutoDepthDecay() {
		parentRank := 0
		if parentWorker.ModelEnum != "" || parentWorker.ModelLabel != "" || parentWorker.ModelRequested != "" {
			parentRank = InferModelCostRank(parentWorker.ModelLabel, parentWorker.ModelEnum, parentWorker.ModelRequested)
		}
		if parentRank <= 0 {
			parentRank = CostTierRank(parentWorker.CostTier)
		}
		normParentTier := NormalizeCostTier(parentTask.CostTier)
		childPolicy.MaxCostTierRank = lineage.ComputeDepthDecayedMaxRank(
			parentLS.depth,
			childDepth,
			parentRank,
			parentPolicy.MaxCostTierRank,
			parentTask.ReadOnly,
			normParentTier == "" || normParentTier == CostTierTrivial,
			req.ReadOnly,
		)
	}

	tracker := parentLS.treeTracker
	if tracker == nil {
		parentLS.mu.Unlock()
		return nil, fmt.Errorf("parent swarm %q missing rootTreeTracker", parentSwarmID)
	}

	if err := lineage.ValidateParentBranchLimit(parentSwarmID, parentPolicy, parentTask, tracker.ActiveChildCount(parentSwarmID), tracker.IsSwarmActive); err != nil {
		parentLS.mu.Unlock()
		return nil, err
	}
	if err := tracker.CheckParentBreaker(parentSwarmID, now); err != nil {
		parentLS.mu.Unlock()
		return nil, err
	}
	if err := tracker.AllowChildSpawn(now); err != nil {
		parentLS.mu.Unlock()
		return nil, err
	}

	// Narrow PathEnvelope from parentTask.OwnedPaths (sanitizing any glob patterns into
	// literal prefixes intersected with parentLineage.PathEnvelope so glob owned_paths
	// neither block child sprouting nor widen the parent envelope).
	childEnvelope, envErr := lineage.ResolveChildPathEnvelope(req.PathEnvelope, parentTask.OwnedPaths, parentLineage.PathEnvelope)
	if envErr != nil {
		parentLS.mu.Unlock()
		return nil, envErr
	}

	// Reserve active swarm slot before releasing parentLS.mu.
	if err := tracker.ReserveActiveSwarm(childSwarmID); err != nil {
		parentLS.mu.Unlock()
		return nil, err
	}
	releaseReservedSwarm := func() {
		if creation != nil && creation.attempted {
			return
		}
		tracker.ReleaseActiveSwarm(childSwarmID)
	}

	// Extract parent worker's Ed25519 identity so child GoalSpec.Planners[0] == DelegationGrant.DelegatePubID == parentHandoff.Claim.WorkerID.
	parentWorkerID, parentWorkerPub, ok, idErr := parentLS.vault.Identity(parentWorker.Name)
	if idErr != nil || !ok {
		releaseReservedSwarm()
		parentLS.mu.Unlock()
		return nil, fmt.Errorf("parent worker @%s identity missing in parent vault", parentWorker.Name)
	}

	rootSwarmID := parentLineage.RootSwarmID
	if rootSwarmID == "" {
		rootSwarmID = parentSwarmID
	}

	// Compute child TreeBudget (shared root pool by default; optional per-child soft cap if budget_share > 0).
	var coordBaseline uint64
	if m.usageTracker != nil && (req.BudgetShare > 0 || parentPolicy.DefaultChildShareBps > 0 || (req.Budget != nil && req.Budget.OptionalCapTokens > 0)) {
		coordBaseline = m.usageTracker.TotalTokensForConvs([]string{req.CoordinatorConvID})
	}
	childBudget := lineage.ProjectChildBudget(lineage.ChildBudgetInput{
		RootBudget:          tracker.BudgetSnapshot(),
		ParentBudget:        parentLS.aggregate.Budget(),
		ParentPolicy:        parentPolicy,
		ChildPolicy:         childPolicy,
		RequestedShareBps:   req.BudgetShare,
		RequestedBudget:     req.Budget,
		CoordBaselineTokens: coordBaseline,
		Now:                 now,
	})

	// Derive NX-5 kernel-enforced ParentLeaseRef and narrowed AttenuatedEnvelope from parentTask.Lease.
	var parentWitnessPubIDs []string
	for _, wn := range parentTask.RequiredWitnesses {
		if wm := parentLS.aggregate.Member(wn); wm != nil && wm.PublicID != "" {
			parentWitnessPubIDs = append(parentWitnessPubIDs, wm.PublicID)
		}
	}
	for _, rv := range parentTask.Reviews {
		if rv.WitnessID != "" {
			parentWitnessPubIDs = append(parentWitnessPubIDs, rv.WitnessID)
		}
	}
	parentLeaseRef, subLeaseEnv, subLeaseErr := deriveChildSubLeaseContext(*parentTask.Lease, parentWitnessPubIDs, childEnvelope, childBudget, childPolicy)
	if subLeaseErr != nil {
		releaseReservedSwarm()
		parentLS.mu.Unlock()
		return nil, fmt.Errorf("child sublease attenuation failed: %w", subLeaseErr)
	}

	if creation != nil {
		parentLS.mu.Unlock()
		if err := creation.begin(); err != nil {
			tracker.ReleaseActiveSwarm(childSwarmID)
			return nil, err
		}
		parentLS.mu.Lock()
		if !parentVersion.Matches(parentLS.aggregate.Task(parentTask.Name)) || parentLS.aggregate.Status() != SwarmStatusActive {
			parentLS.mu.Unlock()
			return nil, errors.New("parent changed during child admission")
		}
	}
	// Enforce NX-4 chargeledger budget conservation (sum child_grants <= root.MaxTokens) when child cap > 0.
	var allocatedChildBudget bool
	var allocSigner ed25519.PrivateKey
	if coordID, _, ok, cErr := parentLS.vault.Identity(RoleCoordinator); cErr == nil && ok {
		allocSigner = ed25519.PrivateKey(coordID.Signing)
	}
	if childBudget.OptionalCapTokens > 0 {
		allocReceipt, allocErr := tracker.AllocateChildBudget(parentSwarmID, childSwarmID, childBudget.OptionalCapTokens, allocSigner)
		if allocErr != nil {
			releaseReservedSwarm()
			parentLS.mu.Unlock()
			return nil, fmt.Errorf("child budget conservation failed: %w", allocErr)
		}
		if allocReceipt != nil {
			allocatedChildBudget = true
			rh := allocReceipt.Receipt.Hash()
			childBudget = lineage.ApplyAllocatedChildBudget(
				childBudget,
				allocReceipt.Receipt.Amount,
				allocReceipt.Receipt.Seq,
				hex.EncodeToString(rh[:]),
				hex.EncodeToString(allocReceipt.Receipt.StateRoot[:]),
			)
		}
	}
	releaseAllocatedBudget := func() {
		if creation != nil && creation.attempted {
			return
		}
		if allocatedChildBudget {
			_, _ = tracker.ReclaimChildBudget(childSwarmID, parentSwarmID, allocSigner)
			allocatedChildBudget = false
		}
	}

	grantDraft := lineage.BuildDelegationGrantDraft(lineage.DelegationGrantDraftInput{
		RootSwarmID:      rootSwarmID,
		ParentSwarmID:    parentSwarmID,
		ParentGoalID:     parentLS.aggregate.NexumGoalID(),
		ParentTaskID:     parentTask.TaskID,
		ParentGeneration: parentTask.Generation,
		DelegatePubID:    parentWorkerPub.ID(),
		ChildSwarmID:     childSwarmID,
		Depth:            childDepth,
		PathEnvelope:     childEnvelope,
		Policy:           childPolicy,
		Budget:           childBudget,
		Now:              now,
	})
	signedGrant, grantHash, signDur, signErr := signDelegationGrantNoEmit(parentLS.vault, RoleCoordinator, grantDraft)
	if signErr != nil {
		releaseAllocatedBudget()
		releaseReservedSwarm()
		parentLS.mu.Unlock()
		emitLineageCryptoOutcome("delegation_sign", signDur, false)
		return nil, signErr
	}

	grantChain := append(slices.Clone(parentLineage.GrantChain), signedGrant)
	ancTasks := append(slices.Clone(parentLineage.AncestorTasks), TaskRef{
		SwarmID:  parentSwarmID,
		TaskName: parentTask.Name,
	})
	lineageConvs := append(slices.Clone(parentLineage.LineageConvIDs), parentLS.aggregate.CoordinatorConvID())

	childWS := slices.Clone(req.WorkspaceURIs)
	if len(childWS) == 0 {
		if parentWorker.Worktree != nil && parentWorker.Worktree.URI != "" {
			childWS = []string{parentWorker.Worktree.URI}
		} else {
			childWS = slices.Clone(parentLS.aggregate.WorkspaceURIs())
		}
	}
	if req.PathLeaseMode == "" && parentLS.aggregate.PathLeaseMode() != "" {
		pathLeaseMode = parentLS.aggregate.PathLeaseMode()
	}
	childPlacementPolicy := ""
	if raw := strings.TrimSpace(req.PlacementPolicy); raw != "" {
		childPlacementPolicy = NormalizePlacementPolicy(raw)
	} else if raw := strings.TrimSpace(parentLS.aggregate.PlacementPolicy()); raw != "" {
		childPlacementPolicy = NormalizePlacementPolicy(raw)
	}
	inheritVerifiers := true
	if req.InheritVerifiers != nil {
		inheritVerifiers = *req.InheritVerifiers
	}
	defaultWitStrategy := strings.ToLower(strings.TrimSpace(req.DefaultWitnessStrategy))
	if defaultWitStrategy == "" {
		defaultWitStrategy = parentLS.aggregate.DefaultWitnessStrategy()
	}
	defaultWitCount := req.DefaultWitnessCount
	if defaultWitCount <= 0 {
		defaultWitCount = parentLS.aggregate.DefaultWitnessCount()
	}
	requireStrictCrossFamily := req.RequireStrictCrossFamily || parentLS.aggregate.RequireStrictCrossFamily()
	// Inherit the guard before the initial durable write and child receipt.
	guided := req.GuidedReview || parentLS.aggregate.GuidedReview()
	if guided || guidedReviewEnabled() {
		parentMin := witnessMinimum(parentLS.aggregate.DefaultWitnessCount(), parentLS.aggregate.DefaultWitnessStrategy(), parentLS.aggregate.RequireStrictCrossFamily())
		defaultWitCount = max(defaultWitCount, parentMin)
	}
	allowPrefixStealAfterSec := req.AllowPrefixStealAfterSec
	if allowPrefixStealAfterSec <= 0 {
		allowPrefixStealAfterSec = parentLS.aggregate.AllowPrefixStealAfterSec()
	}
	parentTaskName := parentTask.Name
	parentTaskID := parentTask.TaskID
	parentGen := parentTask.Generation
	parentMemberName := parentWorker.Name
	parentCoordRequested := nonEmpty(req.CoordinatorModel, nonEmpty(parentWorker.ModelRequested, parentWorker.ModelLabel))
	parentCoordModel := nonEmpty(req.CoordinatorModel, parentWorker.ModelLabel)
	parentCoordEnum := parentWorker.ModelEnum
	parentCoordFamily := parentWorker.ModelFamily
	parentCoordCostTier := parentWorker.CostTier
	if strings.TrimSpace(req.CoordinatorModel) != "" {
		if cEnum, cLabel, cFam, cRank, ok := CanonicalModelSpec(req.CoordinatorModel); ok {
			parentCoordEnum = cEnum
			parentCoordModel = cLabel
			parentCoordFamily = cFam
			parentCoordCostTier = CostTierFromRank(cRank)
		} else {
			parentCoordEnum = ""
			parentCoordFamily = inferModelFamily(req.CoordinatorModel, "", req.CoordinatorModel)
			parentCoordCostTier = CostTierFromRank(InferModelCostRank(req.CoordinatorModel, "", req.CoordinatorModel))
		}
	}
	if childPolicy.MaxCostTierRank > 0 {
		curRank := InferModelCostRank(parentCoordModel, parentCoordEnum, parentCoordRequested)
		if curRank > childPolicy.MaxCostTierRank {
			clampedAlias := clampAutoModelToMaxRank(nonEmpty(parentCoordRequested, nonEmpty(parentCoordEnum, parentCoordModel)), RoleCoordinator, childPolicy.MaxCostTierRank)
			if cEnum, cLabel, cFam, cRank, ok := CanonicalModelSpec(clampedAlias); ok {
				parentCoordRequested = clampedAlias
				parentCoordEnum = cEnum
				parentCoordModel = cLabel
				parentCoordFamily = cFam
				parentCoordCostTier = CostTierFromRank(cRank)
			}
		} else if parentCoordCostTier == "" && curRank > 0 {
			parentCoordCostTier = CostTierFromRank(curRank)
		}
	}

	parentLS.mu.Unlock()
	emitLineageCryptoOutcome("delegation_sign", signDur, true)
	if creation != nil {
		if err := creation.granted(signedGrant); err != nil {
			return nil, err
		}
	}

	// Phase 2: Open slim child SQLite/store pools, vault, artifact store, and GoalSpec outside locks.
	dir := filepath.Join(m.dataDir, "swarms", childSwarmID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		releaseAllocatedBudget()
		releaseReservedSwarm()
		return nil, err
	}
	if SQLiteLayoutFromEnv() == SQLiteLayoutPerTree {
		if bErr := bindBackendSwarmDBOwner(m.backend, dir, childSwarmID, parentSwarmID, rootSwarmID); bErr != nil {
			releaseAllocatedBudget()
			releaseReservedSwarm()
			return nil, bErr
		}
	}
	stores, lease, err := openSwarmStoresWithLeaseAtDepth(m.backend, childSwarmID, childDepth)
	if err != nil {
		releaseAllocatedBudget()
		releaseReservedSwarm()
		return nil, err
	}
	cleanupStores := func() {
		releaseAllocatedBudget()
		releaseReservedSwarm()
		if lease != nil {
			_ = lease.Release()
		}
		_ = closeBackendSwarmDB(m.backend, childSwarmID)
	}
	if m.storeRegistry.PerSwarmCacheBytes() != 0 {
		applyNexumCacheBudget(stores, m.storeRegistry.PerSwarmCacheBytes())
	}
	stateStore, err := NewSwarmStateStore(dir, childSwarmID, childDepth, m.backend)
	if err != nil {
		cleanupStores()
		return nil, err
	}
	sqlSt, _ := stateStore.(*sqlStateStore)
	vault, err := OpenKeyVault(filepath.Join(dir, "vault.enc"), childSwarmID, m.vaultKey)
	if err != nil {
		cleanupStores()
		return nil, err
	}
	arts, err := OpenArtifactStore(filepath.Join(dir, "artifacts"))
	if err != nil {
		cleanupStores()
		return nil, err
	}

	coordPub, err := vault.PutIdentity(RoleCoordinator, parentWorkerID)
	if err != nil {
		cleanupStores()
		return nil, fmt.Errorf("install child coordinator identity: %w", err)
	}

	constraints := nonEmpty(req.Constraints, fmt.Sprintf("Nested Nexum Child Swarm (depth=%d, parent=%s, task=%s); delegation=%s", childDepth, parentSwarmID, parentTaskName, shortStr(grantHash, 16)))
	completionPolicy := "Finalize every committed task via ProtocolVersionV3 witness review or explicit incomplete closeout"
	// Commit DelegationGrantHash directly into child GoalSpec.ConstraintsHash for offline VerifySwarmTree binding.
	goalID, err := stores.Goals.Create(nex.GoalSpec{
		Nonce:                sanitizeName(childSwarmID),
		Purpose:              truncateText(req.GoalPurpose, 240),
		ConstraintsHash:      grantHash,
		CompletionPolicyHash: nex.Hash(completionPolicy),
		Planners:             []nex.Public{coordPub},
	})
	if err != nil {
		cleanupStores()
		return nil, fmt.Errorf("create child nexum GoalSpec: %w", err)
	}

	autoDispatch := req.AutoSettle
	if req.AutoDispatch != nil {
		autoDispatch = *req.AutoDispatch
	}
	autoEscalate := req.AutoSettle
	if req.AutoEscalate != nil {
		autoEscalate = *req.AutoEscalate
	}
	var escalationLadder []string
	for _, rung := range req.EscalationLadder {
		if r := strings.TrimSpace(rung); r != "" {
			escalationLadder = append(escalationLadder, r)
		}
	}
	if len(escalationLadder) > 0 && req.AutoEscalate == nil {
		autoEscalate = true
	}
	if autoEscalate && len(escalationLadder) == 0 {
		escalationLadder = ActiveEscalationLadder()
	}
	maxAutoRework := req.MaxAutoRework
	if req.AutoSettle && maxAutoRework <= 0 {
		maxAutoRework = model.DefaultMaxAutoRework
	}
	infraRetryBudget := req.InfraRetryBudget
	if req.AutoSettle && infraRetryBudget <= 0 {
		infraRetryBudget = model.DefaultInfraRetryBudget
	}

	childLineage := &SwarmLineage{
		RootSwarmID:         rootSwarmID,
		ParentSwarmID:       parentSwarmID,
		ParentTaskName:      parentTaskName,
		ParentTaskID:        parentTaskID,
		ParentGeneration:    parentGen,
		ParentMember:        parentMemberName,
		ParentCoordinatorID: coordPub.ID(),
		ParentCoordConvID:   req.CoordinatorConvID,
		AncestorTasks:       ancTasks,
		AncestorWitnessIDs:  ancWitnesses,
		Depth:               childDepth,
		PathEnvelope:        slices.Clone(childEnvelope),
		ParentLease:         parentLeaseRef,
		SubLeaseEnvelope:    subLeaseEnv,
		DelegationGrant:     &signedGrant,
		DelegationGrantHash: grantHash,
		GrantChain:          grantChain,
		LineageConvIDs:      lineageConvs,
		LastActivityAt:      now,
	}

	childL0, childL0Hash := buildConstitutionalL0(childSwarmID, req.GoalPurpose, constraints, req.ConstitutionalL0)

	st := &SwarmSnapshot{
		SwarmID:                  childSwarmID,
		Title:                    req.Title,
		GoalPurpose:              req.GoalPurpose,
		Constraints:              constraints,
		Status:                   SwarmStatusActive,
		PermissionPolicy:         policy,
		PlacementPolicy:          childPlacementPolicy,
		AutoSettle:               req.AutoSettle,
		AutoDispatch:             autoDispatch,
		AutoEscalate:             autoEscalate,
		EscalationLadder:         escalationLadder,
		MaxAutoRework:            maxAutoRework,
		InfraRetryBudget:         infraRetryBudget,
		AnnealingMode:            childAnnealMode,
		AutoDepthDecay:           childAutoDepthDecay,
		WTUOffloadCtxTokens:      childWTUCtx,
		DefaultWitnessStrategy:   defaultWitStrategy,
		DefaultWitnessCount:      defaultWitCount,
		RequireStrictCrossFamily: requireStrictCrossFamily,
		GuidedReview:             guided,
		AllowPrefixStealAfterSec: allowPrefixStealAfterSec,
		PathLeaseMode:            pathLeaseMode,
		ConstitutionalL0:         childL0,
		ConstitutionalL0Hash:     childL0Hash,
		Lineage:                  childLineage,
		Recursion:                &childPolicy,
		Budget:                   &childBudget,
		WorkspaceURIs:            childWS,
		CoordinatorConvID:        req.CoordinatorConvID,
		NexumGoalID:              goalID,
		NexumPlanHead:            goalID,
		Height:                   2,
		Members: map[string]*MemberRecord{
			RoleCoordinator: {
				Name:             RoleCoordinator,
				Role:             RoleCoordinator,
				Agent:            "coordinator",
				ConversationID:   req.CoordinatorConvID,
				PublicID:         coordPub.ID(),
				ModelRequested:   parentCoordRequested,
				ModelEnum:        parentCoordEnum,
				ModelLabel:       parentCoordModel,
				ModelFamily:      parentCoordFamily,
				CostTier:         parentCoordCostTier,
				PermissionPolicy: policy,
				WorkspaceMode:    WorkspaceInherit,
				State:            MemberStateWorking,
				WakeMode:         WakeModeEvents,
				CreatedAt:        now,
				LastActiveAt:     now,
			},
		},
		Tasks:     make(map[string]*TaskRecord),
		Accords:   make(map[string]*AccordRecord),
		CreatedAt: now,
		UpdatedAt: now,
	}
	sampleMemberOccupancyLocked(st, now)

	childLS := &liveSwarm{
		swarmID: childSwarmID,
		depth:   childDepth,
		dir:     dir,

		vault:       vault,
		artifacts:   arts,
		stateStore:  stateStore,
		sqlState:    sqlSt,
		boardPath:   filepath.Join(dir, "board.jsonl"),
		statePath:   filepath.Join(dir, "state.json"),
		boardLoaded: true,

		treeTracker: tracker,
	}
	childLS.aggregate.Restore(st)
	childLS.boardLoadedAtomic.Store(true)
	childLS.lastActivityUnixNano.Store(now.UnixNano())
	childLS.active.Store(true)
	childLS.idxDirty.Store(true)

	// A durable child is independently verifiable if the process stops before
	// the parent attachment is saved. It is private until publication below.
	persistChild := func() error {
		_, childBoardErr := m.appendBoardLocked(childLS, BoardEntry{
			Kind:   BoardKindCommitment,
			Action: "goal_created",
			Author: RoleCoordinator,
			Text:   fmt.Sprintf("Initialized Nested Child Swarm %q (depth=%d, parent=%s, task=%s) — Goal: %s", req.Title, childDepth, parentSwarmID, parentTaskName, req.GoalPurpose),
			Head:   goalID,
			Meta: map[string]string{
				"goal_id":               goalID,
				"policy":                policy,
				"parent_swarm_id":       parentSwarmID,
				"parent_task_name":      parentTaskName,
				"depth":                 strconv.Itoa(childDepth),
				"delegation_grant_hash": shortStr(grantHash, 16),
			},
		})
		childLS.dirtySet.MarkAll()
		if creation != nil {
			return errors.Join(childBoardErr, childLS.persistDurableProjectionLocked())
		}
		_ = childLS.flushDirtyLocked()
		return nil
	}

	// Phase 3: Re-verify parent task is still active & record child pointer under parentLS.mu
	// (strict ascending lock order: parentLS.mu -> childLS.mu — child is unpublished so zero contention!).
	parentLS.mu.Lock()
	curTask := parentLS.aggregate.Task(parentTaskName)
	if parentLS.aggregate.Status() != SwarmStatusActive || curTask == nil || curTask.Status != TaskStatusActive || curTask.Generation != parentGen {
		parentLS.mu.Unlock()
		cleanupStores()
		return nil, fmt.Errorf("parent task %q changed state concurrently while sprouting child swarm", parentTaskName)
	}
	if err := lineage.ValidateParallelBranchUncontested(curTask, parentPolicy.AllowParallelBranch, tracker.IsSwarmActive); err != nil {
		parentLS.mu.Unlock()
		cleanupStores()
		return nil, err
	}
	if inheritVerifiers {
		attachLazyVerifierPoolLocked(parentLS, childLS)
	}
	attachment, attachErr := lineage.AttachChild(parentLS.snapshotLocked(), lineage.ChildAttachment{ParentTaskName: parentTaskName, ParentTaskID: curTask.TaskID, ParentWorker: parentMemberName, RootSwarmID: rootSwarmID, ChildSwarmID: childSwarmID, Version: parentVersion, Grant: signedGrant, Now: now})
	if attachErr != nil {
		parentLS.mu.Unlock()
		cleanupStores()
		return nil, attachErr
	}
	attachmentToken := uint64(0)
	if creation != nil {
		attachmentToken = creation.token
	}
	if parentLS.aggregate.TaskOperationToken(parentTaskName) != attachmentToken {
		parentLS.mu.Unlock()
		cleanupStores()
		return nil, fmt.Errorf("parent task %q operation reservation changed while sprouting child", parentTaskName)
	}
	if creation != nil {
		childLS.mu.Lock()
		err := persistChild()
		childLS.mu.Unlock()
		if err != nil {
			parentLS.mu.Unlock()
			cleanupStores()
			return nil, err
		}
	}
	if _, err := parentLS.aggregate.AttachChildTask(parentTaskName, attachmentToken, lifecycle.ChildTaskAttachment{Expected: parentVersion, TaskID: curTask.TaskID, Worker: parentMemberName, ChildSwarmID: childSwarmID, Grant: signedGrant, Now: now}); err != nil {
		parentLS.mu.Unlock()
		cleanupStores()
		return nil, err
	}
	parentLS.aggregate.InstallChildLineage(attachment.Lineage)

	parentLS.aggregate.Touch(now)
	entry := childSproutedEntry(childSwarmID, childDepth, parentTaskName, parentMemberName, goalID, grantHash)
	if creation != nil {
		entry.Meta["operation_id"] = creation.rec.OperationID
	}
	_, parentBoardErr := m.appendBoardLocked(parentLS, entry)
	parentLS.dirtySet.MarkMeta()
	parentLS.dirtySet.MarkTask(parentTaskName)
	if creation != nil {
		if err := errors.Join(parentBoardErr, parentLS.persistDurableProjectionLocked()); err != nil {
			parentLS.mu.Unlock()
			cleanupStores()
			return nil, err
		}
	} else {
		_ = parentLS.flushDirtyLocked()
	}
	parentLS.mu.Unlock()

	tracker.RegisterSwarm(childSwarmID, parentSwarmID, &childLS.lastActivityUnixNano, true, now)
	tracker.RegisterChildBudget(childSwarmID, childBudget)
	tracker.RegisterExistingMember(childSwarmID, req.CoordinatorConvID)
	tracker.touchSubtreeActivity(childSwarmID, now)

	if m.pathIndex != nil {
		m.pathIndex.RegisterSwarmWorkspaces(childSwarmID, childWS)
	}
	m.registerSwarmWorkspaceWithRoot(childSwarmID, rootSwarmID, st.Title, st.GoalPurpose, childWS)

	if creation == nil {
		childLS.mu.Lock()
		_ = persistChild()
		childLS.mu.Unlock()
	}
	childLS.mu.RLock()
	snap := childLS.snapshotLocked()
	childLS.mu.RUnlock()

	if err := m.registerSwarmResidency(childLS, stores, lease, true); err != nil {
		cleanupStores()
		return nil, err
	}
	m.mu.Lock()
	m.swarms[childSwarmID] = childLS
	m.addConvMembershipLocked(req.CoordinatorConvID, ConvMembership{
		SwarmID:        childSwarmID,
		MemberName:     RoleCoordinator,
		Role:           RoleCoordinator,
		Depth:          childDepth,
		ParentSwarmID:  parentSwarmID,
		ParentTaskName: parentTaskName,
	})
	m.mu.Unlock()
	m.registerBlackboardAnnealHook(childSwarmID)
	m.syncActiveConvsIndex()
	return snap, nil
}

// InitRemoteChildSwarmRequest configures an inbound remote Comlink child swarm
// verified fail-closed against its signed parent DelegationGrant & GrantChain.
type InitRemoteChildSwarmRequest struct {
	Grant               DelegationGrant   `json:"grant"`
	GrantChain          []DelegationGrant `json:"grant_chain,omitempty"`
	RootAuthorityPub    *nex.Public       `json:"root_authority_pub,omitempty"`
	ParentTaskName      string            `json:"parent_task_name,omitempty"`
	Title               string            `json:"title,omitempty"`
	GoalPurpose         string            `json:"goal_purpose"`
	Constraints         string            `json:"constraints,omitempty"`
	PermissionPolicy    string            `json:"permission_policy,omitempty"`
	PlacementPolicy     string            `json:"placement_policy,omitempty"`
	AutoSettle          bool              `json:"auto_settle,omitempty"`
	AutoDispatch        *bool             `json:"auto_dispatch,omitempty"`
	AnnealingMode       string            `json:"annealing_mode,omitempty"`
	AutoDepthDecay      *bool             `json:"auto_depth_decay,omitempty"`
	WTUOffloadCtxTokens int               `json:"wtu_offload_ctx_tokens,omitempty"`
	WorkspaceURIs       []string          `json:"workspace_uris,omitempty"`
	CoordinatorConvID   string            `json:"coordinator_conversation_id"`
	CoordinatorIdentity *nex.Identity     `json:"-"`
	AncestorWitnessIDs  []string          `json:"ancestor_witness_ids,omitempty"`
}

// InitRemoteChildSwarm verifies a signed parent DelegationGrant + GrantChain fail-closed
// and initializes an isolated local child swarm for remote Comlink execution (used by t7b).
func (m *Manager) InitRemoteChildSwarm(_ context.Context, req InitRemoteChildSwarmRequest) (*SwarmSnapshot, error) {
	if m.ChildCreationRetired() {
		return nil, ErrChildCreationRetired
	}
	if strings.TrimSpace(req.GoalPurpose) == "" {
		return nil, errors.New("goal_purpose is required")
	}
	if strings.TrimSpace(req.CoordinatorConvID) == "" {
		return nil, errors.New("coordinator_conversation_id is required")
	}
	annealMode, autoDepthDecay, wtuOffloadCtx, annealErr := resolveSwarmAnnealingConfig(
		req.AutoSettle, req.AnnealingMode, req.AutoDepthDecay, req.WTUOffloadCtxTokens,
		"", false, false, 0,
	)
	if annealErr != nil {
		return nil, annealErr
	}
	now := m.nowForLineage().UTC()
	if err := verifyGrantChain(req.GrantChain, &req.Grant, req.RootAuthorityPub, now); err != nil {
		return nil, fmt.Errorf("remote DelegationGrant verification failed: %w", err)
	}
	if slices.Contains(req.AncestorWitnessIDs, req.CoordinatorConvID) {
		return nil, fmt.Errorf("cross-tree witness independence violation: coordinator %q is an ancestor witness", req.CoordinatorConvID)
	}

	childSwarmID := req.Grant.ChildSwarmID
	m.mu.RLock()
	_, dup := m.swarms[childSwarmID]
	m.mu.RUnlock()
	if dup {
		return nil, fmt.Errorf("child swarm %q already exists", childSwarmID)
	}

	childDepth := req.Grant.Depth
	childPolicy := clampRecursionPolicy(req.Grant.Policy)
	if req.Grant.RemoteMemberQuota > 0 && req.Grant.RemoteMemberQuota < childPolicy.MaxTreeMembers {
		childPolicy.MaxTreeMembers = req.Grant.RemoteMemberQuota
	}

	dir := filepath.Join(m.dataDir, "swarms", childSwarmID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	stores, lease, err := openSwarmStoresWithLeaseAtDepth(m.backend, childSwarmID, childDepth)
	if err != nil {
		return nil, err
	}
	cleanup := func() {
		if lease != nil {
			_ = lease.Release()
		}
		_ = closeBackendSwarmDB(m.backend, childSwarmID)
	}
	if m.storeRegistry.PerSwarmCacheBytes() != 0 {
		applyNexumCacheBudget(stores, m.storeRegistry.PerSwarmCacheBytes())
	}
	stateStore, err := NewSwarmStateStore(dir, childSwarmID, childDepth, m.backend)
	if err != nil {
		cleanup()
		return nil, err
	}
	sqlSt, _ := stateStore.(*sqlStateStore)
	vault, err := OpenKeyVault(filepath.Join(dir, "vault.enc"), childSwarmID, m.vaultKey)
	if err != nil {
		cleanup()
		return nil, err
	}
	arts, err := OpenArtifactStore(filepath.Join(dir, "artifacts"))
	if err != nil {
		cleanup()
		return nil, err
	}

	var coordPub nex.Public
	if req.CoordinatorIdentity != nil {
		coordPub, err = vault.PutIdentity(RoleCoordinator, *req.CoordinatorIdentity)
	} else {
		_, coordPub, err = vault.EnsureIdentity(RoleCoordinator)
	}
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("setup remote child coordinator identity: %w", err)
	}
	if coordPub.ID() != req.Grant.DelegatePubID {
		cleanup()
		return nil, fmt.Errorf("remote coordinator public ID %s does not match grant delegate_pub_id %s", coordPub.ID(), req.Grant.DelegatePubID)
	}

	grantHash := DelegationGrantHash(req.Grant)
	policy := normalizePolicy(req.PermissionPolicy)
	title := nonEmpty(req.Title, truncateText(req.GoalPurpose, 64))
	constraints := nonEmpty(req.Constraints, fmt.Sprintf("Remote Nested Child Swarm (depth=%d, parent=%s); delegation=%s", childDepth, req.Grant.ParentSwarmID, shortStr(grantHash, 16)))
	completionPolicy := "Finalize every committed task via ProtocolVersionV3 witness review or explicit incomplete closeout"
	goalID, err := stores.Goals.Create(nex.GoalSpec{
		Nonce:                sanitizeName(childSwarmID),
		Purpose:              truncateText(req.GoalPurpose, 240),
		ConstraintsHash:      grantHash,
		CompletionPolicyHash: nex.Hash(completionPolicy),
		Planners:             []nex.Public{coordPub},
	})
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("create remote child GoalSpec: %w", err)
	}

	autoDispatch := req.AutoSettle
	if req.AutoDispatch != nil {
		autoDispatch = *req.AutoDispatch
	}
	grantCopy := req.Grant
	grantChain := slices.Clone(req.GrantChain)
	if len(grantChain) == 0 || grantChain[len(grantChain)-1].ChildSwarmID != childSwarmID {
		grantChain = append(grantChain, grantCopy)
	}
	budgetCopy := lineage.ProjectRemoteChildBudget(req.Grant.Budget, childPolicy)
	remotePlacementPolicy := ""
	if raw := strings.TrimSpace(req.PlacementPolicy); raw != "" {
		remotePlacementPolicy = NormalizePlacementPolicy(raw)
	}
	st := &SwarmSnapshot{
		SwarmID:             childSwarmID,
		Title:               title,
		GoalPurpose:         req.GoalPurpose,
		Constraints:         constraints,
		Status:              SwarmStatusActive,
		PermissionPolicy:    policy,
		PlacementPolicy:     remotePlacementPolicy,
		AutoSettle:          req.AutoSettle,
		AutoDispatch:        autoDispatch,
		AnnealingMode:       annealMode,
		AutoDepthDecay:      autoDepthDecay,
		WTUOffloadCtxTokens: wtuOffloadCtx,
		PathLeaseMode:       PathLeaseModeDowngradeToReadOnReport,
		WorkspaceURIs:       slices.Clone(req.WorkspaceURIs),
		CoordinatorConvID:   req.CoordinatorConvID,
		NexumGoalID:         goalID,
		NexumPlanHead:       goalID,
		Height:              2,
		Recursion:           &childPolicy,
		Budget:              &budgetCopy,
		Lineage: &SwarmLineage{
			RootSwarmID:         req.Grant.RootSwarmID,
			ParentSwarmID:       req.Grant.ParentSwarmID,
			ParentTaskName:      sanitizeName(req.ParentTaskName),
			ParentTaskID:        req.Grant.ParentTaskID,
			ParentGeneration:    req.Grant.ParentGeneration,
			ParentCoordinatorID: coordPub.ID(),
			ParentCoordConvID:   req.CoordinatorConvID,
			AncestorWitnessIDs:  slices.Clone(req.AncestorWitnessIDs),
			Depth:               childDepth,
			PathEnvelope:        slices.Clone(req.Grant.PathEnvelope),
			DelegationGrant:     &grantCopy,
			DelegationGrantHash: grantHash,
			GrantChain:          grantChain,
			LastActivityAt:      now,
		},
		Members: map[string]*MemberRecord{
			RoleCoordinator: {
				Name:             RoleCoordinator,
				Role:             RoleCoordinator,
				Agent:            "coordinator",
				ConversationID:   req.CoordinatorConvID,
				PublicID:         coordPub.ID(),
				PermissionPolicy: policy,
				WorkspaceMode:    WorkspaceInherit,
				State:            MemberStateWorking,
				WakeMode:         WakeModeEvents,
				CreatedAt:        now,
				LastActiveAt:     now,
			},
		},
		Tasks:     make(map[string]*TaskRecord),
		Accords:   make(map[string]*AccordRecord),
		CreatedAt: now,
		UpdatedAt: now,
	}
	sampleMemberOccupancyLocked(st, now)

	tracker := m.getOrCreateTreeTracker(req.Grant.RootSwarmID, childPolicy, budgetCopy)
	ls := &liveSwarm{
		swarmID: childSwarmID,
		depth:   childDepth,
		dir:     dir,

		vault:       vault,
		artifacts:   arts,
		stateStore:  stateStore,
		sqlState:    sqlSt,
		boardPath:   filepath.Join(dir, "board.jsonl"),
		statePath:   filepath.Join(dir, "state.json"),
		boardLoaded: true,

		treeTracker: tracker,
	}
	ls.aggregate.Restore(st)
	ls.boardLoadedAtomic.Store(true)
	ls.lastActivityUnixNano.Store(now.UnixNano())
	ls.active.Store(true)
	ls.idxDirty.Store(true)
	tracker.RegisterSwarm(childSwarmID, req.Grant.ParentSwarmID, &ls.lastActivityUnixNano, true, now)
	tracker.RegisterExistingMember(childSwarmID, req.CoordinatorConvID)
	tracker.SetPoolVault(childSwarmID, vault, req.CoordinatorConvID)

	if m.pathIndex != nil {
		m.pathIndex.RegisterSwarmWorkspaces(childSwarmID, st.WorkspaceURIs)
	}
	m.registerSwarmWorkspace(childSwarmID, st.Title, st.GoalPurpose, st.WorkspaceURIs)
	ls.mu.Lock()
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:   BoardKindCommitment,
		Action: "goal_created",
		Author: RoleCoordinator,
		Text:   fmt.Sprintf("Initialized Remote Child Swarm %q (depth=%d, parent=%s)", title, childDepth, req.Grant.ParentSwarmID),
		Head:   goalID,
		Meta:   map[string]string{"goal_id": goalID, "delegation_grant_hash": shortStr(grantHash, 16)},
	})
	ls.dirtySet.MarkAll()
	_ = ls.flushDirtyLocked()
	snap := ls.snapshotLocked()
	ls.mu.Unlock()

	if err := m.registerSwarmResidency(ls, stores, lease, true); err != nil {
		cleanup()
		return nil, err
	}
	m.mu.Lock()
	m.swarms[childSwarmID] = ls
	m.addConvMembershipLocked(req.CoordinatorConvID, ConvMembership{
		SwarmID:       childSwarmID,
		MemberName:    RoleCoordinator,
		Role:          RoleCoordinator,
		Depth:         childDepth,
		ParentSwarmID: req.Grant.ParentSwarmID,
	})
	m.mu.Unlock()
	m.registerBlackboardAnnealHook(childSwarmID)
	m.syncActiveConvsIndex()
	return snap, nil
}
