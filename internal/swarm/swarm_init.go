package swarm

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

// InitSwarmRequest configures creation of a new Nexum Swarm anchored on CoordinatorConvID
// (or a nested child swarm when sprouted by an active parent worker).
type InitSwarmRequest struct {
	// CoordinatorPeer is supplied only by the authenticated remote control bridge.
	CoordinatorPeer string `json:"-"`

	// DefaultPlanner is a local transport preference. Resolve it only after
	// nested init and retries, never for forwarded remote requests.
	DefaultPlanner bool `json:"-"`

	DeliveryTargets []DeliveryTargetRequest `json:"delivery_targets,omitempty"`

	ChildRequestID              string              `json:"child_request_id,omitempty"`
	Title                       string              `json:"title"`
	GoalPurpose                 string              `json:"goal_purpose"`
	Planner                     string              `json:"planner,omitempty"`
	RefinePlan                  bool                `json:"refine_plan,omitempty"`
	RefinementPasses            *int                `json:"refinement_passes,omitempty"`
	Constraints                 string              `json:"constraints,omitempty"`
	PermissionPolicy            string              `json:"permission_policy,omitempty"`
	AutoSettle                  bool                `json:"auto_settle,omitempty"`
	AutoDispatch                *bool               `json:"auto_dispatch,omitempty"`
	AutoEscalate                *bool               `json:"auto_escalate,omitempty"`
	EscalationLadder            []string            `json:"escalation_ladder,omitempty"`
	MaxAutoRework               int                 `json:"max_auto_rework,omitempty"`
	InfraRetryBudget            int                 `json:"infra_retry_budget,omitempty"`
	AnnealingMode               string              `json:"annealing_mode,omitempty"`
	AutoDepthDecay              *bool               `json:"auto_depth_decay,omitempty"`
	ParentMidTaskComlinkEnabled *bool               `json:"parent_mid_task_comlink_enabled,omitempty"`
	WTUOffloadCtxTokens         int                 `json:"wtu_offload_ctx_tokens,omitempty"`
	ReadOnly                    bool                `json:"read_only,omitempty"`
	DefaultWitnessStrategy      string              `json:"default_witness_strategy,omitempty"`
	DefaultWitnessCount         int                 `json:"default_witness_count,omitempty"`
	RequireStrictCrossFamily    bool                `json:"require_strict_cross_family,omitempty"`
	GuidedReview                bool                `json:"guided_review,omitempty"`
	AllowPrefixStealAfterSec    int                 `json:"allow_prefix_steal_after_sec,omitempty"`
	AutoPausePolicy             *AutoPausePolicy    `json:"auto_pause_policy,omitempty"`
	DynamicModelPolicy          *DynamicModelPolicy `json:"dynamic_model_policy,omitempty"`
	ConstitutionalL0            string              `json:"constitutional_l0,omitempty"`
	PathLeaseMode               string              `json:"path_lease_mode,omitempty"`
	PlacementPolicy             string              `json:"placement_policy,omitempty"` // local_only | auto_resource | prefer_mesh | mesh_only
	WorkspaceURIs               []string            `json:"workspace_uris,omitempty"`
	CoordinatorConvID           string              `json:"coordinator_conversation_id"`
	CoordinatorModel            string              `json:"coordinator_model,omitempty"`
	ParentSwarmID               string              `json:"parent_swarm_id,omitempty"`
	ParentTaskName              string              `json:"parent_task_name,omitempty"`
	BudgetShare                 uint16              `json:"budget_share,omitempty"`
	InheritVerifiers            *bool               `json:"inherit_verifiers,omitempty"`
	IdleTTLSeconds              int                 `json:"idle_ttl_seconds,omitempty"`
	TTLSeconds                  int                 `json:"ttl_seconds,omitempty"`
	PathEnvelope                []string            `json:"path_envelope,omitempty"`
	Recursion                   *RecursionPolicy    `json:"recursion,omitempty"`
	Budget                      *TreeBudget         `json:"budget,omitempty"`
	GoalStoreMode               string              `json:"goal_store_mode,omitempty"` // default | sharded
	ShardCount                  int                 `json:"shard_count,omitempty"`
	ProtocolVersion             int                 `json:"protocol_version,omitempty"` // 3
	ConsensusMode               string              `json:"consensus_mode,omitempty"`   // single | majority | bft
	ThresholdT                  int                 `json:"threshold_t,omitempty"`
	ThresholdN                  int                 `json:"threshold_n,omitempty"`
	AuthorityMembers            []string            `json:"authority_members,omitempty"`
	PromptSubmittedAt           time.Time           `json:"prompt_submitted_at,omitzero"`
	FastStart                   bool                `json:"fast_start,omitempty"`
}

// InitSwarm creates a fresh encrypted Nexum GoalSpec and enrolls the caller conversation as @coordinator
// (or sprouts a nested child swarm when called by an active leased parent RoleWorker).
func (m *Manager) InitSwarm(ctx context.Context, req InitSwarmRequest) (*SwarmSnapshot, error) {
	started := time.Now()
	var promptSubmit time.Time
	if !req.PromptSubmittedAt.IsZero() && !req.PromptSubmittedAt.After(started) {
		promptSubmit = req.PromptSubmittedAt
	}
	if strings.TrimSpace(req.GoalPurpose) == "" {
		return nil, errors.New("goal_purpose is required")
	}
	if strings.TrimSpace(req.CoordinatorConvID) == "" {
		return nil, errors.New("coordinator_conversation_id is required")
	}
	if err := req.ValidatePlanner(req.CoordinatorPeer != ""); err != nil {
		return nil, err
	}
	passes := req.refinementPassLimit()
	targets, err := normalizeDeliveryTargets(req.DeliveryTargets)
	if err != nil {
		return nil, err
	}
	if len(targets) > 0 {
		if req.ParentSwarmID != "" || req.ParentTaskName != "" {
			return nil, errors.New("delivery_targets must be declared by the root coordinator")
		}
		for _, member := range m.MembershipsForConversation(req.CoordinatorConvID) {
			if member.Role != RoleCoordinator {
				return nil, errors.New("only a root coordinator may declare delivery_targets")
			}
		}
	}
	// Do not forward destination strings to observers or child initialization.
	req.DeliveryTargets = nil
	v3Cfg, v3Err := normalizeV3SwarmInitConfig(req)
	if v3Err != nil {
		return nil, v3Err
	}
	pathLeaseMode, err := NormalizePathLeaseMode(req.PathLeaseMode)
	if err != nil {
		return nil, err
	}
	annealingMode, autoDepthDecay, wtuOffloadCtx, aErr := resolveSwarmAnnealingConfig(
		req.AutoSettle, req.AnnealingMode, req.AutoDepthDecay, req.WTUOffloadCtxTokens,
		"", false, false, 0,
	)
	if aErr != nil {
		return nil, aErr
	}
	if req.Title == "" {
		req.Title = truncateText(req.GoalPurpose, 64)
	}
	policy := normalizePolicy(req.PermissionPolicy)

	// Detect nested child swarm sprouting before root idempotency check.
	if parentID, isNested, nErr := m.detectNestedParentSwarm(req); nErr != nil {
		return nil, nErr
	} else if isNested {
		if m.ChildCreationRetired() {
			return nil, ErrChildCreationRetired
		}
		if req.Planner != "" {
			return nil, errors.New("automatic planning requires a local root swarm")
		}
		// Nested children never record root prompt-to-paint telemetry; clear
		// optional fields before child payload hashing keeps upgrade hashes stable.
		req.PromptSubmittedAt = time.Time{}
		req.FastStart = false
		snap, nErr := m.initNestedChildSwarm(ctx, req, parentID, pathLeaseMode, policy)
		if nErr == nil {
			if m.dynamicModel != nil && snap != nil {
				snap = m.applyNestedDynamicModelPolicy(snap.SwarmID, parentID, req.DynamicModelPolicy, req.ParentMidTaskComlinkEnabled)
			}
			m.jevOnInitSwarm(snap)
		}
		return snap, nErr
	}

	// A retry must not observe a root half-way through its first signed batch.
	release, err := m.beginRootInit(ctx, req.CoordinatorConvID)
	if err != nil {
		return nil, err
	}
	defer release()
	useDefault := req.DefaultPlanner && req.Planner == "" && req.CoordinatorPeer == "" && req.ParentSwarmID == "" && req.ParentTaskName == ""
	if existing, member, ok := m.ResolveByConversation(req.CoordinatorConvID); ok && member == RoleCoordinator && existing.Status == SwarmStatusActive {
		if len(targets) > 0 && !slices.Equal(existing.DeliveryTargets, targets) {
			return nil, errors.New("delivery_targets differ from the active plan, create a new swarm for changed destinations")
		}
		if req.GuidedReview && !existing.GuidedReview {
			return nil, errors.New("guided_review differs from the active swarm, create a new swarm to enable guided_review")
		}
		if useDefault && existing.Planner == PlannerCogitamus {
			req.Planner = PlannerCogitamus
		}
		if req.Planner != "" {
			// Older snapshots have no limit recorded and used one pass.
			if existing.RefinePlan && existing.RefinementPasses == 0 {
				existing.RefinementPasses = 1
			}
			if existing.Planner != req.Planner || existing.GoalPurpose != req.GoalPurpose || existing.RefinePlan != req.RefinePlan ||
				(req.RefinementPasses != nil && existing.RefinementPasses != passes) ||
				(req.Constraints != "" && existing.Constraints != req.Constraints) {
				return nil, fmt.Errorf("active swarm %s already has a different goal or planner configuration", existing.SwarmID)
			}
			if existing.NexumPlanHead == existing.NexumGoalID {
				return nil, fmt.Errorf("swarm %s exists without a signed task batch, inspect it and declare tasks manually", existing.SwarmID)
			}
		}
		return existing, nil
	}

	if useDefault {
		req.Planner = PlannerCogitamus
	}

	var plan []cogitamus.PlanTask
	var draft plannerDraft
	goalPurpose := truncateText(req.GoalPurpose, 240)
	if req.Planner != "" {
		plan, draft, err = m.initialPlannerDraft(req)
		if err != nil {
			return nil, err
		}
		// Commit to the entire input used by the decoder, including its tail.
		goalPurpose = req.GoalPurpose
	}

	swarmID := newSwarmID()
	dir := filepath.Join(m.dataDir, "swarms", swarmID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	stores, lease, err := openSwarmStoresWithOptionsAtDepth(m.backend, swarmID, 0, v3Cfg.shardedOpts)
	if err != nil {
		return nil, err
	}
	if m.storeRegistry.PerSwarmCacheBytes() != 0 {
		applyNexumCacheBudget(stores, m.storeRegistry.PerSwarmCacheBytes())
	}
	stateStore, err := NewSwarmStateStore(dir, swarmID, 0, m.backend)
	if err != nil {
		if lease != nil {
			_ = lease.Release()
		}
		return nil, err
	}
	sqlSt, _ := stateStore.(*sqlStateStore)
	vault, err := OpenKeyVault(filepath.Join(dir, "vault.enc"), swarmID, m.vaultKey)
	if err != nil {
		if lease != nil {
			_ = lease.Release()
		}
		return nil, err
	}
	arts, err := OpenArtifactStore(filepath.Join(dir, "artifacts"))
	if err != nil {
		if lease != nil {
			_ = lease.Release()
		}
		return nil, err
	}

	_, coordPub, err := vault.EnsureIdentity(RoleCoordinator)
	if err != nil {
		if lease != nil {
			_ = lease.Release()
		}
		return nil, fmt.Errorf("create coordinator identity: %w", err)
	}

	constraints := nonEmpty(req.Constraints, fmt.Sprintf("Two-Plane Nexum Swarm; permission_policy=%s; independent witness verification required", policy))
	completionPolicy := "Finalize every committed task via ProtocolVersionV3 witness review or explicit incomplete closeout"
	goalID, err := stores.Goals.Create(nex.GoalSpec{
		Nonce:                sanitizeName(swarmID),
		Purpose:              goalPurpose,
		ConstraintsHash:      nex.Hash(constraints),
		CompletionPolicyHash: nex.Hash(completionPolicy),
		Planners:             []nex.Public{coordPub},
	})
	if err != nil {
		if lease != nil {
			_ = lease.Release()
		}
		return nil, fmt.Errorf("create nexum GoalSpec: %w", err)
	}

	now := m.nowForLineage().UTC()
	rootPolicy := defaultRecursionPolicy()
	if req.Recursion != nil {
		rootPolicy = clampRecursionPolicy(*req.Recursion)
	}
	if req.IdleTTLSeconds > 0 {
		rootPolicy.IdleTTLSeconds = req.IdleTTLSeconds
	}
	if req.TTLSeconds > 0 {
		rootPolicy.TTLSeconds = req.TTLSeconds
	}
	rootBudget := TreeBudget{
		IdleTTLSeconds: rootPolicy.IdleTTLSeconds,
	}
	if req.Budget != nil {
		rootBudget = *req.Budget
		if rootBudget.IdleTTLSeconds == 0 {
			rootBudget.IdleTTLSeconds = rootPolicy.IdleTTLSeconds
		}
	}
	if rootPolicy.TTLSeconds > 0 && rootBudget.DeadlineAtUTC == "" {
		rootBudget.DeadlineAtUTC = now.Add(time.Duration(rootPolicy.TTLSeconds) * time.Second).Format(time.RFC3339Nano)
	}
	var rootEnvelope []string
	if len(req.PathEnvelope) > 0 {
		rootEnvelope, err = ValidatePathEnvelope(req.PathEnvelope, nil)
		if err != nil {
			if lease != nil {
				_ = lease.Release()
			}
			return nil, fmt.Errorf("invalid root path_envelope: %w", err)
		}
	}
	autoDispatch := req.AutoSettle
	autoDispatchExplicit := false
	if req.AutoDispatch != nil {
		autoDispatch = *req.AutoDispatch
		autoDispatchExplicit = *req.AutoDispatch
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
	allowPrefixStealAfterSec := req.AllowPrefixStealAfterSec
	if allowPrefixStealAfterSec < 0 {
		allowPrefixStealAfterSec = 0
	}
	autoPausePolicy := normalizeAutoPausePolicy(req.AutoPausePolicy)
	swarmPlacementPolicy := ""
	if strings.TrimSpace(req.PlacementPolicy) != "" {
		swarmPlacementPolicy = NormalizePlacementPolicy(req.PlacementPolicy)
	}
	rootL0, rootL0Hash := buildConstitutionalL0(swarmID, req.GoalPurpose, constraints, req.ConstitutionalL0)
	st := &SwarmSnapshot{
		SwarmID:                  swarmID,
		Title:                    req.Title,
		GoalPurpose:              req.GoalPurpose,
		Planner:                  req.Planner,
		RefinePlan:               req.RefinePlan,
		RefinementPasses:         passes,
		Constraints:              constraints,
		Status:                   SwarmStatusActive,
		PermissionPolicy:         policy,
		PlacementPolicy:          swarmPlacementPolicy,
		AutoSettle:               req.AutoSettle,
		AutoDispatch:             autoDispatch,
		AutoDispatchExplicit:     autoDispatchExplicit,
		AutoEscalate:             autoEscalate,
		EscalationLadder:         escalationLadder,
		MaxAutoRework:            maxAutoRework,
		InfraRetryBudget:         infraRetryBudget,
		AnnealingMode:            annealingMode,
		AutoDepthDecay:           autoDepthDecay,
		WTUOffloadCtxTokens:      wtuOffloadCtx,
		DefaultWitnessStrategy:   strings.ToLower(strings.TrimSpace(req.DefaultWitnessStrategy)),
		DefaultWitnessCount:      req.DefaultWitnessCount,
		RequireStrictCrossFamily: req.RequireStrictCrossFamily,
		GuidedReview:             req.GuidedReview,
		AllowPrefixStealAfterSec: allowPrefixStealAfterSec,
		AutoPausePolicy:          autoPausePolicy,
		DynamicModelPolicy:       resolveInitDynamicModelPolicy(req.DynamicModelPolicy, req.ParentMidTaskComlinkEnabled),
		PathLeaseMode:            pathLeaseMode,
		ConstitutionalL0:         rootL0,
		ConstitutionalL0Hash:     rootL0Hash,
		WorkspaceURIs:            slices.Clone(req.WorkspaceURIs),
		DeliveryTargets:          targets,
		Lineage: &SwarmLineage{
			RootSwarmID:    swarmID,
			Depth:          0,
			PathEnvelope:   rootEnvelope,
			LastActivityAt: now,
		},
		Recursion:         &rootPolicy,
		Budget:            &rootBudget,
		CoordinatorConvID: req.CoordinatorConvID,
		NexumGoalID:       goalID,
		NexumPlanHead:     goalID,
		Height:            2,
		Members: map[string]*MemberRecord{
			RoleCoordinator: {
				Name:             RoleCoordinator,
				Role:             RoleCoordinator,
				Agent:            "coordinator",
				ConversationID:   req.CoordinatorConvID,
				ComlinkPeer:      req.CoordinatorPeer,
				PublicID:         coordPub.ID(),
				ModelLabel:       req.CoordinatorModel,
				PermissionPolicy: policy,
				WorkspaceMode:    WorkspaceInherit,
				State:            MemberStateWorking,
				WakeMode:         WakeModeEvents,
				Subscriptions:    defaultMemberSubscriptions(),
				CreatedAt:        now,
				LastActiveAt:     now,
			},
		},
		Tasks:           make(map[string]*TaskRecord),
		Accords:         make(map[string]*AccordRecord),
		GoalStoreMode:   v3Cfg.snapshotGoalStoreMode,
		ConsensusMode:   v3Cfg.snapshotConsensusMode,
		ProtocolVersion: v3Cfg.protocolVersion,
		ThresholdT:      req.ThresholdT,
		ThresholdN:      req.ThresholdN,
		CreatedAt:       now,
		UpdatedAt:       now,
	}

	tracker := m.getOrCreateTreeTracker(swarmID, rootPolicy, rootBudget)
	ls := &liveSwarm{
		graphLaunch:  started,
		promptSubmit: promptSubmit,
		swarmID:      swarmID,
		depth:        0,
		dir:          dir,

		vault:       vault,
		artifacts:   arts,
		stateStore:  stateStore,
		sqlState:    sqlSt,
		boardPath:   filepath.Join(dir, "board.jsonl"),
		statePath:   filepath.Join(dir, "state.json"),
		boardLoaded: true,

		treeTracker:        tracker,
		shardedOpts:        v3Cfg.shardedOpts,
		v3ClusterID:        v3Cfg.clusterIDFor(swarmID),
		v3AuthorityMembers: v3Cfg.authorityMembers,
	}
	ls.aggregate.Restore(st)
	ls.boardLoadedAtomic.Store(true)
	ls.lastActivityUnixNano.Store(now.UnixNano())
	ls.active.Store(true)
	ls.idxDirty.Store(true)
	tracker.RegisterSwarm(swarmID, "", &ls.lastActivityUnixNano, true, now)
	tracker.RegisterExistingMember(swarmID, req.CoordinatorConvID)
	tracker.SetPoolVault(swarmID, vault, req.CoordinatorConvID)
	if m.pathIndex != nil {
		m.pathIndex.RegisterSwarmWorkspaces(swarmID, st.WorkspaceURIs)
	}
	m.registerSwarmWorkspace(swarmID, st.Title, st.GoalPurpose, st.WorkspaceURIs)

	ls.mu.Lock()
	ls.aggregate.SampleMemberOccupancy(now)
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:   BoardKindCommitment,
		Action: "goal_created",
		Author: RoleCoordinator,
		Text:   fmt.Sprintf("Initialized Nexum Swarm %q — Goal: %s", req.Title, req.GoalPurpose),
		Head:   goalID,
		Meta:   map[string]string{"goal_id": goalID, "policy": policy},
	})
	ls.dirtySet.MarkAll()
	_ = ls.flushDirtyLocked()
	snap := ls.snapshotLocked()
	ls.mu.Unlock()

	if err := m.registerSwarmResidency(ls, stores, lease, true); err != nil {
		_ = closeStoresLease(stores, lease)
		return nil, err
	}
	m.enrollMemoryTrial(ls)
	m.mu.Lock()
	telemetry.Default().GraphLaunch.Start()
	if !promptSubmit.IsZero() {
		telemetry.Default().GraphLaunch.PromptToInit(time.Since(promptSubmit), req.FastStart)
	}
	m.swarms[swarmID] = ls
	m.registerBlackboardAnnealHook(swarmID)
	m.addConvMembershipLocked(req.CoordinatorConvID, ConvMembership{
		SwarmID:    swarmID,
		MemberName: RoleCoordinator,
		Role:       RoleCoordinator,
		Depth:      0,
	})
	m.mu.Unlock()
	if v3Cfg.consensusMode == ConsensusModeMajority || v3Cfg.consensusMode == ConsensusModeBFT {
		_ = persistAuthorityClusterConfig(dir, v3AuthorityPersistConfig{
			ClusterID: v3Cfg.clusterIDFor(swarmID),
			Mode:      v3Cfg.consensusMode,
			Members:   v3Cfg.authorityMembers,
		})
		if authErr := m.maybeInitSwarmAuthorityCluster(swarmID); authErr != nil {
			log.Printf("[swarm] InitSwarm authority cluster deferred/warn (swarm=%s): %v", swarmID, authErr)
		} else {
			snap, _ = m.GetSwarm(swarmID)
		}
	}
	m.syncActiveConvsIndex()
	m.jevOnInitSwarm(snap)

	if req.Planner != "" {
		planned, pErr := m.commitInitialPlan(snap, plan, started, useDefault, draft)
		if pErr == nil {
			m.onTurnLoopSwarmInit(planned)
		}
		return planned, pErr
	}
	m.onTurnLoopSwarmInit(snap)
	return snap, nil
}
