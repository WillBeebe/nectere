package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execagents"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/nodesched"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// SpawnMemberRequest defines a new worker, verifier, planner, or attenuated sub-role to spawn into a live swarm.
type SpawnMemberRequest struct {
	SwarmID             string   `json:"swarm_id"`
	CallerConvID        string   `json:"caller_conv_id"`
	Name                string   `json:"name"`
	Role                string   `json:"role,omitempty"` // worker (default) | verifier | planner | broker | healer | operator | accord_compiler | actuator
	Agent               string   `json:"agent,omitempty"`
	QuotaClass          string   `json:"quota_class,omitempty"`
	Permissions         []string `json:"permissions,omitempty"`
	CapabilityTags      []string `json:"capability_tags,omitempty"`
	Model               string   `json:"model,omitempty"`
	ProviderFamily      string   `json:"provider_family,omitempty"`
	Workspace           string   `json:"workspace,omitempty"`           // inherit (default) | worktree
	Transport           string   `json:"transport,omitempty"`           // local (default) | comlink | exec | auto
	HostKind            string   `json:"host_kind,omitempty"`           // required target host kind (e.g. antigravity, codex, cursor, claude, opencode)
	PreferredHostKind   string   `json:"preferred_host_kind,omitempty"` // soft preferred target host kind
	ComlinkPeer         string   `json:"comlink_peer,omitempty"`        // 128-char Comlink number, saved contact name, or "auto"
	PlacementPolicy     string   `json:"placement_policy,omitempty"`    // local_only | auto_resource | prefer_mesh | mesh_only
	ExecTokenTTLSeconds int      `json:"exec_token_ttl_seconds,omitempty"`
	ForkFrom            string   `json:"fork_from,omitempty"` // optional existing member name to fork
	PermissionPolicy    string   `json:"permission_policy,omitempty"`
	Brief               string   `json:"brief"`
	TaskPrefix          string   `json:"task_prefix,omitempty"` // optional task name prefix bound to this worker/integrator pool for auto-dispatch
	TaskName            string   `json:"task_name,omitempty"`   // optional task to claim immediately
	Witness             string   `json:"witness,omitempty"`     // optional witness if TaskName is claimed
	Witnesses           []string `json:"witnesses,omitempty"`   // optional plural witnesses if TaskName is claimed
	WitnessStrategy     string   `json:"witness_strategy,omitempty"`
	WitnessCount        int      `json:"witness_count,omitempty"`
	StartParked         bool     `json:"start_parked,omitempty"`        // skip cold kickoff LLM turn; defaults true for verifiers when no task is reported yet
	StartImmediate      bool     `json:"start_immediate,omitempty"`     // explicitly force immediate kickoff even for verifiers
	AllowSpillover      bool     `json:"allow_spillover,omitempty"`     // allow automatic cross-bucket/cross-model quota & congestion spillover (implied and persisted true for soft concrete worker-like non-verifier-reserve pins on non-Codex hosts; mutually exclusive with strict_model_pin)
	AnnealingMode       string   `json:"annealing_mode,omitempty"`      // off | balanced | aggressive (defaults to swarm annealing_mode)
	ExplicitModelPin    bool     `json:"explicit_model_pin,omitempty"`  // marks the model as explicitly requested; persisted true when set or when a concrete non-auto model is supplied, and stays a hard pin for legacy Go callers when allow_spillover=false
	StrictModelPin      bool     `json:"strict_model_pin,omitempty"`    // force a hard pin for a concrete non-auto model (disables spawn-time spillover including anthropic-exhausted auto-enable and persists allow_spillover=false); no effect on empty/auto models unless explicit_model_pin is also set; mutually exclusive with allow_spillover
	Subscriptions       []string `json:"subscriptions,omitempty"`       // optional scoped channel subscriptions (auto-merged with contracts, hazards)
	ScopedPaths         []string `json:"scoped_paths,omitempty"`        // optional relative paths for scoped dirty snapshot / disjoint worktree creation
	IncludeDirtyPaths   bool     `json:"include_dirty_paths,omitempty"` // include matching dirty files in ScopedPaths via temporary GIT_INDEX_FILE snapshot
	AllowDisjointDirty  bool     `json:"allow_disjoint_dirty,omitempty"`
	// NodeSelector / PreferredNodeSelector / Tolerations steer Comlink host
	// placement by merged node labels and taints (Kubernetes selector syntax).
	NodeSelector          string `json:"node_selector,omitempty"`
	PreferredNodeSelector string `json:"preferred_node_selector,omitempty"`
	Tolerations           string `json:"tolerations,omitempty"`
}

// UnmarshalJSON detects explicit `"start_parked": false` in JSON payloads and sets StartImmediate=true
// so callers can override the verifier start_parked default via JSON without changing StartParked's bool type.
func (r *SpawnMemberRequest) UnmarshalJSON(data []byte) error {
	type alias SpawnMemberRequest
	var tmp alias
	if err := json.Unmarshal(data, &tmp); err != nil {
		return err
	}
	*r = SpawnMemberRequest(tmp)
	var raw map[string]json.RawMessage
	if json.Unmarshal(data, &raw) == nil {
		if spRaw, ok := raw["start_parked"]; ok {
			var sp bool
			if json.Unmarshal(spRaw, &sp) == nil && !sp {
				r.StartImmediate = true
			}
		}
	}
	return nil
}

// SpawnMember mints a persistent Nexum identity, optionally provisions an isolated
// git worktree, starts a first-class Antigravity conversation, and delivers its role-specific brief
// (or enrolls start_parked at zero cold-start LLM tokens until first wake).
func (m *Manager) SpawnMember(ctx context.Context, req SpawnMemberRequest) (*MemberRecord, error) {
	return m.spawnMemberInternalWithGate(ctx, req, false, nil, nil, nil)
}

// batchRouting preserves swarm width and verifier ordering while the host
// catalog determines which model to use for each task.
type batchRouting struct {
	workerWidth, verifierSlot, totalVerifiers int
}

type spawnModelHints struct {
	workerWidth      int
	hasWorkerWidth   bool
	multiFileConc    bool
	hasMultiFileConc bool
}

func (m *Manager) spawnMemberInternalWithGate(ctx context.Context, req SpawnMemberRequest, deferPersist bool, hoistedFork *hoistedForkTarget, batch *batchRouting, preCommitGate <-chan struct{}) (*MemberRecord, error) {
	return m.spawnMemberInternalWithHints(ctx, req, deferPersist, hoistedFork, batch, preCommitGate, spawnModelHints{})
}

func (m *Manager) spawnMemberInternalWithHints(ctx context.Context, req SpawnMemberRequest, deferPersist bool, hoistedFork *hoistedForkTarget, batch *batchRouting, preCommitGate <-chan struct{}, hints spawnModelHints) (*MemberRecord, error) {
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	reqAnnealMode := NormalizeAnnealingMode(req.AnnealingMode)
	if strings.TrimSpace(req.AnnealingMode) != "" && reqAnnealMode == "" {
		return nil, fmt.Errorf("invalid annealing_mode %q (want off, balanced, or aggressive)", req.AnnealingMode)
	}
	if err := validateMemberModelPinFlags(req.StrictModelPin, req.AllowSpillover); err != nil {
		return nil, err
	}
	if err := nodesched.ValidatePlacement(req.NodeSelector, req.PreferredNodeSelector, req.Tolerations); err != nil {
		return nil, err
	}
	name := normalizeMemberName(req.Name)
	if name == "" || name == RoleCoordinator || name == "all" {
		return nil, fmt.Errorf("invalid member name %q", req.Name)
	}
	var agentDesc *AgentDescriptor
	if reg := m.AgentRegistry(); reg != nil && strings.TrimSpace(req.Agent) != "" {
		if d, ok := reg.Get(req.Agent); ok {
			agentDesc = &d
		}
	}
	role := strings.ToLower(strings.TrimSpace(req.Role))
	if role == "" {
		if agentDesc != nil && IsSpawnableMemberRole(agentDesc.DefaultRole) {
			role = agentDesc.DefaultRole
		} else {
			role = RoleWorker
		}
	}
	if !IsSpawnableMemberRole(role) {
		return nil, fmt.Errorf("invalid member role %q (want worker, verifier, planner, broker, healer, operator, accord_compiler, or actuator)", req.Role)
	}
	normPerms, permErr := NormalizeMemberPermissions(req.Permissions)
	if permErr != nil {
		return nil, permErr
	}
	quotaClass := NormalizeQuotaClass(req.QuotaClass)
	if quotaClass == "" && strings.TrimSpace(req.QuotaClass) != "" {
		return nil, fmt.Errorf("invalid quota_class %q (want zero_token, trivial, standard, complex, critical, verifier, or worker)", req.QuotaClass)
	}
	if quotaClass == "" && agentDesc != nil && agentDesc.QuotaClass != "" {
		quotaClass = agentDesc.QuotaClass
	}
	effectiveQC := EffectiveQuotaClass(quotaClass, role)
	if role == RoleVerifier && (strings.TrimSpace(req.ForkFrom) != "" || (hoistedFork != nil && strings.TrimSpace(hoistedFork.convID) != "")) {
		return nil, fmt.Errorf("nexum witness independence violation: RoleVerifier @%s cannot use fork_from=%q (verifiers must start with an independent context window)", name, req.ForkFrom)
	}
	wsMode := strings.ToLower(strings.TrimSpace(req.Workspace))
	if wsMode == "" {
		wsMode = WorkspaceInherit
	}
	if wsMode != WorkspaceInherit && wsMode != WorkspaceWorktree && wsMode != WorkspaceCoW {
		return nil, fmt.Errorf("invalid workspace mode %q (want inherit, worktree, or cow)", req.Workspace)
	}
	transportMode := strings.ToLower(strings.TrimSpace(req.Transport))
	comlinkPeer := strings.TrimSpace(req.ComlinkPeer)
	if transportMode == "" {
		if isStyle3ExecutableAgent(req.Agent) || (agentDesc != nil && agentDesc.CommandSpec != nil) {
			transportMode = TransportExec
		} else if comlinkPeer != "" && !strings.EqualFold(comlinkPeer, "auto") {
			transportMode = TransportComlink
		} else {
			transportMode = TransportAuto
		}
	}
	if transportMode == TransportExec && quotaClass == "" {
		effectiveQC = QuotaClassZeroToken
	}
	if transportMode != TransportLocal && transportMode != TransportComlink && transportMode != TransportExec && transportMode != TransportAuto {
		return nil, fmt.Errorf("invalid transport %q (want local, comlink, exec, or auto)", req.Transport)
	}
	if transportMode == TransportExec && (strings.TrimSpace(req.ForkFrom) != "" || (hoistedFork != nil && strings.TrimSpace(hoistedFork.convID) != "")) {
		return nil, fmt.Errorf("exec transport @%s cannot use fork_from=%q (Style #3 executable agents have no LLM conversation history)", name, req.ForkFrom)
	}
	isAutoPeer := comlinkPeer == "" || strings.EqualFold(comlinkPeer, "auto")
	if transportMode == TransportLocal || transportMode == TransportExec {
		comlinkPeer = ""
	}
	wasAutoTransport := transportMode == TransportAuto
	if transportMode == TransportAuto && !isAutoPeer {
		transportMode = TransportComlink
	}
	reqHostKind := NormalizeHostKind(req.HostKind)
	prefHostKind := NormalizeHostKind(req.PreferredHostKind)
	reqProviderFamily := NormalizeProviderFamily(req.ProviderFamily)
	if strings.TrimSpace(req.Brief) == "" {
		return nil, errors.New("brief is required when spawning a member")
	}

	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	if !ls.aggregate.Hydrated() {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("swarm %q state unavailable", ls.swarmID)
	}
	if !ls.active.Load() || ls.aggregate.Status() != SwarmStatusActive {
		st := ls.aggregate.Status()
		ls.mu.RUnlock()
		return nil, fmt.Errorf("swarm %q is no longer active (status=%s)", ls.swarmID, st)
	}
	callerRec := ls.aggregate.Member(caller)
	if callerRec == nil || (callerRec.Role != RoleCoordinator && callerRec.Role != RolePlanner) {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("only coordinator or planner may spawn members (caller=%q)", caller)
	}
	if len(normPerms) > 0 && callerRec.Role != RoleCoordinator {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("only coordinator may grant explicit member permissions %v (caller=@%s role=%s)", normPerms, caller, callerRec.Role)
	}
	if ls.aggregate.EnrollmentReserved(name) {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("member @%s teardown already in progress", name)
	}
	if existing, dup := ls.aggregate.LookupMember(name); dup && existing.State != MemberStateKilled {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("member @%s already exists in swarm %s", name, ls.aggregate.SwarmID())
	}
	swarmID := ls.aggregate.SwarmID()
	swarmTitle := ls.aggregate.Title()
	swarmGoal := ls.aggregate.GoalPurpose()
	baseWS := slices.Clone(ls.aggregate.WorkspaceURIs())
	defaultPolicy := ls.aggregate.PermissionPolicy()
	if agentDesc != nil && agentDesc.DefaultPermissionPolicy != "" {
		defaultPolicy = agentDesc.DefaultPermissionPolicy
	}
	policy := normalizePolicy(nonEmpty(req.PermissionPolicy, defaultPolicy))
	requireStrictCrossFamily := ls.aggregate.RequireStrictCrossFamily()
	defaultWitnessStrategy := ls.aggregate.DefaultWitnessStrategy()
	swarmAnnealMode := ls.aggregate.AnnealingMode()
	swarmPlacementPolicy := ls.aggregate.PlacementPolicy()
	maxRankCapPre := ls.maxCostTierRankLocked()
	inferredTierPre, inferredReadOnlyPre, inferredMultiFileConcPre := ls.inferSpawnTaskRoutingLocked(req.TaskName, req.TaskPrefix, name, req.Brief, req.CapabilityTags, req.ScopedPaths)
	spawnTaskCtx := captureCascadeTaskContextLocked(ls, req.TaskName, nil)
	guide := ls.spawnModelGuideLocked(req, role, effectiveQC, reqProviderFamily, inferredTierPre, inferredReadOnlyPre, maxRankCapPre)
	spawnHeavyCompute, explicitLightOverride := ls.inferSpawnHeavyComputeLocked(req.TaskName, req.TaskPrefix, name, req.Brief, req.CapabilityTags)
	isBrokeredVerifyTarget := ls.isBrokeredVerifySpawnTargetLocked(req.Agent, req.TaskName, req.TaskPrefix)
	liveWorkersPre, liveVerifiersPre := ls.aggregate.LiveRoleCounts(IsWorkerLikeRole)
	var avoidCheckpoints []string
	if role == RoleVerifier {
		avoidCheckpoints = ls.activeWorkerCheckpointsLocked(req.TaskName)
	}
	anyTaskReported := ls.aggregate.HasReportedTask()
	tracker := ls.treeTracker
	depth := ls.depth
	parentSwarmID := ""
	parentTaskName := ""
	if ls.aggregate.Lineage() != nil {
		parentSwarmID = ls.aggregate.Lineage().ParentSwarmID
		parentTaskName = ls.aggregate.Lineage().ParentTaskName
	}
	var comlinkForkConvID, comlinkForkRootID string
	var comlinkForkMissing bool
	if hoistedFork == nil && strings.TrimSpace(req.ForkFrom) != "" && (transportMode == TransportComlink || transportMode == TransportAuto) {
		fm := ls.aggregate.Member(normalizeMemberName(req.ForkFrom))
		if fm == nil {
			comlinkForkMissing = true
		} else {
			comlinkForkConvID = fm.ConversationID
			comlinkForkRootID = strings.TrimSpace(fm.ForkRootConvID)
			if comlinkForkRootID == "" {
				comlinkForkRootID = comlinkForkConvID
			}
		}
	}
	ls.mu.RUnlock()

	shouldStartParked := req.StartParked
	if !shouldStartParked && !req.StartImmediate && role == RoleVerifier && strings.TrimSpace(req.TaskName) == "" && !anyTaskReported {
		shouldStartParked = true
	}
	if strings.TrimSpace(req.TaskName) != "" {
		// Members assigned an immediate task must execute it immediately.
		shouldStartParked = false
	}

	agentName := strings.TrimSpace(req.Agent)
	if agentName == "" {
		switch role {
		case RoleVerifier:
			agentName = "nexum-verifier"
		case RoleHealer:
			agentName = "liveness-deadlock-healer"
		default:
			agentName = "nexum-worker"
		}
	}

	var modelEnum, modelLabel, cascadeNote, cascadeWarn, bucketID, originalModel string
	var fallbackFrom3P bool
	rawReqModel := strings.TrimSpace(req.Model)
	if err := guide.preCheckSpawn(effectiveQC, reqProviderFamily, rawReqModel, req.StrictModelPin); err != nil {
		return nil, err
	}
	pinPolicy, pinDecision, err := evaluateMemberPinPolicy(memberPinPolicyInput{
		RawModel:         rawReqModel,
		Role:             role,
		EffectiveQC:      effectiveQC,
		ExplicitModelPin: req.ExplicitModelPin,
		AllowSpillover:   req.AllowSpillover,
		StrictModelPin:   req.StrictModelPin,
	})
	if err != nil {
		return nil, err
	}
	wasEmptyModelReq := pinPolicy.WasEmptyModelReq
	isAutoReq := pinPolicy.IsAutoReq
	explicitPin := pinPolicy.ExplicitPin
	requestedModel := rawReqModel
	isAuto := isAutoReq
	inferredTier := inferredTierPre
	inferredReadOnly := inferredReadOnlyPre
	multiFileConc := inferredMultiFileConcPre || (hints.hasMultiFileConc && hints.multiFileConc)
	if multiFileConc && inferredTier == "" && !inferredReadOnly {
		inferredTier = CostTierComplex
	}
	baseInferredTier := inferredTier
	if multiFileConc && inferredTier != "" && strings.TrimSpace(req.TaskName) == "" {
		guide.work.Tier = inferredTier
	}
	width := batchRouting{workerWidth: liveWorkersPre + 1, verifierSlot: liveVerifiersPre, totalVerifiers: liveVerifiersPre + 1}
	if batch != nil {
		width = *batch
	}
	if hints.hasWorkerWidth && hints.workerWidth > 0 {
		width.workerWidth = hints.workerWidth
	}
	disp := m.getFederationDispatcher()
	var liveModels []lsclient.ModelInfo
	var catalog catalogObservation
	if transportMode != TransportExec && effectiveQC != QuotaClassZeroToken && m.ls != nil {
		var modelErr error
		catalog = m.beginCatalogObservation()
		liveModels, modelErr = m.ls.GetModels(ctx)
		if modelErr != nil {
			if driver, ok := m.ls.(harness.Driver); ok && driver.DriverMeta().Name == harness.HostCodex {
				if transportMode == TransportLocal || disp == nil || reqHostKind == "" || reqHostKind == harness.HostCodex {
					return nil, fmt.Errorf("load Codex model catalog: %w", modelErr)
				}
			}
			liveModels = nil
		} else {
			liveModels = catalog.current(liveModels)
		}
	}
	localHK := m.localHostKind(liveModels)
	resolvedPlacementPolicy := m.resolveEffectivePlacementPolicy(req.PlacementPolicy, swarmPlacementPolicy)
	codexCatalog := IsCodexModelCatalog(liveModels)
	requestedFamily := inferRequestedProviderFamily(rawReqModel, reqProviderFamily)
	effectiveRequiredHostKind := reqHostKind
	foreignToLocal := false
	crossFamilyOffload := false
	var cachedPeers []FederationPeerInfo
	peersLoaded := false
	hasPeerDir := false
	loadPeers := func() ([]FederationPeerInfo, bool) {
		if !peersLoaded {
			peersLoaded = true
			cachedPeers, hasPeerDir = listOnlineFederationPeers(ctx, disp)
		}
		return cachedPeers, hasPeerDir
	}
	var pinnedPeerHostKinds []string
	if transportMode != TransportExec && effectiveQC != QuotaClassZeroToken {
		foreignToLocal = isRequestForeignToLocal(localHK, liveModels, reqHostKind, rawReqModel, requestedFamily)
		if transportMode != TransportLocal && disp != nil {
			if transportMode == TransportComlink && !isAutoPeer {
				peers, _ := loadPeers()
				pinnedPeerHostKinds = lookupPeerHostKinds(peers, comlinkPeer)
			} else if effectiveRequiredHostKind == "" && foreignToLocal {
				peers, _ := loadPeers()
				if detectedHK, ok := matchForeignHostPeerKind(peers, localHK, prefHostKind, rawReqModel, requestedFamily); ok {
					effectiveRequiredHostKind = detectedHK
				} else if strictHK := strictHostKindForModel(rawReqModel); strictHK != "" && strictHK != localHK {
					effectiveRequiredHostKind = strictHK
				}
			} else if role == RoleVerifier && resolvedPlacementPolicy != PlacementPolicyLocalOnly &&
				(wasEmptyModelReq || isAutoReq) && reqProviderFamily == "" && effectiveRequiredHostKind == "" &&
				harness.NeedsCrossFamilyOffload(m.localDriverMeta(localHK), defaultWitnessStrategy) {
				peers, _ := loadPeers()
				if offloadFamily, offloadHK, ok := detectCrossFamilyVerifierOffload(peers, localHK, prefHostKind); ok &&
					!(guide.isMLInvolved() && strings.EqualFold(offloadFamily, "anthropic")) {
					requestedFamily = offloadFamily
					foreignToLocal = true
					crossFamilyOffload = true
					if offloadHK != "" {
						effectiveRequiredHostKind = offloadHK
					}
				}
			}
		}
	}
	var modelFamily, costTier string
	var modelRank int
	var spawnCascReq CascadeRequest
	var spawnDec CascadeDecision
	var hasSpawnDec bool
	localModelDeferred := false
	applyDeferredModel := func() {
		localModelDeferred = true
		modelEnum = ""
		modelLabel = ""
		bucketID = ""
		originalModel = ""
		fallbackFrom3P = false
		cascadeNote = ""
		cascadeWarn = ""
		costTier, modelRank = deriveDeferredCostTier(rawReqModel, isAutoReq, wasEmptyModelReq, role, effectiveQC, baseInferredTier, inferredReadOnly, maxRankCapPre)
		if wasEmptyModelReq {
			requestedModel = "auto:" + costTier
		} else {
			requestedModel = rawReqModel
		}
		modelFamily = requestedFamily
	}
	resolveLocal := func() error {
		// Peer discovery may have overlapped another host refresh. Recheck
		// before inferring a local tier and publishing quota information.
		liveModels = catalog.apply(liveModels)
		codexCatalog = IsCodexModelCatalog(liveModels)
		localModelDeferred = false
		requestedModel = rawReqModel
		isAuto = isAutoReq
		inferredTier = inferredTierPre
		if multiFileConc && inferredTier == "" && !inferredReadOnly {
			inferredTier = CostTierComplex
		}
		modelEnum, modelLabel, cascadeNote, cascadeWarn, bucketID, originalModel = "", "", "", "", "", ""
		fallbackFrom3P = false
		if transportMode == TransportExec {
			// Style #3 executable agents consume 0 LLM tokens and bypass LS model resolution.
			requestedModel = ""
			modelLabel = "zero-token-exec"
		} else if codexCatalog && (isAutoReq || wasEmptyModelReq) {
			isAuto = true
			var targetTier string
			if tier, ok := strings.CutPrefix(strings.ToLower(rawReqModel), "auto:"); ok {
				targetTier = NormalizeCostTier(tier)
				if CostTierRank(targetTier) == 0 {
					return fmt.Errorf("unknown Codex task tier %q", tier)
				}
			} else {
				taskTier := inferredTier
				if inferredReadOnly && taskTier == "" && !UsesVerifierReserve(effectiveQC, role) {
					taskTier = CostTierTrivial
				}
				targetTier = inferCodexTargetTier("auto", CascadeRequest{Role: role, QuotaClass: effectiveQC, CostTier: taskTier, WorkerWidth: width.workerWidth, NoWidthDowngrade: multiFileConc})
			}
			if maxRankCapPre > 0 && CostTierRank(targetTier) > maxRankCapPre {
				targetTier = CostTierFromRank(maxRankCapPre)
			}
			inferredTier = targetTier
			requestedModel = "auto:" + targetTier
		} else {
			if codexCatalog {
				inferredTier = ""
			}
			if requestedModel == "" && effectiveQC != QuotaClassZeroToken {
				descModel := ""
				if agentDesc != nil {
					descModel = strings.TrimSpace(agentDesc.Model)
				}
				isNonCriticalSpecialist := descModel != "" && (effectiveQC == QuotaClassTrivial ||
					effectiveQC == QuotaClassStandard ||
					(effectiveQC == QuotaClassWorker && InferModelCostRank("", "", descModel) <= 2))
				if isNonCriticalSpecialist {
					requestedModel = descModel
					if maxRankCapPre > 0 && !req.ExplicitModelPin {
						requestedModel = clampAutoModelToMaxRank(requestedModel, role, maxRankCapPre)
					}
				} else {
					requestedModel = "auto"
					isAuto = true
				}
			}
			if strings.HasPrefix(strings.ToLower(requestedModel), "auto:") {
				isAuto = true
				tierSpec := strings.TrimPrefix(strings.ToLower(requestedModel), "auto:")
				inferredTier = NormalizeCostTier(tierSpec)
				if mAlias := ModelForCostTier(tierSpec); mAlias != "" {
					requestedModel = mAlias
				}
			}
			if strings.EqualFold(requestedModel, "auto") {
				isAuto = true
				ltForAuto := m.latencyTracker
				if m.bucketCtrl != nil && m.bucketCtrl.Is3PUnavailable(false) {
					// When 3P quota is already inside the verifier reserve (<=40%), do not
					// bias 2:1 toward 3P via latency asymmetry.
					ltForAuto = nil
				}
				requestedModel = resolveAutoModelForTaskWithFamily(role, effectiveQC, width.workerWidth, width.verifierSlot, width.totalVerifiers, inferredTier, inferredReadOnly, multiFileConc, reqProviderFamily, ltForAuto)
				requestedModel = guide.resolveAutoMLVerifier(role, reqProviderFamily, inferredTier, requestedModel)
			}
			if isAuto && maxRankCapPre > 0 && requestedModel != "" {
				requestedModel = clampAutoModelToMaxRank(requestedModel, role, maxRankCapPre)
			}
		}
		if transportMode != TransportExec && requestedModel != "" && effectiveQC != QuotaClassZeroToken && m.ls != nil {
			if len(liveModels) > 0 {
				isFlashTrustWorker := !explicitPin && IsWorkerLikeRole(role) && !UsesVerifierReserve(effectiveQC, role) && isFlashTrustModelQuery(requestedModel, liveModels, m.bucketCtrl)
				reqFam := inferModelFamily("", "", requestedModel)
				anthropicExhausted := !pinPolicy.ForceStrictNoSpill && !req.ExplicitModelPin && m.bucketCtrl != nil && Is3PQuotaFamily(reqFam) && m.bucketCtrl.IsFamilyExhausted(reqFam)
				allowSpill := resolveSpawnAllowSpillover(spawnCascadeSpillInput{
					RequestedModel:           requestedModel,
					Role:                     role,
					EffectiveQC:              effectiveQC,
					Policy:                   pinPolicy,
					ReqExplicitModelPin:      req.ExplicitModelPin,
					IsAuto:                   isAuto,
					IsFlashTrustWorker:       isFlashTrustWorker,
					AnthropicFamilyExhausted: anthropicExhausted,
					RequireStrictCrossFamily: requireStrictCrossFamily,
					CodexCatalog:             codexCatalog,
				})
				spawnCascReq = CascadeRequest{
					Requested:                requestedModel,
					Role:                     role,
					QuotaClass:               effectiveQC,
					CostTier:                 inferredTier,
					WorkerWidth:              width.workerWidth,
					NoWidthDowngrade:         multiFileConc,
					AllowSpillover:           allowSpill,
					StrictPin:                pinPolicy.ForceStrictNoSpill,
					ExplicitConcreteModel:    explicitPin && !isAutoReq,
					RequireStrictCrossFamily: requireStrictCrossFamily,
					IsAuto:                   codexCatalog && isAuto,
					AvoidCheckpoints:         avoidCheckpoints,
					Buckets:                  m.bucketCtrl,
					ModelProfile:             driverModelProfile(m.ls),
					Congestion:               m.CongestionSnapshot(),
				}
				populateCascadePhase2Fields(&spawnCascReq, m, swarmID, inferredTierPre, spawnTaskCtx)
				dec, cErr := m.resolveSpawnCascade(liveModels, spawnCascReq, guide, isAuto && !explicitPin)
				if cErr == nil {
					spawnDec, hasSpawnDec = dec, true
				}
				if cErr != nil {
					if codexCatalog || errors.Is(cErr, ErrStrictCrossFamilyExhausted) || errors.Is(cErr, errNoGuideModel) || errors.Is(cErr, errEligibilityDenied) {
						return fmt.Errorf("resolve model %q: %w", requestedModel, cErr)
					}
					res, rErr := m.ls.ResolveModel(ctx, requestedModel)
					if rErr != nil {
						return fmt.Errorf("resolve model %q: %w", requestedModel, rErr)
					}
					modelEnum = res.Enum
					modelLabel = res.Label
					cascadeWarn = res.Warning
				} else {
					modelEnum = dec.Resolved.Enum
					modelLabel = dec.Resolved.Label
					bucketID = dec.BucketID
					cascadeWarn = dec.Warning
					if dec.FallbackFrom3P {
						originalModel = requestedModel
						fallbackFrom3P = true
					}
					if dec.Cascaded && dec.Alias != "" {
						requestedModel = dec.Alias
					}
					if dec.Note != "" {
						cascadeNote = dec.Note
					}
					if dec.FallbackFrom3P {
						noteSuffix := " (Nexum witness identity separation workers ∩ reviewers = ∅ remains strictly enforced)"
						if cascadeNote == "" {
							cascadeNote = fmt.Sprintf("3P quota exhausted -> automatic Google fallback %s (%s)%s", modelLabel, requestedModel, noteSuffix)
						} else if !strings.Contains(cascadeNote, "workers ∩ reviewers") {
							cascadeNote += noteSuffix
						}
					}
				}
			} else {
				if IsLiteCascadeQuery(requestedModel) && !pinPolicy.ForceStrictNoSpill {
					res, resolvedAlias, cNote, rErr := ResolveLiteWithCascade(ctx, m.ls, requestedModel)
					if rErr != nil {
						return fmt.Errorf("resolve model %q: %w", requestedModel, rErr)
					}
					modelEnum = res.Enum
					modelLabel = res.Label
					if cNote != "" {
						requestedModel = resolvedAlias
						cascadeNote = cNote
					}
				} else {
					res, rErr := m.ls.ResolveModel(ctx, requestedModel)
					if rErr != nil {
						return fmt.Errorf("resolve model %q: %w", requestedModel, rErr)
					}
					modelEnum = res.Enum
					modelLabel = res.Label
					cascadeWarn = res.Warning
				}
			}
		}
		if transportMode != TransportExec && effectiveQC != QuotaClassZeroToken && requestedModel != "" && modelEnum == "" {
			if enum, label, _, _, ok := CanonicalModelSpec(requestedModel); ok {
				modelEnum = enum
				if modelLabel == "" {
					modelLabel = label
				}
			}
		}
		if effectiveQC != QuotaClassZeroToken {
			candMem := &MemberRecord{
				Name:             name,
				Role:             role,
				Agent:            agentName,
				ModelEnum:        modelEnum,
				ModelLabel:       modelLabel,
				ModelRequested:   requestedModel,
				ModelFamily:      inferModelFamily(modelLabel, modelEnum, requestedModel),
				ProviderFamily:   reqProviderFamily,
				FallbackFrom3P:   fallbackFrom3P,
				ExplicitModelPin: explicitPin,
				CapabilityTags:   slices.Clone(req.CapabilityTags),
				Brief:            req.Brief,
			}
			postOpt := eligibilityOptions{
				StrictPin:  pinPolicy.ForceStrictNoSpill,
				IsFallback: fallbackFrom3P,
			}
			if hasSpawnDec && spawnDec.Cascaded {
				candMem.ModelRequested = ""
			}
			if err := checkEligibility(guide.evaluate(postOpt, candMem, modelEnum, modelLabel, requestedModel), guide.work.Role); err != nil {
				return err
			}
		}
		modelFamily = inferModelFamily(modelLabel, modelEnum, requestedModel)
		if transportMode == TransportExec {
			modelFamily = "deterministic"
		}
		if bucketID == "" && transportMode != TransportExec && m.bucketCtrl != nil && (modelEnum != "" || modelLabel != "" || requestedModel != "") {
			bucketID = m.bucketCtrl.BucketForModel(nonEmpty(modelEnum, requestedModel), modelLabel)
		}
		modelRank = InferModelCostRank(modelLabel, modelEnum, requestedModel)
		costTier = CostTierFromRank(modelRank)
		if transportMode == TransportExec || effectiveQC == QuotaClassZeroToken {
			modelRank = 1
			costTier = "trivial"
		}
		return nil
	}
	pinnedCrossHost := transportMode == TransportComlink && !isAutoPeer && isCrossHostComlinkTarget(localHK, effectiveRequiredHostKind, pinnedPeerHostKinds, foreignToLocal)
	skipPrePlacementModelRes := transportMode != TransportExec && transportMode != TransportLocal && effectiveQC != QuotaClassZeroToken && disp != nil && (foreignToLocal || pinnedCrossHost)
	if skipPrePlacementModelRes {
		applyDeferredModel()
	} else if err := resolveLocal(); err != nil {
		return nil, err
	}

	localUnderPressure := m.isLocalUnderPressure(modelFamily, bucketID, role, tracker)
	explicitTransport := strings.ToLower(strings.TrimSpace(req.Transport))
	explicitAutoPeer := strings.EqualFold(strings.TrimSpace(req.ComlinkPeer), "auto")
	hasCrossHostHint := effectiveRequiredHostKind != "" || prefHostKind != "" ||
		strings.TrimSpace(req.NodeSelector) != "" || strings.TrimSpace(req.PreferredNodeSelector) != "" ||
		crossFamilyOffload || (foreignToLocal && !hasPeerDir)
	var transportFallback bool
	var rankedRetryPeers []string
	var reservedVerifierPeer bool
	_, hasProfileSel := disp.(RemoteHostProfileSelector)
	_, hasTaskProfileSel := disp.(RemoteHostTaskProfileSelector)
	if disp != nil && !hasProfileSel && !hasTaskProfileSel && !hasCrossHostHint &&
		explicitTransport == "" && !explicitAutoPeer && transportMode == TransportAuto &&
		resolvedPlacementPolicy == PlacementPolicyAutoResource && !spawnHeavyCompute && !localUnderPressure {
		// Legacy pre-Mode-A dispatchers (AutoPeerSelector / RemoteHostPicker) offload
		// unconditionally rather than checking auto_resource; keep idle non-heavy
		// default spawns local unless explicit transport="auto" or policy/pressure triggers offload.
		transportMode = TransportLocal
		comlinkPeer = ""
	} else if (transportMode == TransportComlink && isAutoPeer) || transportMode == TransportAuto {
		policyForProfile := resolvedPlacementPolicy
		if transportMode == TransportComlink {
			policyForProfile = PlacementPolicyMeshOnly
		}
		taskKind := TaskKindLLMWorker
		preferredRole := "worker"
		if role == RoleVerifier {
			taskKind = TaskKindVerifier
			preferredRole = "verifier_farm"
		} else if spawnHeavyCompute || isBrokeredVerifyTarget {
			taskKind = TaskKindBuildTest
		}
		routingBucketID := bucketID
		if !localModelDeferred && m.bucketCtrl != nil && (modelEnum != "" || modelLabel != "" || requestedModel != "") {
			routingBucketID = m.bucketCtrl.CanonicalBucketForModel(nonEmpty(modelEnum, requestedModel), modelLabel)
		}
		routingFamily := nonEmpty(reqProviderFamily, modelFamily)
		// Batch, pool, and verifier spawns select hosts within milliseconds (or across
		// sequential solo verifier calls), long before the next capacity heartbeat.
		// Reserve a virtual slot per member on every auto-routed spawn, enable
		// SpreadBatch for batches and verifiers (while keeping solo workers sticky),
		// and pass soft per-peer anti-affinity counts for verifiers so witness pairs
		// spread across distinct hosts without failing closed when only one exists.
		profileReq := RemoteHostProfileRequest{
			SwarmID:               swarmID,
			TaskName:              strings.TrimSpace(req.TaskName),
			TaskPrefix:            strings.TrimSpace(req.TaskPrefix),
			TaskKind:              taskKind,
			HeavyCompute:          spawnHeavyCompute,
			ExplicitLightOverride: explicitLightOverride,
			PlacementPolicy:       policyForProfile,
			PreferredRole:         preferredRole,
			PreferredHostKind:     prefHostKind,
			RequiredHostKind:      effectiveRequiredHostKind,
			ModelFamily:           routingFamily,
			ModelBucket:           routingBucketID,
			LocalUnderPressure:    localUnderPressure,
			SpreadBatch:           batch != nil || role == RoleVerifier,
			ReserveSlotKey:        spawnSlotReservationKey(swarmID, name),
			NodeSelector:          strings.TrimSpace(req.NodeSelector),
			PreferredNodeSelector: strings.TrimSpace(req.PreferredNodeSelector),
			Tolerations:           strings.TrimSpace(req.Tolerations),
		}
		var sel RemoteHostProfileSelection
		var selErr error
		if role == RoleVerifier {
			localAllowed := transportMode != TransportComlink && policyForProfile != PlacementPolicyMeshOnly
			sel, selErr, reservedVerifierPeer = m.selectVerifierHostWithReservation(ctx, ls, disp, name, profileReq, explicitLightOverride, localAllowed)
			if reservedVerifierPeer {
				defer ls.releaseInFlightVerifierPeer(name)
			}
		} else {
			sel, selErr = m.selectSpawnHostForProfile(disp, profileReq, explicitLightOverride)
		}
		if selErr != nil {
			if ctx != nil && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if transportMode == TransportComlink {
				return nil, fmt.Errorf("comlink_peer is required or no verified v2 comlink peer is available for auto-routing when transport=comlink: %w", selErr)
			}
			if policyForProfile == PlacementPolicyMeshOnly {
				return nil, fmt.Errorf("placement_policy=mesh_only failed closed for @%s: %w", name, selErr)
			}
			if errMsg := selErr.Error(); profileReq.NodeSelector != "" ||
				strings.Contains(errMsg, "untolerated_taint") ||
				strings.Contains(errMsg, "node_selector_mismatch") ||
				strings.Contains(errMsg, "invalid_node_placement") {
				return nil, fmt.Errorf("node placement failed closed for @%s: %w", name, selErr)
			}
			// Fail-closed fallback to local scheduling when transport="auto" finds 0 qualifying remote peers.
			transportMode = TransportLocal
			transportFallback = true
			comlinkPeer = ""
		} else if !sel.Local && strings.TrimSpace(sel.Peer) != "" {
			transportMode = TransportComlink
			comlinkPeer = strings.TrimSpace(sel.Peer)
			if candidates := remoteCandidatePeers(comlinkPeer, sel); len(candidates) > 1 {
				rankedRetryPeers = candidates[1:]
			}
		} else if transportMode == TransportComlink {
			return nil, errors.New("comlink_peer is required or no verified v2 comlink peer is available for auto-routing when transport=comlink")
		} else if policyForProfile == PlacementPolicyMeshOnly {
			return nil, fmt.Errorf("placement_policy=mesh_only failed closed for @%s: no eligible remote peers", name)
		} else {
			transportMode = TransportLocal
			if strings.Contains(sel.Reason, "fallback_local") {
				transportFallback = true
			}
			comlinkPeer = ""
		}
	}
	var targetPeerHostKinds []string
	if transportMode == TransportComlink && effectiveQC != QuotaClassZeroToken {
		if len(pinnedPeerHostKinds) > 0 && !isAutoPeer {
			targetPeerHostKinds = pinnedPeerHostKinds
		} else if disp != nil {
			peers, _ := loadPeers()
			targetPeerHostKinds = lookupPeerHostKinds(peers, comlinkPeer)
		}
		if isCrossHostComlinkTarget(localHK, effectiveRequiredHostKind, targetPeerHostKinds, foreignToLocal) {
			applyDeferredModel()
		} else if localModelDeferred {
			if err := resolveLocal(); err != nil {
				return nil, err
			}
		}
	} else if transportMode == TransportLocal {
		if reqHostKind != "" && localHK != "" && reqHostKind != localHK && explicitTransport != TransportLocal {
			return nil, fmt.Errorf("required host_kind %q does not match local host %q and no eligible remote peer is available", reqHostKind, localHK)
		}
		if localModelDeferred {
			if err := resolveLocal(); err != nil {
				return nil, err
			}
		}
	}
	memberHostKind := resolveMemberHostKind(transportMode, localHK, effectiveRequiredHostKind, prefHostKind, targetPeerHostKinds)
	providerFamily := resolveMemberProviderFamily(transportMode, effectiveQC, reqProviderFamily, modelFamily)

	var forkConvID string
	var forkRootConvID string
	var forkStep int32
	if hoistedFork != nil {
		if hoistedFork.workspaceMode == WorkspaceWorktree || hoistedFork.workspaceMode == WorkspaceCoW || wsMode == WorkspaceWorktree || wsMode == WorkspaceCoW {
			return nil, fmt.Errorf("fork_from %q (workspace=%s) cannot fork into different worktree/cow workspace (workspace=%s)", req.ForkFrom, hoistedFork.workspaceMode, wsMode)
		}
		forkConvID = hoistedFork.convID
		forkRootConvID = strings.TrimSpace(hoistedFork.rootConvID)
		if forkRootConvID == "" {
			forkRootConvID = forkConvID
		}
		forkStep = hoistedFork.stepIndex
	} else if strings.TrimSpace(req.ForkFrom) != "" {
		if transportMode == TransportComlink {
			if comlinkForkMissing {
				return nil, fmt.Errorf("fork_from member %q not found", req.ForkFrom)
			}
			forkConvID = comlinkForkConvID
			forkRootConvID = comlinkForkRootID
		} else {
			ft, fErr := m.resolveForkTarget(ctx, ls, req.ForkFrom, wsMode, role)
			if fErr != nil {
				return nil, fErr
			}
			if ft != nil {
				forkConvID = ft.convID
				forkRootConvID = strings.TrimSpace(ft.rootConvID)
				if forkRootConvID == "" {
					forkRootConvID = forkConvID
				}
				forkStep = ft.stepIndex
			}
		}
	}

	maxRankCap := maxRankCapPre
	blockedFork := false
	if IsWorkerLikeRole(role) && (forkConvID != "" || forkRootConvID != "") {
		ls.mu.RLock()
		blockedFork = (forkConvID != "" && ls.isBlockedAncestorWitnessLocked(forkConvID, "")) ||
			(forkRootConvID != "" && ls.isBlockedAncestorWitnessLocked(forkRootConvID, ""))
		ls.mu.RUnlock()
	}
	if !codexCatalog && rawReqModel == "" && maxRankCap > 0 && modelRank > maxRankCap {
		modelRank = maxRankCap
		costTier = CostTierFromRank(modelRank)
	}
	if err := checkModelRankCap(modelRank, maxRankCap); err != nil {
		return nil, err
	}
	if blockedFork {
		return nil, fmt.Errorf("cross-tree witness independence violation: cannot fork ancestor witness %q as %s", forkConvID, role)
	}

	// Atomically reserve 1 unique tree-member slot BEFORE worktree / StartCascade / RegisterRemoteMember.
	// Deferred Release() rolls back pendingSlots on every error exit!
	slotRes, slotErr := tracker.reserveTreeMemberSlots(1)
	if slotErr != nil {
		return nil, slotErr
	}
	defer slotRes.Release()

	if (wsMode == WorkspaceWorktree || wsMode == WorkspaceCoW) && len(baseWS) == 0 {
		return nil, fmt.Errorf("workspace=%s requires an active git workspace on the swarm", wsMode)
	}

	_, pub, err := ls.vault.EnsureIdentity(name)
	if err != nil {
		return nil, fmt.Errorf("create identity for @%s: %w", name, err)
	}
	if IsWorkerLikeRole(role) && (depth > 0 || parentSwarmID != "") {
		ls.mu.RLock()
		blockedPub := ls.isBlockedAncestorWitnessLocked("", pub.ID())
		ls.mu.RUnlock()
		if blockedPub {
			return nil, fmt.Errorf("cross-tree witness independence violation: public_id %s is an ancestor witness", pub.ID())
		}
	}

	var convID, comlinkCallID string
	var regDisp FederationDispatcher
	var regRemoteMem *MemberRecord
	var enrolledCommitted bool
	defer func() {
		if !enrolledCommitted && regDisp != nil && regRemoteMem != nil {
			cCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = regDisp.CloseRemoteMember(cCtx, swarmID, regRemoteMem)
			cancel()
		}
	}()
	if transportMode == TransportComlink {
		convID = "comlink:" + swarmID + ":" + name
		if disp := m.getFederationDispatcher(); disp != nil {
			candidates := append([]string{comlinkPeer}, rankedRetryPeers...)
			var rerr error
			for idx, candPeer := range candidates {
				if idx > 0 {
					if ctx != nil && ctx.Err() != nil {
						rerr = ctx.Err()
						break
					}
					log.Printf("[swarm] remote registration failed for @%s on peer %q (%v); retrying ranked peer %q", name, comlinkPeer, rerr, candPeer)
					comlinkPeer = candPeer
					if reservedVerifierPeer {
						ls.setInFlightVerifierPeer(name, comlinkPeer)
					}
					if effectiveQC != QuotaClassZeroToken {
						peers, _ := loadPeers()
						targetPeerHostKinds = lookupPeerHostKinds(peers, comlinkPeer)
						if isCrossHostComlinkTarget(localHK, effectiveRequiredHostKind, targetPeerHostKinds, foreignToLocal) {
							applyDeferredModel()
						} else if localModelDeferred {
							if err := resolveLocal(); err != nil {
								return nil, err
							}
						}
						if !codexCatalog && rawReqModel == "" && maxRankCap > 0 && modelRank > maxRankCap {
							modelRank = maxRankCap
							costTier = CostTierFromRank(modelRank)
						}
						if err := checkModelRankCap(modelRank, maxRankCap); err != nil {
							return nil, err
						}
					}
					memberHostKind = resolveMemberHostKind(transportMode, localHK, effectiveRequiredHostKind, prefHostKind, targetPeerHostKinds)
					providerFamily = resolveMemberProviderFamily(transportMode, effectiveQC, reqProviderFamily, modelFamily)
				}
				remoteRec := &MemberRecord{
					Name: name, Role: role, ConversationID: convID, PublicID: pub.ID(),
					Transport: TransportComlink, ActualTransport: TransportComlink,
					HostKind: memberHostKind, PreferredHostKind: prefHostKind, ComlinkPeer: comlinkPeer,
					ModelRequested: requestedModel, ModelEnum: modelEnum, ModelLabel: modelLabel,
					ModelFamily: modelFamily, ProviderFamily: providerFamily, CostTier: costTier, Brief: req.Brief,
				}
				if err := guide.preCheckDisclosure(remoteRec, effectiveQC, TransportComlink, providerFamily, requestedModel, modelEnum, modelLabel, comlinkPeer, localModelDeferred, pinPolicy.ForceStrictNoSpill); err != nil {
					return nil, err
				}
				var cid string
				cid, rerr = disp.RegisterRemoteMember(ctx, swarmID, remoteRec)
				if rerr == nil {
					comlinkCallID = cid
					remoteRec.ComlinkCallID = cid
					regDisp, regRemoteMem = disp, remoteRec
					break
				}
			}
			if rerr != nil {
				if ctx != nil && ctx.Err() != nil {
					return nil, ctx.Err()
				}
				if wasAutoTransport && resolvedPlacementPolicy != PlacementPolicyMeshOnly && !(reqHostKind != "" && localHK != "" && reqHostKind != localHK) {
					log.Printf("[swarm] transport=auto remote registration failed for @%s on peer %q (%v); falling back to local scheduling", name, comlinkPeer, rerr)
					transportMode = TransportLocal
					transportFallback = true
					comlinkPeer = ""
					comlinkCallID = ""
					convID = ""
					if reservedVerifierPeer {
						ls.setInFlightVerifierPeer(name, "local")
					}
					if localModelDeferred {
						if err := resolveLocal(); err != nil {
							return nil, err
						}
						if !codexCatalog && rawReqModel == "" && maxRankCap > 0 && modelRank > maxRankCap {
							modelRank = maxRankCap
							costTier = CostTierFromRank(modelRank)
						}
						if err := checkModelRankCap(modelRank, maxRankCap); err != nil {
							return nil, err
						}
					}
					memberHostKind = resolveMemberHostKind(transportMode, localHK, reqHostKind, prefHostKind, nil)
					providerFamily = resolveMemberProviderFamily(transportMode, effectiveQC, reqProviderFamily, modelFamily)
					if hoistedFork == nil && strings.TrimSpace(req.ForkFrom) != "" {
						ft, fErr := m.resolveForkTarget(ctx, ls, req.ForkFrom, wsMode, role)
						if fErr != nil {
							return nil, fErr
						}
						if ft != nil {
							forkConvID = ft.convID
							forkRootConvID = strings.TrimSpace(ft.rootConvID)
							if forkRootConvID == "" {
								forkRootConvID = forkConvID
							}
							forkStep = ft.stepIndex
						}
					}
				} else {
					return nil, fmt.Errorf("connect federated comlink peer %q for @%s: %w", comlinkPeer, name, rerr)
				}
			}
		}
	}

	// Remote Comlink workers unpack isolated detached worktrees on the remote peer via CodeSync,
	// so skip creating an unused local git worktree (and branch) on the mother host.
	wsMode, wtInfo, workerWS, cleanupWS, err := m.prepareMemberCoWOrWorktree(ctx, ls, swarmID, name, role, req, wsMode, baseWS, transportMode)
	if err != nil {
		return nil, err
	}

	if transportMode == TransportExec {
		convID = activeconv.ExecConvID(swarmID, name)
	}
	if transportMode != TransportComlink && transportMode != TransportExec {
		if m.ls != nil {
			localCand := &MemberRecord{
				Name: name, Role: role, Agent: agentName,
				Transport: transportMode, ActualTransport: transportMode,
				ProviderFamily: providerFamily, ModelFamily: modelFamily,
				ModelRequested: requestedModel, ModelEnum: modelEnum, ModelLabel: modelLabel,
				Brief: req.Brief,
			}
			if err := guide.preCheckDisclosure(localCand, effectiveQC, transportMode, providerFamily, requestedModel, modelEnum, modelLabel, "", localModelDeferred, pinPolicy.ForceStrictNoSpill); err != nil {
				cleanupWS()
				return nil, err
			}
			convID, err = m.executionHost().StartCascade(ctx, lsclient.StartCascadeParams{
				AgentName:      agentName,
				RequestedModel: modelEnum,
				WorkspaceURIs:  workerWS,
				Tags:           []string{"nectere", "nexum-swarm:" + swarmID, "member:" + name},
				ForkFromID:     forkConvID,
				ForkStepIndex:  forkStep,
				Title:          fmt.Sprintf("[Nectere @%s] %s", name, truncateText(swarmTitle, 42)),
			})
			if err != nil {
				if lsclient.IsRateLimitErr(err) {
					m.recordBucket429(bucketID, modelFamily)
				}
				cleanupWS()
				return nil, fmt.Errorf("start conversation for @%s: %w", name, err)
			}
			// A brand-new un-forked StartCascade conversation is proven to start at
			// zero prior calls/tokens before its first turn; record the fresh-zero
			// proof in usageSegmentRegistry instead of seeding UsageTracker so
			// SampleQuotaBurnAttribution still treats unpolled executing workers as
			// missing_usage_counters rather than covered zero-burn.
			if forkConvID == "" && convID != "" {
				m.markFreshUnforkedConversation(convID)
			}
		} else {
			convID = "offline-" + swarmID + "-" + name
		}
	}
	if IsWorkerLikeRole(role) {
		ls.mu.RLock()
		blockedConv := ls.isBlockedAncestorWitnessLocked(convID, pub.ID())
		ls.mu.RUnlock()
		if blockedConv {
			if transportMode != TransportExec && transportMode != TransportComlink && m.ls != nil && convID != "" {
				cCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = m.executionHost().CancelCascadeInvocation(cCtx, convID, true)
				cancel()
			}
			cleanupWS()
			return nil, fmt.Errorf("cross-tree witness independence violation: conversation %q is an ancestor witness and cannot spawn as %s", convID, role)
		}
	}

	now := time.Now().UTC()
	initState := MemberStateWorking
	waitingExplicit := false
	kickoffDelivered := true
	if shouldStartParked {
		initState = MemberStateWaiting
		waitingExplicit = true
		kickoffDelivered = false
	}
	mergedCapTags := normalizeCapabilityTags(req.CapabilityTags)
	if agentDesc != nil && len(agentDesc.CapabilityTags) > 0 {
		mergedCapTags = normalizeCapabilityTags(append(slices.Clone(agentDesc.CapabilityTags), mergedCapTags...))
	}
	effectiveMemberAnnealMode := reqAnnealMode
	if effectiveMemberAnnealMode == "" {
		effectiveMemberAnnealMode = swarmAnnealMode
	}
	initialModel := ""
	if transportMode != TransportExec && effectiveQC != QuotaClassZeroToken {
		initialModel = nonEmpty(requestedModel, nonEmpty(modelEnum, modelLabel))
	} else {
		// Exec and zero-token members have no model placement to explain.
		pinDecision = model.PinDecision{}
	}
	codexMember := memberHostKind == harness.HostCodex || (memberHostKind == "" && codexCatalog)
	rec := &MemberRecord{
		Name:              name,
		Role:              role,
		Agent:             agentName,
		QuotaClass:        effectiveQC,
		Permissions:       normPerms,
		CapabilityTags:    mergedCapTags,
		ConversationID:    convID,
		ForkSourceConvID:  forkConvID,
		ForkRootConvID:    forkRootConvID,
		PublicID:          pub.ID(),
		ModelRequested:    requestedModel,
		PinDecision:       pinDecision,
		ModelEnum:         modelEnum,
		ModelLabel:        modelLabel,
		ModelFamily:       modelFamily,
		ProviderFamily:    providerFamily,
		CostTier:          costTier,
		BucketID:          bucketID,
		OriginalModel:     originalModel,
		FallbackFrom3P:    fallbackFrom3P,
		AllowSpillover:    pinPolicy.persistedAllowSpillover(codexMember),
		AnnealingMode:     effectiveMemberAnnealMode,
		InitialModel:      initialModel,
		ExplicitModelPin:  explicitPin,
		Transport:         transportMode,
		ActualTransport:   transportMode,
		TransportFallback: transportFallback,
		HostKind:          memberHostKind,
		PreferredHostKind: prefHostKind,
		ComlinkPeer:       comlinkPeer,
		ComlinkCallID:     comlinkCallID,
		PermissionPolicy:  policy,
		WorkspaceMode:     wsMode,
		Worktree:          wtInfo,
		State:             initState,
		WakeMode:          WakeModeMentions,
		WaitingExplicit:   waitingExplicit,
		StartParked:       shouldStartParked,
		KickoffDelivered:  kickoffDelivered,
		Brief:             req.Brief,
		TaskPrefix:        sanitizeName(req.TaskPrefix),
		Subscriptions:     defaultMemberSubscriptions(req.Subscriptions...),
		CreatedAt:         now,
		LastActiveAt:      now,
	}

	spawnPrefix := fmt.Sprintf("@%s (%s, model=%s, workspace=%s", name, role, nonEmpty(modelLabel, "agent default"), wsMode)
	if transportMode == TransportComlink {
		spawnPrefix += ", transport=comlink"
	} else if transportMode == TransportExec {
		spawnPrefix += ", transport=exec"
	}
	if shouldStartParked {
		spawnPrefix += ", start_parked=true"
	}
	spawnText := truncateText(fmt.Sprintf("%s) -- %s", spawnPrefix, req.Brief), maxSpawnBoardTextLen)

	if preCommitGate != nil {
		select {
		case <-preCommitGate:
		case <-ctx.Done():
			cleanupWS()
			if transportMode != TransportExec && transportMode != TransportComlink && m.ls != nil && convID != "" {
				cCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = m.executionHost().CancelCascadeInvocation(cCtx, convID, true)
				cancel()
			}
			return nil, ctx.Err()
		}
	}

	var claimedNote, claimedGuide string
	var claimWakes []wakeRequest
	workDir := ""
	if len(workerWS) > 0 {
		workDir = workerWS[0]
	}
	process, launchErr := m.prepareExecutable(ctx, swarmID, rec, agentDesc, workDir)
	if launchErr != nil {
		cleanupWS()
		return nil, launchErr
	}
	var execReady bool
	if process != nil {
		defer func() {
			if !execReady {
				process.Stop()
			}
		}()
	}
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.Lock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		st := ""
		if ls.aggregate.Hydrated() {
			st = ls.aggregate.Status()
		}
		ls.mu.Unlock()
		cleanupWS()
		if transportMode != TransportExec && transportMode != TransportComlink && m.ls != nil && convID != "" {
			cCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = m.executionHost().CancelCascadeInvocation(cCtx, convID, true)
			cancel()
		}
		return nil, fmt.Errorf("swarm %q is no longer active (status=%s)", ls.swarmID, st)
	}
	if existing, dup := ls.aggregate.LookupMember(name); ls.aggregate.EnrollmentReserved(name) || (dup && existing.State != MemberStateKilled) {
		ls.mu.Unlock()
		cleanupWS()
		if transportMode != TransportExec && transportMode != TransportComlink && m.ls != nil && convID != "" {
			cCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = m.executionHost().CancelCascadeInvocation(cCtx, convID, true)
			cancel()
		}
		return nil, fmt.Errorf("member @%s already exists in swarm %s", name, ls.aggregate.SwarmID())
	}
	if err := ls.checkFinalEnrollmentEligibilityLocked(guide, req, rec, effectiveQC, transportMode, role, localModelDeferred, pinPolicy.ForceStrictNoSpill); err != nil {
		ls.mu.Unlock()
		cleanupWS()
		if transportMode != TransportExec && transportMode != TransportComlink && m.ls != nil && convID != "" {
			cCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = m.executionHost().CancelCascadeInvocation(cCtx, convID, true)
			cancel()
		}
		return nil, err
	}
	needsHTTPMCPExecAuth := transportMode != TransportComlink && transportMode != TransportExec && driverNeedsHTTPMCPExecAuth(m.ls) && convID != "" && !activeconv.IsSyntheticConvID(convID)
	if transportMode == TransportExec || needsHTTPMCPExecAuth {
		// Issuer rotation changes authority immediately, so mint only after the
		// final enrollment checks, while the same lock protects publication.
		// This is local cryptography; no host or worktree I/O occurs under ls.mu.
		// For HTTP-MCP non-Antigravity LLM members (e.g. Cursor), MemberRecord.ConversationID
		// is committed and flushed before the driver kicks off via Continue/SendUserCascadeMessage.
		var previousGeneration uint64
		previous := ls.aggregate.Member(name)
		if previous != nil {
			previousGeneration = previous.ExecTokenGeneration
		}
		wsRoot := ""
		if wtInfo != nil {
			wsRoot = wtInfo.Path
		} else if len(workerWS) > 0 {
			wsRoot = strings.TrimPrefix(workerWS[0], "file://")
		}
		var ttl time.Duration
		if req.ExecTokenTTLSeconds > 0 {
			ttl = time.Duration(req.ExecTokenTTLSeconds) * time.Second
		}
		_, claims, mintErr := m.mintExecAuthForMember(swarmID, name, role, pub.ID(), convID, wsRoot, ttl, previousGeneration, previous != nil)
		if mintErr != nil {
			ls.mu.Unlock()
			cleanupWS()
			if transportMode != TransportExec && transportMode != TransportComlink && m.ls != nil && convID != "" {
				cCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = m.executionHost().CancelCascadeInvocation(cCtx, convID, true)
				cancel()
			}
			if needsHTTPMCPExecAuth {
				return nil, fmt.Errorf("mint HTTP-MCP exec auth token for @%s: %w", name, mintErr)
			}
			return nil, fmt.Errorf("mint Style #3 exec auth token for @%s: %w", name, mintErr)
		}
		exp := time.Unix(claims.ExpiresAt, 0).UTC()
		rec.ExecTokenID = claims.TokenID
		rec.ExecTokenExpiresAt = &exp
		rec.ExecTokenGeneration = claims.Generation
	}
	// Initialize read cursors to current BoardSeq right before emitting the spawn commitment card
	// so late-spawned members skip stale prior entries on their first unread_only board read.
	enrolled, enrollErr := ls.aggregate.EnrollMember(rec, now)
	if enrollErr != nil {
		if transportMode == TransportExec || needsHTTPMCPExecAuth {
			m.revokeExecMember(swarmID, name)
		}
		ls.mu.Unlock()
		return nil, enrollErr
	}
	rec = enrolled
	enrolledCommitted = true
	ls.recordMemberEligibilityLocked(rec)
	entry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindChat,
		Action:   "member_spawned",
		Author:   caller,
		Mentions: []string{name},
		TaskName: req.TaskName,
		Text:     spawnText,
		Meta: map[string]string{
			"role":            role,
			"public_id":       shortStr(pub.ID(), 16),
			"conversation_id": convID,
			"start_parked":    fmt.Sprintf("%t", shouldStartParked),
		},
	})
	lastSeq := entry.Seq
	if cascadeNote != "" || cascadeWarn != "" {
		noteText := cascadeNote
		if noteText == "" {
			noteText = cascadeWarn
		} else if cascadeWarn != "" && !strings.Contains(noteText, cascadeWarn) {
			noteText = noteText + "; " + cascadeWarn
		}
		cascMeta := map[string]string{
			"to_alias": requestedModel,
			"to_model": modelLabel,
			"to_enum":  modelEnum,
		}
		if bucketID != "" {
			cascMeta["bucket_id"] = bucketID
		}
		if fallbackFrom3P {
			cascMeta["fallback_from_3p"] = "true"
			cascMeta["original_model"] = originalModel
		}
		if cascadeWarn != "" {
			cascMeta["warning"] = cascadeWarn
		}
		cascEntry, _ := m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "model_cascaded",
			Author:   RoleCoordinator,
			Mentions: []string{name},
			TaskName: req.TaskName,
			Text:     fmt.Sprintf("@%s %s", name, noteText),
			Meta:     cascMeta,
		})
		lastSeq = cascEntry.Seq
	}
	if shouldStartParked {
		if err := ls.aggregate.ParkEnrollmentCursors(lifecycle.ObserveEnrollment(rec), lastSeq); err != nil {
			ls.mu.Unlock()
			return nil, err
		}
	}
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkMember(name)

	if strings.TrimSpace(req.TaskName) != "" {
		claimReq := ClaimTaskRequest{
			SwarmID:         swarmID,
			CallerConvID:    req.CallerConvID,
			TaskName:        req.TaskName,
			Assignee:        name,
			Witness:         req.Witness,
			Witnesses:       req.Witnesses,
			WitnessStrategy: req.WitnessStrategy,
			WitnessCount:    req.WitnessCount,
			SuppressWake:    true,
		}
		if b, _ := m.taperBackendLocked(ls); m.dynamicModel != nil && b.Available() &&
			isTaperEnabledMode(m.dynamicModel.effectivePolicyLocked(ls).Mode) &&
			!isMemberProtectedFromStartTaper(rec) && !isMemberHardPinnedFromTaper(rec) {
			enrolledObs := lifecycle.ObserveEnrollment(rec)
			ls.mu.Unlock()
			m.dynamicModel.prepareClaimTask(ls, caller, claimReq)
			m.refreshChildEligibilitySnapshot(ls)
			ls.mu.Lock()
			swarmInactive := !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive
			st := ""
			var curMem *MemberRecord
			if swarmInactive {
				if ls.aggregate.Hydrated() {
					st = ls.aggregate.Status()
				}
			} else {
				curMem = ls.aggregate.Member(name)
			}
			if swarmInactive || !enrolledObs.Matches(curMem) || curMem.State == MemberStateKilled {
				eff := ls.takePostUnlockEffectsLocked()
				ls.mu.Unlock()
				m.runPostUnlockEffects(eff)
				if swarmInactive {
					return nil, fmt.Errorf("swarm %q is no longer active (status=%s)", ls.swarmID, st)
				}
				return nil, fmt.Errorf("member @%s enrollment changed before task claim", name)
			}
			curDeferred := localModelDeferred && strings.TrimSpace(curMem.ModelEnum) == "" && strings.TrimSpace(curMem.ModelLabel) == ""
			if err := ls.checkFinalEnrollmentEligibilityLocked(guide, req, curMem, effectiveQC, transportMode, role, curDeferred, pinPolicy.ForceStrictNoSpill); err != nil {
				eff := ls.takePostUnlockEffectsLocked()
				coordConvForCleanup := ls.aggregate.CoordinatorConvID()
				createdAt := curMem.CreatedAt
				ls.mu.Unlock()
				m.runPostUnlockEffects(eff)
				_, cleanupErr := m.killMemberEnrollment(ctx, swarmID, coordConvForCleanup, name, false, createdAt)
				return nil, errors.Join(err, cleanupErr)
			}
		}
		taskRec, wk, claimErr := m.claimTaskLocked(ls, caller, claimReq, true, "", 0, false)
		if wk != nil {
			claimWakes = append(claimWakes, *wk)
		}
		if claimErr != nil {
			claimedNote = fmt.Sprintf("\nNote: automatic claim of task %q deferred (%v).", req.TaskName, claimErr)
		} else {
			claimedGuide = taskRec.ModelGuide.Prompt()
			if guide.isProtected() && !taskRec.ModelGuide.Allowed {
				claimedGuide = ""
				claimedNote = fmt.Sprintf("\nNote: automatic claim of task %q held by model guide eligibility (%s).", req.TaskName, taskRec.ModelGuide.Reason)
			} else {
				claimedNote = fmt.Sprintf("\nAssigned Nexum TaskLease: task=%q generation=%d protocol=%s (witness=@%s).\nTask Purpose: %s\nAcceptance Criteria: %s",
					taskRec.Name, taskRec.Generation, shortStr(taskRec.ProtocolID, 12), strings.Join(taskRec.RequiredWitnesses, ",@"),
					taskRec.Purpose, taskRec.AcceptanceCriteria)
				if len(taskRec.OwnedPaths) > 0 {
					claimedNote += fmt.Sprintf("\nOwned Paths (exclusive shared-filesystem lease): %s", strings.Join(taskRec.OwnedPaths, ", "))
				}
				if len(taskRec.ContextRefs) > 0 {
					if curTask := ls.aggregate.Task(taskRec.Name); curTask != nil {
						if ctxNote := ls.formatContextRefsSnippetLocked(curTask); ctxNote != "" {
							claimedNote += "\n" + ctxNote
						}
					}
				}
			}
		}
	}
	eff := ls.takePostUnlockEffectsLocked()
	if !deferPersist {
		_ = ls.flushDirtyLocked()
	} else {
		if ls.dirtySet.All || len(ls.dirtySet.Tasks) > 0 || len(ls.dirtySet.DeletedTasks) > 0 || len(ls.dirtySet.Accords) > 0 || len(ls.dirtySet.DeletedAccords) > 0 {
			ls.taskMutationSeq.Add(1)
		}
		ls.refreshLightViewLocked()
		ls.dirty.Store(true)
	}
	var execInitEnv activeconv.ExecAuthEnvelope
	var hasExecEnv bool
	if process != nil {
		execInitEnv, hasExecEnv = m.ExecAuthEnvelope(swarmID, name)
	}
	coordinatorConvIDForExec := ls.aggregate.CoordinatorConvID()
	cp := ls.aggregate.Member(name)
	var spawnRouteSnap RouteDecisionSnapshot
	if m.resolveTelemetryStore() != nil && cp != nil {
		spawnRouteSnap = m.captureSpawnRouteSnapshotLocked(ls, req, cp, guide, spawnCascReq, spawnDec, hasSpawnDec, liveModels, inferredTierPre, costTier, inferredReadOnly, multiFileConc, width.workerWidth, explicitPin && !cp.AllowSpillover)
	}
	var kickOpt eligibilityOptions
	var kickTask *TaskRecord
	if effectiveQC != QuotaClassZeroToken {
		if taskKey := sanitizeName(req.TaskName); taskKey != "" {
			if liveTask := ls.aggregate.Task(taskKey); liveTask != nil {
				kickTask = cloneTask(liveTask)
				kickOpt = ls.eligibilityOptionsForTaskLocked(cp, liveTask, spawnRequestWitnesses(req)...)
			} else {
				kickOpt = ls.eligibilityOptionsForTaskLocked(cp, nil)
			}
		} else {
			kickOpt = ls.eligibilityOptionsForTaskLocked(cp, nil)
		}
		kickOpt.Hints = append(kickOpt.Hints, req.Brief, req.Agent)
		kickOpt.Hints = append(kickOpt.Hints, req.ScopedPaths...)
		kickOpt.StrictPin = pinPolicy.ForceStrictNoSpill
		kickOpt.IsFallback = cp != nil && cp.FallbackFrom3P
	}
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if spawnRouteSnap.EntryPoint != "" {
		m.RecordRouteDecisionSnapshot(spawnRouteSnap)
	}

	slotRes.Commit(swarmID, convID)
	if wtInfo != nil {
		m.registerWorktreeWorkspace(swarmID, wtInfo)
	}
	if role == RoleVerifier && tracker != nil {
		tracker.UpsertPoolVerifier(swarmID, poolVerifierInfo{
			Name:             name,
			ConvID:           convID,
			ForkSourceConvID: forkConvID,
			ForkRootConvID:   forkRootConvID,
			PublicID:         pub.ID(),
			ModelEnum:        modelEnum,
			ModelLabel:       modelLabel,
			ModelRequested:   requestedModel,
			ModelFamily:      modelFamily,
			CostTier:         costTier,
			Transport:        transportMode,
			ComlinkPeer:      comlinkPeer,
			ComlinkCallID:    comlinkCallID,
		})
	}

	m.addConvMembership(convID, ConvMembership{
		SwarmID:        swarmID,
		MemberName:     name,
		Role:           role,
		Depth:          depth,
		ParentSwarmID:  parentSwarmID,
		ParentTaskName: parentTaskName,
	})
	if err := m.maybeInitSwarmAuthorityCluster(swarmID); err != nil {
		log.Printf("[swarm] SpawnMember authority cluster check (swarm=%s member=%s): %v", swarmID, name, err)
	}
	if !deferPersist {
		m.syncActiveConvsIndex()
		for _, wk := range claimWakes {
			m.waker.ScheduleEvent(wk)
		}
	}

	if transportMode != TransportComlink && transportMode != TransportExec && m.ls != nil && !shouldStartParked {
		wsNote := "Shared workspace (inherit)."
		if wtInfo != nil {
			wsNote = fmt.Sprintf("Isolated git worktree at `%s` on branch `%s` (base `%s`). Commit your edits to this branch.",
				wtInfo.Path, wtInfo.Branch, shortStr(wtInfo.BaseCommit, 10))
		}
		kickoffTpl := ""
		if agentDesc != nil {
			kickoffTpl = agentDesc.KickoffTemplate
		}
		kickoff := formatRoleKickoffWithTemplate(name, role, swarmTitle, swarmID, swarmGoal, wsNote, claimedNote, entry.Seq, caller, req.Brief, kickoffTpl)
		kickoffModelEnum := modelEnum
		kickoffModelLabel := modelLabel
		kickoffRequestedModel := requestedModel
		if cp != nil {
			kickoffModelEnum = cp.ModelEnum
			kickoffModelLabel = cp.ModelLabel
			kickoffRequestedModel = cp.ModelRequested
		}
		if effectiveQC != QuotaClassZeroToken {
			kickMem := cp
			if kickMem != nil && hasSpawnDec && spawnDec.Cascaded {
				cpCopy := cloneMember(kickMem)
				cpCopy.ModelRequested = ""
				kickMem = cpCopy
				kickoffRequestedModel = ""
			}
			var kickDec modelguide.EligibilityDecision
			if role == RoleVerifier && kickTask != nil {
				kickDec = reviewEligibility(kickMem, kickTask, kickOpt)
			} else {
				kickDec = evaluateEligibilityDecision(guide.work, kickMem, kickTask, kickOpt, kickoffModelEnum, kickoffModelLabel, kickoffRequestedModel)
			}
			if !kickDec.Allowed {
				eligErr := checkEligibility(kickDec, guide.work.Role)
				if cp != nil {
					_, cleanupErr := m.killMemberEnrollment(ctx, swarmID, coordinatorConvIDForExec, name, false, cp.CreatedAt)
					return nil, errors.Join(eligErr, cleanupErr)
				}
				return nil, eligErr
			}
			if claimedGuide == "" {
				claimedGuide = eligibilityDecisionToAdvice(kickDec, guide.work, kickDec.Advice.Model).Prompt()
			}
		} else if claimedGuide == "" {
			claimedGuide = modelGuideAdvice(guide.work, kickoffModelEnum, kickoffModelLabel, kickoffRequestedModel).Prompt()
		}
		planModel := nonEmpty(kickoffModelEnum, modelEnum)
		kickoff += claimedGuide
		if sendErr := m.executionHost().Continue(ctx, lsclient.SendMessageParams{
			CascadeID:       convID,
			Prompt:          kickoff,
			PlanModel:       planModel,
			ClientMessageID: fmt.Sprintf("nectere-brief-%s-%s", swarmID, name),
		}); sendErr != nil && lsclient.IsRateLimitErr(sendErr) {
			m.handleMemberRateLimit(swarmID, name, planModel)
		}
	}

	if process != nil {
		if hasExecEnv {
			_, err = process.Exchange(ctx, execagents.IncomingMessage{Type: "init", ExecAuth: &execInitEnv}, "init_ack")
		} else {
			err = errors.New("member credential missing during executable startup")
		}
		if err != nil {
			m.onTurnLoopExecInit(swarmID, cp, "spawn", err)
			_, cleanupErr := m.killMemberEnrollment(ctx, swarmID, coordinatorConvIDForExec, name, false, cp.CreatedAt)
			return nil, errors.Join(fmt.Errorf("initialize executable: %w", err), cleanupErr)
		}
		execReady = true
		m.onTurnLoopExecInit(swarmID, cp, "spawn", nil)
	}
	if !deferPersist && process == nil && cp != nil && cp.Role == RoleWorker {
		m.onTurnLoopMemberSpawned(swarmID, cp)
	}
	m.RecordMCPActivity(req.CallerConvID)
	return cp, nil
}

func (ls *liveSwarm) isBrokeredVerifySpawnTargetLocked(reqAgent, taskName, taskPrefix string) bool {
	if normalizeAgentArchetype(reqAgent) == "brokered-verify-worker" {
		return true
	}
	if ls == nil || !ls.aggregate.Hydrated() {
		return false
	}
	if rawTask := strings.TrimSpace(taskName); rawTask != "" {
		t := ls.aggregate.Task(sanitizeName(rawTask))
		if t == nil {
			t = ls.aggregate.Task(rawTask)
		}
		return t != nil && normalizeAgentArchetype(t.RequiredAgent) == "brokered-verify-worker"
	}
	if prefix := strings.TrimSpace(taskPrefix); prefix != "" {
		for _, t := range ls.aggregate.Tasks() {
			if t != nil && !IsTaskTerminalStatus(t.Status) && strings.HasPrefix(t.Name, prefix) &&
				normalizeAgentArchetype(t.RequiredAgent) == "brokered-verify-worker" {
				return true
			}
		}
	}
	return false
}
