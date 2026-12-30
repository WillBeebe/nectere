package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

type spawnModelGuide struct {
	work    modelguide.Work
	family  string
	maxRank int
	opts    eligibilityOptions
	task    *TaskRecord // detached snapshot copy; never a live aggregate pointer
	role    string
	agent   string
	brief   string
	tags    []string
	paths   []string
}

var errNoGuideModel = errors.New("model guide excludes every enabled catalog model for this assignment")

func cloneTaskSnapshotForEligibility(rec *TaskRecord) *TaskRecord {
	return cloneTask(rec)
}

func spawnRequestWitnesses(req SpawnMemberRequest) []string {
	var out []string
	if w := normalizeMemberName(req.Witness); w != "" {
		out = append(out, w)
	}
	for _, w := range req.Witnesses {
		if wn := normalizeMemberName(w); wn != "" && !slices.Contains(out, wn) {
			out = append(out, wn)
		}
	}
	return out
}

func (g spawnModelGuide) withHints() eligibilityOptions {
	opt := g.opts
	var hints []string
	hints = append(hints, opt.Hints...)
	if g.brief != "" {
		hints = append(hints, g.brief)
	}
	if g.agent != "" {
		hints = append(hints, g.agent)
	}
	hints = append(hints, g.tags...)
	hints = append(hints, g.paths...)
	opt.Hints = hints
	return opt
}

func (g spawnModelGuide) isProtected() bool {
	opt := g.withHints()
	hints := append([]string(nil), opt.Hints...)
	if g.task != nil {
		hints = append(hints, g.task.Name, g.task.Purpose, g.task.Scope, g.task.RequiredAgent)
		hints = append(hints, g.task.OwnedPaths...)
		hints = append(hints, g.task.ReadPaths...)
		hints = append(hints, g.task.CapabilityTags...)
	}
	_, taskScope, _, expTagged := classifyEligibilityScope(g.work.ReadOnly || (g.task != nil && g.task.ReadOnly), hints...)
	parentScope := inheritedProtectedScope(opt.Lineage, opt.ParentScope)
	return isProtectedScope(parentScope.Union(taskScope)) || expTagged || strings.EqualFold(g.role, "explorer") || opt.PinnedDepsScopeUnresolved
}

func (g spawnModelGuide) hasDeclaredUpstream() bool {
	return g.opts.UpstreamDeclared || g.opts.ParentLinkage != nil || g.opts.ParentSnapshot != nil ||
		g.opts.SwarmDepth > 0 || hasDeclaredLineage(g.opts.Lineage) ||
		(g.task != nil && (len(g.task.PinnedDeps) > 0 || (g.task.Lease != nil && g.task.Lease.ParentLease != nil)))
}

func (g spawnModelGuide) isMLInvolved() bool {
	opt := g.withHints()
	hints := append([]string(nil), opt.Hints...)
	if g.task != nil {
		hints = append(hints, g.task.Name, g.task.Purpose, g.task.Scope, g.task.RequiredAgent)
		hints = append(hints, g.task.OwnedPaths...)
		hints = append(hints, g.task.ReadPaths...)
		hints = append(hints, g.task.CapabilityTags...)
	}
	_, taskScope, _, _ := classifyEligibilityScope(g.work.ReadOnly, hints...)
	parentScope := inheritedProtectedScope(opt.Lineage, opt.ParentScope)
	return isMLInvolvedScope(parentScope.Union(taskScope))
}

func (g spawnModelGuide) evaluate(extraOpt eligibilityOptions, mem *MemberRecord, names ...string) modelguide.EligibilityDecision {
	opt := g.withHints()
	if extraOpt.StrictPin {
		opt.StrictPin = true
	}
	if extraOpt.IsFallback {
		opt.IsFallback = true
	}
	if extraOpt.FallbackAllowed != nil {
		opt.FallbackAllowed = extraOpt.FallbackAllowed
	}
	if extraOpt.RequireConcreteName {
		opt.RequireConcreteName = true
	}
	if extraOpt.Policy != nil {
		opt.Policy = extraOpt.Policy
	}
	if extraOpt.Capacity != nil {
		opt.Capacity = extraOpt.Capacity
	}
	if extraOpt.Provenance != nil {
		opt.Provenance = extraOpt.Provenance
	}
	if extraOpt.RoleOverride != "" {
		opt.RoleOverride = extraOpt.RoleOverride
	}
	if extraOpt.OperationOverride != "" {
		opt.OperationOverride = extraOpt.OperationOverride
	}
	if extraOpt.Lineage != nil {
		opt.Lineage = extraOpt.Lineage
	}
	if hasNonZeroProtectedScope(extraOpt.ParentScope) {
		opt.ParentScope = inheritedProtectedScope(nil, opt.ParentScope).Union(extraOpt.ParentScope)
	}
	if extraOpt.ParentLinkage != nil {
		opt.ParentLinkage = extraOpt.ParentLinkage
	}
	if extraOpt.ParentSnapshot != nil {
		opt.ParentSnapshot = extraOpt.ParentSnapshot
	}
	if !extraOpt.Now.IsZero() {
		opt.Now = extraOpt.Now
	}
	if extraOpt.SwarmID != "" {
		opt.SwarmID = extraOpt.SwarmID
	}
	if extraOpt.SwarmGoalID != "" {
		opt.SwarmGoalID = extraOpt.SwarmGoalID
	}
	if extraOpt.SwarmDepth > 0 {
		opt.SwarmDepth = extraOpt.SwarmDepth
	}
	if extraOpt.UpstreamDeclared {
		opt.UpstreamDeclared = true
	}
	if extraOpt.LiveValidatorsChecked {
		opt.LiveValidatorsChecked = true
		opt.LiveValidators = extraOpt.LiveValidators
	}
	if extraOpt.PinnedDepsVerified {
		opt.PinnedDepsVerified = true
		opt.PinnedDepsAccepted = extraOpt.PinnedDepsAccepted
		opt.PinnedDepsTrusted = extraOpt.PinnedDepsTrusted
		opt.PinnedDepsCurrent = extraOpt.PinnedDepsCurrent
		opt.PinnedDepsAcceptedStale = extraOpt.PinnedDepsAcceptedStale
		opt.PinnedDepRevision = extraOpt.PinnedDepRevision
		opt.PinnedDepFingerprint = extraOpt.PinnedDepFingerprint
	}
	if extraOpt.PinnedDepsAcceptedStale {
		opt.PinnedDepsAcceptedStale = true
	}
	if extraOpt.PinnedDepsFreshnessUnverified {
		opt.PinnedDepsFreshnessUnverified = true
	}
	if extraOpt.PinnedDepsScopeUnresolved {
		opt.PinnedDepsScopeUnresolved = true
	}
	return evaluateEligibilityDecision(g.work, mem, g.task, opt, names...)
}

func (g spawnModelGuide) cascadeOpts(req CascadeRequest) eligibilityOptions {
	opt := g.withHints()
	opt.StrictPin = req.StrictPin
	return opt
}

func (g spawnModelGuide) preCheckSpawn(effectiveQC, reqProviderFamily, rawReqModel string, strictPin bool) error {
	if effectiveQC == QuotaClassZeroToken {
		return nil
	}
	if rawReqModel != "" && !isAutoQueryString(rawReqModel) {
		if err := checkEligibility(g.evaluate(eligibilityOptions{StrictPin: strictPin}, nil, rawReqModel), g.work.Role); err != nil {
			return err
		}
	} else if isExplorerContext(nil, g.task, g.withHints()) || (g.work.Role == "design" && (g.isProtected() || g.hasDeclaredUpstream())) {
		if err := checkEligibility(g.evaluate(eligibilityOptions{}, nil, rawReqModel), g.work.Role); err != nil {
			return err
		}
	}
	if g.isMLInvolved() && strings.EqualFold(reqProviderFamily, "anthropic") {
		return checkEligibility(g.evaluate(eligibilityOptions{}, nil, "claude-opus-4-6"), g.work.Role)
	}
	return nil
}

func (g spawnModelGuide) preCheckDisclosure(mem *MemberRecord, effectiveQC, transportMode, providerFamily, requestedModel, modelEnum, modelLabel, comlinkPeer string, localModelDeferred, strictPin bool) error {
	if effectiveQC == QuotaClassZeroToken || transportMode == TransportExec {
		return nil
	}
	if mem == nil {
		mem = &MemberRecord{
			Role:           g.role,
			Agent:          g.agent,
			Transport:      transportMode,
			ComlinkPeer:    comlinkPeer,
			ProviderFamily: providerFamily,
			ModelRequested: requestedModel,
			ModelEnum:      modelEnum,
			ModelLabel:     modelLabel,
			Brief:          g.brief,
		}
	}
	if g.isMLInvolved() && (strings.EqualFold(strings.TrimSpace(providerFamily), "anthropic") || isAnthropicMember(mem) || isAnthropicCandidate("", modelEnum, modelLabel, requestedModel)) {
		return checkEligibility(g.evaluate(eligibilityOptions{}, mem, "claude-opus-4-6"), g.work.Role)
	}
	if transportMode == TransportComlink && g.isProtected() && strings.TrimSpace(comlinkPeer) == "" {
		prov := &modelguide.ProvenanceFacts{Classified: true, IdentityVerified: true, BoundaryAvailable: true, Remote: true, PeerVerified: false}
		return checkEligibility(g.evaluate(eligibilityOptions{Provenance: prov}, mem, modelEnum, modelLabel, requestedModel), g.work.Role)
	}
	if g.isProtected() {
		reqOpt := eligibilityOptions{RequireConcreteName: true, StrictPin: strictPin}
		if localModelDeferred && strings.TrimSpace(modelEnum) == "" && strings.TrimSpace(modelLabel) == "" {
			return checkEligibility(g.evaluate(reqOpt, mem, requestedModel), g.work.Role)
		}
		return checkEligibility(g.evaluate(reqOpt, mem, modelEnum, modelLabel, requestedModel), g.work.Role)
	}
	if isExplorerContext(mem, g.task, g.withHints()) || (g.work.Role == "design" && g.hasDeclaredUpstream()) {
		return checkEligibility(g.evaluate(eligibilityOptions{StrictPin: strictPin}, mem, modelEnum, modelLabel, requestedModel), g.work.Role)
	}
	return nil
}

func (g spawnModelGuide) resolveAutoMLVerifier(role, reqProviderFamily, inferredTier, requestedModel string) string {
	if !g.isMLInvolved() || role != RoleVerifier || reqProviderFamily != "" || !isAnthropicCandidate("", requestedModel) {
		return requestedModel
	}
	prof := currentCompiledProfile()
	normTier := NormalizeCostTier(inferredTier)
	opusAlias := prof.threePVerifierAliasForTier("anthropic", normTier)
	openaiAlias := prof.threePVerifierAliasForTier("openai", normTier)
	if alt := selectAuto3PVerifierAliasForEligibility(prof, normTier, opusAlias, openaiAlias, g.withHints()); alt != "" {
		return alt
	}
	if normTier == CostTierCritical {
		return nonEmpty(prof.modelForTier(CostTierCritical), "pro-max")
	}
	return nonEmpty(prof.modelForTier(CostTierStandard), "flash")
}

func isInheritedReadOnlyScope(opt eligibilityOptions) bool {
	if inheritedProtectedScope(opt.Lineage, opt.ParentScope).ReadOnly {
		return true
	}
	return opt.ParentSnapshot != nil &&
		parentSnapshotMatchesLineage(opt.ParentSnapshot, opt.Lineage, opt.SwarmID) &&
		opt.ParentSnapshot.Scope.ReadOnly
}

func (ls *liveSwarm) checkFinalEnrollmentEligibilityLocked(guide spawnModelGuide, req SpawnMemberRequest, rec *MemberRecord, effectiveQC, transportMode, role string, localModelDeferred, strictPin bool) error {
	if effectiveQC == QuotaClassZeroToken || transportMode == TransportExec {
		return nil
	}
	var liveTask *TaskRecord
	if taskKey := sanitizeName(req.TaskName); taskKey != "" {
		liveTask = ls.aggregate.Task(taskKey)
	}
	liveOpt := ls.eligibilityOptionsForTaskLocked(rec, liveTask, spawnRequestWitnesses(req)...)
	liveOpt.Hints = append(liveOpt.Hints, req.Brief, req.Agent)
	liveOpt.Hints = append(liveOpt.Hints, req.ScopedPaths...)
	liveOpt.StrictPin = strictPin
	liveOpt.IsFallback = rec.FallbackFrom3P
	if localModelDeferred {
		dec := guide.evaluate(liveOpt, rec, rec.ModelRequested)
		if !dec.Allowed && dec.Code == modelguide.OutcomeHoldUnattested &&
			!guide.isProtected() && !isProtectedScope(dec.EffectiveScope) &&
			!isAnthropicMember(rec) && !isExplorerContext(rec, liveTask, liveOpt) &&
			!hasMalformedLineageExpiry(liveOpt.Lineage, liveOpt.Now) {
			return nil
		}
		return checkEligibility(dec, role)
	}
	if role == RoleVerifier {
		return checkEligibility(reviewEligibility(rec, liveTask, liveOpt), role)
	}
	if liveTask == nil && isInheritedReadOnlyScope(liveOpt) {
		work := modelGuideWork(rec.Role, rec.CostTier, true, rec.Agent, rec.Brief)
		return checkEligibility(evaluateEligibilityDecision(work, rec, nil, liveOpt, rec.ModelEnum, rec.ModelLabel, rec.ModelRequested), role)
	}
	return checkEligibility(eligibilityForTask(rec, liveTask, liveOpt), role)
}

// Capture the task facts while the swarm is locked. Never pass a task pointer
// to the catalog resolver, which runs outside that lock.
func (ls *liveSwarm) spawnModelGuideLocked(req SpawnMemberRequest, role, quota, family, tier string, readOnly bool, maxRank int) spawnModelGuide {
	if specified, ok := strings.CutPrefix(strings.ToLower(strings.TrimSpace(req.Model)), "auto:"); ok {
		tier = nonEmpty(NormalizeCostTier(specified), tier)
	}
	tier = nonEmpty(tier, placement.QuotaClassDefaultTier(quota))
	if rank := CostTierRank(tier); rank > 0 && (maxRank == 0 || rank < maxRank) {
		maxRank = rank
	}
	if name := sanitizeName(req.TaskName); name != "" {
		// TaskName asks spawn to claim the task as its assignee.
		role = RoleWorker
		if rec := ls.aggregate.Task(name); rec != nil {
			work := modelGuideWork(RoleWorker, rec.CostTier, rec.ReadOnly, rec.RequiredAgent, rec.Name, rec.Purpose)
			return spawnModelGuide{
				work: work, family: family, maxRank: maxRank,
				opts: ls.eligibilityOptionsForTaskLocked(nil, rec, spawnRequestWitnesses(req)...), task: cloneTaskSnapshotForEligibility(rec),
				role: role, agent: req.Agent, brief: req.Brief,
				tags: slices.Clone(req.CapabilityTags), paths: slices.Clone(req.ScopedPaths),
			}
		}
	}
	opts := ls.eligibilityOptionsLocked(nil)
	if !readOnly && sanitizeName(req.TaskName) == "" && isInheritedReadOnlyScope(opts) {
		readOnly = true
	}
	work := modelGuideWork(role, tier, readOnly, req.Brief, req.TaskName, req.TaskPrefix, req.Agent)
	return spawnModelGuide{
		work: work, family: family, maxRank: maxRank,
		opts: opts,
		role: role, agent: req.Agent, brief: req.Brief,
		tags: slices.Clone(req.CapabilityTags), paths: slices.Clone(req.ScopedPaths),
	}
}

func checkModelGuide(work modelguide.Work, names ...string) error {
	return checkEligibility(evaluateEligibilityDecision(work, nil, nil, eligibilityOptions{}, names...), work.Role)
}

// Check the proposed model again at commit time. A manual switch, recovery
// or taper can happen long after enrollment, on a different assignment.
func checkMemberModelGuideLocked(ls *liveSwarm, mem *MemberRecord, taskName string, names ...string) error {
	if mem == nil {
		return nil
	}
	cand := *mem
	if len(names) > 0 {
		enum := names[0]
		label, requested := "", ""
		if len(names) > 1 {
			label = names[1]
		}
		if len(names) > 2 {
			requested = names[2]
		}
		cand = candidateMemberWithModel(mem, enum, label, requested)
	}
	active := ls.aggregate.ActiveAssignments(mem.Name)
	for _, task := range active {
		taskRec := ls.aggregate.Task(task.Name)
		if taskRec == nil {
			taskRec = &TaskRecord{
				Name:          task.Name,
				Purpose:       task.Purpose,
				CostTier:      task.CostTier,
				ReadOnly:      task.ReadOnly,
				RequiredAgent: task.RequiredAgent,
			}
		}
		dec := ls.eligibilityForTaskLocked(&cand, taskRec)
		if err := checkEligibility(dec, RoleWorker); err != nil {
			return fmt.Errorf("task %q: %w", task.Name, err)
		}
	}
	// Start routing and claims may propose a switch before taking a lease.
	if taskName != "" && IsWorkerLikeRole(mem.Role) {
		if task := ls.aggregate.Task(sanitizeName(taskName)); task != nil &&
			task.Status != TaskStatusActive && task.Status != TaskStatusReported &&
			task.Status != TaskStatusReviewed && !IsTaskTerminalStatus(task.Status) {
			return checkEligibility(ls.eligibilityForTaskLocked(&cand, task), RoleWorker)
		}
	}
	if len(active) > 0 {
		return nil
	}
	if mem.Role == RoleVerifier {
		for _, t := range ls.aggregate.Tasks() {
			if t == nil || (t.Status != TaskStatusActive && t.Status != TaskStatusReported && t.Status != TaskStatusReviewed) {
				continue
			}
			if !slices.Contains(t.RequiredWitnesses, mem.Name) {
				continue
			}
			if err := checkEligibility(ls.reviewEligibilityLocked(&cand, t), RoleVerifier); err != nil {
				return fmt.Errorf("review task %q: %w", t.Name, err)
			}
		}
		return checkEligibility(ls.reviewEligibilityLocked(&cand, nil), RoleVerifier)
	}
	if opts := ls.eligibilityOptionsLocked(nil); isInheritedReadOnlyScope(opts) {
		work := modelGuideWork(cand.Role, cand.CostTier, true, cand.Agent, cand.Brief)
		return checkEligibility(evaluateEligibilityDecision(work, &cand, nil, opts, cand.ModelEnum, cand.ModelLabel, cand.ModelRequested), mem.Role)
	}
	return checkEligibility(ls.eligibilityForTaskLocked(&cand, nil), mem.Role)
}

// Check both before calling the host and when committing its answer. The
// member's enrollment or active assignment can change during resolution.
func (ls *liveSwarm) switchTargetLocked(caller, target, query string) (*MemberRecord, error) {
	if caller != target {
		if rec := ls.aggregate.Member(caller); rec == nil || rec.Role != RoleCoordinator {
			return nil, fmt.Errorf("only @coordinator or @%s itself can switch @%s's model", target, target)
		}
	}
	mem, ok := ls.aggregate.LookupMember(target)
	if !ok {
		return nil, fmt.Errorf("member @%s not found", target)
	}
	if mem.State == MemberStateKilled {
		return nil, fmt.Errorf("member @%s is killed and cannot switch models", target)
	}
	return mem, checkMemberModelGuideLocked(ls, mem, "", query)
}

func (m *Manager) resolveSwitchModel(ctx context.Context, ls *liveSwarm, caller, target, query string) (string, string, error) {
	if m.ls == nil {
		return query, query, nil
	}
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	_, err := ls.switchTargetLocked(caller, target, query)
	ls.mu.RUnlock()
	if err != nil {
		return "", "", err
	}
	resolved, err := m.ls.ResolveModel(ctx, query)
	return resolved.Enum, resolved.Label, err
}

// Retain provider and bucket facts for the ordinary cascade. Disable denied
// rows on a private copy, and only score each guide once for this assignment.
func guidedCatalog(models []lsclient.ModelInfo, work modelguide.Work) ([]lsclient.ModelInfo, []uint8, error) {
	return guidedCatalogForEligibility(models, work, eligibilityOptions{}, nil, nil)
}

func guidedCatalogForEligibility(models []lsclient.ModelInfo, work modelguide.Work, opts eligibilityOptions, task *TaskRecord, mem *MemberRecord) ([]lsclient.ModelInfo, []uint8, error) {
	if len(models) == 0 {
		return nil, nil, fmt.Errorf("%w: %s", errNoGuideModel, modelguide.OutcomeHoldUnavailable)
	}
	type cacheKey struct {
		id          string
		anth        bool
		exp         bool
		hasConcrete bool
	}
	eligible := models
	cloned := false
	scores := make([]uint8, len(models))
	seen := make(map[cacheKey]modelguide.EligibilityDecision)
	hasAllowed := false
	var lastDenied modelguide.EligibilityDecision
	for i, candidate := range models {
		if candidate.Disabled {
			continue
		}
		id := modelguide.Match(candidate.ModelEnum, candidate.Label)
		key := cacheKey{
			id:          id,
			anth:        isAnthropicCandidate(id, candidate.ModelEnum, candidate.Label),
			exp:         isExplorerOnlyCandidate(id, candidate.ModelEnum, candidate.Label),
			hasConcrete: strings.TrimSpace(candidate.ModelEnum) != "" || strings.TrimSpace(candidate.Label) != "",
		}
		dec, ok := seen[key]
		if !ok {
			candOpt := opts
			if candOpt.Capacity == nil {
				candOpt.Capacity = &modelguide.CapacityFacts{Healthy: true, BudgetOK: true, Reserved: true}
			}
			dec = evaluateEligibilityDecision(work, mem, task, candOpt, candidate.ModelEnum, candidate.Label)
			seen[key] = dec
		}
		if dec.Allowed {
			hasAllowed = true
			scores[i] = uint8(dec.Advice.Score)
			continue
		}
		lastDenied = dec
		if !cloned {
			eligible = slices.Clone(models)
			cloned = true
		}
		eligible[i].Disabled = true
	}
	if !hasAllowed {
		if lastDenied.Code != "" {
			return nil, nil, fmt.Errorf("%w (%s)", errNoGuideModel, lastDenied.Code)
		}
		return nil, nil, fmt.Errorf("%w: %s", errNoGuideModel, modelguide.OutcomeHoldUnavailable)
	}
	return eligible, scores, nil
}

// The ordinary resolver owns pins, spillover and tie-breaking. Only a strictly
// better guide score can replace its pick, using the same live catalog and quota
// snapshot. In particular, a guide identifier is never sent as a model name.
func (m *Manager) resolveSpawnCascade(models []lsclient.ModelInfo, req CascadeRequest, guide spawnModelGuide, automatic bool) (CascadeDecision, error) {
	cascOpts := guide.cascadeOpts(req)
	eligible, scores, err := guidedCatalogForEligibility(models, guide.work, cascOpts, guide.task, nil)
	if err != nil {
		return CascadeDecision{}, err
	}
	if req.GuideAllowed == nil {
		req.GuideAllowed = func(enum, label, alias string) bool {
			return guide.evaluate(cascOpts, nil, enum, label, alias).Allowed
		}
	}
	req.ModelsExplicit = true
	base, err := ResolveModelWithCascadeFromModels(eligible, req)
	if err != nil {
		return base, err
	}
	baseOpt := cascOpts
	if base.FallbackFrom3P {
		baseOpt.IsFallback = true
	}
	baseDec := guide.evaluate(baseOpt, nil, base.Resolved.Enum, base.Resolved.Label, base.Alias)
	if !baseDec.Allowed {
		return CascadeDecision{}, &eligibilityError{Decision: baseDec, Role: guide.work.Role}
	}
	if !automatic || req.ExplicitConcreteModel || req.StrictPin || base.FallbackFrom3P {
		return base, nil
	}
	bestScore := baseDec.Advice.Score
	best := base
	var eval *cascadeEvalContext
	var avoid map[string]bool
	for i, candidate := range eligible {
		enum, label := candidate.ModelEnum, candidate.Label
		if candidate.Disabled || enum == "" || int(scores[i]) <= bestScore || strings.EqualFold(enum, base.Resolved.Enum) {
			continue
		}
		rank := InferModelCostRank(label, enum, "")
		if !guide.permitsRank(rank, req) {
			continue
		}
		if eval == nil {
			eval = buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, req.Now, req.ModelProfile)
			avoid = makeAvoidCheckpointSet(req.AvoidCheckpoints)
		}
		fam := inferModelFamily(label, enum, "")
		// Never silently promote an unpinned non-verifier 1P worker (e.g. Google)
		// into a 3P provider family solely on model-guide score while 1P quota is
		// healthy; keep 3P WTU reserved for cross-family verifiers and explicit
		// 3P requests.
		if !UsesVerifierReserve(req.QuotaClass, req.Role) && !Is3PQuotaFamily(base.Family) && Is3PQuotaFamily(fam) {
			continue
		}
		// Under RequireStrictCrossFamily, preserve 1P vs 3P family boundaries,
		// while still letting 3P verifiers pick the highest-scoring 3P family
		// (e.g. preferring a healthy 3P provider over a denied/2x 3P provider).
		crossFamilyBlocked := req.RequireStrictCrossFamily && base.Family != fam &&
			!(UsesVerifierReserve(req.QuotaClass, req.Role) && Is3PQuotaFamily(base.Family) && Is3PQuotaFamily(fam))
		if guide.family != "" && guide.family != fam ||
			crossFamilyBlocked ||
			avoid[InferModelCheckpoint(label, enum, "")] ||
			!eval.isModelAvailableForQuotaClass(candidate, req.QuotaClass, req.Role, eval.hardFloorForModel(candidate), true, false) ||
			req.Congestion.IsDegraded(enum, label) ||
			m.quotaCtrl != nil && m.quotaCtrl.IsFrozen(fam) {
			continue
		}
		candDec := guide.evaluate(cascOpts, nil, enum, label)
		if !candDec.Allowed || candDec.Advice.Score <= bestScore {
			continue
		}
		chosen := decisionFromModel(eval, candidate, enum, "model_guide", true, false, "", "")
		if req.Buckets != nil && (req.Buckets.IsBucketFrozen(chosen.BucketID) ||
			!UsesVerifierReserve(req.QuotaClass, req.Role) && req.Buckets.IsVerifierReserveActive(chosen.BucketID)) {
			continue
		}
		if base.Operator == "codex_host_tier" {
			chosen.Resolved.Enum = codexEnumWithTierEffort(candidate, inferCodexTargetTier(req.Requested, req))
		}
		best = chosen
		bestScore = candDec.Advice.Score
	}
	return best, nil
}

func (g spawnModelGuide) permitsRank(rank int, req CascadeRequest) bool {
	if g.maxRank > 0 && rank > g.maxRank {
		return false
	}
	tier := g.work.Tier
	if tier == CostTierComplex && req.Role == RoleWorker && req.WorkerWidth >= 6 && !req.NoWidthDowngrade {
		tier = CostTierStandard
	}
	ceiling := CostTierRank(tier)
	return (ceiling == 0 || rank <= ceiling) && rank >= annealMinRank(tier) && rank >= annealMinRank(req.CostTier)
}
