package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
)

// SpawnMemberBatchRequest spawns multiple homogeneous workers (<name>-1..N) or
// sharded per-task workers (<name>-1..len(Tasks)) with bounded LS concurrency.
type SpawnMemberBatchRequest struct {
	SwarmID           string   `json:"swarm_id"`
	CallerConvID      string   `json:"caller_conv_id"`
	Name              string   `json:"name"`
	N                 int      `json:"n,omitempty"`
	Tasks             []string `json:"tasks,omitempty"`
	Role              string   `json:"role,omitempty"`
	Agent             string   `json:"agent,omitempty"`
	QuotaClass        string   `json:"quota_class,omitempty"`
	Permissions       []string `json:"permissions,omitempty"`
	CapabilityTags    []string `json:"capability_tags,omitempty"`
	Model             string   `json:"model,omitempty"`
	ProviderFamily    string   `json:"provider_family,omitempty"`
	Workspace         string   `json:"workspace,omitempty"`
	Transport         string   `json:"transport,omitempty"`
	HostKind          string   `json:"host_kind,omitempty"`
	PreferredHostKind string   `json:"preferred_host_kind,omitempty"`
	ComlinkPeer       string   `json:"comlink_peer,omitempty"`
	PlacementPolicy   string   `json:"placement_policy,omitempty"`
	ForkFrom          string   `json:"fork_from,omitempty"`
	PermissionPolicy  string   `json:"permission_policy,omitempty"`
	Brief             string   `json:"brief"`
	TaskPrefix        string   `json:"task_prefix,omitempty"`
	Witness           string   `json:"witness,omitempty"`
	WitnessPool       []string `json:"witness_pool,omitempty"`
	WitnessStrategy   string   `json:"witness_strategy,omitempty"`
	WitnessCount      int      `json:"witness_count,omitempty"`
	// NodeSelector / PreferredNodeSelector / Tolerations apply to every spawned member.
	NodeSelector          string   `json:"node_selector,omitempty"`
	PreferredNodeSelector string   `json:"preferred_node_selector,omitempty"`
	Tolerations           string   `json:"tolerations,omitempty"`
	StartParked           bool     `json:"start_parked,omitempty"`
	StartImmediate        bool     `json:"start_immediate,omitempty"`
	AllowSpillover        bool     `json:"allow_spillover,omitempty"` // forwarded to SpawnMemberRequest; allow automatic spillover (implied and persisted true for soft concrete worker-like non-verifier-reserve pins on non-Codex hosts; mutually exclusive with strict_model_pin)
	AnnealingMode         string   `json:"annealing_mode,omitempty"`
	ExplicitModelPin      bool     `json:"explicit_model_pin,omitempty"` // forwarded to SpawnMemberRequest; stays a hard pin for legacy Go callers when allow_spillover=false
	StrictModelPin        bool     `json:"strict_model_pin,omitempty"`   // forwarded to SpawnMemberRequest; force a hard pin for a concrete non-auto model (no effect on empty/auto models unless explicit_model_pin is also set; mutually exclusive with allow_spillover)
	Subscriptions         []string `json:"subscriptions,omitempty"`
}

// SpawnMemberBatch spawns N or len(Tasks) named members concurrently (max 64 in flight),
// batching KeyVault identity creation, coalescing state persistence, and distributing optional WitnessPool across tasks.
func (m *Manager) SpawnMemberBatch(ctx context.Context, req SpawnMemberBatchRequest) ([]*MemberRecord, error) {
	m.ensureExternalWakeHook()
	count := len(req.Tasks)
	if count == 0 {
		count = req.N
	}
	if count <= 1 {
		taskName := ""
		if len(req.Tasks) == 1 {
			taskName = req.Tasks[0]
		}
		wit := req.Witness
		if wit == "" && len(req.WitnessPool) > 0 {
			wit = req.WitnessPool[0]
		}
		mem, err := m.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:               req.SwarmID,
			CallerConvID:          req.CallerConvID,
			Name:                  req.Name,
			Role:                  req.Role,
			Agent:                 req.Agent,
			QuotaClass:            req.QuotaClass,
			Permissions:           req.Permissions,
			CapabilityTags:        req.CapabilityTags,
			Model:                 req.Model,
			ProviderFamily:        req.ProviderFamily,
			Workspace:             req.Workspace,
			Transport:             req.Transport,
			HostKind:              req.HostKind,
			PreferredHostKind:     req.PreferredHostKind,
			ComlinkPeer:           req.ComlinkPeer,
			PlacementPolicy:       req.PlacementPolicy,
			NodeSelector:          req.NodeSelector,
			PreferredNodeSelector: req.PreferredNodeSelector,
			Tolerations:           req.Tolerations,
			ForkFrom:              req.ForkFrom,
			PermissionPolicy:      req.PermissionPolicy,
			Brief:                 req.Brief,
			TaskPrefix:            req.TaskPrefix,
			TaskName:              taskName,
			Witness:               wit,
			StartParked:           req.StartParked,
			StartImmediate:        req.StartImmediate,
			AllowSpillover:        req.AllowSpillover,
			AnnealingMode:         req.AnnealingMode,
			ExplicitModelPin:      req.ExplicitModelPin,
			StrictModelPin:        req.StrictModelPin,
			Subscriptions:         req.Subscriptions,
		})
		if err != nil {
			return nil, err
		}
		return []*MemberRecord{mem}, nil
	}
	if count > MaxBatchSpawnMembers {
		return nil, fmt.Errorf("batch spawn count %d exceeds max %d", count, MaxBatchSpawnMembers)
	}
	base := normalizeMemberName(req.Name)
	if base == "" || base == RoleCoordinator || base == "all" {
		return nil, fmt.Errorf("invalid base member name %q", req.Name)
	}
	if len(base) > 22 {
		base = strings.TrimRight(base[:22], "-_")
	}
	if err := validateMemberModelPinFlags(req.StrictModelPin, req.AllowSpillover); err != nil {
		return nil, err
	}

	// Authorize caller BEFORE minting identities in encrypted KeyVault.
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	ls.mu.Lock()
	callerRec := ls.aggregate.Member(caller)
	if callerRec == nil || (callerRec.Role != RoleCoordinator && callerRec.Role != RolePlanner) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("only coordinator or planner may spawn members (caller=%q)", caller)
	}
	existingWorkers, existingVerifiers := ls.aggregate.LiveRoleCounts(IsWorkerLikeRole)
	slotMultiFileConc := make([]bool, count)
	for i := 0; i < count; i++ {
		tn := ""
		if i < len(req.Tasks) {
			tn = strings.TrimSpace(req.Tasks[i])
		}
		_, _, slotMultiFileConc[i] = ls.inferSpawnTaskRoutingLocked(tn, req.TaskPrefix, fmt.Sprintf("%s-%d", base, i+1), req.Brief, req.CapabilityTags, nil)
	}
	ls.mu.Unlock()
	batchRole := strings.ToLower(strings.TrimSpace(req.Role))
	if batchRole == "" {
		if reg := m.AgentRegistry(); reg != nil && strings.TrimSpace(req.Agent) != "" {
			if d, ok := reg.Get(req.Agent); ok && IsSpawnableMemberRole(d.DefaultRole) {
				batchRole = d.DefaultRole
			}
		}
	}
	if batchRole == "" {
		batchRole = RoleWorker
	}
	var hoistedFork *hoistedForkTarget
	if strings.TrimSpace(req.ForkFrom) != "" {
		batchWS := strings.ToLower(strings.TrimSpace(req.Workspace))
		if batchWS == "" {
			batchWS = WorkspaceInherit
		}
		hoistedFork, err = m.resolveForkTarget(ctx, ls, req.ForkFrom, batchWS, batchRole)
		if err != nil {
			return nil, err
		}
	}

	// Pre-mint all member identities in ONE encrypted KeyVault write before parallel spawning.
	names := make([]string, count)
	for i := 0; i < count; i++ {
		names[i] = fmt.Sprintf("%s-%d", base, i+1)
	}
	_, _ = ls.vault.EnsureIdentities(names)

	var normPool []string
	for _, w := range req.WitnessPool {
		if wn := normalizeMemberName(w); wn != "" && !slices.Contains(normPool, wn) {
			normPool = append(normPool, wn)
		}
	}

	out := make([]*MemberRecord, count)
	errs := make([]error, count)
	sem := make(chan struct{}, 64)
	batchReleased := false
	ls.batchFlushDepth.Add(1)
	defer func() {
		if !batchReleased {
			ls.batchFlushDepth.Add(-1)
		}
	}()
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if err := ctx.Err(); err != nil {
				errs[idx] = err
				return
			}
			if !ls.active.Load() {
				errs[idx] = fmt.Errorf("swarm %q is no longer active", ls.swarmID)
				return
			}
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				errs[idx] = ctx.Err()
				return
			}
			if !ls.active.Load() {
				errs[idx] = fmt.Errorf("swarm %q is no longer active", ls.swarmID)
				return
			}

			memberName := names[idx]
			taskName := ""
			brief := req.Brief
			if idx < len(req.Tasks) {
				taskName = strings.TrimSpace(req.Tasks[idx])
				if taskName != "" {
					brief = fmt.Sprintf("[Shard %d/%d · Task %q]\n%s", idx+1, count, taskName, req.Brief)
				}
			}
			wit := req.Witness
			if wit == "" && len(normPool) > 0 {
				wit = normPool[idx%len(normPool)]
			}
			totalVer := existingVerifiers
			if batchRole == RoleVerifier {
				totalVer += count
			}
			batchWidth := existingWorkers + count
			if batchRole == RoleVerifier {
				batchWidth = existingWorkers
			}
			routing := batchRouting{workerWidth: batchWidth, verifierSlot: existingVerifiers + idx, totalVerifiers: totalVer}
			mem, err := m.spawnMemberInternalWithHints(ctx, SpawnMemberRequest{
				SwarmID:               req.SwarmID,
				CallerConvID:          req.CallerConvID,
				Name:                  memberName,
				Role:                  req.Role,
				Agent:                 req.Agent,
				QuotaClass:            req.QuotaClass,
				Permissions:           req.Permissions,
				CapabilityTags:        req.CapabilityTags,
				Model:                 req.Model,
				ProviderFamily:        req.ProviderFamily,
				Workspace:             req.Workspace,
				Transport:             req.Transport,
				HostKind:              req.HostKind,
				PreferredHostKind:     req.PreferredHostKind,
				ComlinkPeer:           req.ComlinkPeer,
				PlacementPolicy:       req.PlacementPolicy,
				NodeSelector:          req.NodeSelector,
				PreferredNodeSelector: req.PreferredNodeSelector,
				Tolerations:           req.Tolerations,
				ForkFrom:              req.ForkFrom,
				PermissionPolicy:      req.PermissionPolicy,
				Brief:                 brief,
				TaskPrefix:            req.TaskPrefix,
				TaskName:              taskName,
				Witness:               wit,
				WitnessStrategy:       req.WitnessStrategy,
				WitnessCount:          req.WitnessCount,
				StartParked:           req.StartParked,
				StartImmediate:        req.StartImmediate,
				AllowSpillover:        req.AllowSpillover,
				AnnealingMode:         req.AnnealingMode,
				ExplicitModelPin:      req.ExplicitModelPin,
				StrictModelPin:        req.StrictModelPin,
				Subscriptions:         req.Subscriptions,
			}, true, hoistedFork, &routing, nil, spawnModelHints{
				workerWidth:      batchWidth,
				hasWorkerWidth:   true,
				multiFileConc:    slotMultiFileConc[idx],
				hasMultiFileConc: true,
			})
			out[idx] = mem
			errs[idx] = err
		}(i)
	}
	wg.Wait()
	ls.batchFlushDepth.Add(-1)
	batchReleased = true

	var succeeded []*MemberRecord
	var firstErr error
	for i := 0; i < count; i++ {
		if out[i] != nil {
			succeeded = append(succeeded, out[i])
		}
		if errs[i] != nil && firstErr == nil {
			firstErr = errs[i]
		}
	}
	m.coalesceBatchFlush(ls, len(succeeded) > 0)
	if len(succeeded) > 0 {
		m.onTurnLoopMembersSpawned(ls.swarmID, succeeded)
	}
	if firstErr != nil {
		return succeeded, fmt.Errorf("spawned %d/%d members; first error: %w", len(succeeded), count, firstErr)
	}
	return succeeded, nil
}

// coalesceBatchFlush persists all dirty mutations accumulated during a batch
// spawn in one off-lock SaveDirty pass serialized by per-swarm flushMu +
// monotonic flushSeq, avoiding per-member or redundant full-snapshot flushes.
func (m *Manager) coalesceBatchFlush(ls *liveSwarm, syncConvs bool) {
	if ls == nil {
		return
	}
	if ls.dirty.Load() || ls.flushPendingCount.Load() > 0 {
		if err := ls.flushDirtyIfNeeded(true); err != nil && m != nil && !m.closing.Load() {
			m.signalDirtyFlush()
		}
	}
	if m != nil && (syncConvs || ls.idxDirty.Load()) {
		m.syncActiveConvsIndex()
	}
}

// SpawnMembersMixedRequest spawns a heterogeneous roster of verifiers, workers, and planners
// in one call, enrolling verifiers first (typically start_parked) and then booting workers concurrently.
type SpawnMembersMixedRequest struct {
	SwarmID      string               `json:"swarm_id"`
	CallerConvID string               `json:"caller_conv_id"`
	Members      []SpawnMemberRequest `json:"members"`
	WitnessPool  []string             `json:"witness_pool,omitempty"`
}

// interleaveByComlinkPeer round-robins indices across distinct explicit remote
// ComlinkPeer targets so bounded-semaphore spawns saturate all pinned peers in
// parallel instead of draining one peer's pool before starting the next.
func interleaveByComlinkPeer(idxs []int, members []SpawnMemberRequest) []int {
	if len(idxs) <= 1 {
		return idxs
	}
	var order []string
	buckets := make(map[string][]int)
	explicitPeers := 0
	for _, idx := range idxs {
		peer := strings.TrimSpace(members[idx].ComlinkPeer)
		if strings.EqualFold(peer, "auto") {
			peer = ""
		}
		if _, seen := buckets[peer]; !seen {
			order = append(order, peer)
			if peer != "" {
				explicitPeers++
			}
		}
		buckets[peer] = append(buckets[peer], idx)
	}
	if explicitPeers < 2 {
		return idxs
	}
	out := make([]int, 0, len(idxs))
	for len(out) < len(idxs) {
		for _, peer := range order {
			b := buckets[peer]
			if len(b) == 0 {
				continue
			}
			out = append(out, b[0])
			buckets[peer] = b[1:]
		}
	}
	return out
}

// SpawnMembersMixed enrolls all verifiers in req.Members first, then concurrently boots all
// workers/planners (bounded sem=64, coalesced state write), returning members in original request order (preserving partial results on error).
func (m *Manager) SpawnMembersMixed(ctx context.Context, req SpawnMembersMixedRequest) ([]*MemberRecord, error) {
	m.ensureExternalWakeHook()
	if len(req.Members) == 0 {
		return nil, errors.New("at least one member is required in members[]")
	}
	if len(req.Members) > MaxBatchSpawnMembers {
		return nil, fmt.Errorf("mixed spawn count %d exceeds max %d", len(req.Members), MaxBatchSpawnMembers)
	}
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	ls.mu.Lock()
	callerRec := ls.aggregate.Member(caller)
	if callerRec == nil || (callerRec.Role != RoleCoordinator && callerRec.Role != RolePlanner) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("only coordinator or planner may spawn members (caller=%q)", caller)
	}
	ls.mu.Unlock()

	// Hoist ForkFrom trajectory resolution ONCE per distinct fork_from target outside goroutines.
	hoistedForks := make(map[string]*hoistedForkTarget)
	for _, mr := range req.Members {
		if strings.TrimSpace(mr.ForkFrom) == "" {
			continue
		}
		mrRole := strings.ToLower(strings.TrimSpace(mr.Role))
		if mrRole == "" {
			mrRole = RoleWorker
		}
		if mrRole == RoleVerifier {
			return nil, fmt.Errorf("nexum witness independence violation: RoleVerifier @%s cannot use fork_from=%q (verifiers must start with an independent context window)", normalizeMemberName(mr.Name), mr.ForkFrom)
		}
		if strings.EqualFold(strings.TrimSpace(mr.Transport), TransportComlink) {
			continue
		}
		normFrom := normalizeMemberName(mr.ForkFrom)
		wsMode := strings.ToLower(strings.TrimSpace(mr.Workspace))
		if wsMode == "" {
			wsMode = WorkspaceInherit
		}
		if existing, ok := hoistedForks[normFrom]; ok {
			if existing.workspaceMode == WorkspaceWorktree || wsMode == WorkspaceWorktree {
				return nil, fmt.Errorf("fork_from @%s (workspace=%s) cannot fork into different worktree workspace (workspace=%s)", normFrom, existing.workspaceMode, wsMode)
			}
			continue
		}
		ft, fErr := m.resolveForkTarget(ctx, ls, mr.ForkFrom, wsMode, mrRole)
		if fErr != nil {
			return nil, fErr
		}
		hoistedForks[normFrom] = ft
	}

	// Pre-mint all identities in a single KeyVault write.
	var allNames []string
	for _, mr := range req.Members {
		if n := normalizeMemberName(mr.Name); n != "" {
			allNames = append(allNames, n)
		}
	}
	_, _ = ls.vault.EnsureIdentities(allNames)

	var normPool []string
	for _, w := range req.WitnessPool {
		if wn := normalizeMemberName(w); wn != "" && !slices.Contains(normPool, wn) {
			normPool = append(normPool, wn)
		}
	}

	var verifierIdxs []int
	var explicitWorkerIdxs []int
	var poolWorkerIdxs []int
	for i, mr := range req.Members {
		role := strings.ToLower(strings.TrimSpace(mr.Role))
		if role == RoleVerifier {
			verifierIdxs = append(verifierIdxs, i)
		} else if strings.TrimSpace(mr.TaskName) != "" {
			explicitWorkerIdxs = append(explicitWorkerIdxs, i)
		} else {
			poolWorkerIdxs = append(poolWorkerIdxs, i)
		}
	}

	verifierIdxs = interleaveByComlinkPeer(verifierIdxs, req.Members)
	explicitWorkerIdxs = interleaveByComlinkPeer(explicitWorkerIdxs, req.Members)
	poolWorkerIdxs = interleaveByComlinkPeer(poolWorkerIdxs, req.Members)

	ls.mu.Lock()
	existingWorkers, existingVerifiers := ls.aggregate.LiveRoleCounts(IsWorkerLikeRole)
	memberMultiFileConc := make([]bool, len(req.Members))
	for i, mr := range req.Members {
		_, _, memberMultiFileConc[i] = ls.inferSpawnTaskRoutingLocked(mr.TaskName, mr.TaskPrefix, mr.Name, mr.Brief, mr.CapabilityTags, mr.ScopedPaths)
	}
	ls.mu.Unlock()
	totalWorkerWidth := existingWorkers + len(explicitWorkerIdxs) + len(poolWorkerIdxs)

	out := make([]*MemberRecord, len(req.Members))
	errs := make([]error, len(req.Members))

	verifiersDone := make(chan struct{})
	explicitDone := make(chan struct{})

	runMemberSlot := func(p, idx int, applyPool bool, gate <-chan struct{}, phaseSem chan struct{}) {
		if err := ctx.Err(); err != nil {
			errs[idx] = err
			return
		}
		if !ls.active.Load() {
			errs[idx] = fmt.Errorf("swarm %q is no longer active", ls.swarmID)
			return
		}
		select {
		case phaseSem <- struct{}{}:
			defer func() { <-phaseSem }()
		case <-ctx.Done():
			errs[idx] = ctx.Err()
			return
		}
		if !ls.active.Load() {
			errs[idx] = fmt.Errorf("swarm %q is no longer active", ls.swarmID)
			return
		}
		sub := req.Members[idx]
		sub.SwarmID = req.SwarmID
		sub.CallerConvID = req.CallerConvID
		routing := batchRouting{workerWidth: totalWorkerWidth, verifierSlot: existingVerifiers + p, totalVerifiers: existingVerifiers + len(verifierIdxs)}
		if applyPool && sub.Witness == "" && len(sub.Witnesses) == 0 && len(normPool) > 0 {
			sub.Witness = normPool[p%len(normPool)]
		}
		var ft *hoistedForkTarget
		if strings.TrimSpace(sub.ForkFrom) != "" {
			ft = hoistedForks[normalizeMemberName(sub.ForkFrom)]
		}
		mem, sErr := m.spawnMemberInternalWithHints(ctx, sub, true, ft, &routing, gate, spawnModelHints{
			workerWidth:      totalWorkerWidth,
			hasWorkerWidth:   true,
			multiFileConc:    memberMultiFileConc[idx],
			hasMultiFileConc: true,
		})
		out[idx] = mem
		errs[idx] = sErr
	}

	// Overlap all 3 spawn phases (LS cascade creation, worktree creation, and planner registration
	// run concurrently), gating ONLY the commit step so verifiers are registered before explicit
	// workers claim tasks, and explicit workers claim before pool workers enter AutoDispatch visibility.
	batchReleased := false
	ls.batchFlushDepth.Add(1)
	defer func() {
		if !batchReleased {
			ls.batchFlushDepth.Add(-1)
		}
	}()
	var phasesWG sync.WaitGroup
	launchOverlapped := func(idxs []int, applyPool bool, gate <-chan struct{}, doneCh chan struct{}) {
		if len(idxs) == 0 {
			if doneCh != nil {
				close(doneCh)
			}
			return
		}
		phasesWG.Add(1)
		go func() {
			defer phasesWG.Done()
			if doneCh != nil {
				defer close(doneCh)
			}
			var gwg sync.WaitGroup
			// Per-phase bounded semaphore prevents >64 downstream workers blocked at preCommitGate
			// from starving upstream verifiers/explicit workers across launchOverlapped phases.
			phaseSem := make(chan struct{}, 64)
			for pos, origIdx := range idxs {
				gwg.Add(1)
				go func(p, idx int) {
					defer gwg.Done()
					runMemberSlot(p, idx, applyPool, gate, phaseSem)
				}(pos, origIdx)
			}
			gwg.Wait()
		}()
	}
	launchOverlapped(verifierIdxs, false, nil, verifiersDone)
	launchOverlapped(explicitWorkerIdxs, true, verifiersDone, explicitDone)
	launchOverlapped(poolWorkerIdxs, true, explicitDone, nil)
	phasesWG.Wait()
	ls.batchFlushDepth.Add(-1)
	batchReleased = true

	var succeeded []*MemberRecord
	var firstErr error
	for i := range req.Members {
		if out[i] != nil {
			succeeded = append(succeeded, out[i])
		}
		if errs[i] != nil && firstErr == nil {
			firstErr = errs[i]
		}
	}
	m.coalesceBatchFlush(ls, len(succeeded) > 0)
	if len(succeeded) > 0 {
		m.onTurnLoopMembersSpawned(ls.swarmID, succeeded)
	}
	if firstErr != nil {
		return succeeded, fmt.Errorf("spawned %d/%d mixed members; first error: %w", len(succeeded), len(req.Members), firstErr)
	}
	return succeeded, nil
}
