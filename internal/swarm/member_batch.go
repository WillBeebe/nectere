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
	SwarmID          string   `json:"swarm_id"`
	CallerConvID     string   `json:"caller_conv_id"`
	Name             string   `json:"name"`
	N                int      `json:"n,omitempty"`
	Tasks            []string `json:"tasks,omitempty"`
	Role             string   `json:"role,omitempty"`
	Agent            string   `json:"agent,omitempty"`
	QuotaClass       string   `json:"quota_class,omitempty"`
	Permissions      []string `json:"permissions,omitempty"`
	CapabilityTags   []string `json:"capability_tags,omitempty"`
	Model            string   `json:"model,omitempty"`
	Workspace        string   `json:"workspace,omitempty"`
	Transport        string   `json:"transport,omitempty"`
	ComlinkPeer      string   `json:"comlink_peer,omitempty"`
	PlacementPolicy  string   `json:"placement_policy,omitempty"`
	ForkFrom         string   `json:"fork_from,omitempty"`
	PermissionPolicy string   `json:"permission_policy,omitempty"`
	Brief            string   `json:"brief"`
	TaskPrefix       string   `json:"task_prefix,omitempty"`
	Witness          string   `json:"witness,omitempty"`
	WitnessPool      []string `json:"witness_pool,omitempty"`
	WitnessStrategy  string   `json:"witness_strategy,omitempty"`
	WitnessCount     int      `json:"witness_count,omitempty"`
	StartParked      bool     `json:"start_parked,omitempty"`
	StartImmediate   bool     `json:"start_immediate,omitempty"`
	AllowSpillover   bool     `json:"allow_spillover,omitempty"`
	AnnealingMode    string   `json:"annealing_mode,omitempty"`
	ExplicitModelPin bool     `json:"explicit_model_pin,omitempty"`
	Subscriptions    []string `json:"subscriptions,omitempty"`
}

// SpawnMemberBatch spawns N or len(Tasks) named members concurrently (max 64 in flight),
// batching KeyVault identity creation, coalescing state persistence, and distributing optional WitnessPool across tasks.
func (m *Manager) SpawnMemberBatch(ctx context.Context, req SpawnMemberBatchRequest) ([]*MemberRecord, error) {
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
			SwarmID:          req.SwarmID,
			CallerConvID:     req.CallerConvID,
			Name:             req.Name,
			Role:             req.Role,
			Agent:            req.Agent,
			QuotaClass:       req.QuotaClass,
			Permissions:      req.Permissions,
			CapabilityTags:   req.CapabilityTags,
			Model:            req.Model,
			Workspace:        req.Workspace,
			Transport:        req.Transport,
			ComlinkPeer:      req.ComlinkPeer,
			PlacementPolicy:  req.PlacementPolicy,
			ForkFrom:         req.ForkFrom,
			PermissionPolicy: req.PermissionPolicy,
			Brief:            req.Brief,
			TaskPrefix:       req.TaskPrefix,
			TaskName:         taskName,
			Witness:          wit,
			StartParked:      req.StartParked,
			StartImmediate:   req.StartImmediate,
			AllowSpillover:   req.AllowSpillover,
			AnnealingMode:    req.AnnealingMode,
			ExplicitModelPin: req.ExplicitModelPin,
			Subscriptions:    req.Subscriptions,
		})
		if err != nil {
			return nil, err
		}
		return []*MemberRecord{mem}, nil
	}
	if count > 512 {
		return nil, fmt.Errorf("batch spawn count %d exceeds max 512", count)
	}
	base := normalizeMemberName(req.Name)
	if base == "" || base == RoleCoordinator || base == "all" {
		return nil, fmt.Errorf("invalid base member name %q", req.Name)
	}
	if len(base) > 22 {
		base = strings.TrimRight(base[:22], "-_")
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
	existingWorkers := 0
	existingVerifiers := 0
	for _, mem := range ls.aggregate.Members() {
		if mem == nil || mem.State == MemberStateKilled {
			continue
		}
		if mem.Role == RoleVerifier {
			existingVerifiers++
		} else if IsWorkerLikeRole(mem.Role) {
			existingWorkers++
		}
	}
	slotTiers := make([]string, count)
	slotReadOnly := make([]bool, count)
	slotMultiFileConc := make([]bool, count)
	for i := 0; i < count; i++ {
		tn := ""
		if i < len(req.Tasks) {
			tn = strings.TrimSpace(req.Tasks[i])
		}
		slotTiers[i], slotReadOnly[i], slotMultiFileConc[i] = ls.inferSpawnTaskRoutingLocked(tn, req.TaskPrefix, fmt.Sprintf("%s-%d", base, i+1), req.Brief, req.CapabilityTags, nil)
	}
	ls.mu.Unlock()
	// Pre-resolve width-aware auto model tiering across the whole batch before goroutines launch.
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
	batchQC := NormalizeQuotaClass(req.QuotaClass)
	if batchQC == "" {
		if reg := m.AgentRegistry(); reg != nil && strings.TrimSpace(req.Agent) != "" {
			if d, ok := reg.Get(req.Agent); ok && d.QuotaClass != "" {
				batchQC = d.QuotaClass
			}
		}
	}
	batchQC = EffectiveQuotaClass(batchQC, batchRole)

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
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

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
			slotModel := req.Model
			slotAllowSpill := req.AllowSpillover
			slotFromAuto := false
			batchWidth := existingWorkers + count
			if batchRole == RoleVerifier {
				batchWidth = existingWorkers
			}
			if strings.EqualFold(strings.TrimSpace(slotModel), "auto") {
				slotAllowSpill = true
				slotFromAuto = true
				totalVer := existingVerifiers
				if batchRole == RoleVerifier {
					totalVer += count
				}
				slotModel = resolveAutoModelForTask(batchRole, batchQC, batchWidth, existingVerifiers+idx, totalVer, slotTiers[idx], slotReadOnly[idx], slotMultiFileConc[idx], m.latencyTracker)
			} else if strings.HasPrefix(strings.ToLower(strings.TrimSpace(slotModel)), "auto:") {
				slotAllowSpill = true
				slotFromAuto = true
			}
			mem, err := m.spawnMemberInternalWithHints(ctx, SpawnMemberRequest{
				SwarmID:          req.SwarmID,
				CallerConvID:     req.CallerConvID,
				Name:             memberName,
				Role:             req.Role,
				Agent:            req.Agent,
				QuotaClass:       req.QuotaClass,
				Permissions:      req.Permissions,
				CapabilityTags:   req.CapabilityTags,
				Model:            slotModel,
				Workspace:        req.Workspace,
				Transport:        req.Transport,
				ComlinkPeer:      req.ComlinkPeer,
				PlacementPolicy:  req.PlacementPolicy,
				ForkFrom:         req.ForkFrom,
				PermissionPolicy: req.PermissionPolicy,
				Brief:            brief,
				TaskPrefix:       req.TaskPrefix,
				TaskName:         taskName,
				Witness:          wit,
				WitnessStrategy:  req.WitnessStrategy,
				WitnessCount:     req.WitnessCount,
				StartParked:      req.StartParked,
				StartImmediate:   req.StartImmediate,
				AllowSpillover:   slotAllowSpill,
				AnnealingMode:    req.AnnealingMode,
				ExplicitModelPin: req.ExplicitModelPin,
				Subscriptions:    req.Subscriptions,
			}, true, hoistedFork, slotFromAuto, nil, spawnModelHints{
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
	if len(succeeded) > 0 {
		ls.mu.Lock()
		_ = ls.flushDirtyLocked()
		ls.mu.Unlock()
		m.syncActiveConvsIndex()
	}
	if firstErr != nil {
		return succeeded, fmt.Errorf("spawned %d/%d members; first error: %w", len(succeeded), count, firstErr)
	}
	return succeeded, nil
}

// SpawnMembersMixedRequest spawns a heterogeneous roster of verifiers, workers, and planners
// in one call, enrolling verifiers first (typically start_parked) and then booting workers concurrently.
type SpawnMembersMixedRequest struct {
	SwarmID      string               `json:"swarm_id"`
	CallerConvID string               `json:"caller_conv_id"`
	Members      []SpawnMemberRequest `json:"members"`
	WitnessPool  []string             `json:"witness_pool,omitempty"`
}

// SpawnMembersMixed enrolls all verifiers in req.Members first, then concurrently boots all
// workers/planners (bounded sem=64, coalesced state write), returning members in original request order (preserving partial results on error).
func (m *Manager) SpawnMembersMixed(ctx context.Context, req SpawnMembersMixedRequest) ([]*MemberRecord, error) {
	if len(req.Members) == 0 {
		return nil, errors.New("at least one member is required in members[]")
	}
	if len(req.Members) > 512 {
		return nil, fmt.Errorf("mixed spawn count %d exceeds max 512", len(req.Members))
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

	ls.mu.Lock()
	existingWorkers := 0
	existingVerifiers := 0
	for _, mem := range ls.aggregate.Members() {
		if mem == nil || mem.State == MemberStateKilled {
			continue
		}
		if mem.Role == RoleVerifier {
			existingVerifiers++
		} else if IsWorkerLikeRole(mem.Role) {
			existingWorkers++
		}
	}
	memberTiers := make([]string, len(req.Members))
	memberReadOnly := make([]bool, len(req.Members))
	memberMultiFileConc := make([]bool, len(req.Members))
	for i, mr := range req.Members {
		memberTiers[i], memberReadOnly[i], memberMultiFileConc[i] = ls.inferSpawnTaskRoutingLocked(mr.TaskName, mr.TaskPrefix, mr.Name, mr.Brief, mr.CapabilityTags, mr.ScopedPaths)
	}
	ls.mu.Unlock()
	totalWorkerWidth := existingWorkers + len(explicitWorkerIdxs) + len(poolWorkerIdxs)

	out := make([]*MemberRecord, len(req.Members))
	errs := make([]error, len(req.Members))

	verifiersDone := make(chan struct{})
	explicitDone := make(chan struct{})

	runMemberSlot := func(p, idx int, applyPool bool, gate <-chan struct{}, phaseSem chan struct{}) {
		phaseSem <- struct{}{}
		defer func() { <-phaseSem }()
		sub := req.Members[idx]
		sub.SwarmID = req.SwarmID
		sub.CallerConvID = req.CallerConvID
		subRole := strings.ToLower(strings.TrimSpace(sub.Role))
		if subRole == "" {
			if reg := m.AgentRegistry(); reg != nil && strings.TrimSpace(sub.Agent) != "" {
				if d, ok := reg.Get(sub.Agent); ok && IsSpawnableMemberRole(d.DefaultRole) {
					subRole = d.DefaultRole
				}
			}
		}
		if subRole == "" {
			subRole = RoleWorker
		}
		subQC := NormalizeQuotaClass(sub.QuotaClass)
		if subQC == "" {
			if reg := m.AgentRegistry(); reg != nil && strings.TrimSpace(sub.Agent) != "" {
				if d, ok := reg.Get(sub.Agent); ok && d.QuotaClass != "" {
					subQC = d.QuotaClass
				}
			}
		}
		subQC = EffectiveQuotaClass(subQC, subRole)
		subFromAuto := false
		if strings.EqualFold(strings.TrimSpace(sub.Model), "auto") {
			sub.AllowSpillover = true
			subFromAuto = true
			sub.Model = resolveAutoModelForTask(subRole, subQC, totalWorkerWidth, existingVerifiers+p, existingVerifiers+len(verifierIdxs), memberTiers[idx], memberReadOnly[idx], memberMultiFileConc[idx], m.latencyTracker)
		} else if strings.HasPrefix(strings.ToLower(strings.TrimSpace(sub.Model)), "auto:") {
			sub.AllowSpillover = true
			subFromAuto = true
		}
		if applyPool && sub.Witness == "" && len(sub.Witnesses) == 0 && len(normPool) > 0 {
			sub.Witness = normPool[p%len(normPool)]
		}
		var ft *hoistedForkTarget
		if strings.TrimSpace(sub.ForkFrom) != "" {
			ft = hoistedForks[normalizeMemberName(sub.ForkFrom)]
		}
		mem, sErr := m.spawnMemberInternalWithHints(ctx, sub, true, ft, subFromAuto, gate, spawnModelHints{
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
	if len(succeeded) > 0 {
		ls.mu.Lock()
		_ = ls.flushDirtyLocked()
		ls.mu.Unlock()
		m.syncActiveConvsIndex()
	}
	if firstErr != nil {
		return succeeded, fmt.Errorf("spawned %d/%d mixed members; first error: %w", len(succeeded), len(req.Members), firstErr)
	}
	return succeeded, nil
}
