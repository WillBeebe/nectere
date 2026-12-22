package mcp

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/nodesched"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (e *Executor) dispatchWorkerSpawn(ctx context.Context, swarmID, callerConvID string, args map[string]any) (any, string, error) {
	topPlacementPolicy, err := validatePlacementPolicyArg(strArg(args, "placement_policy"))
	if err != nil {
		return nil, "", err
	}
	if topPlacementPolicy != "" {
		args["placement_policy"] = topPlacementPolicy
	}
	if err := validateNestedPlacementPolicies(args, "pools"); err != nil {
		return nil, "", err
	}
	if err := validateNestedPlacementPolicies(args, "members"); err != nil {
		return nil, "", err
	}
	topStrategy := strings.ToLower(strArg(args, "witness_strategy"))
	topCount := intArg(args, "witness_count")
	topPin := readWorkerSpawnPinFlags(args)
	topAnnealingMode := strArg(args, "annealing_mode")
	topTransport := strArg(args, "transport")
	topComlinkPeer := strArg(args, "comlink_peer")
	topPreferredHostKind := normalizeHostKindArg(strArg(args, "preferred_host_kind"))
	topExplicitHostKind := normalizeHostKindArg(strArg(args, "host_kind"))
	topExplicitRequiredHK := normalizeHostKindArg(strArg(args, "required_host_kind"))
	if topExplicitHostKind != "" && topExplicitRequiredHK != "" && topExplicitHostKind != topExplicitRequiredHK {
		return nil, "", fmt.Errorf("conflicting host_kind %q and required_host_kind %q", topExplicitHostKind, topExplicitRequiredHK)
	}
	topRequiredHostKind := nonEmpty(topExplicitRequiredHK, topExplicitHostKind)
	topProviderFamily := swarm.NormalizeProviderFamily(strArg(args, "provider_family"))
	topWorkspace := strArg(args, "workspace")
	topScopedPaths := strSliceArg(args, "scoped_paths")
	topIncludeDirty := boolArg(args, "include_dirty_paths")
	topAllowDisjoint := boolArg(args, "allow_disjoint_dirty")
	topNodeSelector := strings.TrimSpace(strArg(args, "node_selector"))
	topPreferredNodeSelector := strings.TrimSpace(strArg(args, "preferred_node_selector"))
	topTolerations := strings.TrimSpace(strArg(args, "tolerations"))
	if err := nodesched.ValidatePlacement(topNodeSelector, topPreferredNodeSelector, topTolerations); err != nil {
		return nil, "", err
	}
	// Expand compact pools[] shorthand into heterogeneous members[] so coordinators can spawn
	// multiple verifier + cost-tiered worker pools concurrently in ONE MCP RPC.
	if rawPools, ok := args["pools"]; ok && rawPools != nil {
		type poolSpawnItem struct {
			swarm.SpawnMemberBatchRequest
			RequiredHostKind   string   `json:"required_host_kind,omitempty"`
			ScopedPaths        []string `json:"scoped_paths,omitempty"`
			IncludeDirtyPaths  bool     `json:"include_dirty_paths,omitempty"`
			AllowDisjointDirty bool     `json:"allow_disjoint_dirty,omitempty"`
		}
		var poolWrap struct {
			Pools       []poolSpawnItem `json:"pools"`
			WitnessPool []string        `json:"witness_pool,omitempty"`
		}
		if err := remarshal(args, &poolWrap); err != nil {
			return nil, "", err
		}
		if len(poolWrap.Pools) > 0 {
			poolPinFlags := extractMemberPinFlags(rawPools)
			var expanded []swarm.SpawnMemberRequest
			for poolIdx, p := range poolWrap.Pools {
				var itemPin workerSpawnPinFlags
				if poolIdx < len(poolPinFlags) {
					itemPin = poolPinFlags[poolIdx]
				}
				pAllowSpillover, pStrictModelPin, pinErr := resolveMemberSpawnPin(topPin, itemPin, p.Model, fmt.Sprintf("pool %q", p.Name))
				if pinErr != nil {
					return nil, "", pinErr
				}
				count := p.N
				if len(p.Tasks) > count {
					count = len(p.Tasks)
				}
				if count <= 0 {
					count = 1
				}
				scoped := p.ScopedPaths
				if len(scoped) == 0 {
					scoped = topScopedPaths
				}
				incDirty := p.IncludeDirtyPaths || topIncludeDirty
				allowDisjoint := p.AllowDisjointDirty || topAllowDisjoint
				pExplicitHK := normalizeHostKindArg(p.HostKind)
				pExplicitReqHK := normalizeHostKindArg(p.RequiredHostKind)
				if pExplicitHK != "" && pExplicitReqHK != "" && pExplicitHK != pExplicitReqHK {
					return nil, "", fmt.Errorf("pool %q specifies conflicting host_kind %q and required_host_kind %q", p.Name, pExplicitHK, pExplicitReqHK)
				}
				pReqHK := nonEmpty(pExplicitReqHK, nonEmpty(pExplicitHK, topRequiredHostKind))
				pPrefHK := nonEmpty(normalizeHostKindArg(p.PreferredHostKind), topPreferredHostKind)
				pProvFam := nonEmpty(swarm.NormalizeProviderFamily(p.ProviderFamily), topProviderFamily)
				poolTransport, poolPeer, hkErr := e.resolveWorkerHostKind(
					ctx,
					nonEmpty(p.Transport, topTransport),
					nonEmpty(p.ComlinkPeer, topComlinkPeer),
					pReqHK,
					pPrefHK,
				)
				if hkErr != nil {
					return nil, "", hkErr
				}
				for i := 0; i < count; i++ {
					mName := p.Name
					if count > 1 || len(p.Tasks) > 1 {
						mName = fmt.Sprintf("%s-%d", p.Name, i+1)
					}
					tName := ""
					brief := p.Brief
					if i < len(p.Tasks) {
						tName = strings.TrimSpace(p.Tasks[i])
						if tName != "" && count > 1 {
							brief = fmt.Sprintf("[Shard %d/%d · Task %q]\n%s", i+1, count, tName, p.Brief)
						}
					}
					strat := p.WitnessStrategy
					if strat == "" {
						strat = topStrategy
					}
					wCnt := p.WitnessCount
					if wCnt <= 0 {
						wCnt = topCount
					}
					expanded = append(expanded, swarm.SpawnMemberRequest{
						Name:                  mName,
						Role:                  p.Role,
						Agent:                 p.Agent,
						QuotaClass:            p.QuotaClass,
						Permissions:           append([]string(nil), p.Permissions...),
						CapabilityTags:        append([]string(nil), p.CapabilityTags...),
						Model:                 p.Model,
						ProviderFamily:        pProvFam,
						Workspace:             nonEmpty(p.Workspace, topWorkspace),
						Transport:             poolTransport,
						HostKind:              pReqHK,
						PreferredHostKind:     pPrefHK,
						ComlinkPeer:           poolPeer,
						PlacementPolicy:       nonEmpty(p.PlacementPolicy, topPlacementPolicy),
						NodeSelector:          nonEmpty(strings.TrimSpace(p.NodeSelector), topNodeSelector),
						PreferredNodeSelector: nonEmpty(strings.TrimSpace(p.PreferredNodeSelector), topPreferredNodeSelector),
						Tolerations:           nonEmpty(strings.TrimSpace(p.Tolerations), topTolerations),
						ForkFrom:              p.ForkFrom,
						PermissionPolicy:      p.PermissionPolicy,
						Brief:                 brief,
						TaskPrefix:            p.TaskPrefix,
						TaskName:              tName,
						Witness:               p.Witness,
						WitnessStrategy:       strat,
						WitnessCount:          wCnt,
						StartParked:           p.StartParked,
						StartImmediate:        p.StartImmediate,
						AllowSpillover:        pAllowSpillover,
						AnnealingMode:         nonEmpty(p.AnnealingMode, topAnnealingMode),
						ExplicitModelPin:      p.ExplicitModelPin,
						StrictModelPin:        pStrictModelPin,
						Subscriptions:         p.Subscriptions,
						ScopedPaths:           scoped,
						IncludeDirtyPaths:     incDirty,
						AllowDisjointDirty:    allowDisjoint,
					})
				}
			}
			mixedReq := swarm.SpawnMembersMixedRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				Members:      expanded,
				WitnessPool:  poolWrap.WitnessPool,
			}
			mems, err := e.Swarms.SpawnMembersMixed(ctx, mixedReq)
			var names []string
			for _, m := range mems {
				tag := "@" + m.Name + "(" + m.Role
				if m.ModelRequested != "" {
					tag += "," + m.ModelRequested
				}
				if m.StartParked {
					tag += ",parked"
				}
				tag += ")"
				names = append(names, tag)
			}
			if err != nil {
				if len(mems) > 0 {
					partial := map[string]any{
						"count":     len(mems),
						"requested": len(expanded),
						"members":   mems,
						"partial":   true,
						"error":     err.Error(),
					}
					txt := fmt.Sprintf("Partially pool-spawned **%d/%d** members (%s) before error.", len(mems), len(expanded), strings.Join(names, ", "))
					return partial, txt, err
				}
				return nil, "", err
			}
			txt := fmt.Sprintf("Pool-spawned **%d** members across %d pools (%s)", len(mems), len(poolWrap.Pools), strings.Join(names, ", "))
			return map[string]any{"count": len(mems), "pools": len(poolWrap.Pools), "members": mems}, txt, nil
		}
	}
	if rawMembers, ok := args["members"]; ok && rawMembers != nil {
		var mixedReq swarm.SpawnMembersMixedRequest
		if err := remarshal(args, &mixedReq); err != nil {
			return nil, "", err
		}
		if len(mixedReq.Members) > 0 {
			mixedReq.SwarmID = swarmID
			mixedReq.CallerConvID = callerConvID
			memberStrategies := extractMemberStrategies(rawMembers)
			memberPrefHK, memberReqHK, memberHostHK, memberProvFam := extractMemberSpawnRoutingHints(rawMembers)
			memberPinFlags := extractMemberPinFlags(rawMembers)
			for i := range mixedReq.Members {
				var itemPin workerSpawnPinFlags
				if i < len(memberPinFlags) {
					itemPin = memberPinFlags[i]
				}
				mAllowSpillover, mStrictModelPin, pinErr := resolveMemberSpawnPin(topPin, itemPin, mixedReq.Members[i].Model, fmt.Sprintf("member %q", mixedReq.Members[i].Name))
				if pinErr != nil {
					return nil, "", pinErr
				}
				strat := topStrategy
				if i < len(memberStrategies) && memberStrategies[i] != "" {
					strat = memberStrategies[i]
				}
				if mixedReq.Members[i].WitnessStrategy == "" && strat != "" {
					mixedReq.Members[i].WitnessStrategy = strat
				}
				if mixedReq.Members[i].WitnessCount <= 0 && topCount > 0 {
					mixedReq.Members[i].WitnessCount = topCount
				}
				mixedReq.Members[i].AllowSpillover = mAllowSpillover
				mixedReq.Members[i].StrictModelPin = mStrictModelPin
				if mixedReq.Members[i].AnnealingMode == "" && topAnnealingMode != "" {
					mixedReq.Members[i].AnnealingMode = topAnnealingMode
				}
				if mixedReq.Members[i].Transport == "" && topTransport != "" {
					mixedReq.Members[i].Transport = topTransport
				}
				if mixedReq.Members[i].ComlinkPeer == "" && topComlinkPeer != "" {
					mixedReq.Members[i].ComlinkPeer = topComlinkPeer
				}
				mPrefHK := topPreferredHostKind
				if i < len(memberPrefHK) && memberPrefHK[i] != "" {
					mPrefHK = memberPrefHK[i]
				}
				mExplicitReq := ""
				if i < len(memberReqHK) {
					mExplicitReq = memberReqHK[i]
				}
				mExplicitHK := normalizeHostKindArg(mixedReq.Members[i].HostKind)
				if i < len(memberHostHK) && memberHostHK[i] != "" {
					mExplicitHK = memberHostHK[i]
				}
				if mExplicitHK != "" && mExplicitReq != "" && mExplicitHK != mExplicitReq {
					return nil, "", fmt.Errorf("member %q specifies conflicting host_kind %q and required_host_kind %q", mixedReq.Members[i].Name, mExplicitHK, mExplicitReq)
				}
				mReqHK := nonEmpty(mExplicitReq, nonEmpty(mExplicitHK, topRequiredHostKind))
				mProvFam := swarm.NormalizeProviderFamily(mixedReq.Members[i].ProviderFamily)
				if i < len(memberProvFam) && memberProvFam[i] != "" {
					mProvFam = memberProvFam[i]
				}
				if mProvFam == "" {
					mProvFam = topProviderFamily
				}
				resolvedTr, resolvedPeer, hkErr := e.resolveWorkerHostKind(ctx, mixedReq.Members[i].Transport, mixedReq.Members[i].ComlinkPeer, mReqHK, mPrefHK)
				if hkErr != nil {
					return nil, "", hkErr
				}
				mixedReq.Members[i].Transport = resolvedTr
				mixedReq.Members[i].ComlinkPeer = resolvedPeer
				mixedReq.Members[i].HostKind = mReqHK
				mixedReq.Members[i].PreferredHostKind = mPrefHK
				mixedReq.Members[i].ProviderFamily = mProvFam
				if mixedReq.Members[i].Workspace == "" && topWorkspace != "" {
					mixedReq.Members[i].Workspace = topWorkspace
				}
				if mixedReq.Members[i].PlacementPolicy == "" && topPlacementPolicy != "" {
					mixedReq.Members[i].PlacementPolicy = topPlacementPolicy
				}
				mixedReq.Members[i].NodeSelector = nonEmpty(strings.TrimSpace(mixedReq.Members[i].NodeSelector), topNodeSelector)
				mixedReq.Members[i].PreferredNodeSelector = nonEmpty(strings.TrimSpace(mixedReq.Members[i].PreferredNodeSelector), topPreferredNodeSelector)
				mixedReq.Members[i].Tolerations = nonEmpty(strings.TrimSpace(mixedReq.Members[i].Tolerations), topTolerations)
				if len(mixedReq.Members[i].ScopedPaths) == 0 && len(topScopedPaths) > 0 {
					mixedReq.Members[i].ScopedPaths = topScopedPaths
				}
				if topIncludeDirty && !mixedReq.Members[i].IncludeDirtyPaths {
					mixedReq.Members[i].IncludeDirtyPaths = true
				}
				if topAllowDisjoint && !mixedReq.Members[i].AllowDisjointDirty {
					mixedReq.Members[i].AllowDisjointDirty = true
				}
				if strat == "all_verifiers" && mixedReq.Members[i].TaskName != "" && mixedReq.Members[i].Witness == "" && len(mixedReq.Members[i].Witnesses) == 0 {
					if vers := e.collectSpawnVerifiers(swarmID, mixedReq.Members, mixedReq.Members[i].Name); len(vers) > 0 {
						mixedReq.Members[i].Witnesses = vers
					}
				}
			}
			mems, err := e.Swarms.SpawnMembersMixed(ctx, mixedReq)
			var names []string
			for _, m := range mems {
				tag := "@" + m.Name + "(" + m.Role
				if m.ModelRequested != "" {
					tag += "," + m.ModelRequested
				}
				if m.StartParked {
					tag += ",parked"
				}
				tag += ")"
				names = append(names, tag)
			}
			if err != nil {
				if len(mems) > 0 {
					partial := map[string]any{
						"count":     len(mems),
						"requested": len(mixedReq.Members),
						"members":   mems,
						"partial":   true,
						"error":     err.Error(),
					}
					txt := fmt.Sprintf("Partially spawned **%d/%d** mixed members (%s) before error.", len(mems), len(mixedReq.Members), strings.Join(names, ", "))
					return partial, txt, err
				}
				return nil, "", err
			}
			txt := fmt.Sprintf("Mixed-spawned **%d** members (%s)", len(mems), strings.Join(names, ", "))
			return map[string]any{"count": len(mems), "members": mems}, txt, nil
		}
	}

	var batchReq swarm.SpawnMemberBatchRequest
	if err := remarshal(args, &batchReq); err != nil {
		return nil, "", err
	}
	batchAllowSpillover, batchStrictModelPin, pinErr := resolveMemberSpawnPin(topPin, workerSpawnPinFlags{}, batchReq.Model, "")
	if pinErr != nil {
		return nil, "", pinErr
	}
	batchReq.AllowSpillover = batchAllowSpillover
	batchReq.StrictModelPin = batchStrictModelPin
	if rawSP, hasSP := args["start_parked"]; hasSP {
		if sp, ok := rawSP.(bool); ok && !sp {
			batchReq.StartImmediate = true
		}
	}
	topWitnesses := strSliceArg(args, "witnesses")
	hasScopedOpts := len(topScopedPaths) > 0 || topIncludeDirty || topAllowDisjoint
	if batchReq.N > 1 || len(batchReq.Tasks) > 1 || (len(batchReq.Tasks) == 1 && len(topWitnesses) == 0 && !hasScopedOpts) {
		resolvedBatchTransport, resolvedBatchPeer, hkErr := e.resolveWorkerHostKind(
			ctx,
			nonEmpty(batchReq.Transport, topTransport),
			nonEmpty(batchReq.ComlinkPeer, topComlinkPeer),
			nonEmpty(normalizeHostKindArg(batchReq.HostKind), topRequiredHostKind),
			nonEmpty(normalizeHostKindArg(batchReq.PreferredHostKind), topPreferredHostKind),
		)
		if hkErr != nil {
			return nil, "", hkErr
		}
		batchReq.Transport = resolvedBatchTransport
		batchReq.ComlinkPeer = resolvedBatchPeer
		batchReq.HostKind = nonEmpty(normalizeHostKindArg(batchReq.HostKind), topRequiredHostKind)
		batchReq.PreferredHostKind = nonEmpty(normalizeHostKindArg(batchReq.PreferredHostKind), topPreferredHostKind)
		batchReq.ProviderFamily = nonEmpty(swarm.NormalizeProviderFamily(batchReq.ProviderFamily), topProviderFamily)
		if len(batchReq.WitnessPool) == 0 && len(topWitnesses) > 0 && (batchReq.N > 1 || len(batchReq.Tasks) > 1) {
			batchReq.WitnessPool = topWitnesses
		}
		var (
			mems []*swarm.MemberRecord
			err  error
		)
		if hasScopedOpts {
			count := len(batchReq.Tasks)
			if count == 0 {
				count = batchReq.N
			}
			if count > swarm.MaxBatchSpawnMembers {
				return nil, "", fmt.Errorf("batch spawn count %d exceeds max %d", count, swarm.MaxBatchSpawnMembers)
			}
			base := strings.TrimSpace(batchReq.Name)
			if len(base) > 22 {
				base = strings.TrimRight(base[:22], "-_")
			}
			if base == "" || strings.EqualFold(base, swarm.RoleCoordinator) || strings.EqualFold(base, "all") {
				return nil, "", fmt.Errorf("invalid base member name %q", batchReq.Name)
			}
			strat := nonEmpty(batchReq.WitnessStrategy, topStrategy)
			wCnt := batchReq.WitnessCount
			if wCnt <= 0 {
				wCnt = topCount
			}
			var allVers []string
			if strings.EqualFold(strat, "all_verifiers") {
				allVers = e.collectSpawnVerifiers(swarmID, nil, "")
			}
			transport := resolvedBatchTransport
			comlinkPeer := resolvedBatchPeer
			expanded := make([]swarm.SpawnMemberRequest, 0, count)
			for i := 0; i < count; i++ {
				tName := ""
				brief := batchReq.Brief
				if i < len(batchReq.Tasks) {
					tName = strings.TrimSpace(batchReq.Tasks[i])
					if tName != "" {
						brief = fmt.Sprintf("[Shard %d/%d · Task %q]\n%s", i+1, count, tName, batchReq.Brief)
					}
				}
				var wList []string
				if strings.EqualFold(strat, "all_verifiers") && tName != "" && batchReq.Witness == "" && len(allVers) > 0 {
					wList = append([]string(nil), allVers...)
				}
				expanded = append(expanded, swarm.SpawnMemberRequest{
					Name:                  fmt.Sprintf("%s-%d", base, i+1),
					Role:                  batchReq.Role,
					Agent:                 batchReq.Agent,
					QuotaClass:            batchReq.QuotaClass,
					Permissions:           append([]string(nil), batchReq.Permissions...),
					CapabilityTags:        append([]string(nil), batchReq.CapabilityTags...),
					Model:                 batchReq.Model,
					ProviderFamily:        batchReq.ProviderFamily,
					Workspace:             batchReq.Workspace,
					Transport:             transport,
					HostKind:              batchReq.HostKind,
					PreferredHostKind:     batchReq.PreferredHostKind,
					ComlinkPeer:           comlinkPeer,
					PlacementPolicy:       nonEmpty(batchReq.PlacementPolicy, topPlacementPolicy),
					NodeSelector:          batchReq.NodeSelector,
					PreferredNodeSelector: batchReq.PreferredNodeSelector,
					Tolerations:           batchReq.Tolerations,
					ForkFrom:              batchReq.ForkFrom,
					PermissionPolicy:      batchReq.PermissionPolicy,
					Brief:                 brief,
					TaskPrefix:            batchReq.TaskPrefix,
					TaskName:              tName,
					Witness:               batchReq.Witness,
					Witnesses:             wList,
					WitnessStrategy:       strat,
					WitnessCount:          wCnt,
					StartParked:           batchReq.StartParked,
					StartImmediate:        batchReq.StartImmediate,
					AllowSpillover:        batchReq.AllowSpillover,
					AnnealingMode:         nonEmpty(batchReq.AnnealingMode, topAnnealingMode),
					ExplicitModelPin:      batchReq.ExplicitModelPin,
					StrictModelPin:        batchReq.StrictModelPin,
					Subscriptions:         append([]string(nil), batchReq.Subscriptions...),
					ScopedPaths:           append([]string(nil), topScopedPaths...),
					IncludeDirtyPaths:     topIncludeDirty,
					AllowDisjointDirty:    topAllowDisjoint,
				})
			}
			mems, err = e.Swarms.SpawnMembersMixed(ctx, swarm.SpawnMembersMixedRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				Members:      expanded,
				WitnessPool:  batchReq.WitnessPool,
			})
		} else {
			batchReq.SwarmID = swarmID
			batchReq.CallerConvID = callerConvID
			if batchReq.PlacementPolicy == "" {
				batchReq.PlacementPolicy = topPlacementPolicy
			}
			mems, err = e.Swarms.SpawnMemberBatch(ctx, batchReq)
		}
		var names []string
		for _, m := range mems {
			names = append(names, "@"+m.Name)
		}
		if err != nil {
			if len(mems) > 0 {
				partial := map[string]any{
					"count":   len(mems),
					"members": mems,
					"partial": true,
					"error":   err.Error(),
				}
				txt := fmt.Sprintf("Partially spawned **%d** members (%s) before error.", len(mems), strings.Join(names, ", "))
				return partial, txt, err
			}
			return nil, "", err
		}
		txt := fmt.Sprintf("Batch spawned **%d** members (%s) — role=%s, model=%s, workspace=%s",
			len(mems), strings.Join(names, ", "), nonEmpty(batchReq.Role, "worker"), nonEmpty(batchReq.Model, "agent default"), nonEmpty(batchReq.Workspace, "inherit"))
		return map[string]any{"count": len(mems), "members": mems}, txt, nil
	}

	var req swarm.SpawnMemberRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	singleAllowSpillover, singleStrictModelPin, pinErr := resolveMemberSpawnPin(topPin, workerSpawnPinFlags{}, req.Model, "")
	if pinErr != nil {
		return nil, "", pinErr
	}
	req.AllowSpillover = singleAllowSpillover
	req.StrictModelPin = singleStrictModelPin
	if req.TaskName == "" && len(batchReq.Tasks) == 1 {
		req.TaskName = batchReq.Tasks[0]
	}
	if req.Witness == "" && len(req.Witnesses) == 0 && len(batchReq.WitnessPool) > 0 {
		req.Witness = batchReq.WitnessPool[0]
	}
	if topStrategy == "all_verifiers" && req.TaskName != "" && req.Witness == "" && len(req.Witnesses) == 0 {
		if vers := e.collectSpawnVerifiers(swarmID, nil, req.Name); len(vers) > 0 {
			req.Witnesses = vers
		}
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	req.PlacementPolicy = nonEmpty(strings.TrimSpace(req.PlacementPolicy), topPlacementPolicy)
	singleReqHK := nonEmpty(topExplicitRequiredHK, nonEmpty(normalizeHostKindArg(req.HostKind), topExplicitHostKind))
	singlePrefHK := nonEmpty(normalizeHostKindArg(req.PreferredHostKind), topPreferredHostKind)
	singleProvFam := nonEmpty(swarm.NormalizeProviderFamily(req.ProviderFamily), topProviderFamily)
	resolvedTransport, resolvedPeer, hkErr := e.resolveWorkerHostKind(ctx, req.Transport, req.ComlinkPeer, singleReqHK, singlePrefHK)
	if hkErr != nil {
		return nil, "", hkErr
	}
	req.Transport = resolvedTransport
	req.ComlinkPeer = resolvedPeer
	req.HostKind = singleReqHK
	req.PreferredHostKind = singlePrefHK
	req.ProviderFamily = singleProvFam
	mem, err := e.Swarms.SpawnMember(ctx, req)
	if err != nil {
		return nil, "", err
	}
	stateNote := mem.State
	if mem.StartParked {
		stateNote = "waiting (start_parked)"
	}
	txt := fmt.Sprintf("Spawned **@%s** (role=%s, agent=%s, model=%s, workspace=%s, state=%s, conv=`%s`, public_id=`%.12s`)",
		mem.Name, mem.Role, mem.Agent, nonEmpty(mem.ModelLabel, "agent default"), mem.WorkspaceMode, stateNote, mem.ConversationID, mem.PublicID)
	if len(mem.Permissions) > 0 {
		txt += fmt.Sprintf("\n- Permissions: `%s`", strings.Join(mem.Permissions, ", "))
	}
	if topPlacementPolicy != "" {
		txt += fmt.Sprintf("\n- Placement policy: `%s`", topPlacementPolicy)
	}
	if mem.Worktree != nil {
		label := "Git worktree"
		if mem.WorkspaceMode == swarm.WorkspaceCoW {
			label = "CoW workspace"
		}
		txt += fmt.Sprintf("\n- %s: `%s` (branch `%s`)", label, mem.Worktree.Path, nonEmpty(mem.Worktree.Branch, "detached"))
	}
	return mem, txt, nil
}

func normalizeHostKindArg(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

func peerHasHostKind(p swarm.FederationPeerInfo, hk string) bool {
	if hk == "" {
		return true
	}
	for _, k := range p.HostKinds {
		if strings.EqualFold(strings.TrimSpace(k), hk) {
			return true
		}
	}
	return false
}

func peerIsOnlineForHostKind(p swarm.FederationPeerInfo) bool {
	if p.Online {
		return true
	}
	st := strings.ToLower(strings.TrimSpace(p.State))
	if st == "offline" || st == "closed" {
		return false
	}
	return p.Eligible
}

func peerMatchesExplicitTarget(p swarm.FederationPeerInfo, target string) bool {
	t := strings.TrimSpace(target)
	if t == "" {
		return false
	}
	for _, cand := range []string{p.PeerNumber, p.PeerShortID, p.HostLabel, p.ProfileName} {
		if c := strings.TrimSpace(cand); c != "" && strings.EqualFold(c, t) {
			return true
		}
	}
	if len(t) >= 8 && strings.HasPrefix(strings.ToLower(strings.TrimSpace(p.PeerNumber)), strings.ToLower(t)) {
		return true
	}
	return false
}

func (e *Executor) resolveWorkerHostKind(ctx context.Context, transport, comlinkPeer, reqHKRaw, prefHKRaw string) (string, string, error) {
	reqHK := normalizeHostKindArg(reqHKRaw)
	prefHK := normalizeHostKindArg(prefHKRaw)
	if reqHK == "" && prefHK == "" {
		return transport, comlinkPeer, nil
	}
	tr := strings.ToLower(strings.TrimSpace(transport))
	peer := strings.TrimSpace(comlinkPeer)
	if reqHK != "" {
		if tr == swarm.TransportLocal || tr == swarm.TransportExec {
			return "", "", fmt.Errorf("required_host_kind %q is incompatible with transport=%q", reqHK, tr)
		}
		if e == nil || e.Swarms == nil {
			return "", "", fmt.Errorf("required_host_kind %q failed: swarm manager unavailable", reqHK)
		}
		deferAuto := e.Swarms.HasProfileHostSelector() && (peer == "" || strings.EqualFold(peer, "auto"))
		minFree := 1
		if deferAuto {
			minFree = 0
		}
		snap, err := e.Swarms.ListFederationPeers(ctx, swarm.FederationPeerQuery{
			RequiredHostKind:  reqHK,
			PreferredHostKind: prefHK,
			RequireOnline:     true,
			MinFreeSlots:      minFree,
		})
		if err != nil {
			return "", "", fmt.Errorf("required_host_kind %q peer lookup failed: %w", reqHK, err)
		}
		if peer == "" || strings.EqualFold(peer, "auto") {
			for _, p := range snap.Peers {
				canDeferFull := deferAuto && p.IneligibleReason == "insufficient_free_slots"
				if (p.Eligible || canDeferFull) && peerIsOnlineForHostKind(p) && peerHasHostKind(p, reqHK) {
					if chosen := nonEmpty(strings.TrimSpace(p.PeerNumber), strings.TrimSpace(p.PeerShortID)); chosen != "" {
						// Defer concrete peer choice to per-member profile scoring when available so
						// batch/pool spawns spread across all matching peers (including oversubscribed
						// queueing when all matching peers are full) instead of hard-pinning snap.Peers[0].
						if e.Swarms.HasProfileHostSelector() {
							return nonEmpty(transport, swarm.TransportComlink), "auto", nil
						}
						return transport, chosen, nil
					}
				}
			}
			return "", "", fmt.Errorf("no eligible online Comlink peer with required_host_kind=%q and >=1 free slot", reqHK)
		}
		for _, p := range snap.Peers {
			if peerMatchesExplicitTarget(p, peer) && peerIsOnlineForHostKind(p) && peerHasHostKind(p, reqHK) {
				return transport, peer, nil
			}
		}
		return "", "", fmt.Errorf("comlink_peer %q is not an online peer advertising required_host_kind=%q", peer, reqHK)
	}
	if tr == swarm.TransportLocal || tr == swarm.TransportExec {
		return transport, comlinkPeer, nil
	}
	if peer != "" && !strings.EqualFold(peer, "auto") {
		return transport, comlinkPeer, nil
	}
	if e == nil || e.Swarms == nil {
		return transport, comlinkPeer, nil
	}
	if e.Swarms.HasProfileHostSelector() {
		return transport, comlinkPeer, nil
	}
	snap, err := e.Swarms.ListFederationPeers(ctx, swarm.FederationPeerQuery{
		PreferredHostKind: prefHK,
		RequireOnline:     true,
		MinFreeSlots:      1,
	})
	if err != nil {
		return transport, comlinkPeer, nil
	}
	for _, p := range snap.Peers {
		if p.Eligible && peerIsOnlineForHostKind(p) && peerHasHostKind(p, prefHK) {
			if chosen := nonEmpty(strings.TrimSpace(p.PeerNumber), strings.TrimSpace(p.PeerShortID)); chosen != "" {
				return transport, chosen, nil
			}
		}
	}
	return transport, comlinkPeer, nil
}

func extractMemberSpawnRoutingHints(raw any) (pref, req, host, provFam []string) {
	extract := func(m map[string]any, i int) {
		pref[i] = normalizeHostKindArg(strArg(m, "preferred_host_kind"))
		req[i] = normalizeHostKindArg(strArg(m, "required_host_kind"))
		host[i] = normalizeHostKindArg(strArg(m, "host_kind"))
		provFam[i] = swarm.NormalizeProviderFamily(strArg(m, "provider_family"))
	}
	switch list := raw.(type) {
	case []any:
		pref = make([]string, len(list))
		req = make([]string, len(list))
		host = make([]string, len(list))
		provFam = make([]string, len(list))
		for i, el := range list {
			if m, ok := el.(map[string]any); ok {
				extract(m, i)
			}
		}
	case []map[string]any:
		pref = make([]string, len(list))
		req = make([]string, len(list))
		host = make([]string, len(list))
		provFam = make([]string, len(list))
		for i, m := range list {
			extract(m, i)
		}
	}
	return pref, req, host, provFam
}

func extractMemberStrategies(raw any) []string {
	var out []string
	switch list := raw.(type) {
	case []any:
		out = make([]string, len(list))
		for i, el := range list {
			if m, ok := el.(map[string]any); ok {
				out[i] = strings.ToLower(strArg(m, "witness_strategy"))
			}
		}
	case []map[string]any:
		out = make([]string, len(list))
		for i, m := range list {
			out[i] = strings.ToLower(strArg(m, "witness_strategy"))
		}
	}
	return out
}

type workerSpawnPinFlags struct {
	allowSpillover    bool
	hasAllowSpillover bool
	strictModelPin    bool
	hasStrictModelPin bool
}

func boolArgPresence(m map[string]any, key string) (val bool, present bool) {
	if m == nil {
		return false, false
	}
	raw, ok := m[key]
	if !ok || raw == nil {
		return false, false
	}
	b, ok := raw.(bool)
	if !ok {
		return false, false
	}
	return b, true
}

func readWorkerSpawnPinFlags(m map[string]any) workerSpawnPinFlags {
	allow, hasAllow := boolArgPresence(m, "allow_spillover")
	strict, hasStrict := boolArgPresence(m, "strict_model_pin")
	return workerSpawnPinFlags{
		allowSpillover:    allow,
		hasAllowSpillover: hasAllow,
		strictModelPin:    strict,
		hasStrictModelPin: hasStrict,
	}
}

func extractMemberPinFlags(raw any) []workerSpawnPinFlags {
	var out []workerSpawnPinFlags
	switch list := raw.(type) {
	case []any:
		out = make([]workerSpawnPinFlags, len(list))
		for i, el := range list {
			if m, ok := el.(map[string]any); ok {
				out[i] = readWorkerSpawnPinFlags(m)
			}
		}
	case []map[string]any:
		out = make([]workerSpawnPinFlags, len(list))
		for i, m := range list {
			out[i] = readWorkerSpawnPinFlags(m)
		}
	}
	return out
}

func isConcreteNonAutoModel(model string) bool {
	raw := strings.TrimSpace(model)
	if raw == "" {
		return false
	}
	if strings.EqualFold(raw, "auto") || strings.HasPrefix(strings.ToLower(raw), "auto:") {
		return false
	}
	return true
}

func resolveMemberSpawnPin(top, item workerSpawnPinFlags, model, label string) (allowSpillover, strictModelPin bool, err error) {
	effAllow := top.allowSpillover
	hasEffAllow := top.hasAllowSpillover
	if item.hasAllowSpillover {
		effAllow = item.allowSpillover
		hasEffAllow = true
	}
	effStrict := top.strictModelPin
	if item.hasStrictModelPin {
		effStrict = item.strictModelPin
	}
	if effStrict && effAllow {
		if label != "" {
			return false, false, fmt.Errorf("%s: strict_model_pin and allow_spillover are mutually exclusive", label)
		}
		return false, false, fmt.Errorf("strict_model_pin and allow_spillover are mutually exclusive")
	}
	if hasEffAllow && !effAllow && isConcreteNonAutoModel(model) {
		effStrict = true
	}
	return effAllow, effStrict, nil
}

func (e *Executor) collectSpawnVerifiers(swarmID string, pending []swarm.SpawnMemberRequest, exclude string) []string {
	seen := make(map[string]bool)
	excl := strings.ToLower(strings.TrimSpace(exclude))
	var out []string
	add := func(name string) {
		n := strings.ToLower(strings.TrimSpace(name))
		if n == "" || n == excl || seen[n] {
			return
		}
		seen[n] = true
		out = append(out, n)
	}
	if snap, ok := e.Swarms.GetSwarm(swarmID); ok {
		for _, mem := range snap.Members {
			if mem != nil && mem.Role == swarm.RoleVerifier && mem.State != swarm.MemberStateKilled {
				add(mem.Name)
			}
		}
	}
	for _, mr := range pending {
		if strings.EqualFold(strings.TrimSpace(mr.Role), swarm.RoleVerifier) {
			add(mr.Name)
		}
	}
	sort.Strings(out)
	return out
}

func (e *Executor) dispatchWorkerManage(ctx context.Context, swarmID, callerConvID string, args map[string]any) (any, string, error) {
	action := strings.ToLower(strArg(args, "action"))
	switch action {
	case "models":
		if e.LS == nil {
			return nil, "", errors.New("language server unavailable")
		}
		models, err := e.LS.GetModels(ctx)
		if err != nil {
			return nil, "", err
		}
		var b strings.Builder
		b.WriteString("Available models:\n")
		for _, m := range models {
			if m.Disabled {
				continue
			}
			fmt.Fprintf(&b, "- **%s** (`%s`)", m.Label, m.ModelEnum)
			if m.QuotaKnown {
				fmt.Fprintf(&b, " — quota %.0f%%", m.QuotaPct)
			} else {
				b.WriteString(" — quota unavailable")
			}
			if len(m.AliasHints) > 0 {
				fmt.Fprintf(&b, " (aliases: %s)", strings.Join(m.AliasHints, ", "))
			}
			if len(m.SupportedReasoningEfforts) > 0 {
				fmt.Fprintf(&b, " (reasoning efforts: %s)", strings.Join(m.SupportedReasoningEfforts, ", "))
			}
			if tag := swarm.ModelRoleTag(m); tag != "" {
				fmt.Fprintf(&b, " [%s]", tag)
			}
			b.WriteString("\n")
		}
		return map[string]any{"models": models}, b.String(), nil

	case "switch_model", "model":
		if names := strSliceArg(args, "names"); len(names) > 0 {
			if single := strArg(args, "name"); single != "" && !slices.Contains(names, single) {
				names = append(names, single)
			}
			model := strArg(args, "model")
			var switched []*swarm.MemberRecord
			var errs []string
			for _, n := range names {
				mem, err := e.Swarms.SwitchModel(ctx, swarmID, callerConvID, n, model)
				if err != nil {
					errs = append(errs, fmt.Sprintf("%s: %v", n, err))
					continue
				}
				switched = append(switched, mem)
			}
			if len(switched) == 0 && len(errs) > 0 {
				return nil, "", fmt.Errorf("batch switch_model failed for all %d member(s): %s", len(names), strings.Join(errs, "; "))
			}
			txt := fmt.Sprintf("Batch switch_model: switched %d/%d member(s) to %s", len(switched), len(names), model)
			if len(errs) > 0 {
				txt += fmt.Sprintf("; %d error(s): %s", len(errs), strings.Join(errs, "; "))
			}
			return map[string]any{"switched": switched, "errors": errs}, txt, nil
		}
		mem, err := e.Swarms.SwitchModel(ctx, swarmID, callerConvID, strArg(args, "name"), strArg(args, "model"))
		if err != nil {
			return nil, "", err
		}
		return mem, fmt.Sprintf("Switched @%s to %s (`%s`)", mem.Name, mem.ModelLabel, mem.ModelEnum), nil

	case "kill":
		names := strSliceArg(args, "names")
		killAll := boolArg(args, "kill_all")
		killRole := strArg(args, "kill_role")
		force := boolArg(args, "force")
		cascade := true
		if rawCascade, hasCascade := args["cascade"]; hasCascade && rawCascade != nil {
			cascade = boolArg(args, "cascade")
		}
		if len(names) > 0 || killAll || killRole != "" {
			if single := strArg(args, "name"); single != "" {
				names = append(names, single)
			}
			res, err := e.Swarms.KillMembersBatch(ctx, swarm.KillMembersBatchRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				Names:        names,
				KillAll:      killAll,
				KillRole:     killRole,
				Force:        force,
			})
			if err != nil {
				return res, "", err
			}
			var prunedChildren []string
			if cascade && len(res.Killed) > 0 {
				var kMembers []string
				for _, kr := range res.Killed {
					if kr != nil && kr.Member != nil {
						kMembers = append(kMembers, kr.Member.Name)
					}
				}
				prunedChildren = e.pruneChildrenForMembers(ctx, swarmID, callerConvID, kMembers)
			}
			var b strings.Builder
			if len(res.Killed) == 0 {
				b.WriteString("Batch kill: 0 members terminated.")
			} else {
				var kNames []string
				for _, kr := range res.Killed {
					if kr != nil && kr.Member != nil {
						kNames = append(kNames, "@"+kr.Member.Name)
					}
				}
				fmt.Fprintf(&b, "Batch killed **%d** member(s): %s.", len(res.Killed), strings.Join(kNames, ", "))
				for _, kr := range res.Killed {
					if kr != nil && kr.Member != nil && kr.ArchivedTranscript != "" {
						fmt.Fprintf(&b, "\n- @%s archived_transcript: `%s`", kr.Member.Name, kr.ArchivedTranscript)
					}
				}
			}
			if len(prunedChildren) > 0 {
				fmt.Fprintf(&b, "\nCascaded prune to %d child swarm(s): %s", len(prunedChildren), strings.Join(prunedChildren, ", "))
			}
			if len(res.Errors) > 0 {
				fmt.Fprintf(&b, "\nErrors (%d): %s", len(res.Errors), strings.Join(res.Errors, "; "))
			}
			return res, b.String(), nil
		}
		res, err := e.Swarms.KillMember(ctx, swarmID, callerConvID, strArg(args, "name"), force)
		if err != nil {
			return res, "", err
		}
		var prunedChildren []string
		if cascade && res.Member != nil {
			prunedChildren = e.pruneChildrenForMembers(ctx, swarmID, callerConvID, []string{res.Member.Name})
		}
		txt := fmt.Sprintf("Killed @%s cleanly.", res.Member.Name)
		if res.ArchivedTranscript != "" {
			txt += fmt.Sprintf(" Archived transcript: `%s`", res.ArchivedTranscript)
		}
		if len(prunedChildren) > 0 {
			txt += fmt.Sprintf(" Cascaded prune to child swarm(s): %s.", strings.Join(prunedChildren, ", "))
		}
		return res, txt, nil

	case "finish":
		if strings.TrimSpace(callerConvID) == "" {
			return nil, "", errors.New("only @coordinator (or an ancestor @coordinator) may finish or cancel a swarm")
		}
		killMembers := boolArg(args, "kill_members")
		cascade := true
		if rawCascade, hasCascade := args["cascade"]; hasCascade && rawCascade != nil {
			cascade = boolArg(args, "cascade")
		}
		force := boolArg(args, "force")
		snap, err := e.Swarms.FinishSwarmWithForce(ctx, swarmID, callerConvID, strArg(args, "status"), killMembers, cascade, force)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Swarm `%s` marked **%s**", snap.SwarmID, snap.Status)
		if killMembers {
			txt += " (all non-coordinator members killed cleanly)"
		}
		if cascade {
			txt += " (cascade=true)"
		}
		if force {
			txt += " (force=true)"
		}
		txt += "."
		if adv := linkedWorktreeCloseoutAdvice(snap); adv != "" {
			txt += "\n\n" + adv
		}
		return snap, txt, nil

	case "prune":
		if strings.TrimSpace(callerConvID) == "" {
			return nil, "", errors.New("only child @coordinator or an ancestor @coordinator may prune a child swarm")
		}
		targetChildID := nonEmpty(strArg(args, "child_swarm_id"), swarmID)
		keepPartial := true
		if rawKP, hasKP := args["keep_partial"]; hasKP && rawKP != nil {
			keepPartial = boolArg(args, "keep_partial")
		}
		snap, err := e.Swarms.PruneChildSwarm(ctx, callerConvID, targetChildID, strArg(args, "reason"), keepPartial)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Pruned child swarm `%s` (status=%s, keep_partial=%t, reason=%q).",
			snap.SwarmID, snap.Status, keepPartial, snap.PruneReason)
		return snap, txt, nil

	case "merge_child":
		if strings.TrimSpace(callerConvID) == "" {
			return nil, "", errors.New("only @coordinator (or an ancestor @coordinator) may merge child worktrees")
		}
		allowDisjoint := true
		if rawADD, hasADD := args["allow_disjoint_dirty"]; hasADD && rawADD != nil {
			allowDisjoint = boolArg(args, "allow_disjoint_dirty")
		}
		wtInfo, err := e.Swarms.MergeChildWorktreeWithOptions(ctx, swarmID, callerConvID, strArg(args, "name"), strArg(args, "child_swarm_id"), worktree.MergeOptions{
			AllowDisjointDirty: allowDisjoint,
		})
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Merged child worktree `%s` (branch `%s`) into parent worktree.", wtInfo.Path, wtInfo.Branch)
		return wtInfo, txt, nil

	case "dismiss_attention":
		if strings.TrimSpace(callerConvID) == "" {
			return nil, "", errors.New("only @coordinator (or an ancestor @coordinator) may dismiss attention events")
		}
		ev, err := e.Swarms.DismissSwarmAttention(swarmID, callerConvID, strArg(args, "event_id"), strArg(args, "reason"))
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Dismissed attention event `%s` (%s): %s", ev.ID, ev.Kind, ev.Summary)
		return ev, txt, nil

	case "swap_stalled_witness":
		if strings.TrimSpace(callerConvID) == "" {
			return nil, "", errors.New("only healer or @coordinator may invoke swap_stalled_witness")
		}
		if snap, ok := e.Swarms.GetSwarm(swarmID); ok && snap != nil && (snap.Lineage == nil || snap.Lineage.ParentSwarmID == "") && snap.CoordinatorConvID != callerConvID {
			for _, mem := range snap.Members {
				if mem != nil && mem.ConversationID == callerConvID && mem.Role != swarm.RoleHealer && mem.Role != swarm.RoleCoordinator {
					return nil, "", fmt.Errorf("only healer or coordinator may invoke attenuated recovery actions (caller=@%s role=%q)", mem.Name, mem.Role)
				}
			}
		}
		topReasonCode := strArg(args, "reason_code")
		topEvidenceRef := strArg(args, "evidence_ref")
		topReason := strArg(args, "reason")
		if rawSwaps, ok := args["swaps"].([]any); ok && len(rawSwaps) > 0 {
			var results []*swarm.SwapStalledWitnessResult
			var errs, lines []string
			for i, raw := range rawSwaps {
				item, _ := raw.(map[string]any)
				taskName, stalled := strArg(item, "task_name"), strArg(item, "stalled_witness")
				if taskName == "" || stalled == "" {
					errs = append(errs, fmt.Sprintf("swaps[%d]: task_name and stalled_witness are required", i))
					continue
				}
				reasonCode, rcErr := parseWitnessSwapReasonCode(nonEmpty(strArg(item, "reason_code"), topReasonCode))
				if rcErr != nil {
					errs = append(errs, fmt.Sprintf("swaps[%d]: %v", i, rcErr))
					continue
				}
				res, err := e.Swarms.SwapStalledWitness(ctx, swarm.SwapStalledWitnessRequest{
					SwarmID:            swarmID,
					CallerConvID:       callerConvID,
					TaskName:           taskName,
					StalledWitness:     stalled,
					ReplacementWitness: strArg(item, "replacement_witness"),
					Reason:             nonEmpty(strArg(item, "reason"), topReason),
					InPlaceSlot:        true,
					ReasonCode:         reasonCode,
					EvidenceRef:        nonEmpty(strArg(item, "evidence_ref"), topEvidenceRef),
				})
				if err != nil {
					errs = append(errs, fmt.Sprintf("%s: %v", taskName, err))
					continue
				}
				results = append(results, res)
				lines = append(lines, fmt.Sprintf("%s: @%s -> @%s (reason=%s, gen %d -> %d)", res.Task.Name, res.StalledWitness, res.ReplacementWitness, reasonCode, res.PriorGeneration, res.NewGeneration))
			}
			if len(results) == 0 && len(errs) > 0 {
				return nil, "", fmt.Errorf("batch swap_stalled_witness failed for all %d swap(s): %s", len(rawSwaps), strings.Join(errs, "; "))
			}
			txt := fmt.Sprintf("Batch swap_stalled_witness: swapped %d/%d: %s", len(results), len(rawSwaps), strings.Join(lines, ", "))
			if len(errs) > 0 {
				txt += fmt.Sprintf("; %d error(s): %s", len(errs), strings.Join(errs, "; "))
			}
			return map[string]any{"swapped": results, "errors": errs}, txt, nil
		}
		reasonCode, rcErr := parseWitnessSwapReasonCode(topReasonCode)
		if rcErr != nil {
			return nil, "", rcErr
		}
		res, err := e.Swarms.SwapStalledWitness(ctx, swarm.SwapStalledWitnessRequest{
			SwarmID:            swarmID,
			CallerConvID:       callerConvID,
			TaskName:           strArg(args, "task_name"),
			StalledWitness:     strArg(args, "stalled_witness"),
			ReplacementWitness: strArg(args, "replacement_witness"),
			Reason:             topReason,
			InPlaceSlot:        true,
			ReasonCode:         reasonCode,
			EvidenceRef:        topEvidenceRef,
		})
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Swapped witness @%s -> @%s on task %q (reason_code=%s, in_place_slot=true, gen %d -> %d; receipt=%s).",
			res.StalledWitness, res.ReplacementWitness, res.Task.Name, reasonCode, res.PriorGeneration, res.NewGeneration, shortReceiptHash(res.Receipt.ReceiptHash))
		return res, txt, nil

	case "break_review_pin_livelock":
		if strings.TrimSpace(callerConvID) == "" {
			return nil, "", errors.New("only healer or @coordinator may invoke break_review_pin_livelock")
		}
		res, err := e.Swarms.BreakReviewPinLivelock(ctx, swarm.BreakReviewPinLivelockRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			TaskName:     strArg(args, "task_name"),
			Reason:       strArg(args, "reason"),
		})
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Dropped contested review_pin on task %q (paths=%s, unblocked=%s; receipt=%s).",
			res.Task.Name, strings.Join(res.DroppedPaths, ","), nonEmpty(strings.Join(res.UnblockedWriters, ","), "none"), shortReceiptHash(res.Receipt.ReceiptHash))
		return res, txt, nil

	default:
		return nil, "", fmt.Errorf("unknown nex_worker_manage action %q (want models, switch_model, kill, finish, prune, merge_child, dismiss_attention, swap_stalled_witness, or break_review_pin_livelock)", action)
	}
}

func (e *Executor) pruneChildrenForMembers(ctx context.Context, parentSwarmID, callerConvID string, members []string) []string {
	if len(members) == 0 {
		return nil
	}
	snap, ok := e.Swarms.GetSwarm(parentSwarmID)
	if !ok || snap == nil {
		return nil
	}
	killedSet := make(map[string]bool, len(members))
	for _, m := range members {
		killedSet[strings.ToLower(strings.TrimSpace(m))] = true
	}
	seenChild := make(map[string]bool)
	var childIDs []string
	for _, t := range snap.Tasks {
		if t == nil || !killedSet[t.Assignee] {
			continue
		}
		if t.DelegatedChildSwarmID != "" && !seenChild[t.DelegatedChildSwarmID] {
			seenChild[t.DelegatedChildSwarmID] = true
			childIDs = append(childIDs, t.DelegatedChildSwarmID)
		}
		for _, cid := range t.ChildSwarmIDs {
			if cid != "" && !seenChild[cid] {
				seenChild[cid] = true
				childIDs = append(childIDs, cid)
			}
		}
	}
	var pruned []string
	for _, cid := range childIDs {
		cs, ok := e.Swarms.GetSwarm(cid)
		if !ok || cs == nil || cs.Status != swarm.SwarmStatusActive {
			continue
		}
		if _, err := e.Swarms.PruneChildSwarm(ctx, callerConvID, cid, "parent_member_killed", true); err == nil {
			pruned = append(pruned, cid)
		}
	}
	return pruned
}

func validateNestedPlacementPolicies(args map[string]any, key string) error {
	raw, ok := args[key]
	if !ok || raw == nil {
		return nil
	}
	validateItem := func(idx int, m map[string]any) error {
		if m == nil {
			return nil
		}
		norm, err := validatePlacementPolicyArg(strArg(m, "placement_policy"))
		if err != nil {
			return fmt.Errorf("%s[%d]: %w", key, idx, err)
		}
		if norm != "" {
			m["placement_policy"] = norm
		}
		return nil
	}
	switch list := raw.(type) {
	case []any:
		for i, el := range list {
			if m, ok := el.(map[string]any); ok {
				if err := validateItem(i, m); err != nil {
					return err
				}
			}
		}
	case []map[string]any:
		for i, m := range list {
			if err := validateItem(i, m); err != nil {
				return err
			}
		}
	}
	return nil
}

func parseWitnessSwapReasonCode(raw string) (nex.AssignmentTransitionReason, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(nex.TransitionReasonConfirmedTerminalLoss):
		return nex.TransitionReasonConfirmedTerminalLoss, nil
	case string(nex.TransitionReasonExplicitRelease):
		return nex.TransitionReasonExplicitRelease, nil
	case string(nex.TransitionReasonAuthorizedRevocation):
		return nex.TransitionReasonAuthorizedRevocation, nil
	case "":
		return "", errors.New("reason_code is required for swap_stalled_witness (want confirmed_terminal_loss, explicit_release, or authorized_revocation; elapsed time alone never authorizes swap)")
	default:
		return "", fmt.Errorf("invalid reason_code %q for swap_stalled_witness (want confirmed_terminal_loss, explicit_release, or authorized_revocation)", raw)
	}
}

func linkedWorktreeCloseoutAdvice(snap *swarm.SwarmSnapshot) string {
	if snap == nil {
		return ""
	}
	var linked []string
	add := func(raw string) {
		p := normalizeVerifyWorkspaceDir(raw)
		if p != "" && activeconv.IsLinkedGitWorktree(p) && !slices.Contains(linked, p) {
			linked = append(linked, p)
		}
	}
	for _, uri := range snap.WorkspaceURIs {
		add(uri)
	}
	for _, mem := range snap.Members {
		if mem != nil && mem.Worktree != nil {
			add(mem.Worktree.Path)
		}
	}
	if len(linked) == 0 {
		return ""
	}
	sort.Strings(linked)
	return activeconv.MergedWorktreeAdvice(linked...)
}
