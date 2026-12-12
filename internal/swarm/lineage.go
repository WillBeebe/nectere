package swarm

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nectere/internal/worktree"
	"github.com/WillBeebe/nexum/v3/chargeledger"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// DelegationGrantDomain domain-separates Ed25519 signatures on parent -> child DelegationGrants.
	DelegationGrantDomain = "nectere/delegation/v1"
	// ChildRollupDomain domain-separates Ed25519 signatures on ChildSwarmProofRollups.
	ChildRollupDomain = "nectere/rollup/v1"

	maxDescendantWorkersJSONBytes         = 64 * 1024
	childRollupWorkersEncodingGzipJSON    = "gzip+json"
	maxDescendantWorkersV2Count           = 65536
	maxDescendantWorkersDecompressedBytes = 8 << 20  // 8 MiB anti-zip-bomb cap covering up to 65,536 64-hex pubkey IDs
	maxRemoteArchiveDecompressedBytes     = 64 << 20 // 64 MiB anti-zip-bomb limit
	defaultProtocolTokenResourceLimit     = uint64(1) << 50
)

// MaxLocalActiveFromEnv returns the daemon's per-host local active conversation
// ceiling (NECTERE_MAX_LOCAL_ACTIVE, default 64, clamped to [1, 1000]).
// Strictly bounds non-parked, non-comlink local running conversations (separate from MaxTreeMembers).
func MaxLocalActiveFromEnv() int {
	raw := strings.TrimSpace(os.Getenv(EnvMaxLocalActive))
	if raw == "" {
		return DefaultMaxLocalActive
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return DefaultMaxLocalActive
	}
	if v > HardMaxLocalActive {
		return HardMaxLocalActive
	}
	return v
}

func (m *Manager) nowForLineage() time.Time {
	if m != nil {
		if fnPtr := m.lineageClockAtomic.Load(); fnPtr != nil && *fnPtr != nil {
			return (*fnPtr)()
		}
		if m.lineageClockNow != nil {
			return m.lineageClockNow()
		}
	}
	return time.Now()
}

// --- Post-unlock effects (strict lock hierarchy: Manager.mu -> ls.mu -> leaf locks) ---

type convMembershipAdd struct {
	convID     string
	membership ConvMembership
}

type convMembershipRemove struct {
	convID  string
	swarmID string
}

type poolAutoScaleReq struct {
	poolSwarmID string
	family      string
}

type staleWakeCancel struct {
	swarmID    string
	memberName string
	seq        uint64
}

type postUnlockEffects struct {
	convAdds     []convMembershipAdd
	convRemoves  []convMembershipRemove
	autoScales   []poolAutoScaleReq
	cancelRemote []*RemoteTaskCancelRequest
	cancelStale  []staleWakeCancel
}

func (e *postUnlockEffects) empty() bool {
	return e == nil || (len(e.convAdds) == 0 && len(e.convRemoves) == 0 && len(e.autoScales) == 0 && len(e.cancelRemote) == 0 && len(e.cancelStale) == 0)
}

func (ls *liveSwarm) queueSurgeryCancelEffectsLocked(swarmID string, remote *RemoteTaskCancelRequest, staleSeq uint64, staleMembers []string) {
	if ls == nil {
		return
	}
	if remote != nil {
		cp := *remote
		ls.pendingEffects.cancelRemote = append(ls.pendingEffects.cancelRemote, &cp)
	}
	if staleSeq > 0 && len(staleMembers) > 0 {
		sid := nonEmpty(swarmID, ls.swarmID)
		for _, mn := range staleMembers {
			if mn != "" {
				ls.pendingEffects.cancelStale = append(ls.pendingEffects.cancelStale, staleWakeCancel{
					swarmID:    sid,
					memberName: mn,
					seq:        staleSeq,
				})
			}
		}
	}
}

func (ls *liveSwarm) queueConvMembershipAddLocked(convID string, cm ConvMembership) {
	if ls == nil || strings.TrimSpace(convID) == "" || cm.SwarmID == "" {
		return
	}
	ls.pendingEffects.convAdds = append(ls.pendingEffects.convAdds, convMembershipAdd{
		convID:     convID,
		membership: cm,
	})
}

func (ls *liveSwarm) queueConvMembershipRemoveLocked(convID, swarmID string) {
	if ls == nil || strings.TrimSpace(convID) == "" || swarmID == "" {
		return
	}
	ls.pendingEffects.convRemoves = append(ls.pendingEffects.convRemoves, convMembershipRemove{
		convID:  convID,
		swarmID: swarmID,
	})
}

func (ls *liveSwarm) queuePoolAutoScaleLocked(poolSwarmID, family string) {
	if ls == nil || poolSwarmID == "" || family == "" {
		return
	}
	for _, existing := range ls.pendingEffects.autoScales {
		if existing.poolSwarmID == poolSwarmID && existing.family == family {
			return
		}
	}
	ls.pendingEffects.autoScales = append(ls.pendingEffects.autoScales, poolAutoScaleReq{
		poolSwarmID: poolSwarmID,
		family:      family,
	})
}

func (ls *liveSwarm) takePostUnlockEffectsLocked() postUnlockEffects {
	if ls == nil {
		return postUnlockEffects{}
	}
	out := ls.pendingEffects
	ls.pendingEffects = postUnlockEffects{}
	return out
}

// runPostUnlockEffects executes collected Manager.byConv mutations and asynchronous
// pool verifier auto-scaling strictly AFTER releasing ls.mu.
func (m *Manager) runPostUnlockEffects(eff postUnlockEffects) {
	if m == nil || eff.empty() {
		return
	}
	if len(eff.convAdds) > 0 || len(eff.convRemoves) > 0 {
		m.mu.Lock()
		for _, rm := range eff.convRemoves {
			m.removeConvMembershipLocked(rm.convID, rm.swarmID)
		}
		for _, add := range eff.convAdds {
			m.addConvMembershipLocked(add.convID, add.membership)
		}
		m.mu.Unlock()
	}
	for _, sc := range eff.autoScales {
		if m.closing.Load() {
			break
		}
		req := sc
		m.asyncWG.Add(1)
		go func() {
			defer m.asyncWG.Done()
			m.autoScalePoolVerifierAsync(req.poolSwarmID, req.family)
		}()
	}
	if m.waker != nil {
		for _, cw := range eff.cancelStale {
			m.waker.CancelStale(cw.swarmID, cw.memberName, cw.seq)
		}
	}
	for _, rr := range eff.cancelRemote {
		if rr != nil {
			_ = m.cancelRemoteTask(context.Background(), *rr)
		}
	}
}

// --- 1:N Conversation -> Swarm Membership Index & ResolveTargetSwarm ---

func sortConvMemberships(list []ConvMembership) {
	sort.Slice(list, func(i, j int) bool {
		if list[i].Depth != list[j].Depth {
			return list[i].Depth < list[j].Depth
		}
		return list[i].SwarmID < list[j].SwarmID
	})
}

func (m *Manager) addConvMembershipLocked(convID string, cm ConvMembership) {
	convID = strings.TrimSpace(convID)
	if convID == "" || cm.SwarmID == "" {
		return
	}
	list := m.byConv[convID]
	replaced := false
	for i := range list {
		if list[i].SwarmID == cm.SwarmID {
			list[i] = cm
			replaced = true
			break
		}
	}
	if !replaced {
		list = append(list, cm)
	}
	sortConvMemberships(list)
	m.byConv[convID] = list
}

func (m *Manager) addConvMembership(convID string, cm ConvMembership) {
	if m == nil || strings.TrimSpace(convID) == "" || cm.SwarmID == "" {
		return
	}
	m.mu.Lock()
	m.addConvMembershipLocked(convID, cm)
	m.mu.Unlock()
}

func (m *Manager) removeConvMembershipLocked(convID, swarmID string) {
	convID = strings.TrimSpace(convID)
	if convID == "" || swarmID == "" {
		return
	}
	list := m.byConv[convID]
	if len(list) == 0 {
		return
	}
	out := list[:0]
	for _, cm := range list {
		if cm.SwarmID != swarmID {
			out = append(out, cm)
		}
	}
	if len(out) == 0 {
		delete(m.byConv, convID)
		return
	}
	sortConvMemberships(out)
	m.byConv[convID] = out
}

func (m *Manager) removeConvMembership(convID, swarmID string) {
	if m == nil || strings.TrimSpace(convID) == "" || swarmID == "" {
		return
	}
	m.mu.Lock()
	m.removeConvMembershipLocked(convID, swarmID)
	m.mu.Unlock()
}

func (m *Manager) removeSwarmFromByConv(swarmID string, convIDs []string) {
	if m == nil || swarmID == "" || len(convIDs) == 0 {
		return
	}
	m.mu.Lock()
	for _, cid := range convIDs {
		m.removeConvMembershipLocked(cid, swarmID)
	}
	m.mu.Unlock()
}

// MembershipsForConversation returns all active swarm memberships for convID,
// deterministically sorted by (Depth asc, SwarmID asc).
func (m *Manager) MembershipsForConversation(convID string) []ConvMembership {
	if m == nil || strings.TrimSpace(convID) == "" {
		return nil
	}
	m.mu.RLock()
	raw := m.byConv[convID]
	var out []ConvMembership
	for _, cm := range raw {
		if ls := m.swarms[cm.SwarmID]; ls != nil && ls.active.Load() {
			out = append(out, cm)
		}
	}
	m.mu.RUnlock()
	sortConvMemberships(out)
	return out
}

// AllMembershipsForConversation returns all tracked memberships (active and historical)
// for convID, sorted by (Depth asc, SwarmID asc).
func (m *Manager) AllMembershipsForConversation(convID string) []ConvMembership {
	if m == nil || strings.TrimSpace(convID) == "" {
		return nil
	}
	m.mu.RLock()
	out := slices.Clone(m.byConv[convID])
	m.mu.RUnlock()
	sortConvMemberships(out)
	return out
}

// activeMembershipCount counts how many active swarms currently include convID
// using only Manager.mu.RLock() + atomic ls.active (never acquires ls.mu).
func (m *Manager) activeMembershipCount(convID string) int {
	if m == nil || strings.TrimSpace(convID) == "" {
		return 0
	}
	m.mu.RLock()
	raw := m.byConv[convID]
	count := 0
	for _, cm := range raw {
		if ls := m.swarms[cm.SwarmID]; ls != nil && ls.active.Load() {
			count++
		}
	}
	m.mu.RUnlock()
	return count
}

// isCoordinatorOrAncestor reports whether callerConvID is ls's own @coordinator
// OR an ancestor swarm's @coordinator (via immutable Lineage.LineageConvIDs).
// Acquires ONLY ls.mu.RLock() — zero parent locks or Manager.mu acquired.
func (m *Manager) isCoordinatorOrAncestor(ls *liveSwarm, callerConvID string) bool {
	if ls == nil || strings.TrimSpace(callerConvID) == "" {
		return false
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if ls.state == nil {
		return false
	}
	if ls.state.CoordinatorConvID == callerConvID {
		return true
	}
	if ls.state.Lineage != nil && slices.Contains(ls.state.Lineage.LineageConvIDs, callerConvID) {
		return true
	}
	return false
}

func isReadOnlyToolAction(toolName, action string) bool {
	t := strings.ToLower(strings.TrimSpace(toolName))
	a := strings.ToLower(strings.TrimSpace(action))
	switch t {
	case "nex_swarm_status", "nex_board_read", "nex_artifact_read", "nex_blackboard_query", "nex_proof_export", "nex_federation_peers":
		return true
	case "nex_worker_manage":
		return a == "models"
	default:
		return false
	}
}

func isCoordinatorOnlyToolAction(toolName, action string) bool {
	t := strings.ToLower(strings.TrimSpace(toolName))
	a := strings.ToLower(strings.TrimSpace(action))
	switch t {
	case "nex_task_create",
		"nex_worker_spawn",
		"nex_accord_open",
		"nex_accord_resolve",
		"nex_accord_promote",
		"nex_task_resolve",
		"nex_accord_attest",
		"nex_external_effect",
		"nex_budget_transfer",
		"nex_steer":
		return true
	case "nex_accord_propose":
		return a == "close_proposals" || a == "close"
	case "nex_worker_manage":
		switch a {
		case "finish", "kill", "prune", "merge_child", "switch_model", "dismiss_attention", "swap_stalled_witness", "break_review_pin_livelock":
			return true
		}
	}
	return false
}

// ResolveTargetSwarm deterministically resolves the target swarm ID for a tool call
// across multi-swarm memberships enforcing the 4-step precedence in Plan §2.2:
//  1. Explicit swarm_id (must be enrolled, read-only, or pass isCoordinatorOrAncestor for finish/prune/kill/merge_child).
//  2. Unique match on task_name or gate_id across caller's active memberships.
//  3. Coordinator-only tools/actions -> unique active swarm where caller holds RoleCoordinator
//     (nex_work_report -> unique active swarm where caller holds RoleWorker), failing closed on ambiguity.
//  4. Single active membership fallback (with read-only historical fallback when zero active memberships exist).
func (m *Manager) ResolveTargetSwarm(convID, explicitSwarmID, toolName, action, taskName, gateID string) (string, error) {
	if m == nil {
		return "", errors.New("swarm manager unavailable")
	}
	convID = strings.TrimSpace(convID)
	explicitSwarmID = strings.TrimSpace(explicitSwarmID)
	tool := strings.ToLower(strings.TrimSpace(toolName))
	act := strings.ToLower(strings.TrimSpace(action))
	cleanTask := sanitizeName(taskName)
	rawTask := strings.TrimSpace(taskName)
	cleanGate := sanitizeName(gateID)

	// Step 1: Explicit swarm_id.
	if explicitSwarmID != "" {
		ls, err := m.getLiveShallow(explicitSwarmID)
		if err != nil {
			return "", err
		}
		if isReadOnlyToolAction(tool, act) {
			return explicitSwarmID, nil
		}
		if convID == "" {
			return "", errors.New("caller_conv_id is required for non-read-only operations on explicit swarm_id")
		}
		enrolled := false
		ls.mu.RLock()
		if ls.state != nil {
			for _, mem := range ls.state.Members {
				if mem != nil && mem.ConversationID == convID {
					enrolled = true
					break
				}
			}
		}
		ls.mu.RUnlock()
		if enrolled {
			return explicitSwarmID, nil
		}
		if tool == "nex_external_effect" ||
			tool == "nex_budget_transfer" ||
			tool == "nex_steer" ||
			(tool == "nex_worker_manage" && (act == "finish" || act == "prune" || act == "kill" || act == "merge_child" || act == "dismiss_attention" || act == "swap_stalled_witness" || act == "break_review_pin_livelock")) {
			if m.isCoordinatorOrAncestor(ls, convID) {
				return explicitSwarmID, nil
			}
		}
		return "", fmt.Errorf("conversation %q is not authorized for %s on swarm %q", convID, nonEmpty(toolName, "operation"), explicitSwarmID)
	}

	if convID == "" {
		return "", errors.New("swarm_id or caller_conv_id is required")
	}

	activeMems := m.MembershipsForConversation(convID)

	// Step 2: Unique match on task_name or gate_id across caller's active memberships.
	if len(activeMems) > 0 && (cleanTask != "" || cleanGate != "") {
		var matches []string
		for _, cm := range activeMems {
			ls, err := m.getLiveShallow(cm.SwarmID)
			if err != nil {
				continue
			}
			matched := false
			ls.mu.RLock()
			if ls.state != nil {
				if cleanTask != "" {
					if _, ok := ls.state.Tasks[cleanTask]; ok {
						matched = true
					} else if rawTask != "" {
						if _, ok := ls.state.Tasks[rawTask]; ok {
							matched = true
						}
					}
				}
				if !matched && cleanGate != "" {
					if _, ok := ls.state.Accords[cleanGate]; ok {
						matched = true
					}
				}
			}
			ls.mu.RUnlock()
			if matched {
				matches = append(matches, cm.SwarmID)
			}
		}
		if len(matches) == 1 {
			return matches[0], nil
		}
		if len(matches) > 1 {
			return "", fmt.Errorf("ambiguous target for %s (task=%q gate=%q) across multiple active swarms %v; specify explicit swarm_id",
				nonEmpty(toolName, "tool"), taskName, gateID, matches)
		}
	}

	// Step 3: Role-scoped auto-routing for coordinator-only tools/actions and nex_work_report.
	if len(activeMems) > 0 {
		if isCoordinatorOnlyToolAction(tool, act) {
			var coordSwarms []string
			for _, cm := range activeMems {
				if cm.Role == RoleCoordinator {
					coordSwarms = append(coordSwarms, cm.SwarmID)
				}
			}
			// For task creation / worker spawning, allow RolePlanner if caller coordinates 0 swarms.
			if len(coordSwarms) == 0 && (tool == "nex_task_create" || tool == "nex_worker_spawn") {
				for _, cm := range activeMems {
					if cm.Role == RolePlanner {
						coordSwarms = append(coordSwarms, cm.SwarmID)
					}
				}
			}
			// For healer attenuated recovery verbs, allow RoleHealer if caller coordinates 0 swarms.
			if len(coordSwarms) == 0 && tool == "nex_worker_manage" && (act == "swap_stalled_witness" || act == "break_review_pin_livelock") {
				for _, cm := range activeMems {
					if cm.Role == RoleHealer {
						coordSwarms = append(coordSwarms, cm.SwarmID)
					}
				}
			}
			// For nex_external_effect, allow RoleActuator or explicitly capability-scoped
			// non-verifier members if caller coordinates 0 swarms.
			if len(coordSwarms) == 0 && tool == "nex_external_effect" {
				for _, cm := range activeMems {
					if cm.Role == RoleVerifier {
						continue
					}
					if cm.Role == RoleActuator {
						coordSwarms = append(coordSwarms, cm.SwarmID)
						continue
					}
					if ls, err := m.getLiveShallow(cm.SwarmID); err == nil && ls != nil {
						ls.mu.RLock()
						var mem *MemberRecord
						if ls.state != nil {
							mem = ls.state.Members[cm.MemberName]
						}
						allowed := MemberCanInvokeExternalEffect(mem, "")
						ls.mu.RUnlock()
						if allowed {
							coordSwarms = append(coordSwarms, cm.SwarmID)
						}
					}
				}
			}
			// For NX-4 chargeledger budget transfers, allow RoleBroker / RoleOperator if caller coordinates 0 swarms.
			if len(coordSwarms) == 0 && tool == "nex_budget_transfer" {
				for _, cm := range activeMems {
					if cm.Role == RoleBroker || cm.Role == RoleOperator {
						coordSwarms = append(coordSwarms, cm.SwarmID)
					}
				}
			}
			// For NX-4 steering, allow RoleOperator if caller coordinates 0 swarms.
			if len(coordSwarms) == 0 && tool == "nex_steer" {
				for _, cm := range activeMems {
					if cm.Role == RoleOperator {
						coordSwarms = append(coordSwarms, cm.SwarmID)
					}
				}
			}
			if len(coordSwarms) == 1 {
				return coordSwarms[0], nil
			}
			if len(coordSwarms) > 1 {
				return "", fmt.Errorf("ambiguous coordinator target for %s across %d active swarms %v; specify explicit swarm_id",
					toolName, len(coordSwarms), coordSwarms)
			}
			if len(activeMems) > 1 {
				ids := make([]string, 0, len(activeMems))
				for _, cm := range activeMems {
					ids = append(ids, fmt.Sprintf("%s(%s)", cm.SwarmID, cm.Role))
				}
				return "", fmt.Errorf("%s requires coordinator authority, but caller is not @coordinator in any active swarm (%s); specify explicit swarm_id",
					toolName, strings.Join(ids, ", "))
			}
		} else if tool == "nex_work_report" {
			var workerSwarms []string
			for _, cm := range activeMems {
				if cm.Role == RoleWorker {
					workerSwarms = append(workerSwarms, cm.SwarmID)
				}
			}
			if len(workerSwarms) == 1 {
				return workerSwarms[0], nil
			}
			if len(workerSwarms) > 1 {
				return "", fmt.Errorf("ambiguous worker target for nex_work_report across %d active swarms %v; specify explicit swarm_id",
					len(workerSwarms), workerSwarms)
			}
		}
	}

	// Step 4: Single active membership fallback.
	if len(activeMems) == 1 {
		return activeMems[0].SwarmID, nil
	}
	if len(activeMems) > 1 {
		ids := make([]string, 0, len(activeMems))
		for _, cm := range activeMems {
			ids = append(ids, fmt.Sprintf("%s(d=%d,%s)", cm.SwarmID, cm.Depth, cm.Role))
		}
		return "", fmt.Errorf("caller is enrolled in %d active swarms (%s); specify explicit swarm_id",
			len(activeMems), strings.Join(ids, ", "))
	}

	// Historical fallback for completed swarms (preserving backward compatibility on read-only/post-finish calls).
	allMems := m.AllMembershipsForConversation(convID)
	if len(allMems) > 0 {
		return allMems[len(allMems)-1].SwarmID, nil
	}
	return "", errors.New("swarm_id not found for conversation (call nex_swarm_init first)")
}

// --- RecursionPolicy Defaults & Monotonic Narrowing ---

func defaultRecursionPolicy() RecursionPolicy {
	return RecursionPolicy{
		MaxDepth:             DefaultMaxRecursionDepth,
		MaxChildrenPerNode:   DefaultMaxChildrenPerNode,
		MaxActiveSwarms:      DefaultMaxActiveSwarmsPerTree,
		MaxTreeMembers:       DefaultMaxTreeMembers,
		MaxConcurrentActive:  DefaultMaxConcurrentActive,
		MaxCostTierRank:      0,
		DefaultChildShareBps: DefaultChildBudgetShareBps,
		IdleTTLSeconds:       DefaultIdleTTLSeconds,
		TTLSeconds:           DefaultChildTTLSeconds,
		AllowParallelBranch:  false,
	}
}

func clampRecursionPolicy(p RecursionPolicy) RecursionPolicy {
	out := p
	if out.MaxDepth <= 0 {
		out.MaxDepth = DefaultMaxRecursionDepth
	} else if out.MaxDepth > HardMaxRecursionDepth {
		out.MaxDepth = HardMaxRecursionDepth
	}
	if out.MaxChildrenPerNode <= 0 {
		out.MaxChildrenPerNode = DefaultMaxChildrenPerNode
	} else if out.MaxChildrenPerNode > HardMaxChildrenPerNode {
		out.MaxChildrenPerNode = HardMaxChildrenPerNode
	}
	if out.MaxActiveSwarms <= 0 {
		out.MaxActiveSwarms = DefaultMaxActiveSwarmsPerTree
	} else if out.MaxActiveSwarms > HardMaxActiveSwarmsPerTree {
		out.MaxActiveSwarms = HardMaxActiveSwarmsPerTree
	}
	if out.MaxTreeMembers <= 0 {
		out.MaxTreeMembers = DefaultMaxTreeMembers
	} else if out.MaxTreeMembers > HardMaxTreeMembers {
		out.MaxTreeMembers = HardMaxTreeMembers
	}
	if out.MaxConcurrentActive <= 0 {
		out.MaxConcurrentActive = DefaultMaxConcurrentActive
	} else if out.MaxConcurrentActive > HardMaxConcurrentActive {
		out.MaxConcurrentActive = HardMaxConcurrentActive
	}
	if out.MaxCostTierRank < 0 {
		out.MaxCostTierRank = 0
	} else if out.MaxCostTierRank > 4 {
		out.MaxCostTierRank = 4
	}
	if out.DefaultChildShareBps > 10000 {
		out.DefaultChildShareBps = 10000
	}
	if out.IdleTTLSeconds < 0 {
		out.IdleTTLSeconds = 0
	} else if out.IdleTTLSeconds == 0 {
		out.IdleTTLSeconds = DefaultIdleTTLSeconds
	}
	if out.TTLSeconds < 0 {
		out.TTLSeconds = 0
	}
	return out
}

func effectiveRecursionPolicy(p *RecursionPolicy) RecursionPolicy {
	if p == nil {
		return defaultRecursionPolicy()
	}
	return clampRecursionPolicy(*p)
}

// narrowRecursionPolicy monotonically narrows requested against parent and hard
// ceilings (a child can never widen any recursion bound beyond its parent).
func narrowRecursionPolicy(parent, requested RecursionPolicy) RecursionPolicy {
	p := clampRecursionPolicy(parent)
	out := p

	if requested.MaxDepth > 0 && requested.MaxDepth < out.MaxDepth {
		out.MaxDepth = requested.MaxDepth
	}
	if requested.MaxChildrenPerNode > 0 && requested.MaxChildrenPerNode < out.MaxChildrenPerNode {
		out.MaxChildrenPerNode = requested.MaxChildrenPerNode
	}
	if requested.MaxActiveSwarms > 0 && requested.MaxActiveSwarms < out.MaxActiveSwarms {
		out.MaxActiveSwarms = requested.MaxActiveSwarms
	}
	if requested.MaxTreeMembers > 0 && requested.MaxTreeMembers < out.MaxTreeMembers {
		out.MaxTreeMembers = requested.MaxTreeMembers
	}
	if requested.MaxConcurrentActive > 0 && requested.MaxConcurrentActive < out.MaxConcurrentActive {
		out.MaxConcurrentActive = requested.MaxConcurrentActive
	}
	if requested.MaxCostTierRank > 0 {
		reqRank := requested.MaxCostTierRank
		if reqRank > 4 {
			reqRank = 4
		}
		if out.MaxCostTierRank == 0 || reqRank < out.MaxCostTierRank {
			out.MaxCostTierRank = reqRank
		}
	}
	if requested.DefaultChildShareBps > 0 {
		reqBps := requested.DefaultChildShareBps
		if reqBps > 10000 {
			reqBps = 10000
		}
		if out.DefaultChildShareBps == 0 || reqBps < out.DefaultChildShareBps {
			out.DefaultChildShareBps = reqBps
		}
	}
	if requested.IdleTTLSeconds > 0 && (out.IdleTTLSeconds == 0 || requested.IdleTTLSeconds < out.IdleTTLSeconds) {
		out.IdleTTLSeconds = requested.IdleTTLSeconds
	}
	if requested.TTLSeconds > 0 {
		if out.TTLSeconds == 0 || requested.TTLSeconds < out.TTLSeconds {
			out.TTLSeconds = requested.TTLSeconds
		}
	}
	out.AllowParallelBranch = p.AllowParallelBranch && requested.AllowParallelBranch
	return out
}

// --- DelegationGrant Signing & Verification ---

func randomNonceHex(numBytes int) (string, error) {
	b := make([]byte, numBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func delegationGrantPreimage(g DelegationGrant) DelegationGrant {
	pre := g
	pre.SignatureHex = ""
	pre.PathEnvelope = slices.Clone(g.PathEnvelope)
	return pre
}

// DelegationGrantHash computes the deterministic SHA-256 commitment hash over a
// signed DelegationGrant (committed directly into child GoalSpec.ConstraintsHash).
func DelegationGrantHash(g DelegationGrant) string {
	return nex.Hash(g)
}

func emitLineageCryptoOutcome(action string, d time.Duration, ok bool) {
	outcome := "error"
	if ok {
		outcome = "ok"
	}
	ms := d.Milliseconds()
	if ms < 0 {
		ms = 0
	}
	telemetry.Default().Emit(telemetry.Event{
		Component:  "nexum",
		Action:     action,
		Outcome:    outcome,
		DurationMs: ms,
	})
}

func signDelegationGrant(vault *KeyVault, signerMember string, g DelegationGrant) (DelegationGrant, string, error) {
	signed, hash, dur, err := signDelegationGrantNoEmit(vault, signerMember, g)
	emitLineageCryptoOutcome("delegation_sign", dur, err == nil)
	return signed, hash, err
}

// signDelegationGrantNoEmit signs g and returns elapsed duration without emitting sink
// telemetry callbacks, allowing callers that hold ls.mu to emit strictly after unlock.
func signDelegationGrantNoEmit(vault *KeyVault, signerMember string, g DelegationGrant) (retGrant DelegationGrant, retHash string, retDur time.Duration, retErr error) {
	start := time.Now()
	defer func() {
		retDur = time.Since(start)
	}()
	if vault == nil {
		return DelegationGrant{}, "", 0, errors.New("nil keyvault for DelegationGrant signing")
	}
	if g.Version == 0 {
		g.Version = 1
	}
	if g.Nonce == "" {
		nonce, err := randomNonceHex(16)
		if err != nil {
			return DelegationGrant{}, "", 0, fmt.Errorf("generate delegation nonce: %w", err)
		}
		g.Nonce = nonce
	}
	if g.IssuedAtUTC == "" {
		g.IssuedAtUTC = time.Now().UTC().Format(time.RFC3339Nano)
	}
	pub, ok, err := vault.PublicKey(signerMember)
	if err != nil || !ok {
		return DelegationGrant{}, "", 0, fmt.Errorf("delegation signer @%s public key unavailable: %v", signerMember, err)
	}
	g.ParentAuthorityPub = pub
	g.ParentAuthority = pub.ID()
	pre := delegationGrantPreimage(g)
	sig, err := vault.SignDomain(signerMember, DelegationGrantDomain, pre)
	if err != nil {
		return DelegationGrant{}, "", 0, fmt.Errorf("sign DelegationGrant: %w", err)
	}
	g.SignatureHex = hex.EncodeToString(sig)
	return g, DelegationGrantHash(g), 0, nil
}

// VerifyDelegationGrant verifies a signed parent -> child DelegationGrant offline
// (exported for t7b_comlink_daemon_wiring and VerifySwarmTree).
func VerifyDelegationGrant(g *DelegationGrant, expectedParentPub *nex.Public, now time.Time) error {
	return verifyDelegationGrant(g, expectedParentPub, now)
}

func verifyDelegationGrant(g *DelegationGrant, expectedParentPub *nex.Public, now time.Time) (retErr error) {
	start := time.Now()
	defer func() {
		emitLineageCryptoOutcome("delegation_verify", time.Since(start), retErr == nil)
	}()
	if g == nil {
		return errors.New("delegation grant is nil")
	}
	if g.Version != 1 {
		return fmt.Errorf("unsupported delegation grant version %d", g.Version)
	}
	if len(g.Nonce) != 32 {
		return fmt.Errorf("invalid delegation grant nonce length %d (want 32 hex chars)", len(g.Nonce))
	}
	if _, err := hex.DecodeString(g.Nonce); err != nil {
		return fmt.Errorf("invalid delegation grant nonce hex: %w", err)
	}
	if g.RootSwarmID == "" || g.ParentSwarmID == "" || g.ParentGoalID == "" ||
		g.ParentTaskID == "" || g.ChildSwarmID == "" || g.DelegatePubID == "" ||
		g.ParentAuthority == "" || g.IssuedAtUTC == "" || g.SignatureHex == "" {
		return errors.New("delegation grant missing required identity or lineage fields")
	}
	if g.ParentGeneration == 0 {
		return errors.New("delegation grant parent_generation must be >= 1")
	}
	if g.Depth < 1 || g.Depth > HardMaxRecursionDepth {
		return fmt.Errorf("delegation grant depth %d out of range [1..%d]", g.Depth, HardMaxRecursionDepth)
	}
	if g.Depth == 1 && g.ParentSwarmID != g.RootSwarmID {
		return fmt.Errorf("depth-1 delegation grant parent_swarm_id=%q != root_swarm_id=%q", g.ParentSwarmID, g.RootSwarmID)
	}
	if err := g.ParentAuthorityPub.Validate(); err != nil {
		return fmt.Errorf("invalid parent_authority_pub: %w", err)
	}
	if g.ParentAuthorityPub.ID() != g.ParentAuthority {
		return fmt.Errorf("delegation grant parent_authority %s does not match parent_authority_pub.ID() %s",
			g.ParentAuthority, g.ParentAuthorityPub.ID())
	}
	if expectedParentPub != nil && g.ParentAuthorityPub.ID() != expectedParentPub.ID() {
		return fmt.Errorf("delegation grant authority %s does not match expected parent authority %s",
			g.ParentAuthorityPub.ID(), expectedParentPub.ID())
	}
	issuedAt, err := time.Parse(time.RFC3339Nano, g.IssuedAtUTC)
	if err != nil {
		return fmt.Errorf("invalid delegation grant issued_at_utc: %w", err)
	}
	if g.ExpiresAtUTC != "" {
		expAt, err := time.Parse(time.RFC3339Nano, g.ExpiresAtUTC)
		if err != nil {
			return fmt.Errorf("invalid delegation grant expires_at_utc: %w", err)
		}
		if expAt.Before(issuedAt) {
			return errors.New("delegation grant expires_at_utc precedes issued_at_utc")
		}
		if !now.IsZero() && now.After(expAt) {
			return fmt.Errorf("delegation grant expired at %s", g.ExpiresAtUTC)
		}
	}
	if g.Policy.MaxDepth > HardMaxRecursionDepth || g.Policy.MaxChildrenPerNode > HardMaxChildrenPerNode ||
		g.Policy.MaxActiveSwarms > HardMaxActiveSwarmsPerTree || g.Policy.MaxTreeMembers > HardMaxTreeMembers ||
		g.Policy.MaxConcurrentActive > HardMaxConcurrentActive || g.Policy.DefaultChildShareBps > 10000 {
		return errors.New("delegation grant recursion policy exceeds hard ceilings")
	}
	if g.Depth > g.Policy.MaxDepth && g.Policy.MaxDepth > 0 {
		return fmt.Errorf("delegation grant depth %d exceeds policy max_depth %d", g.Depth, g.Policy.MaxDepth)
	}
	if len(g.PathEnvelope) > 0 {
		if _, err := ValidatePathEnvelope(g.PathEnvelope, nil); err != nil {
			return fmt.Errorf("delegation grant path_envelope invalid: %w", err)
		}
	}
	sigBytes, err := hex.DecodeString(g.SignatureHex)
	if err != nil {
		return fmt.Errorf("invalid delegation grant signature hex: %w", err)
	}
	pre := delegationGrantPreimage(*g)
	if err := nex.Verify(g.ParentAuthorityPub, DelegationGrantDomain, pre, sigBytes); err != nil {
		return fmt.Errorf("delegation grant Ed25519 signature verification failed: %w", err)
	}
	return nil
}

// VerifyGrantChain verifies an ancestor grant chain terminating at leafGrant
// from depth 1..leaf.Depth, checking monotonic policy/envelope narrowing and
// unbroken delegate -> parent authority linkage.
func VerifyGrantChain(chain []DelegationGrant, leaf *DelegationGrant, rootPub *nex.Public, now time.Time) error {
	return verifyGrantChain(chain, leaf, rootPub, now)
}

func verifyGrantChain(chain []DelegationGrant, leaf *DelegationGrant, rootPub *nex.Public, now time.Time) error {
	if leaf == nil {
		return errors.New("leaf delegation grant is nil")
	}
	links := make([]DelegationGrant, 0, len(chain)+1)
	links = append(links, chain...)
	if len(links) == 0 || links[len(links)-1].ChildSwarmID != leaf.ChildSwarmID {
		links = append(links, *leaf)
	} else if DelegationGrantHash(links[len(links)-1]) != DelegationGrantHash(*leaf) {
		return errors.New("grant_chain tail does not match leaf delegation grant")
	}
	if len(links) != leaf.Depth {
		return fmt.Errorf("grant_chain length %d does not match leaf depth %d", len(links), leaf.Depth)
	}
	for i := range links {
		cur := &links[i]
		var expectedPub *nex.Public
		if i == 0 {
			expectedPub = rootPub
		}
		if err := verifyDelegationGrant(cur, expectedPub, now); err != nil {
			return fmt.Errorf("grant_chain[%d] (child=%s): %w", i, cur.ChildSwarmID, err)
		}
		if cur.Depth != i+1 {
			return fmt.Errorf("grant_chain[%d] depth=%d want %d", i, cur.Depth, i+1)
		}
		if cur.RootSwarmID != leaf.RootSwarmID {
			return fmt.Errorf("grant_chain[%d] root_swarm_id=%q != %q", i, cur.RootSwarmID, leaf.RootSwarmID)
		}
		if i == 0 && cur.ParentSwarmID != cur.RootSwarmID {
			return fmt.Errorf("grant_chain[0] parent_swarm_id=%q != root_swarm_id=%q", cur.ParentSwarmID, cur.RootSwarmID)
		}
		if i > 0 {
			prev := &links[i-1]
			if cur.ParentSwarmID != prev.ChildSwarmID {
				return fmt.Errorf("grant_chain[%d] parent_swarm_id=%q != prev child %q", i, cur.ParentSwarmID, prev.ChildSwarmID)
			}
			if cur.ParentAuthority != prev.DelegatePubID {
				return fmt.Errorf("grant_chain[%d] parent_authority=%s != prev delegate %s", i, cur.ParentAuthority, prev.DelegatePubID)
			}
			if len(prev.PathEnvelope) > 0 {
				if len(cur.PathEnvelope) == 0 {
					return fmt.Errorf("grant_chain[%d] dropped parent path_envelope %v", i, prev.PathEnvelope)
				}
				if _, err := ValidatePathEnvelope(cur.PathEnvelope, prev.PathEnvelope); err != nil {
					return fmt.Errorf("grant_chain[%d] path_envelope widens parent: %w", i, err)
				}
			}
			if cur.Policy.MaxDepth > prev.Policy.MaxDepth ||
				cur.Policy.MaxChildrenPerNode > prev.Policy.MaxChildrenPerNode ||
				cur.Policy.MaxActiveSwarms > prev.Policy.MaxActiveSwarms ||
				cur.Policy.MaxTreeMembers > prev.Policy.MaxTreeMembers ||
				cur.Policy.MaxConcurrentActive > prev.Policy.MaxConcurrentActive ||
				(prev.Policy.MaxCostTierRank > 0 && (cur.Policy.MaxCostTierRank == 0 || cur.Policy.MaxCostTierRank > prev.Policy.MaxCostTierRank)) ||
				(!prev.Policy.AllowParallelBranch && cur.Policy.AllowParallelBranch) {
				return fmt.Errorf("grant_chain[%d] widens parent recursion policy", i)
			}
		}
	}
	return nil
}

// --- Leaf-Locked Per-Host Local Active Conversation Index (NECTERE_MAX_LOCAL_ACTIVE) ---

// localActiveIndex tracks strictly non-parked, non-comlink local running conversations
// across the daemon under a strict leaf lock (never acquires Manager.mu or ls.mu).
type localActiveIndex struct {
	mu      sync.Mutex
	byConv  map[string]map[string]struct{} // convID -> set of "swarmID:key"
	bySwarm map[string]map[string]struct{} // swarmID -> set of convID
}

func newLocalActiveIndex() *localActiveIndex {
	return &localActiveIndex{
		byConv:  make(map[string]map[string]struct{}),
		bySwarm: make(map[string]map[string]struct{}),
	}
}

func isLocalActiveConvEligible(convID, transport string) bool {
	if strings.TrimSpace(convID) == "" || transport == TransportComlink || transport == TransportExec || activeconv.IsSyntheticConvID(convID) {
		return false
	}
	return true
}

func (idx *localActiveIndex) TryAcquire(swarmID, convID, key string, limit int) bool {
	if idx == nil || !isLocalActiveConvEligible(convID, TransportLocal) {
		return true
	}
	if limit <= 0 {
		limit = DefaultMaxLocalActive
	}
	fullKey := swarmID + ":" + key
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if refs, exists := idx.byConv[convID]; exists {
		refs[fullKey] = struct{}{}
		idx.addSwarmRefLocked(swarmID, convID)
		return true
	}
	if len(idx.byConv) >= limit {
		return false
	}
	idx.byConv[convID] = map[string]struct{}{fullKey: {}}
	idx.addSwarmRefLocked(swarmID, convID)
	return true
}

func (idx *localActiveIndex) Release(swarmID, convID, key string) {
	if idx == nil || strings.TrimSpace(convID) == "" {
		return
	}
	fullKey := swarmID + ":" + key
	idx.mu.Lock()
	defer idx.mu.Unlock()
	refs := idx.byConv[convID]
	if refs == nil {
		return
	}
	delete(refs, fullKey)
	if len(refs) == 0 {
		delete(idx.byConv, convID)
		if sw := idx.bySwarm[swarmID]; sw != nil {
			delete(sw, convID)
			if len(sw) == 0 {
				delete(idx.bySwarm, swarmID)
			}
		}
	}
}

func (idx *localActiveIndex) ReleaseSwarm(swarmID string) {
	if idx == nil || swarmID == "" {
		return
	}
	prefix := swarmID + ":"
	idx.mu.Lock()
	defer idx.mu.Unlock()
	convs := idx.bySwarm[swarmID]
	for cid := range convs {
		refs := idx.byConv[cid]
		for k := range refs {
			if strings.HasPrefix(k, prefix) {
				delete(refs, k)
			}
		}
		if len(refs) == 0 {
			delete(idx.byConv, cid)
		}
	}
	delete(idx.bySwarm, swarmID)
}

func (idx *localActiveIndex) Count() int {
	if idx == nil {
		return 0
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	return len(idx.byConv)
}

func (idx *localActiveIndex) addSwarmRefLocked(swarmID, convID string) {
	sw := idx.bySwarm[swarmID]
	if sw == nil {
		sw = make(map[string]struct{})
		idx.bySwarm[swarmID] = sw
	}
	sw[convID] = struct{}{}
}

// --- Leaf-Locked Per-Root Tree Tracker ---

type poolVerifierInfo struct {
	Name             string
	ConvID           string
	ForkSourceConvID string
	ForkRootConvID   string
	PublicID         string
	ModelEnum        string
	ModelLabel       string
	ModelRequested   string
	ModelFamily      string
	CostTier         string
	Transport        string
	ComlinkPeer      string
	ComlinkCallID    string
	InFlight         int
	ReviewsCompleted int
	Killed           bool
}

type childBudgetCap struct {
	BaselineTokens    uint64
	OptionalCapTokens uint64
	OptionalCapUnits  uint64
	UsedWeightedUnits uint64
	Convs             map[string]struct{}
}

// SlotReservation is an atomic tree-member slot reservation returned by
// reserveTreeMemberSlots. Call Commit(swarmID, uniqueID) once the member's
// ConversationID/remote ID is materialized, and defer Release() on every error exit.
type SlotReservation struct {
	tracker   *rootTreeTracker
	mu        sync.Mutex
	remaining int
}

// Commit converts 1 reserved slot into a ref-counted uniqueID membership in swarmID.
func (r *SlotReservation) Commit(swarmID, uniqueID string) {
	if r == nil || r.tracker == nil {
		return
	}
	r.mu.Lock()
	if r.remaining <= 0 {
		r.mu.Unlock()
		return
	}
	r.remaining--
	r.mu.Unlock()
	r.tracker.commitSlot(swarmID, uniqueID)
}

// Release returns all uncommitted slots back to the rootTreeTracker (idempotent).
func (r *SlotReservation) Release() {
	if r == nil || r.tracker == nil {
		return
	}
	r.mu.Lock()
	rem := r.remaining
	r.remaining = 0
	r.mu.Unlock()
	if rem > 0 {
		r.tracker.releasePendingSlots(rem)
	}
}

// rootTreeTracker is a per-root-tree leaf-locked coordinator for TreeBudget,
// unique-ConversationID slot reservations, active swarm ceilings, child-spawn
// rate limiting, runaway-branch circuit breaking, lock-free subtree activity
// timestamps, IdleTTL pause accounting, and lazy verifier pool metadata.
// Strict lock invariant: rootTreeTracker.mu NEVER acquires Manager.mu or any ls.mu.
type rootTreeTracker struct {
	mu                  sync.RWMutex
	rootSwarmID         string
	maxTreeMembers      int
	maxActiveSwarms     int
	maxConcurrentActive int

	// Unique member & active swarm accounting
	memberRefs      map[string]map[string]struct{} // uniqueID -> set of swarmIDs
	pendingSlots    int
	activeSwarms    map[string]struct{}
	activeExecConvs map[string]map[string]struct{} // uniqueID -> set of "swarmID:taskName"

	// Immutable parent topology + lock-free atomic activity timestamps
	parentID             map[string]string
	lastActivityUnixNano map[string]*atomic.Int64
	swarmActivityMirrors map[string]*atomic.Int64 // mirrors liveSwarm.lastActivityUnixNano

	// IdleTTL pause-aware accrual state
	idleAccrued     map[string]time.Duration
	idleLastSeenAct map[string]int64
	idleLastPollAt  map[string]time.Time

	// Shared root TreeBudget pool + NX-4 chargeledger ScopeLedger + optional child caps + O(1) incremental token cache
	budget             TreeBudget
	scopeLedger        *chargeledger.ScopeLedger
	childCaps          map[string]*childBudgetCap
	remoteTokens       map[string]uint64
	treeConvs          map[string]struct{}
	cachedRemoteTokens uint64
	cachedLocalTokens  uint64
	localConvTokens    map[string]uint64
	pendingLocalConvs  map[string]struct{}
	syncedUT           *UsageTracker
	syncedUTEpoch      uint64

	// Child-spawn token bucket (burst 20, refill 10/sec)
	bucketTokens float64
	bucketBurst  float64
	bucketRefill float64
	bucketLast   time.Time

	// Per-parent runaway-branch breaker (>=10 consecutive 0-task exits in 10s)
	parentFailTimes    map[string][]time.Time
	parentBreakerUntil map[string]time.Time

	// Leaf verifierPoolState mirror (zero parent ls.mu or Manager.mu on child witness selection)
	poolVaults        map[string]*KeyVault
	poolCoordConv     map[string]string
	poolVerifiers     map[string]map[string]*poolVerifierInfo
	poolScaleInFlight map[string]*atomic.Bool
	poolScaleLastAt   map[string]time.Time
}

func newRootTreeTracker(rootSwarmID string, policy RecursionPolicy, budget TreeBudget, now time.Time) *rootTreeTracker {
	p := clampRecursionPolicy(policy)
	if now.IsZero() {
		now = time.Now().UTC()
	}
	sl, _ := newScopeLedgerForRoot(rootSwarmID, budget.MaxTokens)
	return &rootTreeTracker{
		rootSwarmID:          rootSwarmID,
		maxTreeMembers:       p.MaxTreeMembers,
		maxActiveSwarms:      p.MaxActiveSwarms,
		maxConcurrentActive:  p.MaxConcurrentActive,
		memberRefs:           make(map[string]map[string]struct{}),
		activeSwarms:         make(map[string]struct{}),
		activeExecConvs:      make(map[string]map[string]struct{}),
		parentID:             make(map[string]string),
		lastActivityUnixNano: make(map[string]*atomic.Int64),
		swarmActivityMirrors: make(map[string]*atomic.Int64),
		idleAccrued:          make(map[string]time.Duration),
		idleLastSeenAct:      make(map[string]int64),
		idleLastPollAt:       make(map[string]time.Time),
		budget:               budget,
		scopeLedger:          sl,
		childCaps:            make(map[string]*childBudgetCap),
		remoteTokens:         make(map[string]uint64),
		treeConvs:            make(map[string]struct{}),
		localConvTokens:      make(map[string]uint64),
		pendingLocalConvs:    make(map[string]struct{}),
		bucketTokens:         float64(DefaultChildSpawnBurst),
		bucketBurst:          float64(DefaultChildSpawnBurst),
		bucketRefill:         float64(DefaultChildSpawnRefillPerSec),
		bucketLast:           now,
		parentFailTimes:      make(map[string][]time.Time),
		parentBreakerUntil:   make(map[string]time.Time),
		poolVaults:           make(map[string]*KeyVault),
		poolCoordConv:        make(map[string]string),
		poolVerifiers:        make(map[string]map[string]*poolVerifierInfo),
		poolScaleInFlight:    make(map[string]*atomic.Bool),
		poolScaleLastAt:      make(map[string]time.Time),
	}
}

func (t *rootTreeTracker) RegisterSwarm(swarmID, parentSwarmID string, lsAct *atomic.Int64, active bool, now time.Time) {
	if t == nil || swarmID == "" {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	ns := now.UnixNano()
	t.mu.Lock()
	if parentSwarmID != "" {
		t.parentID[swarmID] = parentSwarmID
	}
	act := t.lastActivityUnixNano[swarmID]
	if act == nil {
		act = &atomic.Int64{}
		act.Store(ns)
		t.lastActivityUnixNano[swarmID] = act
	} else if act.Load() < ns {
		act.Store(ns)
	}
	if lsAct != nil {
		t.swarmActivityMirrors[swarmID] = lsAct
		if lsAct.Load() < ns {
			lsAct.Store(ns)
		}
	}
	if active {
		t.activeSwarms[swarmID] = struct{}{}
	}
	if _, seen := t.idleLastSeenAct[swarmID]; !seen {
		t.idleLastSeenAct[swarmID] = act.Load()
		t.idleLastPollAt[swarmID] = now
	}
	t.mu.Unlock()
}

func (t *rootTreeTracker) ReserveActiveSwarm(swarmID string) error {
	if t == nil || swarmID == "" {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, exists := t.activeSwarms[swarmID]; exists {
		return nil
	}
	limit := t.maxActiveSwarms
	if limit <= 0 {
		limit = DefaultMaxActiveSwarmsPerTree
	}
	if len(t.activeSwarms) >= limit {
		return fmt.Errorf("active swarm limit reached (%d/%d active swarms in tree %s)", len(t.activeSwarms), limit, t.rootSwarmID)
	}
	t.activeSwarms[swarmID] = struct{}{}
	return nil
}

func (t *rootTreeTracker) ReleaseActiveSwarm(swarmID string) {
	if t == nil || swarmID == "" {
		return
	}
	t.mu.Lock()
	delete(t.activeSwarms, swarmID)
	delete(t.idleAccrued, swarmID)
	delete(t.idleLastSeenAct, swarmID)
	delete(t.idleLastPollAt, swarmID)
	t.mu.Unlock()
}

func (t *rootTreeTracker) IsSwarmActive(swarmID string) bool {
	if t == nil || swarmID == "" {
		return false
	}
	t.mu.RLock()
	_, ok := t.activeSwarms[swarmID]
	t.mu.RUnlock()
	return ok
}

func (t *rootTreeTracker) ActiveSwarmCount() int {
	if t == nil {
		return 0
	}
	t.mu.RLock()
	n := len(t.activeSwarms)
	t.mu.RUnlock()
	return n
}

func (t *rootTreeTracker) ActiveChildCount(parentSwarmID string) int {
	if t == nil || parentSwarmID == "" {
		return 0
	}
	t.mu.RLock()
	count := 0
	for cid := range t.activeSwarms {
		if t.parentID[cid] == parentSwarmID {
			count++
		}
	}
	t.mu.RUnlock()
	return count
}

// reserveTreeMemberSlots atomically reserves pendingCount unique member slots
// against MaxTreeMembers BEFORE calling StartCascade or RegisterRemoteMember.
func (t *rootTreeTracker) reserveTreeMemberSlots(pendingCount int) (*SlotReservation, error) {
	if t == nil || pendingCount <= 0 {
		return &SlotReservation{}, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	limit := t.maxTreeMembers
	if limit <= 0 {
		limit = DefaultMaxTreeMembers
	}
	if len(t.memberRefs)+t.pendingSlots+pendingCount > limit {
		return nil, fmt.Errorf("tree member limit exceeded: %d unique + %d pending + %d requested > max_tree_members %d (root=%s)",
			len(t.memberRefs), t.pendingSlots, pendingCount, limit, t.rootSwarmID)
	}
	t.pendingSlots += pendingCount
	return &SlotReservation{tracker: t, remaining: pendingCount}, nil
}

func (t *rootTreeTracker) commitSlot(swarmID, uniqueID string) {
	if t == nil {
		return
	}
	uniqueID = strings.TrimSpace(uniqueID)
	t.mu.Lock()
	if t.pendingSlots > 0 {
		t.pendingSlots--
	}
	if uniqueID != "" && swarmID != "" {
		t.addMemberRefLocked(swarmID, uniqueID)
	}
	t.mu.Unlock()
}

func (t *rootTreeTracker) releasePendingSlots(n int) {
	if t == nil || n <= 0 {
		return
	}
	t.mu.Lock()
	t.pendingSlots -= n
	if t.pendingSlots < 0 {
		t.pendingSlots = 0
	}
	t.mu.Unlock()
}

func (t *rootTreeTracker) addMemberRefLocked(swarmID, uniqueID string) {
	if uniqueID == "" || swarmID == "" {
		return
	}
	refs := t.memberRefs[uniqueID]
	if refs == nil {
		refs = make(map[string]struct{})
		t.memberRefs[uniqueID] = refs
	}
	refs[swarmID] = struct{}{}
	t.treeConvs[uniqueID] = struct{}{}
	if _, isRemote := t.remoteTokens[uniqueID]; !isRemote {
		if _, tracked := t.localConvTokens[uniqueID]; !tracked {
			if t.pendingLocalConvs == nil {
				t.pendingLocalConvs = make(map[string]struct{})
			}
			t.pendingLocalConvs[uniqueID] = struct{}{}
		}
	}
	if capRec := t.childCaps[swarmID]; capRec != nil {
		if capRec.Convs == nil {
			capRec.Convs = make(map[string]struct{})
		}
		capRec.Convs[uniqueID] = struct{}{}
	}
}

func (t *rootTreeTracker) RegisterExistingMember(swarmID, uniqueID string) {
	if t == nil || swarmID == "" || strings.TrimSpace(uniqueID) == "" {
		return
	}
	t.mu.Lock()
	t.addMemberRefLocked(swarmID, strings.TrimSpace(uniqueID))
	t.mu.Unlock()
}

func (t *rootTreeTracker) DetachMember(swarmID, uniqueID string) {
	if t == nil || swarmID == "" || strings.TrimSpace(uniqueID) == "" {
		return
	}
	uniqueID = strings.TrimSpace(uniqueID)
	t.mu.Lock()
	if refs := t.memberRefs[uniqueID]; refs != nil {
		delete(refs, swarmID)
		if len(refs) == 0 {
			delete(t.memberRefs, uniqueID)
		}
	}
	t.mu.Unlock()
}

func (t *rootTreeTracker) UniqueMemberCount() int {
	if t == nil {
		return 0
	}
	t.mu.RLock()
	n := len(t.memberRefs) + t.pendingSlots
	t.mu.RUnlock()
	return n
}

func (t *rootTreeTracker) PendingSlotCount() int {
	if t == nil {
		return 0
	}
	t.mu.RLock()
	n := t.pendingSlots
	t.mu.RUnlock()
	return n
}

func (t *rootTreeTracker) TryAcquireConcurrentActive(swarmID, convID, key string) bool {
	if t == nil || strings.TrimSpace(convID) == "" {
		return true
	}
	fullKey := swarmID + ":" + key
	t.mu.Lock()
	defer t.mu.Unlock()
	if refs, exists := t.activeExecConvs[convID]; exists {
		refs[fullKey] = struct{}{}
		return true
	}
	limit := t.maxConcurrentActive
	if limit <= 0 {
		limit = DefaultMaxConcurrentActive
	}
	if len(t.activeExecConvs) >= limit {
		return false
	}
	t.activeExecConvs[convID] = map[string]struct{}{fullKey: {}}
	return true
}

func (t *rootTreeTracker) ReleaseConcurrentActive(swarmID, convID, key string) {
	if t == nil || strings.TrimSpace(convID) == "" {
		return
	}
	fullKey := swarmID + ":" + key
	t.mu.Lock()
	if refs := t.activeExecConvs[convID]; refs != nil {
		delete(refs, fullKey)
		if len(refs) == 0 {
			delete(t.activeExecConvs, convID)
		}
	}
	t.mu.Unlock()
}

func (t *rootTreeTracker) ReleaseSwarmConcurrentActive(swarmID string) {
	if t == nil || swarmID == "" {
		return
	}
	prefix := swarmID + ":"
	t.mu.Lock()
	for cid, refs := range t.activeExecConvs {
		for k := range refs {
			if strings.HasPrefix(k, prefix) {
				delete(refs, k)
			}
		}
		if len(refs) == 0 {
			delete(t.activeExecConvs, cid)
		}
	}
	t.mu.Unlock()
}

func (t *rootTreeTracker) ConcurrentActiveCount() int {
	if t == nil {
		return 0
	}
	t.mu.RLock()
	n := len(t.activeExecConvs)
	t.mu.RUnlock()
	return n
}

// AllowChildSpawn enforces the per-root child-spawn token bucket (burst 20, refill 10/sec).
func (t *rootTreeTracker) AllowChildSpawn(now time.Time) error {
	if t == nil {
		return nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.bucketLast.IsZero() && now.After(t.bucketLast) {
		elapsed := now.Sub(t.bucketLast).Seconds()
		t.bucketTokens += elapsed * t.bucketRefill
		if t.bucketTokens > t.bucketBurst {
			t.bucketTokens = t.bucketBurst
		}
		t.bucketLast = now
	} else if t.bucketLast.IsZero() {
		t.bucketLast = now
	}
	if t.bucketTokens < 1.0 {
		return fmt.Errorf("child swarm spawn rate limit exceeded (burst=%d refill=%d/s on root %s)",
			int(t.bucketBurst), int(t.bucketRefill), t.rootSwarmID)
	}
	t.bucketTokens -= 1.0
	return nil
}

// RecordChildOutcome updates the per-parent runaway-branch circuit breaker:
// >= 10 consecutive child exits/prunes with 0 completed tasks within 10s pauses
// further sprouting from that parent. Any child completing >= 1 task resets it.
func (t *rootTreeTracker) RecordChildOutcome(parentSwarmID string, completedTasks int, now time.Time) bool {
	return t.RecordChildOutcomeWithDisposition(parentSwarmID, completedTasks, "", now)
}

// RecordChildOutcomeWithDisposition updates the per-parent runaway-branch circuit breaker
// while exempting intentional PruneDispositionTournamentEliminated prunes from
// counting toward RunawayChildFailThreshold.
func (t *rootTreeTracker) RecordChildOutcomeWithDisposition(parentSwarmID string, completedTasks int, disposition string, now time.Time) bool {
	if t == nil || parentSwarmID == "" {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(disposition), PruneDispositionTournamentEliminated) {
		return false
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if completedTasks > 0 {
		delete(t.parentFailTimes, parentSwarmID)
		delete(t.parentBreakerUntil, parentSwarmID)
		return false
	}
	cutoff := now.Add(-RunawayChildFailWindow)
	prev := t.parentFailTimes[parentSwarmID]
	kept := prev[:0]
	for _, ts := range prev {
		if !ts.Before(cutoff) {
			kept = append(kept, ts)
		}
	}
	kept = append(kept, now)
	t.parentFailTimes[parentSwarmID] = kept
	if len(kept) >= RunawayChildFailThreshold {
		t.parentBreakerUntil[parentSwarmID] = now.Add(RunawayChildFailWindow)
		return true
	}
	return false
}

// CheckParentBreaker returns an error if parentSwarmID's runaway-branch breaker is tripped.
func (t *rootTreeTracker) CheckParentBreaker(parentSwarmID string, now time.Time) error {
	if t == nil || parentSwarmID == "" {
		return nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if until, ok := t.parentBreakerUntil[parentSwarmID]; ok {
		if now.Before(until) {
			return fmt.Errorf("runaway-branch breaker tripped for parent %s (>= %d consecutive 0-task child exits within %s; retry after %s)",
				parentSwarmID, RunawayChildFailThreshold, RunawayChildFailWindow, until.Format(time.RFC3339))
		}
		delete(t.parentBreakerUntil, parentSwarmID)
		delete(t.parentFailTimes, parentSwarmID)
	}
	return nil
}

// touchSubtreeActivity bumps lastActivityUnixNano for swarmID and every ancestor up
// to the root strictly via RLock + atomic max-CAS (acquires ZERO ls.mu locks!).
func (t *rootTreeTracker) touchSubtreeActivity(swarmID string, now time.Time) {
	if t == nil || swarmID == "" {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	ns := now.UnixNano()
	t.mu.RLock()
	cur := swarmID
	for hops := 0; cur != "" && hops <= HardMaxRecursionDepth+1; hops++ {
		if ptr := t.lastActivityUnixNano[cur]; ptr != nil {
			atomicMaxInt64(ptr, ns)
		}
		if mirror := t.swarmActivityMirrors[cur]; mirror != nil {
			atomicMaxInt64(mirror, ns)
		}
		cur = t.parentID[cur]
	}
	t.mu.RUnlock()
}

func atomicMaxInt64(dst *atomic.Int64, val int64) {
	for {
		cur := dst.Load()
		if val <= cur {
			return
		}
		if dst.CompareAndSwap(cur, val) {
			return
		}
	}
}

func (t *rootTreeTracker) LastActivityUnixNano(swarmID string) int64 {
	if t == nil || swarmID == "" {
		return 0
	}
	t.mu.RLock()
	ptr := t.lastActivityUnixNano[swarmID]
	t.mu.RUnlock()
	if ptr == nil {
		return 0
	}
	return ptr.Load()
}

// AdvanceIdleAndCheckExpired updates pause-aware idle TTL accrual for swarmID:
//   - If subtree activity advanced since last check, idle accrual resets to 0.
//   - If paused (child swarm is purely admission-queued behind NECTERE_MAX_LOCAL_ACTIVE,
//     MaxConcurrentActive, AIMD, waiting_gate, or waiting_paths), accrual does not advance.
//   - Otherwise accrues (now - lastPollAt) and returns expired=true once accrued >= idleTTL.
func (t *rootTreeTracker) AdvanceIdleAndCheckExpired(swarmID string, now time.Time, idleTTL time.Duration, paused bool) (bool, time.Duration) {
	if t == nil || swarmID == "" || idleTTL <= 0 {
		return false, 0
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	var actNs int64
	if ptr := t.lastActivityUnixNano[swarmID]; ptr != nil {
		actNs = ptr.Load()
	}
	lastSeen, hasSeen := t.idleLastSeenAct[swarmID]
	if !hasSeen || actNs > lastSeen {
		t.idleLastSeenAct[swarmID] = actNs
		t.idleAccrued[swarmID] = 0
		t.idleLastPollAt[swarmID] = now
		return false, 0
	}
	lastPoll := t.idleLastPollAt[swarmID]
	if lastPoll.IsZero() {
		t.idleLastPollAt[swarmID] = now
		return false, t.idleAccrued[swarmID]
	}
	if now.After(lastPoll) {
		if !paused {
			t.idleAccrued[swarmID] += now.Sub(lastPoll)
		}
		t.idleLastPollAt[swarmID] = now
	}
	acc := t.idleAccrued[swarmID]
	return acc >= idleTTL, acc
}

// --- Shared Root TreeBudget Pool ---

func (t *rootTreeTracker) SetRootBudget(b TreeBudget) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.budget = b
	if b.MaxTokens > 0 && t.scopeLedger == nil {
		if sl, err := newScopeLedgerForRoot(t.rootSwarmID, b.MaxTokens); err == nil {
			t.scopeLedger = sl
		}
	}
	t.syncBudgetLedgerFieldsLocked()
	t.mu.Unlock()
}

func (t *rootTreeTracker) BudgetSnapshot() TreeBudget {
	if t == nil {
		return TreeBudget{}
	}
	t.mu.RLock()
	b := t.budget
	t.mu.RUnlock()
	return b
}

// LiveUsedTokens returns the current monotonic sum of tracked local high-water
// and remote token counts without mutating t.budget or consuming Warned80.
func (t *rootTreeTracker) LiveUsedTokens(ut *UsageTracker) uint64 {
	if t == nil {
		return 0
	}
	var utEpoch uint64
	if ut != nil {
		utEpoch = ut.TokenEpoch()
	}
	t.mu.RLock()
	fastHit := ut == nil || (t.syncedUT == ut && t.syncedUTEpoch == utEpoch && len(t.pendingLocalConvs) == 0)
	if fastHit {
		total := t.cachedLocalTokens + t.cachedRemoteTokens
		if t.budget.UsedTokens > total {
			total = t.budget.UsedTokens
		}
		t.mu.RUnlock()
		return total
	}
	t.mu.RUnlock()

	t.mu.Lock()
	total := t.syncLocalTokensLocked(ut)
	if t.budget.UsedTokens > total {
		total = t.budget.UsedTokens
	}
	t.mu.Unlock()
	return total
}

func (t *rootTreeTracker) RegisterChildBudget(childSwarmID string, b TreeBudget) {
	if t == nil || childSwarmID == "" {
		return
	}
	if b.OptionalCapTokens == 0 && b.OptionalCapUnits == 0 {
		return
	}
	t.mu.Lock()
	t.childCaps[childSwarmID] = &childBudgetCap{
		BaselineTokens:    b.BaselineTokens,
		OptionalCapTokens: b.OptionalCapTokens,
		OptionalCapUnits:  b.OptionalCapUnits,
		Convs:             make(map[string]struct{}),
	}
	t.mu.Unlock()
}

func (t *rootTreeTracker) RecordWeightedUnit(swarmID, costTier string) {
	if t == nil {
		return
	}
	w := CostTierWeight(costTier)
	t.mu.Lock()
	t.budget.UsedWeightedUnits += w
	if capRec := t.childCaps[swarmID]; capRec != nil {
		capRec.UsedWeightedUnits += w
	}
	t.mu.Unlock()
}

func (t *rootTreeTracker) RecordRemoteTokenUsage(convID string, totalTokens uint64) {
	if t == nil || strings.TrimSpace(convID) == "" {
		return
	}
	convID = strings.TrimSpace(convID)
	t.mu.Lock()
	prev, wasRemote := t.remoteTokens[convID]
	if !wasRemote {
		if prevLocal, hadLocal := t.localConvTokens[convID]; hadLocal {
			if t.cachedLocalTokens >= prevLocal {
				t.cachedLocalTokens -= prevLocal
			} else {
				t.cachedLocalTokens = 0
			}
			delete(t.localConvTokens, convID)
		}
		delete(t.pendingLocalConvs, convID)
		t.remoteTokens[convID] = totalTokens
		t.cachedRemoteTokens += totalTokens
	} else if totalTokens > prev {
		t.remoteTokens[convID] = totalTokens
		t.cachedRemoteTokens += totalTokens - prev
	}
	t.treeConvs[convID] = struct{}{}
	t.mu.Unlock()
}

// syncLocalTokensLocked updates cachedLocalTokens in O(changed + newly_added) without
// rescanning all treeConvs when syncedUT matches ut and the bounded change ring has not wrapped.
func (t *rootTreeTracker) syncLocalTokensLocked(ut *UsageTracker) uint64 {
	if ut == nil {
		return t.cachedLocalTokens + t.cachedRemoteTokens
	}
	utEpoch := ut.TokenEpoch()
	if t.syncedUT == ut && t.syncedUTEpoch == utEpoch && len(t.pendingLocalConvs) == 0 {
		return t.cachedLocalTokens + t.cachedRemoteTokens
	}

	if t.localConvTokens == nil {
		t.localConvTokens = make(map[string]uint64)
	}

	if t.syncedUT == ut {
		resyncFull := false
		if utEpoch != t.syncedUTEpoch {
			changes, curEpoch, ok := ut.ChangesSince(t.syncedUTEpoch)
			if !ok {
				resyncFull = true
			} else {
				for _, ch := range changes {
					if _, inTree := t.treeConvs[ch.convID]; !inTree {
						continue
					}
					if _, isRemote := t.remoteTokens[ch.convID]; isRemote {
						continue
					}
					if prev := t.localConvTokens[ch.convID]; ch.total > prev {
						t.localConvTokens[ch.convID] = ch.total
						t.cachedLocalTokens += ch.total - prev
					}
					delete(t.pendingLocalConvs, ch.convID)
				}
				t.syncedUTEpoch = curEpoch
			}
		}
		if !resyncFull {
			if len(t.pendingLocalConvs) > 0 {
				pending := make([]string, 0, len(t.pendingLocalConvs))
				for cid := range t.pendingLocalConvs {
					if _, isRemote := t.remoteTokens[cid]; isRemote {
						continue
					}
					pending = append(pending, cid)
				}
				if len(pending) > 0 {
					toks, _ := ut.TokensForConvsWithEpoch(pending)
					for _, cid := range pending {
						if tok := toks[cid]; tok > t.localConvTokens[cid] {
							t.cachedLocalTokens += tok - t.localConvTokens[cid]
							t.localConvTokens[cid] = tok
						}
					}
				}
				clear(t.pendingLocalConvs)
			}
			return t.cachedLocalTokens + t.cachedRemoteTokens
		}
	}

	// Cold start, switched UsageTracker, or change ring overflow: one-time resync.
	localConvs := make([]string, 0, len(t.treeConvs))
	for cid := range t.treeConvs {
		if _, isRemote := t.remoteTokens[cid]; isRemote {
			continue
		}
		localConvs = append(localConvs, cid)
	}
	toks, snapEpoch := ut.TokensForConvsWithEpoch(localConvs)
	for _, cid := range localConvs {
		if tok := toks[cid]; tok > t.localConvTokens[cid] {
			t.cachedLocalTokens += tok - t.localConvTokens[cid]
			t.localConvTokens[cid] = tok
		}
	}
	clear(t.pendingLocalConvs)
	t.syncedUT = ut
	t.syncedUTEpoch = snapEpoch
	return t.cachedLocalTokens + t.cachedRemoteTokens
}

func (t *rootTreeTracker) computeTotalTokensLocked(ut *UsageTracker) uint64 {
	total := t.syncLocalTokensLocked(ut)
	if total > t.budget.UsedTokens {
		t.budget.UsedTokens = total
	}
	return t.budget.UsedTokens
}

func (t *rootTreeTracker) SyncUsageTokens(ut *UsageTracker) (used uint64, maxTok uint64, crossed80 bool, exceeded bool) {
	if t == nil {
		return 0, 0, false, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	used = t.computeTotalTokensLocked(ut)
	maxTok = t.budget.MaxTokens
	hit80 := (t.budget.MaxTokens > 0 && used*100 >= t.budget.MaxTokens*80) ||
		(t.budget.MaxWeightedUnits > 0 && t.budget.UsedWeightedUnits*100 >= t.budget.MaxWeightedUnits*80)
	if hit80 && !t.budget.Warned80 {
		t.budget.Warned80 = true
		crossed80 = true
	}
	exceeded = (t.budget.MaxTokens > 0 && used >= t.budget.MaxTokens) ||
		(t.budget.MaxWeightedUnits > 0 && t.budget.UsedWeightedUnits >= t.budget.MaxWeightedUnits)
	return used, maxTok, crossed80, exceeded
}

func (t *rootTreeTracker) IsBudgetExceeded(swarmID string, ut *UsageTracker) (bool, string) {
	if t == nil {
		return false, ""
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	used := t.computeTotalTokensLocked(ut)
	if t.budget.MaxTokens > 0 && used >= t.budget.MaxTokens {
		return true, fmt.Sprintf("root tree token budget exceeded (%d/%d tokens on root %s)", used, t.budget.MaxTokens, t.rootSwarmID)
	}
	if t.budget.MaxWeightedUnits > 0 && t.budget.UsedWeightedUnits >= t.budget.MaxWeightedUnits {
		return true, fmt.Sprintf("root tree weighted unit budget exceeded (%d/%d units on root %s)", t.budget.UsedWeightedUnits, t.budget.MaxWeightedUnits, t.rootSwarmID)
	}
	if capRec := t.childCaps[swarmID]; capRec != nil {
		if capRec.OptionalCapUnits > 0 && capRec.UsedWeightedUnits >= capRec.OptionalCapUnits {
			return true, fmt.Sprintf("child swarm %s optional weighted unit cap exceeded (%d/%d units)", swarmID, capRec.UsedWeightedUnits, capRec.OptionalCapUnits)
		}
		if capRec.OptionalCapTokens > 0 {
			var childUsed uint64
			for cid := range capRec.Convs {
				if rTok, ok := t.remoteTokens[cid]; ok {
					childUsed += rTok
				} else {
					childUsed += t.localConvTokens[cid]
				}
			}
			var delta uint64
			if childUsed > capRec.BaselineTokens {
				delta = childUsed - capRec.BaselineTokens
			}
			if delta >= capRec.OptionalCapTokens {
				return true, fmt.Sprintf("child swarm %s optional token cap exceeded (%d/%d tokens above baseline)", swarmID, delta, capRec.OptionalCapTokens)
			}
		}
	}
	return false, ""
}

// --- Leaf verifierPoolState Mirror ---

func (t *rootTreeTracker) SetPoolVault(poolSwarmID string, kv *KeyVault, coordConvID string) {
	if t == nil || poolSwarmID == "" {
		return
	}
	t.mu.Lock()
	if kv != nil {
		t.poolVaults[poolSwarmID] = kv
	}
	if coordConvID != "" {
		t.poolCoordConv[poolSwarmID] = coordConvID
	}
	t.mu.Unlock()
}

func (t *rootTreeTracker) PoolVault(poolSwarmID string) *KeyVault {
	if t == nil || poolSwarmID == "" {
		return nil
	}
	t.mu.RLock()
	kv := t.poolVaults[poolSwarmID]
	t.mu.RUnlock()
	return kv
}

func (t *rootTreeTracker) PoolCoordConv(poolSwarmID string) string {
	if t == nil || poolSwarmID == "" {
		return ""
	}
	t.mu.RLock()
	c := t.poolCoordConv[poolSwarmID]
	t.mu.RUnlock()
	return c
}

func (t *rootTreeTracker) UpsertPoolVerifier(poolSwarmID string, info poolVerifierInfo) {
	if t == nil || poolSwarmID == "" || info.Name == "" {
		return
	}
	t.mu.Lock()
	byName := t.poolVerifiers[poolSwarmID]
	if byName == nil {
		byName = make(map[string]*poolVerifierInfo)
		t.poolVerifiers[poolSwarmID] = byName
	}
	if prev := byName[info.Name]; prev != nil {
		// Preserve live InFlight / ReviewsCompleted counters when metadata refreshes.
		if info.InFlight == 0 {
			info.InFlight = prev.InFlight
		}
		if info.ReviewsCompleted < prev.ReviewsCompleted {
			info.ReviewsCompleted = prev.ReviewsCompleted
		}
	}
	cp := info
	byName[info.Name] = &cp
	t.mu.Unlock()
}

func (t *rootTreeTracker) MarkPoolVerifierKilled(poolSwarmID, memberName string) {
	if t == nil || poolSwarmID == "" || memberName == "" {
		return
	}
	t.mu.Lock()
	if byName := t.poolVerifiers[poolSwarmID]; byName != nil {
		if v := byName[memberName]; v != nil {
			v.Killed = true
		}
	}
	t.mu.Unlock()
}

func (t *rootTreeTracker) ListPoolVerifiers(poolSwarmID string) []poolVerifierInfo {
	if t == nil || poolSwarmID == "" {
		return nil
	}
	t.mu.RLock()
	byName := t.poolVerifiers[poolSwarmID]
	out := make([]poolVerifierInfo, 0, len(byName))
	for _, v := range byName {
		if v != nil && !v.Killed {
			out = append(out, *v)
		}
	}
	t.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (t *rootTreeTracker) AdjustPoolVerifierInFlight(poolSwarmID, memberName string, delta int) {
	if t == nil || poolSwarmID == "" || memberName == "" || delta == 0 {
		return
	}
	t.mu.Lock()
	if byName := t.poolVerifiers[poolSwarmID]; byName != nil {
		if v := byName[memberName]; v != nil {
			v.InFlight += delta
			if v.InFlight < 0 {
				v.InFlight = 0
			}
		}
	}
	t.mu.Unlock()
}

func (t *rootTreeTracker) IncrementPoolVerifierCompleted(poolSwarmID, memberName string) {
	if t == nil || poolSwarmID == "" || memberName == "" {
		return
	}
	t.mu.Lock()
	if byName := t.poolVerifiers[poolSwarmID]; byName != nil {
		if v := byName[memberName]; v != nil {
			v.ReviewsCompleted++
			if v.InFlight > 0 {
				v.InFlight--
			}
		}
	}
	t.mu.Unlock()
}

// TryBeginPoolAutoScale enforces the per-(poolSwarmID, family) atomic inFlight gate,
// 30s cooldown, and MaxPoolVerifiersPerFamily (8) ceiling.
func (t *rootTreeTracker) TryBeginPoolAutoScale(poolSwarmID, family string, now time.Time) (bool, func(), string, int) {
	if t == nil || poolSwarmID == "" || family == "" {
		return false, nil, "", 0
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	key := poolSwarmID + ":" + family
	t.mu.Lock()
	gate := t.poolScaleInFlight[key]
	if gate == nil {
		gate = &atomic.Bool{}
		t.poolScaleInFlight[key] = gate
	}
	lastAt := t.poolScaleLastAt[key]
	if !lastAt.IsZero() && now.Sub(lastAt) < LazyVerifierAutoScaleCooldown {
		t.mu.Unlock()
		return false, nil, "", 0
	}
	famCount := 0
	for _, v := range t.poolVerifiers[poolSwarmID] {
		if v != nil && !v.Killed && v.ModelFamily == family {
			famCount++
		}
	}
	if famCount >= MaxPoolVerifiersPerFamily {
		t.mu.Unlock()
		return false, nil, "", famCount
	}
	if !gate.CompareAndSwap(false, true) {
		t.mu.Unlock()
		return false, nil, "", famCount
	}
	t.poolScaleLastAt[key] = now
	coordConv := t.poolCoordConv[poolSwarmID]
	t.mu.Unlock()
	return true, func() { gate.Store(false) }, coordConv, famCount
}

// --- Manager-level rootTreeTracker & Vault Access Helpers ---

func (m *Manager) getOrCreateTreeTracker(rootSwarmID string, policy RecursionPolicy, budget TreeBudget) *rootTreeTracker {
	if m == nil || rootSwarmID == "" {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.treeTrackers == nil {
		m.treeTrackers = make(map[string]*rootTreeTracker)
	}
	tr := m.treeTrackers[rootSwarmID]
	if tr == nil {
		tr = newRootTreeTracker(rootSwarmID, policy, budget, m.nowForLineage())
		m.treeTrackers[rootSwarmID] = tr
	}
	return tr
}

func (m *Manager) getTreeTracker(rootSwarmID string) *rootTreeTracker {
	if m == nil || rootSwarmID == "" {
		return nil
	}
	m.mu.RLock()
	tr := m.treeTrackers[rootSwarmID]
	m.mu.RUnlock()
	return tr
}

// RecordRemoteTokenUsage ingests remote Comlink host_heartbeat/work_report TokenUsage
// deltas into the swarm tree's shared monotonic root TreeBudget tracker.
func (m *Manager) RecordRemoteTokenUsage(swarmID, convID string, totalTokens uint64) {
	if m == nil || swarmID == "" || strings.TrimSpace(convID) == "" {
		return
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || ls.treeTracker == nil {
		return
	}
	ls.treeTracker.RecordRemoteTokenUsage(convID, totalTokens)
}

// touchSubtreeActivity bumps swarmID and all ancestors via rootTreeTracker without acquiring any ls.mu.
func (m *Manager) touchSubtreeActivity(swarmID string, now time.Time) {
	if m == nil || swarmID == "" {
		return
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return
	}
	if ls.treeTracker != nil {
		ls.treeTracker.touchSubtreeActivity(swarmID, now)
		return
	}
	if now.IsZero() {
		now = m.nowForLineage()
	}
	atomicMaxInt64(&ls.lastActivityUnixNano, now.UnixNano())
}

// memberVaultLocked returns the KeyVault holding memberName's Ed25519 private key:
// for Inherited pool verifiers, returns VerifierPoolSwarmID's KeyVault (never copying
// private keys into child vaults); otherwise returns ls.vault. Caller holds ls.mu.
func (ls *liveSwarm) memberVaultLocked(memberName string) *KeyVault {
	if ls == nil {
		return nil
	}
	if mem := ls.state.Members[memberName]; mem != nil && mem.Inherited && ls.verifierPoolVault != nil {
		return ls.verifierPoolVault
	}
	return ls.vault
}

// ensureVaultAndArtifacts lazily opens only KeyVault and ArtifactStore (without
// opening resident NexumStores) so terminal child swarms can be verified through
// ref-counted acquireSwarmStores and immediately closed on release.
func (m *Manager) ensureVaultAndArtifacts(ls *liveSwarm) error {
	if ls == nil {
		return errors.New("nil swarm")
	}
	if err := m.lockHydrated(ls); err != nil {
		return err
	}
	defer ls.mu.Unlock()
	if ls.vault == nil {
		vault, err := OpenKeyVault(filepath.Join(ls.dir, "vault.enc"), ls.swarmID, m.vaultKey)
		if err != nil {
			return fmt.Errorf("lazy open keyvault for %q: %w", ls.swarmID, err)
		}
		ls.vault = vault
	}
	if ls.artifacts == nil {
		arts, err := OpenArtifactStore(filepath.Join(ls.dir, "artifacts"))
		if err != nil {
			return fmt.Errorf("lazy open artifact store for %q: %w", ls.swarmID, err)
		}
		ls.artifacts = arts
	}
	return nil
}

// attachLazyVerifierPoolLocked wires childLS to inherit parentLS's verifier pool
// lazily (storing VerifierPoolSwarmID + pool vault reference without copying any
// verifier MemberRecords or private keys).
func attachLazyVerifierPoolLocked(parentLS, childLS *liveSwarm) {
	if parentLS == nil || childLS == nil || childLS.state == nil || childLS.state.Lineage == nil {
		return
	}
	poolID := parentLS.swarmID
	if parentLS.state != nil && parentLS.state.Lineage != nil && parentLS.state.Lineage.VerifierPoolSwarmID != "" {
		poolID = parentLS.state.Lineage.VerifierPoolSwarmID
	}
	childLS.state.Lineage.VerifierPoolSwarmID = poolID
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
	var witnessMem *MemberRecord
	if ls != nil && ls.state != nil {
		witnessMem = ls.state.Members[witnessName]
		if witnessMem == nil && (witnessConvID != "" || witnessPubID != "") {
			for _, m := range ls.state.Members {
				if m == nil {
					continue
				}
				if (witnessConvID != "" && m.ConversationID == witnessConvID) ||
					(witnessPubID != "" && m.PublicID == witnessPubID) {
					witnessMem = m
					break
				}
			}
		}
	}
	if witnessMem != nil {
		if strings.TrimSpace(witnessMem.ForkRootConvID) != "" || strings.TrimSpace(witnessMem.ForkSourceConvID) != "" {
			return false
		}
		if witnessMem.Role == RolePlanner || IsAttenuatedSubRole(witnessMem.Role) {
			return false
		}
	}
	if assigneeMem != nil {
		if witnessName == assigneeMem.Name {
			return false
		}
		if witnessPubID != "" && assigneeMem.PublicID != "" && witnessPubID == assigneeMem.PublicID {
			return false
		}
		if witnessConvID != "" && assigneeMem.ConversationID != "" && witnessConvID == assigneeMem.ConversationID {
			return false
		}
		if witnessConvID != "" {
			if assigneeMem.ForkRootConvID != "" && witnessConvID == assigneeMem.ForkRootConvID {
				return false
			}
			if assigneeMem.ForkSourceConvID != "" && witnessConvID == assigneeMem.ForkSourceConvID {
				return false
			}
			if ls != nil && ls.state != nil && areConversationsForkTainted(ls.state.Members, assigneeMem.ConversationID, witnessConvID) {
				return false
			}
		}
		if witnessPubID != "" && ls != nil && ls.state != nil {
			for _, t := range ls.state.Tasks {
				if t != nil && t.Assignee == assigneeMem.Name && t.Lease != nil && t.Lease.ParentLease != nil {
					if witnessPubID == t.Lease.ParentLease.ParentWorkerID || slices.Contains(t.Lease.ParentLease.AncestorWorkers, witnessPubID) {
						return false
					}
				}
			}
		}
	}
	if ls.depth > 0 {
		if witnessName == RoleCoordinator {
			return false
		}
		if witnessConvID != "" && witnessConvID == ls.state.CoordinatorConvID {
			return false
		}
		if cm := ls.state.Members[RoleCoordinator]; cm != nil {
			if witnessPubID != "" && cm.PublicID != "" && witnessPubID == cm.PublicID {
				return false
			}
		}
		if lin := ls.state.Lineage; lin != nil {
			if witnessConvID != "" && (witnessConvID == lin.ParentCoordConvID || slices.Contains(lin.LineageConvIDs, witnessConvID)) {
				return false
			}
			if witnessPubID != "" && witnessPubID == lin.ParentCoordinatorID {
				return false
			}
			if witnessPubID != "" {
				for _, g := range lin.GrantChain {
					if g.DelegatePubID != "" && witnessPubID == g.DelegatePubID {
						return false
					}
				}
				if lin.ParentLease != nil {
					if witnessPubID == lin.ParentLease.ParentWorkerID || slices.Contains(lin.ParentLease.AncestorWorkers, witnessPubID) {
						return false
					}
				}
			}
		}
	}
	return true
}

// isBlockedAncestorWitnessLocked returns true if convID or pubID appears in
// Lineage.AncestorWitnessIDs (forbidding ancestor witnesses from becoming workers
// or coordinators in descendant swarms).
func (ls *liveSwarm) isBlockedAncestorWitnessLocked(convID, pubID string) bool {
	if ls == nil || ls.state == nil || ls.state.Lineage == nil {
		return false
	}
	anc := ls.state.Lineage.AncestorWitnessIDs
	if len(anc) == 0 {
		return false
	}
	if convID != "" && slices.Contains(anc, convID) {
		return true
	}
	if pubID != "" && slices.Contains(anc, pubID) {
		return true
	}
	return false
}

// attachLazyPoolVerifiersLocked lazily selects and attaches eligible verifiers from
// VerifierPoolSwarmID via leaf-locked verifierPoolState (NEVER acquires S0.mu or Manager.mu!).
// Returns chosen witness names and queues Manager.byConv adds + async auto-scale checks.
func (ls *liveSwarm) attachLazyPoolVerifiersLocked(assignee string, assigneeMem *MemberRecord, req ClaimTaskRequest) []string {
	if ls == nil || ls.state == nil || ls.state.Lineage == nil || ls.treeTracker == nil {
		return nil
	}
	poolID := ls.state.Lineage.VerifierPoolSwarmID
	if poolID == "" {
		return nil
	}
	poolList := ls.treeTracker.ListPoolVerifiers(poolID)
	if len(poolList) == 0 {
		return nil
	}

	// Filter pool verifiers for cross-tree independence (PublicID + ConversationID + ForkRootConvID).
	eligible := make([]poolVerifierInfo, 0, len(poolList))
	for _, pv := range poolList {
		if strings.TrimSpace(pv.ForkRootConvID) != "" || strings.TrimSpace(pv.ForkSourceConvID) != "" {
			continue
		}
		if !ls.isCrossTreeWitnessDisjointLocked(pv.Name, pv.PublicID, pv.ConvID, assigneeMem) {
			continue
		}
		eligible = append(eligible, pv)
	}
	if len(eligible) == 0 {
		return nil
	}

	strategy := strings.ToLower(strings.TrimSpace(req.WitnessStrategy))
	if strategy == "" {
		strategy = strings.ToLower(strings.TrimSpace(ls.state.DefaultWitnessStrategy))
	}
	wantCount := req.WitnessCount
	if wantCount <= 0 {
		wantCount = ls.state.DefaultWitnessCount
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
		if ls.mgr != nil && ls.mgr.latencyTracker != nil {
			return ls.mgr.latencyTracker.Score(pv.ModelFamily, pv.InFlight, pv.ReviewsCompleted)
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
		for _, pv := range eligible {
			fam := pv.ModelFamily
			if fam == "" {
				fam = "other"
			}
			byFam[fam] = append(byFam[fam], pv)
		}
		for fam := range byFam {
			sortPool(byFam[fam])
		}
		picked := make(map[string]bool, wantCount)
		for _, fam := range []string{"anthropic", "google", "other"} {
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
			for _, pv := range eligible {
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

	now := ls.mgr.nowForLineage().UTC()
	parentSwarmID := ""
	parentTaskName := ""
	if ls.state.Lineage != nil {
		parentSwarmID = ls.state.Lineage.ParentSwarmID
		parentTaskName = ls.state.Lineage.ParentTaskName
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
		names = append(names, pv.Name)
		existing := ls.state.Members[pv.Name]
		if existing == nil || existing.State == MemberStateKilled {
			sampleMemberOccupancyLocked(ls.state, now)
			ls.state.Members[pv.Name] = &MemberRecord{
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
				PermissionPolicy:  ls.state.PermissionPolicy,
				WorkspaceMode:     WorkspaceInherit,
				State:             MemberStateWaiting,
				WakeMode:          WakeModeMentions,
				WaitingExplicit:   true,
				KickoffDelivered:  true,
				Inherited:         true,
				ReviewsCompleted:  pv.ReviewsCompleted,
				NeedsRotation:     pv.ReviewsCompleted >= VerifierRotationThreshold,
				LastReadSeq:       ls.state.BoardSeq,
				LastSeenPromptSeq: ls.state.BoardSeq,
				CreatedAt:         now,
				LastActiveAt:      now,
			}
			sampleMemberOccupancyLocked(ls.state, now)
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
		ls.treeTracker.AdjustPoolVerifierInFlight(poolID, pv.Name, 1)
		fam := pv.ModelFamily
		if fam == "" {
			fam = "other"
		}
		famInFlight[fam]++
	}

	// Auto-scale pool verifiers asynchronously when queue depth per pool verifier > LazyVerifierAutoScaleQueue (4).
	for fam, cnt := range famCount {
		if cnt > 0 && cnt < MaxPoolVerifiersPerFamily && famInFlight[fam] > cnt*LazyVerifierAutoScaleQueue {
			ls.queuePoolAutoScaleLocked(poolID, fam)
		}
	}
	return names
}

// autoScalePoolVerifierAsync spawns a fresh parked verifier of the lagging family
// on poolSwarmID using S0.CoordinatorConvID, guarded by atomic inFlight gate,
// 30s cooldown, MaxPoolVerifiersPerFamily=8 cap, and AIMD freeze check.
func (m *Manager) autoScalePoolVerifierAsync(poolSwarmID, family string) {
	if m == nil || poolSwarmID == "" || family == "" || m.closing.Load() {
		return
	}
	localQuotaBlocked := (m.quotaCtrl != nil && m.quotaCtrl.IsFrozen(family)) ||
		(m.bucketCtrl != nil && m.bucketCtrl.IsFamilyExhausted(family))
	poolLS, err := m.getLiveShallow(poolSwarmID)
	if err != nil || !poolLS.active.Load() || poolLS.treeTracker == nil {
		return
	}
	modelAlias := "hydrogen-high"
	if family == "anthropic" {
		modelAlias = "opus-high"
	}
	poolPlacementPolicy := ""
	poolLS.mu.RLock()
	// Inherit the pool's existing requested model alias for this family (e.g. opus-low)
	// and swarm PlacementPolicy before deciding host placement.
	if poolLS.state != nil {
		poolPlacementPolicy = poolLS.state.PlacementPolicy
		if inherited := dominantPoolFamilyModelLocked(poolLS.state, family); inherited != "" {
			modelAlias = inherited
		}
	}
	poolLS.mu.RUnlock()
	bucketID := ""
	routingBucketID := ""
	if m.bucketCtrl != nil {
		bucketID = m.bucketCtrl.BucketForModel(modelAlias, modelAlias)
		routingBucketID = m.bucketCtrl.CanonicalBucketForModel(modelAlias, modelAlias)
	}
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
	})
	transport := TransportLocal
	comlinkPeer := ""
	if selErr == nil && !sel.Local && strings.TrimSpace(sel.Peer) != "" {
		transport = TransportComlink
		comlinkPeer = strings.TrimSpace(sel.Peer)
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
	for poolLS.state != nil && poolLS.state.Members != nil {
		candidate := fmt.Sprintf("ver-%s-auto-%d", prefix, idx)
		existing := poolLS.state.Members[candidate]
		if existing == nil || existing.State == MemberStateKilled {
			break
		}
		idx++
	}
	poolLS.mu.RUnlock()
	name := fmt.Sprintf("ver-%s-auto-%d", prefix, idx)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, spawnErr := m.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:         poolSwarmID,
		CallerConvID:    coordConv,
		Name:            name,
		Role:            RoleVerifier,
		Model:           modelAlias,
		Transport:       transport,
		ComlinkPeer:     comlinkPeer,
		PlacementPolicy: policyForScale,
		StartParked:     true,
		Brief:           fmt.Sprintf("Auto-scaled %s pool verifier for nested swarm tree %s", family, poolSwarmID),
	})
	if spawnErr != nil && transport == TransportComlink && !localQuotaBlocked && policyForScale != PlacementPolicyMeshOnly {
		_, _ = m.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:         poolSwarmID,
			CallerConvID:    coordConv,
			Name:            name,
			Role:            RoleVerifier,
			Model:           modelAlias,
			Transport:       TransportLocal,
			PlacementPolicy: policyForScale,
			StartParked:     true,
			Brief:           fmt.Sprintf("Auto-scaled %s pool verifier for nested swarm tree %s", family, poolSwarmID),
		})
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

// --- Nested Child Swarm Creation (Local & Remote Comlink) ---

// shouldInitNestedChild inspects req and active memberships to determine whether
// InitSwarm should sprout a nested child swarm vs create/return a root swarm.
func (m *Manager) detectNestedParentSwarm(req InitSwarmRequest) (parentSwarmID string, isNested bool, err error) {
	if strings.TrimSpace(req.ParentSwarmID) != "" {
		return strings.TrimSpace(req.ParentSwarmID), true, nil
	}
	activeMems := m.MembershipsForConversation(req.CoordinatorConvID)
	if strings.TrimSpace(req.ParentTaskName) != "" {
		var workerSwarms []string
		for _, cm := range activeMems {
			if cm.Role == RoleWorker {
				workerSwarms = append(workerSwarms, cm.SwarmID)
			}
		}
		if len(workerSwarms) == 1 {
			return workerSwarms[0], true, nil
		}
		if len(workerSwarms) > 1 {
			return "", true, fmt.Errorf("ambiguous parent_swarm_id across %v; specify parent_swarm_id alongside parent_task_name=%q", workerSwarms, req.ParentTaskName)
		}
		return "", true, fmt.Errorf("parent_task_name=%q specified, but caller is not an active worker in any parent swarm", req.ParentTaskName)
	}
	// If caller is already root/active @coordinator without parent fields, keep idempotent root init.
	for _, cm := range activeMems {
		if cm.Role == RoleCoordinator {
			return "", false, nil
		}
	}
	// If caller is already an active RoleWorker in an active swarm, treat as nested child creation.
	var workerSwarms []string
	for _, cm := range activeMems {
		if cm.Role == RoleWorker {
			workerSwarms = append(workerSwarms, cm.SwarmID)
		}
	}
	if len(workerSwarms) == 1 {
		return workerSwarms[0], true, nil
	}
	if len(workerSwarms) > 1 {
		return "", true, fmt.Errorf("caller is an active worker in multiple swarms %v; specify parent_swarm_id", workerSwarms)
	}
	return "", false, nil
}

// deriveParentBaseEnvelope computes the canonical literal-prefix PathEnvelope
// baseline for a nested child swarm from parentTask.OwnedPaths (falling back to
// parentEnvelope when empty). Any glob patterns present on parentTask.OwnedPaths
// are sanitized via SanitizePathList into their literal directory prefixes and
// intersected with parentEnvelope so globs neither block child sprouting nor
// widen the parent swarm's PathEnvelope.
func deriveParentBaseEnvelope(parentOwned, parentEnvelope []string) ([]string, error) {
	if len(parentOwned) == 0 {
		return slices.Clone(parentEnvelope), nil
	}
	cleanOwned, err := SanitizePathList(parentOwned)
	if err != nil {
		return nil, fmt.Errorf("parent owned_paths invalid: %w", err)
	}
	if len(cleanOwned) == 0 {
		return slices.Clone(parentEnvelope), nil
	}
	if len(parentEnvelope) == 0 {
		return cleanOwned, nil
	}
	var narrowed []string
	for _, p := range cleanOwned {
		if PathCoveredByEnvelope(p, parentEnvelope) {
			if !slices.Contains(narrowed, p) {
				narrowed = append(narrowed, p)
			}
			continue
		}
		matchedAncestor := false
		for _, rawEnv := range parentEnvelope {
			if strings.TrimSpace(rawEnv) == "" {
				continue
			}
			env, collapsed, eErr := SanitizePathPattern(rawEnv)
			if eErr != nil || collapsed {
				continue
			}
			if p == "." || strings.HasPrefix(env, p+"/") {
				matchedAncestor = true
				if !slices.Contains(narrowed, env) {
					narrowed = append(narrowed, env)
				}
			}
		}
		if !matchedAncestor {
			return nil, fmt.Errorf("parent owned_paths entry %q escapes parent path_envelope %v", p, parentEnvelope)
		}
	}
	return narrowed, nil
}

func (m *Manager) initNestedChildSwarm(_ context.Context, req InitSwarmRequest, parentSwarmID, pathLeaseMode, policy string) (*SwarmSnapshot, error) {
	parentLS, err := m.getLive(parentSwarmID)
	if err != nil {
		return nil, fmt.Errorf("parent swarm %q not found: %w", parentSwarmID, err)
	}

	now := m.nowForLineage().UTC()
	childSwarmID := newSwarmID()

	// Phase 1: Validate parent lease, recursion guardrails, path envelope, token bucket,
	// runaway breaker, active swarm slot, and sign DelegationGrant under parentLS.mu.
	parentLS.mu.Lock()
	if parentLS.state.Status != SwarmStatusActive {
		parentLS.mu.Unlock()
		return nil, fmt.Errorf("parent swarm %q is not active (status=%s)", parentSwarmID, parentLS.state.Status)
	}

	var parentWorker *MemberRecord
	for _, mem := range parentLS.state.Members {
		if mem != nil && mem.ConversationID == req.CoordinatorConvID {
			parentWorker = mem
			break
		}
	}
	if parentWorker == nil || parentWorker.State == MemberStateKilled {
		parentLS.mu.Unlock()
		return nil, fmt.Errorf("caller conversation %q is not an active member of parent swarm %q", req.CoordinatorConvID, parentSwarmID)
	}
	if parentWorker.Role != RoleWorker {
		parentLS.mu.Unlock()
		return nil, fmt.Errorf("only an active leased RoleWorker may sprout a nested child swarm (caller @%s has role=%s)", parentWorker.Name, parentWorker.Role)
	}

	// Cycle check against parent coordinator and ancestor LineageConvIDs.
	var parentLineage SwarmLineage
	if parentLS.state.Lineage != nil {
		parentLineage = *parentLS.state.Lineage
	}
	if req.CoordinatorConvID == parentLS.state.CoordinatorConvID || slices.Contains(parentLineage.LineageConvIDs, req.CoordinatorConvID) {
		parentLS.mu.Unlock()
		return nil, fmt.Errorf("recursion cycle rejected: conversation %q already coordinates an ancestor swarm in lineage", req.CoordinatorConvID)
	}

	// Resolve parent task (auto-infer if worker holds exactly 1 active lease).
	var parentTask *TaskRecord
	if tn := sanitizeName(req.ParentTaskName); tn != "" {
		t := parentLS.state.Tasks[tn]
		if t == nil {
			t = parentLS.state.Tasks[strings.TrimSpace(req.ParentTaskName)]
		}
		if t == nil {
			parentLS.mu.Unlock()
			return nil, fmt.Errorf("parent task %q not found in swarm %q", req.ParentTaskName, parentSwarmID)
		}
		if t.Status != TaskStatusActive || t.Assignee != parentWorker.Name || t.Lease == nil {
			parentLS.mu.Unlock()
			return nil, fmt.Errorf("parent task %q must be active and leased to @%s (status=%s assignee=@%s)", t.Name, parentWorker.Name, t.Status, t.Assignee)
		}
		parentTask = t
	} else {
		var activeHeld []*TaskRecord
		for _, tn := range parentLS.state.TaskOrder {
			if t := parentLS.state.Tasks[tn]; t != nil && t.Status == TaskStatusActive && t.Assignee == parentWorker.Name && t.Lease != nil {
				activeHeld = append(activeHeld, t)
			}
		}
		if len(activeHeld) != 1 {
			parentLS.mu.Unlock()
			return nil, fmt.Errorf("parent_task_name is required (worker @%s holds %d active tasks in %s)", parentWorker.Name, len(activeHeld), parentSwarmID)
		}
		parentTask = activeHeld[0]
	}

	// Compute ancestor witnesses (both ConversationID and PublicID) and reject witness->descendant reuse.
	ancWitnessSet := make(map[string]struct{}, len(parentLineage.AncestorWitnessIDs)+len(parentTask.RequiredWitnesses)*2)
	var ancWitnesses []string
	addAncWit := func(id string) {
		id = strings.TrimSpace(id)
		if id == "" {
			return
		}
		if _, dup := ancWitnessSet[id]; !dup {
			ancWitnessSet[id] = struct{}{}
			ancWitnesses = append(ancWitnesses, id)
		}
	}
	for _, id := range parentLineage.AncestorWitnessIDs {
		addAncWit(id)
	}
	for _, wn := range parentTask.RequiredWitnesses {
		if wm := parentLS.state.Members[wn]; wm != nil {
			addAncWit(wm.ConversationID)
			addAncWit(wm.PublicID)
		}
	}
	for _, rv := range parentTask.Reviews {
		addAncWit(rv.WitnessID)
		if wm := parentLS.state.Members[rv.Witness]; wm != nil {
			addAncWit(wm.ConversationID)
			addAncWit(wm.PublicID)
		}
	}
	if _, blocked := ancWitnessSet[req.CoordinatorConvID]; blocked {
		parentLS.mu.Unlock()
		return nil, fmt.Errorf("cross-tree witness independence violation: ancestor witness conversation %q cannot coordinate child swarm", req.CoordinatorConvID)
	}
	if _, blocked := ancWitnessSet[parentWorker.PublicID]; blocked {
		parentLS.mu.Unlock()
		return nil, fmt.Errorf("cross-tree witness independence violation: ancestor witness public_id %s cannot coordinate child swarm", parentWorker.PublicID)
	}

	// Enforce depth, policy narrowing, parallel branch, children/node, breaker, token bucket, and active swarm caps.
	explicitReqMaxRank := req.Recursion != nil && req.Recursion.MaxCostTierRank > 0
	parentPolicy := effectiveRecursionPolicy(parentLS.state.Recursion)
	reqPolicy := parentPolicy
	if req.Recursion != nil {
		reqPolicy = *req.Recursion
	}
	if req.IdleTTLSeconds > 0 {
		reqPolicy.IdleTTLSeconds = req.IdleTTLSeconds
	}
	if req.TTLSeconds > 0 {
		reqPolicy.TTLSeconds = req.TTLSeconds
	}
	childPolicy := narrowRecursionPolicy(parentPolicy, reqPolicy)

	childDepth := parentLS.depth + 1
	if parentLS.depth >= parentPolicy.MaxDepth || childDepth > HardMaxRecursionDepth {
		parentLS.mu.Unlock()
		return nil, fmt.Errorf("recursion max_depth=%d reached (parent depth=%d cannot sprout depth=%d)", parentPolicy.MaxDepth, parentLS.depth, childDepth)
	}
	childAnnealMode, childAutoDepthDecay, childWTUCtx, annealErr := resolveSwarmAnnealingConfig(
		req.AutoSettle,
		req.AnnealingMode,
		req.AutoDepthDecay,
		req.WTUOffloadCtxTokens,
		parentLS.state.AnnealingMode,
		parentLS.state.AnnealingMode != "" || parentLS.state.AutoDepthDecay,
		parentLS.state.AutoDepthDecay,
		parentLS.state.WTUOffloadCtxTokens,
	)
	if annealErr != nil {
		parentLS.mu.Unlock()
		return nil, annealErr
	}
	if !explicitReqMaxRank && parentLS.state.AutoDepthDecay {
		parentRank := 0
		if parentWorker.ModelEnum != "" || parentWorker.ModelLabel != "" || parentWorker.ModelRequested != "" {
			parentRank = InferModelCostRank(parentWorker.ModelLabel, parentWorker.ModelEnum, parentWorker.ModelRequested)
		}
		if parentRank <= 0 {
			parentRank = CostTierRank(parentWorker.CostTier)
		}
		if parentRank <= 0 {
			if parentLS.depth == 0 {
				parentRank = 4
			} else {
				parentRank = 3
			}
		}
		if parentPolicy.MaxCostTierRank > 0 && parentRank > parentPolicy.MaxCostTierRank {
			parentRank = parentPolicy.MaxCostTierRank
		}
		decayedRank := 2
		if childDepth <= 2 {
			decayedRank = max(2, parentRank-1)
		}
		if req.ReadOnly || (parentTask.ReadOnly && (NormalizeCostTier(parentTask.CostTier) == "" || NormalizeCostTier(parentTask.CostTier) == CostTierTrivial)) || parentRank <= 1 {
			decayedRank = 1
		}
		if parentPolicy.MaxCostTierRank > 0 && decayedRank > parentPolicy.MaxCostTierRank {
			decayedRank = parentPolicy.MaxCostTierRank
		}
		childPolicy.MaxCostTierRank = decayedRank
	}

	tracker := parentLS.treeTracker
	if tracker == nil {
		parentLS.mu.Unlock()
		return nil, fmt.Errorf("parent swarm %q missing rootTreeTracker", parentSwarmID)
	}

	if activeChildren := tracker.ActiveChildCount(parentSwarmID); activeChildren >= parentPolicy.MaxChildrenPerNode {
		parentLS.mu.Unlock()
		return nil, fmt.Errorf("max_children_per_node=%d reached on parent swarm %s", parentPolicy.MaxChildrenPerNode, parentSwarmID)
	}
	if !parentPolicy.AllowParallelBranch {
		for _, existingChild := range parentTask.ChildSwarmIDs {
			if tracker.IsSwarmActive(existingChild) {
				parentLS.mu.Unlock()
				return nil, fmt.Errorf("parent task %q already has active child swarm %s (enable allow_parallel_branches to run concurrent branches)", parentTask.Name, existingChild)
			}
		}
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
	baseEnvelope, envErr := deriveParentBaseEnvelope(parentTask.OwnedPaths, parentLineage.PathEnvelope)
	if envErr != nil {
		parentLS.mu.Unlock()
		return nil, fmt.Errorf("parent path_envelope invalid: %w", envErr)
	}
	var childEnvelope []string
	if len(req.PathEnvelope) > 0 {
		childEnvelope, err = ValidatePathEnvelope(req.PathEnvelope, baseEnvelope)
		if err != nil {
			parentLS.mu.Unlock()
			return nil, fmt.Errorf("child path_envelope invalid: %w", err)
		}
	} else if len(baseEnvelope) > 0 {
		childEnvelope, err = ValidatePathEnvelope(baseEnvelope, parentLineage.PathEnvelope)
		if err != nil {
			parentLS.mu.Unlock()
			return nil, fmt.Errorf("parent path_envelope invalid: %w", err)
		}
	}

	// Reserve active swarm slot before releasing parentLS.mu.
	if err := tracker.ReserveActiveSwarm(childSwarmID); err != nil {
		parentLS.mu.Unlock()
		return nil, err
	}
	releaseReservedSwarm := func() {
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
	rootBudget := tracker.BudgetSnapshot()
	childBudget := TreeBudget{
		IdleTTLSeconds: childPolicy.IdleTTLSeconds,
	}
	shareBps := req.BudgetShare
	if shareBps == 0 && parentPolicy.DefaultChildShareBps > 0 {
		shareBps = parentPolicy.DefaultChildShareBps
	}
	if shareBps > 10000 {
		shareBps = 10000
	}
	if shareBps > 0 {
		if m.usageTracker != nil {
			childBudget.BaselineTokens = m.usageTracker.TotalTokensForConvs([]string{req.CoordinatorConvID})
		}
		if rootBudget.MaxTokens > 0 {
			childBudget.OptionalCapTokens = (rootBudget.MaxTokens * uint64(shareBps)) / 10000
			if childBudget.OptionalCapTokens == 0 {
				childBudget.OptionalCapTokens = 1
			}
		}
		if rootBudget.MaxWeightedUnits > 0 {
			childBudget.OptionalCapUnits = (rootBudget.MaxWeightedUnits * uint64(shareBps)) / 10000
			if childBudget.OptionalCapUnits == 0 {
				childBudget.OptionalCapUnits = 1
			}
		}
	}
	if req.Budget != nil {
		if req.Budget.OptionalCapTokens > 0 && (childBudget.OptionalCapTokens == 0 || req.Budget.OptionalCapTokens < childBudget.OptionalCapTokens) {
			childBudget.OptionalCapTokens = req.Budget.OptionalCapTokens
			if childBudget.BaselineTokens == 0 && m.usageTracker != nil {
				childBudget.BaselineTokens = m.usageTracker.TotalTokensForConvs([]string{req.CoordinatorConvID})
			}
		}
		if req.Budget.OptionalCapUnits > 0 && (childBudget.OptionalCapUnits == 0 || req.Budget.OptionalCapUnits < childBudget.OptionalCapUnits) {
			childBudget.OptionalCapUnits = req.Budget.OptionalCapUnits
		}
	}
	// Hard wall-clock deadline inherited via min(parentDeadline, now+childPolicy.TTLSeconds).
	var deadline time.Time
	if parentLS.state.Budget != nil && parentLS.state.Budget.DeadlineAtUTC != "" {
		if parsed, pErr := time.Parse(time.RFC3339Nano, parentLS.state.Budget.DeadlineAtUTC); pErr == nil {
			deadline = parsed
		}
	}
	if childPolicy.TTLSeconds > 0 {
		reqDL := now.Add(time.Duration(childPolicy.TTLSeconds) * time.Second)
		if deadline.IsZero() || reqDL.Before(deadline) {
			deadline = reqDL
		}
	}
	if !deadline.IsZero() {
		childBudget.DeadlineAtUTC = deadline.UTC().Format(time.RFC3339Nano)
	}

	// Derive NX-5 kernel-enforced ParentLeaseRef and narrowed AttenuatedEnvelope from parentTask.Lease.
	var parentWitnessPubIDs []string
	for _, wn := range parentTask.RequiredWitnesses {
		if wm := parentLS.state.Members[wn]; wm != nil && wm.PublicID != "" {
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
			childBudget.AllocatedTokens = allocReceipt.Receipt.Amount
			childBudget.LedgerSeq = allocReceipt.Receipt.Seq
			rh := allocReceipt.Receipt.Hash()
			childBudget.LedgerReceiptHead = hex.EncodeToString(rh[:])
			childBudget.LedgerStateRoot = hex.EncodeToString(allocReceipt.Receipt.StateRoot[:])
		}
	}
	releaseAllocatedBudget := func() {
		if allocatedChildBudget {
			_, _ = tracker.ReclaimChildBudget(childSwarmID, parentSwarmID, allocSigner)
			allocatedChildBudget = false
		}
	}

	grantDraft := DelegationGrant{
		Version:          1,
		RootSwarmID:      rootSwarmID,
		ParentSwarmID:    parentSwarmID,
		ParentGoalID:     parentLS.state.NexumGoalID,
		ParentTaskID:     parentTask.TaskID,
		ParentGeneration: parentTask.Generation,
		DelegatePubID:    parentWorkerPub.ID(),
		ChildSwarmID:     childSwarmID,
		Depth:            childDepth,
		PathEnvelope:     slices.Clone(childEnvelope),
		Policy:           childPolicy,
		Budget:           childBudget,
		IssuedAtUTC:      now.Format(time.RFC3339Nano),
		ExpiresAtUTC:     childBudget.DeadlineAtUTC,
	}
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
	lineageConvs := append(slices.Clone(parentLineage.LineageConvIDs), parentLS.state.CoordinatorConvID)

	childWS := slices.Clone(req.WorkspaceURIs)
	if len(childWS) == 0 {
		if parentWorker.Worktree != nil && parentWorker.Worktree.URI != "" {
			childWS = []string{parentWorker.Worktree.URI}
		} else {
			childWS = slices.Clone(parentLS.state.WorkspaceURIs)
		}
	}
	if req.PathLeaseMode == "" && parentLS.state.PathLeaseMode != "" {
		pathLeaseMode = parentLS.state.PathLeaseMode
	}
	childPlacementPolicy := ""
	if raw := strings.TrimSpace(req.PlacementPolicy); raw != "" {
		childPlacementPolicy = NormalizePlacementPolicy(raw)
	} else if raw := strings.TrimSpace(parentLS.state.PlacementPolicy); raw != "" {
		childPlacementPolicy = NormalizePlacementPolicy(raw)
	}
	inheritVerifiers := true
	if req.InheritVerifiers != nil {
		inheritVerifiers = *req.InheritVerifiers
	}
	defaultWitStrategy := strings.ToLower(strings.TrimSpace(req.DefaultWitnessStrategy))
	if defaultWitStrategy == "" {
		defaultWitStrategy = parentLS.state.DefaultWitnessStrategy
	}
	defaultWitCount := req.DefaultWitnessCount
	if defaultWitCount <= 0 {
		defaultWitCount = parentLS.state.DefaultWitnessCount
	}
	requireStrictCrossFamily := req.RequireStrictCrossFamily || parentLS.state.RequireStrictCrossFamily
	allowPrefixStealAfterSec := req.AllowPrefixStealAfterSec
	if allowPrefixStealAfterSec <= 0 {
		allowPrefixStealAfterSec = parentLS.state.AllowPrefixStealAfterSec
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
	if m.nexumCacheBytesPerSwarm != 0 {
		applyNexumCacheBudget(stores, m.nexumCacheBytesPerSwarm)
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
	completionPolicy := "Finalize every committed task via ProtocolVersionV2 witness review or explicit incomplete closeout"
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
		escalationLadder = slices.Clone(DefaultEscalationLadder)
	}
	maxAutoRework := req.MaxAutoRework
	if req.AutoSettle && maxAutoRework <= 0 {
		maxAutoRework = 2
	}

	lineage := &SwarmLineage{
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
		AnnealingMode:            childAnnealMode,
		AutoDepthDecay:           childAutoDepthDecay,
		WTUOffloadCtxTokens:      childWTUCtx,
		DefaultWitnessStrategy:   defaultWitStrategy,
		DefaultWitnessCount:      defaultWitCount,
		RequireStrictCrossFamily: requireStrictCrossFamily,
		AllowPrefixStealAfterSec: allowPrefixStealAfterSec,
		PathLeaseMode:            pathLeaseMode,
		ConstitutionalL0:         childL0,
		ConstitutionalL0Hash:     childL0Hash,
		Lineage:                  lineage,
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

	var initCap int64
	if m.nexumCacheBytesPerSwarm > 0 {
		initCap = m.nexumCacheBytesPerSwarm
	}
	childLS := &liveSwarm{
		swarmID:        childSwarmID,
		depth:          childDepth,
		dir:            dir,
		state:          st,
		stores:         stores,
		storesLease:    lease,
		storesCapBytes: initCap,
		vault:          vault,
		artifacts:      arts,
		stateStore:     stateStore,
		sqlState:       sqlSt,
		boardPath:      filepath.Join(dir, "board.jsonl"),
		statePath:      filepath.Join(dir, "state.json"),
		boardLoaded:    true,
		inFlightOps:    make(map[string]uint64),
		treeTracker:    tracker,
		mgr:            m,
	}
	childLS.boardLoadedAtomic.Store(true)
	childLS.lastActivityUnixNano.Store(now.UnixNano())
	childLS.active.Store(true)
	childLS.idxDirty.Store(true)

	// Phase 3: Re-verify parent task is still active & record child pointer under parentLS.mu
	// (strict ascending lock order: parentLS.mu -> childLS.mu — child is unpublished so zero contention!).
	parentLS.mu.Lock()
	curTask := parentLS.state.Tasks[parentTaskName]
	if parentLS.state.Status != SwarmStatusActive || curTask == nil || curTask.Status != TaskStatusActive || curTask.Generation != parentGen {
		parentLS.mu.Unlock()
		cleanupStores()
		return nil, fmt.Errorf("parent task %q changed state concurrently while sprouting child swarm", parentTaskName)
	}
	if !parentPolicy.AllowParallelBranch {
		for _, existingChild := range curTask.ChildSwarmIDs {
			if tracker.IsSwarmActive(existingChild) {
				parentLS.mu.Unlock()
				cleanupStores()
				return nil, fmt.Errorf("parent task %q already sprouted concurrent child swarm %s", parentTaskName, existingChild)
			}
		}
	}
	if inheritVerifiers {
		attachLazyVerifierPoolLocked(parentLS, childLS)
	}
	if parentLS.state.Lineage == nil {
		parentLS.state.Lineage = &SwarmLineage{RootSwarmID: rootSwarmID}
	}
	parentLS.state.Lineage.ChildSwarmIDs = append(parentLS.state.Lineage.ChildSwarmIDs, childSwarmID)
	curTask.DelegatedChildSwarmID = childSwarmID
	curTask.ChildSwarmIDs = append(curTask.ChildSwarmIDs, childSwarmID)
	curTask.UpdatedAt = now
	parentLS.state.UpdatedAt = now
	_, _ = parentLS.appendBoardLocked(BoardEntry{
		Kind:     BoardKindCommitment,
		Action:   "child_swarm_sprouted",
		Author:   parentMemberName,
		TaskName: parentTaskName,
		Text:     fmt.Sprintf("Sprouted nested child swarm %s (depth=%d) for task %q", childSwarmID, childDepth, parentTaskName),
		Head:     goalID,
		Meta: map[string]string{
			"child_swarm_id":        childSwarmID,
			"depth":                 strconv.Itoa(childDepth),
			"delegation_grant_hash": shortStr(grantHash, 16),
		},
	})
	parentLS.dirtySet.MarkMeta()
	parentLS.dirtySet.MarkTask(parentTaskName)
	_ = parentLS.flushDirtyLocked()
	parentLS.mu.Unlock()

	tracker.RegisterSwarm(childSwarmID, parentSwarmID, &childLS.lastActivityUnixNano, true, now)
	tracker.RegisterChildBudget(childSwarmID, childBudget)
	tracker.RegisterExistingMember(childSwarmID, req.CoordinatorConvID)
	tracker.touchSubtreeActivity(childSwarmID, now)

	if m.pathIndex != nil {
		m.pathIndex.RegisterSwarmWorkspaces(childSwarmID, childWS)
	}
	m.registerSwarmWorkspaceWithRoot(childSwarmID, rootSwarmID, st.Title, st.GoalPurpose, childWS)

	childLS.mu.Lock()
	_, _ = childLS.appendBoardLocked(BoardEntry{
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
	_ = childLS.flushDirtyLocked()
	snap := cloneSwarmSnapshot(childLS.state)
	childLS.mu.Unlock()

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
	if m.nexumCacheBytesPerSwarm != 0 {
		applyNexumCacheBudget(stores, m.nexumCacheBytesPerSwarm)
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
	completionPolicy := "Finalize every committed task via ProtocolVersionV2 witness review or explicit incomplete closeout"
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
	budgetCopy := req.Grant.Budget
	if budgetCopy.IdleTTLSeconds == 0 {
		budgetCopy.IdleTTLSeconds = childPolicy.IdleTTLSeconds
	}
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
	var initCap int64
	if m.nexumCacheBytesPerSwarm > 0 {
		initCap = m.nexumCacheBytesPerSwarm
	}
	ls := &liveSwarm{
		swarmID:        childSwarmID,
		depth:          childDepth,
		dir:            dir,
		state:          st,
		stores:         stores,
		storesLease:    lease,
		storesCapBytes: initCap,
		vault:          vault,
		artifacts:      arts,
		stateStore:     stateStore,
		sqlState:       sqlSt,
		boardPath:      filepath.Join(dir, "board.jsonl"),
		statePath:      filepath.Join(dir, "state.json"),
		boardLoaded:    true,
		inFlightOps:    make(map[string]uint64),
		treeTracker:    tracker,
		mgr:            m,
	}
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
	_, _ = ls.appendBoardLocked(BoardEntry{
		Kind:   BoardKindCommitment,
		Action: "goal_created",
		Author: RoleCoordinator,
		Text:   fmt.Sprintf("Initialized Remote Child Swarm %q (depth=%d, parent=%s)", title, childDepth, req.Grant.ParentSwarmID),
		Head:   goalID,
		Meta:   map[string]string{"goal_id": goalID, "delegation_grant_hash": shortStr(grantHash, 16)},
	})
	ls.dirtySet.MarkAll()
	_ = ls.flushDirtyLocked()
	snap := cloneSwarmSnapshot(ls.state)
	ls.mu.Unlock()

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

// --- Subtree Collection, Cascade Finish, PruneChildSwarm & MergeChildWorktree ---

// collectSubtreeSwarmsBFS walks downward from rootID in ascending depth order
// locking at most ONE ls.mu.RLock() at a time (zero nested parent/child locks).
func (m *Manager) collectSubtreeSwarmsBFS(rootID string) []*liveSwarm {
	visited := make(map[string]bool)
	queue := []string{rootID}
	var out []*liveSwarm
	for len(queue) > 0 {
		curID := queue[0]
		queue = queue[1:]
		if curID == "" || visited[curID] {
			continue
		}
		visited[curID] = true
		ls, err := m.getLiveShallow(curID)
		if err != nil || ls == nil {
			continue
		}
		out = append(out, ls)
		ls.mu.RLock()
		var children []string
		if ls.state != nil {
			if ls.state.Lineage != nil {
				children = append(children, ls.state.Lineage.ChildSwarmIDs...)
			}
			for _, t := range ls.state.Tasks {
				if t != nil {
					if t.DelegatedChildSwarmID != "" {
						children = append(children, t.DelegatedChildSwarmID)
					}
					children = append(children, t.ChildSwarmIDs...)
				}
			}
		}
		ls.mu.RUnlock()
		for _, cid := range children {
			if cid != "" && !visited[cid] {
				queue = append(queue, cid)
			}
		}
	}
	return out
}

// FinishSwarmWithCascade finishes or cancels a swarm, optionally cascading to
// active child swarms bottom-up. Authorized for @coordinator or any ancestor @coordinator.
func (m *Manager) FinishSwarmWithCascade(ctx context.Context, swarmID, callerConvID, status string, killMembers, cascade bool) (*SwarmSnapshot, error) {
	return m.finishSwarmCascadeWithForce(ctx, swarmID, callerConvID, status, killMembers, cascade, false)
}

// FinishSwarmWithForce finishes or cancels a swarm, optionally cascading to
// active child swarms bottom-up. When status == SwarmStatusCompleted and !force,
// fails closed before cascade or member teardown if any non-terminal task or
// open AccordGate remains. Authorized for @coordinator or any ancestor @coordinator.
func (m *Manager) FinishSwarmWithForce(ctx context.Context, swarmID, callerConvID, status string, killMembers, cascade, force bool) (*SwarmSnapshot, error) {
	return m.finishSwarmCascadeWithForce(ctx, swarmID, callerConvID, status, killMembers, cascade, force)
}

func (m *Manager) finishSwarmCascade(ctx context.Context, swarmID, callerConvID, status string, killMembers, cascade bool) (*SwarmSnapshot, error) {
	return m.finishSwarmCascadeWithForce(ctx, swarmID, callerConvID, status, killMembers, cascade, false)
}

func unfinishedForCompletionLocked(st *SwarmSnapshot) (openTasks []string, openAccords []string) {
	if st == nil {
		return nil, nil
	}
	seenTasks := make(map[string]struct{}, len(st.TaskOrder))
	checkTask := func(tn string, t *TaskRecord) {
		if t == nil {
			return
		}
		if !IsTaskTerminalStatus(t.Status) {
			openTasks = append(openTasks, fmt.Sprintf("%s (%s)", nonEmpty(t.Name, tn), t.Status))
		}
	}
	for _, tn := range st.TaskOrder {
		seenTasks[tn] = struct{}{}
		checkTask(tn, st.Tasks[tn])
	}
	if len(st.Tasks) > len(seenTasks) {
		var extra []string
		for tn := range st.Tasks {
			if _, ok := seenTasks[tn]; !ok {
				extra = append(extra, tn)
			}
		}
		sort.Strings(extra)
		for _, tn := range extra {
			checkTask(tn, st.Tasks[tn])
		}
	}
	if len(st.Accords) > 0 {
		keys := make([]string, 0, len(st.Accords))
		for k := range st.Accords {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			ac := st.Accords[k]
			if ac != nil && ac.Phase == nex.AccordPhaseOpen {
				openAccords = append(openAccords, nonEmpty(ac.GateID, k))
			}
		}
	}
	return openTasks, openAccords
}

func formatBoundedSample(items []string, limit int) string {
	if len(items) <= limit {
		return strings.Join(items, ", ")
	}
	return fmt.Sprintf("%s (+%d more)", strings.Join(items[:limit], ", "), len(items)-limit)
}

func errIncompleteFinish(swarmID string, openTasks, openAccords []string) error {
	var parts []string
	if len(openTasks) > 0 {
		parts = append(parts, fmt.Sprintf("%d non-terminal task(s) remain (%s)", len(openTasks), formatBoundedSample(openTasks, 5)))
	}
	if len(openAccords) > 0 {
		parts = append(parts, fmt.Sprintf("%d open accord gate(s) remain (%s)", len(openAccords), formatBoundedSample(openAccords, 5)))
	}
	return fmt.Errorf("cannot mark swarm %q completed: %s; wait via nex_wait until witness review/accords finalize, resolve them explicitly, pass status=\"cancelled\", or pass force=true",
		swarmID, strings.Join(parts, " and "))
}

// unfinishedSubtreeForCompletion inspects swarmID and all active descendant swarms
// (locking at most ONE swarm at a time) for non-terminal tasks or open AccordGates.
func (m *Manager) unfinishedSubtreeForCompletion(swarmID string, ls *liveSwarm) (openTasks []string, openAccords []string) {
	ls.mu.RLock()
	openTasks, openAccords = unfinishedForCompletionLocked(ls.state)
	ls.mu.RUnlock()

	subtree := m.collectSubtreeSwarmsBFS(swarmID)
	for _, node := range subtree {
		if node == nil || node.swarmID == swarmID || !node.active.Load() {
			continue
		}
		node.mu.RLock()
		if node.state != nil && node.state.Status == SwarmStatusActive {
			dTasks, dAccords := unfinishedForCompletionLocked(node.state)
			for _, td := range dTasks {
				openTasks = append(openTasks, fmt.Sprintf("%s/%s", node.swarmID, td))
			}
			for _, ad := range dAccords {
				openAccords = append(openAccords, fmt.Sprintf("%s/%s", node.swarmID, ad))
			}
		}
		node.mu.RUnlock()
	}
	return openTasks, openAccords
}

func (m *Manager) finishSwarmCascadeWithForce(ctx context.Context, swarmID, callerConvID, status string, killMembers, cascade, force bool) (*SwarmSnapshot, error) {
	if strings.TrimSpace(callerConvID) == "" {
		return nil, errors.New("caller_conv_id is required")
	}
	if strings.TrimSpace(swarmID) == "" {
		sid, ok := m.SwarmIDForConversation(callerConvID)
		if !ok {
			return nil, errors.New("swarm_id not found for conversation (call nex_swarm_init first)")
		}
		swarmID = sid
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return nil, err
	}
	if !m.isCoordinatorOrAncestor(ls, callerConvID) {
		return nil, errors.New("only @coordinator (or an ancestor @coordinator) may finish or cancel a swarm")
	}
	if status != SwarmStatusCompleted && status != SwarmStatusCancelled {
		status = SwarmStatusCompleted
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Recursive pre-finish unsettled-leaf barrier: fail closed BEFORE descendant cascade
	// or member teardown when marking completed without force while any non-terminal task
	// or open AccordGate remains on swarmID or any active descendant leaf.
	if status == SwarmStatusCompleted && !force {
		if openTasks, openAccords := m.unfinishedSubtreeForCompletion(swarmID, ls); len(openTasks) > 0 || len(openAccords) > 0 {
			return nil, errIncompleteFinish(swarmID, openTasks, openAccords)
		}
	}

	// Cascade to active descendant child swarms bottom-up (deepest first, zero nested locks).
	if cascade {
		subtree := m.collectSubtreeSwarmsBFS(swarmID)
		var descendants []*liveSwarm
		for _, node := range subtree {
			if node.swarmID != swarmID && node.active.Load() {
				descendants = append(descendants, node)
			}
		}
		sort.Slice(descendants, func(i, j int) bool {
			if descendants[i].depth != descendants[j].depth {
				return descendants[i].depth > descendants[j].depth
			}
			return descendants[i].swarmID > descendants[j].swarmID
		})
		for _, child := range descendants {
			if status == SwarmStatusCompleted && !force {
				child.mu.RLock()
				var cTasks, cAccords []string
				if child.state != nil && child.state.Status == SwarmStatusActive {
					cTasks, cAccords = unfinishedForCompletionLocked(child.state)
				}
				child.mu.RUnlock()
				if len(cTasks) > 0 || len(cAccords) > 0 {
					prefTasks := make([]string, 0, len(cTasks))
					for _, td := range cTasks {
						prefTasks = append(prefTasks, fmt.Sprintf("%s/%s", child.swarmID, td))
					}
					prefAccords := make([]string, 0, len(cAccords))
					for _, ad := range cAccords {
						prefAccords = append(prefAccords, fmt.Sprintf("%s/%s", child.swarmID, ad))
					}
					return nil, errIncompleteFinish(swarmID, prefTasks, prefAccords)
				}
			}
			_, _ = m.pruneSingleSwarm(ctx, child, "parent_swarm_"+status, "", true, false)
		}
	}

	var now time.Time
	var coordConv string
	var memberConvs []string
	var tracker *rootTreeTracker
	var parentSwarmID string
	acceptedTasks := 0

	// Flip ls.state.Status + ls.active.Store(false) BEFORE KillMembersBatch and immediately
	// fence pathIndex so concurrent claims/spawns cannot leave zombie [lease:write] entries.
	ls.mu.Lock()
	if status == SwarmStatusCompleted && !force {
		if openTasks, openAccords := unfinishedForCompletionLocked(ls.state); len(openTasks) > 0 || len(openAccords) > 0 {
			ls.mu.Unlock()
			return nil, errIncompleteFinish(swarmID, openTasks, openAccords)
		}
	}
	now = m.nowForLineage().UTC()
	sampleMemberOccupancyLocked(ls.state, now)
	ls.state.Status = status
	ls.active.Store(false)
	ls.idxDirty.Store(true)
	ls.state.UpdatedAt = now
	coordConv = ls.state.CoordinatorConvID
	for _, mem := range ls.state.Members {
		if mem == nil {
			continue
		}
		if mem.State == MemberStateWorking {
			setMemberStateLocked(ls.state, mem, MemberStateWaiting, now)
		}
		mem.PendingWakeSeq = 0
		if mem.ConversationID != "" {
			memberConvs = append(memberConvs, mem.ConversationID)
		}
	}
	for _, t := range ls.state.Tasks {
		if t != nil {
			if status == SwarmStatusCancelled && t.PendingReclaim != nil {
				t.PendingReclaim = nil
				if t.Status == TaskStatusWaitingPaths {
					setTaskStatusLocked(t, TaskStatusCancelled, now)
					t.UpdatedAt = now
				}
			}
			if t.Status == TaskStatusAccepted {
				acceptedTasks++
			}
		}
	}
	finishTag := fmt.Sprintf(" [SWARM %s]", strings.ToUpper(status))
	for i := range ls.state.Attention {
		if ls.state.Attention[i].Pending {
			ls.state.Attention[i].Pending = false
			ls.state.Attention[i].Summary += finishTag
		}
	}
	if ls.state.Lineage != nil {
		parentSwarmID = ls.state.Lineage.ParentSwarmID
	}
	tracker = ls.treeTracker
	_, _ = ls.appendBoardLocked(BoardEntry{
		Kind:   BoardKindSystem,
		Action: "swarm_" + status,
		Author: RoleCoordinator,
		Text:   fmt.Sprintf("Swarm marked %s by @%s", status, RoleCoordinator),
	})
	ls.dirtySet.MarkAll()
	_ = ls.flushDirtyLocked()
	snap := cloneSwarmSnapshot(ls.state)
	isChild := ls.depth > 0
	sid := ls.swarmID
	ls.mu.Unlock()

	var affectedSwarms []string
	if m.pathIndex != nil {
		affectedSwarms = m.pathIndex.FenceAndReleaseSwarm(sid)
	}

	// Tear down non-coordinator members respecting shared/inherited detach protection,
	// propagating any worktree/teardown errors instead of swallowing them.
	var killErr error
	if killMembers {
		kRes, kErr := m.KillMembersBatch(ctx, KillMembersBatchRequest{
			SwarmID:      sid,
			CallerConvID: coordConv,
			KillAll:      true,
			Force:        force,
		})
		if kErr != nil {
			killErr = kErr
		} else if kRes != nil && len(kRes.Errors) > 0 {
			killErr = fmt.Errorf("kill members during swarm %s: %s", status, strings.Join(kRes.Errors, "; "))
		}
		ls.mu.RLock()
		if ls.state != nil {
			snap = cloneSwarmSnapshot(ls.state)
		}
		ls.mu.RUnlock()
	}

	m.revokeExecSwarm(sid)
	_ = m.ResolveSwarmWorkspaceNotes(sid, status)
	m.unregisterSwarmWorkspace(sid)
	UnregisterBlackboardPutHook(sid)
	if m.localActive != nil {
		m.localActive.ReleaseSwarm(sid)
	}
	if tracker != nil {
		tracker.ReleaseSwarmConcurrentActive(sid)
		for _, cid := range memberConvs {
			tracker.DetachMember(sid, cid)
		}
		tracker.ReleaseActiveSwarm(sid)
		if isChild && parentSwarmID != "" {
			tracker.RecordChildOutcome(parentSwarmID, acceptedTasks, now)
		}
	}
	m.releaseSwarmAIMDSlots(sid)
	if isChild {
		// Remove terminal child swarm from byConv so parent worker/verifiers route back cleanly.
		m.removeSwarmFromByConv(sid, memberConvs)
	}
	if m.wt != nil {
		_ = m.wt.CleanupSwarmDir(sid)
	}
	// Release SQLite/Nexum handles on ALL terminal swarms (both root and child) so completed
	// root swarms never permanently hold open DB FDs or uncheckpointed WAL files. Subsequent
	// post-finish reads lazily reopen and release on idle via acquireSwarmStores.
	m.closeEffectOutbox(sid)
	_ = m.markSwarmStoresClosing(ls)
	if len(affectedSwarms) > 0 {
		m.scheduleDrainWaitingPathsAndDispatch(affectedSwarms)
	}
	m.syncActiveConvsIndex()
	if killErr != nil {
		return snap, killErr
	}
	return snap, nil
}

// PruneChildSwarm cancels a child swarm (and any nested descendants bottom-up),
// detaching shared/inherited verifiers without cancelling their live parent cascades,
// closing open tasks with IncompleteReturn when keepPartial=true, removing child
// worktrees bottom-up, releasing path leases & rootTreeTracker ref-counts, closing
// child SQLite DBs once inFlight==0, clearing parent TaskRecord.DelegatedChildSwarmID
// (preserving ChildSwarmIDs audit history), and waking parent worker W.
func (m *Manager) PruneChildSwarm(ctx context.Context, callerConvID, childSwarmID, reason string, keepPartial bool) (*SwarmSnapshot, error) {
	return m.PruneChildSwarmWithDisposition(ctx, callerConvID, childSwarmID, reason, "", keepPartial)
}

// PruneChildSwarmWithDisposition cancels a child swarm (and any nested descendants bottom-up)
// with an explicit disposition (such as PruneDispositionTournamentEliminated to exempt
// intentional tournament prunes from RunawayChildFailThreshold).
func (m *Manager) PruneChildSwarmWithDisposition(ctx context.Context, callerConvID, childSwarmID, reason, disposition string, keepPartial bool) (*SwarmSnapshot, error) {
	if strings.TrimSpace(callerConvID) == "" {
		return nil, errors.New("caller_conv_id is required")
	}
	childLS, err := m.getLive(childSwarmID)
	if err != nil {
		return nil, err
	}
	if !m.isCoordinatorOrAncestor(childLS, callerConvID) {
		return nil, fmt.Errorf("only child @coordinator or an ancestor @coordinator may prune child swarm %q", childSwarmID)
	}
	return m.pruneChildSwarmInternal(ctx, childLS, reason, disposition, keepPartial)
}

func normalizePruneDisposition(reason, disposition string) string {
	d := strings.ToLower(strings.TrimSpace(disposition))
	if d != "" {
		return d
	}
	r := strings.ToLower(strings.TrimSpace(reason))
	if r == PruneDispositionTournamentEliminated || strings.HasPrefix(r, PruneDispositionTournamentEliminated+":") {
		return PruneDispositionTournamentEliminated
	}
	return ""
}

func (m *Manager) pruneChildSwarmInternal(ctx context.Context, childLS *liveSwarm, reason, disposition string, keepPartial bool) (*SwarmSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	reason = nonEmpty(strings.TrimSpace(reason), "pruned")
	disposition = normalizePruneDisposition(reason, disposition)
	subtree := m.collectSubtreeSwarmsBFS(childLS.swarmID)
	// Sort bottom-up (deepest first) so nested child worktrees & DBs tear down before parents.
	sort.Slice(subtree, func(i, j int) bool {
		if subtree[i].depth != subtree[j].depth {
			return subtree[i].depth > subtree[j].depth
		}
		return subtree[i].swarmID > subtree[j].swarmID
	})

	var targetSnap *SwarmSnapshot
	for _, node := range subtree {
		isTarget := node.swarmID == childLS.swarmID
		snap, err := m.pruneSingleSwarm(ctx, node, reason, disposition, keepPartial, isTarget)
		if err != nil && isTarget {
			return nil, err
		}
		if isTarget {
			targetSnap = snap
		}
	}
	m.syncActiveConvsIndex()
	return targetSnap, nil
}

func (m *Manager) pruneSingleSwarm(ctx context.Context, node *liveSwarm, reason, disposition string, keepPartial, notifyParent bool) (*SwarmSnapshot, error) {
	if node == nil {
		return nil, errors.New("nil swarm")
	}
	now := m.nowForLineage().UTC()
	sid := node.swarmID

	// 1. If keepPartial, close open active/reported/reviewed tasks honestly via IncompleteReturn.
	var openTaskNames []string
	node.mu.RLock()
	for _, tn := range node.state.TaskOrder {
		t := node.state.Tasks[tn]
		if t != nil && t.Lease != nil && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) {
			openTaskNames = append(openTaskNames, tn)
		}
	}
	node.mu.RUnlock()

	if keepPartial && len(openTaskNames) > 0 {
		_ = m.ensureVaultAndArtifacts(node)
		node.mu.Lock()
		for _, tn := range openTaskNames {
			t := node.state.Tasks[tn]
			if t == nil || t.Lease == nil {
				continue
			}
			if t.Status != TaskStatusActive && t.Status != TaskStatusReported && t.Status != TaskStatusReviewed {
				continue
			}
			_, _, _, _, _ = node.resolveTaskLocked(RoleCoordinator, ResolveTaskRequest{
				SwarmID:     sid,
				TaskName:    tn,
				Outcome:     "incomplete",
				Reason:      "pruned: " + reason,
				PartialNote: fmt.Sprintf("Task %q closed incomplete during child swarm prune (%s).", tn, reason),
			}, true, true, true, 0)
		}
		node.mu.Unlock()
	}

	// 2. Snapshot members & parent lineage under node.mu.RLock().
	type memberTeardown struct {
		name      string
		convID    string
		role      string
		inherited bool
		transport string
		wtInfo    *worktree.Info
		memCopy   *MemberRecord
	}
	var members []memberTeardown
	var allConvs []string
	var parentSwarmID, parentTaskName, parentMember string
	var poolSwarmID string
	var tracker *rootTreeTracker
	acceptedTasks := 0

	node.mu.RLock()
	if node.state != nil {
		if node.state.Lineage != nil {
			parentSwarmID = node.state.Lineage.ParentSwarmID
			parentTaskName = node.state.Lineage.ParentTaskName
			parentMember = node.state.Lineage.ParentMember
			poolSwarmID = node.state.Lineage.VerifierPoolSwarmID
		}
		for _, t := range node.state.Tasks {
			if t != nil && t.Status == TaskStatusAccepted {
				acceptedTasks++
			}
		}
		for _, mem := range node.state.Members {
			if mem == nil {
				continue
			}
			if mem.ConversationID != "" {
				allConvs = append(allConvs, mem.ConversationID)
			}
			if mem.Name == RoleCoordinator || mem.State == MemberStateKilled {
				continue
			}
			members = append(members, memberTeardown{
				name:      mem.Name,
				convID:    mem.ConversationID,
				role:      mem.Role,
				inherited: mem.Inherited,
				transport: mem.Transport,
				wtInfo:    cloneWorktreeInfo(mem.Worktree),
				memCopy:   cloneMember(mem),
			})
		}
	}
	tracker = node.treeTracker
	node.mu.RUnlock()

	// 3. Enqueue background transcript archival first so gzip.BestSpeed overlaps worktree
	// removal and LS cancellation; never touch shared/inherited verifiers (rt2-C3).
	var ownedMembers []memberTeardown
	for _, mt := range members {
		isShared := mt.inherited || m.activeMembershipCount(mt.convID) > 1
		if isShared {
			if tracker != nil && poolSwarmID != "" && mt.role == RoleVerifier {
				node.mu.RLock()
				inFlightHere := 0
				for _, t := range node.state.Tasks {
					if t != nil && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) &&
						slices.Contains(t.RequiredWitnesses, mt.name) &&
						!slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mt.name }) {
						inFlightHere++
					}
				}
				node.mu.RUnlock()
				if inFlightHere > 0 {
					tracker.AdjustPoolVerifierInFlight(poolSwarmID, mt.name, -inFlightHere)
				}
			}
			continue
		}
		ownedMembers = append(ownedMembers, mt)
	}
	archChs := make([]<-chan string, 0, len(ownedMembers))
	for _, mt := range ownedMembers {
		if ch := m.enqueueArchiveMemberTranscript(sid, mt.name, mt.convID); ch != nil {
			archChs = append(archChs, ch)
		}
	}
	for _, mt := range ownedMembers {
		if mt.wtInfo != nil {
			_, _ = m.wt.Remove(ctx, mt.wtInfo.RepoRoot, mt.wtInfo.Path, mt.wtInfo.BaseCommit, true)
		}
		if mt.transport == TransportComlink {
			if disp := m.getFederationDispatcher(); disp != nil {
				cCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				_ = disp.CloseRemoteMember(cCtx, sid, mt.memCopy)
				cancel()
			}
		} else if mt.transport == TransportExec || activeconv.IsExecConvID(mt.convID) {
			m.revokeExecMember(sid, mt.name)
		} else if m.ls != nil && mt.convID != "" {
			cCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			_ = m.ls.CancelCascadeInvocation(cCtx, mt.convID, true)
			cancel()
		}
	}

	// 4. Mark swarm pruned and flush final state.
	node.mu.Lock()
	now = m.nowForLineage().UTC()
	sampleMemberOccupancyLocked(node.state, now)
	node.state.Status = SwarmStatusPruned
	node.state.PruneReason = reason
	disposition = normalizePruneDisposition(reason, disposition)
	node.state.PruneDisposition = disposition
	prunedAt := now
	node.state.PrunedAt = &prunedAt
	node.state.UpdatedAt = now
	node.active.Store(false)
	node.idxDirty.Store(true)
	for _, mem := range node.state.Members {
		if mem == nil {
			continue
		}
		if mem.Name != RoleCoordinator {
			setMemberStateLocked(node.state, mem, MemberStateKilled, now)
		} else if mem.State == MemberStateWorking {
			setMemberStateLocked(node.state, mem, MemberStateWaiting, now)
		}
		mem.WaitingExplicit = false
		mem.PendingWakeSeq = 0
		mem.LastActiveAt = now
	}
	for _, t := range node.state.Tasks {
		if t != nil && t.Status == TaskStatusWaitingPaths {
			t.PendingReclaim = nil
			setTaskStatusLocked(t, TaskStatusIncomplete, now)
			t.UpdatedAt = now
		}
	}
	for i := range node.state.Attention {
		if node.state.Attention[i].Pending {
			node.state.Attention[i].Pending = false
			node.state.Attention[i].Summary += " [SWARM PRUNED]"
		}
	}
	pruneMeta := map[string]string{
		"reason":       reason,
		"keep_partial": fmt.Sprintf("%t", keepPartial),
	}
	if disposition != "" {
		pruneMeta["disposition"] = disposition
	}
	_, _ = node.appendBoardLocked(BoardEntry{
		Kind:   BoardKindSystem,
		Action: "swarm_pruned",
		Author: RoleCoordinator,
		Text:   fmt.Sprintf("Child swarm %s pruned (%s, keep_partial=%t)", sid, reason, keepPartial),
		Meta:   pruneMeta,
	})
	node.dirtySet.MarkAll()
	_ = node.flushDirtyLocked()
	snap := cloneSwarmSnapshot(node.state)
	node.mu.Unlock()
	for _, ch := range archChs {
		<-ch
	}
	m.revokeExecSwarm(sid)

	// 5. Release path leases, byConv entries, local/tree active slots, unique member ref-counts, and ref-counted DB!
	var affectedSwarms []string
	if m.pathIndex != nil {
		affectedSwarms = m.pathIndex.FenceAndReleaseSwarm(sid)
	}
	m.revokeExecSwarm(sid)
	_ = m.ResolveSwarmWorkspaceNotes(sid, SwarmStatusCancelled)
	m.unregisterSwarmWorkspace(sid)
	if m.wt != nil {
		_ = m.wt.CleanupSwarmDir(sid)
	}
	UnregisterBlackboardPutHook(sid)
	if m.localActive != nil {
		m.localActive.ReleaseSwarm(sid)
	}
	if tracker != nil {
		_, _ = tracker.ReclaimChildBudget(sid, parentSwarmID, nil)
	}
	m.releaseSwarmAIMDSlots(sid)
	m.removeSwarmFromByConv(sid, allConvs)
	if tracker != nil {
		tracker.ReleaseSwarmConcurrentActive(sid)
		for _, cid := range allConvs {
			tracker.DetachMember(sid, cid)
		}
		tracker.ReleaseActiveSwarm(sid)
		if parentSwarmID != "" {
			tracker.RecordChildOutcomeWithDisposition(parentSwarmID, acceptedTasks, disposition, now)
		}
	}
	m.closeEffectOutbox(sid)
	_ = m.markSwarmStoresClosing(node)
	if len(affectedSwarms) > 0 {
		m.scheduleDrainWaitingPathsAndDispatch(affectedSwarms)
	}

	// 6. Update parent TaskRecord.DelegatedChildSwarmID in a SEPARATE lock acquisition (preserving ChildSwarmIDs) and wake parent worker W.
	if notifyParent && parentSwarmID != "" {
		if parentLS, pErr := m.getLiveShallow(parentSwarmID); pErr == nil && parentLS != nil {
			var wake *wakeRequest
			parentLS.mu.Lock()
			if parentTaskName != "" {
				if pt := parentLS.state.Tasks[parentTaskName]; pt != nil {
					if pt.DelegatedChildSwarmID == sid {
						pt.DelegatedChildSwarmID = ""
					}
					// Keep pt.ChildSwarmIDs audit history intact!
					if !slices.Contains(pt.ChildSwarmIDs, sid) {
						pt.ChildSwarmIDs = append(pt.ChildSwarmIDs, sid)
					}
					pt.UpdatedAt = now
					parentLS.dirtySet.MarkTask(parentTaskName)
				}
			}
			parentMeta := map[string]string{
				"child_swarm_id": sid,
				"reason":         reason,
			}
			if disposition != "" {
				parentMeta["disposition"] = disposition
			}
			entry, _ := parentLS.appendBoardLocked(BoardEntry{
				Kind:     BoardKindSystem,
				Action:   "child_swarm_pruned",
				Author:   RoleCoordinator,
				Mentions: nonEmptySlice(parentMember),
				TaskName: parentTaskName,
				Text:     fmt.Sprintf("Child swarm %s for task %q pruned (%s)", sid, parentTaskName, reason),
				Meta:     parentMeta,
			})
			parentLS.state.UpdatedAt = now
			parentLS.dirtySet.MarkMeta()
			_ = parentLS.flushDirtyLocked()
			if parentMember != "" {
				if wm := parentLS.state.Members[parentMember]; wm != nil && wm.State != MemberStateKilled && wm.ConversationID != "" {
					wake = &wakeRequest{
						swarmID:      parentSwarmID,
						memberName:   parentMember,
						convID:       wm.ConversationID,
						modelEnum:    wm.ModelEnum,
						seq:          entry.Seq,
						reason:       fmt.Sprintf("child swarm %s pruned (%s)", sid, reason),
						actionPrompt: fmt.Sprintf("- Child swarm %s on parent task %q was pruned (%s). Review partial results and report via `nex_work_report(swarm_id=%q, task_name=%q, content=\"...\", summary=\"...\")`.", sid, parentTaskName, reason, parentSwarmID, parentTaskName),
						urgent:       true,
						commitment:   true,
					}
				}
			}
			parentLS.mu.Unlock()
			if wake != nil && m.waker != nil {
				m.waker.ScheduleEvent(*wake)
			}
		}
	}
	return snap, nil
}

func nonEmptySlice(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	return []string{s}
}

// MergeChildWorktree merges a child member's or child swarm's worktree commits back
// into its parent worktree cleanly via worktree.Manager.MergeChildWithOptions
// (defaulting AllowDisjointDirty=true so disjoint peer edits in the parent checkout
// do not block landing).
func (m *Manager) MergeChildWorktree(ctx context.Context, swarmID, callerConvID, memberName, childSwarmID string) (*worktree.Info, error) {
	return m.MergeChildWorktreeWithOptions(ctx, swarmID, callerConvID, memberName, childSwarmID, worktree.MergeOptions{
		AllowDisjointDirty: true,
	})
}

// MergeChildWorktreeWithOptions merges a child member's or child swarm's worktree
// commits back into its parent worktree with explicit MergeOptions, annotating any
// worktree.DirtyOverlapError with active hard-lease / soft-claim / remote peer owners.
func (m *Manager) MergeChildWorktreeWithOptions(ctx context.Context, swarmID, callerConvID, memberName, childSwarmID string, opts worktree.MergeOptions) (*worktree.Info, error) {
	if strings.TrimSpace(callerConvID) == "" {
		return nil, errors.New("caller_conv_id is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var targetLS *liveSwarm
	var err error
	if strings.TrimSpace(childSwarmID) != "" {
		targetLS, err = m.getLive(strings.TrimSpace(childSwarmID))
	} else {
		if strings.TrimSpace(swarmID) == "" {
			sid, ok := m.SwarmIDForConversation(callerConvID)
			if !ok {
				return nil, errors.New("swarm_id not found for conversation")
			}
			swarmID = sid
		}
		targetLS, err = m.getLive(swarmID)
	}
	if err != nil {
		return nil, err
	}
	if !m.isCoordinatorOrAncestor(targetLS, callerConvID) {
		return nil, errors.New("only @coordinator (or an ancestor @coordinator) may merge child worktrees")
	}

	var childInfo *worktree.Info
	var matchedMember string
	var parentWT string
	targetLS.mu.RLock()
	normName := normalizeMemberName(memberName)
	if normName != "" {
		if mem := targetLS.state.Members[normName]; mem != nil && mem.Worktree != nil {
			childInfo = cloneWorktreeInfo(mem.Worktree)
			matchedMember = normName
		}
	} else {
		// Pick the single member with a worktree in targetLS.
		for name, mem := range targetLS.state.Members {
			if mem != nil && mem.Worktree != nil {
				if childInfo != nil {
					targetLS.mu.RUnlock()
					return nil, fmt.Errorf("multiple worktrees exist in swarm %s; specify member name", targetLS.swarmID)
				}
				childInfo = cloneWorktreeInfo(mem.Worktree)
				matchedMember = name
			}
		}
	}
	if childInfo != nil {
		parentWT = childInfo.ParentWorktree
		if parentWT == "" && len(targetLS.state.WorkspaceURIs) > 0 {
			parentWT = normalizeSingleWorkspaceURI(targetLS.state.WorkspaceURIs[0])
		}
	}
	targetLS.mu.RUnlock()

	if childInfo == nil {
		return nil, fmt.Errorf("no worktree found to merge (swarm=%s member=%q)", targetLS.swarmID, memberName)
	}
	if parentWT == "" {
		parentWT = childInfo.RepoRoot
	}

	merged, err := m.wt.MergeChildWithOptions(ctx, parentWT, childInfo, opts)
	if err != nil {
		return nil, m.annotateDirtyOverlapError(parentWT, err)
	}

	targetLS.mu.Lock()
	if mem := targetLS.state.Members[matchedMember]; mem != nil {
		mem.Worktree = cloneWorktreeInfo(merged)
		targetLS.dirtySet.MarkMember(matchedMember)
	}
	_, _ = targetLS.appendBoardLocked(BoardEntry{
		Kind:   BoardKindSystem,
		Action: "worktree_merged",
		Author: RoleCoordinator,
		Text:   fmt.Sprintf("Merged child worktree @%s (%s) into %s at %s", matchedMember, merged.Branch, merged.MergedIntoBranch, shortStr(merged.MergedCommit, 12)),
	})
	_ = targetLS.flushDirtyLocked()
	targetLS.mu.Unlock()
	return cloneWorktreeInfo(merged), nil
}

// --- Signed Merkle-Shallow ChildSwarmProofRollup & RemoteChildProofArchive ---

func rollupPreimage(r ChildSwarmProofRollup) ChildSwarmProofRollup {
	cp := r
	cp.SignatureHex = ""
	return cp
}

func sortUniqueStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if _, dup := seen[s]; !dup {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

func computeDescendantWorkersDigest(sortedPubIDs []string) string {
	if sortedPubIDs == nil {
		sortedPubIDs = []string{}
	}
	return nex.Hash(sortedPubIDs)
}

func populateChildRollupDescendantWorkers(rollup *ChildSwarmProofRollup, sortedPubs []string, stores ...*ArtifactStore) error {
	if rollup == nil {
		return errors.New("child rollup is nil")
	}
	if len(sortedPubs) > maxDescendantWorkersV2Count {
		return fmt.Errorf("descendant workers (%d) exceeds v2 ceiling %d", len(sortedPubs), maxDescendantWorkersV2Count)
	}
	rawPubs, err := json.Marshal(sortedPubs)
	if err != nil {
		return fmt.Errorf("marshal descendant worker pub IDs: %w", err)
	}
	rollup.DescendantWorkerCount = len(sortedPubs)
	rollup.DescendantWorkersDigest = computeDescendantWorkersDigest(sortedPubs)
	if len(sortedPubs) <= HardMaxTreeMembers && len(rawPubs) <= maxDescendantWorkersJSONBytes {
		rollup.Version = 1
		rollup.DescendantWorkerPubIDs = sortedPubs
		rollup.DescendantWorkersArtifactSHA256 = ""
		rollup.DescendantWorkersEncoding = ""
		return nil
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write(rawPubs); err != nil {
		_ = gz.Close()
		return fmt.Errorf("gzip descendant worker pub IDs: %w", err)
	}
	if err := gz.Close(); err != nil {
		return fmt.Errorf("finalize gzip descendant worker pub IDs: %w", err)
	}
	var digest string
	stored := 0
	for _, st := range stores {
		if st == nil {
			continue
		}
		ref, err := st.Put(buf.Bytes(), "application/gzip")
		if err != nil {
			return fmt.Errorf("store v2 descendant workers artifact: %w", err)
		}
		digest = ref.Digest
		stored++
	}
	if stored == 0 {
		return errors.New("child rollup v2 requires an ArtifactStore for >64 KiB descendant worker pub IDs")
	}
	rollup.Version = 2
	rollup.DescendantWorkerPubIDs = nil
	rollup.DescendantWorkersArtifactSHA256 = digest
	rollup.DescendantWorkersEncoding = childRollupWorkersEncodingGzipJSON
	return nil
}

func decodeDescendantWorkersArtifact(rollup *ChildSwarmProofRollup, stores ...*ArtifactStore) ([]string, error) {
	if rollup.DescendantWorkersEncoding != childRollupWorkersEncodingGzipJSON {
		return nil, fmt.Errorf("unsupported child rollup v2 descendant_workers_encoding %q", rollup.DescendantWorkersEncoding)
	}
	if strings.TrimSpace(rollup.DescendantWorkersArtifactSHA256) == "" {
		return nil, errors.New("child rollup v2 missing descendant_workers_artifact_sha256")
	}
	if len(rollup.DescendantWorkerPubIDs) > 0 {
		return nil, errors.New("child rollup v2 must omit inline descendant_worker_pub_ids")
	}
	var compressed []byte
	var lastErr error
	found := false
	for _, st := range stores {
		if st == nil {
			continue
		}
		data, err := st.GetByDigest(rollup.DescendantWorkersArtifactSHA256)
		if err == nil {
			compressed = data
			found = true
			break
		}
		lastErr = err
	}
	if !found {
		if lastErr != nil {
			return nil, fmt.Errorf("load child rollup v2 descendant workers artifact %s: %w", rollup.DescendantWorkersArtifactSHA256, lastErr)
		}
		return nil, fmt.Errorf("child rollup v2 descendant workers artifact %s unavailable (no ArtifactStore supplied)", rollup.DescendantWorkersArtifactSHA256)
	}
	gz, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return nil, fmt.Errorf("open child rollup v2 gzip artifact: %w", err)
	}
	raw, err := io.ReadAll(io.LimitReader(gz, maxDescendantWorkersDecompressedBytes+1))
	closeErr := gz.Close()
	if err != nil {
		return nil, fmt.Errorf("read child rollup v2 gzip artifact: %w", err)
	}
	if len(raw) > maxDescendantWorkersDecompressedBytes {
		return nil, fmt.Errorf("child rollup v2 descendant workers exceeds %d byte decompressed cap", maxDescendantWorkersDecompressedBytes)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("verify child rollup v2 gzip trailer: %w", closeErr)
	}
	var pubs []string
	if err := json.Unmarshal(raw, &pubs); err != nil {
		return nil, fmt.Errorf("decode child rollup v2 descendant worker pub IDs: %w", err)
	}
	if len(pubs) > maxDescendantWorkersV2Count {
		return nil, fmt.Errorf("child rollup v2 descendant_worker_pub_ids (%d) exceeds ceiling (%d)", len(pubs), maxDescendantWorkersV2Count)
	}
	return pubs, nil
}

func verifyChildSwarmProofRollup(rollup *ChildSwarmProofRollup, childCoordPub nex.Public) error {
	_, err := verifyChildSwarmProofRollupWithArtifacts(rollup, childCoordPub)
	return err
}

func verifyChildSwarmProofRollupWithArtifacts(rollup *ChildSwarmProofRollup, childCoordPub nex.Public, stores ...*ArtifactStore) ([]string, error) {
	if rollup == nil {
		return nil, errors.New("child rollup is nil")
	}
	if rollup.ChildSwarmID == "" || rollup.ChildGoalID == "" || rollup.ChildPlanHead == "" || rollup.SignatureHex == "" {
		return nil, errors.New("child rollup missing required fields")
	}
	var pubs []string
	switch rollup.Version {
	case 1:
		if rollup.DescendantWorkersArtifactSHA256 != "" || rollup.DescendantWorkersEncoding != "" {
			return nil, errors.New("child rollup v1 must not carry v2 artifact pointer fields")
		}
		if len(rollup.DescendantWorkerPubIDs) > HardMaxTreeMembers {
			return nil, fmt.Errorf("child rollup descendant_worker_pub_ids (%d) exceeds max_tree_members (%d)", len(rollup.DescendantWorkerPubIDs), HardMaxTreeMembers)
		}
		rawPubs, err := json.Marshal(rollup.DescendantWorkerPubIDs)
		if err != nil || len(rawPubs) > maxDescendantWorkersJSONBytes {
			return nil, fmt.Errorf("child rollup descendant_worker_pub_ids exceeds 64 KiB cap (%d bytes)", len(rawPubs))
		}
		pubs = rollup.DescendantWorkerPubIDs
	case 2:
		var err error
		pubs, err = decodeDescendantWorkersArtifact(rollup, stores...)
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unsupported child rollup version %d", rollup.Version)
	}
	if !slices.IsSorted(pubs) {
		return nil, errors.New("child rollup descendant_worker_pub_ids must be sorted")
	}
	for i := 1; i < len(pubs); i++ {
		if pubs[i] == pubs[i-1] {
			return nil, errors.New("child rollup descendant_worker_pub_ids contains duplicate entry")
		}
	}
	if rollup.DescendantWorkerCount != len(pubs) {
		return nil, fmt.Errorf("child rollup descendant_worker_count %d != len(pub_ids) %d", rollup.DescendantWorkerCount, len(pubs))
	}
	wantDigest := computeDescendantWorkersDigest(pubs)
	if rollup.DescendantWorkersDigest != wantDigest {
		return nil, fmt.Errorf("child rollup descendant_workers_digest mismatch: got %s want %s", rollup.DescendantWorkersDigest, wantDigest)
	}
	sigBytes, err := hex.DecodeString(rollup.SignatureHex)
	if err != nil {
		return nil, fmt.Errorf("child rollup invalid signature hex: %w", err)
	}
	pre := rollupPreimage(*rollup)
	if err := nex.Verify(childCoordPub, ChildRollupDomain, pre, sigBytes); err != nil {
		return nil, fmt.Errorf("child rollup Ed25519 signature verification failed: %w", err)
	}
	return pubs, nil
}

// buildChildSwarmProofRollup constructs and Ed25519-signs a Merkle-shallow
// ChildSwarmProofRollup for a terminal child swarm (O(direct children)).
func (m *Manager) buildChildSwarmProofRollup(
	parentSwarmID, parentTaskName, parentTaskID string,
	parentGen uint64,
	childSwarmID string,
) (retRollup *ChildSwarmProofRollup, retRaw []byte, retErr error) {
	start := time.Now()
	defer func() {
		emitLineageCryptoOutcome("rollup_seal", time.Since(start), retErr == nil)
	}()
	childLS, err := m.getLiveShallow(childSwarmID)
	if err != nil {
		return nil, nil, err
	}
	if err := m.ensureVaultAndArtifacts(childLS); err != nil {
		return nil, nil, err
	}

	if err := m.rlockHydrated(childLS); err != nil {
		return nil, nil, err
	}
	snap := cloneSwarmSnapshot(childLS.state)
	vault := childLS.vault
	childArts := childLS.artifacts
	childLS.mu.RUnlock()

	if snap.Status == SwarmStatusActive {
		return nil, nil, fmt.Errorf("child swarm %s is still active; finish or prune it before building rollup", childSwarmID)
	}
	if snap.Lineage == nil || strings.TrimSpace(snap.Lineage.ParentSwarmID) == "" || strings.TrimSpace(snap.Lineage.ParentTaskID) == "" {
		return nil, nil, fmt.Errorf("swarm %s has no valid child lineage (cannot build ChildSwarmProofRollup)", childSwarmID)
	}
	if snap.Lineage.DelegationGrant != nil {
		if snap.Lineage.DelegationGrant.ParentSwarmID != snap.Lineage.ParentSwarmID ||
			snap.Lineage.DelegationGrant.ParentTaskID != snap.Lineage.ParentTaskID ||
			snap.Lineage.DelegationGrant.ChildSwarmID != snap.SwarmID {
			return nil, nil, fmt.Errorf("child swarm %s lineage inconsistent with DelegationGrant", childSwarmID)
		}
	}
	if parentSwarmID != "" && snap.Lineage.ParentSwarmID != parentSwarmID {
		return nil, nil, fmt.Errorf("child swarm %s belongs to parent swarm %q, not %q", childSwarmID, snap.Lineage.ParentSwarmID, parentSwarmID)
	}
	if parentTaskID != "" && snap.Lineage.ParentTaskID != parentTaskID {
		return nil, nil, fmt.Errorf("child swarm %s belongs to parent task %q, not %q", childSwarmID, snap.Lineage.ParentTaskID, parentTaskID)
	}
	if parentTaskName != "" && snap.Lineage.ParentTaskName != "" && snap.Lineage.ParentTaskName != sanitizeName(parentTaskName) {
		return nil, nil, fmt.Errorf("child swarm %s belongs to parent task name %q, not %q", childSwarmID, snap.Lineage.ParentTaskName, parentTaskName)
	}
	if parentGen > 0 && snap.Lineage.ParentGeneration > parentGen {
		return nil, nil, fmt.Errorf("child swarm %s parent_generation %d exceeds caller task generation %d", childSwarmID, snap.Lineage.ParentGeneration, parentGen)
	}

	var directLeaves []RollupHandoffRef
	var directChildren []ChildRollupRef
	var accords []RollupAccordRef
	var workerPubs []string
	var workerConvs []string

	// Include child @coordinator (which was the parent worker W) and all non-verifier members.
	for _, mem := range snap.Members {
		if mem == nil {
			continue
		}
		if mem.Role == RoleCoordinator || IsWorkerLikeRole(mem.Role) {
			if mem.PublicID != "" {
				workerPubs = append(workerPubs, mem.PublicID)
			}
			if mem.ConversationID != "" {
				workerConvs = append(workerConvs, mem.ConversationID)
			}
		}
	}

	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil {
			continue
		}
		if t.Result != nil {
			workerPubID := ""
			if am := snap.Members[t.Assignee]; am != nil {
				workerPubID = am.PublicID
				if workerPubID != "" {
					workerPubs = append(workerPubs, workerPubID)
				}
				if am.ConversationID != "" {
					workerConvs = append(workerConvs, am.ConversationID)
				}
			}
			var witPubs []string
			for _, wn := range t.RequiredWitnesses {
				if wm := snap.Members[wn]; wm != nil && wm.PublicID != "" {
					witPubs = append(witPubs, wm.PublicID)
				}
			}
			directLeaves = append(directLeaves, RollupHandoffRef{
				TaskName:      t.Name,
				TaskID:        t.TaskID,
				ProtocolID:    t.ProtocolID,
				Generation:    t.Generation,
				Head:          t.Result.Head,
				Outcome:       t.Result.Outcome,
				ResultHash:    nex.Hash(*t.Result),
				WorkerPubID:   workerPubID,
				WitnessPubIDs: witPubs,
			})
		}

		// Collect O(direct children) Merkle-shallow refs from each task's ChildSwarmIDs.
		for _, subID := range t.ChildSwarmIDs {
			var subRollup *ChildSwarmProofRollup
			var subRollupSHA string
			var subRemoteArchiveSHA string
			if ref, ok := t.Artifacts["child_rollup:"+subID]; ok && ref.Digest != "" {
				subRollupSHA = ref.Digest
				if raw, rErr := childArts.GetByDigest(ref.Digest); rErr == nil {
					var parsed ChildSwarmProofRollup
					if json.Unmarshal(raw, &parsed) == nil &&
						parsed.ChildSwarmID == subID &&
						parsed.ParentSwarmID == childSwarmID &&
						parsed.ParentTaskID == t.TaskID {
						subRollup = &parsed
					}
				}
			}
			if ref, ok := t.Artifacts["remote_proof_archive:"+subID]; ok && ref.Digest != "" {
				subRemoteArchiveSHA = ref.Digest
			}
			if subRollup == nil {
				// Fallback: build rollup directly if sub-child is local and terminal.
				if built, raw, bErr := m.buildChildSwarmProofRollup(childSwarmID, t.Name, t.TaskID, t.Generation, subID); bErr == nil {
					subRollup = built
					if putRef, pErr := childArts.Put(raw, "application/json"); pErr == nil {
						subRollupSHA = putRef.Digest
					} else {
						sum := sha256.Sum256(raw)
						subRollupSHA = hex.EncodeToString(sum[:])
					}
				}
			}
			if subRollup != nil {
				directChildren = append(directChildren, ChildRollupRef{
					ChildSwarmID:            subRollup.ChildSwarmID,
					ChildGoalID:             subRollup.ChildGoalID,
					ChildPlanHead:           subRollup.ChildPlanHead,
					ChildStatus:             subRollup.ChildStatus,
					RollupArtifactSHA256:    subRollupSHA,
					RemoteProofBundleSHA256: subRemoteArchiveSHA,
					LeafCount:               len(subRollup.DirectLeafHandoffs),
					ResourceTotals:          subRollup.ResourceTotals,
				})
				workerPubs = append(workerPubs, subRollup.DescendantWorkerPubIDs...)
				workerConvs = append(workerConvs, subRollup.DescendantWorkerConvIDs...)
			}
		}
	}

	for _, gid := range snap.AccordOrder {
		ac := snap.Accords[gid]
		if ac == nil || ac.Phase == nex.AccordPhaseOpen {
			continue
		}
		winner := ""
		if ac.Outcome != nil {
			winner = ac.Outcome.WinningOptionID
		}
		accords = append(accords, RollupAccordRef{
			GateID:          ac.GateID,
			AccordID:        ac.AccordID,
			Head:            ac.Head,
			Phase:           ac.Phase,
			WinningOptionID: winner,
			Sealed:          ac.Privacy == nex.BallotPrivacySealedPaillier,
		})
	}

	sortedPubs := sortUniqueStrings(workerPubs)
	sortedConvs := sortUniqueStrings(workerConvs)
	if len(sortedPubs) > maxDescendantWorkersV2Count {
		return nil, nil, fmt.Errorf("descendant workers (%d) exceeds v2 ceiling %d", len(sortedPubs), maxDescendantWorkersV2Count)
	}
	// Sum deduplicated tokens across descendant worker conversations via UsageTracker + remote tracker + remote rollups.
	var tokenTotal uint64
	if m.usageTracker != nil && len(sortedConvs) > 0 {
		tokenTotal = m.usageTracker.TotalTokensForConvs(sortedConvs)
	}
	if childLS.treeTracker != nil && len(sortedConvs) > 0 {
		childLS.treeTracker.mu.RLock()
		for _, cid := range sortedConvs {
			if rTok, ok := childLS.treeTracker.remoteTokens[cid]; ok {
				tokenTotal += rTok
			}
		}
		childLS.treeTracker.mu.RUnlock()
	}
	for _, sub := range directChildren {
		if sub.RemoteProofBundleSHA256 != "" {
			tokenTotal += sub.ResourceTotals.Used
		}
	}

	// Parent binding fields are ALWAYS taken exclusively from snap.Lineage (never from caller args).
	rollup := &ChildSwarmProofRollup{
		Version:                 1,
		ParentSwarmID:           snap.Lineage.ParentSwarmID,
		ParentTaskName:          snap.Lineage.ParentTaskName,
		ParentTaskID:            snap.Lineage.ParentTaskID,
		ParentGeneration:        snap.Lineage.ParentGeneration,
		DelegationGrantHash:     snap.Lineage.DelegationGrantHash,
		ChildSwarmID:            snap.SwarmID,
		ChildGoalID:             snap.NexumGoalID,
		ChildPlanHead:           snap.NexumPlanHead,
		ChildStatus:             snap.Status,
		DirectLeafHandoffs:      directLeaves,
		DirectChildRollups:      directChildren,
		AccordBundles:           accords,
		DescendantWorkerConvIDs: sortedConvs,
		ResourceTotals: nex.ResourceUse{
			Resource: "tokens",
			Used:     tokenTotal,
		},
		SealedAtUTC: m.nowForLineage().UTC().Format(time.RFC3339Nano),
	}
	if err := populateChildRollupDescendantWorkers(rollup, sortedPubs, childArts); err != nil {
		return nil, nil, err
	}

	sig, err := vault.SignDomain(RoleCoordinator, ChildRollupDomain, rollupPreimage(*rollup))
	if err != nil {
		return nil, nil, fmt.Errorf("sign ChildSwarmProofRollup for %s: %w", childSwarmID, err)
	}
	rollup.SignatureHex = hex.EncodeToString(sig)

	raw, err := json.Marshal(rollup)
	if err != nil {
		return nil, nil, err
	}
	return rollup, raw, nil
}

// ExportRemoteChildProofArchive exports a terminal child swarm's complete self-contained
// proof archive (DelegationGrant, GrantChain, signed Rollup, GoalPlan, exported TaskHandoffs,
// AccordBundles, descendant worker IDs, and nested archives) as gzipped JSON + SHA-256 hex
// so a parent host's VerifySwarmTree can verify remote Comlink subtrees 100% offline.
func (m *Manager) ExportRemoteChildProofArchive(childSwarmID string) ([]byte, string, error) {
	_, gzBytes, shaHex, err := m.ExportRemoteChildProofBundle(childSwarmID)
	return gzBytes, shaHex, err
}

// ExportRemoteChildProofBundle returns both the signed ChildSwarmProofRollup JSON
// and the matching gzipped RemoteChildProofArchive + SHA-256 hex in one atomic pass
// so rollupJSON and archive.Rollup are byte-for-byte identical (used by t7b).
func (m *Manager) ExportRemoteChildProofBundle(childSwarmID string) (rollupJSON []byte, archiveGzip []byte, archiveSHA256 string, err error) {
	childLS, err := m.getLiveShallow(childSwarmID)
	if err != nil {
		return nil, nil, "", err
	}
	if err := m.ensureVaultAndArtifacts(childLS); err != nil {
		return nil, nil, "", err
	}

	if err := m.rlockHydrated(childLS); err != nil {
		return nil, nil, "", err
	}
	snap := cloneSwarmSnapshot(childLS.state)
	vault := childLS.vault
	childArts := childLS.artifacts
	childLS.mu.RUnlock()

	if snap.Status == SwarmStatusActive {
		return nil, nil, "", fmt.Errorf("cannot export proof archive for active child swarm %s", childSwarmID)
	}

	rollup, rollupRaw, err := m.buildChildSwarmProofRollup("", "", "", 0, childSwarmID)
	if err != nil {
		return nil, nil, "", err
	}

	stores, _, releaseStores, err := m.acquireSwarmStores(childLS)
	if err != nil {
		return nil, nil, "", fmt.Errorf("acquire stores for ExportRemoteChildProofArchive(%s): %w", childSwarmID, err)
	}
	defer releaseStores()

	plan, err := stores.Goals.View(snap.NexumGoalID)
	if err != nil {
		return nil, nil, "", fmt.Errorf("export child GoalPlan %s: %w", snap.NexumGoalID, err)
	}

	var handoffs []nex.TaskHandoff
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil || t.Result == nil {
			continue
		}
		claimReq, claimSig, ok := vault.Claim(t.ProtocolID)
		if !ok {
			return nil, nil, "", fmt.Errorf("missing claim signature for child task %q", tn)
		}
		ho, err := stores.Coordination.ExportHandoffRaw(claimReq, claimSig)
		if err != nil {
			return nil, nil, "", fmt.Errorf("export child TaskHandoff %q: %w", tn, err)
		}
		handoffs = append(handoffs, ho)
	}

	var accordBundles []nex.AccordBundle
	for _, gid := range snap.AccordOrder {
		ac := snap.Accords[gid]
		if ac == nil || ac.Phase == nex.AccordPhaseOpen {
			continue
		}
		b, err := stores.Accords.Export(ac.AccordID)
		if err != nil {
			return nil, nil, "", fmt.Errorf("export child AccordBundle %q: %w", gid, err)
		}
		accordBundles = append(accordBundles, b)
	}

	var nested map[string]RemoteChildProofArchive
	for _, subRef := range rollup.DirectChildRollups {
		if subRef.RemoteProofBundleSHA256 != "" {
			if gzBytes, gErr := childArts.GetByDigest(subRef.RemoteProofBundleSHA256); gErr == nil {
				if subArch, dErr := decodeRemoteChildProofArchive(gzBytes); dErr == nil {
					if nested == nil {
						nested = make(map[string]RemoteChildProofArchive)
					}
					nested[subRef.ChildSwarmID] = *subArch
				}
			}
		} else if _, localErr := m.getLiveShallow(subRef.ChildSwarmID); localErr == nil {
			if subGz, _, eErr := m.ExportRemoteChildProofArchive(subRef.ChildSwarmID); eErr == nil {
				if subArch, dErr := decodeRemoteChildProofArchive(subGz); dErr == nil {
					if nested == nil {
						nested = make(map[string]RemoteChildProofArchive)
					}
					nested[subRef.ChildSwarmID] = *subArch
				}
			}
		}
	}

	var grant *DelegationGrant
	var grantChain []DelegationGrant
	if snap.Lineage != nil {
		grant = cloneDelegationGrant(snap.Lineage.DelegationGrant)
		grantChain = slices.Clone(snap.Lineage.GrantChain)
	}

	archive := RemoteChildProofArchive{
		Version:                 1,
		ChildSwarmID:            childSwarmID,
		DelegationGrant:         grant,
		GrantChain:              grantChain,
		Rollup:                  rollup,
		GoalPlan:                &plan,
		TaskHandoffs:            handoffs,
		AccordBundles:           accordBundles,
		DescendantWorkerPubIDs:  slices.Clone(rollup.DescendantWorkerPubIDs),
		DescendantWorkerConvIDs: slices.Clone(rollup.DescendantWorkerConvIDs),
		NestedArchives:          nested,
	}
	rawJSON, err := json.Marshal(archive)
	if err != nil {
		return nil, nil, "", err
	}
	var gzBuf bytes.Buffer
	gzw := gzip.NewWriter(&gzBuf)
	if _, err := gzw.Write(rawJSON); err != nil {
		_ = gzw.Close()
		return nil, nil, "", err
	}
	if err := gzw.Close(); err != nil {
		return nil, nil, "", err
	}
	gzBytes := gzBuf.Bytes()
	sum := sha256.Sum256(gzBytes)
	return rollupRaw, gzBytes, hex.EncodeToString(sum[:]), nil
}

func decodeRemoteChildProofArchive(gzBytes []byte) (*RemoteChildProofArchive, error) {
	gzr, err := gzip.NewReader(bytes.NewReader(gzBytes))
	if err != nil {
		return nil, fmt.Errorf("gunzip RemoteChildProofArchive: %w", err)
	}
	defer gzr.Close()
	limited := io.LimitReader(gzr, maxRemoteArchiveDecompressedBytes+1)
	plain, err := io.ReadAll(limited)
	if err != nil {
		return nil, fmt.Errorf("read RemoteChildProofArchive: %w", err)
	}
	if len(plain) > maxRemoteArchiveDecompressedBytes {
		return nil, errors.New("RemoteChildProofArchive exceeds 64 MiB decompressed limit")
	}
	var arch RemoteChildProofArchive
	if err := json.Unmarshal(plain, &arch); err != nil {
		return nil, fmt.Errorf("unmarshal RemoteChildProofArchive: %w", err)
	}
	if arch.Version != 1 {
		return nil, fmt.Errorf("unsupported RemoteChildProofArchive version %d", arch.Version)
	}
	return &arch, nil
}

// AttachRemoteChildRollup stores a remote Comlink child's signed ChildSwarmProofRollup
// and gzipped RemoteChildProofArchive inside parentSwarmID's ArtifactStore and links
// childSwarmID onto parentTaskName so parent ReportWork and offline VerifySwarmTree
// verify the remote subtree without network access (used by t7b_comlink_daemon_wiring).
func (m *Manager) AttachRemoteChildRollup(parentSwarmID, parentTaskName, childSwarmID string, rollupJSON, archiveGzip []byte) (rollupRef nex.ArtifactRef, archiveRef nex.ArtifactRef, err error) {
	parentLS, err := m.getLiveShallow(parentSwarmID)
	if err != nil {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, err
	}
	if err := m.ensureVaultAndArtifacts(parentLS); err != nil {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, err
	}
	arts, err := m.ensureArtifacts(parentLS)
	if err != nil {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, err
	}
	var parsed ChildSwarmProofRollup
	if err := json.Unmarshal(rollupJSON, &parsed); err != nil {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("invalid remote rollup JSON: %w", err)
	}
	if parsed.ChildSwarmID != childSwarmID {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("remote rollup child_swarm_id %q != %q", parsed.ChildSwarmID, childSwarmID)
	}
	if parsed.ParentSwarmID != parentSwarmID {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("remote rollup parent_swarm_id %q != %q", parsed.ParentSwarmID, parentSwarmID)
	}
	if strings.TrimSpace(parsed.ParentTaskID) == "" {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, errors.New("remote rollup missing parent_task_id")
	}
	if len(archiveGzip) > 0 {
		arch, err := decodeRemoteChildProofArchive(archiveGzip)
		if err != nil {
			return nex.ArtifactRef{}, nex.ArtifactRef{}, err
		}
		if arch.ChildSwarmID != childSwarmID || arch.Rollup == nil {
			return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("remote proof archive child mismatch for %q", childSwarmID)
		}
		if nex.Hash(*arch.Rollup) != nex.Hash(parsed) {
			return nex.ArtifactRef{}, nex.ArtifactRef{}, errors.New("remote proof archive rollup does not match attached rollupJSON")
		}
	}

	cleanTask := sanitizeName(parentTaskName)
	// Pre-validate parent task existence, ParentTaskID binding, and assignee signature BEFORE storing artifacts.
	parentLS.mu.RLock()
	preT := parentLS.state.Tasks[cleanTask]
	if preT == nil {
		preT = parentLS.state.Tasks[strings.TrimSpace(parentTaskName)]
	}
	if preT == nil {
		parentLS.mu.RUnlock()
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("parent task %q not found in %s", parentTaskName, parentSwarmID)
	}
	expectedTaskID := preT.TaskID
	assigneeName := preT.Assignee
	var assigneePub nex.Public
	var hasAssigneePub bool
	if assigneeName != "" && parentLS.vault != nil {
		if pub, ok, pErr := parentLS.vault.PublicKey(assigneeName); pErr == nil && ok {
			assigneePub = pub
			hasAssigneePub = true
		}
	}
	parentLS.mu.RUnlock()

	if parsed.ParentTaskID != expectedTaskID {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("remote rollup parent_task_id %q != parent task %q (%s)", parsed.ParentTaskID, parentTaskName, expectedTaskID)
	}
	if hasAssigneePub {
		if _, err := verifyChildSwarmProofRollupWithArtifacts(&parsed, assigneePub, arts); err != nil {
			return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("remote rollup signature verification failed for %s: %w", childSwarmID, err)
		}
	}

	rollupRef, err = arts.Put(rollupJSON, "application/json")
	if err != nil {
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("store remote rollup artifact: %w", err)
	}
	if len(archiveGzip) > 0 {
		archiveRef, err = arts.Put(archiveGzip, "application/gzip")
		if err != nil {
			return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("store remote proof archive artifact: %w", err)
		}
	}

	parentLS.mu.Lock()
	t := parentLS.state.Tasks[cleanTask]
	if t == nil {
		t = parentLS.state.Tasks[strings.TrimSpace(parentTaskName)]
	}
	if t == nil {
		parentLS.mu.Unlock()
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("parent task %q not found in %s", parentTaskName, parentSwarmID)
	}
	if parsed.ParentTaskID != t.TaskID {
		parentLS.mu.Unlock()
		return nex.ArtifactRef{}, nex.ArtifactRef{}, fmt.Errorf("remote rollup parent_task_id %q != parent task %q (%s)", parsed.ParentTaskID, parentTaskName, t.TaskID)
	}
	if !slices.Contains(t.ChildSwarmIDs, childSwarmID) {
		t.ChildSwarmIDs = append(t.ChildSwarmIDs, childSwarmID)
	}
	if t.Artifacts == nil {
		t.Artifacts = make(map[string]nex.ArtifactRef)
	}
	t.Artifacts["child_rollup:"+childSwarmID] = rollupRef
	if archiveRef.Digest != "" {
		t.Artifacts["remote_proof_archive:"+childSwarmID] = archiveRef
	}
	if !slices.Contains(t.ChildRollupDigests, rollupRef.Digest) {
		t.ChildRollupDigests = append(t.ChildRollupDigests, rollupRef.Digest)
	}
	parentLS.dirtySet.MarkTask(t.Name)
	_ = parentLS.flushDirtyLocked()
	parentLS.mu.Unlock()
	return rollupRef, archiveRef, nil
}

// --- Recursive Offline VerifySwarmTree ---

type treeVerifyContext struct {
	rootAuthorityPub *nex.Public
	ancestorWitPubs  map[string]bool
	ancestorWitConvs map[string]bool
	visited          map[string]bool
	includeRawJSON   bool
}

func (c *treeVerifyContext) cloneWithWitnesses(extraPubs, extraConvs []string) *treeVerifyContext {
	pubMap := make(map[string]bool, len(c.ancestorWitPubs)+len(extraPubs))
	for k, v := range c.ancestorWitPubs {
		pubMap[k] = v
	}
	for _, p := range extraPubs {
		if p != "" {
			pubMap[p] = true
		}
	}
	convMap := make(map[string]bool, len(c.ancestorWitConvs)+len(extraConvs))
	for k, v := range c.ancestorWitConvs {
		convMap[k] = v
	}
	for _, cv := range extraConvs {
		if cv != "" {
			convMap[cv] = true
		}
	}
	return &treeVerifyContext{
		rootAuthorityPub: c.rootAuthorityPub,
		ancestorWitPubs:  pubMap,
		ancestorWitConvs: convMap,
		visited:          c.visited,
		includeRawJSON:   c.includeRawJSON,
	}
}

// VerifySwarmTree recursively verifies a root swarm and all local & remote child
// swarms offline: VerifyGoalPlan, DelegationGrant + GrantChain, ConstraintsHash
// binding, single-planner match against parentHandoff.Claim.WorkerID, TaskHandoffs,
// AccordBundles, 100% GoalPlan.Revisions coverage (unless pruned+incomplete),
// signed ChildSwarmProofRollup pinned in MetadataHash & Manifest.Outputs, recomputed
// DescendantWorkersDigest, and PublicID+ConversationID cross-tree witness disjointness.
func (m *Manager) VerifySwarmTree(rootSwarmID string, includeRawJSON bool) (retReport *SwarmProofReport, retErr error) {
	start := time.Now()
	defer func() {
		// Emit tree-level event only; ObserveVerifySwarmProofs is already recorded per node
		// inside Manager.VerifySwarmProofs (avoid double-counting).
		emitLineageCryptoOutcome("verify_swarm_tree", time.Since(start), retErr == nil && retReport != nil && retReport.AllVerified)
	}()
	rootLS, err := m.getLiveShallow(rootSwarmID)
	if err != nil {
		return nil, err
	}
	if err := m.ensureVaultAndArtifacts(rootLS); err != nil {
		return nil, err
	}
	pub, ok, pErr := rootLS.vault.PublicKey(RoleCoordinator)
	if pErr != nil {
		return nil, fmt.Errorf("load root swarm %s coordinator public key: %w", rootSwarmID, pErr)
	}
	if !ok {
		return nil, fmt.Errorf("root swarm %s coordinator public key missing in KeyVault", rootSwarmID)
	}
	rootPub := &pub
	ctx := &treeVerifyContext{
		rootAuthorityPub: rootPub,
		ancestorWitPubs:  make(map[string]bool),
		ancestorWitConvs: make(map[string]bool),
		visited:          make(map[string]bool),
		includeRawJSON:   includeRawJSON,
	}
	return m.verifyLocalSwarmTreeNode(rootSwarmID, nil, nil, ctx)
}

func extractReportFromHandoff(ho nex.TaskHandoff) (*nex.WorkReport, *nex.ExecutionAttestation) {
	var rep *nex.WorkReport
	var att *nex.ExecutionAttestation
	for i := len(ho.Protocol.Events) - 1; i >= 0; i-- {
		ev := ho.Protocol.Events[i]
		if ev.Command.Report != nil {
			r := *ev.Command.Report
			rep = &r
			if r.Attestation != nil {
				a := *r.Attestation
				att = &a
			}
			break
		}
	}
	return rep, att
}

func (m *Manager) verifyLocalSwarmTreeNode(
	swarmID string,
	parentHandoff *nex.TaskHandoff,
	expectedRollup *ChildSwarmProofRollup,
	vctx *treeVerifyContext,
) (*SwarmProofReport, error) {
	if vctx.visited[swarmID] {
		return nil, fmt.Errorf("cycle detected in swarm tree at %q", swarmID)
	}
	vctx.visited[swarmID] = true

	report, err := m.VerifySwarmProofs(swarmID, vctx.includeRawJSON)
	if err != nil {
		return nil, err
	}
	report.DelegationVerified = true
	report.CrossTreeIndependent = true

	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.ensureVaultAndArtifacts(ls); err != nil {
		return nil, err
	}
	if err := m.rlockHydrated(ls); err != nil {
		return nil, err
	}
	snap := cloneSwarmSnapshot(ls.state)
	vault := ls.vault
	arts := ls.artifacts
	ls.mu.RUnlock()

	stores, _, releaseStores, err := m.acquireSwarmStores(ls)
	if err != nil {
		return nil, fmt.Errorf("acquire stores for VerifySwarmTree(%s): %w", swarmID, err)
	}
	defer releaseStores()

	plan, planErr := stores.Goals.View(snap.NexumGoalID)
	if planErr != nil {
		report.GoalPlanVerified = false
		report.AllVerified = false
	}

	// If this is a child swarm (parentHandoff != nil), verify DelegationGrant, GrantChain,
	// ConstraintsHash binding, sole-planner == DelegatePubID == parentHandoff.Claim.WorkerID,
	// ParentAuthority == parentHandoff.Task.Authority.ID(), rollup signature, and 100% GoalPlan coverage!
	if parentHandoff != nil {
		if snap.Lineage == nil || snap.Lineage.DelegationGrant == nil {
			report.DelegationVerified = false
			report.AllVerified = false
			report.Items = append(report.Items, ProofVerificationItem{
				Kind: "delegation_grant", Name: swarmID, Verified: false, Error: "missing DelegationGrant on child swarm",
			})
		} else {
			grant := snap.Lineage.DelegationGrant
			grantHash := DelegationGrantHash(*grant)
			var delErr error
			if err := verifyGrantChain(snap.Lineage.GrantChain, grant, vctx.rootAuthorityPub, time.Time{}); err != nil {
				delErr = err
			} else if grant.ParentAuthority != parentHandoff.Task.Authority.ID() {
				delErr = fmt.Errorf("grant parent_authority %s != parent TaskSpec.Authority %s", grant.ParentAuthority, parentHandoff.Task.Authority.ID())
			} else if grant.DelegatePubID != parentHandoff.Claim.WorkerID {
				delErr = fmt.Errorf("grant delegate_pub_id %s != parent Claim.WorkerID %s", grant.DelegatePubID, parentHandoff.Claim.WorkerID)
			} else if planErr == nil {
				if plan.Spec.ConstraintsHash != grantHash {
					delErr = fmt.Errorf("child GoalSpec.ConstraintsHash %s != DelegationGrantHash %s", plan.Spec.ConstraintsHash, grantHash)
				} else if len(plan.Spec.Planners) != 1 || plan.Spec.Planners[0].ID() != grant.DelegatePubID {
					delErr = fmt.Errorf("child GoalSpec.Planners must contain sole planner %s", grant.DelegatePubID)
				}
			}
			if delErr != nil {
				report.DelegationVerified = false
				report.AllVerified = false
				report.Items = append(report.Items, ProofVerificationItem{
					Kind: "delegation_grant", Name: swarmID, ID: grantHash, Verified: false, Error: delErr.Error(),
				})
			} else {
				report.Items = append(report.Items, ProofVerificationItem{
					Kind: "delegation_grant", Name: swarmID, ID: grantHash, Verified: true,
				})
			}
		}

		var verifiedRollupPubs []string
		if expectedRollup != nil && planErr == nil && len(plan.Spec.Planners) == 1 {
			pubs, rErr := verifyChildSwarmProofRollupWithArtifacts(expectedRollup, plan.Spec.Planners[0], arts)
			if rErr != nil {
				report.AllVerified = false
				report.Items = append(report.Items, ProofVerificationItem{
					Kind: "child_rollup", Name: swarmID, Verified: false, Error: rErr.Error(),
				})
			} else if expectedRollup.ChildStatus != snap.Status {
				report.AllVerified = false
				report.Items = append(report.Items, ProofVerificationItem{
					Kind: "child_rollup", Name: swarmID, Verified: false,
					Error: fmt.Sprintf("rollup child_status %q does not match swarm status %q", expectedRollup.ChildStatus, snap.Status),
				})
			} else if covErr := verifyRollupGoalPlanCoverage(plan, expectedRollup); covErr != nil {
				report.AllVerified = false
				report.Items = append(report.Items, ProofVerificationItem{
					Kind: "child_rollup_coverage", Name: swarmID, Verified: false, Error: covErr.Error(),
				})
			} else {
				verifiedRollupPubs = pubs
				report.Items = append(report.Items, ProofVerificationItem{
					Kind: "child_rollup", Name: swarmID, ID: expectedRollup.DescendantWorkersDigest, Verified: true,
				})
			}
		}

		// Cross-tree witness disjointness across BOTH PublicID AND ConversationID!
		if crossErr := checkCrossTreeDisjointnessWithPubs(snap, expectedRollup, verifiedRollupPubs, vctx.ancestorWitPubs, vctx.ancestorWitConvs); crossErr != nil {
			report.CrossTreeIndependent = false
			report.AllVerified = false
			report.Items = append(report.Items, ProofVerificationItem{
				Kind: "cross_tree_independence", Name: swarmID, Verified: false, Error: crossErr.Error(),
			})
		}
	}

	// Verify every child swarm linked from tasks in this swarm.
	for _, tn := range snap.TaskOrder {
		t := snap.Tasks[tn]
		if t == nil || len(t.ChildSwarmIDs) == 0 {
			continue
		}
		if t.Result == nil {
			report.AllVerified = false
			report.Items = append(report.Items, ProofVerificationItem{
				Kind: "child_parent_task", Name: t.Name, Verified: false, Error: "parent task with child swarms is not finalized",
			})
			continue
		}
		claimReq, claimSig, ok := vault.Claim(t.ProtocolID)
		if !ok {
			report.AllVerified = false
			continue
		}
		ho, hErr := stores.Coordination.ExportHandoffRaw(claimReq, claimSig)
		if hErr != nil {
			report.AllVerified = false
			continue
		}
		workRep, workAtt := extractReportFromHandoff(ho)

		// Collect parent task's witness PublicIDs AND ConversationIDs to pass downward.
		var witPubs []string
		var witConvs []string
		witPubs = append(witPubs, ho.Protocol.Spec.RequiredWitnesses...)
		for _, ev := range ho.Protocol.Events {
			if ev.Command.Review != nil && ev.Command.Actor != "" {
				witPubs = append(witPubs, ev.Command.Actor)
			}
		}
		for _, wn := range t.RequiredWitnesses {
			if wm := snap.Members[wn]; wm != nil {
				if wm.PublicID != "" {
					witPubs = append(witPubs, wm.PublicID)
				}
				if wm.ConversationID != "" {
					witConvs = append(witConvs, wm.ConversationID)
				}
			}
		}
		for _, rv := range t.Reviews {
			if rv.WitnessID != "" {
				witPubs = append(witPubs, rv.WitnessID)
			}
			if wm := snap.Members[rv.Witness]; wm != nil && wm.ConversationID != "" {
				witConvs = append(witConvs, wm.ConversationID)
			}
		}
		childCtx := vctx.cloneWithWitnesses(witPubs, witConvs)

		for _, childID := range t.ChildSwarmIDs {
			rollup, rollupDigest, remoteArchiveDigest, pinErr := verifyParentTaskChildRollupPin(snap.SwarmID, t, childID, workRep, workAtt, arts, len(t.ChildSwarmIDs) == 1)
			if pinErr != nil {
				report.AllVerified = false
				report.Items = append(report.Items, ProofVerificationItem{
					Kind: "child_rollup_pin", Name: childID, Verified: false, Error: pinErr.Error(),
				})
				continue
			}

			// Check if child is local or remote (verified 100% offline via RemoteChildProofArchive).
			var childRep *SwarmProofReport
			if _, localErr := m.getLiveShallow(childID); localErr == nil {
				childRep, err = m.verifyLocalSwarmTreeNode(childID, &ho, rollup, childCtx)
				if err != nil {
					return nil, err
				}
			} else {
				childRep = verifyRemoteChildProofArchiveOffline(childID, &ho, rollup, rollupDigest, remoteArchiveDigest, arts, nil, childCtx)
			}

			if childRep != nil {
				report.Children = append(report.Children, childRep)
				if !childRep.AllVerified {
					report.AllVerified = false
				}
				if !childRep.DelegationVerified {
					report.DelegationVerified = false
				}
				if !childRep.CrossTreeIndependent {
					report.CrossTreeIndependent = false
				}
			}
		}
	}

	return report, nil
}

func verifyParentTaskChildRollupPin(
	parentSwarmID string,
	t *TaskRecord,
	childID string,
	workRep *nex.WorkReport,
	workAtt *nex.ExecutionAttestation,
	parentArts *ArtifactStore,
	singleChild bool,
) (rollup *ChildSwarmProofRollup, rollupDigest string, remoteArchiveDigest string, err error) {
	if workRep == nil || workRep.Manifest == nil {
		return nil, "", "", fmt.Errorf("parent task %q missing WorkReport.Manifest for child %s", t.Name, childID)
	}
	wantSlot := "child_rollup:" + childID
	wantArchSlot := "remote_proof_archive:" + childID
	for _, out := range workRep.Manifest.Outputs {
		if out.Name == wantSlot {
			rollupDigest = out.Ref.Digest
		}
		if out.Name == wantArchSlot {
			remoteArchiveDigest = out.Ref.Digest
		}
	}
	if rollupDigest == "" {
		return nil, "", "", fmt.Errorf("parent task %q Manifest.Outputs missing %q", t.Name, wantSlot)
	}
	if !slices.Contains(workRep.Evidence, rollupDigest) {
		return nil, "", "", fmt.Errorf("parent task %q WorkReport.Evidence missing child rollup digest %s", t.Name, rollupDigest)
	}
	if singleChild {
		if workAtt == nil || workAtt.MetadataHash != rollupDigest {
			got := ""
			if workAtt != nil {
				got = workAtt.MetadataHash
			}
			return nil, "", "", fmt.Errorf("parent task %q ExecutionAttestation.MetadataHash (%s) != child rollup SHA-256 (%s)", t.Name, got, rollupDigest)
		}
	} else if workAtt == nil || workAtt.MetadataHash == "" {
		return nil, "", "", fmt.Errorf("parent task %q missing ExecutionAttestation.MetadataHash for child rollups", t.Name)
	}

	raw, err := parentArts.GetByDigest(rollupDigest)
	if err != nil {
		return nil, "", "", fmt.Errorf("load/verify child rollup artifact %s: %w", rollupDigest, err)
	}
	var parsed ChildSwarmProofRollup
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, "", "", fmt.Errorf("unmarshal child rollup %s: %w", rollupDigest, err)
	}
	if parsed.ChildSwarmID != childID || parsed.ParentSwarmID != parentSwarmID || parsed.ParentTaskID != t.TaskID {
		return nil, "", "", fmt.Errorf("child rollup mismatch: child=%s parent_swarm=%s parent_task_id=%s (want child=%s parent_swarm=%s task_id=%s)",
			parsed.ChildSwarmID, parsed.ParentSwarmID, parsed.ParentTaskID, childID, parentSwarmID, t.TaskID)
	}
	return &parsed, rollupDigest, remoteArchiveDigest, nil
}

func verifyRollupGoalPlanCoverage(plan nex.GoalPlan, rollup *ChildSwarmProofRollup) error {
	handoffByTaskID := make(map[string]RollupHandoffRef, len(rollup.DirectLeafHandoffs))
	for _, h := range rollup.DirectLeafHandoffs {
		handoffByTaskID[h.TaskID] = h
	}
	accordByID := make(map[string]RollupAccordRef, len(rollup.AccordBundles))
	for _, a := range rollup.AccordBundles {
		accordByID[a.AccordID] = a
	}

	isPruned := rollup.ChildStatus == SwarmStatusPruned
	for _, rev := range plan.Revisions {
		for _, ts := range rev.Revision.Tasks {
			tid := ts.ID()
			ho, ok := handoffByTaskID[tid]
			if !ok {
				if isPruned {
					continue
				}
				return fmt.Errorf("unfinalized task %s registered in child GoalPlan missing from rollup DirectLeafHandoffs", tid)
			}
			if !isPruned && ho.Outcome != nex.TaskAccepted && ho.Outcome != nex.TaskIncomplete {
				return fmt.Errorf("child task %s has non-accepted outcome %s in non-pruned child swarm", tid, ho.Outcome)
			}
		}
		for _, g := range rev.Revision.Gates {
			if _, ok := accordByID[g.AccordID]; !ok && !isPruned {
				return fmt.Errorf("unfinalized AccordGate %q (%s) registered in child GoalPlan missing from rollup AccordBundles", g.ID, g.AccordID)
			}
		}
	}
	return nil
}

func checkCrossTreeDisjointness(snap *SwarmSnapshot, rollup *ChildSwarmProofRollup, ancWitPubs, ancWitConvs map[string]bool) error {
	var pubs []string
	if rollup != nil {
		pubs = rollup.DescendantWorkerPubIDs
	}
	return checkCrossTreeDisjointnessWithPubs(snap, rollup, pubs, ancWitPubs, ancWitConvs)
}

func checkCrossTreeDisjointnessWithPubs(snap *SwarmSnapshot, rollup *ChildSwarmProofRollup, rollupPubs []string, ancWitPubs, ancWitConvs map[string]bool) error {
	if len(ancWitPubs) == 0 && len(ancWitConvs) == 0 {
		return nil
	}
	if rollup != nil {
		if len(rollupPubs) == 0 {
			rollupPubs = rollup.DescendantWorkerPubIDs
		}
		for _, pub := range rollupPubs {
			if ancWitPubs[pub] {
				return fmt.Errorf("cross-tree witness independence violation: ancestor witness PublicID %s acted as descendant worker", pub)
			}
		}
		for _, conv := range rollup.DescendantWorkerConvIDs {
			if ancWitConvs[conv] {
				return fmt.Errorf("cross-tree witness independence violation: ancestor witness ConversationID %s acted as descendant worker", conv)
			}
		}
	}
	if snap != nil {
		for _, mem := range snap.Members {
			if mem == nil || mem.Role == RoleVerifier {
				continue
			}
			if ancWitPubs[mem.PublicID] {
				return fmt.Errorf("cross-tree witness independence violation: member @%s PublicID %s is an ancestor witness", mem.Name, mem.PublicID)
			}
			if ancWitConvs[mem.ConversationID] {
				return fmt.Errorf("cross-tree witness independence violation: member @%s ConversationID %s is an ancestor witness", mem.Name, mem.ConversationID)
			}
		}
	}
	return nil
}

func verifyRemoteChildProofArchiveOffline(
	childID string,
	parentHandoff *nex.TaskHandoff,
	expectedRollup *ChildSwarmProofRollup,
	rollupDigest string,
	remoteArchiveDigest string,
	parentArts *ArtifactStore,
	inlineArchive *RemoteChildProofArchive,
	vctx *treeVerifyContext,
) *SwarmProofReport {
	rep := &SwarmProofReport{
		SwarmID:              childID,
		AllVerified:          true,
		DelegationVerified:   true,
		CrossTreeIndependent: true,
		VerifiedAtUTC:        time.Now().UTC(),
	}
	fail := func(kind, name, msg string) *SwarmProofReport {
		rep.AllVerified = false
		rep.Items = append(rep.Items, ProofVerificationItem{Kind: kind, Name: name, Verified: false, Error: msg})
		rep.TotalChecked++
		return rep
	}

	if vctx.visited[childID] {
		return fail("cycle", childID, "cycle detected in remote child archive")
	}
	vctx.visited[childID] = true

	var arch *RemoteChildProofArchive
	if inlineArchive != nil {
		arch = inlineArchive
	} else {
		if remoteArchiveDigest == "" {
			return fail("remote_proof_archive", childID, "missing RemoteProofBundleSHA256 for non-local child swarm")
		}
		gzBytes, err := parentArts.GetByDigest(remoteArchiveDigest)
		if err != nil {
			return fail("remote_proof_archive", childID, fmt.Sprintf("load/verify RemoteChildProofArchive %s: %v", remoteArchiveDigest, err))
		}
		parsed, err := decodeRemoteChildProofArchive(gzBytes)
		if err != nil {
			return fail("remote_proof_archive", childID, err.Error())
		}
		arch = parsed
	}

	if arch.ChildSwarmID != childID || arch.DelegationGrant == nil || arch.GoalPlan == nil || arch.Rollup == nil {
		return fail("remote_proof_archive", childID, "incomplete RemoteChildProofArchive (missing grant, goal_plan, or rollup)")
	}
	rep.GoalID = arch.Rollup.ChildGoalID
	rep.PlanHead = arch.Rollup.ChildPlanHead

	// Verify archive's rollup matches expectedRollup pinned by parent.
	if expectedRollup != nil {
		if nex.Hash(*arch.Rollup) != nex.Hash(*expectedRollup) {
			return fail("remote_rollup", childID, "RemoteChildProofArchive rollup does not match parent-pinned rollup")
		}
	}

	// Verify DelegationGrant + GrantChain + single-planner + ConstraintsHash binding.
	grant := arch.DelegationGrant
	grantHash := DelegationGrantHash(*grant)
	if err := verifyGrantChain(arch.GrantChain, grant, vctx.rootAuthorityPub, time.Time{}); err != nil {
		rep.DelegationVerified = false
		return fail("delegation_grant", childID, err.Error())
	}
	if parentHandoff != nil {
		if grant.ParentAuthority != parentHandoff.Task.Authority.ID() {
			rep.DelegationVerified = false
			return fail("delegation_grant", childID, fmt.Sprintf("grant parent_authority %s != parent authority %s", grant.ParentAuthority, parentHandoff.Task.Authority.ID()))
		}
		if grant.DelegatePubID != parentHandoff.Claim.WorkerID {
			rep.DelegationVerified = false
			return fail("delegation_grant", childID, fmt.Sprintf("grant delegate_pub_id %s != parent Claim.WorkerID %s", grant.DelegatePubID, parentHandoff.Claim.WorkerID))
		}
	}
	if err := nex.VerifyGoalPlan(*arch.GoalPlan, arch.Rollup.ChildGoalID, arch.Rollup.ChildPlanHead); err != nil {
		return fail("goal_plan", childID, fmt.Sprintf("remote VerifyGoalPlan failed: %v", err))
	}
	if arch.GoalPlan.Spec.ConstraintsHash != grantHash {
		rep.DelegationVerified = false
		return fail("goal_plan", childID, fmt.Sprintf("remote GoalSpec.ConstraintsHash %s != DelegationGrantHash %s", arch.GoalPlan.Spec.ConstraintsHash, grantHash))
	}
	if len(arch.GoalPlan.Spec.Planners) != 1 || arch.GoalPlan.Spec.Planners[0].ID() != grant.DelegatePubID {
		rep.DelegationVerified = false
		return fail("goal_plan", childID, "remote GoalSpec.Planners must contain solely DelegatePubID")
	}
	rep.GoalPlanVerified = true
	rep.Items = append(rep.Items, ProofVerificationItem{Kind: "goal_plan", Name: "goal_plan", ID: rep.GoalID, Head: rep.PlanHead, Verified: true})
	rep.TotalChecked++

	// Verify signed rollup + GoalPlan 100% coverage.
	if err := verifyChildSwarmProofRollup(arch.Rollup, arch.GoalPlan.Spec.Planners[0]); err != nil {
		return fail("child_rollup", childID, err.Error())
	}
	if err := verifyRollupGoalPlanCoverage(*arch.GoalPlan, arch.Rollup); err != nil {
		return fail("child_rollup_coverage", childID, err.Error())
	}

	// Verify every exported TaskHandoff offline.
	handoffByTaskID := make(map[string]nex.TaskHandoff, len(arch.TaskHandoffs))
	for _, ho := range arch.TaskHandoffs {
		tid := ho.Task.ID()
		rHash := nex.Hash(ho.Result)
		if _, err := nex.VerifyTaskHandoff(ho, tid, rHash); err != nil {
			fail("task_handoff", tid, err.Error())
			continue
		}
		handoffByTaskID[tid] = ho
		rep.Items = append(rep.Items, ProofVerificationItem{Kind: "task_handoff", Name: ho.Task.Nonce, ID: tid, Head: ho.Result.Head, Outcome: string(ho.Result.Outcome), Verified: true})
		rep.TotalChecked++
	}
	// Ensure every DirectLeafHandoff in rollup was verified in archive.TaskHandoffs.
	for _, leaf := range arch.Rollup.DirectLeafHandoffs {
		ho, ok := handoffByTaskID[leaf.TaskID]
		if !ok || nex.Hash(ho.Result) != leaf.ResultHash {
			fail("task_handoff", leaf.TaskName, fmt.Sprintf("missing or mismatched exported TaskHandoff for %s", leaf.TaskID))
		}
	}

	// Verify every exported AccordBundle offline.
	accordByID := make(map[string]nex.AccordBundle, len(arch.AccordBundles))
	for _, ab := range arch.AccordBundles {
		aid := nex.Hash(ab.Spec)
		head := aid
		if len(ab.Events) > 0 {
			head = ab.Events[len(ab.Events)-1].ReceiptHash
		}
		if _, err := nex.VerifyAccordBundle(ab, aid, head); err != nil {
			fail("accord_bundle", aid, err.Error())
			continue
		}
		accordByID[aid] = ab
		rep.Items = append(rep.Items, ProofVerificationItem{Kind: "accord_bundle", Name: aid, ID: aid, Head: head, Verified: true})
		rep.TotalChecked++
	}
	for _, ar := range arch.Rollup.AccordBundles {
		if _, ok := accordByID[ar.AccordID]; !ok {
			fail("accord_bundle", ar.GateID, fmt.Sprintf("missing exported AccordBundle for %s", ar.AccordID))
		}
	}

	// Cross-tree witness disjointness (BOTH PublicID and ConversationID).
	if crossErr := checkCrossTreeDisjointness(nil, arch.Rollup, vctx.ancestorWitPubs, vctx.ancestorWitConvs); crossErr != nil {
		rep.CrossTreeIndependent = false
		fail("cross_tree_independence", childID, crossErr.Error())
	}

	// Recursively verify nested remote archives.
	for _, sub := range arch.Rollup.DirectChildRollups {
		nestedArch, ok := arch.NestedArchives[sub.ChildSwarmID]
		if !ok {
			fail("nested_remote_archive", sub.ChildSwarmID, "missing nested archive inside RemoteChildProofArchive")
			continue
		}
		var subParentHO *nex.TaskHandoff
		if nestedArch.Rollup != nil {
			if ho, found := handoffByTaskID[nestedArch.Rollup.ParentTaskID]; found {
				hoCp := ho
				subParentHO = &hoCp
			}
		}
		var extraWits []string
		if subParentHO != nil {
			extraWits = append(extraWits, subParentHO.Protocol.Spec.RequiredWitnesses...)
		}
		subCtx := vctx.cloneWithWitnesses(extraWits, nil)
		subRep := verifyRemoteChildProofArchiveOffline(sub.ChildSwarmID, subParentHO, nestedArch.Rollup, sub.RollupArtifactSHA256, "", parentArts, &nestedArch, subCtx)
		rep.Children = append(rep.Children, subRep)
		if !subRep.AllVerified {
			rep.AllVerified = false
		}
		if !subRep.DelegationVerified {
			rep.DelegationVerified = false
		}
		if !subRep.CrossTreeIndependent {
			rep.CrossTreeIndependent = false
		}
	}
	return rep
}

// --- Tree Summary Projection for Server / CLI (GET /api/swarms/{id}/tree) ---

// BuildSwarmTreeSummary constructs the nested SwarmTreeNode hierarchy for swarmID
// in ascending depth order without holding nested swarm locks.
func (m *Manager) BuildSwarmTreeSummary(swarmID string) (*SwarmTreeNode, error) {
	visited := make(map[string]bool)
	return m.buildSwarmTreeNode(swarmID, visited)
}

func (m *Manager) buildSwarmTreeNode(swarmID string, visited map[string]bool) (*SwarmTreeNode, error) {
	if visited[swarmID] {
		return nil, fmt.Errorf("cycle in swarm tree at %q", swarmID)
	}
	visited[swarmID] = true

	ls, err := m.getLiveRaw(swarmID)
	if err != nil {
		return nil, err
	}

	var sum SwarmSummary
	var lin *SwarmLineage
	var budget *TreeBudget
	var childIDs []string
	var tracker *rootTreeTracker

	if lv := ls.lightView.Load(); lv != nil {
		sum = lv.Summary
		lin = cloneSwarmLineagePtr(lv.Lineage)
		budget = cloneTreeBudgetPtr(lv.Budget)
		if lv.Lineage != nil {
			childIDs = slices.Clone(lv.Lineage.ChildSwarmIDs)
		}
		tracker = ls.treeTracker
	} else {
		if err := m.ensureSnapshotHydrated(ls); err != nil {
			return nil, err
		}
		if err := m.rlockHydrated(ls); err != nil {
			return nil, err
		}
		st := ls.state
		if st.Lineage != nil {
			childIDs = slices.Clone(st.Lineage.ChildSwarmIDs)
		}
		sum = buildSwarmSummaryFromState(st, ls.depth)
		lin = cloneSwarmLineage(st.Lineage)
		budget = cloneTreeBudget(st.Budget)
		tracker = ls.treeTracker
		ls.mu.RUnlock()
	}

	var budgetPct float64
	if tracker != nil {
		rb := tracker.BudgetSnapshot()
		if liveUsed := tracker.LiveUsedTokens(m.usageTracker); liveUsed > rb.UsedTokens {
			rb.UsedTokens = liveUsed
		}
		if budget == nil && (rb.MaxTokens > 0 || rb.MaxWeightedUnits > 0 || rb.UsedTokens > 0) {
			rbCopy := rb
			budget = &rbCopy
		} else if budget != nil && sum.Depth == 0 {
			if rb.UsedTokens > budget.UsedTokens {
				budget.UsedTokens = rb.UsedTokens
			}
			if rb.UsedWeightedUnits > budget.UsedWeightedUnits {
				budget.UsedWeightedUnits = rb.UsedWeightedUnits
			}
		}
		if rb.MaxTokens > 0 {
			budgetPct = (float64(rb.UsedTokens) * 100.0) / float64(rb.MaxTokens)
		} else if rb.MaxWeightedUnits > 0 {
			budgetPct = (float64(rb.UsedWeightedUnits) * 100.0) / float64(rb.MaxWeightedUnits)
		}
		if budgetPct > 100 {
			budgetPct = 100
		}
	}

	node := &SwarmTreeNode{
		Summary:   sum,
		Lineage:   lin,
		Budget:    budget,
		BudgetPct: budgetPct,
	}
	for _, cid := range childIDs {
		if childNode, cErr := m.buildSwarmTreeNode(cid, visited); cErr == nil && childNode != nil {
			node.Children = append(node.Children, childNode)
		}
	}
	return node, nil
}

// --- Multi-Swarm MarkWaitMulti ---

// MarkWaitMulti parks a conversation across one explicit swarm or all active swarms
// when swarmScope is "" or "all". When dual-enrolled (e.g., parent worker + child
// @coordinator), atomically refuses to park if ANY active membership has blocking
// pending work; otherwise parks child swarm(s) with WakeModeEvents and parent
// swarm(s) with WakeModeMentions (keeping delegated parent task T1 active).
func (m *Manager) MarkWaitMulti(convID, swarmScope, wakeMode string) (*WaitResult, error) {
	scope := strings.TrimSpace(swarmScope)
	if scope != "" && !strings.EqualFold(scope, "all") {
		res, err := m.MarkWait(scope, convID, wakeMode)
		if err == nil {
			m.RecordMCPActivity(convID)
		}
		return res, err
	}
	activeMems := m.MembershipsForConversation(convID)
	if len(activeMems) == 0 {
		return nil, errors.New("swarm_id not found for conversation (call nex_swarm_init first)")
	}
	if len(activeMems) == 1 {
		res, err := m.MarkWait(activeMems[0].SwarmID, convID, wakeMode)
		if err == nil {
			m.RecordMCPActivity(convID)
		}
		return res, err
	}

	modeOverride := strings.ToLower(strings.TrimSpace(wakeMode))
	if modeOverride != "" && modeOverride != WakeModeMentions && modeOverride != WakeModeEvents && modeOverride != WakeModeAny {
		return nil, fmt.Errorf("invalid wake_mode %q (want mentions, events, or any)", wakeMode)
	}

	// Phase 1: Inspect every active membership in ascending (Depth, SwarmID) order (single lock at a time).
	mergedPending := &PendingWork{}
	var refusalReasons []string
	var lastMem *MemberRecord
	hasChildCoord := false
	for _, cm := range activeMems {
		if cm.Depth > 0 && cm.Role == RoleCoordinator {
			hasChildCoord = true
		}
	}

	for _, cm := range activeMems {
		ls, err := m.getLiveShallow(cm.SwarmID)
		if err != nil {
			continue
		}
		if err := m.lockHydrated(ls); err != nil {
			continue
		}
		mem := ls.state.Members[cm.MemberName]
		if mem == nil || mem.State == MemberStateKilled {
			ls.mu.Unlock()
			continue
		}
		pending, maxMentionSeq := ls.collectPendingWorkLocked(mem)
		if pending.HasBlocking() {
			if maxMentionSeq > mem.LastReadSeq {
				mem.LastReadSeq = maxMentionSeq
			}
			if maxMentionSeq > mem.LastSeenPromptSeq {
				mem.LastSeenPromptSeq = maxMentionSeq
			}
			setMemberStateLocked(ls.state, mem, MemberStateWorking, m.nowForLineage().UTC())
			mem.WaitingExplicit = false
			ls.markDirtyLocked()
			lastMem = cloneMember(mem)
			mergedPending.PendingReviews = append(mergedPending.PendingReviews, pending.PendingReviews...)
			mergedPending.PendingResolves = append(mergedPending.PendingResolves, pending.PendingResolves...)
			mergedPending.OpenAccords = append(mergedPending.OpenAccords, pending.OpenAccords...)
			mergedPending.UnreadMentions = append(mergedPending.UnreadMentions, pending.UnreadMentions...)
			refusalReasons = append(refusalReasons, fmt.Sprintf("swarm %s has pending actionable work", cm.SwarmID))
		} else if cm.MemberName == RoleCoordinator && ls.state.AutoSettle && ls.allTasksTerminalLocked() && !ls.hasOpenAccordsLocked() {
			setMemberStateLocked(ls.state, mem, MemberStateWorking, m.nowForLineage().UTC())
			mem.WaitingExplicit = false
			mem.LastReadSeq = ls.state.BoardSeq
			mem.LastSeenPromptSeq = ls.state.BoardSeq
			mem.PendingWakeSeq = 0
			ls.markDirtyLocked()
			lastMem = cloneMember(mem)
			refusalReasons = append(refusalReasons, fmt.Sprintf("SWARM COMPLETE on %s: all %d tasks terminal", cm.SwarmID, len(ls.state.TaskOrder)))
		}
		mergedPending.ActiveTasks = append(mergedPending.ActiveTasks, pending.ActiveTasks...)
		ls.mu.Unlock()
	}

	if len(refusalReasons) > 0 {
		return &WaitResult{
			MemberRecord: lastMem,
			Parked:       false,
			Reason:       "refused to park — " + strings.Join(refusalReasons, "; "),
			PendingWork:  mergedPending,
		}, nil
	}

	// Phase 1b / 2: Track Phase-1 observed boardSeq so any new event arriving between Phase 1
	// and Phase 2 triggers an immediate deferred wake flush instead of being silently cleared.
	type parkedTarget struct {
		swarmID   string
		member    string
		seq       uint64
		flushSeq  uint64
		convID    string
		modelEnum string
	}
	var parkedList []parkedTarget
	for _, cm := range activeMems {
		ls, err := m.getLiveShallow(cm.SwarmID)
		if err != nil {
			continue
		}
		effMode := modeOverride
		if hasChildCoord {
			// Dual-enrolled worker/child-coordinator: WakeModeEvents on child swarm(s), WakeModeMentions on parent(s).
			if cm.Depth > 0 && cm.Role == RoleCoordinator {
				effMode = WakeModeEvents
			} else {
				effMode = WakeModeMentions
			}
		} else if effMode == "" {
			if cm.Role == RoleCoordinator {
				effMode = WakeModeEvents
			} else {
				effMode = WakeModeMentions
			}
		}

		ls.mu.Lock()
		mem := ls.state.Members[cm.MemberName]
		if mem == nil || mem.State == MemberStateKilled {
			ls.mu.Unlock()
			continue
		}
		// Re-check for blocking pending work that raced in between Phase 1 and Phase 2.
		racedPending, _ := ls.collectPendingWorkLocked(mem)
		var flushSeq uint64
		if racedPending.HasBlocking() || (cm.MemberName == RoleCoordinator && ls.state.AutoSettle && ls.allTasksTerminalLocked() && !ls.hasOpenAccordsLocked()) {
			flushSeq = ls.state.BoardSeq
		} else if mem.PendingWakeSeq > ls.state.BoardSeq {
			flushSeq = mem.PendingWakeSeq
		}
		now := m.nowForLineage().UTC()
		setMemberStateLocked(ls.state, mem, MemberStateWaiting, now)
		mem.WaitingExplicit = true
		mem.WakeMode = effMode
		mem.LastReadSeq = ls.state.BoardSeq
		mem.LastSeenPromptSeq = ls.state.BoardSeq
		mem.PendingWakeSeq = flushSeq
		mem.LastActiveAt = now
		ls.markDirtyLocked()
		lastMem = cloneMember(mem)
		parkedList = append(parkedList, parkedTarget{
			swarmID:   cm.SwarmID,
			member:    cm.MemberName,
			seq:       mem.LastReadSeq,
			flushSeq:  flushSeq,
			convID:    mem.ConversationID,
			modelEnum: mem.ModelEnum,
		})
		ls.mu.Unlock()
	}

	for _, pt := range parkedList {
		if pt.flushSeq > 0 && pt.convID != "" {
			if !m.waker.FlushDeferredForMember(pt.swarmID, pt.member) {
				m.waker.ScheduleEvent(wakeRequest{
					swarmID:    pt.swarmID,
					memberName: pt.member,
					convID:     pt.convID,
					modelEnum:  pt.modelEnum,
					seq:        pt.flushSeq,
					reason:     fmt.Sprintf("flushed raced wake #%d on multi-swarm park", pt.flushSeq),
					urgent:     true,
					commitment: true,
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
	}
	m.RecordMCPActivity(convID)
	return res, nil
}

// --- Watchdog TTL Reaping, Periodic TreeBudget Polling, AIMD Re-Dispatch & Verifier Rotation ---

// isSwarmPurelyAdmissionQueuedLocked reports whether a child swarm currently has
// zero actively running local tasks AND at least one task waiting strictly on
// admission/capacity limits (NECTERE_MAX_LOCAL_ACTIVE, MaxConcurrentActive, AIMD,
// waiting_gate, or waiting_paths). Caller holds ls.mu.RLock().
func (m *Manager) isSwarmPurelyAdmissionQueuedLocked(ls *liveSwarm) bool {
	if ls == nil || ls.state == nil {
		return false
	}
	hasActiveTask := false
	hasQueuedTask := false
	hasReadyUnclaimed := false
	for _, tn := range ls.state.TaskOrder {
		t := ls.state.Tasks[tn]
		if t == nil {
			continue
		}
		switch t.Status {
		case TaskStatusActive:
			hasActiveTask = true
		case TaskStatusWaitingGate, TaskStatusWaitingPaths:
			hasQueuedTask = true
		case TaskStatusUnclaimed:
			if t.PlanRegistered && ls.taskDepsAndGatesReadyLocked(t) {
				hasReadyUnclaimed = true
			}
		}
	}
	if hasActiveTask {
		return false
	}
	if hasQueuedTask {
		return true
	}
	if hasReadyUnclaimed {
		hasIdleComlinkWorker := false
		for _, mem := range ls.state.Members {
			if mem != nil && mem.State == MemberStateWaiting && mem.Transport == TransportComlink && IsDispatchableWorkerRole(mem.Role) {
				hasIdleComlinkWorker = true
				break
			}
		}
		if ls.treeTracker != nil && ls.treeTracker.maxConcurrentActive > 0 && ls.treeTracker.ConcurrentActiveCount() >= ls.treeTracker.maxConcurrentActive {
			return true
		}
		if hasIdleComlinkWorker {
			// Idle remote Comlink workers execute off-host and are not blocked by local
			// NECTERE_MAX_LOCAL_ACTIVE or local AIMD quotaCtrl/bucketCtrl saturation.
			return false
		}
		if maxLoc := m.maxLocalActiveLimit(); m.localActive != nil && maxLoc > 0 && m.localActive.Count() >= maxLoc {
			return true
		}
		if m.quotaCtrl != nil && (m.quotaCtrl.HasWaiters() || m.quotaCtrl.IsFrozen("google") || m.quotaCtrl.IsFrozen("anthropic")) {
			return true
		}
		if m.bucketCtrl != nil && m.bucketCtrl.HasWaiters() {
			return true
		}
	}
	return false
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
		if ls.state == nil || ls.state.Status != SwarmStatusActive || ls.depth <= 0 {
			ls.mu.RUnlock()
			continue
		}
		var deadlineStr string
		idleTTLSec := 0
		if ls.state.Budget != nil {
			deadlineStr = ls.state.Budget.DeadlineAtUTC
			idleTTLSec = ls.state.Budget.IdleTTLSeconds
		}
		if idleTTLSec == 0 && ls.state.Recursion != nil {
			idleTTLSec = ls.state.Recursion.IdleTTLSeconds
		}
		children = append(children, childItem{
			ls:          ls,
			depth:       ls.depth,
			deadlineStr: deadlineStr,
			idleTTLSec:  idleTTLSec,
			paused:      m.isSwarmPurelyAdmissionQueuedLocked(ls),
			tracker:     ls.treeTracker,
		})
		ls.mu.RUnlock()
	}

	// Sort descending by depth so expired leaves prune cleanly before parents.
	sort.Slice(children, func(i, j int) bool {
		if children[i].depth != children[j].depth {
			return children[i].depth > children[j].depth
		}
		return children[i].ls.swarmID > children[j].ls.swarmID
	})

	type expireAction struct {
		ls     *liveSwarm
		reason string
	}
	var toPrune []expireAction

	for _, item := range children {
		if !item.ls.active.Load() {
			continue
		}
		// 1. Optional hard wall-clock deadline (always triggers regardless of activity or queueing).
		if item.deadlineStr != "" {
			if dl, err := time.Parse(time.RFC3339Nano, item.deadlineStr); err == nil && !now.Before(dl) {
				toPrune = append(toPrune, expireAction{ls: item.ls, reason: "ttl_expired"})
				continue
			}
		}
		// 2. Pause-aware IdleTTLSeconds check against atomic subtree activity.
		if item.idleTTLSec > 0 && item.tracker != nil {
			if expired, _ := item.tracker.AdvanceIdleAndCheckExpired(item.ls.swarmID, now, time.Duration(item.idleTTLSec)*time.Second, item.paused); expired {
				toPrune = append(toPrune, expireAction{ls: item.ls, reason: "idle_ttl_expired"})
			}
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
			tracker.mu.RLock()
			seeds := make(map[string]string, len(tracker.treeConvs))
			for cid := range tracker.treeConvs {
				if !activeconv.IsSyntheticConvID(cid) {
					seeds[cid] = cid
				}
			}
			tracker.mu.RUnlock()
			if len(seeds) > 0 {
				_ = m.usageTracker.Aggregate(ctx, m.ls, seeds)
			}
		}
		used, maxTok, crossed80, _ := tracker.SyncUsageTokens(m.usageTracker)
		rootLS.mu.Lock()
		if rootLS.state.Budget != nil {
			rootLS.state.Budget.UsedTokens = used
			cur := tracker.BudgetSnapshot()
			rootLS.state.Budget.UsedWeightedUnits = cur.UsedWeightedUnits
			rootLS.state.Budget.Warned80 = cur.Warned80
		}
		if crossed80 {
			now := m.nowForLineage().UTC()
			msg := fmt.Sprintf("TreeBudget warning: reached >=80%% utilization (%d/%d tokens)", used, maxTok)
			_, _ = rootLS.appendBoardLocked(BoardEntry{
				Kind:   BoardKindSystem,
				Action: "budget_warning_80",
				Author: RoleCoordinator,
				Text:   msg,
			})
			rootLS.state.Attention = append(rootLS.state.Attention, AttentionEvent{
				ID:        fmt.Sprintf("budget-80-%s-%d", rootLS.swarmID, rootLS.state.BoardSeq),
				Timestamp: now,
				Kind:      "system",
				Summary:   msg,
			})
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
		if models, err := m.ls.GetModels(qCtx); err == nil && len(models) > 0 {
			refreshedModels = models
			if m.quotaCtrl != nil {
				m.quotaCtrl.UpdateFromModels(models)
			}
			if m.bucketCtrl != nil {
				m.bucketCtrl.UpdateFromModels(models)
			}
		}
		cancel()
	}
	if len(refreshedModels) == 0 && m.bucketCtrl != nil {
		refreshedModels = m.bucketCtrl.ModelsSnapshot()
	}
	canRestore3P := m.bucketCtrl != nil && !m.bucketCtrl.IsFamilyExhausted("anthropic") && len(refreshedModels) > 0
	if canRestore3P {
		hasHealthyAnth := false
		for _, md := range refreshedModels {
			if md.Disabled {
				continue
			}
			if inferModelFamily(md.Label, md.ModelEnum, "") == "anthropic" {
				if !md.QuotaKnown || md.QuotaPct > DefaultHardQuotaFloorPct {
					hasHealthyAnth = true
					break
				}
			}
		}
		if !hasHealthyAnth {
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
		if ls.state != nil && ls.state.Lineage != nil && ls.state.Lineage.RootSwarmID != "" {
			rid = ls.state.Lineage.RootSwarmID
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
		ls := item.ls
		ls.mu.Lock()
		if ls.state.Status == SwarmStatusActive {
			// Auto-restore idle/parked fallback verifiers to their original 3P model once 3P quota recovers (>2% and not disabled).
			if canRestore3P {
				for _, mem := range ls.state.Members {
					if mem == nil || mem.Role != RoleVerifier || mem.State != MemberStateWaiting || !mem.FallbackFrom3P || mem.OriginalModel == "" {
						continue
					}
					inFlightRev := false
					for _, t := range ls.state.Tasks {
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
					dec, rErr := ResolveModelWithCascadeFromModels(refreshedModels, CascadeRequest{
						Requested:                mem.OriginalModel,
						Role:                     RoleVerifier,
						AllowSpillover:           true,
						RequireStrictCrossFamily: true,
						Buckets:                  m.bucketCtrl,
						Congestion:               congSnap,
					})
					if rErr != nil || dec.Resolved.Enum == "" || dec.Family != "anthropic" || dec.FallbackFrom3P {
						continue
					}
					prevLabel := nonEmpty(mem.ModelLabel, nonEmpty(mem.ModelRequested, "fallback"))
					origModel := mem.OriginalModel
					mem.ModelRequested = nonEmpty(dec.Alias, origModel)
					mem.ModelEnum = dec.Resolved.Enum
					mem.ModelLabel = dec.Resolved.Label
					mem.ModelFamily = dec.Family
					mem.CostTier = CostTierFromRank(InferModelCostRank(dec.Resolved.Label, dec.Resolved.Enum, mem.ModelRequested))
					mem.BucketID = nonEmpty(dec.BucketID, m.bucketCtrl.BucketForModel(dec.Resolved.Enum, dec.Resolved.Label))
					mem.FallbackFrom3P = false
					mem.OriginalModel = ""
					now := m.nowForLineage().UTC()
					mem.LastModelSwitchAt = now
					mem.LastActiveAt = now
					ls.state.UpdatedAt = now
					_, _ = ls.appendBoardLocked(BoardEntry{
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
				if wWait := ls.drainWaitingPathsLocked(false); len(wWait) > 0 {
					allWakes = append(allWakes, wWait...)
					anyDispatched = true
				}
			}
			if ls.state.AutoDispatch {
				wakes := ls.autoDispatchUnlockedLocked(false)
				if len(wakes) > 0 {
					allWakes = append(allWakes, wakes...)
					anyDispatched = true
				}
			}
			// Check verifier context-bloat rotation (reviews_completed >= 10) for autonomous swarms:
			// perform 1-for-1 rolling replacement per family (preserving initial family pool floor
			// so multiple bloated verifiers never collapse the pool to 1), and skip verifiers with
			// in-flight reviews or active open Accord voting assignments.
			if ls.state.AutoDispatch || ls.state.AutoSettle {
				activeByFam := make(map[string]int)
				healthyByFam := make(map[string]int)
				bloatedByFam := make(map[string]int)
				for _, mem := range ls.state.Members {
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
				for _, mem := range ls.state.Members {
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
					if healthyByFam[fam] < floor {
						ls.queuePoolAutoScaleLocked(ls.swarmID, fam)
					}
					if healthyByFam[fam] == 0 || activeByFam[fam]-retiringByFam[fam] <= floor {
						continue
					}
					// Check if bloated verifier has 0 in-flight reviews on this swarm before retiring.
					inFlight := false
					for _, t := range ls.state.Tasks {
						if t != nil && (t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) &&
							slices.Contains(t.RequiredWitnesses, mem.Name) &&
							!slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name }) {
							inFlight = true
							break
						}
					}
					if inFlight {
						continue
					}
					inOpenAccord := false
					for _, ac := range ls.state.Accords {
						if ac != nil && ac.Phase == nex.AccordPhaseOpen && slices.Contains(ac.Voters, mem.Name) {
							inOpenAccord = true
							break
						}
					}
					if inOpenAccord {
						continue
					}
					if ls.state.CoordinatorConvID != "" {
						retiringByFam[fam]++
						retireTargets = append(retireTargets, struct {
							swarmID   string
							coordConv string
							name      string
						}{swarmID: ls.swarmID, coordConv: ls.state.CoordinatorConvID, name: mem.Name})
					}
				}
			}
		}
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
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
				_, _ = m.KillMember(kCtx, target.swarmID, target.coordConv, target.name, false)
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
		m.waker.ScheduleEvent(wk)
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
		if ls.state != nil && ls.state.Lineage != nil && ls.state.Lineage.RootSwarmID != "" {
			rid = ls.state.Lineage.RootSwarmID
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
	groups := make(map[string][]*liveSwarm)
	var roots []string
	for _, ls := range targets {
		rid := nonEmpty(rootBySwarm[ls.swarmID], ls.swarmID)
		if _, exists := groups[rid]; !exists {
			roots = append(roots, rid)
		}
		groups[rid] = append(groups[rid], ls)
	}
	sort.Strings(roots)
	for _, rid := range roots {
		g := groups[rid]
		sort.Slice(g, func(i, j int) bool {
			di, dj := depthBySwarm[g[i].swarmID], depthBySwarm[g[j].swarmID]
			if di != dj {
				if preferDeep {
					return di > dj
				}
				return di < dj
			}
			return g[i].swarmID < g[j].swarmID
		})
	}
	shift := int(cursor % uint64(len(roots)))
	out := targets[:0]
	for round := 0; len(out) < cap(out) && len(groups) > 0; round++ {
		progressed := false
		for i := 0; i < len(roots); i++ {
			rid := roots[(shift+i)%len(roots)]
			g := groups[rid]
			if round < len(g) {
				out = append(out, g[round])
				progressed = true
			}
		}
		if !progressed {
			break
		}
	}
}

// buildMultiSwarmWakePrefix returns "swarm=<id> (<role> d=<depth>)" when convID
// holds >1 active swarm membership, or "" for single-swarm recipients so
// single-swarm wake headers stay backward-compatible.
func (m *Manager) buildMultiSwarmWakePrefix(swarmID, convID string) string {
	if m == nil || swarmID == "" || convID == "" {
		return ""
	}
	mems := m.MembershipsForConversation(convID)
	if len(mems) <= 1 {
		return ""
	}
	for _, cm := range mems {
		if cm.SwarmID == swarmID {
			return fmt.Sprintf("swarm=%s (%s d=%d)", swarmID, cm.Role, cm.Depth)
		}
	}
	return fmt.Sprintf("swarm=%s (member d=0)", swarmID)
}

// --- AIMD Per-Task Slot Accounting (Leaf-Locked) ---

func (m *Manager) recordAIMDTaskSlot(swarmID, taskName, family, bucketID string) {
	if m == nil || swarmID == "" || taskName == "" || (family == "" && bucketID == "") {
		return
	}
	m.aimdSlotsMu.Lock()
	if m.aimdTaskSlots == nil {
		m.aimdTaskSlots = make(map[string]aimdTaskSlot)
	}
	m.aimdTaskSlots[swarmID+":"+taskName] = aimdTaskSlot{
		family:   family,
		bucketID: bucketID,
	}
	m.aimdSlotsMu.Unlock()
}

func (m *Manager) markAIMDTaskSlot429(swarmID, taskName string) {
	if m == nil || swarmID == "" || taskName == "" {
		return
	}
	key := swarmID + ":" + taskName
	m.aimdSlotsMu.Lock()
	if slot, ok := m.aimdTaskSlots[key]; ok {
		slot.had429 = true
		m.aimdTaskSlots[key] = slot
	}
	m.aimdSlotsMu.Unlock()
}

func (m *Manager) releaseAIMDTaskSlot(swarmID, taskName string, was429 bool) {
	if m == nil || swarmID == "" || taskName == "" {
		return
	}
	key := swarmID + ":" + taskName
	m.aimdSlotsMu.Lock()
	slot, ok := m.aimdTaskSlots[key]
	if ok {
		delete(m.aimdTaskSlots, key)
	}
	m.aimdSlotsMu.Unlock()
	if !ok {
		return
	}
	effective429 := was429 || slot.had429
	if slot.family != "" && m.quotaCtrl != nil {
		m.quotaCtrl.Release(slot.family, effective429)
	}
	if slot.bucketID != "" && m.bucketCtrl != nil {
		m.bucketCtrl.ReleaseBucket(slot.bucketID, effective429)
	}
}

func (m *Manager) releaseSwarmAIMDSlots(swarmID string) {
	if m == nil || swarmID == "" {
		return
	}
	prefix := swarmID + ":"
	var slots []aimdTaskSlot
	m.aimdSlotsMu.Lock()
	for k, slot := range m.aimdTaskSlots {
		if strings.HasPrefix(k, prefix) {
			slots = append(slots, slot)
			delete(m.aimdTaskSlots, k)
		}
	}
	for k := range m.remoteTaskSlots {
		if strings.HasPrefix(k, prefix) {
			delete(m.remoteTaskSlots, k)
		}
	}
	m.aimdSlotsMu.Unlock()
	for _, slot := range slots {
		if slot.family != "" && m.quotaCtrl != nil {
			m.quotaCtrl.Release(slot.family, slot.had429)
		}
		if slot.bucketID != "" && m.bucketCtrl != nil {
			m.bucketCtrl.ReleaseBucket(slot.bucketID, slot.had429)
		}
	}
}

func (m *Manager) recordRemotePeerTaskSlot(swarmID, taskName, peer string) {
	if m == nil || swarmID == "" || taskName == "" {
		return
	}
	cleanPeer := strings.TrimSpace(peer)
	if cleanPeer == "" {
		return
	}
	m.aimdSlotsMu.Lock()
	if m.remoteTaskSlots == nil {
		m.remoteTaskSlots = make(map[string]string)
	}
	m.remoteTaskSlots[swarmID+":"+taskName] = cleanPeer
	m.aimdSlotsMu.Unlock()
}

func (m *Manager) releaseRemotePeerTaskSlot(swarmID, taskName string) {
	if m == nil || swarmID == "" || taskName == "" {
		return
	}
	key := swarmID + ":" + taskName
	m.aimdSlotsMu.Lock()
	delete(m.remoteTaskSlots, key)
	m.aimdSlotsMu.Unlock()
}

// RemoteActiveTaskCount returns the count of active leased tasks running on remote Comlink peers
// (filtered to peer when non-empty), tracked separately from local-host AIMD quotaCtrl slots.
func (m *Manager) RemoteActiveTaskCount(peer string) int {
	if m == nil {
		return 0
	}
	cleanPeer := strings.TrimSpace(peer)
	m.aimdSlotsMu.Lock()
	defer m.aimdSlotsMu.Unlock()
	if cleanPeer == "" {
		return len(m.remoteTaskSlots)
	}
	count := 0
	for _, p := range m.remoteTaskSlots {
		if p == cleanPeer {
			count++
		}
	}
	return count
}

// SetLineageClockForTests overrides the lineage/TTL clock for deterministic unit tests.
func (m *Manager) SetLineageClockForTests(fn func() time.Time) {
	if m == nil {
		return
	}
	if fn == nil {
		m.lineageClockAtomic.Store(nil)
		return
	}
	f := fn
	m.lineageClockAtomic.Store(&f)
}

// SetMaxLocalActiveForTests overrides the per-host NECTERE_MAX_LOCAL_ACTIVE limit for tests.
func (m *Manager) SetMaxLocalActiveForTests(limit int) {
	if m != nil && limit > 0 {
		if limit > HardMaxLocalActive {
			limit = HardMaxLocalActive
		}
		m.maxLocalActive.Store(int64(limit))
	}
}

// QuotaController returns the Manager's per-family AIMD quota controller.
func (m *Manager) QuotaController() *FamilyQuotaController {
	if m == nil {
		return nil
	}
	return m.quotaCtrl
}

// LatencyTracker returns the Manager's rolling per-family review latency EMA tracker.
func (m *Manager) LatencyTracker() *LatencyTracker {
	if m == nil {
		return nil
	}
	return m.latencyTracker
}

// hasActiveChildSwarmLocked returns true if task t references any active child swarm
// using leaf-locked rootTreeTracker (zero child ls.mu or Manager.mu acquired!).
func (ls *liveSwarm) hasActiveChildSwarmLocked(t *TaskRecord) bool {
	if ls == nil || t == nil || ls.treeTracker == nil {
		return false
	}
	if t.DelegatedChildSwarmID != "" && ls.treeTracker.IsSwarmActive(t.DelegatedChildSwarmID) {
		return true
	}
	for _, cid := range t.ChildSwarmIDs {
		if ls.treeTracker.IsSwarmActive(cid) {
			return true
		}
	}
	return false
}

// activeChildSwarmIDsLocked returns sorted, deduplicated active child swarm IDs
// referenced by task t using leaf-locked rootTreeTracker (zero child ls.mu or Manager.mu acquired!).
func (ls *liveSwarm) activeChildSwarmIDsLocked(t *TaskRecord) []string {
	if ls == nil || t == nil || ls.treeTracker == nil {
		return nil
	}
	var out []string
	seen := make(map[string]struct{})
	add := func(cid string) {
		if cid == "" {
			return
		}
		if _, dup := seen[cid]; dup {
			return
		}
		if ls.treeTracker.IsSwarmActive(cid) {
			seen[cid] = struct{}{}
			out = append(out, cid)
		}
	}
	add(t.DelegatedChildSwarmID)
	for _, cid := range t.ChildSwarmIDs {
		add(cid)
	}
	if len(out) > 1 {
		sort.Strings(out)
	}
	return out
}

// --- Blueprint §7.5 CausalSoD Fork-Taint & Transitive SubLease Lineage Helpers ---

func areConversationsForkTainted(members map[string]*MemberRecord, convA, convB string) bool {
	a := strings.TrimSpace(convA)
	b := strings.TrimSpace(convB)
	if a == "" || b == "" {
		return false
	}
	if a == b {
		return true
	}
	if len(members) == 0 {
		return false
	}
	adj := make(map[string][]string, len(members)*3)
	link := func(x, y string) {
		if x == "" || y == "" || x == y {
			return
		}
		adj[x] = append(adj[x], y)
		adj[y] = append(adj[y], x)
	}
	for _, mem := range members {
		if mem == nil {
			continue
		}
		c := strings.TrimSpace(mem.ConversationID)
		src := strings.TrimSpace(mem.ForkSourceConvID)
		root := strings.TrimSpace(mem.ForkRootConvID)
		if c != "" {
			link(c, src)
			link(c, root)
		}
		link(src, root)
	}
	if len(adj[a]) == 0 {
		return false
	}
	visited := map[string]bool{a: true}
	queue := []string{a}
	for head := 0; head < len(queue); head++ {
		cur := queue[head]
		for _, nxt := range adj[cur] {
			if nxt == b {
				return true
			}
			if !visited[nxt] {
				visited[nxt] = true
				queue = append(queue, nxt)
			}
		}
	}
	return false
}

// CollectSubLeaseDelegatorEdges derives deduplicated Blueprint §7.5 SubLeaseEdge
// records from snap.Lineage (GrantChain delegate hops, ParentLease, and
// ParentCoordinatorID) and active/completed task SubLease links.
// When stageID is empty, emitted edges apply globally across all stages in a
// nex.CausalSoDGraph; when non-empty, edges are scoped to stageID.
func CollectSubLeaseDelegatorEdges(snap *SwarmSnapshot, stageID string) []nex.SubLeaseEdge {
	if snap == nil {
		return nil
	}
	cleanStage := strings.TrimSpace(stageID)
	seen := make(map[string]bool)
	var edges []nex.SubLeaseEdge
	addEdge := func(childID, delegatorID, sid string) {
		c := strings.TrimSpace(childID)
		d := strings.TrimSpace(delegatorID)
		if c == "" || d == "" || c == d {
			return
		}
		key := c + "|" + d + "|" + sid
		if seen[key] {
			return
		}
		seen[key] = true
		edges = append(edges, nex.SubLeaseEdge{
			ChildActorID:     c,
			DelegatorActorID: d,
			StageID:          sid,
		})
	}

	var immediateParentDelegator string
	if lin := snap.Lineage; lin != nil {
		// Ordered multi-hop delegation chain: GrantChain[i-1].DelegatePubID -> GrantChain[i].DelegatePubID.
		// Note: GrantChain[0].ParentAuthority is the root @coordinator (not a worker), so chain starts at index 0's DelegatePubID.
		for i := 1; i < len(lin.GrantChain); i++ {
			prev := strings.TrimSpace(lin.GrantChain[i-1].DelegatePubID)
			cur := strings.TrimSpace(lin.GrantChain[i].DelegatePubID)
			if prev != "" && cur != "" {
				addEdge(cur, prev, cleanStage)
			}
		}
		if len(lin.GrantChain) > 0 {
			immediateParentDelegator = strings.TrimSpace(lin.GrantChain[len(lin.GrantChain)-1].DelegatePubID)
		}
		if lin.ParentLease != nil {
			pw := strings.TrimSpace(lin.ParentLease.ParentWorkerID)
			if pw != "" {
				if immediateParentDelegator == "" {
					immediateParentDelegator = pw
				}
				for _, anc := range lin.ParentLease.AncestorWorkers {
					addEdge(pw, anc, cleanStage)
				}
			}
		}
		if immediateParentDelegator == "" {
			immediateParentDelegator = strings.TrimSpace(lin.ParentCoordinatorID)
		}
		if immediateParentDelegator != "" && lin.ParentLease != nil {
			for _, anc := range lin.ParentLease.AncestorWorkers {
				addEdge(immediateParentDelegator, anc, cleanStage)
			}
		}
	}

	// Connect every worker-like member in this swarm to the immediate parent delegator.
	if immediateParentDelegator != "" {
		memberNames := make([]string, 0, len(snap.Members))
		for name := range snap.Members {
			memberNames = append(memberNames, name)
		}
		sort.Strings(memberNames)
		for _, name := range memberNames {
			mem := snap.Members[name]
			if mem == nil || mem.Role == RoleVerifier || mem.Role == RoleCoordinator {
				continue
			}
			if strings.TrimSpace(mem.PublicID) != "" {
				addEdge(mem.PublicID, immediateParentDelegator, cleanStage)
			}
		}
	}

	// Connect task-level lease SubLease refs cleanly.
	taskNames := make([]string, 0, len(snap.TaskOrder))
	taskNames = append(taskNames, snap.TaskOrder...)
	for tn := range snap.Tasks {
		if !slices.Contains(taskNames, tn) {
			taskNames = append(taskNames, tn)
		}
	}
	sort.Strings(taskNames)
	for _, tn := range taskNames {
		t := snap.Tasks[tn]
		if t == nil || t.Lease == nil || t.Lease.ParentLease == nil {
			continue
		}
		pl := t.Lease.ParentLease
		workerID := strings.TrimSpace(t.Lease.WorkerID)
		if workerID == "" {
			if am := snap.Members[t.Assignee]; am != nil {
				workerID = strings.TrimSpace(am.PublicID)
			}
		}
		targetStage := cleanStage
		if workerID != "" && pl.ParentWorkerID != "" {
			addEdge(workerID, pl.ParentWorkerID, targetStage)
		}
		for _, anc := range pl.AncestorWorkers {
			if pl.ParentWorkerID != "" {
				addEdge(pl.ParentWorkerID, anc, targetStage)
			} else if workerID != "" {
				addEdge(workerID, anc, targetStage)
			}
		}
	}

	return edges
}

// CollectTreeLineageActorsAndEdges walks from swarmID up ParentSwarmID to the
// root swarm (one lock at a time) and collects all registered ActorIdentity
// records (with full Ed25519 public keys and ConvID/ForkSourceConvID/ForkRootConvID
// metadata), nex.Public map, and deduplicated transitive SubLeaseEdges.
func (m *Manager) CollectTreeLineageActorsAndEdges(swarmID, stageID string) ([]nex.ActorIdentity, map[string]nex.Public, []nex.SubLeaseEdge, error) {
	if m == nil {
		return nil, nil, nil, errors.New("nil swarm manager")
	}
	var chain []*SwarmSnapshot
	var vaults []*KeyVault
	var poolVaults []*KeyVault

	visited := make(map[string]bool)
	curID := strings.TrimSpace(swarmID)
	for curID != "" {
		if visited[curID] {
			return nil, nil, nil, fmt.Errorf("cycle in swarm lineage at %q", curID)
		}
		visited[curID] = true

		ls, err := m.getLiveShallow(curID)
		if err != nil {
			break
		}
		if err := m.ensureVaultAndArtifacts(ls); err != nil {
			return nil, nil, nil, err
		}
		if err := m.rlockHydrated(ls); err != nil {
			return nil, nil, nil, err
		}
		snap := cloneSwarmSnapshot(ls.state)
		v := ls.vault
		pv := ls.verifierPoolVault
		ls.mu.RUnlock()

		chain = append(chain, snap)
		vaults = append(vaults, v)
		poolVaults = append(poolVaults, pv)

		if snap.Lineage != nil && strings.TrimSpace(snap.Lineage.ParentSwarmID) != "" {
			curID = strings.TrimSpace(snap.Lineage.ParentSwarmID)
		} else {
			curID = ""
		}
	}
	if len(chain) == 0 {
		return nil, nil, nil, fmt.Errorf("swarm %q not found", swarmID)
	}

	// Process root-to-leaf so root @coordinator IsCoordinator=true takes precedence
	// without promoting intermediate delegated child coordinators.
	actorByID := make(map[string]nex.ActorIdentity)
	actorOrder := make([]string, 0, 16)
	pubsByID := make(map[string]nex.Public)
	var allEdges []nex.SubLeaseEdge
	edgeSeen := make(map[string]bool)

	for i := len(chain) - 1; i >= 0; i-- {
		snap := chain[i]
		v := vaults[i]
		pv := poolVaults[i]
		isRoot := snap.Lineage == nil || strings.TrimSpace(snap.Lineage.ParentSwarmID) == ""

		memberNames := make([]string, 0, len(snap.Members))
		for name := range snap.Members {
			memberNames = append(memberNames, name)
		}
		sort.Strings(memberNames)

		for _, name := range memberNames {
			mem := snap.Members[name]
			if mem == nil {
				continue
			}
			mv := v
			if mem.Inherited && pv != nil {
				mv = pv
			}
			var pub nex.Public
			var hasPub bool
			if mv != nil {
				if p, ok, pErr := mv.PublicKey(mem.Name); pErr == nil && ok {
					pub = p
					hasPub = true
				}
			}
			actorID := strings.TrimSpace(mem.PublicID)
			if hasPub {
				if actorID != "" && actorID != pub.ID() {
					return nil, nil, nil, fmt.Errorf("member @%s public_id %q does not match vaulted Ed25519 key %q", mem.Name, actorID, pub.ID())
				}
				actorID = pub.ID()
			}
			if actorID == "" {
				continue
			}
			fam := strings.ToLower(strings.TrimSpace(mem.ModelFamily))
			if fam == "" && (mem.ModelLabel != "" || mem.ModelEnum != "" || mem.ModelRequested != "") {
				fam = inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
			}
			var pubKey ed25519.PublicKey
			if hasPub && len(pub.Signing) == ed25519.PublicKeySize {
				pubKey = append(ed25519.PublicKey(nil), pub.Signing...)
				pubsByID[actorID] = nex.Public{
					Signing:    slices.Clone(pub.Signing),
					Encryption: slices.Clone(pub.Encryption),
				}
			}
			isCoord := isRoot && mem.Role == RoleCoordinator

			if prev, exists := actorByID[actorID]; exists {
				// Merge fork metadata & pubkey if previously unseen without stripping existing fields.
				if len(prev.PubKey) == 0 && len(pubKey) == ed25519.PublicKeySize {
					prev.PubKey = pubKey
				}
				if prev.ModelFamily == "" && fam != "" {
					prev.ModelFamily = fam
				}
				if prev.ConvID == "" && mem.ConversationID != "" {
					prev.ConvID = strings.TrimSpace(mem.ConversationID)
				}
				if prev.ForkSourceConvID == "" && mem.ForkSourceConvID != "" {
					prev.ForkSourceConvID = strings.TrimSpace(mem.ForkSourceConvID)
				}
				if prev.ForkRootConvID == "" && mem.ForkRootConvID != "" {
					prev.ForkRootConvID = strings.TrimSpace(mem.ForkRootConvID)
				}
				if isCoord {
					prev.IsCoordinator = true
				}
				actorByID[actorID] = prev
			} else {
				actorOrder = append(actorOrder, actorID)
				actorByID[actorID] = nex.ActorIdentity{
					ID:               actorID,
					PubKey:           pubKey,
					ModelFamily:      fam,
					ConvID:           strings.TrimSpace(mem.ConversationID),
					ForkSourceConvID: strings.TrimSpace(mem.ForkSourceConvID),
					ForkRootConvID:   strings.TrimSpace(mem.ForkRootConvID),
					IsCoordinator:    isCoord,
				}
			}
		}

		for _, e := range CollectSubLeaseDelegatorEdges(snap, stageID) {
			k := e.ChildActorID + "|" + e.DelegatorActorID + "|" + e.StageID
			if !edgeSeen[k] {
				edgeSeen[k] = true
				allEdges = append(allEdges, e)
			}
		}
	}

	actors := make([]nex.ActorIdentity, 0, len(actorOrder))
	for _, id := range actorOrder {
		actors = append(actors, actorByID[id])
	}
	return actors, pubsByID, allEdges, nil
}
