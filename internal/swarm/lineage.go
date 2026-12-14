package swarm

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/lineage"
	"github.com/WillBeebe/nectere/internal/swarm/resources"
	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// DelegationGrantDomain domain-separates Ed25519 signatures on parent -> child DelegationGrants.
	DelegationGrantDomain = lineage.DelegationGrantDomain
	// ChildRollupDomain domain-separates Ed25519 signatures on ChildSwarmProofRollups.
	ChildRollupDomain = lineage.ChildRollupDomain

	childRollupWorkersEncodingGzipJSON    = lineage.ChildRollupWorkersEncodingGzipJSON
	maxDescendantWorkersV2Count           = lineage.MaxDescendantWorkersV2Count
	maxDescendantWorkersDecompressedBytes = lineage.MaxDescendantWorkersDecompressedBytes // 8 MiB anti-zip-bomb cap covering up to 65,536 64-hex pubkey IDs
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
	if !ls.aggregate.Hydrated() {
		return false
	}
	if ls.aggregate.CoordinatorConvID() == callerConvID {
		return true
	}
	if ls.aggregate.Lineage() != nil && slices.Contains(ls.aggregate.Lineage().LineageConvIDs, callerConvID) {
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
		if ls.aggregate.Hydrated() {
			for _, mem := range ls.aggregate.Members() {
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
			if ls.aggregate.Hydrated() {
				if cleanTask != "" {
					if _, ok := ls.aggregate.LookupTask(cleanTask); ok {
						matched = true
					} else if rawTask != "" {
						if _, ok := ls.aggregate.LookupTask(rawTask); ok {
							matched = true
						}
					}
				}
				if !matched && cleanGate != "" {
					if ls.aggregate.Accords().Has(cleanGate) {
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
						if ls.aggregate.Hydrated() {
							mem = ls.aggregate.Member(cm.MemberName)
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

// --- RecursionPolicy Defaults & Monotonic Narrowing ---

func defaultRecursionPolicy() RecursionPolicy { return lineage.DefaultRecursionPolicy() }

func clampRecursionPolicy(p RecursionPolicy) RecursionPolicy { return lineage.ClampRecursionPolicy(p) }

func effectiveRecursionPolicy(p *RecursionPolicy) RecursionPolicy {
	return lineage.EffectiveRecursionPolicy(p)
}

// narrowRecursionPolicy monotonically narrows requested against parent and hard
// ceilings (a child can never widen any recursion bound beyond its parent).
func narrowRecursionPolicy(parent, requested RecursionPolicy) RecursionPolicy {
	return lineage.NarrowRecursionPolicy(parent, requested)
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
	return lineage.DelegationGrantPreimage(g)
}

// DelegationGrantHash computes the deterministic SHA-256 commitment hash over a
// signed DelegationGrant (committed directly into child GoalSpec.ConstraintsHash).
func DelegationGrantHash(g DelegationGrant) string { return lineage.DelegationGrantHash(g) }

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
	return lineage.VerifyDelegationGrant(g, expectedParentPub, now)
}

// VerifyGrantChain verifies an ancestor grant chain terminating at leafGrant
// from depth 1..leaf.Depth, checking monotonic policy/envelope narrowing and
// unbroken delegate -> parent authority linkage.
func VerifyGrantChain(chain []DelegationGrant, leaf *DelegationGrant, rootPub *nex.Public, now time.Time) error {
	return verifyGrantChain(chain, leaf, rootPub, now)
}

func verifyGrantChain(chain []DelegationGrant, leaf *DelegationGrant, rootPub *nex.Public, now time.Time) error {
	return lineage.VerifyGrantChain(chain, leaf, rootPub, now)
}

// Resource state has one owner; this facade bridge retains only vault registry references.
type localActiveIndex = resources.HostActive

func newLocalActiveIndex() *localActiveIndex { return resources.NewHostActive() }
func isLocalActiveConvEligible(convID, transport string) bool {
	return resources.IsLocalActiveConvEligible(convID, transport)
}

type poolVerifierInfo = resources.PoolVerifierInfo
type SlotReservation = resources.SlotReservation
type rootTreeTracker struct {
	*resources.RootResources
	vaultMu    sync.RWMutex
	poolVaults map[string]*KeyVault
}

func newRootTreeTracker(rootID string, policy RecursionPolicy, budget TreeBudget, now time.Time) *rootTreeTracker {
	return &rootTreeTracker{RootResources: resources.NewRootResources(rootID, clampRecursionPolicy(policy), budget, now), poolVaults: make(map[string]*KeyVault)}
}
func (t *rootTreeTracker) reserveTreeMemberSlots(n int) (*SlotReservation, error) {
	if t == nil {
		return &SlotReservation{}, nil
	}
	return t.ReserveTreeMemberSlots(n)
}
func (t *rootTreeTracker) touchSubtreeActivity(id string, now time.Time) {
	if t != nil {
		t.TouchSubtreeActivity(id, now)
	}
}
func (t *rootTreeTracker) SetPoolVault(id string, kv *KeyVault, convID string) {
	if t == nil || id == "" {
		return
	}
	t.vaultMu.Lock()
	if kv != nil {
		t.poolVaults[id] = kv
	}
	t.vaultMu.Unlock()
	t.SetPoolCoordinator(id, convID)
}
func (t *rootTreeTracker) PoolVault(id string) *KeyVault {
	if t == nil || id == "" {
		return nil
	}
	t.vaultMu.RLock()
	defer t.vaultMu.RUnlock()
	return t.poolVaults[id]
}

type resourceUsageSource struct{ *UsageTracker }

func (s resourceUsageSource) TokenChangesSince(epoch uint64) ([]resources.TokenChange, uint64, bool) {
	changes, cur, ok := s.ChangesSince(epoch)
	out := make([]resources.TokenChange, len(changes))
	for i, ch := range changes {
		out[i] = resources.TokenChange{ConversationID: ch.convID, Total: ch.total}
	}
	return out, cur, ok
}
func resourceUsage(ut *UsageTracker) resources.TokenUsageSource {
	if ut == nil {
		return nil
	}
	return resourceUsageSource{ut}
}
func (t *rootTreeTracker) LiveUsedTokens(ut *UsageTracker) uint64 {
	if t == nil {
		return 0
	}
	return t.RootResources.LiveUsedTokens(resourceUsage(ut))
}
func (t *rootTreeTracker) SyncUsageTokens(ut *UsageTracker) (uint64, uint64, bool, bool) {
	if t == nil {
		return 0, 0, false, false
	}
	return t.RootResources.SyncUsageTokens(resourceUsage(ut))
}
func (t *rootTreeTracker) IsBudgetExceeded(id string, ut *UsageTracker) (bool, string) {
	if t == nil {
		return false, ""
	}
	return t.RootResources.IsBudgetExceeded(id, resourceUsage(ut))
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

func (t *rootTreeTracker) RecordWeightedUnit(id, tier string) {
	if t != nil {
		t.RecordWeightedUnits(id, CostTierWeight(tier))
	}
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
	if mem := ls.aggregate.Member(memberName); mem != nil && mem.Inherited && ls.verifierPoolVault != nil {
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

// --- AIMD Per-Task Slot Accounting (Leaf-Locked) ---

func (m *Manager) markAIMDTaskSlot429(swarmID, taskName string, generation uint64) {
	if m != nil {
		m.taskResources.Mark429(swarmID, taskName, generation)
	}
}
func (m *Manager) releaseAIMDTaskSlot(swarmID, taskName string, generation uint64, was429 bool) {
	if m != nil {
		m.taskResources.ReleaseQuota(swarmID, taskName, generation, was429)
	}
}
func (m *Manager) releaseSwarmAIMDSlots(swarmID string) {
	if m == nil || swarmID == "" {
		return
	}
	m.taskResources.ReleaseSwarm(swarmID)
	prefix := swarmID + ":"
	m.remoteSlotsMu.Lock()
	for key := range m.remoteTaskSlots {
		if strings.HasPrefix(key, prefix) {
			delete(m.remoteTaskSlots, key)
		}
	}
	m.remoteSlotsMu.Unlock()
}

func (m *Manager) recordRemotePeerTaskSlot(swarmID, taskName, peer string) {
	if m == nil || swarmID == "" || taskName == "" {
		return
	}
	cleanPeer := strings.TrimSpace(peer)
	if cleanPeer == "" {
		return
	}
	m.remoteSlotsMu.Lock()
	if m.remoteTaskSlots == nil {
		m.remoteTaskSlots = make(map[string]string)
	}
	m.remoteTaskSlots[swarmID+":"+taskName] = cleanPeer
	m.remoteSlotsMu.Unlock()
}

func (m *Manager) releaseRemotePeerTaskSlot(swarmID, taskName string) {
	if m == nil || swarmID == "" || taskName == "" {
		return
	}
	key := swarmID + ":" + taskName
	m.remoteSlotsMu.Lock()
	delete(m.remoteTaskSlots, key)
	m.remoteSlotsMu.Unlock()
}

// RemoteActiveTaskCount returns the count of active leased tasks running on remote Comlink peers
// (filtered to peer when non-empty), tracked separately from local-host AIMD quotaCtrl slots.
func (m *Manager) RemoteActiveTaskCount(peer string) int {
	if m == nil {
		return 0
	}
	cleanPeer := strings.TrimSpace(peer)
	m.remoteSlotsMu.Lock()
	defer m.remoteSlotsMu.Unlock()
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
