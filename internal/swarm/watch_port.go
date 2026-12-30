package swarm

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
	"github.com/WillBeebe/nexum/v3/nex"
)

var (
	// ErrWatchSwarmNotFound indicates the requested swarm does not exist or has been evicted.
	ErrWatchSwarmNotFound = errors.New("watch swarm not found")
	// ErrWatchObligationNotFound indicates the requested obligation_id does not exist in the target swarm.
	ErrWatchObligationNotFound = errors.New("watch obligation not found")
	// ErrWatchConflict indicates stale generation/epoch, non-eligible obligation, or conflicting state.
	ErrWatchConflict = errors.New("watch obligation state conflict")
	// ErrWatchForgedLineage indicates parent lineage verification failed cryptographic checks.
	ErrWatchForgedLineage = errors.New("watch forged or unverified parent lineage")
	// ErrWatchForbidden indicates an authorization, SoD, or policy denial.
	ErrWatchForbidden = errors.New("watch operation forbidden")
	// ErrWatchInvalidInput indicates malformed or out-of-enum Watch & Repair input.
	ErrWatchInvalidInput = errors.New("watch invalid input")
	// ErrWatchProbeUnavailable indicates the underlying silent review probe failed to complete cleanly.
	ErrWatchProbeUnavailable = errors.New("probe unavailable")
)

const (
	watchObligationDomain = "nectere/watch/obligation/v1"

	WatchClassReviewSlot  = "review"
	WatchClassReadyTask   = "dispatch"
	WatchClassRemoteLease = "remote_lease"
	WatchClassAccordVoter = "accord"
	WatchClassBridge      = "bridge"

	WatchEscalationDispatchUnmatchable       = "dispatch_unmatchable"
	WatchEscalationDispatchPaused            = "dispatch_paused"
	WatchEscalationRemoteLeaseOrphaned       = "remote_lease_orphaned"
	WatchEscalationHeldFrontierIdle          = "held_frontier_idle"
	WatchEscalationLocalLeaseUnstarted       = "local_lease_unstarted"
	WatchEscalationReviewStalled             = "review_stalled"
	WatchEscalationBridgeUnavailable         = "bridge_unavailable"
	WatchEscalationBridgeZeroOnlinePeers     = "bridge_zero_online_peers"
	WatchEscalationBridgeReconnectExhausted  = "bridge_reconnect_exhausted"
	WatchEscalationAccordVoterIncapable      = "accord_voter_incapable"
	WatchEscalationAccordQuorumStalled       = "accord_quorum_stalled"
	WatchEscalationUnresolvedAttentionStall  = "unresolved_attention_stall"
	WatchEscalationDeadLetterStall           = "dead_letter_stall"
	WatchEscalationCoordinatorZeroProgress   = "coordinator_zero_progress"
	WatchEscalationDeadlineExceeded          = "deadline_exceeded"
	WatchEscalationConfirmedTerminalLoss     = "confirmed_terminal_loss"
	WatchEscalationConfirmedExplicitRelease  = "confirmed_explicit_release"
	WatchEscalationConfirmedAuthorizedRevoke = "confirmed_authorized_revocation"
	WatchEscalationOrphanLease               = "orphan_lease"
	WatchEscalationSafetyHold                = "safety_hold"
	WatchEscalationDissentHeld               = "dissent_held"
	WatchEscalationIncidentOpened            = "incident_opened"
	WatchEscalationClockRegression           = "clock_regression"
	WatchEscalationProofInvalid              = "proof_invalid"
	WatchEscalationProofMissing              = "proof_missing"
	WatchEscalationPreconditionRequired      = "precondition_required"
	WatchEscalationCapabilityMissing         = "capability_missing"
	WatchEscalationRejected                  = "rejected"
	WatchEscalationDispatchUnknown           = "dispatch_unknown"
	WatchEscalationSupervisorEscalated       = "supervisor_escalated"
)

// WatchVerifiedLineageEdge represents a cryptographically verified ChildSwarmSprouted
// parent-to-child delegation relationship without leaking task or member names.
type WatchVerifiedLineageEdge struct {
	RootSwarmID         string `json:"root_swarm_id,omitempty"`
	ParentSwarmID       string `json:"parent_swarm_id"`
	ChildSwarmID        string `json:"child_swarm_id"`
	Depth               int    `json:"depth"`
	DelegationGrantHash string `json:"delegation_grant_hash"`
}

// WatchSwarmSummary is a redacted view of an active swarm for GET /api/watch/swarms.
type WatchSwarmSummary struct {
	SwarmID       string                    `json:"swarm_id"`
	Status        string                    `json:"status"`
	Paused        bool                      `json:"paused"`
	Depth         int                       `json:"depth"`
	RootSwarmID   string                    `json:"root_swarm_id,omitempty"`
	ParentSwarmID string                    `json:"parent_swarm_id,omitempty"`
	ChildSwarmIDs []string                  `json:"child_swarm_ids,omitempty"`
	Lineage       *WatchVerifiedLineageEdge `json:"lineage,omitempty"`
}

// WatchSwarmsSnapshot is returned by Manager.WatchSwarms.
type WatchSwarmsSnapshot struct {
	Swarms       []WatchSwarmSummary        `json:"swarms"`
	LineageEdges []WatchVerifiedLineageEdge `json:"lineage_edges,omitempty"`
}

// WatchBridgeStatus summarizes Comlink bridge state with zero raw error strings or URLs.
type WatchBridgeStatus struct {
	Configured bool   `json:"configured"`
	State      string `json:"state"`
	Attempt    int    `json:"attempt,omitempty"`
	HasError   bool   `json:"has_error,omitempty"`
}

// WatchObligation is a strictly redacted obligation entry with a 64-lowercase-hex ID.
type WatchObligation struct {
	ObligationID         string         `json:"obligation_id"`
	Class                string         `json:"class"`
	Generation           uint64         `json:"generation"`
	Epoch                uint64         `json:"epoch"`
	State                string         `json:"state"`
	Transport            string         `json:"transport,omitempty"`
	ReasonCode           string         `json:"reason_code,omitempty"`
	Pinned               bool           `json:"pinned,omitempty"`
	ConfirmedLoss        bool           `json:"confirmed_loss,omitempty"`
	SafetyHold           bool           `json:"safety_hold,omitempty"`
	Orphaned             bool           `json:"orphaned,omitempty"`
	ProbeEligible        bool           `json:"probe_eligible,omitempty"`
	TagMismatch          bool           `json:"tag_mismatch,omitempty"`
	AccordCapable        *bool          `json:"accord_capable,omitempty"`
	EligibleWorkers      int            `json:"eligible_workers"`
	RejectedReasonCounts map[string]int `json:"rejected_reason_counts,omitempty"`
	LeaseActive          bool           `json:"lease_active,omitempty"`
	MemberWorking        bool           `json:"member_working,omitempty"`
	LeasedAtUnix         int64          `json:"leased_at_unix,omitempty"`
	HeldReady            bool           `json:"held_ready,omitempty"`
}

// WatchObligationsSnapshot is returned by Manager.WatchObligations.
type WatchObligationsSnapshot struct {
	SwarmID        string            `json:"swarm_id"`
	Status         string            `json:"status"`
	Paused         bool              `json:"paused"`
	HeldReadyCount int               `json:"held_ready_count,omitempty"`
	Bridge         WatchBridgeStatus `json:"bridge"`
	Obligations    []WatchObligation `json:"obligations"`
}

// WatchEscalateMeta carries optional redacted WatchPort escalation metadata.
type WatchEscalateMeta struct {
	ObligationID string
	Watcher      string
	Generation   *uint64
	Epoch        *uint64
	Attempt      *uint64
}

// IsValidWatchWatcher reports whether watcher is empty or in the closed Eventum allowlist.
func IsValidWatchWatcher(watcher string) bool {
	switch watcher {
	case "", "reviewwatch", "dispatchwatch", "accordwatch", "treewatch", "bridgewatch", "supervisor":
		return true
	default:
		return false
	}
}

// WatchProbeResult is the redacted result of Manager.ProbeWatchObligation.
type WatchProbeResult struct {
	EffectKey    string `json:"effect_key,omitempty"`
	SwarmID      string `json:"swarm_id"`
	ObligationID string `json:"obligation_id"`
	Generation   uint64 `json:"generation"`
	Epoch        uint64 `json:"epoch"`
	Action       string `json:"action"`
	OrphanLease  bool   `json:"orphan_lease,omitempty"`
	QuotaResetAt string `json:"quota_reset_at,omitempty"`
}

// WatchEscalateResult is the redacted result of Manager.EscalateWatchAttention.
type WatchEscalateResult struct {
	EffectKey           string `json:"effect_key,omitempty"`
	SwarmID             string `json:"swarm_id"`
	ParentSwarmID       string `json:"parent_swarm_id,omitempty"`
	ReasonCode          string `json:"reason_code"`
	AttentionID         string `json:"attention_id"`
	CoordinatorWoken    bool   `json:"coordinator_woken"`
	ParentNotified      bool   `json:"parent_notified,omitempty"`
	VerifiedParentDepth int    `json:"verified_parent_depth,omitempty"`
}

// IsLowerHex64 reports whether s is a 64-character lowercase hexadecimal digest/token.
func IsLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// WatchObligationID derives a deterministic, 64-lowercase-hex redacted identifier
// binding class, swarmID, and internal target key without exposing names.
func WatchObligationID(class, swarmID, targetKey string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(watchObligationDomain))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(class))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(swarmID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(targetKey))
	return hex.EncodeToString(h.Sum(nil))
}

func (m *Manager) verifyDirectSignedChildLineage(parentSwarmID, childSwarmID string) (WatchVerifiedLineageEdge, bool) {
	if m == nil || parentSwarmID == "" || childSwarmID == "" || parentSwarmID == childSwarmID {
		return WatchVerifiedLineageEdge{}, false
	}
	parentLS, err := m.getLiveShallow(parentSwarmID)
	if err != nil {
		return WatchVerifiedLineageEdge{}, false
	}
	childLS, err := m.getLiveShallow(childSwarmID)
	if err != nil {
		return WatchVerifiedLineageEdge{}, false
	}
	if err := m.ensureVaultAndArtifacts(parentLS); err != nil {
		return WatchVerifiedLineageEdge{}, false
	}
	if err := m.ensureVaultAndArtifacts(childLS); err != nil {
		return WatchVerifiedLineageEdge{}, false
	}

	parentPub, ok, err := parentLS.vault.PublicKey(RoleCoordinator)
	if err != nil || !ok {
		return WatchVerifiedLineageEdge{}, false
	}

	if err := m.rlockHydrated(childLS); err != nil {
		return WatchVerifiedLineageEdge{}, false
	}
	cSnap := childLS.snapshotLocked()
	childLS.mu.RUnlock()

	if cSnap == nil || cSnap.Lineage == nil || cSnap.Lineage.DelegationGrant == nil {
		return WatchVerifiedLineageEdge{}, false
	}
	grant := cSnap.Lineage.DelegationGrant
	if grant.ParentSwarmID != parentSwarmID || grant.ChildSwarmID != childSwarmID || strings.TrimSpace(grant.ParentTaskID) == "" {
		return WatchVerifiedLineageEdge{}, false
	}
	if cSnap.Lineage.ParentSwarmID != "" && cSnap.Lineage.ParentSwarmID != parentSwarmID {
		return WatchVerifiedLineageEdge{}, false
	}
	grantHash := DelegationGrantHash(*grant)
	if cSnap.Lineage.DelegationGrantHash == "" || cSnap.Lineage.DelegationGrantHash != grantHash {
		return WatchVerifiedLineageEdge{}, false
	}

	rootPub := &parentPub
	if grant.RootSwarmID != "" && grant.RootSwarmID != parentSwarmID {
		rootLS, rErr := m.getLiveShallow(grant.RootSwarmID)
		if rErr != nil || m.ensureVaultAndArtifacts(rootLS) != nil {
			return WatchVerifiedLineageEdge{}, false
		}
		rp, rOK, rpErr := rootLS.vault.PublicKey(RoleCoordinator)
		if rpErr != nil || !rOK {
			return WatchVerifiedLineageEdge{}, false
		}
		rootPub = &rp
	}
	if err := VerifyDelegationGrant(grant, &parentPub, time.Time{}); err != nil {
		return WatchVerifiedLineageEdge{}, false
	}
	if err := VerifyGrantChain(cSnap.Lineage.GrantChain, grant, rootPub, time.Time{}); err != nil {
		return WatchVerifiedLineageEdge{}, false
	}

	if cSnap.NexumGoalID != "" {
		stores, _, releaseStores, aErr := childLS.residency.Acquire()
		if aErr != nil {
			return WatchVerifiedLineageEdge{}, false
		}
		plan, pErr := stores.Goals.View(cSnap.NexumGoalID)
		releaseStores()
		if pErr != nil || plan.Spec.ConstraintsHash != grantHash {
			return WatchVerifiedLineageEdge{}, false
		}
	}

	// Verify parent aggregate task attachment AND signed/recorded ChildSwarmSprouted commitment.
	if err := m.lockHydrated(parentLS); err != nil {
		return WatchVerifiedLineageEdge{}, false
	}
	var parentTaskName string
	var attachedChild bool
	for _, tn := range parentLS.aggregate.TaskOrder() {
		tk := parentLS.aggregate.Task(tn)
		if tk == nil || tk.TaskID != grant.ParentTaskID {
			continue
		}
		if slices.Contains(tk.ChildSwarmIDs, childSwarmID) {
			parentTaskName = tk.Name
			attachedChild = true
		}
		break
	}
	var sproutedVerified bool
	if attachedChild && parentTaskName != "" {
		board, bErr := parentLS.ensureStateStoreLocked().QueryBoard(BoardPageQuery{
			TaskName: parentTaskName,
			Action:   "child_swarm_sprouted",
			Limit:    500,
		})
		if bErr == nil {
			wantHashPrefix := shortStr(grantHash, 16)
			for _, be := range board {
				if be.Kind == BoardKindCommitment &&
					be.Action == "child_swarm_sprouted" &&
					be.Meta["child_swarm_id"] == childSwarmID &&
					be.Meta["delegation_grant_hash"] == wantHashPrefix &&
					(cSnap.NexumGoalID == "" || be.Head == "" || be.Head == cSnap.NexumGoalID) {
					sproutedVerified = true
					break
				}
			}
		}
	}
	parentLS.mu.Unlock()
	if !attachedChild || !sproutedVerified {
		return WatchVerifiedLineageEdge{}, false
	}

	return WatchVerifiedLineageEdge{
		RootSwarmID:         grant.RootSwarmID,
		ParentSwarmID:       parentSwarmID,
		ChildSwarmID:        childSwarmID,
		Depth:               grant.Depth,
		DelegationGrantHash: grantHash,
	}, true
}

// VerifySignedAncestorLineage cryptographically verifies that descendantSwarmID
// descends from ancestorSwarmID via an unbroken chain of verified ChildSwarmSprouted
// DelegationGrants. Metadata-only ParentSwarmID/ChildSwarmIDs links fail closed.
func (m *Manager) VerifySignedAncestorLineage(ancestorSwarmID, descendantSwarmID string) (WatchVerifiedLineageEdge, bool) {
	if m == nil || ancestorSwarmID == "" || descendantSwarmID == "" || ancestorSwarmID == descendantSwarmID {
		return WatchVerifiedLineageEdge{}, false
	}
	cur := descendantSwarmID
	visited := make(map[string]bool, 8)
	var leafEdge WatchVerifiedLineageEdge
	for hop := 0; hop < 16; hop++ {
		if visited[cur] {
			return WatchVerifiedLineageEdge{}, false
		}
		visited[cur] = true
		ls, err := m.getLiveShallow(cur)
		if err != nil {
			return WatchVerifiedLineageEdge{}, false
		}
		if err := m.rlockHydrated(ls); err != nil {
			return WatchVerifiedLineageEdge{}, false
		}
		lin := ls.aggregate.Lineage()
		ls.mu.RUnlock()
		if lin == nil || lin.DelegationGrant == nil || lin.DelegationGrant.ParentSwarmID == "" {
			return WatchVerifiedLineageEdge{}, false
		}
		parentID := lin.DelegationGrant.ParentSwarmID
		edge, ok := m.verifyDirectSignedChildLineage(parentID, cur)
		if !ok {
			return WatchVerifiedLineageEdge{}, false
		}
		if hop == 0 {
			leafEdge = edge
		}
		if parentID == ancestorSwarmID {
			return leafEdge, true
		}
		cur = parentID
	}
	return WatchVerifiedLineageEdge{}, false
}

// WatchSwarms returns redacted active swarm IDs plus cryptographically verified
// ChildSwarmSprouted lineage only. Unverified/forged parent/child metadata is omitted.
func (m *Manager) WatchSwarms(ctx context.Context) (WatchSwarmsSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return WatchSwarmsSnapshot{}, ctx.Err()
	}
	snaps := m.ListActiveSwarms()
	activeByID := make(map[string]*SwarmSnapshot, len(snaps))
	activeIDs := make([]string, 0, len(snaps))
	for _, snap := range snaps {
		if snap == nil || snap.Status != SwarmStatusActive || snap.SwarmID == "" {
			continue
		}
		activeByID[snap.SwarmID] = snap
		activeIDs = append(activeIDs, snap.SwarmID)
	}
	sort.Strings(activeIDs)

	verifiedParent := make(map[string]WatchVerifiedLineageEdge)
	verifiedChildren := make(map[string][]string)
	var edges []WatchVerifiedLineageEdge

	for _, cid := range activeIDs {
		snap := activeByID[cid]
		if snap.Lineage == nil || snap.Lineage.DelegationGrant == nil {
			continue
		}
		pid := snap.Lineage.DelegationGrant.ParentSwarmID
		if pid == "" {
			continue
		}
		edge, ok := m.verifyDirectSignedChildLineage(pid, cid)
		if !ok {
			continue
		}
		verifiedParent[cid] = edge
		edges = append(edges, edge)
		if activeByID[pid] != nil {
			verifiedChildren[pid] = append(verifiedChildren[pid], cid)
		}
	}

	out := WatchSwarmsSnapshot{
		Swarms:       make([]WatchSwarmSummary, 0, len(activeIDs)),
		LineageEdges: edges,
	}
	for _, id := range activeIDs {
		snap := activeByID[id]
		item := WatchSwarmSummary{
			SwarmID:       id,
			Status:        SwarmStatusActive,
			Paused:        snap.Paused,
			Depth:         0,
			ChildSwarmIDs: verifiedChildren[id],
		}
		sort.Strings(item.ChildSwarmIDs)
		if edge, ok := verifiedParent[id]; ok {
			eCopy := edge
			item.Lineage = &eCopy
			item.ParentSwarmID = edge.ParentSwarmID
			item.RootSwarmID = edge.RootSwarmID
			item.Depth = edge.Depth
		}
		out.Swarms = append(out.Swarms, item)
	}
	return out, nil
}

func sanitizeBridgeStateEnum(configured bool, raw string) string {
	if !configured {
		return "unconfigured"
	}
	low := strings.ToLower(strings.TrimSpace(raw))
	switch low {
	case "connected", "online", "ready", "active":
		return "connected"
	case "connecting", "reconnecting":
		return "reconnecting"
	case "unavailable", "disconnected", "offline", "closed", "error", "failed":
		return "unavailable"
	case "idle":
		return "idle"
	default:
		return "unknown"
	}
}

// SanitizeWatchBridgeState maps a FederationLifecycleStatus state string into a
// closed allowlist of safe enum values, preventing arbitrary raw text leakage.
func SanitizeWatchBridgeState(configured bool, raw string) string {
	return sanitizeBridgeStateEnum(configured, raw)
}

func (m *Manager) watchBridgeSummary(bridgeOverride *FederationLifecycleStatus) WatchBridgeStatus {
	if bridgeOverride != nil {
		return WatchBridgeStatus{
			Configured: bridgeOverride.Configured,
			State:      sanitizeBridgeStateEnum(bridgeOverride.Configured, bridgeOverride.State),
			Attempt:    bridgeOverride.Attempt,
			HasError:   strings.TrimSpace(bridgeOverride.LastError) != "",
		}
	}
	if m != nil {
		if disp := m.getFederationDispatcher(); disp != nil {
			if st, ok := disp.(FederationBridgeStatus); ok {
				info := st.FederationStatus()
				stStr := "connected"
				if !info.Configured {
					stStr = "unconfigured"
				}
				return WatchBridgeStatus{
					Configured: info.Configured,
					State:      stStr,
				}
			}
		}
	}
	return WatchBridgeStatus{
		Configured: false,
		State:      "unconfigured",
	}
}

func classifyWatchTransport(mem *MemberRecord) string {
	if mem == nil {
		return "unknown"
	}
	switch {
	case mem.Transport == TransportExec:
		return TransportExec
	case mem.Transport == TransportComlink || isComlinkMember(mem) || isComlinkConvID(mem.ConversationID):
		return TransportComlink
	case mem.ConversationID != "":
		return TransportLocal
	default:
		return "unknown"
	}
}

func validateWatchProbeSoDLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord) bool {
	if ls == nil || rec == nil || mem == nil {
		return false
	}
	if mem.Role != RoleVerifier || len(mem.Permissions) > 0 {
		return false
	}
	for _, rawTag := range mem.CapabilityTags {
		low := strings.ToLower(strings.TrimSpace(rawTag))
		if strings.HasPrefix(low, capabilityTagSoDPrefix) && low != capabilityTagSoDPrefix+ActorClassReviewer {
			return false
		}
	}
	if err := reviewpolicy.ValidateAssignment(rec, mem.Name); err != nil {
		return false
	}
	if rec.Assignee != "" && (mem.Name == rec.Assignee || normalizeMemberName(rec.Assignee) == mem.Name) {
		return false
	}
	var assigneePubID string
	disjoint := true
	if rec.Assignee != "" {
		if assigneeMem := ls.aggregate.Member(rec.Assignee); assigneeMem != nil {
			assigneePubID = assigneeMem.PublicID
			if (assigneeMem.PublicID != "" && assigneeMem.PublicID == mem.PublicID) ||
				(assigneeMem.ConversationID != "" && assigneeMem.ConversationID == mem.ConversationID) ||
				!ls.isCrossTreeWitnessDisjointLocked(mem.Name, mem.PublicID, mem.ConversationID, assigneeMem) {
				disjoint = false
			}
		}
	}
	if coordMem := ls.aggregate.Member(RoleCoordinator); coordMem != nil {
		if (coordMem.PublicID != "" && coordMem.PublicID == mem.PublicID) ||
			(coordMem.ConversationID != "" && coordMem.ConversationID == mem.ConversationID) {
			disjoint = false
		}
	}
	if err := reviewpolicy.ValidateIdentity(rec.Name, mem.Name, reviewpolicy.IdentityFacts{
		Role:              mem.Role,
		RestrictedRole:    mem.Role != RoleVerifier,
		CrossTreeDisjoint: disjoint,
	}); err != nil {
		return false
	}
	if rec.ReviewSlotState != nil {
		if err := ls.checkLatentOversightLocked(rec.ReviewSlotState.StageID, mem.PublicID, mem.Role, assigneePubID); err != nil {
			return false
		}
	}
	return true
}

func (m *Manager) watchTaskWorkerEligibilityLocked(
	ls *liveSwarm,
	tk *TaskRecord,
	mem *MemberRecord,
	taskRequiresExec bool,
	pathEnvelope []string,
	allLiveWorkerPrefixes []string,
	stealEnabled bool,
	now time.Time,
) string {
	if mem == nil || mem.Role == RoleCoordinator || !IsDispatchableWorkerRole(mem.Role) {
		return "role_mismatch"
	}
	if slices.Contains(tk.RequiredWitnesses, mem.Name) {
		return "role_mismatch"
	}
	if taskRequiresExec && mem.Transport != TransportExec {
		return "role_mismatch"
	}
	if !taskRequiresExec && mem.Transport == TransportExec {
		return "role_mismatch"
	}
	ownPfx := sanitizeName(mem.TaskPrefix)
	if ownPfx != "" && !strings.HasPrefix(tk.Name, ownPfx) {
		if !(stealEnabled && m.isPrefixTaskStealableLocked(ls, tk, now)) {
			return "prefix_mismatch"
		}
	} else if ownPfx == "" && stealEnabled && len(allLiveWorkerPrefixes) > 0 {
		hasDedicated := false
		for _, pfx := range allLiveWorkerPrefixes {
			if strings.HasPrefix(tk.Name, pfx) {
				hasDedicated = true
				break
			}
		}
		if hasDedicated && !m.isPrefixTaskStealableLocked(ls, tk, now) {
			return "prefix_mismatch"
		}
	}
	if reqAgent := normalizeAgentArchetype(tk.RequiredAgent); reqAgent != "" {
		if normalizeAgentArchetype(mem.Agent) != reqAgent {
			return "agent_mismatch"
		}
	}
	if len(tk.CapabilityTags) > 0 && !memberMatchesTaskSpecialty(mem, tk) {
		return "tag_mismatch"
	}
	if m.checkObligationLocked(ls, mem, tk) != nil || guideTaskClaimError(mem, tk) != nil {
		return "capability_mismatch"
	}
	if normTier := NormalizeCostTier(tk.CostTier); normTier != "" {
		reqRank := CostTierRank(normTier)
		haveRank := memberCostRank(mem)
		if reqRank > 0 && haveRank > 0 && haveRank < reqRank && isMemberHardPinnedFromTaper(mem) {
			return "pin_protected"
		}
	}
	if memberUsesLocalAIMDQuota(mem) {
		frozen := (m.bucketCtrl != nil && mem.BucketID != "" && m.bucketCtrl.IsBucketFrozen(mem.BucketID)) ||
			(m.quotaCtrl != nil && normalizeQuotaFamily(mem.ModelFamily) != "" && m.quotaCtrl.IsFrozen(mem.ModelFamily))
		if frozen && isMemberHardPinnedFromTaper(mem) {
			return "quota_blocked"
		}
	}
	if isLocalActiveConvEligible(mem.ConversationID, mem.Transport) && m.localActive != nil {
		if maxLoc := m.maxLocalActiveLimit(); maxLoc > 0 && m.localActive.Count() >= maxLoc {
			return "quota_blocked"
		}
	}
	wsMode := nonEmpty(mem.WorkspaceMode, WorkspaceInherit)
	if _, _, pErr := ValidateTaskPathsAgainstEnvelope(
		tk.Name, tk.OwnedPaths, tk.ReadPaths, tk.ReadOnly, ls.depth, pathEnvelope, wsMode, true,
	); pErr != nil {
		return "path_conflict"
	}
	if m.findOwnedPathConflictForMemberLocked(ls, tk, mem, wsMode) != nil {
		return "path_conflict"
	}
	return ""
}

// WatchObligations returns strictly redacted obligations for swarmID covering reviews,
// ready task eligibility (including tag mismatch), remote leases, Accord capability,
// and bridge state. Zero free text, task names, reviewer names, prompts, paths,
// artifacts, or raw error strings are exposed.
func (m *Manager) WatchObligations(
	ctx context.Context,
	swarmID string,
	bridgeOverride *FederationLifecycleStatus,
) (WatchObligationsSnapshot, error) {
	if ctx != nil && ctx.Err() != nil {
		return WatchObligationsSnapshot{}, ctx.Err()
	}
	if m == nil {
		return WatchObligationsSnapshot{}, ErrWatchSwarmNotFound
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return WatchObligationsSnapshot{}, fmt.Errorf("%w: %s", ErrWatchSwarmNotFound, swarmID)
	}
	if err := m.rlockHydrated(ls); err != nil {
		return WatchObligationsSnapshot{}, fmt.Errorf("%w: %s", ErrWatchSwarmNotFound, swarmID)
	}
	defer ls.mu.RUnlock()

	now := m.nowForLineage().UTC()
	status := ls.aggregate.Status()
	paused := ls.aggregate.Paused()
	swarmActive := ls.active.Load() && status == SwarmStatusActive
	bridge := m.watchBridgeSummary(bridgeOverride)

	// Collect idle dispatchable workers & busy worker set for ready task eligibility checks.
	busyWorkers := make(map[string]bool)
	for _, tn := range ls.aggregate.TaskOrder() {
		if tk := ls.aggregate.Task(tn); tk != nil && tk.Status == TaskStatusActive && tk.Assignee != "" {
			busyWorkers[tk.Assignee] = true
		}
	}
	var allLiveWorkerPrefixes []string
	var idleWorkers []*MemberRecord
	var liveWorkers []*MemberRecord
	membersMap := ls.aggregate.Members()
	memberNames := make([]string, 0, len(membersMap))
	for name := range membersMap {
		memberNames = append(memberNames, name)
	}
	sort.Strings(memberNames)
	for _, name := range memberNames {
		mem := membersMap[name]
		if mem == nil || mem.State == MemberStateKilled || mem.State == MemberStateMCPDetached {
			continue
		}
		if IsDispatchableWorkerRole(mem.Role) && mem.TaskPrefix != "" && !slices.Contains(allLiveWorkerPrefixes, mem.TaskPrefix) {
			allLiveWorkerPrefixes = append(allLiveWorkerPrefixes, mem.TaskPrefix)
		}
		if mem.Role == RoleCoordinator || !IsDispatchableWorkerRole(mem.Role) {
			continue
		}
		liveWorkers = append(liveWorkers, mem)
		if mem.State == MemberStateWaiting && !busyWorkers[name] && !mem.HasLeasedTask {
			idleWorkers = append(idleWorkers, mem)
		}
	}
	var pathEnvelope []string
	if lin := ls.aggregate.Lineage(); lin != nil {
		pathEnvelope = lin.PathEnvelope
	}
	stealEnabled := ls.aggregate.AllowPrefixStealAfterSec() > 0

	obligations := make([]WatchObligation, 0, 16)
	heldReadyCount := 0

	for _, tn := range ls.aggregate.TaskOrder() {
		tk := ls.aggregate.Task(tn)
		if tk == nil {
			continue
		}
		gen := max(uint64(1), tk.Generation)

		// 1. Redacted review slot obligations.
		if tk.ReviewSlotState != nil {
			settled := isTerminalTaskStatus(tk.Status) || tk.ReviewSlotState.SettlementDigest != "" || tk.ReviewSlotSettlementDigest != ""
			for _, sl := range tk.ReviewSlotState.Slots {
				mem := ls.aggregate.Member(sl.CurrentMember)
				hasVerdict := slices.ContainsFunc(tk.ReviewSlotState.CountedVerdicts, func(v model.ReviewSlotVerdictRef) bool {
					return v.SlotID == sl.SlotID
				})
				var confirmedLoss bool
				if m.reviewPort != nil {
					_, confirmedLoss = m.reviewPort.lookupLoss(swarmID, tk.Name, sl.SlotID, sl.CurrentEpoch)
				}
				orphaned := mem == nil || mem.State == MemberStateKilled || mem.State == MemberStateMCPDetached || confirmedLoss
				sodOK := mem != nil && validateWatchProbeSoDLocked(ls, tk, mem)

				state := "pending"
				reasonCode := ""
				switch {
				case settled:
					state = "settled"
				case tk.ReviewSlotState.SafetyHold:
					state = "dissent_held"
					reasonCode = "safety_hold"
				case hasVerdict:
					state = "filled"
				case confirmedLoss:
					state = "confirmed_loss"
					reasonCode = "confirmed_terminal_loss"
				case orphaned:
					state = "orphaned"
					reasonCode = "orphan_lease"
				case tk.Status == TaskStatusReported || tk.Status == TaskStatusReviewed:
					state = "pending"
					if mem != nil && isRemoteSwarmMember(mem) && m != nil && m.dynamicModel != nil {
						if pSnap, pOK := m.dynamicModel.latestFreshRemoteProgressForTaskLocked(ls, swarmID, sl.CurrentMember, tk.Name, gen); pOK && remoteProgressRunnableForTaper(pSnap) {
							state = "running"
						}
					}
				}

				probeEligible := swarmActive && !paused && !settled && !hasVerdict && !tk.ReviewSlotState.SafetyHold &&
					state != "running" && sodOK && (tk.Status == TaskStatusReported || tk.Status == TaskStatusReviewed) &&
					(sl.CurrentMember != "" || orphaned)

				obligations = append(obligations, WatchObligation{
					ObligationID:  WatchObligationID(WatchClassReviewSlot, swarmID, tk.Name+"\x00"+sl.SlotID),
					Class:         WatchClassReviewSlot,
					Generation:    gen,
					Epoch:         sl.CurrentEpoch,
					State:         state,
					Transport:     classifyWatchTransport(mem),
					ReasonCode:    reasonCode,
					Pinned:        sl.PinnedPrincipalID != "" || sl.GuidedPin,
					ConfirmedLoss: confirmedLoss,
					SafetyHold:    tk.ReviewSlotState.SafetyHold,
					Orphaned:      orphaned,
					ProbeEligible: probeEligible,
				})

				if mem != nil && isRemoteSwarmMember(mem) && !settled {
					rState := "active"
					rReason := "remote_lease_active"
					if orphaned {
						rState = "orphaned"
						rReason = "orphan_lease"
					}
					obligations = append(obligations, WatchObligation{
						ObligationID:  WatchObligationID(WatchClassRemoteLease, swarmID, "review\x00"+tk.Name+"\x00"+sl.SlotID),
						Class:         WatchClassRemoteLease,
						Generation:    gen,
						Epoch:         sl.CurrentEpoch,
						State:         rState,
						Transport:     classifyWatchTransport(mem),
						ReasonCode:    rReason,
						Pinned:        sl.PinnedPrincipalID != "" || sl.GuidedPin,
						ConfirmedLoss: confirmedLoss,
						Orphaned:      orphaned,
						ProbeEligible: probeEligible,
					})
				}
			}
		}

		// 2. Active task lease obligations (remote Comlink & local unstarted/active).
		if (tk.Status == TaskStatusActive || tk.Status == TaskStatusReported || tk.Status == TaskStatusReviewed) && tk.Assignee != "" {
			mem := ls.aggregate.Member(tk.Assignee)
			if mem != nil && isRemoteSwarmMember(mem) {
				orphaned := mem.State == MemberStateKilled || mem.State == MemberStateMCPDetached
				rState := "active"
				rReason := "remote_lease_active"
				if orphaned {
					rState = "orphaned"
					rReason = "orphan_lease"
				}
				obligations = append(obligations, WatchObligation{
					ObligationID: WatchObligationID(WatchClassRemoteLease, swarmID, "task\x00"+tk.Name),
					Class:        WatchClassRemoteLease,
					Generation:   gen,
					Epoch:        tk.EpochHeight,
					State:        rState,
					Transport:    classifyWatchTransport(mem),
					ReasonCode:   rReason,
					Orphaned:     orphaned,
				})
			} else if tk.Status == TaskStatusActive && mem != nil && !isRemoteSwarmMember(mem) {
				memberWorking := mem.State == MemberStateWorking
				var leasedAtUnix int64
				if tk.ClaimedAt != nil && !tk.ClaimedAt.IsZero() {
					leasedAtUnix = max(tk.ClaimedAt.UTC().Unix(), 0)
				} else if tk.PhaseEnteredAt != nil && !tk.PhaseEnteredAt.IsZero() {
					leasedAtUnix = max(tk.PhaseEnteredAt.UTC().Unix(), 0)
				}
				rCode := ""
				if !memberWorking {
					rCode = WatchEscalationLocalLeaseUnstarted
				}
				obligations = append(obligations, WatchObligation{
					ObligationID:  WatchObligationID(WatchClassReadyTask, swarmID, tk.Name),
					Class:         WatchClassReadyTask,
					Generation:    gen,
					Epoch:         max(uint64(1), tk.EpochHeight),
					State:         "active",
					Transport:     classifyWatchTransport(mem),
					ReasonCode:    rCode,
					ProbeEligible: swarmActive && !paused && mem.State != MemberStateKilled && !memberWorking && mem.ConversationID != "",
					LeaseActive:   true,
					MemberWorking: memberWorking,
					LeasedAtUnix:  leasedAtUnix,
				})
			}
		}

		// 3. Ready held tasks (waiting_hold with all depends_on/gates satisfied).
		if tk.Status == TaskStatusWaitingHold && ls.heldTaskDepsReadyLocked(tk) {
			heldReadyCount++
			obligations = append(obligations, WatchObligation{
				ObligationID: WatchObligationID(WatchClassReadyTask, swarmID, tk.Name),
				Class:        WatchClassReadyTask,
				Generation:   gen,
				Epoch:        max(uint64(1), tk.EpochHeight),
				State:        "waiting_hold",
				ReasonCode:   WatchEscalationHeldFrontierIdle,
				HeldReady:    true,
			})
		}

		// 4. Ready task eligibility including capability tag mismatch.
		if tk.Status == TaskStatusUnclaimed && tk.PlanRegistered && ls.taskDepsAndGatesReadyLocked(tk) {
			taskRequiresExec := false
			if tk.RequiredAgent != "" {
				if reg := m.AgentRegistry(); reg != nil {
					if desc, ok := reg.Get(tk.RequiredAgent); ok && desc.CommandSpec != nil {
						taskRequiresExec = true
					}
				}
			}
			rejCounts := make(map[string]int)
			eligibleCount := 0
			tagMismatch := false
			if len(idleWorkers) == 0 {
				rejCounts["no_idle_worker"] = 1
				if len(tk.CapabilityTags) > 0 {
					anyTagMatch := false
					for _, w := range liveWorkers {
						if memberMatchesTaskSpecialty(w, tk) {
							anyTagMatch = true
							break
						}
					}
					if !anyTagMatch {
						tagMismatch = true
						rejCounts["tag_mismatch"]++
					}
				}
			} else {
				for _, w := range idleWorkers {
					reason := m.watchTaskWorkerEligibilityLocked(ls, tk, w, taskRequiresExec, pathEnvelope, allLiveWorkerPrefixes, stealEnabled, now)
					if reason != "" {
						rejCounts[reason]++
						if reason == "tag_mismatch" {
							tagMismatch = true
						}
					} else {
						eligibleCount++
					}
				}
			}
			rState := "eligible"
			rCode := "eligible"
			if eligibleCount == 0 {
				rState = "unmatchable"
				// Keep tag details in TagMismatch and RejectedReasonCounts, not the escalation enum.
				if !tagMismatch && len(idleWorkers) == 0 {
					rCode = "no_idle_worker"
				} else {
					rCode = WatchEscalationDispatchUnmatchable
				}
			}
			if len(rejCounts) == 0 {
				rejCounts = nil
			}
			obligations = append(obligations, WatchObligation{
				ObligationID:         WatchObligationID(WatchClassReadyTask, swarmID, tk.Name),
				Class:                WatchClassReadyTask,
				Generation:           gen,
				Epoch:                tk.EpochHeight,
				State:                rState,
				ReasonCode:           rCode,
				TagMismatch:          tagMismatch,
				EligibleWorkers:      eligibleCount,
				RejectedReasonCounts: rejCounts,
			})
		}
	}

	// 4. Accord voter capability (fail-closed evaluation of open Accords + remote verifiers).
	snap := ls.snapshotLocked()
	var openGateIDs []string
	for gid, acc := range snap.Accords {
		if acc != nil && (acc.Phase == "" || acc.Phase == nex.AccordPhaseOpen) {
			openGateIDs = append(openGateIDs, gid)
		}
	}
	sort.Strings(openGateIDs)
	for _, gid := range openGateIDs {
		acc := snap.Accords[gid]
		capable := true
		for _, vName := range acc.Voters {
			if checkAccordVoterCapabilityLocked(ls.aggregate.Member(vName)) != nil {
				capable = false
				break
			}
		}
		aState := "capable"
		aReason := "accord_capable"
		if !capable {
			aState = "incapable"
			aReason = WatchEscalationAccordVoterIncapable
		}
		cCopy := capable
		obligations = append(obligations, WatchObligation{
			ObligationID:  WatchObligationID(WatchClassAccordVoter, swarmID, gid),
			Class:         WatchClassAccordVoter,
			Generation:    1,
			Epoch:         acc.Height,
			State:         aState,
			ReasonCode:    aReason,
			AccordCapable: &cCopy,
		})
	}
	if len(openGateIDs) == 0 {
		for _, name := range memberNames {
			mem := ls.aggregate.Member(name)
			if mem == nil || mem.State == MemberStateKilled || mem.Role != RoleVerifier || !isRemoteSwarmMember(mem) {
				continue
			}
			capable := checkAccordVoterCapabilityLocked(mem) == nil
			cCopy := capable
			aState, aReason := "capable", "accord_capable"
			if !capable {
				aState, aReason = "incapable", WatchEscalationAccordVoterIncapable
			}
			obligations = append(obligations, WatchObligation{
				ObligationID:  WatchObligationID(WatchClassAccordVoter, swarmID, "member\x00"+name),
				Class:         WatchClassAccordVoter,
				Generation:    1,
				Epoch:         1,
				State:         aState,
				Transport:     classifyWatchTransport(mem),
				ReasonCode:    aReason,
				AccordCapable: &cCopy,
			})
		}
	}

	// 5. Bridge state obligation.
	bridgeReason := ""
	if bridge.Configured && (bridge.State == "unavailable" || bridge.State == "reconnecting" || bridge.State == "unknown") {
		bridgeReason = WatchEscalationBridgeUnavailable
	}
	obligations = append(obligations, WatchObligation{
		ObligationID: WatchObligationID(WatchClassBridge, swarmID, "comlink"),
		Class:        WatchClassBridge,
		Generation:   1,
		Epoch:        1,
		State:        bridge.State,
		Transport:    TransportComlink,
		ReasonCode:   bridgeReason,
	})

	slices.SortFunc(obligations, func(a, b WatchObligation) int {
		if c := strings.Compare(a.Class, b.Class); c != 0 {
			return c
		}
		return strings.Compare(a.ObligationID, b.ObligationID)
	})

	return WatchObligationsSnapshot{
		SwarmID:        swarmID,
		Status:         status,
		Paused:         paused,
		HeldReadyCount: heldReadyCount,
		Bridge:         bridge,
		Obligations:    obligations,
	}, nil
}

// ProbeWatchObligation resolves a redacted 64-lowercase-hex obligation_id to an
// existing pending review assignment or verified orphan review lease, verifies
// generation/epoch fencing and SoD invariants via Fari WatchPortProbeFencing,
// and executes Manager.ProbeSilentReviewSlot without swaps or member leakage.
func (m *Manager) ProbeWatchObligation(
	ctx context.Context,
	swarmID, obligationID string,
	generation, epoch uint64,
	probeID string,
) (WatchProbeResult, error) {
	if ctx != nil && ctx.Err() != nil {
		return WatchProbeResult{}, ctx.Err()
	}
	if !IsLowerHex64(obligationID) || generation == 0 || epoch == 0 {
		return WatchProbeResult{}, fmt.Errorf("%w: invalid obligation_id, generation, or epoch", ErrWatchInvalidInput)
	}
	if m == nil {
		return WatchProbeResult{}, ErrWatchSwarmNotFound
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return WatchProbeResult{}, fmt.Errorf("%w: %s", ErrWatchSwarmNotFound, swarmID)
	}
	if err := m.rlockHydrated(ls); err != nil {
		return WatchProbeResult{}, fmt.Errorf("%w: %s", ErrWatchSwarmNotFound, swarmID)
	}

	var matchedTask *TaskRecord
	var matchedSlot *model.ReviewSlotAssignmentRef
	var matchedLeaseTask *TaskRecord
	for _, tn := range ls.aggregate.TaskOrder() {
		tk := ls.aggregate.Task(tn)
		if tk == nil {
			continue
		}
		if obligationID == WatchObligationID(WatchClassReadyTask, swarmID, tk.Name) {
			matchedLeaseTask = tk
			break
		}
		if tk.ReviewSlotState == nil {
			continue
		}
		for i := range tk.ReviewSlotState.Slots {
			sl := &tk.ReviewSlotState.Slots[i]
			revID := WatchObligationID(WatchClassReviewSlot, swarmID, tk.Name+"\x00"+sl.SlotID)
			remID := WatchObligationID(WatchClassRemoteLease, swarmID, "review\x00"+tk.Name+"\x00"+sl.SlotID)
			if obligationID == revID || obligationID == remID {
				matchedTask = tk
				matchedSlot = sl
				break
			}
		}
		if matchedSlot != nil {
			break
		}
	}

	if matchedLeaseTask != nil && matchedSlot == nil {
		swarmActive := ls.active.Load() && ls.aggregate.Status() == SwarmStatusActive && !ls.aggregate.Paused()
		taskGen := max(uint64(1), matchedLeaseTask.Generation)
		taskEpoch := max(uint64(1), matchedLeaseTask.EpochHeight)
		mem := ls.aggregate.Member(matchedLeaseTask.Assignee)
		eligible := swarmActive &&
			matchedLeaseTask.Status == TaskStatusActive &&
			matchedLeaseTask.Assignee != "" &&
			taskGen == generation &&
			taskEpoch == epoch &&
			mem != nil &&
			!isRemoteSwarmMember(mem) &&
			mem.State != MemberStateKilled &&
			mem.State != MemberStateWorking &&
			mem.ConversationID != ""
		if !eligible {
			ls.mu.RUnlock()
			return WatchProbeResult{}, fmt.Errorf("%w: local task lease not eligible for probe", ErrWatchConflict)
		}
		wk := wakeRequest{
			swarmID:      swarmID,
			memberName:   mem.Name,
			convID:       mem.ConversationID,
			modelEnum:    mem.ModelEnum,
			seq:          ls.aggregate.BoardSeq(),
			deliveryKey:  nonEmpty(probeID, fmt.Sprintf("probe-lease-%s-%d-%d", matchedLeaseTask.Name, generation, epoch)),
			reason:       fmt.Sprintf("re-deliver claim wake for active task %q (gen %d)", matchedLeaseTask.Name, generation),
			actionPrompt: fmt.Sprintf("- [WATCH LEASE PROBE] Active Task %q (gen=%d) is leased to you. Purpose: %s | Criteria: %s -> resume work and submit via `nex_work_report(swarm_id=%q, task_name=%q, content=\"...\", summary=\"...\", park=true)`.", matchedLeaseTask.Name, generation, truncateWakeTaskText(matchedLeaseTask.Purpose, maxWakeTaskTextLen), formatWakeAcceptanceCriteria(ls, matchedLeaseTask.Name, matchedLeaseTask.AcceptanceCriteria, maxWakeTaskTextLen), swarmID, matchedLeaseTask.Name),
			urgent:       true,
			commitment:   true,
		}
		ls.mu.RUnlock()
		if m.waker != nil {
			m.waker.ScheduleEvent(wk)
		}
		return WatchProbeResult{
			SwarmID:      swarmID,
			ObligationID: obligationID,
			Generation:   generation,
			Epoch:        epoch,
			Action:       "rewoken",
		}, nil
	}

	if matchedTask == nil || matchedSlot == nil {
		ls.mu.RUnlock()
		return WatchProbeResult{}, fmt.Errorf("%w: %s", ErrWatchObligationNotFound, obligationID)
	}

	st := matchedTask.ReviewSlotState
	settled := isTerminalTaskStatus(matchedTask.Status) || st.SettlementDigest != "" || matchedTask.ReviewSlotSettlementDigest != ""
	hasVerdict := slices.ContainsFunc(st.CountedVerdicts, func(v model.ReviewSlotVerdictRef) bool {
		return v.SlotID == matchedSlot.SlotID
	})
	var confirmedLoss bool
	if m.reviewPort != nil {
		_, confirmedLoss = m.reviewPort.lookupLoss(swarmID, matchedTask.Name, matchedSlot.SlotID, matchedSlot.CurrentEpoch)
	}
	mem := ls.aggregate.Member(matchedSlot.CurrentMember)
	hasAssignment := matchedSlot.CurrentMember != "" && mem != nil && mem.State != MemberStateKilled
	isOrphanLease := matchedSlot.CurrentMember != "" && (mem == nil || mem.State == MemberStateKilled || mem.State == MemberStateMCPDetached || confirmedLoss)
	sodOK := mem != nil && validateWatchProbeSoDLocked(ls, matchedTask, mem)

	fenceIn := WatchPortProbeFencingInput{
		SwarmActive:     ls.active.Load() && ls.aggregate.Status() == SwarmStatusActive,
		Paused:          ls.aggregate.Paused(),
		Settled:         settled || (matchedTask.Status != TaskStatusReported && matchedTask.Status != TaskStatusReviewed),
		HasVerdict:      hasVerdict,
		SafetyHold:      st.SafetyHold,
		GenerationMatch: matchedTask.Generation == generation,
		EpochMatch:      matchedSlot.CurrentEpoch == epoch,
		SodOk:           sodOK,
		HasAssignment:   hasAssignment,
		IsOrphanLease:   isOrphanLease,
	}
	taskName := matchedTask.Name
	slotID := matchedSlot.SlotID
	reviewerName := matchedSlot.CurrentMember
	ls.mu.RUnlock()

	fenceRes, fErr := WatchPortProbeFencing(fenceIn)
	if fErr != nil {
		return WatchProbeResult{}, fmt.Errorf("%w: fencing failed", ErrWatchConflict)
	}
	switch fenceRes.Value {
	case "allow":
	case "deny_sod":
		return WatchProbeResult{}, fmt.Errorf("%w: separation of duties check failed", ErrWatchForbidden)
	default:
		return WatchProbeResult{}, fmt.Errorf("%w: %s", ErrWatchConflict, fenceRes.Value)
	}

	probeRes, pErr := m.ProbeSilentReviewSlot(ctx, swarmID, taskName, slotID, reviewerName, generation, epoch, probeID)
	out := WatchProbeResult{
		SwarmID:      swarmID,
		ObligationID: obligationID,
		Generation:   generation,
		Epoch:        epoch,
		Action:       nonEmpty(probeRes.Action, "unknown"),
		OrphanLease:  isOrphanLease,
	}
	if !probeRes.QuotaResetAt.IsZero() {
		out.QuotaResetAt = probeRes.QuotaResetAt.UTC().Format(time.RFC3339)
	}
	if pErr != nil {
		if out.Action == "ls_error" {
			return out, nil
		}
		return WatchProbeResult{}, ErrWatchProbeUnavailable
	}
	return out, nil
}

// EscalateWatchAttention records a typed coordinator-only AttentionEvent on swarmID
// (never triggering human escalation hooks) and wakes @coordinator once. When
// parentSwarmID is specified, signed ChildSwarmSprouted lineage MUST verify cleanly;
// metadata-only or forged parent references fail closed with ErrWatchForgedLineage.
func (m *Manager) EscalateWatchAttention(
	ctx context.Context,
	swarmID, reasonCode, parentSwarmID, effectKey string,
) (WatchEscalateResult, error) {
	return m.EscalateWatchAttentionWithMeta(ctx, swarmID, reasonCode, parentSwarmID, effectKey, WatchEscalateMeta{})
}

func resolveWatchObligationMetaLocked(ls *liveSwarm, swarmID, obligationID string) string {
	if ls == nil || obligationID == "" {
		return ""
	}
	for _, tn := range ls.aggregate.TaskOrder() {
		tk := ls.aggregate.Task(tn)
		if tk == nil {
			continue
		}
		if obligationID == WatchObligationID(WatchClassReadyTask, swarmID, tk.Name) ||
			obligationID == WatchObligationID(WatchClassRemoteLease, swarmID, "task\x00"+tk.Name) {
			if tk.Assignee != "" {
				return fmt.Sprintf("task=%s member=@%s", tk.Name, tk.Assignee)
			}
			return "task=" + tk.Name
		}
		if tk.ReviewSlotState != nil {
			for _, sl := range tk.ReviewSlotState.Slots {
				if obligationID == WatchObligationID(WatchClassReviewSlot, swarmID, tk.Name+"\x00"+sl.SlotID) ||
					obligationID == WatchObligationID(WatchClassRemoteLease, swarmID, "review\x00"+tk.Name+"\x00"+sl.SlotID) {
					if sl.CurrentMember != "" {
						return fmt.Sprintf("task=%s slot=%s member=@%s", tk.Name, sl.SlotID, sl.CurrentMember)
					}
					return fmt.Sprintf("task=%s slot=%s", tk.Name, sl.SlotID)
				}
			}
		}
	}
	for _, gid := range ls.aggregate.Accords().Order() {
		if obligationID == WatchObligationID(WatchClassAccordVoter, swarmID, gid) {
			return "gate=" + gid
		}
	}
	for name := range ls.aggregate.Members() {
		if obligationID == WatchObligationID(WatchClassAccordVoter, swarmID, "member\x00"+name) {
			return "member=@" + name
		}
	}
	if obligationID == WatchObligationID(WatchClassBridge, swarmID, "comlink") {
		return "bridge=comlink"
	}
	return ""
}

func formatWatchEscalateMeta(ls *liveSwarm, swarmID, reasonCode string, meta WatchEscalateMeta) string {
	parts := []string{reasonCode}
	if meta.Watcher != "" {
		parts = append(parts, "watcher="+meta.Watcher)
	}
	if meta.ObligationID != "" {
		prefix := meta.ObligationID
		if len(prefix) > 12 {
			prefix = prefix[:12]
		}
		parts = append(parts, "obligation_id="+prefix)
		if resolved := resolveWatchObligationMetaLocked(ls, swarmID, meta.ObligationID); resolved != "" {
			parts = append(parts, resolved)
		}
	}
	if meta.Generation != nil {
		parts = append(parts, fmt.Sprintf("gen=%d", *meta.Generation))
	}
	if meta.Epoch != nil {
		parts = append(parts, fmt.Sprintf("epoch=%d", *meta.Epoch))
	}
	if meta.Attempt != nil {
		parts = append(parts, fmt.Sprintf("attempt=%d", *meta.Attempt))
	}
	return strings.Join(parts, " ")
}

// EscalateWatchAttentionWithMeta records a typed coordinator-only AttentionEvent on swarmID
// with optional Eventum obligation/watcher metadata and wakes @coordinator once.
func (m *Manager) EscalateWatchAttentionWithMeta(
	ctx context.Context,
	swarmID, reasonCode, parentSwarmID, effectKey string,
	meta WatchEscalateMeta,
) (WatchEscalateResult, error) {
	if ctx != nil && ctx.Err() != nil {
		return WatchEscalateResult{}, ctx.Err()
	}
	if !IsLowerHex64(effectKey) {
		return WatchEscalateResult{}, fmt.Errorf("%w: effect_key must be 64 lowercase hex", ErrWatchInvalidInput)
	}
	if meta.ObligationID != "" && !IsLowerHex64(meta.ObligationID) {
		return WatchEscalateResult{}, fmt.Errorf("%w: obligation_id must be 64 lowercase hex", ErrWatchInvalidInput)
	}
	if !IsValidWatchWatcher(meta.Watcher) {
		return WatchEscalateResult{}, fmt.Errorf("%w: invalid watcher %q", ErrWatchInvalidInput, meta.Watcher)
	}
	fariRes, fErr := WatchPortEscalationReason(WatchPortEscalationReasonInput{ReasonCode: reasonCode})
	if fErr != nil || fariRes.Ruling != "grant" || fariRes.Value != "allow" {
		return WatchEscalateResult{}, fmt.Errorf("%w: invalid reason_code %q", ErrWatchInvalidInput, reasonCode)
	}
	if m == nil {
		return WatchEscalateResult{}, ErrWatchSwarmNotFound
	}

	ls, err := m.getLive(swarmID)
	if err != nil {
		return WatchEscalateResult{}, fmt.Errorf("%w: %s", ErrWatchSwarmNotFound, swarmID)
	}

	var verifiedDepth int
	parentSwarmID = strings.TrimSpace(parentSwarmID)
	if parentSwarmID != "" {
		edge, ok := m.VerifySignedAncestorLineage(parentSwarmID, swarmID)
		if !ok {
			return WatchEscalateResult{}, fmt.Errorf("%w: parent %q not cryptographically linked to %q", ErrWatchForgedLineage, parentSwarmID, swarmID)
		}
		verifiedDepth = edge.Depth
	}

	if err := m.lockHydrated(ls); err != nil {
		return WatchEscalateResult{}, fmt.Errorf("%w: %s", ErrWatchSwarmNotFound, swarmID)
	}
	if !ls.active.Load() || ls.aggregate.Status() != SwarmStatusActive {
		ls.mu.Unlock()
		return WatchEscalateResult{}, fmt.Errorf("%w: swarm %q is not active", ErrWatchConflict, swarmID)
	}

	now := m.nowForLineage().UTC()
	evID := "watch-esc-" + effectKey[:24]
	already := ls.aggregate.HasAttentionID(evID)
	detailMeta := formatWatchEscalateMeta(ls, swarmID, reasonCode, meta)
	var coordConv, coordModel string
	boardSeq := ls.aggregate.BoardSeq()
	if coordMem := ls.aggregate.Member(RoleCoordinator); coordMem != nil && coordMem.State != MemberStateKilled && coordMem.ConversationID != "" {
		coordConv, coordModel = coordMem.ConversationID, coordMem.ModelEnum
	}
	if !already {
		// Record strictly non-pending coordinator-only attention so human escalation hooks never fire.
		ls.aggregate.AppendAttention(AttentionEvent{
			ID:        evID,
			Timestamp: now,
			Kind:      "watch_coordinator_attention",
			Summary:   "watch_escalation:" + reasonCode,
			Detail:    detailMeta,
			Pending:   false,
		})
		m.markDirtyLocked(ls)
	}
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)

	woken := false
	if coordConv != "" && m.waker != nil {
		prompt := fmt.Sprintf("- [WATCH COORDINATOR ESCALATION] reason_code=%s swarm_id=%s", detailMeta, swarmID)
		m.waker.ScheduleEvent(wakeRequest{
			swarmID:      swarmID,
			memberName:   RoleCoordinator,
			convID:       coordConv,
			modelEnum:    coordModel,
			seq:          boardSeq,
			deliveryKey:  "wesc-" + effectKey[:16],
			reason:       "watch escalation: " + reasonCode,
			actionPrompt: prompt,
			urgent:       true,
			commitment:   true,
		})
		woken = true
	}

	parentNotified := false
	if parentSwarmID != "" {
		if parentLS, pErr := m.getLive(parentSwarmID); pErr == nil && m.lockHydrated(parentLS) == nil {
			if parentLS.active.Load() && parentLS.aggregate.Status() == SwarmStatusActive {
				pEvID := "watch-esc-child-" + effectKey[:24]
				pSeq := parentLS.aggregate.BoardSeq()
				var pCoordConv, pCoordModel string
				if pm := parentLS.aggregate.Member(RoleCoordinator); pm != nil && pm.State != MemberStateKilled && pm.ConversationID != "" {
					pCoordConv, pCoordModel = pm.ConversationID, pm.ModelEnum
				}
				if !parentLS.aggregate.HasAttentionID(pEvID) {
					parentLS.aggregate.AppendAttention(AttentionEvent{
						ID:        pEvID,
						Timestamp: now,
						Kind:      "watch_coordinator_attention",
						Summary:   fmt.Sprintf("watch_child_escalation:%s:%s", reasonCode, swarmID),
						Detail:    detailMeta,
						Pending:   false,
					})
					m.markDirtyLocked(parentLS)
				}
				pEff := parentLS.takePostUnlockEffectsLocked()
				parentLS.mu.Unlock()
				m.runPostUnlockEffects(pEff)
				if pCoordConv != "" && m.waker != nil {
					pPrompt := fmt.Sprintf("- [WATCH CHILD ESCALATION] reason_code=%s child_swarm_id=%s", detailMeta, swarmID)
					m.waker.ScheduleEvent(wakeRequest{
						swarmID:      parentSwarmID,
						memberName:   RoleCoordinator,
						convID:       pCoordConv,
						modelEnum:    pCoordModel,
						seq:          pSeq,
						deliveryKey:  "wescp-" + effectKey[:16],
						reason:       "watch child escalation: " + reasonCode,
						actionPrompt: pPrompt,
						urgent:       true,
						commitment:   true,
					})
					parentNotified = true
				}
			} else {
				parentLS.mu.Unlock()
			}
		}
	}

	return WatchEscalateResult{
		SwarmID:             swarmID,
		ParentSwarmID:       parentSwarmID,
		ReasonCode:          reasonCode,
		AttentionID:         evID,
		CoordinatorWoken:    woken,
		ParentNotified:      parentNotified,
		VerifiedParentDepth: verifiedDepth,
	}, nil
}
