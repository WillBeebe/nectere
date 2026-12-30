package swarm

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
	"github.com/WillBeebe/nexum/v3/nex"
)

const remoteProbeRedispatchCooldown = 30 * time.Second

// RemoteReviewTurnStatus describes the live remote execution state of a
// pinned Comlink reviewer conversation returned by RemoteReviewTurnInspector.
type RemoteReviewTurnStatus struct {
	Known          bool
	Active         bool
	Idle           bool
	InFlight       bool
	Killed         bool
	QuotaExhausted bool
	QuotaResetAt   time.Time
	State          string // "idle" | "running" | "in_flight" | "killed" | "quota_waiting" | "unknown"
	TaskName       string
	Generation     uint64
	ConfirmedDrop  bool
}

// RemoteReviewTurnInspector is an optional FederationDispatcher capability
// exposing per-conversation remote reviewer turn status for Eventum silence probes.
type RemoteReviewTurnInspector interface {
	InspectRemoteReviewTurn(ctx context.Context, swarmID string, mem *MemberRecord, task *TaskRecord) (RemoteReviewTurnStatus, error)
}

type permanentEligibilityError struct{ err error }

func (e permanentEligibilityError) Error() string   { return e.err.Error() }
func (e permanentEligibilityError) Unwrap() error   { return e.err }
func (e permanentEligibilityError) Permanent() bool { return true }

type remoteProbeCandidate struct {
	swarmID         string
	taskName        string
	slotID          string
	reviewer        string
	transportKind   string
	generation      uint64
	epoch           uint64
	reportHash      string
	primaryDig      string
	artBytes        []byte
	taskSnap        *TaskRecord
	memSnap         *MemberRecord
	subjectWorkerID string

	lifecycleOK   bool
	assignmentOK  bool
	pinnedOK      bool
	identityOK    bool
	sodOK         bool
	eligibilityOK bool
	policySHA     string
	confirmedLoss bool
}

type watchProbeSlotKey struct {
	mgr      *Manager
	swarmID  string
	taskName string
	slotID   string
	reviewer string
}

type watchProbeFlightState struct {
	probing         bool
	pendingDispatch bool
	activeSend      int
	dispatched      bool
	generation      uint64
	epoch           uint64
	reportHash      string
	scheduledAt     time.Time
	dispatchedAt    time.Time
	retryHoldUntil  time.Time
	lastProbeID     string
}

type watchProbeCoordinator struct {
	mu      sync.Mutex
	entries map[watchProbeSlotKey]*watchProbeFlightState
}

var watchProbeCoord = &watchProbeCoordinator{
	entries: make(map[watchProbeSlotKey]*watchProbeFlightState),
}

func (c *watchProbeCoordinator) pruneClosedLocked(now time.Time) {
	if len(c.entries) == 0 {
		return
	}
	for k, st := range c.entries {
		if k.mgr == nil || k.mgr.closing.Load() {
			delete(c.entries, k)
			continue
		}
		if st == nil || st.probing || st.pendingDispatch || st.activeSend > 0 {
			continue
		}
		if !st.dispatched && now.After(st.retryHoldUntil) {
			delete(c.entries, k)
			continue
		}
		if st.dispatched && !st.dispatchedAt.IsZero() && now.Sub(st.dispatchedAt) > 10*time.Minute {
			delete(c.entries, k)
		}
	}
}

func (c *watchProbeCoordinator) tryBeginProbe(key watchProbeSlotKey, gen, epoch uint64, reportHash, probeID string, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneClosedLocked(now)

	st, ok := c.entries[key]
	if !ok {
		c.entries[key] = &watchProbeFlightState{
			probing:    true,
			generation: gen,
			epoch:      epoch,
			reportHash: reportHash,
		}
		return true
	}
	if st.probing || st.activeSend > 0 {
		return false
	}
	sameTuple := st.generation == gen && st.epoch == epoch && st.reportHash == reportHash
	if sameTuple {
		if st.pendingDispatch && now.Sub(st.scheduledAt) < remoteProbeRedispatchCooldown {
			return false
		}
		if now.Before(st.retryHoldUntil) {
			return false
		}
		if st.dispatched {
			if probeID != "" && st.lastProbeID == probeID {
				return false
			}
			if !st.dispatchedAt.IsZero() && now.Sub(st.dispatchedAt) < remoteProbeRedispatchCooldown {
				return false
			}
		}
	} else {
		st.dispatched = false
		st.pendingDispatch = false
		st.lastProbeID = ""
		st.retryHoldUntil = time.Time{}
	}
	st.probing = true
	st.generation = gen
	st.epoch = epoch
	st.reportHash = reportHash
	return true
}

func (c *watchProbeCoordinator) cancelProbe(key watchProbeSlotKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if st := c.entries[key]; st != nil {
		st.probing = false
	}
}

func (c *watchProbeCoordinator) handoffToDispatch(key watchProbeSlotKey, gen, epoch uint64, reportHash, probeID string, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.entries[key]
	if st == nil {
		st = &watchProbeFlightState{}
		c.entries[key] = st
	}
	st.probing = false
	st.pendingDispatch = true
	st.generation = gen
	st.epoch = epoch
	st.reportHash = reportHash
	st.scheduledAt = now
	if probeID != "" {
		st.lastProbeID = probeID
	}
}

func (c *watchProbeCoordinator) markSendStarted(key watchProbeSlotKey, gen, epoch uint64, reportHash string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.entries[key]
	if st == nil {
		st = &watchProbeFlightState{}
		c.entries[key] = st
	}
	if st.generation != gen || st.epoch != epoch || st.reportHash != reportHash {
		st.generation = gen
		st.epoch = epoch
		st.reportHash = reportHash
	}
	st.pendingDispatch = false
	st.activeSend++
}

func (c *watchProbeCoordinator) markSendFinished(key watchProbeSlotKey, gen, epoch uint64, reportHash, probeID string, now time.Time, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.entries[key]
	if st == nil {
		return
	}
	if st.activeSend > 0 {
		st.activeSend--
	}
	st.pendingDispatch = false
	if st.generation != gen || st.epoch != epoch || st.reportHash != reportHash {
		return
	}
	if err == nil {
		st.dispatched = true
		st.dispatchedAt = now
		st.retryHoldUntil = time.Time{}
		if probeID != "" {
			st.lastProbeID = probeID
		}
		return
	}
	st.dispatched = false
	st.lastProbeID = ""
	if isNonRetryableRemoteDispatchErr(err) {
		st.retryHoldUntil = time.Time{}
	} else {
		// Hold concurrent probes briefly while RetryRemoteWithPolicy retries transient errors.
		st.retryHoldUntil = now.Add(2 * time.Second)
	}
}

func (c *watchProbeCoordinator) clearCooldownIfNewerIdle(key watchProbeSlotKey, gen, epoch uint64, reportHash string, observedAt time.Time) {
	if observedAt.IsZero() {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.entries[key]
	if st == nil || !st.dispatched {
		return
	}
	if st.generation == gen && st.epoch == epoch && st.reportHash == reportHash && observedAt.After(st.dispatchedAt) {
		st.dispatched = false
	}
}

func resolveRemoteComlinkProbeLocked(
	m *Manager,
	ls *liveSwarm,
	swarmID, taskName, slotID, reviewerName string,
	generation, epoch uint64,
) remoteProbeCandidate {
	cand := remoteProbeCandidate{
		swarmID:    swarmID,
		taskName:   taskName,
		slotID:     slotID,
		reviewer:   reviewerName,
		generation: generation,
		epoch:      epoch,
	}
	if m == nil || m.closing.Load() || ls == nil || !ls.active.Load() {
		return cand
	}
	if !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		return cand
	}
	if taskName == "" || taskName != sanitizeName(taskName) {
		return cand
	}
	rec := ls.aggregate.Task(taskName)
	if rec == nil || rec.Name != taskName {
		return cand
	}
	if rec.Status != TaskStatusReported || isTerminalTaskStatus(rec.Status) || rec.PendingReclaim != nil {
		return cand
	}
	if allRequiredWitnessesReviewed(rec) || isFastRejectReady(rec) {
		return cand
	}
	if generation == 0 || rec.Generation == 0 || rec.Generation != generation || rec.ReportHash == "" {
		return cand
	}

	primaryDig, _, _ := primaryTaskArtifact(rec)
	if primaryDig == "" {
		primaryDig = rec.ReportHash
	}
	if primaryDig == "" {
		return cand
	}
	var artBytes []byte
	if ls.artifacts == nil {
		if len(rec.Artifacts) > 0 {
			return cand
		}
	} else {
		data, err := ls.artifacts.GetByDigest(primaryDig)
		if err != nil {
			if len(rec.Artifacts) > 0 {
				return cand
			}
		} else {
			artBytes = data
		}
	}
	cand.lifecycleOK = true
	cand.reportHash = rec.ReportHash
	cand.primaryDig = primaryDig
	cand.artBytes = artBytes

	// Validate slot pinning and exact signed subject custody (read-only, zero mutations).
	st := rec.ReviewSlotState
	if st == nil || st.SettlementDigest != "" || st.SettlementArtifactDig != "" || rec.ReviewSlotSettlementDigest != "" || st.SafetyHold {
		return cand
	}
	if rec.ReviewSubjectDigest != "" && st.SubjectDigest != rec.ReviewSubjectDigest {
		return cand
	}
	if slotID == "" || slotID != strings.TrimSpace(slotID) {
		return cand
	}
	var matchedSlot *ReviewSlotAssignmentRef
	matchCount := 0
	for i := range st.Slots {
		if st.Slots[i].SlotID == slotID {
			matchedSlot = &st.Slots[i]
			matchCount++
		}
	}
	if matchCount != 1 || matchedSlot == nil {
		return cand
	}
	if !matchedSlot.GuidedPin || matchedSlot.PinnedPrincipalID == "" || matchedSlot.PinnedPrincipalID != strings.TrimSpace(matchedSlot.PinnedPrincipalID) {
		return cand
	}
	if matchedSlot.CurrentMember == "" || matchedSlot.CurrentPrincipalID == "" || matchedSlot.CurrentPrincipalID != matchedSlot.PinnedPrincipalID {
		return cand
	}
	if st.SubjectDigest != "" && len(st.SubjectCanonicalJSON) == 0 {
		return cand
	}
	if len(st.SubjectCanonicalJSON) > 0 {
		subj, err := nex.DecodeReviewSubjectStrict(st.SubjectCanonicalJSON)
		if err != nil || subj.WorkGeneration != rec.Generation {
			return cand
		}
		if st.SubjectDigest != "" {
			subjDig, dErr := subj.Digest()
			if dErr != nil || subjDig != st.SubjectDigest {
				return cand
			}
		}
		if rec.TaskID != "" && subj.TaskID != "" && subj.TaskID != rec.TaskID {
			return cand
		}
		if st.SelectedReportDigest != subj.SelectedReportDigest {
			return cand
		}
		if len(subj.Slots) > 0 {
			foundPin := false
			for _, sp := range subj.Slots {
				if sp.SlotID == matchedSlot.SlotID {
					if sp.PinnedPrincipalID != matchedSlot.PinnedPrincipalID {
						return cand
					}
					foundPin = true
					break
				}
			}
			if !foundPin {
				return cand
			}
		}
		cand.subjectWorkerID = subj.WorkerID
	}
	cand.pinnedOK = true

	// Validate assignment state, epoch, and no prior review or confirmed terminal loss.
	if epoch == 0 || matchedSlot.CurrentEpoch != epoch {
		return cand
	}
	if !slices.Contains(rec.RequiredWitnesses, matchedSlot.CurrentMember) {
		return cand
	}
	if slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool {
		return r.Witness == matchedSlot.CurrentMember || (matchedSlot.PinnedPrincipalID != "" && r.WitnessID == matchedSlot.PinnedPrincipalID)
	}) {
		return cand
	}
	if slices.ContainsFunc(st.CountedVerdicts, func(v ReviewSlotVerdictRef) bool {
		return v.SlotID == matchedSlot.SlotID || v.MemberName == matchedSlot.CurrentMember || (matchedSlot.PinnedPrincipalID != "" && v.PrincipalID == matchedSlot.PinnedPrincipalID)
	}) {
		return cand
	}
	if slices.ContainsFunc(st.LateAuditVerdicts, func(v ReviewSlotVerdictRef) bool {
		return v.SlotID == matchedSlot.SlotID && v.AssignmentEpoch == matchedSlot.CurrentEpoch
	}) {
		return cand
	}
	if m.reviewPort != nil {
		if _, lost := m.reviewPort.lookupLoss(swarmID, rec.Name, matchedSlot.SlotID, matchedSlot.CurrentEpoch); lost {
			cand.confirmedLoss = true
		}
	}
	cand.assignmentOK = true

	// Validate exact pinned identity: no alias or sibling substitution.
	if reviewerName == "" || reviewerName != matchedSlot.CurrentMember {
		return cand
	}
	if len(st.MemberByPrincipalID) > 0 {
		if mapped := st.MemberByPrincipalID[matchedSlot.PinnedPrincipalID]; mapped != "" && mapped != matchedSlot.CurrentMember {
			return cand
		}
	}
	mem := ls.aggregate.Member(matchedSlot.CurrentMember)
	if mem == nil || mem.Name != matchedSlot.CurrentMember || mem.State == MemberStateKilled {
		return cand
	}
	if mem.PublicID == "" || mem.PublicID != matchedSlot.PinnedPrincipalID || mem.PublicID != matchedSlot.CurrentPrincipalID {
		return cand
	}
	cand.reviewer = mem.Name
	cand.identityOK = true

	// Classify transport strictly without falling back to local LS wakes for malformed Comlink members.
	cand.transportKind = classifyProbeMemberTransport(mem)

	// Validate strict separation of duties (SoD) and non-worker role invariants.
	cand.sodOK = validateRemoteProbeSoDLocked(ls, rec, st, mem, cand.subjectWorkerID)
	curPolicySHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	if curPolicySHA != "" {
		if dec := ls.reviewEligibilityLocked(mem, rec); dec.Allowed && strings.TrimSpace(dec.PolicySHA) == curPolicySHA {
			cand.eligibilityOK = true
			cand.policySHA = curPolicySHA
		}
	}
	if cand.lifecycleOK && cand.pinnedOK && cand.assignmentOK && cand.identityOK && cand.sodOK && cand.eligibilityOK && cand.transportKind == "comlink" {
		cand.taskSnap = cloneTask(rec)
		cand.memSnap = cloneMember(mem)
	}
	return cand
}

func classifyProbeMemberTransport(mem *MemberRecord) string {
	if mem == nil {
		return "invalid"
	}
	if mem.Transport == TransportExec {
		return "exec"
	}
	if mem.Transport == TransportComlink {
		if isComlinkMember(mem) && isComlinkConvID(mem.ConversationID) && strings.TrimSpace(mem.ComlinkPeer) != "" {
			return "comlink"
		}
		return "invalid"
	}
	if !isRemoteSwarmMember(mem) && mem.ConversationID != "" {
		return "local"
	}
	return "invalid"
}

func validateRemoteProbeSoDLocked(ls *liveSwarm, rec *TaskRecord, st *ReviewSlotTaskState, mem *MemberRecord, subjectWorkerID string) bool {
	if ls == nil || rec == nil || st == nil || mem == nil {
		return false
	}
	if mem.Role != RoleVerifier || len(mem.Permissions) > 0 {
		return false
	}
	if subjectWorkerID != "" && mem.PublicID != "" && subjectWorkerID == mem.PublicID {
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
	if rec.Assignee == "" || mem.Name == rec.Assignee || normalizeMemberName(rec.Assignee) == mem.Name {
		return false
	}

	var assigneePubID string
	disjoint := true
	if assigneeMem := ls.aggregate.Member(rec.Assignee); assigneeMem != nil {
		assigneePubID = assigneeMem.PublicID
		if assigneeMem.PublicID != "" && assigneeMem.PublicID == mem.PublicID {
			disjoint = false
		}
		if assigneeMem.ConversationID != "" && assigneeMem.ConversationID == mem.ConversationID {
			disjoint = false
		}
		if !ls.isCrossTreeWitnessDisjointLocked(mem.Name, mem.PublicID, mem.ConversationID, assigneeMem) {
			disjoint = false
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
	if err := ls.checkLatentOversightLocked(st.StageID, mem.PublicID, mem.Role, assigneePubID); err != nil {
		return false
	}
	return true
}

func memberRequiresRemoteComlinkHandlingLocked(ls *liveSwarm, slotID, reviewerName string, rec *TaskRecord) bool {
	if ls == nil {
		return false
	}
	var mem *MemberRecord
	if reviewerName != "" {
		mem = ls.aggregate.Member(reviewerName)
		if mem == nil {
			mem = ls.aggregate.Member(normalizeMemberName(reviewerName))
		}
	}
	if mem == nil && rec != nil && rec.ReviewSlotState != nil && slotID != "" {
		for _, sl := range rec.ReviewSlotState.Slots {
			if sl.SlotID == slotID && sl.CurrentMember != "" {
				mem = ls.aggregate.Member(sl.CurrentMember)
				break
			}
		}
	}
	if mem == nil {
		return false
	}
	return mem.Transport == TransportComlink || isComlinkMember(mem) || isComlinkConvID(mem.ConversationID)
}

func findExactFederationPeer(peers []FederationPeerInfo, peerRef string) (info FederationPeerInfo, found bool, ambiguous bool) {
	ref := strings.TrimSpace(peerRef)
	if ref == "" {
		return FederationPeerInfo{}, false, false
	}
	var hits int
	for _, p := range peers {
		if strings.TrimSpace(p.PeerNumber) == ref || strings.TrimSpace(p.PeerShortID) == ref {
			info = p
			hits++
		}
	}
	if hits > 1 {
		return FederationPeerInfo{}, false, true
	}
	return info, hits == 1, false
}

func evalRemoteProbeAction(cand remoteProbeCandidate, dispatcherReady bool, turnState string) string {
	in := DefaultWatchProbeRemoteProbeActionInput()
	in.LifecycleOk = cand.lifecycleOK
	in.AssignmentOk = cand.assignmentOK
	in.PinnedOk = cand.pinnedOK
	in.IdentityOk = cand.identityOK
	in.SodOk = cand.sodOK
	in.TransportKind = cand.transportKind
	in.DispatcherReady = dispatcherReady
	in.TurnState = turnState
	res, err := WatchProbeRemoteProbeAction(in)
	if err != nil || res.Value == "" {
		// Fail closed if Fari policy evaluation rejects an input or fails unexpectedly.
		if !cand.lifecycleOK || !cand.assignmentOK || !cand.pinnedOK || !cand.identityOK || !cand.sodOK {
			return "noop_not_pending"
		}
		return "unknown_remote_status"
	}
	return res.Value
}

func classifyProgressSnapWithFari(snap RemoteTaskProgressSnapshot) string {
	in := DefaultWatchProbeClassifyProgressStateInput()
	in.Status = strings.ToUpper(strings.TrimSpace(snap.Status))
	if snap.WaitingStepCount > 0 {
		in.WaitingSteps = uint64(snap.WaitingStepCount)
	}
	in.Killed = snap.Killed
	res, err := WatchProbeClassifyProgressState(in)
	if err != nil || res.Value == "" {
		return "unknown"
	}
	return res.Value
}

func classifyTurnInspectorWithFari(st RemoteReviewTurnStatus) string {
	in := DefaultWatchProbeClassifyTurnInspectorInput()
	in.Known = st.Known
	in.Active = st.Active
	in.InFlight = st.InFlight
	in.Killed = st.Killed
	in.QuotaExhausted = st.QuotaExhausted
	in.Idle = st.Idle
	in.State = strings.ToLower(strings.TrimSpace(st.State))
	res, err := WatchProbeClassifyTurnInspector(in)
	if err != nil || res.Value == "" {
		return "unknown"
	}
	return res.Value
}

func (m *Manager) inspectRemoteTurnAndReadiness(
	ctx context.Context,
	cand remoteProbeCandidate,
	flightKey watchProbeSlotKey,
) (dispatcherReady bool, turnState string, quotaResetAt time.Time, rpcErr error) {
	disp := m.getFederationDispatcher()
	if disp == nil {
		return false, "unknown", time.Time{}, nil
	}

	bridgeConfigured := true
	if bs, ok := disp.(FederationBridgeStatus); ok {
		bridgeConfigured = bs.FederationStatus().Configured
	}
	if !bridgeConfigured {
		return false, "unknown", time.Time{}, nil
	}

	hasPeerDir := false
	peerVerified := false
	if dir, ok := disp.(FederationPeerDirectory); ok {
		hasPeerDir = true
		pCtx, cancel := context.WithTimeout(ctx, eventumProbeRPCTimeout)
		peers, err := dir.ListFederationPeersForSwarm(pCtx, FederationPeerQuery{IncludeOffline: true})
		cancel()
		if err != nil {
			return false, "unknown", time.Time{}, err
		}
		peerInfo, matched, ambiguous := findExactFederationPeer(peers, cand.memSnap.ComlinkPeer)
		stateLow := strings.ToLower(strings.TrimSpace(peerInfo.State))
		healthyState := stateLow != "closed" && stateLow != "error" && stateLow != "failed"
		if matched && !ambiguous && peerInfo.Online && peerInfo.HelloVerified && healthyState {
			peerVerified = true
		}
	}

	hasTurnInspector := false
	inspState := "unknown"
	var inspStatus RemoteReviewTurnStatus
	if insp, ok := disp.(RemoteReviewTurnInspector); ok {
		hasTurnInspector = true
		tCtx, cancel := context.WithTimeout(ctx, eventumProbeRPCTimeout)
		st, err := insp.InspectRemoteReviewTurn(tCtx, cand.swarmID, cloneMember(cand.memSnap), cloneTask(cand.taskSnap))
		cancel()
		if err != nil {
			return false, "unknown", time.Time{}, err
		}
		inspStatus = st
		inspState = classifyTurnInspectorWithFari(st)
		if inspState == "idle" &&
			((st.TaskName != "" && sanitizeName(st.TaskName) != cand.taskName) ||
				(st.Generation > 0 && st.Generation != cand.generation)) {
			inspState = "unknown"
		}
		quotaResetAt = st.QuotaResetAt
	}

	var hasProgress bool
	var progSnap RemoteTaskProgressSnapshot
	progState := "unknown"
	progMatchesTaskGen := true
	if m.dynamicModel != nil {
		progSnap, hasProgress = m.dynamicModel.latestFreshRemoteProgress(cand.swarmID, cand.memSnap.Name)
		if hasProgress {
			if (progSnap.ConvID != "" && progSnap.ConvID != cand.memSnap.ConversationID) ||
				(progSnap.Peer != "" && progSnap.Peer != cand.memSnap.ComlinkPeer) {
				hasProgress = false
			} else {
				progState = classifyProgressSnapWithFari(progSnap)
				taskMatches := progSnap.TaskName == "" || sanitizeName(progSnap.TaskName) == cand.taskName
				genMatches := progSnap.Generation == 0 || progSnap.Generation == cand.generation
				progMatchesTaskGen = taskMatches && genMatches
			}
		}
	}

	// Require at least one live remote reachability or turn oracle; fail closed when none exists.
	dispatcherReady = (!hasPeerDir || peerVerified) && (hasPeerDir || hasTurnInspector)

	if hasTurnInspector {
		turnState = inspState
		if turnState == "idle" && hasProgress {
			switch progState {
			case "running", "quota_waiting":
				turnState = progState
			case "killed", "unknown":
				if progMatchesTaskGen {
					turnState = "unknown"
				}
			}
		}
		if turnState == "idle" && inspStatus.ConfirmedDrop &&
			(inspStatus.TaskName == "" || sanitizeName(inspStatus.TaskName) == cand.taskName) &&
			(inspStatus.Generation == 0 || inspStatus.Generation == cand.generation) {
			watchProbeCoord.clearCooldownIfNewerIdle(flightKey, cand.generation, cand.epoch, cand.reportHash, m.nowForLineage())
		}
		return dispatcherReady, turnState, quotaResetAt, nil
	}

	if !dispatcherReady {
		return false, "unknown", time.Time{}, nil
	}

	if hasProgress {
		switch progState {
		case "running", "quota_waiting":
			return dispatcherReady, progState, time.Time{}, nil
		case "idle":
			if !progMatchesTaskGen {
				return dispatcherReady, "unknown", time.Time{}, nil
			}
			watchProbeCoord.clearCooldownIfNewerIdle(flightKey, cand.generation, cand.epoch, cand.reportHash, progSnap.ObservedAt)
			return dispatcherReady, "idle", time.Time{}, nil
		default:
			// Without an authoritative turn inspector, unrecognized or unconfirmed killed snapshots fail closed.
			return dispatcherReady, "unknown", time.Time{}, nil
		}
	}

	// Without RemoteReviewTurnInspector or fresh dynamicModel progress, remote turn
	// state cannot be verified after restart/reconnect; fail closed to avoid duplicate turns.
	return dispatcherReady, "unknown", time.Time{}, nil
}

func (m *Manager) probeRemoteComlinkReviewSlot(
	ctx context.Context,
	ls *liveSwarm,
	cand remoteProbeCandidate,
	probeID string,
) (ProbeSilentReviewResult, error) {
	if !cand.lifecycleOK || !cand.assignmentOK || !cand.pinnedOK || !cand.identityOK || !cand.sodOK {
		action := evalRemoteProbeAction(cand, false, "unknown")
		return ProbeSilentReviewResult{Action: action, Reviewer: cand.reviewer}, nil
	}
	if cand.confirmedLoss {
		action := evalRemoteProbeAction(cand, true, "killed")
		return ProbeSilentReviewResult{Action: action, Reviewer: cand.reviewer}, nil
	}
	if cand.transportKind != "comlink" {
		action := evalRemoteProbeAction(cand, false, "unknown")
		return ProbeSilentReviewResult{Action: action, Reviewer: cand.reviewer}, nil
	}
	if !cand.eligibilityOK || cand.memSnap == nil || cand.taskSnap == nil {
		// eventum_probe.go may call resolveRemoteComlinkProbeLocked before refreshing
		// a child swarm's parent eligibility snapshot; refresh once off-lock before
		// failing closed so eligible child swarms are not starved and ineligible peers
		// never receive a turn-inspection RPC or nil-snapshot dereference.
		m.refreshChildEligibilitySnapshot(ls)
		if err := m.rlockHydrated(ls); err == nil {
			cand = resolveRemoteComlinkProbeLocked(m, ls, cand.swarmID, cand.taskName, cand.slotID, cand.reviewer, cand.generation, cand.epoch)
			ls.mu.RUnlock()
		}
	}
	if !cand.lifecycleOK || !cand.assignmentOK || !cand.pinnedOK || !cand.identityOK || !cand.sodOK {
		action := evalRemoteProbeAction(cand, false, "unknown")
		return ProbeSilentReviewResult{Action: action, Reviewer: cand.reviewer}, nil
	}
	if cand.confirmedLoss {
		action := evalRemoteProbeAction(cand, true, "killed")
		return ProbeSilentReviewResult{Action: action, Reviewer: cand.reviewer}, nil
	}
	if cand.transportKind != "comlink" {
		action := evalRemoteProbeAction(cand, false, "unknown")
		return ProbeSilentReviewResult{Action: action, Reviewer: cand.reviewer}, nil
	}
	if !cand.eligibilityOK || cand.memSnap == nil || cand.taskSnap == nil {
		return ProbeSilentReviewResult{Action: "noop_not_pending", Reviewer: cand.reviewer}, nil
	}

	flightKey := watchProbeSlotKey{
		mgr:      m,
		swarmID:  cand.swarmID,
		taskName: cand.taskName,
		slotID:   cand.slotID,
		reviewer: cand.reviewer,
	}
	now := m.nowForLineage().UTC()
	if !watchProbeCoord.tryBeginProbe(flightKey, cand.generation, cand.epoch, cand.reportHash, probeID, now) {
		action := evalRemoteProbeAction(cand, true, "in_flight")
		return ProbeSilentReviewResult{Action: action, Reviewer: cand.reviewer}, nil
	}
	handedOff := false
	defer func() {
		if !handedOff {
			watchProbeCoord.cancelProbe(flightKey)
		}
	}()

	dispReady, turnState, quotaResetAt, rpcErr := m.inspectRemoteTurnAndReadiness(ctx, cand, flightKey)
	if rpcErr != nil {
		action := evalRemoteProbeAction(cand, false, "unknown")
		return ProbeSilentReviewResult{Action: action, Reviewer: cand.reviewer}, rpcErr
	}
	action := evalRemoteProbeAction(cand, dispReady, turnState)
	if action != "redispatched_remote" {
		return ProbeSilentReviewResult{
			Action:       action,
			Reviewer:     cand.reviewer,
			QuotaResetAt: quotaResetAt,
		}, nil
	}

	// Re-verify all pinned custody, SoD, assignment, lifecycle, and dispatcher invariants under lock before dispatch.
	m.refreshChildEligibilitySnapshot(ls)
	if err := m.rlockHydrated(ls); err != nil {
		return ProbeSilentReviewResult{Action: "noop_not_pending", Reviewer: cand.reviewer}, nil
	}
	latest := resolveRemoteComlinkProbeLocked(m, ls, cand.swarmID, cand.taskName, cand.slotID, cand.reviewer, cand.generation, cand.epoch)
	ls.mu.RUnlock()

	if !latest.lifecycleOK || !latest.assignmentOK || !latest.pinnedOK || !latest.identityOK || !latest.sodOK || !latest.eligibilityOK || latest.transportKind != "comlink" {
		return ProbeSilentReviewResult{Action: "noop_not_pending", Reviewer: cand.reviewer}, nil
	}
	curPolicySHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	if curPolicySHA == "" || latest.policySHA != curPolicySHA || (strings.TrimSpace(cand.policySHA) != "" && strings.TrimSpace(cand.policySHA) != curPolicySHA) {
		return ProbeSilentReviewResult{Action: "noop_not_pending", Reviewer: cand.reviewer}, nil
	}
	if latest.confirmedLoss {
		return ProbeSilentReviewResult{Action: "confirmed_loss", Reviewer: latest.reviewer}, nil
	}
	if latest.memSnap == nil || latest.taskSnap == nil ||
		(cand.memSnap != nil && (latest.memSnap.PublicID != cand.memSnap.PublicID ||
			(strings.TrimSpace(cand.memSnap.ModelEnum) != "" && !strings.EqualFold(strings.TrimSpace(cand.memSnap.ModelEnum), strings.TrimSpace(latest.memSnap.ModelEnum))))) ||
		(cand.taskSnap != nil && (latest.taskSnap.Generation != cand.taskSnap.Generation ||
			latest.taskSnap.ReportHash != cand.taskSnap.ReportHash ||
			latest.taskSnap.ReviewSubjectDigest != cand.taskSnap.ReviewSubjectDigest)) {
		return ProbeSilentReviewResult{Action: "noop_not_pending", Reviewer: latest.reviewer}, nil
	}

	disp := m.getFederationDispatcher()
	if disp == nil {
		return ProbeSilentReviewResult{Action: "unknown_remote_status", Reviewer: latest.reviewer}, nil
	}

	dispatchNow := m.nowForLineage().UTC()
	watchProbeCoord.handoffToDispatch(flightKey, latest.generation, latest.epoch, latest.reportHash, probeID, dispatchNow)
	handedOff = true

	// Canonical remote review dispatch via Manager.dispatchRemote (same path as ReportWork & deliverReviewSlotRepairWake).
	expectedModelEnum := latest.memSnap.ModelEnum
	expectedPolicySHA := latest.policySHA
	m.dispatchRemote(ls, latest.taskSnap, latest.memSnap, true, func(callCtx context.Context) error {
		if !canDispatchRemoteReview(ls, latest.memSnap.Name, latest.taskSnap.Name, expectedModelEnum, expectedPolicySHA) {
			return permanentEligibilityError{err: errEligibilityDenied}
		}
		watchProbeCoord.markSendStarted(flightKey, latest.generation, latest.epoch, latest.reportHash)
		dErr := disp.DispatchRemoteReview(callCtx, latest.swarmID, latest.memSnap, latest.taskSnap, latest.primaryDig, latest.artBytes)
		watchProbeCoord.markSendFinished(flightKey, latest.generation, latest.epoch, latest.reportHash, probeID, m.nowForLineage().UTC(), dErr)
		return dErr
	})

	return ProbeSilentReviewResult{
		Action:   "redispatched_remote",
		Reviewer: latest.reviewer,
	}, nil
}
