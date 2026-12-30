package comlinkbridge

import (
	"context"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"reflect"
	"slices"
	"strings"
	"time"
)

// PickHostForTaskFamily implements swarm.RemoteHostPicker.
func (f *PeerSessions) PickHostForTaskFamily(modelFamily string) (string, int, bool) {
	peer, capInfo, ok := f.PickHostForTask(modelFamily)
	if !ok {
		return "", 0, false
	}
	return peer, capInfo.FreeSlots, true
}

// SelectBestRemotePeerForTask implements swarm.RemotePeerSelector.
func (f *PeerSessions) SelectBestRemotePeerForTask(req swarm.RemotePeerSelectionRequest) (string, bool) {
	return f.SelectBestRemotePeer(PeerSelectionRequest{
		TargetFamily:          req.TargetFamily,
		TargetBucket:          req.TargetBucket,
		PreferredRole:         req.PreferredRole,
		PreferredHostKind:     req.PreferredHostKind,
		RequiredHostKind:      req.RequiredHostKind,
		RequiredCapabilities:  req.RequiredCapabilities,
		RequireGitRef:         req.RequireGitRef,
		MinFreeSlots:          req.MinFreeSlots,
		MaxStaleness:          req.MaxStaleness,
		ExcludePeers:          req.ExcludePeers,
		Now:                   req.Now,
		NodeSelector:          req.NodeSelector,
		PreferredNodeSelector: req.PreferredNodeSelector,
		Tolerations:           req.Tolerations,
	})
}

// PickHostForTask selects the online circuit with highest FreeSlots and healthy
// FamilyQuotaPct for modelFamily (ties broken by highest quota, lowest RTTMs, peerNumber).
// Reads the immutable atomic.Pointer peerDirectorySnapshot lock-free without contending on f.mu.
func (f *PeerSessions) PickHostForTask(modelFamily string) (string, HostCapacity, bool) {
	if f == nil {
		return "", HostCapacity{}, false
	}
	snap := f.loadPeerDirSnapshot()
	if snap == nil || snap.closed {
		return "", HostCapacity{}, false
	}

	fam := strings.ToLower(strings.TrimSpace(modelFamily))
	now := f.computeNow()
	var bestPeer string
	var bestCap HostCapacity
	bestScoreQuota := -1

	for i := range snap.entries {
		ent := &snap.entries[i]
		if !ent.hasCircuit || !ent.online {
			continue
		}
		if ent.protoVersion == ComlinkProtoV2 && !ent.helloVerified {
			continue
		}
		if !ent.allowedOutbound {
			continue
		}
		if ent.acceptsSelfKnown && !ent.acceptsSelf {
			continue
		}
		if f.peerAuthQuarantinedAt(ent.peerNumber, time.Time{}) {
			continue
		}
		effCap := effectiveCapacityForEntry(ent, now)
		if ok, _ := isPeerAuthHealthy(&effCap, now); !ok {
			continue
		}
		if effCap.FreeSlots <= 0 {
			continue
		}
		quota := 100
		if fam != "" && len(effCap.FamilyQuotaPct) > 0 {
			if pct, known := lookupQuotaPct(effCap.FamilyQuotaPct, fam); known {
				if pct < 15 {
					// Unhealthy/exhausted family quota (matches Track 3.4 <15% threshold).
					continue
				}
				quota = pct
			}
		}
		if bestPeer == "" ||
			effCap.FreeSlots > bestCap.FreeSlots ||
			(effCap.FreeSlots == bestCap.FreeSlots && quota > bestScoreQuota) ||
			(effCap.FreeSlots == bestCap.FreeSlots && quota == bestScoreQuota && effCap.RTTMs < bestCap.RTTMs) ||
			(effCap.FreeSlots == bestCap.FreeSlots && quota == bestScoreQuota && effCap.RTTMs == bestCap.RTTMs && ent.peerNumber < bestPeer) {
			bestPeer = ent.peerNumber
			bestCap = effCap
			bestScoreQuota = quota
		}
	}
	if bestPeer == "" {
		return "", HostCapacity{}, false
	}
	outCap := cloneHostCapacity(bestCap)
	f.filterComputeQuote(bestPeer, &outCap, now)
	return bestPeer, outCap, true
}

// virtualSlotRetiredByCapacity reports whether a remote capacity sample is fresh
// enough to retire a virtual slot reservation. Keeping reservations for at least
// VirtualSlotMinHold prevents a heartbeat arriving mid-burst (before dispatched
// tasks register on the peer) from wiping out the batch's pending slot counts.
func virtualSlotRetiredByCapacity(res virtualSlotReservation, capUpdatedAt time.Time) bool {
	return !capUpdatedAt.IsZero() && capUpdatedAt.After(res.CreatedAt.Add(VirtualSlotMinHold))
}

func (f *PeerSessions) reserveVirtualSlotLocked(peerNum, slotKey string, now time.Time) {
	if f == nil || peerNum == "" {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	explicitKey := slotKey != ""
	if !explicitKey {
		f.slotResSeq++
		slotKey = fmt.Sprintf("auto-%d", f.slotResSeq)
	}
	if f.slotReservations == nil {
		f.slotReservations = make(map[string]map[string]virtualSlotReservation)
	}
	if explicitKey {
		for otherPeer, otherMap := range f.slotReservations {
			if otherPeer == peerNum {
				continue
			}
			if _, exists := otherMap[slotKey]; exists && (otherPeer == "local" || !f.persistence.retainedRemoteSlots(otherPeer)[slotKey]) {
				delete(otherMap, slotKey)
				if len(otherMap) == 0 {
					delete(f.slotReservations, otherPeer)
				}
			}
		}
	}
	m := f.slotReservations[peerNum]
	if m == nil {
		m = make(map[string]virtualSlotReservation)
		f.slotReservations[peerNum] = m
	}
	for k, res := range m {
		if !now.Before(res.ExpiresAt) && (peerNum == "local" || !f.persistence.retainedRemoteSlots(peerNum)[k]) {
			delete(m, k)
		}
	}
	m[slotKey] = virtualSlotReservation{
		CreatedAt: now,
		ExpiresAt: now.Add(VirtualSlotReservationTTL),
	}
}

func (f *PeerSessions) applyVirtualSlotsLocked(peerID string, capInfo HostCapacity, now time.Time) HostCapacity {
	if f == nil || peerID == "" {
		return capInfo
	}
	m := f.slotReservations[peerID]
	var retained map[string]bool
	if peerID != "local" {
		retained = f.persistence.retainedRemoteSlots(peerID)
	}
	if len(m) == 0 && len(retained) == 0 {
		return capInfo
	}
	activeReserved := len(retained)
	for k, res := range m {
		if retained[k] {
			continue
		}
		if !now.Before(res.ExpiresAt) {
			delete(m, k)
			continue
		}
		// Retire virtual reservation once a capacity sample arrives past the min hold window.
		if virtualSlotRetiredByCapacity(res, capInfo.UpdatedAt) {
			delete(m, k)
			continue
		}
		activeReserved++
	}
	if len(m) == 0 {
		delete(f.slotReservations, peerID)
	}
	if activeReserved > 0 {
		if capInfo.FreeSlots > activeReserved {
			capInfo.FreeSlots -= activeReserved
		} else {
			capInfo.FreeSlots = 0
		}
		capInfo.ActiveWorkers += activeReserved
		if peerID != "local" && capInfo.InboundMax > 0 {
			capInfo.InboundActive += activeReserved
		}
	}
	return capInfo
}

func (f *PeerSessions) effectiveCapacityLocked(c *hostCircuit, now time.Time) HostCapacity {
	if f == nil || c == nil {
		return HostCapacity{}
	}
	if now.IsZero() {
		now = f.computeNow()
	}
	capInfo := f.sanitizedHostCapacityLocked(c, now)
	return f.applyVirtualSlotsLocked(c.peerNumber, capInfo, now)
}

// ReserveRemoteSlot records a 30s virtual slot reservation against peer so burst
// parallel dispatches do not dogpile one idle remote node ahead of its next 15s heartbeat.
func (f *PeerSessions) ReserveRemoteSlot(peer, slotKey string, now time.Time) {
	if f == nil || strings.TrimSpace(peer) == "" {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	f.mu.lockInternal()
	defer f.mu.unlockInternal()
	if f.closed {
		return
	}
	f.reserveVirtualSlotLocked(strings.TrimSpace(peer), strings.TrimSpace(slotKey), now)
	f.publishPeerDirSnapshotLocked()
}

func (f *PeerSessions) collectRemoteCandidatesLocked(exclude map[string]bool, now time.Time) []HostCandidate {
	peers := make([]HostCandidate, 0, len(f.circuits))
	for peerNum, c := range f.circuits {
		if c == nil || (f.selfNumber != "" && peerNum == f.selfNumber) || exclude[peerNum] {
			continue
		}
		capInfo := f.effectiveCapacityLocked(c, now)
		peers = append(peers, HostCandidate{
			PeerID:              peerNum,
			IsLocal:             false,
			Capacity:            capInfo,
			Online:              c.state == CircuitOnline,
			ProtoVersion:        c.protoVersion,
			HelloVerified:       c.helloVerified,
			Allowed:             f.isPeerAllowedForOutboundLocked(peerNum, c),
			AcceptsSelfKnown:    c.peerAcceptsSelfKnown,
			SupportsAgreementV3: c.capacity.AgreementProtocol == ComlinkAgreementV3 || c.peerAgreementProtocol == ComlinkAgreementV3,
			AuthQuarantined:     f.peerAuthQuarantinedAt(peerNum, now),
		})
	}
	return peers
}

// SelectHostForProfile evaluates both local capacity and remote Comlink v2 peers
// through ScoreHost with per-(swarmID, repoFP, HeavyCompute, preferredRole) sticky hysteresis and 45s cooldown.
// Remote candidate collection runs lock-free via the immutable atomic.Pointer peerDirectorySnapshot.
func (f *PeerSessions) SelectHostForProfile(profile TaskProfile) ScoreHostResult {
	if f == nil {
		return ScoreHost(HostCandidate{PeerID: "local", IsLocal: true}, nil, profile)
	}
	explicitNow := !profile.Now.IsZero()
	policy := NormalizePlacementPolicy(profile.PlacementPolicy)

	snap := f.loadPeerDirSnapshot()
	if snap == nil || snap.closed {
		return ScoreHostResult{FailClosedError: "federation bridge closed"}
	}
	localCapFn := snap.localCapFn
	hostLabel := snap.hostLabel
	dualLane := snap.dualLane
	if profile.SpreadBatch {
		// Compute local capacity before taking f.mu to avoid invoking external callbacks
		// under the lock, then serialize candidate read, scoring, and slot reservation so
		// concurrent batch/pool spawns do not all read the same snapshot and pick one peer.
		localCapHasUpdatedAt := false
		var wrappedLocalCapFn func() HostCapacity
		if localCapFn != nil {
			wrappedLocalCapFn = func() HostCapacity {
				c := localCapFn()
				localCapHasUpdatedAt = !c.UpdatedAt.IsZero()
				return c
			}
		}
		localCand := HostCandidate{
			PeerID:   "local",
			IsLocal:  true,
			Capacity: buildLocalCapacitySnapshot(wrappedLocalCapFn, hostLabel, dualLane),
			Online:   true,
		}
		f.mu.lockInternal()
		defer f.mu.unlockInternal()
		if f.closed {
			return ScoreHostResult{FailClosedError: "federation bridge closed"}
		}
		now := profile.Now
		if !explicitNow {
			now = f.computeNow()
			profile.Now = now
		}
		if !localCapHasUpdatedAt && !now.IsZero() {
			localCand.Capacity.UpdatedAt = now
		}
		if slotKey := strings.TrimSpace(profile.ReserveSlotKey); slotKey != "" && len(f.slotReservations) > 0 {
			clearedRemote := false
			for p, m := range f.slotReservations {
				if _, exists := m[slotKey]; exists && (p == "local" || !f.persistence.retainedRemoteSlots(p)[slotKey]) {
					delete(m, slotKey)
					if len(m) == 0 {
						delete(f.slotReservations, p)
					}
					if p != "local" {
						clearedRemote = true
					}
				}
			}
			if clearedRemote {
				f.publishPeerDirSnapshotLocked()
			}
		}
		localCand.Capacity = f.applyVirtualSlotsLocked("local", localCand.Capacity, now)
		curGen := f.mu.gen.Load()
		curSnap := f.peerDirSnap.Load()
		if curSnap == nil || curSnap.muGen != curGen {
			curSnap = f.buildPeerDirSnapshotLocked(curGen)
			f.peerDirSnap.Store(curSnap)
		}
		breakerNow := time.Time{}
		if explicitNow {
			breakerNow = now
		}
		peers := collectRemoteCandidatesFromSnapshot(curSnap, nil, now)
		for i := range peers {
			f.filterComputeQuoteLocked(peers[i].PeerID, &peers[i].Capacity, now)
			peers[i].AuthQuarantined = f.peerAuthQuarantinedAt(peers[i].PeerID, breakerNow)
		}
		res := ScoreHost(localCand, peers, profile)
		if res.Winner != nil && res.Winner.PeerID != "" {
			if res.Winner.IsLocal {
				f.reserveVirtualSlotLocked("local", strings.TrimSpace(profile.ReserveSlotKey), now)
			} else {
				f.reserveVirtualSlotLocked(res.Winner.PeerID, strings.TrimSpace(profile.ReserveSlotKey), now)
				f.publishPeerDirSnapshotLocked()
			}
		}
		return res
	}

	// Invoke external local capacity callback BEFORE capturing post-callback time,
	// snapshot, sticky state, and live compute quote authorization so a slow callback
	// or mid-callback disconnect never exposes an expired or unauthorized quote.
	localCap := buildLocalCapacitySnapshot(localCapFn, hostLabel, dualLane)
	localCand := HostCandidate{
		PeerID:   "local",
		IsLocal:  true,
		Capacity: localCap,
		Online:   true,
	}
	now := profile.Now
	if !explicitNow {
		now = f.computeNow()
		profile.Now = now
	}
	snap = f.loadPeerDirSnapshot()
	if snap == nil || snap.closed {
		return ScoreHostResult{FailClosedError: "federation bridge closed"}
	}
	breakerNow := time.Time{}
	if explicitNow {
		breakerNow = now
	}
	peers := collectRemoteCandidatesFromSnapshot(snap, nil, now)
	for i := range peers {
		peers[i].AuthQuarantined = f.peerAuthQuarantinedAt(peers[i].PeerID, breakerNow)
	}

	key := stickyAffinityKey{
		SwarmID:       strings.TrimSpace(profile.SwarmID),
		RepoFP:        strings.TrimSpace(profile.RepoFP),
		HeavyCompute:  profile.HeavyCompute,
		PreferredRole: strings.ToLower(strings.TrimSpace(profile.PreferredRole)),
	}
	var stickyRec *stickyHostRecord
	f.mu.lockInternal()
	if f.closed {
		f.mu.unlockInternal()
		return ScoreHostResult{FailClosedError: "federation bridge closed"}
	}
	for i := range peers {
		f.filterComputeQuoteLocked(peers[i].PeerID, &peers[i].Capacity, now)
	}
	if rec, ok := f.stickyHosts[key]; ok {
		if now.Sub(rec.LastUsedAt) < ScoreHostStickyTTL {
			copyRec := rec
			stickyRec = &copyRec
			if strings.TrimSpace(profile.StickyPeer) == "" {
				profile.StickyPeer = rec.PeerID
			}
		} else {
			delete(f.stickyHosts, key)
		}
	}
	f.mu.unlockInternal()

	res := ScoreHost(localCand, peers, profile)
	if res.Winner == nil {
		return res
	}

	if stickyRec != nil && res.Winner.PeerID != stickyRec.PeerID && now.Sub(stickyRec.SwitchedAt) < ScoreHostSwitchCooldown {
		for idx := range res.Ranked {
			cand := res.Ranked[idx]
			if cand.PeerID != stickyRec.PeerID {
				continue
			}
			allowCooldownHold := !(cand.IsLocal && (cand.Degraded || policy == PlacementPolicyPreferMesh))
			if allowCooldownHold {
				candCopy := cand
				res.Winner = &candCopy
				res.Switched = false
				res.RetainedSticky = true
			}
			break
		}
	}

	f.mu.lockInternal()
	if f.closed {
		f.mu.unlockInternal()
		return ScoreHostResult{FailClosedError: "federation bridge closed"}
	}
	postNow := now
	if !explicitNow {
		postNow = f.computeNow()
	}
	if res.Winner != nil && !res.Winner.IsLocal {
		f.filterComputeQuoteLocked(res.Winner.PeerID, &res.Winner.Capacity, postNow)
	}
	for i := range res.Ranked {
		if !res.Ranked[i].IsLocal {
			f.filterComputeQuoteLocked(res.Ranked[i].PeerID, &res.Ranked[i].Capacity, postNow)
		}
	}
	if res.Winner != nil {
		if f.stickyHosts == nil {
			f.stickyHosts = make(map[stickyAffinityKey]stickyHostRecord)
		}
		prevRec, existed := f.stickyHosts[key]
		switchedAt := postNow
		if existed && prevRec.PeerID == res.Winner.PeerID {
			switchedAt = prevRec.SwitchedAt
		}
		f.stickyHosts[key] = stickyHostRecord{
			PeerID:     res.Winner.PeerID,
			SwitchedAt: switchedAt,
			LastUsedAt: postNow,
		}
	}
	f.mu.unlockInternal()
	return res
}

func (f *PeerSessions) resolveRequiredRepoFPsForTask(swarmID, taskName, taskPrefix string) []string {
	if f == nil {
		return nil
	}
	sid := strings.TrimSpace(swarmID)
	tName := strings.TrimSpace(taskName)
	tPrefix := strings.TrimSpace(taskPrefix)
	if sid == "" || (tName == "" && tPrefix == "") {
		return nil
	}
	var getter swarmSnapshotGetter
	if ops := f.remoteOperations(); ops != nil && ops.swarms != nil {
		if rv := reflect.ValueOf(ops.swarms); rv.Kind() != reflect.Ptr || !rv.IsNil() {
			getter, _ = ops.swarms.(swarmSnapshotGetter)
		}
	}
	if getter == nil {
		if api := f.resolvedSwarmAPI(); api != nil {
			getter, _ = api.(swarmSnapshotGetter)
		}
	}
	if getter == nil {
		return nil
	}
	snap, ok := getter.GetSwarm(sid)
	if !ok || snap == nil || len(snap.WorkspaceURIs) == 0 || len(snap.Tasks) == 0 {
		return nil
	}
	var owned, read []string
	appendTask := func(t *swarm.TaskRecord) {
		if t == nil {
			return
		}
		owned = append(owned, t.OwnedPaths...)
		read = append(read, t.ReadPaths...)
	}
	if tName != "" {
		t, exists := snap.Tasks[tName]
		if !exists || t == nil {
			return nil
		}
		appendTask(t)
	} else {
		names := make([]string, 0, len(snap.Tasks))
		for name, t := range snap.Tasks {
			if t == nil || !strings.HasPrefix(name, tPrefix) || swarm.IsTaskTerminalStatus(t.Status) {
				continue
			}
			names = append(names, name)
		}
		if len(names) == 0 {
			return nil
		}
		slices.Sort(names)
		for _, name := range names {
			appendTask(snap.Tasks[name])
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	repos, err := resolveTaskLocalGitReposFromURIs(ctx, snap.WorkspaceURIs, owned, read)
	if err != nil || len(repos) == 0 {
		return nil
	}
	fps := make([]string, 0, len(repos))
	for _, r := range repos {
		if fp := strings.TrimSpace(r.fp); fp != "" && !slices.Contains(fps, fp) {
			fps = append(fps, fp)
		}
	}
	slices.Sort(fps)
	return fps
}

// SelectHostForTaskProfile implements swarm.RemoteHostTaskProfileSelector by adapting
// swarm.RemoteHostProfileRequest onto SelectHostForProfile and returning a complete
// swarm.RemoteHostProfileSelection.
func (f *PeerSessions) SelectHostForTaskProfile(req swarm.RemoteHostProfileRequest) swarm.RemoteHostProfileSelection {
	profile := TaskProfile{
		SwarmID:                 req.SwarmID,
		TaskKind:                req.TaskKind,
		HeavyCompute:            req.HeavyCompute,
		PlacementPolicy:         req.PlacementPolicy,
		PreferredRole:           req.PreferredRole,
		PreferredHostKind:       req.PreferredHostKind,
		RequiredHostKind:        req.RequiredHostKind,
		RequiredCapabilities:    req.RequiredCapabilities,
		ModelFamily:             req.ModelFamily,
		ModelBucket:             req.ModelBucket,
		RepoFP:                  req.RepoFP,
		RequiredRepoFPs:         f.resolveRequiredRepoFPsForTask(req.SwarmID, req.TaskName, req.TaskPrefix),
		AllowColdBootstrap:      f.coldBootstrapSendEnabled(),
		StickyPeer:              req.StickyPeer,
		RequireGitRef:           req.RequireGitRef,
		MinFreeSlots:            req.MinFreeSlots,
		MinAvailRAMBytes:        req.MinAvailRAMBytes,
		MaxStaleness:            req.MaxStaleness,
		LocalUnderPressure:      req.LocalUnderPressure,
		SpreadBatch:             req.SpreadBatch,
		ReserveSlotKey:          req.ReserveSlotKey,
		AvoidPeerCounts:         req.AvoidPeerCounts,
		PeerStandingDeltas:      req.PeerStandingDeltas,
		RequireComputeQuote:     req.RequireComputeQuote,
		ComputeProfile:          req.ComputeProfile,
		ComputeCreditsRemaining: req.ComputeCreditsRemaining,
		PeerCredits:             req.PeerCredits,
		NodeSelector:            req.NodeSelector,
		PreferredNodeSelector:   req.PreferredNodeSelector,
		Tolerations:             req.Tolerations,
		Now:                     req.Now,
	}
	res := f.SelectHostForProfile(profile)
	out := swarm.RemoteHostProfileSelection{
		Switched:        res.Switched,
		RetainedSticky:  res.RetainedSticky,
		EligibleCount:   len(res.Ranked),
		FailClosedError: res.FailClosedError,
	}
	const maxRankedSelectionPeers = 3
	addRankedPeer := func(peerID string, isLocal bool) {
		if isLocal || len(out.RankedPeers) >= maxRankedSelectionPeers {
			return
		}
		p := strings.TrimSpace(peerID)
		if p == "" || strings.EqualFold(p, "local") {
			return
		}
		for _, existing := range out.RankedPeers {
			if existing == p {
				return
			}
		}
		out.RankedPeers = append(out.RankedPeers, p)
	}
	if res.Winner != nil {
		addRankedPeer(res.Winner.PeerID, res.Winner.IsLocal)
	}
	for _, cand := range res.Ranked {
		addRankedPeer(cand.PeerID, cand.IsLocal)
		if len(out.RankedPeers) >= maxRankedSelectionPeers {
			break
		}
	}
	policy := NormalizePlacementPolicy(profile.PlacementPolicy)
	if res.Winner != nil {
		out.Local = res.Winner.IsLocal
		out.Peer = res.Winner.PeerID
		if out.Local && strings.TrimSpace(out.Peer) == "" {
			out.Peer = "local"
		}
		out.Score = res.Winner.Score
		out.Degraded = res.Winner.Degraded
		switch {
		case out.Local && policy == PlacementPolicyLocalOnly:
			out.Reason = "selected_local_only"
		case out.Local && out.RetainedSticky:
			out.Reason = "retained_sticky_local_host"
		case out.Local && out.Degraded:
			out.Reason = "selected_local_host_degraded_fallback"
		case out.Local:
			out.Reason = "selected_local_host"
		case out.RetainedSticky:
			out.Reason = "retained_sticky_remote_peer"
		case out.Switched:
			out.Reason = "switched_remote_peer"
		default:
			out.Reason = "selected_remote_peer"
		}
		return out
	}
	switch {
	case out.FailClosedError == "federation bridge closed":
		out.Reason = "federation_bridge_closed"
	case policy == PlacementPolicyMeshOnly:
		out.Reason = "mesh_only_no_eligible_peer"
	default:
		out.Reason = "no_eligible_host"
	}
	if out.FailClosedError == "" {
		out.FailClosedError = "no eligible host candidate available"
	}
	return out
}

// SelectBestRemotePeer scores online, verified, non-stale v2 peer circuits using
// the demand-saturated ScoreHost formula with deterministic peer-number tie breaking.
// Runs 100% lock-free and zero-allocation directly over the immutable atomic.Pointer snapshot.
func (f *PeerSessions) SelectBestRemotePeer(req PeerSelectionRequest) (string, bool) {
	if f == nil {
		return "", false
	}
	explicitNow := !req.Now.IsZero()
	now := req.Now
	if !explicitNow {
		now = time.Now().UTC()
	}
	breakerNow := time.Time{}
	if explicitNow {
		breakerNow = now
	}

	snap := f.loadPeerDirSnapshot()
	if snap == nil || snap.closed || len(snap.entries) == 0 {
		return "", false
	}

	profile := TaskProfile{
		SwarmID:               req.SwarmID,
		TaskKind:              req.TaskKind,
		HeavyCompute:          req.HeavyCompute,
		PlacementPolicy:       PlacementPolicyMeshOnly,
		PreferredRole:         req.PreferredRole,
		PreferredHostKind:     req.PreferredHostKind,
		RequiredHostKind:      req.RequiredHostKind,
		RequiredCapabilities:  req.RequiredCapabilities,
		ModelFamily:           req.TargetFamily,
		ModelBucket:           req.TargetBucket,
		RepoFP:                req.RepoFP,
		RequiredRepoFPs:       req.RequiredRepoFPs,
		AllowColdBootstrap:    req.AllowColdBootstrap || f.coldBootstrapSendEnabled(),
		StickyPeer:            req.StickyPeer,
		RequireGitRef:         req.RequireGitRef,
		MinFreeSlots:          req.MinFreeSlots,
		MinAvailRAMBytes:      req.MinAvailRAMBytes,
		MaxStaleness:          req.MaxStaleness,
		NodeSelector:          req.NodeSelector,
		PreferredNodeSelector: req.PreferredNodeSelector,
		Tolerations:           req.Tolerations,
		Now:                   now,
	}
	cfg := prepareScoreHostConfig(&profile)

	var (
		hasBest     bool
		bestPeer    string
		bestScore   int64
		hasSticky   bool
		stickyScore int64
	)

	for i := range snap.entries {
		ent := &snap.entries[i]
		if !ent.hasCircuit || req.ExcludePeers[ent.peerNumber] {
			continue
		}
		if f.peerAuthQuarantinedAt(ent.peerNumber, breakerNow) {
			continue
		}
		cand := HostCandidate{
			PeerID:              ent.peerNumber,
			IsLocal:             false,
			Capacity:            effectiveCapacityForEntry(ent, now),
			Online:              ent.online,
			ProtoVersion:        ent.protoVersion,
			HelloVerified:       ent.helloVerified,
			Allowed:             ent.allowedOutbound,
			AcceptsSelfKnown:    ent.acceptsSelfKnown,
			SupportsAgreementV3: ent.supportsAgreementV3,
		}
		sc, _, rej := scoreSingleCandidate(&cand, &cfg, &profile)
		if rej != "" {
			continue
		}
		peerID := strings.TrimSpace(ent.peerNumber)
		if !hasBest || sc > bestScore || (sc == bestScore && peerID < bestPeer) {
			hasBest = true
			bestPeer = peerID
			bestScore = sc
		}
		if profile.StickyPeer != "" && peerID == profile.StickyPeer {
			hasSticky = true
			stickyScore = sc
		}
	}

	if !hasBest || bestPeer == "" {
		return "", false
	}
	if hasSticky && bestPeer != profile.StickyPeer {
		stickyRawScore := stickyScore - ScoreHostStickyBonus
		if (bestScore - stickyRawScore) < ScoreHostSwitchMargin {
			return profile.StickyPeer, true
		}
	}
	return bestPeer, true
}
