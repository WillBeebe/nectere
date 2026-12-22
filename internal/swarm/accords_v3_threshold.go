package swarm

import (
	"errors"
	"fmt"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/custody"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (ls *liveSwarm) collectV3AuthorityTargetsLocked(authorities []nex.ThresholdAuthority) ([]string, []accordWakeTarget, map[string]string) {
	actorToMember := make(map[string]string)
	if coordPub, ok, err := ls.vault.PublicKey(RoleCoordinator); err == nil && ok {
		actorToMember[coordPub.ID()] = RoleCoordinator
	}
	for name, mem := range ls.aggregate.Members() {
		if mem == nil || mem.State == MemberStateKilled {
			continue
		}
		if pub, ok, err := ls.memberVaultLocked(name).PublicKey(name); err == nil && ok {
			actorToMember[pub.ID()] = name
		}
	}
	var names []string
	var wakes []accordWakeTarget
	seen := make(map[string]bool)
	for _, ta := range authorities {
		mn, ok := actorToMember[ta.Actor]
		if !ok || seen[mn] {
			continue
		}
		seen[mn] = true
		names = append(names, mn)
		if mem := ls.aggregate.Member(mn); mem != nil && mem.State != MemberStateKilled {
			wakes = append(wakes, accordWakeTarget{mn, mem.ConversationID, mem.ModelEnum})
		}
	}
	return names, wakes, actorToMember
}

// handleV3CompletionAfterEventOffLock checks quorum/evidence completion for a v3 Accord
// and runs PrepareThresholdSnapshot or resolveAccordOffLock completely off ls.mu.
// Caller must hold accordOpLock(gateID) and MUST NOT hold ls.mu.
func (m *Manager) handleV3CompletionAfterEventOffLock(ls *liveSwarm, gateID, autoReason string) (awaitingPartials bool, authWakes []accordWakeTarget, wakeSeq uint64, wakeReason string, err error) {
	gID := sanitizeName(gateID)
	ls.mu.RLock()
	rec := ls.aggregate.Accords().Record(gID)
	if rec == nil || rec.Phase != nex.AccordPhaseOpen || !rec.AutoResolve || m == nil {
		ls.mu.RUnlock()
		return false, nil, 0, "", nil
	}
	votedActors := make(map[string]bool, len(rec.Ballots))
	for _, b := range rec.Ballots {
		votedActors[b.Voter] = true
	}
	if len(votedActors) < len(rec.Voters) {
		ls.mu.RUnlock()
		return false, nil, 0, "", nil
	}
	swarmID := ls.aggregate.SwarmID()
	recGateID := rec.GateID
	recSnap := *cloneAccord(rec)
	ls.mu.RUnlock()

	v3Rec, vErr := m.V3Accords().Record(swarmID, recGateID)
	if vErr != nil || v3Rec.Phase != nex.TwoPhaseSealedVoting || v3HasPendingDeferredEvidence(&recSnap, v3Rec) {
		return false, nil, 0, "", nil
	}
	if !v3Rec.ThresholdEnabled || v3Rec.PartialCount >= v3Rec.Threshold {
		return false, nil, 0, "", m.resolveAccordOffLock(ls, recGateID, autoReason)
	}

	snap, sErr := m.V3Accords().PrepareThresholdSnapshot(swarmID, recGateID)
	if sErr != nil {
		return true, nil, 0, "", sErr
	}

	ls.mu.Lock()
	cur := ls.aggregate.Accords().Record(gID)
	if cur == nil || cur.Phase != nex.AccordPhaseOpen {
		ls.mu.Unlock()
		return false, nil, 0, "", nil
	}
	now := time.Now().UTC()
	cur.UpdatedAt = now
	ls.aggregate.Accords().RecordThresholdActivity(cur.GateID, now)
	ls.aggregate.Touch(now)
	authNames, wakes, _ := ls.collectV3AuthorityTargetsLocked(v3Rec.ThresholdAuthorities)
	entry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_threshold_awaiting_partials",
		Author:       RoleCoordinator,
		Mentions:     authNames,
		AccordGateID: cur.GateID,
		Text: fmt.Sprintf(
			"Threshold Accord %q snapshot prepared (%s); awaiting %d/%d verified authority partial decryptions (%s)",
			cur.GateID, shortStr(snap.AggregateDigest, 12), v3Rec.PartialCount, v3Rec.Threshold, v3Rec.CustodyMode,
		),
		ReceiptHash: snap.AggregateDigest,
		Head:        cur.Head,
		Meta: map[string]string{
			"aggregate_digest":         snap.AggregateDigest,
			"partials":                 fmt.Sprintf("%d/%d", v3Rec.PartialCount, v3Rec.Threshold),
			"custody_mode":             v3Rec.CustodyMode,
			"zero_single_host_custody": fmt.Sprintf("%t", v3Rec.ZeroSingleHostCustody),
		},
	})
	_ = ls.persistAccordDirtyLocked(cur.GateID)
	ls.mu.Unlock()
	wakeReason = fmt.Sprintf(
		"threshold Accord %q voting complete (aggregate=%s); submit your independent (%d,%d)-Threshold partial decryption via SubmitAccordThresholdPartial / ContributeAccordThresholdPartial (%d/%d submitted)",
		recGateID, shortStr(snap.AggregateDigest, 12), v3Rec.Threshold, v3Rec.TotalAuthorities, v3Rec.PartialCount, v3Rec.Threshold,
	)
	return true, wakes, entry.Seq, wakeReason, nil
}

// PrepareThresholdSnapshotRequest freezes the public homomorphic aggregate snapshot
// of a v3 threshold Accord so off-host authorities can compute verifiable partials.
type PrepareThresholdSnapshotRequest struct {
	SwarmID      string `json:"swarm_id"`
	CallerConvID string `json:"caller_conv_id,omitempty"`
	GateID       string `json:"gate_id"`
}

// PrepareAccordThresholdSnapshot computes and freezes the public aggregate ciphertext
// snapshot for a v3 threshold Accord using only public key material.
func (m *Manager) PrepareAccordThresholdSnapshot(req PrepareThresholdSnapshotRequest) (nex.TwoPhaseThresholdSnapshot, error) {
	ls, _, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nex.TwoPhaseThresholdSnapshot{}, err
	}
	gateID := sanitizeName(req.GateID)
	if gateID == "" {
		return nex.TwoPhaseThresholdSnapshot{}, errors.New("gate_id is required")
	}
	ls.mu.Lock()
	swarmID := ls.aggregate.SwarmID()
	rec, ok := ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.Unlock()
		return nex.TwoPhaseThresholdSnapshot{}, fmt.Errorf("accord %q not found", gateID)
	}
	if !IsV3AccordPrivacy(rec.Privacy) {
		ls.mu.Unlock()
		return nex.TwoPhaseThresholdSnapshot{}, ErrV3ThresholdDisabled
	}
	ls.mu.Unlock()
	return m.V3Accords().PrepareThresholdSnapshot(swarmID, gateID)
}

// SubmitThresholdPartialRequest submits an externally signed (t,n)-Threshold Paillier
// Chaum-Pedersen partial decryption computed off-host by a threshold authority.
type SubmitThresholdPartialRequest struct {
	SwarmID      string                                 `json:"swarm_id"`
	CallerConvID string                                 `json:"caller_conv_id,omitempty"`
	GateID       string                                 `json:"gate_id"`
	Partial      nex.TwoPhaseThresholdPartialDecryption `json:"partial"`
}

// ContributeThresholdPartialRequest directs an individual threshold authority member
// (authenticated strictly via CallerConvID) to compute and submit ONLY its own
// Chaum-Pedersen partial decryption using its own isolated custodian share.
type ContributeThresholdPartialRequest struct {
	SwarmID      string `json:"swarm_id"`
	CallerConvID string `json:"caller_conv_id"`
	GateID       string `json:"gate_id"`
}

// SubmitAccordThresholdPartial verifies and records an off-host threshold authority's
// signed Chaum-Pedersen partial decryption, auto-resolving only once >= t valid
// partials have been contributed and all ballots/evidence are satisfied.
func (m *Manager) SubmitAccordThresholdPartial(req SubmitThresholdPartialRequest) (*AccordRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	gateID := sanitizeName(req.GateID)
	if gateID == "" {
		return nil, errors.New("gate_id is required")
	}

	ls.mu.RLock()
	swarmID := ls.aggregate.SwarmID()
	rec, ok := ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("accord %q not found", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		phase := rec.Phase
		ls.mu.RUnlock()
		return nil, fmt.Errorf("accord %q is already %s", gateID, phase)
	}
	if !IsV3AccordPrivacy(rec.Privacy) {
		ls.mu.RUnlock()
		return nil, ErrV3ThresholdDisabled
	}
	ls.mu.RUnlock()

	releaseOperation, operationErr := m.lockAccordOperation(ls, gateID)
	if operationErr != nil {
		return nil, operationErr
	}
	defer releaseOperation()
	return m.submitAccordThresholdPartialAndMaybeResolve(ls, swarmID, gateID, caller, req.Partial)
}

// ContributeAccordThresholdPartial authenticates CallerConvID, retrieves ONLY that
// caller's own isolated ThresholdAuthorityCustodian share and KeyVault Identity (never
// permitting coordinator unilateral share collection), computes and verifies its partial
// decryption, and records it toward the (t,n) threshold quorum.
func (m *Manager) ContributeAccordThresholdPartial(req ContributeThresholdPartialRequest) (*AccordRecord, nex.TwoPhaseThresholdPartialDecryption, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, err
	}
	gateID := sanitizeName(req.GateID)
	if gateID == "" {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, errors.New("gate_id is required")
	}

	ls.mu.RLock()
	swarmID := ls.aggregate.SwarmID()
	rec, ok := ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.RUnlock()
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("accord %q not found", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		phase := rec.Phase
		ls.mu.RUnlock()
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("accord %q is already %s", gateID, phase)
	}
	if !IsV3AccordPrivacy(rec.Privacy) {
		ls.mu.RUnlock()
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, ErrV3ThresholdDisabled
	}
	recSnap := cloneAccord(rec)
	var (
		callerID  nex.Identity
		callerPub nex.Public
		hasID     bool
		idErr     error
	)
	if caller == RoleCoordinator {
		callerID, callerPub, hasID, idErr = ls.vault.Identity(RoleCoordinator)
	} else {
		mem := ls.aggregate.Member(caller)
		if mem == nil || mem.State == MemberStateKilled {
			ls.mu.RUnlock()
			return nil, nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("threshold authority @%s is not an active swarm member", caller)
		}
		callerID, callerPub, hasID, idErr = ls.memberVaultLocked(caller).Identity(caller)
	}
	ls.mu.RUnlock()
	if idErr != nil || !hasID {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("threshold authority @%s identity missing", caller)
	}

	host, _, gErr := m.verifyAndRecoverCustodyGate(ls, recSnap)
	if gErr != nil {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("verify custody gate for threshold partial(%q): %w", gateID, gErr)
	}

	// Compute Chaum-Pedersen partial decryption outside opLock/ls.mu so authorities compute concurrently.
	v3Mgr := m.V3Accords()
	v3Rec, rErr := v3Mgr.Record(swarmID, gateID)
	if rErr != nil {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, rErr
	}
	if !v3Rec.ThresholdEnabled {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, ErrV3ThresholdDisabled
	}
	snap, sErr := v3Mgr.PrepareThresholdSnapshot(swarmID, gateID)
	if sErr != nil {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, sErr
	}
	ts, tErr := v3Mgr.NextPartialTimestamp(swarmID, gateID)
	if tErr != nil {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, tErr
	}

	var partial nex.TwoPhaseThresholdPartialDecryption
	scopeRef, leaseRef, hasLease := m.getCustodyShareLease(swarmID, gateID, caller)
	if host != nil && hasLease {
		aggDigest := nonEmpty(snap.AggregateDigest, nex.Hash([]any{v3Rec.SpecDigest, gateID, snap.ParticipatingCount}))
		snapRef, fErr := host.FreezeSnapshot(scopeRef, aggDigest, custodyThresholdSnapPayload{
			Authorities: v3Rec.ThresholdAuthorities,
			Snap:        snap,
			Signer:      callerID,
			Timestamp:   ts,
		})
		if fErr != nil {
			return nil, nex.TwoPhaseThresholdPartialDecryption{}, fErr
		}
		opCtx := custody.OperationContext{
			// Must match the member-name actor bound into the ShareLease by sg.DetachShare(mn)
			// and custodyShareAdapter.Actor() rather than callerPub.ID(), or host_ops.go rejects
			// ContributeShare with ErrAuthorityMismatch.
			CallerID:      caller,
			OperationID:   sanitizeName(fmt.Sprintf("share-%s-%s-%d", gateID, caller, ts)),
			RequestDigest: nex.Hash([]any{v3Rec.AccordID, callerPub.ID(), aggDigest, ts}),
		}
		cRes, cErr := host.ContributeShare(scopeRef, leaseRef, snapRef, opCtx)
		if cErr != nil {
			return nil, nex.TwoPhaseThresholdPartialDecryption{}, cErr
		}
		if cRes.CleanError != nil {
			return nil, nex.TwoPhaseThresholdPartialDecryption{}, cRes.CleanError
		}
		m.advanceCustodyShareLease(swarmID, gateID, caller, cRes.NextLease, cRes.LeaseClosed)
		partialVal, okCast := cRes.Partial.(nex.TwoPhaseThresholdPartialDecryption)
		if !okCast {
			return nil, nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("unexpected threshold partial type %T from custody host", cRes.Partial)
		}
		partial = partialVal
	} else {
		custodian, hasShare := m.getLocalAuthorityCustodian(swarmID, gateID, caller)
		if !hasShare || custodian == nil {
			return nil, nex.TwoPhaseThresholdPartialDecryption{}, fmt.Errorf("%w: @%s holds no local threshold share custodian on Accord %q", nex.ErrTwoPhaseAuthority, caller, gateID)
		}
		var pErr error
		partial, pErr = custodian.ComputePartial(v3Rec.ThresholdAuthorities, snap, callerID, ts)
		if pErr != nil {
			return nil, nex.TwoPhaseThresholdPartialDecryption{}, pErr
		}
	}

	releaseOperation, operationErr := m.lockAccordOperation(ls, gateID)
	if operationErr != nil {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, operationErr
	}
	updated, subErr := m.submitAccordThresholdPartialAndMaybeResolve(ls, swarmID, gateID, caller, partial)
	releaseOperation()
	if subErr != nil {
		return nil, nex.TwoPhaseThresholdPartialDecryption{}, subErr
	}
	return updated, partial, nil
}

// submitAccordThresholdPartialAndMaybeResolve must be called with accordOpLock(gateID) held and ls.mu NOT held.
func (m *Manager) submitAccordThresholdPartialAndMaybeResolve(
	ls *liveSwarm,
	swarmID, gateID, submitter string,
	partial nex.TwoPhaseThresholdPartialDecryption,
) (*AccordRecord, error) {
	v3Rec, sErr := m.V3Accords().SubmitThresholdPartial(swarmID, gateID, partial)
	if sErr != nil {
		return nil, sErr
	}

	ls.mu.Lock()
	rec, ok := ls.aggregate.Accords().Lookup(gateID)
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q not found", gateID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		cp := cloneAccord(rec)
		ls.mu.Unlock()
		return cp, nil
	}
	_, _, actorToMember := ls.collectV3AuthorityTargetsLocked(v3Rec.ThresholdAuthorities)
	authorLabel := submitter
	if authMem, found := actorToMember[partial.AuthorityActor]; found {
		authorLabel = authMem
	}
	now := time.Now().UTC()
	rec.UpdatedAt = now
	ls.aggregate.Accords().RecordThresholdActivity(rec.GateID, now)
	ls.aggregate.Touch(now)
	rcpt := nex.Hash(partial)
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_threshold_partial",
		Author:       authorLabel,
		AccordGateID: gateID,
		Text: fmt.Sprintf(
			"@%s contributed verified (%d,%d)-Threshold Chaum-Pedersen partial decryption #%d on Accord %q (%d/%d quorum)",
			authorLabel, v3Rec.Threshold, v3Rec.TotalAuthorities, partial.AuthorityIndex, gateID, v3Rec.PartialCount, v3Rec.Threshold,
		),
		ReceiptHash: rcpt,
		Head:        rec.Head,
		Meta: map[string]string{
			"authority_index": fmt.Sprintf("%d", partial.AuthorityIndex),
			"authority_actor": partial.AuthorityActor,
			"partials":        fmt.Sprintf("%d/%d", v3Rec.PartialCount, v3Rec.Threshold),
		},
	})

	votedActors := make(map[string]bool, len(rec.Ballots))
	for _, b := range rec.Ballots {
		votedActors[b.Voter] = true
	}
	allVoted := len(votedActors) >= len(rec.Voters)
	allEvidenceAttested := !v3HasPendingDeferredEvidence(rec, v3Rec)
	thresholdMet := v3Rec.PartialCount >= v3Rec.Threshold
	shouldAutoResolve := thresholdMet && rec.AutoResolve && allVoted && allEvidenceAttested && v3Rec.Phase == nex.TwoPhaseSealedVoting

	_ = ls.persistAccordDirtyLocked(gateID)
	cp := cloneAccord(rec)
	var coordConv, coordModel string
	if coordMem := ls.aggregate.Member(RoleCoordinator); coordMem != nil && coordMem.State != MemberStateKilled {
		coordConv = coordMem.ConversationID
		coordModel = coordMem.ModelEnum
	}
	seq := ls.aggregate.BoardSeq()
	ls.mu.Unlock()

	var resolveErr error
	if shouldAutoResolve {
		resolveErr = m.resolveAccordOffLock(ls, gateID, fmt.Sprintf("automatic threshold resolution once %d/%d authority partials verified", v3Rec.PartialCount, v3Rec.Threshold))
		ls.mu.RLock()
		if cur := ls.aggregate.Accords().Record(gateID); cur != nil {
			cp = cloneAccord(cur)
		}
		seq = ls.aggregate.BoardSeq()
		ls.mu.RUnlock()
	}

	if resolveErr != nil {
		return cp, resolveErr
	}
	if coordConv != "" {
		var reason string
		switch {
		case cp.Phase != nex.AccordPhaseOpen && cp.Outcome != nil:
			reason = fmt.Sprintf("Threshold Accord %q resolved -> %s (winner=%q)", gateID, cp.Phase, cp.Outcome.WinningOptionID)
		case thresholdMet && !cp.AutoResolve:
			reason = fmt.Sprintf("Threshold quorum reached (%d/%d partials) on Accord %q (ready for nex_accord_resolve)", v3Rec.PartialCount, v3Rec.Threshold, gateID)
		}
		if reason != "" {
			m.waker.Schedule(swarmID, RoleCoordinator, coordConv, coordModel, seq, reason)
		}
	}
	return cp, nil
}
